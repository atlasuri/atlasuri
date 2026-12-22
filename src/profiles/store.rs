use crate::engine::storage::sql_store::SqlStore;
use crate::profiles::models::{
    AuthProfile, ConnectionProfile, DEFAULT_ENV, EnvironmentSummary, GLOBAL_VARIABLE_SCOPE,
    ProfileError, ProfileKind, ProfileView, StoredProfile, TlsCertMetadata, TlsProfile,
    VariableProfile, VariableValue, decode_scope_key, encode_scope_key, normalize_env,
    validate_profile_identifier, validate_variable_scope,
};
use crate::profiles::secrets::{
    Aes256GcmCipher, CompositeSecretResolver, decrypt_auth_profile, decrypt_connection_profile,
    decrypt_tls_profile, decrypt_variable_profile, encrypt_auth_profile,
    encrypt_connection_profile, encrypt_tls_profile, encrypt_variable_profile,
};
use crate::profiles::variables::{
    ResolvedVariables, candidate_scopes, interpolate_auth_profile, interpolate_connection_profile,
    resolve_variable_graph, resolve_variable_graph_sync, validate_variable_cycles,
};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::Arc;

const PROFILE_KEY_PREFIX: &str = "profile:";

fn profile_key(env: &str, kind: ProfileKind, name: &str) -> String {
    format!("{PROFILE_KEY_PREFIX}{env}:{}:{name}", kind.as_str())
}

fn parse_profile_key(key: &str) -> Option<(String, ProfileKind, String)> {
    let rest = key.strip_prefix(PROFILE_KEY_PREFIX)?;
    let mut parts = rest.splitn(3, ':');
    let env = parts.next()?.to_string();
    let kind_str = parts.next()?;
    let name = parts.next()?.to_string();
    let kind = kind_str.parse::<ProfileKind>().ok()?;
    Some((env, kind, name))
}

fn variable_key(env: &str, scope: &str, name: &str) -> String {
    format!(
        "{PROFILE_KEY_PREFIX}{env}:variables:{}:{name}",
        encode_scope_key(scope)
    )
}

fn parse_variable_key(key: &str) -> Option<(String, String, String)> {
    let rest = key.strip_prefix(PROFILE_KEY_PREFIX)?;
    let mut parts = rest.splitn(4, ':');
    let env = parts.next()?.to_string();
    let kind_str = parts.next()?;
    if kind_str != ProfileKind::Variables.as_str() {
        return None;
    }
    let scope_key = parts.next()?;
    let name = parts.next()?.to_string();
    Some((env, decode_scope_key(scope_key).to_string(), name))
}

/// Encrypted SQL-backed storage for environment-namespaced auth, TLS, connection, and variable profiles.
#[derive(Debug, Clone)]
pub struct ProfileStore {
    store: Arc<SqlStore>,
    cipher: Arc<Aes256GcmCipher>,
}

/// Backward-compatible alias during Sled-to-SQL transition.
pub type SledProfileStore = ProfileStore;

impl ProfileStore {
    /// Opens a profile store sharing an existing [`SqlStore`] and loading/creating the master key.
    pub fn new(store: Arc<SqlStore>) -> Result<Self, ProfileError> {
        let cipher = Arc::new(Aes256GcmCipher::from_env_or_dir(store.data_dir())?);
        Ok(Self { store, cipher })
    }

    /// Creates a profile store with an explicit [`Aes256GcmCipher`] (primarily for tests).
    #[must_use]
    pub fn with_cipher(store: Arc<SqlStore>, cipher: Arc<Aes256GcmCipher>) -> Self {
        Self { store, cipher }
    }

    /// Returns a reference to the active cipher.
    #[must_use]
    pub fn cipher(&self) -> &Aes256GcmCipher {
        &self.cipher
    }

    // -------------------------------------------------------------------------
    // Auth Profiles CRUD
    // -------------------------------------------------------------------------

    pub fn create_auth(
        &self,
        env: Option<&str>,
        name: &str,
        spec: AuthProfile,
    ) -> Result<ProfileView<AuthProfile>, ProfileError> {
        let env = validate_profile_identifier("env", &normalize_env(env))?;
        let name = validate_profile_identifier("name", name)?;
        spec.validate()?;

        let key = profile_key(&env, ProfileKind::Auth, &name);
        if self.get_raw_checked(&key)?.is_some() {
            return Err(ProfileError::AlreadyExists {
                env,
                kind: ProfileKind::Auth.as_str().to_string(),
                name,
            });
        }

        let encrypted_spec = encrypt_auth_profile(self.cipher.as_ref(), &spec)?;
        let stored = StoredProfile {
            name: name.clone(),
            env: env.clone(),
            version: 1,
            updated_at: Utc::now(),
            spec: encrypted_spec,
        };
        self.put_json(&key, &stored)?;
        Ok(auth_view(StoredProfile { spec, ..stored }))
    }

    pub fn update_auth(
        &self,
        env: Option<&str>,
        name: &str,
        mut spec: AuthProfile,
    ) -> Result<ProfileView<AuthProfile>, ProfileError> {
        let env = validate_profile_identifier("env", &normalize_env(env))?;
        let name = validate_profile_identifier("name", name)?;
        let existing = self.get_auth_decrypted(&env, &name)?;
        spec.preserve_secrets_from(&existing.spec);
        spec.validate()?;

        let encrypted_spec = encrypt_auth_profile(self.cipher.as_ref(), &spec)?;
        let stored = StoredProfile {
            name: name.clone(),
            env: env.clone(),
            version: existing.version.saturating_add(1),
            updated_at: Utc::now(),
            spec: encrypted_spec,
        };
        self.put_json(&profile_key(&env, ProfileKind::Auth, &name), &stored)?;
        Ok(auth_view(StoredProfile { spec, ..stored }))
    }

    pub fn upsert_auth(
        &self,
        env: Option<&str>,
        name: &str,
        spec: AuthProfile,
    ) -> Result<ProfileView<AuthProfile>, ProfileError> {
        let norm_env = normalize_env(env);
        if self
            .get_raw_checked(&profile_key(&norm_env, ProfileKind::Auth, name))?
            .is_some()
        {
            self.update_auth(Some(&norm_env), name, spec)
        } else {
            self.create_auth(Some(&norm_env), name, spec)
        }
    }

    pub fn get_auth_decrypted(
        &self,
        env: &str,
        name: &str,
    ) -> Result<StoredProfile<AuthProfile>, ProfileError> {
        let key = profile_key(env, ProfileKind::Auth, name);
        let stored: StoredProfile<AuthProfile> =
            self.get_json(&key)?.ok_or_else(|| ProfileError::NotFound {
                env: env.to_string(),
                kind: ProfileKind::Auth.as_str().to_string(),
                name: name.to_string(),
            })?;
        let decrypted = decrypt_auth_profile(self.cipher.as_ref(), &stored.spec)?;
        Ok(StoredProfile {
            spec: decrypted,
            ..stored
        })
    }

    pub fn get_auth_masked(
        &self,
        env: Option<&str>,
        name: &str,
    ) -> Result<ProfileView<AuthProfile>, ProfileError> {
        let env = normalize_env(env);
        let stored = self.get_auth_decrypted(&env, name)?;
        Ok(auth_view(stored))
    }

    pub fn list_auth(
        &self,
        env: Option<&str>,
    ) -> Result<Vec<ProfileView<AuthProfile>>, ProfileError> {
        let prefix = match env.map(str::trim).filter(|s| !s.is_empty()) {
            Some(e) => format!("{PROFILE_KEY_PREFIX}{e}:{}:", ProfileKind::Auth.as_str()),
            None => PROFILE_KEY_PREFIX.to_string(),
        };
        let entries = self.scan_raw_checked(&prefix)?;
        let mut out = Vec::new();
        for (key, bytes) in entries {
            if let Some((_, kind, _)) = parse_profile_key(&key)
                && kind == ProfileKind::Auth
            {
                let stored: StoredProfile<AuthProfile> =
                    serde_json::from_slice(&bytes).map_err(|e| {
                        ProfileError::Storage(format!("corrupt auth profile '{key}': {e}"))
                    })?;
                let decrypted = decrypt_auth_profile(self.cipher.as_ref(), &stored.spec)?;
                out.push(auth_view(StoredProfile {
                    spec: decrypted,
                    ..stored
                }));
            }
        }
        out.sort_by(|a, b| a.env.cmp(&b.env).then_with(|| a.name.cmp(&b.name)));
        Ok(out)
    }

    // -------------------------------------------------------------------------
    // TLS Profiles CRUD
    // -------------------------------------------------------------------------

    pub fn create_tls(
        &self,
        env: Option<&str>,
        name: &str,
        spec: TlsProfile,
    ) -> Result<ProfileView<TlsProfile>, ProfileError> {
        let env = validate_profile_identifier("env", &normalize_env(env))?;
        let name = validate_profile_identifier("name", name)?;
        let meta = spec.validate()?;

        let key = profile_key(&env, ProfileKind::Tls, &name);
        if self.get_raw_checked(&key)?.is_some() {
            return Err(ProfileError::AlreadyExists {
                env,
                kind: ProfileKind::Tls.as_str().to_string(),
                name,
            });
        }

        let encrypted_spec = encrypt_tls_profile(self.cipher.as_ref(), &spec)?;
        let stored = StoredProfile {
            name: name.clone(),
            env: env.clone(),
            version: 1,
            updated_at: Utc::now(),
            spec: encrypted_spec,
        };
        self.put_json(&key, &stored)?;
        Ok(tls_view(StoredProfile { spec, ..stored }, Some(meta)))
    }

    pub fn update_tls(
        &self,
        env: Option<&str>,
        name: &str,
        mut spec: TlsProfile,
    ) -> Result<ProfileView<TlsProfile>, ProfileError> {
        let env = validate_profile_identifier("env", &normalize_env(env))?;
        let name = validate_profile_identifier("name", name)?;
        let existing = self.get_tls_decrypted(&env, &name)?;
        spec.preserve_secrets_from(&existing.spec);
        let meta = spec.validate()?;

        let encrypted_spec = encrypt_tls_profile(self.cipher.as_ref(), &spec)?;
        let stored = StoredProfile {
            name: name.clone(),
            env: env.clone(),
            version: existing.version.saturating_add(1),
            updated_at: Utc::now(),
            spec: encrypted_spec,
        };
        self.put_json(&profile_key(&env, ProfileKind::Tls, &name), &stored)?;
        Ok(tls_view(StoredProfile { spec, ..stored }, Some(meta)))
    }

    pub fn upsert_tls(
        &self,
        env: Option<&str>,
        name: &str,
        spec: TlsProfile,
    ) -> Result<ProfileView<TlsProfile>, ProfileError> {
        let norm_env = normalize_env(env);
        if self
            .get_raw_checked(&profile_key(&norm_env, ProfileKind::Tls, name))?
            .is_some()
        {
            self.update_tls(Some(&norm_env), name, spec)
        } else {
            self.create_tls(Some(&norm_env), name, spec)
        }
    }

    pub fn get_tls_decrypted(
        &self,
        env: &str,
        name: &str,
    ) -> Result<StoredProfile<TlsProfile>, ProfileError> {
        let key = profile_key(env, ProfileKind::Tls, name);
        let stored: StoredProfile<TlsProfile> =
            self.get_json(&key)?.ok_or_else(|| ProfileError::NotFound {
                env: env.to_string(),
                kind: ProfileKind::Tls.as_str().to_string(),
                name: name.to_string(),
            })?;
        let decrypted = decrypt_tls_profile(self.cipher.as_ref(), &stored.spec)?;
        Ok(StoredProfile {
            spec: decrypted,
            ..stored
        })
    }

    pub fn get_tls_masked(
        &self,
        env: Option<&str>,
        name: &str,
    ) -> Result<ProfileView<TlsProfile>, ProfileError> {
        let env = normalize_env(env);
        let stored = self.get_tls_decrypted(&env, name)?;
        let meta = stored.spec.validate().ok();
        Ok(tls_view(stored, meta))
    }

    pub fn list_tls(
        &self,
        env: Option<&str>,
    ) -> Result<Vec<ProfileView<TlsProfile>>, ProfileError> {
        let prefix = match env.map(str::trim).filter(|s| !s.is_empty()) {
            Some(e) => format!("{PROFILE_KEY_PREFIX}{e}:{}:", ProfileKind::Tls.as_str()),
            None => PROFILE_KEY_PREFIX.to_string(),
        };
        let entries = self.scan_raw_checked(&prefix)?;
        let mut out = Vec::new();
        for (key, bytes) in entries {
            if let Some((_, kind, _)) = parse_profile_key(&key)
                && kind == ProfileKind::Tls
            {
                let stored: StoredProfile<TlsProfile> =
                    serde_json::from_slice(&bytes).map_err(|e| {
                        ProfileError::Storage(format!("corrupt tls profile '{key}': {e}"))
                    })?;
                let decrypted = decrypt_tls_profile(self.cipher.as_ref(), &stored.spec)?;
                let meta = decrypted.validate().ok();
                out.push(tls_view(
                    StoredProfile {
                        spec: decrypted,
                        ..stored
                    },
                    meta,
                ));
            }
        }
        out.sort_by(|a, b| a.env.cmp(&b.env).then_with(|| a.name.cmp(&b.name)));
        Ok(out)
    }

    // -------------------------------------------------------------------------
    // Connections CRUD
    // -------------------------------------------------------------------------

    pub fn create_connection(
        &self,
        env: Option<&str>,
        name: &str,
        spec: ConnectionProfile,
    ) -> Result<ProfileView<ConnectionProfile>, ProfileError> {
        let env = validate_profile_identifier("env", &normalize_env(env))?;
        let name = validate_profile_identifier("name", name)?;
        spec.validate()?;

        let key = profile_key(&env, ProfileKind::Connections, &name);
        if self.get_raw_checked(&key)?.is_some() {
            return Err(ProfileError::AlreadyExists {
                env,
                kind: ProfileKind::Connections.as_str().to_string(),
                name,
            });
        }

        let encrypted_spec = encrypt_connection_profile(self.cipher.as_ref(), &spec)?;
        let stored = StoredProfile {
            name: name.clone(),
            env: env.clone(),
            version: 1,
            updated_at: Utc::now(),
            spec: encrypted_spec,
        };
        self.put_json(&key, &stored)?;
        Ok(connection_view(StoredProfile { spec, ..stored }))
    }

    pub fn update_connection(
        &self,
        env: Option<&str>,
        name: &str,
        mut spec: ConnectionProfile,
    ) -> Result<ProfileView<ConnectionProfile>, ProfileError> {
        let env = validate_profile_identifier("env", &normalize_env(env))?;
        let name = validate_profile_identifier("name", name)?;
        let existing = self.get_connection_decrypted(&env, &name)?;
        spec.preserve_secrets_from(&existing.spec);
        spec.validate()?;

        let encrypted_spec = encrypt_connection_profile(self.cipher.as_ref(), &spec)?;
        let stored = StoredProfile {
            name: name.clone(),
            env: env.clone(),
            version: existing.version.saturating_add(1),
            updated_at: Utc::now(),
            spec: encrypted_spec,
        };
        self.put_json(&profile_key(&env, ProfileKind::Connections, &name), &stored)?;
        Ok(connection_view(StoredProfile { spec, ..stored }))
    }

    pub fn upsert_connection(
        &self,
        env: Option<&str>,
        name: &str,
        spec: ConnectionProfile,
    ) -> Result<ProfileView<ConnectionProfile>, ProfileError> {
        let norm_env = normalize_env(env);
        if self
            .get_raw_checked(&profile_key(&norm_env, ProfileKind::Connections, name))?
            .is_some()
        {
            self.update_connection(Some(&norm_env), name, spec)
        } else {
            self.create_connection(Some(&norm_env), name, spec)
        }
    }

    pub fn get_connection_decrypted(
        &self,
        env: &str,
        name: &str,
    ) -> Result<StoredProfile<ConnectionProfile>, ProfileError> {
        let key = profile_key(env, ProfileKind::Connections, name);
        let stored: StoredProfile<ConnectionProfile> =
            self.get_json(&key)?.ok_or_else(|| ProfileError::NotFound {
                env: env.to_string(),
                kind: ProfileKind::Connections.as_str().to_string(),
                name: name.to_string(),
            })?;
        let decrypted = decrypt_connection_profile(self.cipher.as_ref(), &stored.spec)?;
        Ok(StoredProfile {
            spec: decrypted,
            ..stored
        })
    }

    pub fn get_connection_masked(
        &self,
        env: Option<&str>,
        name: &str,
    ) -> Result<ProfileView<ConnectionProfile>, ProfileError> {
        let env = normalize_env(env);
        let stored = self.get_connection_decrypted(&env, name)?;
        Ok(connection_view(stored))
    }

    pub fn list_connections(
        &self,
        env: Option<&str>,
    ) -> Result<Vec<ProfileView<ConnectionProfile>>, ProfileError> {
        let prefix = match env.map(str::trim).filter(|s| !s.is_empty()) {
            Some(e) => format!(
                "{PROFILE_KEY_PREFIX}{e}:{}:",
                ProfileKind::Connections.as_str()
            ),
            None => PROFILE_KEY_PREFIX.to_string(),
        };
        let entries = self.scan_raw_checked(&prefix)?;
        let mut out = Vec::new();
        for (key, bytes) in entries {
            if let Some((_, kind, _)) = parse_profile_key(&key)
                && kind == ProfileKind::Connections
            {
                let stored: StoredProfile<ConnectionProfile> = serde_json::from_slice(&bytes)
                    .map_err(|e| {
                        ProfileError::Storage(format!("corrupt connection profile '{key}': {e}"))
                    })?;
                let decrypted = decrypt_connection_profile(self.cipher.as_ref(), &stored.spec)?;
                out.push(connection_view(StoredProfile {
                    spec: decrypted,
                    ..stored
                }));
            }
        }
        out.sort_by(|a, b| a.env.cmp(&b.env).then_with(|| a.name.cmp(&b.name)));
        Ok(out)
    }

    // -------------------------------------------------------------------------
    // Variables CRUD
    // -------------------------------------------------------------------------

    pub fn create_variable(
        &self,
        env: Option<&str>,
        name: &str,
        mut spec: VariableProfile,
    ) -> Result<ProfileView<VariableProfile>, ProfileError> {
        let env = validate_profile_identifier("env", &normalize_env(env))?;
        let name = validate_profile_identifier("name", name)?;
        spec.scope = validate_variable_scope(&spec.scope)?;
        spec.validate()?;

        let key = variable_key(&env, &spec.scope, &name);
        if self.get_raw_checked(&key)?.is_some() {
            return Err(ProfileError::AlreadyExists {
                env,
                kind: format!("variables (scope '{}')", spec.scope),
                name,
            });
        }

        let mut scope_vars = self.collect_scope_map_decrypted(&env, &spec.scope)?;
        scope_vars.insert(name.clone(), spec.clone());
        validate_variable_cycles(&scope_vars)?;

        let encrypted_spec = encrypt_variable_profile(self.cipher.as_ref(), &spec)?;
        let stored = StoredProfile {
            name,
            env,
            version: 1,
            updated_at: Utc::now(),
            spec: encrypted_spec,
        };
        self.put_json(&key, &stored)?;
        Ok(variable_view(StoredProfile { spec, ..stored }))
    }

    pub fn update_variable(
        &self,
        env: Option<&str>,
        scope_override: Option<&str>,
        name: &str,
        mut spec: VariableProfile,
    ) -> Result<ProfileView<VariableProfile>, ProfileError> {
        let env = validate_profile_identifier("env", &normalize_env(env))?;
        let name = validate_profile_identifier("name", name)?;
        let raw_scope = scope_override.unwrap_or(&spec.scope);
        let scope = validate_variable_scope(raw_scope)?;
        spec.scope = scope.clone();

        let existing = self.get_variable_decrypted(&env, &scope, &name)?;
        spec.preserve_secrets_from(&existing.spec);
        spec.validate()?;

        let mut scope_vars = self.collect_scope_map_decrypted(&env, &scope)?;
        scope_vars.insert(name.clone(), spec.clone());
        validate_variable_cycles(&scope_vars)?;

        let encrypted_spec = encrypt_variable_profile(self.cipher.as_ref(), &spec)?;
        let stored = StoredProfile {
            name: name.clone(),
            env: env.clone(),
            version: existing.version.saturating_add(1),
            updated_at: Utc::now(),
            spec: encrypted_spec,
        };
        self.put_json(&variable_key(&env, &scope, &name), &stored)?;
        Ok(variable_view(StoredProfile { spec, ..stored }))
    }

    pub fn upsert_variable(
        &self,
        env: Option<&str>,
        name: &str,
        mut spec: VariableProfile,
    ) -> Result<ProfileView<VariableProfile>, ProfileError> {
        let norm_env = normalize_env(env);
        let scope = validate_variable_scope(&spec.scope)?;
        spec.scope = scope.clone();
        if self
            .get_raw_checked(&variable_key(&norm_env, &scope, name))?
            .is_some()
        {
            self.update_variable(Some(&norm_env), Some(&scope), name, spec)
        } else {
            self.create_variable(Some(&norm_env), name, spec)
        }
    }

    pub fn get_variable_decrypted(
        &self,
        env: &str,
        scope: &str,
        name: &str,
    ) -> Result<StoredProfile<VariableProfile>, ProfileError> {
        let norm_scope = validate_variable_scope(scope)?;
        let key = variable_key(env, &norm_scope, name);
        let stored: StoredProfile<VariableProfile> =
            self.get_json(&key)?.ok_or_else(|| ProfileError::NotFound {
                env: env.to_string(),
                kind: format!("variables (scope '{norm_scope}')"),
                name: name.to_string(),
            })?;
        let decrypted = decrypt_variable_profile(self.cipher.as_ref(), &stored.spec)?;
        Ok(StoredProfile {
            spec: decrypted,
            ..stored
        })
    }

    pub fn get_variable_masked(
        &self,
        env: Option<&str>,
        scope: Option<&str>,
        name: &str,
    ) -> Result<ProfileView<VariableProfile>, ProfileError> {
        let env = normalize_env(env);
        let scope = scope.unwrap_or(GLOBAL_VARIABLE_SCOPE);
        let stored = self.get_variable_decrypted(&env, scope, name)?;
        Ok(variable_view(stored))
    }

    pub fn list_variables(
        &self,
        env: Option<&str>,
        scope_filter: Option<&str>,
    ) -> Result<Vec<ProfileView<VariableProfile>>, ProfileError> {
        let norm_scope_filter = match scope_filter.map(str::trim).filter(|s| !s.is_empty()) {
            Some(s) => Some(validate_variable_scope(s)?),
            None => None,
        };
        let list = self.list_variables_decrypted(env)?;
        let mut out: Vec<ProfileView<VariableProfile>> = list
            .into_iter()
            .filter(|item| {
                norm_scope_filter
                    .as_ref()
                    .is_none_or(|f| item.spec.scope == *f)
            })
            .map(variable_view)
            .collect();
        out.sort_by(|a, b| {
            a.env
                .cmp(&b.env)
                .then_with(|| a.spec.scope.cmp(&b.spec.scope))
                .then_with(|| a.name.cmp(&b.name))
        });
        Ok(out)
    }

    pub fn list_variables_decrypted(
        &self,
        env: Option<&str>,
    ) -> Result<Vec<StoredProfile<VariableProfile>>, ProfileError> {
        let prefix = match env.map(str::trim).filter(|s| !s.is_empty()) {
            Some(e) => format!(
                "{PROFILE_KEY_PREFIX}{e}:{}:",
                ProfileKind::Variables.as_str()
            ),
            None => PROFILE_KEY_PREFIX.to_string(),
        };
        let entries = self.scan_raw_checked(&prefix)?;
        let mut out = Vec::new();
        for (key, bytes) in entries {
            if let Some((_, _scope, _name)) = parse_variable_key(&key) {
                let stored: StoredProfile<VariableProfile> = serde_json::from_slice(&bytes)
                    .map_err(|e| {
                        ProfileError::Storage(format!("corrupt variable profile '{key}': {e}"))
                    })?;
                let decrypted = decrypt_variable_profile(self.cipher.as_ref(), &stored.spec)?;
                out.push(StoredProfile {
                    spec: decrypted,
                    ..stored
                });
            }
        }
        Ok(out)
    }

    pub fn delete_variable(
        &self,
        env: Option<&str>,
        scope: Option<&str>,
        name: &str,
    ) -> Result<(), ProfileError> {
        let env = validate_profile_identifier("env", &normalize_env(env))?;
        let name = validate_profile_identifier("name", name)?;
        let scope = validate_variable_scope(scope.unwrap_or(GLOBAL_VARIABLE_SCOPE))?;
        let key = variable_key(&env, &scope, &name);

        if self.get_raw_checked(&key)?.is_none() {
            return Err(ProfileError::NotFound {
                env,
                kind: format!("variables (scope '{scope}')"),
                name,
            });
        }

        self.store
            .delete_raw(&key)
            .map_err(|e| ProfileError::Storage(e.to_string()))?;
        Ok(())
    }

    fn collect_scope_map_decrypted(
        &self,
        env: &str,
        scope: &str,
    ) -> Result<HashMap<String, VariableProfile>, ProfileError> {
        let mut map = HashMap::new();
        for item in self.list_variables_decrypted(Some(env))? {
            if item.spec.scope == scope {
                map.insert(item.name, item.spec);
            }
        }
        Ok(map)
    }

    // -------------------------------------------------------------------------
    // Environments & Referential Delete Protection
    // -------------------------------------------------------------------------

    /// Lists all environment namespaces currently holding profiles (always including `"default"`).
    pub fn list_environments(&self) -> Result<Vec<EnvironmentSummary>, ProfileError> {
        let mut counts: BTreeMap<String, (usize, usize, usize, usize)> = BTreeMap::new();
        counts.insert(DEFAULT_ENV.to_string(), (0, 0, 0, 0));

        for (key, _) in self.scan_raw_checked(PROFILE_KEY_PREFIX)? {
            if let Some((env, kind, _)) = parse_profile_key(&key) {
                let entry = counts.entry(env).or_insert((0, 0, 0, 0));
                match kind {
                    ProfileKind::Auth => entry.0 += 1,
                    ProfileKind::Tls => entry.1 += 1,
                    ProfileKind::Connections => entry.2 += 1,
                    ProfileKind::Variables => entry.3 += 1,
                }
            }
        }

        Ok(counts
            .into_iter()
            .map(
                |(name, (auth_count, tls_count, connection_count, variable_count))| {
                    EnvironmentSummary {
                        name,
                        auth_count,
                        tls_count,
                        connection_count,
                        variable_count,
                    }
                },
            )
            .collect())
    }

    /// Deletes a profile, returning `Conflict` if any connection or auth profile still references it unless `force` is true.
    pub fn delete(
        &self,
        env: Option<&str>,
        kind: ProfileKind,
        name: &str,
        force: bool,
    ) -> Result<(), ProfileError> {
        if kind == ProfileKind::Variables {
            return self.delete_variable(env, Some(GLOBAL_VARIABLE_SCOPE), name);
        }

        let env = validate_profile_identifier("env", &normalize_env(env))?;
        let name = validate_profile_identifier("name", name)?;
        let key = profile_key(&env, kind, &name);

        if self.get_raw_checked(&key)?.is_none() {
            return Err(ProfileError::NotFound {
                env,
                kind: kind.as_str().to_string(),
                name,
            });
        }

        if !force && matches!(kind, ProfileKind::Auth | ProfileKind::Tls) {
            let refs = self.find_referencers(&env, kind, &name)?;
            if !refs.is_empty() {
                return Err(ProfileError::Conflict {
                    message: format!(
                        "cannot delete {} profile '{}/{}': still referenced by {}",
                        kind.as_str(),
                        env,
                        name,
                        refs.join(", ")
                    ),
                    referencing_connections: refs,
                });
            }
        }

        self.store
            .delete_raw(&key)
            .map_err(|e| ProfileError::Storage(e.to_string()))?;
        Ok(())
    }

    fn find_referencers(
        &self,
        target_env: &str,
        kind: ProfileKind,
        name: &str,
    ) -> Result<Vec<String>, ProfileError> {
        let mut refs = Vec::new();

        for conn in self.list_connections(None)? {
            let referenced = match kind {
                ProfileKind::Auth => conn.spec.auth_profile.as_deref() == Some(name),
                ProfileKind::Tls => conn.spec.tls_profile.as_deref() == Some(name),
                ProfileKind::Connections | ProfileKind::Variables => false,
            };
            if !referenced {
                continue;
            }
            let resolves_to_target = if conn.env == target_env {
                true
            } else if target_env == DEFAULT_ENV {
                self.get_raw_checked(&profile_key(&conn.env, kind, name))?
                    .is_none()
            } else {
                false
            };
            if resolves_to_target {
                refs.push(format!("{}/{}", conn.env, conn.name));
            }
        }

        if kind == ProfileKind::Tls {
            for auth in self.list_auth(None)? {
                if auth.spec.referenced_tls_profile() == Some(name) {
                    let resolves_to_target = if auth.env == target_env {
                        true
                    } else if target_env == DEFAULT_ENV {
                        self.get_raw_checked(&profile_key(&auth.env, ProfileKind::Tls, name))?
                            .is_none()
                    } else {
                        false
                    };
                    if resolves_to_target {
                        refs.push(format!("auth:{}/{}", auth.env, auth.name));
                    }
                }
            }
        }

        refs.sort();
        refs.dedup();
        Ok(refs)
    }

    /// Resolves an auth profile in `(env, name)` with fallback to `("default", name)`.
    pub fn resolve_auth(
        &self,
        env: &str,
        name: &str,
    ) -> Result<Option<StoredProfile<AuthProfile>>, ProfileError> {
        if let Some(found) = self.get_auth_opt(env, name)? {
            return Ok(Some(found));
        }
        if env != DEFAULT_ENV {
            return self.get_auth_opt(DEFAULT_ENV, name);
        }
        Ok(None)
    }

    /// Resolves a TLS profile in `(env, name)` with fallback to `("default", name)`.
    pub fn resolve_tls(
        &self,
        env: &str,
        name: &str,
    ) -> Result<Option<StoredProfile<TlsProfile>>, ProfileError> {
        if let Some(found) = self.get_tls_opt(env, name)? {
            return Ok(Some(found));
        }
        if env != DEFAULT_ENV {
            return self.get_tls_opt(DEFAULT_ENV, name);
        }
        Ok(None)
    }

    /// Resolves a connection profile in `(env, name)` with fallback to `("default", name)`.
    pub fn resolve_connection(
        &self,
        env: &str,
        name: &str,
    ) -> Result<Option<StoredProfile<ConnectionProfile>>, ProfileError> {
        if let Some(found) = self.get_connection_opt(env, name)? {
            return Ok(Some(found));
        }
        if env != DEFAULT_ENV {
            return self.get_connection_opt(DEFAULT_ENV, name);
        }
        Ok(None)
    }

    fn get_auth_opt(
        &self,
        env: &str,
        name: &str,
    ) -> Result<Option<StoredProfile<AuthProfile>>, ProfileError> {
        match self.get_auth_decrypted(env, name) {
            Ok(v) => Ok(Some(v)),
            Err(ProfileError::NotFound { .. }) => Ok(None),
            Err(e) => Err(e),
        }
    }

    fn get_tls_opt(
        &self,
        env: &str,
        name: &str,
    ) -> Result<Option<StoredProfile<TlsProfile>>, ProfileError> {
        match self.get_tls_decrypted(env, name) {
            Ok(v) => Ok(Some(v)),
            Err(ProfileError::NotFound { .. }) => Ok(None),
            Err(e) => Err(e),
        }
    }

    fn get_connection_opt(
        &self,
        env: &str,
        name: &str,
    ) -> Result<Option<StoredProfile<ConnectionProfile>>, ProfileError> {
        match self.get_connection_decrypted(env, name) {
            Ok(v) => Ok(Some(v)),
            Err(ProfileError::NotFound { .. }) => Ok(None),
            Err(e) => Err(e),
        }
    }

    fn get_raw_checked(&self, key: &str) -> Result<Option<Vec<u8>>, ProfileError> {
        self.store
            .get_raw(key)
            .map_err(|e| ProfileError::Storage(e.to_string()))
    }

    fn scan_raw_checked(&self, prefix: &str) -> Result<Vec<(String, Vec<u8>)>, ProfileError> {
        self.store
            .scan_prefix_raw(prefix)
            .map_err(|e| ProfileError::Storage(e.to_string()))
    }

    fn put_json<T: Serialize>(&self, key: &str, value: &T) -> Result<(), ProfileError> {
        let bytes = serde_json::to_vec(value)
            .map_err(|e| ProfileError::Storage(format!("failed to serialize profile: {e}")))?;
        self.store
            .put_raw(key, &bytes)
            .map_err(|e| ProfileError::Storage(e.to_string()))
    }

    fn get_json<T: for<'de> Deserialize<'de>>(&self, key: &str) -> Result<Option<T>, ProfileError> {
        let Some(bytes) = self.get_raw_checked(key)? else {
            return Ok(None);
        };
        let parsed = serde_json::from_slice(&bytes)
            .map_err(|e| ProfileError::Storage(format!("corrupt profile JSON at '{key}': {e}")))?;
        Ok(Some(parsed))
    }

    /// Exports decrypted profiles for `env` (and `"default"` when `env != "default"`) for scoped worker dispatch.
    pub fn export_env_profiles_file(&self, env: &str) -> Result<ProfilesFile, ProfileError> {
        let norm_env = validate_profile_identifier("env", &normalize_env(Some(env)))?;
        let mut envs = vec![norm_env.clone()];
        if norm_env != DEFAULT_ENV {
            envs.push(DEFAULT_ENV.to_string());
        }
        let mut file = ProfilesFile::default();
        for target_env in envs {
            let mut sec = EnvironmentProfilesSection::default();
            let prefix = format!("{PROFILE_KEY_PREFIX}{target_env}:");
            for (key, bytes) in self.scan_raw_checked(&prefix)? {
                let Some((key_env, kind, name)) = parse_profile_key(&key) else {
                    continue;
                };
                if key_env != target_env {
                    continue;
                }
                match kind {
                    ProfileKind::Auth => {
                        let stored: StoredProfile<AuthProfile> = serde_json::from_slice(&bytes)
                            .map_err(|e| {
                                ProfileError::Storage(format!("corrupt auth profile '{key}': {e}"))
                            })?;
                        let decrypted = decrypt_auth_profile(self.cipher.as_ref(), &stored.spec)?;
                        sec.auth_profiles.insert(name, decrypted);
                    }
                    ProfileKind::Tls => {
                        let stored: StoredProfile<TlsProfile> = serde_json::from_slice(&bytes)
                            .map_err(|e| {
                                ProfileError::Storage(format!("corrupt tls profile '{key}': {e}"))
                            })?;
                        let decrypted = decrypt_tls_profile(self.cipher.as_ref(), &stored.spec)?;
                        sec.tls_profiles.insert(name, decrypted);
                    }
                    ProfileKind::Connections => {
                        let stored: StoredProfile<ConnectionProfile> =
                            serde_json::from_slice(&bytes).map_err(|e| {
                                ProfileError::Storage(format!(
                                    "corrupt connection profile '{key}': {e}"
                                ))
                            })?;
                        let decrypted =
                            decrypt_connection_profile(self.cipher.as_ref(), &stored.spec)?;
                        sec.connections.insert(name, decrypted);
                    }
                    ProfileKind::Variables => {}
                }
            }
            let mut var_groups: BTreeMap<String, Vec<VariableYamlObject>> = BTreeMap::new();
            for stored in self.list_variables_decrypted(Some(&target_env))? {
                let obj = VariableYamlObject {
                    value: VariableYamlValueField::Tagged(stored.spec.value),
                    scope: stored.spec.scope,
                    secret: stored.spec.secret,
                    description: stored.spec.description,
                };
                var_groups.entry(stored.name).or_default().push(obj);
            }
            for (name, items) in var_groups {
                sec.variables
                    .insert(name, VariableYamlEntry::Multiple(items));
            }
            file.environments.insert(target_env, sec);
        }
        Ok(file)
    }
}

fn auth_view(stored: StoredProfile<AuthProfile>) -> ProfileView<AuthProfile> {
    let (masked_spec, has_secret) = stored.spec.masked();
    ProfileView {
        name: stored.name,
        env: stored.env,
        version: stored.version,
        updated_at: stored.updated_at,
        has_secret,
        tls_metadata: None,
        spec: masked_spec,
    }
}

fn tls_view(
    stored: StoredProfile<TlsProfile>,
    tls_metadata: Option<TlsCertMetadata>,
) -> ProfileView<TlsProfile> {
    let (masked_spec, has_secret) = stored.spec.masked();
    ProfileView {
        name: stored.name,
        env: stored.env,
        version: stored.version,
        updated_at: stored.updated_at,
        has_secret,
        tls_metadata,
        spec: masked_spec,
    }
}

fn connection_view(stored: StoredProfile<ConnectionProfile>) -> ProfileView<ConnectionProfile> {
    let (masked_spec, has_secret) = stored.spec.masked();
    ProfileView {
        name: stored.name,
        env: stored.env,
        version: stored.version,
        updated_at: stored.updated_at,
        has_secret,
        tls_metadata: None,
        spec: masked_spec,
    }
}

fn variable_view(stored: StoredProfile<VariableProfile>) -> ProfileView<VariableProfile> {
    let (masked_spec, has_secret) = stored.spec.masked();
    ProfileView {
        name: stored.name,
        env: stored.env,
        version: stored.version,
        updated_at: stored.updated_at,
        has_secret,
        tls_metadata: None,
        spec: masked_spec,
    }
}

// =============================================================================
// YAML File Loader & Unified Runtime Registry
// =============================================================================

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(untagged)]
pub enum VariableYamlScalar {
    Bool(bool),
    Integer(i64),
    Float(f64),
    String(String),
}

impl VariableYamlScalar {
    fn into_variable_value(self) -> VariableValue {
        match self {
            Self::Bool(b) => VariableValue::Bool(b),
            Self::Integer(n) => VariableValue::Integer(n),
            Self::Float(f) => VariableValue::Float(f),
            Self::String(s) => VariableValue::String(s),
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(untagged)]
pub enum VariableYamlValueField {
    Tagged(VariableValue),
    Scalar(VariableYamlScalar),
}

impl VariableYamlValueField {
    fn into_variable_value(self) -> VariableValue {
        match self {
            Self::Tagged(v) => v,
            Self::Scalar(s) => s.into_variable_value(),
        }
    }
}

fn default_yaml_var_scope() -> String {
    GLOBAL_VARIABLE_SCOPE.to_string()
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct VariableYamlObject {
    pub value: VariableYamlValueField,
    #[serde(default = "default_yaml_var_scope")]
    pub scope: String,
    #[serde(default)]
    pub secret: bool,
    #[serde(default)]
    pub description: Option<String>,
}

impl VariableYamlObject {
    fn into_profile(self) -> VariableProfile {
        VariableProfile {
            value: self.value.into_variable_value(),
            scope: self.scope,
            secret: self.secret,
            description: self.description,
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(untagged)]
pub enum VariableYamlEntry {
    Scalar(VariableYamlScalar),
    Object(VariableYamlObject),
    Multiple(Vec<VariableYamlObject>),
}

impl VariableYamlEntry {
    fn into_profiles(self) -> Vec<VariableProfile> {
        match self {
            Self::Scalar(s) => vec![VariableProfile {
                value: s.into_variable_value(),
                scope: GLOBAL_VARIABLE_SCOPE.to_string(),
                secret: false,
                description: None,
            }],
            Self::Object(obj) => vec![obj.into_profile()],
            Self::Multiple(items) => items
                .into_iter()
                .map(VariableYamlObject::into_profile)
                .collect(),
        }
    }
}

#[derive(Debug, Default, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct EnvironmentProfilesSection {
    #[serde(default)]
    pub auth_profiles: HashMap<String, AuthProfile>,
    #[serde(default)]
    pub tls_profiles: HashMap<String, TlsProfile>,
    #[serde(default)]
    pub connections: HashMap<String, ConnectionProfile>,
    #[serde(default)]
    pub variables: HashMap<String, VariableYamlEntry>,
}

/// Top-level schema for `~/.atlasuri/profiles.yaml` and `--profiles <file>`.
#[derive(Debug, Default, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ProfilesFile {
    #[serde(default)]
    pub environments: HashMap<String, EnvironmentProfilesSection>,
    #[serde(default)]
    pub auth_profiles: HashMap<String, AuthProfile>,
    #[serde(default)]
    pub tls_profiles: HashMap<String, TlsProfile>,
    #[serde(default)]
    pub connections: HashMap<String, ConnectionProfile>,
    #[serde(default)]
    pub variables: HashMap<String, VariableYamlEntry>,
}

/// Validated in-memory profile overlay loaded from a YAML file.
#[derive(Debug, Default, Clone)]
pub struct FileProfilesOverlay {
    auth: HashMap<(String, String), StoredProfile<AuthProfile>>,
    tls: HashMap<(String, String), StoredProfile<TlsProfile>>,
    connections: HashMap<(String, String), StoredProfile<ConnectionProfile>>,
    variables: HashMap<(String, String, String), StoredProfile<VariableProfile>>,
}

/// Loads and validates `profiles.yaml` files for CLI runs and server seeding.
pub struct FileProfileLoader;

impl FileProfileLoader {
    /// Reads and validates a YAML profiles file from disk.
    pub fn load_file(path: &Path) -> Result<FileProfilesOverlay, ProfileError> {
        let raw = std::fs::read_to_string(path).map_err(|e| {
            ProfileError::Storage(format!(
                "failed to read profiles file '{}': {e}",
                path.display()
            ))
        })?;
        Self::from_yaml_str(&raw)
    }

    /// Parses and validates a YAML profiles document.
    pub fn from_yaml_str(yaml: &str) -> Result<FileProfilesOverlay, ProfileError> {
        let parsed: ProfilesFile = serde_yaml::from_str(yaml)
            .map_err(|e| ProfileError::Validation(format!("invalid profiles YAML: {e}")))?;
        Self::from_profiles_file(parsed)
    }

    /// Validates an already-deserialized [`ProfilesFile`] (used by workers receiving scoped bundles).
    pub fn from_profiles_file(parsed: ProfilesFile) -> Result<FileProfilesOverlay, ProfileError> {
        let now = Utc::now();
        let mut overlay = FileProfilesOverlay::default();

        let mut sections: Vec<(String, EnvironmentProfilesSection)> = Vec::new();
        if !parsed.auth_profiles.is_empty()
            || !parsed.tls_profiles.is_empty()
            || !parsed.connections.is_empty()
            || !parsed.variables.is_empty()
        {
            sections.push((
                DEFAULT_ENV.to_string(),
                EnvironmentProfilesSection {
                    auth_profiles: parsed.auth_profiles,
                    tls_profiles: parsed.tls_profiles,
                    connections: parsed.connections,
                    variables: parsed.variables,
                },
            ));
        }
        for (env_name, sec) in parsed.environments {
            let valid_env = validate_profile_identifier("env", &env_name)?;
            sections.push((valid_env, sec));
        }

        let mut cycle_groups: HashMap<(String, String), HashMap<String, VariableProfile>> =
            HashMap::new();

        for (env, sec) in sections {
            for (name, spec) in sec.auth_profiles {
                let valid_name = validate_profile_identifier("auth_profile", &name)?;
                spec.validate()?;
                overlay.auth.insert(
                    (env.clone(), valid_name.clone()),
                    StoredProfile {
                        name: valid_name,
                        env: env.clone(),
                        version: 1,
                        updated_at: now,
                        spec,
                    },
                );
            }
            for (name, spec) in sec.tls_profiles {
                let valid_name = validate_profile_identifier("tls_profile", &name)?;
                spec.validate()?;
                overlay.tls.insert(
                    (env.clone(), valid_name.clone()),
                    StoredProfile {
                        name: valid_name,
                        env: env.clone(),
                        version: 1,
                        updated_at: now,
                        spec,
                    },
                );
            }
            for (name, spec) in sec.connections {
                let valid_name = validate_profile_identifier("connection", &name)?;
                spec.validate()?;
                overlay.connections.insert(
                    (env.clone(), valid_name.clone()),
                    StoredProfile {
                        name: valid_name,
                        env: env.clone(),
                        version: 1,
                        updated_at: now,
                        spec,
                    },
                );
            }
            for (name, entry) in sec.variables {
                let valid_name = validate_profile_identifier("variable", &name)?;
                for mut spec in entry.into_profiles() {
                    spec.scope = validate_variable_scope(&spec.scope)?;
                    spec.validate()?;
                    let key = (env.clone(), spec.scope.clone(), valid_name.clone());
                    if overlay.variables.contains_key(&key) {
                        return Err(ProfileError::Validation(format!(
                            "duplicate variable '{valid_name}' in env '{env}' scope '{}'",
                            spec.scope
                        )));
                    }
                    cycle_groups
                        .entry((env.clone(), spec.scope.clone()))
                        .or_default()
                        .insert(valid_name.clone(), spec.clone());
                    overlay.variables.insert(
                        key,
                        StoredProfile {
                            name: valid_name.clone(),
                            env: env.clone(),
                            version: 1,
                            updated_at: now,
                            spec,
                        },
                    );
                }
            }
        }

        for scope_map in cycle_groups.values() {
            validate_variable_cycles(scope_map)?;
        }

        Ok(overlay)
    }

    /// Loads `~/.atlasuri/profiles.yaml` if it exists; returns `Ok(None)` if absent.
    pub fn load_default_user_file() -> Result<Option<FileProfilesOverlay>, ProfileError> {
        let Some(mut path) = dirs::home_dir() else {
            return Ok(None);
        };
        path.push(".atlasuri");
        path.push("profiles.yaml");
        if !path.exists() {
            return Ok(None);
        }
        Self::load_file(&path).map(Some)
    }
}

impl FileProfilesOverlay {
    /// Seeds all loaded profiles into `store` (creating or updating existing entries).
    pub fn seed_into_store(&self, store: &ProfileStore) -> Result<usize, ProfileError> {
        let mut count = 0usize;
        for ((env, name), item) in &self.auth {
            store.upsert_auth(Some(env), name, item.spec.clone())?;
            count += 1;
        }
        for ((env, name), item) in &self.tls {
            store.upsert_tls(Some(env), name, item.spec.clone())?;
            count += 1;
        }
        for ((env, name), item) in &self.connections {
            store.upsert_connection(Some(env), name, item.spec.clone())?;
            count += 1;
        }
        for ((env, _scope, name), item) in &self.variables {
            store.upsert_variable(Some(env), name, item.spec.clone())?;
            count += 1;
        }
        Ok(count)
    }
}

/// Unified runtime profile resolver combining an optional SQL store and an optional YAML file overlay.
#[derive(Debug, Clone, Default)]
pub struct ProfileRegistry {
    store: Option<Arc<ProfileStore>>,
    overlay: Option<Arc<FileProfilesOverlay>>,
}

impl ProfileRegistry {
    /// Creates an empty registry.
    #[must_use]
    pub fn empty() -> Self {
        Self::default()
    }

    /// Creates a registry backed by SQL store and an optional YAML file overlay.
    #[must_use]
    pub fn new(
        store: Option<Arc<ProfileStore>>,
        overlay: Option<Arc<FileProfilesOverlay>>,
    ) -> Self {
        Self { store, overlay }
    }

    /// Collects raw variable definitions applying 2D precedence `(env, test_namespace) -> ... -> (default, *)`.
    pub fn collect_effective_raw_variables(
        &self,
        env: &str,
        test_namespace: Option<&str>,
    ) -> Result<HashMap<String, StoredProfile<VariableProfile>>, ProfileError> {
        let norm_env = normalize_env(Some(env));
        let scopes = candidate_scopes(test_namespace);
        let mut env_order = vec![norm_env.clone()];
        if norm_env != DEFAULT_ENV {
            env_order.push(DEFAULT_ENV.to_string());
        }

        // Index overlay and sled items by (env, scope) once so lookup walks in exact 2D priority order.
        let mut overlay_index: HashMap<(String, String), Vec<StoredProfile<VariableProfile>>> =
            HashMap::new();
        if let Some(overlay) = &self.overlay {
            for ((item_env, item_scope, _), stored) in &overlay.variables {
                if env_order.iter().any(|e| e == item_env) {
                    overlay_index
                        .entry((item_env.clone(), item_scope.clone()))
                        .or_default()
                        .push(stored.clone());
                }
            }
        }

        let mut store_index: HashMap<(String, String), Vec<StoredProfile<VariableProfile>>> =
            HashMap::new();
        if let Some(store) = &self.store {
            for target_env in &env_order {
                for stored in store.list_variables_decrypted(Some(target_env))? {
                    store_index
                        .entry((stored.env.clone(), stored.spec.scope.clone()))
                        .or_default()
                        .push(stored);
                }
            }
        }

        let mut collected: HashMap<String, StoredProfile<VariableProfile>> = HashMap::new();
        for target_env in &env_order {
            for scope in &scopes {
                let key = (target_env.clone(), scope.clone());
                if let Some(items) = overlay_index.get(&key) {
                    for stored in items {
                        collected
                            .entry(stored.name.clone())
                            .or_insert_with(|| stored.clone());
                    }
                }
                if let Some(items) = store_index.get(&key) {
                    for stored in items {
                        collected
                            .entry(stored.name.clone())
                            .or_insert_with(|| stored.clone());
                    }
                }
            }
        }

        Ok(collected)
    }

    /// Resolves all effective global variables for `(env, test_namespace)` asynchronously.
    pub async fn resolve_variables(
        &self,
        env: &str,
        test_namespace: Option<&str>,
        resolver: &CompositeSecretResolver,
    ) -> Result<ResolvedVariables, ProfileError> {
        let raw = self.collect_effective_raw_variables(env, test_namespace)?;
        resolve_variable_graph(raw, resolver).await
    }

    /// Resolves all effective global variables for `(env, test_namespace)` synchronously.
    pub fn resolve_variables_sync(
        &self,
        env: &str,
        test_namespace: Option<&str>,
        resolver: &CompositeSecretResolver,
    ) -> Result<ResolvedVariables, ProfileError> {
        let raw = self.collect_effective_raw_variables(env, test_namespace)?;
        resolve_variable_graph_sync(raw, resolver)
    }

    /// Resolves an auth profile using `(env, name)` then `("default", name)` fallback.
    pub fn resolve_auth(
        &self,
        env: &str,
        name: &str,
    ) -> Result<Option<StoredProfile<AuthProfile>>, ProfileError> {
        self.resolve_auth_with_vars(env, name, None, false)
    }

    /// Resolves an auth profile and optionally interpolates `{{var}}` placeholders in memory.
    pub fn resolve_auth_with_vars(
        &self,
        env: &str,
        name: &str,
        vars: Option<&ResolvedVariables>,
        strict: bool,
    ) -> Result<Option<StoredProfile<AuthProfile>>, ProfileError> {
        let found = self.resolve_raw_auth(env, name)?;
        match (found, vars) {
            (Some(mut stored), Some(v)) => {
                stored.spec = interpolate_auth_profile(&stored.spec, v, strict)?;
                Ok(Some(stored))
            }
            (other, _) => Ok(other),
        }
    }

    fn resolve_raw_auth(
        &self,
        env: &str,
        name: &str,
    ) -> Result<Option<StoredProfile<AuthProfile>>, ProfileError> {
        let norm_env = normalize_env(Some(env));
        if let Some(overlay) = &self.overlay
            && let Some(found) = overlay.auth.get(&(norm_env.clone(), name.to_string()))
        {
            return Ok(Some(found.clone()));
        }
        if let Some(store) = &self.store
            && let Some(found) = store_get_exact_auth(store, &norm_env, name)?
        {
            return Ok(Some(found));
        }
        if norm_env != DEFAULT_ENV {
            if let Some(overlay) = &self.overlay
                && let Some(found) = overlay
                    .auth
                    .get(&(DEFAULT_ENV.to_string(), name.to_string()))
            {
                return Ok(Some(found.clone()));
            }
            if let Some(store) = &self.store
                && let Some(found) = store_get_exact_auth(store, DEFAULT_ENV, name)?
            {
                return Ok(Some(found));
            }
        }
        Ok(None)
    }

    /// Resolves a TLS profile using `(env, name)` then `("default", name)` fallback.
    pub fn resolve_tls(
        &self,
        env: &str,
        name: &str,
    ) -> Result<Option<StoredProfile<TlsProfile>>, ProfileError> {
        let norm_env = normalize_env(Some(env));
        if let Some(overlay) = &self.overlay
            && let Some(found) = overlay.tls.get(&(norm_env.clone(), name.to_string()))
        {
            return Ok(Some(found.clone()));
        }
        if let Some(store) = &self.store
            && let Some(found) = store_get_exact_tls(store, &norm_env, name)?
        {
            return Ok(Some(found));
        }
        if norm_env != DEFAULT_ENV {
            if let Some(overlay) = &self.overlay
                && let Some(found) = overlay
                    .tls
                    .get(&(DEFAULT_ENV.to_string(), name.to_string()))
            {
                return Ok(Some(found.clone()));
            }
            if let Some(store) = &self.store
                && let Some(found) = store_get_exact_tls(store, DEFAULT_ENV, name)?
            {
                return Ok(Some(found));
            }
        }
        Ok(None)
    }

    /// Resolves a connection profile using `(env, name)` then `("default", name)` fallback.
    pub fn resolve_connection(
        &self,
        env: &str,
        name: &str,
    ) -> Result<Option<StoredProfile<ConnectionProfile>>, ProfileError> {
        self.resolve_connection_with_vars(env, name, None, false)
    }

    /// Resolves a connection profile and optionally interpolates `{{var}}` placeholders in memory.
    pub fn resolve_connection_with_vars(
        &self,
        env: &str,
        name: &str,
        vars: Option<&ResolvedVariables>,
        strict: bool,
    ) -> Result<Option<StoredProfile<ConnectionProfile>>, ProfileError> {
        let found = self.resolve_raw_connection(env, name)?;
        match (found, vars) {
            (Some(mut stored), Some(v)) => {
                stored.spec = interpolate_connection_profile(&stored.spec, v, strict)?;
                Ok(Some(stored))
            }
            (other, _) => Ok(other),
        }
    }

    fn resolve_raw_connection(
        &self,
        env: &str,
        name: &str,
    ) -> Result<Option<StoredProfile<ConnectionProfile>>, ProfileError> {
        let norm_env = normalize_env(Some(env));
        if let Some(overlay) = &self.overlay
            && let Some(found) = overlay
                .connections
                .get(&(norm_env.clone(), name.to_string()))
        {
            return Ok(Some(found.clone()));
        }
        if let Some(store) = &self.store
            && let Some(found) = store_get_exact_connection(store, &norm_env, name)?
        {
            return Ok(Some(found));
        }
        if norm_env != DEFAULT_ENV {
            if let Some(overlay) = &self.overlay
                && let Some(found) = overlay
                    .connections
                    .get(&(DEFAULT_ENV.to_string(), name.to_string()))
            {
                return Ok(Some(found.clone()));
            }
            if let Some(store) = &self.store
                && let Some(found) = store_get_exact_connection(store, DEFAULT_ENV, name)?
            {
                return Ok(Some(found));
            }
        }
        Ok(None)
    }
}

fn store_get_exact_auth(
    store: &ProfileStore,
    env: &str,
    name: &str,
) -> Result<Option<StoredProfile<AuthProfile>>, ProfileError> {
    match store.get_auth_decrypted(env, name) {
        Ok(v) => Ok(Some(v)),
        Err(ProfileError::NotFound { .. }) => Ok(None),
        Err(e) => Err(e),
    }
}

fn store_get_exact_tls(
    store: &ProfileStore,
    env: &str,
    name: &str,
) -> Result<Option<StoredProfile<TlsProfile>>, ProfileError> {
    match store.get_tls_decrypted(env, name) {
        Ok(v) => Ok(Some(v)),
        Err(ProfileError::NotFound { .. }) => Ok(None),
        Err(e) => Err(e),
    }
}

fn store_get_exact_connection(
    store: &ProfileStore,
    env: &str,
    name: &str,
) -> Result<Option<StoredProfile<ConnectionProfile>>, ProfileError> {
    match store.get_connection_decrypted(env, name) {
        Ok(v) => Ok(Some(v)),
        Err(ProfileError::NotFound { .. }) => Ok(None),
        Err(e) => Err(e),
    }
}
