use crate::profiles::models::{
    AuthProfile, ConnectionProfile, ProfileError, TlsProfile, VariableProfile, VariableValue,
};
use aes_gcm::aead::{Aead, KeyInit};
use aes_gcm::{Aes256Gcm, Nonce};
use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STD;
use rand::Rng as _;
use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::sync::Arc;
use tracing::info;

const ENVELOPE_PREFIX: &str = "enc:v1:";
const KEY_LEN: usize = 32;
const NONCE_LEN: usize = 12;

/// Encrypts and decrypts sensitive profile fields at rest.
pub trait SecretCipher: Send + Sync {
    /// Encrypts `plaintext` into a versioned ciphertext envelope.
    fn encrypt(&self, plaintext: &str) -> Result<String, ProfileError>;

    /// Decrypts a stored envelope, returning plaintext if not yet encrypted.
    fn decrypt(&self, stored: &str) -> Result<String, ProfileError>;
}

/// AES-256-GCM implementation storing values as `enc:v1:<key_id>:<base64(nonce || ciphertext)>`.
#[derive(Clone)]
pub struct Aes256GcmCipher {
    key_id: String,
    key_bytes: [u8; KEY_LEN],
}

impl Drop for Aes256GcmCipher {
    fn drop(&mut self) {
        // SAFETY: `&mut self` guarantees exclusive access before deallocation.
        for b in &mut self.key_bytes {
            unsafe {
                std::ptr::write_volatile(b, 0);
            }
        }
    }
}

impl std::fmt::Debug for Aes256GcmCipher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Aes256GcmCipher")
            .field("key_id", &self.key_id)
            .field("key_bytes", &"[REDACTED]")
            .finish()
    }
}

impl Aes256GcmCipher {
    /// Creates a cipher directly from a 32-byte master key.
    #[must_use]
    pub fn from_key_bytes(key_bytes: [u8; KEY_LEN]) -> Self {
        let key_id = derive_key_id(&key_bytes);
        Self { key_id, key_bytes }
    }

    /// Loads the master key from `ATLASURI_MASTER_KEY` or `<data_dir>/master.key` (auto-creating `0600` key file).
    pub fn from_env_or_dir(data_dir: &Path) -> Result<Self, ProfileError> {
        if let Ok(raw) = std::env::var("ATLASURI_MASTER_KEY") {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                let bytes = decode_master_key(trimmed)?;
                return Ok(Self::from_key_bytes(bytes));
            }
        }

        let key_path = data_dir.join("master.key");
        if key_path.exists() {
            let content = fs::read_to_string(&key_path).map_err(|e| {
                ProfileError::Crypto(format!(
                    "failed to read master key '{}': {e}",
                    key_path.display()
                ))
            })?;
            let bytes = decode_master_key(content.trim())?;
            return Ok(Self::from_key_bytes(bytes));
        }

        fs::create_dir_all(data_dir).map_err(|e| {
            ProfileError::Crypto(format!(
                "failed to create data directory '{}': {e}",
                data_dir.display()
            ))
        })?;

        let mut key_bytes = [0u8; KEY_LEN];
        rand::rng().fill_bytes(&mut key_bytes);
        let encoded = hex::encode(key_bytes);

        write_key_file_restricted(&key_path, &encoded)?;
        info!(
            path = %key_path.display(),
            "generated local AES-256-GCM master key (0600) for profile secrets; set ATLASURI_MASTER_KEY in production"
        );

        Ok(Self::from_key_bytes(key_bytes))
    }
}

impl SecretCipher for Aes256GcmCipher {
    fn encrypt(&self, plaintext: &str) -> Result<String, ProfileError> {
        if plaintext.is_empty() || plaintext.starts_with(ENVELOPE_PREFIX) {
            return Ok(plaintext.to_string());
        }
        let cipher = Aes256Gcm::new_from_slice(&self.key_bytes)
            .map_err(|e| ProfileError::Crypto(format!("invalid AES-256-GCM key: {e}")))?;
        let mut nonce_bytes = [0u8; NONCE_LEN];
        rand::rng().fill_bytes(&mut nonce_bytes);
        let nonce = Nonce::from_slice(&nonce_bytes);
        let ciphertext = cipher
            .encrypt(nonce, plaintext.as_bytes())
            .map_err(|e| ProfileError::Crypto(format!("encryption failed: {e}")))?;

        let mut combined = Vec::with_capacity(NONCE_LEN + ciphertext.len());
        combined.extend_from_slice(&nonce_bytes);
        combined.extend_from_slice(&ciphertext);
        let b64 = BASE64_STD.encode(combined);
        Ok(format!("{ENVELOPE_PREFIX}{}:{b64}", self.key_id))
    }

    fn decrypt(&self, stored: &str) -> Result<String, ProfileError> {
        let Some(rest) = stored.strip_prefix(ENVELOPE_PREFIX) else {
            return Ok(stored.to_string());
        };
        let (key_id, b64_payload) = rest.split_once(':').ok_or_else(|| {
            ProfileError::Crypto("malformed encrypted secret envelope".to_string())
        })?;
        if key_id != self.key_id {
            return Err(ProfileError::Crypto(format!(
                "master key mismatch (envelope key_id '{key_id}' != active '{}')",
                self.key_id
            )));
        }

        let decoded = BASE64_STD
            .decode(b64_payload)
            .map_err(|e| ProfileError::Crypto(format!("invalid base64 secret payload: {e}")))?;
        if decoded.len() <= NONCE_LEN {
            return Err(ProfileError::Crypto(
                "corrupt encrypted secret payload: too short".to_string(),
            ));
        }
        let (nonce_bytes, ciphertext) = decoded.split_at(NONCE_LEN);
        let cipher = Aes256Gcm::new_from_slice(&self.key_bytes)
            .map_err(|e| ProfileError::Crypto(format!("invalid AES-256-GCM key: {e}")))?;
        let plaintext = cipher
            .decrypt(Nonce::from_slice(nonce_bytes), ciphertext)
            .map_err(|_| {
                ProfileError::Crypto(
                    "decryption failed (wrong ATLASURI_MASTER_KEY or tampered ciphertext)"
                        .to_string(),
                )
            })?;
        String::from_utf8(plaintext)
            .map_err(|e| ProfileError::Crypto(format!("decrypted secret is not valid UTF-8: {e}")))
    }
}

fn derive_key_id(key: &[u8; KEY_LEN]) -> String {
    // Non-secret 4-byte FNV-1a fingerprint so wrong-key errors report an explicit key_id mismatch.
    let mut hash: u32 = 0x811c_9dc5;
    for &b in key {
        hash ^= u32::from(b);
        hash = hash.wrapping_mul(0x0100_0193);
    }
    format!("{hash:08x}")
}

fn decode_master_key(raw: &str) -> Result<[u8; KEY_LEN], ProfileError> {
    if raw.len() == KEY_LEN * 2
        && let Ok(vec) = hex::decode(raw)
        && vec.len() == KEY_LEN
    {
        let mut arr = [0u8; KEY_LEN];
        arr.copy_from_slice(&vec);
        return Ok(arr);
    }
    if let Ok(vec) = BASE64_STD.decode(raw)
        && vec.len() == KEY_LEN
    {
        let mut arr = [0u8; KEY_LEN];
        arr.copy_from_slice(&vec);
        return Ok(arr);
    }
    Err(ProfileError::Crypto(
        "ATLASURI_MASTER_KEY / master.key must be 32 bytes encoded as 64 hex chars or base64"
            .to_string(),
    ))
}

fn write_key_file_restricted(path: &Path, content: &str) -> Result<(), ProfileError> {
    #[cfg(unix)]
    {
        use std::io::Write as _;
        use std::os::unix::fs::OpenOptionsExt as _;
        let mut file = fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(path)
            .map_err(|e| {
                ProfileError::Crypto(format!(
                    "failed to create master key '{}': {e}",
                    path.display()
                ))
            })?;
        file.write_all(content.as_bytes()).map_err(|e| {
            ProfileError::Crypto(format!(
                "failed to write master key '{}': {e}",
                path.display()
            ))
        })?;
        Ok(())
    }
    #[cfg(not(unix))]
    {
        fs::write(path, content).map_err(|e| {
            ProfileError::Crypto(format!(
                "failed to write master key '{}': {e}",
                path.display()
            ))
        })
    }
}

/// Encrypts all sensitive fields inside an [`AuthProfile`].
pub fn encrypt_auth_profile(
    cipher: &dyn SecretCipher,
    auth: &AuthProfile,
) -> Result<AuthProfile, ProfileError> {
    let mut out = auth.clone();
    match &mut out {
        AuthProfile::Bearer { token } => *token = cipher.encrypt(token)?,
        AuthProfile::Basic { password, .. } | AuthProfile::Credentials { password, .. } => {
            *password = cipher.encrypt(password)?;
        }
        AuthProfile::ApiKey { key, .. } => *key = cipher.encrypt(key)?,
        AuthProfile::Oauth2ClientCredentials { client_secret, .. } => {
            *client_secret = cipher.encrypt(client_secret)?;
        }
        AuthProfile::TokenEndpoint { headers, body, .. } => {
            if let Some(hdrs) = headers {
                for (k, v) in hdrs.iter_mut() {
                    if is_sensitive_key_name(k) {
                        *v = cipher.encrypt(v)?;
                    }
                }
            }
            if let Some(body_val) = body {
                transform_json_secrets(body_val, &|s| cipher.encrypt(s))?;
            }
        }
        AuthProfile::AzureEntra {
            client_secret,
            certificate_password,
            ..
        } => {
            if let Some(s) = client_secret {
                *s = cipher.encrypt(s)?;
            }
            if let Some(p) = certificate_password {
                *p = cipher.encrypt(p)?;
            }
        }
    }
    Ok(out)
}

/// Decrypts all sensitive fields inside an [`AuthProfile`].
pub fn decrypt_auth_profile(
    cipher: &dyn SecretCipher,
    auth: &AuthProfile,
) -> Result<AuthProfile, ProfileError> {
    let mut out = auth.clone();
    match &mut out {
        AuthProfile::Bearer { token } => *token = cipher.decrypt(token)?,
        AuthProfile::Basic { password, .. } | AuthProfile::Credentials { password, .. } => {
            *password = cipher.decrypt(password)?;
        }
        AuthProfile::ApiKey { key, .. } => *key = cipher.decrypt(key)?,
        AuthProfile::Oauth2ClientCredentials { client_secret, .. } => {
            *client_secret = cipher.decrypt(client_secret)?;
        }
        AuthProfile::TokenEndpoint { headers, body, .. } => {
            if let Some(hdrs) = headers {
                for (k, v) in hdrs.iter_mut() {
                    if is_sensitive_key_name(k) {
                        *v = cipher.decrypt(v)?;
                    }
                }
            }
            if let Some(body_val) = body {
                transform_json_secrets(body_val, &|s| cipher.decrypt(s))?;
            }
        }
        AuthProfile::AzureEntra {
            client_secret,
            certificate_password,
            ..
        } => {
            if let Some(s) = client_secret {
                *s = cipher.decrypt(s)?;
            }
            if let Some(p) = certificate_password {
                *p = cipher.decrypt(p)?;
            }
        }
    }
    Ok(out)
}

/// Encrypts `client_key_pem` inside a [`TlsProfile`].
pub fn encrypt_tls_profile(
    cipher: &dyn SecretCipher,
    tls: &TlsProfile,
) -> Result<TlsProfile, ProfileError> {
    let mut out = tls.clone();
    if let Some(key_pem) = &mut out.client_key_pem {
        *key_pem = cipher.encrypt(key_pem)?;
    }
    Ok(out)
}

/// Decrypts `client_key_pem` inside a [`TlsProfile`].
pub fn decrypt_tls_profile(
    cipher: &dyn SecretCipher,
    tls: &TlsProfile,
) -> Result<TlsProfile, ProfileError> {
    let mut out = tls.clone();
    if let Some(key_pem) = &mut out.client_key_pem {
        *key_pem = cipher.decrypt(key_pem)?;
    }
    Ok(out)
}

/// Encrypts inline auth, inline TLS, sensitive headers/metadata, and DB URL passwords on a [`ConnectionProfile`].
pub fn encrypt_connection_profile(
    cipher: &dyn SecretCipher,
    conn: &ConnectionProfile,
) -> Result<ConnectionProfile, ProfileError> {
    let mut out = conn.clone();
    out.kafka.transform(|v| cipher.encrypt(v))?;
    if let Some(auth) = &out.auth {
        out.auth = Some(encrypt_auth_profile(cipher, auth)?);
    }
    if let Some(tls) = &out.tls {
        out.tls = Some(encrypt_tls_profile(cipher, tls)?);
    }
    if let Some(hdrs) = &mut out.headers {
        for (k, v) in hdrs.iter_mut() {
            if is_sensitive_key_name(k) {
                *v = cipher.encrypt(v)?;
            }
        }
    }
    if let Some(meta) = &mut out.metadata {
        for (k, v) in meta.iter_mut() {
            if is_sensitive_key_name(k) {
                *v = cipher.encrypt(v)?;
            }
        }
    }
    if let Some(url) = &mut out.url
        && url_has_password(url)
    {
        *url = cipher.encrypt(url)?;
    }
    Ok(out)
}

/// Decrypts inline auth, inline TLS, sensitive headers/metadata, and DB URL passwords on a [`ConnectionProfile`].
pub fn decrypt_connection_profile(
    cipher: &dyn SecretCipher,
    conn: &ConnectionProfile,
) -> Result<ConnectionProfile, ProfileError> {
    let mut out = conn.clone();
    out.kafka.transform(|v| cipher.decrypt(v))?;
    if let Some(auth) = &out.auth {
        out.auth = Some(decrypt_auth_profile(cipher, auth)?);
    }
    if let Some(tls) = &out.tls {
        out.tls = Some(decrypt_tls_profile(cipher, tls)?);
    }
    if let Some(hdrs) = &mut out.headers {
        for (k, v) in hdrs.iter_mut() {
            if is_sensitive_key_name(k) {
                *v = cipher.decrypt(v)?;
            }
        }
    }
    if let Some(meta) = &mut out.metadata {
        for (k, v) in meta.iter_mut() {
            if is_sensitive_key_name(k) {
                *v = cipher.decrypt(v)?;
            }
        }
    }
    if let Some(url) = &mut out.url {
        *url = cipher.decrypt(url)?;
    }
    Ok(out)
}

/// Encrypts string value of a [`VariableProfile`] when `secret` is true.
pub fn encrypt_variable_profile(
    cipher: &dyn SecretCipher,
    var: &VariableProfile,
) -> Result<VariableProfile, ProfileError> {
    let mut out = var.clone();
    if out.secret
        && let VariableValue::String(s) = &mut out.value
    {
        *s = cipher.encrypt(s)?;
    }
    Ok(out)
}

/// Decrypts string value of a [`VariableProfile`] when `secret` is true.
pub fn decrypt_variable_profile(
    cipher: &dyn SecretCipher,
    var: &VariableProfile,
) -> Result<VariableProfile, ProfileError> {
    let mut out = var.clone();
    if out.secret
        && let VariableValue::String(s) = &mut out.value
    {
        *s = cipher.decrypt(s)?;
    }
    Ok(out)
}

fn url_has_password(raw: &str) -> bool {
    url::Url::parse(raw)
        .ok()
        .is_some_and(|u| u.password().is_some())
}

fn is_sensitive_key_name(name: &str) -> bool {
    crate::profiles::secret_value::is_sensitive_key_name(name)
}

fn transform_json_secrets(
    val: &mut serde_json::Value,
    f: &impl Fn(&str) -> Result<String, ProfileError>,
) -> Result<(), ProfileError> {
    match val {
        serde_json::Value::Object(map) => {
            for (k, child) in map.iter_mut() {
                if is_sensitive_key_name(k) {
                    if let serde_json::Value::String(s) = child {
                        *s = f(s)?;
                    }
                } else {
                    transform_json_secrets(child, f)?;
                }
            }
        }
        serde_json::Value::Array(items) => {
            for item in items.iter_mut() {
                transform_json_secrets(item, f)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Pluggable secret URI resolver (supports `env://`, `${VAR}`, `azure-kv://`, and future cloud key vaults).
#[async_trait]
pub trait SecretResolver: Send + Sync {
    /// URI scheme handled by this resolver (for example `"env"` or `"azure-kv"`).
    fn scheme(&self) -> &str;

    /// Resolves `reference` (stripped or full URI depending on caller) into plaintext secret value.
    async fn resolve(&self, reference: &str) -> Result<String, ProfileError>;

    /// Optional non-blocking synchronous resolution / validation hook for compile-time checks.
    fn resolve_sync(&self, _reference: &str) -> Result<Option<String>, ProfileError> {
        Ok(None)
    }

    /// Optional cache invalidation hook (`None` flushes all entries).
    fn invalidate(&self, _reference: Option<&str>) -> Result<usize, ProfileError> {
        Ok(0)
    }
}

/// Resolves `env://VAR_NAME` and `${VAR_NAME}` from process environment variables.
#[derive(Debug, Default)]
pub struct EnvSecretResolver;

#[async_trait]
impl SecretResolver for EnvSecretResolver {
    fn scheme(&self) -> &str {
        "env"
    }

    async fn resolve(&self, reference: &str) -> Result<String, ProfileError> {
        let var_name = reference.strip_prefix("env://").unwrap_or(reference).trim();
        if var_name.is_empty() {
            return Err(ProfileError::SecretResolution(
                "empty environment variable reference in secret URI".to_string(),
            ));
        }
        std::env::var(var_name).map_err(|_| {
            ProfileError::SecretResolution(format!("environment variable '{var_name}' is not set"))
        })
    }
}

/// Scheme-dispatched secret resolver supporting `env://`, `${VAR}`, and registered cloud vault backends.
#[derive(Clone, Default)]
pub struct CompositeSecretResolver {
    resolvers: HashMap<String, Arc<dyn SecretResolver>>,
}

impl std::fmt::Debug for CompositeSecretResolver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut schemes: Vec<&str> = self.resolvers.keys().map(String::as_str).collect();
        schemes.sort();
        f.debug_struct("CompositeSecretResolver")
            .field("schemes", &schemes)
            .finish()
    }
}

impl CompositeSecretResolver {
    /// Creates a resolver pre-registered with [`EnvSecretResolver`] and the global [`AzureKeyVaultSecretResolver`].
    #[must_use]
    pub fn with_defaults() -> Self {
        let mut registry = Self::default();
        registry.register(Arc::new(EnvSecretResolver));
        registry.register(crate::profiles::keyvault::AzureKeyVaultSecretResolver::global());
        registry
    }

    /// Creates a default resolver with a custom override registered for its scheme (useful for tests).
    #[must_use]
    pub fn with_defaults_and_override(override_resolver: Arc<dyn SecretResolver>) -> Self {
        let mut registry = Self::with_defaults();
        registry.register(override_resolver);
        registry
    }

    /// Registers a custom [`SecretResolver`] implementation for its scheme.
    pub fn register(&mut self, resolver: Arc<dyn SecretResolver>) {
        self.resolvers
            .insert(resolver.scheme().to_ascii_lowercase(), resolver);
    }

    /// Invalidates cached secret(s) matching `raw` (or all entries if `raw` is `None`).
    pub fn invalidate_secret(&self, raw: Option<&str>) -> Result<usize, ProfileError> {
        match raw {
            Some(uri) => {
                if let Some((scheme, rest)) = split_secret_scheme(uri.trim())
                    && let Some(resolver) = self.resolvers.get(&scheme)
                {
                    return resolver.invalidate(Some(rest));
                }
                Ok(0)
            }
            None => {
                let mut total = 0usize;
                for resolver in self.resolvers.values() {
                    total += resolver.invalidate(None)?;
                }
                Ok(total)
            }
        }
    }

    /// Invalidates any cached value for `raw` and resolves it fresh (used for reactive rotation).
    pub async fn invalidate_and_resolve(&self, raw: &str) -> Result<String, ProfileError> {
        let _ = self.invalidate_secret(Some(raw))?;
        self.resolve_str(raw).await
    }

    /// Synchronous secret resolution for `env://VAR`, `${VAR}`, and embedded `${VAR}` / `${azure-kv://...}` in sync validators.
    pub fn resolve_str_sync(&self, raw: &str) -> Result<String, ProfileError> {
        let trimmed = raw.trim();
        if let Some(inner) = trimmed.strip_prefix("${").and_then(|s| s.strip_suffix('}'))
            && !inner.contains("${")
        {
            return self.resolve_token_sync(inner.trim());
        }

        if let Some((lower, rest)) = split_secret_scheme(trimmed)
            && !matches!(
                lower.as_str(),
                "http" | "https" | "postgres" | "postgresql" | "ldap" | "ldaps"
            )
        {
            if lower == "env" {
                let var_name = rest.trim();
                if var_name.is_empty() {
                    return Err(ProfileError::SecretResolution(
                        "empty environment variable reference in secret URI".to_string(),
                    ));
                }
                return std::env::var(var_name).map_err(|_| {
                    ProfileError::SecretResolution(format!(
                        "environment variable '{var_name}' is not set"
                    ))
                });
            }
            if let Some(resolver) = self.resolvers.get(&lower)
                && let Some(val) = resolver.resolve_sync(rest)?
            {
                return Ok(val);
            }
            if matches!(lower.as_str(), "aws-sm" | "gcp-sm" | "azure-kv" | "vault") {
                return Err(ProfileError::SecretResolution(format!(
                    "secret vault scheme '{lower}://' is not configured in this build/runtime"
                )));
            }
            return Err(ProfileError::SecretResolution(format!(
                "unsupported secret URI scheme '{lower}://'"
            )));
        }

        if raw.contains("${") {
            let mut out = String::with_capacity(raw.len());
            let mut rest = raw;
            while let Some(idx) = rest.find("${") {
                out.push_str(&rest[..idx]);
                let after = &rest[idx + 2..];
                if let Some(end_idx) = after.find('}') {
                    let token = after[..end_idx].trim();
                    let val = self.resolve_token_sync(token)?;
                    out.push_str(&val);
                    rest = &after[end_idx + 1..];
                } else {
                    out.push_str("${");
                    rest = after;
                }
            }
            out.push_str(rest);
            return Ok(out);
        }

        Ok(raw.to_string())
    }

    fn resolve_token_sync(&self, token: &str) -> Result<String, ProfileError> {
        if token.is_empty() {
            return Err(ProfileError::SecretResolution(
                "empty environment variable reference in secret URI".to_string(),
            ));
        }
        if let Some((lower, rest)) = split_secret_scheme(token)
            && !matches!(
                lower.as_str(),
                "http" | "https" | "postgres" | "postgresql" | "ldap" | "ldaps"
            )
        {
            if lower != "env" {
                if let Some(resolver) = self.resolvers.get(&lower)
                    && let Some(val) = resolver.resolve_sync(rest)?
                {
                    return Ok(val);
                }
                return Err(ProfileError::SecretResolution(format!(
                    "secret vault scheme '{lower}://' is not configured in this build/runtime"
                )));
            }
            let var_name = rest.trim();
            return std::env::var(var_name).map_err(|_| {
                ProfileError::SecretResolution(format!(
                    "environment variable '{var_name}' is not set"
                ))
            });
        }
        std::env::var(token).map_err(|_| {
            ProfileError::SecretResolution(format!("environment variable '{token}' is not set"))
        })
    }

    /// Resolves a secret string (`env://VAR`, `${VAR}`, embedded `${azure-kv://...}`, registered `<scheme>://...`, or literal).
    #[hotpath::measure]
    pub async fn resolve_str(&self, raw: &str) -> Result<String, ProfileError> {
        let trimmed = raw.trim();
        if let Some(inner) = trimmed.strip_prefix("${").and_then(|s| s.strip_suffix('}'))
            && !inner.contains("${")
        {
            return self.resolve_token(inner.trim()).await;
        }

        if let Some((lower, rest)) = split_secret_scheme(trimmed)
            && !matches!(
                lower.as_str(),
                "http" | "https" | "postgres" | "postgresql" | "ldap" | "ldaps"
            )
        {
            if let Some(resolver) = self.resolvers.get(&lower) {
                return resolver.resolve(rest).await;
            }
            if matches!(lower.as_str(), "aws-sm" | "gcp-sm" | "azure-kv" | "vault") {
                return Err(ProfileError::SecretResolution(format!(
                    "secret vault scheme '{lower}://' is not configured in this build/runtime"
                )));
            }
            return Err(ProfileError::SecretResolution(format!(
                "unsupported secret URI scheme '{lower}://'"
            )));
        }

        if raw.contains("${") {
            let mut out = String::with_capacity(raw.len());
            let mut rest = raw;
            while let Some(idx) = rest.find("${") {
                out.push_str(&rest[..idx]);
                let after = &rest[idx + 2..];
                if let Some(end_idx) = after.find('}') {
                    let token = after[..end_idx].trim();
                    let val = self.resolve_token(token).await?;
                    out.push_str(&val);
                    rest = &after[end_idx + 1..];
                } else {
                    out.push_str("${");
                    rest = after;
                }
            }
            out.push_str(rest);
            return Ok(out);
        }

        Ok(raw.to_string())
    }

    async fn resolve_token(&self, token: &str) -> Result<String, ProfileError> {
        if let Some((lower, rest)) = split_secret_scheme(token)
            && !matches!(
                lower.as_str(),
                "http" | "https" | "postgres" | "postgresql" | "ldap" | "ldaps"
            )
        {
            if let Some(resolver) = self.resolvers.get(&lower) {
                return resolver.resolve(rest).await;
            }
            if matches!(lower.as_str(), "aws-sm" | "gcp-sm" | "azure-kv" | "vault") {
                return Err(ProfileError::SecretResolution(format!(
                    "secret vault scheme '{lower}://' is not configured in this build/runtime"
                )));
            }
            return Err(ProfileError::SecretResolution(format!(
                "unsupported secret URI scheme '{lower}://'"
            )));
        }
        let env_resolver = self.resolvers.get("env").ok_or_else(|| {
            ProfileError::SecretResolution("env secret resolver not registered".to_string())
        })?;
        env_resolver.resolve(token).await
    }

    /// Resolves all secrets inside an [`AuthProfile`] for runtime request execution.
    #[hotpath::measure]
    pub async fn resolve_auth(&self, auth: &AuthProfile) -> Result<AuthProfile, ProfileError> {
        let mut out = auth.clone();
        match &mut out {
            AuthProfile::Bearer { token } => *token = self.resolve_str(token).await?,
            AuthProfile::Basic { username, password } => {
                *username = self.resolve_str(username).await?;
                *password = self.resolve_str(password).await?;
            }
            AuthProfile::ApiKey { key, .. } => *key = self.resolve_str(key).await?,
            AuthProfile::Credentials { username, password } => {
                *username = self.resolve_str(username).await?;
                *password = self.resolve_str(password).await?;
            }
            AuthProfile::Oauth2ClientCredentials {
                token_url,
                client_id,
                client_secret,
                scope,
                audience,
                ..
            } => {
                *token_url = self.resolve_str(token_url).await?;
                *client_id = self.resolve_str(client_id).await?;
                *client_secret = self.resolve_str(client_secret).await?;
                if let Some(s) = scope {
                    *s = self.resolve_str(s).await?;
                }
                if let Some(a) = audience {
                    *a = self.resolve_str(a).await?;
                }
            }
            AuthProfile::TokenEndpoint {
                token_url,
                headers,
                body,
                ..
            } => {
                *token_url = self.resolve_str(token_url).await?;
                if let Some(hdrs) = headers {
                    for v in hdrs.values_mut() {
                        *v = self.resolve_str(v).await?;
                    }
                }
                if let Some(b) = body {
                    resolve_json_strings(self, b).await?;
                }
            }
            AuthProfile::AzureEntra {
                tenant_id,
                client_id,
                client_secret,
                certificate_path,
                certificate_password,
                token_file_path,
                scope,
                ..
            } => {
                if let Some(v) = tenant_id {
                    *v = self.resolve_str(v).await?;
                }
                if let Some(v) = client_id {
                    *v = self.resolve_str(v).await?;
                }
                if let Some(v) = client_secret {
                    *v = self.resolve_str(v).await?;
                }
                if let Some(v) = certificate_path {
                    *v = self.resolve_str(v).await?;
                }
                if let Some(v) = certificate_password {
                    *v = self.resolve_str(v).await?;
                }
                if let Some(v) = token_file_path {
                    *v = self.resolve_str(v).await?;
                }
                if let Some(v) = scope {
                    *v = self.resolve_str(v).await?;
                }
            }
        }
        Ok(out)
    }
}

fn split_secret_scheme(s: &str) -> Option<(String, &str)> {
    let (scheme, rest) = s.split_once("://")?;
    if !scheme.is_empty()
        && scheme
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '+' | '.'))
    {
        Some((scheme.to_ascii_lowercase(), rest))
    } else {
        None
    }
}

fn resolve_json_strings<'a>(
    resolver: &'a CompositeSecretResolver,
    val: &'a mut serde_json::Value,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), ProfileError>> + Send + 'a>> {
    Box::pin(async move {
        match val {
            serde_json::Value::String(s) => {
                *s = resolver.resolve_str(s).await?;
            }
            serde_json::Value::Array(items) => {
                for item in items.iter_mut() {
                    resolve_json_strings(resolver, item).await?;
                }
            }
            serde_json::Value::Object(map) => {
                for v in map.values_mut() {
                    resolve_json_strings(resolver, v).await?;
                }
            }
            serde_json::Value::Null | serde_json::Value::Bool(_) | serde_json::Value::Number(_) => {
            }
        }
        Ok(())
    })
}
