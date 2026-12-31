use crate::profiles::models::{
    AuthProfile, ConnectionProfile, GLOBAL_VARIABLE_SCOPE, ProfileError, StoredProfile,
    VariableProfile, VariableValue,
};
use crate::profiles::secrets::CompositeSecretResolver;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

/// Maximum nesting depth allowed for variable-to-variable `{{other_var}}` references.
pub const MAX_VARIABLE_DEPTH: usize = 8;

/// Normalizes a test identifier or namespace (e.g. `"payments/checkout.smoke"` -> `"payments.checkout.smoke"`).
#[must_use]
pub fn normalize_test_namespace(ns: &str) -> String {
    ns.trim().replace('/', ".").trim_matches('.').to_string()
}

/// Generates candidate scopes ordered from most-specific dotted prefix to `"*"`.
#[must_use]
pub fn candidate_scopes(test_namespace: Option<&str>) -> Vec<String> {
    let mut scopes = Vec::new();
    if let Some(raw) = test_namespace {
        let norm = normalize_test_namespace(raw);
        if !norm.is_empty() && norm != GLOBAL_VARIABLE_SCOPE {
            let parts: Vec<&str> = norm.split('.').filter(|s| !s.is_empty()).collect();
            for len in (1..=parts.len()).rev() {
                scopes.push(parts[..len].join("."));
            }
        }
    }
    scopes.push(GLOBAL_VARIABLE_SCOPE.to_string());
    scopes
}

fn is_valid_var_ident(ident: &str) -> bool {
    !ident.is_empty()
        && ident
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
}

/// Strips an optional `"global."` namespace prefix from a variable expression.
#[must_use]
pub fn strip_global_prefix(expr: &str) -> &str {
    expr.trim().strip_prefix("global.").unwrap_or(expr.trim())
}

/// If `input` is a standalone `"{{var}}"` or `"{{global.var}}"` placeholder, returns the bare variable name.
#[must_use]
pub fn standalone_mustache_var(input: &str) -> Option<&str> {
    let rest = input.strip_prefix("{{")?.strip_suffix("}}")?;
    let trimmed = rest.trim();
    if !is_valid_var_ident(trimmed) {
        return None;
    }
    let bare = trimmed.strip_prefix("global.").unwrap_or(trimmed);
    if bare.is_empty() {
        return None;
    }
    Some(bare)
}

/// Scans `input` for `{{var}}` / `{{global.var}}` tokens, yielding `(start_idx, end_idx, raw_trimmed, is_empty_token)`.
#[must_use]
pub fn scan_mustache_tokens(input: &str) -> Vec<(usize, usize, String, bool)> {
    let mut tokens = Vec::new();
    let mut offset = 0usize;
    while let Some(rel_start) = input[offset..].find("{{") {
        let start = offset + rel_start;
        let after = &input[start + 2..];
        let Some(rel_end) = after.find("}}") else {
            break;
        };
        let raw_inner = &after[..rel_end];
        let trimmed = raw_inner.trim();
        let end = start + 2 + rel_end + 2;
        if trimmed.is_empty() {
            tokens.push((start, end, String::new(), true));
            offset = end;
        } else if is_valid_var_ident(trimmed) {
            tokens.push((start, end, trimmed.to_string(), false));
            offset = end;
        } else {
            // Not a valid identifier placeholder (e.g. literal JSON fragment); skip past `{{`
            offset = start + 2;
        }
    }
    tokens
}

/// Collects all unique referenced variable names (without `global.` prefix) in `input`.
#[must_use]
pub fn find_mustache_refs(input: &str) -> Vec<String> {
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    for (_, _, inner, is_empty) in scan_mustache_tokens(input) {
        if is_empty {
            continue;
        }
        let bare = strip_global_prefix(&inner).to_string();
        if !bare.is_empty() && seen.insert(bare.clone()) {
            out.push(bare);
        }
    }
    out
}

/// Resolved single global variable with provenance (`env`, `scope`) and secrecy metadata.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ResolvedVariable {
    pub name: String,
    pub value: VariableValue,
    pub env: String,
    pub scope: String,
    pub secret: bool,
}

/// Full set of effective global variables resolved for a `(env, test_namespace)` target.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ResolvedVariables {
    pub vars: HashMap<String, ResolvedVariable>,
    pub non_secret_snapshot: BTreeMap<String, serde_json::Value>,
    pub secret_names: Vec<String>,
    pub secret_values: Vec<String>,
}

impl ResolvedVariables {
    /// Looks up a variable by bare name or `"global.<name>"`.
    #[must_use]
    pub fn get(&self, expr: &str) -> Option<&ResolvedVariable> {
        self.vars.get(strip_global_prefix(expr))
    }

    /// Interpolates `{{var}}` and `{{global.var}}` placeholders in a string.
    ///
    /// When `strict` is true, any empty `{{}}` or unresolved placeholder fails loudly.
    pub fn interpolate_str(&self, input: &str, strict: bool) -> Result<String, ProfileError> {
        let tokens = scan_mustache_tokens(input);
        if tokens.is_empty() {
            return Ok(input.to_string());
        }

        let mut out = String::with_capacity(input.len());
        let mut unresolved = Vec::new();
        let mut cursor = 0usize;

        for (start, end, inner, is_empty) in tokens {
            out.push_str(&input[cursor..start]);
            if is_empty {
                out.push_str(&input[start..end]);
                unresolved.push("{{}}".to_string());
            } else if let Some(var) = self.get(&inner) {
                out.push_str(&var.value.to_display_string());
            } else {
                out.push_str(&input[start..end]);
                unresolved.push(format!("{{{{{inner}}}}}"));
            }
            cursor = end;
        }
        out.push_str(&input[cursor..]);

        if strict && !unresolved.is_empty() {
            return Err(ProfileError::Validation(format!(
                "unresolved global variable(s): {}",
                unresolved.join(", ")
            )));
        }

        Ok(out)
    }

    /// Parameterizes a YAML scalar string during config/data_source AST resolution.
    ///
    /// - Exact `"{{var}}"` / `"{{global.var}}"` produces a lossless native `serde_yaml::Value`.
    /// - Embedded strings produce an interpolated `serde_yaml::Value::String`.
    /// - Unresolved placeholders fail when `strict` is true, naming both `field_path` and variable.
    pub fn interpolate_yaml_scalar(
        &self,
        input: &str,
        field_path: &str,
        strict: bool,
    ) -> Result<serde_yaml::Value, ProfileError> {
        if let Some(var_name) = standalone_mustache_var(input) {
            if let Some(resolved) = self.get(var_name) {
                return Ok(resolved.value.to_yaml_value());
            }
            if strict {
                return Err(ProfileError::Validation(format!(
                    "unresolved global variable '{{{{{var_name}}}}}' in field '{field_path}'"
                )));
            }
            return Ok(serde_yaml::Value::String(input.to_string()));
        }

        let tokens = scan_mustache_tokens(input);
        if tokens.is_empty() {
            return Ok(serde_yaml::Value::String(input.to_string()));
        }

        let mut out = String::with_capacity(input.len());
        let mut unresolved = Vec::new();
        let mut cursor = 0usize;

        for (start, end, inner, is_empty) in tokens {
            out.push_str(&input[cursor..start]);
            if is_empty {
                out.push_str(&input[start..end]);
                unresolved.push("{{}}".to_string());
            } else if let Some(var) = self.get(&inner) {
                out.push_str(&var.value.to_display_string());
            } else {
                out.push_str(&input[start..end]);
                unresolved.push(format!("{{{{{inner}}}}}"));
            }
            cursor = end;
        }
        out.push_str(&input[cursor..]);

        if strict && !unresolved.is_empty() {
            return Err(ProfileError::Validation(format!(
                "unresolved global variable(s) {} in field '{field_path}'",
                unresolved.join(", ")
            )));
        }

        Ok(serde_yaml::Value::String(out))
    }
}

/// Validates variable-to-variable references within one `(env, scope)` group for cycles and max depth.
pub fn validate_variable_cycles(
    vars: &HashMap<String, VariableProfile>,
) -> Result<(), ProfileError> {
    let mut resolved: HashMap<String, usize> = HashMap::with_capacity(vars.len());
    let mut visiting = Vec::new();

    for name in vars.keys() {
        validate_cycle_dfs(name, vars, &mut visiting, &mut resolved)?;
    }
    Ok(())
}

fn validate_cycle_dfs(
    name: &str,
    vars: &HashMap<String, VariableProfile>,
    visiting: &mut Vec<String>,
    resolved: &mut HashMap<String, usize>,
) -> Result<usize, ProfileError> {
    if let Some(&cached_depth) = resolved.get(name) {
        if visiting.len() + cached_depth > MAX_VARIABLE_DEPTH {
            return Err(ProfileError::Validation(format!(
                "global variable nesting exceeds maximum depth of {MAX_VARIABLE_DEPTH}: {} -> {name}",
                visiting.join(" -> ")
            )));
        }
        return Ok(cached_depth);
    }
    if let Some(pos) = visiting.iter().position(|v| v == name) {
        let mut cycle = visiting[pos..].to_vec();
        cycle.push(name.to_string());
        return Err(ProfileError::Validation(format!(
            "circular global variable reference detected: {}",
            cycle.join(" -> ")
        )));
    }
    if visiting.len() >= MAX_VARIABLE_DEPTH {
        return Err(ProfileError::Validation(format!(
            "global variable nesting exceeds maximum depth of {MAX_VARIABLE_DEPTH}: {}",
            visiting.join(" -> ")
        )));
    }

    let Some(profile) = vars.get(name) else {
        // Cross-scope/default reference may live outside this scope; runtime resolves the full 2D map.
        return Ok(1);
    };

    visiting.push(name.to_string());
    let mut max_child_depth = 0usize;
    if let VariableValue::String(s) = &profile.value {
        for dep in find_mustache_refs(s) {
            if vars.contains_key(&dep) {
                let child_depth = validate_cycle_dfs(&dep, vars, visiting, resolved)?;
                max_child_depth = max_child_depth.max(child_depth);
            }
        }
    }
    visiting.pop();
    let subtree_depth = 1 + max_child_depth;
    resolved.insert(name.to_string(), subtree_depth);
    Ok(subtree_depth)
}

/// Resolves secret URIs and `{{other_var}}` references for collected effective variables (async).
pub async fn resolve_variable_graph(
    raw: HashMap<String, StoredProfile<VariableProfile>>,
    resolver: &CompositeSecretResolver,
) -> Result<ResolvedVariables, ProfileError> {
    let mut secret_resolved: HashMap<String, StoredProfile<VariableProfile>> =
        HashMap::with_capacity(raw.len());
    for (name, mut stored) in raw {
        if let VariableValue::String(raw_str) = &stored.spec.value
            && (stored.spec.secret
                || raw_str.contains("${")
                || raw_str.trim_start().starts_with("env://")
                || raw_str.trim_start().starts_with("azure-kv://"))
        {
            let resolved_str = resolver.resolve_str(raw_str).await?;
            stored.spec.value = VariableValue::String(resolved_str);
        }
        secret_resolved.insert(name, stored);
    }
    finalize_variable_graph(secret_resolved)
}

/// Resolves secret URIs and `{{other_var}}` references synchronously for compile/validate checks.
pub fn resolve_variable_graph_sync(
    raw: HashMap<String, StoredProfile<VariableProfile>>,
    resolver: &CompositeSecretResolver,
) -> Result<ResolvedVariables, ProfileError> {
    let mut secret_resolved: HashMap<String, StoredProfile<VariableProfile>> =
        HashMap::with_capacity(raw.len());
    for (name, mut stored) in raw {
        if let VariableValue::String(raw_str) = &stored.spec.value
            && (stored.spec.secret
                || raw_str.contains("${")
                || raw_str.trim_start().starts_with("env://")
                || raw_str.trim_start().starts_with("azure-kv://"))
        {
            let resolved_str = resolver.resolve_str_sync(raw_str)?;
            stored.spec.value = VariableValue::String(resolved_str);
        }
        secret_resolved.insert(name, stored);
    }
    finalize_variable_graph(secret_resolved)
}

fn finalize_variable_graph(
    secret_resolved: HashMap<String, StoredProfile<VariableProfile>>,
) -> Result<ResolvedVariables, ProfileError> {
    let mut memo: HashMap<String, (VariableValue, usize)> =
        HashMap::with_capacity(secret_resolved.len());
    let mut visiting = Vec::new();

    let mut names: Vec<String> = secret_resolved.keys().cloned().collect();
    names.sort();

    for name in &names {
        resolve_node_dfs(name, &secret_resolved, &mut visiting, &mut memo)?;
    }

    let mut out = ResolvedVariables::default();
    let mut secret_vals_set = HashSet::new();

    for name in names {
        let stored = &secret_resolved[&name];
        let final_val = memo
            .remove(&name)
            .map_or_else(|| stored.spec.value.clone(), |(v, _)| v);
        if stored.spec.secret {
            out.secret_names.push(name.clone());
            if let VariableValue::String(s) = &final_val
                && !s.is_empty()
            {
                secret_vals_set.insert(s.clone());
            }
        } else {
            out.non_secret_snapshot
                .insert(name.clone(), final_val.to_json_value());
        }
        out.vars.insert(
            name.clone(),
            ResolvedVariable {
                name,
                value: final_val,
                env: stored.env.clone(),
                scope: stored.spec.scope.clone(),
                secret: stored.spec.secret,
            },
        );
    }

    let mut secret_values: Vec<String> = secret_vals_set.into_iter().collect();
    // Scrub longer secret strings before shorter substrings to avoid partial leakage.
    secret_values.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
    out.secret_values = secret_values;

    Ok(out)
}

fn resolve_node_dfs(
    name: &str,
    raw: &HashMap<String, StoredProfile<VariableProfile>>,
    visiting: &mut Vec<String>,
    memo: &mut HashMap<String, (VariableValue, usize)>,
) -> Result<(VariableValue, usize), ProfileError> {
    if let Some((existing, cached_depth)) = memo.get(name) {
        if visiting.len() + *cached_depth > MAX_VARIABLE_DEPTH {
            return Err(ProfileError::Validation(format!(
                "global variable nesting exceeds maximum depth of {MAX_VARIABLE_DEPTH}: {} -> {name}",
                visiting.join(" -> ")
            )));
        }
        return Ok((existing.clone(), *cached_depth));
    }
    if let Some(pos) = visiting.iter().position(|v| v == name) {
        let mut cycle = visiting[pos..].to_vec();
        cycle.push(name.to_string());
        return Err(ProfileError::Validation(format!(
            "circular global variable reference detected: {}",
            cycle.join(" -> ")
        )));
    }
    if visiting.len() >= MAX_VARIABLE_DEPTH {
        return Err(ProfileError::Validation(format!(
            "global variable nesting exceeds maximum depth of {MAX_VARIABLE_DEPTH}: {}",
            visiting.join(" -> ")
        )));
    }

    let stored = raw.get(name).ok_or_else(|| {
        ProfileError::Validation(format!(
            "referenced global variable '{name}' is not defined"
        ))
    })?;

    visiting.push(name.to_string());
    let mut max_child_depth = 0usize;
    let final_val = match &stored.spec.value {
        VariableValue::String(s) => {
            if let Some(dep_name) = standalone_mustache_var(s) {
                if raw.contains_key(dep_name) {
                    let (dep_val, child_depth) = resolve_node_dfs(dep_name, raw, visiting, memo)?;
                    max_child_depth = max_child_depth.max(child_depth);
                    dep_val
                } else {
                    VariableValue::String(s.clone())
                }
            } else {
                let tokens = scan_mustache_tokens(s);
                if tokens.is_empty() {
                    VariableValue::String(s.clone())
                } else {
                    let mut rendered = String::with_capacity(s.len());
                    let mut cursor = 0usize;
                    for (start, end, inner, is_empty) in tokens {
                        rendered.push_str(&s[cursor..start]);
                        if !is_empty {
                            let dep_name = strip_global_prefix(&inner);
                            if raw.contains_key(dep_name) {
                                let (dep_val, child_depth) =
                                    resolve_node_dfs(dep_name, raw, visiting, memo)?;
                                max_child_depth = max_child_depth.max(child_depth);
                                rendered.push_str(&dep_val.to_display_string());
                            } else {
                                rendered.push_str(&s[start..end]);
                            }
                        } else {
                            rendered.push_str(&s[start..end]);
                        }
                        cursor = end;
                    }
                    rendered.push_str(&s[cursor..]);
                    VariableValue::String(rendered)
                }
            }
        }
        other => other.clone(),
    };
    visiting.pop();

    let subtree_depth = 1 + max_child_depth;
    memo.insert(name.to_string(), (final_val.clone(), subtree_depth));
    Ok((final_val, subtree_depth))
}

/// Interpolates `{{var}}` and `{{global.var}}` across non-secret fields of an [`AuthProfile`] in memory.
pub fn interpolate_auth_profile(
    auth: &AuthProfile,
    vars: &ResolvedVariables,
    strict: bool,
) -> Result<AuthProfile, ProfileError> {
    let mut out = auth.clone();
    match &mut out {
        AuthProfile::Bearer { .. } | AuthProfile::ApiKey { .. } => {
            if let AuthProfile::ApiKey {
                header,
                query_param,
                prefix,
                ..
            } = &mut out
            {
                interpolate_opt_string(header, vars, strict)?;
                interpolate_opt_string(query_param, vars, strict)?;
                interpolate_opt_string(prefix, vars, strict)?;
            }
        }
        AuthProfile::Basic { username, .. } | AuthProfile::Credentials { username, .. } => {
            *username = vars.interpolate_str(username, strict)?;
        }
        AuthProfile::Oauth2ClientCredentials {
            token_url,
            client_id,
            scope,
            audience,
            ..
        } => {
            *token_url = vars.interpolate_str(token_url, strict)?;
            *client_id = vars.interpolate_str(client_id, strict)?;
            interpolate_opt_string(scope, vars, strict)?;
            interpolate_opt_string(audience, vars, strict)?;
        }
        AuthProfile::TokenEndpoint {
            token_url,
            headers,
            token_prefix,
            ..
        } => {
            *token_url = vars.interpolate_str(token_url, strict)?;
            if let Some(hdrs) = headers {
                for v in hdrs.values_mut() {
                    *v = vars.interpolate_str(v, strict)?;
                }
            }
            interpolate_opt_string(token_prefix, vars, strict)?;
        }
        AuthProfile::AzureEntra {
            tenant_id,
            client_id,
            certificate_path,
            token_file_path,
            scope,
            ..
        } => {
            interpolate_opt_string(tenant_id, vars, strict)?;
            interpolate_opt_string(client_id, vars, strict)?;
            interpolate_opt_string(certificate_path, vars, strict)?;
            interpolate_opt_string(token_file_path, vars, strict)?;
            interpolate_opt_string(scope, vars, strict)?;
        }
    }
    Ok(out)
}

/// Interpolates `{{var}}` and `{{global.var}}` across [`ConnectionProfile`] target fields in memory.
pub fn interpolate_connection_profile(
    conn: &ConnectionProfile,
    vars: &ResolvedVariables,
    strict: bool,
) -> Result<ConnectionProfile, ProfileError> {
    let mut out = conn.clone();
    interpolate_opt_string(&mut out.base_url, vars, strict)?;
    interpolate_opt_string(&mut out.endpoint, vars, strict)?;
    interpolate_opt_string(&mut out.url, vars, strict)?;
    interpolate_opt_string(&mut out.host, vars, strict)?;
    interpolate_opt_string(&mut out.database, vars, strict)?;
    interpolate_opt_string(&mut out.bind_dn, vars, strict)?;
    interpolate_opt_string(&mut out.base_dn, vars, strict)?;
    interpolate_opt_string(&mut out.topic, vars, strict)?;
    interpolate_opt_string(&mut out.keyspace, vars, strict)?;
    interpolate_opt_string(&mut out.container, vars, strict)?;
    interpolate_opt_string(&mut out.region, vars, strict)?;
    interpolate_opt_string(&mut out.collection, vars, strict)?;
    if let Some(regions) = &mut out.preferred_regions {
        for region in regions.iter_mut() {
            *region = vars.interpolate_str(region, strict)?;
        }
    }
    if let Some(endpoints) = &mut out.endpoints {
        for ep in endpoints.iter_mut() {
            *ep = vars.interpolate_str(ep, strict)?;
        }
    }

    out.kafka.transform(|v| vars.interpolate_str(v, strict))?;
    if let Some(brokers) = &mut out.brokers {
        for broker in brokers.iter_mut() {
            *broker = vars.interpolate_str(broker, strict)?;
        }
    }
    if let Some(nodes) = &mut out.nodes {
        for node in nodes.iter_mut() {
            *node = vars.interpolate_str(node, strict)?;
        }
    }
    if let Some(hdrs) = &mut out.headers {
        for v in hdrs.values_mut() {
            *v = vars.interpolate_str(v, strict)?;
        }
    }
    if let Some(meta) = &mut out.metadata {
        for v in meta.values_mut() {
            *v = vars.interpolate_str(v, strict)?;
        }
    }
    if let Some(inline_auth) = &out.auth {
        out.auth = Some(interpolate_auth_profile(inline_auth, vars, strict)?);
    }
    Ok(out)
}

fn interpolate_opt_string(
    opt: &mut Option<String>,
    vars: &ResolvedVariables,
    strict: bool,
) -> Result<(), ProfileError> {
    if let Some(val) = opt {
        *val = vars.interpolate_str(val, strict)?;
    }
    Ok(())
}
