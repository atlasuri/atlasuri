use crate::dsl::dsl_parser::{DoBlock, Step};
use serde::Deserialize;
use std::collections::HashMap;

/// Temporary edits to one named HTTP step.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HttpRequestOverride {
    pub endpoint: Option<String>,
    pub path: Option<String>,
    pub params: Option<HashMap<String, String>>,
    #[serde(default)]
    pub remove_params: Vec<String>,
    pub headers: Option<HashMap<String, String>>,
    #[serde(default)]
    pub remove_headers: Vec<String>,
    pub auth_profile: Option<String>,
    #[serde(default)]
    pub clear_auth_profile: bool,
    pub body: Option<RequestBodyOverride>,
    #[serde(default)]
    pub clear_body: bool,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "format", content = "value", rename_all = "snake_case")]
pub enum RequestBodyOverride {
    Json(serde_json::Value),
    Raw(String),
}

pub fn apply_http_overrides(
    steps: &mut [Step],
    overrides: &HashMap<String, HttpRequestOverride>,
) -> Result<(), String> {
    fn find<'a>(steps: &'a mut [Step], name: &str, found: &mut Vec<&'a mut Step>) {
        for step in steps {
            if step.name == name {
                found.push(step);
                continue;
            }
            if let Some(branches) = &mut step.parallel {
                for branch in branches {
                    find(branch, name, found);
                }
            }
            match &mut step.do_steps {
                Some(DoBlock::Single(child)) => {
                    find(std::slice::from_mut(child.as_mut()), name, found)
                }
                Some(DoBlock::Multiple(children)) => find(children, name, found),
                _ => {}
            }
        }
    }
    for (name, edit) in overrides {
        let mut found = Vec::new();
        find(steps, name, &mut found);
        let [step] = found.as_mut_slice() else {
            return Err(format!(
                "Expected exactly one named HTTP step called '{name}'."
            ));
        };
        if !matches!(step.protocol.as_deref(), Some("http" | "https")) {
            return Err(format!("Step '{name}' does not use HTTP."));
        }
        if edit.endpoint.is_some() && edit.path.is_some() {
            return Err(format!(
                "Step '{name}' cannot override both endpoint and path."
            ));
        }
        if edit.clear_auth_profile && edit.auth_profile.is_some() {
            return Err(format!(
                "Step '{name}' cannot both clear and set auth_profile."
            ));
        }
        if edit.clear_body && edit.body.is_some() {
            return Err(format!("Step '{name}' cannot both clear and set body."));
        }
        if let Some(endpoint) = &edit.endpoint {
            step.endpoint = Some(endpoint.clone());
            step.path = None;
        }
        if let Some(path) = &edit.path {
            step.path = Some(path.clone());
            step.endpoint = None;
        }
        if edit.clear_auth_profile {
            step.auth_profile = None;
        } else if let Some(auth_profile) = &edit.auth_profile {
            let trimmed = auth_profile.trim();
            if trimmed.is_empty() {
                return Err(format!(
                    "Step '{name}' auth_profile override must not be empty; use clear_auth_profile instead."
                ));
            }
            step.auth_profile = Some(trimmed.to_owned());
        }
        if edit.clear_body {
            step.body = None;
            if let Some(headers) = &mut step.headers {
                headers.retain(|header_name, _| {
                    !header_name.eq_ignore_ascii_case("content-length")
                        && !header_name.eq_ignore_ascii_case("transfer-encoding")
                });
            }
        }
        if let Some(body) = &edit.body {
            step.body = Some(match body {
                RequestBodyOverride::Json(value) if value.is_string() || value.is_null() => {
                    serde_yaml::Value::String(value.to_string())
                }
                RequestBodyOverride::Json(value) => serde_yaml::to_value(value)
                    .map_err(|error| format!("Invalid request body override: {error}"))?,
                RequestBodyOverride::Raw(value) => serde_yaml::Value::String(value.clone()),
            });
            if let Some(headers) = &mut step.headers {
                headers.retain(|name, _| {
                    !name.eq_ignore_ascii_case("content-length")
                        && !name.eq_ignore_ascii_case("transfer-encoding")
                });
            }
            if matches!(body, RequestBodyOverride::Json(_)) {
                let headers = step.headers.get_or_insert_with(HashMap::new);
                headers.retain(|name, _| !name.eq_ignore_ascii_case("content-type"));
                headers.insert("Content-Type".into(), "application/json".into());
            }
        }
        if !edit.remove_params.is_empty()
            && let Some(params) = &mut step.params
        {
            for removed in &edit.remove_params {
                params.remove(removed);
            }
            if params.is_empty() {
                step.params = None;
            }
        }
        if let Some(params) = &edit.params {
            step.params
                .get_or_insert_with(HashMap::new)
                .extend(params.clone());
        }
        if !edit.remove_headers.is_empty()
            && let Some(headers) = &mut step.headers
        {
            for removed in &edit.remove_headers {
                headers.retain(|existing, _| !existing.eq_ignore_ascii_case(removed));
            }
            if headers.is_empty() {
                step.headers = None;
            }
        }
        if let Some(headers) = &edit.headers {
            let target = step.headers.get_or_insert_with(HashMap::new);
            for (name, value) in headers {
                if reqwest::header::HeaderName::from_bytes(name.as_bytes()).is_err()
                    || reqwest::header::HeaderValue::from_str(value).is_err()
                {
                    return Err("HTTP header override has an invalid name or value.".to_owned());
                }
                target.retain(|existing, _| !existing.eq_ignore_ascii_case(name));
                target.insert(name.clone(), value.clone());
            }
        }
    }
    Ok(())
}
