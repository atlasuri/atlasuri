use crate::engine::storage::SqlStore;
use crate::profiles::{Aes256GcmCipher, REDACTED_SENTINEL, SecretCipher};
use anyhow::Result;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::fmt;
use std::time::{Duration, Instant};

pub const SETTING_AI_PROVIDER: &str = "ai_provider";
pub const DEFAULT_LOCAL_LLM_URL: &str = "http://127.0.0.1:11434/v1/chat/completions";
pub const DEFAULT_LOCAL_LLM_MODEL: &str = "llama3.2:3b";
pub const DEFAULT_EXTERNAL_LLM_URL: &str = "https://api.openai.com/v1/chat/completions";
pub const DEFAULT_EXTERNAL_LLM_MODEL: &str = "gpt-4o-mini";
pub const DEFAULT_AI_TIMEOUT_MS: u64 = 15_000;
pub const MIN_AI_TIMEOUT_MS: u64 = 500;
pub const MAX_AI_TIMEOUT_MS: u64 = 120_000;
pub const DEFAULT_AI_TEMPERATURE: f32 = 0.2;
pub const DEFAULT_AI_MAX_TOKENS: u32 = 512;
pub const MIN_AI_MAX_TOKENS: u32 = 64;
pub const MAX_AI_MAX_TOKENS: u32 = 4096;

/// Configured inference provider mode for Admin UI / REST / MCP comparison summaries.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum AiProviderMode {
    #[default]
    Disabled,
    Local,
    External,
}

impl AiProviderMode {
    #[must_use]
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::Local => "local",
            Self::External => "external",
        }
    }

    pub fn parse(raw: &str) -> std::result::Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "disabled" | "none" | "off" | "" => Ok(Self::Disabled),
            "local" | "ollama" | "llama" | "llamacpp" => Ok(Self::Local),
            "external" | "openai" | "remote" => Ok(Self::External),
            other => Err(format!(
                "invalid AI provider mode '{other}': expected 'disabled', 'local', or 'external'"
            )),
        }
    }
}

/// Encrypted row persisted under `server_settings.key = "ai_provider"`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PersistedAiProviderSettings {
    pub mode: AiProviderMode,
    pub endpoint: String,
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_key_encrypted: Option<String>,
    pub timeout_ms: u64,
    pub temperature: f32,
    pub max_tokens: u32,
    pub updated_at: DateTime<Utc>,
}

/// Redacted view returned by `GET` and `PUT /api/v1/admin/settings/ai-provider`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct AiProviderSettingsView {
    pub mode: AiProviderMode,
    pub endpoint: String,
    pub model: String,
    pub has_api_key: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_key_masked: Option<String>,
    pub timeout_ms: u64,
    pub temperature: f32,
    pub max_tokens: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<DateTime<Utc>>,
    pub source: String,
}

/// Request payload for `PUT /api/v1/admin/settings/ai-provider` and `.../test`.
#[derive(Debug, Clone, Deserialize, Default)]
pub struct UpdateAiProviderSettingsRequest {
    pub mode: AiProviderMode,
    #[serde(default)]
    pub endpoint: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub api_key: Option<String>,
    #[serde(default)]
    pub clear_api_key: Option<bool>,
    #[serde(default)]
    pub timeout_ms: Option<u64>,
    #[serde(default)]
    pub temperature: Option<f32>,
    #[serde(default)]
    pub max_tokens: Option<u32>,
}

/// Validation / persistence failure returned when updating AI provider settings.
#[derive(Debug, thiserror::Error)]
pub enum AiSettingsError {
    #[error("{0}")]
    Validation(String),
    #[error("Storage unavailable: {0}")]
    Storage(String),
}

/// Decrypted runtime AI provider configuration (API key redacted in `Debug`).
#[derive(Clone)]
pub struct EffectiveAiProviderConfig {
    pub mode: AiProviderMode,
    pub endpoint: String,
    pub model: String,
    pub api_key: Option<String>,
    pub timeout_ms: u64,
    pub temperature: f32,
    pub max_tokens: u32,
    pub source: String,
}

impl fmt::Debug for EffectiveAiProviderConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EffectiveAiProviderConfig")
            .field("mode", &self.mode)
            .field("endpoint", &self.endpoint)
            .field("model", &self.model)
            .field("api_key", &self.api_key.as_ref().map(|_| REDACTED_SENTINEL))
            .field("timeout_ms", &self.timeout_ms)
            .field("temperature", &self.temperature)
            .field("max_tokens", &self.max_tokens)
            .field("source", &self.source)
            .finish()
    }
}

/// Result returned by `POST /api/v1/admin/settings/ai-provider/test`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct AiProviderTestResult {
    pub ok: bool,
    pub mode: AiProviderMode,
    pub endpoint: String,
    pub model: String,
    pub latency_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_preview: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

fn validate_http_endpoint(raw: &str) -> std::result::Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("AI provider endpoint URL is required".to_string());
    }
    let parsed = url::Url::parse(trimmed)
        .map_err(|e| format!("invalid AI provider endpoint URL '{trimmed}': {e}"))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(format!(
            "invalid AI provider endpoint scheme '{}': expected 'http' or 'https'",
            parsed.scheme()
        ));
    }
    if parsed.host_str().is_none() {
        return Err(format!(
            "invalid AI provider endpoint URL '{trimmed}': missing host"
        ));
    }
    Ok(trimmed.to_string())
}

fn validate_generation_params(
    timeout_ms: u64,
    temperature: f32,
    max_tokens: u32,
) -> std::result::Result<(), String> {
    if !(MIN_AI_TIMEOUT_MS..=MAX_AI_TIMEOUT_MS).contains(&timeout_ms) {
        return Err(format!(
            "invalid timeout_ms {timeout_ms}: expected integer between {MIN_AI_TIMEOUT_MS} and {MAX_AI_TIMEOUT_MS}"
        ));
    }
    if !temperature.is_finite() || !(0.0..=2.0).contains(&temperature) {
        return Err(format!(
            "invalid temperature {temperature}: expected value between 0.0 and 2.0"
        ));
    }
    if !(MIN_AI_MAX_TOKENS..=MAX_AI_MAX_TOKENS).contains(&max_tokens) {
        return Err(format!(
            "invalid max_tokens {max_tokens}: expected integer between {MIN_AI_MAX_TOKENS} and {MAX_AI_MAX_TOKENS}"
        ));
    }
    Ok(())
}

fn build_view(
    cfg: &EffectiveAiProviderConfig,
    updated_at: Option<DateTime<Utc>>,
) -> AiProviderSettingsView {
    let has_key = cfg.api_key.as_ref().is_some_and(|k| !k.is_empty());
    AiProviderSettingsView {
        mode: cfg.mode,
        endpoint: cfg.endpoint.clone(),
        model: cfg.model.clone(),
        has_api_key: has_key,
        api_key_masked: if has_key {
            Some(REDACTED_SENTINEL.to_string())
        } else {
            None
        },
        timeout_ms: cfg.timeout_ms,
        temperature: cfg.temperature,
        max_tokens: cfg.max_tokens,
        updated_at,
        source: cfg.source.clone(),
    }
}

fn load_from_env() -> Option<EffectiveAiProviderConfig> {
    let mode_raw = std::env::var("ATLASURI_AI_PROVIDER_MODE").ok();
    let url_env = std::env::var("ATLASURI_AI_API_URL")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let key_env = std::env::var("ATLASURI_AI_API_KEY")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let model_env = std::env::var("ATLASURI_AI_MODEL")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let timeout_ms = std::env::var("ATLASURI_AI_TIMEOUT_MS")
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .filter(|ms| (MIN_AI_TIMEOUT_MS..=MAX_AI_TIMEOUT_MS).contains(ms))
        .unwrap_or(DEFAULT_AI_TIMEOUT_MS);

    let mode = match mode_raw {
        Some(raw) => match AiProviderMode::parse(&raw) {
            Ok(m) => m,
            Err(_) => return None,
        },
        None if url_env.is_some() || key_env.is_some() => {
            if key_env.is_some() {
                AiProviderMode::External
            } else {
                AiProviderMode::Local
            }
        }
        None => return None,
    };
    if mode == AiProviderMode::Disabled {
        return None;
    }

    let endpoint = url_env.unwrap_or_else(|| match mode {
        AiProviderMode::Local => DEFAULT_LOCAL_LLM_URL.to_string(),
        AiProviderMode::External => DEFAULT_EXTERNAL_LLM_URL.to_string(),
        AiProviderMode::Disabled => String::new(),
    });
    let model = model_env.unwrap_or_else(|| match mode {
        AiProviderMode::Local => DEFAULT_LOCAL_LLM_MODEL.to_string(),
        AiProviderMode::External => DEFAULT_EXTERNAL_LLM_MODEL.to_string(),
        AiProviderMode::Disabled => String::new(),
    });

    Some(EffectiveAiProviderConfig {
        mode,
        endpoint,
        model,
        api_key: key_env,
        timeout_ms,
        temperature: DEFAULT_AI_TEMPERATURE,
        max_tokens: DEFAULT_AI_MAX_TOKENS,
        source: "env".to_string(),
    })
}

/// Loads effective AI provider configuration and its masked view (persisted -> env -> disabled).
pub async fn load_ai_provider_settings(
    store: &SqlStore,
    cipher: &Aes256GcmCipher,
) -> (EffectiveAiProviderConfig, AiProviderSettingsView) {
    if let Ok(Some((value_json, updated_at))) =
        store.get_server_setting_async(SETTING_AI_PROVIDER).await
        && let Ok(persisted) = serde_json::from_str::<PersistedAiProviderSettings>(&value_json)
    {
        let api_key = persisted
            .api_key_encrypted
            .as_deref()
            .and_then(|enc| cipher.decrypt(enc).ok())
            .filter(|s| !s.is_empty());
        let cfg = EffectiveAiProviderConfig {
            mode: persisted.mode,
            endpoint: persisted.endpoint,
            model: persisted.model,
            api_key,
            timeout_ms: persisted.timeout_ms,
            temperature: persisted.temperature,
            max_tokens: persisted.max_tokens,
            source: "persisted".to_string(),
        };
        let view = build_view(&cfg, Some(updated_at));
        return (cfg, view);
    }

    if let Some(env_cfg) = load_from_env() {
        let view = build_view(&env_cfg, None);
        return (env_cfg, view);
    }

    let disabled = EffectiveAiProviderConfig {
        mode: AiProviderMode::Disabled,
        endpoint: DEFAULT_LOCAL_LLM_URL.to_string(),
        model: DEFAULT_LOCAL_LLM_MODEL.to_string(),
        api_key: None,
        timeout_ms: DEFAULT_AI_TIMEOUT_MS,
        temperature: DEFAULT_AI_TEMPERATURE,
        max_tokens: DEFAULT_AI_MAX_TOKENS,
        source: "default".to_string(),
    };
    let view = build_view(&disabled, None);
    (disabled, view)
}

/// Validates and resolves an unsaved or update payload against current settings without writing DB.
pub fn resolve_ai_provider_candidate(
    existing: &EffectiveAiProviderConfig,
    req: UpdateAiProviderSettingsRequest,
) -> std::result::Result<EffectiveAiProviderConfig, String> {
    let timeout_ms = req.timeout_ms.unwrap_or(existing.timeout_ms);
    let temperature = req.temperature.unwrap_or(existing.temperature);
    let max_tokens = req.max_tokens.unwrap_or(existing.max_tokens);
    validate_generation_params(timeout_ms, temperature, max_tokens)?;

    let endpoint_raw = req.endpoint.unwrap_or_else(|| match req.mode {
        AiProviderMode::Local if existing.mode != AiProviderMode::Local => {
            DEFAULT_LOCAL_LLM_URL.to_string()
        }
        AiProviderMode::External if existing.mode != AiProviderMode::External => {
            DEFAULT_EXTERNAL_LLM_URL.to_string()
        }
        _ => existing.endpoint.clone(),
    });
    let model_raw = req.model.unwrap_or_else(|| match req.mode {
        AiProviderMode::Local if existing.mode != AiProviderMode::Local => {
            DEFAULT_LOCAL_LLM_MODEL.to_string()
        }
        AiProviderMode::External if existing.mode != AiProviderMode::External => {
            DEFAULT_EXTERNAL_LLM_MODEL.to_string()
        }
        _ => existing.model.clone(),
    });

    let clear_key = req.clear_api_key.unwrap_or(false);
    let resolved_key = if clear_key {
        None
    } else {
        match req.api_key.as_deref().map(str::trim) {
            None | Some("") | Some(REDACTED_SENTINEL) => existing.api_key.clone(),
            Some(new_key) => Some(new_key.to_string()),
        }
    };

    if req.mode == AiProviderMode::Disabled {
        return Ok(EffectiveAiProviderConfig {
            mode: AiProviderMode::Disabled,
            endpoint: endpoint_raw.trim().to_string(),
            model: model_raw.trim().to_string(),
            api_key: resolved_key,
            timeout_ms,
            temperature,
            max_tokens,
            source: existing.source.clone(),
        });
    }

    let endpoint = validate_http_endpoint(&endpoint_raw)?;
    let model = model_raw.trim().to_string();
    if model.is_empty() {
        return Err("AI model name is required when provider is enabled".to_string());
    }
    if req.mode == AiProviderMode::External
        && resolved_key.as_deref().is_none_or(|k| k.trim().is_empty())
    {
        return Err("API key is required for external LLM providers".to_string());
    }

    Ok(EffectiveAiProviderConfig {
        mode: req.mode,
        endpoint,
        model,
        api_key: resolved_key,
        timeout_ms,
        temperature,
        max_tokens,
        source: existing.source.clone(),
    })
}

/// Validates, encrypts secrets, and persists AI provider configuration fail-closed to `server_settings`.
pub async fn save_ai_provider_settings(
    store: &SqlStore,
    cipher: &Aes256GcmCipher,
    req: UpdateAiProviderSettingsRequest,
) -> std::result::Result<AiProviderSettingsView, AiSettingsError> {
    let (existing, _) = load_ai_provider_settings(store, cipher).await;
    let resolved =
        resolve_ai_provider_candidate(&existing, req).map_err(AiSettingsError::Validation)?;

    let api_key_encrypted =
        match resolved.api_key.as_deref() {
            Some(raw) if !raw.is_empty() => Some(cipher.encrypt(raw).map_err(|e| {
                AiSettingsError::Storage(format!("failed encrypting API key: {e}"))
            })?),
            _ => None,
        };

    let now = Utc::now();
    let persisted = PersistedAiProviderSettings {
        mode: resolved.mode,
        endpoint: resolved.endpoint.clone(),
        model: resolved.model.clone(),
        api_key_encrypted,
        timeout_ms: resolved.timeout_ms,
        temperature: resolved.temperature,
        max_tokens: resolved.max_tokens,
        updated_at: now,
    };
    let json = serde_json::to_string(&persisted)
        .map_err(|e| AiSettingsError::Storage(format!("serialization failed: {e}")))?;

    store
        .set_server_setting_async(SETTING_AI_PROVIDER, &json, now)
        .await
        .map_err(|e| AiSettingsError::Storage(e.to_string()))?;

    let mut saved_cfg = resolved;
    saved_cfg.source = "persisted".to_string();
    Ok(build_view(&saved_cfg, Some(now)))
}

fn is_loopback_endpoint(endpoint: &str) -> bool {
    url::Url::parse(endpoint)
        .ok()
        .and_then(|u| u.host_str().map(str::to_string))
        .is_some_and(|host| {
            let h = host.to_ascii_lowercase();
            h == "localhost" || h == "127.0.0.1" || h == "::1" || h == "[::1]"
        })
}

/// Calls the configured local or external OpenAI-compatible chat completions API.
pub async fn invoke_llm_chat(
    cfg: &EffectiveAiProviderConfig,
    system_prompt: &str,
    user_prompt: &str,
) -> Result<(String, u64)> {
    if cfg.mode == AiProviderMode::Disabled {
        anyhow::bail!("AI provider is disabled");
    }
    let endpoint = validate_http_endpoint(&cfg.endpoint).map_err(|e| anyhow::anyhow!(e))?;
    let mut builder = reqwest::Client::builder().timeout(Duration::from_millis(cfg.timeout_ms));
    if is_loopback_endpoint(&endpoint) {
        builder = builder.no_proxy();
    }
    let client = builder.build()?;

    let payload = serde_json::json!({
        "model": cfg.model,
        "messages": [
            { "role": "system", "content": system_prompt },
            { "role": "user", "content": user_prompt }
        ],
        "temperature": cfg.temperature,
        "max_tokens": cfg.max_tokens,
        "stream": false
    });

    let mut req = client.post(&endpoint).json(&payload);
    if let Some(key) = cfg.api_key.as_deref().filter(|k| !k.trim().is_empty()) {
        req = req.bearer_auth(key);
    }

    let started = Instant::now();
    let resp = req.send().await?;
    let elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    let status = resp.status();
    let body_text = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        let preview: String = body_text.chars().take(240).collect();
        anyhow::bail!("AI provider returned HTTP {status}: {preview}");
    }

    let body: serde_json::Value = serde_json::from_str(&body_text)
        .map_err(|e| anyhow::anyhow!("invalid JSON response from AI provider: {e}"))?;

    let content = extract_chat_content(&body)
        .ok_or_else(|| anyhow::anyhow!("AI provider response contained no message content"))?;
    Ok((content, elapsed_ms))
}

fn extract_chat_content(body: &serde_json::Value) -> Option<String> {
    if let Some(s) = body
        .pointer("/choices/0/message/content")
        .and_then(|v| v.as_str())
    {
        let trimmed = s.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
    }
    if let Some(parts) = body
        .pointer("/choices/0/message/content")
        .and_then(|v| v.as_array())
    {
        let joined: String = parts
            .iter()
            .filter_map(|p| p.get("text").and_then(|t| t.as_str()))
            .collect::<Vec<_>>()
            .join("");
        let trimmed = joined.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
    }
    if let Some(s) = body.pointer("/message/content").and_then(|v| v.as_str()) {
        let trimmed = s.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
    }
    if let Some(s) = body.get("response").and_then(|v| v.as_str()) {
        let trimmed = s.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
    }
    None
}

/// Probes the configured local or external LLM endpoint with a minimal health prompt.
pub async fn test_ai_provider_connection(cfg: &EffectiveAiProviderConfig) -> AiProviderTestResult {
    if cfg.mode == AiProviderMode::Disabled {
        return AiProviderTestResult {
            ok: false,
            mode: cfg.mode,
            endpoint: cfg.endpoint.clone(),
            model: cfg.model.clone(),
            latency_ms: 0,
            reply_preview: None,
            error: Some("AI provider mode is set to 'disabled'".to_string()),
        };
    }

    match invoke_llm_chat(
        cfg,
        "You are a terse connectivity check.",
        "Reply with the single word: OK",
    )
    .await
    {
        Ok((reply, latency_ms)) => AiProviderTestResult {
            ok: true,
            mode: cfg.mode,
            endpoint: cfg.endpoint.clone(),
            model: cfg.model.clone(),
            latency_ms,
            reply_preview: Some(reply.chars().take(160).collect()),
            error: None,
        },
        Err(err) => AiProviderTestResult {
            ok: false,
            mode: cfg.mode,
            endpoint: cfg.endpoint.clone(),
            model: cfg.model.clone(),
            latency_ms: 0,
            reply_preview: None,
            error: Some(err.to_string()),
        },
    }
}
