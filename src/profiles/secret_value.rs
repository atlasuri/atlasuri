//! Centralized secret wrapper, compile-time secret reference policy, and text/URL redaction helpers.

use regex::Regex;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest, Sha256};
use std::fmt;
use std::sync::LazyLock;

/// Canonical sentinel replacing redacted secrets in logs, traces, debug output, and serialized payloads.
pub const REDACTED_VALUE: &str = "[REDACTED]";

/// Single source of truth for case-insensitive sensitive key/header/query parameter name fragments.
pub const SENSITIVE_KEY_FRAGMENTS: &[&str] = &[
    "password",
    "passwd",
    "pwd",
    "secret",
    "token",
    "authorization",
    "api_key",
    "api-key",
    "apikey",
    "account_key",
    "account-key",
    "accountkey",
    "sharedaccesskey",
    "cookie",
    "private_key",
    "private-key",
    "client_key",
    "client-key",
    "credential",
    "connection_string",
    "connection-string",
    "jwt",
    "bearer",
];

/// Returns `true` when `name` matches any fragment in [`SENSITIVE_KEY_FRAGMENTS`] case-insensitively.
#[must_use]
pub fn is_sensitive_key_name(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    SENSITIVE_KEY_FRAGMENTS
        .iter()
        .any(|frag| lower.contains(frag))
}

/// Returns `true` when `value` uses a supported secret or variable reference rather than plaintext.
#[must_use]
pub fn is_secret_reference(value: &str) -> bool {
    let trimmed = value.trim();
    trimmed.starts_with("env:")
        || trimmed.starts_with("enc:")
        || trimmed.starts_with("azure-kv://")
        || trimmed.starts_with("${")
        || trimmed.starts_with("{{")
}

/// Heap-allocated string wrapper for sensitive credentials that redacts `Debug`, `Display`, and `Serialize`,
/// and zeroizes its backing bytes on drop.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct SecretString(String);

impl SecretString {
    /// Wraps `value` in a redacting, zeroizing secret container.
    #[must_use]
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    /// Explicit access boundary for wire/auth/TLS construction sites only.
    #[must_use]
    pub fn expose_secret(&self) -> &str {
        &self.0
    }

    /// Returns `true` if the underlying secret string has zero length.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Returns the byte length of the underlying secret string.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Computes a deterministic SHA-256 digest suitable for typed pool cache keys without storing plaintext.
    #[must_use]
    pub fn cache_fingerprint(&self) -> [u8; 32] {
        Sha256::digest(self.0.as_bytes()).into()
    }
}

impl Drop for SecretString {
    fn drop(&mut self) {
        // SAFETY: `&mut self` guarantees exclusive access to the owned `String` buffer
        // before deallocation. Overwriting each byte with 0 keeps valid UTF-8 (all ASCII NUL)
        // and prevents the compiler from eliding the zeroization.
        let bytes = unsafe { self.0.as_bytes_mut() };
        for b in bytes {
            unsafe {
                std::ptr::write_volatile(b, 0);
            }
        }
    }
}

impl fmt::Debug for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("\"[REDACTED]\"")
    }
}

impl fmt::Display for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(REDACTED_VALUE)
    }
}

impl Serialize for SecretString {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(REDACTED_VALUE)
    }
}

impl<'de> Deserialize<'de> for SecretString {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer).map(Self)
    }
}

/// RisingWave-inspired policy rejecting plaintext credentials on secret-bearing profile fields.
pub trait EnforceSecret {
    /// Field names that must carry a secret reference (`env:`, `enc:`, `${...}`, `{{...}}`) rather than plaintext.
    const SECRET_FIELDS: &'static [&'static str];

    /// Validates that every non-empty entry matching [`Self::SECRET_FIELDS`] uses a secret reference.
    ///
    /// # Errors
    /// Returns a descriptive error naming the offending field without echoing its secret value.
    fn enforce_secret_refs<'a>(
        entries: impl IntoIterator<Item = (&'a str, &'a str)>,
    ) -> Result<(), String> {
        for (key, value) in entries {
            if Self::SECRET_FIELDS.contains(&key)
                && !value.is_empty()
                && !is_secret_reference(value)
            {
                return Err(format!(
                    "field '{key}' requires a secret reference (env:, enc:, ${{...}}, or {{{{...}}}}), not plaintext"
                ));
            }
        }
        Ok(())
    }
}

static URL_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"[a-zA-Z][a-zA-Z0-9+.-]*://[^\s"'<>)]+"#).expect("valid URL regex")
});
static TEMPLATE_URL_CRED_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"://([^:/@\s]+):([^@\s/]+)@").expect("valid templated URL cred regex")
});
static BEARER_BASIC_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)\b(Bearer|Basic)\s+([A-Za-z0-9\-._~+/]+=*)")
        .expect("valid bearer/basic auth regex")
});
static FORM_KV_SECRET_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r#"(?i)(^|[&;\s,])([a-z0-9_.\-]*(?:password|passwd|pwd|secret|token|api[_-]?key|account[_-]?key|sharedaccesskey|private[_-]?key|client[_-]?key|credential|jwt)[a-z0-9_.\-]*)=([^&\s;"'<>]+)"#,
    )
    .expect("valid form/kv secret regex")
});
static SQL_PASSWORD_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)\b(PASSWORD|IDENTIFIED\s+BY)\s+'([^']*)'").expect("valid SQL password regex")
});
static XML_SECRET_TAG_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?i)<([a-z0-9_:\-]*(?:password|passwd|secret|token|apikey|api_key|privatekey|credential)[a-z0-9_:\-]*)>([^<]+)</([a-z0-9_:\-]+)>",
    )
    .expect("valid XML secret tag regex")
});

fn redact_single_url(raw_url: &str) -> String {
    if let Ok(mut parsed) = url::Url::parse(raw_url) {
        let mut modified = false;
        if let Some(pass) = parsed.password() {
            let decoded = pass
                .replace("%7B", "{")
                .replace("%7D", "}")
                .replace("%7b", "{")
                .replace("%7d", "}");
            if pass != REDACTED_VALUE && !is_secret_reference(&decoded) {
                let _ = parsed.set_password(Some(REDACTED_VALUE));
                modified = true;
            }
        }
        let has_sensitive_query = parsed.query_pairs().any(|(k, _)| is_sensitive_key_name(&k));
        if has_sensitive_query {
            let pairs: Vec<(String, String)> = parsed
                .query_pairs()
                .map(|(k, v)| {
                    if is_sensitive_key_name(&k)
                        && !v.is_empty()
                        && v != REDACTED_VALUE
                        && !is_secret_reference(&v)
                    {
                        modified = true;
                        (k.into_owned(), REDACTED_VALUE.to_string())
                    } else {
                        (k.into_owned(), v.into_owned())
                    }
                })
                .collect();
            parsed.query_pairs_mut().clear().extend_pairs(pairs);
        }
        if modified {
            return parsed.to_string().replace("%5BREDACTED%5D", REDACTED_VALUE);
        }
        return raw_url.to_string();
    }

    // Fallback for templated URIs (e.g. `postgres://user:pass@${host}/db`) that fail strict URL parsing.
    let mut out = TEMPLATE_URL_CRED_RE
        .replace_all(raw_url, |caps: &regex::Captures<'_>| {
            let user = &caps[1];
            let pass = &caps[2];
            if pass == REDACTED_VALUE || is_secret_reference(pass) {
                caps[0].to_string()
            } else {
                format!("://{user}:{REDACTED_VALUE}@")
            }
        })
        .into_owned();
    if out.contains('?') {
        out = FORM_KV_SECRET_RE
            .replace_all(&out, |caps: &regex::Captures<'_>| {
                let sep = &caps[1];
                let key = &caps[2];
                let val = &caps[3];
                if val == REDACTED_VALUE || is_secret_reference(val) {
                    caps[0].to_string()
                } else {
                    format!("{sep}{key}={REDACTED_VALUE}")
                }
            })
            .into_owned();
    }
    out
}

/// Redacts embedded URL userinfo passwords and sensitive query parameters while preserving safe parameters.
#[must_use]
pub fn redact_url_credentials(input: &str) -> String {
    if !input.contains("://") {
        return input.to_string();
    }
    URL_RE
        .replace_all(input, |caps: &regex::Captures<'_>| {
            redact_single_url(&caps[0])
        })
        .into_owned()
}

/// Redacts `Bearer <token>` and `Basic <credentials>` tokens in arbitrary text.
#[must_use]
pub fn redact_bearer_and_basic(input: &str) -> String {
    BEARER_BASIC_RE
        .replace_all(input, |caps: &regex::Captures<'_>| {
            let scheme = &caps[1];
            let token = &caps[2];
            if token == REDACTED_VALUE {
                caps[0].to_string()
            } else {
                format!("{scheme} {REDACTED_VALUE}")
            }
        })
        .into_owned()
}

/// Applies full secret redaction to free-form text (logs, plain-text/form/XML/SQL bodies, error messages).
///
/// Order: registered secret substrings -> URL credentials/query params -> Bearer/Basic auth ->
/// form/key=value secrets -> SQL password literals -> XML sensitive tags.
#[must_use]
pub fn redact_text_secrets(input: &str, secret_values: &[String]) -> String {
    if input.is_empty() {
        return String::new();
    }
    let mut out = input.to_string();
    for secret in secret_values {
        if !secret.is_empty() && out.contains(secret.as_str()) {
            out = out.replace(secret.as_str(), REDACTED_VALUE);
        }
    }
    if out.contains("://") {
        out = redact_url_credentials(&out);
    }
    out = redact_bearer_and_basic(&out);
    out = FORM_KV_SECRET_RE
        .replace_all(&out, |caps: &regex::Captures<'_>| {
            let sep = &caps[1];
            let key = &caps[2];
            let val = &caps[3];
            if val == REDACTED_VALUE || is_secret_reference(val) {
                caps[0].to_string()
            } else {
                format!("{sep}{key}={REDACTED_VALUE}")
            }
        })
        .into_owned();
    out = SQL_PASSWORD_RE
        .replace_all(&out, |caps: &regex::Captures<'_>| {
            let kw = &caps[1];
            let val = &caps[2];
            if val == REDACTED_VALUE || is_secret_reference(val) {
                caps[0].to_string()
            } else {
                format!("{kw} '{REDACTED_VALUE}'")
            }
        })
        .into_owned();
    out = XML_SECRET_TAG_RE
        .replace_all(&out, |caps: &regex::Captures<'_>| {
            let open = &caps[1];
            let inner = &caps[2];
            let close = &caps[3];
            if open.eq_ignore_ascii_case(close)
                && inner.trim() != REDACTED_VALUE
                && !is_secret_reference(inner)
            {
                format!("<{open}>{REDACTED_VALUE}</{close}>")
            } else {
                caps[0].to_string()
            }
        })
        .into_owned();
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    struct DummyAuth;
    impl EnforceSecret for DummyAuth {
        const SECRET_FIELDS: &'static [&'static str] = &["password", "token"];
    }

    #[test]
    fn test_secret_string_redacts_debug_display_and_serde() {
        let s = SecretString::new("super-secret-value");
        assert_eq!(s.expose_secret(), "super-secret-value");
        assert!(!s.is_empty());
        assert_eq!(s.len(), "super-secret-value".len());
        assert_eq!(format!("{s:?}"), "\"[REDACTED]\"");
        assert_eq!(format!("{s}"), "[REDACTED]");
        assert_eq!(serde_json::to_string(&s).unwrap(), "\"[REDACTED]\"");
        let fp1 = s.cache_fingerprint();
        let fp2 = SecretString::new("super-secret-value").cache_fingerprint();
        assert_eq!(fp1, fp2);
        assert_ne!(fp1, SecretString::new("other-value").cache_fingerprint());
    }

    #[test]
    fn test_enforce_secret_accepts_refs_and_rejects_plaintext() {
        assert!(
            DummyAuth::enforce_secret_refs([
                ("password", "env:DB_PASSWORD"),
                ("token", "enc:v1:abc"),
            ])
            .is_ok()
        );
        assert!(
            DummyAuth::enforce_secret_refs([("password", "${secret.db}"), ("token", "{{tok}}")])
                .is_ok()
        );
        let err = DummyAuth::enforce_secret_refs([("password", "plaintext-secret")]).unwrap_err();
        assert!(err.contains("password"));
        assert!(!err.contains("plaintext-secret"));
    }

    #[test]
    fn test_is_sensitive_key_name_covers_extended_fragments() {
        for key in [
            "password",
            "db_passwd",
            "user_pwd",
            "client_secret",
            "access_token",
            "Authorization",
            "x-api-key",
            "api_key",
            "apikey",
            "Set-Cookie",
            "private_key_pem",
            "client_key",
            "credential",
            "connection_string",
            "id_jwt",
            "bearer_auth",
        ] {
            assert!(is_sensitive_key_name(key), "expected sensitive: {key}");
        }
        for safe in ["username", "page", "grant_type", "endpoint", "status"] {
            assert!(!is_sensitive_key_name(safe), "expected safe: {safe}");
        }
    }

    #[test]
    fn test_redact_url_credentials_and_query_params() {
        assert_eq!(
            redact_url_credentials("postgres://admin:s3cr3t@db.local:5432/app"),
            "postgres://admin:[REDACTED]@db.local:5432/app"
        );
        assert_eq!(
            redact_url_credentials("https://example.com/items?api_key=LIVE999&page=2"),
            "https://example.com/items?api_key=[REDACTED]&page=2"
        );
        assert_eq!(
            redact_url_credentials("postgres://admin:pass123@${db_host}/app"),
            "postgres://admin:[REDACTED]@${db_host}/app"
        );
        assert_eq!(
            redact_url_credentials("postgres://admin:${db_pass}@${db_host}/app"),
            "postgres://admin:${db_pass}@${db_host}/app"
        );
        // Redaction must be strictly idempotent across repeated passes (logs -> status -> failure_groups)
        let once = redact_url_credentials(
            "error for url (http://127.0.0.1:1/auth?api_key=SECRET&env=test)",
        );
        let twice = redact_url_credentials(&once);
        let thrice = redact_url_credentials(&twice);
        assert_eq!(
            once,
            "error for url (http://127.0.0.1:1/auth?api_key=[REDACTED]&env=test)"
        );
        assert_eq!(twice, once);
        assert_eq!(thrice, once);
    }

    #[test]
    fn test_redact_text_secrets_handles_forms_xml_sql_and_bearer() {
        assert_eq!(
            redact_text_secrets("Authorization: Bearer abc.def.ghi", &[]),
            "Authorization: Bearer [REDACTED]"
        );
        assert_eq!(
            redact_text_secrets(
                "grant_type=client_credentials&client_secret=FORM_SECRET&scope=read",
                &[]
            ),
            "grant_type=client_credentials&client_secret=[REDACTED]&scope=read"
        );
        assert_eq!(
            redact_text_secrets(
                "<resp><password>XML_SECRET</password><status>ok</status></resp>",
                &[]
            ),
            "<resp><password>[REDACTED]</password><status>ok</status></resp>"
        );
        assert_eq!(
            redact_text_secrets("ALTER USER app WITH PASSWORD 'SQL_SECRET';", &[]),
            "ALTER USER app WITH PASSWORD '[REDACTED]';"
        );
        assert_eq!(
            redact_text_secrets("token=${my_tok}&client_secret={{sec}}", &[]),
            "token=${my_tok}&client_secret={{sec}}"
        );
        assert_eq!(
            redact_text_secrets(
                "leaked MY_REGISTERED_SECRET value",
                &["MY_REGISTERED_SECRET".into()]
            ),
            "leaked [REDACTED] value"
        );
    }
}
