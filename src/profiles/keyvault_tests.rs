use super::*;
use crate::profiles::secret_value::is_secret_reference;

#[test]
fn parse_shorthand_latest() {
    let parsed = KeyVaultSecretRef::parse("georgelab-kv/cosmos-master-key", false).unwrap();
    assert_eq!(parsed.vault_host, "georgelab-kv.vault.azure.net");
    assert_eq!(parsed.secret_name, "cosmos-master-key");
    assert_eq!(parsed.version, None);
    assert_eq!(parsed.scope, "https://vault.azure.net/.default");
    assert_eq!(
        parsed.api_url("7.4"),
        "https://georgelab-kv.vault.azure.net/secrets/cosmos-master-key?api-version=7.4"
    );
}

#[test]
fn parse_shorthand_pinned_version() {
    let parsed =
        KeyVaultSecretRef::parse("azure-kv://georgelab-kv/db-pass/4a1b2c3d4e5f", false).unwrap();
    assert_eq!(parsed.version.as_deref(), Some("4a1b2c3d4e5f"));
    assert_eq!(
        parsed.api_url("7.4"),
        "https://georgelab-kv.vault.azure.net/secrets/db-pass/4a1b2c3d4e5f?api-version=7.4"
    );
}

#[test]
fn parse_explicit_commercial_and_sovereign_urls() {
    let comm = KeyVaultSecretRef::parse(
        "https://georgelab-kv.vault.azure.net/secrets/cosmos-key",
        false,
    )
    .unwrap();
    assert_eq!(comm.scope, "https://vault.azure.net/.default");
    assert_eq!(comm.secret_name, "cosmos-key");

    let gov = KeyVaultSecretRef::parse(
        "azure-kv://https://gov-kv.vault.usgovcloudapi.net/secrets/db-pass/0123abcd",
        false,
    )
    .unwrap();
    assert_eq!(gov.scope, "https://vault.usgovcloudapi.net/.default");
    assert_eq!(gov.version.as_deref(), Some("0123abcd"));

    let cn =
        KeyVaultSecretRef::parse("https://cn-kv.vault.azure.cn/secrets/api-key", false).unwrap();
    assert_eq!(cn.scope, "https://vault.azure.cn/.default");
}

#[test]
fn reject_ssrf_and_malformed_uris() {
    for bad in [
        "",
        "myvault",
        "myvault/secret/v1/extra",
        "ab/secret",
        "bad--vault/secret",
        "1vault/secret",
        "validvault/bad_secret",
        "validvault/secret?api-version=1.0",
        "validvault/secret#frag",
        "validvault/../other",
        "https://169.254.169.254/secrets/token",
        "https://evil.example.com/secrets/token",
        "https://a.b.vault.azure.net/secrets/token",
        "http://georgelab-kv.vault.azure.net/secrets/token",
        "https://georgelab-kv.vault.azure.net/keys/mykey",
        "https://georgelab-kv.vault.azure.net/secrets/mykey?foo=bar",
    ] {
        assert!(
            KeyVaultSecretRef::parse(bad, false).is_err(),
            "expected error for invalid URI: {bad}"
        );
    }
}

#[test]
fn loopback_only_allowed_with_unsafe_override() {
    let url = "http://127.0.0.1:8443/secrets/test-secret";
    assert!(KeyVaultSecretRef::parse(url, false).is_err());
    let ok = KeyVaultSecretRef::parse(url, true).unwrap();
    assert!(ok.is_loopback_override);
    assert_eq!(
        ok.api_url("7.4"),
        "http://127.0.0.1:8443/secrets/test-secret?api-version=7.4"
    );
}

#[test]
fn is_secret_reference_accepts_azure_kv() {
    assert!(is_secret_reference("azure-kv://georgelab-kv/cosmos-key"));
    assert!(is_secret_reference(
        "azure-kv://https://georgelab-kv.vault.azure.net/secrets/cosmos-key"
    ));
    assert!(is_secret_reference("${azure-kv://georgelab-kv/cosmos-key}"));
}

#[test]
fn debug_redacts_internal_state_and_stats_contain_no_secrets() {
    let resolver = AzureKeyVaultSecretResolver::new(AzureKeyVaultConfig::default());
    let parsed = KeyVaultSecretRef::parse("georgelab-kv/cosmos-key", false).unwrap();
    resolver.store_cached(
        &parsed,
        "super-secret-value-123".to_string(),
        Some("v1".into()),
        false,
    );

    let dbg = format!("{resolver:?}");
    assert!(!dbg.contains("super-secret-value-123"));

    let stats = resolver.stats();
    let stats_json = serde_json::to_string(&stats).unwrap();
    assert!(!stats_json.contains("super-secret-value-123"));
    assert_eq!(stats.entries, 1);
    assert_eq!(
        stats.cached_keys,
        vec!["https://georgelab-kv.vault.azure.net/secrets/cosmos-key"]
    );
}
