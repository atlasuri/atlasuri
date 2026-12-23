pub mod kafka;
pub mod models;
pub mod oauth;
pub mod secret_value;
pub mod secrets;
pub mod store;
pub mod tls_validate;
pub mod variables;

pub use models::{
    AuthProfile, ConnectionProfile, ConnectionProtocol, DEFAULT_ENV, EnvironmentSummary,
    GLOBAL_SCOPE_STORAGE_KEY, GLOBAL_VARIABLE_SCOPE, HttpCookieMode, OAuth2AuthMethod, PoolConfig,
    ProfileError, ProfileKind, ProfileView, REDACTED_SENTINEL, StoredProfile, TlsCertMetadata,
    TlsProfile, VariableProfile, VariableValue, decode_scope_key, encode_scope_key, normalize_env,
    validate_profile_identifier, validate_variable_scope,
};
pub use oauth::{OAuthTokenCache, TokenCacheKey};
pub use secret_value::{
    EnforceSecret, SENSITIVE_KEY_FRAGMENTS, SecretString, is_secret_reference,
    is_sensitive_key_name, redact_bearer_and_basic, redact_text_secrets, redact_url_credentials,
};
pub use secrets::{
    Aes256GcmCipher, CompositeSecretResolver, EnvSecretResolver, SecretCipher, SecretResolver,
};
pub use store::{
    EnvironmentProfilesSection, FileProfileLoader, FileProfilesOverlay, ProfileRegistry,
    ProfileStore, ProfilesFile, SledProfileStore, VariableYamlEntry, VariableYamlObject,
    VariableYamlScalar, VariableYamlValueField,
};
pub use tls_validate::{
    ResolvedTlsMaterial, build_reqwest_client_with_cookie_store, build_reqwest_client_with_tls,
    split_pem_certificates,
};
pub use variables::{
    MAX_VARIABLE_DEPTH, ResolvedVariable, ResolvedVariables, candidate_scopes, find_mustache_refs,
    interpolate_auth_profile, interpolate_connection_profile, normalize_test_namespace,
    resolve_variable_graph, resolve_variable_graph_sync, scan_mustache_tokens,
    standalone_mustache_var, strip_global_prefix, validate_variable_cycles,
};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::config::StorageConfig;
    use crate::engine::storage::sql_store::SqlStore;
    use actix_web::{App, HttpRequest, HttpResponse, HttpServer, web};
    use std::net::TcpListener;
    use std::process::Command;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tempfile::tempdir;

    fn make_sled_profile_store() -> (Arc<SledProfileStore>, tempfile::TempDir) {
        let dir = tempdir().unwrap();
        let cfg = StorageConfig {
            data_dir: dir.path().to_path_buf(),
            ..Default::default()
        };
        let sql = Arc::new(SqlStore::new(&cfg).unwrap());
        let cipher = Arc::new(Aes256GcmCipher::from_key_bytes([0x42u8; 32]));
        (Arc::new(ProfileStore::with_cipher(sql, cipher)), dir)
    }

    fn run_openssl(args: &[&str], cwd: &std::path::Path) {
        let out = Command::new("openssl")
            .args(args)
            .current_dir(cwd)
            .output()
            .expect("openssl binary should be available for TLS tests");
        assert!(
            out.status.success(),
            "openssl {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
    }

    struct TestPki {
        _dir: tempfile::TempDir,
        ca_cert: std::path::PathBuf,
        client_cert: std::path::PathBuf,
        client_key: std::path::PathBuf,
        wrong_key: std::path::PathBuf,
        expired_cert: std::path::PathBuf,
        expired_key: std::path::PathBuf,
    }

    fn generate_test_pki() -> TestPki {
        let dir = tempdir().unwrap();
        let p = dir.path();

        let ca_key = p.join("ca.key");
        let ca_cert = p.join("ca.crt");
        run_openssl(
            &[
                "req",
                "-x509",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-days",
                "30",
                "-subj",
                "/CN=Atlasuri Test CA",
                "-keyout",
                ca_key.to_str().unwrap(),
                "-out",
                ca_cert.to_str().unwrap(),
            ],
            p,
        );

        let client_key = p.join("client.key");
        let client_csr = p.join("client.csr");
        let client_cert = p.join("client.crt");
        run_openssl(
            &[
                "req",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-subj",
                "/CN=atlasuri-client",
                "-keyout",
                client_key.to_str().unwrap(),
                "-out",
                client_csr.to_str().unwrap(),
            ],
            p,
        );
        let client_ext = p.join("client.ext");
        std::fs::write(
            &client_ext,
            "basicConstraints = CA:FALSE\nkeyUsage = digitalSignature\nextendedKeyUsage = clientAuth\n",
        )
        .unwrap();
        run_openssl(
            &[
                "x509",
                "-req",
                "-in",
                client_csr.to_str().unwrap(),
                "-CA",
                ca_cert.to_str().unwrap(),
                "-CAkey",
                ca_key.to_str().unwrap(),
                "-CAcreateserial",
                "-days",
                "30",
                "-extfile",
                client_ext.to_str().unwrap(),
                "-out",
                client_cert.to_str().unwrap(),
            ],
            p,
        );

        let wrong_key = p.join("wrong.key");
        run_openssl(&["genrsa", "-out", wrong_key.to_str().unwrap(), "2048"], p);

        // Generate a genuinely expired certificate using `openssl ca`
        let expired_key = p.join("expired.key");
        let expired_csr = p.join("expired.csr");
        let expired_cert = p.join("expired.crt");
        run_openssl(
            &[
                "req",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-subj",
                "/CN=expired-client",
                "-keyout",
                expired_key.to_str().unwrap(),
                "-out",
                expired_csr.to_str().unwrap(),
            ],
            p,
        );
        std::fs::write(p.join("index.txt"), "").unwrap();
        std::fs::write(p.join("serial"), "1000\n").unwrap();
        std::fs::create_dir_all(p.join("newcerts")).unwrap();
        let cnf = format!(
            "[ca]\ndefault_ca = CA_default\n\
             [CA_default]\ndir = {}\ndatabase = $dir/index.txt\n\
             new_certs_dir = $dir/newcerts\nserial = $dir/serial\n\
             default_md = sha256\npolicy = policy_any\nx509_extensions = v3_client\n\
             [policy_any]\ncommonName = optional\n\
             [v3_client]\nbasicConstraints = CA:FALSE\nkeyUsage = digitalSignature\nextendedKeyUsage = clientAuth\n",
            p.display()
        );
        std::fs::write(p.join("ca.cnf"), cnf).unwrap();
        run_openssl(
            &[
                "ca",
                "-batch",
                "-config",
                "ca.cnf",
                "-cert",
                ca_cert.to_str().unwrap(),
                "-keyfile",
                ca_key.to_str().unwrap(),
                "-startdate",
                "20200101000000Z",
                "-enddate",
                "20200201000000Z",
                "-in",
                expired_csr.to_str().unwrap(),
                "-out",
                expired_cert.to_str().unwrap(),
            ],
            p,
        );

        TestPki {
            _dir: dir,
            ca_cert,
            client_cert,
            client_key,
            wrong_key,
            expired_cert,
            expired_key,
        }
    }

    #[test]
    fn test_aes_256_gcm_cipher_roundtrip_tamper_and_local_key_file() {
        let dir = tempdir().unwrap();
        let cipher = Aes256GcmCipher::from_env_or_dir(dir.path()).unwrap();
        let key_file = dir.path().join("master.key");
        assert!(key_file.exists(), "master.key should be auto-created");

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let mode = std::fs::metadata(&key_file).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }

        let secret = "super-secret-oauth-client-secret-🔑";
        let enc = cipher.encrypt(secret).unwrap();
        assert!(enc.starts_with("enc:v1:"));
        assert!(!enc.contains(secret));
        assert_eq!(cipher.decrypt(&enc).unwrap(), secret);

        // Tamper detection
        let mut tampered = enc.clone();
        let last = tampered.pop().unwrap();
        tampered.push(if last == 'A' { 'B' } else { 'A' });
        assert!(matches!(
            cipher.decrypt(&tampered),
            Err(ProfileError::Crypto(_))
        ));

        // Wrong key rejection
        let other = Aes256GcmCipher::from_key_bytes([0x99u8; 32]);
        assert!(matches!(other.decrypt(&enc), Err(ProfileError::Crypto(_))));

        // Reloading from same dir uses same persisted key
        let reloaded = Aes256GcmCipher::from_env_or_dir(dir.path()).unwrap();
        assert_eq!(reloaded.decrypt(&enc).unwrap(), secret);
    }

    #[tokio::test]
    async fn test_secret_resolver_schemes_and_failures() {
        let resolver = CompositeSecretResolver::with_defaults();
        let key = "ATLASURI_TEST_SECRET_RES_1";
        unsafe {
            std::env::set_var(key, "resolved-token-abc");
        }

        assert_eq!(
            resolver.resolve_str(&format!("env://{key}")).await.unwrap(),
            "resolved-token-abc"
        );
        assert_eq!(
            resolver.resolve_str(&format!("${{{key}}}")).await.unwrap(),
            "resolved-token-abc"
        );
        assert_eq!(
            resolver
                .resolve_str(&format!("https://api.example.com?k=${{{key}}}"))
                .await
                .unwrap(),
            "https://api.example.com?k=resolved-token-abc"
        );
        assert_eq!(
            resolver.resolve_str("plain-literal").await.unwrap(),
            "plain-literal"
        );

        assert!(matches!(
            resolver.resolve_str("env://NON_EXISTENT_VAR_999").await,
            Err(ProfileError::SecretResolution(_))
        ));
        assert!(matches!(
            resolver.resolve_str("aws-sm://prod/db-pass").await,
            Err(ProfileError::SecretResolution(_))
        ));
        assert!(matches!(
            resolver.resolve_str("unknownvault://item").await,
            Err(ProfileError::SecretResolution(_))
        ));

        unsafe {
            std::env::remove_var(key);
        }
    }

    #[test]
    fn test_namespace_fallback_mutual_exclusion_and_delete_guard() {
        let (store, _dir) = make_sled_profile_store();

        // Create default auth and dev override
        store
            .create_auth(
                None,
                "api_auth",
                AuthProfile::Bearer {
                    token: "default-tok".to_string(),
                },
            )
            .unwrap();
        store
            .create_auth(
                Some("dev"),
                "api_auth",
                AuthProfile::Bearer {
                    token: "dev-tok".to_string(),
                },
            )
            .unwrap();

        // Resolution: dev uses dev-tok, stage falls back to default-tok
        let dev_resolved = store.resolve_auth("dev", "api_auth").unwrap().unwrap();
        let stage_resolved = store.resolve_auth("stage", "api_auth").unwrap().unwrap();
        assert_eq!(
            dev_resolved.spec,
            AuthProfile::Bearer {
                token: "dev-tok".to_string()
            }
        );
        assert_eq!(
            stage_resolved.spec,
            AuthProfile::Bearer {
                token: "default-tok".to_string()
            }
        );

        // Masked GET never exposes secret, and PUT with "[REDACTED]" preserves existing secret
        let masked_view = store.get_auth_masked(Some("dev"), "api_auth").unwrap();
        assert!(masked_view.has_secret);
        assert_eq!(
            masked_view.spec,
            AuthProfile::Bearer {
                token: REDACTED_SENTINEL.to_string()
            }
        );

        let updated = store
            .update_auth(
                Some("dev"),
                "api_auth",
                AuthProfile::Bearer {
                    token: REDACTED_SENTINEL.to_string(),
                },
            )
            .unwrap();
        assert_eq!(updated.version, 2);
        assert_eq!(
            store.get_auth_decrypted("dev", "api_auth").unwrap().spec,
            AuthProfile::Bearer {
                token: "dev-tok".to_string()
            }
        );

        // Mutual exclusion check
        let invalid_conn = ConnectionProfile {
            protocol: ConnectionProtocol::Http,
            auth_profile: Some("api_auth".to_string()),
            auth: Some(AuthProfile::Bearer {
                token: "inline".to_string(),
            }),
            tls_profile: None,
            tls: None,
            pool: None,
            base_url: Some("https://api.dev.local".to_string()),
            headers: None,
            timeout: None,
            endpoint: None,
            proto: None,
            proto_includes: None,
            descriptor_set: None,
            metadata: None,
            url: None,
            host: None,
            port: None,
            database: None,
            bind_dn: None,
            base_dn: None,
            kafka: Default::default(),
            brokers: None,
            topic: None,
            nodes: None,
            keyspace: None,
            container: None,
            region: None,
            preferred_regions: None,
            endpoints: None,
            collection: None,
        };
        assert!(matches!(
            store.create_connection(Some("dev"), "orders", invalid_conn),
            Err(ProfileError::Validation(_))
        ));

        // Valid connection referencing dev/api_auth
        let valid_conn = ConnectionProfile {
            protocol: ConnectionProtocol::Http,
            auth_profile: Some("api_auth".to_string()),
            auth: None,
            tls_profile: None,
            tls: None,
            pool: None,
            base_url: Some("https://api.dev.local".to_string()),
            headers: None,
            timeout: None,
            endpoint: None,
            proto: None,
            proto_includes: None,
            descriptor_set: None,
            metadata: None,
            url: None,
            host: None,
            port: None,
            database: None,
            bind_dn: None,
            base_dn: None,
            kafka: Default::default(),
            brokers: None,
            topic: None,
            nodes: None,
            keyspace: None,
            container: None,
            region: None,
            preferred_regions: None,
            endpoints: None,
            collection: None,
        };
        store
            .create_connection(Some("dev"), "orders", valid_conn.clone())
            .unwrap();
        store
            .create_connection(Some("stage"), "orders", valid_conn)
            .unwrap();

        // Deleting dev/api_auth fails with Conflict citing dev/orders
        let err = store
            .delete(Some("dev"), ProfileKind::Auth, "api_auth", false)
            .unwrap_err();
        match err {
            ProfileError::Conflict {
                referencing_connections,
                ..
            } => {
                assert_eq!(referencing_connections, vec!["dev/orders"]);
            }
            other => panic!("expected Conflict, got {other:?}"),
        }

        // Deleting default/api_auth fails with Conflict citing stage/orders (which falls back to default)
        let err_default = store
            .delete(None, ProfileKind::Auth, "api_auth", false)
            .unwrap_err();
        match err_default {
            ProfileError::Conflict {
                referencing_connections,
                ..
            } => {
                assert_eq!(referencing_connections, vec!["stage/orders"]);
            }
            other => panic!("expected Conflict, got {other:?}"),
        }

        // Force delete succeeds
        store
            .delete(Some("dev"), ProfileKind::Auth, "api_auth", true)
            .unwrap();
    }

    #[test]
    fn test_tls_profile_validation_cases() {
        let pki = generate_test_pki();

        // 1. Valid CA + mTLS cert & matching key (file paths)
        let valid_paths = TlsProfile {
            ca_cert_path: Some(pki.ca_cert.to_string_lossy().to_string()),
            client_cert_path: Some(pki.client_cert.to_string_lossy().to_string()),
            client_key_path: Some(pki.client_key.to_string_lossy().to_string()),
            ..Default::default()
        };
        let meta = valid_paths.validate().unwrap();
        assert!(!meta.expired);
        assert_eq!(meta.cert_count, 1);
        assert!(
            meta.subject
                .as_deref()
                .unwrap()
                .contains("Atlasuri Test CA")
        );
        assert!(
            meta.client_subject
                .as_deref()
                .unwrap()
                .contains("atlasuri-client")
        );
        assert_eq!(meta.client_expired, Some(false));

        // 2. Valid inline PEM
        let valid_pem = TlsProfile {
            ca_cert_pem: Some(std::fs::read_to_string(&pki.ca_cert).unwrap()),
            client_cert_pem: Some(std::fs::read_to_string(&pki.client_cert).unwrap()),
            client_key_pem: Some(std::fs::read_to_string(&pki.client_key).unwrap()),
            ..Default::default()
        };
        assert!(valid_pem.validate().is_ok());

        // 3. Both path and PEM for same slot rejected
        let both_slots = TlsProfile {
            ca_cert_path: Some(pki.ca_cert.to_string_lossy().to_string()),
            ca_cert_pem: Some(std::fs::read_to_string(&pki.ca_cert).unwrap()),
            ..Default::default()
        };
        assert!(matches!(
            both_slots.validate(),
            Err(ProfileError::Validation(_))
        ));

        // 4. Partial mTLS (cert without key) rejected
        let partial_mtls = TlsProfile {
            client_cert_path: Some(pki.client_cert.to_string_lossy().to_string()),
            ..Default::default()
        };
        assert!(matches!(
            partial_mtls.validate(),
            Err(ProfileError::Validation(_))
        ));

        // 5. Mismatched client key rejected cryptographically
        let mismatched = TlsProfile {
            ca_cert_path: Some(pki.ca_cert.to_string_lossy().to_string()),
            client_cert_path: Some(pki.client_cert.to_string_lossy().to_string()),
            client_key_path: Some(pki.wrong_key.to_string_lossy().to_string()),
            ..Default::default()
        };
        assert!(matches!(
            mismatched.validate(),
            Err(ProfileError::Validation(_))
        ));

        // 6. Bad PEM rejected
        let bad_pem = TlsProfile {
            ca_cert_pem: Some("not-a-valid-pem".to_string()),
            ..Default::default()
        };
        assert!(matches!(
            bad_pem.validate(),
            Err(ProfileError::Validation(_))
        ));

        // 7. Expired cert returns expired: true and warning
        let expired = TlsProfile {
            ca_cert_path: Some(pki.ca_cert.to_string_lossy().to_string()),
            client_cert_path: Some(pki.expired_cert.to_string_lossy().to_string()),
            client_key_path: Some(pki.expired_key.to_string_lossy().to_string()),
            ..Default::default()
        };
        let expired_meta = expired.validate().unwrap();
        assert_eq!(expired_meta.client_expired, Some(true));
        assert!(
            expired_meta.warnings.iter().any(|w| w.contains("expired")),
            "{expired_meta:?}"
        );

        // 8. Reqwest mTLS client builder pairs CA + PEM client identity with rustls cleanly
        let mat = ResolvedTlsMaterial {
            ca_pem: Some(std::fs::read(&pki.ca_cert).unwrap()),
            client_cert_pem: Some(std::fs::read(&pki.client_cert).unwrap()),
            client_key_pem: Some(std::fs::read(&pki.client_key).unwrap()),
            domain_name: None,
            insecure_skip_verify: false,
            starttls: false,
        };
        build_reqwest_client_with_tls(None, Some(&mat), Some(4), None)
            .expect("reqwest mTLS client should build cleanly with rustls PEM identity");
    }

    #[tokio::test]
    async fn test_oauth2_and_token_endpoint_single_flight_and_401_refresh() {
        let oauth_hits = Arc::new(AtomicUsize::new(0));
        let custom_hits = Arc::new(AtomicUsize::new(0));
        let oauth_hits_srv = Arc::clone(&oauth_hits);
        let custom_hits_srv = Arc::clone(&custom_hits);

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = HttpServer::new(move || {
            let oauth_c = Arc::clone(&oauth_hits_srv);
            let custom_c = Arc::clone(&custom_hits_srv);
            App::new()
                .route(
                    "/oauth/token",
                    web::post().to(move |req: HttpRequest, body: web::Bytes| {
                        let c = Arc::clone(&oauth_c);
                        async move {
                            let n = c.fetch_add(1, Ordering::SeqCst) + 1;
                            let auth_hdr = req
                                .headers()
                                .get("authorization")
                                .and_then(|v| v.to_str().ok())
                                .unwrap_or("");
                            let body_str = String::from_utf8_lossy(&body);
                            assert!(
                                auth_hdr.starts_with("Basic ")
                                    || body_str.contains("client_secret="),
                                "missing client auth"
                            );
                            HttpResponse::Ok().json(serde_json::json!({
                                "access_token": format!("oauth-tok-{n}"),
                                "token_type": "Bearer",
                                "expires_in": 3600
                            }))
                        }
                    }),
                )
                .route(
                    "/custom/login",
                    web::post().to(move || {
                        let c = Arc::clone(&custom_c);
                        async move {
                            let n = c.fetch_add(1, Ordering::SeqCst) + 1;
                            HttpResponse::Ok().json(serde_json::json!({
                                "data": {
                                    "jwt": format!("custom-jwt-{n}"),
                                    "ttl": 120
                                }
                            }))
                        }
                    }),
                )
        })
        .workers(2)
        .listen(listener)
        .unwrap()
        .run();
        let handle = server.handle();
        tokio::spawn(server);

        let cache = Arc::new(OAuthTokenCache::new());
        let registry = Arc::new(ProfileRegistry::empty());
        let resolver = Arc::new(CompositeSecretResolver::with_defaults());

        let oauth_profile = AuthProfile::Oauth2ClientCredentials {
            token_url: format!("http://127.0.0.1:{port}/oauth/token"),
            client_id: "svc-client".to_string(),
            client_secret: "svc-secret".to_string(),
            scope: Some("orders:read".to_string()),
            audience: None,
            auth_method: Some(OAuth2AuthMethod::ClientSecretBasic),
            refresh_margin_secs: Some(30),
            tls_profile: None,
            retry_on_401: Some(true),
        };
        let oauth_key = TokenCacheKey {
            env: "dev".to_string(),
            profile_key: "orders_oauth".to_string(),
            version: 1,
        };

        // 20 concurrent VUs must produce exactly 1 IdP hit
        let mut futs = Vec::new();
        for _ in 0..20 {
            let c = Arc::clone(&cache);
            let p = oauth_profile.clone();
            let k = oauth_key.clone();
            let r = Arc::clone(&registry);
            let res = Arc::clone(&resolver);
            futs.push(tokio::spawn(async move {
                c.get_token(&k, &p, "dev", &r, &res).await.unwrap()
            }));
        }
        let mut tokens = Vec::new();
        for f in futs {
            tokens.push(f.await.unwrap());
        }
        assert_eq!(oauth_hits.load(Ordering::SeqCst), 1);
        assert!(
            tokens
                .iter()
                .all(|(pfx, tok)| pfx == "Bearer" && tok == "oauth-tok-1")
        );

        // 20 concurrent 401 force_refresh calls for the same failed token must produce only 1 more IdP hit
        let mut refresh_futs = Vec::new();
        for _ in 0..20 {
            let c = Arc::clone(&cache);
            let p = oauth_profile.clone();
            let k = oauth_key.clone();
            let r = Arc::clone(&registry);
            let res = Arc::clone(&resolver);
            refresh_futs.push(tokio::spawn(async move {
                c.force_refresh(&k, "oauth-tok-1", &p, "dev", &r, &res)
                    .await
                    .unwrap()
            }));
        }
        for f in refresh_futs {
            let (_, tok) = f.await.unwrap();
            assert_eq!(tok, "oauth-tok-2");
        }
        assert_eq!(oauth_hits.load(Ordering::SeqCst), 2);

        // Generic token_endpoint test
        let custom_profile = AuthProfile::TokenEndpoint {
            token_url: format!("http://127.0.0.1:{port}/custom/login"),
            method: Some("POST".to_string()),
            headers: None,
            body: Some(serde_json::json!({"username": "u", "password": "p"})),
            token_json_path: "data.jwt".to_string(),
            expires_in_json_path: Some("data.ttl".to_string()),
            default_ttl_secs: Some(60),
            refresh_margin_secs: Some(10),
            tls_profile: None,
            retry_on_401: Some(true),
            token_prefix: Some("Bearer".to_string()),
        };
        let custom_key = TokenCacheKey {
            env: "dev".to_string(),
            profile_key: "custom_login".to_string(),
            version: 1,
        };
        let (pfx, tok) = cache
            .get_token(&custom_key, &custom_profile, "dev", &registry, &resolver)
            .await
            .unwrap();
        assert_eq!(pfx, "Bearer");
        assert_eq!(tok, "custom-jwt-1");
        assert_eq!(custom_hits.load(Ordering::SeqCst), 1);

        handle.stop(true).await;
    }

    #[tokio::test]
    async fn test_global_variables_2d_resolution_and_interpolation() {
        let yaml = r#"
environments:
  default:
    variables:
      api_host: "default-global.local"
      region:
        scope: "*"
        value: "us-east-1"
      scoped_only:
        scope: "payments"
        value: "default-payments-val"
      smoke_only:
        scope: "payments.checkout.smoke"
        value: "default-smoke-val"
      full_url: "https://{{api_host}}/{{region}}/{{endpoint_suffix}}"
      endpoint_suffix:
        scope: "payments.checkout"
        value: "v1/pay"
  prod:
    variables:
      api_host:
        scope: "*"
        value: "prod-global.internal"
      region:
        scope: "payments"
        value: "eu-west-1"
      checkout_note:
        scope: "payments.checkout"
        value: "checkout-{{global.region}}"
      smoke_host:
        scope: "payments.checkout.smoke"
        value: "smoke.prod.internal"
      api_host_smoke:
        scope: "payments.checkout.smoke"
        value: "https://{{smoke_host}}/{{region}}"
"#;
        let overlay = FileProfileLoader::from_yaml_str(yaml).unwrap();
        let registry = ProfileRegistry::new(None, Some(Arc::new(overlay)));
        let resolver = CompositeSecretResolver::with_defaults();

        let resolved = registry
            .resolve_variables("prod", Some("payments.checkout.smoke"), &resolver)
            .await
            .unwrap();

        // Precedence: (prod, payments.checkout.smoke) > (prod, payments.checkout) > (prod, payments) > (prod, *) > (default, ...)
        assert_eq!(
            resolved.get("api_host").unwrap().value.to_display_string(),
            "prod-global.internal"
        );
        assert_eq!(resolved.get("api_host").unwrap().env, "prod");
        assert_eq!(resolved.get("api_host").unwrap().scope, "*");

        assert_eq!(
            resolved.get("region").unwrap().value.to_display_string(),
            "eu-west-1"
        );
        assert_eq!(resolved.get("region").unwrap().env, "prod");
        assert_eq!(resolved.get("region").unwrap().scope, "payments");

        assert_eq!(
            resolved
                .get("smoke_only")
                .unwrap()
                .value
                .to_display_string(),
            "default-smoke-val"
        );
        assert_eq!(resolved.get("smoke_only").unwrap().env, "default");

        // Multi-hop interpolation across scopes/envs (`full_url` resolves prod's overridden `api_host` and `region`)
        assert_eq!(
            resolved.get("full_url").unwrap().value.to_display_string(),
            "https://prod-global.internal/eu-west-1/v1/pay"
        );
        assert_eq!(
            resolved
                .get("checkout_note")
                .unwrap()
                .value
                .to_display_string(),
            "checkout-eu-west-1"
        );
        assert_eq!(
            resolved
                .get("global.api_host_smoke")
                .unwrap()
                .value
                .to_display_string(),
            "https://smoke.prod.internal/eu-west-1"
        );
    }

    #[tokio::test]
    async fn test_global_variables_cycles_depth_and_uri_preservation() {
        let (store, _dir) = make_sled_profile_store();

        // Self-reference / same-scope cycle rejected on create_variable
        store
            .create_variable(
                Some("dev"),
                "a",
                VariableProfile {
                    value: VariableValue::String("{{b}}".to_string()),
                    scope: "*".to_string(),
                    secret: false,
                    description: None,
                },
            )
            .unwrap();
        let cycle_err = store
            .create_variable(
                Some("dev"),
                "b",
                VariableProfile {
                    value: VariableValue::String("prefix-{{a}}".to_string()),
                    scope: "*".to_string(),
                    secret: false,
                    description: None,
                },
            )
            .unwrap_err();
        assert!(
            cycle_err
                .to_string()
                .contains("circular global variable reference"),
            "unexpected error: {cycle_err}"
        );

        // Cross-scope cycle detected at graph resolution
        store
            .create_variable(
                Some("dev"),
                "cross_a",
                VariableProfile {
                    value: VariableValue::String("{{cross_b}}".to_string()),
                    scope: "payments".to_string(),
                    secret: false,
                    description: None,
                },
            )
            .unwrap();
        store
            .create_variable(
                Some("default"),
                "cross_b",
                VariableProfile {
                    value: VariableValue::String("{{cross_a}}".to_string()),
                    scope: "*".to_string(),
                    secret: false,
                    description: None,
                },
            )
            .unwrap();
        let registry = ProfileRegistry::new(Some(Arc::clone(&store)), None);
        let resolver = CompositeSecretResolver::with_defaults();
        let cross_err = registry
            .resolve_variables("dev", Some("payments"), &resolver)
            .await
            .unwrap_err();
        assert!(
            cross_err
                .to_string()
                .contains("circular global variable reference"),
            "unexpected cross-scope error: {cross_err}"
        );

        // Depth > MAX_VARIABLE_DEPTH rejected on create_variable & graph resolution
        let (depth_store, _dir2) = make_sled_profile_store();
        depth_store
            .create_variable(
                Some("dev"),
                "v0",
                VariableProfile {
                    value: VariableValue::String("leaf".to_string()),
                    scope: "*".to_string(),
                    secret: false,
                    description: None,
                },
            )
            .unwrap();
        for idx in 1..=MAX_VARIABLE_DEPTH {
            let res = depth_store.create_variable(
                Some("dev"),
                &format!("v{idx}"),
                VariableProfile {
                    value: VariableValue::String(format!("{{{{v{}}}}}", idx - 1)),
                    scope: "*".to_string(),
                    secret: false,
                    description: None,
                },
            );
            if idx < MAX_VARIABLE_DEPTH {
                res.unwrap();
            } else {
                // Depth MAX_VARIABLE_DEPTH chain has MAX_VARIABLE_DEPTH+1 nodes (visiting.len() == MAX_VARIABLE_DEPTH)
                let err = res.unwrap_err();
                assert!(
                    err.to_string().contains("exceeds maximum depth"),
                    "expected depth error, got: {err}"
                );
            }
        }

        // Non-secret s3:// and grpc:// strings are preserved verbatim without secret-provider errors
        let (uri_store, _dir3) = make_sled_profile_store();
        uri_store
            .create_variable(
                Some("dev"),
                "artifact_uri",
                VariableProfile {
                    value: VariableValue::String("s3://bucket/path/data.csv".to_string()),
                    scope: "*".to_string(),
                    secret: false,
                    description: None,
                },
            )
            .unwrap();
        uri_store
            .create_variable(
                Some("dev"),
                "grpc_target",
                VariableProfile {
                    value: VariableValue::String("grpc://orders-svc:50051".to_string()),
                    scope: "*".to_string(),
                    secret: false,
                    description: None,
                },
            )
            .unwrap();
        let uri_reg = ProfileRegistry::new(Some(uri_store), None);
        let uri_resolved = uri_reg
            .resolve_variables("dev", None, &resolver)
            .await
            .unwrap();
        assert_eq!(
            uri_resolved
                .get("artifact_uri")
                .unwrap()
                .value
                .to_display_string(),
            "s3://bucket/path/data.csv"
        );
        assert_eq!(
            uri_resolved
                .get("grpc_target")
                .unwrap()
                .value
                .to_display_string(),
            "grpc://orders-svc:50051"
        );
    }

    #[tokio::test]
    async fn test_global_variables_encryption_masking_and_cross_profile_interpolation() {
        let dir = tempdir().unwrap();
        let cfg = StorageConfig {
            data_dir: dir.path().to_path_buf(),
            ..Default::default()
        };
        let sled = Arc::new(SqlStore::new(&cfg).unwrap());
        let cipher = Arc::new(Aes256GcmCipher::from_key_bytes([0x55u8; 32]));
        let store = Arc::new(ProfileStore::with_cipher(Arc::clone(&sled), cipher));

        let secret_plaintext = "sk_live_top_secret_987654";
        store
            .create_variable(
                Some("prod"),
                "stripe_key",
                VariableProfile {
                    value: VariableValue::String(secret_plaintext.to_string()),
                    scope: "*".to_string(),
                    secret: true,
                    description: Some("Stripe key".to_string()),
                },
            )
            .unwrap();

        // Inspect raw bytes stored in Sled: must contain enc:v1: and zero plaintext
        let raw_bytes = sled
            .get_raw("profile:prod:variables:_global:stripe_key")
            .unwrap()
            .expect("raw key should exist");
        let raw_str = String::from_utf8(raw_bytes).unwrap();
        assert!(raw_str.contains("enc:v1:"), "raw sled payload: {raw_str}");
        assert!(
            !raw_str.contains(secret_plaintext),
            "plaintext secret leaked in sled: {raw_str}"
        );

        // Masked view returns [REDACTED]; update with [REDACTED] preserves original secret
        let masked = store
            .get_variable_masked(Some("prod"), Some("*"), "stripe_key")
            .unwrap();
        assert_eq!(masked.spec.value.to_display_string(), REDACTED_SENTINEL);
        assert!(masked.spec.secret);

        let updated = store
            .update_variable(
                Some("prod"),
                Some("*"),
                "stripe_key",
                VariableProfile {
                    value: VariableValue::String(REDACTED_SENTINEL.to_string()),
                    scope: "*".to_string(),
                    secret: true,
                    description: Some("Updated description".to_string()),
                },
            )
            .unwrap();
        assert_eq!(updated.version, 2);
        assert_eq!(updated.spec.value.to_display_string(), REDACTED_SENTINEL);

        let decrypted = store
            .get_variable_decrypted("prod", "*", "stripe_key")
            .unwrap();
        assert_eq!(decrypted.spec.value.to_display_string(), secret_plaintext);

        // Cross-profile interpolation for connections & auth_profiles
        store
            .create_variable(
                Some("prod"),
                "api_host",
                VariableProfile {
                    value: VariableValue::String("api.prod.internal:8443".to_string()),
                    scope: "payments.smoke".to_string(),
                    secret: false,
                    description: None,
                },
            )
            .unwrap();
        store
            .create_variable(
                Some("prod"),
                "header_prefix",
                VariableProfile {
                    value: VariableValue::String("X-Tenant".to_string()),
                    scope: "*".to_string(),
                    secret: false,
                    description: None,
                },
            )
            .unwrap();
        store
            .create_auth(
                Some("prod"),
                "tenant_key_auth",
                AuthProfile::ApiKey {
                    key: "api-key-plaintext".to_string(),
                    header: Some("{{header_prefix}}-Key".to_string()),
                    query_param: None,
                    prefix: None,
                },
            )
            .unwrap();
        let conn: ConnectionProfile = serde_json::from_value(serde_json::json!({
            "protocol": "http",
            "base_url": "https://{{global.api_host}}/v3",
            "auth_profile": "tenant_key_auth"
        }))
        .unwrap();
        store
            .create_connection(Some("prod"), "payments_api", conn)
            .unwrap();

        let registry = ProfileRegistry::new(Some(store), None);
        let resolver = CompositeSecretResolver::with_defaults();
        let vars = registry
            .resolve_variables("prod", Some("payments.smoke"), &resolver)
            .await
            .unwrap();

        assert!(!vars.non_secret_snapshot.contains_key("stripe_key"));
        assert!(vars.secret_names.contains(&"stripe_key".to_string()));
        assert!(vars.secret_values.contains(&secret_plaintext.to_string()));

        let resolved_conn = registry
            .resolve_connection_with_vars("prod", "payments_api", Some(&vars), true)
            .unwrap()
            .unwrap();
        assert_eq!(
            resolved_conn.spec.base_url.as_deref(),
            Some("https://api.prod.internal:8443/v3")
        );

        let resolved_auth = registry
            .resolve_auth_with_vars("prod", "tenant_key_auth", Some(&vars), true)
            .unwrap()
            .unwrap();
        match resolved_auth.spec {
            AuthProfile::ApiKey { key, header, .. } => {
                assert_eq!(key, "api-key-plaintext");
                assert_eq!(header.as_deref(), Some("X-Tenant-Key"));
            }
            other => panic!("unexpected auth variant: {other:?}"),
        }
    }
}
