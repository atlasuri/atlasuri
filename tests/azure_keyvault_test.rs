use actix_web::{App, HttpRequest, HttpResponse, HttpServer, web};
use async_trait::async_trait;
use atlasuri::dsl::dsl_parser::TestPlan;
use atlasuri::engine::compiler::Compiler;
use atlasuri::engine::config::StorageConfig;
use atlasuri::engine::manager::RunManager;
use atlasuri::engine::pool::{PoolManager, PoolScope};
use atlasuri::engine::state::{StepResult, StepStatus};
use atlasuri::engine::storage::SqlStore;
use atlasuri::engine::worker::VuWorker;
use atlasuri::profiles::keyvault::{AzureKeyVaultConfig, AzureKeyVaultSecretResolver, resolve_arc};
use atlasuri::profiles::{
    Aes256GcmCipher, AuthProfile, CompositeSecretResolver, ProfileRegistry, ProfileStore,
    VariableProfile, VariableValue,
};
use azure_core::credentials::{AccessToken, Secret, TokenCredential, TokenRequestOptions};
use std::collections::HashMap;
use std::net::TcpListener;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tempfile::tempdir;

#[derive(Debug)]
struct StaticTokenCredential {
    token: String,
    calls: AtomicUsize,
}

impl StaticTokenCredential {
    fn new(token: &str) -> Arc<Self> {
        Arc::new(Self {
            token: token.to_string(),
            calls: AtomicUsize::new(0),
        })
    }
}

#[async_trait]
impl TokenCredential for StaticTokenCredential {
    async fn get_token(
        &self,
        scopes: &[&str],
        _options: Option<TokenRequestOptions<'_>>,
    ) -> azure_core::Result<AccessToken> {
        assert_eq!(scopes, &["https://vault.azure.net/.default"]);
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(AccessToken::new(
            Secret::new(self.token.clone()),
            azure_core::time::OffsetDateTime::now_utc() + azure_core::time::Duration::hours(1),
        ))
    }
}

#[derive(Clone, Default)]
struct MockKvState {
    secrets: Arc<RwLock<HashMap<String, (String, Option<String>, bool)>>>,
    forced_status: Arc<RwLock<Option<(u16, String)>>>,
    fail_first_n_429: Arc<AtomicUsize>,
    requests: Arc<AtomicUsize>,
    last_auth_header: Arc<RwLock<Option<String>>>,
    last_uri: Arc<RwLock<Option<String>>>,
}

impl MockKvState {
    fn set_secret(&self, name: &str, value: &str, version: Option<&str>, enabled: bool) {
        self.secrets.write().unwrap().insert(
            name.to_string(),
            (value.to_string(), version.map(ToString::to_string), enabled),
        );
    }

    fn set_forced_status(&self, status: Option<(u16, &str)>) {
        *self.forced_status.write().unwrap() = status.map(|(c, b)| (c, b.to_string()));
    }
}

async fn start_mock_kv(state: MockKvState) -> (String, actix_web::dev::ServerHandle) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");

    let server = HttpServer::new(move || {
        let st = state.clone();
        App::new()
            .app_data(web::Data::new(st))
            .route("/secrets/{name}", web::get().to(handle_get_secret))
            .route(
                "/secrets/{name}/{version}",
                web::get().to(handle_get_secret),
            )
    })
    .listen(listener)
    .unwrap()
    .run();

    let handle = server.handle();
    tokio::spawn(server);
    (base_url, handle)
}

async fn handle_get_secret(req: HttpRequest, state: web::Data<MockKvState>) -> HttpResponse {
    state.requests.fetch_add(1, Ordering::SeqCst);
    *state.last_uri.write().unwrap() = Some(req.uri().to_string());
    *state.last_auth_header.write().unwrap() = req
        .headers()
        .get("authorization")
        .and_then(|h| h.to_str().ok())
        .map(ToString::to_string);

    let remaining_429 = state.fail_first_n_429.load(Ordering::SeqCst);
    if remaining_429 > 0 {
        state.fail_first_n_429.fetch_sub(1, Ordering::SeqCst);
        return HttpResponse::TooManyRequests()
            .insert_header(("Retry-After", "0"))
            .body("throttled");
    }

    if let Some((code, body)) = state.forced_status.read().unwrap().clone() {
        return HttpResponse::build(actix_web::http::StatusCode::from_u16(code).unwrap())
            .body(body);
    }

    let name = req.match_info().get("name").unwrap_or("");
    let maybe_ver = req.match_info().get("version");
    let lookup_key = maybe_ver
        .map(|v| format!("{name}/{v}"))
        .unwrap_or_else(|| name.to_string());

    let map = state.secrets.read().unwrap();
    let entry = map.get(&lookup_key).or_else(|| map.get(name));
    match entry {
        Some((val, ver, enabled)) => {
            let v = ver.clone().unwrap_or_else(|| "v1".to_string());
            HttpResponse::Ok().json(serde_json::json!({
                "value": val,
                "id": format!("http://mock-kv/secrets/{name}/{v}"),
                "attributes": { "enabled": enabled }
            }))
        }
        None => HttpResponse::NotFound().json(serde_json::json!({
            "error": { "code": "SecretNotFound", "message": "not found" }
        })),
    }
}

fn make_test_resolver(
    cache_ttl: Option<Duration>,
    immutable_ttl: Duration,
    cooldown: Duration,
) -> Arc<AzureKeyVaultSecretResolver> {
    let cfg = AzureKeyVaultConfig {
        auth_mode: "test".to_string(),
        cache_ttl,
        immutable_ttl,
        max_entries: 64,
        refresh_cooldown: cooldown,
        api_version: "7.4".to_string(),
        timeout: Duration::from_secs(5),
        max_retries: 2,
        allow_unsafe_endpoint: true,
    };
    Arc::new(AzureKeyVaultSecretResolver::with_credential(
        cfg,
        StaticTokenCredential::new("fake-entra-jwt-token"),
    ))
}

#[tokio::test]
async fn wire_protocol_singleflight_and_headers() {
    let state = MockKvState::default();
    state.set_secret(
        "cosmos-key",
        "00123;key=val$!{{raw}}é\nline2",
        Some("abc123"),
        true,
    );
    let (base_url, handle) = start_mock_kv(state.clone()).await;

    let resolver = make_test_resolver(
        Some(Duration::from_secs(60)),
        Duration::from_secs(3600),
        Duration::from_secs(15),
    );
    let target = format!("{base_url}/secrets/cosmos-key");

    let mut handles = Vec::new();
    for _ in 0..100 {
        let r = Arc::clone(&resolver);
        let t = target.clone();
        handles.push(tokio::spawn(
            async move { resolve_arc(&r, &t).await.unwrap() },
        ));
    }
    for h in handles {
        assert_eq!(h.await.unwrap(), "00123;key=val$!{{raw}}é\nline2");
    }

    assert_eq!(
        state.requests.load(Ordering::SeqCst),
        1,
        "singleflight must issue exactly 1 HTTP request"
    );
    assert_eq!(
        state.last_uri.read().unwrap().as_deref(),
        Some("/secrets/cosmos-key?api-version=7.4")
    );
    assert_eq!(
        state.last_auth_header.read().unwrap().as_deref(),
        Some("Bearer fake-entra-jwt-token")
    );
    let _ = handle.stop(true).await;
}

#[tokio::test]
async fn hybrid_swr_background_refresh_and_stale_on_outage() {
    let state = MockKvState::default();
    state.set_secret("app-tag", "v1", Some("1"), true);
    let (base_url, handle) = start_mock_kv(state.clone()).await;

    let resolver = make_test_resolver(
        Some(Duration::from_millis(80)),
        Duration::from_secs(3600),
        Duration::from_secs(15),
    );
    let target = format!("{base_url}/secrets/app-tag");

    assert_eq!(resolve_arc(&resolver, &target).await.unwrap(), "v1");
    assert_eq!(state.requests.load(Ordering::SeqCst), 1);

    // Rotate secret and wait past TTL
    state.set_secret("app-tag", "v2", Some("2"), true);
    tokio::time::sleep(Duration::from_millis(120)).await;

    // SWR returns stale immediately and triggers background refresh
    assert_eq!(resolve_arc(&resolver, &target).await.unwrap(), "v1");
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(resolve_arc(&resolver, &target).await.unwrap(), "v2");
    assert_eq!(state.requests.load(Ordering::SeqCst), 2);

    // Outage (503) after TTL must keep serving cached v2 indefinitely
    state.set_forced_status(Some((503, "service unavailable")));
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(resolve_arc(&resolver, &target).await.unwrap(), "v2");
    // Wait long enough for background 503 retries (200ms + 400ms + jitter <= ~1200ms) to complete
    tokio::time::sleep(Duration::from_millis(1300)).await;
    assert_eq!(resolve_arc(&resolver, &target).await.unwrap(), "v2");

    // Explicit revocation (403 SecretDisabled) evicts cache so subsequent call fails loudly
    state.set_forced_status(Some((
        403,
        r#"{"error":{"code":"Forbidden","innererror":{"code":"SecretDisabled"}}}"#,
    )));
    // Wait for any previous background 503 refresh to release singleflight slot
    tokio::time::sleep(Duration::from_millis(1300)).await;
    let _ = resolve_arc(&resolver, &target).await; // triggers background revocation eviction
    tokio::time::sleep(Duration::from_millis(250)).await;
    let err = resolve_arc(&resolver, &target)
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("secret is disabled"), "unexpected err: {err}");
    let _ = handle.stop(true).await;
}

#[tokio::test]
async fn retry_429_and_fail_fast_404_403_401() {
    let state = MockKvState::default();
    state.set_secret("flaky", "recovered", Some("1"), true);
    state.fail_first_n_429.store(1, Ordering::SeqCst);
    let (base_url, handle) = start_mock_kv(state.clone()).await;

    let resolver = make_test_resolver(
        Some(Duration::from_secs(60)),
        Duration::from_secs(3600),
        Duration::from_secs(15),
    );
    let flaky_url = format!("{base_url}/secrets/flaky");
    assert_eq!(
        resolve_arc(&resolver, &flaky_url).await.unwrap(),
        "recovered"
    );
    assert_eq!(state.requests.load(Ordering::SeqCst), 2);

    // 404 fails fast with 1 attempt
    state.requests.store(0, Ordering::SeqCst);
    let missing_url = format!("{base_url}/secrets/missing");
    let err = resolve_arc(&resolver, &missing_url)
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("not found"), "unexpected 404 err: {err}");
    assert_eq!(state.requests.load(Ordering::SeqCst), 1);

    // 403 Firewall fails fast with 1 attempt
    state.requests.store(0, Ordering::SeqCst);
    state.set_forced_status(Some((
        403,
        r#"{"error":{"code":"Forbidden","innererror":{"code":"ForbiddenByFirewall"}}}"#,
    )));
    let err = resolve_arc(&resolver, &format!("{base_url}/secrets/fw"))
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("firewall"), "unexpected 403 err: {err}");
    assert_eq!(state.requests.load(Ordering::SeqCst), 1);

    // 401 fails fast with 1 attempt
    state.requests.store(0, Ordering::SeqCst);
    state.set_forced_status(Some((401, "unauthorized")));
    let err = resolve_arc(&resolver, &format!("{base_url}/secrets/unauth"))
        .await
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("401 Unauthorized"),
        "unexpected 401 err: {err}"
    );
    assert_eq!(state.requests.load(Ordering::SeqCst), 1);

    let _ = handle.stop(true).await;
}

#[tokio::test]
async fn reactive_force_refresh_respects_cooldown_and_pinned_version_immutable_ttl() {
    let state = MockKvState::default();
    state.set_secret("rot-key", "old", Some("1"), true);
    let (base_url, handle) = start_mock_kv(state.clone()).await;

    let resolver = make_test_resolver(
        Some(Duration::from_millis(50)),
        Duration::from_secs(3600),
        Duration::from_secs(60),
    );
    let url = format!("{base_url}/secrets/rot-key");
    assert_eq!(resolve_arc(&resolver, &url).await.unwrap(), "old");

    state.set_secret("rot-key", "new-1", Some("2"), true);
    assert_eq!(resolver.force_refresh(&url).await.unwrap(), "new-1");
    assert_eq!(state.requests.load(Ordering::SeqCst), 2);

    // Inside cooldown: returns cached value without hitting server
    state.set_secret("rot-key", "new-2", Some("3"), true);
    assert_eq!(resolver.force_refresh(&url).await.unwrap(), "new-1");
    assert_eq!(state.requests.load(Ordering::SeqCst), 2);

    // Version-pinned secret stays fresh beyond unversioned TTL (50ms)
    state.set_secret("pinned/v1abc", "immutable-val", Some("v1abc"), true);
    let pinned_url = format!("{base_url}/secrets/pinned/v1abc");
    assert_eq!(
        resolve_arc(&resolver, &pinned_url).await.unwrap(),
        "immutable-val"
    );
    tokio::time::sleep(Duration::from_millis(120)).await;
    state.set_secret("pinned/v1abc", "should-not-refetch", Some("v1abc"), true);
    assert_eq!(
        resolve_arc(&resolver, &pinned_url).await.unwrap(),
        "immutable-val"
    );
    assert_eq!(state.requests.load(Ordering::SeqCst), 3);

    let _ = handle.stop(true).await;
}

#[tokio::test]
async fn end_to_end_run_manager_with_variables_auth_and_redaction() {
    let kv_state = MockKvState::default();
    kv_state.set_secret("api-token", "tok-super-secret-xyz", Some("1"), true);
    kv_state.set_secret("env-tag", "kv-live-tag", Some("1"), true);
    let (kv_base, kv_handle) = start_mock_kv(kv_state.clone()).await;

    // Start target HTTP echo server verifying wire headers
    let target_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let target_addr = target_listener.local_addr().unwrap();
    let seen_auth = Arc::new(RwLock::new(Vec::<String>::new()));
    let seen_tags = Arc::new(RwLock::new(Vec::<String>::new()));
    let auth_c = Arc::clone(&seen_auth);
    let tag_c = Arc::clone(&seen_tags);
    let target_server = HttpServer::new(move || {
        let a = Arc::clone(&auth_c);
        let t = Arc::clone(&tag_c);
        App::new().route(
            "/echo",
            web::get().to(move |req: HttpRequest| {
                let a = Arc::clone(&a);
                let t = Arc::clone(&t);
                async move {
                    if let Some(h) = req
                        .headers()
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                    {
                        a.write().unwrap().push(h.to_string());
                    }
                    if let Some(h) = req.headers().get("x-env-tag").and_then(|v| v.to_str().ok()) {
                        t.write().unwrap().push(h.to_string());
                    }
                    HttpResponse::Ok().json(serde_json::json!({"ok": true}))
                }
            }),
        )
    })
    .listen(target_listener)
    .unwrap()
    .run();
    let target_handle = target_server.handle();
    tokio::spawn(target_server);

    let dir = tempdir().unwrap();
    let cfg = StorageConfig {
        data_dir: dir.path().to_path_buf(),
        ..Default::default()
    };
    let sql = Arc::new(SqlStore::new(&cfg).unwrap());
    let cipher = Arc::new(Aes256GcmCipher::from_key_bytes([0x55u8; 32]));
    let prof_store = Arc::new(ProfileStore::with_cipher(sql.clone(), cipher));

    // Seed secret variable + non-secret variable + auth profile referencing azure-kv://
    prof_store
        .upsert_variable(
            Some("dev"),
            "api_secret_var",
            VariableProfile {
                value: VariableValue::String(format!("azure-kv://{kv_base}/secrets/api-token")),
                scope: "*".to_string(),
                secret: true,
                description: None,
            },
        )
        .unwrap();
    prof_store
        .upsert_variable(
            Some("dev"),
            "env_tag_var",
            VariableProfile {
                value: VariableValue::String(format!("azure-kv://{kv_base}/secrets/env-tag")),
                scope: "*".to_string(),
                secret: false,
                description: None,
            },
        )
        .unwrap();
    prof_store
        .upsert_auth(
            Some("dev"),
            "kv_bearer",
            AuthProfile::Bearer {
                token: format!("${{azure-kv://{kv_base}/secrets/api-token}}"),
            },
        )
        .unwrap();

    let kv_resolver = make_test_resolver(
        Some(Duration::from_secs(60)),
        Duration::from_secs(3600),
        Duration::from_secs(15),
    );
    let composite = Arc::new(CompositeSecretResolver::with_defaults_and_override(
        kv_resolver,
    ));

    let registry = Arc::new(ProfileRegistry::new(Some(prof_store), None));
    let resolved_vars = Arc::new(
        registry
            .resolve_variables("dev", Some("kv.e2e"), &composite)
            .await
            .unwrap(),
    );

    // Non-secret variable from Key Vault remains visible; secret variable is redacted
    assert_eq!(
        resolved_vars.non_secret_snapshot.get("env_tag_var"),
        Some(&serde_json::json!("kv-live-tag"))
    );
    assert!(
        !resolved_vars
            .non_secret_snapshot
            .contains_key("api_secret_var")
    );
    assert!(
        resolved_vars
            .secret_names
            .contains(&"api_secret_var".to_string())
    );
    assert!(
        resolved_vars
            .secret_values
            .contains(&"tok-super-secret-xyz".to_string())
    );

    let yaml = format!(
        r#"
test: kv.e2e
config:
  env: dev
  virtual_users: 4
  iterations: 1
  mock_strategy: disabled
scenario:
  - name: call_echo
    protocol: http
    endpoint: "http://{target_addr}/echo"
    method: GET
    auth_profile: kv_bearer
    headers:
      x-env-tag: "{{{{env_tag_var}}}}"
    validate:
      - response.status == 200
"#
    );
    let test_plan: TestPlan = serde_yaml::from_str(&yaml).unwrap();
    let exec_plan = Arc::new(Compiler::compile(&test_plan).unwrap());

    let mut pool = PoolManager::new(PoolScope::PerRun, "dev".to_string(), registry.clone())
        .with_resolved_variables(resolved_vars.clone(), true);
    pool.resolver = composite.clone();
    let pool = Arc::new(pool);

    // Run 4 concurrent VUs against the real local HTTP server using the mock Key Vault pool
    let mut handles = Vec::new();
    for vu_id in 0..4u32 {
        let p = Arc::clone(&exec_plan);
        let s = Arc::clone(&sql);
        let pm = Arc::clone(&pool);
        let rv = Arc::clone(&resolved_vars);
        handles.push(tokio::spawn(async move {
            let mut w = VuWorker::new(vu_id, p, s)
                .with_pool_manager(Some(pm))
                .with_resolved_variables(Some(rv));
            w.run().await
        }));
    }
    for h in handles {
        let res = h.await.unwrap().unwrap();
        assert!(res.is_none(), "VU returned error: {res:?}");
    }

    let raw_results = sql.get_run_results(&exec_plan.run_id).unwrap();
    let results: Vec<StepResult> = raw_results
        .iter()
        .map(|s| serde_json::from_str::<StepResult>(s).unwrap())
        .collect();
    assert_eq!(results.len(), 4);
    assert!(results.iter().all(|r| r.status == StepStatus::Success));
    assert!(
        seen_auth
            .read()
            .unwrap()
            .iter()
            .all(|h| h == "Bearer tok-super-secret-xyz")
    );
    assert!(seen_tags.read().unwrap().iter().all(|h| h == "kv-live-tag"));

    let results_json = serde_json::to_string(&results).unwrap();
    assert!(
        !results_json.contains("tok-super-secret-xyz"),
        "secret leaked in StepResults!"
    );
    assert!(
        !results_json.contains("fake-entra-jwt-token"),
        "bearer token leaked in StepResults!"
    );

    // Also verify RunManager fails loudly (never silent Success) on SSRF-blocked azure-kv:// URI
    let bad_yaml = r#"
test: kv.ssrf_reject
config:
  env: dev
  virtual_users: 1
  iterations: 1
  mock_strategy: disabled
scenario:
  - name: bad_kv
    protocol: http
    endpoint: "http://127.0.0.1:9/never"
    method: GET
"#;
    prof_store_ssrf_check(bad_yaml).await;

    let _ = target_handle.stop(true).await;
    let _ = kv_handle.stop(true).await;
}

async fn prof_store_ssrf_check(yaml: &str) {
    let dir = tempdir().unwrap();
    let cfg = StorageConfig {
        data_dir: dir.path().to_path_buf(),
        ..Default::default()
    };
    let sql = Arc::new(SqlStore::new(&cfg).unwrap());
    let bad_cipher = Arc::new(Aes256GcmCipher::from_key_bytes([0x66u8; 32]));
    let bad_store = Arc::new(ProfileStore::with_cipher(Arc::clone(&sql), bad_cipher));
    bad_store
        .upsert_variable(
            Some("dev"),
            "ssrf_var",
            VariableProfile {
                value: VariableValue::String(
                    "azure-kv://https://169.254.169.254/secrets/token".to_string(),
                ),
                scope: "*".to_string(),
                secret: true,
                description: None,
            },
        )
        .unwrap();
    let bad_reg = Arc::new(ProfileRegistry::new(Some(bad_store), None));
    let plan: TestPlan = serde_yaml::from_str(yaml).unwrap();
    let exec = Compiler::compile(&plan).unwrap();
    let run_id = exec.run_id.clone();
    let mgr = RunManager::new(exec, Arc::clone(&sql)).with_profiles(bad_reg);
    let err = mgr.execute().await;
    // RunManager records startup failure loudly rather than returning StepStatus::Success
    assert!(
        err.is_ok(),
        "expected startup failure recorded cleanly in store"
    );
    let meta_json = sql.get_run_meta(&run_id).unwrap().unwrap();
    assert!(
        !meta_json.contains("\"Completed\""),
        "SSRF-blocked run must not complete: {meta_json}"
    );
    assert!(
        meta_json.contains("SSRF")
            || meta_json.contains("disallowed")
            || meta_json.contains("Failed"),
        "expected explicit SSRF failure in meta: {meta_json}"
    );
}
