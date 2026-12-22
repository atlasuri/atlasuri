use actix_web::{App, HttpResponse, HttpServer, middleware::from_fn, web};
use atlasuri::admin::auth::{ServerAuthConfig, server_auth_middleware};
use atlasuri::admin::metrics::{PrometheusMetrics, http_metrics_middleware};
use atlasuri::admin::server::{
    AppState, RunLimiter, SystemMetricSnapshot, SystemStatus, configure_admin_routes,
};
use atlasuri::engine::config::{LiveStatsInterval, StorageConfig};
use atlasuri::engine::feed_store::FeedStore;
use atlasuri::engine::state::RunState;
use atlasuri::engine::storage::SqlStore;
use atlasuri::mcp::server::McpBackend;
use atlasuri::metrics::{
    AiProviderSettingsView, AiProviderTestResult, LiveRunRegistry, RunComparisonReport,
};
use atlasuri::profiles::SledProfileStore;
use atlasuri::testcases::models::SuiteRunRecord;
use atlasuri::testcases::store::SledTestCaseStore;
use serde_json::{Value, json};
use std::collections::{HashMap, VecDeque};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use tempfile::{TempDir, tempdir};
use tokio::sync::RwLock;
use tokio::time::{Duration, sleep};

fn build_test_state(
    auth: ServerAuthConfig,
) -> (web::Data<AppState>, Arc<SqlStore>, StorageConfig, TempDir) {
    let dir = tempdir().unwrap();
    let cfg = StorageConfig {
        data_dir: dir.path().to_path_buf(),
        ..Default::default()
    };
    let store = Arc::new(SqlStore::new(&cfg).unwrap());
    let feed_store = Arc::new(FeedStore::from_env(store.data_dir()).unwrap());
    let profiles = Arc::new(SledProfileStore::new(Arc::clone(&store)).unwrap());
    let testcases = Arc::new(SledTestCaseStore::new(Arc::clone(&store)));
    let state = web::Data::new(AppState {
        status: Arc::new(RwLock::new(SystemStatus {
            atlasuri_core: "Active".to_string(),
            storage_backend: "sqlite".to_string(),
            storage_status: "Healthy".to_string(),
            cluster_mode: "standalone".to_string(),
            managers_online: 1,
            workers_online: 1,
            sled_store: "Green".to_string(),
            postgres_store: "Disabled (SQLite-only)".to_string(),
            mcp_server: "Green (:8090)".to_string(),
            uptime_seconds: 10,
            version: env!("CARGO_PKG_VERSION").to_string(),
            live_stats_interval: "1m".to_string(),
        })),
        metrics_history: Arc::new(RwLock::new(VecDeque::<SystemMetricSnapshot>::new())),
        store: Arc::clone(&store),
        feed_store,
        profiles,
        testcases,
        limiter: Arc::new(RunLimiter::new(20, 500)),
        auth: Arc::new(auth),
        prometheus: Arc::new(PrometheusMetrics::new()),
        retention_ttl: cfg.retention_ttl,
        retention_max_runs: cfg.retention_max_runs,
        distributed_dispatch: false,
        run_runtime: atlasuri::engine::manager::multi_thread_runtime_handle(),
        live_stats_interval: LiveStatsInterval::OneMinute,
        live_registry: Arc::new(LiveRunRegistry::new()),
    });
    (state, store, cfg, dir)
}

async fn start_admin_server(state: web::Data<AppState>) -> (String, actix_web::dev::ServerHandle) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = HttpServer::new(move || {
        App::new()
            .app_data(state.clone())
            .wrap(from_fn(http_metrics_middleware))
            .wrap(from_fn(server_auth_middleware))
            .configure(configure_admin_routes)
    })
    .workers(2)
    .listen(listener)
    .unwrap()
    .run();
    let handle = server.handle();
    tokio::spawn(async move {
        let _ = server.await;
    });
    (format!("http://127.0.0.1:{port}"), handle)
}

async fn start_sut_server() -> (String, actix_web::dev::ServerHandle) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = HttpServer::new(move || {
        App::new()
            .route(
                "/fast",
                web::get().to(|| async {
                    sleep(Duration::from_millis(5)).await;
                    HttpResponse::Ok().json(json!({ "approved": true }))
                }),
            )
            .route(
                "/slow_fail",
                web::get().to(|| async {
                    sleep(Duration::from_millis(65)).await;
                    HttpResponse::InternalServerError().json(json!({ "approved": false }))
                }),
            )
    })
    .workers(2)
    .listen(listener)
    .unwrap()
    .run();
    let handle = server.handle();
    tokio::spawn(async move {
        let _ = server.await;
    });
    (format!("http://127.0.0.1:{port}"), handle)
}

async fn start_mock_local_llm(
    captured_bodies: Arc<Mutex<Vec<Value>>>,
) -> (String, actix_web::dev::ServerHandle) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = HttpServer::new(move || {
        let cap = Arc::clone(&captured_bodies);
        App::new().route(
            "/v1/chat/completions",
            web::post().to(move |body: web::Json<Value>| {
                let cap = Arc::clone(&cap);
                async move {
                    cap.lock().unwrap().push(body.into_inner());
                    HttpResponse::Ok().json(json!({
                        "id": "chatcmpl-local-1",
                        "choices": [{
                            "message": {
                                "role": "assistant",
                                "content": "Local LLM analysis: p95 latency regressed alongside 500 error spike."
                            }
                        }]
                    }))
                }
            }),
        )
    })
    .workers(1)
    .listen(listener)
    .unwrap()
    .run();
    let handle = server.handle();
    tokio::spawn(async move {
        let _ = server.await;
    });
    (
        format!("http://127.0.0.1:{port}/v1/chat/completions"),
        handle,
    )
}

async fn wait_for_run_terminal(store: &SqlStore, run_id: &str) -> RunState {
    for _ in 0..300 {
        if let Ok(Some(raw)) = store.get_run_state(run_id)
            && let Ok(st) = serde_json::from_str::<RunState>(&raw)
            && matches!(
                st,
                RunState::Completed | RunState::Failed(_) | RunState::Cancelled
            )
        {
            return st;
        }
        sleep(Duration::from_millis(30)).await;
    }
    panic!("timed out waiting for terminal RunState on {run_id}");
}

async fn wait_for_suite_terminal(
    client: &reqwest::Client,
    base_url: &str,
    suite_run_id: &str,
) -> SuiteRunRecord {
    for _ in 0..300 {
        let rec: SuiteRunRecord = client
            .get(format!("{base_url}/api/v1/suite-runs/{suite_run_id}"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if rec.completed_at.is_some() {
            return rec;
        }
        sleep(Duration::from_millis(40)).await;
    }
    panic!("timed out waiting for suite run {suite_run_id}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_backlog_32_compare_runs_testcases_suites_ai_config_fallback_and_mcp() {
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let (sut_url, sut_handle) = start_sut_server().await;

    // 1. Auth enforcement check
    let (auth_state, _s0, _c0, _d0) = build_test_state(
        ServerAuthConfig::from_env_and_cli(Some("cmp-secret".to_string()), None, None).unwrap(),
    );
    let (auth_base, auth_handle) = start_admin_server(auth_state).await;
    assert_eq!(
        client
            .post(format!("{auth_base}/api/v1/tests/compare"))
            .json(&json!({ "kind": "run", "left_id": "a", "right_id": "b" }))
            .send()
            .await
            .unwrap()
            .status()
            .as_u16(),
        401
    );
    assert_eq!(
        client
            .get(format!("{auth_base}/api/v1/admin/settings/ai-provider"))
            .send()
            .await
            .unwrap()
            .status()
            .as_u16(),
        401
    );
    auth_handle.stop(true).await;

    // 2. Open server for full end-to-end tests
    let (state, store, cfg, _dir) = build_test_state(ServerAuthConfig::disabled());
    let (base_url, admin_handle) = start_admin_server(state.clone()).await;

    // Execute Baseline Run vs Regression Run over real wire HTTP
    let baseline_yaml = format!(
        r#"
test: shop.checkout
config:
  virtual_users: 2
  iterations: 2
  mock_strategy: disabled
  timeout: 15s
  step_timeout: 5s
scenario:
  - name: pay
    protocol: http
    method: GET
    endpoint: "{sut_url}/fast"
    headers:
      Authorization: "Bearer super-secret-hdr"
      X-Variant: "v1"
    validate:
      - "response.status == 200"
    track_metric:
      name: approval_rate
      value: "response.status == 200"
validation:
  business_rules:
    - name: min_approval
      actual: "${{$metrics.approval_rate}}"
      operator: ">="
      threshold: 0.9
"#
    );
    let regression_yaml = format!(
        r#"
test: shop.checkout
config:
  virtual_users: 4
  iterations: 2
  mock_strategy: disabled
  timeout: 15s
  step_timeout: 5s
scenario:
  - name: pay
    protocol: http
    method: GET
    endpoint: "{sut_url}/slow_fail"
    headers:
      Authorization: "Bearer super-secret-hdr"
      X-Variant: "v2"
    validate:
      - "response.status == 200"
    track_metric:
      name: approval_rate
      value: "response.status == 200"
validation:
  business_rules:
    - name: min_approval
      actual: "${{$metrics.approval_rate}}"
      operator: ">="
      threshold: 0.9
"#
    );

    let r1_id = client
        .post(format!("{base_url}/api/v1/tests/run"))
        .json(&json!({ "yaml_content": baseline_yaml }))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap()["run_id"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(
        wait_for_run_terminal(&store, &r1_id).await,
        RunState::Completed
    );

    let r2_id = client
        .post(format!("{base_url}/api/v1/tests/run"))
        .json(&json!({ "yaml_content": regression_yaml }))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap()["run_id"]
        .as_str()
        .unwrap()
        .to_string();
    let _ = wait_for_run_terminal(&store, &r2_id).await;

    // POST & GET run comparison (deterministic only initially)
    let cmp_resp = client
        .post(format!("{base_url}/api/v1/tests/compare"))
        .json(&json!({ "kind": "run", "left_id": r1_id, "right_id": r2_id }))
        .send()
        .await
        .unwrap();
    assert_eq!(cmp_resp.status().as_u16(), 200);
    let report: RunComparisonReport = cmp_resp.json().await.unwrap();
    assert_eq!(report.overall_verdict, "regressed");
    assert_eq!(report.ai_summary.status, "deterministic_only");
    assert!(!report.inferences.is_empty());
    assert!(
        report
            .config_diffs
            .iter()
            .any(|d| d.field == "config.virtual_users")
    );
    let diffs_json = serde_json::to_string(&report.config_diffs).unwrap();
    assert!(
        !diffs_json.contains("super-secret-hdr"),
        "config_diffs must redact secret headers: {diffs_json}"
    );
    assert_eq!(report.business_rules.len(), 1);
    assert_eq!(report.business_rules[0].left_passed, Some(true));
    assert_eq!(report.business_rules[0].right_passed, Some(false));

    // GET Markdown export
    let md_resp = client
        .get(format!(
            "{base_url}/api/v1/tests/compare?kind=run&a={r1_id}&b={r2_id}&format=markdown"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(md_resp.status().as_u16(), 200);
    let md_text = md_resp.text().await.unwrap();
    assert!(md_text.contains("# Atlasuri Comparison Report"));
    assert!(md_text.contains("min_approval") || md_text.contains("Latency"));

    // Error paths: invalid kind (400), missing ID (404)
    assert_eq!(
        client
            .post(format!("{base_url}/api/v1/tests/compare"))
            .json(&json!({ "kind": "unknown_kind", "left_id": r1_id, "right_id": r2_id }))
            .send()
            .await
            .unwrap()
            .status()
            .as_u16(),
        400
    );
    assert_eq!(
        client
            .post(format!("{base_url}/api/v1/tests/compare"))
            .json(&json!({ "kind": "run", "left_id": "missing-run", "right_id": r2_id }))
            .send()
            .await
            .unwrap()
            .status()
            .as_u16(),
        404
    );

    // 3. Test-Case-vs-Test-Case comparison (v1 vs v2) + zero-runs v3 -> 404
    let tc_v1: Value = client
        .post(format!("{base_url}/api/v1/testcases"))
        .json(&json!({ "yaml_content": baseline_yaml, "name": "Checkout Case" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let tc_id = tc_v1["id"].as_str().unwrap().to_string();

    let tc_run_1: Value = client
        .post(format!("{base_url}/api/v1/testcases/{tc_id}/run"))
        .json(&json!({ "version": 1 }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        wait_for_run_terminal(&store, tc_run_1["run_id"].as_str().unwrap()).await,
        RunState::Completed
    );

    // Update to v2 (slower + 500) and run v2
    assert_eq!(
        client
            .put(format!("{base_url}/api/v1/testcases/{tc_id}"))
            .json(&json!({ "yaml_content": regression_yaml }))
            .send()
            .await
            .unwrap()
            .status()
            .as_u16(),
        200
    );
    let tc_run_2: Value = client
        .post(format!("{base_url}/api/v1/testcases/{tc_id}/run"))
        .json(&json!({ "version": 2 }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let _ = wait_for_run_terminal(&store, tc_run_2["run_id"].as_str().unwrap()).await;

    // Compare tc_id@1 vs tc_id@2
    let tc_cmp_resp = client
        .post(format!("{base_url}/api/v1/tests/compare"))
        .json(&json!({
            "kind": "test_case",
            "left_id": format!("{tc_id}@1"),
            "right_id": format!("{tc_id}@2")
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(tc_cmp_resp.status().as_u16(), 200);
    let tc_cmp: RunComparisonReport = tc_cmp_resp.json().await.unwrap();
    assert_eq!(tc_cmp.left.test_case_version, Some(1));
    assert_eq!(tc_cmp.right.test_case_version, Some(2));
    assert_eq!(tc_cmp.overall_verdict, "regressed");

    // Mismatched left_run_id -> 400
    assert_eq!(
        client
            .post(format!("{base_url}/api/v1/tests/compare"))
            .json(&json!({
                "kind": "test_case",
                "left_id": tc_id,
                "right_id": tc_id,
                "left_run_id": r1_id
            }))
            .send()
            .await
            .unwrap()
            .status()
            .as_u16(),
        400
    );

    // Update to v3 without running it -> comparing v3 returns 404 loudly
    assert_eq!(
        client
            .put(format!("{base_url}/api/v1/testcases/{tc_id}"))
            .json(&json!({ "yaml_content": baseline_yaml }))
            .send()
            .await
            .unwrap()
            .status()
            .as_u16(),
        200
    );
    assert_eq!(
        client
            .post(format!("{base_url}/api/v1/tests/compare"))
            .json(&json!({
                "kind": "test_case",
                "left_id": tc_id,
                "right_id": tc_id,
                "left_version": 1,
                "right_version": 3
            }))
            .send()
            .await
            .unwrap()
            .status()
            .as_u16(),
        404
    );

    // 4. Suite-vs-Suite comparison (aggregate + per-member diffs)
    let tc_extra: Value = client
        .post(format!("{base_url}/api/v1/testcases"))
        .json(&json!({ "yaml_content": baseline_yaml.replace("shop.checkout", "shop.cart"), "name": "Cart Case" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let tc_extra_id = tc_extra["id"].as_str().unwrap().to_string();

    let suite_a: Value = client
        .post(format!("{base_url}/api/v1/suites"))
        .json(&json!({ "name": "Smoke Suite", "test_case_ids": [tc_id] }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let suite_id = suite_a["id"].as_str().unwrap().to_string();

    let sr_a: SuiteRunRecord = client
        .post(format!("{base_url}/api/v1/suites/{suite_id}/run"))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let _ = wait_for_suite_terminal(&client, &base_url, &sr_a.suite_run_id).await;

    // Update tc_id to failing YAML and add tc_extra to suite, then run Suite Run B
    let _ = client
        .put(format!("{base_url}/api/v1/testcases/{tc_id}"))
        .json(&json!({ "yaml_content": regression_yaml }))
        .send()
        .await
        .unwrap();
    let _ = client
        .put(format!("{base_url}/api/v1/suites/{suite_id}"))
        .json(&json!({ "test_case_ids": [tc_id, tc_extra_id] }))
        .send()
        .await
        .unwrap();

    let sr_b: SuiteRunRecord = client
        .post(format!("{base_url}/api/v1/suites/{suite_id}/run"))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let _ = wait_for_suite_terminal(&client, &base_url, &sr_b.suite_run_id).await;

    let suite_cmp: RunComparisonReport = client
        .post(format!("{base_url}/api/v1/tests/compare"))
        .json(&json!({
            "kind": "suite",
            "left_id": sr_a.suite_run_id,
            "right_id": sr_b.suite_run_id
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(suite_cmp.kind, atlasuri::metrics::ComparisonKind::Suite);
    assert_eq!(suite_cmp.suite_members.len(), 2);
    assert!(suite_cmp.suite_members.iter().any(|m| m.status == "added"));
    assert!(
        suite_cmp
            .suite_members
            .iter()
            .any(|m| m.status == "regressed")
    );

    // 5. External AI encryption at rest + Local LLM live call + Offline graceful fallback
    let put_ext = client
        .put(format!("{base_url}/api/v1/admin/settings/ai-provider"))
        .json(&json!({
            "mode": "external",
            "endpoint": "https://api.openai.com/v1/chat/completions",
            "model": "gpt-4o-mini",
            "api_key": "sk-super-secret-123"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(put_ext.status().as_u16(), 200);
    let ext_view: AiProviderSettingsView = put_ext.json().await.unwrap();
    assert!(ext_view.has_api_key);
    assert_eq!(ext_view.api_key_masked.as_deref(), Some("[REDACTED]"));

    let raw_row = store
        .get_server_setting_async("ai_provider")
        .await
        .unwrap()
        .unwrap()
        .0;
    assert!(raw_row.contains("enc:v1:"), "raw row={raw_row}");
    assert!(!raw_row.contains("sk-super-secret-123"));

    // Configure local LLM against mock server
    let captured_llm = Arc::new(Mutex::new(Vec::new()));
    let (local_llm_url, local_llm_handle) = start_mock_local_llm(Arc::clone(&captured_llm)).await;

    let put_local = client
        .put(format!("{base_url}/api/v1/admin/settings/ai-provider"))
        .json(&json!({
            "mode": "local",
            "endpoint": local_llm_url,
            "model": "llama3.2:3b",
            "clear_api_key": true,
            "timeout_ms": 5000
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(put_local.status().as_u16(), 200);

    let test_res: AiProviderTestResult = client
        .post(format!("{base_url}/api/v1/admin/settings/ai-provider/test"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(test_res.ok, "test_res={test_res:?}");

    let ai_report: RunComparisonReport = client
        .post(format!("{base_url}/api/v1/tests/compare"))
        .json(&json!({
            "kind": "run",
            "left_id": r1_id,
            "right_id": r2_id,
            "include_ai_summary": true
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ai_report.ai_summary.status, "generated");
    assert_eq!(ai_report.ai_summary.provider_mode, "local");
    assert!(
        ai_report
            .ai_summary
            .narrative
            .contains("Local LLM analysis")
    );
    let captured_str = serde_json::to_string(&*captured_llm.lock().unwrap()).unwrap();
    assert!(!captured_str.contains("super-secret-hdr"));
    assert!(!captured_str.contains("sk-super-secret-123"));

    // Stop local LLM -> fallback must still return 200 OK with deterministic narrative
    local_llm_handle.stop(true).await;

    let fallback_report: RunComparisonReport = client
        .post(format!("{base_url}/api/v1/tests/compare"))
        .json(&json!({
            "kind": "run",
            "left_id": r1_id,
            "right_id": r2_id,
            "include_ai_summary": true
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(fallback_report.ai_summary.status, "fallback");
    assert!(fallback_report.ai_summary.fallback_reason.is_some());
    assert!(!fallback_report.inferences.is_empty());

    // 6. MCP compare_results (Embedded + Remote)
    let mcp_emb = McpBackend::Embedded {
        store: Arc::clone(&store),
        profiles: Arc::clone(&state.profiles),
        testcases: Arc::clone(&state.testcases),
        limiter: Arc::clone(&state.limiter),
        prometheus: Some(Arc::clone(&state.prometheus)),
    };
    let mut mcp_args = HashMap::new();
    mcp_args.insert("kind".to_string(), json!("run"));
    mcp_args.insert("left_id".to_string(), json!(r1_id));
    mcp_args.insert("right_id".to_string(), json!(r2_id));
    mcp_args.insert("include_ai_summary".to_string(), json!(false));
    let emb_res: RunComparisonReport =
        serde_json::from_str(&mcp_emb.handle_tool("compare_results", &mcp_args).await).unwrap();
    assert_eq!(emb_res.overall_verdict, "regressed");

    let mcp_remote = McpBackend::Remote {
        server_url: base_url.clone(),
        client: client.clone(),
    };
    let rem_res: RunComparisonReport =
        serde_json::from_str(&mcp_remote.handle_tool("compare_results", &mcp_args).await).unwrap();
    assert_eq!(rem_res.overall_verdict, "regressed");

    let _ = cfg;
    admin_handle.stop(true).await;
    sut_handle.stop(true).await;
}
