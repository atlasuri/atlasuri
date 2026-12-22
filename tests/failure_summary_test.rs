use actix_web::{App, HttpResponse, HttpServer, middleware::from_fn, web};
use atlasuri::admin::auth::{ServerAuthConfig, server_auth_middleware};
use atlasuri::admin::metrics::{PrometheusMetrics, http_metrics_middleware};
use atlasuri::admin::server::{
    AppState, RunLimiter, SystemMetricSnapshot, SystemStatus, configure_admin_routes,
};
use atlasuri::dsl::dsl_parser::TestPlan;
use atlasuri::engine::compiler::Compiler;
use atlasuri::engine::config::{LiveStatsInterval, StorageConfig};
use atlasuri::engine::feed_store::FeedStore;
use atlasuri::engine::manager::RunManager;
use atlasuri::engine::state::RunState;
use atlasuri::engine::storage::SqlStore;
use atlasuri::metrics::{
    LiveRunRegistry, MAX_RUN_FAILED_HEADLINE_LEN, MAX_SAMPLE_VU_IDS, RunSummary,
};
use atlasuri::profiles::SledProfileStore;
use atlasuri::testcases::store::SledTestCaseStore;
use serde_json::Value;
use std::collections::VecDeque;
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tempfile::{TempDir, tempdir};
use tokio::sync::RwLock;

fn make_store_and_state() -> (web::Data<AppState>, Arc<SqlStore>, TempDir) {
    let dir = tempdir().unwrap();
    let cfg = StorageConfig {
        data_dir: dir.path().to_path_buf(),
        ..Default::default()
    };
    let store = Arc::new(SqlStore::new(&cfg).unwrap());
    let feed_store = Arc::new(FeedStore::from_env(store.data_dir()).unwrap());
    let profiles = Arc::new(SledProfileStore::new(Arc::clone(&store)).unwrap());
    let testcases = Arc::new(SledTestCaseStore::new(Arc::clone(&store)));
    let limiter = Arc::new(RunLimiter::new(10, 500));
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
        limiter,
        auth: Arc::new(ServerAuthConfig::disabled()),
        prometheus: Arc::new(PrometheusMetrics::new()),
        retention_ttl: cfg.retention_ttl,
        retention_max_runs: cfg.retention_max_runs,
        distributed_dispatch: false,
        run_runtime: atlasuri::engine::manager::multi_thread_runtime_handle(),
        live_stats_interval: LiveStatsInterval::OneMinute,
        live_registry: Arc::new(LiveRunRegistry::new()),
    });
    (state, store, dir)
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

async fn start_mixed_outcome_wire_sut() -> (String, Arc<AtomicUsize>, actix_web::dev::ServerHandle)
{
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let counter = Arc::new(AtomicUsize::new(0));
    let counter_data = web::Data::new(Arc::clone(&counter));

    let server = HttpServer::new(move || {
        App::new().app_data(counter_data.clone()).route(
            "/api/charge",
            web::post().to(|ctr: web::Data<Arc<AtomicUsize>>| async move {
                let seq = ctr.fetch_add(1, Ordering::SeqCst);
                // First 20 requests pass; next 80 split across 4 distinct HTTP statuses with unique UUIDs/hex IDs.
                if seq < 20 {
                    HttpResponse::Ok().json(serde_json::json!({ "ok": true, "seq": seq }))
                } else if seq < 55 {
                    HttpResponse::ServiceUnavailable().body(format!(
                        "upstream overload req=550e8400-e29b-41d4-a716-44665544{:04x}",
                        seq
                    ))
                } else if seq < 75 {
                    HttpResponse::BadGateway().body(format!(
                        "bad gateway req=11111111-2222-3333-4444-55555555{:04x}",
                        seq
                    ))
                } else if seq < 90 {
                    HttpResponse::InternalServerError()
                        .body(format!("db pool exhausted trace=0xdeadbeef0000{:04x}", seq))
                } else {
                    HttpResponse::TooManyRequests().body(format!(
                        "rate limited req=99999999-aaaa-bbbb-cccc-dddddddd{:04x}",
                        seq
                    ))
                }
            }),
        )
    })
    .workers(4)
    .listen(listener)
    .unwrap()
    .run();
    let handle = server.handle();
    tokio::spawn(async move {
        let _ = server.await;
    });
    (format!("http://127.0.0.1:{port}"), counter, handle)
}

async fn run_yaml_with_manager(yaml: &str, store: Arc<SqlStore>) -> (String, RunState, RunSummary) {
    let test_plan = TestPlan::from_yaml_str(yaml).expect("valid test YAML");
    let exec_plan = Compiler::compile(&test_plan).expect("compile plan");
    let run_id = exec_plan.run_id.clone();
    store
        .store_run(&run_id, &serde_json::to_string(&exec_plan).unwrap())
        .unwrap();
    store.store_run_yaml(&run_id, yaml).unwrap();
    RunManager::new(exec_plan, Arc::clone(&store))
        .execute()
        .await
        .expect("execute run");
    let raw_state = store.get_run_state(&run_id).unwrap().unwrap();
    let state: RunState = serde_json::from_str(&raw_state).unwrap();
    let raw_summary = store.get_run_summary(&run_id).unwrap().unwrap();
    let summary: RunSummary = serde_json::from_str(&raw_summary).unwrap();
    (run_id, state, summary)
}

#[tokio::test]
async fn test_100_vu_mixed_pass_fail_deduplicated_groups_and_capped_headline() {
    let (sut_url, hits, sut_handle) = start_mixed_outcome_wire_sut().await;
    let (_state, store, _dir) = make_store_and_state();

    for trace_mode in ["off", "failures_only"] {
        hits.store(0, Ordering::SeqCst);
        let yaml = format!(
            r#"
test: failure_summary.100vu_{trace_mode}
config:
  virtual_users: 100
  timeout: 30s
  step_timeout: 5s
  mock_strategy: disabled
  trace_mode: {trace_mode}
  fail_on_http_error: true
  variables:
    api_secret: super-secret-failure-token-99
scenario:
  - name: charge_card
    protocol: http
    method: POST
    endpoint: {sut_url}/api/charge
    headers:
      Authorization: "Bearer ${{api_secret}}"
    body: '{{"secret": "${{api_secret}}"}}'
"#,
        );

        let (_run_id, run_state, summary) = run_yaml_with_manager(&yaml, Arc::clone(&store)).await;
        assert_eq!(hits.load(Ordering::SeqCst), 100);

        match &run_state {
            RunState::Failed(msg) => {
                assert!(!msg.contains('\n'), "headline must be single-line: {msg}");
                assert!(
                    msg.chars().count() <= MAX_RUN_FAILED_HEADLINE_LEN,
                    "headline exceeded cap: {} chars ({msg})",
                    msg.chars().count()
                );
                assert!(
                    msg.contains("80/100 VUs failed (20/100 steps passed)"),
                    "missing VU/step counts: {msg}"
                );
                assert!(
                    msg.contains("+1 more error group(s)"),
                    "expected top 3 + remaining suffix: {msg}"
                );
                assert!(!msg.contains("super-secret-failure-token-99"), "{msg}");
            }
            other => panic!("expected RunState::Failed, got {other:?}"),
        }

        assert_eq!(summary.total_steps, 100);
        assert_eq!(summary.passed_steps, 20);
        assert_eq!(summary.failed_steps, 80);
        if trace_mode == "off" {
            assert!(
                summary.failures.is_empty(),
                "trace_mode off must keep failures empty"
            );
        }
        assert_eq!(
            summary.failure_groups.len(),
            4,
            "expected 4 normalized groups even under trace_mode={trace_mode}, got {:?}",
            summary.failure_groups
        );
        let group_counts: Vec<usize> = summary.failure_groups.iter().map(|g| g.count).collect();
        assert_eq!(group_counts, vec![35, 20, 15, 10]);
        for group in &summary.failure_groups {
            assert_eq!(group.step_name.as_deref(), Some("charge_card"));
            assert_eq!(group.affected_vu_count, group.count);
            assert!(group.sample_vu_ids.len() <= MAX_SAMPLE_VU_IDS);
            assert!(group.sample_vu_ids.windows(2).all(|w| w[0] < w[1]));
            assert!(group.first_seen.is_some());
            assert!(group.last_seen.is_some());
            assert!(group.first_seen <= group.last_seen);
            assert!(
                group.signature.contains("503")
                    || group.signature.contains("502")
                    || group.signature.contains("500")
                    || group.signature.contains("429"),
                "expected preserved HTTP status code in signature: {}",
                group.signature
            );
        }
    }

    sut_handle.stop(false).await;
}

#[tokio::test]
async fn test_non_step_timeout_and_business_rule_failure_groups_without_double_count() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let slow_port = listener.local_addr().unwrap().port();
    let norm_seq = Arc::new(AtomicUsize::new(0));
    let norm_seq_data = web::Data::new(norm_seq);
    let slow_server = HttpServer::new(move || {
        App::new()
            .app_data(norm_seq_data.clone())
            .route(
                "/slow",
                web::get().to(|| async {
                    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                    HttpResponse::Ok().body("ok")
                }),
            )
            .route(
                "/norm_seed",
                web::post().to(
                    |ctr: web::Data<Arc<AtomicUsize>>, body: web::Bytes| async move {
                        let seq = ctr.fetch_add(1, Ordering::SeqCst);
                        let req_id = String::from_utf8_lossy(&body).trim().to_string();
                        HttpResponse::Ok().json(serde_json::json!({
                            "req_id": req_id,
                            "port": 41000 + seq,
                        }))
                    },
                ),
            )
    })
    .workers(2)
    .listen(listener)
    .unwrap()
    .run();
    let slow_handle = slow_server.handle();
    tokio::spawn(async move {
        let _ = slow_server.await;
    });

    let (_state, store, _dir) = make_store_and_state();

    // Case 1: VU hard timeout records into failure_groups and normalizes VU ID
    let timeout_yaml = format!(
        r#"
test: failure_summary.timeout
config:
  virtual_users: 4
  timeout: 120ms
  step_timeout: 2s
  mock_strategy: disabled
scenario:
  - name: wait_slow
    protocol: http
    method: GET
    endpoint: http://127.0.0.1:{slow_port}/slow
"#,
    );
    let (_tid, t_state, t_summary) = run_yaml_with_manager(&timeout_yaml, Arc::clone(&store)).await;
    match &t_state {
        RunState::Failed(msg) => {
            assert!(msg.contains("4/4 VUs failed"), "{msg}");
            assert!(msg.contains("timed out"), "{msg}");
        }
        other => panic!("expected timeout RunState::Failed, got {other:?}"),
    }
    assert_eq!(t_summary.failure_groups.len(), 1);
    assert_eq!(t_summary.failure_groups[0].count, 4);
    assert_eq!(t_summary.failure_groups[0].affected_vu_count, 4);

    // Case 2: Business rule violation + step failures stay exact (no double counting)
    let rule_yaml = format!(
        r#"
test: failure_summary.business_rule
config:
  virtual_users: 3
  timeout: 5s
  step_timeout: 2s
  mock_strategy: required
validation:
  business_rules:
    - name: strict_zero_errors
      actual: "summary.error_rate"
      operator: "=="
      threshold: 0.0
scenario:
  - name: fail_step
    protocol: http
    method: GET
    endpoint: http://127.0.0.1:{slow_port}/unused
    mock:
      response:
        status: 503
        body: '{{"err":"down"}}'
"#,
    );
    let (_rid, r_state, r_summary) = run_yaml_with_manager(&rule_yaml, Arc::clone(&store)).await;
    match &r_state {
        RunState::Failed(msg) => {
            assert!(msg.contains("3/3 VUs failed"), "{msg}");
            assert!(
                msg.contains("Business rule 'strict_zero_errors' failed"),
                "{msg}"
            );
        }
        other => panic!("expected rule RunState::Failed, got {other:?}"),
    }
    let step_group = r_summary
        .failure_groups
        .iter()
        .find(|g| g.step_name.as_deref() == Some("fail_step"))
        .expect("step failure group");
    assert_eq!(
        step_group.count, 3,
        "must not double count step + VU wrapper failure"
    );
    assert!(r_summary.failure_groups.iter().any(|g| {
        g.signature
            .contains("Business rule 'strict_zero_errors' failed")
    }));

    // Case 3: 10 VUs fail in script with unique per-VU UUIDs and ephemeral ports -> single normalized group
    let script_norm_yaml = format!(
        r#"
test: failure_summary.script_uuid_port_norm
config:
  virtual_users: 10
  timeout: 10s
  mock_strategy: disabled
  trace_mode: off
scenario:
  - name: seed_ids
    protocol: http
    method: POST
    endpoint: http://127.0.0.1:{slow_port}/norm_seed
    body: "${{$faker.uuid()}}"
    extract:
      req_id: "json.req_id"
      ephem_port: "json.port"
  - name: check_upstream
    protocol: script
    script: |
      throw "dial tcp 127.0.0.1:" + context.ephem_port + " req=" + context.req_id + " failed";
"#,
    );
    let (_sid, s_state, s_summary) =
        run_yaml_with_manager(&script_norm_yaml, Arc::clone(&store)).await;
    assert!(matches!(s_state, RunState::Failed(ref msg) if msg.contains("10/10 VUs failed")));
    assert_eq!(s_summary.failure_groups.len(), 1);
    let norm_group = &s_summary.failure_groups[0];
    assert_eq!(norm_group.step_name.as_deref(), Some("check_upstream"));
    assert_eq!(norm_group.count, 10);
    assert_eq!(norm_group.affected_vu_count, 10);
    assert!(
        norm_group.signature.contains("127.0.0.1:<port>"),
        "{}",
        norm_group.signature
    );
    assert!(
        norm_group.signature.contains("req=<uuid>"),
        "{}",
        norm_group.signature
    );

    slow_handle.stop(false).await;
}

#[tokio::test]
async fn test_rest_summary_endpoint_exposes_failure_groups_and_concise_state() {
    let (sut_url, _hits, sut_handle) = start_mixed_outcome_wire_sut().await;
    let (state, store, _dir) = make_store_and_state();
    let (admin_url, admin_handle) = start_admin_server(state).await;

    let yaml = format!(
        r#"
test: failure_summary.rest_api
config:
  virtual_users: 25
  timeout: 20s
  step_timeout: 5s
  mock_strategy: disabled
  trace_mode: off
scenario:
  - name: call_api
    protocol: http
    method: POST
    endpoint: {sut_url}/api/charge
"#,
    );

    let (run_id, _st, _sum) = run_yaml_with_manager(&yaml, Arc::clone(&store)).await;
    let client = reqwest::Client::new();

    let run_detail: Value = client
        .get(format!("{admin_url}/api/v1/tests/runs/{run_id}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let failed_str = run_detail["state"]["Failed"].as_str().unwrap();
    assert!(failed_str.contains("5/25 VUs failed"), "{failed_str}");
    assert!(failed_str.contains("(20/25 steps passed)"), "{failed_str}");

    let summary_json: Value = client
        .get(format!("{admin_url}/api/v1/tests/runs/{run_id}/summary"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let groups = summary_json["failure_groups"].as_array().unwrap();
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0]["count"], 5);
    assert_eq!(groups[0]["affected_vu_count"], 5);
    assert_eq!(groups[0]["step_name"], "call_api");

    admin_handle.stop(false).await;
    sut_handle.stop(false).await;
}
