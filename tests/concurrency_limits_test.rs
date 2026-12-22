use actix_web::{App, HttpResponse, HttpServer, middleware::from_fn, web};
use atlasuri::admin::auth::{ServerAuthConfig, server_auth_middleware};
use atlasuri::admin::metrics::{PrometheusMetrics, http_metrics_middleware};
use atlasuri::admin::server::{
    AppState, ConcurrencySettingsSnapshot, RunLimiter, SystemMetricSnapshot, SystemStatus,
    configure_admin_routes, init_limiter_from_store, sync_concurrency_limits_from_store,
};
use atlasuri::engine::config::{LiveStatsInterval, StorageConfig};
use atlasuri::engine::feed_store::FeedStore;
use atlasuri::engine::state::RunState;
use atlasuri::engine::storage::SqlStore;
use atlasuri::mcp::server::McpBackend;
use atlasuri::metrics::LiveRunRegistry;
use atlasuri::profiles::SledProfileStore;
use atlasuri::testcases::store::SledTestCaseStore;
use chrono::{Duration as ChronoDuration, Utc};
use serde_json::{Value, json};
use std::collections::{HashMap, VecDeque};
use std::net::TcpListener;
use std::sync::Arc;
use tempfile::{TempDir, tempdir};
use tokio::sync::RwLock;
use tokio::time::{Duration, sleep};

fn build_state(
    auth: ServerAuthConfig,
    limiter: Option<Arc<RunLimiter>>,
) -> (web::Data<AppState>, Arc<SqlStore>, TempDir) {
    let dir = tempdir().unwrap();
    let cfg = StorageConfig {
        data_dir: dir.path().to_path_buf(),
        ..Default::default()
    };
    let store = Arc::new(SqlStore::new(&cfg).unwrap());
    let feed_store = Arc::new(FeedStore::from_env(store.data_dir()).unwrap());
    let profiles = Arc::new(SledProfileStore::new(Arc::clone(&store)).unwrap());
    let testcases = Arc::new(SledTestCaseStore::new(Arc::clone(&store)));
    let limiter = limiter.unwrap_or_else(|| Arc::new(RunLimiter::new(10, 500)));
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
        auth: Arc::new(auth),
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

async fn start_wire_sut(delay_ms: u64) -> (String, actix_web::dev::ServerHandle) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = HttpServer::new(move || {
        App::new().route(
            "/api/work",
            web::get().to(move || async move {
                if delay_ms > 0 {
                    sleep(Duration::from_millis(delay_ms)).await;
                }
                HttpResponse::Ok().json(json!({ "ok": true }))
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

async fn wait_for_run_active(store: &SqlStore, run_id: &str) {
    for _ in 0..100 {
        if let Ok(Some(raw)) = store.get_run_state(run_id)
            && raw.contains("Running")
        {
            return;
        }
        sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for {run_id} to start running");
}

async fn wait_for_run_terminal(store: &SqlStore, run_id: &str) -> RunState {
    for _ in 0..400 {
        if let Ok(Some(raw)) = store.get_run_state(run_id)
            && let Ok(st) = serde_json::from_str::<RunState>(&raw)
            && matches!(
                st,
                RunState::Completed | RunState::Failed(_) | RunState::Cancelled
            )
        {
            return st;
        }
        sleep(Duration::from_millis(50)).await;
    }
    panic!("timed out waiting for terminal state on {run_id}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_backlog_31_runtime_concurrency_api_auth_lowering_and_metrics() {
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let (sut_url, sut_handle) = start_wire_sut(40).await;

    // 1. Auth enforcement when Bearer auth is enabled
    let (auth_state, _auth_store, _auth_dir) = build_state(
        ServerAuthConfig::from_env_and_cli(Some("admin-secret".to_string()), None, None).unwrap(),
        None,
    );
    let (auth_base, auth_srv) = start_admin_server(auth_state).await;
    assert_eq!(
        client
            .get(format!("{auth_base}/api/v1/admin/settings/concurrency"))
            .send()
            .await
            .unwrap()
            .status()
            .as_u16(),
        401
    );
    assert_eq!(
        client
            .put(format!("{auth_base}/api/v1/admin/settings/concurrency"))
            .json(&json!({ "max_active_vus": 100 }))
            .send()
            .await
            .unwrap()
            .status()
            .as_u16(),
        401
    );
    let authed_get = client
        .get(format!("{auth_base}/api/v1/admin/settings/concurrency"))
        .bearer_auth("admin-secret")
        .send()
        .await
        .unwrap();
    assert_eq!(authed_get.status().as_u16(), 200);
    auth_srv.stop(true).await;

    // 2. Open server for full REST, validation, live lowering, admission, and Prometheus flow
    let (state, store, _dir) = build_state(ServerAuthConfig::disabled(), None);
    let (base_url, srv_handle) = start_admin_server(state.clone()).await;

    let initial: ConcurrencySettingsSnapshot = client
        .get(format!("{base_url}/api/v1/admin/settings/concurrency"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(initial.max_concurrent_runs, 10);
    assert_eq!(initial.max_active_vus, 500);
    assert_eq!(initial.active_runs, 0);
    assert_eq!(initial.active_vus, 0);
    assert!(!initial.over_limit);

    // Invalid payloads fail loudly with 400 without mutating limits
    for bad in [
        json!({}),
        json!({ "max_concurrent_runs": 0 }),
        json!({ "max_active_vus": 0 }),
        json!({ "max_concurrent_runs": 10_001 }),
        json!({ "max_active_vus": 100_001 }),
        json!({ "max_active_vus": -5 }),
    ] {
        let resp = client
            .put(format!("{base_url}/api/v1/admin/settings/concurrency"))
            .json(&bad)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status().as_u16(), 400, "expected 400 for {bad}");
    }
    assert_eq!(state.limiter.max_concurrent_runs(), 10);
    assert_eq!(state.limiter.max_active_vus(), 500);

    // Partial update modifies only the requested field
    let partial: ConcurrencySettingsSnapshot = client
        .put(format!("{base_url}/api/v1/admin/settings/concurrency"))
        .json(&json!({ "max_active_vus": 250 }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(partial.max_concurrent_runs, 10);
    assert_eq!(partial.max_active_vus, 250);
    assert_eq!(partial.source, "runtime");

    // 3. Submit a 2-VU real wire HTTP duration run, then lower limits below active usage
    let yaml_2vu = format!(
        r#"
test: runtime_limits_wire
config:
  virtual_users: 2
  duration: 2s
  timeout: 15s
  step_timeout: 5s
  mock_strategy: disabled
scenario:
  - name: work
    protocol: http
    method: GET
    endpoint: "{sut_url}/api/work"
    validate:
      - "response.status == 200"
"#
    );
    let sub1 = client
        .post(format!("{base_url}/api/v1/tests/run"))
        .json(&json!({ "yaml_content": yaml_2vu }))
        .send()
        .await
        .unwrap();
    assert_eq!(sub1.status().as_u16(), 202);
    let run1_id = sub1.json::<Value>().await.unwrap()["run_id"]
        .as_str()
        .unwrap()
        .to_string();

    wait_for_run_active(&store, &run1_id).await;

    // Lower max_active_vus to 1 and max_concurrent_runs to 1 while 2 VUs are active
    let lowered: ConcurrencySettingsSnapshot = client
        .put(format!("{base_url}/api/v1/admin/settings/concurrency"))
        .json(&json!({ "max_concurrent_runs": 1, "max_active_vus": 1 }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(lowered.over_limit, "lowered={lowered:?}");
    assert_eq!(lowered.active_vus, 2);
    assert_eq!(lowered.active_runs, 1);

    // Next submission is blocked immediately with 429 citing new lowered limits
    let blocked = client
        .post(format!("{base_url}/api/v1/tests/run"))
        .json(&json!({ "yaml_content": yaml_2vu }))
        .send()
        .await
        .unwrap();
    assert_eq!(blocked.status().as_u16(), 429);
    let blocked_json: Value = blocked.json().await.unwrap();
    assert_eq!(blocked_json["max_concurrent_runs"], 1);
    assert_eq!(blocked_json["max_active_vus"], 1);

    // Already-running 2-VU test finishes normally without being killed
    let term1 = wait_for_run_terminal(&store, &run1_id).await;
    assert_eq!(term1, RunState::Completed);

    // Raise limits and check Prometheus gauges reflect new values immediately
    let raised: ConcurrencySettingsSnapshot = client
        .put(format!("{base_url}/api/v1/admin/settings/concurrency"))
        .json(&json!({ "max_concurrent_runs": 12, "max_active_vus": 600 }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(raised.max_concurrent_runs, 12);
    assert_eq!(raised.max_active_vus, 600);

    let prom_text = client
        .get(format!("{base_url}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(prom_text.contains("atlasuri_max_concurrent_runs 12"));
    assert!(prom_text.contains("atlasuri_max_active_vus 600"));

    // Subsequent run submission succeeds under the raised limit
    let sub2 = client
        .post(format!("{base_url}/api/v1/tests/run"))
        .json(&json!({
            "yaml_content": yaml_2vu.replace("duration: 2s", "duration: 300ms")
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(sub2.status().as_u16(), 202);
    let run2_id = sub2.json::<Value>().await.unwrap()["run_id"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(
        wait_for_run_terminal(&store, &run2_id).await,
        RunState::Completed
    );

    srv_handle.stop(true).await;
    sut_handle.stop(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_backlog_31_persistence_precedence_multi_manager_sync_fail_closed_and_mcp() {
    let dir = tempdir().unwrap();
    let db_cfg = StorageConfig {
        data_dir: dir.path().to_path_buf(),
        ..Default::default()
    };
    let store = Arc::new(SqlStore::new(&db_cfg).unwrap());

    // Persist limits simulating an earlier Manager PUT
    let t1 = Utc::now() - ChronoDuration::seconds(30);
    store
        .set_concurrency_limits_async(8, 320, t1)
        .await
        .unwrap();

    // 1. Restart with NO CLI/env overrides restores persisted limits
    let restored = init_limiter_from_store(&store, &db_cfg).await;
    assert_eq!(restored.max_concurrent_runs(), 8);
    assert_eq!(restored.max_active_vus(), 320);
    assert_eq!(restored.metadata().1, "persisted");

    // 2. Restart WITH explicit CLI/env override keeps override over older persisted value
    let mut override_cfg = db_cfg.clone();
    override_cfg.max_active_vus = 900;
    override_cfg.max_active_vus_override = true;
    let mgr_b = init_limiter_from_store(&store, &override_cfg).await;
    assert_eq!(mgr_b.max_concurrent_runs(), 8);
    assert_eq!(mgr_b.max_active_vus(), 900);
    assert_eq!(mgr_b.metadata().1, "cli_or_env");

    // Older persisted write does not overwrite startup override
    assert!(
        !sync_concurrency_limits_from_store(&store, &mgr_b)
            .await
            .unwrap()
    );
    assert_eq!(mgr_b.max_active_vus(), 900);

    // Newer runtime write from another Manager DOES propagate to mgr_b
    let t2 = Utc::now() + ChronoDuration::seconds(5);
    store
        .set_concurrency_limits_async(15, 750, t2)
        .await
        .unwrap();
    assert!(
        sync_concurrency_limits_from_store(&store, &mgr_b)
            .await
            .unwrap()
    );
    assert_eq!(mgr_b.max_concurrent_runs(), 15);
    assert_eq!(mgr_b.max_active_vus(), 750);

    // 3. MCP Embedded get_concurrency_limits & update_concurrency_limits
    let feed_store = Arc::new(FeedStore::from_env(store.data_dir()).unwrap());
    let profiles = Arc::new(SledProfileStore::new(Arc::clone(&store)).unwrap());
    let testcases = Arc::new(SledTestCaseStore::new(Arc::clone(&store)));
    let prom = Arc::new(PrometheusMetrics::new());

    let mcp_emb = McpBackend::Embedded {
        store: Arc::clone(&store),
        profiles: Arc::clone(&profiles),
        testcases: Arc::clone(&testcases),
        limiter: Arc::clone(&mgr_b),
        prometheus: Some(Arc::clone(&prom)),
    };
    let emb_get: Value = serde_json::from_str(
        &mcp_emb
            .handle_tool("get_concurrency_limits", &HashMap::new())
            .await,
    )
    .unwrap();
    assert_eq!(emb_get["max_concurrent_runs"], 15);
    assert_eq!(emb_get["max_active_vus"], 750);

    let mut bad_args = HashMap::new();
    bad_args.insert("max_active_vus".to_string(), json!(0));
    let emb_bad: Value = serde_json::from_str(
        &mcp_emb
            .handle_tool("update_concurrency_limits", &bad_args)
            .await,
    )
    .unwrap();
    assert!(
        emb_bad["error"]
            .as_str()
            .unwrap()
            .contains("invalid max_active_vus")
    );

    let mut good_args = HashMap::new();
    good_args.insert("max_concurrent_runs".to_string(), json!(22));
    good_args.insert("max_active_vus".to_string(), json!(880));
    let emb_ok: Value = serde_json::from_str(
        &mcp_emb
            .handle_tool("update_concurrency_limits", &good_args)
            .await,
    )
    .unwrap();
    assert_eq!(emb_ok["max_concurrent_runs"], 22);
    assert_eq!(emb_ok["max_active_vus"], 880);

    // 4. MCP Remote against live Admin server + fail-closed 503 when server_settings table drops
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
        limiter: Arc::clone(&mgr_b),
        auth: Arc::new(ServerAuthConfig::disabled()),
        prometheus: prom,
        retention_ttl: db_cfg.retention_ttl,
        retention_max_runs: db_cfg.retention_max_runs,
        distributed_dispatch: false,
        run_runtime: atlasuri::engine::manager::multi_thread_runtime_handle(),
        live_stats_interval: LiveStatsInterval::OneMinute,
        live_registry: Arc::new(LiveRunRegistry::new()),
    });
    let (base_url, srv_handle) = start_admin_server(state.clone()).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let mcp_remote = McpBackend::Remote {
        server_url: base_url.clone(),
        client: client.clone(),
    };

    let mut rem_args = HashMap::new();
    rem_args.insert("max_active_vus".to_string(), json!(640));
    let rem_ok: Value = serde_json::from_str(
        &mcp_remote
            .handle_tool("update_concurrency_limits", &rem_args)
            .await,
    )
    .unwrap();
    assert_eq!(rem_ok["max_active_vus"], 640);
    assert_eq!(rem_ok["max_concurrent_runs"], 22);

    // Simulate storage write failure by dropping server_settings on the underlying SQLite file
    let sqlite_url = format!("sqlite://{}", db_cfg.sqlite_path().display());
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect(&sqlite_url)
        .await
        .unwrap();
    sqlx::query("DROP TABLE server_settings")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;

    // Fail-closed: PUT returns 503 and does NOT mutate in-memory limits
    let fail_resp = client
        .put(format!("{base_url}/api/v1/admin/settings/concurrency"))
        .json(&json!({ "max_concurrent_runs": 99, "max_active_vus": 999 }))
        .send()
        .await
        .unwrap();
    assert_eq!(fail_resp.status().as_u16(), 503);
    let fail_json: Value = fail_resp.json().await.unwrap();
    assert_eq!(fail_json["code"], "settings_store_unavailable");
    assert_eq!(state.limiter.max_concurrent_runs(), 22);
    assert_eq!(state.limiter.max_active_vus(), 640);

    // Graceful degradation on GET when DB table is missing
    let get_degraded = client
        .get(format!("{base_url}/api/v1/admin/settings/concurrency"))
        .send()
        .await
        .unwrap();
    assert_eq!(get_degraded.status().as_u16(), 200);

    srv_handle.stop(true).await;
}
