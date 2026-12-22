use actix_web::{App, HttpResponse, HttpServer, middleware::from_fn, test as actix_test, web};
use atlasuri::admin::auth::{ServerAuthConfig, server_auth_middleware};
use atlasuri::admin::metrics::{PrometheusMetrics, http_metrics_middleware};
use atlasuri::admin::pprof::configure_pprof_routes;
use atlasuri::admin::server::{
    AppState, RunLimiter, SystemMetricSnapshot, SystemStatus, configure_admin_routes,
};
use atlasuri::cluster::coordinator::ClusterCoordinator;
use atlasuri::cluster::manager_grpc::{
    ManagerGrpcService, enqueue_distributed_run_with_feed_store, serve_manager_grpc,
};
use atlasuri::cluster::worker_agent::{WorkerAgent, WorkerAgentConfig};
use atlasuri::cluster::worker_debug::{WorkerMetricsState, start_worker_debug_server};
use atlasuri::dsl::dsl_parser::TestPlan;
use atlasuri::engine::compiler::Compiler;
use atlasuri::engine::config::{LiveStatsInterval, StorageConfig};
use atlasuri::engine::feed_store::FeedStore;
use atlasuri::engine::state::RunState;
use atlasuri::engine::storage::{ControlPlaneStore, SqlStore};
use atlasuri::mcp::server::McpBackend;
use atlasuri::metrics::{LiveRunRegistry, RunSummary};
use atlasuri::profiles::SledProfileStore;
use atlasuri::testcases::store::SledTestCaseStore;
use chrono::{Duration as ChronoDuration, Utc};
use futures_util::StreamExt;
use serde_json::{Value, json};
use std::collections::{HashMap, VecDeque};
use std::net::TcpListener;
use std::sync::Arc;
use tempfile::{TempDir, tempdir};
use tokio::sync::RwLock;
use tokio::time::{Duration, sleep};
use tokio_util::sync::CancellationToken;

fn build_app_state_with_auth(
    auth: ServerAuthConfig,
    live_interval: LiveStatsInterval,
) -> (
    web::Data<AppState>,
    Arc<SqlStore>,
    Arc<LiveRunRegistry>,
    TempDir,
) {
    let dir = tempdir().unwrap();
    let cfg = StorageConfig {
        data_dir: dir.path().to_path_buf(),
        ..Default::default()
    };
    let store = Arc::new(SqlStore::new(&cfg).unwrap());
    let feed_store = Arc::new(FeedStore::from_env(store.data_dir()).unwrap());
    let profiles = Arc::new(SledProfileStore::new(Arc::clone(&store)).unwrap());
    let testcases = Arc::new(SledTestCaseStore::new(Arc::clone(&store)));
    let live_registry = Arc::new(LiveRunRegistry::new());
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
            live_stats_interval: live_interval.as_str().to_string(),
        })),
        metrics_history: Arc::new(RwLock::new(VecDeque::<SystemMetricSnapshot>::new())),
        store: Arc::clone(&store),
        feed_store,
        profiles,
        testcases,
        limiter: Arc::new(RunLimiter::new(10, 500)),
        auth: Arc::new(auth),
        prometheus: Arc::new(PrometheusMetrics::new()),
        retention_ttl: config_default_ttl(),
        retention_max_runs: Some(100),
        distributed_dispatch: false,
        run_runtime: atlasuri::engine::manager::multi_thread_runtime_handle(),
        live_stats_interval: live_interval,
        live_registry: Arc::clone(&live_registry),
    });
    (state, store, live_registry, dir)
}

fn config_default_ttl() -> Option<Duration> {
    Some(Duration::from_secs(7 * 86_400))
}

async fn start_wire_http_target(delay_ms: u64) -> (String, actix_web::dev::ServerHandle) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = HttpServer::new(move || {
        actix_web::App::new().route(
            "/api/ping",
            web::get().to(move || async move {
                if delay_ms > 0 {
                    sleep(Duration::from_millis(delay_ms)).await;
                }
                HttpResponse::Ok().json(json!({ "ok": true, "status": "healthy" }))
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

async fn start_real_admin_server(
    state: web::Data<AppState>,
) -> (String, actix_web::dev::ServerHandle) {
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

async fn wait_for_run_active(store: &SqlStore, run_id: &str) {
    for _ in 0..100 {
        if let Ok(Some(raw)) = store.get_run_state(run_id)
            && raw.contains("Running")
        {
            return;
        }
        sleep(Duration::from_millis(25)).await;
    }
    panic!(
        "timed out waiting for run {run_id} to enter Running state: {:?}",
        store.get_run_state(run_id)
    );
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
    panic!(
        "timed out waiting for terminal RunState on {run_id}: {:?}",
        store.get_run_state(run_id)
    );
}

#[actix_web::test]
async fn test_backlog_25_profiling_endpoints_auth_bounds_concurrency_and_worker_debug() {
    // 1. Manager pprof endpoints without auth + bounds + single-flight lock + heap/stats
    let (state, _store, _reg, _dir) =
        build_app_state_with_auth(ServerAuthConfig::disabled(), LiveStatsInterval::OneMinute);
    let app =
        actix_test::init_service(App::new().app_data(state).configure(configure_pprof_routes))
            .await;

    // CPU protobuf gzip capture
    let resp = actix_test::call_service(
        &app,
        actix_test::TestRequest::get()
            .uri("/debug/pprof/profile?seconds=1&frequency=50")
            .to_request(),
    )
    .await;
    assert_eq!(resp.status(), actix_web::http::StatusCode::OK);
    let ct = resp
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(ct.contains("application/octet-stream"), "ct={ct}");
    let body = actix_test::read_body(resp).await;
    assert!(
        body.len() > 10 && body[0] == 0x1f && body[1] == 0x8b,
        "expected gzipped pprof payload"
    );

    // CPU flamegraph SVG capture
    let resp = actix_test::call_service(
        &app,
        actix_test::TestRequest::get()
            .uri("/debug/pprof/profile?seconds=1&frequency=50&format=flamegraph")
            .to_request(),
    )
    .await;
    assert_eq!(resp.status(), actix_web::http::StatusCode::OK);
    let ct = resp
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(ct.contains("image/svg+xml"), "ct={ct}");
    let svg = String::from_utf8(actix_test::read_body(resp).await.to_vec()).unwrap();
    assert!(svg.contains("<svg"), "expected valid SVG flamegraph");

    // Bounds validation (400 Bad Request)
    for bad_uri in [
        "/debug/pprof/profile?seconds=0",
        "/debug/pprof/profile?seconds=301",
        "/debug/pprof/profile?frequency=0",
        "/debug/pprof/profile?frequency=1001",
        "/debug/pprof/profile?format=invalid",
        "/debug/pprof/heap?format=invalid",
    ] {
        let bad_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::get().uri(bad_uri).to_request(),
        )
        .await;
        assert_eq!(
            bad_resp.status(),
            actix_web::http::StatusCode::BAD_REQUEST,
            "expected 400 for {bad_uri}"
        );
    }

    // Heap pprof on default build (501 Not Implemented with instructions) and ?format=stats (200 JSON)
    let heap_resp = actix_test::call_service(
        &app,
        actix_test::TestRequest::get()
            .uri("/debug/pprof/heap")
            .to_request(),
    )
    .await;
    if cfg!(not(all(
        feature = "profiling-heap",
        not(target_env = "msvc")
    ))) {
        assert_eq!(
            heap_resp.status(),
            actix_web::http::StatusCode::NOT_IMPLEMENTED
        );
        let heap_json: Value = actix_test::read_body_json(heap_resp).await;
        let msg = heap_json["error"].as_str().unwrap_or("");
        assert!(msg.contains("profiling-heap"), "msg={msg}");
        assert!(msg.contains("_RJEM_MALLOC_CONF=prof:true"), "msg={msg}");
    }

    let stats_resp = actix_test::call_service(
        &app,
        actix_test::TestRequest::get()
            .uri("/debug/pprof/heap?format=stats")
            .to_request(),
    )
    .await;
    assert_eq!(stats_resp.status(), actix_web::http::StatusCode::OK);
    let stats_json: Value = actix_test::read_body_json(stats_resp).await;
    assert!(
        stats_json["process_rss_bytes"].as_u64().unwrap_or(0) > 0,
        "expected process_rss_bytes > 0 in {stats_json}"
    );
    assert!(stats_json["heap_profiler_compiled"].is_boolean());
    assert!(stats_json["heap_profiler_active"].is_boolean());

    // 2. Single-flight concurrency lock + ServerAuthConfig protection on real server
    let (auth_state, _store2, _reg2, _dir2) = build_app_state_with_auth(
        ServerAuthConfig::from_env_and_cli(Some("mgr-secret-token".to_string()), None, None)
            .unwrap(),
        LiveStatsInterval::OneMinute,
    );
    let (base_url, mgr_handle) = start_real_admin_server(auth_state).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // Unauthenticated /debug/pprof/* must return 401
    let unauth_cpu = client
        .get(format!("{base_url}/debug/pprof/profile?seconds=1"))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth_cpu.status().as_u16(), 401);

    let unauth_heap = client
        .get(format!("{base_url}/debug/pprof/heap?format=stats"))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth_heap.status().as_u16(), 401);

    // Concurrent CPU capture returns one 200 OK and one 409 Conflict
    let c1 = client
        .get(format!(
            "{base_url}/debug/pprof/profile?seconds=2&frequency=50"
        ))
        .bearer_auth("mgr-secret-token")
        .send();
    let c2_client = client.clone();
    let c2_url = format!("{base_url}/debug/pprof/profile?seconds=2&frequency=50");
    let (r1, r2) = tokio::join!(c1, async move {
        sleep(Duration::from_millis(120)).await;
        c2_client
            .get(c2_url)
            .bearer_auth("mgr-secret-token")
            .send()
            .await
    });
    let s1 = r1.unwrap().status().as_u16();
    let s2 = r2.unwrap().status().as_u16();
    assert!(
        (s1 == 200 && s2 == 409) || (s1 == 409 && s2 == 200),
        "expected one 200 OK and one 409 Conflict, got ({s1}, {s2})"
    );
    mgr_handle.stop(true).await;

    // 3. Worker debug server (--debug-port) preserves zero-trust invariant & exposes bounded metrics
    let worker_metrics = Arc::new(WorkerMetricsState::new("worker-dbg-1", 16));
    worker_metrics.update_heartbeat(4, 1, 28.5, 128.0, 2048.0);
    worker_metrics.record_shard_finished(false, 42, 1);

    let cancel = CancellationToken::new();
    let dbg_handle = start_worker_debug_server(
        "127.0.0.1",
        0,
        "worker-dbg-1".to_string(),
        Some("worker-secret".to_string()),
        Arc::clone(&worker_metrics),
        cancel.clone(),
    )
    .unwrap();
    let w_base = format!("http://{}", dbg_handle.local_addr());

    // /health and /metrics stay open for k8s probes and Prometheus scraper
    let w_health = client.get(format!("{w_base}/health")).send().await.unwrap();
    assert_eq!(w_health.status().as_u16(), 200);
    let w_health_json: Value = w_health.json().await.unwrap();
    assert_eq!(w_health_json["role"], "worker");
    assert_eq!(w_health_json["worker_id"], "worker-dbg-1");

    let w_metrics = client
        .get(format!("{w_base}/metrics"))
        .send()
        .await
        .unwrap();
    assert_eq!(w_metrics.status().as_u16(), 200);
    let w_metrics_text = w_metrics.text().await.unwrap();
    assert!(w_metrics_text.contains("atlasuri_worker_max_vus{worker_id=\"worker-dbg-1\"} 16"));
    assert!(w_metrics_text.contains("atlasuri_worker_active_vus{worker_id=\"worker-dbg-1\"} 4"));
    assert!(
        w_metrics_text.contains(
            "atlasuri_worker_steps_total{worker_id=\"worker-dbg-1\",status=\"passed\"} 42"
        )
    );
    assert!(
        !w_metrics_text.contains("run_id="),
        "worker /metrics must not export high-cardinality run_id labels"
    );

    // /debug/pprof/* on worker enforces ATLASURI_WORKER_TOKEN
    let w_unauth = client
        .get(format!("{w_base}/debug/pprof/heap?format=stats"))
        .send()
        .await
        .unwrap();
    assert_eq!(w_unauth.status().as_u16(), 401);

    let w_auth_stats = client
        .get(format!("{w_base}/debug/pprof/heap?format=stats"))
        .bearer_auth("worker-secret")
        .send()
        .await
        .unwrap();
    assert_eq!(w_auth_stats.status().as_u16(), 200);

    let w_auth_cpu = client
        .get(format!(
            "{w_base}/debug/pprof/profile?seconds=1&frequency=50"
        ))
        .bearer_auth("worker-secret")
        .send()
        .await
        .unwrap();
    assert_eq!(w_auth_cpu.status().as_u16(), 200);

    cancel.cancel();
    dbg_handle.stop().await;
}

#[test]
fn test_backlog_27_live_stats_interval_validation() {
    assert_eq!(
        LiveStatsInterval::parse("1m").unwrap(),
        LiveStatsInterval::OneMinute
    );
    assert_eq!(
        LiveStatsInterval::parse("5m").unwrap(),
        LiveStatsInterval::FiveMinutes
    );
    assert_eq!(
        LiveStatsInterval::parse("10m").unwrap(),
        LiveStatsInterval::TenMinutes
    );
    for bad in ["2m", "30s", "", "15m"] {
        let err = LiveStatsInterval::parse(bad).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("'1m', '5m', or '10m'"),
            "unexpected error for '{bad}': {msg}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_backlog_27_live_duration_sse_prometheus_mcp_and_feed_progress() {
    let (target_url, target_handle) = start_wire_http_target(40).await;
    let (state, store, live_registry, _dir) =
        build_app_state_with_auth(ServerAuthConfig::disabled(), LiveStatsInterval::OneMinute);
    let (base_url, admin_handle) = start_real_admin_server(state.clone()).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. Live multi-VU duration run over real wire HTTP
    let yaml = format!(
        r#"
test: live_duration_wire
config:
  virtual_users: 2
  duration: 3s
  ramp_up: 500ms
  timeout: 20s
  step_timeout: 5s
  mock_strategy: disabled
scenario:
  - name: ping_wire
    protocol: http
    method: GET
    endpoint: "{target_url}/api/ping"
    validate:
      - "response.status == 200"
"#
    );

    let submit_resp = client
        .post(format!("{base_url}/api/v1/tests/run"))
        .json(&json!({ "yaml_content": yaml }))
        .send()
        .await
        .unwrap();
    assert_eq!(submit_resp.status().as_u16(), 202);
    let submit_json: Value = submit_resp.json().await.unwrap();
    let run_id = submit_json["run_id"].as_str().unwrap().to_string();

    wait_for_run_active(&store, &run_id).await;
    sleep(Duration::from_millis(650)).await;

    // Invalid interval query parameter must fail loudly with 400 Bad Request
    let bad_sum = client
        .get(format!(
            "{base_url}/api/v1/tests/runs/{run_id}/summary?interval=2m"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_sum.status().as_u16(), 400);
    let bad_sse = client
        .get(format!(
            "{base_url}/api/v1/tests/runs/{run_id}/stream?interval=2m"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_sse.status().as_u16(), 400);

    // Live summary across all supported intervals (1m, 5m, 10m)
    for iv in ["1m", "5m", "10m"] {
        let live_sum_resp = client
            .get(format!(
                "{base_url}/api/v1/tests/runs/{run_id}/summary?live=true&interval={iv}"
            ))
            .send()
            .await
            .unwrap();
        assert_eq!(live_sum_resp.status().as_u16(), 200);
        let live_sum: Value = live_sum_resp.json().await.unwrap();
        assert_eq!(live_sum["is_live"], true, "summary={live_sum}");
        assert!(live_sum["snapshot_at"].is_string());
        assert_eq!(live_sum["live_interval"], iv);
        assert!(live_sum["elapsed_ms"].as_u64().unwrap_or(0) > 0);
        assert!(
            live_sum["rolling_throughput_steps_per_sec"]
                .as_f64()
                .is_some()
        );
        assert!(live_sum["resources"]["samples"].as_u64().unwrap_or(0) >= 1);
        assert!(live_sum["progress"].is_object());
        assert!(
            live_sum["progress"]["duration"]["target_duration_ms"]
                .as_u64()
                .unwrap_or(0)
                >= 3000
        );
        assert_eq!(live_sum["progress"]["vus"]["total"], 2);
        assert!(live_sum["progress"]["eta_ms"].is_number());
    }

    // GET /api/v1/tests/runs/{run_id} includes progress while active
    let detail: Value = client
        .get(format!("{base_url}/api/v1/tests/runs/{run_id}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(detail["progress"].is_object(), "detail={detail}");

    // Prometheus /metrics exports bounded live progress gauges without run_id
    let metrics_text = client
        .get(format!("{base_url}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        metrics_text.contains("atlasuri_run_progress_ratio{"),
        "expected atlasuri_run_progress_ratio in /metrics:\n{metrics_text}"
    );
    assert!(
        !metrics_text.contains("run_id="),
        "/metrics must not contain high-cardinality run_id labels"
    );

    // MCP Remote & Embedded return live summary + progress during active state
    let mcp_remote = McpBackend::Remote {
        server_url: base_url.clone(),
        client: client.clone(),
    };
    let mut args = HashMap::new();
    args.insert("run_id".to_string(), json!(run_id));
    let mcp_remote_res: Value =
        serde_json::from_str(&mcp_remote.handle_tool("get_run_results", &args).await).unwrap();
    assert_eq!(mcp_remote_res["summary"]["is_live"], true);
    assert!(mcp_remote_res["summary"]["progress"].is_object());

    let mcp_remote_list: Value =
        serde_json::from_str(&mcp_remote.handle_tool("list_runs", &HashMap::new()).await).unwrap();
    let found_remote = mcp_remote_list["runs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["run_id"] == run_id)
        .unwrap();
    assert!(found_remote["progress"].is_object());

    let mcp_embedded = McpBackend::Embedded {
        store: Arc::clone(&store),
        profiles: Arc::clone(&state.profiles),
        testcases: Arc::clone(&state.testcases),
        limiter: Arc::clone(&state.limiter),
        prometheus: Some(Arc::clone(&state.prometheus)),
    };
    let mcp_emb_res: Value =
        serde_json::from_str(&mcp_embedded.handle_tool("get_run_results", &args).await).unwrap();
    assert_eq!(mcp_emb_res["summary"]["is_live"], true);
    assert!(mcp_emb_res["summary"]["progress"].is_object());

    // SSE stream client 1: receives immediate initial snapshot, then disconnects early
    let sse_resp_1 = client
        .get(format!(
            "{base_url}/api/v1/tests/runs/{run_id}/stream?interval=1m"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(sse_resp_1.status().as_u16(), 200);
    let sse_ct = sse_resp_1
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(sse_ct.contains("text/event-stream"), "sse_ct={sse_ct}");
    let mut stream1 = sse_resp_1.bytes_stream();
    let first_chunk = tokio::time::timeout(Duration::from_secs(5), stream1.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let first_text = String::from_utf8_lossy(&first_chunk);
    assert!(
        first_text.contains("event: snapshot"),
        "expected initial SSE snapshot frame, got:\n{first_text}"
    );
    drop(stream1); // Client disconnect must NOT stall or fail the run

    // SSE stream client 2: stays connected until terminal completion and sees event: done
    let sse_resp_2 = client
        .get(format!(
            "{base_url}/api/v1/tests/runs/{run_id}/stream?interval=1m"
        ))
        .send()
        .await
        .unwrap();
    let mut stream2 = sse_resp_2.bytes_stream();
    let mut sse_buf = String::new();
    let seen_done = tokio::time::timeout(Duration::from_secs(15), async {
        while let Some(chunk) = stream2.next().await {
            let bytes = chunk.unwrap();
            sse_buf.push_str(&String::from_utf8_lossy(&bytes));
            if sse_buf.contains("event: done") {
                return true;
            }
        }
        false
    })
    .await
    .unwrap_or(false);
    assert!(
        seen_done,
        "expected SSE stream to emit event: done; buf={sse_buf}"
    );

    let term = wait_for_run_terminal(&store, &run_id).await;
    assert_eq!(term, RunState::Completed);
    let final_sum: RunSummary = client
        .get(format!("{base_url}/api/v1/tests/runs/{run_id}/summary"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!final_sum.is_live);
    assert!(final_sum.total_steps > 0);
    assert!(!live_registry.has_active_run(&run_id));

    // 2. Data-feed exhaustion progress & ETA over real wire HTTP
    let feed_dir = tempdir().unwrap();
    let csv_path = feed_dir.path().join("feed_users.csv");
    let mut csv_data = String::from("user_id,email\n");
    for i in 0..30 {
        csv_data.push_str(&format!("u-{i},user{i}@example.test\n"));
    }
    std::fs::write(&csv_path, csv_data).unwrap();

    let feed_yaml = format!(
        r#"
test: live_feed_exhaustion
config:
  virtual_users: 2
  duration: 20s
  timeout: 30s
  step_timeout: 5s
  mock_strategy: disabled
data_sources:
  - name: feed_users
    source: csv
    path: "{}"
    sampling: sequential
    sample_size: 16
    max_uses: 1
    on_exhausted: stop_vu
scenario:
  - name: call_with_feed
    protocol: http
    method: GET
    endpoint: "{target_url}/api/ping?u=${{$feed_users.user_id}}"
    validate:
      - "response.status == 200"
"#,
        csv_path.display()
    );

    let feed_submit = client
        .post(format!("{base_url}/api/v1/tests/run"))
        .json(&json!({ "yaml_content": feed_yaml }))
        .send()
        .await
        .unwrap();
    assert_eq!(feed_submit.status().as_u16(), 202);
    let feed_run_id = feed_submit.json::<Value>().await.unwrap()["run_id"]
        .as_str()
        .unwrap()
        .to_string();

    wait_for_run_active(&store, &feed_run_id).await;
    sleep(Duration::from_millis(250)).await;

    let live_feed_sum: Value = client
        .get(format!(
            "{base_url}/api/v1/tests/runs/{feed_run_id}/summary?live=true&interval=1m"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let feeds = live_feed_sum["progress"]["data_feeds"].as_array().unwrap();
    assert_eq!(feeds.len(), 1);
    assert_eq!(feeds[0]["source_name"], "feed_users");
    assert_eq!(feeds[0]["rows_total"], 16);
    assert!(feeds[0]["rows_used"].as_u64().unwrap_or(0) > 0);
    assert!(feeds[0]["percent_complete"].as_f64().is_some());

    // Scrape /metrics while data feed run is active to verify atlasuri_data_feed_rows_remaining
    let feed_metrics = client
        .get(format!("{base_url}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        feed_metrics.contains("atlasuri_data_feed_rows_remaining{"),
        "expected atlasuri_data_feed_rows_remaining in /metrics"
    );

    let feed_term = wait_for_run_terminal(&store, &feed_run_id).await;
    assert_eq!(feed_term, RunState::Completed);

    let feed_final: RunSummary = client
        .get(format!(
            "{base_url}/api/v1/tests/runs/{feed_run_id}/summary"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let stopped_vus = feed_final
        .vu_stats
        .iter()
        .filter(|v| v.state == "Stopped")
        .count();
    assert!(
        stopped_vus >= 1,
        "expected Stopped VUs on exhaustion: {:?}",
        feed_final.vu_stats
    );

    admin_handle.stop(true).await;
    target_handle.stop(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_backlog_27_distributed_multi_worker_live_merge_and_retention_cascade() {
    let (target_url, target_handle) = start_wire_http_target(40).await;
    let (state, store, live_registry, _dir) =
        build_app_state_with_auth(ServerAuthConfig::disabled(), LiveStatsInterval::OneMinute);
    let (base_url, admin_handle) = start_real_admin_server(state.clone()).await;

    // 1. Start distributed Manager gRPC + 2 Workers
    let cancel = CancellationToken::new();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc_port = listener.local_addr().unwrap().port();
    let grpc_addr = format!("http://127.0.0.1:{grpc_port}");
    let coord = ClusterCoordinator::new(
        Arc::clone(&store),
        "mgr-live-test".to_string(),
        "localhost".to_string(),
        base_url.clone(),
        grpc_addr.clone(),
        true,
    );
    coord
        .heartbeat_manager_once(5.0, 64.0, Utc::now())
        .await
        .unwrap();
    let service = ManagerGrpcService::new(
        Arc::clone(&store),
        Arc::clone(&state.profiles),
        coord.clone(),
        None,
        Some(Arc::clone(&state.prometheus)),
    )
    .with_live_registry(Arc::clone(&live_registry));

    let grpc_cancel = cancel.clone();
    tokio::spawn(async move {
        let _ = serve_manager_grpc(listener, service, grpc_cancel).await;
    });

    for wid in ["w-live-a", "w-live-b"] {
        let mut wcfg = WorkerAgentConfig::remote_default(grpc_addr.clone(), 2);
        wcfg.worker_id = wid.to_string();
        wcfg.heartbeat_interval = Duration::from_millis(120);
        wcfg.poll_interval = Duration::from_millis(60);
        wcfg.dead_man_timeout = Duration::from_secs(10);
        wcfg.resource_override = Some(Arc::new(|| (20.0, 200.0, 1000.0)));
        let wcancel = cancel.clone();
        tokio::spawn(async move {
            let _ = WorkerAgent::new(wcfg).run(wcancel).await;
        });
    }

    // Wait for both workers (must actually be registered & online)
    let mut workers_ready = false;
    for _ in 0..150 {
        let workers = store.list_workers().await.unwrap();
        if workers.iter().any(|w| w.worker_id == "w-live-a")
            && workers.iter().any(|w| w.worker_id == "w-live-b")
        {
            workers_ready = true;
            break;
        }
        sleep(Duration::from_millis(50)).await;
    }
    assert!(
        workers_ready,
        "workers failed to register: {:?}",
        store.list_workers().await.unwrap()
    );

    // Enqueue a distributed 4-VU run across 2 shards (2 VUs each)
    let yaml = format!(
        r#"
test: dist_live_merge
config:
  virtual_users: 4
  duration: 3s
  timeout: 25s
  step_timeout: 5s
  mock_strategy: disabled
scenario:
  - name: dist_ping
    protocol: http
    method: GET
    endpoint: "{target_url}/api/ping"
    validate:
      - "response.status == 200"
"#
    );
    let plan = TestPlan::from_yaml_str(&yaml).unwrap();
    let exec_plan = Compiler::compile(&plan).unwrap();
    let run_id = exec_plan.run_id.clone();

    enqueue_distributed_run_with_feed_store(
        &store,
        &state.feed_store,
        &exec_plan,
        &atlasuri::profiles::ResolvedVariables::default(),
        &yaml,
        Utc::now(),
    )
    .await
    .unwrap();
    let disp = coord.dispatch_queued_runs_once(Utc::now()).await.unwrap();
    let workers_snap = store.list_workers().await.unwrap();
    assert_eq!(
        disp.runs_dispatched, 1,
        "disp={disp:?}, workers={workers_snap:?}"
    );

    // Wait until at least one shard writes shard_live:* and both workers contribute buckets
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let mut saw_merged_live = false;
    for _ in 0..80 {
        let resp = client
            .get(format!(
                "{base_url}/api/v1/tests/runs/{run_id}/summary?live=true&interval=1m"
            ))
            .send()
            .await
            .unwrap();
        if resp.status().is_success() {
            let v: Value = resp.json().await.unwrap();
            if v["is_live"] == true
                && v["total_steps"].as_u64().unwrap_or(0) > 0
                && v["progress"]["vus"]["total"].as_u64() == Some(4)
            {
                saw_merged_live = true;
                break;
            }
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert!(
        saw_merged_live,
        "expected live distributed summary merging 4 VUs across workers"
    );

    let term = wait_for_run_terminal(&store, &run_id).await;
    assert_eq!(term, RunState::Completed);
    let shards = store.list_run_shards(&run_id).await.unwrap();
    assert_eq!(shards.len(), 2, "expected 2 shards, got {shards:?}");

    // 2. Verify global retention cascade deletes expired terminal run's run_live_snapshots
    // while keeping active Running run's run_live_snapshots intact.
    store
        .insert_live_snapshot(&run_id, Utc::now() - ChronoDuration::days(10), "1m", "{}")
        .await
        .unwrap();

    let active_keep_id = "run-active-keep-snapshots";
    store.store_run(active_keep_id, "{\"run_id\":\"run-active-keep-snapshots\",\"namespace\":\"keep/ns\",\"config\":{\"virtual_users\":1,\"timeout_ms\":60000,\"step_timeout_ms\":5000,\"mock_strategy\":\"required\",\"trace_mode\":\"full\",\"fail_on_http_error\":true},\"data_sources\":[],\"tasks\":[]}").unwrap();
    store.set_run_state(active_keep_id, "\"Running\"").unwrap();
    store
        .insert_live_snapshot(active_keep_id, Utc::now(), "1m", "{\"is_live\":true}")
        .await
        .unwrap();

    assert_eq!(
        store.list_live_snapshots(&run_id, 10).await.unwrap().len(),
        1
    );
    assert_eq!(
        store
            .list_live_snapshots(active_keep_id, 10)
            .await
            .unwrap()
            .len(),
        1
    );

    // Prune with zero TTL and max_runs=0 at far future timestamp: terminal run_id expires, active run stays
    let future = Utc::now() + ChronoDuration::days(30);
    let prune = store
        .prune_runs(Some(Duration::from_secs(60)), Some(0), future)
        .unwrap();
    assert!(prune.deleted >= 1);
    assert!(
        store.get_run(&run_id).unwrap().is_none(),
        "expired terminal run should be pruned"
    );
    assert!(
        store
            .list_live_snapshots(&run_id, 10)
            .await
            .unwrap()
            .is_empty(),
        "ON DELETE CASCADE must remove expired run_live_snapshots"
    );
    assert!(
        store.get_run(active_keep_id).unwrap().is_some(),
        "active Running run must never be pruned"
    );
    assert_eq!(
        store
            .list_live_snapshots(active_keep_id, 10)
            .await
            .unwrap()
            .len(),
        1,
        "active run live snapshots must survive retention sweep"
    );

    cancel.cancel();
    admin_handle.stop(true).await;
    target_handle.stop(true).await;
}
