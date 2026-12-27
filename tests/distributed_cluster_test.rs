use actix_web::{App, HttpRequest, HttpResponse, HttpServer, cookie::Cookie, test, web};
use atlasuri::admin::auth::ServerAuthConfig;
use atlasuri::admin::metrics::PrometheusMetrics;
use atlasuri::admin::server::{AppState, RunLimiter, SystemStatus, configure_admin_routes};
use atlasuri::cluster::coordinator::ClusterCoordinator;
use atlasuri::cluster::manager_grpc::{
    ManagerGrpcService, bundle_contains_forbidden_keys, enqueue_distributed_run, serve_manager_grpc,
};
use atlasuri::cluster::placement::compute_effective_available_vus;
use atlasuri::cluster::proto::{ClaimShardRequest, ClusterServiceClient, RegisterWorkerRequest};
use atlasuri::cluster::worker_agent::{WorkerAgent, WorkerAgentConfig};
use atlasuri::engine::compiler::prepare_execution_plan;
use atlasuri::engine::config::StorageConfig;
use atlasuri::engine::state::RunState;
use atlasuri::engine::storage::{
    ControlPlaneStore, ManagerRecord, MetricsStore, RunShardRecord, SqlStore, WorkerRecord,
};
use atlasuri::mcp::server::McpBackend;
use atlasuri::metrics::RunSummary;
use atlasuri::profiles::{ProfileRegistry, SledProfileStore};
use atlasuri::testcases::store::SledTestCaseStore;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet, VecDeque};
use std::net::TcpListener;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tempfile::tempdir;
use tokio::sync::RwLock;
use tokio::time::{Duration, sleep};
use tokio_util::sync::CancellationToken;

fn reset_postgres_test_schema_if_safe(database_url: Option<&str>) {
    let Some(url_str) = database_url.map(str::trim).filter(|s| !s.is_empty()) else {
        return;
    };
    if !(url_str.starts_with("postgres://") || url_str.starts_with("postgresql://")) {
        return;
    }
    let parsed = url::Url::parse(url_str).expect("valid TEST_DATABASE_URL");
    let db_name = parsed.path().trim_start_matches('/').trim_end_matches('/');
    assert!(
        db_name.ends_with("_test"),
        "Refusing to reset schema for non-test database '{db_name}'; TEST_DATABASE_URL database name must end with '_test'"
    );
    let url_owned = url_str.to_string();
    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("tokio runtime for postgres test schema reset");
        rt.block_on(async move {
            let pool = sqlx::postgres::PgPoolOptions::new()
                .max_connections(2)
                .connect(&url_owned)
                .await
                .expect("connect to TEST_DATABASE_URL");
            sqlx::query("DROP SCHEMA public CASCADE")
                .execute(&pool)
                .await
                .expect("DROP SCHEMA public CASCADE");
            sqlx::query("CREATE SCHEMA public")
                .execute(&pool)
                .await
                .expect("CREATE SCHEMA public");
        });
    })
    .join()
    .expect("postgres test schema reset thread panicked");
}

fn make_sql_store() -> (Arc<SqlStore>, Arc<SledProfileStore>, tempfile::TempDir) {
    let dir = tempdir().unwrap();
    let database_url = std::env::var("TEST_DATABASE_URL").ok();
    reset_postgres_test_schema_if_safe(database_url.as_deref());
    let cfg = StorageConfig {
        data_dir: dir.path().to_path_buf(),
        database_url,
        ..Default::default()
    };
    let store = Arc::new(SqlStore::new(&cfg).unwrap());
    let profiles = Arc::new(SledProfileStore::new(Arc::clone(&store)).unwrap());
    (store, profiles, dir)
}

async fn start_grpc_manager(
    store: Arc<SqlStore>,
    profiles: Arc<SledProfileStore>,
    manager_id: &str,
    worker_token: Option<&str>,
    prometheus: Option<Arc<PrometheusMetrics>>,
    cancel: CancellationToken,
) -> (String, ClusterCoordinator) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let grpc_addr = format!("http://127.0.0.1:{port}");
    let coord = ClusterCoordinator::new(
        Arc::clone(&store),
        manager_id.to_string(),
        "localhost".to_string(),
        "http://127.0.0.1:8080".to_string(),
        grpc_addr.clone(),
        true,
    );
    coord
        .heartbeat_manager_once(5.0, 64.0, Utc::now())
        .await
        .unwrap();
    let service = ManagerGrpcService::new(
        store,
        profiles,
        coord.clone(),
        worker_token.map(str::to_string),
        prometheus,
    );
    tokio::spawn(async move {
        let _ = serve_manager_grpc(listener, service, cancel).await;
    });
    (grpc_addr, coord)
}

fn spawn_test_worker(
    worker_id: &str,
    manager_url: &str,
    max_vus: u32,
    worker_token: Option<&str>,
    cpu_pct: f64,
    timings_ms: (u64, u64),
    cancel: CancellationToken,
) -> tokio::task::JoinHandle<anyhow::Result<()>> {
    let mut cfg = WorkerAgentConfig::remote_default(manager_url.to_string(), max_vus);
    cfg.worker_id = worker_id.to_string();
    cfg.worker_token = worker_token.map(str::to_string);
    cfg.heartbeat_interval = Duration::from_millis(timings_ms.0);
    cfg.poll_interval = Duration::from_millis(60);
    cfg.dead_man_timeout = Duration::from_millis(timings_ms.1);
    cfg.resource_override = Some(Arc::new(move || (cpu_pct, 200.0, 1000.0)));
    tokio::spawn(async move { WorkerAgent::new(cfg).run(cancel).await })
}

async fn wait_for_workers(store: &SqlStore, expected_ids: &[&str]) {
    for _ in 0..100 {
        let workers = store.list_workers().await.unwrap();
        if expected_ids
            .iter()
            .all(|id| workers.iter().any(|w| w.worker_id == *id))
        {
            return;
        }
        sleep(Duration::from_millis(40)).await;
    }
    let present: Vec<String> = store
        .list_workers()
        .await
        .unwrap()
        .into_iter()
        .map(|w| w.worker_id)
        .collect();
    panic!("timed out waiting for workers {expected_ids:?}; registered: {present:?}");
}

async fn wait_for_terminal_state(store: &SqlStore, run_id: &str) -> RunState {
    for _ in 0..300 {
        if let Some(raw) = store.get_run_state_async(run_id).await.unwrap()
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
    let last = store.get_run_state_async(run_id).await.unwrap();
    panic!("timed out waiting for terminal RunState on {run_id}; last={last:?}");
}

#[tokio::test]
async fn test_multi_manager_multi_worker_resource_aware_live_wire_and_hdr_merge() {
    let (store, profiles, _dir) = make_sql_store();
    let seen_vus: Arc<Mutex<HashSet<String>>> = Arc::new(Mutex::new(HashSet::new()));
    let seen_vus_srv = Arc::clone(&seen_vus);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let sut_port = listener.local_addr().unwrap().port();
    let server = HttpServer::new(move || {
        let vu_set = Arc::clone(&seen_vus_srv);
        App::new().route(
            "/checkout",
            web::post().to(move |req: HttpRequest| {
                let vu_set = Arc::clone(&vu_set);
                async move {
                    let vu = req
                        .headers()
                        .get("x-vu-id")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("missing")
                        .to_string();
                    vu_set.lock().unwrap().insert(vu.clone());
                    let mut resp = HttpResponse::Ok();
                    resp.cookie(Cookie::new("vu_session", vu));
                    resp.json(json!({ "ok": true, "amount": 25.0 }))
                }
            }),
        )
    })
    .listen(listener)
    .unwrap()
    .run();
    let server_handle = server.handle();
    tokio::spawn(server);

    let cluster_cancel = CancellationToken::new();
    let (mgr1_url, coord1) = start_grpc_manager(
        Arc::clone(&store),
        Arc::clone(&profiles),
        "mgr-1",
        Some("cluster-tok"),
        None,
        cluster_cancel.clone(),
    )
    .await;
    let (mgr2_url, _coord2) = start_grpc_manager(
        Arc::clone(&store),
        Arc::clone(&profiles),
        "mgr-2",
        Some("cluster-tok"),
        None,
        cluster_cancel.clone(),
    )
    .await;

    let _w_big = spawn_test_worker(
        "w-big",
        &mgr1_url,
        20,
        Some("cluster-tok"),
        20.0,
        (150, 30_000),
        cluster_cancel.clone(),
    );
    let _w_med = spawn_test_worker(
        "w-med",
        &mgr2_url,
        10,
        Some("cluster-tok"),
        60.0,
        (150, 30_000),
        cluster_cancel.clone(),
    );
    let _w_hot = spawn_test_worker(
        "w-hot",
        &mgr1_url,
        20,
        Some("cluster-tok"),
        90.0,
        (150, 30_000),
        cluster_cancel.clone(),
    );

    wait_for_workers(&store, &["w-big", "w-med", "w-hot"]).await;

    let yaml = format!(
        r#"
test: cluster.distributed.checkout
config:
  mock_strategy: disabled
  virtual_users: 12
  trace_mode: failures_only
scenario:
  - name: pay_order
    protocol: http
    endpoint: http://127.0.0.1:{sut_port}/checkout
    method: POST
    headers:
      x-vu-id: "${{$faker.uuid()}}"
    body:
      vu: "${{$faker.uuid()}}"
    extract:
      paid_amt: $.amount
    validate:
      - response.status == 200
      - json.ok == true
    track_metric:
      name: order_value
      value: "json.amount"
validation:
  business_rules:
    - name: total_revenue_min
      operator: ">="
      threshold: 300.0
      actual: "metrics.order_value"
"#
    );
    let registry = ProfileRegistry::new(Some(Arc::clone(&profiles)), None);
    let (_plan, exec, resolved) = prepare_execution_plan(&yaml, None, None, &registry)
        .await
        .unwrap();
    let run_id = exec.run_id.clone();

    enqueue_distributed_run(&store, &exec, &resolved, &yaml, Utc::now())
        .await
        .unwrap();
    let disp = coord1.dispatch_queued_runs_once(Utc::now()).await.unwrap();
    assert_eq!(disp.runs_dispatched, 1);

    let final_state = wait_for_terminal_state(&store, &run_id).await;
    assert_eq!(final_state, RunState::Completed);

    // Verify overloaded w-hot (90% CPU) was skipped and shards cover 0..12 contiguously
    let mut shards = store.list_run_shards(&run_id).await.unwrap();
    shards.sort_by_key(|s| s.vu_start);
    assert_eq!(
        shards.len(),
        2,
        "expected 2 shards (w-big + w-med), got {shards:?}"
    );
    assert!(
        shards
            .iter()
            .all(|s| s.worker_id.as_deref() != Some("w-hot")
                && s.target_worker_id.as_deref() != Some("w-hot")),
        "overloaded worker must not execute or receive shards: {shards:?}"
    );
    assert_eq!(shards[0].vu_start, 0);
    assert_eq!(shards[0].vu_end, shards[1].vu_start);
    assert_eq!(shards[1].vu_end, 12);

    // All 12 VUs hit the live HTTP wire SUT
    let captured_count = seen_vus.lock().unwrap().len();
    assert_eq!(captured_count, 12);

    // Merged RunSummary across shards has HDR metrics, custom_metrics, and passing business_rules
    let summary_json = store.get_run_summary(&run_id).unwrap().unwrap();
    let summary: RunSummary = serde_json::from_str(&summary_json).unwrap();
    assert_eq!(summary.total_steps, 12);
    assert_eq!(summary.passed_steps, 12);
    assert_eq!(summary.failed_steps, 0);
    let order_metric = summary
        .custom_metrics
        .iter()
        .find(|m| m.name == "order_value")
        .expect("merged order_value metric missing");
    assert!((order_metric.sum - 300.0).abs() < 1e-6);
    assert!(summary.business_rules.iter().all(|r| r.passed));

    // trace_mode: failures_only persisted zero passing step traces
    let traces = store.list_step_traces(&run_id).await.unwrap();
    assert!(
        traces.is_empty(),
        "failures_only should store 0 passing traces"
    );

    cluster_cancel.cancel();
    server_handle.stop(true).await;
}

#[tokio::test]
async fn test_worker_grpc_bearer_token_rejects_unauthenticated() {
    let (store, profiles, _dir) = make_sql_store();
    let cancel = CancellationToken::new();
    let (mgr_url, _) = start_grpc_manager(
        store,
        profiles,
        "mgr-auth",
        Some("cluster-secret-42"),
        None,
        cancel.clone(),
    )
    .await;

    let channel = tonic::transport::Endpoint::from_shared(mgr_url)
        .unwrap()
        .connect()
        .await
        .unwrap();

    // Missing token -> Unauthenticated
    let unauth_client = ClusterServiceClient::new(channel.clone());
    let reg_err = unauth_client
        .register_worker(RegisterWorkerRequest {
            worker_id: "w-rogue".to_string(),
            hostname: "rogue".to_string(),
            kind: "remote".to_string(),
            version: "0.4.4".to_string(),
            max_vus: 10,
            cpu_pct: 5.0,
            mem_used_mb: 100.0,
            mem_total_mb: 1000.0,
            tags_json: "{}".to_string(),
        })
        .await
        .unwrap_err();
    assert_eq!(reg_err.code(), tonic::Code::Unauthenticated);

    let claim_err = unauth_client
        .claim_shard(ClaimShardRequest {
            worker_id: "w-rogue".to_string(),
            available_vus: 10,
            cpu_pct: 5.0,
            mem_pct: 10.0,
            accepting_work: true,
        })
        .await
        .unwrap_err();
    assert_eq!(claim_err.code(), tonic::Code::Unauthenticated);

    // Wrong token -> Unauthenticated
    let bad_client = ClusterServiceClient::new(channel.clone())
        .with_worker_token(Some("wrong-token".to_string()));
    let bad_err = bad_client
        .register_worker(RegisterWorkerRequest {
            worker_id: "w-rogue".to_string(),
            hostname: "rogue".to_string(),
            kind: "remote".to_string(),
            version: "0.4.4".to_string(),
            max_vus: 10,
            cpu_pct: 5.0,
            mem_used_mb: 100.0,
            mem_total_mb: 1000.0,
            tags_json: "{}".to_string(),
        })
        .await
        .unwrap_err();
    assert_eq!(bad_err.code(), tonic::Code::Unauthenticated);

    // Matching token -> Ok
    let ok_client =
        ClusterServiceClient::new(channel).with_worker_token(Some("cluster-secret-42".to_string()));
    let ok_resp = ok_client
        .register_worker(RegisterWorkerRequest {
            worker_id: "w-good".to_string(),
            hostname: "good".to_string(),
            kind: "remote".to_string(),
            version: "0.4.4".to_string(),
            max_vus: 10,
            cpu_pct: 5.0,
            mem_used_mb: 100.0,
            mem_total_mb: 1000.0,
            tags_json: "{}".to_string(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(ok_resp.manager_id, "mgr-auth");
    assert_eq!(ok_resp.heartbeat_interval_ms, 5000);
    assert_eq!(ok_resp.lease_timeout_ms, 30_000);

    cancel.cancel();
}

#[tokio::test]
async fn test_data_source_csv_artifact_distribution_after_local_file_deleted_and_zero_trust() {
    let (store, profiles, dir) = make_sql_store();
    let seen_codes: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_codes_srv = Arc::clone(&seen_codes);

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let sut_port = listener.local_addr().unwrap().port();
    let server = HttpServer::new(move || {
        let codes = Arc::clone(&seen_codes_srv);
        App::new().route(
            "/codes",
            web::post().to(move |body: web::Json<Value>| {
                let codes = Arc::clone(&codes);
                async move {
                    if let Some(c) = body.get("code").and_then(Value::as_str) {
                        codes.lock().unwrap().push(c.to_string());
                    }
                    HttpResponse::Ok().json(json!({ "accepted": true }))
                }
            }),
        )
    })
    .listen(listener)
    .unwrap()
    .run();
    let server_handle = server.handle();
    tokio::spawn(server);

    // Write CSV file with leading zeros, enqueue run, and delete CSV BEFORE worker claims shard
    let csv_path = dir.path().join("codes.csv");
    std::fs::write(&csv_path, "id,code\n1,001\n2,002\n3,003\n").unwrap();

    let yaml = format!(
        r#"
test: cluster.artifact.csv
config:
  mock_strategy: disabled
  virtual_users: 3
data_sources:
  - name: codes
    source: csv
    path: "{}"
    sampling: sequential
scenario:
  - name: send_code
    protocol: http
    endpoint: http://127.0.0.1:{sut_port}/codes
    method: POST
    body:
      code: "${{$codes.code}}"
    validate:
      - response.status == 200
"#,
        csv_path.to_str().unwrap()
    );

    let registry = ProfileRegistry::new(Some(Arc::clone(&profiles)), None);
    let (_plan, exec, resolved) = prepare_execution_plan(&yaml, None, None, &registry)
        .await
        .unwrap();
    let run_id = exec.run_id.clone();

    enqueue_distributed_run(&store, &exec, &resolved, &yaml, Utc::now())
        .await
        .unwrap();

    // Remove the file from disk to prove remote worker consumes compressed artifact bytes
    std::fs::remove_file(&csv_path).unwrap();
    assert!(!csv_path.exists());

    let cancel = CancellationToken::new();
    let (mgr_url, coord) = start_grpc_manager(
        Arc::clone(&store),
        Arc::clone(&profiles),
        "mgr-art",
        None,
        None,
        cancel.clone(),
    )
    .await;

    // First verify ClaimShard zero-trust bundle contract via direct probe run before spawning worker
    let channel = tonic::transport::Endpoint::from_shared(mgr_url.clone())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let probe_client = ClusterServiceClient::new(channel);
    probe_client
        .register_worker(RegisterWorkerRequest {
            worker_id: "w-probe".to_string(),
            hostname: "probe".to_string(),
            kind: "remote".to_string(),
            version: "0.4.4".to_string(),
            max_vus: 10,
            cpu_pct: 10.0,
            mem_used_mb: 100.0,
            mem_total_mb: 1000.0,
            tags_json: "{}".to_string(),
        })
        .await
        .unwrap();
    coord.dispatch_queued_runs_once(Utc::now()).await.unwrap();
    let claimed = probe_client
        .claim_shard(ClaimShardRequest {
            worker_id: "w-probe".to_string(),
            available_vus: 10,
            cpu_pct: 10.0,
            mem_pct: 10.0,
            accepting_work: true,
        })
        .await
        .unwrap()
        .into_inner();
    assert!(claimed.has_shard);
    assert_eq!(claimed.data_feeds.len(), 1);
    assert_eq!(claimed.data_feeds[0].source_name, "codes");
    assert!(
        !bundle_contains_forbidden_keys(&claimed.scoped_bundle_json),
        "scoped bundle must never include DATABASE_URL or ATLASURI_MASTER_KEY"
    );

    // Complete probe failure or re-enqueue a second clean run executed end-to-end by WorkerAgent without local CSV
    probe_client
        .complete_shard(atlasuri::cluster::proto::CompleteShardRequest {
            skip_reasons: Default::default(),
            worker_id: "w-probe".to_string(),
            shard_id: claimed.shard_id,
            run_id: claimed.run_id,
            terminal_status: "Cancelled".to_string(),
            error_message: String::new(),
            hard_error_message: String::new(),
            vu_stats_json: "[]".to_string(),
            resource_stats_json: "{}".to_string(),
            step_traces_truncated: false,
            final_metric_buckets: Vec::new(),
            final_step_traces: Vec::new(),
            feed_metrics: None,
            failure_groups_json: String::new(),
            shard_epoch: 0,
        })
        .await
        .unwrap();

    // Now write CSV cleanly again for second run submission, enqueue, delete CSV, and let remote WorkerAgent execute
    std::fs::write(&csv_path, "id,code\n1,001\n2,002\n3,003\n").unwrap();
    let (_p2, exec2, res2) = prepare_execution_plan(&yaml, None, None, &registry)
        .await
        .unwrap();
    let run2_id = exec2.run_id.clone();
    enqueue_distributed_run(&store, &exec2, &res2, &yaml, Utc::now())
        .await
        .unwrap();
    std::fs::remove_file(&csv_path).unwrap();

    let _worker = spawn_test_worker(
        "w-csv",
        &mgr_url,
        10,
        None,
        10.0,
        (150, 30_000),
        cancel.clone(),
    );
    wait_for_workers(&store, &["w-csv"]).await;
    coord.dispatch_queued_runs_once(Utc::now()).await.unwrap();

    let st2 = wait_for_terminal_state(&store, &run2_id).await;
    assert_eq!(st2, RunState::Completed);

    let mut codes = seen_codes.lock().unwrap().clone();
    codes.sort();
    assert_eq!(codes, vec!["001", "002", "003"]);
    assert_ne!(run_id, run2_id);

    cancel.cancel();
    server_handle.stop(true).await;
}

#[tokio::test]
async fn test_worker_crash_chaos_reaper_fails_run_loudly() {
    let (store, profiles, _dir) = make_sql_store();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let sut_port = listener.local_addr().unwrap().port();
    let server = HttpServer::new(move || {
        App::new().route(
            "/slow",
            web::get().to(|| async { HttpResponse::Ok().body("ok") }),
        )
    })
    .listen(listener)
    .unwrap()
    .run();
    let server_handle = server.handle();
    tokio::spawn(server);

    let cancel_mgr = CancellationToken::new();
    let (mgr_url, coord) = start_grpc_manager(
        Arc::clone(&store),
        Arc::clone(&profiles),
        "mgr-crash",
        None,
        None,
        cancel_mgr.clone(),
    )
    .await;

    let cancel_worker = CancellationToken::new();
    let worker_handle = spawn_test_worker(
        "w-crash",
        &mgr_url,
        10,
        None,
        10.0,
        (150, 30_000),
        cancel_worker,
    );
    wait_for_workers(&store, &["w-crash"]).await;

    let yaml = format!(
        r#"
test: cluster.chaos.worker_crash
config:
  mock_strategy: disabled
  virtual_users: 1
  duration: 10s
scenario:
  - name: hit
    protocol: http
    endpoint: http://127.0.0.1:{sut_port}/slow
    method: GET
  - name: pause
    delay: 100ms
"#
    );
    let registry = ProfileRegistry::new(Some(Arc::clone(&profiles)), None);
    let (_p, exec, resolved) = prepare_execution_plan(&yaml, None, None, &registry)
        .await
        .unwrap();
    let run_id = exec.run_id.clone();

    enqueue_distributed_run(&store, &exec, &resolved, &yaml, Utc::now())
        .await
        .unwrap();
    coord.dispatch_queued_runs_once(Utc::now()).await.unwrap();

    // Wait until w-crash claims & starts running the shard, then abort (SIGKILL simulation)
    let mut shard_id = None;
    for _ in 0..100 {
        let shards = store.list_run_shards(&run_id).await.unwrap();
        if let Some(s) = shards.first()
            && matches!(s.status.as_str(), "Claimed" | "Running")
        {
            shard_id = Some(s.shard_id.clone());
            break;
        }
        sleep(Duration::from_millis(40)).await;
    }
    let shard_id = shard_id.expect("w-crash did not claim shard in time");
    worker_handle.abort();

    // Advance past 30s shard lease & offline window and run reaper
    let report = coord
        .reap_once(Utc::now() + ChronoDuration::seconds(35))
        .await
        .unwrap();
    assert!(report.acquired_lease);
    assert_eq!(report.workers_marked_offline, 1);
    assert_eq!(report.shards_reaped, 1);
    assert_eq!(report.runs_failed, 1);

    let st: RunState =
        serde_json::from_str(&store.get_run_state_async(&run_id).await.unwrap().unwrap()).unwrap();
    match st {
        RunState::Failed(msg) => assert!(msg.contains(&shard_id), "unexpected reason: {msg}"),
        other => panic!("expected RunState::Failed, got {other:?}"),
    }

    cancel_mgr.cancel();
    server_handle.stop(true).await;
}

#[tokio::test]
async fn test_manager_outage_dead_man_switch_halts_worker_sut_traffic() {
    let (store, profiles, _dir) = make_sql_store();
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_srv = Arc::clone(&hits);

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let sut_port = listener.local_addr().unwrap().port();
    let server = HttpServer::new(move || {
        let hits = Arc::clone(&hits_srv);
        App::new().route(
            "/ping",
            web::get().to(move || {
                let hits = Arc::clone(&hits);
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    HttpResponse::Ok().body("pong")
                }
            }),
        )
    })
    .listen(listener)
    .unwrap()
    .run();
    let server_handle = server.handle();
    tokio::spawn(server);

    let cancel_mgr = CancellationToken::new();
    let (mgr_url, coord) = start_grpc_manager(
        Arc::clone(&store),
        Arc::clone(&profiles),
        "mgr-deadman",
        None,
        None,
        cancel_mgr.clone(),
    )
    .await;

    let cancel_worker = CancellationToken::new();
    let _worker = spawn_test_worker(
        "w-deadman",
        &mgr_url,
        10,
        None,
        10.0,
        (150, 600),
        cancel_worker.clone(),
    );
    wait_for_workers(&store, &["w-deadman"]).await;

    let yaml = format!(
        r#"
test: cluster.chaos.dead_man
config:
  mock_strategy: disabled
  virtual_users: 1
  duration: 15s
scenario:
  - name: ping
    protocol: http
    endpoint: http://127.0.0.1:{sut_port}/ping
    method: GET
  - name: pace
    delay: 40ms
"#
    );
    let registry = ProfileRegistry::new(Some(Arc::clone(&profiles)), None);
    let (_p, exec, resolved) = prepare_execution_plan(&yaml, None, None, &registry)
        .await
        .unwrap();
    enqueue_distributed_run(&store, &exec, &resolved, &yaml, Utc::now())
        .await
        .unwrap();
    coord.dispatch_queued_runs_once(Utc::now()).await.unwrap();

    for _ in 0..100 {
        if hits.load(Ordering::SeqCst) >= 3 {
            break;
        }
        sleep(Duration::from_millis(40)).await;
    }
    assert!(hits.load(Ordering::SeqCst) >= 3);

    // Take Manager completely offline; Worker dead-man switch (600ms) must halt SUT traffic
    cancel_mgr.cancel();
    sleep(Duration::from_millis(1100)).await;
    let h1 = hits.load(Ordering::SeqCst);
    sleep(Duration::from_millis(500)).await;
    let h2 = hits.load(Ordering::SeqCst);
    assert_eq!(h2, h1, "worker kept hitting SUT after dead-man timeout");

    cancel_worker.cancel();
    server_handle.stop(true).await;
}

#[tokio::test]
async fn test_run_cancellation_propagates_to_worker_over_grpc() {
    let (store, profiles, _dir) = make_sql_store();
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_srv = Arc::clone(&hits);

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let sut_port = listener.local_addr().unwrap().port();
    let server = HttpServer::new(move || {
        let hits = Arc::clone(&hits_srv);
        App::new().route(
            "/ping",
            web::get().to(move || {
                let hits = Arc::clone(&hits);
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    HttpResponse::Ok().body("pong")
                }
            }),
        )
    })
    .listen(listener)
    .unwrap()
    .run();
    let server_handle = server.handle();
    tokio::spawn(server);

    let cancel = CancellationToken::new();
    let (mgr_url, coord) = start_grpc_manager(
        Arc::clone(&store),
        Arc::clone(&profiles),
        "mgr-cancel",
        None,
        None,
        cancel.clone(),
    )
    .await;
    let _worker = spawn_test_worker(
        "w-cancel",
        &mgr_url,
        10,
        None,
        10.0,
        (120, 30_000),
        cancel.clone(),
    );
    wait_for_workers(&store, &["w-cancel"]).await;

    let yaml = format!(
        r#"
test: cluster.cancel.propagation
config:
  mock_strategy: disabled
  virtual_users: 1
  duration: 15s
scenario:
  - name: ping
    protocol: http
    endpoint: http://127.0.0.1:{sut_port}/ping
    method: GET
  - name: pace
    delay: 40ms
"#
    );
    let registry = ProfileRegistry::new(Some(Arc::clone(&profiles)), None);
    let (_p, exec, resolved) = prepare_execution_plan(&yaml, None, None, &registry)
        .await
        .unwrap();
    let run_id = exec.run_id.clone();

    enqueue_distributed_run(&store, &exec, &resolved, &yaml, Utc::now())
        .await
        .unwrap();
    coord.dispatch_queued_runs_once(Utc::now()).await.unwrap();

    for _ in 0..100 {
        if hits.load(Ordering::SeqCst) >= 2 {
            break;
        }
        sleep(Duration::from_millis(40)).await;
    }
    assert!(hits.load(Ordering::SeqCst) >= 2);

    // Operator marks parent run Cancelled -> HeartbeatAndReport delivers should_cancel = true
    store
        .set_run_state_async(
            &run_id,
            &serde_json::to_string(&RunState::Cancelled).unwrap(),
        )
        .await
        .unwrap();

    let mut cancelled_shard = false;
    for _ in 0..80 {
        let shards = store.list_run_shards(&run_id).await.unwrap();
        if let Some(s) = shards.first()
            && s.status == "Cancelled"
        {
            cancelled_shard = true;
            break;
        }
        sleep(Duration::from_millis(40)).await;
    }
    assert!(cancelled_shard, "expected shard status to become Cancelled");

    let mut released_vus = false;
    for _ in 0..40 {
        let workers = store.list_workers().await.unwrap();
        if let Some(w) = workers.iter().find(|w| w.worker_id == "w-cancel")
            && w.active_vus == 0
        {
            released_vus = true;
            break;
        }
        sleep(Duration::from_millis(40)).await;
    }
    assert!(
        released_vus,
        "worker active_vus should return to 0 after cancel"
    );

    cancel.cancel();
    server_handle.stop(true).await;
}

#[allow(clippy::too_many_arguments)]
fn seed_worker_record(
    id: &str,
    manager_id: &str,
    max_vus: u32,
    active_vus: u32,
    cpu_pct: f64,
    mem_pct: f64,
    accepting_work: bool,
    status: &str,
    heartbeat_at: DateTime<Utc>,
) -> WorkerRecord {
    let available_vus = max_vus.saturating_sub(active_vus);
    let effective_available_vus =
        compute_effective_available_vus(available_vus, cpu_pct, mem_pct, accepting_work);
    WorkerRecord {
        worker_id: id.to_string(),
        manager_id: manager_id.to_string(),
        hostname: format!("{id}.cluster.local"),
        kind: "remote".to_string(),
        version: env!("CARGO_PKG_VERSION").to_string(),
        status: status.to_string(),
        max_vus,
        active_vus,
        available_vus,
        effective_available_vus,
        active_shards: u32::from(active_vus > 0),
        cpu_pct,
        mem_used_mb: mem_pct * 10.0,
        mem_total_mb: 1000.0,
        mem_pct,
        accepting_work,
        tags_json: "{}".to_string(),
        started_at: heartbeat_at - ChronoDuration::minutes(5),
        last_heartbeat_at: heartbeat_at,
    }
}

#[actix_web::test]
async fn test_cluster_topology_rest_shards_prometheus_and_mcp() {
    let (store, profiles, _dir) = make_sql_store();
    let prometheus = Arc::new(PrometheusMetrics::new());
    let now = Utc::now();

    store
        .upsert_manager(&ManagerRecord {
            manager_id: "mgr-leader".to_string(),
            hostname: "mgr-1.local".to_string(),
            http_addr: "http://127.0.0.1:8080".to_string(),
            grpc_addr: "http://127.0.0.1:50051".to_string(),
            mode: "manager_only".to_string(),
            version: env!("CARGO_PKG_VERSION").to_string(),
            status: "Online".to_string(),
            is_scheduler_leader: true,
            cpu_pct: 12.5,
            rss_mb: 96.0,
            started_at: now - ChronoDuration::minutes(10),
            last_heartbeat_at: now,
        })
        .await
        .unwrap();
    store
        .upsert_manager(&ManagerRecord {
            manager_id: "mgr-2".to_string(),
            hostname: "mgr-2.local".to_string(),
            http_addr: "http://127.0.0.1:8082".to_string(),
            grpc_addr: "http://127.0.0.1:50052".to_string(),
            mode: "manager_only".to_string(),
            version: env!("CARGO_PKG_VERSION").to_string(),
            status: "Online".to_string(),
            is_scheduler_leader: false,
            cpu_pct: 18.0,
            rss_mb: 104.0,
            started_at: now - ChronoDuration::minutes(8),
            last_heartbeat_at: now,
        })
        .await
        .unwrap();

    // Seed all 4 pill states plus one orphaned worker
    store
        .upsert_worker(&seed_worker_record(
            "w-avail",
            "mgr-leader",
            20,
            2,
            20.0,
            25.0,
            true,
            "Online",
            now,
        ))
        .await
        .unwrap();
    store
        .upsert_worker(&seed_worker_record(
            "w-busy",
            "mgr-leader",
            20,
            5,
            75.0,
            30.0,
            true,
            "Online",
            now,
        ))
        .await
        .unwrap();
    store
        .upsert_worker(&seed_worker_record(
            "w-sat",
            "mgr-2",
            20,
            10,
            90.0,
            40.0,
            false,
            "Saturated",
            now,
        ))
        .await
        .unwrap();
    store
        .upsert_worker(&seed_worker_record(
            "w-off",
            "mgr-2",
            20,
            0,
            5.0,
            10.0,
            false,
            "Offline",
            now - ChronoDuration::seconds(45),
        ))
        .await
        .unwrap();
    store
        .upsert_worker(&seed_worker_record(
            "w-orphan",
            "mgr-missing",
            10,
            0,
            5.0,
            10.0,
            false,
            "Offline",
            now - ChronoDuration::seconds(45),
        ))
        .await
        .unwrap();

    // Seed active run with 2 shards + queued run (10 VUs) + 1 expired shard to trigger lost shard metric
    let active_run_json = json!({
        "run_id": "run-shards-check",
        "namespace": "cluster/ui",
        "config": { "env": "default", "virtual_users": 10 },
        "metadata": { "submitted_at": now.to_rfc3339() }
    })
    .to_string();
    store
        .store_run_async("run-shards-check", &active_run_json)
        .await
        .unwrap();
    store
        .create_shards(&[
            RunShardRecord {
                shard_id: "shard-a".to_string(),
                run_id: "run-shards-check".to_string(),
                shard_index: 0,
                total_shards: 2,
                vu_start: 0,
                vu_end: 5,
                status: "Running".to_string(),
                target_worker_id: Some("w-avail".to_string()),
                worker_id: Some("w-avail".to_string()),
                manager_id: Some("mgr-leader".to_string()),
                lease_expires_at: Some(now + ChronoDuration::seconds(25)),
                error_message: None,
                created_at: now,
                started_at: Some(now),
                completed_at: None,
                updated_at: now,
                shard_epoch: 1,
                reassignment_count: 0,
                reassigned_from_worker_id: None,
                requeue_deadline_at: None,
                is_elastic: false,
            },
            RunShardRecord {
                shard_id: "shard-b".to_string(),
                run_id: "run-shards-check".to_string(),
                shard_index: 1,
                total_shards: 2,
                vu_start: 5,
                vu_end: 10,
                status: "Queued".to_string(),
                target_worker_id: Some("w-busy".to_string()),
                worker_id: None,
                manager_id: None,
                lease_expires_at: None,
                error_message: None,
                created_at: now,
                started_at: None,
                completed_at: None,
                updated_at: now,
                shard_epoch: 1,
                reassignment_count: 0,
                reassigned_from_worker_id: None,
                requeue_deadline_at: None,
                is_elastic: false,
            },
        ])
        .await
        .unwrap();

    let queued_run_json = json!({
        "run_id": "run-queued-fifo",
        "namespace": "cluster/queue",
        "config": { "env": "default", "virtual_users": 10 },
        "metadata": { "submitted_at": now.to_rfc3339() }
    })
    .to_string();
    store
        .store_run_async("run-queued-fifo", &queued_run_json)
        .await
        .unwrap();
    store
        .enqueue_run_with_state("run-queued-fifo", now)
        .await
        .unwrap();

    // Seed an expired shard on a lost run so reap_once increments atlasuri_lost_shards_total
    let lost_plan = atlasuri::engine::compiler::Compiler::compile(
        &atlasuri::dsl::dsl_parser::TestPlan::from_yaml_str(
            r#"
test: cluster.lost
config:
  virtual_users: 2
  resilience:
    failover_enabled: false
scenario:
  - name: ping
    protocol: https
    endpoint: https://example.test/ping
    method: GET
"#,
        )
        .unwrap(),
    )
    .unwrap();
    let mut lost_val = serde_json::to_value(&lost_plan).unwrap();
    lost_val["run_id"] = json!("run-lost-shard");
    lost_val["namespace"] = json!("cluster/lost");
    let lost_run_json = lost_val.to_string();
    store
        .store_run_async("run-lost-shard", &lost_run_json)
        .await
        .unwrap();
    store
        .set_run_state_async("run-lost-shard", "\"Running\"")
        .await
        .unwrap();
    store
        .create_shards(&[RunShardRecord {
            shard_id: "shard-expired".to_string(),
            run_id: "run-lost-shard".to_string(),
            shard_index: 0,
            total_shards: 1,
            vu_start: 0,
            vu_end: 2,
            status: "Running".to_string(),
            target_worker_id: Some("w-off".to_string()),
            worker_id: Some("w-off".to_string()),
            manager_id: Some("mgr-2".to_string()),
            lease_expires_at: Some(now - ChronoDuration::seconds(5)),
            error_message: None,
            created_at: now - ChronoDuration::seconds(40),
            started_at: Some(now - ChronoDuration::seconds(35)),
            completed_at: None,
            updated_at: now - ChronoDuration::seconds(35),
            shard_epoch: 1,
            reassignment_count: 0,
            reassigned_from_worker_id: None,
            requeue_deadline_at: None,
            is_elastic: false,
        }])
        .await
        .unwrap();

    let coord = ClusterCoordinator::new(
        Arc::clone(&store),
        "mgr-leader".to_string(),
        "mgr-1.local".to_string(),
        "http://127.0.0.1:8080".to_string(),
        "http://127.0.0.1:50051".to_string(),
        true,
    )
    .with_prometheus(Arc::clone(&prometheus));
    let reap = coord.reap_once(now).await.unwrap();
    assert_eq!(reap.shards_reaped, 1);

    let testcases = Arc::new(SledTestCaseStore::new(Arc::clone(&store)));
    let limiter = Arc::new(RunLimiter::new(10, 500));
    let state = web::Data::new(AppState {
        status: Arc::new(RwLock::new(SystemStatus {
            atlasuri_core: "Active".to_string(),
            storage_backend: "sqlite".to_string(),
            storage_status: "Healthy".to_string(),
            cluster_mode: "manager_only".to_string(),
            managers_online: 0,
            workers_online: 0,
            sled_store: "Green".to_string(),
            postgres_store: "Disabled (SQLite)".to_string(),
            mcp_server: "Disabled".to_string(),
            uptime_seconds: 12,
            version: env!("CARGO_PKG_VERSION").to_string(),
            live_stats_interval: "1m".to_string(),
        })),
        metrics_history: Arc::new(RwLock::new(VecDeque::new())),
        feed_store: Arc::new(
            atlasuri::engine::feed_store::FeedStore::from_env(store.data_dir()).unwrap(),
        ),
        store: Arc::clone(&store),
        profiles: Arc::clone(&profiles),
        testcases: Arc::clone(&testcases),
        limiter: Arc::clone(&limiter),
        auth: Arc::new(ServerAuthConfig::disabled()),
        prometheus: Arc::clone(&prometheus),
        retention_ttl: None,
        retention_max_runs: None,
        distributed_dispatch: false,
        run_runtime: atlasuri::engine::manager::multi_thread_runtime_handle(),
        live_stats_interval: atlasuri::engine::config::LiveStatsInterval::OneMinute,
        live_registry: Arc::new(atlasuri::metrics::LiveRunRegistry::new()),
    });
    let app =
        test::init_service(App::new().app_data(state).configure(configure_admin_routes)).await;

    // 1. GET /api/v1/cluster/topology
    let topo_resp = test::call_service(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/cluster/topology")
            .to_request(),
    )
    .await;
    assert_eq!(topo_resp.status(), actix_web::http::StatusCode::OK);
    let topo: Value = test::read_body_json(topo_resp).await;
    assert_eq!(topo["summary"]["managers_online"], 2);
    assert_eq!(topo["summary"]["workers_online"], 3);
    assert_eq!(topo["summary"]["queued_runs"], 1);
    assert_eq!(topo["summary"]["queued_vus"], 10);
    assert_eq!(topo["summary"]["active_shards"], 2);

    let managers = topo["managers"].as_array().unwrap();
    let mgr_leader = managers
        .iter()
        .find(|m| m["manager_id"] == "mgr-leader")
        .unwrap();
    let mgr_2 = managers
        .iter()
        .find(|m| m["manager_id"] == "mgr-2")
        .unwrap();
    assert_eq!(
        mgr_leader["workers"]
            .as_array()
            .unwrap()
            .iter()
            .find(|w| w["worker_id"] == "w-avail")
            .unwrap()["availability_state"],
        "available"
    );
    assert_eq!(
        mgr_leader["workers"]
            .as_array()
            .unwrap()
            .iter()
            .find(|w| w["worker_id"] == "w-busy")
            .unwrap()["availability_state"],
        "busy"
    );
    assert_eq!(
        mgr_2["workers"]
            .as_array()
            .unwrap()
            .iter()
            .find(|w| w["worker_id"] == "w-sat")
            .unwrap()["availability_state"],
        "saturated"
    );
    assert_eq!(
        mgr_2["workers"]
            .as_array()
            .unwrap()
            .iter()
            .find(|w| w["worker_id"] == "w-off")
            .unwrap()["availability_state"],
        "offline"
    );
    let orphan = topo["unassigned_workers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|w| w["worker_id"] == "w-orphan")
        .unwrap();
    assert_eq!(orphan["availability_state"], "offline");

    // 2. GET /api/v1/tests/runs/{run_id}/shards (200 for existing run, 404 for unknown)
    let shards_resp = test::call_service(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/tests/runs/run-shards-check/shards")
            .to_request(),
    )
    .await;
    assert_eq!(shards_resp.status(), actix_web::http::StatusCode::OK);
    let shards_json: Vec<Value> = test::read_body_json(shards_resp).await;
    assert_eq!(shards_json.len(), 2);
    assert_eq!(shards_json[0]["vu_start"], 0);
    assert_eq!(shards_json[0]["vu_end"], 5);

    let missing_resp = test::call_service(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/tests/runs/no-such-run/shards")
            .to_request(),
    )
    .await;
    assert_eq!(
        missing_resp.status(),
        actix_web::http::StatusCode::NOT_FOUND
    );

    // 3. GET /api/status
    let status_resp = test::call_service(
        &app,
        test::TestRequest::get().uri("/api/status").to_request(),
    )
    .await;
    assert_eq!(status_resp.status(), actix_web::http::StatusCode::OK);
    let status_json: Value = test::read_body_json(status_resp).await;
    assert_eq!(status_json["storage_backend"], "sqlite");
    assert_eq!(status_json["cluster_mode"], "manager_only");
    assert_eq!(status_json["managers_online"], 2);
    assert_eq!(status_json["workers_online"], 3);

    // 4. GET /metrics exports all cluster gauges and lost shard counter
    let metrics_resp =
        test::call_service(&app, test::TestRequest::get().uri("/metrics").to_request()).await;
    assert_eq!(metrics_resp.status(), actix_web::http::StatusCode::OK);
    let metrics_body = String::from_utf8(test::read_body(metrics_resp).await.to_vec()).unwrap();
    assert!(metrics_body.contains("atlasuri_managers_online 2"));
    assert!(metrics_body.contains("atlasuri_workers_online 3"));
    assert!(metrics_body.contains("atlasuri_cluster_vu_capacity 60"));
    assert!(metrics_body.contains("atlasuri_cluster_active_vus 17"));
    assert!(metrics_body.contains("atlasuri_queued_runs 1"));
    assert!(metrics_body.contains("atlasuri_queued_vus 10"));
    assert!(metrics_body.contains("atlasuri_lost_shards_total 1"));

    // 5. MCP get_cluster_status
    let mcp = McpBackend::Embedded {
        store,
        profiles,
        testcases,
        limiter,
        prometheus: Some(prometheus),
    };
    let mcp_out: Value =
        serde_json::from_str(&mcp.handle_tool("get_cluster_status", &HashMap::new()).await)
            .unwrap();
    assert_eq!(mcp_out["summary"]["managers_online"], 2);
    assert_eq!(mcp_out["summary"]["workers_online"], 3);
}
