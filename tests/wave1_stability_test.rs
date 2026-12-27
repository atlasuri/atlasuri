use actix_web::{
    App, HttpRequest, HttpResponse, HttpServer, cookie::Cookie, middleware::from_fn, web,
};
use atlasuri::admin::auth::{ServerAuthConfig, server_auth_middleware};
use atlasuri::admin::metrics::{PrometheusMetrics, http_metrics_middleware};
use atlasuri::admin::server::{
    AppState, RunLimiter, SystemMetricSnapshot, SystemStatus, configure_admin_routes,
};
use atlasuri::cli::parser::{Cli, Commands};
use atlasuri::cluster::coordinator::ClusterCoordinator;
use atlasuri::cluster::manager_grpc::{
    ManagerGrpcService, enqueue_distributed_run, serve_manager_grpc,
};
use atlasuri::cluster::placement::NodeLiveness;
use atlasuri::cluster::proto::{ClusterServiceClient, HeartbeatAndReportRequest};
use atlasuri::cluster::topology::build_cluster_topology;
use atlasuri::cluster::worker_agent::{WorkerAgent, WorkerAgentConfig};
use atlasuri::cluster::{LEASE_DISPATCHER, LEASE_SCHEDULER};
use atlasuri::dsl::dsl_parser::{Step, TestPlan};
use atlasuri::engine::compiler::{Compiler, prepare_execution_plan};
use atlasuri::engine::config::{
    DEFAULT_DB_MAX_CONNECTIONS, DEFAULT_SQLITE_MAX_CONNECTIONS, LiveStatsInterval,
    MAX_DB_MAX_CONNECTIONS_CAP, StorageConfig, validate_db_max_connections,
};
use atlasuri::engine::context::{VuContext, build_http_client};
use atlasuri::engine::feed_store::FeedStore;
use atlasuri::engine::manager::RunManager;
use atlasuri::engine::pool::{PoolManager, PoolScope, http_client_cache_key};
use atlasuri::engine::protocol::{HttpExecutor, ProtocolExecutor};
use atlasuri::engine::state::{RunState, StepResult, StepStatus};
use atlasuri::engine::storage::{ControlPlaneStore, SqlStore, StorageBackendKind};
use atlasuri::metrics::LiveRunRegistry;
use atlasuri::profiles::{
    HttpCookieMode, PoolConfig, ProfileRegistry, SledProfileStore, StoredProfile, TlsProfile,
};
use atlasuri::testcases::store::SledTestCaseStore;
use chrono::Utc;
use clap::Parser;
use serde_json::{Value, json};
use std::collections::{HashSet, VecDeque};
use std::net::TcpListener;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tempfile::{TempDir, tempdir};
use tokio::sync::RwLock;
use tokio::time::{Duration, sleep};
use tokio_util::sync::CancellationToken;

fn build_admin_state(cfg: StorageConfig) -> (web::Data<AppState>, Arc<SqlStore>, TempDir) {
    let dir = tempdir().unwrap();
    let cfg = StorageConfig {
        data_dir: dir.path().to_path_buf(),
        ..cfg
    };
    let store = Arc::new(SqlStore::new(&cfg).unwrap());
    let feed_store = Arc::new(FeedStore::from_env(store.data_dir()).unwrap());
    let profiles = Arc::new(SledProfileStore::new(Arc::clone(&store)).unwrap());
    let testcases = Arc::new(SledTestCaseStore::new(Arc::clone(&store)));
    let limiter = Arc::new(RunLimiter::new(10, 500));
    let prometheus = Arc::new(PrometheusMetrics::new());
    let (pool_total, pool_idle) = store.pool_stats();
    prometheus.set_db_pool_metrics(store.max_connections(), pool_total, pool_idle);
    let state = web::Data::new(AppState {
        status: Arc::new(RwLock::new(SystemStatus {
            atlasuri_core: "Active".to_string(),
            storage_backend: "sqlite".to_string(),
            storage_status: "Healthy".to_string(),
            cluster_mode: "standalone".to_string(),
            managers_online: 1,
            workers_online: 1,
            sled_store: "Green".to_string(),
            postgres_store: "Disabled (SQLite)".to_string(),
            mcp_server: "Disabled".to_string(),
            uptime_seconds: 1,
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
        prometheus,
        retention_ttl: cfg.retention_ttl,
        retention_max_runs: cfg.retention_max_runs,
        distributed_dispatch: false,
        run_runtime: atlasuri::engine::manager::multi_thread_runtime_handle(),
        live_stats_interval: LiveStatsInterval::OneMinute,
        live_registry: Arc::new(LiveRunRegistry::new()),
    });
    (state, store, dir)
}

async fn start_admin_http(state: web::Data<AppState>) -> (String, actix_web::dev::ServerHandle) {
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

fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

fn make_http_step(name: &str, endpoint: &str, isolated_client: Option<bool>) -> Step {
    Step {
        name: name.to_string(),
        description: None,
        protocol: Some("http".to_string()),
        endpoint: Some(endpoint.to_string()),
        path: None,
        auth_profile: None,
        tls_profile: None,
        method: Some("GET".to_string()),
        headers: None,
        params: None,
        body: None,
        expected_status: None,
        expect_response: None,
        fail_on_http_error: None,
        isolated_client,
        topic: None,
        message: None,
        mode: None,
        observe: None,
        expect: None,
        within: None,
        service: None,
        metadata: None,
        proto: None,
        proto_includes: None,
        descriptor_set: None,
        tls: None,
        ldap: None,
        flight: None,
        cosmos: None,
        solr: None,
        postgres: None,
        cassandra: None,
        connection: None,
        query: None,
        r#async: None,
        validate: None,
        on_success: None,
        on_failure: None,
        parallel: None,
        loop_config: None,
        do_steps: None,
        wait_for: None,
        timeout: None,
        think_time: None,
        on_timeout: None,
        retry: None,
        extract: None,
        track_metric: None,
        script: None,
        runtime: None,
        transform: None,
        use_module: None,
        with: None,
        outputs_to: None,
        mock: None,
        delay: None,
        poll: None,
    }
}

// =============================================================================
// #58: Configurable PostgreSQL / SQL Storage Pool Size
// =============================================================================

#[test]
fn test_58_cli_flag_and_validation_boundaries() {
    let cli = Cli::try_parse_from(["atlasuri", "server", "--db-max-connections", "10"]).unwrap();
    match cli.command {
        Commands::Server {
            db_max_connections, ..
        } => assert_eq!(db_max_connections, Some(10)),
        other => panic!("unexpected command parsed: {other:?}"),
    }

    assert!(validate_db_max_connections(0).is_err());
    assert!(validate_db_max_connections(1).is_ok());
    assert!(validate_db_max_connections(DEFAULT_DB_MAX_CONNECTIONS).is_ok());
    assert!(validate_db_max_connections(MAX_DB_MAX_CONNECTIONS_CAP).is_ok());
    assert!(validate_db_max_connections(MAX_DB_MAX_CONNECTIONS_CAP + 1).is_err());

    // Real binary fails loudly when ATLASURI_DB_MAX_CONNECTIONS=0
    let dir = tempdir().unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_atlasuri"))
        .args([
            "server",
            "--no-mcp",
            "--host",
            "127.0.0.1",
            "--port",
            &free_port().to_string(),
            "--grpc-port",
            &free_port().to_string(),
            "--data-dir",
            dir.path().to_str().unwrap(),
        ])
        .env("ATLASURI_DB_MAX_CONNECTIONS", "0")
        .output()
        .expect("run atlasuri binary with invalid ATLASURI_DB_MAX_CONNECTIONS");
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("ATLASURI_DB_MAX_CONNECTIONS"),
        "expected loud startup error mentioning ATLASURI_DB_MAX_CONNECTIONS, got: {stderr}"
    );
}

#[tokio::test]
async fn test_58_storage_pool_rest_api_persistence_and_metrics() {
    // 1. Default SQLite pool vs explicit override
    let dir_override = tempdir().unwrap();
    let override_store = SqlStore::connect(&StorageConfig {
        data_dir: dir_override.path().to_path_buf(),
        db_max_connections: 5,
        db_max_connections_override: true,
        ..Default::default()
    })
    .await
    .unwrap();
    assert_eq!(override_store.backend_kind(), StorageBackendKind::Sqlite);
    assert_eq!(override_store.max_connections(), 5);
    assert!(override_store.db_max_connections_override());
    assert_eq!(override_store.db_max_connections_source(), "cli_or_env");

    // 2. REST API GET/PUT /api/v1/admin/settings/storage + Prometheus gauges
    let (state, _store, _dir) = build_admin_state(StorageConfig::default());
    let (base_url, handle) = start_admin_http(state).await;
    let client = build_http_client(false);

    let initial: Value = client
        .get(format!("{base_url}/api/v1/admin/settings/storage"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(initial["backend"], "SQLite");
    assert_eq!(
        initial["active_max_connections"],
        DEFAULT_SQLITE_MAX_CONNECTIONS
    );
    assert_eq!(
        initial["configured_max_connections"],
        DEFAULT_SQLITE_MAX_CONNECTIONS
    );
    assert_eq!(initial["restart_required"], false);
    assert_eq!(initial["source"], "default");
    assert!(initial["pool_size"].as_u64().unwrap() >= 1);

    // Invalid boundary values return 400 Bad Request
    for bad in [0u32, MAX_DB_MAX_CONNECTIONS_CAP + 1] {
        let resp = client
            .put(format!("{base_url}/api/v1/admin/settings/storage"))
            .json(&json!({ "db_max_connections": bad }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status().as_u16(), 400);
        let body: Value = resp.json().await.unwrap();
        assert_eq!(body["code"], "invalid_storage_pool_settings");
    }

    // Valid update persists to server_settings and sets restart_required=true
    let resp = client
        .put(format!("{base_url}/api/v1/admin/settings/storage"))
        .json(&json!({ "db_max_connections": 12 }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status().as_u16(), 200);
    let updated: Value = resp.json().await.unwrap();
    assert_eq!(updated["active_max_connections"], 8);
    assert_eq!(updated["configured_max_connections"], 12);
    assert_eq!(updated["restart_required"], true);
    assert_eq!(updated["source"], "persisted_pending_restart");

    let reloaded: Value = client
        .get(format!("{base_url}/api/v1/admin/settings/storage"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(reloaded["configured_max_connections"], 12);
    assert_eq!(reloaded["restart_required"], true);

    let metrics_text = client
        .get(format!("{base_url}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(metrics_text.contains("atlasuri_db_pool_max_connections 8"));
    assert!(metrics_text.contains("atlasuri_db_pool_connections_total "));
    assert!(metrics_text.contains("atlasuri_db_pool_connections_idle "));

    handle.stop(true).await;
}

// =============================================================================
// #56: Graceful SIGTERM Node Deregistration
// =============================================================================

#[tokio::test]
async fn test_56_manager_deregister_self_immediate_offline_and_lease_handoff() {
    let dir = tempdir().unwrap();
    let store = Arc::new(
        SqlStore::new(&StorageConfig {
            data_dir: dir.path().to_path_buf(),
            ..Default::default()
        })
        .unwrap(),
    );
    let now = Utc::now();

    let coord1 = ClusterCoordinator::new(
        Arc::clone(&store),
        "mgr-rolling-1".to_string(),
        "mgr-1.local".to_string(),
        "http://127.0.0.1:8080".to_string(),
        "http://127.0.0.1:50051".to_string(),
        true,
    );
    let coord2 = ClusterCoordinator::new(
        Arc::clone(&store),
        "mgr-rolling-2".to_string(),
        "mgr-2.local".to_string(),
        "http://127.0.0.1:8082".to_string(),
        "http://127.0.0.1:50052".to_string(),
        true,
    );

    coord1.heartbeat_manager_once(1.0, 64.0, now).await.unwrap();
    coord2.heartbeat_manager_once(1.0, 64.0, now).await.unwrap();
    assert!(
        store
            .try_acquire_lease(LEASE_SCHEDULER, "mgr-rolling-1", 15, now)
            .await
            .unwrap()
    );
    assert!(
        store
            .try_acquire_lease(LEASE_DISPATCHER, "mgr-rolling-1", 15, now)
            .await
            .unwrap()
    );
    assert!(
        !store
            .try_acquire_lease(LEASE_SCHEDULER, "mgr-rolling-2", 15, now)
            .await
            .unwrap()
    );

    let topo_before = build_cluster_topology(&store, now).await.unwrap();
    assert_eq!(topo_before.summary.managers_online, 2);

    // Graceful deregistration marks mgr-1 Offline and releases leases at the exact same timestamp `now`.
    coord1.deregister_self(now).await.unwrap();

    let topo_after = build_cluster_topology(&store, now).await.unwrap();
    assert_eq!(topo_after.summary.managers_online, 1);
    let m1 = topo_after
        .managers
        .iter()
        .find(|m| m.manager_id == "mgr-rolling-1")
        .unwrap();
    assert_eq!(m1.liveness, NodeLiveness::Offline);
    assert_eq!(m1.status, "Offline");

    assert!(
        store
            .try_acquire_lease(LEASE_SCHEDULER, "mgr-rolling-2", 15, now)
            .await
            .unwrap(),
        "mgr-2 must acquire scheduler lease immediately after mgr-1 deregisters"
    );
    assert!(
        store
            .try_acquire_lease(LEASE_DISPATCHER, "mgr-rolling-2", 15, now)
            .await
            .unwrap(),
        "mgr-2 must acquire dispatcher lease immediately after mgr-1 deregisters"
    );
}

#[tokio::test]
async fn test_56_worker_graceful_deregister_non_resurrection_and_queued_shard_handoff() {
    let dir = tempdir().unwrap();
    let store = Arc::new(
        SqlStore::new(&StorageConfig {
            data_dir: dir.path().to_path_buf(),
            ..Default::default()
        })
        .unwrap(),
    );
    let profiles = Arc::new(SledProfileStore::new(Arc::clone(&store)).unwrap());

    // Local mock HTTP SUT so the handed-off shard executes real HTTP wire traffic.
    let sut_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let sut_port = sut_listener.local_addr().unwrap().port();
    let sut_server = HttpServer::new(move || {
        App::new().route(
            "/ping",
            web::get().to(|| async { HttpResponse::Ok().json(json!({ "ok": true })) }),
        )
    })
    .listen(sut_listener)
    .unwrap()
    .run();
    let sut_handle = sut_server.handle();
    tokio::spawn(sut_server);

    let grpc_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc_port = grpc_listener.local_addr().unwrap().port();
    let grpc_url = format!("http://127.0.0.1:{grpc_port}");
    let coord = ClusterCoordinator::new(
        Arc::clone(&store),
        "mgr-handoff".to_string(),
        "localhost".to_string(),
        "http://127.0.0.1:8080".to_string(),
        grpc_url.clone(),
        true,
    );
    coord
        .heartbeat_manager_once(1.0, 64.0, Utc::now())
        .await
        .unwrap();
    let grpc_cancel = CancellationToken::new();
    let service = ManagerGrpcService::new(
        Arc::clone(&store),
        Arc::clone(&profiles),
        coord.clone(),
        Some("tok-56".to_string()),
        None,
    );
    let grpc_cancel_srv = grpc_cancel.clone();
    tokio::spawn(async move {
        let _ = serve_manager_grpc(grpc_listener, service, grpc_cancel_srv).await;
    });

    let spawn_worker = |id: &str, cancel: CancellationToken| {
        let mut cfg = WorkerAgentConfig::remote_default(grpc_url.clone(), 10);
        cfg.worker_id = id.to_string();
        cfg.worker_token = Some("tok-56".to_string());
        cfg.heartbeat_interval = Duration::from_millis(200);
        cfg.poll_interval = Duration::from_millis(50);
        cfg.resource_override = Some(Arc::new(|| (10.0, 100.0, 1000.0)));
        tokio::spawn(async move { WorkerAgent::new(cfg).run(cancel).await })
    };

    let w1_cancel = CancellationToken::new();
    let w2_cancel = CancellationToken::new();
    let w1_handle = spawn_worker("w-roll-1", w1_cancel.clone());
    let _w2_handle = spawn_worker("w-roll-2", w2_cancel.clone());

    for _ in 0..100 {
        let topo = build_cluster_topology(&store, Utc::now()).await.unwrap();
        if topo.summary.workers_online == 2 {
            break;
        }
        sleep(Duration::from_millis(30)).await;
    }
    assert_eq!(
        build_cluster_topology(&store, Utc::now())
            .await
            .unwrap()
            .summary
            .workers_online,
        2
    );

    // Enqueue a run whose Queued shard has soft affinity to w-roll-1, then immediately
    // cancel w-roll-1 (simulating SIGTERM) before w-roll-1 claims it.
    let yaml = format!(
        r#"
test: cluster.sigterm_handoff
config:
  mock_strategy: disabled
  virtual_users: 4
scenario:
  - name: ping_sut
    protocol: http
    endpoint: "http://127.0.0.1:{sut_port}/ping"
    validate:
      - response.status == 200
"#
    );
    let registry = Arc::new(ProfileRegistry::new(Some(Arc::clone(&profiles)), None));
    let (_tp, exec_plan, resolved_vars) = prepare_execution_plan(&yaml, None, None, &registry)
        .await
        .unwrap();
    let run_id = exec_plan.run_id.clone();
    enqueue_distributed_run(&store, &exec_plan, &resolved_vars, &yaml, Utc::now())
        .await
        .unwrap();

    // Manually seed a Queued shard pinned to w-roll-1 via transition_queued_run_to_pending_with_shards
    // so w-roll-1 deregistration is guaranteed to clear target_worker_id.
    let now = Utc::now();
    let shard = atlasuri::engine::storage::RunShardRecord {
        shard_id: uuid::Uuid::new_v4().to_string(),
        run_id: run_id.clone(),
        shard_index: 0,
        total_shards: 1,
        vu_start: 0,
        vu_end: 4,
        status: "Queued".to_string(),
        target_worker_id: Some("w-roll-1".to_string()),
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
    };
    assert!(
        store
            .transition_queued_run_to_pending_with_shards(&run_id, &[shard], now)
            .await
            .unwrap()
    );

    // Simulate SIGTERM on w-roll-1 and confirm sub-second Offline transition.
    w1_cancel.cancel();
    tokio::time::timeout(Duration::from_secs(2), w1_handle)
        .await
        .expect("w-roll-1 must exit within 2s")
        .unwrap()
        .unwrap();

    let topo_after = build_cluster_topology(&store, Utc::now()).await.unwrap();
    assert_eq!(topo_after.summary.workers_online, 1);
    let w1 = store
        .list_workers()
        .await
        .unwrap()
        .into_iter()
        .find(|w| w.worker_id == "w-roll-1")
        .unwrap();
    assert_eq!(w1.status, "Offline");
    assert!(!w1.accepting_work);
    assert_eq!(w1.effective_available_vus, 0);

    // Send a stale late HeartbeatAndReport from w-roll-1; it must NOT resurrect w-roll-1.
    let ep = tonic::transport::Endpoint::from_shared(grpc_url.clone())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let stale_client = ClusterServiceClient::new(ep).with_worker_token(Some("tok-56".to_string()));
    stale_client
        .heartbeat_and_report(HeartbeatAndReportRequest {
            worker_id: "w-roll-1".to_string(),
            active_vus: 0,
            available_vus: 10,
            active_shards: 0,
            cpu_pct: 5.0,
            mem_used_mb: 100.0,
            mem_total_mb: 1000.0,
            mem_pct: 10.0,
            accepting_work: true,
            active_shard_ids: Vec::new(),
            metric_buckets: Vec::new(),
            step_traces: Vec::new(),
            feed_metrics: None,
            shard_live_states: Vec::new(),
        })
        .await
        .unwrap();
    let w1_after_stale = store
        .list_workers()
        .await
        .unwrap()
        .into_iter()
        .find(|w| w.worker_id == "w-roll-1")
        .unwrap();
    assert_eq!(
        w1_after_stale.status, "Offline",
        "stale late heartbeat must never resurrect an Offline worker"
    );

    // w-roll-2 must claim the released shard immediately (<2s, without 10s affinity timeout).
    let mut final_state = None;
    for _ in 0..80 {
        if let Some(raw) = store.get_run_state_async(&run_id).await.unwrap()
            && let Ok(st) = serde_json::from_str::<RunState>(&raw)
            && matches!(st, RunState::Completed | RunState::Failed(_))
        {
            final_state = Some(st);
            break;
        }
        sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(final_state, Some(RunState::Completed));

    w2_cancel.cancel();
    grpc_cancel.cancel();
    sut_handle.stop(true).await;
}

#[cfg(unix)]
#[tokio::test]
async fn test_56_real_os_sigterm_server_deregisters_manager_and_embedded_worker() {
    let dir = tempdir().unwrap();
    let http_port = free_port();
    let grpc_port = free_port();

    let mut child = Command::new(env!("CARGO_BIN_EXE_atlasuri"))
        .args([
            "server",
            "--host",
            "127.0.0.1",
            "--port",
            &http_port.to_string(),
            "--grpc-port",
            &grpc_port.to_string(),
            "--no-mcp",
            "--data-dir",
            dir.path().to_str().unwrap(),
            "--manager-id",
            "sigterm-test-mgr",
            "--db-max-connections",
            "6",
        ])
        .env_remove("DATABASE_URL")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn atlasuri server binary");

    let client = build_http_client(false);
    let mut ready = false;
    for _ in 0..100 {
        if let Ok(resp) = client
            .get(format!(
                "http://127.0.0.1:{http_port}/api/v1/cluster/topology"
            ))
            .send()
            .await
            && resp.status().is_success()
            && let Ok(topo) = resp.json::<Value>().await
            && topo["summary"]["managers_online"] == 1
            && topo["summary"]["workers_online"] == 1
        {
            ready = true;
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    if !ready {
        let _ = child.kill();
        panic!("atlasuri server failed to become ready with online manager + embedded worker");
    }

    // Send real OS SIGTERM via /bin/kill (zero unsafe code).
    let pid = child.id().to_string();
    let kill_status = Command::new("/bin/kill")
        .args(["-TERM", &pid])
        .status()
        .expect("invoke /bin/kill -TERM");
    assert!(kill_status.success());

    let mut exited = None;
    for _ in 0..50 {
        if let Some(status) = child.try_wait().unwrap() {
            exited = Some(status);
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    let exit_status = match exited {
        Some(st) => st,
        None => {
            let _ = child.kill();
            let out = child.wait_with_output().ok();
            let stdout_str = out
                .as_ref()
                .map(|o| String::from_utf8_lossy(&o.stdout).into_owned())
                .unwrap_or_default();
            let stderr_str = out
                .as_ref()
                .map(|o| String::from_utf8_lossy(&o.stderr).into_owned())
                .unwrap_or_default();
            panic!(
                "atlasuri server did not exit cleanly within 5s after SIGTERM\nstdout:\n{stdout_str}\nstderr:\n{stderr_str}"
            );
        }
    };
    assert!(
        exit_status.success(),
        "expected clean exit after SIGTERM, got {exit_status:?}"
    );

    // Inspect SQLite directly: both manager and embedded worker must be Offline immediately.
    let store = SqlStore::new(&StorageConfig {
        data_dir: dir.path().to_path_buf(),
        ..Default::default()
    })
    .unwrap();
    let topo = build_cluster_topology(&store, Utc::now()).await.unwrap();
    assert_eq!(topo.summary.managers_online, 0);
    assert_eq!(topo.summary.workers_online, 0);

    let mgr = store
        .list_managers()
        .await
        .unwrap()
        .into_iter()
        .find(|m| m.manager_id == "sigterm-test-mgr")
        .unwrap();
    assert_eq!(mgr.status, "Offline");
    assert!(!mgr.is_scheduler_leader);

    let worker = store
        .list_workers()
        .await
        .unwrap()
        .into_iter()
        .find(|w| w.worker_id == "sigterm-test-mgr-embedded")
        .unwrap();
    assert_eq!(worker.status, "Offline");
    assert!(!worker.accepting_work);
}

// =============================================================================
// #57: Default Worker-Shared reqwest::Client Pool for HTTP Steps
// =============================================================================

#[tokio::test]
async fn test_57_shared_http_client_default_with_per_vu_cookie_isolation_and_redirects() {
    let seen_auth_headers = Arc::new(Mutex::new(Vec::<String>::new()));
    let seen_auth_clone = Arc::clone(&seen_auth_headers);

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = HttpServer::new(move || {
        let auth_log = Arc::clone(&seen_auth_clone);
        App::new()
            .route(
                "/set-cookie",
                web::get().to(move |req: HttpRequest| async move {
                    let id = req
                        .query_string()
                        .strip_prefix("id=")
                        .unwrap_or("missing")
                        .to_string();
                    HttpResponse::Found()
                        .cookie(Cookie::build("sid", format!("vu-{id}")).path("/").finish())
                        .insert_header(("Location", "/whoami"))
                        .finish()
                }),
            )
            .route(
                "/whoami",
                web::get().to(move |req: HttpRequest| {
                    let auth_log = Arc::clone(&auth_log);
                    async move {
                        let cookie_val = req
                            .headers()
                            .get("cookie")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_string();
                        if let Some(auth) = req
                            .headers()
                            .get("authorization")
                            .and_then(|v| v.to_str().ok())
                        {
                            auth_log.lock().unwrap().push(auth.to_string());
                        }
                        let expected_sid =
                            cookie_val.strip_prefix("sid=").unwrap_or("").to_string();
                        HttpResponse::Ok()
                            .json(json!({ "cookie": cookie_val, "sid": expected_sid }))
                    }
                }),
            )
    })
    .listen(listener)
    .unwrap()
    .run();
    let server_handle = server.handle();
    tokio::spawn(server);

    // 1. Direct PoolManager shared client verification across 10 VUs with bare `endpoint:`
    let pm = Arc::new(PoolManager::new(
        PoolScope::PerRun,
        "default".to_string(),
        Arc::new(ProfileRegistry::empty()),
    ));
    assert_eq!(pm.shared_http_client_count(), 0);
    let step = make_http_step(
        "bare_endpoint",
        &format!("http://127.0.0.1:{port}/whoami"),
        None,
    );

    let mut handles = Vec::new();
    for vu in 0..10u32 {
        let pm_c = Arc::clone(&pm);
        let step_c = step.clone();
        handles.push(tokio::spawn(async move {
            let mut ctx = VuContext::new("run-shared-1".to_string(), vu);
            ctx.pool_manager = Some(pm_c);
            let resp = HttpExecutor.execute(&step_c, &mut ctx).await.unwrap();
            assert_eq!(resp.status_code, 200);
            assert!(
                ctx.clients.http.is_none(),
                "shared mode must not allocate per-VU ctx.clients.http"
            );
        }));
    }
    for h in handles {
        h.await.unwrap();
    }
    assert_eq!(
        pm.shared_http_client_count(),
        1,
        "all 10 VUs must share exactly 1 reqwest::Client in PoolManager"
    );

    // 2. Full 20-VU RunManager runtime test with 302 redirect Set-Cookie + strict secret redaction
    let dir = tempdir().unwrap();
    let store = Arc::new(
        SqlStore::new(&StorageConfig {
            data_dir: dir.path().to_path_buf(),
            ..Default::default()
        })
        .unwrap(),
    );
    let yaml = format!(
        r#"
test: http.shared_pool_cookie_isolation
config:
  mock_strategy: disabled
  strict_variables: true
  trace_mode: full
  virtual_users: 20
scenario:
  - name: login_redirect_cookie
    protocol: http
    endpoint: "http://127.0.0.1:{port}/set-cookie"
    params:
      id: "${{$faker.uuid()}}"
    headers:
      Authorization: "Bearer super-secret-wave1-token"
    extract:
      expected_sid: json.cookie
    validate:
      - response.status == 200
  - name: follow_up_cookie_check
    protocol: http
    endpoint: "http://127.0.0.1:{port}/whoami"
    extract:
      echoed_session: json.cookie
      followup_cookie: json.cookie
    validate:
      - response.status == 200
      - json.cookie == "${{expected_sid}}"
"#
    );
    let plan = TestPlan::from_yaml_str(&yaml).unwrap();
    let exec_plan = Compiler::compile(&plan).unwrap();
    let run_id = exec_plan.run_id.clone();
    store
        .store_run(&run_id, &serde_json::to_string(&exec_plan).unwrap())
        .unwrap();

    RunManager::new(exec_plan, Arc::clone(&store))
        .execute()
        .await
        .unwrap();

    let state: RunState =
        serde_json::from_str(&store.get_run_state(&run_id).unwrap().unwrap()).unwrap();
    assert_eq!(state, RunState::Completed);

    let results: Vec<StepResult> = store
        .get_run_results(&run_id)
        .unwrap()
        .into_iter()
        .map(|s| serde_json::from_str(&s).unwrap())
        .collect();
    assert_eq!(results.len(), 40);
    assert!(results.iter().all(|r| r.status == StepStatus::Success));

    // Verify zero cross-VU cookie leakage and full secret redaction in stored traces.
    let mut seen_cookies = HashSet::new();
    for vu in 0..20u32 {
        let r1 = results
            .iter()
            .find(|r| r.vu_id == vu && r.step_name == "login_redirect_cookie")
            .unwrap();
        let expected = r1.context_after.get("expected_sid").unwrap().clone();
        assert!(expected.starts_with("sid=vu-"));
        let r2 = results
            .iter()
            .find(|r| r.vu_id == vu && r.step_name == "follow_up_cookie_check")
            .unwrap();
        assert_eq!(
            r2.context_after.get("echoed_session").map(String::as_str),
            Some(expected.as_str()),
            "VU {vu} lost or leaked cookie"
        );
        assert_eq!(
            r2.context_after.get("followup_cookie").map(String::as_str),
            Some("[REDACTED]"),
            "sensitive cookie-named variable must be redacted in context_after"
        );
        seen_cookies.insert(expected);

        let req_trace = r1.request.as_ref().unwrap();
        assert_eq!(
            req_trace.headers.get("Authorization").map(String::as_str),
            Some("[REDACTED]")
        );
    }
    assert_eq!(seen_cookies.len(), 20);
    assert_eq!(
        seen_auth_headers.lock().unwrap().len(),
        20,
        "server must receive real Authorization header on wire across redirect"
    );

    server_handle.stop(true).await;
}

#[tokio::test]
async fn test_57_isolated_client_opt_in_and_cache_key_differentiation() {
    let conn_counter = Arc::new(AtomicUsize::new(0));
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let conn_counter_srv = Arc::clone(&conn_counter);
    let server = HttpServer::new(move || {
        let c = Arc::clone(&conn_counter_srv);
        App::new().route(
            "/ping",
            web::get().to(move || {
                c.fetch_add(1, Ordering::Relaxed);
                async { HttpResponse::Ok().json(json!({ "ok": true })) }
            }),
        )
    })
    .listen(listener)
    .unwrap()
    .run();
    let server_handle = server.handle();
    tokio::spawn(server);

    // 1. Parser & RunManager accept config.isolated_client and step.isolated_client without unknown keys.
    let dir = tempdir().unwrap();
    let store = Arc::new(
        SqlStore::new(&StorageConfig {
            data_dir: dir.path().to_path_buf(),
            ..Default::default()
        })
        .unwrap(),
    );
    let yaml = format!(
        r#"
test: http.isolated_client_opt_in
config:
  mock_strategy: disabled
  isolated_client: true
  virtual_users: 3
scenario:
  - name: step_config_isolated
    protocol: http
    endpoint: "http://127.0.0.1:{port}/ping"
    validate:
      - response.status == 200
  - name: step_override_shared
    protocol: http
    endpoint: "http://127.0.0.1:{port}/ping"
    isolated_client: false
    validate:
      - response.status == 200
"#
    );
    let plan = TestPlan::from_yaml_str(&yaml).unwrap();
    let exec_plan = Compiler::compile(&plan).unwrap();
    assert!(exec_plan.config.isolated_client);
    let run_id = exec_plan.run_id.clone();
    store
        .store_run(&run_id, &serde_json::to_string(&exec_plan).unwrap())
        .unwrap();
    RunManager::new(exec_plan, Arc::clone(&store))
        .execute()
        .await
        .unwrap();
    let state: RunState =
        serde_json::from_str(&store.get_run_state(&run_id).unwrap().unwrap()).unwrap();
    assert_eq!(state, RunState::Completed);

    // 2. Direct verification: isolated_client: true skips PoolManager shared cache and initializes ctx.clients.http
    let pm = Arc::new(PoolManager::new(
        PoolScope::PerRun,
        "default".to_string(),
        Arc::new(ProfileRegistry::empty()),
    ));
    let exec = HttpExecutor;
    let step = make_http_step(
        "isolated_step",
        &format!("http://127.0.0.1:{port}/ping"),
        Some(true),
    );
    let mut ctx = VuContext::new("run-isolated".to_string(), 0);
    ctx.pool_manager = Some(Arc::clone(&pm));
    let resp = exec.execute(&step, &mut ctx).await.unwrap();
    assert_eq!(resp.status_code, 200);
    assert_eq!(pm.shared_http_client_count(), 0);
    assert!(ctx.clients.http.is_some());

    // 3. Cache key differentiation across cookie_mode, TLS profile, and pool settings
    let k_per_vu = http_client_cache_key(None, None, None, HttpCookieMode::PerVu);
    let k_none = http_client_cache_key(None, None, None, HttpCookieMode::None);
    assert_ne!(k_per_vu, k_none);

    let tls = StoredProfile {
        name: "corp_ca".to_string(),
        env: "prod".to_string(),
        version: 2,
        updated_at: Utc::now(),
        spec: TlsProfile::default(),
    };
    let k_tls = http_client_cache_key(Some(&tls), None, None, HttpCookieMode::PerVu);
    assert_ne!(k_per_vu, k_tls);

    let pool_cfg = PoolConfig {
        max_idle_per_host: Some(32),
        ..Default::default()
    };
    let k_pool = http_client_cache_key(
        Some(&tls),
        Some(&pool_cfg),
        Some(Duration::from_secs(5)),
        HttpCookieMode::PerVu,
    );
    assert_ne!(k_tls, k_pool);

    assert!(conn_counter.load(Ordering::Relaxed) >= 7);
    server_handle.stop(true).await;
}
