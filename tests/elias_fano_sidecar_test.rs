use actix_web::{App, HttpResponse, HttpServer, test as actix_test, web};
use atlasuri::admin::auth::ServerAuthConfig;
use atlasuri::admin::metrics::PrometheusMetrics;
use atlasuri::admin::server::{
    AppState, RunLimiter, SystemMetricSnapshot, SystemStatus, configure_admin_routes,
};
use atlasuri::cluster::coordinator::ClusterCoordinator;
use atlasuri::cluster::manager_grpc::{
    ManagerGrpcService, enqueue_distributed_run_with_feed_store, serve_manager_grpc,
};
use atlasuri::cluster::worker_agent::{
    FailoverClusterClient, WorkerAgent, WorkerAgentConfig, WorkerFeedCache,
};
use atlasuri::dsl::dsl_parser::TestPlan;
use atlasuri::engine::compiler::{Compiler, prepare_execution_plan};
use atlasuri::engine::config::StorageConfig;
use atlasuri::engine::feed_store::{FeedBlobStore, FeedStore, FeedStoreError};
use atlasuri::engine::manager::RunManager;
use atlasuri::engine::mapped_data_source::{CsvParseOptions, MappedDataSource};
use atlasuri::engine::state::RunState;
use atlasuri::engine::storage::{ControlPlaneStore as _, SqlStore};
use atlasuri::mcp::server::McpBackend;
use atlasuri::profiles::{ProfileRegistry, SledProfileStore};
use atlasuri::testcases::store::SledTestCaseStore;
use chrono::Utc;
use serde_json::{Value, json};
use std::collections::{HashMap, VecDeque};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::tempdir;
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;

#[derive(Debug)]
struct SharedDirBlobStore {
    dir: PathBuf,
}

impl SharedDirBlobStore {
    async fn copy_to(&self, filename: &str, local_path: &Path) -> Result<(), FeedStoreError> {
        tokio::fs::create_dir_all(&self.dir).await?;
        let target = self.dir.join(filename);
        if !target.exists() {
            tokio::fs::copy(local_path, &target).await?;
        }
        Ok(())
    }

    async fn stream_file_raw(
        &self,
        filename: &str,
        file: &mut tokio::fs::File,
        mut hasher: Option<&mut sha2::Sha256>,
    ) -> Result<u64, FeedStoreError> {
        use sha2::Digest as _;
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let src_path = self.dir.join(filename);
        if !src_path.exists() {
            return Err(FeedStoreError::NotFound(filename.to_string()));
        }
        let mut src = tokio::fs::File::open(&src_path).await?;
        let mut buf = vec![0u8; 32 * 1024];
        let mut total = 0u64;
        loop {
            let n = src.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            if let Some(h) = hasher.as_deref_mut() {
                h.update(&buf[..n]);
            }
            file.write_all(&buf[..n]).await?;
            total = total.saturating_add(n as u64);
        }
        Ok(total)
    }
}

#[async_trait::async_trait]
impl FeedBlobStore for SharedDirBlobStore {
    fn backend_name(&self) -> &'static str {
        "shared_ef_dir"
    }

    async fn put_file(&self, sha256: &str, local_path: &Path) -> Result<(), FeedStoreError> {
        self.copy_to(&format!("{sha256}.data"), local_path).await
    }

    async fn stream_to_file(
        &self,
        sha256: &str,
        file: &mut tokio::fs::File,
        hasher: &mut sha2::Sha256,
    ) -> Result<u64, FeedStoreError> {
        self.stream_file_raw(&format!("{sha256}.data"), file, Some(hasher))
            .await
    }

    async fn delete_blob(&self, sha256: &str) -> Result<(), FeedStoreError> {
        let _ = tokio::fs::remove_file(self.dir.join(format!("{sha256}.data"))).await;
        Ok(())
    }

    async fn exists(&self, sha256: &str) -> Result<bool, FeedStoreError> {
        Ok(self.dir.join(format!("{sha256}.data")).exists())
    }

    async fn put_sidecar(&self, sha256: &str, local_path: &Path) -> Result<(), FeedStoreError> {
        self.copy_to(&format!("{sha256}.ef.v1"), local_path).await
    }

    async fn stream_sidecar_to_file(
        &self,
        sha256: &str,
        file: &mut tokio::fs::File,
    ) -> Result<u64, FeedStoreError> {
        self.stream_file_raw(&format!("{sha256}.ef.v1"), file, None)
            .await
    }

    async fn delete_sidecar(&self, sha256: &str) -> Result<(), FeedStoreError> {
        let _ = tokio::fs::remove_file(self.dir.join(format!("{sha256}.ef.v1"))).await;
        Ok(())
    }

    async fn sidecar_exists(&self, sha256: &str) -> Result<bool, FeedStoreError> {
        Ok(self.dir.join(format!("{sha256}.ef.v1")).exists())
    }
}

fn build_state(
    data_dir: &Path,
    remote: Option<Arc<dyn FeedBlobStore>>,
) -> (
    web::Data<AppState>,
    Arc<SqlStore>,
    Arc<FeedStore>,
    Arc<PrometheusMetrics>,
    McpBackend,
) {
    let cfg = StorageConfig {
        data_dir: data_dir.to_path_buf(),
        ..Default::default()
    };
    let store = Arc::new(SqlStore::new(&cfg).unwrap());
    let feed_store =
        Arc::new(FeedStore::new(data_dir.join("feeds"), 64 * 1024 * 1024, remote).unwrap());
    let profiles = Arc::new(SledProfileStore::new(Arc::clone(&store)).unwrap());
    let testcases = Arc::new(SledTestCaseStore::new(Arc::clone(&store)));
    let limiter = Arc::new(RunLimiter::new(10, 500));
    let prometheus = Arc::new(PrometheusMetrics::new());

    let mcp = McpBackend::Embedded {
        store: Arc::clone(&store),
        profiles: Arc::clone(&profiles),
        testcases: Arc::clone(&testcases),
        limiter: Arc::clone(&limiter),
        prometheus: Some(Arc::clone(&prometheus)),
    };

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
        feed_store: Arc::clone(&feed_store),
        profiles,
        testcases,
        limiter,
        auth: Arc::new(ServerAuthConfig::disabled()),
        prometheus: Arc::clone(&prometheus),
        retention_ttl: None,
        retention_max_runs: None,
        distributed_dispatch: false,
        run_runtime: atlasuri::engine::manager::multi_thread_runtime_handle(),
        live_stats_interval: atlasuri::engine::config::LiveStatsInterval::OneMinute,
        live_registry: Arc::new(atlasuri::metrics::LiveRunRegistry::new()),
    });

    (state, store, feed_store, prometheus, mcp)
}

async fn start_wire_sut() -> (u16, Arc<Mutex<Vec<Value>>>, actix_web::dev::ServerHandle) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let seen = Arc::new(Mutex::new(Vec::<Value>::new()));
    let seen_data = web::Data::new(Arc::clone(&seen));

    let server = HttpServer::new(move || {
        App::new().app_data(seen_data.clone()).route(
            "/echo",
            web::post().to(
                |body: web::Json<Value>, received: web::Data<Arc<Mutex<Vec<Value>>>>| async move {
                    let payload = body.into_inner();
                    received.lock().unwrap().push(payload.clone());
                    HttpResponse::Ok().json(json!({ "ok": true, "received": payload }))
                },
            ),
        )
    })
    .listen(listener)
    .unwrap()
    .run();

    let handle = server.handle();
    tokio::spawn(server);
    (port, seen, handle)
}

async fn start_manager_grpc(
    store: Arc<SqlStore>,
    profiles: Arc<SledProfileStore>,
    feed_store: Arc<FeedStore>,
    prometheus: Arc<PrometheusMetrics>,
    manager_id: &str,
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
    let service = ManagerGrpcService::new(store, profiles, coord.clone(), None, Some(prometheus))
        .with_feed_store(feed_store);
    tokio::spawn(async move {
        let _ = serve_manager_grpc(listener, service, cancel).await;
    });
    (grpc_addr, coord)
}

fn overwrite_readonly(path: &Path, bytes: &[u8]) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let mut perms = std::fs::metadata(path).unwrap().permissions();
        perms.set_mode(0o644);
        std::fs::set_permissions(path, perms).unwrap();
    }
    std::fs::write(path, bytes).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let mut perms = std::fs::metadata(path).unwrap().permissions();
        perms.set_mode(0o444);
        std::fs::set_permissions(path, perms).unwrap();
    }
}

#[tokio::test]
async fn test_elias_fano_sidecar_upload_wire_self_heal_headerless_and_delete() {
    let dir = tempdir().unwrap();
    let remote_dir = dir.path().join("remote_blobs");
    let remote_blob: Arc<dyn FeedBlobStore> = Arc::new(SharedDirBlobStore {
        dir: remote_dir.clone(),
    });
    let (state, store, feed_store, prom, mcp) = build_state(dir.path(), Some(remote_blob));
    let app = actix_test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(configure_admin_routes),
    )
    .await;

    // 1. Upload CRLF + quoted multiline + Unicode + leading zeros + no trailing newline CSV
    let csv_payload = "id,note\r\n\"00123\",\"line1\r\nline2\"\r\n\"00456\",\"café-日本語\"";
    let req_csv = actix_test::TestRequest::post()
        .uri("/api/v1/data-sources?name=users_ef&namespace=perf&format=csv")
        .set_payload(csv_payload)
        .to_request();
    let resp_csv = actix_test::call_service(&app, req_csv).await;
    assert_eq!(resp_csv.status().as_u16(), 201);
    let csv_view: Value = actix_test::read_body_json(resp_csv).await;
    let csv_id = csv_view["id"].as_str().unwrap().to_string();
    let csv_sha = csv_view["sha256"].as_str().unwrap().to_string();
    assert_eq!(csv_view["index_format"], "elias_fano");
    assert!(csv_view["index_byte_size"].as_u64().unwrap() > 0);

    // Upload JSON array too
    let json_payload = r#"[{"code":"001","city":"Tokyo"},{"code":"002","city":"Paris"}]"#;
    let req_json = actix_test::TestRequest::post()
        .uri("/api/v1/data-sources?name=cities_ef&namespace=perf&format=json")
        .set_payload(json_payload)
        .to_request();
    let resp_json = actix_test::call_service(&app, req_json).await;
    assert_eq!(resp_json.status().as_u16(), 201);
    let json_view: Value = actix_test::read_body_json(resp_json).await;
    assert_eq!(json_view["index_format"], "elias_fano");

    let local_sidecar = feed_store.sidecar_path(&csv_sha).unwrap();
    assert!(local_sidecar.exists());
    assert!(remote_dir.join(format!("{csv_sha}.ef.v1")).exists());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let mode = std::fs::metadata(&local_sidecar)
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o444);
    }

    // MCP inspect_data_source reports index_format & index_byte_size via sidecar
    let mcp_raw = mcp
        .handle_tool(
            "inspect_data_source",
            &HashMap::from([("id_or_name".to_string(), json!("users_ef"))]),
        )
        .await;
    let mcp_val: Value = serde_json::from_str(&mcp_raw).unwrap();
    assert_eq!(mcp_val["index_format"], "elias_fano");
    assert_eq!(mcp_val["index_byte_size"], csv_view["index_byte_size"]);
    assert_eq!(mcp_val["sampled_count"], 2);

    // 2. RunManager live wire HTTP run loads from sidecar (hit!)
    let (sut_port, seen, sut_handle) = start_wire_sut().await;
    let yaml = format!(
        r#"
test: ef.sidecar_wire
config:
  mock_strategy: disabled
  virtual_users: 1
  iterations: 2
data_sources:
  - name: users
    source: csv
    path: "dataset://users_ef"
    sampling: sequential
  - name: cities
    source: json
    path: "dataset://cities_ef"
    sampling: sequential
scenario:
  - name: send_row
    protocol: http
    method: POST
    endpoint: http://127.0.0.1:{sut_port}/echo
    body:
      id: "${{$users.id}}"
      note: "${{$users.note}}"
      city: "${{$cities.city}}"
    validate:
      - response.status == 200
"#
    );

    let run_once = |prom_ref: &Arc<PrometheusMetrics>| {
        let yaml_c = yaml.clone();
        let store_c = Arc::clone(&store);
        let prom_c = Arc::clone(prom_ref);
        async move {
            let plan = TestPlan::from_yaml_str(&yaml_c).unwrap();
            let exec = Compiler::compile(&plan).unwrap();
            let run_id = exec.run_id.clone();
            RunManager::new(exec, Arc::clone(&store_c))
                .with_prometheus(prom_c)
                .execute()
                .await
                .unwrap();
            let state: RunState =
                serde_json::from_str(&store_c.get_run_state(&run_id).unwrap().unwrap()).unwrap();
            assert_eq!(state, RunState::Completed);
        }
    };

    run_once(&prom).await;
    {
        let mut guard = seen.lock().unwrap();
        assert_eq!(guard.len(), 2);
        assert_eq!(guard[0]["id"], "00123");
        assert_eq!(guard[0]["note"], "line1\r\nline2");
        assert_eq!(guard[0]["city"], "Tokyo");
        assert_eq!(guard[1]["id"], "00456");
        assert_eq!(guard[1]["note"], "café-日本語");
        assert_eq!(guard[1]["city"], "Paris");
        guard.clear();
    }
    let metrics_text1 = prom.render(&state.limiter);
    assert!(metrics_text1.contains("atlasuri_data_feed_sidecar_total{result=\"hit\"} 2"));
    assert!(metrics_text1.contains("atlasuri_data_feed_index_bytes{format=\"elias_fano\"}"));

    // 3a. Corrupt sidecar bytes -> completes & self-heals & records corrupt
    let orig_sidecar_bytes = std::fs::read(&local_sidecar).unwrap();
    let mut bad_bytes = orig_sidecar_bytes.clone();
    bad_bytes[16] ^= 0xFF;
    overwrite_readonly(&local_sidecar, &bad_bytes);
    run_once(&prom).await;
    assert_eq!(
        std::fs::read(&local_sidecar).unwrap(),
        orig_sidecar_bytes,
        "self-heal must repair corrupt sidecar atomically"
    );

    // 3b. Truncated sidecar -> completes & self-heals
    overwrite_readonly(&local_sidecar, &orig_sidecar_bytes[..12]);
    run_once(&prom).await;
    assert_eq!(std::fs::read(&local_sidecar).unwrap(), orig_sidecar_bytes);

    // 3c. Version mismatch -> completes & records version_mismatch & self-heals
    let mut ver_bad = orig_sidecar_bytes.clone();
    ver_bad[8] = 99;
    overwrite_readonly(&local_sidecar, &ver_bad);
    run_once(&prom).await;
    assert_eq!(std::fs::read(&local_sidecar).unwrap(), orig_sidecar_bytes);

    // 3d. Deleted sidecar -> miss -> completes & self-heals (wait: remove remote too so it triggers true miss)
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let mut p = std::fs::metadata(&local_sidecar).unwrap().permissions();
        p.set_mode(0o644);
        std::fs::set_permissions(&local_sidecar, p).unwrap();
    }
    std::fs::remove_file(&local_sidecar).unwrap();
    std::fs::remove_file(remote_dir.join(format!("{csv_sha}.ef.v1"))).unwrap();
    run_once(&prom).await;
    assert!(local_sidecar.exists());
    // Delete local + remote sidecar once more and verify FeedStore with remote backend self-heals remote_dir too
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let mut p = std::fs::metadata(&local_sidecar).unwrap().permissions();
        p.set_mode(0o644);
        std::fs::set_permissions(&local_sidecar, p).unwrap();
    }
    std::fs::remove_file(&local_sidecar).unwrap();
    let remote_sc = remote_dir.join(format!("{csv_sha}.ef.v1"));
    if remote_sc.exists() {
        std::fs::remove_file(&remote_sc).unwrap();
    }
    let _healed_ds = feed_store
        .open_mapped_with_self_heal(
            &csv_sha,
            "csv",
            CsvParseOptions::default(),
            Some(Arc::clone(&prom)),
        )
        .await
        .unwrap();
    assert!(local_sidecar.exists());
    assert!(remote_sc.exists());

    let metrics_text2 = prom.render(&state.limiter);
    assert!(metrics_text2.contains("atlasuri_data_feed_sidecar_total{result=\"corrupt\"} 2"));
    assert!(
        metrics_text2.contains("atlasuri_data_feed_sidecar_total{result=\"version_mismatch\"} 1")
    );
    assert!(metrics_text2.contains("atlasuri_data_feed_sidecar_total{result=\"miss\"} 2"));
    assert!(metrics_text2.contains("atlasuri_data_feed_index_build_seconds_count 5"));

    // 3e. Read-only directory mount with corrupt sidecar never fails or panics
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let ro_dir = dir.path().join("readonly_mount");
        std::fs::create_dir_all(&ro_dir).unwrap();
        let ro_data = ro_dir.join(format!("{csv_sha}.data"));
        let ro_sc = ro_dir.join(format!("{csv_sha}.ef.v1"));
        std::fs::copy(feed_store.blob_path(&csv_sha).unwrap(), &ro_data).unwrap();
        std::fs::write(&ro_sc, &bad_bytes).unwrap();
        std::fs::set_permissions(&ro_dir, std::fs::Permissions::from_mode(0o555)).unwrap();
        let ds_ro = MappedDataSource::open_with_sidecar(
            &ro_data,
            "csv",
            CsvParseOptions::default(),
            Some(&csv_sha),
            Some(&ro_sc),
            true,
            None,
        )
        .unwrap();
        assert_eq!(ds_ro.row_count(), 2);
        std::fs::set_permissions(&ro_dir, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    // 4. Headerless CSV reusing the same SHA falls back without clobbering the headered sidecar
    let headerless_ds = MappedDataSource::open_with_sidecar(
        &feed_store.blob_path(&csv_sha).unwrap(),
        "csv",
        CsvParseOptions {
            has_header: false,
            columns: None,
        },
        Some(&csv_sha),
        Some(&local_sidecar),
        true,
        None,
    )
    .unwrap();
    assert_eq!(headerless_ds.headers(), &["col_0", "col_1"]);
    assert_eq!(headerless_ds.row_count(), 3);
    assert_eq!(std::fs::read(&local_sidecar).unwrap(), orig_sidecar_bytes);

    // 5. DELETE cleans up both .data and .ef.v1 locally and remotely
    let del_req = actix_test::TestRequest::delete()
        .uri(&format!("/api/v1/data-sources/{csv_id}"))
        .to_request();
    let del_resp = actix_test::call_service(&app, del_req).await;
    assert_eq!(del_resp.status().as_u16(), 200);
    assert!(!feed_store.blob_path(&csv_sha).unwrap().exists());
    assert!(!local_sidecar.exists());
    assert!(!remote_dir.join(format!("{csv_sha}.data")).exists());
    assert!(!remote_dir.join(format!("{csv_sha}.ef.v1")).exists());

    sut_handle.stop(true).await;
}

#[tokio::test]
async fn test_elias_fano_ha_failover_and_worker_grpc_sidecar_streaming() {
    let dir = tempdir().unwrap();
    let cfg = StorageConfig {
        data_dir: dir.path().join("db"),
        ..Default::default()
    };
    let store = Arc::new(SqlStore::new(&cfg).unwrap());
    let profiles = Arc::new(SledProfileStore::new(Arc::clone(&store)).unwrap());
    let shared_blob: Arc<dyn FeedBlobStore> = Arc::new(SharedDirBlobStore {
        dir: dir.path().join("remote_blobs"),
    });
    let mgr1_feeds = Arc::new(
        FeedStore::new(
            dir.path().join("mgr1_feeds"),
            64 * 1024 * 1024,
            Some(Arc::clone(&shared_blob)),
        )
        .unwrap(),
    );
    let mgr2_feeds = Arc::new(
        FeedStore::new(
            dir.path().join("mgr2_feeds"),
            64 * 1024 * 1024,
            Some(Arc::clone(&shared_blob)),
        )
        .unwrap(),
    );
    let prom1 = Arc::new(PrometheusMetrics::new());
    let prom2 = Arc::new(PrometheusMetrics::new());

    let csv_path = dir.path().join("ha_ef.csv");
    {
        use std::io::Write as _;
        let mut f = std::fs::File::create(&csv_path).unwrap();
        writeln!(f, "code").unwrap();
        for i in 0..40 {
            writeln!(f, "k-{i:04}").unwrap();
        }
    }

    let cancel1 = CancellationToken::new();
    let (mgr1_url, _c1) = start_manager_grpc(
        Arc::clone(&store),
        Arc::clone(&profiles),
        Arc::clone(&mgr1_feeds),
        Arc::clone(&prom1),
        "mgr-1",
        cancel1.clone(),
    )
    .await;

    let cancel2 = CancellationToken::new();
    let (mgr2_url, coord2) = start_manager_grpc(
        Arc::clone(&store),
        Arc::clone(&profiles),
        Arc::clone(&mgr2_feeds),
        Arc::clone(&prom2),
        "mgr-2",
        cancel2.clone(),
    )
    .await;

    let (sut_port, seen, sut_handle) = start_wire_sut().await;
    let yaml = format!(
        r#"
test: ef.ha_cluster
config:
  mock_strategy: disabled
  virtual_users: 2
  duration: 10s
data_sources:
  - name: keys
    source: csv
    path: "{}"
    sampling: shuffle
    sample_size: 16
    max_uses: 1
    lease_batch_size: 8
    on_exhausted: stop_vu
scenario:
  - name: hit
    protocol: http
    method: POST
    endpoint: http://127.0.0.1:{sut_port}/echo
    body:
      code: "${{$keys.code}}"
    validate:
      - response.status == 200
"#,
        csv_path.display()
    );

    let registry = ProfileRegistry::new(Some(Arc::clone(&profiles)), None);
    let (_p, exec, resolved) = prepare_execution_plan(&yaml, None, None, &registry)
        .await
        .unwrap();
    let run_id = exec.run_id.clone();
    enqueue_distributed_run_with_feed_store(
        &store,
        &mgr1_feeds,
        &exec,
        &resolved,
        &yaml,
        Utc::now(),
    )
    .await
    .unwrap();

    let lease_rec = store
        .get_data_feed_lease(&run_id, "keys")
        .await
        .unwrap()
        .unwrap();
    let sha = lease_rec.file_sha256.clone();

    // Primary generated both .data and .ef.v1 remotely; Secondary does not have them locally yet
    assert!(shared_blob.sidecar_exists(&sha).await.unwrap());
    assert!(!mgr2_feeds.sidecar_path(&sha).unwrap().exists());

    // StreamDataSource sidecar RPC delivers valid .ef.v1 to WorkerFeedCache
    let worker_cache_dir = dir.path().join("worker_cache");
    let failover = FailoverClusterClient::new(&format!("{mgr1_url},{mgr2_url}"), None);
    let worker_cache = WorkerFeedCache::new(None, worker_cache_dir.clone());
    let (worker_data_path, owned) = worker_cache.ensure_feed(&sha, &failover).await.unwrap();
    assert!(owned);
    assert!(worker_data_path.exists());
    let worker_sc_path = worker_cache_dir.join(format!("{sha}.ef.v1"));
    assert!(worker_sc_path.exists());
    let worker_ds =
        MappedDataSource::open_with_options(&worker_data_path, "csv", CsvParseOptions::default())
            .unwrap();
    assert_eq!(
        worker_ds.sidecar_outcome(),
        atlasuri::engine::elias_fano::SidecarOutcome::Hit
    );
    worker_cache
        .release_local_feeds(std::slice::from_ref(&sha))
        .await;
    assert!(!worker_data_path.exists());
    assert!(!worker_sc_path.exists());

    // Kill Manager 1 before Worker runs shard against Manager 2!
    cancel1.cancel();
    tokio::time::sleep(Duration::from_millis(120)).await;

    let worker_cancel = CancellationToken::new();
    let worker_cancel_bg = worker_cancel.clone();
    let worker = WorkerAgent::new(WorkerAgentConfig {
        worker_id: "ef-worker-1".to_string(),
        manager_url: mgr2_url.clone(),
        kind: "worker".to_string(),
        worker_token: None,
        max_vus: 2,
        heartbeat_interval: Duration::from_millis(80),
        poll_interval: Duration::from_millis(50),
        dead_man_timeout: Duration::from_secs(30),
        trace_buffer_max_bytes: 2 * 1024 * 1024,
        resource_override: Some(Arc::new(|| (5.0, 256.0, 4096.0))),
        debug_host: "127.0.0.1".to_string(),
        debug_port: None,
        tags: std::collections::HashMap::new(),
    });
    let worker_handle = tokio::spawn(async move {
        let _ = worker.run(worker_cancel_bg).await;
    });

    // Wait for worker registration before dispatching queued run on Secondary Manager 2
    for _ in 0..60 {
        if let Ok(ws) = store.list_workers().await
            && ws
                .iter()
                .any(|w| w.worker_id == "ef-worker-1" && w.status == "Online")
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let report = coord2.dispatch_queued_runs_once(Utc::now()).await.unwrap();
    assert_eq!(report.shards_created, 1);

    let mut final_state = RunState::Running;
    for _ in 0..100 {
        if let Ok(Some(s)) = store.get_run_state(&run_id)
            && let Ok(parsed) = serde_json::from_str::<RunState>(&s)
            && matches!(parsed, RunState::Completed | RunState::Failed(_))
        {
            final_state = parsed;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(final_state, RunState::Completed);

    // Secondary Manager hydrated both .data and .ef.v1 from SharedDirBlobStore with a sidecar HIT!
    assert!(mgr2_feeds.sidecar_path(&sha).unwrap().exists());
    let mgr2_metrics = prom2.render(&RunLimiter::new(10, 500));
    assert!(mgr2_metrics.contains("atlasuri_data_feed_sidecar_total{result=\"hit\"} 2"));
    assert_eq!(seen.lock().unwrap().len(), 16);

    worker_cancel.cancel();
    let _ = worker_handle.await;
    cancel2.cancel();
    sut_handle.stop(true).await;
}
