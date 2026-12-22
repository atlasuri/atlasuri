use actix_web::{App, HttpResponse, test as actix_test, web};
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
use atlasuri::dsl::schema_check::find_unknown_test_plan_keys;
use atlasuri::engine::compiler::{Compiler, prepare_execution_plan};
use atlasuri::engine::config::StorageConfig;
use atlasuri::engine::data_source::{DataFeedLeaseClient, DataSourceRegistry, MAX_RHAI_ALL_ROWS};
use atlasuri::engine::feed_store::{FeedBlobStore, FeedStore};
use atlasuri::engine::manager::RunManager;
use atlasuri::engine::mapped_data_source::MappedDataSource;
use atlasuri::engine::state::{RunState, StepResult, StepStatus};
use atlasuri::engine::storage::{DataFeedLeaseRecord, SqlStore};
use atlasuri::profiles::{ProfileRegistry, SledProfileStore};
use atlasuri::testcases::store::SledTestCaseStore;
use chrono::Utc;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::{TempDir, tempdir};
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;

#[derive(Debug)]
struct SharedDirBlobStore {
    dir: PathBuf,
}

#[async_trait::async_trait]
impl FeedBlobStore for SharedDirBlobStore {
    fn backend_name(&self) -> &'static str {
        "shared_test_dir"
    }

    async fn put_file(
        &self,
        sha256: &str,
        local_path: &std::path::Path,
    ) -> Result<(), atlasuri::engine::feed_store::FeedStoreError> {
        tokio::fs::create_dir_all(&self.dir).await?;
        let target = self.dir.join(format!("{sha256}.data"));
        if !target.exists() {
            tokio::fs::copy(local_path, &target).await?;
        }
        Ok(())
    }

    async fn stream_to_file(
        &self,
        sha256: &str,
        file: &mut tokio::fs::File,
        hasher: &mut sha2::Sha256,
    ) -> Result<u64, atlasuri::engine::feed_store::FeedStoreError> {
        use sha2::Digest as _;
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let src_path = self.dir.join(format!("{sha256}.data"));
        let mut src = tokio::fs::File::open(&src_path).await?;
        let mut buf = vec![0u8; 32 * 1024];
        let mut total = 0u64;
        loop {
            let n = src.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            hasher.update(&buf[..n]);
            file.write_all(&buf[..n]).await?;
            total = total.saturating_add(n as u64);
        }
        Ok(total)
    }

    async fn delete_blob(
        &self,
        sha256: &str,
    ) -> Result<(), atlasuri::engine::feed_store::FeedStoreError> {
        let _ = tokio::fs::remove_file(self.dir.join(format!("{sha256}.data"))).await;
        Ok(())
    }

    async fn exists(
        &self,
        sha256: &str,
    ) -> Result<bool, atlasuri::engine::feed_store::FeedStoreError> {
        Ok(self.dir.join(format!("{sha256}.data")).exists())
    }
}

fn build_app_state(
    data_dir: &std::path::Path,
    max_feed_bytes: u64,
) -> (web::Data<AppState>, Arc<SqlStore>, Arc<FeedStore>) {
    let cfg = StorageConfig {
        data_dir: data_dir.to_path_buf(),
        ..Default::default()
    };
    let store = Arc::new(SqlStore::new(&cfg).unwrap());
    let feed_store =
        Arc::new(FeedStore::new(data_dir.join("feeds"), max_feed_bytes, None).unwrap());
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
        limiter: Arc::new(RunLimiter::new(10, 500)),
        auth: Arc::new(ServerAuthConfig::disabled()),
        prometheus: Arc::new(PrometheusMetrics::new()),
        retention_ttl: None,
        retention_max_runs: None,
        distributed_dispatch: false,
        run_runtime: atlasuri::engine::manager::multi_thread_runtime_handle(),
        live_stats_interval: atlasuri::engine::config::LiveStatsInterval::OneMinute,
        live_registry: Arc::new(atlasuri::metrics::LiveRunRegistry::new()),
    });
    (state, store, feed_store)
}

async fn start_manager_with_feed_store(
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

async fn wait_for_run_terminal_state(store: &SqlStore, run_id: &str) -> RunState {
    for _ in 0..120 {
        if let Ok(Some(raw)) = store.get_run_state(run_id)
            && let Ok(state) = serde_json::from_str::<RunState>(&raw)
            && matches!(
                state,
                RunState::Completed | RunState::Failed(_) | RunState::Cancelled
            )
        {
            return state;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("Timed out waiting for run {run_id} to reach terminal state");
}

#[test]
fn test_layer1_parser_schema_and_compiler_rejections() {
    // Unknown key typo detection
    let bad_key_yaml = r#"
test: ds.bad_key
data_sources:
  - name: users
    source: csv
    path: "dataset://users"
    sample_siz: 10
scenario:
  - name: s1
    protocol: script
    script: "1 + 1;"
"#;
    let diags = find_unknown_test_plan_keys(bad_key_yaml).unwrap();
    assert_eq!(diags.len(), 1);
    assert_eq!(diags[0].path, "data_sources[0].sample_siz");
    assert_eq!(diags[0].suggestion.as_deref(), Some("sample_size"));

    let invalid_cases = [
        ("sample_size: 0", "sample_size: 0"),
        ("max_uses: 0", "max_uses: 0"),
        ("lease_batch_size: 0", "lease_batch_size: 0"),
        ("on_exhausted: ignore", "on_exhausted: ignore"),
    ];
    for (label, snippet) in invalid_cases {
        let yaml = format!(
            r#"
test: ds.invalid_boundary
data_sources:
  - name: users
    source: csv
    path: "dataset://users_prod"
    {snippet}
scenario:
  - name: s1
    protocol: script
    script: "1 + 1;"
"#
        );
        let plan = TestPlan::from_yaml_str(&yaml).unwrap();
        assert!(
            Compiler::compile(&plan).is_err(),
            "Expected compile failure for {label}"
        );
    }

    for bad_uri in ["dataset://", "dataset://../secret", "dataset://a/b"] {
        let yaml = format!(
            r#"
test: ds.invalid_uri
data_sources:
  - name: users
    source: csv
    path: "{bad_uri}"
scenario:
  - name: s1
    protocol: script
    script: "1 + 1;"
"#
        );
        let plan = TestPlan::from_yaml_str(&yaml).unwrap();
        assert!(
            Compiler::compile(&plan).is_err(),
            "Expected compile failure for URI '{bad_uri}'"
        );
    }
}

#[tokio::test]
async fn test_layer2_3_6_rest_upload_dataset_uri_live_wire_and_409_413_security() {
    let temp = tempdir().unwrap();
    let (state, store, _feed_store) = build_app_state(temp.path(), 2048);
    let app =
        actix_test::init_service(App::new().app_data(state).configure(configure_admin_routes))
            .await;

    // 1. Path traversal rejected (400)
    let bad_req = actix_test::TestRequest::post()
        .uri("/api/v1/data-sources?name=../evil&format=csv")
        .set_payload("id,name\n1,a\n")
        .to_request();
    let bad_resp = actix_test::call_service(&app, bad_req).await;
    assert_eq!(bad_resp.status().as_u16(), 400);

    // 2. Oversized upload rejected (413 Payload Too Large)
    let oversized_csv = format!("id,val\n{}\n", "x".repeat(4096));
    let big_req = actix_test::TestRequest::post()
        .uri("/api/v1/data-sources?name=too_big&format=csv")
        .set_payload(oversized_csv)
        .to_request();
    let big_resp = actix_test::call_service(&app, big_req).await;
    assert_eq!(big_resp.status().as_u16(), 413);

    // 3. Valid multipart upload with leading zeros, RFC-4180 quotes, and Unicode
    let boundary = "----atlasuriBoundary123";
    let csv_body = "\u{feff}id,company,city\n\"00123\",\"Acme, Inc.\",\"café-日本語\"\n";
    let multipart_payload = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"name\"\r\n\r\nusers_prod\r\n\
         --{boundary}\r\nContent-Disposition: form-data; name=\"namespace\"\r\n\r\norders\r\n\
         --{boundary}\r\nContent-Disposition: form-data; name=\"tags\"\r\n\r\nprod,unicode\r\n\
         --{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"users.csv\"\r\nContent-Type: text/csv\r\n\r\n{csv_body}\r\n\
         --{boundary}--\r\n"
    );
    let up_req = actix_test::TestRequest::post()
        .uri("/api/v1/data-sources")
        .insert_header((
            "content-type",
            format!("multipart/form-data; boundary={boundary}"),
        ))
        .set_payload(multipart_payload)
        .to_request();
    let up_resp = actix_test::call_service(&app, up_req).await;
    assert_eq!(up_resp.status().as_u16(), 201);
    let uploaded: Value = actix_test::read_body_json(up_resp).await;
    assert_eq!(uploaded["name"], "users_prod");
    assert_eq!(uploaded["row_count"], 1);
    assert_eq!(uploaded["headers"], json!(["id", "company", "city"]));
    let sha256 = uploaded["sha256"].as_str().unwrap().to_string();

    // Duplicate name returns 409 Conflict
    let dup_req = actix_test::TestRequest::post()
        .uri("/api/v1/data-sources?name=users_prod&format=csv")
        .set_payload("id\n1\n")
        .to_request();
    let dup_resp = actix_test::call_service(&app, dup_req).await;
    assert_eq!(dup_resp.status().as_u16(), 409);

    // 4. Live HTTP wire SUT verifying RunManager executes dataset://users_prod end-to-end
    let received_payloads: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let sut_sink = Arc::clone(&received_payloads);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let sut_port = listener.local_addr().unwrap().port();
    let sut_server = actix_web::HttpServer::new(move || {
        let sink = Arc::clone(&sut_sink);
        App::new().route(
            "/echo",
            web::post().to(move |body: web::Json<Value>| {
                let s = Arc::clone(&sink);
                async move {
                    let val = body.into_inner();
                    s.lock().unwrap().push(val.clone());
                    HttpResponse::Ok().json(val)
                }
            }),
        )
    })
    .listen(listener)
    .unwrap()
    .run();
    let sut_handle = sut_server.handle();
    tokio::spawn(sut_server);

    let yaml = format!(
        r#"
test: orders.dataset_uri_live
config:
  mock_strategy: disabled
  virtual_users: 1
  strict_variables: true
data_sources:
  - name: customers
    source: csv
    path: "dataset://users_prod"
    sampling: sequential
    max_uses: 1
    on_exhausted: stop_vu
scenario:
  - name: send_customer
    protocol: http
    method: POST
    endpoint: http://127.0.0.1:{sut_port}/echo
    body:
      id: "${{$customers.id}}"
      company: "${{$customers.company}}"
      city: "${{$customers.city}}"
    extract:
      echo_id: json.id
      echo_city: json.city
    validate:
      - response.status == 200
      - json.id == "00123"
      - json.city == "café-日本語"
"#
    );
    let plan = TestPlan::from_yaml_str(&yaml).unwrap();
    let exec = Compiler::compile(&plan).unwrap();
    let run_id = exec.run_id.clone();
    RunManager::new(exec, Arc::clone(&store))
        .execute()
        .await
        .unwrap();

    let state_json = store.get_run_state(&run_id).unwrap().unwrap();
    let run_state: RunState = serde_json::from_str(&state_json).unwrap();
    assert_eq!(run_state, RunState::Completed);
    let traces: Vec<StepResult> = store
        .get_run_results(&run_id)
        .unwrap()
        .into_iter()
        .filter_map(|s| serde_json::from_str(&s).ok())
        .collect();
    assert_eq!(traces.len(), 1);
    assert!(matches!(traces[0].status, StepStatus::Success));
    assert_eq!(
        traces[0].context_after.get("echo_id").map(String::as_str),
        Some("00123")
    );
    assert_eq!(
        traces[0].context_after.get("echo_city").map(String::as_str),
        Some("café-日本語")
    );
    {
        let wire_msgs = received_payloads.lock().unwrap();
        assert_eq!(wire_msgs.len(), 1);
        assert_eq!(wire_msgs[0]["id"], "00123");
        assert_eq!(wire_msgs[0]["company"], "Acme, Inc.");
        assert_eq!(wire_msgs[0]["city"], "café-日本語");
    }

    // 5. Active run delete conflict (409 Conflict)
    let active_run_id = "active-lease-run-1";
    store
        .store_run(active_run_id, r#"{"run_id":"active-lease-run-1"}"#)
        .unwrap();
    store.set_run_state(active_run_id, "\"Running\"").unwrap();
    store
        .upsert_data_feed_lease(&DataFeedLeaseRecord {
            run_id: active_run_id.to_string(),
            source_name: "customers".to_string(),
            file_sha256: sha256.clone(),
            rng_seed: 123,
            next_cursor: 0,
            total_scheduled: 1,
            updated_at: Utc::now(),
        })
        .await
        .unwrap();

    let del_conflict_req = actix_test::TestRequest::delete()
        .uri("/api/v1/data-sources/users_prod")
        .to_request();
    let del_conflict_resp = actix_test::call_service(&app, del_conflict_req).await;
    assert_eq!(del_conflict_resp.status().as_u16(), 409);

    // Once active run completes, DELETE succeeds and cleans up blob
    store.set_run_state(active_run_id, "\"Completed\"").unwrap();
    let del_ok_req = actix_test::TestRequest::delete()
        .uri("/api/v1/data-sources/users_prod")
        .to_request();
    let del_ok_resp = actix_test::call_service(&app, del_ok_req).await;
    assert_eq!(del_ok_resp.status().as_u16(), 200);
    assert!(
        !temp
            .path()
            .join("feeds")
            .join(format!("{sha256}.data"))
            .exists()
    );

    sut_handle.stop(true).await;
}

#[tokio::test]
async fn test_layer3_grpc_streaming_failover_ha_and_max_uses_exhaustion() {
    let dir = tempdir().unwrap();
    let db_dir = dir.path().join("db");
    let primary_feeds_dir = dir.path().join("mgr1_feeds");
    let secondary_feeds_dir = dir.path().join("mgr2_feeds");
    let remote_feeds_dir = dir.path().join("remote_blob_store");
    let worker_cache_dir = dir.path().join("worker_cache");

    let cfg = StorageConfig {
        data_dir: db_dir,
        ..Default::default()
    };
    let store = Arc::new(SqlStore::new(&cfg).unwrap());
    let profiles = Arc::new(SledProfileStore::new(Arc::clone(&store)).unwrap());

    let shared_blob: Arc<dyn FeedBlobStore> = Arc::new(SharedDirBlobStore {
        dir: remote_feeds_dir,
    });
    let primary_feed_store = Arc::new(
        FeedStore::new(
            primary_feeds_dir,
            64 * 1024 * 1024,
            Some(Arc::clone(&shared_blob)),
        )
        .unwrap(),
    );
    let secondary_feed_store = Arc::new(
        FeedStore::new(
            secondary_feeds_dir.clone(),
            64 * 1024 * 1024,
            Some(Arc::clone(&shared_blob)),
        )
        .unwrap(),
    );

    // Create > 150 KiB CSV (1,500 rows) to verify multi-chunk 64 KiB StreamDataSource transfer
    let csv_path = dir.path().join("large_customers.csv");
    {
        use std::io::Write as _;
        let mut f = std::fs::File::create(&csv_path).unwrap();
        writeln!(f, "id,code,note").unwrap();
        let pad = "p".repeat(90);
        for i in 0..1500 {
            writeln!(f, "{i},{i:05},{pad}").unwrap();
        }
    }

    let prom1 = Arc::new(PrometheusMetrics::new());
    let prom2 = Arc::new(PrometheusMetrics::new());

    let cancel1 = CancellationToken::new();
    let (mgr1_url, _coord1) = start_manager_with_feed_store(
        Arc::clone(&store),
        Arc::clone(&profiles),
        Arc::clone(&primary_feed_store),
        Arc::clone(&prom1),
        "mgr-primary",
        cancel1.clone(),
    )
    .await;

    let cancel2 = CancellationToken::new();
    let (mgr2_url, _coord2) = start_manager_with_feed_store(
        Arc::clone(&store),
        Arc::clone(&profiles),
        Arc::clone(&secondary_feed_store),
        Arc::clone(&prom2),
        "mgr-secondary",
        cancel2.clone(),
    )
    .await;

    // 1. Test StreamDataSource (>150 KiB in 64 KiB chunks) + local cache hit + refcount cleanup
    let yaml_ha = format!(
        r#"
test: ha.failover_random_max_uses
config:
  mock_strategy: required
  virtual_users: 2
  duration: 10s
data_sources:
  - name: customers
    source: csv
    path: "{}"
    sampling: random
    sample_size: 10
    max_uses: 3
    lease_batch_size: 4
    on_exhausted: stop_vu
scenario:
  - name: mock_step
    protocol: http
    endpoint: /ok
    mock:
      response:
        status: 200
        body:
          ok: true
"#,
        csv_path.to_str().unwrap()
    );
    let registry = ProfileRegistry::new(Some(Arc::clone(&profiles)), None);
    let (_p, exec, resolved) = prepare_execution_plan(&yaml_ha, None, None, &registry)
        .await
        .unwrap();
    let run_id = exec.run_id.clone();
    enqueue_distributed_run_with_feed_store(
        &store,
        &primary_feed_store,
        &exec,
        &resolved,
        &yaml_ha,
        Utc::now(),
    )
    .await
    .unwrap();

    let lease_row = store
        .get_data_feed_lease(&run_id, "customers")
        .await
        .unwrap()
        .unwrap();
    let sha = lease_row.file_sha256.clone();
    assert_eq!(lease_row.total_scheduled, 30);
    // Secondary Manager must NOT have local blob before failover
    assert!(!secondary_feeds_dir.join(format!("{sha}.data")).exists());

    // Stream via FailoverClusterClient and verify cache miss -> hit_local -> refcount cleanup
    let failover_client = FailoverClusterClient::new(&format!("{mgr1_url},{mgr2_url}"), None);
    let cache = WorkerFeedCache::new(None, worker_cache_dir.clone());
    let (cached_path1, owned1) = cache.ensure_feed(&sha, &failover_client).await.unwrap();
    assert!(owned1);
    assert!(cached_path1.exists());
    let (cached_path2, _) = cache.ensure_feed(&sha, &failover_client).await.unwrap();
    assert_eq!(cached_path1, cached_path2);
    let delta = cache.drain_metrics_delta().unwrap();
    assert_eq!(delta.cache_miss, 1);
    assert_eq!(delta.cache_hit_local, 1);
    assert!(delta.stream_rx_bytes > 150_000);

    // 2. Primary -> Secondary Manager mid-run HA failover test:
    // Claim first 2 batches (8 spans) from Primary Manager 1
    let b1 = failover_client
        .lease_batch(&run_id, "customers", 4)
        .await
        .unwrap();
    assert_eq!(b1.spans.len(), 4);
    let b2 = failover_client
        .lease_batch(&run_id, "customers", 4)
        .await
        .unwrap();
    assert_eq!(b2.spans.len(), 4);

    // Kill Primary Manager 1 mid-run!
    cancel1.cancel();
    tokio::time::sleep(Duration::from_millis(120)).await;

    // Continue leasing remaining 22 spans; FailoverClusterClient automatically switches to Manager 2,
    // which hydrates from SharedDirBlobStore, reconstructs FeistelSchedule from persisted rng_seed, and resumes!
    let mut all_spans = Vec::new();
    all_spans.extend(b1.spans);
    all_spans.extend(b2.spans);
    loop {
        let batch = failover_client
            .lease_batch(&run_id, "customers", 6)
            .await
            .unwrap();
        all_spans.extend(batch.spans);
        if batch.exhausted {
            break;
        }
    }
    assert_eq!(all_spans.len(), 30);
    // Secondary Manager hydrated the blob on failover
    assert!(secondary_feeds_dir.join(format!("{sha}.data")).exists());

    // Verify exact max_uses=3 across all 10 sampled rows (no row dispatched > 3 times, zero drift!)
    let mapped = MappedDataSource::open(&cached_path1, "csv").unwrap();
    let mut seen_counts: BTreeMap<String, usize> = BTreeMap::new();
    for span in all_spans {
        let row = mapped.parse_span(span).unwrap();
        let code = row["code"].as_str().unwrap().to_string();
        assert_eq!(code.len(), 5, "leading zeros must be preserved: {code}");
        *seen_counts.entry(code).or_insert(0) += 1;
    }
    assert_eq!(seen_counts.len(), 10);
    assert!(
        seen_counts.values().all(|&c| c == 3),
        "Every sampled row must appear exactly max_uses=3 times across failover: {seen_counts:?}"
    );

    // Verify refcount cleanup deletes local worker file only after all shards release
    cache.release_local_feeds(std::slice::from_ref(&sha)).await;
    assert!(cached_path1.exists(), "still 1 active ref");
    cache.release_local_feeds(std::slice::from_ref(&sha)).await;
    assert!(!cached_path1.exists(), "deleted once refcount hits 0");

    // 3. Full live-wire multi-worker WorkerAgent run (2 workers, lease_batch_size: 1 & 500)
    let sut_codes: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let sut_sink = Arc::clone(&sut_codes);
    let sut_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let sut_port = sut_listener.local_addr().unwrap().port();
    let sut_srv = actix_web::HttpServer::new(move || {
        let sink = Arc::clone(&sut_sink);
        App::new().route(
            "/item",
            web::post().to(move |body: web::Json<Value>| {
                let s = Arc::clone(&sink);
                async move {
                    let v = body.into_inner();
                    if let Some(code) = v.get("code").and_then(|c| c.as_str()) {
                        s.lock().unwrap().push(code.to_string());
                    }
                    HttpResponse::Ok().json(json!({ "ok": true }))
                }
            }),
        )
    })
    .listen(sut_listener)
    .unwrap()
    .run();
    let sut_handle = sut_srv.handle();
    tokio::spawn(sut_srv);

    // Spawn 2 remote WorkerAgents connected to surviving Manager 2
    let mut w1_cfg = WorkerAgentConfig::remote_default(mgr2_url.clone(), 4);
    w1_cfg.worker_id = "w-ha-1".to_string();
    w1_cfg.poll_interval = Duration::from_millis(50);
    w1_cfg.heartbeat_interval = Duration::from_millis(200);
    w1_cfg.resource_override = Some(Arc::new(|| (10.0, 200.0, 1000.0)));
    let w1_cancel = cancel2.clone();
    tokio::spawn(async move {
        let _ = WorkerAgent::new(w1_cfg).run(w1_cancel).await;
    });

    let mut w2_cfg = WorkerAgentConfig::remote_default(mgr2_url.clone(), 4);
    w2_cfg.worker_id = "w-ha-2".to_string();
    w2_cfg.poll_interval = Duration::from_millis(50);
    w2_cfg.heartbeat_interval = Duration::from_millis(200);
    w2_cfg.resource_override = Some(Arc::new(|| (10.0, 200.0, 1000.0)));
    let w2_cancel = cancel2.clone();
    tokio::spawn(async move {
        let _ = WorkerAgent::new(w2_cfg).run(w2_cancel).await;
    });

    let coord2_run = _coord2.clone();
    // Run A: lease_batch_size: 1 with on_exhausted: stop_vu -> Completed with exact 30 live dispatches
    let live_stop_yaml = format!(
        r#"
test: ha.concurrent_workers_stop_vu
config:
  mock_strategy: disabled
  virtual_users: 4
  duration: 15s
data_sources:
  - name: customers
    source: csv
    path: "{}"
    sampling: shuffle
    sample_size: 10
    max_uses: 3
    lease_batch_size: 1
    on_exhausted: stop_vu
scenario:
  - name: hit_sut
    protocol: http
    method: POST
    endpoint: http://127.0.0.1:{sut_port}/item
    body:
      code: "${{$customers.code}}"
    validate:
      - response.status == 200
"#,
        csv_path.to_str().unwrap()
    );
    let (_p_a, exec_a, res_a) = prepare_execution_plan(&live_stop_yaml, None, None, &registry)
        .await
        .unwrap();
    let run_a_id = exec_a.run_id.clone();
    enqueue_distributed_run_with_feed_store(
        &store,
        &secondary_feed_store,
        &exec_a,
        &res_a,
        &live_stop_yaml,
        Utc::now(),
    )
    .await
    .unwrap();
    coord2_run
        .dispatch_queued_runs_once(Utc::now())
        .await
        .unwrap();
    let state_a = wait_for_run_terminal_state(&store, &run_a_id).await;
    assert_eq!(state_a, RunState::Completed);
    {
        let codes = sut_codes.lock().unwrap();
        assert_eq!(codes.len(), 30);
        let mut counts: HashMap<&str, usize> = HashMap::new();
        for c in codes.iter() {
            *counts.entry(c.as_str()).or_insert(0) += 1;
        }
        assert_eq!(counts.len(), 10);
        assert!(counts.values().all(|&c| c == 3));
    }

    // Run B: lease_batch_size: 500 with on_exhausted: fail -> Failed loudly when exhausted
    let live_fail_yaml = format!(
        r#"
test: ha.concurrent_workers_fail
config:
  mock_strategy: disabled
  virtual_users: 2
  duration: 15s
data_sources:
  - name: customers
    source: csv
    path: "{}"
    sampling: sequential
    sample_size: 3
    max_uses: 1
    lease_batch_size: 500
    on_exhausted: fail
scenario:
  - name: hit_sut
    protocol: http
    method: POST
    endpoint: http://127.0.0.1:{sut_port}/item
    body:
      code: "${{$customers.code}}"
    validate:
      - response.status == 200
"#,
        csv_path.to_str().unwrap()
    );
    let (_p_b, exec_b, res_b) = prepare_execution_plan(&live_fail_yaml, None, None, &registry)
        .await
        .unwrap();
    let run_b_id = exec_b.run_id.clone();
    enqueue_distributed_run_with_feed_store(
        &store,
        &secondary_feed_store,
        &exec_b,
        &res_b,
        &live_fail_yaml,
        Utc::now(),
    )
    .await
    .unwrap();
    coord2_run
        .dispatch_queued_runs_once(Utc::now())
        .await
        .unwrap();
    let state_b = wait_for_run_terminal_state(&store, &run_b_id).await;
    assert!(
        matches!(state_b, RunState::Failed(ref msg) if msg.contains("exhausted")),
        "Expected Failed with exhaustion error, got {state_b:?}"
    );

    // Check Prometheus metrics recorded on Manager 2
    let metrics_text = prom2.render(&RunLimiter::new(10, 500));
    assert!(metrics_text.contains("atlasuri_data_feed_rows_leased_total"));
    assert!(metrics_text.contains("atlasuri_data_feed_lease_duration_seconds_count"));
    assert!(metrics_text.contains("atlasuri_data_feed_cache_requests_total"));
    assert!(metrics_text.contains("atlasuri_data_feed_stream_bytes_total"));

    cancel2.cancel();
    sut_handle.stop(true).await;
}

#[tokio::test]
async fn test_layer4_100k_csv_mmap_sampling_rhai_10k_cap_and_json_formats() {
    let dir: TempDir = tempdir().unwrap();
    let big_csv = dir.path().join("users_100k.csv");
    {
        use std::io::{BufWriter, Write as _};
        let f = std::fs::File::create(&big_csv).unwrap();
        let mut w = BufWriter::new(f);
        writeln!(w, "id,email").unwrap();
        for i in 0..100_000 {
            writeln!(w, "{i:06},user{i}@example.com").unwrap();
        }
        w.flush().unwrap();
    }

    // 100k-row CSV with sample_size: 50 and Rhai safety cap > 10k
    let yaml_100k = format!(
        r#"
test: edge.csv_100k
config:
  virtual_users: 1
data_sources:
  - name: big_users
    source: csv
    path: "{}"
    sampling: shuffle
    sample_size: 50
    max_uses: 1
scenario:
  - name: check_len_and_cap
    protocol: script
    script: |
      let n = data_source_len("big_users");
      if n != 50 {{
        throw `Expected sampled len 50, got ${{n}}`;
      }}
      let id = as_str(typed["big_users.id"]);
      if id.len() != 6 {{
        throw `Expected 6-char leading-zero id, got ${{id}}`;
      }}
      context.ok = "true";
"#,
        big_csv.to_str().unwrap()
    );
    let plan = TestPlan::from_yaml_str(&yaml_100k).unwrap();
    let exec = Compiler::compile(&plan).unwrap();
    let store = Arc::new(
        SqlStore::new(&StorageConfig {
            data_dir: dir.path().join("store"),
            ..Default::default()
        })
        .unwrap(),
    );
    let run_id = exec.run_id.clone();
    RunManager::new(exec, Arc::clone(&store))
        .execute()
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_str::<RunState>(&store.get_run_state(&run_id).unwrap().unwrap()).unwrap(),
        RunState::Completed
    );

    // Direct DataSourceRegistry check: all_rows() rejects > MAX_RHAI_ALL_ROWS (10,000) loudly
    let reg = DataSourceRegistry::load_all(plan.data_sources.as_deref().unwrap_or(&[]))
        .await
        .unwrap();
    assert_eq!(reg.row_count("big_users").unwrap(), 50);
    let err = reg.all_rows("big_users").unwrap_err().to_string();
    assert!(
        err.contains(&MAX_RHAI_ALL_ROWS.to_string()),
        "Expected 10k cap error message, got: {err}"
    );

    // JSON array + 1-row NDJSON + sample_size > total_rows
    let json_arr = dir.path().join("items.json");
    std::fs::write(
        &json_arr,
        r#"[{"id":"007","nested":{"ok":true}},{"id":"008","nested":{"ok":false}}]"#,
    )
    .unwrap();
    let yaml_json = format!(
        r#"
test: edge.json_oversample
config:
  virtual_users: 1
data_sources:
  - name: items
    source: json
    path: "{}"
    sampling: sequential
    sample_size: 100
    max_uses: 1
scenario:
  - name: read_json_row
    protocol: script
    script: |
      let id = as_str(typed["items.id"]);
      if id != "007" {{
        throw `Expected 007, got ${{id}}`;
      }}
"#,
        json_arr.to_str().unwrap()
    );
    let plan_j = TestPlan::from_yaml_str(&yaml_json).unwrap();
    let exec_j = Compiler::compile(&plan_j).unwrap();
    let run_j_id = exec_j.run_id.clone();
    RunManager::new(exec_j, Arc::clone(&store))
        .execute()
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_str::<RunState>(&store.get_run_state(&run_j_id).unwrap().unwrap())
            .unwrap(),
        RunState::Completed
    );
}
