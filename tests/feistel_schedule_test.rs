use actix_web::{App, HttpResponse, HttpServer, web};
use atlasuri::admin::metrics::PrometheusMetrics;
use atlasuri::cluster::coordinator::ClusterCoordinator;
use atlasuri::cluster::manager_grpc::{
    ManagerGrpcService, enqueue_distributed_run_with_feed_store, serve_manager_grpc,
};
use atlasuri::cluster::worker_agent::FailoverClusterClient;
use atlasuri::dsl::dsl_parser::TestPlan;
use atlasuri::engine::compiler::{Compiler, prepare_execution_plan};
use atlasuri::engine::config::StorageConfig;
use atlasuri::engine::data_source::DataFeedLeaseClient as _;
use atlasuri::engine::feed_store::{FeedBlobStore, FeedStore, FeedStoreError};
use atlasuri::engine::manager::{RunManager, ShardExecutionSpec, execute_shard_stateless};
use atlasuri::engine::state::RunState;
use atlasuri::engine::storage::SqlStore;
use atlasuri::engine::worker::BoundedTraceBuffer;
use atlasuri::metrics::StepTelemetryCollector;
use atlasuri::profiles::{ProfileRegistry, ResolvedVariables, SledProfileStore};
use chrono::Utc;
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::tempdir;
use tokio_util::sync::CancellationToken;

#[derive(Debug)]
struct SharedDirBlobStore {
    dir: PathBuf,
}

#[async_trait::async_trait]
impl FeedBlobStore for SharedDirBlobStore {
    fn backend_name(&self) -> &'static str {
        "shared_feistel_ha_dir"
    }

    async fn put_file(&self, sha256: &str, local_path: &Path) -> Result<(), FeedStoreError> {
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
    ) -> Result<u64, FeedStoreError> {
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

    async fn delete_blob(&self, sha256: &str) -> Result<(), FeedStoreError> {
        let _ = tokio::fs::remove_file(self.dir.join(format!("{sha256}.data"))).await;
        Ok(())
    }

    async fn exists(&self, sha256: &str) -> Result<bool, FeedStoreError> {
        Ok(self.dir.join(format!("{sha256}.data")).exists())
    }
}

async fn start_wire_sut() -> (u16, Arc<Mutex<Vec<String>>>, actix_web::dev::ServerHandle) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let seen = Arc::new(Mutex::new(Vec::<String>::new()));
    let seen_data = web::Data::new(Arc::clone(&seen));

    let server = HttpServer::new(move || {
        App::new().app_data(seen_data.clone()).route(
            "/consume",
            web::post().to(
                |body: web::Json<Value>, received: web::Data<Arc<Mutex<Vec<String>>>>| async move {
                    let code = body
                        .get("code")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string();
                    received.lock().unwrap().push(code.clone());
                    HttpResponse::Ok().json(json!({ "ok": true, "code": code }))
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
    manager_id: &str,
    cancel: CancellationToken,
) -> String {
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
    let prom = Arc::new(PrometheusMetrics::new());
    let service = ManagerGrpcService::new(store, profiles, coord, None, Some(prom))
        .with_feed_store(feed_store);
    tokio::spawn(async move {
        let _ = serve_manager_grpc(listener, service, cancel).await;
    });
    grpc_addr
}

#[tokio::test]
async fn test_feistel_multi_vu_wire_zero_duplicates_and_sequential_contract() {
    let dir = tempdir().unwrap();
    let db_dir = dir.path().join("db");
    let cfg = StorageConfig {
        data_dir: db_dir,
        ..Default::default()
    };
    let store = Arc::new(SqlStore::new(&cfg).unwrap());
    let csv_path = dir.path().join("users_500.csv");
    {
        use std::io::Write as _;
        let mut f = std::fs::File::create(&csv_path).unwrap();
        writeln!(f, "code").unwrap();
        for i in 0..500 {
            writeln!(f, "row-{i:04}").unwrap();
        }
    }

    let (sut_port, seen, sut_handle) = start_wire_sut().await;

    // 1. Multi-VU (8 VUs) shuffle + sample_size: 120 + max_uses: 1 -> exact 120 unique rows
    let yaml_u1 = format!(
        r#"
test: feistel.multi_vu_unique
config:
  mock_strategy: disabled
  virtual_users: 8
  duration: 20s
data_sources:
  - name: users
    source: csv
    path: "{}"
    sampling: shuffle
    sample_size: 120
    max_uses: 1
    on_exhausted: stop_vu
    seed: 202612
scenario:
  - name: hit
    protocol: http
    method: POST
    endpoint: http://127.0.0.1:{sut_port}/consume
    body:
      code: "${{$users.code}}"
    validate:
      - response.status == 200
"#,
        csv_path.display()
    );
    let plan1 = TestPlan::from_yaml_str(&yaml_u1).unwrap();
    let exec1 = Compiler::compile(&plan1).unwrap();
    let run1_id = exec1.run_id.clone();
    RunManager::new(exec1, Arc::clone(&store))
        .execute()
        .await
        .unwrap();
    let state1: RunState =
        serde_json::from_str(&store.get_run_state(&run1_id).unwrap().unwrap()).unwrap();
    assert_eq!(state1, RunState::Completed);

    {
        let mut guard = seen.lock().unwrap();
        assert_eq!(guard.len(), 120, "expected 120 unique dispatches");
        let unique: HashSet<&String> = guard.iter().collect();
        assert_eq!(unique.len(), 120, "duplicate row detected under 8 VUs");
        guard.clear();
    }

    // 2. Multi-VU (8 VUs) shuffle + sample_size: 120 + max_uses: 3 -> exact 360 hits, each 3x
    let yaml_u3 = yaml_u1.replace("max_uses: 1", "max_uses: 3");
    let plan2 = TestPlan::from_yaml_str(&yaml_u3).unwrap();
    let exec2 = Compiler::compile(&plan2).unwrap();
    let run2_id = exec2.run_id.clone();
    RunManager::new(exec2, Arc::clone(&store))
        .execute()
        .await
        .unwrap();
    let state2: RunState =
        serde_json::from_str(&store.get_run_state(&run2_id).unwrap().unwrap()).unwrap();
    assert_eq!(state2, RunState::Completed);

    {
        let mut guard = seen.lock().unwrap();
        assert_eq!(guard.len(), 360);
        let mut counts: HashMap<String, usize> = HashMap::new();
        for code in guard.iter() {
            *counts.entry(code.clone()).or_insert(0) += 1;
        }
        assert_eq!(counts.len(), 120);
        assert!(counts.values().all(|&c| c == 3));
        guard.clear();
    }

    // 3. sequential without sample_size keeps exact file order
    let small_csv = dir.path().join("small_seq.csv");
    {
        use std::io::Write as _;
        let mut f = std::fs::File::create(&small_csv).unwrap();
        writeln!(f, "code").unwrap();
        for i in 0..10 {
            writeln!(f, "seq-{i:02}").unwrap();
        }
    }
    let yaml_seq_full = format!(
        r#"
test: feistel.seq_full
config:
  mock_strategy: disabled
  virtual_users: 1
  iterations: until_eof
data_sources:
  - name: items
    source: csv
    path: "{}"
    sampling: sequential
scenario:
  - name: hit
    protocol: http
    method: POST
    endpoint: http://127.0.0.1:{sut_port}/consume
    body:
      code: "${{$items.code}}"
    validate:
      - response.status == 200
"#,
        small_csv.display()
    );
    let exec3 = Compiler::compile(&TestPlan::from_yaml_str(&yaml_seq_full).unwrap()).unwrap();
    RunManager::new(exec3, Arc::clone(&store))
        .execute()
        .await
        .unwrap();
    {
        let mut guard = seen.lock().unwrap();
        let expected: Vec<String> = (0..10).map(|i| format!("seq-{i:02}")).collect();
        assert_eq!(*guard, expected);
        guard.clear();
    }

    // 4. sequential with sample_size produces deterministic Feistel slot order across runs
    let mut seq_runs = Vec::new();
    for seed in [777u64, 777u64, 888u64] {
        let yaml_seq_sub = format!(
            r#"
test: feistel.seq_sub
config:
  mock_strategy: disabled
  virtual_users: 1
  iterations: 6
data_sources:
  - name: items
    source: csv
    path: "{}"
    sampling: sequential
    sample_size: 4
    seed: {seed}
scenario:
  - name: hit
    protocol: http
    method: POST
    endpoint: http://127.0.0.1:{sut_port}/consume
    body:
      code: "${{$items.code}}"
    validate:
      - response.status == 200
"#,
            csv_path.display()
        );
        let exec = Compiler::compile(&TestPlan::from_yaml_str(&yaml_seq_sub).unwrap()).unwrap();
        RunManager::new(exec, Arc::clone(&store))
            .execute()
            .await
            .unwrap();
        let mut guard = seen.lock().unwrap();
        assert_eq!(guard.len(), 6);
        assert_eq!(
            &guard[0..2],
            &guard[4..6],
            "epoch 1 must wrap in same Feistel order"
        );
        seq_runs.push(guard.clone());
        guard.clear();
    }
    assert_eq!(
        seq_runs[0], seq_runs[1],
        "same seed must yield identical sequential sample order"
    );
    assert_ne!(
        seq_runs[0], seq_runs[2],
        "different seed must permute sample selection"
    );

    // 5. LoadedTabularSource artifact unification inside execute_shard_stateless (sample_size + max_uses)
    let artifact_yaml = r#"
test: feistel.tabular_artifact
config:
  mock_strategy: disabled
  virtual_users: 4
  duration: 10s
data_sources:
  - name: art
    source: csv
    path: "inline_users.csv"
    sampling: shuffle
    sample_size: 12
    max_uses: 2
    on_exhausted: stop_vu
    seed: 555
scenario:
  - name: hit
    protocol: http
    method: POST
    endpoint: http://127.0.0.1:PORT/consume
    body:
      code: "${$art.code}"
    validate:
      - response.status == 200
"#
    .replace("PORT", &sut_port.to_string());
    let mut csv_bytes = String::from("code\n");
    for i in 0..40 {
        csv_bytes.push_str(&format!("art-{i:02}\n"));
    }
    let exec_art = Compiler::compile(&TestPlan::from_yaml_str(&artifact_yaml).unwrap()).unwrap();
    let mut artifacts = HashMap::new();
    artifacts.insert("inline_users.csv".to_string(), csv_bytes.into_bytes());
    let outcome = execute_shard_stateless(ShardExecutionSpec {
        plan: Arc::new(exec_art),
        vu_start: 0,
        vu_end: 4,
        total_vus: 4,
        run_start_epoch_ms: Utc::now().timestamp_millis(),
        profiles: Arc::new(ProfileRegistry::new(None, None)),
        resolved_variables: Arc::new(ResolvedVariables::default()),
        artifacts,
        distributed_feeds: HashMap::new(),
        lease_client: None,
        collector: Arc::new(StepTelemetryCollector::new("off")),
        trace_sink: Arc::new(BoundedTraceBuffer::new(1024 * 1024)),
        cancellation: CancellationToken::new(),
        live_handle_slot: None,
        active_vu_limit: None,
        graceful_stop: None,
        active_vu_counter: None,
    })
    .await
    .unwrap();
    assert_eq!(outcome.terminal_status, "Completed");
    {
        let guard = seen.lock().unwrap();
        assert_eq!(guard.len(), 24);
        let mut counts: HashMap<String, usize> = HashMap::new();
        for c in guard.iter() {
            *counts.entry(c.clone()).or_insert(0) += 1;
        }
        assert_eq!(counts.len(), 12);
        assert!(counts.values().all(|&c| c == 2));
    }

    sut_handle.stop(true).await;
}

#[tokio::test]
async fn test_feistel_ha_failover_bounded_and_unbounded_epoch_shuffle() {
    let dir = tempdir().unwrap();
    let cfg = StorageConfig {
        data_dir: dir.path().join("db"),
        ..Default::default()
    };
    let store = Arc::new(SqlStore::new(&cfg).unwrap());
    let profiles = Arc::new(SledProfileStore::new(Arc::clone(&store)).unwrap());
    let remote_blob: Arc<dyn FeedBlobStore> = Arc::new(SharedDirBlobStore {
        dir: dir.path().join("shared_blobs"),
    });
    let mgr1_feeds = Arc::new(
        FeedStore::new(
            dir.path().join("mgr1_feeds"),
            32 * 1024 * 1024,
            Some(Arc::clone(&remote_blob)),
        )
        .unwrap(),
    );
    let mgr2_feeds = Arc::new(
        FeedStore::new(
            dir.path().join("mgr2_feeds"),
            32 * 1024 * 1024,
            Some(Arc::clone(&remote_blob)),
        )
        .unwrap(),
    );

    let csv_2k = dir.path().join("rows_2k.csv");
    {
        use std::io::Write as _;
        let mut f = std::fs::File::create(&csv_2k).unwrap();
        writeln!(f, "id").unwrap();
        for i in 0..2000 {
            writeln!(f, "r-{i:04}").unwrap();
        }
    }
    let csv_50 = dir.path().join("rows_50.csv");
    {
        use std::io::Write as _;
        let mut f = std::fs::File::create(&csv_50).unwrap();
        writeln!(f, "id").unwrap();
        for i in 0..50 {
            writeln!(f, "e-{i:02}").unwrap();
        }
    }

    let cancel1 = CancellationToken::new();
    let mgr1_url = start_manager_grpc(
        Arc::clone(&store),
        Arc::clone(&profiles),
        Arc::clone(&mgr1_feeds),
        "mgr-1",
        cancel1.clone(),
    )
    .await;

    let cancel2 = CancellationToken::new();
    let mgr2_url = start_manager_grpc(
        Arc::clone(&store),
        Arc::clone(&profiles),
        Arc::clone(&mgr2_feeds),
        "mgr-2",
        cancel2.clone(),
    )
    .await;

    // Case A: Bounded shuffle (N=2000, k=80, max_uses=2 -> 160 total) with Primary crash mid-run
    let yaml_bounded = format!(
        r#"
test: feistel.ha_bounded
config:
  mock_strategy: required
  virtual_users: 2
  duration: 10s
data_sources:
  - name: feed
    source: csv
    path: "{}"
    sampling: shuffle
    sample_size: 80
    max_uses: 2
    lease_batch_size: 15
    on_exhausted: stop_vu
scenario:
  - name: ok
    protocol: http
    endpoint: /ok
    mock:
      response:
        status: 200
"#,
        csv_2k.display()
    );
    let registry = ProfileRegistry::new(Some(Arc::clone(&profiles)), None);
    let (_p, exec_a, res_a) = prepare_execution_plan(&yaml_bounded, None, None, &registry)
        .await
        .unwrap();
    let run_a = exec_a.run_id.clone();
    enqueue_distributed_run_with_feed_store(
        &store,
        &mgr1_feeds,
        &exec_a,
        &res_a,
        &yaml_bounded,
        Utc::now(),
    )
    .await
    .unwrap();

    // Also enqueue unbounded shuffle run BEFORE killing Manager 1 (N=50, no max_uses)
    let yaml_epoch = format!(
        r#"
test: feistel.ha_epoch
config:
  mock_strategy: required
  virtual_users: 2
data_sources:
  - name: feed
    source: csv
    path: "{}"
    sampling: shuffle
    lease_batch_size: 17
scenario:
  - name: ok
    protocol: http
    endpoint: /ok
    mock:
      response:
        status: 200
"#,
        csv_50.display()
    );
    let (_p2, exec_b, res_b) = prepare_execution_plan(&yaml_epoch, None, None, &registry)
        .await
        .unwrap();
    let run_b = exec_b.run_id.clone();
    enqueue_distributed_run_with_feed_store(
        &store,
        &mgr1_feeds,
        &exec_b,
        &res_b,
        &yaml_epoch,
        Utc::now(),
    )
    .await
    .unwrap();

    let failover_client = FailoverClusterClient::new(&format!("{mgr1_url},{mgr2_url}"), None);

    // Lease initial batches from Primary Manager 1 for both runs
    let mut bounded_spans = Vec::new();
    for _ in 0..3 {
        let b = failover_client
            .lease_batch(&run_a, "feed", 15)
            .await
            .unwrap();
        assert_eq!(b.spans.len(), 15);
        bounded_spans.extend(b.spans);
    }

    let mut epoch_spans = Vec::new();
    for _ in 0..2 {
        let b = failover_client
            .lease_batch(&run_b, "feed", 17)
            .await
            .unwrap();
        assert_eq!(b.spans.len(), 17);
        epoch_spans.extend(b.spans);
    }

    // Kill Primary Manager 1 mid-run!
    cancel1.cancel();
    tokio::time::sleep(Duration::from_millis(120)).await;

    // Complete Case A via Secondary Manager 2
    loop {
        let b = failover_client
            .lease_batch(&run_a, "feed", 15)
            .await
            .unwrap();
        bounded_spans.extend(b.spans);
        if b.exhausted && b.remaining == 0 {
            break;
        }
    }
    assert_eq!(bounded_spans.len(), 160);
    let ds_2k =
        atlasuri::engine::mapped_data_source::MappedDataSource::open(&csv_2k, "csv").unwrap();
    let mut counts_a: HashMap<String, usize> = HashMap::new();
    for sp in bounded_spans {
        let row = ds_2k.parse_span(sp).unwrap();
        *counts_a
            .entry(row["id"].as_str().unwrap().to_string())
            .or_insert(0) += 1;
    }
    assert_eq!(counts_a.len(), 80);
    assert!(counts_a.values().all(|&c| c == 2));

    // Continue Case B across epoch 0->1 boundary via Secondary Manager 2
    while epoch_spans.len() < 100 {
        let need = (100 - epoch_spans.len()).min(17) as u64;
        let b = failover_client
            .lease_batch(&run_b, "feed", need)
            .await
            .unwrap();
        assert!(!b.spans.is_empty());
        epoch_spans.extend(b.spans);
    }
    assert_eq!(epoch_spans.len(), 100);
    let ds_50 =
        atlasuri::engine::mapped_data_source::MappedDataSource::open(&csv_50, "csv").unwrap();
    let ep0: Vec<String> = epoch_spans[0..50]
        .iter()
        .map(|&sp| {
            ds_50.parse_span(sp).unwrap()["id"]
                .as_str()
                .unwrap()
                .to_string()
        })
        .collect();
    let ep1: Vec<String> = epoch_spans[50..100]
        .iter()
        .map(|&sp| {
            ds_50.parse_span(sp).unwrap()["id"]
                .as_str()
                .unwrap()
                .to_string()
        })
        .collect();
    assert_eq!(ep0.iter().collect::<HashSet<_>>().len(), 50);
    assert_eq!(ep1.iter().collect::<HashSet<_>>().len(), 50);
    assert_ne!(ep0, ep1);

    cancel2.cancel();
}
