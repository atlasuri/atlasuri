use actix_web::{App, HttpRequest, HttpResponse, HttpServer, web};
use atlasuri::admin::metrics::PrometheusMetrics;
use atlasuri::cluster::coordinator::ClusterCoordinator;
use atlasuri::cluster::manager_grpc::{
    ManagerGrpcService, enqueue_distributed_run_with_feed_store, serve_manager_grpc,
};
use atlasuri::cluster::worker_agent::{WorkerAgent, WorkerAgentConfig};
use atlasuri::dsl::dsl_parser::TestPlan;
use atlasuri::dsl::schema_check::find_unknown_test_plan_keys;
use atlasuri::engine::compiler::{Compiler, prepare_execution_plan};
use atlasuri::engine::config::StorageConfig;
use atlasuri::engine::feed_store::FeedStore;
use atlasuri::engine::manager::RunManager;
use atlasuri::engine::state::{RunState, StepResult, StepStatus};
use atlasuri::engine::storage::{ControlPlaneStore, SqlStore};
use atlasuri::profiles::{ProfileRegistry, SledProfileStore};
use chrono::Utc;
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::io::Write as _;
use std::net::TcpListener;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::tempdir;
use tokio_util::sync::CancellationToken;

fn make_store() -> (Arc<SqlStore>, tempfile::TempDir) {
    let dir = tempdir().unwrap();
    let cfg = StorageConfig {
        data_dir: dir.path().to_path_buf(),
        ..Default::default()
    };
    let store = Arc::new(SqlStore::new(&cfg).unwrap());
    (store, dir)
}

async fn execute_yaml(
    yaml: &str,
    store: Arc<SqlStore>,
    prom: Option<Arc<PrometheusMetrics>>,
) -> (String, RunState, Vec<StepResult>) {
    let plan = TestPlan::from_yaml_str(yaml).unwrap();
    let compiled = Compiler::compile(&plan).unwrap();
    let run_id = compiled.run_id.clone();
    let mut mgr = RunManager::new(compiled, Arc::clone(&store));
    if let Some(p) = prom {
        mgr = mgr.with_prometheus(p);
    }
    mgr.execute().await.unwrap();
    let raw_state = store.get_run_state(&run_id).unwrap().unwrap();
    let state: RunState = serde_json::from_str(&raw_state).unwrap();
    let results: Vec<StepResult> = store
        .get_run_results(&run_id)
        .unwrap()
        .into_iter()
        .filter_map(|s| serde_json::from_str(&s).ok())
        .collect();
    (run_id, state, results)
}

fn spawn_wire_capture_server(
    captured: Arc<Mutex<Vec<Value>>>,
    mode: &'static str,
    counter: Arc<AtomicUsize>,
) -> (String, actix_web::dev::ServerHandle) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = HttpServer::new(move || {
        let cap = Arc::clone(&captured);
        let cnt = Arc::clone(&counter);
        App::new().default_service(web::to(move |req: HttpRequest, body: web::Bytes| {
            let cap = Arc::clone(&cap);
            let cnt = Arc::clone(&cnt);
            async move {
                let seq = cnt.fetch_add(1, Ordering::SeqCst);
                let parsed: Value = serde_json::from_slice(&body)
                    .unwrap_or_else(|_| json!({ "raw": String::from_utf8_lossy(&body) }));
                let path = req.path().to_string();
                cap.lock()
                    .unwrap()
                    .push(json!({ "seq": seq, "path": path, "body": parsed }));

                match mode {
                    "ok" => HttpResponse::Ok().json(json!({ "ok": true, "seq": seq })),
                    "business_404_60pct" => {
                        if seq % 5 < 3 {
                            HttpResponse::NotFound().json(json!({ "error": "missing_record" }))
                        } else {
                            HttpResponse::Ok().json(json!({ "ok": true }))
                        }
                    }
                    "system_500_always" => {
                        HttpResponse::InternalServerError().json(json!({ "error": "db_down" }))
                    }
                    "sporadic_500_10pct" => {
                        if seq % 10 == 4 {
                            HttpResponse::InternalServerError()
                                .json(json!({ "error": "single_blip" }))
                        } else {
                            HttpResponse::Ok().json(json!({ "ok": true }))
                        }
                    }
                    "alternating_60pct_500_404" => {
                        // 2 x 500 then 1 x 404 -> 66% system failure rate, max 2 consecutive
                        if seq % 3 == 2 {
                            HttpResponse::NotFound().json(json!({ "error": "not_found" }))
                        } else {
                            HttpResponse::InternalServerError()
                                .json(json!({ "error": "upstream_down" }))
                        }
                    }
                    "fail_items_2_and_4" => {
                        let id = req.query_string();
                        if id.contains("item=bad-2") || id.contains("item=bad-4") {
                            HttpResponse::UnprocessableEntity()
                                .json(json!({ "error": "validation_rejected", "id": id }))
                        } else {
                            HttpResponse::Ok().json(json!({ "ok": true, "id": id }))
                        }
                    }
                    "recoverable_item_2" => {
                        let qs = req.query_string();
                        if path == "/recover" {
                            HttpResponse::Ok().json(json!({ "recovered": true }))
                        } else if qs.contains("item=recover-me") {
                            HttpResponse::Conflict().json(json!({ "error": "needs_recovery" }))
                        } else {
                            HttpResponse::Ok().json(json!({ "ok": true }))
                        }
                    }
                    _ => HttpResponse::Ok().json(json!({ "ok": true })),
                }
            }
        }))
    })
    .workers(2)
    .listen(listener)
    .unwrap()
    .run();

    let handle = server.handle();
    tokio::spawn(server);
    (format!("http://127.0.0.1:{port}"), handle)
}

#[test]
fn test_layer1_headerless_csv_iterations_circuit_breaker_and_loop_rejections() {
    // 1. Typo suggestions in schema_check
    let typo_yaml = r#"
test: l1.typos
config:
  iterationz: 2
  circuit_breaker:
    fail_rate_threshld: 0.5
data_sources:
  - name: rows
    source: csv
    path: foo.csv
    has_headers: false
    repat: once
scenario:
  - name: lp
    loop:
      count: 2
      continue_on_fail: true
    do:
      protocol: http
      endpoint: /ok
"#;
    let diags = find_unknown_test_plan_keys(typo_yaml).unwrap();
    assert!(diags.iter().any(|d| d.path == "config.iterationz" && d.suggestion.as_deref() == Some("iterations")));
    assert!(diags.iter().any(|d| d.path == "data_sources[0].has_headers"
        && d.suggestion.as_deref() == Some("has_header")));
    assert!(diags.iter().any(|d| d.path == "data_sources[0].repat" && d.suggestion.as_deref() == Some("repeat")));
    assert!(
        diags
            .iter()
            .any(|d| d.path == "scenario[0].loop.continue_on_fail"
                && d.suggestion.as_deref() == Some("continue_on_failure"))
    );

    // 2. Compiler rejections
    let invalid_plans = [
        // has_header on json
        r#"
test: bad.json_header
data_sources:
  - name: d
    source: json
    path: a.json
    has_header: false
scenario:
  - name: s
    protocol: script
    script: "1;"
"#,
        // columns when has_header is true (default)
        r#"
test: bad.cols_with_header
data_sources:
  - name: d
    source: csv
    path: a.csv
    columns: ["a", "b"]
scenario:
  - name: s
    protocol: script
    script: "1;"
"#,
        // empty columns list
        r#"
test: bad.empty_cols
data_sources:
  - name: d
    source: csv
    path: a.csv
    has_header: false
    columns: []
scenario:
  - name: s
    protocol: script
    script: "1;"
"#,
        // duplicate column name in ByName
        r#"
test: bad.dup_col_idx
data_sources:
  - name: d
    source: csv
    path: a.csv
    has_header: false
    columns:
      a: 0
      b: 0
scenario:
  - name: s
    protocol: script
    script: "1;"
"#,
        // duplicate column name in ByIndex
        r#"
test: bad.dup_col_name_by_idx
data_sources:
  - name: d
    source: csv
    path: a.csv
    has_header: false
    columns:
      0: user_id
      1: user_id
scenario:
  - name: s
    protocol: script
    script: "1;"
"#,
        // iterations: 0
        r#"
test: bad.iter_zero
config:
  iterations: 0
scenario:
  - name: s
    protocol: script
    script: "1;"
"#,
        // unknown iterations string
        r#"
test: bad.iter_str
config:
  iterations: forever_and_ever
scenario:
  - name: s
    protocol: script
    script: "1;"
"#,
        // until_eof without finite source (only faker)
        r#"
test: bad.until_eof_no_finite
config:
  iterations: until_eof
data_sources:
  - name: gen
    generator: faker
    fields:
      id: uuid
scenario:
  - name: s
    protocol: script
    script: "1;"
"#,
        // invalid repeat
        r#"
test: bad.repeat
data_sources:
  - name: d
    source: csv
    path: a.csv
    repeat: twice
scenario:
  - name: s
    protocol: script
    script: "1;"
"#,
        // repeat on faker
        r#"
test: bad.repeat_faker
data_sources:
  - name: d
    generator: faker
    repeat: once
    fields:
      id: uuid
scenario:
  - name: s
    protocol: script
    script: "1;"
"#,
        // repeat + max_uses together
        r#"
test: bad.repeat_and_max_uses
data_sources:
  - name: d
    source: csv
    path: a.csv
    repeat: once
    max_uses: 2
scenario:
  - name: s
    protocol: script
    script: "1;"
"#,
        // invalid circuit_breaker bounds
        r#"
test: bad.cb_window
config:
  circuit_breaker:
    window: 0s
scenario:
  - name: s
    protocol: script
    script: "1;"
"#,
        r#"
test: bad.cb_rate
config:
  circuit_breaker:
    failure_rate_threshold: 1.5
scenario:
  - name: s
    protocol: script
    script: "1;"
"#,
        r#"
test: bad.cb_min_samples
config:
  circuit_breaker:
    min_samples: 0
scenario:
  - name: s
    protocol: script
    script: "1;"
"#,
        r#"
test: bad.cb_consec
config:
  circuit_breaker:
    consecutive_failures: 0
scenario:
  - name: s
    protocol: script
    script: "1;"
"#,
        // invalid on_failure inside do: Multiple
        r#"
test: bad.do_on_failure
scenario:
  - name: lp
    loop:
      count: 2
    do:
      - name: s1
        protocol: script
        script: "1;"
        on_failure: missing_sibling
"#,
        // duplicate step names inside do: Multiple
        r#"
test: bad.do_dup_name
scenario:
  - name: lp
    loop:
      count: 2
    do:
      - name: same
        protocol: script
        script: "1;"
      - name: same
        protocol: script
        script: "2;"
"#,
    ];

    for raw in invalid_plans {
        let plan = TestPlan::from_yaml_str(raw).unwrap();
        assert!(
            Compiler::compile(&plan).is_err(),
            "Expected Compiler::compile to reject plan:\n{raw}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_headerless_csv_ordered_indexed_positional_one_row_and_width_mismatch_wire() {
    let dir = tempdir().unwrap();

    // Ordered + leading zeros + Unicode + quoted comma + secret token redaction
    let ordered_csv = dir.path().join("ordered.csv");
    {
        let mut f = std::fs::File::create(&ordered_csv).unwrap();
        writeln!(f, "\"00123\",\"Ada, L.\",top-secret-token-1,€uro").unwrap();
        writeln!(f, "\"00456\",\"Grace, H.\",top-secret-token-2,¥en").unwrap();
    }

    let captured = Arc::new(Mutex::new(Vec::new()));
    let counter = Arc::new(AtomicUsize::new(0));
    let (base_url, srv_handle) =
        spawn_wire_capture_server(Arc::clone(&captured), "ok", Arc::clone(&counter));

    // 1. Ordered columns + until_eof + secret variable scrubbing + ByName + ByIndex + positional col_0 + 1-row CSV + faker referential integrity
    let one_row_csv = dir.path().join("one_row.csv");
    {
        let mut f = std::fs::File::create(&one_row_csv).unwrap();
        writeln!(f, "00999,single@example.com,enterprise").unwrap();
    }

    let (store, _tmp) = make_store();
    let yaml_ordered = format!(
        r#"
test: csv.headerless_ordered_wire
config:
  mock_strategy: disabled
  iterations: until_eof
  trace_mode: full
data_sources:
  - name: users
    source: csv
    path: "{csv}"
    has_header: false
    columns: ["user_id", "display_name", "api_secret", "currency"]
scenario:
  - name: post_row
    protocol: http
    endpoint: "{base_url}/ingest"
    method: POST
    body:
      user_id: "${{users.user_id}}"
      display_name: "${{users.display_name}}"
      currency: "${{users.currency}}"
    validate:
      - response.status == 200
"#,
        csv = ordered_csv.to_str().unwrap(),
    );
    let (_rid, state, _res) = execute_yaml(&yaml_ordered, Arc::clone(&store), None).await;
    assert_eq!(state, RunState::Completed);

    {
        let mut reqs = captured.lock().unwrap();
        assert_eq!(reqs.len(), 2);
        let ids: BTreeSet<String> = reqs
            .iter()
            .map(|r| r["body"]["user_id"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(
            ids,
            ["00123", "00456"].into_iter().map(str::to_string).collect()
        );
        assert!(reqs.iter().any(|r| r["body"]["display_name"] == "Ada, L."));
        assert!(reqs.iter().any(|r| r["body"]["currency"] == "€uro"));
        reqs.clear();
    }

    // 2. Name -> index mapping (sparse subset) + Index -> name mapping + 1-row positional col_0.. + faker from_source
    let yaml_mapped_and_pos = format!(
        r#"
test: csv.headerless_maps_and_positional
config:
  mock_strategy: disabled
  iterations: until_eof
  strict_variables: true
data_sources:
  - name: by_name
    source: csv
    path: "{ordered}"
    has_header: false
    columns:
      uid: 0
      currency: 3
  - name: by_index
    source: csv
    path: "{ordered}"
    has_header: false
    repeat: forever
    columns:
      0: id
      1: full_name
  - name: pos_single
    source: csv
    path: "{one_row}"
    has_header: false
    repeat: forever
  - name: profile_gen
    generator: faker
    fields:
      linked_col0: "from_source(pos_single.col_0)"
      linked_tier: "from_source(pos_single.col_2)"
scenario:
  - name: post_mapped
    protocol: http
    endpoint: "{base_url}/mapped"
    method: POST
    body:
      uid: "${{by_name.uid}}"
      currency: "${{by_name.currency}}"
      full_name: "${{by_index.full_name}}"
      pos_col0: "${{pos_single.col_0}}"
      linked_col0: "${{profile_gen.linked_col0}}"
      linked_tier: "${{profile_gen.linked_tier}}"
    validate:
      - response.status == 200
"#,
        ordered = ordered_csv.to_str().unwrap(),
        one_row = one_row_csv.to_str().unwrap(),
    );
    let (_rid2, state2, _res2) = execute_yaml(&yaml_mapped_and_pos, Arc::clone(&store), None).await;
    assert_eq!(state2, RunState::Completed);
    {
        let reqs = captured.lock().unwrap();
        assert_eq!(reqs.len(), 2);
        assert_eq!(reqs[0]["body"]["pos_col0"], "00999");
        assert_eq!(reqs[0]["body"]["linked_col0"], "00999");
        assert_eq!(reqs[0]["body"]["linked_tier"], "enterprise");
    }

    // 3. Row-width mismatch in headerless CSV fails loudly at load time
    let bad_width_csv = dir.path().join("bad_width.csv");
    {
        let mut f = std::fs::File::create(&bad_width_csv).unwrap();
        writeln!(f, "a,b,c").unwrap();
        writeln!(f, "only_two,fields").unwrap();
    }
    let bad_yaml = format!(
        r#"
test: csv.headerless_bad_width
config:
  mock_strategy: required
data_sources:
  - name: bad
    source: csv
    path: "{}"
    has_header: false
    columns: ["c0", "c1", "c2"]
scenario:
  - name: s
    protocol: http
    endpoint: /ok
    mock:
      response:
        status: 200
"#,
        bad_width_csv.to_str().unwrap()
    );
    let (_rid3, state3, _) = execute_yaml(&bad_yaml, Arc::clone(&store), None).await;
    assert!(
        matches!(state3, RunState::Failed(ref m) if m.contains("2 columns, expected 3")),
        "Expected uniform width failure, got {state3:?}"
    );

    srv_handle.stop(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_iterations_until_eof_multi_vu_fixed_duration_and_distributed_cluster() {
    let dir = tempdir().unwrap();
    let csv15 = dir.path().join("rows15.csv");
    {
        let mut f = std::fs::File::create(&csv15).unwrap();
        for i in 0..15 {
            writeln!(f, "user-{i:02},acct-{i:02}").unwrap();
        }
    }

    let captured = Arc::new(Mutex::new(Vec::new()));
    let counter = Arc::new(AtomicUsize::new(0));
    let (base_url, srv_handle) =
        spawn_wire_capture_server(Arc::clone(&captured), "ok", Arc::clone(&counter));
    let (store, _tmp) = make_store();

    // 1. 4 VUs consume all 15 headerless rows with config.iterations: until_eof (zero duplicates)
    let eof_yaml = format!(
        r#"
test: iterations.until_eof_4vu
config:
  mock_strategy: disabled
  virtual_users: 4
  iterations: until_eof
data_sources:
  - name: accounts
    source: csv
    path: "{csv}"
    has_header: false
    columns: ["user_id", "account_id"]
scenario:
  - name: consume
    protocol: http
    endpoint: "{base_url}/consume"
    method: POST
    body:
      user_id: "${{accounts.user_id}}"
      account_id: "${{accounts.account_id}}"
    validate:
      - response.status == 200
"#,
        csv = csv15.to_str().unwrap()
    );
    let (_r1, s1, _) = execute_yaml(&eof_yaml, Arc::clone(&store), None).await;
    assert_eq!(s1, RunState::Completed);
    {
        let mut reqs = captured.lock().unwrap();
        assert_eq!(reqs.len(), 15, "All 15 rows must execute exactly once");
        let unique: BTreeSet<String> = reqs
            .iter()
            .map(|r| r["body"]["user_id"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(unique.len(), 15, "Must have zero duplicate dispatches");
        reqs.clear();
    }

    // 2. Fixed iterations: 3 across 4 VUs => 12 requests on wire
    let fixed_yaml = format!(
        r#"
test: iterations.fixed_3_by_4vu
config:
  mock_strategy: disabled
  virtual_users: 4
  iterations: 3
scenario:
  - name: ping
    protocol: http
    endpoint: "{base_url}/fixed"
    method: POST
    body:
      ok: true
    validate:
      - response.status == 200
"#
    );
    let (_r2, s2, _) = execute_yaml(&fixed_yaml, Arc::clone(&store), None).await;
    assert_eq!(s2, RunState::Completed);
    assert_eq!(captured.lock().unwrap().len(), 12);
    captured.lock().unwrap().clear();

    // 3. repeat: once + iterations: 10 stops cleanly at 15/1 = 15, vs 5-row file stopping at 5 < 10
    let csv5 = dir.path().join("rows5.csv");
    {
        let mut f = std::fs::File::create(&csv5).unwrap();
        writeln!(f, "id").unwrap();
        for i in 0..5 {
            writeln!(f, "r-{i}").unwrap();
        }
    }
    let repeat_stop_yaml = format!(
        r#"
test: iterations.repeat_once_stop_before_10
config:
  mock_strategy: disabled
  virtual_users: 1
  iterations: 10
data_sources:
  - name: rows
    source: csv
    path: "{csv}"
    repeat: once
scenario:
  - name: hit
    protocol: http
    endpoint: "{base_url}/once"
    method: POST
    body:
      id: "${{rows.id}}"
"#,
        csv = csv5.to_str().unwrap()
    );
    let (_r3, s3, _) = execute_yaml(&repeat_stop_yaml, Arc::clone(&store), None).await;
    assert_eq!(s3, RunState::Completed);
    assert_eq!(captured.lock().unwrap().len(), 5);
    captured.lock().unwrap().clear();

    // Explicit on_exhausted: fail with repeat: once fails on 6th attempt
    let repeat_fail_yaml = format!(
        r#"
test: iterations.repeat_once_fail
config:
  mock_strategy: disabled
  virtual_users: 1
  iterations: 6
data_sources:
  - name: rows
    source: csv
    path: "{csv}"
    repeat: once
    on_exhausted: fail
scenario:
  - name: hit
    protocol: http
    endpoint: "{base_url}/fail_exhaust"
    method: POST
    body:
      id: "${{rows.id}}"
"#,
        csv = csv5.to_str().unwrap()
    );
    let (_r4, s4, _) = execute_yaml(&repeat_fail_yaml, Arc::clone(&store), None).await;
    assert!(
        matches!(s4, RunState::Failed(ref msg) if msg.contains("exhausted")),
        "Expected exhaustion failure, got {s4:?}"
    );
    captured.lock().unwrap().clear();

    // 4. Distributed Cluster (Manager + 2 Workers over gRPC) with headerless CSV + until_eof
    let cluster_dir = tempdir().unwrap();
    let mgr_cfg = StorageConfig {
        data_dir: cluster_dir.path().join("mgr"),
        ..Default::default()
    };
    let mgr_store = Arc::new(SqlStore::new(&mgr_cfg).unwrap());
    let mgr_feeds = Arc::new(FeedStore::from_env(mgr_store.data_dir()).unwrap());
    let mgr_profiles = Arc::new(SledProfileStore::new(Arc::clone(&mgr_store)).unwrap());
    let mgr_prom = Arc::new(PrometheusMetrics::new());

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc_port = listener.local_addr().unwrap().port();
    let grpc_addr = format!("http://127.0.0.1:{grpc_port}");
    let coord = ClusterCoordinator::new(
        Arc::clone(&mgr_store),
        "mgr-headerless".to_string(),
        "localhost".to_string(),
        "http://127.0.0.1:8080".to_string(),
        grpc_addr.clone(),
        true,
    );
    coord
        .heartbeat_manager_once(5.0, 64.0, Utc::now())
        .await
        .unwrap();
    let cancel = CancellationToken::new();
    let grpc_service = ManagerGrpcService::new(
        Arc::clone(&mgr_store),
        Arc::clone(&mgr_profiles),
        coord.clone(),
        None,
        Some(Arc::clone(&mgr_prom)),
    )
    .with_feed_store(Arc::clone(&mgr_feeds));
    let grpc_cancel = cancel.clone();
    tokio::spawn(async move {
        let _ = serve_manager_grpc(listener, grpc_service, grpc_cancel).await;
    });

    for wid in ["w-1", "w-2"] {
        let mut wcfg = WorkerAgentConfig::remote_default(grpc_addr.clone(), 4);
        wcfg.worker_id = wid.to_string();
        wcfg.heartbeat_interval = Duration::from_millis(100);
        wcfg.poll_interval = Duration::from_millis(50);
        wcfg.resource_override = Some(Arc::new(|| (15.0, 200.0, 1000.0)));
        let c_tok = cancel.clone();
        tokio::spawn(async move {
            let _ = WorkerAgent::new(wcfg).run(c_tok).await;
        });
    }
    for _ in 0..100 {
        let workers = mgr_store.list_workers().await.unwrap();
        if ["w-1", "w-2"]
            .iter()
            .all(|id| workers.iter().any(|w| w.worker_id == *id))
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }

    let dist_yaml = format!(
        r#"
test: cluster.headerless_until_eof
config:
  mock_strategy: disabled
  virtual_users: 4
  iterations: until_eof
data_sources:
  - name: accounts
    source: csv
    path: "{csv}"
    has_header: false
    lease_batch_size: 3
    columns:
      user_id: 0
      account_id: 1
scenario:
  - name: post_dist
    protocol: http
    endpoint: "{base_url}/dist"
    method: POST
    body:
      user_id: "${{accounts.user_id}}"
      account_id: "${{accounts.account_id}}"
    validate:
      - response.status == 200
"#,
        csv = csv15.to_str().unwrap()
    );
    let registry = ProfileRegistry::new(Some(Arc::clone(&mgr_profiles)), None);
    let (_p, exec, resolved) = prepare_execution_plan(&dist_yaml, None, None, &registry)
        .await
        .unwrap();
    let dist_run_id = exec.run_id.clone();
    enqueue_distributed_run_with_feed_store(
        &mgr_store,
        &mgr_feeds,
        &exec,
        &resolved,
        &dist_yaml,
        Utc::now(),
    )
    .await
    .unwrap();

    for _ in 0..120 {
        let _ = coord.dispatch_queued_runs_once(Utc::now()).await;
        if let Ok(Some(raw)) = mgr_store.get_run_state(&dist_run_id)
            && let Ok(st) = serde_json::from_str::<RunState>(&raw)
            && matches!(st, RunState::Completed | RunState::Failed(_))
        {
            assert_eq!(st, RunState::Completed);
            break;
        }
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
    let final_st: RunState =
        serde_json::from_str(&mgr_store.get_run_state(&dist_run_id).unwrap().unwrap()).unwrap();
    assert_eq!(final_st, RunState::Completed);

    {
        let dist_reqs = captured.lock().unwrap();
        assert_eq!(
            dist_reqs.len(),
            15,
            "Distributed workers must consume all 15 headerless rows"
        );
        let unique_dist: BTreeSet<String> = dist_reqs
            .iter()
            .map(|r| r["body"]["user_id"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(
            unique_dist.len(),
            15,
            "Zero duplicates across distributed workers"
        );
    }

    // 5. iterations: until_eof combined with shorter duration stops cleanly on the earlier bound
    captured.lock().unwrap().clear();
    let eof_plus_duration_yaml = format!(
        r#"
test: iterations.until_eof_with_shorter_duration
config:
  mock_strategy: disabled
  virtual_users: 1
  iterations: until_eof
  duration: 80ms
data_sources:
  - name: accounts
    source: csv
    path: "{csv}"
    has_header: false
    columns: ["user_id", "account_id"]
scenario:
  - name: consume_slow
    protocol: http
    endpoint: "{base_url}/eof_dur"
    method: POST
    body:
      user_id: "${{accounts.user_id}}"
    validate:
      - response.status == 200
  - name: pace
    delay:
      duration: 35ms
"#,
        csv = csv15.to_str().unwrap()
    );
    let (_r5, s5, _) = execute_yaml(&eof_plus_duration_yaml, Arc::clone(&store), None).await;
    assert_eq!(s5, RunState::Completed);
    let early_count = captured.lock().unwrap().len();
    assert!(
        (1..15).contains(&early_count),
        "Expected duration: 80ms to stop until_eof before consuming all 15 rows, got {early_count}"
    );

    cancel.cancel();
    srv_handle.stop(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_circuit_breaker_business_404_vs_system_500_sporadic_and_rate_wire() {
    let dir = tempdir().unwrap();
    let csv30 = dir.path().join("rows30.csv");
    {
        let mut f = std::fs::File::create(&csv30).unwrap();
        writeln!(f, "id").unwrap();
        for i in 0..30 {
            writeln!(f, "id-{i:02}").unwrap();
        }
    }
    let (store, _tmp) = make_store();

    // 1. 404 Business Failures (60% of 15 rows): circuit breaker MUST NOT trip; all 15 complete
    let csv15 = dir.path().join("rows15.csv");
    {
        let mut f = std::fs::File::create(&csv15).unwrap();
        writeln!(f, "id").unwrap();
        for i in 0..15 {
            writeln!(f, "id-{i:02}").unwrap();
        }
    }
    let cap_404 = Arc::new(Mutex::new(Vec::new()));
    let cnt_404 = Arc::new(AtomicUsize::new(0));
    let (url_404, h_404) =
        spawn_wire_capture_server(Arc::clone(&cap_404), "business_404_60pct", cnt_404);
    let prom_404 = Arc::new(PrometheusMetrics::new());

    let yaml_404 = format!(
        r#"
test: cb.business_404_continues
config:
  mock_strategy: disabled
  virtual_users: 1
  iterations: until_eof
  fail_on_http_error: true
  trace_mode: full
  circuit_breaker:
    window: 10s
    min_samples: 5
    failure_rate_threshold: 0.4
    consecutive_failures: 2
data_sources:
  - name: items
    source: csv
    path: "{csv}"
scenario:
  - name: lookup
    protocol: http
    endpoint: "{url_404}/lookup?id=${{items.id}}"
    method: GET
"#,
        csv = csv15.to_str().unwrap()
    );
    let (_r1, s1, res1) =
        execute_yaml(&yaml_404, Arc::clone(&store), Some(Arc::clone(&prom_404))).await;
    assert_eq!(
        cap_404.lock().unwrap().len(),
        15,
        "All 15 requests must finish despite 60% 404s"
    );
    assert!(matches!(s1, RunState::Failed(ref msg) if !msg.contains("Circuit breaker tripped")));
    assert!(
        res1.iter()
            .any(|r| r.failure_class.as_deref() == Some("business"))
    );
    assert!(
        !prom_404
            .render(&atlasuri::admin::server::RunLimiter::new(1, 10))
            .contains("cb.business_404_continues")
    );
    h_404.stop(false).await;

    // 2. Continuous 500 System Failures across 30 rows: trips after ~5 failures (far < 30 requests)
    let cap_500 = Arc::new(Mutex::new(Vec::new()));
    let cnt_500 = Arc::new(AtomicUsize::new(0));
    let (url_500, h_500) =
        spawn_wire_capture_server(Arc::clone(&cap_500), "system_500_always", cnt_500);
    let prom_500 = Arc::new(PrometheusMetrics::new());

    let yaml_500 = format!(
        r#"
test: cb.system_500_trips_fast
config:
  mock_strategy: disabled
  virtual_users: 1
  iterations: until_eof
  trace_mode: full
  circuit_breaker:
    window: 15s
    min_samples: 10
    failure_rate_threshold: 0.5
    consecutive_failures: 5
data_sources:
  - name: items
    source: csv
    path: "{csv}"
scenario:
  - name: call_down
    protocol: http
    endpoint: "{url_500}/pay?id=${{items.id}}"
    method: GET
"#,
        csv = csv30.to_str().unwrap()
    );
    let (_r2, s2, res2) =
        execute_yaml(&yaml_500, Arc::clone(&store), Some(Arc::clone(&prom_500))).await;
    let sent_500 = cap_500.lock().unwrap().len();
    assert!(
        sent_500 <= 7,
        "Expected circuit breaker to halt 500 storm early (sent {sent_500}/30)"
    );
    assert!(
        matches!(s2, RunState::Failed(ref msg) if msg.contains("Circuit breaker tripped")),
        "Expected Circuit breaker tripped RunState, got {s2:?}"
    );
    assert!(
        res2.iter()
            .any(|r| r.failure_class.as_deref() == Some("system"))
    );
    assert!(
        prom_500
            .render(&atlasuri::admin::server::RunLimiter::new(1, 10))
            .contains("atlasuri_circuit_breaker_trips_total")
    );
    h_500.stop(false).await;

    // 3. Sporadic isolated 500s (10% rate, never consecutive): does NOT trip, all 20 run
    let csv20 = dir.path().join("rows20.csv");
    {
        let mut f = std::fs::File::create(&csv20).unwrap();
        writeln!(f, "id").unwrap();
        for i in 0..20 {
            writeln!(f, "s-{i:02}").unwrap();
        }
    }
    let cap_sporadic = Arc::new(Mutex::new(Vec::new()));
    let cnt_sporadic = Arc::new(AtomicUsize::new(0));
    let (url_sp, h_sp) = spawn_wire_capture_server(
        Arc::clone(&cap_sporadic),
        "sporadic_500_10pct",
        cnt_sporadic,
    );
    let yaml_sporadic = format!(
        r#"
test: cb.sporadic_500_no_trip
config:
  mock_strategy: disabled
  virtual_users: 1
  iterations: until_eof
  circuit_breaker:
    window: 10s
    min_samples: 10
    failure_rate_threshold: 0.5
    consecutive_failures: 3
data_sources:
  - name: items
    source: csv
    path: "{csv}"
scenario:
  - name: call_blip
    protocol: http
    endpoint: "{url_sp}/blip?id=${{items.id}}"
    method: GET
"#,
        csv = csv20.to_str().unwrap()
    );
    let (_r3, s3, _) = execute_yaml(&yaml_sporadic, Arc::clone(&store), None).await;
    assert_eq!(cap_sporadic.lock().unwrap().len(), 20);
    assert!(matches!(s3, RunState::Failed(ref msg) if !msg.contains("Circuit breaker tripped")));
    h_sp.stop(false).await;

    // 4. Alternating 500/500/404 (66% system rate, never >2 consecutive, consecutive_failures=20) -> trips on moving-window rate!
    let cap_alt = Arc::new(Mutex::new(Vec::new()));
    let cnt_alt = Arc::new(AtomicUsize::new(0));
    let (url_alt, h_alt) =
        spawn_wire_capture_server(Arc::clone(&cap_alt), "alternating_60pct_500_404", cnt_alt);
    let yaml_alt = format!(
        r#"
test: cb.rate_threshold_trips
config:
  mock_strategy: disabled
  virtual_users: 1
  iterations: until_eof
  circuit_breaker:
    window: 10s
    min_samples: 10
    failure_rate_threshold: 0.5
    consecutive_failures: 20
data_sources:
  - name: items
    source: csv
    path: "{csv}"
scenario:
  - name: call_degraded
    protocol: http
    endpoint: "{url_alt}/degraded?id=${{items.id}}"
    method: GET
"#,
        csv = csv30.to_str().unwrap()
    );
    let (_r4, s4, _) = execute_yaml(&yaml_alt, Arc::clone(&store), None).await;
    let sent_alt = cap_alt.lock().unwrap().len();
    assert!(
        sent_alt < 20,
        "Expected rate breaker to trip around min_samples=10 (sent {sent_alt}/30)"
    );
    assert!(
        matches!(s4, RunState::Failed(ref msg) if msg.contains("system failure rate")),
        "Expected rate threshold trip reason, got {s4:?}"
    );
    h_alt.stop(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_loop_continue_on_failure_do_on_failure_and_strict_variables_wire() {
    let (store, _tmp) = make_store();

    // 1. continue_on_failure: true runs all 5 items and triggers outer on_failure step
    let cap1 = Arc::new(Mutex::new(Vec::new()));
    let cnt1 = Arc::new(AtomicUsize::new(0));
    let (url1, h1) = spawn_wire_capture_server(Arc::clone(&cap1), "fail_items_2_and_4", cnt1);

    let yaml_continue = format!(
        r#"
test: loop.continue_on_failure_with_outer_recovery
config:
  mock_strategy: disabled
  trace_mode: full
scenario:
  - name: setup_items
    protocol: script
    script: |
      context.items = "[\"ok-1\",\"bad-2\",\"ok-3\",\"bad-4\",\"ok-5\"]";
  - name: batch_loop
    loop:
      over: item
      from: "${{items}}"
      continue_on_failure: true
    on_failure: summarize_failure
    do:
      - name: submit_item
        protocol: http
        endpoint: "{url1}/submit?item=${{item}}"
        method: GET
        validate:
          - response.status == 200
  - name: should_skip
    protocol: script
    script: |
      context.after_loop = "ran";
  - name: summarize_failure
    protocol: script
    script: |
      context.outer_recovered = "true";
"#,
    );
    let (_r1, s1, res1) = execute_yaml(&yaml_continue, Arc::clone(&store), None).await;
    assert_eq!(s1, RunState::Completed);
    assert_eq!(
        cap1.lock().unwrap().len(),
        5,
        "All 5 loop items must run on the wire"
    );
    assert!(
        res1.iter()
            .any(|r| r.step_name == "summarize_failure" && matches!(r.status, StepStatus::Success))
    );
    assert!(
        res1.iter()
            .filter(|r| r.step_name == "submit_item" && matches!(r.status, StepStatus::Failed(_)))
            .count()
            == 2
    );
    h1.stop(false).await;

    // 2. Without outer on_failure, loop.continue_on_failure: true fails loudly with failed count summary
    let cap2 = Arc::new(Mutex::new(Vec::new()));
    let cnt2 = Arc::new(AtomicUsize::new(0));
    let (url2, h2) = spawn_wire_capture_server(Arc::clone(&cap2), "fail_items_2_and_4", cnt2);
    let yaml_continue_no_handler = format!(
        r#"
test: loop.continue_on_failure_fails_loudly
config:
  mock_strategy: disabled
scenario:
  - name: setup_items
    protocol: script
    script: |
      context.items = "[\"ok-1\",\"bad-2\",\"ok-3\",\"bad-4\",\"ok-5\"]";
  - name: batch_loop
    loop:
      over: item
      from: "${{items}}"
      continue_on_failure: true
    do:
      - name: submit_item
        protocol: http
        endpoint: "{url2}/submit?item=${{item}}"
        method: GET
"#,
    );
    let (_r2, s2, _) = execute_yaml(&yaml_continue_no_handler, Arc::clone(&store), None).await;
    assert_eq!(cap2.lock().unwrap().len(), 5);
    assert!(
        matches!(s2, RunState::Failed(ref msg) if msg.contains("recorded 2/5 failed iteration(s)")),
        "Expected 'recorded 2/5 failed iteration(s)', got {s2:?}"
    );
    h2.stop(false).await;

    // 3. Default continue_on_failure: false stops immediately on item 2
    let cap3 = Arc::new(Mutex::new(Vec::new()));
    let cnt3 = Arc::new(AtomicUsize::new(0));
    let (url3, h3) = spawn_wire_capture_server(Arc::clone(&cap3), "fail_items_2_and_4", cnt3);
    let yaml_stop_first = format!(
        r#"
test: loop.default_stop_on_first_failure
config:
  mock_strategy: disabled
scenario:
  - name: setup_items
    protocol: script
    script: |
      context.items = "[\"ok-1\",\"bad-2\",\"ok-3\",\"bad-4\",\"ok-5\"]";
  - name: batch_loop
    loop:
      over: item
      from: "${{items}}"
    do:
      - name: submit_item
        protocol: http
        endpoint: "{url3}/submit?item=${{item}}"
        method: GET
"#,
    );
    let (_r3, s3, _) = execute_yaml(&yaml_stop_first, Arc::clone(&store), None).await;
    assert_eq!(
        cap3.lock().unwrap().len(),
        2,
        "Default loop must stop at bad-2"
    );
    assert!(matches!(s3, RunState::Failed(_)));
    h3.stop(false).await;

    // 4. Inner do: sibling on_failure recovery recovers item and loop finishes Completed
    let cap4 = Arc::new(Mutex::new(Vec::new()));
    let cnt4 = Arc::new(AtomicUsize::new(0));
    let (url4, h4) = spawn_wire_capture_server(Arc::clone(&cap4), "recoverable_item_2", cnt4);
    let yaml_do_recovery = format!(
        r#"
test: loop.do_sibling_on_failure_recovery
config:
  mock_strategy: disabled
scenario:
  - name: setup_items
    protocol: script
    script: |
      context.items = "[\"ok-1\",\"recover-me\",\"ok-3\"]";
  - name: batch_loop
    loop:
      over: item
      from: "${{items}}"
    do:
      - name: try_primary
        protocol: http
        endpoint: "{url4}/primary?item=${{item}}"
        method: GET
        on_failure: fallback_recover
        on_success: done_step
      - name: fallback_recover
        protocol: http
        endpoint: "{url4}/recover?item=${{item}}"
        method: GET
      - name: done_step
        protocol: script
        script: |
          context.done = "yes";
"#,
    );
    let (_r4, s4, _res4) = execute_yaml(&yaml_do_recovery, Arc::clone(&store), None).await;
    assert_eq!(s4, RunState::Completed);
    let paths: Vec<String> = cap4
        .lock()
        .unwrap()
        .iter()
        .map(|r| r["path"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(paths, vec!["/primary", "/primary", "/recover", "/primary"]);
    h4.stop(false).await;

    // 5. strict_variables: true inside loop with continue_on_failure: true records business failure on missing key and still sends valid items
    let cap5 = Arc::new(Mutex::new(Vec::new()));
    let cnt5 = Arc::new(AtomicUsize::new(0));
    let (url5, h5) = spawn_wire_capture_server(Arc::clone(&cap5), "ok", cnt5);
    let yaml_strict_loop = format!(
        r#"
test: loop.strict_variables_continue_on_failure
config:
  mock_strategy: disabled
  strict_variables: true
  trace_mode: full
scenario:
  - name: setup_items
    protocol: script
    script: |
      context.items = "[{{\"id\":\"a\"}},{{}},{{\"id\":\"c\"}}]";
  - name: batch_loop
    loop:
      over: item
      from: "${{items}}"
      continue_on_failure: true
    do:
      - name: send_item
        protocol: http
        endpoint: "{url5}/item?id=${{item.id}}"
        method: GET
"#,
    );
    let (_r5, s5, res5) = execute_yaml(&yaml_strict_loop, Arc::clone(&store), None).await;
    assert_eq!(
        cap5.lock().unwrap().len(),
        2,
        "Items 0 and 2 hit wire while item 1 fails strict check"
    );
    assert!(
        matches!(s5, RunState::Failed(ref msg) if msg.contains("recorded 1/3 failed iteration(s)"))
    );
    let strict_fail = res5
        .iter()
        .find(|r| r.step_name == "send_item" && matches!(r.status, StepStatus::Failed(_)))
        .unwrap();
    assert_eq!(strict_fail.failure_class.as_deref(), Some("business"));
    h5.stop(false).await;
}
