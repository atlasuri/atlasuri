use actix_web::{App, HttpRequest, HttpResponse, HttpServer, web};
use atlasuri::dsl::dsl_parser::TestPlan;
use atlasuri::engine::compiler::Compiler;
use atlasuri::engine::config::StorageConfig;
use atlasuri::engine::manager::RunManager;
use atlasuri::engine::state::{RunState, StepResult, StepStatus};
use atlasuri::engine::storage::SqlStore;
use std::net::TcpListener;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tempfile::tempdir;

fn make_store() -> (Arc<SqlStore>, tempfile::TempDir) {
    let dir = tempdir().unwrap();
    let cfg = StorageConfig {
        data_dir: dir.path().to_path_buf(),
        ..Default::default()
    };
    let store = Arc::new(SqlStore::new(&cfg).unwrap());
    (store, dir)
}

async fn execute_yaml(yaml: &str, store: Arc<SqlStore>) -> (String, RunState, Vec<StepResult>) {
    let plan = TestPlan::from_yaml_str(yaml).unwrap();
    let compiled = Compiler::compile(&plan).unwrap();
    let run_id = compiled.run_id.clone();
    let mgr = RunManager::new(compiled, Arc::clone(&store));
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

fn find_closed_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    port
}

fn spawn_method_capture_server(
    methods: Arc<Mutex<Vec<String>>>,
    flaky_attempts: Arc<AtomicUsize>,
) -> (u16, actix_web::dev::ServerHandle) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = HttpServer::new(move || {
        let methods = Arc::clone(&methods);
        let flaky_attempts = Arc::clone(&flaky_attempts);
        App::new().default_service(web::to(move |req: HttpRequest| {
            let methods = Arc::clone(&methods);
            let flaky_attempts = Arc::clone(&flaky_attempts);
            async move {
                methods.lock().unwrap().push(req.method().to_string());
                match req.path() {
                    "/flaky" => {
                        let attempt = flaky_attempts.fetch_add(1, Ordering::SeqCst);
                        if attempt == 0 {
                            HttpResponse::ServiceUnavailable()
                                .json(serde_json::json!({ "error": "temporary_outage" }))
                        } else {
                            HttpResponse::Ok().json(serde_json::json!({ "ok": true }))
                        }
                    }
                    "/bad-request" => {
                        HttpResponse::BadRequest().json(serde_json::json!({ "error": "invalid" }))
                    }
                    _ => HttpResponse::Ok().json(serde_json::json!({ "ok": true })),
                }
            }
        }))
    })
    .listen(listener)
    .unwrap()
    .run();
    let handle = server.handle();
    tokio::spawn(server);
    (port, handle)
}

#[tokio::test]
async fn test_non_retryable_config_and_script_errors_fail_fast_without_circuit_breaker_trip() {
    let (store, _dir) = make_store();

    // 1. Unknown HTTP method fails on attempt 1 with error_kind="config" and failure_class="business"
    let yaml_bad_method = r#"
test: error.http_bad_method_fast_fail
config:
  mock_strategy: disabled
  virtual_users: 1
  trace_mode: full
scenario:
  - name: bad_method_step
    protocol: http
    endpoint: http://127.0.0.1:1/never
    method: FOOBAR
    retry:
      max_attempts: 4
      delay: 500ms
"#;
    let start = Instant::now();
    let (_r1, s1, res1) = execute_yaml(yaml_bad_method, Arc::clone(&store)).await;
    assert!(
        start.elapsed() < Duration::from_millis(450),
        "bad HTTP method should fail fast without sleeping for retries"
    );
    assert!(matches!(s1, RunState::Failed(_)));
    let step1: Vec<_> = res1
        .iter()
        .filter(|r| r.step_name == "bad_method_step")
        .collect();
    assert_eq!(step1.len(), 1);
    assert_eq!(step1[0].retry_attempt, 1);
    assert_eq!(step1[0].failure_class.as_deref(), Some("business"));
    assert_eq!(step1[0].error_kind.as_deref(), Some("config"));
    assert!(matches!(
        &step1[0].status,
        StepStatus::Failed(msg) if msg.contains("Unsupported HTTP method 'FOOBAR'")
    ));

    // 2. Rhai script error fails on attempt 1 with error_kind="business" and does not trip CB
    let yaml_script = r#"
test: error.script_fast_fail_no_cb_trip
config:
  mock_strategy: disabled
  virtual_users: 1
  iterations: 3
  trace_mode: full
  circuit_breaker:
    window: 10s
    min_samples: 2
    failure_rate_threshold: 0.5
    consecutive_failures: 2
scenario:
  - name: broken_script
    protocol: script
    script: |
      throw "boom_business_error";
    retry:
      max_attempts: 4
      delay: 500ms
"#;
    let start = Instant::now();
    let (_r2, s2, res2) = execute_yaml(yaml_script, Arc::clone(&store)).await;
    assert!(start.elapsed() < Duration::from_millis(450));
    assert!(
        matches!(s2, RunState::Failed(ref msg) if !msg.contains("Circuit breaker tripped")),
        "script errors must not trip system circuit breaker, got {s2:?}"
    );
    let broken_steps: Vec<_> = res2
        .iter()
        .filter(|r| r.step_name == "broken_script")
        .collect();
    assert_eq!(broken_steps.len(), 3, "all 3 iterations must execute");
    for sr in broken_steps {
        assert_eq!(sr.retry_attempt, 1);
        assert_eq!(sr.failure_class.as_deref(), Some("business"));
        assert_eq!(sr.error_kind.as_deref(), Some("business"));
    }

    // 3. Postgres step missing query fails on attempt 1 with error_kind="config"
    let yaml_pg = r#"
test: error.postgres_missing_query_fast_fail
config:
  mock_strategy: disabled
  virtual_users: 1
  trace_mode: full
scenario:
  - name: pg_missing_query
    protocol: postgres
    endpoint: postgres://127.0.0.1:1/db
    retry:
      max_attempts: 3
      delay: 500ms
"#;
    let start = Instant::now();
    let (_r3, _s3, res3) = execute_yaml(yaml_pg, Arc::clone(&store)).await;
    assert!(start.elapsed() < Duration::from_millis(450));
    assert_eq!(res3.len(), 1);
    assert_eq!(res3[0].retry_attempt, 1);
    assert_eq!(res3[0].error_kind.as_deref(), Some("config"));
    assert_eq!(res3[0].failure_class.as_deref(), Some("business"));

    // 4. mock_strategy: required missing mock fails on attempt 1 with error_kind="config"
    let yaml_missing_mock = r#"
test: error.missing_mock_fast_fail
config:
  mock_strategy: required
  virtual_users: 1
  trace_mode: full
scenario:
  - name: no_mock_step
    protocol: http
    endpoint: /api/items
    retry:
      max_attempts: 3
      delay: 500ms
"#;
    let start = Instant::now();
    let (_r4, _s4, res4) = execute_yaml(yaml_missing_mock, Arc::clone(&store)).await;
    assert!(start.elapsed() < Duration::from_millis(450));
    assert_eq!(res4.len(), 1);
    assert_eq!(res4[0].retry_attempt, 1);
    assert_eq!(res4[0].error_kind.as_deref(), Some("config"));
    assert_eq!(res4[0].failure_class.as_deref(), Some("business"));
}

#[tokio::test]
async fn test_real_http_head_options_and_retry_on_vs_transport_error() {
    let (store, _dir) = make_store();
    let captured_methods = Arc::new(Mutex::new(Vec::new()));
    let flaky_attempts = Arc::new(AtomicUsize::new(0));
    let (port, handle) =
        spawn_method_capture_server(Arc::clone(&captured_methods), Arc::clone(&flaky_attempts));
    let closed_port = find_closed_port();

    let yaml = format!(
        r#"
test: error.real_http_verbs_and_retry
config:
  mock_strategy: disabled
  virtual_users: 1
  trace_mode: full
scenario:
  - name: head_probe
    protocol: http
    endpoint: "http://127.0.0.1:{port}/health"
    method: HEAD
  - name: options_probe
    protocol: http
    endpoint: "http://127.0.0.1:{port}/health"
    method: OPTIONS
  - name: flaky_503_recovers
    protocol: http
    endpoint: "http://127.0.0.1:{port}/flaky"
    method: GET
    retry:
      max_attempts: 3
      delay: 15ms
      retry_on: [503]
  - name: bad_req_no_retry
    protocol: http
    endpoint: "http://127.0.0.1:{port}/bad-request"
    method: GET
    retry:
      max_attempts: 3
      delay: 15ms
      retry_on: [503]
    on_failure: unreachable_retries
  - name: unreachable_retries
    protocol: http
    endpoint: "http://127.0.0.1:{closed_port}/down"
    method: GET
    retry:
      max_attempts: 3
      delay: 15ms
      retry_on: [503]
"#
    );

    let (_run_id, _state, results) = execute_yaml(&yaml, store).await;
    handle.stop(false).await;

    let methods = captured_methods.lock().unwrap().clone();
    assert!(
        methods.contains(&"HEAD".to_string()),
        "HEAD verb must reach wire, got {methods:?}"
    );
    assert!(
        methods.contains(&"OPTIONS".to_string()),
        "OPTIONS verb must reach wire, got {methods:?}"
    );
    assert_eq!(flaky_attempts.load(Ordering::SeqCst), 2);

    let bad_req: Vec<_> = results
        .iter()
        .filter(|r| r.step_name == "bad_req_no_retry")
        .collect();
    assert_eq!(bad_req.len(), 1);
    assert_eq!(bad_req[0].failure_class.as_deref(), Some("business"));

    let unreachable: Vec<_> = results
        .iter()
        .filter(|r| r.step_name == "unreachable_retries")
        .collect();
    assert_eq!(
        unreachable.len(),
        3,
        "transport error must remain eligible for retry even when retry_on=[503]"
    );
    for sr in unreachable {
        assert_eq!(sr.failure_class.as_deref(), Some("system"));
        assert_eq!(sr.error_kind.as_deref(), Some("transport"));
    }
}

#[tokio::test]
async fn test_retry_backoff_sleep_respects_cancellation_token() {
    let (store, _dir) = make_store();
    let closed_port = find_closed_port();
    let yaml = format!(
        r#"
test: error.retry_backoff_cancellable
config:
  mock_strategy: disabled
  virtual_users: 1
  trace_mode: full
scenario:
  - name: long_retry_sleep
    protocol: http
    endpoint: "http://127.0.0.1:{closed_port}/down"
    method: GET
    retry:
      max_attempts: 5
      delay: 10s
"#
    );
    let plan = TestPlan::from_yaml_str(&yaml).unwrap();
    let compiled = Compiler::compile(&plan).unwrap();
    let run_id = compiled.run_id.clone();
    let store_cancel = Arc::clone(&store);
    let mgr = RunManager::new(compiled, store);

    let start = Instant::now();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(150)).await;
        let cancelled = serde_json::to_string(&RunState::Cancelled).unwrap();
        let _ = store_cancel.set_run_state(&run_id, &cancelled);
    });
    mgr.execute().await.unwrap();
    let elapsed = start.elapsed();
    assert!(
        elapsed < Duration::from_millis(1500),
        "cancellation must interrupt 10s retry backoff promptly, took {elapsed:?}"
    );
}

#[tokio::test]
async fn test_grpc_config_error_fails_fast_vs_transport_retries() {
    let (store, _dir) = make_store();
    let closed_port = find_closed_port();

    let yaml = format!(
        r#"
test: error.grpc_config_vs_transport
config:
  mock_strategy: disabled
  virtual_users: 1
  trace_mode: full
scenario:
  - name: grpc_missing_service
    protocol: grpc
    endpoint: "http://127.0.0.1:{closed_port}"
    retry:
      max_attempts: 3
      delay: 500ms
    on_failure: grpc_unreachable
  - name: grpc_unreachable
    protocol: grpc
    endpoint: "http://127.0.0.1:{closed_port}"
    service: demo.Echo/Say
    retry:
      max_attempts: 2
      delay: 20ms
"#
    );

    let start = Instant::now();
    let (_run_id, _state, results) = execute_yaml(&yaml, store).await;
    assert!(
        start.elapsed() < Duration::from_millis(3000),
        "grpc missing service should not sleep for 3x500ms retries"
    );

    let missing_svc: Vec<_> = results
        .iter()
        .filter(|r| r.step_name == "grpc_missing_service")
        .collect();
    assert_eq!(missing_svc.len(), 1);
    assert_eq!(missing_svc[0].retry_attempt, 1);
    assert_eq!(missing_svc[0].failure_class.as_deref(), Some("business"));
    assert_eq!(missing_svc[0].error_kind.as_deref(), Some("config"));

    let unreachable: Vec<_> = results
        .iter()
        .filter(|r| r.step_name == "grpc_unreachable")
        .collect();
    assert_eq!(unreachable.len(), 2);
    for sr in unreachable {
        assert_eq!(sr.failure_class.as_deref(), Some("system"));
        assert_eq!(sr.error_kind.as_deref(), Some("transport"));
    }
}

#[tokio::test]
async fn test_poll_loop_fails_fast_on_non_retryable_config_error() {
    let (store, _dir) = make_store();
    let yaml = r#"
test: error.poll_non_retryable_config
config:
  mock_strategy: disabled
  virtual_users: 1
  trace_mode: full
scenario:
  - name: poll_bad_method
    protocol: http
    endpoint: http://127.0.0.1:1/status
    method: BOGUS
    poll:
      within: 5s
      interval: 100ms
      max_attempts: 10
      until:
        - response.status == 200
"#;
    let start = Instant::now();
    let (_run_id, state, results) = execute_yaml(yaml, store).await;
    assert!(
        start.elapsed() < Duration::from_millis(500),
        "poll loop must fail fast on non-retryable config error"
    );
    assert!(matches!(state, RunState::Failed(_)));
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].retry_attempt, 1);
    assert_eq!(results[0].failure_class.as_deref(), Some("business"));
    assert_eq!(results[0].error_kind.as_deref(), Some("config"));
}

#[tokio::test]
async fn test_kafka_observe_503_classified_as_system_and_trips_circuit_breaker() {
    let (store, _dir) = make_store();
    let yaml = r#"
test: error.kafka_observe_503_trips_cb
config:
  mock_strategy: required
  virtual_users: 1
  iterations: 6
  trace_mode: full
  circuit_breaker:
    window: 10s
    min_samples: 2
    failure_rate_threshold: 0.5
    consecutive_failures: 2
scenario:
  - name: watch_events
    protocol: kafka
    mode: observe
    topic: orders.events
    within: 200ms
    observe:
      partitions: [0]
      min_count: 1
    mock:
      response:
        status: 503
        body:
          error: broker_unavailable
"#;
    let (_run_id, state, results) = execute_yaml(yaml, store).await;
    assert!(
        matches!(state, RunState::Failed(ref msg) if msg.contains("Circuit breaker tripped")),
        "expected kafka observe 503 outages to trip circuit breaker, got {state:?}"
    );
    let watch_results: Vec<_> = results
        .iter()
        .filter(|r| r.step_name == "watch_events")
        .collect();
    assert!(
        !watch_results.is_empty() && watch_results.len() <= 3,
        "circuit breaker should halt iterations early, got {}",
        watch_results.len()
    );
    for sr in watch_results {
        assert_eq!(sr.failure_class.as_deref(), Some("system"));
        assert_eq!(sr.error_kind.as_deref(), Some("transport"));
    }
}
