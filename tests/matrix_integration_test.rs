use atlasuri::dsl::dsl_parser::TestPlan;
use atlasuri::dsl::schema_check::find_unknown_test_plan_keys;
use atlasuri::engine::compiler::Compiler;
use atlasuri::engine::config::StorageConfig;
use atlasuri::engine::manager::RunManager;
use atlasuri::engine::state::{RunState, StepResult, StepStatus};
use atlasuri::engine::storage::SqlStore;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tempfile::tempdir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Mutex;

fn make_temp_store() -> (Arc<SqlStore>, tempfile::TempDir) {
    let temp = tempdir().unwrap();
    let cfg = StorageConfig {
        data_dir: temp.path().to_path_buf(),
        ..Default::default()
    };
    let store = Arc::new(SqlStore::new(&cfg).unwrap());
    (store, temp)
}

#[test]
fn observe_load_warnings_and_step_timeout_hints() {
    let no_observe = atlasuri::mcp::server::validate_dsl_payload(
        "test: no.observe\nconfig: {virtual_users: 2}\nscenario:\n  - name: send\n    protocol: kafka\n    topic: orders\n",
    );
    assert_eq!(no_observe["warnings"], serde_json::json!([]));
    let scenario = "scenario:\n  - name: watch\n    protocol: kafka\n    mode: observe\n    topic: orders\n    within: 1s\n";
    for (config, expected) in [
        ("", false),
        ("config: {virtual_users: 1, iterations: 2}\n", false),
        ("config: {virtual_users: 2}\n", true),
        ("config: {duration: 1s}\n", true),
    ] {
        let yaml = format!("test: observe.warning\n{config}{scenario}");
        let result = atlasuri::mcp::server::validate_dsl_payload(&yaml);
        assert_eq!(result["valid"], true, "{result}");
        let warnings = result["warnings"].as_array().unwrap();
        assert_eq!(!warnings.is_empty(), expected, "{result}");
        if expected {
            assert_eq!(warnings[0]["code"], "observe_skipped_in_load_test");
            assert_eq!(warnings[0]["step"], "watch");
        }
    }
    let nested = "test: nested\nconfig: {virtual_users: 2}\nscenario:\n  - name: repeat\n    loop: {count: 1}\n    do:\n      - name: watch\n        protocol: eventhub\n        mode: observe\n        topic: orders\n        within: 1s\n";
    let result = atlasuri::mcp::server::validate_dsl_payload(nested);
    assert_eq!(result["warnings"][0]["step"], "watch", "{result}");

    for yaml in [
        "test: typo\nconfig: {step_timeout: 5s}\nscenario:\n  - name: one\n    protocol: http\n    step_timeout: 1s\n",
        "test: typo\nscenario:\n  - name: repeat\n    loop: {count: 1}\n    do:\n      - name: inner\n        protocol: http\n        step_timeout: 1s\n",
    ] {
        let diagnostics = find_unknown_test_plan_keys(yaml).unwrap();
        assert_eq!(diagnostics.len(), 1, "{diagnostics:?}");
        assert_eq!(diagnostics[0].suggestion.as_deref(), Some("timeout"));
        assert!(
            diagnostics[0]
                .to_string()
                .contains("did you mean 'timeout'")
        );
    }
}

#[test]
fn cli_reports_observe_warning_and_timeout_hint() {
    let dir = tempdir().unwrap();
    let plan = dir.path().join("plan.yaml");
    let yaml = "test: cli.warning\nconfig: {virtual_users: 2, mock_strategy: required}\nscenario:\n  - name: watch\n    protocol: kafka\n    mode: observe\n    topic: orders\n    within: 1s\n";
    std::fs::write(&plan, yaml).unwrap();
    let bin = env!("CARGO_BIN_EXE_atlasuri");
    let validate = std::process::Command::new(bin)
        .env("RUST_LOG", "off")
        .args(["validate", "--plan", plan.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(validate.status.success());
    let output: Value = serde_json::from_slice(&validate.stdout).unwrap();
    assert_eq!(
        output["warnings"][0]["code"],
        "observe_skipped_in_load_test"
    );
    let run = std::process::Command::new(bin)
        .env("RUST_LOG", "off")
        .args(["run", "--plan", plan.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(
        run.status.success(),
        "{}",
        String::from_utf8_lossy(&run.stderr)
    );
    assert!(String::from_utf8_lossy(&run.stderr).contains("observe_skipped_in_load_test"));
    std::fs::write(
        &plan,
        "test: cli.typo\nscenario:\n  - name: one\n    protocol: http\n    step_timeout: 1s\n",
    )
    .unwrap();
    let validate = std::process::Command::new(bin)
        .env("RUST_LOG", "off")
        .args(["validate", "--plan", plan.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(!validate.status.success());
    assert!(String::from_utf8_lossy(&validate.stdout).contains("did you mean 'timeout'"));
}

async fn execute_yaml(yaml: &str, store: Arc<SqlStore>) -> (String, RunState, Vec<StepResult>) {
    let plan = TestPlan::from_yaml_str(yaml).unwrap();
    let exec = Compiler::compile(&plan).unwrap();
    let run_id = exec.run_id.clone();
    store
        .store_run(&run_id, &serde_json::to_string(&exec).unwrap())
        .unwrap();

    let manager = RunManager::new(exec, store.clone());
    manager.execute().await.unwrap();

    let raw_state = store.get_run_state(&run_id).unwrap().unwrap();
    let state: RunState = serde_json::from_str(&raw_state).unwrap();

    let raw_results = store.get_run_results(&run_id).unwrap();
    let mut results: Vec<StepResult> = raw_results
        .into_iter()
        .map(|s| serde_json::from_str(&s).unwrap())
        .collect();
    results.sort_by_key(|r| (r.executed_at, r.vu_id, r.iteration, r.retry_attempt));

    (run_id, state, results)
}

async fn free_closed_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    port
}

#[derive(Debug, Clone)]
struct CapturedHttpRequest {
    method: String,
    path: String,
    headers: HashMap<String, String>,
    raw_header_lines: Vec<String>,
    body: Vec<u8>,
}

async fn read_full_http_request(socket: &mut TcpStream) -> Option<CapturedHttpRequest> {
    let mut buf = Vec::with_capacity(4096);
    let mut chunk = [0u8; 4096];
    let header_end;

    loop {
        let n = socket.read(&mut chunk).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&chunk[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            header_end = pos + 4;
            break;
        }
    }

    let head = String::from_utf8_lossy(&buf[..header_end - 4]).to_string();
    let mut lines = head.lines();
    let request_line = lines.next()?.to_string();
    let mut req_parts = request_line.split_whitespace();
    let method = req_parts.next()?.to_string();
    let path = req_parts.next()?.to_string();

    let mut headers = HashMap::new();
    let mut raw_header_lines = Vec::new();
    let mut content_length: usize = 0;

    for line in lines {
        raw_header_lines.push(line.to_string());
        if let Some((k, v)) = line.split_once(':') {
            let key_lower = k.trim().to_ascii_lowercase();
            let val = v.trim().to_string();
            if key_lower == "content-length" {
                content_length = val.parse::<usize>().unwrap_or(0);
            }
            headers.insert(key_lower, val);
        }
    }

    while buf.len() - header_end < content_length {
        let n = socket.read(&mut chunk).await.ok()?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
    }

    let body = if buf.len() >= header_end + content_length {
        buf[header_end..header_end + content_length].to_vec()
    } else {
        buf[header_end..].to_vec()
    };

    Some(CapturedHttpRequest {
        method,
        path,
        headers,
        raw_header_lines,
        body,
    })
}

async fn write_http_response(
    socket: &mut TcpStream,
    status_line: &str,
    extra_headers: &[(&str, &str)],
    body: &[u8],
) {
    let mut resp = format!(
        "HTTP/1.1 {status_line}\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len()
    );
    for (k, v) in extra_headers {
        resp.push_str(&format!("{k}: {v}\r\n"));
    }
    resp.push_str("\r\n");
    let _ = socket.write_all(resp.as_bytes()).await;
    if !body.is_empty() {
        let _ = socket.write_all(body).await;
    }
    let _ = socket.shutdown().await;
}

// =============================================================================
// Layer 1: Parser & Schema Validation
// =============================================================================

#[test]
fn test_layer1_parser_and_compiler_boundary_validation() {
    // Malformed YAML syntax fails cleanly
    assert!(TestPlan::from_yaml_str("test: [unclosed").is_err());

    // Legacy `config.duration_ms` must be rejected loudly with typo suggestion
    let legacy_yaml = r#"
test: layer1.legacy_duration_ms
config:
  duration_ms: 5000
scenario:
  - name: s1
    protocol: https
    endpoint: /ok
"#;
    let diags = find_unknown_test_plan_keys(legacy_yaml).unwrap();
    assert_eq!(diags.len(), 1, "{diags:?}");
    assert_eq!(diags[0].path, "config.duration_ms");
    assert_eq!(diags[0].suggestion.as_deref(), Some("duration"));
    assert!(TestPlan::from_yaml_str(legacy_yaml).is_err());

    // Invalid compile-time boundary configs must fail loudly rather than falling back silently
    let bad_configs: &[(&str, &str)] = &[
        (
            "virtual_users == 0",
            "test: bad\nconfig:\n  virtual_users: 0\nscenario:\n  - name: s1\n    protocol: https\n    endpoint: /ok",
        ),
        (
            "zero duration",
            "test: bad\nconfig:\n  duration: 0s\nscenario:\n  - name: s1\n    protocol: https\n    endpoint: /ok",
        ),
        (
            "zero timeout",
            "test: bad\nconfig:\n  timeout: 0ms\nscenario:\n  - name: s1\n    protocol: https\n    endpoint: /ok",
        ),
        (
            "zero step_timeout",
            "test: bad\nconfig:\n  step_timeout: 0ms\nscenario:\n  - name: s1\n    protocol: https\n    endpoint: /ok",
        ),
        (
            "negative duration",
            "test: bad\nconfig:\n  duration: -5s\nscenario:\n  - name: s1\n    protocol: https\n    endpoint: /ok",
        ),
        (
            "bogus duration unit",
            "test: bad\nconfig:\n  timeout: 10lightyears\nscenario:\n  - name: s1\n    protocol: https\n    endpoint: /ok",
        ),
        (
            "timeout shorter than ramp_up + duration",
            "test: bad\nconfig:\n  ramp_up: 10s\n  duration: 20s\n  timeout: 25s\nscenario:\n  - name: s1\n    protocol: https\n    endpoint: /ok",
        ),
        (
            "invalid mock_strategy",
            "test: bad\nconfig:\n  mock_strategy: maybe\nscenario:\n  - name: s1\n    protocol: https\n    endpoint: /ok",
        ),
        (
            "invalid trace_mode",
            "test: bad\nconfig:\n  trace_mode: verbose\nscenario:\n  - name: s1\n    protocol: https\n    endpoint: /ok",
        ),
        ("empty scenario", "test: bad\nscenario: []"),
        (
            "duplicate step names",
            "test: bad\nscenario:\n  - name: dup\n    protocol: https\n    endpoint: /a\n  - name: dup\n    protocol: https\n    endpoint: /b",
        ),
        (
            "unknown on_success target",
            "test: bad\nscenario:\n  - name: s1\n    protocol: https\n    endpoint: /a\n    on_success: missing_step",
        ),
        (
            "unknown on_failure target",
            "test: bad\nscenario:\n  - name: s1\n    protocol: https\n    endpoint: /a\n    on_failure: missing_recovery",
        ),
    ];

    for (label, yaml) in bad_configs {
        let plan = TestPlan::from_yaml_str(yaml).unwrap();
        let compiled = Compiler::compile(&plan);
        assert!(
            compiled.is_err(),
            "[{label}] expected Compiler::compile to reject invalid config"
        );
    }
}

// =============================================================================
// Layer 2: Cross-Boundary Runtime Execution (migrated legacy YAML scenarios)
// =============================================================================

#[tokio::test]
async fn test_layer2_async_fire_and_forget_and_wait_for_barrier() {
    let (store, _tmp) = make_temp_store();
    let yaml = r#"
test: layer2.async_wait_for
config:
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: background_task_1
    protocol: https
    endpoint: /api/bg/1
    async: true
    mock:
      response:
        status: 200
        latency: 35ms

  - name: background_task_2
    protocol: https
    endpoint: /api/bg/2
    async: true
    mock:
      response:
        status: 200
        latency: 55ms

  - name: immediate_task
    protocol: https
    endpoint: /api/immediate
    mock:
      response:
        status: 200
    validate:
      - response.status == 200

  - name: barrier_task
    protocol: https
    endpoint: /api/barrier
    wait_for:
      - background_task_1
      - background_task_2
    mock:
      response:
        status: 200
    validate:
      - response.status == 200
"#;
    let (_id, state, results) = execute_yaml(yaml, store).await;
    assert_eq!(state, RunState::Completed);
    assert_eq!(results.len(), 4);
    assert!(results.iter().all(|r| r.status == StepStatus::Success));

    let bg1 = results
        .iter()
        .find(|r| r.step_name == "background_task_1")
        .unwrap();
    let bg2 = results
        .iter()
        .find(|r| r.step_name == "background_task_2")
        .unwrap();
    let barrier = results
        .iter()
        .find(|r| r.step_name == "barrier_task")
        .unwrap();
    assert!(barrier.executed_at >= bg1.executed_at);
    assert!(barrier.executed_at >= bg2.executed_at);
}

#[tokio::test]
async fn test_layer2_branching_retry_within_recovery_unsupported_protocol_and_simulator_mock() {
    // Sub-case A: retry max_attempts -> on_failure fallback -> skip intermediate -> count loop
    let (store_a, _tmp_a) = make_temp_store();
    let yaml_a = r#"
test: layer2.advanced_control_flow
config:
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: flaky_step
    protocol: http
    endpoint: /api/flaky
    retry:
      max_attempts: 3
      delay: 10ms
    mock:
      behavior:
        error_rate: 1.0
        error_response:
          status: 500
      response:
        status: 200
    on_failure: fallback_step

  - name: skipped_step
    protocol: http
    endpoint: /api/should-skip
    mock:
      response:
        status: 200

  - name: fallback_step
    protocol: http
    endpoint: /api/fallback
    mock:
      response:
        status: 200

  - name: loop_step
    loop:
      count: 2
    do:
      - name: inner_loop_step
        protocol: http
        endpoint: /api/loop-item
        mock:
          response:
            status: 200
"#;
    let (_id_a, state_a, results_a) = execute_yaml(yaml_a, store_a).await;
    assert_eq!(state_a, RunState::Completed);
    let flaky_attempts: Vec<&StepResult> = results_a
        .iter()
        .filter(|r| r.step_name == "flaky_step")
        .collect();
    assert_eq!(flaky_attempts.len(), 3);
    assert!(
        flaky_attempts
            .iter()
            .all(|r| matches!(r.status, StepStatus::Failed(_)))
    );
    assert!(!results_a.iter().any(|r| r.step_name == "skipped_step"));
    assert_eq!(
        results_a
            .iter()
            .filter(|r| r.step_name == "fallback_step" && r.status == StepStatus::Success)
            .count(),
        1
    );
    assert_eq!(
        results_a
            .iter()
            .filter(|r| r.step_name == "inner_loop_step" && r.status == StepStatus::Success)
            .count(),
        2
    );

    // Sub-case B: on_success skip branching + Sub-case C: `within` stateful polling recovery
    let (store_bc, _tmp_bc) = make_temp_store();
    let yaml_bc = r#"
test: layer2.branch_and_within
config:
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: jump_step
    protocol: http
    endpoint: /api/ok
    mock:
      response:
        status: 200
    on_success: poll_async_write

  - name: should_not_run
    protocol: http
    endpoint: /api/never
    mock:
      response:
        status: 200

  - name: poll_async_write
    protocol: cassandra
    endpoint: 127.0.0.1:9042
    query: "SELECT * FROM mykeyspace.audit_logs"
    within: 4s
    mock:
      responses:
        - status: 503
          body:
            row_count: 0
        - status: 503
          body:
            row_count: 0
        - status: 200
          body:
            row_count: 1
      on_exhausted: repeat_last
    validate:
      - json.row_count > 0
"#;
    let (_id_bc, state_bc, results_bc) = execute_yaml(yaml_bc, store_bc).await;
    assert_eq!(state_bc, RunState::Completed);
    assert!(!results_bc.iter().any(|r| r.step_name == "should_not_run"));
    let poll_attempts: Vec<&StepResult> = results_bc
        .iter()
        .filter(|r| r.step_name == "poll_async_write")
        .collect();
    assert_eq!(poll_attempts.len(), 3);
    assert_eq!(poll_attempts[2].status, StepStatus::Success);

    // Sub-case D: unsupported protocol routes via on_failure + Sub-case E: simulator mock payload
    let (store_de, _tmp_de) = make_temp_store();
    let yaml_de = r#"
test: layer2.unsupported_and_sim_mock
config:
  mock_strategy: auto
  virtual_users: 1
scenario:
  - name: unknown_proto
    protocol: custom_db
    endpoint: 127.0.0.1:5432
    on_failure: sim_mock_step

  - name: sim_mock_step
    protocol: http
    method: POST
    endpoint: /api/simulate
    mock:
      response:
        status: 201
        latency: 20ms
        body:
          message: "Hello from Simulator!"
    validate:
      - response.status == 201
      - json.message == "Hello from Simulator!"
"#;
    let (_id_de, state_de, results_de) = execute_yaml(yaml_de, store_de).await;
    assert_eq!(state_de, RunState::Completed);
    assert!(matches!(
        &results_de
            .iter()
            .find(|r| r.step_name == "unknown_proto")
            .unwrap()
            .status,
        StepStatus::Failed(msg) if msg.contains("Unsupported protocol: custom_db")
    ));
    let sim = results_de
        .iter()
        .find(|r| r.step_name == "sim_mock_step")
        .unwrap();
    assert_eq!(sim.status, StepStatus::Success);
    assert!(sim.latency_ms >= 15);
}

#[tokio::test]
async fn test_layer2_rhai_complex_math_exception_routing_and_chaining() {
    // Sub-case A: Complex Rhai math & chaining into HTTP URL query parameters
    let (store_a, _tmp_a) = make_temp_store();
    let yaml_a = r#"
test: layer2.rhai_complex_math
config:
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: init_data
    protocol: script
    script: |
      context.base_score = "150";
      context.multiplier = "2.5";
      context.is_premium = "true";

  - name: calculate_final_score
    runtime: rhai
    script: |
      let base = parse_int(context.base_score);
      let mult = parse_float(context.multiplier);
      let raw_score = to_float(base) * mult;
      if context.is_premium == "true" {
        raw_score = raw_score + 50.0;
      }
      let hash = (raw_score * 3.14).to_int();
      context.final_score = raw_score.to_string();
      context.verification_hash = hash.to_string();

  - name: verify_score
    protocol: http
    endpoint: "https://api.example.com/score?score=${final_score}&hash=${verification_hash}"
    method: GET
    mock:
      response:
        status: 200
    validate:
      - response.status == 200
"#;
    let (_id_a, state_a, results_a) = execute_yaml(yaml_a, store_a).await;
    assert_eq!(state_a, RunState::Completed);
    let verify_step = results_a
        .iter()
        .find(|r| r.step_name == "verify_score")
        .unwrap();
    assert_eq!(
        verify_step.request.as_ref().unwrap().target.as_deref(),
        Some("https://api.example.com/score?score=425.0&hash=1334")
    );

    // Sub-case B: Rhai runtime exception triggers on_failure recovery and skips unreachable step
    let (store_b, _tmp_b) = make_temp_store();
    let yaml_b = r#"
test: layer2.rhai_error_routing
config:
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: faulty_script
    runtime: rhai
    script: |
      let missing = parse_int(context.does_not_exist);
      context.survived = "true";
    on_failure: recovery_step
    on_success: skip_step

  - name: skip_step
    protocol: http
    endpoint: /api/skip
    mock:
      response:
        status: 200

  - name: recovery_step
    protocol: http
    endpoint: /api/recover
    mock:
      response:
        status: 200
    validate:
      - response.status == 200
"#;
    let (_id_b, state_b, results_b) = execute_yaml(yaml_b, store_b).await;
    assert_eq!(state_b, RunState::Completed);
    assert!(!results_b.iter().any(|r| r.step_name == "skip_step"));
    let faulty = results_b
        .iter()
        .find(|r| r.step_name == "faulty_script")
        .unwrap();
    assert!(matches!(faulty.status, StepStatus::Failed(_)));
    let recovery = results_b
        .iter()
        .find(|r| r.step_name == "recovery_step")
        .unwrap();
    assert_eq!(recovery.status, StepStatus::Success);
}

// =============================================================================
// Layer 3: Real Wire Protocol Execution (mock_strategy: disabled)
// =============================================================================

#[tokio::test]
async fn test_real_layer3_http_verbs_redirects_timeout_refused_and_custom_content_type() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let closed_port = free_closed_port().await;

    let captured: Arc<Mutex<Vec<CapturedHttpRequest>>> = Arc::new(Mutex::new(Vec::new()));
    let cap_inner = captured.clone();

    let server_handle = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let cap_req = cap_inner.clone();
            tokio::spawn(async move {
                let Some(req) = read_full_http_request(&mut socket).await else {
                    return;
                };
                if req.path == "/redirect" {
                    write_http_response(
                        &mut socket,
                        "302 Found",
                        &[("Location", "/redirected")],
                        b"",
                    )
                    .await;
                    cap_req.lock().await.push(req);
                    return;
                }
                if req.path == "/redirected" {
                    write_http_response(
                        &mut socket,
                        "200 OK",
                        &[("Content-Type", "application/json")],
                        br#"{"redirected":true}"#,
                    )
                    .await;
                    cap_req.lock().await.push(req);
                    return;
                }
                if req.path == "/slow" {
                    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                    write_http_response(&mut socket, "200 OK", &[], b"late").await;
                    return;
                }

                let method = req.method.clone();
                cap_req.lock().await.push(req);
                let body = format!(r#"{{"method":"{method}","ok":true}}"#);
                write_http_response(
                    &mut socket,
                    "200 OK",
                    &[("Content-Type", "application/json")],
                    body.as_bytes(),
                )
                .await;
            });
        }
    });

    // Sub-case A: GET, POST (custom Content-Type without duplicate header), PUT, PATCH, DELETE, and 302 redirect
    let (store_ok, _tmp_ok) = make_temp_store();
    let yaml_ok = format!(
        r#"
test: real_http.verbs_and_redirects
config:
  mock_strategy: disabled
  virtual_users: 1
scenario:
  - name: do_get
    protocol: http
    endpoint: "http://127.0.0.1:{port}/verbs/get"
    method: GET
    validate:
      - json.method == "GET"

  - name: do_post_custom_ct
    protocol: http
    endpoint: "http://127.0.0.1:{port}/verbs/post"
    method: POST
    headers:
      Content-Type: "application/vnd.api+json"
    body:
      data:
        type: "orders"
    validate:
      - json.method == "POST"

  - name: do_put
    protocol: http
    endpoint: "http://127.0.0.1:{port}/verbs/put"
    method: PUT
    body:
      state: "updated"
    validate:
      - json.method == "PUT"

  - name: do_patch
    protocol: http
    endpoint: "http://127.0.0.1:{port}/verbs/patch"
    method: PATCH
    body:
      active: true
    validate:
      - json.method == "PATCH"

  - name: do_delete
    protocol: http
    endpoint: "http://127.0.0.1:{port}/verbs/delete"
    method: DELETE
    validate:
      - json.method == "DELETE"

  - name: follow_redirect
    protocol: http
    endpoint: "http://127.0.0.1:{port}/redirect"
    method: GET
    validate:
      - response.status == 200
      - json.redirected == true
"#
    );
    let (_id_ok, state_ok, results_ok) = execute_yaml(&yaml_ok, store_ok).await;
    assert_eq!(state_ok, RunState::Completed);
    assert_eq!(results_ok.len(), 6);
    assert!(results_ok.iter().all(|r| r.status == StepStatus::Success));

    {
        let wire = captured.lock().await;
        let post_req = wire.iter().find(|r| r.path == "/verbs/post").unwrap();
        let ct_lines: Vec<&String> = post_req
            .raw_header_lines
            .iter()
            .filter(|l| l.to_ascii_lowercase().starts_with("content-type:"))
            .collect();
        assert_eq!(
            ct_lines.len(),
            1,
            "expected single Content-Type header, got: {ct_lines:?}"
        );
        assert!(ct_lines[0].contains("application/vnd.api+json"));
    }

    // Sub-case B: Stalled server triggers step_timeout loudly
    let (store_to, _tmp_to) = make_temp_store();
    let yaml_to = format!(
        r#"
test: real_http.timeout
config:
  mock_strategy: disabled
  step_timeout: 150ms
scenario:
  - name: slow_call
    protocol: http
    endpoint: "http://127.0.0.1:{port}/slow"
    method: GET
"#
    );
    let (_id_to, state_to, results_to) = execute_yaml(&yaml_to, store_to).await;
    assert!(matches!(state_to, RunState::Failed(_)));
    assert!(matches!(
        &results_to[0].status,
        StepStatus::Failed(msg) if msg.contains("Step timeout")
    ));

    server_handle.abort();

    // Sub-case C: Closed TCP port refuses connection and fails loudly
    let (store_refused, _tmp_refused) = make_temp_store();
    let yaml_refused = format!(
        r#"
test: real_http.connection_refused
config:
  mock_strategy: disabled
  step_timeout: 2s
scenario:
  - name: refused_call
    protocol: http
    endpoint: "http://127.0.0.1:{closed_port}/down"
    method: GET
"#
    );
    let (_id_ref, state_ref, results_ref) = execute_yaml(&yaml_refused, store_refused).await;
    assert!(matches!(state_ref, RunState::Failed(_)));
    assert!(matches!(results_ref[0].status, StepStatus::Failed(_)));
}

#[tokio::test]
async fn test_real_layer3_http_proxy_and_no_proxy_routing() {
    let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_port = proxy_listener.local_addr().unwrap().port();
    let origin_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin_port = origin_listener.local_addr().unwrap().port();

    let proxy_hits = Arc::new(AtomicUsize::new(0));
    let origin_hits = Arc::new(AtomicUsize::new(0));

    let proxy_hits_inner = proxy_hits.clone();
    let proxy_handle = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = proxy_listener.accept().await else {
                break;
            };
            proxy_hits_inner.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                let _ = read_full_http_request(&mut socket).await;
                write_http_response(
                    &mut socket,
                    "200 OK",
                    &[("Content-Type", "application/json")],
                    br#"{"via":"proxy"}"#,
                )
                .await;
            });
        }
    });

    let origin_hits_inner = origin_hits.clone();
    let origin_handle = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = origin_listener.accept().await else {
                break;
            };
            origin_hits_inner.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                let _ = read_full_http_request(&mut socket).await;
                write_http_response(
                    &mut socket,
                    "200 OK",
                    &[("Content-Type", "application/json")],
                    br#"{"via":"origin"}"#,
                )
                .await;
            });
        }
    });

    let temp = tempdir().unwrap();
    let plan_path = temp.path().join("proxy_check.yaml");
    std::fs::write(
        &plan_path,
        format!(
            r#"
test: real_http.proxy_routing
config:
  mock_strategy: disabled
  virtual_users: 1
scenario:
  - name: hit_target
    protocol: http
    endpoint: "http://127.0.0.1:{origin_port}/check"
    method: GET
    validate:
      - response.status == 200
"#
        ),
    )
    .unwrap();

    let bin = env!("CARGO_BIN_EXE_atlasuri");

    // 1. With HTTP_PROXY set and NO_PROXY empty -> request goes through proxy
    let proxied = tokio::process::Command::new(bin)
        .env_remove("HTTP_PROXY")
        .env_remove("http_proxy")
        .env_remove("HTTPS_PROXY")
        .env_remove("https_proxy")
        .env_remove("ALL_PROXY")
        .env_remove("all_proxy")
        .env_remove("NO_PROXY")
        .env_remove("no_proxy")
        .env("RUST_LOG", "off")
        .env("HTTP_PROXY", format!("http://127.0.0.1:{proxy_port}"))
        .env("NO_PROXY", "")
        .args([
            "run",
            "--plan",
            plan_path.to_str().unwrap(),
            "--format",
            "json",
            "--data-dir",
            temp.path().join("sled_proxy").to_str().unwrap(),
        ])
        .output()
        .await
        .unwrap();
    assert!(
        proxied.status.success(),
        "stdout: {} stderr: {}",
        String::from_utf8_lossy(&proxied.stdout),
        String::from_utf8_lossy(&proxied.stderr)
    );
    assert_eq!(proxy_hits.load(Ordering::SeqCst), 1);
    assert_eq!(origin_hits.load(Ordering::SeqCst), 0);

    // 2. With NO_PROXY=127.0.0.1 -> request bypasses proxy and reaches origin directly
    let direct = tokio::process::Command::new(bin)
        .env_remove("HTTP_PROXY")
        .env_remove("http_proxy")
        .env_remove("HTTPS_PROXY")
        .env_remove("https_proxy")
        .env_remove("ALL_PROXY")
        .env_remove("all_proxy")
        .env_remove("NO_PROXY")
        .env_remove("no_proxy")
        .env("RUST_LOG", "off")
        .env("HTTP_PROXY", format!("http://127.0.0.1:{proxy_port}"))
        .env("NO_PROXY", "127.0.0.1")
        .args([
            "run",
            "--plan",
            plan_path.to_str().unwrap(),
            "--format",
            "json",
            "--data-dir",
            temp.path().join("sled_direct").to_str().unwrap(),
        ])
        .output()
        .await
        .unwrap();
    assert!(
        direct.status.success(),
        "stdout: {} stderr: {}",
        String::from_utf8_lossy(&direct.stdout),
        String::from_utf8_lossy(&direct.stderr)
    );
    assert_eq!(proxy_hits.load(Ordering::SeqCst), 1);
    assert_eq!(origin_hits.load(Ordering::SeqCst), 1);

    proxy_handle.abort();
    origin_handle.abort();
}

#[tokio::test]
async fn test_real_layer3_unreachable_postgres_kafka_cassandra_fail_loudly() {
    let closed_pg = free_closed_port().await;
    let closed_kafka = free_closed_port().await;
    let closed_cass = free_closed_port().await;

    let cases = [
        (
            "postgres",
            format!(
                r#"
test: real_pg.unreachable
config:
  mock_strategy: disabled
  step_timeout: 2s
  timeout: 10s
scenario:
  - name: pg_step
    protocol: postgres
    connection: "postgres://user:pass@127.0.0.1:{closed_pg}/atlasuri_db"
    query: "SELECT 1"
"#
            ),
        ),
        (
            "kafka",
            format!(
                r#"
test: real_kafka.unreachable
config:
  mock_strategy: disabled
  step_timeout: 2s
  timeout: 10s
scenario:
  - name: kafka_step
    protocol: kafka
    connection: "127.0.0.1:{closed_kafka}"
    topic: "user-events"
    message:
      event: "signup"
"#
            ),
        ),
        (
            "cassandra",
            format!(
                r#"
test: real_cassandra.unreachable
config:
  mock_strategy: disabled
  step_timeout: 2s
  timeout: 10s
scenario:
  - name: cass_step
    protocol: cassandra
    connection: "127.0.0.1:{closed_cass}"
    query: "SELECT release_version FROM system.local"
"#
            ),
        ),
    ];

    for (label, yaml) in cases {
        let (store, _tmp) = make_temp_store();
        let (_id, state, results) = execute_yaml(&yaml, store).await;
        assert!(
            matches!(&state, RunState::Failed(msg) if !msg.is_empty()),
            "[{label}] expected explicit RunState::Failed, got {state:?}"
        );
        assert_eq!(results.len(), 1);
        assert!(matches!(results[0].status, StepStatus::Failed(_)));
    }
}

#[tokio::test]
#[ignore = "requires live Postgres instance via ATLASURI_TEST_POSTGRES_URL"]
async fn test_live_postgres_wire() {
    let url = std::env::var("ATLASURI_TEST_POSTGRES_URL")
        .expect("set ATLASURI_TEST_POSTGRES_URL to run live Postgres test");
    let (store, _tmp) = make_temp_store();
    let yaml = format!(
        r#"
test: live.postgres
config:
  mock_strategy: disabled
scenario:
  - name: query_live
    protocol: postgres
    connection: "{url}"
    query: "SELECT 1 AS ok, 'atlasuri' AS name"
    validate:
      - response.status == 200
      - json.row_count == 1
      - json.rows[0].name == "atlasuri"
"#
    );
    let (_id, state, results) = execute_yaml(&yaml, store).await;
    assert_eq!(state, RunState::Completed);
    assert_eq!(results[0].status, StepStatus::Success);
}

#[tokio::test]
#[ignore = "requires live Kafka broker via ATLASURI_TEST_KAFKA_BROKER"]
async fn test_live_kafka_wire() {
    let broker = std::env::var("ATLASURI_TEST_KAFKA_BROKER")
        .expect("set ATLASURI_TEST_KAFKA_BROKER to run live Kafka test");
    let topic =
        std::env::var("ATLASURI_TEST_KAFKA_TOPIC").unwrap_or_else(|_| "atlasuri-test".to_string());
    let (store, _tmp) = make_temp_store();
    let yaml = format!(
        r#"
test: live.kafka
config:
  mock_strategy: disabled
scenario:
  - name: produce_live
    protocol: kafka
    connection: "{broker}"
    topic: "{topic}"
    message:
      event: "matrix_test"
      id: "${{$faker.uuid()}}"
    validate:
      - response.status == 200
"#
    );
    let (_id, state, results) = execute_yaml(&yaml, store).await;
    assert_eq!(state, RunState::Completed);
    assert_eq!(results[0].status, StepStatus::Success);
}

#[tokio::test]
#[ignore = "requires live Cassandra node via ATLASURI_TEST_CASSANDRA_NODE"]
async fn test_live_cassandra_wire() {
    let node = std::env::var("ATLASURI_TEST_CASSANDRA_NODE")
        .expect("set ATLASURI_TEST_CASSANDRA_NODE to run live Cassandra test");
    let (store, _tmp) = make_temp_store();
    let yaml = format!(
        r#"
test: live.cassandra
config:
  mock_strategy: disabled
scenario:
  - name: cql_live
    protocol: cassandra
    connection: "{node}"
    query: "SELECT release_version FROM system.local"
    validate:
      - response.status == 200
      - json.row_count > 0
"#
    );
    let report = atlasuri::engine::probe::validate_plan(
        &yaml,
        None,
        &atlasuri::profiles::ProfileRegistry::empty(),
        None,
        true,
        None,
    )
    .await;
    assert_eq!(report["probes"][0]["ok"], true, "{report}");
    let (_id, state, results) = execute_yaml(&yaml, store).await;
    assert_eq!(state, RunState::Completed);
    assert_eq!(results[0].status, StepStatus::Success);
}

// =============================================================================
// Layer 4: Data Types & Edge Cases
// =============================================================================

#[tokio::test]
async fn test_layer4_large_loop_1000_items_count_boundaries_and_special_chars() {
    let (store, _tmp) = make_temp_store();
    let yaml = r#"
test: layer4.large_loop_and_boundaries
config:
  mock_strategy: required
  trace_mode: full
  virtual_users: 1
scenario:
  - name: seed_data
    protocol: script
    script: |
      let ids = [];
      for i in 0..1000 {
        let s = "" + i;
        while s.len() < 5 {
          s = "0" + s;
        }
        ids.push(s);
      }
      context.ids = ids;
      context.small_list = ["one", "two", "three"];
      context.empty_list = [];
      typed.special = #{
        unicode: "café-日本語-🚀",
        empty: "",
        spaces: "   ",
        quoted: "he said \"hi\"\nnext"
      };

  - name: loop_1000_ids
    loop:
      over: item_id
      from: "${ids}"
    do:
      - name: echo_id
        protocol: https
        endpoint: /api/echo
        body:
          id: "${$item_id}"
        mock:
          response:
            status: 200
            body:
              id: "${$request.body.id}"
        extract:
          last_echoed_id: json.id
        validate:
          - response.status == 200

  - name: loop_count_zero_numeric
    loop:
      count: 0
    do:
      - name: never_numeric
        protocol: https
        endpoint: /api/never
        mock:
          response:
            status: 200

  - name: loop_count_zero_collection
    loop:
      over: x
      from: "${small_list}"
      count: 0
    do:
      - name: never_collection
        protocol: https
        endpoint: /api/never
        mock:
          response:
            status: 200

  - name: loop_count_one
    loop:
      over: x
      from: "${small_list}"
      count: 1
    do:
      - name: single_collection_step
        protocol: https
        endpoint: /api/one
        mock:
          response:
            status: 200

  - name: loop_count_exceeds_len
    loop:
      over: x
      from: "${small_list}"
      count: 50
    do:
      - name: capped_collection_step
        protocol: https
        endpoint: /api/capped
        mock:
          response:
            status: 200

  - name: verify_special_chars
    protocol: https
    endpoint: /api/special
    method: POST
    body:
      unicode: "${$special.unicode}"
      empty: "${$special.empty}"
      spaces: "${$special.spaces}"
      quoted: "${$special.quoted}"
    mock:
      response:
        status: 200
        body:
          unicode: "${$request.body.unicode}"
          empty: "${$request.body.empty}"
          spaces: "${$request.body.spaces}"
          quoted: "${$request.body.quoted}"
    validate:
      - json.unicode == "café-日本語-🚀"
      - json.empty == ""
      - json.spaces == "   "
"#;

    let (_id, state, results) = execute_yaml(yaml, store).await;
    assert_eq!(state, RunState::Completed);

    let echo_steps: Vec<&StepResult> = results
        .iter()
        .filter(|r| r.step_name == "echo_id")
        .collect();
    assert_eq!(echo_steps.len(), 1000);
    assert!(echo_steps.iter().all(|r| r.status == StepStatus::Success));
    assert_eq!(
        echo_steps[42]
            .context_after
            .get("last_echoed_id")
            .map(String::as_str),
        Some("00042")
    );
    assert_eq!(
        echo_steps[999]
            .context_after
            .get("last_echoed_id")
            .map(String::as_str),
        Some("00999")
    );

    assert!(!results.iter().any(|r| r.step_name == "never_numeric"));
    assert!(!results.iter().any(|r| r.step_name == "never_collection"));
    assert_eq!(
        results
            .iter()
            .filter(|r| r.step_name == "single_collection_step" && r.status == StepStatus::Success)
            .count(),
        1
    );
    assert_eq!(
        results
            .iter()
            .filter(|r| r.step_name == "capped_collection_step" && r.status == StepStatus::Success)
            .count(),
        3
    );

    let special = results
        .iter()
        .find(|r| r.step_name == "verify_special_chars")
        .unwrap();
    assert_eq!(special.status, StepStatus::Success);
}

#[tokio::test]
async fn test_real_layer4_over_1mb_payload_and_url_reserved_chars() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let captured: Arc<Mutex<Vec<CapturedHttpRequest>>> = Arc::new(Mutex::new(Vec::new()));
    let cap_inner = captured.clone();

    let server_handle = tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let cap_req = cap_inner.clone();
            tokio::spawn(async move {
                let Some(req) = read_full_http_request(&mut socket).await else {
                    return;
                };
                let req_len = req.body.len();
                cap_req.lock().await.push(req);

                let large_pad = "Z".repeat(1_100_000);
                let resp_body = format!(r#"{{"received_bytes":{req_len},"blob":"{large_pad}"}}"#);
                write_http_response(
                    &mut socket,
                    "200 OK",
                    &[("Content-Type", "application/json")],
                    resp_body.as_bytes(),
                )
                .await;
            });
        }
    });

    let big_str = "A".repeat(1_100_000);
    let (store, _tmp) = make_temp_store();
    let yaml = format!(
        r#"
test: real_http.over_1mb_and_url_encoding
config:
  mock_strategy: disabled
  step_timeout: 15s
scenario:
  - name: send_large_and_reserved
    protocol: http
    endpoint: "http://127.0.0.1:{port}/upload"
    method: POST
    params:
      reserved: "a?b&c#d%e/f+g"
      intl: "café-🚀"
    body:
      blob: "{big_str}"
    extract:
      received_bytes: json.received_bytes
    validate:
      - response.status == 200
      - json.received_bytes > 1048576
"#
    );

    let (_id, state, results) = execute_yaml(&yaml, store).await;
    server_handle.abort();

    assert_eq!(state, RunState::Completed);
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].status, StepStatus::Success);

    let wire = captured.lock().await;
    assert_eq!(wire.len(), 1);
    assert!(wire[0].body.len() > 1_048_576, "len={}", wire[0].body.len());
    assert!(wire[0].path.contains("a%3Fb%26c%23d%25e%2Ff%2Bg"));
    assert!(wire[0].path.contains("caf%C3%A9-%F0%9F%9A%80"));

    let resp_trace = results[0].response.as_ref().unwrap();
    let blob_len = resp_trace
        .body
        .as_ref()
        .and_then(|b| b.get("blob"))
        .and_then(Value::as_str)
        .unwrap()
        .len();
    assert_eq!(blob_len, 1_100_000);
}

// =============================================================================
// Layer 5: Diverse Payload Formats (Live Wire HTTP)
// =============================================================================

#[tokio::test]
async fn test_real_layer5_diverse_http_payload_formats() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let form_capture: Arc<Mutex<Option<CapturedHttpRequest>>> = Arc::new(Mutex::new(None));
    let form_inner = form_capture.clone();

    let server_handle = tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let form_cap = form_inner.clone();
            tokio::spawn(async move {
                let Some(req) = read_full_http_request(&mut socket).await else {
                    return;
                };
                match req.path.as_str() {
                    "/malformed-json" => {
                        write_http_response(
                            &mut socket,
                            "200 OK",
                            &[("Content-Type", "application/json")],
                            b"{bad json",
                        )
                        .await;
                    }
                    "/xml" => {
                        write_http_response(
                            &mut socket,
                            "200 OK",
                            &[("Content-Type", "application/xml")],
                            b"<order><id>00123</id></order>",
                        )
                        .await;
                    }
                    "/text" => {
                        write_http_response(
                            &mut socket,
                            "200 OK",
                            &[("Content-Type", "text/plain")],
                            b"plain text ok",
                        )
                        .await;
                    }
                    "/html-502" => {
                        write_http_response(
                            &mut socket,
                            "502 Bad Gateway",
                            &[("Content-Type", "text/html")],
                            b"<html><body>502 Bad Gateway</body></html>",
                        )
                        .await;
                    }
                    "/no-content" => {
                        write_http_response(&mut socket, "204 No Content", &[], b"").await;
                    }
                    "/form" => {
                        let echoed = String::from_utf8_lossy(&req.body).to_string();
                        *form_cap.lock().await = Some(req);
                        write_http_response(
                            &mut socket,
                            "200 OK",
                            &[("Content-Type", "application/x-www-form-urlencoded")],
                            echoed.as_bytes(),
                        )
                        .await;
                    }
                    "/binary" => {
                        let raw_bytes = [0x89, 0x50, 0x4E, 0x47, 0xFF, 0xFE, 0x00, 0x01];
                        write_http_response(
                            &mut socket,
                            "200 OK",
                            &[("Content-Type", "application/octet-stream")],
                            &raw_bytes,
                        )
                        .await;
                    }
                    _ => {
                        write_http_response(&mut socket, "404 Not Found", &[], b"not found").await;
                    }
                }
            });
        }
    });

    let (store, _tmp) = make_temp_store();
    let yaml = format!(
        r#"
test: real_http.diverse_payloads
config:
  mock_strategy: disabled
  virtual_users: 1
scenario:
  - name: bad_json
    protocol: http
    endpoint: "http://127.0.0.1:{port}/malformed-json"
    validate:
      - response.status == 200
      - response.body == "{{bad json"

  - name: xml_doc
    protocol: http
    endpoint: "http://127.0.0.1:{port}/xml"
    extract:
      xml_body: response.body
    validate:
      - response.body contains "<id>00123</id>"

  - name: plain_text
    protocol: http
    endpoint: "http://127.0.0.1:{port}/text"
    validate:
      - response.body == "plain text ok"

  - name: html_gateway_error
    protocol: http
    endpoint: "http://127.0.0.1:{port}/html-502"
    expected_status: [502, 503]
    extract:
      err_html: response.body
    validate:
      - response.status in [502, 503]
      - response.body contains "Bad Gateway"

  - name: empty_204
    protocol: http
    endpoint: "http://127.0.0.1:{port}/no-content"
    expected_status: 204
    validate:
      - response.status == 204

  - name: form_urlencoded
    protocol: http
    endpoint: "http://127.0.0.1:{port}/form"
    method: POST
    headers:
      Content-Type: "application/x-www-form-urlencoded"
    body: "user=alice&code=00123"
    validate:
      - response.status == 200
      - response.body contains "code=00123"

  - name: binary_octet_stream
    protocol: http
    endpoint: "http://127.0.0.1:{port}/binary"
    validate:
      - response.status == 200
"#
    );

    let (_id, state, results) = execute_yaml(&yaml, store).await;
    server_handle.abort();

    assert_eq!(state, RunState::Completed);
    assert_eq!(results.len(), 7);
    assert!(results.iter().all(|r| r.status == StepStatus::Success));

    let form_req = form_capture.lock().await.clone().unwrap();
    assert_eq!(
        form_req.headers.get("content-type").map(String::as_str),
        Some("application/x-www-form-urlencoded")
    );
    assert_eq!(form_req.body, b"user=alice&code=00123");

    let binary_res = results
        .iter()
        .find(|r| r.step_name == "binary_octet_stream")
        .unwrap();
    assert!(binary_res.response.as_ref().unwrap().body.is_none());
}

// =============================================================================
// Layer 6: Concurrency, Isolation, Security & CLI Smoke
// =============================================================================

#[tokio::test]
async fn test_real_layer6_multi_vu_live_http_cookie_isolation() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let server_handle = tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            tokio::spawn(async move {
                let Some(req) = read_full_http_request(&mut socket).await else {
                    return;
                };
                if let Some(id_val) = req.path.strip_prefix("/login?id=") {
                    let set_cookie = format!("session=tok-{id_val}; Path=/");
                    let body = serde_json::json!({ "assigned": format!("session=tok-{id_val}") })
                        .to_string();
                    write_http_response(
                        &mut socket,
                        "200 OK",
                        &[
                            ("Set-Cookie", &set_cookie),
                            ("Content-Type", "application/json"),
                        ],
                        body.as_bytes(),
                    )
                    .await;
                } else if req.path == "/me" {
                    let cookie_val = req.headers.get("cookie").cloned().unwrap_or_default();
                    let body = serde_json::json!({ "echo": cookie_val }).to_string();
                    write_http_response(
                        &mut socket,
                        "200 OK",
                        &[("Content-Type", "application/json")],
                        body.as_bytes(),
                    )
                    .await;
                } else {
                    write_http_response(&mut socket, "404 Not Found", &[], b"").await;
                }
            });
        }
    });

    let (store, _tmp) = make_temp_store();
    let yaml_clean = format!(
        r#"
test: real_http.multi_vu_cookie_isolation
config:
  mock_strategy: disabled
  trace_mode: full
  virtual_users: 6
scenario:
  - name: login_with_unique_id
    protocol: http
    endpoint: "http://127.0.0.1:{port}/login"
    params:
      id: "${{$faker.uuid()}}"
    extract:
      assigned: "json.assigned"
    validate:
      - response.status == 200
  - name: check_isolated_cookie
    protocol: http
    endpoint: "http://127.0.0.1:{port}/me"
    validate:
      - response.status == 200
      - header['content-type'] == "application/json"
      - json.echo == "${{assigned}}"
"#
    );

    let (_id, state, results) = execute_yaml(&yaml_clean, store).await;
    server_handle.abort();

    assert_eq!(state, RunState::Completed);
    assert_eq!(results.len(), 12);
    assert!(results.iter().all(|r| r.status == StepStatus::Success));

    // Verify every VU received back its own exact session cookie (not another VU's cookie)
    let mut seen_sessions = std::collections::HashSet::new();
    for vu in 0..6u32 {
        let login_res = results
            .iter()
            .find(|r| r.vu_id == vu && r.step_name == "login_with_unique_id")
            .unwrap();
        let expected = login_res.context_after.get("assigned").unwrap().clone();
        assert!(seen_sessions.insert(expected.clone()));
        let me_res = results
            .iter()
            .find(|r| r.vu_id == vu && r.step_name == "check_isolated_cookie")
            .unwrap();
        let me_echo = me_res.response.as_ref().unwrap().body.as_ref().unwrap()["echo"]
            .as_str()
            .unwrap();
        assert_eq!(me_echo, expected, "VU {vu} cookie leaked!");
    }
}

#[tokio::test]
async fn test_real_layer6_secret_redaction_request_response_context_and_diff() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let server_handle = tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            tokio::spawn(async move {
                let _ = read_full_http_request(&mut socket).await;
                let body = r#"{"access_token":"tok_secret","db_password":"pw_secret","public_id":"PUB-9"}"#;
                write_http_response(
                    &mut socket,
                    "200 OK",
                    &[
                        ("Set-Cookie", "session=live_cookie_secret; HttpOnly"),
                        ("Content-Type", "application/json"),
                    ],
                    body.as_bytes(),
                )
                .await;
            });
        }
    });

    let (store, _tmp) = make_temp_store();
    let yaml = format!(
        r#"
test: real_http.secret_redaction_end_to_end
config:
  mock_strategy: disabled
  trace_mode: full
  virtual_users: 1
scenario:
  - name: auth_step
    protocol: http
    endpoint: "http://127.0.0.1:{port}/auth"
    method: POST
    headers:
      Authorization: "Bearer req_bearer_secret"
      X-Api-Key: "req_api_key_secret"
      Cookie: "session=req_cookie_secret"
    extract:
      auth_token: json.access_token
      db_password: json.db_password
      public_id: json.public_id
    validate:
      - response.status == 200

  - name: follow_up
    protocol: http
    endpoint: "http://127.0.0.1:{port}/next"
    validate:
      - response.status == 200
"#
    );

    let (_id, state, results) = execute_yaml(&yaml, store).await;
    server_handle.abort();

    assert_eq!(state, RunState::Completed);
    let dumped = serde_json::to_string(&results).unwrap();

    for secret in [
        "req_bearer_secret",
        "req_api_key_secret",
        "req_cookie_secret",
        "live_cookie_secret",
        "tok_secret",
        "pw_secret",
    ] {
        assert!(
            !dumped.contains(secret),
            "secret '{secret}' leaked into serialized StepResult: {dumped}"
        );
    }
    assert!(dumped.contains("PUB-9"));
}

#[test]
fn test_layer6_cli_smoke_version_validate_and_run_formats() {
    let bin = env!("CARGO_BIN_EXE_atlasuri");

    // 1. `atlasuri --version`
    let version_out = std::process::Command::new(bin)
        .arg("--version")
        .output()
        .unwrap();
    assert!(version_out.status.success());
    let ver_str = String::from_utf8_lossy(&version_out.stdout);
    assert!(ver_str.contains("atlasuri"), "{ver_str}");

    let temp = tempdir().unwrap();
    let valid_plan = temp.path().join("valid.yaml");
    std::fs::write(
        &valid_plan,
        r#"
test: cli.smoke
config:
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: ping
    protocol: https
    endpoint: /api/ping
    mock:
      response:
        status: 200
        body:
          pong: true
    validate:
      - response.status == 200
      - json.pong == true
"#,
    )
    .unwrap();

    let invalid_plan = temp.path().join("invalid.yaml");
    std::fs::write(
        &invalid_plan,
        r#"
test: cli.bad
config:
  virtual_user: 2
scenario:
  - name: ping
    protocol: https
    endpoint: /api/ping
"#,
    )
    .unwrap();

    // 2. `atlasuri validate` (valid & invalid)
    let val_ok = std::process::Command::new(bin)
        .args(["validate", "--plan", valid_plan.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(val_ok.status.success());

    let val_bad = std::process::Command::new(bin)
        .args(["validate", "--plan", invalid_plan.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(!val_bad.status.success());

    // 3. `atlasuri run --format pretty`
    let pretty_out = std::process::Command::new(bin)
        .env("RUST_LOG", "off")
        .args([
            "run",
            "--plan",
            valid_plan.to_str().unwrap(),
            "--format",
            "pretty",
            "--data-dir",
            temp.path().join("sled_pretty").to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(pretty_out.status.success());
    let pretty_str = String::from_utf8_lossy(&pretty_out.stdout);
    assert!(pretty_str.contains("Completed"), "{pretty_str}");

    // 4. `atlasuri run --format json`
    let json_out = std::process::Command::new(bin)
        .env("RUST_LOG", "off")
        .args([
            "run",
            "--plan",
            valid_plan.to_str().unwrap(),
            "--format",
            "json",
            "--data-dir",
            temp.path().join("sled_json").to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(json_out.status.success());
    let json_str = String::from_utf8_lossy(&json_out.stdout);
    let json_start = json_str.find('{').unwrap();
    let payload: Value = serde_json::from_str(&json_str[json_start..]).unwrap();
    assert_eq!(payload["state"], "Completed");
    assert_eq!(payload["results"].as_array().unwrap().len(), 1);
}

#[test]
fn kafka_observe_compiler_guards_and_scope() {
    let valid = "test: orders\nscenario:\n  - name: send\n    protocol: http\n  - name: watch\n    protocol: kafka\n    mode: observe\n    topic: orders\n    within: {duration: 1s, since: send}\n    observe: {partitions: [0]}";
    let compile =
        |yaml: &str| TestPlan::from_yaml_str(yaml).and_then(|plan| Compiler::compile(&plan));
    for (key, bad) in [
        ("partitions", "partitons"),
        ("mode: observe", "mode: obsevre"),
        ("protocol: kafka", "protocol: http"),
        ("topic: orders", "topic: ''"),
        ("within: {duration: 1s, since: send}", "within: null"),
        ("1s", "0s"),
        ("1s", "901s"),
        ("since: send", "since: unknown"),
        ("since: send", "since: watch"),
        ("partitions: [0]", "partitions: []"),
        ("partitions: [0]", "partitions: [-1]"),
        ("partitions: [0]", "absent: true, min_count: 1"),
        ("partitions: [0]", "absent: true, max_count: 0"),
        ("partitions: [0]", "min_count: 2, max_count: 1"),
        ("partitions: [0]", "match: ['message.id ==']"),
        ("partitions: [0]", "match: ['message.id =~ /[/']"),
        ("partitions: [0]", "max_scan_records: 0"),
        ("partitions: [0]", "max_record_bytes: 0MB"),
        ("partitions: [0]", "format: avro"),
        ("topic: orders", "topic: orders\n    body: {}"),
        ("topic: orders", "topic: orders\n    message: {}"),
        (
            "topic: orders",
            "topic: orders\n    retry: {max_attempts: 2}",
        ),
    ] {
        assert!(compile(&valid.replace(key, bad)).is_err(), "accepted {bad}");
    }
    let watch = "  - name: watch\n    protocol: eventhub\n    mode: observe\n    topic: orders\n    within: {duration: 1s, since: send}\n    observe: {partitions: [1]}";
    let merged = compile(&format!("{valid}\n{}", watch.replace("watch", "again"))).unwrap();
    assert_eq!(merged.arm_actions["send"].len(), 1);
    assert_eq!(merged.arm_actions["send"][0].partitions, Some(vec![0, 1]));
    for prefix in [
        "  - name: other\n    protocol: http",
        "  - name: loop\n    loop: {count: 1}\n    do:\n      - name: send\n        protocol: http",
    ] {
        assert!(
            compile(&format!(
                "test: orders\nscenario:\n{prefix}\n{watch}\n  - name: send\n    protocol: http"
            ))
            .is_err()
        );
    }
    let par = format!(
        "test: orders\nscenario:\n  - name: fork\n    parallel:\n      - - name: send\n          protocol: http\n{watch}"
    );
    assert!(compile(&par).unwrap().arm_actions.contains_key("send"));
    let nested = watch
        .lines()
        .map(|line| format!("    {line}"))
        .collect::<Vec<_>>()
        .join("\n");
    for (outer, inner) in [
        ("  - name: send\n    protocol: http\n", ""),
        ("", "      - name: send\n        protocol: http\n"),
    ] {
        let case = format!(
            "test: orders\nscenario:\n{outer}  - name: repeat\n    loop: {{count: 2}}\n    do:\n{inner}{nested}"
        );
        assert!(compile(&case).unwrap().arm_actions.contains_key("send"));
    }
}

#[tokio::test]
async fn kafka_observe_mock_counts_skip_and_wait_for() {
    let source = r#"test: kafka.mock
config: {mock_strategy: required, strict_variables: true}
scenario:
  - name: event
    protocol: kafka
    topic: orders
    mode: observe
    within: 1s
    expect: {message.id: "00123"}
    observe:
      match:
        - message.label == "café-日本語" && message.id != 123
        - header['source'] == "orders"
    mock:
      response:
        headers: {source: orders, authorization: sensitive-header}
        message: {id: "00123", label: "café-日本語", password: sensitive-password}
    extract: {id: message.id, count: kafka.match_count}
"#;
    for (yaml, code) in [
        (source.to_owned(), 200),
        (
            source.replace("message.id: \"00123\"", "message.id: 123"),
            408,
        ),
        (
            source.replace("message.id != 123", "message.id == 123"),
            408,
        ),
        (
            source.replace("      match:", "      absent: true\n      match:"),
            409,
        ),
        (
            source
                .replace("      match:", "      absent: true\n      match:")
                .replace("message.id != 123", "message.id == 123"),
            204,
        ),
    ] {
        let (store, _dir) = make_temp_store();
        let (_, state, results) = execute_yaml(&yaml, store).await;
        assert_eq!(results.len(), 1);
        assert_eq!(
            results[0].response.as_ref().unwrap().status_code,
            code,
            "{results:?}"
        );
        assert_eq!(matches!(state, RunState::Completed), code < 400);
        assert!(
            !serde_json::to_string(&results)
                .unwrap()
                .contains("sensitive-")
        );
    }
    let barrier = r#"  - name: verify
    wait_for: [event]
    protocol: script
    script: |
      if context.id != "00123" || context.count != "1" { throw "missing extraction"; }
"#;
    let (store, _dir) = make_temp_store();
    let (_, state, results) = execute_yaml(
        &(source.replace("    within:", "    async: true\n    within:") + barrier),
        store,
    )
    .await;
    assert_eq!(state, RunState::Completed, "{results:?}");
    for option in ["virtual_users: 2", "duration: 30ms"] {
        let (store, _dir) = make_temp_store();
        let yaml = source.replace(
            "mock_strategy: required",
            &format!("mock_strategy: disabled, trace_mode: full, {option}"),
        );
        let (id, state, results) = execute_yaml(&yaml, store.clone()).await;
        assert_eq!(state, RunState::Completed);
        assert!(!results.is_empty());
        assert!(
            results
                .iter()
                .all(|r| matches!(r.status, StepStatus::Skipped(_))
                    && r.request.is_none()
                    && !r.context_after.contains_key("id"))
        );
        let summary: atlasuri::metrics::RunSummary =
            serde_json::from_str(&store.get_run_summary(&id).unwrap().unwrap()).unwrap();
        assert_eq!(summary.total_steps, 0);
        assert_eq!(summary.skipped_steps, results.len());
        assert_eq!(summary.skip_reasons.len(), 1);
        assert_eq!(
            atlasuri::metrics::summarize_results(&results).skipped_steps,
            summary.skipped_steps
        );
    }
}

#[test]
fn kafka_profile_secrets_are_masked_and_encrypted() {
    use atlasuri::profiles::{
        Aes256GcmCipher, ConnectionProfile,
        secrets::{decrypt_connection_profile, encrypt_connection_profile},
    };
    let cipher = Aes256GcmCipher::from_key_bytes([37; 32]);
    for yaml in [
        "protocol: kafka\nbrokers: [localhost:9092]\nsecurity_protocol: SASL_SSL\nsasl: {mechanism: SCRAM-SHA-512, username: reader, password: private-value}",
        "protocol: kafka\nbrokers: [localhost:9092]\nsecurity_protocol: SASL_SSL\nsasl: {mechanism: OAUTHBEARER, token_provider: {kind: oidc_client_credentials, client_secret: private-value, client_id: atlasuri, token_url: 'https://issuer.example/token'}}",
        "protocol: eventhub\nnamespace: orders\nconnection_string: private-value",
        "protocol: eventhub\nnamespace: orders\nazure_entra: {credential: client_secret, client_secret: private-value}",
    ] {
        let p: ConnectionProfile = serde_yaml::from_str(yaml).unwrap();
        p.validate().unwrap();
        let enc = encrypt_connection_profile(&cipher, &p).unwrap();
        let (mut masked, present) = p.masked();
        assert!(present);
        assert!(!format!("{p:?}").contains("private-value"));
        for safe in [&enc, &masked] {
            assert!(
                !serde_json::to_string(safe)
                    .unwrap()
                    .contains("private-value")
            );
        }
        masked.preserve_secrets_from(&p);
        assert_eq!(masked, p);
        assert_eq!(decrypt_connection_profile(&cipher, &enc).unwrap(), p);
    }
}
