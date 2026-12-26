//! Tier-1 integration tests for Stage 1 Closed-Loop Adaptive Load (`specs/ADAPTIVE_LOAD_SPEC.md`).
//!
//! Validates end-to-end `YAML -> Schema Check -> Compiler -> RunManager -> AdaptiveController -> VuWorker -> RunSummary`
//! against real in-process HTTP/1.1 keep-alive servers (`mock_strategy: disabled`), plus
//! negative/edge compile-time guardrails and circuit-breaker non-regression checks.

use atlasuri::dsl::dsl_parser::TestPlan;
use atlasuri::dsl::schema_check::find_unknown_test_plan_keys;
use atlasuri::engine::adaptive_controller::{AdaptiveAction, AdaptiveStatus};
use atlasuri::engine::compiler::Compiler;
use atlasuri::engine::config::{LiveStatsInterval, StorageConfig};
use atlasuri::engine::manager::RunManager;
use atlasuri::engine::state::RunState;
use atlasuri::engine::storage::sql_store::SqlStore;
use atlasuri::metrics::{LiveRunRegistry, RunSummary};
use chrono::Utc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

struct InFlightGuard(Arc<AtomicUsize>);

impl InFlightGuard {
    fn enter(counter: &Arc<AtomicUsize>) -> (Self, usize) {
        let cur = counter.fetch_add(1, Ordering::AcqRel) + 1;
        (Self(Arc::clone(counter)), cur)
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

async fn read_http_request(socket: &mut tokio::net::TcpStream) -> Option<String> {
    let mut buf = Vec::with_capacity(1024);
    let mut chunk = [0u8; 1024];
    loop {
        let n = socket.read(&mut chunk).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&chunk[..n]);
        if buf.windows(4).any(|w| w == b"\r\n\r\n") {
            break;
        }
        if buf.len() > 16_384 {
            break;
        }
    }
    let header_str = String::from_utf8_lossy(&buf);
    header_str.lines().next().map(ToString::to_string)
}

async fn spawn_cliff_server(
    cliff_concurrency: usize,
    fast_delay: Duration,
    slow_delay: Duration,
) -> (
    String,
    Arc<AtomicUsize>,
    Arc<AtomicUsize>,
    tokio::task::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral port");
    let addr = listener.local_addr().expect("local addr");
    let in_flight = Arc::new(AtomicUsize::new(0));
    let step1_hits = Arc::new(AtomicUsize::new(0));
    let step2_hits = Arc::new(AtomicUsize::new(0));
    let s1 = Arc::clone(&step1_hits);
    let s2 = Arc::clone(&step2_hits);

    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let _ = socket.set_nodelay(true);
            let in_flight = Arc::clone(&in_flight);
            let s1 = Arc::clone(&s1);
            let s2 = Arc::clone(&s2);
            tokio::spawn(async move {
                while let Some(request_line) = read_http_request(&mut socket).await {
                    let (_guard, cur) = InFlightGuard::enter(&in_flight);
                    if request_line.contains(" /step1") {
                        s1.fetch_add(1, Ordering::AcqRel);
                    } else if request_line.contains(" /step2") {
                        s2.fetch_add(1, Ordering::AcqRel);
                    }
                    let delay = if cur <= cliff_concurrency {
                        fast_delay
                    } else {
                        slow_delay
                    };
                    tokio::time::sleep(delay).await;
                    let body = r#"{"ok":true}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n{body}",
                        body.len()
                    );
                    if socket.write_all(resp.as_bytes()).await.is_err() {
                        break;
                    }
                }
            });
        }
    });

    (format!("http://127.0.0.1:{}", addr.port()), step1_hits, step2_hits, handle)
}

async fn spawn_status_cliff_server(
    cliff_concurrency: usize,
    breach_status: &'static str,
    delay: Duration,
) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral port");
    let addr = listener.local_addr().expect("local addr");
    let in_flight = Arc::new(AtomicUsize::new(0));

    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let _ = socket.set_nodelay(true);
            let in_flight = Arc::clone(&in_flight);
            tokio::spawn(async move {
                while read_http_request(&mut socket).await.is_some() {
                    let (_guard, cur) = InFlightGuard::enter(&in_flight);
                    tokio::time::sleep(delay).await;
                    let (status, body) = if cur <= cliff_concurrency {
                        ("200 OK", r#"{"ok":true}"#)
                    } else {
                        (breach_status, r#"{"error":"overloaded"}"#)
                    };
                    let resp = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n{body}",
                        body.len()
                    );
                    if socket.write_all(resp.as_bytes()).await.is_err() {
                        break;
                    }
                }
            });
        }
    });

    (format!("http://127.0.0.1:{}", addr.port()), handle)
}

fn open_temp_store() -> (TempDir, Arc<SqlStore>) {
    let tmp = TempDir::new().expect("temp dir");
    let cfg = StorageConfig {
        data_dir: tmp.path().to_path_buf(),
        ..Default::default()
    };
    let store = Arc::new(SqlStore::new(&cfg).expect("open sqlite store"));
    (tmp, store)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn adaptive_converges_on_45_vu_concurrency_cliff_without_mid_iteration_aborts() {
    let (base_url, step1_hits, step2_hits, server_handle) = spawn_cliff_server(
        45,
        Duration::from_millis(15),
        Duration::from_millis(300),
    )
    .await;
    let (_tmp, store) = open_temp_store();

    let yaml = format!(
        r#"
test: tests.adaptive_cliff_45
config:
  virtual_users: 80
  timeout: 60s
  step_timeout: 5s
  mock_strategy: disabled
  trace_mode: off
  adaptive:
    strategy: breakpoint
    initial_vus: 10
    step_vus: 15
    min_step_vus: 2
    backoff_factor: 0.5
    evaluation_interval: 1s
    settle_window: 0s
    min_window_samples: 20
    confirm_breaches: 2
    stop_on_breakpoint: true
    slo:
      max_p99_ms: 150.0
      max_client_cpu: 0.98
scenario:
  - name: step_one
    protocol: http
    method: GET
    endpoint: "{base_url}/step1"
    validate:
      - response.status == 200
  - name: step_two
    protocol: http
    method: GET
    endpoint: "{base_url}/step2"
    validate:
      - response.status == 200
"#
    );

    let plan = TestPlan::from_yaml_str(&yaml).expect("parse adaptive cliff plan");
    let exec_plan = Compiler::compile(&plan).expect("compile adaptive cliff plan");
    let run_id = exec_plan.run_id.clone();

    RunManager::new(exec_plan, Arc::clone(&store))
        .execute()
        .await
        .expect("run completed without internal error");

    let summary: RunSummary = serde_json::from_str(
        &store
            .get_run_summary(&run_id)
            .expect("read run summary")
            .expect("run summary present"),
    )
    .expect("deserialize RunSummary");

    let state: RunState = serde_json::from_str(
        &store
            .get_run_state(&run_id)
            .expect("read run state")
            .expect("run state present"),
    )
    .expect("deserialize RunState");
    assert_eq!(
        state,
        RunState::Completed,
        "adaptive_load={}",
        serde_json::to_string_pretty(&summary.adaptive_load).unwrap_or_default()
    );

    // Cumulative HDRHistogram summary remains intact (not reset by windowed deltas).
    let s1 = step1_hits.load(Ordering::Acquire);
    let s2 = step2_hits.load(Ordering::Acquire);
    assert!(s1 > 0 && s2 > 0, "expected real wire requests (s1={s1}, s2={s2})");
    assert_eq!(
        s1, s2,
        "expected zero mid-iteration aborts across step_one/step_two (s1={s1}, s2={s2})"
    );
    assert_eq!(summary.total_steps, s1 + s2);

    let adaptive = summary
        .adaptive_load
        .expect("RunSummary.adaptive_load must be populated");
    assert_eq!(adaptive.status, AdaptiveStatus::BreakpointFound);
    assert_eq!(adaptive.strategy, "breakpoint");
    let bp = adaptive.breakpoint_vus.expect("breakpoint_vus must be set");
    assert!(
        (41..=49).contains(&bp),
        "expected breakpoint_vus within 45 ± 4, got {bp}; timeline={:?}",
        adaptive.timeline
    );
    assert!(
        adaptive
            .timeline
            .iter()
            .any(|p| p.action == AdaptiveAction::Increase)
    );
    assert!(
        adaptive
            .timeline
            .iter()
            .any(|p| p.action == AdaptiveAction::Backoff)
    );
    assert!(
        adaptive
            .timeline
            .iter()
            .any(|p| p.action == AdaptiveAction::Converged)
    );
    assert!(adaptive.peak_achieved_rps > 0.0);

    server_handle.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn adaptive_converges_on_error_rate_breakpoint_via_429() {
    let (base_url, server_handle) =
        spawn_status_cliff_server(10, "429 Too Many Requests", Duration::from_millis(20)).await;
    let (_tmp, store) = open_temp_store();

    let yaml = format!(
        r#"
test: tests.adaptive_error_rate_429
config:
  virtual_users: 30
  timeout: 60s
  step_timeout: 3s
  mock_strategy: disabled
  trace_mode: off
  adaptive:
    initial_vus: 4
    step_vus: 6
    min_step_vus: 2
    backoff_factor: 0.5
    evaluation_interval: 1s
    min_window_samples: 15
    confirm_breaches: 2
    stop_on_breakpoint: true
    slo:
      max_error_rate: 0.05
      max_client_cpu: 0.98
scenario:
  - name: call_api
    protocol: http
    method: GET
    endpoint: "{base_url}/api"
    validate:
      - response.status == 200
"#
    );

    let plan = TestPlan::from_yaml_str(&yaml).expect("parse plan");
    let exec_plan = Compiler::compile(&plan).expect("compile plan");
    let run_id = exec_plan.run_id.clone();

    RunManager::new(exec_plan, Arc::clone(&store))
        .execute()
        .await
        .expect("run executed");

    let state: RunState = serde_json::from_str(
        &store
            .get_run_state(&run_id)
            .expect("read state")
            .expect("state exists"),
    )
    .expect("parse state");
    assert_eq!(state, RunState::Completed);

    let summary: RunSummary = serde_json::from_str(
        &store
            .get_run_summary(&run_id)
            .expect("read summary")
            .expect("summary exists"),
    )
    .expect("parse summary");
    let adaptive = summary.adaptive_load.expect("adaptive_load present");
    assert_eq!(adaptive.status, AdaptiveStatus::BreakpointFound);
    let bp = adaptive.breakpoint_vus.expect("breakpoint_vus");
    assert!(
        (6..=14).contains(&bp),
        "expected breakpoint near 10 VUs, got {bp}; timeline={:?}",
        adaptive.timeline
    );
    assert!(
        adaptive
            .stop_reason
            .as_deref()
            .is_some_and(|r| r.contains("error_rate"))
    );

    server_handle.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn adaptive_does_not_weaken_system_failure_circuit_breaker() {
    let (base_url, server_handle) =
        spawn_status_cliff_server(0, "503 Service Unavailable", Duration::from_millis(10)).await;
    let (_tmp, store) = open_temp_store();

    let yaml = format!(
        r#"
test: tests.adaptive_cb_trip
config:
  virtual_users: 10
  timeout: 30s
  step_timeout: 3s
  mock_strategy: disabled
  circuit_breaker:
    enabled: true
    window: 10s
    min_samples: 3
    failure_rate_threshold: 0.5
    consecutive_failures: 3
  adaptive:
    initial_vus: 3
    step_vus: 3
    evaluation_interval: 2s
    min_window_samples: 20
    slo:
      max_p99_ms: 500.0
      max_client_cpu: 0.98
scenario:
  - name: broken_upstream
    protocol: http
    method: GET
    endpoint: "{base_url}/down"
"#
    );

    let plan = TestPlan::from_yaml_str(&yaml).expect("parse plan");
    let exec_plan = Compiler::compile(&plan).expect("compile plan");
    let run_id = exec_plan.run_id.clone();

    RunManager::new(exec_plan, Arc::clone(&store))
        .execute()
        .await
        .expect("run executed");

    let state: RunState = serde_json::from_str(
        &store
            .get_run_state(&run_id)
            .expect("read state")
            .expect("state exists"),
    )
    .expect("parse state");
    assert!(
        matches!(state, RunState::Failed(_)),
        "expected Failed due to circuit breaker, got {state:?}"
    );

    let summary: RunSummary = serde_json::from_str(
        &store
            .get_run_summary(&run_id)
            .expect("read summary")
            .expect("summary exists"),
    )
    .expect("parse summary");
    assert!(
        summary.circuit_breaker.is_some_and(|cb| cb.tripped),
        "circuit breaker must still trip on 503 outage during adaptive runs"
    );
    assert!(summary.adaptive_load.is_some());

    server_handle.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn adaptive_max_vus_reached_server_cap_and_live_snapshot() {
    let (base_url, server_handle) =
        spawn_status_cliff_server(100, "500 Internal Server Error", Duration::from_millis(10))
            .await;
    let (_tmp, store) = open_temp_store();
    let live_registry = Arc::new(LiveRunRegistry::new());

    let yaml = format!(
        r#"
test: tests.adaptive_max_vus_cap
config:
  virtual_users: 50
  duration: 3s
  timeout: 20s
  step_timeout: 3s
  mock_strategy: disabled
  trace_mode: off
  adaptive:
    initial_vus: 2
    step_vus: 4
    evaluation_interval: 1s
    min_window_samples: 10
    slo:
      max_p99_ms: 500.0
      max_client_cpu: 0.98
scenario:
  - name: fast_ok
    protocol: http
    method: GET
    endpoint: "{base_url}/ok"
"#
    );

    let plan = TestPlan::from_yaml_str(&yaml).expect("parse plan");
    let exec_plan = Compiler::compile(&plan).expect("compile plan");
    let run_id = exec_plan.run_id.clone();

    let manager = RunManager::new(exec_plan, Arc::clone(&store))
        .with_live_registry(Arc::clone(&live_registry))
        .with_max_active_vus_cap(6);

    let task = tokio::spawn(async move { manager.execute().await });

    // Poll briefly for live snapshot containing adaptive_load.
    let mut saw_live_adaptive = false;
    for _ in 0..25 {
        if let Some(snap) =
            live_registry.snapshot_local(&run_id, LiveStatsInterval::OneMinute, Utc::now())
            && snap.adaptive_load.is_some()
        {
            saw_live_adaptive = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(saw_live_adaptive, "expected live snapshot to expose adaptive_load");

    task.await
        .expect("task join")
        .expect("run execution succeeded");

    let summary: RunSummary = serde_json::from_str(
        &store
            .get_run_summary(&run_id)
            .expect("read summary")
            .expect("summary exists"),
    )
    .expect("parse summary");
    let adaptive = summary.adaptive_load.expect("adaptive_load present");
    assert_eq!(adaptive.status, AdaptiveStatus::MaxVusReached);
    assert!(
        adaptive.peak_healthy_vus <= 6,
        "server cap (6) must clamp peak_healthy_vus, got {}",
        adaptive.peak_healthy_vus
    );

    server_handle.abort();
}

#[test]
fn adaptive_schema_and_compile_time_guardrails() {
    let base = |cfg: &str| {
        format!(
            r#"
test: tests.adaptive_guardrails
config:
{cfg}
scenario:
  - name: s1
    protocol: script
    script: |
      context.ok = "true";
"#
        )
    };

    // 1. Unknown keys under config.adaptive and config.adaptive.slo
    let typo_yaml = base(
        r#"  virtual_users: 20
  adaptive:
    inital_vus: 5
    slo:
      max_p99_ms: 200.0
      max_cpu_pct: 0.8"#,
    );
    let unknowns = find_unknown_test_plan_keys(&typo_yaml).expect("parse YAML");
    assert!(
        unknowns
            .iter()
            .any(|d| d.path == "config.adaptive.inital_vus"
                && d.suggestion.as_deref() == Some("initial_vus")),
        "expected typo suggestion for inital_vus, got: {unknowns:?}"
    );
    assert!(
        unknowns
            .iter()
            .any(|d| d.path == "config.adaptive.slo.max_cpu_pct"),
        "expected unknown key diagnostic for max_cpu_pct, got: {unknowns:?}"
    );

    // 2. Mutual exclusion with ramp_up
    let mutex_yaml = base(
        r#"  virtual_users: 20
  ramp_up: 5s
  adaptive:
    slo:
      max_p99_ms: 250.0"#,
    );
    let err = Compiler::compile(&TestPlan::from_yaml_str(&mutex_yaml).unwrap())
        .unwrap_err()
        .to_string();
    assert!(err.contains("mutually exclusive"), "{err}");

    // 3. initial_vus > virtual_users
    let init_yaml = base(
        r#"  virtual_users: 10
  adaptive:
    initial_vus: 15
    slo:
      max_p99_ms: 250.0"#,
    );
    let err = Compiler::compile(&TestPlan::from_yaml_str(&init_yaml).unwrap())
        .unwrap_err()
        .to_string();
    assert!(err.contains("initial_vus"), "{err}");

    // 4. Neither max_p99_ms nor max_error_rate specified
    let no_slo_yaml = base(
        r#"  virtual_users: 10
  adaptive:
    slo:
      max_client_cpu: 0.85"#,
    );
    let err = Compiler::compile(&TestPlan::from_yaml_str(&no_slo_yaml).unwrap())
        .unwrap_err()
        .to_string();
    assert!(err.contains("max_p99_ms") && err.contains("max_error_rate"), "{err}");

    // 5. Out-of-range backoff_factor, evaluation_interval, max_client_cpu, max_error_rate, max_p99_ms
    for (snippet, expected) in [
        ("backoff_factor: 0.95\n    slo: { max_p99_ms: 100.0 }", "backoff_factor"),
        ("backoff_factor: 0.05\n    slo: { max_p99_ms: 100.0 }", "backoff_factor"),
        ("evaluation_interval: 500ms\n    slo: { max_p99_ms: 100.0 }", "evaluation_interval"),
        ("evaluation_interval: 90s\n    slo: { max_p99_ms: 100.0 }", "evaluation_interval"),
        ("min_step_vus: 20\n    step_vus: 10\n    slo: { max_p99_ms: 100.0 }", "min_step_vus"),
        ("strategy: target_p99\n    slo: { max_p99_ms: 100.0 }", "not yet implemented"),
        ("strategy: target_rps\n    slo: { max_p99_ms: 100.0 }", "not yet implemented"),
        ("slo: { max_p99_ms: 0.0 }", "max_p99_ms"),
        ("slo: { max_error_rate: 1.5 }", "max_error_rate"),
        ("slo: { max_p99_ms: 100.0, max_client_cpu: 0.99 }", "max_client_cpu"),
        ("slo: { max_p99_ms: 100.0, max_client_cpu: 0.05 }", "max_client_cpu"),
    ] {
        let yaml = base(&format!("  virtual_users: 20\n  adaptive:\n    {snippet}"));
        let plan = TestPlan::from_yaml_str(&yaml).unwrap_or_else(|e| panic!("parse failed for {snippet}: {e}"));
        let err = Compiler::compile(&plan)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains(expected),
            "expected '{expected}' for snippet '{snippet}', got: {err}"
        );
    }

    // 6. iterations: until_eof with stop_on_breakpoint: false and no duration
    let until_eof_yaml = r#"
test: tests.adaptive_until_eof_guard
config:
  virtual_users: 10
  iterations: until_eof
  adaptive:
    stop_on_breakpoint: false
    slo:
      max_p99_ms: 200.0
data_sources:
  - name: rows
    source: csv
    path: cookbook/data/users.csv
scenario:
  - name: s1
    protocol: script
    script: |
      context.ok = "true";
"#;
    let err = Compiler::compile(&TestPlan::from_yaml_str(until_eof_yaml).unwrap())
        .unwrap_err()
        .to_string();
    assert!(err.contains("requires config.duration"), "{err}");
}
