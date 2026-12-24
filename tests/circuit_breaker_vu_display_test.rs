//! Integration tests for Item 66: Accurate Circuit Breaker Status and VU Display.
//!
//! Validates end-to-end `Script -> Compiler -> RunManager -> SystemFailureCircuitBreaker -> RunSummary`
//! with real HTTP wire traffic (`mock_strategy: disabled`), verifying:
//! - `"Skipped (CB)"` for ramped-up VUs that executed 0 steps when CB trips
//! - `"Aborted (CB)"` for VUs that started steps and were stopped mid-run by CB
//! - `RunSummary.circuit_breaker` trip metadata (`tripped`, `tripped_at`, `reason`,
//!   `tripped_vu_id`, `threshold_config`, `skipped_vu_count`, `aborted_vu_count`)

use atlasuri::dsl::dsl_parser::TestPlan;
use atlasuri::engine::compiler::Compiler;
use atlasuri::engine::config::StorageConfig;
use atlasuri::engine::manager::RunManager;
use atlasuri::engine::state::RunState;
use atlasuri::engine::storage::sql_store::SqlStore;
use atlasuri::metrics::RunSummary;
use std::sync::Arc;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

async fn spawn_test_http_server() -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral port");
    let addr = listener.local_addr().expect("local addr");
    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            tokio::spawn(async move {
                let mut buf = [0u8; 2048];
                let n = socket.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                let first_line = req.lines().next().unwrap_or("");
                let (status, body) = if first_line.contains(" /ok") {
                    ("200 OK", r#"{"status":"ok"}"#)
                } else {
                    ("503 Service Unavailable", r#"{"error":"upstream down"}"#)
                };
                let resp = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = socket.write_all(resp.as_bytes()).await;
            });
        }
    });
    (format!("http://127.0.0.1:{}", addr.port()), handle)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_circuit_breaker_vu_states_and_trip_metadata_wire() {
    let (base_url, server_handle) = spawn_test_http_server().await;
    let tmp = TempDir::new().expect("temp dir");
    let cfg = StorageConfig {
        data_dir: tmp.path().to_path_buf(),
        ..Default::default()
    };
    let store = Arc::new(SqlStore::new(&cfg).expect("open sqlite store"));

    // 4 VUs with 3s ramp-up:
    // VU 0 starts at t=0, passes /ok, then hits /fail (503) twice -> trips consecutive_failures=2.
    // Later VUs are still in ramp-up and must wake immediately as "Skipped (CB)".
    let yaml = format!(
        r#"
test: tests.cb_vu_display
config:
  virtual_users: 4
  iterations: 3
  timeout: 15s
  step_timeout: 3s
  mock_strategy: disabled
  fail_on_http_error: true
  ramp_up:
    duration: 3s
    strategy: linear
  circuit_breaker:
    enabled: true
    window: 10s
    min_samples: 3
    failure_rate_threshold: 0.5
    consecutive_failures: 2
scenario:
  - name: health_check
    protocol: http
    method: GET
    endpoint: "{base_url}/ok"
  - name: unstable_call
    protocol: http
    method: GET
    endpoint: "{base_url}/fail"
"#
    );

    let plan = TestPlan::from_yaml_str(&yaml).expect("parse script");
    let compiled = Compiler::compile(&plan).expect("compile script");
    let run_id = compiled.run_id.clone();

    let manager = RunManager::new(compiled, Arc::clone(&store));
    manager.execute().await.expect("execute run");
    server_handle.abort();

    let state_json = store
        .get_run_state(&run_id)
        .expect("get run state")
        .expect("run state present");
    let run_state: RunState = serde_json::from_str(&state_json).expect("parse run state");
    assert!(
        matches!(run_state, RunState::Failed(_)),
        "expected Failed run state when CB trips, got: {run_state:?}"
    );

    let summary_json = store
        .get_run_summary(&run_id)
        .expect("get run summary")
        .expect("run summary present");
    let summary: RunSummary = serde_json::from_str(&summary_json).expect("parse run summary");

    let cb = summary
        .circuit_breaker
        .as_ref()
        .expect("circuit_breaker trip metadata must be present");
    assert!(cb.tripped);
    assert!(cb.tripped_at.is_some());
    assert!(cb.tripped_vu_id.is_some());
    let reason = cb.reason.as_deref().unwrap_or("");
    assert!(
        reason.contains("Circuit breaker tripped"),
        "unexpected reason: {reason}"
    );

    let cfg = cb
        .threshold_config
        .as_ref()
        .expect("threshold_config must be present");
    assert_eq!(cfg.window_ms, 10_000);
    assert_eq!(cfg.min_samples, 3);
    assert!((cfg.failure_rate_threshold - 0.5).abs() < f64::EPSILON);
    assert_eq!(cfg.consecutive_failures, Some(2));

    assert!(
        cb.skipped_vu_count >= 1,
        "expected at least 1 Skipped (CB) VU during ramp-up, vu_stats={:?}",
        summary.vu_stats
    );
    let skipped_vus: Vec<_> = summary
        .vu_stats
        .iter()
        .filter(|v| v.state == "Skipped (CB)")
        .collect();
    assert_eq!(skipped_vus.len(), cb.skipped_vu_count);
    for vu in skipped_vus {
        assert_eq!(vu.steps_passed, 0);
        assert_eq!(vu.steps_failed, 0);
        assert_eq!(vu.elapsed_ms, 0);
    }

    let aborted_count = summary
        .vu_stats
        .iter()
        .filter(|v| v.state == "Aborted (CB)")
        .count();
    assert_eq!(aborted_count, cb.aborted_vu_count);

    // No VU that was stopped by CB should ever be reported as Completed
    for vu in &summary.vu_stats {
        if vu.steps_passed == 0 && vu.steps_failed == 0 {
            assert_ne!(
                vu.state, "Completed",
                "zero-step VU {} must not be Completed after CB trip",
                vu.vu_id
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_circuit_breaker_live_podman_httpbin() {
    let Ok(base_url) = std::env::var("ATLASURI_LIVE_HTTPBIN_URL") else {
        return;
    };
    let base_url = base_url.trim_end_matches('/');
    let tmp = TempDir::new().expect("temp dir");
    let cfg = StorageConfig {
        data_dir: tmp.path().to_path_buf(),
        ..Default::default()
    };
    let store = Arc::new(SqlStore::new(&cfg).expect("open sqlite store"));

    let yaml = format!(
        r#"
test: tests.cb_live_podman_httpbin
config:
  virtual_users: 4
  iterations: 3
  timeout: 15s
  step_timeout: 3s
  mock_strategy: disabled
  fail_on_http_error: true
  ramp_up:
    duration: 3s
    strategy: linear
  circuit_breaker:
    enabled: true
    window: 10s
    min_samples: 3
    failure_rate_threshold: 0.5
    consecutive_failures: 2
scenario:
  - name: live_ok
    protocol: http
    method: GET
    endpoint: "{base_url}/status/200"
  - name: live_503
    protocol: http
    method: GET
    endpoint: "{base_url}/status/503"
"#
    );

    let plan = TestPlan::from_yaml_str(&yaml).expect("parse script");
    let compiled = Compiler::compile(&plan).expect("compile script");
    let run_id = compiled.run_id.clone();

    let manager = RunManager::new(compiled, Arc::clone(&store));
    manager.execute().await.expect("execute live podman run");

    let state_json = store
        .get_run_state(&run_id)
        .expect("get run state")
        .expect("run state present");
    let run_state: RunState = serde_json::from_str(&state_json).expect("parse run state");
    assert!(matches!(run_state, RunState::Failed(_)));

    let summary_json = store
        .get_run_summary(&run_id)
        .expect("get run summary")
        .expect("run summary present");
    let summary: RunSummary = serde_json::from_str(&summary_json).expect("parse run summary");

    let cb = summary
        .circuit_breaker
        .as_ref()
        .expect("circuit_breaker metadata must be present for live podman run");
    assert!(cb.tripped);
    assert!(cb.tripped_at.is_some());
    assert!(cb.tripped_vu_id.is_some());
    assert!(cb.skipped_vu_count >= 1);
    assert!(summary.passed_steps >= 1);
    assert!(summary.failed_steps >= 2);
}
