//! Tier-1/2 integration tests for Stage 2 Distributed Closed-Loop Adaptive Load.
//!
//! Covers:
//! - Manager + 2 remote gRPC `WorkerAgent`s converging on a 20-VU concurrency cliff with 50/50 split
//! - MCP `get_run_results_public` exposing top-level `adaptive_load` (`breakpoint_vus`, `peak_achieved_rps`, `stop_reason`, `timeline`)
//! - Worker CPU self-bottleneck telemetry merging (`status == ClientResourceCapped`)
//! - `RunLimiter.max_active_vus()` clamping on distributed runs
//! - `RunComparisonReport` (`compare_targets`) adaptive breakpoint deltas and Markdown rendering

use atlasuri::admin::server::RunLimiter;
use atlasuri::cluster::coordinator::ClusterCoordinator;
use atlasuri::cluster::manager_grpc::{
    ManagerGrpcService, enqueue_distributed_run, serve_manager_grpc,
};
use atlasuri::cluster::worker_agent::{WorkerAgent, WorkerAgentConfig};
use atlasuri::dsl::dsl_parser::TestPlan;
use atlasuri::engine::adaptive_controller::{AdaptiveLoadSummary, AdaptiveSloSnapshot, AdaptiveStatus};
use atlasuri::engine::compiler::Compiler;
use atlasuri::engine::config::StorageConfig;
use atlasuri::engine::state::RunState;
use atlasuri::engine::storage::{ControlPlaneStore, SqlStore};
use atlasuri::mcp::server::McpBackend;
use atlasuri::metrics::{
    CompareRequest, MetricClassification, RunSummary, compare_targets, render_comparison_markdown,
    summarize_results,
};
use atlasuri::profiles::{ResolvedVariables, SledProfileStore};
use atlasuri::testcases::store::SledTestCaseStore;
use chrono::Utc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;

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

async fn read_http_request_line(socket: &mut tokio::net::TcpStream) -> Option<String> {
    let mut buf = Vec::with_capacity(1024);
    let mut chunk = [0u8; 1024];
    loop {
        let n = socket.read(&mut chunk).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&chunk[..n]);
        if buf.windows(4).any(|w| w == b"\r\n\r\n") || buf.len() > 16_384 {
            break;
        }
    }
    String::from_utf8_lossy(&buf)
        .lines()
        .next()
        .map(ToString::to_string)
}

async fn spawn_cliff_server(
    cliff_concurrency: usize,
    fast_delay: Duration,
    slow_delay: Duration,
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
                while read_http_request_line(&mut socket).await.is_some() {
                    let (_guard, cur) = InFlightGuard::enter(&in_flight);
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

    (format!("http://127.0.0.1:{}", addr.port()), handle)
}

async fn start_manager(
    store: Arc<SqlStore>,
    profiles: Arc<SledProfileStore>,
    limiter: Arc<RunLimiter>,
    cancel: CancellationToken,
) -> (String, ClusterCoordinator) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind grpc");
    let port = listener.local_addr().expect("grpc addr").port();
    let grpc_addr = format!("http://127.0.0.1:{port}");
    let coord = ClusterCoordinator::new(
        Arc::clone(&store),
        "mgr-adaptive-test".to_string(),
        "localhost".to_string(),
        "http://127.0.0.1:8080".to_string(),
        grpc_addr.clone(),
        true,
    );
    coord
        .heartbeat_manager_once(5.0, 64.0, Utc::now())
        .await
        .expect("manager heartbeat");
    let service = ManagerGrpcService::new(store, profiles, coord.clone(), None, None)
        .with_limiter(limiter);
    tokio::spawn(async move {
        let _ = serve_manager_grpc(listener, service, cancel).await;
    });
    (grpc_addr, coord)
}

fn spawn_worker(
    worker_id: &str,
    manager_url: &str,
    max_vus: u32,
    cpu_pct: f64,
    cancel: CancellationToken,
) -> tokio::task::JoinHandle<anyhow::Result<()>> {
    let mut cfg = WorkerAgentConfig::remote_default(manager_url.to_string(), max_vus);
    cfg.worker_id = worker_id.to_string();
    cfg.heartbeat_interval = Duration::from_millis(350);
    cfg.poll_interval = Duration::from_millis(60);
    cfg.dead_man_timeout = Duration::from_secs(10);
    cfg.resource_override = Some(Arc::new(move || (cpu_pct, 200.0, 1000.0)));
    tokio::spawn(async move { WorkerAgent::new(cfg).run(cancel).await })
}

async fn wait_for_workers(store: &SqlStore, expected_ids: &[&str]) {
    for _ in 0..100 {
        let workers = store.list_workers().await.expect("list workers");
        if expected_ids
            .iter()
            .all(|id| workers.iter().any(|w| w.worker_id == *id))
        {
            return;
        }
        sleep(Duration::from_millis(40)).await;
    }
    panic!("timed out waiting for workers {expected_ids:?}");
}

async fn wait_for_terminal_state(store: &SqlStore, run_id: &str, max_wait: Duration) -> RunState {
    let deadline = tokio::time::Instant::now() + max_wait;
    loop {
        if let Ok(Some(raw)) = store.get_run_state(run_id)
            && let Ok(state) = serde_json::from_str::<RunState>(&raw)
            && matches!(
                state,
                RunState::Completed | RunState::Failed(_) | RunState::Cancelled
            )
        {
            return state;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for terminal state on run {run_id}"
        );
        sleep(Duration::from_millis(150)).await;
    }
}

fn open_store() -> (TempDir, Arc<SqlStore>, Arc<SledProfileStore>, Arc<SledTestCaseStore>) {
    let tmp = TempDir::new().expect("temp dir");
    let cfg = StorageConfig {
        data_dir: tmp.path().to_path_buf(),
        ..Default::default()
    };
    let store = Arc::new(SqlStore::new(&cfg).expect("open store"));
    let profiles = Arc::new(SledProfileStore::new(Arc::clone(&store)).expect("profiles"));
    let testcases = Arc::new(SledTestCaseStore::new(Arc::clone(&store)));
    (tmp, store, profiles, testcases)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn distributed_adaptive_converges_on_cliff_and_exposes_mcp_results() {
    let (base_url, server_handle) =
        spawn_cliff_server(20, Duration::from_millis(15), Duration::from_millis(280)).await;
    let (_tmp, store, profiles, testcases) = open_store();
    let limiter = Arc::new(RunLimiter::new(4, 100));
    let cancel = CancellationToken::new();

    let (grpc_url, coord) = start_manager(
        Arc::clone(&store),
        Arc::clone(&profiles),
        Arc::clone(&limiter),
        cancel.clone(),
    )
    .await;
    let w1 = spawn_worker("worker-a", &grpc_url, 20, 18.0, cancel.clone());
    let w2 = spawn_worker("worker-b", &grpc_url, 20, 22.0, cancel.clone());
    wait_for_workers(&store, &["worker-a", "worker-b"]).await;

    let yaml = format!(
        r#"
test: tests.distributed_adaptive_cliff
config:
  virtual_users: 40
  timeout: 60s
  step_timeout: 4s
  mock_strategy: disabled
  trace_mode: off
  adaptive:
    strategy: breakpoint
    initial_vus: 6
    step_vus: 8
    min_step_vus: 2
    backoff_factor: 0.5
    evaluation_interval: 1s
    settle_window: 0s
    min_window_samples: 15
    confirm_breaches: 2
    stop_on_breakpoint: true
    slo:
      max_p99_ms: 150.0
      max_client_cpu: 0.90
scenario:
  - name: hit
    protocol: http
    method: GET
    endpoint: "{base_url}/work"
    validate:
      - response.status == 200
"#
    );

    let plan = TestPlan::from_yaml_str(&yaml).expect("parse plan");
    let exec_plan = Compiler::compile(&plan).expect("compile plan");
    let run_id = exec_plan.run_id.clone();

    enqueue_distributed_run(&store, &exec_plan, &ResolvedVariables::default(), &yaml, Utc::now())
        .await
        .expect("enqueue distributed adaptive run");
    let dispatched = coord.dispatch_queued_runs_once(Utc::now()).await.expect("dispatch");
    assert_eq!(dispatched.runs_dispatched, 1);

    let shards = store.list_run_shards(&run_id).await.expect("list shards");
    assert_eq!(shards.len(), 2, "expected 2 shards split across 2 workers");

    let state = wait_for_terminal_state(&store, &run_id, Duration::from_secs(45)).await;
    let summary: RunSummary = serde_json::from_str(
        &store
            .get_run_summary(&run_id)
            .expect("get summary")
            .expect("summary exists"),
    )
    .expect("parse summary");
    assert_eq!(
        state,
        RunState::Completed,
        "adaptive_load={}",
        serde_json::to_string_pretty(&summary.adaptive_load).unwrap_or_default()
    );

    let adaptive = summary
        .adaptive_load
        .as_ref()
        .expect("RunSummary.adaptive_load populated");
    assert_eq!(adaptive.status, AdaptiveStatus::BreakpointFound);
    let bp = adaptive.breakpoint_vus.expect("breakpoint_vus set");
    assert!(
        (16..=24).contains(&bp),
        "expected breakpoint_vus within 20 ± 4, got {bp}; timeline={:?}",
        adaptive.timeline
    );
    assert!(!adaptive.timeline.is_empty());

    // MCP get_run_results exposes top-level adaptive_load alongside summary.
    let mcp = McpBackend::Embedded {
        store: Arc::clone(&store),
        profiles: Arc::clone(&profiles),
        testcases: Arc::clone(&testcases),
        limiter: Arc::clone(&limiter),
        prometheus: None,
    };
    let mcp_out = mcp
        .get_run_results_public(&run_id)
        .await
        .expect("mcp get_run_results");
    assert_eq!(mcp_out["adaptive_load"]["breakpoint_vus"], bp);
    assert!(mcp_out["adaptive_load"]["peak_achieved_rps"].as_f64().is_some());
    assert!(mcp_out["adaptive_load"]["stop_reason"].as_str().is_some());
    assert!(mcp_out["adaptive_load"]["timeline"].as_array().is_some_and(|a| !a.is_empty()));

    cancel.cancel();
    let _ = tokio::join!(w1, w2);
    server_handle.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn distributed_adaptive_cpu_guardrail_and_limiter_clamping() {
    let (base_url, server_handle) =
        spawn_cliff_server(100, Duration::from_millis(10), Duration::from_millis(10)).await;
    let (_tmp, store, profiles, _testcases) = open_store();
    // RunLimiter clamps virtual_users (40) down to 12.
    let limiter = Arc::new(RunLimiter::new(4, 12));
    let cancel = CancellationToken::new();

    let (grpc_url, coord) = start_manager(
        Arc::clone(&store),
        Arc::clone(&profiles),
        Arc::clone(&limiter),
        cancel.clone(),
    )
    .await;
    // Worker A reports 70% CPU, Worker B reports 80% CPU (below 85% claim threshold? Keep 80% with max_client_cpu=0.75).
    let w1 = spawn_worker("worker-cpu-1", &grpc_url, 40, 40.0, cancel.clone());
    let w2 = spawn_worker("worker-cpu-2", &grpc_url, 40, 80.0, cancel.clone());
    wait_for_workers(&store, &["worker-cpu-1", "worker-cpu-2"]).await;

    let yaml = format!(
        r#"
test: tests.distributed_adaptive_cpu_cap
config:
  virtual_users: 40
  duration: 3s
  timeout: 25s
  step_timeout: 3s
  mock_strategy: disabled
  trace_mode: off
  adaptive:
    initial_vus: 4
    step_vus: 6
    evaluation_interval: 1s
    min_window_samples: 5
    slo:
      max_p99_ms: 500.0
      max_client_cpu: 0.75
scenario:
  - name: hit
    protocol: http
    method: GET
    endpoint: "{base_url}/fast"
"#
    );

    let plan = TestPlan::from_yaml_str(&yaml).expect("parse plan");
    let exec_plan = Compiler::compile(&plan).expect("compile plan");
    let run_id = exec_plan.run_id.clone();

    enqueue_distributed_run(&store, &exec_plan, &ResolvedVariables::default(), &yaml, Utc::now())
        .await
        .expect("enqueue");
    let dispatched = coord.dispatch_queued_runs_once(Utc::now()).await.expect("dispatch");
    assert_eq!(dispatched.runs_dispatched, 1, "expected run to dispatch; report={dispatched:?}");
    let shards = store.list_run_shards(&run_id).await.expect("list shards");
    assert!(!shards.is_empty(), "expected at least 1 shard");

    let _state = wait_for_terminal_state(&store, &run_id, Duration::from_secs(20)).await;
    let summary: RunSummary = serde_json::from_str(
        &store
            .get_run_summary(&run_id)
            .expect("get summary")
            .expect("summary exists"),
    )
    .expect("parse summary");
    let adaptive = summary.adaptive_load.expect("adaptive_load present");
    assert_eq!(adaptive.status, AdaptiveStatus::ClientResourceCapped);
    assert!(
        adaptive.peak_healthy_vus <= 12,
        "RunLimiter (12) must clamp peak_healthy_vus, got {}",
        adaptive.peak_healthy_vus
    );

    cancel.cancel();
    let _ = tokio::join!(w1, w2);
    server_handle.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compare_targets_includes_adaptive_load_deltas_and_markdown() {
    let (_tmp, store, _profiles, testcases) = open_store();

    let make_adaptive_run = |run_id: &str, bp: u32, peak_vus: u32, peak_rps: f64| {
        let mut s = summarize_results(&[]);
        s.total_steps = 100;
        s.passed_steps = 100;
        s.elapsed_ms = Some(5_000);
        s.throughput_steps_per_sec = Some(20.0);
        s.adaptive_load = Some(AdaptiveLoadSummary {
            status: AdaptiveStatus::BreakpointFound,
            strategy: "breakpoint".to_string(),
            breakpoint_vus: Some(bp),
            peak_healthy_vus: peak_vus,
            peak_achieved_rps: peak_rps,
            stop_reason: Some(format!("locked at {bp} VUs")),
            slo: AdaptiveSloSnapshot {
                max_p99_ms: Some(250.0),
                max_error_rate: Some(0.02),
                max_client_cpu: 0.85,
            },
            timeline: Vec::new(),
        });
        store
            .store_run(
                run_id,
                r#"{"namespace":"tests.adaptive_cmp","config":{"virtual_users":100}}"#,
            )
            .expect("store run");
        store
            .set_run_state(run_id, r#""Completed""#)
            .expect("set state");
        store
            .set_run_summary(run_id, &serde_json::to_string(&s).expect("json"))
            .expect("set summary");
    };

    make_adaptive_run("run-left", 100, 100, 1200.0);
    make_adaptive_run("run-right", 60, 60, 720.0);

    let req = CompareRequest {
        kind: "run".to_string(),
        left_id: "run-left".to_string(),
        right_id: "run-right".to_string(),
        left_version: None,
        right_version: None,
        left_run_id: None,
        right_run_id: None,
        include_ai_summary: Some(false),
        thresholds: None,
    };
    let ai_disabled = atlasuri::metrics::EffectiveAiProviderConfig {
        mode: atlasuri::metrics::AiProviderMode::Disabled,
        endpoint: String::new(),
        model: String::new(),
        api_key: None,
        timeout_ms: 5_000,
        temperature: 0.2,
        max_tokens: 256,
        source: "test".to_string(),
    };
    let report = compare_targets(&store, &testcases, &ai_disabled, &req)
        .await
        .expect("compare_targets");

    let alc = report
        .adaptive_load
        .as_ref()
        .expect("adaptive_load comparison populated");
    let bp_delta = alc.breakpoint_vus_delta.as_ref().expect("bp delta");
    assert_eq!(bp_delta.left, Some(100.0));
    assert_eq!(bp_delta.right, Some(60.0));
    assert_eq!(bp_delta.classification, MetricClassification::Regressed);
    assert!(
        report
            .inferences
            .iter()
            .any(|i| i.category == "adaptive_breakpoint_regression")
    );

    let md = render_comparison_markdown(&report);
    assert!(md.contains("## Adaptive Load Comparison"));
    assert!(md.contains("Breakpoint VUs"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_distributed_adaptive_smooth_rps_staggered_heartbeats() {
    let (target_url, _target_handle) = spawn_cliff_server(
        1_000,
        Duration::from_millis(15),
        Duration::from_millis(15),
    )
    .await;

    let tmp = TempDir::new().expect("tempdir");
    let store = Arc::new(
        SqlStore::new(&StorageConfig {
            data_dir: tmp.path().to_path_buf(),
            ..Default::default()
        })
        .expect("sql store"),
    );
    let profiles = Arc::new(SledProfileStore::new(Arc::clone(&store)).expect("profiles"));
    let limiter = Arc::new(RunLimiter::new(4, 100));
    let cancel = CancellationToken::new();

    let (grpc_addr, coord) =
        start_manager(Arc::clone(&store), Arc::clone(&profiles), limiter, cancel.clone()).await;

    // Two workers with intentionally staggered heartbeat intervals (500ms vs 560ms)
    let mut cfg1 = WorkerAgentConfig::remote_default(grpc_addr.clone(), 10);
    cfg1.worker_id = "w-stagger-1".to_string();
    cfg1.heartbeat_interval = Duration::from_millis(500);
    cfg1.poll_interval = Duration::from_millis(50);
    cfg1.dead_man_timeout = Duration::from_secs(10);
    cfg1.resource_override = Some(Arc::new(|| (20.0, 200.0, 1000.0)));

    let mut cfg2 = WorkerAgentConfig::remote_default(grpc_addr, 10);
    cfg2.worker_id = "w-stagger-2".to_string();
    cfg2.heartbeat_interval = Duration::from_millis(560);
    cfg2.poll_interval = Duration::from_millis(50);
    cfg2.dead_man_timeout = Duration::from_secs(10);
    cfg2.resource_override = Some(Arc::new(|| (22.0, 200.0, 1000.0)));

    let w1_cancel = cancel.clone();
    let w1 = tokio::spawn(async move { WorkerAgent::new(cfg1).run(w1_cancel).await });
    sleep(Duration::from_millis(120)).await;
    let w2_cancel = cancel.clone();
    let w2 = tokio::spawn(async move { WorkerAgent::new(cfg2).run(w2_cancel).await });

    // Wait for both workers to register
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let workers = store.list_workers().await.expect("list workers");
        if workers.len() >= 2 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for 2 staggered workers to register"
        );
        sleep(Duration::from_millis(50)).await;
    }

    let yaml = format!(
        r#"
test: distributed.adaptive_smooth_rps
config:
  mock_strategy: disabled
  virtual_users: 6
  duration: 7s
  adaptive:
    strategy: breakpoint
    initial_vus: 6
    step_vus: 2
    min_step_vus: 1
    evaluation_interval: 1s
    settle_window: 0s
    min_window_samples: 5
    backoff_factor: 0.7
    confirm_breaches: 2
    stop_on_breakpoint: false
    slo:
      max_p99_ms: 250
      max_error_rate: 0.05
      max_client_cpu: 0.95
scenario:
  - name: steady_get
    protocol: https
    endpoint: "{target_url}/steady"
    method: GET
"#
    );
    let plan = TestPlan::from_yaml_str(&yaml).expect("parse yaml");
    let exec_plan = Compiler::compile(&plan).expect("compile plan");
    let run_id = exec_plan.run_id.clone();
    enqueue_distributed_run(
        &store,
        &exec_plan,
        &ResolvedVariables::default(),
        &yaml,
        Utc::now(),
    )
    .await
    .expect("enqueue distributed adaptive run");
    let dispatched = coord
        .dispatch_queued_runs_once(Utc::now())
        .await
        .expect("dispatch");
    assert_eq!(dispatched.runs_dispatched, 1);

    let run_deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let terminal_state: RunState = loop {
        if let Some(raw) = store.get_run_state(&run_id).expect("get state") {
            let st: RunState = serde_json::from_str(&raw).expect("parse RunState");
            if matches!(st, RunState::Completed | RunState::Failed(_)) {
                break st;
            }
        }
        assert!(
            tokio::time::Instant::now() < run_deadline,
            "timed out waiting for smooth adaptive run {run_id}"
        );
        sleep(Duration::from_millis(150)).await;
    };
    assert_eq!(terminal_state, RunState::Completed);

    let summary_json = store
        .get_run_summary(&run_id)
        .expect("summary query")
        .expect("summary exists");
    let summary: RunSummary = serde_json::from_str(&summary_json).expect("parse RunSummary");
    let adaptive = summary
        .adaptive_load
        .as_ref()
        .expect("adaptive_load populated");
    assert!(
        adaptive.timeline.len() >= 3,
        "expected >= 3 timeline points, got {}",
        adaptive.timeline.len()
    );

    // Exclude initial warm-up tick (index 0) and inspect steady-state RPS smoothness.
    let steady_rps: Vec<f64> = adaptive.timeline[1..]
        .iter()
        .filter(|pt| pt.window_samples > 0)
        .map(|pt| pt.achieved_rps)
        .collect();
    assert!(
        steady_rps.len() >= 2,
        "expected >= 2 non-empty steady-state ticks, got {steady_rps:?}"
    );
    let mean = steady_rps.iter().sum::<f64>() / steady_rps.len() as f64;
    let variance = steady_rps
        .iter()
        .map(|r| (r - mean).powi(2))
        .sum::<f64>()
        / steady_rps.len() as f64;
    let cv = variance.sqrt() / mean;
    let min_rps = steady_rps.iter().copied().fold(f64::INFINITY, f64::min);
    let max_rps = steady_rps.iter().copied().fold(f64::NEG_INFINITY, f64::max);
    let ratio = max_rps / min_rps;
    eprintln!(
        "steady_rps={steady_rps:?}, mean={mean:.1}, cv={cv:.4}, max/min={ratio:.3}"
    );
    assert!(
        cv < 0.15,
        "expected smooth steady-state RPS CV < 0.15, got {cv:.4} (samples={steady_rps:?})"
    );
    assert!(
        ratio < 1.5,
        "expected max/min RPS ratio < 1.5 (no 2x sawtooth), got {ratio:.3} (samples={steady_rps:?})"
    );

    cancel.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(3), w1).await;
    let _ = tokio::time::timeout(Duration::from_secs(3), w2).await;
}
