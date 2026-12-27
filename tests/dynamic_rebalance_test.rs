//! Stage 4 integration & chaos tests for Dynamic Worker Rebalancing & Resilient Shard Failover.
//!
//! Covers all 7 scenarios in `specs/ADAPTIVE_LOAD_SPEC.md` §6.2:
//! 1. Positive — functional test worker crash failover with zero double-counting
//! 2. Negative — functional `fail_fast` policy fails immediately on worker loss
//! 3. Edge — zombie worker stale-epoch fencing on `HeartbeatAndReport` & `CompleteShard`
//! 4. Negative — poison-pill `max_shard_reassignments` cap fails run loudly
//! 5. Edge — zero-worker `requeue_grace_timeout` timeout failure & recovery
//! 6. Functional — mid-run elastic worker join (`2 -> 4` workers) on an adaptive run
//! 7. Non-regression — `SystemFailureCircuitBreaker` on `503` storm aborts without failover

use atlasuri::admin::metrics::PrometheusMetrics;
use atlasuri::admin::server::RunLimiter;
use atlasuri::cluster::coordinator::{ClusterCoordinator, load_rebalance_summary};
use atlasuri::cluster::manager_grpc::{
    ManagerGrpcService, enqueue_distributed_run, serve_manager_grpc,
};
use atlasuri::cluster::proto::{
    ClaimShardRequest, ClusterServiceClient, CompleteShardRequest, HeartbeatAndReportRequest,
    MetricBucketProto, RegisterWorkerRequest, ShardLiveStateProto,
};
use atlasuri::cluster::worker_agent::{WorkerAgent, WorkerAgentConfig};
use atlasuri::cluster::{SHARD_LEASE_TIMEOUT_SECS, SOFT_AFFINITY_RECLAIM_SECS};
use atlasuri::dsl::dsl_parser::TestPlan;
use atlasuri::engine::compiler::Compiler;
use atlasuri::engine::config::StorageConfig;
use atlasuri::engine::state::RunState;
use atlasuri::engine::storage::{ControlPlaneStore, MetricsStore, SqlStore, WorkerRecord};
use atlasuri::metrics::RunSummary;
use atlasuri::profiles::{ResolvedVariables, SledProfileStore};
use chrono::{Duration as ChronoDuration, Utc};
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;

fn open_test_store() -> (TempDir, Arc<SqlStore>, Arc<SledProfileStore>, Arc<PrometheusMetrics>) {
    let tmp = TempDir::new().expect("tempdir");
    let store = Arc::new(
        SqlStore::new(&StorageConfig {
            data_dir: tmp.path().to_path_buf(),
            ..Default::default()
        })
        .expect("sql store"),
    );
    let profiles = Arc::new(SledProfileStore::new(Arc::clone(&store)).expect("profiles"));
    let prom = Arc::new(PrometheusMetrics::new());
    (tmp, store, profiles, prom)
}

async fn start_manager(
    store: Arc<SqlStore>,
    profiles: Arc<SledProfileStore>,
    prom: Arc<PrometheusMetrics>,
    cancel: CancellationToken,
) -> (String, ClusterCoordinator) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind grpc");
    let port = listener.local_addr().expect("grpc addr").port();
    let grpc_addr = format!("http://127.0.0.1:{port}");
    let coord = ClusterCoordinator::new(
        Arc::clone(&store),
        "mgr-rebal-test".to_string(),
        "localhost".to_string(),
        "http://127.0.0.1:8080".to_string(),
        grpc_addr.clone(),
        true,
    )
    .with_prometheus(Arc::clone(&prom));
    coord
        .heartbeat_manager_once(5.0, 64.0, Utc::now())
        .await
        .expect("manager heartbeat");
    let service = ManagerGrpcService::new(store, profiles, coord.clone(), None, Some(prom))
        .with_limiter(Arc::new(RunLimiter::new(10, 500)));
    tokio::spawn(async move {
        let _ = serve_manager_grpc(listener, service, cancel).await;
    });
    (grpc_addr, coord)
}

async fn spawn_http_server(status_code: u16, delay: Duration) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind http");
    let port = listener.local_addr().expect("http addr").port();
    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            tokio::spawn(async move {
                let mut buf = [0u8; 2048];
                while let Ok(n) = socket.read(&mut buf).await {
                    if n == 0 {
                        break;
                    }
                    if !delay.is_zero() {
                        sleep(delay).await;
                    }
                    let body = r#"{"ok":true}"#;
                    let reason = if status_code == 200 { "OK" } else { "Service Unavailable" };
                    let resp = format!(
                        "HTTP/1.1 {status_code} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n{body}",
                        body.len()
                    );
                    if socket.write_all(resp.as_bytes()).await.is_err() {
                        break;
                    }
                }
            });
        }
    });
    format!("http://127.0.0.1:{port}")
}

fn spawn_worker(
    worker_id: &str,
    manager_url: &str,
    max_vus: u32,
    cancel: CancellationToken,
) -> tokio::task::JoinHandle<anyhow::Result<()>> {
    let mut cfg = WorkerAgentConfig::remote_default(manager_url.to_string(), max_vus);
    cfg.worker_id = worker_id.to_string();
    cfg.heartbeat_interval = Duration::from_millis(250);
    cfg.poll_interval = Duration::from_millis(50);
    cfg.dead_man_timeout = Duration::from_secs(10);
    cfg.resource_override = Some(Arc::new(|| (15.0, 200.0, 1000.0)));
    tokio::spawn(async move { WorkerAgent::new(cfg).run(cancel).await })
}

async fn wait_for_workers(store: &SqlStore, ids: &[&str]) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let workers = store.list_workers().await.expect("list workers");
        if ids
            .iter()
            .all(|id| workers.iter().any(|w| w.worker_id == *id && w.status == "Online"))
        {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for workers {ids:?}"
        );
        sleep(Duration::from_millis(40)).await;
    }
}

async fn wait_for_terminal(store: &SqlStore, run_id: &str, timeout: Duration) -> RunState {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Some(raw) = store.get_run_state(run_id).expect("get state") {
            let st: RunState = serde_json::from_str(&raw).expect("parse RunState");
            if matches!(st, RunState::Completed | RunState::Failed(_) | RunState::Cancelled) {
                return st;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for terminal state on run {run_id}"
        );
        sleep(Duration::from_millis(50)).await;
    }
}

fn make_worker_row(worker_id: &str, max_vus: u32, now: chrono::DateTime<Utc>) -> WorkerRecord {
    WorkerRecord {
        worker_id: worker_id.to_string(),
        manager_id: "mgr-rebal-test".to_string(),
        hostname: "host".to_string(),
        kind: "remote".to_string(),
        version: "0.1.1".to_string(),
        status: "Online".to_string(),
        max_vus,
        active_vus: 0,
        available_vus: max_vus,
        effective_available_vus: max_vus,
        active_shards: 0,
        cpu_pct: 10.0,
        mem_used_mb: 128.0,
        mem_total_mb: 1024.0,
        mem_pct: 12.5,
        accepting_work: true,
        tags_json: "{}".to_string(),
        started_at: now,
        last_heartbeat_at: now,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_functional_worker_crash_failover_no_double_counting() {
    let target_url = spawn_http_server(200, Duration::from_millis(20)).await;
    let (_tmp, store, profiles, prom) = open_test_store();
    let cancel = CancellationToken::new();
    let (grpc_url, coord) = start_manager(
        Arc::clone(&store),
        Arc::clone(&profiles),
        Arc::clone(&prom),
        cancel.clone(),
    )
    .await;

    let now = Utc::now();
    let yaml = format!(
        r#"
test: rebalance.functional_failover
config:
  mock_strategy: disabled
  virtual_users: 10
  iterations: 1
  resilience:
    failover_enabled: true
    max_shard_reassignments: 2
    requeue_grace_timeout: 15s
    functional_retry_policy: safe_replay
scenario:
  - name: checkout
    protocol: https
    endpoint: "{target_url}/checkout"
    method: GET
"#
    );
    let plan = TestPlan::from_yaml_str(&yaml).unwrap();
    let exec_plan = Compiler::compile(&plan).unwrap();
    let run_id = exec_plan.run_id.clone();

    // Seed two workers directly so we deterministically simulate Worker 1 crashing mid-shard
    // while Worker 2 picks up the failed-over shard over live gRPC.
    store.upsert_worker(&make_worker_row("w1", 5, now)).await.unwrap();
    store.upsert_worker(&make_worker_row("w2", 5, now)).await.unwrap();

    enqueue_distributed_run(&store, &exec_plan, &ResolvedVariables::default(), &yaml, now)
        .await
        .unwrap();
    let disp = coord.dispatch_queued_runs_once(now).await.unwrap();
    assert_eq!(disp.runs_dispatched, 1);

    let ch = tonic::transport::Channel::from_shared(grpc_url.clone())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let client = ClusterServiceClient::new(ch);
    client
        .register_worker(RegisterWorkerRequest {
            worker_id: "w1".to_string(),
            hostname: "h1".to_string(),
            kind: "remote".to_string(),
            version: "0.1.1".to_string(),
            max_vus: 5,
            cpu_pct: 10.0,
            mem_used_mb: 100.0,
            mem_total_mb: 1000.0,
            tags_json: "{}".to_string(),
        })
        .await
        .unwrap();
    let c1 = client
        .claim_shard(ClaimShardRequest {
            worker_id: "w1".to_string(),
            available_vus: 5,
            cpu_pct: 10.0,
            mem_pct: 10.0,
            accepting_work: true,
        })
        .await
        .unwrap()
        .into_inner();
    assert!(c1.has_shard);
    assert_eq!(c1.shard_epoch, 1);

    // Inject a partial metric bucket from crashed epoch 1 (must NOT be double-counted!)
    let mut hist = hdrhistogram::Histogram::<u64>::new_with_bounds(1, 3_600_000, 3).unwrap();
    hist.record_n(20, 3).unwrap();
    let mut hist_bytes = Vec::new();
    use hdrhistogram::serialization::Serializer as _;
    hdrhistogram::serialization::V2DeflateSerializer::new()
        .serialize(&hist, &mut hist_bytes)
        .unwrap();
    store
        .insert_metric_bucket(&atlasuri::engine::storage::MetricBucketRecord {
            run_id: run_id.clone(),
            shard_id: c1.shard_id.clone(),
            worker_id: "w1".to_string(),
            bucket_start: now,
            step_name: "checkout".to_string(),
            protocol: "https".to_string(),
            passed_count: 3,
            failed_count: 0,
            unrecovered_failures: 0,
            min_latency_ms: 20,
            max_latency_ms: 20,
            sum_latency_ms: 60,
            histogram_bytes: hist_bytes,
            custom_metrics_json: "[]".to_string(),
            vu_stats_json: "[]".to_string(),
            shard_epoch: 1,
        })
        .await
        .unwrap();

    // Advance past shard lease expiry so reaper fails over w1's shard (epoch 1 -> 2)
    let t_expire = now + ChronoDuration::seconds(SHARD_LEASE_TIMEOUT_SECS + 5);
    // Keep w2 fresh and online
    store.upsert_worker(&make_worker_row("w2", 10, t_expire)).await.unwrap();
    let reap = coord.reap_once(t_expire).await.unwrap();
    assert_eq!(reap.runs_failed, 0);

    let failed_over = store.get_shard(&c1.shard_id).await.unwrap().unwrap();
    assert_eq!(failed_over.shard_epoch, 2);
    assert_eq!(failed_over.reassignment_count, 1);
    assert_eq!(failed_over.status, "Queued");

    // Start real Worker 2 (10 VUs) to claim & execute both shards against the live HTTP server
    let w2 = spawn_worker("w2", &grpc_url, 10, cancel.clone());
    let state = wait_for_terminal(&store, &run_id, Duration::from_secs(15)).await;
    assert_eq!(state, RunState::Completed);

    let summary_raw = store.get_run_summary(&run_id).unwrap().unwrap();
    let summary: RunSummary = serde_json::from_str(&summary_raw).unwrap();
    assert_eq!(
        summary.total_steps, 10,
        "epoch 1 partial bucket must be excluded so total_steps == 10 (no double-counting)"
    );
    assert_eq!(summary.passed_steps, 10);
    let reb = summary.rebalance.expect("rebalance summary populated");
    assert_eq!(reb.failover_count, 1);

    let metrics_text = prom.render(&RunLimiter::new(10, 500));
    assert!(metrics_text.contains("atlasuri_shard_failovers_total{reason=\"lease_expired\"} 1"));

    cancel.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(3), w2).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_functional_fail_fast_policy_fails_immediately() {
    let (_tmp, store, profiles, prom) = open_test_store();
    let cancel = CancellationToken::new();
    let (_grpc_url, coord) = start_manager(
        Arc::clone(&store),
        Arc::clone(&profiles),
        Arc::clone(&prom),
        cancel.clone(),
    )
    .await;

    let now = Utc::now();
    let yaml = r#"
test: rebalance.fail_fast
config:
  mock_strategy: disabled
  virtual_users: 4
  iterations: 1
  resilience:
    failover_enabled: true
    max_shard_reassignments: 2
    functional_retry_policy: fail_fast
scenario:
  - name: charge
    protocol: https
    endpoint: "http://127.0.0.1:9/charge"
    method: POST
"#;
    let exec_plan = Compiler::compile(&TestPlan::from_yaml_str(yaml).unwrap()).unwrap();
    let run_id = exec_plan.run_id.clone();

    store.upsert_worker(&make_worker_row("w1", 4, now)).await.unwrap();
    store.upsert_worker(&make_worker_row("w2", 4, now)).await.unwrap();
    enqueue_distributed_run(&store, &exec_plan, &ResolvedVariables::default(), yaml, now)
        .await
        .unwrap();
    coord.dispatch_queued_runs_once(now).await.unwrap();
    let claimed = store
        .claim_next_shard(
            "w1",
            "mgr-rebal-test",
            4,
            now + ChronoDuration::seconds(SHARD_LEASE_TIMEOUT_SECS),
            now - ChronoDuration::seconds(SOFT_AFFINITY_RECLAIM_SECS),
            now,
        )
        .await
        .unwrap()
        .unwrap();

    let t_expire = now + ChronoDuration::seconds(SHARD_LEASE_TIMEOUT_SECS + 5);
    store.upsert_worker(&make_worker_row("w2", 4, t_expire)).await.unwrap();
    let reap = coord.reap_once(t_expire).await.unwrap();
    assert_eq!(reap.runs_failed, 1);
    assert_eq!(reap.shards_reaped, 1);

    let state: RunState =
        serde_json::from_str(&store.get_run_state(&run_id).unwrap().unwrap()).unwrap();
    match state {
        RunState::Failed(msg) => assert!(msg.contains("fail_fast"), "unexpected error: {msg}"),
        other => panic!("expected Failed(fail_fast), got {other:?}"),
    }
    let sh = store.get_shard(&claimed.shard_id).await.unwrap().unwrap();
    assert_eq!(sh.reassignment_count, 0);
    cancel.cancel();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_zombie_worker_stale_epoch_fencing() {
    let (_tmp, store, profiles, prom) = open_test_store();
    let cancel = CancellationToken::new();
    let (grpc_url, coord) = start_manager(
        Arc::clone(&store),
        Arc::clone(&profiles),
        Arc::clone(&prom),
        cancel.clone(),
    )
    .await;

    let now = Utc::now();
    let yaml = r#"
test: rebalance.zombie_fence
config:
  mock_strategy: disabled
  virtual_users: 4
  iterations: 1
  resilience:
    failover_enabled: true
    max_shard_reassignments: 2
    functional_retry_policy: safe_replay
scenario:
  - name: ping
    protocol: https
    endpoint: "http://127.0.0.1:9/ping"
    method: GET
"#;
    let exec_plan = Compiler::compile(&TestPlan::from_yaml_str(yaml).unwrap()).unwrap();
    let run_id = exec_plan.run_id.clone();

    store.upsert_worker(&make_worker_row("w1", 4, now)).await.unwrap();
    store.upsert_worker(&make_worker_row("w2", 4, now)).await.unwrap();
    enqueue_distributed_run(&store, &exec_plan, &ResolvedVariables::default(), yaml, now)
        .await
        .unwrap();
    coord.dispatch_queued_runs_once(now).await.unwrap();

    let s1 = store
        .claim_next_shard(
            "w1",
            "mgr-rebal-test",
            4,
            now + ChronoDuration::seconds(SHARD_LEASE_TIMEOUT_SECS),
            now - ChronoDuration::seconds(SOFT_AFFINITY_RECLAIM_SECS),
            now,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(s1.shard_epoch, 1);

    // Expire w1 -> requeue epoch 2 -> w2 claims epoch 2
    let t_expire = now + ChronoDuration::seconds(SHARD_LEASE_TIMEOUT_SECS + 5);
    store.upsert_worker(&make_worker_row("w2", 4, t_expire)).await.unwrap();
    coord.reap_once(t_expire).await.unwrap();
    let s2 = store
        .claim_next_shard(
            "w2",
            "mgr-rebal-test",
            4,
            t_expire + ChronoDuration::seconds(SHARD_LEASE_TIMEOUT_SECS),
            t_expire - ChronoDuration::seconds(SOFT_AFFINITY_RECLAIM_SECS),
            t_expire,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(s2.shard_id, s1.shard_id);
    assert_eq!(s2.shard_epoch, 2);

    // Returning zombie w1 sends stale HeartbeatAndReport(epoch=1) and CompleteShard(epoch=1)
    let ch = tonic::transport::Channel::from_shared(grpc_url.clone())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let client = ClusterServiceClient::new(ch);
    let stale_hb = client
        .heartbeat_and_report(HeartbeatAndReportRequest {
            worker_id: "w1".to_string(),
            active_vus: 4,
            available_vus: 0,
            active_shards: 1,
            cpu_pct: 10.0,
            mem_used_mb: 100.0,
            mem_total_mb: 1000.0,
            mem_pct: 10.0,
            accepting_work: false,
            active_shard_ids: vec![s1.shard_id.clone()],
            metric_buckets: vec![MetricBucketProto {
                run_id: run_id.clone(),
                shard_id: s1.shard_id.clone(),
                worker_id: "w1".to_string(),
                bucket_start_ms: now.timestamp_millis(),
                step_name: "ping".to_string(),
                protocol: "https".to_string(),
                passed_count: 99,
                failed_count: 0,
                unrecovered_failures: 0,
                min_latency_ms: 1,
                max_latency_ms: 1,
                sum_latency_ms: 99,
                histogram_v2_deflate: Vec::new(),
                custom_metrics_json: "[]".to_string(),
                bucket_duration_ms: 1000,
                shard_epoch: 1,
            }],
            step_traces: Vec::new(),
            feed_metrics: None,
            shard_live_states: vec![ShardLiveStateProto {
                run_id: run_id.clone(),
                shard_id: s1.shard_id.clone(),
                vu_stats_json: "[]".to_string(),
                resource_stats_json: "{}".to_string(),
                skip_reasons: Default::default(),
                step_traces_truncated: false,
                failure_groups_json: "[]".to_string(),
                active_vus: 4,
                shard_epoch: 1,
            }],
        })
        .await
        .unwrap()
        .into_inner();
    assert!(
        stale_hb
            .commands
            .iter()
            .any(|c| c.shard_id == s1.shard_id && c.should_cancel),
        "expected should_cancel=true for stale zombie worker"
    );

    let stale_complete = client
        .complete_shard(CompleteShardRequest {
            worker_id: "w1".to_string(),
            shard_id: s1.shard_id.clone(),
            run_id: run_id.clone(),
            terminal_status: "Completed".to_string(),
            error_message: String::new(),
            hard_error_message: String::new(),
            vu_stats_json: "[]".to_string(),
            resource_stats_json: "{}".to_string(),
            step_traces_truncated: false,
            final_metric_buckets: Vec::new(),
            final_step_traces: Vec::new(),
            skip_reasons: Default::default(),
            feed_metrics: None,
            failure_groups_json: "[]".to_string(),
            shard_epoch: 1,
        })
        .await
        .unwrap()
        .into_inner();
    assert!(!stale_complete.acknowledged);
    assert!(!stale_complete.run_finalized);

    // Ensure zombie's 99-step bucket was NEVER persisted
    assert!(store.list_metric_buckets(&run_id).await.unwrap().is_empty());

    // Now legitimate w2 completes epoch 2 cleanly
    let ok_complete = client
        .complete_shard(CompleteShardRequest {
            worker_id: "w2".to_string(),
            shard_id: s2.shard_id.clone(),
            run_id: run_id.clone(),
            terminal_status: "Completed".to_string(),
            error_message: String::new(),
            hard_error_message: String::new(),
            vu_stats_json: "[]".to_string(),
            resource_stats_json: "{}".to_string(),
            step_traces_truncated: false,
            final_metric_buckets: vec![{
                use hdrhistogram::serialization::Serializer as _;
                let mut h = hdrhistogram::Histogram::<u64>::new_with_bounds(1, 3_600_000, 3).unwrap();
                h.record_n(5, 4).unwrap();
                let mut h_bytes = Vec::new();
                hdrhistogram::serialization::V2DeflateSerializer::new()
                    .serialize(&h, &mut h_bytes)
                    .unwrap();
                MetricBucketProto {
                    run_id: run_id.clone(),
                    shard_id: s2.shard_id.clone(),
                    worker_id: "w2".to_string(),
                    bucket_start_ms: t_expire.timestamp_millis(),
                    step_name: "ping".to_string(),
                    protocol: "https".to_string(),
                    passed_count: 4,
                    failed_count: 0,
                    unrecovered_failures: 0,
                    min_latency_ms: 5,
                    max_latency_ms: 5,
                    sum_latency_ms: 20,
                    histogram_v2_deflate: h_bytes,
                    custom_metrics_json: "[]".to_string(),
                    bucket_duration_ms: 1000,
                    shard_epoch: 2,
                }
            }],
            final_step_traces: Vec::new(),
            skip_reasons: Default::default(),
            feed_metrics: None,
            failure_groups_json: "[]".to_string(),
            shard_epoch: 2,
        })
        .await
        .unwrap()
        .into_inner();
    assert!(ok_complete.acknowledged);
    assert!(ok_complete.run_finalized);

    let summary: RunSummary =
        serde_json::from_str(&store.get_run_summary(&run_id).unwrap().unwrap()).unwrap();
    assert_eq!(summary.total_steps, 4);
    let reb = summary.rebalance.expect("rebalance summary");
    assert!(reb.stale_epoch_rejections >= 2);
    assert!(
        prom.render(&RunLimiter::new(10, 500))
            .contains("atlasuri_stale_epoch_rejections_total ")
    );
    cancel.cancel();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_poison_pill_max_shard_reassignments_cap() {
    let (_tmp, store, profiles, prom) = open_test_store();
    let cancel = CancellationToken::new();
    let (_grpc_url, coord) = start_manager(
        Arc::clone(&store),
        Arc::clone(&profiles),
        Arc::clone(&prom),
        cancel.clone(),
    )
    .await;

    let mut t = Utc::now();
    let yaml = r#"
test: rebalance.poison_pill
config:
  mock_strategy: disabled
  virtual_users: 2
  iterations: 1
  resilience:
    failover_enabled: true
    max_shard_reassignments: 2
    functional_retry_policy: safe_replay
scenario:
  - name: boom
    protocol: https
    endpoint: "http://127.0.0.1:9/boom"
    method: GET
"#;
    let exec_plan = Compiler::compile(&TestPlan::from_yaml_str(yaml).unwrap()).unwrap();
    let run_id = exec_plan.run_id.clone();

    store.upsert_worker(&make_worker_row("w1", 2, t)).await.unwrap();
    store.upsert_worker(&make_worker_row("w2", 2, t)).await.unwrap();
    enqueue_distributed_run(&store, &exec_plan, &ResolvedVariables::default(), yaml, t)
        .await
        .unwrap();
    coord.dispatch_queued_runs_once(t).await.unwrap();

    for expected_epoch in 2..=3 {
        let _ = store
            .claim_next_shard(
                "w1",
                "mgr-rebal-test",
                2,
                t + ChronoDuration::seconds(SHARD_LEASE_TIMEOUT_SECS),
                t - ChronoDuration::seconds(SOFT_AFFINITY_RECLAIM_SECS),
                t,
            )
            .await
            .unwrap()
            .unwrap();
        t += ChronoDuration::seconds(SHARD_LEASE_TIMEOUT_SECS + 5);
        store.upsert_worker(&make_worker_row("w2", 2, t)).await.unwrap();
        let reap = coord.reap_once(t).await.unwrap();
        assert_eq!(reap.runs_failed, 0);
        let shards = store.list_run_shards(&run_id).await.unwrap();
        assert_eq!(shards[0].shard_epoch, expected_epoch);
    }

    // Third crash exceeds max_shard_reassignments == 2
    let _ = store
        .claim_next_shard(
            "w1",
            "mgr-rebal-test",
            2,
            t + ChronoDuration::seconds(SHARD_LEASE_TIMEOUT_SECS),
            t - ChronoDuration::seconds(SOFT_AFFINITY_RECLAIM_SECS),
            t,
        )
        .await
        .unwrap()
        .unwrap();
    t += ChronoDuration::seconds(SHARD_LEASE_TIMEOUT_SECS + 5);
    store.upsert_worker(&make_worker_row("w2", 2, t)).await.unwrap();
    let reap = coord.reap_once(t).await.unwrap();
    assert_eq!(reap.runs_failed, 1);

    let state: RunState =
        serde_json::from_str(&store.get_run_state(&run_id).unwrap().unwrap()).unwrap();
    match state {
        RunState::Failed(msg) => {
            assert!(msg.contains("max_shard_reassignments"), "unexpected error: {msg}")
        }
        other => panic!("expected Failed(max_shard_reassignments), got {other:?}"),
    }
    let reb = load_rebalance_summary(&store, &run_id).await.unwrap();
    assert!(reb.events.iter().any(|e| e.kind == "failover_exhausted"));
    cancel.cancel();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_zero_worker_grace_timeout_and_recovery() {
    let (_tmp, store, profiles, prom) = open_test_store();
    let cancel = CancellationToken::new();
    let (_grpc_url, coord) = start_manager(
        Arc::clone(&store),
        Arc::clone(&profiles),
        Arc::clone(&prom),
        cancel.clone(),
    )
    .await;

    let t0 = Utc::now();
    let yaml = r#"
test: rebalance.zero_worker_grace
config:
  mock_strategy: disabled
  virtual_users: 2
  iterations: 1
  resilience:
    failover_enabled: true
    max_shard_reassignments: 2
    requeue_grace_timeout: 5s
scenario:
  - name: ping
    protocol: https
    endpoint: "http://127.0.0.1:9/ping"
    method: GET
"#;
    // Case A: zero workers past grace timeout -> run fails loudly
    let p_a = Compiler::compile(&TestPlan::from_yaml_str(yaml).unwrap()).unwrap();
    let id_a = p_a.run_id.clone();
    store.upsert_worker(&make_worker_row("w-sole-a", 2, t0)).await.unwrap();
    enqueue_distributed_run(&store, &p_a, &ResolvedVariables::default(), yaml, t0)
        .await
        .unwrap();
    coord.dispatch_queued_runs_once(t0).await.unwrap();
    store
        .claim_next_shard(
            "w-sole-a",
            "mgr-rebal-test",
            2,
            t0 + ChronoDuration::seconds(SHARD_LEASE_TIMEOUT_SECS),
            t0 - ChronoDuration::seconds(SOFT_AFFINITY_RECLAIM_SECS),
            t0,
        )
        .await
        .unwrap()
        .unwrap();

    let t_exp = t0 + ChronoDuration::seconds(SHARD_LEASE_TIMEOUT_SECS + 5);
    let r1 = coord.reap_once(t_exp).await.unwrap();
    assert_eq!(r1.runs_failed, 0, "should wait in grace window");
    let sh_a = store.list_run_shards(&id_a).await.unwrap();
    assert_eq!(sh_a[0].status, "Queued");
    assert!(sh_a[0].requeue_deadline_at.is_some());

    let t_past_grace = t_exp + ChronoDuration::seconds(6);
    let r2 = coord.reap_once(t_past_grace).await.unwrap();
    assert_eq!(r2.runs_failed, 1, "should fail after grace deadline");
    let st_a: RunState =
        serde_json::from_str(&store.get_run_state(&id_a).unwrap().unwrap()).unwrap();
    assert!(matches!(st_a, RunState::Failed(ref m) if m.contains("requeue_grace_timeout")));

    // Case B: replacement worker registers before grace deadline -> recovers cleanly
    let t_b = t_past_grace + ChronoDuration::seconds(1);
    let p_b = Compiler::compile(&TestPlan::from_yaml_str(yaml).unwrap()).unwrap();
    let id_b = p_b.run_id.clone();
    store.upsert_worker(&make_worker_row("w-sole-b", 2, t_b)).await.unwrap();
    enqueue_distributed_run(&store, &p_b, &ResolvedVariables::default(), yaml, t_b)
        .await
        .unwrap();
    coord.dispatch_queued_runs_once(t_b).await.unwrap();
    let s_b = store
        .claim_next_shard(
            "w-sole-b",
            "mgr-rebal-test",
            2,
            t_b + ChronoDuration::seconds(SHARD_LEASE_TIMEOUT_SECS),
            t_b - ChronoDuration::seconds(SOFT_AFFINITY_RECLAIM_SECS),
            t_b,
        )
        .await
        .unwrap()
        .unwrap();
    let t_b_exp = t_b + ChronoDuration::seconds(SHARD_LEASE_TIMEOUT_SECS + 5);
    coord.reap_once(t_b_exp).await.unwrap();
    // Replacement worker joins 2s after expiry (before 5s grace deadline)
    let t_b_join = t_b_exp + ChronoDuration::seconds(2);
    store.upsert_worker(&make_worker_row("w-repl", 2, t_b_join)).await.unwrap();
    let reclaimed = store
        .claim_next_shard(
            "w-repl",
            "mgr-rebal-test",
            2,
            t_b_join + ChronoDuration::seconds(SHARD_LEASE_TIMEOUT_SECS),
            t_b_join - ChronoDuration::seconds(SOFT_AFFINITY_RECLAIM_SECS),
            t_b_join,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reclaimed.shard_id, s_b.shard_id);
    assert_eq!(reclaimed.shard_epoch, 2);
    assert!(reclaimed.requeue_deadline_at.is_none());
    let _ = id_b;
    cancel.cancel();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_adaptive_elastic_worker_join_mid_run() {
    let target_url = spawn_http_server(200, Duration::from_millis(15)).await;
    let (_tmp, store, profiles, prom) = open_test_store();
    let cancel = CancellationToken::new();
    let (grpc_url, coord) = start_manager(
        Arc::clone(&store),
        Arc::clone(&profiles),
        Arc::clone(&prom),
        cancel.clone(),
    )
    .await;

    let w1 = spawn_worker("w-el-1", &grpc_url, 20, cancel.clone());
    let w2 = spawn_worker("w-el-2", &grpc_url, 20, cancel.clone());
    wait_for_workers(&store, &["w-el-1", "w-el-2"]).await;

    let yaml = format!(
        r#"
test: rebalance.elastic_adaptive
config:
  mock_strategy: disabled
  virtual_users: 40
  duration: 9s
  adaptive:
    strategy: breakpoint
    initial_vus: 8
    step_vus: 4
    min_step_vus: 1
    evaluation_interval: 1s
    settle_window: 0s
    min_window_samples: 5
    backoff_factor: 0.7
    confirm_breaches: 2
    stop_on_breakpoint: false
    slo:
      max_p99_ms: 500
      max_error_rate: 0.05
      max_client_cpu: 0.95
  resilience:
    rebalance_on_worker_join: true
    rebalance_cooldown: 5s
scenario:
  - name: steady
    protocol: https
    endpoint: "{target_url}/steady"
    method: GET
"#
    );
    let exec_plan = Compiler::compile(&TestPlan::from_yaml_str(&yaml).unwrap()).unwrap();
    let run_id = exec_plan.run_id.clone();
    enqueue_distributed_run(&store, &exec_plan, &ResolvedVariables::default(), &yaml, Utc::now())
        .await
        .unwrap();
    coord.dispatch_queued_runs_once(Utc::now()).await.unwrap();

    // Wait until run is actively running on 2 shards
    let dl = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < dl {
        let sh = store.list_run_shards(&run_id).await.unwrap();
        if sh.len() == 2 && sh.iter().all(|s| matches!(s.status.as_str(), "Claimed" | "Running")) {
            break;
        }
        sleep(Duration::from_millis(50)).await;
    }

    // Join 2 new workers mid-run and trigger rebalance after cooldown
    let w3 = spawn_worker("w-el-3", &grpc_url, 20, cancel.clone());
    let w4 = spawn_worker("w-el-4", &grpc_url, 20, cancel.clone());
    wait_for_workers(&store, &["w-el-3", "w-el-4"]).await;

    let minted = coord
        .rebalance_active_runs_once(Utc::now() + ChronoDuration::seconds(6))
        .await
        .unwrap();
    assert_eq!(minted, 2, "expected 2 elastic shards minted for w-el-3 and w-el-4");

    let state = wait_for_terminal(&store, &run_id, Duration::from_secs(20)).await;
    assert_eq!(state, RunState::Completed);

    let shards = store.list_run_shards(&run_id).await.unwrap();
    assert_eq!(shards.len(), 4);
    assert_eq!(shards.iter().filter(|s| s.is_elastic).count(), 2);

    let summary: RunSummary =
        serde_json::from_str(&store.get_run_summary(&run_id).unwrap().unwrap()).unwrap();
    let reb = summary.rebalance.expect("rebalance summary populated");
    assert_eq!(reb.elastic_scale_events, 2);
    let adaptive = summary.adaptive_load.expect("adaptive_load populated");
    assert!(
        adaptive.timeline.iter().any(|p| p.reason == "worker_rebalance"),
        "expected worker_rebalance hold in timeline: {:?}",
        adaptive.timeline
    );
    assert!(
        prom.render(&RunLimiter::new(10, 500))
            .contains("atlasuri_shard_rebalances_total{kind=\"elastic_scale_out\"} 2")
    );

    cancel.cancel();
    for h in [w1, w2, w3, w4] {
        let _ = tokio::time::timeout(Duration::from_secs(3), h).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_circuit_breaker_503_storm_never_triggers_failover() {
    let target_url = spawn_http_server(503, Duration::from_millis(5)).await;
    let (_tmp, store, profiles, prom) = open_test_store();
    let cancel = CancellationToken::new();
    let (grpc_url, coord) = start_manager(
        Arc::clone(&store),
        Arc::clone(&profiles),
        Arc::clone(&prom),
        cancel.clone(),
    )
    .await;

    let w1 = spawn_worker("w-cb-1", &grpc_url, 5, cancel.clone());
    let w2 = spawn_worker("w-cb-2", &grpc_url, 5, cancel.clone());
    wait_for_workers(&store, &["w-cb-1", "w-cb-2"]).await;

    let yaml = format!(
        r#"
test: rebalance.cb_untouched
config:
  mock_strategy: disabled
  virtual_users: 4
  duration: 15s
  circuit_breaker:
    enabled: true
    window: 10s
    min_samples: 5
    failure_rate_threshold: 0.5
    consecutive_failures: 3
  resilience:
    failover_enabled: true
    max_shard_reassignments: 2
scenario:
  - name: down_503
    protocol: https
    endpoint: "{target_url}/down"
    method: GET
"#
    );
    let exec_plan = Compiler::compile(&TestPlan::from_yaml_str(&yaml).unwrap()).unwrap();
    let run_id = exec_plan.run_id.clone();
    enqueue_distributed_run(&store, &exec_plan, &ResolvedVariables::default(), &yaml, Utc::now())
        .await
        .unwrap();
    coord.dispatch_queued_runs_once(Utc::now()).await.unwrap();

    let state = wait_for_terminal(&store, &run_id, Duration::from_secs(15)).await;
    assert!(matches!(state, RunState::Failed(_)), "expected Failed from CB, got {state:?}");
    let reb = load_rebalance_summary(&store, &run_id).await;
    assert_eq!(reb.map_or(0, |r| r.failover_count), 0);

    cancel.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(3), w1).await;
    let _ = tokio::time::timeout(Duration::from_secs(3), w2).await;
}
