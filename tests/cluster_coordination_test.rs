use actix_web::{App, HttpResponse, HttpServer, web};
use atlasuri::admin::metrics::PrometheusMetrics;
use atlasuri::admin::server::RunLimiter;
use atlasuri::cluster::coordinator::ClusterCoordinator;
use atlasuri::cluster::placement::compute_effective_available_vus;
use atlasuri::cluster::{
    LEASE_DISPATCHER, LEASE_REAPER, LEASE_SCHEDULER, NODE_OFFLINE_AFTER_SECS,
    SHARD_LEASE_TIMEOUT_SECS, SOFT_AFFINITY_RECLAIM_SECS,
};
use atlasuri::dsl::dsl_parser::TestPlan;
use atlasuri::engine::compiler::Compiler;
use atlasuri::engine::config::StorageConfig;
use atlasuri::engine::state::RunState;
use atlasuri::engine::storage::{ControlPlaneStore, SqlStore, WorkerRecord};
use atlasuri::profiles::SledProfileStore;
use atlasuri::testcases::models::{
    CreateScheduleRequest, ScheduleKind, ScheduleTarget, TestCaseStatus,
};
use atlasuri::testcases::scheduler::TestScheduler;
use atlasuri::testcases::store::SledTestCaseStore;
use atlasuri::testcases::suite_runner::TestExecutionContext;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tempfile::tempdir;

fn reset_postgres_test_schema_if_safe(database_url: Option<&str>) {
    let Some(url_str) = database_url.map(str::trim).filter(|s| !s.is_empty()) else {
        return;
    };
    if !(url_str.starts_with("postgres://") || url_str.starts_with("postgresql://")) {
        return;
    }
    let parsed = url::Url::parse(url_str).expect("valid TEST_DATABASE_URL");
    let db_name = parsed.path().trim_start_matches('/').trim_end_matches('/');
    assert!(
        db_name.ends_with("_test"),
        "Refusing to reset schema for non-test database '{db_name}'; TEST_DATABASE_URL database name must end with '_test'"
    );
    let url_owned = url_str.to_string();
    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("tokio runtime for postgres test schema reset");
        rt.block_on(async move {
            let pool = sqlx::postgres::PgPoolOptions::new()
                .max_connections(2)
                .connect(&url_owned)
                .await
                .expect("connect to TEST_DATABASE_URL");
            sqlx::query("DROP SCHEMA public CASCADE")
                .execute(&pool)
                .await
                .expect("DROP SCHEMA public CASCADE");
            sqlx::query("CREATE SCHEMA public")
                .execute(&pool)
                .await
                .expect("CREATE SCHEMA public");
        });
    })
    .join()
    .expect("postgres test schema reset thread panicked");
}

fn make_sql_store() -> (Arc<SqlStore>, tempfile::TempDir) {
    let dir = tempdir().unwrap();
    let database_url = std::env::var("TEST_DATABASE_URL").ok();
    reset_postgres_test_schema_if_safe(database_url.as_deref());
    let cfg = StorageConfig {
        data_dir: dir.path().to_path_buf(),
        database_url,
        ..Default::default()
    };
    let store = Arc::new(SqlStore::new(&cfg).unwrap());
    (store, dir)
}

fn make_worker(
    id: &str,
    manager_id: &str,
    max_vus: u32,
    active_vus: u32,
    cpu_pct: f64,
    mem_pct: f64,
    heartbeat_at: DateTime<Utc>,
) -> WorkerRecord {
    let available_vus = max_vus.saturating_sub(active_vus);
    let accepting_work = cpu_pct < 85.0 && mem_pct < 85.0 && available_vus > 0;
    let effective_available_vus =
        compute_effective_available_vus(available_vus, cpu_pct, mem_pct, accepting_work);
    WorkerRecord {
        worker_id: id.to_string(),
        manager_id: manager_id.to_string(),
        hostname: format!("{id}.local"),
        kind: "remote".to_string(),
        version: env!("CARGO_PKG_VERSION").to_string(),
        status: "Online".to_string(),
        max_vus,
        active_vus,
        available_vus,
        effective_available_vus,
        active_shards: 0,
        cpu_pct,
        mem_used_mb: mem_pct * 16.0,
        mem_total_mb: 1600.0,
        mem_pct,
        accepting_work,
        tags_json: "{}".to_string(),
        started_at: heartbeat_at,
        last_heartbeat_at: heartbeat_at,
    }
}

fn make_compiled_plan_json(name: &str, vus: u32) -> (String, String) {
    let yaml = format!(
        r#"
test: {name}
config:
  mock_strategy: required
  virtual_users: {vus}
scenario:
  - name: health
    protocol: https
    path: /ok
    mock:
      response:
        status: 200
"#
    );
    let plan = TestPlan::from_yaml_str(&yaml).unwrap();
    let compiled = Compiler::compile(&plan).unwrap();
    let run_id = compiled.run_id.clone();
    let json = serde_json::to_string(&compiled).unwrap();
    (run_id, json)
}

#[tokio::test]
async fn test_multi_manager_leader_election_failover_and_scheduler_dedup() {
    let (store, _dir) = make_sql_store();

    let wire_hits = Arc::new(AtomicUsize::new(0));
    let hits_srv = Arc::clone(&wire_hits);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = HttpServer::new(move || {
        let hits = Arc::clone(&hits_srv);
        App::new().route(
            "/tick",
            web::get().to(move || {
                let hits = Arc::clone(&hits);
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    HttpResponse::Ok().body("ok")
                }
            }),
        )
    })
    .listen(listener)
    .unwrap()
    .run();
    let server_handle = server.handle();
    tokio::spawn(server);

    let profiles = Arc::new(SledProfileStore::new(Arc::clone(&store)).unwrap());
    let testcases = Arc::new(SledTestCaseStore::new(Arc::clone(&store)));
    let yaml = format!(
        r#"
test: cluster.scheduled.failover
config:
  mock_strategy: disabled
  virtual_users: 1
scenario:
  - name: hit_wire
    protocol: https
    endpoint: http://127.0.0.1:{port}/tick
"#
    );
    let tc = testcases
        .create_test_case(
            atlasuri::testcases::models::CreateTestCaseRequest {
                name: Some("cluster failover tc".to_string()),
                description: None,
                tags: vec![],
                story_ref: None,
                status: Some(TestCaseStatus::Active),
                env: None,
                owner: None,
                change_note: None,
                yaml_content: yaml,
            },
            None,
        )
        .unwrap();

    let t0 = Utc::now();
    let sched = testcases
        .create_schedule(CreateScheduleRequest {
            name: "failover once".to_string(),
            target: ScheduleTarget::TestCase {
                test_case_id: tc.id.clone(),
            },
            kind: ScheduleKind::Once {
                run_at: t0 + ChronoDuration::seconds(30),
            },
            timezone: None,
            env_override: None,
            enabled: Some(true),
        })
        .unwrap();
    let t_tick = sched.next_run_at.unwrap();

    let coord_a = ClusterCoordinator::new(
        Arc::clone(&store),
        "manager-a".to_string(),
        "host-a".to_string(),
        "http://127.0.0.1:8080".to_string(),
        "http://127.0.0.1:50051".to_string(),
        true,
    );
    let coord_b = ClusterCoordinator::new(
        Arc::clone(&store),
        "manager-b".to_string(),
        "host-b".to_string(),
        "http://127.0.0.1:8082".to_string(),
        "http://127.0.0.1:50052".to_string(),
        true,
    );

    // At t_tick, manager-a acquires all singleton leases and manager-b yields cleanly.
    assert!(coord_a.reap_once(t_tick).await.unwrap().acquired_lease);
    assert!(!coord_b.reap_once(t_tick).await.unwrap().acquired_lease);
    assert!(
        coord_a
            .dispatch_queued_runs_once(t_tick)
            .await
            .unwrap()
            .acquired_lease
    );
    assert!(
        !coord_b
            .dispatch_queued_runs_once(t_tick)
            .await
            .unwrap()
            .acquired_lease
    );

    let ctx = TestExecutionContext {
        store: Arc::clone(&store),
        profiles,
        testcases: Arc::clone(&testcases),
        limiter: Arc::new(RunLimiter::new(10, 100)),
        prometheus: Some(Arc::new(PrometheusMetrics::new())),
        run_runtime: None,
    };
    let scheduler = TestScheduler::new(ctx).with_retry_backoff_ms(vec![5, 5]);
    let rec_a = AtomicBool::new(true);
    let rec_b = AtomicBool::new(true);

    assert!(
        scheduler
            .tick_with_leader_lease("manager-a", &coord_a.is_scheduler_leader, &rec_a, t_tick)
            .await
    );
    assert!(
        !scheduler
            .tick_with_leader_lease("manager-b", &coord_b.is_scheduler_leader, &rec_b, t_tick)
            .await
    );
    assert!(coord_a.is_scheduler_leader.load(Ordering::SeqCst));
    assert!(!coord_b.is_scheduler_leader.load(Ordering::SeqCst));

    // Wait briefly for the Once schedule launched by manager-a to finish on the wire.
    for _ in 0..40 {
        if wire_hits.load(Ordering::SeqCst) == 1 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    assert_eq!(wire_hits.load(Ordering::SeqCst), 1);

    // Simulate manager-a stopping: after lease TTL expires (+16s), manager-b takes over cleanly
    // across scheduler, reaper, and dispatcher without double-firing the already executed schedule.
    let t_failover = t_tick + ChronoDuration::seconds(16);
    assert!(coord_b.reap_once(t_failover).await.unwrap().acquired_lease);
    assert!(
        coord_b
            .dispatch_queued_runs_once(t_failover)
            .await
            .unwrap()
            .acquired_lease
    );
    assert!(
        scheduler
            .tick_with_leader_lease(
                "manager-b",
                &coord_b.is_scheduler_leader,
                &rec_b,
                t_failover
            )
            .await
    );
    assert!(
        store
            .try_acquire_lease(LEASE_SCHEDULER, "manager-b", 15, t_failover)
            .await
            .unwrap()
    );
    assert!(
        !store
            .try_acquire_lease(LEASE_REAPER, "manager-a", 15, t_failover)
            .await
            .unwrap()
    );
    assert!(
        !store
            .try_acquire_lease(LEASE_DISPATCHER, "manager-a", 15, t_failover)
            .await
            .unwrap()
    );

    tokio::time::sleep(std::time::Duration::from_millis(80)).await;
    assert_eq!(
        wire_hits.load(Ordering::SeqCst),
        1,
        "schedule must not double-fire after leader failover"
    );

    server_handle.stop(true).await;
}

#[tokio::test]
async fn test_resource_aware_fifo_dispatch_and_soft_affinity_shard_claim() {
    let (store, _dir) = make_sql_store();
    let t0 = Utc::now();

    // w-big: eff 100, w-med: floor(50 * 25/35) = 35, w-hot: 90% CPU -> 0 (skipped)
    store
        .upsert_worker(&make_worker("w-big", "mgr-1", 100, 0, 20.0, 20.0, t0))
        .await
        .unwrap();
    store
        .upsert_worker(&make_worker("w-med", "mgr-1", 50, 0, 60.0, 20.0, t0))
        .await
        .unwrap();
    store
        .upsert_worker(&make_worker("w-hot", "mgr-1", 100, 0, 90.0, 20.0, t0))
        .await
        .unwrap();

    let (run1_id, run1_json) = make_compiled_plan_json("cluster.fifo.run1", 60);
    let (run2_id, run2_json) = make_compiled_plan_json("cluster.fifo.run2", 200);
    store.store_run_async(&run1_id, &run1_json).await.unwrap();
    store.store_run_async(&run2_id, &run2_json).await.unwrap();
    store.enqueue_run_with_state(&run1_id, t0).await.unwrap();
    store
        .enqueue_run_with_state(&run2_id, t0 + ChronoDuration::milliseconds(10))
        .await
        .unwrap();

    let coord = ClusterCoordinator::new(
        Arc::clone(&store),
        "mgr-1".to_string(),
        "host-1".to_string(),
        "http://127.0.0.1:8080".to_string(),
        "http://127.0.0.1:50051".to_string(),
        false,
    );

    let dispatch = coord.dispatch_queued_runs_once(t0).await.unwrap();
    assert!(dispatch.acquired_lease);
    assert_eq!(dispatch.runs_dispatched, 1);
    assert_eq!(dispatch.shards_created, 2);
    assert_eq!(dispatch.remaining_queued_runs, 1);
    assert_eq!(dispatch.remaining_queued_vus, 200);

    // Run 1 transitioned to Pending with 2 proportional shards; Run 2 remains Queued in FIFO.
    let run1_state: RunState =
        serde_json::from_str(&store.get_run_state_async(&run1_id).await.unwrap().unwrap()).unwrap();
    assert_eq!(run1_state, RunState::Pending);
    let run2_state: RunState =
        serde_json::from_str(&store.get_run_state_async(&run2_id).await.unwrap().unwrap()).unwrap();
    assert_eq!(run2_state, RunState::Queued);

    let shards = store.list_run_shards(&run1_id).await.unwrap();
    assert_eq!(shards.len(), 2);
    assert!(
        shards
            .iter()
            .all(|s| s.target_worker_id.as_deref() != Some("w-hot")),
        "overloaded worker >=85% must not receive shards: {shards:?}"
    );
    let big_shard = shards
        .iter()
        .find(|s| s.target_worker_id.as_deref() == Some("w-big"))
        .expect("expected w-big shard");
    let med_shard = shards
        .iter()
        .find(|s| s.target_worker_id.as_deref() == Some("w-med"))
        .expect("expected w-med shard");
    assert_eq!(
        (big_shard.vu_end - big_shard.vu_start) + (med_shard.vu_end - med_shard.vu_start),
        60
    );

    // w-med claims its own targeted shard first, then tries immediately before soft affinity (10s) expires -> None
    let lease_exp = t0 + ChronoDuration::seconds(SHARD_LEASE_TIMEOUT_SECS);
    let cutoff_early = t0 - ChronoDuration::seconds(SOFT_AFFINITY_RECLAIM_SECS);
    let claimed_med = store
        .claim_next_shard("w-med", "mgr-1", 100, lease_exp, cutoff_early, t0)
        .await
        .unwrap()
        .expect("w-med should claim its own shard");
    assert_eq!(claimed_med.shard_id, med_shard.shard_id);
    assert_eq!(claimed_med.status, "Claimed");

    // Claiming transitions parent run from Pending -> Running
    let run1_running: RunState =
        serde_json::from_str(&store.get_run_state_async(&run1_id).await.unwrap().unwrap()).unwrap();
    assert_eq!(run1_running, RunState::Running);

    let t_before_reclaim = t0 + ChronoDuration::seconds(5);
    assert!(
        store
            .claim_next_shard(
                "w-med",
                "mgr-1",
                100,
                t_before_reclaim + ChronoDuration::seconds(SHARD_LEASE_TIMEOUT_SECS),
                t_before_reclaim - ChronoDuration::seconds(SOFT_AFFINITY_RECLAIM_SECS),
                t_before_reclaim,
            )
            .await
            .unwrap()
            .is_none(),
        "w-big soft affinity must protect shard before 10s elapse"
    );

    // After 10s soft-affinity window expires, w-med can steal w-big's unclaimed shard.
    let t_after_reclaim = t0 + ChronoDuration::seconds(11);
    let reclaimed = store
        .claim_next_shard(
            "w-med",
            "mgr-1",
            100,
            t_after_reclaim + ChronoDuration::seconds(SHARD_LEASE_TIMEOUT_SECS),
            t_after_reclaim - ChronoDuration::seconds(SOFT_AFFINITY_RECLAIM_SECS),
            t_after_reclaim,
        )
        .await
        .unwrap()
        .expect("w-med should reclaim unclaimed shard after 10s");
    assert_eq!(reclaimed.shard_id, big_shard.shard_id);
    assert_eq!(reclaimed.worker_id.as_deref(), Some("w-med"));
}

#[tokio::test]
async fn test_stale_worker_reaper_fails_lost_shard_and_parent_run() {
    let (store, _dir) = make_sql_store();
    let t0 = Utc::now();

    store
        .upsert_worker(&make_worker("w-crash", "mgr-1", 50, 0, 15.0, 20.0, t0))
        .await
        .unwrap();

    let (run_id, run_json) = make_compiled_plan_json("cluster.reaper.lost_shard", 10);
    store.store_run_async(&run_id, &run_json).await.unwrap();
    store.enqueue_run_with_state(&run_id, t0).await.unwrap();

    let coord = ClusterCoordinator::new(
        Arc::clone(&store),
        "mgr-1".to_string(),
        "host-1".to_string(),
        "http://127.0.0.1:8080".to_string(),
        "http://127.0.0.1:50051".to_string(),
        false,
    );
    let disp = coord.dispatch_queued_runs_once(t0).await.unwrap();
    assert_eq!(disp.runs_dispatched, 1);

    let claimed = store
        .claim_next_shard(
            "w-crash",
            "mgr-1",
            50,
            t0 + ChronoDuration::seconds(SHARD_LEASE_TIMEOUT_SECS),
            t0 - ChronoDuration::seconds(SOFT_AFFINITY_RECLAIM_SECS),
            t0,
        )
        .await
        .unwrap()
        .expect("w-crash claims shard");

    // Advance past both worker offline (30s) and shard lease timeout (30s)
    let t_expired = t0 + ChronoDuration::seconds(NODE_OFFLINE_AFTER_SECS + 1);
    let report = coord.reap_once(t_expired).await.unwrap();
    assert!(report.acquired_lease);
    assert_eq!(report.workers_marked_offline, 1);
    assert_eq!(report.shards_reaped, 1);
    assert_eq!(report.runs_failed, 1);

    let workers = store.list_workers().await.unwrap();
    let crashed = workers.iter().find(|w| w.worker_id == "w-crash").unwrap();
    assert_eq!(crashed.status, "Offline");
    assert!(!crashed.accepting_work);
    assert_eq!(crashed.effective_available_vus, 0);

    let shards = store.list_run_shards(&run_id).await.unwrap();
    assert_eq!(shards[0].shard_id, claimed.shard_id);
    assert_eq!(shards[0].status, "Failed");
    assert!(
        shards[0]
            .error_message
            .as_deref()
            .unwrap_or("")
            .contains("lease expired")
    );

    let run_state: RunState =
        serde_json::from_str(&store.get_run_state_async(&run_id).await.unwrap().unwrap()).unwrap();
    match run_state {
        RunState::Failed(msg) => {
            assert!(msg.contains(&claimed.shard_id), "unexpected reason: {msg}");
            assert!(msg.contains("w-crash"), "unexpected reason: {msg}");
        }
        other => panic!("expected RunState::Failed, got {other:?}"),
    }
}

#[tokio::test]
async fn test_lease_renewal_propagates_cancellation_signal() {
    let (store, _dir) = make_sql_store();
    let t0 = Utc::now();

    store
        .upsert_worker(&make_worker("w-1", "mgr-1", 50, 0, 10.0, 10.0, t0))
        .await
        .unwrap();
    let (run_id, run_json) = make_compiled_plan_json("cluster.cancel.signal", 5);
    store.store_run_async(&run_id, &run_json).await.unwrap();
    store.enqueue_run_with_state(&run_id, t0).await.unwrap();

    let coord = ClusterCoordinator::new(
        Arc::clone(&store),
        "mgr-1".to_string(),
        "host-1".to_string(),
        "http://127.0.0.1:8080".to_string(),
        "http://127.0.0.1:50051".to_string(),
        false,
    );
    coord.dispatch_queued_runs_once(t0).await.unwrap();

    let claimed = store
        .claim_next_shard(
            "w-1",
            "mgr-1",
            50,
            t0 + ChronoDuration::seconds(SHARD_LEASE_TIMEOUT_SECS),
            t0 - ChronoDuration::seconds(SOFT_AFFINITY_RECLAIM_SECS),
            t0,
        )
        .await
        .unwrap()
        .unwrap();

    // Active run renews cleanly with should_cancel = false
    let res1 = store
        .renew_shard_leases(
            "w-1",
            std::slice::from_ref(&claimed.shard_id),
            t0 + ChronoDuration::seconds(35),
            t0 + ChronoDuration::seconds(5),
        )
        .await
        .unwrap();
    assert_eq!(res1, vec![(claimed.shard_id.clone(), false)]);

    // Cancel parent run -> next lease renewal signals should_cancel = true immediately
    store
        .set_run_state_async(
            &run_id,
            &serde_json::to_string(&RunState::Cancelled).unwrap(),
        )
        .await
        .unwrap();
    let res2 = store
        .renew_shard_leases(
            "w-1",
            std::slice::from_ref(&claimed.shard_id),
            t0 + ChronoDuration::seconds(40),
            t0 + ChronoDuration::seconds(10),
        )
        .await
        .unwrap();
    assert_eq!(res2, vec![(claimed.shard_id.clone(), true)]);

    // Clean completion succeeds even on cancel acknowledgment
    let done = store
        .complete_shard(
            &claimed.shard_id,
            "w-1",
            "Cancelled",
            Some("Cancelled by operator"),
            t0 + ChronoDuration::seconds(11),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(done.status, "Cancelled");
    assert!(done.lease_expires_at.is_none());
}
