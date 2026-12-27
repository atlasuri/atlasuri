use actix_web::{App, HttpRequest, HttpResponse, HttpServer, web};
use anyhow::Result;
use async_trait::async_trait;
use atlasuri::admin::metrics::PrometheusMetrics;
use atlasuri::admin::server::RunLimiter;
use atlasuri::cluster::autoscaler::{
    AutoscalerConfig, ScaleDemand, ScaleWebhookClient, ScaleWebhookPayload,
    WebhookDispatchOutcome, compute_cluster_demand, compute_desired_workers,
    compute_hmac_sha256_hex, verify_hmac_sha256_signature,
};
use atlasuri::cluster::coordinator::ClusterCoordinator;
use atlasuri::cluster::placement::{PlacementDecision, plan_run_shards_for_pool, worker_matches_pool};
use atlasuri::cluster::provisioner::{
    ProvisionerBackend, ProvisionerConfig, ProvisionerController, configure_provisioner_app,
};
use atlasuri::dsl::dsl_parser::TestPlan;
use atlasuri::dsl::schema_check::find_unknown_test_plan_keys;
use atlasuri::engine::compiler::Compiler;
use atlasuri::engine::config::StorageConfig;
use atlasuri::engine::state::RunPriority;
use atlasuri::engine::storage::{ControlPlaneStore, SqlStore, WorkerRecord};
use chrono::{DateTime, Utc};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::Mutex;
use uuid::Uuid;

fn mk_worker(
    id: &str,
    max_vus: u32,
    active_vus: u32,
    active_shards: u32,
    tags_json: &str,
    now: DateTime<Utc>,
) -> WorkerRecord {
    let available = max_vus.saturating_sub(active_vus);
    WorkerRecord {
        worker_id: id.to_string(),
        manager_id: "mgr-1".to_string(),
        hostname: format!("{id}.local"),
        kind: "remote".to_string(),
        version: "0.1.1".to_string(),
        status: "Online".to_string(),
        max_vus,
        active_vus,
        available_vus: available,
        effective_available_vus: available,
        active_shards,
        cpu_pct: 20.0,
        mem_used_mb: 128.0,
        mem_total_mb: 2048.0,
        mem_pct: 6.25,
        accepting_work: available > 0,
        tags_json: tags_json.to_string(),
        started_at: now,
        last_heartbeat_at: now,
    }
}

fn base_autoscaler_cfg(url: Option<String>, secret: Option<String>) -> AutoscalerConfig {
    AutoscalerConfig {
        unit_worker_vus: 40,
        min_workers: 1,
        max_workers: 10,
        webhook_url: url,
        webhook_secret: secret,
        scale_up_cooldown: Duration::from_secs(0),
        scale_down_cooldown: Duration::from_secs(0),
        webhook_timeout: Duration::from_secs(5),
        pool: "all".to_string(),
        manager_grpc_url: "http://127.0.0.1:50051".to_string(),
    }
}

struct MockBackend {
    spawned: Mutex<Vec<String>>,
    stopped: Mutex<Vec<String>>,
    fail_next_spawn: Mutex<bool>,
}

impl MockBackend {
    fn new() -> Self {
        Self {
            spawned: Mutex::new(Vec::new()),
            stopped: Mutex::new(Vec::new()),
            fail_next_spawn: Mutex::new(false),
        }
    }
}

#[async_trait]
impl ProvisionerBackend for MockBackend {
    async fn spawn_worker(&self, worker_id: &str, _cfg: &ProvisionerConfig) -> Result<()> {
        let mut fail = self.fail_next_spawn.lock().await;
        if *fail {
            *fail = false;
            anyhow::bail!("simulated spawn failure");
        }
        self.spawned.lock().await.push(worker_id.to_string());
        Ok(())
    }

    async fn stop_worker(&self, worker_id: &str) -> Result<()> {
        self.stopped.lock().await.push(worker_id.to_string());
        Ok(())
    }
}

// =============================================================================
// 1. DSL Schema & Compiler Tests (worker_pool, priority, negative cases)
// =============================================================================

#[test]
fn dsl_resilience_worker_pool_and_priority_defaults_and_validation() {
    // Single-iteration functional run defaults to High priority when resilience is specified.
    let func_yaml = r#"
test: functional_defaults
config:
  virtual_users: 2
  iterations: 1
  resilience:
    worker_pool: functional
scenario:
  - name: ping
    protocol: http
    method: GET
    endpoint: http://127.0.0.1:1/health
"#;
    let diags = find_unknown_test_plan_keys(func_yaml).unwrap();
    assert!(diags.is_empty(), "unexpected schema diagnostics: {diags:?}");
    let plan = Compiler::compile(&serde_yaml::from_str::<TestPlan>(func_yaml).unwrap()).unwrap();
    let res = plan.config.resilience.unwrap();
    assert_eq!(res.worker_pool.as_deref(), Some("functional"));
    assert_eq!(res.priority, RunPriority::High);

    // Load (duration) run defaults to Normal priority, and worker_pool: auto normalizes to None.
    let load_yaml = r#"
test: load_defaults
config:
  virtual_users: 50
  duration: 30s
  resilience:
    worker_pool: auto
scenario:
  - name: ping
    protocol: http
    method: GET
    url: http://127.0.0.1:1/health
"#;
    let plan = Compiler::compile(&serde_yaml::from_str::<TestPlan>(load_yaml).unwrap()).unwrap();
    let res = plan.config.resilience.unwrap();
    assert_eq!(res.worker_pool, None);
    assert_eq!(res.priority, RunPriority::Normal);

    // Explicit low priority compiles cleanly.
    let low_yaml = r#"
test: low_priority
config:
  virtual_users: 1
  resilience:
    priority: low
    worker_pool: batch-eu
scenario:
  - name: ping
    protocol: http
    method: GET
    url: http://127.0.0.1:1/health
"#;
    let plan = Compiler::compile(&serde_yaml::from_str::<TestPlan>(low_yaml).unwrap()).unwrap();
    let res = plan.config.resilience.unwrap();
    assert_eq!(res.priority, RunPriority::Low);
    assert_eq!(res.worker_pool.as_deref(), Some("batch-eu"));

    // Negative cases: empty pool, pool with whitespace, pool with '=', invalid priority.
    for bad_resilience in [
        "worker_pool: \"   \"",
        "worker_pool: \"bad pool\"",
        "worker_pool: \"pool=load\"",
        "priority: urgent",
    ] {
        let yaml = format!(
            r#"
test: bad_case
config:
  resilience:
    {bad_resilience}
scenario:
  - name: ping
    protocol: http
    method: GET
    url: http://127.0.0.1:1/health
"#
        );
        let parsed = serde_yaml::from_str::<TestPlan>(&yaml).unwrap();
        assert!(
            Compiler::compile(&parsed).is_err(),
            "expected compile error for {bad_resilience}"
        );
    }
}

// =============================================================================
// 2. Demand Math & Edge Cases (idle, queued burst, adaptive headroom, clamping)
// =============================================================================

#[test]
fn demand_math_covers_idle_burst_adaptive_limiter_cap_and_zero_workers() {
    let now = Utc::now();
    let cfg = base_autoscaler_cfg(None, None);

    // Idle cluster -> min_workers (1), demand ratio 0.0.
    let w1 = mk_worker("w1", 40, 0, 0, r#"{"pool":"functional"}"#, now);
    let empty_pools = BTreeMap::new();
    let idle = compute_cluster_demand(&[w1.clone()], 0, 0, &empty_pools, 0, &cfg, None, now);
    assert_eq!(idle.current_workers, 1);
    assert_eq!(idle.desired_workers, 1);
    assert_eq!(idle.vu_demand_ratio, 0.0);
    assert_eq!(idle.idle_worker_ids, vec!["w1".to_string()]);
    assert_eq!(idle.desired_workers_by_pool.get("functional"), Some(&0));

    // Queued burst + active + adaptive headroom across pools.
    let w2 = mk_worker("w2", 40, 40, 1, r#"{"pool":"load"}"#, now);
    let mut queued_by_pool = BTreeMap::new();
    queued_by_pool.insert("functional".to_string(), 45);
    queued_by_pool.insert("load".to_string(), 60);
    let burst = compute_cluster_demand(
        &[w1, w2],
        4,
        105,
        &queued_by_pool,
        40,
        &cfg,
        None,
        now,
    );
    // active=40 + queued=105 + adaptive_headroom=40 = 185 VUs -> ceil(185/40) = 5 workers.
    assert_eq!(burst.desired_workers, 5);
    assert_eq!(burst.desired_workers_by_pool.get("functional"), Some(&2)); // ceil(45/40)=2
    assert_eq!(burst.desired_workers_by_pool.get("load"), Some(&4)); // ceil((40+60+40)/40)=4
    assert_eq!(burst.idle_worker_ids, vec!["w1".to_string()]);
    assert!((burst.vu_demand_ratio - (185.0 / 80.0)).abs() < 1e-6);

    // RunLimiter cap clamping: limiter_max_vus = 120 -> max 3 workers even if demand is 500 VUs.
    assert_eq!(compute_desired_workers(500, 40, 1, 10, Some(120)), 3);

    // min_workers == max_workers pinned cluster.
    assert_eq!(compute_desired_workers(0, 40, 3, 3, None), 3);
    assert_eq!(compute_desired_workers(999, 40, 3, 3, None), 3);

    // Zero online workers with queued demand does not divide by zero.
    let zero_w = compute_cluster_demand(&[], 2, 80, &empty_pools, 0, &cfg, None, now);
    assert_eq!(zero_w.current_workers, 0);
    assert_eq!(zero_w.desired_workers, 2);
    assert!(zero_w.vu_demand_ratio.is_finite());

    // Offline workers are ignored in capacity and idle hints.
    let mut offline = mk_worker("w-dead", 40, 0, 0, "{}", now);
    offline.status = "Offline".to_string();
    let offline_rep = compute_cluster_demand(&[offline], 0, 0, &empty_pools, 0, &cfg, None, now);
    assert_eq!(offline_rep.current_workers, 0);
    assert!(offline_rep.idle_worker_ids.is_empty());

    // Prometheus gauge rendering check.
    let prom = PrometheusMetrics::new();
    prom.update_autoscaler_demand(40, 2.3125, &burst.desired_workers_by_pool);
    prom.record_scale_webhook_outcome("ok");
    prom.record_scale_webhook_outcome("throttled");
    let rendered = prom.render(&RunLimiter::new(10, 500));
    assert!(rendered.contains("atlasuri_cluster_adaptive_headroom_vus 40"));
    assert!(rendered.contains("atlasuri_cluster_desired_workers{pool=\"all\"} 5"));
    assert!(rendered.contains("atlasuri_cluster_desired_workers{pool=\"functional\"} 2"));
    assert!(rendered.contains("atlasuri_cluster_desired_workers{pool=\"load\"} 4"));
    assert!(rendered.contains("atlasuri_cluster_vu_demand_ratio 2.3125"));
    assert!(rendered.contains("atlasuri_scale_webhook_requests_total{outcome=\"ok\"} 1"));
    assert!(rendered.contains("atlasuri_scale_webhook_requests_total{outcome=\"throttled\"} 1"));
}

// =============================================================================
// 3. HMAC-SHA256 Signing, Webhook Security & Cooldown Behavior
// =============================================================================

#[test]
fn hmac_sha256_matches_rfc_4231_vector_and_rejects_tampering() {
    // RFC 4231 Test Case 2 ("Jefe" / "what do ya want for nothing?")
    let hex = compute_hmac_sha256_hex(b"Jefe", b"what do ya want for nothing?");
    assert_eq!(
        hex,
        "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
    );
    let header = format!("sha256={hex}");
    assert!(verify_hmac_sha256_signature(
        b"Jefe",
        b"what do ya want for nothing?",
        &header
    ));
    assert!(!verify_hmac_sha256_signature(
        b"Jefe",
        b"what do ya want for nothing!",
        &header
    ));
    assert!(!verify_hmac_sha256_signature(b"wrong", b"what do ya want for nothing?", &header));
    assert!(!verify_hmac_sha256_signature(b"Jefe", b"msg", "md5=deadbeef"));
    assert!(!verify_hmac_sha256_signature(b"Jefe", b"msg", "sha256=not-hex"));
    assert!(!verify_hmac_sha256_signature(b"Jefe", b"msg", "sha256=abcd"));
}

#[actix_web::test]
async fn webhook_client_handles_signed_ok_cooldown_500_and_unreachable() {
    let seen = Arc::new(AtomicUsize::new(0));
    let seen_srv = Arc::clone(&seen);
    let secret = "super-secret-hmac".to_string();
    let secret_srv = secret.clone();

    let server = HttpServer::new(move || {
        let s_cnt = Arc::clone(&seen_srv);
        let s_key = secret_srv.clone();
        App::new()
            .route(
                "/ok",
                web::post().to(move |req: HttpRequest, body: web::Bytes| {
                    let c = Arc::clone(&s_cnt);
                    let k = s_key.clone();
                    async move {
                        let sig = req
                            .headers()
                            .get("X-Atlasuri-Signature")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("");
                        if !verify_hmac_sha256_signature(k.as_bytes(), &body, sig) {
                            return HttpResponse::Unauthorized().finish();
                        }
                        assert!(req.headers().contains_key("X-Atlasuri-Event-Id"));
                        assert!(req.headers().contains_key("X-Atlasuri-Timestamp"));
                        c.fetch_add(1, Ordering::SeqCst);
                        HttpResponse::Ok().finish()
                    }
                }),
            )
            .route(
                "/fail",
                web::post().to(|| async { HttpResponse::InternalServerError().finish() }),
            )
    })
    .bind(("127.0.0.1", 0))
    .unwrap();
    let addr = server.addrs()[0];
    let srv = server.run();
    let srv_handle = srv.handle();
    let srv_task = tokio::spawn(srv);

    let now = Utc::now();
    let mut cfg = base_autoscaler_cfg(Some(format!("http://{addr}/ok")), Some(secret));
    cfg.scale_up_cooldown = Duration::from_secs(60);
    let client = ScaleWebhookClient::new(cfg).unwrap();

    let rep_up = compute_cluster_demand(
        &[mk_worker("w1", 40, 40, 1, "{}", now)],
        2,
        80,
        &BTreeMap::new(),
        0,
        &client.config,
        None,
        now,
    );
    assert_eq!(rep_up.desired_workers, 3);
    assert_eq!(
        client.maybe_send("mgr-1", &rep_up, now).await,
        WebhookDispatchOutcome::SentOk
    );
    // Second scale-up inside cooldown must be throttled without hitting the wire.
    assert_eq!(
        client.maybe_send("mgr-1", &rep_up, now).await,
        WebhookDispatchOutcome::Throttled
    );
    assert_eq!(seen.load(Ordering::SeqCst), 1);

    // Non-2xx returns Error cleanly without panicking.
    let fail_client = ScaleWebhookClient::new(base_autoscaler_cfg(
        Some(format!("http://{addr}/fail")),
        None,
    ))
    .unwrap();
    assert_eq!(
        fail_client.maybe_send("mgr-1", &rep_up, now).await,
        WebhookDispatchOutcome::Error
    );

    // Unreachable URL returns Error cleanly.
    let mut dead_cfg = base_autoscaler_cfg(Some("http://127.0.0.1:1/scale".to_string()), None);
    dead_cfg.webhook_timeout = Duration::from_millis(500);
    let dead_client = ScaleWebhookClient::new(dead_cfg).unwrap();
    assert_eq!(
        dead_client.maybe_send("mgr-1", &rep_up, now).await,
        WebhookDispatchOutcome::Error
    );

    // No webhook URL -> SkippedNoUrl.
    let noop_client = ScaleWebhookClient::new(base_autoscaler_cfg(None, None)).unwrap();
    assert_eq!(
        noop_client.maybe_send("mgr-1", &rep_up, now).await,
        WebhookDispatchOutcome::SkippedNoUrl
    );

    srv_handle.stop(true).await;
    let _ = srv_task.await;
}

// =============================================================================
// 4. Provisioner Controller & HTTP Endpoint Edge Cases
// =============================================================================

fn mk_payload(event_id: &str, desired: u32, idle: Vec<&str>) -> ScaleWebhookPayload {
    ScaleWebhookPayload {
        event_id: event_id.to_string(),
        timestamp: Utc::now(),
        manager_id: "mgr-test".to_string(),
        manager_grpc_url: "http://127.0.0.1:50051".to_string(),
        pool: "all".to_string(),
        current_workers: 1,
        desired_workers: desired,
        min_workers: 1,
        max_workers: 3,
        worker_max_vus: 40,
        demand: ScaleDemand {
            active_vus: 40,
            queued_vus: 80,
            adaptive_headroom_vus: 0,
            queued_runs: 2,
        },
        idle_worker_ids: idle.into_iter().map(String::from).collect(),
    }
}

#[actix_web::test]
async fn provisioner_http_enforces_hmac_dedup_clamping_idle_first_and_eviction() {
    let backend = Arc::new(MockBackend::new());
    let cfg = ProvisionerConfig {
        listen: "127.0.0.1:0".to_string(),
        manager_url: "http://127.0.0.1:50051".to_string(),
        worker_max_vus: 40,
        min_workers: 1,
        max_workers: 3,
        webhook_secret: Some("prov-secret".to_string()),
        worker_token: None,
        pool: Some("load".to_string()),
        allow_active_eviction: false,
    };
    let controller = ProvisionerController::new(cfg, backend.clone());
    controller.bootstrap_min_workers().await.unwrap();
    assert_eq!(controller.status().await.managed_workers.len(), 1);

    let ctrl_srv = controller.clone();
    let server = HttpServer::new(move || {
        let c = ctrl_srv.clone();
        App::new().configure(move |sc| configure_provisioner_app(sc, c.clone()))
    })
    .bind(("127.0.0.1", 0))
    .unwrap();
    let addr = server.addrs()[0];
    let srv = server.run();
    let srv_handle = srv.handle();
    let srv_task = tokio::spawn(srv);
    let client = reqwest::Client::new();

    // /health works unsigned.
    assert!(
        client
            .get(format!("http://{addr}/health"))
            .send()
            .await
            .unwrap()
            .status()
            .is_success()
    );

    // Unsigned /scale -> 401.
    let body = serde_json::to_vec(&mk_payload("ev-1", 10, vec![])).unwrap();
    assert_eq!(
        client
            .post(format!("http://{addr}/scale"))
            .body(body.clone())
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::UNAUTHORIZED
    );

    // Signed invalid JSON -> 400.
    let bad_json = b"{not-json".to_vec();
    let bad_sig = format!(
        "sha256={}",
        compute_hmac_sha256_hex(b"prov-secret", &bad_json)
    );
    assert_eq!(
        client
            .post(format!("http://{addr}/scale"))
            .header("X-Atlasuri-Signature", bad_sig)
            .body(bad_json)
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::BAD_REQUEST
    );

    // Signed valid scale-up requesting 10 -> clamped to max_workers=3 (+2 spawned).
    let sig1 = format!("sha256={}", compute_hmac_sha256_hex(b"prov-secret", &body));
    let resp1 = client
        .post(format!("http://{addr}/scale"))
        .header("X-Atlasuri-Signature", sig1.clone())
        .body(body.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(resp1.status(), reqwest::StatusCode::OK);
    let j1: serde_json::Value = resp1.json().await.unwrap();
    assert_eq!(j1["clamped_desired"], 3);
    assert_eq!(j1["current_workers"], 3);
    assert_eq!(j1["duplicate"], false);

    // Duplicate event_id -> idempotent no-op.
    let resp_dup = client
        .post(format!("http://{addr}/scale"))
        .header("X-Atlasuri-Signature", sig1)
        .body(body)
        .send()
        .await
        .unwrap();
    let j_dup: serde_json::Value = resp_dup.json().await.unwrap();
    assert_eq!(j_dup["duplicate"], true);
    assert_eq!(j_dup["spawned"].as_array().unwrap().len(), 0);

    // Scale-down with unmanaged ID + 1 idle managed ID: stops ONLY the idle managed ID.
    let p_down = mk_payload(
        "ev-2",
        0, // clamped to min_workers=1
        vec!["unmanaged-external-99", "atlasuri-auto-worker-2"],
    );
    let out_down = controller.reconcile(&p_down).await.unwrap();
    assert_eq!(out_down.clamped_desired, 1);
    assert_eq!(out_down.stopped, vec!["atlasuri-auto-worker-2".to_string()]);
    // allow_active_eviction=false keeps worker-1 and worker-3 alive instead of killing busy workers.
    assert_eq!(out_down.current_workers, 2);

    // Shutdown cleanly stops all remaining managed workers.
    controller.shutdown_all().await;
    assert!(controller.status().await.managed_workers.is_empty());

    // allow_active_eviction=true evicts newest busy worker when no idle worker remains.
    let evict_backend = Arc::new(MockBackend::new());
    let evict_ctrl = ProvisionerController::new(
        ProvisionerConfig {
            listen: "127.0.0.1:0".to_string(),
            manager_url: "http://127.0.0.1:50051".to_string(),
            worker_max_vus: 40,
            min_workers: 1,
            max_workers: 3,
            webhook_secret: None,
            worker_token: None,
            pool: None,
            allow_active_eviction: true,
        },
        evict_backend.clone(),
    );
    let _ = evict_ctrl.reconcile(&mk_payload("e-up", 3, vec![])).await.unwrap();
    let ev_out = evict_ctrl.reconcile(&mk_payload("e-dn", 1, vec![])).await.unwrap();
    assert_eq!(ev_out.current_workers, 1);
    assert_eq!(
        ev_out.stopped,
        vec![
            "atlasuri-auto-worker-3".to_string(),
            "atlasuri-auto-worker-2".to_string()
        ]
    );

    // Spawn failure surfaces Err and records last_error.
    *evict_backend.fail_next_spawn.lock().await = true;
    assert!(evict_ctrl.reconcile(&mk_payload("e-fail", 2, vec![])).await.is_err());
    assert!(evict_ctrl.status().await.last_error.is_some());

    srv_handle.stop(true).await;
    let _ = srv_task.await;
}

// =============================================================================
// 5. Pool Affinity & Priority Lanes in Coordinator Dispatcher
// =============================================================================

#[test]
fn worker_matches_pool_handles_auto_tags_and_corrupt_json() {
    assert!(worker_matches_pool("{}", None));
    assert!(worker_matches_pool("{}", Some("auto")));
    assert!(worker_matches_pool(r#"{"pool":"functional"}"#, Some("functional")));
    assert!(!worker_matches_pool(r#"{"pool":"load"}"#, Some("functional")));
    assert!(!worker_matches_pool("{invalid", Some("load")));

    let now = Utc::now();
    let w_func = mk_worker("w-func", 10, 0, 0, r#"{"pool":"functional"}"#, now);
    let w_load = mk_worker("w-load", 100, 0, 0, r#"{"pool":"load"}"#, now);
    let assigned = plan_run_shards_for_pool(10, &[w_func, w_load], Some("functional"), now);
    match assigned {
        PlacementDecision::Assigned(shards) => {
            assert_eq!(shards.len(), 1);
            assert_eq!(shards[0].target_worker_id, "w-func");
        }
        other => panic!("expected Assigned, got {other:?}"),
    }
}

#[tokio::test]
async fn priority_lane_bypasses_blocked_load_run_and_isolates_pools() -> Result<()> {
    let dir = std::env::temp_dir().join(format!("atlasuri-s5-lane-{}", Uuid::new_v4()));
    std::fs::create_dir_all(&dir)?;
    let store = Arc::new(SqlStore::new(&StorageConfig {
        data_dir: dir.clone(),
        ..Default::default()
    })?);
    let now = Utc::now();

    // One small functional worker (capacity 5 VUs) and NO load worker.
    let w_func = mk_worker("w-func", 5, 0, 0, r#"{"pool":"functional"}"#, now);
    store.upsert_worker(&w_func).await?;

    let load_yaml = r#"
test: blocked_load
config:
  virtual_users: 50
  duration: 30s
  resilience:
    worker_pool: load
    priority: normal
scenario:
  - name: step1
    protocol: http
    method: GET
    url: http://127.0.0.1:1/health
"#;
    let load_plan = Compiler::compile(&serde_yaml::from_str::<TestPlan>(load_yaml)?)?;
    let load_id = load_plan.run_id.clone();
    store
        .store_run_async(&load_id, &serde_json::to_string(&load_plan)?)
        .await?;
    store.enqueue_run_with_state(&load_id, now).await?;

    let func_yaml = r#"
test: fast_func
config:
  virtual_users: 2
  iterations: 1
  resilience:
    worker_pool: functional
    priority: high
scenario:
  - name: step1
    protocol: http
    method: GET
    url: http://127.0.0.1:1/health
"#;
    let func_plan = Compiler::compile(&serde_yaml::from_str::<TestPlan>(func_yaml)?)?;
    let func_id = func_plan.run_id.clone();
    store
        .store_run_async(&func_id, &serde_json::to_string(&func_plan)?)
        .await?;
    store.enqueue_run_with_state(&func_id, now).await?;

    let orphan_yaml = r#"
test: unmatched_pool
config:
  virtual_users: 1
  iterations: 1
  resilience:
    worker_pool: gpu-only
    priority: high
scenario:
  - name: step1
    protocol: http
    method: GET
    url: http://127.0.0.1:1/health
"#;
    let orphan_plan = Compiler::compile(&serde_yaml::from_str::<TestPlan>(orphan_yaml)?)?;
    let orphan_id = orphan_plan.run_id.clone();
    store
        .store_run_async(&orphan_id, &serde_json::to_string(&orphan_plan)?)
        .await?;
    store.enqueue_run_with_state(&orphan_id, now).await?;

    let coord = ClusterCoordinator::new(
        store.clone(),
        "mgr-lane".to_string(),
        "localhost".to_string(),
        "http://127.0.0.1:8080".to_string(),
        "http://127.0.0.1:50051".to_string(),
        true,
    );

    let report = coord.dispatch_queued_runs_once(now).await?;
    assert!(report.acquired_lease);
    // Only the high-priority functional run dispatches; blocked load & gpu-only remain queued.
    assert_eq!(report.runs_dispatched, 1);
    assert_eq!(report.remaining_queued_runs, 2);
    assert_eq!(report.remaining_queued_vus, 51);

    let func_shards = store.list_run_shards(&func_id).await?;
    assert_eq!(func_shards.len(), 1);
    assert_eq!(func_shards[0].target_worker_id.as_deref(), Some("w-func"));
    assert!(store.list_run_shards(&load_id).await?.is_empty());
    assert!(store.list_run_shards(&orphan_id).await?.is_empty());

    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}

// =============================================================================
// 6. KEDA Manifest Validation
// =============================================================================

#[test]
fn keda_scaled_object_manifest_is_valid_yaml_and_references_desired_workers() {
    let raw = std::fs::read_to_string("deploy/keda/worker-scaledobject.yaml")
        .expect("deploy/keda/worker-scaledobject.yaml must exist");
    let doc: serde_yaml::Value = serde_yaml::from_str(&raw).expect("valid KEDA YAML");
    assert_eq!(doc["apiVersion"].as_str(), Some("keda.sh/v1alpha1"));
    assert_eq!(doc["kind"].as_str(), Some("ScaledObject"));
    assert_eq!(
        doc["spec"]["triggers"][0]["metadata"]["metricName"].as_str(),
        Some("atlasuri_cluster_desired_workers")
    );
    let query = doc["spec"]["triggers"][0]["metadata"]["query"]
        .as_str()
        .unwrap_or("");
    assert!(query.contains("atlasuri_cluster_desired_workers"));
}

// =============================================================================
// 7. End-to-End Coordinator -> Signed Webhook -> Provisioner (1 -> 3 -> 1)
// =============================================================================

#[actix_web::test]
async fn coordinator_reconcile_drives_provisioner_scale_up_and_idle_scale_down() -> Result<()> {
    let dir = std::env::temp_dir().join(format!("atlasuri-s5-e2e-{}", Uuid::new_v4()));
    std::fs::create_dir_all(&dir)?;
    let store = Arc::new(SqlStore::new(&StorageConfig {
        data_dir: dir.clone(),
        ..Default::default()
    })?);
    let prom = Arc::new(PrometheusMetrics::new());

    let backend = Arc::new(MockBackend::new());
    let secret = "e2e-hmac-secret".to_string();
    let controller = ProvisionerController::new(
        ProvisionerConfig {
            listen: "127.0.0.1:0".to_string(),
            manager_url: "http://127.0.0.1:50051".to_string(),
            worker_max_vus: 40,
            min_workers: 1,
            max_workers: 4,
            webhook_secret: Some(secret.clone()),
            worker_token: None,
            pool: None,
            allow_active_eviction: false,
        },
        backend.clone(),
    );
    controller.bootstrap_min_workers().await?;
    assert_eq!(controller.status().await.managed_workers.len(), 1);

    let ctrl_srv = controller.clone();
    let server = HttpServer::new(move || {
        let c = ctrl_srv.clone();
        App::new().configure(move |sc| configure_provisioner_app(sc, c.clone()))
    })
    .bind(("127.0.0.1", 0))?;
    let addr = server.addrs()[0];
    let srv = server.run();
    let srv_handle = srv.handle();
    let srv_task = tokio::spawn(srv);

    let mut cfg = base_autoscaler_cfg(Some(format!("http://{addr}/scale")), Some(secret));
    cfg.max_workers = 4;
    let webhook = Arc::new(ScaleWebhookClient::new(cfg.clone())?);

    let coord = ClusterCoordinator::new(
        store.clone(),
        "mgr-e2e".to_string(),
        "localhost".to_string(),
        "http://127.0.0.1:8080".to_string(),
        "http://127.0.0.1:50051".to_string(),
        true,
    )
    .with_prometheus(Arc::clone(&prom))
    .with_autoscaler(cfg, Some(webhook))
    .with_adaptive_headroom_fn(Arc::new(|| 0))
    .with_limiter_max_vus(200);

    let now = Utc::now();
    // Baseline: 1 busy worker (40 active VUs) + 80 queued VUs -> total 120 VUs -> desired 3 workers.
    store
        .upsert_worker(&mk_worker("atlasuri-auto-worker-1", 40, 40, 1, "{}", now))
        .await?;
    let burst_yaml = r#"
test: burst_load
config:
  virtual_users: 80
  duration: 30s
scenario:
  - name: step1
    protocol: http
    method: GET
    url: http://127.0.0.1:1/health
"#;
    let burst_plan = Compiler::compile(&serde_yaml::from_str::<TestPlan>(burst_yaml)?)?;
    let burst_id = burst_plan.run_id.clone();
    store
        .store_run_async(&burst_id, &serde_json::to_string(&burst_plan)?)
        .await?;
    store.enqueue_run_with_state(&burst_id, now).await?;

    let up_rep = coord.reconcile_autoscaler_once(now).await?.expect("leader");
    assert_eq!(up_rep.desired_workers, 3);
    assert_eq!(controller.status().await.managed_workers.len(), 3);

    // Regression check: once the run is dispatched into `run_shards` (no longer queued) and
    // before workers send their next heartbeat (stale active_vus=0, active_shards=0), the
    // autoscaler must overlay authoritative `run_shards` and MUST NOT scale down or mark busy
    // workers as idle.
    let dispatched_shards = vec![
        atlasuri::engine::storage::RunShardRecord {
            shard_id: Uuid::new_v4().to_string(),
            run_id: burst_id.clone(),
            shard_index: 0,
            total_shards: 3,
            vu_start: 0,
            vu_end: 30,
            status: "Queued".to_string(),
            target_worker_id: Some("atlasuri-auto-worker-1".to_string()),
            worker_id: None,
            manager_id: None,
            lease_expires_at: None,
            error_message: None,
            created_at: now,
            started_at: None,
            completed_at: None,
            updated_at: now,
            shard_epoch: 1,
            reassignment_count: 0,
            reassigned_from_worker_id: None,
            requeue_deadline_at: None,
            is_elastic: false,
        },
        atlasuri::engine::storage::RunShardRecord {
            shard_id: Uuid::new_v4().to_string(),
            run_id: burst_id.clone(),
            shard_index: 1,
            total_shards: 3,
            vu_start: 30,
            vu_end: 60,
            status: "Claimed".to_string(),
            target_worker_id: Some("atlasuri-auto-worker-2".to_string()),
            worker_id: Some("atlasuri-auto-worker-2".to_string()),
            manager_id: Some("mgr-e2e".to_string()),
            lease_expires_at: None,
            error_message: None,
            created_at: now,
            started_at: Some(now),
            completed_at: None,
            updated_at: now,
            shard_epoch: 1,
            reassignment_count: 0,
            reassigned_from_worker_id: None,
            requeue_deadline_at: None,
            is_elastic: false,
        },
        atlasuri::engine::storage::RunShardRecord {
            shard_id: Uuid::new_v4().to_string(),
            run_id: burst_id.clone(),
            shard_index: 2,
            total_shards: 3,
            vu_start: 60,
            vu_end: 90,
            status: "Running".to_string(),
            target_worker_id: Some("atlasuri-auto-worker-3".to_string()),
            worker_id: Some("atlasuri-auto-worker-3".to_string()),
            manager_id: Some("mgr-e2e".to_string()),
            lease_expires_at: None,
            error_message: None,
            created_at: now,
            started_at: Some(now),
            completed_at: None,
            updated_at: now,
            shard_epoch: 1,
            reassignment_count: 0,
            reassigned_from_worker_id: None,
            requeue_deadline_at: None,
            is_elastic: false,
        },
    ];
    assert!(
        store
            .transition_queued_run_to_pending_with_shards(&burst_id, &dispatched_shards, now)
            .await?
    );
    for id in [
        "atlasuri-auto-worker-1",
        "atlasuri-auto-worker-2",
        "atlasuri-auto-worker-3",
    ] {
        store
            .upsert_worker(&mk_worker(id, 40, 0, 0, "{}", now))
            .await?;
    }
    let stale_hb_rep = coord.reconcile_autoscaler_once(now).await?.expect("leader");
    assert_eq!(stale_hb_rep.active_vus, 90);
    assert_eq!(stale_hb_rep.desired_workers, 3);
    assert!(stale_hb_rep.idle_worker_ids.is_empty());
    assert_eq!(controller.status().await.managed_workers.len(), 3);

    // Mark shards and burst run completed -> all 3 workers become idle and scale back to 1.
    for sh in &dispatched_shards {
        if let Some(wid) = sh.worker_id.as_deref() {
            store
                .complete_shard(&sh.shard_id, wid, "Completed", None, now)
                .await?;
        } else {
            store.fail_shard(&sh.shard_id, "test_done", now).await?;
        }
    }
    store.set_run_state_async(&burst_id, "\"Completed\"").await?;
    let down_rep = coord.reconcile_autoscaler_once(now).await?.expect("leader");
    assert_eq!(down_rep.desired_workers, 1);
    assert_eq!(controller.status().await.managed_workers.len(), 1);

    let rendered = prom.render(&RunLimiter::new(10, 200));
    assert!(rendered.contains("atlasuri_scale_webhook_requests_total{outcome=\"ok\"} 2"));
    assert!(rendered.contains("atlasuri_cluster_desired_workers{pool=\"all\"} 1"));

    controller.shutdown_all().await;
    srv_handle.stop(true).await;
    let _ = srv_task.await;
    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}
