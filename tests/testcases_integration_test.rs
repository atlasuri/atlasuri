use actix_web::{App, HttpResponse, HttpServer, http::StatusCode, test, web};
use atlasuri::admin::auth::ServerAuthConfig;
use atlasuri::admin::metrics::PrometheusMetrics;
use atlasuri::admin::server::{
    AppState, RunLimiter, SystemMetricSnapshot, SystemStatus, configure_admin_routes,
};
use atlasuri::cli::parser::TestcaseCommands;
use atlasuri::cli::testcases::handle_testcases_cli;
use atlasuri::engine::config::StorageConfig;
use atlasuri::engine::storage::SqlStore;
use atlasuri::mcp::server::McpBackend;
use atlasuri::profiles::SledProfileStore;
use atlasuri::testcases::models::{CreateScheduleRequest, ScheduleKind, ScheduleTarget};
use atlasuri::testcases::scheduler::TestScheduler;
use atlasuri::testcases::store::SledTestCaseStore;
use atlasuri::testcases::suite_runner::TestExecutionContext;
use chrono::{Duration as ChronoDuration, Utc};
use serde_json::Value;
use std::collections::{HashMap, VecDeque};
use std::net::TcpListener;
use std::sync::Arc;
use tempfile::{TempDir, tempdir};
use tokio::sync::RwLock;
use tokio::time::{Duration, sleep};

fn make_app_state(
    max_concurrent_runs: usize,
    max_active_vus: u32,
) -> (web::Data<AppState>, TempDir) {
    let temp = tempdir().unwrap();
    let cfg = StorageConfig {
        data_dir: temp.path().to_path_buf(),
        ..Default::default()
    };
    let store = Arc::new(SqlStore::new(&cfg).unwrap());
    let profiles = Arc::new(SledProfileStore::new(store.clone()).unwrap());
    let testcases = Arc::new(SledTestCaseStore::new(store.clone()));
    let state = web::Data::new(AppState {
        status: Arc::new(RwLock::new(SystemStatus {
            atlasuri_core: "Active".to_string(),
            storage_backend: "sqlite".to_string(),
            storage_status: "Green".to_string(),
            cluster_mode: "standalone".to_string(),
            managers_online: 1,
            workers_online: 1,
            sled_store: "Green".to_string(),
            postgres_store: "Disabled (SQLite-only)".to_string(),
            mcp_server: "Disabled".to_string(),
            uptime_seconds: 1,
            version: env!("CARGO_PKG_VERSION").to_string(),
            live_stats_interval: "1m".to_string(),
        })),
        metrics_history: Arc::new(RwLock::new(VecDeque::<SystemMetricSnapshot>::new())),
        feed_store: Arc::new(
            atlasuri::engine::feed_store::FeedStore::from_env(store.data_dir()).unwrap(),
        ),
        store,
        profiles,
        testcases,
        limiter: Arc::new(RunLimiter::new(max_concurrent_runs, max_active_vus)),
        auth: Arc::new(ServerAuthConfig::disabled()),
        prometheus: Arc::new(PrometheusMetrics::new()),
        retention_ttl: None,
        retention_max_runs: None,
        distributed_dispatch: false,
        run_runtime: atlasuri::engine::manager::multi_thread_runtime_handle(),
        live_stats_interval: atlasuri::engine::config::LiveStatsInterval::OneMinute,
        live_registry: Arc::new(atlasuri::metrics::LiveRunRegistry::new()),
    });
    (state, temp)
}

fn spawn_wire_server() -> (String, actix_web::dev::ServerHandle) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = HttpServer::new(|| {
        App::new()
            .route(
                "/v1/ok",
                web::get().to(|| async {
                    HttpResponse::Ok().json(serde_json::json!({ "ver": 1, "ok": true }))
                }),
            )
            .route(
                "/v2/ok",
                web::get().to(|| async {
                    HttpResponse::Ok().json(serde_json::json!({ "ver": 2, "ok": true }))
                }),
            )
            .route(
                "/slow/ok",
                web::get().to(|| async {
                    sleep(Duration::from_millis(600)).await;
                    HttpResponse::Ok().json(serde_json::json!({ "slow": true }))
                }),
            )
            .route(
                "/fail",
                web::get().to(|| async {
                    HttpResponse::InternalServerError().json(serde_json::json!({ "error": "boom" }))
                }),
            )
    })
    .listen(listener)
    .unwrap()
    .run();
    let handle = server.handle();
    tokio::spawn(server);
    (format!("http://{addr}"), handle)
}

#[actix_web::test]
async fn test_testcase_crud_versioning_pinned_run_lineage_and_conflicts() {
    let (wire_base, wire_handle) = spawn_wire_server();
    let (state, _tmp) = make_app_state(10, 100);
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(configure_admin_routes),
    )
    .await;

    let v1_yaml = format!(
        r#"test: shop.orders.get
description: v1 check
config:
  mock_strategy: disabled
scenario:
  - name: call_v1
    protocol: http
    endpoint: {wire_base}/v1/ok
    method: GET
    validate:
      - response.status == 200
      - json.ver == 1
"#
    );
    let v2_yaml = format!(
        r#"test: shop.orders.get
description: v2 check
config:
  mock_strategy: disabled
scenario:
  - name: call_v2
    protocol: http
    endpoint: {wire_base}/v2/ok
    method: GET
    validate:
      - response.status == 200
      - json.ver == 2
"#
    );

    // 1. Create v1
    let create_resp = test::call_service(
        &app,
        test::TestRequest::post()
            .uri("/api/v1/testcases")
            .set_json(serde_json::json!({
                "yaml_content": v1_yaml,
                "tags": ["smoke", "orders"],
                "story_ref": "STORY-101",
                "owner": "qa"
            }))
            .to_request(),
    )
    .await;
    assert_eq!(create_resp.status(), StatusCode::CREATED);
    let tc: Value = test::read_body_json(create_resp).await;
    let tc_id = tc["id"].as_str().unwrap().to_string();
    assert_eq!(tc["version"], 1);
    assert_eq!(tc["namespace"], "shop/orders/get");

    // 2. Update -> v2 immutable snapshot
    let upd_resp = test::call_service(
        &app,
        test::TestRequest::put()
            .uri(&format!("/api/v1/testcases/{tc_id}"))
            .set_json(serde_json::json!({
                "yaml_content": v2_yaml,
                "change_note": "upgrade endpoint to v2"
            }))
            .to_request(),
    )
    .await;
    assert_eq!(upd_resp.status(), StatusCode::OK);
    let tc_v2: Value = test::read_body_json(upd_resp).await;
    assert_eq!(tc_v2["version"], 2);

    let vers_resp = test::call_service(
        &app,
        test::TestRequest::get()
            .uri(&format!("/api/v1/testcases/{tc_id}/versions"))
            .to_request(),
    )
    .await;
    let vers: Vec<Value> = test::read_body_json(vers_resp).await;
    assert_eq!(vers.len(), 2);

    // 3. Run pinned v1 AND latest v2 over real HTTP wire
    for (pinned, expected_ver) in [(Some(1u32), 1), (None, 2)] {
        let run_resp = test::call_service(
            &app,
            test::TestRequest::post()
                .uri(&format!("/api/v1/testcases/{tc_id}/run"))
                .set_json(serde_json::json!({ "version": pinned }))
                .to_request(),
        )
        .await;
        assert_eq!(run_resp.status(), StatusCode::ACCEPTED);
        let run_json: Value = test::read_body_json(run_resp).await;
        let run_id = run_json["run_id"].as_str().unwrap().to_string();
        assert_eq!(run_json["test_case_version"], expected_ver);

        for _ in 0..80 {
            let get_r = test::call_service(
                &app,
                test::TestRequest::get()
                    .uri(&format!("/api/v1/tests/runs/{run_id}"))
                    .to_request(),
            )
            .await;
            let body: Value = test::read_body_json(get_r).await;
            if body["state"] == "Completed" {
                assert_eq!(body["test_case_id"], tc_id);
                assert_eq!(body["test_case_version"], expected_ver);
                break;
            }
            sleep(Duration::from_millis(25)).await;
        }
    }

    // 4. Verify run history endpoint
    let hist_resp = test::call_service(
        &app,
        test::TestRequest::get()
            .uri(&format!("/api/v1/testcases/{tc_id}/runs"))
            .to_request(),
    )
    .await;
    assert_eq!(hist_resp.status(), StatusCode::OK);
    let hist: Value = test::read_body_json(hist_resp).await;
    assert_eq!(hist["total"], 2);

    // 5. Create suite referencing tc_id -> DELETE without force returns 409 Conflict
    let suite_resp = test::call_service(
        &app,
        test::TestRequest::post()
            .uri("/api/v1/suites")
            .set_json(serde_json::json!({
                "name": "orders-suite",
                "test_case_ids": [tc_id]
            }))
            .to_request(),
    )
    .await;
    assert_eq!(suite_resp.status(), StatusCode::CREATED);

    let del_conflict = test::call_service(
        &app,
        test::TestRequest::delete()
            .uri(&format!("/api/v1/testcases/{tc_id}"))
            .to_request(),
    )
    .await;
    assert_eq!(del_conflict.status(), StatusCode::CONFLICT);

    let del_force = test::call_service(
        &app,
        test::TestRequest::delete()
            .uri(&format!("/api/v1/testcases/{tc_id}?force=true"))
            .to_request(),
    )
    .await;
    assert_eq!(del_force.status(), StatusCode::OK);

    wire_handle.stop(true).await;
}

#[actix_web::test]
async fn test_suite_execution_fail_fast_false_and_true() {
    let (wire_base, wire_handle) = spawn_wire_server();
    let (state, _tmp) = make_app_state(10, 100);
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(configure_admin_routes),
    )
    .await;

    let fail_yaml = format!(
        r#"test: suite.a_fail
config:
  mock_strategy: disabled
scenario:
  - name: hit_fail
    protocol: http
    endpoint: {wire_base}/fail
    method: GET
"#
    );
    let pass1_yaml = format!(
        r#"test: suite.b_pass
config:
  mock_strategy: disabled
scenario:
  - name: hit_ok
    protocol: http
    endpoint: {wire_base}/v1/ok
    method: GET
"#
    );
    let pass2_yaml = format!(
        r#"test: suite.c_pass
config:
  mock_strategy: disabled
scenario:
  - name: hit_ok2
    protocol: http
    endpoint: {wire_base}/v2/ok
    method: GET
"#
    );

    let mut ids = Vec::new();
    for (idx, y) in [fail_yaml, pass1_yaml, pass2_yaml].into_iter().enumerate() {
        let resp = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/api/v1/testcases")
                .set_json(serde_json::json!({ "yaml_content": y, "tags": ["suite_tag"] }))
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED, "idx={idx}");
        let v: Value = test::read_body_json(resp).await;
        ids.push(v["id"].as_str().unwrap().to_string());
    }

    // A) fail_fast: false executes all members
    let s1_resp = test::call_service(
        &app,
        test::TestRequest::post()
            .uri("/api/v1/suites")
            .set_json(serde_json::json!({
                "name": "all-run-suite",
                "test_case_ids": ids,
                "concurrency": 2,
                "fail_fast": false
            }))
            .to_request(),
    )
    .await;
    assert_eq!(s1_resp.status(), StatusCode::CREATED);
    let s1: Value = test::read_body_json(s1_resp).await;
    let s1_id = s1["id"].as_str().unwrap().to_string();

    let run1 = test::call_service(
        &app,
        test::TestRequest::post()
            .uri(&format!("/api/v1/suites/{s1_id}/run"))
            .to_request(),
    )
    .await;
    assert_eq!(run1.status(), StatusCode::ACCEPTED);
    let sr1: Value = test::read_body_json(run1).await;
    let sr1_id = sr1["suite_run_id"].as_str().unwrap().to_string();

    let mut final1 = Value::Null;
    for _ in 0..80 {
        let r = test::call_service(
            &app,
            test::TestRequest::get()
                .uri(&format!("/api/v1/suite-runs/{sr1_id}"))
                .to_request(),
        )
        .await;
        let v: Value = test::read_body_json(r).await;
        if v["state"] != "running" {
            final1 = v;
            break;
        }
        sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(final1["state"], "failed");
    assert_eq!(final1["passed"], 2);
    assert_eq!(final1["failed"], 1);
    assert_eq!(final1["skipped"], 0);

    // B) fail_fast: true with concurrency: 1 skips remaining members after failure
    let s2_resp = test::call_service(
        &app,
        test::TestRequest::post()
            .uri("/api/v1/suites")
            .set_json(serde_json::json!({
                "name": "fail-fast-suite",
                "test_case_ids": ids,
                "concurrency": 1,
                "fail_fast": true
            }))
            .to_request(),
    )
    .await;
    let s2: Value = test::read_body_json(s2_resp).await;
    let s2_id = s2["id"].as_str().unwrap().to_string();
    let run2 = test::call_service(
        &app,
        test::TestRequest::post()
            .uri(&format!("/api/v1/suites/{s2_id}/run"))
            .to_request(),
    )
    .await;
    let sr2: Value = test::read_body_json(run2).await;
    let sr2_id = sr2["suite_run_id"].as_str().unwrap().to_string();

    let mut final2 = Value::Null;
    for _ in 0..80 {
        let r = test::call_service(
            &app,
            test::TestRequest::get()
                .uri(&format!("/api/v1/suite-runs/{sr2_id}"))
                .to_request(),
        )
        .await;
        let v: Value = test::read_body_json(r).await;
        if v["state"] != "running" {
            final2 = v;
            break;
        }
        sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(final2["state"], "failed");
    assert_eq!(final2["failed"], 1);
    assert_eq!(final2["skipped"], 2);

    // Passing suite + verify Prometheus metric
    let s3_resp = test::call_service(
        &app,
        test::TestRequest::post()
            .uri("/api/v1/suites")
            .set_json(serde_json::json!({
                "name": "green-suite",
                "test_case_ids": [ids[1], ids[2]],
                "concurrency": 2
            }))
            .to_request(),
    )
    .await;
    let s3: Value = test::read_body_json(s3_resp).await;
    let s3_id = s3["id"].as_str().unwrap().to_string();
    let run3 = test::call_service(
        &app,
        test::TestRequest::post()
            .uri(&format!("/api/v1/suites/{s3_id}/run"))
            .to_request(),
    )
    .await;
    let sr3: Value = test::read_body_json(run3).await;
    let sr3_id = sr3["suite_run_id"].as_str().unwrap().to_string();

    let mut final3 = Value::Null;
    for _ in 0..80 {
        let r = test::call_service(
            &app,
            test::TestRequest::get()
                .uri(&format!("/api/v1/suite-runs/{sr3_id}"))
                .to_request(),
        )
        .await;
        let v: Value = test::read_body_json(r).await;
        if v["state"] != "running" {
            final3 = v;
            break;
        }
        sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(final3["state"], "passed");

    let metrics_resp =
        test::call_service(&app, test::TestRequest::get().uri("/metrics").to_request()).await;
    let body = String::from_utf8(test::read_body(metrics_resp).await.to_vec()).unwrap();
    assert!(body.contains("atlasuri_suite_runs_total{suite=\"green-suite\",state=\"passed\"} 1"));
    assert!(body.contains("atlasuri_suites_total 3"));

    wire_handle.stop(true).await;
}

#[actix_web::test]
async fn test_scheduler_once_cron_overlap_throttle_and_restart_reconcile() {
    let (wire_base, wire_handle) = spawn_wire_server();
    let (state, _tmp) = make_app_state(10, 100);
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(configure_admin_routes),
    )
    .await;

    let slow_yaml = format!(
        r#"test: sched.slow.check
config:
  mock_strategy: disabled
scenario:
  - name: call_slow
    protocol: http
    endpoint: {wire_base}/slow/ok
    method: GET
"#
    );
    let tc_resp = test::call_service(
        &app,
        test::TestRequest::post()
            .uri("/api/v1/testcases")
            .set_json(serde_json::json!({ "yaml_content": slow_yaml }))
            .to_request(),
    )
    .await;
    let tc: Value = test::read_body_json(tc_resp).await;
    let tc_id = tc["id"].as_str().unwrap().to_string();

    let ctx = TestExecutionContext {
        store: Arc::clone(&state.store),
        profiles: Arc::clone(&state.profiles),
        testcases: Arc::clone(&state.testcases),
        limiter: Arc::clone(&state.limiter),
        prometheus: Some(Arc::clone(&state.prometheus)),
        run_runtime: Some(state.run_runtime_handle()),
    };
    let scheduler = TestScheduler::new(ctx).with_retry_backoff_ms(vec![5, 5]);

    // 1. One-time schedule fires once and auto-disables
    let now = Utc::now();
    let mut once_sched = state
        .testcases
        .create_schedule(CreateScheduleRequest {
            name: "one-shot".to_string(),
            target: ScheduleTarget::TestCase {
                test_case_id: tc_id.clone(),
            },
            kind: ScheduleKind::Once {
                run_at: now + ChronoDuration::seconds(30),
            },
            timezone: Some("UTC".to_string()),
            env_override: None,
            enabled: Some(true),
        })
        .unwrap();
    // Advance clock past run_at
    scheduler.tick_once(once_sched.next_run_at.unwrap()).await;
    once_sched = state.testcases.get_schedule(&once_sched.id).unwrap();
    assert!(!once_sched.enabled);
    assert!(once_sched.next_run_at.is_none());
    assert_eq!(once_sched.last_outcome.as_deref(), Some("triggered"));
    let run_id_once = once_sched.last_run_id.clone().unwrap();

    // Wait for slow run to complete so active_run_id clears cleanly
    sleep(Duration::from_millis(750)).await;
    let run_detail_r = test::call_service(
        &app,
        test::TestRequest::get()
            .uri(&format!("/api/v1/tests/runs/{run_id_once}"))
            .to_request(),
    )
    .await;
    let run_detail: Value = test::read_body_json(run_detail_r).await;
    assert_eq!(run_detail["schedule_id"], once_sched.id);

    // 2. Cron schedule -> fire once -> immediate overlap while active -> skipped_overlap
    let mut cron_sched = state
        .testcases
        .create_schedule(CreateScheduleRequest {
            name: "every-min".to_string(),
            target: ScheduleTarget::TestCase {
                test_case_id: tc_id.clone(),
            },
            kind: ScheduleKind::Cron {
                expression: "* * * * *".to_string(),
            },
            timezone: Some("America/Chicago".to_string()),
            env_override: None,
            enabled: Some(true),
        })
        .unwrap();
    let due_time = cron_sched.next_run_at.unwrap();
    scheduler.tick_once(due_time).await;
    cron_sched = state.testcases.get_schedule(&cron_sched.id).unwrap();
    assert_eq!(cron_sched.last_outcome.as_deref(), Some("triggered"));
    assert!(cron_sched.active_run_id.is_some());

    // Force due again immediately while slow run is still running -> skipped_overlap
    cron_sched.next_run_at = Some(due_time);
    state.testcases.put_schedule(&cron_sched).unwrap();
    scheduler.tick_once(due_time).await;
    let hist = state
        .testcases
        .list_schedule_history(&cron_sched.id)
        .unwrap();
    assert!(hist.iter().any(|h| h.outcome == "skipped_overlap"));

    sleep(Duration::from_millis(750)).await;

    // 3. Restart reconcile skips past missed tick cleanly without firing
    let mut missed_sched = state.testcases.get_schedule(&cron_sched.id).unwrap();
    let past_tick = Utc::now() - ChronoDuration::minutes(10);
    missed_sched.next_run_at = Some(past_tick);
    state.testcases.put_schedule(&missed_sched).unwrap();
    scheduler.reconcile_on_startup(Utc::now());
    let after_reconcile = state.testcases.get_schedule(&cron_sched.id).unwrap();
    assert_eq!(
        after_reconcile.last_outcome.as_deref(),
        Some("missed_on_restart")
    );
    assert!(after_reconcile.next_run_at.unwrap() > Utc::now());

    // 4. Saturated limiter records throttled
    let saturated_ctx = TestExecutionContext {
        store: Arc::clone(&state.store),
        profiles: Arc::clone(&state.profiles),
        testcases: Arc::clone(&state.testcases),
        limiter: Arc::new(RunLimiter::new(0, 0)),
        prometheus: Some(Arc::clone(&state.prometheus)),
        run_runtime: Some(state.run_runtime_handle()),
    };
    let sat_sched = TestScheduler::new(saturated_ctx).with_retry_backoff_ms(vec![5, 5]);
    let mut th_sched = state.testcases.get_schedule(&cron_sched.id).unwrap();
    let fire_at = Utc::now();
    th_sched.next_run_at = Some(fire_at);
    th_sched.active_run_id = None;
    state.testcases.put_schedule(&th_sched).unwrap();
    sat_sched.tick_once(fire_at).await;
    let after_sat = state.testcases.get_schedule(&cron_sched.id).unwrap();
    assert_eq!(after_sat.last_outcome.as_deref(), Some("throttled"));

    // 4b. Update schedule via REST API (PUT /api/v1/schedules/{id}) + reject past Once timestamp
    let upd_sched_resp = test::call_service(
        &app,
        test::TestRequest::put()
            .uri(&format!("/api/v1/schedules/{}", cron_sched.id))
            .set_json(serde_json::json!({
                "name": "every-5-min-ny",
                "kind": { "type": "cron", "expression": "*/5 * * * *" },
                "timezone": "America/New_York"
            }))
            .to_request(),
    )
    .await;
    assert_eq!(upd_sched_resp.status(), StatusCode::OK);
    let upd_sched_json: Value = test::read_body_json(upd_sched_resp).await;
    assert_eq!(upd_sched_json["name"], "every-5-min-ny");
    assert_eq!(upd_sched_json["timezone"], "America/New_York");
    assert_eq!(upd_sched_json["kind"]["expression"], "*/5 * * * *");

    let bad_once_upd = test::call_service(
        &app,
        test::TestRequest::put()
            .uri(&format!("/api/v1/schedules/{}", cron_sched.id))
            .set_json(serde_json::json!({
                "kind": { "type": "once", "run_at": "2020-01-01T00:00:00Z" },
                "enabled": true
            }))
            .to_request(),
    )
    .await;
    assert_eq!(bad_once_upd.status(), StatusCode::UNPROCESSABLE_ENTITY);

    // 5. Check Prometheus /metrics
    let metrics_resp =
        test::call_service(&app, test::TestRequest::get().uri("/metrics").to_request()).await;
    let metrics = String::from_utf8(test::read_body(metrics_resp).await.to_vec()).unwrap();
    assert!(metrics.contains("atlasuri_test_cases_total{status=\"active\"} 1"));
    assert!(metrics.contains("atlasuri_schedules_enabled 1"));
    assert!(metrics.contains(
        "atlasuri_scheduled_runs_total{target_type=\"test_case\",outcome=\"triggered\"} 2"
    ));
    assert!(metrics.contains(
        "atlasuri_scheduled_runs_total{target_type=\"test_case\",outcome=\"skipped_overlap\"} 1"
    ));
    assert!(metrics.contains(
        "atlasuri_scheduled_runs_total{target_type=\"test_case\",outcome=\"missed_on_restart\"} 1"
    ));
    assert!(metrics.contains(
        "atlasuri_scheduled_runs_total{target_type=\"test_case\",outcome=\"throttled\"} 1"
    ));
    assert!(!metrics.contains("run_id="));

    wire_handle.stop(true).await;
}

#[tokio::test]
async fn test_mcp_agentic_tdd_story_verification_and_cli_import_export() {
    let (wire_base, wire_handle) = spawn_wire_server();
    let (state, _tmp) = make_app_state(10, 100);
    let backend = McpBackend::Embedded {
        store: Arc::clone(&state.store),
        profiles: Arc::clone(&state.profiles),
        testcases: Arc::clone(&state.testcases),
        limiter: Arc::clone(&state.limiter),
        prometheus: Some(Arc::clone(&state.prometheus)),
    };

    // 1. Agent authors draft test BEFORE profile/service exists
    let draft_yaml = r#"
test: story42.orders.api
config:
  connection: pending_orders_api
scenario:
  - name: check_order
    protocol: https
    path: /v1/ok
"#;
    let draft_args: HashMap<String, Value> = [
        ("yaml_content".into(), Value::String(draft_yaml.into())),
        ("status".into(), Value::String("draft".into())),
        ("story_ref".into(), Value::String("STORY-42".into())),
        ("tags".into(), serde_json::json!(["smoke"])),
    ]
    .into_iter()
    .collect();
    let draft_res: Value =
        serde_json::from_str(&backend.handle_tool("create_test_case", &draft_args).await).unwrap();
    let tc_id = draft_res["id"].as_str().unwrap().to_string();
    assert_eq!(draft_res["status"], "draft");

    // 2. Agent implements endpoint -> updates test case to active with real wire URL -> runs -> verifies
    let active_yaml = format!(
        r#"test: story42.orders.api
config:
  mock_strategy: disabled
scenario:
  - name: check_order
    protocol: http
    endpoint: {wire_base}/v1/ok
    method: GET
    validate:
      - response.status == 200
"#
    );
    let upd_args: HashMap<String, Value> = [
        ("id".into(), Value::String(tc_id.clone())),
        ("yaml_content".into(), Value::String(active_yaml)),
        ("status".into(), Value::String("active".into())),
        (
            "change_note".into(),
            Value::String("wired live endpoint".into()),
        ),
    ]
    .into_iter()
    .collect();
    let upd_res: Value =
        serde_json::from_str(&backend.handle_tool("update_test_case", &upd_args).await).unwrap();
    assert_eq!(upd_res["version"], 2);

    let run_args: HashMap<String, Value> = [("id".into(), Value::String(tc_id.clone()))]
        .into_iter()
        .collect();
    let run_res: Value =
        serde_json::from_str(&backend.handle_tool("run_test_case", &run_args).await).unwrap();
    assert_eq!(run_res["state"], "Completed");
    assert_eq!(run_res["test_case_version"], 2);

    let verify_args: HashMap<String, Value> =
        [("story_ref".into(), Value::String("STORY-42".into()))]
            .into_iter()
            .collect();
    let verify_ok: Value = serde_json::from_str(
        &backend
            .handle_tool("verify_story_tests", &verify_args)
            .await,
    )
    .unwrap();
    assert_eq!(verify_ok["all_passed"], true);
    assert_eq!(verify_ok["passed"], 1);

    // Add second failing test under STORY-42 -> verify_story_tests must fail loudly (all_passed=false)
    let fail_yaml = format!(
        r#"test: story42.orders.fail_check
config:
  mock_strategy: disabled
scenario:
  - name: check_fail
    protocol: http
    endpoint: {wire_base}/fail
    method: GET
"#
    );
    let fail_create: HashMap<String, Value> = [
        ("yaml_content".into(), Value::String(fail_yaml)),
        ("story_ref".into(), Value::String("STORY-42".into())),
        ("tags".into(), serde_json::json!(["smoke"])),
    ]
    .into_iter()
    .collect();
    let tc2: Value =
        serde_json::from_str(&backend.handle_tool("create_test_case", &fail_create).await).unwrap();
    let tc2_id = tc2["id"].as_str().unwrap().to_string();
    let run2_args: HashMap<String, Value> =
        [("id".into(), Value::String(tc2_id))].into_iter().collect();
    let _ = backend.handle_tool("run_test_case", &run2_args).await;

    let verify_fail: Value = serde_json::from_str(
        &backend
            .handle_tool("verify_story_tests", &verify_args)
            .await,
    )
    .unwrap();
    assert_eq!(verify_fail["all_passed"], false);
    assert_eq!(verify_fail["passed"], 1);
    assert_eq!(verify_fail["failed"], 1);

    // 3. Suite + schedule via MCP
    let suite_args: HashMap<String, Value> = [
        ("name".into(), Value::String("mcp-smoke".into())),
        ("test_case_ids".into(), serde_json::json!([tc_id])),
    ]
    .into_iter()
    .collect();
    let suite_val: Value =
        serde_json::from_str(&backend.handle_tool("create_suite", &suite_args).await).unwrap();
    let suite_id = suite_val["id"].as_str().unwrap().to_string();
    let run_suite_args: HashMap<String, Value> =
        [("suite_id".into(), Value::String(suite_id.clone()))]
            .into_iter()
            .collect();
    let sr_val: Value =
        serde_json::from_str(&backend.handle_tool("run_suite", &run_suite_args).await).unwrap();
    assert_eq!(sr_val["state"], "passed");

    let sched_args: HashMap<String, Value> = [
        ("name".into(), Value::String("mcp-cron".into())),
        ("suite_id".into(), Value::String(suite_id)),
        ("cron".into(), Value::String("0 */4 * * *".into())),
        ("timezone".into(), Value::String("UTC".into())),
    ]
    .into_iter()
    .collect();
    let sched_val: Value =
        serde_json::from_str(&backend.handle_tool("schedule_test_case", &sched_args).await)
            .unwrap();
    assert_eq!(sched_val["enabled"], true);

    // 4. CLI import + export round-trip
    let cli_data = tempdir().unwrap();
    let src_dir = tempdir().unwrap();
    let export_dir = tempdir().unwrap();
    std::fs::write(
        src_dir.path().join("ok.yaml"),
        format!(
            "test: cli.imported.ok\nconfig:\n  mock_strategy: disabled\nscenario:\n  - name: s1\n    protocol: http\n    endpoint: {wire_base}/v1/ok\n"
        ),
    )
    .unwrap();
    handle_testcases_cli(
        None,
        Some(cli_data.path().to_path_buf()),
        None,
        TestcaseCommands::Import {
            dir: src_dir.path().to_path_buf(),
            tags: vec!["cli-tag".into()],
            env: None,
            status: Some("active".into()),
            owner: Some("cli".into()),
            story_ref: None,
            upsert: false,
        },
    )
    .await
    .unwrap();

    handle_testcases_cli(
        None,
        Some(cli_data.path().to_path_buf()),
        None,
        TestcaseCommands::Export {
            dir: export_dir.path().to_path_buf(),
            tag: Some("cli-tag".into()),
        },
    )
    .await
    .unwrap();
    assert!(export_dir.path().join("cli/imported/ok.yaml").exists());

    wire_handle.stop(true).await;
}
