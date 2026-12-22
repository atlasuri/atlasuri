use actix_web::{App, HttpServer, web};
use atlasuri::admin::auth::ServerAuthConfig;
use atlasuri::admin::metrics::PrometheusMetrics;
use atlasuri::admin::server::{
    AppState, RunLimiter, SystemMetricSnapshot, SystemStatus, configure_admin_routes,
};
use atlasuri::dsl::dsl_parser::TestPlan;
use atlasuri::engine::compiler::Compiler;
use atlasuri::engine::config::{LiveStatsInterval, StorageConfig};
use atlasuri::engine::feed_store::FeedStore;
use atlasuri::engine::manager::RunManager;
use atlasuri::engine::state::{
    PollObservedState, PollTerminationLimit, RunState, StepResult, StepStatus,
};
use atlasuri::engine::storage::SqlStore;
use atlasuri::mcp::server::McpBackend;
use atlasuri::metrics::{LiveRunRegistry, RunSummary};
use atlasuri::profiles::SledProfileStore;
use atlasuri::testcases::store::SledTestCaseStore;
use serde_json::{Value, json};
use std::collections::{HashMap, VecDeque};
use std::net::TcpListener;
use std::sync::Arc;
use tempfile::{TempDir, tempdir};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::RwLock;
use tokio::time::Duration;

fn build_test_harness(
    max_concurrent_runs: usize,
    max_active_vus: u32,
) -> (web::Data<AppState>, McpBackend, Arc<SqlStore>, TempDir) {
    let dir = tempdir().unwrap();
    let cfg = StorageConfig {
        data_dir: dir.path().to_path_buf(),
        ..Default::default()
    };
    let store = Arc::new(SqlStore::new(&cfg).unwrap());
    let feed_store = Arc::new(FeedStore::from_env(store.data_dir()).unwrap());
    let profiles = Arc::new(SledProfileStore::new(Arc::clone(&store)).unwrap());
    let testcases = Arc::new(SledTestCaseStore::new(Arc::clone(&store)));
    let limiter = Arc::new(RunLimiter::new(max_concurrent_runs, max_active_vus));
    let prometheus = Arc::new(PrometheusMetrics::new());

    let mcp = McpBackend::Embedded {
        store: Arc::clone(&store),
        profiles: Arc::clone(&profiles),
        testcases: Arc::clone(&testcases),
        limiter: Arc::clone(&limiter),
        prometheus: Some(Arc::clone(&prometheus)),
    };

    let state = web::Data::new(AppState {
        status: Arc::new(RwLock::new(SystemStatus {
            atlasuri_core: "Active".to_string(),
            storage_backend: "sqlite".to_string(),
            storage_status: "Healthy".to_string(),
            cluster_mode: "standalone".to_string(),
            managers_online: 1,
            workers_online: 1,
            sled_store: "Green".to_string(),
            postgres_store: "Disabled (SQLite-only)".to_string(),
            mcp_server: "Green (:8090)".to_string(),
            uptime_seconds: 10,
            version: env!("CARGO_PKG_VERSION").to_string(),
            live_stats_interval: "1m".to_string(),
        })),
        metrics_history: Arc::new(RwLock::new(VecDeque::<SystemMetricSnapshot>::new())),
        store: Arc::clone(&store),
        feed_store,
        profiles,
        testcases,
        limiter,
        auth: Arc::new(ServerAuthConfig::disabled()),
        prometheus,
        retention_ttl: cfg.retention_ttl,
        retention_max_runs: cfg.retention_max_runs,
        distributed_dispatch: false,
        run_runtime: atlasuri::engine::manager::multi_thread_runtime_handle(),
        live_stats_interval: LiveStatsInterval::OneMinute,
        live_registry: Arc::new(LiveRunRegistry::new()),
    });

    (state, mcp, store, dir)
}

async fn start_admin_server(state: web::Data<AppState>) -> (String, actix_web::dev::ServerHandle) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = HttpServer::new(move || {
        App::new()
            .app_data(state.clone())
            .configure(configure_admin_routes)
    })
    .listen(listener)
    .unwrap()
    .run();
    let handle = server.handle();
    tokio::spawn(server);
    (format!("http://127.0.0.1:{port}"), handle)
}

async fn start_static_http_server(
    status: u16,
    content_type: &'static str,
    body: &'static str,
) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let _ = socket.read(&mut buf).await;
                let reason = match status {
                    200 => "OK",
                    204 => "No Content",
                    502 => "Bad Gateway",
                    _ => "Status",
                };
                let resp = if status == 204 {
                    format!("HTTP/1.1 {status} {reason}\r\nConnection: close\r\n\r\n")
                } else {
                    format!(
                        "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    )
                };
                let _ = socket.write_all(resp.as_bytes()).await;
            });
        }
    });
    (format!("http://127.0.0.1:{port}"), handle)
}

async fn execute_yaml_via_run_manager(
    store: &Arc<SqlStore>,
    yaml: &str,
) -> (String, RunState, Vec<StepResult>, RunSummary) {
    let plan = TestPlan::from_yaml_str(yaml).unwrap();
    let exec_plan = Compiler::compile(&plan).unwrap();
    let run_id = exec_plan.run_id.clone();
    store
        .store_run(&run_id, &serde_json::to_string(&exec_plan).unwrap())
        .unwrap();
    store.store_run_yaml(&run_id, yaml).unwrap();
    store
        .set_run_state(
            &run_id,
            &serde_json::to_string(&RunState::Submitted).unwrap(),
        )
        .unwrap();

    let manager = RunManager::new(exec_plan, Arc::clone(store));
    manager.execute().await.unwrap();
    let state: RunState =
        serde_json::from_str(&store.get_run_state(&run_id).unwrap().unwrap()).unwrap();

    let results: Vec<StepResult> = store
        .get_run_results(&run_id)
        .unwrap()
        .into_iter()
        .map(|raw| serde_json::from_str(&raw).unwrap())
        .collect();
    let summary: RunSummary =
        serde_json::from_str(&store.get_run_summary(&run_id).unwrap().unwrap()).unwrap();
    (run_id, state, results, summary)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_poll_timeout_diagnostics_rdt_value_admin_and_mcp_embedded_and_remote() {
    let (mock_url, mock_task) = start_static_http_server(
        200,
        "application/json",
        r#"{"workflowExecutionInfo":{"status":"Running"}}"#,
    )
    .await;

    let (state, embedded_mcp, store, _dir) = build_test_harness(10, 50);
    let (admin_url, admin_handle) = start_admin_server(state).await;

    let yaml = format!(
        r#"
test: workflow.poll.rdt
config:
  mock_strategy: disabled
  timeout: 10s
  step_timeout: 2s
scenario:
  - name: wait_workflow
    protocol: http
    endpoint: "{mock_url}/workflow"
    method: GET
    poll:
      interval: 100ms
      within: 5s
      max_attempts: 3
      until:
        - 'json.workflowExecutionInfo.status == "Completed"'
"#
    );

    let (run_id, run_state, results, summary) = execute_yaml_via_run_manager(&store, &yaml).await;
    assert!(
        matches!(run_state, RunState::Failed(_)),
        "expected Failed state, got {run_state:?}"
    );
    assert_eq!(results.len(), 1);
    let StepStatus::Failed(reason) = &results[0].status else {
        panic!("expected StepStatus::Failed, got {:?}", results[0].status);
    };
    assert!(
        reason.contains("Poll exhausted after 3 attempt(s)"),
        "{reason}"
    );
    assert!(reason.contains("wait_workflow"), "{reason}");
    assert!(
        reason.contains(r#"json.workflowExecutionInfo.status == "Completed""#),
        "{reason}"
    );
    assert!(reason.contains("Running"), "{reason}");

    let step_diag = results[0]
        .poll_diagnostics
        .as_ref()
        .expect("StepResult.poll_diagnostics must be present");
    assert_eq!(step_diag.step_name, "wait_workflow");
    assert_eq!(
        step_diag.failed_assertion,
        r#"json.workflowExecutionInfo.status == "Completed""#
    );
    assert_eq!(
        step_diag.target_path.as_deref(),
        Some("json.workflowExecutionInfo.status")
    );
    assert_eq!(step_diag.observed_state, PollObservedState::Value);
    assert_eq!(step_diag.last_observed_value.as_deref(), Some("Running"));
    assert_eq!(step_diag.last_status_code, Some(200));
    assert_eq!(step_diag.attempts, 3);
    assert_eq!(step_diag.max_attempts, 3);
    assert!(step_diag.elapsed_ms > 0);
    assert_eq!(step_diag.within_ms, 5000);
    assert_eq!(step_diag.within, "5s");
    assert_eq!(step_diag.terminated_by, PollTerminationLimit::MaxAttempts);

    // RunSummary carries poll_diagnostics both at top-level and on FailureDetail
    assert_eq!(summary.poll_diagnostics.len(), 1);
    assert_eq!(summary.poll_diagnostics[0], *step_diag);
    assert_eq!(summary.failures.len(), 1);
    assert_eq!(
        summary.failures[0].poll_diagnostics.as_ref(),
        Some(step_diag)
    );

    // Admin run details endpoint exposes poll_diagnostics
    let client = reqwest::Client::new();
    let run_detail: Value = client
        .get(format!("{admin_url}/api/v1/tests/runs/{run_id}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        run_detail["poll_diagnostics"][0]["step_name"],
        "wait_workflow"
    );
    assert_eq!(
        run_detail["poll_diagnostics"][0]["last_observed_value"],
        "Running"
    );
    assert_eq!(run_detail["poll_diagnostics"][0]["observed_state"], "value");
    assert_eq!(
        run_detail["poll_diagnostics"][0]["terminated_by"],
        "max_attempts"
    );

    // MCP Embedded & Remote get_run_results both expose poll_diagnostics
    let remote_mcp = McpBackend::Remote {
        server_url: admin_url.clone(),
        client,
    };
    for (label, backend) in [("embedded", &embedded_mcp), ("remote", &remote_mcp)] {
        let mut args = HashMap::new();
        args.insert("run_id".to_string(), json!(run_id));
        let raw = backend.handle_tool("get_run_results", &args).await;
        let parsed: Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(
            parsed["poll_diagnostics"][0]["step_name"], "wait_workflow",
            "{label} top-level poll_diagnostics: {parsed}"
        );
        assert_eq!(
            parsed["poll_diagnostics"][0]["last_observed_value"], "Running",
            "{label} last_observed_value: {parsed}"
        );
        assert_eq!(
            parsed["summary"]["poll_diagnostics"][0]["observed_state"], "value",
            "{label} summary poll_diagnostics: {parsed}"
        );
        assert_eq!(
            parsed["results"][0]["poll_diagnostics"]["attempts"], 3,
            "{label} results poll_diagnostics: {parsed}"
        );
    }

    admin_handle.stop(true).await;
    mock_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_poll_diagnostics_distinguishes_null_missing_non_json_and_no_response() {
    let (_state, _mcp, store, _dir) = build_test_harness(10, 50);

    // Case A: Explicit JSON null
    let (null_url, null_task) = start_static_http_server(
        200,
        "application/json",
        r#"{"workflowExecutionInfo":{"status":null}}"#,
    )
    .await;
    let yaml_null = format!(
        r#"
test: workflow.poll.null
config: {{ mock_strategy: disabled, timeout: 10s }}
scenario:
  - name: poll_null
    protocol: http
    endpoint: "{null_url}/status"
    method: GET
    poll:
      interval: 100ms
      within: 3s
      max_attempts: 2
      until:
        - 'json.workflowExecutionInfo.status == "Completed"'
"#
    );
    let (_id, _state, res_null, _sum) = execute_yaml_via_run_manager(&store, &yaml_null).await;
    let diag_null = res_null[0].poll_diagnostics.as_ref().unwrap();
    assert_eq!(diag_null.observed_state, PollObservedState::Null);
    assert_eq!(diag_null.last_observed_value, None);
    assert_eq!(diag_null.last_status_code, Some(200));
    assert!(matches!(
        &res_null[0].status,
        StepStatus::Failed(msg) if msg.contains("JSON null")
    ));
    null_task.abort();

    // Case B: Missing key
    let (missing_url, missing_task) =
        start_static_http_server(200, "application/json", r#"{"workflowExecutionInfo":{}}"#).await;
    let yaml_missing = format!(
        r#"
test: workflow.poll.missing
config: {{ mock_strategy: disabled, timeout: 10s }}
scenario:
  - name: poll_missing
    protocol: http
    endpoint: "{missing_url}/status"
    method: GET
    poll:
      interval: 100ms
      within: 3s
      max_attempts: 2
      until:
        - 'json.workflowExecutionInfo.status == "Completed"'
"#
    );
    let (_id, _state, res_missing, _sum) =
        execute_yaml_via_run_manager(&store, &yaml_missing).await;
    let diag_missing = res_missing[0].poll_diagnostics.as_ref().unwrap();
    assert_eq!(diag_missing.observed_state, PollObservedState::Missing);
    assert_eq!(diag_missing.last_observed_value, None);
    assert_eq!(diag_missing.last_status_code, Some(200));
    assert!(matches!(
        &res_missing[0].status,
        StepStatus::Failed(msg) if msg.contains("missing")
    ));
    missing_task.abort();

    // Case C: Non-JSON 502 HTML error page
    let (html_url, html_task) =
        start_static_http_server(502, "text/html", "<html><body>Bad Gateway</body></html>").await;
    let yaml_html = format!(
        r#"
test: workflow.poll.html502
config: {{ mock_strategy: disabled, timeout: 10s }}
scenario:
  - name: poll_html
    protocol: http
    endpoint: "{html_url}/status"
    method: GET
    poll:
      interval: 100ms
      within: 3s
      max_attempts: 2
      until:
        - 'json.workflowExecutionInfo.status == "Completed"'
"#
    );
    let (_id, _state, res_html, _sum) = execute_yaml_via_run_manager(&store, &yaml_html).await;
    let diag_html = res_html[0].poll_diagnostics.as_ref().unwrap();
    assert_eq!(diag_html.observed_state, PollObservedState::Missing);
    assert_eq!(diag_html.last_status_code, Some(502));
    assert_eq!(diag_html.last_observed_value, None);
    html_task.abort();

    // Case D: No response received (stalled TCP server exceeding step_timeout)
    let stall_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let stall_port = stall_listener.local_addr().unwrap().port();
    let stall_task = tokio::spawn(async move {
        loop {
            let Ok((socket, _)) = stall_listener.accept().await else {
                break;
            };
            tokio::spawn(async move {
                let _held = socket;
                tokio::time::sleep(Duration::from_secs(5)).await;
            });
        }
    });
    let yaml_no_resp = format!(
        r#"
test: workflow.poll.no_response
config: {{ mock_strategy: disabled, timeout: 10s, step_timeout: 120ms }}
scenario:
  - name: poll_timeout_transport
    protocol: http
    endpoint: "http://127.0.0.1:{stall_port}/status"
    method: GET
    poll:
      interval: 100ms
      within: 2s
      max_attempts: 2
      until:
        - 'json.workflowExecutionInfo.status == "Completed"'
"#
    );
    let (_id, _state, res_no_resp, _sum) =
        execute_yaml_via_run_manager(&store, &yaml_no_resp).await;
    let diag_no_resp = res_no_resp[0].poll_diagnostics.as_ref().unwrap();
    assert_eq!(diag_no_resp.observed_state, PollObservedState::NoResponse);
    assert_eq!(diag_no_resp.last_observed_value, None);
    assert_eq!(diag_no_resp.last_status_code, None);
    assert!(diag_no_resp.last_error.is_some());
    assert!(matches!(
        &res_no_resp[0].status,
        StepStatus::Failed(msg) if msg.contains("no response received")
    ));
    stall_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_poll_within_limit_compound_leading_zero_and_secret_redaction() {
    let (mock_url, mock_task) = start_static_http_server(
        200,
        "application/json",
        r#"{"code":"00123","api_token":"super-secret-value-xyz"}"#,
    )
    .await;

    let (_state, _mcp, store, _dir) = build_test_harness(10, 50);

    // 1. Terminated by within_timeout + compound && assertion + leading-zero preservation
    let yaml_within = format!(
        r#"
test: workflow.poll.within_compound
config: {{ mock_strategy: disabled, timeout: 10s }}
scenario:
  - name: poll_within
    protocol: http
    endpoint: "{mock_url}/check"
    method: GET
    poll:
      interval: 100ms
      within: 250ms
      max_attempts: 50
      until:
        - 'response.status == 200 && json.code == "99999"'
"#
    );
    let (_id, _s, res_within, _sum) = execute_yaml_via_run_manager(&store, &yaml_within).await;
    let diag_within = res_within[0].poll_diagnostics.as_ref().unwrap();
    assert_eq!(
        diag_within.terminated_by,
        PollTerminationLimit::WithinTimeout
    );
    assert!(diag_within.attempts < 50 && diag_within.attempts >= 1);
    assert_eq!(diag_within.target_path.as_deref(), Some("json.code"));
    assert_eq!(diag_within.observed_state, PollObservedState::Value);
    assert_eq!(diag_within.last_observed_value.as_deref(), Some("00123"));

    // 2. Secret key path redaction + trace_mode: off still records RunSummary.poll_diagnostics
    let yaml_secret = format!(
        r#"
test: workflow.poll.secret_redaction
config: {{ mock_strategy: disabled, timeout: 10s, trace_mode: off }}
scenario:
  - name: poll_secret
    protocol: http
    endpoint: "{mock_url}/secret"
    method: GET
    poll:
      interval: 100ms
      within: 2s
      max_attempts: 2
      until:
        - 'json.api_token == "expected"'
"#
    );
    let (_id, _s, res_secret, sum_secret) =
        execute_yaml_via_run_manager(&store, &yaml_secret).await;
    assert!(res_secret.is_empty(), "trace_mode: off stores 0 step rows");
    assert_eq!(sum_secret.poll_diagnostics.len(), 1);
    let diag_secret = &sum_secret.poll_diagnostics[0];
    assert_eq!(diag_secret.target_path.as_deref(), Some("json.api_token"));
    assert_eq!(diag_secret.observed_state, PollObservedState::Value);
    assert_eq!(
        diag_secret.last_observed_value.as_deref(),
        Some("[REDACTED]")
    );
    let summary_json = serde_json::to_string(&sum_secret).unwrap();
    assert!(
        !summary_json.contains("super-secret-value-xyz"),
        "secret leaked into summary: {summary_json}"
    );

    mock_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_capacity_rejection_returns_429_retry_after_structured_mcp_and_zero_records() {
    // RDT example: 10 of 10 concurrent runs
    let (state, embedded_mcp, store, _dir) = build_test_harness(10, 50);
    let mut held_permits = Vec::new();
    for i in 0..10 {
        let hint = if i == 0 {
            Some(Duration::from_secs(12))
        } else {
            Some(Duration::from_secs(20))
        };
        held_permits.push(state.limiter.try_acquire_with_hint(1, hint).unwrap());
    }

    // Seed one test case and one completed replayable run BEFORE saturation for 429 replay/tc tests
    let yaml = r#"
test: capacity.reject.probe
config:
  mock_strategy: required
  virtual_users: 2
scenario:
  - name: ok_step
    protocol: http
    endpoint: /ok
    mock:
      response:
        status: 200
        body: { ok: true }
"#;
    let seed_plan = Compiler::compile(&TestPlan::from_yaml_str(yaml).unwrap()).unwrap();
    let seed_run_id = seed_plan.run_id.clone();
    store
        .store_run(&seed_run_id, &serde_json::to_string(&seed_plan).unwrap())
        .unwrap();
    store.store_run_yaml(&seed_run_id, yaml).unwrap();
    store
        .set_run_state(
            &seed_run_id,
            &serde_json::to_string(&RunState::Completed).unwrap(),
        )
        .unwrap();

    let created_tc = state
        .testcases
        .create_test_case(
            atlasuri::testcases::models::CreateTestCaseRequest {
                name: Some("Capacity Probe".to_string()),
                description: None,
                yaml_content: yaml.to_string(),
                env: Some("default".to_string()),
                status: Some(atlasuri::testcases::models::TestCaseStatus::Active),
                tags: vec![],
                story_ref: None,
                owner: None,
                change_note: None,
            },
            None,
        )
        .unwrap();

    let (admin_url, admin_handle) = start_admin_server(state.clone()).await;
    let client = reqwest::Client::new();

    // 1. POST /api/v1/tests/run rejected for max_concurrent_runs (10/10)
    let resp = client
        .post(format!("{admin_url}/api/v1/tests/run"))
        .json(&json!({ "yaml_content": yaml }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status().as_u16(), 429);
    let retry_after_hdr = resp
        .headers()
        .get("retry-after")
        .expect("Retry-After header must be set on HTTP 429")
        .to_str()
        .unwrap()
        .parse::<u64>()
        .unwrap();
    assert!(
        (1..=30).contains(&retry_after_hdr),
        "Retry-After={retry_after_hdr}"
    );
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["code"], "concurrency_limit_exceeded");
    assert_eq!(body["limit_name"], "max_concurrent_runs");
    assert_eq!(body["current_usage"], 10);
    assert_eq!(body["configured_limit"], 10);
    assert_eq!(body["requested"], 1);
    assert_eq!(body["retry_after_secs"], retry_after_hdr);

    // 2. POST /api/v1/tests/runs/{id}/replay also returns 429 + Retry-After
    let replay_resp = client
        .post(format!(
            "{admin_url}/api/v1/tests/runs/{seed_run_id}/replay"
        ))
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(replay_resp.status().as_u16(), 429);
    assert!(replay_resp.headers().get("retry-after").is_some());
    let replay_body: Value = replay_resp.json().await.unwrap();
    assert_eq!(replay_body["limit_name"], "max_concurrent_runs");
    assert_eq!(replay_body["current_usage"], 10);
    assert_eq!(replay_body["configured_limit"], 10);

    // 3. POST /api/v1/testcases/{id}/run also returns 429 + Retry-After
    let tc_resp = client
        .post(format!(
            "{admin_url}/api/v1/testcases/{}/run",
            created_tc.id
        ))
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(tc_resp.status().as_u16(), 429);
    assert!(tc_resp.headers().get("retry-after").is_some());
    let tc_body: Value = tc_resp.json().await.unwrap();
    assert_eq!(tc_body["limit_name"], "max_concurrent_runs");
    assert!(tc_body["retry_after_secs"].as_u64().unwrap() >= 1);

    // 4. MCP run_test (Embedded and Remote) returns the structured error with retry_after_secs
    let remote_mcp = McpBackend::Remote {
        server_url: admin_url.clone(),
        client: client.clone(),
    };
    for (label, backend) in [("embedded", &embedded_mcp), ("remote", &remote_mcp)] {
        let mut args = HashMap::new();
        args.insert("yaml_content".to_string(), json!(yaml));
        args.insert("wait".to_string(), json!(false));
        let out = backend.handle_tool("run_test", &args).await;
        let parsed: Value = serde_json::from_str(&out).unwrap();
        assert_eq!(
            parsed["code"], "concurrency_limit_exceeded",
            "{label}: {parsed}"
        );
        assert_eq!(
            parsed["limit_name"], "max_concurrent_runs",
            "{label}: {parsed}"
        );
        assert_eq!(parsed["current_usage"], 10, "{label}: {parsed}");
        assert_eq!(parsed["configured_limit"], 10, "{label}: {parsed}");
        assert_eq!(parsed["requested"], 1, "{label}: {parsed}");
        assert!(
            parsed["retry_after_secs"].as_u64().unwrap() >= 1,
            "{label}: {parsed}"
        );
    }

    // 5. Release 9 run permits (leaving 1 run with 1 VU, capacity 50 VUs) and saturate max_active_vus
    held_permits.truncate(1);
    let _vu_holder = state
        .limiter
        .try_acquire_with_hint(45, Some(Duration::from_secs(7)))
        .unwrap();
    // Now 2/10 runs, 46/50 VUs; requesting 5 VUs must fail on max_active_vus
    let yaml_5vu = yaml.replace("virtual_users: 2", "virtual_users: 5");
    let vu_resp = client
        .post(format!("{admin_url}/api/v1/tests/run"))
        .json(&json!({ "yaml_content": yaml_5vu }))
        .send()
        .await
        .unwrap();
    assert_eq!(vu_resp.status().as_u16(), 429);
    let vu_retry_hdr = vu_resp
        .headers()
        .get("retry-after")
        .unwrap()
        .to_str()
        .unwrap()
        .parse::<u64>()
        .unwrap();
    let vu_body: Value = vu_resp.json().await.unwrap();
    assert_eq!(vu_body["limit_name"], "max_active_vus");
    assert_eq!(vu_body["current_usage"], 46);
    assert_eq!(vu_body["configured_limit"], 50);
    assert_eq!(vu_body["requested"], 5);
    assert_eq!(vu_body["retry_after_secs"], vu_retry_hdr);

    // 6. Verify ZERO new run records were created across all rejected submissions
    let stored_run_ids = store.list_runs().unwrap();
    assert_eq!(
        stored_run_ids.len(),
        1,
        "only the seeded pre-saturation run should exist; found {stored_run_ids:?}"
    );
    assert_eq!(stored_run_ids[0], seed_run_id);

    admin_handle.stop(true).await;
}
