use atlasuri::admin::server::RunLimiter;
use atlasuri::dsl::dsl_parser::TestPlan;
use atlasuri::engine::compiler::Compiler;
use atlasuri::engine::config::StorageConfig;
use atlasuri::engine::manager::RunManager;
use atlasuri::engine::state::{ContextChange, RunState, StepResult, StepStatus};
use atlasuri::engine::storage::SqlStore;
use atlasuri::mcp::server::McpBackend;
use serde_json::{Map, Value};
use std::sync::Arc;
use tempfile::tempdir;

fn make_temp_store() -> (Arc<SqlStore>, tempfile::TempDir) {
    let temp = tempdir().unwrap();
    let cfg = StorageConfig {
        data_dir: temp.path().to_path_buf(),
        ..Default::default()
    };
    let store = Arc::new(SqlStore::new(&cfg).unwrap());
    (store, temp)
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

    let state: RunState =
        serde_json::from_str(&store.get_run_state(&run_id).unwrap().unwrap()).unwrap();
    let results: Vec<StepResult> = store
        .get_run_results(&run_id)
        .unwrap()
        .into_iter()
        .filter_map(|r| serde_json::from_str(&r).ok())
        .collect();
    (run_id, state, results)
}

#[tokio::test]
async fn test_pre_implementation_mock_sequence_faker_and_extract() {
    let (store, _tmp) = make_temp_store();
    let yaml = r#"
test: orders.pre_impl_seq
config:
  virtual_users: 1
scenario:
  - name: create_job
    protocol: https
    endpoint: /api/jobs
    method: POST
    body:
      amount: 42.5
    mock:
      response:
        status: 201
        body:
          jobId: "${$faker.uuid()}"
          echoAmount: "${$request.body.amount}"
    extract:
      jobId: response.body.jobId
      echoAmount: json.echoAmount
    validate:
      - response.status == 201

  - name: poll_job
    protocol: https
    endpoint: "/api/jobs/${jobId}"
    method: GET
    within: 5s
    mock:
      responses:
        - status: 200
          body:
            status: "processing"
            call: "${$mock.call_count}"
        - status: 200
          body:
            status: "completed"
            call: "${$mock.call_count}"
      on_exhausted: repeat_last
    extract:
      finalCall: json.call
    validate:
      - json.status == "completed"
"#;

    let (_run_id, state, results) = execute_yaml(yaml, store).await;
    assert_eq!(state, RunState::Completed);

    // 1 attempt for create_job + 2 attempts for poll_job ("processing" -> "completed")
    assert_eq!(results.len(), 3);
    let poll_success = results
        .iter()
        .find(|r| r.step_name == "poll_job" && r.status == StepStatus::Success)
        .expect("Expected poll_job to succeed on 2nd attempt");
    assert_eq!(poll_success.retry_attempt, 2);
    assert_eq!(
        poll_success
            .context_after
            .get("echoAmount")
            .map(String::as_str),
        Some("42.5")
    );
    assert_eq!(
        poll_success
            .context_after
            .get("finalCall")
            .map(String::as_str),
        Some("2")
    );
    let job_id = poll_success.context_after.get("jobId").unwrap();
    assert!(uuid::Uuid::parse_str(job_id).is_ok());
}

#[tokio::test]
async fn test_chaos_failure_retry_backoff_and_branching() {
    let (store, _tmp) = make_temp_store();
    let yaml = r#"
test: chaos.retry_and_branch
config:
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: flaky_step
    protocol: https
    endpoint: /api/flaky
    retry:
      max_attempts: 2
      backoff: exponential
      delay: 10ms
    mock:
      behavior:
        error_rate: 1.0
        error_response:
          status: 503
      response:
        status: 200
    on_failure: recovery_step
    on_success: unreachable_step

  - name: unreachable_step
    protocol: script
    script: |
      context.reached_unreachable = "true";

  - name: recovery_step
    protocol: script
    script: |
      context.recovered = "yes";
"#;

    let (_run_id, state, results) = execute_yaml(yaml, store).await;
    assert_eq!(state, RunState::Completed);
    assert_eq!(results.len(), 3); // 2 failed attempts + 1 recovery step
    assert!(results.iter().all(|r| r.step_name != "unreachable_step"));
    let rec = results
        .iter()
        .find(|r| r.step_name == "recovery_step")
        .unwrap();
    assert_eq!(rec.status, StepStatus::Success);
    assert_eq!(
        rec.context_after.get("recovered").map(String::as_str),
        Some("yes")
    );
}

#[tokio::test]
async fn test_parallel_execution_and_secret_redaction() {
    let (store, _tmp) = make_temp_store();
    let yaml = r#"
test: flow.parallel_and_redaction
config:
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: parallel_fetch
    parallel:
      - - name: fetch_token
          protocol: https
          endpoint: /auth
          mock:
            response:
              status: 200
              body:
                token: "super-secret-jwt"
          extract:
            auth_token: json.token
      - - name: fetch_profile
          protocol: https
          endpoint: /profile
          mock:
            response:
              status: 200
              body:
                tier: "enterprise"
          extract:
            customer_tier: json.tier

  - name: verify_context
    protocol: script
    script: |
      context.saw_tier = context.customer_tier;
"#;

    let (_run_id, state, results) = execute_yaml(yaml, store).await;
    assert_eq!(state, RunState::Completed);
    let verify = results
        .iter()
        .find(|r| r.step_name == "verify_context")
        .unwrap();
    assert_eq!(verify.status, StepStatus::Success);
    assert_eq!(
        verify.context_after.get("saw_tier").map(String::as_str),
        Some("enterprise")
    );
    assert_eq!(
        verify.context_after.get("auth_token").map(String::as_str),
        Some("[REDACTED]")
    );
}

#[tokio::test]
async fn test_rhai_infinite_loop_hits_operation_limit() {
    let (store, _tmp) = make_temp_store();
    let yaml = r#"
test: security.rhai_op_limit
scenario:
  - name: infinite_loop
    protocol: script
    script: |
      let i = 0;
      loop {
        i += 1;
      }
"#;

    let (_run_id, state, results) = execute_yaml(yaml, store).await;
    assert!(
        matches!(state, RunState::Failed(_)),
        "Unrecovered script error must mark run Failed, got {state:?}"
    );
    assert_eq!(results.len(), 1);
    match &results[0].status {
        StepStatus::Failed(msg) => assert!(msg.contains("Script error")),
        other => panic!("Expected Script error failure, got {:?}", other),
    }
}

#[tokio::test]
async fn test_mcp_backend_full_agent_workflow() {
    let (store, _tmp) = make_temp_store();
    let backend = McpBackend::Embedded {
        profiles: Arc::new(atlasuri::profiles::SledProfileStore::new(store.clone()).unwrap()),
        testcases: Arc::new(atlasuri::testcases::store::SledTestCaseStore::new(
            store.clone(),
        )),
        store,
        limiter: Arc::new(RunLimiter::new(4, 50)),
        prometheus: None,
    };

    // 1. Spec & templates
    let spec = backend
        .handle_tool("get_dsl_specification", &Map::new().into_iter().collect())
        .await;
    assert!(spec.contains("eDSL"));

    let templates_raw = backend
        .handle_tool(
            "get_test_templates",
            &[(
                "category".to_string(),
                Value::String("pre_implementation_mock".to_string()),
            )]
            .into_iter()
            .collect(),
        )
        .await;
    let templates_json: Value = serde_json::from_str(&templates_raw).unwrap();
    let pre_impl_yaml = templates_json["templates"]["pre_implementation_mock"]
        .as_str()
        .unwrap()
        .to_string();

    // 2. Validate valid & invalid YAML
    let valid_raw = backend
        .handle_tool(
            "validate_dsl",
            &[(
                "yaml_content".to_string(),
                Value::String(pre_impl_yaml.clone()),
            )]
            .into_iter()
            .collect(),
        )
        .await;
    let valid_json: Value = serde_json::from_str(&valid_raw).unwrap();
    assert_eq!(valid_json["valid"], true);

    let invalid_raw = backend
        .handle_tool(
            "validate_dsl",
            &[(
                "yaml_content".to_string(),
                Value::String("test: bad\nscenario: []".to_string()),
            )]
            .into_iter()
            .collect(),
        )
        .await;
    let invalid_json: Value = serde_json::from_str(&invalid_raw).unwrap();
    assert_eq!(invalid_json["valid"], false);

    // 3. Run test via MCP
    let run_raw = backend
        .handle_tool(
            "run_test",
            &[
                ("yaml_content".to_string(), Value::String(pre_impl_yaml)),
                ("wait".to_string(), Value::Bool(true)),
            ]
            .into_iter()
            .collect(),
        )
        .await;
    let run_json: Value = serde_json::from_str(&run_raw).unwrap();
    let run_id = run_json["run_id"].as_str().unwrap().to_string();
    assert_eq!(run_json["state"], "Completed");
    assert_eq!(run_json["summary"]["failed_steps"], 0);

    // 4. Query results, list_runs, cancel_run
    let fetched_raw = backend
        .handle_tool(
            "get_run_results",
            &[("run_id".to_string(), Value::String(run_id.clone()))]
                .into_iter()
                .collect(),
        )
        .await;
    let fetched: Value = serde_json::from_str(&fetched_raw).unwrap();
    assert_eq!(fetched["run_id"], run_id);
    assert!(fetched["started_at"].is_string());
    assert!(fetched["completed_at"].is_string());
    assert!(fetched["elapsed_ms"].is_u64());
    assert!(fetched["resources"]["samples"].as_u64().unwrap() >= 1);
    assert!(!fetched["vu_stats"].as_array().unwrap().is_empty());
    assert!(fetched["summary"]["throughput_steps_per_sec"].is_f64());

    let list_raw = backend.handle_tool("list_runs", &Default::default()).await;
    let list_json: Value = serde_json::from_str(&list_raw).unwrap();
    assert!(!list_json["runs"].as_array().unwrap().is_empty());

    let cancel_raw = backend
        .handle_tool(
            "cancel_run",
            &[("run_id".to_string(), Value::String(run_id))]
                .into_iter()
                .collect(),
        )
        .await;
    let cancel_json: Value = serde_json::from_str(&cancel_raw).unwrap();
    assert_eq!(cancel_json["status"], "Cancelled");
}

#[tokio::test]
async fn test_unreachable_database_url_fails_loudly_and_sqlite_default_works() {
    let temp = tempdir().unwrap();
    let bad_cfg = StorageConfig {
        data_dir: temp.path().to_path_buf(),
        database_url: Some("postgres://user:pass@127.0.0.1:59999/atlasuri_db".to_string()),
        ..Default::default()
    };

    assert!(SqlStore::connect(&bad_cfg).await.is_err());
    assert!(SqlStore::new(&bad_cfg).is_err());

    let sqlite_cfg = StorageConfig {
        data_dir: temp.path().to_path_buf(),
        ..Default::default()
    };
    let store = Arc::new(SqlStore::new(&sqlite_cfg).unwrap());
    assert!(sqlite_cfg.sqlite_path().exists());

    let plan = TestPlan::from_yaml_str(
        r#"
test: resilience.sqlite_default
scenario:
  - name: check_mock
    protocol: https
    endpoint: /ok
    mock:
      response:
        status: 200
"#,
    )
    .unwrap();
    let exec = Compiler::compile(&plan).unwrap();
    let run_id = exec.run_id.clone();
    store
        .store_run(&run_id, &serde_json::to_string(&exec).unwrap())
        .unwrap();
    let manager = RunManager::new(exec, store.clone());
    manager.execute().await.unwrap();
    let state = store.get_run_state(&run_id).unwrap().unwrap();
    assert!(state.contains("Completed"));
}

#[tokio::test]
async fn test_step_trace_request_response_headers_and_context_diff() {
    let (store, _tmp) = make_temp_store();
    let yaml = r#"
test: trace.smoke_checkout
config:
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: create_order
    protocol: https
    endpoint: /api/orders
    method: POST
    headers:
      Authorization: "Bearer super-secret-jwt"
      X-Trace-Id: "trace-100"
    body:
      amount: 49.99
    mock:
      response:
        status: 201
        headers:
          X-Request-Id: "req-abc"
          Set-Cookie: "sid=secret-cookie"
        body:
          orderId: "${$faker.uuid()}"
          amount: "${$request.body.amount}"
    extract:
      orderId: json.orderId
    validate:
      - response.status == 201
      - json.amount == 49.99

  - name: confirm_order
    protocol: https
    endpoint: "/api/orders/${orderId}/confirm"
    method: POST
    headers:
      X-Order-Ref: "${orderId}"
    body:
      action: "confirm"
    mock:
      response:
        status: 200
        headers:
          X-Request-Id: "req-def"
        body:
          orderId: "${orderId}"
          status: "confirmed"
    extract:
      orderId: json.orderId
      orderStatus: json.status
    validate:
      - response.status == 200
      - json.status == "confirmed"
"#;

    let (_run_id, state, results) = execute_yaml(yaml, store).await;
    assert_eq!(state, RunState::Completed);
    assert_eq!(results.len(), 2);

    let step1 = results
        .iter()
        .find(|r| r.step_name == "create_order")
        .unwrap();
    let req1 = step1.request.as_ref().unwrap();
    assert_eq!(req1.protocol, "https");
    assert!(req1.mocked);
    assert_eq!(req1.method.as_deref(), Some("POST"));
    assert_eq!(req1.target.as_deref(), Some("/api/orders"));
    assert_eq!(
        req1.headers.get("Authorization").map(String::as_str),
        Some("[REDACTED]")
    );
    assert_eq!(
        req1.headers.get("X-Trace-Id").map(String::as_str),
        Some("trace-100")
    );
    assert_eq!(req1.body.as_ref().unwrap()["amount"], 49.99);

    let resp1 = step1.response.as_ref().unwrap();
    assert_eq!(resp1.status_code, 201);
    assert_eq!(
        resp1.headers.get("X-Request-Id").map(String::as_str),
        Some("req-abc")
    );
    assert_eq!(
        resp1.headers.get("Set-Cookie").map(String::as_str),
        Some("[REDACTED]")
    );
    let generated_order_id = resp1.body.as_ref().unwrap()["orderId"]
        .as_str()
        .unwrap()
        .to_string();

    assert_eq!(
        step1.context_diff.get("orderId"),
        Some(&ContextChange::Added {
            value: generated_order_id.clone()
        })
    );
    assert_eq!(step1.validations.len(), 2);
    assert!(step1.validations.iter().all(|v| v.passed));

    let step2 = results
        .iter()
        .find(|r| r.step_name == "confirm_order")
        .unwrap();
    let req2 = step2.request.as_ref().unwrap();
    assert_eq!(
        req2.target.as_deref(),
        Some(format!("/api/orders/{}/confirm", generated_order_id).as_str())
    );
    assert_eq!(
        req2.headers.get("X-Order-Ref").map(String::as_str),
        Some(generated_order_id.as_str())
    );
    // orderId stayed identical -> omitted from context_diff; only orderStatus was added
    assert!(!step2.context_diff.contains_key("orderId"));
    assert_eq!(
        step2.context_diff.get("orderStatus"),
        Some(&ContextChange::Added {
            value: "confirmed".to_string()
        })
    );
}

#[tokio::test]
async fn test_step_trace_no_payload_size_cap() {
    let (store, _tmp) = make_temp_store();
    let large_payload = "x".repeat(256 * 1024);
    let yaml = format!(
        r#"
test: trace.large_payload
config:
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: big_step
    protocol: https
    endpoint: /api/large
    method: POST
    body:
      blob: "{}"
    mock:
      response:
        status: 200
        body:
          blob: "{}"
"#,
        large_payload, large_payload
    );

    let (_run_id, state, results) = execute_yaml(&yaml, store).await;
    assert_eq!(state, RunState::Completed);
    assert_eq!(results.len(), 1);
    let req_blob = results[0].request.as_ref().unwrap().body.as_ref().unwrap()["blob"]
        .as_str()
        .unwrap();
    let resp_blob = results[0].response.as_ref().unwrap().body.as_ref().unwrap()["blob"]
        .as_str()
        .unwrap();
    assert_eq!(req_blob.len(), 256 * 1024);
    assert_eq!(resp_blob.len(), 256 * 1024);
}

#[tokio::test]
async fn test_trace_mode_failures_only_and_off() {
    use atlasuri::metrics::RunSummary;

    let (store, _tmp) = make_temp_store();
    // Automatic default for virtual_users: 6 -> failures_only (0 passing rows, capped failures)
    let yaml_auto_high_vu = r#"
test: trace.auto_failures_only
config:
  mock_strategy: required
  virtual_users: 6
scenario:
  - name: pass_step
    protocol: https
    endpoint: /ok
    mock:
      response:
        status: 200
        body:
          ok: true
  - name: fail_step
    protocol: https
    endpoint: /fail
    mock:
      response:
        status: 500
        body:
          err: "boom"
"#;
    let (run_id, _state, results) = execute_yaml(yaml_auto_high_vu, store.clone()).await;
    assert!(
        results.iter().all(|r| r.step_name == "fail_step"),
        "failures_only must not persist passing steps"
    );
    assert_eq!(
        results.len(),
        5,
        "failures_only should cap identical failure samples at 5"
    );
    assert!(
        results
            .iter()
            .all(|r| r.request.is_some() && r.response.is_some())
    );
    let summary: RunSummary =
        serde_json::from_str(&store.get_run_summary(&run_id).unwrap().unwrap()).unwrap();
    assert_eq!(summary.total_steps, 12);
    assert_eq!(summary.passed_steps, 6);
    assert_eq!(summary.failed_steps, 6);
    assert_eq!(summary.vu_stats.len(), 6);
    assert!(!summary.step_traces_truncated);

    // Explicit trace_mode: off stores zero StepResult rows while keeping full RunSummary
    let yaml_off = r#"
test: trace.off
config:
  mock_strategy: required
  virtual_users: 1
  trace_mode: off
scenario:
  - name: pass_step
    protocol: https
    endpoint: /ok
    mock:
      response:
        status: 200
  - name: fail_step
    protocol: https
    endpoint: /fail
    mock:
      response:
        status: 500
"#;
    let (run_id2, _state2, results_off) = execute_yaml(yaml_off, store.clone()).await;
    assert!(
        results_off.is_empty(),
        "trace_mode: off must store zero StepResult rows"
    );
    let summary_off: RunSummary =
        serde_json::from_str(&store.get_run_summary(&run_id2).unwrap().unwrap()).unwrap();
    assert_eq!(summary_off.total_steps, 2);
    assert_eq!(summary_off.passed_steps, 1);
    assert_eq!(summary_off.failed_steps, 1);
    assert!(!summary_off.step_traces_truncated);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_streaming_collector_trace_cap_truncation_and_cancellation() {
    use atlasuri::engine::state::RunOperationalStats;
    use atlasuri::metrics::RunSummary;

    let (store, _tmp) = make_temp_store();

    // 1. trace_mode: full with max_stored_traces(5) running 12 steps truncates loudly
    let full_cap_yaml = r#"
test: collector.full_cap
config:
  mock_strategy: required
  virtual_users: 1
  trace_mode: full
scenario:
  - name: ping_loop
    loop:
      count: 12
    do:
      name: ping_step
      protocol: https
      endpoint: /ping
      mock:
        behavior:
          latency: "5ms"
        response:
          status: 200
          body:
            ok: true
"#;
    let plan = TestPlan::from_yaml_str(full_cap_yaml).unwrap();
    let exec_plan = Compiler::compile(&plan).unwrap();
    let run_id = exec_plan.run_id.clone();
    store
        .store_run(&run_id, &serde_json::to_string(&exec_plan).unwrap())
        .unwrap();
    RunManager::new(exec_plan, store.clone())
        .with_max_stored_traces(5)
        .execute()
        .await
        .unwrap();

    let stored_rows = store.get_run_results(&run_id).unwrap();
    assert_eq!(stored_rows.len(), 5);
    let meta: RunOperationalStats =
        serde_json::from_str(&store.get_run_meta(&run_id).unwrap().unwrap()).unwrap();
    assert!(meta.step_traces_truncated);
    let summary: RunSummary =
        serde_json::from_str(&store.get_run_summary(&run_id).unwrap().unwrap()).unwrap();
    assert!(summary.step_traces_truncated);
    assert_eq!(summary.total_steps, 12);
    assert_eq!(summary.passed_steps, 12);
    assert!(summary.p95_latency_ms >= summary.p50_latency_ms);

    // 2. failures_only with 8 identical VU failures stores 5 rows without setting truncated
    let fail_cap_yaml = r#"
test: collector.fail_cap
config:
  mock_strategy: required
  virtual_users: 8
  trace_mode: failures_only
scenario:
  - name: bad_step
    protocol: https
    endpoint: /err
    mock:
      response:
        status: 500
        body:
          err: "same_error"
"#;
    let (fail_run_id, _fail_state, fail_results) = execute_yaml(fail_cap_yaml, store.clone()).await;
    assert_eq!(fail_results.len(), 5);
    let fail_summary: RunSummary =
        serde_json::from_str(&store.get_run_summary(&fail_run_id).unwrap().unwrap()).unwrap();
    assert_eq!(fail_summary.total_steps, 8);
    assert_eq!(fail_summary.failed_steps, 8);
    assert!(!fail_summary.step_traces_truncated);

    // 3. CancellationToken cancels an active duration run promptly
    let cancel_yaml = r#"
test: collector.cancel_token
config:
  mock_strategy: required
  virtual_users: 2
  duration: 10s
  timeout: 15s
scenario:
  - name: heartbeat_step
    protocol: https
    endpoint: /hb
    mock:
      behavior:
        latency: "25ms"
      response:
        status: 200
"#;
    let cancel_plan = TestPlan::from_yaml_str(cancel_yaml).unwrap();
    let cancel_exec = Compiler::compile(&cancel_plan).unwrap();
    let cancel_run_id = cancel_exec.run_id.clone();
    store
        .store_run(
            &cancel_run_id,
            &serde_json::to_string(&cancel_exec).unwrap(),
        )
        .unwrap();
    let store_cancel = store.clone();
    let cancel_id_task = cancel_run_id.clone();
    let mgr_handle = tokio::spawn(async move {
        RunManager::new(cancel_exec, store_cancel)
            .execute()
            .await
            .unwrap();
    });

    tokio::time::sleep(std::time::Duration::from_millis(120)).await;
    store
        .set_run_state(
            &cancel_run_id,
            &serde_json::to_string(&RunState::Cancelled).unwrap(),
        )
        .unwrap();

    let start = std::time::Instant::now();
    mgr_handle.await.unwrap();
    assert!(
        start.elapsed() < std::time::Duration::from_secs(2),
        "expected CancellationToken to stop duration run promptly"
    );
    let raw_state = store.get_run_state(&cancel_id_task).unwrap().unwrap();
    let final_state: RunState = serde_json::from_str(&raw_state).unwrap();
    assert_eq!(final_state, RunState::Cancelled);
}

#[tokio::test]
async fn test_script_seeded_array_loop_and_dollar_variable_substitution() {
    let (store, _tmp) = make_temp_store();
    let yaml = r#"
test: loop.script_seeded_accounts
config:
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: seed_accounts
    protocol: script
    script: |
      context.accounts = [
        "100000000001",
        "100000000002",
        "100000000003"
      ];

  - name: validate_accounts
    loop:
      over: current_account
      from: "${$context.accounts}"
    do:
      - name: fetch_customer_graph
        protocol: https
        endpoint: /msapi/customergraph
        method: GET
        headers:
          cg-account-id: "${$current_account}"
          cg-topics: "individuals,accounts"
        mock:
          response:
            status: 200
            body:
              accountId: "${$current_account}"
              accountStatus: "ACTIVE"
        extract:
          responseStatus: response.status
          responseBody: response.body

      - name: assert_account_active
        protocol: script
        script: |
          if context.responseStatus != "200" {
            throw "HTTP status was not 200";
          }
          let body_text = context.responseBody.to_string();
          if !body_text.contains("\"accountStatus\":\"ACTIVE\"") {
            throw "ACTIVE account status not found";
          }
          context.last_checked = context.current_account;
"#;

    let (_run_id, state, results) = execute_yaml(yaml, store).await;
    assert_eq!(state, RunState::Completed);

    // 1 seed_accounts + 3 * (fetch_customer_graph + assert_account_active) = 7 StepResults
    assert_eq!(results.len(), 7);
    assert!(results.iter().all(|r| r.status == StepStatus::Success));

    let mut fetch_results: Vec<&StepResult> = results
        .iter()
        .filter(|r| r.step_name == "fetch_customer_graph")
        .collect();
    fetch_results.sort_by_key(|r| r.executed_at);
    assert_eq!(fetch_results.len(), 3);

    let sent_headers: Vec<&str> = fetch_results
        .iter()
        .map(|r| {
            r.request
                .as_ref()
                .unwrap()
                .headers
                .get("cg-account-id")
                .unwrap()
                .as_str()
        })
        .collect();
    assert_eq!(
        sent_headers,
        vec!["100000000001", "100000000002", "100000000003"]
    );

    let last_assert = results
        .iter()
        .filter(|r| r.step_name == "assert_account_active")
        .max_by_key(|r| r.executed_at)
        .unwrap();
    assert_eq!(
        last_assert
            .context_after
            .get("last_checked")
            .map(String::as_str),
        Some("100000000003")
    );
    assert!(
        last_assert
            .context_after
            .get("responseBody")
            .unwrap()
            .contains("100000000003")
    );
}

#[tokio::test]
async fn test_loop_object_field_substitution_and_invalid_from_fails() {
    let (store, _tmp) = make_temp_store();
    let yaml_ok = r#"
test: loop.object_field_substitution
config:
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: seed_products
    protocol: script
    script: |
      context.products = [
        #{ id: "p-1", qty: 2 },
        #{ id: "p-2", qty: 5 }
      ];

  - name: iterate_products
    loop:
      over: item
      from: "${$context.products}"
      count: 1
    do:
      - name: check_product
        protocol: https
        endpoint: "/api/products/${$item.id}"
        method: GET
        mock:
          response:
            status: 200
            body:
              id: "${$item.id}"
        validate:
          - response.status == 200
"#;

    let (_run_id, state, results) = execute_yaml(yaml_ok, store.clone()).await;
    assert_eq!(state, RunState::Completed);
    let checks: Vec<&StepResult> = results
        .iter()
        .filter(|r| r.step_name == "check_product")
        .collect();
    assert_eq!(checks.len(), 1); // count: 1 capped the 2-item array
    assert_eq!(
        checks[0].request.as_ref().unwrap().target.as_deref(),
        Some("/api/products/p-1")
    );

    // Invalid/unresolved loop `from` expression must record a failed StepResult
    let yaml_bad = r#"
test: loop.invalid_from
config:
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: broken_loop
    loop:
      over: item
      from: "${$context.missing_list}"
    do:
      - name: never_runs
        protocol: https
        endpoint: /api/noop
        mock:
          response:
            status: 200
"#;
    let (_run_id_bad, state_bad, results_bad) = execute_yaml(yaml_bad, store).await;
    assert!(
        matches!(state_bad, RunState::Failed(_)),
        "Unresolved loop source must mark run Failed, got {state_bad:?}"
    );
    assert_eq!(results_bad.len(), 1);
    assert_eq!(results_bad[0].step_name, "broken_loop");
    match &results_bad[0].status {
        StepStatus::Failed(msg) => assert!(msg.contains("did not resolve to a JSON array")),
        other => panic!("Expected Failed status, got {:?}", other),
    }
}

#[tokio::test]
async fn test_real_http_script_loop_header_substitution_and_rhai_assert() {
    use std::collections::HashMap;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("Failed to bind local loopback test server");
    let port = listener.local_addr().unwrap().port();

    type CapturedRequests = Arc<tokio::sync::Mutex<Vec<(String, HashMap<String, String>)>>>;
    let captured: CapturedRequests = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let captured_srv = captured.clone();

    let server_handle = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _addr)) = listener.accept().await else {
                break;
            };
            let captured_conn = captured_srv.clone();
            tokio::spawn(async move {
                let mut buf = Vec::with_capacity(4096);
                let mut chunk = [0u8; 1024];
                loop {
                    let Ok(n) = socket.read(&mut chunk).await else {
                        return;
                    };
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                    if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                        break;
                    }
                }

                let raw_req = String::from_utf8_lossy(&buf);
                let mut lines = raw_req.split("\r\n");
                let request_line = lines.next().unwrap_or_default().to_string();
                let mut headers = HashMap::new();
                for line in lines {
                    if line.is_empty() {
                        break;
                    }
                    if let Some((k, v)) = line.split_once(':') {
                        headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
                    }
                }

                let acct = headers.get("cg-account-id").cloned().unwrap_or_default();
                captured_conn.lock().await.push((request_line, headers));

                let body = if acct == "999999999999" {
                    r#"{"accountId":"999999999999","accountStatus":"SUSPENDED","state":"inactive"}"#
                        .to_string()
                } else {
                    format!(r#"{{"accountId":"{acct}","accountStatus":"ACTIVE","state":"active"}}"#)
                };

                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = socket.write_all(response.as_bytes()).await;
                let _ = socket.shutdown().await;
            });
        }
    });

    let build_yaml = |accounts_literal: &str| {
        format!(
            r#"
test: real_http.script_loop_customer_graph
config:
  mode: realtime
  mock_strategy: disabled
  virtual_users: 1
  timeout: 3m
  step_timeout: 20s
scenario:
  - name: seed_accounts
    protocol: script
    script: |
      context.accounts = {accounts_literal};

  - name: validate_accounts
    loop:
      over: current_account
      from: "${{$context.accounts}}"
    do:
      - name: fetch_customer_graph
        protocol: http
        endpoint: "http://127.0.0.1:{port}/msapi/customergraph/v1/customer-graph-data"
        method: GET
        headers:
          Authorization: "Basic dGVzdC11c2VyOnRlc3QtcGFzcw=="
          cg-account-id: "${{$current_account}}"
          cg-topics: "individuals,accounts,subscribers"
          service-type: "WIRELESS"
          x-att-clientid: "atlasuri-validation-test"
        extract:
          responseStatus: response.status
          responseBody: response.body

      - name: assert_account_active
        protocol: script
        script: |
          if context.responseStatus != "200" {{
            throw "HTTP status was not 200";
          }}
          let body_text = context.responseBody.to_string();
          if !body_text.contains("\"accountStatus\":\"ACTIVE\"") && !body_text.contains("\"state\":\"active\"") {{
            throw "ACTIVE account status not found";
          }}
          context.last_validated_account = context.current_account;
"#
        )
    };

    let (store, _tmp) = make_temp_store();

    // Sub-case A: Passing 3-account loop over real HTTP
    let yaml_ok = build_yaml(r#"["552641246858", "555665688059", "555956827182"]"#);
    let (_run_id, state, results) = execute_yaml(&yaml_ok, store.clone()).await;
    assert_eq!(state, RunState::Completed);
    assert_eq!(results.len(), 7, "Unexpected results count: {results:#?}");
    assert!(
        results.iter().all(|r| r.status == StepStatus::Success),
        "Unexpected failed step: {results:#?}"
    );

    {
        let wire_reqs = captured.lock().await;
        assert_eq!(wire_reqs.len(), 3);
        let wire_accounts: Vec<&str> = wire_reqs
            .iter()
            .map(|(_, h)| h.get("cg-account-id").unwrap().as_str())
            .collect();
        assert_eq!(
            wire_accounts,
            vec!["552641246858", "555665688059", "555956827182"]
        );
        for (req_line, h) in wire_reqs.iter() {
            assert!(
                req_line.starts_with("GET /msapi/customergraph/v1/customer-graph-data "),
                "Unexpected request line: {req_line}"
            );
            assert_eq!(
                h.get("authorization").map(String::as_str),
                Some("Basic dGVzdC11c2VyOnRlc3QtcGFzcw==")
            );
            assert_eq!(
                h.get("cg-topics").map(String::as_str),
                Some("individuals,accounts,subscribers")
            );
            assert_eq!(h.get("service-type").map(String::as_str), Some("WIRELESS"));
            assert_eq!(
                h.get("x-att-clientid").map(String::as_str),
                Some("atlasuri-validation-test")
            );
        }
    }

    let mut fetch_results: Vec<&StepResult> = results
        .iter()
        .filter(|r| r.step_name == "fetch_customer_graph")
        .collect();
    fetch_results.sort_by_key(|r| r.executed_at);
    assert_eq!(fetch_results.len(), 3);
    for (idx, expected_acct) in ["552641246858", "555665688059", "555956827182"]
        .iter()
        .enumerate()
    {
        let req_trace = fetch_results[idx].request.as_ref().unwrap();
        assert_eq!(
            req_trace.headers.get("cg-account-id").map(String::as_str),
            Some(*expected_acct)
        );
        assert_eq!(
            req_trace.headers.get("Authorization").map(String::as_str),
            Some("[REDACTED]")
        );
        let resp_trace = fetch_results[idx].response.as_ref().unwrap();
        assert_eq!(resp_trace.status_code, 200);
        let resp_body = resp_trace.body.as_ref().unwrap();
        assert_eq!(resp_body["accountId"], *expected_acct);
        assert_eq!(resp_body["accountStatus"], "ACTIVE");
    }

    let last_assert = results
        .iter()
        .filter(|r| r.step_name == "assert_account_active")
        .max_by_key(|r| r.executed_at)
        .unwrap();
    assert_eq!(
        last_assert
            .context_after
            .get("last_validated_account")
            .map(String::as_str),
        Some("555956827182")
    );

    // Sub-case B: Negative assertion path aborts loop on SUSPENDED account
    captured.lock().await.clear();
    let yaml_fail = build_yaml(r#"["552641246858", "999999999999", "555956827182"]"#);
    let (_run_id_fail, state_fail, results_fail) = execute_yaml(&yaml_fail, store).await;
    assert!(
        matches!(state_fail, RunState::Failed(_)),
        "Aborted assertion loop must mark run Failed, got {state_fail:?}"
    );

    {
        let wire_reqs = captured.lock().await;
        assert_eq!(wire_reqs.len(), 2);
        let wire_accounts: Vec<&str> = wire_reqs
            .iter()
            .map(|(_, h)| h.get("cg-account-id").unwrap().as_str())
            .collect();
        assert_eq!(wire_accounts, vec!["552641246858", "999999999999"]);
    }

    assert_eq!(results_fail.len(), 5);
    let failed_assert = results_fail
        .iter()
        .find(|r| {
            r.step_name == "assert_account_active" && matches!(r.status, StepStatus::Failed(_))
        })
        .expect("Expected failing assert_account_active step");
    match &failed_assert.status {
        StepStatus::Failed(msg) => assert!(
            msg.contains("ACTIVE account status not found"),
            "Unexpected failure message: {msg}"
        ),
        other => panic!("Expected Failed status, got {:?}", other),
    }

    server_handle.abort();
}

#[tokio::test]
async fn test_loop_edge_cases_empty_unicode_leading_zeros_and_non_json_body() {
    let (store, _tmp) = make_temp_store();

    // Case 1: Empty JSON array executes zero iterations and succeeds cleanly
    let yaml_empty = r#"
test: loop.edge.empty_array
config:
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: seed_empty
    protocol: script
    script: |
      context.accounts = [];
  - name: iterate_empty
    loop:
      over: acct
      from: "${$context.accounts}"
    do:
      - name: should_not_execute
        protocol: https
        endpoint: /api/never
        mock:
          response:
            status: 200
  - name: after_empty_loop
    protocol: script
    script: |
      context.finished_empty_loop = "true";
"#;
    let (_run_id_e, state_e, results_e) = execute_yaml(yaml_empty, store.clone()).await;
    assert_eq!(state_e, RunState::Completed);
    assert!(
        results_e
            .iter()
            .all(|r| r.step_name != "should_not_execute")
    );
    let after_step = results_e
        .iter()
        .find(|r| r.step_name == "after_empty_loop")
        .expect("after_empty_loop should execute");
    assert_eq!(after_step.status, StepStatus::Success);
    assert_eq!(
        after_step
            .context_after
            .get("finished_empty_loop")
            .map(String::as_str),
        Some("true")
    );

    // Case 2: Leading zeros ("00123"), Unicode ("café-日本語"), and XML payload extraction
    let yaml_formats = r#"
test: loop.edge.leading_zeros_unicode_xml
config:
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: seed_edge_accounts
    protocol: script
    script: |
      context.accounts = ["00123", "café-日本語", "acct-with-dash"];
  - name: iterate_edge_accounts
    loop:
      over: acct
      from: "${$context.accounts}"
    do:
      - name: fetch_xml_account
        protocol: https
        endpoint: "/api/xml/accounts/${$acct}"
        method: GET
        headers:
          X-Account-Id: "${$acct}"
        mock:
          response:
            status: 200
            body: "<account><id>${$acct}</id><status>ACTIVE</status></account>"
        extract:
          responseBody: response.body
      - name: verify_edge_account
        protocol: script
        script: |
          let expected_tag = "<id>" + context.acct + "</id>";
          if !context.responseBody.contains(expected_tag) {
            throw "Expected XML tag missing for " + context.acct;
          }
          context.seen_ids = if "seen_ids" in context { context.seen_ids + "," + context.acct } else { context.acct };
"#;
    let (_run_id_f, state_f, results_f) = execute_yaml(yaml_formats, store).await;
    assert_eq!(state_f, RunState::Completed);
    // 1 seed + 3 * (fetch_xml_account + verify_edge_account) = 7 StepResults
    assert_eq!(results_f.len(), 7);
    assert!(results_f.iter().all(|r| r.status == StepStatus::Success));

    let mut fetch_steps: Vec<&StepResult> = results_f
        .iter()
        .filter(|r| r.step_name == "fetch_xml_account")
        .collect();
    fetch_steps.sort_by_key(|r| r.executed_at);
    let sent_ids: Vec<&str> = fetch_steps
        .iter()
        .map(|r| {
            r.request
                .as_ref()
                .unwrap()
                .headers
                .get("X-Account-Id")
                .unwrap()
                .as_str()
        })
        .collect();
    assert_eq!(sent_ids, vec!["00123", "café-日本語", "acct-with-dash"]);

    let last_verify = results_f
        .iter()
        .filter(|r| r.step_name == "verify_edge_account")
        .max_by_key(|r| r.executed_at)
        .unwrap();
    assert_eq!(
        last_verify
            .context_after
            .get("seen_ids")
            .map(String::as_str),
        Some("00123,café-日本語,acct-with-dash")
    );
    assert!(
        last_verify
            .context_after
            .get("responseBody")
            .unwrap()
            .contains("<account><id>acct-with-dash</id><status>ACTIVE</status></account>")
    );
}

#[tokio::test]
async fn test_multi_vu_context_isolation_in_loops() {
    use std::collections::{HashMap, HashSet};

    let (store, _tmp) = make_temp_store();
    let yaml = r#"
test: loop.multi_vu_isolation
config:
  mock_strategy: required
  virtual_users: 3
  trace_mode: full
scenario:
  - name: create_vu_session
    protocol: https
    endpoint: /api/session
    method: POST
    mock:
      response:
        status: 200
        body:
          sessionId: "${$faker.uuid()}"
    extract:
      vu_session_id: json.sessionId

  - name: seed_vu_items
    protocol: script
    script: |
      context.items = [context.vu_session_id + "-1", context.vu_session_id + "-2"];

  - name: loop_vu_items
    loop:
      over: item
      from: "${$context.items}"
    do:
      - name: fetch_item
        protocol: https
        endpoint: "/api/items/${$item}"
        method: GET
        headers:
          X-Item: "${$item}"
        mock:
          response:
            status: 200
            body:
              item: "${$item}"
        validate:
          - response.status == 200
"#;
    let (_run_id, state, results) = execute_yaml(yaml, store).await;
    assert_eq!(state, RunState::Completed);
    // 3 VUs * (1 create_vu_session + 1 seed_vu_items + 2 fetch_item) = 12 StepResults
    assert_eq!(results.len(), 12);
    assert!(results.iter().all(|r| r.status == StepStatus::Success));

    let mut vu_sessions: HashMap<u32, String> = HashMap::new();
    for r in results
        .iter()
        .filter(|r| r.step_name == "create_vu_session")
    {
        let sid = r.context_after.get("vu_session_id").unwrap().clone();
        assert_ne!(
            sid, "${$faker.uuid()}",
            "UUID generator placeholder must resolve"
        );
        vu_sessions.insert(r.vu_id, sid);
    }
    assert_eq!(vu_sessions.len(), 3);
    let unique_sessions: HashSet<&String> = vu_sessions.values().collect();
    assert_eq!(
        unique_sessions.len(),
        3,
        "Each VU must have a distinct vu_session_id (got {vu_sessions:?})"
    );

    let mut items_by_vu: HashMap<u32, Vec<String>> = HashMap::new();
    for r in results.iter().filter(|r| r.step_name == "fetch_item") {
        let expected_prefix = vu_sessions.get(&r.vu_id).unwrap();
        let sent_item = r
            .request
            .as_ref()
            .unwrap()
            .headers
            .get("X-Item")
            .unwrap()
            .clone();
        assert!(
            sent_item.starts_with(expected_prefix),
            "VU {} leaked context: got {} expected prefix {}",
            r.vu_id,
            sent_item,
            expected_prefix
        );
        items_by_vu.entry(r.vu_id).or_default().push(sent_item);
    }

    assert_eq!(items_by_vu.len(), 3);
    for (vu_id, items) in &items_by_vu {
        let sid = vu_sessions.get(vu_id).unwrap();
        assert_eq!(items.len(), 2);
        assert!(items.contains(&format!("{sid}-1")));
        assert!(items.contains(&format!("{sid}-2")));
    }
}

#[tokio::test]
async fn test_config_fail_on_http_error_false_and_run_state_on_unrecovered_failure() {
    let (store, _tmp) = make_temp_store();

    let build_yaml = |expected_err: &str| {
        format!(
            r#"
test: http.fail_on_http_error_false
config:
  mock_strategy: required
  virtual_users: 1
  fail_on_http_error: false
scenario:
  - name: call_service
    protocol: https
    endpoint: /api/v1/accounts
    method: GET
    params:
      id: "00123"
    mock:
      response:
        status: 404
        body:
          errorCode: "ERR_NOT_FOUND"
          detail: "Account missing"
    extract:
      httpStatus: response.status
      errorCode: json.errorCode

  - name: assert_error_code
    protocol: script
    script: |
      if context.httpStatus != "404" {{
        throw "Unexpected HTTP status " + context.httpStatus;
      }}
      if context.errorCode != "{expected_err}" {{
        throw "Invalid error code: " + context.errorCode;
      }}
"#
        )
    };

    let (_id_ok, state_ok, results_ok) =
        execute_yaml(&build_yaml("ERR_NOT_FOUND"), store.clone()).await;
    assert_eq!(state_ok, RunState::Completed);
    assert_eq!(results_ok.len(), 2);
    assert!(results_ok.iter().all(|r| r.status == StepStatus::Success));
    let call_step = results_ok
        .iter()
        .find(|r| r.step_name == "call_service")
        .unwrap();
    assert_eq!(
        call_step.request.as_ref().unwrap().target.as_deref(),
        Some("/api/v1/accounts?id=00123")
    );

    let (_id_bad, state_bad, results_bad) = execute_yaml(&build_yaml("ERR_EXPECTED"), store).await;
    match state_bad {
        RunState::Failed(msg) => assert!(
            msg.contains("assert_error_code") && msg.contains("Invalid error code: ERR_NOT_FOUND"),
            "Unexpected run failure reason: {msg}"
        ),
        other => panic!("Expected RunState::Failed, got {other:?}"),
    }
    let failed_step = results_bad
        .iter()
        .find(|r| r.step_name == "assert_error_code")
        .unwrap();
    assert!(matches!(failed_step.status, StepStatus::Failed(_)));
}

#[tokio::test]
async fn test_real_http_expected_404_params_extract_retry_on_and_validation() {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("Failed to bind local loopback server");
    let port = listener.local_addr().unwrap().port();

    type WireReqs = Arc<tokio::sync::Mutex<Vec<(String, HashMap<String, String>)>>>;
    let captured: WireReqs = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let flaky_counter = Arc::new(AtomicUsize::new(0));

    let captured_srv = captured.clone();
    let flaky_srv = flaky_counter.clone();

    let server_handle = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let captured_conn = captured_srv.clone();
            let flaky_conn = flaky_srv.clone();
            tokio::spawn(async move {
                let mut buf = Vec::with_capacity(4096);
                let mut chunk = [0u8; 1024];
                loop {
                    let Ok(n) = socket.read(&mut chunk).await else {
                        return;
                    };
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                    if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                        break;
                    }
                }

                let raw_req = String::from_utf8_lossy(&buf);
                let mut lines = raw_req.split("\r\n");
                let request_line = lines.next().unwrap_or_default().to_string();
                let mut headers = HashMap::new();
                for line in lines {
                    if line.is_empty() {
                        break;
                    }
                    if let Some((k, v)) = line.split_once(':') {
                        headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
                    }
                }
                let mode = headers
                    .get("x-test-mode")
                    .map(String::as_str)
                    .unwrap_or("ok_404")
                    .to_string();
                captured_conn.lock().await.push((request_line, headers));

                let (status_line, content_type, body) = match mode.as_str() {
                    "wrong_code_404" => (
                        "HTTP/1.1 404 Not Found",
                        "application/json",
                        r#"{"errorCode":"OTHER_ERR","message":"Wrong error"}"#,
                    ),
                    "unexpected_200" => (
                        "HTTP/1.1 200 OK",
                        "application/json",
                        r#"{"errorCode":"NONE"}"#,
                    ),
                    "html_404" => (
                        "HTTP/1.1 404 Not Found",
                        "text/html",
                        "<html><body>Not Found</body></html>",
                    ),
                    "flaky_503_then_404" => {
                        let attempt = flaky_conn.fetch_add(1, Ordering::SeqCst);
                        if attempt == 0 {
                            (
                                "HTTP/1.1 503 Service Unavailable",
                                "application/json",
                                r#"{"errorCode":"TEMP_DOWN"}"#,
                            )
                        } else {
                            (
                                "HTTP/1.1 404 Not Found",
                                "application/json",
                                r#"{"errorCode":"ACCT_NOT_FOUND","retryRecovered":true}"#,
                            )
                        }
                    }
                    "hard_400" => (
                        "HTTP/1.1 400 Bad Request",
                        "application/json",
                        r#"{"errorCode":"BAD_INPUT"}"#,
                    ),
                    _ => (
                        "HTTP/1.1 404 Not Found",
                        "application/json",
                        r#"{"errorCode":"ACCT_NOT_FOUND","message":"Account missing"}"#,
                    ),
                };

                let response = format!(
                    "{status_line}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = socket.write_all(response.as_bytes()).await;
                let _ = socket.shutdown().await;
            });
        }
    });

    let (store, _tmp) = make_temp_store();

    // Sub-case A: Inline status + JSON errorCode validation with headers & URL-encoded params -> Completed
    let yaml_a = format!(
        r#"
test: real_http.404_inline_validate_ok
config:
  mock_strategy: disabled
  virtual_users: 1
scenario:
  - name: seed_query
    protocol: script
    script: |
      context.q_val = "a&b=c";
      context.u_val = "café-日本語";
  - name: lookup_missing
    protocol: http
    endpoint: "http://127.0.0.1:{port}/api/v1/accounts"
    method: GET
    headers:
      x-client-id: atlasuri-wire-test
      x-test-mode: ok_404
    params:
      filter: "${{$q_val}}"
      label: "${{$u_val}}"
    extract:
      errorCode: json.errorCode
      httpStatus: response.status
    validate:
      - response.status == 404
      - json.errorCode == "ACCT_NOT_FOUND"
"#
    );
    let (_id_a, state_a, results_a) = execute_yaml(&yaml_a, store.clone()).await;
    assert_eq!(state_a, RunState::Completed);
    assert!(results_a.iter().all(|r| r.status == StepStatus::Success));
    let lookup_a = results_a
        .iter()
        .find(|r| r.step_name == "lookup_missing")
        .unwrap();
    assert_eq!(
        lookup_a.context_after.get("errorCode").map(String::as_str),
        Some("ACCT_NOT_FOUND")
    );
    assert_eq!(
        lookup_a.context_after.get("httpStatus").map(String::as_str),
        Some("404")
    );
    {
        let wire = captured.lock().await;
        assert_eq!(wire.len(), 1);
        assert_eq!(
            wire[0].0,
            "GET /api/v1/accounts?filter=a%26b%3Dc&label=caf%C3%A9-%E6%97%A5%E6%9C%AC%E8%AA%9E HTTP/1.1"
        );
        assert_eq!(
            wire[0].1.get("x-client-id").map(String::as_str),
            Some("atlasuri-wire-test")
        );
    }

    // Sub-case B: 404 received with wrong errorCode -> Step Failed + Run Failed
    captured.lock().await.clear();
    let yaml_b = yaml_a
        .replace(
            "real_http.404_inline_validate_ok",
            "real_http.404_wrong_code",
        )
        .replace("x-test-mode: ok_404", "x-test-mode: wrong_code_404");
    let (_id_b, state_b, results_b) = execute_yaml(&yaml_b, store.clone()).await;
    assert!(matches!(state_b, RunState::Failed(_)));
    let lookup_b = results_b
        .iter()
        .find(|r| r.step_name == "lookup_missing")
        .unwrap();
    match &lookup_b.status {
        StepStatus::Failed(msg) => assert!(msg.contains("Validation failed: json.errorCode")),
        other => panic!("Expected Validation failed, got {other:?}"),
    }

    // Sub-case C: expected_status: 404 + extract + follow-up Rhai validation -> Completed
    captured.lock().await.clear();
    let yaml_c = format!(
        r#"
test: real_http.expected_404_then_rhai
config:
  mock_strategy: disabled
  virtual_users: 1
scenario:
  - name: check_404
    protocol: http
    endpoint: "http://127.0.0.1:{port}/api/v1/accounts"
    method: GET
    headers:
      x-test-mode: ok_404
    expected_status: 404
    extract:
      responseStatus: response.status
      errorCode: json.errorCode
      responseBody: response.body
  - name: validate_error_in_rhai
    protocol: script
    script: |
      if context.responseStatus != "404" {{
        throw "Expected 404";
      }}
      if context.errorCode != "ACCT_NOT_FOUND" {{
        throw "Unexpected errorCode: " + context.errorCode;
      }}
      if !context.responseBody.contains("Account missing") {{
        throw "Missing error description";
      }}
"#
    );
    let (_id_c, state_c, results_c) = execute_yaml(&yaml_c, store.clone()).await;
    assert_eq!(state_c, RunState::Completed);
    assert_eq!(results_c.len(), 2);
    assert!(results_c.iter().all(|r| r.status == StepStatus::Success));

    // Sub-case D: expected_status: 404 receives unexpected 200 OK -> Step & Run Failed
    let yaml_d = yaml_c
        .replace(
            "real_http.expected_404_then_rhai",
            "real_http.expected_404_got_200",
        )
        .replace("x-test-mode: ok_404", "x-test-mode: unexpected_200");
    let (_id_d, state_d, results_d) = execute_yaml(&yaml_d, store.clone()).await;
    assert!(matches!(state_d, RunState::Failed(_)));
    assert_eq!(results_d.len(), 1);
    match &results_d[0].status {
        StepStatus::Failed(msg) => assert!(msg.contains("Unexpected status 200")),
        other => panic!("Expected Unexpected status 200, got {other:?}"),
    }

    // Sub-case E: expected_status: 404 receives HTML 404 body -> extracts responseBody without panic, json validation fails cleanly
    let yaml_e = format!(
        r#"
test: real_http.html_404_body
config:
  mock_strategy: disabled
  virtual_users: 1
scenario:
  - name: check_html_404
    protocol: http
    endpoint: "http://127.0.0.1:{port}/missing"
    method: GET
    headers:
      x-test-mode: html_404
    expected_status: 404
    extract:
      responseBody: response.body
      httpStatus: response.status
    validate:
      - json.errorCode == "ACCT_NOT_FOUND"
"#
    );
    let (_id_e, state_e, results_e) = execute_yaml(&yaml_e, store.clone()).await;
    assert!(matches!(state_e, RunState::Failed(_)));
    assert_eq!(
        results_e[0]
            .context_after
            .get("responseBody")
            .map(String::as_str),
        Some("<html><body>Not Found</body></html>")
    );
    assert!(matches!(results_e[0].status, StepStatus::Failed(_)));

    // Sub-case F1: retry_on: [503] with expected_status: [404] recovers from 503 -> 404 in 2 attempts
    captured.lock().await.clear();
    flaky_counter.store(0, Ordering::SeqCst);
    let yaml_f1 = format!(
        r#"
test: real_http.retry_on_503_then_404
config:
  mock_strategy: disabled
  virtual_users: 1
scenario:
  - name: resilient_lookup
    protocol: http
    endpoint: "http://127.0.0.1:{port}/api/v1/accounts"
    method: GET
    headers:
      x-test-mode: flaky_503_then_404
    expected_status: [404]
    retry:
      max_attempts: 3
      backoff: constant
      delay: 10ms
      retry_on: [503]
    validate:
      - json.errorCode == "ACCT_NOT_FOUND"
"#
    );
    let (_id_f1, state_f1, results_f1) = execute_yaml(&yaml_f1, store.clone()).await;
    assert_eq!(state_f1, RunState::Completed);
    assert_eq!(captured.lock().await.len(), 2);
    assert!(
        results_f1
            .iter()
            .any(|r| r.retry_attempt == 2 && r.status == StepStatus::Success)
    );

    // Sub-case F2: 400 is NOT in retry_on [503] -> fails immediately on attempt 1 (no extra retries)
    captured.lock().await.clear();
    let yaml_f2 = yaml_f1
        .replace(
            "real_http.retry_on_503_then_404",
            "real_http.no_retry_on_400",
        )
        .replace("x-test-mode: flaky_503_then_404", "x-test-mode: hard_400");
    let (_id_f2, state_f2, results_f2) = execute_yaml(&yaml_f2, store).await;
    assert!(matches!(state_f2, RunState::Failed(_)));
    assert_eq!(captured.lock().await.len(), 1);
    assert_eq!(results_f2.len(), 1);

    server_handle.abort();
}

#[tokio::test]
async fn test_real_grpc_proto_reflection_metadata_and_error_status() {
    use prost::Message;
    use prost_reflect::{DescriptorPool, DynamicMessage, MethodDescriptor, Value as ReflectValue};
    use std::collections::HashMap;
    use std::convert::Infallible;
    use std::future::Future;
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use tokio::net::TcpListener;
    use tonic::Status;
    use tonic::codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};

    let proto_dir = tempdir().unwrap();
    let proto_path = proto_dir.path().join("echo.proto");
    std::fs::write(
        &proto_path,
        r#"syntax = "proto3";
package atlasuri.test.v1;

service EchoService {
  rpc CheckOrder (CheckOrderRequest) returns (CheckOrderReply);
}

message CheckOrderRequest {
  string order_id = 1;
}

message CheckOrderReply {
  string order_id = 1;
  string status = 2;
  string shipping_address = 3;
}
"#,
    )
    .unwrap();

    let fds = protox::compile([&proto_path], [proto_dir.path()]).unwrap();
    let fds_bytes = fds.encode_to_vec();
    let pool = DescriptorPool::decode(fds_bytes.as_slice()).unwrap();
    let svc_desc = pool
        .get_service_by_name("atlasuri.test.v1.EchoService")
        .unwrap();
    let method_desc = svc_desc
        .methods()
        .find(|m| m.name() == "CheckOrder")
        .unwrap();

    #[derive(Clone)]
    struct TestCodec(MethodDescriptor);
    impl Codec for TestCodec {
        type Encode = DynamicMessage;
        type Decode = DynamicMessage;
        type Encoder = TestEnc;
        type Decoder = TestDec;
        fn encoder(&mut self) -> Self::Encoder {
            TestEnc
        }
        fn decoder(&mut self) -> Self::Decoder {
            TestDec(self.0.input())
        }
    }
    #[derive(Default)]
    struct TestEnc;
    impl Encoder for TestEnc {
        type Item = DynamicMessage;
        type Error = Status;
        fn encode(&mut self, item: Self::Item, dst: &mut EncodeBuf<'_>) -> Result<(), Self::Error> {
            item.encode(dst)
                .map_err(|e| Status::internal(e.to_string()))
        }
    }
    struct TestDec(prost_reflect::MessageDescriptor);
    impl Decoder for TestDec {
        type Item = DynamicMessage;
        type Error = Status;
        fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Self::Error> {
            DynamicMessage::decode(self.0.clone(), src)
                .map(Some)
                .map_err(|e| Status::internal(e.to_string()))
        }
    }

    type CapturedCalls = Arc<tokio::sync::Mutex<Vec<(String, HashMap<String, String>)>>>;
    let captured: CapturedCalls = Arc::new(tokio::sync::Mutex::new(Vec::new()));

    #[derive(Clone)]
    struct CheckOrderHandler {
        output_desc: prost_reflect::MessageDescriptor,
        captured: CapturedCalls,
    }

    impl tonic::server::UnaryService<DynamicMessage> for CheckOrderHandler {
        type Response = DynamicMessage;
        type Future =
            Pin<Box<dyn Future<Output = Result<tonic::Response<Self::Response>, Status>> + Send>>;

        fn call(&mut self, req: tonic::Request<DynamicMessage>) -> Self::Future {
            let output_desc = self.output_desc.clone();
            let captured = self.captured.clone();
            Box::pin(async move {
                let mut meta_map = HashMap::new();
                for kv in req.metadata().iter() {
                    if let tonic::metadata::KeyAndValueRef::Ascii(k, v) = kv
                        && let Ok(val) = v.to_str()
                    {
                        meta_map.insert(k.as_str().to_string(), val.to_string());
                    }
                }
                let msg = req.into_inner();
                let order_id = msg
                    .get_field_by_name("order_id")
                    .and_then(|v| v.as_str().map(str::to_string))
                    .unwrap_or_default();
                captured.lock().await.push((order_id.clone(), meta_map));

                if order_id == "999" {
                    return Err(Status::not_found("Order 999 missing"));
                }

                let mut reply = DynamicMessage::new(output_desc);
                reply.set_field_by_name("order_id", ReflectValue::String(order_id));
                reply.set_field_by_name("status", ReflectValue::String("SHIPPED".to_string()));
                reply.set_field_by_name(
                    "shipping_address",
                    ReflectValue::String("456 Oak Ave, Boston, MA 02101".to_string()),
                );
                Ok(tonic::Response::new(reply))
            })
        }
    }

    #[derive(Clone)]
    struct DynamicEchoService {
        method_desc: MethodDescriptor,
        captured: CapturedCalls,
    }

    impl tonic::server::NamedService for DynamicEchoService {
        const NAME: &'static str = "atlasuri.test.v1.EchoService";
    }

    impl tonic::codegen::Service<tonic::codegen::http::Request<tonic::body::BoxBody>>
        for DynamicEchoService
    {
        type Response = tonic::codegen::http::Response<tonic::body::BoxBody>;
        type Error = Infallible;
        type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(
            &mut self,
            req: tonic::codegen::http::Request<tonic::body::BoxBody>,
        ) -> Self::Future {
            let mut grpc = tonic::server::Grpc::new(TestCodec(self.method_desc.clone()));
            let handler = CheckOrderHandler {
                output_desc: self.method_desc.output(),
                captured: self.captured.clone(),
            };
            Box::pin(async move { Ok(grpc.unary(handler, req).await) })
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);

    let reflection_svc = tonic_reflection::server::Builder::configure()
        .register_encoded_file_descriptor_set(&fds_bytes)
        .build_v1()
        .unwrap();

    let echo_svc = DynamicEchoService {
        method_desc,
        captured: captured.clone(),
    };

    let server_handle = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(reflection_svc)
            .add_service(echo_svc)
            .serve_with_incoming(incoming)
            .await;
    });

    let (store, _tmp) = make_temp_store();
    let proto_str = proto_path.to_str().unwrap();

    // Sub-case A: Explicit .proto file + metadata redaction + context interpolation
    let yaml_proto = format!(
        r#"
test: real_grpc.proto_and_metadata
config:
  mock_strategy: disabled
  virtual_users: 1
scenario:
  - name: seed_order
    protocol: script
    script: |
      context.orderId = "00123";
  - name: call_grpc_proto
    protocol: grpc
    endpoint: "http://127.0.0.1:{port}"
    service: atlasuri.test.v1.EchoService/CheckOrder
    proto: "{proto_str}"
    metadata:
      authorization: "Bearer grpc-secret"
      x-trace-id: "tr-01"
    message:
      orderId: "${{$context.orderId}}"
    extract:
      shippingAddress: json.shippingAddress
      grpcStatus: response.status
    validate:
      - response.status == 0
      - json.orderId == "00123"
      - json.status == "SHIPPED"
"#
    );
    let (_id_a, state_a, results_a) = execute_yaml(&yaml_proto, store.clone()).await;
    assert_eq!(state_a, RunState::Completed);
    let grpc_step_a = results_a
        .iter()
        .find(|r| r.step_name == "call_grpc_proto")
        .unwrap();
    assert_eq!(grpc_step_a.status, StepStatus::Success);
    assert_eq!(
        grpc_step_a
            .context_after
            .get("shippingAddress")
            .map(String::as_str),
        Some("456 Oak Ave, Boston, MA 02101")
    );
    assert_eq!(
        grpc_step_a
            .request
            .as_ref()
            .unwrap()
            .headers
            .get("authorization")
            .map(String::as_str),
        Some("[REDACTED]")
    );

    // Sub-case B: gRPC Server Reflection (no proto or descriptor_set)
    let yaml_reflect = format!(
        r#"
test: real_grpc.server_reflection
config:
  mock_strategy: disabled
  virtual_users: 1
scenario:
  - name: call_grpc_reflect
    protocol: grpc
    endpoint: "http://127.0.0.1:{port}"
    service: atlasuri.test.v1.EchoService/CheckOrder
    message:
      orderId: "ord-77"
    extract:
      shippingAddress: json.shippingAddress
    validate:
      - response.status == 0
      - json.shippingAddress == "456 Oak Ave, Boston, MA 02101"
"#
    );
    let (_id_b, state_b, results_b) = execute_yaml(&yaml_reflect, store.clone()).await;
    assert_eq!(state_b, RunState::Completed);
    assert_eq!(results_b[0].status, StepStatus::Success);

    // Sub-case C: Non-zero gRPC error (NOT_FOUND = 5) fails by default
    let yaml_err = format!(
        r#"
test: real_grpc.not_found_fails_default
config:
  mock_strategy: disabled
  virtual_users: 1
scenario:
  - name: call_missing_order
    protocol: grpc
    endpoint: "http://127.0.0.1:{port}"
    service: atlasuri.test.v1.EchoService/CheckOrder
    message:
      orderId: "999"
"#
    );
    let (_id_c, state_c, results_c) = execute_yaml(&yaml_err, store.clone()).await;
    assert!(matches!(state_c, RunState::Failed(_)));
    match &results_c[0].status {
        StepStatus::Failed(msg) => assert!(msg.contains("gRPC Error 5")),
        other => panic!("Expected gRPC Error 5, got {other:?}"),
    }

    // Sub-case D: expected_status: 5 accepts gRPC NOT_FOUND
    let yaml_expected = format!(
        r#"
test: real_grpc.expected_not_found
config:
  mock_strategy: disabled
  virtual_users: 1
scenario:
  - name: call_missing_order_expected
    protocol: grpc
    endpoint: "http://127.0.0.1:{port}"
    service: atlasuri.test.v1.EchoService/CheckOrder
    message:
      orderId: "999"
    expected_status: 5
    validate:
      - response.status == 5
      - json.grpc_status == "NotFound"
"#
    );
    let (_id_d, state_d, results_d) = execute_yaml(&yaml_expected, store).await;
    assert_eq!(state_d, RunState::Completed);
    assert_eq!(results_d[0].status, StepStatus::Success);

    let wire = captured.lock().await;
    assert_eq!(wire.len(), 4);
    assert_eq!(wire[0].0, "00123");
    assert_eq!(
        wire[0].1.get("authorization").map(String::as_str),
        Some("Bearer grpc-secret")
    );
    assert_eq!(wire[1].0, "ord-77");
    assert_eq!(wire[2].0, "999");
    assert_eq!(wire[3].0, "999");

    server_handle.abort();
}

#[tokio::test]
#[allow(clippy::result_large_err)]
async fn test_real_grpc_streaming_config_defaults_cache_details_and_tls_validation() {
    use prost::Message;
    use prost_reflect::{DescriptorPool, DynamicMessage, MethodDescriptor, Value as ReflectValue};
    use std::collections::HashMap;
    use std::convert::Infallible;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::task::{Context, Poll};
    use tokio::net::TcpListener;
    use tonic::Status;
    use tonic::codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};

    #[derive(prost::Message)]
    struct TestGoogleRpcStatus {
        #[prost(int32, tag = "1")]
        code: i32,
        #[prost(string, tag = "2")]
        message: String,
        #[prost(message, repeated, tag = "3")]
        details: Vec<prost_reflect::prost_types::Any>,
    }

    let proto_dir = tempfile::tempdir().unwrap();
    let proto_path = proto_dir.path().join("stream_orders.proto");
    let desc_path = proto_dir.path().join("stream_orders.bin");

    std::fs::write(
        &proto_path,
        r#"
syntax = "proto3";
package atlasuri.test.v2;

service StreamService {
  rpc CheckOrder (OrderRequest) returns (OrderReply);
  rpc StreamOrderEvents (OrderRequest) returns (stream OrderEvent);
  rpc UploadEvents (stream OrderEvent) returns (OrderReply);
}

message OrderRequest {
  string order_id = 1;
}

message OrderReply {
  string order_id = 1;
  string status = 2;
}

message OrderEvent {
  string order_id = 1;
  string event_type = 2;
  int32 sequence = 3;
}

message OrderErrorDetail {
  string error_code = 1;
  bool retryable = 2;
}
"#,
    )
    .unwrap();

    let fds = protox::compile([&proto_path], [proto_dir.path()]).unwrap();
    let fds_bytes = fds.encode_to_vec();
    std::fs::write(&desc_path, &fds_bytes).unwrap();

    let pool = DescriptorPool::decode(fds_bytes.as_slice()).unwrap();
    let svc_desc = pool
        .get_service_by_name("atlasuri.test.v2.StreamService")
        .unwrap();
    let check_method = svc_desc
        .methods()
        .find(|m| m.name() == "CheckOrder")
        .unwrap();
    let stream_method = svc_desc
        .methods()
        .find(|m| m.name() == "StreamOrderEvents")
        .unwrap();
    let detail_desc = pool
        .get_message_by_name("atlasuri.test.v2.OrderErrorDetail")
        .unwrap();

    #[derive(Clone)]
    struct DynCodec(MethodDescriptor);
    impl Codec for DynCodec {
        type Encode = DynamicMessage;
        type Decode = DynamicMessage;
        type Encoder = DynEnc;
        type Decoder = DynDec;
        fn encoder(&mut self) -> Self::Encoder {
            DynEnc
        }
        fn decoder(&mut self) -> Self::Decoder {
            DynDec(self.0.input())
        }
    }
    #[derive(Default)]
    struct DynEnc;
    impl Encoder for DynEnc {
        type Item = DynamicMessage;
        type Error = Status;
        fn encode(&mut self, item: Self::Item, dst: &mut EncodeBuf<'_>) -> Result<(), Self::Error> {
            item.encode(dst)
                .map_err(|e| Status::internal(e.to_string()))
        }
    }
    struct DynDec(prost_reflect::MessageDescriptor);
    impl Decoder for DynDec {
        type Item = DynamicMessage;
        type Error = Status;
        fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Self::Error> {
            DynamicMessage::decode(self.0.clone(), src)
                .map(Some)
                .map_err(|e| Status::internal(e.to_string()))
        }
    }

    type WireLog = Arc<tokio::sync::Mutex<Vec<(String, HashMap<String, String>)>>>;
    let wire_log: WireLog = Arc::new(tokio::sync::Mutex::new(Vec::new()));

    #[derive(Clone)]
    struct UnaryOrderHandler {
        output_desc: prost_reflect::MessageDescriptor,
        detail_desc: prost_reflect::MessageDescriptor,
        wire_log: WireLog,
    }

    impl tonic::server::UnaryService<DynamicMessage> for UnaryOrderHandler {
        type Response = DynamicMessage;
        type Future =
            Pin<Box<dyn Future<Output = Result<tonic::Response<Self::Response>, Status>> + Send>>;

        fn call(&mut self, req: tonic::Request<DynamicMessage>) -> Self::Future {
            let output_desc = self.output_desc.clone();
            let detail_desc = self.detail_desc.clone();
            let wire_log = self.wire_log.clone();
            Box::pin(async move {
                let mut meta = HashMap::new();
                for kv in req.metadata().iter() {
                    if let tonic::metadata::KeyAndValueRef::Ascii(k, v) = kv
                        && let Ok(val) = v.to_str()
                    {
                        meta.insert(k.as_str().to_string(), val.to_string());
                    }
                }
                let msg = req.into_inner();
                let order_id = msg
                    .get_field_by_name("order_id")
                    .and_then(|v| v.as_str().map(str::to_string))
                    .unwrap_or_default();
                wire_log.lock().await.push((order_id.clone(), meta));

                if order_id == "detail-err" {
                    let mut detail_msg = DynamicMessage::new(detail_desc);
                    detail_msg.set_field_by_name(
                        "error_code",
                        ReflectValue::String("INSUFFICIENT_STOCK".to_string()),
                    );
                    detail_msg.set_field_by_name("retryable", ReflectValue::Bool(true));

                    let rpc_status = TestGoogleRpcStatus {
                        code: 9,
                        message: "Order cannot ship".to_string(),
                        details: vec![prost_reflect::prost_types::Any {
                            type_url: "type.googleapis.com/atlasuri.test.v2.OrderErrorDetail"
                                .to_string(),
                            value: detail_msg.encode_to_vec(),
                        }],
                    };
                    return Err(Status::with_details(
                        tonic::Code::FailedPrecondition,
                        "Order cannot ship",
                        rpc_status.encode_to_vec().into(),
                    ));
                }

                let mut reply = DynamicMessage::new(output_desc);
                reply.set_field_by_name("order_id", ReflectValue::String(order_id));
                reply.set_field_by_name("status", ReflectValue::String("READY".to_string()));
                Ok(tonic::Response::new(reply))
            })
        }
    }

    #[derive(Clone)]
    struct StreamEventsHandler {
        output_desc: prost_reflect::MessageDescriptor,
    }

    type OrderEventStream =
        Pin<Box<dyn tokio_stream::Stream<Item = Result<DynamicMessage, Status>> + Send>>;

    impl tonic::server::ServerStreamingService<DynamicMessage> for StreamEventsHandler {
        type Response = DynamicMessage;
        type ResponseStream = OrderEventStream;
        type Future = Pin<
            Box<dyn Future<Output = Result<tonic::Response<Self::ResponseStream>, Status>> + Send>,
        >;

        fn call(&mut self, req: tonic::Request<DynamicMessage>) -> Self::Future {
            let output_desc = self.output_desc.clone();
            Box::pin(async move {
                let order_id = req
                    .into_inner()
                    .get_field_by_name("order_id")
                    .and_then(|v| v.as_str().map(str::to_string))
                    .unwrap_or_default();

                let events = ["CREATED", "PAID", "SHIPPED"]
                    .into_iter()
                    .enumerate()
                    .map(move |(idx, ev)| {
                        let mut msg = DynamicMessage::new(output_desc.clone());
                        msg.set_field_by_name("order_id", ReflectValue::String(order_id.clone()));
                        msg.set_field_by_name("event_type", ReflectValue::String(ev.to_string()));
                        msg.set_field_by_name("sequence", ReflectValue::I32((idx + 1) as i32));
                        Ok(msg)
                    })
                    .collect::<Vec<_>>();

                let stream: OrderEventStream = Box::pin(tokio_stream::iter(events));
                Ok(tonic::Response::new(stream))
            })
        }
    }

    #[derive(Clone)]
    struct DynamicStreamService {
        check_method: MethodDescriptor,
        stream_method: MethodDescriptor,
        detail_desc: prost_reflect::MessageDescriptor,
        wire_log: WireLog,
    }

    impl tonic::server::NamedService for DynamicStreamService {
        const NAME: &'static str = "atlasuri.test.v2.StreamService";
    }

    impl tonic::codegen::Service<tonic::codegen::http::Request<tonic::body::BoxBody>>
        for DynamicStreamService
    {
        type Response = tonic::codegen::http::Response<tonic::body::BoxBody>;
        type Error = Infallible;
        type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(
            &mut self,
            req: tonic::codegen::http::Request<tonic::body::BoxBody>,
        ) -> Self::Future {
            let path = req.uri().path().to_string();
            if path.ends_with("/StreamOrderEvents") {
                let mut grpc = tonic::server::Grpc::new(DynCodec(self.stream_method.clone()));
                let handler = StreamEventsHandler {
                    output_desc: self.stream_method.output(),
                };
                Box::pin(async move { Ok(grpc.server_streaming(handler, req).await) })
            } else {
                let mut grpc = tonic::server::Grpc::new(DynCodec(self.check_method.clone()));
                let handler = UnaryOrderHandler {
                    output_desc: self.check_method.output(),
                    detail_desc: self.detail_desc.clone(),
                    wire_log: self.wire_log.clone(),
                };
                Box::pin(async move { Ok(grpc.unary(handler, req).await) })
            }
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);

    let svc = DynamicStreamService {
        check_method,
        stream_method,
        detail_desc,
        wire_log: wire_log.clone(),
    };
    let server_handle = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(svc)
            .serve_with_incoming(incoming)
            .await;
    });

    let (store, _tmp) = make_temp_store();
    let proto_str = proto_path.to_str().unwrap();
    let desc_str = desc_path.to_str().unwrap();

    // Sub-case A: config.grpc defaults (endpoint + descriptor_set + metadata merge) & DescriptorPool cache reuse across a loop
    let yaml_defaults_loop = format!(
        r#"
test: real_grpc.config_defaults_and_cache
config:
  mock_strategy: disabled
  virtual_users: 1
  grpc:
    endpoint: "http://127.0.0.1:{port}"
    descriptor_set: "{desc_str}"
    metadata:
      x-global-client: "atlasuri-suite"
      authorization: "Bearer default-secret"
scenario:
  - name: seed_orders
    protocol: script
    script: |
      context.order_ids = ["A1", "B2", "C3"];

  - name: check_order_loop
    loop:
      over: current_order
      from: "${{$context.order_ids}}"
    do:
      - name: call_check
        protocol: grpc
        service: atlasuri.test.v2.StreamService/CheckOrder
        metadata:
          authorization: "Bearer step-secret"
        message:
          orderId: "${{$current_order}}"
        validate:
          - response.status == 0
          - json.status == "READY"
"#
    );

    let (_id_a1, state_a1, results_a1) = execute_yaml(&yaml_defaults_loop, store.clone()).await;
    assert_eq!(state_a1, RunState::Completed);
    assert!(results_a1.iter().all(|r| r.status == StepStatus::Success));
    let cache_after_first = atlasuri::engine::grpc::descriptor_cache_len();
    assert!(cache_after_first >= 1);

    // Delete descriptor file on disk; second run (and Sub-case C) must succeed solely from DESCRIPTOR_CACHE.
    std::fs::remove_file(&desc_path).unwrap();

    let (_id_a2, state_a2, _) = execute_yaml(&yaml_defaults_loop, store.clone()).await;
    assert_eq!(state_a2, RunState::Completed);

    {
        let log = wire_log.lock().await;
        assert_eq!(log.len(), 6);
        assert_eq!(log[0].0, "A1");
        assert_eq!(
            log[0].1.get("x-global-client").map(String::as_str),
            Some("atlasuri-suite")
        );
        assert_eq!(
            log[0].1.get("authorization").map(String::as_str),
            Some("Bearer step-secret")
        );
    }

    // Check redaction in request trace of step-level metadata override
    let call_check_trace = results_a1
        .iter()
        .find(|r| r.step_name == "call_check")
        .unwrap();
    assert_eq!(
        call_check_trace
            .request
            .as_ref()
            .unwrap()
            .headers
            .get("authorization")
            .map(String::as_str),
        Some("[REDACTED]")
    );

    // Sub-case B: Server-streaming (`grpc.server_streaming`), `grpc.server_streaming` on unary mismatch, & unsupported client-streaming
    let yaml_stream = format!(
        r#"
test: real_grpc.server_streaming
config:
  mock_strategy: disabled
  virtual_users: 1
  grpc:
    endpoint: "http://127.0.0.1:{port}"
    proto: "{proto_str}"
scenario:
  - name: stream_events
    protocol: grpc.server_streaming
    service: atlasuri.test.v2.StreamService/StreamOrderEvents
    message:
      orderId: "ORD-STREAM-77"
    extract:
      eventCount: json.count
      thirdEvent: json.messages[2].eventType
    validate:
      - response.status == 0
      - json.count == 3
      - json.messages[0].eventType == "CREATED"
      - json.messages[1].sequence == 2
      - json.messages[2].eventType == "SHIPPED"
"#
    );
    let (_id_b, state_b, results_b) = execute_yaml(&yaml_stream, store.clone()).await;
    assert_eq!(state_b, RunState::Completed);
    assert_eq!(results_b[0].status, StepStatus::Success);
    assert_eq!(
        results_b[0]
            .context_after
            .get("eventCount")
            .map(String::as_str),
        Some("3")
    );
    assert_eq!(
        results_b[0]
            .context_after
            .get("thirdEvent")
            .map(String::as_str),
        Some("SHIPPED")
    );

    // Sub-case B2: Client-streaming RPC must fail loudly
    let yaml_client_stream = format!(
        r#"
test: real_grpc.client_stream_unsupported
config:
  mock_strategy: disabled
  virtual_users: 1
  grpc:
    endpoint: "http://127.0.0.1:{port}"
    proto: "{proto_str}"
scenario:
  - name: upload_events
    protocol: grpc
    service: atlasuri.test.v2.StreamService/UploadEvents
    message:
      orderId: "ORD-1"
"#
    );
    let (_id_cs, state_cs, results_cs) = execute_yaml(&yaml_client_stream, store.clone()).await;
    assert!(matches!(state_cs, RunState::Failed(_)));
    match &results_cs[0].status {
        StepStatus::Failed(msg) => assert!(
            msg.contains("Client-streaming and bidirectional gRPC RPCs are not yet supported"),
            "Unexpected error: {msg}"
        ),
        other => panic!("Expected explicit client-streaming error, got {other:?}"),
    }

    // Sub-case C: Rich error details (`grpc-status-details-bin`) decoded into `json.details`
    let yaml_details = format!(
        r#"
test: real_grpc.status_details_bin
config:
  mock_strategy: disabled
  virtual_users: 1
  grpc:
    endpoint: "http://127.0.0.1:{port}"
    descriptor_set: "{desc_str}"
scenario:
  - name: check_detail_err
    protocol: grpc
    service: atlasuri.test.v2.StreamService/CheckOrder
    message:
      orderId: "detail-err"
    expected_status: 9
    extract:
      errCode: json.details[0].errorCode
    validate:
      - response.status == 9
      - json.grpc_status == "FailedPrecondition"
      - json.details[0].errorCode == "INSUFFICIENT_STOCK"
      - json.details[0].retryable == true
      - json.details[0]["@type"] == "type.googleapis.com/atlasuri.test.v2.OrderErrorDetail"
"#
    );
    let (_id_c, state_c, results_c) = execute_yaml(&yaml_details, store.clone()).await;
    assert_eq!(state_c, RunState::Completed);
    assert_eq!(results_c[0].status, StepStatus::Success);
    assert_eq!(
        results_c[0]
            .context_after
            .get("errCode")
            .map(String::as_str),
        Some("INSUFFICIENT_STOCK")
    );

    // Sub-case D: Invalid TLS / partial mTLS configuration must fail loudly
    let yaml_bad_ca = format!(
        r#"
test: real_grpc.bad_ca
config:
  mock_strategy: disabled
  virtual_users: 1
scenario:
  - name: missing_ca
    protocol: grpc
    endpoint: "https://127.0.0.1:{port}"
    service: atlasuri.test.v2.StreamService/CheckOrder
    descriptor_set: "{desc_str}"
    tls:
      ca_cert: "/nonexistent/path/ca.pem"
    message:
      orderId: "1"
"#
    );
    let (_id_d1, state_d1, results_d1) = execute_yaml(&yaml_bad_ca, store.clone()).await;
    assert!(matches!(state_d1, RunState::Failed(_)));
    match &results_d1[0].status {
        StepStatus::Failed(msg) => {
            assert!(msg.contains("Failed to read gRPC tls.ca_cert"), "{msg}")
        }
        other => panic!("Expected tls.ca_cert read failure, got {other:?}"),
    }

    let yaml_partial_mtls = format!(
        r#"
test: real_grpc.partial_mtls
config:
  mock_strategy: disabled
  virtual_users: 1
scenario:
  - name: half_mtls
    protocol: grpc
    endpoint: "https://127.0.0.1:{port}"
    service: atlasuri.test.v2.StreamService/CheckOrder
    descriptor_set: "{desc_str}"
    tls:
      client_cert: "{proto_str}"
    message:
      orderId: "1"
"#
    );
    let (_id_d2, state_d2, results_d2) = execute_yaml(&yaml_partial_mtls, store).await;
    assert!(matches!(state_d2, RunState::Failed(_)));
    match &results_d2[0].status {
        StepStatus::Failed(msg) => assert!(
            msg.contains("gRPC mTLS requires both tls.client_cert and tls.client_key"),
            "{msg}"
        ),
        other => panic!("Expected partial mTLS failure, got {other:?}"),
    }

    server_handle.abort();
}

#[tokio::test]
#[allow(clippy::result_large_err)]
async fn real_grpc_preserve_proto_field_names_unary_streaming_and_details() {
    use prost::Message;
    use prost_reflect::{DescriptorPool, DynamicMessage, MethodDescriptor, Value as ReflectValue};
    use std::convert::Infallible;
    use std::future::Future;
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use tokio::net::TcpListener;
    use tonic::Status;
    use tonic::codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};

    #[derive(prost::Message)]
    struct RpcStatusWire {
        #[prost(int32, tag = "1")]
        code: i32,
        #[prost(string, tag = "2")]
        message: String,
        #[prost(message, repeated, tag = "3")]
        details: Vec<prost_reflect::prost_types::Any>,
    }

    let proto_dir = tempdir().unwrap();
    let proto_path = proto_dir.path().join("snake_case.proto");
    std::fs::write(
        &proto_path,
        r#"syntax = "proto3";
package atlasuri.test.v48;

service SnakeService {
  rpc CheckOrder (OrderReq) returns (OrderResp);
  rpc StreamOrderEvents (OrderReq) returns (stream OrderEvent);
}

message OrderReq {
  string order_id = 1;
}

message ShippingInfo {
  string postal_code = 1;
  string city_name = 2;
}

message LineItem {
  string sku_code = 1;
  int64 unit_price = 2;
}

message OrderResp {
  string order_id = 1;
  string f_string = 2;
  ShippingInfo shipping_info = 3;
  repeated LineItem line_items = 4;
}

message OrderEvent {
  string event_id = 1;
  string event_type = 2;
}

message OrderFieldError {
  string field_name = 1;
  string error_code = 2;
}
"#,
    )
    .unwrap();

    let fds = protox::compile([&proto_path], [proto_dir.path()]).unwrap();
    let fds_bytes = fds.encode_to_vec();
    let pool = DescriptorPool::decode(fds_bytes.as_slice()).unwrap();
    let svc_desc = pool
        .get_service_by_name("atlasuri.test.v48.SnakeService")
        .unwrap();
    let check_method = svc_desc
        .methods()
        .find(|m| m.name() == "CheckOrder")
        .unwrap();
    let stream_method = svc_desc
        .methods()
        .find(|m| m.name() == "StreamOrderEvents")
        .unwrap();
    let shipping_desc = pool
        .get_message_by_name("atlasuri.test.v48.ShippingInfo")
        .unwrap();
    let item_desc = pool
        .get_message_by_name("atlasuri.test.v48.LineItem")
        .unwrap();
    let detail_desc = pool
        .get_message_by_name("atlasuri.test.v48.OrderFieldError")
        .unwrap();

    #[derive(Clone)]
    struct WireCodec(MethodDescriptor);
    impl Codec for WireCodec {
        type Encode = DynamicMessage;
        type Decode = DynamicMessage;
        type Encoder = WireEnc;
        type Decoder = WireDec;
        fn encoder(&mut self) -> Self::Encoder {
            WireEnc
        }
        fn decoder(&mut self) -> Self::Decoder {
            WireDec(self.0.input())
        }
    }
    #[derive(Default)]
    struct WireEnc;
    impl Encoder for WireEnc {
        type Item = DynamicMessage;
        type Error = Status;
        fn encode(&mut self, item: Self::Item, dst: &mut EncodeBuf<'_>) -> Result<(), Self::Error> {
            item.encode(dst)
                .map_err(|e| Status::internal(e.to_string()))
        }
    }
    struct WireDec(prost_reflect::MessageDescriptor);
    impl Decoder for WireDec {
        type Item = DynamicMessage;
        type Error = Status;
        fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Self::Error> {
            DynamicMessage::decode(self.0.clone(), src)
                .map(Some)
                .map_err(|e| Status::internal(e.to_string()))
        }
    }

    #[derive(Clone)]
    struct UnaryHandler {
        output_desc: prost_reflect::MessageDescriptor,
        shipping_desc: prost_reflect::MessageDescriptor,
        item_desc: prost_reflect::MessageDescriptor,
        detail_desc: prost_reflect::MessageDescriptor,
    }

    impl tonic::server::UnaryService<DynamicMessage> for UnaryHandler {
        type Response = DynamicMessage;
        type Future =
            Pin<Box<dyn Future<Output = Result<tonic::Response<Self::Response>, Status>> + Send>>;

        fn call(&mut self, req: tonic::Request<DynamicMessage>) -> Self::Future {
            let output_desc = self.output_desc.clone();
            let shipping_desc = self.shipping_desc.clone();
            let item_desc = self.item_desc.clone();
            let detail_desc = self.detail_desc.clone();
            Box::pin(async move {
                let order_id = req
                    .into_inner()
                    .get_field_by_name("order_id")
                    .and_then(|v| v.as_str().map(str::to_string))
                    .unwrap_or_default();

                if order_id == "bad-postal" {
                    let mut detail = DynamicMessage::new(detail_desc);
                    detail.set_field_by_name(
                        "field_name",
                        ReflectValue::String("shipping_info".to_string()),
                    );
                    detail.set_field_by_name(
                        "error_code",
                        ReflectValue::String("BAD_POSTAL_CODE".to_string()),
                    );
                    let rpc_status = RpcStatusWire {
                        code: tonic::Code::InvalidArgument as i32,
                        message: "Invalid postal code".to_string(),
                        details: vec![prost_reflect::prost_types::Any {
                            type_url: "type.googleapis.com/atlasuri.test.v48.OrderFieldError"
                                .to_string(),
                            value: detail.encode_to_vec(),
                        }],
                    };
                    return Err(Status::with_details(
                        tonic::Code::InvalidArgument,
                        "Invalid postal code",
                        rpc_status.encode_to_vec().into(),
                    ));
                }

                let mut shipping = DynamicMessage::new(shipping_desc);
                shipping.set_field_by_name(
                    "postal_code",
                    ReflectValue::String("02101".to_string()),
                );
                shipping.set_field_by_name(
                    "city_name",
                    ReflectValue::String("Boston 東京".to_string()),
                );

                let mut item = DynamicMessage::new(item_desc);
                item.set_field_by_name("sku_code", ReflectValue::String("SKU-48".to_string()));
                item.set_field_by_name("unit_price", ReflectValue::I64(1999));

                let mut reply = DynamicMessage::new(output_desc);
                reply.set_field_by_name("order_id", ReflectValue::String(order_id));
                reply.set_field_by_name(
                    "f_string",
                    ReflectValue::String("snake-value".to_string()),
                );
                reply.set_field_by_name("shipping_info", ReflectValue::Message(shipping));
                reply.set_field_by_name(
                    "line_items",
                    ReflectValue::List(vec![ReflectValue::Message(item)]),
                );
                Ok(tonic::Response::new(reply))
            })
        }
    }

    #[derive(Clone)]
    struct StreamHandler {
        output_desc: prost_reflect::MessageDescriptor,
    }
    type EventStream =
        Pin<Box<dyn tokio_stream::Stream<Item = Result<DynamicMessage, Status>> + Send>>;

    impl tonic::server::ServerStreamingService<DynamicMessage> for StreamHandler {
        type Response = DynamicMessage;
        type ResponseStream = EventStream;
        type Future = Pin<
            Box<dyn Future<Output = Result<tonic::Response<Self::ResponseStream>, Status>> + Send>,
        >;

        fn call(&mut self, _req: tonic::Request<DynamicMessage>) -> Self::Future {
            let output_desc = self.output_desc.clone();
            Box::pin(async move {
                let events = ["CREATED", "DISPATCHED"]
                    .into_iter()
                    .enumerate()
                    .map(move |(idx, ev)| {
                        let mut msg = DynamicMessage::new(output_desc.clone());
                        msg.set_field_by_name(
                            "event_id",
                            ReflectValue::String(format!("ev-{}", idx + 1)),
                        );
                        msg.set_field_by_name("event_type", ReflectValue::String(ev.to_string()));
                        Ok(msg)
                    })
                    .collect::<Vec<_>>();
                Ok(tonic::Response::new(Box::pin(tokio_stream::iter(events)) as EventStream))
            })
        }
    }

    #[derive(Clone)]
    struct SnakeSvc {
        check_method: MethodDescriptor,
        stream_method: MethodDescriptor,
        shipping_desc: prost_reflect::MessageDescriptor,
        item_desc: prost_reflect::MessageDescriptor,
        detail_desc: prost_reflect::MessageDescriptor,
    }

    impl tonic::server::NamedService for SnakeSvc {
        const NAME: &'static str = "atlasuri.test.v48.SnakeService";
    }

    impl tonic::codegen::Service<tonic::codegen::http::Request<tonic::body::BoxBody>> for SnakeSvc {
        type Response = tonic::codegen::http::Response<tonic::body::BoxBody>;
        type Error = Infallible;
        type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(
            &mut self,
            req: tonic::codegen::http::Request<tonic::body::BoxBody>,
        ) -> Self::Future {
            let path = req.uri().path().to_string();
            if path.ends_with("/StreamOrderEvents") {
                let mut grpc = tonic::server::Grpc::new(WireCodec(self.stream_method.clone()));
                let handler = StreamHandler {
                    output_desc: self.stream_method.output(),
                };
                Box::pin(async move { Ok(grpc.server_streaming(handler, req).await) })
            } else {
                let mut grpc = tonic::server::Grpc::new(WireCodec(self.check_method.clone()));
                let handler = UnaryHandler {
                    output_desc: self.check_method.output(),
                    shipping_desc: self.shipping_desc.clone(),
                    item_desc: self.item_desc.clone(),
                    detail_desc: self.detail_desc.clone(),
                };
                Box::pin(async move { Ok(grpc.unary(handler, req).await) })
            }
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
    let svc = SnakeSvc {
        check_method,
        stream_method,
        shipping_desc,
        item_desc,
        detail_desc,
    };
    let server_handle = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(svc)
            .serve_with_incoming(incoming)
            .await;
    });

    let (store, _tmp) = make_temp_store();
    let proto_str = proto_path.to_str().unwrap();

    // 1. Default omitted => camelCase preserved for backwards compatibility
    let yaml_default = format!(
        r#"
test: real_grpc.camel_default
config:
  mock_strategy: disabled
  virtual_users: 1
  grpc:
    endpoint: "http://127.0.0.1:{port}"
    proto: "{proto_str}"
scenario:
  - name: call_unary
    protocol: grpc
    service: atlasuri.test.v48.SnakeService/CheckOrder
    message:
      order_id: "00123"
    validate:
      - response.status == 0
      - json.orderId == "00123"
      - json.fString == "snake-value"
      - json.shippingInfo.postalCode == "02101"
      - json.lineItems[0].unitPrice == "1999"
"#
    );
    let (_id_def, state_def, results_def) = execute_yaml(&yaml_default, store.clone()).await;
    assert_eq!(state_def, RunState::Completed);
    assert_eq!(results_def[0].status, StepStatus::Success);

    // 2. preserve_proto_field_names: true => unary, nested, repeated, server-streaming, and error details use .proto names
    let yaml_preserve = format!(
        r#"
test: real_grpc.preserve_proto_field_names
config:
  mock_strategy: disabled
  virtual_users: 1
  grpc:
    endpoint: "http://127.0.0.1:{port}"
    proto: "{proto_str}"
    preserve_proto_field_names: true
scenario:
  - name: call_unary_snake
    protocol: grpc
    service: atlasuri.test.v48.SnakeService/CheckOrder
    message:
      order_id: "00456"
    extract:
      postal: json.shipping_info.postal_code
      f_str: json.f_string
    validate:
      - response.status == 0
      - json.order_id == "00456"
      - json.f_string == "snake-value"
      - json.shipping_info.postal_code == "02101"
      - json.shipping_info.city_name == "Boston 東京"
      - json.line_items[0].sku_code == "SKU-48"
      - json.line_items[0].unit_price == "1999"
  - name: stream_snake
    protocol: grpc.server_streaming
    service: atlasuri.test.v48.SnakeService/StreamOrderEvents
    message:
      order_id: "00456"
    validate:
      - response.status == 0
      - json.count == 2
      - json.messages[0].event_id == "ev-1"
      - json.messages[1].event_type == "DISPATCHED"
  - name: error_details_snake
    protocol: grpc
    service: atlasuri.test.v48.SnakeService/CheckOrder
    message:
      order_id: "bad-postal"
    expected_status: 3
    validate:
      - response.status == 3
      - json.details[0].field_name == "shipping_info"
      - json.details[0].error_code == "BAD_POSTAL_CODE"
"#
    );
    let (_id_ok, state_ok, results_ok) = execute_yaml(&yaml_preserve, store.clone()).await;
    assert_eq!(state_ok, RunState::Completed);
    assert_eq!(results_ok.len(), 3);
    assert!(results_ok.iter().all(|r| r.status == StepStatus::Success));
    assert_eq!(
        results_ok[0].context_after.get("postal").map(String::as_str),
        Some("02101")
    );
    assert_eq!(
        results_ok[0].context_after.get("f_str").map(String::as_str),
        Some("snake-value")
    );

    // 3. Negative: when preserve_proto_field_names: true, camelCase assertions must fail loudly
    let yaml_camel_fails = format!(
        r#"
test: real_grpc.preserve_rejects_camel
config:
  mock_strategy: disabled
  virtual_users: 1
  grpc:
    endpoint: "http://127.0.0.1:{port}"
    proto: "{proto_str}"
    preserve_proto_field_names: true
scenario:
  - name: expect_camel_must_fail
    protocol: grpc
    service: atlasuri.test.v48.SnakeService/CheckOrder
    message:
      order_id: "00456"
    validate:
      - json.fString == "snake-value"
"#
    );
    let (_id_neg, state_neg, results_neg) = execute_yaml(&yaml_camel_fails, store).await;
    assert!(matches!(state_neg, RunState::Failed(_)));
    assert!(matches!(results_neg[0].status, StepStatus::Failed(_)));

    server_handle.abort();
}

#[tokio::test]
#[allow(clippy::result_large_err)]
async fn test_real_opentelemetry_traceparent_propagation_http_and_grpc() {
    use prost::Message;
    use prost_reflect::{DescriptorPool, DynamicMessage, MethodDescriptor, Value as ReflectValue};
    use std::collections::HashMap;
    use std::convert::Infallible;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::task::{Context, Poll};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tonic::Status;
    use tonic::codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};

    atlasuri::telemetry::init_test_telemetry();

    // 1. Start minimal HTTP/1.1 server capturing incoming headers
    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_port = http_listener.local_addr().unwrap().port();
    let http_headers_log: Arc<tokio::sync::Mutex<Vec<HashMap<String, String>>>> =
        Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let http_log_clone = http_headers_log.clone();
    let http_handle = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = http_listener.accept().await else {
                break;
            };
            let log = http_log_clone.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 8192];
                if let Ok(n) = sock.read(&mut buf).await
                    && n > 0
                {
                    let req_str = String::from_utf8_lossy(&buf[..n]);
                    let mut hdrs = HashMap::new();
                    for line in req_str.lines().skip(1) {
                        if line.trim().is_empty() {
                            break;
                        }
                        if let Some((k, v)) = line.split_once(':') {
                            hdrs.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
                        }
                    }
                    log.lock().await.push(hdrs);
                    let resp = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"ok\":true}";
                    let _ = sock.write_all(resp.as_bytes()).await;
                }
            });
        }
    });

    // 2. Start minimal Tonic gRPC server capturing incoming metadata
    let proto_dir = tempfile::tempdir().unwrap();
    let proto_path = proto_dir.path().join("trace_echo.proto");
    std::fs::write(
        &proto_path,
        r#"
syntax = "proto3";
package atlasuri.trace.v1;

service TraceEcho {
  rpc Ping (PingReq) returns (PingResp);
}

message PingReq { string msg = 1; }
message PingResp { string reply = 1; }
"#,
    )
    .unwrap();
    let fds = protox::compile([&proto_path], [proto_dir.path()]).unwrap();
    let fds_bytes = fds.encode_to_vec();
    let pool = DescriptorPool::decode(fds_bytes.as_slice()).unwrap();
    let method_desc = pool
        .get_service_by_name("atlasuri.trace.v1.TraceEcho")
        .unwrap()
        .methods()
        .find(|m| m.name() == "Ping")
        .unwrap();

    #[derive(Clone)]
    struct TraceCodec(MethodDescriptor);
    impl Codec for TraceCodec {
        type Encode = DynamicMessage;
        type Decode = DynamicMessage;
        type Encoder = TraceEnc;
        type Decoder = TraceDec;
        fn encoder(&mut self) -> Self::Encoder {
            TraceEnc
        }
        fn decoder(&mut self) -> Self::Decoder {
            TraceDec(self.0.input())
        }
    }
    #[derive(Default)]
    struct TraceEnc;
    impl Encoder for TraceEnc {
        type Item = DynamicMessage;
        type Error = Status;
        fn encode(&mut self, item: Self::Item, dst: &mut EncodeBuf<'_>) -> Result<(), Self::Error> {
            item.encode(dst)
                .map_err(|e| Status::internal(e.to_string()))
        }
    }
    struct TraceDec(prost_reflect::MessageDescriptor);
    impl Decoder for TraceDec {
        type Item = DynamicMessage;
        type Error = Status;
        fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Self::Error> {
            DynamicMessage::decode(self.0.clone(), src)
                .map(Some)
                .map_err(|e| Status::internal(e.to_string()))
        }
    }

    let grpc_meta_log: Arc<tokio::sync::Mutex<Vec<HashMap<String, String>>>> =
        Arc::new(tokio::sync::Mutex::new(Vec::new()));

    #[derive(Clone)]
    struct PingHandler {
        output_desc: prost_reflect::MessageDescriptor,
        meta_log: Arc<tokio::sync::Mutex<Vec<HashMap<String, String>>>>,
    }
    impl tonic::server::UnaryService<DynamicMessage> for PingHandler {
        type Response = DynamicMessage;
        type Future =
            Pin<Box<dyn Future<Output = Result<tonic::Response<Self::Response>, Status>> + Send>>;
        fn call(&mut self, req: tonic::Request<DynamicMessage>) -> Self::Future {
            let output_desc = self.output_desc.clone();
            let meta_log = self.meta_log.clone();
            Box::pin(async move {
                let mut hdrs = HashMap::new();
                for kv in req.metadata().iter() {
                    if let tonic::metadata::KeyAndValueRef::Ascii(k, v) = kv
                        && let Ok(val) = v.to_str()
                    {
                        hdrs.insert(k.as_str().to_string(), val.to_string());
                    }
                }
                meta_log.lock().await.push(hdrs);
                let mut reply = DynamicMessage::new(output_desc);
                reply.set_field_by_name("reply", ReflectValue::String("pong".to_string()));
                Ok(tonic::Response::new(reply))
            })
        }
    }

    #[derive(Clone)]
    struct TraceEchoService {
        method_desc: MethodDescriptor,
        meta_log: Arc<tokio::sync::Mutex<Vec<HashMap<String, String>>>>,
    }
    impl tonic::server::NamedService for TraceEchoService {
        const NAME: &'static str = "atlasuri.trace.v1.TraceEcho";
    }
    impl tonic::codegen::Service<tonic::codegen::http::Request<tonic::body::BoxBody>>
        for TraceEchoService
    {
        type Response = tonic::codegen::http::Response<tonic::body::BoxBody>;
        type Error = Infallible;
        type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;
        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
        fn call(
            &mut self,
            req: tonic::codegen::http::Request<tonic::body::BoxBody>,
        ) -> Self::Future {
            let mut grpc = tonic::server::Grpc::new(TraceCodec(self.method_desc.clone()));
            let handler = PingHandler {
                output_desc: self.method_desc.output(),
                meta_log: self.meta_log.clone(),
            };
            Box::pin(async move { Ok(grpc.unary(handler, req).await) })
        }
    }

    let grpc_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc_port = grpc_listener.local_addr().unwrap().port();
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(grpc_listener);
    let svc = TraceEchoService {
        method_desc,
        meta_log: grpc_meta_log.clone(),
    };
    let grpc_handle = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(svc)
            .serve_with_incoming(incoming)
            .await;
    });

    let proto_str = proto_path.to_str().unwrap();
    let explicit_tp = "00-11111111111111111111111111111111-2222222222222222-01";
    let yaml = format!(
        r#"
test: real_otel.traceparent_propagation
config:
  mock_strategy: disabled
  virtual_users: 1
scenario:
  - name: http_auto_trace
    protocol: http
    endpoint: "http://127.0.0.1:{http_port}/auto"
    method: GET
    validate:
      - response.status == 200
  - name: http_explicit_trace
    protocol: http
    endpoint: "http://127.0.0.1:{http_port}/explicit"
    method: GET
    headers:
      traceparent: "{explicit_tp}"
    validate:
      - response.status == 200
  - name: grpc_auto_trace
    protocol: grpc
    endpoint: "http://127.0.0.1:{grpc_port}"
    service: atlasuri.trace.v1.TraceEcho/Ping
    proto: "{proto_str}"
    message:
      msg: "hello"
    validate:
      - response.status == 0
      - json.reply == "pong"
"#
    );

    let (store, _tmp) = make_temp_store();
    let (_run_id, state, results) = execute_yaml(&yaml, store).await;
    assert_eq!(state, RunState::Completed);
    assert_eq!(results.len(), 3);
    assert!(results.iter().all(|r| r.status == StepStatus::Success));

    let http_hdrs = http_headers_log.lock().await;
    assert_eq!(http_hdrs.len(), 2);
    let auto_http_tp = http_hdrs[0]
        .get("traceparent")
        .expect("HTTP step must inject W3C traceparent by default");
    let http_parts: Vec<&str> = auto_http_tp.split('-').collect();
    assert_eq!(http_parts.len(), 4);
    assert_eq!(http_parts[0], "00");
    assert_eq!(http_parts[1].len(), 32);

    assert_eq!(
        http_hdrs[1].get("traceparent").map(String::as_str),
        Some(explicit_tp),
        "Explicit user traceparent header must not be overwritten"
    );

    let grpc_hdrs = grpc_meta_log.lock().await;
    assert_eq!(grpc_hdrs.len(), 1);
    let auto_grpc_tp = grpc_hdrs[0]
        .get("traceparent")
        .expect("gRPC step must inject W3C traceparent by default");
    let grpc_parts: Vec<&str> = auto_grpc_tp.split('-').collect();
    assert_eq!(grpc_parts.len(), 4);
    assert_eq!(
        grpc_parts[1], http_parts[1],
        "HTTP and gRPC steps in the same RunManager run must share the same OTel trace_id"
    );
    assert_ne!(
        grpc_parts[2], http_parts[2],
        "Distinct protocol spans must have distinct span_ids"
    );

    http_handle.abort();
    grpc_handle.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_real_ldap_search_authenticate_noop_and_error_codes() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    fn ber_len(len: usize) -> Vec<u8> {
        if len < 128 {
            vec![len as u8]
        } else if len < 256 {
            vec![0x81, len as u8]
        } else {
            vec![0x82, (len >> 8) as u8, (len & 0xff) as u8]
        }
    }

    fn ber_tlv(tag: u8, payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(1 + 3 + payload.len());
        out.push(tag);
        out.extend_from_slice(&ber_len(payload.len()));
        out.extend_from_slice(payload);
        out
    }

    fn ber_octet(s: &str) -> Vec<u8> {
        ber_tlv(0x04, s.as_bytes())
    }

    fn ber_enum(val: u8) -> Vec<u8> {
        ber_tlv(0x0A, &[val])
    }

    fn parse_tlv(input: &[u8]) -> Option<(u8, &[u8], &[u8])> {
        if input.len() < 2 {
            return None;
        }
        let tag = input[0];
        let (len, hdr_len) = if input[1] & 0x80 == 0 {
            (input[1] as usize, 2)
        } else {
            let num_octets = (input[1] & 0x7f) as usize;
            if input.len() < 2 + num_octets {
                return None;
            }
            let mut l = 0usize;
            for &b in &input[2..2 + num_octets] {
                l = (l << 8) | (b as usize);
            }
            (l, 2 + num_octets)
        };
        if input.len() < hdr_len + len {
            return None;
        }
        Some((tag, &input[hdr_len..hdr_len + len], &input[hdr_len + len..]))
    }

    fn wrap_ldap_msg(msg_id_bytes: &[u8], op_tag: u8, op_payload: &[u8]) -> Vec<u8> {
        let mut inner = Vec::new();
        inner.extend_from_slice(&ber_tlv(0x02, msg_id_bytes));
        inner.extend_from_slice(&ber_tlv(op_tag, op_payload));
        ber_tlv(0x30, &inner)
    }

    fn ldap_result_payload(rc: u8, msg: &str) -> Vec<u8> {
        let mut p = Vec::new();
        p.extend_from_slice(&ber_enum(rc));
        p.extend_from_slice(&ber_octet(""));
        p.extend_from_slice(&ber_octet(msg));
        p
    }

    fn search_entry_payload(dn: &str, attrs: &[(&str, &[&str])]) -> Vec<u8> {
        let mut attr_seq = Vec::new();
        for (name, vals) in attrs {
            let mut val_set = Vec::new();
            for v in *vals {
                val_set.extend_from_slice(&ber_octet(v));
            }
            let mut partial = Vec::new();
            partial.extend_from_slice(&ber_octet(name));
            partial.extend_from_slice(&ber_tlv(0x31, &val_set));
            attr_seq.extend_from_slice(&ber_tlv(0x30, &partial));
        }
        let mut p = Vec::new();
        p.extend_from_slice(&ber_octet(dn));
        p.extend_from_slice(&ber_tlv(0x30, &attr_seq));
        p
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ldap_sockets = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let accepted = ldap_sockets.clone();
    let port = listener.local_addr().unwrap().port();
    let server_handle = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            accepted.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                loop {
                    while let Some((outer_tag, msg_body, rest)) = parse_tlv(&buf) {
                        let consumed = buf.len() - rest.len();
                        if outer_tag != 0x30 {
                            buf.drain(..consumed);
                            continue;
                        }
                        let Some((id_tag, id_bytes, after_id)) = parse_tlv(msg_body) else {
                            buf.drain(..consumed);
                            continue;
                        };
                        let id_copy = id_bytes.to_vec();
                        if id_tag != 0x02 {
                            buf.drain(..consumed);
                            continue;
                        }
                        let Some((op_tag, op_body, _)) = parse_tlv(after_id) else {
                            buf.drain(..consumed);
                            continue;
                        };

                        match op_tag {
                            // BindRequest
                            0x60 => {
                                let (_, _ver, after_ver) = parse_tlv(op_body).unwrap();
                                let (_, dn_bytes, after_dn) = parse_tlv(after_ver).unwrap();
                                let (_, pw_bytes, _) = parse_tlv(after_dn).unwrap();
                                let dn = String::from_utf8_lossy(dn_bytes);
                                let pw = String::from_utf8_lossy(pw_bytes);
                                let (rc, msg) = if (dn == "cn=admin,dc=example,dc=com"
                                    && pw == "admin-pass")
                                    || (dn == "uid=jdoe,ou=users,dc=example,dc=com"
                                        && pw == "jdoe-secret")
                                {
                                    (0u8, "")
                                } else {
                                    (49u8, "Invalid credentials")
                                };
                                let resp =
                                    wrap_ldap_msg(&id_copy, 0x61, &ldap_result_payload(rc, msg));
                                if sock.write_all(&resp).await.is_err() {
                                    return;
                                }
                            }
                            // SearchRequest
                            0x63 => {
                                let (_, base_bytes, _) = parse_tlv(op_body).unwrap();
                                let base_dn = String::from_utf8_lossy(base_bytes);
                                if base_dn == "ou=missing,dc=example,dc=com" {
                                    let done = wrap_ldap_msg(
                                        &id_copy,
                                        0x65,
                                        &ldap_result_payload(32, "No such object"),
                                    );
                                    let _ = sock.write_all(&done).await;
                                } else if op_body.windows(4).any(|w| w == b"jdoe") {
                                    let entry = wrap_ldap_msg(
                                        &id_copy,
                                        0x64,
                                        &search_entry_payload(
                                            "uid=jdoe,ou=users,dc=example,dc=com",
                                            &[
                                                ("uid", &["jdoe"]),
                                                ("cn", &["Jane Doe"]),
                                                ("mail", &["jane@example.com"]),
                                                (
                                                    "memberOf",
                                                    &[
                                                        "cn=devs,dc=example,dc=com",
                                                        "cn=admins,dc=example,dc=com",
                                                    ],
                                                ),
                                            ],
                                        ),
                                    );
                                    let done =
                                        wrap_ldap_msg(&id_copy, 0x65, &ldap_result_payload(0, ""));
                                    let _ = sock.write_all(&entry).await;
                                    let _ = sock.write_all(&done).await;
                                } else {
                                    let done =
                                        wrap_ldap_msg(&id_copy, 0x65, &ldap_result_payload(0, ""));
                                    let _ = sock.write_all(&done).await;
                                }
                            }
                            // UnbindRequest
                            0x42 => return,
                            _ => {}
                        }
                        buf.drain(..consumed);
                    }
                    match sock.read(&mut tmp).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => buf.extend_from_slice(&tmp[..n]),
                    }
                }
            });
        }
    });

    let (store, _tmp) = make_temp_store();

    // 1. Pooled search (single + multi-valued attributes), 0-match search, direct auth,
    //    filter-based search-then-bind auth, wrong-password with expected_status: 49,
    //    NoSuchObject (32) with expected_status: 32, post-failure pool health, trace redaction, & noop
    let yaml_happy_and_expected = format!(
        r#"
test: real_ldap.search_auth_and_noop
config:
  mock_strategy: disabled
  virtual_users: 1
  ldap:
    endpoint: "ldap://127.0.0.1:{port}"
    bind_dn: "cn=admin,dc=example,dc=com"
    bind_password: "admin-pass"
    base_dn: "dc=example,dc=com"
    pool_size: 4
    timeout: "5s"
scenario:
  - name: search_existing_user
    protocol: ldap
    ldap:
      operation: search
      scope: subtree
      filter: "(uid=jdoe)"
      attributes: ["uid", "cn", "mail", "memberOf"]
    extract:
      foundDn: json.entries[0].dn
      userMail: json.entries[0].mail
    validate:
      - response.status == 0
      - json.count == 1
      - json.entries[0].cn == "Jane Doe"
      - json.entries[0].mail == "jane@example.com"
      - json.entries[0].memberOf[1] == "cn=admins,dc=example,dc=com"

  - name: search_empty_result
    protocol: ldap
    ldap:
      operation: search
      filter: "(uid=nobody)"
    validate:
      - response.status == 0
      - json.count == 0

  - name: search_missing_base_expected_32
    protocol: ldap
    ldap:
      operation: search
      base_dn: "ou=missing,dc=example,dc=com"
      filter: "(uid=jdoe)"
    expected_status: 32
    validate:
      - response.status == 32
      - json.result_code == 32

  - name: auth_direct_dn_valid
    protocol: ldap
    ldap:
      operation: authenticate
      user_dn: "${{$context.foundDn}}"
      password: "jdoe-secret"
    validate:
      - response.status == 0
      - json.authenticated == true

  - name: auth_filter_lookup_valid
    protocol: ldap
    ldap:
      operation: authenticate
      filter: "(uid=jdoe)"
      password: "jdoe-secret"
    validate:
      - response.status == 0
      - json.authenticated == true
      - json.user_dn == "uid=jdoe,ou=users,dc=example,dc=com"

  - name: auth_wrong_password_expected_49
    protocol: ldap
    ldap:
      operation: authenticate
      user_dn: "${{$context.foundDn}}"
      password: "wrong-password"
    expected_status: 49
    validate:
      - response.status == 49
      - json.authenticated == false
      - json.result_code == 49

  - name: search_after_failed_user_auth_uses_healthy_pool
    protocol: ldap
    ldap:
      operation: search
      filter: "(uid=jdoe)"
    validate:
      - response.status == 0
      - json.count == 1

  - name: local_noop_step
    protocol: ldap
    endpoint: "ldap://noop"
    ldap:
      operation: search
      filter: "(uid=offline)"
    validate:
      - response.status == 0
      - json.noop == true
      - json.count == 0
"#
    );

    let (_id1, state1, results1) = execute_yaml(&yaml_happy_and_expected, store.clone()).await;
    assert_eq!(state1, RunState::Completed, "results: {results1:?}");
    assert_eq!(results1.len(), 8);
    assert!(results1.iter().all(|r| r.status == StepStatus::Success));
    // All searches share one service bind. Each of the three user binds is isolated.
    assert_eq!(ldap_sockets.load(std::sync::atomic::Ordering::Relaxed), 4);

    // Verify secret redaction in StepRequestTrace for password and bind_password
    let auth_trace = results1
        .iter()
        .find(|r| r.step_name == "auth_direct_dn_valid")
        .unwrap()
        .request
        .as_ref()
        .unwrap()
        .body
        .as_ref()
        .unwrap();
    assert_eq!(
        auth_trace.get("password").and_then(|v| v.as_str()),
        Some("[REDACTED]")
    );
    assert_eq!(
        auth_trace.get("bind_password").and_then(|v| v.as_str()),
        Some("[REDACTED]")
    );

    // 2. Verify non-zero LDAP errors fail by default when expected_status is omitted
    let yaml_unhandled_49 = format!(
        r#"
test: real_ldap.unhandled_invalid_credentials
config:
  mock_strategy: disabled
  virtual_users: 1
scenario:
  - name: auth_fail_default
    protocol: ldap
    endpoint: "ldap://127.0.0.1:{port}"
    ldap:
      operation: authenticate
      user_dn: "uid=jdoe,ou=users,dc=example,dc=com"
      password: "bad"
"#
    );
    let (_id2, state2, results2) = execute_yaml(&yaml_unhandled_49, store).await;
    assert!(matches!(state2, RunState::Failed(_)));
    match &results2[0].status {
        StepStatus::Failed(msg) => assert!(msg.contains("LDAP Error 49"), "{msg}"),
        other => panic!("Expected LDAP Error 49, got {other:?}"),
    }

    server_handle.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_real_tls_crypto_provider_installed_without_panic() {
    use tokio::net::TcpListener;

    // Bind a TCP socket that immediately drops incoming TLS ClientHello
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let drop_handle = tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            drop(sock);
        }
    });

    let (store, _tmp) = make_temp_store();
    let yaml_ldaps = format!(
        r#"
test: real_tls.ldaps_crypto_provider
config:
  mock_strategy: disabled
  virtual_users: 1
  step_timeout: 3s
scenario:
  - name: connect_ldaps
    protocol: ldaps
    endpoint: "ldaps://127.0.0.1:{port}"
    ldap:
      operation: search
      base_dn: "dc=example,dc=com"
      filter: "(uid=jdoe)"
      no_tls_verify: true
"#
    );

    // Must return a clean TLS/connection failure (StepStatus::Failed), NEVER panic on CryptoProvider::get_default()
    let (_id, state, results) = execute_yaml(&yaml_ldaps, store).await;
    assert!(matches!(state, RunState::Failed(_)));
    assert_eq!(results.len(), 1);
    match &results[0].status {
        StepStatus::Failed(msg) => assert!(
            !msg.contains("CryptoProvider"),
            "Unexpected rustls CryptoProvider failure: {msg}"
        ),
        other => panic!("Expected clean TLS handshake failure, got {other:?}"),
    }
    assert!(rustls::crypto::CryptoProvider::get_default().is_some());

    drop_handle.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_duration_looping_multiple_iterations_and_clean_completion() {
    use std::collections::HashSet;

    let (store, _tmp) = make_temp_store();
    let yaml = r#"
test: load.duration_loop_ok
config:
  mock_strategy: required
  virtual_users: 2
  duration: 300ms
  trace_mode: full
scenario:
  - name: ping
    protocol: https
    endpoint: /api/ping
    method: GET
    mock:
      behavior:
        latency: "15ms"
      response:
        status: 200
        body:
          ok: true
    validate:
      - response.status == 200
"#;
    let (_run_id, state, results) = execute_yaml(yaml, store).await;
    assert_eq!(state, RunState::Completed);
    assert!(results.iter().all(|r| r.status == StepStatus::Success));

    for vu_id in 0..2 {
        let iters: HashSet<u64> = results
            .iter()
            .filter(|r| r.vu_id == vu_id)
            .map(|r| r.iteration)
            .collect();
        assert!(
            iters.len() >= 2 && iters.contains(&0) && iters.contains(&1),
            "expected VU {} to persist multiple non-overwritten iterations, got {:?}",
            vu_id,
            iters
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_duration_aborts_mid_iteration_on_expiry() {
    let (store, _tmp) = make_temp_store();
    let yaml = r#"
test: load.duration_mid_iter_abort
config:
  mock_strategy: required
  virtual_users: 1
  duration: 180ms
  step_timeout: 10s
  trace_mode: full
scenario:
  - name: fast_step
    protocol: https
    endpoint: /api/fast
    method: GET
    mock:
      behavior:
        latency: "20ms"
      response:
        status: 200
        body:
          fast: true
  - name: slow_step
    protocol: https
    endpoint: /api/slow
    method: GET
    mock:
      behavior:
        latency: "5s"
      response:
        status: 200
        body:
          slow: true
"#;
    let start = std::time::Instant::now();
    let (_run_id, state, results) = execute_yaml(yaml, store).await;
    let elapsed = start.elapsed();

    assert_eq!(state, RunState::Completed);
    assert!(
        elapsed < std::time::Duration::from_millis(1_000),
        "expected VU to abort mid-iteration at duration expiry (~180ms), took {:?}",
        elapsed
    );
    assert!(
        results
            .iter()
            .any(|r| r.step_name == "fast_step" && r.status == StepStatus::Success),
        "expected fast_step to succeed before slow_step was interrupted"
    );
    assert!(
        results.iter().all(|r| r.step_name != "slow_step"),
        "expected interrupted slow_step not to persist a completed/failed record: {:?}",
        results
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_duration_resets_vu_context_between_iterations() {
    let (store, _tmp) = make_temp_store();
    let yaml = r#"
test: load.duration_context_reset
config:
  mock_strategy: required
  virtual_users: 1
  duration: 240ms
  trace_mode: full
scenario:
  - name: check_and_seed_ctx
    protocol: script
    script: |
      if context.iter_marker != () && context.iter_marker != "" {
        throw "Leaked context.iter_marker across iteration: " + context.iter_marker;
      }
      context.iter_marker = "set_in_step1";
  - name: verify_step_and_pace
    protocol: https
    endpoint: /api/check
    method: GET
    headers:
      x-marker: "${$iter_marker}"
    mock:
      behavior:
        latency: "20ms"
      response:
        status: 200
        body:
          ok: true
    validate:
      - response.status == 200
"#;
    let (_run_id, state, results) = execute_yaml(yaml, store).await;
    assert_eq!(state, RunState::Completed);
    assert!(results.iter().all(|r| r.status == StepStatus::Success));

    let max_iter = results.iter().map(|r| r.iteration).max().unwrap_or(0);
    assert!(
        max_iter >= 1,
        "expected multiple iterations verifying context reset, max_iter={}",
        max_iter
    );
    for res in results
        .iter()
        .filter(|r| r.step_name == "verify_step_and_pace")
    {
        let req = res.request.as_ref().expect("full trace captures request");
        assert_eq!(
            req.headers.get("x-marker").map(String::as_str),
            Some("set_in_step1")
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_duration_continue_on_unrecovered_failure_records_all_iterations() {
    let (store, _tmp) = make_temp_store();
    let yaml = r#"
test: load.duration_continue_on_failure
config:
  mock_strategy: required
  virtual_users: 1
  duration: 240ms
scenario:
  - name: failing_step
    protocol: https
    endpoint: /api/fail
    method: GET
    mock:
      behavior:
        latency: "20ms"
      response:
        status: 500
        body:
          error: "boom"
  - name: downstream_skipped
    protocol: script
    script: |
      context.should_not_run = "true";
"#;
    let (_run_id, state, results) = execute_yaml(yaml, store).await;
    assert!(
        matches!(state, RunState::Failed(_)),
        "expected RunState::Failed when unrecovered failures occurred, got {:?}",
        state
    );

    let failed_iters: std::collections::HashSet<u64> = results
        .iter()
        .filter(|r| r.step_name == "failing_step" && matches!(r.status, StepStatus::Failed(_)))
        .map(|r| r.iteration)
        .collect();
    assert!(
        failed_iters.len() >= 2,
        "expected VU to continue looping across multiple failed iterations, got {:?}",
        failed_iters
    );
    assert!(
        results.iter().all(|r| r.step_name != "downstream_skipped"),
        "downstream step should not run in an iteration after unrecovered failure"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_ramp_up_steady_state_duration_runtime() {
    use atlasuri::engine::state::RunOperationalStats;

    let (store, _tmp) = make_temp_store();
    let yaml = r#"
test: load.ramp_up_step_steady_state
config:
  mock_strategy: required
  virtual_users: 4
  ramp_up:
    strategy: step
    duration: 240ms
    steps: 2
  duration: 150ms
scenario:
  - name: ping
    protocol: https
    endpoint: /api/ping
    method: GET
    mock:
      behavior:
        latency: "10ms"
      response:
        status: 200
        body:
          ok: true
"#;
    let (run_id, state, _results) = execute_yaml(yaml, store.clone()).await;
    assert_eq!(state, RunState::Completed);

    let meta_json = store.get_run_meta(&run_id).unwrap().unwrap();
    let meta: RunOperationalStats = serde_json::from_str(&meta_json).unwrap();
    assert!(
        meta.elapsed_ms >= 350,
        "expected elapsed_ms >= ~390ms (ramp_up 240ms + duration 150ms), got {}ms",
        meta.elapsed_ms
    );

    let early_start = meta
        .vu_stats
        .iter()
        .find(|v| v.vu_id == 0)
        .unwrap()
        .started_at;
    let late_start = meta
        .vu_stats
        .iter()
        .find(|v| v.vu_id == 3)
        .unwrap()
        .started_at;
    let gap_ms = (late_start - early_start).num_milliseconds();
    assert!(
        gap_ms >= 150,
        "expected step batch 2 VU 3 to start >= 150ms after VU 0, got {}ms",
        gap_ms
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_cancellation_during_ramp_up_exits_promptly() {
    use atlasuri::engine::state::RunOperationalStats;

    let (store, _tmp) = make_temp_store();
    let yaml = r#"
test: load.cancel_during_ramp_up
config:
  mock_strategy: required
  virtual_users: 4
  ramp_up: 10s
  duration: 5s
scenario:
  - name: ping
    protocol: https
    endpoint: /api/ping
    method: GET
    mock:
      behavior:
        latency: "10ms"
      response:
        status: 200
        body:
          ok: true
"#;
    let plan = TestPlan::from_yaml_str(yaml).unwrap();
    let exec = Compiler::compile(&plan).unwrap();
    let run_id = exec.run_id.clone();
    store
        .store_run(&run_id, &serde_json::to_string(&exec).unwrap())
        .unwrap();

    let store_cancel = store.clone();
    let run_id_cancel = run_id.clone();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(120)).await;
        let cancelled = serde_json::to_string(&RunState::Cancelled).unwrap();
        let _ = store_cancel.set_run_state(&run_id_cancel, &cancelled);
    });

    let start = std::time::Instant::now();
    let manager = RunManager::new(exec, store.clone());
    manager.execute().await.unwrap();
    let elapsed = start.elapsed();

    assert!(
        elapsed < std::time::Duration::from_millis(1_000),
        "expected cancellation during 10s ramp-up to exit < 1s, took {:?}",
        elapsed
    );

    let state: RunState =
        serde_json::from_str(&store.get_run_state(&run_id).unwrap().unwrap()).unwrap();
    assert_eq!(state, RunState::Cancelled);

    let meta: RunOperationalStats =
        serde_json::from_str(&store.get_run_meta(&run_id).unwrap().unwrap()).unwrap();
    assert_eq!(meta.vu_stats.len(), 4);
    assert!(meta.vu_stats.iter().all(|v| v.state == "Cancelled"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_real_http_duration_loop_resets_cookies_and_reuses_pool() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let accept_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let login_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let profile_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let unexpected_cookie_on_login = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let missing_cookie_on_profile = Arc::new(std::sync::atomic::AtomicUsize::new(0));

    let accept_cnt = accept_count.clone();
    let login_cnt = login_count.clone();
    let profile_cnt = profile_count.clone();
    let bad_login = unexpected_cookie_on_login.clone();
    let bad_profile = missing_cookie_on_profile.clone();

    let server_handle = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            accept_cnt.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let login_c = login_cnt.clone();
            let profile_c = profile_cnt.clone();
            let bad_l = bad_login.clone();
            let bad_p = bad_profile.clone();

            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                loop {
                    let n = match socket.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => n,
                    };
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let first_line = req.lines().next().unwrap_or("");
                    let path = first_line.split_whitespace().nth(1).unwrap_or("/");
                    let cookie_val = req
                        .lines()
                        .find(|l| l.to_ascii_lowercase().starts_with("cookie:"))
                        .map(|l| l.trim().to_string());

                    let (status_line, extra_header, body) = if path == "/login" {
                        login_c.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        if cookie_val.is_some() {
                            bad_l.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            (
                                "HTTP/1.1 400 Bad Request",
                                "",
                                r#"{"error":"cookie_leaked"}"#,
                            )
                        } else {
                            (
                                "HTTP/1.1 200 OK",
                                "Set-Cookie: session_id=iter_secret; Path=/\r\n",
                                r#"{"loggedIn":true}"#,
                            )
                        }
                    } else if path == "/profile" {
                        profile_c.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        if cookie_val
                            .as_deref()
                            .is_some_and(|c| c.contains("session_id=iter_secret"))
                        {
                            ("HTTP/1.1 200 OK", "", r#"{"user":"alice"}"#)
                        } else {
                            bad_p.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            ("HTTP/1.1 401 Unauthorized", "", r#"{"error":"no_cookie"}"#)
                        }
                    } else {
                        ("HTTP/1.1 404 Not Found", "", r#"{"error":"not_found"}"#)
                    };

                    let resp = format!(
                        "{status_line}\r\nContent-Type: application/json\r\n{extra_header}Content-Length: {}\r\nConnection: keep-alive\r\n\r\n{body}",
                        body.len()
                    );
                    if socket.write_all(resp.as_bytes()).await.is_err() {
                        break;
                    }
                }
            });
        }
    });

    let (store, _tmp) = make_temp_store();
    let yaml = format!(
        r#"
test: real_http.duration_cookie_reset_pool_reuse
config:
  mock_strategy: disabled
  virtual_users: 2
  duration: 280ms
scenario:
  - name: login
    protocol: http
    endpoint: "http://127.0.0.1:{port}/login"
    method: GET
    validate:
      - response.status == 200
  - name: profile
    protocol: http
    endpoint: "http://127.0.0.1:{port}/profile"
    method: GET
    validate:
      - response.status == 200
      - json.user == "alice"
"#
    );

    let (_run_id, state, results) = execute_yaml(&yaml, store).await;
    server_handle.abort();

    assert_eq!(state, RunState::Completed);
    assert!(results.iter().all(|r| r.status == StepStatus::Success));
    assert_eq!(
        unexpected_cookie_on_login.load(std::sync::atomic::Ordering::Relaxed),
        0,
        "cookie leaked into /login on a subsequent iteration"
    );
    assert_eq!(
        missing_cookie_on_profile.load(std::sync::atomic::Ordering::Relaxed),
        0,
        "cookie missing on /profile within same iteration"
    );

    let logins = login_count.load(std::sync::atomic::Ordering::Relaxed);
    let profiles = profile_count.load(std::sync::atomic::Ordering::Relaxed);
    let accepts = accept_count.load(std::sync::atomic::Ordering::Relaxed);
    assert!(
        logins >= 4 && profiles >= 4,
        "expected >= 4 logins and profiles across 2 VUs * multiple iterations (got logins={logins}, profiles={profiles})"
    );
    assert!(
        accepts < logins + profiles,
        "expected HTTP/1.1 connection pool reuse across iterations (accepts={accepts}, total_requests={})",
        logins + profiles
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_strict_yaml_unknown_keys_validate_examples_and_run_with_extensions() {
    use atlasuri::admin::server::RunLimiter;
    use atlasuri::mcp::server::{McpBackend, validate_dsl_payload};

    let invalid_yaml = r#"
test: schema.unknown_and_compile_error
config:
  virtual_user: 5
scenario:
  - name: step1
    protocol: https
    endpoint: /api/items
    headres:
      x-custom: "1"
    on_success: missing_target
"#;
    let validation = validate_dsl_payload(invalid_yaml);
    assert_eq!(validation["valid"], serde_json::json!(false));
    let unknown_keys = validation["unknown_keys"].as_array().unwrap();
    assert_eq!(unknown_keys.len(), 2);
    assert_eq!(unknown_keys[0]["path"], "config.virtual_user");
    assert_eq!(unknown_keys[0]["suggestion"], "virtual_users");
    assert_eq!(unknown_keys[1]["path"], "scenario[0].headres");
    assert_eq!(unknown_keys[1]["suggestion"], "headers");

    let errors: Vec<&str> = validation["errors"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    assert!(
        errors
            .iter()
            .any(|e| e.contains("config.virtual_user") && e.contains("virtual_users")),
        "{errors:?}"
    );
    assert!(
        errors
            .iter()
            .any(|e| e.contains("scenario[0].headres") && e.contains("headers")),
        "{errors:?}"
    );
    assert!(
        errors.iter().any(|e| e.contains("missing_target")),
        "{errors:?}"
    );

    // MCP run_test must reject unknown schema keys before launching a run
    let (store, _tmp) = make_temp_store();
    let backend = McpBackend::Embedded {
        store: store.clone(),
        profiles: Arc::new(atlasuri::profiles::SledProfileStore::new(store.clone()).unwrap()),
        testcases: Arc::new(atlasuri::testcases::store::SledTestCaseStore::new(
            store.clone(),
        )),
        limiter: Arc::new(RunLimiter::new(10, 100)),
        prometheus: None,
    };
    let run_args: std::collections::HashMap<String, Value> = [(
        "yaml_content".to_string(),
        Value::String(invalid_yaml.to_string()),
    )]
    .into_iter()
    .collect();
    let run_raw = backend.handle_tool("run_test", &run_args).await;
    let run_json: Value = serde_json::from_str(&run_raw).unwrap();
    let run_err = run_json["error"].as_str().unwrap_or("");
    assert!(
        run_err.contains("config.virtual_user") && run_err.contains("scenario[0].headres"),
        "{run_json}"
    );

    // x- extensions + YAML anchor merges must parse cleanly and execute end-to-end
    let anchored_yaml = r#"
test: schema.extensions_and_anchors_ok
x-owner: platform-qa
x-common-step: &http_mock
  protocol: https
  method: GET
  headers:
    X-Custom-Header: "abc"
  params:
    filter: "active"
config:
  x-cost-center: cc-99
  mock_strategy: required
  virtual_users: 1
scenario:
  - <<: *http_mock
    name: fetch_items
    x-jira: QA-101
    endpoint: /api/items
    mock:
      response:
        status: 200
        body:
          count: 3
    validate:
      - response.status == 200
      - json.count == 3
"#;
    let anchored_validation = validate_dsl_payload(anchored_yaml);
    assert_eq!(
        anchored_validation["valid"],
        serde_json::json!(true),
        "{anchored_validation}"
    );
    let (_run_id, state, results) = execute_yaml(anchored_yaml, store).await;
    assert_eq!(state, RunState::Completed);
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].status, StepStatus::Success);

    // Every shipped cookbook recipe YAML must pass strict schema validation cleanly
    let (ch11_store, _ch11_tmp) = make_temp_store();
    let ch11_profiles =
        Arc::new(atlasuri::profiles::SledProfileStore::new(ch11_store.clone()).unwrap());
    let ch11_overlay = atlasuri::profiles::FileProfileLoader::load_file(
        &std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("cookbook/data/global_variables.profiles.yml"),
    )
    .unwrap();
    ch11_overlay.seed_into_store(&ch11_profiles).unwrap();
    let ch11_backend = McpBackend::Embedded {
        store: ch11_store.clone(),
        profiles: ch11_profiles,
        testcases: Arc::new(atlasuri::testcases::store::SledTestCaseStore::new(
            ch11_store,
        )),
        limiter: Arc::new(RunLimiter::new(10, 100)),
        prometheus: None,
    };

    let recipes_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("cookbook/recipes");
    let mut stack = vec![recipes_dir];
    let mut checked = 0usize;
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                stack.push(path);
                continue;
            }
            if path.extension().and_then(|e| e.to_str()) != Some("yaml") {
                continue;
            }
            let content = std::fs::read_to_string(&path).unwrap();
            let res = if path.to_string_lossy().contains("10_profiles") {
                // These recipes use profiles supplied by the chapter 10 runtime fixture.
                let plan = TestPlan::from_yaml_str(&content).unwrap();
                let result = Compiler::compile(&plan);
                serde_json::json!({"valid": result.is_ok(), "error": result.err().map(|e| e.to_string())})
            } else if path.to_string_lossy().contains("11_global_variables") {
                let args: std::collections::HashMap<String, Value> =
                    [("yaml_content".to_string(), Value::String(content))]
                        .into_iter()
                        .collect();
                serde_json::from_str(&ch11_backend.handle_tool("validate_dsl", &args).await)
                    .unwrap()
            } else {
                validate_dsl_payload(&content)
            };
            assert_eq!(
                res["valid"],
                serde_json::json!(true),
                "Cookbook recipe {} failed strict validation: {}",
                path.display(),
                res
            );
            checked += 1;
        }
    }
    assert!(
        checked >= 80,
        "expected >= 80 cookbook recipe YAML files, found {checked}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_data_sources_csv_json_faker_seeding_wrap_and_redaction() {
    let (store, tmp) = make_temp_store();
    let csv_path = tmp.path().join("customers.csv");
    std::fs::write(
        &csv_path,
        "id,email,full_name,password\n\"00123\",\"first@example.com\",\"José, One\",\"pw-one\"\n\"00456\",\"second@example.com\",\"Bob Two\",\"pw-two\"\n",
    )
    .unwrap();

    let json_path = tmp.path().join("profiles.json");
    std::fs::write(
        &json_path,
        r#"[
            {"tier":"gold","region":{"code":"us-east-1"},"api_key":"secret-k1"},
            {"tier":"silver","region":{"code":"eu-west-1"},"api_key":"secret-k2"}
        ]"#,
    )
    .unwrap();

    let yaml = format!(
        r#"
test: data_sources.seeding_wrap_redaction
config:
  mock_strategy: required
  virtual_users: 2
  duration: 240ms
  trace_mode: full
data_sources:
  - name: customers
    source: csv
    path: "{}"
    sampling: sequential
  - name: profiles
    source: json
    path: "{}"
    sampling: shuffle
  - name: fake_orders
    generator: faker
    fields:
      orderId: uuid
      customerEmail: "from_source(customers.email)"
      amount: "decimal(10, 100)"
scenario:
  - name: submit_order
    protocol: https
    endpoint: /api/orders
    method: POST
    body:
      customerId: "${{$customers.id}}"
      customerEmail: "${{$fake_orders.customerEmail}}"
      customerName: "${{$customers.full_name}}"
      regionCode: "${{$profiles.region.code}}"
      orderId: "${{$fake_orders.orderId}}"
    mock:
      behavior:
        latency: "15ms"
      response:
        status: 201
        body:
          echoEmail: "${{$fake_orders.customerEmail}}"
          echoId: "${{$customers.id}}"
    validate:
      - response.status == 201
"#,
        csv_path.display(),
        json_path.display()
    );

    let (_run_id, state, results) = execute_yaml(&yaml, store).await;
    assert_eq!(state, RunState::Completed);
    assert!(
        results.len() >= 4,
        "expected >= 4 total steps across 2 VUs * multiple iterations, got {}",
        results.len()
    );
    assert!(results.iter().all(|r| r.status == StepStatus::Success));

    let mut seen_ids = std::collections::HashSet::new();
    let mut seen_regions = std::collections::HashSet::new();

    for res in &results {
        assert_eq!(
            res.context_before
                .get("customers.password")
                .map(String::as_str),
            Some("[REDACTED]")
        );
        assert_eq!(
            res.context_before
                .get("profiles.api_key")
                .map(String::as_str),
            Some("[REDACTED]")
        );

        let cust_id = res.context_before.get("customers.id").unwrap().clone();
        let cust_email = res.context_before.get("customers.email").unwrap().clone();
        let ref_email = res
            .context_before
            .get("fake_orders.customerEmail")
            .unwrap()
            .clone();
        assert_eq!(
            cust_email, ref_email,
            "faker from_source must match sampled customer email in the same iteration"
        );
        seen_ids.insert(cust_id);

        let prof_json: Value =
            serde_json::from_str(res.context_before.get("profiles").unwrap()).unwrap();
        assert_eq!(prof_json["api_key"], "[REDACTED]");
        seen_regions.insert(prof_json["region"]["code"].as_str().unwrap().to_string());

        let cust_json: Value =
            serde_json::from_str(res.context_before.get("customers").unwrap()).unwrap();
        assert_eq!(cust_json["password"], "[REDACTED]");

        let req_body = res.request.as_ref().unwrap().body.as_ref().unwrap();
        assert!(
            req_body["customerId"] == "00123" || req_body["customerId"] == "00456",
            "expected leading-zero string ID preserved, got {:?}",
            req_body["customerId"]
        );
    }

    assert!(
        seen_ids.contains("00123") && seen_ids.contains("00456"),
        "{seen_ids:?}"
    );
    assert!(
        seen_regions.contains("us-east-1") && seen_regions.contains("eu-west-1"),
        "{seen_regions:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_data_source_missing_empty_and_unreachable_postgres_fail_loudly() {
    let (store, tmp) = make_temp_store();

    // 1. Missing CSV file
    let missing_yaml = format!(
        r#"
test: ds.missing_file
data_sources:
  - name: missing
    source: csv
    path: "{}/does_not_exist.csv"
scenario:
  - name: s1
    protocol: https
    endpoint: /ok
    mock:
      response:
        status: 200
"#,
        tmp.path().display()
    );
    let (_id1, state1, results1) = execute_yaml(&missing_yaml, store.clone()).await;
    match state1 {
        RunState::Failed(msg) => assert!(msg.contains("Failed to load data sources"), "{msg}"),
        other => panic!("expected RunState::Failed, got {other:?}"),
    }
    assert!(results1.is_empty());

    // 2. Empty CSV (header only)
    let empty_csv = tmp.path().join("empty.csv");
    std::fs::write(&empty_csv, "id,email\n").unwrap();
    let empty_yaml = format!(
        r#"
test: ds.empty_csv
data_sources:
  - name: empty
    source: csv
    path: "{}"
scenario:
  - name: s1
    protocol: https
    endpoint: /ok
    mock:
      response:
        status: 200
"#,
        empty_csv.display()
    );
    let (_id2, state2, results2) = execute_yaml(&empty_yaml, store.clone()).await;
    match state2 {
        RunState::Failed(msg) => assert!(msg.contains("no data rows"), "{msg}"),
        other => panic!("expected RunState::Failed, got {other:?}"),
    }
    assert!(results2.is_empty());

    // 3. Unreachable Postgres database
    let offline_db_yaml = r#"
test: ds.offline_pg
data_sources:
  - name: db_rows
    source: database
    connection: "postgres://postgres:postgres@127.0.0.1:1/nonexistent"
    query: "SELECT 1 AS id"
scenario:
  - name: s1
    protocol: https
    endpoint: /ok
    mock:
      response:
        status: 200
"#;
    let (_id3, state3, results3) = execute_yaml(offline_db_yaml, store).await;
    match state3 {
        RunState::Failed(msg) => assert!(msg.contains("Failed to load data sources"), "{msg}"),
        other => panic!("expected RunState::Failed, got {other:?}"),
    }
    assert!(results3.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_real_http_with_csv_data_source_wire_verification() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let recorded_requests: Arc<tokio::sync::Mutex<Vec<String>>> =
        Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let captured = recorded_requests.clone();

    let server_handle = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let cap = captured.clone();
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                if let Ok(n) = socket.read(&mut buf).await
                    && n > 0
                {
                    let req = String::from_utf8_lossy(&buf[..n]).to_string();
                    cap.lock().await.push(req);
                    let body = r#"{"accepted":true}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = socket.write_all(resp.as_bytes()).await;
                    let _ = socket.shutdown().await;
                }
            });
        }
    });

    let (store, tmp) = make_temp_store();
    let csv_path = tmp.path().join("wire_users.csv");
    std::fs::write(
        &csv_path,
        "id,name\n00123,Alice-Ünicode\n00456,Bob-Second\n",
    )
    .unwrap();

    let yaml = format!(
        r#"
test: real_http.csv_data_source_wire
config:
  mock_strategy: disabled
  virtual_users: 2
data_sources:
  - name: seed_users
    source: csv
    path: "{}"
    sampling: sequential
scenario:
  - name: post_seeded_user
    protocol: http
    endpoint: "http://127.0.0.1:{port}/api/seeded"
    method: POST
    params:
      id: "${{$seed_users.id}}"
    body:
      id: "${{$seed_users.id}}"
      name: "${{$seed_users.name}}"
    validate:
      - response.status == 200
      - json.accepted == true
"#,
        csv_path.display()
    );

    let (_run_id, state, results) = execute_yaml(&yaml, store).await;
    server_handle.abort();

    assert_eq!(state, RunState::Completed);
    assert_eq!(results.len(), 2);
    assert!(results.iter().all(|r| r.status == StepStatus::Success));

    let wire = recorded_requests.lock().await;
    assert_eq!(wire.len(), 2);
    assert!(
        wire.iter()
            .any(|r| r.contains("?id=00123") && r.contains("Alice-Ünicode"))
    );
    assert!(
        wire.iter()
            .any(|r| r.contains("?id=00456") && r.contains("Bob-Second"))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_track_metric_dimensions_and_business_rules_pass_and_fail() {
    use atlasuri::engine::state::RunOperationalStats;
    use atlasuri::metrics::summarize_results_with_meta;

    let (store, _tmp) = make_temp_store();
    let pass_yaml = r#"
test: metrics.track_and_rules
config:
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: seed_tier
    protocol: script
    script: |
      context.customer_tier = "enterprise";
  - name: approve_payment
    protocol: https
    endpoint: /api/pay
    method: POST
    body:
      method: "card"
      amount: 150.25
    track_metric:
      name: payment_approval_rate
      value: "json.parse(response.body).status == 'approved'"
      dimensions:
        payment_method: request.body.method
        customer_tier: context.customer_tier
    mock:
      response:
        status: 200
        body:
          status: "approved"
          settledAmount: 150.25
  - name: record_revenue
    protocol: https
    endpoint: /api/revenue
    method: GET
    track_metric:
      name: gross_volume
      value: "json.settled"
    mock:
      response:
        status: 200
        body:
          settled: 150.25
validation:
  business_rules:
    - name: approval_sla
      threshold: 0.95
      actual: "${$metrics.payment_approval_rate}"
    - name: revenue_min
      operator: ">="
      threshold: 100.0
      actual: "metrics.gross_volume"
    - name: zero_failures
      actual: "metrics.unrecovered_failures == 0.0"
"#;

    let (run_id, state, results) = execute_yaml(pass_yaml, store.clone()).await;
    assert_eq!(state, RunState::Completed);

    let meta: RunOperationalStats =
        serde_json::from_str(&store.get_run_meta(&run_id).unwrap().unwrap()).unwrap();
    let summary = summarize_results_with_meta(&results, Some(&meta));
    assert_eq!(summary.custom_metrics.len(), 2);
    let approval = summary
        .custom_metrics
        .iter()
        .find(|m| m.name == "payment_approval_rate")
        .unwrap();
    assert_eq!(approval.count, 1);
    assert!((approval.avg - 1.0).abs() < 1e-9);
    assert_eq!(
        approval.by_dimension[0]
            .dimensions
            .get("payment_method")
            .map(String::as_str),
        Some("card")
    );
    assert_eq!(
        approval.by_dimension[0]
            .dimensions
            .get("customer_tier")
            .map(String::as_str),
        Some("enterprise")
    );
    assert_eq!(summary.business_rules.len(), 3);
    assert!(summary.business_rules.iter().all(|r| r.passed));

    // Violation of threshold must mark run Failed loudly with rule diagnostics
    let fail_yaml = pass_yaml.replace("threshold: 100.0", "threshold: 500.0");
    let (fail_run_id, fail_state, fail_results) = execute_yaml(&fail_yaml, store.clone()).await;
    match fail_state {
        RunState::Failed(msg) => assert!(msg.contains("revenue_min"), "{msg}"),
        other => panic!("expected RunState::Failed on violated business rule, got {other:?}"),
    }
    let fail_meta: RunOperationalStats =
        serde_json::from_str(&store.get_run_meta(&fail_run_id).unwrap().unwrap()).unwrap();
    let fail_summary = summarize_results_with_meta(&fail_results, Some(&fail_meta));
    let rev_rule = fail_summary
        .business_rules
        .iter()
        .find(|r| r.name == "revenue_min")
        .unwrap();
    assert!(!rev_rule.passed);
    assert!((rev_rule.actual_value.unwrap() - 150.25).abs() < 1e-9);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_duration_run_with_business_rules_sla_gating() {
    let (store, _tmp) = make_temp_store();

    // Two steps per iteration (one 200, one 503 => deterministic 50% error rate) under duration loop
    let sla_pass_yaml = r#"
test: metrics.duration_sla_gate
config:
  mock_strategy: required
  virtual_users: 1
  duration: 240ms
scenario:
  - name: ok_call
    protocol: https
    endpoint: /api/work/ok
    method: GET
    track_metric:
      name: work_ok
      value: "response.status == 200"
    mock:
      response:
        status: 200
        latency: "15ms"
        body:
          ok: true
  - name: err_call
    protocol: https
    endpoint: /api/work/err
    method: GET
    track_metric:
      name: work_ok
      value: "response.status == 200"
    mock:
      response:
        status: 503
        latency: "15ms"
        body:
          ok: false
validation:
  business_rules:
    - name: max_error_budget
      operator: "<="
      threshold: 0.65
      actual: "metrics.error_rate"
    - name: min_ok_rate
      operator: ">="
      threshold: 0.35
      actual: "metrics.work_ok"
"#;

    let (_id_ok, state_ok, results_ok) = execute_yaml(sla_pass_yaml, store.clone()).await;
    assert!(
        results_ok
            .iter()
            .any(|r| matches!(r.status, StepStatus::Failed(_))),
        "expected some failed 503 iterations in chaos duration test"
    );
    assert_eq!(
        state_ok,
        RunState::Completed,
        "duration run within SLA business_rules budget should complete cleanly"
    );

    // Tight error budget (<= 0.05) should fail the run via SLA business rule
    let sla_fail_yaml = sla_pass_yaml.replace("threshold: 0.65", "threshold: 0.05");
    let (_id_bad, state_bad, _) = execute_yaml(&sla_fail_yaml, store).await;
    match state_bad {
        RunState::Failed(msg) => assert!(msg.contains("max_error_budget"), "{msg}"),
        other => panic!("expected RunState::Failed when SLA budget exceeded, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_real_http_track_metric_and_business_rules_wire() {
    use atlasuri::engine::state::RunOperationalStats;
    use atlasuri::metrics::summarize_results_with_meta;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let counter = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let cnt = counter.clone();

    let server_handle = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let seq = cnt.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            tokio::spawn(async move {
                let mut buf = [0u8; 2048];
                let _ = socket.read(&mut buf).await;
                let status = if seq % 3 == 2 { "declined" } else { "approved" };
                let body = format!(r#"{{"status":"{status}","amount":25.0}}"#);
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = socket.write_all(resp.as_bytes()).await;
                let _ = socket.shutdown().await;
            });
        }
    });

    let (store, _tmp) = make_temp_store();
    let yaml = format!(
        r#"
test: real_http.track_metric_sla
config:
  mock_strategy: disabled
  virtual_users: 1
scenario:
  - name: pay_loop
    loop:
      count: 3
    do:
      name: pay_call
      protocol: http
      endpoint: "http://127.0.0.1:{port}/pay"
      method: POST
      body:
        channel: "web"
      track_metric:
        name: payment_approval_rate
        value: "json.parse(response.body).status == 'approved'"
        dimensions:
          channel: request.body.channel
      validate:
        - response.status == 200
validation:
  business_rules:
    - name: min_two_thirds_approved
      operator: ">="
      threshold: 0.65
      actual: "${{$metrics.payment_approval_rate}}"
"#
    );

    let (run_id, state, results) = execute_yaml(&yaml, store.clone()).await;
    server_handle.abort();

    assert_eq!(state, RunState::Completed);
    assert_eq!(results.len(), 3);
    let meta: RunOperationalStats =
        serde_json::from_str(&store.get_run_meta(&run_id).unwrap().unwrap()).unwrap();
    let summary = summarize_results_with_meta(&results, Some(&meta));
    let metric = &summary.custom_metrics[0];
    assert_eq!(metric.name, "payment_approval_rate");
    assert_eq!(metric.count, 3);
    assert!((metric.avg - (2.0 / 3.0)).abs() < 1e-6);
    assert_eq!(
        metric.by_dimension[0]
            .dimensions
            .get("channel")
            .map(String::as_str),
        Some("web")
    );
    assert!(summary.business_rules[0].passed);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_typed_context_json_body_rhai_helpers_and_leading_zeros() {
    let (store, _tmp) = make_temp_store();
    let yaml = r#"
test: typed.context_helpers_and_json_body
config:
  mock_strategy: required
  virtual_users: 1
  trace_mode: full
scenario:
  - name: seed_typed_items
    protocol: script
    script: |
      context.items = [
        #{ id: "00123", amount: 1000.01, qty: 3, active: true, note: "O\"Connor" }
      ];
  - name: fetch_config
    protocol: https
    endpoint: /api/config
    method: GET
    extract:
      httpStatus: response.status
      taxRate: json.taxRate
      zeroAccount: json.zeroAccount
    mock:
      response:
        status: 200
        body:
          taxRate: 0.0825
          zeroAccount: "00123"
  - name: loop_and_validate_types
    loop:
      over: item
      from: "${$context.items}"
    do:
      - name: check_in_rhai
        protocol: script
        script: |
          if context.httpStatus != "200" { throw "Expected string context.httpStatus == '200'"; }
          if typed.httpStatus != 200 { throw "Expected numeric typed.httpStatus == 200"; }
          if as_int(context.httpStatus) != 200 { throw "Expected as_int == 200"; }
          if as_float(typed.taxRate) < 0.08 { throw "Expected taxRate >= 0.08"; }
          if typed.item.amount != 1000.01 { throw "Expected typed.item.amount == 1000.01"; }
          if as_bool(typed.item.active) != true { throw "Expected as_bool(active) == true"; }
          if as_str(typed.zeroAccount) != "00123" { throw "Expected leading zero preserved"; }
      - name: post_typed_order
        protocol: https
        endpoint: /api/orders
        method: POST
        body:
          accountId: "${$item.id}"
          amount: "${$item.amount}"
          qty: "${$item.qty}"
          active: "${$item.active}"
          httpStatus: "${$httpStatus}"
          taxRate: "${$taxRate}"
          embedded: "Acct ${$item.id}: ${$item.note}"
        mock:
          response:
            status: 201
            body:
              accepted: true
        validate:
          - response.status == 201
"#;

    let (_run_id, state, results) = execute_yaml(yaml, store).await;
    assert_eq!(state, RunState::Completed);

    let post_step = results
        .iter()
        .find(|r| r.step_name == "post_typed_order")
        .unwrap();
    assert_eq!(post_step.status, StepStatus::Success);

    let body = post_step.request.as_ref().unwrap().body.as_ref().unwrap();
    assert_eq!(body["accountId"], serde_json::json!("00123"));
    assert_eq!(body["amount"], serde_json::json!(1000.01));
    assert_eq!(body["qty"], serde_json::json!(3));
    assert_eq!(body["active"], serde_json::json!(true));
    assert_eq!(body["httpStatus"], serde_json::json!(200));
    assert_eq!(body["taxRate"], serde_json::json!(0.0825));
    assert_eq!(body["embedded"], serde_json::json!("Acct 00123: O\"Connor"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_real_http_typed_json_body_and_quote_escaping_wire() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let captured_bodies: Arc<tokio::sync::Mutex<Vec<Value>>> =
        Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let cap = captured_bodies.clone();

    let server_handle = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let cap_inner = cap.clone();
            tokio::spawn(async move {
                let mut buf = [0u8; 8192];
                if let Ok(n) = socket.read(&mut buf).await
                    && n > 0
                {
                    let req = String::from_utf8_lossy(&buf[..n]);
                    if let Some((_hdr, body_str)) = req.split_once("\r\n\r\n")
                        && let Ok(parsed) = serde_json::from_str::<Value>(body_str.trim())
                    {
                        cap_inner.lock().await.push(parsed);
                    }
                    let resp_body = r#"{"ok":true}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        resp_body.len(),
                        resp_body
                    );
                    let _ = socket.write_all(resp.as_bytes()).await;
                    let _ = socket.shutdown().await;
                }
            });
        }
    });

    let (store, _tmp) = make_temp_store();
    let yaml = format!(
        r#"
test: real_http.typed_json_wire
config:
  mock_strategy: disabled
  virtual_users: 1
scenario:
  - name: seed_payload
    protocol: script
    script: |
      typed.order = #{{
        accountId: "00123",
        amount: 1000.01,
        qty: 3,
        active: true,
        note: "Say \"hi\"\nline2"
      }};
  - name: send_order
    protocol: http
    endpoint: "http://127.0.0.1:{port}/api/typed"
    method: POST
    body:
      accountId: "${{$order.accountId}}"
      amount: "${{$order.amount}}"
      qty: "${{$order.qty}}"
      active: "${{$order.active}}"
      summary: "Order ${{$order.accountId}}: ${{$order.note}}"
    validate:
      - response.status == 200
      - json.ok == true
"#
    );

    let (_run_id, state, results) = execute_yaml(&yaml, store).await;
    server_handle.abort();

    assert_eq!(state, RunState::Completed);
    assert_eq!(results.len(), 2);
    assert!(results.iter().all(|r| r.status == StepStatus::Success));

    let wire = captured_bodies.lock().await;
    assert_eq!(wire.len(), 1);
    assert_eq!(wire[0]["accountId"], serde_json::json!("00123"));
    assert_eq!(wire[0]["amount"], serde_json::json!(1000.01));
    assert_eq!(wire[0]["qty"], serde_json::json!(3));
    assert_eq!(wire[0]["active"], serde_json::json!(true));
    assert_eq!(
        wire[0]["summary"],
        serde_json::json!("Order 00123: Say \"hi\"\nline2")
    );
}

#[tokio::test]
async fn test_strict_variables_mode_enforcement_mock_and_mcp() {
    use atlasuri::mcp::server::McpBackend;

    // 1. Negative cases under strict_variables: true
    let strict_negative_cases: &[(&str, &str)] = &[
        (
            "params key & value",
            r#"
test: strict.params_fail
config:
  mock_strategy: required
  strict_variables: true
scenario:
  - name: s1
    protocol: https
    endpoint: /api/items
    params:
      "${missing_param_key}": "${missing_param_val}"
    mock:
      response:
        status: 200
"#,
        ),
        (
            "validate rule typo with !=",
            r#"
test: strict.validate_neq_fail
config:
  mock_strategy: required
  strict_variables: true
scenario:
  - name: s1
    protocol: https
    endpoint: /api/items
    mock:
      response:
        status: 200
        body:
          status: "approved"
    validate:
      - json.status != "${typo_status}"
"#,
        ),
        (
            "track_metric value & dimensions",
            r#"
test: strict.track_metric_fail
config:
  mock_strategy: required
  strict_variables: true
scenario:
  - name: s1
    protocol: https
    endpoint: /api/items
    mock:
      response:
        status: 200
        body:
          status: "ok"
    track_metric:
      name: custom_amt
      value: "${missing_metric_val}"
      dimensions:
        region: "${missing_dim}"
"#,
        ),
        (
            "loop.from unresolved",
            r#"
test: strict.loop_from_fail
config:
  mock_strategy: required
  strict_variables: true
scenario:
  - name: l1
    loop:
      over: item
      from: "${missing_items}"
    do:
      - name: loop_step
        protocol: https
        endpoint: /api/items
        mock:
          response:
            status: 200
"#,
        ),
        (
            "loop.count unresolved",
            r#"
test: strict.loop_count_fail
config:
  mock_strategy: required
  strict_variables: true
scenario:
  - name: l1
    loop:
      count: "${missing_count}"
    do:
      - name: loop_step
        protocol: https
        endpoint: /api/items
        mock:
          response:
            status: 200
"#,
        ),
        (
            "mock response body unresolved",
            r#"
test: strict.mock_response_fail
config:
  mock_strategy: required
  strict_variables: true
scenario:
  - name: s1
    protocol: https
    endpoint: /api/items
    mock:
      response:
        status: 200
        body:
          echoed: "${$request.body.nonexistent}"
"#,
        ),
        (
            "data_sources path unresolved",
            r#"
test: strict.data_source_path_fail
config:
  mock_strategy: required
  strict_variables: true
data_sources:
  - name: users
    source: csv
    path: "${MISSING_CSV_DIR}/users.csv"
scenario:
  - name: s1
    protocol: https
    endpoint: /api/items
    mock:
      response:
        status: 200
"#,
        ),
        (
            "data_sources faker field typo",
            r#"
test: strict.faker_field_fail
config:
  mock_strategy: required
  strict_variables: true
data_sources:
  - name: fake_users
    generator: faker
    fields:
      bad: "${$faker.nonexistent_gen()}"
scenario:
  - name: s1
    protocol: https
    endpoint: /api/items
    mock:
      response:
        status: 200
"#,
        ),
    ];

    for (label, yaml) in strict_negative_cases {
        let (store, _tmp) = make_temp_store();
        let (_id, state, _results) = execute_yaml(yaml, store).await;
        match state {
            RunState::Failed(msg) => assert!(
                msg.contains("Unresolved variable(s) in strict mode"),
                "[{label}] expected strict unresolved error, got: {msg}"
            ),
            other => panic!("[{label}] expected RunState::Failed, got {other:?}"),
        }
    }

    // 2. Fail-fast skips retries (records 1 attempt, no sleep) AND honors on_failure transition
    let fail_fast_branch_yaml = r#"
test: strict.fail_fast_branch
config:
  mock_strategy: required
  strict_variables: true
scenario:
  - name: call_missing_var
    protocol: https
    endpoint: /api/orders/${missing_order_id}
    retry:
      max_attempts: 4
      delay: 1s
    mock:
      response:
        status: 200
    on_failure: recover_step

  - name: recover_step
    protocol: script
    script: |
      context.recovered = "yes";
"#;
    let (store_ff, _tmp_ff) = make_temp_store();
    let started = std::time::Instant::now();
    let (_id_ff, state_ff, results_ff) = execute_yaml(fail_fast_branch_yaml, store_ff).await;
    assert!(
        started.elapsed() < std::time::Duration::from_millis(500),
        "strict fail-fast must not burn 1s retry delays"
    );
    assert_eq!(state_ff, RunState::Completed);
    let attempts_for_first: Vec<&StepResult> = results_ff
        .iter()
        .filter(|r| r.step_name == "call_missing_var")
        .collect();
    assert_eq!(attempts_for_first.len(), 1);
    assert!(matches!(
        &attempts_for_first[0].status,
        StepStatus::Failed(msg) if msg.contains("Unresolved variable(s) in strict mode")
    ));
    let recover = results_ff
        .iter()
        .find(|r| r.step_name == "recover_step")
        .unwrap();
    assert_eq!(recover.status, StepStatus::Success);
    assert_eq!(
        recover.context_after.get("recovered").map(String::as_str),
        Some("yes")
    );

    // 3. Positive edge cases in strict mode:
    //    - Escaped $${literal}
    //    - Defined "" and null values
    //    - Raw Rhai backtick `hello ${x}` in protocol: script
    //    - Extracted variable consumed in validate and track_metric
    let positive_yaml = r#"
test: strict.positive_edge_cases
config:
  mock_strategy: required
  strict_variables: true
scenario:
  - name: seed_and_rhai_template
    protocol: script
    script: |
      let who = "strict";
      context.greeting = `hello ${who}`;
      context.empty_val = "";
      typed.row = #{
        nullable: (),
        code: "OK-7"
      };
  - name: call_with_escapes_and_nulls
    protocol: https
    endpoint: /api/strict-ok
    method: POST
    body:
      escaped: "$${keep_literal}"
      empty: "${empty_val}"
      nullable: "${$row.nullable}"
      greeting: "${greeting}"
    mock:
      response:
        status: 200
        body:
          tplEcho: "${$request.body.escaped}"
          outCode: "${$row.code}"
    extract:
      out_code: json.outCode
    validate:
      - response.status == 200
      - json.tplEcho == "$${keep_literal}"
      - json.outCode == "${out_code}"
    track_metric:
      name: extracted_ok
      value: "json.outCode == '${out_code}'"
      dimensions:
        code: "${out_code}"
"#;
    let (store_ok, _tmp_ok) = make_temp_store();
    let (_id_ok, state_ok, results_ok) = execute_yaml(positive_yaml, store_ok).await;
    assert_eq!(state_ok, RunState::Completed);
    assert_eq!(results_ok.len(), 2);
    assert!(results_ok.iter().all(|r| r.status == StepStatus::Success));

    // 4. MCP run_test strict_variables: true overrides YAML omitting strict_variables
    let (store_mcp, _tmp_mcp) = make_temp_store();
    let backend = McpBackend::Embedded {
        profiles: Arc::new(atlasuri::profiles::SledProfileStore::new(store_mcp.clone()).unwrap()),
        testcases: Arc::new(atlasuri::testcases::store::SledTestCaseStore::new(
            store_mcp.clone(),
        )),
        store: store_mcp,
        limiter: Arc::new(RunLimiter::new(10, 100)),
        prometheus: None,
    };
    let permissive_yaml = r#"
test: mcp.strict_override
config:
  mock_strategy: required
scenario:
  - name: s1
    protocol: https
    endpoint: /api/orders
    headers:
      X-Trace-Id: "${MISSING_MCP_TRACE}"
    mock:
      response:
        status: 200
"#;
    let args: std::collections::HashMap<String, Value> = [
        (
            "yaml_content".to_string(),
            Value::String(permissive_yaml.to_string()),
        ),
        ("strict_variables".to_string(), Value::Bool(true)),
        ("wait".to_string(), Value::Bool(true)),
    ]
    .into_iter()
    .collect();
    let raw = backend.handle_tool("run_test", &args).await;
    let resp_json: Value = serde_json::from_str(&raw).unwrap();
    let failed_msg = resp_json["state"]["Failed"].as_str().unwrap_or("");
    assert!(
        failed_msg.contains("Unresolved variable(s) in strict mode")
            && failed_msg.contains("MISSING_MCP_TRACE"),
        "{resp_json}"
    );
}

#[test]
fn test_cli_run_strict_vars_flag() {
    let temp = tempdir().unwrap();
    let plan_path = temp.path().join("strict_cli.yaml");
    let data_dir_strict = temp.path().join("sled_strict");
    let data_dir_permissive = temp.path().join("sled_permissive");

    std::fs::write(
        &plan_path,
        r#"
test: cli.strict_vars
config:
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: s1
    protocol: https
    endpoint: /api/cli
    headers:
      Authorization: "Bearer ${MISSING_CLI_TOKEN}"
    mock:
      response:
        status: 200
        body:
          ok: true
"#,
    )
    .unwrap();

    let bin = env!("CARGO_BIN_EXE_atlasuri");

    // With --strict-vars -> exits non-zero and prints unresolved error in JSON
    let strict_out = std::process::Command::new(bin)
        .env("RUST_LOG", "off")
        .args([
            "run",
            "--plan",
            plan_path.to_str().unwrap(),
            "--strict-vars",
            "--format",
            "json",
            "--data-dir",
            data_dir_strict.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        !strict_out.status.success(),
        "expected non-zero exit with --strict-vars"
    );
    let strict_stdout = String::from_utf8_lossy(&strict_out.stdout);
    let json_start = strict_stdout.find('{').unwrap_or_else(|| {
        panic!("expected JSON in CLI stdout, got: {strict_stdout}");
    });
    let parsed: Value = serde_json::from_str(&strict_stdout[json_start..]).unwrap();
    let failed_msg = parsed["state"]["Failed"].as_str().unwrap_or("");
    assert!(
        failed_msg.contains("Unresolved variable(s) in strict mode")
            && failed_msg.contains("MISSING_CLI_TOKEN"),
        "{parsed}"
    );

    // Without --strict-vars -> exits 0 cleanly (backward-compatible default)
    let permissive_out = std::process::Command::new(bin)
        .env("RUST_LOG", "off")
        .args([
            "run",
            "--plan",
            plan_path.to_str().unwrap(),
            "--format",
            "json",
            "--data-dir",
            data_dir_permissive.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        permissive_out.status.success(),
        "expected exit 0 without --strict-vars, stderr: {}",
        String::from_utf8_lossy(&permissive_out.stderr)
    );
}

#[tokio::test]
async fn test_real_http_strict_variables_blocks_wire_request() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let wire_hits = Arc::new(AtomicUsize::new(0));
    let wire_bodies: Arc<tokio::sync::Mutex<Vec<Value>>> =
        Arc::new(tokio::sync::Mutex::new(Vec::new()));

    let hits_inner = wire_hits.clone();
    let bodies_inner = wire_bodies.clone();
    let server_handle = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            hits_inner.fetch_add(1, Ordering::SeqCst);
            let bodies_cap = bodies_inner.clone();
            tokio::spawn(async move {
                let mut buf = [0u8; 8192];
                if let Ok(n) = socket.read(&mut buf).await
                    && n > 0
                {
                    let req = String::from_utf8_lossy(&buf[..n]);
                    if let Some((_hdr, body_str)) = req.split_once("\r\n\r\n")
                        && let Ok(parsed) = serde_json::from_str::<Value>(body_str.trim())
                    {
                        bodies_cap.lock().await.push(parsed);
                    }
                    let resp_body = r#"{"ok":true}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        resp_body.len(),
                        resp_body
                    );
                    let _ = socket.write_all(resp.as_bytes()).await;
                    let _ = socket.shutdown().await;
                }
            });
        }
    });

    // Sub-case A: Missing variables MUST block wire dispatch completely (wire_hits == 0)
    let (store_block, _tmp_block) = make_temp_store();
    let blocked_yaml = format!(
        r#"
test: real_http.strict_blocks_wire
config:
  mock_strategy: disabled
  strict_variables: true
  virtual_users: 1
scenario:
  - name: seed_secret
    protocol: script
    script: |
      context.known_secret = "super-secret-value-not-leaked";
  - name: send_with_missing_vars
    protocol: http
    endpoint: "http://127.0.0.1:{port}/api/orders"
    method: POST
    headers:
      Authorization: "Bearer ${{MISSING_AUTH_TOKEN}}"
      X-Known-Secret-Header: "${{known_secret}}"
    body:
      orderId: "${{MISSING_ORDER_ID}}"
"#
    );
    let (_id_a, state_a, results_a) = execute_yaml(&blocked_yaml, store_block).await;
    assert_eq!(
        wire_hits.load(Ordering::SeqCst),
        0,
        "Strict mode MUST block wire request before connecting"
    );
    match state_a {
        RunState::Failed(msg) => {
            assert!(
                msg.contains("headers.Authorization (${MISSING_AUTH_TOKEN})"),
                "{msg}"
            );
            assert!(msg.contains("body.orderId (${MISSING_ORDER_ID})"), "{msg}");
            assert!(!msg.contains("super-secret-value-not-leaked"), "{msg}");
        }
        other => panic!("Expected RunState::Failed, got {other:?}"),
    }
    let failed_step = results_a
        .iter()
        .find(|r| r.step_name == "send_with_missing_vars")
        .unwrap();
    assert!(failed_step.response.is_none());

    // Sub-case B: Escaped $${literal} + defined "" + defined null succeed on the real wire
    let (store_ok, _tmp_ok) = make_temp_store();
    let ok_yaml = format!(
        r#"
test: real_http.strict_allows_escapes_and_nulls
config:
  mock_strategy: disabled
  strict_variables: true
  virtual_users: 1
scenario:
  - name: seed_values
    protocol: script
    script: |
      context.empty_str = "";
      typed.nullable_val = ();
  - name: send_live
    protocol: http
    endpoint: "http://127.0.0.1:{port}/api/orders"
    method: POST
    body:
      tpl: "$${{literal_tpl}}"
      empty: "${{empty_str}}"
      nullable: "${{$nullable_val}}"
    validate:
      - response.status == 200
      - json.ok == true
"#
    );
    let (_id_b, state_b, results_b) = execute_yaml(&ok_yaml, store_ok).await;
    server_handle.abort();

    assert_eq!(state_b, RunState::Completed);
    assert!(results_b.iter().all(|r| r.status == StepStatus::Success));
    assert_eq!(wire_hits.load(Ordering::SeqCst), 1);

    let captured = wire_bodies.lock().await;
    assert_eq!(captured.len(), 1);
    assert_eq!(
        captured[0],
        serde_json::json!({
            "tpl": "${literal_tpl}",
            "empty": "",
            "nullable": null
        })
    );
}

#[tokio::test]
async fn test_compound_validate_expressions_regex_null_and_dynamic_errors() {
    let (store, _tmp) = make_temp_store();
    let yaml = r#"
test: validate.compound_mock
config:
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: seed_ctx
    protocol: script
    script: |
      context.prefix = "ORD";
      typed.order = #{ amount: 250, approved: true };

  - name: check_compound_rules
    protocol: https
    endpoint: /api/orders
    mock:
      response:
        status: 201
        headers:
          X-Request-Id: "req-9a8b"
        body:
          orderId: "ORD-0042"
          status: "approved"
          transactionId: null
          literalNull: "null"
          note: "payment settled cleanly"
          approved: true
    validate:
      - (response.status == 200 || response.status == 201) && json.status == "approved"
      - json.orderId =~ "^${prefix}-[0-9]+$" && json.orderId !~ /^INV-\d+$/i
      - header['X-Request-Id'] exists && json.transactionId == null && json.omitted == null && json.transactionId exists && json.omitted !exists
      - json.literalNull == "null" && json.literalNull != null
      - json.note !contains "declined" && json.status !in ["FAILED", "CANCELLED"] && json.approved && context.order.amount > 0
    track_metric:
      name: compound_pass_rate
      value: "json.status == 'approved' && json.orderId =~ /^ORD-\\d+$/ && json.transactionId == null"
"#;

    let (_id, state, results) = execute_yaml(yaml, store).await;
    assert_eq!(state, RunState::Completed);
    assert_eq!(results.len(), 2);
    assert!(results.iter().all(|r| r.status == StepStatus::Success));
    let check_res = results
        .iter()
        .find(|r| r.step_name == "check_compound_rules")
        .unwrap();
    let tm = check_res.tracked_metric.as_ref().unwrap();
    assert_eq!(tm.name, "compound_pass_rate");
    assert!((tm.value - 1.0).abs() < f64::EPSILON);

    // Invalid dynamically interpolated regex under `!` MUST fail loudly (never invert to true)
    let (store_bad, _tmp_bad) = make_temp_store();
    let bad_dyn_yaml = r#"
test: validate.bad_dynamic_regex
config:
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: seed_bad_pattern
    protocol: script
    script: |
      context.bad_pat = "[unclosed";
  - name: call_api
    protocol: https
    endpoint: /api/orders
    retry:
      max_attempts: 3
      delay: 1s
    mock:
      response:
        status: 200
        body:
          id: "ORD-1"
    validate:
      - '!(json.id =~ "${bad_pat}")'
"#;
    let started = std::time::Instant::now();
    let (_id_bad, state_bad, results_bad) = execute_yaml(bad_dyn_yaml, store_bad).await;
    assert!(started.elapsed() < std::time::Duration::from_millis(500));
    assert!(matches!(state_bad, RunState::Failed(_)));
    let call_attempts: Vec<&StepResult> = results_bad
        .iter()
        .filter(|r| r.step_name == "call_api")
        .collect();
    assert_eq!(call_attempts.len(), 1);
    assert!(matches!(
        &call_attempts[0].status,
        StepStatus::Failed(msg) if msg.contains("Invalid validation expression") && msg.contains("Invalid regex pattern")
    ));
}

#[tokio::test]
async fn test_real_http_compound_validate_regex_and_null_wire() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let server_handle = tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let Ok(n) = socket.read(&mut buf).await else {
                    return;
                };
                if n == 0 {
                    return;
                }
                let req = String::from_utf8_lossy(&buf[..n]);
                let first_line = req.lines().next().unwrap_or("");
                let (status_line, body) = if first_line.contains("/not-found") {
                    (
                        "404 Not Found",
                        r#"{"transactionId":null,"errorCode":"NOT_FOUND","traceId":"TR-a1b2c3d4","message":"order record not present"}"#,
                    )
                } else {
                    (
                        "200 OK",
                        r#"{"orderId":"ORD-90210","status":"confirmed","amount":199.5,"note":"ok"}"#,
                    )
                };
                let resp = format!(
                    "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = socket.write_all(resp.as_bytes()).await;
                let _ = socket.shutdown().await;
            });
        }
    });

    let (store, _tmp) = make_temp_store();
    let yaml = format!(
        r#"
test: real_http.compound_validate
config:
  mock_strategy: disabled
  virtual_users: 1
scenario:
  - name: check_ok_order
    protocol: http
    endpoint: "http://127.0.0.1:{port}/orders/1"
    validate:
      - (response.status == 200 || response.status == 201) && json.orderId =~ /^ORD-[0-9]{{5}}$/
      - json.status !in ["FAILED", "REJECTED"] && json.note !contains "error"
      - json.transactionId == null && json.transactionId !exists

  - name: check_404_compound
    protocol: http
    endpoint: "http://127.0.0.1:{port}/not-found"
    validate:
      - (response.status == 404 || response.status == 410) && json.transactionId == null && !(json.errorCode !in ["NOT_FOUND", "GONE"]) && json.traceId =~ /^tr-[a-f0-9]{{8}}$/i
      - json.transactionId exists && json.errorCode !~ /^ERR_INTERNAL_/
"#
    );

    let (_id, state, results) = execute_yaml(&yaml, store).await;
    server_handle.abort();

    assert_eq!(state, RunState::Completed);
    assert_eq!(results.len(), 2);
    assert!(results.iter().all(|r| r.status == StepStatus::Success));
}

#[tokio::test]
async fn test_delay_and_poll_until_mock_persistence_exhaustion_and_branching() {
    // 1. Delay + conditional poll succeeds on attempt 3 with final-only Sled persistence
    let (store, _tmp) = make_temp_store();
    let yaml = r#"
test: workflow.delay_and_poll_mock
config:
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: seed_wait
    protocol: script
    script: |
      context.wait_time = "30ms";
      context.wf_id = "WF-9001";

  - name: fixed_delay
    delay: "${wait_time}"

  - name: wait_for_payment
    poll:
      interval: 100ms
      within: 5s
      max_attempts: 5
      backoff: linear
      jitter: 0.1
      until:
        - response.status == 200 && json.state == "PAYMENT_COMPLETED"
    protocol: http
    endpoint: "/api/workflows/${wf_id}"
    mock:
      responses:
        - status: 404
          body:
            state: "NOT_READY"
        - status: 202
          body:
            state: "PENDING"
        - status: 200
          body:
            state: "PAYMENT_COMPLETED"
            txId: "TX-4421"
            api_secret: "poll-secret-val"
    extract:
      payment_tx: json.txId

  - name: send_signal
    protocol: https
    endpoint: "/api/workflows/${wf_id}/signal"
    method: POST
    body:
      txId: "${payment_tx}"
    mock:
      response:
        status: 200
        body:
          signaled: true
    validate:
      - json.signaled == true
"#;

    let (_id, state, results) = execute_yaml(yaml, store).await;
    assert_eq!(state, RunState::Completed);

    // CRITICAL: Poll must persist ONLY ONE final StepResult (not 3 intermediate rows)
    let poll_results: Vec<&StepResult> = results
        .iter()
        .filter(|r| r.step_name == "wait_for_payment")
        .collect();
    assert_eq!(poll_results.len(), 1);
    assert_eq!(poll_results[0].status, StepStatus::Success);
    assert_eq!(poll_results[0].retry_attempt, 3);
    assert!(poll_results[0].latency_ms >= 200);
    // Response JSON secrets redacted in final poll trace
    assert_eq!(
        poll_results[0]
            .response
            .as_ref()
            .unwrap()
            .body
            .as_ref()
            .unwrap()["api_secret"],
        "[REDACTED]"
    );

    let delay_res = results
        .iter()
        .find(|r| r.step_name == "fixed_delay")
        .unwrap();
    assert_eq!(delay_res.status, StepStatus::Success);
    assert!(delay_res.latency_ms >= 25);

    let sig_res = results
        .iter()
        .find(|r| r.step_name == "send_signal")
        .unwrap();
    assert_eq!(sig_res.status, StepStatus::Success);
    assert_eq!(
        sig_res.context_before.get("payment_tx").map(String::as_str),
        Some("TX-4421")
    );

    // 2. Poll exhaustion by max_attempts persists 1 failed StepResult and triggers on_failure branch
    let (store_ex, _tmp_ex) = make_temp_store();
    let exhaust_yaml = r#"
test: workflow.poll_exhausted
config:
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: wait_never_ready
    poll:
      interval: 100ms
      within: 5s
      max_attempts: 2
      until:
        - json.ready == true
    protocol: https
    endpoint: /api/status
    mock:
      response:
        status: 200
        body:
          ready: false
    on_failure: handle_timeout

  - name: handle_timeout
    protocol: script
    script: |
      context.timed_out = "yes";
"#;
    let (_id_ex, state_ex, results_ex) = execute_yaml(exhaust_yaml, store_ex).await;
    assert_eq!(state_ex, RunState::Completed);
    let ex_poll: Vec<&StepResult> = results_ex
        .iter()
        .filter(|r| r.step_name == "wait_never_ready")
        .collect();
    assert_eq!(ex_poll.len(), 1);
    assert_eq!(ex_poll[0].retry_attempt, 2);
    assert!(matches!(
        &ex_poll[0].status,
        StepStatus::Failed(msg) if msg.contains("Poll exhausted after 2 attempt(s)")
    ));
    let timeout_step = results_ex
        .iter()
        .find(|r| r.step_name == "handle_timeout")
        .unwrap();
    assert_eq!(
        timeout_step
            .context_after
            .get("timed_out")
            .map(String::as_str),
        Some("yes")
    );

    // 3. Strict unresolved variable inside poll fails fast on attempt 1 without waiting
    let (store_st, _tmp_st) = make_temp_store();
    let strict_poll_yaml = r#"
test: workflow.poll_strict_fast_fail
config:
  mock_strategy: required
  strict_variables: true
scenario:
  - name: poll_missing
    poll:
      interval: 1s
      within: 5s
      max_attempts: 4
      until:
        - response.status == 200
    protocol: https
    endpoint: "/api/orders/${missing_order}"
    mock:
      response:
        status: 200
"#;
    let t0 = std::time::Instant::now();
    let (_id_st, state_st, results_st) = execute_yaml(strict_poll_yaml, store_st).await;
    assert!(t0.elapsed() < std::time::Duration::from_millis(500));
    assert!(matches!(
        state_st,
        RunState::Failed(ref msg) if msg.contains("Unresolved variable(s) in strict mode")
    ));
    assert_eq!(results_st.len(), 1);
    assert_eq!(results_st[0].retry_attempt, 1);
}

#[tokio::test]
async fn test_real_http_delay_and_poll_until_state_machine_wire() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let status_hits = Arc::new(AtomicUsize::new(0));
    let signal_bodies: Arc<tokio::sync::Mutex<Vec<Value>>> =
        Arc::new(tokio::sync::Mutex::new(Vec::new()));

    let hits_inner = status_hits.clone();
    let sig_inner = signal_bodies.clone();
    let server_handle = tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let hits = hits_inner.clone();
            let sigs = sig_inner.clone();
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let Ok(n) = socket.read(&mut buf).await else {
                    return;
                };
                if n == 0 {
                    return;
                }
                let req = String::from_utf8_lossy(&buf[..n]);
                let first_line = req.lines().next().unwrap_or("");

                let (status_line, body) = if first_line.contains("/status") {
                    let call_num = hits.fetch_add(1, Ordering::SeqCst) + 1;
                    match call_num {
                        1 => ("503 Service Unavailable", r#"{"state":"STARTING"}"#),
                        2 => ("200 OK", r#"{"state":"PAYMENT_PENDING","txId":null}"#),
                        _ => (
                            "200 OK",
                            r#"{"state":"PAYMENT_COMPLETED","txId":"TX-8842"}"#,
                        ),
                    }
                } else if first_line.contains("/signal") {
                    if let Some((_, body_str)) = req.split_once("\r\n\r\n")
                        && let Ok(parsed) = serde_json::from_str::<Value>(body_str.trim())
                    {
                        sigs.lock().await.push(parsed);
                    }
                    ("200 OK", r#"{"ack":true}"#)
                } else {
                    ("404 Not Found", r#"{"error":"unknown route"}"#)
                };

                let resp = format!(
                    "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = socket.write_all(resp.as_bytes()).await;
                let _ = socket.shutdown().await;
            });
        }
    });

    let (store, _tmp) = make_temp_store();
    let yaml = format!(
        r#"
test: real_http.delay_and_poll_wire
config:
  mock_strategy: disabled
  virtual_users: 1
scenario:
  - name: settle_delay
    delay: 100ms

  - name: poll_payment_state
    poll:
      interval: 100ms
      within: 5s
      max_attempts: 6
      until:
        - response.status == 200 && json.state == "PAYMENT_COMPLETED" && json.txId != null
    protocol: http
    endpoint: "http://127.0.0.1:{port}/status"
    method: GET
    extract:
      txId: json.txId

  - name: send_completion_signal
    protocol: http
    endpoint: "http://127.0.0.1:{port}/signal"
    method: POST
    body:
      txId: "${{txId}}"
    validate:
      - response.status == 200
      - json.ack == true
"#
    );

    let (_id, state, results) = execute_yaml(&yaml, store).await;
    server_handle.abort();

    assert_eq!(state, RunState::Completed);
    assert_eq!(status_hits.load(Ordering::SeqCst), 3);
    assert_eq!(results.len(), 3);
    assert!(results.iter().all(|r| r.status == StepStatus::Success));

    let poll_res = results
        .iter()
        .find(|r| r.step_name == "poll_payment_state")
        .unwrap();
    assert_eq!(poll_res.retry_attempt, 3);

    let sigs = signal_bodies.lock().await;
    assert_eq!(sigs.len(), 1);
    assert_eq!(sigs[0], serde_json::json!({ "txId": "TX-8842" }));
}

#[tokio::test]
async fn test_response_ok_normalizes_status_in_validation_polling_and_metrics() {
    let (store, _tmp) = make_temp_store();
    let yaml = r#"
test: protocols.response_ok
config:
  mock_strategy: required
  strict_variables: true
scenario:
  - name: accepted_with_no_body
    protocol: http
    validate: [response.ok, response.status == 204]
    track_metric:
      name: accepted
      value: response.ok
    mock:
      response: {status: 204}
  - name: wait_for_payload
    protocol: http
    expect_response: true
    poll:
      interval: 100ms
      within: 2s
      max_attempts: 2
      until: [response.ok]
    track_metric:
      name: ready
      value: response.ok == true
      dimensions: {has_reply: response.ok}
    mock:
      responses:
        - {status: 204}
        - {status: 200, body: {ready: true}}
  - name: ldap_success
    protocol: ldap
    validate: [response.ok, response.status == 0]
    mock:
      response: {status: 0}
  - name: grpc_success
    protocol: grpc
    expect_response: true
    validate: [response.ok, response.status == 0]
    mock:
      response: {status: 0, message: {}}
  - name: kafka_publish
    protocol: kafka
    topic: orders
    validate: [response.ok]
    mock:
      response: {status: 200}
  - name: no_kafka_match_expected
    protocol: kafka
    mode: observe
    topic: orders
    within: {since: kafka_publish, duration: 1s}
    observe: {absent: true}
    validate: [response.ok, response.status == 204]
    mock:
      response: {status: 204}
  - name: expected_grpc_error
    protocol: grpc
    validate: ['!response.ok', response.status == 5]
    track_metric:
      name: grpc_ok
      value: response.ok
    mock:
      response: {status: 5}
  - name: expected_http_redirect
    protocol: http
    validate: ['!response.ok', response.status == 302]
    mock:
      response: {status: 302}
  - name: expected_http_error
    protocol: http
    validate: ['!response.ok']
    mock:
      response: {status: 404}
"#;

    let (_, state, results) = execute_yaml(yaml, store).await;
    assert_eq!(state, RunState::Completed, "{results:?}");
    assert_eq!(results.len(), 9);
    let step = |name| {
        results
            .iter()
            .find(|result| result.step_name == name)
            .unwrap()
    };
    assert_eq!(step("wait_for_payload").retry_attempt, 2);
    for (name, expected) in [
        ("accepted_with_no_body", 1.0),
        ("wait_for_payload", 1.0),
        ("expected_grpc_error", 0.0),
    ] {
        let metric = step(name).tracked_metric.as_ref().unwrap();
        assert!(metric.is_boolean);
        assert_eq!(metric.value, expected);
    }
    let metric = step("wait_for_payload").tracked_metric.as_ref().unwrap();
    assert_eq!(
        metric.dimensions.get("has_reply").map(String::as_str),
        Some("true")
    );
}

#[tokio::test]
async fn test_expected_response_fails_on_empty_http_reply() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        for _ in 0..2 {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0; 4096];
            assert_ne!(socket.read(&mut request).await.unwrap(), 0);
            socket
                .write_all(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
                .await
                .unwrap();
        }
    });

    let (store, _tmp) = make_temp_store();
    let yaml = format!(
        r#"
test: protocols.response_expected
config:
  mock_strategy: disabled
  trace_mode: full
scenario:
  - name: optional_payload
    protocol: http
    endpoint: http://127.0.0.1:{port}/
    validate: [response.ok]
  - name: required_payload
    protocol: http
    endpoint: http://127.0.0.1:{port}/
    expect_response: true
    validate: ['!response.ok']
    track_metric:
      name: reply_ok
      value: response.ok
"#
    );

    let (_, state, results) = execute_yaml(&yaml, store).await;
    server.abort();
    assert!(matches!(state, RunState::Failed(_)), "{results:?}");
    assert_eq!(results.len(), 2);
    assert_eq!(results[0].status, StepStatus::Success);
    let required = &results[1];
    assert_eq!(required.step_name, "required_payload");
    assert!(matches!(&required.status, StepStatus::Failed(reason)
        if reason.contains("Expected a response payload")));
    assert_eq!(required.response.as_ref().unwrap().status_code, 204);
    assert!(required.validations[0].passed);
    let metric = required.tracked_metric.as_ref().unwrap();
    assert!(metric.is_boolean);
    assert_eq!(metric.value, 0.0);
}
