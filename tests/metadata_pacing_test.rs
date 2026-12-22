use atlasuri::dsl::dsl_parser::TestPlan;
use atlasuri::engine::compiler::Compiler;
use atlasuri::engine::config::StorageConfig;
use atlasuri::engine::context::VuContext;
use atlasuri::engine::manager::RunManager;
use atlasuri::engine::state::{RunState, StepResult, StepStatus};
use atlasuri::engine::storage::SqlStore;
use std::collections::HashMap;
use std::sync::Arc;
use tempfile::tempdir;

#[test]
fn metadata_is_typed_reserved_and_strict() {
    let mut ctx = VuContext::new("run-42".into(), 3);
    ctx.iteration = 5;
    ctx.env = "stage".into();
    ctx.set("vu.id".into(), "spoof".into());
    let extras = [("$vu.id".to_string(), "spoof".to_string())]
        .into_iter()
        .collect();
    assert_eq!(
        ctx.interpolate_with_extras("${$vu.id}/${$vu.iteration}/${$run.id}/${$env}", &extras),
        "3/5/run-42/stage"
    );
    assert_eq!(
        ctx.resolve_typed_expression("$vu.id", &HashMap::new()),
        Some(serde_json::json!(3))
    );
    assert_eq!(
        ctx.resolve_typed_expression("$vu.iteration", &HashMap::new()),
        Some(serde_json::json!(5))
    );
    assert!(ctx.try_interpolate("${$vu.unknown}").is_err());
    ctx.reset_for_next_iteration();
    assert_eq!(ctx.interpolate("${$run.id}/${$env}"), "run-42/stage");
}

#[test]
fn invalid_think_times_fail_compilation() {
    for setting in [
        "config: {think_time: bad}\nscenario:\n  - name: a\n    protocol: http\n",
        "scenario:\n  - name: a\n    protocol: http\n    think_time: -1s\n",
        "scenario:\n  - name: loop\n    loop: {count: 1}\n    do: {protocol: http, think_time: bad}\n",
    ] {
        let plan = TestPlan::from_yaml_str(&format!("test: bad.think\n{setting}")).unwrap();
        assert!(Compiler::compile(&plan).is_err(), "{setting}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metadata_and_pacing_preserve_step_metrics_and_iterations() {
    let yaml = r#"
test: metadata.pacing
config: {env: stage, virtual_users: 2, iterations: 2, strict_variables: true, mock_strategy: required, think_time: 200ms}
scenario:
  - name: send
    protocol: http
    method: POST
    endpoint: https://example.invalid
    body: {vu: "${$vu.id}", iteration: "${$vu.iteration}", run: "${$run.id}", env: "${$env}"}
    mock: {response: {status: 200}}
  - name: script
    protocol: script
    think_time: 0ms
    script: |
      if vu.id < 0 || vu.iteration < 0 || run.id == "" || env != "stage" { throw "bad metadata"; }
      typed.script_vu = vu.id;
      typed.script_iteration = vu.iteration;
"#;
    let plan = Compiler::compile(&TestPlan::from_yaml_str(yaml).unwrap()).unwrap();
    let run_id = plan.run_id.clone();
    let tmp = tempdir().unwrap();
    let config = StorageConfig {
        data_dir: tmp.path().into(),
        ..Default::default()
    };
    let store = Arc::new(SqlStore::new(&config).unwrap());
    store
        .store_run(&run_id, &serde_json::to_string(&plan).unwrap())
        .unwrap();
    let start = std::time::Instant::now();
    RunManager::new(plan, store.clone())
        .execute()
        .await
        .unwrap();
    assert!(start.elapsed() >= std::time::Duration::from_millis(350));
    let state: RunState =
        serde_json::from_str(&store.get_run_state(&run_id).unwrap().unwrap()).unwrap();
    assert_eq!(state, RunState::Completed);
    let results: Vec<StepResult> = store
        .get_run_results(&run_id)
        .unwrap()
        .iter()
        .map(|v| serde_json::from_str(v).unwrap())
        .collect();
    assert_eq!(results.len(), 8);
    for result in &results {
        assert_eq!(result.status, StepStatus::Success);
        assert!(
            result.latency_ms < 150,
            "pacing leaked into latency: {result:?}"
        );
        if result.step_name == "send" {
            let body = result.request.as_ref().unwrap().body.as_ref().unwrap();
            assert_eq!(body["vu"], serde_json::json!(result.vu_id));
            assert_eq!(body["iteration"], serde_json::json!(result.iteration));
            assert_eq!(body["run"], run_id);
            assert_eq!(body["env"], "stage");
        }
    }
    let summary: serde_json::Value =
        serde_json::from_str(&store.get_run_summary(&run_id).unwrap().unwrap()).unwrap();
    assert_eq!(summary["total_steps"], 8);
    assert!(summary["p99_latency_ms"].as_u64().unwrap() < 150);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn async_dispatch_is_paced_without_creating_extra_results() {
    let yaml = r#"
test: pacing.async
config: {mock_strategy: required, think_time: 200ms}
scenario:
  - name: first
    protocol: http
    async: true
    mock: {response: {status: 200}}
  - name: second
    protocol: http
    think_time: 0ms
    mock: {response: {status: 200}}
"#;
    let plan = Compiler::compile(&TestPlan::from_yaml_str(yaml).unwrap()).unwrap();
    let run_id = plan.run_id.clone();
    let tmp = tempdir().unwrap();
    let store = Arc::new(
        SqlStore::new(&StorageConfig {
            data_dir: tmp.path().into(),
            ..Default::default()
        })
        .unwrap(),
    );
    store
        .store_run(&run_id, &serde_json::to_string(&plan).unwrap())
        .unwrap();
    let start = std::time::Instant::now();
    RunManager::new(plan, store.clone())
        .execute()
        .await
        .unwrap();
    assert!(start.elapsed() >= std::time::Duration::from_millis(180));
    let results: Vec<StepResult> = store
        .get_run_results(&run_id)
        .unwrap()
        .iter()
        .map(|v| serde_json::from_str(v).unwrap())
        .collect();
    assert_eq!(results.len(), 2);
    let first = results.iter().find(|r| r.step_name == "first").unwrap();
    let second = results.iter().find(|r| r.step_name == "second").unwrap();
    assert!((second.executed_at - first.executed_at).num_milliseconds() >= 100);
    assert!(
        results
            .iter()
            .all(|r| r.status == StepStatus::Success && r.latency_ms < 150)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deadline_interrupts_think_time() {
    let yaml = r#"
test: pacing.deadline
config: {mock_strategy: required, duration: 150ms, think_time: 5s, trace_mode: full}
scenario:
  - name: request
    protocol: http
    mock: {response: {status: 200}}
"#;
    let plan = Compiler::compile(&TestPlan::from_yaml_str(yaml).unwrap()).unwrap();
    let run_id = plan.run_id.clone();
    let tmp = tempdir().unwrap();
    let store = Arc::new(
        SqlStore::new(&StorageConfig {
            data_dir: tmp.path().into(),
            ..Default::default()
        })
        .unwrap(),
    );
    store
        .store_run(&run_id, &serde_json::to_string(&plan).unwrap())
        .unwrap();
    let start = std::time::Instant::now();
    RunManager::new(plan, store.clone())
        .execute()
        .await
        .unwrap();
    assert!(start.elapsed() < std::time::Duration::from_secs(2));
    let results: Vec<StepResult> = store
        .get_run_results(&run_id)
        .unwrap()
        .iter()
        .map(|v| serde_json::from_str(v).unwrap())
        .collect();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].status, StepStatus::Success);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metadata_is_sent_over_http_wire() {
    use actix_web::{App, HttpResponse, HttpServer, web};
    let received = Arc::new(std::sync::Mutex::new(Vec::<serde_json::Value>::new()));
    let received_server = received.clone();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let server = HttpServer::new(move || {
        let received = received_server.clone();
        App::new().route(
            "/",
            web::post().to(move |body: web::Json<serde_json::Value>| {
                let received = received.clone();
                async move {
                    received.lock().unwrap().push(body.into_inner());
                    HttpResponse::Ok().finish()
                }
            }),
        )
    })
    .workers(1)
    .listen(listener)
    .unwrap()
    .run();
    let handle = server.handle();
    tokio::spawn(server);
    let yaml = format!(
        r#"
test: metadata.wire
config: {{env: stage, virtual_users: 2, iterations: 2, strict_variables: true, mock_strategy: disabled, think_time: 10ms}}
scenario:
  - name: send
    protocol: http
    method: POST
    endpoint: http://{address}/
    body: {{vu: "${{$vu.id}}", iteration: "${{$vu.iteration}}", run: "${{$run.id}}", env: "${{$env}}"}}
"#
    );
    let plan = Compiler::compile(&TestPlan::from_yaml_str(&yaml).unwrap()).unwrap();
    let run_id = plan.run_id.clone();
    let tmp = tempdir().unwrap();
    let store = Arc::new(
        SqlStore::new(&StorageConfig {
            data_dir: tmp.path().into(),
            ..Default::default()
        })
        .unwrap(),
    );
    store
        .store_run(&run_id, &serde_json::to_string(&plan).unwrap())
        .unwrap();
    RunManager::new(plan, store).execute().await.unwrap();
    let values = received.lock().unwrap().clone();
    assert_eq!(values.len(), 4);
    for vu in 0..2 {
        for iteration in 0..2 {
            assert!(
                values.iter().any(|v| v["vu"] == vu
                    && v["iteration"] == iteration
                    && v["run"] == run_id
                    && v["env"] == "stage"),
                "{values:?}"
            );
        }
    }
    handle.stop(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancellation_interrupts_think_time() {
    use atlasuri::engine::worker::VuWorker;
    use tokio_util::sync::CancellationToken;
    let plan = Compiler::compile(&TestPlan::from_yaml_str("test: pacing.cancel\nconfig: {mock_strategy: required, think_time: 5s}\nscenario:\n  - name: send\n    protocol: http\n    mock: {response: {status: 200}}\n").unwrap()).unwrap();
    let run_id = plan.run_id.clone();
    let tmp = tempdir().unwrap();
    let store = Arc::new(
        SqlStore::new(&StorageConfig {
            data_dir: tmp.path().into(),
            ..Default::default()
        })
        .unwrap(),
    );
    store
        .store_run(&run_id, &serde_json::to_string(&plan).unwrap())
        .unwrap();
    let token = CancellationToken::new();
    let mut worker =
        VuWorker::new(0, Arc::new(plan), store.clone()).with_cancellation(token.clone());
    let task = tokio::spawn(async move { worker.run().await });
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            if !store.get_run_results(&run_id).unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    token.cancel();
    tokio::time::timeout(std::time::Duration::from_secs(1), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn rhai_metadata_is_read_only() {
    use atlasuri::engine::protocol::{ProtocolExecutor, ScriptExecutor};
    let mut ctx = VuContext::new("run-original".into(), 4);
    for script in [
        "vu.id = 12;",
        "vu.iteration = 2;",
        "run.id = \"changed\";",
        "env = \"changed\";",
    ] {
        let yaml = format!(
            "test: script.readonly\nscenario:\n  - name: script\n    protocol: script\n    script: '{}'\n",
            script
        );
        let plan = TestPlan::from_yaml_str(&yaml).unwrap();
        assert!(
            ScriptExecutor
                .execute(&plan.scenario[0], &mut ctx)
                .await
                .is_err(),
            "script accepted: {script}"
        );
        assert_eq!(ctx.vu_id, 4);
        assert_eq!(ctx.iteration, 0);
        assert_eq!(ctx.run_id, "run-original");
        assert_eq!(ctx.env, "default");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn parallel_group_latency_excludes_branch_pacing() {
    let yaml = r#"
test: pacing.parallel
config: {mock_strategy: required, think_time: 250ms, trace_mode: full}
scenario:
  - name: fork
    parallel:
      - - name: paced
          protocol: http
          mock: {response: {status: 200}}
      - - name: unpaced
          protocol: http
          think_time: 0ms
          mock: {response: {status: 200, latency: 100ms}}
"#;
    let plan = Compiler::compile(&TestPlan::from_yaml_str(yaml).unwrap()).unwrap();
    let run_id = plan.run_id.clone();
    let tmp = tempdir().unwrap();
    let store = Arc::new(
        SqlStore::new(&StorageConfig {
            data_dir: tmp.path().into(),
            ..Default::default()
        })
        .unwrap(),
    );
    store
        .store_run(&run_id, &serde_json::to_string(&plan).unwrap())
        .unwrap();
    let start = std::time::Instant::now();
    RunManager::new(plan, store.clone())
        .execute()
        .await
        .unwrap();
    assert!(start.elapsed() >= std::time::Duration::from_millis(220));
    let results: Vec<StepResult> = store
        .get_run_results(&run_id)
        .unwrap()
        .iter()
        .map(|v| serde_json::from_str(v).unwrap())
        .collect();
    assert_eq!(results.len(), 3);
    let group = results.iter().find(|r| r.step_name == "fork").unwrap();
    assert!(
        group.latency_ms >= 70,
        "active branch time was lost: {group:?}"
    );
    assert!(
        results
            .iter()
            .all(|r| r.status == StepStatus::Success && r.latency_ms < 180),
        "{results:?}"
    );
    let summary: serde_json::Value =
        serde_json::from_str(&store.get_run_summary(&run_id).unwrap().unwrap()).unwrap();
    assert!(
        summary["p99_latency_ms"].as_u64().unwrap() < 180,
        "{summary}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelling_final_async_pace_aborts_pending_request() {
    use atlasuri::engine::worker::VuWorker;
    use tokio_util::sync::CancellationToken;
    let yaml = "test: pacing.async_cancel\nconfig: {mock_strategy: required, think_time: 5s}\nscenario:\n  - name: send\n    protocol: http\n    async: true\n    mock: {response: {status: 200, latency: 3s}}\n";
    let plan = Compiler::compile(&TestPlan::from_yaml_str(yaml).unwrap()).unwrap();
    let run_id = plan.run_id.clone();
    let tmp = tempdir().unwrap();
    let store = Arc::new(
        SqlStore::new(&StorageConfig {
            data_dir: tmp.path().into(),
            ..Default::default()
        })
        .unwrap(),
    );
    store
        .store_run(&run_id, &serde_json::to_string(&plan).unwrap())
        .unwrap();
    let token = CancellationToken::new();
    let mut worker = VuWorker::new(0, Arc::new(plan), store).with_cancellation(token.clone());
    let task = tokio::spawn(async move { worker.run().await });
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    token.cancel();
    tokio::time::timeout(std::time::Duration::from_secs(1), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancellation_stops_parallel_branch_before_the_next_step() {
    use atlasuri::engine::worker::VuWorker;
    use tokio_util::sync::CancellationToken;
    let yaml = r#"
test: pacing.parallel_cancel
config: {mock_strategy: required, think_time: 5s, trace_mode: full}
scenario:
  - name: fork
    parallel:
      - - name: first
          protocol: http
          mock: {response: {status: 200}}
        - name: second
          protocol: http
          mock: {response: {status: 200}}
"#;
    let plan = Compiler::compile(&TestPlan::from_yaml_str(yaml).unwrap()).unwrap();
    let run_id = plan.run_id.clone();
    let tmp = tempdir().unwrap();
    let store = Arc::new(
        SqlStore::new(&StorageConfig {
            data_dir: tmp.path().into(),
            ..Default::default()
        })
        .unwrap(),
    );
    store
        .store_run(&run_id, &serde_json::to_string(&plan).unwrap())
        .unwrap();
    let token = CancellationToken::new();
    let mut worker =
        VuWorker::new(0, Arc::new(plan), store.clone()).with_cancellation(token.clone());
    let task = tokio::spawn(async move { worker.run().await });
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            if !store.get_run_results(&run_id).unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    token.cancel();
    tokio::time::timeout(std::time::Duration::from_secs(1), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let results: Vec<StepResult> = store
        .get_run_results(&run_id)
        .unwrap()
        .iter()
        .map(|v| serde_json::from_str(v).unwrap())
        .collect();
    assert!(results.iter().any(|r| r.step_name == "first"));
    assert!(
        !results.iter().any(|r| r.step_name == "second"),
        "{results:?}"
    );
}
