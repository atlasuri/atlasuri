use crate::admin::api::ReplayConfigOverrides;
use crate::admin::metrics::PrometheusMetrics;
use crate::admin::server::{LimitExceeded, RunLimiter, estimated_plan_duration};
use crate::dsl::dsl_parser::TestPlan;
use crate::dsl::globals::inspect_yaml_header;
use crate::engine::compiler::{
    Compiler, scrub_plan_for_storage, validate_profile_references_with_vars,
};
use crate::engine::manager::RunManager;
use crate::engine::state::RunState;
use crate::engine::storage::sql_store::SqlStore;
use crate::profiles::{CompositeSecretResolver, ProfileRegistry, SledProfileStore, normalize_env};
use crate::testcases::models::{
    SuiteRecord, SuiteRunMember, SuiteRunRecord, SuiteRunState, TestCaseError,
};
use crate::testcases::store::SledTestCaseStore;
use chrono::Utc;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;
use tracing::error;
use uuid::Uuid;

/// Shared runtime dependencies needed to execute managed test cases and suites.
#[derive(Clone)]
pub struct TestExecutionContext {
    pub store: Arc<SqlStore>,
    pub profiles: Arc<SledProfileStore>,
    pub testcases: Arc<SledTestCaseStore>,
    pub limiter: Arc<RunLimiter>,
    pub prometheus: Option<Arc<PrometheusMetrics>>,
    pub run_runtime: Option<tokio::runtime::Handle>,
}

impl TestExecutionContext {
    /// Returns a multi-threaded Tokio runtime handle safe for dispatching `RunManager`.
    #[must_use]
    pub fn run_runtime_handle(&self) -> tokio::runtime::Handle {
        if let Some(handle) = &self.run_runtime
            && handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread
        {
            return handle.clone();
        }
        crate::engine::manager::multi_thread_runtime_handle()
    }
}

/// Optional execution parameters for launching a managed test case run.
#[derive(Debug, Clone, Default)]
pub struct RunTestCaseOptions {
    pub version: Option<u32>,
    pub env: Option<String>,
    pub strict_variables: Option<bool>,
    pub variables: Option<HashMap<String, String>>,
    pub overrides: Option<ReplayConfigOverrides>,
    pub requests: HashMap<String, crate::engine::request_overrides::HttpRequestOverride>,
    pub suite_run_id: Option<String>,
    pub schedule_id: Option<String>,
}

/// Handle returned immediately after a managed test case run is admitted and spawned.
pub struct LaunchedTestCaseRun {
    pub run_id: String,
    pub namespace: String,
    pub test_case_id: String,
    pub test_case_version: u32,
    pub handle: JoinHandle<String>,
}

/// Failure modes when attempting to launch a managed test case or suite run.
#[derive(Debug)]
pub enum LaunchError {
    NotFound(String),
    Validation(String),
    LimiterExceeded(LimitExceeded),
    Storage(String),
}

impl std::fmt::Display for LaunchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotFound(m) | Self::Validation(m) | Self::Storage(m) => write!(f, "{m}"),
            Self::LimiterExceeded(e) => write!(f, "Concurrency limit exceeded: {e}"),
        }
    }
}

impl From<TestCaseError> for LaunchError {
    fn from(err: TestCaseError) -> Self {
        match err {
            TestCaseError::NotFound(m) => Self::NotFound(m),
            TestCaseError::Validation(m)
            | TestCaseError::AlreadyExists(m)
            | TestCaseError::Conflict { message: m, .. } => Self::Validation(m),
            TestCaseError::Storage(m) => Self::Storage(m),
        }
    }
}

/// Validates and applies optional config overrides on top of a compiled execution plan.
pub fn validate_and_apply_overrides(
    exec_plan: &mut crate::engine::state::ExecutionPlan,
    opts: &RunTestCaseOptions,
) -> Result<(), String> {
    if let Some(ov) = &opts.overrides {
        if let Some(vus) = ov.virtual_users {
            if vus == 0 {
                return Err("virtual_users must be >= 1".to_string());
            }
            exec_plan.config.virtual_users = vus;
        }
        if let Some(strategy) = &ov.mock_strategy {
            if !matches!(strategy.as_str(), "auto" | "disabled" | "required") {
                return Err(format!(
                    "Invalid mock_strategy '{strategy}': expected 'auto', 'disabled', or 'required'"
                ));
            }
            exec_plan.config.mock_strategy = strategy.clone();
        }
        if let Some(mode) = &ov.trace_mode {
            if !matches!(mode.as_str(), "full" | "failures_only" | "off") {
                return Err(format!(
                    "Invalid trace_mode '{mode}': expected 'full', 'failures_only', or 'off'"
                ));
            }
            exec_plan.config.trace_mode = mode.clone();
        }
        if let Some(strict) = ov.strict_variables {
            exec_plan.config.strict_variables = strict;
        }
        if let Some(fail_http) = ov.fail_on_http_error {
            exec_plan.config.fail_on_http_error = fail_http;
        }
        if let Some(t) = ov.timeout_ms {
            if t == 0 {
                return Err("timeout_ms must be >= 1".to_string());
            }
            exec_plan.config.timeout_ms = t;
        }
        if let Some(st) = ov.step_timeout_ms {
            if st == 0 {
                return Err("step_timeout_ms must be >= 1".to_string());
            }
            exec_plan.config.step_timeout_ms = st;
        }
        if let Some(env_name) = ov.env.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            exec_plan.config.env = env_name.to_string();
        }
    }

    if let Some(strict) = opts.strict_variables {
        exec_plan.config.strict_variables = strict;
    }
    if let Some(env_name) = opts.env.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        exec_plan.config.env = env_name.to_string();
    }
    if let Some(vars) = &opts.variables {
        for (k, v) in vars {
            exec_plan.initial_variables.insert(k.clone(), v.clone());
        }
    }
    Ok(())
}

/// Compiles, validates, admits via `RunLimiter`, and spawns execution for a managed test case.
pub async fn launch_test_case_run(
    ctx: &TestExecutionContext,
    test_case_id: &str,
    opts: RunTestCaseOptions,
) -> Result<LaunchedTestCaseRun, LaunchError> {
    let tc = ctx.testcases.get_test_case(test_case_id)?;
    let (pinned_version, yaml_content, default_env) = if let Some(v) = opts.version {
        let ver = ctx.testcases.get_test_case_version(test_case_id, v)?;
        (ver.version, ver.yaml_content, ver.env)
    } else {
        (tc.version, tc.yaml_content.clone(), tc.env.clone())
    };

    let profile_registry = Arc::new(ProfileRegistry::new(Some(Arc::clone(&ctx.profiles)), None));
    let header =
        inspect_yaml_header(&yaml_content).map_err(|e| LaunchError::Validation(e.to_string()))?;

    let override_env = opts
        .env
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            opts.overrides
                .as_ref()
                .and_then(|o| o.env.as_deref())
                .map(str::trim)
                .filter(|s| !s.is_empty())
        });
    let fallback_env = header.env.as_deref().or_else(|| {
        default_env
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
    });
    let effective_env = normalize_env(override_env.or(fallback_env));
    let strict_override = opts
        .strict_variables
        .or_else(|| opts.overrides.as_ref().and_then(|o| o.strict_variables));

    let resolver = CompositeSecretResolver::with_defaults();
    let resolved_vars = profile_registry
        .resolve_variables(&effective_env, header.test_namespace.as_deref(), &resolver)
        .await
        .map_err(|e| LaunchError::Validation(format!("Global variable error: {e}")))?;

    let mut test_plan =
        TestPlan::from_yaml_str_with_globals(&yaml_content, &resolved_vars, strict_override)
            .map_err(|e| LaunchError::Validation(e.to_string()))?;
    crate::engine::request_overrides::apply_http_overrides(&mut test_plan.scenario, &opts.requests)
        .map_err(LaunchError::Validation)?;
    let mut exec_plan =
        Compiler::compile(&test_plan).map_err(|e| LaunchError::Validation(e.to_string()))?;
    exec_plan.config.env = effective_env;

    validate_and_apply_overrides(&mut exec_plan, &opts).map_err(LaunchError::Validation)?;
    exec_plan.metadata.test_case_id = Some(tc.id.clone());
    exec_plan.metadata.test_case_version = Some(pinned_version);
    exec_plan.metadata.suite_run_id = opts.suite_run_id.clone();
    exec_plan.metadata.schedule_id = opts.schedule_id.clone();

    validate_profile_references_with_vars(&exec_plan, &profile_registry, Some(&resolved_vars))
        .map_err(|e| LaunchError::Validation(format!("Invalid profile reference: {e}")))?;

    let permit = ctx
        .limiter
        .try_acquire_with_hint(
            exec_plan.config.virtual_users,
            Some(estimated_plan_duration(&exec_plan)),
        )
        .map_err(LaunchError::LimiterExceeded)?;

    let run_id = exec_plan.run_id.clone();
    let namespace = exec_plan.namespace.clone();

    let storage_plan = scrub_plan_for_storage(&exec_plan, &resolved_vars.secret_values);

    let plan_json =
        serde_json::to_string(&storage_plan).map_err(|e| LaunchError::Storage(e.to_string()))?;
    let submitted_state = serde_json::to_string(&RunState::Submitted)
        .map_err(|e| LaunchError::Storage(e.to_string()))?;

    ctx.store
        .store_run(&run_id, &plan_json)
        .map_err(|e| LaunchError::Storage(e.to_string()))?;
    let scrubbed_yaml = crate::engine::context::scrub_secret_substrings(
        &yaml_content,
        &resolved_vars.secret_values,
    );
    ctx.store
        .store_run_yaml(&run_id, &scrubbed_yaml)
        .map_err(|e| LaunchError::Storage(e.to_string()))?;
    ctx.store
        .set_run_state(&run_id, &submitted_state)
        .map_err(|e| LaunchError::Storage(e.to_string()))?;

    let store_clone = Arc::clone(&ctx.store);
    let prom_clone = ctx.prometheus.clone();
    let tc_store_clone = Arc::clone(&ctx.testcases);
    let tc_id_clone = tc.id.clone();
    let run_id_clone = run_id.clone();
    let resolved_arc = Arc::new(resolved_vars);

    let handle = ctx.run_runtime_handle().spawn(async move {
        let _permit = permit;
        let mut manager = RunManager::new(exec_plan, Arc::clone(&store_clone))
            .with_profiles(profile_registry)
            .with_resolved_variables(resolved_arc);
        if let Some(prom) = prom_clone {
            manager = manager.with_prometheus(prom);
        }
        if let Err(e) = manager.execute().await {
            error!(run_id = %run_id_clone, error = %format!("{e:#}"), "managed test case run failed");
        }
        let terminal_label = read_terminal_state_label(&store_clone, &run_id_clone);
        let _ = tc_store_clone.record_last_run(
            &tc_id_clone,
            &run_id_clone,
            &terminal_label,
            Utc::now(),
        );
        terminal_label
    });

    Ok(LaunchedTestCaseRun {
        run_id,
        namespace,
        test_case_id: tc.id,
        test_case_version: pinned_version,
        handle,
    })
}

fn read_terminal_state_label(store: &SqlStore, run_id: &str) -> String {
    match store.get_run_state(run_id) {
        Ok(Some(raw)) => match serde_json::from_str::<RunState>(&raw) {
            Ok(RunState::Completed) => "Completed".to_string(),
            Ok(RunState::Failed(_)) => "Failed".to_string(),
            Ok(RunState::Cancelled) => "Cancelled".to_string(),
            Ok(other) => format!("{other:?}"),
            Err(_) => raw,
        },
        _ => "Failed".to_string(),
    }
}

/// Launches an asynchronous suite run orchestrating all resolved member test cases under `concurrency`.
pub async fn launch_suite_run(
    ctx: &TestExecutionContext,
    suite: &SuiteRecord,
    env_override: Option<String>,
    schedule_id: Option<String>,
) -> Result<(SuiteRunRecord, JoinHandle<SuiteRunRecord>), LaunchError> {
    let members = ctx.testcases.resolve_suite_members(suite)?;
    if members.is_empty() {
        return Err(LaunchError::Validation(format!(
            "Suite '{}' resolved to zero active/draft test cases",
            suite.name
        )));
    }

    let suite_run_id = Uuid::new_v4().to_string();
    let effective_env = env_override
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .or_else(|| suite.env.clone());

    let initial_members: Vec<SuiteRunMember> = members
        .iter()
        .map(|tc| SuiteRunMember {
            test_case_id: tc.id.clone(),
            test_case_version: tc.version,
            namespace: tc.namespace.clone(),
            run_id: None,
            state: "Pending".to_string(),
            error: None,
            elapsed_ms: None,
        })
        .collect();

    let initial_record = SuiteRunRecord {
        suite_run_id: suite_run_id.clone(),
        suite_id: Some(suite.id.clone()),
        suite_name: suite.name.clone(),
        env: effective_env.clone(),
        schedule_id: schedule_id.clone(),
        state: SuiteRunState::Running,
        fail_fast: suite.fail_fast,
        concurrency: suite.concurrency.max(1),
        total: initial_members.len(),
        passed: 0,
        failed: 0,
        skipped: 0,
        members: initial_members,
        started_at: Utc::now(),
        completed_at: None,
    };

    ctx.testcases.put_suite_run(&initial_record)?;

    let ctx_clone = ctx.clone();
    let suite_clone = suite.clone();
    let record_shared = Arc::new(tokio::sync::Mutex::new(initial_record.clone()));

    let handle = ctx.run_runtime_handle().spawn(async move {
        let sem = Arc::new(Semaphore::new(suite_clone.concurrency.max(1) as usize));
        let abort_flag = Arc::new(AtomicBool::new(false));
        let mut join_handles = Vec::with_capacity(members.len());

        for (idx, tc) in members.into_iter().enumerate() {
            let permit = sem.clone().acquire_owned().await;
            let ctx_m = ctx_clone.clone();
            let rec_m = Arc::clone(&record_shared);
            let abort_m = Arc::clone(&abort_flag);
            let env_m = effective_env.clone();
            let sr_id = suite_run_id.clone();
            let sched_m = schedule_id.clone();
            let fail_fast = suite_clone.fail_fast;

            let jh = ctx_m.run_runtime_handle().spawn(async move {
                let _sem_permit = permit;
                if fail_fast && abort_m.load(Ordering::Acquire) {
                    let mut guard = rec_m.lock().await;
                    guard.members[idx].state = "Skipped".to_string();
                    guard.members[idx].error = Some("Skipped due to fail_fast".to_string());
                    let snap = guard.clone();
                    drop(guard);
                    let _ = ctx_m.testcases.put_suite_run(&snap);
                    return;
                }

                let start_ts = std::time::Instant::now();
                let launch = launch_test_case_run(
                    &ctx_m,
                    &tc.id,
                    RunTestCaseOptions {
                        env: env_m,
                        suite_run_id: Some(sr_id),
                        schedule_id: sched_m,
                        ..Default::default()
                    },
                )
                .await;

                match launch {
                    Ok(launched) => {
                        {
                            let mut guard = rec_m.lock().await;
                            guard.members[idx].run_id = Some(launched.run_id.clone());
                            guard.members[idx].state = "Running".to_string();
                            let snap = guard.clone();
                            drop(guard);
                            let _ = ctx_m.testcases.put_suite_run(&snap);
                        }
                        let terminal = launched
                            .handle
                            .await
                            .unwrap_or_else(|e| format!("Failed: task join error: {e}"));
                        let elapsed = start_ts.elapsed().as_millis() as u64;
                        let passed = terminal == "Completed";
                        if !passed && fail_fast {
                            abort_m.store(true, Ordering::Release);
                        }
                        let mut guard = rec_m.lock().await;
                        guard.members[idx].state = if passed {
                            "Completed".to_string()
                        } else {
                            "Failed".to_string()
                        };
                        guard.members[idx].elapsed_ms = Some(elapsed);
                        if !passed {
                            guard.members[idx].error =
                                Some(format!("Run ended in state '{terminal}'"));
                        }
                        let snap = guard.clone();
                        drop(guard);
                        let _ = ctx_m.testcases.put_suite_run(&snap);
                    }
                    Err(err) => {
                        if fail_fast {
                            abort_m.store(true, Ordering::Release);
                        }
                        let mut guard = rec_m.lock().await;
                        guard.members[idx].state = match err {
                            LaunchError::LimiterExceeded(_) => "Throttled".to_string(),
                            _ => "Failed".to_string(),
                        };
                        guard.members[idx].error = Some(err.to_string());
                        guard.members[idx].elapsed_ms = Some(start_ts.elapsed().as_millis() as u64);
                        let snap = guard.clone();
                        drop(guard);
                        let _ = ctx_m.testcases.put_suite_run(&snap);
                    }
                }
            });
            join_handles.push(jh);
        }

        for jh in join_handles {
            let _ = jh.await;
        }

        let mut final_rec = record_shared.lock().await.clone();
        final_rec.passed = final_rec
            .members
            .iter()
            .filter(|m| m.state == "Completed")
            .count();
        final_rec.skipped = final_rec
            .members
            .iter()
            .filter(|m| m.state == "Skipped")
            .count();
        final_rec.failed = final_rec
            .members
            .iter()
            .filter(|m| m.state != "Completed" && m.state != "Skipped")
            .count();
        final_rec.state = if final_rec.failed == 0 && final_rec.skipped == 0 {
            SuiteRunState::Passed
        } else {
            SuiteRunState::Failed
        };
        final_rec.completed_at = Some(Utc::now());
        let _ = ctx_clone.testcases.put_suite_run(&final_rec);
        if let Some(prom) = &ctx_clone.prometheus {
            prom.record_suite_run(&final_rec.suite_name, final_rec.state.as_str());
        }
        final_rec
    });

    Ok((initial_record, handle))
}
