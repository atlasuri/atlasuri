use crate::dsl::dsl_parser::{
    AdaptiveConfig, DelayConfig, DoBlock, IterationsConfig, PollConfig, RampUp, ResilienceConfig,
    Step, TestPlan, ValidationBlock,
};
use crate::dsl::globals::inspect_yaml_header;
use crate::engine::config::parse_duration;
use crate::engine::context::redact_map;
use crate::engine::state::{
    AdaptiveStrategy, CompiledAdaptiveConfig, CompiledAdaptiveSlo, CompiledCircuitBreaker,
    CompiledIterations, CompiledRampUp, CompiledResilienceConfig, ExecutionConfig, ExecutionPlan,
    ExecutionTask, FunctionalRetryPolicy, PlanMetadata, RampUpStrategy, RunPriority,
};
use crate::profiles::{CompositeSecretResolver, ProfileRegistry, ResolvedVariables, normalize_env};
use anyhow::{Result, bail};
use chrono::Utc;
use std::collections::{HashMap, HashSet};
use std::time::Duration;
use uuid::Uuid;

const MIN_POLL_INTERVAL_MS: u64 = 100;

pub struct Compiler;

impl Compiler {
    /// Compiles a TestPlan AST into a flat, topologically-sorted ExecutionPlan DAG.
    #[hotpath::measure]
    pub fn compile(plan: &TestPlan) -> Result<ExecutionPlan> {
        if plan.scenario.is_empty() {
            bail!("Scenario must contain at least one step");
        }

        for step in &plan.scenario {
            validate_grpc_request_fields(step)?;
        }
        // Preserve the existing behavior of null request bodies on other protocols.
        let mut normalized_plan = plan.clone();
        for step in &mut normalized_plan.scenario {
            normalize_null_request_bodies(step);
        }
        let plan = &normalized_plan;

        let run_id = Uuid::new_v4().to_string();

        // Auto-derive namespace: Replace '.' with '/'
        let namespace = plan.test.replace('.', "/");

        let mock_strategy = plan
            .config
            .as_ref()
            .and_then(|c| c.mock_strategy.clone())
            .unwrap_or_else(|| "auto".to_string());

        if !matches!(mock_strategy.as_str(), "auto" | "disabled" | "required") {
            bail!(
                "Invalid mock_strategy '{}': expected one of 'auto', 'disabled', or 'required'",
                mock_strategy
            );
        }

        let virtual_users = match plan.config.as_ref().and_then(|c| c.virtual_users) {
            Some(0) => bail!("Invalid virtual_users '0': must be at least 1"),
            Some(v) => v,
            None => 1,
        };

        let step_timeout_ms = match plan.config.as_ref().and_then(|c| c.step_timeout.as_deref()) {
            Some(dur_str) => match parse_duration(dur_str) {
                Some(d) if !d.is_zero() => d.as_millis() as u64,
                Some(_) => bail!("Invalid step_timeout value '{}': must be > 0", dur_str),
                None => bail!("Invalid step_timeout value '{}'", dur_str),
            },
            None => 10_000,
        };

        let run_duration_ms = match plan.config.as_ref().and_then(|c| c.duration.as_deref()) {
            Some(dur_str) => match parse_duration(dur_str) {
                Some(d) if !d.is_zero() => Some(d.as_millis() as u64),
                Some(_) => bail!("Invalid duration value '{}': must be > 0", dur_str),
                None => bail!("Invalid duration value '{}'", dur_str),
            },
            None => None,
        };

        let iterations = match plan.config.as_ref().and_then(|c| c.iterations.as_ref()) {
            None => None,
            Some(IterationsConfig::Count(0)) => {
                bail!("Invalid config.iterations '0': must be at least 1");
            }
            Some(IterationsConfig::Count(n)) => Some(CompiledIterations::Fixed(*n)),
            Some(IterationsConfig::Mode(raw)) => {
                let norm = raw.trim().to_ascii_lowercase();
                if norm == "until_eof" {
                    Some(CompiledIterations::UntilEof)
                } else {
                    bail!(
                        "Invalid config.iterations '{}': expected a positive integer or 'until_eof'",
                        raw
                    );
                }
            }
        };

        if matches!(iterations, Some(CompiledIterations::UntilEof)) {
            let has_finite_source = plan
                .data_sources
                .as_deref()
                .unwrap_or(&[])
                .iter()
                .any(|ds| {
                    ds.source
                        .as_deref()
                        .map(|s| s.trim().to_ascii_lowercase())
                        .is_some_and(|k| {
                            matches!(
                                k.as_str(),
                                "csv"
                                    | "json"
                                    | "database"
                                    | "postgres"
                                    | "arrow_flight"
                                    | "flight_sql"
                                    | "cosmos"
                                    | "cosmos_nosql"
                                    | "solr"
                                    | "solrcloud"
                                    | "ldap"
                                    | "ldaps"
                            )
                        })
                });
            if !has_finite_source {
                bail!(
                    "config.iterations 'until_eof' requires at least one finite data_sources entry ('csv', 'json', 'database', 'postgres', 'arrow_flight', 'flight_sql', 'cosmos', 'cosmos_nosql', 'solr', 'solrcloud', 'ldap', or 'ldaps')"
                );
            }
        }

        let has_adaptive = plan.config.as_ref().and_then(|c| c.adaptive.as_ref()).is_some();
        let adaptive = match plan.config.as_ref().and_then(|c| c.adaptive.as_ref()) {
            None => None,
            Some(ac) => {
                if plan.config.as_ref().and_then(|c| c.ramp_up.as_ref()).is_some() {
                    bail!("config.adaptive and config.ramp_up are mutually exclusive");
                }
                let compiled = compile_adaptive_config(ac, virtual_users)?;
                if matches!(iterations, Some(CompiledIterations::UntilEof))
                    && !compiled.stop_on_breakpoint
                    && run_duration_ms.is_none()
                {
                    bail!(
                        "config.iterations 'until_eof' with config.adaptive.stop_on_breakpoint=false requires config.duration"
                    );
                }
                Some(compiled)
            }
        };

        let is_multi_iteration = run_duration_ms.is_some()
            || has_adaptive
            || matches!(iterations, Some(CompiledIterations::UntilEof))
            || matches!(iterations, Some(CompiledIterations::Fixed(n)) if n > 1);
        let default_cb_enabled = is_multi_iteration && mock_strategy != "required";

        let circuit_breaker = match plan
            .config
            .as_ref()
            .and_then(|c| c.circuit_breaker.as_ref())
        {
            None => Some(CompiledCircuitBreaker {
                enabled: default_cb_enabled,
                window_ms: 30_000,
                min_samples: 10,
                failure_rate_threshold: 0.5,
                consecutive_failures: Some(5),
            }),
            Some(cb) => {
                let window_ms = match cb.window.as_deref() {
                    Some(raw) => match parse_duration(raw.trim()) {
                        Some(d) if !d.is_zero() => d.as_millis() as u64,
                        Some(_) => bail!(
                            "Invalid config.circuit_breaker.window '{}': must be > 0",
                            raw
                        ),
                        None => bail!("Invalid config.circuit_breaker.window '{}'", raw),
                    },
                    None => 30_000,
                };
                let min_samples = match cb.min_samples {
                    Some(0) => {
                        bail!("Invalid config.circuit_breaker.min_samples '0': must be >= 1")
                    }
                    Some(n) => n,
                    None => 10,
                };
                let failure_rate_threshold = match cb.failure_rate_threshold {
                    Some(r) if !r.is_finite() || r <= 0.0 || r > 1.0 => bail!(
                        "Invalid config.circuit_breaker.failure_rate_threshold '{}': must be in (0.0, 1.0]",
                        r
                    ),
                    Some(r) => r,
                    None => 0.5,
                };
                let consecutive_failures = match cb.consecutive_failures {
                    Some(0) => {
                        bail!(
                            "Invalid config.circuit_breaker.consecutive_failures '0': must be >= 1"
                        )
                    }
                    Some(n) => Some(n),
                    None => Some(5),
                };
                Some(CompiledCircuitBreaker {
                    enabled: cb.enabled.unwrap_or(true),
                    window_ms,
                    min_samples,
                    failure_rate_threshold,
                    consecutive_failures,
                })
            }
        };

        let ramp_up = match plan.config.as_ref().and_then(|c| c.ramp_up.as_ref()) {
            Some(RampUp::Duration(dur_str)) => match parse_duration(dur_str) {
                Some(d) if !d.is_zero() => Some(CompiledRampUp {
                    strategy: RampUpStrategy::Linear,
                    duration_ms: d.as_millis() as u64,
                    steps: None,
                }),
                Some(_) => bail!("Invalid ramp_up duration '{}': must be > 0", dur_str),
                None => bail!("Invalid ramp_up duration '{}'", dur_str),
            },
            Some(RampUp::Structured(rc)) => {
                let strategy = match rc.strategy.trim().to_ascii_lowercase().as_str() {
                    "linear" => RampUpStrategy::Linear,
                    "step" => RampUpStrategy::Step,
                    "normal_distribution" => RampUpStrategy::NormalDistribution,
                    other => bail!(
                        "Invalid ramp_up.strategy '{}': expected one of 'linear', 'step', or 'normal_distribution'",
                        other
                    ),
                };
                let duration_ms = match parse_duration(&rc.duration) {
                    Some(d) if !d.is_zero() => d.as_millis() as u64,
                    Some(_) => bail!("Invalid ramp_up.duration '{}': must be > 0", rc.duration),
                    None => bail!("Invalid ramp_up.duration '{}'", rc.duration),
                };
                if rc.steps == Some(0) {
                    bail!("Invalid ramp_up.steps '0': must be at least 1");
                }
                let steps = match strategy {
                    RampUpStrategy::Step => {
                        Some(rc.steps.unwrap_or_else(|| virtual_users.clamp(1, 5)))
                    }
                    _ => rc.steps,
                };
                Some(CompiledRampUp {
                    strategy,
                    duration_ms,
                    steps,
                })
            }
            None => None,
        };

        let ramp_up_ms = ramp_up.as_ref().map_or(0, |r| r.duration_ms);
        let total_target_ms = ramp_up_ms.saturating_add(run_duration_ms.unwrap_or(0));

        let timeout_ms = match plan.config.as_ref().and_then(|c| c.timeout.as_deref()) {
            Some(dur_str) => {
                let t_ms = match parse_duration(dur_str) {
                    Some(d) if !d.is_zero() => d.as_millis() as u64,
                    Some(_) => bail!("Invalid timeout value '{}': must be > 0", dur_str),
                    None => bail!("Invalid timeout value '{}'", dur_str),
                };
                if total_target_ms > 0 && t_ms < total_target_ms {
                    bail!(
                        "Invalid config.timeout ({}ms): must be >= ramp_up + duration ({}ms)",
                        t_ms,
                        total_target_ms
                    );
                }
                t_ms
            }
            None => {
                if run_duration_ms.is_some() || ramp_up.is_some() {
                    total_target_ms.saturating_add(step_timeout_ms.saturating_mul(2).max(30_000))
                } else {
                    60_000
                }
            }
        };

        let trace_mode = match plan.config.as_ref().and_then(|c| c.trace_mode.clone()) {
            Some(mode) => {
                if !matches!(mode.as_str(), "full" | "failures_only" | "off") {
                    bail!(
                        "Invalid trace_mode '{}': expected one of 'full', 'failures_only', or 'off'",
                        mode
                    );
                }
                mode
            }
            None => {
                let small_fixed_iters = match &iterations {
                    None => true,
                    Some(CompiledIterations::Fixed(n)) => *n <= 20,
                    Some(CompiledIterations::UntilEof) => false,
                };
                if virtual_users <= 5
                    && run_duration_ms.is_none()
                    && adaptive.is_none()
                    && small_fixed_iters
                {
                    "full".to_string()
                } else {
                    "failures_only".to_string()
                }
            }
        };

        let fail_on_http_error = plan
            .config
            .as_ref()
            .and_then(|c| c.fail_on_http_error)
            .unwrap_or(true);

        let isolated_client = plan
            .config
            .as_ref()
            .and_then(|c| c.isolated_client)
            .unwrap_or(false);

        let strict_variables = plan
            .config
            .as_ref()
            .and_then(|c| c.strict_variables)
            .unwrap_or(false);

        let env = plan
            .config
            .as_ref()
            .and_then(|c| c.env.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("default")
            .to_string();
        let default_connection = plan
            .config
            .as_ref()
            .and_then(|c| c.connection.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let default_auth_profile = plan
            .config
            .as_ref()
            .and_then(|c| c.auth_profile.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let default_tls_profile = plan
            .config
            .as_ref()
            .and_then(|c| c.tls_profile.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let grpc = plan.config.as_ref().and_then(|c| c.grpc.clone());
        let ldap = plan.config.as_ref().and_then(|c| c.ldap.clone());
        let arrow_flight = plan.config.as_ref().and_then(|c| c.arrow_flight.clone());
        let cosmos = plan.config.as_ref().and_then(|c| c.cosmos.clone());
        let solr = plan.config.as_ref().and_then(|c| c.solr.clone());
        let postgres = plan.config.as_ref().and_then(|c| c.postgres.clone());
        let cassandra = plan.config.as_ref().and_then(|c| c.cassandra.clone());
        let think_time = plan.config.as_ref().and_then(|c| c.think_time.clone());
        validate_think_time(think_time.as_deref(), "config.think_time")?;
        let is_single_iter_functional = !has_adaptive
            && run_duration_ms.is_none()
            && matches!(iterations, None | Some(CompiledIterations::Fixed(1)));
        let resilience = match plan.config.as_ref().and_then(|c| c.resilience.as_ref()) {
            Some(rc) => Some(compile_resilience_config(rc, is_single_iter_functional)?),
            None => None,
        };

        let config = ExecutionConfig {
            env,
            connection: default_connection,
            auth_profile: default_auth_profile,
            tls_profile: default_tls_profile,
            virtual_users,
            timeout_ms,
            run_duration_ms,
            iterations,
            circuit_breaker,
            ramp_up,
            adaptive,
            resilience,
            step_timeout_ms,
            think_time,
            mock_strategy,
            trace_mode,
            fail_on_http_error,
            isolated_client,
            strict_variables,
            grpc,
            ldap,
            arrow_flight,
            cosmos,
            solr,
            postgres,
            cassandra,
        };

        // Check for duplicate step names first
        let mut step_names = HashSet::new();
        for step in &plan.scenario {
            if !step_names.insert(step.name.clone()) {
                bail!("Duplicate step name '{}' in scenario", step.name);
            }
        }

        // Validate branching targets
        for step in &plan.scenario {
            if let Some(target) = &step.on_success
                && !step_names.contains(target)
            {
                bail!(
                    "Step '{}' references unknown on_success target '{}'",
                    step.name,
                    target
                );
            }
            if let Some(target) = &step.on_failure
                && !step_names.contains(target)
            {
                bail!(
                    "Step '{}' references unknown on_failure target '{}'",
                    step.name,
                    target
                );
            }
        }

        let mut tasks = Vec::new();

        // Map from step_name -> task_id to resolve dependencies
        let mut step_to_task_id = HashMap::new();
        let mut previous_task_id: Option<String> = None;

        for step in &plan.scenario {
            let task_id = Uuid::new_v4().to_string();
            step_to_task_id.insert(step.name.clone(), task_id.clone());

            let mut dependencies = Vec::new();

            // Resolve explicit dependencies (wait_for) or fall back to implicit sequential
            if let Some(wait_for) = &step.wait_for {
                for dep_name in wait_for {
                    if let Some(dep_task_id) = step_to_task_id.get(dep_name) {
                        dependencies.push(dep_task_id.clone());
                    } else {
                        bail!("Step '{}' waits for unknown step '{}'", step.name, dep_name);
                    }
                }
            } else if let Some(prev) = &previous_task_id {
                // If not explicitly parallel or waiting, default to sequential after the last step
                dependencies.push(prev.clone());
            }

            tasks.push(ExecutionTask {
                task_id: task_id.clone(),
                step_name: step.name.clone(),
                dependencies,
                step_definition: step.clone(),
            });

            previous_task_id = Some(task_id);
        }

        if let Some(ds) = &plan.data_sources {
            crate::engine::data_source::validate_data_sources(ds)?;
        }

        for step in &plan.scenario {
            validate_step_track_metrics(step)?;
            validate_step_rules(step)?;
            validate_step_delay_and_poll(step)?;
            validate_nested_do_blocks(step)?;
        }

        if let Some(validation) = &plan.validation {
            validate_business_rules_block(validation)?;
        }

        let plan_variables = plan
            .config
            .as_ref()
            .and_then(|c| c.variables.as_ref())
            .map(|vars| {
                vars.iter()
                    .map(|(k, v)| (k.clone(), yaml_to_json_value(v)))
                    .collect::<HashMap<_, _>>()
            })
            .unwrap_or_default();

        let skip_observe = virtual_users > 1 || run_duration_ms.is_some();
        let (arm_actions, mut warnings) =
            super::kafka_observe::compile(&plan.scenario, skip_observe, &config.mock_strategy)?;
        warnings.extend(planned_field_warnings(plan));
        Ok(ExecutionPlan {
            skip_observe,
            warnings,
            arm_actions,
            run_id,
            namespace,
            config,
            data_sources: plan.data_sources.clone().unwrap_or_default(),
            initial_variables: std::collections::HashMap::new(),
            plan_variables,
            tasks,
            validation: plan.validation.clone(),
            rng_seed: rand::random::<u64>(),
            metadata: PlanMetadata {
                submitted_at: Utc::now(),
                description: plan.description.clone(),
                replayed_from_run_id: None,
                test_case_id: None,
                test_case_version: None,
                suite_run_id: None,
                schedule_id: None,
            },
        })
    }
}

fn planned_field_warnings(plan: &TestPlan) -> Vec<crate::engine::state::PlanWarning> {
    use crate::engine::state::PlanWarning;
    fn add(out: &mut Vec<PlanWarning>, field: &str, step: &str) {
        out.push(PlanWarning {
            code: "unimplemented_field".into(),
            step: step.into(),
            message: format!("'{field}' is not implemented and has no effect."),
        });
    }
    fn visit(steps: &[Step], out: &mut Vec<PlanWarning>) {
        for step in steps {
            if step.runtime.is_some() {
                add(out, "step.runtime", &step.name);
            }
            if step.transform.is_some() {
                add(out, "step.transform", &step.name);
            }
            if let Some(branches) = &step.parallel {
                for branch in branches {
                    visit(branch, out);
                }
            }
            if let Some(body) = &step.do_steps {
                match body {
                    DoBlock::Single(s) => visit(std::slice::from_ref(s.as_ref()), out),
                    DoBlock::Multiple(s) => visit(s, out),
                    DoBlock::Inline(_) => {}
                }
            }
        }
    }
    let mut out = Vec::new();
    if plan.functions.is_some() {
        add(&mut out, "functions", "");
    }
    if plan.base.is_some() {
        add(&mut out, "base", "");
    }
    if plan.extends.is_some() {
        add(&mut out, "extends", "");
    }
    if let Some(config) = &plan.config {
        if config.mode.is_some() {
            add(&mut out, "config.mode", "");
        }
        if config.source.is_some() {
            add(&mut out, "config.source", "");
        }
        if config.speed.is_some() {
            add(&mut out, "config.speed", "");
        }
        if config.cron.is_some() {
            add(&mut out, "config.cron", "");
        }
    }
    visit(&plan.scenario, &mut out);
    out
}

fn compile_adaptive_config(
    ac: &AdaptiveConfig,
    virtual_users: u32,
) -> Result<CompiledAdaptiveConfig> {
    let strategy = match ac
        .strategy
        .as_deref()
        .map(|s| s.trim().to_ascii_lowercase())
        .as_deref()
    {
        None | Some("breakpoint") => AdaptiveStrategy::Breakpoint,
        Some("target_p99") | Some("target_rps") => bail!(
            "config.adaptive.strategy '{}' is planned and not yet implemented; use 'breakpoint'",
            ac.strategy.as_deref().unwrap_or("")
        ),
        Some(other) => bail!(
            "Invalid config.adaptive.strategy '{}': expected 'breakpoint'",
            other
        ),
    };

    let initial_vus = match ac.initial_vus {
        Some(0) => bail!("Invalid config.adaptive.initial_vus '0': must be >= 1"),
        Some(v) if v > virtual_users => bail!(
            "Invalid config.adaptive.initial_vus ({v}): must be <= config.virtual_users ({virtual_users})"
        ),
        Some(v) => v,
        None => 10.min(virtual_users).max(1),
    };

    let step_vus = match ac.step_vus {
        Some(0) => bail!("Invalid config.adaptive.step_vus '0': must be >= 1"),
        Some(v) => v,
        None => 15.min(virtual_users).max(1),
    };

    let min_step_vus = match ac.min_step_vus {
        Some(0) => bail!("Invalid config.adaptive.min_step_vus '0': must be >= 1"),
        Some(v) if v > step_vus => bail!(
            "Invalid config.adaptive.min_step_vus ({v}): must be <= config.adaptive.step_vus ({step_vus})"
        ),
        Some(v) => v,
        None => 2.min(step_vus).max(1),
    };

    let backoff_factor = match ac.backoff_factor {
        Some(f) if !f.is_finite() || !(0.1..=0.9).contains(&f) => bail!(
            "Invalid config.adaptive.backoff_factor '{f}': must be finite and in [0.1, 0.9]"
        ),
        Some(f) => f,
        None => 0.5,
    };

    let evaluation_interval_ms = match ac.evaluation_interval.as_deref() {
        Some(raw) => match parse_duration(raw.trim()) {
            Some(d) => {
                let ms = u64::try_from(d.as_millis()).unwrap_or(u64::MAX);
                if !(1_000..=60_000).contains(&ms) {
                    bail!(
                        "Invalid config.adaptive.evaluation_interval '{raw}': must be between 1s and 60s"
                    );
                }
                ms
            }
            None => bail!("Invalid config.adaptive.evaluation_interval '{raw}'"),
        },
        None => 5_000,
    };

    let settle_window_ms = match ac.settle_window.as_deref() {
        Some(raw) => match parse_duration(raw.trim()) {
            Some(d) => u64::try_from(d.as_millis()).unwrap_or(u64::MAX),
            None => bail!("Invalid config.adaptive.settle_window '{raw}'"),
        },
        None => 0,
    };

    let min_window_samples = match ac.min_window_samples {
        Some(0) => bail!("Invalid config.adaptive.min_window_samples '0': must be >= 1"),
        Some(n) => n,
        None => 20,
    };

    let confirm_breaches = match ac.confirm_breaches {
        Some(0) => bail!("Invalid config.adaptive.confirm_breaches '0': must be >= 1"),
        Some(n) => n,
        None => 2,
    };

    let stop_on_breakpoint = ac.stop_on_breakpoint.unwrap_or(true);

    if ac.slo.max_p99_ms.is_none() && ac.slo.max_error_rate.is_none() {
        bail!(
            "config.adaptive.slo must specify at least one of 'max_p99_ms' or 'max_error_rate'"
        );
    }

    let max_p99_ms = match ac.slo.max_p99_ms {
        Some(v) if !v.is_finite() || v <= 0.0 => {
            bail!("Invalid config.adaptive.slo.max_p99_ms '{v}': must be finite and > 0.0")
        }
        Some(v) => Some(v),
        None => None,
    };

    let max_error_rate = match ac.slo.max_error_rate {
        Some(v) if !v.is_finite() || !(0.0..=1.0).contains(&v) => bail!(
            "Invalid config.adaptive.slo.max_error_rate '{v}': must be finite and in [0.0, 1.0]"
        ),
        Some(v) => Some(v),
        None => None,
    };

    let max_client_cpu = match ac.slo.max_client_cpu {
        Some(v) if !v.is_finite() || !(0.1..=0.98).contains(&v) => bail!(
            "Invalid config.adaptive.slo.max_client_cpu '{v}': must be finite and in [0.1, 0.98]"
        ),
        Some(v) => v,
        None => 0.85,
    };

    Ok(CompiledAdaptiveConfig {
        strategy,
        initial_vus,
        step_vus,
        min_step_vus,
        backoff_factor,
        evaluation_interval_ms,
        settle_window_ms,
        min_window_samples,
        confirm_breaches,
        stop_on_breakpoint,
        slo: CompiledAdaptiveSlo {
            max_p99_ms,
            max_error_rate,
            max_client_cpu,
        },
    })
}

fn compile_resilience_config(
    cfg: &ResilienceConfig,
    is_single_iter_functional: bool,
) -> Result<CompiledResilienceConfig> {
    let failover_enabled = cfg.failover_enabled.unwrap_or(true);
    let raw_max = cfg.max_shard_reassignments.unwrap_or(2);
    if raw_max > 5 {
        bail!(
            "Invalid config.resilience.max_shard_reassignments ({raw_max}): must be in 0..=5"
        );
    }
    let max_shard_reassignments = if failover_enabled { raw_max } else { 0 };

    let requeue_grace_timeout_ms = match cfg.requeue_grace_timeout.as_deref() {
        Some(raw) => {
            let d = parse_duration(raw).ok_or_else(|| {
                anyhow::anyhow!("Invalid config.resilience.requeue_grace_timeout '{raw}'")
            })?;
            let ms = u64::try_from(d.as_millis()).unwrap_or(u64::MAX);
            if !(5_000..=300_000).contains(&ms) {
                bail!(
                    "Invalid config.resilience.requeue_grace_timeout '{raw}': must be in 5s..=300s"
                );
            }
            ms
        }
        None => 30_000,
    };

    let functional_retry_policy = match cfg.functional_retry_policy.as_deref() {
        None => FunctionalRetryPolicy::SafeReplay,
        Some(raw) => match raw.trim().to_ascii_lowercase().as_str() {
            "safe_replay" => FunctionalRetryPolicy::SafeReplay,
            "fail_fast" => FunctionalRetryPolicy::FailFast,
            other => bail!(
                "Invalid config.resilience.functional_retry_policy '{other}': expected 'safe_replay' or 'fail_fast'"
            ),
        },
    };

    let rebalance_on_worker_join = cfg.rebalance_on_worker_join.unwrap_or(true);

    let rebalance_cooldown_ms = match cfg.rebalance_cooldown.as_deref() {
        Some(raw) => {
            let d = parse_duration(raw).ok_or_else(|| {
                anyhow::anyhow!("Invalid config.resilience.rebalance_cooldown '{raw}'")
            })?;
            let ms = u64::try_from(d.as_millis()).unwrap_or(u64::MAX);
            if !(5_000..=120_000).contains(&ms) {
                bail!(
                    "Invalid config.resilience.rebalance_cooldown '{raw}': must be in 5s..=120s"
                );
            }
            ms
        }
        None => 10_000,
    };

    let drain_timeout_ms = match cfg.drain_timeout.as_deref() {
        Some(raw) => {
            let d = parse_duration(raw).ok_or_else(|| {
                anyhow::anyhow!("Invalid config.resilience.drain_timeout '{raw}'")
            })?;
            let ms = u64::try_from(d.as_millis()).unwrap_or(u64::MAX);
            if !(1_000..=60_000).contains(&ms) {
                bail!("Invalid config.resilience.drain_timeout '{raw}': must be in 1s..=60s");
            }
            ms
        }
        None => 15_000,
    };

    let worker_pool = match cfg.worker_pool.as_deref() {
        None => None,
        Some(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                bail!("Invalid config.resilience.worker_pool: must not be empty");
            }
            if trimmed.eq_ignore_ascii_case("auto") {
                None
            } else if trimmed.contains(char::is_whitespace) || trimmed.contains('=') {
                bail!(
                    "Invalid config.resilience.worker_pool '{raw}': must not contain whitespace or '='"
                );
            } else {
                Some(trimmed.to_string())
            }
        }
    };

    let default_priority = if is_single_iter_functional {
        RunPriority::High
    } else {
        RunPriority::Normal
    };
    let priority = match cfg.priority.as_deref() {
        None => default_priority,
        Some(raw) => match raw.trim().to_ascii_lowercase().as_str() {
            "high" => RunPriority::High,
            "normal" => RunPriority::Normal,
            "low" => RunPriority::Low,
            other => bail!(
                "Invalid config.resilience.priority '{other}': expected 'high', 'normal', or 'low'"
            ),
        },
    };

    Ok(CompiledResilienceConfig {
        failover_enabled,
        max_shard_reassignments,
        requeue_grace_timeout_ms,
        functional_retry_policy,
        rebalance_on_worker_join,
        rebalance_cooldown_ms,
        drain_timeout_ms,
        worker_pool,
        priority,
    })
}

fn validate_grpc_request_fields(step: &Step) -> Result<()> {
    reject_grpc_body(&step.name, step.protocol.as_deref(), step.body.is_some())?;
    if let Some(branches) = &step.parallel {
        for branch in branches {
            for inner in branch {
                validate_grpc_request_fields(inner)?;
            }
        }
    }
    if let Some(do_block) = &step.do_steps {
        match do_block {
            DoBlock::Single(inner) => validate_grpc_request_fields(inner)?,
            DoBlock::Multiple(steps) => {
                for inner in steps {
                    validate_grpc_request_fields(inner)?;
                }
            }
            DoBlock::Inline(inner) => {
                reject_grpc_body(&step.name, inner.protocol.as_deref(), inner.body.is_some())?;
            }
        }
    }
    Ok(())
}

fn normalize_null_request_bodies(step: &mut Step) {
    if matches!(step.body, Some(serde_yaml::Value::Null)) {
        step.body = None;
    }
    if let Some(branches) = &mut step.parallel {
        for branch in branches {
            for inner in branch {
                normalize_null_request_bodies(inner);
            }
        }
    }
    if let Some(do_block) = &mut step.do_steps {
        match do_block {
            DoBlock::Single(inner) => normalize_null_request_bodies(inner),
            DoBlock::Multiple(steps) => {
                for inner in steps {
                    normalize_null_request_bodies(inner);
                }
            }
            DoBlock::Inline(inner) => {
                if matches!(inner.body, Some(serde_yaml::Value::Null)) {
                    inner.body = None;
                }
            }
        }
    }
}

fn reject_grpc_body(step_name: &str, protocol: Option<&str>, has_body: bool) -> Result<()> {
    if matches!(protocol, Some("grpc" | "grpc.server_streaming")) && has_body {
        bail!(
            "Step '{}' uses 'body' with protocol '{}'. Did you mean 'message'?",
            step_name,
            protocol.unwrap_or_default()
        );
    }
    Ok(())
}

fn yaml_to_json_value(val: &serde_yaml::Value) -> serde_json::Value {
    serde_json::to_value(val).unwrap_or(serde_json::Value::Null)
}

fn validate_nested_do_blocks(step: &Step) -> Result<()> {
    if let Some(branches) = &step.parallel {
        for branch in branches {
            for inner in branch {
                validate_nested_do_blocks(inner)?;
            }
        }
    }
    if let Some(do_block) = &step.do_steps {
        match do_block {
            DoBlock::Single(inner) => {
                if let Some(target) = &inner.on_success {
                    bail!(
                        "Step '{}' single-step 'do' inner step '{}' references unknown on_success target '{}'",
                        step.name,
                        inner.name,
                        target
                    );
                }
                if let Some(target) = &inner.on_failure {
                    bail!(
                        "Step '{}' single-step 'do' inner step '{}' references unknown on_failure target '{}'",
                        step.name,
                        inner.name,
                        target
                    );
                }
                validate_nested_do_blocks(inner)?;
            }
            DoBlock::Multiple(steps) => {
                let mut names = HashSet::with_capacity(steps.len());
                for inner in steps {
                    if !names.insert(inner.name.as_str()) {
                        bail!(
                            "Step '{}' loop 'do' block contains duplicate step name '{}'",
                            step.name,
                            inner.name
                        );
                    }
                }
                for inner in steps {
                    if let Some(target) = &inner.on_success
                        && !names.contains(target.as_str())
                    {
                        bail!(
                            "Loop '{}' step '{}' references unknown on_success target '{}' inside 'do' block",
                            step.name,
                            inner.name,
                            target
                        );
                    }
                    if let Some(target) = &inner.on_failure
                        && !names.contains(target.as_str())
                    {
                        bail!(
                            "Loop '{}' step '{}' references unknown on_failure target '{}' inside 'do' block",
                            step.name,
                            inner.name,
                            target
                        );
                    }
                    validate_nested_do_blocks(inner)?;
                }
            }
            DoBlock::Inline(_) => {}
        }
    }
    Ok(())
}

fn validate_step_delay_and_poll(step: &Step) -> Result<()> {
    validate_think_time(
        step.think_time.as_deref(),
        &format!("step '{}' think_time", step.name),
    )?;
    if step.delay.is_some() && step.poll.is_some() {
        bail!("Step '{}' cannot combine 'delay' and 'poll'", step.name);
    }
    if step.delay.is_some() && (step.loop_config.is_some() || step.parallel.is_some()) {
        bail!(
            "Step '{}' cannot combine 'delay' with 'loop' or 'parallel'",
            step.name
        );
    }
    if let Some(delay) = &step.delay {
        validate_delay_config(&step.name, delay)?;
    }

    if let Some(poll) = &step.poll {
        if step.retry.is_some()
            || step.within.is_some()
            || step.loop_config.is_some()
            || step.parallel.is_some()
        {
            bail!(
                "Step '{}' cannot combine 'poll' with 'retry', 'within', 'loop', or 'parallel'",
                step.name
            );
        }
        if step.protocol.is_none() && step.mock.is_none() && step.script.is_none() {
            bail!(
                "Step '{}' with 'poll' requires a 'protocol', 'mock', or 'script'",
                step.name
            );
        }
        validate_poll_config(&step.name, poll)?;
    }

    if let Some(branches) = &step.parallel {
        for branch in branches {
            for inner in branch {
                validate_step_delay_and_poll(inner)?;
            }
        }
    }
    if let Some(do_block) = &step.do_steps {
        match do_block {
            DoBlock::Single(inner) => validate_step_delay_and_poll(inner)?,
            DoBlock::Multiple(steps) => {
                for inner in steps {
                    validate_step_delay_and_poll(inner)?;
                }
            }
            DoBlock::Inline(inner) => {
                validate_think_time(inner.think_time.as_deref(), "inline step think_time")?
            }
        }
    }
    Ok(())
}

fn validate_think_time(value: Option<&str>, field: &str) -> Result<()> {
    if let Some(raw) = value
        && parse_duration(raw).is_none()
    {
        bail!("invalid {field} '{raw}': expected a duration such as 50ms or 1s");
    }
    Ok(())
}

fn validate_delay_config(step_name: &str, delay: &DelayConfig) -> Result<()> {
    match delay {
        DelayConfig::Duration(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                bail!("Step '{}' delay duration must not be empty", step_name);
            }
            if !trimmed.contains("${") && parse_duration(trimmed).is_none() {
                bail!("Step '{}' invalid delay duration '{}'", step_name, trimmed);
            }
        }
        DelayConfig::Structured(cfg) => {
            if let Some(jitter) = cfg.jitter
                && (!jitter.is_finite() || !(0.0..=1.0).contains(&jitter))
            {
                bail!(
                    "Step '{}' delay.jitter '{}' must be between 0.0 and 1.0",
                    step_name,
                    jitter
                );
            }
            match (&cfg.duration, &cfg.min, &cfg.max) {
                (Some(raw), None, None) => {
                    let trimmed = raw.trim();
                    if trimmed.is_empty() {
                        bail!("Step '{}' delay.duration must not be empty", step_name);
                    }
                    if !trimmed.contains("${") && parse_duration(trimmed).is_none() {
                        bail!("Step '{}' invalid delay.duration '{}'", step_name, trimmed);
                    }
                }
                (None, Some(min_raw), Some(max_raw)) => {
                    let min_trim = min_raw.trim();
                    let max_trim = max_raw.trim();
                    if min_trim.is_empty() || max_trim.is_empty() {
                        bail!(
                            "Step '{}' delay.min and delay.max must not be empty",
                            step_name
                        );
                    }
                    let min_d = if min_trim.contains("${") {
                        None
                    } else {
                        match parse_duration(min_trim) {
                            Some(d) if !d.is_zero() => Some(d),
                            Some(_) => {
                                bail!("Step '{}' delay.min '{}' must be > 0", step_name, min_trim)
                            }
                            None => bail!("Step '{}' invalid delay.min '{}'", step_name, min_trim),
                        }
                    };
                    let max_d = if max_trim.contains("${") {
                        None
                    } else {
                        match parse_duration(max_trim) {
                            Some(d) if !d.is_zero() => Some(d),
                            Some(_) => {
                                bail!("Step '{}' delay.max '{}' must be > 0", step_name, max_trim)
                            }
                            None => bail!("Step '{}' invalid delay.max '{}'", step_name, max_trim),
                        }
                    };
                    if let (Some(lo), Some(hi)) = (min_d, max_d)
                        && hi < lo
                    {
                        bail!(
                            "Step '{}' delay.max ({}) must be >= delay.min ({})",
                            step_name,
                            max_trim,
                            min_trim
                        );
                    }
                }
                (Some(_), Some(_), _) | (Some(_), _, Some(_)) => {
                    bail!(
                        "Step '{}' structured delay cannot combine 'duration' with 'min'/'max'",
                        step_name
                    );
                }
                _ => {
                    bail!(
                        "Step '{}' structured delay requires either 'duration' or both 'min' and 'max'",
                        step_name
                    );
                }
            }
        }
    }
    Ok(())
}

fn validate_poll_config(step_name: &str, poll: &PollConfig) -> Result<()> {
    let interval = match parse_duration(poll.interval.trim()) {
        Some(d) => d,
        None => bail!(
            "Step '{}' invalid poll.interval '{}'",
            step_name,
            poll.interval
        ),
    };
    if interval < Duration::from_millis(MIN_POLL_INTERVAL_MS) {
        bail!(
            "Step '{}' poll.interval '{}' is below minimum floor of {}ms",
            step_name,
            poll.interval,
            MIN_POLL_INTERVAL_MS
        );
    }

    match parse_duration(poll.within.trim()) {
        Some(d) if !d.is_zero() => {}
        Some(_) => bail!("Step '{}' poll.within must be > 0", step_name),
        None => bail!("Step '{}' invalid poll.within '{}'", step_name, poll.within),
    }

    if poll.max_attempts == 0 {
        bail!("Step '{}' poll.max_attempts must be >= 1", step_name);
    }

    if let Some(backoff) = &poll.backoff {
        let norm = backoff.trim().to_ascii_lowercase();
        if !matches!(norm.as_str(), "constant" | "linear" | "exponential") {
            bail!(
                "Step '{}' invalid poll.backoff '{}': expected 'constant', 'linear', or 'exponential'",
                step_name,
                backoff
            );
        }
    }

    if let Some(max_iv) = &poll.max_interval {
        match parse_duration(max_iv.trim()) {
            Some(d) if d >= interval => {}
            Some(_) => bail!(
                "Step '{}' poll.max_interval '{}' must be >= poll.interval '{}'",
                step_name,
                max_iv,
                poll.interval
            ),
            None => bail!(
                "Step '{}' invalid poll.max_interval '{}'",
                step_name,
                max_iv
            ),
        }
    }

    if let Some(jitter) = poll.jitter
        && (!jitter.is_finite() || !(0.0..=1.0).contains(&jitter))
    {
        bail!(
            "Step '{}' poll.jitter '{}' must be between 0.0 and 1.0",
            step_name,
            jitter
        );
    }

    if poll.until.is_empty() {
        bail!(
            "Step '{}' poll.until must contain at least one condition",
            step_name
        );
    }
    for (idx, rule) in poll.until.iter().enumerate() {
        if let Err(err) = crate::engine::validate_expr::validate_rule_syntax(rule) {
            bail!(
                "Step '{}' poll.until[{}] invalid ({}): {}",
                step_name,
                idx,
                rule,
                err
            );
        }
    }

    Ok(())
}

fn validate_step_rules(step: &Step) -> Result<()> {
    if let Some(rules) = &step.validate {
        for (idx, rule) in rules.iter().enumerate() {
            if let Err(err) = crate::engine::validate_expr::validate_rule_syntax(rule) {
                bail!(
                    "Step '{}' validate[{}] invalid ({}): {}",
                    step.name,
                    idx,
                    rule,
                    err
                );
            }
        }
    }
    if let Some(branches) = &step.parallel {
        for branch in branches {
            for inner in branch {
                validate_step_rules(inner)?;
            }
        }
    }
    if let Some(do_block) = &step.do_steps {
        match do_block {
            DoBlock::Single(inner) => validate_step_rules(inner)?,
            DoBlock::Multiple(steps) => {
                for inner in steps {
                    validate_step_rules(inner)?;
                }
            }
            DoBlock::Inline(_) => {}
        }
    }
    Ok(())
}

fn validate_step_track_metrics(step: &Step) -> Result<()> {
    if let Some(tm) = &step.track_metric {
        if tm.name.trim().is_empty() {
            bail!("Step '{}' has track_metric with empty 'name'", step.name);
        }
        if tm.value.trim().is_empty() {
            bail!(
                "Step '{}' track_metric '{}' requires non-empty 'value'",
                step.name,
                tm.name
            );
        }
    }
    if let Some(branches) = &step.parallel {
        for branch in branches {
            for inner in branch {
                validate_step_track_metrics(inner)?;
            }
        }
    }
    if let Some(do_block) = &step.do_steps {
        match do_block {
            DoBlock::Single(inner) => validate_step_track_metrics(inner)?,
            DoBlock::Multiple(steps) => {
                for inner in steps {
                    validate_step_track_metrics(inner)?;
                }
            }
            DoBlock::Inline(_) => {}
        }
    }
    Ok(())
}

/// Validates all `connection`, `auth_profile`, and `tls_profile` references in `plan` against `registry`.
pub fn validate_profile_references(
    plan: &ExecutionPlan,
    registry: &crate::profiles::ProfileRegistry,
) -> Result<()> {
    validate_profile_references_with_vars(plan, registry, None)
}

/// Validates profile references while applying optional cross-profile `{{var}}` interpolation.
pub fn validate_profile_references_with_vars(
    plan: &ExecutionPlan,
    registry: &ProfileRegistry,
    vars: Option<&ResolvedVariables>,
) -> Result<()> {
    let env = plan.config.env.as_str();
    let strict = plan.config.strict_variables;

    if let Some(auth_name) = &plan.config.auth_profile {
        ensure_auth_exists(
            registry,
            env,
            auth_name,
            "config.auth_profile",
            vars,
            strict,
        )?;
    }
    if let Some(tls_name) = &plan.config.tls_profile {
        ensure_tls_exists(registry, env, tls_name, "config.tls_profile")?;
    }
    if let Some(conn_name) = &plan.config.connection {
        ensure_connection_exists(registry, env, conn_name, "config.connection", vars, strict)?;
    }

    for ds in &plan.data_sources {
        let src_lower = ds.source.as_deref().map(|s| s.trim().to_ascii_lowercase());
        if let Some(auth_name) = &ds.auth_profile {
            ensure_auth_exists(
                registry,
                env,
                auth_name,
                &format!("data_sources.{}.auth_profile", ds.name),
                vars,
                strict,
            )?;
        }
        if let Some(tls_name) = &ds.tls_profile {
            ensure_tls_exists(
                registry,
                env,
                tls_name,
                &format!("data_sources.{}.tls_profile", ds.name),
            )?;
        }
        if matches!(src_lower.as_deref(), Some("database" | "postgres"))
            && let Some(conn_raw) = ds.connection.as_deref()
            && crate::engine::pool::looks_like_profile_name(conn_raw)
        {
            let conn = ensure_connection_exists(
                registry,
                env,
                conn_raw,
                &format!("data_sources.{}.connection", ds.name),
                vars,
                strict,
            )?;
            if conn.spec.protocol != crate::profiles::ConnectionProtocol::Postgres {
                bail!(
                    "data_sources.{}.connection '{}' uses protocol '{}', expected 'postgres'",
                    ds.name,
                    conn_raw,
                    conn.spec.protocol.as_str()
                );
            }
        }
        if matches!(src_lower.as_deref(), Some("arrow_flight" | "flight_sql"))
            && let Some(conn_raw) = ds.connection.as_deref()
            && crate::engine::pool::looks_like_profile_name(conn_raw)
        {
            let conn = ensure_connection_exists(
                registry,
                env,
                conn_raw,
                &format!("data_sources.{}.connection", ds.name),
                vars,
                strict,
            )?;
            if conn.spec.protocol != crate::profiles::ConnectionProtocol::ArrowFlight {
                bail!(
                    "data_sources.{}.connection '{}' uses protocol '{}', expected 'arrow_flight'",
                    ds.name,
                    conn_raw,
                    conn.spec.protocol.as_str()
                );
            }
        }
        if matches!(src_lower.as_deref(), Some("cosmos" | "cosmos_nosql"))
            && let Some(conn_raw) = ds.connection.as_deref()
            && crate::engine::pool::looks_like_profile_name(conn_raw)
        {
            let conn = ensure_connection_exists(
                registry,
                env,
                conn_raw,
                &format!("data_sources.{}.connection", ds.name),
                vars,
                strict,
            )?;
            if conn.spec.protocol != crate::profiles::ConnectionProtocol::Cosmos {
                bail!(
                    "data_sources.{}.connection '{}' uses protocol '{}', expected 'cosmos'",
                    ds.name,
                    conn_raw,
                    conn.spec.protocol.as_str()
                );
            }
            let has_db = ds
                .database
                .as_deref()
                .or(conn.spec.database.as_deref())
                .is_some_and(|s| !s.trim().is_empty())
                || conn
                    .spec
                    .kafka
                    .connection_string
                    .as_deref()
                    .is_some_and(|s| s.to_ascii_lowercase().contains("database="));
            if !has_db {
                bail!(
                    "data_sources.{} (source: cosmos) requires 'database' on the data source or connection profile '{}'",
                    ds.name,
                    conn_raw
                );
            }
            let has_container = ds
                .container
                .as_deref()
                .or(conn.spec.container.as_deref())
                .is_some_and(|s| !s.trim().is_empty())
                || conn
                    .spec
                    .kafka
                    .connection_string
                    .as_deref()
                    .is_some_and(|s| s.to_ascii_lowercase().contains("container="));
            if !has_container {
                bail!(
                    "data_sources.{} (source: cosmos) requires 'container' on the data source or connection profile '{}'",
                    ds.name,
                    conn_raw
                );
            }
        }
        if matches!(src_lower.as_deref(), Some("solr" | "solrcloud"))
            && let Some(conn_raw) = ds.connection.as_deref()
            && crate::engine::pool::looks_like_profile_name(conn_raw)
        {
            let conn = ensure_connection_exists(
                registry,
                env,
                conn_raw,
                &format!("data_sources.{}.connection", ds.name),
                vars,
                strict,
            )?;
            if conn.spec.protocol != crate::profiles::ConnectionProtocol::Solr {
                bail!(
                    "data_sources.{}.connection '{}' uses protocol '{}', expected 'solr'",
                    ds.name,
                    conn_raw,
                    conn.spec.protocol.as_str()
                );
            }
            let has_collection = ds
                .collection
                .as_deref()
                .or(conn.spec.collection.as_deref())
                .or_else(|| {
                    plan.config
                        .solr
                        .as_ref()
                        .and_then(|s| s.collection.as_deref())
                })
                .is_some_and(|s| !s.trim().is_empty());
            if !has_collection {
                bail!(
                    "data_sources.{} (source: solr) requires 'collection' on the data source, connection profile '{}', or config.solr",
                    ds.name,
                    conn_raw
                );
            }
        }
        if matches!(src_lower.as_deref(), Some("ldap" | "ldaps"))
            && let Some(conn_raw) = ds.connection.as_deref()
            && crate::engine::pool::looks_like_profile_name(conn_raw)
        {
            let conn = ensure_connection_exists(
                registry,
                env,
                conn_raw,
                &format!("data_sources.{}.connection", ds.name),
                vars,
                strict,
            )?;
            if conn.spec.protocol != crate::profiles::ConnectionProtocol::Ldap {
                bail!(
                    "data_sources.{}.connection '{}' uses protocol '{}', expected 'ldap'",
                    ds.name,
                    conn_raw,
                    conn.spec.protocol.as_str()
                );
            }
        }
    }

    for task in &plan.tasks {
        validate_step_profile_refs(
            &task.step_definition,
            env,
            registry,
            plan.config.connection.as_deref(),
            vars,
            strict,
        )?;
    }

    Ok(())
}

/// Shared pre-run pipeline: inspects YAML headers, resolves 2D scoped globals, parameterizes AST, compiles, and validates profiles.
#[hotpath::measure]
pub async fn prepare_execution_plan(
    yaml: &str,
    env_override: Option<&str>,
    strict_override: Option<bool>,
    registry: &ProfileRegistry,
) -> Result<(TestPlan, ExecutionPlan, ResolvedVariables)> {
    let header = inspect_yaml_header(yaml)?;
    let effective_env = normalize_env(env_override.or(header.env.as_deref()));
    let resolver = CompositeSecretResolver::with_defaults();
    let resolved_vars = registry
        .resolve_variables(&effective_env, header.test_namespace.as_deref(), &resolver)
        .await?;

    let test_plan = TestPlan::from_yaml_str_with_globals(yaml, &resolved_vars, strict_override)?;
    let mut exec_plan = Compiler::compile(&test_plan)?;
    exec_plan.config.env = effective_env;
    if let Some(strict) = strict_override {
        exec_plan.config.strict_variables = strict;
    }
    validate_profile_references_with_vars(&exec_plan, registry, Some(&resolved_vars))?;
    Ok((test_plan, exec_plan, resolved_vars))
}

/// Returns a copy of `plan` safe for Sled/SQL storage and UI/API inspection by redacting
/// sensitive keys, URL credentials/query params, headers, form/XML/SQL bodies, and registered secret values.
#[must_use]
#[hotpath::measure]
pub fn scrub_plan_for_storage(plan: &ExecutionPlan, secret_values: &[String]) -> ExecutionPlan {
    use crate::profiles::{is_sensitive_key_name, redact_text_secrets};

    let mut sanitized = plan.clone();
    for warning in &mut sanitized.warnings {
        warning.step = redact_text_secrets(&warning.step, secret_values);
        warning.message = redact_text_secrets(&warning.message, secret_values);
    }
    if !sanitized.initial_variables.is_empty() {
        sanitized.initial_variables = redact_map(&sanitized.initial_variables);
    }
    for v in sanitized.initial_variables.values_mut() {
        *v = redact_text_secrets(v, secret_values);
    }
    if !sanitized.plan_variables.is_empty() {
        let mut scrubbed_plan_vars = HashMap::with_capacity(sanitized.plan_variables.len());
        for (k, mut v) in sanitized.plan_variables.drain() {
            if is_sensitive_key_name(&k) {
                scrubbed_plan_vars.insert(k, serde_json::Value::String("[REDACTED]".to_string()));
            } else {
                crate::engine::context::redact_json_value_and_text(&mut v, secret_values);
                scrubbed_plan_vars.insert(k, v);
            }
        }
        sanitized.plan_variables = scrubbed_plan_vars;
    }
    if let Some(grpc) = &mut sanitized.config.grpc {
        if let Some(ep) = &mut grpc.endpoint {
            *ep = redact_text_secrets(ep, secret_values);
        }
        if let Some(meta) = &mut grpc.metadata {
            scrub_string_map_for_storage(meta, secret_values);
        }
        if let Some(tls) = &mut grpc.tls
            && let Some(key) = &mut tls.client_key
            && !key.is_empty()
            && !crate::profiles::is_secret_reference(key)
        {
            *key = "[REDACTED]".to_string();
        }
    }
    if let Some(cosmos) = &mut sanitized.config.cosmos {
        if let Some(ep) = &mut cosmos.endpoint {
            *ep = redact_text_secrets(ep, secret_values);
        }
        if let Some(cs) = &mut cosmos.connection_string
            && !cs.is_empty()
            && !crate::profiles::is_secret_reference(cs)
        {
            *cs = "[REDACTED]".to_string();
        }
    }
    if let Some(ldap) = &mut sanitized.config.ldap {
        if let Some(ep) = &mut ldap.endpoint {
            *ep = redact_text_secrets(ep, secret_values);
        }
        if let Some(pw) = &mut ldap.bind_password
            && !pw.is_empty()
            && !crate::profiles::is_secret_reference(pw)
        {
            *pw = "[REDACTED]".to_string();
        }
    }
    if let Some(flight) = &mut sanitized.config.arrow_flight {
        if let Some(ep) = &mut flight.endpoint {
            *ep = redact_text_secrets(ep, secret_values);
        }
        if let Some(meta) = &mut flight.metadata {
            scrub_string_map_for_storage(meta, secret_values);
        }
        if let Some(tls) = &mut flight.tls
            && let Some(key) = &mut tls.client_key
            && !key.is_empty()
            && !crate::profiles::is_secret_reference(key)
        {
            *key = "[REDACTED]".to_string();
        }
    }
    if let Some(solr) = &mut sanitized.config.solr {
        if let Some(base) = &mut solr.base_url {
            *base = redact_text_secrets(base, secret_values);
        }
        if let Some(ep) = &mut solr.endpoint {
            *ep = redact_text_secrets(ep, secret_values);
        }
        if let Some(eps) = &mut solr.endpoints {
            for ep in eps.iter_mut() {
                *ep = redact_text_secrets(ep, secret_values);
            }
        }
    }
    if let Some(cosmos) = &mut sanitized.config.cosmos {
        if let Some(ep) = &mut cosmos.endpoint {
            *ep = redact_text_secrets(ep, secret_values);
        }
        if let Some(cs) = &mut cosmos.connection_string
            && !cs.is_empty()
            && !crate::profiles::is_secret_reference(cs)
        {
            *cs = "[REDACTED]".to_string();
        }
    }
    if let Some(pg) = &mut sanitized.config.postgres
        && let Some(ep) = &mut pg.endpoint
    {
        *ep = redact_text_secrets(ep, secret_values);
    }
    if let Some(cql) = &mut sanitized.config.cassandra
        && let Some(ep) = &mut cql.endpoint
    {
        *ep = redact_text_secrets(ep, secret_values);
    }
    for ds in &mut sanitized.data_sources {
        if let Some(conn) = &mut ds.connection {
            *conn = redact_text_secrets(conn, secret_values);
        }
        if let Some(query) = &mut ds.query {
            *query = redact_text_secrets(query, secret_values);
        }
        if let Some(path) = &mut ds.path {
            *path = redact_text_secrets(path, secret_values);
        }
    }
    for task in &mut sanitized.tasks {
        scrub_step_for_storage(&mut task.step_definition, secret_values);
    }
    sanitized
}

fn scrub_string_map_for_storage(map: &mut HashMap<String, String>, secret_values: &[String]) {
    for (k, v) in map.iter_mut() {
        if crate::profiles::is_sensitive_key_name(k) {
            if !v.is_empty() && !crate::profiles::is_secret_reference(v) {
                *v = "[REDACTED]".to_string();
            }
        } else {
            *v = crate::profiles::redact_text_secrets(v, secret_values);
        }
    }
}

fn scrub_yaml_value_for_storage(val: &mut serde_yaml::Value, secret_values: &[String]) {
    match val {
        serde_yaml::Value::Mapping(map) => {
            for (k, child) in map.iter_mut() {
                if let Some(key_str) = k.as_str()
                    && crate::profiles::is_sensitive_key_name(key_str)
                {
                    if let serde_yaml::Value::String(s) = child {
                        if !s.is_empty() && !crate::profiles::is_secret_reference(s) {
                            *s = "[REDACTED]".to_string();
                        }
                    } else {
                        *child = serde_yaml::Value::String("[REDACTED]".to_string());
                    }
                } else {
                    scrub_yaml_value_for_storage(child, secret_values);
                }
            }
        }
        serde_yaml::Value::Sequence(items) => {
            for item in items.iter_mut() {
                scrub_yaml_value_for_storage(item, secret_values);
            }
        }
        serde_yaml::Value::String(s) => {
            *s = crate::profiles::redact_text_secrets(s, secret_values);
        }
        _ => {}
    }
}

fn scrub_mock_response_for_storage(
    resp: &mut crate::dsl::dsl_parser::MockResponse,
    secret_values: &[String],
) {
    if let Some(headers) = &mut resp.headers {
        scrub_string_map_for_storage(headers, secret_values);
    }
    if let Some(body) = &mut resp.body {
        scrub_yaml_value_for_storage(body, secret_values);
    }
}

fn scrub_step_for_storage(step: &mut crate::dsl::dsl_parser::Step, secret_values: &[String]) {
    use crate::profiles::{
        is_secret_reference, redact_bearer_and_basic, redact_text_secrets, redact_url_credentials,
    };

    if let Some(ep) = &mut step.endpoint {
        *ep = redact_text_secrets(ep, secret_values);
    }
    if let Some(path) = &mut step.path {
        *path = redact_text_secrets(path, secret_values);
    }
    if let Some(conn) = &mut step.connection {
        *conn = redact_text_secrets(conn, secret_values);
    }
    if let Some(query) = &mut step.query {
        *query = redact_text_secrets(query, secret_values);
    }
    if let Some(script) = &mut step.script {
        *script = redact_text_secrets(script, secret_values);
    }
    if let Some(headers) = &mut step.headers {
        scrub_string_map_for_storage(headers, secret_values);
    }
    if let Some(metadata) = &mut step.metadata {
        scrub_string_map_for_storage(metadata, secret_values);
    }
    if let Some(params) = &mut step.params {
        scrub_string_map_for_storage(params, secret_values);
    }
    if let Some(cosmos) = &mut step.cosmos {
        if let Some(item) = &mut cosmos.item {
            scrub_yaml_value_for_storage(item, secret_values);
        }
        if let Some(params) = &mut cosmos.parameters {
            for v in params.values_mut() {
                scrub_yaml_value_for_storage(v, secret_values);
            }
        }
        if let Some(query) = &mut cosmos.query {
            *query = redact_text_secrets(query, secret_values);
        }
        if let Some(tok) = &mut cosmos.session_token
            && !tok.is_empty()
            && !is_secret_reference(tok)
        {
            *tok = "[REDACTED]".to_string();
        }
        if let Some(ops) = &mut cosmos.batch_operations {
            for op in ops {
                if let Some(item) = &mut op.item {
                    scrub_yaml_value_for_storage(item, secret_values);
                }
            }
        }
        if let Some(ops) = &mut cosmos.patch_operations {
            for op in ops {
                if let Some(val) = &mut op.value {
                    scrub_yaml_value_for_storage(val, secret_values);
                }
            }
        }
    }
    if let Some(solr) = &mut step.solr {
        if let Some(q) = &mut solr.q {
            *q = redact_text_secrets(q, secret_values);
        }
        if let Some(fqs) = &mut solr.fq {
            for fq in fqs.iter_mut() {
                *fq = redact_text_secrets(fq, secret_values);
            }
        }
        if let Some(dq) = &mut solr.delete_query {
            *dq = redact_text_secrets(dq, secret_values);
        }
        if let Some(xml) = &mut solr.xml {
            *xml = redact_text_secrets(xml, secret_values);
        }
        if let Some(doc) = &mut solr.doc {
            scrub_yaml_value_for_storage(doc, secret_values);
        }
        if let Some(docs) = &mut solr.docs {
            for doc in docs.iter_mut() {
                scrub_yaml_value_for_storage(doc, secret_values);
            }
        }
        if let Some(jf) = &mut solr.json_facet {
            scrub_yaml_value_for_storage(jf, secret_values);
        }
        for map in [
            &mut solr.set,
            &mut solr.add,
            &mut solr.add_distinct,
            &mut solr.inc,
            &mut solr.remove,
        ]
        .into_iter()
        .flatten()
        {
            for (k, v) in map.iter_mut() {
                if crate::profiles::is_sensitive_key_name(k) {
                    *v = serde_yaml::Value::String("[REDACTED]".to_string());
                } else {
                    scrub_yaml_value_for_storage(v, secret_values);
                }
            }
        }
        if let Some(extra) = &mut solr.extra_params {
            scrub_string_map_for_storage(extra, secret_values);
        }
    }
    if let Some(pg) = &mut step.postgres {
        if let Some(q) = &mut pg.query {
            *q = redact_text_secrets(q, secret_values);
        }
        if let Some(params) = &mut pg.params {
            for p in params.iter_mut() {
                scrub_yaml_value_for_storage(p, secret_values);
            }
        }
        if let Some(stmts) = &mut pg.statements {
            for s in stmts.iter_mut() {
                s.query = redact_text_secrets(&s.query, secret_values);
                if let Some(params) = &mut s.params {
                    for p in params.iter_mut() {
                        scrub_yaml_value_for_storage(p, secret_values);
                    }
                }
            }
        }
    }
    if let Some(cql) = &mut step.cassandra {
        if let Some(q) = &mut cql.query {
            *q = redact_text_secrets(q, secret_values);
        }
        if let Some(params) = &mut cql.params {
            for p in params.iter_mut() {
                scrub_yaml_value_for_storage(p, secret_values);
            }
        }
        if let Some(stmts) = &mut cql.statements {
            for s in stmts.iter_mut() {
                s.query = redact_text_secrets(&s.query, secret_values);
                if let Some(params) = &mut s.params {
                    for p in params.iter_mut() {
                        scrub_yaml_value_for_storage(p, secret_values);
                    }
                }
            }
        }
    }
    if let Some(body) = &mut step.body {
        scrub_yaml_value_for_storage(body, secret_values);
    }
    if let Some(msg) = &mut step.message {
        scrub_yaml_value_for_storage(msg, secret_values);
    }
    if let Some(ldap) = &mut step.ldap {
        if let Some(pw) = &mut ldap.password
            && !pw.is_empty()
            && !is_secret_reference(pw)
        {
            *pw = "[REDACTED]".to_string();
        }
        if let Some(bpw) = &mut ldap.bind_password
            && !bpw.is_empty()
            && !is_secret_reference(bpw)
        {
            *bpw = "[REDACTED]".to_string();
        }
        if let Some(crate::dsl::dsl_parser::LdapAttributes::Map(attrs)) = &mut ldap.attributes {
            for (k, v) in attrs.iter_mut() {
                if crate::profiles::is_sensitive_key_name(k) {
                    *v = serde_yaml::Value::String("[REDACTED]".to_string());
                } else {
                    scrub_yaml_value_for_storage(v, secret_values);
                }
            }
        }
        if let Some(entry) = &mut ldap.entry {
            for (k, v) in entry.iter_mut() {
                if crate::profiles::is_sensitive_key_name(k) {
                    *v = serde_yaml::Value::String("[REDACTED]".to_string());
                } else {
                    scrub_yaml_value_for_storage(v, secret_values);
                }
            }
        }
        if let Some(mods) = &mut ldap.modifications {
            for m in mods.iter_mut() {
                if crate::profiles::is_sensitive_key_name(&m.attribute) {
                    if m.value.is_some() {
                        m.value = Some(serde_yaml::Value::String("[REDACTED]".to_string()));
                    }
                    if m.values.is_some() {
                        m.values = Some(vec![serde_yaml::Value::String("[REDACTED]".to_string())]);
                    }
                } else {
                    if let Some(v) = &mut m.value {
                        scrub_yaml_value_for_storage(v, secret_values);
                    }
                    if let Some(vals) = &mut m.values {
                        for v in vals.iter_mut() {
                            scrub_yaml_value_for_storage(v, secret_values);
                        }
                    }
                }
            }
        }
    }
    if let Some(flight) = &mut step.flight
        && let Some(ticket) = &mut flight.ticket
        && !ticket.is_empty()
        && !is_secret_reference(ticket)
    {
        *ticket = redact_text_secrets(ticket, secret_values);
    }
    if let Some(tls) = &mut step.tls
        && let Some(key) = &mut tls.client_key
        && !key.is_empty()
        && !is_secret_reference(key)
    {
        *key = "[REDACTED]".to_string();
    }
    if let Some(mock) = &mut step.mock {
        if let Some(resp) = &mut mock.response {
            scrub_mock_response_for_storage(resp, secret_values);
        }
        if let Some(resps) = &mut mock.responses {
            for r in resps {
                scrub_mock_response_for_storage(r, secret_values);
            }
        }
        if let Some(beh) = &mut mock.behavior
            && let Some(err_resp) = &mut beh.error_response
        {
            scrub_mock_response_for_storage(err_resp, secret_values);
        }
    }
    if let Some(rules) = &mut step.validate {
        for r in rules {
            let s = crate::engine::context::scrub_secret_substrings(r, secret_values);
            let s = redact_url_credentials(&s);
            *r = redact_bearer_and_basic(&s);
        }
    }
    if let Some(poll) = &mut step.poll {
        for r in &mut poll.until {
            let s = crate::engine::context::scrub_secret_substrings(r, secret_values);
            let s = redact_url_credentials(&s);
            *r = redact_bearer_and_basic(&s);
        }
    }
}

fn ensure_auth_exists(
    registry: &ProfileRegistry,
    env: &str,
    name: &str,
    origin: &str,
    vars: Option<&ResolvedVariables>,
    strict: bool,
) -> Result<crate::profiles::StoredProfile<crate::profiles::AuthProfile>> {
    let found = registry
        .resolve_auth_with_vars(env, name, vars, strict)
        .map_err(|e| anyhow::anyhow!("{origin} ('{name}') failed to resolve: {e}"))?
        .ok_or_else(|| {
            anyhow::anyhow!(
                "{origin} references unknown auth_profile '{name}' in environment '{env}' (or 'default')"
            )
        })?;
    if let Some(tls_ref) = found.spec.referenced_tls_profile() {
        ensure_tls_exists(
            registry,
            env,
            tls_ref,
            &format!("auth_profile '{name}'.tls_profile"),
        )?;
    }
    Ok(found)
}

fn ensure_tls_exists(
    registry: &ProfileRegistry,
    env: &str,
    name: &str,
    origin: &str,
) -> Result<crate::profiles::StoredProfile<crate::profiles::TlsProfile>> {
    registry
        .resolve_tls(env, name)
        .map_err(|e| anyhow::anyhow!("{origin} ('{name}') failed to resolve: {e}"))?
        .ok_or_else(|| {
            anyhow::anyhow!(
                "{origin} references unknown tls_profile '{name}' in environment '{env}' (or 'default')"
            )
        })
}

fn ensure_connection_exists(
    registry: &ProfileRegistry,
    env: &str,
    name: &str,
    origin: &str,
    vars: Option<&ResolvedVariables>,
    strict: bool,
) -> Result<crate::profiles::StoredProfile<crate::profiles::ConnectionProfile>> {
    let conn = registry
        .resolve_connection_with_vars(env, name, vars, strict)
        .map_err(|e| anyhow::anyhow!("{origin} ('{name}') failed to resolve: {e}"))?
        .ok_or_else(|| {
            anyhow::anyhow!(
                "{origin} references unknown connection '{name}' in environment '{env}' (or 'default')"
            )
        })?;
    if let Some(auth_ref) = &conn.spec.auth_profile {
        ensure_auth_exists(
            registry,
            env,
            auth_ref,
            &format!("connection '{name}'.auth_profile"),
            vars,
            strict,
        )?;
    }
    if let Some(inline_auth) = &conn.spec.auth
        && let Some(tls_ref) = inline_auth.referenced_tls_profile()
    {
        ensure_tls_exists(
            registry,
            env,
            tls_ref,
            &format!("connection '{name}'.auth.tls_profile"),
        )?;
    }
    if let Some(tls_ref) = &conn.spec.tls_profile {
        ensure_tls_exists(
            registry,
            env,
            tls_ref,
            &format!("connection '{name}'.tls_profile"),
        )?;
    }
    Ok(conn)
}

fn validate_step_profile_refs(
    step: &Step,
    env: &str,
    registry: &ProfileRegistry,
    default_conn: Option<&str>,
    vars: Option<&ResolvedVariables>,
    strict: bool,
) -> Result<()> {
    if let Some(auth_name) = &step.auth_profile {
        ensure_auth_exists(
            registry,
            env,
            auth_name,
            &format!("step '{}'.auth_profile", step.name),
            vars,
            strict,
        )?;
    }
    if let Some(tls_name) = &step.tls_profile {
        ensure_tls_exists(
            registry,
            env,
            tls_name,
            &format!("step '{}'.tls_profile", step.name),
        )?;
    }
    if let Some(conn_raw) = &step.connection {
        if registry
            .resolve_connection_with_vars(env, conn_raw, vars, strict)
            .map_err(|e| anyhow::anyhow!("step '{}'.connection failed to resolve: {e}", step.name))?
            .is_some()
        {
            ensure_connection_exists(
                registry,
                env,
                conn_raw,
                &format!("step '{}'.connection", step.name),
                vars,
                strict,
            )?;
        } else if crate::engine::pool::looks_like_profile_name(conn_raw) {
            bail!(
                "step '{}'.connection references unknown connection '{}' in environment '{}' (or 'default')",
                step.name,
                conn_raw,
                env
            );
        }
    } else if step.path.is_some() && step.endpoint.is_none() && default_conn.is_none() {
        bail!(
            "step '{}' specifies 'path' without 'connection' or 'config.connection'",
            step.name
        );
    }

    if let Some(branches) = &step.parallel {
        for branch in branches {
            for inner in branch {
                validate_step_profile_refs(inner, env, registry, default_conn, vars, strict)?;
            }
        }
    }
    if let Some(do_block) = &step.do_steps {
        match do_block {
            DoBlock::Single(inner) => {
                validate_step_profile_refs(inner, env, registry, default_conn, vars, strict)?;
            }
            DoBlock::Multiple(steps) => {
                for inner in steps {
                    validate_step_profile_refs(inner, env, registry, default_conn, vars, strict)?;
                }
            }
            DoBlock::Inline(inline) => {
                if let Some(auth_name) = &inline.auth_profile {
                    ensure_auth_exists(
                        registry,
                        env,
                        auth_name,
                        &format!("step '{}'.do.auth_profile", step.name),
                        vars,
                        strict,
                    )?;
                }
                if let Some(tls_name) = &inline.tls_profile {
                    ensure_tls_exists(
                        registry,
                        env,
                        tls_name,
                        &format!("step '{}'.do.tls_profile", step.name),
                    )?;
                }
                if let Some(conn_raw) = &inline.connection {
                    if registry
                        .resolve_connection_with_vars(env, conn_raw, vars, strict)
                        .map_err(|e| {
                            anyhow::anyhow!(
                                "step '{}'.do.connection failed to resolve: {e}",
                                step.name
                            )
                        })?
                        .is_some()
                    {
                        ensure_connection_exists(
                            registry,
                            env,
                            conn_raw,
                            &format!("step '{}'.do.connection", step.name),
                            vars,
                            strict,
                        )?;
                    } else if crate::engine::pool::looks_like_profile_name(conn_raw) {
                        bail!(
                            "step '{}'.do.connection references unknown connection '{}' in environment '{}' (or 'default')",
                            step.name,
                            conn_raw,
                            env
                        );
                    }
                } else if inline.path.is_some()
                    && inline.endpoint.is_none()
                    && default_conn.is_none()
                {
                    bail!(
                        "step '{}'.do specifies 'path' without 'connection' or 'config.connection'",
                        step.name
                    );
                }
            }
        }
    }
    Ok(())
}

fn validate_business_rules_block(validation: &ValidationBlock) -> Result<()> {
    let Some(rules) = &validation.business_rules else {
        return Ok(());
    };
    for rule in rules {
        if rule.name.trim().is_empty() {
            bail!("Business rule 'name' must not be empty");
        }
        if rule.actual.trim().is_empty() {
            bail!(
                "Business rule '{}' requires a non-empty 'actual' expression",
                rule.name
            );
        }
        if let Some(op) = &rule.operator {
            let trimmed = op.trim();
            if !matches!(trimmed, ">=" | "<=" | ">" | "<" | "==" | "!=") {
                bail!(
                    "Invalid operator '{}' on business rule '{}': expected one of >=, <=, >, <, ==, !=",
                    op,
                    rule.name
                );
            }
            if rule.threshold.is_none() {
                bail!(
                    "Business rule '{}' specifies 'operator' without 'threshold'",
                    rule.name
                );
            }
        }
    }
    Ok(())
}

/// Validates schema keys, resolved globals, compilation, and profile references.
/// Returns the same structured diagnostics for CLI, REST, and MCP callers.
pub fn validate_plan_full(
    yaml: &str,
    env_override: Option<&str>,
    registry: &ProfileRegistry,
    strict_override: Option<bool>,
) -> Result<serde_json::Value> {
    Ok(
        match compile_for_validation(yaml, env_override, registry, strict_override) {
            Ok((diagnostics, _, _)) | Err(diagnostics) => diagnostics,
        },
    )
}

/// Keep the same compiled inputs for optional live checks. Never compile a second
/// time or resolve a second set of variables after static validation succeeds.
pub(crate) fn compile_for_validation(
    yaml: &str,
    env_override: Option<&str>,
    registry: &ProfileRegistry,
    strict_override: Option<bool>,
) -> std::result::Result<(serde_json::Value, ExecutionPlan, ResolvedVariables), serde_json::Value> {
    let raw = match crate::dsl::schema_check::parse_merged_yaml_value(yaml) {
        Ok(val) => val,
        Err(e) => {
            return Err(serde_json::json!({
                "valid": false,
                "errors": [format!("YAML parse error: {e}")],
                "unknown_keys": []
            }));
        }
    };
    let unknown_keys = crate::dsl::schema_check::find_unknown_test_plan_keys_in_value(&raw);
    if !unknown_keys.is_empty() {
        let mut errors: Vec<String> = unknown_keys.iter().map(ToString::to_string).collect();
        if let Ok(plan) = serde_yaml::from_value::<TestPlan>(raw)
            && let Err(e) = Compiler::compile(&plan)
        {
            errors.push(format!("Compilation error: {e}"));
        }
        return Err(serde_json::json!({
            "valid": false,
            "errors": errors,
            "unknown_keys": unknown_keys
        }));
    }

    let header = match inspect_yaml_header(yaml) {
        Ok(h) => h,
        Err(e) => {
            return Err(serde_json::json!({
                "valid": false,
                "errors": [format!("YAML error: {e}")],
                "unknown_keys": []
            }));
        }
    };
    let effective_env = normalize_env(
        env_override
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or(header.env.as_deref()),
    );
    let resolver = CompositeSecretResolver::with_defaults();
    let resolved = match registry.resolve_variables_sync(
        &effective_env,
        header.test_namespace.as_deref(),
        &resolver,
    ) {
        Ok(r) => r,
        Err(e) => {
            return Err(serde_json::json!({
                "valid": false,
                "errors": [format!("Global variable error: {e}")],
                "unknown_keys": []
            }));
        }
    };

    let plan = match TestPlan::from_yaml_str_with_globals(yaml, &resolved, strict_override) {
        Ok(p) => p,
        Err(e) => {
            return Err(serde_json::json!({
                "valid": false,
                "errors": [format!("YAML parse error: {e}")],
                "unknown_keys": []
            }));
        }
    };
    let mut exec = match Compiler::compile(&plan) {
        Ok(e) => e,
        Err(e) => {
            return Err(serde_json::json!({
                "valid": false,
                "test": plan.test,
                "errors": [format!("Compilation error: {e}")],
                "unknown_keys": []
            }));
        }
    };
    exec.config.env = effective_env;
    if let Some(strict) = strict_override {
        exec.config.strict_variables = strict;
    }
    if let Err(e) = validate_profile_references_with_vars(&exec, registry, Some(&resolved)) {
        return Err(serde_json::json!({
            "valid": false,
            "test": plan.test,
            "errors": [format!("Profile validation error: {e}")],
            "unknown_keys": []
        }));
    }

    let mocked_steps = exec
        .tasks
        .iter()
        .filter(|t| t.step_definition.mock.is_some())
        .count();
    let diagnostics = serde_json::json!({
        "valid": true,
        "test": plan.test,
        "namespace": exec.namespace,
        "env": exec.config.env,
        "virtual_users": exec.config.virtual_users,
        "mock_strategy": exec.config.mock_strategy,
        "step_count": exec.tasks.len(),
        "warnings": exec.warnings,
        "mocked_steps": mocked_steps,
        "real_steps": exec.tasks.len().saturating_sub(mocked_steps),
        "resolved_global_variables": resolved.non_secret_snapshot,
        "secret_variable_names": resolved.secret_names,
        "errors": [],
        "unknown_keys": []
    });
    Ok((diagnostics, exec, resolved))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dsl::dsl_parser::{MockConfig, Step};

    fn make_minimal_step(name: &str) -> Step {
        Step {
            name: name.to_string(),
            description: None,
            protocol: Some("http".to_string()),
            endpoint: None,
            path: None,
            auth_profile: None,
            tls_profile: None,
            method: None,
            headers: None,
            params: None,
            body: None,
            expected_status: None,
            expect_response: None,
            fail_on_http_error: None,
            isolated_client: None,
            topic: None,
            message: None,
            mode: None,
            observe: None,
            expect: None,
            within: None,
            service: None,
            metadata: None,
            proto: None,
            proto_includes: None,
            descriptor_set: None,
            tls: None,
            ldap: None,
            flight: None,
            cosmos: None,
            solr: None,
            postgres: None,
            cassandra: None,
            connection: None,
            query: None,
            r#async: None,
            validate: None,
            on_success: None,
            on_failure: None,
            parallel: None,
            loop_config: None,
            do_steps: None,
            wait_for: None,
            timeout: None,
            think_time: None,
            on_timeout: None,
            retry: None,
            extract: None,
            track_metric: None,
            script: None,
            runtime: None,
            transform: None,
            use_module: None,
            with: None,
            outputs_to: None,
            mock: Some(MockConfig {
                response: None,
                responses: None,
                on_exhausted: None,
                behavior: None,
                request_schema: None,
                response_schema: None,
            }),
            delay: None,
            poll: None,
        }
    }

    #[test]
    fn test_compiler_linear_flow() {
        let plan = TestPlan {
            test: "sales.buyflow.basic".to_string(),
            description: None,
            imports: None,
            config: None,
            data_sources: None,
            functions: None,
            scenario: vec![make_minimal_step("step1"), make_minimal_step("step2")],
            validation: None,
            outputs: None,
            metadata: None,
            base: None,
            extends: None,
        };

        let exec_plan = Compiler::compile(&plan).unwrap();

        assert_eq!(exec_plan.namespace, "sales/buyflow/basic");
        assert_eq!(exec_plan.tasks.len(), 2);
        assert_eq!(exec_plan.config.mock_strategy, "auto");
        assert_eq!(exec_plan.config.timeout_ms, 60_000);
        assert_eq!(exec_plan.config.run_duration_ms, None);
        assert_eq!(exec_plan.config.ramp_up, None);
        assert_eq!(exec_plan.config.step_timeout_ms, 10_000);

        // step2 should depend on step1
        assert_eq!(exec_plan.tasks[1].dependencies.len(), 1);
        assert_eq!(
            exec_plan.tasks[1].dependencies[0],
            exec_plan.tasks[0].task_id
        );
    }

    #[test]
    fn test_compiler_parses_durations_and_rejects_bad_targets() {
        let yaml = r#"
test: orders.checkout
config:
  virtual_users: 5
  duration: 2m
  step_timeout: 2500ms
scenario:
  - name: step1
    protocol: https
    endpoint: /api/orders
    on_failure: handle_err
  - name: handle_err
    protocol: script
    script: "context.err = \"1\";"
"#;
        let plan = TestPlan::from_yaml_str(yaml).unwrap();
        let compiled = Compiler::compile(&plan).unwrap();
        assert_eq!(compiled.config.mock_strategy, "auto");
        assert_eq!(compiled.config.run_duration_ms, Some(120_000));
        // Auto-extended timeout: 120_000 + max(2 * 2_500, 30_000) = 150_000
        assert_eq!(compiled.config.timeout_ms, 150_000);
        assert_eq!(compiled.config.step_timeout_ms, 2_500);
        assert_eq!(compiled.config.virtual_users, 5);
        // Duration defaults trace_mode to failures_only when omitted
        assert_eq!(compiled.config.trace_mode, "failures_only");

        let bad_yaml = r#"
test: orders.bad_branch
scenario:
  - name: step1
    protocol: http
    endpoint: /
    on_success: non_existent_step
"#;
        let bad_plan = TestPlan::from_yaml_str(bad_yaml).unwrap();
        let err = Compiler::compile(&bad_plan).unwrap_err();
        assert!(err.to_string().contains("non_existent_step"));
    }

    #[test]
    fn test_compiler_ramp_up_strategies_and_validation() {
        let string_ramp = TestPlan::from_yaml_str(
            r#"
test: ramp.string
config:
  virtual_users: 4
  ramp_up: 30s
  duration: 1m
scenario:
  - name: s1
    protocol: https
    endpoint: /
"#,
        )
        .unwrap();
        let compiled = Compiler::compile(&string_ramp).unwrap();
        assert_eq!(
            compiled.config.ramp_up,
            Some(CompiledRampUp {
                strategy: RampUpStrategy::Linear,
                duration_ms: 30_000,
                steps: None,
            })
        );
        assert_eq!(compiled.config.run_duration_ms, Some(60_000));
        // 30_000 + 60_000 + max(20_000, 30_000) = 120_000
        assert_eq!(compiled.config.timeout_ms, 120_000);

        let step_ramp = TestPlan::from_yaml_str(
            r#"
test: ramp.step
config:
  virtual_users: 10
  ramp_up:
    strategy: step
    duration: 20s
  duration: 40s
  timeout: 90s
scenario:
  - name: s1
    protocol: https
    endpoint: /
"#,
        )
        .unwrap();
        let compiled_step = Compiler::compile(&step_ramp).unwrap();
        assert_eq!(
            compiled_step.config.ramp_up,
            Some(CompiledRampUp {
                strategy: RampUpStrategy::Step,
                duration_ms: 20_000,
                steps: Some(5),
            })
        );
        assert_eq!(compiled_step.config.timeout_ms, 90_000);

        let normal_ramp = TestPlan::from_yaml_str(
            r#"
test: ramp.normal
config:
  virtual_users: 8
  ramp_up:
    strategy: normal_distribution
    duration: 10s
scenario:
  - name: s1
    protocol: https
    endpoint: /
"#,
        )
        .unwrap();
        let compiled_normal = Compiler::compile(&normal_ramp).unwrap();
        assert_eq!(
            compiled_normal.config.ramp_up,
            Some(CompiledRampUp {
                strategy: RampUpStrategy::NormalDistribution,
                duration_ms: 10_000,
                steps: None,
            })
        );

        let zero_vus = TestPlan::from_yaml_str(
            r#"
test: invalid.vus
config:
  virtual_users: 0
scenario:
  - name: s1
    protocol: https
    endpoint: /
"#,
        )
        .unwrap();
        assert!(
            Compiler::compile(&zero_vus)
                .unwrap_err()
                .to_string()
                .contains("virtual_users")
        );

        let zero_dur = TestPlan::from_yaml_str(
            r#"
test: invalid.dur
config:
  duration: 0ms
scenario:
  - name: s1
    protocol: https
    endpoint: /
"#,
        )
        .unwrap();
        assert!(
            Compiler::compile(&zero_dur)
                .unwrap_err()
                .to_string()
                .contains("duration")
        );

        let short_timeout = TestPlan::from_yaml_str(
            r#"
test: invalid.timeout
config:
  ramp_up: 20s
  duration: 30s
  timeout: 45s
scenario:
  - name: s1
    protocol: https
    endpoint: /
"#,
        )
        .unwrap();
        assert!(
            Compiler::compile(&short_timeout)
                .unwrap_err()
                .to_string()
                .contains("config.timeout")
        );

        let bad_strategy = TestPlan::from_yaml_str(
            r#"
test: invalid.strategy
config:
  ramp_up:
    strategy: exponential
    duration: 10s
scenario:
  - name: s1
    protocol: https
    endpoint: /
"#,
        )
        .unwrap();
        assert!(
            Compiler::compile(&bad_strategy)
                .unwrap_err()
                .to_string()
                .contains("ramp_up.strategy")
        );

        let zero_steps = TestPlan::from_yaml_str(
            r#"
test: invalid.steps
config:
  ramp_up:
    strategy: step
    duration: 10s
    steps: 0
scenario:
  - name: s1
    protocol: https
    endpoint: /
"#,
        )
        .unwrap();
        assert!(
            Compiler::compile(&zero_steps)
                .unwrap_err()
                .to_string()
                .contains("ramp_up.steps")
        );
    }

    #[test]
    fn test_compiler_trace_mode_defaults_override_and_validation() {
        let low_vu = TestPlan::from_yaml_str(
            r#"
test: trace.low_vu
config:
  virtual_users: 5
scenario:
  - name: s1
    protocol: https
    endpoint: /
"#,
        )
        .unwrap();
        assert_eq!(
            Compiler::compile(&low_vu).unwrap().config.trace_mode,
            "full"
        );

        let high_vu = TestPlan::from_yaml_str(
            r#"
test: trace.high_vu
config:
  virtual_users: 6
scenario:
  - name: s1
    protocol: https
    endpoint: /
"#,
        )
        .unwrap();
        assert_eq!(
            Compiler::compile(&high_vu).unwrap().config.trace_mode,
            "failures_only"
        );

        let explicit_full = TestPlan::from_yaml_str(
            r#"
test: trace.explicit
config:
  virtual_users: 20
  trace_mode: full
scenario:
  - name: s1
    protocol: https
    endpoint: /
"#,
        )
        .unwrap();
        assert_eq!(
            Compiler::compile(&explicit_full).unwrap().config.trace_mode,
            "full"
        );

        let invalid = TestPlan::from_yaml_str(
            r#"
test: trace.invalid
config:
  trace_mode: verbose
scenario:
  - name: s1
    protocol: https
    endpoint: /
"#,
        )
        .unwrap();
        let err = Compiler::compile(&invalid).unwrap_err();
        assert!(err.to_string().contains("Invalid trace_mode"));
    }

    #[test]
    fn test_compiler_validates_data_sources_loudly() {
        let valid_yaml = r#"
test: ds.valid
data_sources:
  - name: customers
    source: csv
    path: ./customers.csv
    sampling: shuffle
  - name: fake_orders
    generator: faker
    fields:
      orderId: uuid
      customerEmail: "from_source(customers.email)"
scenario:
  - name: s1
    protocol: https
    endpoint: /ok
"#;
        let compiled = Compiler::compile(&TestPlan::from_yaml_str(valid_yaml).unwrap()).unwrap();
        assert_eq!(compiled.data_sources.len(), 2);

        let bad_cases = [
            (
                "duplicate",
                r#"
test: ds.dup
data_sources:
  - name: a
    source: csv
    path: ./a.csv
  - name: a
    source: json
    path: ./a.json
scenario:
  - name: s1
    protocol: https
    endpoint: /
"#,
            ),
            (
                "missing_path",
                r#"
test: ds.no_path
data_sources:
  - name: a
    source: csv
scenario:
  - name: s1
    protocol: https
    endpoint: /
"#,
            ),
            (
                "bad_sampling",
                r#"
test: ds.bad_sampling
data_sources:
  - name: a
    source: json
    path: ./a.json
    sampling: weighted
scenario:
  - name: s1
    protocol: https
    endpoint: /
"#,
            ),
            (
                "unknown_from_source",
                r#"
test: ds.bad_ref
data_sources:
  - name: fake
    generator: faker
    fields:
      email: "from_source(missing_ds.email)"
scenario:
  - name: s1
    protocol: https
    endpoint: /
"#,
            ),
        ];

        for (label, yaml) in bad_cases {
            let plan = TestPlan::from_yaml_str(yaml).unwrap();
            assert!(
                Compiler::compile(&plan).is_err(),
                "expected compile error for case '{label}'"
            );
        }
    }

    #[test]
    fn test_compiler_validates_business_rules_and_track_metric() {
        let valid = TestPlan::from_yaml_str(
            r#"
test: metrics.valid
scenario:
  - name: pay
    protocol: https
    endpoint: /api/pay
    track_metric:
      name: approval_rate
      value: "response.status == 200"
validation:
  business_rules:
    - name: approval_sla
      operator: ">="
      threshold: 0.95
      actual: "${$metrics.approval_rate}"
    - name: inline_bool
      actual: "metrics.error_rate <= 0.05"
"#,
        )
        .unwrap();
        let compiled = Compiler::compile(&valid).unwrap();
        assert!(compiled.validation.is_some());

        let invalid_cases = [
            (
                "bad_op",
                r#"
test: metrics.bad_op
scenario:
  - name: s1
    protocol: https
    endpoint: /
validation:
  business_rules:
    - name: sla
      operator: "~="
      threshold: 0.9
      actual: "metrics.success_rate"
"#,
            ),
            (
                "op_without_threshold",
                r#"
test: metrics.op_no_thresh
scenario:
  - name: s1
    protocol: https
    endpoint: /
validation:
  business_rules:
    - name: sla
      operator: ">="
      actual: "metrics.success_rate >= 0.9"
"#,
            ),
            (
                "empty_track_metric_name",
                r#"
test: metrics.empty_tm
scenario:
  - name: s1
    protocol: https
    endpoint: /
    track_metric:
      name: "  "
      value: "1"
"#,
            ),
        ];
        for (label, yaml) in invalid_cases {
            let plan = TestPlan::from_yaml_str(yaml).unwrap();
            assert!(
                Compiler::compile(&plan).is_err(),
                "expected compile error for case '{label}'"
            );
        }
    }

    #[test]
    fn test_compiler_validates_compound_rules_and_static_regexes() {
        let valid = TestPlan::from_yaml_str(
            r#"
test: validate.compound_ok
scenario:
  - name: s1
    protocol: https
    endpoint: /orders
    validate:
      - (response.status == 200 || response.status == 201) && json.id =~ /^ord-\d+$/i
      - json.tx == null && !(json.msg !contains "ok")
      - json.dynamic =~ "^${prefix}-[0-9]+$"
  - name: par
    parallel:
      - - name: p1
          protocol: https
          endpoint: /a
          validate:
            - response.status == 200 && json.flag !in ["BAD", "ERR"]
  - name: lp
    loop:
      count: 1
    do:
      - name: l1
        protocol: https
        endpoint: /b
        validate:
          - json.code !exists || json.code == "OK"
"#,
        )
        .unwrap();
        assert!(Compiler::compile(&valid).is_ok());

        let bad_cases = [
            (
                "bad_static_regex",
                r#"
test: bad.regex
scenario:
  - name: s1
    protocol: https
    endpoint: /
    validate:
      - json.id =~ "[unclosed"
"#,
            ),
            (
                "unbalanced_parens_in_parallel",
                r#"
test: bad.parens
scenario:
  - name: par
    parallel:
      - - name: p1
          protocol: https
          endpoint: /
          validate:
            - (response.status == 200 && json.ok == true
"#,
            ),
            (
                "bad_op_in_loop",
                r#"
test: bad.op
scenario:
  - name: lp
    loop:
      count: 1
    do:
      - name: l1
        protocol: https
        endpoint: /
        validate:
          - json.status equals "ok"
"#,
            ),
        ];

        for (label, yaml) in bad_cases {
            let plan = TestPlan::from_yaml_str(yaml).unwrap();
            assert!(
                Compiler::compile(&plan).is_err(),
                "expected compile error for '{label}'"
            );
        }
    }

    #[test]
    fn test_compiler_validates_delay_and_poll_guards() {
        let valid = TestPlan::from_yaml_str(
            r#"
test: poll.valid
scenario:
  - name: d1
    delay: 100ms
  - name: p1
    poll:
      interval: 100ms
      within: 5s
      max_attempts: 10
      backoff: linear
      max_interval: 1s
      jitter: 0.2
      until:
        - response.status == 200 && json.done == true
    protocol: https
    endpoint: /status
"#,
        )
        .unwrap();
        assert!(Compiler::compile(&valid).is_ok());

        let invalid_cases = [
            (
                "poll_interval_below_100ms_floor",
                r#"
test: bad.floor
scenario:
  - name: p1
    poll:
      interval: 99ms
      within: 5s
      max_attempts: 5
      until: [response.status == 200]
    protocol: https
    endpoint: /status
"#,
            ),
            (
                "poll_zero_within",
                r#"
test: bad.within
scenario:
  - name: p1
    poll:
      interval: 100ms
      within: 0s
      max_attempts: 5
      until: [response.status == 200]
    protocol: https
    endpoint: /status
"#,
            ),
            (
                "poll_zero_max_attempts",
                r#"
test: bad.attempts
scenario:
  - name: p1
    poll:
      interval: 100ms
      within: 5s
      max_attempts: 0
      until: [response.status == 200]
    protocol: https
    endpoint: /status
"#,
            ),
            (
                "poll_empty_until",
                r#"
test: bad.until
scenario:
  - name: p1
    poll:
      interval: 100ms
      within: 5s
      max_attempts: 3
      until: []
    protocol: https
    endpoint: /status
"#,
            ),
            (
                "poll_invalid_until_regex",
                r#"
test: bad.until_regex
scenario:
  - name: p1
    poll:
      interval: 100ms
      within: 5s
      max_attempts: 3
      until: ['json.id =~ "[unclosed"']
    protocol: https
    endpoint: /status
"#,
            ),
            (
                "poll_with_retry_conflict",
                r#"
test: bad.conflict
scenario:
  - name: p1
    retry:
      max_attempts: 2
    poll:
      interval: 100ms
      within: 5s
      max_attempts: 3
      until: [response.status == 200]
    protocol: https
    endpoint: /status
"#,
            ),
            (
                "delay_negative",
                r#"
test: bad.delay
scenario:
  - name: d1
    delay: -1ms
"#,
            ),
            (
                "delay_min_gt_max",
                r#"
test: bad.delay_range
scenario:
  - name: d1
    delay:
      min: 200ms
      max: 100ms
"#,
            ),
        ];

        for (label, yaml) in invalid_cases {
            let plan = TestPlan::from_yaml_str(yaml).unwrap();
            assert!(
                Compiler::compile(&plan).is_err(),
                "expected compile error for '{label}'"
            );
        }
    }
}
