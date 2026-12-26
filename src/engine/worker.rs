use super::kafka_observe;
use crate::dsl::dsl_parser::{
    DelayConfig, DoBlock, MockLatency, MockResponse, PollConfig, Step, TrackMetric,
};
use crate::engine::arrow_flight::ArrowFlightExecutor;
use crate::engine::circuit_breaker::{FailureClass, SystemFailureCircuitBreaker, classify_failure};
use crate::engine::config::parse_duration;
use crate::engine::context::{
    VuContext, compute_context_diff, is_sensitive_key, redact_json_value,
    redact_json_value_and_text, redact_map, scrub_secret_substrings, traverse_json_path,
};
use crate::engine::cosmos::CosmosExecutor;
use crate::engine::data_source::{DataSourceRegistry, SeedOutcome};
use crate::engine::error::{ConnectorError, ConnectorResult, classify_anyhow_error};
use crate::engine::ldap::LdapExecutor;
use crate::engine::pool::{PlanProfileDefaults, PoolManager};
use crate::engine::protocol::{
    CassandraExecutor, GrpcExecutor, HttpExecutor, KafkaExecutor, PostgresExecutor,
    ProtocolExecutor, ProtocolResponse, ScriptExecutor, build_url_with_params,
};
use crate::engine::solr::SolrExecutor;
use crate::engine::state::{
    CompiledIterations, ExecutionPlan, ExecutionTask, PollObservedState, PollTerminationLimit,
    PollTimeoutDiagnostic, StepRequestTrace, StepResponseTrace, StepResult, StepStatus,
    TrackedMetricSample, ValidationResult,
};
use crate::engine::storage::sql_store::SqlStore;
use crate::engine::validate_expr::{
    ResolvedLhs, is_boolean_metric_expr, parse_validate_rule, primary_target_path,
    rule_mentions_response_status,
};
use crate::metrics::StepTelemetryCollector;
use crate::profiles::{
    ResolvedVariables, redact_bearer_and_basic, redact_text_secrets, redact_url_credentials,
};
use anyhow::{Result, anyhow};
use chrono::Utc;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio::time::{Duration, sleep};
use tokio_util::sync::CancellationToken;

struct ActiveVuGuard {
    counter: Option<Arc<AtomicUsize>>,
}

impl ActiveVuGuard {
    fn acquire(counter: Option<&Arc<AtomicUsize>>) -> Self {
        let counter = counter.cloned();
        if let Some(c) = &counter {
            c.fetch_add(1, Ordering::AcqRel);
        }
        Self { counter }
    }
}

impl Drop for ActiveVuGuard {
    fn drop(&mut self) {
        if let Some(c) = &self.counter {
            c.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

/// Default bounded trace ring-buffer size (`50 MiB`) held on each remote worker before dropping oldest entries.
pub const DEFAULT_WORKER_TRACE_BUFFER_BYTES: usize = 50 * 1024 * 1024;

#[derive(Default)]
struct TraceBufferInner {
    items: VecDeque<(String, StepResult, usize)>,
    current_bytes: usize,
    dropped_count: u64,
}

/// Bounded FIFO in-memory trace buffer used by stateless workers before flushing over gRPC.
pub struct BoundedTraceBuffer {
    inner: Mutex<TraceBufferInner>,
    max_bytes: usize,
}

impl BoundedTraceBuffer {
    #[must_use]
    pub fn new(max_bytes: usize) -> Self {
        Self {
            inner: Mutex::new(TraceBufferInner::default()),
            max_bytes: max_bytes.max(1024),
        }
    }

    pub fn push(&self, trace_key: String, result: StepResult) {
        let est_bytes = trace_key
            .len()
            .saturating_add(result.task_id.len())
            .saturating_add(result.step_name.len())
            .saturating_add(256);
        if est_bytes > self.max_bytes {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            guard.dropped_count = guard.dropped_count.saturating_add(1);
            return;
        }
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        while guard.current_bytes.saturating_add(est_bytes) > self.max_bytes {
            if let Some((_, _, old_bytes)) = guard.items.pop_front() {
                guard.current_bytes = guard.current_bytes.saturating_sub(old_bytes);
                guard.dropped_count = guard.dropped_count.saturating_add(1);
            } else {
                break;
            }
        }
        guard.current_bytes = guard.current_bytes.saturating_add(est_bytes);
        guard.items.push_back((trace_key, result, est_bytes));
    }

    pub fn drain_batch(&self, max_items: usize) -> Vec<(String, StepResult)> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let count = max_items.min(guard.items.len());
        let mut out = Vec::with_capacity(count);
        for _ in 0..count {
            if let Some((k, r, bytes)) = guard.items.pop_front() {
                guard.current_bytes = guard.current_bytes.saturating_sub(bytes);
                out.push((k, r));
            }
        }
        out
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .items
            .len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[must_use]
    pub fn dropped_count(&self) -> u64 {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .dropped_count
    }
}

struct AsyncResult {
    status: StepStatus,
    values: HashMap<String, serde_json::Value>,
    anchors: HashMap<String, kafka_observe::ObserveAnchor>,
}
pub struct VuWorker {
    pub vu_id: u32,
    pub iteration: u64,
    pub run_deadline: Option<tokio::time::Instant>,
    pub plan: Arc<ExecutionPlan>,
    pub store: Option<Arc<SqlStore>>,
    pub trace_sink: Option<Arc<BoundedTraceBuffer>>,
    pub data_sources: Option<Arc<DataSourceRegistry>>,
    pub pool_manager: Option<Arc<PoolManager>>,
    pub resolved_variables: Option<Arc<ResolvedVariables>>,
    pub prometheus: Option<Arc<crate::admin::metrics::PrometheusMetrics>>,
    pub collector: Option<Arc<StepTelemetryCollector>>,
    pub cancellation: CancellationToken,
    pub circuit_breaker: Option<Arc<SystemFailureCircuitBreaker>>,
    pub active_vu_limit: Option<watch::Receiver<usize>>,
    pub graceful_stop: Option<CancellationToken>,
    pub active_vu_counter: Option<Arc<AtomicUsize>>,
    pub shard_vu_offset: u32,
    last_failure_class: Option<FailureClass>,
    stopped_by_exhaustion: bool,
    skip_pacing_task: Option<String>,
    pacing_elapsed: Duration,
    async_tasks: HashMap<String, tokio::task::JoinHandle<Result<AsyncResult>>>,
    pub mock_call_counts: HashMap<String, usize>,
}

impl VuWorker {
    pub fn new(vu_id: u32, plan: Arc<ExecutionPlan>, store: Arc<SqlStore>) -> Self {
        Self::with_deadline(vu_id, plan, store, None)
    }

    pub fn with_deadline(
        vu_id: u32,
        plan: Arc<ExecutionPlan>,
        store: Arc<SqlStore>,
        run_deadline: Option<tokio::time::Instant>,
    ) -> Self {
        Self {
            vu_id,
            iteration: 0,
            run_deadline,
            plan,
            store: Some(store),
            trace_sink: None,
            data_sources: None,
            pool_manager: None,
            resolved_variables: None,
            prometheus: None,
            collector: None,
            cancellation: CancellationToken::new(),
            circuit_breaker: None,
            active_vu_limit: None,
            graceful_stop: None,
            active_vu_counter: None,
            shard_vu_offset: 0,
            last_failure_class: None,
            stopped_by_exhaustion: false,
            skip_pacing_task: None,
            pacing_elapsed: Duration::ZERO,
            async_tasks: HashMap::new(),
            mock_call_counts: HashMap::new(),
        }
    }

    /// Creates a DB-free VU worker reporting bounded traces into [`BoundedTraceBuffer`].
    #[must_use]
    pub fn new_stateless(
        vu_id: u32,
        plan: Arc<ExecutionPlan>,
        run_deadline: Option<tokio::time::Instant>,
        collector: Arc<StepTelemetryCollector>,
        trace_sink: Arc<BoundedTraceBuffer>,
    ) -> Self {
        Self {
            vu_id,
            iteration: 0,
            run_deadline,
            plan,
            store: None,
            trace_sink: Some(trace_sink),
            data_sources: None,
            pool_manager: None,
            resolved_variables: None,
            prometheus: None,
            collector: Some(collector),
            cancellation: CancellationToken::new(),
            circuit_breaker: None,
            active_vu_limit: None,
            graceful_stop: None,
            active_vu_counter: None,
            shard_vu_offset: 0,
            last_failure_class: None,
            stopped_by_exhaustion: false,
            skip_pacing_task: None,
            pacing_elapsed: Duration::ZERO,
            async_tasks: HashMap::new(),
            mock_call_counts: HashMap::new(),
        }
    }

    /// Returns `true` if this VU exited cleanly because a finite data source exhausted with `on_exhausted: stop_vu`.
    #[must_use]
    pub fn stopped_by_exhaustion(&self) -> bool {
        self.stopped_by_exhaustion
    }

    /// Attaches loaded runtime data sources so every iteration draws a fresh input row.
    #[must_use]
    pub fn with_data_sources(mut self, data_sources: Option<Arc<DataSourceRegistry>>) -> Self {
        self.data_sources = data_sources;
        self
    }

    /// Attaches the run-scoped worker-shared [`PoolManager`].
    #[must_use]
    pub fn with_pool_manager(mut self, pool_manager: Option<Arc<PoolManager>>) -> Self {
        self.pool_manager = pool_manager;
        self
    }

    /// Attaches resolved environment-scoped global variables for per-iteration VU seeding.
    #[must_use]
    pub fn with_resolved_variables(
        mut self,
        resolved_variables: Option<Arc<ResolvedVariables>>,
    ) -> Self {
        self.resolved_variables = resolved_variables;
        self
    }

    /// Attaches the live [`PrometheusMetrics`] registry for per-step latency & counter updates.
    #[must_use]
    pub fn with_prometheus(
        mut self,
        prometheus: Option<Arc<crate::admin::metrics::PrometheusMetrics>>,
    ) -> Self {
        self.prometheus = prometheus;
        self
    }

    /// Attaches the streaming [`StepTelemetryCollector`] for bounded trace capture and HDR histograms.
    #[must_use]
    pub fn with_collector(mut self, collector: Option<Arc<StepTelemetryCollector>>) -> Self {
        self.collector = collector;
        self
    }

    /// Attaches a [`CancellationToken`] for zero-I/O cancellation checks during execution.
    #[must_use]
    pub fn with_cancellation(mut self, cancellation: CancellationToken) -> Self {
        self.cancellation = cancellation;
        self
    }

    /// Attaches a shared [`SystemFailureCircuitBreaker`] across all VUs of this run.
    #[must_use]
    pub fn with_circuit_breaker(
        mut self,
        circuit_breaker: Option<Arc<SystemFailureCircuitBreaker>>,
    ) -> Self {
        self.circuit_breaker = circuit_breaker;
        self
    }

    /// Attaches a watch receiver limiting active VUs at iteration boundaries.
    #[must_use]
    pub fn with_active_vu_limit(mut self, active_vu_limit: Option<watch::Receiver<usize>>) -> Self {
        self.active_vu_limit = active_vu_limit;
        self
    }

    /// Attaches a graceful stop token checked only at iteration boundaries.
    #[must_use]
    pub fn with_graceful_stop(mut self, graceful_stop: Option<CancellationToken>) -> Self {
        self.graceful_stop = graceful_stop;
        self
    }

    /// Attaches a shared counter tracking VUs currently executing an iteration.
    #[must_use]
    pub fn with_active_vu_counter(mut self, active_vu_counter: Option<Arc<AtomicUsize>>) -> Self {
        self.active_vu_counter = active_vu_counter;
        self
    }

    /// Sets the starting VU ID of this shard so `active_vu_limit` checks shard-local slots.
    #[must_use]
    pub fn with_shard_vu_offset(mut self, shard_vu_offset: u32) -> Self {
        self.shard_vu_offset = shard_vu_offset;
        self
    }

    fn clone_for_subtask(&self) -> Self {
        Self {
            vu_id: self.vu_id,
            iteration: self.iteration,
            run_deadline: self.run_deadline,
            plan: self.plan.clone(),
            store: self.store.clone(),
            trace_sink: self.trace_sink.clone(),
            data_sources: self.data_sources.clone(),
            pool_manager: self.pool_manager.clone(),
            resolved_variables: self.resolved_variables.clone(),
            prometheus: self.prometheus.clone(),
            collector: self.collector.clone(),
            cancellation: self.cancellation.clone(),
            circuit_breaker: self.circuit_breaker.clone(),
            active_vu_limit: None,
            graceful_stop: None,
            active_vu_counter: None,
            shard_vu_offset: 0,
            last_failure_class: None,
            stopped_by_exhaustion: false,
            skip_pacing_task: None,
            pacing_elapsed: Duration::ZERO,
            async_tasks: HashMap::new(),
            mock_call_counts: HashMap::new(),
        }
    }

    fn is_cb_tripped(&self) -> bool {
        self.circuit_breaker
            .as_ref()
            .is_some_and(|cb| cb.is_tripped())
    }

    fn record_leaf_cb_outcome(&self, step_name: &str, status: &StepStatus) {
        let Some(cb) = &self.circuit_breaker else {
            return;
        };
        match status {
            StepStatus::Success => {
                cb.record_outcome_for_vu(None, step_name, "", Some(self.vu_id));
            }
            StepStatus::Failed(reason) => {
                let class = self.last_failure_class.unwrap_or(FailureClass::Business);
                cb.record_outcome_for_vu(Some(class), step_name, reason, Some(self.vu_id));
            }
            StepStatus::Skipped(_) => {}
        }
    }

    fn store_step_result(&self, protocol: &str, key: &str, result: StepResult) -> Result<()> {
        if let Some(collector) = &self.collector {
            if let Some(to_store) = collector.record_step(protocol, result) {
                if let Some(sink) = &self.trace_sink {
                    sink.push(format!("vu:{}:{}", self.vu_id, key), to_store);
                } else if let Some(store) = &self.store {
                    store.set_vu_context(
                        &self.plan.run_id,
                        self.vu_id,
                        key,
                        &serde_json::to_string(&to_store)?,
                    )?;
                }
            }
            return Ok(());
        }
        if let Some(sink) = &self.trace_sink {
            sink.push(format!("vu:{}:{}", self.vu_id, key), result);
        } else if let Some(store) = &self.store {
            store.set_vu_context(
                &self.plan.run_id,
                self.vu_id,
                key,
                &serde_json::to_string(&result)?,
            )?;
        }
        Ok(())
    }

    /// Records live step count and duration into Prometheus using static bounded labels.
    fn observe_step_metric(
        &self,
        task: &ExecutionTask,
        request_protocol: Option<&str>,
        status: &StepStatus,
        latency_ms: u64,
    ) {
        if let Some(prom) = &self.prometheus {
            let protocol = infer_step_protocol(task, request_protocol);
            let status_label = if matches!(status, StepStatus::Success) {
                "success"
            } else {
                "failed"
            };
            // Always use static `task.step_name` rather than `task.task_id` (`_iter_N`) to keep cardinality bounded.
            prom.record_step(
                protocol,
                status_label,
                &self.plan.namespace,
                &task.step_name,
                &self.plan.config.env,
                latency_ms as f64 / 1000.0,
            );
        }
    }

    fn result_storage_key(&self, task_id: &str, attempt: u32) -> String {
        format!(
            "run:{}:vu:{}:iter:{}:task:{}:attempt:{}",
            self.plan.run_id, self.vu_id, self.iteration, task_id, attempt
        )
    }

    fn record_synthetic_step_failure(
        &self,
        task: &ExecutionTask,
        ctx: &VuContext,
        reason: String,
    ) -> Result<StepStatus> {
        self.record_synthetic(
            task,
            ctx,
            StepStatus::Failed(ctx.scrub_secrets_in_str(&reason)),
        )
    }
    fn record_synthetic(
        &self,
        task: &ExecutionTask,
        ctx: &VuContext,
        mut status: StepStatus,
    ) -> Result<StepStatus> {
        let mut req_none = None;
        let mut resp_none = None;
        sanitize_trace_and_status(
            ctx,
            &mut status,
            &mut req_none,
            &mut resp_none,
            &mut [],
            None,
        );
        let vars = ctx.redacted_variables();
        let failure_class = matches!(status, StepStatus::Failed(_))
            .then(|| FailureClass::Business.as_str().to_string());
        let error_kind = matches!(status, StepStatus::Failed(_)).then(|| "business".to_string());
        let result = StepResult {
            run_id: self.plan.run_id.clone(),
            vu_id: self.vu_id,
            iteration: self.iteration,
            task_id: task.task_id.clone(),
            step_name: task.step_name.clone(),
            retry_attempt: 1,
            status: status.clone(),
            failure_class,
            error_kind,
            poll_diagnostics: None,
            latency_ms: 0,
            executed_at: Utc::now(),
            request: None,
            response: None,
            context_diff: HashMap::new(),
            validations: Vec::new(),
            tracked_metric: None,
            context_before: vars.clone(),
            context_after: vars,
        };
        if !matches!(status, StepStatus::Skipped(_)) {
            self.observe_step_metric(task, None, &status, 0);
        }
        let key = self.result_storage_key(&task.task_id, 1);
        let protocol = infer_step_protocol(task, None);
        self.store_step_result(protocol, &key, result)?;
        Ok(status)
    }

    fn is_cancelled(&self) -> bool {
        if self.cancellation.is_cancelled() {
            return true;
        }
        if self.collector.is_some() || self.trace_sink.is_some() {
            return false;
        }
        self.store
            .as_ref()
            .and_then(|s| s.get_run_state(&self.plan.run_id).ok().flatten())
            .is_some_and(|s| s.contains("Cancelled"))
    }

    fn deadline_expired(&self) -> bool {
        self.run_deadline
            .is_some_and(|d| tokio::time::Instant::now() >= d)
    }

    /// Sleeps non-blockingly in short slices, returning `true` if cancelled, tripped, or deadline expired.
    async fn sleep_cancellable(&self, duration: Duration) -> bool {
        let mut remaining = duration;
        while !remaining.is_zero() {
            if self.is_cancelled() || self.is_cb_tripped() || self.deadline_expired() {
                return true;
            }
            let slice = remaining.min(Duration::from_millis(100));
            sleep(slice).await;
            remaining = remaining.saturating_sub(slice);
        }
        self.is_cancelled() || self.is_cb_tripped() || self.deadline_expired()
    }

    async fn pace(&mut self, duration: Duration) {
        let start = tokio::time::Instant::now();
        self.sleep_cancellable(duration).await;
        self.pacing_elapsed += start.elapsed();
    }

    fn abort_async_tasks(&mut self) {
        for (_, handle) in self.async_tasks.drain() {
            handle.abort();
        }
    }

    /// Awaits pending async tasks, returning `true` if `run_deadline` expired before completion.
    async fn drain_async_tasks(&mut self) -> bool {
        let handles: Vec<_> = self.async_tasks.drain().map(|(_, h)| h).collect();
        let mut iter = handles.into_iter();
        while let Some(mut handle) = iter.next() {
            if let Some(deadline) = self.run_deadline {
                tokio::select! {
                    biased;
                    _ = tokio::time::sleep_until(deadline) => {
                        handle.abort();
                        for remaining in iter {
                            remaining.abort();
                        }
                        return true;
                    }
                    _ = &mut handle => {}
                }
            } else {
                let _ = handle.await;
            }
        }
        false
    }

    #[tracing::instrument(
        name = "atlasuri.vu",
        skip(self),
        fields(run_id = %self.plan.run_id, vu_id = self.vu_id)
    )]
    #[hotpath::measure(future = true)]
    pub async fn run(&mut self) -> Result<Option<String>> {
        let mut context = VuContext::new(self.plan.run_id.clone(), self.vu_id);
        context.env = self.plan.config.env.clone();
        context.grpc_defaults = self.plan.config.grpc.clone();
        context.ldap_defaults = self.plan.config.ldap.clone();
        context.flight_defaults = self.plan.config.arrow_flight.clone();
        context.cosmos_defaults = self.plan.config.cosmos.clone();
        context.solr_defaults = self.plan.config.solr.clone();
        context.postgres_defaults = self.plan.config.postgres.clone();
        context.cassandra_defaults = self.plan.config.cassandra.clone();
        context.profile_defaults = PlanProfileDefaults {
            env: self.plan.config.env.clone(),
            connection: self.plan.config.connection.clone(),
            auth_profile: self.plan.config.auth_profile.clone(),
            tls_profile: self.plan.config.tls_profile.clone(),
            isolated_client: self.plan.config.isolated_client,
        };
        context.pool_manager = self.pool_manager.clone();
        context.data_sources = self.data_sources.clone();
        if let Some(globals) = &self.resolved_variables {
            context.secret_variable_names = globals.secret_names.iter().cloned().collect();
            context.secret_values = globals.secret_values.clone();
        }

        let num_tasks = self.plan.tasks.len();
        let mut unrecovered_failures: u64 = 0;
        let mut last_failure: Option<String> = None;
        let mut completed_iterations: u64 = 0;
        let max_iterations = match &self.plan.config.iterations {
            Some(CompiledIterations::Fixed(n)) => Some(*n),
            Some(CompiledIterations::UntilEof) => None,
            None => (self.run_deadline.is_none() && self.plan.config.adaptive.is_none()).then_some(1),
        };
        let continue_on_vu_failure = self.run_deadline.is_some()
            || self.plan.config.adaptive.is_some()
            || matches!(
                self.plan.config.iterations,
                Some(CompiledIterations::UntilEof)
            )
            || matches!(
                self.plan.config.iterations,
                Some(CompiledIterations::Fixed(n)) if n > 1
            );

        loop {
            if let Some(limit) = max_iterations
                && self.iteration >= limit
            {
                break;
            }
            if self.graceful_stop.as_ref().is_some_and(CancellationToken::is_cancelled) {
                break;
            }
            if self.is_cancelled() || self.is_cb_tripped() || self.deadline_expired() {
                break;
            }
            if let Some(ref mut limit_rx) = self.active_vu_limit {
                let mut should_exit = false;
                let local_slot = (self.vu_id.saturating_sub(self.shard_vu_offset) as usize)
                    .saturating_add(1);
                while *limit_rx.borrow_and_update() < local_slot {
                    let graceful_token = self.graceful_stop.clone();
                    let cb_token = self
                        .circuit_breaker
                        .as_ref()
                        .map(|cb| cb.trip_token().clone());
                    let deadline = self.run_deadline;
                    tokio::select! {
                        changed = limit_rx.changed() => {
                            if changed.is_err() {
                                should_exit = true;
                                break;
                            }
                        }
                        _ = self.cancellation.cancelled() => {
                            should_exit = true;
                            break;
                        }
                        _ = async {
                            match graceful_token {
                                Some(tok) => tok.cancelled().await,
                                None => std::future::pending::<()>().await,
                            }
                        } => {
                            should_exit = true;
                            break;
                        }
                        _ = async {
                            match cb_token {
                                Some(tok) => tok.cancelled().await,
                                None => std::future::pending::<()>().await,
                            }
                        } => {
                            should_exit = true;
                            break;
                        }
                        _ = async {
                            match deadline {
                                Some(dl) => tokio::time::sleep_until(dl).await,
                                None => std::future::pending::<()>().await,
                            }
                        } => {
                            should_exit = true;
                            break;
                        }
                    }
                }
                if should_exit {
                    break;
                }
            }
            let _active_guard = ActiveVuGuard::acquire(self.active_vu_counter.as_ref());
            if self.iteration > 0 {
                context.reset_for_next_iteration();
                self.mock_call_counts.clear();
            }
            context.iteration = self.iteration;

            // Precedence (low -> high): Profile globals -> config.variables -> Replay/initial overrides -> data_sources
            if let Some(globals) = &self.resolved_variables {
                for (name, var) in &globals.vars {
                    let json_val = var.value.to_json_value();
                    context.set_typed(name.clone(), json_val.clone());
                    context.set_typed(format!("global.{name}"), json_val);
                }
            }
            for (key, value) in &self.plan.plan_variables {
                context.set_typed(key.clone(), value.clone());
            }
            for (key, value) in &self.plan.initial_variables {
                context.set(key.clone(), value.clone());
            }
            if let Some(ds) = &self.data_sources {
                match ds.seed_context_async(&mut context).await? {
                    SeedOutcome::Seeded => {}
                    SeedOutcome::ExhaustedStopVu { .. } => {
                        self.stopped_by_exhaustion = true;
                        self.abort_async_tasks();
                        break;
                    }
                    SeedOutcome::ExhaustedFail { source_name } => {
                        self.abort_async_tasks();
                        return Ok(Some(format!(
                            "Data source '{}' exhausted (max_uses reached)",
                            source_name
                        )));
                    }
                }
            }

            let mut current_idx = 0;
            let mut cancelled = false;
            let mut deadline_hit = false;
            let mut cb_tripped = false;

            while current_idx < num_tasks {
                if self.is_cancelled() {
                    cancelled = true;
                    break;
                }
                if self.is_cb_tripped() {
                    cb_tripped = true;
                    break;
                }
                if self.deadline_expired() {
                    deadline_hit = true;
                    break;
                }

                let task = self.plan.tasks[current_idx].clone();
                let pacing_before = self.pacing_elapsed;

                // Handle wait_for barrier
                if let Some(wait_list) = &task.step_definition.wait_for {
                    for wait_step in wait_list {
                        if let Some(mut handle) = self.async_tasks.remove(wait_step) {
                            let result = if let Some(deadline) = self.run_deadline {
                                tokio::select! {
                                    biased;
                                    _ = tokio::time::sleep_until(deadline) => {
                                        handle.abort();
                                        deadline_hit = true;
                                        break;
                                    }
                                    result = &mut handle => result??,
                                }
                            } else {
                                handle.await??
                            };
                            if let StepStatus::Failed(reason) = result.status {
                                self.abort_async_tasks();
                                return Ok(Some(reason));
                            }
                            for (key, value) in result.values {
                                context.set_typed(key, value);
                            }
                            context.observe_anchors.extend(result.anchors);
                        }
                    }
                    if deadline_hit {
                        break;
                    }
                }

                // Handle async execution (fire-and-forget)
                if task.step_definition.r#async.unwrap_or(false) {
                    let mut ctx_clone = context.clone();
                    let mut worker_clone = self.clone_for_subtask();
                    worker_clone.skip_pacing_task = Some(task.task_id.clone());
                    let pace = self.think_time_for(&task);

                    let handle = tokio::spawn(async move {
                        let status = worker_clone.execute_task(&task, &mut ctx_clone).await?;
                        let mut values = HashMap::new();
                        if matches!(status, StepStatus::Success)
                            && let Some(extract) = &task.step_definition.extract
                        {
                            for key in extract.keys() {
                                if let Some(value) = ctx_clone.typed_values.remove(key) {
                                    values.insert(key.clone(), value);
                                }
                            }
                        }
                        ctx_clone.observe_anchors.retain(|key, _| {
                            worker_clone
                                .plan
                                .arm_actions
                                .get(&task.step_name)
                                .is_some_and(|list| list.iter().any(|a| a.observers.contains(key)))
                        });
                        Ok(AsyncResult {
                            status,
                            values,
                            anchors: ctx_clone.observe_anchors,
                        })
                    });

                    self.async_tasks
                        .insert(self.plan.tasks[current_idx].step_name.clone(), handle);
                    if let Some(pace) = pace {
                        self.pace(pace).await;
                    }
                    if self.cancellation.is_cancelled() || (pace.is_some() && self.is_cancelled()) {
                        cancelled = true;
                        break;
                    }
                    if self.deadline_expired() {
                        deadline_hit = true;
                        break;
                    }
                    if self.is_cb_tripped() {
                        cb_tripped = true;
                        break;
                    }
                    current_idx += 1;
                    continue;
                }

                // Execute the step sequentially (stopping immediately if run_deadline expires or CB trips)
                let status = if let (Some(deadline), Some(cb)) = (
                    self.run_deadline,
                    self.circuit_breaker.as_ref().map(Arc::clone),
                ) {
                    let step_outcome = tokio::select! {
                        biased;
                        _ = cb.trip_token().cancelled() => {
                            cb_tripped = true;
                            None
                        }
                        _ = tokio::time::sleep_until(deadline) => {
                            deadline_hit = true;
                            None
                        }
                        res = self.execute_task(&task, &mut context) => Some(res?),
                    };
                    let Some(status) = step_outcome else {
                        break;
                    };
                    status
                } else if let Some(deadline) = self.run_deadline {
                    let step_outcome = tokio::select! {
                        biased;
                        _ = tokio::time::sleep_until(deadline) => {
                            deadline_hit = true;
                            None
                        }
                        res = self.execute_task(&task, &mut context) => Some(res?),
                    };
                    let Some(status) = step_outcome else {
                        break;
                    };
                    status
                } else if let Some(cb) = self.circuit_breaker.as_ref().map(Arc::clone) {
                    let step_outcome = tokio::select! {
                        biased;
                        _ = cb.trip_token().cancelled() => {
                            cb_tripped = true;
                            None
                        }
                        res = self.execute_task(&task, &mut context) => Some(res?),
                    };
                    let Some(status) = step_outcome else {
                        break;
                    };
                    status
                } else {
                    self.execute_task(&task, &mut context).await?
                };

                let has_pacing = self.pacing_elapsed > pacing_before
                    || self.plan.config.think_time.is_some()
                    || task.step_definition.think_time.is_some();
                if self.cancellation.is_cancelled() || (has_pacing && self.is_cancelled()) {
                    cancelled = true;
                    break;
                }
                if self.deadline_expired() {
                    deadline_hit = true;
                    break;
                }
                if self.is_cb_tripped() {
                    cb_tripped = true;
                    break;
                }

                let is_leaf_step = task.step_definition.parallel.is_none()
                    && task.step_definition.loop_config.is_none();

                if let StepStatus::Failed(reason) = status {
                    if let Some(on_failure) = &task.step_definition.on_failure
                        && let Some(idx) = self
                            .plan
                            .tasks
                            .iter()
                            .position(|t| t.step_name == *on_failure)
                    {
                        current_idx = idx;
                        continue;
                    }
                    if is_leaf_step {
                        let failed_status = StepStatus::Failed(reason.clone());
                        self.record_leaf_cb_outcome(&task.step_name, &failed_status);
                    }
                    if self.is_cb_tripped() {
                        cb_tripped = true;
                        break;
                    }
                    if continue_on_vu_failure {
                        unrecovered_failures += 1;
                        last_failure = Some(format!(
                            "VU {} iter {} step '{}' failed: {}",
                            self.vu_id, self.iteration, task.step_name, reason
                        ));
                        break;
                    }
                    let _ = self.drain_async_tasks().await;
                    return Ok(Some(format!(
                        "VU {} step '{}' failed: {}",
                        self.vu_id, task.step_name, reason
                    )));
                } else {
                    if is_leaf_step {
                        self.record_leaf_cb_outcome(&task.step_name, &status);
                    }
                    if let Some(on_success) = &task.step_definition.on_success
                        && let Some(idx) = self
                            .plan
                            .tasks
                            .iter()
                            .position(|t| t.step_name == *on_success)
                    {
                        current_idx = idx;
                        continue;
                    }
                }

                current_idx += 1;
            }

            if cancelled || deadline_hit || cb_tripped {
                self.abort_async_tasks();
                if let Some(collector) = &self.collector {
                    collector.flush_vu_iteration(self.vu_id);
                }
                break;
            }

            if self.drain_async_tasks().await {
                if let Some(collector) = &self.collector {
                    collector.flush_vu_iteration(self.vu_id);
                }
                break;
            }
            if let Some(collector) = &self.collector {
                collector.flush_vu_iteration(self.vu_id);
            }
            completed_iterations += 1;

            let hit_fixed_limit = max_iterations.is_some_and(|limit| completed_iterations >= limit);
            if hit_fixed_limit
                || self.deadline_expired()
                || self.is_cb_tripped()
                || self.graceful_stop.as_ref().is_some_and(CancellationToken::is_cancelled)
            {
                break;
            }
            self.iteration += 1;
            tokio::task::yield_now().await;
        }

        if unrecovered_failures > 0 {
            return Ok(Some(format!(
                "VU {} recorded {} unrecovered step failure(s) across {} iteration(s); last: {}",
                self.vu_id,
                unrecovered_failures,
                completed_iterations,
                last_failure.unwrap_or_default()
            )));
        }

        Ok(None)
    }

    fn execute_task_boxed<'a>(
        &'a mut self,
        task: &'a ExecutionTask,
        ctx: &'a mut VuContext,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<StepStatus>> + Send + 'a>> {
        Box::pin(self.execute_task(task, ctx))
    }

    #[hotpath::measure]
    async fn execute_task(
        &mut self,
        task: &ExecutionTask,
        ctx: &mut VuContext,
    ) -> Result<StepStatus> {
        let step_def = &task.step_definition;

        if self.plan.skip_observe && kafka_observe::is_observe(step_def) {
            return self.record_synthetic(
                task,
                ctx,
                StepStatus::Skipped(format!(
                    "observe step '{}' skipped: observe runs in functional tests only",
                    task.step_name
                )),
            );
        }
        let actions = self
            .plan
            .arm_actions
            .get(&task.step_name)
            .cloned()
            .unwrap_or_default();
        for action in &actions {
            let timeout = Duration::from_millis(self.plan.config.step_timeout_ms);
            let result = tokio::select! {
                _=self.cancellation.cancelled()=>return self.record_synthetic_step_failure(task,ctx,"Kafka arm cancelled".into()),
                result=tokio::time::timeout(timeout,kafka_observe::arm(ctx,action))=>result.unwrap_or_else(|_|Err(anyhow!("Kafka arm timed out"))),
            };
            match result {
                Ok(anchor) => {
                    for name in &action.observers {
                        ctx.observe_anchors.insert(name.clone(), anchor.clone());
                    }
                }
                Err(e) => {
                    return self.record_synthetic_step_failure(
                        task,
                        ctx,
                        format!(
                            "arm failed for observe step '{}': {e}",
                            action.observers.join(", ")
                        ),
                    );
                }
            }
        }
        self.last_failure_class = None;
        let started = tokio::time::Instant::now();
        let wall_ms = Utc::now().timestamp_millis();
        let status = self.execute_armed(task, ctx).await;
        let ended = tokio::time::Instant::now();
        for action in actions {
            for name in action.observers {
                if let Some(anchor) = ctx.observe_anchors.get_mut(&name) {
                    anchor.started = started;
                    anchor.wall_ms = wall_ms;
                    anchor.ended = ended;
                }
            }
        }
        if self.skip_pacing_task.as_deref() != Some(task.task_id.as_str())
            && let Some(pace) = self.think_time_for(task)
        {
            self.pace(pace).await;
        }
        status
    }

    fn think_time_for(&self, task: &ExecutionTask) -> Option<Duration> {
        let step = &task.step_definition;
        if self.plan.skip_observe && kafka_observe::is_observe(step) {
            return None;
        }
        let configured = step.think_time.as_deref().or_else(|| {
            (step.parallel.is_none() && step.loop_config.is_none())
                .then_some(self.plan.config.think_time.as_deref())
                .flatten()
        });
        configured.and_then(parse_duration)
    }

    #[hotpath::measure]
    async fn execute_armed(
        &mut self,
        task: &ExecutionTask,
        ctx: &mut VuContext,
    ) -> Result<StepStatus> {
        let step_def = &task.step_definition;
        // Handle Parallel Block Execution (§5.3)
        if let Some(branches) = &step_def.parallel {
            let branches = branches.clone();
            let fut: std::pin::Pin<
                Box<dyn std::future::Future<Output = Result<StepStatus>> + Send + '_>,
            > = Box::pin(self.execute_parallel(task, &branches, ctx));
            return fut.await;
        }

        // Handle Loop Execution (§5.4)
        if let Some(loop_config) = &step_def.loop_config {
            let empty_extras = HashMap::new();
            if self.plan.config.strict_variables
                && let Some(serde_yaml::Value::String(s)) = &loop_config.count
            {
                let missing = ctx.find_unresolved_in_str(s, &empty_extras);
                if !missing.is_empty() {
                    let reason = format!(
                        "Unresolved variable(s) in strict mode: loop.count ({})",
                        missing.join(", ")
                    );
                    return self.record_synthetic_step_failure(task, ctx, reason);
                }
            }

            let continue_on_failure = loop_config.continue_on_failure.unwrap_or(false);
            let mut total_iters: u64 = 0;
            let mut failed_iters: u64 = 0;
            let mut last_iter_err: Option<String> = None;

            if let (Some(over_var), Some(from_expr)) = (&loop_config.over, &loop_config.from) {
                if self.plan.config.strict_variables {
                    let missing = ctx.find_unresolved_in_str(from_expr, &empty_extras);
                    if !missing.is_empty() {
                        let reason = format!(
                            "Unresolved variable(s) in strict mode: loop.from ({})",
                            missing.join(", ")
                        );
                        return self.record_synthetic_step_failure(task, ctx, reason);
                    }
                }
                let resolved_from = ctx.interpolate(from_expr);
                match serde_json::from_str::<serde_json::Value>(&resolved_from) {
                    Ok(serde_json::Value::Array(items)) => {
                        let max_count = match &loop_config.count {
                            Some(serde_yaml::Value::Number(n)) => n.as_u64().map(|v| v as usize),
                            Some(serde_yaml::Value::String(s)) => {
                                ctx.interpolate(s).parse::<usize>().ok()
                            }
                            _ => None,
                        };
                        let iter_items: Vec<&serde_json::Value> = match max_count {
                            Some(limit) => items.iter().take(limit).collect(),
                            None => items.iter().collect(),
                        };

                        for (iter, item) in iter_items.into_iter().enumerate() {
                            if self.is_cancelled()
                                || self.is_cb_tripped()
                                || self.deadline_expired()
                            {
                                break;
                            }
                            ctx.set_typed(over_var.clone(), item.clone());

                            if let Some(do_block) = &step_def.do_steps {
                                total_iters += 1;
                                let inner_status = self
                                    .execute_do_block(do_block, &task.task_id, iter as u64, ctx)
                                    .await?;
                                if let StepStatus::Failed(reason) = inner_status {
                                    if !continue_on_failure {
                                        return Ok(StepStatus::Failed(reason));
                                    }
                                    failed_iters += 1;
                                    last_iter_err = Some(reason);
                                    if self.is_cb_tripped()
                                        || self.is_cancelled()
                                        || self.deadline_expired()
                                    {
                                        break;
                                    }
                                }
                            }
                        }
                    }
                    _ => {
                        let reason = format!(
                            "Loop 'from' expression '{}' did not resolve to a JSON array (got: '{}')",
                            from_expr, resolved_from
                        );
                        return self.record_synthetic_step_failure(task, ctx, reason);
                    }
                }
            } else {
                let count = match &loop_config.count {
                    Some(serde_yaml::Value::Number(n)) => n.as_u64().unwrap_or(0),
                    Some(serde_yaml::Value::String(s)) => {
                        let resolved = ctx.interpolate(s);
                        resolved.parse::<u64>().unwrap_or(0)
                    }
                    _ => 0,
                };

                for iter in 0..count {
                    if self.is_cancelled() || self.is_cb_tripped() || self.deadline_expired() {
                        break;
                    }
                    if let Some(do_block) = &step_def.do_steps {
                        total_iters += 1;
                        let inner_status = self
                            .execute_do_block(do_block, &task.task_id, iter, ctx)
                            .await?;
                        if let StepStatus::Failed(reason) = inner_status {
                            if !continue_on_failure {
                                return Ok(StepStatus::Failed(reason));
                            }
                            failed_iters += 1;
                            last_iter_err = Some(reason);
                            if self.is_cb_tripped()
                                || self.is_cancelled()
                                || self.deadline_expired()
                            {
                                break;
                            }
                        }
                    }
                }
            }
            if failed_iters > 0 {
                return Ok(StepStatus::Failed(format!(
                    "Loop '{}' recorded {}/{} failed iteration(s); last: {}",
                    step_def.name,
                    failed_iters,
                    total_iters,
                    last_iter_err.unwrap_or_default()
                )));
            }
            return Ok(StepStatus::Success);
        }

        // Handle Non-Blocking Delay Steps (§5.7)
        if let Some(delay_cfg) = &step_def.delay {
            return self.execute_delay_step(task, delay_cfg, ctx).await;
        }

        // Handle Bounded Conditional Poll Steps (§5.8)
        if let Some(poll_cfg) = &step_def.poll {
            return self.execute_poll_step(task, poll_cfg, ctx).await;
        }

        // Handle Retry and Within Logic
        let max_attempts = step_def.retry.as_ref().map(|r| r.max_attempts).unwrap_or(1);
        let within_duration = if kafka_observe::is_observe(step_def) {
            None
        } else {
            step_def
                .within
                .as_ref()
                .map(|w| match w {
                    crate::dsl::dsl_parser::WithinConfig::Duration(d) => d,
                    crate::dsl::dsl_parser::WithinConfig::Structured(s) => &s.duration,
                })
                .and_then(|d| parse_duration(d))
        };

        let default_step_timeout = Duration::from_millis(self.plan.config.step_timeout_ms);
        let step_timeout = step_def
            .timeout
            .as_deref()
            .and_then(parse_duration)
            .unwrap_or(default_step_timeout);

        let mut attempt = 1;
        let mut final_status = StepStatus::Success;
        let loop_start_time = std::time::Instant::now();
        // Buffer attempt results until the retry loop completes so a run_deadline cancellation
        // mid-retry never leaves an orphaned failed attempt 1 miscounted as unrecovered.
        let mut pending_results: Vec<(String, String, StepResult)> = Vec::new();

        loop {
            if attempt > max_attempts && within_duration.is_none() {
                break;
            }
            if let Some(limit) = within_duration
                && loop_start_time.elapsed() >= limit
            {
                final_status = StepStatus::Failed("Within duration exceeded".to_string());
                break;
            }

            let trace_mode_off = self.plan.config.trace_mode == "off";
            let start = Utc::now();
            let context_before = if trace_mode_off {
                HashMap::new()
            } else {
                ctx.redacted_variables()
            };
            let mut outcome = self
                .execute_single_attempt(step_def, step_timeout, ctx)
                .await;

            let latency_ms = (Utc::now() - start).num_milliseconds().max(0) as u64;
            let include_payloads = match self.plan.config.trace_mode.as_str() {
                "full" => true,
                "failures_only" => matches!(outcome.status, StepStatus::Failed(_)),
                _ => false,
            };
            let (context_before, context_after, context_diff) = if include_payloads {
                let after = ctx.redacted_variables();
                let diff = compute_context_diff(&context_before, &after);
                (context_before, after, diff)
            } else {
                (HashMap::new(), HashMap::new(), HashMap::new())
            };

            let mut status = outcome.status;
            let request_protocol = outcome.request.as_ref().map(|r| r.protocol.clone());
            self.observe_step_metric(task, request_protocol.as_deref(), &status, latency_ms);
            let mut req_trace = if include_payloads {
                outcome.request
            } else {
                None
            };
            let mut resp_trace = if include_payloads {
                outcome.response
            } else {
                None
            };
            sanitize_trace_and_status(
                ctx,
                &mut status,
                &mut req_trace,
                &mut resp_trace,
                &mut outcome.validations,
                None,
            );
            let failure_class = if let StepStatus::Failed(reason) = &status {
                let proto = request_protocol.as_deref().unwrap_or("unknown");
                let class = outcome.failure_class_override.unwrap_or_else(|| {
                    classify_failure(
                        outcome.is_transport_error,
                        proto,
                        outcome.http_status,
                        reason,
                    )
                });
                self.last_failure_class = Some(class);
                Some(class.as_str().to_string())
            } else {
                self.last_failure_class = None;
                None
            };
            let error_kind = matches!(status, StepStatus::Failed(_))
                .then(|| outcome.error_kind.map(str::to_string))
                .flatten();
            let result = StepResult {
                run_id: self.plan.run_id.clone(),
                vu_id: self.vu_id,
                iteration: self.iteration,
                task_id: task.task_id.clone(),
                step_name: task.step_name.clone(),
                retry_attempt: attempt,
                status: status.clone(),
                failure_class,
                error_kind,
                poll_diagnostics: None,
                latency_ms,
                executed_at: Utc::now(),
                request: req_trace,
                response: resp_trace,
                context_diff,
                validations: outcome.validations,
                tracked_metric: outcome.tracked_metric,
                context_before,
                context_after,
            };

            let key = self.result_storage_key(&task.task_id, attempt);
            let protocol = infer_step_protocol(task, request_protocol.as_deref()).to_string();
            pending_results.push((key, protocol, result));

            final_status = status.clone();

            if let StepStatus::Success = status {
                break;
            }

            let retry_allowed = !outcome.non_retryable
                && match step_def.retry.as_ref().and_then(|r| r.retry_on.as_ref()) {
                    Some(codes) => {
                        outcome.is_retryable_error
                            || outcome.http_status.is_some_and(|s| codes.contains(&s))
                    }
                    None => true,
                };
            if !retry_allowed {
                break;
            }
            if within_duration.is_none() && attempt >= max_attempts {
                break;
            }

            let delay = if let Some(ra) = outcome.retry_after {
                if let Some(limit) = within_duration {
                    ra.min(limit.saturating_sub(loop_start_time.elapsed()))
                } else {
                    ra
                }
            } else if let Some(retry) = &step_def.retry
                && (within_duration.is_none() || retry.delay.is_some() || retry.backoff.is_some())
            {
                compute_retry_delay(retry, attempt)
            } else if within_duration.is_some() {
                Duration::from_millis(500)
            } else {
                Duration::from_millis(0)
            };

            if delay.as_millis() > 0 && self.sleep_cancellable(delay).await {
                break;
            }
            if self.is_cancelled() || self.deadline_expired() {
                break;
            }

            attempt += 1;
        }

        for (key, protocol, result) in pending_results {
            self.store_step_result(&protocol, &key, result)?;
        }

        Ok(final_status)
    }

    async fn dispatch_step_attempt<'a>(
        &mut self,
        step_def: &'a Step,
        step_timeout: Duration,
        ctx: &mut VuContext,
    ) -> std::result::Result<(&'a str, bool, ConnectorResult<ProtocolResponse>), Box<AttemptOutcome>>
    {
        let mock_strategy = self.plan.config.mock_strategy.as_str();
        let has_protocol = step_def.protocol.is_some();
        let has_script = step_def.script.is_some();
        let is_script_protocol = step_def.protocol.as_deref() == Some("script");
        let is_script_only = (!has_protocol && has_script) || is_script_protocol;

        if is_script_only {
            let res =
                match tokio::time::timeout(step_timeout, ScriptExecutor.execute(step_def, ctx))
                    .await
                {
                    Ok(res) => res,
                    Err(_) => Err(ConnectorError::timeout(
                        "script",
                        Some(step_timeout),
                        format!("Step timeout of {:?} exceeded", step_timeout),
                    )),
                };
            return Ok(("script", false, res));
        }

        let use_mock = match mock_strategy {
            "required" => {
                if step_def.mock.is_none() {
                    let mut req_trace = build_request_trace(
                        step_def,
                        step_def.protocol.as_deref().unwrap_or("unknown"),
                        false,
                        ctx,
                    );
                    if let Some(b) = req_trace.body.as_mut() {
                        redact_json_value(b);
                    }
                    return Err(Box::new(AttemptOutcome {
                        status: StepStatus::Failed(
                            "Mock strategy is 'required', but no mock configuration found for step"
                                .to_string(),
                        ),
                        request: Some(req_trace),
                        response: None,
                        validations: Vec::new(),
                        tracked_metric: None,
                        http_status: None,
                        is_transport_error: false,
                        is_retryable_error: false,
                        non_retryable: true,
                        error_kind: Some("config"),
                        failure_class_override: Some(FailureClass::Business),
                        retry_after: None,
                    }));
                }
                true
            }
            "auto" => step_def.mock.is_some(),
            "disabled" => false,
            _ => false,
        };

        let raw_protocol = step_def.protocol.as_deref().unwrap_or("unknown");
        let resolved_protocol = resolve_protocol_name(raw_protocol, step_def);
        let static_protocol = static_protocol_label(resolved_protocol);

        if !use_mock && step_def.protocol.is_none() {
            return Err(Box::new(AttemptOutcome {
                status: StepStatus::Failed("No mock or protocol configuration found".to_string()),
                request: None,
                response: None,
                validations: Vec::new(),
                tracked_metric: None,
                http_status: None,
                is_transport_error: false,
                is_retryable_error: false,
                non_retryable: true,
                error_kind: Some("config"),
                failure_class_override: Some(FailureClass::Business),
                retry_after: None,
            }));
        }

        if self.plan.config.strict_variables
            && let Err(strict_err) =
                validate_step_strict_variables(step_def, resolved_protocol, ctx)
        {
            let mut request_trace = build_request_trace(step_def, resolved_protocol, use_mock, ctx);
            if let Some(req_body) = request_trace.body.as_mut() {
                redact_json_value(req_body);
            }
            tracing::Span::current().record("protocol", resolved_protocol);
            return Err(Box::new(AttemptOutcome {
                status: StepStatus::Failed(strict_err),
                request: Some(request_trace),
                response: None,
                validations: Vec::new(),
                tracked_metric: None,
                http_status: None,
                is_transport_error: false,
                is_retryable_error: false,
                non_retryable: true,
                error_kind: Some("config"),
                failure_class_override: Some(FailureClass::Business),
                retry_after: None,
            }));
        }

        if kafka_observe::is_observe(step_def) {
            let res = if use_mock {
                async {
                    let (duration, _) = kafka_observe::window(step_def)
                        .map_err(|e| ConnectorError::config(e.to_string()))?;
                    let response = tokio::time::timeout(duration, self.execute_mock(step_def, ctx))
                        .await
                        .map_err(|_| {
                            ConnectorError::timeout(
                                static_protocol,
                                Some(duration),
                                "observe window expired",
                            )
                        })?
                        .map_err(|e| classify_anyhow_error(static_protocol, e))?;
                    kafka_observe::mock(step_def, ctx, response)
                }
                .await
            } else {
                tokio::select! {
                    _=self.cancellation.cancelled()=>Err(ConnectorError::cancelled("observe cancelled")),
                    result=kafka_observe::execute(step_def,ctx,&self.cancellation)=>result,
                }
            };
            return Ok((resolved_protocol, use_mock, res));
        }
        if use_mock {
            let res =
                match tokio::time::timeout(step_timeout, self.execute_mock(step_def, ctx)).await {
                    Ok(res) => res.map_err(|e| classify_anyhow_error(static_protocol, e)),
                    Err(_) => Err(ConnectorError::timeout(
                        static_protocol,
                        Some(step_timeout),
                        format!("Step timeout of {:?} exceeded", step_timeout),
                    )),
                };
            Ok((resolved_protocol, true, res))
        } else {
            let fut = async {
                match resolved_protocol {
                    "http" | "https" => HttpExecutor.execute(step_def, ctx).await,
                    "grpc" => GrpcExecutor.execute(step_def, ctx).await,
                    "arrow_flight" => ArrowFlightExecutor.execute(step_def, ctx).await,
                    "cosmos" => CosmosExecutor.execute(step_def, ctx).await,
                    "solr" => SolrExecutor.execute(step_def, ctx).await,
                    "ldap" => LdapExecutor.execute(step_def, ctx).await,
                    "postgres" => PostgresExecutor.execute(step_def, ctx).await,
                    "cassandra" => CassandraExecutor.execute(step_def, ctx).await,
                    "kafka" | "eventhub" => KafkaExecutor.execute(step_def, ctx).await,
                    "script" => ScriptExecutor.execute(step_def, ctx).await,
                    other => Err(ConnectorError::config(format!(
                        "Unsupported protocol: {}",
                        other
                    ))),
                }
            };
            let res = match tokio::time::timeout(step_timeout, fut).await {
                Ok(res) => res,
                Err(_) => Err(ConnectorError::timeout(
                    static_protocol,
                    Some(step_timeout),
                    format!("Step timeout of {:?} exceeded", step_timeout),
                )),
            };
            Ok((resolved_protocol, false, res))
        }
    }

    async fn execute_delay_step(
        &self,
        task: &ExecutionTask,
        delay_cfg: &DelayConfig,
        ctx: &VuContext,
    ) -> Result<StepStatus> {
        let context_before = ctx.redacted_variables();
        let dur = match resolve_delay_duration(delay_cfg, ctx, self.plan.config.strict_variables) {
            Ok(d) => d,
            Err(e) => return self.record_synthetic_step_failure(task, ctx, e.to_string()),
        };

        let latency_ms = if dur.is_zero() {
            0
        } else {
            let start = std::time::Instant::now();
            self.sleep_cancellable(dur).await;
            start.elapsed().as_millis() as u64
        };
        let context_after = ctx.redacted_variables();

        let request_trace = StepRequestTrace {
            protocol: "delay".to_string(),
            mocked: false,
            method: None,
            target: Some(format!("{}ms", dur.as_millis())),
            headers: HashMap::new(),
            body: None,
        };
        let status = StepStatus::Success;
        self.persist_step_result(
            ctx,
            task,
            1,
            status.clone(),
            latency_ms,
            Some(request_trace),
            None,
            Vec::new(),
            None,
            None,
            None,
            context_before,
            context_after,
        )?;
        Ok(status)
    }

    #[hotpath::measure]
    async fn execute_poll_step(
        &mut self,
        task: &ExecutionTask,
        poll_cfg: &PollConfig,
        ctx: &mut VuContext,
    ) -> Result<StepStatus> {
        let step_def = &task.step_definition;
        let base_interval = parse_duration(poll_cfg.interval.trim())
            .ok_or_else(|| anyhow!("Invalid poll.interval '{}'", poll_cfg.interval))?;
        let within_limit = parse_duration(poll_cfg.within.trim())
            .ok_or_else(|| anyhow!("Invalid poll.within '{}'", poll_cfg.within))?;
        let max_attempts = poll_cfg.max_attempts.max(1);
        let backoff = poll_cfg.backoff.as_deref().unwrap_or("constant");
        let max_interval = poll_cfg
            .max_interval
            .as_deref()
            .and_then(|s| parse_duration(s.trim()))
            .unwrap_or_else(|| Duration::from_secs(30));
        let jitter = poll_cfg.jitter.unwrap_or(0.0);

        let default_step_timeout = Duration::from_millis(self.plan.config.step_timeout_ms);
        let step_timeout = step_def
            .timeout
            .as_deref()
            .and_then(parse_duration)
            .unwrap_or(default_step_timeout);

        let poll_start = std::time::Instant::now();
        let initial_context_before = ctx.redacted_variables();

        let mut last_request: Option<StepRequestTrace> = None;
        let mut last_response: Option<StepResponseTrace> = None;
        let mut last_validations: Vec<ValidationResult> = Vec::new();
        let mut last_failed_assertion: Option<String> = None;
        let mut last_target_path: Option<String> = None;
        let mut last_observed_state = PollObservedState::NoResponse;
        let mut last_observed_value: Option<String> = None;
        let mut last_transport_error: Option<String> = None;
        let mut last_status_code: Option<u16> = None;
        let mut last_poll_failure_class: Option<FailureClass> = None;
        let mut last_poll_error_kind: Option<&'static str> = None;
        let mut terminated_by = PollTerminationLimit::WithinTimeout;
        let mut attempts_run: u32 = 0;

        for attempt in 1..=max_attempts {
            if self.is_cancelled() || self.is_cb_tripped() {
                terminated_by = PollTerminationLimit::Cancelled;
                if last_transport_error.is_none() && last_failed_assertion.is_none() {
                    last_transport_error = Some("Poll cancelled before attempt".to_string());
                }
                break;
            }
            if self.deadline_expired() {
                terminated_by = PollTerminationLimit::RunDeadline;
                if last_transport_error.is_none() && last_failed_assertion.is_none() {
                    last_transport_error = Some("Run deadline expired during poll".to_string());
                }
                break;
            }
            let Some(remaining) = within_limit.checked_sub(poll_start.elapsed()) else {
                terminated_by = PollTerminationLimit::WithinTimeout;
                break;
            };
            if remaining.is_zero() {
                terminated_by = PollTerminationLimit::WithinTimeout;
                break;
            }

            attempts_run = attempt;
            let effective_timeout = step_timeout.min(remaining);

            let (resolved_protocol_label, use_mock, exec_outcome) = match self
                .dispatch_step_attempt(step_def, effective_timeout, ctx)
                .await
            {
                Ok(ok) => ok,
                Err(early) => {
                    let latency_ms = poll_start.elapsed().as_millis() as u64;
                    let context_after = ctx.redacted_variables();
                    self.last_failure_class = Some(
                        early
                            .failure_class_override
                            .unwrap_or(FailureClass::Business),
                    );
                    self.persist_step_result(
                        ctx,
                        task,
                        attempt,
                        early.status.clone(),
                        latency_ms,
                        early.request,
                        early.response,
                        early.validations,
                        early.tracked_metric,
                        early.error_kind,
                        None,
                        initial_context_before,
                        context_after,
                    )?;
                    return Ok(early.status);
                }
            };

            let mut request_trace =
                build_request_trace(step_def, resolved_protocol_label, use_mock, ctx);
            if let Some(req_body) = request_trace.body.as_mut() {
                redact_json_value(req_body);
            }

            match exec_outcome {
                Err(err) => {
                    let msg = err.to_string();
                    let class = err.failure_class();
                    let kind = err.kind_label();
                    if !err.is_retryable() {
                        let latency_ms = poll_start.elapsed().as_millis() as u64;
                        let status = StepStatus::Failed(msg);
                        let context_after = ctx.redacted_variables();
                        self.last_failure_class = Some(class);
                        self.persist_step_result(
                            ctx,
                            task,
                            attempt,
                            status.clone(),
                            latency_ms,
                            Some(request_trace),
                            None,
                            Vec::new(),
                            None,
                            Some(kind),
                            None,
                            initial_context_before,
                            context_after,
                        )?;
                        return Ok(status);
                    }
                    last_request = Some(request_trace);
                    last_response = None;
                    last_validations = Vec::new();
                    last_poll_failure_class = Some(class);
                    last_poll_error_kind = Some(kind);
                    last_observed_state = PollObservedState::NoResponse;
                    last_observed_value = None;
                    last_status_code = None;
                    last_transport_error = Some(msg);
                    if let Some(first_rule) = poll_cfg.until.first() {
                        last_failed_assertion = Some(first_rule.clone());
                        last_target_path = parse_validate_rule(first_rule, false)
                            .ok()
                            .and_then(|ast| primary_target_path(&ast));
                    }
                }
                Ok(response) => {
                    let missing_response = missing_expected_response(
                        step_def,
                        resolved_protocol_label,
                        use_mock,
                        &response,
                    );
                    let response_ok =
                        response.is_success(resolved_protocol_label) && !missing_response;
                    if let Some(extract_map) = &step_def.extract {
                        for (var_name, extract_path) in extract_map {
                            if let Some(extracted_val) = response.extract_value(extract_path) {
                                ctx.set_typed(var_name.clone(), extracted_val);
                            }
                        }
                    }

                    let mut response_trace = StepResponseTrace {
                        status_code: response.status_code,
                        headers: redact_map(&response.headers),
                        body: response
                            .body_json
                            .clone()
                            .or_else(|| response.body_text.clone().map(serde_json::Value::String)),
                    };
                    if let Some(resp_body) = response_trace.body.as_mut() {
                        redact_json_value(resp_body);
                    }

                    let until_eval = evaluate_validation_rules(
                        &poll_cfg.until,
                        &response,
                        response_ok,
                        ctx,
                        self.plan.config.strict_variables,
                        "poll.until",
                    );

                    if let Some(fatal) = until_eval.first_fatal_error {
                        let latency_ms = poll_start.elapsed().as_millis() as u64;
                        let status = StepStatus::Failed(fatal);
                        let context_after = ctx.redacted_variables();
                        self.last_failure_class = Some(FailureClass::Business);
                        self.persist_step_result(
                            ctx,
                            task,
                            attempt,
                            status.clone(),
                            latency_ms,
                            Some(request_trace),
                            Some(response_trace),
                            until_eval.validations,
                            None,
                            Some("config"),
                            None,
                            initial_context_before,
                            context_after,
                        )?;
                        return Ok(status);
                    }

                    if until_eval.first_failed_rule.is_none() {
                        let mut validations = until_eval.validations;
                        let mut has_status_validation = until_eval.has_status_validation;
                        let mut first_failed_rule = None;
                        let mut first_fatal = None;

                        if let Some(step_rules) = &step_def.validate {
                            let step_eval = evaluate_validation_rules(
                                step_rules,
                                &response,
                                response_ok,
                                ctx,
                                self.plan.config.strict_variables,
                                "validate",
                            );
                            has_status_validation |= step_eval.has_status_validation;
                            first_failed_rule = step_eval.first_failed_rule;
                            first_fatal = step_eval.first_fatal_error;
                            validations.extend(step_eval.validations);
                        }

                        let status_error = compute_status_error(
                            step_def,
                            self.plan.config.fail_on_http_error,
                            resolved_protocol_label,
                            response.status_code,
                            has_status_validation,
                            missing_response,
                        );

                        let has_first_fatal = first_fatal.is_some();
                        let has_first_failed_rule = first_failed_rule.is_some();
                        let mut status = if let Some(err) = first_fatal {
                            StepStatus::Failed(err)
                        } else if let Some(err) = status_error {
                            StepStatus::Failed(err)
                        } else if let Some(rule) = first_failed_rule {
                            StepStatus::Failed(format!("Validation failed: {}", rule))
                        } else {
                            StepStatus::Success
                        };

                        let tracked_metric = if let Some(tm) = &step_def.track_metric {
                            let step_ok = matches!(status, StepStatus::Success);
                            match evaluate_track_metric(
                                tm,
                                &response,
                                response_ok,
                                &request_trace,
                                ctx,
                                step_ok,
                                self.plan.config.strict_variables,
                            ) {
                                Ok(sample) => sample,
                                Err(e) => {
                                    if step_ok {
                                        status = StepStatus::Failed(e.to_string());
                                    }
                                    None
                                }
                            }
                        } else {
                            None
                        };

                        let latency_ms = poll_start.elapsed().as_millis() as u64;
                        let context_after = ctx.redacted_variables();
                        self.last_failure_class = if let StepStatus::Failed(ref err_msg) = status {
                            Some(classify_failure(
                                false,
                                resolved_protocol_label,
                                Some(response.status_code),
                                err_msg,
                            ))
                        } else {
                            None
                        };
                        let poll_error_kind = if matches!(status, StepStatus::Failed(_)) {
                            let is_sys = self.last_failure_class == Some(FailureClass::System);
                            classify_response_error_kind(
                                &response,
                                resolved_protocol_label,
                                has_first_fatal,
                                has_first_failed_rule,
                                is_sys,
                            )
                        } else {
                            None
                        };
                        self.persist_step_result(
                            ctx,
                            task,
                            attempt,
                            status.clone(),
                            latency_ms,
                            Some(request_trace),
                            Some(response_trace),
                            validations,
                            tracked_metric,
                            poll_error_kind,
                            None,
                            initial_context_before,
                            context_after,
                        )?;
                        return Ok(status);
                    }

                    last_poll_failure_class = Some(FailureClass::Business);
                    last_poll_error_kind = Some("business");
                    last_failed_assertion = until_eval.first_failed_rule;
                    last_target_path = until_eval.first_failed_target_path;
                    last_status_code = Some(response.status_code);
                    last_transport_error = None;
                    match until_eval.first_failed_observed {
                        Some(ResolvedLhs::Value(val)) => {
                            last_observed_state = PollObservedState::Value;
                            last_observed_value = Some(val);
                        }
                        Some(ResolvedLhs::Null) => {
                            last_observed_state = PollObservedState::Null;
                            last_observed_value = None;
                        }
                        Some(ResolvedLhs::Missing) | None => {
                            last_observed_state = PollObservedState::Missing;
                            last_observed_value = None;
                        }
                    }
                    last_request = Some(request_trace);
                    last_response = Some(response_trace);
                    last_validations = until_eval.validations;
                }
            }

            if attempt >= max_attempts {
                let within_exhausted = within_limit
                    .checked_sub(poll_start.elapsed())
                    .is_none_or(|d| d.is_zero());
                terminated_by = if within_exhausted {
                    PollTerminationLimit::MaxAttemptsAndWithinTimeout
                } else {
                    PollTerminationLimit::MaxAttempts
                };
                break;
            }
            let Some(remaining_after) = within_limit.checked_sub(poll_start.elapsed()) else {
                terminated_by = PollTerminationLimit::WithinTimeout;
                break;
            };
            if remaining_after.is_zero() {
                terminated_by = PollTerminationLimit::WithinTimeout;
                break;
            }
            let wait_dur =
                compute_poll_sleep(base_interval, attempt, backoff, max_interval, jitter)
                    .min(remaining_after);
            if self.sleep_cancellable(wait_dur).await {
                terminated_by = if self.deadline_expired() {
                    PollTerminationLimit::RunDeadline
                } else {
                    PollTerminationLimit::Cancelled
                };
                break;
            }
        }

        let latency_ms = poll_start.elapsed().as_millis() as u64;
        let failed_assertion = last_failed_assertion
            .or_else(|| poll_cfg.until.first().cloned())
            .unwrap_or_default();
        if last_target_path.is_none() && !failed_assertion.is_empty() {
            last_target_path = parse_validate_rule(&failed_assertion, false)
                .ok()
                .and_then(|ast| primary_target_path(&ast));
        }

        if matches!(last_observed_state, PollObservedState::Value)
            && is_sensitive_poll_path(last_target_path.as_deref())
        {
            last_observed_value = Some("[REDACTED]".to_string());
        }

        let mut diagnostic = PollTimeoutDiagnostic {
            step_name: task.step_name.clone(),
            failed_assertion,
            target_path: last_target_path,
            observed_state: last_observed_state,
            last_observed_value,
            last_error: last_transport_error,
            last_status_code,
            attempts: attempts_run,
            max_attempts,
            elapsed_ms: latency_ms,
            within_ms: within_limit.as_millis() as u64,
            within: poll_cfg.within.clone(),
            terminated_by,
        };
        scrub_poll_diagnostic(ctx, &mut diagnostic);

        let final_reason = format_poll_exhausted_reason(&diagnostic);
        let status = StepStatus::Failed(ctx.scrub_secrets_in_str(&final_reason));
        self.last_failure_class = Some(last_poll_failure_class.unwrap_or(FailureClass::Business));
        let context_after = ctx.redacted_variables();
        self.persist_step_result(
            ctx,
            task,
            attempts_run.max(1),
            status.clone(),
            latency_ms,
            last_request,
            last_response,
            last_validations,
            None,
            last_poll_error_kind.or(Some("timeout")),
            Some(diagnostic),
            initial_context_before,
            context_after,
        )?;
        Ok(status)
    }

    #[allow(clippy::too_many_arguments)]
    #[hotpath::measure]
    fn persist_step_result(
        &self,
        ctx: &VuContext,
        task: &ExecutionTask,
        retry_attempt: u32,
        mut status: StepStatus,
        latency_ms: u64,
        request: Option<StepRequestTrace>,
        response: Option<StepResponseTrace>,
        mut validations: Vec<ValidationResult>,
        tracked_metric: Option<TrackedMetricSample>,
        error_kind: Option<&'static str>,
        mut poll_diagnostics: Option<PollTimeoutDiagnostic>,
        context_before: HashMap<String, String>,
        context_after: HashMap<String, String>,
    ) -> Result<()> {
        let request_protocol = request.as_ref().map(|r| r.protocol.clone());
        self.observe_step_metric(task, request_protocol.as_deref(), &status, latency_ms);
        let include_payloads = match self.plan.config.trace_mode.as_str() {
            "full" => true,
            "failures_only" => matches!(status, StepStatus::Failed(_)),
            _ => false,
        };
        let (context_before, context_after, context_diff) = if include_payloads {
            let diff = compute_context_diff(&context_before, &context_after);
            (context_before, context_after, diff)
        } else {
            (HashMap::new(), HashMap::new(), HashMap::new())
        };
        let mut req_trace = if include_payloads { request } else { None };
        let mut resp_trace = if include_payloads { response } else { None };
        sanitize_trace_and_status(
            ctx,
            &mut status,
            &mut req_trace,
            &mut resp_trace,
            &mut validations,
            poll_diagnostics.as_mut(),
        );
        let failure_class = if matches!(status, StepStatus::Failed(_)) {
            let class = self.last_failure_class.unwrap_or(FailureClass::Business);
            Some(class.as_str().to_string())
        } else {
            None
        };
        let error_kind = matches!(status, StepStatus::Failed(_))
            .then(|| error_kind.map(str::to_string))
            .flatten();
        let result = StepResult {
            run_id: self.plan.run_id.clone(),
            vu_id: self.vu_id,
            iteration: self.iteration,
            task_id: task.task_id.clone(),
            step_name: task.step_name.clone(),
            retry_attempt,
            status,
            failure_class,
            error_kind,
            poll_diagnostics,
            latency_ms,
            executed_at: Utc::now(),
            request: req_trace,
            response: resp_trace,
            context_diff,
            validations,
            tracked_metric,
            context_before,
            context_after,
        };
        let key = self.result_storage_key(&task.task_id, retry_attempt);
        let protocol = infer_step_protocol(task, request_protocol.as_deref());
        self.store_step_result(protocol, &key, result)?;
        Ok(())
    }

    #[tracing::instrument(
        level = "debug",
        name = "atlasuri.step",
        skip_all,
        fields(
            run_id = %self.plan.run_id,
            vu_id = self.vu_id,
            step_name = %step_def.name,
            protocol = tracing::field::Empty
        )
    )]
    #[hotpath::measure]
    async fn execute_single_attempt(
        &mut self,
        step_def: &Step,
        step_timeout: Duration,
        ctx: &mut VuContext,
    ) -> AttemptOutcome {
        let (resolved_protocol_label, use_mock, exec_outcome) = match self
            .dispatch_step_attempt(step_def, step_timeout, ctx)
            .await
        {
            Ok(ok) => ok,
            Err(early) => return *early,
        };

        let mut request_trace =
            build_request_trace(step_def, resolved_protocol_label, use_mock, ctx);
        tracing::Span::current().record("protocol", resolved_protocol_label);

        match exec_outcome {
            Ok(response) => {
                let missing_response = missing_expected_response(
                    step_def,
                    resolved_protocol_label,
                    use_mock,
                    &response,
                );
                let response_ok = response.is_success(resolved_protocol_label) && !missing_response;
                tracing::debug!(
                    step_name = %step_def.name,
                    protocol = resolved_protocol_label,
                    status_code = response.status_code,
                    latency_ms = response.latency_ms,
                    mocked = use_mock,
                    "step attempt finished"
                );
                let mut response_trace = StepResponseTrace {
                    status_code: response.status_code,
                    headers: redact_map(&response.headers),
                    body: response
                        .body_json
                        .clone()
                        .or_else(|| response.body_text.clone().map(serde_json::Value::String)),
                };

                if let Some(extract_map) = &step_def.extract {
                    for (var_name, extract_path) in extract_map {
                        if let Some(extracted_val) = response.extract_value(extract_path) {
                            ctx.set_typed(var_name.clone(), extracted_val);
                        }
                    }
                }

                let rule_eval = if let Some(rules) = &step_def.validate {
                    evaluate_validation_rules(
                        rules,
                        &response,
                        response_ok,
                        ctx,
                        self.plan.config.strict_variables,
                        "validate",
                    )
                } else {
                    RuleEvalSummary::default()
                };

                let status_error = compute_status_error(
                    step_def,
                    self.plan.config.fail_on_http_error,
                    resolved_protocol_label,
                    response.status_code,
                    rule_eval.has_status_validation,
                    missing_response,
                );

                let has_fatal_rule = rule_eval.first_fatal_error.is_some();
                let has_failed_rule = rule_eval.first_failed_rule.is_some();
                let mut non_retryable = has_fatal_rule;
                let mut status =
                    if let Some(reason) = response.meta.get("failure").and_then(|v| v.as_str()) {
                        StepStatus::Failed(reason.to_owned())
                    } else if let Some(err) = rule_eval.first_fatal_error {
                        StepStatus::Failed(err)
                    } else if let Some(err) = status_error {
                        StepStatus::Failed(err)
                    } else if let Some(rule) = rule_eval.first_failed_rule {
                        StepStatus::Failed(format!("Validation failed: {}", rule))
                    } else {
                        StepStatus::Success
                    };

                let tracked_metric = if let Some(tm) = &step_def.track_metric {
                    let step_ok = matches!(status, StepStatus::Success);
                    match evaluate_track_metric(
                        tm,
                        &response,
                        response_ok,
                        &request_trace,
                        ctx,
                        step_ok,
                        self.plan.config.strict_variables,
                    ) {
                        Ok(sample) => sample,
                        Err(e) => {
                            let msg = e.to_string();
                            if msg.starts_with(STRICT_UNRESOLVED_PREFIX)
                                || msg.contains("invalid expression")
                            {
                                non_retryable = true;
                            }
                            if step_ok {
                                status = StepStatus::Failed(msg);
                            }
                            None
                        }
                    }
                } else {
                    None
                };

                if let Some(req_body) = request_trace.body.as_mut() {
                    redact_json_value(req_body);
                }
                if let Some(resp_body) = response_trace.body.as_mut() {
                    redact_json_value(resp_body);
                }

                let (error_kind, failure_class_override, is_retryable_error) =
                    if let StepStatus::Failed(ref reason) = status {
                        let class = classify_failure(
                            false,
                            resolved_protocol_label,
                            Some(response.status_code),
                            reason,
                        );
                        let is_system = class == FailureClass::System;
                        let kind = classify_response_error_kind(
                            &response,
                            resolved_protocol_label,
                            has_fatal_rule || reason.starts_with(STRICT_UNRESOLVED_PREFIX),
                            has_failed_rule,
                            is_system,
                        );
                        (kind, Some(class), is_system)
                    } else {
                        (None, None, false)
                    };

                AttemptOutcome {
                    status,
                    request: Some(request_trace),
                    response: Some(response_trace),
                    validations: rule_eval.validations,
                    tracked_metric,
                    http_status: Some(response.status_code),
                    is_transport_error: failure_class_override == Some(FailureClass::System),
                    is_retryable_error,
                    non_retryable,
                    error_kind,
                    failure_class_override,
                    retry_after: None,
                }
            }
            Err(err) => {
                if let Some(req_body) = request_trace.body.as_mut() {
                    redact_json_value(req_body);
                }
                let class = err.failure_class();
                let kind = err.kind_label();
                let retryable = err.is_retryable();
                let retry_after = err.retry_after();
                let err_msg = redact_text_secrets(&err.to_string(), &ctx.secret_values);
                let scrubbed_chain = redact_text_secrets(&format!("{err:#}"), &ctx.secret_values);
                tracing::warn!(
                    step_name = %step_def.name,
                    protocol = resolved_protocol_label,
                    error_kind = kind,
                    failure_class = class.as_str(),
                    error = %scrubbed_chain,
                    "step attempt failed"
                );
                AttemptOutcome {
                    status: StepStatus::Failed(err_msg),
                    request: Some(request_trace),
                    response: None,
                    validations: Vec::new(),
                    tracked_metric: None,
                    http_status: None,
                    is_transport_error: class == FailureClass::System,
                    is_retryable_error: retryable,
                    non_retryable: !retryable,
                    error_kind: Some(kind),
                    failure_class_override: Some(class),
                    retry_after,
                }
            }
        }
    }

    #[hotpath::measure]
    async fn execute_mock(&mut self, step_def: &Step, ctx: &VuContext) -> Result<ProtocolResponse> {
        let mock = step_def
            .mock
            .as_ref()
            .ok_or_else(|| anyhow!("No mock configuration found"))?;

        let count_entry = self
            .mock_call_counts
            .entry(step_def.name.clone())
            .or_insert(0);
        *count_entry += 1;
        let call_count = *count_entry;

        let mut extras = HashMap::new();
        extras.insert("$mock.call_count".to_string(), call_count.to_string());
        if let Some(body_yaml) = &step_def.body
            && let Ok(body_json) = serde_json::to_value(body_yaml)
        {
            let interpolated_req = ctx.interpolate_json_value(&body_json, &extras);
            flatten_json_into_extras("$request.body", &interpolated_req, &mut extras);
        }

        let start = std::time::Instant::now();

        if let Some(behavior) = &mock.behavior {
            if let Some(latency) = &behavior.latency {
                if self.plan.config.strict_variables
                    && let MockLatency::Fixed(fixed_str) = latency
                {
                    let missing = ctx.find_unresolved_in_str(fixed_str, &extras);
                    if !missing.is_empty() {
                        return Err(anyhow!(
                            "{}mock.behavior.latency ({})",
                            STRICT_UNRESOLVED_PREFIX,
                            missing.join(", ")
                        ));
                    }
                }
                let dur = sample_mock_latency(latency, ctx, &extras);
                if !dur.is_zero() {
                    sleep(dur).await;
                }
            }

            if let Some(timeout_rate) = behavior.timeout_rate
                && rand::random::<f64>() < timeout_rate
            {
                return Err(anyhow!("Mock simulated timeout"));
            }

            if let Some(error_rate) = behavior.error_rate
                && rand::random::<f64>() < error_rate
            {
                if let Some(err_resp) = &behavior.error_response {
                    if self.plan.config.strict_variables {
                        validate_mock_response_strict(
                            err_resp,
                            "mock.behavior.error_response",
                            ctx,
                            &extras,
                        )?;
                    }
                    let mut resp = build_mock_protocol_response(
                        err_resp,
                        ctx,
                        &extras,
                        start.elapsed().as_millis() as u64,
                    )?;
                    if err_resp.status.is_none() {
                        resp.status_code = 500;
                    }
                    return Ok(resp);
                }
                return Ok(ProtocolResponse {
                    status_code: 500,
                    latency_ms: start.elapsed().as_millis() as u64,
                    headers: HashMap::new(),
                    body_json: Some(serde_json::json!({ "error": "Chaos Error Injected" })),
                    body_text: Some("Chaos Error Injected".to_string()),
                    meta: serde_json::Value::Null,
                    body_bytes: None,
                });
            }
        }

        // Select from stateful responses sequence or single response
        let selected_response: Option<&MockResponse> = if let Some(seq) = &mock.responses {
            if seq.is_empty() {
                mock.response.as_ref()
            } else {
                let idx = call_count - 1;
                if idx < seq.len() {
                    Some(&seq[idx])
                } else {
                    match mock.on_exhausted.as_deref().unwrap_or("repeat_last") {
                        "cycle" => Some(&seq[idx % seq.len()]),
                        "error" => {
                            return Err(anyhow!(
                                "Mock responses exhausted for step '{}' after {} calls",
                                step_def.name,
                                seq.len()
                            ));
                        }
                        _ => seq.last(),
                    }
                }
            }
        } else {
            mock.response.as_ref()
        };

        let Some(resp_def) = selected_response else {
            return Ok(ProtocolResponse {
                status_code: 200,
                latency_ms: start.elapsed().as_millis() as u64,
                headers: HashMap::new(),
                body_json: None,
                body_text: None,
                meta: serde_json::Value::Null,
                body_bytes: None,
            });
        };

        if self.plan.config.strict_variables {
            validate_mock_response_strict(resp_def, "mock.response", ctx, &extras)?;
        }

        if let Some(lat_str) = resp_def.latency.as_deref().or(resp_def.delay.as_deref()) {
            let resolved_lat = ctx.interpolate_with_extras(lat_str, &extras);
            if let Some(dur) = parse_duration(&resolved_lat)
                && !dur.is_zero()
            {
                sleep(dur).await;
            }
        }

        build_mock_protocol_response(resp_def, ctx, &extras, start.elapsed().as_millis() as u64)
    }

    #[hotpath::measure]
    async fn execute_parallel(
        &mut self,
        task: &ExecutionTask,
        branches: &[Vec<Step>],
        ctx: &mut VuContext,
    ) -> Result<StepStatus> {
        let start = Utc::now();
        let context_before = ctx.redacted_variables();
        let mut join_set = JoinSet::new();

        for (branch_idx, branch_steps) in branches.iter().enumerate() {
            let mut branch_worker = self.clone_for_subtask();
            let mut branch_ctx = ctx.clone();
            let previous_anchors = branch_ctx.observe_anchors.clone();
            let steps_owned = branch_steps.clone();
            let parent_id = task.task_id.clone();

            join_set.spawn(async move {
                let branch_start = tokio::time::Instant::now();
                for (step_idx, step) in steps_owned.into_iter().enumerate() {
                    let sub_task = ExecutionTask {
                        task_id: format!("{}_par_{}_{}", parent_id, branch_idx, step_idx),
                        step_name: step.name.clone(),
                        dependencies: vec![],
                        step_definition: step,
                    };
                    let pacing_before = branch_worker.pacing_elapsed;
                    let status = branch_worker
                        .execute_task_boxed(&sub_task, &mut branch_ctx)
                        .await?;
                    if sub_task.step_definition.parallel.is_none()
                        && sub_task.step_definition.loop_config.is_none()
                    {
                        branch_worker.record_leaf_cb_outcome(&sub_task.step_name, &status);
                    }
                    if let StepStatus::Failed(reason) = status {
                        return Ok((
                            StepStatus::Failed(reason),
                            branch_ctx.variables,
                            branch_ctx.typed_values,
                            HashMap::new(),
                            branch_start.elapsed(),
                            branch_worker.pacing_elapsed,
                        ));
                    }
                    if branch_worker.cancellation.is_cancelled()
                        || (branch_worker.pacing_elapsed > pacing_before
                            && (branch_worker.is_cancelled()
                                || branch_worker.deadline_expired()
                                || branch_worker.is_cb_tripped()))
                    {
                        break;
                    }
                }
                branch_ctx.observe_anchors.retain(|key, v| {
                    previous_anchors
                        .get(key)
                        .is_none_or(|old| old.started != v.started)
                });
                Ok::<_, anyhow::Error>((
                    StepStatus::Success,
                    branch_ctx.variables,
                    branch_ctx.typed_values,
                    branch_ctx.observe_anchors,
                    branch_start.elapsed(),
                    branch_worker.pacing_elapsed,
                ))
            });
        }

        let mut overall_status = StepStatus::Success;
        let mut longest_branch = Duration::ZERO;
        let mut longest_active_branch = Duration::ZERO;
        while let Some(res) = join_set.join_next().await {
            match res {
                Ok(Ok((status, branch_vars, branch_typed, anchors, elapsed, pacing))) => {
                    longest_branch = longest_branch.max(elapsed);
                    longest_active_branch =
                        longest_active_branch.max(elapsed.saturating_sub(pacing));
                    ctx.observe_anchors.extend(anchors);
                    for (k, v) in branch_vars {
                        if !branch_typed.contains_key(&k) {
                            ctx.set(k, v);
                        }
                    }
                    for (k, v) in branch_typed {
                        ctx.set_typed(k, v);
                    }
                    if let StepStatus::Failed(_) = status
                        && matches!(overall_status, StepStatus::Success)
                    {
                        overall_status = status;
                    }
                }
                Ok(Err(e)) => {
                    overall_status = StepStatus::Failed(e.to_string());
                }
                Err(e) => {
                    overall_status = StepStatus::Failed(format!("Parallel task panic: {}", e));
                }
            }
        }

        let wall = Duration::from_millis((Utc::now() - start).num_milliseconds().max(0) as u64);
        let active = (wall.saturating_sub(longest_branch) + longest_active_branch).min(wall);
        self.pacing_elapsed += wall.saturating_sub(active);
        let latency_ms = active.as_millis().min(u128::from(u64::MAX)) as u64;
        self.observe_step_metric(task, Some("parallel"), &overall_status, latency_ms);
        let mut req_none = None;
        let mut resp_none = None;
        sanitize_trace_and_status(
            ctx,
            &mut overall_status,
            &mut req_none,
            &mut resp_none,
            &mut [],
            None,
        );
        let context_after = ctx.redacted_variables();
        let context_diff = compute_context_diff(&context_before, &context_after);
        let failure_class = matches!(overall_status, StepStatus::Failed(_))
            .then(|| FailureClass::Business.as_str().to_string());
        let error_kind =
            matches!(overall_status, StepStatus::Failed(_)).then(|| "business".to_string());
        let result = StepResult {
            run_id: self.plan.run_id.clone(),
            vu_id: self.vu_id,
            iteration: self.iteration,
            task_id: task.task_id.clone(),
            step_name: task.step_name.clone(),
            retry_attempt: 1,
            status: overall_status.clone(),
            failure_class,
            error_kind,
            poll_diagnostics: None,
            latency_ms,
            executed_at: Utc::now(),
            request: None,
            response: None,
            context_diff,
            validations: Vec::new(),
            tracked_metric: None,
            context_before,
            context_after,
        };
        let key = self.result_storage_key(&task.task_id, 1);
        self.store_step_result("parallel", &key, result)?;

        Ok(overall_status)
    }

    #[hotpath::measure]
    async fn execute_do_block(
        &mut self,
        do_block: &DoBlock,
        parent_task_id: &str,
        iter: u64,
        ctx: &mut VuContext,
    ) -> Result<StepStatus> {
        match do_block {
            DoBlock::Single(step) => {
                let task = ExecutionTask {
                    task_id: format!("{}_iter_{}_inner", parent_task_id, iter),
                    step_name: step.name.clone(),
                    dependencies: vec![],
                    step_definition: *step.clone(),
                };
                let status = self.execute_task_boxed(&task, ctx).await?;
                if task.step_definition.parallel.is_none()
                    && task.step_definition.loop_config.is_none()
                {
                    self.record_leaf_cb_outcome(&task.step_name, &status);
                }
                Ok(status)
            }
            DoBlock::Multiple(steps) => {
                let max_hops = steps.len().saturating_mul(16).max(64);
                let mut idx = 0usize;
                let mut hops = 0usize;
                while idx < steps.len() {
                    if self.is_cancelled() || self.is_cb_tripped() || self.deadline_expired() {
                        break;
                    }
                    if hops >= max_hops {
                        let task = ExecutionTask {
                            task_id: format!("{}_iter_{}_hop_limit", parent_task_id, iter),
                            step_name: steps[idx].name.clone(),
                            dependencies: vec![],
                            step_definition: steps[idx].clone(),
                        };
                        return self.record_synthetic_step_failure(
                            &task,
                            ctx,
                            "Loop 'do' exceeded maximum step transitions (possible cycle)"
                                .to_string(),
                        );
                    }
                    let step = &steps[idx];
                    let task = ExecutionTask {
                        task_id: format!("{}_iter_{}_inner_{}", parent_task_id, iter, idx),
                        step_name: step.name.clone(),
                        dependencies: vec![],
                        step_definition: step.clone(),
                    };
                    let status = self.execute_task_boxed(&task, ctx).await?;
                    let is_leaf = step.parallel.is_none() && step.loop_config.is_none();

                    if let StepStatus::Failed(reason) = status {
                        if let Some(on_failure) = &step.on_failure
                            && let Some(target_idx) =
                                steps.iter().position(|s| s.name == *on_failure)
                        {
                            idx = target_idx;
                            hops += 1;
                            continue;
                        }
                        let failed_status = StepStatus::Failed(reason.clone());
                        if is_leaf {
                            self.record_leaf_cb_outcome(&task.step_name, &failed_status);
                        }
                        return Ok(failed_status);
                    } else {
                        if is_leaf {
                            self.record_leaf_cb_outcome(&task.step_name, &status);
                        }
                        if let Some(on_success) = &step.on_success
                            && let Some(target_idx) =
                                steps.iter().position(|s| s.name == *on_success)
                        {
                            idx = target_idx;
                            hops += 1;
                            continue;
                        }
                    }

                    idx += 1;
                    hops += 1;
                }
                Ok(StepStatus::Success)
            }
            DoBlock::Inline(inline) => {
                let step = inline_step(inline, format!("{}_inline_{}", parent_task_id, iter));
                let task = ExecutionTask {
                    task_id: format!("{}_iter_{}_inline", parent_task_id, iter),
                    step_name: step.name.clone(),
                    dependencies: vec![],
                    step_definition: step,
                };
                let status = self.execute_task_boxed(&task, ctx).await?;
                self.record_leaf_cb_outcome(&task.step_name, &status);
                Ok(status)
            }
        }
    }
}

const STRICT_UNRESOLVED_PREFIX: &str = "Unresolved variable(s) in strict mode: ";

struct AttemptOutcome {
    status: StepStatus,
    request: Option<StepRequestTrace>,
    response: Option<StepResponseTrace>,
    validations: Vec<ValidationResult>,
    tracked_metric: Option<TrackedMetricSample>,
    http_status: Option<u16>,
    is_transport_error: bool,
    is_retryable_error: bool,
    non_retryable: bool,
    error_kind: Option<&'static str>,
    failure_class_override: Option<FailureClass>,
    retry_after: Option<Duration>,
}

fn static_protocol_label(protocol: &str) -> &'static str {
    match protocol.trim().to_ascii_lowercase().as_str() {
        "http" => "http",
        "https" => "https",
        "grpc" => "grpc",
        "arrow_flight" | "flight_sql" => "arrow_flight",
        "cosmos" | "cosmos_nosql" | "cosmosdb.nosql" => "cosmos",
        "solr" | "solrcloud" | "apache_solr" => "solr",
        "ldap" => "ldap",
        "postgres" => "postgres",
        "cassandra" => "cassandra",
        "kafka" => "kafka",
        "eventhub" => "eventhub",
        "script" => "script",
        _ => "unknown",
    }
}

fn classify_response_error_kind(
    response: &ProtocolResponse,
    protocol: &str,
    has_fatal_rule: bool,
    has_failed_rule: bool,
    is_system: bool,
) -> Option<&'static str> {
    if let Some(meta_kind) = response.meta.get("error_kind").and_then(|v| v.as_str()) {
        return match meta_kind {
            "transport" => Some("transport"),
            "timeout" => Some("timeout"),
            "rate_limited" => Some("rate_limited"),
            "auth" => Some("auth"),
            "tls" => Some("tls"),
            "config" => Some("config"),
            "protocol" => Some("protocol"),
            "business" => Some("business"),
            "cancelled" => Some("cancelled"),
            _ => None,
        };
    }
    if has_fatal_rule {
        return Some("config");
    }
    if has_failed_rule {
        return Some("business");
    }
    let proto = protocol.trim().to_ascii_lowercase();
    if matches!(proto.as_str(), "http" | "https") && response.status_code == 429
        || proto == "grpc" && response.status_code == 8
    {
        return Some("rate_limited");
    }
    if is_system {
        Some("protocol")
    } else {
        Some("business")
    }
}

fn push_str_findings(
    ctx: &VuContext,
    field: impl Into<String>,
    raw: &str,
    extras: &HashMap<String, String>,
    findings: &mut Vec<(String, Vec<String>)>,
) {
    let missing = ctx.find_unresolved_in_str(raw, extras);
    if !missing.is_empty() {
        findings.push((field.into(), missing));
    }
}

fn push_sorted_map_findings(
    ctx: &VuContext,
    prefix: &str,
    map: &HashMap<String, String>,
    extras: &HashMap<String, String>,
    check_keys: bool,
    findings: &mut Vec<(String, Vec<String>)>,
) {
    let mut keys: Vec<&String> = map.keys().collect();
    keys.sort();
    for k in keys {
        if check_keys {
            push_str_findings(ctx, format!("{prefix}[{k}] (key)"), k, extras, findings);
        }
        if let Some(v) = map.get(k) {
            push_str_findings(ctx, format!("{prefix}.{k}"), v, extras, findings);
        }
    }
}

fn format_unresolved_findings(findings: &[(String, Vec<String>)]) -> String {
    let parts: Vec<String> = findings
        .iter()
        .map(|(field, tokens)| format!("{field} ({})", tokens.join(", ")))
        .collect();
    format!("{STRICT_UNRESOLVED_PREFIX}{}", parts.join(", "))
}

fn validate_step_strict_variables(
    step_def: &Step,
    resolved_protocol: &str,
    ctx: &VuContext,
) -> std::result::Result<(), String> {
    let empty_extras = HashMap::new();
    let mut findings = Vec::new();
    if kafka_observe::is_observe(step_def) {
        for rule in kafka_observe::rules(step_def).map_err(|e| e.to_string())? {
            push_str_findings(ctx, "observe.match", &rule, &empty_extras, &mut findings);
        }
    }

    for (field, opt) in [
        ("endpoint", step_def.endpoint.as_deref()),
        ("path", step_def.path.as_deref()),
        ("method", step_def.method.as_deref()),
        ("connection", step_def.connection.as_deref()),
        ("topic", step_def.topic.as_deref()),
        ("service", step_def.service.as_deref()),
        ("query", step_def.query.as_deref()),
        ("descriptor_set", step_def.descriptor_set.as_deref()),
    ] {
        if let Some(val) = opt {
            push_str_findings(ctx, field, val, &empty_extras, &mut findings);
        }
    }

    if let Some(headers) = &step_def.headers {
        push_sorted_map_findings(ctx, "headers", headers, &empty_extras, false, &mut findings);
    }
    if let Some(params) = &step_def.params {
        push_sorted_map_findings(ctx, "params", params, &empty_extras, true, &mut findings);
    }
    if let Some(metadata) = &step_def.metadata {
        push_sorted_map_findings(
            ctx,
            "metadata",
            metadata,
            &empty_extras,
            false,
            &mut findings,
        );
    }

    if let Some(body_yaml) = &step_def.body
        && let Ok(body_json) = serde_json::to_value(body_yaml)
    {
        findings.extend(ctx.find_unresolved_in_json(&body_json, "body", &empty_extras));
    }
    if let Some(msg_yaml) = &step_def.message
        && let Ok(msg_json) = serde_json::to_value(msg_yaml)
    {
        findings.extend(ctx.find_unresolved_in_json(&msg_json, "message", &empty_extras));
    }
    if let Some(cosmos) = &step_def.cosmos {
        for (field, opt) in [
            ("cosmos.operation", cosmos.operation.as_deref()),
            ("cosmos.database", cosmos.database.as_deref()),
            ("cosmos.container", cosmos.container.as_deref()),
            ("cosmos.id", cosmos.id.as_deref()),
            ("cosmos.query", cosmos.query.as_deref()),
            ("cosmos.if_match", cosmos.if_match.as_deref()),
            ("cosmos.if_none_match", cosmos.if_none_match.as_deref()),
            ("cosmos.session_token", cosmos.session_token.as_deref()),
            (
                "cosmos.continuation_token",
                cosmos.continuation_token.as_deref(),
            ),
            (
                "cosmos.filter_predicate",
                cosmos.filter_predicate.as_deref(),
            ),
        ] {
            if let Some(val) = opt {
                push_str_findings(ctx, field, val, &empty_extras, &mut findings);
            }
        }
        if let Some(pk) = &cosmos.partition_key
            && let Ok(pk_json) = serde_json::to_value(pk)
        {
            findings.extend(ctx.find_unresolved_in_json(
                &pk_json,
                "cosmos.partition_key",
                &empty_extras,
            ));
        }
        if let Some(item) = &cosmos.item
            && let Ok(item_json) = serde_json::to_value(item)
        {
            findings.extend(ctx.find_unresolved_in_json(&item_json, "cosmos.item", &empty_extras));
        }
        if let Some(params) = &cosmos.parameters
            && let Ok(params_json) = serde_json::to_value(params)
        {
            findings.extend(ctx.find_unresolved_in_json(
                &params_json,
                "cosmos.parameters",
                &empty_extras,
            ));
        }
    }
    if let Some(solr) = &step_def.solr {
        for (field, val) in [
            ("solr.operation", solr.operation.as_deref()),
            ("solr.collection", solr.collection.as_deref()),
            ("solr.handler", solr.handler.as_deref()),
            ("solr.q", solr.q.as_deref()),
            ("solr.sort", solr.sort.as_deref()),
            ("solr.cursor_mark", solr.cursor_mark.as_deref()),
            ("solr.def_type", solr.def_type.as_deref()),
            ("solr.qf", solr.qf.as_deref()),
            ("solr.xml", solr.xml.as_deref()),
            ("solr.id", solr.id.as_deref()),
            ("solr.id_field", solr.id_field.as_deref()),
            ("solr.delete_query", solr.delete_query.as_deref()),
        ] {
            if let Some(s) = val {
                push_str_findings(ctx, field.to_string(), s, &empty_extras, &mut findings);
            }
        }
        for (label, list_opt) in [
            ("solr.fq", solr.fq.as_deref()),
            ("solr.fl", solr.fl.as_deref()),
            ("solr.ids", solr.ids.as_deref()),
            ("solr.facet_fields", solr.facet_fields.as_deref()),
            ("solr.facet_queries", solr.facet_queries.as_deref()),
        ] {
            if let Some(list) = list_opt {
                for (idx, item) in list.iter().enumerate() {
                    push_str_findings(
                        ctx,
                        format!("{label}[{idx}]"),
                        item,
                        &empty_extras,
                        &mut findings,
                    );
                }
            }
        }
        if let Some(doc) = &solr.doc
            && let Ok(doc_json) = serde_json::to_value(doc)
        {
            findings.extend(ctx.find_unresolved_in_json(&doc_json, "solr.doc", &empty_extras));
        }
        if let Some(docs) = &solr.docs
            && let Ok(docs_json) = serde_json::to_value(docs)
        {
            findings.extend(ctx.find_unresolved_in_json(&docs_json, "solr.docs", &empty_extras));
        }
        if let Some(jf) = &solr.json_facet
            && let Ok(jf_json) = serde_json::to_value(jf)
        {
            findings.extend(ctx.find_unresolved_in_json(
                &jf_json,
                "solr.json_facet",
                &empty_extras,
            ));
        }
        for (label, map_opt) in [
            ("solr.set", solr.set.as_ref()),
            ("solr.add", solr.add.as_ref()),
            ("solr.add_distinct", solr.add_distinct.as_ref()),
            ("solr.inc", solr.inc.as_ref()),
            ("solr.remove", solr.remove.as_ref()),
        ] {
            if let Some(map) = map_opt
                && let Ok(map_json) = serde_json::to_value(map)
            {
                findings.extend(ctx.find_unresolved_in_json(&map_json, label, &empty_extras));
            }
        }
        if let Some(extra) = &solr.extra_params {
            for (k, v) in extra {
                push_str_findings(
                    ctx,
                    format!("solr.extra_params.{k}"),
                    v,
                    &empty_extras,
                    &mut findings,
                );
            }
        }
    }

    if let Some(proto_files) = &step_def.proto {
        for (idx, path) in proto_files.as_vec().iter().enumerate() {
            push_str_findings(
                ctx,
                format!("proto[{idx}]"),
                path,
                &empty_extras,
                &mut findings,
            );
        }
    }
    if let Some(includes) = &step_def.proto_includes {
        for (idx, dir) in includes.iter().enumerate() {
            push_str_findings(
                ctx,
                format!("proto_includes[{idx}]"),
                dir,
                &empty_extras,
                &mut findings,
            );
        }
    }

    if let Some(tls) = &step_def.tls {
        for (field, opt) in [
            ("tls.ca_cert", tls.ca_cert.as_deref()),
            ("tls.client_cert", tls.client_cert.as_deref()),
            ("tls.client_key", tls.client_key.as_deref()),
            ("tls.domain_name", tls.domain_name.as_deref()),
        ] {
            if let Some(val) = opt {
                push_str_findings(ctx, field, val, &empty_extras, &mut findings);
            }
        }
    }

    if let Some(ldap_cfg) = &step_def.ldap {
        for (field, opt) in [
            ("ldap.operation", ldap_cfg.operation.as_deref()),
            ("ldap.dn", ldap_cfg.dn.as_deref()),
            ("ldap.base_dn", ldap_cfg.base_dn.as_deref()),
            ("ldap.scope", ldap_cfg.scope.as_deref()),
            ("ldap.filter", ldap_cfg.filter.as_deref()),
            ("ldap.user_dn", ldap_cfg.user_dn.as_deref()),
            ("ldap.password", ldap_cfg.password.as_deref()),
            ("ldap.bind_dn", ldap_cfg.bind_dn.as_deref()),
            ("ldap.bind_password", ldap_cfg.bind_password.as_deref()),
            ("ldap.dn_attribute", ldap_cfg.dn_attribute.as_deref()),
        ] {
            if let Some(val) = opt {
                push_str_findings(ctx, field, val, &empty_extras, &mut findings);
            }
        }
        if let Some(attrs) = &ldap_cfg.attributes {
            match attrs {
                crate::dsl::dsl_parser::LdapAttributes::List(list) => {
                    for (idx, attr) in list.iter().enumerate() {
                        push_str_findings(
                            ctx,
                            format!("ldap.attributes[{idx}]"),
                            attr,
                            &empty_extras,
                            &mut findings,
                        );
                    }
                }
                crate::dsl::dsl_parser::LdapAttributes::Map(map) => {
                    if let Ok(json_map) = serde_json::to_value(map) {
                        findings.extend(ctx.find_unresolved_in_json(
                            &json_map,
                            "ldap.attributes",
                            &empty_extras,
                        ));
                    }
                }
            }
        }
        if let Some(entry) = &ldap_cfg.entry
            && let Ok(json_entry) = serde_json::to_value(entry)
        {
            findings.extend(ctx.find_unresolved_in_json(&json_entry, "ldap.entry", &empty_extras));
        }
        if let Some(mods) = &ldap_cfg.modifications {
            for (idx, m) in mods.iter().enumerate() {
                push_str_findings(
                    ctx,
                    format!("ldap.modifications[{idx}].attribute"),
                    &m.attribute,
                    &empty_extras,
                    &mut findings,
                );
                if let Some(val) = &m.value
                    && let Ok(json_val) = serde_json::to_value(val)
                {
                    findings.extend(ctx.find_unresolved_in_json(
                        &json_val,
                        &format!("ldap.modifications[{idx}].value"),
                        &empty_extras,
                    ));
                }
                if let Some(vals) = &m.values
                    && let Ok(json_vals) = serde_json::to_value(vals)
                {
                    findings.extend(ctx.find_unresolved_in_json(
                        &json_vals,
                        &format!("ldap.modifications[{idx}].values"),
                        &empty_extras,
                    ));
                }
            }
        }
    }

    if let Some(pg_cfg) = &step_def.postgres {
        if let Some(q) = pg_cfg.query.as_deref() {
            push_str_findings(ctx, "postgres.query", q, &empty_extras, &mut findings);
        }
        if let Some(params) = &pg_cfg.params
            && let Ok(json_params) = serde_json::to_value(params)
        {
            findings.extend(ctx.find_unresolved_in_json(
                &json_params,
                "postgres.params",
                &empty_extras,
            ));
        }
        if let Some(stmts) = &pg_cfg.statements {
            for (idx, stmt) in stmts.iter().enumerate() {
                push_str_findings(
                    ctx,
                    format!("postgres.statements[{idx}].query"),
                    &stmt.query,
                    &empty_extras,
                    &mut findings,
                );
                if let Some(params) = &stmt.params
                    && let Ok(json_params) = serde_json::to_value(params)
                {
                    findings.extend(ctx.find_unresolved_in_json(
                        &json_params,
                        &format!("postgres.statements[{idx}].params"),
                        &empty_extras,
                    ));
                }
            }
        }
    }

    if let Some(cql_cfg) = &step_def.cassandra {
        for (field, opt) in [
            ("cassandra.operation", cql_cfg.operation.as_deref()),
            ("cassandra.query", cql_cfg.query.as_deref()),
            ("cassandra.consistency", cql_cfg.consistency.as_deref()),
            (
                "cassandra.serial_consistency",
                cql_cfg.serial_consistency.as_deref(),
            ),
            ("cassandra.batch_type", cql_cfg.batch_type.as_deref()),
        ] {
            if let Some(val) = opt {
                push_str_findings(ctx, field, val, &empty_extras, &mut findings);
            }
        }
        if let Some(params) = &cql_cfg.params
            && let Ok(json_params) = serde_json::to_value(params)
        {
            findings.extend(ctx.find_unresolved_in_json(
                &json_params,
                "cassandra.params",
                &empty_extras,
            ));
        }
        if let Some(stmts) = &cql_cfg.statements {
            for (idx, stmt) in stmts.iter().enumerate() {
                push_str_findings(
                    ctx,
                    format!("cassandra.statements[{idx}].query"),
                    &stmt.query,
                    &empty_extras,
                    &mut findings,
                );
                if let Some(params) = &stmt.params
                    && let Ok(json_params) = serde_json::to_value(params)
                {
                    findings.extend(ctx.find_unresolved_in_json(
                        &json_params,
                        &format!("cassandra.statements[{idx}].params"),
                        &empty_extras,
                    ));
                }
            }
        }
    }

    if resolved_protocol == "grpc"
        && let Some(defaults) = &ctx.grpc_defaults
    {
        if step_def.endpoint.is_none()
            && step_def.connection.is_none()
            && let Some(ep) = defaults.endpoint.as_deref()
        {
            push_str_findings(
                ctx,
                "config.grpc.endpoint",
                ep,
                &empty_extras,
                &mut findings,
            );
        }
        if step_def.proto.is_none()
            && let Some(proto_files) = &defaults.proto
        {
            for (idx, path) in proto_files.as_vec().iter().enumerate() {
                push_str_findings(
                    ctx,
                    format!("config.grpc.proto[{idx}]"),
                    path,
                    &empty_extras,
                    &mut findings,
                );
            }
        }
        if step_def.proto_includes.is_none()
            && let Some(includes) = &defaults.proto_includes
        {
            for (idx, dir) in includes.iter().enumerate() {
                push_str_findings(
                    ctx,
                    format!("config.grpc.proto_includes[{idx}]"),
                    dir,
                    &empty_extras,
                    &mut findings,
                );
            }
        }
        if step_def.descriptor_set.is_none()
            && let Some(ds) = defaults.descriptor_set.as_deref()
        {
            push_str_findings(
                ctx,
                "config.grpc.descriptor_set",
                ds,
                &empty_extras,
                &mut findings,
            );
        }
        if let Some(meta) = &defaults.metadata {
            let mut keys: Vec<&String> = meta.keys().collect();
            keys.sort();
            for k in keys {
                let norm = k.trim().to_ascii_lowercase();
                let overridden = step_def
                    .metadata
                    .as_ref()
                    .is_some_and(|m| m.keys().any(|sk| sk.trim().to_ascii_lowercase() == norm))
                    || step_def
                        .headers
                        .as_ref()
                        .is_some_and(|h| h.keys().any(|sk| sk.trim().to_ascii_lowercase() == norm));
                if !overridden && let Some(v) = meta.get(k) {
                    push_str_findings(
                        ctx,
                        format!("config.grpc.metadata.{k}"),
                        v,
                        &empty_extras,
                        &mut findings,
                    );
                }
            }
        }
        if step_def.tls.is_none()
            && let Some(tls) = &defaults.tls
        {
            for (field, opt) in [
                ("config.grpc.tls.ca_cert", tls.ca_cert.as_deref()),
                ("config.grpc.tls.client_cert", tls.client_cert.as_deref()),
                ("config.grpc.tls.client_key", tls.client_key.as_deref()),
                ("config.grpc.tls.domain_name", tls.domain_name.as_deref()),
            ] {
                if let Some(val) = opt {
                    push_str_findings(ctx, field, val, &empty_extras, &mut findings);
                }
            }
        }
    }

    if resolved_protocol == "ldap"
        && let Some(defaults) = &ctx.ldap_defaults
    {
        if step_def.endpoint.is_none()
            && step_def.connection.is_none()
            && let Some(ep) = defaults.endpoint.as_deref()
        {
            push_str_findings(
                ctx,
                "config.ldap.endpoint",
                ep,
                &empty_extras,
                &mut findings,
            );
        }
        if step_def
            .ldap
            .as_ref()
            .and_then(|l| l.bind_dn.as_ref())
            .is_none()
            && let Some(bd) = defaults.bind_dn.as_deref()
        {
            push_str_findings(ctx, "config.ldap.bind_dn", bd, &empty_extras, &mut findings);
        }
        if step_def
            .ldap
            .as_ref()
            .and_then(|l| l.bind_password.as_ref())
            .is_none()
            && let Some(bp) = defaults.bind_password.as_deref()
        {
            push_str_findings(
                ctx,
                "config.ldap.bind_password",
                bp,
                &empty_extras,
                &mut findings,
            );
        }
        if step_def
            .ldap
            .as_ref()
            .and_then(|l| l.base_dn.as_ref())
            .is_none()
            && let Some(base) = defaults.base_dn.as_deref()
        {
            push_str_findings(
                ctx,
                "config.ldap.base_dn",
                base,
                &empty_extras,
                &mut findings,
            );
        }
    }

    if findings.is_empty() {
        Ok(())
    } else {
        Err(format_unresolved_findings(&findings))
    }
}

fn validate_mock_response_strict(
    resp: &MockResponse,
    prefix: &str,
    ctx: &VuContext,
    extras: &HashMap<String, String>,
) -> Result<()> {
    let mut findings = Vec::new();
    if let Some(lat) = resp.latency.as_deref() {
        push_str_findings(ctx, format!("{prefix}.latency"), lat, extras, &mut findings);
    }
    if let Some(delay) = resp.delay.as_deref() {
        push_str_findings(ctx, format!("{prefix}.delay"), delay, extras, &mut findings);
    }
    if let Some(hdrs) = &resp.headers {
        push_sorted_map_findings(
            ctx,
            &format!("{prefix}.headers"),
            hdrs,
            extras,
            false,
            &mut findings,
        );
    }
    if let Some(body_yaml) = &resp.body
        && let Ok(body_json) = serde_json::to_value(body_yaml)
    {
        findings.extend(ctx.find_unresolved_in_json(&body_json, &format!("{prefix}.body"), extras));
    }
    if let Some(msg_yaml) = &resp.message
        && let Ok(msg_json) = serde_json::to_value(msg_yaml)
    {
        findings.extend(ctx.find_unresolved_in_json(
            &msg_json,
            &format!("{prefix}.message"),
            extras,
        ));
    }
    if let Some(rows_yaml) = &resp.rows {
        for (idx, row) in rows_yaml.iter().enumerate() {
            if let Ok(row_json) = serde_json::to_value(row) {
                findings.extend(ctx.find_unresolved_in_json(
                    &row_json,
                    &format!("{prefix}.rows[{idx}]"),
                    extras,
                ));
            }
        }
    }
    if findings.is_empty() {
        Ok(())
    } else {
        Err(anyhow!("{}", format_unresolved_findings(&findings)))
    }
}

fn evaluate_track_metric(
    tm: &TrackMetric,
    response: &ProtocolResponse,
    response_ok: bool,
    request: &StepRequestTrace,
    ctx: &VuContext,
    step_succeeded: bool,
    strict_variables: bool,
) -> Result<Option<TrackedMetricSample>> {
    if strict_variables {
        let empty_extras = HashMap::new();
        let mut findings = Vec::new();
        push_str_findings(
            ctx,
            "track_metric.value",
            &tm.value,
            &empty_extras,
            &mut findings,
        );
        if let Some(dim_map) = &tm.dimensions {
            push_sorted_map_findings(
                ctx,
                "track_metric.dimensions",
                dim_map,
                &empty_extras,
                false,
                &mut findings,
            );
        }
        if !findings.is_empty() {
            return Err(anyhow!("{}", format_unresolved_findings(&findings)));
        }
    }
    let raw_expr = tm.value.trim();
    let normalized = raw_expr
        .replace("json.parse(response.body).", "json.")
        .replace("json.parse(response.body)", "response.body");

    let (value, is_boolean) = if is_boolean_metric_expr(&normalized) {
        let matched = ctx
            .evaluate_response_rule(&normalized, response, response_ok)
            .map(|outcome| outcome.passed)
            .map_err(|e| {
                anyhow!(
                    "track_metric '{}' invalid expression '{}': {}",
                    tm.name,
                    tm.value,
                    e
                )
            })?;
        (if matched { 1.0 } else { 0.0 }, true)
    } else {
        let resolved_opt = resolve_metric_expr(&normalized, response, response_ok, request, ctx);
        let Some(resolved) = resolved_opt else {
            if step_succeeded {
                return Err(anyhow!(
                    "track_metric '{}' value '{}' did not resolve",
                    tm.name,
                    tm.value
                ));
            }
            return Ok(None);
        };

        let trimmed = resolved.trim();
        if trimmed.eq_ignore_ascii_case("true") {
            (1.0, true)
        } else if trimmed.eq_ignore_ascii_case("false") {
            (0.0, true)
        } else if let Ok(num) = trimmed.parse::<f64>()
            && num.is_finite()
        {
            (num, false)
        } else {
            if step_succeeded {
                return Err(anyhow!(
                    "track_metric '{}' value '{}' resolved to non-numeric '{}'",
                    tm.name,
                    tm.value,
                    trimmed
                ));
            }
            return Ok(None);
        }
    };

    let mut dims = HashMap::new();
    if let Some(dim_map) = &tm.dimensions {
        for (dim_k, dim_expr) in dim_map {
            let resolved_dim = resolve_metric_expr(dim_expr, response, response_ok, request, ctx)
                .unwrap_or_default();
            dims.insert(dim_k.clone(), resolved_dim);
        }
    }
    let dims = redact_map(&dims);

    Ok(Some(TrackedMetricSample {
        name: tm.name.trim().to_string(),
        value,
        is_boolean,
        dimensions: dims,
    }))
}

fn resolve_metric_expr(
    expr: &str,
    response: &ProtocolResponse,
    response_ok: bool,
    request: &StepRequestTrace,
    ctx: &VuContext,
) -> Option<String> {
    let trimmed = expr.trim();
    if trimmed.contains("${") || trimmed.contains("$${") {
        let empty = HashMap::new();
        let (interpolated, unresolved) = ctx.interpolate_checked(trimmed, &empty);
        return unresolved.is_empty().then_some(interpolated);
    }

    if trimmed == "response.ok" {
        return Some(response_ok.to_string());
    }
    if trimmed == "response.latency_ms" || trimmed == "response.time" {
        return Some(response.latency_ms.to_string());
    }
    if trimmed == "response.status"
        || trimmed == "response.status_code"
        || trimmed == "response.body"
        || trimmed.starts_with("json.")
        || trimmed.starts_with("response.body.")
        || trimmed.starts_with("result.")
        || trimmed.starts_with("message.")
        || trimmed.starts_with("header.")
        || trimmed.starts_with("header[")
    {
        return response.extract(trimmed);
    }
    if let Some(req_path) = trimmed.strip_prefix("request.body.") {
        return request
            .body
            .as_ref()
            .and_then(|b| traverse_json_path(b, req_path));
    }
    if let Some(req_hdr) = trimmed.strip_prefix("request.headers.") {
        let target = req_hdr.to_ascii_lowercase();
        return request
            .headers
            .iter()
            .find(|(k, _)| k.to_ascii_lowercase() == target)
            .map(|(_, v)| v.clone());
    }
    if let Some(ctx_path) = trimmed
        .strip_prefix("$context.")
        .or_else(|| trimmed.strip_prefix("context."))
    {
        if let Some(direct) = ctx.variables.get(ctx_path) {
            return Some(direct.clone());
        }
        if let Some((root_key, sub_path)) = ctx_path.split_once('.')
            && let Some(raw_json) = ctx.variables.get(root_key)
            && let Ok(parsed) = serde_json::from_str::<serde_json::Value>(raw_json)
        {
            return traverse_json_path(&parsed, sub_path);
        }
        return None;
    }
    if let Some(direct) = ctx.variables.get(trimmed) {
        return Some(direct.clone());
    }

    Some(trimmed.to_string())
}

fn resolve_http_target_for_trace(step_def: &Step, ctx: &VuContext) -> Option<String> {
    if let Some(ep) = step_def.endpoint.as_deref() {
        return Some(ep.to_string());
    }
    let path = step_def.path.as_deref();
    if let Some(pm) = &ctx.pool_manager
        && let Ok(eff) = pm.resolve_step_profiles(step_def, &ctx.profile_defaults)
        && let Some(conn) = eff.connection
        && let Some(base) = conn.spec.base_url.as_deref()
    {
        return Some(join_base_url_and_path(base, path.unwrap_or("")));
    }
    path.map(str::to_string)
}

fn join_base_url_and_path(base: &str, path: &str) -> String {
    if path.starts_with("http://") || path.starts_with("https://") {
        return path.to_string();
    }
    let base_trimmed = base.trim_end_matches('/');
    let path_trimmed = path.trim();
    if path_trimmed.is_empty() {
        base_trimmed.to_string()
    } else if path_trimmed.starts_with('/') || path_trimmed.starts_with('?') {
        format!("{base_trimmed}{path_trimmed}")
    } else {
        format!("{base_trimmed}/{path_trimmed}")
    }
}

fn build_request_trace(
    step_def: &Step,
    protocol: &str,
    mocked: bool,
    ctx: &VuContext,
) -> StepRequestTrace {
    let target = if matches!(protocol, "kafka" | "eventhub")
        && let (Some(conn), Some(topic)) = (
            step_def
                .connection
                .as_deref()
                .or(step_def.endpoint.as_deref()),
            step_def.topic.as_deref(),
        ) {
        Some(format!(
            "{} (topic: {})",
            ctx.interpolate(conn),
            ctx.interpolate(topic)
        ))
    } else if matches!(protocol, "http" | "https") {
        let resolved_ep = resolve_http_target_for_trace(step_def, ctx);
        resolved_ep.map(|ep| build_url_with_params(&ep, step_def.params.as_ref(), ctx))
    } else if protocol == "grpc" {
        let ep = step_def
            .endpoint
            .as_deref()
            .or(step_def.connection.as_deref())
            .or_else(|| {
                ctx.grpc_defaults
                    .as_ref()
                    .and_then(|g| g.endpoint.as_deref())
            })
            .map(|s| ctx.interpolate(s));
        let svc = step_def.service.as_deref().map(|s| ctx.interpolate(s));
        match (ep, svc) {
            (Some(e), Some(s)) => Some(format!("{} ({})", e, s)),
            (Some(e), None) => Some(e),
            (None, Some(s)) => Some(s),
            (None, None) => None,
        }
    } else if protocol == "ldap" {
        let ep = step_def
            .endpoint
            .as_deref()
            .or(step_def.connection.as_deref())
            .or_else(|| {
                ctx.ldap_defaults
                    .as_ref()
                    .and_then(|l| l.endpoint.as_deref())
            })
            .map(|s| ctx.interpolate(s))
            .filter(|s| !s.trim().is_empty())
            .or_else(|| {
                let env_ep = crate::engine::ldap::LdapSettings::from_env().endpoint;
                if env_ep.trim().is_empty() {
                    None
                } else {
                    Some(env_ep)
                }
            });
        let op = step_def
            .ldap
            .as_ref()
            .and_then(|l| l.operation.as_deref())
            .or(step_def.method.as_deref())
            .map(|s| ctx.interpolate(s))
            .unwrap_or_else(|| "search".to_string());
        match ep {
            Some(e) => Some(format!("{} ({})", e, op)),
            None => Some(op),
        }
    } else if protocol == "cosmos" {
        let ep = step_def
            .connection
            .as_deref()
            .or(step_def.endpoint.as_deref())
            .or_else(|| {
                ctx.cosmos_defaults
                    .as_ref()
                    .and_then(|c| c.endpoint.as_deref())
            })
            .map(|s| crate::profiles::redact_text_secrets(&ctx.interpolate(s), &ctx.secret_values));
        let op = step_def
            .cosmos
            .as_ref()
            .and_then(|c| c.operation.as_deref())
            .or(step_def.method.as_deref())
            .map(|s| ctx.interpolate(s))
            .unwrap_or_else(|| "query_items".to_string());
        match ep {
            Some(e) => Some(format!("{} ({})", e, op)),
            None => Some(op),
        }
    } else if protocol == "solr" {
        let ep = step_def
            .connection
            .as_deref()
            .or(step_def.endpoint.as_deref())
            .or_else(|| {
                ctx.solr_defaults
                    .as_ref()
                    .and_then(|s| s.base_url.as_deref().or(s.endpoint.as_deref()))
            })
            .map(|s| crate::profiles::redact_text_secrets(&ctx.interpolate(s), &ctx.secret_values));
        let op = step_def
            .solr
            .as_ref()
            .and_then(|s| s.operation.as_deref())
            .or(step_def.method.as_deref())
            .map(|s| ctx.interpolate(s))
            .unwrap_or_else(|| "select".to_string());
        match ep {
            Some(e) => Some(format!("{} ({})", e, op)),
            None => Some(op),
        }
    } else {
        step_def
            .endpoint
            .as_deref()
            .or(step_def.connection.as_deref())
            .or(step_def.topic.as_deref())
            .map(|s| ctx.interpolate(s))
    };

    let mut interpolated_headers = HashMap::new();
    if protocol == "grpc"
        && let Some(default_meta) = ctx.grpc_defaults.as_ref().and_then(|g| g.metadata.as_ref())
    {
        for (k, v) in default_meta {
            interpolated_headers.insert(k.clone(), ctx.interpolate(v));
        }
    }
    if let Some(hdrs) = step_def.metadata.as_ref().or(step_def.headers.as_ref()) {
        for (k, v) in hdrs {
            interpolated_headers.insert(k.clone(), ctx.interpolate(v));
        }
    }
    let headers = redact_map(&interpolated_headers);

    let empty = HashMap::new();
    let body = if protocol == "ldap" {
        let ldap_cfg = step_def.ldap.as_ref();
        let mut obj = serde_json::Map::new();
        let op = ldap_cfg
            .and_then(|l| l.operation.as_deref())
            .or(step_def.method.as_deref())
            .map(|s| ctx.interpolate(s))
            .unwrap_or_else(|| "search".to_string());
        obj.insert("operation".to_string(), serde_json::Value::String(op));
        if let Some(base) = ldap_cfg.and_then(|l| l.base_dn.as_deref()).or_else(|| {
            ctx.ldap_defaults
                .as_ref()
                .and_then(|d| d.base_dn.as_deref())
        }) {
            obj.insert(
                "base_dn".to_string(),
                serde_json::Value::String(ctx.interpolate(base)),
            );
        }
        if let Some(scope) = ldap_cfg.and_then(|l| l.scope.as_deref()) {
            obj.insert(
                "scope".to_string(),
                serde_json::Value::String(ctx.interpolate(scope)),
            );
        }
        if let Some(filter) = ldap_cfg
            .and_then(|l| l.filter.as_deref())
            .or(step_def.query.as_deref())
        {
            obj.insert(
                "filter".to_string(),
                serde_json::Value::String(ctx.interpolate(filter)),
            );
        }
        if let Some(dn) = ldap_cfg.and_then(|l| l.dn.as_deref()) {
            obj.insert(
                "dn".to_string(),
                serde_json::Value::String(ctx.interpolate(dn)),
            );
        }
        if let Some(attrs) = ldap_cfg.and_then(|l| l.attributes.as_ref()) {
            match attrs {
                crate::dsl::dsl_parser::LdapAttributes::List(list) => {
                    let vals: Vec<serde_json::Value> = list
                        .iter()
                        .map(|a| serde_json::Value::String(ctx.interpolate(a)))
                        .collect();
                    obj.insert("attributes".to_string(), serde_json::Value::Array(vals));
                }
                crate::dsl::dsl_parser::LdapAttributes::Map(map) => {
                    if let Ok(mut json_val) = serde_json::to_value(map) {
                        json_val = ctx.interpolate_json_value(&json_val, &empty);
                        redact_json_value_and_text(&mut json_val, &ctx.secret_values);
                        obj.insert("attributes".to_string(), json_val);
                    }
                }
            }
        }
        if let Some(entry) = ldap_cfg.and_then(|l| l.entry.as_ref())
            && let Ok(mut json_val) = serde_json::to_value(entry)
        {
            json_val = ctx.interpolate_json_value(&json_val, &empty);
            redact_json_value_and_text(&mut json_val, &ctx.secret_values);
            obj.insert("entry".to_string(), json_val);
        }
        if let Some(mods) = ldap_cfg.and_then(|l| l.modifications.as_ref()) {
            let mut rendered_mods = Vec::with_capacity(mods.len());
            for m in mods {
                let attr_name = ctx.interpolate(&m.attribute);
                let sensitive = is_sensitive_key(&attr_name);
                let mut m_obj = serde_json::Map::new();
                m_obj.insert("op".to_string(), serde_json::Value::String(m.op.clone()));
                m_obj.insert(
                    "attribute".to_string(),
                    serde_json::Value::String(attr_name),
                );
                if let Some(val) = &m.value {
                    if sensitive {
                        m_obj.insert(
                            "value".to_string(),
                            serde_json::Value::String("[REDACTED]".to_string()),
                        );
                    } else if let Ok(jv) = serde_json::to_value(val) {
                        m_obj.insert("value".to_string(), ctx.interpolate_json_value(&jv, &empty));
                    }
                }
                if let Some(vals) = &m.values {
                    if sensitive {
                        m_obj.insert(
                            "values".to_string(),
                            serde_json::Value::String("[REDACTED]".to_string()),
                        );
                    } else if let Ok(jv) = serde_json::to_value(vals) {
                        m_obj.insert(
                            "values".to_string(),
                            ctx.interpolate_json_value(&jv, &empty),
                        );
                    }
                }
                rendered_mods.push(serde_json::Value::Object(m_obj));
            }
            obj.insert(
                "modifications".to_string(),
                serde_json::Value::Array(rendered_mods),
            );
        }
        if let Some(user_dn) = ldap_cfg.and_then(|l| l.user_dn.as_deref()) {
            obj.insert(
                "user_dn".to_string(),
                serde_json::Value::String(ctx.interpolate(user_dn)),
            );
        }
        if let Some(bind_dn) = ldap_cfg.and_then(|l| l.bind_dn.as_deref()).or_else(|| {
            ctx.ldap_defaults
                .as_ref()
                .and_then(|d| d.bind_dn.as_deref())
        }) {
            obj.insert(
                "bind_dn".to_string(),
                serde_json::Value::String(ctx.interpolate(bind_dn)),
            );
        }
        if ldap_cfg.and_then(|l| l.password.as_ref()).is_some() {
            obj.insert(
                "password".to_string(),
                serde_json::Value::String("[REDACTED]".to_string()),
            );
        }
        if ldap_cfg.and_then(|l| l.bind_password.as_ref()).is_some()
            || ctx
                .ldap_defaults
                .as_ref()
                .and_then(|d| d.bind_password.as_ref())
                .is_some()
        {
            obj.insert(
                "bind_password".to_string(),
                serde_json::Value::String("[REDACTED]".to_string()),
            );
        }
        Some(serde_json::Value::Object(obj))
    } else if protocol == "postgres"
        && let Some(pg_cfg) = &step_def.postgres
    {
        let mut obj = serde_json::Map::new();
        if let Some(op) = pg_cfg.operation.as_deref() {
            obj.insert(
                "operation".to_string(),
                serde_json::Value::String(ctx.interpolate(op)),
            );
        }
        if let Some(q) = pg_cfg.query.as_deref().or(step_def.query.as_deref()) {
            obj.insert(
                "query".to_string(),
                serde_json::Value::String(crate::profiles::redact_text_secrets(
                    &ctx.interpolate(q),
                    &ctx.secret_values,
                )),
            );
        }
        if let Some(params) = &pg_cfg.params
            && let Ok(mut json_params) = serde_json::to_value(params)
        {
            json_params = ctx.interpolate_json_value(&json_params, &empty);
            redact_json_value_and_text(&mut json_params, &ctx.secret_values);
            obj.insert("params".to_string(), json_params);
        }
        if let Some(stmts) = &pg_cfg.statements {
            let mut rendered = Vec::with_capacity(stmts.len());
            for s in stmts {
                let mut s_obj = serde_json::Map::new();
                s_obj.insert(
                    "query".to_string(),
                    serde_json::Value::String(crate::profiles::redact_text_secrets(
                        &ctx.interpolate(&s.query),
                        &ctx.secret_values,
                    )),
                );
                if let Some(params) = &s.params
                    && let Ok(mut jp) = serde_json::to_value(params)
                {
                    jp = ctx.interpolate_json_value(&jp, &empty);
                    redact_json_value_and_text(&mut jp, &ctx.secret_values);
                    s_obj.insert("params".to_string(), jp);
                }
                rendered.push(serde_json::Value::Object(s_obj));
            }
            obj.insert("statements".to_string(), serde_json::Value::Array(rendered));
        }
        Some(serde_json::Value::Object(obj))
    } else if protocol == "cassandra"
        && let Some(cql_cfg) = &step_def.cassandra
    {
        let mut obj = serde_json::Map::new();
        if let Some(op) = cql_cfg.operation.as_deref() {
            obj.insert(
                "operation".to_string(),
                serde_json::Value::String(ctx.interpolate(op)),
            );
        }
        if let Some(q) = cql_cfg.query.as_deref().or(step_def.query.as_deref()) {
            obj.insert(
                "query".to_string(),
                serde_json::Value::String(crate::profiles::redact_text_secrets(
                    &ctx.interpolate(q),
                    &ctx.secret_values,
                )),
            );
        }
        if let Some(params) = &cql_cfg.params
            && let Ok(mut json_params) = serde_json::to_value(params)
        {
            json_params = ctx.interpolate_json_value(&json_params, &empty);
            redact_json_value_and_text(&mut json_params, &ctx.secret_values);
            obj.insert("params".to_string(), json_params);
        }
        if let Some(stmts) = &cql_cfg.statements {
            let mut rendered = Vec::with_capacity(stmts.len());
            for s in stmts {
                let mut s_obj = serde_json::Map::new();
                s_obj.insert(
                    "query".to_string(),
                    serde_json::Value::String(crate::profiles::redact_text_secrets(
                        &ctx.interpolate(&s.query),
                        &ctx.secret_values,
                    )),
                );
                if let Some(params) = &s.params
                    && let Ok(mut jp) = serde_json::to_value(params)
                {
                    jp = ctx.interpolate_json_value(&jp, &empty);
                    redact_json_value_and_text(&mut jp, &ctx.secret_values);
                    s_obj.insert("params".to_string(), jp);
                }
                rendered.push(serde_json::Value::Object(s_obj));
            }
            obj.insert("statements".to_string(), serde_json::Value::Array(rendered));
        }
        Some(serde_json::Value::Object(obj))
    } else if let Some(body_yaml) = &step_def.body {
        serde_json::to_value(body_yaml)
            .ok()
            .map(|v| ctx.interpolate_json_value(&v, &empty))
    } else if let Some(query) = &step_def.query {
        Some(serde_json::Value::String(ctx.interpolate(query)))
    } else if let Some(script) = &step_def.script {
        Some(serde_json::Value::String(script.clone()))
    } else if let Some(msg_yaml) = &step_def.message {
        serde_json::to_value(msg_yaml)
            .ok()
            .map(|v| ctx.interpolate_json_value(&v, &empty))
    } else {
        None
    };

    StepRequestTrace {
        protocol: protocol.to_string(),
        mocked,
        method: step_def.method.clone(),
        target,
        headers,
        body,
    }
}

pub(crate) fn inline_step(inline: &crate::dsl::dsl_parser::InlineStepBody, name: String) -> Step {
    Step {
        name,
        protocol: inline.protocol.clone(),
        endpoint: inline.endpoint.clone(),
        path: inline.path.clone(),
        auth_profile: inline.auth_profile.clone(),
        tls_profile: inline.tls_profile.clone(),
        method: inline.method.clone(),
        headers: inline.headers.clone(),
        params: inline.params.clone(),
        body: inline.body.clone(),
        expected_status: inline.expected_status.clone(),
        expect_response: inline.expect_response,
        fail_on_http_error: inline.fail_on_http_error,
        isolated_client: inline.isolated_client,
        message: inline.message.clone(),
        service: inline.service.clone(),
        metadata: inline.metadata.clone(),
        proto: inline.proto.clone(),
        proto_includes: inline.proto_includes.clone(),
        descriptor_set: inline.descriptor_set.clone(),
        tls: inline.tls.clone(),
        ldap: inline.ldap.clone(),
        flight: inline.flight.clone(),
        cosmos: inline.cosmos.clone(),
        solr: inline.solr.clone(),
        postgres: inline.postgres.clone(),
        cassandra: inline.cassandra.clone(),
        connection: inline.connection.clone(),
        think_time: inline.think_time.clone(),
        ..Default::default()
    }
}

pub(crate) fn resolve_protocol_name<'a>(raw: &'a str, step: &Step) -> &'a str {
    if raw == "grpc.server_streaming" {
        return "grpc";
    }
    if raw == "flight_sql" {
        return "arrow_flight";
    }
    if matches!(raw, "cosmos_nosql" | "cosmosdb.nosql") {
        return "cosmos";
    }
    if matches!(raw, "solrcloud" | "apache_solr") {
        return "solr";
    }
    if raw == "ldaps" {
        return "ldap";
    }
    if raw == "cql" {
        return "cassandra";
    }
    if raw == "database"
        && let Some(conn) = step.connection.as_deref().or(step.endpoint.as_deref())
        && (conn.starts_with("postgres://") || conn.starts_with("postgresql://"))
    {
        return "postgres";
    }
    raw
}

fn compute_retry_delay(retry: &crate::dsl::dsl_parser::RetryConfig, attempt: u32) -> Duration {
    let base = retry
        .delay
        .as_deref()
        .and_then(parse_duration)
        .unwrap_or_else(|| Duration::from_millis(1000));
    let raw = match retry.backoff.as_deref().unwrap_or("constant") {
        "linear" => base.saturating_mul(attempt),
        "exponential" => {
            let mult = 2u32.saturating_pow(attempt.saturating_sub(1).min(10));
            base.saturating_mul(mult)
        }
        _ => base,
    };
    raw.min(Duration::from_secs(30))
}

fn sample_mock_latency(
    latency: &MockLatency,
    ctx: &VuContext,
    extras: &HashMap<String, String>,
) -> Duration {
    match latency {
        MockLatency::Fixed(fixed_str) => {
            let resolved = ctx.interpolate_with_extras(fixed_str, extras);
            parse_duration(&resolved).unwrap_or(Duration::ZERO)
        }
        MockLatency::Distribution(dist) => match dist.distribution.as_str() {
            "uniform" => {
                let min_ms = dist
                    .min
                    .as_deref()
                    .and_then(parse_duration)
                    .map(|d| d.as_millis() as f64)
                    .unwrap_or(0.0);
                let max_ms = dist
                    .max
                    .as_deref()
                    .and_then(parse_duration)
                    .map(|d| d.as_millis() as f64)
                    .unwrap_or(min_ms);
                let sampled = if max_ms > min_ms {
                    min_ms + rand::random::<f64>() * (max_ms - min_ms)
                } else {
                    min_ms
                };
                Duration::from_millis(sampled.max(0.0) as u64)
            }
            "normal" => {
                let mean_ms = dist
                    .mean
                    .as_deref()
                    .and_then(parse_duration)
                    .map(|d| d.as_millis() as f64)
                    .unwrap_or(0.0);
                let stddev_ms = dist
                    .stddev
                    .as_deref()
                    .and_then(parse_duration)
                    .map(|d| d.as_millis() as f64)
                    .unwrap_or(0.0);
                let u1 = rand::random::<f64>().max(f64::EPSILON);
                let u2 = rand::random::<f64>();
                let z = (-2.0 * u1.ln()).sqrt() * (2.0 * std::f64::consts::PI * u2).cos();
                let sampled = (mean_ms + z * stddev_ms).max(0.0);
                Duration::from_millis(sampled as u64)
            }
            _ => Duration::ZERO,
        },
    }
}

fn build_mock_protocol_response(
    resp: &MockResponse,
    ctx: &VuContext,
    extras: &HashMap<String, String>,
    latency_ms: u64,
) -> Result<ProtocolResponse> {
    let status_code = resp.status.unwrap_or(200);
    let mut headers = HashMap::new();
    if let Some(hdrs) = &resp.headers {
        for (k, v) in hdrs {
            headers.insert(k.clone(), ctx.interpolate_with_extras(v, extras));
        }
    }

    let body_json = if let Some(body_yaml) = &resp.body {
        let json_val = serde_json::to_value(body_yaml)?;
        Some(ctx.interpolate_json_value(&json_val, extras))
    } else if let Some(msg_yaml) = &resp.message {
        let json_val = serde_json::to_value(msg_yaml)?;
        Some(ctx.interpolate_json_value(&json_val, extras))
    } else if let Some(rows_yaml) = &resp.rows {
        let mut rows_json = Vec::with_capacity(rows_yaml.len());
        for row in rows_yaml {
            let json_val = serde_json::to_value(row)?;
            rows_json.push(ctx.interpolate_json_value(&json_val, extras));
        }
        Some(serde_json::json!({
            "row_count": rows_json.len(),
            "rows": rows_json
        }))
    } else {
        None
    };

    let body_text = body_json.as_ref().map(|v| match v {
        serde_json::Value::String(s) => s.clone(),
        other => other.to_string(),
    });

    Ok(ProtocolResponse {
        status_code,
        latency_ms,
        headers,
        body_json,
        body_text,
        meta: serde_json::Value::Null,
        body_bytes: None,
    })
}

fn flatten_json_into_extras(
    prefix: &str,
    val: &serde_json::Value,
    extras: &mut HashMap<String, String>,
) {
    match val {
        serde_json::Value::Object(map) => {
            for (k, v) in map {
                let key = format!("{}.{}", prefix, k);
                flatten_json_into_extras(&key, v, extras);
            }
        }
        serde_json::Value::Array(arr) => {
            for (i, v) in arr.iter().enumerate() {
                let key = format!("{}.{}", prefix, i);
                flatten_json_into_extras(&key, v, extras);
            }
        }
        serde_json::Value::String(s) => {
            extras.insert(prefix.to_string(), s.clone());
        }
        serde_json::Value::Null => {
            extras.insert(prefix.to_string(), String::new());
        }
        other => {
            extras.insert(prefix.to_string(), other.to_string());
        }
    }
}

#[derive(Default)]
struct RuleEvalSummary {
    validations: Vec<ValidationResult>,
    first_failed_rule: Option<String>,
    first_failed_target_path: Option<String>,
    first_failed_observed: Option<ResolvedLhs>,
    first_fatal_error: Option<String>,
    has_status_validation: bool,
}

fn evaluate_validation_rules(
    rules: &[String],
    response: &ProtocolResponse,
    response_ok: bool,
    ctx: &VuContext,
    strict_variables: bool,
    field_label: &str,
) -> RuleEvalSummary {
    let mut summary = RuleEvalSummary::default();
    let empty_extras = HashMap::new();

    for (idx, rule) in rules.iter().enumerate() {
        if rule_mentions_response_status(rule) {
            summary.has_status_validation = true;
        }
        let mut failed_outcome: Option<(Option<String>, Option<ResolvedLhs>)> = None;
        let passed = if strict_variables {
            let missing = ctx.find_unresolved_in_str(rule, &empty_extras);
            if !missing.is_empty() {
                if summary.first_fatal_error.is_none() {
                    summary.first_fatal_error = Some(format!(
                        "Unresolved variable(s) in strict mode: {}[{}] ({})",
                        field_label,
                        idx,
                        missing.join(", ")
                    ));
                }
                false
            } else {
                match ctx.evaluate_response_rule(rule, response, response_ok) {
                    Ok(outcome) => {
                        if !outcome.passed {
                            failed_outcome = Some((outcome.target_path, outcome.observed));
                        }
                        outcome.passed
                    }
                    Err(err) => {
                        if summary.first_fatal_error.is_none() {
                            summary.first_fatal_error =
                                Some(format!("Invalid validation expression '{}': {}", rule, err));
                        }
                        false
                    }
                }
            }
        } else {
            match ctx.evaluate_response_rule(rule, response, response_ok) {
                Ok(outcome) => {
                    if !outcome.passed {
                        failed_outcome = Some((outcome.target_path, outcome.observed));
                    }
                    outcome.passed
                }
                Err(err) => {
                    if summary.first_fatal_error.is_none() {
                        summary.first_fatal_error =
                            Some(format!("Invalid validation expression '{}': {}", rule, err));
                    }
                    false
                }
            }
        };
        if !passed && summary.first_failed_rule.is_none() {
            summary.first_failed_rule = Some(rule.clone());
            if let Some((path, obs)) = failed_outcome {
                summary.first_failed_target_path = path;
                summary.first_failed_observed = obs;
            }
        }
        summary.validations.push(ValidationResult {
            rule: rule.clone(),
            passed,
        });
    }

    summary
}

fn missing_expected_response(
    step: &Step,
    protocol: &str,
    mocked: bool,
    response: &ProtocolResponse,
) -> bool {
    step.expect_response == Some(true)
        && (protocol == "script"
            || (!mocked
                && matches!(protocol, "kafka" | "eventhub")
                && !kafka_observe::is_observe(step))
            || !response.has_payload())
}

fn compute_status_error(
    step_def: &Step,
    default_fail_on_http_error: bool,
    resolved_protocol_label: &str,
    status_code: u16,
    has_status_validation: bool,
    missing_response: bool,
) -> Option<String> {
    if missing_response {
        return Some("Expected a response payload, but none was received".to_string());
    }
    if let Some(expected) = &step_def.expected_status {
        if !expected.contains(status_code) {
            return Some(format!(
                "Unexpected status {}: expected {}",
                status_code, expected
            ));
        }
        return None;
    }

    let fail_on_http_error = step_def
        .fail_on_http_error
        .unwrap_or(default_fail_on_http_error);
    if fail_on_http_error && !has_status_validation {
        if resolved_protocol_label == "grpc" && status_code != 0 {
            return Some(format!("gRPC Error {}", status_code));
        }
        if resolved_protocol_label == "ldap" && status_code != 0 {
            return Some(format!("LDAP Error {}", status_code));
        }
        if !matches!(resolved_protocol_label, "grpc" | "ldap") && status_code >= 400 {
            return Some(format!("Protocol Error {}", status_code));
        }
    }
    None
}

fn parse_delay_duration_field(
    raw: &str,
    field: &str,
    ctx: &VuContext,
    strict_variables: bool,
    allow_zero: bool,
) -> Result<Duration> {
    let resolved = if strict_variables {
        ctx.try_interpolate(raw)
            .map_err(|e| anyhow!("Unresolved variable(s) in strict mode: {field} ({e})"))?
    } else {
        ctx.interpolate(raw)
    };
    let trimmed = resolved.trim();
    match parse_duration(trimmed) {
        Some(d) if allow_zero || !d.is_zero() => Ok(d),
        Some(_) => Err(anyhow!("{field} duration '{trimmed}' must be > 0")),
        None => Err(anyhow!("Invalid {field} duration '{trimmed}'")),
    }
}

fn resolve_delay_duration(
    delay_cfg: &DelayConfig,
    ctx: &VuContext,
    strict_variables: bool,
) -> Result<Duration> {
    match delay_cfg {
        DelayConfig::Duration(raw) => {
            parse_delay_duration_field(raw, "delay", ctx, strict_variables, true)
        }
        DelayConfig::Structured(cfg) => {
            let base = match (&cfg.duration, &cfg.min, &cfg.max) {
                (Some(raw), None, None) => {
                    parse_delay_duration_field(raw, "delay.duration", ctx, strict_variables, true)?
                }
                (None, Some(min_raw), Some(max_raw)) => {
                    let lo = parse_delay_duration_field(
                        min_raw,
                        "delay.min",
                        ctx,
                        strict_variables,
                        false,
                    )?;
                    let hi = parse_delay_duration_field(
                        max_raw,
                        "delay.max",
                        ctx,
                        strict_variables,
                        false,
                    )?;
                    if hi < lo {
                        return Err(anyhow!(
                            "delay.max ({:?}) must be >= delay.min ({:?})",
                            hi,
                            lo
                        ));
                    }
                    let lo_ms = lo.as_millis() as f64;
                    let hi_ms = hi.as_millis() as f64;
                    let sampled = lo_ms + rand::random::<f64>() * (hi_ms - lo_ms);
                    Duration::from_millis(sampled.round() as u64)
                }
                _ => return Err(anyhow!("Invalid structured delay configuration")),
            };

            if let Some(jitter) = cfg.jitter
                && !base.is_zero()
                && jitter > 0.0
            {
                let factor = 1.0 + rand::random::<f64>() * jitter.clamp(0.0, 1.0);
                return Ok(Duration::from_millis(
                    ((base.as_millis() as f64) * factor).round() as u64,
                ));
            }
            Ok(base)
        }
    }
}

pub(crate) fn compute_poll_sleep(
    base: Duration,
    attempt: u32,
    backoff: &str,
    max_interval: Duration,
    jitter: f64,
) -> Duration {
    let scaled = match backoff.trim().to_ascii_lowercase().as_str() {
        "linear" => base.saturating_mul(attempt.max(1)),
        "exponential" => {
            let mult = 2u32.saturating_pow(attempt.saturating_sub(1).min(10));
            base.saturating_mul(mult)
        }
        _ => base,
    };
    let capped = scaled.min(max_interval);
    if jitter > 0.0 && jitter.is_finite() {
        let factor = 1.0 + rand::random::<f64>() * jitter.clamp(0.0, 1.0);
        let with_jitter = Duration::from_millis(((capped.as_millis() as f64) * factor) as u64);
        with_jitter.min(max_interval)
    } else {
        capped
    }
}

fn is_sensitive_poll_path(path: Option<&str>) -> bool {
    path.is_some_and(|p| {
        p.split(['.', '[', ']', '\'', '"'])
            .filter(|seg| !seg.is_empty())
            .any(is_sensitive_key)
    })
}

fn scrub_poll_diagnostic(ctx: &VuContext, diag: &mut PollTimeoutDiagnostic) {
    diag.failed_assertion = redact_text_secrets(&diag.failed_assertion, &ctx.secret_values);
    if let Some(val) = &mut diag.last_observed_value {
        *val = redact_text_secrets(val, &ctx.secret_values);
    }
    if let Some(err) = &mut diag.last_error {
        *err = redact_text_secrets(err, &ctx.secret_values);
    }
}

fn format_poll_exhausted_reason(diag: &PollTimeoutDiagnostic) -> String {
    let limit_desc = match diag.terminated_by {
        PollTerminationLimit::MaxAttempts => format!("max_attempts={}", diag.max_attempts),
        PollTerminationLimit::WithinTimeout => format!("within={}", diag.within),
        PollTerminationLimit::MaxAttemptsAndWithinTimeout => {
            format!(
                "max_attempts={} and within={}",
                diag.max_attempts, diag.within
            )
        }
        PollTerminationLimit::RunDeadline => "run_deadline".to_string(),
        PollTerminationLimit::Cancelled => "cancelled".to_string(),
    };

    let target_label = diag
        .target_path
        .as_deref()
        .map(|p| format!(" for '{p}'"))
        .unwrap_or_default();

    let observed_desc = match diag.observed_state {
        PollObservedState::Value => {
            let val = diag.last_observed_value.as_deref().unwrap_or("");
            format!("last observed value{target_label}: \"{val}\"")
        }
        PollObservedState::Null => {
            format!("last observed value{target_label}: JSON null")
        }
        PollObservedState::Missing => {
            format!("last observed value{target_label}: missing")
        }
        PollObservedState::NoResponse => match diag.last_error.as_deref() {
            Some(err) if !err.is_empty() => format!("no response received ({err})"),
            _ => "no response received".to_string(),
        },
    };

    if diag.failed_assertion.is_empty() {
        format!(
            "Poll exhausted after {} attempt(s) in {}ms on step '{}' (limit: {}; within={}, max_attempts={}): {}",
            diag.attempts,
            diag.elapsed_ms,
            diag.step_name,
            limit_desc,
            diag.within,
            diag.max_attempts,
            observed_desc,
        )
    } else {
        format!(
            "Poll exhausted after {} attempt(s) in {}ms on step '{}' (limit: {}; within={}, max_attempts={}): poll.until '{}' failed; {}",
            diag.attempts,
            diag.elapsed_ms,
            diag.step_name,
            limit_desc,
            diag.within,
            diag.max_attempts,
            diag.failed_assertion,
            observed_desc,
        )
    }
}

fn sanitize_trace_and_status(
    ctx: &VuContext,
    status: &mut StepStatus,
    request: &mut Option<StepRequestTrace>,
    response: &mut Option<StepResponseTrace>,
    validations: &mut [ValidationResult],
    poll_diagnostics: Option<&mut PollTimeoutDiagnostic>,
) {
    if let StepStatus::Failed(reason) = status {
        *reason = redact_text_secrets(reason, &ctx.secret_values);
    }
    for v in validations {
        // Avoid generic key=value regex on DSL rule expressions (e.g. `json.token == "ok"`).
        let scrubbed = scrub_secret_substrings(&v.rule, &ctx.secret_values);
        let scrubbed = redact_url_credentials(&scrubbed);
        v.rule = redact_bearer_and_basic(&scrubbed);
    }
    if let Some(diag) = poll_diagnostics {
        scrub_poll_diagnostic(ctx, diag);
    }
    if let Some(req) = request {
        if let Some(target) = &mut req.target {
            *target = redact_text_secrets(target, &ctx.secret_values);
        }
        for (k, v) in req.headers.iter_mut() {
            if is_sensitive_key(k) {
                *v = "[REDACTED]".to_string();
            } else {
                *v = redact_text_secrets(v, &ctx.secret_values);
            }
        }
        if let Some(body) = &mut req.body {
            redact_json_value_and_text(body, &ctx.secret_values);
        }
    }
    if let Some(resp) = response {
        for (k, v) in resp.headers.iter_mut() {
            if is_sensitive_key(k) {
                *v = "[REDACTED]".to_string();
            } else {
                *v = redact_text_secrets(v, &ctx.secret_values);
            }
        }
        if let Some(body) = &mut resp.body {
            redact_json_value_and_text(body, &ctx.secret_values);
        }
    }
}

fn infer_step_protocol<'a>(task: &'a ExecutionTask, request_protocol: Option<&'a str>) -> &'a str {
    if let Some(proto) = request_protocol.or(task.step_definition.protocol.as_deref()) {
        return proto;
    }
    if task.step_definition.delay.is_some() {
        "delay"
    } else if task.step_definition.poll.is_some() {
        "poll"
    } else if task.step_definition.parallel.is_some() {
        "parallel"
    } else if task.step_definition.script.is_some() {
        "script"
    } else {
        "http"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_compute_poll_sleep_backoff_cap_and_jitter() {
        let base = Duration::from_millis(100);
        let cap = Duration::from_millis(500);

        assert_eq!(
            compute_poll_sleep(base, 3, "constant", cap, 0.0),
            Duration::from_millis(100)
        );
        assert_eq!(
            compute_poll_sleep(base, 3, "linear", cap, 0.0),
            Duration::from_millis(300)
        );
        assert_eq!(
            compute_poll_sleep(base, 4, "exponential", cap, 0.0),
            Duration::from_millis(500)
        );
        let with_jitter = compute_poll_sleep(Duration::from_millis(200), 1, "constant", cap, 0.5);
        assert!(with_jitter >= Duration::from_millis(200) && with_jitter <= cap);
    }
}
