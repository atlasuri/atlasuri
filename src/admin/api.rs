use crate::admin::server::{AppState, estimated_plan_duration, sync_concurrency_limits_from_store};
use crate::cluster::manager_grpc::enqueue_distributed_run_with_feed_store;
use crate::dsl::dsl_parser::TestPlan;
use crate::dsl::globals::inspect_yaml_header;
use crate::engine::compiler::{
    Compiler, scrub_plan_for_storage, validate_profile_references_with_vars,
};
use crate::engine::config::{
    DEFAULT_DB_MAX_CONNECTIONS, DEFAULT_SQLITE_MAX_CONNECTIONS, LiveStatsInterval,
    MAX_DB_MAX_CONNECTIONS_CAP, validate_concurrency_limits, validate_db_max_connections,
};
use crate::engine::manager::RunManager;
use crate::engine::state::{RunOperationalStats, RunState, StepResult};
use crate::engine::storage::{ControlPlaneStore, SqlStore, StorageBackendKind};
use crate::metrics::{
    AiSettingsError, CompareError, CompareRequest, RunSummary, UpdateAiProviderSettingsRequest,
    build_live_summary_from_store, compare_targets, load_ai_provider_settings,
    render_comparison_markdown, resolve_ai_provider_candidate, save_ai_provider_settings,
    summarize_results_with_meta, test_ai_provider_connection,
};
use crate::profiles::{
    AuthProfile, CompositeSecretResolver, ConnectionProfile, ProfileError, ProfileKind,
    ProfileRegistry, TlsProfile, VariableProfile, VariableYamlObject, normalize_env,
};
use actix_web::{
    HttpResponse, Responder, delete, get,
    http::{StatusCode, header},
    post, put, web,
};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use tracing::error;

#[derive(Deserialize)]
pub struct RunRequest {
    pub yaml_content: String,
    #[serde(default)]
    pub strict_variables: Option<bool>,
    #[serde(default)]
    pub env: Option<String>,
}

#[derive(Serialize)]
pub struct RunResponse {
    pub run_id: String,
    pub namespace: String,
    pub status: String,
    pub warnings: Vec<crate::engine::state::PlanWarning>,
}

/// Optional execution configuration overrides accepted by replay endpoints.
#[derive(Debug, Deserialize, Default, Clone)]
pub struct ReplayConfigOverrides {
    #[serde(default)]
    pub virtual_users: Option<u32>,
    #[serde(default)]
    pub mock_strategy: Option<String>,
    #[serde(default)]
    pub trace_mode: Option<String>,
    #[serde(default)]
    pub strict_variables: Option<bool>,
    #[serde(default)]
    pub fail_on_http_error: Option<bool>,
    #[serde(default)]
    pub timeout_ms: Option<u64>,
    #[serde(default)]
    pub step_timeout_ms: Option<u64>,
    #[serde(default)]
    pub env: Option<String>,
}

/// Request payload for single-run replay.
#[derive(Debug, Deserialize, Default)]
pub struct ReplayRequest {
    #[serde(default)]
    pub config: Option<ReplayConfigOverrides>,
    #[serde(default)]
    pub variables: Option<HashMap<String, String>>,
    #[serde(default)]
    pub request_bodies: HashMap<String, crate::engine::request_overrides::RequestBodyOverride>,
    #[serde(default)]
    pub requests: HashMap<String, crate::engine::request_overrides::HttpRequestOverride>,
}

/// Response payload returned when a single run replay is accepted.
#[derive(Debug, Serialize)]
pub struct ReplayRunResponse {
    pub run_id: String,
    pub replayed_from_run_id: String,
    pub namespace: String,
    pub status: String,
}

/// Request payload for batch run replay.
#[derive(Debug, Deserialize)]
pub struct BatchReplayRequest {
    pub run_ids: Vec<String>,
    #[serde(default)]
    pub config: Option<ReplayConfigOverrides>,
    #[serde(default)]
    pub variables: Option<HashMap<String, String>>,
}

/// Per-run outcome inside a batch replay response.
#[derive(Debug, Serialize)]
pub struct BatchReplayItemResult {
    pub source_run_id: String,
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replayed_from_run_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    pub http_status: u16,
}

/// Aggregated outcome for a batch replay request.
#[derive(Debug, Serialize)]
pub struct BatchReplayResponse {
    pub total: usize,
    pub succeeded: usize,
    pub failed: usize,
    pub results: Vec<BatchReplayItemResult>,
}

struct ReplayError {
    status: StatusCode,
    code: &'static str,
    message: String,
    retry_after_secs: Option<u64>,
    details: Option<serde_json::Value>,
}

impl ReplayError {
    fn new(status: StatusCode, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status,
            code,
            message: message.into(),
            retry_after_secs: None,
            details: None,
        }
    }

    fn to_http_response(&self, source_run_id: &str) -> HttpResponse {
        let mut payload = serde_json::json!({
            "error": self.message,
            "code": self.code,
            "run_id": source_run_id,
        });
        if let (Some(extra), Some(obj)) = (
            self.details.as_ref().and_then(|v| v.as_object()),
            payload.as_object_mut(),
        ) {
            for (k, v) in extra {
                obj.insert(k.clone(), v.clone());
            }
        }
        let mut builder = HttpResponse::build(self.status);
        if let Some(secs) = self.retry_after_secs {
            builder.insert_header((header::RETRY_AFTER, secs.to_string()));
        }
        builder.json(payload)
    }
}

fn validate_config_overrides(cfg: &ReplayConfigOverrides) -> Result<(), String> {
    if cfg.virtual_users == Some(0) {
        return Err("config.virtual_users must be >= 1".to_string());
    }
    if let Some(strategy) = &cfg.mock_strategy
        && !matches!(strategy.as_str(), "auto" | "disabled" | "required")
    {
        return Err(format!(
            "Invalid config.mock_strategy '{}': expected 'auto', 'disabled', or 'required'",
            strategy
        ));
    }
    if let Some(mode) = &cfg.trace_mode
        && !matches!(mode.as_str(), "full" | "failures_only" | "off")
    {
        return Err(format!(
            "Invalid config.trace_mode '{}': expected 'full', 'failures_only', or 'off'",
            mode
        ));
    }
    if cfg.timeout_ms == Some(0) {
        return Err("config.timeout_ms must be >= 1".to_string());
    }
    if cfg.step_timeout_ms == Some(0) {
        return Err("config.step_timeout_ms must be >= 1".to_string());
    }
    Ok(())
}

#[post("/api/v1/tests/run")]
async fn submit_run(data: web::Data<AppState>, req: web::Json<RunRequest>) -> impl Responder {
    let profile_registry = Arc::new(ProfileRegistry::new(Some(Arc::clone(&data.profiles)), None));
    let header = match inspect_yaml_header(&req.yaml_content) {
        Ok(h) => h,
        Err(e) => return HttpResponse::BadRequest().body(format!("Invalid YAML: {}", e)),
    };
    let effective_env = normalize_env(
        req.env
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or(header.env.as_deref()),
    );
    let resolver = CompositeSecretResolver::with_defaults();
    let resolved_vars = match profile_registry
        .resolve_variables(&effective_env, header.test_namespace.as_deref(), &resolver)
        .await
    {
        Ok(v) => v,
        Err(e) => {
            return HttpResponse::BadRequest()
                .body(format!("Global variable resolution failed: {}", e));
        }
    };

    // 1. Parse YAML with resolved global variables
    let test_plan = match TestPlan::from_yaml_str_with_globals(
        &req.yaml_content,
        &resolved_vars,
        req.strict_variables,
    ) {
        Ok(plan) => plan,
        Err(e) => return HttpResponse::BadRequest().body(format!("Invalid YAML: {}", e)),
    };

    // 2. Compile to ExecutionPlan
    let mut exec_plan = match Compiler::compile(&test_plan) {
        Ok(plan) => plan,
        Err(e) => return HttpResponse::BadRequest().body(format!("Compilation failed: {}", e)),
    };
    if let Some(strict) = req.strict_variables {
        exec_plan.config.strict_variables = strict;
    }
    exec_plan.config.env = effective_env;

    if let Err(e) =
        validate_profile_references_with_vars(&exec_plan, &profile_registry, Some(&resolved_vars))
    {
        return HttpResponse::UnprocessableEntity().json(serde_json::json!({
            "error": format!("Invalid profile reference: {}", e),
            "code": "invalid_profile_reference"
        }));
    }

    // 3. Enforce concurrency and active VU limits
    let permit = match data.limiter.try_acquire_with_hint(
        exec_plan.config.virtual_users,
        Some(estimated_plan_duration(&exec_plan)),
    ) {
        Ok(permit) => permit,
        Err(limit_err) => {
            return HttpResponse::TooManyRequests()
                .insert_header((header::RETRY_AFTER, limit_err.retry_after_secs.to_string()))
                .json(limit_err.to_error_json());
        }
    };

    let run_id = exec_plan.run_id.clone();
    let namespace = exec_plan.namespace.clone();
    let warnings = exec_plan.warnings.clone();

    let storage_plan = scrub_plan_for_storage(&exec_plan, &resolved_vars.secret_values);
    let plan_json = match serde_json::to_string(&storage_plan) {
        Ok(json) => json,
        Err(e) => {
            return HttpResponse::InternalServerError()
                .body(format!("Plan serialization error: {}", e));
        }
    };

    // 4. Route either to cluster FIFO queue (server mode) or in-process RunManager (unit test mock mode)
    if data.distributed_dispatch {
        drop(permit);
        if let Err(e) = enqueue_distributed_run_with_feed_store(
            &data.store,
            &data.feed_store,
            &exec_plan,
            &resolved_vars,
            &req.yaml_content,
            chrono::Utc::now(),
        )
        .await
        {
            return HttpResponse::InternalServerError()
                .body(format!("Failed to queue distributed run: {e:#}"));
        }
        return HttpResponse::Accepted().json(RunResponse {
            run_id,
            namespace,
            status: "Queued".to_string(),
            warnings,
        });
    }

    // Store scrubbed plan & raw source YAML (raw YAML preserves {{var}} for replay)
    if let Err(e) = data.store.store_run(&run_id, &plan_json) {
        return HttpResponse::InternalServerError().body(format!("Storage error: {}", e));
    }
    let scrubbed_yaml = crate::engine::context::scrub_secret_substrings(
        &req.yaml_content,
        &resolved_vars.secret_values,
    );
    if let Err(e) = data.store.store_run_yaml(&run_id, &scrubbed_yaml) {
        return HttpResponse::InternalServerError().body(format!("Storage error: {}", e));
    }

    // Mark as Submitted
    let submitted_state = match serde_json::to_string(&RunState::Submitted) {
        Ok(s) => s,
        Err(e) => {
            return HttpResponse::InternalServerError()
                .body(format!("State serialization error: {}", e));
        }
    };
    if let Err(e) = data.store.set_run_state(&run_id, &submitted_state) {
        return HttpResponse::InternalServerError().body(format!("Storage error: {}", e));
    }

    // 5. Spawn background manager on multi-threaded runtime holding the RAII RunPermit
    let store_clone = data.store.clone();
    let prom_clone = data.prometheus.clone();
    let live_reg_clone = Arc::clone(&data.live_registry);
    let live_interval = data.live_stats_interval;
    let run_id_clone = run_id.clone();
    let resolved_arc = Arc::new(resolved_vars);
    data.run_runtime_handle().spawn(async move {
        let _permit = permit;
        let manager = RunManager::new(exec_plan, store_clone)
            .with_profiles(profile_registry)
            .with_resolved_variables(resolved_arc)
            .with_prometheus(prom_clone)
            .with_live_registry(live_reg_clone)
            .with_live_stats_interval(live_interval);
        if let Err(e) = manager.execute().await {
            error!(run_id = %run_id_clone, error = %format!("{e:#}"), "run manager failed");
        }
    });

    HttpResponse::Accepted().json(RunResponse {
        run_id,
        namespace,
        status: "Submitted".to_string(),
        warnings,
    })
}

#[derive(Deserialize)]
struct ValidateRequest {
    yaml_content: String,
    #[serde(default)]
    probe: bool,
    #[serde(default)]
    probe_timeout: Option<String>,
    #[serde(default)]
    env: Option<String>,
    #[serde(default)]
    strict_variables: Option<bool>,
}

#[post("/api/v1/tests/validate")]
async fn validate_test_plan(
    data: web::Data<AppState>,
    req: web::Json<ValidateRequest>,
) -> impl Responder {
    let registry = ProfileRegistry::new(Some(Arc::clone(&data.profiles)), None);
    HttpResponse::Ok().json(
        crate::engine::probe::validate_plan(
            &req.yaml_content,
            req.env.as_deref(),
            &registry,
            req.strict_variables,
            req.probe,
            req.probe_timeout.as_deref(),
        )
        .await,
    )
}

#[derive(Debug, Deserialize, Default)]
struct ListRunsQuery {
    #[serde(default)]
    limit: Option<usize>,
    #[serde(default)]
    offset: Option<usize>,
    #[serde(default)]
    namespace: Option<String>,
    #[serde(default)]
    state: Option<String>,
    #[serde(default)]
    env: Option<String>,
    #[serde(default)]
    test_case_id: Option<String>,
    #[serde(default)]
    suite_run_id: Option<String>,
    #[serde(default)]
    schedule_id: Option<String>,
}

#[get("/api/v1/tests/runs")]
async fn list_runs(data: web::Data<AppState>, query: web::Query<ListRunsQuery>) -> impl Responder {
    let q = query.into_inner();
    let has_pagination_or_filter = q.limit.is_some()
        || q.offset.is_some()
        || q.namespace.is_some()
        || q.state.is_some()
        || q.env.is_some()
        || q.test_case_id.is_some()
        || q.suite_run_id.is_some()
        || q.schedule_id.is_some();

    if !has_pagination_or_filter {
        return match data.store.list_runs() {
            Ok(runs) => HttpResponse::Ok().json(runs),
            Err(e) => {
                HttpResponse::InternalServerError().body(format!("Error listing runs: {}", e))
            }
        };
    }

    let filter = crate::engine::storage::RunListFilter {
        limit: q.limit,
        offset: q.offset,
        namespace: q.namespace,
        state: q.state,
        env: q.env,
        test_case_id: q.test_case_id,
        suite_run_id: q.suite_run_id,
        schedule_id: q.schedule_id,
    };
    match data.store.list_runs_paginated(&filter) {
        Ok(page) => HttpResponse::Ok().json(page),
        Err(e) => HttpResponse::InternalServerError().body(format!("Error listing runs: {}", e)),
    }
}

#[derive(Debug, Deserialize, Default)]
struct PruneRetentionRequest {
    #[serde(default)]
    ttl_secs: Option<u64>,
    #[serde(default)]
    max_runs: Option<usize>,
}

#[post("/api/v1/admin/retention/prune")]
async fn prune_retention(data: web::Data<AppState>, body: web::Bytes) -> impl Responder {
    let req: PruneRetentionRequest = if body.is_empty() {
        PruneRetentionRequest::default()
    } else {
        match serde_json::from_slice(&body) {
            Ok(v) => v,
            Err(e) => {
                return HttpResponse::BadRequest().json(serde_json::json!({
                    "error": format!("Invalid retention prune JSON: {}", e),
                    "code": "invalid_request"
                }));
            }
        }
    };

    let ttl = match req.ttl_secs {
        Some(0) => None,
        Some(secs) => Some(std::time::Duration::from_secs(secs)),
        None => data.retention_ttl,
    };
    let max_runs = req.max_runs.or(data.retention_max_runs);

    match data.store.prune_runs(ttl, max_runs, chrono::Utc::now()) {
        Ok(report) => {
            data.prometheus.add_retention_pruned(report.deleted as u64);
            if let Ok(remaining) = data.store.list_runs() {
                data.prometheus.set_sled_runs_stored(remaining.len() as u64);
            }
            HttpResponse::Ok().json(report)
        }
        Err(e) => HttpResponse::InternalServerError().json(serde_json::json!({
            "error": format!("Retention prune failed: {}", e),
            "code": "retention_error"
        })),
    }
}

#[derive(Debug, Deserialize, Default)]
pub struct UpdateConcurrencyLimitsRequest {
    #[serde(default)]
    pub max_concurrent_runs: Option<usize>,
    #[serde(default)]
    pub max_active_vus: Option<u32>,
}

#[get("/api/v1/admin/settings/concurrency")]
async fn get_concurrency_settings(data: web::Data<AppState>) -> impl Responder {
    if let Err(e) = sync_concurrency_limits_from_store(&data.store, &data.limiter).await {
        tracing::warn!("failed syncing concurrency_limits on GET: {e}");
    }
    HttpResponse::Ok().json(data.limiter.snapshot())
}

#[put("/api/v1/admin/settings/concurrency")]
async fn update_concurrency_settings(
    data: web::Data<AppState>,
    req: web::Json<UpdateConcurrencyLimitsRequest>,
) -> impl Responder {
    let payload = req.into_inner();
    if payload.max_concurrent_runs.is_none() && payload.max_active_vus.is_none() {
        return HttpResponse::BadRequest().json(serde_json::json!({
            "error": "Provide at least one of 'max_concurrent_runs' or 'max_active_vus'",
            "code": "invalid_concurrency_limits"
        }));
    }
    let next_runs = payload
        .max_concurrent_runs
        .unwrap_or_else(|| data.limiter.max_concurrent_runs());
    let next_vus = payload
        .max_active_vus
        .unwrap_or_else(|| data.limiter.max_active_vus());

    if let Err(msg) = validate_concurrency_limits(next_runs, next_vus) {
        return HttpResponse::BadRequest().json(serde_json::json!({
            "error": msg,
            "code": "invalid_concurrency_limits"
        }));
    }

    let now = chrono::Utc::now();
    let saved = match data
        .store
        .set_concurrency_limits_async(next_runs, next_vus, now)
        .await
    {
        Ok(rec) => rec,
        Err(e) => {
            error!("failed persisting concurrency_limits to SQL store: {e}");
            return HttpResponse::ServiceUnavailable().json(serde_json::json!({
                "error": format!("Failed to persist concurrency limits: {e}"),
                "code": "settings_store_unavailable"
            }));
        }
    };

    if let Err(msg) = data.limiter.update_limits(
        saved.max_concurrent_runs,
        saved.max_active_vus,
        Some(saved.updated_at),
        "runtime",
    ) {
        return HttpResponse::BadRequest().json(serde_json::json!({
            "error": msg,
            "code": "invalid_concurrency_limits"
        }));
    }

    HttpResponse::Ok().json(data.limiter.snapshot())
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StoragePoolSettingsSnapshot {
    pub backend: String,
    pub active_max_connections: u32,
    pub configured_max_connections: u32,
    pub default_max_connections: u32,
    pub max_connections_cap: u32,
    pub restart_required: bool,
    pub source: String,
    pub cli_or_env_override: bool,
    pub updated_at: Option<chrono::DateTime<chrono::Utc>>,
    pub pool_size: u32,
    pub pool_idle: usize,
}

#[derive(Debug, Deserialize)]
pub struct UpdateStoragePoolSettingsRequest {
    pub db_max_connections: u32,
}

async fn build_storage_pool_snapshot(store: &SqlStore) -> StoragePoolSettingsSnapshot {
    let backend_kind = store.backend_kind();
    let default_max_connections = match backend_kind {
        StorageBackendKind::Postgres => DEFAULT_DB_MAX_CONNECTIONS,
        StorageBackendKind::Sqlite => DEFAULT_SQLITE_MAX_CONNECTIONS,
    };
    let active_max_connections = store.max_connections();
    let cli_or_env_override = store.db_max_connections_override();
    let persisted = match store.get_storage_pool_settings_async().await {
        Ok(v) => v,
        Err(e) => {
            tracing::warn!("failed loading persisted storage_pool from SQL store: {e}");
            None
        }
    };
    let configured_max_connections = persisted
        .as_ref()
        .map_or(active_max_connections, |p| p.db_max_connections);
    let source = if persisted.is_some() && configured_max_connections != active_max_connections {
        "persisted_pending_restart".to_string()
    } else {
        store.db_max_connections_source().to_string()
    };
    let (pool_size, pool_idle) = store.pool_stats();
    StoragePoolSettingsSnapshot {
        backend: backend_kind.as_str().to_string(),
        active_max_connections,
        configured_max_connections,
        default_max_connections,
        max_connections_cap: MAX_DB_MAX_CONNECTIONS_CAP,
        restart_required: configured_max_connections != active_max_connections,
        source,
        cli_or_env_override,
        updated_at: persisted.map(|p| p.updated_at),
        pool_size,
        pool_idle,
    }
}

#[get("/api/v1/admin/settings/storage")]
async fn get_storage_settings(data: web::Data<AppState>) -> impl Responder {
    HttpResponse::Ok().json(build_storage_pool_snapshot(&data.store).await)
}

#[put("/api/v1/admin/settings/storage")]
async fn update_storage_settings(
    data: web::Data<AppState>,
    req: web::Json<UpdateStoragePoolSettingsRequest>,
) -> impl Responder {
    let payload = req.into_inner();
    if let Err(msg) = validate_db_max_connections(payload.db_max_connections) {
        return HttpResponse::BadRequest().json(serde_json::json!({
            "error": msg,
            "code": "invalid_storage_pool_settings"
        }));
    }

    let now = chrono::Utc::now();
    if let Err(e) = data
        .store
        .set_storage_pool_settings_async(payload.db_max_connections, now)
        .await
    {
        error!("failed persisting storage_pool settings to SQL store: {e}");
        return HttpResponse::ServiceUnavailable().json(serde_json::json!({
            "error": format!("Failed to persist storage pool settings: {e}"),
            "code": "settings_store_unavailable"
        }));
    }

    HttpResponse::Ok().json(build_storage_pool_snapshot(&data.store).await)
}

#[derive(Debug, Serialize)]
pub struct FlightLimitsSnapshot {
    pub max_bytes: u64,
    pub max_rows: Option<usize>,
    pub default_max_bytes: u64,
    pub min_max_bytes: u64,
    pub max_bytes_cap: u64,
    pub max_rows_cap: usize,
    pub source: String,
    pub updated_at: Option<chrono::DateTime<chrono::Utc>>,
}

#[derive(Debug, Deserialize)]
pub struct UpdateFlightLimitsRequest {
    #[serde(default)]
    pub max_bytes: Option<u64>,
    #[serde(default)]
    pub max_rows: Option<usize>,
    #[serde(default)]
    pub clear_max_rows: bool,
}

async fn build_flight_limits_snapshot(store: &SqlStore) -> FlightLimitsSnapshot {
    let persisted = match store.get_flight_limits_async().await {
        Ok(v) => {
            if let Some(ref p) = v {
                let _ = crate::engine::config::set_current_flight_limits(p.max_bytes, p.max_rows);
            }
            v
        }
        Err(e) => {
            tracing::warn!("failed reading arrow_flight_limits from SQL store: {e}");
            None
        }
    };
    let active = crate::engine::config::current_flight_limits();
    FlightLimitsSnapshot {
        max_bytes: active.max_bytes,
        max_rows: active.max_rows,
        default_max_bytes: crate::engine::config::DEFAULT_FLIGHT_MAX_BYTES,
        min_max_bytes: crate::engine::config::MIN_FLIGHT_MAX_BYTES,
        max_bytes_cap: crate::engine::config::MAX_FLIGHT_MAX_BYTES_CAP,
        max_rows_cap: crate::engine::config::MAX_FLIGHT_MAX_ROWS_CAP,
        source: if persisted.is_some() {
            "persisted".to_string()
        } else {
            "default".to_string()
        },
        updated_at: persisted.map(|p| p.updated_at),
    }
}

#[get("/api/v1/admin/settings/flight")]
async fn get_flight_limits(data: web::Data<AppState>) -> impl Responder {
    HttpResponse::Ok().json(build_flight_limits_snapshot(&data.store).await)
}

#[put("/api/v1/admin/settings/flight")]
async fn update_flight_limits(
    data: web::Data<AppState>,
    req: web::Json<UpdateFlightLimitsRequest>,
) -> impl Responder {
    let payload = req.into_inner();
    if payload.max_bytes.is_none() && payload.max_rows.is_none() && !payload.clear_max_rows {
        return HttpResponse::BadRequest().json(serde_json::json!({
            "error": "Provide at least one of 'max_bytes', 'max_rows', or 'clear_max_rows'",
            "code": "invalid_flight_limits"
        }));
    }
    let current = crate::engine::config::current_flight_limits();
    let next_bytes = payload.max_bytes.unwrap_or(current.max_bytes);
    let next_rows = if payload.clear_max_rows {
        None
    } else if payload.max_rows.is_some() {
        payload.max_rows
    } else {
        current.max_rows
    };
    if let Err(msg) = crate::engine::config::validate_flight_limits(next_bytes, next_rows) {
        return HttpResponse::BadRequest().json(serde_json::json!({
            "error": msg,
            "code": "invalid_flight_limits"
        }));
    }
    let now = chrono::Utc::now();
    if let Err(e) = data
        .store
        .set_flight_limits_async(next_bytes, next_rows, now)
        .await
    {
        error!("failed persisting arrow_flight_limits to SQL store: {e}");
        return HttpResponse::ServiceUnavailable().json(serde_json::json!({
            "error": format!("Failed to persist Arrow Flight limits: {e}"),
            "code": "settings_store_unavailable"
        }));
    }
    let _ = crate::engine::config::set_current_flight_limits(next_bytes, next_rows);
    HttpResponse::Ok().json(build_flight_limits_snapshot(&data.store).await)
}

#[get("/api/v1/admin/settings/ai-provider")]
async fn get_ai_provider_settings(data: web::Data<AppState>) -> impl Responder {
    let (_, view) = load_ai_provider_settings(&data.store, data.profiles.cipher()).await;
    HttpResponse::Ok().json(view)
}

#[put("/api/v1/admin/settings/ai-provider")]
async fn put_ai_provider_settings(
    data: web::Data<AppState>,
    req: web::Json<UpdateAiProviderSettingsRequest>,
) -> impl Responder {
    match save_ai_provider_settings(&data.store, data.profiles.cipher(), req.into_inner()).await {
        Ok(view) => HttpResponse::Ok().json(view),
        Err(AiSettingsError::Validation(msg)) => {
            HttpResponse::BadRequest().json(serde_json::json!({
                "error": msg,
                "code": "invalid_ai_provider_settings"
            }))
        }
        Err(AiSettingsError::Storage(msg)) => {
            error!("failed persisting ai_provider settings: {msg}");
            HttpResponse::ServiceUnavailable().json(serde_json::json!({
                "error": format!("Failed to persist AI provider settings: {msg}"),
                "code": "settings_store_unavailable"
            }))
        }
    }
}

#[post("/api/v1/admin/settings/ai-provider/test")]
async fn test_ai_provider_settings(data: web::Data<AppState>, body: web::Bytes) -> impl Responder {
    let (existing, _) = load_ai_provider_settings(&data.store, data.profiles.cipher()).await;
    let candidate = if body.is_empty() {
        existing
    } else {
        let req: UpdateAiProviderSettingsRequest = match serde_json::from_slice(&body) {
            Ok(v) => v,
            Err(e) => {
                return HttpResponse::BadRequest().json(serde_json::json!({
                    "error": format!("Invalid AI provider test payload: {e}"),
                    "code": "invalid_ai_provider_settings"
                }));
            }
        };
        match resolve_ai_provider_candidate(&existing, req) {
            Ok(cfg) => cfg,
            Err(msg) => {
                return HttpResponse::BadRequest().json(serde_json::json!({
                    "error": msg,
                    "code": "invalid_ai_provider_settings"
                }));
            }
        }
    };

    let result = test_ai_provider_connection(&candidate).await;
    HttpResponse::Ok().json(result)
}

#[derive(Debug, Deserialize, Default)]
pub struct CompareQueryParams {
    pub kind: String,
    #[serde(default)]
    pub a: Option<String>,
    #[serde(default)]
    pub b: Option<String>,
    #[serde(default)]
    pub left_id: Option<String>,
    #[serde(default)]
    pub right_id: Option<String>,
    #[serde(default)]
    pub left_version: Option<u32>,
    #[serde(default)]
    pub right_version: Option<u32>,
    #[serde(default)]
    pub left_run_id: Option<String>,
    #[serde(default)]
    pub right_run_id: Option<String>,
    #[serde(default)]
    pub include_ai_summary: Option<bool>,
    #[serde(default)]
    pub format: Option<String>,
}

fn compare_error_response(err: CompareError) -> HttpResponse {
    match err {
        CompareError::BadRequest(msg) => HttpResponse::BadRequest().json(serde_json::json!({
            "error": msg,
            "code": "invalid_compare_request"
        })),
        CompareError::NotFound(msg) => HttpResponse::NotFound().json(serde_json::json!({
            "error": msg,
            "code": "compare_target_not_found"
        })),
        CompareError::Internal(msg) => {
            HttpResponse::InternalServerError().json(serde_json::json!({
                "error": msg,
                "code": "compare_internal_error"
            }))
        }
    }
}

#[post("/api/v1/tests/compare")]
async fn post_compare_tests(
    data: web::Data<AppState>,
    req: web::Json<CompareRequest>,
) -> impl Responder {
    let (ai_cfg, _) = load_ai_provider_settings(&data.store, data.profiles.cipher()).await;
    match compare_targets(&data.store, &data.testcases, &ai_cfg, &req.into_inner()).await {
        Ok(report) => HttpResponse::Ok().json(report),
        Err(err) => compare_error_response(err),
    }
}

#[get("/api/v1/tests/compare")]
async fn get_compare_tests(
    data: web::Data<AppState>,
    query: web::Query<CompareQueryParams>,
) -> impl Responder {
    let q = query.into_inner();
    let req = CompareRequest {
        kind: q.kind,
        left_id: q.left_id.or(q.a).unwrap_or_default(),
        right_id: q.right_id.or(q.b).unwrap_or_default(),
        left_version: q.left_version,
        right_version: q.right_version,
        left_run_id: q.left_run_id,
        right_run_id: q.right_run_id,
        include_ai_summary: q.include_ai_summary,
        thresholds: None,
    };
    let (ai_cfg, _) = load_ai_provider_settings(&data.store, data.profiles.cipher()).await;
    match compare_targets(&data.store, &data.testcases, &ai_cfg, &req).await {
        Ok(report) => {
            if q.format
                .as_deref()
                .is_some_and(|f| f.eq_ignore_ascii_case("markdown") || f.eq_ignore_ascii_case("md"))
            {
                let md = render_comparison_markdown(&report);
                HttpResponse::Ok()
                    .content_type("text/markdown; charset=utf-8")
                    .body(md)
            } else {
                HttpResponse::Ok().json(report)
            }
        }
        Err(err) => compare_error_response(err),
    }
}

#[get("/api/v1/tests/runs/{run_id}")]
async fn get_run(data: web::Data<AppState>, path: web::Path<String>) -> impl Responder {
    let run_id = path.into_inner();

    let plan_str = match data.store.get_run(&run_id) {
        Ok(Some(p)) => p,
        Ok(None) => return HttpResponse::NotFound().body("Run not found"),
        Err(e) => return HttpResponse::InternalServerError().body(e.to_string()),
    };

    let state_str = match data.store.get_run_state(&run_id) {
        Ok(Some(s)) => s,
        Ok(None) => "Unknown".to_string(),
        Err(_) => "Error".to_string(),
    };

    let meta_opt: Option<RunOperationalStats> = data
        .store
        .get_run_meta(&run_id)
        .ok()
        .flatten()
        .and_then(|raw| serde_json::from_str(&raw).ok());

    let plan_val =
        serde_json::from_str::<serde_json::Value>(&plan_str).unwrap_or(serde_json::Value::Null);
    let replayable = data.store.get_run_yaml(&run_id).ok().flatten().is_some();
    let replayed_from_plan = plan_val
        .get("metadata")
        .and_then(|m| m.get("replayed_from_run_id"))
        .and_then(|v| v.as_str())
        .map(ToOwned::to_owned);
    let replayed_from_run_id = replayed_from_plan.or_else(|| {
        meta_opt
            .as_ref()
            .and_then(|m| m.replayed_from_run_id.clone())
    });

    let mut response = serde_json::json!({
        "run_id": run_id,
        "plan": plan_val,
        "state": serde_json::from_str::<serde_json::Value>(&state_str).unwrap_or_else(|_| serde_json::Value::String(state_str.clone())),
        "replayable": replayable
    });
    if let (Some(parent_id), Some(obj)) = (replayed_from_run_id, response.as_object_mut()) {
        obj.insert(
            "replayed_from_run_id".to_string(),
            serde_json::json!(parent_id),
        );
    }
    if let (Some(meta_plan), Some(obj)) = (
        plan_val.get("metadata").and_then(|v| v.as_object()),
        response.as_object_mut(),
    ) {
        for key in [
            "test_case_id",
            "test_case_version",
            "suite_run_id",
            "schedule_id",
        ] {
            if let Some(val) = meta_plan.get(key) {
                obj.insert(key.to_string(), val.clone());
            }
        }
    }
    if let (Some(meta), Some(obj)) = (meta_opt, response.as_object_mut()) {
        obj.insert("started_at".to_string(), serde_json::json!(meta.started_at));
        obj.insert(
            "completed_at".to_string(),
            serde_json::json!(meta.completed_at),
        );
        obj.insert("elapsed_ms".to_string(), serde_json::json!(meta.elapsed_ms));
        obj.insert("resources".to_string(), serde_json::json!(meta.resources));
        obj.insert("vu_stats".to_string(), serde_json::json!(meta.vu_stats));
        if !meta.business_rules.is_empty() {
            obj.insert(
                "business_rules".to_string(),
                serde_json::json!(meta.business_rules),
            );
        }
        if !meta.resolved_global_variables.is_empty() {
            obj.insert(
                "resolved_global_variables".to_string(),
                serde_json::json!(meta.resolved_global_variables),
            );
        }
        if !meta.secret_variable_names.is_empty() {
            obj.insert(
                "secret_variable_names".to_string(),
                serde_json::json!(meta.secret_variable_names),
            );
        }
        if meta.step_traces_truncated {
            obj.insert("step_traces_truncated".to_string(), serde_json::json!(true));
        }
    }

    let is_active = state_str.contains("Submitted")
        || state_str.contains("Compiling")
        || state_str.contains("Pending")
        || state_str.contains("Queued")
        || state_str.contains("Running");
    if is_active {
        let live_prog = data
            .live_registry
            .snapshot_local(&run_id, data.live_stats_interval, chrono::Utc::now())
            .and_then(|s| s.progress)
            .or_else(|| {
                data.store
                    .get_run_summary(&run_id)
                    .ok()
                    .flatten()
                    .and_then(|raw| serde_json::from_str::<RunSummary>(&raw).ok())
                    .and_then(|s| s.progress)
            });
        if let Some(prog) = live_prog
            && let Some(obj) = response.as_object_mut()
        {
            obj.insert("progress".to_string(), serde_json::json!(prog));
        }
    }

    let mut poll_diags = data
        .store
        .get_run_summary(&run_id)
        .ok()
        .flatten()
        .and_then(|raw| serde_json::from_str::<RunSummary>(&raw).ok())
        .map(|s| s.poll_diagnostics)
        .unwrap_or_default();
    if poll_diags.is_empty()
        && let Ok(raw_results) = data.store.get_run_results(&run_id)
    {
        for raw in raw_results {
            if let Ok(sr) = serde_json::from_str::<crate::engine::state::StepResult>(&raw)
                && let Some(diag) = sr.poll_diagnostics
            {
                poll_diags.push(diag);
                if poll_diags.len() >= crate::metrics::collector::MAX_POLL_DIAGNOSTICS {
                    break;
                }
            }
        }
    }
    if !poll_diags.is_empty()
        && let Some(obj) = response.as_object_mut()
    {
        obj.insert(
            "poll_diagnostics".to_string(),
            serde_json::json!(poll_diags),
        );
    }

    HttpResponse::Ok().json(response)
}

#[get("/api/v1/tests/runs/{run_id}/results")]
async fn get_run_results(data: web::Data<AppState>, path: web::Path<String>) -> impl Responder {
    let run_id = path.into_inner();
    match data.store.get_run_results(&run_id) {
        Ok(results) => {
            let json_results: Vec<serde_json::Value> = results
                .into_iter()
                .filter_map(|r| serde_json::from_str(&r).ok())
                .collect();
            HttpResponse::Ok().json(json_results)
        }
        Err(e) => HttpResponse::InternalServerError().body(e.to_string()),
    }
}

#[derive(Debug, Deserialize, Default)]
struct LiveSummaryQuery {
    #[serde(default)]
    live: Option<bool>,
    #[serde(default)]
    interval: Option<String>,
}

fn resolve_live_interval_param(
    raw: Option<&str>,
    default: LiveStatsInterval,
) -> Result<LiveStatsInterval, HttpResponse> {
    match raw.map(str::trim).filter(|s| !s.is_empty()) {
        Some(v) => LiveStatsInterval::parse(v).map_err(|msg| {
            HttpResponse::BadRequest().json(serde_json::json!({
                "error": msg,
                "code": "invalid_interval"
            }))
        }),
        None => Ok(default),
    }
}

fn is_active_run_state_json(raw_state: Option<&str>) -> bool {
    let Some(raw) = raw_state else {
        return false;
    };
    if let Ok(parsed) = serde_json::from_str::<RunState>(raw) {
        matches!(
            parsed,
            RunState::Submitted
                | RunState::Compiling
                | RunState::Pending
                | RunState::Queued
                | RunState::Running
        )
    } else {
        raw.contains("Submitted")
            || raw.contains("Compiling")
            || raw.contains("Pending")
            || raw.contains("Queued")
            || raw.contains("Running")
    }
}

async fn compute_summary_snapshot_for_run(
    data: &AppState,
    run_id: &str,
    interval: LiveStatsInterval,
) -> Result<(bool, Option<RunSummary>), String> {
    let state_raw = data
        .store
        .get_run_state_async(run_id)
        .await
        .map_err(|e| e.to_string())?;
    let is_active = is_active_run_state_json(state_raw.as_deref());

    if !is_active {
        if let Ok(Some(raw_summary)) = data.store.get_run_summary(run_id)
            && let Ok(summary) = serde_json::from_str::<RunSummary>(&raw_summary)
            && !summary.is_live
        {
            return Ok((true, Some(summary)));
        }
        let meta_opt: Option<RunOperationalStats> = data
            .store
            .get_run_meta(run_id)
            .ok()
            .flatten()
            .and_then(|raw| serde_json::from_str(&raw).ok());
        let raw_results = data
            .store
            .get_run_results(run_id)
            .map_err(|e| e.to_string())?;
        let parsed: Vec<StepResult> = raw_results
            .into_iter()
            .filter_map(|r| serde_json::from_str(&r).ok())
            .collect();
        return Ok((
            true,
            Some(summarize_results_with_meta(&parsed, meta_opt.as_ref())),
        ));
    }

    let now = chrono::Utc::now();
    if let Some(local) = data.live_registry.snapshot_local(run_id, interval, now) {
        return Ok((false, Some(local)));
    }
    if let Ok(Some(distributed)) =
        build_live_summary_from_store(&data.store, run_id, interval, now).await
    {
        return Ok((false, Some(distributed)));
    }
    if let Ok(Some(raw_summary)) = data.store.get_run_summary(run_id)
        && let Ok(summary) = serde_json::from_str::<RunSummary>(&raw_summary)
    {
        return Ok((false, Some(summary)));
    }
    let meta_opt: Option<RunOperationalStats> = data
        .store
        .get_run_meta(run_id)
        .ok()
        .flatten()
        .and_then(|raw| serde_json::from_str(&raw).ok());
    Ok((
        false,
        Some(summarize_results_with_meta(&[], meta_opt.as_ref())),
    ))
}

#[get("/api/v1/tests/runs/{run_id}/summary")]
async fn get_run_summary(
    data: web::Data<AppState>,
    path: web::Path<String>,
    query: web::Query<LiveSummaryQuery>,
) -> impl Responder {
    let run_id = path.into_inner();
    let q = query.into_inner();
    let interval =
        match resolve_live_interval_param(q.interval.as_deref(), data.live_stats_interval) {
            Ok(i) => i,
            Err(resp) => return resp,
        };

    match data.store.get_run(&run_id) {
        Ok(Some(_)) => {}
        Ok(None) => return HttpResponse::NotFound().body("Run not found"),
        Err(e) => return HttpResponse::InternalServerError().body(e.to_string()),
    }

    let state_raw = data.store.get_run_state(&run_id).ok().flatten();
    let is_active = is_active_run_state_json(state_raw.as_deref());

    if is_active || q.live.unwrap_or(false) {
        match compute_summary_snapshot_for_run(&data, &run_id, interval).await {
            Ok((_, Some(summary))) => return HttpResponse::Ok().json(summary),
            Ok((_, None)) => return HttpResponse::NotFound().body("Run not found"),
            Err(e) => return HttpResponse::InternalServerError().body(e),
        }
    }

    if let Ok(Some(raw_summary)) = data.store.get_run_summary(&run_id)
        && let Ok(summary) = serde_json::from_str::<RunSummary>(&raw_summary)
    {
        return HttpResponse::Ok().json(summary);
    }

    let meta_opt: Option<RunOperationalStats> = data
        .store
        .get_run_meta(&run_id)
        .ok()
        .flatten()
        .and_then(|raw| serde_json::from_str(&raw).ok());

    match data.store.get_run_results(&run_id) {
        Ok(raw_results) => {
            let parsed: Vec<StepResult> = raw_results
                .into_iter()
                .filter_map(|r| serde_json::from_str(&r).ok())
                .collect();
            let summary = summarize_results_with_meta(&parsed, meta_opt.as_ref());
            HttpResponse::Ok().json(summary)
        }
        Err(e) => HttpResponse::InternalServerError().body(e.to_string()),
    }
}

#[get("/api/v1/tests/runs/{run_id}/stream")]
async fn stream_run_summary(
    data: web::Data<AppState>,
    path: web::Path<String>,
    query: web::Query<LiveSummaryQuery>,
) -> impl Responder {
    let run_id = path.into_inner();
    let q = query.into_inner();
    let interval =
        match resolve_live_interval_param(q.interval.as_deref(), data.live_stats_interval) {
            Ok(i) => i,
            Err(resp) => return resp,
        };

    match data.store.get_run(&run_id) {
        Ok(Some(_)) => {}
        Ok(None) => return HttpResponse::NotFound().body("Run not found"),
        Err(e) => return HttpResponse::InternalServerError().body(e.to_string()),
    }

    let (tx, rx) =
        tokio::sync::mpsc::channel::<Result<actix_web::web::Bytes, std::convert::Infallible>>(16);
    let data_clone = data.clone();
    let run_id_clone = run_id.clone();

    data.run_runtime_handle().spawn(async move {
        let send_sse = |event: &str, payload: &str| {
            actix_web::web::Bytes::from(format!("event: {event}\ndata: {payload}\n\n"))
        };
        let mut broadcast_rx = data_clone.live_registry.subscribe(&run_id_clone);

        if let Ok((is_terminal, summary_opt)) =
            compute_summary_snapshot_for_run(&data_clone, &run_id_clone, interval).await
        {
            if let Some(summary) = summary_opt
                && let Ok(json) = serde_json::to_string(&summary)
                && tx.send(Ok(send_sse("snapshot", &json))).await.is_err()
            {
                data_clone.live_registry.gc_channel(&run_id_clone);
                return;
            }
            if is_terminal {
                let _ = tx.send(Ok(send_sse("done", "{\"terminal\":true}"))).await;
                data_clone.live_registry.gc_channel(&run_id_clone);
                return;
            }
        }

        let mut snap_tick = tokio::time::interval(interval.as_duration());
        snap_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        snap_tick.tick().await;

        let mut state_tick = tokio::time::interval(std::time::Duration::from_secs(2));
        state_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        state_tick.tick().await;

        let mut keepalive_tick = tokio::time::interval(std::time::Duration::from_secs(25));
        keepalive_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        keepalive_tick.tick().await;

        let mut broadcast_open = true;

        loop {
            tokio::select! {
                recv = broadcast_rx.recv(), if broadcast_open => {
                    match recv {
                        Ok(summary) => {
                            let emit_summary = if !summary.is_live
                                || summary.live_interval.as_deref() == Some(interval.as_str())
                            {
                                Some(summary)
                            } else {
                                compute_summary_snapshot_for_run(&data_clone, &run_id_clone, interval)
                                    .await
                                    .ok()
                                    .and_then(|(_, s)| s)
                            };
                            if let Some(s) = emit_summary {
                                let is_terminal = !s.is_live;
                                if let Ok(json) = serde_json::to_string(&s)
                                    && tx.send(Ok(send_sse("snapshot", &json))).await.is_err()
                                {
                                    break;
                                }
                                if is_terminal {
                                    let _ = tx.send(Ok(send_sse("done", "{\"terminal\":true}"))).await;
                                    break;
                                }
                            }
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                            broadcast_open = false;
                        }
                    }
                }
                _ = snap_tick.tick() => {
                    if let Ok((is_terminal, summary_opt)) =
                        compute_summary_snapshot_for_run(&data_clone, &run_id_clone, interval).await
                    {
                        if let Some(summary) = summary_opt
                            && let Ok(json) = serde_json::to_string(&summary)
                            && tx.send(Ok(send_sse("snapshot", &json))).await.is_err()
                        {
                            break;
                        }
                        if is_terminal {
                            let _ = tx.send(Ok(send_sse("done", "{\"terminal\":true}"))).await;
                            break;
                        }
                    }
                }
                _ = state_tick.tick() => {
                    if let Ok(state_raw) = data_clone.store.get_run_state_async(&run_id_clone).await
                        && !is_active_run_state_json(state_raw.as_deref())
                    {
                        if let Ok((_, Some(summary))) =
                            compute_summary_snapshot_for_run(&data_clone, &run_id_clone, interval).await
                            && let Ok(json) = serde_json::to_string(&summary)
                        {
                            let _ = tx.send(Ok(send_sse("snapshot", &json))).await;
                        }
                        let _ = tx.send(Ok(send_sse("done", "{\"terminal\":true}"))).await;
                        break;
                    }
                }
                _ = keepalive_tick.tick() => {
                    if tx
                        .send(Ok(actix_web::web::Bytes::from(": keepalive\n\n")))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            }
        }
        data_clone.live_registry.gc_channel(&run_id_clone);
    });

    let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
    HttpResponse::Ok()
        .insert_header(("Content-Type", "text/event-stream; charset=utf-8"))
        .insert_header(("Cache-Control", "no-cache"))
        .insert_header(("X-Accel-Buffering", "no"))
        .streaming(stream)
}

#[delete("/api/v1/tests/runs/{run_id}")]
async fn cancel_run(data: web::Data<AppState>, path: web::Path<String>) -> impl Responder {
    let run_id = path.into_inner();
    match data.store.get_run(&run_id) {
        Ok(Some(_)) => {}
        Ok(None) => return HttpResponse::NotFound().body("Run not found"),
        Err(e) => return HttpResponse::InternalServerError().body(e.to_string()),
    }

    let cancelled = match serde_json::to_string(&RunState::Cancelled) {
        Ok(s) => s,
        Err(e) => return HttpResponse::InternalServerError().body(e.to_string()),
    };

    if let Err(e) = data.store.set_run_state(&run_id, &cancelled) {
        return HttpResponse::InternalServerError().body(e.to_string());
    }

    HttpResponse::Ok().json(serde_json::json!({
        "run_id": run_id,
        "status": "Cancelled"
    }))
}

async fn execute_replay_one(
    data: &AppState,
    source_run_id: &str,
    req: &ReplayRequest,
) -> Result<ReplayRunResponse, ReplayError> {
    if let Some(cfg) = &req.config
        && let Err(msg) = validate_config_overrides(cfg)
    {
        return Err(ReplayError::new(
            StatusCode::BAD_REQUEST,
            "invalid_override",
            msg,
        ));
    }

    let source_plan_json = match data.store.get_run(source_run_id) {
        Ok(Some(raw)) => raw,
        Ok(None) => {
            return Err(ReplayError::new(
                StatusCode::NOT_FOUND,
                "run_not_found",
                "Run not found",
            ));
        }
        Err(e) => {
            return Err(ReplayError::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                "storage_error",
                format!("Storage error: {}", e),
            ));
        }
    };
    let source_env = serde_json::from_str::<crate::engine::state::ExecutionPlan>(&source_plan_json)
        .ok()
        .map(|p| p.config.env)
        .filter(|s| !s.trim().is_empty());

    let yaml_content = match data.store.get_run_yaml(source_run_id) {
        Ok(Some(yaml)) => yaml,
        Ok(None) => {
            return Err(ReplayError::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                "missing_persisted_yaml",
                "Legacy run has no persisted YAML script and cannot be replayed",
            ));
        }
        Err(e) => {
            return Err(ReplayError::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                "storage_error",
                format!("Storage error: {}", e),
            ));
        }
    };

    let override_env = req
        .config
        .as_ref()
        .and_then(|c| c.env.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let effective_env = override_env.or(source_env);
    let strict_override = req.config.as_ref().and_then(|c| c.strict_variables);

    let profile_registry = Arc::new(ProfileRegistry::new(Some(Arc::clone(&data.profiles)), None));
    let header = inspect_yaml_header(&yaml_content).map_err(|e| {
        ReplayError::new(
            StatusCode::BAD_REQUEST,
            "invalid_yaml",
            format!("Invalid YAML: {}", e),
        )
    })?;
    let resolved_env = normalize_env(effective_env.as_deref().or(header.env.as_deref()));
    let resolved_vars = profile_registry
        .resolve_variables(
            &resolved_env,
            header.test_namespace.as_deref(),
            &CompositeSecretResolver::with_defaults(),
        )
        .await
        .map_err(|e| {
            ReplayError::new(
                StatusCode::BAD_REQUEST,
                "invalid_yaml",
                format!("Global variable resolution failed: {}", e),
            )
        })?;

    let mut test_plan =
        TestPlan::from_yaml_str_with_globals(&yaml_content, &resolved_vars, strict_override)
            .map_err(|e| {
                ReplayError::new(
                    StatusCode::BAD_REQUEST,
                    "invalid_yaml",
                    format!("Invalid YAML: {}", e),
                )
            })?;
    let mut merged_overrides = req.requests.clone();
    for (name, body) in &req.request_bodies {
        let entry = merged_overrides.entry(name.clone()).or_default();
        if entry.body.is_some() || entry.clear_body {
            return Err(ReplayError::new(
                StatusCode::BAD_REQUEST,
                "invalid_override",
                format!(
                    "Step '{name}' cannot specify body overrides in both 'requests' and 'request_bodies'."
                ),
            ));
        }
        entry.body = Some(body.clone());
    }
    crate::engine::request_overrides::apply_http_overrides(
        &mut test_plan.scenario,
        &merged_overrides,
    )
    .map_err(|error| ReplayError::new(StatusCode::BAD_REQUEST, "invalid_override", error))?;
    let mut exec_plan = Compiler::compile(&test_plan).map_err(|e| {
        ReplayError::new(
            StatusCode::BAD_REQUEST,
            "compilation_failed",
            format!("Compilation failed: {}", e),
        )
    })?;
    exec_plan.config.env = resolved_env;

    if let Some(cfg) = &req.config {
        if let Some(vus) = cfg.virtual_users {
            exec_plan.config.virtual_users = vus;
        }
        if let Some(strategy) = &cfg.mock_strategy {
            exec_plan.config.mock_strategy = strategy.clone();
        }
        if let Some(mode) = &cfg.trace_mode {
            exec_plan.config.trace_mode = mode.clone();
        }
        if let Some(strict) = cfg.strict_variables {
            exec_plan.config.strict_variables = strict;
        }
        if let Some(fail_http) = cfg.fail_on_http_error {
            exec_plan.config.fail_on_http_error = fail_http;
        }
        if let Some(timeout_ms) = cfg.timeout_ms {
            exec_plan.config.timeout_ms = timeout_ms;
        }
        if let Some(step_timeout_ms) = cfg.step_timeout_ms {
            exec_plan.config.step_timeout_ms = step_timeout_ms;
        }
    }

    // Replay overrides can change whether observe steps run and whether anchors are armed.
    exec_plan.skip_observe =
        exec_plan.config.virtual_users > 1 || exec_plan.config.run_duration_ms.is_some();
    let (arm_actions, warnings) = crate::engine::kafka_observe::compile(
        &test_plan.scenario,
        exec_plan.skip_observe,
        &exec_plan.config.mock_strategy,
    )
    .map_err(|e| {
        ReplayError::new(
            StatusCode::BAD_REQUEST,
            "compilation_failed",
            format!("Compilation failed: {e}"),
        )
    })?;
    exec_plan.arm_actions = arm_actions;
    exec_plan.warnings = warnings;

    if let Err(e) =
        validate_profile_references_with_vars(&exec_plan, &profile_registry, Some(&resolved_vars))
    {
        return Err(ReplayError::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid_profile_reference",
            format!("Invalid profile reference: {}", e),
        ));
    }

    exec_plan.metadata.replayed_from_run_id = Some(source_run_id.to_string());
    if let Some(vars) = &req.variables {
        exec_plan.initial_variables = vars.clone();
    }

    let permit = data
        .limiter
        .try_acquire_with_hint(
            exec_plan.config.virtual_users,
            Some(estimated_plan_duration(&exec_plan)),
        )
        .map_err(|limit_err| ReplayError {
            status: StatusCode::TOO_MANY_REQUESTS,
            code: "concurrency_limit_exceeded",
            message: "Concurrency limit exceeded".to_string(),
            retry_after_secs: Some(limit_err.retry_after_secs),
            details: Some(limit_err.to_error_json()),
        })?;

    let new_run_id = exec_plan.run_id.clone();
    let namespace = exec_plan.namespace.clone();

    let storage_plan = scrub_plan_for_storage(&exec_plan, &resolved_vars.secret_values);

    let plan_json = serde_json::to_string(&storage_plan).map_err(|e| {
        ReplayError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "serialization_error",
            format!("Plan serialization error: {}", e),
        )
    })?;
    let submitted_state = serde_json::to_string(&RunState::Submitted).map_err(|e| {
        ReplayError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "serialization_error",
            format!("State serialization error: {}", e),
        )
    })?;

    if let Err(e) = data.store.store_run(&new_run_id, &plan_json) {
        return Err(ReplayError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "storage_error",
            format!("Storage error: {}", e),
        ));
    }
    let scrubbed_yaml = crate::engine::context::scrub_secret_substrings(
        &yaml_content,
        &resolved_vars.secret_values,
    );
    if let Err(e) = data.store.store_run_yaml(&new_run_id, &scrubbed_yaml) {
        return Err(ReplayError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "storage_error",
            format!("Storage error: {}", e),
        ));
    }
    if let Err(e) = data.store.set_run_state(&new_run_id, &submitted_state) {
        return Err(ReplayError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "storage_error",
            format!("Storage error: {}", e),
        ));
    }

    let store_clone = data.store.clone();
    let prom_clone = data.prometheus.clone();
    let live_reg_clone = Arc::clone(&data.live_registry);
    let live_interval = data.live_stats_interval;
    let run_id_clone = new_run_id.clone();
    let resolved_arc = Arc::new(resolved_vars);
    data.run_runtime_handle().spawn(async move {
        let _permit = permit;
        let manager = RunManager::new(exec_plan, store_clone)
            .with_profiles(profile_registry)
            .with_resolved_variables(resolved_arc)
            .with_prometheus(prom_clone)
            .with_live_registry(live_reg_clone)
            .with_live_stats_interval(live_interval);
        if let Err(e) = manager.execute().await {
            error!(run_id = %run_id_clone, error = %format!("{e:#}"), "replayed run manager failed");
        }
    });

    Ok(ReplayRunResponse {
        run_id: new_run_id,
        replayed_from_run_id: source_run_id.to_string(),
        namespace,
        status: "Submitted".to_string(),
    })
}

fn parse_optional_replay_body(body: &web::Bytes) -> Result<ReplayRequest, HttpResponse> {
    if body.is_empty() {
        return Ok(ReplayRequest::default());
    }
    serde_json::from_slice::<ReplayRequest>(body).map_err(|e| {
        HttpResponse::BadRequest().json(serde_json::json!({
            "error": format!("Invalid replay request JSON: {}", e),
            "code": "invalid_request"
        }))
    })
}

async fn handle_single_replay(
    data: web::Data<AppState>,
    run_id: String,
    body: web::Bytes,
) -> HttpResponse {
    let req = match parse_optional_replay_body(&body) {
        Ok(r) => r,
        Err(resp) => return resp,
    };

    match execute_replay_one(&data, &run_id, &req).await {
        Ok(resp) => HttpResponse::Accepted().json(resp),
        Err(err) => err.to_http_response(&run_id),
    }
}

async fn handle_batch_replay(
    data: web::Data<AppState>,
    req: web::Json<BatchReplayRequest>,
) -> HttpResponse {
    let req = req.into_inner();
    if req.run_ids.is_empty() {
        return HttpResponse::BadRequest().json(serde_json::json!({
            "error": "run_ids must contain at least one run_id",
            "code": "empty_batch"
        }));
    }
    if req.run_ids.len() > 100 {
        return HttpResponse::BadRequest().json(serde_json::json!({
            "error": "Batch replay supports at most 100 run_ids per request",
            "code": "batch_too_large"
        }));
    }
    if let Some(cfg) = &req.config
        && let Err(msg) = validate_config_overrides(cfg)
    {
        return HttpResponse::BadRequest().json(serde_json::json!({
            "error": msg,
            "code": "invalid_override"
        }));
    }

    let shared_req = ReplayRequest {
        config: req.config,
        variables: req.variables,
        request_bodies: HashMap::new(),
        requests: HashMap::new(),
    };

    let mut results = Vec::with_capacity(req.run_ids.len());
    let mut succeeded = 0usize;
    let mut failed = 0usize;
    let mut failure_statuses = Vec::new();

    for source_run_id in req.run_ids {
        match execute_replay_one(&data, &source_run_id, &shared_req).await {
            Ok(ok) => {
                succeeded += 1;
                results.push(BatchReplayItemResult {
                    source_run_id,
                    status: "Submitted".to_string(),
                    run_id: Some(ok.run_id),
                    replayed_from_run_id: Some(ok.replayed_from_run_id),
                    namespace: Some(ok.namespace),
                    error: None,
                    code: None,
                    http_status: StatusCode::ACCEPTED.as_u16(),
                });
            }
            Err(err) => {
                failed += 1;
                failure_statuses.push(err.status);
                results.push(BatchReplayItemResult {
                    source_run_id,
                    status: "Failed".to_string(),
                    run_id: None,
                    replayed_from_run_id: None,
                    namespace: None,
                    error: Some(err.message),
                    code: Some(err.code.to_string()),
                    http_status: err.status.as_u16(),
                });
            }
        }
    }

    let response_status = if failed == 0 {
        StatusCode::ACCEPTED
    } else if succeeded == 0 {
        let first = failure_statuses[0];
        if failure_statuses.iter().all(|s| *s == first) {
            first
        } else {
            StatusCode::MULTI_STATUS
        }
    } else {
        StatusCode::MULTI_STATUS
    };

    HttpResponse::build(response_status).json(BatchReplayResponse {
        total: results.len(),
        succeeded,
        failed,
        results,
    })
}

#[post("/api/v1/tests/runs/{run_id}/replay")]
async fn replay_run_v1(
    data: web::Data<AppState>,
    path: web::Path<String>,
    body: web::Bytes,
) -> impl Responder {
    handle_single_replay(data, path.into_inner(), body).await
}

#[post("/api/runs/{run_id}/replay")]
async fn replay_run_compat(
    data: web::Data<AppState>,
    path: web::Path<String>,
    body: web::Bytes,
) -> impl Responder {
    handle_single_replay(data, path.into_inner(), body).await
}

#[post("/api/v1/tests/runs/replay")]
async fn batch_replay_v1(
    data: web::Data<AppState>,
    req: web::Json<BatchReplayRequest>,
) -> impl Responder {
    handle_batch_replay(data, req).await
}

#[post("/api/runs/replay")]
async fn batch_replay_compat(
    data: web::Data<AppState>,
    req: web::Json<BatchReplayRequest>,
) -> impl Responder {
    handle_batch_replay(data, req).await
}

#[get("/api/v1/system/metrics/history")]
async fn get_metrics_history(data: web::Data<AppState>) -> impl Responder {
    let metrics = data.metrics_history.read().await;
    let metrics_vec: Vec<_> = metrics.iter().cloned().collect();
    HttpResponse::Ok().json(metrics_vec)
}

#[derive(Debug, Deserialize)]
struct DeleteProfileQuery {
    #[serde(default)]
    force: Option<bool>,
    #[serde(default)]
    scope: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ScopeQuery {
    #[serde(default)]
    scope: Option<String>,
}

fn parse_variable_profile_payload(val: serde_json::Value) -> Result<VariableProfile, String> {
    if let Ok(profile) = serde_json::from_value::<VariableProfile>(val.clone()) {
        return Ok(profile);
    }
    let obj = serde_json::from_value::<VariableYamlObject>(val).map_err(|e| e.to_string())?;
    let scope = if obj.scope.trim().is_empty() {
        "*".to_string()
    } else {
        obj.scope
    };
    let value = match obj.value {
        crate::profiles::VariableYamlValueField::Tagged(v) => v,
        crate::profiles::VariableYamlValueField::Scalar(s) => match s {
            crate::profiles::VariableYamlScalar::Bool(b) => crate::profiles::VariableValue::Bool(b),
            crate::profiles::VariableYamlScalar::Integer(n) => {
                crate::profiles::VariableValue::Integer(n)
            }
            crate::profiles::VariableYamlScalar::Float(f) => {
                crate::profiles::VariableValue::Float(f)
            }
            crate::profiles::VariableYamlScalar::String(st) => {
                crate::profiles::VariableValue::String(st)
            }
        },
    };
    Ok(VariableProfile {
        value,
        scope,
        secret: obj.secret,
        description: obj.description,
    })
}

fn profile_error_response(err: ProfileError) -> HttpResponse {
    match err {
        ProfileError::NotFound { env, kind, name } => {
            HttpResponse::NotFound().json(serde_json::json!({
                "error": format!("profile '{name}' ({kind}) not found in environment '{env}'"),
                "code": "profile_not_found"
            }))
        }
        ProfileError::AlreadyExists { env, kind, name } => {
            HttpResponse::Conflict().json(serde_json::json!({
                "error": format!("profile '{name}' ({kind}) already exists in environment '{env}'"),
                "code": "profile_already_exists"
            }))
        }
        ProfileError::Conflict {
            message,
            referencing_connections,
        } => HttpResponse::Conflict().json(serde_json::json!({
            "error": message,
            "code": "profile_in_use",
            "referencing_connections": referencing_connections
        })),
        ProfileError::Validation(msg) | ProfileError::SecretResolution(msg) => {
            HttpResponse::UnprocessableEntity().json(serde_json::json!({
                "error": msg,
                "code": "profile_validation_error"
            }))
        }
        ProfileError::Crypto(msg) => HttpResponse::BadRequest().json(serde_json::json!({
            "error": msg,
            "code": "profile_crypto_error"
        })),
        ProfileError::Storage(msg) => HttpResponse::InternalServerError().json(serde_json::json!({
            "error": msg,
            "code": "profile_storage_error"
        })),
    }
}

fn strip_profile_envelope_fields(val: &mut serde_json::Value) {
    if let Some(obj) = val.as_object_mut() {
        for key in [
            "name",
            "env",
            "version",
            "updated_at",
            "has_secret",
            "tls_metadata",
        ] {
            obj.remove(key);
        }
    }
}

#[get("/api/v1/environments")]
async fn list_environments(data: web::Data<AppState>) -> impl Responder {
    match data.profiles.list_environments() {
        Ok(envs) => HttpResponse::Ok().json(envs),
        Err(e) => profile_error_response(e),
    }
}

/// Environments are derived from their stored profile rows. An empty namespace
/// has no row to remove. A non-empty namespace must be cleared explicitly.
#[delete("/api/v1/environments/{env}")]
async fn delete_environment(data: web::Data<AppState>, path: web::Path<String>) -> HttpResponse {
    let env = match crate::profiles::validate_profile_identifier("env", &path) {
        Ok(env) => env,
        Err(error) => return profile_error_response(error),
    };
    if env == crate::profiles::DEFAULT_ENV {
        return HttpResponse::Conflict().json(serde_json::json!({
            "code": "environment_protected",
            "error": "The default environment cannot be deleted."
        }));
    }
    match data.profiles.list_environments() {
        Ok(envs) => match envs.into_iter().find(|item| item.name == env) {
            Some(counts) => HttpResponse::Conflict().json(serde_json::json!({
                "code": "environment_not_empty",
                "error": format!("Remove all profiles and variables from '{env}' before deleting it."),
                "environment": counts
            })),
            None => HttpResponse::NoContent().finish(),
        },
        Err(error) => profile_error_response(error),
    }
}

#[get("/api/v1/environments/{env}/{kind}")]
async fn list_profiles_in_env(
    data: web::Data<AppState>,
    path: web::Path<(String, String)>,
    query: web::Query<ScopeQuery>,
) -> impl Responder {
    let (env, kind_raw) = path.into_inner();
    let kind: ProfileKind = match kind_raw.parse() {
        Ok(k) => k,
        Err(e) => return profile_error_response(e),
    };
    match kind {
        ProfileKind::Auth => match data.profiles.list_auth(Some(&env)) {
            Ok(list) => HttpResponse::Ok().json(list),
            Err(e) => profile_error_response(e),
        },
        ProfileKind::Tls => match data.profiles.list_tls(Some(&env)) {
            Ok(list) => HttpResponse::Ok().json(list),
            Err(e) => profile_error_response(e),
        },
        ProfileKind::Connections => match data.profiles.list_connections(Some(&env)) {
            Ok(list) => HttpResponse::Ok().json(list),
            Err(e) => profile_error_response(e),
        },
        ProfileKind::Variables => {
            match data
                .profiles
                .list_variables(Some(&env), query.scope.as_deref())
            {
                Ok(list) => HttpResponse::Ok().json(list),
                Err(e) => profile_error_response(e),
            }
        }
    }
}

#[post("/api/v1/environments/{env}/{kind}")]
async fn create_profile_in_env(
    data: web::Data<AppState>,
    path: web::Path<(String, String)>,
    mut body: web::Json<serde_json::Value>,
) -> impl Responder {
    let (env, kind_raw) = path.into_inner();
    let kind: ProfileKind = match kind_raw.parse() {
        Ok(k) => k,
        Err(e) => return profile_error_response(e),
    };
    let Some(name) = body
        .get("name")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
    else {
        return HttpResponse::UnprocessableEntity().json(serde_json::json!({
            "error": "Profile payload requires a non-empty 'name' string",
            "code": "missing_profile_name"
        }));
    };
    strip_profile_envelope_fields(&mut body);

    match kind {
        ProfileKind::Auth => match serde_json::from_value::<AuthProfile>(body.into_inner()) {
            Ok(spec) => match data.profiles.create_auth(Some(&env), &name, spec) {
                Ok(view) => HttpResponse::Created().json(view),
                Err(e) => profile_error_response(e),
            },
            Err(e) => HttpResponse::UnprocessableEntity().json(serde_json::json!({
                "error": format!("Invalid auth profile payload: {}", e),
                "code": "invalid_payload"
            })),
        },
        ProfileKind::Tls => match serde_json::from_value::<TlsProfile>(body.into_inner()) {
            Ok(spec) => match data.profiles.create_tls(Some(&env), &name, spec) {
                Ok(view) => HttpResponse::Created().json(view),
                Err(e) => profile_error_response(e),
            },
            Err(e) => HttpResponse::UnprocessableEntity().json(serde_json::json!({
                "error": format!("Invalid TLS profile payload: {}", e),
                "code": "invalid_payload"
            })),
        },
        ProfileKind::Connections => {
            match serde_json::from_value::<ConnectionProfile>(body.into_inner()) {
                Ok(spec) => match data.profiles.create_connection(Some(&env), &name, spec) {
                    Ok(view) => HttpResponse::Created().json(view),
                    Err(e) => profile_error_response(e),
                },
                Err(e) => HttpResponse::UnprocessableEntity().json(serde_json::json!({
                    "error": format!("Invalid connection profile payload: {}", e),
                    "code": "invalid_payload"
                })),
            }
        }
        ProfileKind::Variables => match parse_variable_profile_payload(body.into_inner()) {
            Ok(spec) => match data.profiles.create_variable(Some(&env), &name, spec) {
                Ok(view) => HttpResponse::Created().json(view),
                Err(e) => profile_error_response(e),
            },
            Err(e) => HttpResponse::UnprocessableEntity().json(serde_json::json!({
                "error": format!("Invalid variable profile payload: {}", e),
                "code": "invalid_payload"
            })),
        },
    }
}

#[get("/api/v1/environments/{env}/{kind}/{name}")]
async fn get_profile_in_env(
    data: web::Data<AppState>,
    path: web::Path<(String, String, String)>,
    query: web::Query<ScopeQuery>,
) -> impl Responder {
    let (env, kind_raw, name) = path.into_inner();
    let kind: ProfileKind = match kind_raw.parse() {
        Ok(k) => k,
        Err(e) => return profile_error_response(e),
    };
    match kind {
        ProfileKind::Auth => match data.profiles.get_auth_masked(Some(&env), &name) {
            Ok(view) => HttpResponse::Ok().json(view),
            Err(e) => profile_error_response(e),
        },
        ProfileKind::Tls => match data.profiles.get_tls_masked(Some(&env), &name) {
            Ok(view) => HttpResponse::Ok().json(view),
            Err(e) => profile_error_response(e),
        },
        ProfileKind::Connections => match data.profiles.get_connection_masked(Some(&env), &name) {
            Ok(view) => HttpResponse::Ok().json(view),
            Err(e) => profile_error_response(e),
        },
        ProfileKind::Variables => {
            match data
                .profiles
                .get_variable_masked(Some(&env), query.scope.as_deref(), &name)
            {
                Ok(view) => HttpResponse::Ok().json(view),
                Err(e) => profile_error_response(e),
            }
        }
    }
}

#[put("/api/v1/environments/{env}/{kind}/{name}")]
async fn update_profile_in_env(
    data: web::Data<AppState>,
    path: web::Path<(String, String, String)>,
    query: web::Query<ScopeQuery>,
    mut body: web::Json<serde_json::Value>,
) -> impl Responder {
    let (env, kind_raw, name) = path.into_inner();
    let kind: ProfileKind = match kind_raw.parse() {
        Ok(k) => k,
        Err(e) => return profile_error_response(e),
    };
    strip_profile_envelope_fields(&mut body);

    match kind {
        ProfileKind::Auth => match serde_json::from_value::<AuthProfile>(body.into_inner()) {
            Ok(spec) => match data.profiles.update_auth(Some(&env), &name, spec) {
                Ok(view) => HttpResponse::Ok().json(view),
                Err(e) => profile_error_response(e),
            },
            Err(e) => HttpResponse::UnprocessableEntity().json(serde_json::json!({
                "error": format!("Invalid auth profile payload: {}", e),
                "code": "invalid_payload"
            })),
        },
        ProfileKind::Tls => match serde_json::from_value::<TlsProfile>(body.into_inner()) {
            Ok(spec) => match data.profiles.update_tls(Some(&env), &name, spec) {
                Ok(view) => HttpResponse::Ok().json(view),
                Err(e) => profile_error_response(e),
            },
            Err(e) => HttpResponse::UnprocessableEntity().json(serde_json::json!({
                "error": format!("Invalid TLS profile payload: {}", e),
                "code": "invalid_payload"
            })),
        },
        ProfileKind::Connections => {
            match serde_json::from_value::<ConnectionProfile>(body.into_inner()) {
                Ok(spec) => match data.profiles.update_connection(Some(&env), &name, spec) {
                    Ok(view) => HttpResponse::Ok().json(view),
                    Err(e) => profile_error_response(e),
                },
                Err(e) => HttpResponse::UnprocessableEntity().json(serde_json::json!({
                    "error": format!("Invalid connection profile payload: {}", e),
                    "code": "invalid_payload"
                })),
            }
        }
        ProfileKind::Variables => match parse_variable_profile_payload(body.into_inner()) {
            Ok(spec) => {
                match data
                    .profiles
                    .update_variable(Some(&env), query.scope.as_deref(), &name, spec)
                {
                    Ok(view) => HttpResponse::Ok().json(view),
                    Err(e) => profile_error_response(e),
                }
            }
            Err(e) => HttpResponse::UnprocessableEntity().json(serde_json::json!({
                "error": format!("Invalid variable profile payload: {}", e),
                "code": "invalid_payload"
            })),
        },
    }
}

#[delete("/api/v1/environments/{env}/{kind}/{name}")]
async fn delete_profile_in_env(
    data: web::Data<AppState>,
    path: web::Path<(String, String, String)>,
    query: web::Query<DeleteProfileQuery>,
) -> impl Responder {
    let (env, kind_raw, name) = path.into_inner();
    let kind: ProfileKind = match kind_raw.parse() {
        Ok(k) => k,
        Err(e) => return profile_error_response(e),
    };
    let force = query.force.unwrap_or(false);
    let outcome = if kind == ProfileKind::Variables {
        data.profiles
            .delete_variable(Some(&env), query.scope.as_deref(), &name)
    } else {
        data.profiles.delete(Some(&env), kind, &name, force)
    };
    match outcome {
        Ok(()) => HttpResponse::Ok().json(serde_json::json!({
            "deleted": true,
            "env": env,
            "kind": kind.as_str(),
            "name": name
        })),
        Err(e) => profile_error_response(e),
    }
}

#[post("/api/v1/profiles/validate-tls")]
async fn validate_tls_profile_endpoint(body: web::Json<TlsProfile>) -> impl Responder {
    match body.into_inner().validate() {
        Ok(meta) => HttpResponse::Ok().json(serde_json::json!({
            "valid": true,
            "metadata": meta
        })),
        Err(e) => HttpResponse::UnprocessableEntity().json(serde_json::json!({
            "valid": false,
            "error": e.to_string(),
            "code": "tls_validation_error"
        })),
    }
}

pub fn configure_api_routes(cfg: &mut web::ServiceConfig) {
    cfg.service(submit_run)
        .service(validate_test_plan)
        .service(list_runs)
        .service(batch_replay_v1)
        .service(batch_replay_compat)
        .service(replay_run_v1)
        .service(replay_run_compat)
        .service(get_run)
        .service(get_run_results)
        .service(get_run_summary)
        .service(stream_run_summary)
        .service(cancel_run)
        .service(prune_retention)
        .service(get_concurrency_settings)
        .service(update_concurrency_settings)
        .service(get_storage_settings)
        .service(update_storage_settings)
        .service(get_flight_limits)
        .service(update_flight_limits)
        .service(get_ai_provider_settings)
        .service(put_ai_provider_settings)
        .service(test_ai_provider_settings)
        .service(post_compare_tests)
        .service(get_compare_tests)
        .service(get_metrics_history)
        .service(list_environments)
        .service(delete_environment)
        .service(list_profiles_in_env)
        .service(create_profile_in_env)
        .service(get_profile_in_env)
        .service(update_profile_in_env)
        .service(delete_profile_in_env)
        .service(validate_tls_profile_endpoint);
    crate::admin::testcases_api::configure_testcase_routes(cfg);
    crate::admin::data_sources_api::configure_data_source_routes(cfg);
}
