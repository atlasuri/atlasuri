use crate::admin::auth::ServerAuthConfig;
use crate::admin::metrics::PrometheusMetrics;
use crate::admin::server::{LimitExceeded, RunLimiter, estimated_plan_duration};
use crate::dsl::dsl_parser::TestPlan;
use crate::dsl::globals::inspect_yaml_header;
use crate::engine::compiler::{
    Compiler, scrub_plan_for_storage, validate_profile_references_with_vars,
};
use crate::engine::config::LiveStatsInterval;
use crate::engine::manager::RunManager;
use crate::engine::state::{RunOperationalStats, RunState, StepResult};
use crate::engine::storage::{RunListFilter, SqlStore};
use crate::metrics::{build_live_summary_from_store, summarize_results_with_meta};
use crate::profiles::{
    AuthProfile, CompositeSecretResolver, ConnectionProfile, ProfileKind, ProfileRegistry,
    SledProfileStore, TlsProfile, VariableProfile, VariableYamlObject, normalize_env,
};
use crate::testcases::store::SledTestCaseStore;
use anyhow::Result;
use mcp_core::{
    server::Server,
    transport::{JsonRpcNotification, JsonRpcRequest, ServerSseTransport},
    types::{CallToolRequest, CallToolResponse, ServerCapabilities, Tool},
};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use tokio::sync::RwLock;
use tokio::time::{Duration, sleep};
use tracing::{error, info};

static ACTIVE_MCP_BACKEND: OnceLock<RwLock<Option<Arc<McpBackend>>>> = OnceLock::new();

fn backend_slot() -> &'static RwLock<Option<Arc<McpBackend>>> {
    ACTIVE_MCP_BACKEND.get_or_init(|| RwLock::new(None))
}

pub(crate) fn dispatch_tool(
    tool_name: &'static str,
    request: CallToolRequest,
) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
    Box::pin(async move {
        let backend_opt = backend_slot().read().await.clone();
        let Some(backend) = backend_opt else {
            return mcp_core::tool_text_response!(
                json!({ "error": "MCP backend not initialized" }).to_string()
            );
        };
        let args = request.arguments.unwrap_or_default();
        let out = backend.handle_tool(tool_name, &args).await;
        mcp_core::tool_text_response!(out)
    })
}

fn tool_get_dsl_specification(
    req: CallToolRequest,
) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
    dispatch_tool("get_dsl_specification", req)
}
fn tool_get_test_templates(
    req: CallToolRequest,
) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
    dispatch_tool("get_test_templates", req)
}
fn tool_validate_dsl(
    req: CallToolRequest,
) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
    dispatch_tool("validate_dsl", req)
}
fn tool_run_test(req: CallToolRequest) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
    dispatch_tool("run_test", req)
}
fn tool_get_run_results(
    req: CallToolRequest,
) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
    dispatch_tool("get_run_results", req)
}
fn tool_list_runs(req: CallToolRequest) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
    dispatch_tool("list_runs", req)
}
fn tool_cancel_run(req: CallToolRequest) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
    dispatch_tool("cancel_run", req)
}
fn tool_get_concurrency_limits(
    req: CallToolRequest,
) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
    dispatch_tool("get_concurrency_limits", req)
}
fn tool_update_concurrency_limits(
    req: CallToolRequest,
) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
    dispatch_tool("update_concurrency_limits", req)
}
fn tool_get_flight_limits(
    req: CallToolRequest,
) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
    dispatch_tool("get_flight_limits", req)
}
fn tool_update_flight_limits(
    req: CallToolRequest,
) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
    dispatch_tool("update_flight_limits", req)
}
fn tool_compare_results(
    req: CallToolRequest,
) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
    dispatch_tool("compare_results", req)
}
fn tool_list_profiles(
    req: CallToolRequest,
) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
    dispatch_tool("list_profiles", req)
}
fn tool_create_profile(
    req: CallToolRequest,
) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
    dispatch_tool("create_profile", req)
}
fn tool_update_profile(
    req: CallToolRequest,
) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
    dispatch_tool("update_profile", req)
}
fn tool_delete_profile(
    req: CallToolRequest,
) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
    dispatch_tool("delete_profile", req)
}
fn tool_list_variables(
    req: CallToolRequest,
) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
    dispatch_tool("list_variables", req)
}
fn tool_set_variable(
    req: CallToolRequest,
) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
    dispatch_tool("set_variable", req)
}
fn tool_bulk_set_variables(
    req: CallToolRequest,
) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
    dispatch_tool("bulk_set_variables", req)
}
fn tool_delete_variable(
    req: CallToolRequest,
) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
    dispatch_tool("delete_variable", req)
}
fn tool_validate_tls_profile(
    req: CallToolRequest,
) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
    dispatch_tool("validate_tls_profile", req)
}
fn tool_get_cluster_status(
    req: CallToolRequest,
) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
    dispatch_tool("get_cluster_status", req)
}

pub const DSL_SPEC: &str = include_str!("../../DSL_SPECIFICATION.md");

#[derive(Clone)]
pub enum McpTransport {
    Sse { host: String, port: u16 },
    Stdio,
}

#[derive(Clone)]
pub enum McpBackend {
    Embedded {
        store: Arc<SqlStore>,
        profiles: Arc<SledProfileStore>,
        testcases: Arc<SledTestCaseStore>,
        limiter: Arc<RunLimiter>,
        prometheus: Option<Arc<PrometheusMetrics>>,
    },
    Remote {
        server_url: String,
        client: reqwest::Client,
    },
}

pub(crate) fn format_mcp_tool_error(err: &anyhow::Error) -> String {
    if let Some(limit_err) = err.downcast_ref::<LimitExceeded>() {
        return limit_err.to_error_json().to_string();
    }
    json!({ "error": err.to_string() }).to_string()
}

impl McpBackend {
    pub async fn handle_tool(&self, tool_name: &str, args: &HashMap<String, Value>) -> String {
        match tool_name {
            "get_dsl_specification" => DSL_SPEC.to_string(),
            "get_test_templates" => {
                let category = args
                    .get("category")
                    .and_then(|v| v.as_str())
                    .unwrap_or("all");
                build_templates_payload(category)
            }
            "validate_dsl" => match args.get("yaml_content").and_then(|v| v.as_str()) {
                Some(yaml_str) => {
                    let env_override = args.get("env").and_then(|v| v.as_str());
                    let strict_override = args.get("strict_variables").and_then(|v| v.as_bool());
                    if args.get("probe").is_some_and(|v| !v.is_boolean())
                        || args.get("probe_timeout").is_some_and(|v| !v.is_string())
                    {
                        return json!({"valid": false, "errors":["probe must be boolean and probe_timeout must be a duration string"], "unknown_keys":[]}).to_string();
                    }
                    let probe = args.get("probe").and_then(Value::as_bool).unwrap_or(false);
                    let timeout = args.get("probe_timeout").and_then(Value::as_str);
                    self.validate_dsl(yaml_str, env_override, strict_override, probe, timeout)
                        .await
                        .to_string()
                }
                None => json!({
                    "valid": false,
                    "errors": ["Missing required 'yaml_content' string argument."]
                })
                .to_string(),
            },
            "run_test" => {
                let Some(yaml_str) = args.get("yaml_content").and_then(|v| v.as_str()) else {
                    return json!({
                        "error": "Missing required 'yaml_content' string argument."
                    })
                    .to_string();
                };
                let wait = args.get("wait").and_then(|v| v.as_bool()).unwrap_or(true);
                let strict_variables = args.get("strict_variables").and_then(|v| v.as_bool());
                let env_override = args.get("env").and_then(|v| v.as_str());
                match self
                    .run_test(yaml_str, wait, strict_variables, env_override)
                    .await
                {
                    Ok(val) => val.to_string(),
                    Err(e) => format_mcp_tool_error(&e),
                }
            }
            "get_run_results" => {
                let Some(run_id) = args.get("run_id").and_then(|v| v.as_str()) else {
                    return json!({ "error": "Missing required 'run_id' string argument." })
                        .to_string();
                };
                match self.get_run_results(run_id).await {
                    Ok(val) => val.to_string(),
                    Err(e) => json!({ "error": e.to_string() }).to_string(),
                }
            }
            "list_runs" => {
                let filter = RunListFilter {
                    limit: args
                        .get("limit")
                        .and_then(|v| v.as_u64())
                        .map(|n| n as usize),
                    offset: args
                        .get("offset")
                        .and_then(|v| v.as_u64())
                        .map(|n| n as usize),
                    namespace: args
                        .get("namespace")
                        .and_then(|v| v.as_str())
                        .map(str::to_string),
                    state: args
                        .get("state")
                        .and_then(|v| v.as_str())
                        .map(str::to_string),
                    env: args.get("env").and_then(|v| v.as_str()).map(str::to_string),
                    ..Default::default()
                };
                match self.list_runs(&filter).await {
                    Ok(val) => val.to_string(),
                    Err(e) => json!({ "error": e.to_string() }).to_string(),
                }
            }
            "cancel_run" => {
                let Some(run_id) = args.get("run_id").and_then(|v| v.as_str()) else {
                    return json!({ "error": "Missing required 'run_id' string argument." })
                        .to_string();
                };
                match self.cancel_run(run_id).await {
                    Ok(val) => val.to_string(),
                    Err(e) => json!({ "error": e.to_string() }).to_string(),
                }
            }
            "get_cluster_status" => match self.get_cluster_status().await {
                Ok(val) => val.to_string(),
                Err(e) => json!({ "error": e.to_string() }).to_string(),
            },
            "get_concurrency_limits" => match self.get_concurrency_limits().await {
                Ok(val) => val.to_string(),
                Err(e) => json!({ "error": e.to_string() }).to_string(),
            },
            "update_concurrency_limits" => match self.update_concurrency_limits(args).await {
                Ok(val) => val.to_string(),
                Err(e) => json!({ "error": e.to_string() }).to_string(),
            },
            "get_flight_limits" => match self.get_flight_limits().await {
                Ok(val) => val.to_string(),
                Err(e) => json!({ "error": e.to_string() }).to_string(),
            },
            "update_flight_limits" => match self.update_flight_limits(args).await {
                Ok(val) => val.to_string(),
                Err(e) => json!({ "error": e.to_string() }).to_string(),
            },
            "compare_results" => match self.compare_results(args).await {
                Ok(val) => val.to_string(),
                Err(e) => json!({ "error": e.to_string() }).to_string(),
            },
            "list_profiles" => {
                let env = args.get("env").and_then(|v| v.as_str());
                let kind = args.get("kind").and_then(|v| v.as_str());
                let scope = args.get("scope").and_then(|v| v.as_str());
                match self.list_profiles(env, kind, scope).await {
                    Ok(val) => val.to_string(),
                    Err(e) => json!({ "error": e.to_string() }).to_string(),
                }
            }
            "create_profile" => {
                let env = args.get("env").and_then(|v| v.as_str());
                let Some(kind) = args.get("kind").and_then(|v| v.as_str()) else {
                    return json!({ "error": "Missing required 'kind' argument ('auth', 'tls', 'connections', or 'variables')." }).to_string();
                };
                let Some(name) = args.get("name").and_then(|v| v.as_str()) else {
                    return json!({ "error": "Missing required 'name' argument." }).to_string();
                };
                let Some(config) = args.get("config").cloned() else {
                    return json!({ "error": "Missing required 'config' object argument." })
                        .to_string();
                };
                let scope = args.get("scope").and_then(|v| v.as_str());
                match self.create_profile(env, kind, name, config, scope).await {
                    Ok(val) => val.to_string(),
                    Err(e) => json!({ "error": e.to_string() }).to_string(),
                }
            }
            "update_profile" => {
                let env = args.get("env").and_then(|v| v.as_str());
                let Some(kind) = args.get("kind").and_then(|v| v.as_str()) else {
                    return json!({ "error": "Missing required 'kind' argument ('auth', 'tls', 'connections', or 'variables')." }).to_string();
                };
                let Some(name) = args.get("name").and_then(|v| v.as_str()) else {
                    return json!({ "error": "Missing required 'name' argument." }).to_string();
                };
                let Some(config) = args.get("config").cloned() else {
                    return json!({ "error": "Missing required 'config' object argument." })
                        .to_string();
                };
                let scope = args.get("scope").and_then(|v| v.as_str());
                match self.update_profile(env, kind, name, config, scope).await {
                    Ok(val) => val.to_string(),
                    Err(e) => json!({ "error": e.to_string() }).to_string(),
                }
            }
            "delete_profile" => {
                let env = args.get("env").and_then(|v| v.as_str());
                let Some(kind) = args.get("kind").and_then(|v| v.as_str()) else {
                    return json!({ "error": "Missing required 'kind' argument ('auth', 'tls', 'connections', or 'variables')." }).to_string();
                };
                let Some(name) = args.get("name").and_then(|v| v.as_str()) else {
                    return json!({ "error": "Missing required 'name' argument." }).to_string();
                };
                let force = args.get("force").and_then(|v| v.as_bool()).unwrap_or(false);
                let scope = args.get("scope").and_then(|v| v.as_str());
                match self.delete_profile(env, kind, name, force, scope).await {
                    Ok(val) => val.to_string(),
                    Err(e) => json!({ "error": e.to_string() }).to_string(),
                }
            }
            "list_variables" => {
                let env = args.get("env").and_then(|v| v.as_str());
                let scope = args.get("scope").and_then(|v| v.as_str());
                match self.list_variables(env, scope).await {
                    Ok(val) => val.to_string(),
                    Err(e) => json!({ "error": e.to_string() }).to_string(),
                }
            }
            "set_variable" => {
                let env = args.get("env").and_then(|v| v.as_str());
                let Some(name) = args.get("name").and_then(|v| v.as_str()) else {
                    return json!({ "error": "Missing required 'name' argument." }).to_string();
                };
                let Some(value) = args.get("value").cloned() else {
                    return json!({ "error": "Missing required 'value' argument." }).to_string();
                };
                let scope = args.get("scope").and_then(|v| v.as_str());
                let secret = args
                    .get("secret")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false);
                let description = args.get("description").and_then(|v| v.as_str());
                match self
                    .set_variable(env, name, value, scope, secret, description)
                    .await
                {
                    Ok(val) => val.to_string(),
                    Err(e) => json!({ "error": e.to_string() }).to_string(),
                }
            }
            "bulk_set_variables" => {
                let default_env = args.get("env").and_then(|v| v.as_str());
                let default_scope = args.get("scope").and_then(|v| v.as_str());
                let Some(items) = args.get("variables").and_then(|v| v.as_array()) else {
                    return json!({ "error": "Missing required 'variables' array argument." })
                        .to_string();
                };
                match self
                    .bulk_set_variables(default_env, default_scope, items)
                    .await
                {
                    Ok(val) => val.to_string(),
                    Err(e) => json!({ "error": e.to_string() }).to_string(),
                }
            }
            "delete_variable" => {
                let env = args.get("env").and_then(|v| v.as_str());
                let Some(name) = args.get("name").and_then(|v| v.as_str()) else {
                    return json!({ "error": "Missing required 'name' argument." }).to_string();
                };
                let scope = args.get("scope").and_then(|v| v.as_str());
                match self.delete_variable(env, name, scope).await {
                    Ok(val) => val.to_string(),
                    Err(e) => json!({ "error": e.to_string() }).to_string(),
                }
            }
            "validate_tls_profile" => {
                let Some(config) = args.get("config").cloned() else {
                    return json!({ "valid": false, "error": "Missing required 'config' object argument." }).to_string();
                };
                match self.validate_tls_profile(config).await {
                    Ok(val) => val.to_string(),
                    Err(e) => json!({ "valid": false, "error": e.to_string() }).to_string(),
                }
            }
            other => {
                if let Some(out) =
                    crate::mcp::testcases::try_handle_testcase_tool(self, other, args).await
                {
                    return out;
                }
                if let Some(out) =
                    crate::mcp::data_sources::try_handle_data_source_tool(self, other, args).await
                {
                    return out;
                }
                json!({ "error": format!("Unknown tool: {}", other) }).to_string()
            }
        }
    }

    async fn validate_dsl(
        &self,
        yaml_str: &str,
        env_override: Option<&str>,
        strict_override: Option<bool>,
        probe: bool,
        probe_timeout: Option<&str>,
    ) -> Value {
        match self {
            McpBackend::Embedded { profiles, .. } => {
                let registry = ProfileRegistry::new(Some(Arc::clone(profiles)), None);
                crate::engine::probe::validate_plan(
                    yaml_str,
                    env_override,
                    &registry,
                    strict_override,
                    probe,
                    probe_timeout,
                )
                .await
            }
            McpBackend::Remote { server_url, client } => {
                let mut payload = json!({ "yaml_content": yaml_str });
                if probe {
                    payload["probe"] = json!(true);
                }
                if let Some(timeout) = probe_timeout {
                    payload["probe_timeout"] = json!(timeout);
                }
                if let Some(obj) = payload.as_object_mut() {
                    if let Some(e) = env_override.map(str::trim).filter(|s| !s.is_empty()) {
                        obj.insert("env".to_string(), json!(e));
                    }
                    if let Some(strict) = strict_override {
                        obj.insert("strict_variables".to_string(), json!(strict));
                    }
                }
                match client
                    .post(format!(
                        "{}/api/v1/tests/validate",
                        server_url.trim_end_matches('/')
                    ))
                    .json(&payload)
                    .send()
                    .await
                {
                    Ok(resp) => match resp.json::<Value>().await {
                        Ok(val) if probe && val["valid"] == true && !val["probes"].is_array() => {
                            json!({"valid":false,"errors":["Remote server did not return live probe results"]})
                        }
                        Ok(val) => val,
                        Err(e) => json!({ "valid": false, "errors": [e.to_string()] }),
                    },
                    Err(e) => json!({ "valid": false, "errors": [e.to_string()] }),
                }
            }
        }
    }

    async fn run_test(
        &self,
        yaml_content: &str,
        wait: bool,
        strict_variables: Option<bool>,
        env_override: Option<&str>,
    ) -> Result<Value> {
        match self {
            McpBackend::Embedded {
                store,
                profiles,
                limiter,
                prometheus,
                ..
            } => {
                let profile_registry =
                    Arc::new(ProfileRegistry::new(Some(Arc::clone(profiles)), None));
                let header = inspect_yaml_header(yaml_content)?;
                let effective_env = normalize_env(
                    env_override
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .or(header.env.as_deref()),
                );
                let resolver = CompositeSecretResolver::with_defaults();
                let resolved_vars = profile_registry
                    .resolve_variables(&effective_env, header.test_namespace.as_deref(), &resolver)
                    .await?;

                let test_plan = TestPlan::from_yaml_str_with_globals(
                    yaml_content,
                    &resolved_vars,
                    strict_variables,
                )?;
                let mut exec_plan = Compiler::compile(&test_plan)?;
                if let Some(strict) = strict_variables {
                    exec_plan.config.strict_variables = strict;
                }
                exec_plan.config.env = effective_env;
                validate_profile_references_with_vars(
                    &exec_plan,
                    &profile_registry,
                    Some(&resolved_vars),
                )?;
                let permit = limiter
                    .try_acquire_with_hint(
                        exec_plan.config.virtual_users,
                        Some(estimated_plan_duration(&exec_plan)),
                    )
                    .map_err(anyhow::Error::new)?;

                let run_id = exec_plan.run_id.clone();
                let namespace = exec_plan.namespace.clone();
                let warnings = exec_plan.warnings.clone();
                let storage_plan = scrub_plan_for_storage(&exec_plan, &resolved_vars.secret_values);
                let plan_json = serde_json::to_string(&storage_plan)?;
                store.store_run(&run_id, &plan_json)?;
                let scrubbed_yaml = crate::engine::context::scrub_secret_substrings(
                    yaml_content,
                    &resolved_vars.secret_values,
                );
                store.store_run_yaml(&run_id, &scrubbed_yaml)?;
                store.set_run_state(&run_id, &serde_json::to_string(&RunState::Submitted)?)?;

                let store_clone = store.clone();
                let prom_opt = prometheus.clone();
                let resolved_arc = Arc::new(resolved_vars);

                if wait {
                    let _permit = permit;
                    let mut manager = RunManager::new(exec_plan, store_clone)
                        .with_profiles(profile_registry)
                        .with_resolved_variables(resolved_arc);
                    if let Some(prom) = prom_opt {
                        manager = manager.with_prometheus(prom);
                    }
                    manager.execute().await?;
                    let mut result = self.get_run_results(&run_id).await?;
                    result["warnings"] = json!(warnings);
                    Ok(result)
                } else {
                    let run_id_bg = run_id.clone();
                    crate::engine::manager::multi_thread_runtime_handle().spawn(async move {
                        let _permit = permit;
                        let mut manager = RunManager::new(exec_plan, store_clone)
                            .with_profiles(profile_registry)
                            .with_resolved_variables(resolved_arc);
                        if let Some(prom) = prom_opt {
                            manager = manager.with_prometheus(prom);
                        }
                        if let Err(e) = manager.execute().await {
                            let secrets = manager
                                .resolved_variables
                                .as_deref()
                                .map_or(&[][..], |v| v.secret_values.as_slice());
                            let scrubbed =
                                crate::profiles::redact_text_secrets(&format!("{e:#}"), secrets);
                            error!(run_id = %run_id_bg, error = %scrubbed, "mcp background run failed");
                        }
                    });
                    Ok(json!({
                        "run_id": run_id,
                        "namespace": namespace,
                        "warnings": warnings,
                        "state": "Submitted"
                    }))
                }
            }
            McpBackend::Remote { server_url, client } => {
                let base = server_url.trim_end_matches('/');
                let submit_url = format!("{}/api/v1/tests/run", base);
                let mut payload = json!({ "yaml_content": yaml_content });
                if let Some(obj) = payload.as_object_mut() {
                    if let Some(strict) = strict_variables {
                        obj.insert("strict_variables".to_string(), json!(strict));
                    }
                    if let Some(env_name) = env_override.map(str::trim).filter(|s| !s.is_empty()) {
                        obj.insert("env".to_string(), json!(env_name));
                    }
                }
                let resp = client.post(&submit_url).json(&payload).send().await?;
                if !resp.status().is_success() {
                    let status = resp.status();
                    let retry_after_hdr = resp
                        .headers()
                        .get(reqwest::header::RETRY_AFTER)
                        .and_then(|v| v.to_str().ok())
                        .and_then(|s| s.trim().parse::<u64>().ok());
                    let body = resp.text().await.unwrap_or_default();
                    if let Some(limit_err) =
                        LimitExceeded::from_http_rejection(status.as_u16(), retry_after_hdr, &body)
                    {
                        return Err(anyhow::Error::new(limit_err));
                    }
                    anyhow::bail!("Server returned {}: {}", status, body);
                }
                let submitted: Value = resp.json().await?;
                let run_id = submitted
                    .get("run_id")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| anyhow::anyhow!("Missing run_id in server response"))?
                    .to_string();

                if !wait {
                    return Ok(submitted);
                }

                let status_url = format!("{}/api/v1/tests/runs/{}", base, run_id);
                let deadline = std::time::Instant::now() + Duration::from_secs(120);
                loop {
                    if std::time::Instant::now() > deadline {
                        anyhow::bail!("Timed out waiting for remote run {}", run_id);
                    }
                    let run_resp = client.get(&status_url).send().await?;
                    if run_resp.status().is_success() {
                        let run_json: Value = run_resp.json().await?;
                        let state_str = run_json
                            .get("state")
                            .map(|s| s.to_string())
                            .unwrap_or_default();
                        if state_str.contains("Completed")
                            || state_str.contains("Failed")
                            || state_str.contains("Cancelled")
                        {
                            break;
                        }
                    }
                    sleep(Duration::from_millis(250)).await;
                }

                let mut result = self.get_run_results(&run_id).await?;
                result["warnings"] = submitted
                    .get("warnings")
                    .cloned()
                    .unwrap_or_else(|| json!([]));
                Ok(result)
            }
        }
    }

    pub async fn get_run_results_public(&self, run_id: &str) -> Result<Value> {
        self.get_run_results(run_id).await
    }

    async fn get_run_results(&self, run_id: &str) -> Result<Value> {
        match self {
            McpBackend::Embedded { store, .. } => {
                let plan_str = store
                    .get_run(run_id)?
                    .ok_or_else(|| anyhow::anyhow!("Run '{}' not found", run_id))?;
                let plan_val: Value = serde_json::from_str(&plan_str).unwrap_or(Value::Null);
                let namespace = plan_val
                    .get("namespace")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();

                let state_str = store
                    .get_run_state(run_id)?
                    .unwrap_or_else(|| "\"Unknown\"".to_string());
                let state_val: Value =
                    serde_json::from_str(&state_str).unwrap_or(Value::String(state_str.clone()));
                let is_active = state_str.contains("Submitted")
                    || state_str.contains("Compiling")
                    || state_str.contains("Pending")
                    || state_str.contains("Queued")
                    || state_str.contains("Running");

                let meta_opt: Option<RunOperationalStats> = store
                    .get_run_meta(run_id)?
                    .and_then(|s| serde_json::from_str(&s).ok());
                let raw_results = store.get_run_results(run_id)?;
                let parsed: Vec<StepResult> = raw_results
                    .iter()
                    .filter_map(|r| serde_json::from_str(r).ok())
                    .collect();

                let summary: crate::metrics::RunSummary = if is_active {
                    let interval = LiveStatsInterval::from_env().unwrap_or_default();
                    if let Ok(Some(live)) =
                        build_live_summary_from_store(store, run_id, interval, chrono::Utc::now())
                            .await
                    {
                        live
                    } else if let Ok(Some(raw_summary)) = store.get_run_summary(run_id)
                        && let Ok(parsed_summary) = serde_json::from_str(&raw_summary)
                    {
                        parsed_summary
                    } else {
                        summarize_results_with_meta(&parsed, meta_opt.as_ref())
                    }
                } else if let Ok(Some(raw_summary)) = store.get_run_summary(run_id)
                    && let Ok(parsed_summary) = serde_json::from_str(&raw_summary)
                {
                    parsed_summary
                } else {
                    summarize_results_with_meta(&parsed, meta_opt.as_ref())
                };

                Ok(json!({
                    "run_id": run_id,
                    "namespace": namespace,
                    "state": state_val,
                    "started_at": summary.started_at,
                    "completed_at": summary.completed_at,
                    "elapsed_ms": summary.elapsed_ms,
                    "resources": summary.resources,
                    "vu_stats": summary.vu_stats,
                    "poll_diagnostics": summary.poll_diagnostics,
                    "adaptive_load": summary.adaptive_load,
                    "rebalance": summary.rebalance,
                    "summary": summary,
                    "results": parsed
                }))
            }
            McpBackend::Remote { server_url, client } => {
                let base = server_url.trim_end_matches('/');
                let run_resp = client
                    .get(format!("{}/api/v1/tests/runs/{}", base, run_id))
                    .send()
                    .await?;
                if !run_resp.status().is_success() {
                    anyhow::bail!("Run '{}' not found (HTTP {})", run_id, run_resp.status());
                }
                let run_val: Value = run_resp.json().await?;
                let state_str = run_val.get("state").and_then(|s| s.as_str()).unwrap_or("");
                let is_active = matches!(
                    state_str,
                    "Submitted" | "Compiling" | "Pending" | "Queued" | "Running"
                );
                let summary_url = if is_active {
                    format!("{}/api/v1/tests/runs/{}/summary?live=true", base, run_id)
                } else {
                    format!("{}/api/v1/tests/runs/{}/summary", base, run_id)
                };
                let summary_val: Value = client.get(summary_url).send().await?.json().await?;
                let results_val: Value = client
                    .get(format!("{}/api/v1/tests/runs/{}/results", base, run_id))
                    .send()
                    .await?
                    .json()
                    .await?;

                Ok(json!({
                    "run_id": run_id,
                    "namespace": run_val.get("plan").and_then(|p| p.get("namespace")).cloned().unwrap_or(Value::Null),
                    "state": run_val.get("state").cloned().unwrap_or(Value::Null),
                    "started_at": summary_val.get("started_at").or_else(|| run_val.get("started_at")).cloned().unwrap_or(Value::Null),
                    "completed_at": summary_val.get("completed_at").or_else(|| run_val.get("completed_at")).cloned().unwrap_or(Value::Null),
                    "elapsed_ms": summary_val.get("elapsed_ms").or_else(|| run_val.get("elapsed_ms")).cloned().unwrap_or(Value::Null),
                    "resources": summary_val.get("resources").or_else(|| run_val.get("resources")).cloned().unwrap_or(Value::Null),
                    "vu_stats": summary_val.get("vu_stats").or_else(|| run_val.get("vu_stats")).cloned().unwrap_or_else(|| Value::Array(Vec::new())),
                    "poll_diagnostics": summary_val.get("poll_diagnostics").or_else(|| run_val.get("poll_diagnostics")).cloned().unwrap_or_else(|| Value::Array(Vec::new())),
                    "adaptive_load": summary_val.get("adaptive_load").cloned().unwrap_or(Value::Null),
                    "rebalance": summary_val.get("rebalance").cloned().unwrap_or(Value::Null),
                    "summary": summary_val,
                    "results": results_val
                }))
            }
        }
    }

    async fn list_runs(&self, filter: &RunListFilter) -> Result<Value> {
        let has_filter = filter.limit.is_some()
            || filter.offset.is_some()
            || filter.namespace.is_some()
            || filter.state.is_some()
            || filter.env.is_some();

        match self {
            McpBackend::Embedded { store, .. } => {
                if has_filter {
                    let page = store.list_runs_paginated(filter)?;
                    return Ok(json!({
                        "runs": page.items,
                        "items": page.items,
                        "total": page.total,
                        "limit": page.limit,
                        "offset": page.offset
                    }));
                }

                let run_ids = store.list_runs()?;
                let interval = LiveStatsInterval::from_env().unwrap_or_default();
                let mut entries = Vec::with_capacity(run_ids.len());
                for id in run_ids {
                    let namespace = store
                        .get_run(&id)?
                        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
                        .and_then(|v| {
                            v.get("namespace")
                                .and_then(|n| n.as_str())
                                .map(str::to_string)
                        })
                        .unwrap_or_default();
                    let state_raw = store.get_run_state(&id)?.unwrap_or_default();
                    let state = serde_json::from_str::<Value>(&state_raw)
                        .unwrap_or_else(|_| Value::String("Unknown".to_string()));
                    let is_active = state.as_str().is_some_and(|s| {
                        matches!(
                            s,
                            "Submitted" | "Compiling" | "Pending" | "Queued" | "Running"
                        )
                    });
                    let mut entry = json!({
                        "run_id": id,
                        "namespace": namespace,
                        "state": state
                    });
                    if is_active {
                        let prog =
                            build_live_summary_from_store(store, &id, interval, chrono::Utc::now())
                                .await
                                .ok()
                                .flatten()
                                .and_then(|s| s.progress)
                                .or_else(|| {
                                    store
                                        .get_run_summary(&id)
                                        .ok()
                                        .flatten()
                                        .and_then(|raw| {
                                            serde_json::from_str::<crate::metrics::RunSummary>(&raw)
                                                .ok()
                                        })
                                        .and_then(|s| s.progress)
                                });
                        if let Some(p) = prog
                            && let Some(obj) = entry.as_object_mut()
                        {
                            obj.insert("progress".to_string(), serde_json::to_value(p)?);
                        }
                    }
                    entries.push(entry);
                }
                Ok(json!({ "runs": entries }))
            }
            McpBackend::Remote { server_url, client } => {
                let base = server_url.trim_end_matches('/');
                if has_filter {
                    let mut url = reqwest::Url::parse(&format!("{}/api/v1/tests/runs", base))?;
                    {
                        let mut qp = url.query_pairs_mut();
                        if let Some(lim) = filter.limit {
                            qp.append_pair("limit", &lim.to_string());
                        }
                        if let Some(off) = filter.offset {
                            qp.append_pair("offset", &off.to_string());
                        }
                        if let Some(ref ns) = filter.namespace {
                            qp.append_pair("namespace", ns);
                        }
                        if let Some(ref st) = filter.state {
                            qp.append_pair("state", st);
                        }
                        if let Some(ref env) = filter.env {
                            qp.append_pair("env", env);
                        }
                    }
                    let page: Value = client
                        .get(url)
                        .send()
                        .await?
                        .error_for_status()?
                        .json()
                        .await?;
                    let items = page.get("items").cloned().unwrap_or_else(|| json!([]));
                    return Ok(json!({
                        "runs": items,
                        "items": page.get("items").cloned().unwrap_or_else(|| json!([])),
                        "total": page.get("total").cloned().unwrap_or_else(|| json!(0)),
                        "limit": page.get("limit").cloned().unwrap_or_else(|| json!(50)),
                        "offset": page.get("offset").cloned().unwrap_or_else(|| json!(0))
                    }));
                }

                let ids: Vec<String> = client
                    .get(format!("{}/api/v1/tests/runs", base))
                    .send()
                    .await?
                    .error_for_status()?
                    .json()
                    .await?;
                let mut entries = Vec::with_capacity(ids.len());
                for id in ids {
                    if let Ok(resp) = client
                        .get(format!("{}/api/v1/tests/runs/{}", base, id))
                        .send()
                        .await
                        && let Ok(val) = resp.json::<Value>().await
                    {
                        let mut entry = json!({
                            "run_id": id,
                            "namespace": val.get("plan").and_then(|p| p.get("namespace")).cloned().unwrap_or(Value::Null),
                            "state": val.get("state").cloned().unwrap_or(Value::Null)
                        });
                        if let Some(prog) = val.get("progress")
                            && !prog.is_null()
                            && let Some(obj) = entry.as_object_mut()
                        {
                            obj.insert("progress".to_string(), prog.clone());
                        }
                        entries.push(entry);
                        continue;
                    }
                    entries.push(json!({ "run_id": id }));
                }
                Ok(json!({ "runs": entries }))
            }
        }
    }

    async fn cancel_run(&self, run_id: &str) -> Result<Value> {
        match self {
            McpBackend::Embedded { store, .. } => {
                if store.get_run(run_id)?.is_none() {
                    anyhow::bail!("Run '{}' not found", run_id);
                }
                store.set_run_state(run_id, &serde_json::to_string(&RunState::Cancelled)?)?;
                Ok(json!({
                    "run_id": run_id,
                    "status": "Cancelled"
                }))
            }
            McpBackend::Remote { server_url, client } => {
                let base = server_url.trim_end_matches('/');
                let resp = client
                    .delete(format!("{}/api/v1/tests/runs/{}", base, run_id))
                    .send()
                    .await?;
                if !resp.status().is_success() {
                    let status = resp.status();
                    let body = resp.text().await.unwrap_or_default();
                    anyhow::bail!("Failed to cancel run ({}): {}", status, body);
                }
                Ok(resp.json().await?)
            }
        }
    }

    async fn get_cluster_status(&self) -> Result<Value> {
        match self {
            McpBackend::Embedded { store, .. } => {
                let topo =
                    crate::cluster::topology::build_cluster_topology(store, chrono::Utc::now())
                        .await?;
                Ok(serde_json::to_value(topo)?)
            }
            McpBackend::Remote { server_url, client } => {
                let base = server_url.trim_end_matches('/');
                let val = client
                    .get(format!("{base}/api/v1/cluster/topology"))
                    .send()
                    .await?
                    .error_for_status()?
                    .json()
                    .await?;
                Ok(val)
            }
        }
    }

    async fn get_concurrency_limits(&self) -> Result<Value> {
        match self {
            McpBackend::Embedded { store, limiter, .. } => {
                if let Err(e) =
                    crate::admin::server::sync_concurrency_limits_from_store(store, limiter).await
                {
                    tracing::warn!("failed syncing concurrency_limits in MCP: {e}");
                }
                Ok(serde_json::to_value(limiter.snapshot())?)
            }
            McpBackend::Remote { server_url, client } => {
                let base = server_url.trim_end_matches('/');
                let resp = client
                    .get(format!("{base}/api/v1/admin/settings/concurrency"))
                    .send()
                    .await?;
                if !resp.status().is_success() {
                    let status = resp.status();
                    let body = resp.text().await.unwrap_or_default();
                    anyhow::bail!("Failed to get concurrency limits ({status}): {body}");
                }
                Ok(resp.json().await?)
            }
        }
    }

    async fn update_concurrency_limits(&self, args: &HashMap<String, Value>) -> Result<Value> {
        let max_runs = match args.get("max_concurrent_runs") {
            Some(v) => {
                let raw = v
                    .as_i64()
                    .ok_or_else(|| anyhow::anyhow!("'max_concurrent_runs' must be an integer"))?;
                if raw <= 0 {
                    anyhow::bail!(
                        "invalid max_concurrent_runs {raw}: expected integer between 1 and {}",
                        crate::engine::config::MAX_CONCURRENT_RUNS_CAP
                    );
                }
                Some(usize::try_from(raw).map_err(|_| {
                    anyhow::anyhow!(
                        "invalid max_concurrent_runs {raw}: exceeds supported integer range"
                    )
                })?)
            }
            None => None,
        };
        let max_vus = match args.get("max_active_vus") {
            Some(v) => {
                let raw = v
                    .as_i64()
                    .ok_or_else(|| anyhow::anyhow!("'max_active_vus' must be an integer"))?;
                if raw <= 0 {
                    anyhow::bail!(
                        "invalid max_active_vus {raw}: expected integer between 1 and {}",
                        crate::engine::config::MAX_ACTIVE_VUS_CAP
                    );
                }
                Some(u32::try_from(raw).map_err(|_| {
                    anyhow::anyhow!(
                        "invalid max_active_vus {raw}: expected integer between 1 and {}",
                        crate::engine::config::MAX_ACTIVE_VUS_CAP
                    )
                })?)
            }
            None => None,
        };
        if max_runs.is_none() && max_vus.is_none() {
            anyhow::bail!("Provide at least one of 'max_concurrent_runs' or 'max_active_vus'");
        }

        match self {
            McpBackend::Embedded { store, limiter, .. } => {
                let next_runs = max_runs.unwrap_or_else(|| limiter.max_concurrent_runs());
                let next_vus = max_vus.unwrap_or_else(|| limiter.max_active_vus());
                crate::engine::config::validate_concurrency_limits(next_runs, next_vus)
                    .map_err(|e| anyhow::anyhow!(e))?;
                let saved = store
                    .set_concurrency_limits_async(next_runs, next_vus, chrono::Utc::now())
                    .await?;
                limiter
                    .update_limits(
                        saved.max_concurrent_runs,
                        saved.max_active_vus,
                        Some(saved.updated_at),
                        "runtime",
                    )
                    .map_err(|e| anyhow::anyhow!(e))?;
                Ok(serde_json::to_value(limiter.snapshot())?)
            }
            McpBackend::Remote { server_url, client } => {
                let base = server_url.trim_end_matches('/');
                let mut payload = serde_json::Map::new();
                if let Some(r) = max_runs {
                    payload.insert("max_concurrent_runs".to_string(), json!(r));
                }
                if let Some(v) = max_vus {
                    payload.insert("max_active_vus".to_string(), json!(v));
                }
                let resp = client
                    .put(format!("{base}/api/v1/admin/settings/concurrency"))
                    .json(&Value::Object(payload))
                    .send()
                    .await?;
                if !resp.status().is_success() {
                    let status = resp.status();
                    let body = resp.text().await.unwrap_or_default();
                    anyhow::bail!("Failed to update concurrency limits ({status}): {body}");
                }
                Ok(resp.json().await?)
            }
        }
    }

    async fn get_flight_limits(&self) -> Result<Value> {
        match self {
            McpBackend::Embedded { store, .. } => {
                let persisted = store.get_flight_limits_async().await?;
                if let Some(ref p) = persisted {
                    let _ =
                        crate::engine::config::set_current_flight_limits(p.max_bytes, p.max_rows);
                }
                let active = crate::engine::config::current_flight_limits();
                Ok(json!({
                    "max_bytes": active.max_bytes,
                    "max_rows": active.max_rows,
                    "default_max_bytes": crate::engine::config::DEFAULT_FLIGHT_MAX_BYTES,
                    "min_max_bytes": crate::engine::config::MIN_FLIGHT_MAX_BYTES,
                    "max_bytes_cap": crate::engine::config::MAX_FLIGHT_MAX_BYTES_CAP,
                    "max_rows_cap": crate::engine::config::MAX_FLIGHT_MAX_ROWS_CAP,
                    "source": if persisted.is_some() { "persisted" } else { "default" },
                    "updated_at": persisted.map(|p| p.updated_at),
                }))
            }
            McpBackend::Remote { server_url, client } => {
                let base = server_url.trim_end_matches('/');
                let resp = client
                    .get(format!("{base}/api/v1/admin/settings/flight"))
                    .send()
                    .await?;
                if !resp.status().is_success() {
                    let status = resp.status();
                    let body = resp.text().await.unwrap_or_default();
                    anyhow::bail!("Failed to get Arrow Flight limits ({status}): {body}");
                }
                Ok(resp.json().await?)
            }
        }
    }

    async fn update_flight_limits(&self, args: &HashMap<String, Value>) -> Result<Value> {
        let max_bytes = match args.get("max_bytes") {
            Some(v) => {
                let raw = v
                    .as_u64()
                    .ok_or_else(|| anyhow::anyhow!("'max_bytes' must be a positive integer"))?;
                Some(raw)
            }
            None => None,
        };
        let clear_max_rows = args
            .get("clear_max_rows")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let max_rows = match args.get("max_rows") {
            Some(Value::Null) => None,
            Some(v) => {
                let raw = v
                    .as_u64()
                    .ok_or_else(|| anyhow::anyhow!("'max_rows' must be a positive integer"))?;
                Some(usize::try_from(raw).map_err(|_| anyhow::anyhow!("'max_rows' overflow"))?)
            }
            None => None,
        };
        if max_bytes.is_none() && max_rows.is_none() && !clear_max_rows {
            anyhow::bail!("Provide at least one of 'max_bytes', 'max_rows', or 'clear_max_rows'");
        }
        match self {
            McpBackend::Embedded { store, .. } => {
                let current = crate::engine::config::current_flight_limits();
                let next_bytes = max_bytes.unwrap_or(current.max_bytes);
                let next_rows = if clear_max_rows {
                    None
                } else if max_rows.is_some() {
                    max_rows
                } else {
                    current.max_rows
                };
                crate::engine::config::validate_flight_limits(next_bytes, next_rows)
                    .map_err(|e| anyhow::anyhow!(e))?;
                let saved = store
                    .set_flight_limits_async(next_bytes, next_rows, chrono::Utc::now())
                    .await?;
                crate::engine::config::set_current_flight_limits(saved.max_bytes, saved.max_rows)
                    .map_err(|e| anyhow::anyhow!(e))?;
                Ok(json!({
                    "max_bytes": saved.max_bytes,
                    "max_rows": saved.max_rows,
                    "default_max_bytes": crate::engine::config::DEFAULT_FLIGHT_MAX_BYTES,
                    "min_max_bytes": crate::engine::config::MIN_FLIGHT_MAX_BYTES,
                    "max_bytes_cap": crate::engine::config::MAX_FLIGHT_MAX_BYTES_CAP,
                    "max_rows_cap": crate::engine::config::MAX_FLIGHT_MAX_ROWS_CAP,
                    "source": "persisted",
                    "updated_at": saved.updated_at,
                }))
            }
            McpBackend::Remote { server_url, client } => {
                let base = server_url.trim_end_matches('/');
                let mut payload = serde_json::Map::new();
                if let Some(b) = max_bytes {
                    payload.insert("max_bytes".to_string(), json!(b));
                }
                if let Some(r) = max_rows {
                    payload.insert("max_rows".to_string(), json!(r));
                }
                if clear_max_rows {
                    payload.insert("clear_max_rows".to_string(), json!(true));
                }
                let resp = client
                    .put(format!("{base}/api/v1/admin/settings/flight"))
                    .json(&Value::Object(payload))
                    .send()
                    .await?;
                if !resp.status().is_success() {
                    let status = resp.status();
                    let body = resp.text().await.unwrap_or_default();
                    anyhow::bail!("Failed to update Arrow Flight limits ({status}): {body}");
                }
                Ok(resp.json().await?)
            }
        }
    }

    async fn compare_results(&self, args: &HashMap<String, Value>) -> Result<Value> {
        let Some(kind) = args.get("kind").and_then(|v| v.as_str()) else {
            anyhow::bail!(
                "Missing required 'kind' string argument ('run', 'test_case', or 'suite')"
            );
        };
        let Some(left_id) = args.get("left_id").and_then(|v| v.as_str()) else {
            anyhow::bail!("Missing required 'left_id' string argument");
        };
        let Some(right_id) = args.get("right_id").and_then(|v| v.as_str()) else {
            anyhow::bail!("Missing required 'right_id' string argument");
        };
        let left_version = args
            .get("left_version")
            .and_then(|v| v.as_u64())
            .map(|n| n as u32);
        let right_version = args
            .get("right_version")
            .and_then(|v| v.as_u64())
            .map(|n| n as u32);
        let left_run_id = args
            .get("left_run_id")
            .and_then(|v| v.as_str())
            .map(str::to_string);
        let right_run_id = args
            .get("right_run_id")
            .and_then(|v| v.as_str())
            .map(str::to_string);
        let include_ai_summary = args.get("include_ai_summary").and_then(|v| v.as_bool());

        match self {
            McpBackend::Embedded {
                store,
                profiles,
                testcases,
                ..
            } => {
                let (ai_cfg, _) =
                    crate::metrics::load_ai_provider_settings(store, profiles.cipher()).await;
                let req = crate::metrics::CompareRequest {
                    kind: kind.to_string(),
                    left_id: left_id.to_string(),
                    right_id: right_id.to_string(),
                    left_version,
                    right_version,
                    left_run_id,
                    right_run_id,
                    include_ai_summary,
                    thresholds: None,
                };
                let report =
                    crate::metrics::compare_targets(store, testcases, &ai_cfg, &req).await?;
                Ok(serde_json::to_value(report)?)
            }
            McpBackend::Remote { server_url, client } => {
                let base = server_url.trim_end_matches('/');
                let body = json!({
                    "kind": kind,
                    "left_id": left_id,
                    "right_id": right_id,
                    "left_version": left_version,
                    "right_version": right_version,
                    "left_run_id": left_run_id,
                    "right_run_id": right_run_id,
                    "include_ai_summary": include_ai_summary,
                });
                let resp = client
                    .post(format!("{base}/api/v1/tests/compare"))
                    .json(&body)
                    .send()
                    .await?;
                if !resp.status().is_success() {
                    let status = resp.status();
                    let err_body = resp.text().await.unwrap_or_default();
                    anyhow::bail!("Comparison failed ({status}): {err_body}");
                }
                Ok(resp.json().await?)
            }
        }
    }

    async fn list_profiles(
        &self,
        env: Option<&str>,
        kind: Option<&str>,
        scope: Option<&str>,
    ) -> Result<Value> {
        match self {
            McpBackend::Embedded { profiles, .. } => {
                let k_opt = kind.map(str::parse::<ProfileKind>).transpose()?;
                let mut out = Vec::new();
                if k_opt.is_none() || k_opt == Some(ProfileKind::Auth) {
                    for p in profiles.list_auth(env)? {
                        let mut v = serde_json::to_value(p)?;
                        if let Some(obj) = v.as_object_mut() {
                            obj.insert("kind".to_string(), json!("auth"));
                        }
                        out.push(v);
                    }
                }
                if k_opt.is_none() || k_opt == Some(ProfileKind::Tls) {
                    for p in profiles.list_tls(env)? {
                        let mut v = serde_json::to_value(p)?;
                        if let Some(obj) = v.as_object_mut() {
                            obj.insert("kind".to_string(), json!("tls"));
                        }
                        out.push(v);
                    }
                }
                if k_opt.is_none() || k_opt == Some(ProfileKind::Connections) {
                    for p in profiles.list_connections(env)? {
                        let mut v = serde_json::to_value(p)?;
                        if let Some(obj) = v.as_object_mut() {
                            obj.insert("kind".to_string(), json!("connections"));
                        }
                        out.push(v);
                    }
                }
                if k_opt.is_none() || k_opt == Some(ProfileKind::Variables) {
                    for p in profiles.list_variables(env, scope)? {
                        let mut v = serde_json::to_value(p)?;
                        if let Some(obj) = v.as_object_mut() {
                            obj.insert("kind".to_string(), json!("variables"));
                        }
                        out.push(v);
                    }
                }
                Ok(json!({
                    "environments": profiles.list_environments()?,
                    "profiles": out
                }))
            }
            McpBackend::Remote { server_url, client } => {
                let base = server_url.trim_end_matches('/');
                let envs: Vec<Value> = client
                    .get(format!("{base}/api/v1/environments"))
                    .send()
                    .await?
                    .error_for_status()?
                    .json()
                    .await?;
                let target_envs: Vec<String> = match env {
                    Some(e) => vec![e.to_string()],
                    None => envs
                        .iter()
                        .filter_map(|e| e.get("name").and_then(|v| v.as_str()).map(str::to_string))
                        .collect(),
                };
                let kinds: Vec<ProfileKind> = match kind {
                    Some(k) => vec![k.parse()?],
                    None => vec![
                        ProfileKind::Auth,
                        ProfileKind::Tls,
                        ProfileKind::Connections,
                        ProfileKind::Variables,
                    ],
                };
                let mut out = Vec::new();
                for env_name in target_envs {
                    for k in &kinds {
                        let mut url =
                            format!("{base}/api/v1/environments/{env_name}/{}", k.as_str());
                        if *k == ProfileKind::Variables
                            && let Some(sc) = scope.map(str::trim).filter(|s| !s.is_empty())
                        {
                            url.push_str(&format!(
                                "?scope={}",
                                url::form_urlencoded::byte_serialize(sc.as_bytes())
                                    .collect::<String>()
                            ));
                        }
                        let resp = client.get(url).send().await?;
                        if resp.status().is_success() {
                            let arr: Vec<Value> = resp.json().await?;
                            for mut item in arr {
                                if let Some(obj) = item.as_object_mut() {
                                    obj.insert("kind".to_string(), json!(k.as_str()));
                                }
                                out.push(item);
                            }
                        }
                    }
                }
                Ok(json!({
                    "environments": envs,
                    "profiles": out
                }))
            }
        }
    }

    async fn create_profile(
        &self,
        env: Option<&str>,
        kind_raw: &str,
        name: &str,
        mut config: Value,
        scope: Option<&str>,
    ) -> Result<Value> {
        let kind: ProfileKind = kind_raw.parse()?;
        if kind == ProfileKind::Variables
            && let Some(sc) = scope.map(str::trim).filter(|s| !s.is_empty())
            && let Some(obj) = config.as_object_mut()
            && !obj.contains_key("scope")
        {
            obj.insert("scope".to_string(), json!(sc));
        }
        match self {
            McpBackend::Embedded { profiles, .. } => {
                let view = match kind {
                    ProfileKind::Auth => {
                        let spec: AuthProfile = serde_json::from_value(config)?;
                        serde_json::to_value(profiles.create_auth(env, name, spec)?)?
                    }
                    ProfileKind::Tls => {
                        let spec: TlsProfile = serde_json::from_value(config)?;
                        serde_json::to_value(profiles.create_tls(env, name, spec)?)?
                    }
                    ProfileKind::Connections => {
                        let spec: ConnectionProfile = serde_json::from_value(config)?;
                        serde_json::to_value(profiles.create_connection(env, name, spec)?)?
                    }
                    ProfileKind::Variables => {
                        let spec = parse_mcp_variable_profile(config)?;
                        serde_json::to_value(profiles.create_variable(env, name, spec)?)?
                    }
                };
                Ok(view)
            }
            McpBackend::Remote { server_url, client } => {
                let env_name = env.unwrap_or("default");
                if let Some(obj) = config.as_object_mut() {
                    obj.insert("name".to_string(), json!(name));
                }
                let resp = client
                    .post(format!(
                        "{}/api/v1/environments/{env_name}/{}",
                        server_url.trim_end_matches('/'),
                        kind.as_str()
                    ))
                    .json(&config)
                    .send()
                    .await?;
                let status = resp.status();
                let text = resp.text().await?;
                if !status.is_success() {
                    anyhow::bail!("HTTP {}: {}", status.as_u16(), text);
                }
                Ok(serde_json::from_str(&text)?)
            }
        }
    }

    async fn update_profile(
        &self,
        env: Option<&str>,
        kind_raw: &str,
        name: &str,
        mut config: Value,
        scope: Option<&str>,
    ) -> Result<Value> {
        let kind: ProfileKind = kind_raw.parse()?;
        if kind == ProfileKind::Variables
            && let Some(sc) = scope.map(str::trim).filter(|s| !s.is_empty())
            && let Some(obj) = config.as_object_mut()
            && !obj.contains_key("scope")
        {
            obj.insert("scope".to_string(), json!(sc));
        }
        match self {
            McpBackend::Embedded { profiles, .. } => {
                let view = match kind {
                    ProfileKind::Auth => {
                        let spec: AuthProfile = serde_json::from_value(config)?;
                        serde_json::to_value(profiles.update_auth(env, name, spec)?)?
                    }
                    ProfileKind::Tls => {
                        let spec: TlsProfile = serde_json::from_value(config)?;
                        serde_json::to_value(profiles.update_tls(env, name, spec)?)?
                    }
                    ProfileKind::Connections => {
                        let spec: ConnectionProfile = serde_json::from_value(config)?;
                        serde_json::to_value(profiles.update_connection(env, name, spec)?)?
                    }
                    ProfileKind::Variables => {
                        let spec = parse_mcp_variable_profile(config)?;
                        serde_json::to_value(profiles.update_variable(env, scope, name, spec)?)?
                    }
                };
                Ok(view)
            }
            McpBackend::Remote { server_url, client } => {
                let env_name = env.unwrap_or("default");
                let mut url = format!(
                    "{}/api/v1/environments/{env_name}/{}/{name}",
                    server_url.trim_end_matches('/'),
                    kind.as_str()
                );
                if kind == ProfileKind::Variables
                    && let Some(sc) = scope
                        .or_else(|| config.get("scope").and_then(|v| v.as_str()))
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                {
                    url.push_str(&format!(
                        "?scope={}",
                        url::form_urlencoded::byte_serialize(sc.as_bytes()).collect::<String>()
                    ));
                }
                let resp = client.put(url).json(&config).send().await?;
                let status = resp.status();
                let text = resp.text().await?;
                if !status.is_success() {
                    anyhow::bail!("HTTP {}: {}", status.as_u16(), text);
                }
                Ok(serde_json::from_str(&text)?)
            }
        }
    }

    async fn delete_profile(
        &self,
        env: Option<&str>,
        kind_raw: &str,
        name: &str,
        force: bool,
        scope: Option<&str>,
    ) -> Result<Value> {
        let kind: ProfileKind = kind_raw.parse()?;
        match self {
            McpBackend::Embedded { profiles, .. } => {
                if kind == ProfileKind::Variables {
                    profiles.delete_variable(env, scope, name)?;
                } else {
                    profiles.delete(env, kind, name, force)?;
                }
                Ok(json!({
                    "deleted": true,
                    "env": env.unwrap_or("default"),
                    "kind": kind.as_str(),
                    "name": name
                }))
            }
            McpBackend::Remote { server_url, client } => {
                let env_name = env.unwrap_or("default");
                let mut url = format!(
                    "{}/api/v1/environments/{env_name}/{}/{name}?force={force}",
                    server_url.trim_end_matches('/'),
                    kind.as_str()
                );
                if kind == ProfileKind::Variables
                    && let Some(sc) = scope.map(str::trim).filter(|s| !s.is_empty())
                {
                    url.push_str(&format!(
                        "&scope={}",
                        url::form_urlencoded::byte_serialize(sc.as_bytes()).collect::<String>()
                    ));
                }
                let resp = client.delete(url).send().await?;
                let status = resp.status();
                let text = resp.text().await?;
                if !status.is_success() {
                    anyhow::bail!("HTTP {}: {}", status.as_u16(), text);
                }
                Ok(serde_json::from_str(&text)?)
            }
        }
    }

    async fn list_variables(&self, env: Option<&str>, scope: Option<&str>) -> Result<Value> {
        let mut res = self.list_profiles(env, Some("variables"), scope).await?;
        let environments = res
            .get("environments")
            .cloned()
            .unwrap_or_else(|| json!([]));
        let variables = res
            .as_object_mut()
            .and_then(|obj| obj.remove("profiles"))
            .unwrap_or_else(|| json!([]));
        let count = variables.as_array().map_or(0, Vec::len);
        Ok(json!({
            "environments": environments,
            "variables": variables,
            "count": count
        }))
    }

    async fn set_variable(
        &self,
        env: Option<&str>,
        name: &str,
        value: Value,
        scope: Option<&str>,
        secret: bool,
        description: Option<&str>,
    ) -> Result<Value> {
        let clean_name = name.trim();
        if clean_name.is_empty() {
            anyhow::bail!("Variable 'name' cannot be empty");
        }
        let norm_scope = scope
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("*");
        let mut payload = json!({
            "value": value,
            "scope": norm_scope,
            "secret": secret,
        });
        if let Some(desc) = description.map(str::trim).filter(|s| !s.is_empty())
            && let Some(obj) = payload.as_object_mut()
        {
            obj.insert("description".to_string(), json!(desc));
        }

        match self {
            McpBackend::Embedded { profiles, .. } => {
                let spec = parse_mcp_variable_profile(payload)?;
                let view = profiles.upsert_variable(env, clean_name, spec)?;
                let mut val = serde_json::to_value(view)?;
                if let Some(obj) = val.as_object_mut() {
                    obj.insert("kind".to_string(), json!("variables"));
                }
                Ok(val)
            }
            McpBackend::Remote { server_url, client } => {
                let env_name = env
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or("default");
                let base = server_url.trim_end_matches('/');
                let encoded_env: String =
                    url::form_urlencoded::byte_serialize(env_name.as_bytes()).collect();
                let encoded_name: String =
                    url::form_urlencoded::byte_serialize(clean_name.as_bytes()).collect();
                let encoded_scope: String =
                    url::form_urlencoded::byte_serialize(norm_scope.as_bytes()).collect();
                let put_url = format!(
                    "{base}/api/v1/environments/{encoded_env}/variables/{encoded_name}?scope={encoded_scope}"
                );
                let put_resp = client.put(&put_url).json(&payload).send().await?;
                let resp = if put_resp.status() == reqwest::StatusCode::NOT_FOUND {
                    let mut post_payload = payload.clone();
                    if let Some(obj) = post_payload.as_object_mut() {
                        obj.insert("name".to_string(), json!(clean_name));
                    }
                    let post_url = format!("{base}/api/v1/environments/{encoded_env}/variables");
                    client.post(&post_url).json(&post_payload).send().await?
                } else {
                    put_resp
                };
                let status = resp.status();
                let text = resp.text().await?;
                if !status.is_success() {
                    anyhow::bail!("HTTP {}: {}", status.as_u16(), text);
                }
                let mut val: Value = serde_json::from_str(&text)?;
                if let Some(obj) = val.as_object_mut() {
                    obj.insert("kind".to_string(), json!("variables"));
                }
                Ok(val)
            }
        }
    }

    async fn bulk_set_variables(
        &self,
        default_env: Option<&str>,
        default_scope: Option<&str>,
        items: &[Value],
    ) -> Result<Value> {
        let fallback_env = default_env
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("default");
        let fallback_scope = default_scope
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("*");

        let mut results = Vec::new();
        let mut errors = Vec::new();

        for (index, item) in items.iter().enumerate() {
            let Some(obj) = item.as_object() else {
                errors.push(json!({
                    "index": index,
                    "name": "",
                    "env": fallback_env,
                    "scope": fallback_scope,
                    "error": "Each item in 'variables' must be an object with 'name' and 'value'."
                }));
                continue;
            };
            let item_env = obj
                .get("env")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(fallback_env);
            let item_scope = obj
                .get("scope")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(fallback_scope);
            let Some(item_name) = obj
                .get("name")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                errors.push(json!({
                    "index": index,
                    "name": "",
                    "env": item_env,
                    "scope": item_scope,
                    "error": "Variable item is missing a non-empty 'name' string."
                }));
                continue;
            };
            let Some(item_val) = obj.get("value").cloned() else {
                errors.push(json!({
                    "index": index,
                    "name": item_name,
                    "env": item_env,
                    "scope": item_scope,
                    "error": "Variable item is missing required 'value'."
                }));
                continue;
            };
            let secret = obj.get("secret").and_then(|v| v.as_bool()).unwrap_or(false);
            let description = obj.get("description").and_then(|v| v.as_str());

            match self
                .set_variable(
                    Some(item_env),
                    item_name,
                    item_val,
                    Some(item_scope),
                    secret,
                    description,
                )
                .await
            {
                Ok(view) => results.push(view),
                Err(e) => errors.push(json!({
                    "index": index,
                    "name": item_name,
                    "env": item_env,
                    "scope": item_scope,
                    "error": e.to_string()
                })),
            }
        }

        Ok(json!({
            "env": fallback_env,
            "total": items.len(),
            "succeeded": results.len(),
            "failed": errors.len(),
            "results": results,
            "errors": errors
        }))
    }

    async fn delete_variable(
        &self,
        env: Option<&str>,
        name: &str,
        scope: Option<&str>,
    ) -> Result<Value> {
        let mut res = self
            .delete_profile(env, "variables", name, false, scope)
            .await?;
        let effective_scope = scope
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("*");
        if let Some(obj) = res.as_object_mut() {
            obj.insert("scope".to_string(), json!(effective_scope));
        }
        Ok(res)
    }

    async fn validate_tls_profile(&self, config: Value) -> Result<Value> {
        match self {
            McpBackend::Embedded { .. } => {
                let tls: TlsProfile = serde_json::from_value(config)?;
                let meta = tls.validate()?;
                Ok(json!({
                    "valid": true,
                    "metadata": meta
                }))
            }
            McpBackend::Remote { server_url, client } => {
                let resp = client
                    .post(format!(
                        "{}/api/v1/profiles/validate-tls",
                        server_url.trim_end_matches('/')
                    ))
                    .json(&config)
                    .send()
                    .await?;
                let text = resp.text().await?;
                Ok(serde_json::from_str(&text)?)
            }
        }
    }
}

fn parse_mcp_variable_profile(val: Value) -> Result<VariableProfile> {
    if let Ok(profile) = serde_json::from_value::<VariableProfile>(val.clone()) {
        return Ok(profile);
    }
    let obj = serde_json::from_value::<VariableYamlObject>(val)?;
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

pub fn validate_dsl_payload(yaml_str: &str) -> Value {
    crate::engine::compiler::validate_plan_full(yaml_str, None, &ProfileRegistry::empty(), None)
        .unwrap_or_else(|e| json!({"valid": false, "errors": [e.to_string()], "unknown_keys": []}))
}

pub fn build_templates_payload(category: &str) -> String {
    let guidance = "Sequence Diagram / Business Case Mapping Guide:\n\
        1. Map each actor-to-service arrow to a step in `scenario:`.\n\
        2. For unimplemented/pre-implementation services, set `config.mock_strategy: required` (or `auto`) and define `mock.response` or stateful `mock.responses`.\n\
        3. Use `extract:` to pass IDs/tokens across arrows (`${var}`) and `validate:` for business assertions.\n\
        4. Use `on_success`/`on_failure` for alternative flows and `mock.behavior.error_rate` + `retry` for resilience/load tests.\n\
        5. For large datasets, call `list_data_sources`, `upload_data_source`, `inspect_data_source`, and `suggest_data_feed_config` first, then bind via `path: \"dataset://<name>\"`.\n\
        6. Always call `validate_dsl` before `run_test`.";

    let pre_impl_yaml = r#"test: orders.pre_implementation_checkout
description: Pre-implementation checkout sequence with mocked Inventory and Payment services
config:
  mode: realtime
  mock_strategy: required
  virtual_users: 1
  timeout: 30s
scenario:
  - name: reserve_inventory
    protocol: https
    endpoint: /api/inventory/reserve
    method: POST
    body:
      sku: "SKU-100"
      quantity: 2
    mock:
      response:
        status: 200
        body:
          reservationId: "${$faker.uuid()}"
          reservedQuantity: "${$request.body.quantity}"
          available: true
    extract:
      reservationId: response.body.reservationId
    validate:
      - response.status == 200
      - json.available == true
    on_failure: release_inventory

  - name: charge_payment
    protocol: https
    endpoint: /api/payments/charge
    method: POST
    body:
      reservationId: "${reservationId}"
      amount: 149.99
    mock:
      responses:
        - status: 200
          body:
            transactionId: "${$faker.uuid()}"
            status: "approved"
            amount: "${$request.body.amount}"
      on_exhausted: repeat_last
    extract:
      transactionId: response.body.transactionId
    validate:
      - response.status == 200
      - json.status == "approved"
    on_failure: release_inventory

  - name: release_inventory
    protocol: script
    script: |
      context.compensated = "true";
"#;

    let functional_yaml = r#"test: orders.functional_flow
description: Functional API verification with Rhai transformation and branching
config:
  mock_strategy: auto
  virtual_users: 1
  timeout: 30s
scenario:
  - name: create_quote
    protocol: http
    endpoint: http://localhost:8081/api/quotes
    method: POST
    body:
      amount: 200
    mock:
      response:
        status: 201
        body:
          quoteId: "${$faker.uuid()}"
          subtotal: "${$request.body.amount}"
    extract:
      quoteId: json.quoteId
      subtotal: json.subtotal
    validate:
      - response.status == 201

  - name: apply_discount
    protocol: script
    script: |
      let sub = parse_int(context.subtotal);
      let final_total = sub - 25;
      context.final_total = final_total.to_string();
    on_success: confirm_order

  - name: confirm_order
    protocol: http
    endpoint: http://localhost:8081/api/orders
    method: POST
    body:
      quoteId: "${quoteId}"
      total: "${final_total}"
    mock:
      response:
        status: 200
        body:
          confirmed: true
          orderId: "${$faker.uuid()}"
    validate:
      - response.status == 200
      - json.confirmed == true
"#;

    let load_chaos_yaml = r#"test: payments.load_chaos_resilience
description: Multi-VU load and chaos test with dataset:// memory-mapped feed leasing and retry recovery
config:
  mode: realtime
  mock_strategy: required
  virtual_users: 10
  duration: 30s
  step_timeout: 5s
data_sources:
  - name: customers
    source: csv
    path: "dataset://users_prod"
    sampling: shuffle
    sample_size: 1000000
    max_uses: 3
    lease_batch_size: 5000
    on_exhausted: stop_vu
scenario:
  - name: flaky_gateway
    protocol: https
    endpoint: /api/gateway/authorize
    method: POST
    body:
      customerId: "${$customers.id}"
    retry:
      max_attempts: 4
      backoff: exponential
      delay: 20ms
    mock:
      behavior:
        error_rate: 0.25
        error_response:
          status: 503
          body:
            error: "Service Unavailable"
        latency:
          distribution: uniform
          min: 10ms
          max: 40ms
      response:
        status: 200
        body:
          authorized: true
          authCode: "${$faker.uuid()}"
    validate:
      - response.status == 200
      - json.authorized == true
"#;

    let multi_protocol_yaml = r#"test: orders.multi_protocol_e2e
description: End-to-end HTTP -> Postgres -> Kafka -> Cassandra validation with dataset:// feed
config:
  mock_strategy: auto
  virtual_users: 1
  timeout: 30s
data_sources:
  - name: orders_feed
    source: json
    path: "dataset://orders_seed"
    sampling: sequential
    max_uses: 1
    lease_batch_size: 500
    on_exhausted: fail
scenario:
  - name: place_order_http
    protocol: http
    endpoint: http://localhost:8082/post
    method: POST
    body:
      orderId: "${$faker.uuid()}"
      sku: "${$orders_feed.sku}"
    extract:
      orderId: json.json.orderId
    validate:
      - response.status == 200

  - name: verify_postgres
    protocol: postgres
    connection: "postgres://user:pass@localhost:5432/atlasuri_db"
    query: "SELECT 1 AS ok"
    validate:
      - json.row_count > 0

  - name: emit_kafka_event
    protocol: kafka
    connection: "localhost:9092"
    topic: "orders.placed"
    body:
      orderId: "${orderId}"
"#;

    let payload = match category {
        "pre_implementation_mock" => json!({
            "guidance": guidance,
            "templates": { "pre_implementation_mock": pre_impl_yaml }
        }),
        "functional" => json!({
            "guidance": guidance,
            "templates": { "functional": functional_yaml }
        }),
        "load" | "chaos" => json!({
            "guidance": guidance,
            "templates": { "load_chaos": load_chaos_yaml }
        }),
        "multi_protocol" => json!({
            "guidance": guidance,
            "templates": { "multi_protocol": multi_protocol_yaml }
        }),
        _ => json!({
            "guidance": guidance,
            "templates": {
                "pre_implementation_mock": pre_impl_yaml,
                "functional": functional_yaml,
                "load_chaos": load_chaos_yaml,
                "multi_protocol": multi_protocol_yaml
            }
        }),
    };

    payload.to_string()
}

type CoreToolHandler =
    fn(CallToolRequest) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>>;

/// Returns tool definitions and handlers for environment profiles (`auth`, `tls`, `connections`, `variables`)
/// and dedicated environment/global variable operations (`list_variables`, `set_variable`, `bulk_set_variables`, `delete_variable`).
pub fn profile_and_variable_tool_registrations() -> Vec<(Tool, CoreToolHandler)> {
    let variable_value_schema = json!({
        "description": "Typed variable value: scalar string/integer/number/boolean (e.g. 'https://api.dev.local', 4, 1.5, true) or tagged object {\"type\":\"string\"|\"integer\"|\"float\"|\"bool\",\"value\":...} (use tagged string for numeric IDs with leading zeros like '00123')."
    });

    let variable_item_schema = json!({
        "type": "object",
        "properties": {
            "env": {
                "type": "string",
                "description": "Environment namespace (e.g. 'default', 'dev', 'stage', 'prod'). Falls back to top-level 'env' or 'default'."
            },
            "name": {
                "type": "string",
                "description": "Unique variable identifier (e.g. 'base_url', 'api_key', 'virtual_users'). Reference in DSL via '{{name}}' or '{{global.name}}'."
            },
            "value": variable_value_schema,
            "scope": {
                "type": "string",
                "description": "Optional dotted namespace scope ('*' for environment-global, or test prefix like 'payments' or 'payments.checkout'). Defaults to top-level 'scope' or '*'."
            },
            "secret": {
                "type": "boolean",
                "description": "When true, encrypts the string value at rest (AES-256-GCM), masks API/MCP reads as '[REDACTED]', and scrubs values from persisted traces (default: false)."
            },
            "description": {
                "type": "string",
                "description": "Optional human-readable description for this variable."
            }
        },
        "required": ["name", "value"]
    });

    vec![
        (
            Tool {
                name: "list_profiles".to_string(),
                description: Some(
                    "List environment namespaces and secret-masked auth, TLS, connection, and global/environment variable profiles (use kind='variables' for variables, or use dedicated list_variables)."
                        .to_string(),
                ),
                input_schema: json!({
                    "type": "object",
                    "properties": {
                        "env": { "type": "string", "description": "Optional environment filter (e.g. 'dev', 'stage', 'prod', 'default')." },
                        "kind": { "type": "string", "enum": ["auth", "tls", "connections", "variables"], "description": "Optional profile kind filter ('variables' returns environment/global variables)." },
                        "scope": { "type": "string", "description": "Optional variable scope filter when kind is 'variables' (e.g. '*', 'payments', 'payments.checkout')." }
                    }
                }),
                annotations: None,
            },
            tool_list_profiles,
        ),
        (
            Tool {
                name: "create_profile".to_string(),
                description: Some(
                    "Create an auth, TLS, connection, or environment/global variable profile (`kind='variables'`) in an environment namespace. For environment variables (`set_variable` / `bulk_set_variables` are also available), set `config` to `{\"value\": <scalar or {\"type\":\"string\"|\"integer\"|\"float\"|\"bool\",\"value\":...}>, \"scope\": \"*\", \"secret\": false, \"description\": \"...\"}`."
                        .to_string(),
                ),
                input_schema: json!({
                    "type": "object",
                    "properties": {
                        "env": { "type": "string", "description": "Environment namespace (e.g. 'dev', 'stage', 'prod'; defaults to 'default')." },
                        "kind": { "type": "string", "enum": ["auth", "tls", "connections", "variables"], "description": "Profile category. Use 'variables' to store scoped environment/global variables referenced via {{var}} or {{global.var}}." },
                        "name": { "type": "string", "description": "Unique profile or variable identifier." },
                        "scope": { "type": "string", "description": "Optional dotted variable scope when kind is 'variables' ('*' for environment-global or prefix like 'payments.checkout'; defaults to '*')." },
                        "config": {
                            "type": "object",
                            "description": "Configuration payload. For kind='auth': AuthProfile (`type`: 'bearer'|'basic'|'api_key'|'oauth2_client_credentials'|'token_endpoint'). For kind='tls': TlsProfile (`ca_cert`/`client_cert`/`client_key`). For kind='connections': ConnectionProfile (`protocol`, `base_url`/`endpoint`/`url`, `auth_profile`, `tls_profile`, `headers`). For kind='variables': `{\"value\": <scalar or {\"type\":...,\"value\":...}>, \"scope\": \"*\", \"secret\": false, \"description\": \"...\"}`.",
                            "properties": {
                                "value": { "description": "Required when kind='variables'. Scalar string/number/boolean or typed object {\"type\":\"string\"|\"integer\"|\"float\"|\"bool\",\"value\":...}." },
                                "scope": { "type": "string", "description": "Variable scope when kind='variables' (defaults to '*')." },
                                "secret": { "type": "boolean", "description": "When kind='variables', encrypts value at rest and redacts traces/reads." },
                                "description": { "type": "string", "description": "Optional description for variable profiles." },
                                "protocol": { "type": "string", "description": "Connection protocol when kind='connections' ('http'|'https'|'grpc'|'postgres'|'ldap'|'kafka'|'cassandra'). 'https' is an alias for 'http'; base_url selects the scheme." },
                                "base_url": { "type": "string", "description": "Base HTTP URL when kind='connections'." },
                                "type": { "type": "string", "description": "Auth scheme when kind='auth'." }
                            }
                        }
                    },
                    "required": ["kind", "name", "config"]
                }),
                annotations: None,
            },
            tool_create_profile,
        ),
        (
            Tool {
                name: "update_profile".to_string(),
                description: Some(
                    "Update an existing auth, TLS, connection, or environment/global variable profile (`kind='variables'`). Preserves existing secrets when omitted or set to '[REDACTED]'. For variables, `config` uses `{\"value\": ..., \"scope\": \"*\", \"secret\": false, \"description\": \"...\"}`."
                        .to_string(),
                ),
                input_schema: json!({
                    "type": "object",
                    "properties": {
                        "env": { "type": "string", "description": "Environment namespace (defaults to 'default')." },
                        "kind": { "type": "string", "enum": ["auth", "tls", "connections", "variables"], "description": "Profile category ('variables' for environment/global variables)." },
                        "name": { "type": "string", "description": "Profile or variable identifier." },
                        "scope": { "type": "string", "description": "Optional dotted variable scope when kind is 'variables' (defaults to '*')." },
                        "config": {
                            "type": "object",
                            "description": "Updated profile configuration payload. For kind='variables': `{\"value\": <scalar or {\"type\":\"string\"|\"integer\"|\"float\"|\"bool\",\"value\":...}>, \"scope\": \"*\", \"secret\": false, \"description\": \"...\"}`."
                        }
                    },
                    "required": ["kind", "name", "config"]
                }),
                annotations: None,
            },
            tool_update_profile,
        ),
        (
            Tool {
                name: "delete_profile".to_string(),
                description: Some("Delete an auth, TLS, connection, or variable profile. Fails with conflict listing referencers unless force=true.".to_string()),
                input_schema: json!({
                    "type": "object",
                    "properties": {
                        "env": { "type": "string", "description": "Environment namespace (defaults to 'default')." },
                        "kind": { "type": "string", "enum": ["auth", "tls", "connections", "variables"] },
                        "name": { "type": "string", "description": "Profile or variable name." },
                        "scope": { "type": "string", "description": "Optional dotted variable scope when kind is 'variables' (defaults to '*')." },
                        "force": { "type": "boolean", "description": "Force delete even if referenced by connections." }
                    },
                    "required": ["kind", "name"]
                }),
                annotations: None,
            },
            tool_delete_profile,
        ),
        (
            Tool {
                name: "list_variables".to_string(),
                description: Some(
                    "List scoped environment/global variables (`ProfileKind::Variables`) across environments with secret values masked as '[REDACTED]'."
                        .to_string(),
                ),
                input_schema: json!({
                    "type": "object",
                    "properties": {
                        "env": { "type": "string", "description": "Optional environment filter (e.g. 'default', 'dev', 'stage', 'prod')." },
                        "scope": { "type": "string", "description": "Optional dotted scope filter (e.g. '*', 'payments', 'payments.checkout')." }
                    }
                }),
                annotations: None,
            },
            tool_list_variables,
        ),
        (
            Tool {
                name: "set_variable".to_string(),
                description: Some(
                    "Create or update (upsert) a scoped environment/global variable (`ProfileKind::Variables`) referenced via `{{name}}` or `{{global.name}}` in test plans, data_sources, connections, and auth profiles. Encrypts secret strings at rest and preserves existing secrets when updated with '[REDACTED]'."
                        .to_string(),
                ),
                input_schema: json!({
                    "type": "object",
                    "properties": {
                        "env": { "type": "string", "description": "Environment namespace (e.g. 'default', 'dev', 'stage', 'prod'; defaults to 'default')." },
                        "name": { "type": "string", "description": "Variable identifier (e.g. 'base_url', 'api_token', 'virtual_users')." },
                        "value": variable_value_schema,
                        "scope": { "type": "string", "description": "Dotted namespace scope ('*' for environment-global or prefix such as 'payments.checkout'; defaults to '*')." },
                        "secret": { "type": "boolean", "description": "Encrypt string value at rest (AES-256-GCM), mask API reads as '[REDACTED]', and scrub from persisted traces (default: false)." },
                        "description": { "type": "string", "description": "Optional description of this variable." }
                    },
                    "required": ["name", "value"]
                }),
                annotations: None,
            },
            tool_set_variable,
        ),
        (
            Tool {
                name: "bulk_set_variables".to_string(),
                description: Some(
                    "Create or update multiple scoped environment/global variables in one call (ideal when importing Postman, Bruno, or HTTPie environments). Continues past per-item validation errors and reports structured `results` and `errors`."
                        .to_string(),
                ),
                input_schema: json!({
                    "type": "object",
                    "properties": {
                        "env": { "type": "string", "description": "Default environment namespace applied when an item omits `env` (defaults to 'default')." },
                        "scope": { "type": "string", "description": "Default scope applied when an item omits `scope` (defaults to '*')." },
                        "variables": {
                            "type": "array",
                            "minItems": 1,
                            "description": "Ordered list of variable definitions to upsert.",
                            "items": variable_item_schema
                        }
                    },
                    "required": ["variables"]
                }),
                annotations: None,
            },
            tool_bulk_set_variables,
        ),
        (
            Tool {
                name: "delete_variable".to_string(),
                description: Some(
                    "Delete a scoped environment/global variable from `(env, scope, name)`."
                        .to_string(),
                ),
                input_schema: json!({
                    "type": "object",
                    "properties": {
                        "env": { "type": "string", "description": "Environment namespace (defaults to 'default')." },
                        "name": { "type": "string", "description": "Variable name to delete." },
                        "scope": { "type": "string", "description": "Dotted scope of the variable (defaults to '*')." }
                    },
                    "required": ["name"]
                }),
                annotations: None,
            },
            tool_delete_variable,
        ),
        (
            Tool {
                name: "validate_tls_profile".to_string(),
                description: Some("Validate a TLS/mTLS profile (PEM parsing, private-key-to-cert cryptographic verification, and X.509 subject/expiry inspection).".to_string()),
                input_schema: json!({
                    "type": "object",
                    "properties": {
                        "config": { "type": "object", "description": "TlsProfile configuration payload." }
                    },
                    "required": ["config"]
                }),
                annotations: None,
            },
            tool_validate_tls_profile,
        ),
    ]
}

/// Returns MCP tool metadata definitions for environment profiles and dedicated variable tools.
#[must_use]
pub fn profile_and_variable_tool_definitions() -> Vec<Tool> {
    profile_and_variable_tool_registrations()
        .into_iter()
        .map(|(tool, _)| tool)
        .collect()
}

pub struct McpServer {
    transport: McpTransport,
    backend: Arc<McpBackend>,
    auth: Arc<ServerAuthConfig>,
}

impl McpServer {
    pub fn new(transport: McpTransport, backend: McpBackend) -> Self {
        Self {
            transport,
            backend: Arc::new(backend),
            auth: Arc::new(ServerAuthConfig::disabled()),
        }
    }

    /// Attaches opt-in Bearer / OIDC JWT authentication to MCP SSE transport.
    #[must_use]
    pub fn with_auth(mut self, auth: Arc<ServerAuthConfig>) -> Self {
        self.auth = auth;
        self
    }

    pub async fn start(&self) -> Result<()> {
        let get_spec_tool = Tool {
            name: "get_dsl_specification".to_string(),
            description: Some("Retrieve the full Atlasuri eDSL specification (RFC) to generate valid functional, load, and pre-implementation mocked tests.".to_string()),
            input_schema: json!({
                "type": "object",
                "properties": {}
            }),
            annotations: None,
        };

        let get_templates_tool = Tool {
            name: "get_test_templates".to_string(),
            description: Some("Retrieve starter eDSL templates and sequence-diagram mapping guidance for functional, load, chaos, multi_protocol, or pre_implementation_mock scenarios.".to_string()),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "category": {
                        "type": "string",
                        "enum": ["all", "pre_implementation_mock", "functional", "load", "chaos", "multi_protocol"],
                        "description": "Optional template category filter (defaults to 'all')."
                    }
                }
            }),
            annotations: None,
        };

        let validate_dsl_tool = Tool {
            name: "validate_dsl".to_string(),
            description: Some("Validate an Atlasuri YAML plan. Static by default. Set probe=true to check live connectivity and credentials without running scenario operations.".to_string()),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "yaml_content": {
                        "type": "string",
                        "description": "Raw YAML string representing the Atlasuri test plan."
                    },
                    "env": {
                        "type": "string",
                        "description": "Optional environment namespace override for validating profile references and global variables."
                    },
                    "probe": {
                        "type": "boolean", "default": false,
                        "description": "Check real targets after static validation. Sends HEAD, Cosmos DB database list, health, reflection, SELECT 1, session, metadata or bind requests."
                    },
                    "probe_timeout": {
                        "type": "string", "description": "Per-target timeout such as 5s or 500ms. Requires probe=true."
                    },
                    "strict_variables": {
                        "type": "boolean",
                        "description": "Optional strict variable check override for validation."
                    }
                },
                "required": ["yaml_content"]
            }),
            annotations: None,
        };

        let run_test_tool = Tool {
            name: "run_test".to_string(),
            description: Some("Submit and execute an Atlasuri YAML test plan (functional, load, or pre-implementation mocked) and return run_id, summary metrics, and step-level context telemetry.".to_string()),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "yaml_content": {
                        "type": "string",
                        "description": "Raw YAML string representing the Atlasuri test plan."
                    },
                    "wait": {
                        "type": "boolean",
                        "description": "Whether to wait for completion and return summary/results (default: true)."
                    },
                    "strict_variables": {
                        "type": "boolean",
                        "description": "Fail steps cleanly when any ${...} interpolation expression is unresolved (overrides config.strict_variables)."
                    },
                    "env": {
                        "type": "string",
                        "description": "Optional environment namespace override (e.g. 'dev', 'stage', 'prod')."
                    }
                },
                "required": ["yaml_content"]
            }),
            annotations: None,
        };

        let get_run_results_tool = Tool {
            name: "get_run_results".to_string(),
            description: Some("Fetch state, latency/error summary, adaptive_load (breakpoint_vus, peak_achieved_rps, stop_reason, timeline), and step-level context_before/context_after results for a test run.".to_string()),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "run_id": {
                        "type": "string",
                        "description": "The UUID of the test run."
                    }
                },
                "required": ["run_id"]
            }),
            annotations: None,
        };

        let list_runs_tool = Tool {
            name: "list_runs".to_string(),
            description: Some(
                "List recorded test runs with optional newest-first pagination and filtering (limit, offset, namespace, state, env)."
                    .to_string(),
            ),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "limit": { "type": "integer", "description": "Maximum items to return (1..=500, default 50)." },
                    "offset": { "type": "integer", "description": "Zero-based pagination offset." },
                    "namespace": { "type": "string", "description": "Filter by exact or base namespace prefix." },
                    "state": { "type": "string", "description": "Filter by state: submitted, running, completed, failed, cancelled, or active." },
                    "env": { "type": "string", "description": "Filter by profile environment namespace (e.g. default, dev, stage)." }
                }
            }),
            annotations: None,
        };

        let cancel_run_tool = Tool {
            name: "cancel_run".to_string(),
            description: Some("Cancel a running test by run_id.".to_string()),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "run_id": {
                        "type": "string",
                        "description": "The UUID of the test run to cancel."
                    }
                },
                "required": ["run_id"]
            }),
            annotations: None,
        };

        let get_cluster_status_tool = Tool {
            name: "get_cluster_status".to_string(),
            description: Some(
                "Return live Manager and Worker cluster topology, availability states, VU headroom, and active shard leases."
                    .to_string(),
            ),
            input_schema: json!({
                "type": "object",
                "properties": {}
            }),
            annotations: None,
        };

        let get_concurrency_limits_tool = Tool {
            name: "get_concurrency_limits".to_string(),
            description: Some(
                "Read current vs configured server concurrency limits (max_concurrent_runs and max_active_vus)."
                    .to_string(),
            ),
            input_schema: json!({
                "type": "object",
                "properties": {}
            }),
            annotations: None,
        };

        let update_concurrency_limits_tool = Tool {
            name: "update_concurrency_limits".to_string(),
            description: Some(
                "Update runtime server concurrency limits (max_concurrent_runs and/or max_active_vus) without restarting the server."
                    .to_string(),
            ),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "max_concurrent_runs": {
                        "type": "integer",
                        "description": "Maximum concurrent runs allowed (1..=10000)."
                    },
                    "max_active_vus": {
                        "type": "integer",
                        "description": "Maximum concurrent active Virtual Users allowed (1..=100000)."
                    }
                }
            }),
            annotations: None,
        };

        let get_flight_limits_tool = Tool {
            name: "get_flight_limits".to_string(),
            description: Some(
                "Read active runtime Arrow Flight / FlightSQL step read limits (max_bytes and optional max_rows)."
                    .to_string(),
            ),
            input_schema: json!({
                "type": "object",
                "properties": {}
            }),
            annotations: None,
        };

        let update_flight_limits_tool = Tool {
            name: "update_flight_limits".to_string(),
            description: Some(
                "Update runtime Arrow Flight / FlightSQL step read limits (max_bytes and/or max_rows) without restarting the server."
                    .to_string(),
            ),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "max_bytes": {
                        "type": "integer",
                        "description": "Maximum bytes materialized per Arrow Flight step read (1024..=1073741824; default 10485760 = 10 MiB)."
                    },
                    "max_rows": {
                        "type": "integer",
                        "description": "Optional maximum rows materialized per Arrow Flight step read (1..=10000000)."
                    },
                    "clear_max_rows": {
                        "type": "boolean",
                        "description": "When true, clears any configured row cap so only max_bytes applies."
                    }
                }
            }),
            annotations: None,
        };

        let compare_results_tool = Tool {
            name: "compare_results".to_string(),
            description: Some(
                "Compare two runs, test case versions (id[@version]), or suite runs across throughput, latency percentiles, errors, resources, custom metrics, business rules, config diffs, and AI/deterministic bottleneck inferences."
                    .to_string(),
            ),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "kind": {
                        "type": "string",
                        "enum": ["run", "test_case", "suite"],
                        "description": "Target kind to compare."
                    },
                    "left_id": {
                        "type": "string",
                        "description": "Left run_id, test_case_id[@version], or suite_run_id."
                    },
                    "right_id": {
                        "type": "string",
                        "description": "Right run_id, test_case_id[@version], or suite_run_id."
                    },
                    "left_version": { "type": "integer", "description": "Optional explicit left test case version." },
                    "right_version": { "type": "integer", "description": "Optional explicit right test case version." },
                    "left_run_id": { "type": "string", "description": "Optional run_id override for left test_case target." },
                    "right_run_id": { "type": "string", "description": "Optional run_id override for right test_case target." },
                    "include_ai_summary": { "type": "boolean", "description": "Whether to invoke the configured local/external LLM narrative generator (default true)." }
                },
                "required": ["kind", "left_id", "right_id"]
            }),
            annotations: None,
        };

        *backend_slot().write().await = Some(self.backend.clone());

        let mut builder = Server::builder(
            "atlasuri-mcp".to_string(),
            env!("CARGO_PKG_VERSION").to_string(),
            mcp_core::types::LATEST_PROTOCOL_VERSION,
        )
        .set_capabilities(ServerCapabilities {
            tools: Some(mcp_core::types::ToolCapabilities {
                list_changed: Some(false),
            }),
            ..Default::default()
        })
        .register_tool(get_spec_tool, tool_get_dsl_specification)
        .register_tool(get_templates_tool, tool_get_test_templates)
        .register_tool(validate_dsl_tool, tool_validate_dsl)
        .register_tool(run_test_tool, tool_run_test)
        .register_tool(get_run_results_tool, tool_get_run_results)
        .register_tool(list_runs_tool, tool_list_runs)
        .register_tool(cancel_run_tool, tool_cancel_run)
        .register_tool(get_cluster_status_tool, tool_get_cluster_status)
        .register_tool(get_concurrency_limits_tool, tool_get_concurrency_limits)
        .register_tool(
            update_concurrency_limits_tool,
            tool_update_concurrency_limits,
        )
        .register_tool(get_flight_limits_tool, tool_get_flight_limits)
        .register_tool(update_flight_limits_tool, tool_update_flight_limits)
        .register_tool(compare_results_tool, tool_compare_results);
        for (tool, handler) in profile_and_variable_tool_registrations() {
            builder = builder.register_tool(tool, handler);
        }
        for (tool, handler) in crate::mcp::testcases::testcase_tool_registrations() {
            builder = builder.register_tool(tool, handler);
        }
        for (tool, handler) in crate::mcp::data_sources::data_source_tool_registrations() {
            builder = builder.register_tool(tool, handler);
        }
        let protocol = builder.build();

        match &self.transport {
            McpTransport::Sse { host, port } => {
                start_authenticated_sse_proxy(
                    host.clone(),
                    *port,
                    protocol,
                    Arc::clone(&self.auth),
                )
                .await?;
            }
            McpTransport::Stdio => {
                info!("Starting Atlasuri MCP Stdio server");
                start_stdio(protocol).await?;
            }
        }

        Ok(())
    }
}

// mcp-core only accepts unsigned IDs. Preserve the original JSON-RPC ID at the boundary.
async fn dispatch_rpc(
    protocol: &mcp_core::protocol::Protocol,
    mut message: Value,
) -> Result<Option<Value>> {
    let obj = message
        .as_object_mut()
        .ok_or_else(|| anyhow::anyhow!("Expected a JSON-RPC object"))?;
    if obj.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
        anyhow::bail!("Expected JSON-RPC 2.0");
    }
    if obj.get("method").and_then(Value::as_str).is_none() {
        anyhow::bail!("Expected a method");
    }
    if let Some(id) = obj.get("id").cloned() {
        if !(id.is_string() || id.as_i64().is_some() || id.as_u64().is_some()) {
            anyhow::bail!("Invalid request ID");
        }
        if obj.get("method").and_then(Value::as_str) == Some("ping") {
            return Ok(Some(json!({"jsonrpc":"2.0", "id":id, "result":{}})));
        }
        obj.insert("id".into(), json!(0));
        let request: JsonRpcRequest = serde_json::from_value(message)?;
        let mut response = serde_json::to_value(protocol.handle_request(request).await)?;
        response["id"] = id;
        Ok(Some(response))
    } else {
        let notification: JsonRpcNotification = serde_json::from_value(message)?;
        protocol.handle_notification(notification).await;
        Ok(None)
    }
}

async fn start_stdio(protocol: mcp_core::protocol::Protocol) -> Result<()> {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    let mut stdout = tokio::io::stdout();
    while let Some(line) = lines.next_line().await? {
        let result = match serde_json::from_str::<Value>(&line) {
            Ok(message) => dispatch_rpc(&protocol, message).await,
            Err(err) => Err(err.into()),
        };
        let response = match result {
            Ok(response) => response,
            Err(err) => Some(
                json!({"jsonrpc":"2.0", "id":null, "error":{"code":-32600,"message":err.to_string()}}),
            ),
        };
        if let Some(response) = response {
            stdout
                .write_all(serde_json::to_string(&response)?.as_bytes())
                .await?;
            stdout.write_all(b"\n").await?;
            stdout.flush().await?;
        }
    }
    Ok(())
}

async fn streamable_http(
    req: actix_web::HttpRequest,
    body: actix_web::web::Bytes,
    state: actix_web::web::Data<McpProxyState>,
) -> actix_web::HttpResponse {
    use actix_web::{
        HttpResponse,
        http::{Method, header},
    };
    if let Err(reason) = state
        .auth
        .verify_bearer(
            req.headers()
                .get(header::AUTHORIZATION)
                .and_then(|v| v.to_str().ok()),
        )
        .await
    {
        return HttpResponse::Unauthorized()
            .insert_header((header::WWW_AUTHENTICATE, "Bearer"))
            .json(json!({"error":reason,"code":"unauthorized"}));
    }
    // Reject browser origins unless they match the server's authority.
    if let Some(origin) = req.headers().get(header::ORIGIN) {
        let allowed = origin
            .to_str()
            .ok()
            .and_then(|v| url::Url::parse(v).ok())
            .is_some_and(|origin| {
                matches!(origin.scheme(), "http" | "https")
                    && origin.username().is_empty()
                    && origin.password().is_none()
                    && origin.host_str().is_some_and(|host| {
                        let loopback = host == "localhost"
                            || host
                                .parse::<std::net::IpAddr>()
                                .is_ok_and(|ip| ip.is_loopback());
                        if !loopback {
                            return false;
                        }
                        let authority = req.connection_info().host().to_string();
                        let expected = format!("{}://{}", origin.scheme(), authority);
                        url::Url::parse(&expected).ok().is_some_and(|target| {
                            target.host_str() == Some(host)
                                && target.port_or_known_default() == origin.port_or_known_default()
                        })
                    })
            });
        if !allowed {
            return HttpResponse::Forbidden().finish();
        }
    }
    if let Some(version) = req.headers().get("mcp-protocol-version")
        && version.to_str().ok() != Some("2025-03-26")
    {
        return HttpResponse::BadRequest().body("Unsupported MCP protocol version");
    }
    if req.method() != Method::POST {
        return HttpResponse::MethodNotAllowed()
            .insert_header((header::ALLOW, "POST"))
            .finish();
    }
    if !req
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|h| h.to_str().ok())
        .is_some_and(|v| {
            v.split(';')
                .next()
                .is_some_and(|v| v.trim().eq_ignore_ascii_case("application/json"))
        })
    {
        return HttpResponse::UnsupportedMediaType().finish();
    }
    let message = match serde_json::from_slice::<Value>(&body) {
        Ok(v) => v,
        Err(_) => return HttpResponse::BadRequest().body("Invalid JSON"),
    };
    match dispatch_rpc(&state.protocol, message).await {
        Ok(Some(response)) => HttpResponse::Ok().json(response),
        Ok(None) => HttpResponse::Accepted().finish(),
        Err(err) => HttpResponse::BadRequest().body(err.to_string()),
    }
}

struct McpProxyState {
    upstream_port: u16,
    auth: Arc<ServerAuthConfig>,
    client: reqwest::Client,
    protocol: mcp_core::protocol::Protocol,
}

async fn proxy_mcp_sse_request(
    req: actix_web::HttpRequest,
    body: actix_web::web::Bytes,
    state: actix_web::web::Data<McpProxyState>,
) -> actix_web::HttpResponse {
    use actix_web::{HttpResponse, http::header};
    use futures_util::StreamExt as _;

    let auth_header = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok());
    if let Err(reason) = state.auth.verify_bearer(auth_header).await {
        return HttpResponse::Unauthorized()
            .insert_header((header::WWW_AUTHENTICATE, "Bearer"))
            .json(json!({
                "error": reason,
                "code": "unauthorized"
            }));
    }

    let path_and_query = req
        .uri()
        .path_and_query()
        .map(|pq| pq.as_str())
        .unwrap_or(req.path());
    let target = format!("http://127.0.0.1:{}{}", state.upstream_port, path_and_query);
    let method = reqwest::Method::from_bytes(req.method().as_str().as_bytes())
        .unwrap_or(reqwest::Method::GET);

    let mut builder = state.client.request(method, &target);
    for (name, val) in req.headers() {
        let lower = name.as_str().to_ascii_lowercase();
        if matches!(
            lower.as_str(),
            "host" | "connection" | "content-length" | "transfer-encoding" | "authorization"
        ) {
            continue;
        }
        if let Ok(v) = val.to_str() {
            builder = builder.header(name.as_str(), v);
        }
    }
    if !body.is_empty() {
        builder = builder.body(body.to_vec());
    }

    let upstream = match builder.send().await {
        Ok(resp) => resp,
        Err(e) => {
            return HttpResponse::BadGateway().json(json!({
                "error": format!("MCP upstream proxy error: {e}"),
                "code": "mcp_upstream_error"
            }));
        }
    };

    let status = actix_web::http::StatusCode::from_u16(upstream.status().as_u16())
        .unwrap_or(actix_web::http::StatusCode::BAD_GATEWAY);
    let mut out = HttpResponse::build(status);
    for (name, val) in upstream.headers() {
        let lower = name.as_str().to_ascii_lowercase();
        if matches!(
            lower.as_str(),
            "connection" | "transfer-encoding" | "content-length"
        ) {
            continue;
        }
        if let Ok(v) = val.to_str() {
            out.insert_header((name.as_str(), v));
        }
    }
    let stream = upstream
        .bytes_stream()
        .map(|chunk| chunk.map_err(actix_web::error::ErrorBadGateway));
    out.streaming(stream)
}

async fn start_authenticated_sse_proxy(
    host: String,
    port: u16,
    protocol: mcp_core::protocol::Protocol,
    auth: Arc<ServerAuthConfig>,
) -> Result<()> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    let internal_port = listener.local_addr()?.port();
    drop(listener);

    let legacy_protocol = protocol.clone();
    let inner_handle = tokio::spawn(async move {
        let transport =
            ServerSseTransport::new("127.0.0.1".to_string(), internal_port, legacy_protocol);
        if let Err(e) = Server::start(transport).await {
            error!("Internal MCP SSE transport failed: {}", e);
        }
    });

    // Wait briefly until internal ServerSseTransport begins accepting TCP connections
    for _ in 0..40 {
        if tokio::net::TcpStream::connect(("127.0.0.1", internal_port))
            .await
            .is_ok()
        {
            break;
        }
        sleep(Duration::from_millis(25)).await;
    }

    crate::telemetry::ensure_rustls_crypto_provider();
    let client = reqwest::Client::builder()
        .use_rustls_tls()
        .no_proxy()
        .build()?;
    let state = actix_web::web::Data::new(McpProxyState {
        upstream_port: internal_port,
        auth,
        client,
        protocol,
    });

    info!(
        "Starting Atlasuri MCP HTTP server on http://{}:{}/mcp (legacy /sse available)",
        host, port
    );

    let srv = actix_web::HttpServer::new(move || {
        actix_web::App::new()
            .app_data(state.clone())
            .route("/mcp", actix_web::web::to(streamable_http))
            .default_service(actix_web::web::to(proxy_mcp_sse_request))
    })
    .bind((host.as_str(), port))?
    .run();
    let server_res = srv.await;

    inner_handle.abort();
    server_res?;
    Ok(())
}
