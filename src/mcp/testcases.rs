use crate::admin::server::LimitExceeded;
use crate::mcp::server::{McpBackend, format_mcp_tool_error};
use crate::profiles::ProfileRegistry;
use crate::testcases::models::{
    CreateScheduleRequest, CreateSuiteRequest, CreateTestCaseRequest, ScheduleKind, ScheduleTarget,
    TestCaseFilter, TestCaseStatus, UpdateScheduleRequest, UpdateTestCaseRequest,
};
use crate::testcases::suite_runner::{
    LaunchError, RunTestCaseOptions, TestExecutionContext, launch_suite_run, launch_test_case_run,
};
use anyhow::{Result, bail};
use chrono::{DateTime, Utc};
use mcp_core::types::{CallToolRequest, CallToolResponse, Tool};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use tokio::time::{Duration, sleep};

type ToolHandler = fn(CallToolRequest) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>>;

fn make_tool(name: &str, description: &str, input_schema: Value) -> Tool {
    Tool {
        name: name.to_string(),
        description: Some(description.to_string()),
        input_schema,
        annotations: None,
    }
}

fn str_arg<'a>(args: &'a HashMap<String, Value>, key: &str) -> Option<&'a str> {
    args.get(key)
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn string_vec_arg(args: &HashMap<String, Value>, key: &str) -> Vec<String> {
    args.get(key)
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

fn opt_string_vec_arg(args: &HashMap<String, Value>, key: &str) -> Option<Vec<String>> {
    args.get(key).and_then(|v| v.as_array()).map(|arr| {
        arr.iter()
            .filter_map(|v| v.as_str().map(str::to_string))
            .collect()
    })
}

async fn check_http_json(resp: reqwest::Response) -> Result<Value> {
    let status = resp.status();
    let retry_after_hdr = resp
        .headers()
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok());
    let text = resp.text().await?;
    if !status.is_success() {
        if let Some(limit_err) =
            LimitExceeded::from_http_rejection(status.as_u16(), retry_after_hdr, &text)
        {
            return Err(anyhow::Error::new(limit_err));
        }
        bail!("HTTP {}: {}", status.as_u16(), text);
    }
    Ok(serde_json::from_str(&text)?)
}

/// Returns `(Tool, handler)` registrations for all Backlog #23 MCP tools.
pub fn testcase_tool_registrations() -> Vec<(Tool, ToolHandler)> {
    use crate::mcp::server::dispatch_tool;

    fn h_create_tc(r: CallToolRequest) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
        dispatch_tool("create_test_case", r)
    }
    fn h_update_tc(r: CallToolRequest) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
        dispatch_tool("update_test_case", r)
    }
    fn h_get_tc(r: CallToolRequest) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
        dispatch_tool("get_test_case", r)
    }
    fn h_list_tc(r: CallToolRequest) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
        dispatch_tool("list_test_cases", r)
    }
    fn h_delete_tc(r: CallToolRequest) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
        dispatch_tool("delete_test_case", r)
    }
    fn h_run_tc(r: CallToolRequest) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
        dispatch_tool("run_test_case", r)
    }
    fn h_create_suite(
        r: CallToolRequest,
    ) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
        dispatch_tool("create_suite", r)
    }
    fn h_list_suites(r: CallToolRequest) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
        dispatch_tool("list_suites", r)
    }
    fn h_run_suite(r: CallToolRequest) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
        dispatch_tool("run_suite", r)
    }
    fn h_schedule(r: CallToolRequest) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
        dispatch_tool("schedule_test_case", r)
    }
    fn h_update_schedule(
        r: CallToolRequest,
    ) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
        dispatch_tool("update_schedule", r)
    }
    fn h_verify_story(
        r: CallToolRequest,
    ) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
        dispatch_tool("verify_story_tests", r)
    }

    vec![
        (
            make_tool(
                "create_test_case",
                "Create a persistent managed test case (version 1). Set status='draft' to author tests before services/profiles exist, or 'active' to enforce profile validation.",
                json!({
                    "type": "object",
                    "properties": {
                        "yaml_content": { "type": "string", "description": "Valid Atlasuri eDSL YAML test plan." },
                        "name": { "type": "string", "description": "Display name (defaults to derived namespace)." },
                        "description": { "type": "string" },
                        "status": { "type": "string", "enum": ["draft", "active", "archived"] },
                        "env": { "type": "string", "description": "Default target profile environment." },
                        "tags": { "type": "array", "items": { "type": "string" } },
                        "owner": { "type": "string" },
                        "story_ref": { "type": "string", "description": "User story / ticket identifier (e.g. STORY-42)." },
                        "change_note": { "type": "string" }
                    },
                    "required": ["yaml_content"]
                }),
            ),
            h_create_tc,
        ),
        (
            make_tool(
                "update_test_case",
                "Update an existing managed test case, creating a new immutable version snapshot.",
                json!({
                    "type": "object",
                    "properties": {
                        "id": { "type": "string", "description": "Test case UUID." },
                        "yaml_content": { "type": "string" },
                        "name": { "type": "string" },
                        "description": { "type": "string" },
                        "status": { "type": "string", "enum": ["draft", "active", "archived"] },
                        "env": { "type": "string" },
                        "tags": { "type": "array", "items": { "type": "string" } },
                        "owner": { "type": "string" },
                        "story_ref": { "type": "string" },
                        "change_note": { "type": "string" }
                    },
                    "required": ["id"]
                }),
            ),
            h_update_tc,
        ),
        (
            make_tool(
                "get_test_case",
                "Fetch a managed test case by id or namespace (plus its immutable version history).",
                json!({
                    "type": "object",
                    "properties": {
                        "id": { "type": "string" },
                        "namespace": { "type": "string" }
                    }
                }),
            ),
            h_get_tc,
        ),
        (
            make_tool(
                "list_test_cases",
                "List managed test cases filtered by namespace_prefix, tag, status, story_ref, owner, env, or search query.",
                json!({
                    "type": "object",
                    "properties": {
                        "namespace_prefix": { "type": "string" },
                        "tag": { "type": "string" },
                        "status": { "type": "string", "enum": ["draft", "active", "archived"] },
                        "story_ref": { "type": "string" },
                        "owner": { "type": "string" },
                        "env": { "type": "string" },
                        "search": { "type": "string" }
                    }
                }),
            ),
            h_list_tc,
        ),
        (
            make_tool(
                "delete_test_case",
                "Delete a managed test case. Returns conflict listing referencing suites/schedules unless force=true.",
                json!({
                    "type": "object",
                    "properties": {
                        "id": { "type": "string" },
                        "force": { "type": "boolean" }
                    },
                    "required": ["id"]
                }),
            ),
            h_delete_tc,
        ),
        (
            make_tool(
                "run_test_case",
                "Execute a managed test case (optionally pinned to a specific version or env). When wait=true (default), returns full run results and lineage.",
                json!({
                    "type": "object",
                    "properties": {
                        "id": { "type": "string", "description": "Test case UUID." },
                        "version": { "type": "integer", "description": "Optional pinned version number." },
                        "env": { "type": "string" },
                        "strict_variables": { "type": "boolean" },
                        "wait": { "type": "boolean", "description": "Wait for completion (default true)." }
                    },
                    "required": ["id"]
                }),
            ),
            h_run_tc,
        ),
        (
            make_tool(
                "create_suite",
                "Create a named suite grouping test cases explicitly by test_case_ids and/or dynamically by tag_filter.",
                json!({
                    "type": "object",
                    "properties": {
                        "name": { "type": "string" },
                        "description": { "type": "string" },
                        "test_case_ids": { "type": "array", "items": { "type": "string" } },
                        "tag_filter": { "type": "array", "items": { "type": "string" } },
                        "env": { "type": "string" },
                        "concurrency": { "type": "integer" },
                        "fail_fast": { "type": "boolean" },
                        "owner": { "type": "string" }
                    },
                    "required": ["name"]
                }),
            ),
            h_create_suite,
        ),
        (
            make_tool(
                "list_suites",
                "List configured test suites and their latest suite run states.",
                json!({ "type": "object", "properties": {} }),
            ),
            h_list_suites,
        ),
        (
            make_tool(
                "run_suite",
                "Execute all member test cases in a suite and return aggregate pass/fail/skipped counts.",
                json!({
                    "type": "object",
                    "properties": {
                        "suite_id": { "type": "string" },
                        "env": { "type": "string" },
                        "wait": { "type": "boolean", "description": "Wait for aggregate suite completion (default true)." }
                    },
                    "required": ["suite_id"]
                }),
            ),
            h_run_suite,
        ),
        (
            make_tool(
                "schedule_test_case",
                "Create a one-time (run_at RFC-3339) or recurring cron schedule targeting a test_case_id or suite_id.",
                json!({
                    "type": "object",
                    "properties": {
                        "name": { "type": "string" },
                        "test_case_id": { "type": "string" },
                        "suite_id": { "type": "string" },
                        "cron": { "type": "string", "description": "5-field cron expression (e.g. '*/15 * * * *')." },
                        "run_at": { "type": "string", "description": "RFC-3339 UTC timestamp for one-time execution." },
                        "timezone": { "type": "string", "description": "IANA timezone (default UTC)." },
                        "env": { "type": "string" },
                        "enabled": { "type": "boolean" }
                    },
                    "required": ["name"]
                }),
            ),
            h_schedule,
        ),
        (
            make_tool(
                "update_schedule",
                "Modify an existing cron or one-time schedule's name, target, cadence, timezone, env, or enabled state.",
                json!({
                    "type": "object",
                    "properties": {
                        "id": { "type": "string", "description": "Schedule UUID." },
                        "name": { "type": "string" },
                        "test_case_id": { "type": "string" },
                        "suite_id": { "type": "string" },
                        "cron": { "type": "string" },
                        "run_at": { "type": "string" },
                        "timezone": { "type": "string" },
                        "env": { "type": "string" },
                        "enabled": { "type": "boolean" }
                    },
                    "required": ["id"]
                }),
            ),
            h_update_schedule,
        ),
        (
            make_tool(
                "verify_story_tests",
                "Verify acceptance-criteria test pass/fail status across managed test cases matching story_ref and/or tag.",
                json!({
                    "type": "object",
                    "properties": {
                        "story_ref": { "type": "string" },
                        "tag": { "type": "string" }
                    }
                }),
            ),
            h_verify_story,
        ),
    ]
}

/// Dispatches Backlog #23 MCP tool calls; returns `Some(json_string)` if handled.
pub async fn try_handle_testcase_tool(
    backend: &McpBackend,
    tool_name: &str,
    args: &HashMap<String, Value>,
) -> Option<String> {
    let res = match tool_name {
        "create_test_case" => handle_create_test_case(backend, args).await,
        "update_test_case" => handle_update_test_case(backend, args).await,
        "get_test_case" => handle_get_test_case(backend, args).await,
        "list_test_cases" => handle_list_test_cases(backend, args).await,
        "delete_test_case" => handle_delete_test_case(backend, args).await,
        "run_test_case" => handle_run_test_case(backend, args).await,
        "create_suite" => handle_create_suite(backend, args).await,
        "list_suites" => handle_list_suites(backend).await,
        "run_suite" => handle_run_suite(backend, args).await,
        "schedule_test_case" => handle_schedule_test_case(backend, args).await,
        "update_schedule" => handle_update_schedule(backend, args).await,
        "verify_story_tests" => handle_verify_story_tests(backend, args).await,
        _ => return None,
    };
    Some(match res {
        Ok(val) => val.to_string(),
        Err(e) => format_mcp_tool_error(&e),
    })
}

async fn handle_create_test_case(
    backend: &McpBackend,
    args: &HashMap<String, Value>,
) -> Result<Value> {
    let Some(yaml_content) = args.get("yaml_content").and_then(|v| v.as_str()) else {
        bail!("Missing required 'yaml_content' argument.");
    };
    let status = str_arg(args, "status")
        .map(str::parse::<TestCaseStatus>)
        .transpose()?;
    let req = CreateTestCaseRequest {
        yaml_content: yaml_content.to_string(),
        name: str_arg(args, "name").map(str::to_string),
        description: str_arg(args, "description").map(str::to_string),
        status,
        env: str_arg(args, "env").map(str::to_string),
        tags: string_vec_arg(args, "tags"),
        owner: str_arg(args, "owner").map(str::to_string),
        story_ref: str_arg(args, "story_ref").map(str::to_string),
        change_note: str_arg(args, "change_note").map(str::to_string),
    };

    match backend {
        McpBackend::Embedded {
            testcases,
            profiles,
            ..
        } => {
            let reg = ProfileRegistry::new(Some(Arc::clone(profiles)), None);
            let rec = testcases.create_test_case(req, Some(&reg))?;
            Ok(serde_json::to_value(rec)?)
        }
        McpBackend::Remote { server_url, client } => {
            let resp = client
                .post(format!(
                    "{}/api/v1/testcases",
                    server_url.trim_end_matches('/')
                ))
                .json(&req)
                .send()
                .await?;
            check_http_json(resp).await
        }
    }
}

async fn handle_update_test_case(
    backend: &McpBackend,
    args: &HashMap<String, Value>,
) -> Result<Value> {
    let Some(id) = str_arg(args, "id") else {
        bail!("Missing required 'id' argument.");
    };
    let status = str_arg(args, "status")
        .map(str::parse::<TestCaseStatus>)
        .transpose()?;
    let req = UpdateTestCaseRequest {
        yaml_content: args
            .get("yaml_content")
            .and_then(|v| v.as_str())
            .map(str::to_string),
        name: str_arg(args, "name").map(str::to_string),
        description: args
            .get("description")
            .and_then(|v| v.as_str())
            .map(str::to_string),
        status,
        env: args.get("env").and_then(|v| v.as_str()).map(str::to_string),
        tags: opt_string_vec_arg(args, "tags"),
        owner: str_arg(args, "owner").map(str::to_string),
        story_ref: args
            .get("story_ref")
            .and_then(|v| v.as_str())
            .map(str::to_string),
        change_note: str_arg(args, "change_note").map(str::to_string),
        updated_by: Some("mcp".to_string()),
    };

    match backend {
        McpBackend::Embedded {
            testcases,
            profiles,
            ..
        } => {
            let reg = ProfileRegistry::new(Some(Arc::clone(profiles)), None);
            let rec = testcases.update_test_case(id, req, Some(&reg))?;
            Ok(serde_json::to_value(rec)?)
        }
        McpBackend::Remote { server_url, client } => {
            let resp = client
                .put(format!(
                    "{}/api/v1/testcases/{id}",
                    server_url.trim_end_matches('/')
                ))
                .json(&req)
                .send()
                .await?;
            check_http_json(resp).await
        }
    }
}

async fn handle_get_test_case(
    backend: &McpBackend,
    args: &HashMap<String, Value>,
) -> Result<Value> {
    let id_opt = str_arg(args, "id");
    let ns_opt = str_arg(args, "namespace");
    if id_opt.is_none() && ns_opt.is_none() {
        bail!("Provide 'id' or 'namespace'.");
    }

    match backend {
        McpBackend::Embedded { testcases, .. } => {
            let tc = if let Some(id) = id_opt {
                testcases.get_test_case(id)?
            } else {
                testcases.get_test_case_by_namespace(ns_opt.unwrap_or_default())?
            };
            let versions = testcases.list_test_case_versions(&tc.id)?;
            Ok(json!({ "test_case": tc, "versions": versions }))
        }
        McpBackend::Remote { server_url, client } => {
            let base = server_url.trim_end_matches('/');
            let tc_val = if let Some(id) = id_opt {
                check_http_json(
                    client
                        .get(format!("{base}/api/v1/testcases/{id}"))
                        .send()
                        .await?,
                )
                .await?
            } else {
                let list_val = check_http_json(
                    client
                        .get(format!("{base}/api/v1/testcases"))
                        .query(&[("namespace_prefix", ns_opt.unwrap_or_default())])
                        .send()
                        .await?,
                )
                .await?;
                let target_ns =
                    crate::testcases::models::normalize_test_namespace(ns_opt.unwrap_or_default());
                list_val
                    .as_array()
                    .and_then(|arr| {
                        arr.iter()
                            .find(|item| {
                                item.get("namespace").and_then(|n| n.as_str()) == Some(&target_ns)
                            })
                            .cloned()
                    })
                    .ok_or_else(|| anyhow::anyhow!("Test case '{target_ns}' not found"))?
            };
            let id = tc_val
                .get("id")
                .and_then(|v| v.as_str())
                .ok_or_else(|| anyhow::anyhow!("Missing test case id"))?;
            let versions = check_http_json(
                client
                    .get(format!("{base}/api/v1/testcases/{id}/versions"))
                    .send()
                    .await?,
            )
            .await?;
            Ok(json!({ "test_case": tc_val, "versions": versions }))
        }
    }
}

async fn handle_list_test_cases(
    backend: &McpBackend,
    args: &HashMap<String, Value>,
) -> Result<Value> {
    let status = str_arg(args, "status")
        .map(str::parse::<TestCaseStatus>)
        .transpose()?;
    match backend {
        McpBackend::Embedded { testcases, .. } => {
            let filter = TestCaseFilter {
                namespace_prefix: str_arg(args, "namespace_prefix").map(str::to_string),
                tag: str_arg(args, "tag").map(str::to_string),
                status,
                story_ref: str_arg(args, "story_ref").map(str::to_string),
                owner: str_arg(args, "owner").map(str::to_string),
                env: str_arg(args, "env").map(str::to_string),
                search: str_arg(args, "search").map(str::to_string),
            };
            let list = testcases.list_test_cases(&filter)?;
            Ok(json!({ "total": list.len(), "items": list }))
        }
        McpBackend::Remote { server_url, client } => {
            let mut pairs: Vec<(&str, &str)> = Vec::new();
            for key in [
                "namespace_prefix",
                "tag",
                "status",
                "story_ref",
                "owner",
                "env",
                "search",
            ] {
                if let Some(val) = str_arg(args, key) {
                    pairs.push((key, val));
                }
            }
            let resp = client
                .get(format!(
                    "{}/api/v1/testcases",
                    server_url.trim_end_matches('/')
                ))
                .query(&pairs)
                .send()
                .await?;
            let list = check_http_json(resp).await?;
            let total = list.as_array().map(|a| a.len()).unwrap_or(0);
            Ok(json!({ "total": total, "items": list }))
        }
    }
}

async fn handle_delete_test_case(
    backend: &McpBackend,
    args: &HashMap<String, Value>,
) -> Result<Value> {
    let Some(id) = str_arg(args, "id") else {
        bail!("Missing required 'id' argument.");
    };
    let force = args.get("force").and_then(|v| v.as_bool()).unwrap_or(false);
    match backend {
        McpBackend::Embedded { testcases, .. } => {
            testcases.delete_test_case(id, force)?;
            Ok(json!({ "deleted": true, "id": id }))
        }
        McpBackend::Remote { server_url, client } => {
            let resp = client
                .delete(format!(
                    "{}/api/v1/testcases/{id}?force={force}",
                    server_url.trim_end_matches('/')
                ))
                .send()
                .await?;
            check_http_json(resp).await
        }
    }
}

async fn handle_run_test_case(
    backend: &McpBackend,
    args: &HashMap<String, Value>,
) -> Result<Value> {
    let Some(id) = str_arg(args, "id") else {
        bail!("Missing required 'id' argument.");
    };
    let version = args
        .get("version")
        .and_then(|v| v.as_u64())
        .and_then(|v| u32::try_from(v).ok());
    let env = str_arg(args, "env").map(str::to_string);
    let strict_variables = args.get("strict_variables").and_then(|v| v.as_bool());
    let wait = args.get("wait").and_then(|v| v.as_bool()).unwrap_or(true);

    match backend {
        McpBackend::Embedded {
            store,
            profiles,
            testcases,
            limiter,
            prometheus,
        } => {
            let ctx = TestExecutionContext {
                store: Arc::clone(store),
                profiles: Arc::clone(profiles),
                testcases: Arc::clone(testcases),
                limiter: Arc::clone(limiter),
                prometheus: prometheus.clone(),
                run_runtime: Some(crate::engine::manager::multi_thread_runtime_handle()),
            };
            let launched = launch_test_case_run(
                &ctx,
                id,
                RunTestCaseOptions {
                    version,
                    env,
                    strict_variables,
                    ..Default::default()
                },
            )
            .await
            .map_err(|e| match e {
                LaunchError::LimiterExceeded(limit_err) => anyhow::Error::new(limit_err),
                other => anyhow::anyhow!("{other}"),
            })?;

            if !wait {
                return Ok(json!({
                    "run_id": launched.run_id,
                    "namespace": launched.namespace,
                    "test_case_id": launched.test_case_id,
                    "test_case_version": launched.test_case_version,
                    "status": "Submitted"
                }));
            }

            let _ = launched.handle.await;
            let mut results = backend.get_run_results_public(&launched.run_id).await?;
            if let Some(obj) = results.as_object_mut() {
                obj.insert("test_case_id".to_string(), json!(launched.test_case_id));
                obj.insert(
                    "test_case_version".to_string(),
                    json!(launched.test_case_version),
                );
            }
            Ok(results)
        }
        McpBackend::Remote { server_url, client } => {
            let base = server_url.trim_end_matches('/');
            let payload = json!({
                "version": version,
                "env": env,
                "strict_variables": strict_variables
            });
            let submitted = check_http_json(
                client
                    .post(format!("{base}/api/v1/testcases/{id}/run"))
                    .json(&payload)
                    .send()
                    .await?,
            )
            .await?;
            let run_id = submitted
                .get("run_id")
                .and_then(|v| v.as_str())
                .ok_or_else(|| anyhow::anyhow!("Missing run_id"))?
                .to_string();
            if !wait {
                return Ok(submitted);
            }
            let deadline = std::time::Instant::now() + Duration::from_secs(120);
            loop {
                if std::time::Instant::now() > deadline {
                    bail!("Timed out waiting for run {run_id}");
                }
                let run_val = check_http_json(
                    client
                        .get(format!("{base}/api/v1/tests/runs/{run_id}"))
                        .send()
                        .await?,
                )
                .await?;
                let st = run_val
                    .get("state")
                    .map(ToString::to_string)
                    .unwrap_or_default();
                if st.contains("Completed") || st.contains("Failed") || st.contains("Cancelled") {
                    break;
                }
                sleep(Duration::from_millis(200)).await;
            }
            backend.get_run_results_public(&run_id).await
        }
    }
}

async fn handle_create_suite(backend: &McpBackend, args: &HashMap<String, Value>) -> Result<Value> {
    let Some(name) = str_arg(args, "name") else {
        bail!("Missing required 'name' argument.");
    };
    let req = CreateSuiteRequest {
        name: name.to_string(),
        description: str_arg(args, "description").map(str::to_string),
        test_case_ids: string_vec_arg(args, "test_case_ids"),
        tag_filter: opt_string_vec_arg(args, "tag_filter"),
        env: str_arg(args, "env").map(str::to_string),
        concurrency: args
            .get("concurrency")
            .and_then(|v| v.as_u64())
            .and_then(|v| u32::try_from(v).ok()),
        fail_fast: args.get("fail_fast").and_then(|v| v.as_bool()),
        owner: str_arg(args, "owner").map(str::to_string),
    };
    match backend {
        McpBackend::Embedded { testcases, .. } => {
            Ok(serde_json::to_value(testcases.create_suite(req)?)?)
        }
        McpBackend::Remote { server_url, client } => {
            let resp = client
                .post(format!(
                    "{}/api/v1/suites",
                    server_url.trim_end_matches('/')
                ))
                .json(&req)
                .send()
                .await?;
            check_http_json(resp).await
        }
    }
}

async fn handle_list_suites(backend: &McpBackend) -> Result<Value> {
    match backend {
        McpBackend::Embedded { testcases, .. } => {
            let list = testcases.list_suites()?;
            Ok(json!({ "total": list.len(), "items": list }))
        }
        McpBackend::Remote { server_url, client } => {
            let list = check_http_json(
                client
                    .get(format!(
                        "{}/api/v1/suites",
                        server_url.trim_end_matches('/')
                    ))
                    .send()
                    .await?,
            )
            .await?;
            let total = list.as_array().map(|a| a.len()).unwrap_or(0);
            Ok(json!({ "total": total, "items": list }))
        }
    }
}

async fn handle_run_suite(backend: &McpBackend, args: &HashMap<String, Value>) -> Result<Value> {
    let Some(suite_id) = str_arg(args, "suite_id") else {
        bail!("Missing required 'suite_id' argument.");
    };
    let env = str_arg(args, "env").map(str::to_string);
    let wait = args.get("wait").and_then(|v| v.as_bool()).unwrap_or(true);

    match backend {
        McpBackend::Embedded {
            store,
            profiles,
            testcases,
            limiter,
            prometheus,
        } => {
            let suite = testcases.get_suite(suite_id)?;
            let ctx = TestExecutionContext {
                store: Arc::clone(store),
                profiles: Arc::clone(profiles),
                testcases: Arc::clone(testcases),
                limiter: Arc::clone(limiter),
                prometheus: prometheus.clone(),
                run_runtime: Some(crate::engine::manager::multi_thread_runtime_handle()),
            };
            let (initial, handle) = launch_suite_run(&ctx, &suite, env, None)
                .await
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            if !wait {
                return Ok(serde_json::to_value(initial)?);
            }
            let final_rec = handle.await?;
            Ok(serde_json::to_value(final_rec)?)
        }
        McpBackend::Remote { server_url, client } => {
            let base = server_url.trim_end_matches('/');
            let initial = check_http_json(
                client
                    .post(format!("{base}/api/v1/suites/{suite_id}/run"))
                    .json(&json!({ "env": env }))
                    .send()
                    .await?,
            )
            .await?;
            if !wait {
                return Ok(initial);
            }
            let sr_id = initial
                .get("suite_run_id")
                .and_then(|v| v.as_str())
                .ok_or_else(|| anyhow::anyhow!("Missing suite_run_id"))?
                .to_string();
            let deadline = std::time::Instant::now() + Duration::from_secs(180);
            loop {
                if std::time::Instant::now() > deadline {
                    bail!("Timed out waiting for suite run {sr_id}");
                }
                let rec = check_http_json(
                    client
                        .get(format!("{base}/api/v1/suite-runs/{sr_id}"))
                        .send()
                        .await?,
                )
                .await?;
                if rec.get("state").and_then(|s| s.as_str()) != Some("running") {
                    return Ok(rec);
                }
                sleep(Duration::from_millis(200)).await;
            }
        }
    }
}

async fn handle_schedule_test_case(
    backend: &McpBackend,
    args: &HashMap<String, Value>,
) -> Result<Value> {
    let Some(name) = str_arg(args, "name") else {
        bail!("Missing required 'name' argument.");
    };
    let target = match (str_arg(args, "test_case_id"), str_arg(args, "suite_id")) {
        (Some(tc_id), None) => ScheduleTarget::TestCase {
            test_case_id: tc_id.to_string(),
        },
        (None, Some(suite_id)) => ScheduleTarget::Suite {
            suite_id: suite_id.to_string(),
        },
        _ => bail!("Specify exactly one of 'test_case_id' or 'suite_id'."),
    };
    let kind = match (str_arg(args, "cron"), str_arg(args, "run_at")) {
        (Some(expr), None) => ScheduleKind::Cron {
            expression: expr.to_string(),
        },
        (None, Some(ts)) => {
            let parsed = DateTime::parse_from_rfc3339(ts)?.with_timezone(&Utc);
            ScheduleKind::Once { run_at: parsed }
        }
        _ => bail!("Specify exactly one of 'cron' or 'run_at'."),
    };
    let req = CreateScheduleRequest {
        name: name.to_string(),
        target,
        kind,
        timezone: str_arg(args, "timezone").map(str::to_string),
        env_override: str_arg(args, "env").map(str::to_string),
        enabled: args.get("enabled").and_then(|v| v.as_bool()),
    };
    match backend {
        McpBackend::Embedded { testcases, .. } => {
            Ok(serde_json::to_value(testcases.create_schedule(req)?)?)
        }
        McpBackend::Remote { server_url, client } => {
            let resp = client
                .post(format!(
                    "{}/api/v1/schedules",
                    server_url.trim_end_matches('/')
                ))
                .json(&req)
                .send()
                .await?;
            check_http_json(resp).await
        }
    }
}

async fn handle_update_schedule(
    backend: &McpBackend,
    args: &HashMap<String, Value>,
) -> Result<Value> {
    let Some(id) = str_arg(args, "id") else {
        bail!("Missing required 'id' argument.");
    };
    let target = match (str_arg(args, "test_case_id"), str_arg(args, "suite_id")) {
        (Some(tc_id), None) => Some(ScheduleTarget::TestCase {
            test_case_id: tc_id.to_string(),
        }),
        (None, Some(suite_id)) => Some(ScheduleTarget::Suite {
            suite_id: suite_id.to_string(),
        }),
        (None, None) => None,
        _ => bail!("Specify at most one of 'test_case_id' or 'suite_id'."),
    };
    let kind = match (str_arg(args, "cron"), str_arg(args, "run_at")) {
        (Some(expr), None) => Some(ScheduleKind::Cron {
            expression: expr.to_string(),
        }),
        (None, Some(ts)) => {
            let parsed = DateTime::parse_from_rfc3339(ts)?.with_timezone(&Utc);
            Some(ScheduleKind::Once { run_at: parsed })
        }
        (None, None) => None,
        _ => bail!("Specify at most one of 'cron' or 'run_at'."),
    };
    let req = UpdateScheduleRequest {
        name: str_arg(args, "name").map(str::to_string),
        target,
        kind,
        timezone: str_arg(args, "timezone").map(str::to_string),
        env_override: args.get("env").and_then(|v| v.as_str()).map(str::to_string),
        enabled: args.get("enabled").and_then(|v| v.as_bool()),
    };
    match backend {
        McpBackend::Embedded { testcases, .. } => {
            Ok(serde_json::to_value(testcases.update_schedule(id, req)?)?)
        }
        McpBackend::Remote { server_url, client } => {
            let resp = client
                .put(format!(
                    "{}/api/v1/schedules/{id}",
                    server_url.trim_end_matches('/')
                ))
                .json(&req)
                .send()
                .await?;
            check_http_json(resp).await
        }
    }
}

async fn handle_verify_story_tests(
    backend: &McpBackend,
    args: &HashMap<String, Value>,
) -> Result<Value> {
    let story_ref = str_arg(args, "story_ref");
    let tag = str_arg(args, "tag");
    match backend {
        McpBackend::Embedded { testcases, .. } => Ok(serde_json::to_value(
            testcases.verify_story_tests(story_ref, tag)?,
        )?),
        McpBackend::Remote { server_url, client } => {
            let mut pairs: Vec<(&str, &str)> = Vec::new();
            if let Some(sr) = story_ref {
                pairs.push(("story_ref", sr));
            }
            if let Some(t) = tag {
                pairs.push(("tag", t));
            }
            let resp = client
                .get(format!(
                    "{}/api/v1/testcases/verify",
                    server_url.trim_end_matches('/')
                ))
                .query(&pairs)
                .send()
                .await?;
            check_http_json(resp).await
        }
    }
}
