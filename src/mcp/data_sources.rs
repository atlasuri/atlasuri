//! MCP discovery and sizing tools for content-addressed `data_sources`.

use crate::admin::data_sources_api::{DataSourceView, MAX_INSPECT_SAMPLE_ROWS};
use crate::engine::feed_store::FeedStore;
use crate::engine::mapped_data_source::{CsvParseOptions, infer_column_types};
use crate::mcp::server::McpBackend;
use anyhow::{Context, Result, anyhow, bail};
use mcp_core::types::{CallToolRequest, CallToolResponse, Tool};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;

type ToolHandler = fn(CallToolRequest) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>>;

fn make_tool(name: &str, description: &str, input_schema: Value) -> Tool {
    Tool {
        name: name.to_string(),
        description: Some(description.to_string()),
        input_schema,
        annotations: None,
    }
}

/// Returns `(Tool, handler)` registrations for `list_data_sources`, `inspect_data_source`, and `suggest_data_feed_config`.
pub fn data_source_tool_registrations() -> Vec<(Tool, ToolHandler)> {
    use crate::mcp::server::dispatch_tool;

    fn h_list(r: CallToolRequest) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
        dispatch_tool("list_data_sources", r)
    }
    fn h_inspect(r: CallToolRequest) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
        dispatch_tool("inspect_data_source", r)
    }
    fn h_suggest(r: CallToolRequest) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
        dispatch_tool("suggest_data_feed_config", r)
    }

    vec![
        (
            make_tool(
                "list_data_sources",
                "List registered content-addressed datasets (CSV, JSON array, NDJSON) available for `path: \"dataset://<name>\"` bindings, with optional namespace and tag filters.",
                json!({
                    "type": "object",
                    "properties": {
                        "namespace": {
                            "type": "string",
                            "description": "Optional namespace filter (e.g. 'orders', 'default')."
                        },
                        "tag": {
                            "type": "string",
                            "description": "Optional tag filter (e.g. 'prod', 'pii')."
                        }
                    }
                }),
            ),
            h_list,
        ),
        (
            make_tool(
                "inspect_data_source",
                "Inspect a registered dataset's column headers, inferred JSON column types, and up to 20 sampled rows using zero-copy byte-offset slicing.",
                json!({
                    "type": "object",
                    "properties": {
                        "id_or_name": {
                            "type": "string",
                            "description": "Dataset UUID or unique name."
                        },
                        "sample_rows": {
                            "type": "integer",
                            "description": "Number of sample rows to return (default: 5, hard-capped at 20)."
                        }
                    },
                    "required": ["id_or_name"]
                }),
            ),
            h_inspect,
        ),
        (
            make_tool(
                "suggest_data_feed_config",
                "Compute recommended `sample_size`, `max_uses`, `lease_batch_size`, and `on_exhausted` settings for a registered dataset given target VUs and optional expected RPS, returning a compilable YAML snippet.",
                json!({
                    "type": "object",
                    "properties": {
                        "id_or_name": {
                            "type": "string",
                            "description": "Dataset UUID or unique name."
                        },
                        "target_vus": {
                            "type": "integer",
                            "description": "Target concurrent virtual users (>= 1)."
                        },
                        "expected_rps": {
                            "type": "integer",
                            "description": "Optional target requests/iterations per second across the cluster."
                        }
                    },
                    "required": ["id_or_name", "target_vus"]
                }),
            ),
            h_suggest,
        ),
    ]
}

/// Dispatches MCP calls for `list_data_sources`, `inspect_data_source`, and `suggest_data_feed_config`.
pub async fn try_handle_data_source_tool(
    backend: &McpBackend,
    tool_name: &str,
    args: &HashMap<String, Value>,
) -> Option<String> {
    let res = match tool_name {
        "list_data_sources" => {
            let namespace = args.get("namespace").and_then(|v| v.as_str());
            let tag = args.get("tag").and_then(|v| v.as_str());
            list_data_sources_impl(backend, namespace, tag).await
        }
        "inspect_data_source" => {
            let Some(id_or_name) = args
                .get("id_or_name")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                return Some(
                    json!({ "error": "Missing required 'id_or_name' string argument." })
                        .to_string(),
                );
            };
            let sample_rows = args
                .get("sample_rows")
                .and_then(|v| v.as_u64())
                .map(|n| usize::try_from(n).unwrap_or(usize::MAX));
            inspect_data_source_impl(backend, id_or_name, sample_rows).await
        }
        "suggest_data_feed_config" => {
            let Some(id_or_name) = args
                .get("id_or_name")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                return Some(
                    json!({ "error": "Missing required 'id_or_name' string argument." })
                        .to_string(),
                );
            };
            let Some(target_vus) = args
                .get("target_vus")
                .and_then(|v| v.as_u64())
                .and_then(|n| usize::try_from(n).ok())
                .filter(|&n| n >= 1)
            else {
                return Some(
                    json!({ "error": "Missing or invalid 'target_vus' integer argument (must be >= 1)." })
                        .to_string(),
                );
            };
            let expected_rps = args
                .get("expected_rps")
                .and_then(|v| v.as_u64())
                .and_then(|n| usize::try_from(n).ok())
                .filter(|&n| n >= 1);
            suggest_data_feed_config_impl(backend, id_or_name, target_vus, expected_rps).await
        }
        _ => return None,
    };

    Some(match res {
        Ok(val) => val.to_string(),
        Err(e) => json!({ "error": e.to_string() }).to_string(),
    })
}

async fn check_http_json(resp: reqwest::Response) -> Result<Value> {
    let status = resp.status();
    let text = resp.text().await?;
    if !status.is_success() {
        bail!("HTTP {}: {}", status.as_u16(), text);
    }
    Ok(serde_json::from_str(&text)?)
}

async fn list_data_sources_impl(
    backend: &McpBackend,
    namespace: Option<&str>,
    tag: Option<&str>,
) -> Result<Value> {
    match backend {
        McpBackend::Embedded { store, .. } => {
            let records = store.list_data_sources(namespace, tag).await?;
            let views: Vec<DataSourceView> =
                records.into_iter().map(DataSourceView::from).collect();
            let total = views.len();
            Ok(json!({
                "data_sources": views,
                "total": total
            }))
        }
        McpBackend::Remote { server_url, client } => {
            let mut url = reqwest::Url::parse(&format!("{server_url}/api/v1/data-sources"))?;
            {
                let mut pairs = url.query_pairs_mut();
                if let Some(ns) = namespace.map(str::trim).filter(|s| !s.is_empty()) {
                    pairs.append_pair("namespace", ns);
                }
                if let Some(t) = tag.map(str::trim).filter(|s| !s.is_empty()) {
                    pairs.append_pair("tag", t);
                }
            }
            let resp = client.get(url).send().await?;
            check_http_json(resp).await
        }
    }
}

async fn inspect_data_source_impl(
    backend: &McpBackend,
    id_or_name: &str,
    sample_rows: Option<usize>,
) -> Result<Value> {
    let requested = sample_rows.unwrap_or(5);
    let clamped = requested.clamp(1, MAX_INSPECT_SAMPLE_ROWS);
    let was_capped = requested > MAX_INSPECT_SAMPLE_ROWS;

    match backend {
        McpBackend::Embedded { store, .. } => {
            let rec = store
                .get_data_source(id_or_name)
                .await?
                .ok_or_else(|| anyhow!("Data source '{}' not found", id_or_name))?;
            let view = DataSourceView::from(rec.clone());
            let feed_store = FeedStore::from_env(store.data_dir())
                .context("Failed to initialize FeedStore for MCP inspect_data_source")?;
            let ds = feed_store
                .open_mapped_with_self_heal(
                    &rec.sha256,
                    &rec.format,
                    CsvParseOptions::default(),
                    None,
                )
                .await?;
            let index_format = ds.index_format().to_string();
            let index_byte_size = if rec.index_byte_size > 0 {
                rec.index_byte_size
            } else {
                u64::try_from(ds.index_byte_size()).unwrap_or(0)
            };
            let (rows, schema) = tokio::task::spawn_blocking(move || {
                let rows = ds.sample_rows(clamped)?;
                let schema = infer_column_types(&rows, ds.headers());
                Ok::<_, anyhow::Error>((rows, schema))
            })
            .await
            .map_err(|e| anyhow!("Inspect task panicked: {e}"))??;

            let mut out = json!({
                "data_source": view,
                "headers": view.headers,
                "index_format": index_format,
                "index_byte_size": index_byte_size,
                "inferred_schema": schema,
                "sample_rows": rows,
                "sampled_count": rows.len(),
                "capped": was_capped,
            });
            if was_capped && let Some(obj) = out.as_object_mut() {
                obj.insert(
                    "notice".to_string(),
                    Value::String(format!(
                        "Requested sample_rows={} exceeded hard cap of {}; clamped to {}",
                        requested, MAX_INSPECT_SAMPLE_ROWS, MAX_INSPECT_SAMPLE_ROWS
                    )),
                );
            }
            Ok(out)
        }
        McpBackend::Remote { server_url, client } => {
            let mut url = reqwest::Url::parse(&format!(
                "{server_url}/api/v1/data-sources/{}",
                url::form_urlencoded::byte_serialize(id_or_name.as_bytes()).collect::<String>()
            ))?;
            url.query_pairs_mut()
                .append_pair("sample_rows", &requested.to_string());
            let resp = client.get(url).send().await?;
            check_http_json(resp).await
        }
    }
}

async fn suggest_data_feed_config_impl(
    backend: &McpBackend,
    id_or_name: &str,
    target_vus: usize,
    expected_rps: Option<usize>,
) -> Result<Value> {
    let view: DataSourceView = match backend {
        McpBackend::Embedded { store, .. } => {
            let rec = store
                .get_data_source(id_or_name)
                .await?
                .ok_or_else(|| anyhow!("Data source '{}' not found", id_or_name))?;
            DataSourceView::from(rec)
        }
        McpBackend::Remote { server_url, client } => {
            let url = format!(
                "{server_url}/api/v1/data-sources/{}",
                url::form_urlencoded::byte_serialize(id_or_name.as_bytes()).collect::<String>()
            );
            let resp = client.get(url).send().await?;
            let val = check_http_json(resp).await?;
            serde_json::from_value(val)?
        }
    };

    let row_count = usize::try_from(view.row_count).unwrap_or(usize::MAX).max(1);
    let rps_est = expected_rps.unwrap_or_else(|| target_vus.saturating_mul(2).max(1));
    let five_sec_demand = rps_est.saturating_mul(5);
    let lease_batch_size = five_sec_demand.clamp(1, 50_000);

    let (sample_size, max_uses, sampling, on_exhausted) = if row_count >= 100_000 {
        (
            Some(row_count.min(1_000_000)),
            Some(1u8),
            "shuffle",
            "stop_vu",
        )
    } else if row_count >= target_vus.saturating_mul(10) {
        (Some(row_count), Some(1u8), "shuffle", "stop_vu")
    } else {
        let needed_uses = target_vus
            .saturating_mul(10)
            .div_ceil(row_count)
            .clamp(1, 10);
        (None, Some(needed_uses as u8), "shuffle", "stop_vu")
    };

    let source_dsl_kind = match view.format.as_str() {
        "csv" => "csv",
        _ => "json",
    };
    let sample_field = view
        .headers
        .first()
        .cloned()
        .unwrap_or_else(|| "id".to_string());
    let sample_size_line = sample_size
        .map(|s| format!("    sample_size: {s}\n"))
        .unwrap_or_default();
    let max_uses_line = max_uses
        .map(|m| format!("    max_uses: {m}\n"))
        .unwrap_or_default();

    let data_sources_snippet = format!(
        "data_sources:\n  - name: {name}\n    source: {kind}\n    path: \"dataset://{name}\"\n    sampling: {sampling}\n{sample_size_line}{max_uses_line}    lease_batch_size: {lease_batch_size}\n    on_exhausted: {on_exhausted}\n",
        name = view.name,
        kind = source_dsl_kind,
    );

    let full_yaml = format!(
        "test: {ns}.{name}_load\nconfig:\n  virtual_users: {target_vus}\n  duration: 60s\n  mock_strategy: auto\n{data_sources_snippet}scenario:\n  - name: call_sut\n    protocol: https\n    endpoint: /api/v1/items\n    method: POST\n    body:\n      sample_key: \"${{${name}.{sample_field}}}\"\n    mock:\n      response:\n        status: 200\n        body:\n          ok: true\n    validate:\n      - response.status == 200\n",
        ns = view.namespace,
        name = view.name,
    );

    let rationale = format!(
        "Dataset '{}' has {} rows ({} format). Sized lease_batch_size={} (~5s demand at {} RPS across {} VUs, clamped [1, 50000]). Using sampling='{}' with on_exhausted='{}' for deterministic HA dispatch.",
        view.name,
        view.row_count,
        view.format,
        lease_batch_size,
        rps_est,
        target_vus,
        sampling,
        on_exhausted
    );

    Ok(json!({
        "dataset": view.name,
        "target_vus": target_vus,
        "expected_rps": rps_est,
        "recommended": {
            "path": format!("dataset://{}", view.name),
            "source": source_dsl_kind,
            "sampling": sampling,
            "sample_size": sample_size,
            "max_uses": max_uses,
            "lease_batch_size": lease_batch_size,
            "on_exhausted": on_exhausted
        },
        "data_sources_snippet": data_sources_snippet,
        "yaml": full_yaml,
        "rationale": rationale
    }))
}
