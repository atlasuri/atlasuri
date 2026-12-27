//! MCP discovery, sizing, and lifecycle tools for content-addressed `data_sources`.

use crate::admin::data_sources_api::{
    DataSourceView, MAX_INSPECT_SAMPLE_ROWS, infer_format_hint, parse_tags_input,
};
use crate::engine::feed_store::{FeedStore, IngestedFeed, validate_dataset_name};
use crate::engine::mapped_data_source::{CsvParseOptions, infer_column_types};
use crate::engine::storage::DataSourceRecord;
use crate::mcp::server::McpBackend;
use anyhow::{Context, Result, anyhow, bail};
use bytes::Bytes;
use chrono::Utc;
use futures_util::stream;
use mcp_core::types::{CallToolRequest, CallToolResponse, Tool};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use tokio_util::io::ReaderStream;
use uuid::Uuid;

/// Hard cap (`10 MiB`) on inline `content` passed to `upload_data_source` / `update_data_source`.
pub const MAX_MCP_INLINE_CONTENT_BYTES: usize = 10 * 1024 * 1024;

type ToolHandler = fn(CallToolRequest) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>>;

fn make_tool(name: &str, description: &str, input_schema: Value) -> Tool {
    Tool {
        name: name.to_string(),
        description: Some(description.to_string()),
        input_schema,
        annotations: None,
    }
}

/// Returns `(Tool, handler)` registrations for data source discovery, sizing, and lifecycle tools.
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
    fn h_upload(r: CallToolRequest) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
        dispatch_tool("upload_data_source", r)
    }
    fn h_update(r: CallToolRequest) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
        dispatch_tool("update_data_source", r)
    }
    fn h_delete(r: CallToolRequest) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
        dispatch_tool("delete_data_source", r)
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
        (
            make_tool(
                "upload_data_source",
                "Register a content-addressed dataset (CSV, JSON array, or NDJSON) from an allow-listed host `path` (ATLASURI_MCP_UPLOAD_ROOTS) or inline `content` (<= 10 MiB).",
                json!({
                    "type": "object",
                    "properties": {
                        "name": {
                            "type": "string",
                            "description": "Unique dataset name (letters, digits, '.', '_', '-')."
                        },
                        "path": {
                            "type": "string",
                            "description": "Host file path under ATLASURI_MCP_UPLOAD_ROOTS (mutually exclusive with 'content')."
                        },
                        "content": {
                            "type": "string",
                            "description": "Inline UTF-8 dataset content capped at 10 MiB (mutually exclusive with 'path')."
                        },
                        "format": {
                            "type": "string",
                            "enum": ["csv", "json"],
                            "description": "Optional format override; inferred from path extension or defaults to 'csv'."
                        },
                        "namespace": {
                            "type": "string",
                            "description": "Optional namespace (default: 'default')."
                        },
                        "tags": {
                            "description": "Optional array of tag strings or comma-separated string.",
                            "oneOf": [
                                { "type": "array", "items": { "type": "string" } },
                                { "type": "string" }
                            ]
                        },
                        "sha256": {
                            "type": "string",
                            "description": "Optional expected lowercase/uppercase hex SHA-256 checksum to verify."
                        }
                    },
                    "required": ["name"]
                }),
            ),
            h_upload,
        ),
        (
            make_tool(
                "update_data_source",
                "Update a registered dataset's metadata (name, namespace, tags) or replace its content (subject to active-run 409 guard).",
                json!({
                    "type": "object",
                    "properties": {
                        "id_or_name": {
                            "type": "string",
                            "description": "Existing dataset UUID or unique name."
                        },
                        "name": {
                            "type": "string",
                            "description": "Optional new unique name."
                        },
                        "namespace": {
                            "type": "string",
                            "description": "Optional new namespace."
                        },
                        "tags": {
                            "description": "Optional replacement tags (array of strings or comma-separated string).",
                            "oneOf": [
                                { "type": "array", "items": { "type": "string" } },
                                { "type": "string" }
                            ]
                        },
                        "path": {
                            "type": "string",
                            "description": "Optional replacement host file path under ATLASURI_MCP_UPLOAD_ROOTS."
                        },
                        "content": {
                            "type": "string",
                            "description": "Optional replacement inline UTF-8 content (<= 10 MiB)."
                        },
                        "format": {
                            "type": "string",
                            "enum": ["csv", "json"],
                            "description": "Optional format when replacing content."
                        },
                        "sha256": {
                            "type": "string",
                            "description": "Optional expected SHA-256 checksum when replacing content."
                        }
                    },
                    "required": ["id_or_name"]
                }),
            ),
            h_update,
        ),
        (
            make_tool(
                "delete_data_source",
                "Delete a registered dataset by UUID or name (returns 409 Conflict if referenced by an active run).",
                json!({
                    "type": "object",
                    "properties": {
                        "id_or_name": {
                            "type": "string",
                            "description": "Dataset UUID or unique name."
                        }
                    },
                    "required": ["id_or_name"]
                }),
            ),
            h_delete,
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
        "upload_data_source" => {
            let Some(name) = args
                .get("name")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                return Some(
                    json!({ "error": "Missing required 'name' string argument." }).to_string(),
                );
            };
            let path = args.get("path").and_then(|v| v.as_str());
            let content = args.get("content").and_then(|v| v.as_str());
            let format = args.get("format").and_then(|v| v.as_str());
            let namespace = args.get("namespace").and_then(|v| v.as_str());
            let tags = parse_tags_value(args.get("tags"));
            let sha256 = args.get("sha256").and_then(|v| v.as_str());
            upload_data_source_impl(
                backend,
                UploadDataSourceParams {
                    name,
                    path,
                    content,
                    format,
                    namespace,
                    tags,
                    expected_sha256: sha256,
                },
            )
            .await
        }
        "update_data_source" => {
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
            let name = args.get("name").and_then(|v| v.as_str());
            let namespace = args.get("namespace").and_then(|v| v.as_str());
            let tags = args.get("tags").map(|v| parse_tags_value(Some(v)));
            let path = args.get("path").and_then(|v| v.as_str());
            let content = args.get("content").and_then(|v| v.as_str());
            let format = args.get("format").and_then(|v| v.as_str());
            let sha256 = args.get("sha256").and_then(|v| v.as_str());
            update_data_source_impl(
                backend,
                UpdateDataSourceParams {
                    id_or_name,
                    name,
                    namespace,
                    tags,
                    path,
                    content,
                    format,
                    expected_sha256: sha256,
                },
            )
            .await
        }
        "delete_data_source" => {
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
            delete_data_source_impl(backend, id_or_name).await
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

struct UploadDataSourceParams<'a> {
    name: &'a str,
    path: Option<&'a str>,
    content: Option<&'a str>,
    format: Option<&'a str>,
    namespace: Option<&'a str>,
    tags: Vec<String>,
    expected_sha256: Option<&'a str>,
}

struct UpdateDataSourceParams<'a> {
    id_or_name: &'a str,
    name: Option<&'a str>,
    namespace: Option<&'a str>,
    tags: Option<Vec<String>>,
    path: Option<&'a str>,
    content: Option<&'a str>,
    format: Option<&'a str>,
    expected_sha256: Option<&'a str>,
}

fn parse_tags_value(val: Option<&Value>) -> Vec<String> {
    match val {
        Some(Value::Array(arr)) => arr
            .iter()
            .filter_map(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect(),
        Some(Value::String(s)) => parse_tags_input(s),
        _ => Vec::new(),
    }
}

fn resolve_allowed_upload_path(raw_path: &str) -> Result<PathBuf> {
    let raw_roots = std::env::var("ATLASURI_MCP_UPLOAD_ROOTS")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            anyhow!(
                "Host path uploads require ATLASURI_MCP_UPLOAD_ROOTS to be configured on the server"
            )
        })?;

    let allowed_roots: Vec<PathBuf> = std::env::split_paths(&raw_roots)
        .filter_map(|p| std::fs::canonicalize(p).ok())
        .collect();
    if allowed_roots.is_empty() {
        bail!("ATLASURI_MCP_UPLOAD_ROOTS does not contain any existing directories");
    }

    let candidate = Path::new(raw_path.trim());
    if raw_path.trim().is_empty() {
        bail!("'path' must not be empty");
    }
    let canonical = std::fs::canonicalize(candidate)
        .with_context(|| format!("Upload path '{}' does not exist or is unreadable", raw_path))?;

    if !allowed_roots
        .iter()
        .any(|root| canonical.starts_with(root))
    {
        bail!(
            "Access denied: path '{}' is outside ATLASURI_MCP_UPLOAD_ROOTS",
            raw_path
        );
    }

    let meta = std::fs::metadata(&canonical)
        .with_context(|| format!("Failed reading metadata for '{}'", raw_path))?;
    if !meta.is_file() {
        bail!("Upload path '{}' is not a regular file", raw_path);
    }
    Ok(canonical)
}

async fn ingest_from_path_or_content(
    feed_store: &FeedStore,
    path: Option<&str>,
    content: Option<&str>,
    format_opt: Option<&str>,
    expected_sha256: Option<&str>,
) -> Result<IngestedFeed> {
    let (ingested, _) = match (path, content) {
        (Some(_), Some(_)) => {
            bail!("Provide either 'path' or 'content', not both");
        }
        (None, None) => {
            bail!("Either 'path' or 'content' is required");
        }
        (Some(p), None) => {
            let safe_path = resolve_allowed_upload_path(p)?;
            let format_hint = infer_format_hint(
                format_opt,
                safe_path.file_name().and_then(|s| s.to_str()),
            );
            let file = tokio::fs::File::open(&safe_path)
                .await
                .with_context(|| format!("Failed opening '{}'", safe_path.display()))?;
            let stream = ReaderStream::with_capacity(file, 64 * 1024);
            let ingested = feed_store.ingest_async_stream(stream, &format_hint).await?;
            (ingested, format_hint)
        }
        (None, Some(inline)) => {
            if inline.len() > MAX_MCP_INLINE_CONTENT_BYTES {
                bail!(
                    "Inline 'content' ({} bytes) exceeds {} byte cap; use 'path' or REST multipart upload for larger datasets",
                    inline.len(),
                    MAX_MCP_INLINE_CONTENT_BYTES
                );
            }
            if inline.is_empty() {
                bail!("uploaded dataset content is empty (0 bytes)");
            }
            let format_hint = infer_format_hint(format_opt, None);
            let bytes = Bytes::copy_from_slice(inline.as_bytes());
            let stream = stream::iter(vec![Ok::<Bytes, std::io::Error>(bytes)]);
            let ingested = feed_store.ingest_async_stream(stream, &format_hint).await?;
            (ingested, format_hint)
        }
    };

    if let Some(expected) = expected_sha256.map(str::trim).filter(|s| !s.is_empty())
        && !ingested.sha256.eq_ignore_ascii_case(expected)
    {
        bail!(
            "SHA-256 mismatch: expected '{}', computed '{}'",
            expected,
            ingested.sha256
        );
    }

    Ok(ingested)
}

async fn upload_data_source_impl(
    backend: &McpBackend,
    params: UploadDataSourceParams<'_>,
) -> Result<Value> {
    let clean_name = validate_dataset_name(params.name)?;
    let clean_namespace = params
        .namespace
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("default")
        .to_string();

    match backend {
        McpBackend::Embedded { store, .. } => {
            if store.get_data_source(&clean_name).await?.is_some() {
                bail!("HTTP 409 Conflict: Data source '{}' already exists", clean_name);
            }
            let feed_store = FeedStore::from_env(store.data_dir())
                .context("Failed to initialize FeedStore for MCP upload_data_source")?;
            let ingested = ingest_from_path_or_content(
                &feed_store,
                params.path,
                params.content,
                params.format,
                params.expected_sha256,
            )
            .await?;

            if store.get_data_source(&clean_name).await?.is_some() {
                if store.count_data_sources_by_sha256(&ingested.sha256).await.unwrap_or(0) == 0 {
                    let _ = feed_store.delete_blob(&ingested.sha256).await;
                }
                bail!("HTTP 409 Conflict: Data source '{}' already exists", clean_name);
            }

            let now = Utc::now();
            let rec = DataSourceRecord {
                id: Uuid::new_v4().to_string(),
                name: clean_name,
                namespace: clean_namespace,
                format: ingested.format.as_str().to_string(),
                file_path: format!("{}.data", ingested.sha256),
                sha256: ingested.sha256,
                row_count: ingested.row_count,
                byte_size: ingested.byte_size,
                headers_json: serde_json::to_string(&ingested.headers)
                    .unwrap_or_else(|_| "[]".to_string()),
                tags_json: serde_json::to_string(&params.tags)
                    .unwrap_or_else(|_| "[]".to_string()),
                index_format: ingested.index_format,
                index_byte_size: ingested.index_byte_size,
                created_at: now,
                updated_at: now,
            };
            store.insert_data_source(&rec).await?;
            Ok(serde_json::to_value(DataSourceView::from(rec))?)
        }
        McpBackend::Remote { server_url, client } => {
            let (body, inferred_fmt) = match (params.path, params.content) {
                (Some(_), Some(_)) => bail!("Provide either 'path' or 'content', not both"),
                (None, None) => bail!("Either 'path' or 'content' is required"),
                (Some(p), None) => {
                    let safe_path = resolve_allowed_upload_path(p)?;
                    let fmt = infer_format_hint(
                        params.format,
                        safe_path.file_name().and_then(|s| s.to_str()),
                    );
                    let file = tokio::fs::File::open(&safe_path).await?;
                    let stream = ReaderStream::with_capacity(file, 64 * 1024);
                    (reqwest::Body::wrap_stream(stream), fmt)
                }
                (None, Some(inline)) => {
                    if inline.len() > MAX_MCP_INLINE_CONTENT_BYTES {
                        bail!(
                            "Inline 'content' ({} bytes) exceeds {} byte cap",
                            inline.len(),
                            MAX_MCP_INLINE_CONTENT_BYTES
                        );
                    }
                    if inline.is_empty() {
                        bail!("uploaded dataset content is empty (0 bytes)");
                    }
                    let fmt = infer_format_hint(params.format, None);
                    (reqwest::Body::from(inline.to_string()), fmt)
                }
            };

            let mut url = reqwest::Url::parse(&format!("{server_url}/api/v1/data-sources"))?;
            {
                let mut pairs = url.query_pairs_mut();
                pairs.append_pair("name", &clean_name);
                pairs.append_pair("namespace", &clean_namespace);
                pairs.append_pair("format", &inferred_fmt);
                if !params.tags.is_empty() {
                    pairs.append_pair("tags", &params.tags.join(","));
                }
            }
            let resp = client.post(url).body(body).send().await?;
            let val = check_http_json(resp).await?;
            if let Some(expected) = params
                .expected_sha256
                .map(str::trim)
                .filter(|s| !s.is_empty())
                && let Some(actual) = val.get("sha256").and_then(|v| v.as_str())
                && !actual.eq_ignore_ascii_case(expected)
            {
                bail!("SHA-256 mismatch: expected '{}', computed '{}'", expected, actual);
            }
            Ok(val)
        }
    }
}

async fn update_data_source_impl(
    backend: &McpBackend,
    params: UpdateDataSourceParams<'_>,
) -> Result<Value> {
    match backend {
        McpBackend::Embedded { store, .. } => {
            let existing = store
                .get_data_source(params.id_or_name)
                .await?
                .ok_or_else(|| anyhow!("Data source '{}' not found", params.id_or_name))?;

            let next_name = match params.name {
                Some(raw) => validate_dataset_name(raw)?,
                None => existing.name.clone(),
            };
            if next_name != existing.name && store.get_data_source(&next_name).await?.is_some() {
                bail!("HTTP 409 Conflict: Data source '{}' already exists", next_name);
            }
            let next_ns = params
                .namespace
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map_or_else(|| existing.namespace.clone(), str::to_string);
            let next_tags_json = params
                .tags
                .as_ref()
                .map(|t| serde_json::to_string(t).unwrap_or_else(|_| "[]".to_string()))
                .unwrap_or_else(|| existing.tags_json.clone());

            let replacing_content = params.path.is_some() || params.content.is_some();
            if replacing_content {
                if store.is_data_source_in_active_run(&existing.sha256).await? {
                    bail!(
                        "HTTP 409 Conflict: Data source '{}' is referenced by an active run and cannot be replaced",
                        existing.name
                    );
                }
                let feed_store = FeedStore::from_env(store.data_dir())
                    .context("Failed to initialize FeedStore for MCP update_data_source")?;
                let fmt_opt = params.format.or(Some(existing.format.as_str()));
                let ingested = ingest_from_path_or_content(
                    &feed_store,
                    params.path,
                    params.content,
                    fmt_opt,
                    params.expected_sha256,
                )
                .await?;
                let old_sha = existing.sha256.clone();
                let updated = DataSourceRecord {
                    id: existing.id,
                    name: next_name,
                    namespace: next_ns,
                    format: ingested.format.as_str().to_string(),
                    file_path: format!("{}.data", ingested.sha256),
                    sha256: ingested.sha256,
                    row_count: ingested.row_count,
                    byte_size: ingested.byte_size,
                    headers_json: serde_json::to_string(&ingested.headers)
                        .unwrap_or_else(|_| "[]".to_string()),
                    tags_json: next_tags_json,
                    index_format: ingested.index_format,
                    index_byte_size: ingested.index_byte_size,
                    created_at: existing.created_at,
                    updated_at: Utc::now(),
                };
                store.update_data_source(&updated).await?;
                if old_sha != updated.sha256
                    && store.count_data_sources_by_sha256(&old_sha).await.unwrap_or(1) == 0
                {
                    let _ = feed_store.delete_blob(&old_sha).await;
                }
                Ok(serde_json::to_value(DataSourceView::from(updated))?)
            } else {
                let updated = DataSourceRecord {
                    name: next_name,
                    namespace: next_ns,
                    tags_json: next_tags_json,
                    updated_at: Utc::now(),
                    ..existing
                };
                store.update_data_source(&updated).await?;
                Ok(serde_json::to_value(DataSourceView::from(updated))?)
            }
        }
        McpBackend::Remote { server_url, client } => {
            let encoded =
                url::form_urlencoded::byte_serialize(params.id_or_name.as_bytes()).collect::<String>();
            let replacing_content = params.path.is_some() || params.content.is_some();
            if !replacing_content {
                let url = format!("{server_url}/api/v1/data-sources/{encoded}");
                let resp = client
                    .put(url)
                    .json(&json!({
                        "name": params.name,
                        "namespace": params.namespace,
                        "tags": params.tags,
                    }))
                    .send()
                    .await?;
                return check_http_json(resp).await;
            }

            let (body, inferred_fmt) = match (params.path, params.content) {
                (Some(_), Some(_)) => bail!("Provide either 'path' or 'content', not both"),
                (Some(p), None) => {
                    let safe_path = resolve_allowed_upload_path(p)?;
                    let fmt = infer_format_hint(
                        params.format,
                        safe_path.file_name().and_then(|s| s.to_str()),
                    );
                    let file = tokio::fs::File::open(&safe_path).await?;
                    let stream = ReaderStream::with_capacity(file, 64 * 1024);
                    (reqwest::Body::wrap_stream(stream), fmt)
                }
                (None, Some(inline)) => {
                    if inline.len() > MAX_MCP_INLINE_CONTENT_BYTES {
                        bail!(
                            "Inline 'content' ({} bytes) exceeds {} byte cap",
                            inline.len(),
                            MAX_MCP_INLINE_CONTENT_BYTES
                        );
                    }
                    if inline.is_empty() {
                        bail!("uploaded dataset content is empty (0 bytes)");
                    }
                    let fmt = infer_format_hint(params.format, None);
                    (reqwest::Body::from(inline.to_string()), fmt)
                }
                (None, None) => unreachable!(),
            };
            let mut url = reqwest::Url::parse(&format!("{server_url}/api/v1/data-sources/{encoded}"))?;
            {
                let mut pairs = url.query_pairs_mut();
                pairs.append_pair("format", &inferred_fmt);
                if let Some(n) = params.name {
                    pairs.append_pair("name", n);
                }
                if let Some(ns) = params.namespace {
                    pairs.append_pair("namespace", ns);
                }
                if let Some(t) = &params.tags {
                    pairs.append_pair("tags", &t.join(","));
                }
            }
            let resp = client.put(url).body(body).send().await?;
            check_http_json(resp).await
        }
    }
}

async fn delete_data_source_impl(backend: &McpBackend, id_or_name: &str) -> Result<Value> {
    match backend {
        McpBackend::Embedded { store, .. } => {
            let rec = store
                .get_data_source(id_or_name)
                .await?
                .ok_or_else(|| anyhow!("Data source '{}' not found", id_or_name))?;
            if store.is_data_source_in_active_run(&rec.sha256).await? {
                bail!(
                    "HTTP 409 Conflict: Data source '{}' is referenced by an active run and cannot be deleted",
                    rec.name
                );
            }
            store.delete_data_source(&rec.id).await?;
            if store.count_data_sources_by_sha256(&rec.sha256).await.unwrap_or(1) == 0 {
                let feed_store = FeedStore::from_env(store.data_dir())
                    .context("Failed to initialize FeedStore for MCP delete_data_source")?;
                let _ = feed_store.delete_blob(&rec.sha256).await;
            }
            Ok(json!({
                "deleted": true,
                "id": rec.id,
                "name": rec.name
            }))
        }
        McpBackend::Remote { server_url, client } => {
            let encoded =
                url::form_urlencoded::byte_serialize(id_or_name.as_bytes()).collect::<String>();
            let url = format!("{server_url}/api/v1/data-sources/{encoded}");
            let resp = client.delete(url).send().await?;
            check_http_json(resp).await
        }
    }
}
