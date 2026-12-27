//! Admin REST API endpoints for streaming dataset upload, inspection, listing, and deletion.

use crate::admin::server::AppState;
use crate::engine::feed_store::{FeedStoreError, validate_dataset_name};
use crate::engine::mapped_data_source::{CsvParseOptions, infer_column_types};
use crate::engine::storage::DataSourceRecord;
use actix_multipart::Multipart;
use actix_web::{HttpRequest, HttpResponse, Responder, delete, get, http::header, post, put, web};
use chrono::{DateTime, Utc};
use futures_util::{StreamExt as _, TryStreamExt as _};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt as _;
use uuid::Uuid;

/// Hard safety cap on `sample_rows` returned by `GET /api/v1/data-sources/{id_or_name}?sample_rows=...`.
pub const MAX_INSPECT_SAMPLE_ROWS: usize = 20;

#[derive(Debug, Deserialize)]
pub struct ListDataSourcesQuery {
    #[serde(default)]
    pub namespace: Option<String>,
    #[serde(default)]
    pub tag: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct UploadDataSourceQuery {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub namespace: Option<String>,
    #[serde(default)]
    pub format: Option<String>,
    #[serde(default)]
    pub tags: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct InspectDataSourceQuery {
    #[serde(default)]
    pub sample_rows: Option<usize>,
}

/// API representation of a registered dataset in `data_sources`.
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct DataSourceView {
    pub id: String,
    pub name: String,
    pub namespace: String,
    pub format: String,
    pub sha256: String,
    pub row_count: u64,
    pub byte_size: u64,
    pub headers: Vec<String>,
    pub tags: Vec<String>,
    pub index_format: String,
    pub index_byte_size: u64,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl From<DataSourceRecord> for DataSourceView {
    fn from(rec: DataSourceRecord) -> Self {
        let headers: Vec<String> = serde_json::from_str(&rec.headers_json).unwrap_or_default();
        let tags: Vec<String> = serde_json::from_str(&rec.tags_json).unwrap_or_default();
        Self {
            id: rec.id,
            name: rec.name,
            namespace: rec.namespace,
            format: rec.format,
            sha256: rec.sha256,
            row_count: rec.row_count,
            byte_size: rec.byte_size,
            headers,
            tags,
            index_format: rec.index_format,
            index_byte_size: rec.index_byte_size,
            created_at: rec.created_at,
            updated_at: rec.updated_at,
        }
    }
}

pub(crate) fn parse_tags_input(raw: &str) -> Vec<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Vec::new();
    }
    if trimmed.starts_with('[')
        && let Ok(arr) = serde_json::from_str::<Vec<String>>(trimmed)
    {
        return arr
            .into_iter()
            .map(|t| t.trim().to_string())
            .filter(|t| !t.is_empty())
            .collect();
    }
    trimmed
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect()
}

pub(crate) fn infer_format_hint(explicit: Option<&str>, filename: Option<&str>) -> String {
    if let Some(fmt) = explicit.map(str::trim).filter(|s| !s.is_empty()) {
        return fmt.to_ascii_lowercase();
    }
    if let Some(fname) = filename {
        let lower = fname.to_ascii_lowercase();
        if lower.ends_with(".json") || lower.ends_with(".ndjson") || lower.ends_with(".jsonl") {
            return "json".to_string();
        }
    }
    "csv".to_string()
}

fn feed_error_response(err: FeedStoreError) -> HttpResponse {
    match err {
        FeedStoreError::PayloadTooLarge { limit, received } => HttpResponse::PayloadTooLarge()
            .json(json!({
                "error": format!(
                    "Dataset exceeds maximum allowed size of {} bytes (received {} bytes)",
                    limit, received
                ),
                "code": "payload_too_large",
                "limit_bytes": limit,
                "received_bytes": received
            })),
        FeedStoreError::InvalidInput(msg) => HttpResponse::BadRequest().json(json!({
            "error": msg,
            "code": "invalid_input"
        })),
        FeedStoreError::Format(e) => HttpResponse::BadRequest().json(json!({
            "error": format!("Invalid dataset format: {e}"),
            "code": "invalid_dataset_format"
        })),
        FeedStoreError::NotFound(msg) => HttpResponse::NotFound().json(json!({
            "error": msg,
            "code": "not_found"
        })),
        FeedStoreError::Io(e) => HttpResponse::InternalServerError().json(json!({
            "error": format!("Feed I/O error: {e}"),
            "code": "feed_io_error"
        })),
        FeedStoreError::Remote(msg) => HttpResponse::BadGateway().json(json!({
            "error": msg,
            "code": "remote_feed_error"
        })),
    }
}

#[post("/api/v1/data-sources")]
async fn upload_data_source(
    data: web::Data<AppState>,
    req: HttpRequest,
    query: web::Query<UploadDataSourceQuery>,
    payload: web::Payload,
) -> impl Responder {
    let content_type = req
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_ascii_lowercase();

    let (raw_name, namespace, format_opt, tags, ingested) = if content_type
        .starts_with("multipart/form-data")
    {
        let mut multipart = Multipart::new(req.headers(), payload);
        let mut name_field: Option<String> = query.name.clone();
        let mut namespace_field: Option<String> = query.namespace.clone();
        let mut format_field: Option<String> = query.format.clone();
        let mut tags_field: Option<String> = query.tags.clone();
        let mut uploaded_filename: Option<String> = None;
        let mut staged: Option<(std::path::PathBuf, String)> = None;

        while let Some(part_res) = multipart.next().await {
            let mut field = match part_res {
                Ok(f) => f,
                Err(e) => {
                    if let Some((tmp, _)) = staged {
                        let _ = tokio::fs::remove_file(&tmp).await;
                    }
                    return HttpResponse::BadRequest().json(json!({
                        "error": format!("Malformed multipart payload: {e}"),
                        "code": "invalid_multipart"
                    }));
                }
            };
            let field_name = field.name().unwrap_or("").to_string();
            if field_name == "file" {
                uploaded_filename = field
                    .content_disposition()
                    .and_then(|cd| cd.get_filename())
                    .map(str::to_string);
                if let Err(e) = tokio::fs::create_dir_all(data.feed_store.feeds_dir()).await {
                    return HttpResponse::InternalServerError().json(json!({
                        "error": format!("Failed to prepare feeds directory: {e}"),
                        "code": "feed_io_error"
                    }));
                }
                let tmp_path = data.feed_store.new_temp_path();
                let mut file = match tokio::fs::File::create(&tmp_path).await {
                    Ok(f) => f,
                    Err(e) => {
                        return HttpResponse::InternalServerError().json(json!({
                            "error": format!("Failed creating temp upload file: {e}"),
                            "code": "feed_io_error"
                        }));
                    }
                };
                let mut hasher = Sha256::new();
                let mut received = 0u64;
                let max_bytes = data.feed_store.max_feed_bytes();

                while let Some(chunk_res) = field.next().await {
                    let chunk = match chunk_res {
                        Ok(c) => c,
                        Err(e) => {
                            drop(file);
                            let _ = tokio::fs::remove_file(&tmp_path).await;
                            return HttpResponse::BadRequest().json(json!({
                                "error": format!("Upload stream error: {e}"),
                                "code": "invalid_multipart"
                            }));
                        }
                    };
                    received =
                        received.saturating_add(u64::try_from(chunk.len()).unwrap_or(u64::MAX));
                    if received > max_bytes {
                        drop(file);
                        let _ = tokio::fs::remove_file(&tmp_path).await;
                        return feed_error_response(FeedStoreError::PayloadTooLarge {
                            limit: max_bytes,
                            received,
                        });
                    }
                    hasher.update(&chunk);
                    if let Err(e) = file.write_all(&chunk).await {
                        drop(file);
                        let _ = tokio::fs::remove_file(&tmp_path).await;
                        return feed_error_response(FeedStoreError::Io(e));
                    }
                }
                if received == 0 {
                    drop(file);
                    let _ = tokio::fs::remove_file(&tmp_path).await;
                    return feed_error_response(FeedStoreError::InvalidInput(
                        "uploaded dataset file is empty (0 bytes)".to_string(),
                    ));
                }
                if let Err(e) = file.flush().await.and(file.sync_all().await) {
                    drop(file);
                    let _ = tokio::fs::remove_file(&tmp_path).await;
                    return feed_error_response(FeedStoreError::Io(e));
                }
                drop(file);
                staged = Some((tmp_path, hex::encode(hasher.finalize())));
            } else {
                let mut buf = Vec::new();
                while let Some(chunk_res) = field.next().await {
                    let Ok(chunk) = chunk_res else {
                        break;
                    };
                    if buf.len() + chunk.len() > 64 * 1024 {
                        if let Some((tmp, _)) = staged {
                            let _ = tokio::fs::remove_file(&tmp).await;
                        }
                        return HttpResponse::BadRequest().json(json!({
                            "error": format!("Metadata field '{}' exceeds 64 KiB", field_name),
                            "code": "invalid_input"
                        }));
                    }
                    buf.extend_from_slice(&chunk);
                }
                let text = String::from_utf8_lossy(&buf).trim().to_string();
                match field_name.as_str() {
                    "name" if !text.is_empty() => name_field = Some(text),
                    "namespace" if !text.is_empty() => namespace_field = Some(text),
                    "format" if !text.is_empty() => format_field = Some(text),
                    "tags" => tags_field = Some(text),
                    _ => {}
                }
            }
        }

        let Some((tmp_path, sha256)) = staged else {
            return HttpResponse::BadRequest().json(json!({
                "error": "Multipart upload requires a 'file' field",
                "code": "missing_file"
            }));
        };

        let inferred_name = name_field.or_else(|| {
            uploaded_filename.as_deref().map(|f| {
                std::path::Path::new(f)
                    .file_stem()
                    .and_then(|s| s.to_str())
                    .unwrap_or(f)
                    .to_string()
            })
        });
        let format_hint = infer_format_hint(format_field.as_deref(), uploaded_filename.as_deref());
        let ingested = match data
            .feed_store
            .finalize_temp_upload(&tmp_path, sha256, &format_hint)
            .await
        {
            Ok(info) => info,
            Err(e) => return feed_error_response(e),
        };
        let tags = tags_field
            .as_deref()
            .map(parse_tags_input)
            .unwrap_or_default();
        (
            inferred_name.unwrap_or_default(),
            namespace_field,
            Some(format_hint),
            tags,
            ingested,
        )
    } else {
        let format_hint = infer_format_hint(query.format.as_deref(), None);
        let stream = payload.map_err(|e| std::io::Error::other(e.to_string()));
        let ingested = match data
            .feed_store
            .ingest_async_stream(stream, &format_hint)
            .await
        {
            Ok(info) => info,
            Err(e) => return feed_error_response(e),
        };
        let tags = query
            .tags
            .as_deref()
            .map(parse_tags_input)
            .unwrap_or_default();
        (
            query.name.clone().unwrap_or_default(),
            query.namespace.clone(),
            Some(format_hint),
            tags,
            ingested,
        )
    };

    let _ = format_opt;
    let clean_name = match validate_dataset_name(&raw_name) {
        Ok(n) => n,
        Err(e) => return feed_error_response(e),
    };

    if let Ok(Some(_)) = data.store.get_data_source(&clean_name).await {
        return HttpResponse::Conflict().json(json!({
            "error": format!("Data source '{}' already exists", clean_name),
            "code": "duplicate_data_source"
        }));
    }

    let clean_namespace = namespace
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("default")
        .to_string();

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
        headers_json: serde_json::to_string(&ingested.headers).unwrap_or_else(|_| "[]".to_string()),
        tags_json: serde_json::to_string(&tags).unwrap_or_else(|_| "[]".to_string()),
        index_format: ingested.index_format,
        index_byte_size: ingested.index_byte_size,
        created_at: now,
        updated_at: now,
    };

    if let Err(e) = data.store.insert_data_source(&rec).await {
        return HttpResponse::Conflict().json(json!({
            "error": format!("Failed to register data source '{}': {e}", rec.name),
            "code": "data_source_conflict"
        }));
    }

    HttpResponse::Created().json(DataSourceView::from(rec))
}

#[get("/api/v1/data-sources")]
async fn list_data_sources(
    data: web::Data<AppState>,
    query: web::Query<ListDataSourcesQuery>,
) -> impl Responder {
    match data
        .store
        .list_data_sources(query.namespace.as_deref(), query.tag.as_deref())
        .await
    {
        Ok(records) => {
            let views: Vec<DataSourceView> =
                records.into_iter().map(DataSourceView::from).collect();
            let total = views.len();
            HttpResponse::Ok().json(json!({
                "data_sources": views,
                "total": total
            }))
        }
        Err(e) => HttpResponse::InternalServerError().json(json!({
            "error": format!("Failed to list data sources: {e}"),
            "code": "storage_error"
        })),
    }
}

#[get("/api/v1/data-sources/{id_or_name}")]
async fn get_data_source(
    data: web::Data<AppState>,
    path: web::Path<String>,
    query: web::Query<InspectDataSourceQuery>,
) -> impl Responder {
    let key = path.into_inner();
    let rec = match data.store.get_data_source(&key).await {
        Ok(Some(r)) => r,
        Ok(None) => {
            return HttpResponse::NotFound().json(json!({
                "error": format!("Data source '{}' not found", key),
                "code": "not_found"
            }));
        }
        Err(e) => {
            return HttpResponse::InternalServerError().json(json!({
                "error": format!("Failed to load data source '{}': {e}", key),
                "code": "storage_error"
            }));
        }
    };

    let view = DataSourceView::from(rec.clone());
    let Some(requested_rows) = query.sample_rows else {
        return HttpResponse::Ok().json(view);
    };

    let limit = requested_rows.clamp(1, MAX_INSPECT_SAMPLE_ROWS);
    let capped = requested_rows > MAX_INSPECT_SAMPLE_ROWS;
    let ds = match data
        .feed_store
        .open_mapped_with_self_heal(
            &rec.sha256,
            &rec.format,
            CsvParseOptions::default(),
            Some(std::sync::Arc::clone(&data.prometheus)),
        )
        .await
    {
        Ok(ds) => ds,
        Err(e) => return feed_error_response(e),
    };
    let index_format = ds.index_format().to_string();
    let index_byte_size = if rec.index_byte_size > 0 {
        rec.index_byte_size
    } else {
        u64::try_from(ds.index_byte_size()).unwrap_or(0)
    };
    let sampled_res = tokio::task::spawn_blocking(move || {
        let rows = ds.sample_rows(limit)?;
        let schema = infer_column_types(&rows, ds.headers());
        Ok::<(Vec<serde_json::Map<String, Value>>, _), anyhow::Error>((rows, schema))
    })
    .await;

    match sampled_res {
        Ok(Ok((rows, schema))) => {
            let mut payload = json!({
                "data_source": view,
                "headers": view.headers,
                "index_format": index_format,
                "index_byte_size": index_byte_size,
                "inferred_schema": schema,
                "sample_rows": rows,
                "sampled_count": rows.len(),
                "capped": capped,
            });
            if capped && let Some(obj) = payload.as_object_mut() {
                obj.insert(
                    "notice".to_string(),
                    Value::String(format!(
                        "Requested sample_rows={} exceeded maximum cap of {}; clamped to {}",
                        requested_rows, MAX_INSPECT_SAMPLE_ROWS, MAX_INSPECT_SAMPLE_ROWS
                    )),
                );
            }
            HttpResponse::Ok().json(payload)
        }
        Ok(Err(e)) => HttpResponse::InternalServerError().json(json!({
            "error": format!("Failed inspecting data source '{}': {e}", key),
            "code": "inspect_error"
        })),
        Err(e) => HttpResponse::InternalServerError().json(json!({
            "error": format!("Inspect task panicked: {e}"),
            "code": "inspect_error"
        })),
    }
}

#[derive(Debug, Deserialize)]
pub struct UpdateDataSourceMetadataBody {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub namespace: Option<String>,
    #[serde(default)]
    pub tags: Option<Vec<String>>,
}

#[put("/api/v1/data-sources/{id_or_name}")]
async fn update_data_source(
    data: web::Data<AppState>,
    path: web::Path<String>,
    req: HttpRequest,
    query: web::Query<UploadDataSourceQuery>,
    payload: web::Payload,
) -> impl Responder {
    let key = path.into_inner();
    let existing = match data.store.get_data_source(&key).await {
        Ok(Some(r)) => r,
        Ok(None) => {
            return HttpResponse::NotFound().json(json!({
                "error": format!("Data source '{}' not found", key),
                "code": "not_found"
            }));
        }
        Err(e) => {
            return HttpResponse::InternalServerError().json(json!({
                "error": format!("Failed looking up data source '{}': {e}", key),
                "code": "storage_error"
            }));
        }
    };

    let content_type = req
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_ascii_lowercase();

    if content_type.starts_with("application/json") && query.format.is_none() {
        let mut body = Vec::new();
        let mut stream = payload;
        while let Some(chunk_res) = stream.next().await {
            let Ok(chunk) = chunk_res else {
                return HttpResponse::BadRequest().json(json!({
                    "error": "Failed reading JSON body",
                    "code": "invalid_input"
                }));
            };
            if body.len() + chunk.len() > 256 * 1024 {
                return HttpResponse::PayloadTooLarge().json(json!({
                    "error": "Metadata JSON body exceeds 256 KiB",
                    "code": "payload_too_large"
                }));
            }
            body.extend_from_slice(&chunk);
        }
        let parsed: UpdateDataSourceMetadataBody = match serde_json::from_slice(&body) {
            Ok(p) => p,
            Err(e) => {
                return HttpResponse::BadRequest().json(json!({
                    "error": format!("Invalid JSON metadata payload: {e}"),
                    "code": "invalid_input"
                }));
            }
        };
        let next_name = match parsed.name.as_deref().or(query.name.as_deref()) {
            Some(raw) => match validate_dataset_name(raw) {
                Ok(n) => n,
                Err(e) => return feed_error_response(e),
            },
            None => existing.name.clone(),
        };
        if next_name != existing.name
            && let Ok(Some(_)) = data.store.get_data_source(&next_name).await
        {
            return HttpResponse::Conflict().json(json!({
                "error": format!("Data source '{}' already exists", next_name),
                "code": "duplicate_data_source"
            }));
        }
        let next_ns = parsed
            .namespace
            .as_deref()
            .or(query.namespace.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map_or_else(|| existing.namespace.clone(), str::to_string);
        let next_tags_json = parsed
            .tags
            .as_ref()
            .map(|t| serde_json::to_string(t).unwrap_or_else(|_| "[]".to_string()))
            .or_else(|| {
                query
                    .tags
                    .as_deref()
                    .map(|raw| serde_json::to_string(&parse_tags_input(raw)).unwrap_or_else(|_| "[]".to_string()))
            })
            .unwrap_or_else(|| existing.tags_json.clone());

        let updated = DataSourceRecord {
            name: next_name,
            namespace: next_ns,
            tags_json: next_tags_json,
            updated_at: Utc::now(),
            ..existing
        };
        if let Err(e) = data.store.update_data_source(&updated).await {
            return HttpResponse::Conflict().json(json!({
                "error": format!("Failed updating data source '{}': {e}", updated.name),
                "code": "data_source_conflict"
            }));
        }
        return HttpResponse::Ok().json(DataSourceView::from(updated));
    }

    match data.store.is_data_source_in_active_run(&existing.sha256).await {
        Ok(true) => {
            return HttpResponse::Conflict().json(json!({
                "error": format!(
                    "Data source '{}' is referenced by an active run and its content cannot be replaced",
                    existing.name
                ),
                "code": "data_source_in_use"
            }));
        }
        Ok(false) => {}
        Err(e) => {
            return HttpResponse::InternalServerError().json(json!({
                "error": format!("Failed checking active run references: {e}"),
                "code": "storage_error"
            }));
        }
    }

    let format_hint = infer_format_hint(query.format.as_deref(), Some(&existing.format));
    let stream = payload.map_err(|e| std::io::Error::other(e.to_string()));
    let ingested = match data.feed_store.ingest_async_stream(stream, &format_hint).await {
        Ok(info) => info,
        Err(e) => return feed_error_response(e),
    };

    let next_name = match query.name.as_deref() {
        Some(raw) => match validate_dataset_name(raw) {
            Ok(n) => n,
            Err(e) => return feed_error_response(e),
        },
        None => existing.name.clone(),
    };
    if next_name != existing.name
        && let Ok(Some(_)) = data.store.get_data_source(&next_name).await
    {
        return HttpResponse::Conflict().json(json!({
            "error": format!("Data source '{}' already exists", next_name),
            "code": "duplicate_data_source"
        }));
    }
    let next_ns = query
        .namespace
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map_or_else(|| existing.namespace.clone(), str::to_string);
    let next_tags_json = query
        .tags
        .as_deref()
        .map(|raw| serde_json::to_string(&parse_tags_input(raw)).unwrap_or_else(|_| "[]".to_string()))
        .unwrap_or_else(|| existing.tags_json.clone());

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
        headers_json: serde_json::to_string(&ingested.headers).unwrap_or_else(|_| "[]".to_string()),
        tags_json: next_tags_json,
        index_format: ingested.index_format,
        index_byte_size: ingested.index_byte_size,
        created_at: existing.created_at,
        updated_at: Utc::now(),
    };
    if let Err(e) = data.store.update_data_source(&updated).await {
        return HttpResponse::Conflict().json(json!({
            "error": format!("Failed updating data source '{}': {e}", updated.name),
            "code": "data_source_conflict"
        }));
    }
    if old_sha != updated.sha256
        && let Ok(0) = data.store.count_data_sources_by_sha256(&old_sha).await
    {
        let _ = data.feed_store.delete_blob(&old_sha).await;
    }
    HttpResponse::Ok().json(DataSourceView::from(updated))
}

#[delete("/api/v1/data-sources/{id_or_name}")]
async fn delete_data_source(data: web::Data<AppState>, path: web::Path<String>) -> impl Responder {
    let key = path.into_inner();
    let rec = match data.store.get_data_source(&key).await {
        Ok(Some(r)) => r,
        Ok(None) => {
            return HttpResponse::NotFound().json(json!({
                "error": format!("Data source '{}' not found", key),
                "code": "not_found"
            }));
        }
        Err(e) => {
            return HttpResponse::InternalServerError().json(json!({
                "error": format!("Failed looking up data source '{}': {e}", key),
                "code": "storage_error"
            }));
        }
    };

    match data.store.is_data_source_in_active_run(&rec.sha256).await {
        Ok(true) => {
            return HttpResponse::Conflict().json(json!({
                "error": format!(
                    "Data source '{}' is referenced by an active run and cannot be deleted",
                    rec.name
                ),
                "code": "data_source_in_use"
            }));
        }
        Ok(false) => {}
        Err(e) => {
            return HttpResponse::InternalServerError().json(json!({
                "error": format!("Failed checking active run references: {e}"),
                "code": "storage_error"
            }));
        }
    }

    if let Err(e) = data.store.delete_data_source(&rec.id).await {
        return HttpResponse::InternalServerError().json(json!({
            "error": format!("Failed deleting data source '{}': {e}", rec.name),
            "code": "storage_error"
        }));
    }

    if let Ok(0) = data.store.count_data_sources_by_sha256(&rec.sha256).await {
        let _ = data.feed_store.delete_blob(&rec.sha256).await;
    }

    HttpResponse::Ok().json(json!({
        "deleted": true,
        "id": rec.id,
        "name": rec.name
    }))
}

/// Registers the `/api/v1/data-sources` HTTP routes.
pub fn configure_data_source_routes(cfg: &mut web::ServiceConfig) {
    cfg.service(upload_data_source)
        .service(list_data_sources)
        .service(get_data_source)
        .service(update_data_source)
        .service(delete_data_source);
}
