//! PostgreSQL protocol executor supporting pooled queries, parameterized writes (`INSERT`/`UPDATE`/`DELETE`/`UPSERT`/`RETURNING`),
//! atomic transaction blocks, uniform `{ row_count, rows_affected, rows }` responses, guardrails, and `hotpath-rs` instrumentation.

use crate::dsl::dsl_parser::{PostgresDefaults, PostgresStepConfig, Step};
use crate::engine::context::VuContext;
use crate::engine::error::{
    ConnectorError, ConnectorResult, classify_anyhow_error, classify_sqlx_error,
};
use crate::engine::protocol::{ProtocolExecutor, ProtocolResponse};
use async_trait::async_trait;
use futures_util::TryStreamExt;
use serde_json::{Map, Value, json};
use sqlx::postgres::{PgArguments, PgRow};
use sqlx::query::Query;
use sqlx::{Column, Either, Executor, Postgres, Row, TypeInfo};
use std::collections::HashMap;
use std::time::Instant;

pub const DEFAULT_MAX_BYTES: u64 = 10 * 1024 * 1024; // 10 MiB
pub const MAX_ALLOWED_BYTES: u64 = 1024 * 1024 * 1024; // 1 GiB

/// Returns true when the configured endpoint selects local non-failing no-op mode.
#[must_use]
pub fn is_noop_endpoint(endpoint: &str) -> bool {
    let trimmed = endpoint.trim().trim_end_matches('/').to_ascii_lowercase();
    matches!(
        trimmed.as_str(),
        "noop" | "postgres://noop" | "postgresql://noop" | "noop://postgres"
    )
}

/// Acquires a worker-shared `sqlx::PgPool` for a PostgreSQL step.
#[hotpath::measure]
pub(crate) async fn postgres_pool(step: &Step, ctx: &VuContext) -> anyhow::Result<sqlx::PgPool> {
    let pm = ctx.pools();
    let eff = pm.resolve_step_profiles(step, &ctx.profile_defaults)?;
    let raw = step
        .connection
        .as_ref()
        .or(step.endpoint.as_ref())
        .or_else(|| {
            ctx.postgres_defaults
                .as_ref()
                .and_then(|d| d.endpoint.as_ref())
        })
        .map(|v| ctx.interpolate(v));
    anyhow::ensure!(
        eff.connection.is_some() || raw.is_some(),
        "Postgres protocol requires an endpoint or connection"
    );
    pm.get_postgres_pool(
        eff.connection.as_ref(),
        raw.as_deref(),
        eff.auth.as_ref(),
        eff.tls.as_ref(),
    )
    .await
}

pub struct PostgresExecutor;

#[async_trait]
impl ProtocolExecutor for PostgresExecutor {
    #[tracing::instrument(level = "debug", name = "atlasuri.protocol.postgres", skip_all, fields(step_name = %step.name))]
    async fn execute(&self, step: &Step, ctx: &mut VuContext) -> ConnectorResult<ProtocolResponse> {
        let pg_cfg = step.postgres.as_ref();
        let raw_endpoint = step
            .connection
            .as_deref()
            .or(step.endpoint.as_deref())
            .or_else(|| {
                ctx.postgres_defaults
                    .as_ref()
                    .and_then(|d| d.endpoint.as_deref())
            })
            .map(|s| ctx.interpolate(s))
            .unwrap_or_default();

        let operation = pg_cfg
            .and_then(|p| p.operation.as_deref())
            .or(step.method.as_deref())
            .map(|s| ctx.interpolate(s).trim().to_ascii_lowercase())
            .unwrap_or_else(|| {
                if pg_cfg.is_some_and(|p| p.statements.is_some() || p.transaction == Some(true)) {
                    "transaction".to_string()
                } else {
                    "query".to_string()
                }
            });

        if is_noop_endpoint(&raw_endpoint) || operation == "noop" {
            return Ok(noop_response(&operation));
        }

        let (max_rows, max_bytes) = resolve_guardrails(pg_cfg, ctx.postgres_defaults.as_ref())?;

        enum PreparedPgOp {
            Ping,
            Transaction(Vec<(String, Vec<Value>)>),
            Single(String, Vec<Value>),
        }

        let prepared = match operation.as_str() {
            "ping" => PreparedPgOp::Ping,
            "transaction" | "tx" => {
                PreparedPgOp::Transaction(resolve_transaction_statements(step, pg_cfg, ctx)?)
            }
            "query" | "execute" | "exec" | "select" | "insert" | "update" | "delete" | "upsert" => {
                let query_str = resolve_query_str(step, pg_cfg, ctx)?;
                let params = resolve_params(pg_cfg.and_then(|p| p.params.as_deref()), ctx)?;
                PreparedPgOp::Single(query_str, params)
            }
            other => {
                return Err(ConnectorError::config(format!(
                    "Unsupported PostgreSQL operation '{other}': expected query, execute, transaction, ping, or noop"
                )));
            }
        };

        let pool = postgres_pool(step, ctx)
            .await
            .map_err(|e| classify_anyhow_error("postgres", e))?;

        let start = Instant::now();
        match prepared {
            PreparedPgOp::Ping => {
                let one: i32 = sqlx::query_scalar("SELECT 1")
                    .fetch_one(&pool)
                    .await
                    .map_err(classify_sqlx_error)?;
                let latency_ms = start.elapsed().as_millis() as u64;
                let body_json = json!({
                    "ok": one == 1,
                    "row_count": 1,
                    "rows_affected": 0,
                    "rows": [{ "ok": one }],
                });
                Ok(ProtocolResponse {
                    status_code: 200,
                    latency_ms,
                    headers: HashMap::new(),
                    body_json: Some(body_json),
                    body_text: None,
                    meta: Value::Null,
                    body_bytes: None,
                })
            }
            PreparedPgOp::Transaction(stmts) => {
                let (rows, rows_affected) =
                    execute_transaction(&pool, &stmts, max_rows, max_bytes).await?;
                let latency_ms = start.elapsed().as_millis() as u64;
                Ok(build_pg_response(
                    rows,
                    rows_affected,
                    latency_ms,
                    Some(true),
                ))
            }
            PreparedPgOp::Single(query_str, params) => {
                let (rows, rows_affected) =
                    execute_single_query(&pool, &query_str, &params, max_rows, max_bytes).await?;
                let latency_ms = start.elapsed().as_millis() as u64;
                Ok(build_pg_response(rows, rows_affected, latency_ms, None))
            }
        }
    }
}

fn noop_response(operation: &str) -> ProtocolResponse {
    ProtocolResponse {
        status_code: 200,
        latency_ms: 0,
        headers: HashMap::new(),
        body_json: Some(json!({
            "ok": true,
            "noop": true,
            "operation": operation,
            "row_count": 0,
            "rows_affected": 0,
            "rows": [],
        })),
        body_text: None,
        meta: json!({ "noop": true, "operation": operation }),
        body_bytes: None,
    }
}

fn build_pg_response(
    rows: Vec<Value>,
    rows_affected: u64,
    latency_ms: u64,
    committed: Option<bool>,
) -> ProtocolResponse {
    let mut result_obj = Map::new();
    result_obj.insert("row_count".to_string(), Value::Number(rows.len().into()));
    result_obj.insert(
        "rows_affected".to_string(),
        Value::Number(rows_affected.into()),
    );
    if let Some(c) = committed {
        result_obj.insert("committed".to_string(), Value::Bool(c));
    }
    result_obj.insert("rows".to_string(), Value::Array(rows));

    ProtocolResponse {
        status_code: 200,
        latency_ms,
        headers: HashMap::new(),
        body_json: Some(Value::Object(result_obj)),
        body_text: None,
        meta: Value::Null,
        body_bytes: None,
    }
}

fn validate_max_bytes(value: u64) -> ConnectorResult<u64> {
    if value == 0 || value > MAX_ALLOWED_BYTES {
        return Err(ConnectorError::config(format!(
            "Postgres max_bytes must be between 1 and {MAX_ALLOWED_BYTES}, got {value}"
        )));
    }
    Ok(value)
}

fn resolve_guardrails(
    pg_cfg: Option<&PostgresStepConfig>,
    defaults: Option<&PostgresDefaults>,
) -> ConnectorResult<(Option<usize>, u64)> {
    let max_rows = pg_cfg
        .and_then(|p| p.max_rows)
        .or_else(|| defaults.and_then(|d| d.max_rows));
    if max_rows == Some(0) {
        return Err(ConnectorError::config(
            "Postgres max_rows must be at least 1",
        ));
    }
    let max_bytes = validate_max_bytes(
        pg_cfg
            .and_then(|p| p.max_bytes)
            .or_else(|| defaults.and_then(|d| d.max_bytes))
            .unwrap_or(DEFAULT_MAX_BYTES),
    )?;
    Ok((max_rows, max_bytes))
}

fn resolve_query_str(
    step: &Step,
    pg_cfg: Option<&PostgresStepConfig>,
    ctx: &VuContext,
) -> ConnectorResult<String> {
    let raw = pg_cfg
        .and_then(|p| p.query.as_deref())
        .or(step.query.as_deref())
        .or_else(|| step.body.as_ref().and_then(|v| v.as_str()))
        .ok_or_else(|| {
            ConnectorError::config(
                "Postgres protocol requires a SQL query string in the 'query' or 'body' field",
            )
        })?;
    let interp = ctx.interpolate(raw);
    if interp.trim().is_empty() {
        return Err(ConnectorError::config(
            "Postgres SQL query string must not be empty",
        ));
    }
    Ok(interp)
}

fn resolve_transaction_statements(
    step: &Step,
    pg_cfg: Option<&PostgresStepConfig>,
    ctx: &VuContext,
) -> ConnectorResult<Vec<(String, Vec<Value>)>> {
    if let Some(stmts) = pg_cfg.and_then(|p| p.statements.as_ref()) {
        if stmts.is_empty() {
            return Err(ConnectorError::config(
                "Postgres transaction requires non-empty 'postgres.statements'",
            ));
        }
        let mut out = Vec::with_capacity(stmts.len());
        for s in stmts {
            let q = ctx.interpolate(&s.query);
            if q.trim().is_empty() {
                return Err(ConnectorError::config(
                    "Postgres transaction statement 'query' must not be empty",
                ));
            }
            let params = resolve_params(s.params.as_deref(), ctx)?;
            out.push((q, params));
        }
        return Ok(out);
    }

    let query_str = resolve_query_str(step, pg_cfg, ctx)?;
    let params = resolve_params(pg_cfg.and_then(|p| p.params.as_deref()), ctx)?;
    Ok(vec![(query_str, params)])
}

fn resolve_params(
    raw: Option<&[serde_yaml::Value]>,
    ctx: &VuContext,
) -> ConnectorResult<Vec<Value>> {
    let Some(items) = raw else {
        return Ok(Vec::new());
    };
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let json_val = serde_json::to_value(item)
            .map_err(|e| ConnectorError::config(format!("Invalid Postgres parameter: {e}")))?;
        let interpolated = ctx.interpolate_json_value(&json_val, &HashMap::new());
        out.push(interpolated);
    }
    Ok(out)
}

fn bind_json_params<'q>(
    mut q: Query<'q, Postgres, PgArguments>,
    params: &'q [Value],
) -> ConnectorResult<Query<'q, Postgres, PgArguments>> {
    for param in params {
        q = match param {
            Value::Null => q.bind(Option::<String>::None),
            Value::Bool(b) => q.bind(*b),
            Value::Number(n) => {
                if let Some(i) = n.as_i64() {
                    q.bind(i)
                } else if let Some(f) = n.as_f64() {
                    q.bind(f)
                } else {
                    return Err(ConnectorError::config(format!(
                        "Unsupported numeric Postgres parameter: {n}"
                    )));
                }
            }
            Value::String(s) => q.bind(s.as_str()),
            other @ (Value::Array(_) | Value::Object(_)) => q.bind(other.clone()),
        };
    }
    Ok(q)
}

#[hotpath::measure]
async fn execute_single_query(
    pool: &sqlx::PgPool,
    sql: &str,
    params: &[Value],
    max_rows: Option<usize>,
    max_bytes: u64,
) -> ConnectorResult<(Vec<Value>, u64)> {
    let query = bind_json_params(sqlx::query(sql), params)?;
    let mut stream = pool.fetch_many(query);
    let mut rows = Vec::new();
    let mut rows_affected: u64 = 0;
    let mut total_bytes: u64 = 0;

    while let Some(item) = stream.try_next().await.map_err(classify_sqlx_error)? {
        match item {
            Either::Left(res) => {
                rows_affected = rows_affected.saturating_add(res.rows_affected());
            }
            Either::Right(row) => {
                if let Some(cap) = max_rows
                    && rows.len() >= cap
                {
                    return Err(ConnectorError::config(format!(
                        "Postgres query exceeded max_rows ({cap})"
                    )));
                }
                let decoded = decode_pg_row(&row);
                let encoded_len = serde_json::to_vec(&decoded)
                    .map_err(|e| {
                        ConnectorError::config(format!("Failed to measure Postgres row size: {e}"))
                    })?
                    .len() as u64;
                total_bytes = total_bytes.saturating_add(encoded_len);
                if total_bytes > max_bytes {
                    return Err(ConnectorError::config(format!(
                        "Postgres query exceeded max_bytes ({max_bytes})"
                    )));
                }
                rows.push(decoded);
            }
        }
    }

    Ok((rows, rows_affected))
}

#[hotpath::measure]
async fn execute_transaction(
    pool: &sqlx::PgPool,
    stmts: &[(String, Vec<Value>)],
    max_rows: Option<usize>,
    max_bytes: u64,
) -> ConnectorResult<(Vec<Value>, u64)> {
    let mut tx = pool.begin().await.map_err(classify_sqlx_error)?;
    let mut all_rows = Vec::new();
    let mut total_affected: u64 = 0;
    let mut total_bytes: u64 = 0;

    for (sql, params) in stmts {
        let query = bind_json_params(sqlx::query(sql), params)?;
        let mut stmt_rows = Vec::new();
        let mut stream = tx.fetch_many(query);
        while let Some(item) = stream.try_next().await.map_err(classify_sqlx_error)? {
            match item {
                Either::Left(res) => {
                    total_affected = total_affected.saturating_add(res.rows_affected());
                }
                Either::Right(row) => {
                    if let Some(cap) = max_rows
                        && all_rows.len().saturating_add(stmt_rows.len()) >= cap
                    {
                        return Err(ConnectorError::config(format!(
                            "Postgres transaction exceeded max_rows ({cap})"
                        )));
                    }
                    let decoded = decode_pg_row(&row);
                    let encoded_len = serde_json::to_vec(&decoded)
                        .map_err(|e| {
                            ConnectorError::config(format!(
                                "Failed to measure Postgres row size: {e}"
                            ))
                        })?
                        .len() as u64;
                    total_bytes = total_bytes.saturating_add(encoded_len);
                    if total_bytes > max_bytes {
                        return Err(ConnectorError::config(format!(
                            "Postgres transaction exceeded max_bytes ({max_bytes})"
                        )));
                    }
                    stmt_rows.push(decoded);
                }
            }
        }
        drop(stream);
        all_rows.extend(stmt_rows);
    }

    tx.commit().await.map_err(classify_sqlx_error)?;
    Ok((all_rows, total_affected))
}

#[hotpath::measure]
fn decode_pg_row(row: &PgRow) -> Value {
    let mut row_map = Map::new();
    for col in row.columns() {
        let name = col.name();
        let type_name = col.type_info().name();
        let val = decode_pg_column(row, name, type_name);
        row_map.insert(name.to_string(), val);
    }
    Value::Object(row_map)
}

fn decode_pg_column(row: &PgRow, name: &str, type_name: &str) -> Value {
    match type_name {
        "BOOL" => row
            .try_get::<Option<bool>, _>(name)
            .ok()
            .flatten()
            .map(Value::Bool)
            .unwrap_or(Value::Null),
        "INT2" => row
            .try_get::<Option<i16>, _>(name)
            .ok()
            .flatten()
            .map(|v| Value::Number(v.into()))
            .unwrap_or(Value::Null),
        "INT4" => row
            .try_get::<Option<i32>, _>(name)
            .ok()
            .flatten()
            .map(|v| Value::Number(v.into()))
            .unwrap_or(Value::Null),
        "INT8" => row
            .try_get::<Option<i64>, _>(name)
            .ok()
            .flatten()
            .map(|v| Value::Number(v.into()))
            .unwrap_or(Value::Null),
        "FLOAT4" => row
            .try_get::<Option<f32>, _>(name)
            .ok()
            .flatten()
            .and_then(|v| serde_json::Number::from_f64(f64::from(v)))
            .map(Value::Number)
            .unwrap_or(Value::Null),
        "FLOAT8" => row
            .try_get::<Option<f64>, _>(name)
            .ok()
            .flatten()
            .and_then(serde_json::Number::from_f64)
            .map(Value::Number)
            .unwrap_or(Value::Null),
        "JSON" | "JSONB" => row
            .try_get::<Option<Value>, _>(name)
            .ok()
            .flatten()
            .unwrap_or(Value::Null),
        "UUID" => row
            .try_get::<Option<uuid::Uuid>, _>(name)
            .ok()
            .flatten()
            .map(|u| Value::String(u.to_string()))
            .unwrap_or(Value::Null),
        "TIMESTAMPTZ" => row
            .try_get::<Option<chrono::DateTime<chrono::Utc>>, _>(name)
            .ok()
            .flatten()
            .map(|ts| Value::String(ts.to_rfc3339()))
            .unwrap_or(Value::Null),
        "TIMESTAMP" => row
            .try_get::<Option<chrono::NaiveDateTime>, _>(name)
            .ok()
            .flatten()
            .map(|ts| Value::String(ts.to_string()))
            .unwrap_or(Value::Null),
        "DATE" => row
            .try_get::<Option<chrono::NaiveDate>, _>(name)
            .ok()
            .flatten()
            .map(|d| Value::String(d.to_string()))
            .unwrap_or(Value::Null),
        "TEXT[]" | "VARCHAR[]" | "BPCHAR[]" => row
            .try_get::<Option<Vec<String>>, _>(name)
            .ok()
            .flatten()
            .map(|arr| Value::Array(arr.into_iter().map(Value::String).collect()))
            .unwrap_or(Value::Null),
        "INT4[]" => row
            .try_get::<Option<Vec<i32>>, _>(name)
            .ok()
            .flatten()
            .map(|arr| Value::Array(arr.into_iter().map(|n| Value::Number(n.into())).collect()))
            .unwrap_or(Value::Null),
        "INT8[]" => row
            .try_get::<Option<Vec<i64>>, _>(name)
            .ok()
            .flatten()
            .map(|arr| Value::Array(arr.into_iter().map(|n| Value::Number(n.into())).collect()))
            .unwrap_or(Value::Null),
        _ => {
            if let Ok(opt) = row.try_get::<Option<String>, _>(name) {
                opt.map(Value::String).unwrap_or(Value::Null)
            } else if let Ok(opt) = row.try_get::<Option<i64>, _>(name) {
                opt.map(|v| Value::Number(v.into())).unwrap_or(Value::Null)
            } else if let Ok(opt) = row.try_get::<Option<f64>, _>(name) {
                opt.and_then(serde_json::Number::from_f64)
                    .map(Value::Number)
                    .unwrap_or(Value::Null)
            } else if let Ok(opt) = row.try_get::<Option<bool>, _>(name) {
                opt.map(Value::Bool).unwrap_or(Value::Null)
            } else {
                Value::Null
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_postgres_noop_and_guardrail_validation() {
        assert!(is_noop_endpoint("noop"));
        assert!(is_noop_endpoint("postgres://noop"));
        assert!(is_noop_endpoint("postgresql://noop/"));
        assert!(!is_noop_endpoint("postgres://127.0.0.1:5432/app"));

        assert!(validate_max_bytes(0).is_err());
        assert!(validate_max_bytes(MAX_ALLOWED_BYTES + 1).is_err());
        assert_eq!(validate_max_bytes(1024).unwrap(), 1024);
    }

    #[tokio::test]
    async fn test_postgres_noop_and_invalid_inputs_fail_loudly() {
        let mut ctx = VuContext::new("run-pg".to_string(), 0);
        let noop_step: Step = serde_yaml::from_str(
            r#"
name: pg_noop
protocol: postgres
endpoint: postgres://noop
postgres:
  operation: execute
  query: "INSERT INTO users (id) VALUES ($1)"
  params: ["00123"]
"#,
        )
        .unwrap();

        let resp = PostgresExecutor
            .execute(&noop_step, &mut ctx)
            .await
            .unwrap();
        assert_eq!(resp.status_code, 200);
        assert_eq!(resp.extract("json.rows_affected").as_deref(), Some("0"));
        assert_eq!(resp.extract("json.noop").as_deref(), Some("true"));

        let bad_op_step: Step = serde_yaml::from_str(
            r#"
name: pg_bad_op
protocol: postgres
endpoint: postgres://127.0.0.1:5432/app
postgres:
  operation: drop_all
"#,
        )
        .unwrap();
        let err = PostgresExecutor
            .execute(&bad_op_step, &mut ctx)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("Unsupported PostgreSQL operation"),
            "{err}"
        );
    }
}
