//! Cassandra / CQL protocol executor (`scylla`) supporting pooled sessions, typed CQL row serialization,
//! prepared statements with parameter binding, `INSERT`/`UPDATE`/`DELETE`/`BATCH`, lightweight transactions
//! (`IF NOT EXISTS`/`IF` exposing `applied`), configurable consistency levels, guardrails, and `hotpath-rs` instrumentation.

use crate::dsl::dsl_parser::{CassandraDefaults, CassandraStepConfig, Step};
use crate::engine::context::VuContext;
use crate::engine::error::{
    ConnectorError, ConnectorResult, classify_anyhow_error, classify_scylla_error,
};
use crate::engine::protocol::{ProtocolExecutor, ProtocolResponse};
use crate::profiles::AuthProfile;
use async_trait::async_trait;
use base64::Engine as _;
use scylla::frame::response::result::{ColumnSpec, ColumnType, CqlValue};
use scylla::query::Query;
use scylla::statement::batch::{Batch, BatchType};
use scylla::statement::{Consistency, SerialConsistency};
use serde_json::{Map, Value, json};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

pub const DEFAULT_MAX_BYTES: u64 = 10 * 1024 * 1024; // 10 MiB
pub const MAX_ALLOWED_BYTES: u64 = 1024 * 1024 * 1024; // 1 GiB

/// Returns true when the configured endpoint selects local non-failing no-op mode.
#[must_use]
pub fn is_noop_endpoint(endpoint: &str) -> bool {
    let trimmed = endpoint.trim().trim_end_matches('/').to_ascii_lowercase();
    matches!(
        trimmed.as_str(),
        "noop" | "cassandra://noop" | "cql://noop" | "noop://cassandra"
    )
}

/// Acquires a worker-shared `scylla::Session` for a Cassandra step.
#[hotpath::measure]
pub(crate) async fn cassandra_session(
    step: &Step,
    ctx: &VuContext,
) -> anyhow::Result<Arc<scylla::Session>> {
    let pm = ctx.pools();
    let eff = pm.resolve_step_profiles(step, &ctx.profile_defaults)?;
    let conn = eff.connection.as_ref().map(|c| &c.spec);
    let nodes = match conn.and_then(|c| c.nodes.as_ref()) {
        Some(nodes) => nodes.clone(),
        None => vec![
            ctx.try_interpolate(
                step.connection
                    .as_deref()
                    .or(step.endpoint.as_deref())
                    .or_else(|| {
                        ctx.cassandra_defaults
                            .as_ref()
                            .and_then(|d| d.endpoint.as_deref())
                    })
                    .ok_or_else(|| {
                        anyhow::anyhow!("Cassandra protocol requires an endpoint or connection")
                    })?,
            )?,
        ],
    };
    let credentials = if let Some(auth) = &eff.auth {
        match pm.resolver.resolve_auth(auth.spec()).await? {
            AuthProfile::Credentials { username, password }
            | AuthProfile::Basic { username, password } => Some((username, password)),
            _ => anyhow::bail!("Cassandra requires credentials or basic auth"),
        }
    } else {
        None
    };
    let keyspace = conn.and_then(|c| c.keyspace.as_deref()).or_else(|| {
        ctx.cassandra_defaults
            .as_ref()
            .and_then(|d| d.keyspace.as_deref())
    });
    pm.get_cassandra_session(
        &nodes,
        keyspace,
        credentials,
        eff.tls.as_ref().map(|t| &t.spec),
    )
    .await
}

pub struct CassandraExecutor;

#[async_trait]
impl ProtocolExecutor for CassandraExecutor {
    #[tracing::instrument(level = "debug", name = "atlasuri.protocol.cassandra", skip_all, fields(step_name = %step.name))]
    async fn execute(&self, step: &Step, ctx: &mut VuContext) -> ConnectorResult<ProtocolResponse> {
        let cql_cfg = step.cassandra.as_ref();
        let defaults = ctx.cassandra_defaults.as_ref();

        let raw_endpoint = step
            .connection
            .as_deref()
            .or(step.endpoint.as_deref())
            .or_else(|| defaults.and_then(|d| d.endpoint.as_deref()))
            .map(|s| ctx.interpolate(s))
            .unwrap_or_default();

        let operation = cql_cfg
            .and_then(|c| c.operation.as_deref())
            .or(step.method.as_deref())
            .map(|s| ctx.interpolate(s).trim().to_ascii_lowercase())
            .unwrap_or_else(|| {
                if cql_cfg.is_some_and(|c| c.statements.is_some()) {
                    "batch".to_string()
                } else {
                    "query".to_string()
                }
            });

        if is_noop_endpoint(&raw_endpoint) || operation == "noop" {
            return Ok(noop_response(&operation));
        }

        let (max_rows, max_bytes) = resolve_guardrails(cql_cfg, defaults)?;
        let consistency = parse_consistency(
            cql_cfg
                .and_then(|c| c.consistency.as_deref())
                .or_else(|| defaults.and_then(|d| d.consistency.as_deref())),
            ctx,
        )?;
        let serial_consistency = parse_serial_consistency(
            cql_cfg
                .and_then(|c| c.serial_consistency.as_deref())
                .or_else(|| defaults.and_then(|d| d.serial_consistency.as_deref())),
            ctx,
        )?;
        let use_prepared = cql_cfg
            .and_then(|c| c.prepared)
            .or_else(|| defaults.and_then(|d| d.prepared));

        enum PreparedCqlOp {
            Ping,
            Batch(BatchType, Vec<(String, Vec<Value>)>),
            Single(String, Vec<Value>),
        }

        let prepared_op = match operation.as_str() {
            "ping" => PreparedCqlOp::Ping,
            "batch" => {
                let btype = parse_batch_type(cql_cfg.and_then(|c| c.batch_type.as_deref()), ctx)?;
                let stmts = resolve_batch_statements(cql_cfg, ctx)?;
                PreparedCqlOp::Batch(btype, stmts)
            }
            "query" | "execute" | "exec" | "select" | "insert" | "update" | "delete" => {
                let q = resolve_query_str(step, cql_cfg, ctx)?;
                let params = resolve_params(cql_cfg.and_then(|c| c.params.as_deref()), ctx)?;
                PreparedCqlOp::Single(q, params)
            }
            other => {
                return Err(ConnectorError::config(format!(
                    "Unsupported Cassandra operation '{other}': expected query, execute, batch, ping, or noop"
                )));
            }
        };

        let session = cassandra_session(step, ctx)
            .await
            .map_err(|e| classify_anyhow_error("cassandra", e))?;

        let start = Instant::now();
        match prepared_op {
            PreparedCqlOp::Ping => {
                let mut q = Query::new("SELECT release_version FROM system.local");
                if let Some(c) = consistency {
                    q.set_consistency(c);
                }
                let result = session
                    .query_unpaged(q, &[])
                    .await
                    .map_err(classify_scylla_error)?;
                let latency_ms = start.elapsed().as_millis() as u64;
                let (rows, _) = decode_cql_rows(&result, max_rows, max_bytes)?;
                Ok(build_cql_response(rows, 0, None, latency_ms))
            }
            PreparedCqlOp::Batch(btype, stmts) => {
                let (rows, rows_affected, applied) = execute_cql_batch(
                    &session,
                    btype,
                    &stmts,
                    consistency,
                    serial_consistency,
                    use_prepared,
                    max_rows,
                    max_bytes,
                )
                .await?;
                let latency_ms = start.elapsed().as_millis() as u64;
                Ok(build_cql_response(rows, rows_affected, applied, latency_ms))
            }
            PreparedCqlOp::Single(query_str, params) => {
                let (rows, rows_affected, applied) = execute_single_cql(
                    &session,
                    &query_str,
                    &params,
                    consistency,
                    serial_consistency,
                    use_prepared,
                    max_rows,
                    max_bytes,
                )
                .await?;
                let latency_ms = start.elapsed().as_millis() as u64;
                Ok(build_cql_response(rows, rows_affected, applied, latency_ms))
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

fn build_cql_response(
    rows: Vec<Value>,
    rows_affected: u64,
    applied: Option<bool>,
    latency_ms: u64,
) -> ProtocolResponse {
    let mut result_obj = Map::new();
    result_obj.insert("row_count".to_string(), Value::Number(rows.len().into()));
    result_obj.insert(
        "rows_affected".to_string(),
        Value::Number(rows_affected.into()),
    );
    if let Some(app) = applied {
        result_obj.insert("applied".to_string(), Value::Bool(app));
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
            "Cassandra max_bytes must be between 1 and {MAX_ALLOWED_BYTES}, got {value}"
        )));
    }
    Ok(value)
}

fn resolve_guardrails(
    cfg: Option<&CassandraStepConfig>,
    defaults: Option<&CassandraDefaults>,
) -> ConnectorResult<(Option<usize>, u64)> {
    let max_rows = cfg
        .and_then(|c| c.max_rows)
        .or_else(|| defaults.and_then(|d| d.max_rows));
    if max_rows == Some(0) {
        return Err(ConnectorError::config(
            "Cassandra max_rows must be at least 1",
        ));
    }
    let max_bytes = validate_max_bytes(
        cfg.and_then(|c| c.max_bytes)
            .or_else(|| defaults.and_then(|d| d.max_bytes))
            .unwrap_or(DEFAULT_MAX_BYTES),
    )?;
    Ok((max_rows, max_bytes))
}

fn parse_consistency(raw: Option<&str>, ctx: &VuContext) -> ConnectorResult<Option<Consistency>> {
    let Some(s) = raw.map(|v| ctx.interpolate(v)) else {
        return Ok(None);
    };
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let c = match trimmed.to_ascii_uppercase().as_str() {
        "ANY" => Consistency::Any,
        "ONE" => Consistency::One,
        "TWO" => Consistency::Two,
        "THREE" => Consistency::Three,
        "QUORUM" => Consistency::Quorum,
        "ALL" => Consistency::All,
        "LOCAL_QUORUM" => Consistency::LocalQuorum,
        "EACH_QUORUM" => Consistency::EachQuorum,
        "LOCAL_ONE" => Consistency::LocalOne,
        other => {
            return Err(ConnectorError::config(format!(
                "Invalid Cassandra consistency '{other}': expected ANY, ONE, TWO, THREE, QUORUM, ALL, LOCAL_QUORUM, EACH_QUORUM, or LOCAL_ONE"
            )));
        }
    };
    Ok(Some(c))
}

fn parse_serial_consistency(
    raw: Option<&str>,
    ctx: &VuContext,
) -> ConnectorResult<Option<SerialConsistency>> {
    let Some(s) = raw.map(|v| ctx.interpolate(v)) else {
        return Ok(None);
    };
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let sc = match trimmed.to_ascii_uppercase().as_str() {
        "SERIAL" => SerialConsistency::Serial,
        "LOCAL_SERIAL" => SerialConsistency::LocalSerial,
        other => {
            return Err(ConnectorError::config(format!(
                "Invalid Cassandra serial_consistency '{other}': expected SERIAL or LOCAL_SERIAL"
            )));
        }
    };
    Ok(Some(sc))
}

fn parse_batch_type(raw: Option<&str>, ctx: &VuContext) -> ConnectorResult<BatchType> {
    match raw.map(|v| ctx.interpolate(v)) {
        None => Ok(BatchType::Logged),
        Some(s) => match s.trim().to_ascii_lowercase().as_str() {
            "" | "logged" => Ok(BatchType::Logged),
            "unlogged" => Ok(BatchType::Unlogged),
            "counter" => Ok(BatchType::Counter),
            other => Err(ConnectorError::config(format!(
                "Invalid Cassandra batch_type '{other}': expected logged, unlogged, or counter"
            ))),
        },
    }
}

fn resolve_query_str(
    step: &Step,
    cfg: Option<&CassandraStepConfig>,
    ctx: &VuContext,
) -> ConnectorResult<String> {
    let raw = cfg
        .and_then(|c| c.query.as_deref())
        .or(step.query.as_deref())
        .or_else(|| step.body.as_ref().and_then(|v| v.as_str()))
        .ok_or_else(|| {
            ConnectorError::config(
                "Cassandra protocol requires a CQL query string in the 'query' or 'body' field",
            )
        })?;
    let interp = ctx.interpolate(raw);
    if interp.trim().is_empty() {
        return Err(ConnectorError::config(
            "Cassandra CQL query string must not be empty",
        ));
    }
    Ok(interp)
}

fn resolve_batch_statements(
    cfg: Option<&CassandraStepConfig>,
    ctx: &VuContext,
) -> ConnectorResult<Vec<(String, Vec<Value>)>> {
    let stmts = cfg.and_then(|c| c.statements.as_ref()).ok_or_else(|| {
        ConnectorError::config("Cassandra 'batch' operation requires 'cassandra.statements'")
    })?;
    if stmts.is_empty() {
        return Err(ConnectorError::config(
            "Cassandra 'batch' requires non-empty 'cassandra.statements'",
        ));
    }
    let mut out = Vec::with_capacity(stmts.len());
    for s in stmts {
        let q = ctx.interpolate(&s.query);
        if q.trim().is_empty() {
            return Err(ConnectorError::config(
                "Cassandra batch statement 'query' must not be empty",
            ));
        }
        let params = resolve_params(s.params.as_deref(), ctx)?;
        out.push((q, params));
    }
    Ok(out)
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
            .map_err(|e| ConnectorError::config(format!("Invalid Cassandra parameter: {e}")))?;
        let interpolated = ctx.interpolate_json_value(&json_val, &HashMap::new());
        out.push(interpolated);
    }
    Ok(out)
}

fn bind_cql_params(
    specs: &[ColumnSpec],
    params: &[Value],
) -> ConnectorResult<Vec<Option<CqlValue>>> {
    if specs.len() != params.len() {
        return Err(ConnectorError::config(format!(
            "Cassandra parameter count mismatch: query expects {} parameter(s), got {}",
            specs.len(),
            params.len()
        )));
    }
    let mut out = Vec::with_capacity(params.len());
    for (spec, val) in specs.iter().zip(params.iter()) {
        out.push(json_to_cql_value(&spec.typ, val)?);
    }
    Ok(out)
}

fn json_to_cql_value(typ: &ColumnType, val: &Value) -> ConnectorResult<Option<CqlValue>> {
    if val.is_null() {
        return Ok(None);
    }
    let cql = match typ {
        ColumnType::Boolean => {
            let b = val.as_bool().ok_or_else(|| {
                ConnectorError::config(format!("Expected boolean CQL parameter, got {val}"))
            })?;
            CqlValue::Boolean(b)
        }
        ColumnType::TinyInt => {
            let n = val.as_i64().ok_or_else(|| {
                ConnectorError::config(format!("Expected tinyint CQL parameter, got {val}"))
            })?;
            let i = i8::try_from(n).map_err(|_| {
                ConnectorError::config(format!("tinyint CQL parameter out of range: {n}"))
            })?;
            CqlValue::TinyInt(i)
        }
        ColumnType::SmallInt => {
            let n = val.as_i64().ok_or_else(|| {
                ConnectorError::config(format!("Expected smallint CQL parameter, got {val}"))
            })?;
            let i = i16::try_from(n).map_err(|_| {
                ConnectorError::config(format!("smallint CQL parameter out of range: {n}"))
            })?;
            CqlValue::SmallInt(i)
        }
        ColumnType::Int => {
            let n = val.as_i64().ok_or_else(|| {
                ConnectorError::config(format!("Expected int CQL parameter, got {val}"))
            })?;
            let i = i32::try_from(n).map_err(|_| {
                ConnectorError::config(format!("int CQL parameter out of range: {n}"))
            })?;
            CqlValue::Int(i)
        }
        ColumnType::BigInt => {
            let n = val.as_i64().ok_or_else(|| {
                ConnectorError::config(format!("Expected bigint CQL parameter, got {val}"))
            })?;
            CqlValue::BigInt(n)
        }
        ColumnType::Float => {
            let f = val.as_f64().ok_or_else(|| {
                ConnectorError::config(format!("Expected float CQL parameter, got {val}"))
            })?;
            CqlValue::Float(f as f32)
        }
        ColumnType::Double => {
            let f = val.as_f64().ok_or_else(|| {
                ConnectorError::config(format!("Expected double CQL parameter, got {val}"))
            })?;
            CqlValue::Double(f)
        }
        ColumnType::Ascii => CqlValue::Ascii(json_as_cql_string(val)),
        ColumnType::Text | ColumnType::Varint => CqlValue::Text(json_as_cql_string(val)),
        ColumnType::Blob => CqlValue::Blob(json_as_cql_string(val).into_bytes()),
        ColumnType::Uuid => {
            let s = val.as_str().ok_or_else(|| {
                ConnectorError::config(format!("Expected UUID string CQL parameter, got {val}"))
            })?;
            let u = uuid::Uuid::parse_str(s.trim()).map_err(|e| {
                ConnectorError::config(format!("Invalid UUID CQL parameter '{s}': {e}"))
            })?;
            CqlValue::Uuid(u)
        }
        ColumnType::Inet => {
            let s = val.as_str().ok_or_else(|| {
                ConnectorError::config(format!("Expected Inet string CQL parameter, got {val}"))
            })?;
            let ip = s.trim().parse().map_err(|e| {
                ConnectorError::config(format!("Invalid Inet CQL parameter '{s}': {e}"))
            })?;
            CqlValue::Inet(ip)
        }
        ColumnType::List(inner) => {
            let arr = val.as_array().ok_or_else(|| {
                ConnectorError::config(format!("Expected array for CQL list parameter, got {val}"))
            })?;
            let mut items = Vec::with_capacity(arr.len());
            for item in arr {
                if let Some(cv) = json_to_cql_value(inner, item)? {
                    items.push(cv);
                }
            }
            CqlValue::List(items)
        }
        ColumnType::Set(inner) => {
            let arr = val.as_array().ok_or_else(|| {
                ConnectorError::config(format!("Expected array for CQL set parameter, got {val}"))
            })?;
            let mut items = Vec::with_capacity(arr.len());
            for item in arr {
                if let Some(cv) = json_to_cql_value(inner, item)? {
                    items.push(cv);
                }
            }
            CqlValue::Set(items)
        }
        ColumnType::Map(k_type, v_type) => {
            let obj = val.as_object().ok_or_else(|| {
                ConnectorError::config(format!("Expected object for CQL map parameter, got {val}"))
            })?;
            let mut pairs = Vec::with_capacity(obj.len());
            for (k, v) in obj {
                let ck = json_to_cql_value(k_type, &Value::String(k.clone()))?
                    .ok_or_else(|| ConnectorError::config("CQL map key cannot be null"))?;
                let cv = json_to_cql_value(v_type, v)?
                    .ok_or_else(|| ConnectorError::config("CQL map value cannot be null"))?;
                pairs.push((ck, cv));
            }
            CqlValue::Map(pairs)
        }
        _ => match val {
            Value::Bool(b) => CqlValue::Boolean(*b),
            Value::Number(n) => {
                if let Some(i) = n.as_i64() {
                    CqlValue::BigInt(i)
                } else {
                    CqlValue::Double(n.as_f64().unwrap_or(0.0))
                }
            }
            Value::String(s) => CqlValue::Text(s.clone()),
            other => CqlValue::Text(other.to_string()),
        },
    };
    Ok(Some(cql))
}

fn json_as_cql_string(val: &Value) -> String {
    match val {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

#[allow(clippy::too_many_arguments)]
#[hotpath::measure]
async fn execute_single_cql(
    session: &scylla::Session,
    sql: &str,
    params: &[Value],
    consistency: Option<Consistency>,
    serial_consistency: Option<SerialConsistency>,
    use_prepared: Option<bool>,
    max_rows: Option<usize>,
    max_bytes: u64,
) -> ConnectorResult<(Vec<Value>, u64, Option<bool>)> {
    let should_prepare = use_prepared.unwrap_or(!params.is_empty());
    let result = if should_prepare {
        let mut q = Query::new(sql);
        if let Some(c) = consistency {
            q.set_consistency(c);
        }
        if let Some(sc) = serial_consistency {
            q.set_serial_consistency(Some(sc));
        }
        let prepared = session.prepare(q).await.map_err(classify_scylla_error)?;
        let bound = bind_cql_params(prepared.get_variable_col_specs(), params)?;
        session
            .execute_unpaged(&prepared, bound)
            .await
            .map_err(classify_scylla_error)?
    } else {
        let mut q = Query::new(sql);
        if let Some(c) = consistency {
            q.set_consistency(c);
        }
        if let Some(sc) = serial_consistency {
            q.set_serial_consistency(Some(sc));
        }
        session
            .query_unpaged(q, &[])
            .await
            .map_err(classify_scylla_error)?
    };

    let (rows, applied) = decode_cql_rows(&result, max_rows, max_bytes)?;
    let rows_affected = if let Some(app) = applied {
        u64::from(app)
    } else if result.rows.is_none() {
        // Non-row-returning write (`INSERT` / `UPDATE` / `DELETE` / DDL without `IF`)
        1
    } else {
        0
    };
    Ok((rows, rows_affected, applied))
}

#[allow(clippy::too_many_arguments)]
#[hotpath::measure]
async fn execute_cql_batch(
    session: &scylla::Session,
    batch_type: BatchType,
    stmts: &[(String, Vec<Value>)],
    consistency: Option<Consistency>,
    serial_consistency: Option<SerialConsistency>,
    use_prepared: Option<bool>,
    max_rows: Option<usize>,
    max_bytes: u64,
) -> ConnectorResult<(Vec<Value>, u64, Option<bool>)> {
    let mut batch = Batch::new(batch_type);
    if let Some(c) = consistency {
        batch.set_consistency(c);
    }
    if let Some(sc) = serial_consistency {
        batch.set_serial_consistency(Some(sc));
    }

    let mut bound_values: Vec<Vec<Option<CqlValue>>> = Vec::with_capacity(stmts.len());
    for (sql, params) in stmts {
        let should_prepare = use_prepared.unwrap_or(!params.is_empty());
        if should_prepare {
            let prepared = session
                .prepare(sql.as_str())
                .await
                .map_err(classify_scylla_error)?;
            let bound = bind_cql_params(prepared.get_variable_col_specs(), params)?;
            batch.append_statement(prepared);
            bound_values.push(bound);
        } else {
            batch.append_statement(sql.as_str());
            bound_values.push(Vec::new());
        }
    }

    let result = session
        .batch(&batch, bound_values)
        .await
        .map_err(classify_scylla_error)?;

    let (rows, applied) = decode_cql_rows(&result, max_rows, max_bytes)?;
    let rows_affected = match applied {
        Some(false) => 0,
        _ => stmts.len() as u64,
    };
    Ok((rows, rows_affected, applied))
}

#[hotpath::measure]
fn decode_cql_rows(
    result: &scylla::QueryResult,
    max_rows: Option<usize>,
    max_bytes: u64,
) -> ConnectorResult<(Vec<Value>, Option<bool>)> {
    let Some(raw_rows) = &result.rows else {
        return Ok((Vec::new(), None));
    };
    let specs = result.col_specs();
    let mut out = Vec::with_capacity(raw_rows.len());
    let mut total_bytes: u64 = 0;

    for row in raw_rows {
        if let Some(cap) = max_rows
            && out.len() >= cap
        {
            return Err(ConnectorError::config(format!(
                "Cassandra query exceeded max_rows ({cap})"
            )));
        }
        let mut map = Map::with_capacity(row.columns.len());
        for (idx, col_opt) in row.columns.iter().enumerate() {
            let col_name = specs.get(idx).map(|s| s.name.as_str()).unwrap_or("col");
            let val = match col_opt {
                Some(cv) => cql_value_to_json(cv),
                None => Value::Null,
            };
            map.insert(col_name.to_string(), val);
        }
        let row_val = Value::Object(map);
        let encoded_len = serde_json::to_vec(&row_val)
            .map_err(|e| {
                ConnectorError::config(format!("Failed to measure Cassandra row size: {e}"))
            })?
            .len() as u64;
        total_bytes = total_bytes.saturating_add(encoded_len);
        if total_bytes > max_bytes {
            return Err(ConnectorError::config(format!(
                "Cassandra query exceeded max_bytes ({max_bytes})"
            )));
        }
        out.push(row_val);
    }

    let applied = out
        .first()
        .and_then(|r| r.get("[applied]"))
        .and_then(Value::as_bool);

    Ok((out, applied))
}

fn cql_value_to_json(val: &CqlValue) -> Value {
    match val {
        CqlValue::Ascii(s) | CqlValue::Text(s) => Value::String(s.clone()),
        CqlValue::Boolean(b) => Value::Bool(*b),
        CqlValue::TinyInt(i) => Value::Number((*i).into()),
        CqlValue::SmallInt(i) => Value::Number((*i).into()),
        CqlValue::Int(i) => Value::Number((*i).into()),
        CqlValue::BigInt(i) => Value::Number((*i).into()),
        CqlValue::Counter(c) => Value::Number(c.0.into()),
        CqlValue::Float(f) => serde_json::Number::from_f64(f64::from(*f))
            .map(Value::Number)
            .unwrap_or_else(|| Value::String(f.to_string())),
        CqlValue::Double(d) => serde_json::Number::from_f64(*d)
            .map(Value::Number)
            .unwrap_or_else(|| Value::String(d.to_string())),
        CqlValue::Uuid(u) => Value::String(u.to_string()),
        CqlValue::Timeuuid(u) => Value::String(u.to_string()),
        CqlValue::Inet(ip) => Value::String(ip.to_string()),
        CqlValue::Blob(bytes) => {
            Value::String(base64::engine::general_purpose::STANDARD.encode(bytes))
        }
        CqlValue::Date(d) => chrono::NaiveDate::from_ymd_opt(1970, 1, 1)
            .and_then(|epoch| {
                epoch.checked_add_signed(chrono::Duration::days(i64::from(d.0) - (1i64 << 31)))
            })
            .map(|nd| Value::String(nd.to_string()))
            .unwrap_or_else(|| Value::String(format!("{d:?}"))),
        CqlValue::Timestamp(ts) => chrono::DateTime::from_timestamp_millis(ts.0)
            .map(|dt| Value::String(dt.to_rfc3339()))
            .unwrap_or_else(|| Value::Number(ts.0.into())),
        CqlValue::Time(t) => Value::Number(t.0.into()),
        CqlValue::Duration(d) => json!({
            "months": d.months,
            "days": d.days,
            "nanoseconds": d.nanoseconds,
        }),
        CqlValue::Decimal(d) => Value::String(format!("{d:?}")),
        CqlValue::Varint(v) => Value::String(format!("{v:?}")),
        CqlValue::List(items) | CqlValue::Set(items) => {
            Value::Array(items.iter().map(cql_value_to_json).collect())
        }
        CqlValue::Map(pairs) => {
            let mut obj = Map::with_capacity(pairs.len());
            for (k, v) in pairs {
                let key_str = match cql_value_to_json(k) {
                    Value::String(s) => s,
                    other => other.to_string(),
                };
                obj.insert(key_str, cql_value_to_json(v));
            }
            Value::Object(obj)
        }
        CqlValue::Tuple(items) => Value::Array(
            items
                .iter()
                .map(|opt| opt.as_ref().map(cql_value_to_json).unwrap_or(Value::Null))
                .collect(),
        ),
        CqlValue::UserDefinedType { fields, .. } => {
            let mut obj = Map::with_capacity(fields.len());
            for (k, v_opt) in fields {
                obj.insert(
                    k.clone(),
                    v_opt.as_ref().map(cql_value_to_json).unwrap_or(Value::Null),
                );
            }
            Value::Object(obj)
        }
        CqlValue::Empty => Value::Null,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_cassandra_noop_and_consistency_parsing() {
        assert!(is_noop_endpoint("noop"));
        assert!(is_noop_endpoint("cassandra://noop"));
        assert!(is_noop_endpoint("cql://noop/"));
        assert!(!is_noop_endpoint("127.0.0.1:9042"));

        let ctx = VuContext::new("run-cql".to_string(), 0);
        assert_eq!(
            parse_consistency(Some("local_quorum"), &ctx).unwrap(),
            Some(Consistency::LocalQuorum)
        );
        assert!(parse_consistency(Some("bogus_cl"), &ctx).is_err());
        assert_eq!(
            parse_serial_consistency(Some("local_serial"), &ctx).unwrap(),
            Some(SerialConsistency::LocalSerial)
        );
        assert!(parse_serial_consistency(Some("bad_serial"), &ctx).is_err());
    }

    #[tokio::test]
    async fn test_cassandra_noop_and_invalid_inputs_fail_loudly() {
        let mut ctx = VuContext::new("run-cql".to_string(), 0);
        let noop_step: Step = serde_yaml::from_str(
            r#"
name: cql_noop
protocol: cassandra
endpoint: cassandra://noop
cassandra:
  operation: execute
  query: "INSERT INTO users (id) VALUES (?)"
  params: ["00123"]
"#,
        )
        .unwrap();
        let resp = CassandraExecutor
            .execute(&noop_step, &mut ctx)
            .await
            .unwrap();
        assert_eq!(resp.status_code, 200);
        assert_eq!(resp.extract("json.noop").as_deref(), Some("true"));

        let bad_op_step: Step = serde_yaml::from_str(
            r#"
name: cql_bad_op
protocol: cassandra
endpoint: 127.0.0.1:9042
cassandra:
  operation: truncate_all
"#,
        )
        .unwrap();
        let err = CassandraExecutor
            .execute(&bad_op_step, &mut ctx)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("Unsupported Cassandra operation"),
            "{err}"
        );
    }
}
