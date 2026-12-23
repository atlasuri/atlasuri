//! Pure-Rust Apache Arrow Flight & FlightSQL connector (`tonic` + `rustls`).
//!
//! Supports pooled HTTP/2 gRPC channels with TLS/mTLS, Basic `Handshake` Bearer tokens
//! (single-flight cached and refreshed once on `UNAUTHENTICATED`), `Bearer`/`ApiKey`/OAuth2
//! profiles, lossless Arrow-to-JSON conversion, JSON-to-Arrow `RecordBatch` chunking,
//! FlightSQL (`query`, `update`, `ingest`, `sql_info`), raw Flight (`do_get`, `do_put`),
//! `noop` mode, and bounded streaming into `MappedDataSource` temp files.

use crate::dsl::dsl_parser::{FlightStepConfig, GrpcTlsConfig, Step};
use crate::engine::config::{current_flight_limits, parse_duration, validate_flight_limits};
use crate::engine::connector_common::{Fingerprint, fingerprint};
use crate::engine::context::VuContext;
use crate::engine::error::{ConnectorError, ConnectorResult, classify_anyhow_error};
use crate::engine::pool::{
    PlanProfileDefaults, PoolManager, ResolvedEffectiveProfiles, ResolvedHttpAuth,
};
use crate::engine::protocol::{ProtocolExecutor, ProtocolResponse};
use crate::profiles::{AuthProfile, SecretString};
use anyhow::{Result, anyhow, bail};
use arrow_array::array::*;
use arrow_array::builder::*;
use arrow_array::cast::AsArray;
use arrow_array::types::*;
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::flight_service_client::FlightServiceClient;
use arrow_flight::sql::client::FlightSqlServiceClient;
use arrow_flight::sql::{
    CommandStatementIngest, TableDefinitionOptions, TableExistsOption, TableNotExistOption,
};
use arrow_flight::{FlightDescriptor, FlightInfo, Ticket};
use arrow_schema::{ArrowError, DataType, Field, Schema, TimeUnit};
use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use chrono::{DateTime, NaiveDate, NaiveTime, TimeZone, Utc};
use futures_util::{StreamExt, TryStreamExt, stream};
use serde_json::{Map, Number, Value, json};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tonic::metadata::{AsciiMetadataKey, MetadataValue};
use tonic::transport::Channel;
use tonic::{Code, Status};

const PROTOCOL_NAME: &str = "arrow_flight";
const DEFAULT_BATCH_SIZE: usize = 1024;
const MAX_BATCH_SIZE: usize = 65_536;

/// Returns true when the configured endpoint selects local non-failing no-op mode.
#[must_use]
pub fn is_noop_endpoint(endpoint: &str) -> bool {
    let trimmed = endpoint.trim().trim_end_matches('/').to_ascii_lowercase();
    matches!(
        trimmed.as_str(),
        "noop" | "grpc://noop" | "flight://noop" | "arrow_flight://noop" | "flight_sql://noop"
    )
}

/// Classifies a gRPC/Flight `tonic::Status` into [`ConnectorError`].
#[must_use]
pub fn classify_flight_status(status: Status) -> ConnectorError {
    let code = status.code();
    let msg = format!("Arrow Flight RPC failed ({code:?}): {}", status.message());
    match code {
        Code::Unavailable | Code::Internal | Code::Aborted | Code::Unknown => {
            ConnectorError::transport(PROTOCOL_NAME, msg, Some(anyhow!(status)))
        }
        Code::DeadlineExceeded => ConnectorError::timeout(PROTOCOL_NAME, None, msg),
        Code::ResourceExhausted => ConnectorError::rate_limited(PROTOCOL_NAME, None, msg),
        Code::Unauthenticated => ConnectorError::auth(PROTOCOL_NAME, true, msg),
        Code::PermissionDenied => ConnectorError::auth(PROTOCOL_NAME, false, msg),
        Code::Cancelled => ConnectorError::cancelled(msg),
        _ => ConnectorError::protocol(PROTOCOL_NAME, Some(code as u16), msg),
    }
}

/// Classifies an Arrow Flight `ArrowError` (preserving underlying `tonic::Status` semantics).
#[must_use]
pub fn classify_arrow_error(err: ArrowError) -> ConnectorError {
    if let ArrowError::ExternalError(ref inner) = err
        && let Some(status) = inner.downcast_ref::<Status>()
    {
        return classify_flight_status(status.clone());
    }
    let msg = err.to_string();
    let lower = msg.to_ascii_lowercase();
    if lower.contains("unavailable")
        || lower.contains("connection refused")
        || lower.contains("broken pipe")
        || lower.contains("reset by peer")
        || lower.contains("status: internal")
        || lower.contains("status: aborted")
        || lower.contains("status: unknown")
    {
        ConnectorError::transport(
            PROTOCOL_NAME,
            format!("Arrow Flight RPC failed: {msg}"),
            Some(anyhow!(err)),
        )
    } else if lower.contains("deadline exceeded") || lower.contains("timed out") {
        ConnectorError::timeout(
            PROTOCOL_NAME,
            None,
            format!("Arrow Flight RPC timed out: {msg}"),
        )
    } else if lower.contains("resource exhausted") {
        ConnectorError::rate_limited(
            PROTOCOL_NAME,
            None,
            format!("Arrow Flight rate limited: {msg}"),
        )
    } else if lower.contains("unauthenticated") {
        ConnectorError::auth(
            PROTOCOL_NAME,
            true,
            format!("Arrow Flight unauthenticated: {msg}"),
        )
    } else if lower.contains("permission denied") {
        ConnectorError::auth(
            PROTOCOL_NAME,
            false,
            format!("Arrow Flight permission denied: {msg}"),
        )
    } else if lower.contains("cancelled") || lower.contains("canceled") {
        ConnectorError::cancelled(msg)
    } else {
        ConnectorError::protocol(PROTOCOL_NAME, None, format!("Arrow Flight error: {msg}"))
    }
}

/// Formats an exact decimal digit string with decimal point insertion (no float rounding).
#[must_use]
pub(crate) fn insert_decimal_point(raw_digits: String, scale: i8) -> String {
    let (neg, digits) = match raw_digits.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, raw_digits.as_str()),
    };
    let scale_i = i32::from(scale);
    let mut out = String::with_capacity(digits.len() + 8);
    if neg && digits.bytes().any(|b| b != b'0') {
        out.push('-');
    }
    if scale_i == 0 {
        out.push_str(digits);
    } else if scale_i > 0 {
        let s = scale_i as usize;
        if digits.len() <= s {
            out.push_str("0.");
            for _ in 0..(s - digits.len()) {
                out.push('0');
            }
            out.push_str(digits);
        } else {
            let split = digits.len() - s;
            out.push_str(&digits[..split]);
            out.push('.');
            out.push_str(&digits[split..]);
        }
    } else {
        out.push_str(digits);
        if digits != "0" {
            for _ in 0..(-scale_i) {
                out.push('0');
            }
        }
    }
    out
}

fn format_timestamp_with_tz(dt_utc: DateTime<Utc>, tz: Option<&str>, unit: TimeUnit) -> String {
    let secs_fmt = match unit {
        TimeUnit::Second => chrono::SecondsFormat::Secs,
        TimeUnit::Millisecond => chrono::SecondsFormat::Millis,
        TimeUnit::Microsecond => chrono::SecondsFormat::Micros,
        TimeUnit::Nanosecond => chrono::SecondsFormat::Nanos,
    };
    if let Some(tz_str) = tz {
        if tz_str == "UTC" || tz_str == "+00:00" || tz_str == "Z" {
            return dt_utc.to_rfc3339_opts(secs_fmt, true);
        }
        if let Ok(parsed_tz) = tz_str.parse::<chrono_tz::Tz>() {
            return dt_utc
                .with_timezone(&parsed_tz)
                .to_rfc3339_opts(secs_fmt, false);
        }
        if let Ok(offset) = tz_str.parse::<chrono::FixedOffset>() {
            return dt_utc
                .with_timezone(&offset)
                .to_rfc3339_opts(secs_fmt, false);
        }
    }
    dt_utc.to_rfc3339_opts(secs_fmt, true)
}

fn format_time_nanos(total_nanos: i64, unit: TimeUnit) -> String {
    let neg = total_nanos < 0;
    let abs = total_nanos.unsigned_abs();
    let total_secs = abs / 1_000_000_000;
    let sub_nanos = (abs % 1_000_000_000) as u32;
    let hours = total_secs / 3600;
    let mins = (total_secs % 3600) / 60;
    let secs = total_secs % 60;
    let prefix = if neg { "-" } else { "" };
    match unit {
        TimeUnit::Second => format!("{prefix}{hours:02}:{mins:02}:{secs:02}"),
        TimeUnit::Millisecond => {
            format!(
                "{prefix}{hours:02}:{mins:02}:{secs:02}.{:03}",
                sub_nanos / 1_000_000
            )
        }
        TimeUnit::Microsecond => {
            format!(
                "{prefix}{hours:02}:{mins:02}:{secs:02}.{:06}",
                sub_nanos / 1_000
            )
        }
        TimeUnit::Nanosecond => {
            format!("{prefix}{hours:02}:{mins:02}:{secs:02}.{sub_nanos:09}")
        }
    }
}

fn float_to_json(v: f64) -> Value {
    if v.is_finite() {
        Number::from_f64(v).map_or_else(|| Value::String(v.to_string()), Value::Number)
    } else if v.is_nan() {
        Value::String("NaN".to_string())
    } else if v.is_sign_positive() {
        Value::String("Infinity".to_string())
    } else {
        Value::String("-Infinity".to_string())
    }
}

fn arrow_ts_to_datetime(value: i64, unit: TimeUnit) -> Option<DateTime<Utc>> {
    match unit {
        TimeUnit::Second => Utc.timestamp_opt(value, 0).single(),
        TimeUnit::Millisecond => Utc.timestamp_millis_opt(value).single(),
        TimeUnit::Microsecond => Utc.timestamp_micros(value).single(),
        TimeUnit::Nanosecond => Some(Utc.timestamp_nanos(value)),
    }
}

fn dict_value_to_json<K: ArrowDictionaryKeyType>(
    arr: &DictionaryArray<K>,
    row: usize,
) -> Result<Value>
where
    <K as ArrowPrimitiveType>::Native: TryInto<usize>,
{
    let key = arr.keys().value(row);
    let idx: usize = key
        .try_into()
        .map_err(|_| anyhow!("dictionary key out of usize range"))?;
    arrow_cell_to_json(arr.values().as_ref(), idx)
}

/// Losslessly converts a single cell from an Arrow `Array` into a `serde_json::Value`.
#[allow(clippy::too_many_lines)]
pub fn arrow_cell_to_json(array: &dyn Array, row: usize) -> Result<Value> {
    if array.is_null(row) {
        return Ok(Value::Null);
    }
    let val = match array.data_type() {
        DataType::Null => Value::Null,
        DataType::Boolean => Value::Bool(array.as_boolean().value(row)),
        DataType::Int8 => Value::Number(Number::from(i64::from(
            array.as_primitive::<Int8Type>().value(row),
        ))),
        DataType::Int16 => Value::Number(Number::from(i64::from(
            array.as_primitive::<Int16Type>().value(row),
        ))),
        DataType::Int32 => Value::Number(Number::from(i64::from(
            array.as_primitive::<Int32Type>().value(row),
        ))),
        DataType::Int64 => {
            Value::Number(Number::from(array.as_primitive::<Int64Type>().value(row)))
        }
        DataType::UInt8 => Value::Number(Number::from(u64::from(
            array.as_primitive::<UInt8Type>().value(row),
        ))),
        DataType::UInt16 => Value::Number(Number::from(u64::from(
            array.as_primitive::<UInt16Type>().value(row),
        ))),
        DataType::UInt32 => Value::Number(Number::from(u64::from(
            array.as_primitive::<UInt32Type>().value(row),
        ))),
        DataType::UInt64 => {
            Value::Number(Number::from(array.as_primitive::<UInt64Type>().value(row)))
        }
        DataType::Float16 => float_to_json(f64::from(
            array.as_primitive::<Float16Type>().value(row).to_f32(),
        )),
        DataType::Float32 => {
            float_to_json(f64::from(array.as_primitive::<Float32Type>().value(row)))
        }
        DataType::Float64 => float_to_json(array.as_primitive::<Float64Type>().value(row)),
        DataType::Decimal128(_, scale) => {
            let v = array.as_primitive::<Decimal128Type>().value(row);
            Value::String(insert_decimal_point(v.to_string(), *scale))
        }
        DataType::Decimal256(_, scale) => {
            let v = array.as_primitive::<Decimal256Type>().value(row);
            Value::String(insert_decimal_point(v.to_string(), *scale))
        }
        DataType::Date32 => {
            let days = array.as_primitive::<Date32Type>().value(row);
            let epoch =
                NaiveDate::from_ymd_opt(1970, 1, 1).ok_or_else(|| anyhow!("epoch date invalid"))?;
            let d = epoch
                .checked_add_signed(chrono::Duration::days(i64::from(days)))
                .ok_or_else(|| anyhow!("Date32 value {days} out of range"))?;
            Value::String(d.format("%Y-%m-%d").to_string())
        }
        DataType::Date64 => {
            let ms = array.as_primitive::<Date64Type>().value(row);
            let dt = Utc
                .timestamp_millis_opt(ms)
                .single()
                .ok_or_else(|| anyhow!("Date64 value {ms} out of range"))?;
            if dt.time() == NaiveTime::MIN {
                Value::String(dt.format("%Y-%m-%d").to_string())
            } else {
                Value::String(dt.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
            }
        }
        DataType::Time32(unit) => {
            let raw = i64::from(match unit {
                TimeUnit::Second => array.as_primitive::<Time32SecondType>().value(row),
                TimeUnit::Millisecond => array.as_primitive::<Time32MillisecondType>().value(row),
                other => bail!("unsupported Time32 unit {other:?}"),
            });
            let nanos = match unit {
                TimeUnit::Second => raw.saturating_mul(1_000_000_000),
                TimeUnit::Millisecond => raw.saturating_mul(1_000_000),
                _ => raw,
            };
            Value::String(format_time_nanos(nanos, *unit))
        }
        DataType::Time64(unit) => {
            let raw = match unit {
                TimeUnit::Microsecond => array.as_primitive::<Time64MicrosecondType>().value(row),
                TimeUnit::Nanosecond => array.as_primitive::<Time64NanosecondType>().value(row),
                other => bail!("unsupported Time64 unit {other:?}"),
            };
            let nanos = match unit {
                TimeUnit::Microsecond => raw.saturating_mul(1_000),
                _ => raw,
            };
            Value::String(format_time_nanos(nanos, *unit))
        }
        DataType::Timestamp(unit, tz) => {
            let raw = match unit {
                TimeUnit::Second => array.as_primitive::<TimestampSecondType>().value(row),
                TimeUnit::Millisecond => {
                    array.as_primitive::<TimestampMillisecondType>().value(row)
                }
                TimeUnit::Microsecond => {
                    array.as_primitive::<TimestampMicrosecondType>().value(row)
                }
                TimeUnit::Nanosecond => array.as_primitive::<TimestampNanosecondType>().value(row),
            };
            let dt = arrow_ts_to_datetime(raw, *unit)
                .ok_or_else(|| anyhow!("Timestamp value {raw} ({unit:?}) out of range"))?;
            Value::String(format_timestamp_with_tz(dt, tz.as_deref(), *unit))
        }
        DataType::Duration(unit) => {
            let (raw, suffix) = match unit {
                TimeUnit::Second => (array.as_primitive::<DurationSecondType>().value(row), "s"),
                TimeUnit::Millisecond => (
                    array.as_primitive::<DurationMillisecondType>().value(row),
                    "ms",
                ),
                TimeUnit::Microsecond => (
                    array.as_primitive::<DurationMicrosecondType>().value(row),
                    "us",
                ),
                TimeUnit::Nanosecond => (
                    array.as_primitive::<DurationNanosecondType>().value(row),
                    "ns",
                ),
            };
            Value::String(format!("{raw}{suffix}"))
        }
        DataType::Interval(unit) => match unit {
            arrow_schema::IntervalUnit::YearMonth => {
                let v = array.as_primitive::<IntervalYearMonthType>().value(row);
                Value::String(format!("{v}mo"))
            }
            arrow_schema::IntervalUnit::DayTime => {
                let v = array.as_primitive::<IntervalDayTimeType>().value(row);
                Value::String(format!("{}d{}ms", v.days, v.milliseconds))
            }
            arrow_schema::IntervalUnit::MonthDayNano => {
                let v = array.as_primitive::<IntervalMonthDayNanoType>().value(row);
                Value::String(format!("{}mo{}d{}ns", v.months, v.days, v.nanoseconds))
            }
        },
        DataType::Utf8 => Value::String(array.as_string::<i32>().value(row).to_owned()),
        DataType::LargeUtf8 => Value::String(array.as_string::<i64>().value(row).to_owned()),
        DataType::Utf8View => Value::String(array.as_string_view().value(row).to_owned()),
        DataType::Binary => {
            Value::String(BASE64_STANDARD.encode(array.as_binary::<i32>().value(row)))
        }
        DataType::LargeBinary => {
            Value::String(BASE64_STANDARD.encode(array.as_binary::<i64>().value(row)))
        }
        DataType::BinaryView => {
            Value::String(BASE64_STANDARD.encode(array.as_binary_view().value(row)))
        }
        DataType::FixedSizeBinary(_) => {
            Value::String(BASE64_STANDARD.encode(array.as_fixed_size_binary().value(row)))
        }
        DataType::List(_) => {
            let list = array.as_list::<i32>().value(row);
            let mut items = Vec::with_capacity(list.len());
            for i in 0..list.len() {
                items.push(arrow_cell_to_json(list.as_ref(), i)?);
            }
            Value::Array(items)
        }
        DataType::LargeList(_) => {
            let list = array.as_list::<i64>().value(row);
            let mut items = Vec::with_capacity(list.len());
            for i in 0..list.len() {
                items.push(arrow_cell_to_json(list.as_ref(), i)?);
            }
            Value::Array(items)
        }
        DataType::FixedSizeList(_, _) => {
            let list = array.as_fixed_size_list().value(row);
            let mut items = Vec::with_capacity(list.len());
            for i in 0..list.len() {
                items.push(arrow_cell_to_json(list.as_ref(), i)?);
            }
            Value::Array(items)
        }
        DataType::Struct(fields) => {
            let s = array.as_struct();
            let mut obj = Map::with_capacity(fields.len());
            for (col_idx, field) in fields.iter().enumerate() {
                obj.insert(
                    field.name().clone(),
                    arrow_cell_to_json(s.column(col_idx).as_ref(), row)?,
                );
            }
            Value::Object(obj)
        }
        DataType::Map(_, _) => {
            let map_arr = array.as_map();
            let entries = map_arr.value(row);
            let keys = entries.column(0);
            let values = entries.column(1);
            let mut all_string_keys = true;
            for i in 0..entries.len() {
                if !matches!(
                    keys.data_type(),
                    DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                ) || keys.is_null(i)
                {
                    all_string_keys = false;
                    break;
                }
            }
            if all_string_keys {
                let mut obj = Map::with_capacity(entries.len());
                for i in 0..entries.len() {
                    let k = arrow_cell_to_json(keys.as_ref(), i)?;
                    let v = arrow_cell_to_json(values.as_ref(), i)?;
                    if let Value::String(ks) = k {
                        obj.insert(ks, v);
                    }
                }
                Value::Object(obj)
            } else {
                let mut pairs = Vec::with_capacity(entries.len());
                for i in 0..entries.len() {
                    let k = arrow_cell_to_json(keys.as_ref(), i)?;
                    let v = arrow_cell_to_json(values.as_ref(), i)?;
                    pairs.push(Value::Array(vec![k, v]));
                }
                Value::Array(pairs)
            }
        }
        DataType::Dictionary(key_type, _) => match key_type.as_ref() {
            DataType::Int8 => dict_value_to_json(array.as_dictionary::<Int8Type>(), row)?,
            DataType::Int16 => dict_value_to_json(array.as_dictionary::<Int16Type>(), row)?,
            DataType::Int32 => dict_value_to_json(array.as_dictionary::<Int32Type>(), row)?,
            DataType::Int64 => dict_value_to_json(array.as_dictionary::<Int64Type>(), row)?,
            DataType::UInt8 => dict_value_to_json(array.as_dictionary::<UInt8Type>(), row)?,
            DataType::UInt16 => dict_value_to_json(array.as_dictionary::<UInt16Type>(), row)?,
            DataType::UInt32 => dict_value_to_json(array.as_dictionary::<UInt32Type>(), row)?,
            DataType::UInt64 => dict_value_to_json(array.as_dictionary::<UInt64Type>(), row)?,
            other => bail!("unsupported dictionary key type {other:?}"),
        },
        DataType::Union(_, mode) => {
            let union_arr = array.as_union();
            let type_id = union_arr.type_id(row);
            let child = union_arr.child(type_id);
            let child_row = match mode {
                arrow_schema::UnionMode::Sparse => row,
                arrow_schema::UnionMode::Dense => union_arr.value_offset(row),
            };
            arrow_cell_to_json(child.as_ref(), child_row)?
        }
        other => bail!("unsupported Arrow data type {other:?}"),
    };
    Ok(val)
}

/// Converts one Arrow `RecordBatch` into a vector of JSON objects.
#[hotpath::measure]
pub fn record_batch_to_json_rows(batch: &RecordBatch) -> Result<Vec<Value>> {
    let schema = batch.schema();
    let num_cols = batch.num_columns();
    let num_rows = batch.num_rows();
    let mut rows = Vec::with_capacity(num_rows);
    for r in 0..num_rows {
        let mut obj = Map::with_capacity(num_cols);
        for c in 0..num_cols {
            let field_name = schema.field(c).name();
            let val = arrow_cell_to_json(batch.column(c).as_ref(), r)?;
            obj.insert(field_name.clone(), val);
        }
        rows.push(Value::Object(obj));
    }
    Ok(rows)
}

/// Streams a `RecordBatch` directly into an `io::Write` as newline-delimited JSON
/// with O(1) memory overhead per batch, returning `(rows_written, bytes_written)`.
#[hotpath::measure]
pub fn write_record_batch_ndjson<W: std::io::Write>(
    batch: &RecordBatch,
    writer: &mut W,
) -> Result<(usize, u64)> {
    let schema = batch.schema();
    let num_cols = batch.num_columns();
    let num_rows = batch.num_rows();
    let mut bytes_written = 0u64;
    let mut line_buf = Vec::with_capacity(256);
    for r in 0..num_rows {
        let mut obj = Map::with_capacity(num_cols);
        for c in 0..num_cols {
            let field_name = schema.field(c).name();
            obj.insert(
                field_name.clone(),
                arrow_cell_to_json(batch.column(c).as_ref(), r)?,
            );
        }
        line_buf.clear();
        serde_json::to_writer(&mut line_buf, &Value::Object(obj))?;
        line_buf.push(b'\n');
        writer.write_all(&line_buf)?;
        bytes_written = bytes_written.saturating_add(line_buf.len() as u64);
    }
    Ok((num_rows, bytes_written))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum InferredKind {
    Null,
    Bool,
    Int64,
    Float64,
    Utf8,
}

impl InferredKind {
    fn merge(self, other: Self) -> Self {
        use InferredKind::*;
        match (self, other) {
            (Null, x) | (x, Null) => x,
            (Bool, Bool) => Bool,
            (Int64, Int64) => Int64,
            (Int64, Float64) | (Float64, Int64) | (Float64, Float64) => Float64,
            _ => Utf8,
        }
    }

    fn from_value(v: &Value) -> Self {
        match v {
            Value::Null => Self::Null,
            Value::Bool(_) => Self::Bool,
            Value::Number(n) if n.is_i64() => Self::Int64,
            Value::Number(_) => Self::Float64,
            Value::String(_) | Value::Array(_) | Value::Object(_) => Self::Utf8,
        }
    }

    fn to_data_type(self) -> DataType {
        match self {
            Self::Null | Self::Utf8 => DataType::Utf8,
            Self::Bool => DataType::Boolean,
            Self::Int64 => DataType::Int64,
            Self::Float64 => DataType::Float64,
        }
    }
}

/// Converts a slice of JSON object rows into one typed Arrow `RecordBatch`.
///
/// Infers a unified schema across `schema_hint` (or the slice itself) so multi-batch
/// `DoPut` and `CommandStatementIngest` streams share one stable `Schema`.
pub fn infer_schema_from_json_rows(rows: &[Value]) -> Result<Arc<Schema>> {
    let mut kinds: BTreeMap<String, InferredKind> = BTreeMap::new();
    let mut order: Vec<String> = Vec::new();
    let mut seen: BTreeSet<String> = BTreeSet::new();

    for row in rows {
        let obj = row
            .as_object()
            .ok_or_else(|| anyhow!("Arrow Flight write payload rows must be JSON objects"))?;
        for (k, v) in obj {
            if seen.insert(k.clone()) {
                order.push(k.clone());
            }
            let entry = kinds.entry(k.clone()).or_insert(InferredKind::Null);
            *entry = entry.merge(InferredKind::from_value(v));
        }
    }

    if order.is_empty() {
        bail!("Arrow Flight write payload contains no columns");
    }

    let fields: Vec<Field> = order
        .into_iter()
        .map(|name| {
            let dt = kinds
                .get(&name)
                .copied()
                .unwrap_or(InferredKind::Utf8)
                .to_data_type();
            Field::new(name, dt, true)
        })
        .collect();
    Ok(Arc::new(Schema::new(fields)))
}

/// Converts a chunk of JSON object rows into an Arrow `RecordBatch` matching `schema`.
#[hotpath::measure]
pub fn json_rows_to_record_batch(schema: &Arc<Schema>, rows: &[Value]) -> Result<RecordBatch> {
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        let name = field.name();
        let arr: ArrayRef = match field.data_type() {
            DataType::Boolean => {
                let mut b = BooleanBuilder::with_capacity(rows.len());
                for row in rows {
                    match row.get(name) {
                        Some(Value::Bool(v)) => b.append_value(*v),
                        None | Some(Value::Null) => b.append_null(),
                        Some(other) => {
                            bail!("column '{name}' expects boolean, got {other}")
                        }
                    }
                }
                Arc::new(b.finish())
            }
            DataType::Int64 => {
                let mut b = Int64Builder::with_capacity(rows.len());
                for row in rows {
                    match row.get(name) {
                        Some(Value::Number(n)) => {
                            let i = n
                                .as_i64()
                                .ok_or_else(|| anyhow!("column '{name}' expects i64, got {n}"))?;
                            b.append_value(i);
                        }
                        None | Some(Value::Null) => b.append_null(),
                        Some(other) => {
                            bail!("column '{name}' expects integer, got {other}")
                        }
                    }
                }
                Arc::new(b.finish())
            }
            DataType::Float64 => {
                let mut b = Float64Builder::with_capacity(rows.len());
                for row in rows {
                    match row.get(name) {
                        Some(Value::Number(n)) => {
                            let f = n
                                .as_f64()
                                .ok_or_else(|| anyhow!("column '{name}' expects f64, got {n}"))?;
                            b.append_value(f);
                        }
                        None | Some(Value::Null) => b.append_null(),
                        Some(other) => {
                            bail!("column '{name}' expects number, got {other}")
                        }
                    }
                }
                Arc::new(b.finish())
            }
            _ => {
                let mut b = StringBuilder::with_capacity(rows.len(), rows.len() * 16);
                for row in rows {
                    match row.get(name) {
                        None | Some(Value::Null) => b.append_null(),
                        Some(Value::String(s)) => b.append_value(s),
                        Some(other) => b.append_value(other.to_string()),
                    }
                }
                Arc::new(b.finish())
            }
        };
        columns.push(arr);
    }
    Ok(RecordBatch::try_new(Arc::clone(schema), columns)?)
}

fn build_record_batches(
    rows: &[Value],
    batch_size: usize,
) -> Result<(Arc<Schema>, Vec<RecordBatch>)> {
    if rows.is_empty() {
        bail!("Arrow Flight write operation requires at least one row");
    }
    let schema = infer_schema_from_json_rows(rows)?;
    let chunk_size = batch_size.clamp(1, MAX_BATCH_SIZE);
    let mut batches = Vec::with_capacity(rows.len().div_ceil(chunk_size));
    for chunk in rows.chunks(chunk_size) {
        batches.push(json_rows_to_record_batch(&schema, chunk)?);
    }
    Ok((schema, batches))
}

#[derive(Clone)]
pub(crate) struct FlightClientConfig {
    pub channel: Channel,
    pub token_cache_key: Option<Fingerprint>,
    pub basic_creds: Option<(String, String)>,
    pub headers: HashMap<String, String>,
    pub oauth_token_to_invalidate: Option<String>,
    pub profiles: ResolvedEffectiveProfiles,
}

impl FlightClientConfig {
    pub(crate) async fn open_for_step(step: &Step, ctx: &VuContext) -> ConnectorResult<Self> {
        let pm = ctx.pools();
        let profiles = pm
            .resolve_step_profiles(step, &ctx.profile_defaults)
            .map_err(|e| classify_anyhow_error(PROTOCOL_NAME, e))?;
        let conn_prof = profiles.connection.as_ref();
        let defaults = ctx.flight_defaults.clone();
        let raw_endpoint = step
            .endpoint
            .as_deref()
            .or_else(|| conn_prof.and_then(|c| c.spec.endpoint.as_deref()))
            .or(step.connection.as_deref())
            .or_else(|| defaults.as_ref().and_then(|d| d.endpoint.as_deref()))
            .ok_or_else(|| {
                ConnectorError::config(format!(
                    "Arrow Flight step '{}' requires an 'endpoint' or 'connection'",
                    step.name
                ))
            })?;
        let endpoint = ctx.interpolate(raw_endpoint);

        let inline_tls = step
            .tls
            .as_ref()
            .or_else(|| defaults.as_ref().and_then(|d| d.tls.as_ref()))
            .map(|t| GrpcTlsConfig {
                ca_cert: t.ca_cert.as_deref().map(|v| ctx.interpolate(v)),
                client_cert: t.client_cert.as_deref().map(|v| ctx.interpolate(v)),
                client_key: t.client_key.as_deref().map(|v| ctx.interpolate(v)),
                domain_name: t.domain_name.as_deref().map(|v| ctx.interpolate(v)),
            });
        let timeout = step
            .timeout
            .as_deref()
            .or_else(|| conn_prof.and_then(|c| c.spec.timeout.as_deref()))
            .and_then(parse_duration);

        let mut merged_meta: HashMap<String, String> = HashMap::new();
        for (k, v) in crate::telemetry::current_trace_headers() {
            merged_meta.insert(k.to_ascii_lowercase(), v);
        }
        if let Some(meta) = defaults.as_ref().and_then(|d| d.metadata.as_ref()) {
            for (k, v) in meta {
                merged_meta.insert(k.trim().to_ascii_lowercase(), ctx.interpolate(v));
            }
        }
        if let Some(meta) = conn_prof.and_then(|c| c.spec.metadata.as_ref()) {
            for (k, v) in meta {
                merged_meta.insert(k.trim().to_ascii_lowercase(), ctx.interpolate(v));
            }
        }
        if let Some(meta) = &step.metadata {
            for (k, v) in meta {
                merged_meta.insert(k.trim().to_ascii_lowercase(), ctx.interpolate(v));
            }
        }

        let pool_cfg = conn_prof.and_then(|c| c.spec.pool.clone());
        let tls_clone = profiles
            .tls
            .as_ref()
            .filter(|_| step.tls.is_none())
            .cloned();
        let profiles_clone = profiles;
        Self::build(
            pm,
            endpoint,
            profiles_clone,
            tls_clone.as_ref(),
            inline_tls.as_ref(),
            pool_cfg.as_ref(),
            timeout,
            merged_meta,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn open_for_data_source(
        pm: &PoolManager,
        env: &str,
        connection: &str,
        auth_profile: Option<&str>,
        tls_profile: Option<&str>,
        timeout: Option<Duration>,
    ) -> Result<Self> {
        let defaults = PlanProfileDefaults {
            env: env.to_owned(),
            ..Default::default()
        };
        let profiles =
            pm.resolve_profiles(Some(connection), auth_profile, tls_profile, &defaults)?;
        let endpoint = profiles
            .connection
            .as_ref()
            .and_then(|c| c.spec.endpoint.as_deref())
            .unwrap_or(connection)
            .to_owned();
        let mut headers = HashMap::new();
        if let Some(meta) = profiles
            .connection
            .as_ref()
            .and_then(|c| c.spec.metadata.as_ref())
        {
            for (k, v) in meta {
                headers.insert(k.trim().to_ascii_lowercase(), v.clone());
            }
        }
        let pool_cfg = profiles
            .connection
            .as_ref()
            .and_then(|c| c.spec.pool.clone());
        Self::build(
            pm,
            endpoint,
            profiles,
            None,
            None,
            pool_cfg.as_ref(),
            timeout,
            headers,
        )
        .await
        .map_err(|e| anyhow!("{e}"))
    }

    #[allow(clippy::too_many_arguments)]
    async fn build(
        pm: &PoolManager,
        endpoint: String,
        profiles: ResolvedEffectiveProfiles,
        tls_override: Option<&crate::profiles::StoredProfile<crate::profiles::TlsProfile>>,
        inline_tls: Option<&GrpcTlsConfig>,
        pool_cfg: Option<&crate::profiles::PoolConfig>,
        timeout: Option<Duration>,
        mut headers: HashMap<String, String>,
    ) -> ConnectorResult<Self> {
        let tls = tls_override.or(profiles.tls.as_ref());
        let channel = pm
            .grpc_channel(&endpoint, tls, inline_tls, pool_cfg, timeout)
            .await
            .map_err(|e| classify_anyhow_error(PROTOCOL_NAME, e))?;

        let mut basic_creds: Option<(String, String)> = None;
        let mut token_cache_key: Option<Fingerprint> = None;
        let mut oauth_token_to_invalidate: Option<String> = None;

        if let Some(auth_profile) = &profiles.auth {
            let resolved_auth = pm
                .resolver
                .resolve_auth(auth_profile.spec())
                .await
                .map_err(|e| ConnectorError::auth(PROTOCOL_NAME, false, e.to_string()))?;
            match resolved_auth {
                AuthProfile::Basic { username, password }
                | AuthProfile::Credentials { username, password } => {
                    let key = fingerprint((
                        endpoint.as_str(),
                        username.as_str(),
                        password.as_str(),
                        tls.map(|t| t.name.as_str()).unwrap_or(""),
                    ));
                    basic_creds = Some((username, password));
                    token_cache_key = Some(key);
                }
                _ => {
                    let http_auth = pm
                        .resolve_http_auth(auth_profile, &profiles.env)
                        .await
                        .map_err(|e| ConnectorError::auth(PROTOCOL_NAME, false, e.to_string()))?;
                    match http_auth {
                        ResolvedHttpAuth::Header {
                            name,
                            value,
                            raw_token,
                            is_dynamic,
                            retry_on_401,
                        } => {
                            if is_dynamic && retry_on_401 {
                                oauth_token_to_invalidate = raw_token;
                            }
                            headers.insert(name.trim().to_ascii_lowercase(), value);
                        }
                        ResolvedHttpAuth::QueryParam { .. } => {
                            return Err(ConnectorError::config(
                                "Arrow Flight does not support api_key query_param auth",
                            ));
                        }
                    }
                }
            }
        }

        Ok(Self {
            channel,
            token_cache_key,
            basic_creds,
            headers,
            oauth_token_to_invalidate,
            profiles,
        })
    }

    /// Creates a `FlightSqlServiceClient` with configured headers and optional cached Bearer token.
    pub(crate) async fn sql_client(
        &self,
        pm: &PoolManager,
    ) -> ConnectorResult<(FlightSqlServiceClient<Channel>, Option<String>)> {
        let mut client = FlightSqlServiceClient::new(self.channel.clone());
        for (k, v) in &self.headers {
            if AsciiMetadataKey::from_bytes(k.as_bytes()).is_ok()
                && MetadataValue::try_from(v.as_str()).is_ok()
            {
                client.set_header(k.clone(), v.clone());
            }
        }
        let mut cached_token = None;
        if let (Some(key), Some((user, pass))) = (self.token_cache_key, &self.basic_creds) {
            let slot = pm
                .flight_token_slot(key)
                .map_err(|e| classify_anyhow_error(PROTOCOL_NAME, e))?;
            let mut guard = slot.lock().await;
            let token = if let Some(existing) = guard.as_ref() {
                existing.expose_secret().to_owned()
            } else {
                let bytes = client
                    .handshake(user, pass)
                    .await
                    .map_err(classify_arrow_error)?;
                let tok = if let Some(header_tok) = client.token().filter(|s| !s.is_empty()) {
                    header_tok.to_owned()
                } else {
                    String::from_utf8(bytes.to_vec()).map_err(|e| {
                        ConnectorError::auth(
                            PROTOCOL_NAME,
                            false,
                            format!("Flight handshake returned non-UTF-8 token: {e}"),
                        )
                    })?
                };
                *guard = Some(SecretString::new(tok.clone()));
                tok
            };
            client.set_token(token.clone());
            cached_token = Some(token);
        }
        Ok((client, cached_token))
    }

    /// Executes a FlightSQL operation with single-retry token invalidation on `UNAUTHENTICATED`.
    async fn run_with_auth_retry<T, F, Fut>(&self, pm: &PoolManager, op: F) -> ConnectorResult<T>
    where
        F: Fn(FlightSqlServiceClient<Channel>, Option<String>) -> Fut,
        Fut: std::future::Future<Output = ConnectorResult<T>>,
    {
        let (client, token) = self.sql_client(pm).await?;
        match op(client, token.clone()).await {
            Err(ConnectorError::Auth {
                refreshable: true, ..
            }) => {
                if let (Some(key), Some(bad)) = (self.token_cache_key, &token) {
                    pm.invalidate_flight_token(key, bad).await;
                    let (retry_client, retry_token) = self.sql_client(pm).await?;
                    op(retry_client, retry_token).await
                } else if let (Some(auth), Some(bad)) =
                    (&self.profiles.auth, &self.oauth_token_to_invalidate)
                {
                    let refreshed = pm
                        .refresh_http_auth(auth, bad, &self.profiles.env)
                        .await
                        .map_err(|e| classify_anyhow_error(PROTOCOL_NAME, e))?;
                    let mut retry_cfg = self.clone();
                    let mut retry_tok = None;
                    if let ResolvedHttpAuth::Header {
                        name,
                        value,
                        raw_token,
                        ..
                    } = refreshed
                    {
                        retry_tok = raw_token;
                        retry_cfg
                            .headers
                            .insert(name.trim().to_ascii_lowercase(), value);
                    }
                    let (retry_client, hs_tok) = retry_cfg.sql_client(pm).await?;
                    op(retry_client, hs_tok.or(retry_tok)).await
                } else {
                    Err(ConnectorError::auth(
                        PROTOCOL_NAME,
                        false,
                        "Arrow Flight authentication rejected (UNAUTHENTICATED)",
                    ))
                }
            }
            other => other,
        }
    }
}

fn parse_table_mode(
    raw: Option<&str>,
) -> ConnectorResult<(TableExistsOption, TableNotExistOption)> {
    match raw
        .unwrap_or("create_append")
        .trim()
        .to_ascii_lowercase()
        .as_str()
    {
        "create" => Ok((TableExistsOption::Fail, TableNotExistOption::Create)),
        "append" => Ok((TableExistsOption::Append, TableNotExistOption::Fail)),
        "replace" => Ok((TableExistsOption::Replace, TableNotExistOption::Create)),
        "create_append" => Ok((TableExistsOption::Append, TableNotExistOption::Create)),
        other => Err(ConnectorError::config(format!(
            "Unsupported flight.mode '{other}': expected 'create', 'append', 'replace', or 'create_append'"
        ))),
    }
}

fn decode_ticket(raw: &str) -> Ticket {
    if let Ok(bytes) = BASE64_STANDARD.decode(raw) {
        Ticket::new(bytes)
    } else {
        Ticket::new(raw.as_bytes().to_vec())
    }
}

pub(crate) fn attach_flight_metadata(
    meta: &mut tonic::metadata::MetadataMap,
    headers: &HashMap<String, String>,
    bearer: Option<&str>,
) {
    for (k, v) in headers {
        if let (Ok(key), Ok(val)) = (
            AsciiMetadataKey::from_bytes(k.as_bytes()),
            MetadataValue::try_from(v.as_str()),
        ) {
            meta.insert(key, val);
        }
    }
    if let Some(tok) = bearer
        && let Ok(val) = MetadataValue::try_from(format!("Bearer {tok}").as_str())
    {
        meta.insert("authorization", val);
    }
}

/// Collects all `RecordBatch`es from every endpoint in `FlightInfo`, enforcing byte and row caps.
async fn collect_flight_info_rows(
    client: &mut FlightSqlServiceClient<Channel>,
    info: FlightInfo,
    max_bytes: u64,
    max_rows: Option<usize>,
) -> ConnectorResult<(Vec<Value>, u64)> {
    let mut rows = Vec::new();
    let mut total_bytes = 0u64;

    for endpoint in info.endpoint {
        let Some(ticket) = endpoint.ticket else {
            continue;
        };
        let mut stream = client.do_get(ticket).await.map_err(classify_arrow_error)?;
        while let Some(item) = stream.next().await {
            let batch = item.map_err(|e| classify_flight_status(Status::from(e)))?;
            let batch_bytes = batch.get_array_memory_size() as u64;
            total_bytes = total_bytes.saturating_add(batch_bytes);
            if total_bytes > max_bytes {
                return Err(ConnectorError::config(format!(
                    "Arrow Flight read exceeded max_bytes limit ({total_bytes} > {max_bytes} bytes). Increase flight.max_bytes or server Arrow Flight limits."
                )));
            }
            if let Some(cap) = max_rows
                && rows.len().saturating_add(batch.num_rows()) > cap
            {
                return Err(ConnectorError::config(format!(
                    "Arrow Flight read exceeded max_rows limit ({} > {cap} rows). Increase flight.max_rows or narrow the query.",
                    rows.len().saturating_add(batch.num_rows())
                )));
            }
            let batch_rows = record_batch_to_json_rows(&batch)
                .map_err(|e| ConnectorError::protocol(PROTOCOL_NAME, None, e.to_string()))?;
            rows.extend(batch_rows);
        }
    }

    Ok((rows, total_bytes))
}

/// Executes a FlightSQL query and streams every `RecordBatch` directly into `writer` as NDJSON.
#[hotpath::measure]
pub(crate) async fn stream_flight_query_to_ndjson<W: std::io::Write>(
    cfg: &FlightClientConfig,
    pm: &PoolManager,
    query: &str,
    max_bytes: Option<u64>,
    max_rows: Option<usize>,
    writer: &mut W,
) -> Result<(usize, u64)> {
    let (mut client, info) = cfg
        .run_with_auth_retry(pm, |mut c, _tok| {
            let q = query.to_owned();
            async move {
                let info = c.execute(q, None).await.map_err(classify_arrow_error)?;
                Ok((c, info))
            }
        })
        .await
        .map_err(|e| anyhow!("{e}"))?;
    let mut total_rows = 0usize;
    let mut total_bytes = 0u64;
    for endpoint in info.endpoint {
        let Some(ticket) = endpoint.ticket else {
            continue;
        };
        let mut stream = client
            .do_get(ticket)
            .await
            .map_err(classify_arrow_error)
            .map_err(|e| anyhow!("{e}"))?;
        while let Some(item) = stream.next().await {
            let batch = item.map_err(|e| anyhow!("Arrow Flight stream error: {e}"))?;
            let batch_rows = batch.num_rows();
            let batch_bytes = batch.get_array_memory_size() as u64;
            if let Some(cap) = max_rows
                && total_rows.saturating_add(batch_rows) > cap
            {
                bail!(
                    "Arrow Flight data_source exceeded max_rows limit ({} > {cap} rows)",
                    total_rows.saturating_add(batch_rows)
                );
            }
            if let Some(cap) = max_bytes
                && total_bytes.saturating_add(batch_bytes) > cap
            {
                bail!(
                    "Arrow Flight data_source exceeded max_bytes limit ({} > {cap} bytes)",
                    total_bytes.saturating_add(batch_bytes)
                );
            }
            let (written_rows, _json_bytes) = write_record_batch_ndjson(&batch, writer)?;
            total_rows = total_rows.saturating_add(written_rows);
            total_bytes = total_bytes.saturating_add(batch_bytes);
        }
    }
    Ok((total_rows, total_bytes))
}

fn load_write_rows(
    step: &Step,
    flight: Option<&FlightStepConfig>,
    ctx: &VuContext,
) -> ConnectorResult<Vec<Value>> {
    if let Some(source_name) = flight.and_then(|f| f.source.as_deref()) {
        let ds = ctx.data_sources.as_ref().ok_or_else(|| {
            ConnectorError::config(format!(
                "Arrow Flight step '{}' references flight.source '{source_name}', but no data_sources are loaded",
                step.name
            ))
        })?;
        let data_rows = ds
            .all_rows(source_name)
            .map_err(|e| ConnectorError::config(e.to_string()))?;
        return Ok(data_rows
            .into_iter()
            .map(|r| Value::Object(r.into_iter().collect()))
            .collect());
    }
    if let Some(body) = &step.body {
        let json_val = serde_json::to_value(body)
            .map_err(|e| ConnectorError::config(format!("Invalid Arrow Flight step body: {e}")))?;
        let interpolated = ctx.interpolate_json_value(&json_val, &HashMap::new());
        return match interpolated {
            Value::Array(items) => Ok(items),
            obj @ Value::Object(_) => Ok(vec![obj]),
            other => Err(ConnectorError::config(format!(
                "Arrow Flight write body must be a JSON object or array of objects, got {other}"
            ))),
        };
    }
    Err(ConnectorError::config(format!(
        "Arrow Flight step '{}' requires 'body' or 'flight.source' for write operations",
        step.name
    )))
}

fn execute_noop(step: &Step, operation: &str) -> ProtocolResponse {
    let body = json!({
        "row_count": 0,
        "rows_read": 0,
        "rows_written": 0,
        "rows_affected": 0,
        "bytes_transferred": 0,
        "rows": [],
        "operation": operation,
        "noop": true,
        "step": step.name,
    });
    ProtocolResponse {
        status_code: 0,
        latency_ms: 0,
        headers: HashMap::new(),
        body_json: Some(body.clone()),
        body_text: None,
        meta: json!({
            "operation": operation,
            "noop": true,
            "rows_read": 0,
            "rows_written": 0,
            "bytes_transferred": 0,
        }),
        body_bytes: None,
    }
}

/// Pure-Rust Apache Arrow Flight & FlightSQL protocol executor.
pub struct ArrowFlightExecutor;

#[async_trait]
impl ProtocolExecutor for ArrowFlightExecutor {
    #[tracing::instrument(level = "debug", name = "atlasuri.protocol.arrow_flight", skip_all, fields(step_name = %step.name))]
    #[hotpath::measure]
    async fn execute(&self, step: &Step, ctx: &mut VuContext) -> ConnectorResult<ProtocolResponse> {
        let flight_cfg = step.flight.as_ref();
        let raw_op = flight_cfg
            .and_then(|f| f.operation.as_deref())
            .or(step.method.as_deref())
            .unwrap_or(if step.query.is_some() {
                "query"
            } else {
                "sql_info"
            });
        let operation = raw_op.trim().to_ascii_lowercase();

        let raw_ep = step
            .endpoint
            .as_deref()
            .or(step.connection.as_deref())
            .or_else(|| {
                ctx.flight_defaults
                    .as_ref()
                    .and_then(|d| d.endpoint.as_deref())
            });
        if operation == "noop" || raw_ep.is_some_and(is_noop_endpoint) {
            return Ok(execute_noop(step, &operation));
        }

        let runtime_limits = current_flight_limits();
        let max_bytes = flight_cfg
            .and_then(|f| f.max_bytes)
            .or_else(|| ctx.flight_defaults.as_ref().and_then(|d| d.max_bytes))
            .unwrap_or(runtime_limits.max_bytes);
        let max_rows = flight_cfg
            .and_then(|f| f.max_rows)
            .or_else(|| ctx.flight_defaults.as_ref().and_then(|d| d.max_rows))
            .or(runtime_limits.max_rows);
        validate_flight_limits(max_bytes, max_rows).map_err(ConnectorError::config)?;
        let batch_size = flight_cfg
            .and_then(|f| f.batch_size)
            .or_else(|| ctx.flight_defaults.as_ref().and_then(|d| d.batch_size))
            .unwrap_or(DEFAULT_BATCH_SIZE);

        let pm = ctx.pools();
        let conn_cfg = FlightClientConfig::open_for_step(step, ctx).await?;
        let start = Instant::now();

        match operation.as_str() {
            "query" => {
                let raw_query = step
                    .query
                    .as_deref()
                    .or_else(|| step.body.as_ref().and_then(|v| v.as_str()))
                    .ok_or_else(|| {
                        ConnectorError::config(format!(
                            "Arrow Flight 'query' step '{}' requires 'query'",
                            step.name
                        ))
                    })?;
                let query = ctx.interpolate(raw_query);
                let (rows, bytes_transferred) = conn_cfg
                    .run_with_auth_retry(pm, |mut client, _tok| {
                        let query = query.clone();
                        async move {
                            let info = client
                                .execute(query, None)
                                .await
                                .map_err(classify_arrow_error)?;
                            collect_flight_info_rows(&mut client, info, max_bytes, max_rows).await
                        }
                    })
                    .await?;
                let row_count = rows.len();
                Ok(ProtocolResponse {
                    status_code: 0,
                    latency_ms: start.elapsed().as_millis() as u64,
                    headers: HashMap::new(),
                    body_json: Some(json!({
                        "row_count": row_count,
                        "rows_read": row_count,
                        "rows_written": 0,
                        "bytes_transferred": bytes_transferred,
                        "rows": rows,
                    })),
                    body_text: None,
                    meta: json!({
                        "operation": "query",
                        "rows_read": row_count,
                        "rows_written": 0,
                        "bytes_transferred": bytes_transferred,
                    }),
                    body_bytes: None,
                })
            }
            "update" => {
                let raw_query = step
                    .query
                    .as_deref()
                    .or_else(|| step.body.as_ref().and_then(|v| v.as_str()))
                    .ok_or_else(|| {
                        ConnectorError::config(format!(
                            "Arrow Flight 'update' step '{}' requires 'query'",
                            step.name
                        ))
                    })?;
                let query = ctx.interpolate(raw_query);
                let affected = conn_cfg
                    .run_with_auth_retry(pm, |mut client, _tok| {
                        let query = query.clone();
                        async move {
                            client
                                .execute_update(query, None)
                                .await
                                .map_err(classify_arrow_error)
                        }
                    })
                    .await?;
                let rows_written = affected.max(0) as u64;
                Ok(ProtocolResponse {
                    status_code: 0,
                    latency_ms: start.elapsed().as_millis() as u64,
                    headers: HashMap::new(),
                    body_json: Some(json!({
                        "row_count": 0,
                        "rows_read": 0,
                        "rows_written": rows_written,
                        "rows_affected": affected,
                        "bytes_transferred": 0,
                        "rows": [],
                    })),
                    body_text: None,
                    meta: json!({
                        "operation": "update",
                        "rows_read": 0,
                        "rows_written": rows_written,
                        "rows_affected": affected,
                        "bytes_transferred": 0,
                    }),
                    body_bytes: None,
                })
            }
            "ingest" => {
                let table = flight_cfg
                    .and_then(|f| f.table.as_deref())
                    .map(|t| ctx.interpolate(t))
                    .ok_or_else(|| {
                        ConnectorError::config(format!(
                            "Arrow Flight 'ingest' step '{}' requires 'flight.table'",
                            step.name
                        ))
                    })?;
                let catalog = flight_cfg
                    .and_then(|f| f.catalog.as_deref())
                    .map(|v| ctx.interpolate(v));
                let schema_name = flight_cfg
                    .and_then(|f| f.schema.as_deref())
                    .map(|v| ctx.interpolate(v));
                let (if_exists, if_not_exists) =
                    parse_table_mode(flight_cfg.and_then(|f| f.mode.as_deref()))?;
                let write_rows = load_write_rows(step, flight_cfg, ctx)?;
                let (_schema, batches) = build_record_batches(&write_rows, batch_size)
                    .map_err(|e| ConnectorError::config(e.to_string()))?;
                let total_bytes: u64 = batches
                    .iter()
                    .map(|b| b.get_array_memory_size() as u64)
                    .sum();
                let input_rows = write_rows.len() as u64;
                let cmd = CommandStatementIngest {
                    table_definition_options: Some(TableDefinitionOptions {
                        if_not_exist: if_not_exists as i32,
                        if_exists: if_exists as i32,
                    }),
                    table,
                    schema: schema_name,
                    catalog,
                    temporary: false,
                    transaction_id: None,
                    options: HashMap::new(),
                };
                let affected = conn_cfg
                    .run_with_auth_retry(pm, |mut client, _tok| {
                        let cmd = cmd.clone();
                        let batches = batches.clone();
                        async move {
                            let batch_stream = stream::iter(batches.into_iter().map(Ok));
                            client
                                .execute_ingest(cmd, batch_stream)
                                .await
                                .map_err(classify_arrow_error)
                        }
                    })
                    .await?;
                let rows_written = if affected >= 0 {
                    affected as u64
                } else {
                    input_rows
                };
                Ok(ProtocolResponse {
                    status_code: 0,
                    latency_ms: start.elapsed().as_millis() as u64,
                    headers: HashMap::new(),
                    body_json: Some(json!({
                        "row_count": 0,
                        "rows_read": 0,
                        "rows_written": rows_written,
                        "rows_affected": affected,
                        "bytes_transferred": total_bytes,
                        "rows": [],
                    })),
                    body_text: None,
                    meta: json!({
                        "operation": "ingest",
                        "rows_read": 0,
                        "rows_written": rows_written,
                        "bytes_transferred": total_bytes,
                    }),
                    body_bytes: None,
                })
            }
            "do_get" => {
                let explicit_ticket = flight_cfg
                    .and_then(|f| f.ticket.as_deref())
                    .map(|t| decode_ticket(&ctx.interpolate(t)));
                let path_segments = flight_cfg.and_then(|f| f.path.clone()).map(|segs| {
                    segs.into_iter()
                        .map(|s| ctx.interpolate(&s))
                        .collect::<Vec<_>>()
                });
                let channel_for_info = conn_cfg.channel.clone();
                let headers_for_info = conn_cfg.headers.clone();
                let (rows, bytes_transferred) = conn_cfg
                    .run_with_auth_retry(pm, |mut client, bearer| {
                        let explicit_ticket = explicit_ticket.clone();
                        let path_segments = path_segments.clone();
                        let channel_for_info = channel_for_info.clone();
                        let headers_for_info = headers_for_info.clone();
                        async move {
                            let info = if let Some(ticket) = explicit_ticket {
                                FlightInfo::new().with_endpoint(
                                    arrow_flight::FlightEndpoint::new().with_ticket(ticket),
                                )
                            } else if let Some(path) = path_segments {
                                let mut raw_client = FlightServiceClient::new(channel_for_info);
                                let mut req = tonic::Request::new(FlightDescriptor::new_path(path));
                                attach_flight_metadata(
                                    req.metadata_mut(),
                                    &headers_for_info,
                                    bearer.as_deref(),
                                );
                                raw_client
                                    .get_flight_info(req)
                                    .await
                                    .map_err(classify_flight_status)?
                                    .into_inner()
                            } else {
                                return Err(ConnectorError::config(
                                    "Arrow Flight 'do_get' requires 'flight.ticket' or 'flight.path'",
                                ));
                            };
                            collect_flight_info_rows(&mut client, info, max_bytes, max_rows).await
                        }
                    })
                    .await?;
                let row_count = rows.len();
                Ok(ProtocolResponse {
                    status_code: 0,
                    latency_ms: start.elapsed().as_millis() as u64,
                    headers: HashMap::new(),
                    body_json: Some(json!({
                        "row_count": row_count,
                        "rows_read": row_count,
                        "rows_written": 0,
                        "bytes_transferred": bytes_transferred,
                        "rows": rows,
                    })),
                    body_text: None,
                    meta: json!({
                        "operation": "do_get",
                        "rows_read": row_count,
                        "rows_written": 0,
                        "bytes_transferred": bytes_transferred,
                    }),
                    body_bytes: None,
                })
            }
            "do_put" => {
                let path_segments = flight_cfg
                    .and_then(|f| f.path.clone())
                    .map(|segs| {
                        segs.into_iter()
                            .map(|s| ctx.interpolate(&s))
                            .collect::<Vec<_>>()
                    })
                    .ok_or_else(|| {
                        ConnectorError::config(format!(
                            "Arrow Flight 'do_put' step '{}' requires 'flight.path'",
                            step.name
                        ))
                    })?;
                let write_rows = load_write_rows(step, flight_cfg, ctx)?;
                let (schema, batches) = build_record_batches(&write_rows, batch_size)
                    .map_err(|e| ConnectorError::config(e.to_string()))?;
                let total_bytes: u64 = batches
                    .iter()
                    .map(|b| b.get_array_memory_size() as u64)
                    .sum();
                let rows_written = write_rows.len() as u64;

                let (_sql_client, bearer) = conn_cfg.sql_client(pm).await?;
                let mut raw_client = FlightServiceClient::new(conn_cfg.channel.clone());
                let descriptor = FlightDescriptor::new_path(path_segments);
                let encoded_data: Vec<arrow_flight::FlightData> = FlightDataEncoderBuilder::new()
                    .with_schema(schema)
                    .with_flight_descriptor(Some(descriptor))
                    .build(stream::iter(batches.into_iter().map(Ok)))
                    .try_collect()
                    .await
                    .map_err(|e| {
                        ConnectorError::config(format!(
                            "Failed to encode Arrow Flight DoPut batch: {e}"
                        ))
                    })?;
                let mut req = tonic::Request::new(stream::iter(encoded_data));
                attach_flight_metadata(req.metadata_mut(), &conn_cfg.headers, bearer.as_deref());
                let resp = raw_client
                    .do_put(req)
                    .await
                    .map_err(classify_flight_status)?;
                let put_results: Vec<_> = resp
                    .into_inner()
                    .try_collect()
                    .await
                    .map_err(classify_flight_status)?;
                Ok(ProtocolResponse {
                    status_code: 0,
                    latency_ms: start.elapsed().as_millis() as u64,
                    headers: HashMap::new(),
                    body_json: Some(json!({
                        "row_count": 0,
                        "rows_read": 0,
                        "rows_written": rows_written,
                        "put_acks": put_results.len(),
                        "bytes_transferred": total_bytes,
                        "rows": [],
                    })),
                    body_text: None,
                    meta: json!({
                        "operation": "do_put",
                        "rows_read": 0,
                        "rows_written": rows_written,
                        "bytes_transferred": total_bytes,
                    }),
                    body_bytes: None,
                })
            }
            "sql_info" => {
                let (rows, bytes_transferred) = conn_cfg
                    .run_with_auth_retry(pm, |mut client, _tok| async move {
                        let info = client
                            .get_sql_info(vec![])
                            .await
                            .map_err(classify_arrow_error)?;
                        collect_flight_info_rows(&mut client, info, max_bytes, max_rows).await
                    })
                    .await?;
                let row_count = rows.len();
                Ok(ProtocolResponse {
                    status_code: 0,
                    latency_ms: start.elapsed().as_millis() as u64,
                    headers: HashMap::new(),
                    body_json: Some(json!({
                        "row_count": row_count,
                        "rows_read": row_count,
                        "rows_written": 0,
                        "bytes_transferred": bytes_transferred,
                        "rows": rows,
                    })),
                    body_text: None,
                    meta: json!({
                        "operation": "sql_info",
                        "rows_read": row_count,
                        "rows_written": 0,
                        "bytes_transferred": bytes_transferred,
                    }),
                    body_bytes: None,
                })
            }
            other => Err(ConnectorError::config(format!(
                "Unsupported Arrow Flight operation '{other}': expected 'query', 'update', 'ingest', 'do_get', 'do_put', 'sql_info', or 'noop'"
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimal_formatting_is_exact() {
        assert_eq!(insert_decimal_point("1234500".into(), 4), "123.4500");
        assert_eq!(insert_decimal_point("-42".into(), 4), "-0.0042");
        assert_eq!(insert_decimal_point("0".into(), 2), "0.00");
        assert_eq!(insert_decimal_point("-0".into(), 2), "0.00");
        assert_eq!(insert_decimal_point("999".into(), 0), "999");
        assert_eq!(insert_decimal_point("5".into(), -3), "5000");
        let big = <Decimal256Type as ArrowPrimitiveType>::Native::from_string(
            "123456789012345678901234567890123456",
        )
        .unwrap();
        assert_eq!(
            insert_decimal_point(big.to_string(), 6),
            "123456789012345678901234567890.123456"
        );
    }

    #[test]
    fn lossless_float_special_values() {
        assert_eq!(float_to_json(f64::NAN), json!("NaN"));
        assert_eq!(float_to_json(f64::INFINITY), json!("Infinity"));
        assert_eq!(float_to_json(f64::NEG_INFINITY), json!("-Infinity"));
        assert_eq!(float_to_json(3.25), json!(3.25));
    }

    #[test]
    fn status_classification_matches_system_vs_business() {
        assert_eq!(
            classify_flight_status(Status::unavailable("down")).failure_class(),
            crate::engine::circuit_breaker::FailureClass::System
        );
        assert_eq!(
            classify_flight_status(Status::deadline_exceeded("slow")).failure_class(),
            crate::engine::circuit_breaker::FailureClass::System
        );
        assert_eq!(
            classify_flight_status(Status::invalid_argument("bad SQL")).failure_class(),
            crate::engine::circuit_breaker::FailureClass::Business
        );
        assert_eq!(
            classify_flight_status(Status::not_found("missing table")).failure_class(),
            crate::engine::circuit_breaker::FailureClass::Business
        );
    }
}
