use super::RunListFilter;
use crate::engine::state::{StepResult, StepStatus};
use anyhow::{Context, Result, anyhow};
use chrono::{DateTime, SecondsFormat, Utc};
use flate2::Compression;
use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use std::future::Future;
use std::io::{Read, Write};
use std::sync::OnceLock;

fn sql_runtime() -> &'static tokio::runtime::Runtime {
    static RT: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("atlasuri-sql")
            .enable_all()
            .build()
            .expect("failed to initialize atlasuri SQL runtime")
    })
}

pub(super) fn run_sync<F, T>(fut: F) -> Result<T>
where
    F: Future<Output = Result<T>> + Send + 'static,
    T: Send + 'static,
{
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    sql_runtime().spawn(async move {
        let res = fut.await;
        let _ = tx.send(res);
    });
    rx.recv()
        .map_err(|_| anyhow!("SQL runtime worker channel closed unexpectedly"))?
}

pub(super) async fn run_async<F, T>(fut: F) -> Result<T>
where
    F: Future<Output = Result<T>> + Send + 'static,
    T: Send + 'static,
{
    sql_runtime()
        .spawn(fut)
        .await
        .map_err(|e| anyhow!("SQL runtime task failed: {e}"))?
}

pub(super) fn fmt_ts(dt: DateTime<Utc>) -> String {
    dt.to_rfc3339_opts(SecondsFormat::Micros, true)
}

pub(super) fn parse_ts(s: &str) -> Result<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(s)
        .map(|dt| dt.with_timezone(&Utc))
        .with_context(|| format!("invalid RFC3339 timestamp '{s}'"))
}

pub(super) fn parse_opt_ts(s: Option<String>) -> Option<DateTime<Utc>> {
    s.as_deref()
        .and_then(|raw| DateTime::parse_from_rfc3339(raw).ok())
        .map(|dt| dt.with_timezone(&Utc))
}

pub(super) fn parse_optional_datetime(val: Option<&serde_json::Value>) -> Option<DateTime<Utc>> {
    val.and_then(|v| v.as_str())
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|dt| dt.with_timezone(&Utc))
}

pub(super) fn escape_like_prefix(prefix: &str) -> String {
    let mut out = String::with_capacity(prefix.len() + 2);
    for ch in prefix.chars() {
        match ch {
            '\\' | '%' | '_' => {
                out.push('\\');
                out.push(ch);
            }
            c => out.push(c),
        }
    }
    out.push('%');
    out
}

pub(super) fn normalize_state_fields(state_json: &str) -> (String, Option<String>) {
    match serde_json::from_str::<serde_json::Value>(state_json) {
        Ok(serde_json::Value::String(s)) => (s, None),
        Ok(serde_json::Value::Object(map)) => {
            if let Some(reason_val) = map.get("Failed") {
                let reason = reason_val
                    .as_str()
                    .map(ToOwned::to_owned)
                    .unwrap_or_else(|| reason_val.to_string());
                ("Failed".to_string(), Some(reason))
            } else if let Some((first_key, _)) = map.iter().next() {
                (first_key.clone(), None)
            } else {
                ("Unknown".to_string(), None)
            }
        }
        _ => ("Unknown".to_string(), None),
    }
}

pub(super) fn parse_profile_key_parts(key: &str) -> (String, String, String, String) {
    let rest = key.strip_prefix("profile:").unwrap_or(key);
    let mut parts = rest.splitn(3, ':');
    let env = parts.next().unwrap_or("default").to_string();
    let kind = parts.next().unwrap_or("unknown").to_string();
    let tail = parts.next().unwrap_or("");
    if kind == "variables"
        && let Some((scope, name)) = tail.split_once(':')
    {
        return (env, kind, scope.to_string(), name.to_string());
    }
    (env, kind, String::new(), tail.to_string())
}

pub(super) struct NormalizedFilters {
    pub(super) ns_exact: Option<String>,
    pub(super) ns_like: Option<String>,
    pub(super) state_mode: Option<StateFilterMode>,
    pub(super) env_lower: Option<String>,
    pub(super) test_case_id: Option<String>,
    pub(super) suite_run_id: Option<String>,
    pub(super) schedule_id: Option<String>,
    pub(super) limit: i64,
    pub(super) offset: i64,
}

pub(super) enum StateFilterMode {
    Active,
    ExactLower(String),
}

impl NormalizedFilters {
    pub(super) fn from_filter(filter: &RunListFilter) -> Self {
        let ns_trimmed = filter
            .namespace
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let ns_exact = ns_trimmed.map(ToOwned::to_owned);
        let ns_like = ns_trimmed.map(|s| escape_like_prefix(&format!("{s}/")));

        let state_mode = filter
            .state
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| {
                let lower = s.to_ascii_lowercase();
                if lower == "active" {
                    StateFilterMode::Active
                } else {
                    StateFilterMode::ExactLower(lower)
                }
            });

        let norm_opt = |v: &Option<String>| {
            v.as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned)
        };

        let limit = filter.limit.unwrap_or(50).clamp(1, 500) as i64;
        let offset = filter.offset.unwrap_or(0) as i64;

        Self {
            ns_exact,
            ns_like,
            state_mode,
            env_lower: norm_opt(&filter.env).map(|s| s.to_ascii_lowercase()),
            test_case_id: norm_opt(&filter.test_case_id),
            suite_run_id: norm_opt(&filter.suite_run_id),
            schedule_id: norm_opt(&filter.schedule_id),
            limit,
            offset,
        }
    }
}

pub(super) struct ParsedPlanMeta {
    pub(super) namespace: String,
    pub(super) env: String,
    pub(super) trace_mode: String,
    pub(super) virtual_users: i32,
    pub(super) submitted_at: Option<DateTime<Utc>>,
    pub(super) replayed_from_run_id: Option<String>,
    pub(super) test_case_id: Option<String>,
    pub(super) test_case_version: Option<i32>,
    pub(super) suite_run_id: Option<String>,
    pub(super) schedule_id: Option<String>,
}

impl ParsedPlanMeta {
    pub(super) fn from_plan_json(plan_json: &str) -> Self {
        let val: serde_json::Value =
            serde_json::from_str(plan_json).unwrap_or(serde_json::Value::Null);
        let namespace = val
            .get("namespace")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let env = val
            .pointer("/config/env")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("default")
            .to_string();
        let trace_mode = val
            .pointer("/config/trace_mode")
            .and_then(|v| v.as_str())
            .unwrap_or("full")
            .to_string();
        let virtual_users = val
            .pointer("/config/virtual_users")
            .and_then(|v| v.as_i64())
            .and_then(|n| i32::try_from(n).ok())
            .unwrap_or(1);
        let submitted_at = parse_optional_datetime(val.pointer("/metadata/submitted_at"));
        let replayed_from_run_id = val
            .pointer("/metadata/replayed_from_run_id")
            .and_then(|v| v.as_str())
            .map(ToOwned::to_owned);
        let test_case_id = val
            .pointer("/metadata/test_case_id")
            .and_then(|v| v.as_str())
            .map(ToOwned::to_owned);
        let test_case_version = val
            .pointer("/metadata/test_case_version")
            .and_then(|v| v.as_i64())
            .and_then(|n| i32::try_from(n).ok());
        let suite_run_id = val
            .pointer("/metadata/suite_run_id")
            .and_then(|v| v.as_str())
            .map(ToOwned::to_owned);
        let schedule_id = val
            .pointer("/metadata/schedule_id")
            .and_then(|v| v.as_str())
            .map(ToOwned::to_owned);

        Self {
            namespace,
            env,
            trace_mode,
            virtual_users,
            submitted_at,
            replayed_from_run_id,
            test_case_id,
            test_case_version,
            suite_run_id,
            schedule_id,
        }
    }
}

pub(super) struct ParsedStepTraceFields {
    pub(super) iteration: i64,
    pub(super) task_id: String,
    pub(super) step_name: String,
    pub(super) retry_attempt: i32,
    pub(super) status: String,
    pub(super) latency_ms: i64,
    pub(super) executed_at: DateTime<Utc>,
}

impl ParsedStepTraceFields {
    pub(super) fn from_value(value: &str) -> Self {
        if let Ok(sr) = serde_json::from_str::<StepResult>(value) {
            let status = match sr.status {
                StepStatus::Skipped(_) => "Skipped".to_string(),
                StepStatus::Success => "Success".to_string(),
                StepStatus::Failed(_) => "Failed".to_string(),
            };
            return Self {
                iteration: i64::try_from(sr.iteration).unwrap_or(i64::MAX),
                task_id: sr.task_id,
                step_name: sr.step_name,
                retry_attempt: i32::try_from(sr.retry_attempt).unwrap_or(i32::MAX),
                status,
                latency_ms: i64::try_from(sr.latency_ms).unwrap_or(i64::MAX),
                executed_at: sr.executed_at,
            };
        }
        Self {
            iteration: 0,
            task_id: String::new(),
            step_name: String::new(),
            retry_attempt: 1,
            status: "Context".to_string(),
            latency_ms: 0,
            executed_at: Utc::now(),
        }
    }
}

pub(super) fn gzip_compress(bytes: &[u8]) -> Result<Vec<u8>> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(bytes)?;
    Ok(encoder.finish()?)
}

pub(super) fn gzip_decompress(bytes: &[u8]) -> Result<Vec<u8>> {
    let mut decoder = GzDecoder::new(bytes);
    let mut out = Vec::new();
    decoder.read_to_end(&mut out)?;
    Ok(out)
}
