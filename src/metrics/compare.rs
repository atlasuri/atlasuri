use crate::engine::config::LiveStatsInterval;
use crate::engine::context::redact_map;
use crate::engine::state::{
    ExecutionPlan, ResourceUsageStats, RunOperationalStats, RunState, StepResult, VuStats,
};
use crate::engine::storage::{RunListFilter, SqlStore};
use crate::metrics::ai_provider::{AiProviderMode, EffectiveAiProviderConfig, invoke_llm_chat};
use crate::metrics::{RunSummary, build_live_summary_from_store, summarize_results_with_meta};
use crate::testcases::models::{SuiteRunMember, SuiteRunRecord, TestCaseError};
use crate::testcases::store::SledTestCaseStore;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Write as _;

/// Supported target kinds for standardized comparison reports.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ComparisonKind {
    Run,
    TestCase,
    Suite,
}

impl ComparisonKind {
    #[must_use]
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Run => "run",
            Self::TestCase => "test_case",
            Self::Suite => "suite",
        }
    }

    pub fn parse(raw: &str) -> std::result::Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "run" | "runs" => Ok(Self::Run),
            "test_case" | "testcase" | "test_cases" | "testcases" => Ok(Self::TestCase),
            "suite" | "suite_run" | "suites" => Ok(Self::Suite),
            other => Err(format!(
                "invalid comparison kind '{other}': expected 'run', 'test_case', or 'suite'"
            )),
        }
    }
}

/// Configurable regression/improvement thresholds for classifying metric deltas.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub struct ComparisonThresholds {
    pub p95_regression_pct: f64,
    pub p99_regression_pct: f64,
    pub throughput_regression_pct: f64,
    pub latency_improvement_pct: f64,
    pub throughput_improvement_pct: f64,
    pub error_rate_regression_abs: f64,
}

impl Default for ComparisonThresholds {
    fn default() -> Self {
        Self {
            p95_regression_pct: 20.0,
            p99_regression_pct: 25.0,
            throughput_regression_pct: 15.0,
            latency_improvement_pct: 10.0,
            throughput_improvement_pct: 15.0,
            error_rate_regression_abs: 0.01,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum MetricClassification {
    Improved,
    Regressed,
    Unchanged,
    Neutral,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct MetricDelta {
    pub key: String,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unit: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub left: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub right: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delta: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub percent_change: Option<f64>,
    pub classification: MetricClassification,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ComparisonTargetMeta {
    pub kind: ComparisonKind,
    pub target_id: String,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub test_case_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub test_case_version: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suite_run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env: Option<String>,
    pub state: String,
    #[serde(default)]
    pub is_live: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ConfigDiffEntry {
    pub field: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub left: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub right: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CustomMetricDimensionDiff {
    pub dimensions: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub left_value: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub right_value: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delta: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub percent_change: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CustomMetricDiff {
    pub name: String,
    pub is_boolean: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub left_value: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub right_value: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delta: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub percent_change: Option<f64>,
    pub classification: MetricClassification,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub by_dimension: Vec<CustomMetricDimensionDiff>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct BusinessRuleDiff {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub left_passed: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub right_passed: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub left_actual: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub right_actual: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub threshold: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operator: Option<String>,
    pub classification: MetricClassification,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct VuComparisonSummary {
    pub left_total: usize,
    pub right_total: usize,
    pub left_failed: usize,
    pub right_failed: usize,
    pub left_stopped: usize,
    pub right_stopped: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub left_avg_latency_ms: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub right_avg_latency_ms: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SuiteMemberComparison {
    pub test_case_id: String,
    pub namespace: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub left_version: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub right_version: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub left_run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub right_run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub left_state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub right_state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub left_p95_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub right_p95_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub left_error_rate: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub right_error_rate: Option<f64>,
    pub status: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ComparisonInference {
    pub category: String,
    pub severity: String,
    pub title: String,
    pub detail: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub evidence: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AiNarrativeSummary {
    pub status: String,
    pub provider_mode: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    pub narrative: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fallback_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latency_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct AdaptiveLoadComparison {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub left: Option<crate::engine::adaptive_controller::AdaptiveLoadSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub right: Option<crate::engine::adaptive_controller::AdaptiveLoadSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub breakpoint_vus_delta: Option<MetricDelta>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peak_healthy_vus_delta: Option<MetricDelta>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peak_achieved_rps_delta: Option<MetricDelta>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RunComparisonReport {
    pub kind: ComparisonKind,
    pub generated_at: DateTime<Utc>,
    pub overall_verdict: String,
    pub left: ComparisonTargetMeta,
    pub right: ComparisonTargetMeta,
    pub thresholds: ComparisonThresholds,
    pub headline_metrics: Vec<MetricDelta>,
    pub latency_metrics: Vec<MetricDelta>,
    pub resource_metrics: Vec<MetricDelta>,
    pub vu_comparison: VuComparisonSummary,
    #[serde(default)]
    pub config_diffs: Vec<ConfigDiffEntry>,
    #[serde(default)]
    pub custom_metrics: Vec<CustomMetricDiff>,
    #[serde(default)]
    pub business_rules: Vec<BusinessRuleDiff>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub suite_members: Vec<SuiteMemberComparison>,
    #[serde(default)]
    pub warnings: Vec<String>,
    #[serde(default)]
    pub inferences: Vec<ComparisonInference>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub adaptive_load: Option<AdaptiveLoadComparison>,
    pub ai_summary: AiNarrativeSummary,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CompareRequest {
    pub kind: String,
    pub left_id: String,
    pub right_id: String,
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
    pub thresholds: Option<ComparisonThresholds>,
}

#[derive(Debug, thiserror::Error)]
pub enum CompareError {
    #[error("{0}")]
    BadRequest(String),
    #[error("{0}")]
    NotFound(String),
    #[error("{0}")]
    Internal(String),
}

struct LoadedSide {
    meta: ComparisonTargetMeta,
    summary: RunSummary,
    plan: Option<ExecutionPlan>,
}

fn is_active_state_str(raw_state: &str) -> bool {
    let trimmed = raw_state.trim().trim_matches('"');
    matches!(
        trimmed,
        "Submitted" | "Compiling" | "Pending" | "Queued" | "Running"
    )
}

fn parse_state_label(raw: Option<String>) -> String {
    let Some(s) = raw else {
        return "Unknown".to_string();
    };
    if let Ok(parsed) = serde_json::from_str::<RunState>(&s) {
        match parsed {
            RunState::Submitted => "Submitted".to_string(),
            RunState::Compiling => "Compiling".to_string(),
            RunState::Pending => "Pending".to_string(),
            RunState::Queued => "Queued".to_string(),
            RunState::Running => "Running".to_string(),
            RunState::Completed => "Completed".to_string(),
            RunState::Cancelled => "Cancelled".to_string(),
            RunState::Failed(msg) => format!("Failed: {msg}"),
        }
    } else {
        s.trim().trim_matches('"').to_string()
    }
}

async fn load_run_summary_and_plan(
    store: &SqlStore,
    run_id: &str,
) -> std::result::Result<(RunSummary, Option<ExecutionPlan>, String, bool), CompareError> {
    let plan_raw = store
        .get_run(run_id)
        .map_err(|e| CompareError::Internal(e.to_string()))?
        .ok_or_else(|| CompareError::NotFound(format!("Run '{run_id}' not found")))?;
    let plan: Option<ExecutionPlan> = serde_json::from_str(&plan_raw).ok();

    let state_raw = store
        .get_run_state(run_id)
        .map_err(|e| CompareError::Internal(e.to_string()))?;
    let state_label = parse_state_label(state_raw);
    let is_active = is_active_state_str(&state_label);

    if is_active {
        let interval = LiveStatsInterval::from_env().unwrap_or_default();
        if let Ok(Some(live_summary)) =
            build_live_summary_from_store(store, run_id, interval, Utc::now()).await
        {
            return Ok((live_summary, plan, state_label, true));
        }
    }

    if let Ok(Some(raw_summary)) = store.get_run_summary(run_id)
        && let Ok(summary) = serde_json::from_str::<RunSummary>(&raw_summary)
    {
        let live_flag = summary.is_live || is_active;
        return Ok((summary, plan, state_label, live_flag));
    }

    let meta_opt: Option<RunOperationalStats> = store
        .get_run_meta(run_id)
        .ok()
        .flatten()
        .and_then(|raw| serde_json::from_str(&raw).ok());
    let raw_results = store
        .get_run_results(run_id)
        .map_err(|e| CompareError::Internal(e.to_string()))?;
    let parsed: Vec<StepResult> = raw_results
        .into_iter()
        .filter_map(|r| serde_json::from_str(&r).ok())
        .collect();
    let summary = summarize_results_with_meta(&parsed, meta_opt.as_ref());
    Ok((summary, plan, state_label, is_active))
}

async fn load_single_run_side(
    store: &SqlStore,
    run_id: &str,
    side_warnings: &mut Vec<String>,
    side_name: &str,
) -> std::result::Result<LoadedSide, CompareError> {
    let (summary, plan, state_label, is_live) = load_run_summary_and_plan(store, run_id).await?;
    if is_live {
        side_warnings.push(format!(
            "{side_name} target run '{}' is active ({state_label}); metrics reflect a live snapshot.",
            run_id
        ));
    }
    let meta = ComparisonTargetMeta {
        kind: ComparisonKind::Run,
        target_id: run_id.to_string(),
        label: format!(
            "{} ({})",
            plan.as_ref().map(|p| p.namespace.as_str()).unwrap_or("run"),
            &run_id[..run_id.len().min(8)]
        ),
        resolved_run_id: Some(run_id.to_string()),
        test_case_id: plan.as_ref().and_then(|p| p.metadata.test_case_id.clone()),
        test_case_version: plan.as_ref().and_then(|p| p.metadata.test_case_version),
        suite_run_id: plan.as_ref().and_then(|p| p.metadata.suite_run_id.clone()),
        namespace: plan.as_ref().map(|p| p.namespace.clone()),
        env: plan.as_ref().map(|p| p.config.env.clone()),
        state: state_label,
        is_live,
        started_at: summary.started_at,
        completed_at: summary.completed_at,
    };
    Ok(LoadedSide {
        meta,
        summary,
        plan,
    })
}

fn parse_test_case_target(
    raw_id: &str,
    explicit_version: Option<u32>,
) -> std::result::Result<(String, Option<u32>), CompareError> {
    let trimmed = raw_id.trim();
    if trimmed.is_empty() {
        return Err(CompareError::BadRequest(
            "test_case target ID must not be empty".to_string(),
        ));
    }
    if let Some((base, ver_raw)) = trimmed.rsplit_once('@') {
        let ver_trimmed = ver_raw.trim().trim_start_matches(['v', 'V']);
        let parsed_ver = ver_trimmed.parse::<u32>().map_err(|_| {
            CompareError::BadRequest(format!(
                "invalid test case version suffix '@{ver_raw}' on '{trimmed}'"
            ))
        })?;
        if parsed_ver == 0 {
            return Err(CompareError::BadRequest(
                "test case version must be >= 1".to_string(),
            ));
        }
        if let Some(ev) = explicit_version
            && ev != parsed_ver
        {
            return Err(CompareError::BadRequest(format!(
                "conflicting test case versions for '{base}': suffix @{parsed_ver} vs explicit version {ev}"
            )));
        }
        return Ok((base.trim().to_string(), Some(parsed_ver)));
    }
    if let Some(ev) = explicit_version
        && ev == 0
    {
        return Err(CompareError::BadRequest(
            "test case version must be >= 1".to_string(),
        ));
    }
    Ok((trimmed.to_string(), explicit_version))
}

async fn load_test_case_side(
    store: &SqlStore,
    testcases: &SledTestCaseStore,
    raw_id: &str,
    explicit_version: Option<u32>,
    explicit_run_id: Option<&str>,
    side_name: &str,
    warnings: &mut Vec<String>,
) -> std::result::Result<LoadedSide, CompareError> {
    let (tc_id, target_version) = parse_test_case_target(raw_id, explicit_version)?;
    let tc = testcases.get_test_case(&tc_id).map_err(|e| match e {
        TestCaseError::NotFound(m) => CompareError::NotFound(m),
        other => CompareError::Internal(other.to_string()),
    })?;
    if let Some(ver) = target_version {
        testcases
            .get_test_case_version(&tc_id, ver)
            .map_err(|e| match e {
                TestCaseError::NotFound(m) => CompareError::NotFound(m),
                other => CompareError::Internal(other.to_string()),
            })?;
    }

    let resolved_run_id = if let Some(override_rid) = explicit_run_id {
        let (_, plan, _, _) = load_run_summary_and_plan(store, override_rid).await?;
        let belongs = plan
            .as_ref()
            .and_then(|p| p.metadata.test_case_id.as_deref())
            == Some(tc_id.as_str());
        if !belongs {
            return Err(CompareError::BadRequest(format!(
                "Run '{override_rid}' does not belong to test case '{tc_id}'"
            )));
        }
        if let Some(ver) = target_version
            && plan.as_ref().and_then(|p| p.metadata.test_case_version) != Some(ver)
        {
            return Err(CompareError::BadRequest(format!(
                "Run '{override_rid}' belongs to another version of test case '{tc_id}', expected v{ver}"
            )));
        }
        override_rid.to_string()
    } else {
        let page = store
            .list_runs_paginated(&RunListFilter {
                test_case_id: Some(tc_id.clone()),
                limit: Some(200),
                ..Default::default()
            })
            .map_err(|e| CompareError::Internal(e.to_string()))?;

        let matching: Vec<_> = page
            .items
            .into_iter()
            .filter(|item| target_version.is_none_or(|ver| item.test_case_version == Some(ver)))
            .collect();

        if let Some(terminal) = matching
            .iter()
            .find(|item| item.state.as_str().is_none_or(|s| !is_active_state_str(s)))
        {
            terminal.run_id.clone()
        } else if let Some(active) = matching.first() {
            active.run_id.clone()
        } else {
            let ver_label = target_version.map(|v| format!(" v{v}")).unwrap_or_default();
            return Err(CompareError::NotFound(format!(
                "No executed runs found for test case '{tc_id}'{ver_label}"
            )));
        }
    };

    let mut side = load_single_run_side(store, &resolved_run_id, warnings, side_name).await?;
    let ver_resolved = target_version
        .or(side.meta.test_case_version)
        .unwrap_or(tc.version);
    side.meta.kind = ComparisonKind::TestCase;
    side.meta.target_id = tc_id.clone();
    side.meta.test_case_id = Some(tc_id);
    side.meta.test_case_version = Some(ver_resolved);
    side.meta.label = format!("{} v{}", tc.name, ver_resolved);
    Ok(side)
}

async fn load_suite_side(
    store: &SqlStore,
    testcases: &SledTestCaseStore,
    suite_run_id: &str,
    side_name: &str,
    warnings: &mut Vec<String>,
) -> std::result::Result<
    (
        LoadedSide,
        SuiteRunRecord,
        HashMap<String, (SuiteRunMember, Option<RunSummary>)>,
    ),
    CompareError,
> {
    let suite_run = testcases.get_suite_run(suite_run_id).map_err(|e| match e {
        TestCaseError::NotFound(m) => CompareError::NotFound(m),
        other => CompareError::Internal(other.to_string()),
    })?;
    let state_str = suite_run.state.as_str().to_string();
    let is_live = state_str == "running";
    if is_live {
        warnings.push(format!(
            "{side_name} suite run '{suite_run_id}' is currently running; aggregate metrics may still change."
        ));
    }

    let mut member_summaries: Vec<RunSummary> = Vec::new();
    let mut member_map: HashMap<String, (SuiteRunMember, Option<RunSummary>)> = HashMap::new();
    for m in &suite_run.members {
        let sum = if let Some(ref rid) = m.run_id {
            match load_run_summary_and_plan(store, rid).await {
                Ok((s, _, _, _)) => Some(s),
                Err(_) => None,
            }
        } else {
            None
        };
        if let Some(ref s) = sum {
            member_summaries.push(s.clone());
        }
        member_map.insert(m.test_case_id.clone(), (m.clone(), sum));
    }

    let agg = aggregate_suite_summaries(&suite_run, &member_summaries);
    let meta = ComparisonTargetMeta {
        kind: ComparisonKind::Suite,
        target_id: suite_run.suite_run_id.clone(),
        label: format!(
            "{} ({})",
            suite_run.suite_name,
            &suite_run.suite_run_id[..suite_run.suite_run_id.len().min(8)]
        ),
        resolved_run_id: None,
        test_case_id: None,
        test_case_version: None,
        suite_run_id: Some(suite_run.suite_run_id.clone()),
        namespace: Some(suite_run.suite_name.clone()),
        env: suite_run.env.clone(),
        state: state_str,
        is_live,
        started_at: Some(suite_run.started_at),
        completed_at: suite_run.completed_at,
    };

    Ok((
        LoadedSide {
            meta,
            summary: agg,
            plan: None,
        },
        suite_run,
        member_map,
    ))
}

fn aggregate_suite_summaries(suite_run: &SuiteRunRecord, members: &[RunSummary]) -> RunSummary {
    let mut total_steps = 0usize;
    let mut skipped_steps = 0usize;
    let mut passed_steps = 0usize;
    let mut failed_steps = 0usize;
    let mut unrecovered_failures = 0usize;
    let mut min_latency: Option<u64> = None;
    let mut max_latency = 0u64;
    let mut weighted_avg_num = 0.0f64;
    let mut weighted_p50_num = 0.0f64;
    let mut weighted_p95_num = 0.0f64;
    let mut weighted_p99_num = 0.0f64;
    let mut weight_sum = 0.0f64;
    let mut vu_stats: Vec<VuStats> = Vec::new();
    let mut business_rules = Vec::new();
    let mut failure_agg = crate::metrics::FailureGroupAggregator::default();

    let mut cpu_avg_sum = 0.0f64;
    let mut cpu_peak_max = 0.0f64;
    let mut rss_avg_sum = 0.0f64;
    let mut rss_peak_max = 0.0f64;
    let mut net_rx_sum = 0u64;
    let mut net_tx_sum = 0u64;
    let mut res_samples_total = 0u64;
    let mut res_count = 0usize;

    let mut custom_accum: BTreeMap<String, (bool, usize, f64, f64, f64)> = BTreeMap::new();

    for m in members {
        total_steps += m.total_steps;
        skipped_steps += m.skipped_steps;
        passed_steps += m.passed_steps;
        failed_steps += m.failed_steps;
        unrecovered_failures += m.unrecovered_failures;
        if m.total_steps > 0 {
            let w = m.total_steps as f64;
            min_latency = Some(match min_latency {
                Some(cur) => cur.min(m.min_latency_ms),
                None => m.min_latency_ms,
            });
            max_latency = max_latency.max(m.max_latency_ms);
            weighted_avg_num += m.avg_latency_ms * w;
            weighted_p50_num += (m.p50_latency_ms as f64) * w;
            weighted_p95_num += (m.p95_latency_ms as f64) * w;
            weighted_p99_num += (m.p99_latency_ms as f64) * w;
            weight_sum += w;
        }
        vu_stats.extend(m.vu_stats.clone());
        business_rules.extend(m.business_rules.clone());
        failure_agg.merge_groups(&m.failure_groups);
        if let Some(ref res) = m.resources {
            cpu_avg_sum += res.avg_cpu_pct;
            cpu_peak_max = cpu_peak_max.max(res.peak_cpu_pct);
            rss_avg_sum += res.avg_rss_mb;
            rss_peak_max = rss_peak_max.max(res.peak_rss_mb);
            net_rx_sum += res.net_rx_bytes;
            net_tx_sum += res.net_tx_bytes;
            res_samples_total += res.samples as u64;
            res_count += 1;
        }
        for cm in &m.custom_metrics {
            let entry = custom_accum.entry(cm.name.clone()).or_insert((
                cm.is_boolean,
                0,
                0.0,
                f64::INFINITY,
                f64::NEG_INFINITY,
            ));
            entry.1 += cm.count;
            entry.2 += cm.sum;
            entry.3 = entry.3.min(cm.min);
            entry.4 = entry.4.max(cm.max);
        }
    }

    let elapsed_ms = suite_run
        .completed_at
        .map(|end| {
            u64::try_from((end - suite_run.started_at).num_milliseconds().max(1)).unwrap_or(1)
        })
        .unwrap_or_else(|| {
            suite_run
                .members
                .iter()
                .filter_map(|m| m.elapsed_ms)
                .sum::<u64>()
                .max(1)
        });
    let error_rate = if total_steps > 0 {
        failed_steps as f64 / total_steps as f64
    } else if suite_run.total > 0 {
        suite_run.failed as f64 / suite_run.total as f64
    } else {
        0.0
    };
    let throughput = if total_steps > 0 {
        total_steps as f64 / (elapsed_ms as f64 / 1000.0)
    } else {
        0.0
    };

    let custom_metrics = custom_accum
        .into_iter()
        .map(|(name, (is_boolean, count, sum, min_v, max_v))| {
            let avg = if count > 0 { sum / count as f64 } else { 0.0 };
            crate::engine::state::CustomMetricSummary {
                name,
                is_boolean,
                count,
                sum,
                avg,
                rate: if is_boolean { Some(avg) } else { None },
                min: if min_v.is_finite() { min_v } else { 0.0 },
                max: if max_v.is_finite() { max_v } else { 0.0 },
                by_dimension: Vec::new(),
            }
        })
        .collect();

    RunSummary {
        total_steps,
        skipped_steps,
        skip_reasons: BTreeMap::new(),
        passed_steps,
        failed_steps,
        unrecovered_failures,
        error_rate,
        min_latency_ms: min_latency.unwrap_or(0),
        avg_latency_ms: if weight_sum > 0.0 {
            weighted_avg_num / weight_sum
        } else {
            0.0
        },
        p50_latency_ms: if weight_sum > 0.0 {
            (weighted_p50_num / weight_sum).round() as u64
        } else {
            0
        },
        p95_latency_ms: if weight_sum > 0.0 {
            (weighted_p95_num / weight_sum).round() as u64
        } else {
            0
        },
        p99_latency_ms: if weight_sum > 0.0 {
            (weighted_p99_num / weight_sum).round() as u64
        } else {
            0
        },
        max_latency_ms: max_latency,
        failures: Vec::new(),
        failure_groups: failure_agg.to_groups(),
        poll_diagnostics: Vec::new(),
        started_at: Some(suite_run.started_at),
        completed_at: suite_run.completed_at,
        elapsed_ms: Some(elapsed_ms),
        throughput_steps_per_sec: Some(throughput),
        resources: if res_count > 0 {
            Some(ResourceUsageStats {
                avg_cpu_pct: cpu_avg_sum / res_count as f64,
                peak_cpu_pct: cpu_peak_max,
                avg_rss_mb: rss_avg_sum / res_count as f64,
                peak_rss_mb: rss_peak_max,
                net_rx_bytes: net_rx_sum,
                net_tx_bytes: net_tx_sum,
                samples: usize::try_from(res_samples_total).unwrap_or(usize::MAX),
            })
        } else {
            None
        },
        vu_stats,
        custom_metrics,
        business_rules,
        replayed_from_run_id: None,
        resolved_global_variables: BTreeMap::new(),
        secret_variable_names: Vec::new(),
        step_traces_truncated: false,
        is_live: suite_run.state.as_str() == "running",
        snapshot_at: None,
        live_interval: None,
        rolling_throughput_steps_per_sec: None,
        progress: None,
        circuit_breaker: None,
        adaptive_load: None,
        rebalance: None,
    }
}

fn build_adaptive_load_comparison(
    left: &RunSummary,
    right: &RunSummary,
    thresholds: &ComparisonThresholds,
) -> Option<AdaptiveLoadComparison> {
    if left.adaptive_load.is_none() && right.adaptive_load.is_none() {
        return None;
    }
    let bp_delta = build_metric_delta(
        MetricDeltaSpec {
            key: "breakpoint_vus",
            label: "Breakpoint VUs",
            unit: Some("vus"),
            direction: Direction::HigherIsBetter,
            reg_pct: thresholds.throughput_regression_pct,
            imp_pct: thresholds.throughput_improvement_pct,
        },
        left.adaptive_load
            .as_ref()
            .and_then(|a| a.breakpoint_vus)
            .map(f64::from),
        right
            .adaptive_load
            .as_ref()
            .and_then(|a| a.breakpoint_vus)
            .map(f64::from),
    );
    let peak_vus_delta = build_metric_delta(
        MetricDeltaSpec {
            key: "peak_healthy_vus",
            label: "Peak Healthy VUs",
            unit: Some("vus"),
            direction: Direction::HigherIsBetter,
            reg_pct: thresholds.throughput_regression_pct,
            imp_pct: thresholds.throughput_improvement_pct,
        },
        left.adaptive_load
            .as_ref()
            .map(|a| f64::from(a.peak_healthy_vus)),
        right
            .adaptive_load
            .as_ref()
            .map(|a| f64::from(a.peak_healthy_vus)),
    );
    let peak_rps_delta = build_metric_delta(
        MetricDeltaSpec {
            key: "peak_achieved_rps",
            label: "Peak Achieved RPS",
            unit: Some("rps"),
            direction: Direction::HigherIsBetter,
            reg_pct: thresholds.throughput_regression_pct,
            imp_pct: thresholds.throughput_improvement_pct,
        },
        left.adaptive_load.as_ref().map(|a| a.peak_achieved_rps),
        right.adaptive_load.as_ref().map(|a| a.peak_achieved_rps),
    );
    Some(AdaptiveLoadComparison {
        left: left.adaptive_load.clone(),
        right: right.adaptive_load.clone(),
        breakpoint_vus_delta: Some(bp_delta),
        peak_healthy_vus_delta: Some(peak_vus_delta),
        peak_achieved_rps_delta: Some(peak_rps_delta),
    })
}

fn pct_change(left: Option<f64>, right: Option<f64>) -> Option<f64> {
    let (l, r) = (left?, right?);
    if !l.is_finite() || !r.is_finite() {
        return None;
    }
    if l.abs() <= f64::EPSILON {
        if r.abs() <= f64::EPSILON {
            Some(0.0)
        } else {
            None
        }
    } else {
        Some(((r - l) / l.abs()) * 100.0)
    }
}

#[derive(Clone, Copy)]
enum Direction {
    HigherIsBetter,
    LowerIsBetter,
    Neutral,
}

#[derive(Clone, Copy)]
struct MetricDeltaSpec<'a> {
    key: &'a str,
    label: &'a str,
    unit: Option<&'a str>,
    direction: Direction,
    reg_pct: f64,
    imp_pct: f64,
}

fn build_metric_delta(
    spec: MetricDeltaSpec<'_>,
    left: Option<f64>,
    right: Option<f64>,
) -> MetricDelta {
    let delta = match (left, right) {
        (Some(l), Some(r)) if l.is_finite() && r.is_finite() => Some(r - l),
        _ => None,
    };
    let pc = pct_change(left, right);
    let classification = match (spec.direction, delta, pc) {
        (Direction::Neutral, _, _) | (_, None, _) => MetricClassification::Neutral,
        (_, Some(d), _) if d.abs() <= 1e-9 => MetricClassification::Unchanged,
        (Direction::HigherIsBetter, Some(d), pct) => {
            if let Some(p) = pct {
                if p <= -spec.reg_pct {
                    MetricClassification::Regressed
                } else if p >= spec.imp_pct {
                    MetricClassification::Improved
                } else {
                    MetricClassification::Unchanged
                }
            } else if d > 0.0 {
                MetricClassification::Improved
            } else {
                MetricClassification::Regressed
            }
        }
        (Direction::LowerIsBetter, Some(d), pct) => {
            if let Some(p) = pct {
                if p >= spec.reg_pct {
                    MetricClassification::Regressed
                } else if p <= -spec.imp_pct {
                    MetricClassification::Improved
                } else {
                    MetricClassification::Unchanged
                }
            } else if d > 0.0 {
                MetricClassification::Regressed
            } else {
                MetricClassification::Improved
            }
        }
    };
    MetricDelta {
        key: spec.key.to_string(),
        label: spec.label.to_string(),
        unit: spec.unit.map(str::to_string),
        left,
        right,
        delta,
        percent_change: pc,
        classification,
    }
}

fn classify_error_rate_delta(
    left: f64,
    right: f64,
    thresholds: &ComparisonThresholds,
) -> MetricDelta {
    let delta = right - left;
    let classification = if delta.abs() <= 1e-9 {
        MetricClassification::Unchanged
    } else if delta >= thresholds.error_rate_regression_abs {
        MetricClassification::Regressed
    } else if delta <= -thresholds.error_rate_regression_abs {
        MetricClassification::Improved
    } else {
        MetricClassification::Unchanged
    };
    MetricDelta {
        key: "error_rate".to_string(),
        label: "Error Rate".to_string(),
        unit: Some("ratio".to_string()),
        left: Some(left),
        right: Some(right),
        delta: Some(delta),
        percent_change: pct_change(Some(left), Some(right)),
        classification,
    }
}

fn diff_plan_configs(
    left: Option<&ExecutionPlan>,
    right: Option<&ExecutionPlan>,
) -> Vec<ConfigDiffEntry> {
    let (Some(l), Some(r)) = (left, right) else {
        return Vec::new();
    };
    let mut diffs = Vec::new();
    let push_diff = |diffs: &mut Vec<ConfigDiffEntry>, field: &str, lv: String, rv: String| {
        if lv != rv {
            diffs.push(ConfigDiffEntry {
                field: field.to_string(),
                left: Some(lv),
                right: Some(rv),
            });
        }
    };

    push_diff(
        &mut diffs,
        "config.virtual_users",
        l.config.virtual_users.to_string(),
        r.config.virtual_users.to_string(),
    );
    push_diff(
        &mut diffs,
        "config.env",
        l.config.env.clone(),
        r.config.env.clone(),
    );
    push_diff(
        &mut diffs,
        "config.mock_strategy",
        l.config.mock_strategy.clone(),
        r.config.mock_strategy.clone(),
    );
    push_diff(
        &mut diffs,
        "config.trace_mode",
        l.config.trace_mode.clone(),
        r.config.trace_mode.clone(),
    );
    push_diff(
        &mut diffs,
        "config.duration",
        l.config
            .run_duration_ms
            .map(|ms| format!("{ms}ms"))
            .unwrap_or_else(|| "none".to_string()),
        r.config
            .run_duration_ms
            .map(|ms| format!("{ms}ms"))
            .unwrap_or_else(|| "none".to_string()),
    );
    push_diff(
        &mut diffs,
        "config.step_timeout",
        format!("{}ms", l.config.step_timeout_ms),
        format!("{}ms", r.config.step_timeout_ms),
    );
    push_diff(
        &mut diffs,
        "config.timeout",
        format!("{}ms", l.config.timeout_ms),
        format!("{}ms", r.config.timeout_ms),
    );
    push_diff(
        &mut diffs,
        "config.ramp_up",
        l.config
            .ramp_up
            .as_ref()
            .map(|ru| format!("{:?} ({}ms)", ru.strategy, ru.duration_ms))
            .unwrap_or_else(|| "none".to_string()),
        r.config
            .ramp_up
            .as_ref()
            .map(|ru| format!("{:?} ({}ms)", ru.strategy, ru.duration_ms))
            .unwrap_or_else(|| "none".to_string()),
    );

    let format_ds = |plan: &ExecutionPlan| -> String {
        if plan.data_sources.is_empty() {
            return "none".to_string();
        }
        plan.data_sources
            .iter()
            .map(|ds| {
                format!(
                    "{}:{}({})",
                    ds.name,
                    ds.source.as_deref().unwrap_or("unknown"),
                    ds.path.as_deref().unwrap_or("-")
                )
            })
            .collect::<Vec<_>>()
            .join(", ")
    };
    push_diff(&mut diffs, "data_sources", format_ds(l), format_ds(r));

    let extract_steps = |plan: &ExecutionPlan| -> BTreeMap<String, String> {
        let mut map = BTreeMap::new();
        for t in &plan.tasks {
            let sd = &t.step_definition;
            let proto = sd.protocol.as_deref().unwrap_or("-");
            let method = sd.method.as_deref().unwrap_or("-");
            let target = sd.endpoint.as_deref().or(sd.path.as_deref()).unwrap_or("-");
            let headers = sd
                .headers
                .as_ref()
                .map(|h| {
                    let redacted = redact_map(h);
                    let pairs: BTreeMap<_, _> = redacted.into_iter().collect();
                    pairs
                        .into_iter()
                        .map(|(k, v)| format!("{k}={v}"))
                        .collect::<Vec<_>>()
                        .join(",")
                })
                .unwrap_or_default();
            let desc = if headers.is_empty() {
                format!("{proto} {method} {target}")
            } else {
                format!("{proto} {method} {target} headers=[{headers}]")
            };
            map.insert(t.step_name.clone(), desc);
        }
        map
    };

    let l_steps = extract_steps(l);
    let r_steps = extract_steps(r);
    let all_step_names: BTreeSet<String> = l_steps.keys().chain(r_steps.keys()).cloned().collect();
    for step_name in all_step_names {
        let lv = l_steps
            .get(&step_name)
            .cloned()
            .unwrap_or_else(|| "<missing>".to_string());
        let rv = r_steps
            .get(&step_name)
            .cloned()
            .unwrap_or_else(|| "<missing>".to_string());
        if lv != rv {
            diffs.push(ConfigDiffEntry {
                field: format!("step.{step_name}"),
                left: Some(lv),
                right: Some(rv),
            });
        }
    }

    diffs
}

fn diff_custom_metrics(
    left: &RunSummary,
    right: &RunSummary,
    thresholds: &ComparisonThresholds,
) -> Vec<CustomMetricDiff> {
    let l_map: BTreeMap<String, _> = left
        .custom_metrics
        .iter()
        .map(|m| (m.name.clone(), m))
        .collect();
    let r_map: BTreeMap<String, _> = right
        .custom_metrics
        .iter()
        .map(|m| (m.name.clone(), m))
        .collect();
    let names: BTreeSet<String> = l_map.keys().chain(r_map.keys()).cloned().collect();
    let mut out = Vec::new();
    for name in names {
        let l = l_map.get(&name).copied();
        let r = r_map.get(&name).copied();
        let is_boolean = r.or(l).is_some_and(|m| m.is_boolean);
        let metric_val = |m: &crate::engine::state::CustomMetricSummary| -> f64 {
            if m.is_boolean {
                m.rate.unwrap_or(m.avg)
            } else {
                m.avg
            }
        };
        let lv = l.map(metric_val);
        let rv = r.map(metric_val);
        let delta = match (lv, rv) {
            (Some(a), Some(b)) => Some(b - a),
            _ => None,
        };
        let pc = pct_change(lv, rv);
        let classification = if is_boolean {
            match delta {
                Some(d) if d.abs() <= 1e-6 => MetricClassification::Unchanged,
                Some(d) if d <= -thresholds.error_rate_regression_abs => {
                    MetricClassification::Regressed
                }
                Some(d) if d >= thresholds.error_rate_regression_abs => {
                    MetricClassification::Improved
                }
                _ => MetricClassification::Neutral,
            }
        } else {
            MetricClassification::Neutral
        };

        let mut l_dims: BTreeMap<Vec<(String, String)>, f64> = BTreeMap::new();
        if let Some(lm) = l {
            for d in &lm.by_dimension {
                let k: Vec<(String, String)> = d
                    .dimensions
                    .iter()
                    .map(|(a, b)| (a.clone(), b.clone()))
                    .collect();
                let v = if is_boolean {
                    d.rate.unwrap_or(d.avg)
                } else {
                    d.avg
                };
                l_dims.insert(k, v);
            }
        }
        let mut r_dims: BTreeMap<Vec<(String, String)>, f64> = BTreeMap::new();
        if let Some(rm) = r {
            for d in &rm.by_dimension {
                let k: Vec<(String, String)> = d
                    .dimensions
                    .iter()
                    .map(|(a, b)| (a.clone(), b.clone()))
                    .collect();
                let v = if is_boolean {
                    d.rate.unwrap_or(d.avg)
                } else {
                    d.avg
                };
                r_dims.insert(k, v);
            }
        }
        let all_dim_keys: BTreeSet<Vec<(String, String)>> =
            l_dims.keys().chain(r_dims.keys()).cloned().collect();
        let mut by_dimension = Vec::new();
        for dk in all_dim_keys {
            let dims_map: BTreeMap<String, String> = dk.iter().cloned().collect();
            let ldv = l_dims.get(&dk).copied();
            let rdv = r_dims.get(&dk).copied();
            by_dimension.push(CustomMetricDimensionDiff {
                dimensions: dims_map,
                left_value: ldv,
                right_value: rdv,
                delta: match (ldv, rdv) {
                    (Some(a), Some(b)) => Some(b - a),
                    _ => None,
                },
                percent_change: pct_change(ldv, rdv),
            });
        }

        out.push(CustomMetricDiff {
            name,
            is_boolean,
            left_value: lv,
            right_value: rv,
            delta,
            percent_change: pc,
            classification,
            by_dimension,
        });
    }
    out
}

fn diff_business_rules(left: &RunSummary, right: &RunSummary) -> Vec<BusinessRuleDiff> {
    let l_map: BTreeMap<String, _> = left
        .business_rules
        .iter()
        .map(|r| (r.name.clone(), r))
        .collect();
    let r_map: BTreeMap<String, _> = right
        .business_rules
        .iter()
        .map(|r| (r.name.clone(), r))
        .collect();
    let names: BTreeSet<String> = l_map.keys().chain(r_map.keys()).cloned().collect();
    let mut out = Vec::new();
    for name in names {
        let l = l_map.get(&name).copied();
        let r = r_map.get(&name).copied();
        let lp = l.map(|x| x.passed);
        let rp = r.map(|x| x.passed);
        let classification = match (lp, rp) {
            (Some(true), Some(false)) | (None, Some(false)) => MetricClassification::Regressed,
            (Some(false), Some(true)) => MetricClassification::Improved,
            (Some(a), Some(b)) if a == b => MetricClassification::Unchanged,
            _ => MetricClassification::Neutral,
        };
        out.push(BusinessRuleDiff {
            name,
            left_passed: lp,
            right_passed: rp,
            left_actual: l.and_then(|x| x.actual_value),
            right_actual: r.and_then(|x| x.actual_value),
            threshold: r.or(l).and_then(|x| x.threshold),
            operator: r.or(l).and_then(|x| x.operator.clone()),
            classification,
        });
    }
    out
}

struct DeterministicInferenceInput<'a> {
    kind: ComparisonKind,
    left: &'a LoadedSide,
    right: &'a LoadedSide,
    headline: &'a [MetricDelta],
    latency: &'a [MetricDelta],
    resources: &'a [MetricDelta],
    rules: &'a [BusinessRuleDiff],
    config_diffs: &'a [ConfigDiffEntry],
    suite_members: &'a [SuiteMemberComparison],
    thresholds: &'a ComparisonThresholds,
}

fn generate_deterministic_inferences(
    input: DeterministicInferenceInput<'_>,
) -> Vec<ComparisonInference> {
    let DeterministicInferenceInput {
        kind,
        left,
        right,
        headline,
        latency,
        resources,
        rules,
        config_diffs,
        suite_members,
        thresholds,
    } = input;
    let mut inferences = Vec::new();
    fn find_metric<'a>(list: &'a [MetricDelta], k: &str) -> Option<&'a MetricDelta> {
        list.iter().find(|m| m.key == k)
    }

    let tp = find_metric(headline, "throughput_steps_per_sec");
    let err = find_metric(headline, "error_rate");
    let p95 = find_metric(latency, "p95_latency_ms");
    let p99 = find_metric(latency, "p99_latency_ms");
    let peak_cpu = find_metric(resources, "peak_cpu_pct");
    let peak_rss = find_metric(resources, "peak_rss_mb");

    let left_vus = left.plan.as_ref().map(|p| p.config.virtual_users);
    let right_vus = right.plan.as_ref().map(|p| p.config.virtual_users);

    // 1. Backend saturation: VUs increased significantly, throughput stalled or dropped, p95 spiked
    if let (Some(lv), Some(rv), Some(tp_d), Some(p95_d)) = (left_vus, right_vus, tp, p95)
        && rv > lv
        && p95_d.classification == MetricClassification::Regressed
        && tp_d.percent_change.unwrap_or(0.0) < 20.0
    {
        inferences.push(ComparisonInference {
            category: "backend_saturation".to_string(),
            severity: "warning".to_string(),
            title: "Target System Saturation Under Increased Load".to_string(),
            detail: format!(
                "Virtual Users scaled from {lv} to {rv}, while throughput changed by {:.1}% and p95 latency regressed by {:.1}%.",
                tp_d.percent_change.unwrap_or(0.0),
                p95_d.percent_change.unwrap_or(0.0)
            ),
            evidence: vec![
                format!("VUs: {lv} -> {rv}"),
                format!(
                    "p95 latency: {}ms -> {}ms",
                    left.summary.p95_latency_ms, right.summary.p95_latency_ms
                ),
            ],
        });
    }

    // 2. Client load-generator CPU/RSS bottleneck
    if let Some(cpu_d) = peak_cpu
        && let Some(rc) = cpu_d.right
        && (rc >= 80.0 || (cpu_d.percent_change.unwrap_or(0.0) >= 35.0 && rc >= 60.0))
    {
        inferences.push(ComparisonInference {
            category: "client_resource_bottleneck".to_string(),
            severity: if rc >= 90.0 { "critical" } else { "warning" }.to_string(),
            title: "Load Generator CPU Pressure Detected".to_string(),
            detail: format!(
                "Peak client CPU reached {rc:.1}%. High load-generator CPU can inflate measured step latencies.",
            ),
            evidence: vec![format!(
                "Peak CPU: {:.1}% -> {:.1}%",
                cpu_d.left.unwrap_or(0.0),
                rc
            )],
        });
    }
    if let Some(rss_d) = peak_rss
        && let (Some(lr), Some(rr)) = (rss_d.left, rss_d.right)
        && rss_d.percent_change.unwrap_or(0.0) >= 50.0
        && rr > 256.0
    {
        inferences.push(ComparisonInference {
            category: "memory_growth".to_string(),
            severity: "warning".to_string(),
            title: "Elevated Load Generator Memory Footprint".to_string(),
            detail: format!(
                "Peak RSS increased from {lr:.1} MB to {rr:.1} MB (+{:.1}%).",
                rss_d.percent_change.unwrap_or(0.0)
            ),
            evidence: vec![format!("Peak RSS: {lr:.1} MB -> {rr:.1} MB")],
        });
    }

    // 3. Error rate or timeout/5xx shift
    if let Some(err_d) = err
        && err_d.classification == MetricClassification::Regressed
    {
        let timeout_hits = right
            .summary
            .failures
            .iter()
            .filter(|f| {
                let r = f.reason.to_ascii_lowercase();
                r.contains("timeout") || r.contains("timed out") || r.contains("connect")
            })
            .count();
        let http_5xx_hits = right
            .summary
            .failures
            .iter()
            .filter(|f| {
                f.reason.contains("500")
                    || f.reason.contains("502")
                    || f.reason.contains("503")
                    || f.reason.contains("504")
            })
            .count();
        let mut detail = format!(
            "Error rate increased from {:.2}% ({}/{}) to {:.2}% ({}/{}).",
            left.summary.error_rate * 100.0,
            left.summary.failed_steps,
            left.summary.total_steps,
            right.summary.error_rate * 100.0,
            right.summary.failed_steps,
            right.summary.total_steps
        );
        if timeout_hits > 0 {
            let _ = write!(
                detail,
                " Detected {timeout_hits} connection/timeout failure sample(s)."
            );
        }
        if http_5xx_hits > 0 {
            let _ = write!(
                detail,
                " Detected {http_5xx_hits} 5xx server failure sample(s)."
            );
        }
        inferences.push(ComparisonInference {
            category: "error_rate_spike".to_string(),
            severity: "critical".to_string(),
            title: "Reliability Regression Detected".to_string(),
            detail,
            evidence: vec![format!(
                "Unrecovered failures: {} -> {}",
                left.summary.unrecovered_failures, right.summary.unrecovered_failures
            )],
        });
    } else if let Some(err_d) = err
        && err_d.classification == MetricClassification::Improved
    {
        inferences.push(ComparisonInference {
            category: "reliability_improved".to_string(),
            severity: "positive".to_string(),
            title: "Error Rate Improved".to_string(),
            detail: format!(
                "Error rate dropped from {:.2}% to {:.2}%.",
                left.summary.error_rate * 100.0,
                right.summary.error_rate * 100.0
            ),
            evidence: vec![],
        });
    }

    // 4. Latency p95 / p99 tail regression or improvement
    if let Some(p95_d) = p95 {
        if p95_d.classification == MetricClassification::Regressed {
            inferences.push(ComparisonInference {
                category: "tail_latency_regression".to_string(),
                severity: "warning".to_string(),
                title: "p95 Latency Exceeded Regression Threshold".to_string(),
                detail: format!(
                    "p95 latency rose from {}ms to {}ms (+{:.1}%, threshold {:.1}%).",
                    left.summary.p95_latency_ms,
                    right.summary.p95_latency_ms,
                    p95_d.percent_change.unwrap_or(0.0),
                    thresholds.p95_regression_pct
                ),
                evidence: vec![format!(
                    "p99: {}ms -> {}ms",
                    left.summary.p99_latency_ms, right.summary.p99_latency_ms
                )],
            });
        } else if p95_d.classification == MetricClassification::Improved {
            inferences.push(ComparisonInference {
                category: "latency_improved".to_string(),
                severity: "positive".to_string(),
                title: "p95 Latency Improved".to_string(),
                detail: format!(
                    "p95 latency improved from {}ms to {}ms ({:.1}%).",
                    left.summary.p95_latency_ms,
                    right.summary.p95_latency_ms,
                    p95_d.percent_change.unwrap_or(0.0)
                ),
                evidence: vec![],
            });
        }
    }
    if let Some(p99_d) = p99
        && p99_d.classification == MetricClassification::Regressed
        && p95.is_none_or(|m| m.classification != MetricClassification::Regressed)
    {
        inferences.push(ComparisonInference {
            category: "p99_tail_spike".to_string(),
            severity: "warning".to_string(),
            title: "p99 Tail Latency Spike".to_string(),
            detail: format!(
                "Median/p95 remained stable while p99 latency jumped from {}ms to {}ms (+{:.1}%).",
                left.summary.p99_latency_ms,
                right.summary.p99_latency_ms,
                p99_d.percent_change.unwrap_or(0.0)
            ),
            evidence: vec![],
        });
    }

    // 5. Business rule flips
    for r in rules {
        if r.classification == MetricClassification::Regressed {
            inferences.push(ComparisonInference {
                category: "business_rule_regression".to_string(),
                severity: "critical".to_string(),
                title: format!("Business Rule '{}' Failed", r.name),
                detail: format!(
                    "Rule '{}' transitioned from {} to failing (actual={:?}, threshold={:?}).",
                    r.name,
                    match r.left_passed {
                        Some(true) => "passing",
                        Some(false) => "failing",
                        None => "absent",
                    },
                    r.right_actual,
                    r.threshold
                ),
                evidence: vec![],
            });
        }
    }

    // 6. Throughput improvement
    if let Some(tp_d) = tp
        && tp_d.classification == MetricClassification::Improved
    {
        inferences.push(ComparisonInference {
            category: "throughput_improved".to_string(),
            severity: "positive".to_string(),
            title: "Throughput Increased".to_string(),
            detail: format!(
                "Throughput improved from {:.2} steps/s to {:.2} steps/s (+{:.1}%).",
                tp_d.left.unwrap_or(0.0),
                tp_d.right.unwrap_or(0.0),
                tp_d.percent_change.unwrap_or(0.0)
            ),
            evidence: vec![],
        });
    }

    // 7. Config diffs & Suite member shifts
    if !config_diffs.is_empty() {
        let fields: Vec<String> = config_diffs
            .iter()
            .take(4)
            .map(|d| d.field.clone())
            .collect();
        inferences.push(ComparisonInference {
            category: "configuration_drift".to_string(),
            severity: "info".to_string(),
            title: "Plan Configuration Differences Detected".to_string(),
            detail: format!(
                "{} configuration/step field(s) changed between targets: {}.",
                config_diffs.len(),
                fields.join(", ")
            ),
            evidence: vec![],
        });
    }

    if kind == ComparisonKind::Suite {
        let reg_members: Vec<_> = suite_members
            .iter()
            .filter(|m| m.status == "regressed")
            .map(|m| m.namespace.clone())
            .collect();
        if !reg_members.is_empty() {
            inferences.push(ComparisonInference {
                category: "suite_member_regression".to_string(),
                severity: "critical".to_string(),
                title: "Regressed Suite Members".to_string(),
                detail: format!(
                    "{} suite member(s) regressed: {}.",
                    reg_members.len(),
                    reg_members.join(", ")
                ),
                evidence: vec![],
            });
        }
    }

    if inferences.is_empty() {
        inferences.push(ComparisonInference {
            category: "baseline_consistent".to_string(),
            severity: "info".to_string(),
            title: "Performance & Reliability Within Thresholds".to_string(),
            detail:
                "Observed latency, throughput, and error rates stayed within configured thresholds."
                    .to_string(),
            evidence: vec![],
        });
    }

    inferences
}

fn determine_overall_verdict(
    headline: &[MetricDelta],
    latency: &[MetricDelta],
    rules: &[BusinessRuleDiff],
    custom: &[CustomMetricDiff],
    suite_members: &[SuiteMemberComparison],
) -> String {
    let mut reg_count = 0usize;
    let mut imp_count = 0usize;
    for m in headline.iter().chain(latency.iter()) {
        match m.classification {
            MetricClassification::Regressed => reg_count += 1,
            MetricClassification::Improved => imp_count += 1,
            MetricClassification::Unchanged | MetricClassification::Neutral => {}
        }
    }
    for r in rules {
        match r.classification {
            MetricClassification::Regressed => reg_count += 1,
            MetricClassification::Improved => imp_count += 1,
            MetricClassification::Unchanged | MetricClassification::Neutral => {}
        }
    }
    for cm in custom {
        match cm.classification {
            MetricClassification::Regressed => reg_count += 1,
            MetricClassification::Improved => imp_count += 1,
            MetricClassification::Unchanged | MetricClassification::Neutral => {}
        }
    }
    for sm in suite_members {
        if sm.status == "regressed" {
            reg_count += 1;
        } else if sm.status == "improved" {
            imp_count += 1;
        }
    }

    match (reg_count > 0, imp_count > 0) {
        (true, true) => "mixed".to_string(),
        (true, false) => "regressed".to_string(),
        (false, true) => "improved".to_string(),
        (false, false) => "unchanged".to_string(),
    }
}

fn build_deterministic_narrative(
    verdict: &str,
    left: &ComparisonTargetMeta,
    right: &ComparisonTargetMeta,
    inferences: &[ComparisonInference],
) -> String {
    let headline = inferences
        .iter()
        .take(3)
        .map(|i| format!("{}: {}", i.title, i.detail))
        .collect::<Vec<_>>()
        .join(" ");
    format!(
        "Verdict '{verdict}' comparing '{}' against '{}'. {headline}",
        left.label, right.label
    )
}

fn build_redacted_llm_prompt(report: &RunComparisonReport) -> String {
    let mut prompt = String::with_capacity(1024);
    let _ = writeln!(
        prompt,
        "Comparison Kind: {} | Overall Verdict: {}",
        report.kind.as_str(),
        report.overall_verdict
    );
    let _ = writeln!(
        prompt,
        "Left Target: {} (state={}, env={})",
        report.left.label,
        report.left.state,
        report.left.env.as_deref().unwrap_or("default")
    );
    let _ = writeln!(
        prompt,
        "Right Target: {} (state={}, env={})",
        report.right.label,
        report.right.state,
        report.right.env.as_deref().unwrap_or("default")
    );
    let _ = writeln!(prompt, "\nMetric Deltas:");
    for m in report
        .headline_metrics
        .iter()
        .chain(report.latency_metrics.iter())
        .chain(report.resource_metrics.iter())
    {
        let _ = writeln!(
            prompt,
            "- {}: left={:?}, right={:?}, pct_change={:?}, class={:?}",
            m.label, m.left, m.right, m.percent_change, m.classification
        );
    }
    if !report.config_diffs.is_empty() {
        let _ = writeln!(prompt, "\nConfig Diffs (redacted):");
        for d in report.config_diffs.iter().take(12) {
            let _ = writeln!(prompt, "- {}: {:?} -> {:?}", d.field, d.left, d.right);
        }
    }
    if let Some(ref alc) = report.adaptive_load {
        let _ = writeln!(prompt, "\nAdaptive Load Comparison:");
        for m in [
            alc.breakpoint_vus_delta.as_ref(),
            alc.peak_healthy_vus_delta.as_ref(),
            alc.peak_achieved_rps_delta.as_ref(),
        ]
        .into_iter()
        .flatten()
        {
            let _ = writeln!(
                prompt,
                "- {}: {:?} -> {:?} ({:?})",
                m.label, m.left, m.right, m.classification
            );
        }
    }
    if !report.inferences.is_empty() {
        let _ = writeln!(prompt, "\nRule Diagnostics:");
        for inf in &report.inferences {
            let _ = writeln!(prompt, "- [{}] {}: {}", inf.severity, inf.title, inf.detail);
        }
    }
    prompt
}

/// Compares two runs, test case versions, or suite runs and computes deltas + AI/deterministic inferences.
#[hotpath::measure]
pub async fn compare_targets(
    store: &SqlStore,
    testcases: &SledTestCaseStore,
    ai_cfg: &EffectiveAiProviderConfig,
    req: &CompareRequest,
) -> std::result::Result<RunComparisonReport, CompareError> {
    let kind = ComparisonKind::parse(&req.kind).map_err(CompareError::BadRequest)?;
    let thresholds = req.thresholds.clone().unwrap_or_default();
    let mut warnings = Vec::new();

    let (left, right, suite_members) = match kind {
        ComparisonKind::Run => {
            if req.left_id.trim().is_empty() || req.right_id.trim().is_empty() {
                return Err(CompareError::BadRequest(
                    "Both 'left_id' and 'right_id' are required".to_string(),
                ));
            }
            let left =
                load_single_run_side(store, req.left_id.trim(), &mut warnings, "Left").await?;
            let right =
                load_single_run_side(store, req.right_id.trim(), &mut warnings, "Right").await?;
            (left, right, Vec::new())
        }
        ComparisonKind::TestCase => {
            let left = load_test_case_side(
                store,
                testcases,
                &req.left_id,
                req.left_version,
                req.left_run_id.as_deref(),
                "Left",
                &mut warnings,
            )
            .await?;
            let right = load_test_case_side(
                store,
                testcases,
                &req.right_id,
                req.right_version,
                req.right_run_id.as_deref(),
                "Right",
                &mut warnings,
            )
            .await?;
            (left, right, Vec::new())
        }
        ComparisonKind::Suite => {
            if req.left_id.trim().is_empty() || req.right_id.trim().is_empty() {
                return Err(CompareError::BadRequest(
                    "Both 'left_id' and 'right_id' suite_run_id values are required".to_string(),
                ));
            }
            let (left, _, l_members) =
                load_suite_side(store, testcases, req.left_id.trim(), "Left", &mut warnings)
                    .await?;
            let (right, _, r_members) = load_suite_side(
                store,
                testcases,
                req.right_id.trim(),
                "Right",
                &mut warnings,
            )
            .await?;

            let all_tc_ids: BTreeSet<String> =
                l_members.keys().chain(r_members.keys()).cloned().collect();
            let mut suite_members = Vec::with_capacity(all_tc_ids.len());
            for tc_id in all_tc_ids {
                let l_entry = l_members.get(&tc_id);
                let r_entry = r_members.get(&tc_id);
                let namespace = r_entry
                    .or(l_entry)
                    .map(|(m, _)| m.namespace.clone())
                    .unwrap_or_default();
                let left_p95 = l_entry
                    .and_then(|(_, s)| s.as_ref())
                    .map(|s| s.p95_latency_ms);
                let right_p95 = r_entry
                    .and_then(|(_, s)| s.as_ref())
                    .map(|s| s.p95_latency_ms);
                let left_err = l_entry.and_then(|(_, s)| s.as_ref()).map(|s| s.error_rate);
                let right_err = r_entry.and_then(|(_, s)| s.as_ref()).map(|s| s.error_rate);
                let left_st = l_entry.map(|(m, _)| m.state.clone());
                let right_st = r_entry.map(|(m, _)| m.state.clone());

                let status = match (l_entry, r_entry) {
                    (None, Some(_)) => "added".to_string(),
                    (Some(_), None) => "removed".to_string(),
                    (Some(_), Some(_)) => {
                        let failed_shift = left_st.as_deref() == Some("passed")
                            && right_st.as_deref() == Some("failed");
                        let recovered_shift = left_st.as_deref() == Some("failed")
                            && right_st.as_deref() == Some("passed");
                        let p95_delta = build_metric_delta(
                            MetricDeltaSpec {
                                key: "p95",
                                label: "p95",
                                unit: None,
                                direction: Direction::LowerIsBetter,
                                reg_pct: thresholds.p95_regression_pct,
                                imp_pct: thresholds.latency_improvement_pct,
                            },
                            left_p95.map(|v| v as f64),
                            right_p95.map(|v| v as f64),
                        );
                        if failed_shift
                            || p95_delta.classification == MetricClassification::Regressed
                            || matches!((left_err, right_err), (Some(le), Some(re)) if re - le >= thresholds.error_rate_regression_abs)
                        {
                            "regressed".to_string()
                        } else if recovered_shift
                            || p95_delta.classification == MetricClassification::Improved
                        {
                            "improved".to_string()
                        } else {
                            "unchanged".to_string()
                        }
                    }
                    (None, None) => "unchanged".to_string(),
                };

                suite_members.push(SuiteMemberComparison {
                    test_case_id: tc_id,
                    namespace,
                    left_version: l_entry.map(|(m, _)| m.test_case_version),
                    right_version: r_entry.map(|(m, _)| m.test_case_version),
                    left_run_id: l_entry.and_then(|(m, _)| m.run_id.clone()),
                    right_run_id: r_entry.and_then(|(m, _)| m.run_id.clone()),
                    left_state: left_st,
                    right_state: right_st,
                    left_p95_ms: left_p95,
                    right_p95_ms: right_p95,
                    left_error_rate: left_err,
                    right_error_rate: right_err,
                    status,
                });
            }
            (left, right, suite_members)
        }
    };

    let headline_metrics = vec![
        build_metric_delta(
            MetricDeltaSpec {
                key: "throughput_steps_per_sec",
                label: "Throughput",
                unit: Some("steps/s"),
                direction: Direction::HigherIsBetter,
                reg_pct: thresholds.throughput_regression_pct,
                imp_pct: thresholds.throughput_improvement_pct,
            },
            left.summary.throughput_steps_per_sec,
            right.summary.throughput_steps_per_sec,
        ),
        build_metric_delta(
            MetricDeltaSpec {
                key: "total_steps",
                label: "Total Steps",
                unit: Some("steps"),
                direction: Direction::Neutral,
                reg_pct: 0.0,
                imp_pct: 0.0,
            },
            Some(left.summary.total_steps as f64),
            Some(right.summary.total_steps as f64),
        ),
        classify_error_rate_delta(
            left.summary.error_rate,
            right.summary.error_rate,
            &thresholds,
        ),
        build_metric_delta(
            MetricDeltaSpec {
                key: "unrecovered_failures",
                label: "Unrecovered Failures",
                unit: Some("count"),
                direction: Direction::LowerIsBetter,
                reg_pct: thresholds.p95_regression_pct,
                imp_pct: thresholds.latency_improvement_pct,
            },
            Some(left.summary.unrecovered_failures as f64),
            Some(right.summary.unrecovered_failures as f64),
        ),
        build_metric_delta(
            MetricDeltaSpec {
                key: "elapsed_ms",
                label: "Wall-Clock Duration",
                unit: Some("ms"),
                direction: Direction::LowerIsBetter,
                reg_pct: thresholds.p95_regression_pct,
                imp_pct: thresholds.latency_improvement_pct,
            },
            left.summary.elapsed_ms.map(|v| v as f64),
            right.summary.elapsed_ms.map(|v| v as f64),
        ),
    ];

    let latency_metrics = vec![
        build_metric_delta(
            MetricDeltaSpec {
                key: "min_latency_ms",
                label: "Min Latency",
                unit: Some("ms"),
                direction: Direction::LowerIsBetter,
                reg_pct: thresholds.p95_regression_pct,
                imp_pct: thresholds.latency_improvement_pct,
            },
            Some(left.summary.min_latency_ms as f64),
            Some(right.summary.min_latency_ms as f64),
        ),
        build_metric_delta(
            MetricDeltaSpec {
                key: "avg_latency_ms",
                label: "Avg Latency",
                unit: Some("ms"),
                direction: Direction::LowerIsBetter,
                reg_pct: thresholds.p95_regression_pct,
                imp_pct: thresholds.latency_improvement_pct,
            },
            Some(left.summary.avg_latency_ms),
            Some(right.summary.avg_latency_ms),
        ),
        build_metric_delta(
            MetricDeltaSpec {
                key: "p50_latency_ms",
                label: "p50 Latency",
                unit: Some("ms"),
                direction: Direction::LowerIsBetter,
                reg_pct: thresholds.p95_regression_pct,
                imp_pct: thresholds.latency_improvement_pct,
            },
            Some(left.summary.p50_latency_ms as f64),
            Some(right.summary.p50_latency_ms as f64),
        ),
        build_metric_delta(
            MetricDeltaSpec {
                key: "p95_latency_ms",
                label: "p95 Latency",
                unit: Some("ms"),
                direction: Direction::LowerIsBetter,
                reg_pct: thresholds.p95_regression_pct,
                imp_pct: thresholds.latency_improvement_pct,
            },
            Some(left.summary.p95_latency_ms as f64),
            Some(right.summary.p95_latency_ms as f64),
        ),
        build_metric_delta(
            MetricDeltaSpec {
                key: "p99_latency_ms",
                label: "p99 Latency",
                unit: Some("ms"),
                direction: Direction::LowerIsBetter,
                reg_pct: thresholds.p99_regression_pct,
                imp_pct: thresholds.latency_improvement_pct,
            },
            Some(left.summary.p99_latency_ms as f64),
            Some(right.summary.p99_latency_ms as f64),
        ),
        build_metric_delta(
            MetricDeltaSpec {
                key: "max_latency_ms",
                label: "Max Latency",
                unit: Some("ms"),
                direction: Direction::LowerIsBetter,
                reg_pct: thresholds.p99_regression_pct,
                imp_pct: thresholds.latency_improvement_pct,
            },
            Some(left.summary.max_latency_ms as f64),
            Some(right.summary.max_latency_ms as f64),
        ),
    ];

    let l_res = left.summary.resources.as_ref();
    let r_res = right.summary.resources.as_ref();
    let resource_metrics = vec![
        build_metric_delta(
            MetricDeltaSpec {
                key: "avg_cpu_pct",
                label: "Avg CPU",
                unit: Some("%"),
                direction: Direction::LowerIsBetter,
                reg_pct: 25.0,
                imp_pct: 15.0,
            },
            l_res.map(|r| r.avg_cpu_pct),
            r_res.map(|r| r.avg_cpu_pct),
        ),
        build_metric_delta(
            MetricDeltaSpec {
                key: "peak_cpu_pct",
                label: "Peak CPU",
                unit: Some("%"),
                direction: Direction::LowerIsBetter,
                reg_pct: 25.0,
                imp_pct: 15.0,
            },
            l_res.map(|r| r.peak_cpu_pct),
            r_res.map(|r| r.peak_cpu_pct),
        ),
        build_metric_delta(
            MetricDeltaSpec {
                key: "avg_rss_mb",
                label: "Avg Memory (RSS)",
                unit: Some("MB"),
                direction: Direction::LowerIsBetter,
                reg_pct: 30.0,
                imp_pct: 15.0,
            },
            l_res.map(|r| r.avg_rss_mb),
            r_res.map(|r| r.avg_rss_mb),
        ),
        build_metric_delta(
            MetricDeltaSpec {
                key: "peak_rss_mb",
                label: "Peak Memory (RSS)",
                unit: Some("MB"),
                direction: Direction::LowerIsBetter,
                reg_pct: 30.0,
                imp_pct: 15.0,
            },
            l_res.map(|r| r.peak_rss_mb),
            r_res.map(|r| r.peak_rss_mb),
        ),
        build_metric_delta(
            MetricDeltaSpec {
                key: "net_rx_bytes",
                label: "Network RX",
                unit: Some("bytes"),
                direction: Direction::Neutral,
                reg_pct: 0.0,
                imp_pct: 0.0,
            },
            l_res.map(|r| r.net_rx_bytes as f64),
            r_res.map(|r| r.net_rx_bytes as f64),
        ),
        build_metric_delta(
            MetricDeltaSpec {
                key: "net_tx_bytes",
                label: "Network TX",
                unit: Some("bytes"),
                direction: Direction::Neutral,
                reg_pct: 0.0,
                imp_pct: 0.0,
            },
            l_res.map(|r| r.net_tx_bytes as f64),
            r_res.map(|r| r.net_tx_bytes as f64),
        ),
    ];

    let vu_avg_lat = |list: &[VuStats]| -> Option<f64> {
        if list.is_empty() {
            None
        } else {
            Some(list.iter().map(|v| v.avg_latency_ms).sum::<f64>() / list.len() as f64)
        }
    };
    let vu_comparison = VuComparisonSummary {
        left_total: left.summary.vu_stats.len(),
        right_total: right.summary.vu_stats.len(),
        left_failed: left
            .summary
            .vu_stats
            .iter()
            .filter(|v| v.state == "Failed")
            .count(),
        right_failed: right
            .summary
            .vu_stats
            .iter()
            .filter(|v| v.state == "Failed")
            .count(),
        left_stopped: left
            .summary
            .vu_stats
            .iter()
            .filter(|v| v.state == "Stopped")
            .count(),
        right_stopped: right
            .summary
            .vu_stats
            .iter()
            .filter(|v| v.state == "Stopped")
            .count(),
        left_avg_latency_ms: vu_avg_lat(&left.summary.vu_stats),
        right_avg_latency_ms: vu_avg_lat(&right.summary.vu_stats),
    };

    let config_diffs = diff_plan_configs(left.plan.as_ref(), right.plan.as_ref());
    let custom_metrics = diff_custom_metrics(&left.summary, &right.summary, &thresholds);
    let business_rules = diff_business_rules(&left.summary, &right.summary);
    let adaptive_load =
        build_adaptive_load_comparison(&left.summary, &right.summary, &thresholds);
    let mut inferences = generate_deterministic_inferences(DeterministicInferenceInput {
        kind,
        left: &left,
        right: &right,
        headline: &headline_metrics,
        latency: &latency_metrics,
        resources: &resource_metrics,
        rules: &business_rules,
        config_diffs: &config_diffs,
        suite_members: &suite_members,
        thresholds: &thresholds,
    });
    if let Some(ref alc) = adaptive_load
        && let Some(ref bp_delta) = alc.breakpoint_vus_delta
    {
        match bp_delta.classification {
            MetricClassification::Regressed => {
                inferences.push(ComparisonInference {
                    category: "adaptive_breakpoint_regression".to_string(),
                    severity: "critical".to_string(),
                    title: "Adaptive Breakpoint Capacity Regressed".to_string(),
                    detail: format!(
                        "breakpoint_vus changed from {:?} to {:?} ({:+.1}%).",
                        bp_delta.left,
                        bp_delta.right,
                        bp_delta.percent_change.unwrap_or(0.0)
                    ),
                    evidence: vec![],
                });
            }
            MetricClassification::Improved => {
                inferences.push(ComparisonInference {
                    category: "adaptive_breakpoint_improvement".to_string(),
                    severity: "info".to_string(),
                    title: "Adaptive Breakpoint Capacity Improved".to_string(),
                    detail: format!(
                        "breakpoint_vus increased from {:?} to {:?} ({:+.1}%).",
                        bp_delta.left,
                        bp_delta.right,
                        bp_delta.percent_change.unwrap_or(0.0)
                    ),
                    evidence: vec![],
                });
            }
            _ => {}
        }
    }
    let overall_verdict = determine_overall_verdict(
        &headline_metrics,
        &latency_metrics,
        &business_rules,
        &custom_metrics,
        &suite_members,
    );
    let fallback_narrative =
        build_deterministic_narrative(&overall_verdict, &left.meta, &right.meta, &inferences);

    let mut report = RunComparisonReport {
        kind,
        generated_at: Utc::now(),
        overall_verdict,
        left: left.meta,
        right: right.meta,
        thresholds,
        headline_metrics,
        latency_metrics,
        resource_metrics,
        vu_comparison,
        config_diffs,
        custom_metrics,
        business_rules,
        suite_members,
        warnings,
        inferences,
        adaptive_load,
        ai_summary: AiNarrativeSummary {
            status: "deterministic_only".to_string(),
            provider_mode: ai_cfg.mode.as_str().to_string(),
            model: if ai_cfg.mode == AiProviderMode::Disabled {
                None
            } else {
                Some(ai_cfg.model.clone())
            },
            narrative: fallback_narrative.clone(),
            fallback_reason: None,
            latency_ms: None,
        },
    };

    let want_ai = req.include_ai_summary.unwrap_or(true);
    if want_ai && ai_cfg.mode != AiProviderMode::Disabled {
        let user_prompt = build_redacted_llm_prompt(&report);
        match invoke_llm_chat(
            ai_cfg,
            "You are a concise performance and reliability engineer analyzing a load/integration test comparison. Summarize root causes and recommended next checks in 3-5 sentences using only the supplied metrics.",
            &user_prompt,
        )
        .await
        {
            Ok((narrative, latency_ms)) => {
                report.ai_summary = AiNarrativeSummary {
                    status: "generated".to_string(),
                    provider_mode: ai_cfg.mode.as_str().to_string(),
                    model: Some(ai_cfg.model.clone()),
                    narrative,
                    fallback_reason: None,
                    latency_ms: Some(latency_ms),
                };
            }
            Err(err) => {
                report.ai_summary = AiNarrativeSummary {
                    status: "fallback".to_string(),
                    provider_mode: ai_cfg.mode.as_str().to_string(),
                    model: Some(ai_cfg.model.clone()),
                    narrative: fallback_narrative,
                    fallback_reason: Some(err.to_string()),
                    latency_ms: None,
                };
            }
        }
    }

    Ok(report)
}

/// Formats a [`RunComparisonReport`] into a Markdown report suitable for PRs or incident tickets.
#[must_use]
#[hotpath::measure]
pub fn render_comparison_markdown(report: &RunComparisonReport) -> String {
    let mut out = String::with_capacity(2048);
    let _ = writeln!(
        out,
        "# Atlasuri Comparison Report ({} — Verdict: `{}`)\n",
        report.kind.as_str(),
        report.overall_verdict
    );
    let _ = writeln!(
        out,
        "- **Left:** {} (`{}`)",
        report.left.label, report.left.state
    );
    let _ = writeln!(
        out,
        "- **Right:** {} (`{}`)\n",
        report.right.label, report.right.state
    );
    let _ = writeln!(
        out,
        "## AI & Diagnostic Narrative\n\n{}\n",
        report.ai_summary.narrative
    );
    let _ = writeln!(
        out,
        "## Key Metrics\n\n| Metric | Left | Right | Change | Status |"
    );
    let _ = writeln!(out, "| --- | ---: | ---: | ---: | --- |");
    for m in report
        .headline_metrics
        .iter()
        .chain(report.latency_metrics.iter())
        .chain(report.resource_metrics.iter())
    {
        let lv = m
            .left
            .map(|v| format!("{v:.2}"))
            .unwrap_or_else(|| "—".to_string());
        let rv = m
            .right
            .map(|v| format!("{v:.2}"))
            .unwrap_or_else(|| "—".to_string());
        let pc = m
            .percent_change
            .map(|p| format!("{p:+.1}%"))
            .unwrap_or_else(|| "—".to_string());
        let _ = writeln!(
            out,
            "| {} | {} | {} | {} | {:?} |",
            m.label, lv, rv, pc, m.classification
        );
    }
    if let Some(ref alc) = report.adaptive_load {
        let _ = writeln!(out, "\n## Adaptive Load Comparison\n");
        let _ = writeln!(out, "| Metric | Left | Right | Change | Status |");
        let _ = writeln!(out, "| --- | ---: | ---: | ---: | --- |");
        for m in [
            alc.breakpoint_vus_delta.as_ref(),
            alc.peak_healthy_vus_delta.as_ref(),
            alc.peak_achieved_rps_delta.as_ref(),
        ]
        .into_iter()
        .flatten()
        {
            let lv = m
                .left
                .map(|v| format!("{v:.2}"))
                .unwrap_or_else(|| "—".to_string());
            let rv = m
                .right
                .map(|v| format!("{v:.2}"))
                .unwrap_or_else(|| "—".to_string());
            let pc = m
                .percent_change
                .map(|p| format!("{p:+.1}%"))
                .unwrap_or_else(|| "—".to_string());
            let _ = writeln!(
                out,
                "| {} | {} | {} | {} | {:?} |",
                m.label, lv, rv, pc, m.classification
            );
        }
        if let Some(ref l) = alc.left
            && let Some(ref reason) = l.stop_reason
        {
            let _ = writeln!(out, "- **Left stop reason:** {reason}");
        }
        if let Some(ref r) = alc.right
            && let Some(ref reason) = r.stop_reason
        {
            let _ = writeln!(out, "- **Right stop reason:** {reason}");
        }
    }
    if !report.inferences.is_empty() {
        let _ = writeln!(out, "\n## Bottleneck Inferences\n");
        for inf in &report.inferences {
            let _ = writeln!(
                out,
                "- **[{}] {}:** {}",
                inf.severity, inf.title, inf.detail
            );
        }
    }
    out
}
