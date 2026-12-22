use chrono::{DateTime, Utc};
use chrono_tz::Tz;
use serde::{Deserialize, Serialize};
use std::str::FromStr;
use thiserror::Error;

/// Domain errors for managed test cases, suites, and schedules.
#[derive(Debug, Error)]
pub enum TestCaseError {
    #[error("{0}")]
    NotFound(String),
    #[error("{0}")]
    AlreadyExists(String),
    #[error("{0}")]
    Validation(String),
    #[error("{message}")]
    Conflict {
        message: String,
        references: Vec<String>,
    },
    #[error("Storage error: {0}")]
    Storage(String),
}

/// Lifecycle status of a managed test case.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum TestCaseStatus {
    Draft,
    #[default]
    Active,
    Archived,
}

impl TestCaseStatus {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Draft => "draft",
            Self::Active => "active",
            Self::Archived => "archived",
        }
    }
}

impl FromStr for TestCaseStatus {
    type Err = TestCaseError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "draft" => Ok(Self::Draft),
            "active" => Ok(Self::Active),
            "archived" => Ok(Self::Archived),
            other => Err(TestCaseError::Validation(format!(
                "Invalid test case status '{other}': expected 'draft', 'active', or 'archived'"
            ))),
        }
    }
}

/// Persistent managed test case stored in Sled (`tc:item:<id>`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TestCaseRecord {
    pub id: String,
    pub namespace: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub yaml_content: String,
    #[serde(default)]
    pub status: TestCaseStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env: Option<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub story_ref: Option<String>,
    pub version: u32,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run_state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run_at: Option<DateTime<Utc>>,
}

/// Immutable version snapshot stored at `tc:ver:<id>:<version:08>`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TestCaseVersion {
    pub test_case_id: String,
    pub version: u32,
    pub yaml_content: String,
    pub status: TestCaseStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env: Option<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub change_note: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_by: Option<String>,
    pub created_at: DateTime<Utc>,
}

/// Input payload for creating a managed test case.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateTestCaseRequest {
    pub yaml_content: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default)]
    pub status: Option<TestCaseStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env: Option<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub story_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub change_note: Option<String>,
}

/// Input payload for updating a managed test case (creates a new immutable version).
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct UpdateTestCaseRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub yaml_content: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<TestCaseStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tags: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub story_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub change_note: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_by: Option<String>,
}

/// Query filter for listing managed test cases.
#[derive(Debug, Clone, Default)]
pub struct TestCaseFilter {
    pub namespace_prefix: Option<String>,
    pub tag: Option<String>,
    pub status: Option<TestCaseStatus>,
    pub story_ref: Option<String>,
    pub owner: Option<String>,
    pub env: Option<String>,
    pub search: Option<String>,
}

/// Per-case verification status returned by story/tag acceptance checks.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct StoryTestStatusItem {
    pub test_case_id: String,
    pub namespace: String,
    pub name: String,
    pub version: u32,
    pub status: TestCaseStatus,
    pub tags: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub story_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run_state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run_at: Option<DateTime<Utc>>,
    pub passed: bool,
}

/// Aggregate verification gate across a story or tag set.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct VerifyStoryTestsReport {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub story_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tag: Option<String>,
    pub total: usize,
    pub passed: usize,
    pub failed: usize,
    pub not_run: usize,
    pub all_passed: bool,
    pub items: Vec<StoryTestStatusItem>,
}

fn default_suite_concurrency() -> u32 {
    4
}

/// Persistent named collection of test cases with concurrency and failure policy.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SuiteRecord {
    pub id: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default)]
    pub test_case_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tag_filter: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env: Option<String>,
    #[serde(default = "default_suite_concurrency")]
    pub concurrency: u32,
    #[serde(default)]
    pub fail_fast: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_suite_run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_suite_run_state: Option<String>,
}

/// Input payload for creating a suite.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateSuiteRequest {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default)]
    pub test_case_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tag_filter: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env: Option<String>,
    #[serde(default)]
    pub concurrency: Option<u32>,
    #[serde(default)]
    pub fail_fast: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
}

/// Input payload for updating a suite.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct UpdateSuiteRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub test_case_ids: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tag_filter: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub concurrency: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fail_fast: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
}

/// Lifecycle state of an aggregate suite run.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SuiteRunState {
    Running,
    Passed,
    Failed,
    Cancelled,
}

impl SuiteRunState {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Passed => "passed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }
}

/// Status of an individual test case execution within a suite run.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SuiteRunMember {
    pub test_case_id: String,
    pub test_case_version: u32,
    pub namespace: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    pub state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub elapsed_ms: Option<u64>,
}

/// Persisted aggregate execution record for a suite run (`suiterun:item:<id>`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SuiteRunRecord {
    pub suite_run_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suite_id: Option<String>,
    pub suite_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule_id: Option<String>,
    pub state: SuiteRunState,
    pub fail_fast: bool,
    pub concurrency: u32,
    pub total: usize,
    pub passed: usize,
    pub failed: usize,
    pub skipped: usize,
    #[serde(default)]
    pub members: Vec<SuiteRunMember>,
    pub started_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<DateTime<Utc>>,
}

/// Execution target referenced by a schedule.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ScheduleTarget {
    TestCase { test_case_id: String },
    Suite { suite_id: String },
}

impl ScheduleTarget {
    #[must_use]
    pub fn target_type(&self) -> &'static str {
        match self {
            Self::TestCase { .. } => "test_case",
            Self::Suite { .. } => "suite",
        }
    }
}

/// Trigger cadence for a schedule (one-time timestamp or recurring cron expression).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ScheduleKind {
    Once { run_at: DateTime<Utc> },
    Cron { expression: String },
}

fn default_timezone() -> String {
    "UTC".to_string()
}

/// Persistent schedule configuration (`sched:item:<id>`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ScheduleRecord {
    pub id: String,
    pub name: String,
    pub target: ScheduleTarget,
    pub kind: ScheduleKind,
    #[serde(default = "default_timezone")]
    pub timezone: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env_override: Option<String>,
    #[serde(default)]
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_run_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_outcome: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_suite_run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_run_id: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Audit log record emitted for every scheduler evaluation outcome.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ScheduleExecutionRecord {
    pub exec_id: String,
    pub schedule_id: String,
    pub fired_at: DateTime<Utc>,
    pub outcome: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suite_run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

/// Input payload for creating a schedule.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateScheduleRequest {
    pub name: String,
    pub target: ScheduleTarget,
    pub kind: ScheduleKind,
    #[serde(default)]
    pub timezone: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env_override: Option<String>,
    #[serde(default)]
    pub enabled: Option<bool>,
}

/// Input payload for updating a schedule.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct UpdateScheduleRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<ScheduleTarget>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<ScheduleKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timezone: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env_override: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
}

/// Normalizes a dot- or slash-separated test identifier into Atlasuri's slash namespace form.
#[must_use]
pub fn normalize_test_namespace(raw: &str) -> String {
    raw.trim().replace('.', "/")
}

/// Parses an IANA timezone string, defaulting empty input to `UTC`.
pub fn parse_timezone(raw: &str) -> Result<Tz, TestCaseError> {
    let trimmed = raw.trim();
    let effective = if trimmed.is_empty() { "UTC" } else { trimmed };
    effective.parse::<Tz>().map_err(|_| {
        TestCaseError::Validation(format!(
            "Invalid IANA timezone '{effective}': expected e.g. 'UTC' or 'America/Chicago'"
        ))
    })
}

/// Parses either a standard 5-field Unix cron expression or a 6/7-field cron expression.
pub fn normalize_and_parse_cron(expr: &str) -> Result<cron::Schedule, TestCaseError> {
    let parts: Vec<&str> = expr.split_whitespace().collect();
    let normalized = match parts.len() {
        5 => format!("0 {}", parts.join(" ")),
        6 | 7 => parts.join(" "),
        _ => {
            return Err(TestCaseError::Validation(format!(
                "Invalid cron expression '{}': expected 5 fields (min hour dom month dow) or 6-7 fields",
                expr.trim()
            )));
        }
    };
    cron::Schedule::from_str(&normalized).map_err(|e| {
        TestCaseError::Validation(format!("Invalid cron expression '{}': {e}", expr.trim()))
    })
}

/// Computes the next UTC fire time strictly after `after_utc` in the specified IANA timezone.
pub fn compute_next_fire_time(
    kind: &ScheduleKind,
    timezone: &str,
    after_utc: DateTime<Utc>,
) -> Result<Option<DateTime<Utc>>, TestCaseError> {
    match kind {
        ScheduleKind::Once { run_at } => {
            if *run_at > after_utc {
                Ok(Some(*run_at))
            } else {
                Ok(None)
            }
        }
        ScheduleKind::Cron { expression } => {
            let tz = parse_timezone(timezone)?;
            let schedule = normalize_and_parse_cron(expression)?;
            let after_local = after_utc.with_timezone(&tz);
            Ok(schedule
                .after(&after_local)
                .next()
                .map(|dt| dt.with_timezone(&Utc)))
        }
    }
}
