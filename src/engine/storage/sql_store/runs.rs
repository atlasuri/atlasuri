use super::helpers::{
    NormalizedFilters, ParsedPlanMeta, ParsedStepTraceFields, StateFilterMode, fmt_ts,
    normalize_state_fields, parse_opt_ts, parse_optional_datetime, run_sync,
};
use super::{
    PaginatedRuns, RetentionPruneReport, RunListFilter, RunListItem, SqlBackend, SqlStore,
    SqlStoreInner,
};
use crate::engine::storage::StepTraceRecord;
use anyhow::Result;
use chrono::{DateTime, Utc};
use sqlx::postgres::PgPool;
use sqlx::sqlite::SqlitePool;
use sqlx::{QueryBuilder, Row};
use std::sync::Arc;
use std::time::Duration;

impl SqlStore {
    /// Stores a run state machine entry.
    #[hotpath::measure]
    pub fn set_run_state(&self, run_id: &str, state_json: &str) -> Result<()> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        let state_json = state_json.to_string();
        run_sync(async move { inner.set_run_state_impl(&run_id, &state_json).await })
    }

    /// Retrieves a run state machine entry.
    #[hotpath::measure]
    pub fn get_run_state(&self, run_id: &str) -> Result<Option<String>> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        run_sync(async move { inner.get_run_state_impl(&run_id).await })
    }

    /// Persists a `StepResult` trace or VU context entry under `step_traces`.
    pub fn set_vu_context(&self, run_id: &str, vu_id: u32, key: &str, value: &str) -> Result<()> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        let key = key.to_string();
        let value = value.to_string();
        run_sync(async move {
            inner
                .set_vu_context_impl(&run_id, vu_id, &key, &value)
                .await
        })
    }

    /// Retrieves a persisted `StepResult` or VU context entry by key.
    pub fn get_vu_context(&self, run_id: &str, vu_id: u32, key: &str) -> Result<Option<String>> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        let key = key.to_string();
        run_sync(async move { inner.get_vu_context_impl(&run_id, vu_id, &key).await })
    }

    /// Persists a compiled execution plan for `run_id`.
    #[hotpath::measure]
    pub fn store_run(&self, run_id: &str, plan_json: &str) -> Result<()> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        let plan_json = plan_json.to_string();
        run_sync(async move { inner.store_run_impl(&run_id, &plan_json).await })
    }

    /// Retrieves the compiled execution plan JSON for `run_id`.
    pub fn get_run(&self, run_id: &str) -> Result<Option<String>> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        run_sync(async move { inner.get_run_impl(&run_id).await })
    }

    /// Lists all stored run IDs.
    #[hotpath::measure]
    pub fn list_runs(&self) -> Result<Vec<String>> {
        let inner = Arc::clone(&self.inner);
        run_sync(async move { inner.list_runs_impl().await })
    }

    /// Retrieves all persisted `StepResult` JSON rows for `run_id`.
    pub fn get_run_results(&self, run_id: &str) -> Result<Vec<String>> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        run_sync(async move { inner.get_run_results_impl(&run_id).await })
    }

    /// Stores run-level operational telemetry metadata (`meta_json`).
    pub fn set_run_meta(&self, run_id: &str, meta_json: &str) -> Result<()> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        let meta_json = meta_json.to_string();
        run_sync(async move { inner.set_run_meta_impl(&run_id, &meta_json).await })
    }

    /// Retrieves run-level operational telemetry metadata (`meta_json`).
    pub fn get_run_meta(&self, run_id: &str) -> Result<Option<String>> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        run_sync(async move { inner.get_run_meta_impl(&run_id).await })
    }

    /// Stores the pre-aggregated `RunSummary` JSON for `run_id`.
    pub fn set_run_summary(&self, run_id: &str, summary_json: &str) -> Result<()> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        let summary_json = summary_json.to_string();
        run_sync(async move { inner.set_run_summary_impl(&run_id, &summary_json).await })
    }

    /// Retrieves the pre-aggregated `RunSummary` JSON for `run_id`.
    pub fn get_run_summary(&self, run_id: &str) -> Result<Option<String>> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        run_sync(async move { inner.get_run_summary_impl(&run_id).await })
    }

    /// Persists the raw source YAML script for `run_id`.
    pub fn store_run_yaml(&self, run_id: &str, yaml_content: &str) -> Result<()> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        let yaml_content = yaml_content.to_string();
        run_sync(async move { inner.store_run_yaml_impl(&run_id, &yaml_content).await })
    }

    /// Retrieves the persisted raw source YAML script for `run_id`.
    pub fn get_run_yaml(&self, run_id: &str) -> Result<Option<String>> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        run_sync(async move { inner.get_run_yaml_impl(&run_id).await })
    }

    /// Inspects metadata, state, env, timestamps, and YAML replayability for a single run.
    pub fn inspect_run_summary(&self, run_id: &str) -> Result<RunListItem> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        run_sync(async move { inner.inspect_run_summary_impl(&run_id).await })
    }

    /// Lists runs newest-first with SQL-indexed filtering and `(limit, offset)` pagination.
    pub fn list_runs_paginated(&self, filter: &RunListFilter) -> Result<PaginatedRuns> {
        let inner = Arc::clone(&self.inner);
        let filter = filter.clone();
        run_sync(async move { inner.list_runs_paginated_impl(&filter).await })
    }

    /// Deletes a run and its cascaded traces/shards/buckets/artifacts without touching profiles or catalog records.
    pub fn delete_run(&self, run_id: &str) -> Result<bool> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        run_sync(async move { inner.delete_run_impl(&run_id).await })
    }

    /// Prunes non-active runs older than `ttl` and oldest excess runs beyond `max_runs`.
    pub fn prune_runs(
        &self,
        ttl: Option<Duration>,
        max_runs: Option<usize>,
        now: DateTime<Utc>,
    ) -> Result<RetentionPruneReport> {
        let inner = Arc::clone(&self.inner);
        run_sync(async move { inner.prune_runs_impl(ttl, max_runs, now).await })
    }

}

impl SqlStoreInner {
    pub(super) async fn store_run_impl(&self, run_id: &str, plan_json: &str) -> Result<()> {
        let meta = ParsedPlanMeta::from_plan_json(plan_json);
        let now = Utc::now();
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                sqlx::query(
                    r#"
                    INSERT INTO runs (
                        run_id, namespace, env, state, state_json, trace_mode, virtual_users,
                        plan_json, replayed_from_run_id, test_case_id, test_case_version,
                        suite_run_id, schedule_id, submitted_at, updated_at
                    )
                    VALUES (?1, ?2, ?3, 'Submitted', '"Submitted"', ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
                    ON CONFLICT (run_id) DO UPDATE SET
                        namespace = excluded.namespace,
                        env = excluded.env,
                        trace_mode = excluded.trace_mode,
                        virtual_users = excluded.virtual_users,
                        plan_json = excluded.plan_json,
                        replayed_from_run_id = COALESCE(excluded.replayed_from_run_id, runs.replayed_from_run_id),
                        test_case_id = COALESCE(excluded.test_case_id, runs.test_case_id),
                        test_case_version = COALESCE(excluded.test_case_version, runs.test_case_version),
                        suite_run_id = COALESCE(excluded.suite_run_id, runs.suite_run_id),
                        schedule_id = COALESCE(excluded.schedule_id, runs.schedule_id),
                        submitted_at = COALESCE(excluded.submitted_at, runs.submitted_at),
                        updated_at = excluded.updated_at
                    "#,
                )
                .bind(run_id)
                .bind(&meta.namespace)
                .bind(&meta.env)
                .bind(&meta.trace_mode)
                .bind(meta.virtual_users)
                .bind(plan_json)
                .bind(&meta.replayed_from_run_id)
                .bind(&meta.test_case_id)
                .bind(meta.test_case_version)
                .bind(&meta.suite_run_id)
                .bind(&meta.schedule_id)
                .bind(meta.submitted_at.map(fmt_ts))
                .bind(fmt_ts(now))
                .execute(pool)
                .await?;
            }
            SqlBackend::Postgres(pool) => {
                sqlx::query(
                    r#"
                    INSERT INTO runs (
                        run_id, namespace, env, state, state_json, trace_mode, virtual_users,
                        plan_json, replayed_from_run_id, test_case_id, test_case_version,
                        suite_run_id, schedule_id, submitted_at, updated_at
                    )
                    VALUES ($1, $2, $3, 'Submitted', '"Submitted"', $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
                    ON CONFLICT (run_id) DO UPDATE SET
                        namespace = EXCLUDED.namespace,
                        env = EXCLUDED.env,
                        trace_mode = EXCLUDED.trace_mode,
                        virtual_users = EXCLUDED.virtual_users,
                        plan_json = EXCLUDED.plan_json,
                        replayed_from_run_id = COALESCE(EXCLUDED.replayed_from_run_id, runs.replayed_from_run_id),
                        test_case_id = COALESCE(EXCLUDED.test_case_id, runs.test_case_id),
                        test_case_version = COALESCE(EXCLUDED.test_case_version, runs.test_case_version),
                        suite_run_id = COALESCE(EXCLUDED.suite_run_id, runs.suite_run_id),
                        schedule_id = COALESCE(EXCLUDED.schedule_id, runs.schedule_id),
                        submitted_at = COALESCE(EXCLUDED.submitted_at, runs.submitted_at),
                        updated_at = EXCLUDED.updated_at
                    "#,
                )
                .bind(run_id)
                .bind(&meta.namespace)
                .bind(&meta.env)
                .bind(&meta.trace_mode)
                .bind(meta.virtual_users)
                .bind(plan_json)
                .bind(&meta.replayed_from_run_id)
                .bind(&meta.test_case_id)
                .bind(meta.test_case_version)
                .bind(&meta.suite_run_id)
                .bind(&meta.schedule_id)
                .bind(meta.submitted_at)
                .bind(now)
                .execute(pool)
                .await?;
            }
        }
        Ok(())
    }

    pub(super) async fn get_run_impl(&self, run_id: &str) -> Result<Option<String>> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let row = sqlx::query("SELECT plan_json FROM runs WHERE run_id = ?1")
                    .bind(run_id)
                    .fetch_optional(pool)
                    .await?;
                Ok(row.and_then(|r| r.get::<Option<String>, _>("plan_json")))
            }
            SqlBackend::Postgres(pool) => {
                let row = sqlx::query("SELECT plan_json FROM runs WHERE run_id = $1")
                    .bind(run_id)
                    .fetch_optional(pool)
                    .await?;
                Ok(row.and_then(|r| r.get::<Option<String>, _>("plan_json")))
            }
        }
    }

    pub(super) async fn set_run_state_impl(&self, run_id: &str, state_json: &str) -> Result<()> {
        let (state, state_reason) = normalize_state_fields(state_json);
        let now = Utc::now();
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                sqlx::query(
                    r#"
                    INSERT INTO runs (run_id, namespace, env, state, state_reason, state_json, trace_mode, virtual_users, updated_at)
                    VALUES (?1, '', 'default', ?2, ?3, ?4, 'full', 1, ?5)
                    ON CONFLICT (run_id) DO UPDATE SET
                        state = excluded.state,
                        state_reason = excluded.state_reason,
                        state_json = excluded.state_json,
                        updated_at = excluded.updated_at
                    "#,
                )
                .bind(run_id)
                .bind(state)
                .bind(state_reason)
                .bind(state_json)
                .bind(fmt_ts(now))
                .execute(pool)
                .await?;
            }
            SqlBackend::Postgres(pool) => {
                sqlx::query(
                    r#"
                    INSERT INTO runs (run_id, namespace, env, state, state_reason, state_json, trace_mode, virtual_users, updated_at)
                    VALUES ($1, '', 'default', $2, $3, $4, 'full', 1, $5)
                    ON CONFLICT (run_id) DO UPDATE SET
                        state = EXCLUDED.state,
                        state_reason = EXCLUDED.state_reason,
                        state_json = EXCLUDED.state_json,
                        updated_at = EXCLUDED.updated_at
                    "#,
                )
                .bind(run_id)
                .bind(state)
                .bind(state_reason)
                .bind(state_json)
                .bind(now)
                .execute(pool)
                .await?;
            }
        }
        Ok(())
    }

    pub(super) async fn get_run_state_impl(&self, run_id: &str) -> Result<Option<String>> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let row = sqlx::query("SELECT state_json FROM runs WHERE run_id = ?1")
                    .bind(run_id)
                    .fetch_optional(pool)
                    .await?;
                Ok(row.and_then(|r| r.get::<Option<String>, _>("state_json")))
            }
            SqlBackend::Postgres(pool) => {
                let row = sqlx::query("SELECT state_json FROM runs WHERE run_id = $1")
                    .bind(run_id)
                    .fetch_optional(pool)
                    .await?;
                Ok(row.and_then(|r| r.get::<Option<String>, _>("state_json")))
            }
        }
    }

    pub(super) async fn set_run_meta_impl(&self, run_id: &str, meta_json: &str) -> Result<()> {
        let meta_val: serde_json::Value =
            serde_json::from_str(meta_json).unwrap_or(serde_json::Value::Null);
        let started_at = parse_optional_datetime(meta_val.get("started_at"));
        let completed_at = parse_optional_datetime(meta_val.get("completed_at"));
        let elapsed_ms = meta_val.get("elapsed_ms").and_then(|v| v.as_i64());
        let now = Utc::now();

        self.ensure_run_stub(run_id).await?;
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                sqlx::query(
                    r#"
                    UPDATE runs
                    SET meta_json = ?2,
                        started_at = COALESCE(?3, started_at),
                        completed_at = COALESCE(?4, completed_at),
                        elapsed_ms = COALESCE(?5, elapsed_ms),
                        updated_at = ?6
                    WHERE run_id = ?1
                    "#,
                )
                .bind(run_id)
                .bind(meta_json)
                .bind(started_at.map(fmt_ts))
                .bind(completed_at.map(fmt_ts))
                .bind(elapsed_ms)
                .bind(fmt_ts(now))
                .execute(pool)
                .await?;
            }
            SqlBackend::Postgres(pool) => {
                sqlx::query(
                    r#"
                    UPDATE runs
                    SET meta_json = $2,
                        started_at = COALESCE($3, started_at),
                        completed_at = COALESCE($4, completed_at),
                        elapsed_ms = COALESCE($5, elapsed_ms),
                        updated_at = $6
                    WHERE run_id = $1
                    "#,
                )
                .bind(run_id)
                .bind(meta_json)
                .bind(started_at)
                .bind(completed_at)
                .bind(elapsed_ms)
                .bind(now)
                .execute(pool)
                .await?;
            }
        }
        Ok(())
    }

    pub(super) async fn get_run_meta_impl(&self, run_id: &str) -> Result<Option<String>> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let row = sqlx::query("SELECT meta_json FROM runs WHERE run_id = ?1")
                    .bind(run_id)
                    .fetch_optional(pool)
                    .await?;
                Ok(row.and_then(|r| r.get::<Option<String>, _>("meta_json")))
            }
            SqlBackend::Postgres(pool) => {
                let row = sqlx::query("SELECT meta_json FROM runs WHERE run_id = $1")
                    .bind(run_id)
                    .fetch_optional(pool)
                    .await?;
                Ok(row.and_then(|r| r.get::<Option<String>, _>("meta_json")))
            }
        }
    }

    pub(super) async fn set_run_summary_impl(&self, run_id: &str, summary_json: &str) -> Result<()> {
        let now = Utc::now();
        self.ensure_run_stub(run_id).await?;
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                sqlx::query("UPDATE runs SET summary_json = ?2, updated_at = ?3 WHERE run_id = ?1")
                    .bind(run_id)
                    .bind(summary_json)
                    .bind(fmt_ts(now))
                    .execute(pool)
                    .await?;
            }
            SqlBackend::Postgres(pool) => {
                sqlx::query("UPDATE runs SET summary_json = $2, updated_at = $3 WHERE run_id = $1")
                    .bind(run_id)
                    .bind(summary_json)
                    .bind(now)
                    .execute(pool)
                    .await?;
            }
        }
        Ok(())
    }

    pub(super) async fn get_run_summary_impl(&self, run_id: &str) -> Result<Option<String>> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let row = sqlx::query("SELECT summary_json FROM runs WHERE run_id = ?1")
                    .bind(run_id)
                    .fetch_optional(pool)
                    .await?;
                Ok(row.and_then(|r| r.get::<Option<String>, _>("summary_json")))
            }
            SqlBackend::Postgres(pool) => {
                let row = sqlx::query("SELECT summary_json FROM runs WHERE run_id = $1")
                    .bind(run_id)
                    .fetch_optional(pool)
                    .await?;
                Ok(row.and_then(|r| r.get::<Option<String>, _>("summary_json")))
            }
        }
    }

    pub(super) async fn store_run_yaml_impl(&self, run_id: &str, yaml_content: &str) -> Result<()> {
        let now = Utc::now();
        self.ensure_run_stub(run_id).await?;
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                sqlx::query("UPDATE runs SET yaml_source = ?2, updated_at = ?3 WHERE run_id = ?1")
                    .bind(run_id)
                    .bind(yaml_content)
                    .bind(fmt_ts(now))
                    .execute(pool)
                    .await?;
            }
            SqlBackend::Postgres(pool) => {
                sqlx::query("UPDATE runs SET yaml_source = $2, updated_at = $3 WHERE run_id = $1")
                    .bind(run_id)
                    .bind(yaml_content)
                    .bind(now)
                    .execute(pool)
                    .await?;
            }
        }
        Ok(())
    }

    pub(super) async fn get_run_yaml_impl(&self, run_id: &str) -> Result<Option<String>> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let row = sqlx::query("SELECT yaml_source FROM runs WHERE run_id = ?1")
                    .bind(run_id)
                    .fetch_optional(pool)
                    .await?;
                Ok(row.and_then(|r| r.get::<Option<String>, _>("yaml_source")))
            }
            SqlBackend::Postgres(pool) => {
                let row = sqlx::query("SELECT yaml_source FROM runs WHERE run_id = $1")
                    .bind(run_id)
                    .fetch_optional(pool)
                    .await?;
                Ok(row.and_then(|r| r.get::<Option<String>, _>("yaml_source")))
            }
        }
    }

    pub(super) async fn set_vu_context_impl(
        &self,
        run_id: &str,
        vu_id: u32,
        key: &str,
        value: &str,
    ) -> Result<()> {
        self.ensure_run_stub(run_id).await?;
        let trace_key = format!("vu:{vu_id}:{key}");
        let fields = ParsedStepTraceFields::from_value(value);
        let trace = StepTraceRecord {
            run_id: run_id.to_string(),
            trace_key,
            vu_id,
            iteration: u64::try_from(fields.iteration).unwrap_or(0),
            task_id: fields.task_id,
            step_name: fields.step_name,
            retry_attempt: u32::try_from(fields.retry_attempt).unwrap_or(1),
            status: fields.status,
            latency_ms: u64::try_from(fields.latency_ms).unwrap_or(0),
            executed_at: fields.executed_at,
            result_json: value.to_string(),
            shard_id: String::new(),
            shard_epoch: 1,
        };
        self.insert_step_trace_impl(&trace).await
    }

    pub(super) async fn get_vu_context_impl(
        &self,
        run_id: &str,
        vu_id: u32,
        key: &str,
    ) -> Result<Option<String>> {
        let trace_key = format!("vu:{vu_id}:{key}");
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let row = sqlx::query(
                    "SELECT result_json FROM step_traces WHERE run_id = ?1 AND trace_key = ?2",
                )
                .bind(run_id)
                .bind(trace_key)
                .fetch_optional(pool)
                .await?;
                Ok(row.map(|r| r.get::<String, _>("result_json")))
            }
            SqlBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "SELECT result_json FROM step_traces WHERE run_id = $1 AND trace_key = $2",
                )
                .bind(run_id)
                .bind(trace_key)
                .fetch_optional(pool)
                .await?;
                Ok(row.map(|r| r.get::<String, _>("result_json")))
            }
        }
    }

    pub(super) async fn get_run_results_impl(&self, run_id: &str) -> Result<Vec<String>> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let rows = sqlx::query(
                    "SELECT result_json FROM step_traces WHERE run_id = ?1 AND status != 'Context' ORDER BY id ASC",
                )
                .bind(run_id)
                .fetch_all(pool)
                .await?;
                Ok(rows
                    .into_iter()
                    .map(|r| r.get::<String, _>("result_json"))
                    .filter(|s| s.contains("\"task_id\"") && s.contains("\"status\""))
                    .collect())
            }
            SqlBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT result_json FROM step_traces WHERE run_id = $1 AND status != 'Context' ORDER BY id ASC",
                )
                .bind(run_id)
                .fetch_all(pool)
                .await?;
                Ok(rows
                    .into_iter()
                    .map(|r| r.get::<String, _>("result_json"))
                    .filter(|s| s.contains("\"task_id\"") && s.contains("\"status\""))
                    .collect())
            }
        }
    }

    pub(super) async fn list_runs_impl(&self) -> Result<Vec<String>> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let rows = sqlx::query(
                    "SELECT run_id FROM runs WHERE plan_json IS NOT NULL AND plan_json != '' ORDER BY run_id ASC",
                )
                .fetch_all(pool)
                .await?;
                Ok(rows
                    .into_iter()
                    .map(|r| r.get::<String, _>("run_id"))
                    .collect())
            }
            SqlBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT run_id FROM runs WHERE plan_json IS NOT NULL AND plan_json != '' ORDER BY run_id ASC",
                )
                .fetch_all(pool)
                .await?;
                Ok(rows
                    .into_iter()
                    .map(|r| r.get::<String, _>("run_id"))
                    .collect())
            }
        }
    }

    pub(super) async fn inspect_run_summary_impl(&self, run_id: &str) -> Result<RunListItem> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let row = sqlx::query(
                    r#"
                    SELECT run_id, namespace, env, state_json, started_at, completed_at,
                           submitted_at, elapsed_ms, (yaml_source IS NOT NULL) AS replayable,
                           test_case_id, test_case_version, suite_run_id, schedule_id
                    FROM runs WHERE run_id = ?1
                    "#,
                )
                .bind(run_id)
                .fetch_optional(pool)
                .await?;
                let Some(r) = row else {
                    return Ok(empty_run_list_item(run_id));
                };
                Ok(row_to_run_list_item_sqlite(&r))
            }
            SqlBackend::Postgres(pool) => {
                let row = sqlx::query(
                    r#"
                    SELECT run_id, namespace, env, state_json, started_at, completed_at,
                           submitted_at, elapsed_ms, (yaml_source IS NOT NULL) AS replayable,
                           test_case_id, test_case_version, suite_run_id, schedule_id
                    FROM runs WHERE run_id = $1
                    "#,
                )
                .bind(run_id)
                .fetch_optional(pool)
                .await?;
                let Some(r) = row else {
                    return Ok(empty_run_list_item(run_id));
                };
                Ok(row_to_run_list_item_postgres(&r))
            }
        }
    }

    pub(super) async fn list_runs_paginated_impl(&self, filter: &RunListFilter) -> Result<PaginatedRuns> {
        let nf = NormalizedFilters::from_filter(filter);
        match &self.backend {
            SqlBackend::Sqlite(pool) => list_runs_paginated_sqlite(pool, &nf).await,
            SqlBackend::Postgres(pool) => list_runs_paginated_postgres(pool, &nf).await,
        }
    }

    pub(super) async fn delete_run_impl(&self, run_id: &str) -> Result<bool> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let res = sqlx::query("DELETE FROM runs WHERE run_id = ?1")
                    .bind(run_id)
                    .execute(pool)
                    .await?;
                Ok(res.rows_affected() > 0)
            }
            SqlBackend::Postgres(pool) => {
                let res = sqlx::query("DELETE FROM runs WHERE run_id = $1")
                    .bind(run_id)
                    .execute(pool)
                    .await?;
                Ok(res.rows_affected() > 0)
            }
        }
    }

    pub(super) async fn prune_runs_impl(
        &self,
        ttl: Option<Duration>,
        max_runs: Option<usize>,
        now: DateTime<Utc>,
    ) -> Result<RetentionPruneReport> {
        let ttl_chrono =
            ttl.map(|d| chrono::Duration::from_std(d).unwrap_or(chrono::Duration::MAX));

        type PruneCandidate = (String, Option<DateTime<Utc>>);
        let (scanned, skipped_active, candidates): (usize, usize, Vec<PruneCandidate>) = match &self
            .backend
        {
            SqlBackend::Sqlite(pool) => {
                let rows = sqlx::query(
                    r#"
                    SELECT run_id, state, COALESCE(completed_at, started_at, submitted_at) AS anchor_ts
                    FROM runs
                    WHERE plan_json IS NOT NULL AND plan_json != ''
                    ORDER BY COALESCE(completed_at, started_at, submitted_at, '') DESC, run_id DESC
                    "#,
                )
                .fetch_all(pool)
                .await?;
                let scanned = rows.len();
                let mut skipped_active = 0usize;
                let mut candidates = Vec::new();
                for r in rows {
                    let state: String = r.get("state");
                    if is_active_state_str(&state) {
                        skipped_active += 1;
                        continue;
                    }
                    let anchor = parse_opt_ts(r.get("anchor_ts"));
                    candidates.push((r.get::<String, _>("run_id"), anchor));
                }
                (scanned, skipped_active, candidates)
            }
            SqlBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    r#"
                    SELECT run_id, state, COALESCE(completed_at, started_at, submitted_at) AS anchor_ts
                    FROM runs
                    WHERE plan_json IS NOT NULL AND plan_json != ''
                    ORDER BY COALESCE(completed_at, started_at, submitted_at) DESC NULLS LAST, run_id DESC
                    "#,
                )
                .fetch_all(pool)
                .await?;
                let scanned = rows.len();
                let mut skipped_active = 0usize;
                let mut candidates = Vec::new();
                for r in rows {
                    let state: String = r.get("state");
                    if is_active_state_str(&state) {
                        skipped_active += 1;
                        continue;
                    }
                    let anchor: Option<DateTime<Utc>> = r.get("anchor_ts");
                    candidates.push((r.get::<String, _>("run_id"), anchor));
                }
                (scanned, skipped_active, candidates)
            }
        };

        let mut kept: Vec<String> = Vec::new();
        let mut to_delete: Vec<String> = Vec::new();
        for (run_id, anchor) in candidates {
            if let (Some(max_age), Some(ts)) = (ttl_chrono, anchor)
                && now - ts >= max_age
            {
                to_delete.push(run_id);
                continue;
            }
            kept.push(run_id);
        }

        if let Some(max_keep) = max_runs
            && kept.len() > max_keep
        {
            to_delete.extend(kept.into_iter().skip(max_keep));
        }

        let mut deleted = 0usize;
        if !to_delete.is_empty() {
            match &self.backend {
                SqlBackend::Sqlite(pool) => {
                    let mut tx = pool.begin().await?;
                    for run_id in to_delete {
                        let res = sqlx::query("DELETE FROM runs WHERE run_id = ?1")
                            .bind(run_id)
                            .execute(&mut *tx)
                            .await?;
                        if res.rows_affected() > 0 {
                            deleted += 1;
                        }
                    }
                    tx.commit().await?;
                }
                SqlBackend::Postgres(pool) => {
                    let mut tx = pool.begin().await?;
                    for run_id in to_delete {
                        let res = sqlx::query("DELETE FROM runs WHERE run_id = $1")
                            .bind(run_id)
                            .execute(&mut *tx)
                            .await?;
                        if res.rows_affected() > 0 {
                            deleted += 1;
                        }
                    }
                    tx.commit().await?;
                }
            }
        }

        Ok(RetentionPruneReport {
            scanned,
            deleted,
            skipped_active,
        })
    }

}

fn is_active_state_str(state: &str) -> bool {
    state.eq_ignore_ascii_case("submitted")
        || state.eq_ignore_ascii_case("compiling")
        || state.eq_ignore_ascii_case("pending")
        || state.eq_ignore_ascii_case("queued")
        || state.eq_ignore_ascii_case("running")
}

fn empty_run_list_item(run_id: &str) -> RunListItem {
    RunListItem {
        run_id: run_id.to_string(),
        namespace: String::new(),
        env: "default".to_string(),
        state: serde_json::Value::String("Unknown".to_string()),
        started_at: None,
        completed_at: None,
        elapsed_ms: None,
        replayable: false,
        test_case_id: None,
        test_case_version: None,
        suite_run_id: None,
        schedule_id: None,
        progress: None,
    }
}

fn extract_active_progress_from_summary(
    state: &serde_json::Value,
    summary_json: Option<&str>,
) -> Option<crate::engine::state::RunProgress> {
    let state_label = state.as_str().unwrap_or("");
    if !is_active_state_str(state_label) {
        return None;
    }
    let raw = summary_json?.trim();
    if raw.is_empty() {
        return None;
    }
    let val: serde_json::Value = serde_json::from_str(raw).ok()?;
    let progress_val = val.get("progress")?;
    serde_json::from_value(progress_val.clone()).ok()
}

fn row_to_run_list_item_sqlite(r: &sqlx::sqlite::SqliteRow) -> RunListItem {
    let state_json: String = r.get("state_json");
    let state = match serde_json::from_str(&state_json) {
        Ok(v) => v,
        Err(_) => serde_json::Value::String(state_json),
    };
    let started_at =
        parse_opt_ts(r.get("started_at")).or_else(|| parse_opt_ts(r.get("submitted_at")));
    let completed_at = parse_opt_ts(r.get("completed_at"));
    let elapsed_ms = r
        .get::<Option<i64>, _>("elapsed_ms")
        .and_then(|v| u64::try_from(v).ok());
    let test_case_version = r
        .get::<Option<i64>, _>("test_case_version")
        .and_then(|v| u32::try_from(v).ok());
    let summary_json: Option<String> = r.try_get("summary_json").ok().flatten();
    let progress = extract_active_progress_from_summary(&state, summary_json.as_deref());
    RunListItem {
        run_id: r.get("run_id"),
        namespace: r.get("namespace"),
        env: r.get("env"),
        state,
        started_at,
        completed_at,
        elapsed_ms,
        replayable: r.get::<i32, _>("replayable") != 0,
        test_case_id: r.get("test_case_id"),
        test_case_version,
        suite_run_id: r.get("suite_run_id"),
        schedule_id: r.get("schedule_id"),
        progress,
    }
}

fn row_to_run_list_item_postgres(r: &sqlx::postgres::PgRow) -> RunListItem {
    let state_json: String = r.get("state_json");
    let state = match serde_json::from_str(&state_json) {
        Ok(v) => v,
        Err(_) => serde_json::Value::String(state_json),
    };
    let started_at: Option<DateTime<Utc>> = r
        .get::<Option<DateTime<Utc>>, _>("started_at")
        .or_else(|| r.get("submitted_at"));
    let completed_at: Option<DateTime<Utc>> = r.get("completed_at");
    let elapsed_ms = r
        .get::<Option<i64>, _>("elapsed_ms")
        .and_then(|v| u64::try_from(v).ok());
    let test_case_version = r
        .get::<Option<i32>, _>("test_case_version")
        .and_then(|v| u32::try_from(v).ok());
    let summary_json: Option<String> = r.try_get("summary_json").ok().flatten();
    let progress = extract_active_progress_from_summary(&state, summary_json.as_deref());
    RunListItem {
        run_id: r.get("run_id"),
        namespace: r.get("namespace"),
        env: r.get("env"),
        state,
        started_at,
        completed_at,
        elapsed_ms,
        replayable: r.get("replayable"),
        test_case_id: r.get("test_case_id"),
        test_case_version,
        suite_run_id: r.get("suite_run_id"),
        schedule_id: r.get("schedule_id"),
        progress,
    }
}


fn push_sqlite_filters<'a>(qb: &mut QueryBuilder<'a, sqlx::Sqlite>, nf: &'a NormalizedFilters) {
    qb.push(" WHERE plan_json IS NOT NULL AND plan_json != ''");
    if let (Some(exact), Some(like_pat)) = (&nf.ns_exact, &nf.ns_like) {
        qb.push(" AND (namespace = ");
        qb.push_bind(exact.as_str());
        qb.push(" OR namespace LIKE ");
        qb.push_bind(like_pat.as_str());
        qb.push(" ESCAPE '\\')");
    }
    if let Some(st) = &nf.state_mode {
        match st {
            StateFilterMode::Active => {
                qb.push(" AND state IN ('Submitted', 'Compiling', 'Pending', 'Queued', 'Running')");
            }
            StateFilterMode::ExactLower(target) => {
                qb.push(" AND LOWER(state) = ");
                qb.push_bind(target.as_str());
            }
        }
    }
    if let Some(env) = &nf.env_lower {
        qb.push(" AND LOWER(env) = ");
        qb.push_bind(env.as_str());
    }
    if let Some(tc) = &nf.test_case_id {
        qb.push(" AND test_case_id = ");
        qb.push_bind(tc.as_str());
    }
    if let Some(sr) = &nf.suite_run_id {
        qb.push(" AND suite_run_id = ");
        qb.push_bind(sr.as_str());
    }
    if let Some(sc) = &nf.schedule_id {
        qb.push(" AND schedule_id = ");
        qb.push_bind(sc.as_str());
    }
}

fn push_postgres_filters<'a>(qb: &mut QueryBuilder<'a, sqlx::Postgres>, nf: &'a NormalizedFilters) {
    qb.push(" WHERE plan_json IS NOT NULL AND plan_json != ''");
    if let (Some(exact), Some(like_pat)) = (&nf.ns_exact, &nf.ns_like) {
        qb.push(" AND (namespace = ");
        qb.push_bind(exact.as_str());
        qb.push(" OR namespace LIKE ");
        qb.push_bind(like_pat.as_str());
        qb.push(" ESCAPE '\\')");
    }
    if let Some(st) = &nf.state_mode {
        match st {
            StateFilterMode::Active => {
                qb.push(" AND state IN ('Submitted', 'Compiling', 'Pending', 'Queued', 'Running')");
            }
            StateFilterMode::ExactLower(target) => {
                qb.push(" AND LOWER(state) = ");
                qb.push_bind(target.as_str());
            }
        }
    }
    if let Some(env) = &nf.env_lower {
        qb.push(" AND LOWER(env) = ");
        qb.push_bind(env.as_str());
    }
    if let Some(tc) = &nf.test_case_id {
        qb.push(" AND test_case_id = ");
        qb.push_bind(tc.as_str());
    }
    if let Some(sr) = &nf.suite_run_id {
        qb.push(" AND suite_run_id = ");
        qb.push_bind(sr.as_str());
    }
    if let Some(sc) = &nf.schedule_id {
        qb.push(" AND schedule_id = ");
        qb.push_bind(sc.as_str());
    }
}

async fn list_runs_paginated_sqlite(
    pool: &SqlitePool,
    nf: &NormalizedFilters,
) -> Result<PaginatedRuns> {
    let mut count_qb = QueryBuilder::<sqlx::Sqlite>::new("SELECT COUNT(*) AS cnt FROM runs");
    push_sqlite_filters(&mut count_qb, nf);
    let total_i64: i64 = count_qb.build().fetch_one(pool).await?.get("cnt");
    let total = usize::try_from(total_i64).unwrap_or(0);

    let mut data_qb = QueryBuilder::<sqlx::Sqlite>::new(
        r#"
        SELECT run_id, namespace, env, state_json, started_at, completed_at,
               submitted_at, elapsed_ms, (yaml_source IS NOT NULL) AS replayable,
               test_case_id, test_case_version, suite_run_id, schedule_id, summary_json
        FROM runs
        "#,
    );
    push_sqlite_filters(&mut data_qb, nf);
    data_qb.push(" ORDER BY COALESCE(started_at, submitted_at, '') DESC, run_id DESC LIMIT ");
    data_qb.push_bind(nf.limit);
    data_qb.push(" OFFSET ");
    data_qb.push_bind(nf.offset);

    let rows = data_qb.build().fetch_all(pool).await?;
    let items = rows.iter().map(row_to_run_list_item_sqlite).collect();

    Ok(PaginatedRuns {
        items,
        total,
        limit: usize::try_from(nf.limit).unwrap_or(50),
        offset: usize::try_from(nf.offset).unwrap_or(0),
    })
}

async fn list_runs_paginated_postgres(
    pool: &PgPool,
    nf: &NormalizedFilters,
) -> Result<PaginatedRuns> {
    let mut count_qb = QueryBuilder::<sqlx::Postgres>::new("SELECT COUNT(*) AS cnt FROM runs");
    push_postgres_filters(&mut count_qb, nf);
    let total_i64: i64 = count_qb.build().fetch_one(pool).await?.get("cnt");
    let total = usize::try_from(total_i64).unwrap_or(0);

    let mut data_qb = QueryBuilder::<sqlx::Postgres>::new(
        r#"
        SELECT run_id, namespace, env, state_json, started_at, completed_at,
               submitted_at, elapsed_ms, (yaml_source IS NOT NULL) AS replayable,
               test_case_id, test_case_version, suite_run_id, schedule_id, summary_json
        FROM runs
        "#,
    );
    push_postgres_filters(&mut data_qb, nf);
    data_qb
        .push(" ORDER BY COALESCE(started_at, submitted_at) DESC NULLS LAST, run_id DESC LIMIT ");
    data_qb.push_bind(nf.limit);
    data_qb.push(" OFFSET ");
    data_qb.push_bind(nf.offset);

    let rows = data_qb.build().fetch_all(pool).await?;
    let items = rows.iter().map(row_to_run_list_item_postgres).collect();

    Ok(PaginatedRuns {
        items,
        total,
        limit: usize::try_from(nf.limit).unwrap_or(50),
        offset: usize::try_from(nf.offset).unwrap_or(0),
    })
}

