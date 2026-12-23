use crate::cluster::{LEADER_LEASE_TTL_SECS, LEASE_SCHEDULER};
use crate::engine::storage::ControlPlaneStore;
use crate::testcases::models::{
    ScheduleExecutionRecord, ScheduleKind, ScheduleRecord, ScheduleTarget, compute_next_fire_time,
};
use crate::testcases::suite_runner::{
    LaunchError, RunTestCaseOptions, TestExecutionContext, launch_suite_run, launch_test_case_run,
};
use chrono::{DateTime, Utc};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tracing::warn;
use uuid::Uuid;

/// Evaluates recurring cron and one-time schedules with overlap, restart-misfire, and 429 handling.
#[derive(Clone)]
pub struct TestScheduler {
    ctx: TestExecutionContext,
    retry_backoff_ms: Vec<u64>,
}

impl TestScheduler {
    #[must_use]
    pub fn new(ctx: TestExecutionContext) -> Self {
        Self {
            ctx,
            retry_backoff_ms: vec![50, 100, 200],
        }
    }

    #[must_use]
    pub fn with_retry_backoff_ms(mut self, backoff_ms: Vec<u64>) -> Self {
        self.retry_backoff_ms = backoff_ms;
        self
    }

    fn record_outcome(&self, target_type: &str, outcome: &str) {
        if let Some(prom) = &self.ctx.prometheus {
            prom.record_scheduled_run(target_type, outcome);
        }
    }

    fn clear_stale_active_run(&self, sched: &mut ScheduleRecord) {
        if let Some(active_id) = sched.active_run_id.as_deref()
            && !self.ctx.testcases.is_run_still_active(active_id)
        {
            sched.active_run_id = None;
        }
    }

    /// Reconciles enabled schedules on server startup: skips past missed ticks rather than bursting.
    pub fn reconcile_on_startup(&self, now: DateTime<Utc>) {
        let Ok(schedules) = self.ctx.testcases.list_schedules() else {
            return;
        };

        for mut sched in schedules {
            self.clear_stale_active_run(&mut sched);
            if !sched.enabled {
                let _ = self.ctx.testcases.put_schedule(&sched);
                continue;
            }
            if let Some(next_at) = sched.next_run_at
                && next_at < now
            {
                let target_type = sched.target.target_type();
                warn!(
                    schedule_id = %sched.id,
                    schedule_name = %sched.name,
                    missed_at = %next_at,
                    "skipping missed scheduled trigger after server restart"
                );
                let _ = self
                    .ctx
                    .testcases
                    .record_schedule_execution(&ScheduleExecutionRecord {
                        exec_id: Uuid::new_v4().to_string(),
                        schedule_id: sched.id.clone(),
                        fired_at: now,
                        outcome: "missed_on_restart".to_string(),
                        run_id: None,
                        suite_run_id: None,
                        detail: Some(format!("Missed scheduled tick at {next_at}")),
                    });
                self.record_outcome(target_type, "missed_on_restart");
                sched.last_outcome = Some("missed_on_restart".to_string());
                match &sched.kind {
                    ScheduleKind::Once { .. } => {
                        sched.enabled = false;
                        sched.next_run_at = None;
                    }
                    ScheduleKind::Cron { .. } => {
                        sched.next_run_at =
                            compute_next_fire_time(&sched.kind, &sched.timezone, now)
                                .ok()
                                .flatten();
                    }
                }
                sched.updated_at = now;
                let _ = self.ctx.testcases.put_schedule(&sched);
            } else {
                let _ = self.ctx.testcases.put_schedule(&sched);
            }
        }
    }

    /// Evaluates every enabled schedule due at or before `now`.
    #[hotpath::measure]
    pub async fn tick_once(&self, now: DateTime<Utc>) {
        let Ok(schedules) = self.ctx.testcases.list_schedules() else {
            return;
        };

        for mut sched in schedules {
            if !sched.enabled {
                continue;
            }
            let Some(next_at) = sched.next_run_at else {
                continue;
            };
            if next_at > now {
                continue;
            }
            self.evaluate_due_schedule(&mut sched, now).await;
        }
    }

    async fn evaluate_due_schedule(&self, sched: &mut ScheduleRecord, now: DateTime<Utc>) {
        let target_type = sched.target.target_type();
        self.clear_stale_active_run(sched);

        if let Some(active_id) = sched.active_run_id.clone() {
            let _ = self
                .ctx
                .testcases
                .record_schedule_execution(&ScheduleExecutionRecord {
                    exec_id: Uuid::new_v4().to_string(),
                    schedule_id: sched.id.clone(),
                    fired_at: now,
                    outcome: "skipped_overlap".to_string(),
                    run_id: Some(active_id.clone()),
                    suite_run_id: None,
                    detail: Some(format!("Prior run '{active_id}' is still active")),
                });
            self.record_outcome(target_type, "skipped_overlap");
            sched.last_outcome = Some("skipped_overlap".to_string());
            self.advance_next_fire_time(sched, now);
            let _ = self.ctx.testcases.put_schedule(sched);
            return;
        }

        let mut last_err: Option<LaunchError> = None;
        let attempts = self.retry_backoff_ms.len() + 1;
        for attempt_idx in 0..attempts {
            match self.launch_target(sched).await {
                Ok((run_id, suite_run_id, active_id)) => {
                    let _ =
                        self.ctx
                            .testcases
                            .record_schedule_execution(&ScheduleExecutionRecord {
                                exec_id: Uuid::new_v4().to_string(),
                                schedule_id: sched.id.clone(),
                                fired_at: now,
                                outcome: "triggered".to_string(),
                                run_id: run_id.clone(),
                                suite_run_id: suite_run_id.clone(),
                                detail: None,
                            });
                    self.record_outcome(target_type, "triggered");
                    sched.last_run_at = Some(now);
                    sched.last_outcome = Some("triggered".to_string());
                    sched.last_run_id = run_id.or(sched.last_run_id.clone());
                    sched.last_suite_run_id = suite_run_id.or(sched.last_suite_run_id.clone());
                    sched.active_run_id = Some(active_id);
                    self.advance_next_fire_time(sched, now);
                    let _ = self.ctx.testcases.put_schedule(sched);
                    return;
                }
                Err(LaunchError::LimiterExceeded(e)) => {
                    last_err = Some(LaunchError::LimiterExceeded(e));
                    if attempt_idx < self.retry_backoff_ms.len() {
                        let delay_ms = self.retry_backoff_ms[attempt_idx];
                        if delay_ms > 0 {
                            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                        }
                    }
                }
                Err(other) => {
                    last_err = Some(other);
                    break;
                }
            }
        }

        let (outcome, detail) = match last_err {
            Some(LaunchError::LimiterExceeded(e)) => ("throttled", e.to_string()),
            Some(other) => ("failed", other.to_string()),
            None => ("failed", "Unknown schedule launch failure".to_string()),
        };
        let _ = self
            .ctx
            .testcases
            .record_schedule_execution(&ScheduleExecutionRecord {
                exec_id: Uuid::new_v4().to_string(),
                schedule_id: sched.id.clone(),
                fired_at: now,
                outcome: outcome.to_string(),
                run_id: None,
                suite_run_id: None,
                detail: Some(detail),
            });
        self.record_outcome(target_type, outcome);
        sched.last_outcome = Some(outcome.to_string());
        self.advance_next_fire_time(sched, now);
        let _ = self.ctx.testcases.put_schedule(sched);
    }

    async fn launch_target(
        &self,
        sched: &ScheduleRecord,
    ) -> Result<(Option<String>, Option<String>, String), LaunchError> {
        match &sched.target {
            ScheduleTarget::TestCase { test_case_id } => {
                let launched = launch_test_case_run(
                    &self.ctx,
                    test_case_id,
                    RunTestCaseOptions {
                        env: sched.env_override.clone(),
                        schedule_id: Some(sched.id.clone()),
                        ..Default::default()
                    },
                )
                .await?;
                let run_id = launched.run_id.clone();
                Ok((Some(run_id.clone()), None, run_id))
            }
            ScheduleTarget::Suite { suite_id } => {
                let suite = self.ctx.testcases.get_suite(suite_id)?;
                let (suite_run, _jh) = launch_suite_run(
                    &self.ctx,
                    &suite,
                    sched.env_override.clone(),
                    Some(sched.id.clone()),
                )
                .await?;
                let sr_id = suite_run.suite_run_id.clone();
                Ok((None, Some(sr_id.clone()), sr_id))
            }
        }
    }

    fn advance_next_fire_time(&self, sched: &mut ScheduleRecord, now: DateTime<Utc>) {
        match &sched.kind {
            ScheduleKind::Once { .. } => {
                sched.enabled = false;
                sched.next_run_at = None;
            }
            ScheduleKind::Cron { .. } => {
                sched.next_run_at = compute_next_fire_time(&sched.kind, &sched.timezone, now)
                    .ok()
                    .flatten();
            }
        }
        sched.updated_at = now;
    }

    /// Evaluates one tick when holding the distributed `scheduler` leader lease.
    #[hotpath::measure]
    pub async fn tick_with_leader_lease(
        &self,
        manager_id: &str,
        leader_flag: &AtomicBool,
        reconciled: &AtomicBool,
        now: DateTime<Utc>,
    ) -> bool {
        let acquired = match self
            .ctx
            .store
            .try_acquire_lease(LEASE_SCHEDULER, manager_id, LEADER_LEASE_TTL_SECS, now)
            .await
        {
            Ok(flag) => flag,
            Err(e) => {
                warn!(manager_id = %manager_id, "scheduler leader lease check failed: {e}");
                false
            }
        };
        leader_flag.store(acquired, Ordering::SeqCst);
        if acquired {
            if !reconciled.swap(true, Ordering::SeqCst) {
                self.reconcile_on_startup(now);
            }
            self.tick_once(now).await;
        } else {
            reconciled.store(false, Ordering::SeqCst);
        }
        acquired
    }

    /// Background 1-second tick loop guarded by distributed `scheduler` leader election.
    pub async fn run_loop_with_lease(&self, manager_id: String, leader_flag: Arc<AtomicBool>) {
        self.run_loop_with_lease_cancel(
            manager_id,
            leader_flag,
            tokio_util::sync::CancellationToken::new(),
        )
        .await;
    }

    /// Background 1-second tick loop guarded by distributed `scheduler` leader election and cancellation.
    pub async fn run_loop_with_lease_cancel(
        &self,
        manager_id: String,
        leader_flag: Arc<AtomicBool>,
        cancel: tokio_util::sync::CancellationToken,
    ) {
        let reconciled = AtomicBool::new(false);
        if cancel.is_cancelled() {
            return;
        }
        self.tick_with_leader_lease(&manager_id, &leader_flag, &reconciled, Utc::now())
            .await;
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = cancel.cancelled() => break,
                _ = interval.tick() => {
                    self.tick_with_leader_lease(&manager_id, &leader_flag, &reconciled, Utc::now())
                        .await;
                }
            }
        }
    }

    /// Background 1-second tick loop for `atlasuri server`.
    pub async fn run_loop(&self) {
        self.reconcile_on_startup(Utc::now());
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            self.tick_once(Utc::now()).await;
        }
    }
}
