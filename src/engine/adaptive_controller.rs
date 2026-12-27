//! Closed-loop AIMD + binary-search adaptive load controller.
//!
//! Modulates active Virtual Users (`target_vus`) using windowed `HDRHistogram` latency,
//! error rates, and worker CPU utilization while protecting the load generator itself
//! from self-bottlenecking.

use crate::engine::state::CompiledAdaptiveConfig;
use serde::{Deserialize, Serialize};

/// Terminal or active status reported in `RunSummary.adaptive_load.status`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AdaptiveStatus {
    Probing,
    BreakpointFound,
    ClientResourceCapped,
    MaxVusReached,
    Completed,
}

/// Control action recorded for each evaluation window in `timeline`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AdaptiveAction {
    Increase,
    Hold,
    Backoff,
    Converged,
}

/// Snapshot of configured SLO thresholds persisted inside [`AdaptiveLoadSummary`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AdaptiveSloSnapshot {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_p99_ms: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_error_rate: Option<f64>,
    pub max_client_cpu: f64,
}

/// One control-loop tick recorded in `RunSummary.adaptive_load.timeline`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AdaptiveTimelinePoint {
    pub elapsed_ms: u64,
    pub target_vus: u32,
    pub active_vus: u32,
    pub window_samples: usize,
    pub achieved_rps: f64,
    pub p99_ms: f64,
    pub error_rate: f64,
    pub client_cpu: f64,
    pub action: AdaptiveAction,
    pub reason: String,
}

/// Summary persisted inside `RunSummary.adaptive_load` (matching `specs/ADAPTIVE_LOAD_SPEC.md` §2.2).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AdaptiveLoadSummary {
    pub status: AdaptiveStatus,
    pub strategy: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub breakpoint_vus: Option<u32>,
    pub peak_healthy_vus: u32,
    pub peak_achieved_rps: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_reason: Option<String>,
    pub slo: AdaptiveSloSnapshot,
    #[serde(default)]
    pub timeline: Vec<AdaptiveTimelinePoint>,
}

/// Windowed telemetry observation supplied to [`AdaptiveController::evaluate`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct WindowSample {
    pub elapsed_ms: u64,
    pub window_duration_ms: u64,
    pub active_vus: u32,
    pub window_samples: usize,
    pub p99_ms: f64,
    pub error_rate: f64,
    pub max_worker_cpu: f64,
    /// Optional pre-normalized cluster RPS (e.g. sum of per-shard `samples / bucket_duration_s`).
    /// When `Some` and finite/non-negative, overrides wall-clock `window_samples / window_duration_s`.
    pub normalized_rps: Option<f64>,
}

/// Output decision emitted by [`AdaptiveController::evaluate`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdaptiveDecision {
    pub target_vus: u32,
    pub action: AdaptiveAction,
    pub status: AdaptiveStatus,
    pub reason: String,
    pub should_stop: bool,
}

/// Closed-loop feedback controller implementing AIMD ramping, binary-search narrowing,
/// noisy-sample holds, settle cooldowns, breach confirmation, and CPU self-bottleneck capping.
#[derive(Debug, Clone)]
pub struct AdaptiveController {
    config: CompiledAdaptiveConfig,
    max_vus: u32,
    current_target_vus: u32,
    current_step_vus: u32,
    status: AdaptiveStatus,
    peak_healthy_vus: u32,
    peak_achieved_rps: f64,
    breakpoint_vus: Option<u32>,
    stop_reason: Option<String>,
    last_scale_up_elapsed_ms: Option<u64>,
    lowest_breach_vus: Option<u32>,
    ceiling_breach_count: u32,
    pending_backoff_drain: bool,
    pending_rebalance_drain: bool,
    timeline: Vec<AdaptiveTimelinePoint>,
}

impl AdaptiveController {
    /// Creates a new controller bounded by `max_vus` (clamped to at least `1`).
    #[must_use]
    pub fn new(config: CompiledAdaptiveConfig, max_vus: u32) -> Self {
        let effective_max = max_vus.max(1);
        let initial = config.initial_vus.min(effective_max).max(1);
        let step = config.step_vus.max(1);
        Self {
            config,
            max_vus: effective_max,
            current_target_vus: initial,
            current_step_vus: step,
            status: AdaptiveStatus::Probing,
            peak_healthy_vus: 0,
            peak_achieved_rps: 0.0,
            breakpoint_vus: None,
            stop_reason: None,
            last_scale_up_elapsed_ms: None,
            lowest_breach_vus: None,
            ceiling_breach_count: 0,
            pending_backoff_drain: false,
            pending_rebalance_drain: false,
            timeline: Vec::new(),
        }
    }

    /// Returns the currently commanded target Virtual User count.
    #[must_use]
    pub const fn current_target_vus(&self) -> u32 {
        self.current_target_vus
    }

    /// Marks the next evaluation window as a transitional rebalance drain (`worker_rebalance`).
    ///
    /// Called when a shard fails over, drains, or is elastically attached mid-run so handoff
    /// jitter never triggers a false SLO breach or false breakpoint lock.
    pub fn notify_rebalance(&mut self) {
        self.pending_rebalance_drain = true;
    }

    /// Returns the current controller status.
    #[must_use]
    pub const fn status(&self) -> AdaptiveStatus {
        self.status
    }

    /// Evaluates one completed telemetry window and returns the next VU target and action.
    pub fn evaluate(&mut self, sample: WindowSample) -> AdaptiveDecision {
        let achieved_rps = match sample.normalized_rps {
            Some(rps) if rps.is_finite() && rps >= 0.0 => rps,
            _ => {
                if sample.window_duration_ms == 0 {
                    0.0
                } else {
                    sample.window_samples as f64 / (sample.window_duration_ms as f64 / 1000.0)
                }
            }
        };
        let evaluated_vus = self.current_target_vus;
        let client_cpu = sanitize_fraction(sample.max_worker_cpu);
        let p99_ms = if sample.p99_ms.is_finite() && sample.p99_ms >= 0.0 {
            sample.p99_ms
        } else {
            0.0
        };
        let error_rate = sanitize_fraction(sample.error_rate);

        // Rule 0: Already converged with stop_on_breakpoint: false — hold at healthy ceiling.
        if self.status == AdaptiveStatus::BreakpointFound {
            let reason = "breakpoint_locked".to_string();
            self.push_timeline(
                sample,
                evaluated_vus,
                achieved_rps,
                p99_ms,
                error_rate,
                client_cpu,
                AdaptiveAction::Hold,
                reason.clone(),
            );
            return AdaptiveDecision {
                target_vus: self.current_target_vus,
                action: AdaptiveAction::Hold,
                status: self.status,
                reason,
                should_stop: false,
            };
        }

        // Rule 0b: Drain one stale window after a backoff scale-down so in-flight
        // requests from the higher VU level cannot contaminate the next evaluation.
        if self.pending_backoff_drain {
            self.pending_backoff_drain = false;
            let reason = "backoff_drain".to_string();
            self.push_timeline(
                sample,
                evaluated_vus,
                achieved_rps,
                p99_ms,
                error_rate,
                client_cpu,
                AdaptiveAction::Hold,
                reason.clone(),
            );
            return AdaptiveDecision {
                target_vus: self.current_target_vus,
                action: AdaptiveAction::Hold,
                status: self.status,
                reason,
                should_stop: false,
            };
        }

        // Rule 0c: Drain one transitional window after shard failover or elastic worker join
        // so handoff dips never cause false SLO breaches or false breakpoint locks.
        if self.pending_rebalance_drain {
            self.pending_rebalance_drain = false;
            let reason = "worker_rebalance".to_string();
            self.push_timeline(
                sample,
                evaluated_vus,
                achieved_rps,
                p99_ms,
                error_rate,
                client_cpu,
                AdaptiveAction::Hold,
                reason.clone(),
            );
            return AdaptiveDecision {
                target_vus: self.current_target_vus,
                action: AdaptiveAction::Hold,
                status: self.status,
                reason,
                should_stop: false,
            };
        }

        // Rule 1a: Cooldown after last scale-up (e.g. K8s HPA/KEDA warm-up).
        if self.config.settle_window_ms > 0
            && let Some(last_up) = self.last_scale_up_elapsed_ms
            && sample.elapsed_ms.saturating_sub(last_up) < self.config.settle_window_ms
        {
            let reason = "settle_window".to_string();
            self.push_timeline(
                sample,
                evaluated_vus,
                achieved_rps,
                p99_ms,
                error_rate,
                client_cpu,
                AdaptiveAction::Hold,
                reason.clone(),
            );
            return AdaptiveDecision {
                target_vus: self.current_target_vus,
                action: AdaptiveAction::Hold,
                status: self.status,
                reason,
                should_stop: false,
            };
        }

        // Rule 1b: Insufficient samples in window — hold to avoid noisy decisions.
        if sample.window_samples < self.config.min_window_samples {
            let reason = format!(
                "insufficient_samples ({} < {})",
                sample.window_samples, self.config.min_window_samples
            );
            self.push_timeline(
                sample,
                evaluated_vus,
                achieved_rps,
                p99_ms,
                error_rate,
                client_cpu,
                AdaptiveAction::Hold,
                reason.clone(),
            );
            return AdaptiveDecision {
                target_vus: self.current_target_vus,
                action: AdaptiveAction::Hold,
                status: self.status,
                reason,
                should_stop: false,
            };
        }

        // Rule 2: Self-bottleneck guardrail — never ramp further if load generator CPU is saturated.
        if client_cpu >= self.config.slo.max_client_cpu {
            self.status = AdaptiveStatus::ClientResourceCapped;
            let reason = format!(
                "client_cpu_capped ({:.1}% >= {:.1}%)",
                client_cpu * 100.0,
                self.config.slo.max_client_cpu * 100.0
            );
            self.push_timeline(
                sample,
                evaluated_vus,
                achieved_rps,
                p99_ms,
                error_rate,
                client_cpu,
                AdaptiveAction::Hold,
                reason.clone(),
            );
            return AdaptiveDecision {
                target_vus: self.current_target_vus,
                action: AdaptiveAction::Hold,
                status: self.status,
                reason,
                should_stop: false,
            };
        }

        // Rule 3: SLO breach detection.
        let p99_breach = self
            .config
            .slo
            .max_p99_ms
            .filter(|lim| p99_ms > *lim);
        let err_breach = self
            .config
            .slo
            .max_error_rate
            .filter(|lim| error_rate > *lim);

        if p99_breach.is_some() || err_breach.is_some() {
            let breach_detail = describe_breach(p99_breach, p99_ms, err_breach, error_rate);
            let current_vus = evaluated_vus;
            let min_step = self.config.min_step_vus;

            match self.lowest_breach_vus {
                Some(prev)
                    if current_vus <= prev.saturating_add(min_step)
                        && current_vus >= prev.saturating_sub(min_step) =>
                {
                    self.lowest_breach_vus = Some(prev.min(current_vus));
                    self.ceiling_breach_count = self.ceiling_breach_count.saturating_add(1);
                }
                Some(prev) if current_vus < prev => {
                    self.lowest_breach_vus = Some(current_vus);
                    self.ceiling_breach_count = 1;
                }
                Some(_) => {
                    self.ceiling_breach_count = self.ceiling_breach_count.saturating_add(1);
                }
                None => {
                    self.lowest_breach_vus = Some(current_vus);
                    self.ceiling_breach_count = 1;
                }
            }

            self.current_step_vus = (self.current_step_vus / 2).max(min_step);

            let breach_ceiling = self.lowest_breach_vus.unwrap_or(current_vus);
            let gap = breach_ceiling.saturating_sub(self.peak_healthy_vus);
            let at_initial = current_vus <= self.config.initial_vus.min(self.max_vus).max(1);
            let narrowed = self.current_step_vus <= min_step || gap <= min_step || at_initial;

            if narrowed && self.ceiling_breach_count >= self.config.confirm_breaches {
                let locked_bp = self.peak_healthy_vus;
                let stop_reason = format!(
                    "Confirmed SLO {} breach {}x at {} VUs; ceiling locked at {} VUs",
                    breach_detail, self.ceiling_breach_count, breach_ceiling, locked_bp
                );
                self.breakpoint_vus = Some(locked_bp);
                self.status = AdaptiveStatus::BreakpointFound;
                self.stop_reason = Some(stop_reason.clone());
                self.current_target_vus = locked_bp.max(1);

                self.push_timeline(
                    sample,
                    evaluated_vus,
                    achieved_rps,
                    p99_ms,
                    error_rate,
                    client_cpu,
                    AdaptiveAction::Converged,
                    stop_reason.clone(),
                );
                return AdaptiveDecision {
                    target_vus: self.current_target_vus,
                    action: AdaptiveAction::Converged,
                    status: self.status,
                    reason: stop_reason,
                    should_stop: self.config.stop_on_breakpoint,
                };
            }

            let min_vus = self.config.initial_vus.min(self.max_vus).max(1);
            let backed_off = ((f64::from(current_vus) * self.config.backoff_factor).floor() as u32)
                .clamp(min_vus, self.max_vus);
            self.current_target_vus = if backed_off == current_vus && current_vus > min_vus {
                current_vus.saturating_sub(1)
            } else {
                backed_off
            };
            self.pending_backoff_drain = self.current_target_vus < current_vus;
            self.status = AdaptiveStatus::Probing;

            let reason = format!(
                "slo_breach: {breach_detail} ({}/{} at ~{} VUs)",
                self.ceiling_breach_count, self.config.confirm_breaches, breach_ceiling
            );
            self.push_timeline(
                sample,
                evaluated_vus,
                achieved_rps,
                p99_ms,
                error_rate,
                client_cpu,
                AdaptiveAction::Backoff,
                reason.clone(),
            );
            return AdaptiveDecision {
                target_vus: self.current_target_vus,
                action: AdaptiveAction::Backoff,
                status: self.status,
                reason,
                should_stop: false,
            };
        }

        // Rule 4: Healthy window — record peak and ramp or binary-narrow.
        let current_vus = evaluated_vus;
        self.peak_healthy_vus = self.peak_healthy_vus.max(current_vus);
        if achieved_rps > self.peak_achieved_rps {
            self.peak_achieved_rps = achieved_rps;
        }
        if self.status == AdaptiveStatus::ClientResourceCapped {
            self.status = AdaptiveStatus::Probing;
        }

        let next_vus = if let Some(breach_vus) = self.lowest_breach_vus {
            if current_vus >= breach_vus {
                // Transient spike resolved or target autoscaled past prior ceiling.
                self.lowest_breach_vus = None;
                self.ceiling_breach_count = 0;
                current_vus
                    .saturating_add(self.current_step_vus)
                    .min(self.max_vus)
            } else {
                let gap = breach_vus.saturating_sub(self.peak_healthy_vus);
                if gap <= self.config.min_step_vus {
                    self.current_step_vus = self.config.min_step_vus;
                    breach_vus.min(self.max_vus)
                } else if current_vus < self.peak_healthy_vus
                    || current_vus.saturating_add(self.current_step_vus) >= breach_vus
                {
                    let half = (gap / 2).max(1);
                    self.current_step_vus = half.max(self.config.min_step_vus);
                    let upper = breach_vus
                        .saturating_sub(1)
                        .max(self.peak_healthy_vus.saturating_add(1));
                    self.peak_healthy_vus
                        .saturating_add(half)
                        .min(upper)
                        .min(self.max_vus)
                } else {
                    current_vus
                        .saturating_add(self.current_step_vus)
                        .min(self.max_vus)
                }
            }
        } else {
            current_vus
                .saturating_add(self.current_step_vus)
                .min(self.max_vus)
        };

        if next_vus <= current_vus && current_vus >= self.max_vus {
            self.status = AdaptiveStatus::MaxVusReached;
            let reason = "max_vus_reached".to_string();
            self.push_timeline(
                sample,
                evaluated_vus,
                achieved_rps,
                p99_ms,
                error_rate,
                client_cpu,
                AdaptiveAction::Hold,
                reason.clone(),
            );
            return AdaptiveDecision {
                target_vus: self.current_target_vus,
                action: AdaptiveAction::Hold,
                status: self.status,
                reason,
                should_stop: false,
            };
        }

        if next_vus > current_vus {
            self.last_scale_up_elapsed_ms = Some(sample.elapsed_ms);
        }
        self.current_target_vus = next_vus;
        let reason = "healthy_window".to_string();
        self.push_timeline(
            sample,
            evaluated_vus,
            achieved_rps,
            p99_ms,
            error_rate,
            client_cpu,
            AdaptiveAction::Increase,
            reason.clone(),
        );
        AdaptiveDecision {
            target_vus: self.current_target_vus,
            action: AdaptiveAction::Increase,
            status: self.status,
            reason,
            should_stop: false,
        }
    }

    /// Marks the controller completed if it has not already reached a terminal state.
    pub fn finalize(&mut self, fallback_reason: &str) {
        if self.status == AdaptiveStatus::Probing {
            self.status = AdaptiveStatus::Completed;
        }
        if self.stop_reason.is_none() {
            self.stop_reason = Some(fallback_reason.to_string());
        }
    }

    /// Returns a point-in-time [`AdaptiveLoadSummary`] snapshot for telemetry or persistence.
    #[must_use]
    pub fn summary(&self) -> AdaptiveLoadSummary {
        AdaptiveLoadSummary {
            status: self.status,
            strategy: self.config.strategy.as_str().to_string(),
            breakpoint_vus: self.breakpoint_vus,
            peak_healthy_vus: self.peak_healthy_vus,
            peak_achieved_rps: self.peak_achieved_rps,
            stop_reason: self.stop_reason.clone(),
            slo: AdaptiveSloSnapshot {
                max_p99_ms: self.config.slo.max_p99_ms,
                max_error_rate: self.config.slo.max_error_rate,
                max_client_cpu: self.config.slo.max_client_cpu,
            },
            timeline: self.timeline.clone(),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn push_timeline(
        &mut self,
        sample: WindowSample,
        evaluated_vus: u32,
        achieved_rps: f64,
        p99_ms: f64,
        error_rate: f64,
        client_cpu: f64,
        action: AdaptiveAction,
        reason: String,
    ) {
        self.timeline.push(AdaptiveTimelinePoint {
            elapsed_ms: sample.elapsed_ms,
            target_vus: evaluated_vus,
            active_vus: sample.active_vus,
            window_samples: sample.window_samples,
            achieved_rps,
            p99_ms,
            error_rate,
            client_cpu,
            action,
            reason,
        });
    }
}

fn sanitize_fraction(val: f64) -> f64 {
    if val.is_finite() {
        val.clamp(0.0, 1.0)
    } else {
        0.0
    }
}

fn describe_breach(
    p99_breach: Option<f64>,
    p99_ms: f64,
    err_breach: Option<f64>,
    error_rate: f64,
) -> String {
    match (p99_breach, err_breach) {
        (Some(p_lim), Some(e_lim)) => format!(
            "p99 ({p99_ms:.1}ms > {p_lim:.1}ms) and error_rate ({:.2}% > {:.2}%)",
            error_rate * 100.0,
            e_lim * 100.0
        ),
        (Some(p_lim), None) => format!("p99 ({p99_ms:.1}ms > {p_lim:.1}ms)"),
        (None, Some(e_lim)) => format!(
            "error_rate ({:.2}% > {:.2}%)",
            error_rate * 100.0,
            e_lim * 100.0
        ),
        (None, None) => "unknown".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::state::{AdaptiveStrategy, CompiledAdaptiveSlo};

    fn default_cfg() -> CompiledAdaptiveConfig {
        CompiledAdaptiveConfig {
            strategy: AdaptiveStrategy::Breakpoint,
            initial_vus: 10,
            step_vus: 15,
            min_step_vus: 2,
            backoff_factor: 0.5,
            evaluation_interval_ms: 5_000,
            settle_window_ms: 0,
            min_window_samples: 20,
            confirm_breaches: 2,
            stop_on_breakpoint: true,
            slo: CompiledAdaptiveSlo {
                max_p99_ms: Some(250.0),
                max_error_rate: Some(0.02),
                max_client_cpu: 0.85,
            },
        }
    }

    fn sample(
        elapsed_ms: u64,
        active_vus: u32,
        window_samples: usize,
        p99_ms: f64,
        error_rate: f64,
        max_worker_cpu: f64,
    ) -> WindowSample {
        WindowSample {
            elapsed_ms,
            window_duration_ms: 5_000,
            active_vus,
            window_samples,
            p99_ms,
            error_rate,
            max_worker_cpu,
            normalized_rps: None,
        }
    }

    #[test]
    fn healthy_ramp_reaches_max_vus() {
        let mut ctrl = AdaptiveController::new(default_cfg(), 40);

        let d1 = ctrl.evaluate(sample(5_000, 10, 100, 30.0, 0.0, 0.15));
        assert_eq!(d1.action, AdaptiveAction::Increase);
        assert_eq!(d1.target_vus, 25);

        let d2 = ctrl.evaluate(sample(10_000, 25, 250, 35.0, 0.0, 0.25));
        assert_eq!(d2.action, AdaptiveAction::Increase);
        assert_eq!(d2.target_vus, 40);

        let d3 = ctrl.evaluate(sample(15_000, 40, 400, 40.0, 0.0, 0.35));
        assert_eq!(d3.action, AdaptiveAction::Hold);
        assert_eq!(d3.status, AdaptiveStatus::MaxVusReached);
        assert_eq!(d3.reason, "max_vus_reached");
        assert!(!d3.should_stop);

        let summary = ctrl.summary();
        assert_eq!(summary.peak_healthy_vus, 40);
        assert_eq!(summary.breakpoint_vus, None);
        assert!((summary.peak_achieved_rps - 80.0).abs() < 1e-6);
    }

    #[test]
    fn p99_breach_backoff_and_binary_narrowing_converge_on_45_vu_cliff() {
        let mut ctrl = AdaptiveController::new(default_cfg(), 100);
        let mut elapsed = 0;
        let mut final_summary = None;

        for _ in 0..30 {
            elapsed += 5_000;
            let vus = ctrl.current_target_vus();
            let p99 = if vus > 45 { 300.0 } else { 20.0 };
            let dec = ctrl.evaluate(sample(elapsed, vus, 100, p99, 0.0, 0.20));
            if dec.should_stop {
                final_summary = Some(ctrl.summary());
                break;
            }
        }

        let summary = final_summary.expect("controller should converge on 45-VU cliff");
        assert_eq!(summary.status, AdaptiveStatus::BreakpointFound);
        let bp = summary.breakpoint_vus.expect("breakpoint_vus populated");
        assert!(
            (41..=49).contains(&bp),
            "expected breakpoint within 45 ± 4, got {bp}"
        );
        assert!(
            summary
                .timeline
                .iter()
                .any(|p| p.action == AdaptiveAction::Backoff)
        );
        assert!(
            summary
                .timeline
                .iter()
                .any(|p| p.action == AdaptiveAction::Converged)
        );
        assert!(
            summary
                .stop_reason
                .as_deref()
                .is_some_and(|r| r.contains("p99"))
        );
    }

    #[test]
    fn error_rate_breach_triggers_multiplicative_backoff_and_convergence() {
        let mut cfg = default_cfg();
        cfg.slo.max_p99_ms = None;
        cfg.slo.max_error_rate = Some(0.05);
        cfg.initial_vus = 5;
        cfg.step_vus = 10;
        cfg.min_step_vus = 2;

        let mut ctrl = AdaptiveController::new(cfg, 60);
        let d1 = ctrl.evaluate(sample(5_000, 5, 50, 20.0, 0.0, 0.1));
        assert_eq!(d1.target_vus, 15);
        let d2 = ctrl.evaluate(sample(10_000, 15, 100, 20.0, 0.25, 0.1));
        assert_eq!(d2.action, AdaptiveAction::Backoff);
        // floor(15 * 0.5) = 7
        assert_eq!(d2.target_vus, 7);

        let mut elapsed = 10_000;
        for _ in 0..20 {
            elapsed += 5_000;
            let vus = ctrl.current_target_vus();
            let err = if vus > 10 { 0.30 } else { 0.0 };
            let dec = ctrl.evaluate(sample(elapsed, vus, 80, 20.0, err, 0.1));
            if dec.should_stop {
                break;
            }
        }
        let summary = ctrl.summary();
        assert_eq!(summary.status, AdaptiveStatus::BreakpointFound);
        let bp = summary.breakpoint_vus.expect("breakpoint_vus");
        assert!((8..=12).contains(&bp), "expected ~10 VUs, got {bp}");
        assert!(
            summary
                .stop_reason
                .as_deref()
                .is_some_and(|r| r.contains("error_rate"))
        );
    }

    #[test]
    fn noisy_sample_hold_and_settle_window_hold() {
        let mut cfg = default_cfg();
        cfg.settle_window_ms = 10_000;
        cfg.min_window_samples = 30;
        let mut ctrl = AdaptiveController::new(cfg, 100);

        // First window has too few samples -> hold even if p99 is huge.
        let d_noisy = ctrl.evaluate(sample(5_000, 10, 5, 999.0, 0.9, 0.1));
        assert_eq!(d_noisy.action, AdaptiveAction::Hold);
        assert!(d_noisy.reason.contains("insufficient_samples"));
        assert_eq!(d_noisy.target_vus, 10);

        // Healthy window with enough samples -> scale up at elapsed=10s.
        let d_up = ctrl.evaluate(sample(10_000, 10, 40, 25.0, 0.0, 0.1));
        assert_eq!(d_up.action, AdaptiveAction::Increase);
        assert_eq!(d_up.target_vus, 25);

        // 5s later (< 10s settle_window) -> hold even if p99 spikes transiently.
        let d_settle = ctrl.evaluate(sample(15_000, 25, 100, 999.0, 0.5, 0.1));
        assert_eq!(d_settle.action, AdaptiveAction::Hold);
        assert_eq!(d_settle.reason, "settle_window");
        assert_eq!(d_settle.target_vus, 25);

        // At elapsed=20s (10s elapsed since scale-up) -> resumes normal evaluation.
        let d_after = ctrl.evaluate(sample(20_000, 25, 100, 30.0, 0.0, 0.1));
        assert_eq!(d_after.action, AdaptiveAction::Increase);
        assert_eq!(d_after.target_vus, 40);
    }

    #[test]
    fn client_cpu_guardrail_caps_and_recovers() {
        let mut ctrl = AdaptiveController::new(default_cfg(), 100);

        let d_cap = ctrl.evaluate(sample(5_000, 10, 100, 20.0, 0.0, 0.91));
        assert_eq!(d_cap.action, AdaptiveAction::Hold);
        assert_eq!(d_cap.status, AdaptiveStatus::ClientResourceCapped);
        assert!(d_cap.reason.contains("client_cpu_capped"));
        assert_eq!(d_cap.target_vus, 10);

        // CPU recovers -> resumes probing and increases VUs.
        let d_recover = ctrl.evaluate(sample(10_000, 10, 100, 20.0, 0.0, 0.45));
        assert_eq!(d_recover.action, AdaptiveAction::Increase);
        assert_eq!(d_recover.status, AdaptiveStatus::Probing);
        assert_eq!(d_recover.target_vus, 25);
    }

    #[test]
    fn transient_spike_clears_bracket_and_continues_ramping() {
        let mut ctrl = AdaptiveController::new(default_cfg(), 100);

        assert_eq!(
            ctrl.evaluate(sample(5_000, 10, 50, 20.0, 0.0, 0.1))
                .target_vus,
            25
        );
        // Transient spike at 25 VUs -> backoff to 12.
        let d_breach = ctrl.evaluate(sample(10_000, 25, 50, 400.0, 0.0, 0.1));
        assert_eq!(d_breach.action, AdaptiveAction::Backoff);
        assert_eq!(d_breach.target_vus, 12);

        // Now target autoscaled; even 25 VUs is healthy again!
        let mut elapsed = 10_000;
        let mut passed_25 = false;
        for _ in 0..10 {
            elapsed += 5_000;
            let vus = ctrl.current_target_vus();
            let d = ctrl.evaluate(sample(elapsed, vus, 80, 25.0, 0.0, 0.1));
            if d.target_vus > 25 {
                passed_25 = true;
                break;
            }
        }
        assert!(
            passed_25,
            "controller should clear stale bracket after healthy window at prior breach level"
        );
    }

    #[test]
    fn breach_at_initial_vus_and_stop_on_breakpoint_false_and_finalize() {
        let mut cfg = default_cfg();
        cfg.initial_vus = 10;
        cfg.stop_on_breakpoint = false;
        cfg.confirm_breaches = 2;
        let mut ctrl = AdaptiveController::new(cfg, 50);

        let d1 = ctrl.evaluate(sample(5_000, 10, 50, 400.0, 0.0, 0.1));
        assert_eq!(d1.action, AdaptiveAction::Backoff);
        assert_eq!(d1.target_vus, 10);

        let d2 = ctrl.evaluate(sample(10_000, 10, 50, 400.0, 0.0, 0.1));
        assert_eq!(d2.action, AdaptiveAction::Converged);
        assert_eq!(d2.status, AdaptiveStatus::BreakpointFound);
        assert!(!d2.should_stop);
        assert_eq!(ctrl.summary().breakpoint_vus, Some(0));

        // Subsequent tick holds locked breakpoint without modifying status.
        let d3 = ctrl.evaluate(sample(15_000, 10, 50, 20.0, 0.0, 0.1));
        assert_eq!(d3.action, AdaptiveAction::Hold);
        assert_eq!(d3.reason, "breakpoint_locked");

        // Finalize on probing controller transitions to Completed.
        let mut probing = AdaptiveController::new(default_cfg(), 50);
        probing.finalize("duration_elapsed");
        assert_eq!(probing.status(), AdaptiveStatus::Completed);
        assert_eq!(
            probing.summary().stop_reason.as_deref(),
            Some("duration_elapsed")
        );
    }

    #[test]
    fn backoff_drain_ignores_contaminated_in_flight_tail() {
        let mut ctrl = AdaptiveController::new(default_cfg(), 100);

        assert_eq!(ctrl.evaluate(sample(5_000, 10, 100, 20.0, 0.0, 0.1)).target_vus, 25);
        assert_eq!(ctrl.evaluate(sample(10_000, 25, 100, 20.0, 0.0, 0.1)).target_vus, 40);
        let d_breach = ctrl.evaluate(sample(15_000, 40, 100, 350.0, 0.0, 0.1));
        assert_eq!(d_breach.action, AdaptiveAction::Backoff);
        assert_eq!(d_breach.target_vus, 20);
        assert_eq!(ctrl.lowest_breach_vus, Some(40));
        assert_eq!(ctrl.ceiling_breach_count, 1);

        // Next window carries stale 350ms requests from the 40-VU level -> must drain cleanly.
        let d_drain = ctrl.evaluate(sample(20_000, 20, 100, 350.0, 0.0, 0.1));
        assert_eq!(d_drain.action, AdaptiveAction::Hold);
        assert_eq!(d_drain.reason, "backoff_drain");
        assert_eq!(d_drain.target_vus, 20);
        assert_eq!(ctrl.lowest_breach_vus, Some(40));
        assert_eq!(ctrl.ceiling_breach_count, 1);

        // Following healthy window resumes normal binary-search climb.
        let d_resume = ctrl.evaluate(sample(25_000, 20, 100, 20.0, 0.0, 0.1));
        assert_eq!(d_resume.action, AdaptiveAction::Increase);
        assert!(d_resume.target_vus > 20 && d_resume.target_vus < 40);
    }

    #[test]
    fn summary_json_matches_spec_contract() {
        let mut ctrl = AdaptiveController::new(default_cfg(), 50);
        ctrl.evaluate(sample(5_000, 10, 142, 38.2, 0.0, 0.12));
        let json = serde_json::to_value(ctrl.summary()).expect("serialize AdaptiveLoadSummary");

        assert_eq!(json["status"], "probing");
        assert_eq!(json["strategy"], "breakpoint");
        assert_eq!(json["peak_healthy_vus"], 10);
        assert_eq!(json["slo"]["max_p99_ms"], 250.0);
        assert_eq!(json["slo"]["max_error_rate"], 0.02);
        assert_eq!(json["slo"]["max_client_cpu"], 0.85);
        assert_eq!(json["timeline"][0]["action"], "increase");
        assert_eq!(json["timeline"][0]["reason"], "healthy_window");
        assert_eq!(json["timeline"][0]["window_samples"], 142);
    }

    #[test]
    fn normalized_rps_overrides_wall_clock_and_invalid_values_fall_back() {
        let mut ctrl = AdaptiveController::new(default_cfg(), 50);

        let mut s_norm = sample(5_000, 10, 100, 20.0, 0.0, 0.1);
        s_norm.normalized_rps = Some(3_350.25);
        ctrl.evaluate(s_norm);
        assert!(
            (ctrl.summary().timeline[0].achieved_rps - 3_350.25).abs() < 1e-6,
            "normalized_rps must override wall-clock samples/duration"
        );

        let mut s_nan = sample(10_000, 25, 250, 20.0, 0.0, 0.1);
        s_nan.normalized_rps = Some(f64::NAN);
        ctrl.evaluate(s_nan);
        assert!(
            (ctrl.summary().timeline[1].achieved_rps - 50.0).abs() < 1e-6,
            "NaN normalized_rps must fall back to wall-clock RPS"
        );

        let mut s_neg = sample(15_000, 40, 500, 20.0, 0.0, 0.1);
        s_neg.normalized_rps = Some(-10.0);
        ctrl.evaluate(s_neg);
        assert!(
            (ctrl.summary().timeline[2].achieved_rps - 100.0).abs() < 1e-6,
            "negative normalized_rps must fall back to wall-clock RPS"
        );
    }

    #[test]
    fn rebalance_drain_holds_one_window_and_resumes() {
        let mut ctrl = AdaptiveController::new(default_cfg(), 50);
        let d1 = ctrl.evaluate(sample(5_000, 10, 100, 20.0, 0.0, 0.1));
        assert_eq!(d1.action, AdaptiveAction::Increase);
        let target_after_ramp = d1.target_vus;

        ctrl.notify_rebalance();
        // Even if the transitional window has terrible p99 & errors, Hold("worker_rebalance") prevents false breach.
        let d_hold = ctrl.evaluate(sample(10_000, target_after_ramp, 50, 999.0, 0.8, 0.2));
        assert_eq!(d_hold.action, AdaptiveAction::Hold);
        assert_eq!(d_hold.reason, "worker_rebalance");
        assert_eq!(d_hold.target_vus, target_after_ramp);
        assert_eq!(d_hold.status, AdaptiveStatus::Probing);

        // Next healthy window resumes normal ramping.
        let d_resume = ctrl.evaluate(sample(15_000, target_after_ramp, 100, 20.0, 0.0, 0.2));
        assert_eq!(d_resume.action, AdaptiveAction::Increase);
        assert!(d_resume.target_vus > target_after_ramp);
    }
}
