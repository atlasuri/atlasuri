//! Failure classification (`system` vs `business`) and shared moving-window circuit breaker.

use crate::engine::state::{
    CircuitBreakerThresholdConfig, CircuitBreakerTripInfo, CompiledCircuitBreaker,
};
use chrono::{DateTime, Utc};
use std::collections::VecDeque;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;

/// Distinguishes infrastructure/system availability failures from domain/business rejections.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureClass {
    /// Transport outage, timeout, 5xx HTTP status, or unavailable backend service.
    System,
    /// Domain/client rejection (e.g., 4xx HTTP status, assertion failure, script/strict-var error).
    Business,
}

impl FailureClass {
    /// Returns the canonical lowercase string label stored on `StepResult`.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::System => "system",
            Self::Business => "business",
        }
    }
}

/// Classifies an unrecovered step failure into [`FailureClass::System`] or [`FailureClass::Business`].
#[must_use]
pub fn classify_failure(
    is_transport_error: bool,
    protocol: &str,
    status_code: Option<u16>,
    err_msg: &str,
) -> FailureClass {
    if is_transport_error {
        return FailureClass::System;
    }

    if err_msg.starts_with("Unresolved variable(s) in strict mode:")
        || err_msg.starts_with("Validation failed:")
    {
        return FailureClass::Business;
    }

    match protocol.trim().to_ascii_lowercase().as_str() {
        "http" | "https" => match status_code {
            Some(code) if code >= 500 || code == 0 => FailureClass::System,
            _ => FailureClass::Business,
        },
        // gRPC / Arrow Flight status codes: UNKNOWN(2), DEADLINE_EXCEEDED(4), RESOURCE_EXHAUSTED(8), INTERNAL(13), UNAVAILABLE(14)
        "grpc" | "arrow_flight" | "flight_sql" => match status_code {
            Some(2 | 4 | 8 | 13 | 14) => FailureClass::System,
            _ => FailureClass::Business,
        },
        // LDAP server-side busy/unavailable/internal result codes
        "ldap" => match status_code {
            Some(1 | 51 | 52 | 80..=90) => FailureClass::System,
            _ => FailureClass::Business,
        },
        // Kafka / EventHub broker outages and timeouts reported via synthetic 5xx status codes
        "kafka" | "eventhub" => match status_code {
            Some(code) if code >= 500 || code == 0 => FailureClass::System,
            _ => FailureClass::Business,
        },
        // Cosmos DB NoSQL: 429 (throttled), 408 (timeout), 5xx, or 0 (transport) are system; 404/409/412 are business
        "cosmos" | "cosmos_nosql" | "cosmosdb.nosql" => match status_code {
            Some(code) if code >= 500 || code == 429 || code == 408 || code == 0 => {
                FailureClass::System
            }
            _ => FailureClass::Business,
        },
        // Apache Solr: 5xx or 0 (transport) are system; 4xx query/schema errors are business
        "solr" | "solrcloud" | "apache_solr" => match status_code {
            Some(code) if code >= 500 || code == 0 => FailureClass::System,
            _ => FailureClass::Business,
        },
        _ => FailureClass::Business,
    }
}

#[derive(Debug, Default)]
struct BreakerInner {
    samples: VecDeque<(Instant, bool)>,
    system_failures_in_window: usize,
    consecutive_system_failures: usize,
    tripped_reason: Option<String>,
    tripped_at: Option<DateTime<Utc>>,
    tripped_vu_id: Option<u32>,
}

/// Shared moving-window circuit breaker across all VUs of a test run or worker shard.
///
/// Tracks unrecovered step outcomes so recurring system failures (5xx, timeouts, transport
/// errors) trip immediately while isolated blips and expected business errors (4xx, validation
/// failures) let remaining iterations proceed.
#[derive(Debug)]
pub struct SystemFailureCircuitBreaker {
    enabled: bool,
    window: Duration,
    min_samples: usize,
    failure_rate_threshold: f64,
    consecutive_failures: Option<usize>,
    tripped: AtomicBool,
    trip_token: CancellationToken,
    inner: hotpath::wrap::std::sync::Mutex<BreakerInner>,
}

impl SystemFailureCircuitBreaker {
    /// Builds a circuit breaker from compiled config and the run's multi-iteration default.
    #[must_use]
    pub fn from_config(cfg: Option<&CompiledCircuitBreaker>, default_enabled: bool) -> Self {
        match cfg {
            Some(c) => Self::new(
                c.enabled,
                Duration::from_millis(c.window_ms.max(1)),
                c.min_samples.max(1),
                c.failure_rate_threshold,
                c.consecutive_failures,
            ),
            None => Self::new(default_enabled, Duration::from_secs(30), 10, 0.5, Some(5)),
        }
    }

    /// Creates a new moving-window circuit breaker with explicit thresholds.
    #[must_use]
    pub fn new(
        enabled: bool,
        window: Duration,
        min_samples: usize,
        failure_rate_threshold: f64,
        consecutive_failures: Option<usize>,
    ) -> Self {
        Self {
            enabled,
            window: window.max(Duration::from_millis(1)),
            min_samples: min_samples.max(1),
            failure_rate_threshold,
            consecutive_failures,
            tripped: AtomicBool::new(false),
            trip_token: CancellationToken::new(),
            inner: hotpath::mutex!(
                Mutex::new(BreakerInner::default()),
                label = "circuit_breaker_inner"
            ),
        }
    }

    /// Returns whether circuit-breaker tracking is enabled for this run.
    #[must_use]
    pub fn is_enabled(&self) -> bool {
        self.enabled
    }

    /// Fast-path atomic check returning `true` once the circuit breaker has tripped.
    #[must_use]
    pub fn is_tripped(&self) -> bool {
        self.tripped.load(Ordering::Acquire)
    }

    /// Cancellation token notified immediately when the breaker trips.
    #[must_use]
    pub fn trip_token(&self) -> &CancellationToken {
        &self.trip_token
    }

    /// Returns the human-readable reason recorded when the breaker tripped, if any.
    #[must_use]
    pub fn tripped_reason(&self) -> Option<String> {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .tripped_reason
            .clone()
    }

    /// Returns structured trip metadata if the circuit breaker has tripped.
    #[must_use]
    pub fn trip_snapshot(&self) -> Option<CircuitBreakerTripInfo> {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let reason = guard.tripped_reason.clone()?;
        Some(CircuitBreakerTripInfo {
            tripped: true,
            tripped_at: guard.tripped_at,
            reason: Some(reason),
            tripped_vu_id: guard.tripped_vu_id,
            threshold_config: Some(CircuitBreakerThresholdConfig {
                window_ms: self.window.as_millis() as u64,
                min_samples: self.min_samples,
                failure_rate_threshold: self.failure_rate_threshold,
                consecutive_failures: self.consecutive_failures,
            }),
            skipped_vu_count: 0,
            aborted_vu_count: 0,
        })
    }

    /// Records a terminal post-retry step outcome at the current instant (`None` = healthy).
    /// Returns `true` if this outcome tripped the breaker.
    #[hotpath::measure]
    pub fn record_outcome(
        &self,
        class: Option<FailureClass>,
        step_name: &str,
        reason: &str,
    ) -> bool {
        self.record_outcome_at_for_vu(Instant::now(), class, step_name, reason, None)
    }

    /// Records a terminal post-retry step outcome for a specific VU at the current instant.
    /// Returns `true` if this outcome tripped the breaker.
    #[hotpath::measure]
    pub fn record_outcome_for_vu(
        &self,
        class: Option<FailureClass>,
        step_name: &str,
        reason: &str,
        vu_id: Option<u32>,
    ) -> bool {
        self.record_outcome_at_for_vu(Instant::now(), class, step_name, reason, vu_id)
    }

    /// Deterministic timestamped variant used internally and by unit tests.
    pub fn record_outcome_at(
        &self,
        now: Instant,
        class: Option<FailureClass>,
        step_name: &str,
        reason: &str,
    ) -> bool {
        self.record_outcome_at_for_vu(now, class, step_name, reason, None)
    }

    /// Deterministic timestamped variant with optional triggering `vu_id`.
    pub fn record_outcome_at_for_vu(
        &self,
        now: Instant,
        class: Option<FailureClass>,
        step_name: &str,
        reason: &str,
        vu_id: Option<u32>,
    ) -> bool {
        if !self.enabled || self.tripped.load(Ordering::Acquire) {
            return self.tripped.load(Ordering::Acquire);
        }

        let is_system = matches!(class, Some(FailureClass::System));
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if guard.tripped_reason.is_some() {
            return true;
        }

        if let Some(cutoff) = now.checked_sub(self.window) {
            while let Some(&(ts, old_sys)) = guard.samples.front() {
                if ts >= cutoff {
                    break;
                }
                guard.samples.pop_front();
                if old_sys {
                    guard.system_failures_in_window =
                        guard.system_failures_in_window.saturating_sub(1);
                }
            }
        }

        guard.samples.push_back((now, is_system));
        if is_system {
            guard.system_failures_in_window = guard.system_failures_in_window.saturating_add(1);
            guard.consecutive_system_failures = guard.consecutive_system_failures.saturating_add(1);
        } else {
            guard.consecutive_system_failures = 0;
            return false;
        }

        let window_ms = self.window.as_millis();
        if let Some(limit) = self.consecutive_failures
            && guard.consecutive_system_failures >= limit
        {
            guard.tripped_reason = Some(format!(
                "Circuit breaker tripped after {} consecutive system failure(s) within {}ms window (step '{}': {})",
                guard.consecutive_system_failures, window_ms, step_name, reason
            ));
            guard.tripped_at = Some(Utc::now());
            guard.tripped_vu_id = vu_id;
            self.tripped.store(true, Ordering::Release);
            self.trip_token.cancel();
            return true;
        }

        let total = guard.samples.len();
        let sys = guard.system_failures_in_window;
        if total >= self.min_samples {
            let rate = sys as f64 / total as f64;
            if rate >= self.failure_rate_threshold {
                guard.tripped_reason = Some(format!(
                    "Circuit breaker tripped: system failure rate {:.1}% ({}/{}) in {}ms window exceeded threshold {:.1}% (step '{}': {})",
                    rate * 100.0,
                    sys,
                    total,
                    window_ms,
                    self.failure_rate_threshold * 100.0,
                    step_name,
                    reason
                ));
                guard.tripped_at = Some(Utc::now());
                guard.tripped_vu_id = vu_id;
                self.tripped.store(true, Ordering::Release);
                self.trip_token.cancel();
                return true;
            }
        }

        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_classify_failure_distinguishes_system_and_business() {
        assert_eq!(
            classify_failure(true, "http", None, "connection refused"),
            FailureClass::System
        );
        assert_eq!(
            classify_failure(false, "http", Some(503), "HTTP 503"),
            FailureClass::System
        );
        assert_eq!(
            classify_failure(false, "https", Some(500), "HTTP 500"),
            FailureClass::System
        );
        assert_eq!(
            classify_failure(false, "http", Some(404), "HTTP 404"),
            FailureClass::Business
        );
        assert_eq!(
            classify_failure(false, "http", Some(200), "Validation failed: x == 1"),
            FailureClass::Business
        );
        assert_eq!(
            classify_failure(false, "grpc", Some(14), "UNAVAILABLE"),
            FailureClass::System
        );
        assert_eq!(
            classify_failure(false, "grpc", Some(5), "NOT_FOUND"),
            FailureClass::Business
        );
        assert_eq!(
            classify_failure(false, "kafka", Some(503), "Kafka arm timed out"),
            FailureClass::System
        );
        assert_eq!(
            classify_failure(false, "eventhub", Some(503), "broker unavailable"),
            FailureClass::System
        );
        assert_eq!(
            classify_failure(false, "kafka", Some(408), "observe window expired"),
            FailureClass::Business
        );
        assert_eq!(
            classify_failure(false, "kafka", Some(409), "2 matches exceed max_count 1"),
            FailureClass::Business
        );
    }

    #[test]
    fn test_circuit_breaker_business_vs_system_rate_and_window_pruning() {
        let base = Instant::now();

        // 1. Pure business failures never trip even at 100% over min_samples
        let cb_biz =
            SystemFailureCircuitBreaker::new(true, Duration::from_secs(10), 5, 0.5, Some(3));
        for i in 0..20 {
            assert!(!cb_biz.record_outcome_at(
                base + Duration::from_millis(i * 10),
                Some(FailureClass::Business),
                "lookup",
                "HTTP 404"
            ));
        }
        assert!(!cb_biz.is_tripped());

        // 2. Sporadic system failures separated by successes reset consecutive count & stay below rate
        let cb_rate =
            SystemFailureCircuitBreaker::new(true, Duration::from_secs(5), 6, 0.5, Some(4));
        let t0 = base;
        assert!(!cb_rate.record_outcome_at(t0, Some(FailureClass::System), "s", "500"));
        assert!(!cb_rate.record_outcome_at(t0, Some(FailureClass::Business), "s", "404"));
        assert!(!cb_rate.record_outcome_at(t0, None, "s", ""));
        // Push older system failures past window expiry (6s later)
        let t1 = t0 + Duration::from_secs(6);
        for i in 0..5 {
            assert!(!cb_rate.record_outcome_at(t1 + Duration::from_millis(i * 5), None, "s", ""));
        }
        // Now push alternating 500 + 404 (never 4 consecutive) -> 8/15 = 53.3% >= 50% trips rate!
        let mut tripped = false;
        for step in [
            Some(FailureClass::System),
            Some(FailureClass::System),
            Some(FailureClass::Business),
            Some(FailureClass::System),
            Some(FailureClass::System),
            Some(FailureClass::Business),
            Some(FailureClass::System),
            Some(FailureClass::System),
            Some(FailureClass::Business),
            Some(FailureClass::System),
            Some(FailureClass::System),
        ] {
            if cb_rate.record_outcome_at(t1 + Duration::from_millis(100), step, "pay", "HTTP 502") {
                tripped = true;
                break;
            }
        }
        assert!(tripped);
        assert!(cb_rate.is_tripped());
        assert!(
            cb_rate
                .tripped_reason()
                .unwrap()
                .contains("system failure rate")
        );

        // 3. Consecutive threshold trips immediately on Nth consecutive system failure
        let cb_consec =
            SystemFailureCircuitBreaker::new(true, Duration::from_secs(30), 20, 0.9, Some(3));
        assert!(!cb_consec.record_outcome_at(base, Some(FailureClass::System), "pay", "500"));
        assert!(!cb_consec.record_outcome_at(base, Some(FailureClass::System), "pay", "500"));
        assert!(cb_consec.record_outcome_at(base, Some(FailureClass::System), "pay", "500"));
        assert!(
            cb_consec
                .tripped_reason()
                .unwrap()
                .contains("3 consecutive system failure(s)")
        );
    }
}
