use crate::cluster::{
    NODE_OFFLINE_AFTER_SECS, NODE_STALE_AFTER_SECS, WORKER_HEADROOM_FULL_PCT,
    WORKER_OVERLOAD_THRESHOLD_PCT,
};
use crate::engine::storage::WorkerRecord;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// Heartbeat-derived liveness state of a cluster node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeLiveness {
    Online,
    Stale,
    Offline,
}

/// Availability pill classification for a worker node in cluster topology UI/API.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkerAvailabilityState {
    Available,
    Busy,
    Saturated,
    Offline,
}

/// Single planned VU shard output by [`plan_run_shards`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedShard {
    pub shard_index: u32,
    pub total_shards: u32,
    pub vu_start: u32,
    pub vu_end: u32,
    pub target_worker_id: String,
}

/// Outcome of attempting to schedule a queued run across live workers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlacementDecision {
    Assigned(Vec<PlannedShard>),
    InsufficientCapacity {
        required_vus: u32,
        effective_available_vus: u32,
    },
}

/// Computes headroom scaling factor `[0.0, 1.0]` from host/cgroup CPU and memory usage.
///
/// - `<= 50%` peak usage returns `1.0` (full capacity).
/// - `>= 85%` peak usage or non-finite inputs return `0.0` (overloaded / blocked).
/// - Linear ramp between `50%` and `85%`.
#[must_use]
pub fn compute_headroom_factor(cpu_pct: f64, mem_pct: f64) -> f64 {
    if !cpu_pct.is_finite() || !mem_pct.is_finite() {
        return 0.0;
    }
    let peak = cpu_pct.max(mem_pct).max(0.0);
    if peak <= WORKER_HEADROOM_FULL_PCT {
        1.0
    } else if peak >= WORKER_OVERLOAD_THRESHOLD_PCT {
        0.0
    } else {
        let span = WORKER_OVERLOAD_THRESHOLD_PCT - WORKER_HEADROOM_FULL_PCT;
        ((WORKER_OVERLOAD_THRESHOLD_PCT - peak) / span).clamp(0.0, 1.0)
    }
}

/// Computes effective dispatchable VU capacity after applying resource headroom throttling.
#[must_use]
pub fn compute_effective_available_vus(
    available_vus: u32,
    cpu_pct: f64,
    mem_pct: f64,
    accepting_work: bool,
) -> u32 {
    if !accepting_work || available_vus == 0 {
        return 0;
    }
    let factor = compute_headroom_factor(cpu_pct, mem_pct);
    if factor <= 0.0 {
        return 0;
    }
    let scaled = (f64::from(available_vus) * factor).floor();
    if !scaled.is_finite() || scaled <= 0.0 {
        0
    } else {
        (scaled as u32).min(available_vus)
    }
}

/// Classifies heartbeat freshness at `now`.
#[must_use]
pub fn classify_node_liveness(
    last_heartbeat_at: DateTime<Utc>,
    now: DateTime<Utc>,
) -> NodeLiveness {
    let age_secs = (now - last_heartbeat_at).num_seconds().max(0);
    if age_secs <= NODE_STALE_AFTER_SECS {
        NodeLiveness::Online
    } else if age_secs <= NODE_OFFLINE_AFTER_SECS {
        NodeLiveness::Stale
    } else {
        NodeLiveness::Offline
    }
}

/// Classifies worker availability pill color state (`Available`, `Busy`, `Saturated`, `Offline`).
#[must_use]
pub fn classify_worker_availability(
    worker: &WorkerRecord,
    now: DateTime<Utc>,
) -> WorkerAvailabilityState {
    let liveness = classify_node_liveness(worker.last_heartbeat_at, now);
    if liveness == NodeLiveness::Offline || worker.status.eq_ignore_ascii_case("offline") {
        return WorkerAvailabilityState::Offline;
    }
    if worker.status.eq_ignore_ascii_case("draining")
        || !worker.accepting_work
        || worker.available_vus == 0
        || !worker.cpu_pct.is_finite()
        || !worker.mem_pct.is_finite()
        || worker.cpu_pct >= WORKER_OVERLOAD_THRESHOLD_PCT
        || worker.mem_pct >= WORKER_OVERLOAD_THRESHOLD_PCT
    {
        return WorkerAvailabilityState::Saturated;
    }
    let vu_ratio = if worker.max_vus > 0 {
        f64::from(worker.active_vus) / f64::from(worker.max_vus)
    } else {
        1.0
    };
    if liveness == NodeLiveness::Stale
        || worker.cpu_pct >= 70.0
        || worker.mem_pct >= 70.0
        || vu_ratio >= 0.80
    {
        return WorkerAvailabilityState::Busy;
    }
    WorkerAvailabilityState::Available
}

struct EligibleWorker<'a> {
    worker: &'a WorkerRecord,
    eff_vus: u32,
}

/// Returns `true` if a worker's JSON tags match the requested `pool` affinity.
///
/// - When `pool` is `None` or `"auto"` (case-insensitive), every worker matches.
/// - Otherwise, the worker's `tags_json` must be a JSON object with `"pool"` equal to `pool`.
#[must_use]
pub fn worker_matches_pool(tags_json: &str, pool: Option<&str>) -> bool {
    let Some(raw_pool) = pool.map(str::trim).filter(|p| !p.is_empty()) else {
        return true;
    };
    if raw_pool.eq_ignore_ascii_case("auto") {
        return true;
    }
    let Ok(val) = serde_json::from_str::<serde_json::Value>(tags_json) else {
        return false;
    };
    val.get("pool")
        .and_then(|v| v.as_str())
        .is_some_and(|worker_pool| worker_pool.trim() == raw_pool)
}

/// Plans shard slices `[vu_start, vu_end)` across eligible online workers using resource headroom.
#[must_use]
pub fn plan_run_shards(
    requested_vus: u32,
    workers: &[WorkerRecord],
    now: DateTime<Utc>,
) -> PlacementDecision {
    plan_run_shards_for_pool(requested_vus, workers, None, now)
}

/// Plans shard slices `[vu_start, vu_end)` across eligible online workers matching `pool`.
#[must_use]
pub fn plan_run_shards_for_pool(
    requested_vus: u32,
    workers: &[WorkerRecord],
    pool: Option<&str>,
    now: DateTime<Utc>,
) -> PlacementDecision {
    if requested_vus == 0 {
        return PlacementDecision::Assigned(Vec::new());
    }

    let mut eligible: Vec<EligibleWorker<'_>> = workers
        .iter()
        .filter(|w| {
            classify_node_liveness(w.last_heartbeat_at, now) == NodeLiveness::Online
                && !w.status.eq_ignore_ascii_case("offline")
                && !w.status.eq_ignore_ascii_case("draining")
                && w.accepting_work
                && w.available_vus > 0
                && worker_matches_pool(&w.tags_json, pool)
        })
        .filter_map(|w| {
            let eff = compute_effective_available_vus(
                w.available_vus,
                w.cpu_pct,
                w.mem_pct,
                w.accepting_work,
            );
            (eff > 0).then_some(EligibleWorker {
                worker: w,
                eff_vus: eff,
            })
        })
        .collect();

    let total_eff: u32 = eligible
        .iter()
        .fold(0u32, |acc, item| acc.saturating_add(item.eff_vus));
    if total_eff < requested_vus || eligible.is_empty() {
        return PlacementDecision::InsufficientCapacity {
            required_vus: requested_vus,
            effective_available_vus: total_eff,
        };
    }

    eligible.sort_by(|a, b| {
        b.eff_vus
            .cmp(&a.eff_vus)
            .then_with(|| a.worker.worker_id.cmp(&b.worker.worker_id))
    });

    // Small runs (<= 5 VUs) land cleanly on the single healthiest worker with enough raw VU slots.
    if requested_vus <= 5 && eligible[0].eff_vus >= requested_vus {
        return PlacementDecision::Assigned(vec![PlannedShard {
            shard_index: 0,
            total_shards: 1,
            vu_start: 0,
            vu_end: requested_vus,
            target_worker_id: eligible[0].worker.worker_id.clone(),
        }]);
    }

    // Proportional Hamilton / largest-remainder allocation weighted by `eff_vus`, capped at each worker's `eff_vus`.
    let n = eligible.len();
    let mut allocs = vec![0u32; n];
    let mut remainders: Vec<(usize, u128)> = Vec::with_capacity(n);
    let mut assigned_sum = 0u32;

    for (idx, item) in eligible.iter().enumerate() {
        let num = u128::from(requested_vus) * u128::from(item.eff_vus);
        let den = u128::from(total_eff);
        let floor_alloc = u32::try_from(num / den).unwrap_or(item.eff_vus);
        let capped = floor_alloc.min(item.eff_vus);
        allocs[idx] = capped;
        assigned_sum = assigned_sum.saturating_add(capped);
        remainders.push((idx, num % den));
    }

    let mut left = requested_vus.saturating_sub(assigned_sum);
    if left > 0 {
        remainders.sort_by(|a, b| {
            b.1.cmp(&a.1)
                .then_with(|| eligible[b.0].eff_vus.cmp(&eligible[a.0].eff_vus))
                .then_with(|| {
                    eligible[a.0]
                        .worker
                        .worker_id
                        .cmp(&eligible[b.0].worker.worker_id)
                })
        });
        while left > 0 {
            let mut progressed = false;
            for &(idx, _) in &remainders {
                if left == 0 {
                    break;
                }
                if allocs[idx] < eligible[idx].eff_vus {
                    allocs[idx] += 1;
                    left -= 1;
                    progressed = true;
                }
            }
            if !progressed {
                break;
            }
        }
    }

    let non_zero: Vec<(usize, u32)> = allocs
        .into_iter()
        .enumerate()
        .filter(|&(_, count)| count > 0)
        .collect();
    let total_shards = u32::try_from(non_zero.len()).unwrap_or(1);
    let mut shards = Vec::with_capacity(non_zero.len());
    let mut cursor = 0u32;
    for (shard_idx, (worker_idx, count)) in non_zero.into_iter().enumerate() {
        let vu_start = cursor;
        let vu_end = cursor + count;
        cursor = vu_end;
        shards.push(PlannedShard {
            shard_index: u32::try_from(shard_idx).unwrap_or(0),
            total_shards,
            vu_start,
            vu_end,
            target_worker_id: eligible[worker_idx].worker.worker_id.clone(),
        });
    }

    PlacementDecision::Assigned(shards)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_worker(
        id: &str,
        max_vus: u32,
        active_vus: u32,
        cpu_pct: f64,
        mem_pct: f64,
        last_heartbeat_at: DateTime<Utc>,
    ) -> WorkerRecord {
        let available_vus = max_vus.saturating_sub(active_vus);
        let accepting_work = cpu_pct < 85.0 && mem_pct < 85.0 && available_vus > 0;
        let effective_available_vus =
            compute_effective_available_vus(available_vus, cpu_pct, mem_pct, accepting_work);
        WorkerRecord {
            worker_id: id.to_string(),
            manager_id: "mgr-1".to_string(),
            hostname: "host-1".to_string(),
            kind: "remote".to_string(),
            version: "0.4.4".to_string(),
            status: "Online".to_string(),
            max_vus,
            active_vus,
            available_vus,
            effective_available_vus,
            active_shards: 0,
            cpu_pct,
            mem_used_mb: mem_pct * 10.0,
            mem_total_mb: 1000.0,
            mem_pct,
            accepting_work,
            tags_json: "{}".to_string(),
            started_at: last_heartbeat_at,
            last_heartbeat_at,
        }
    }

    #[test]
    fn test_headroom_and_effective_vus_boundaries() {
        assert_eq!(compute_headroom_factor(0.0, 20.0), 1.0);
        assert_eq!(compute_headroom_factor(50.0, 49.9), 1.0);
        let mid = compute_headroom_factor(67.5, 10.0);
        assert!((mid - 0.5).abs() < 1e-6);
        assert_eq!(compute_headroom_factor(85.0, 10.0), 0.0);
        assert_eq!(compute_headroom_factor(10.0, 92.0), 0.0);
        assert_eq!(compute_headroom_factor(f64::NAN, 10.0), 0.0);
        assert_eq!(compute_headroom_factor(10.0, f64::INFINITY), 0.0);

        assert_eq!(compute_effective_available_vus(100, 40.0, 30.0, true), 100);
        assert_eq!(compute_effective_available_vus(100, 67.5, 30.0, true), 50);
        assert_eq!(compute_effective_available_vus(100, 85.0, 30.0, true), 0);
        assert_eq!(compute_effective_available_vus(100, 10.0, 10.0, false), 0);
    }

    #[test]
    fn test_liveness_and_worker_availability_pill_states() {
        let now = Utc::now();
        assert_eq!(
            classify_node_liveness(now - chrono::Duration::seconds(15), now),
            NodeLiveness::Online
        );
        assert_eq!(
            classify_node_liveness(now - chrono::Duration::seconds(16), now),
            NodeLiveness::Stale
        );
        assert_eq!(
            classify_node_liveness(now - chrono::Duration::seconds(30), now),
            NodeLiveness::Stale
        );
        assert_eq!(
            classify_node_liveness(now - chrono::Duration::seconds(31), now),
            NodeLiveness::Offline
        );

        let w_avail = mk_worker("w-avail", 100, 20, 40.0, 30.0, now);
        assert_eq!(
            classify_worker_availability(&w_avail, now),
            WorkerAvailabilityState::Available
        );

        let w_busy_cpu = mk_worker("w-busy", 100, 20, 72.0, 30.0, now);
        assert_eq!(
            classify_worker_availability(&w_busy_cpu, now),
            WorkerAvailabilityState::Busy
        );

        let w_busy_vus = mk_worker("w-busy-vu", 100, 80, 20.0, 20.0, now);
        assert_eq!(
            classify_worker_availability(&w_busy_vus, now),
            WorkerAvailabilityState::Busy
        );

        let w_sat = mk_worker("w-sat", 100, 20, 86.0, 20.0, now);
        assert_eq!(
            classify_worker_availability(&w_sat, now),
            WorkerAvailabilityState::Saturated
        );

        let mut w_drain = mk_worker("w-drain", 100, 20, 20.0, 20.0, now);
        w_drain.status = "Draining".to_string();
        assert_eq!(
            classify_worker_availability(&w_drain, now),
            WorkerAvailabilityState::Saturated
        );

        let w_off = mk_worker(
            "w-off",
            100,
            0,
            10.0,
            10.0,
            now - chrono::Duration::seconds(35),
        );
        assert_eq!(
            classify_worker_availability(&w_off, now),
            WorkerAvailabilityState::Offline
        );
    }

    #[test]
    fn test_plan_run_shards_small_proportional_overload_and_capacity() {
        let now = Utc::now();
        let workers = vec![
            mk_worker("w-big", 100, 0, 20.0, 20.0, now), // eff = 100
            mk_worker("w-med", 50, 0, 67.5, 20.0, now),  // headroom 0.5 => eff = 25
            mk_worker("w-hot", 100, 0, 90.0, 20.0, now), // >=85% => eff = 0 (skipped)
            mk_worker(
                "w-off",
                100,
                0,
                10.0,
                10.0,
                now - chrono::Duration::seconds(45),
            ),
        ];

        // Small run (<= 5 VUs) goes to healthiest single worker
        match plan_run_shards(4, &workers, now) {
            PlacementDecision::Assigned(shards) => {
                assert_eq!(shards.len(), 1);
                assert_eq!(shards[0].target_worker_id, "w-big");
                assert_eq!((shards[0].vu_start, shards[0].vu_end), (0, 4));
            }
            other => panic!("expected Assigned, got {other:?}"),
        }

        // Larger run splits proportionally across w-big (eff 100) and w-med (eff 25), skipping w-hot & w-off
        match plan_run_shards(50, &workers, now) {
            PlacementDecision::Assigned(shards) => {
                assert_eq!(shards.len(), 2);
                assert_eq!(shards[0].target_worker_id, "w-big");
                assert_eq!(shards[0].vu_end - shards[0].vu_start, 40);
                assert_eq!(shards[1].target_worker_id, "w-med");
                assert_eq!(shards[1].vu_end - shards[1].vu_start, 10);
                assert_eq!(shards[0].vu_end, shards[1].vu_start);
                assert_eq!(shards[1].vu_end, 50);
            }
            other => panic!("expected Assigned, got {other:?}"),
        }

        // Insufficient capacity returns exact headroom deficit
        match plan_run_shards(150, &workers, now) {
            PlacementDecision::InsufficientCapacity {
                required_vus,
                effective_available_vus,
            } => {
                assert_eq!(required_vus, 150);
                assert_eq!(effective_available_vus, 125);
            }
            other => panic!("expected InsufficientCapacity, got {other:?}"),
        }
    }
}
