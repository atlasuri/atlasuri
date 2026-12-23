//! Zero-memory bijective shuffling via cycle-walking Feistel format-preserving encryption.
//!
//! Models a permutation of `0..N` as a keyed bijection `f_K: {0..N-1} -> {0..N-1}` over the
//! smallest even-bit domain `2^(2h) >= N` (`< 4N`). Cycle-walking guarantees an exact bijection
//! on arbitrary `N >= 1` in `O(1)` memory and `O(1)` expected time (`<= 4` evaluations on average).
//!
//! # Security & Statistical Scope
//! `FeistelPermutation` provides a fast keyed pseudorandom permutation from a small family rather
//! than a uniform sample over all `N!` permutations or cryptographic cipher. Use it for
//! deterministic load-test feed scheduling, never for statistical or cryptographic applications.
//! Changing Atlasuri versions or algorithms can change the row selection for a given `seed`.

use crate::engine::data_source::SamplingMode;
use anyhow::{Result, bail};

const GOLDEN_GAMMA: u64 = 0x9E37_79B9_7F4A_7C15;
const TAG_SAMPLE: u64 = 0x5341_4D50_4C45_5F31; // "SAMPLE_1"
const TAG_EPOCH_SHUFFLE: u64 = 0x4550_4F43_485F_5348; // "EPOCH_SH"
const TAG_BOUNDED: u64 = 0x424F_554E_4445_4431; // "BOUNDED1"
const TAG_RANDOM: u64 = 0x5241_4E44_4F4D_5F31; // "RANDOM_1"

/// Stafford variant 13 SplitMix64 bit-mixer.
#[inline]
#[must_use]
pub(crate) fn splitmix64(mut z: u64) -> u64 {
    z = z.wrapping_add(GOLDEN_GAMMA);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

#[inline]
fn round_fn(right: u64, round_key: u64, mask: u64) -> u64 {
    let m = splitmix64(right.wrapping_mul(GOLDEN_GAMMA).wrapping_add(round_key));
    (m ^ (m >> 32)) & mask
}

#[inline]
fn draw_unbiased_u64(seed: u64, cursor: u64, range: u64) -> u64 {
    if range <= 1 {
        return 0;
    }
    let threshold = range.wrapping_neg() % range;
    let mut state = seed ^ splitmix64(cursor.wrapping_add(TAG_RANDOM));
    loop {
        state = state.wrapping_add(GOLDEN_GAMMA);
        let x = splitmix64(state);
        let m = u128::from(x) * u128::from(range);
        let low = (m & u128::from(u64::MAX)) as u64;
        if low >= threshold {
            return (m >> 64) as u64;
        }
    }
}

/// Keyed pseudorandom bijection over `{0..domain-1}` using cycle-walking balanced Feistel.
///
/// Uses 4 Feistel rounds for general domains (`domain > 64`), 6 rounds for `half_bits == 3`, and
/// 10 rounds for `half_bits <= 2` (`domain <= 16`) so tiny-domain permutations mix uniformly across
/// cycle-walking without heap allocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FeistelPermutation {
    domain: u64,
    half_bits: u32,
    half_mask: u64,
    rounds: usize,
    round_keys: [u64; 10],
}

impl FeistelPermutation {
    /// Builds a keyed bijection over `{0..domain-1}`.
    ///
    /// # Errors
    /// Returns an error if `domain == 0`.
    #[hotpath::measure]
    pub fn new(domain: u64, seed: u64, domain_tag: u64, salt: u64) -> Result<Self> {
        if domain == 0 {
            bail!("Feistel permutation domain must be >= 1");
        }
        if domain == 1 {
            return Ok(Self {
                domain,
                half_bits: 0,
                half_mask: 0,
                rounds: 0,
                round_keys: [0; 10],
            });
        }

        let bits = (domain - 1).ilog2() + 1; // 1..=64
        let half_bits = bits.div_ceil(2); // 1..=32
        let half_mask = (1u64 << half_bits) - 1;
        let rounds = if half_bits <= 2 {
            10
        } else if half_bits == 3 {
            6
        } else {
            4
        };

        let mut ks = splitmix64(seed ^ splitmix64(domain_tag));
        ks = splitmix64(ks ^ salt);
        ks = splitmix64(ks ^ domain);

        let mut round_keys = [0u64; 10];
        for key in round_keys.iter_mut().take(rounds) {
            ks = ks.wrapping_add(GOLDEN_GAMMA);
            *key = splitmix64(ks);
        }

        Ok(Self {
            domain,
            half_bits,
            half_mask,
            rounds,
            round_keys,
        })
    }

    /// Returns the cardinality `N` of the permutation domain `{0..N-1}`.
    #[must_use]
    pub fn domain(&self) -> u64 {
        self.domain
    }

    #[inline]
    fn feistel_block_forward(&self, mut v: u64) -> u64 {
        let mut left = (v >> self.half_bits) & self.half_mask;
        let mut right = v & self.half_mask;
        for &rk in &self.round_keys[..self.rounds] {
            let next_left = right;
            let next_right = left ^ round_fn(right, rk, self.half_mask);
            left = next_left;
            right = next_right;
        }
        v = (left << self.half_bits) | right;
        v
    }

    #[inline]
    fn feistel_block_inverse(&self, mut v: u64) -> u64 {
        let mut left = (v >> self.half_bits) & self.half_mask;
        let mut right = v & self.half_mask;
        for &rk in self.round_keys[..self.rounds].iter().rev() {
            let prev_right = left;
            let prev_left = right ^ round_fn(prev_right, rk, self.half_mask);
            left = prev_left;
            right = prev_right;
        }
        v = (left << self.half_bits) | right;
        v
    }

    /// Evaluates the forward bijection `f_K(x)`, returning `None` if `x >= domain`.
    #[inline]
    #[must_use]
    #[hotpath::measure]
    pub fn permute(&self, x: u64) -> Option<u64> {
        if x >= self.domain {
            return None;
        }
        if self.domain == 1 {
            return Some(0);
        }
        let mut v = x;
        loop {
            v = self.feistel_block_forward(v);
            if v < self.domain {
                return Some(v);
            }
        }
    }

    /// Evaluates the inverse bijection `f_K^-1(y)`, returning `None` if `y >= domain`.
    #[inline]
    #[must_use]
    pub fn invert(&self, y: u64) -> Option<u64> {
        if y >= self.domain {
            return None;
        }
        if self.domain == 1 {
            return Some(0);
        }
        let mut v = y;
        loop {
            v = self.feistel_block_inverse(v);
            if v < self.domain {
                return Some(v);
            }
        }
    }
}

/// Zero-allocation deterministic dispatch schedule backed by [`FeistelPermutation`].
///
/// Maps global dispatch cursors `0..total_scheduled` directly to dataset row indices `0..total_rows`
/// in `O(1)` memory and expected `O(1)` time:
/// - `sample_size < total_rows` selects unique rows via a Feistel bijection without replacement.
/// - `sequential` without `sample_size` keeps file order; `sequential` with `sample_size`
///   dispatches sampled rows in deterministic Feistel slot order (`f_K(0), f_K(1), ...`).
/// - `shuffle` without `max_uses` evaluates per-epoch bijection `g_{K,epoch}(c mod k)`.
/// - `max_uses` with `shuffle` or `random` evaluates a bounded bijection over `[0, k * max_uses)`
///   modulo `k`, guaranteeing every sampled row appears `max_uses` times across HA failovers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FeistelSchedule {
    total_rows: u64,
    sampled_len: u64,
    sampling: SamplingMode,
    sample_perm: Option<FeistelPermutation>,
    bounded_perm: Option<FeistelPermutation>,
    seed: u64,
    total_scheduled: u64,
}

impl FeistelSchedule {
    /// Builds a `FeistelSchedule` for `total_rows` items using explicit `u64` cardinalities.
    ///
    /// # Errors
    /// Returns an error if `total_rows == 0`, `sample_size == Some(0)`, `max_uses == Some(0)`,
    /// or `sampled_len * max_uses` overflows `u64` / hits the reserved `u64::MAX` sentinel.
    #[hotpath::measure]
    pub fn new_u64(
        total_rows: u64,
        sampling: SamplingMode,
        sample_size: Option<u64>,
        max_uses: Option<u8>,
        seed: u64,
    ) -> Result<Self> {
        if total_rows == 0 {
            bail!("Cannot build schedule for empty data source");
        }
        if let Some(0) = sample_size {
            bail!("sample_size must be >= 1");
        }
        if let Some(0) = max_uses {
            bail!("max_uses must be >= 1");
        }

        let sampled_len = match sample_size {
            Some(k) if k < total_rows => k,
            _ => total_rows,
        };

        let sample_perm = if sampled_len < total_rows {
            Some(FeistelPermutation::new(total_rows, seed, TAG_SAMPLE, 0)?)
        } else {
            None
        };

        let (bounded_perm, total_scheduled) = match max_uses {
            Some(uses) => {
                let total = sampled_len
                    .checked_mul(u64::from(uses))
                    .ok_or_else(|| anyhow::anyhow!("total_scheduled overflows u64"))?;
                if total == u64::MAX {
                    bail!("total_scheduled reaches reserved unbounded sentinel u64::MAX");
                }
                let perm = match sampling {
                    SamplingMode::Sequential => None,
                    SamplingMode::Shuffle | SamplingMode::Random => {
                        Some(FeistelPermutation::new(total, seed, TAG_BOUNDED, 0)?)
                    }
                };
                (perm, total)
            }
            None => (None, u64::MAX),
        };

        Ok(Self {
            total_rows,
            sampled_len,
            sampling,
            sample_perm,
            bounded_perm,
            seed,
            total_scheduled,
        })
    }

    /// Builds a `FeistelSchedule` from `usize` dimensions.
    ///
    /// # Errors
    /// Returns an error if dimension constraints are violated or exceed `u64`.
    #[hotpath::measure]
    pub fn new(
        total_rows: usize,
        sampling: SamplingMode,
        sample_size: Option<usize>,
        max_uses: Option<u8>,
        seed: u64,
    ) -> Result<Self> {
        let total_u64 = u64::try_from(total_rows)
            .map_err(|_| anyhow::anyhow!("total_rows exceeds u64::MAX"))?;
        let sample_u64 = sample_size
            .map(|k| u64::try_from(k).map_err(|_| anyhow::anyhow!("sample_size exceeds u64::MAX")))
            .transpose()?;
        Self::new_u64(total_u64, sampling, sample_u64, max_uses, seed)
    }

    /// Returns total rows in the underlying dataset.
    #[must_use]
    pub fn total_rows(&self) -> u64 {
        self.total_rows
    }

    /// Returns the number of unique sampled rows in the active schedule.
    #[must_use]
    pub fn sampled_len(&self) -> u64 {
        self.sampled_len
    }

    /// Returns total permitted dispatches (`u64::MAX` when `max_uses` is unset).
    #[must_use]
    pub fn total_scheduled(&self) -> u64 {
        self.total_scheduled
    }

    /// Returns the deterministic seed used for this schedule.
    #[must_use]
    pub fn seed(&self) -> u64 {
        self.seed
    }

    /// Returns the sampling mode used for this schedule.
    #[must_use]
    pub fn sampling(&self) -> SamplingMode {
        self.sampling
    }

    /// Maps a sample slot index `0..sampled_len` to the underlying dataset row index `0..total_rows`.
    #[inline]
    #[must_use]
    pub fn sampled_row_index(&self, slot: u64) -> Option<u64> {
        if slot >= self.sampled_len {
            return None;
        }
        match self.sample_perm {
            Some(perm) => perm.permute(slot),
            None => Some(slot),
        }
    }

    /// Computes the underlying dataset row index `0..total_rows` for dispatch cursor `cursor`.
    ///
    /// Returns `None` when `cursor >= total_scheduled`.
    #[inline]
    #[must_use]
    pub fn row_index_at(&self, cursor: u64) -> Option<u64> {
        if cursor >= self.total_scheduled {
            return None;
        }
        if let Some(bounded) = self.bounded_perm {
            let p = bounded.permute(cursor)?;
            let slot = p % self.sampled_len;
            return self.sampled_row_index(slot);
        }

        match self.sampling {
            SamplingMode::Sequential => self.sampled_row_index(cursor % self.sampled_len),
            SamplingMode::Shuffle => {
                let epoch = cursor / self.sampled_len;
                let offset = cursor % self.sampled_len;
                let epoch_perm =
                    FeistelPermutation::new(self.sampled_len, self.seed, TAG_EPOCH_SHUFFLE, epoch)
                        .ok()?;
                let slot = epoch_perm.permute(offset)?;
                self.sampled_row_index(slot)
            }
            SamplingMode::Random => {
                let slot = draw_unbiased_u64(self.seed, cursor, self.sampled_len);
                self.sampled_row_index(slot)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use std::collections::BTreeSet;

    fn assert_full_bijection(domain: u64, seed: u64, salt: u64) {
        let perm = FeistelPermutation::new(domain, seed, TAG_SAMPLE, salt).unwrap();
        let n_usize = usize::try_from(domain).unwrap();
        let mut seen = vec![false; n_usize];
        for x in 0..domain {
            let y = perm.permute(x).expect("in-domain output");
            assert!(y < domain, "output {y} out of range for domain {domain}");
            let slot = usize::try_from(y).unwrap();
            assert!(!seen[slot], "duplicate output {y} for domain {domain}");
            seen[slot] = true;
            assert_eq!(perm.invert(y), Some(x), "inverse mismatch for x={x}");
        }
        assert!(seen.into_iter().all(|v| v), "incomplete bijection");
        assert_eq!(perm.permute(domain), None);
        assert_eq!(perm.invert(domain), None);
    }

    #[test]
    fn test_feistel_boundary_domains_and_power_of_four_edges() {
        assert!(FeistelPermutation::new(0, 1, TAG_SAMPLE, 0).is_err());

        for domain in [
            1u64, 2, 3, 4, 5, 15, 16, 17, 63, 64, 65, 255, 256, 257, 1024, 1025,
        ] {
            for seed in [0u64, 1, 42, u64::MAX] {
                assert_full_bijection(domain, seed, 7);
            }
        }
    }

    #[test]
    fn test_feistel_large_u64_domains_invertible_and_unique() {
        let large_domains = [
            u64::from(u32::MAX) - 1,
            u64::from(u32::MAX),
            u64::from(u32::MAX) + 1,
            u64::from(u32::MAX) + 17,
            1u64 << 40,
            (1u64 << 40) + 1,
            u64::MAX - 1,
            u64::MAX,
        ];

        for domain in large_domains {
            let perm =
                FeistelPermutation::new(domain, 0xDEAD_BEEF_CAFE_BABE, TAG_SAMPLE, 99).unwrap();
            let mut outputs = BTreeSet::new();
            let probe_points = [
                0u64,
                1,
                2,
                123_456,
                domain / 3,
                domain / 2,
                domain - 2,
                domain - 1,
            ];
            for x in probe_points {
                let y = perm.permute(x).unwrap();
                assert!(y < domain);
                assert_eq!(perm.invert(y), Some(x));
                assert!(outputs.insert(y), "collision on large domain {domain}");
            }
            assert_eq!(perm.permute(domain), None);
            if domain < u64::MAX {
                assert_eq!(perm.permute(domain + 1), None);
            }
        }
    }

    #[test]
    fn test_feistel_chi_square_position_uniformity() {
        // Test null hypothesis: across independent seeds, slot j is equally likely to map to any
        // position 0..N-1. Check marginal position distribution of all indices (chi-square df = N-1).
        let trials = 20_000usize;
        for n in [2usize, 3, 4, 5, 10, 16, 17, 50] {
            let mut counts = vec![vec![0usize; n]; n];
            for t in 0..trials {
                let perm = FeistelPermutation::new(n as u64, (t as u64) + 1, TAG_EPOCH_SHUFFLE, 0)
                    .unwrap();
                for (slot, row) in counts.iter_mut().enumerate() {
                    let y = usize::try_from(perm.permute(slot as u64).unwrap()).unwrap();
                    row[y] += 1;
                }
            }

            let expected = trials as f64 / n as f64;
            let df = (n - 1) as f64;
            // Wilson-Hilferty approximation of upper chi-square quantile at z = 5.0 (~p < 3e-7)
            let wh_term = 1.0 - (2.0 / (9.0 * df)) + 5.0 * (2.0 / (9.0 * df)).sqrt();
            let critical = df * wh_term.powi(3);

            for (slot, row) in counts.iter().enumerate() {
                let chi_sq: f64 = row
                    .iter()
                    .map(|&obs| {
                        let diff = obs as f64 - expected;
                        (diff * diff) / expected
                    })
                    .sum();
                assert!(
                    chi_sq <= critical,
                    "Chi-square uniformity failed for N={n}, slot={slot}: chi_sq={chi_sq:.2} > critical={critical:.2}"
                );
            }
        }
    }

    proptest! {
        #[test]
        fn prop_feistel_bijection_roundtrip(
            domain in 1u64..=512,
            seed in any::<u64>(),
            salt in any::<u64>(),
        ) {
            let perm = FeistelPermutation::new(domain, seed, TAG_SAMPLE, salt).unwrap();
            let n = usize::try_from(domain).unwrap();
            let mut seen = vec![false; n];
            for x in 0..domain {
                let y = perm.permute(x).unwrap();
                prop_assert!(y < domain);
                let idx = usize::try_from(y).unwrap();
                prop_assert!(!seen[idx]);
                seen[idx] = true;
                prop_assert_eq!(perm.invert(y), Some(x));
            }
            prop_assert!(seen.into_iter().all(|v| v));
        }

        #[test]
        fn prop_feistel_schedule_bounds_and_exact_counts(
            total_rows in 1usize..=200,
            raw_sample in prop::option::of(1usize..=240),
            max_uses in 1u8..=5,
            mode_idx in 0u8..=2,
            seed in any::<u64>(),
        ) {
            let sampling = match mode_idx {
                0 => SamplingMode::Sequential,
                1 => SamplingMode::Shuffle,
                _ => SamplingMode::Random,
            };
            let sched = FeistelSchedule::new(total_rows, sampling, raw_sample, Some(max_uses), seed).unwrap();
            let expected_sampled = raw_sample.map_or(total_rows, |k| k.min(total_rows)) as u64;
            prop_assert_eq!(sched.sampled_len(), expected_sampled);
            prop_assert_eq!(sched.total_scheduled(), expected_sampled * u64::from(max_uses));

            let mut row_counts = std::collections::BTreeMap::new();
            for c in 0..sched.total_scheduled() {
                let row = sched.row_index_at(c).unwrap();
                prop_assert!(row < total_rows as u64);
                *row_counts.entry(row).or_insert(0u8) += 1;
            }
            prop_assert_eq!(row_counts.len(), usize::try_from(expected_sampled).unwrap());
            prop_assert!(row_counts.values().all(|&cnt| cnt == max_uses));
            prop_assert_eq!(sched.row_index_at(sched.total_scheduled()), None);
        }
    }
}
