//! Quasi-succinct Elias-Fano monotone sequence index and portable `<sha256>.ef.v1` sidecar format.
//!
//! Compresses monotonically non-decreasing byte offsets `[x_0, ..., x_{n-1}]` into `2 + ceil(log2(U/n))`
//! bits per element with `O(1)` broadword `select1` random access and contiguous range iteration, plus
//! a checksummed little-endian sidecar (`EVEFIDX\0`) for instant zero-scan dataset loading.

use crate::engine::mapped_data_source::{MappedFormat, RowSpan};
use anyhow::{Context, Result, anyhow, bail};
use sha2::{Digest, Sha256};
use std::fs::File;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use thiserror::Error;
use uuid::Uuid;

const SAMPLE_RATE: usize = 64;
const MAX_DENSE_SAMPLE_WORDS: usize = 16;
const OVERFLOW_TAG_BIT: u64 = 1u64 << 63;

const SIDECAR_MAGIC: &[u8; 8] = b"EVEFIDX\0";
pub const SIDECAR_FORMAT_VERSION: u16 = 1;
pub const FLAG_HAS_HEADER: u32 = 1 << 0;
pub const FLAG_HAS_CRLF: u32 = 1 << 1;
pub const FLAG_HAS_UTF8_BOM: u32 = 1 << 2;
pub const FLAG_NO_TRAILING_NEWLINE: u32 = 1 << 3;

/// Select the 0-based bit position of the `k`-th set bit (`k < word.count_ones()`) using
/// branchless 6-step broadword popcount halving.
#[inline]
#[must_use]
fn select_in_word(word: u64, mut k: u32) -> u32 {
    let mut pos = 0u32;

    let lo32 = (word as u32).count_ones();
    if k >= lo32 {
        k -= lo32;
        pos += 32;
    }

    let w16 = ((word >> pos) & 0xFFFF) as u32;
    let c16 = w16.count_ones();
    if k >= c16 {
        k -= c16;
        pos += 16;
    }

    let w8 = ((word >> pos) & 0xFF) as u32;
    let c8 = w8.count_ones();
    if k >= c8 {
        k -= c8;
        pos += 8;
    }

    let w4 = ((word >> pos) & 0x0F) as u32;
    let c4 = w4.count_ones();
    if k >= c4 {
        k -= c4;
        pos += 4;
    }

    let w2 = ((word >> pos) & 0x03) as u32;
    let c2 = w2.count_ones();
    if k >= c2 {
        k -= c2;
        pos += 2;
    }

    let b0 = ((word >> pos) & 0x01) as u32;
    if k >= b0 {
        pos += 1;
    }

    pos
}

/// Quasi-succinct Elias-Fano monotone non-decreasing `u64` sequence with `O(1)` `select1`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EliasFano {
    len: usize,
    universe: u64,
    lower_bits: u8,
    lower_mask: u64,
    lower: Vec<u64>,
    upper: Vec<u64>,
    select_samples: Vec<u64>,
    select_overflow: Vec<u64>,
}

impl EliasFano {
    /// Builds an `EliasFano` structure from a monotonically non-decreasing slice of `u64` values.
    ///
    /// # Errors
    /// Returns an error if `values` is not sorted in non-decreasing order.
    #[hotpath::measure]
    pub fn from_sorted(values: &[u64]) -> Result<Self> {
        let len = values.len();
        if len == 0 {
            return Ok(Self {
                len: 0,
                universe: 0,
                lower_bits: 0,
                lower_mask: 0,
                lower: Vec::new(),
                upper: Vec::new(),
                select_samples: Vec::new(),
                select_overflow: Vec::new(),
            });
        }

        let universe = *values.last().unwrap_or(&0);
        let len_u64 = u64::try_from(len).context("EliasFano length overflows u64")?;
        let lower_bits = if universe < len_u64 {
            0u8
        } else {
            let ratio = universe / len_u64;
            u8::try_from(ratio.ilog2().min(63)).unwrap_or(63)
        };
        let lower_mask = if lower_bits == 0 {
            0u64
        } else {
            (1u64 << lower_bits) - 1
        };

        let lower_words = if lower_bits == 0 {
            0
        } else {
            let total_lower_bits = len
                .checked_mul(usize::from(lower_bits))
                .ok_or_else(|| anyhow!("EliasFano lower bit count overflow"))?;
            total_lower_bits.div_ceil(64) + 1
        };
        let mut lower = vec![0u64; lower_words];

        let max_upper = universe >> lower_bits;
        let max_bit_pos = max_upper
            .checked_add(len_u64.saturating_sub(1))
            .ok_or_else(|| anyhow!("EliasFano upper bit position overflow"))?;
        let upper_words = usize::try_from(max_bit_pos / 64 + 1)
            .context("EliasFano upper bitvector exceeds addressable memory")?;
        let mut upper = vec![0u64; upper_words];

        let mut prev = 0u64;
        for (i, &val) in values.iter().enumerate() {
            if i > 0 && val < prev {
                bail!(
                    "EliasFano sequence must be non-decreasing: values[{}]={} < values[{}]={}",
                    i,
                    val,
                    i - 1,
                    prev
                );
            }
            prev = val;

            if lower_bits > 0 {
                let low = val & lower_mask;
                let bit_idx = i * usize::from(lower_bits);
                let word_idx = bit_idx / 64;
                let offset = bit_idx % 64;
                lower[word_idx] |= low << offset;
                if offset + usize::from(lower_bits) > 64 {
                    lower[word_idx + 1] |= low >> (64 - offset);
                }
            }

            let high = val >> lower_bits;
            let up_pos = high + u64::try_from(i).unwrap_or(u64::MAX);
            let u_word = usize::try_from(up_pos / 64).context("Upper word index overflow")?;
            let u_bit = u32::try_from(up_pos % 64).unwrap_or(0);
            upper[u_word] |= 1u64 << u_bit;
        }

        let (select_samples, select_overflow) = build_select_index(&upper, len);
        Ok(Self {
            len,
            universe,
            lower_bits,
            lower_mask,
            lower,
            upper,
            select_samples,
            select_overflow,
        })
    }

    /// Reconstructs an `EliasFano` structure from raw serialized components after validating invariants.
    fn from_raw_parts(
        len: usize,
        universe: u64,
        lower_bits: u8,
        lower: Vec<u64>,
        upper: Vec<u64>,
        select_samples: Vec<u64>,
        select_overflow: Vec<u64>,
    ) -> Result<Self> {
        if lower_bits > 63 {
            bail!("Invalid EliasFano lower_bits {}", lower_bits);
        }
        let lower_mask = if lower_bits == 0 {
            0u64
        } else {
            (1u64 << lower_bits) - 1
        };

        if len == 0 {
            return Ok(Self {
                len: 0,
                universe: 0,
                lower_bits: 0,
                lower_mask: 0,
                lower: Vec::new(),
                upper: Vec::new(),
                select_samples: Vec::new(),
                select_overflow: Vec::new(),
            });
        }

        if lower_bits > 0 {
            let needed = len
                .checked_mul(usize::from(lower_bits))
                .ok_or_else(|| anyhow!("EliasFano lower bit size overflow"))?
                .div_ceil(64)
                + 1;
            if lower.len() < needed {
                bail!("Truncated EliasFano lower word table");
            }
        }

        let total_ones: usize = upper.iter().map(|w| w.count_ones() as usize).sum();
        if total_ones != len {
            bail!("Corrupt EliasFano upper bitvector: expected {len} set bits, found {total_ones}");
        }

        let expected_samples = len.div_ceil(SAMPLE_RATE);
        if select_samples.len() != expected_samples {
            bail!(
                "Corrupt EliasFano select sample table: expected {}, got {}",
                expected_samples,
                select_samples.len()
            );
        }
        let max_upper_bits = u64::try_from(upper.len().saturating_mul(64)).unwrap_or(u64::MAX);
        for (block_idx, &entry) in select_samples.iter().enumerate() {
            if entry & OVERFLOW_TAG_BIT != 0 {
                let offset = usize::try_from(entry & !OVERFLOW_TAG_BIT)
                    .context("EliasFano overflow offset overflow")?;
                let block_len = if block_idx + 1 == expected_samples {
                    len - block_idx * SAMPLE_RATE
                } else {
                    SAMPLE_RATE
                };
                if offset + block_len > select_overflow.len() {
                    bail!("Corrupt EliasFano select_overflow bounds");
                }
            } else if entry >= max_upper_bits {
                bail!("Corrupt EliasFano select_samples bit position");
            }
        }

        Ok(Self {
            len,
            universe,
            lower_bits,
            lower_mask,
            lower,
            upper,
            select_samples,
            select_overflow,
        })
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.len
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[must_use]
    pub fn heap_bytes(&self) -> usize {
        (self.lower.capacity()
            + self.upper.capacity()
            + self.select_samples.capacity()
            + self.select_overflow.capacity())
            * std::mem::size_of::<u64>()
    }

    #[inline]
    #[must_use]
    fn get_lower(&self, idx: usize) -> u64 {
        if self.lower_bits == 0 {
            return 0;
        }
        let bit_idx = idx * usize::from(self.lower_bits);
        let word_idx = bit_idx / 64;
        let offset = bit_idx % 64;
        let low = self.lower[word_idx] >> offset;
        let combined = if offset + usize::from(self.lower_bits) > 64 {
            low | (self.lower[word_idx + 1] << (64 - offset))
        } else {
            low
        };
        combined & self.lower_mask
    }

    /// Returns the bit position of the `idx`-th 1-bit (`0 <= idx < len`) in `upper`.
    #[inline]
    #[must_use]
    fn select1(&self, idx: usize) -> u64 {
        let block = idx / SAMPLE_RATE;
        let in_block = idx % SAMPLE_RATE;
        let sample = self.select_samples[block];

        if sample & OVERFLOW_TAG_BIT != 0 {
            let offset = (sample & !OVERFLOW_TAG_BIT) as usize;
            return self.select_overflow[offset + in_block];
        }

        let start_bit = sample;
        if in_block == 0 {
            return start_bit;
        }

        let mut word_idx = (start_bit / 64) as usize;
        let bit_off = (start_bit % 64) as u32;
        let mut word = self.upper[word_idx] & (!0u64 << bit_off);
        let mut remaining = in_block as u32;

        loop {
            let ones = word.count_ones();
            if remaining < ones {
                let bit = select_in_word(word, remaining);
                return (word_idx as u64) * 64 + u64::from(bit);
            }
            remaining -= ones;
            word_idx += 1;
            word = self.upper[word_idx];
        }
    }

    /// Returns the value at `idx` in `O(1)` time.
    #[inline]
    #[must_use]
    pub fn get(&self, idx: usize) -> Option<u64> {
        if idx >= self.len {
            return None;
        }
        let bit_pos = self.select1(idx);
        let high = bit_pos - (idx as u64);
        Some((high << self.lower_bits) | self.get_lower(idx))
    }

    /// Returns `(values[idx], values[idx + 1])` using a single `select1(idx)` and one bit step.
    #[inline]
    #[must_use]
    pub fn get_pair(&self, idx: usize) -> Option<(u64, u64)> {
        if idx + 1 >= self.len {
            return None;
        }
        let pos0 = self.select1(idx);
        let high0 = pos0 - (idx as u64);
        let val0 = (high0 << self.lower_bits) | self.get_lower(idx);

        // Step strictly past pos0 in upper to locate the (idx + 1)-th 1-bit without a second select1.
        let mut word_idx = (pos0 / 64) as usize;
        let bit_off = (pos0 % 64) as u32;
        let mask_after = if bit_off >= 63 {
            0u64
        } else {
            !0u64 << (bit_off + 1)
        };
        let mut w = self.upper[word_idx] & mask_after;
        while w == 0 {
            word_idx += 1;
            w = self.upper[word_idx];
        }
        let pos1 = (word_idx as u64) * 64 + u64::from(w.trailing_zeros());
        let high1 = pos1 - ((idx + 1) as u64);
        let val1 = (high1 << self.lower_bits) | self.get_lower(idx + 1);
        Some((val0, val1))
    }

    /// Returns a sequential iterator yielding elements starting at `start`.
    #[must_use]
    pub fn iter_from(&self, start: usize) -> EliasFanoIter<'_> {
        if start >= self.len {
            return EliasFanoIter {
                ef: self,
                idx: self.len,
                word_idx: self.upper.len(),
                current_word: 0,
            };
        }
        let pos = self.select1(start);
        let word_idx = (pos / 64) as usize;
        let bit_off = (pos % 64) as u32;
        let current_word = self.upper[word_idx] & (!0u64 << bit_off);
        EliasFanoIter {
            ef: self,
            idx: start,
            word_idx,
            current_word,
        }
    }
}

fn build_select_index(upper: &[u64], len: usize) -> (Vec<u64>, Vec<u64>) {
    if len == 0 {
        return (Vec::new(), Vec::new());
    }
    let num_blocks = len.div_ceil(SAMPLE_RATE);
    let mut samples = vec![0u64; num_blocks];
    let mut overflow = Vec::new();

    let mut positions = [0u64; SAMPLE_RATE];
    let mut in_block = 0usize;
    let mut block_idx = 0usize;

    for (w_idx, &orig_word) in upper.iter().enumerate() {
        let mut w = orig_word;
        while w != 0 {
            let bit = w.trailing_zeros();
            w &= w - 1;
            let bit_pos = (w_idx as u64) * 64 + u64::from(bit);
            positions[in_block] = bit_pos;
            in_block += 1;
            if in_block == SAMPLE_RATE {
                let first_word = (positions[0] / 64) as usize;
                let last_word = (positions[SAMPLE_RATE - 1] / 64) as usize;
                if last_word - first_word > MAX_DENSE_SAMPLE_WORDS {
                    let off = u64::try_from(overflow.len()).unwrap_or(0);
                    samples[block_idx] = OVERFLOW_TAG_BIT | off;
                    overflow.extend_from_slice(&positions);
                } else {
                    samples[block_idx] = positions[0];
                }
                block_idx += 1;
                in_block = 0;
            }
        }
    }

    if in_block > 0 {
        let first_word = (positions[0] / 64) as usize;
        let last_word = (positions[in_block - 1] / 64) as usize;
        if last_word - first_word > MAX_DENSE_SAMPLE_WORDS {
            let off = u64::try_from(overflow.len()).unwrap_or(0);
            samples[block_idx] = OVERFLOW_TAG_BIT | off;
            overflow.extend_from_slice(&positions[..in_block]);
        } else {
            samples[block_idx] = positions[0];
        }
    }

    (samples, overflow)
}

/// Sequential forward iterator over an [`EliasFano`] sequence.
pub struct EliasFanoIter<'a> {
    ef: &'a EliasFano,
    idx: usize,
    word_idx: usize,
    current_word: u64,
}

impl Iterator for EliasFanoIter<'_> {
    type Item = u64;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.idx >= self.ef.len {
            return None;
        }
        while self.current_word == 0 {
            self.word_idx += 1;
            if self.word_idx >= self.ef.upper.len() {
                self.idx = self.ef.len;
                return None;
            }
            self.current_word = self.ef.upper[self.word_idx];
        }
        let bit = self.current_word.trailing_zeros();
        self.current_word &= self.current_word - 1;
        let bit_pos = (self.word_idx as u64) * 64 + u64::from(bit);
        let high = bit_pos - (self.idx as u64);
        let val = (high << self.ef.lower_bits) | self.ef.get_lower(self.idx);
        self.idx += 1;
        Some(val)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let rem = self.ef.len.saturating_sub(self.idx);
        (rem, Some(rem))
    }
}

impl ExactSizeIterator for EliasFanoIter<'_> {}

/// Encoding layout of byte spans inside [`EliasFanoSpanIndex`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum SpanEncoding {
    /// CSV contiguous start offsets `[s_0, s_1, ..., s_{n-1}, end_{n-1}]` (`n + 1` elements).
    CsvContiguousStarts = 1,
    /// Interleaved non-decreasing `[s_0, e_0, s_1, e_1, ...]` (`2n` elements) for JSON/NDJSON or gapped CSV.
    InterleavedStartEnd = 2,
}

impl SpanEncoding {
    fn from_u8(raw: u8) -> Option<Self> {
        match raw {
            1 => Some(Self::CsvContiguousStarts),
            2 => Some(Self::InterleavedStartEnd),
            _ => None,
        }
    }
}

/// Quasi-succinct byte-span index replacing `Vec<RowSpan>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EliasFanoSpanIndex {
    encoding: SpanEncoding,
    row_count: usize,
    ef: EliasFano,
}

impl EliasFanoSpanIndex {
    /// Encodes `spans` into Elias-Fano representation, using contiguous starts when `prefer_contiguous`
    /// holds and every adjacent span satisfies `spans[i].start + spans[i].len == spans[i+1].start`.
    ///
    /// # Errors
    /// Returns an error if `spans` are empty, non-monotone, or overflow `u64`/`u32` limits.
    #[hotpath::measure]
    pub fn from_raw_spans(spans: &[RowSpan], prefer_contiguous: bool) -> Result<Self> {
        if spans.is_empty() {
            bail!("Cannot build EliasFanoSpanIndex from empty spans");
        }
        let contiguous = prefer_contiguous
            && spans.windows(2).all(|w| {
                w[0].start
                    .checked_add(u64::from(w[0].len))
                    .is_some_and(|end| end == w[1].start)
            });

        if contiguous {
            let mut vals = Vec::with_capacity(spans.len() + 1);
            for sp in spans {
                vals.push(sp.start);
            }
            let last = spans.last().expect("non-empty checked");
            let last_end = last
                .start
                .checked_add(u64::from(last.len))
                .ok_or_else(|| anyhow!("Last row span end overflow"))?;
            vals.push(last_end);
            let ef = EliasFano::from_sorted(&vals)?;
            Ok(Self {
                encoding: SpanEncoding::CsvContiguousStarts,
                row_count: spans.len(),
                ef,
            })
        } else {
            let mut vals = Vec::with_capacity(spans.len() * 2);
            for sp in spans {
                let end = sp
                    .start
                    .checked_add(u64::from(sp.len))
                    .ok_or_else(|| anyhow!("Row span end overflow"))?;
                vals.push(sp.start);
                vals.push(end);
            }
            let ef = EliasFano::from_sorted(&vals)?;
            Ok(Self {
                encoding: SpanEncoding::InterleavedStartEnd,
                row_count: spans.len(),
                ef,
            })
        }
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.row_count
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.row_count == 0
    }

    #[must_use]
    pub fn encoding(&self) -> SpanEncoding {
        self.encoding
    }

    #[must_use]
    pub fn heap_bytes(&self) -> usize {
        self.ef.heap_bytes()
    }

    /// Random-access lookup for `RowSpan` at `idx` in `O(1)` time.
    #[inline]
    #[must_use]
    #[hotpath::measure]
    pub fn get(&self, idx: usize) -> Option<RowSpan> {
        if idx >= self.row_count {
            return None;
        }
        match self.encoding {
            SpanEncoding::CsvContiguousStarts => {
                let (start, end) = self.ef.get_pair(idx)?;
                let len = u32::try_from(end.saturating_sub(start)).ok()?;
                Some(RowSpan { start, len })
            }
            SpanEncoding::InterleavedStartEnd => {
                let (start, end) = self.ef.get_pair(idx * 2)?;
                let len = u32::try_from(end.saturating_sub(start)).ok()?;
                Some(RowSpan { start, len })
            }
        }
    }

    /// Contiguous range iterator yielding up to `count` spans starting at row `start`.
    #[must_use]
    #[hotpath::measure]
    pub fn iter_range(&self, start: usize, count: usize) -> SpanRangeIter<'_> {
        let clamped_start = start.min(self.row_count);
        let remaining = self.row_count - clamped_start;
        let len = count.min(remaining);
        match self.encoding {
            SpanEncoding::CsvContiguousStarts => {
                if len == 0 {
                    SpanRangeIter::Empty
                } else {
                    let mut inner = self.ef.iter_from(clamped_start);
                    let first = inner.next();
                    SpanRangeIter::Contiguous {
                        inner,
                        prev_start: first,
                        remaining: len,
                    }
                }
            }
            SpanEncoding::InterleavedStartEnd => SpanRangeIter::Interleaved {
                inner: self.ef.iter_from(clamped_start * 2),
                remaining: len,
            },
        }
    }
}

/// Iterator yielding contiguous [`RowSpan`] slices from an [`EliasFanoSpanIndex`].
pub enum SpanRangeIter<'a> {
    Empty,
    Contiguous {
        inner: EliasFanoIter<'a>,
        prev_start: Option<u64>,
        remaining: usize,
    },
    Interleaved {
        inner: EliasFanoIter<'a>,
        remaining: usize,
    },
}

impl Iterator for SpanRangeIter<'_> {
    type Item = RowSpan;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Empty => None,
            Self::Contiguous {
                inner,
                prev_start,
                remaining,
            } => {
                if *remaining == 0 {
                    return None;
                }
                let start = (*prev_start)?;
                let end = inner.next()?;
                *prev_start = Some(end);
                *remaining -= 1;
                let len = u32::try_from(end.saturating_sub(start)).ok()?;
                Some(RowSpan { start, len })
            }
            Self::Interleaved { inner, remaining } => {
                if *remaining == 0 {
                    return None;
                }
                let start = inner.next()?;
                let end = inner.next()?;
                *remaining -= 1;
                let len = u32::try_from(end.saturating_sub(start)).ok()?;
                Some(RowSpan { start, len })
            }
        }
    }
}

/// Prometheus/telemetry outcome recorded when attempting to open a dataset index sidecar.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SidecarOutcome {
    Hit,
    Miss,
    Corrupt,
    VersionMismatch,
    HeaderModeMismatch,
    NotApplicable,
}

impl SidecarOutcome {
    #[must_use]
    pub fn metric_label(self) -> Option<&'static str> {
        match self {
            Self::Hit => Some("hit"),
            Self::Miss => Some("miss"),
            Self::Corrupt => Some("corrupt"),
            Self::VersionMismatch => Some("version_mismatch"),
            Self::HeaderModeMismatch | Self::NotApplicable => None,
        }
    }
}

/// Atomic counters for worker-side Elias-Fano sidecar load outcomes reported via gRPC heartbeats.
#[derive(Debug, Default)]
pub struct SidecarOutcomeCounters {
    pub hit: AtomicU64,
    pub miss: AtomicU64,
    pub corrupt: AtomicU64,
    pub version_mismatch: AtomicU64,
}

impl SidecarOutcomeCounters {
    pub fn record(&self, outcome: SidecarOutcome) {
        match outcome {
            SidecarOutcome::Hit => {
                self.hit.fetch_add(1, Ordering::Relaxed);
            }
            SidecarOutcome::Miss => {
                self.miss.fetch_add(1, Ordering::Relaxed);
            }
            SidecarOutcome::Corrupt => {
                self.corrupt.fetch_add(1, Ordering::Relaxed);
            }
            SidecarOutcome::VersionMismatch => {
                self.version_mismatch.fetch_add(1, Ordering::Relaxed);
            }
            SidecarOutcome::HeaderModeMismatch | SidecarOutcome::NotApplicable => {}
        }
    }

    #[must_use]
    pub fn drain(&self) -> (u64, u64, u64, u64) {
        (
            self.hit.swap(0, Ordering::Relaxed),
            self.miss.swap(0, Ordering::Relaxed),
            self.corrupt.swap(0, Ordering::Relaxed),
            self.version_mismatch.swap(0, Ordering::Relaxed),
        )
    }
}

/// Validation failure category returned when decoding a sidecar file.
#[derive(Debug, Error)]
pub enum SidecarLoadError {
    #[error("sidecar version mismatch: found {found}, supported {supported}")]
    VersionMismatch { found: u16, supported: u16 },
    #[error("corrupt sidecar index: {0}")]
    Corrupt(String),
}

/// Portable, checksummed `<sha256>.ef.v1` sidecar payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MappedIndexSidecar {
    pub mapped_format: MappedFormat,
    pub flags: u32,
    pub dataset_sha256: [u8; 32],
    pub dataset_byte_size: u64,
    pub header_row_offset: u64,
    pub headers: Vec<String>,
    pub index: EliasFanoSpanIndex,
}

impl MappedIndexSidecar {
    #[must_use]
    pub fn has_header(&self) -> bool {
        self.flags & FLAG_HAS_HEADER != 0
    }

    /// Serializes this sidecar into portable little-endian `<sha256>.ef.v1` bytes with trailing SHA-256.
    #[hotpath::measure]
    pub fn encode_bytes(&self) -> Result<Vec<u8>> {
        let headers_json = serde_json::to_vec(&self.headers)?;
        let headers_json_len =
            u32::try_from(headers_json.len()).context("Sidecar headers JSON exceeds u32::MAX")?;

        let ef = &self.index.ef;
        let payload_u64s =
            ef.lower.len() + ef.upper.len() + ef.select_samples.len() + ef.select_overflow.len();
        let est_cap = 128 + headers_json.len() + payload_u64s * 8 + 32;
        let mut buf = Vec::with_capacity(est_cap);

        buf.extend_from_slice(SIDECAR_MAGIC);
        buf.extend_from_slice(&SIDECAR_FORMAT_VERSION.to_le_bytes());
        let fmt_byte = match self.mapped_format {
            MappedFormat::Csv => 1u8,
            MappedFormat::JsonArray => 2u8,
            MappedFormat::Ndjson => 3u8,
        };
        buf.push(fmt_byte);
        buf.push(self.index.encoding as u8);
        buf.extend_from_slice(&self.flags.to_le_bytes());
        buf.extend_from_slice(&self.dataset_sha256);
        buf.extend_from_slice(&self.dataset_byte_size.to_le_bytes());
        buf.extend_from_slice(
            &u64::try_from(self.index.row_count)
                .context("row_count exceeds u64")?
                .to_le_bytes(),
        );
        buf.extend_from_slice(&self.header_row_offset.to_le_bytes());
        buf.extend_from_slice(&headers_json_len.to_le_bytes());
        buf.extend_from_slice(&headers_json);

        buf.extend_from_slice(
            &u64::try_from(ef.len)
                .context("ef.len exceeds u64")?
                .to_le_bytes(),
        );
        buf.extend_from_slice(&ef.universe.to_le_bytes());
        buf.push(ef.lower_bits);
        buf.extend_from_slice(&[0u8; 7]); // aligned padding
        buf.extend_from_slice(
            &u64::try_from(ef.lower.len())
                .context("lower.len exceeds u64")?
                .to_le_bytes(),
        );
        buf.extend_from_slice(
            &u64::try_from(ef.upper.len())
                .context("upper.len exceeds u64")?
                .to_le_bytes(),
        );
        buf.extend_from_slice(
            &u64::try_from(ef.select_samples.len())
                .context("select_samples.len exceeds u64")?
                .to_le_bytes(),
        );
        buf.extend_from_slice(
            &u64::try_from(ef.select_overflow.len())
                .context("select_overflow.len exceeds u64")?
                .to_le_bytes(),
        );

        for words in [
            &ef.lower,
            &ef.upper,
            &ef.select_samples,
            &ef.select_overflow,
        ] {
            for &w in words {
                buf.extend_from_slice(&w.to_le_bytes());
            }
        }

        let digest: [u8; 32] = Sha256::digest(&buf).into();
        buf.extend_from_slice(&digest);
        Ok(buf)
    }

    /// Decodes and cryptographically verifies a `<sha256>.ef.v1` sidecar byte buffer.
    #[hotpath::measure]
    pub fn decode_and_verify(
        bytes: &[u8],
        expected_sha256: Option<&str>,
        expected_byte_size: u64,
    ) -> std::result::Result<Self, SidecarLoadError> {
        if bytes.len() < 8 + 2 + 1 + 1 + 4 + 32 + 8 + 8 + 8 + 4 + 32 {
            return Err(SidecarLoadError::Corrupt(
                "sidecar buffer shorter than minimum header + trailer".to_string(),
            ));
        }
        if &bytes[..8] != SIDECAR_MAGIC {
            return Err(SidecarLoadError::Corrupt(
                "invalid sidecar magic bytes".to_string(),
            ));
        }

        let version = u16::from_le_bytes([bytes[8], bytes[9]]);
        if version != SIDECAR_FORMAT_VERSION {
            return Err(SidecarLoadError::VersionMismatch {
                found: version,
                supported: SIDECAR_FORMAT_VERSION,
            });
        }

        let body_end = bytes.len() - 32;
        let expected_trailer: [u8; 32] = Sha256::digest(&bytes[..body_end]).into();
        if bytes[body_end..] != expected_trailer {
            return Err(SidecarLoadError::Corrupt(
                "sidecar SHA-256 checksum mismatch".to_string(),
            ));
        }

        let mut cursor = 10usize;
        let mapped_format = match bytes[cursor] {
            1 => MappedFormat::Csv,
            2 => MappedFormat::JsonArray,
            3 => MappedFormat::Ndjson,
            other => {
                return Err(SidecarLoadError::Corrupt(format!(
                    "unknown mapped format tag {other}"
                )));
            }
        };
        cursor += 1;

        let encoding = SpanEncoding::from_u8(bytes[cursor]).ok_or_else(|| {
            SidecarLoadError::Corrupt(format!("unknown span encoding tag {}", bytes[cursor]))
        })?;
        cursor += 1;

        let read_u32 = |pos: &mut usize| -> std::result::Result<u32, SidecarLoadError> {
            let slice = bytes
                .get(*pos..*pos + 4)
                .ok_or_else(|| SidecarLoadError::Corrupt("truncated u32".to_string()))?;
            *pos += 4;
            Ok(u32::from_le_bytes([slice[0], slice[1], slice[2], slice[3]]))
        };
        let read_u64 = |pos: &mut usize| -> std::result::Result<u64, SidecarLoadError> {
            let slice = bytes
                .get(*pos..*pos + 8)
                .ok_or_else(|| SidecarLoadError::Corrupt("truncated u64".to_string()))?;
            *pos += 8;
            Ok(u64::from_le_bytes([
                slice[0], slice[1], slice[2], slice[3], slice[4], slice[5], slice[6], slice[7],
            ]))
        };

        let flags = read_u32(&mut cursor)?;
        let sha_slice = bytes
            .get(cursor..cursor + 32)
            .ok_or_else(|| SidecarLoadError::Corrupt("truncated dataset_sha256".to_string()))?;
        let mut dataset_sha256 = [0u8; 32];
        dataset_sha256.copy_from_slice(sha_slice);
        cursor += 32;

        if let Some(exp_hex) = expected_sha256 {
            let actual_hex = hex::encode(dataset_sha256);
            if !actual_hex.eq_ignore_ascii_case(exp_hex.trim()) {
                return Err(SidecarLoadError::Corrupt(format!(
                    "dataset sha256 mismatch: sidecar={actual_hex} expected={exp_hex}"
                )));
            }
        }

        let dataset_byte_size = read_u64(&mut cursor)?;
        if dataset_byte_size != expected_byte_size {
            return Err(SidecarLoadError::Corrupt(format!(
                "dataset byte_size mismatch: sidecar={dataset_byte_size} actual={expected_byte_size}"
            )));
        }

        let row_count_u64 = read_u64(&mut cursor)?;
        let row_count = usize::try_from(row_count_u64)
            .map_err(|_| SidecarLoadError::Corrupt("row_count exceeds usize".to_string()))?;
        if row_count == 0 {
            return Err(SidecarLoadError::Corrupt(
                "sidecar row_count cannot be zero".to_string(),
            ));
        }

        let header_row_offset = read_u64(&mut cursor)?;
        let headers_len = read_u32(&mut cursor)? as usize;
        let headers_slice = bytes
            .get(cursor..cursor + headers_len)
            .ok_or_else(|| SidecarLoadError::Corrupt("truncated headers JSON".to_string()))?;
        if cursor + headers_len > body_end {
            return Err(SidecarLoadError::Corrupt(
                "headers JSON overruns sidecar body".to_string(),
            ));
        }
        cursor += headers_len;
        let headers: Vec<String> = serde_json::from_slice(headers_slice)
            .map_err(|e| SidecarLoadError::Corrupt(format!("invalid headers JSON: {e}")))?;

        let ef_len = usize::try_from(read_u64(&mut cursor)?)
            .map_err(|_| SidecarLoadError::Corrupt("ef_len exceeds usize".to_string()))?;
        let expected_ef_len = match encoding {
            SpanEncoding::CsvContiguousStarts => row_count.checked_add(1),
            SpanEncoding::InterleavedStartEnd => row_count.checked_mul(2),
        };
        if expected_ef_len != Some(ef_len) {
            return Err(SidecarLoadError::Corrupt(format!(
                "ef_len {ef_len} inconsistent with row_count {row_count}"
            )));
        }
        let universe = read_u64(&mut cursor)?;
        if universe > dataset_byte_size {
            return Err(SidecarLoadError::Corrupt(format!(
                "sidecar universe {universe} exceeds dataset_byte_size {dataset_byte_size}"
            )));
        }
        if cursor + 8 > body_end {
            return Err(SidecarLoadError::Corrupt(
                "truncated EF metadata".to_string(),
            ));
        }
        let lower_bits = bytes[cursor];
        cursor += 8;

        let lower_count = usize::try_from(read_u64(&mut cursor)?)
            .map_err(|_| SidecarLoadError::Corrupt("lower_count exceeds usize".to_string()))?;
        let upper_count = usize::try_from(read_u64(&mut cursor)?)
            .map_err(|_| SidecarLoadError::Corrupt("upper_count exceeds usize".to_string()))?;
        let samples_count = usize::try_from(read_u64(&mut cursor)?)
            .map_err(|_| SidecarLoadError::Corrupt("samples_count exceeds usize".to_string()))?;
        let overflow_count = usize::try_from(read_u64(&mut cursor)?)
            .map_err(|_| SidecarLoadError::Corrupt("overflow_count exceeds usize".to_string()))?;

        let total_u64s = lower_count
            .checked_add(upper_count)
            .and_then(|v| v.checked_add(samples_count))
            .and_then(|v| v.checked_add(overflow_count))
            .ok_or_else(|| SidecarLoadError::Corrupt("u64 table size overflow".to_string()))?;
        let payload_bytes = total_u64s
            .checked_mul(8)
            .ok_or_else(|| SidecarLoadError::Corrupt("u64 byte size overflow".to_string()))?;
        if cursor.checked_add(payload_bytes) != Some(body_end) {
            return Err(SidecarLoadError::Corrupt(format!(
                "sidecar table byte length mismatch: cursor={cursor}, payload={payload_bytes}, body_end={body_end}"
            )));
        }

        let mut read_u64_vec = |count: usize| -> Vec<u64> {
            let mut out = Vec::with_capacity(count);
            for _ in 0..count {
                let s = &bytes[cursor..cursor + 8];
                cursor += 8;
                out.push(u64::from_le_bytes([
                    s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
                ]));
            }
            out
        };
        let lower = read_u64_vec(lower_count);
        let upper = read_u64_vec(upper_count);
        let select_samples = read_u64_vec(samples_count);
        let select_overflow = read_u64_vec(overflow_count);

        let ef = EliasFano::from_raw_parts(
            ef_len,
            universe,
            lower_bits,
            lower,
            upper,
            select_samples,
            select_overflow,
        )
        .map_err(|e| SidecarLoadError::Corrupt(e.to_string()))?;

        Ok(Self {
            mapped_format,
            flags,
            dataset_sha256,
            dataset_byte_size,
            header_row_offset,
            headers,
            index: EliasFanoSpanIndex {
                encoding,
                row_count,
                ef,
            },
        })
    }
}

/// Decodes a 64-char hex SHA-256 digest string into 32 raw bytes.
pub fn parse_sha256_bytes(sha256_hex: &str) -> Result<[u8; 32]> {
    let raw = hex::decode(sha256_hex.trim())
        .with_context(|| format!("Invalid sha256 hex '{}'", sha256_hex))?;
    if raw.len() != 32 {
        bail!("Expected 32-byte sha256 digest, got {} bytes", raw.len());
    }
    let mut out = [0u8; 32];
    out.copy_from_slice(&raw);
    Ok(out)
}

/// Derives sibling `<sha256>.ef.v1` path when `data_path` ends with `<64-hex>.data`.
#[must_use]
pub fn sibling_sidecar_path(data_path: &Path) -> Option<(String, PathBuf)> {
    let fname = data_path.file_name()?.to_str()?;
    let stem = fname.strip_suffix(".data")?;
    if stem.len() != 64 || !stem.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
        return None;
    }
    let sidecar = data_path.with_file_name(format!("{stem}.ef.v1"));
    Some((stem.to_string(), sidecar))
}

/// Atomically writes `bytes` to `sidecar_path` (temp sibling + `sync_all` + `0o444` + `rename`).
pub fn write_sidecar_atomic(sidecar_path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let parent = sidecar_path.parent().unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(parent)?;
    let tmp = parent.join(format!(".tmp-ef-{}", Uuid::new_v4()));
    let write_res = (|| -> std::io::Result<()> {
        let mut f = File::create(&tmp)?;
        f.write_all(bytes)?;
        f.sync_all()?;
        Ok(())
    })();
    if let Err(e) = write_res {
        let _ = std::fs::remove_file(&tmp);
        return Err(e);
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        if let Ok(meta) = std::fs::metadata(&tmp) {
            let mut perms = meta.permissions();
            perms.set_mode(0o444);
            let _ = std::fs::set_permissions(&tmp, perms);
        }
    }

    if let Err(e) = std::fs::rename(&tmp, sidecar_path) {
        let _ = std::fs::remove_file(&tmp);
        return Err(e);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_elias_fano_boundary_sparse_and_select_overflow() {
        let empty = EliasFano::from_sorted(&[]).unwrap();
        assert!(empty.is_empty());
        assert_eq!(empty.get(0), None);
        assert_eq!(empty.iter_from(0).count(), 0);

        let single = EliasFano::from_sorted(&[42]).unwrap();
        assert_eq!(single.len(), 1);
        assert_eq!(single.get(0), Some(42));
        assert_eq!(single.get(1), None);

        // Non-decreasing duplicates + large sparse jump triggering select_overflow (> 16 words/block)
        let mut sparse = Vec::new();
        for i in 0..80u64 {
            sparse.push(i / 3);
        }
        for i in 0..8_000u64 {
            sparse.push(100_000_000 + i * 7);
        }
        let ef = EliasFano::from_sorted(&sparse).unwrap();
        assert!(
            !ef.select_overflow.is_empty(),
            "expected overflow path covered"
        );
        assert_eq!(ef.len(), sparse.len());
        for (i, &v) in sparse.iter().enumerate() {
            assert_eq!(ef.get(i), Some(v), "get({i}) mismatch");
            if i + 1 < sparse.len() {
                assert_eq!(ef.get_pair(i), Some((v, sparse[i + 1])), "get_pair({i})");
            }
        }
        let collected: Vec<u64> = ef.iter_from(17).collect();
        assert_eq!(collected, sparse[17..]);

        assert!(EliasFano::from_sorted(&[10, 9]).is_err());
    }

    #[test]
    fn test_elias_fano_100k_compression_vs_raw_spans() {
        let mut spans = Vec::with_capacity(100_000);
        let mut off = 16u64;
        for _ in 0..100_000 {
            spans.push(RowSpan {
                start: off,
                len: 25,
            });
            off += 25;
        }
        let ef_idx = EliasFanoSpanIndex::from_raw_spans(&spans, true).unwrap();
        assert_eq!(ef_idx.encoding(), SpanEncoding::CsvContiguousStarts);
        assert_eq!(ef_idx.len(), 100_000);
        assert!(
            ef_idx.heap_bytes() < 200_000,
            "expected < 200 KiB for 100k contiguous 25B CSV rows (got {})",
            ef_idx.heap_bytes()
        );
        assert!(ef_idx.heap_bytes() * 6 < std::mem::size_of_val(spans.as_slice()));
        for probe in [0usize, 1, 63, 64, 65, 12_345, 99_998, 99_999] {
            assert_eq!(ef_idx.get(probe), Some(spans[probe]));
        }
        let batch: Vec<RowSpan> = ef_idx.iter_range(99_990, 25).collect();
        assert_eq!(batch, spans[99_990..]);
    }

    #[test]
    fn test_sidecar_roundtrip_corruption_truncation_and_version_mismatch() {
        let spans = vec![
            RowSpan { start: 10, len: 12 },
            RowSpan { start: 22, len: 8 },
            RowSpan { start: 30, len: 15 },
        ];
        let index = EliasFanoSpanIndex::from_raw_spans(&spans, true).unwrap();
        let sha_hex = "a".repeat(64);
        let sha_bytes = parse_sha256_bytes(&sha_hex).unwrap();
        let sidecar = MappedIndexSidecar {
            mapped_format: MappedFormat::Csv,
            flags: FLAG_HAS_HEADER | FLAG_HAS_CRLF,
            dataset_sha256: sha_bytes,
            dataset_byte_size: 45,
            header_row_offset: 0,
            headers: vec!["id".to_string(), "code".to_string()],
            index,
        };
        let encoded = sidecar.encode_bytes().unwrap();
        let decoded = MappedIndexSidecar::decode_and_verify(&encoded, Some(&sha_hex), 45).unwrap();
        assert_eq!(decoded, sidecar);

        // 1. Version mismatch
        let mut wrong_ver = encoded.clone();
        wrong_ver[8] = 99;
        assert!(matches!(
            MappedIndexSidecar::decode_and_verify(&wrong_ver, Some(&sha_hex), 45),
            Err(SidecarLoadError::VersionMismatch { found: 99, .. })
        ));

        // 2. Payload bitflip -> Corrupt checksum
        let mut flipped = encoded.clone();
        flipped[15] ^= 0xFF;
        assert!(matches!(
            MappedIndexSidecar::decode_and_verify(&flipped, Some(&sha_hex), 45),
            Err(SidecarLoadError::Corrupt(_))
        ));

        // 3. Truncated -> Corrupt
        let truncated = &encoded[..encoded.len() - 5];
        assert!(matches!(
            MappedIndexSidecar::decode_and_verify(truncated, Some(&sha_hex), 45),
            Err(SidecarLoadError::Corrupt(_))
        ));

        // 4. Wrong dataset sha / wrong dataset size -> Corrupt
        let other_sha = "b".repeat(64);
        assert!(matches!(
            MappedIndexSidecar::decode_and_verify(&encoded, Some(&other_sha), 45),
            Err(SidecarLoadError::Corrupt(_))
        ));
        assert!(matches!(
            MappedIndexSidecar::decode_and_verify(&encoded, Some(&sha_hex), 46),
            Err(SidecarLoadError::Corrupt(_))
        ));
    }
}
