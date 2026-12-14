//! Memory-mapped offset indexing, zero-copy row parsing, and deterministic sampling schedules.

use crate::engine::data_source::{DataRow, SamplingMode};
use anyhow::{Context, Result, anyhow, bail};
use memmap2::{Mmap, MmapOptions};
use rand::RngExt as _;
use rand::SeedableRng as _;
use rand::seq::SliceRandom as _;
use rand_chacha::ChaCha8Rng;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, HashSet};
use std::fs::File;
use std::path::Path;
use std::sync::{Arc, Mutex};

/// File serialization format detected for a memory-mapped dataset.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MappedFormat {
    Csv,
    JsonArray,
    Ndjson,
}

impl MappedFormat {
    /// Returns the canonical lowercase string label stored in SQLite/PostgreSQL.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Csv => "csv",
            Self::JsonArray => "json_array",
            Self::Ndjson => "ndjson",
        }
    }

    /// Parses a format hint (`csv`, `json`, `json_array`, `ndjson`).
    pub fn parse_hint(raw: &str) -> Result<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "csv" => Ok(Self::Csv),
            "json" | "json_array" | "ndjson" => Ok(Self::Ndjson),
            other => bail!(
                "Unsupported mapped data source format '{}': expected 'csv', 'json', 'json_array', or 'ndjson'",
                other
            ),
        }
    }
}

/// Compact byte span `[start, start + len)` pointing to a single row inside a mapped file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RowSpan {
    pub start: u64,
    pub len: u32,
}

/// Read-only memory-mapped dataset holding byte-offset spans without materializing rows in RAM.
#[derive(Debug)]
pub struct MappedDataSource {
    mmap: Arc<Mmap>,
    format: MappedFormat,
    headers: Arc<Vec<String>>,
    spans: Vec<RowSpan>,
    byte_size: u64,
}

fn map_readonly_file(file: &File) -> Result<Mmap> {
    // SAFETY: All mapped feed files are content-addressed (<sha256>.data), written via temp file +
    // fsync + atomic rename, marked read-only (0444), and never mutated or truncated while active.
    unsafe { MmapOptions::new().map(file) }.context("Failed to memory-map data source file")
}

impl MappedDataSource {
    /// Opens and byte-indexes a CSV, JSON array, or NDJSON file without loading rows into heap RAM.
    pub fn open(path: &Path, format_hint: &str) -> Result<Self> {
        let hint = MappedFormat::parse_hint(format_hint)?;
        let file = File::open(path)
            .with_context(|| format!("Failed to open data source file '{}'", path.display()))?;
        let byte_size = file
            .metadata()
            .with_context(|| format!("Failed to stat data source file '{}'", path.display()))?
            .len();
        if byte_size == 0 {
            bail!("Data source file '{}' is empty (0 bytes)", path.display());
        }

        let mmap = Arc::new(map_readonly_file(&file)?);
        let bytes = &mmap[..];

        let (format, headers, spans) = match hint {
            MappedFormat::Csv => {
                let (headers, spans) = index_csv(bytes)?;
                (MappedFormat::Csv, headers, spans)
            }
            MappedFormat::JsonArray | MappedFormat::Ndjson => index_json(bytes)?,
        };

        Ok(Self {
            mmap,
            format,
            headers: Arc::new(headers),
            spans,
            byte_size,
        })
    }

    /// Returns the detected file format (`csv`, `json_array`, or `ndjson`).
    #[must_use]
    pub fn format(&self) -> MappedFormat {
        self.format
    }

    /// Returns the column/key names extracted during indexing.
    #[must_use]
    pub fn headers(&self) -> &[String] {
        &self.headers
    }

    /// Returns the total number of indexed data rows (O(1)).
    #[must_use]
    pub fn row_count(&self) -> usize {
        self.spans.len()
    }

    /// Returns the mapped file size in bytes.
    #[must_use]
    pub fn byte_size(&self) -> u64 {
        self.byte_size
    }

    /// Returns all indexed byte spans.
    #[must_use]
    pub fn spans(&self) -> &[RowSpan] {
        &self.spans
    }

    /// Zero-copy parses a single row identified by `span` directly from the mapped slice.
    pub fn parse_span(&self, span: RowSpan) -> Result<DataRow> {
        let start = usize::try_from(span.start).context("Row span start exceeds usize")?;
        let len = usize::try_from(span.len).context("Row span length exceeds usize")?;
        let end = start
            .checked_add(len)
            .ok_or_else(|| anyhow!("Row span arithmetic overflow"))?;
        if end > self.mmap.len() {
            bail!(
                "Row span [{}..{}] exceeds mapped file length {}",
                start,
                end,
                self.mmap.len()
            );
        }
        let slice = &self.mmap[start..end];

        match self.format {
            MappedFormat::Csv => parse_csv_span(slice, &self.headers),
            MappedFormat::JsonArray | MappedFormat::Ndjson => parse_json_span(slice),
        }
    }

    /// Materializes up to `limit` rows from the start of the dataset (used for bounded inspection/Rhai).
    pub fn sample_rows(&self, limit: usize) -> Result<Vec<DataRow>> {
        let count = limit.min(self.spans.len());
        let mut out = Vec::with_capacity(count);
        for &span in &self.spans[..count] {
            out.push(self.parse_span(span)?);
        }
        Ok(out)
    }

    /// Materializes every row up to `max_rows`, failing loudly if the dataset exceeds `max_rows`.
    pub fn all_rows_capped(&self, source_name: &str, max_rows: usize) -> Result<Vec<DataRow>> {
        if self.spans.len() > max_rows {
            bail!(
                "Data source '{}' has {} rows, exceeding safety cap of {} rows for full materialization; use iteration seeding or inspect_data_source instead",
                source_name,
                self.spans.len(),
                max_rows
            );
        }
        self.sample_rows(self.spans.len())
    }
}

fn strip_utf8_bom_offset(bytes: &[u8]) -> usize {
    if bytes.starts_with(&[0xEF, 0xBB, 0xBF]) {
        3
    } else {
        0
    }
}

fn index_csv(bytes: &[u8]) -> Result<(Vec<String>, Vec<RowSpan>)> {
    let base_offset = strip_utf8_bom_offset(bytes);
    let data = &bytes[base_offset..];
    if data.is_empty() {
        bail!("CSV content is empty");
    }

    let mut reader = csv::ReaderBuilder::new()
        .has_headers(false)
        .flexible(true)
        .from_reader(data);
    let mut record = csv::ByteRecord::new();

    let mut clean_headers: Option<Vec<String>> = None;
    let mut spans = Vec::new();
    let mut row_num = 0usize;

    loop {
        let has_more = reader
            .read_byte_record(&mut record)
            .with_context(|| format!("Failed parsing CSV near row {}", row_num + 1))?;
        if !has_more {
            break;
        }
        if record.len() == 1 && record[0].trim_ascii().is_empty() {
            continue;
        }

        if clean_headers.is_none() {
            let mut headers = Vec::with_capacity(record.len());
            let mut seen = HashSet::with_capacity(record.len());
            for raw_field in &record {
                let s = std::str::from_utf8(raw_field)
                    .context("CSV header contains invalid UTF-8")?
                    .trim()
                    .to_string();
                if s.is_empty() {
                    bail!("CSV header contains an empty column name");
                }
                if !seen.insert(s.clone()) {
                    bail!("CSV header contains duplicate column name '{}'", s);
                }
                headers.push(s);
            }
            clean_headers = Some(headers);
            continue;
        }

        let header_count = clean_headers.as_ref().map_or(0, Vec::len);
        row_num += 1;
        if record.len() > header_count {
            bail!(
                "CSV data row {} has {} columns, expected at most {}",
                row_num,
                record.len(),
                header_count
            );
        }

        let rel_start = record
            .position()
            .ok_or_else(|| anyhow!("CSV record missing byte position metadata"))?
            .byte();
        let rel_end = reader.position().byte();
        let abs_start = u64::try_from(base_offset)
            .context("BOM offset overflow")?
            .checked_add(rel_start)
            .ok_or_else(|| anyhow!("CSV byte offset overflow"))?;
        let raw_len = rel_end.saturating_sub(rel_start);
        if raw_len == 0 {
            continue;
        }
        let len = u32::try_from(raw_len).with_context(|| {
            format!(
                "CSV row {} exceeds maximum single-row span of {} bytes",
                row_num,
                u32::MAX
            )
        })?;
        spans.push(RowSpan {
            start: abs_start,
            len,
        });
    }

    let headers = clean_headers.ok_or_else(|| anyhow!("CSV content is empty"))?;
    if spans.is_empty() {
        bail!("CSV data source contains no data rows");
    }

    Ok((headers, spans))
}

fn parse_csv_span(slice: &[u8], headers: &[String]) -> Result<DataRow> {
    let mut reader = csv::ReaderBuilder::new()
        .has_headers(false)
        .flexible(true)
        .from_reader(slice);
    let mut record = csv::ByteRecord::new();
    let read = reader
        .read_byte_record(&mut record)
        .context("Failed parsing CSV row span")?;
    if !read {
        bail!("CSV row span produced no record");
    }
    if record.len() > headers.len() {
        bail!(
            "CSV data row has {} columns, expected at most {}",
            record.len(),
            headers.len()
        );
    }

    let mut row = DataRow::with_capacity(headers.len());
    for (idx, header) in headers.iter().enumerate() {
        let val_str = match record.get(idx) {
            Some(field) => std::str::from_utf8(field)
                .context("CSV field contains invalid UTF-8")?
                .to_string(),
            None => String::new(),
        };
        row.insert(header.clone(), Value::String(val_str));
    }
    Ok(row)
}

fn skip_ws(bytes: &[u8], mut idx: usize) -> usize {
    while idx < bytes.len() && bytes[idx].is_ascii_whitespace() {
        idx += 1;
    }
    idx
}

fn scan_json_object_end(bytes: &[u8], start: usize) -> Result<usize> {
    if bytes.get(start) != Some(&b'{') {
        bail!("Expected JSON object starting with '{{' at byte {}", start);
    }
    let mut depth: usize = 0;
    let mut in_string = false;
    let mut escape = false;
    let mut idx = start;

    while idx < bytes.len() {
        let b = bytes[idx];
        if in_string {
            if escape {
                escape = false;
            } else if b == b'\\' {
                escape = true;
            } else if b == b'"' {
                in_string = false;
            }
        } else {
            match b {
                b'"' => in_string = true,
                b'{' => depth += 1,
                b'}' => {
                    depth = depth.saturating_sub(1);
                    if depth == 0 {
                        return Ok(idx + 1);
                    }
                }
                _ => {}
            }
        }
        idx += 1;
    }

    bail!("Unterminated JSON object starting at byte {}", start)
}

fn index_json(bytes: &[u8]) -> Result<(MappedFormat, Vec<String>, Vec<RowSpan>)> {
    let base_offset = strip_utf8_bom_offset(bytes);
    let mut pos = skip_ws(bytes, base_offset);
    if pos >= bytes.len() {
        bail!("JSON data source is empty");
    }

    let (format, spans) = if bytes[pos] == b'[' {
        pos += 1;
        pos = skip_ws(bytes, pos);
        if pos < bytes.len() && bytes[pos] == b']' {
            bail!("JSON array data source is empty");
        }

        let mut spans = Vec::new();
        loop {
            pos = skip_ws(bytes, pos);
            if pos >= bytes.len() {
                bail!("Unterminated JSON array");
            }
            if bytes[pos] != b'{' {
                bail!(
                    "JSON data source element {} must be an object (found byte '{}')",
                    spans.len(),
                    bytes[pos] as char
                );
            }
            let obj_end = scan_json_object_end(bytes, pos)?;
            let start = u64::try_from(pos).context("JSON span start overflow")?;
            let len = u32::try_from(obj_end - pos).with_context(|| {
                format!(
                    "JSON object at index {} exceeds maximum single-row span of {} bytes",
                    spans.len(),
                    u32::MAX
                )
            })?;
            spans.push(RowSpan { start, len });

            pos = skip_ws(bytes, obj_end);
            if pos >= bytes.len() {
                bail!("Unterminated JSON array after element {}", spans.len() - 1);
            }
            match bytes[pos] {
                b',' => {
                    pos += 1;
                }
                b']' => {
                    pos += 1;
                    break;
                }
                other => {
                    bail!(
                        "Expected ',' or ']' after JSON array element {}, found '{}'",
                        spans.len() - 1,
                        other as char
                    );
                }
            }
        }

        pos = skip_ws(bytes, pos);
        if pos < bytes.len() {
            bail!(
                "Unexpected trailing content after JSON array at byte {}",
                pos
            );
        }
        (MappedFormat::JsonArray, spans)
    } else if bytes[pos] == b'{' {
        let mut spans = Vec::new();
        while pos < bytes.len() {
            if bytes[pos] != b'{' {
                bail!(
                    "NDJSON record {} must be a JSON object (found byte '{}' at byte {})",
                    spans.len(),
                    bytes[pos] as char,
                    pos
                );
            }
            let obj_end = scan_json_object_end(bytes, pos)?;
            let start = u64::try_from(pos).context("JSON span start overflow")?;
            let len = u32::try_from(obj_end - pos).with_context(|| {
                format!(
                    "NDJSON object {} exceeds maximum single-row span of {} bytes",
                    spans.len(),
                    u32::MAX
                )
            })?;
            spans.push(RowSpan { start, len });
            pos = skip_ws(bytes, obj_end);
        }
        if spans.is_empty() {
            bail!("JSON data source contains no objects");
        }
        (MappedFormat::Ndjson, spans)
    } else {
        bail!("JSON data source must be a JSON object, JSON array of objects, or NDJSON");
    };

    let first_span = spans[0];
    let first_start = usize::try_from(first_span.start).context("JSON header span overflow")?;
    let first_end =
        first_start + usize::try_from(first_span.len).context("JSON span len overflow")?;
    let first_row = parse_json_span(&bytes[first_start..first_end])
        .context("Failed to parse first JSON data source object")?;
    let headers: Vec<String> = first_row.keys().cloned().collect();

    Ok((format, headers, spans))
}

fn parse_json_span(slice: &[u8]) -> Result<DataRow> {
    let val: Value = serde_json::from_slice(slice).context("Invalid JSON row object")?;
    match val {
        Value::Object(map) => Ok(map),
        other => bail!("JSON data source row must be an object, got {}", other),
    }
}

/// Infers coarse JSON column types (`string`, `integer`, `float`, `boolean`, `json`, `null`) from sampled rows.
#[must_use]
pub fn infer_column_types(rows: &[DataRow], headers: &[String]) -> BTreeMap<String, String> {
    let mut schema = BTreeMap::new();
    for header in headers {
        schema.insert(header.clone(), "null".to_string());
    }

    for row in rows {
        for (col, val) in row {
            let detected = match val {
                Value::Null => "null",
                Value::Bool(_) => "boolean",
                Value::Number(n) => {
                    if n.is_i64() || n.is_u64() {
                        "integer"
                    } else {
                        "float"
                    }
                }
                Value::String(_) => "string",
                Value::Array(_) | Value::Object(_) => "json",
            };
            let entry = schema
                .entry(col.clone())
                .or_insert_with(|| "null".to_string());
            if *entry == "null" {
                *entry = detected.to_string();
            } else if detected != "null" && *entry != detected {
                if (*entry == "integer" && detected == "float")
                    || (*entry == "float" && detected == "integer")
                {
                    *entry = "float".to_string();
                } else {
                    *entry = "string".to_string();
                }
            }
        }
    }
    schema
}

#[derive(Debug)]
struct EpochShuffleCache {
    epoch: u64,
    order: Vec<u32>,
}

/// Deterministic, failover-safe row dispatch schedule built with `ChaCha8Rng`.
///
/// Primary and Secondary Managers reconstruct identical schedules from `(sha256, rng_seed)`
/// and continue seamlessly from PostgreSQL `next_cursor` without duplicates or `max_uses` drift.
#[derive(Debug)]
pub struct MappedSchedule {
    source: Arc<MappedDataSource>,
    sampling: SamplingMode,
    sampled_spans: Vec<RowSpan>,
    /// Pre-shuffled bounded schedule indices when `max_uses` is set for `Shuffle` or `Random`.
    bounded_order: Option<Vec<u32>>,
    epoch_cache: Mutex<Option<EpochShuffleCache>>,
    seed: u64,
    total_scheduled: u64,
}

impl MappedSchedule {
    /// Constructs a deterministic schedule from `source`, sampling settings, and `seed`.
    pub fn new(
        source: Arc<MappedDataSource>,
        sampling: SamplingMode,
        sample_size: Option<usize>,
        max_uses: Option<u8>,
        seed: u64,
    ) -> Result<Self> {
        if let Some(0) = sample_size {
            bail!("sample_size must be >= 1");
        }
        if let Some(0) = max_uses {
            bail!("max_uses must be >= 1");
        }

        let total_rows = source.row_count();
        if total_rows == 0 {
            bail!("Cannot build schedule for empty data source");
        }

        let mut rng = ChaCha8Rng::seed_from_u64(seed);
        let sampled_spans = match sample_size {
            Some(k) if k < total_rows => {
                let mut indices = rand::seq::index::sample(&mut rng, total_rows, k).into_vec();
                if sampling == SamplingMode::Sequential {
                    indices.sort_unstable();
                }
                indices.into_iter().map(|i| source.spans()[i]).collect()
            }
            _ => source.spans().to_vec(),
        };

        let n = sampled_spans.len();
        let (bounded_order, total_scheduled) = match max_uses {
            Some(uses) => {
                let total = u64::try_from(n)
                    .context("Sampled row count overflow")?
                    .checked_mul(u64::from(uses))
                    .ok_or_else(|| anyhow!("total_scheduled overflows u64"))?;
                let order = match sampling {
                    SamplingMode::Sequential => None,
                    // Both Shuffle and Random use the exact same seeded permutation of `max_uses` copies
                    // so DB `next_cursor` alone guarantees zero-duplicate HA failover across all modes.
                    SamplingMode::Shuffle | SamplingMode::Random => {
                        let total_usize = usize::try_from(total)
                            .context("Bounded schedule exceeds addressable memory")?;
                        let mut deck = Vec::with_capacity(total_usize);
                        let n_u32 =
                            u32::try_from(n).context("Sampled row count exceeds u32::MAX")?;
                        for _ in 0..uses {
                            deck.extend(0..n_u32);
                        }
                        deck.shuffle(&mut rng);
                        Some(deck)
                    }
                };
                (order, total)
            }
            None => (None, u64::MAX),
        };

        Ok(Self {
            source,
            sampling,
            sampled_spans,
            bounded_order,
            epoch_cache: Mutex::new(None),
            seed,
            total_scheduled,
        })
    }

    /// Returns the underlying `MappedDataSource`.
    #[must_use]
    pub fn source(&self) -> &Arc<MappedDataSource> {
        &self.source
    }

    /// Returns the number of unique sampled rows in the active schedule.
    #[must_use]
    pub fn sampled_len(&self) -> usize {
        self.sampled_spans.len()
    }

    /// Returns total dispatches permitted (`u64::MAX` when `max_uses` is unset).
    #[must_use]
    pub fn total_scheduled(&self) -> u64 {
        self.total_scheduled
    }

    /// Returns the deterministic `ChaCha8Rng` seed used for this schedule.
    #[must_use]
    pub fn seed(&self) -> u64 {
        self.seed
    }

    /// Returns `RowSpan` at global dispatch cursor `cursor`, or `None` if exhausted.
    pub fn span_at(&self, cursor: u64) -> Option<RowSpan> {
        if cursor >= self.total_scheduled {
            return None;
        }
        if let Some(order) = &self.bounded_order {
            let idx = usize::try_from(cursor).ok()?;
            let row_idx = *order.get(idx)? as usize;
            return self.sampled_spans.get(row_idx).copied();
        }

        let n = self.sampled_spans.len();
        let n_u64 = u64::try_from(n).ok()?;
        match self.sampling {
            SamplingMode::Sequential => {
                let idx = usize::try_from(cursor % n_u64).ok()?;
                self.sampled_spans.get(idx).copied()
            }
            SamplingMode::Random => {
                let derived_seed = self.seed ^ cursor.wrapping_mul(0xBF58_476D_1CE4_E5B9);
                let mut rng = ChaCha8Rng::seed_from_u64(derived_seed);
                let idx = rng.random_range(0..n);
                self.sampled_spans.get(idx).copied()
            }
            SamplingMode::Shuffle => {
                let epoch = cursor / n_u64;
                let offset = usize::try_from(cursor % n_u64).ok()?;
                let mut guard = self.epoch_cache.lock().unwrap_or_else(|e| e.into_inner());
                let needs_build = guard.as_ref().is_none_or(|c| c.epoch != epoch);
                if needs_build {
                    let n_u32 = u32::try_from(n).ok()?;
                    let mut order: Vec<u32> = (0..n_u32).collect();
                    let epoch_seed = self.seed ^ epoch.wrapping_mul(0x9E37_79B9_7F4A_7C15);
                    let mut rng = ChaCha8Rng::seed_from_u64(epoch_seed);
                    order.shuffle(&mut rng);
                    *guard = Some(EpochShuffleCache { epoch, order });
                }
                let row_idx = *guard.as_ref()?.order.get(offset)? as usize;
                self.sampled_spans.get(row_idx).copied()
            }
        }
    }

    /// Returns the deterministic slice of spans for `[start_cursor, end_cursor)`.
    #[must_use]
    pub fn slice_spans(&self, start_cursor: u64, end_cursor: u64) -> Vec<RowSpan> {
        let bounded_end = end_cursor.min(self.total_scheduled);
        if start_cursor >= bounded_end {
            return Vec::new();
        }
        let count = usize::try_from(bounded_end - start_cursor).unwrap_or(0);
        let mut out = Vec::with_capacity(count);
        for c in start_cursor..bounded_end {
            if let Some(span) = self.span_at(c) {
                out.push(span);
            } else {
                break;
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write as _;
    use tempfile::NamedTempFile;

    #[test]
    fn test_mapped_csv_rfc4180_multiline_unicode_and_leading_zeros() {
        let mut f = NamedTempFile::new().unwrap();
        writeln!(f, "\u{feff}id,name,note,payload").unwrap();
        writeln!(
            f,
            "00123,\"Alice, Jr.\",\"line1\nline2\",\"{{\"\"k\"\":1}}\""
        )
        .unwrap();
        writeln!(f, "00456,café-日本語,\"quoted \"\"hi\"\"\",plain").unwrap();
        f.flush().unwrap();

        let ds = MappedDataSource::open(f.path(), "csv").unwrap();
        assert_eq!(ds.format(), MappedFormat::Csv);
        assert_eq!(ds.headers(), &["id", "name", "note", "payload"]);
        assert_eq!(ds.row_count(), 2);

        let r0 = ds.parse_span(ds.spans()[0]).unwrap();
        assert_eq!(r0["id"], Value::String("00123".to_string()));
        assert_eq!(r0["name"], Value::String("Alice, Jr.".to_string()));
        assert_eq!(r0["note"], Value::String("line1\nline2".to_string()));
        assert_eq!(r0["payload"], Value::String(r#"{"k":1}"#.to_string()));

        let r1 = ds.parse_span(ds.spans()[1]).unwrap();
        assert_eq!(r1["id"], Value::String("00456".to_string()));
        assert_eq!(r1["name"], Value::String("café-日本語".to_string()));
        assert_eq!(r1["note"], Value::String("quoted \"hi\"".to_string()));
    }

    #[test]
    fn test_mapped_json_array_pretty_and_ndjson_and_single_object() {
        // Pretty JSON array with escaped quotes and nested braces inside strings
        let mut arr_file = NamedTempFile::new().unwrap();
        write!(
            arr_file,
            r#"
            [
              {{
                "id": "001",
                "nested": {{ "msg": "braces }} {{ and \"quotes\"" }},
                "count": 42
              }},
              {{
                "id": "002",
                "nested": {{ "msg": "café-日本語" }},
                "count": 7
              }}
            ]
            "#
        )
        .unwrap();
        arr_file.flush().unwrap();

        let arr_ds = MappedDataSource::open(arr_file.path(), "json").unwrap();
        assert_eq!(arr_ds.format(), MappedFormat::JsonArray);
        assert_eq!(arr_ds.row_count(), 2);
        let row0 = arr_ds.parse_span(arr_ds.spans()[0]).unwrap();
        assert_eq!(row0["id"], "001");
        assert_eq!(row0["count"], 42);
        assert_eq!(row0["nested"]["msg"], "braces } { and \"quotes\"");

        // NDJSON
        let mut nd_file = NamedTempFile::new().unwrap();
        writeln!(nd_file, r#"{{"id":"a","active":true}}"#).unwrap();
        writeln!(nd_file, r#"{{"id":"b","score":3.5}}"#).unwrap();
        nd_file.flush().unwrap();

        let nd_ds = MappedDataSource::open(nd_file.path(), "json").unwrap();
        assert_eq!(nd_ds.format(), MappedFormat::Ndjson);
        assert_eq!(nd_ds.row_count(), 2);
        let rows = nd_ds.sample_rows(10).unwrap();
        let schema = infer_column_types(&rows, nd_ds.headers());
        assert_eq!(schema.get("id").map(String::as_str), Some("string"));
    }

    #[test]
    fn test_mapped_rejects_empty_and_malformed_files() {
        let empty = NamedTempFile::new().unwrap();
        assert!(MappedDataSource::open(empty.path(), "csv").is_err());

        let mut header_only = NamedTempFile::new().unwrap();
        writeln!(header_only, "a,b").unwrap();
        header_only.flush().unwrap();
        assert!(MappedDataSource::open(header_only.path(), "csv").is_err());

        let mut empty_arr = NamedTempFile::new().unwrap();
        write!(empty_arr, "[]").unwrap();
        empty_arr.flush().unwrap();
        assert!(MappedDataSource::open(empty_arr.path(), "json").is_err());

        let mut non_obj = NamedTempFile::new().unwrap();
        write!(non_obj, "[1, 2]").unwrap();
        non_obj.flush().unwrap();
        assert!(MappedDataSource::open(non_obj.path(), "json").is_err());
    }

    #[test]
    fn test_chacha8_schedule_determinism_sample_size_and_max_uses() {
        let mut f = NamedTempFile::new().unwrap();
        writeln!(f, "id").unwrap();
        for i in 0..20 {
            writeln!(f, "row-{i:02}").unwrap();
        }
        f.flush().unwrap();

        let ds = Arc::new(MappedDataSource::open(f.path(), "csv").unwrap());
        let sched_a =
            MappedSchedule::new(Arc::clone(&ds), SamplingMode::Shuffle, Some(5), Some(3), 99)
                .unwrap();
        let sched_b =
            MappedSchedule::new(Arc::clone(&ds), SamplingMode::Shuffle, Some(5), Some(3), 99)
                .unwrap();

        assert_eq!(sched_a.sampled_len(), 5);
        assert_eq!(sched_a.total_scheduled(), 15);
        assert_eq!(sched_a.slice_spans(0, 15), sched_b.slice_spans(0, 15));
        assert!(sched_a.slice_spans(15, 20).is_empty());

        // Each sampled row appears exactly max_uses (=3) times across the schedule
        let mut counts: BTreeMap<String, usize> = BTreeMap::new();
        for span in sched_a.slice_spans(0, 15) {
            let row = ds.parse_span(span).unwrap();
            let id = row["id"].as_str().unwrap().to_string();
            *counts.entry(id).or_insert(0) += 1;
        }
        assert_eq!(counts.len(), 5);
        assert!(counts.values().all(|&c| c == 3));

        // sample_size > total_rows clamps gracefully to total_rows
        let over = MappedSchedule::new(
            Arc::clone(&ds),
            SamplingMode::Random,
            Some(500),
            Some(2),
            42,
        )
        .unwrap();
        assert_eq!(over.sampled_len(), 20);
        assert_eq!(over.total_scheduled(), 40);
    }
}
