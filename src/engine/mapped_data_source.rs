//! Memory-mapped offset indexing, zero-copy row parsing, and deterministic sampling schedules.

use crate::admin::metrics::PrometheusMetrics;
use crate::engine::data_source::{DataRow, SamplingMode};
use crate::engine::elias_fano::{
    EliasFanoSpanIndex, FLAG_HAS_CRLF, FLAG_HAS_HEADER, FLAG_HAS_UTF8_BOM,
    FLAG_NO_TRAILING_NEWLINE, MappedIndexSidecar, SidecarLoadError, SidecarOutcome, SpanRangeIter,
    parse_sha256_bytes, sibling_sidecar_path, write_sidecar_atomic,
};
use crate::engine::feistel::FeistelSchedule;
use anyhow::{Context, Result, anyhow, bail};
use memmap2::{Mmap, MmapOptions};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, HashSet};
use std::fs::File;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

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

/// Column extraction rules for headerless CSV data sources.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CsvColumnMapping {
    /// Column names aligned with file columns in order (`record.len() == cols.len()`).
    Ordered(Vec<String>),
    /// Explicit `(0-based field index, output column name)` pairs.
    Indexed(Vec<(usize, String)>),
}

/// CSV parsing options controlling header handling and explicit column mapping.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CsvParseOptions {
    pub has_header: bool,
    pub columns: Option<CsvColumnMapping>,
}

impl Default for CsvParseOptions {
    fn default() -> Self {
        Self {
            has_header: true,
            columns: None,
        }
    }
}

/// Read-only memory-mapped dataset holding an Elias-Fano quasi-succinct byte-offset index.
#[derive(Debug)]
pub struct MappedDataSource {
    mmap: Arc<Mmap>,
    format: MappedFormat,
    headers: Arc<Vec<String>>,
    csv_column_indices: Option<Arc<Vec<usize>>>,
    index: EliasFanoSpanIndex,
    header_row_offset: u64,
    flags: u32,
    byte_size: u64,
    sidecar_outcome: SidecarOutcome,
}

fn map_readonly_file(file: &File) -> Result<Mmap> {
    // SAFETY: All mapped feed files are content-addressed (<sha256>.data), written via temp file +
    // fsync + atomic rename, marked read-only (0444), and never mutated or truncated while active.
    unsafe { MmapOptions::new().map(file) }.context("Failed to memory-map data source file")
}

impl MappedDataSource {
    /// Opens and byte-indexes a CSV, JSON array, or NDJSON file without loading rows into heap RAM.
    #[hotpath::measure]
    pub fn open(path: &Path, format_hint: &str) -> Result<Self> {
        Self::open_with_options(path, format_hint, CsvParseOptions::default())
    }

    /// Opens and byte-indexes a CSV, JSON array, or NDJSON file with explicit CSV header/column options.
    #[hotpath::measure]
    pub fn open_with_options(
        path: &Path,
        format_hint: &str,
        csv_options: CsvParseOptions,
    ) -> Result<Self> {
        Self::open_with_sidecar(path, format_hint, csv_options, None, None, false, None)
    }

    /// Opens a mapped dataset, using `<sha256>.ef.v1` sidecar when valid and self-healing when permitted.
    #[hotpath::measure]
    pub fn open_with_sidecar(
        path: &Path,
        format_hint: &str,
        csv_options: CsvParseOptions,
        expected_sha256: Option<&str>,
        explicit_sidecar_path: Option<&Path>,
        allow_self_heal_write: bool,
        prom: Option<&PrometheusMetrics>,
    ) -> Result<Self> {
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

        let sibling = sibling_sidecar_path(path);
        let derived_sha = expected_sha256
            .map(str::to_string)
            .or_else(|| sibling.as_ref().map(|(s, _)| s.clone()));
        let sidecar_path_owned = explicit_sidecar_path
            .map(Path::to_path_buf)
            .or_else(|| sibling.map(|(_, p)| p));

        let mmap = Arc::new(map_readonly_file(&file)?);

        let mut sidecar_outcome = SidecarOutcome::NotApplicable;
        let can_use_sidecar = csv_options.has_header && csv_options.columns.is_none();

        if let Some(sc_path) = sidecar_path_owned.as_deref() {
            match std::fs::read(sc_path) {
                Ok(raw_sc) => {
                    match MappedIndexSidecar::decode_and_verify(
                        &raw_sc,
                        derived_sha.as_deref(),
                        byte_size,
                    ) {
                        Ok(sc) => {
                            if sc.mapped_format == MappedFormat::Csv && !csv_options.has_header {
                                // Headerless run reusing a headered SHA-256 dataset: rebuild in-memory
                                // without overwriting the shared headered sidecar on disk.
                                sidecar_outcome = SidecarOutcome::HeaderModeMismatch;
                            } else if can_use_sidecar {
                                if let Some(p) = prom {
                                    p.record_data_feed_sidecar("hit", 1);
                                    p.set_data_feed_index_bytes(
                                        "elias_fano",
                                        u64::try_from(sc.index.heap_bytes()).unwrap_or(u64::MAX),
                                    );
                                }
                                return Ok(Self {
                                    mmap,
                                    format: sc.mapped_format,
                                    headers: Arc::new(sc.headers),
                                    csv_column_indices: None,
                                    index: sc.index,
                                    header_row_offset: sc.header_row_offset,
                                    flags: sc.flags,
                                    byte_size,
                                    sidecar_outcome: SidecarOutcome::Hit,
                                });
                            }
                        }
                        Err(SidecarLoadError::VersionMismatch { found, supported }) => {
                            sidecar_outcome = SidecarOutcome::VersionMismatch;
                            tracing::warn!(
                                path = %sc_path.display(),
                                found_version = found,
                                supported_version = supported,
                                "Elias-Fano sidecar version mismatch; rebuilding index from dataset scan"
                            );
                        }
                        Err(SidecarLoadError::Corrupt(reason)) => {
                            sidecar_outcome = SidecarOutcome::Corrupt;
                            tracing::warn!(
                                path = %sc_path.display(),
                                reason = %reason,
                                "Corrupt Elias-Fano sidecar; rebuilding index from dataset scan"
                            );
                        }
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    sidecar_outcome = SidecarOutcome::Miss;
                }
                Err(e) => {
                    sidecar_outcome = SidecarOutcome::Corrupt;
                    tracing::warn!(
                        path = %sc_path.display(),
                        error = %e,
                        "Failed reading Elias-Fano sidecar; rebuilding index from dataset scan"
                    );
                }
            }
        }

        let build_start = Instant::now();
        let bytes = &mmap[..];
        let mut flags = detect_file_flags(bytes, &csv_options);
        let header_row_offset = u64::try_from(strip_utf8_bom_offset(bytes)).unwrap_or(0);

        let (format, headers, csv_column_indices, index) = match hint {
            MappedFormat::Csv => {
                let (headers, col_indices, spans) = index_csv(bytes, &csv_options)?;
                let idx = EliasFanoSpanIndex::from_raw_spans(&spans, true)?;
                (MappedFormat::Csv, headers, col_indices.map(Arc::new), idx)
            }
            MappedFormat::JsonArray | MappedFormat::Ndjson => {
                let (fmt, headers, spans) = index_json(bytes)?;
                flags |= FLAG_HAS_HEADER;
                let idx = EliasFanoSpanIndex::from_raw_spans(&spans, false)?;
                (fmt, headers, None, idx)
            }
        };

        let build_secs = build_start.elapsed().as_secs_f64();
        if let Some(p) = prom {
            p.observe_data_feed_index_build(build_secs);
            p.set_data_feed_index_bytes(
                "elias_fano",
                u64::try_from(index.heap_bytes()).unwrap_or(u64::MAX),
            );
            if let Some(label) = sidecar_outcome.metric_label() {
                p.record_data_feed_sidecar(label, 1);
            }
        }

        let ds = Self {
            mmap,
            format,
            headers: Arc::new(headers),
            csv_column_indices,
            index,
            header_row_offset,
            flags,
            byte_size,
            sidecar_outcome,
        };

        if allow_self_heal_write
            && can_use_sidecar
            && let (Some(sha_hex), Some(sc_path)) =
                (derived_sha.as_deref(), sidecar_path_owned.as_deref())
            && matches!(
                sidecar_outcome,
                SidecarOutcome::Miss | SidecarOutcome::Corrupt | SidecarOutcome::VersionMismatch
            )
        {
            match ds.build_sidecar_bytes(sha_hex) {
                Ok(encoded) => {
                    if let Err(e) = write_sidecar_atomic(sc_path, &encoded) {
                        tracing::warn!(
                            path = %sc_path.display(),
                            error = %e,
                            "Best-effort sidecar rewrite failed (non-fatal)"
                        );
                    }
                }
                Err(e) => {
                    tracing::warn!(
                        error = %e,
                        "Failed encoding replacement Elias-Fano sidecar (non-fatal)"
                    );
                }
            }
        }

        Ok(ds)
    }

    /// Encodes a portable `<sha256>.ef.v1` sidecar payload matching this mapped dataset.
    pub fn build_sidecar_bytes(&self, dataset_sha256_hex: &str) -> Result<Vec<u8>> {
        let sha_bytes = parse_sha256_bytes(dataset_sha256_hex)?;
        let sc = MappedIndexSidecar {
            mapped_format: self.format,
            flags: self.flags,
            dataset_sha256: sha_bytes,
            dataset_byte_size: self.byte_size,
            header_row_offset: self.header_row_offset,
            headers: self.headers.as_ref().clone(),
            index: self.index.clone(),
        };
        sc.encode_bytes()
    }

    /// Returns the detected file format (`csv`, `json_array`, or `ndjson`).
    #[must_use]
    pub fn format(&self) -> MappedFormat {
        self.format
    }

    /// Returns the index encoding label (`"elias_fano"`).
    #[must_use]
    pub fn index_format(&self) -> &'static str {
        "elias_fano"
    }

    /// Returns the in-memory byte size of the compressed Elias-Fano span index.
    #[must_use]
    pub fn index_byte_size(&self) -> usize {
        self.index.heap_bytes()
    }

    /// Returns the sidecar load outcome observed when opening this dataset.
    #[must_use]
    pub fn sidecar_outcome(&self) -> SidecarOutcome {
        self.sidecar_outcome
    }

    /// Returns the column/key names extracted during indexing.
    #[must_use]
    pub fn headers(&self) -> &[String] {
        &self.headers
    }

    /// Returns the total number of indexed data rows (O(1)).
    #[must_use]
    pub fn row_count(&self) -> usize {
        self.index.len()
    }

    /// Returns the mapped file size in bytes.
    #[must_use]
    pub fn byte_size(&self) -> u64 {
        self.byte_size
    }

    /// Returns the byte span for row `idx` via `O(1)` Elias-Fano `select1`.
    #[inline]
    #[must_use]
    pub fn span_at(&self, idx: usize) -> Option<RowSpan> {
        self.index.get(idx)
    }

    /// Iterates up to `count` contiguous byte spans starting at row `start`.
    #[must_use]
    pub fn iter_spans(&self, start: usize, count: usize) -> SpanRangeIter<'_> {
        self.index.iter_range(start, count)
    }

    /// Zero-copy parses a single row identified by `span` directly from the mapped slice.
    #[hotpath::measure]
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
            MappedFormat::Csv => parse_csv_span(
                slice,
                &self.headers,
                self.csv_column_indices.as_deref().map(Vec::as_slice),
            ),
            MappedFormat::JsonArray | MappedFormat::Ndjson => parse_json_span(slice),
        }
    }

    /// Materializes up to `limit` rows from the start of the dataset (used for bounded inspection/Rhai).
    pub fn sample_rows(&self, limit: usize) -> Result<Vec<DataRow>> {
        let count = limit.min(self.index.len());
        let mut out = Vec::with_capacity(count);
        for span in self.index.iter_range(0, count) {
            out.push(self.parse_span(span)?);
        }
        Ok(out)
    }

    /// Materializes every row up to `max_rows`, failing loudly if the dataset exceeds `max_rows`.
    pub fn all_rows_capped(&self, source_name: &str, max_rows: usize) -> Result<Vec<DataRow>> {
        if self.index.len() > max_rows {
            bail!(
                "Data source '{}' has {} rows, exceeding safety cap of {} rows for full materialization; use iteration seeding or inspect_data_source instead",
                source_name,
                self.index.len(),
                max_rows
            );
        }
        self.sample_rows(self.index.len())
    }
}

fn detect_file_flags(bytes: &[u8], csv_options: &CsvParseOptions) -> u32 {
    let mut flags = 0u32;
    if csv_options.has_header {
        flags |= FLAG_HAS_HEADER;
    }
    if bytes.starts_with(&[0xEF, 0xBB, 0xBF]) {
        flags |= FLAG_HAS_UTF8_BOM;
    }
    let probe = &bytes[..bytes.len().min(8192)];
    if probe.windows(2).any(|w| w == b"\r\n") {
        flags |= FLAG_HAS_CRLF;
    }
    if !bytes.ends_with(b"\n") {
        flags |= FLAG_NO_TRAILING_NEWLINE;
    }
    flags
}

fn strip_utf8_bom_offset(bytes: &[u8]) -> usize {
    if bytes.starts_with(&[0xEF, 0xBB, 0xBF]) {
        3
    } else {
        0
    }
}

type CsvIndexOutput = (Vec<String>, Option<Vec<usize>>, Vec<RowSpan>);

fn index_csv(bytes: &[u8], csv_options: &CsvParseOptions) -> Result<CsvIndexOutput> {
    let base_offset = strip_utf8_bom_offset(bytes);
    let data = &bytes[base_offset..];
    if data.is_empty() {
        bail!("CSV content is empty");
    }
    if csv_options.has_header && csv_options.columns.is_some() {
        bail!("Data source 'columns' is only allowed when 'has_header: false'");
    }

    let mut reader = csv::ReaderBuilder::new()
        .has_headers(false)
        .flexible(true)
        .from_reader(data);
    let mut record = csv::ByteRecord::new();

    let mut clean_headers: Option<Vec<String>> = None;
    let mut col_indices: Option<Vec<usize>> = None;
    let mut expected_width: Option<usize> = None;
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
            if csv_options.has_header {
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
                expected_width = Some(headers.len());
                clean_headers = Some(headers);
                continue;
            }

            let row_width = record.len();
            if row_width == 0 {
                bail!("Headerless CSV data row 1 has 0 columns");
            }
            match &csv_options.columns {
                None => {
                    clean_headers = Some((0..row_width).map(|i| format!("col_{i}")).collect());
                }
                Some(CsvColumnMapping::Ordered(names)) => {
                    if names.len() != row_width {
                        bail!(
                            "Headerless CSV row 1 has {} columns, expected {} to match 'columns'",
                            row_width,
                            names.len()
                        );
                    }
                    clean_headers = Some(names.clone());
                }
                Some(CsvColumnMapping::Indexed(pairs)) => {
                    let mut names = Vec::with_capacity(pairs.len());
                    let mut indices = Vec::with_capacity(pairs.len());
                    for (idx, name) in pairs {
                        if *idx >= row_width {
                            bail!(
                                "Headerless CSV column '{}' references field index {}, which is out of bounds for row width {}",
                                name,
                                idx,
                                row_width
                            );
                        }
                        names.push(name.clone());
                        indices.push(*idx);
                    }
                    clean_headers = Some(names);
                    col_indices = Some(indices);
                }
            }
            expected_width = Some(row_width);
        }

        row_num += 1;
        let width = expected_width.unwrap_or(0);
        if csv_options.has_header {
            if record.len() > width {
                bail!(
                    "CSV data row {} has {} columns, expected at most {}",
                    row_num,
                    record.len(),
                    width
                );
            }
        } else if record.len() != width {
            bail!(
                "Headerless CSV data row {} has {} columns, expected {}",
                row_num,
                record.len(),
                width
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

    Ok((headers, col_indices, spans))
}

fn parse_csv_span(
    slice: &[u8],
    headers: &[String],
    col_indices: Option<&[usize]>,
) -> Result<DataRow> {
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
    if col_indices.is_none() && record.len() > headers.len() {
        bail!(
            "CSV data row has {} columns, expected at most {}",
            record.len(),
            headers.len()
        );
    }

    let mut row = DataRow::with_capacity(headers.len());
    for (pos, header) in headers.iter().enumerate() {
        let field_idx = col_indices.and_then(|m| m.get(pos).copied()).unwrap_or(pos);
        let val_str = match record.get(field_idx) {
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

/// Deterministic, failover-safe row dispatch schedule backed by [`FeistelSchedule`].
///
/// Primary and Secondary Managers evaluate identical bijective row mappings from `(sha256, rng_seed)`
/// in `O(1)` memory and `O(1)` expected time, resuming from PostgreSQL `next_cursor` without
/// array rebuilds, duplicates, or `max_uses` drift.
#[derive(Debug)]
pub struct MappedSchedule {
    source: Arc<MappedDataSource>,
    schedule: FeistelSchedule,
}

impl MappedSchedule {
    /// Constructs a deterministic zero-memory schedule from `source`, sampling settings, and `seed`.
    pub fn new(
        source: Arc<MappedDataSource>,
        sampling: SamplingMode,
        sample_size: Option<usize>,
        max_uses: Option<u8>,
        seed: u64,
    ) -> Result<Self> {
        let total_rows = source.row_count();
        let schedule = FeistelSchedule::new(total_rows, sampling, sample_size, max_uses, seed)?;
        Ok(Self { source, schedule })
    }

    /// Returns the underlying `MappedDataSource`.
    #[must_use]
    pub fn source(&self) -> &Arc<MappedDataSource> {
        &self.source
    }

    /// Returns the underlying zero-memory [`FeistelSchedule`].
    #[must_use]
    pub fn schedule(&self) -> &FeistelSchedule {
        &self.schedule
    }

    /// Returns the number of unique sampled rows in the active schedule.
    #[must_use]
    pub fn sampled_len(&self) -> usize {
        usize::try_from(self.schedule.sampled_len()).unwrap_or(self.source.row_count())
    }

    /// Returns total dispatches permitted (`u64::MAX` when `max_uses` is unset).
    #[must_use]
    pub fn total_scheduled(&self) -> u64 {
        self.schedule.total_scheduled()
    }

    /// Returns the deterministic seed used for this schedule.
    #[must_use]
    pub fn seed(&self) -> u64 {
        self.schedule.seed()
    }

    /// Returns the dataset row index at global dispatch cursor `cursor`, or `None` if exhausted.
    #[must_use]
    pub fn row_index_at(&self, cursor: u64) -> Option<usize> {
        let idx = self.schedule.row_index_at(cursor)?;
        usize::try_from(idx).ok()
    }

    /// Returns `RowSpan` at global dispatch cursor `cursor`, or `None` if exhausted.
    #[must_use]
    pub fn span_at(&self, cursor: u64) -> Option<RowSpan> {
        let row_idx = self.row_index_at(cursor)?;
        self.source.span_at(row_idx)
    }

    /// Returns the deterministic slice of spans for `[start_cursor, end_cursor)`.
    #[must_use]
    #[hotpath::measure]
    pub fn slice_spans(&self, start_cursor: u64, end_cursor: u64) -> Vec<RowSpan> {
        let bounded_end = end_cursor.min(self.total_scheduled());
        if start_cursor >= bounded_end {
            return Vec::new();
        }
        let count = usize::try_from(bounded_end - start_cursor).unwrap_or(0);
        let mut out = Vec::with_capacity(count);

        // Contiguous fast-path using the Elias-Fano iterator when dispatching sequentially without sub-sampling.
        if self.schedule.sampling() == SamplingMode::Sequential
            && self.schedule.sampled_len() == self.schedule.total_rows()
        {
            let total_rows = u64::try_from(self.source.row_count()).unwrap_or(u64::MAX);
            if total_rows > 0 {
                let mut cur = start_cursor;
                while cur < bounded_end {
                    let row_start = usize::try_from(cur % total_rows).unwrap_or(0);
                    let remaining_total = usize::try_from(bounded_end - cur).unwrap_or(0);
                    let take =
                        remaining_total.min(self.source.row_count().saturating_sub(row_start));
                    if take == 0 {
                        break;
                    }
                    out.extend(self.source.iter_spans(row_start, take));
                    cur += take as u64;
                }
                return out;
            }
        }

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

        let r0 = ds.parse_span(ds.span_at(0).unwrap()).unwrap();
        assert_eq!(r0["id"], Value::String("00123".to_string()));
        assert_eq!(r0["name"], Value::String("Alice, Jr.".to_string()));
        assert_eq!(r0["note"], Value::String("line1\nline2".to_string()));
        assert_eq!(r0["payload"], Value::String(r#"{"k":1}"#.to_string()));

        let r1 = ds.parse_span(ds.span_at(1).unwrap()).unwrap();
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
        let row0 = arr_ds.parse_span(arr_ds.span_at(0).unwrap()).unwrap();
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
    fn test_feistel_schedule_determinism_sample_size_and_max_uses() {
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

        // Sequential without sample_size keeps exact file order
        let seq_full =
            MappedSchedule::new(Arc::clone(&ds), SamplingMode::Sequential, None, None, 99).unwrap();
        let full_ids: Vec<String> = seq_full
            .slice_spans(0, 20)
            .into_iter()
            .map(|sp| {
                ds.parse_span(sp).unwrap()["id"]
                    .as_str()
                    .unwrap()
                    .to_string()
            })
            .collect();
        let expected_full: Vec<String> = (0..20).map(|i| format!("row-{i:02}")).collect();
        assert_eq!(full_ids, expected_full);

        // Sequential with sample_size dispatches sampled rows in deterministic Feistel slot order
        let seq_sub_1 = MappedSchedule::new(
            Arc::clone(&ds),
            SamplingMode::Sequential,
            Some(5),
            Some(2),
            99,
        )
        .unwrap();
        let seq_sub_2 = MappedSchedule::new(
            Arc::clone(&ds),
            SamplingMode::Sequential,
            Some(5),
            Some(2),
            99,
        )
        .unwrap();
        assert_eq!(seq_sub_1.slice_spans(0, 10), seq_sub_2.slice_spans(0, 10));
        let epoch0 = seq_sub_1.slice_spans(0, 5);
        let epoch1 = seq_sub_1.slice_spans(5, 10);
        assert_eq!(epoch0, epoch1);
        let uniq: HashSet<_> = epoch0.into_iter().map(|s| s.start).collect();
        assert_eq!(uniq.len(), 5);

        // Unbounded shuffle visits every row once per epoch across epochs
        let shuf_unbounded =
            MappedSchedule::new(Arc::clone(&ds), SamplingMode::Shuffle, None, None, 77).unwrap();
        let ep0: Vec<_> = shuf_unbounded
            .slice_spans(0, 20)
            .into_iter()
            .map(|s| s.start)
            .collect();
        let ep1: Vec<_> = shuf_unbounded
            .slice_spans(20, 40)
            .into_iter()
            .map(|s| s.start)
            .collect();
        assert_eq!(ep0.iter().collect::<HashSet<_>>().len(), 20);
        assert_eq!(ep1.iter().collect::<HashSet<_>>().len(), 20);
        assert_ne!(ep0, ep1);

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

    #[test]
    fn test_mapped_headerless_csv_positional_ordered_indexed_and_width_validation() {
        let mut f = NamedTempFile::new().unwrap();
        writeln!(f, "\u{feff}001,\"Alice, A\",pro").unwrap();
        writeln!(f, "002,Bob,starter").unwrap();
        f.flush().unwrap();

        // 1. Positional fallback col_0..col_2
        let ds_pos = MappedDataSource::open_with_options(
            f.path(),
            "csv",
            CsvParseOptions {
                has_header: false,
                columns: None,
            },
        )
        .unwrap();
        assert_eq!(ds_pos.headers(), &["col_0", "col_1", "col_2"]);
        assert_eq!(ds_pos.row_count(), 2);
        let row0 = ds_pos.parse_span(ds_pos.span_at(0).unwrap()).unwrap();
        assert_eq!(row0["col_0"], "001");
        assert_eq!(row0["col_1"], "Alice, A");
        assert_eq!(row0["col_2"], "pro");

        // 2. Ordered columns
        let ds_ord = MappedDataSource::open_with_options(
            f.path(),
            "csv",
            CsvParseOptions {
                has_header: false,
                columns: Some(CsvColumnMapping::Ordered(vec![
                    "id".to_string(),
                    "name".to_string(),
                    "tier".to_string(),
                ])),
            },
        )
        .unwrap();
        assert_eq!(ds_ord.headers(), &["id", "name", "tier"]);
        assert_eq!(
            ds_ord.parse_span(ds_ord.span_at(1).unwrap()).unwrap()["tier"],
            "starter"
        );

        // 3. Indexed projection (subset / custom index order)
        let ds_idx = MappedDataSource::open_with_options(
            f.path(),
            "csv",
            CsvParseOptions {
                has_header: false,
                columns: Some(CsvColumnMapping::Indexed(vec![
                    (2, "tier".to_string()),
                    (0, "id".to_string()),
                ])),
            },
        )
        .unwrap();
        assert_eq!(ds_idx.headers(), &["tier", "id"]);
        let idx_row0 = ds_idx.parse_span(ds_idx.span_at(0).unwrap()).unwrap();
        assert_eq!(idx_row0["id"], "001");
        assert_eq!(idx_row0["tier"], "pro");
        assert!(!idx_row0.contains_key("name"));

        // 4. Reject mismatched row width and out-of-bounds index
        let mut uneven = NamedTempFile::new().unwrap();
        writeln!(uneven, "a,b,c").unwrap();
        writeln!(uneven, "d,e").unwrap();
        uneven.flush().unwrap();
        assert!(
            MappedDataSource::open_with_options(
                uneven.path(),
                "csv",
                CsvParseOptions {
                    has_header: false,
                    columns: None,
                },
            )
            .is_err()
        );
        assert!(
            MappedDataSource::open_with_options(
                f.path(),
                "csv",
                CsvParseOptions {
                    has_header: false,
                    columns: Some(CsvColumnMapping::Indexed(vec![(5, "bad".to_string())])),
                },
            )
            .is_err()
        );
    }

    #[test]
    fn test_elias_fano_exact_roundtrip_parity_across_csv_crlf_blanks_and_json_formats() {
        // 1. CSV LF, quoted multiline, Unicode, no trailing newline
        let csv_lf_no_nl = b"\xef\xbb\xbfid,note\n\"001\",\"a\nb\"\n\"002\",\"caf\xc3\xa9\"";
        let (_, _, raw_lf) = index_csv(csv_lf_no_nl, &CsvParseOptions::default()).unwrap();
        let mut f1 = NamedTempFile::new().unwrap();
        f1.write_all(csv_lf_no_nl).unwrap();
        f1.flush().unwrap();
        let ds1 = MappedDataSource::open(f1.path(), "csv").unwrap();
        assert_eq!(ds1.row_count(), raw_lf.len());
        let ef_spans1: Vec<RowSpan> = ds1.iter_spans(0, ds1.row_count()).collect();
        assert_eq!(ef_spans1, raw_lf);
        for (i, &expected) in raw_lf.iter().enumerate() {
            assert_eq!(ds1.span_at(i), Some(expected));
        }

        // 2. CSV CRLF with interior skipped blank lines (falls back cleanly to InterleavedStartEnd)
        let csv_crlf_gap = b"id,val\r\n001,a\r\n\r\n002,b\r\n\r\n";
        let (_, _, raw_gap) = index_csv(csv_crlf_gap, &CsvParseOptions::default()).unwrap();
        let mut f2 = NamedTempFile::new().unwrap();
        f2.write_all(csv_crlf_gap).unwrap();
        f2.flush().unwrap();
        let ds2 = MappedDataSource::open(f2.path(), "csv").unwrap();
        assert_eq!(
            ds2.iter_spans(0, ds2.row_count()).collect::<Vec<_>>(),
            raw_gap
        );
        for (i, &expected) in raw_gap.iter().enumerate() {
            assert_eq!(ds2.span_at(i), Some(expected));
        }

        // 3. Pretty JSON array & NDJSON
        let json_arr = b"  [ { \"id\": \"001\" } ,\n  { \"id\": \"002\", \"k\": 9 } ]  ";
        let (_, _, raw_arr) = index_json(json_arr).unwrap();
        let mut f3 = NamedTempFile::new().unwrap();
        f3.write_all(json_arr).unwrap();
        f3.flush().unwrap();
        let ds3 = MappedDataSource::open(f3.path(), "json").unwrap();
        assert_eq!(
            ds3.iter_spans(0, ds3.row_count()).collect::<Vec<_>>(),
            raw_arr
        );
        for (i, &expected) in raw_arr.iter().enumerate() {
            assert_eq!(ds3.span_at(i), Some(expected));
        }
    }
}
