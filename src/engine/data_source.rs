//! Runtime loaders and per-iteration variable seeders for eDSL `data_sources`.

use crate::dsl::dsl_parser::DataSource;
use crate::engine::context::{VuContext, eval_generator};
use crate::engine::feed_store::{FeedStore, validate_dataset_name};
use crate::engine::mapped_data_source::{MappedDataSource, MappedSchedule, RowSpan};
use crate::engine::storage::SqlStore;
use anyhow::{Context, Result, anyhow, bail};
use async_trait::async_trait;
use rand::RngExt as _;
use rand::SeedableRng as _;
use rand::seq::SliceRandom as _;
use rand_chacha::ChaCha8Rng;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Default distributed lease batch size claimed by a worker per `LeaseDataBatch` RPC.
pub const DEFAULT_LEASE_BATCH_SIZE: usize = 5_000;

/// Maximum rows materialized into Rhai memory via `data_source_rows()`.
pub const MAX_RHAI_ALL_ROWS: usize = 10_000;

/// Single sampled record from a tabular, JSON, database, or generated data source.
pub type DataRow = Map<String, Value>;

/// Sampling strategy used when drawing rows across VUs and iterations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SamplingMode {
    Sequential,
    Random,
    Shuffle,
}

impl SamplingMode {
    /// Parses a sampling strategy name (`sequential`, `random`, or `shuffle`).
    pub fn parse(raw: Option<&str>) -> Result<Self> {
        match raw.map(str::trim).filter(|s| !s.is_empty()) {
            None | Some("sequential") => Ok(Self::Sequential),
            Some("random") => Ok(Self::Random),
            Some("shuffle") => Ok(Self::Shuffle),
            Some(other) => bail!(
                "Invalid data_source sampling '{}': expected one of 'sequential', 'random', or 'shuffle'",
                other
            ),
        }
    }
}

/// Behavior when a bounded `max_uses` data source has dispatched every scheduled row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OnExhausted {
    StopVu,
    Fail,
}

impl OnExhausted {
    /// Parses `on_exhausted` (`stop_vu` | `fail`), defaulting to `stop_vu` for duration runs and `fail` otherwise.
    pub fn parse(raw: Option<&str>, is_duration_run: bool) -> Result<Self> {
        match raw.map(str::trim).filter(|s| !s.is_empty()) {
            None => Ok(if is_duration_run {
                Self::StopVu
            } else {
                Self::Fail
            }),
            Some("stop_vu") => Ok(Self::StopVu),
            Some("fail") => Ok(Self::Fail),
            Some(other) => bail!(
                "Invalid data_source on_exhausted '{}': expected 'stop_vu' or 'fail'",
                other
            ),
        }
    }

    /// Returns the canonical lowercase string (`stop_vu` or `fail`).
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::StopVu => "stop_vu",
            Self::Fail => "fail",
        }
    }
}

/// Outcome of seeding a VU iteration from configured `data_sources`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SeedOutcome {
    Seeded,
    ExhaustedStopVu { source_name: String },
    ExhaustedFail { source_name: String },
}

/// Batch of byte spans leased atomically from a Manager for distributed workers.
#[derive(Debug, Clone)]
pub struct LeasedSpanBatch {
    pub spans: Vec<RowSpan>,
    pub exhausted: bool,
    pub remaining: u64,
}

/// Async transport abstraction for worker-side `LeaseDataBatch` RPCs.
#[async_trait]
pub trait DataFeedLeaseClient: Send + Sync + std::fmt::Debug {
    async fn lease_batch(
        &self,
        run_id: &str,
        source_name: &str,
        batch_size: u64,
    ) -> Result<LeasedSpanBatch>;
}

/// Metadata descriptor passed from Manager to Worker for distributed mmap-backed feeds.
#[derive(Debug, Clone)]
pub struct DistributedFeedSpec {
    pub source_name: String,
    pub local_path: std::path::PathBuf,
    pub format: String,
    pub lease_batch_size: usize,
    pub on_exhausted: OnExhausted,
}

/// Distributed feed map and lease client pair passed into [`DataSourceRegistry::load_all_for_run`].
pub type DistributedFeedsInput<'a> = (
    &'a HashMap<String, DistributedFeedSpec>,
    Arc<dyn DataFeedLeaseClient>,
);

/// Derives a deterministic per-source `ChaCha8Rng` seed from `plan_seed` and `source_name`.
#[must_use]
pub fn derive_source_seed(plan_seed: u64, explicit_seed: Option<u64>, source_name: &str) -> u64 {
    if let Some(s) = explicit_seed {
        return s;
    }
    let mut hasher = Sha256::new();
    hasher.update(plan_seed.to_le_bytes());
    hasher.update(b":");
    hasher.update(source_name.as_bytes());
    let digest = hasher.finalize();
    let mut bytes = [0u8; 8];
    bytes.copy_from_slice(&digest[..8]);
    u64::from_le_bytes(bytes)
}

/// Validates static `data_sources` configuration during compilation.
pub fn validate_data_sources(defs: &[DataSource]) -> Result<()> {
    let mut declared_names = HashSet::new();

    for ds in defs {
        let name = ds.name.trim();
        if name.is_empty() {
            bail!("Data source 'name' must not be empty");
        }
        if !declared_names.insert(name.to_string()) {
            bail!("Duplicate data_source name '{}'", name);
        }
        SamplingMode::parse(ds.sampling.as_deref())?;
        OnExhausted::parse(ds.on_exhausted.as_deref(), false)?;

        if ds.sample_size == Some(0) {
            bail!("Data source '{}' 'sample_size' must be >= 1", name);
        }
        if ds.max_uses == Some(0) {
            bail!("Data source '{}' 'max_uses' must be >= 1", name);
        }
        if ds.lease_batch_size == Some(0) {
            bail!("Data source '{}' 'lease_batch_size' must be >= 1", name);
        }

        match (ds.source.as_deref(), ds.generator.as_deref()) {
            (Some(_), Some(_)) => {
                bail!(
                    "Data source '{}' cannot specify both 'source' and 'generator'",
                    name
                );
            }
            (None, None) => {
                bail!(
                    "Data source '{}' must specify either 'source' or 'generator'",
                    name
                );
            }
            (Some(src_kind), None) => match src_kind.trim().to_ascii_lowercase().as_str() {
                "csv" | "json" => {
                    let raw_path = ds.path.as_deref().map(str::trim).unwrap_or("");
                    if raw_path.is_empty() {
                        bail!(
                            "Data source '{}' (source: {}) requires 'path'",
                            name,
                            src_kind
                        );
                    }
                    if let Some(dataset_ref) = raw_path.strip_prefix("dataset://")
                        && !dataset_ref.contains("${")
                    {
                        validate_dataset_name(dataset_ref).map_err(|e| {
                            anyhow!("Invalid dataset:// URI on data_source '{}': {}", name, e)
                        })?;
                    }
                }
                "database" => {
                    if ds
                        .connection
                        .as_deref()
                        .map(str::trim)
                        .unwrap_or("")
                        .is_empty()
                    {
                        bail!(
                            "Data source '{}' (source: database) requires 'connection'",
                            name
                        );
                    }
                    if ds.query.as_deref().map(str::trim).unwrap_or("").is_empty() {
                        bail!("Data source '{}' (source: database) requires 'query'", name);
                    }
                }
                other => {
                    bail!(
                        "Unsupported data_source '{}' source type '{}': expected 'csv', 'json', or 'database'",
                        name,
                        other
                    );
                }
            },
            (None, Some(gen_kind)) => {
                if !gen_kind.trim().eq_ignore_ascii_case("faker") {
                    bail!(
                        "Unsupported data_source '{}' generator '{}': expected 'faker'",
                        name,
                        gen_kind
                    );
                }
                let Some(fields) = &ds.fields else {
                    bail!("Faker data_source '{}' requires non-empty 'fields'", name);
                };
                if fields.is_empty() {
                    bail!("Faker data_source '{}' requires non-empty 'fields'", name);
                }
                for (field_name, spec) in fields {
                    if let Some((src_ref, col_ref)) = parse_from_source_spec(spec) {
                        if !declared_names.contains(src_ref) || src_ref == name {
                            bail!(
                                "Faker data_source '{}' field '{}' references unknown or undeclared prior source '{}' in '{}'",
                                name,
                                field_name,
                                src_ref,
                                spec
                            );
                        }
                        if col_ref.is_empty() {
                            bail!(
                                "Faker data_source '{}' field '{}' has empty column reference in '{}'",
                                name,
                                field_name,
                                spec
                            );
                        }
                    }
                }
            }
        }
    }

    Ok(())
}

/// Loaded collection of eDSL data sources ready for concurrent per-iteration VU seeding.
#[derive(Debug)]
pub struct DataSourceRegistry {
    sources: Vec<(String, DataSourceKind)>,
    strict_variables: bool,
}

#[derive(Debug)]
enum DataSourceKind {
    Tabular(LoadedTabularSource),
    Mapped(LocalMappedSource),
    Leased(LeasedDataSource),
    Faker(FakerSource),
}

#[derive(Debug)]
struct LocalMappedSource {
    schedule: Arc<MappedSchedule>,
    cursor: AtomicU64,
    on_exhausted: OnExhausted,
}

impl LocalMappedSource {
    fn next_row(&self) -> Result<Option<DataRow>> {
        let idx = self.cursor.fetch_add(1, Ordering::Relaxed);
        let Some(span) = self.schedule.span_at(idx) else {
            return Ok(None);
        };
        let row = self.schedule.source().parse_span(span)?;
        Ok(Some(row))
    }
}

#[derive(Debug)]
struct LeaseBuffer {
    spans: VecDeque<RowSpan>,
    exhausted_remote: bool,
}

#[derive(Debug)]
struct LeasedDataSource {
    source: Arc<MappedDataSource>,
    run_id: String,
    source_name: String,
    batch_size: u64,
    on_exhausted: OnExhausted,
    client: Arc<dyn DataFeedLeaseClient>,
    buffer: tokio::sync::Mutex<LeaseBuffer>,
}

impl LeasedDataSource {
    async fn next_row(&self) -> Result<Option<DataRow>> {
        let span = {
            let mut guard = self.buffer.lock().await;
            if guard.spans.is_empty() && !guard.exhausted_remote {
                let batch = self
                    .client
                    .lease_batch(&self.run_id, &self.source_name, self.batch_size)
                    .await?;
                guard.spans.extend(batch.spans);
                guard.exhausted_remote = batch.exhausted;
            }
            guard.spans.pop_front()
        };
        let Some(span) = span else {
            return Ok(None);
        };
        let row = self.source.parse_span(span)?;
        Ok(Some(row))
    }
}

#[derive(Debug)]
struct ShuffleDeck {
    order: Vec<usize>,
    pos: usize,
}

impl ShuffleDeck {
    fn new(len: usize) -> Self {
        let mut order: Vec<usize> = (0..len).collect();
        shuffle_indices(&mut order);
        Self { order, pos: 0 }
    }

    fn next_index(&mut self) -> usize {
        if self.pos >= self.order.len() {
            shuffle_indices(&mut self.order);
            self.pos = 0;
        }
        let idx = self.order[self.pos];
        self.pos += 1;
        idx
    }
}

fn shuffle_indices(indices: &mut [usize]) {
    let mut rng = rand::rng();
    for i in (1..indices.len()).rev() {
        let j = rng.random_range(0..=i);
        indices.swap(i, j);
    }
}

#[derive(Debug)]
struct LoadedTabularSource {
    rows: Vec<DataRow>,
    sampling: SamplingMode,
    seq_cursor: AtomicUsize,
    shuffle_deck: Mutex<ShuffleDeck>,
    on_exhausted: OnExhausted,
    bounded_order: Option<Vec<usize>>,
    bounded_cursor: AtomicUsize,
}

impl LoadedTabularSource {
    #[cfg(test)]
    fn new(rows: Vec<DataRow>, sampling: SamplingMode) -> Self {
        Self::with_options(rows, sampling, None, None, OnExhausted::Fail, 0)
    }

    fn with_options(
        mut rows: Vec<DataRow>,
        sampling: SamplingMode,
        sample_size: Option<usize>,
        max_uses: Option<u8>,
        on_exhausted: OnExhausted,
        seed: u64,
    ) -> Self {
        let mut rng = ChaCha8Rng::seed_from_u64(seed);
        if let Some(k) = sample_size
            && k < rows.len()
        {
            let mut indices = rand::seq::index::sample(&mut rng, rows.len(), k).into_vec();
            if sampling == SamplingMode::Sequential {
                indices.sort_unstable();
            }
            rows = indices.into_iter().map(|i| rows[i].clone()).collect();
        }
        let len = rows.len();
        let bounded_order = max_uses.map(|uses| {
            let total = len.saturating_mul(usize::from(uses));
            let mut order = Vec::with_capacity(total);
            for _ in 0..uses {
                order.extend(0..len);
            }
            if sampling != SamplingMode::Sequential {
                order.shuffle(&mut rng);
            }
            order
        });
        Self {
            rows,
            sampling,
            seq_cursor: AtomicUsize::new(0),
            shuffle_deck: Mutex::new(ShuffleDeck::new(len)),
            on_exhausted,
            bounded_order,
            bounded_cursor: AtomicUsize::new(0),
        }
    }

    #[cfg(test)]
    fn next_row(&self) -> DataRow {
        self.try_next_row().expect("unbounded tabular source")
    }

    fn try_next_row(&self) -> Option<DataRow> {
        if let Some(order) = &self.bounded_order {
            let pos = self.bounded_cursor.fetch_add(1, Ordering::Relaxed);
            let idx = *order.get(pos)?;
            return self.rows.get(idx).cloned();
        }
        let len = self.rows.len();
        let idx = match self.sampling {
            SamplingMode::Sequential => self.seq_cursor.fetch_add(1, Ordering::Relaxed) % len,
            SamplingMode::Random => rand::rng().random_range(0..len),
            SamplingMode::Shuffle => {
                let mut deck = self.shuffle_deck.lock().unwrap_or_else(|e| e.into_inner());
                deck.next_index()
            }
        };
        Some(self.rows[idx].clone())
    }
}

#[derive(Debug)]
struct FakerSource {
    fields: Vec<(String, String)>,
}

impl FakerSource {
    fn new(fields_map: &HashMap<String, String>) -> Self {
        let mut fields: Vec<(String, String)> = fields_map
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        fields.sort_by(|a, b| a.0.cmp(&b.0));
        Self { fields }
    }

    fn next_row(
        &self,
        source_name: &str,
        sampled: &HashMap<String, DataRow>,
        ctx: &VuContext,
        strict_variables: bool,
    ) -> Result<DataRow> {
        let mut row = DataRow::new();
        for (field, spec) in &self.fields {
            let val =
                evaluate_faker_field(source_name, field, spec, sampled, ctx, strict_variables)?;
            row.insert(field.clone(), val);
        }
        Ok(row)
    }
}

fn interpolate_data_source_config_field(
    ctx: &VuContext,
    source_name: &str,
    field_name: &str,
    raw: &str,
    strict_variables: bool,
) -> Result<String> {
    if strict_variables {
        ctx.try_interpolate(raw).map_err(|e| {
            anyhow!(
                "Unresolved variable(s) in strict mode: data_sources.{}.{} ({})",
                source_name,
                field_name,
                e
            )
        })
    } else {
        Ok(ctx.interpolate(raw))
    }
}

impl DataSourceRegistry {
    /// Loads and validates all configured `data_sources` before spawning VUs (non-strict interpolation).
    pub async fn load_all(defs: &[DataSource]) -> Result<Self> {
        Self::load_all_with_strict(defs, false).await
    }

    /// Loads and validates all configured `data_sources` before spawning VUs, optionally enforcing strict variables.
    pub async fn load_all_with_strict(defs: &[DataSource], strict_variables: bool) -> Result<Self> {
        Self::load_all_with_options(defs, strict_variables, "default", None).await
    }

    /// Loads and validates all configured `data_sources`, resolving named Postgres connection profiles when `pool_manager` is supplied.
    pub async fn load_all_with_options(
        defs: &[DataSource],
        strict_variables: bool,
        env: &str,
        pool_manager: Option<&crate::engine::pool::PoolManager>,
    ) -> Result<Self> {
        let empty = HashMap::new();
        Self::load_all_with_artifacts(defs, strict_variables, env, pool_manager, &empty).await
    }

    /// Loads and validates `data_sources`, preferring in-memory `artifacts` (`ds:<name>` or path) over local disk.
    pub async fn load_all_with_artifacts(
        defs: &[DataSource],
        strict_variables: bool,
        env: &str,
        pool_manager: Option<&crate::engine::pool::PoolManager>,
        artifacts: &HashMap<String, Vec<u8>>,
    ) -> Result<Self> {
        Self::load_all_for_run(
            defs,
            strict_variables,
            env,
            pool_manager,
            artifacts,
            None,
            None,
            0,
            false,
            None,
            None,
        )
        .await
    }

    /// Loads `data_sources` for local (`MappedDataSource`) or distributed (`LeasedDataSource`) execution.
    #[allow(clippy::too_many_arguments)]
    pub async fn load_all_for_run(
        defs: &[DataSource],
        strict_variables: bool,
        env: &str,
        pool_manager: Option<&crate::engine::pool::PoolManager>,
        artifacts: &HashMap<String, Vec<u8>>,
        store: Option<&SqlStore>,
        feed_store: Option<&FeedStore>,
        plan_seed: u64,
        is_duration_run: bool,
        distributed_run_id: Option<&str>,
        distributed_feeds: Option<DistributedFeedsInput<'_>>,
    ) -> Result<Self> {
        validate_data_sources(defs)?;
        let env_ctx = VuContext::new("data-source-loader".to_string(), 0);
        let mut sources = Vec::with_capacity(defs.len());

        for ds in defs {
            let name = ds.name.trim().to_string();
            let sampling = SamplingMode::parse(ds.sampling.as_deref())?;
            let on_exhausted = OnExhausted::parse(ds.on_exhausted.as_deref(), is_duration_run)?;
            let source_seed = derive_source_seed(plan_seed, ds.seed, &name);

            if let Some(src_kind) = ds.source.as_deref() {
                let kind_lower = src_kind.trim().to_ascii_lowercase();
                match kind_lower.as_str() {
                    "csv" | "json" => {
                        if let Some((feed_map, lease_client)) = &distributed_feeds
                            && let Some(feed_spec) = feed_map.get(&name)
                        {
                            let run_id = distributed_run_id.ok_or_else(|| {
                                anyhow!("Distributed feed '{}' missing run_id", name)
                            })?;
                            let path_clone = feed_spec.local_path.clone();
                            let fmt_clone = feed_spec.format.clone();
                            let mapped = tokio::task::spawn_blocking(move || {
                                MappedDataSource::open(&path_clone, &fmt_clone)
                            })
                            .await
                            .map_err(|e| anyhow!("MappedDataSource task panicked: {e}"))??;
                            let batch_size =
                                u64::try_from(feed_spec.lease_batch_size.max(1)).unwrap_or(5_000);
                            sources.push((
                                name.clone(),
                                DataSourceKind::Leased(LeasedDataSource {
                                    source: Arc::new(mapped),
                                    run_id: run_id.to_string(),
                                    source_name: name,
                                    batch_size,
                                    on_exhausted: feed_spec.on_exhausted,
                                    client: Arc::clone(lease_client),
                                    buffer: tokio::sync::Mutex::new(LeaseBuffer {
                                        spans: VecDeque::new(),
                                        exhausted_remote: false,
                                    }),
                                }),
                            ));
                            continue;
                        }

                        let raw_path = ds.path.as_deref().unwrap_or("");
                        let artifact_key = format!("ds:{name}");
                        if let Some(bytes) = artifacts
                            .get(&artifact_key)
                            .or_else(|| artifacts.get(raw_path))
                        {
                            let content = String::from_utf8(bytes.clone()).with_context(|| {
                                format!("Data source '{}' artifact is not valid UTF-8", name)
                            })?;
                            let rows = if kind_lower == "csv" {
                                parse_csv_rows(&content).with_context(|| {
                                    format!("Invalid CSV in data_source '{}'", name)
                                })?
                            } else {
                                parse_json_rows(&content).with_context(|| {
                                    format!("Invalid JSON in data_source '{}'", name)
                                })?
                            };
                            sources.push((
                                name,
                                DataSourceKind::Tabular(LoadedTabularSource::with_options(
                                    rows,
                                    sampling,
                                    ds.sample_size,
                                    ds.max_uses,
                                    on_exhausted,
                                    source_seed,
                                )),
                            ));
                            continue;
                        }

                        let path = interpolate_data_source_config_field(
                            &env_ctx,
                            &name,
                            "path",
                            raw_path,
                            strict_variables,
                        )?;

                        if let Some(bytes) = artifacts.get(&path) {
                            let content = String::from_utf8(bytes.clone()).with_context(|| {
                                format!("Data source '{}' artifact is not valid UTF-8", name)
                            })?;
                            let rows = if kind_lower == "csv" {
                                parse_csv_rows(&content).with_context(|| {
                                    format!("Invalid CSV in data_source '{}'", name)
                                })?
                            } else {
                                parse_json_rows(&content).with_context(|| {
                                    format!("Invalid JSON in data_source '{}'", name)
                                })?
                            };
                            sources.push((
                                name,
                                DataSourceKind::Tabular(LoadedTabularSource::with_options(
                                    rows,
                                    sampling,
                                    ds.sample_size,
                                    ds.max_uses,
                                    on_exhausted,
                                    source_seed,
                                )),
                            ));
                            continue;
                        }

                        let (mapped_path, format_hint) = if let Some(dataset_ref) =
                            path.strip_prefix("dataset://")
                        {
                            let dataset_key = validate_dataset_name(dataset_ref).map_err(|e| {
                                anyhow!("Invalid dataset:// URI on data_source '{}': {}", name, e)
                            })?;
                            let sql_store = store.ok_or_else(|| {
                                anyhow!(
                                    "Data source '{}' uses 'dataset://{}' which requires a configured metadata store",
                                    name,
                                    dataset_key
                                )
                            })?;
                            let fs_store = feed_store.ok_or_else(|| {
                                anyhow!(
                                    "Data source '{}' uses 'dataset://{}' which requires a configured FeedStore",
                                    name,
                                    dataset_key
                                )
                            })?;
                            let rec = sql_store
                                .get_data_source(&dataset_key)
                                .await?
                                .ok_or_else(|| {
                                    anyhow!(
                                        "Registered dataset '{}' referenced by data_source '{}' was not found",
                                        dataset_key,
                                        name
                                    )
                                })?;
                            let local_blob = fs_store.ensure_local(&rec.sha256).await.with_context(|| {
                                format!(
                                    "Failed to hydrate registered dataset '{}' ({}) for data_source '{}'",
                                    rec.name, rec.sha256, name
                                )
                            })?;
                            (local_blob, rec.format)
                        } else if let Some(fs_store) = feed_store {
                            let ingested = fs_store
                                .ingest_local_file(Path::new(&path), &kind_lower)
                                .await
                                .with_context(|| {
                                    format!(
                                        "Failed to read {} data_source '{}' at '{}'",
                                        kind_lower.to_ascii_uppercase(),
                                        name,
                                        path
                                    )
                                })?;
                            (ingested.local_path, ingested.format.as_str().to_string())
                        } else {
                            (Path::new(&path).to_path_buf(), kind_lower.clone())
                        };

                        let ds_name_clone = name.clone();
                        let sample_size = ds.sample_size;
                        let max_uses = ds.max_uses;
                        let schedule = tokio::task::spawn_blocking(move || {
                            let mapped = MappedDataSource::open(&mapped_path, &format_hint)
                                .with_context(|| {
                                    format!(
                                        "Failed to memory-map {} data_source '{}'",
                                        format_hint, ds_name_clone
                                    )
                                })?;
                            MappedSchedule::new(
                                Arc::new(mapped),
                                sampling,
                                sample_size,
                                max_uses,
                                source_seed,
                            )
                        })
                        .await
                        .map_err(|e| anyhow!("MappedDataSource open task panicked: {e}"))??;

                        sources.push((
                            name,
                            DataSourceKind::Mapped(LocalMappedSource {
                                schedule: Arc::new(schedule),
                                cursor: AtomicU64::new(0),
                                on_exhausted,
                            }),
                        ));
                    }
                    "database" => {
                        let raw_conn = ds.connection.as_deref().unwrap_or("");
                        let raw_query = ds.query.as_deref().unwrap_or("");
                        let conn = interpolate_data_source_config_field(
                            &env_ctx,
                            &name,
                            "connection",
                            raw_conn,
                            strict_variables,
                        )?;
                        let query = interpolate_data_source_config_field(
                            &env_ctx,
                            &name,
                            "query",
                            raw_query,
                            strict_variables,
                        )?;
                        let rows = load_postgres_rows(&conn, &query, env, pool_manager)
                            .await
                            .with_context(|| {
                                format!("Failed to load database data_source '{}'", name)
                            })?;
                        sources.push((
                            name,
                            DataSourceKind::Tabular(LoadedTabularSource::with_options(
                                rows,
                                sampling,
                                ds.sample_size,
                                ds.max_uses,
                                on_exhausted,
                                source_seed,
                            )),
                        ));
                    }
                    other => bail!("Unsupported source '{}' on data_source '{}'", other, name),
                }
            } else if ds.generator.is_some() {
                let fields = ds
                    .fields
                    .as_ref()
                    .ok_or_else(|| anyhow!("Faker data_source '{}' missing fields", name))?;
                sources.push((name, DataSourceKind::Faker(FakerSource::new(fields))));
            }
        }

        Ok(Self {
            sources,
            strict_variables,
        })
    }

    /// Returns true if no data sources are configured.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.sources.is_empty()
    }

    /// Returns all loaded rows for a tabular or mapped data source (capped at [`MAX_RHAI_ALL_ROWS`] for mapped feeds).
    pub fn all_rows(&self, source_name: &str) -> Result<Vec<DataRow>> {
        for (name, kind) in &self.sources {
            if name == source_name {
                return match kind {
                    DataSourceKind::Tabular(tab) => Ok(tab.rows.clone()),
                    DataSourceKind::Mapped(mapped) => mapped
                        .schedule
                        .source()
                        .all_rows_capped(source_name, MAX_RHAI_ALL_ROWS),
                    DataSourceKind::Leased(leased) => leased
                        .source
                        .all_rows_capped(source_name, MAX_RHAI_ALL_ROWS),
                    DataSourceKind::Faker(_) => Err(anyhow!(
                        "Data source '{}' is a dynamic faker generator and does not have a static row list",
                        source_name
                    )),
                };
            }
        }
        Err(anyhow!("Unknown data_source '{}'", source_name))
    }

    /// Returns the number of loaded/sampled rows for a tabular or mapped data source (O(1)).
    pub fn row_count(&self, source_name: &str) -> Result<usize> {
        for (name, kind) in &self.sources {
            if name == source_name {
                return match kind {
                    DataSourceKind::Tabular(tab) => Ok(tab.rows.len()),
                    DataSourceKind::Mapped(mapped) => Ok(mapped.schedule.sampled_len()),
                    DataSourceKind::Leased(leased) => Ok(leased.source.row_count()),
                    DataSourceKind::Faker(_) => Err(anyhow!(
                        "Data source '{}' is a dynamic faker generator and does not have a static row list",
                        source_name
                    )),
                };
            }
        }
        Err(anyhow!("Unknown data_source '{}'", source_name))
    }

    /// Synchronous helper for seeding non-leased data sources into `ctx`.
    pub fn seed_context(&self, ctx: &mut VuContext) -> Result<()> {
        let mut sampled: HashMap<String, DataRow> = HashMap::with_capacity(self.sources.len());

        for (name, kind) in &self.sources {
            let row = match kind {
                DataSourceKind::Tabular(tab) => tab.try_next_row().ok_or_else(|| {
                    anyhow!("Data source '{}' exhausted (max_uses reached)", name)
                })?,
                DataSourceKind::Mapped(mapped) => mapped.next_row()?.ok_or_else(|| {
                    anyhow!("Data source '{}' exhausted (max_uses reached)", name)
                })?,
                DataSourceKind::Leased(_) => {
                    bail!(
                        "Data source '{}' is distributed-leased and requires async seeding",
                        name
                    );
                }
                DataSourceKind::Faker(faker) => {
                    faker.next_row(name, &sampled, ctx, self.strict_variables)?
                }
            };

            ctx.set_typed(name.clone(), Value::Object(row.clone()));
            for (col, val) in &row {
                ctx.set_typed(format!("{name}.{col}"), val.clone());
            }
            sampled.insert(name.clone(), row);
        }

        Ok(())
    }

    /// Draws one row from each source in order (supporting async gRPC `LeaseDataBatch`) and seeds `ctx`.
    pub async fn seed_context_async(&self, ctx: &mut VuContext) -> Result<SeedOutcome> {
        let mut sampled: HashMap<String, DataRow> = HashMap::with_capacity(self.sources.len());

        for (name, kind) in &self.sources {
            let row = match kind {
                DataSourceKind::Tabular(tab) => match tab.try_next_row() {
                    Some(r) => r,
                    None => {
                        return Ok(match tab.on_exhausted {
                            OnExhausted::StopVu => SeedOutcome::ExhaustedStopVu {
                                source_name: name.clone(),
                            },
                            OnExhausted::Fail => SeedOutcome::ExhaustedFail {
                                source_name: name.clone(),
                            },
                        });
                    }
                },
                DataSourceKind::Mapped(mapped) => match mapped.next_row()? {
                    Some(r) => r,
                    None => {
                        return Ok(match mapped.on_exhausted {
                            OnExhausted::StopVu => SeedOutcome::ExhaustedStopVu {
                                source_name: name.clone(),
                            },
                            OnExhausted::Fail => SeedOutcome::ExhaustedFail {
                                source_name: name.clone(),
                            },
                        });
                    }
                },
                DataSourceKind::Leased(leased) => match leased.next_row().await? {
                    Some(r) => r,
                    None => {
                        return Ok(match leased.on_exhausted {
                            OnExhausted::StopVu => SeedOutcome::ExhaustedStopVu {
                                source_name: name.clone(),
                            },
                            OnExhausted::Fail => SeedOutcome::ExhaustedFail {
                                source_name: name.clone(),
                            },
                        });
                    }
                },
                DataSourceKind::Faker(faker) => {
                    faker.next_row(name, &sampled, ctx, self.strict_variables)?
                }
            };

            ctx.set_typed(name.clone(), Value::Object(row.clone()));
            for (col, val) in &row {
                ctx.set_typed(format!("{name}.{col}"), val.clone());
            }
            sampled.insert(name.clone(), row);
        }

        Ok(SeedOutcome::Seeded)
    }
}

fn parse_from_source_spec(spec: &str) -> Option<(&str, &str)> {
    let trimmed = spec.trim();
    let inner = trimmed
        .strip_prefix("from_source(")
        .and_then(|s| s.strip_suffix(')'))?
        .trim();
    inner
        .split_once('.')
        .map(|(src, col)| (src.trim(), col.trim()))
}

fn traverse_row_path<'a>(row: &'a DataRow, path: &str) -> Option<&'a Value> {
    let mut parts = path.split('.');
    let first = parts.next()?;
    let mut current = row.get(first)?;
    for part in parts {
        current = current.get(part)?;
    }
    Some(current)
}

fn evaluate_faker_field(
    source_name: &str,
    field_name: &str,
    spec: &str,
    sampled: &HashMap<String, DataRow>,
    ctx: &VuContext,
    strict_variables: bool,
) -> Result<Value> {
    let trimmed = spec.trim();

    if let Some((ref_src, ref_col)) = parse_from_source_spec(trimmed) {
        let row = sampled.get(ref_src).ok_or_else(|| {
            anyhow!(
                "Faker source '{}' field '{}' could not find prior sampled source '{}'",
                source_name,
                field_name,
                ref_src
            )
        })?;
        let val = traverse_row_path(row, ref_col).ok_or_else(|| {
            anyhow!(
                "Faker source '{}' field '{}' could not find column '{}.{}'",
                source_name,
                field_name,
                ref_src,
                ref_col
            )
        })?;
        return Ok(val.clone());
    }

    if (trimmed.starts_with("${") && trimmed.ends_with('}'))
        || trimmed.starts_with("$faker.")
        || trimmed.starts_with("$random.")
    {
        let expr = trimmed
            .strip_prefix("${")
            .and_then(|s| s.strip_suffix('}'))
            .map(str::trim)
            .unwrap_or(trimmed);
        if let Some(generated) = eval_generator(expr) {
            return Ok(Value::String(generated));
        }
    }

    let shorthand = match trimmed {
        "uuid" | "uuid()" => Some("$faker.uuid()".to_string()),
        "username" | "username()" => Some("$faker.username()".to_string()),
        "email" | "email()" => Some("$faker.email()".to_string()),
        "name" | "name()" => Some("$faker.name()".to_string()),
        "iso8601" | "iso8601()" => Some("$faker.iso8601()".to_string()),
        _ if trimmed.starts_with("int(") && trimmed.ends_with(')') => {
            Some(format!("$random.{trimmed}"))
        }
        _ if trimmed.starts_with("decimal(") && trimmed.ends_with(')') => {
            Some(format!("$random.{trimmed}"))
        }
        _ => None,
    };

    if let Some(expr) = shorthand
        && let Some(generated) = eval_generator(&expr)
    {
        if trimmed.starts_with("int(")
            && let Ok(n) = generated.parse::<i64>()
        {
            return Ok(Value::Number(n.into()));
        }
        if trimmed.starts_with("decimal(")
            && let Ok(f) = generated.parse::<f64>()
            && let Some(num) = serde_json::Number::from_f64(f)
        {
            return Ok(Value::Number(num));
        }
        return Ok(Value::String(generated));
    }

    if trimmed.contains("${") || trimmed.contains("$${") {
        if strict_variables {
            let resolved = ctx.try_interpolate(trimmed).map_err(|e| {
                anyhow!(
                    "Unresolved variable(s) in strict mode: data_sources.{}.fields.{} ({})",
                    source_name,
                    field_name,
                    e
                )
            })?;
            return Ok(Value::String(resolved));
        }
        return Ok(Value::String(ctx.interpolate(trimmed)));
    }

    Ok(Value::String(trimmed.to_string()))
}

/// Parses RFC-4180 CSV content into header-keyed JSON rows (preserving strings verbatim).
pub fn parse_csv_rows(content: &str) -> Result<Vec<DataRow>> {
    let cleaned = content.strip_prefix('\u{feff}').unwrap_or(content);
    let records = parse_csv_records(cleaned)?;
    let mut non_empty_records = records
        .into_iter()
        .filter(|rec| !(rec.len() == 1 && rec[0].trim().is_empty()));

    let headers = non_empty_records
        .next()
        .ok_or_else(|| anyhow!("CSV content is empty"))?;

    let mut clean_headers = Vec::with_capacity(headers.len());
    let mut seen = HashSet::new();
    for raw_header in headers {
        let h = raw_header.trim().to_string();
        if h.is_empty() {
            bail!("CSV header contains an empty column name");
        }
        if !seen.insert(h.clone()) {
            bail!("CSV header contains duplicate column name '{}'", h);
        }
        clean_headers.push(h);
    }

    let mut rows = Vec::new();
    for (row_idx, record) in non_empty_records.enumerate() {
        if record.len() > clean_headers.len() {
            bail!(
                "CSV data row {} has {} columns, expected at most {}",
                row_idx + 1,
                record.len(),
                clean_headers.len()
            );
        }
        let mut map = DataRow::new();
        for (col_idx, header) in clean_headers.iter().enumerate() {
            let cell = record.get(col_idx).cloned().unwrap_or_default();
            map.insert(header.clone(), Value::String(cell));
        }
        rows.push(map);
    }

    if rows.is_empty() {
        bail!("CSV data source contains no data rows");
    }

    Ok(rows)
}

fn parse_csv_records(input: &str) -> Result<Vec<Vec<String>>> {
    let mut records = Vec::new();
    let mut current_row = Vec::new();
    let mut current_field = String::new();
    let mut in_quotes = false;
    let mut field_started_quoted = false;
    let mut chars = input.chars().peekable();

    while let Some(ch) = chars.next() {
        if in_quotes {
            if ch == '"' {
                if chars.peek() == Some(&'"') {
                    chars.next();
                    current_field.push('"');
                } else {
                    in_quotes = false;
                }
            } else {
                current_field.push(ch);
            }
            continue;
        }

        match ch {
            '"' if current_field.is_empty() && !field_started_quoted => {
                in_quotes = true;
                field_started_quoted = true;
            }
            ',' => {
                current_row.push(std::mem::take(&mut current_field));
                field_started_quoted = false;
            }
            '\r' => {
                if chars.peek() == Some(&'\n') {
                    chars.next();
                }
                current_row.push(std::mem::take(&mut current_field));
                records.push(std::mem::take(&mut current_row));
                field_started_quoted = false;
            }
            '\n' => {
                current_row.push(std::mem::take(&mut current_field));
                records.push(std::mem::take(&mut current_row));
                field_started_quoted = false;
            }
            other => {
                current_field.push(other);
            }
        }
    }

    if in_quotes {
        bail!("Unterminated quoted field in CSV content");
    }

    if !current_field.is_empty() || !current_row.is_empty() {
        current_row.push(current_field);
        records.push(current_row);
    }

    Ok(records)
}

/// Parses JSON (array of objects, single object, or NDJSON) into data rows.
pub fn parse_json_rows(content: &str) -> Result<Vec<DataRow>> {
    let trimmed = content.trim();
    if trimmed.is_empty() {
        bail!("JSON data source is empty");
    }

    match serde_json::from_str::<Value>(trimmed) {
        Ok(Value::Array(items)) => {
            if items.is_empty() {
                bail!("JSON array data source is empty");
            }
            let mut rows = Vec::with_capacity(items.len());
            for (idx, item) in items.into_iter().enumerate() {
                match item {
                    Value::Object(map) => rows.push(map),
                    other => bail!(
                        "JSON data source element {} must be an object, got {}",
                        idx,
                        other
                    ),
                }
            }
            Ok(rows)
        }
        Ok(Value::Object(map)) => Ok(vec![map]),
        Ok(_) => bail!("JSON data source must be a JSON object or array of objects"),
        Err(array_or_obj_err) => {
            // Fall back to newline-delimited JSON objects (NDJSON)
            let mut rows = Vec::new();
            for (line_idx, line) in trimmed.lines().enumerate() {
                let line_trimmed = line.trim();
                if line_trimmed.is_empty() {
                    continue;
                }
                let val: Value = serde_json::from_str(line_trimmed).with_context(|| {
                    format!(
                        "Failed parsing JSON ({array_or_obj_err}) or NDJSON line {}",
                        line_idx + 1
                    )
                })?;
                match val {
                    Value::Object(map) => rows.push(map),
                    other => bail!(
                        "NDJSON line {} must be an object, got {}",
                        line_idx + 1,
                        other
                    ),
                }
            }
            if rows.is_empty() {
                bail!("JSON data source contains no objects");
            }
            Ok(rows)
        }
    }
}

async fn load_postgres_rows(
    connection: &str,
    query: &str,
    env: &str,
    pool_manager: Option<&crate::engine::pool::PoolManager>,
) -> Result<Vec<DataRow>> {
    use sqlx::{Column as _, Row as _};

    let (pool, close_after) = if let Some(pm) = pool_manager
        && let Some(conn_prof) = pm.registry.resolve_connection_with_vars(
            env,
            connection,
            Some(&pm.resolved_variables),
            pm.strict_variables,
        )? {
        if conn_prof.spec.protocol != crate::profiles::ConnectionProtocol::Postgres {
            bail!(
                "Database data_source connection profile '{}' uses protocol '{}', expected 'postgres'",
                connection,
                conn_prof.spec.protocol.as_str()
            );
        }
        let auth = if let Some(inline_auth) = &conn_prof.spec.auth {
            Some(crate::engine::pool::ResolvedAuthSource::Inline {
                env: conn_prof.env.clone(),
                key: format!("conn:{}", conn_prof.name),
                version: conn_prof.version,
                auth: inline_auth.clone(),
            })
        } else if let Some(auth_name) = conn_prof.spec.auth_profile.as_deref() {
            pm.registry
                .resolve_auth_with_vars(
                    env,
                    auth_name,
                    Some(&pm.resolved_variables),
                    pm.strict_variables,
                )?
                .map(crate::engine::pool::ResolvedAuthSource::Profile)
        } else {
            None
        };
        let tls = if let Some(inline_tls) = &conn_prof.spec.tls {
            Some(crate::profiles::StoredProfile {
                name: format!("conn:{}", conn_prof.name),
                env: conn_prof.env.clone(),
                version: conn_prof.version,
                updated_at: conn_prof.updated_at,
                spec: inline_tls.clone(),
            })
        } else if let Some(tls_name) = conn_prof.spec.tls_profile.as_deref() {
            pm.registry.resolve_tls(env, tls_name)?
        } else {
            None
        };
        let p = pm
            .get_postgres_pool(Some(&conn_prof), None, auth.as_ref(), tls.as_ref())
            .await?;
        (p, false)
    } else {
        let p = sqlx::postgres::PgPoolOptions::new()
            .max_connections(2)
            .acquire_timeout(Duration::from_secs(5))
            .connect(connection)
            .await
            .with_context(|| "Failed to connect to Postgres data source")?;
        (p, true)
    };

    let rows_res = sqlx::query(query).fetch_all(&pool).await;
    if close_after {
        pool.close().await;
    }
    let pg_rows = rows_res.with_context(|| "Failed to execute Postgres data source query")?;

    if pg_rows.is_empty() {
        bail!("Database data source query returned no rows");
    }

    let mut out = Vec::with_capacity(pg_rows.len());
    for pg_row in &pg_rows {
        let mut map = DataRow::new();
        for col in pg_row.columns() {
            let col_name = col.name();
            map.insert(col_name.to_string(), extract_pg_cell(pg_row, col_name));
        }
        out.push(map);
    }

    Ok(out)
}

fn extract_pg_cell(row: &sqlx::postgres::PgRow, col_name: &str) -> Value {
    use sqlx::Row as _;

    if let Ok(opt) = row.try_get::<Option<String>, _>(col_name) {
        return opt.map(Value::String).unwrap_or(Value::Null);
    }
    if let Ok(opt) = row.try_get::<Option<i64>, _>(col_name) {
        return opt.map(|v| Value::Number(v.into())).unwrap_or(Value::Null);
    }
    if let Ok(opt) = row.try_get::<Option<i32>, _>(col_name) {
        return opt.map(|v| Value::Number(v.into())).unwrap_or(Value::Null);
    }
    if let Ok(opt) = row.try_get::<Option<i16>, _>(col_name) {
        return opt.map(|v| Value::Number(v.into())).unwrap_or(Value::Null);
    }
    if let Ok(opt) = row.try_get::<Option<f64>, _>(col_name) {
        return opt
            .and_then(|v| serde_json::Number::from_f64(v).map(Value::Number))
            .unwrap_or(Value::Null);
    }
    if let Ok(opt) = row.try_get::<Option<f32>, _>(col_name) {
        return opt
            .and_then(|v| serde_json::Number::from_f64(f64::from(v)).map(Value::Number))
            .unwrap_or(Value::Null);
    }
    if let Ok(opt) = row.try_get::<Option<bool>, _>(col_name) {
        return opt.map(Value::Bool).unwrap_or(Value::Null);
    }
    if let Ok(opt) = row.try_get::<Option<uuid::Uuid>, _>(col_name) {
        return opt
            .map(|u| Value::String(u.to_string()))
            .unwrap_or(Value::Null);
    }
    if let Ok(opt) = row.try_get::<Option<chrono::DateTime<chrono::Utc>>, _>(col_name) {
        return opt
            .map(|dt| Value::String(dt.to_rfc3339()))
            .unwrap_or(Value::Null);
    }
    if let Ok(opt) = row.try_get::<Option<Value>, _>(col_name) {
        return opt.unwrap_or(Value::Null);
    }
    Value::Null
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_csv_rows_quotes_bom_unicode_and_leading_zeros() {
        let csv = "\u{feff}id,name,note,password\r\n\"00123\",\"José, Silva\",\"Line1\n\"\"quoted\"\"\",pw-1\r\n00456,Alice,ok,pw-2\r\n\r\n";
        let rows = parse_csv_rows(csv).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["id"], "00123");
        assert_eq!(rows[0]["name"], "José, Silva");
        assert_eq!(rows[0]["note"], "Line1\n\"quoted\"");
        assert_eq!(rows[0]["password"], "pw-1");
        assert_eq!(rows[1]["id"], "00456");

        let header_only = "id,name\n";
        assert!(parse_csv_rows(header_only).is_err());

        let unclosed = "id,name\n\"001,Alice\n";
        assert!(parse_csv_rows(unclosed).is_err());
    }

    #[test]
    fn test_parse_json_rows_array_object_ndjson_and_errors() {
        let arr = parse_json_rows(r#"[{"code":"001","nested":{"k":"v"}},{"code":"002"}]"#).unwrap();
        assert_eq!(arr.len(), 2);
        assert_eq!(arr[0]["nested"]["k"], "v");

        let single = parse_json_rows(r#"{"code":"009"}"#).unwrap();
        assert_eq!(single.len(), 1);
        assert_eq!(single[0]["code"], "009");

        let ndjson = parse_json_rows("{\"a\":1}\n{\"a\":2}\n").unwrap();
        assert_eq!(ndjson.len(), 2);
        assert_eq!(ndjson[1]["a"], 2);

        assert!(parse_json_rows("[]").is_err());
        assert!(parse_json_rows("[1, 2]").is_err());
    }

    #[test]
    fn test_sampling_modes_sequential_shuffle_random_and_faker_referential_integrity() {
        let rows =
            parse_csv_rows("id,email\n001,a@example.com\n002,b@example.com\n003,c@example.com")
                .unwrap();

        let seq = LoadedTabularSource::new(rows.clone(), SamplingMode::Sequential);
        let seq_ids: Vec<String> = (0..5)
            .map(|_| seq.next_row()["id"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(seq_ids, vec!["001", "002", "003", "001", "002"]);

        let shuffle = LoadedTabularSource::new(rows.clone(), SamplingMode::Shuffle);
        let cycle1: HashSet<String> = (0..3)
            .map(|_| shuffle.next_row()["id"].as_str().unwrap().to_string())
            .collect();
        let cycle2: HashSet<String> = (0..3)
            .map(|_| shuffle.next_row()["id"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(cycle1.len(), 3);
        assert_eq!(cycle2.len(), 3);

        let random = LoadedTabularSource::new(rows.clone(), SamplingMode::Random);
        for _ in 0..10 {
            let id = random.next_row()["id"].as_str().unwrap().to_string();
            assert!(["001", "002", "003"].contains(&id.as_str()));
        }

        // Test Faker with from_source referential integrity
        let faker_fields: HashMap<String, String> = [
            ("orderId".to_string(), "uuid".to_string()),
            (
                "customerEmail".to_string(),
                "from_source(customers.email)".to_string(),
            ),
            ("amount".to_string(), "decimal(10, 50)".to_string()),
        ]
        .into_iter()
        .collect();

        let registry = DataSourceRegistry {
            sources: vec![
                ("customers".to_string(), DataSourceKind::Tabular(seq)),
                (
                    "fake_orders".to_string(),
                    DataSourceKind::Faker(FakerSource::new(&faker_fields)),
                ),
            ],
            strict_variables: false,
        };

        let mut ctx = VuContext::new("r1".to_string(), 0);
        registry.seed_context(&mut ctx).unwrap();
        let cust_email = ctx.get("customers.email").unwrap().clone();
        assert_eq!(ctx.get("fake_orders.customerEmail"), Some(&cust_email));
        assert!(ctx.get("fake_orders.orderId").unwrap().len() >= 32);
        let amt: f64 = ctx.get("fake_orders.amount").unwrap().parse().unwrap();
        assert!((10.0..=50.0).contains(&amt));
    }
}
