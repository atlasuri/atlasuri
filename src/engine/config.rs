use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

pub const DEFAULT_MAX_CONCURRENT_RUNS: usize = 10;
pub const DEFAULT_MAX_ACTIVE_VUS: u32 = 500;
pub const MAX_CONCURRENT_RUNS_CAP: usize = 10_000;
pub const MAX_ACTIVE_VUS_CAP: u32 = 100_000;
pub const DEFAULT_DB_MAX_CONNECTIONS: u32 = 20;
pub const DEFAULT_SQLITE_MAX_CONNECTIONS: u32 = 8;
pub const MAX_DB_MAX_CONNECTIONS_CAP: u32 = 1_000;

/// Default per-step Arrow Flight / FlightSQL read byte cap (`10 MiB`).
pub const DEFAULT_FLIGHT_MAX_BYTES: u64 = 10 * 1024 * 1024;
/// Minimum configurable per-step Arrow Flight read byte cap (`1 KiB`).
pub const MIN_FLIGHT_MAX_BYTES: u64 = 1024;
/// Maximum configurable per-step Arrow Flight read byte cap (`1 GiB`).
pub const MAX_FLIGHT_MAX_BYTES_CAP: u64 = 1024 * 1024 * 1024;
/// Maximum configurable per-step Arrow Flight read row cap (`10_000_000`).
pub const MAX_FLIGHT_MAX_ROWS_CAP: usize = 10_000_000;

/// Runtime Arrow Flight step read limits mirrored into lock-free process atomics.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct FlightLimits {
    pub max_bytes: u64,
    pub max_rows: Option<usize>,
}

impl Default for FlightLimits {
    fn default() -> Self {
        Self {
            max_bytes: DEFAULT_FLIGHT_MAX_BYTES,
            max_rows: None,
        }
    }
}

static RUNTIME_FLIGHT_MAX_BYTES: AtomicU64 = AtomicU64::new(DEFAULT_FLIGHT_MAX_BYTES);
static RUNTIME_FLIGHT_MAX_ROWS: AtomicUsize = AtomicUsize::new(0);

/// Validates Arrow Flight step read limits.
pub fn validate_flight_limits(max_bytes: u64, max_rows: Option<usize>) -> Result<(), String> {
    if !(MIN_FLIGHT_MAX_BYTES..=MAX_FLIGHT_MAX_BYTES_CAP).contains(&max_bytes) {
        return Err(format!(
            "invalid flight max_bytes {max_bytes}: expected integer between {MIN_FLIGHT_MAX_BYTES} and {MAX_FLIGHT_MAX_BYTES_CAP}"
        ));
    }
    if let Some(rows) = max_rows
        && (rows == 0 || rows > MAX_FLIGHT_MAX_ROWS_CAP)
    {
        return Err(format!(
            "invalid flight max_rows {rows}: expected integer between 1 and {MAX_FLIGHT_MAX_ROWS_CAP}"
        ));
    }
    Ok(())
}

/// Returns the active process-wide Arrow Flight step read limits.
#[must_use]
pub fn current_flight_limits() -> FlightLimits {
    let max_bytes = RUNTIME_FLIGHT_MAX_BYTES.load(Ordering::Acquire);
    let raw_rows = RUNTIME_FLIGHT_MAX_ROWS.load(Ordering::Acquire);
    FlightLimits {
        max_bytes,
        max_rows: (raw_rows > 0).then_some(raw_rows),
    }
}

/// Updates the active process-wide Arrow Flight step read limits.
pub fn set_current_flight_limits(max_bytes: u64, max_rows: Option<usize>) -> Result<(), String> {
    validate_flight_limits(max_bytes, max_rows)?;
    RUNTIME_FLIGHT_MAX_BYTES.store(max_bytes, Ordering::Release);
    RUNTIME_FLIGHT_MAX_ROWS.store(max_rows.unwrap_or(0), Ordering::Release);
    Ok(())
}

fn default_db_max_connections() -> u32 {
    DEFAULT_DB_MAX_CONNECTIONS
}

/// Validates PostgreSQL / storage connection pool size (`1..=1000`).
pub fn validate_db_max_connections(max_connections: u32) -> Result<(), String> {
    if max_connections == 0 || max_connections > MAX_DB_MAX_CONNECTIONS_CAP {
        return Err(format!(
            "invalid db_max_connections {}: expected integer between 1 and {}",
            max_connections, MAX_DB_MAX_CONNECTIONS_CAP
        ));
    }
    Ok(())
}

/// Validates runtime or startup concurrency limits (`1..=cap`).
pub fn validate_concurrency_limits(
    max_concurrent_runs: usize,
    max_active_vus: u32,
) -> Result<(), String> {
    if max_concurrent_runs == 0 || max_concurrent_runs > MAX_CONCURRENT_RUNS_CAP {
        return Err(format!(
            "invalid max_concurrent_runs {}: expected integer between 1 and {}",
            max_concurrent_runs, MAX_CONCURRENT_RUNS_CAP
        ));
    }
    if max_active_vus == 0 || max_active_vus > MAX_ACTIVE_VUS_CAP {
        return Err(format!(
            "invalid max_active_vus {}: expected integer between 1 and {}",
            max_active_vus, MAX_ACTIVE_VUS_CAP
        ));
    }
    Ok(())
}

/// Parses human-readable duration strings such as `"250ms"`, `"5s"`, `"2m"`, `"1h"`, `"30d"`.
#[must_use]
pub fn parse_duration(s: &str) -> Option<Duration> {
    let trimmed = s.trim();
    if let Some(ms_str) = trimmed.strip_suffix("ms") {
        ms_str.trim().parse::<u64>().ok().map(Duration::from_millis)
    } else if let Some(s_str) = trimmed.strip_suffix('s') {
        s_str.trim().parse::<u64>().ok().map(Duration::from_secs)
    } else if let Some(m_str) = trimmed.strip_suffix('m') {
        m_str
            .trim()
            .parse::<u64>()
            .ok()
            .and_then(|m| m.checked_mul(60))
            .map(Duration::from_secs)
    } else if let Some(h_str) = trimmed.strip_suffix('h') {
        h_str
            .trim()
            .parse::<u64>()
            .ok()
            .and_then(|h| h.checked_mul(3600))
            .map(Duration::from_secs)
    } else if let Some(d_str) = trimmed.strip_suffix('d') {
        d_str
            .trim()
            .parse::<u64>()
            .ok()
            .and_then(|d| d.checked_mul(86_400))
            .map(Duration::from_secs)
    } else {
        None
    }
}

/// Parses a Sled run retention TTL string (`"0"` disables TTL pruning; e.g. `"30d"`, `"72h"`).
pub fn parse_retention_ttl(s: &str) -> Result<Option<Duration>, String> {
    let trimmed = s.trim();
    if matches!(trimmed, "0" | "0ms" | "0s" | "0m" | "0h" | "0d") {
        return Ok(None);
    }
    let dur = parse_duration(trimmed).ok_or_else(|| {
        format!(
            "invalid retention TTL '{}': expected duration like '30d', '72h', '10m', or '0' to disable",
            s
        )
    })?;
    if dur.is_zero() {
        Ok(None)
    } else {
        Ok(Some(dur))
    }
}

/// Allowed live in-run telemetry refresh/snapshot intervals (`1m`, `5m`, `10m`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum LiveStatsInterval {
    #[default]
    OneMinute,
    FiveMinutes,
    TenMinutes,
}

impl LiveStatsInterval {
    /// Parses a live telemetry interval string (`"1m"`, `"5m"`, or `"10m"`), failing loudly on any other value.
    pub fn parse(raw: &str) -> Result<Self, String> {
        match raw.trim() {
            "1m" => Ok(Self::OneMinute),
            "5m" => Ok(Self::FiveMinutes),
            "10m" => Ok(Self::TenMinutes),
            other => Err(format!(
                "invalid live stats interval '{}': expected one of '1m', '5m', or '10m'",
                other
            )),
        }
    }

    /// Reads `ATLASURI_LIVE_STATS_INTERVAL`, defaulting to `"1m"` when unset/empty and failing on invalid values.
    pub fn from_env() -> Result<Self, String> {
        match std::env::var("ATLASURI_LIVE_STATS_INTERVAL") {
            Ok(raw) if !raw.trim().is_empty() => Self::parse(&raw),
            Ok(_) | Err(std::env::VarError::NotPresent) => Ok(Self::OneMinute),
            Err(std::env::VarError::NotUnicode(_)) => {
                Err("ATLASURI_LIVE_STATS_INTERVAL must be valid UTF-8".to_string())
            }
        }
    }

    /// Returns the canonical string representation (`"1m"`, `"5m"`, or `"10m"`).
    #[must_use]
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::OneMinute => "1m",
            Self::FiveMinutes => "5m",
            Self::TenMinutes => "10m",
        }
    }

    /// Returns the interval as a [`Duration`].
    #[must_use]
    pub const fn as_duration(&self) -> Duration {
        match self {
            Self::OneMinute => Duration::from_secs(60),
            Self::FiveMinutes => Duration::from_secs(300),
            Self::TenMinutes => Duration::from_secs(600),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorageConfig {
    /// Root directory for all persistent data (SQLite DB + master.key). Default: ~/.atlasuri/data
    pub data_dir: PathBuf,

    /// Optional SQL connection URL (`postgres://...` for PostgreSQL or `sqlite://...`; defaults to local SQLite)
    #[serde(alias = "postgres_url")]
    pub database_url: Option<String>,

    /// Interval in milliseconds to run background health checks (default: 60000)
    pub health_check_interval_ms: u64,

    /// Maximum concurrent test runs permitted by the server limiter
    pub max_concurrent_runs: usize,

    /// True if `ATLASURI_MAX_CONCURRENT_RUNS` or `--max-concurrent-runs` explicitly overrode the limit
    #[serde(default)]
    pub max_concurrent_runs_override: bool,

    /// Maximum total active Virtual Users permitted concurrently
    pub max_active_vus: u32,

    /// True if `ATLASURI_MAX_ACTIVE_VUS` or `--max-active-vus` explicitly overrode the limit
    #[serde(default)]
    pub max_active_vus_override: bool,

    /// Retention TTL for terminal runs (`None` disables TTL pruning; default: 30d)
    pub retention_ttl: Option<Duration>,

    /// Optional maximum completed run count retained
    pub retention_max_runs: Option<usize>,

    /// Background retention sweep interval (default: 10m)
    pub retention_sweep_interval: Duration,

    /// Default interval for live in-run telemetry snapshots and SSE updates (`1m`, `5m`, or `10m`)
    pub live_stats_interval: LiveStatsInterval,

    /// Maximum SQL storage connection pool size (PostgreSQL default: 20)
    #[serde(default = "default_db_max_connections")]
    pub db_max_connections: u32,

    /// True if `ATLASURI_DB_MAX_CONNECTIONS` or `--db-max-connections` explicitly overrode the pool size
    #[serde(default)]
    pub db_max_connections_override: bool,
}

impl Default for StorageConfig {
    fn default() -> Self {
        let mut data_dir = dirs::home_dir().unwrap_or_else(|| PathBuf::from("."));
        data_dir.push(".atlasuri");
        data_dir.push("data");

        let database_url = std::env::var("DATABASE_URL")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());

        let (max_concurrent_runs, max_concurrent_runs_override) =
            match std::env::var("ATLASURI_MAX_CONCURRENT_RUNS") {
                Ok(raw) if !raw.trim().is_empty() => raw
                    .trim()
                    .parse::<usize>()
                    .ok()
                    .filter(|&v| (1..=MAX_CONCURRENT_RUNS_CAP).contains(&v))
                    .map(|v| (v, true))
                    .unwrap_or((DEFAULT_MAX_CONCURRENT_RUNS, false)),
                _ => (DEFAULT_MAX_CONCURRENT_RUNS, false),
            };

        let (max_active_vus, max_active_vus_override) =
            match std::env::var("ATLASURI_MAX_ACTIVE_VUS") {
                Ok(raw) if !raw.trim().is_empty() => raw
                    .trim()
                    .parse::<u32>()
                    .ok()
                    .filter(|&v| (1..=MAX_ACTIVE_VUS_CAP).contains(&v))
                    .map(|v| (v, true))
                    .unwrap_or((DEFAULT_MAX_ACTIVE_VUS, false)),
                _ => (DEFAULT_MAX_ACTIVE_VUS, false),
            };

        let retention_ttl = std::env::var("ATLASURI_RETENTION_TTL")
            .ok()
            .and_then(|s| parse_retention_ttl(&s).ok())
            .unwrap_or(Some(Duration::from_secs(30 * 86_400)));

        let retention_max_runs = std::env::var("ATLASURI_RETENTION_MAX_RUNS")
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .filter(|&v| v > 0);

        let retention_sweep_interval = std::env::var("ATLASURI_RETENTION_SWEEP_INTERVAL")
            .ok()
            .and_then(|s| parse_duration(&s))
            .filter(|d| !d.is_zero())
            .unwrap_or(Duration::from_secs(600));

        let live_stats_interval = LiveStatsInterval::from_env().unwrap_or_default();

        let (db_max_connections, db_max_connections_override) =
            match std::env::var("ATLASURI_DB_MAX_CONNECTIONS") {
                Ok(raw) if !raw.trim().is_empty() => raw
                    .trim()
                    .parse::<u32>()
                    .ok()
                    .filter(|&v| (1..=MAX_DB_MAX_CONNECTIONS_CAP).contains(&v))
                    .map(|v| (v, true))
                    .unwrap_or((DEFAULT_DB_MAX_CONNECTIONS, false)),
                _ => (DEFAULT_DB_MAX_CONNECTIONS, false),
            };

        Self {
            data_dir,
            health_check_interval_ms: 60_000,
            database_url,
            max_concurrent_runs,
            max_concurrent_runs_override,
            max_active_vus,
            max_active_vus_override,
            retention_ttl,
            retention_max_runs,
            retention_sweep_interval,
            live_stats_interval,
            db_max_connections,
            db_max_connections_override,
        }
    }
}

impl StorageConfig {
    /// Builds startup configuration and rejects invalid retention and telemetry settings.
    pub fn from_env_checked() -> Result<Self, String> {
        fn read(name: &str) -> Result<Option<String>, String> {
            match std::env::var(name) {
                Ok(value) => Ok(Some(value)),
                Err(std::env::VarError::NotPresent) => Ok(None),
                Err(std::env::VarError::NotUnicode(_)) => {
                    Err(format!("{name} must be valid UTF-8"))
                }
            }
        }
        let mut config = Self::default();
        if let Some(raw) = read("ATLASURI_RETENTION_TTL")? {
            config.retention_ttl = parse_retention_ttl(&raw)
                .map_err(|e| format!("invalid ATLASURI_RETENTION_TTL: {e}"))?;
        }
        if let Some(raw) = read("ATLASURI_RETENTION_MAX_RUNS")? {
            let value = raw.trim().parse::<usize>().map_err(|_| {
                format!(
                    "invalid ATLASURI_RETENTION_MAX_RUNS '{raw}': expected a nonnegative integer"
                )
            })?;
            config.retention_max_runs = (value != 0).then_some(value);
        }
        if let Some(raw) = read("ATLASURI_RETENTION_SWEEP_INTERVAL")? {
            config.retention_sweep_interval = parse_duration(&raw)
                .filter(|d| !d.is_zero())
                .ok_or_else(|| format!("invalid ATLASURI_RETENTION_SWEEP_INTERVAL '{raw}': expected a positive duration"))?;
        }
        config.live_stats_interval = LiveStatsInterval::from_env()
            .map_err(|e| format!("invalid ATLASURI_LIVE_STATS_INTERVAL: {e}"))?;
        Ok(config)
    }
    /// Strictly validates `ATLASURI_MAX_CONCURRENT_RUNS` and `ATLASURI_MAX_ACTIVE_VUS` at server startup.
    pub fn validate_startup_concurrency_env() -> Result<(), String> {
        if let Ok(raw) = std::env::var("ATLASURI_MAX_CONCURRENT_RUNS") {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                let val = trimmed.parse::<usize>().map_err(|_| {
                    format!(
                        "invalid ATLASURI_MAX_CONCURRENT_RUNS '{}': expected integer between 1 and {}",
                        raw, MAX_CONCURRENT_RUNS_CAP
                    )
                })?;
                validate_concurrency_limits(val, DEFAULT_MAX_ACTIVE_VUS)?;
            }
        }
        if let Ok(raw) = std::env::var("ATLASURI_MAX_ACTIVE_VUS") {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                let val = trimmed.parse::<u32>().map_err(|_| {
                    format!(
                        "invalid ATLASURI_MAX_ACTIVE_VUS '{}': expected integer between 1 and {}",
                        raw, MAX_ACTIVE_VUS_CAP
                    )
                })?;
                validate_concurrency_limits(DEFAULT_MAX_CONCURRENT_RUNS, val)?;
            }
        }
        Ok(())
    }

    /// Strictly validates `ATLASURI_DB_MAX_CONNECTIONS` at server startup.
    pub fn validate_startup_db_env() -> Result<(), String> {
        if let Ok(raw) = std::env::var("ATLASURI_DB_MAX_CONNECTIONS") {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                let val = trimmed.parse::<u32>().map_err(|_| {
                    format!(
                        "invalid ATLASURI_DB_MAX_CONNECTIONS '{}': expected integer between 1 and {}",
                        raw, MAX_DB_MAX_CONNECTIONS_CAP
                    )
                })?;
                validate_db_max_connections(val)
                    .map_err(|e| format!("invalid ATLASURI_DB_MAX_CONNECTIONS '{raw}': {e}"))?;
            }
        }
        Ok(())
    }

    #[must_use]
    pub fn sqlite_path(&self) -> PathBuf {
        self.data_dir.join("atlasuri.db")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_paths() {
        let config = StorageConfig::default();
        let sqlite = config.sqlite_path();

        assert!(sqlite.ends_with("atlasuri.db"));
        assert_eq!(config.max_concurrent_runs, 10);
        assert_eq!(config.max_active_vus, 500);
    }

    #[test]
    fn test_parse_duration_units() {
        assert_eq!(parse_duration("250ms"), Some(Duration::from_millis(250)));
        assert_eq!(parse_duration("5s"), Some(Duration::from_secs(5)));
        assert_eq!(parse_duration("2m"), Some(Duration::from_secs(120)));
        assert_eq!(parse_duration("1h"), Some(Duration::from_secs(3600)));
        assert_eq!(
            parse_duration("30d"),
            Some(Duration::from_secs(30 * 86_400))
        );
        assert_eq!(parse_duration(" 15s "), Some(Duration::from_secs(15)));
        assert_eq!(parse_duration("invalid"), None);
    }

    #[test]
    fn test_parse_retention_ttl_valid_zero_and_invalid() {
        assert_eq!(
            parse_retention_ttl("30d").unwrap(),
            Some(Duration::from_secs(30 * 86_400))
        );
        assert_eq!(
            parse_retention_ttl("72h").unwrap(),
            Some(Duration::from_secs(72 * 3600))
        );
        assert_eq!(parse_retention_ttl("0").unwrap(), None);
        assert_eq!(parse_retention_ttl(" 0d ").unwrap(), None);
        assert!(parse_retention_ttl("bogus").is_err());
        assert!(parse_retention_ttl("").is_err());
    }

    #[test]
    fn test_live_stats_interval_parse_valid_and_invalid() {
        assert_eq!(
            LiveStatsInterval::parse("1m").unwrap(),
            LiveStatsInterval::OneMinute
        );
        assert_eq!(
            LiveStatsInterval::parse(" 5m ").unwrap(),
            LiveStatsInterval::FiveMinutes
        );
        assert_eq!(
            LiveStatsInterval::parse("10m").unwrap(),
            LiveStatsInterval::TenMinutes
        );
        assert_eq!(
            LiveStatsInterval::OneMinute.as_duration(),
            Duration::from_secs(60)
        );
        assert_eq!(
            LiveStatsInterval::FiveMinutes.as_duration(),
            Duration::from_secs(300)
        );
        assert_eq!(
            LiveStatsInterval::TenMinutes.as_duration(),
            Duration::from_secs(600)
        );
        assert!(LiveStatsInterval::parse("2m").is_err());
        assert!(LiveStatsInterval::parse("30s").is_err());
        assert!(LiveStatsInterval::parse("0").is_err());
        assert!(LiveStatsInterval::parse("").is_err());
    }

    #[test]
    fn test_validate_db_max_connections_boundaries() {
        assert!(validate_db_max_connections(0).is_err());
        assert!(validate_db_max_connections(1).is_ok());
        assert!(validate_db_max_connections(DEFAULT_DB_MAX_CONNECTIONS).is_ok());
        assert!(validate_db_max_connections(MAX_DB_MAX_CONNECTIONS_CAP).is_ok());
        assert!(validate_db_max_connections(MAX_DB_MAX_CONNECTIONS_CAP + 1).is_err());
    }
}
