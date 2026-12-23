use anyhow::Result;
use opentelemetry::KeyValue;
use opentelemetry::propagation::Injector;
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_otlp::{SpanExporter, WithExportConfig};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::trace::TracerProvider;
use std::collections::HashMap;
use std::sync::{Once, OnceLock};
use std::time::Duration;

static RUSTLS_PROVIDER_INIT: Once = Once::new();

/// Installs the process-wide `rustls` `CryptoProvider` (`aws-lc-rs`) idempotently.
/// Prevents panics when multiple crates enable both `ring` and `aws-lc-rs` features.
pub fn ensure_rustls_crypto_provider() {
    RUSTLS_PROVIDER_INIT.call_once(|| {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    });
}
use tracing_opentelemetry::OpenTelemetrySpanExt;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::Layer as _;
use tracing_subscriber::fmt;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

/// Console log output format.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum LogFormat {
    Text,
    Json,
}

impl LogFormat {
    /// Parses a log format string (`"json"` or `"text"`), defaulting to `Text`.
    #[must_use]
    pub fn parse(raw: &str) -> Self {
        if raw.trim().eq_ignore_ascii_case("json") {
            Self::Json
        } else {
            Self::Text
        }
    }
}

/// Destination stream for formatted logs.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum LogWriter {
    Stdout,
    Stderr,
}

/// Configuration for process-wide tracing and OpenTelemetry initialization.
#[derive(Clone, Debug)]
pub struct TelemetryConfig {
    pub service_name: String,
    pub log_format: LogFormat,
    pub writer: LogWriter,
    pub otlp_endpoint: Option<String>,
    pub tokio_console: bool,
}

fn env_flag_truthy(var: &str) -> bool {
    std::env::var(var)
        .ok()
        .is_some_and(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
}

impl Default for TelemetryConfig {
    fn default() -> Self {
        let tokio_console = env_flag_truthy("ATLASURI_TOKIO_CONSOLE")
            || std::env::var("TOKIO_CONSOLE_BIND")
                .ok()
                .is_some_and(|s| !s.trim().is_empty());
        Self {
            service_name: std::env::var("OTEL_SERVICE_NAME")
                .ok()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| "atlasuri".to_string()),
            log_format: std::env::var("ATLASURI_LOG_FORMAT")
                .ok()
                .map(|s| LogFormat::parse(&s))
                .unwrap_or(LogFormat::Text),
            writer: LogWriter::Stdout,
            otlp_endpoint: std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT")
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty()),
            tokio_console,
        }
    }
}

/// RAII guard that flushes and shuts down the OpenTelemetry `TracerProvider` on drop
/// without blocking the async runtime if the OTLP collector is offline.
pub struct TelemetryGuard {
    provider: Option<TracerProvider>,
}

impl Drop for TelemetryGuard {
    fn drop(&mut self) {
        if let Some(provider) = self.provider.take() {
            let (tx, rx) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                let _ = provider.shutdown();
                let _ = tx.send(());
            });
            let _ = rx.recv_timeout(Duration::from_millis(500));
        }
    }
}

fn default_env_filter() -> EnvFilter {
    EnvFilter::try_from_default_env().unwrap_or_else(|_| {
        EnvFilter::new("info,hyper=warn,tonic=warn,h2=warn,reqwest=warn,scylla=warn,rdkafka=warn")
    })
}

fn build_tracer_provider(
    service_name: &str,
    otlp_endpoint: Option<&str>,
) -> (TracerProvider, Option<String>) {
    let resource = Resource::new(vec![
        KeyValue::new("service.name", service_name.to_string()),
        KeyValue::new("service.version", env!("CARGO_PKG_VERSION")),
    ]);

    if let Some(endpoint) = otlp_endpoint.map(str::trim).filter(|s| !s.is_empty()) {
        match SpanExporter::builder()
            .with_tonic()
            .with_endpoint(endpoint.to_string())
            .with_timeout(Duration::from_secs(3))
            .build()
        {
            Ok(exporter) => {
                let provider = TracerProvider::builder()
                    .with_resource(resource)
                    .with_batch_exporter(exporter, opentelemetry_sdk::runtime::Tokio)
                    .build();
                return (provider, None);
            }
            Err(err) => {
                let fallback = TracerProvider::builder().with_resource(resource).build();
                return (
                    fallback,
                    Some(format!(
                        "Failed to initialize OTLP span exporter for '{endpoint}': {err}; continuing with local spans only"
                    )),
                );
            }
        }
    }

    let provider = TracerProvider::builder().with_resource(resource).build();
    (provider, None)
}

/// Initializes the global `tracing` subscriber and OpenTelemetry W3C propagator.
///
/// Must be called only once from binary entrypoints (`obs-library-facade`).
/// If the OTLP endpoint is unreachable or invalid, initialization degrades gracefully
/// to local spans and never fails the caller.
pub fn init_telemetry(config: TelemetryConfig) -> Result<TelemetryGuard> {
    ensure_rustls_crypto_provider();
    opentelemetry::global::set_text_map_propagator(TraceContextPropagator::new());

    let (provider, init_warning) =
        build_tracer_provider(&config.service_name, config.otlp_endpoint.as_deref());
    let tracer = provider.tracer("atlasuri");
    let otel_layer = tracing_opentelemetry::layer()
        .with_tracer(tracer)
        .with_filter(default_env_filter());
    let sqlx_layer = hotpath::sqlx_tracing_layer();

    #[cfg(all(feature = "tokio-console", tokio_unstable))]
    let console_layer = config.tokio_console.then(|| {
        console_subscriber::ConsoleLayer::builder()
            .with_default_env()
            .spawn()
    });

    #[cfg(not(all(feature = "tokio-console", tokio_unstable)))]
    let console_layer: Option<tracing_subscriber::layer::Identity> = None;

    match (config.log_format, config.writer) {
        (LogFormat::Json, LogWriter::Stderr) => {
            let fmt_layer = fmt::layer()
                .json()
                .with_ansi(false)
                .with_writer(std::io::stderr)
                .with_filter(default_env_filter());
            let _ = tracing_subscriber::registry()
                .with(console_layer)
                .with(sqlx_layer)
                .with(otel_layer)
                .with(fmt_layer)
                .try_init();
        }
        (LogFormat::Json, LogWriter::Stdout) => {
            let fmt_layer = fmt::layer()
                .json()
                .with_ansi(false)
                .with_filter(default_env_filter());
            let _ = tracing_subscriber::registry()
                .with(console_layer)
                .with(sqlx_layer)
                .with(otel_layer)
                .with(fmt_layer)
                .try_init();
        }
        (LogFormat::Text, LogWriter::Stderr) => {
            let fmt_layer = fmt::layer()
                .with_ansi(false)
                .with_writer(std::io::stderr)
                .with_filter(default_env_filter());
            let _ = tracing_subscriber::registry()
                .with(console_layer)
                .with(sqlx_layer)
                .with(otel_layer)
                .with(fmt_layer)
                .try_init();
        }
        (LogFormat::Text, LogWriter::Stdout) => {
            let fmt_layer = fmt::layer().with_filter(default_env_filter());
            let _ = tracing_subscriber::registry()
                .with(console_layer)
                .with(sqlx_layer)
                .with(otel_layer)
                .with(fmt_layer)
                .try_init();
        }
    }

    #[cfg(all(feature = "tokio-console", not(tokio_unstable)))]
    if config.tokio_console {
        tracing::warn!(
            "tokio-console requested but binary was built without RUSTFLAGS=\"--cfg tokio_unstable\"; console-subscriber disabled"
        );
    }

    #[cfg(not(feature = "tokio-console"))]
    if config.tokio_console {
        tracing::warn!(
            "tokio-console requested but binary was built without '--features tokio-console' and RUSTFLAGS=\"--cfg tokio_unstable\""
        );
    }

    if let Some(msg) = init_warning {
        tracing::warn!(reason = %msg, "OTLP exporter degraded");
    }

    Ok(TelemetryGuard {
        provider: Some(provider),
    })
}

/// Idempotent subscriber setup for integration tests that verify W3C `traceparent` propagation.
pub fn init_test_telemetry() {
    ensure_rustls_crypto_provider();
    static TEST_PROVIDER: OnceLock<TracerProvider> = OnceLock::new();
    let provider = TEST_PROVIDER.get_or_init(|| {
        opentelemetry::global::set_text_map_propagator(TraceContextPropagator::new());
        let (p, _) = build_tracer_provider("atlasuri-test", None);
        p
    });
    let tracer = provider.tracer("atlasuri-test");
    let otel_layer = tracing_opentelemetry::layer().with_tracer(tracer);
    // The test span must stay enabled even when the invoking shell sets RUST_LOG=warn.
    let test_filter =
        EnvFilter::new("debug,hyper=warn,tonic=warn,h2=warn,reqwest=warn,scylla=warn,rdkafka=warn");
    let _ = tracing_subscriber::registry()
        .with(test_filter)
        .with(otel_layer)
        .try_init();
}

struct HeaderMapInjector<'a>(&'a mut HashMap<String, String>);

impl Injector for HeaderMapInjector<'_> {
    fn set(&mut self, key: &str, value: String) {
        self.0.insert(key.to_string(), value);
    }
}

/// Extracts W3C `traceparent` / `tracestate` headers from the active `tracing::Span`.
#[must_use]
pub fn current_trace_headers() -> HashMap<String, String> {
    let mut out = HashMap::new();
    let cx = tracing::Span::current().context();
    opentelemetry::global::get_text_map_propagator(|propagator| {
        propagator.inject_context(&cx, &mut HeaderMapInjector(&mut out));
    });
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use tracing::Instrument;

    #[test]
    fn test_log_format_parsing() {
        assert_eq!(LogFormat::parse("json"), LogFormat::Json);
        assert_eq!(LogFormat::parse("JSON"), LogFormat::Json);
        assert_eq!(LogFormat::parse("text"), LogFormat::Text);
        assert_eq!(LogFormat::parse("unknown"), LogFormat::Text);
    }

    #[tokio::test]
    async fn test_w3c_traceparent_injection_and_offline_otlp_degrades_gracefully() {
        init_test_telemetry();

        let span = tracing::info_span!("test_span", run_id = "run-123");
        let headers = async move { current_trace_headers() }
            .instrument(span)
            .await;

        let tp = headers
            .get("traceparent")
            .expect("traceparent header should be injected inside active OTel span");
        let parts: Vec<&str> = tp.split('-').collect();
        assert_eq!(parts.len(), 4);
        assert_eq!(parts[0], "00");
        assert_eq!(parts[1].len(), 32);
        assert_eq!(parts[2].len(), 16);

        // Unreachable OTLP collector must not fail or hang initialization/shutdown
        let guard = init_telemetry(TelemetryConfig {
            service_name: "atlasuri-offline-test".to_string(),
            log_format: LogFormat::Json,
            writer: LogWriter::Stderr,
            otlp_endpoint: Some("http://127.0.0.1:4399".to_string()),
            tokio_console: false,
        })
        .expect("offline OTLP must degrade gracefully");
        drop(guard);
    }
}
