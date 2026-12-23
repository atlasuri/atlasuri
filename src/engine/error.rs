//! Unified typed error taxonomy for protocol executors, pooling, and retry classification.

use crate::engine::circuit_breaker::FailureClass;
use std::time::Duration;
use thiserror::Error;

/// Canonical error classification across all protocol executors and pooling layers.
///
/// Each variant formats with its underlying `message` verbatim so existing error strings,
/// strict-mode prefixes, and diagnostic assertions remain backwards-compatible while
/// giving retry loops, circuit breakers, and telemetry exact machine-readable semantics.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ConnectorError {
    /// Transient network, DNS, socket reset, broker outage, or pool-acquire failure.
    #[error("{message}")]
    Transport {
        protocol: &'static str,
        message: String,
        #[source]
        source: Option<anyhow::Error>,
    },

    /// Operation exceeded its configured timeout or step deadline.
    #[error("{message}")]
    Timeout {
        protocol: &'static str,
        elapsed: Option<Duration>,
        message: String,
    },

    /// Backend throttling or producer backpressure (e.g., HTTP 429, gRPC RESOURCE_EXHAUSTED, Kafka QueueFull).
    #[error("{message}")]
    RateLimited {
        protocol: &'static str,
        retry_after: Option<Duration>,
        message: String,
    },

    /// Authentication or authorization failure; `refreshable` signals OAuth/STS retry eligibility.
    #[error("{message}")]
    Auth {
        protocol: &'static str,
        refreshable: bool,
        message: String,
    },

    /// Fatal TLS handshake, certificate validation, or mTLS configuration failure.
    #[error("{message}")]
    Tls {
        protocol: &'static str,
        message: String,
    },

    /// Invalid DSL, unsupported method/operation, unresolved strict variable, or malformed schema/payload.
    #[error("{message}")]
    Config { message: String },

    /// Backend returned a non-retryable protocol or query error.
    #[error("{message}")]
    Protocol {
        protocol: &'static str,
        code: Option<u16>,
        message: String,
    },

    /// Script execution or business assertion failure (never retried as transport).
    #[error("{message}")]
    Business { message: String },

    /// Run or step was cancelled before completion.
    #[error("{message}")]
    Cancelled { message: String },
}

impl ConnectorError {
    /// Creates a transient transport error.
    #[must_use]
    pub fn transport(
        protocol: &'static str,
        message: impl Into<String>,
        source: Option<anyhow::Error>,
    ) -> Self {
        Self::Transport {
            protocol,
            message: message.into(),
            source,
        }
    }

    /// Creates a timeout error.
    #[must_use]
    pub fn timeout(
        protocol: &'static str,
        elapsed: Option<Duration>,
        message: impl Into<String>,
    ) -> Self {
        Self::Timeout {
            protocol,
            elapsed,
            message: message.into(),
        }
    }

    /// Creates a rate-limited / backpressure error.
    #[must_use]
    pub fn rate_limited(
        protocol: &'static str,
        retry_after: Option<Duration>,
        message: impl Into<String>,
    ) -> Self {
        Self::RateLimited {
            protocol,
            retry_after,
            message: message.into(),
        }
    }

    /// Creates an auth error.
    #[must_use]
    pub fn auth(protocol: &'static str, refreshable: bool, message: impl Into<String>) -> Self {
        Self::Auth {
            protocol,
            refreshable,
            message: message.into(),
        }
    }

    /// Creates a fatal TLS error.
    #[must_use]
    pub fn tls(protocol: &'static str, message: impl Into<String>) -> Self {
        Self::Tls {
            protocol,
            message: message.into(),
        }
    }

    /// Creates a fatal configuration or schema error.
    #[must_use]
    pub fn config(message: impl Into<String>) -> Self {
        Self::Config {
            message: message.into(),
        }
    }

    /// Creates a non-retryable protocol or query error.
    #[must_use]
    pub fn protocol(protocol: &'static str, code: Option<u16>, message: impl Into<String>) -> Self {
        Self::Protocol {
            protocol,
            code,
            message: message.into(),
        }
    }

    /// Creates a business/script error.
    #[must_use]
    pub fn business(message: impl Into<String>) -> Self {
        Self::Business {
            message: message.into(),
        }
    }

    /// Creates a cancellation error.
    #[must_use]
    pub fn cancelled(message: impl Into<String>) -> Self {
        Self::Cancelled {
            message: message.into(),
        }
    }

    /// Returns the server-suggested retry delay when rate limited (e.g., Cosmos `x-ms-retry-after-ms`).
    #[must_use]
    pub const fn retry_after(&self) -> Option<Duration> {
        match self {
            Self::RateLimited { retry_after, .. } => *retry_after,
            _ => None,
        }
    }

    /// Returns true if this error is eligible for automatic retry when permitted by `retry.retry_on`.
    #[must_use]
    pub const fn is_retryable(&self) -> bool {
        matches!(
            self,
            Self::Transport { .. }
                | Self::Timeout { .. }
                | Self::RateLimited { .. }
                | Self::Auth {
                    refreshable: true,
                    ..
                }
        )
    }

    /// Maps the error deterministically to [`FailureClass`] for circuit-breaker and telemetry accounting.
    #[must_use]
    pub const fn failure_class(&self) -> FailureClass {
        match self {
            Self::Transport { .. } | Self::Timeout { .. } | Self::RateLimited { .. } => {
                FailureClass::System
            }
            Self::Auth { .. }
            | Self::Tls { .. }
            | Self::Config { .. }
            | Self::Protocol { .. }
            | Self::Business { .. }
            | Self::Cancelled { .. } => FailureClass::Business,
        }
    }

    /// Stable machine-readable category stored on `StepResult.error_kind` and `FailureDetail.error_kind`.
    #[must_use]
    pub const fn kind_label(&self) -> &'static str {
        match self {
            Self::Transport { .. } => "transport",
            Self::Timeout { .. } => "timeout",
            Self::RateLimited { .. } => "rate_limited",
            Self::Auth { .. } => "auth",
            Self::Tls { .. } => "tls",
            Self::Config { .. } => "config",
            Self::Protocol { .. } => "protocol",
            Self::Business { .. } => "business",
            Self::Cancelled { .. } => "cancelled",
        }
    }
}

/// Canonical result alias returned by [`crate::engine::protocol::ProtocolExecutor`] implementations.
pub type ConnectorResult<T> = std::result::Result<T, ConnectorError>;

/// Classifies a `reqwest::Error` into a typed [`ConnectorError`].
#[must_use]
pub fn classify_reqwest_error(err: reqwest::Error) -> ConnectorError {
    let message = err.to_string();
    if err.is_timeout() {
        return ConnectorError::timeout("http", None, message);
    }
    if err.is_builder() {
        return ConnectorError::config(message);
    }
    let lower = format!("{err:#}").to_ascii_lowercase();
    if is_tls_error_text(&lower) {
        return ConnectorError::tls("http", message);
    }
    ConnectorError::transport("http", message, Some(anyhow::Error::new(err)))
}

/// Classifies a `sqlx::Error` into a typed [`ConnectorError`].
#[must_use]
pub fn classify_sqlx_error(err: sqlx::Error) -> ConnectorError {
    let message = err.to_string();
    match &err {
        sqlx::Error::PoolTimedOut => ConnectorError::timeout("postgres", None, message),
        sqlx::Error::Io(_) | sqlx::Error::PoolClosed => {
            ConnectorError::transport("postgres", message, Some(anyhow::Error::new(err)))
        }
        sqlx::Error::Tls(_) => ConnectorError::tls("postgres", message),
        sqlx::Error::Configuration(_) => ConnectorError::config(message),
        sqlx::Error::Database(db_err) => match db_err.code().as_deref() {
            Some(c)
                if c.starts_with("08")
                    || c.starts_with("53")
                    || matches!(c, "57P01" | "57P02" | "57P03" | "40001" | "40P01") =>
            {
                ConnectorError::transport("postgres", message, Some(anyhow::Error::new(err)))
            }
            Some(c) if c.starts_with("28") => ConnectorError::auth("postgres", false, message),
            _ => ConnectorError::protocol("postgres", None, message),
        },
        _ => ConnectorError::protocol("postgres", None, message),
    }
}

/// Classifies an `rdkafka::error::KafkaError` into a typed [`ConnectorError`].
#[must_use]
pub fn classify_rdkafka_error(err: rdkafka::error::KafkaError, message: String) -> ConnectorError {
    use rdkafka::types::RDKafkaErrorCode;
    match err.rdkafka_error_code() {
        Some(RDKafkaErrorCode::QueueFull) => ConnectorError::rate_limited("kafka", None, message),
        Some(
            RDKafkaErrorCode::MessageTimedOut
            | RDKafkaErrorCode::RequestTimedOut
            | RDKafkaErrorCode::OperationTimedOut,
        ) => ConnectorError::timeout("kafka", None, message),
        Some(RDKafkaErrorCode::Authentication | RDKafkaErrorCode::SaslAuthenticationFailed) => {
            ConnectorError::auth("kafka", true, message)
        }
        Some(RDKafkaErrorCode::SSL) => ConnectorError::tls("kafka", message),
        Some(RDKafkaErrorCode::InvalidArgument | RDKafkaErrorCode::InvalidConfig) => {
            ConnectorError::config(message)
        }
        Some(RDKafkaErrorCode::MessageSizeTooLarge) => {
            ConnectorError::protocol("kafka", None, message)
        }
        _ => ConnectorError::transport("kafka", message, Some(anyhow::Error::new(err))),
    }
}

/// Classifies a `scylla::transport::errors::QueryError` into a typed [`ConnectorError`].
#[must_use]
pub fn classify_scylla_error(err: scylla::transport::errors::QueryError) -> ConnectorError {
    use scylla::transport::errors::{DbError, QueryError};
    let message = err.to_string();
    match &err {
        QueryError::TimeoutError | QueryError::RequestTimeout(_) => {
            ConnectorError::timeout("cassandra", None, message)
        }
        QueryError::DbError(DbError::Overloaded | DbError::RateLimitReached { .. }, _) => {
            ConnectorError::rate_limited("cassandra", None, message)
        }
        QueryError::DbError(
            DbError::Unavailable { .. }
            | DbError::IsBootstrapping
            | DbError::WriteTimeout { .. }
            | DbError::ReadTimeout { .. }
            | DbError::ServerError,
            _,
        ) => ConnectorError::transport("cassandra", message, Some(anyhow::Error::new(err))),
        QueryError::DbError(DbError::AuthenticationError | DbError::Unauthorized, _) => {
            ConnectorError::auth("cassandra", false, message)
        }
        QueryError::BadQuery(_)
        | QueryError::DbError(
            DbError::SyntaxError
            | DbError::Invalid
            | DbError::AlreadyExists { .. }
            | DbError::ConfigError,
            _,
        ) => ConnectorError::protocol("cassandra", None, message),
        QueryError::IoError(_)
        | QueryError::TooManyOrphanedStreamIds(_)
        | QueryError::UnableToAllocStreamId => {
            ConnectorError::transport("cassandra", message, Some(anyhow::Error::new(err)))
        }
        _ => ConnectorError::protocol("cassandra", None, message),
    }
}

/// Classifies an untyped error convertible into `anyhow::Error` into a typed [`ConnectorError`].
///
/// If the error already wraps a [`ConnectorError`], it is returned unchanged.
#[must_use]
pub fn classify_anyhow_error(
    protocol: &'static str,
    err: impl Into<anyhow::Error>,
) -> ConnectorError {
    let err: anyhow::Error = err.into();
    let err = match err.downcast::<ConnectorError>() {
        Ok(ce) => return ce,
        Err(other) => other,
    };
    let err = match err.downcast::<sqlx::Error>() {
        Ok(sqlx_err) => return classify_sqlx_error(sqlx_err),
        Err(other) => other,
    };
    let err = match err.downcast::<scylla::transport::errors::QueryError>() {
        Ok(cql_err) => return classify_scylla_error(cql_err),
        Err(other) => other,
    };
    let message = err.to_string();
    let lower = format!("{err:#}").to_ascii_lowercase();

    if message.starts_with("Unresolved variable(s) in strict mode:") {
        return ConnectorError::config(message);
    }
    if lower.contains("timed out") || lower.contains("timeout") {
        return ConnectorError::timeout(protocol, None, message);
    }
    if is_tls_error_text(&lower) {
        return ConnectorError::tls(protocol, message);
    }
    if lower.contains("profile")
        && (lower.contains("not found") || lower.contains("missing") || lower.contains("invalid"))
    {
        return ConnectorError::config(message);
    }
    if lower.contains("authentication failed") || lower.contains("bad credentials") {
        return ConnectorError::auth(protocol, false, message);
    }
    if lower.contains("oauth")
        || lower.contains("unauthorized")
        || lower.contains("401")
        || lower.contains("token refresh failed")
    {
        return ConnectorError::auth(protocol, true, message);
    }
    if lower.contains("invalid url")
        || lower.contains("missing ")
        || lower.contains("requires ")
        || lower.contains("unknown ")
    {
        return ConnectorError::config(message);
    }
    ConnectorError::transport(protocol, message, Some(err))
}

fn is_tls_error_text(lower: &str) -> bool {
    lower.contains("tls")
        || lower.contains("certificate")
        || lower.contains("handshake")
        || lower.contains("webpki")
        || lower.contains("rustls")
        || lower.contains("unknownissuer")
        || lower.contains("invalidcertificate")
        || lower.contains("x509")
        || lower.contains("pem")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_connector_error_retryability_and_failure_class() {
        let cases = [
            (
                ConnectorError::transport("http", "conn reset", None),
                true,
                FailureClass::System,
                "transport",
            ),
            (
                ConnectorError::timeout("http", Some(Duration::from_secs(5)), "timed out"),
                true,
                FailureClass::System,
                "timeout",
            ),
            (
                ConnectorError::rate_limited("kafka", None, "queue full"),
                true,
                FailureClass::System,
                "rate_limited",
            ),
            (
                ConnectorError::auth("http", true, "token expired"),
                true,
                FailureClass::Business,
                "auth",
            ),
            (
                ConnectorError::auth("postgres", false, "bad password"),
                false,
                FailureClass::Business,
                "auth",
            ),
            (
                ConnectorError::tls("grpc", "bad cert"),
                false,
                FailureClass::Business,
                "tls",
            ),
            (
                ConnectorError::config("bad method"),
                false,
                FailureClass::Business,
                "config",
            ),
            (
                ConnectorError::protocol("postgres", None, "syntax error"),
                false,
                FailureClass::Business,
                "protocol",
            ),
            (
                ConnectorError::business("Script error: boom"),
                false,
                FailureClass::Business,
                "business",
            ),
            (
                ConnectorError::cancelled("observe cancelled"),
                false,
                FailureClass::Business,
                "cancelled",
            ),
        ];

        for (err, expected_retryable, expected_class, expected_kind) in cases {
            assert_eq!(
                err.is_retryable(),
                expected_retryable,
                "kind={expected_kind}"
            );
            assert_eq!(err.failure_class(), expected_class, "kind={expected_kind}");
            assert_eq!(err.kind_label(), expected_kind);
        }
    }

    #[test]
    fn test_connector_error_display_preserves_message() {
        let msg = "Script error: division by zero";
        let err = ConnectorError::business(msg);
        assert_eq!(err.to_string(), msg);

        let strict = "Unresolved variable(s) in strict mode: ${foo}";
        assert_eq!(ConnectorError::config(strict).to_string(), strict);
    }

    #[test]
    fn test_classify_anyhow_error_downcasts_and_categorizes() {
        let wrapped = anyhow::Error::new(ConnectorError::config("already typed"));
        let res = classify_anyhow_error("http", wrapped);
        assert_eq!(res.kind_label(), "config");
        assert!(!res.is_retryable());

        let timeout = classify_anyhow_error("grpc", anyhow::anyhow!("connection timed out"));
        assert_eq!(timeout.kind_label(), "timeout");
        assert_eq!(timeout.failure_class(), FailureClass::System);

        let tls = classify_anyhow_error("ldap", anyhow::anyhow!("invalid peer certificate"));
        assert_eq!(tls.kind_label(), "tls");
        assert!(!tls.is_retryable());

        let auth = classify_anyhow_error("kafka", anyhow::anyhow!("Kafka token refresh failed"));
        assert_eq!(auth.kind_label(), "auth");
        assert!(auth.is_retryable());
        assert_eq!(auth.failure_class(), FailureClass::Business);

        let prof =
            classify_anyhow_error("http", anyhow::anyhow!("Connection profile 'x' not found"));
        assert_eq!(prof.kind_label(), "config");
        assert!(!prof.is_retryable());

        let other = classify_anyhow_error("http", anyhow::anyhow!("connection refused"));
        assert_eq!(other.kind_label(), "transport");
        assert!(other.is_retryable());
        assert_eq!(other.failure_class(), FailureClass::System);
    }

    #[test]
    fn test_classify_sqlx_error_variants() {
        assert_eq!(
            classify_sqlx_error(sqlx::Error::PoolTimedOut).kind_label(),
            "timeout"
        );
        assert_eq!(
            classify_sqlx_error(sqlx::Error::PoolClosed).kind_label(),
            "transport"
        );
        assert_eq!(
            classify_sqlx_error(sqlx::Error::Configuration("bad dsn".into())).kind_label(),
            "config"
        );
        assert_eq!(
            classify_sqlx_error(sqlx::Error::Tls("bad tls".into())).kind_label(),
            "tls"
        );
    }

    #[test]
    fn test_classify_rdkafka_error_variants() {
        use rdkafka::error::KafkaError;
        use rdkafka::types::RDKafkaErrorCode;

        let qf = classify_rdkafka_error(
            KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull),
            "queue full".into(),
        );
        assert_eq!(qf.kind_label(), "rate_limited");
        assert!(qf.is_retryable());
        assert_eq!(qf.failure_class(), FailureClass::System);

        let to = classify_rdkafka_error(
            KafkaError::MessageProduction(RDKafkaErrorCode::MessageTimedOut),
            "timed out".into(),
        );
        assert_eq!(to.kind_label(), "timeout");

        let auth = classify_rdkafka_error(
            KafkaError::Global(RDKafkaErrorCode::Authentication),
            "auth failed".into(),
        );
        assert_eq!(auth.kind_label(), "auth");
        assert!(auth.is_retryable());

        let ssl = classify_rdkafka_error(
            KafkaError::Global(RDKafkaErrorCode::SSL),
            "ssl error".into(),
        );
        assert_eq!(ssl.kind_label(), "tls");
        assert!(!ssl.is_retryable());
    }
}
