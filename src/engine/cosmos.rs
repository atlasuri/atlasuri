//! Pure-Rust Azure Cosmos DB NoSQL connector (`azure_data_cosmos`).
//!
//! Supports pooled `CosmosClient` instances keyed by `(endpoint, database, auth, tls, routing)`,
//! master-key / connection-string / Azure Entra ID authentication, local Cosmos DB Emulator TLS,
//! disabled SDK-internal 429 retries (so Atlasuri `retry:` honors `x-ms-retry-after-ms`),
//! full CRUD + `patch_item` + `transactional_batch` + parameterized `query_items`,
//! uniform `{ row_count, rows_affected?, rows, ... }` responses, `noop` mode,
//! and bounded streaming into `MappedDataSource` temp files.

use crate::dsl::dsl_parser::{
    CosmosBatchOp, CosmosDefaults, CosmosPatchOp, CosmosStepConfig, Step,
};
use crate::engine::connector_common::{PoolKey, TlsFingerprint, fingerprint};
use crate::engine::context::VuContext;
use crate::engine::error::{ConnectorError, ConnectorResult};
use crate::engine::pool::PoolManager;
use crate::engine::protocol::{ProtocolExecutor, ProtocolResponse};
use crate::profiles::oauth::build_azure_entra_credential;
use crate::profiles::{AuthProfile, ConnectionProtocol, SecretString};
use anyhow::anyhow;
use async_trait::async_trait;
use azure_core::credentials::Secret;
use azure_data_cosmos::clients::{ContainerClient, CosmosClient};
use azure_data_cosmos::feed::{ContinuationToken, FeedScope};
use azure_data_cosmos::models::{
    CosmosNumber, PartitionKey, PartitionKeyValue, PatchInstructions, PatchOperation,
    ResponseHeaders, TransactionalBatch,
};
use azure_data_cosmos::options::{
    BatchDeleteOptions, BatchOptions, BatchReadOptions, BatchReplaceOptions, BatchUpsertOptions,
    ConnectionPoolOptions, ContentResponseOnWrite, ItemReadOptions, ItemWriteOptions,
    MaxItemCountHint, OperationOptions, OperationOptionsBuilder, PatchItemOptions, PatchStrategy,
    Precondition, QueryOptions, Region, RoutingStrategy, ServerCertificateValidation, SessionToken,
    ThrottlingRetryOptions, ThrottlingRetryOptionsBuilder,
};
use azure_data_cosmos::{AccountEndpoint, AccountReference, CosmosError, CosmosRuntime, Query};
use futures_util::TryStreamExt;
use serde_json::{Map, Value, json};
use std::collections::HashMap;
use std::io::Write;
use std::num::{NonZeroU8, NonZeroU32};
use std::sync::Arc;
use std::time::{Duration, Instant};

const PROTOCOL_NAME: &str = "cosmos";
pub const DEFAULT_MAX_BYTES: u64 = 10 * 1024 * 1024; // 10 MiB
pub const MAX_ALLOWED_BYTES: u64 = 1024 * 1024 * 1024; // 1 GiB

/// Returns true when the configured endpoint selects local non-failing no-op mode.
#[must_use]
pub fn is_noop_endpoint(endpoint: &str) -> bool {
    let trimmed = endpoint.trim().trim_end_matches('/').to_ascii_lowercase();
    matches!(
        trimmed.as_str(),
        "noop" | "cosmos://noop" | "cosmos_nosql://noop" | "https://noop" | "http://noop"
    )
}

/// Parsed Cosmos DB account connection string (`AccountEndpoint=...;AccountKey=...`).
#[derive(Clone)]
pub struct ParsedConnectionString {
    pub endpoint: String,
    pub account_key: SecretString,
    pub database: Option<String>,
    pub container: Option<String>,
}

impl std::fmt::Debug for ParsedConnectionString {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ParsedConnectionString")
            .field("endpoint", &self.endpoint)
            .field("account_key", &"[REDACTED]")
            .field("database", &self.database)
            .field("container", &self.container)
            .finish()
    }
}

/// Parses an Azure Cosmos DB connection string without echoing secrets in error messages.
pub fn parse_connection_string(raw: &str) -> Result<ParsedConnectionString, ConnectorError> {
    let mut endpoint = None;
    let mut key = None;
    let mut database = None;
    let mut container = None;
    for part in raw.split(';') {
        let trimmed = part.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Some((k, v)) = trimmed.split_once('=') else {
            return Err(ConnectorError::config(
                "invalid Cosmos DB connection string segment (expected Key=Value)",
            ));
        };
        match k.trim().to_ascii_lowercase().as_str() {
            "accountendpoint" => endpoint = Some(v.trim().to_string()),
            "accountkey" => key = Some(v.trim().to_string()),
            "database" => database = Some(v.trim().to_string()),
            "container" => container = Some(v.trim().to_string()),
            _ => {}
        }
    }
    let endpoint = endpoint.filter(|s| !s.is_empty()).ok_or_else(|| {
        ConnectorError::config("Cosmos DB connection string missing AccountEndpoint")
    })?;
    let account_key = key
        .filter(|s| !s.is_empty())
        .ok_or_else(|| ConnectorError::config("Cosmos DB connection string missing AccountKey"))?;
    Ok(ParsedConnectionString {
        endpoint,
        account_key: SecretString::new(account_key),
        database: database.filter(|s| !s.is_empty()),
        container: container.filter(|s| !s.is_empty()),
    })
}

/// Resolved credential mode for building an `AccountReference`.
#[derive(Clone)]
pub enum CosmosAuth {
    MasterKey(SecretString),
    Entra {
        auth: Box<AuthProfile>,
        cache_tag: String,
    },
}

impl std::fmt::Debug for CosmosAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::MasterKey(_) => f.write_str("MasterKey([REDACTED])"),
            Self::Entra { cache_tag, .. } => f
                .debug_struct("Entra")
                .field("cache_tag", cache_tag)
                .finish(),
        }
    }
}

/// Resolved connection configuration ready for pooled `CosmosClient` initialization.
#[derive(Clone, Debug)]
pub struct CosmosClientConfig {
    pub endpoint: String,
    pub database: String,
    pub container: Option<String>,
    pub auth: CosmosAuth,
    pub region: Option<String>,
    pub preferred_regions: Option<Vec<String>>,
    pub allow_emulator_tls: bool,
    pub tls_fingerprint: Option<TlsFingerprint>,
    pub default_max_rows: Option<usize>,
    pub default_max_bytes: u64,
    pub default_content_response_on_write: bool,
}

fn remember_secret(ctx: &mut VuContext, secret: &str) {
    let trimmed = secret.trim();
    if !trimmed.is_empty() && !ctx.secret_values.iter().any(|s| s == trimmed) {
        ctx.secret_values.push(trimmed.to_string());
    }
}

fn try_interp(ctx: &VuContext, raw: &str) -> ConnectorResult<String> {
    ctx.try_interpolate(raw)
        .map_err(|e| ConnectorError::config(e.to_string()))
}

impl CosmosClientConfig {
    /// Opens a Cosmos DB client configuration for a scenario step.
    pub async fn open_for_step(step: &Step, ctx: &mut VuContext) -> ConnectorResult<Self> {
        let mut secrets_to_register: Vec<String> = Vec::new();
        let (cfg, new_secrets) = {
            let pm = ctx.pools();
            let profiles = pm
                .resolve_step_profiles(step, &ctx.profile_defaults)
                .map_err(|e| {
                    ConnectorError::config(format!("failed to resolve Cosmos profiles: {e}"))
                })?;

            let conn_spec = profiles.connection.as_ref().map(|c| &c.spec);
            if let Some(conn) = conn_spec
                && conn.protocol != ConnectionProtocol::Cosmos
            {
                return Err(ConnectorError::config(format!(
                    "connection profile uses protocol '{}', expected 'cosmos'",
                    conn.protocol.as_str()
                )));
            }

            let step_cfg = step.cosmos.as_ref();
            let defaults = ctx.cosmos_defaults.clone();

            // Check connection string precedence: defaults < connection profile
            let raw_conn_str = conn_spec
                .and_then(|c| c.kafka.connection_string.as_deref())
                .or_else(|| {
                    defaults
                        .as_ref()
                        .and_then(|d| d.connection_string.as_deref())
                });

            let parsed_cs = if let Some(raw) = raw_conn_str {
                let interpolated = try_interp(ctx, raw)?;
                let resolved = pm.resolver.resolve_str(&interpolated).await.map_err(|e| {
                    ConnectorError::config(format!(
                        "failed to resolve Cosmos connection string: {e}"
                    ))
                })?;
                let parsed = parse_connection_string(&resolved)?;
                secrets_to_register.push(parsed.account_key.expose_secret().to_string());
                Some(parsed)
            } else {
                None
            };

            let raw_endpoint = step
                .endpoint
                .as_deref()
                .or_else(|| conn_spec.and_then(|c| c.endpoint.as_deref()))
                .or_else(|| defaults.as_ref().and_then(|d| d.endpoint.as_deref()))
                .or_else(|| parsed_cs.as_ref().map(|c| c.endpoint.as_str()))
                .ok_or_else(|| {
                    ConnectorError::config(
                        "Cosmos DB step requires 'endpoint', 'connection', or 'connection_string'",
                    )
                })?;
            let endpoint = pm
                .resolver
                .resolve_str(&try_interp(ctx, raw_endpoint)?)
                .await
                .map_err(|e| {
                    ConnectorError::config(format!("failed to resolve Cosmos endpoint: {e}"))
                })?;

            let raw_database = step_cfg
                .and_then(|c| c.database.as_deref())
                .or_else(|| conn_spec.and_then(|c| c.database.as_deref()))
                .or_else(|| defaults.as_ref().and_then(|d| d.database.as_deref()))
                .or_else(|| parsed_cs.as_ref().and_then(|c| c.database.as_deref()))
                .ok_or_else(|| ConnectorError::config("Cosmos DB step requires 'database'"))?;
            let database = try_interp(ctx, raw_database)?;

            let container = match step_cfg
                .and_then(|c| c.container.as_deref())
                .or_else(|| conn_spec.and_then(|c| c.container.as_deref()))
                .or_else(|| defaults.as_ref().and_then(|d| d.container.as_deref()))
                .or_else(|| parsed_cs.as_ref().and_then(|c| c.container.as_deref()))
            {
                Some(raw) => Some(try_interp(ctx, raw)?),
                None => None,
            };

            let auth = if let Some(auth_src) = &profiles.auth {
                let resolved_auth =
                    pm.resolver
                        .resolve_auth(auth_src.spec())
                        .await
                        .map_err(|e| {
                            ConnectorError::config(format!(
                                "failed to resolve Cosmos auth profile: {e}"
                            ))
                        })?;
                match resolved_auth {
                    AuthProfile::Bearer { token } => {
                        secrets_to_register.push(token.clone());
                        CosmosAuth::MasterKey(SecretString::new(token))
                    }
                    AuthProfile::ApiKey { key, .. } => {
                        secrets_to_register.push(key.clone());
                        CosmosAuth::MasterKey(SecretString::new(key))
                    }
                    AuthProfile::AzureEntra { .. } => CosmosAuth::Entra {
                        auth: Box::new(resolved_auth),
                        cache_tag: format!("{:?}", auth_src.token_cache_key()),
                    },
                    other => {
                        return Err(ConnectorError::config(format!(
                            "Cosmos DB does not support auth profile type {:?}; use 'bearer', 'api_key', 'azure_entra', or a connection_string",
                            other
                        )));
                    }
                }
            } else if let Some(cs) = &parsed_cs {
                CosmosAuth::MasterKey(cs.account_key.clone())
            } else {
                return Err(ConnectorError::config(
                    "Cosmos DB requires an auth_profile (bearer/api_key/azure_entra) or connection_string",
                ));
            };

            let (allow_emulator_tls, tls_fingerprint) = resolve_tls_policy(
                pm,
                profiles.tls.as_ref().map(|t| &t.spec),
                step_cfg,
                defaults.as_ref(),
            )
            .await?;

            let region = conn_spec
                .and_then(|c| c.region.clone())
                .or_else(|| defaults.as_ref().and_then(|d| d.region.clone()));
            let preferred_regions = conn_spec
                .and_then(|c| c.preferred_regions.clone())
                .or_else(|| defaults.as_ref().and_then(|d| d.preferred_regions.clone()));
            let default_max_rows = step_cfg
                .and_then(|c| c.max_rows)
                .or_else(|| defaults.as_ref().and_then(|d| d.max_rows));
            let default_max_bytes = validate_max_bytes(
                step_cfg
                    .and_then(|c| c.max_bytes)
                    .or_else(|| defaults.as_ref().and_then(|d| d.max_bytes))
                    .unwrap_or(DEFAULT_MAX_BYTES),
            )?;
            let default_content_response_on_write = step_cfg
                .and_then(|c| c.content_response_on_write)
                .or_else(|| defaults.as_ref().and_then(|d| d.content_response_on_write))
                .unwrap_or(true);

            (
                Self {
                    endpoint,
                    database,
                    container,
                    auth,
                    region,
                    preferred_regions,
                    allow_emulator_tls,
                    tls_fingerprint,
                    default_max_rows,
                    default_max_bytes,
                    default_content_response_on_write,
                },
                secrets_to_register,
            )
        };
        for secret in new_secrets {
            remember_secret(ctx, &secret);
        }
        Ok(cfg)
    }

    /// Opens a Cosmos DB client configuration for a `source: cosmos` data source.
    #[allow(clippy::too_many_arguments)]
    pub async fn open_for_data_source(
        pm: &PoolManager,
        env: &str,
        connection: &str,
        database_override: Option<&str>,
        container_override: Option<&str>,
        auth_profile_override: Option<&str>,
        tls_profile_override: Option<&str>,
        defaults: Option<&CosmosDefaults>,
    ) -> ConnectorResult<Self> {
        let mut synthetic = Step {
            name: "data_source.cosmos".to_string(),
            connection: Some(connection.to_string()),
            auth_profile: auth_profile_override.map(str::to_string),
            tls_profile: tls_profile_override.map(str::to_string),
            cosmos: Some(CosmosStepConfig {
                database: database_override.map(str::to_string),
                container: container_override.map(str::to_string),
                ..Default::default()
            }),
            ..Default::default()
        };
        if !crate::engine::pool::looks_like_profile_name(connection) {
            synthetic.connection = None;
            synthetic.endpoint = Some(connection.to_string());
        }
        let mut ctx = VuContext::new("data_source".to_string(), 0);
        ctx.env = env.to_string();
        ctx.pool_manager = Some(Arc::new(PoolManager::new(
            pm.scope,
            pm.env.clone(),
            Arc::clone(&pm.registry),
        )));
        ctx.profile_defaults = crate::engine::pool::PlanProfileDefaults {
            env: env.to_string(),
            ..Default::default()
        };
        ctx.cosmos_defaults = defaults.cloned();
        // Resolve using the caller's PoolManager so profiles/secrets/variables match.
        let profiles = pm
            .resolve_step_profiles(&synthetic, &ctx.profile_defaults)
            .map_err(|e| {
                ConnectorError::config(format!(
                    "failed to resolve Cosmos data_source profiles: {e}"
                ))
            })?;
        let conn_spec = profiles.connection.as_ref().map(|c| &c.spec);
        if let Some(conn) = conn_spec
            && conn.protocol != ConnectionProtocol::Cosmos
        {
            return Err(ConnectorError::config(format!(
                "data_source connection '{}' uses protocol '{}', expected 'cosmos'",
                connection,
                conn.protocol.as_str()
            )));
        }

        let raw_conn_str = conn_spec
            .and_then(|c| c.kafka.connection_string.as_deref())
            .or_else(|| defaults.and_then(|d| d.connection_string.as_deref()));
        let parsed_cs = if let Some(raw) = raw_conn_str {
            let resolved = pm.resolver.resolve_str(raw).await.map_err(|e| {
                ConnectorError::config(format!("failed to resolve Cosmos connection string: {e}"))
            })?;
            Some(parse_connection_string(&resolved)?)
        } else {
            None
        };

        let raw_endpoint = synthetic
            .endpoint
            .as_deref()
            .or_else(|| conn_spec.and_then(|c| c.endpoint.as_deref()))
            .or_else(|| defaults.and_then(|d| d.endpoint.as_deref()))
            .or_else(|| parsed_cs.as_ref().map(|c| c.endpoint.as_str()))
            .ok_or_else(|| ConnectorError::config("Cosmos DB data_source missing endpoint"))?;
        let endpoint = pm.resolver.resolve_str(raw_endpoint).await.map_err(|e| {
            ConnectorError::config(format!("failed to resolve Cosmos endpoint: {e}"))
        })?;

        let database = database_override
            .or_else(|| conn_spec.and_then(|c| c.database.as_deref()))
            .or_else(|| defaults.and_then(|d| d.database.as_deref()))
            .or_else(|| parsed_cs.as_ref().and_then(|c| c.database.as_deref()))
            .ok_or_else(|| ConnectorError::config("Cosmos DB data_source requires 'database'"))?
            .to_string();

        let container = container_override
            .or_else(|| conn_spec.and_then(|c| c.container.as_deref()))
            .or_else(|| defaults.and_then(|d| d.container.as_deref()))
            .or_else(|| parsed_cs.as_ref().and_then(|c| c.container.as_deref()))
            .map(str::to_string);

        let auth = if let Some(auth_src) = &profiles.auth {
            let resolved_auth = pm
                .resolver
                .resolve_auth(auth_src.spec())
                .await
                .map_err(|e| {
                    ConnectorError::config(format!("failed to resolve Cosmos auth profile: {e}"))
                })?;
            match resolved_auth {
                AuthProfile::Bearer { token } => CosmosAuth::MasterKey(SecretString::new(token)),
                AuthProfile::ApiKey { key, .. } => CosmosAuth::MasterKey(SecretString::new(key)),
                AuthProfile::AzureEntra { .. } => CosmosAuth::Entra {
                    auth: Box::new(resolved_auth),
                    cache_tag: format!("{:?}", auth_src.token_cache_key()),
                },
                _ => {
                    return Err(ConnectorError::config(
                        "Cosmos DB data_source supports 'bearer', 'api_key', 'azure_entra', or connection_string",
                    ));
                }
            }
        } else if let Some(cs) = &parsed_cs {
            CosmosAuth::MasterKey(cs.account_key.clone())
        } else {
            return Err(ConnectorError::config(
                "Cosmos DB data_source requires auth_profile or connection_string",
            ));
        };

        let (allow_emulator_tls, tls_fingerprint) =
            resolve_tls_policy(pm, profiles.tls.as_ref().map(|t| &t.spec), None, defaults).await?;

        Ok(Self {
            endpoint,
            database,
            container,
            auth,
            region: conn_spec
                .and_then(|c| c.region.clone())
                .or_else(|| defaults.and_then(|d| d.region.clone())),
            preferred_regions: conn_spec
                .and_then(|c| c.preferred_regions.clone())
                .or_else(|| defaults.and_then(|d| d.preferred_regions.clone())),
            allow_emulator_tls,
            tls_fingerprint,
            default_max_rows: None,
            default_max_bytes: DEFAULT_MAX_BYTES,
            default_content_response_on_write: true,
        })
    }

    /// Computes the routing strategy for `CosmosClientBuilder::build`.
    #[must_use]
    pub fn routing_strategy(&self) -> RoutingStrategy {
        if let Some(regions) = &self.preferred_regions
            && !regions.is_empty()
        {
            return RoutingStrategy::PreferredRegions(
                regions.iter().map(|r| Region::from(r.clone())).collect(),
            );
        }
        if let Some(region) = self
            .region
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return RoutingStrategy::ProximityTo(Region::from(region.to_string()));
        }
        RoutingStrategy::ProximityTo(Region::EAST_US)
    }

    /// Builds or retrieves the pooled `CosmosClient` from `PoolManager`.
    pub async fn client(&self, pm: &PoolManager) -> ConnectorResult<Arc<CosmosClient>> {
        let auth_fp = match &self.auth {
            CosmosAuth::MasterKey(key) => fingerprint(("master_key", key.cache_fingerprint())),
            CosmosAuth::Entra { cache_tag, .. } => fingerprint(("entra", cache_tag.as_str())),
        };
        let routing_fp = fingerprint((
            &self.region,
            &self.preferred_regions,
            self.allow_emulator_tls,
        ));
        let key = PoolKey::Cosmos {
            endpoint: fingerprint(self.endpoint.trim_end_matches('/')),
            database: fingerprint(self.database.as_str()),
            auth: auth_fp,
            tls: self.tls_fingerprint,
            routing: routing_fp,
        };
        let cfg = self.clone();
        pm.get_or_init_cosmos_client(key, move || async move { cfg.build_client().await })
            .await
            .map_err(|e| match e.downcast::<ConnectorError>() {
                Ok(ce) => ce,
                Err(other) => classify_anyhow(other),
            })
    }

    async fn build_client(&self) -> anyhow::Result<CosmosClient> {
        crate::telemetry::ensure_rustls_crypto_provider();
        let endpoint: AccountEndpoint = self
            .endpoint
            .parse()
            .map_err(|e| ConnectorError::config(format!("invalid Cosmos DB endpoint: {e}")))?;

        let account = match &self.auth {
            CosmosAuth::MasterKey(secret) => AccountReference::with_authentication_key(
                endpoint,
                Secret::from(secret.expose_secret().to_string()),
            ),
            CosmosAuth::Entra { auth, .. } => {
                let credential = build_azure_entra_credential(auth).await?;
                AccountReference::with_credential(endpoint, credential)
            }
        };

        let mut pool_builder = ConnectionPoolOptions::builder();
        if self.allow_emulator_tls {
            tracing::warn!(
                endpoint = %self.endpoint,
                "Cosmos DB emulator TLS relaxation enabled (RequiredUnlessEmulator). Use only for local testing."
            );
            pool_builder = pool_builder.with_server_certificate_validation(
                ServerCertificateValidation::RequiredUnlessEmulator,
            );
        } else {
            pool_builder = pool_builder
                .with_server_certificate_validation(ServerCertificateValidation::Required);
        }
        let pool_opts = pool_builder.build()?;
        let runtime = CosmosRuntime::builder()
            .with_connection_pool(pool_opts)
            .with_default_operation_options(disable_sdk_throttling_retries())
            .build()
            .await
            .map_err(|e| {
                ConnectorError::transport(PROTOCOL_NAME, e.to_string(), Some(anyhow!(e)))
            })?;

        CosmosClient::builder()
            .with_runtime(runtime)
            .with_default_operation_options(disable_sdk_throttling_retries())
            .build(account, self.routing_strategy())
            .await
            .map_err(|e| classify_cosmos_error(e).into())
    }
}

async fn resolve_tls_policy(
    pm: &PoolManager,
    tls_profile: Option<&crate::profiles::TlsProfile>,
    step_cfg: Option<&CosmosStepConfig>,
    defaults: Option<&CosmosDefaults>,
) -> ConnectorResult<(bool, Option<TlsFingerprint>)> {
    let mut allow_emulator = step_cfg
        .and_then(|c| c.allow_emulator_tls)
        .or_else(|| defaults.and_then(|d| d.allow_emulator_tls))
        .unwrap_or(false);
    let mut tls_fp = None;
    if let Some(tls) = tls_profile {
        let material = tls
            .load_resolved_material(&pm.resolver)
            .await
            .map_err(|e| {
                ConnectorError::config(format!("failed to load Cosmos TLS profile: {e}"))
            })?;
        if material.ca_pem.is_some()
            || material.client_cert_pem.is_some()
            || material.client_key_pem.is_some()
        {
            return Err(ConnectorError::config(
                "Cosmos DB SDK data plane does not support custom CA or mTLS PEM in azure_data_cosmos 1.1.2; use system trust roots or allow_emulator_tls for the local loopback emulator",
            ));
        }
        if material.insecure_skip_verify {
            allow_emulator = true;
        }
        tls_fp = Some(TlsFingerprint::from(&material));
    }
    Ok((allow_emulator, tls_fp))
}

/// Disables SDK-internal 429 throttling retries so Atlasuri's step `retry:` and circuit breaker own 429 semantics.
#[must_use]
fn disable_sdk_throttling_retries() -> OperationOptions {
    let throttling: ThrottlingRetryOptions = ThrottlingRetryOptionsBuilder::new()
        .with_max_retry_count(0)
        .build();
    OperationOptionsBuilder::new()
        .with_throttling_retry_options(throttling)
        .build()
}

fn validate_max_bytes(value: u64) -> ConnectorResult<u64> {
    if value == 0 || value > MAX_ALLOWED_BYTES {
        return Err(ConnectorError::config(format!(
            "Cosmos DB max_bytes must be between 1 and {MAX_ALLOWED_BYTES}, got {value}"
        )));
    }
    Ok(value)
}

fn classify_anyhow(err: anyhow::Error) -> ConnectorError {
    let msg = format!("{err:#}");
    let lower = msg.to_ascii_lowercase();
    if lower.contains("tls") || lower.contains("certificate") || lower.contains("ssl") {
        ConnectorError::tls(PROTOCOL_NAME, msg)
    } else if lower.contains("timed out") || lower.contains("timeout") {
        ConnectorError::timeout(PROTOCOL_NAME, None, msg)
    } else {
        ConnectorError::transport(PROTOCOL_NAME, msg, Some(err))
    }
}

/// Maps `azure_data_cosmos::CosmosError` into Atlasuri's typed [`ConnectorError`].
#[must_use]
pub fn classify_cosmos_error(err: CosmosError) -> ConnectorError {
    let status = u16::from(err.status().status_code());
    let retry_after = err
        .response()
        .and_then(|r| r.headers().retry_after_ms)
        .map(Duration::from_millis);
    let substatus = err
        .status()
        .sub_status()
        .map(|s| format!(" (substatus {})", s.value()))
        .unwrap_or_default();
    let msg = format!("Cosmos DB operation failed (HTTP {status}{substatus}): {err}");
    match status {
        429 => ConnectorError::rate_limited(PROTOCOL_NAME, retry_after, msg),
        408 => ConnectorError::timeout(PROTOCOL_NAME, None, msg),
        401 | 403 => ConnectorError::auth(PROTOCOL_NAME, false, msg),
        500 | 502 | 503 | 504 => ConnectorError::transport(PROTOCOL_NAME, msg, Some(anyhow!(err))),
        0 => {
            let lower = err.to_string().to_ascii_lowercase();
            if lower.contains("tls") || lower.contains("certificate") || lower.contains("ssl") {
                ConnectorError::tls(PROTOCOL_NAME, msg)
            } else if lower.contains("timed out") || lower.contains("timeout") {
                ConnectorError::timeout(PROTOCOL_NAME, None, msg)
            } else {
                ConnectorError::transport(PROTOCOL_NAME, msg, Some(anyhow!(err)))
            }
        }
        _ => ConnectorError::protocol(PROTOCOL_NAME, Some(status), msg),
    }
}

/// Interpolates string leaves inside a YAML value while preserving scalar/array/object JSON types.
fn interpolate_yaml_to_json(val: &serde_yaml::Value, ctx: &VuContext) -> ConnectorResult<Value> {
    match val {
        serde_yaml::Value::Null => Ok(Value::Null),
        serde_yaml::Value::Bool(b) => Ok(Value::Bool(*b)),
        serde_yaml::Value::Number(n) => serde_json::to_value(n)
            .map_err(|e| ConnectorError::config(format!("invalid number: {e}"))),
        serde_yaml::Value::String(s) => {
            let interpolated = try_interp(ctx, s)?;
            Ok(Value::String(interpolated))
        }
        serde_yaml::Value::Sequence(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(interpolate_yaml_to_json(item, ctx)?);
            }
            Ok(Value::Array(out))
        }
        serde_yaml::Value::Mapping(map) => {
            let mut out = Map::with_capacity(map.len());
            for (k, v) in map {
                let raw_key = match k {
                    serde_yaml::Value::String(s) => try_interp(ctx, s)?,
                    other => serde_yaml::to_string(other)
                        .map_err(|e| ConnectorError::config(format!("invalid map key: {e}")))?
                        .trim()
                        .to_string(),
                };
                out.insert(raw_key, interpolate_yaml_to_json(v, ctx)?);
            }
            Ok(Value::Object(out))
        }
        serde_yaml::Value::Tagged(tagged) => interpolate_yaml_to_json(&tagged.value, ctx),
    }
}

fn json_to_pk_value(val: &Value) -> ConnectorResult<PartitionKeyValue> {
    match val {
        Value::Null => Ok(PartitionKeyValue::NULL),
        Value::Bool(b) => Ok(PartitionKeyValue::from(*b)),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(PartitionKeyValue::from(i))
            } else if let Some(f) = n.as_f64() {
                PartitionKeyValue::try_from(f).map_err(|e| {
                    ConnectorError::config(format!("invalid numeric partition key: {e}"))
                })
            } else {
                Err(ConnectorError::config("invalid numeric partition key"))
            }
        }
        Value::String(s) => Ok(PartitionKeyValue::from(s.clone())),
        other => Err(ConnectorError::config(format!(
            "unsupported partition_key value type: {other}"
        ))),
    }
}

fn yaml_to_partition_key(
    val: &serde_yaml::Value,
    ctx: &VuContext,
) -> ConnectorResult<PartitionKey> {
    let json_val = interpolate_yaml_to_json(val, ctx)?;
    match json_val {
        Value::Array(items) => match items.as_slice() {
            [] => Err(ConnectorError::config(
                "partition_key array must not be empty",
            )),
            [a] => Ok(PartitionKey::from(json_to_pk_value(a)?)),
            [a, b] => Ok(PartitionKey::from((
                json_to_pk_value(a)?,
                json_to_pk_value(b)?,
            ))),
            [a, b, c] => Ok(PartitionKey::from((
                json_to_pk_value(a)?,
                json_to_pk_value(b)?,
                json_to_pk_value(c)?,
            ))),
            _ => Err(ConnectorError::config(
                "Cosmos DB supports at most 3 levels in hierarchical partition_key",
            )),
        },
        scalar => Ok(PartitionKey::from(json_to_pk_value(&scalar)?)),
    }
}

fn require_partition_key(cfg: &CosmosStepConfig, ctx: &VuContext) -> ConnectorResult<PartitionKey> {
    let raw = cfg.partition_key.as_ref().ok_or_else(|| {
        ConnectorError::config("Cosmos DB operation requires 'cosmos.partition_key'")
    })?;
    yaml_to_partition_key(raw, ctx)
}

fn require_item_id(cfg: &CosmosStepConfig, ctx: &VuContext) -> ConnectorResult<String> {
    let raw = cfg
        .id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| ConnectorError::config("Cosmos DB operation requires 'cosmos.id'"))?;
    try_interp(ctx, raw)
}

fn require_item_doc(
    step: &Step,
    cfg: &CosmosStepConfig,
    ctx: &VuContext,
) -> ConnectorResult<Value> {
    let raw = cfg.item.as_ref().or(step.body.as_ref()).ok_or_else(|| {
        ConnectorError::config("Cosmos DB write operation requires 'cosmos.item' or 'body'")
    })?;
    let mut doc = interpolate_yaml_to_json(raw, ctx)?;
    if !doc.is_object() {
        return Err(ConnectorError::config(
            "Cosmos DB item payload must be a JSON object",
        ));
    }
    if let Some(id_raw) = cfg.id.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        let id = try_interp(ctx, id_raw)?;
        doc.as_object_mut()
            .expect("checked object")
            .entry("id".to_string())
            .or_insert_with(|| Value::String(id));
    }
    Ok(doc)
}

fn extract_doc_id(doc: &Value) -> ConnectorResult<String> {
    doc.get("id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .ok_or_else(|| {
            ConnectorError::config("Cosmos DB item object requires non-empty string field 'id'")
        })
}

fn build_write_options(
    cfg: &CosmosStepConfig,
    ctx: &VuContext,
    content_response: bool,
) -> ConnectorResult<ItemWriteOptions> {
    let op_opts = OperationOptionsBuilder::new()
        .with_throttling_retry_options(
            ThrottlingRetryOptionsBuilder::new()
                .with_max_retry_count(0)
                .build(),
        )
        .with_content_response_on_write(ContentResponseOnWrite::from(content_response))
        .build();
    let mut opts = ItemWriteOptions::default().with_operation_options(op_opts);
    if let Some(if_match) = cfg
        .if_match
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let val = try_interp(ctx, if_match)?;
        opts = opts.with_precondition(Precondition::IfMatch(val.into()));
    }
    if let Some(tok) = cfg
        .session_token
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let val = try_interp(ctx, tok)?;
        opts = opts.with_session_token(SessionToken::from(val));
    }
    Ok(opts)
}

fn build_read_options(cfg: &CosmosStepConfig, ctx: &VuContext) -> ConnectorResult<ItemReadOptions> {
    let mut opts =
        ItemReadOptions::default().with_operation_options(disable_sdk_throttling_retries());
    if let Some(inm) = cfg
        .if_none_match
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let val = try_interp(ctx, inm)?;
        opts = opts.with_precondition(Precondition::IfNoneMatch(val.into()));
    }
    if let Some(tok) = cfg
        .session_token
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let val = try_interp(ctx, tok)?;
        opts = opts.with_session_token(SessionToken::from(val));
    }
    Ok(opts)
}

fn headers_to_meta(headers: &ResponseHeaders, operation: &str) -> Value {
    let mut meta = Map::new();
    meta.insert(
        "operation".to_string(),
        Value::String(operation.to_string()),
    );
    if let Some(rc) = headers.request_charge() {
        meta.insert("request_charge".to_string(), json!(parse_ru(headers)));
        meta.insert(
            "request_charge_str".to_string(),
            Value::String(format!("{rc}")),
        );
    }
    if let Some(aid) = headers.activity_id() {
        meta.insert("activity_id".to_string(), Value::String(aid.to_string()));
    }
    if let Some(etag) = headers.etag() {
        meta.insert("etag".to_string(), Value::String(etag.to_string()));
    }
    if let Some(st) = headers.session_token() {
        meta.insert("session_token".to_string(), Value::String(st.to_string()));
    }
    if let Some(sub) = headers.substatus() {
        meta.insert("substatus".to_string(), json!(sub.value()));
    }
    if let Some(cont) = headers.continuation() {
        meta.insert(
            "continuation_token".to_string(),
            Value::String(cont.to_string()),
        );
    }
    Value::Object(meta)
}

fn parse_ru(headers: &ResponseHeaders) -> Option<f64> {
    headers
        .request_charge()
        .and_then(|rc| rc.to_string().parse::<f64>().ok())
}

fn build_query(
    raw_query: &str,
    parameters: Option<&HashMap<String, serde_yaml::Value>>,
    ctx: &VuContext,
) -> ConnectorResult<Query> {
    let sql = try_interp(ctx, raw_query)?;
    let mut query = Query::from(sql);
    if let Some(params) = parameters {
        let mut keys: Vec<&String> = params.keys().collect();
        keys.sort();
        for key in keys {
            let pname = if key.starts_with('@') {
                key.clone()
            } else {
                format!("@{key}")
            };
            let val = interpolate_yaml_to_json(&params[key], ctx)?;
            query = query.with_parameter(pname, val).map_err(|e| {
                ConnectorError::config(format!("invalid Cosmos query parameter '{key}': {e}"))
            })?;
        }
    }
    Ok(query)
}

fn build_patch_instructions(
    ops: &[CosmosPatchOp],
    filter_predicate: Option<&str>,
    ctx: &VuContext,
) -> ConnectorResult<PatchInstructions> {
    if ops.is_empty() {
        return Err(ConnectorError::config(
            "Cosmos DB patch_item requires non-empty 'cosmos.patch_operations'",
        ));
    }
    let mut instructions = PatchInstructions::new();
    for entry in ops {
        let path = try_interp(ctx, &entry.path)?;
        let op = match entry.op.trim().to_ascii_lowercase().as_str() {
            "add" => {
                let raw = entry
                    .value
                    .as_ref()
                    .ok_or_else(|| ConnectorError::config("patch op 'add' requires 'value'"))?;
                PatchOperation::add(path, interpolate_yaml_to_json(raw, ctx)?)
            }
            "set" => {
                let raw = entry
                    .value
                    .as_ref()
                    .ok_or_else(|| ConnectorError::config("patch op 'set' requires 'value'"))?;
                PatchOperation::set(path, interpolate_yaml_to_json(raw, ctx)?)
            }
            "replace" => {
                let raw = entry
                    .value
                    .as_ref()
                    .ok_or_else(|| ConnectorError::config("patch op 'replace' requires 'value'"))?;
                PatchOperation::replace(path, interpolate_yaml_to_json(raw, ctx)?)
            }
            "remove" => PatchOperation::remove(path),
            "increment" => {
                let raw = entry.value.as_ref().ok_or_else(|| {
                    ConnectorError::config("patch op 'increment' requires numeric 'value'")
                })?;
                let val = interpolate_yaml_to_json(raw, ctx)?;
                let num = if let Some(i) = val.as_i64() {
                    CosmosNumber::from(i)
                } else if let Some(f) = val.as_f64() {
                    CosmosNumber::from(f)
                } else {
                    return Err(ConnectorError::config(
                        "patch op 'increment' requires a numeric 'value'",
                    ));
                };
                PatchOperation::increment(path, num)
            }
            "move" => {
                let from = entry
                    .from
                    .as_deref()
                    .ok_or_else(|| ConnectorError::config("patch op 'move' requires 'from'"))?;
                let from_val = try_interp(ctx, from)?;
                PatchOperation::move_value(from_val, path)
            }
            other => {
                return Err(ConnectorError::config(format!(
                    "unsupported Cosmos patch op '{other}': expected add, set, replace, remove, increment, or move"
                )));
            }
        };
        instructions = instructions.with_operation(op);
    }
    if let Some(pred) = filter_predicate.map(str::trim).filter(|s| !s.is_empty()) {
        instructions = instructions.with_filter_predicate(try_interp(ctx, pred)?);
    }
    Ok(instructions)
}

fn build_batch(
    pk: PartitionKey,
    ops: &[CosmosBatchOp],
    ctx: &VuContext,
) -> ConnectorResult<TransactionalBatch> {
    if ops.is_empty() {
        return Err(ConnectorError::config(
            "Cosmos DB transactional_batch requires non-empty 'cosmos.batch_operations'",
        ));
    }
    let mut batch = TransactionalBatch::new(pk);
    for entry in ops {
        match entry.op.trim().to_ascii_lowercase().as_str() {
            "create" => {
                let raw = entry
                    .item
                    .as_ref()
                    .ok_or_else(|| ConnectorError::config("batch op 'create' requires 'item'"))?;
                let doc = interpolate_yaml_to_json(raw, ctx)?;
                batch = batch.create_item(doc).map_err(classify_cosmos_error)?;
            }
            "upsert" => {
                let raw = entry
                    .item
                    .as_ref()
                    .ok_or_else(|| ConnectorError::config("batch op 'upsert' requires 'item'"))?;
                let doc = interpolate_yaml_to_json(raw, ctx)?;
                let mut opts = BatchUpsertOptions::default();
                if let Some(im) = entry
                    .if_match
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    opts =
                        opts.with_precondition(Precondition::IfMatch(try_interp(ctx, im)?.into()));
                }
                batch = batch
                    .upsert_item(doc, Some(opts))
                    .map_err(classify_cosmos_error)?;
            }
            "replace" => {
                let raw_id = entry
                    .id
                    .as_deref()
                    .ok_or_else(|| ConnectorError::config("batch op 'replace' requires 'id'"))?;
                let id = try_interp(ctx, raw_id)?;
                let raw = entry
                    .item
                    .as_ref()
                    .ok_or_else(|| ConnectorError::config("batch op 'replace' requires 'item'"))?;
                let doc = interpolate_yaml_to_json(raw, ctx)?;
                let mut opts = BatchReplaceOptions::default();
                if let Some(im) = entry
                    .if_match
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    opts =
                        opts.with_precondition(Precondition::IfMatch(try_interp(ctx, im)?.into()));
                }
                batch = batch
                    .replace_item(id, doc, Some(opts))
                    .map_err(classify_cosmos_error)?;
            }
            "read" => {
                let raw_id = entry
                    .id
                    .as_deref()
                    .ok_or_else(|| ConnectorError::config("batch op 'read' requires 'id'"))?;
                let id = try_interp(ctx, raw_id)?;
                let mut opts = BatchReadOptions::default();
                if let Some(inm) = entry
                    .if_none_match
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    opts = opts
                        .with_precondition(Precondition::IfNoneMatch(try_interp(ctx, inm)?.into()));
                }
                batch = batch.read_item(id, Some(opts));
            }
            "delete" => {
                let raw_id = entry
                    .id
                    .as_deref()
                    .ok_or_else(|| ConnectorError::config("batch op 'delete' requires 'id'"))?;
                let id = try_interp(ctx, raw_id)?;
                let mut opts = BatchDeleteOptions::default();
                if let Some(im) = entry
                    .if_match
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    opts =
                        opts.with_precondition(Precondition::IfMatch(try_interp(ctx, im)?.into()));
                }
                batch = batch.delete_item(id, Some(opts));
            }
            other => {
                return Err(ConnectorError::config(format!(
                    "unsupported Cosmos batch op '{other}': expected create, upsert, replace, read, or delete"
                )));
            }
        }
    }
    Ok(batch)
}

async fn open_container(
    cfg: &CosmosClientConfig,
    pm: &PoolManager,
) -> ConnectorResult<ContainerClient> {
    let container_name = cfg
        .container
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| ConnectorError::config("Cosmos DB operation requires 'container'"))?;
    let client = cfg.client(pm).await?;
    client
        .database_client(&cfg.database)
        .container_client(container_name, None)
        .await
        .map_err(classify_cosmos_error)
}

fn noop_response(start: Instant, op: &str) -> ProtocolResponse {
    ProtocolResponse {
        status_code: 200,
        body_json: Some(json!({
            "row_count": 0,
            "rows": [],
            "operation": op,
            "request_charge": 0.0,
            "noop": true
        })),
        body_text: None,
        body_bytes: None,
        headers: HashMap::new(),
        latency_ms: start.elapsed().as_millis() as u64,
        meta: json!({
            "operation": op,
            "noop": true,
            "request_charge": 0.0,
        }),
    }
}

/// Streams a Cosmos DB SQL query as NDJSON lines while enforcing `max_bytes` and `max_rows`.
#[allow(clippy::too_many_arguments)]
pub async fn stream_cosmos_query_to_ndjson<W: Write>(
    cfg: &CosmosClientConfig,
    pm: &PoolManager,
    query_sql: &str,
    parameters: Option<&HashMap<String, serde_yaml::Value>>,
    partition_key: Option<&serde_yaml::Value>,
    max_bytes: Option<u64>,
    max_rows: Option<usize>,
    writer: &mut W,
) -> ConnectorResult<(u64, u64)> {
    let limit_bytes = validate_max_bytes(max_bytes.unwrap_or(cfg.default_max_bytes))?;
    let container = open_container(cfg, pm).await?;
    let ctx = VuContext::new("data_source".to_string(), 0);
    let query = build_query(query_sql, parameters, &ctx)?;
    let scope = match partition_key {
        Some(pk) => FeedScope::partition(yaml_to_partition_key(pk, &ctx)?),
        None => FeedScope::full_container(),
    };
    let q_opts = QueryOptions::default().with_operation_options(disable_sdk_throttling_retries());
    let mut pages = container
        .query_items::<Value>(query, scope, Some(q_opts))
        .await
        .map_err(classify_cosmos_error)?
        .into_pages();

    let mut rows_written: u64 = 0;
    let mut bytes_written: u64 = 0;
    while let Some(page) = pages.try_next().await.map_err(classify_cosmos_error)? {
        for item in page.items() {
            if let Some(cap) = max_rows
                && rows_written >= cap as u64
            {
                return Err(ConnectorError::config(format!(
                    "Cosmos DB data_source exceeded max_rows ({cap})"
                )));
            }
            let line = serde_json::to_vec(item).map_err(|e| {
                ConnectorError::config(format!("failed to serialize Cosmos item: {e}"))
            })?;
            let next_bytes = bytes_written.saturating_add(line.len() as u64 + 1);
            if next_bytes > limit_bytes {
                return Err(ConnectorError::config(format!(
                    "Cosmos DB data_source exceeded max_bytes ({limit_bytes})"
                )));
            }
            writer
                .write_all(&line)
                .and_then(|_| writer.write_all(b"\n"))
                .map_err(|e| {
                    ConnectorError::transport(
                        PROTOCOL_NAME,
                        format!("failed to write NDJSON row: {e}"),
                        Some(anyhow!(e)),
                    )
                })?;
            bytes_written = next_bytes;
            rows_written += 1;
        }
    }
    Ok((rows_written, bytes_written))
}

/// Pure-Rust Azure Cosmos DB NoSQL protocol executor.
pub struct CosmosExecutor;

#[async_trait]
impl ProtocolExecutor for CosmosExecutor {
    async fn execute(&self, step: &Step, ctx: &mut VuContext) -> ConnectorResult<ProtocolResponse> {
        let start = Instant::now();
        let cfg = step.cosmos.clone().unwrap_or_default();
        let op = cfg
            .operation
            .as_deref()
            .or(step.method.as_deref())
            .map(|s| s.trim().to_ascii_lowercase())
            .unwrap_or_else(|| {
                if cfg.query.is_some() || step.query.is_some() {
                    "query_items".to_string()
                } else {
                    "read_item".to_string()
                }
            });

        if op == "noop"
            || step.endpoint.as_deref().is_some_and(is_noop_endpoint)
            || ctx
                .cosmos_defaults
                .as_ref()
                .and_then(|d| d.endpoint.as_deref())
                .is_some_and(is_noop_endpoint)
        {
            return Ok(noop_response(start, "noop"));
        }

        let conn_cfg = CosmosClientConfig::open_for_step(step, ctx).await?;
        let container = open_container(&conn_cfg, ctx.pools()).await?;
        let content_on_write = cfg
            .content_response_on_write
            .unwrap_or(conn_cfg.default_content_response_on_write);

        match op.as_str() {
            "read_item" | "read" => {
                let id = require_item_id(&cfg, ctx)?;
                let pk = require_partition_key(&cfg, ctx)?;
                let opts = build_read_options(&cfg, ctx)?;
                let resp = container
                    .read_item(pk, &id, Some(opts))
                    .await
                    .map_err(classify_cosmos_error)?;
                let status = u16::from(resp.status().status_code());
                let mut meta = headers_to_meta(resp.headers(), "read_item");
                let ru = parse_ru(resp.headers());
                let activity_id = resp.headers().activity_id().map(ToString::to_string);
                let etag = resp.headers().etag().map(ToString::to_string);
                let session_token = resp.headers().session_token().map(ToString::to_string);

                if status == 304 {
                    if let Some(m) = meta.as_object_mut() {
                        m.insert("not_modified".to_string(), Value::Bool(true));
                    }
                    return Ok(ProtocolResponse {
                        status_code: 304,
                        body_json: Some(json!({
                            "row_count": 0,
                            "rows": [],
                            "not_modified": true,
                            "request_charge": ru,
                            "activity_id": activity_id,
                            "etag": etag,
                            "session_token": session_token,
                        })),
                        body_text: None,
                        body_bytes: None,
                        headers: HashMap::new(),
                        latency_ms: start.elapsed().as_millis() as u64,
                        meta,
                    });
                }

                let doc: Value = resp.into_model().map_err(classify_cosmos_error)?;
                Ok(ProtocolResponse {
                    status_code: status,
                    body_json: Some(json!({
                        "row_count": 1,
                        "rows": [doc.clone()],
                        "item": doc,
                        "request_charge": ru,
                        "activity_id": activity_id,
                        "etag": etag,
                        "session_token": session_token,
                    })),
                    body_text: None,
                    body_bytes: None,
                    headers: HashMap::new(),
                    latency_ms: start.elapsed().as_millis() as u64,
                    meta,
                })
            }
            "query_items" | "query" => {
                let raw_query =
                    cfg.query
                        .as_deref()
                        .or(step.query.as_deref())
                        .ok_or_else(|| {
                            ConnectorError::config(
                                "Cosmos DB query_items requires 'cosmos.query' or 'query'",
                            )
                        })?;
                let query = build_query(raw_query, cfg.parameters.as_ref(), ctx)?;
                let scope = if cfg.cross_partition == Some(true) || cfg.partition_key.is_none() {
                    FeedScope::full_container()
                } else {
                    FeedScope::partition(require_partition_key(&cfg, ctx)?)
                };
                let mut q_opts = QueryOptions::default()
                    .with_operation_options(disable_sdk_throttling_retries());
                if let Some(count) = cfg.max_item_count
                    && let Some(nz) = NonZeroU32::new(count)
                {
                    q_opts = q_opts.with_max_item_count(MaxItemCountHint::Limit(nz));
                }
                if let Some(cont) = cfg
                    .continuation_token
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    let token_str = try_interp(ctx, cont)?;
                    q_opts =
                        q_opts.with_continuation_token(ContinuationToken::from_string(token_str));
                }

                let mut pages = container
                    .query_items::<Value>(query, scope, Some(q_opts))
                    .await
                    .map_err(classify_cosmos_error)?
                    .into_pages();

                let mut rows = Vec::new();
                let mut total_ru = 0.0_f64;
                let mut total_bytes: u64 = 0;
                let mut last_activity_id = None;
                let mut last_session_token = None;
                let mut continuation_token = None;
                let max_bytes = conn_cfg.default_max_bytes;
                let max_rows = conn_cfg.default_max_rows;

                while let Some(page) = pages.try_next().await.map_err(classify_cosmos_error)? {
                    if let Some(rc) = parse_ru(page.headers()) {
                        total_ru += rc;
                    }
                    if let Some(aid) = page.headers().activity_id() {
                        last_activity_id = Some(aid.to_string());
                    }
                    if let Some(st) = page.headers().session_token() {
                        last_session_token = Some(st.to_string());
                    }
                    continuation_token = page.headers().continuation().map(ToString::to_string);
                    for item in page.items() {
                        if let Some(cap) = max_rows
                            && rows.len() >= cap
                        {
                            return Err(ConnectorError::config(format!(
                                "Cosmos DB query_items exceeded max_rows ({cap})"
                            )));
                        }
                        let encoded_len = serde_json::to_vec(item)
                            .map_err(|e| {
                                ConnectorError::config(format!(
                                    "failed to measure Cosmos row size: {e}"
                                ))
                            })?
                            .len() as u64;
                        total_bytes = total_bytes.saturating_add(encoded_len);
                        if total_bytes > max_bytes {
                            return Err(ConnectorError::config(format!(
                                "Cosmos DB query_items exceeded max_bytes ({max_bytes})"
                            )));
                        }
                        rows.push(item.clone());
                    }
                    if cfg.max_item_count.is_some() && continuation_token.is_some() {
                        break;
                    }
                }

                let mut meta = Map::new();
                meta.insert(
                    "operation".to_string(),
                    Value::String("query_items".to_string()),
                );
                meta.insert("request_charge".to_string(), json!(total_ru));
                if let Some(ref aid) = last_activity_id {
                    meta.insert("activity_id".to_string(), Value::String(aid.clone()));
                }
                if let Some(ref st) = last_session_token {
                    meta.insert("session_token".to_string(), Value::String(st.clone()));
                }
                if let Some(ref ct) = continuation_token {
                    meta.insert("continuation_token".to_string(), Value::String(ct.clone()));
                }
                Ok(ProtocolResponse {
                    status_code: 200,
                    body_json: Some(json!({
                        "row_count": rows.len(),
                        "rows": rows,
                        "request_charge": total_ru,
                        "activity_id": last_activity_id,
                        "session_token": last_session_token,
                        "continuation_token": continuation_token,
                    })),
                    body_text: None,
                    body_bytes: None,
                    headers: HashMap::new(),
                    latency_ms: start.elapsed().as_millis() as u64,
                    meta: Value::Object(meta),
                })
            }
            "create_item" | "create" => {
                let doc = require_item_doc(step, &cfg, ctx)?;
                let id = extract_doc_id(&doc)?;
                let pk = require_partition_key(&cfg, ctx)?;
                let opts = build_write_options(&cfg, ctx, content_on_write)?;
                let resp = container
                    .create_item(pk, &id, &doc, Some(opts))
                    .await
                    .map_err(classify_cosmos_error)?;
                item_write_response("create_item", resp, content_on_write, start)
            }
            "upsert_item" | "upsert" => {
                let doc = require_item_doc(step, &cfg, ctx)?;
                let id = extract_doc_id(&doc)?;
                let pk = require_partition_key(&cfg, ctx)?;
                let opts = build_write_options(&cfg, ctx, content_on_write)?;
                let resp = container
                    .upsert_item(pk, &id, &doc, Some(opts))
                    .await
                    .map_err(classify_cosmos_error)?;
                item_write_response("upsert_item", resp, content_on_write, start)
            }
            "replace_item" | "replace" => {
                let doc = require_item_doc(step, &cfg, ctx)?;
                let id = cfg
                    .id
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(|raw| try_interp(ctx, raw))
                    .transpose()?
                    .map(Ok)
                    .unwrap_or_else(|| extract_doc_id(&doc))?;
                let pk = require_partition_key(&cfg, ctx)?;
                let opts = build_write_options(&cfg, ctx, content_on_write)?;
                let resp = container
                    .replace_item(pk, &id, &doc, Some(opts))
                    .await
                    .map_err(classify_cosmos_error)?;
                item_write_response("replace_item", resp, content_on_write, start)
            }
            "patch_item" | "patch" => {
                let id = require_item_id(&cfg, ctx)?;
                let pk = require_partition_key(&cfg, ctx)?;
                let ops = cfg.patch_operations.as_deref().unwrap_or(&[]);
                let instructions =
                    build_patch_instructions(ops, cfg.filter_predicate.as_deref(), ctx)?;
                let op_opts = OperationOptionsBuilder::new()
                    .with_throttling_retry_options(
                        ThrottlingRetryOptionsBuilder::new()
                            .with_max_retry_count(0)
                            .build(),
                    )
                    .with_content_response_on_write(ContentResponseOnWrite::from(content_on_write))
                    .build();
                let mut opts = PatchItemOptions::default()
                    .with_operation_options(op_opts)
                    .with_max_attempts(NonZeroU8::new(5).expect("5 is non-zero"));
                if let Some(strat) = cfg
                    .patch_strategy
                    .as_deref()
                    .map(|s| s.trim().to_ascii_lowercase())
                {
                    let parsed = match strat.as_str() {
                        "auto" => PatchStrategy::Auto,
                        "server_side" => PatchStrategy::ServerSide,
                        "client_side" => PatchStrategy::ClientSide,
                        other => {
                            return Err(ConnectorError::config(format!(
                                "invalid cosmos.patch_strategy '{other}': expected auto, server_side, or client_side"
                            )));
                        }
                    };
                    opts = opts.with_strategy(parsed);
                }
                if let Some(im) = cfg
                    .if_match
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    opts =
                        opts.with_precondition(Precondition::IfMatch(try_interp(ctx, im)?.into()));
                }
                if let Some(st) = cfg
                    .session_token
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    opts = opts.with_session_token(SessionToken::from(try_interp(ctx, st)?));
                }
                let resp = container
                    .patch_item(pk, &id, instructions, Some(opts))
                    .await
                    .map_err(classify_cosmos_error)?;
                item_write_response("patch_item", resp, content_on_write, start)
            }
            "delete_item" | "delete" => {
                let id = require_item_id(&cfg, ctx)?;
                let pk = require_partition_key(&cfg, ctx)?;
                let opts = build_write_options(&cfg, ctx, false)?;
                let resp = container
                    .delete_item(pk, &id, Some(opts))
                    .await
                    .map_err(classify_cosmos_error)?;
                let status = u16::from(resp.status().status_code());
                let meta = headers_to_meta(resp.headers(), "delete_item");
                Ok(ProtocolResponse {
                    status_code: status,
                    body_json: Some(json!({
                        "row_count": 0,
                        "rows_affected": 1,
                        "rows": [],
                        "request_charge": parse_ru(resp.headers()),
                        "activity_id": resp.headers().activity_id().map(ToString::to_string),
                        "etag": resp.headers().etag().map(ToString::to_string),
                        "session_token": resp.headers().session_token().map(ToString::to_string),
                    })),
                    body_text: None,
                    body_bytes: None,
                    headers: HashMap::new(),
                    latency_ms: start.elapsed().as_millis() as u64,
                    meta,
                })
            }
            "transactional_batch" | "batch" => {
                let pk = require_partition_key(&cfg, ctx)?;
                let ops = cfg.batch_operations.as_deref().unwrap_or(&[]);
                let batch = build_batch(pk, ops, ctx)?;
                let op_opts = OperationOptionsBuilder::new()
                    .with_throttling_retry_options(
                        ThrottlingRetryOptionsBuilder::new()
                            .with_max_retry_count(0)
                            .build(),
                    )
                    .with_content_response_on_write(ContentResponseOnWrite::from(content_on_write))
                    .build();
                let resp = container
                    .execute_transactional_batch(
                        batch,
                        Some(BatchOptions::default().with_operation_options(op_opts)),
                    )
                    .await
                    .map_err(classify_cosmos_error)?;
                let status = u16::from(resp.status().status_code());
                let meta = headers_to_meta(resp.headers(), "transactional_batch");
                let batch_ru = parse_ru(resp.headers());
                let activity_id = resp.headers().activity_id().map(ToString::to_string);
                let session_token = resp.headers().session_token().map(ToString::to_string);
                let model = resp.into_model().map_err(classify_cosmos_error)?;

                if let Some(culprit) = model
                    .results()
                    .iter()
                    .find(|op| !op.is_success() && op.status_code() != 424)
                {
                    let code = culprit.status_code();
                    let sub = culprit
                        .substatus_code()
                        .map(|s| format!(" (substatus {s})"))
                        .unwrap_or_default();
                    let msg =
                        format!("Cosmos DB transactional_batch rolled back (HTTP {code}{sub})");
                    return Err(match code {
                        429 => ConnectorError::rate_limited(PROTOCOL_NAME, None, msg),
                        408 => ConnectorError::timeout(PROTOCOL_NAME, None, msg),
                        401 | 403 => ConnectorError::auth(PROTOCOL_NAME, false, msg),
                        500..=599 => ConnectorError::transport(PROTOCOL_NAME, msg, None),
                        _ => ConnectorError::protocol(PROTOCOL_NAME, Some(code), msg),
                    });
                }

                let mut rows = Vec::new();
                let mut op_results = Vec::with_capacity(model.results().len());
                for item in model.results() {
                    let body = item
                        .resource_body()
                        .and_then(|raw| serde_json::from_str::<Value>(raw.get()).ok());
                    if let Some(ref b) = body {
                        rows.push(b.clone());
                    }
                    op_results.push(json!({
                        "status_code": item.status_code(),
                        "success": item.is_success(),
                        "request_charge": item.request_charge(),
                        "etag": item.etag(),
                        "item": body,
                    }));
                }

                Ok(ProtocolResponse {
                    status_code: status,
                    body_json: Some(json!({
                        "row_count": rows.len(),
                        "rows_affected": op_results.len(),
                        "rows": rows,
                        "batch_results": op_results,
                        "request_charge": batch_ru,
                        "activity_id": activity_id,
                        "session_token": session_token,
                    })),
                    body_text: None,
                    body_bytes: None,
                    headers: HashMap::new(),
                    latency_ms: start.elapsed().as_millis() as u64,
                    meta,
                })
            }
            other => Err(ConnectorError::config(format!(
                "unsupported Cosmos DB operation '{other}': expected read_item, query_items, create_item, upsert_item, replace_item, patch_item, delete_item, transactional_batch, or noop"
            ))),
        }
    }
}

fn item_write_response(
    op: &str,
    resp: azure_data_cosmos::models::ItemResponse,
    content_on_write: bool,
    start: Instant,
) -> ConnectorResult<ProtocolResponse> {
    let status = u16::from(resp.status().status_code());
    let meta = headers_to_meta(resp.headers(), op);
    let ru = parse_ru(resp.headers());
    let activity_id = resp.headers().activity_id().map(ToString::to_string);
    let etag = resp.headers().etag().map(ToString::to_string);
    let session_token = resp.headers().session_token().map(ToString::to_string);
    let (rows, item_val) = if content_on_write {
        match resp.into_model::<Value>() {
            Ok(doc) => (vec![doc.clone()], Some(doc)),
            Err(_) => (Vec::new(), None),
        }
    } else {
        (Vec::new(), None)
    };
    Ok(ProtocolResponse {
        status_code: status,
        body_json: Some(json!({
            "row_count": rows.len(),
            "rows_affected": 1,
            "rows": rows,
            "item": item_val,
            "request_charge": ru,
            "activity_id": activity_id,
            "etag": etag,
            "session_token": session_token,
        })),
        body_text: None,
        body_bytes: None,
        headers: HashMap::new(),
        latency_ms: start.elapsed().as_millis() as u64,
        meta,
    })
}
