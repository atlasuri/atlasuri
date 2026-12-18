//! One security configuration and token cache per broker identity.
//! Only the producer is shared. Partition assignments belong to individual readers.
use super::context::VuContext;
use super::error::{ConnectorError, ConnectorResult, classify_rdkafka_error};
use crate::profiles::{
    ConnectionProtocol,
    kafka::{Sasl, TokenProvider},
};
use anyhow::{Result, anyhow, bail, ensure};
use azure_core::credentials::{Secret, SecretBytes, TokenCredential};
use azure_identity::*;
use rdkafka::{
    ClientConfig, ClientContext,
    client::OAuthToken,
    consumer::{BaseConsumer, ConsumerContext},
    message::{Header, OwnedHeaders},
    producer::{FutureProducer, FutureRecord},
};
use sha2::{Digest, Sha256};
use std::{
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

fn required(value: &Option<String>) -> Result<String> {
    value
        .clone()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| anyhow!("missing Kafka credential field"))
}

impl TokenProvider {
    async fn fetch(&self) -> Result<(String, i64)> {
        let now = chrono::Utc::now().timestamp_millis();
        match self.kind.as_str() {
            "static" => Ok((
                required(&self.token)?,
                self.expires_at_ms.unwrap_or(now + 3_600_000),
            )),
            "aws_msk_iam" => aws_msk_iam_sasl_signer::generate_auth_token(
                aws_types::region::Region::new(required(&self.region)?),
            )
            .await
            .map_err(|e| anyhow!("MSK signing failed: {e}")),
            "oidc_client_credentials" => {
                let url = url::Url::parse(&required(&self.token_url)?)?;
                ensure!(
                    url.scheme() == "https"
                        || matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]")),
                    "OIDC requires HTTPS"
                );
                let mut form = vec![("grant_type", "client_credentials")];
                if let Some(scope) = &self.scope {
                    form.push(("scope", scope));
                }
                let data: serde_json::Value = reqwest::Client::builder()
                    .no_proxy()
                    .redirect(reqwest::redirect::Policy::none())
                    .build()?
                    .post(url)
                    .basic_auth(
                        required(&self.client_id)?,
                        Some(required(&self.client_secret)?),
                    )
                    .form(&form)
                    .send()
                    .await?
                    .error_for_status()?
                    .json()
                    .await?;
                let token = data["access_token"]
                    .as_str()
                    .ok_or_else(|| anyhow!("missing access_token"))?;
                let expiry = data["expires_in"]
                    .as_i64()
                    .and_then(|n| n.checked_mul(1000))
                    .and_then(|n| now.checked_add(n))
                    .ok_or_else(|| anyhow!("invalid expires_in"))?;
                Ok((token.to_owned(), expiry))
            }
            "azure_entra" => {
                let credential: Arc<dyn TokenCredential> = match self.credential.as_deref() {
                    Some("client_secret") => ClientSecretCredential::new(
                        &required(&self.tenant_id)?,
                        required(&self.client_id)?,
                        Secret::new(required(&self.client_secret)?),
                        None,
                    )?,
                    Some("client_certificate") => {
                        let bytes = tokio::fs::read(required(&self.certificate_path)?).await?;
                        let options = ClientCertificateCredentialOptions {
                            password: self.certificate_password.clone().map(Secret::new),
                            ..Default::default()
                        };
                        ClientCertificateCredential::new(
                            required(&self.tenant_id)?,
                            required(&self.client_id)?,
                            SecretBytes::new(bytes),
                            Some(options),
                        )?
                    }
                    Some("managed_identity") => {
                        let options = ManagedIdentityCredentialOptions {
                            user_assigned_id: self.client_id.clone().map(UserAssignedId::ClientId),
                            ..Default::default()
                        };
                        ManagedIdentityCredential::new(Some(options))?
                    }
                    Some("workload_identity") => {
                        let options = WorkloadIdentityCredentialOptions {
                            client_id: self.client_id.clone(),
                            tenant_id: self.tenant_id.clone(),
                            token_file_path: self.token_file_path.clone().map(Into::into),
                            ..Default::default()
                        };
                        WorkloadIdentityCredential::new(Some(options))?
                    }
                    Some("azure_cli") => AzureCliCredential::new(None)?,
                    _ => bail!("invalid Entra credential"),
                };
                let token = credential
                    .get_token(
                        &[self
                            .scope
                            .as_deref()
                            .unwrap_or("https://eventhubs.azure.net/.default")],
                        None,
                    )
                    .await?;
                Ok((
                    token.token.secret().to_owned(),
                    token.expires_on.unix_timestamp() * 1000,
                ))
            }
            _ => bail!("unknown token provider"),
        }
    }
}

#[derive(Clone, Default)]
pub(crate) struct Identity {
    provider: Option<Arc<TokenProvider>>,
    cached: Arc<Mutex<Option<(String, i64, i64)>>>,
    failed: Arc<AtomicBool>,
}
impl Identity {
    // librdkafka invokes this synchronous callback from its polling thread.
    fn refresh(&self) -> Option<OAuthToken> {
        let provider = self.provider.as_ref()?;
        let mut cache = self.cached.lock().ok()?;
        let now = chrono::Utc::now().timestamp_millis();
        if cache.as_ref().is_none_or(|(_, _, refresh)| now >= *refresh) {
            let provider = provider.clone();
            let (token, expires) = std::thread::spawn(move || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .ok()?;
                rt.block_on(async {
                    tokio::time::timeout(Duration::from_secs(10), provider.fetch())
                        .await
                        .ok()?
                        .ok()
                })
            })
            .join()
            .ok()??;
            if expires <= chrono::Utc::now().timestamp_millis() || token.is_empty() {
                return None;
            }
            *cache = Some((token, expires, now + (expires - now) / 4 * 3));
        }
        let (token, expires, _) = cache.as_ref()?;
        Some(OAuthToken {
            token: token.clone(),
            principal_name: "evento".into(),
            lifetime_ms: *expires,
        })
    }
}
impl ClientContext for Identity {
    const ENABLE_REFRESH_OAUTH_TOKEN: bool = true;
    fn generate_oauth_token(
        &self,
        _: Option<&str>,
    ) -> Result<OAuthToken, Box<dyn std::error::Error>> {
        let token = self.refresh();
        self.failed.store(token.is_none(), Ordering::Release);
        token.ok_or_else(|| "Kafka token refresh failed".into())
    }
    fn log(&self, _: rdkafka::config::RDKafkaLogLevel, _: &str, _: &str) {}
    fn error(&self, err: rdkafka::error::KafkaError, _: &str) {
        tracing::debug!(code=?err.rdkafka_error_code(),"Kafka client error");
    }
}
impl ConsumerContext for Identity {}

pub(crate) struct KafkaClient {
    pub cache_key: String,
    config: ClientConfig,
    identity: Identity,
    producer: OnceLock<FutureProducer<Identity>>,
}
impl std::fmt::Debug for KafkaClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("KafkaClient")
    }
}
pub(crate) type Reader = BaseConsumer<Identity>;
impl KafkaClient {
    pub fn reader(&self, wait: Duration) -> Result<Reader> {
        let mut cfg = self.config.clone();
        // The high-level assignment API requires a local group id. With assign()
        // and commits disabled, no JoinGroup or OffsetCommit request is sent.
        cfg.set("group.id", format!("evento-{}", uuid::Uuid::new_v4()))
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .set("allow.auto.create.topics", "false")
            .set("auto.offset.reset", "error")
            .set("enable.partition.eof", "true")
            .set("fetch.wait.max.ms", wait.as_millis().to_string())
            .set("fetch.error.backoff.ms", "50")
            .set("queued.max.messages.kbytes", "4096");
        let reader: Reader = cfg
            .create_with_context(self.identity.clone())
            .map_err(|e| anyhow!("Kafka reader configuration failed: {e}"))?;
        if self.identity.provider.is_some() {
            let _ = reader.poll(Duration::from_millis(50));
        }
        self.check_token()?;
        Ok(reader)
    }
    pub fn check_token(&self) -> Result<()> {
        ensure!(
            !self.identity.failed.load(Ordering::Acquire),
            "Kafka token refresh failed"
        );
        Ok(())
    }
    pub async fn produce(&self, topic: &str, body: &str) -> ConnectorResult<()> {
        if self.producer.get().is_none() {
            let producer = self
                .config
                .create_with_context(self.identity.clone())
                .map_err(|e| {
                    ConnectorError::config(format!("Kafka producer configuration failed: {e}"))
                })?;
            let _ = self.producer.set(producer);
        }
        let mut headers = OwnedHeaders::new();
        for (key, value) in crate::telemetry::current_trace_headers() {
            headers = headers.insert(Header {
                key: &key,
                value: Some(value.as_str()),
            });
        }
        let record = FutureRecord::<(), _>::to(topic)
            .partition(0)
            .headers(headers)
            .payload(body);
        self.producer
            .get()
            .ok_or_else(|| ConnectorError::transport("kafka", "Kafka producer unavailable", None))?
            .send(record, Duration::from_secs(5))
            .await
            .map_err(|(e, _)| {
                let msg = format!("Kafka delivery failed ({:?})", e.rdkafka_error_code());
                classify_rdkafka_error(e, msg)
            })?;
        Ok(())
    }
}

pub(crate) async fn resolve(
    ctx: &VuContext,
    connection: Option<&str>,
    endpoint: Option<&str>,
    tls: Option<&str>,
) -> Result<(Arc<KafkaClient>, Option<String>)> {
    let pm = ctx.pool_manager.as_ref();
    let effective = pm
        .map(|p| p.resolve_profiles(connection, None, tls, &ctx.profile_defaults))
        .transpose()?;
    let profile = effective
        .as_ref()
        .and_then(|e| e.connection.as_ref())
        .map(|v| &v.spec);
    let mut settings = profile.map(|v| v.kafka.clone()).unwrap_or_default();
    let eventhub = profile.is_some_and(|p| p.protocol == ConnectionProtocol::EventHub);
    if let Some(p) = profile {
        ensure!(
            matches!(
                p.protocol,
                ConnectionProtocol::Kafka | ConnectionProtocol::EventHub
            ),
            "expected Kafka or Event Hubs connection"
        );
        settings.validate(eventhub)?;
    }
    if let Some(pm) = pm {
        for secret in settings.secrets().into_iter().flatten() {
            *secret = pm.resolver.resolve_str(secret).await?;
        }
    }
    let brokers = if eventhub {
        settings.security_protocol = Some("SASL_SSL".into());
        settings.sasl = Some(if let Some(password) = settings.connection_string.take() {
            Sasl {
                mechanism: "PLAIN".into(),
                username: Some("$ConnectionString".into()),
                password: Some(password),
                ..Default::default()
            }
        } else {
            let mut provider = settings
                .azure_entra
                .take()
                .ok_or_else(|| anyhow!("missing azure_entra"))?;
            provider.kind = "azure_entra".into();
            Sasl {
                mechanism: "OAUTHBEARER".into(),
                token_provider: Some(provider),
                ..Default::default()
            }
        });
        format!(
            "{}.servicebus.windows.net:9093",
            required(&settings.namespace)?
        )
    } else if let Some(brokers) = profile.and_then(|p| p.brokers.as_ref()) {
        brokers.join(",")
    } else {
        ctx.interpolate(
            connection
                .or(endpoint)
                .ok_or_else(|| anyhow!("Kafka protocol requires an endpoint (brokers)"))?,
        )
    };
    let mut cfg = ClientConfig::new();
    let protocol = settings.security_protocol.as_deref().unwrap_or("PLAINTEXT");
    cfg.set("bootstrap.servers", brokers)
        .set("security.protocol", protocol)
        .set("socket.timeout.ms", "5000")
        .set("reconnect.backoff.ms", "50")
        .set("reconnect.backoff.max.ms", "500");
    if let Some(tls) = effective.as_ref().and_then(|e| e.tls.as_ref()) {
        ensure!(
            protocol.ends_with("SSL"),
            "Kafka TLS requires SSL or SASL_SSL"
        );
        let material = tls
            .spec
            .load_resolved_material(&pm.ok_or_else(|| anyhow!("missing TLS resolver"))?.resolver)
            .await?;
        for (key, value) in [
            ("ssl.ca.pem", material.ca_pem),
            ("ssl.certificate.pem", material.client_cert_pem),
            ("ssl.key.pem", material.client_key_pem),
        ] {
            if let Some(bytes) = value {
                cfg.set(
                    key,
                    String::from_utf8(bytes).map_err(|_| anyhow!("invalid PEM"))?,
                );
            }
        }
        if material.insecure_skip_verify {
            tracing::warn!("Kafka TLS verification disabled. Use only in development.");
            cfg.set("enable.ssl.certificate.verification", "false")
                .set("ssl.endpoint.identification.algorithm", "none");
        }
    } else {
        ensure!(tls.is_none(), "Kafka TLS profile unavailable");
    }
    if let Some(path) = &settings.pkcs12_path {
        ensure!(protocol.ends_with("SSL"), "PKCS#12 requires TLS");
        cfg.set("ssl.keystore.location", path).set(
            "ssl.keystore.password",
            required(&settings.pkcs12_password)?,
        );
    }
    let mut identity = Identity::default();
    if let Some(sasl) = settings.sasl {
        cfg.set("sasl.mechanism", &sasl.mechanism);
        match sasl.mechanism.as_str() {
            "GSSAPI" => {
                ensure!(
                    cfg!(feature = "kafka-gssapi"),
                    "GSSAPI requires the kafka-gssapi feature"
                );
                cfg.set(
                    "sasl.kerberos.service.name",
                    sasl.service_name.as_deref().unwrap_or("kafka"),
                );
                if let Some(keytab) = sasl.keytab {
                    let principal = required(&sasl.principal)?;
                    ensure!(
                        [&principal, &keytab].iter().all(|s| s
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b"/._-@".contains(&b))),
                        "invalid Kerberos principal or keytab path"
                    );
                    cfg.set("sasl.kerberos.principal", principal)
                        .set("sasl.kerberos.keytab", keytab);
                } else {
                    cfg.set("sasl.kerberos.min.time.before.relogin", "0");
                }
            }
            "OAUTHBEARER" => identity.provider = sasl.token_provider.map(Arc::new),
            _ => {
                cfg.set("sasl.username", required(&sasl.username)?)
                    .set("sasl.password", required(&sasl.password)?);
            }
        }
    }
    let cache_key = hex::encode(Sha256::digest(serde_json::to_vec(&(
        cfg.config_map(),
        identity.provider.as_deref(),
    ))?));
    let client = KafkaClient {
        config: cfg,
        identity,
        cache_key,
        producer: OnceLock::new(),
    };
    let client = if let Some(pm) = pm {
        pm.kafka_client(client).await
    } else {
        Arc::new(client)
    };
    Ok((client, profile.and_then(|p| p.topic.clone())))
}
