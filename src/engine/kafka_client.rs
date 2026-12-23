//! One security configuration and token cache per broker identity.
//! Only the producer is shared. Partition assignments belong to individual readers.
use super::connector_common::{PoolKey, fingerprint};
use super::context::VuContext;
use super::error::{ConnectorError, ConnectorResult, classify_rdkafka_error};
use crate::profiles::{
    ConnectionProtocol,
    kafka::{Sasl, TokenProvider},
    oauth::required,
};
use anyhow::{Result, anyhow, bail, ensure};

use rdkafka::{
    ClientConfig, ClientContext,
    client::OAuthToken,
    consumer::{BaseConsumer, ConsumerContext},
    message::{Header, OwnedHeaders},
    producer::{FutureProducer, FutureRecord, Producer, PurgeConfig},
};

use std::{
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};

#[derive(Clone, Default)]
pub(crate) struct Identity {
    provider: Option<Arc<TokenProvider>>,
    runtime: Option<tokio::runtime::Handle>,
    cached: Arc<tokio::sync::Mutex<Option<(String, i64, i64)>>>,
    failure: Arc<Mutex<Option<String>>>,
}
impl Identity {
    async fn token(&self) -> Result<OAuthToken> {
        let provider = self
            .provider
            .as_ref()
            .ok_or_else(|| anyhow!("missing Kafka token provider"))?;
        let mut cache = self.cached.lock().await;
        let now = chrono::Utc::now().timestamp_millis();
        if let Some((token, expires, _)) = cache.as_ref().filter(|(_, _, refresh)| *refresh > now) {
            // The cache expires before the actual token. The broker receives the full lifetime.
            return Ok(OAuthToken {
                token: token.clone(),
                principal_name: "atlasuri".into(),
                lifetime_ms: *expires,
            });
        }
        let (token, expires) = tokio::time::timeout(Duration::from_secs(10), provider.fetch())
            .await
            .map_err(|_| anyhow!("Kafka token request timed out"))??;
        ensure!(
            expires > chrono::Utc::now().timestamp_millis() && !token.is_empty(),
            "Kafka token is empty or expired"
        );
        *cache = Some((token.clone(), expires, now + (expires - now) / 4 * 3));
        Ok(OAuthToken {
            token,
            principal_name: "atlasuri".into(),
            lifetime_ms: expires,
        })
    }
    // librdkafka calls this on a native producer thread or a blocking consumer worker.
    #[hotpath::measure]
    fn refresh(&self) -> Result<OAuthToken> {
        let runtime = self
            .runtime
            .clone()
            .unwrap_or_else(super::manager::multi_thread_runtime_handle);
        tokio::task::block_in_place(|| runtime.block_on(self.token()))
    }
}
impl ClientContext for Identity {
    const ENABLE_REFRESH_OAUTH_TOKEN: bool = true;
    fn generate_oauth_token(
        &self,
        _: Option<&str>,
    ) -> Result<OAuthToken, Box<dyn std::error::Error>> {
        let token = self.refresh();
        *self.failure.lock().unwrap_or_else(|e| e.into_inner()) =
            token.as_ref().err().map(ToString::to_string);
        token.map_err(|e| e.to_string().into())
    }
    fn log(&self, _: rdkafka::config::RDKafkaLogLevel, _: &str, _: &str) {}
    fn error(&self, err: rdkafka::error::KafkaError, _: &str) {
        tracing::debug!(code=?err.rdkafka_error_code(),"Kafka client error");
    }
}
impl ConsumerContext for Identity {}

pub(crate) struct KafkaClient {
    pub cache_key: PoolKey,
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
        cfg.set("group.id", format!("atlasuri-{}", uuid::Uuid::new_v4()))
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
        if let Some(error) = self
            .identity
            .failure
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
        {
            bail!("Kafka token refresh failed: {error}");
        }
        Ok(())
    }
    pub fn shutdown(&self) {
        if let Some(p) = self.producer.get()
            && p.flush(Duration::from_secs(1)).is_err()
        {
            p.purge(PurgeConfig::default().queue().inflight());
        }
    }
    #[hotpath::measure]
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
            .headers(headers)
            .payload(body);
        let delivery = self
            .producer
            .get()
            .ok_or_else(|| ConnectorError::transport("kafka", "Kafka producer unavailable", None))?
            .send(record, Duration::from_secs(5));
        tokio::pin!(delivery);
        loop {
            tokio::select! {
                result = &mut delivery => {
                    result.map_err(|(e, _)| {
                        let msg = format!("Kafka delivery failed ({:?})", e.rdkafka_error_code());
                        classify_rdkafka_error(e, msg)
                    })?;
                    return Ok(());
                }
                _ = tokio::time::sleep(Duration::from_millis(100)), if self.identity.provider.is_some() => {
                    if let Err(err) = self.check_token() {
                        return Err(ConnectorError::auth("kafka", false, err.to_string()));
                    }
                }
            }
        }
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
            if provider.credential.as_deref() == Some("workload_identity") {
                for (field, name) in [
                    (&mut provider.client_id, "AZURE_CLIENT_ID"),
                    (&mut provider.tenant_id, "AZURE_TENANT_ID"),
                    (&mut provider.token_file_path, "AZURE_FEDERATED_TOKEN_FILE"),
                ] {
                    if field.is_none() {
                        *field = std::env::var(name).ok().filter(|v| !v.trim().is_empty());
                    }
                    ensure!(
                        field.as_ref().is_some_and(|v| !v.trim().is_empty()),
                        "workload identity requires {name} or the matching profile field"
                    );
                }
            }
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
            "OAUTHBEARER" => {
                identity.provider = Some(Arc::new(
                    sasl.token_provider
                        .ok_or_else(|| anyhow!("missing Kafka token provider"))?,
                ));
                identity.runtime = Some(super::manager::multi_thread_runtime_handle());
            }
            _ => {
                cfg.set("sasl.username", required(&sasl.username)?)
                    .set("sasl.password", required(&sasl.password)?);
            }
        }
    }
    let cache_key = PoolKey::Kafka(fingerprint((
        cfg.config_map(),
        identity.provider.as_deref(),
    )));
    let client = KafkaClient {
        config: cfg,
        identity,
        cache_key,
        producer: OnceLock::new(),
    };
    let client = ctx.pools().kafka_client(client).await?;
    if client.identity.provider.is_some() {
        client.identity.token().await?;
    }
    Ok((client, profile.and_then(|p| p.topic.clone())))
}

#[cfg(test)]
mod workload_tests {
    use super::*;
    use crate::profiles::oauth::make_workload_credential;
    use azure_core::credentials::TokenCredential;
    use azure_core::http::{
        AsyncRawResponse, Body, ClientOptions, HttpClient, Request, StatusCode, Transport,
        headers::Headers,
    };
    use azure_identity::ClientAssertionCredentialOptions;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Debug)]
    struct FakeIssuer {
        calls: Arc<AtomicUsize>,
    }
    #[async_trait::async_trait]
    impl HttpClient for FakeIssuer {
        async fn execute_request(&self, request: &Request) -> azure_core::Result<AsyncRawResponse> {
            assert!(request.url().path().ends_with("/tenant/oauth2/v2.0/token"));
            let Body::Bytes(body) = request.body() else {
                panic!("expected form body")
            };
            let data: std::collections::HashMap<String, String> =
                url::form_urlencoded::parse(body).into_owned().collect();
            assert_eq!(data["client_id"], "client");
            assert_eq!(data["client_assertion"], "federated-secret");
            assert_eq!(data["scope"], "https://eventhubs.azure.net/.default");
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(AsyncRawResponse::from_bytes(
                StatusCode::Ok,
                Headers::new(),
                r#"{"access_token":"fake-token","expires_in":3600,"token_type":"Bearer"}"#,
            ))
        }
    }
    #[tokio::test]
    async fn workload_identity_exchanges_the_projected_token_and_caches_the_result() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("token");
        std::fs::write(&path, "federated-secret").unwrap();
        let p = TokenProvider {
            kind: "azure_entra".into(),
            credential: Some("workload_identity".into()),
            client_id: Some("client".into()),
            tenant_id: Some("tenant".into()),
            token_file_path: Some(path.to_string_lossy().into_owned()),
            ..Default::default()
        };
        let calls = Arc::new(AtomicUsize::new(0));
        let options = ClientAssertionCredentialOptions {
            client_options: ClientOptions {
                transport: Some(Transport::new(Arc::new(FakeIssuer {
                    calls: calls.clone(),
                }))),
                ..Default::default()
            },
        };
        let credential = make_workload_credential(&p, options).unwrap();
        for _ in 0..2 {
            let token = credential
                .get_token(&["https://eventhubs.azure.net/.default"], None)
                .await
                .unwrap();
            assert_eq!(token.token.secret(), "fake-token");
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn token_callback_caches_valid_tokens_and_reports_expired_tokens() {
        let identity = Identity {
            provider: Some(Arc::new(TokenProvider {
                kind: "static".into(),
                token: Some("secret-token".into()),
                expires_at_ms: Some(chrono::Utc::now().timestamp_millis() + 60_000),
                ..Default::default()
            })),
            ..Default::default()
        };
        let first = identity.generate_oauth_token(None).unwrap();
        let second = identity.generate_oauth_token(None).unwrap();
        assert_eq!(first.token, second.token);
        assert_eq!(first.lifetime_ms, second.lifetime_ms);
        let invalid = Identity {
            provider: Some(Arc::new(TokenProvider {
                kind: "static".into(),
                token: Some("secret-token".into()),
                expires_at_ms: Some(0),
                ..Default::default()
            })),
            ..Default::default()
        };
        let error = invalid
            .generate_oauth_token(None)
            .err()
            .expect("expected expired token")
            .to_string();
        assert!(error.contains("expired"));
        assert!(!error.contains("secret-token"));
        assert!(
            invalid
                .failure
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .contains("expired")
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn oidc_callback_reports_http_failure_without_leaking_credentials() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let issuer = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0; 2048];
            let n = socket.read(&mut request).await.unwrap();
            assert!(request[..n].starts_with(b"POST /token"));
            socket.write_all(b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 11\r\nConnection: close\r\n\r\nsecret-body").await.unwrap();
        });
        let identity = Identity {
            provider: Some(Arc::new(TokenProvider {
                kind: "oidc_client_credentials".into(),
                token_url: Some(format!("http://{addr}/token")),
                client_id: Some("client".into()),
                client_secret: Some("private-password".into()),
                ..Default::default()
            })),
            runtime: Some(tokio::runtime::Handle::current()),
            ..Default::default()
        };
        let callback = identity.clone();
        let error = tokio::task::spawn_blocking(move || {
            callback
                .generate_oauth_token(None)
                .err()
                .unwrap()
                .to_string()
        })
        .await
        .unwrap();
        assert!(error.contains("HTTP 401"), "{error}");
        assert!(!error.contains("secret-body") && !error.contains("private-password"));
        assert_eq!(
            identity.failure.lock().unwrap().as_deref(),
            Some(error.as_str())
        );
        issuer.await.unwrap();
    }

    #[test]
    fn invalid_projected_token_path_fails_without_disclosing_secrets() {
        let p = TokenProvider {
            kind: "azure_entra".into(),
            credential: Some("workload_identity".into()),
            client_id: Some("client".into()),
            tenant_id: Some("tenant".into()),
            token_file_path: Some("/missing/federated-token".into()),
            ..Default::default()
        };
        let result = make_workload_credential(&p, Default::default());
        assert!(result.is_err());
        assert!(
            !result
                .err()
                .unwrap()
                .to_string()
                .contains("/missing/federated-token")
        );
    }
}
