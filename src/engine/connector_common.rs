//! Shared connection identity and TLS policy. Pool keys never retain credential strings.
use crate::profiles::{HttpCookieMode, PoolConfig, ResolvedTlsMaterial};
use anyhow::{Context, Result, ensure};
use rustls::{
    ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme,
    client::{
        WebPkiServerVerifier,
        danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    },
    crypto::{WebPkiSupportedAlgorithms, verify_tls12_signature, verify_tls13_signature},
    pki_types::{CertificateDer, ServerName, UnixTime},
};
use sha2::{Digest, Sha256};
use std::{
    hash::{Hash, Hasher},
    sync::{Arc, OnceLock},
    time::Duration,
};

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Fingerprint([u8; 32]);

impl std::fmt::Debug for Fingerprint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("[REDACTED]")
    }
}

// Hash structured fields, including option discriminants and sequence lengths.
// Keys only live in memory. Their representation need not be stable across versions.
pub(crate) fn fingerprint(value: impl Hash) -> Fingerprint {
    struct DigestWriter(Sha256);
    impl Hasher for DigestWriter {
        fn write(&mut self, bytes: &[u8]) {
            self.0.update(bytes);
        }
        fn finish(&self) -> u64 {
            let digest = self.0.clone().finalize();
            u64::from_be_bytes(digest[..8].try_into().unwrap())
        }
    }
    let mut writer = DigestWriter(Sha256::new());
    value.hash(&mut writer);
    Fingerprint(writer.0.finalize().into())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TlsFingerprint(pub(crate) Fingerprint);

impl From<&ResolvedTlsMaterial> for TlsFingerprint {
    fn from(material: &ResolvedTlsMaterial) -> Self {
        Self(fingerprint(material))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum PoolKey {
    Http {
        tls: Option<TlsFingerprint>,
        pool: Option<PoolConfig>,
        timeout: Option<Duration>,
        cookies: HttpCookieMode,
        proxy: Fingerprint,
    },
    HttpLimit(Fingerprint),
    Postgres {
        endpoint: Fingerprint,
        auth: Option<Fingerprint>,
        tls: Option<TlsFingerprint>,
        pool: Option<PoolConfig>,
    },
    Grpc {
        endpoint: Fingerprint,
        tls: Option<TlsFingerprint>,
        channels: usize,
        connect: Duration,
        timeout: Duration,
    },
    Ldap {
        endpoint: Fingerprint,
        bind: Fingerprint,
        tls: TlsFingerprint,
        size: usize,
        timeout: Duration,
    },
    Cassandra {
        endpoint: Fingerprint,
        auth: Fingerprint,
        tls: Option<TlsFingerprint>,
    },
    Cosmos {
        endpoint: Fingerprint,
        database: Fingerprint,
        auth: Fingerprint,
        tls: Option<TlsFingerprint>,
        routing: Fingerprint,
    },
    Kafka(Fingerprint),
}

/// LDAP supplies the socket host to rustls. A profile may specify a different
/// certificate name. Development mode still verifies the TLS handshake signature.
#[derive(Debug)]
struct ServerVerifier {
    verifier: Option<Arc<WebPkiServerVerifier>>,
    name: Option<ServerName<'static>>,
    algorithms: WebPkiSupportedAlgorithms,
}

impl ServerCertVerifier for ServerVerifier {
    fn verify_server_cert(
        &self,
        leaf: &CertificateDer<'_>,
        chain: &[CertificateDer<'_>],
        name: &ServerName<'_>,
        ocsp: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        match &self.verifier {
            Some(verifier) => verifier.verify_server_cert(
                leaf,
                chain,
                self.name.as_ref().unwrap_or(name),
                ocsp,
                now,
            ),
            None => Ok(ServerCertVerified::assertion()),
        }
    }
    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(message, cert, signature, &self.algorithms)
    }
    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(message, cert, signature, &self.algorithms)
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.algorithms.supported_schemes()
    }
}

pub(crate) fn build_rustls_client_config(material: &ResolvedTlsMaterial) -> Result<ClientConfig> {
    crate::telemetry::ensure_rustls_crypto_provider();
    static ROOTS: OnceLock<RootCertStore> = OnceLock::new();
    let mut roots = ROOTS
        .get_or_init(|| {
            let mut store = RootCertStore::empty();
            store.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
            store
        })
        .clone();
    if let Some(ca) = &material.ca_pem {
        let certs = rustls_pemfile::certs(&mut ca.as_slice()).collect::<Result<Vec<_>, _>>()?;
        ensure!(!certs.is_empty(), "CA bundle contains no certificates");
        for cert in certs {
            roots.add(cert).context("invalid CA certificate")?;
        }
    }
    let builder = ClientConfig::builder();
    let builder = if material.insecure_skip_verify || material.domain_name.is_some() {
        let algorithms = builder.crypto_provider().signature_verification_algorithms;
        let verifier = if material.insecure_skip_verify {
            tracing::warn!("TLS certificate verification disabled. Use only in development.");
            None
        } else {
            Some(WebPkiServerVerifier::builder(Arc::new(roots)).build()?)
        };
        let name = material
            .domain_name
            .clone()
            .map(ServerName::try_from)
            .transpose()?;
        builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(ServerVerifier {
                verifier,
                name,
                algorithms,
            }))
    } else {
        builder.with_root_certificates(roots)
    };
    match (&material.client_cert_pem, &material.client_key_pem) {
        (Some(chain), Some(key)) => {
            let chain =
                rustls_pemfile::certs(&mut chain.as_slice()).collect::<Result<Vec<_>, _>>()?;
            let key = rustls_pemfile::private_key(&mut key.as_slice())?
                .context("missing TLS private key")?;
            Ok(builder.with_client_auth_cert(chain, key)?)
        }
        (None, None) => Ok(builder.with_no_client_auth()),
        _ => anyhow::bail!("mTLS requires both client certificate and key"),
    }
}

/// Tonic 0.12 cannot accept a rustls config. Use a TLS-only connector with
/// the HTTPS origin preserved and disable tonic's second TLS handshake.
pub(crate) async fn connect_grpc(
    uri: tonic::codegen::http::Uri,
    tls: Option<Arc<ClientConfig>>,
    domain: Option<&str>,
    connect: Duration,
    timeout: Duration,
) -> Result<tonic::transport::Channel> {
    use tonic::transport::Endpoint;
    let Some(config) = tls else {
        ensure!(
            uri.scheme_str() == Some("http"),
            "invalid plaintext gRPC URI"
        );
        return Ok(Endpoint::from(uri)
            .connect_timeout(connect)
            .timeout(timeout)
            .connect()
            .await?);
    };
    ensure!(
        uri.scheme_str() == Some("https"),
        "gRPC TLS requires an HTTPS endpoint"
    );
    let host = uri
        .host()
        .context("missing gRPC host")?
        .trim_matches(['[', ']'])
        .to_owned();
    let port = uri.port_u16().unwrap_or(443);
    let name = ServerName::try_from(domain.unwrap_or(&host).to_owned())?;
    let mut parts = uri.clone().into_parts();
    parts.scheme = Some(tonic::codegen::http::uri::Scheme::HTTP);
    let ep = Endpoint::from(tonic::codegen::http::Uri::from_parts(parts)?)
        .origin(uri)
        .connect_timeout(connect)
        .timeout(timeout);
    ep.connect_with_connector(tower::service_fn(move |_| {
        let (host, name, config) = (host.clone(), name.clone(), config.clone());
        async move {
            let stream = tokio::net::TcpStream::connect((host.as_str(), port)).await?;
            stream.set_nodelay(true)?;
            let tls = tokio_rustls::TlsConnector::from(config)
                .connect(name, stream)
                .await?;
            if tls.get_ref().1.alpn_protocol() != Some(b"h2") {
                return Err(std::io::Error::other("gRPC TLS did not negotiate h2"));
            }
            Ok::<_, std::io::Error>(hyper_util::rt::TokioIo::new(tls))
        }
    }))
    .await
    .map_err(|e| anyhow::anyhow!("gRPC TLS connection failed: {e:?}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn typed_keys_isolate_credentials_and_tls_without_debug_secrets() {
        assert_ne!(fingerprint(("ab", "c")), fingerprint(("a", "bc")));
        let material = ResolvedTlsMaterial {
            ca_pem: Some(b"CA".to_vec()),
            client_cert_pem: Some(b"cert".to_vec()),
            client_key_pem: Some(b"private".to_vec()),
            ..Default::default()
        };
        let base = TlsFingerprint::from(&material);
        for changed in [
            ResolvedTlsMaterial {
                domain_name: Some("other.test".into()),
                ..material.clone()
            },
            ResolvedTlsMaterial {
                starttls: true,
                ..material.clone()
            },
            ResolvedTlsMaterial {
                insecure_skip_verify: true,
                ..material.clone()
            },
            ResolvedTlsMaterial {
                client_key_pem: Some(b"rotated".to_vec()),
                ..material.clone()
            },
        ] {
            assert_ne!(base, TlsFingerprint::from(&changed));
        }
        let key = PoolKey::Ldap {
            endpoint: fingerprint("ldap://host"),
            bind: fingerprint(("user", "password")),
            tls: base,
            size: 1,
            timeout: Duration::from_secs(1),
        };
        let output = format!("{key:?}");
        assert!(!output.contains("password") && !output.contains("private"));
    }
}
