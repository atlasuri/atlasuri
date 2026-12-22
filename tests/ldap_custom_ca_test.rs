#[path = "support/cert.rs"]
mod cert;
use atlasuri::{
    dsl::dsl_parser::TestPlan,
    engine::{
        compiler::Compiler,
        config::StorageConfig,
        manager::RunManager,
        state::{RunState, StepResult},
        storage::SqlStore,
    },
    profiles::{FileProfileLoader, ProfileRegistry},
};
use std::{sync::Arc, time::Duration};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio_rustls::TlsAcceptor;

async fn read_msg<S: AsyncRead + Unpin>(io: &mut S) -> std::io::Result<Vec<u8>> {
    let mut head = [0u8; 2];
    io.read_exact(&mut head).await?;
    let len = if head[1] & 128 == 0 {
        head[1] as usize
    } else {
        let n = (head[1] & 127) as usize;
        let mut x = vec![0; n];
        io.read_exact(&mut x).await?;
        x.iter().fold(0usize, |a, b| (a << 8) | (*b as usize))
    };
    let mut body = vec![0; len];
    io.read_exact(&mut body).await?;
    Ok(body)
}
async fn reply<S: AsyncWrite + Unpin>(io: &mut S, id: u8, tag: u8) -> std::io::Result<()> {
    io.write_all(&[
        0x30, 0x0c, 0x02, 0x01, id, tag, 0x07, 0x0a, 0x01, 0x00, 0x04, 0x00, 0x04, 0x00,
    ])
    .await
}
async fn start_server(
    starttls: bool,
    require_client: bool,
) -> (u16, String, tokio::task::JoinHandle<()>, tempfile::TempDir) {
    let temp = cert::identity();
    let cert = temp.path().join("ca.pem");
    let key = temp.path().join("key.pem");
    let cert_bytes = std::fs::read(&cert).unwrap();
    let certs = rustls_pemfile::certs(&mut std::io::Cursor::new(&cert_bytes))
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let key_bytes = std::fs::read(key).unwrap();
    let key = rustls_pemfile::private_key(&mut std::io::Cursor::new(key_bytes))
        .unwrap()
        .unwrap();
    atlasuri::telemetry::ensure_rustls_crypto_provider();
    let builder = rustls::ServerConfig::builder();
    let builder = if require_client {
        let mut roots = rustls::RootCertStore::empty();
        roots.add(certs[0].clone()).unwrap();
        builder.with_client_cert_verifier(
            rustls::server::WebPkiClientVerifier::builder(Arc::new(roots))
                .build()
                .unwrap(),
        )
    } else {
        builder.with_no_client_auth()
    };
    let config = builder.with_single_cert(certs, key).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let acceptor = TlsAcceptor::from(Arc::new(config.clone()));
            tokio::spawn(async move {
                if starttls {
                    let Ok(req) = read_msg(&mut socket).await else {
                        return;
                    };
                    if reply(&mut socket, req[2], 0x78).await.is_err() {
                        return;
                    };
                }
                let Ok(mut stream) = acceptor.accept(socket).await else {
                    return;
                };
                while let Ok(req) = read_msg(&mut stream).await {
                    if req.len() < 4 {
                        return;
                    }
                    let tag = req[3];
                    let answer = match tag {
                        0x60 => 0x61,
                        0x63 => 0x65,
                        0x42 => return,
                        _ => return,
                    };
                    if reply(&mut stream, req[2], answer).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    (port, cert.to_string_lossy().into_owned(), handle, temp)
}
async fn run_case(
    port: u16,
    ca: Option<&str>,
    starttls: bool,
    hostname: &str,
) -> (RunState, Vec<StepResult>) {
    let tls = ca
        .map(|path| format!("\n        ca_cert_path: {path}"))
        .unwrap_or_default();
    let profiles = format!(
        "environments:\n  default:\n    tls_profiles:\n      private_ca:\n        starttls: {starttls}{tls}\n    connections:\n      directory:\n        protocol: ldap\n        endpoint: '{}://{hostname}:{port}'\n        bind_dn: cn=admin\n        tls_profile: private_ca\n",
        if starttls { "ldap" } else { "ldaps" }
    );
    let overlay = Arc::new(FileProfileLoader::from_yaml_str(&profiles).unwrap());
    let registry = Arc::new(ProfileRegistry::new(None, Some(overlay)));
    let yaml = r#"test: ldap.tls
config: {mock_strategy: disabled, timeout: 8s}
scenario:
  - name: search
    protocol: ldap
    connection: directory
    ldap:
      operation: search
      base_dn: "dc=example,dc=com"
      filter: "(objectClass=*)"
    validate:
      - response.status == 0
  - name: bind
    protocol: ldap
    connection: directory
    ldap:
      operation: authenticate
      user_dn: "uid=test,dc=example,dc=com"
      password: "test-password"
    validate:
      - response.status == 0
"#;
    let plan = Compiler::compile(&TestPlan::from_yaml_str(yaml).unwrap()).unwrap();
    let report =
        atlasuri::engine::probe::validate_plan(yaml, None, &registry, None, true, None).await;
    assert_eq!(report["probes"].as_array().unwrap().len(), 1);
    assert!(!report.to_string().contains("test-password"));
    let id = plan.run_id.clone();
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(
        SqlStore::new(&StorageConfig {
            data_dir: dir.path().into(),
            ..Default::default()
        })
        .unwrap(),
    );
    store
        .store_run(&id, &serde_json::to_string(&plan).unwrap())
        .unwrap();
    RunManager::new(plan, store.clone())
        .with_profiles(registry)
        .execute()
        .await
        .unwrap();
    let state = serde_json::from_str(&store.get_run_state(&id).unwrap().unwrap()).unwrap();
    let results = store
        .get_run_results(&id)
        .unwrap()
        .iter()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    assert_eq!(report["valid"], state == RunState::Completed, "{report}");
    (state, results)
}
#[tokio::test]
async fn private_ca_supports_ldaps_and_starttls_and_rejects_wrong_ca_or_hostname() {
    for starttls in [false, true] {
        let (port, ca, handle, _temp) = start_server(starttls, false).await;
        let (state, results) = run_case(port, Some(&ca), starttls, "localhost").await;
        assert_eq!(state, RunState::Completed, "{results:?}");
        let invalid_path = _temp.path().join("invalid.pem");
        std::fs::write(&invalid_path, "not a CA certificate").unwrap();
        let invalid_profile = format!(
            "environments:\n  default:\n    tls_profiles:\n      invalid:\n        ca_cert_path: {}\n",
            invalid_path.display()
        );
        assert!(
            FileProfileLoader::from_yaml_str(&invalid_profile).is_err(),
            "invalid CA must fail validation"
        );
        let (state, _) = run_case(port, None, starttls, "localhost").await;
        assert!(
            matches!(state, RunState::Failed(_)),
            "untrusted CA must fail"
        );
        let (state, _) = run_case(port, Some(&ca), starttls, "127.0.0.1").await;
        assert!(
            matches!(state, RunState::Failed(_)),
            "hostname mismatch must fail"
        );
        handle.abort();
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn pooled_search_and_isolated_bind_use_client_identity() {
    for starttls in [true, false] {
        let (port, ca, handle, temp) = start_server(starttls, true).await;
        let (state, _) = run_case(port, Some(&ca), starttls, "localhost").await;
        assert!(
            matches!(state, RunState::Failed(_)),
            "server requires a certificate"
        );
        let key = temp.path().join("key.pem");
        let profile = format!(
            "{ca}\n        client_cert_path: {ca}\n        client_key_path: {}\n        domain_name: localhost",
            key.display()
        );
        let (state, results) = run_case(port, Some(&profile), starttls, "127.0.0.1").await;
        assert_eq!(state, RunState::Completed, "{results:?}");
        let insecure = profile.replace("domain_name: localhost", "insecure_skip_verify: true");
        let (state, results) = run_case(port, Some(&insecure), starttls, "127.0.0.1").await;
        assert_eq!(state, RunState::Completed, "{results:?}");
        handle.abort();
    }
}
