use atlasuri::{
    engine::probe::validate_plan,
    profiles::{FileProfileLoader, ProfileRegistry},
};
use serde_json::Value;
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

async fn http_server() -> (String, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let requests = Arc::new(AtomicUsize::new(0));
    let count = requests.clone();
    let server = tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let mut buf = [0; 4096];
            let n = socket.read(&mut buf).await.unwrap();
            let req = String::from_utf8_lossy(&buf[..n]).to_lowercase();
            count.fetch_add(1, Ordering::SeqCst);
            let status = if !req.starts_with("head /") || req.contains("payload") {
                "400 Unsafe request".to_string()
            } else if req.starts_with("head /slow") {
                tokio::time::sleep(Duration::from_millis(400)).await;
                "200 OK".to_string()
            } else if req.starts_with("head /redirect") {
                format!("302 Found\r\nLocation: http://{addr}/must-not-follow")
            } else if req.contains("authorization: bearer private-token") {
                "200 OK".to_string()
            } else {
                "401 Unauthorized".to_string()
            };
            let _ = socket
                .write_all(
                    format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                        .as_bytes(),
                )
                .await;
        }
    });
    (format!("http://{addr}"), requests, server)
}

#[tokio::test]
async fn probes_require_opt_in_static_success_and_positive_timeout() {
    let (base, requests, server) = http_server().await;
    let profiles = format!(
        r#"environments:
  local:
    auth_profiles:
      key: {{type: bearer, token: private-token}}
    connections:
      api: {{protocol: http, base_url: '{base}', auth_profile: key}}
"#
    );
    let registry = ProfileRegistry::new(
        None,
        Some(Arc::new(
            FileProfileLoader::from_yaml_str(&profiles).unwrap(),
        )),
    );
    let yaml = r#"test: checks.http
config: {mock_strategy: disabled, virtual_users: 100, connection: api}
scenario:
  - name: write
    protocol: http
    method: POST
    path: /orders?api_key=private-query
    body: {payload: "do not send"}
  - name: repeat
    loop: {count: 50}
    do:
      protocol: https
      path: /orders?api_key=private-query
  - name: parallel
    parallel:
      - - name: redirect
          protocol: http
          path: /redirect
      - - name: invalid_auth
          protocol: http
          path: /orders
          headers: {Authorization: "Bearer bad-secret"}
"#;
    let result = validate_plan(yaml, Some("local"), &registry, None, false, None).await;
    assert_eq!(result["valid"], true, "{result}");
    assert!(result.get("probes").is_none());
    for duration in ["0ms", "-1s", "nonsense", "18446744073709551615s"] {
        assert_eq!(
            validate_plan(yaml, Some("local"), &registry, None, true, Some(duration)).await["valid"],
            false
        );
    }
    let invalid = validate_plan(
        &yaml.replace("method: POST", "methdo: POST"),
        Some("local"),
        &registry,
        None,
        true,
        None,
    )
    .await;
    assert_eq!(invalid["valid"], false);
    assert_eq!(requests.load(Ordering::SeqCst), 0);
    let live = validate_plan(yaml, Some("local"), &registry, None, true, Some("2s")).await;
    assert_eq!(live["valid"], false, "{live}");
    let reports = live["probes"].as_array().unwrap();
    assert_eq!(reports.len(), 3, "{live}");
    assert_eq!(reports[0]["ok"], true, "{live}");
    assert_eq!(reports[0]["target"], "api");
    assert_eq!(reports[1]["detail"], "HTTP HEAD returned 302");
    assert_eq!(reports[2]["detail"], "HTTP HEAD returned 401");
    assert_eq!(requests.load(Ordering::SeqCst), 3);
    for secret in ["bad-secret", "private-token", "private-query"] {
        assert!(!live.to_string().contains(secret));
    }
    server.abort();
}

#[tokio::test]
async fn local_steps_do_not_connect_or_evaluate_runtime_variables() {
    let (base, requests, server) = http_server().await;
    let yaml = format!(
        r#"test: checks.offline
config: {{mock_strategy: auto}}
scenario:
  - name: mocked
    protocol: http
    endpoint: {base}/ignored
    mock: {{response: {{status: 200}}}}
  - name: local
    protocol: ldap
    endpoint: ldap://noop
  - name: setup
    protocol: script
    script: 'context.path = "secret";'
  - name: runtime
    protocol: http
    endpoint: {base}/${{path}}
"#
    );
    let result = validate_plan(&yaml, None, &ProfileRegistry::empty(), None, true, None).await;
    assert_eq!(result["valid"], false, "{result}");
    assert_eq!(result["probes"].as_array().unwrap().len(), 1);
    assert!(
        result["probes"][0]["detail"]
            .as_str()
            .unwrap()
            .contains("runtime")
    );
    assert_eq!(requests.load(Ordering::SeqCst), 0);
    server.abort();
}

#[tokio::test]
async fn deadline_refused_port_bad_tls_and_raw_credentials() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    let (base, _, server) = http_server().await;
    let tls = base.replace("http://", "https://");
    let yaml = format!(
        r#"test: checks.failures
config: {{mock_strategy: disabled}}
scenario:
  - name: closed
    protocol: http
    endpoint: http://user:db-secret@{addr}/private-path?token=private-token
  - name: bad_tls
    protocol: https
    endpoint: {tls}
  - name: slow
    protocol: http
    endpoint: {base}/slow
"#
    );
    let result = validate_plan(
        &yaml,
        None,
        &ProfileRegistry::empty(),
        None,
        true,
        Some("180ms"),
    )
    .await;
    assert_eq!(result["valid"], false, "{result}");
    let reports = result["probes"].as_array().unwrap();
    assert_eq!(reports.len(), 3);
    assert!(
        reports
            .iter()
            .all(|r| r["ok"] == false && r["latency_ms"].is_u64())
    );
    assert_eq!(reports[0]["target"], addr.to_string());
    assert_eq!(reports[0]["detail"], "Connection refused", "{result}");
    assert!(
        reports[2]["detail"].as_str().unwrap().contains("timed out"),
        "{result}"
    );
    for secret in ["db-secret", "private-token", "private-path"] {
        assert!(!result.to_string().contains(secret));
    }
    server.abort();
}

#[tokio::test]
async fn cli_static_and_live_exit_codes_and_json() {
    let (base, _, server) = http_server().await;
    let temp = tempfile::tempdir().unwrap();
    let file = temp.path().join("probe.yaml");
    let yaml = format!(
        "test: cli.probe\nconfig: {{mock_strategy: disabled}}\nscenario:\n  - name: api\n    protocol: http\n    endpoint: {base}/check\n"
    );
    for (probe, authorized) in [(false, false), (true, false), (true, true)] {
        let headers = if authorized {
            "    headers: {Authorization: 'Bearer private-token'}\n"
        } else {
            ""
        };
        std::fs::write(&file, format!("{yaml}{headers}")).unwrap();
        let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_atlasuri"));
        command.args(["validate", "--plan"]).arg(&file);
        if probe {
            command.args(["--probe", "--probe-timeout", "2s"]);
        }
        let output = command.output().await.unwrap();
        let report: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(output.status.success(), !probe || authorized, "{report}");
        assert_eq!(report.get("probes").is_some(), probe);
        assert_eq!(report["valid"], output.status.success());
    }
    server.abort();
}

#[tokio::test]
async fn grpc_health_unimplemented_falls_back_to_v1alpha_reflection() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let descriptors =
        protox::compile(["cookbook/proto/grpcbin.proto"], ["cookbook/proto"]).unwrap();
    let svc = tonic_reflection::server::Builder::configure()
        .register_file_descriptor_set(descriptors)
        .build_v1alpha()
        .unwrap();
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(svc)
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    let yaml = format!(
        "test: checks.reflection\nconfig: {{mock_strategy: disabled}}\nscenario:\n  - name: rpc\n    protocol: grpc\n    endpoint: http://{addr}\n    service: grpcbin.GRPCBin/DummyUnary\n"
    );
    let report = validate_plan(&yaml, None, &ProfileRegistry::empty(), None, true, None).await;
    assert_eq!(report["valid"], true, "{report}");
    assert!(
        report["probes"][0]["detail"]
            .as_str()
            .unwrap()
            .contains("reflection")
    );
    let report = validate_plan(
        &yaml.replace("DummyUnary", "Unknown"),
        None,
        &ProfileRegistry::empty(),
        None,
        true,
        None,
    )
    .await;
    assert_eq!(report["valid"], false, "{report}");
    server.abort();
}

#[path = "support/cert.rs"]
mod cert;

#[tokio::test]
async fn cosmos_nosql_probe_signs_read_only_request_and_redacts_failures() {
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use openssl::pkey::PKey;
    use std::io::Cursor;

    atlasuri::telemetry::ensure_rustls_crypto_provider();
    let dir = cert::identity();
    let ca = dir.path().join("ca.pem");
    let certs = rustls_pemfile::certs(&mut Cursor::new(std::fs::read(&ca).unwrap()))
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let key = rustls_pemfile::private_key(&mut Cursor::new(
        std::fs::read(dir.path().join("key.pem")).unwrap(),
    ))
    .unwrap()
    .unwrap();
    let config = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
        for _ in 0..2 {
            let (socket, _) = listener.accept().await.unwrap();
            let mut socket = acceptor.accept(socket).await.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(socket.read_u8().await.unwrap());
            }
            let request = String::from_utf8(request).unwrap();
            assert!(request.starts_with("GET /dbs HTTP/1.1\r\n"));
            assert!(request.contains("x-ms-version: 2018-12-31\r\n"));
            let date = request
                .lines()
                .find_map(|l| l.strip_prefix("x-ms-date: "))
                .unwrap();
            let header = request
                .lines()
                .find_map(|l| l.strip_prefix("authorization: "))
                .unwrap();
            let decoded = url::form_urlencoded::parse(header.as_bytes())
                .next()
                .unwrap()
                .0;
            let sig = STANDARD
                .decode(decoded.strip_prefix("type=master&ver=1.0&sig=").unwrap())
                .unwrap();
            let key = PKey::hmac(b"fixture-account-key").unwrap();
            // OpenSSL uses the signing interface to compare HMAC output.
            let mut mac =
                openssl::sign::Signer::new(openssl::hash::MessageDigest::sha256(), &key).unwrap();
            mac.update(format!("get\ndbs\n\n{}\n\n", date.to_lowercase()).as_bytes())
                .unwrap();
            let status = if mac.sign_to_vec().unwrap() == sig {
                "200 OK"
            } else {
                "401 Unauthorized"
            };
            socket.write_all(format!("HTTP/1.1 {status}\r\nContent-Length: 12\r\nConnection: close\r\n\r\nprivate-body").as_bytes()).await.unwrap();
        }
    });
    let yaml = format!(
        "test: nosql.probe\nconfig: {{mock_strategy: disabled}}\nscenario:\n  - name: account\n    protocol: cosmosdb.nosql\n    endpoint: https://localhost:{port}\n    auth_profile: account\n    tls_profile: ca\n"
    );
    for (key, ok, status) in [
        ("fixture-account-key", true, 200),
        ("wrong-account-key", false, 401),
    ] {
        let encoded = STANDARD.encode(key);
        let profile = format!(
            "environments:\n  default:\n    auth_profiles:\n      account: {{type: bearer, token: '{encoded}'}}\n    tls_profiles:\n      ca: {{ca_cert_path: '{}'}}\n",
            ca.display()
        );
        let registry = ProfileRegistry::new(
            None,
            Some(Arc::new(
                FileProfileLoader::from_yaml_str(&profile).unwrap(),
            )),
        );
        let report = validate_plan(&yaml, None, &registry, None, true, Some("3s")).await;
        assert_eq!(report["valid"], ok, "{report}");
        assert_eq!(
            report["probes"][0]["detail"],
            format!("Cosmos DB NoSQL database list returned HTTP {status}")
        );
        let report = report.to_string();
        assert!(!report.contains(&encoded) && !report.contains("private-body"));
        let plaintext = validate_plan(
            &yaml.replace("https://", "http://"),
            None,
            &registry,
            None,
            true,
            Some("3s"),
        )
        .await;
        assert_eq!(plaintext["valid"], false);
    }
    server.await.unwrap();
}
