//! Docker or a compatible Podman socket is required. No external broker is used.
use atlasuri::profiles::{FileProfileLoader, ProfileRegistry};
use atlasuri::{
    dsl::dsl_parser::TestPlan,
    engine::{
        compiler::Compiler,
        config::StorageConfig,
        manager::RunManager,
        state::{RunState, StepResult, StepStatus},
        storage::SqlStore,
    },
};
use rdkafka::{
    ClientConfig, Offset, TopicPartitionList,
    admin::{AdminClient, AdminOptions, NewTopic, TopicReplication},
    client::DefaultClientContext,
    consumer::{BaseConsumer, CommitMode, Consumer},
    error::RDKafkaErrorCode,
    message::{Header, OwnedHeaders},
    producer::{FutureProducer, FutureRecord},
};
use std::{sync::Arc, time::Duration};
use testcontainers::{
    ImageExt,
    core::{CmdWaitFor, ExecCommand},
    runners::AsyncRunner,
};
static BROKER_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
use testcontainers_modules::kafka::apache;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
const TOPIC: &str = "orders.events";
const WAIT: Duration = Duration::from_secs(8);
const EVENT: &str = r#"{"eventId":"evt-123","eventType":"ORDER_CREATED","data":{"orderId":"00123","total":42,"currency":"USD"},"password":"secret-record"}"#;
const RECIPE: &str = include_str!("../cookbook/recipes/12_kafka_observe/01_order_created.yaml");

async fn run(yaml: &str) -> (RunState, Vec<StepResult>) {
    run_with_profile(yaml, None).await
}
async fn run_with_profile(yaml: &str, profile: Option<&str>) -> (RunState, Vec<StepResult>) {
    let plan = Compiler::compile(&TestPlan::from_yaml_str(yaml).unwrap()).unwrap();
    let id = plan.run_id.clone();
    let tmp = tempfile::tempdir().unwrap();
    let store = Arc::new(
        SqlStore::new(&StorageConfig {
            data_dir: tmp.path().to_owned(),
            ..Default::default()
        })
        .unwrap(),
    );
    store
        .store_run(&id, &serde_json::to_string(&plan).unwrap())
        .unwrap();
    let mut manager = RunManager::new(plan, store.clone());
    if let Some(profile) = profile {
        let overlay = FileProfileLoader::from_yaml_str(profile).unwrap();
        manager = manager.with_profiles(Arc::new(ProfileRegistry::new(
            None,
            Some(Arc::new(overlay)),
        )));
    }
    manager.execute().await.unwrap();
    let results = store
        .get_run_results(&id)
        .unwrap()
        .iter()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    (
        serde_json::from_str(&store.get_run_state(&id).unwrap().unwrap()).unwrap(),
        results,
    )
}

async fn publish(producer: &FutureProducer, body: &str) {
    let headers = OwnedHeaders::new()
        .insert(Header {
            key: "source",
            value: Some("orders-service"),
        })
        .insert(Header {
            key: "authorization",
            value: Some("secret-header"),
        });
    producer
        .send(
            FutureRecord::to(TOPIC)
                .partition(1)
                .key("00123")
                .payload(body)
                .headers(headers),
            WAIT,
        )
        .await
        .unwrap();
}

fn groups(reader: &BaseConsumer) -> Vec<String> {
    let mut names: Vec<_> = reader
        .fetch_group_list(None, WAIT)
        .unwrap()
        .groups()
        .iter()
        .map(|g| g.name().to_owned())
        .collect();
    names.sort();
    names
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn observe_over_kafka_wire() {
    let _guard = BROKER_LOCK.lock().await;
    let broker = apache::Kafka::default()
        .with_jvm_image()
        .start()
        .await
        .expect("Kafka tests require Docker or a compatible Podman socket and apache/kafka:3.8.0");
    let addr = format!(
        "127.0.0.1:{}",
        broker.get_host_port_ipv4(9092).await.unwrap()
    );
    let mut config = ClientConfig::new();
    config.set("bootstrap.servers", &addr);
    let admin: AdminClient<DefaultClientContext> = config.create().unwrap();
    let created = admin
        .create_topics(
            &[NewTopic::new(TOPIC, 2, TopicReplication::Fixed(1))],
            &AdminOptions::new(),
        )
        .await
        .unwrap();
    assert!(created[0].is_ok(), "{created:?}");
    let producer: FutureProducer = config.create().unwrap();
    publish(&producer, EVENT).await;
    let reader: BaseConsumer = config
        .clone()
        .set("group.id", "existing-reader")
        .set("enable.auto.commit", "false")
        .create()
        .unwrap();
    let mut existing = TopicPartitionList::new();
    existing
        .add_partition_offset(TOPIC, 1, Offset::Offset(1))
        .unwrap();
    // The first group request can arrive before the offsets coordinator is ready.
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        match reader.commit(&existing, CommitMode::Sync) {
            Ok(()) => break,
            Err(error)
                if tokio::time::Instant::now() < deadline
                    && matches!(
                        error.rdkafka_error_code(),
                        Some(
                            RDKafkaErrorCode::NotCoordinator
                                | RDKafkaErrorCode::CoordinatorLoadInProgress
                                | RDKafkaErrorCode::CoordinatorNotAvailable
                        )
                    ) =>
            {
                tokio::time::sleep(Duration::from_millis(200)).await
            }
            Err(error) => panic!("could not commit the existing offset: {error}"),
        }
    }
    let before = groups(&reader);
    assert!(before.iter().any(|s| s == "existing-reader"));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http = listener.local_addr().unwrap();
    let yaml = RECIPE
        .replace("mock_strategy: required", "mock_strategy: disabled")
        .replace("127.0.0.1:8082", &http.to_string())
        .replace("127.0.0.1:9092", &addr)
        .replace(
            "      - kafka.match_count == 1",
            "      - kafka.match_count == 1\n      - kafka.key == \"00123\" && kafka.key != 123",
        );
    // Publish before returning HTTP 201. The intervening script cannot race the event.
    let server = tokio::spawn(async move {
        for count in [1, 2, 0, 1] {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buf = [0; 4096];
            let n = stream.read(&mut buf).await.unwrap();
            assert!(buf[..n].starts_with(b"POST /orders"));
            for _ in 0..count {
                publish(&producer, EVENT).await;
            }
            stream.write_all(b"HTTP/1.1 201 Created\r\nContent-Type: application/json\r\nContent-Length: 19\r\nConnection: close\r\n\r\n{\"orderId\":\"00123\"}").await.unwrap();
        }
    });
    for (status, absent) in [(200, false), (409, false), (408, false), (409, true)] {
        let input = if absent {
            yaml.replace("min_count: 1\n      max_count: 1", "absent: true")
        } else {
            yaml.clone()
        };
        let (state, results) = run(&input).await;
        let event = results
            .iter()
            .find(|r| r.step_name == "order_created")
            .unwrap_or_else(|| panic!("{results:?}"));
        assert_eq!(
            event.response.as_ref().unwrap().status_code,
            status,
            "{event:?}"
        );
        if status == 200 {
            assert_eq!(state, RunState::Completed, "{results:?}");
            assert_eq!(event.context_after["eventPartition"], "1");
            assert_eq!(event.context_after["eventOffset"], "1");
            assert!(!serde_json::to_string(event).unwrap().contains("secret-"));
        } else {
            assert!(matches!(state, RunState::Failed(_)));
            if status == 409 {
                assert!(
                    matches!(&event.status,StepStatus::Failed(s) if s.contains("partition 1 offset"))
                );
            }
        }
    }
    server.await.unwrap();
    assert_eq!(groups(&reader), before);
    let committed = reader.committed_offsets(existing, WAIT).unwrap();
    assert_eq!(
        committed.find_partition(TOPIC, 1).unwrap().offset(),
        Offset::Offset(1)
    );
    assert_eq!(reader.fetch_watermarks(TOPIC, 1, WAIT).unwrap().1, 5);
    assert_eq!(reader.fetch_watermarks(TOPIC, 0, WAIT).unwrap().1, 0);

    // An unkeyed write must use the broker client's partitioner.
    let write = format!(
        r#"test: kafka.produce.partitions
config: {{mock_strategy: disabled, iterations: 40, timeout: 30s}}
scenario:
  - name: publish
    protocol: kafka
    endpoint: {addr}
    topic: {TOPIC}
    message: {{value: 1}}
"#
    );
    for (topic, expected) in [(TOPIC, true), ("does-not-exist", false)] {
        let report = atlasuri::engine::probe::validate_plan(
            &write.replace(TOPIC, topic),
            None,
            &ProfileRegistry::empty(),
            None,
            true,
            None,
        )
        .await;
        assert_eq!(report["valid"], expected, "{report}");
        assert_eq!(report["probes"][0]["ok"], expected);
    }
    assert!(
        !reader
            .fetch_metadata(None, WAIT)
            .unwrap()
            .topics()
            .iter()
            .any(|t| t.name() == "does-not-exist")
    );
    assert_eq!(reader.fetch_watermarks(TOPIC, 1, WAIT).unwrap().1, 5);
    assert_eq!(reader.fetch_watermarks(TOPIC, 0, WAIT).unwrap().1, 0);
    let (state, results) = run(&write).await;
    assert_eq!(state, RunState::Completed, "{results:?}");
    let zero = reader.fetch_watermarks(TOPIC, 0, WAIT).unwrap().1;
    let one = reader.fetch_watermarks(TOPIC, 1, WAIT).unwrap().1 - 5;
    assert_eq!(zero + one, 40);
    assert!(zero > 0 && one > 0, "partition totals {zero}, {one}");
    compressed_and_capped(&addr, &config).await;
    let missing = yaml.replace(TOPIC, "missing-topic");
    let (_, results) = run(&missing).await;
    assert_eq!(results.len(), 1);
    assert!(
        matches!(&results[0].status,StepStatus::Failed(reason) if reason.contains("topic 'missing-topic' not found")),
        "{results:?}"
    );

    let absent = format!(
        "test: quiet\nconfig: {{mock_strategy: disabled}}\nscenario:\n  - name: quiet\n    protocol: kafka\n    endpoint: {addr}\n    topic: {TOPIC}\n    mode: observe\n    within: 2s\n    observe: {{absent: true}}"
    );
    let (_, results) = run(&absent).await;
    assert_eq!(results[0].response.as_ref().unwrap().status_code, 204);
    let scan = tokio::spawn(async move { run(&absent).await });
    tokio::time::sleep(Duration::from_millis(600)).await;
    broker.stop_with_timeout(Some(0)).await.unwrap();
    let (_, results) = scan.await.unwrap();
    assert_eq!(
        results[0].response.as_ref().unwrap().status_code,
        503,
        "{results:?}"
    );
    let (_, results) = run(&yaml).await;
    assert_eq!(results.len(), 1);
    assert!(matches!(&results[0].status,StepStatus::Failed(s) if s.contains("arm failed")));
    assert!(results[0].request.is_none());
}

async fn compressed_and_capped(addr: &str, config: &ClientConfig) {
    use atlasuri::engine::{context::VuContext, kafka_observe};
    use tokio_util::sync::CancellationToken;
    let yaml = format!(
        "test: scan\nscenario:\n  - name: start\n    protocol: http\n  - name: scan\n    protocol: kafka\n    endpoint: {addr}\n    topic: {TOPIC}\n    mode: observe\n    within: {{since: start, duration: 1s}}\n    observe: {{partitions: [1], min_count: 4, match: ['message.eventId == \"evt-123\"']}}"
    );
    let plan = Compiler::compile(&TestPlan::from_yaml_str(&yaml).unwrap()).unwrap();
    let mut ctx = VuContext::new(plan.run_id.clone(), 0);
    let mut step = plan.tasks[1].step_definition.clone();
    let mut anchor = kafka_observe::arm(&ctx, &plan.arm_actions["start"][0])
        .await
        .unwrap();
    for codec in ["gzip", "lz4", "snappy", "zstd"] {
        let producer: FutureProducer = config
            .clone()
            .set("compression.type", codec)
            .create()
            .unwrap();
        publish(&producer, EVENT).await;
    }
    let producer: FutureProducer = config.create().unwrap();
    publish(&producer, "{bad JSON").await;
    anchor.ended = tokio::time::Instant::now();
    ctx.observe_anchors.insert("scan".into(), anchor);
    let cancel = CancellationToken::new();
    let result = kafka_observe::execute(&step, &ctx, &cancel).await.unwrap();
    assert_eq!(result.status_code, 200, "{result:?}");
    assert_eq!(result.meta["decode_errors"], 1);
    assert_eq!(result.meta["scanned_count"], 5);
    let mut anchor = kafka_observe::arm(&ctx, &plan.arm_actions["start"][0])
        .await
        .unwrap();
    for _ in 0..10_000 {
        producer
            .send_result(FutureRecord::<(), _>::to(TOPIC).partition(1).payload("{}"))
            .unwrap();
    }
    publish(&producer, EVENT).await;
    anchor.ended = tokio::time::Instant::now();
    ctx.observe_anchors.insert("scan".into(), anchor);
    step.observe.as_mut().unwrap().max_scan_records = Some(50);
    let result = kafka_observe::execute(&step, &ctx, &cancel).await.unwrap();
    assert_eq!(result.meta["scanned_count"], 50);
    assert!(
        result.meta["failure"]
            .as_str()
            .unwrap()
            .contains("scan cap reached")
    );
}

fn certificates(dir: &std::path::Path) {
    let openssl = |args: &[&str]| {
        let result = std::process::Command::new("openssl")
            .current_dir(dir)
            .args(args)
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
    };
    std::fs::write(dir.join("cert.cnf"),"[req]\ndistinguished_name=dn\nx509_extensions=ext\nprompt=no\n[dn]\nCN=localhost\n[ext]\nsubjectAltName=IP:127.0.0.1,DNS:localhost\nbasicConstraints=CA:TRUE\n").unwrap();
    openssl(&[
        "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-config", "cert.cnf", "-out", "cert.pem",
        "-keyout", "key.pem", "-days", "1",
    ]);
    openssl(&[
        "pkcs12",
        "-export",
        "-in",
        "cert.pem",
        "-inkey",
        "key.pem",
        "-out",
        "broker.p12",
        "-certpbe",
        "AES-256-CBC",
        "-keypbe",
        "AES-256-CBC",
        "-macalg",
        "sha256",
        "-passout",
        "pass:testpass",
    ]);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        for file in ["cert.pem", "broker.p12"] {
            std::fs::set_permissions(dir.join(file), std::fs::Permissions::from_mode(0o644))
                .unwrap();
        }
    }
}

async fn issuer() -> (String, tokio::task::JoinHandle<()>) {
    use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD as B64};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/token", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let mut buf = [0; 4096];
            let n = socket.read(&mut buf).await.unwrap();
            assert!(buf[..n].starts_with(b"POST /token"));
            let now = chrono::Utc::now().timestamp();
            let payload = serde_json::json!({"sub":"reader","iat":now,"exp":now+60});
            let jwt = format!(
                "{}.{}.",
                B64.encode(r#"{"alg":"none"}"#),
                B64.encode(payload.to_string())
            );
            let body = serde_json::json!({"access_token":jwt,"expires_in":60}).to_string();
            socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
        }
    });
    (url, task)
}

const SECURE_PLAN: &str = r#"test: secure
config: {mock_strategy: disabled, timeout: 30s}
scenario:
  - name: write
    protocol: kafka
    connection: secure
    topic: orders
    message: {id: "00123"}
  - name: read
    protocol: kafka
    connection: secure
    topic: orders
    mode: observe
    within: {duration: 1500ms, since: write}
    expect: {message.id: "00123"}
"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kafka_security_matrix() {
    let _guard = BROKER_LOCK.lock().await;
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    certificates(dir);
    let (url, issuer) = issuer().await;
    for mechanism in [
        "PLAIN",
        "SCRAM-SHA-256",
        "SCRAM-SHA-512",
        "SSL",
        "mTLS",
        "OAUTHBEARER",
    ] {
        eprintln!("Testing {mechanism}");
        let protocol = match mechanism {
            "SSL" | "mTLS" => "SSL",
            "OAUTHBEARER" => "SASL_SSL",
            _ => "SASL_PLAINTEXT",
        };
        let mut image = apache::Kafka::default()
            .with_jvm_image()
            .with_startup_timeout(Duration::from_secs(45))
            .with_env_var(
                "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP",
                format!("BROKER:PLAINTEXT,PLAINTEXT:{protocol},CONTROLLER:PLAINTEXT"),
            )
            .with_env_var("KAFKA_HEAP_OPTS", "-Xms128m -Xmx320m");
        let mut security = format!("security_protocol: {protocol}");
        if protocol.ends_with("SSL") {
            image = image
                .with_copy_to("/tmp/broker.p12", dir.join("broker.p12"))
                .with_env_var("KAFKA_SSL_KEYSTORE_LOCATION", "/tmp/broker.p12")
                .with_env_var("KAFKA_SSL_KEYSTORE_TYPE", "PKCS12")
                .with_env_var("KAFKA_SSL_KEYSTORE_PASSWORD", "testpass")
                .with_env_var("KAFKA_SSL_KEY_PASSWORD", "testpass");
            security += &format!(
                "\n        tls: {{ca_cert_path: {}/cert.pem}}",
                dir.display()
            );
            if mechanism == "mTLS" {
                image = image
                    .with_env_var("KAFKA_SSL_CLIENT_AUTH", "required")
                    .with_copy_to("/tmp/ca.pem", dir.join("cert.pem"))
                    .with_env_var("KAFKA_SSL_TRUSTSTORE_TYPE", "PEM")
                    .with_env_var("KAFKA_SSL_TRUSTSTORE_LOCATION", "/tmp/ca.pem");
                security += &format!(
                    "\n        pkcs12_path: {}/broker.p12\n        pkcs12_password: testpass",
                    dir.display()
                );
            }
        }
        if protocol.starts_with("SASL") {
            let module = match mechanism {
                "PLAIN" => "plain.PlainLoginModule required user_reader=\"testpass\";",
                "OAUTHBEARER" => {
                    "oauthbearer.OAuthBearerLoginModule required unsecuredLoginStringClaim_sub=\"reader\";"
                }
                _ => "scram.ScramLoginModule required;",
            };
            image = image
                .with_env_var("KAFKA_SASL_ENABLED_MECHANISMS", mechanism)
                .with_env_var(
                    format!(
                        "KAFKA_LISTENER_NAME_PLAINTEXT_{}_SASL_JAAS_CONFIG",
                        mechanism.replace('-', "___")
                    ),
                    format!("org.apache.kafka.common.security.{module}"),
                );
            security += &if mechanism == "OAUTHBEARER" {
                format!(
                    "\n        sasl: {{mechanism: OAUTHBEARER, token_provider: {{kind: oidc_client_credentials, client_id: reader, client_secret: testpass, token_url: '{url}'}}}}"
                )
            } else {
                format!(
                    "\n        sasl: {{mechanism: {mechanism}, username: reader, password: testpass}}"
                )
            };
        }
        let broker = image
            .start()
            .await
            .expect("Docker-compatible engine required for Kafka security tests");
        let port = broker.get_host_port_ipv4(9092).await.unwrap();
        let admin = |args: Vec<&str>| {
            ExecCommand::new(args).with_cmd_ready_condition(CmdWaitFor::exit_code(0))
        };
        if mechanism.starts_with("SCRAM") {
            broker
                .exec(admin(vec![
                    "/opt/kafka/bin/kafka-configs.sh",
                    "--bootstrap-server",
                    "localhost:9093",
                    "--alter",
                    "--entity-type",
                    "users",
                    "--entity-name",
                    "reader",
                    "--add-config",
                    &format!("{mechanism}=[password=testpass]"),
                ]))
                .await
                .unwrap();
        }
        broker
            .exec(admin(vec![
                "/opt/kafka/bin/kafka-topics.sh",
                "--bootstrap-server",
                "localhost:9093",
                "--create",
                "--topic",
                "orders",
                "--partitions",
                "1",
                "--replication-factor",
                "1",
            ]))
            .await
            .unwrap();
        let profile = format!(
            "environments:\n  default:\n    connections:\n      secure:\n        protocol: kafka\n        brokers: ['127.0.0.1:{port}']\n        {security}"
        );
        // Wait for the external listener and topic metadata before producing.
        // Invalid credentials still fail the separate negative case below.
        let overlay = FileProfileLoader::from_yaml_str(&profile).unwrap();
        let registry = ProfileRegistry::new(None, Some(Arc::new(overlay)));
        let readiness = SECURE_PLAN.split("  - name: read").next().unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(12);
        loop {
            let report = atlasuri::engine::probe::validate_plan(
                readiness,
                None,
                &registry,
                None,
                true,
                Some("3s"),
            )
            .await;
            if report["valid"] == true {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "{mechanism} listener did not become ready: {report}"
            );
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        let (state, results) = run_with_profile(SECURE_PLAN, Some(&profile)).await;
        assert_eq!(state, RunState::Completed, "{mechanism}: {results:?}");
        if mechanism == "PLAIN" {
            let (_, results) = run_with_profile(
                SECURE_PLAN,
                Some(&profile.replace("testpass", "wrong-password")),
            )
            .await;
            assert!(matches!(&results[0].status,StepStatus::Failed(s) if s.contains("arm failed")));
            assert!(
                !serde_json::to_string(&results)
                    .unwrap()
                    .contains("wrong-password")
            );
        }
        broker.rm().await.unwrap();
    }
    issuer.abort();
}
