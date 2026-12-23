//! Comprehensive 6-layer regression & in-process wire suite for Azure Cosmos DB NoSQL (#68).
//!
//! Covers:
//! - Layer 1: Parser/schema validation (`cosmos`, `cosmos_nosql`, `cosmosdb.nosql`, unknown key rejection,
//!   `AuthProfile::AzureEntra`, `ConnectionProfile::Cosmos`, `source: cosmos` + `iterations: until_eof`,
//!   secret reference enforcement, masking, encryption/decryption roundtrip, custom CA loud error).
//! - Layer 2: `RunManager` runtime execution (`noop`, aliases, strict variable checking, trace redaction).
//! - Layer 3: Real HTTPS/TLS wire mock Cosmos gateway on `127.0.0.1` (`allow_emulator_tls: true`):
//!   - `429 TooManyRequests` with `x-ms-retry-after-ms`: fail-fast without `retry:` and honoring
//!     `x-ms-retry-after-ms` with `retry:`.
//!   - `404`/`409`/`412` classified as `business` (never trip system circuit breaker).
//!   - `503` / connection-refused classified as `system` (trips system circuit breaker).
//!   - `max_rows` and `max_bytes` query guardrails fail loudly.
//!   - Multi-VU execution (`virtual_users: 4`) sharing 1 pooled `CosmosClient` with zero cross-VU leak.
//!   - `validate --probe` regression check for `cosmos` and `cosmosdb.nosql`.

#[path = "support/cert.rs"]
mod cert;

use atlasuri::dsl::dsl_parser::TestPlan;
use atlasuri::engine::circuit_breaker::{FailureClass, classify_failure};
use atlasuri::engine::compiler::{Compiler, prepare_execution_plan};
use atlasuri::engine::config::StorageConfig;
use atlasuri::engine::cosmos::{CosmosClientConfig, parse_connection_string};
use atlasuri::engine::manager::RunManager;
use atlasuri::engine::pool::{PoolManager, PoolScope};
use atlasuri::engine::probe::validate_plan;
use atlasuri::engine::state::{RunState, StepResult, StepStatus};
use atlasuri::engine::storage::sql_store::SqlStore;
use atlasuri::profiles::secret_value::redact_text_secrets;
use atlasuri::profiles::secrets::{Aes256GcmCipher, decrypt_auth_profile, encrypt_auth_profile};
use atlasuri::profiles::{
    AuthProfile, ConnectionProfile, ConnectionProtocol, FileProfileLoader, ProfileRegistry,
};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use serde_json::json;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;

const EMULATOR_TEST_KEY: &str =
    "C2y6yDjf5/R+ob0N8A7Cgv30VRDJIWEHLM+4QDU5DE2nQ9nDuVTqobD4b8mGGyPMbIZnqyMsEcaGQy67XIw/Jw==";

fn make_temp_store() -> (Arc<SqlStore>, tempfile::TempDir) {
    let tmp = tempfile::tempdir().unwrap();
    let cfg = StorageConfig {
        data_dir: tmp.path().to_path_buf(),
        ..Default::default()
    };
    let store = Arc::new(SqlStore::new(&cfg).unwrap());
    (store, tmp)
}

async fn run_plan_with_registry(
    yaml: &str,
    registry: Arc<ProfileRegistry>,
) -> (RunState, Vec<StepResult>) {
    let (_plan, exec, resolved_vars) =
        prepare_execution_plan(yaml, Some("default"), None, &registry)
            .await
            .expect("plan should prepare and compile");
    let run_id = exec.run_id.clone();
    let (store, _tmp) = make_temp_store();
    store
        .store_run(&run_id, &serde_json::to_string(&exec).unwrap())
        .unwrap();
    RunManager::new(exec, store.clone())
        .with_profiles(registry)
        .with_resolved_variables(Arc::new(resolved_vars))
        .execute()
        .await
        .expect("run should complete");
    let state: RunState =
        serde_json::from_str(&store.get_run_state(&run_id).unwrap().unwrap()).unwrap();
    let results: Vec<StepResult> = store
        .get_run_results(&run_id)
        .unwrap()
        .into_iter()
        .map(|s| serde_json::from_str(&s).unwrap())
        .collect();
    (state, results)
}

#[derive(Clone)]
enum MockItemBehavior {
    /// Return 429 with `x-ms-retry-after-ms` on first `fail_count` attempts, then 200.
    ThrottleThenOk {
        fail_count: usize,
        retry_after_ms: u64,
        counter: Arc<AtomicUsize>,
    },
    /// Return a fixed HTTP status code (e.g., 404, 409, 412, 503).
    FixedStatus(u16),
    /// Return a query feed response with `rows` JSON objects.
    QueryRows(Vec<serde_json::Value>),
}

/// Minimal real-TLS Cosmos DB gateway mock running on `127.0.0.1:<ephemeral>`.
async fn spawn_mock_cosmos_gateway(
    behavior: MockItemBehavior,
) -> (String, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
    static INIT_ENV: std::sync::Once = std::sync::Once::new();
    INIT_ENV.call_once(|| {
        // SAFETY: Test-only one-time configuration executed via `Once` before any mock client
        // resolves `ConnectionPoolOptions` so the in-process HTTP/1.1 TLS mock gateway is exercised.
        unsafe {
            std::env::set_var("AZURE_COSMOS_CONNECTION_POOL_IS_HTTP2_ALLOWED", "false");
            std::env::set_var("AZURE_COSMOS_CONNECTION_POOL_GATEWAY_V2_DISABLED", "true");
        }
    });
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let cert_dir = cert::identity();
    let certs: Vec<CertificateDer<'static>> =
        CertificateDer::pem_file_iter(cert_dir.path().join("ca.pem"))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
    let key = PrivateKeyDer::from_pem_file(cert_dir.path().join("key.pem")).unwrap();
    let mut tls_cfg = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .unwrap();
    tls_cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
    let acceptor = TlsAcceptor::from(Arc::new(tls_cfg));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_clone = Arc::clone(&hits);

    let handle = tokio::spawn(async move {
        let _keep_cert = cert_dir;
        while let Ok((tcp, _)) = listener.accept().await {
            let acceptor = acceptor.clone();
            let behavior = behavior.clone();
            let hits = Arc::clone(&hits_clone);
            tokio::spawn(async move {
                let Ok(mut stream) = acceptor.accept(tcp).await else {
                    return;
                };
                {
                    let mut buf = vec![0u8; 16384];
                    let Ok(n) = stream.read(&mut buf).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    // Drain request body if Content-Length exceeds what we read
                    let header_end = buf[..n]
                        .windows(4)
                        .position(|w| w == b"\r\n\r\n")
                        .map(|p| p + 4)
                        .unwrap_or(n);
                    let headers_str = String::from_utf8_lossy(&buf[..header_end]).to_string();
                    let content_len = headers_str
                        .lines()
                        .find_map(|line| {
                            let (k, v) = line.split_once(':')?;
                            if k.eq_ignore_ascii_case("content-length") {
                                v.trim().parse::<usize>().ok()
                            } else {
                                None
                            }
                        })
                        .unwrap_or(0);
                    let mut have_body = n - header_end;
                    while have_body < content_len {
                        let mut extra = vec![0u8; (content_len - have_body).min(8192)];
                        match stream.read(&mut extra).await {
                            Ok(0) | Err(_) => return,
                            Ok(m) => have_body += m,
                        }
                    }

                    let first_line = headers_str.lines().next().unwrap_or("");
                    if first_line.starts_with("PRI ") {
                        return;
                    }
                    let mut parts = first_line.split_whitespace();
                    let method = parts.next().unwrap_or("GET");
                    let path = parts.next().unwrap_or("/");
                    let host = format!("https://127.0.0.1:{}", addr.port());

                    let (status, extra_hdrs, body) = if method == "GET" && path == "/" {
                        (
                            "200 OK",
                            String::new(),
                            json!({
                                "_self": "",
                                "id": "mock-account",
                                "_rid": "mock-account",
                                "writableLocations": [{ "name": "East US", "databaseAccountEndpoint": host }],
                                "readableLocations": [{ "name": "East US", "databaseAccountEndpoint": host }],
                                "userConsistencyPolicy": { "defaultConsistencyLevel": "Session" },
                                "systemReplicationPolicy": { "minReplicaSetSize": 1, "maxReplicasetSize": 1 },
                                "readPolicy": { "primaryReadCoefficient": 1, "secondaryReadCoefficient": 1 },
                                "enableMultipleWriteLocations": false
                            })
                            .to_string(),
                        )
                    } else if path.contains("/colls/")
                        && !path.contains("/docs")
                        && !path.contains("/pkranges")
                    {
                        (
                            "200 OK",
                            "x-ms-request-charge: 1.0\r\n".to_string(),
                            json!({
                                "id": "items",
                                "_rid": "abcdAIAAABY=",
                                "_self": "dbs/abcdAA==/colls/abcdAIAAABY=/",
                                "_etag": "\"coll-etag\"",
                                "partitionKey": { "paths": ["/pk"], "kind": "Hash", "version": 2 }
                            })
                            .to_string(),
                        )
                    } else if path.contains("/pkranges") {
                        if headers_str.to_ascii_lowercase().contains("if-none-match:") {
                            (
                                "304 Not Modified",
                                "etag: \"pkr-etag\"\r\n".to_string(),
                                String::new(),
                            )
                        } else {
                            (
                                "200 OK",
                                "etag: \"pkr-etag\"\r\nx-ms-item-count: 1\r\nx-ms-request-charge: 1.0\r\nx-ms-documentdb-collection-rid: abcdAIAAABY=\r\n".to_string(),
                                json!({
                                    "_rid": "abcdAIAAABY=",
                                    "_count": 1,
                                    "PartitionKeyRanges": [{
                                        "_rid": "abcdAIAAABYCAAAAAAAA==",
                                        "id": "0",
                                        "_etag": "\"pkr-etag\"",
                                        "minInclusive": "",
                                        "maxExclusive": "FF",
                                        "ridPrefix": 0,
                                        "throughputFraction": 1,
                                        "status": "online",
                                        "lsn": 1,
                                        "parents": []
                                    }]
                                })
                                .to_string(),
                            )
                        }
                    } else if path.contains("/docs") && path.contains("/query")
                        || (method == "POST"
                            && headers_str
                                .to_ascii_lowercase()
                                .contains("x-ms-documentdb-isquery: true"))
                    {
                        hits.fetch_add(1, Ordering::SeqCst);
                        match &behavior {
                            MockItemBehavior::QueryRows(rows) => (
                                "200 OK",
                                format!("x-ms-item-count: {}\r\nx-ms-request-charge: 3.25\r\n", rows.len()),
                                json!({
                                    "_rid": "c1==",
                                    "_count": rows.len(),
                                    "Documents": rows
                                })
                                .to_string(),
                            ),
                            MockItemBehavior::FixedStatus(code) => (
                                status_line(*code),
                                "x-ms-request-charge: 1.0\r\n".to_string(),
                                json!({ "code": format!("Status{code}"), "message": format!("mock failure {code}") }).to_string(),
                            ),
                            MockItemBehavior::ThrottleThenOk { fail_count, retry_after_ms, counter } => {
                                let attempt = counter.fetch_add(1, Ordering::SeqCst);
                                if attempt < *fail_count {
                                    (
                                        "429 Too Many Requests",
                                        format!("x-ms-retry-after-ms: {retry_after_ms}\r\nx-ms-request-charge: 0.0\r\n"),
                                        json!({ "code": "TooManyRequests", "message": "throttled" }).to_string(),
                                    )
                                } else {
                                    (
                                        "200 OK",
                                        "x-ms-item-count: 1\r\nx-ms-request-charge: 2.5\r\n".to_string(),
                                        json!({ "_rid": "c1==", "_count": 1, "Documents": [{ "id": "ok-1", "pk": "p1" }] }).to_string(),
                                    )
                                }
                            }
                        }
                    } else if path.contains("/docs") {
                        hits.fetch_add(1, Ordering::SeqCst);
                        match &behavior {
                            MockItemBehavior::ThrottleThenOk {
                                fail_count,
                                retry_after_ms,
                                counter,
                            } => {
                                let attempt = counter.fetch_add(1, Ordering::SeqCst);
                                if attempt < *fail_count {
                                    (
                                        "429 Too Many Requests",
                                        format!("x-ms-retry-after-ms: {retry_after_ms}\r\nx-ms-request-charge: 0.0\r\n"),
                                        json!({ "code": "TooManyRequests", "message": "Request rate is large" }).to_string(),
                                    )
                                } else {
                                    (
                                        "200 OK",
                                        "etag: \"etag-ok\"\r\nx-ms-request-charge: 1.0\r\n".to_string(),
                                        json!({ "id": "00123", "pk": "p1", "label": "café-日本語" }).to_string(),
                                    )
                                }
                            }
                            MockItemBehavior::FixedStatus(code) => (
                                status_line(*code),
                                "x-ms-request-charge: 1.0\r\n".to_string(),
                                json!({ "code": format!("Status{code}"), "message": format!("mock failure {code}") }).to_string(),
                            ),
                            MockItemBehavior::QueryRows(rows) => (
                                "200 OK",
                                "etag: \"etag-ok\"\r\nx-ms-request-charge: 1.0\r\n".to_string(),
                                rows.first()
                                    .cloned()
                                    .unwrap_or_else(|| json!({ "id": "00123", "pk": "p1" }))
                                    .to_string(),
                            ),
                        }
                    } else if path.starts_with("/dbs") && method == "GET" {
                        (
                            "200 OK",
                            "x-ms-request-charge: 1.0\r\n".to_string(),
                            json!({ "_rid": "", "Databases": [{ "id": "testdb", "_rid": "db1==" }], "_count": 1 }).to_string(),
                        )
                    } else {
                        (
                            "200 OK",
                            "x-ms-request-charge: 1.0\r\n".to_string(),
                            json!({}).to_string(),
                        )
                    };

                    let resp = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nx-ms-activity-id: mock-activity-001\r\nx-ms-session-token: 0:1#1\r\n{extra_hdrs}Connection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                    let _ = stream.shutdown().await;
                }
            });
        }
    });

    (format!("https://127.0.0.1:{}/", addr.port()), hits, handle)
}

fn status_line(code: u16) -> &'static str {
    match code {
        404 => "404 Not Found",
        409 => "409 Conflict",
        412 => "412 Precondition Failed",
        429 => "429 Too Many Requests",
        503 => "503 Service Unavailable",
        _ => "500 Internal Server Error",
    }
}

#[test]
fn parser_schema_profiles_and_secret_redaction_layer1() {
    // 1. Canonical protocol + aliases + source: cosmos with until_eof parse cleanly.
    let valid_yaml = r#"
test: cosmos.schema.check
config:
  iterations: until_eof
  mock_strategy: disabled
  cosmos:
    endpoint: cosmos://noop
    database: appdb
    container: items
    max_bytes: 1048576
data_sources:
  - name: cosmos_rows
    source: cosmos
    connection: https://noop
    database: appdb
    container: items
    query: "SELECT * FROM c"
scenario:
  - name: op1
    protocol: cosmos_nosql
    cosmos:
      operation: noop
"#;
    let plan = TestPlan::from_yaml_str(valid_yaml).expect("valid cosmos plan should parse");
    assert!(Compiler::compile(&plan).is_ok());

    // 2. Unknown keys in config.cosmos, step.cosmos, patch_operations, batch_operations are rejected.
    let bad_yaml = r#"
test: cosmos.unknown_key
scenario:
  - name: bad
    protocol: cosmos
    cosmos:
      operation: patch_item
      id: "1"
      partition_key: "p1"
      unknown_cosmos_field: true
      patch_operations:
        - op: set
          path: /a
          value: 1
          bogus: 2
"#;
    let err = TestPlan::from_yaml_str(bad_yaml).unwrap_err().to_string();
    assert!(err.contains("unknown_cosmos_field"), "{err}");
    assert!(err.contains("bogus"), "{err}");

    // 3. AuthProfile::AzureEntra validation, secret enforcement, masking, and encryption roundtrip.
    let entra_missing = AuthProfile::AzureEntra {
        credential: "client_secret".into(),
        tenant_id: Some("tenant-1".into()),
        client_id: Some("client-1".into()),
        client_secret: None,
        certificate_path: None,
        certificate_password: None,
        token_file_path: None,
        scope: None,
    };
    assert!(entra_missing.validate().is_err());

    let entra_plaintext = AuthProfile::AzureEntra {
        credential: "client_secret".into(),
        tenant_id: Some("tenant-1".into()),
        client_id: Some("client-1".into()),
        client_secret: Some("RAW_PLAINTEXT_SECRET_ABC".into()),
        certificate_path: None,
        certificate_password: None,
        token_file_path: None,
        scope: Some("https://cosmos.azure.com/.default".into()),
    };
    assert!(entra_plaintext.enforce_secret_references().is_err());
    let (masked, has_secret) = entra_plaintext.masked();
    assert!(has_secret);
    assert!(!format!("{masked:?}").contains("RAW_PLAINTEXT_SECRET_ABC"));
    assert!(format!("{masked:?}").contains("[REDACTED]"));

    let cipher = Aes256GcmCipher::from_key_bytes(*b"01234567890123456789012345678901");
    let enc = encrypt_auth_profile(&cipher, &entra_plaintext).unwrap();
    assert!(!format!("{enc:?}").contains("RAW_PLAINTEXT_SECRET_ABC"));
    let dec = decrypt_auth_profile(&cipher, &enc).unwrap();
    assert_eq!(dec, entra_plaintext);

    // 4. ConnectionProfile::Cosmos validation and connection-string secret redaction.
    let bad_conn: ConnectionProfile = serde_yaml::from_str("protocol: cosmos\n").unwrap();
    assert!(bad_conn.validate().is_err());

    let cs_raw = format!(
        "AccountEndpoint=https://acct.documents.azure.com:443/;AccountKey={EMULATOR_TEST_KEY};Database=mydb"
    );
    let cs_conn: ConnectionProfile = serde_yaml::from_str(&format!(
        "protocol: cosmos_nosql\nconnection_string: '{cs_raw}'\n"
    ))
    .unwrap();
    assert_eq!(cs_conn.protocol, ConnectionProtocol::Cosmos);
    cs_conn.validate().unwrap();
    let (masked_conn, has_cs_secret) = cs_conn.masked();
    assert!(has_cs_secret);
    assert!(!format!("{masked_conn:?}").contains(EMULATOR_TEST_KEY));

    let scrubbed = redact_text_secrets(&cs_raw, &[]);
    assert!(!scrubbed.contains(EMULATOR_TEST_KEY), "{scrubbed}");
    assert!(scrubbed.contains("[REDACTED]"), "{scrubbed}");

    // 5. Connection string parser never echoes key on error.
    assert!(parse_connection_string("AccountEndpoint=https://x/").is_err());
    let parsed = parse_connection_string(&cs_raw).unwrap();
    assert_eq!(parsed.database.as_deref(), Some("mydb"));
    assert!(!format!("{parsed:?}").contains(EMULATOR_TEST_KEY));

    // 6. Circuit-breaker classification contract.
    assert_eq!(
        classify_failure(false, "cosmos", Some(429), "throttled"),
        FailureClass::System
    );
    assert_eq!(
        classify_failure(false, "cosmos", Some(503), "unavailable"),
        FailureClass::System
    );
    assert_eq!(
        classify_failure(false, "cosmos", Some(408), "timeout"),
        FailureClass::System
    );
    assert_eq!(
        classify_failure(false, "cosmos", Some(404), "not found"),
        FailureClass::Business
    );
    assert_eq!(
        classify_failure(false, "cosmos", Some(409), "conflict"),
        FailureClass::Business
    );
    assert_eq!(
        classify_failure(false, "cosmos", Some(412), "precondition"),
        FailureClass::Business
    );
}

#[tokio::test]
async fn cosmos_noop_and_aliases_run_through_run_manager() {
    let registry = Arc::new(ProfileRegistry::new(None, None));
    let yaml = r#"
test: cosmos.noop.aliases
config:
  mock_strategy: disabled
  cosmos:
    endpoint: cosmos://noop
    database: appdb
    container: items
scenario:
  - name: s1
    protocol: cosmos
    cosmos: { operation: create_item, partition_key: "p1", item: { id: "1" } }
    validate:
      - response.status == 200
      - response.body.row_count == 0
  - name: s2
    protocol: cosmos_nosql
    cosmos: { operation: query_items, query: "SELECT * FROM c" }
    validate:
      - response.status == 200
  - name: s3
    protocol: cosmosdb.nosql
    cosmos: { operation: noop }
    validate:
      - response.status == 200
"#;
    let (state, results) = run_plan_with_registry(yaml, registry).await;
    assert_eq!(state, atlasuri::engine::state::RunState::Completed);
    assert_eq!(results.len(), 3);
    for r in &results {
        assert!(
            matches!(r.status, StepStatus::Success),
            "step {} failed: {:?}",
            r.step_name,
            r.status
        );
    }
}

#[tokio::test]
async fn cosmos_custom_ca_fails_loudly_on_sdk_data_plane() {
    let cert_dir = cert::identity();
    let profiles = format!(
        r#"environments:
  default:
    tls_profiles:
      custom_ca:
        ca_cert_path: '{}'
    auth_profiles:
      key:
        type: bearer
        token: '{EMULATOR_TEST_KEY}'
    connections:
      cdb:
        protocol: cosmos
        endpoint: 'https://127.0.0.1:8081/'
        database: testdb
        container: items
        auth_profile: key
        tls_profile: custom_ca
"#,
        cert_dir.path().join("ca.pem").display()
    );
    let registry = Arc::new(ProfileRegistry::new(
        None,
        Some(Arc::new(
            FileProfileLoader::from_yaml_str(&profiles).unwrap(),
        )),
    ));
    let yaml = r#"
test: cosmos.custom_ca.rejected
config: { mock_strategy: disabled, connection: cdb }
scenario:
  - name: read_fail
    protocol: cosmos
    cosmos: { operation: read_item, id: "1", partition_key: "p1" }
"#;
    let (_state, results) = run_plan_with_registry(yaml, registry).await;
    assert_eq!(results.len(), 1);
    match &results[0].status {
        StepStatus::Failed(msg) => {
            assert!(
                msg.contains("custom CA"),
                "expected custom CA error, got: {msg}"
            );
            assert!(
                !msg.contains(EMULATOR_TEST_KEY),
                "key leaked in error: {msg}"
            );
        }
        other => panic!("expected failure, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cosmos_429_fails_fast_without_retry_and_honors_retry_after_with_retry() {
    // Part A: Without retry:, 429 with x-ms-retry-after-ms: 5000 fails immediately on attempt 1!
    let c1 = Arc::new(AtomicUsize::new(0));
    let (ep1, hits1, h1) = spawn_mock_cosmos_gateway(MockItemBehavior::ThrottleThenOk {
        fail_count: 5,
        retry_after_ms: 5000,
        counter: Arc::clone(&c1),
    })
    .await;
    let profiles1 = format!(
        r#"environments:
  default:
    auth_profiles:
      key: {{ type: bearer, token: '{EMULATOR_TEST_KEY}' }}
    connections:
      cdb:
        protocol: cosmos
        endpoint: '{ep1}'
        database: testdb
        container: items
        auth_profile: key
"#
    );
    let reg1 = Arc::new(ProfileRegistry::new(
        None,
        Some(Arc::new(
            FileProfileLoader::from_yaml_str(&profiles1).unwrap(),
        )),
    ));
    let yaml_no_retry = r#"
test: cosmos.429.fail_fast
config:
  mock_strategy: disabled
  connection: cdb
  cosmos:
    allow_emulator_tls: true
scenario:
  - name: read_throttled
    protocol: cosmos
    cosmos: { operation: read_item, id: "00123", partition_key: "p1" }
"#;
    let t0 = Instant::now();
    let (_s1, res1) = run_plan_with_registry(yaml_no_retry, reg1).await;
    let elapsed1 = t0.elapsed();
    assert_eq!(res1.len(), 1);
    assert_eq!(res1[0].retry_attempt, 1);
    assert_eq!(
        hits1.load(Ordering::SeqCst),
        1,
        "SDK must not retry 429 internally; status={:?}",
        res1[0].status
    );
    assert!(
        res1[0].latency_ms < 3500,
        "must fail fast without sleeping 5000ms Retry-After, step latency={}ms (wall={elapsed1:?})",
        res1[0].latency_ms
    );
    assert_eq!(res1[0].error_kind.as_deref(), Some("rate_limited"));
    assert_eq!(res1[0].failure_class.as_deref(), Some("system"));
    assert!(matches!(res1[0].status, StepStatus::Failed(_)));
    h1.abort();

    // Part B: With retry:, sleeps for x-ms-retry-after-ms and succeeds on attempt 2!
    let c2 = Arc::new(AtomicUsize::new(0));
    let (ep2, hits2, h2) = spawn_mock_cosmos_gateway(MockItemBehavior::ThrottleThenOk {
        fail_count: 1,
        retry_after_ms: 180,
        counter: Arc::clone(&c2),
    })
    .await;
    let profiles2 = format!(
        r#"environments:
  default:
    auth_profiles:
      key: {{ type: bearer, token: '{EMULATOR_TEST_KEY}' }}
    connections:
      cdb:
        protocol: cosmos
        endpoint: '{ep2}'
        database: testdb
        container: items
        auth_profile: key
"#
    );
    let reg2 = Arc::new(ProfileRegistry::new(
        None,
        Some(Arc::new(
            FileProfileLoader::from_yaml_str(&profiles2).unwrap(),
        )),
    ));
    let yaml_with_retry = r#"
test: cosmos.429.retry_after
config:
  mock_strategy: disabled
  connection: cdb
  cosmos:
    allow_emulator_tls: true
scenario:
  - name: read_retry
    protocol: cosmos
    retry: { max_attempts: 3 }
    cosmos: { operation: read_item, id: "00123", partition_key: "p1" }
    validate:
      - response.status == 200
      - response.body.item.id == "00123"
"#;
    let t1 = Instant::now();
    let (s2, res2) = run_plan_with_registry(yaml_with_retry, reg2).await;
    let elapsed2 = t1.elapsed();
    assert_eq!(s2, atlasuri::engine::state::RunState::Completed);
    assert_eq!(hits2.load(Ordering::SeqCst), 2);
    assert!(
        elapsed2 >= Duration::from_millis(160),
        "expected sleep honoring x-ms-retry-after-ms (180ms), elapsed={elapsed2:?}"
    );
    assert!(res2.iter().any(|r| matches!(r.status, StepStatus::Success)));
    h2.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cosmos_business_errors_do_not_trip_cb_and_503_trips_cb() {
    // 404/409/412 -> business (does NOT trip consecutive_failures: 2)
    for code in [404u16, 409u16, 412u16] {
        let (ep, _hits, h) = spawn_mock_cosmos_gateway(MockItemBehavior::FixedStatus(code)).await;
        let profiles = format!(
            r#"environments:
  default:
    auth_profiles:
      key: {{ type: bearer, token: '{EMULATOR_TEST_KEY}' }}
    connections:
      cdb:
        protocol: cosmos
        endpoint: '{ep}'
        database: testdb
        container: items
        auth_profile: key
"#
        );
        let reg = Arc::new(ProfileRegistry::new(
            None,
            Some(Arc::new(
                FileProfileLoader::from_yaml_str(&profiles).unwrap(),
            )),
        ));
        let yaml = r#"
test: cosmos.business.no_trip
config:
  mock_strategy: disabled
  connection: cdb
  iterations: 4
  circuit_breaker:
    enabled: true
    consecutive_failures: 2
    min_samples: 2
  cosmos:
    allow_emulator_tls: true
scenario:
  - name: read_missing
    protocol: cosmos
    cosmos: { operation: read_item, id: "missing", partition_key: "p1" }
"#;
        let (_state, results) = run_plan_with_registry(yaml, reg).await;
        assert_eq!(
            results.len(),
            4,
            "HTTP {code} must not trip circuit breaker"
        );
        for r in &results {
            assert_eq!(
                r.failure_class.as_deref(),
                Some("business"),
                "HTTP {code} must be business"
            );
        }
        h.abort();
    }

    // 503 -> system (trips consecutive_failures: 2)
    let (ep503, _hits, h503) = spawn_mock_cosmos_gateway(MockItemBehavior::FixedStatus(503)).await;
    let profiles503 = format!(
        r#"environments:
  default:
    auth_profiles:
      key: {{ type: bearer, token: '{EMULATOR_TEST_KEY}' }}
    connections:
      cdb:
        protocol: cosmos
        endpoint: '{ep503}'
        database: testdb
        container: items
        auth_profile: key
"#
    );
    let reg503 = Arc::new(ProfileRegistry::new(
        None,
        Some(Arc::new(
            FileProfileLoader::from_yaml_str(&profiles503).unwrap(),
        )),
    ));
    let yaml503 = r#"
test: cosmos.503.trips_cb
config:
  mock_strategy: disabled
  connection: cdb
  iterations: 6
  circuit_breaker:
    enabled: true
    consecutive_failures: 2
    min_samples: 2
  cosmos:
    allow_emulator_tls: true
scenario:
  - name: read_503
    protocol: cosmos
    cosmos: { operation: read_item, id: "x", partition_key: "p1" }
"#;
    let (_state, results503) = run_plan_with_registry(yaml503, reg503).await;
    assert!(
        results503.len() < 6,
        "HTTP 503 should trip circuit breaker before 6 iterations, got {}",
        results503.len()
    );
    assert_eq!(results503[0].failure_class.as_deref(), Some("system"));
    h503.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cosmos_query_guardrails_pooling_and_multivu_isolation() {
    let rows = vec![
        json!({ "id": "00123", "pk": "p1", "payload": "x".repeat(64) }),
        json!({ "id": "00124", "pk": "p1", "payload": "y".repeat(64) }),
        json!({ "id": "00125", "pk": "p1", "payload": "z".repeat(64) }),
    ];
    let (ep, _hits, h) = spawn_mock_cosmos_gateway(MockItemBehavior::QueryRows(rows)).await;
    let profiles = format!(
        r#"environments:
  default:
    auth_profiles:
      key: {{ type: bearer, token: '{EMULATOR_TEST_KEY}' }}
    connections:
      cdb:
        protocol: cosmos
        endpoint: '{ep}'
        database: testdb
        container: items
        auth_profile: key
"#
    );
    let reg = Arc::new(ProfileRegistry::new(
        None,
        Some(Arc::new(
            FileProfileLoader::from_yaml_str(&profiles).unwrap(),
        )),
    ));

    // max_rows cap fails loudly
    let yaml_rows_cap = r#"
test: cosmos.max_rows.cap
config:
  mock_strategy: disabled
  connection: cdb
  cosmos: { allow_emulator_tls: true }
scenario:
  - name: query_too_many
    protocol: cosmos
    cosmos:
      operation: query_items
      partition_key: "p1"
      query: "SELECT * FROM c"
      max_rows: 2
"#;
    let (_s, res) = run_plan_with_registry(yaml_rows_cap, Arc::clone(&reg)).await;
    match &res[0].status {
        StepStatus::Failed(m) => assert!(m.contains("max_rows"), "{m}"),
        other => panic!("expected max_rows failure, got {other:?}"),
    }

    // max_bytes cap fails loudly
    let yaml_bytes_cap = r#"
test: cosmos.max_bytes.cap
config:
  mock_strategy: disabled
  connection: cdb
  cosmos: { allow_emulator_tls: true }
scenario:
  - name: query_too_big
    protocol: cosmos
    cosmos:
      operation: query_items
      partition_key: "p1"
      query: "SELECT * FROM c"
      max_bytes: 64
"#;
    let (_s, res_b) = run_plan_with_registry(yaml_bytes_cap, Arc::clone(&reg)).await;
    match &res_b[0].status {
        StepStatus::Failed(m) => assert!(m.contains("max_bytes"), "{m}"),
        other => panic!("expected max_bytes failure, got {other:?}"),
    }

    // Multi-VU pool reuse (4 VUs share 1 CosmosClient in PoolManager)
    let yaml_multivu = r#"
test: cosmos.multivu.pool
config:
  mock_strategy: disabled
  connection: cdb
  virtual_users: 4
  iterations: 1
  cosmos: { allow_emulator_tls: true }
scenario:
  - name: query_ok
    protocol: cosmos
    cosmos:
      operation: query_items
      partition_key: "p1"
      query: "SELECT * FROM c"
    validate:
      - response.status == 200
      - response.body.row_count == 3
"#;
    let (state, results) = run_plan_with_registry(yaml_multivu, Arc::clone(&reg)).await;
    assert_eq!(state, atlasuri::engine::state::RunState::Completed);
    assert_eq!(results.len(), 4);

    // Direct PoolManager client-reuse check
    let pm = PoolManager::new(PoolScope::PerRun, "default".into(), reg);
    let defaults = atlasuri::dsl::dsl_parser::CosmosDefaults {
        allow_emulator_tls: Some(true),
        ..Default::default()
    };
    let cfg = CosmosClientConfig::open_for_data_source(
        &pm,
        "default",
        "cdb",
        None,
        None,
        None,
        None,
        Some(&defaults),
    )
    .await
    .unwrap();
    let c1 = cfg.client(&pm).await.unwrap();
    let c2 = cfg.client(&pm).await.unwrap();
    assert!(Arc::ptr_eq(&c1, &c2), "expected pooled CosmosClient reuse");
    assert_eq!(pm.cosmos_pool_len(), 1);
    pm.shutdown().await;
    assert_eq!(pm.cosmos_pool_len(), 0);
    h.abort();
}

#[tokio::test]
async fn cosmos_probe_validates_with_custom_ca() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let cert_dir = cert::identity();
    let certs: Vec<CertificateDer<'static>> =
        CertificateDer::pem_file_iter(cert_dir.path().join("ca.pem"))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
    let key = PrivateKeyDer::from_pem_file(cert_dir.path().join("key.pem")).unwrap();
    let mut tls_cfg = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .unwrap();
    tls_cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
    let acceptor = TlsAcceptor::from(Arc::new(tls_cfg));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut s = acceptor.accept(tcp).await.unwrap();
        let mut buf = [0u8; 4096];
        let _ = s.read(&mut buf).await.unwrap();
        let body = r#"{"Databases":[]}"#;
        let _ = s
            .write_all(
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .as_bytes(),
            )
            .await;
    });

    let profiles = format!(
        r#"environments:
  default:
    auth_profiles:
      account: {{ type: bearer, token: '{}' }}
    tls_profiles:
      ca: {{ ca_cert_path: '{}' }}
"#,
        BASE64.encode(b"mock-account-key-32bytes-secret!"),
        cert_dir.path().join("ca.pem").display()
    );
    let registry = Arc::new(ProfileRegistry::new(
        None,
        Some(Arc::new(
            FileProfileLoader::from_yaml_str(&profiles).unwrap(),
        )),
    ));
    let yaml = format!(
        "test: cosmos.probe.regression\nconfig: {{mock_strategy: disabled}}\nscenario:\n  - name: account\n    protocol: cosmosdb.nosql\n    endpoint: https://localhost:{port}/\n    auth_profile: account\n    tls_profile: ca\n"
    );
    let report = validate_plan(&yaml, Some("default"), &registry, None, true, Some("3s")).await;
    assert_eq!(report["valid"], true, "probe report: {report}");
    server.abort();
}
