#[path = "support/cert.rs"]
mod cert;
use atlasuri::{
    dsl::dsl_parser::TestPlan,
    engine::{
        compiler::Compiler,
        config::StorageConfig,
        context::VuContext,
        manager::RunManager,
        pool::{PoolManager, PoolScope},
        state::{RunState, StepResult},
        storage::SqlStore,
    },
    profiles::{FileProfileLoader, ProfileRegistry},
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tonic::{
    body::BoxBody,
    codegen::{BoxFuture, Service, http},
    transport::{Certificate, Identity, Server, ServerTlsConfig},
};

fn registry(yaml: &str) -> Arc<ProfileRegistry> {
    let file = FileProfileLoader::from_yaml_str(yaml).unwrap();
    Arc::new(ProfileRegistry::new(None, Some(Arc::new(file))))
}

async fn run(yaml: &str, profiles: &str) -> (RunState, Vec<StepResult>) {
    let plan = Compiler::compile(&TestPlan::from_yaml_str(yaml).unwrap()).unwrap();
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
        .with_profiles(registry(profiles))
        .execute()
        .await
        .unwrap();
    (
        serde_json::from_str(&store.get_run_state(&id).unwrap().unwrap()).unwrap(),
        store
            .get_run_results(&id)
            .unwrap()
            .iter()
            .map(|r| serde_json::from_str(r).unwrap())
            .collect(),
    )
}

#[derive(Clone)]
struct Health;
impl tonic::server::NamedService for Health {
    const NAME: &'static str = "grpc.health.v1.Health";
}
impl tonic::server::UnaryService<String> for Health {
    type Response = i32;
    type Future = BoxFuture<tonic::Response<i32>, tonic::Status>;
    fn call(&mut self, request: tonic::Request<String>) -> Self::Future {
        Box::pin(async move {
            if request
                .metadata()
                .get("authorization")
                .is_some_and(|v| v == "Bearer refreshed")
            {
                Ok(tonic::Response::new(1))
            } else {
                Err(tonic::Status::unauthenticated("expired"))
            }
        })
    }
}
impl Service<http::Request<BoxBody>> for Health {
    type Response = http::Response<BoxBody>;
    type Error = std::convert::Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;
    fn poll_ready(
        &mut self,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }
    fn call(&mut self, req: http::Request<BoxBody>) -> Self::Future {
        assert_eq!(req.uri().path(), "/grpc.health.v1.Health/Check");
        Box::pin(async move {
            Ok(
                tonic::server::Grpc::new(tonic::codec::ProstCodec::default())
                    .unary(Health, req)
                    .await,
            )
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grpc_mtls_and_single_flight_refresh() {
    atlasuri::telemetry::ensure_rustls_crypto_provider();
    let dir = cert::identity();
    let root = dir.path().display();
    let cert = std::fs::read(dir.path().join("ca.pem")).unwrap();
    let key = std::fs::read(dir.path().join("key.pem")).unwrap();
    std::fs::write(
        dir.path().join("health.proto"),
        r#"syntax = "proto3";
package grpc.health.v1;
service Health { rpc Check (Query) returns (Result); }
message Query { string service = 1; }
message Result { int32 status = 1; }"#,
    )
    .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = Server::builder()
        .tls_config(
            ServerTlsConfig::new()
                .identity(Identity::from_pem(cert.clone(), key))
                .client_ca_root(Certificate::from_pem(cert)),
        )
        .unwrap()
        .add_service(Health);
    let grpc = tokio::spawn(
        server.serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    let issuer = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let issuer_addr = issuer.local_addr().unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let issued = calls.clone();
    let idp = tokio::spawn(async move {
        while let Ok((mut socket, _)) = issuer.accept().await {
            let mut buf = [0; 4096];
            socket.read_exact(&mut buf[..4]).await.unwrap();
            assert_eq!(&buf[..4], b"POST");
            let _ = socket.read(&mut buf).await.unwrap();
            let token = if issued.fetch_add(1, Ordering::SeqCst).is_multiple_of(2) {
                "expired"
            } else {
                "refreshed"
            };
            let body = format!(r#"{{"access_token":"{token}","expires_in":3600}}"#);
            socket
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
        }
    });
    let profiles = format!(
        r#"environments:
  default:
    auth_profiles:
      token:
        type: oauth2_client_credentials
        token_url: http://{issuer_addr}/token
        client_id: app
        client_secret: test-password
        retry_on_401: true
    connections:
      rpc:
        protocol: grpc
        endpoint: https://{addr}
        proto: {root}/health.proto
        timeout: 4s
        pool: {{channels: 2, acquire_timeout: 3s}}
        auth_profile: token
        tls:
          ca_cert_path: {root}/ca.pem
          client_cert_path: {root}/ca.pem
          client_key_path: {root}/key.pem
          domain_name: localhost
"#
    );
    let yaml = r#"test: grpc.auth.refresh
config: {mock_strategy: disabled, virtual_users: 8, trace_mode: full}
scenario:
  - name: call
    protocol: grpc
    connection: rpc
    service: grpc.health.v1.Health/Check
    message: {}
    validate: ["response.status == 0", "json.status == 1"]
"#;
    for profile in [
        profiles.clone(),
        profiles.replace("domain_name: localhost", "insecure_skip_verify: true"),
    ] {
        calls.store(0, Ordering::SeqCst);
        let (state, results) = run(yaml, &profile).await;
        assert_eq!(state, RunState::Completed, "{results:?}");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }
    let report =
        atlasuri::engine::probe::validate_plan(yaml, None, &registry(&profiles), None, true, None)
            .await;
    assert_eq!(report["valid"], true, "{report}");
    assert_eq!(
        report["probes"][0]["detail"],
        "gRPC health returned SERVING"
    );
    let single = yaml.replace("virtual_users: 8", "virtual_users: 1");
    calls.store(0, Ordering::SeqCst);
    let (state, _) = run(
        &single,
        &profiles.replace("retry_on_401: true", "retry_on_401: false"),
    )
    .await;
    assert!(matches!(state, RunState::Failed(_)));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    for invalid in [
        profiles.replace("domain_name: localhost", "domain_name: wrong.test"),
        profiles
            .lines()
            .filter(|l| !l.contains("client_cert_path") && !l.contains("client_key_path"))
            .collect::<Vec<_>>()
            .join("\n"),
    ] {
        assert!(matches!(
            run(&single, &invalid).await.0,
            RunState::Failed(_)
        ));
    }
    grpc.abort();
    idp.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_credentials_limits_and_shutdown_are_isolated() {
    use testcontainers::{
        GenericImage, ImageExt,
        core::{IntoContainerPort, WaitFor},
        runners::AsyncRunner,
    };
    let db = GenericImage::new("postgres", "15-alpine")
        .with_exposed_port(5432.tcp())
        .with_wait_for(WaitFor::message_on_stderr("listening on IPv4 address"))
        .with_env_var("POSTGRES_PASSWORD", "test-admin")
        .start()
        .await
        .unwrap();
    let port = db.get_host_port_ipv4(5432).await.unwrap();
    let url = format!("postgres://postgres:test-admin@127.0.0.1:{port}/postgres");
    let ctx = VuContext::new("local".into(), 0);
    let admin = ctx.get_postgres_client(&url).await.unwrap();
    for user in ["alice", "bob"] {
        sqlx::query(&format!("CREATE ROLE {user} LOGIN PASSWORD 'test-{user}'"))
            .execute(&admin)
            .await
            .unwrap();
    }
    let alice = ctx
        .get_postgres_client(&url.replace("postgres:test-admin", "alice:test-alice"))
        .await
        .unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT current_user::text")
            .fetch_one(&alice)
            .await
            .unwrap(),
        "alice"
    );
    let profiles = format!(
        r#"environments:
  default:
    auth_profiles:
      alice: {{type: credentials, username: alice, password: test-alice}}
      bob: {{type: credentials, username: bob, password: test-bob}}
      bad: {{type: credentials, username: bob, password: invalid}}
    connections:
      db:
        protocol: postgres
        url: postgres://127.0.0.1:{port}/postgres
        pool: {{max_connections: 2, acquire_timeout: 2s}}
"#
    );
    let yaml = r#"test: postgres.pool.auth
config: {mock_strategy: disabled, virtual_users: 3}
scenario:
  - name: first
    protocol: postgres
    connection: db
    auth_profile: alice
    query: SELECT current_user::text AS who
    validate: ['json.rows[0].who == "alice"']
  - name: second
    protocol: postgres
    connection: db
    auth_profile: bob
    query: SELECT current_user::text AS who
    validate: ['json.rows[0].who == "bob"']
"#;
    let (state, results) = run(yaml, &profiles).await;
    assert_eq!(state, RunState::Completed, "{results:?}");
    let (bad, _) = run(
        &yaml.replace("auth_profile: bob", "auth_profile: bad"),
        &profiles,
    )
    .await;
    assert!(matches!(bad, RunState::Failed(_)));
    let probe_yaml = yaml.replace(
        "SELECT current_user::text AS who",
        "SELECT nonexistent_column FROM absent_table",
    );
    let report = atlasuri::engine::probe::validate_plan(
        &probe_yaml,
        None,
        &registry(&profiles),
        None,
        true,
        None,
    )
    .await;
    assert_eq!(report["valid"], true, "{report}");
    assert_eq!(report["probes"].as_array().unwrap().len(), 2);
    let report = atlasuri::engine::probe::validate_plan(
        &probe_yaml.replace("auth_profile: bob", "auth_profile: bad"),
        None,
        &registry(&profiles),
        None,
        true,
        None,
    )
    .await;
    assert_eq!(report["valid"], false);
    assert_eq!(report["probes"][0]["ok"], true);
    assert_eq!(report["probes"][1]["ok"], false);
    assert!(!report.to_string().contains("test-alice"));
    let feed = format!(
        r#"test: postgres.probe.feed
config: {{mock_strategy: disabled}}
data_sources:
  - name: records
    source: postgres
    connection: "{url}"
    query: SELECT missing FROM absent_table
scenario:
  - name: local
    protocol: script
    script: 'context.done = true;'
"#
    );
    let report =
        atlasuri::engine::probe::validate_plan(&feed, None, &registry(&profiles), None, true, None)
            .await;
    assert_eq!(report["valid"], true, "{report}");
    assert_eq!(report["probes"][0]["step"], "data_sources.records");
    assert!(!report.to_string().contains("test-admin"));
    let pm = PoolManager::new(PoolScope::PerRun, "default".into(), registry(&profiles));
    let plan = Compiler::compile(&TestPlan::from_yaml_str(yaml).unwrap()).unwrap();
    let mut resolved = pm
        .resolve_step_profiles(&plan.tasks[0].step_definition, &Default::default())
        .unwrap();
    let mut pools = Vec::new();
    for size in [1, 2] {
        resolved
            .connection
            .as_mut()
            .unwrap()
            .spec
            .pool
            .as_mut()
            .unwrap()
            .max_connections = Some(size);
        let pool = pm
            .get_postgres_pool(
                resolved.connection.as_ref(),
                None,
                resolved.auth.as_ref(),
                None,
            )
            .await
            .unwrap();
        assert_eq!(pool.options().get_max_connections(), size);
        pools.push(pool);
    }
    pm.get_shared_http_client(None, None, None, Default::default())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(6), pm.shutdown())
        .await
        .unwrap();
    assert!(pools.iter().all(sqlx::PgPool::is_closed));
    assert_eq!(pm.shared_http_client_count(), 0);
    assert!(
        pm.get_shared_http_client(None, None, None, Default::default())
            .await
            .is_err()
    );
}
