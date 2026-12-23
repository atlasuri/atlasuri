use actix_web::{App, HttpRequest, HttpResponse, HttpServer, web};
use atlasuri::dsl::dsl_parser::TestPlan;
use atlasuri::engine::compiler::Compiler;
use atlasuri::engine::config::StorageConfig;
use atlasuri::engine::context::VuContext;
use atlasuri::engine::manager::RunManager;
use atlasuri::engine::state::StepResult;
use atlasuri::engine::storage::SqlStore;
use atlasuri::mcp::server::McpBackend;
use atlasuri::metrics::RunSummary;
use atlasuri::profiles::{
    AuthProfile, ConnectionProfile, ConnectionProtocol, EnforceSecret, OAuthTokenCache,
    ResolvedVariables, SecretString, SledProfileStore, TlsProfile, VariableProfile, VariableValue,
};
use std::collections::HashMap;
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use tempfile::tempdir;

fn make_store() -> (Arc<SqlStore>, tempfile::TempDir) {
    let dir = tempdir().unwrap();
    let cfg = StorageConfig {
        data_dir: dir.path().to_path_buf(),
        ..Default::default()
    };
    let store = Arc::new(SqlStore::new(&cfg).unwrap());
    (store, dir)
}

#[derive(Default)]
struct CapturedWire {
    target: String,
    headers: HashMap<String, String>,
    body: String,
}

fn spawn_echo_server(
    captured: Arc<Mutex<Vec<CapturedWire>>>,
) -> (u16, actix_web::dev::ServerHandle) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = HttpServer::new(move || {
        let captured = Arc::clone(&captured);
        App::new().default_service(web::to(move |req: HttpRequest, body: web::Bytes| {
            let captured = Arc::clone(&captured);
            async move {
                let mut headers = HashMap::new();
                for (k, v) in req.headers() {
                    if let Ok(val) = v.to_str() {
                        headers.insert(k.as_str().to_ascii_lowercase(), val.to_string());
                    }
                }
                let body_str = String::from_utf8_lossy(&body).to_string();
                let target = if let Some(q) = req.uri().query() {
                    format!("{}?{}", req.path(), q)
                } else {
                    req.path().to_string()
                };
                captured.lock().unwrap().push(CapturedWire {
                    target,
                    headers,
                    body: body_str,
                });

                HttpResponse::Ok().content_type("application/xml").body(
                    "<resp><password>LIVE_XML_SECRET_666</password><status>ok</status></resp>",
                )
            }
        }))
    })
    .listen(listener)
    .unwrap()
    .run();
    let handle = server.handle();
    tokio::spawn(server);
    (port, handle)
}

#[test]
fn test_secret_string_enforce_secret_and_redacting_debug_impls() {
    let sec = SecretString::new("MY_PLAIN_SECRET_123");
    assert_eq!(sec.expose_secret(), "MY_PLAIN_SECRET_123");
    assert_eq!(format!("{sec}"), "[REDACTED]");
    assert_eq!(format!("{sec:?}"), "\"[REDACTED]\"");
    assert_eq!(serde_json::to_string(&sec).unwrap(), "\"[REDACTED]\"");

    // AuthProfile EnforceSecret rejects plaintext, allows references
    let plain_bearer = AuthProfile::Bearer {
        token: "raw-bearer-token-value".to_string(),
    };
    assert!(plain_bearer.enforce_secret_references().is_err());

    let ref_bearer = AuthProfile::Bearer {
        token: "env:API_TOKEN".to_string(),
    };
    assert!(ref_bearer.enforce_secret_references().is_ok());

    let plain_tls = TlsProfile {
        client_key_pem: Some("-----BEGIN PRIVATE KEY-----".to_string()),
        ..Default::default()
    };
    assert!(plain_tls.enforce_secret_references().is_err());

    let ref_tls = TlsProfile {
        client_key_pem: Some("enc:v1:abc:xyz".to_string()),
        ..Default::default()
    };
    assert!(ref_tls.enforce_secret_references().is_ok());

    // ConnectionProfile Debug redacts DB URL password, headers, and metadata
    let mut headers = HashMap::new();
    headers.insert("X-API-Key".to_string(), "CONN_HEADER_SECRET".to_string());
    let mut metadata = HashMap::new();
    metadata.insert(
        "authorization".to_string(),
        "Bearer CONN_META_SECRET".to_string(),
    );
    let conn = ConnectionProfile {
        protocol: ConnectionProtocol::Postgres,
        auth_profile: None,
        auth: None,
        tls_profile: None,
        tls: None,
        pool: None,
        base_url: None,
        headers: Some(headers),
        timeout: None,
        endpoint: None,
        proto: None,
        proto_includes: None,
        descriptor_set: None,
        metadata: Some(metadata),
        url: Some("postgres://appuser:CONN_DB_PASS@db.internal:5432/prod".to_string()),
        host: None,
        port: None,
        database: None,
        bind_dn: None,
        base_dn: None,
        kafka: Default::default(),
        brokers: None,
        topic: None,
        nodes: None,
        keyspace: None,
        container: None,
        region: None,
        preferred_regions: None,
        endpoints: None,
        collection: None,
    };
    let conn_dbg = format!("{conn:?}");
    assert!(
        !conn_dbg.contains("CONN_DB_PASS"),
        "leaked DB pass: {conn_dbg}"
    );
    assert!(
        !conn_dbg.contains("CONN_HEADER_SECRET"),
        "leaked hdr: {conn_dbg}"
    );
    assert!(
        !conn_dbg.contains("CONN_META_SECRET"),
        "leaked meta: {conn_dbg}"
    );
    assert!(conn_dbg.contains("[REDACTED]"));

    // VuContext Debug redacts secret variables and omits secret_values
    let mut ctx = VuContext::new("run-dbg".to_string(), 0);
    ctx.set("user_pwd".to_string(), "CTX_PWD_SECRET".to_string());
    ctx.secret_values.push("CTX_RAW_SECRET".to_string());
    let ctx_dbg = format!("{ctx:?}");
    assert!(
        !ctx_dbg.contains("CTX_PWD_SECRET"),
        "leaked ctx var: {ctx_dbg}"
    );
    assert!(
        !ctx_dbg.contains("CTX_RAW_SECRET"),
        "leaked secret_values: {ctx_dbg}"
    );
    assert!(ctx_dbg.contains("[REDACTED]"));

    // OAuthTokenCache Debug never leaks token string
    let cache = OAuthTokenCache::new();
    let cache_dbg = format!("{cache:?}");
    assert!(!cache_dbg.contains("access_token"));

    // EnforceSecret trait constant check
    assert!(AuthProfile::SECRET_FIELDS.contains(&"password"));
    assert!(TlsProfile::SECRET_FIELDS.contains(&"client_key_pem"));
}

#[tokio::test]
async fn test_real_wire_redaction_across_urls_forms_xml_and_summary() {
    let (store, _dir) = make_store();
    let captured = Arc::new(Mutex::new(Vec::new()));
    let (port, handle) = spawn_echo_server(Arc::clone(&captured));

    let yaml = format!(
        r#"
test: security.wire_redaction_end_to_end
config:
  mock_strategy: disabled
  virtual_users: 1
  trace_mode: full
scenario:
  - name: post_with_secrets
    protocol: http
    endpoint: "http://127.0.0.1:{port}/oauth/token?api_key=LIVE_QUERY_SECRET_999&page=2"
    method: POST
    headers:
      Content-Type: application/x-www-form-urlencoded
      Authorization: "Bearer LIVE_BEARER_SECRET_888"
    body: "grant_type=client_credentials&client_secret=LIVE_FORM_SECRET_777&scope=read"
    validate:
      - response.status == 200
"#
    );

    let plan = TestPlan::from_yaml_str(&yaml).unwrap();
    let compiled = Compiler::compile(&plan).unwrap();
    let run_id = compiled.run_id.clone();
    let scrubbed_plan = atlasuri::engine::compiler::scrub_plan_for_storage(&compiled, &[]);
    let scrubbed_plan_json = serde_json::to_string(&scrubbed_plan).unwrap();
    for secret in [
        "LIVE_QUERY_SECRET_999",
        "LIVE_BEARER_SECRET_888",
        "LIVE_FORM_SECRET_777",
    ] {
        assert!(
            !scrubbed_plan_json.contains(secret),
            "secret '{secret}' leaked into scrubbed plan JSON: {scrubbed_plan_json}"
        );
    }
    assert!(scrubbed_plan_json.contains("page=2"));
    assert!(scrubbed_plan_json.contains("grant_type=client_credentials"));
    RunManager::new(compiled, Arc::clone(&store))
        .execute()
        .await
        .unwrap();
    handle.stop(false).await;

    // 1. Real secrets MUST be sent on the wire
    let wires = captured.lock().unwrap();
    assert_eq!(wires.len(), 1);
    assert!(wires[0].target.contains("api_key=LIVE_QUERY_SECRET_999"));
    assert_eq!(
        wires[0].headers.get("authorization").map(String::as_str),
        Some("Bearer LIVE_BEARER_SECRET_888")
    );
    assert!(wires[0].body.contains("client_secret=LIVE_FORM_SECRET_777"));
    drop(wires);

    // 2. Persisted StepResult traces MUST redact every secret while preserving safe params
    let results: Vec<StepResult> = store
        .get_run_results(&run_id)
        .unwrap()
        .into_iter()
        .map(|s| serde_json::from_str(&s).unwrap())
        .collect();
    assert_eq!(results.len(), 1);
    let raw_results = serde_json::to_string(&results).unwrap();
    for secret in [
        "LIVE_QUERY_SECRET_999",
        "LIVE_BEARER_SECRET_888",
        "LIVE_FORM_SECRET_777",
        "LIVE_XML_SECRET_666",
    ] {
        assert!(
            !raw_results.contains(secret),
            "secret '{secret}' leaked into StepResult: {raw_results}"
        );
    }
    let req = results[0].request.as_ref().unwrap();
    assert!(
        req.target
            .as_deref()
            .unwrap()
            .contains("api_key=[REDACTED]")
    );
    assert!(req.target.as_deref().unwrap().contains("page=2"));
    assert_eq!(
        req.headers.get("Authorization").map(String::as_str),
        Some("[REDACTED]")
    );
    let req_body = req.body.as_ref().unwrap().as_str().unwrap();
    assert!(req_body.contains("grant_type=client_credentials"));
    assert!(req_body.contains("client_secret=[REDACTED]"));
    let resp_body = results[0]
        .response
        .as_ref()
        .unwrap()
        .body
        .as_ref()
        .unwrap()
        .as_str()
        .unwrap();
    assert!(resp_body.contains("<password>[REDACTED]</password>"));
    assert!(resp_body.contains("<status>ok</status>"));
}

#[tokio::test]
async fn test_validation_rule_secret_scrubbing_and_multi_vu_isolation() {
    let (store, _dir) = make_store();
    let yaml = r#"
test: security.validation_scrub_multi_vu
config:
  mock_strategy: required
  virtual_users: 4
  trace_mode: full
scenario:
  - name: check_secret_rule
    protocol: http
    endpoint: /api/check?token={{api_tok}}
    mock:
      response:
        status: 200
        body:
          state: mismatch
    validate:
      - json.state == "{{api_tok}}"
"#;
    let plan = TestPlan::from_yaml_str(yaml).unwrap();
    let compiled = Compiler::compile(&plan).unwrap();
    let run_id = compiled.run_id.clone();

    let mut vars = ResolvedVariables::default();
    vars.vars.insert(
        "api_tok".to_string(),
        atlasuri::profiles::ResolvedVariable {
            name: "api_tok".to_string(),
            value: VariableValue::String("VU_SHARED_SECRET_TOKEN_444".to_string()),
            env: "default".to_string(),
            scope: "*".to_string(),
            secret: true,
        },
    );
    vars.secret_names.push("api_tok".to_string());
    vars.secret_values
        .push("VU_SHARED_SECRET_TOKEN_444".to_string());

    // Compile with resolved variables substituted (same path as RunManager)
    let compiled_resolved = Compiler::compile(
        &TestPlan::from_yaml_str(&yaml.replace("{{api_tok}}", "VU_SHARED_SECRET_TOKEN_444"))
            .unwrap(),
    )
    .unwrap();
    let run_id_exec = compiled_resolved.run_id.clone();
    let _ = run_id;

    RunManager::new(compiled_resolved, Arc::clone(&store))
        .with_resolved_variables(Arc::new(vars))
        .execute()
        .await
        .unwrap();

    let results: Vec<StepResult> = store
        .get_run_results(&run_id_exec)
        .unwrap()
        .into_iter()
        .map(|s| serde_json::from_str(&s).unwrap())
        .collect();
    assert_eq!(results.len(), 4);
    for sr in &results {
        let serialized = serde_json::to_string(sr).unwrap();
        assert!(
            !serialized.contains("VU_SHARED_SECRET_TOKEN_444"),
            "secret leaked in VU {}: {serialized}",
            sr.vu_id
        );
        assert!(
            sr.validations[0].rule.contains("[REDACTED]"),
            "validation rule should be scrubbed: {:?}",
            sr.validations[0]
        );
    }
    // Distinct VU IDs 0..4
    let vu_ids: std::collections::HashSet<u32> = results.iter().map(|r| r.vu_id).collect();
    assert_eq!(vu_ids.len(), 4);
}

#[tokio::test]
async fn test_trace_mode_off_and_failures_only_context_gating() {
    let (store, _dir) = make_store();

    // 1. trace_mode: off persists zero StepResult rows and redacts RunSummary failure groups
    let yaml_off = r#"
test: security.trace_off_no_leak
config:
  mock_strategy: disabled
  virtual_users: 1
  trace_mode: off
scenario:
  - name: fail_with_url_secret
    protocol: http
    endpoint: "http://127.0.0.1:1/connect?api_key=OFF_MODE_QUERY_SECRET"
    method: GET
"#;
    let plan_off = TestPlan::from_yaml_str(yaml_off).unwrap();
    let compiled_off = Compiler::compile(&plan_off).unwrap();
    let run_off = compiled_off.run_id.clone();
    RunManager::new(compiled_off, Arc::clone(&store))
        .execute()
        .await
        .unwrap();
    assert!(store.get_run_results(&run_off).unwrap().is_empty());
    let summary_raw = store.get_run_summary(&run_off).unwrap().unwrap();
    assert!(
        !summary_raw.contains("OFF_MODE_QUERY_SECRET"),
        "secret leaked into summary under trace_mode=off: {summary_raw}"
    );
    let summary: RunSummary = serde_json::from_str(&summary_raw).unwrap();
    assert_eq!(summary.failed_steps, 1);

    // 2. trace_mode: failures_only omits passing steps and scrubs failed steps
    let yaml_fo = r#"
test: security.trace_failures_only
config:
  mock_strategy: auto
  virtual_users: 1
  trace_mode: failures_only
scenario:
  - name: pass_step
    protocol: http
    endpoint: /ok
    mock:
      response:
        status: 200
  - name: fail_step
    protocol: http
    endpoint: "http://127.0.0.1:1/login?api_key=FO_MODE_QUERY_SECRET"
    method: POST
    body: "client_secret=FO_MODE_FORM_SECRET"
"#;
    let plan_fo = TestPlan::from_yaml_str(yaml_fo).unwrap();
    let compiled_fo = Compiler::compile(&plan_fo).unwrap();
    let run_fo = compiled_fo.run_id.clone();
    RunManager::new(compiled_fo, Arc::clone(&store))
        .execute()
        .await
        .unwrap();

    let results_fo: Vec<StepResult> = store
        .get_run_results(&run_fo)
        .unwrap()
        .into_iter()
        .map(|s| serde_json::from_str(&s).unwrap())
        .collect();
    assert_eq!(results_fo.len(), 1);
    assert_eq!(results_fo[0].step_name, "fail_step");
    let raw_fo = serde_json::to_string(&results_fo).unwrap();
    assert!(!raw_fo.contains("FO_MODE_QUERY_SECRET"));
    assert!(!raw_fo.contains("FO_MODE_FORM_SECRET"));
}

#[tokio::test]
async fn test_mcp_run_and_stored_yaml_scrub_secrets_preserve_placeholders() {
    let (store, _dir) = make_store();
    let profile_store = Arc::new(SledProfileStore::new(Arc::clone(&store)).unwrap());
    let limiter = Arc::new(atlasuri::admin::server::RunLimiter::new(4, 100));

    // Register a global secret variable
    profile_store
        .upsert_variable(
            Some("dev"),
            "mcp_api_secret",
            VariableProfile {
                scope: "*".to_string(),
                value: VariableValue::String("MCP_STORED_SECRET_777".to_string()),
                secret: true,
                description: None,
            },
        )
        .unwrap();

    let backend = McpBackend::Embedded {
        store: Arc::clone(&store),
        profiles: Arc::clone(&profile_store),
        testcases: Arc::new(atlasuri::testcases::store::SledTestCaseStore::new(
            Arc::clone(&store),
        )),
        limiter,
        prometheus: None,
    };

    let yaml = r#"
test: security.mcp_yaml_scrub
config:
  env: dev
  mock_strategy: required
  virtual_users: 1
  trace_mode: full
scenario:
  - name: mcp_step
    protocol: http
    endpoint: /api/secret
    headers:
      X-Custom: "{{mcp_api_secret}}"
    mock:
      response:
        status: 200
        body:
          echo: "{{mcp_api_secret}}"
          inline_literal: "MCP_STORED_SECRET_777"
"#;

    let mut args = HashMap::new();
    args.insert("yaml_content".to_string(), serde_json::json!(yaml));
    args.insert("wait".to_string(), serde_json::json!(true));
    let res: serde_json::Value =
        serde_json::from_str(&backend.handle_tool("run_test", &args).await).unwrap();
    let run_id = res["run_id"].as_str().unwrap();
    let res_str = serde_json::to_string(&res).unwrap();
    assert!(
        !res_str.contains("MCP_STORED_SECRET_777"),
        "MCP get_run_results leaked secret: {res_str}"
    );

    // Stored YAML scrubs resolved secret value while keeping {{mcp_api_secret}} placeholder for replay
    let stored_yaml = store.get_run_yaml(run_id).unwrap().unwrap();
    assert!(!stored_yaml.contains("MCP_STORED_SECRET_777"));
    assert!(stored_yaml.contains("{{mcp_api_secret}}"));
}
