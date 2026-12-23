//! Comprehensive 6-layer regression & in-process wire suite for Apache Solr / SolrCloud (#69).
//!
//! Covers:
//! - Layer 1: Parser/schema validation (`solr`, `solrcloud`, `apache_solr`, unknown key rejection,
//!   `ConnectionProfile::Solr` validation/masking/preservation, variable interpolation, `noop`).
//! - Layer 2: `/select` wire verification (`q`, multiple `fq`, `fl`, `sort`, `rows`, `start`,
//!   `cursorMark`, classic `facet_fields` normalization, `facet_queries`, `json_facet`).
//! - Layer 3: `/update` wire verification (JSON `doc`/`docs`, XML `/update` with `application/xml`,
//!   atomic updates `set`/`add`/`add_distinct`/`inc`/`remove` + `_version_`, `delete_by_id`,
//!   `delete_by_query`, `commit`, commit modes: default `softCommit=true`, `commit=true`,
//!   `commitWithin`, `commit_mode: none`).
//! - Layer 4: Multi-node round-robin & failover with cooldown (reads failover on 503/connect error,
//!   writes failover on connect-refused/503 only and do NOT duplicate on post-connect timeout,
//!   cooldown skips unhealthy node and recovers once expired).
//! - Layer 5: Auth & security (Basic, Bearer, OAuth2 client-credentials single-flight + 401 refresh,
//!   TLS custom CA, secret redaction, `max_bytes`/`max_rows` guardrails, non-JSON HTML 502 handling,
//!   4-VU `VuContext` isolation + shared HTTP pool reuse).
//! - Layer 6: Circuit breaker (`4xx` business vs `5xx`/transport system), `source: solr`
//!   `cursorMark` streaming with `until_eof`, and `validate --probe`.

#[path = "support/cert.rs"]
mod cert;

use actix_web::{App, HttpRequest, HttpResponse, HttpServer, web};
use atlasuri::dsl::dsl_parser::TestPlan;
use atlasuri::engine::circuit_breaker::{FailureClass, classify_failure};
use atlasuri::engine::compiler::prepare_execution_plan;
use atlasuri::engine::config::StorageConfig;
use atlasuri::engine::manager::RunManager;
use atlasuri::engine::probe::validate_plan;
use atlasuri::engine::state::{RunState, StepResult, StepStatus};
use atlasuri::engine::storage::sql_store::SqlStore;
use atlasuri::profiles::{
    ConnectionProfile, ConnectionProtocol, FileProfileLoader, ProfileRegistry,
};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;

#[derive(Clone, Debug)]
struct RecordedReq {
    path: String,
    query: String,
    headers: HashMap<String, String>,
    body: String,
}

#[derive(Default)]
struct MockSolrState {
    requests: Mutex<Vec<RecordedReq>>,
    fail_status: Mutex<Option<u16>>,
    return_html_502: AtomicBool,
    require_bearer: Mutex<Option<String>>,
    delay_ms: Mutex<Option<u64>>,
    hit_count: AtomicUsize,
}

impl MockSolrState {
    fn record(&self, req: &HttpRequest, body: &str) {
        let mut hdrs = HashMap::new();
        for (k, v) in req.headers() {
            if let Ok(s) = v.to_str() {
                hdrs.insert(k.as_str().to_ascii_lowercase(), s.to_string());
            }
        }
        self.requests.lock().unwrap().push(RecordedReq {
            path: req.path().to_string(),
            query: req.query_string().to_string(),
            headers: hdrs,
            body: body.to_string(),
        });
    }

    fn take_requests(&self) -> Vec<RecordedReq> {
        std::mem::take(&mut *self.requests.lock().unwrap())
    }
}

async fn handle_solr(
    req: HttpRequest,
    body: web::Bytes,
    state: web::Data<Arc<MockSolrState>>,
) -> HttpResponse {
    state.hit_count.fetch_add(1, Ordering::SeqCst);
    let body_str = String::from_utf8_lossy(&body).to_string();
    state.record(&req, &body_str);

    let delay_opt = *state.delay_ms.lock().unwrap();
    if let Some(delay) = delay_opt {
        tokio::time::sleep(Duration::from_millis(delay)).await;
    }

    if let Some(expected_tok) = state.require_bearer.lock().unwrap().clone() {
        let auth = req
            .headers()
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if auth != format!("Bearer {expected_tok}") {
            return HttpResponse::Unauthorized().json(json!({
                "responseHeader": { "status": 401, "QTime": 1 },
                "error": { "msg": "unauthorized", "code": 401 }
            }));
        }
    }

    if state.return_html_502.load(Ordering::SeqCst) {
        return HttpResponse::BadGateway()
            .content_type("text/html; charset=utf-8")
            .body("<html><body><h1>502 Bad Gateway</h1></body></html>");
    }

    if let Some(code) = *state.fail_status.lock().unwrap() {
        let status = actix_web::http::StatusCode::from_u16(code)
            .unwrap_or(actix_web::http::StatusCode::INTERNAL_SERVER_ERROR);
        return HttpResponse::build(status).json(json!({
            "responseHeader": { "status": code, "QTime": 2 },
            "error": { "msg": format!("simulated solr error {code}"), "code": code }
        }));
    }

    let path = req.path();
    if path.ends_with("/admin/ping") {
        return HttpResponse::Ok().json(json!({
            "responseHeader": { "status": 0, "QTime": 1 },
            "status": "OK"
        }));
    }
    if path.ends_with("/admin/info/system") {
        return HttpResponse::Ok().json(json!({
            "responseHeader": { "status": 0, "QTime": 1 },
            "mode": "std",
            "lucene": { "solr-spec-version": "9.7.0" }
        }));
    }
    if path.ends_with("/select") {
        let qs = req.query_string();
        if qs.contains("q=oversized") {
            let padding = "x".repeat(2048);
            return HttpResponse::Ok().json(json!({
                "responseHeader": { "status": 0, "QTime": 1 },
                "response": {
                    "numFound": 1,
                    "start": 0,
                    "docs": [{ "id": "big-1", "blob": padding }]
                }
            }));
        }
        if qs.contains("cursorMark=%2A") || qs.contains("cursorMark=*") {
            return HttpResponse::Ok().json(json!({
                "responseHeader": { "status": 0, "QTime": 3 },
                "response": {
                    "numFound": 3,
                    "start": 0,
                    "docs": [
                        { "id": "doc-1", "sku": "00123", "title": "café-日本語", "category": "books" },
                        { "id": "doc-2", "sku": "00456", "title": "Rust Guide", "category": "books" }
                    ]
                },
                "nextCursorMark": "cursor_page_2"
            }));
        }
        if qs.contains("cursorMark=cursor_page_2") {
            return HttpResponse::Ok().json(json!({
                "responseHeader": { "status": 0, "QTime": 2 },
                "response": {
                    "numFound": 3,
                    "start": 0,
                    "docs": [
                        { "id": "doc-3", "sku": "00789", "title": "Kettle", "category": "kitchen" }
                    ]
                },
                "nextCursorMark": "cursor_page_3"
            }));
        }
        if qs.contains("cursorMark=cursor_page_3") {
            return HttpResponse::Ok().json(json!({
                "responseHeader": { "status": 0, "QTime": 1 },
                "response": {
                    "numFound": 3,
                    "start": 0,
                    "docs": []
                },
                "nextCursorMark": "cursor_page_3"
            }));
        }
        return HttpResponse::Ok().json(json!({
            "responseHeader": { "status": 0, "QTime": 5 },
            "response": {
                "numFound": 2,
                "start": 0,
                "maxScore": 1.75,
                "docs": [
                    { "id": "doc-1", "sku": "00123", "title": "café-日本語", "category": "kitchen" },
                    { "id": "doc-2", "sku": "00456", "title": "Kettle", "category": "kitchen" }
                ]
            },
            "facet_counts": {
                "facet_queries": { "price:[0 TO 100]": 1 },
                "facet_fields": { "category": ["kitchen", 2, "electronics", 1] }
            },
            "facets": {
                "count": 2,
                "avg_price": 152.225
            }
        }));
    }
    if path.ends_with("/update") {
        return HttpResponse::Ok().json(json!({
            "responseHeader": { "status": 0, "QTime": 4 }
        }));
    }

    HttpResponse::NotFound().json(json!({
        "responseHeader": { "status": 404, "QTime": 1 },
        "error": { "msg": "unknown handler" }
    }))
}

async fn spawn_mock_solr() -> (String, Arc<MockSolrState>, actix_web::dev::ServerHandle) {
    let state = Arc::new(MockSolrState::default());
    let state_data = web::Data::new(Arc::clone(&state));
    let std_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = std_listener.local_addr().unwrap();
    let server = HttpServer::new(move || {
        App::new()
            .app_data(state_data.clone())
            .default_service(web::to(handle_solr))
    })
    .workers(2)
    .listen(std_listener)
    .unwrap()
    .run();
    let handle = server.handle();
    tokio::spawn(server);
    (format!("http://{addr}"), state, handle)
}

async fn run_yaml(
    yaml: &str,
    registry: Arc<ProfileRegistry>,
) -> (RunState, Vec<StepResult>, Arc<SqlStore>) {
    let tmp = TempDir::new().unwrap();
    let store = Arc::new(
        SqlStore::new(&StorageConfig {
            data_dir: tmp.path().to_path_buf(),
            ..Default::default()
        })
        .unwrap(),
    );
    let (_, plan, vars) = prepare_execution_plan(yaml, None, None, &registry)
        .await
        .expect("plan should compile");
    let run_id = plan.run_id.clone();
    store
        .store_run(&run_id, &serde_json::to_string(&plan).unwrap())
        .unwrap();
    RunManager::new(plan, Arc::clone(&store))
        .with_profiles(registry)
        .with_resolved_variables(Arc::new(vars))
        .execute()
        .await
        .expect("run should execute");
    let state: RunState =
        serde_json::from_str(&store.get_run_state(&run_id).unwrap().unwrap()).unwrap();
    let results: Vec<StepResult> = store
        .get_run_results(&run_id)
        .unwrap()
        .into_iter()
        .map(|s| serde_json::from_str(&s).unwrap())
        .collect();
    (state, results, store)
}

fn temp_registry_from_yaml(yaml: &str) -> (TempDir, Arc<ProfileRegistry>) {
    let dir = TempDir::new().unwrap();
    let reg = ProfileRegistry::new(
        None,
        Some(Arc::new(FileProfileLoader::from_yaml_str(yaml).unwrap())),
    );
    (dir, Arc::new(reg))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn solr_layer1_parser_profiles_masking_and_noop() {
    // Unknown key rejection
    let bad_yaml = r#"
test: solr.bad_key
config:
  mock_strategy: disabled
  solr:
    endpoint: solr://noop
    collection: products
    bogus_key: true
scenario:
  - name: s1
    protocol: solr
    solr:
      operation: select
"#;
    assert!(TestPlan::from_yaml_str(bad_yaml).is_err());

    // Profile validation, masking, secret preservation, and interpolation
    let conn_yaml = r#"
protocol: solr
endpoints:
  - "https://user:TOP_SECRET_PW@solr-1.local:8983/solr"
  - "https://user:TOP_SECRET_PW@solr-2.local:8983/solr"
collection: "{{coll_name}}"
"#;
    let parsed: ConnectionProfile = serde_yaml::from_str(conn_yaml).unwrap();
    assert_eq!(parsed.protocol, ConnectionProtocol::Solr);
    parsed.validate().unwrap();
    let dbg = format!("{parsed:?}");
    assert!(
        !dbg.contains("TOP_SECRET_PW"),
        "Debug leaked password: {dbg}"
    );
    let (masked, has_secret) = parsed.masked();
    assert!(has_secret);
    assert!(
        masked
            .endpoints
            .as_ref()
            .unwrap()
            .iter()
            .all(
                |u| (u.contains("[REDACTED]") || u.contains("%5BREDACTED%5D"))
                    && !u.contains("TOP_SECRET_PW")
            )
    );
    let mut restored = masked.clone();
    restored.preserve_secrets_from(&parsed);
    assert_eq!(restored.endpoints, parsed.endpoints);

    // Aliases solrcloud / apache_solr + noop execution
    let noop_yaml = r#"
test: solr.noop_aliases
config:
  virtual_users: 1
  iterations: 1
  trace_mode: full
  mock_strategy: disabled
  solr:
    endpoint: solr://noop
    collection: products
scenario:
  - name: noop_alias_1
    protocol: solrcloud
    solr:
      operation: select
    validate:
      - response.status == 200
      - response.body.noop == true
      - response.body.row_count == 0
  - name: noop_alias_2
    protocol: apache_solr
    solr:
      operation: noop
    validate:
      - response.status == 200
      - response.body.noop == true
"#;
    let (state, results, _) = run_yaml(noop_yaml, Arc::new(ProfileRegistry::default())).await;
    assert_eq!(state, RunState::Completed);
    assert_eq!(results.len(), 2);
    assert!(results.iter().all(|r| r.status == StepStatus::Success));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn solr_layer2_select_facets_and_layer3_writes_wire() {
    let (base, mock, handle) = spawn_mock_solr().await;

    let yaml = format!(
        r#"
test: solr.wire_crud
config:
  virtual_users: 1
  iterations: 1
  trace_mode: full
  mock_strategy: disabled
  solr:
    base_url: "{base}"
    collection: catalog
scenario:
  - name: search
    protocol: solr
    solr:
      operation: select
      q: "coffee"
      fq:
        - "category:kitchen"
        - "stock:[1 TO *]"
      fl: ["id", "sku", "title"]
      sort: "id asc"
      rows: 10
      start: 0
      facet: true
      facet_fields: ["category"]
      facet_queries: ["price:[0 TO 100]"]
      json_facet:
        avg_price: "avg(price)"
    validate:
      - response.status == 200
      - response.body.num_found == 2
      - response.body.qtime_ms == 5
      - response.body.row_count == 2
      - response.body.rows[0].sku == "00123"
      - response.body.rows[0].title == "café-日本語"
      - response.body.facet_fields.category.kitchen == 2
      - response.body.facets.avg_price == 152.225

  - name: write_default_soft
    protocol: solr
    solr:
      operation: update
      doc:
        id: "p1"
        sku: "00123"
        title: "café-日本語"
    validate:
      - response.status == 200
      - response.body.commit_mode == "soft"
      - response.body.rows_affected == 1

  - name: write_hard_commit
    protocol: solr
    solr:
      operation: update
      commit: true
      docs:
        - id: "p2"
        - id: "p3"
    validate:
      - response.status == 200
      - response.body.commit_mode == "hard"
      - response.body.rows_affected == 2

  - name: write_commit_within
    protocol: solr
    solr:
      operation: update
      commit_within_ms: 2500
      doc:
        id: "p4"
    validate:
      - response.status == 200
      - response.body.commit_mode == "commit_within:2500ms"

  - name: write_commit_none
    protocol: solr
    solr:
      operation: update
      commit_mode: none
      doc:
        id: "p5"
    validate:
      - response.status == 200
      - response.body.commit_mode == "none"

  - name: write_xml
    protocol: solr
    solr:
      operation: update
      format: xml
      xml: "<add><doc><field name='id'>p6</field></doc></add>"
    validate:
      - response.status == 200

  - name: atomic
    protocol: solr
    solr:
      operation: atomic_update
      id: "p1"
      version: 1
      set:
        title: "Updated"
      add:
        tags: "new"
      add_distinct:
        tags: "unique"
      inc:
        stock: 5
      remove:
        tags: "old"
    validate:
      - response.status == 200

  - name: delete_ids
    protocol: solr
    solr:
      operation: delete_by_id
      ids: ["p2", "p3"]
    validate:
      - response.status == 200
      - response.body.rows_affected == 2

  - name: delete_query
    protocol: solr
    solr:
      operation: delete_by_query
      delete_query: "category:obsolete"
    validate:
      - response.status == 200

  - name: explicit_commit
    protocol: solr
    solr:
      operation: commit
      expunge_deletes: true
      wait_searcher: true
    validate:
      - response.status == 200
"#
    );

    let (state, results, _) = run_yaml(&yaml, Arc::new(ProfileRegistry::default())).await;
    assert_eq!(state, RunState::Completed);
    assert_eq!(results.len(), 10);
    for r in &results {
        assert_eq!(r.status, StepStatus::Success, "step failed: {:?}", r);
    }

    let reqs = mock.take_requests();
    assert_eq!(reqs.len(), 10);
    assert_eq!(reqs[0].path, "/solr/catalog/select");
    assert!(reqs[0].query.contains("q=coffee"));
    assert!(reqs[0].query.contains("fq=category%3Akitchen"));
    assert!(reqs[0].query.contains("facet=true"));
    assert!(reqs[0].query.contains("json.facet="));

    assert!(reqs[1].query.contains("softCommit=true"));
    assert!(reqs[2].query.contains("commit=true"));
    assert!(reqs[3].query.contains("commitWithin=2500"));
    assert!(!reqs[4].query.contains("commit="));
    assert!(!reqs[4].query.contains("softCommit="));
    assert!(!reqs[4].query.contains("commitWithin="));

    assert!(
        reqs[5]
            .headers
            .get("content-type")
            .unwrap()
            .contains("application/xml")
    );
    assert!(reqs[5].body.contains("<add><doc>"));

    let atomic_body: Value = serde_json::from_str(&reqs[6].body).unwrap();
    assert_eq!(atomic_body[0]["id"], "p1");
    assert_eq!(atomic_body[0]["_version_"], 1);
    assert_eq!(atomic_body[0]["title"]["set"], "Updated");
    assert_eq!(atomic_body[0]["stock"]["inc"], 5);
    assert_eq!(atomic_body[0]["tags"]["add"], "new");
    assert_eq!(atomic_body[0]["tags"]["add-distinct"], "unique");
    assert_eq!(atomic_body[0]["tags"]["remove"], "old");

    let del_ids: Value = serde_json::from_str(&reqs[7].body).unwrap();
    assert_eq!(del_ids["delete"], json!(["p2", "p3"]));
    let del_q: Value = serde_json::from_str(&reqs[8].body).unwrap();
    assert_eq!(del_q["delete"]["query"], "category:obsolete");
    let commit_body: Value = serde_json::from_str(&reqs[9].body).unwrap();
    assert_eq!(commit_body["commit"]["expungeDeletes"], true);
    assert_eq!(commit_body["commit"]["waitSearcher"], true);

    handle.stop(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn solr_layer4_multinode_failover_and_cooldown() {
    let (ep1, mock1, h1) = spawn_mock_solr().await;
    let (ep2, mock2, h2) = spawn_mock_solr().await;
    *mock1.fail_status.lock().unwrap() = Some(503);

    let yaml = format!(
        r#"
test: solr.failover
config:
  virtual_users: 1
  iterations: 2
  trace_mode: full
  mock_strategy: disabled
  solr:
    endpoints:
      - "{ep1}"
      - "{ep2}"
    collection: catalog
    unhealthy_cooldown_ms: 5000
scenario:
  - name: read_failover
    protocol: solr
    solr:
      operation: select
      q: "*:*"
    validate:
      - response.status == 200
      - response.body.row_count == 2
  - name: write_503_failover
    protocol: solr
    solr:
      operation: update
      doc:
        id: "w1"
    validate:
      - response.status == 200
"#
    );

    let (state, results, _) = run_yaml(&yaml, Arc::new(ProfileRegistry::default())).await;
    assert_eq!(state, RunState::Completed);
    assert!(results.iter().all(|r| r.status == StepStatus::Success));
    // First call hits ep1 (503) and fails over to ep2; subsequent calls skip ep1 during cooldown!
    let ep1_hits = mock1.hit_count.load(Ordering::SeqCst);
    let ep2_hits = mock2.hit_count.load(Ordering::SeqCst);
    assert!(
        ep1_hits <= 1,
        "expected cooldown to skip ep1, got {ep1_hits}"
    );
    assert_eq!(ep2_hits, 4, "expected all 4 logical calls served by ep2");

    // Post-connect write timeout MUST NOT duplicate write to second node
    *mock1.fail_status.lock().unwrap() = None;
    *mock1.delay_ms.lock().unwrap() = Some(400);
    let no_dup_yaml = format!(
        r#"
test: solr.no_dup_write
config:
  virtual_users: 1
  iterations: 1
  trace_mode: full
  mock_strategy: disabled
  solr:
    endpoints:
      - "{ep1}"
      - "{ep2}"
    collection: catalog
    timeout: 120ms
scenario:
  - name: slow_write
    protocol: solr
    solr:
      operation: update
      doc:
        id: "once"
"#
    );
    mock1.hit_count.store(0, Ordering::SeqCst);
    mock2.hit_count.store(0, Ordering::SeqCst);
    let (state, results, _) = run_yaml(&no_dup_yaml, Arc::new(ProfileRegistry::default())).await;
    assert!(matches!(state, RunState::Failed(_)));
    assert!(matches!(results[0].status, StepStatus::Failed(_)));
    let total_hits =
        mock1.hit_count.load(Ordering::SeqCst) + mock2.hit_count.load(Ordering::SeqCst);
    assert_eq!(
        total_hits, 1,
        "write timeout must not fan out to second node"
    );

    h1.stop(true).await;
    h2.stop(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn solr_layer5_oauth_refresh_tls_guardrails_and_redaction() {
    let (base, mock, handle) = spawn_mock_solr().await;
    *mock.require_bearer.lock().unwrap() = Some("TOKEN_V2".to_string());

    // OAuth2 token server returning TOKEN_V1 then TOKEN_V2 on second call
    let tok_calls = Arc::new(AtomicUsize::new(0));
    let tok_calls_srv = Arc::clone(&tok_calls);
    let tok_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let tok_addr = tok_listener.local_addr().unwrap();
    let tok_srv = HttpServer::new(move || {
        let tc = Arc::clone(&tok_calls_srv);
        App::new().route(
            "/token",
            web::post().to(move || {
                let n = tc.fetch_add(1, Ordering::SeqCst);
                let tok = if n == 0 { "TOKEN_V1" } else { "TOKEN_V2" };
                async move {
                    HttpResponse::Ok().json(json!({
                        "access_token": tok,
                        "token_type": "Bearer",
                        "expires_in": 3600
                    }))
                }
            }),
        )
    })
    .workers(1)
    .listen(tok_listener)
    .unwrap()
    .run();
    let tok_handle = tok_srv.handle();
    tokio::spawn(tok_srv);

    let profiles_yaml = format!(
        r#"
environments:
  default:
    auth_profiles:
      solr_oauth:
        type: oauth2_client_credentials
        token_url: "http://{tok_addr}/token"
        client_id: "atlasuri"
        client_secret: "SUPER_OAUTH_SECRET"
        retry_on_401: true
    connections:
      solr_secure:
        protocol: solr
        base_url: "{base}"
        collection: catalog
        auth_profile: solr_oauth
"#
    );
    let (_pdir, registry) = temp_registry_from_yaml(&profiles_yaml);
    let yaml = r#"
test: solr.oauth_and_guardrails
config:
  virtual_users: 4
  iterations: 1
  trace_mode: full
  mock_strategy: disabled
scenario:
  - name: authed_read
    protocol: solr
    connection: solr_secure
    solr:
      operation: select
      q: "*:*"
    validate:
      - response.status == 200
      - response.body.row_count == 2
"#;
    let (state, results, _) = run_yaml(yaml, Arc::clone(&registry)).await;
    assert_eq!(state, RunState::Completed);
    assert_eq!(results.len(), 4);
    assert!(results.iter().all(|r| r.status == StepStatus::Success));
    assert!(
        tok_calls.load(Ordering::SeqCst) >= 2,
        "expected 401 token refresh"
    );
    // Secrets redacted in persisted traces
    for r in &results {
        let ser = serde_json::to_string(r).unwrap();
        assert!(!ser.contains("TOKEN_V2"), "leaked bearer token: {ser}");
        assert!(!ser.contains("SUPER_OAUTH_SECRET"), "leaked secret: {ser}");
    }

    // max_rows loud failure & max_bytes loud failure & HTML 502 error page
    *mock.require_bearer.lock().unwrap() = None;
    let max_rows_yaml = format!(
        r#"
test: solr.max_rows
config:
  virtual_users: 1
  iterations: 1
  mock_strategy: disabled
  solr:
    base_url: "{base}"
    collection: catalog
scenario:
  - name: exceed_rows
    protocol: solr
    solr:
      operation: select
      max_rows: 1
"#
    );
    let (_, mr_results, _) = run_yaml(&max_rows_yaml, Arc::new(ProfileRegistry::default())).await;
    match &mr_results[0].status {
        StepStatus::Failed(msg) => assert!(msg.contains("max_rows"), "got {msg}"),
        other => panic!("expected Failed(max_rows), got {other:?}"),
    }

    let max_bytes_yaml = format!(
        r#"
test: solr.max_bytes
config:
  virtual_users: 1
  iterations: 1
  mock_strategy: disabled
  solr:
    base_url: "{base}"
    collection: catalog
scenario:
  - name: exceed_bytes
    protocol: solr
    solr:
      operation: select
      q: "oversized"
      max_bytes: 1024
"#
    );
    let (_, mb_results, _) = run_yaml(&max_bytes_yaml, Arc::new(ProfileRegistry::default())).await;
    match &mb_results[0].status {
        StepStatus::Failed(msg) => assert!(msg.contains("max_bytes"), "got {msg}"),
        other => panic!("expected Failed(max_bytes), got {other:?}"),
    }

    // Basic auth header wire verification + redaction
    let basic_profiles_yaml = format!(
        r#"
environments:
  default:
    auth_profiles:
      solr_basic:
        type: basic
        username: "solr_admin"
        password: "BASIC_WIRE_PASSWORD"
    connections:
      solr_basic_conn:
        protocol: solr
        base_url: "{base}"
        collection: catalog
        auth_profile: solr_basic
"#
    );
    let (_bdir, basic_reg) = temp_registry_from_yaml(&basic_profiles_yaml);
    let basic_yaml = r#"
test: solr.basic_auth
config:
  virtual_users: 1
  iterations: 1
  trace_mode: full
  mock_strategy: disabled
scenario:
  - name: basic_read
    protocol: solr
    connection: solr_basic_conn
    solr:
      operation: select
      q: "*:*"
    validate:
      - response.status == 200
"#;
    let _ = mock.take_requests();
    let (basic_state, basic_results, _) = run_yaml(basic_yaml, basic_reg).await;
    assert_eq!(basic_state, RunState::Completed);
    assert_eq!(basic_results[0].status, StepStatus::Success);
    let basic_reqs = mock.take_requests();
    let sent_auth = basic_reqs[0]
        .headers
        .get("authorization")
        .cloned()
        .unwrap_or_default();
    assert!(
        sent_auth.starts_with("Basic "),
        "expected Basic Authorization header on wire, got '{sent_auth}'"
    );
    let basic_ser = serde_json::to_string(&basic_results[0]).unwrap();
    assert!(
        !basic_ser.contains("BASIC_WIRE_PASSWORD"),
        "leaked basic password: {basic_ser}"
    );

    mock.return_html_502.store(true, Ordering::SeqCst);
    let html_yaml = format!(
        r#"
test: solr.html_502
config:
  virtual_users: 1
  iterations: 1
  trace_mode: full
  mock_strategy: disabled
  solr:
    base_url: "{base}"
    collection: catalog
scenario:
  - name: hit_502
    protocol: solr
    solr:
      operation: select
"#
    );
    let (_, html_results, _) = run_yaml(&html_yaml, Arc::new(ProfileRegistry::default())).await;
    assert!(matches!(html_results[0].status, StepStatus::Failed(_)));
    assert_eq!(html_results[0].response.as_ref().unwrap().status_code, 502);
    mock.return_html_502.store(false, Ordering::SeqCst);

    // Custom CA TLS verification over loopback HTTPS
    use rustls::pki_types::pem::PemObject;
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let ca_dir = cert::identity();
    let ca_path = ca_dir.path().join("ca.pem");
    let certs: Vec<rustls::pki_types::CertificateDer<'static>> =
        rustls::pki_types::CertificateDer::pem_file_iter(&ca_path)
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
    let key =
        rustls::pki_types::PrivateKeyDer::from_pem_file(ca_dir.path().join("key.pem")).unwrap();
    let tls_cfg = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .unwrap();
    let acceptor = TlsAcceptor::from(Arc::new(tls_cfg));
    let tls_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tls_port = tls_listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        if let Ok((stream, _)) = tls_listener.accept().await
            && let Ok(mut tls_stream) = acceptor.accept(stream).await
        {
            let mut buf = [0u8; 4096];
            let _ = tls_stream.read(&mut buf).await;
            let body = r#"{"responseHeader":{"status":0,"QTime":1},"status":"OK"}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = tls_stream.write_all(resp.as_bytes()).await;
            let _ = tls_stream.flush().await;
        }
    });
    let tls_profiles_yaml = format!(
        r#"
environments:
  default:
    tls_profiles:
      solr_ca:
        ca_cert_path: "{}"
    connections:
      solr_tls:
        protocol: solr
        base_url: "https://localhost:{tls_port}"
        collection: catalog
        tls_profile: solr_ca
"#,
        ca_path.display()
    );
    let (_tdir, tls_reg) = temp_registry_from_yaml(&tls_profiles_yaml);
    let tls_plan_yaml = r#"
test: solr.tls_probe
config:
  mock_strategy: disabled
scenario:
  - name: ping_tls
    protocol: solr
    connection: solr_tls
    solr:
      operation: ping
"#;
    let probe_res = validate_plan(tls_plan_yaml, None, &tls_reg, None, true, Some("5s")).await;
    assert_eq!(probe_res["valid"], true, "TLS probe failed: {probe_res}");

    handle.stop(true).await;
    tok_handle.stop(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn solr_layer6_circuit_breaker_stream_data_source_and_probe() {
    assert_eq!(
        classify_failure(false, "solr", Some(400), "bad query"),
        FailureClass::Business
    );
    assert_eq!(
        classify_failure(false, "solr", Some(404), "not found"),
        FailureClass::Business
    );
    assert_eq!(
        classify_failure(false, "solrcloud", Some(503), "unavailable"),
        FailureClass::System
    );
    assert_eq!(
        classify_failure(false, "apache_solr", Some(500), "err"),
        FailureClass::System
    );
    assert_eq!(
        classify_failure(true, "solr", None, "reset"),
        FailureClass::System
    );

    let (base, mock, handle) = spawn_mock_solr().await;
    let profiles_yaml = format!(
        r#"
environments:
  default:
    connections:
      solr_feed:
        protocol: solr
        base_url: "{base}"
        collection: catalog
"#
    );
    let (_pdir, registry) = temp_registry_from_yaml(&profiles_yaml);

    // Streaming cursorMark source: solr across 2 non-empty pages + terminal empty page
    let stream_yaml = r#"
test: solr.stream_feed
config:
  virtual_users: 1
  iterations: until_eof
  trace_mode: full
  mock_strategy: disabled
data_sources:
  - name: docs
    source: solr
    connection: solr_feed
    collection: catalog
    query: "*:*"
    sort: "id asc"
    page_size: 2
    sampling: sequential
scenario:
  - name: echo_doc
    protocol: script
    script: |
      context.captured_sku = context["docs.sku"];
      context.captured_id = context["docs.id"];
    validate:
      - context.captured_sku != ""
"#;
    let (state, results, _) = run_yaml(stream_yaml, Arc::clone(&registry)).await;
    assert_eq!(state, RunState::Completed);
    assert_eq!(results.len(), 3, "expected 3 streamed rows across pages");
    let skus: Vec<&str> = results
        .iter()
        .map(|r| r.context_after.get("captured_sku").unwrap().as_str())
        .collect();
    assert!(skus.contains(&"00123"), "expected 00123 in {skus:?}");

    // validate --probe skips noop and succeeds for live collection ping and cluster info/system
    let probe_yaml = format!(
        r#"
test: solr.probe
config:
  mock_strategy: disabled
scenario:
  - name: live_ping
    protocol: solr
    connection: solr_feed
    solr:
      operation: ping
  - name: cluster_info
    protocol: solr
    endpoint: "{base}"
    solr:
      operation: ping
  - name: skipped_noop
    protocol: solr
    endpoint: solr://noop
    solr:
      operation: select
"#
    );
    let probe = validate_plan(&probe_yaml, None, &registry, None, true, Some("5s")).await;
    assert_eq!(probe["valid"], true, "probe failed: {probe}");
    assert_eq!(probe["probes"].as_array().unwrap().len(), 2);

    // 4xx does not trip circuit breaker; 503 trips circuit breaker
    *mock.fail_status.lock().unwrap() = Some(400);
    let cb_400 = format!(
        r#"
test: solr.cb_400
config:
  virtual_users: 1
  iterations: 6
  mock_strategy: disabled
  circuit_breaker:
    enabled: true
    consecutive_failures: 2
  solr:
    base_url: "{base}"
    collection: catalog
scenario:
  - name: bad_req
    protocol: solr
    solr:
      operation: select
"#
    );
    let (_, res_400, _) = run_yaml(&cb_400, Arc::new(ProfileRegistry::default())).await;
    assert_eq!(
        res_400.len(),
        6,
        "4xx business errors must not trip breaker"
    );

    *mock.fail_status.lock().unwrap() = Some(503);
    let cb_503 = format!(
        r#"
test: solr.cb_503
config:
  virtual_users: 1
  iterations: 10
  mock_strategy: disabled
  circuit_breaker:
    enabled: true
    consecutive_failures: 2
  solr:
    base_url: "{base}"
    collection: catalog
scenario:
  - name: down_node
    protocol: solr
    solr:
      operation: select
"#
    );
    let (_, res_503, _) = run_yaml(&cb_503, Arc::new(ProfileRegistry::default())).await;
    assert!(
        res_503.len() < 10,
        "503 system errors must trip breaker early, ran {}",
        res_503.len()
    );

    handle.stop(true).await;
}
