use actix_web::{App, test as actix_test, web};
use atlasuri::admin::auth::ServerAuthConfig;
use atlasuri::admin::metrics::PrometheusMetrics;
use atlasuri::admin::server::{
    AppState, RunLimiter, SystemMetricSnapshot, SystemStatus, configure_admin_routes,
};
use atlasuri::dsl::dsl_parser::TestPlan;
use atlasuri::dsl::schema_check::find_unknown_test_plan_keys;
use atlasuri::engine::compiler::Compiler;
use atlasuri::engine::config::StorageConfig;
use atlasuri::engine::feed_store::FeedStore;
use atlasuri::engine::storage::{DataSourceRecord, SqlStore};
use atlasuri::mcp::server::McpBackend;
use atlasuri::profiles::SledProfileStore;
use atlasuri::testcases::store::SledTestCaseStore;
use chrono::Utc;
use futures_util::stream;
use serde_json::{Value, json};
use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::Arc;
use tempfile::tempdir;
use tokio::sync::RwLock;

fn build_mcp_backend_and_app_state(
    data_dir: &std::path::Path,
) -> (
    McpBackend,
    web::Data<AppState>,
    Arc<SqlStore>,
    Arc<FeedStore>,
) {
    let cfg = StorageConfig {
        data_dir: data_dir.to_path_buf(),
        ..Default::default()
    };
    let store = Arc::new(SqlStore::new(&cfg).unwrap());
    let feed_store = Arc::new(FeedStore::from_env(store.data_dir()).unwrap());
    let profiles = Arc::new(SledProfileStore::new(Arc::clone(&store)).unwrap());
    let testcases = Arc::new(SledTestCaseStore::new(Arc::clone(&store)));
    let limiter = Arc::new(RunLimiter::new(10, 500));
    let prometheus = Arc::new(PrometheusMetrics::new());

    prometheus.record_data_feed_rows_leased("orders", "users_prod", 1500);
    prometheus.record_data_feed_cache_request("hit_shared", 4);
    prometheus.record_data_feed_cache_request("hit_local", 3);
    prometheus.record_data_feed_cache_request("miss", 1);
    prometheus.observe_data_feed_lease_duration("postgres", 0.004);
    prometheus.record_data_feed_stream_bytes("tx", 131_072);
    prometheus.record_data_feed_stream_bytes("rx", 131_072);

    let backend = McpBackend::Embedded {
        store: Arc::clone(&store),
        profiles: Arc::clone(&profiles),
        testcases: Arc::clone(&testcases),
        limiter: Arc::clone(&limiter),
        prometheus: Some(Arc::clone(&prometheus)),
    };

    let state = web::Data::new(AppState {
        status: Arc::new(RwLock::new(SystemStatus {
            atlasuri_core: "Active".to_string(),
            storage_backend: "sqlite".to_string(),
            storage_status: "Healthy".to_string(),
            cluster_mode: "standalone".to_string(),
            managers_online: 1,
            workers_online: 1,
            sled_store: "Green".to_string(),
            postgres_store: "Disabled (SQLite)".to_string(),
            mcp_server: "Green (:8090)".to_string(),
            uptime_seconds: 10,
            version: env!("CARGO_PKG_VERSION").to_string(),
            live_stats_interval: "1m".to_string(),
        })),
        metrics_history: Arc::new(RwLock::new(VecDeque::<SystemMetricSnapshot>::new())),
        store: Arc::clone(&store),
        feed_store: Arc::clone(&feed_store),
        profiles,
        testcases,
        limiter,
        auth: Arc::new(ServerAuthConfig::disabled()),
        prometheus,
        retention_ttl: None,
        retention_max_runs: None,
        distributed_dispatch: false,
        run_runtime: atlasuri::engine::manager::multi_thread_runtime_handle(),
        live_stats_interval: atlasuri::engine::config::LiveStatsInterval::OneMinute,
        live_registry: Arc::new(atlasuri::metrics::LiveRunRegistry::new()),
    });

    (backend, state, store, feed_store)
}

#[tokio::test]
async fn test_mcp_data_source_discovery_inspect_cap_and_compilable_suggestion() {
    let dir = tempdir().unwrap();
    let (backend, state, store, feed_store) = build_mcp_backend_and_app_state(dir.path());

    // Seed 25 rows in CSV so we can test default 5 and hard cap at 20
    let mut csv_bytes = String::from("customer_id,email,score,vip\n");
    for i in 0..25 {
        csv_bytes.push_str(&format!("{i:05},user{i}@acme.test,{i},true\n"));
    }
    let ingested_csv = feed_store
        .ingest_async_stream(
            stream::iter(vec![Ok::<bytes::Bytes, std::io::Error>(
                bytes::Bytes::from(csv_bytes),
            )]),
            "csv",
        )
        .await
        .unwrap();

    // Seed an NDJSON dataset with native ints/floats/booleans/nested JSON
    let ndjson_bytes = br#"{"order_id":"ord-1","amount":49.95,"items":[1,2],"active":true}
{"order_id":"ord-2","amount":120.0,"items":[3],"active":false}
"#;
    let ingested_json = feed_store
        .ingest_async_stream(
            stream::iter(vec![Ok::<bytes::Bytes, std::io::Error>(
                bytes::Bytes::from_static(ndjson_bytes),
            )]),
            "json",
        )
        .await
        .unwrap();

    let now = Utc::now();
    store
        .insert_data_source(&DataSourceRecord {
            id: "ds-csv-1".to_string(),
            name: "users_prod".to_string(),
            namespace: "orders".to_string(),
            format: ingested_csv.format.as_str().to_string(),
            file_path: format!("{}.data", ingested_csv.sha256),
            sha256: ingested_csv.sha256.clone(),
            row_count: ingested_csv.row_count,
            byte_size: ingested_csv.byte_size,
            headers_json: serde_json::to_string(&ingested_csv.headers).unwrap(),
            tags_json: r#"["prod","customers"]"#.to_string(),
            index_format: ingested_csv.index_format.clone(),
            index_byte_size: ingested_csv.index_byte_size,
            created_at: now,
            updated_at: now,
        })
        .await
        .unwrap();

    store
        .insert_data_source(&DataSourceRecord {
            id: "ds-json-2".to_string(),
            name: "orders_ndjson".to_string(),
            namespace: "billing".to_string(),
            format: ingested_json.format.as_str().to_string(),
            file_path: format!("{}.data", ingested_json.sha256),
            sha256: ingested_json.sha256.clone(),
            row_count: ingested_json.row_count,
            byte_size: ingested_json.byte_size,
            headers_json: serde_json::to_string(&ingested_json.headers).unwrap(),
            tags_json: r#"["staging"]"#.to_string(),
            index_format: ingested_json.index_format.clone(),
            index_byte_size: ingested_json.index_byte_size,
            created_at: now,
            updated_at: now,
        })
        .await
        .unwrap();

    // 1. list_data_sources (unfiltered + namespace/tag filters)
    let all_raw = backend
        .handle_tool("list_data_sources", &HashMap::new())
        .await;
    let all_json: Value = serde_json::from_str(&all_raw).unwrap();
    assert_eq!(all_json["total"], 2);

    let mut ns_args = HashMap::new();
    ns_args.insert("namespace".to_string(), json!("orders"));
    ns_args.insert("tag".to_string(), json!("customers"));
    let filtered_raw = backend.handle_tool("list_data_sources", &ns_args).await;
    let filtered: Value = serde_json::from_str(&filtered_raw).unwrap();
    assert_eq!(filtered["total"], 1);
    assert_eq!(filtered["data_sources"][0]["name"], "users_prod");

    // 2. inspect_data_source (default=5, cap at 20 with notice, schema inference)
    let mut inspect_default = HashMap::new();
    inspect_default.insert("id_or_name".to_string(), json!("users_prod"));
    let ins5: Value = serde_json::from_str(
        &backend
            .handle_tool("inspect_data_source", &inspect_default)
            .await,
    )
    .unwrap();
    assert_eq!(ins5["sampled_count"], 5);
    assert_eq!(ins5["capped"], false);
    assert_eq!(ins5["sample_rows"][0]["customer_id"], "00000");

    let mut inspect_over = HashMap::new();
    inspect_over.insert("id_or_name".to_string(), json!("users_prod"));
    inspect_over.insert("sample_rows".to_string(), json!(50));
    let ins20: Value = serde_json::from_str(
        &backend
            .handle_tool("inspect_data_source", &inspect_over)
            .await,
    )
    .unwrap();
    assert_eq!(ins20["sampled_count"], 20);
    assert_eq!(ins20["capped"], true);
    assert!(ins20["notice"].as_str().unwrap().contains("20"));

    // Inspect NDJSON native types
    let mut inspect_ndjson = HashMap::new();
    inspect_ndjson.insert("id_or_name".to_string(), json!("orders_ndjson"));
    let ins_nd: Value = serde_json::from_str(
        &backend
            .handle_tool("inspect_data_source", &inspect_ndjson)
            .await,
    )
    .unwrap();
    assert_eq!(ins_nd["inferred_schema"]["amount"], "float");
    assert_eq!(ins_nd["inferred_schema"]["active"], "boolean");
    assert_eq!(ins_nd["inferred_schema"]["items"], "json");

    // 3. suggest_data_feed_config returns valid, compilable YAML with dataset:// binding
    let mut suggest_args = HashMap::new();
    suggest_args.insert("id_or_name".to_string(), json!("users_prod"));
    suggest_args.insert("target_vus".to_string(), json!(20));
    suggest_args.insert("expected_rps".to_string(), json!(400));
    let suggest_val: Value = serde_json::from_str(
        &backend
            .handle_tool("suggest_data_feed_config", &suggest_args)
            .await,
    )
    .unwrap();
    assert_eq!(suggest_val["recommended"]["path"], "dataset://users_prod");
    assert_eq!(suggest_val["recommended"]["lease_batch_size"], 2000);
    let suggested_yaml = suggest_val["yaml"].as_str().unwrap();
    let unknown = find_unknown_test_plan_keys(suggested_yaml).unwrap();
    assert!(
        unknown.is_empty(),
        "Unexpected keys in suggested YAML: {unknown:?}"
    );
    let compiled_plan = TestPlan::from_yaml_str(suggested_yaml).unwrap();
    let exec = Compiler::compile(&compiled_plan).unwrap();
    assert_eq!(
        exec.data_sources[0].path.as_deref(),
        Some("dataset://users_prod")
    );

    // 4. Verify get_test_templates showcases dataset:// + sampling/lease options
    let templates_raw = backend
        .handle_tool("get_test_templates", &HashMap::new())
        .await;
    assert!(templates_raw.contains("dataset://users_prod"));
    assert!(templates_raw.contains("lease_batch_size"));
    assert!(templates_raw.contains("on_exhausted"));

    // 5. Verify /metrics exposes all 4 new atlasuri_data_feed_* metrics
    let app =
        actix_test::init_service(App::new().app_data(state).configure(configure_admin_routes))
            .await;
    let metrics_req = actix_test::TestRequest::get().uri("/metrics").to_request();
    let metrics_resp = actix_test::call_service(&app, metrics_req).await;
    assert_eq!(metrics_resp.status().as_u16(), 200);
    let body = String::from_utf8(actix_test::read_body(metrics_resp).await.to_vec()).unwrap();
    for metric_name in [
        "atlasuri_data_feed_rows_leased_total",
        "atlasuri_data_feed_cache_requests_total",
        "atlasuri_data_feed_lease_duration_seconds_bucket",
        "atlasuri_data_feed_stream_bytes_total",
    ] {
        assert!(
            body.contains(metric_name),
            "Expected '{metric_name}' on /metrics, got:\n{body}"
        );
    }
}

#[test]
fn test_grafana_dashboard_json_and_alerts_yaml_valid() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let dash_raw =
        std::fs::read_to_string(root.join("deploy/grafana/atlasuri-dashboard.json")).unwrap();
    let dash: Value = serde_json::from_str(&dash_raw).unwrap();
    let panels = dash["panels"].as_array().unwrap();
    assert!(
        panels
            .iter()
            .any(|p| p["type"] == "row" && p["title"] == "Data Feeds & Worker Cache"),
        "Dashboard must contain 'Data Feeds & Worker Cache' row"
    );

    let all_promql: String = panels
        .iter()
        .filter_map(|p| p.get("targets").and_then(|t| t.as_array()))
        .flatten()
        .filter_map(|t| t.get("expr").and_then(|e| e.as_str()))
        .collect::<Vec<_>>()
        .join("\n");
    for metric in [
        "atlasuri_data_feed_rows_leased_total",
        "atlasuri_data_feed_cache_requests_total",
        "atlasuri_data_feed_lease_duration_seconds_bucket",
        "atlasuri_data_feed_stream_bytes_total",
    ] {
        assert!(
            all_promql.contains(metric),
            "Grafana dashboard missing PromQL query for {metric}"
        );
    }

    let alerts_raw =
        std::fs::read_to_string(root.join("deploy/grafana/atlasuri-alerts.yaml")).unwrap();
    let alerts: serde_yaml::Value = serde_yaml::from_str(&alerts_raw).unwrap();
    let rules = alerts["groups"][0]["rules"].as_sequence().unwrap();
    assert!(rules.len() >= 3);
}

#[tokio::test]
async fn test_mcp_upload_update_delete_and_run_manager_execution() {
    use atlasuri::engine::manager::RunManager;
    use atlasuri::engine::state::RunState;
    use atlasuri::engine::storage::DataFeedLeaseRecord;
    use atlasuri::metrics::RunSummary;
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;

    let dir = tempdir().unwrap();
    let (backend, _state, store, _feed_store) = build_mcp_backend_and_app_state(dir.path());

    // 1. Inline CSV upload with Unicode
    let csv_content = "id,city,note\n00123,café,Tokyo 東京\n00456,Zurich,launch 🚀\n";
    let mut up_csv = HashMap::new();
    up_csv.insert("name".to_string(), json!("unicode_csv"));
    up_csv.insert("content".to_string(), json!(csv_content));
    up_csv.insert("format".to_string(), json!("csv"));
    up_csv.insert("namespace".to_string(), json!("qa"));
    up_csv.insert("tags".to_string(), json!(["utf8", "smoke"]));
    let up_res: Value =
        serde_json::from_str(&backend.handle_tool("upload_data_source", &up_csv).await).unwrap();
    assert_eq!(up_res["name"], "unicode_csv");
    assert_eq!(up_res["namespace"], "qa");
    assert_eq!(up_res["row_count"], 2);
    assert_eq!(up_res["headers"], json!(["id", "city", "note"]));
    let sha = up_res["sha256"].as_str().unwrap().to_string();
    assert_eq!(sha.len(), 64);

    // Verify 0444 immutability on .data and .ef.v1
    #[cfg(unix)]
    {
        let data_mode = std::fs::metadata(store.data_dir().join("feeds").join(format!("{sha}.data")))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(data_mode, 0o444);
        let idx_mode =
            std::fs::metadata(store.data_dir().join("feeds").join(format!("{sha}.ef.v1")))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
        assert_eq!(idx_mode, 0o444);
    }

    // 2. Inline JSON (NDJSON) upload
    let mut up_json = HashMap::new();
    up_json.insert("name".to_string(), json!("orders_inline"));
    up_json.insert(
        "content".to_string(),
        json!("{\"id\":1,\"ok\":true}\n{\"id\":2,\"ok\":false}\n"),
    );
    up_json.insert("format".to_string(), json!("json"));
    let json_res: Value =
        serde_json::from_str(&backend.handle_tool("upload_data_source", &up_json).await).unwrap();
    assert_eq!(json_res["row_count"], 2);
    assert_eq!(json_res["format"], "ndjson");

    // 3. Execute a real RunManager plan using dataset://unicode_csv
    let plan_yaml = r#"
test: mcp.uploaded_dataset_exec
config:
  mode: realtime
  mock_strategy: required
  virtual_users: 1
  iterations: 2
data_sources:
  - name: urows
    source: csv
    path: "dataset://unicode_csv"
scenario:
  - name: post_city
    protocol: https
    endpoint: /api/cities
    method: POST
    body:
      id: "${$urows.id}"
      city: "${$urows.city}"
      note: "${$urows.note}"
    mock:
      response:
        status: 200
        body:
          accepted: true
"#;
    let plan = TestPlan::from_yaml_str(plan_yaml).unwrap();
    let exec_plan = Compiler::compile(&plan).unwrap();
    let exec_run_id = exec_plan.run_id.clone();
    RunManager::new(exec_plan, Arc::clone(&store))
        .execute()
        .await
        .expect("RunManager execution using uploaded dataset:// must succeed");
    let summary_json = store.get_run_summary(&exec_run_id).unwrap().unwrap();
    let summary: RunSummary = serde_json::from_str(&summary_json).unwrap();
    assert_eq!(summary.passed_steps, 2);
    assert_eq!(summary.failed_steps, 0);

    // 4. update_data_source (metadata rename + content replacement)
    let mut upd_meta = HashMap::new();
    upd_meta.insert("id_or_name".to_string(), json!("unicode_csv"));
    upd_meta.insert("name".to_string(), json!("unicode_csv_v2"));
    upd_meta.insert("namespace".to_string(), json!("prod"));
    upd_meta.insert("tags".to_string(), json!(["updated"]));
    let upd_meta_res: Value =
        serde_json::from_str(&backend.handle_tool("update_data_source", &upd_meta).await).unwrap();
    assert_eq!(upd_meta_res["name"], "unicode_csv_v2");
    assert_eq!(upd_meta_res["namespace"], "prod");
    assert_eq!(upd_meta_res["row_count"], 2);

    let mut upd_content = HashMap::new();
    upd_content.insert("id_or_name".to_string(), json!("unicode_csv_v2"));
    upd_content.insert(
        "content".to_string(),
        json!("id,city,note\n1,Paris,one\n2,Osaka,two\n3,Seoul,three\n"),
    );
    upd_content.insert("format".to_string(), json!("csv"));
    let upd_content_res: Value =
        serde_json::from_str(&backend.handle_tool("update_data_source", &upd_content).await)
            .unwrap();
    assert_eq!(upd_content_res["row_count"], 3);
    let new_sha = upd_content_res["sha256"].as_str().unwrap().to_string();
    assert_ne!(new_sha, sha);

    // 5. Active-run delete/replace 409 Conflict guard
    let active_run_id = "active-run-guard-test";
    store
        .upsert_data_feed_lease(&DataFeedLeaseRecord {
            run_id: active_run_id.to_string(),
            source_name: "urows".to_string(),
            file_sha256: new_sha.clone(),
            rng_seed: 42,
            next_cursor: 0,
            total_scheduled: 10,
            updated_at: Utc::now(),
        })
        .await
        .unwrap();
    store
        .set_run_state(
            active_run_id,
            &serde_json::to_string(&RunState::Running).unwrap(),
        )
        .unwrap();

    let mut del_args = HashMap::new();
    del_args.insert("id_or_name".to_string(), json!("unicode_csv_v2"));
    let del_blocked = backend.handle_tool("delete_data_source", &del_args).await;
    assert!(
        del_blocked.contains("409") || del_blocked.contains("active run"),
        "Expected 409 active-run guard, got: {del_blocked}"
    );

    // Once run completes, delete succeeds
    store
        .set_run_state(
            active_run_id,
            &serde_json::to_string(&RunState::Completed).unwrap(),
        )
        .unwrap();
    let del_ok: Value =
        serde_json::from_str(&backend.handle_tool("delete_data_source", &del_args).await).unwrap();
    assert_eq!(del_ok["deleted"], true);
    assert_eq!(del_ok["name"], "unicode_csv_v2");
}

static MCP_UPLOAD_ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

struct EnvResetGuard {
    keys: Vec<&'static str>,
}

impl Drop for EnvResetGuard {
    fn drop(&mut self) {
        for key in &self.keys {
            unsafe {
                std::env::remove_var(key);
            }
        }
    }
}

#[tokio::test]
async fn test_mcp_upload_5m_rows_streaming_and_security_guards() {
    use atlasuri::engine::manager::RunManager;
    use atlasuri::metrics::RunSummary;
    use std::io::{BufWriter, Write};

    let _env_guard = MCP_UPLOAD_ENV_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let _reset = EnvResetGuard {
        keys: vec!["ATLASURI_MCP_UPLOAD_ROOTS", "ATLASURI_MAX_FEED_BYTES"],
    };
    unsafe {
        std::env::remove_var("ATLASURI_MCP_UPLOAD_ROOTS");
        std::env::remove_var("ATLASURI_MAX_FEED_BYTES");
    }

    let dir = tempdir().unwrap();
    let allowed_root = dir.path().join("allowed");
    let outside_root = dir.path().join("outside");
    std::fs::create_dir_all(&allowed_root).unwrap();
    std::fs::create_dir_all(&outside_root).unwrap();

    let outside_file = outside_root.join("secret.csv");
    std::fs::write(&outside_file, "id\n1\n").unwrap();

    let (backend, _state, store, _feed_store) = build_mcp_backend_and_app_state(dir.path());

    // 1. Path upload rejected when ATLASURI_MCP_UPLOAD_ROOTS is unset
    let mut unset_args = HashMap::new();
    unset_args.insert("name".to_string(), json!("blocked_unset"));
    unset_args.insert(
        "path".to_string(),
        json!(outside_file.to_string_lossy().to_string()),
    );
    let unset_err = backend.handle_tool("upload_data_source", &unset_args).await;
    assert!(
        unset_err.contains("ATLASURI_MCP_UPLOAD_ROOTS"),
        "Expected ATLASURI_MCP_UPLOAD_ROOTS error, got: {unset_err}"
    );

    // Enable ATLASURI_MCP_UPLOAD_ROOTS
    unsafe {
        std::env::set_var(
            "ATLASURI_MCP_UPLOAD_ROOTS",
            allowed_root.to_string_lossy().as_ref(),
        );
    }

    // 2. Path outside allowed root & traversal rejected
    let traversal = allowed_root.join("../outside/secret.csv");
    let mut trav_args = HashMap::new();
    trav_args.insert("name".to_string(), json!("blocked_trav"));
    trav_args.insert(
        "path".to_string(),
        json!(traversal.to_string_lossy().to_string()),
    );
    let trav_err = backend.handle_tool("upload_data_source", &trav_args).await;
    assert!(
        trav_err.contains("outside ATLASURI_MCP_UPLOAD_ROOTS"),
        "Expected traversal rejection, got: {trav_err}"
    );

    // 3. Empty file, malformed JSON, oversize inline (>10 MiB), SHA-256 mismatch
    let empty_file = allowed_root.join("empty.csv");
    std::fs::write(&empty_file, "").unwrap();
    let mut empty_args = HashMap::new();
    empty_args.insert("name".to_string(), json!("empty_ds"));
    empty_args.insert(
        "path".to_string(),
        json!(empty_file.to_string_lossy().to_string()),
    );
    let empty_err = backend.handle_tool("upload_data_source", &empty_args).await;
    assert!(
        empty_err.contains("empty") || empty_err.contains("error"),
        "Empty file must fail: {empty_err}"
    );

    let mut bad_json = HashMap::new();
    bad_json.insert("name".to_string(), json!("bad_json_ds"));
    bad_json.insert("content".to_string(), json!("{not-valid-json"));
    bad_json.insert("format".to_string(), json!("json"));
    let bad_json_err = backend.handle_tool("upload_data_source", &bad_json).await;
    assert!(
        bad_json_err.contains("error") || bad_json_err.contains("invalid"),
        "Malformed JSON must fail: {bad_json_err}"
    );

    let big_inline = "a".repeat(10 * 1024 * 1024 + 16);
    let mut big_args = HashMap::new();
    big_args.insert("name".to_string(), json!("too_big_inline"));
    big_args.insert("content".to_string(), json!(big_inline));
    big_args.insert("format".to_string(), json!("csv"));
    let big_err = backend.handle_tool("upload_data_source", &big_args).await;
    assert!(
        big_err.contains("10 MiB") || big_err.contains("exceeds"),
        "Expected 10 MiB inline cap error, got: {big_err}"
    );

    let mut bad_sha = HashMap::new();
    bad_sha.insert("name".to_string(), json!("bad_sha_ds"));
    bad_sha.insert("content".to_string(), json!("id\n1\n"));
    bad_sha.insert("format".to_string(), json!("csv"));
    bad_sha.insert("sha256".to_string(), json!("0".repeat(64)));
    let bad_sha_err = backend.handle_tool("upload_data_source", &bad_sha).await;
    assert!(
        bad_sha_err.contains("SHA-256 mismatch"),
        "Expected SHA-256 mismatch, got: {bad_sha_err}"
    );

    // 4. ATLASURI_MAX_FEED_BYTES limit on path upload
    let capped_file = allowed_root.join("over_cap.csv");
    std::fs::write(&capped_file, "id,val\n1,12345678901234567890\n").unwrap();
    unsafe {
        std::env::set_var("ATLASURI_MAX_FEED_BYTES", "16");
    }
    let mut cap_args = HashMap::new();
    cap_args.insert("name".to_string(), json!("over_cap_ds"));
    cap_args.insert(
        "path".to_string(),
        json!(capped_file.to_string_lossy().to_string()),
    );
    let cap_err = backend.handle_tool("upload_data_source", &cap_args).await;
    assert!(
        cap_err.contains("ATLASURI_MAX_FEED_BYTES") || cap_err.contains("exceeds"),
        "Expected ATLASURI_MAX_FEED_BYTES failure, got: {cap_err}"
    );
    unsafe {
        std::env::remove_var("ATLASURI_MAX_FEED_BYTES");
    }

    // 5. Generate & stream 5,000,000-row CSV from allow-listed host file
    let big_csv = allowed_root.join("five_million.csv");
    {
        let file = std::fs::File::create(&big_csv).unwrap();
        let mut writer = BufWriter::with_capacity(1024 * 1024, file);
        writer.write_all(b"id,v\n").unwrap();
        for i in 0_u64..5_000_000 {
            writeln!(writer, "{i},v{i}").unwrap();
        }
        writer.flush().unwrap();
    }

    let mut five_m_args = HashMap::new();
    five_m_args.insert("name".to_string(), json!("five_million"));
    five_m_args.insert(
        "path".to_string(),
        json!(big_csv.to_string_lossy().to_string()),
    );
    five_m_args.insert("namespace".to_string(), json!("scale"));
    let five_m_res: Value =
        serde_json::from_str(&backend.handle_tool("upload_data_source", &five_m_args).await)
            .unwrap();
    assert_eq!(five_m_res["row_count"], 5_000_000);
    assert_eq!(five_m_res["headers"], json!(["id", "v"]));

    // Duplicate name rejected with 409 Conflict
    let dup_err = backend.handle_tool("upload_data_source", &five_m_args).await;
    assert!(
        dup_err.contains("409") || dup_err.contains("already exists"),
        "Expected duplicate name 409 error, got: {dup_err}"
    );

    // Inspect & RunManager execution against the 5M-row dataset
    let mut ins_args = HashMap::new();
    ins_args.insert("id_or_name".to_string(), json!("five_million"));
    let ins_res: Value =
        serde_json::from_str(&backend.handle_tool("inspect_data_source", &ins_args).await)
            .unwrap();
    assert_eq!(ins_res["sampled_count"], 5);
    assert_eq!(ins_res["data_source"]["row_count"], 5_000_000);

    let plan_yaml = r#"
test: mcp.five_million_exec
config:
  mode: realtime
  mock_strategy: required
  virtual_users: 2
  iterations: 1
data_sources:
  - name: rows
    source: csv
    path: "dataset://five_million"
    lease_batch_size: 100
scenario:
  - name: ping
    protocol: https
    endpoint: /api/ping
    method: POST
    body:
      id: "${$rows.id}"
    mock:
      response:
        status: 200
        body:
          ok: true
"#;
    let plan = TestPlan::from_yaml_str(plan_yaml).unwrap();
    let exec_plan = Compiler::compile(&plan).unwrap();
    let run_id = exec_plan.run_id.clone();
    RunManager::new(exec_plan, Arc::clone(&store))
        .execute()
        .await
        .expect("RunManager execution on 5M-row dataset must succeed");
    let summary_json = store.get_run_summary(&run_id).unwrap().unwrap();
    let summary: RunSummary = serde_json::from_str(&summary_json).unwrap();
    assert_eq!(summary.passed_steps, 2);
    assert_eq!(summary.failed_steps, 0);
}

#[tokio::test]
async fn test_mcp_data_sources_remote_http_wire() {
    use actix_web::HttpServer;
    use atlasuri::admin::data_sources_api::configure_data_source_routes;

    let dir = tempdir().unwrap();
    let (_embedded, state, _store, _feed_store) = build_mcp_backend_and_app_state(dir.path());

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = HttpServer::new(move || {
        App::new()
            .app_data(state.clone())
            .configure(configure_data_source_routes)
    })
    .listen(listener)
    .unwrap()
    .run();
    let server_handle = server.handle();
    let server_task = tokio::spawn(server);

    let remote = McpBackend::Remote {
        server_url: format!("http://{addr}"),
        client: reqwest::Client::new(),
    };

    // 1. Upload via Remote HTTP wire
    let mut up_args = HashMap::new();
    up_args.insert("name".to_string(), json!("remote_users"));
    up_args.insert(
        "content".to_string(),
        json!("user_id,tier\nu1,gold\nu2,silver\n"),
    );
    up_args.insert("format".to_string(), json!("csv"));
    up_args.insert("namespace".to_string(), json!("remote_ns"));
    up_args.insert("tags".to_string(), json!(["wire", "v1"]));
    let uploaded: Value =
        serde_json::from_str(&remote.handle_tool("upload_data_source", &up_args).await).unwrap();
    assert_eq!(uploaded["name"], "remote_users");
    assert_eq!(uploaded["row_count"], 2);

    // 2. Duplicate name returns 409 over HTTP
    let dup = remote.handle_tool("upload_data_source", &up_args).await;
    assert!(
        dup.contains("409") || dup.contains("already exists"),
        "Expected 409 on duplicate remote upload, got: {dup}"
    );

    // 3. List & Inspect over HTTP
    let listed: Value = serde_json::from_str(
        &remote
            .handle_tool("list_data_sources", &HashMap::new())
            .await,
    )
    .unwrap();
    assert_eq!(listed["total"], 1);

    let mut ins_args = HashMap::new();
    ins_args.insert("id_or_name".to_string(), json!("remote_users"));
    let inspected: Value =
        serde_json::from_str(&remote.handle_tool("inspect_data_source", &ins_args).await).unwrap();
    assert_eq!(inspected["sampled_count"], 2);

    // 4. Update metadata + content over HTTP
    let mut upd_args = HashMap::new();
    upd_args.insert("id_or_name".to_string(), json!("remote_users"));
    upd_args.insert("name".to_string(), json!("remote_users_v2"));
    upd_args.insert(
        "content".to_string(),
        json!("user_id,tier\nu1,gold\nu2,silver\nu3,bronze\n"),
    );
    upd_args.insert("format".to_string(), json!("csv"));
    let updated: Value =
        serde_json::from_str(&remote.handle_tool("update_data_source", &upd_args).await).unwrap();
    assert_eq!(updated["name"], "remote_users_v2");
    assert_eq!(updated["row_count"], 3);

    // 5. Delete over HTTP
    let mut del_args = HashMap::new();
    del_args.insert("id_or_name".to_string(), json!("remote_users_v2"));
    let deleted: Value =
        serde_json::from_str(&remote.handle_tool("delete_data_source", &del_args).await).unwrap();
    assert_eq!(deleted["deleted"], true);

    server_handle.stop(true).await;
    let _ = server_task.await;
}
