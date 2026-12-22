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
