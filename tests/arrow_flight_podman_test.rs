//! Live DuckDB (GizmoSQL) Arrow FlightSQL integration test against local Podman (#70).
//!
//! Run with:
//!   cargo test --test arrow_flight_podman_test -- --ignored --nocapture

use atlasuri::dsl::dsl_parser::TestPlan;
use atlasuri::engine::compiler::Compiler;
use atlasuri::engine::config::StorageConfig;
use atlasuri::engine::manager::RunManager;
use atlasuri::engine::probe::validate_plan;
use atlasuri::engine::storage::sql_store::SqlStore;
use atlasuri::profiles::{FileProfileLoader, ProfileRegistry};
use serde_json::json;
use std::sync::Arc;
use sysinfo::{Pid, ProcessRefreshKind, System};

#[tokio::test]
#[ignore = "requires live DuckDB GizmoSQL container on 127.0.0.1:31337"]
async fn live_podman_duckdb_flight_sql_crud_types_and_load_source() {
    let endpoint =
        std::env::var("FLIGHT_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:31337".to_string());
    let username = std::env::var("FLIGHT_USERNAME").unwrap_or_else(|_| "atlasuri".to_string());
    let password =
        std::env::var("FLIGHT_PASSWORD").unwrap_or_else(|_| "atlasuri_secret".to_string());

    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(
        SqlStore::new(&StorageConfig {
            data_dir: dir.path().to_path_buf(),
            ..Default::default()
        })
        .unwrap(),
    );
    let profiles_yaml = format!(
        r#"environments:
  default:
    auth_profiles:
      duck_auth:
        type: basic
        username: '{username}'
        password: '{password}'
    connections:
      duckdb:
        protocol: arrow_flight
        endpoint: '{endpoint}'
        auth_profile: duck_auth
"#
    );
    let overlay = FileProfileLoader::from_yaml_str(&profiles_yaml).unwrap();
    let registry = Arc::new(ProfileRegistry::new(None, Some(Arc::new(overlay))));

    // 1. Live pre-flight probe
    let probe_yaml = r#"
test: duckdb.probe
config:
  mock_strategy: disabled
  connection: duckdb
scenario:
  - name: ping
    protocol: arrow_flight
    query: SELECT 1 AS ok
"#;
    let probe = validate_plan(
        probe_yaml,
        Some("default"),
        &registry,
        None,
        true,
        Some("10s"),
    )
    .await;
    assert_eq!(probe["valid"], json!(true), "probe failed: {probe}");

    // 2. DDL + INSERT + rich DuckDB types SELECT
    let crud_yaml = r#"
test: duckdb.crud_types
config:
  mock_strategy: disabled
  connection: duckdb
scenario:
  - name: drop_table
    protocol: arrow_flight
    flight:
      operation: update
    query: "DROP TABLE IF EXISTS atlasuri_orders"
  - name: create_table
    protocol: arrow_flight
    flight:
      operation: update
    query: "CREATE TABLE atlasuri_orders (id BIGINT, code VARCHAR, amount DECIMAL(18,4), created_at TIMESTAMP, tags VARCHAR[], meta STRUCT(env VARCHAR, active BOOLEAN))"
  - name: insert_rows
    protocol: arrow_flight
    flight:
      operation: update
    query: "INSERT INTO atlasuri_orders VALUES (1, '00123', 12345.6789, TIMESTAMP '2025-06-15 10:20:30.123456', ['fast', 'olap'], {'env': 'prod', 'active': true}), (2, '00456', 0.0050, TIMESTAMP '2025-06-16 00:00:00', ['duck'], {'env': 'stage', 'active': false})"
  - name: select_rows
    protocol: arrow_flight
    query: "SELECT id, code, amount, created_at, tags, meta FROM atlasuri_orders ORDER BY id"
    validate:
      - response.status == 0
      - json.row_count == 2
      - json.rows[0].id == 1
      - json.rows[0].code == "00123"
      - json.rows[0].amount == "12345.6789"
      - json.rows[0].tags[0] == "fast"
      - json.rows[0].meta.env == "prod"
      - json.rows[1].code == "00456"
      - json.rows[1].amount == "0.0050"
  - name: sql_info
    protocol: arrow_flight
    flight:
      operation: sql_info
    validate:
      - response.status == 0
      - json.row_count >= 1
"#;
    let crud_plan = Compiler::compile(&TestPlan::from_yaml_str(crud_yaml).unwrap()).unwrap();
    let crud_id = crud_plan.run_id.clone();
    RunManager::new(crud_plan, store.clone())
        .with_profiles(registry.clone())
        .execute()
        .await
        .unwrap();
    assert_eq!(
        store.get_run_state(&crud_id).unwrap().as_deref(),
        Some("\"Completed\""),
        "results: {:?}",
        store.get_run_results(&crud_id).unwrap()
    );

    // 3. Multi-VU load test streaming DuckDB rows via data_sources (iterations: until_eof)
    let pid = Pid::from_u32(std::process::id());
    let mut sys = System::new();
    sys.refresh_process_specifics(pid, ProcessRefreshKind::new().with_memory());
    let rss_before = sys.process(pid).map(|p| p.memory()).unwrap_or(0);

    let load_yaml = r#"
test: duckdb.load_source
config:
  virtual_users: 4
  iterations: until_eof
  mock_strategy: disabled
  connection: duckdb
data_sources:
  - name: seed_orders
    source: arrow_flight
    connection: duckdb
    query: "SELECT i AS id, printf('%06d', i) AS code, CAST(i * 1.25 AS DECIMAL(12,2)) AS price FROM range(0, 2000) t(i)"
    sampling: sequential
scenario:
  - name: echo_noop
    protocol: arrow_flight
    flight:
      operation: noop
    validate:
      - response.status == 0
"#;
    let load_plan = Compiler::compile(&TestPlan::from_yaml_str(load_yaml).unwrap()).unwrap();
    let load_id = load_plan.run_id.clone();
    RunManager::new(load_plan, store.clone())
        .with_profiles(registry)
        .execute()
        .await
        .unwrap();
    assert_eq!(
        store.get_run_state(&load_id).unwrap().as_deref(),
        Some("\"Completed\""),
        "load results: {:?}",
        store.get_run_state(&load_id)
    );
    let summary_json: serde_json::Value =
        serde_json::from_str(&store.get_run_summary(&load_id).unwrap().unwrap()).unwrap();
    let passed = summary_json["passed_count"]
        .as_u64()
        .or_else(|| summary_json["total_steps"].as_u64())
        .unwrap_or(0);
    assert_eq!(
        passed, 2000,
        "expected every streamed DuckDB row processed once across 4 VUs; summary={summary_json}"
    );

    sys.refresh_process_specifics(pid, ProcessRefreshKind::new().with_memory());
    let rss_after = sys.process(pid).map(|p| p.memory()).unwrap_or(0);
    println!(
        "DuckDB FlightSQL live load test RSS before={:.2} MiB after={:.2} MiB delta={:.2} MiB",
        rss_before as f64 / (1024.0 * 1024.0),
        rss_after as f64 / (1024.0 * 1024.0),
        rss_after.saturating_sub(rss_before) as f64 / (1024.0 * 1024.0),
    );
}
