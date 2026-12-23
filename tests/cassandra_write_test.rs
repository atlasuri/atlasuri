//! Comprehensive 6-layer integration test suite for Cassandra write/mutation support (#67C):
//! parameterized `INSERT`/`UPDATE`/`DELETE`, LWT (`IF NOT EXISTS` / `IF`, `applied`),
//! `LOGGED`/`UNLOGGED`/`COUNTER` `BATCH`, configurable `consistency` & `serial_consistency`,
//! typed CQL row decoding (preserving `"00123"` & Unicode), TLS, secret redaction,
//! `max_rows`/`max_bytes` guardrails, and negative/edge cases.

use atlasuri::dsl::dsl_parser::TestPlan;
use atlasuri::engine::circuit_breaker::FailureClass;
use atlasuri::engine::compiler::{Compiler, prepare_execution_plan, scrub_plan_for_storage};
use atlasuri::engine::config::StorageConfig;
use atlasuri::engine::error::classify_scylla_error;
use atlasuri::engine::manager::RunManager;
use atlasuri::engine::probe::validate_plan;
use atlasuri::engine::state::{RunState, StepResult, StepStatus};
use atlasuri::engine::storage::SqlStore;
use atlasuri::profiles::{FileProfileLoader, ProfileRegistry};
use scylla::transport::errors::{DbError, QueryError};
use std::sync::Arc;
use tempfile::TempDir;

async fn run_plan(yaml: &str, registry: Arc<ProfileRegistry>) -> (RunState, Vec<StepResult>) {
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
        .expect("cassandra plan should compile");
    let run_id = plan.run_id.clone();
    store
        .store_run(&run_id, &serde_json::to_string(&plan).unwrap())
        .unwrap();
    RunManager::new(plan, Arc::clone(&store))
        .with_profiles(registry)
        .with_resolved_variables(Arc::new(vars))
        .execute()
        .await
        .expect("cassandra run should execute");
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cassandra_write_schema_noop_and_error_classification() {
    let valid_yaml = r#"
test: cassandra.write.schema
config:
  mock_strategy: disabled
  trace_mode: full
  cassandra:
    endpoint: cassandra://noop
    consistency: local_quorum
    serial_consistency: local_serial
    max_rows: 100
    max_bytes: 1048576
scenario:
  - name: insert_noop
    protocol: cassandra
    cassandra:
      operation: execute
      query: "INSERT INTO ks.users (id, code, password) VALUES (?, ?, ?)"
      params: ["u-1", "00123", "plain-secret-pw"]
    validate:
      - response.status == 200
      - response.body.noop == true
      - response.body.rows_affected == 0
  - name: batch_noop
    protocol: cql
    cassandra:
      operation: batch
      batch_type: logged
      consistency: quorum
      statements:
        - query: "INSERT INTO ks.users (id, code) VALUES (?, ?)"
          params: ["u-2", "00124"]
        - query: "UPDATE ks.users SET active = ? WHERE id = ?"
          params: [true, "u-2"]
    validate:
      - response.status == 200
      - response.body.noop == true
  - name: ping_noop
    protocol: cassandra
    cassandra:
      operation: ping
    validate:
      - response.status == 200
      - response.body.noop == true
"#;

    let plan =
        TestPlan::from_yaml_str(valid_yaml).expect("valid cassandra write yaml should parse");
    let compiled = Compiler::compile(&plan).expect("valid cassandra write plan should compile");
    let scrubbed = scrub_plan_for_storage(&compiled, &["plain-secret-pw".to_string()]);
    let scrubbed_json = serde_json::to_string(&scrubbed).unwrap();
    assert!(
        !scrubbed_json.contains("plain-secret-pw"),
        "scrubbed plan must not retain raw secret params"
    );

    let registry = Arc::new(ProfileRegistry::new(None, None));
    let (state, results) = run_plan(valid_yaml, Arc::clone(&registry)).await;
    assert_eq!(state, RunState::Completed);
    assert_eq!(results.len(), 3);
    assert!(results.iter().all(|r| r.status == StepStatus::Success));

    // Probe must skip cassandra://noop targets cleanly
    let probe_diag = validate_plan(valid_yaml, None, &registry, None, true, Some("2s")).await;
    assert_eq!(probe_diag["valid"], true, "probe diag: {probe_diag}");

    // Negative schema validation cases
    let invalid_cases = [
        (
            "batch_missing_statements",
            r#"
test: cassandra.invalid.batch
scenario:
  - name: s1
    protocol: cassandra
    endpoint: cassandra://127.0.0.1:9042
    cassandra:
      operation: batch
"#,
        ),
        (
            "invalid_consistency",
            r#"
test: cassandra.invalid.consistency
scenario:
  - name: s1
    protocol: cassandra
    endpoint: cassandra://127.0.0.1:9042
    cassandra:
      operation: execute
      query: "SELECT * FROM system.local"
      consistency: bogus_level
"#,
        ),
        (
            "invalid_serial_consistency",
            r#"
test: cassandra.invalid.serial_consistency
scenario:
  - name: s1
    protocol: cassandra
    endpoint: cassandra://127.0.0.1:9042
    cassandra:
      operation: execute
      query: "SELECT * FROM system.local"
      serial_consistency: quorum
"#,
        ),
        (
            "invalid_batch_type",
            r#"
test: cassandra.invalid.batch_type
scenario:
  - name: s1
    protocol: cassandra
    endpoint: cassandra://127.0.0.1:9042
    cassandra:
      operation: batch
      batch_type: atomic
      statements:
        - query: "INSERT INTO ks.t (id) VALUES (?)"
          params: ["1"]
"#,
        ),
        (
            "execute_missing_query",
            r#"
test: cassandra.invalid.empty_query
scenario:
  - name: s1
    protocol: cassandra
    endpoint: cassandra://127.0.0.1:9042
    cassandra:
      operation: execute
"#,
        ),
        (
            "zero_max_rows",
            r#"
test: cassandra.invalid.max_rows
scenario:
  - name: s1
    protocol: cassandra
    endpoint: cassandra://127.0.0.1:9042
    cassandra:
      operation: query
      query: "SELECT * FROM system.local"
      max_rows: 0
"#,
        ),
    ];

    for (label, bad_yaml) in invalid_cases {
        let (bad_state, bad_results) = run_plan(bad_yaml, Arc::clone(&registry)).await;
        assert!(
            matches!(bad_state, RunState::Failed(_)),
            "invalid case '{label}' must fail execution: {bad_state:?}"
        );
        assert!(
            matches!(bad_results[0].status, StepStatus::Failed(_)),
            "invalid case '{label}' step must fail: {:?}",
            bad_results[0]
        );
    }

    // Error classification checks: Business vs System
    let syntax_err = classify_scylla_error(QueryError::DbError(
        DbError::SyntaxError,
        "line 1:0 no viable alternative".into(),
    ));
    assert_eq!(syntax_err.failure_class(), FailureClass::Business);

    let auth_err = classify_scylla_error(QueryError::DbError(
        DbError::AuthenticationError,
        "Provided username/password are incorrect".into(),
    ));
    assert_eq!(auth_err.failure_class(), FailureClass::Business);

    let timeout_err = classify_scylla_error(QueryError::RequestTimeout("request timed out".into()));
    assert_eq!(timeout_err.failure_class(), FailureClass::System);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cassandra_write_live_podman_tls_crud_lwt_batch_and_negative_cases() {
    let Ok(cql_host) = std::env::var("ATLASURI_CASSANDRA_HOST") else {
        eprintln!(
            "Skipping live Podman Cassandra TLS test (ATLASURI_CASSANDRA_HOST not set); run scripts/podman-cassandra-tls.sh first"
        );
        return;
    };
    let cql_user = std::env::var("ATLASURI_CASSANDRA_USER").unwrap_or_else(|_| "cassandra".into());
    let cql_password =
        std::env::var("ATLASURI_CASSANDRA_PASSWORD").unwrap_or_else(|_| "cassandra".into());
    let ca_cert = std::env::var("ATLASURI_CASSANDRA_CA_CERT")
        .expect("ATLASURI_CASSANDRA_CA_CERT must be set when ATLASURI_CASSANDRA_HOST is set");

    let profiles_yaml = format!(
        r#"
environments:
  default:
    tls_profiles:
      cass_tls_prof:
        ca_cert_path: "{ca_cert}"
        domain_name: "localhost"
      cass_untrusted_ca:
        insecure_skip_verify: false
    auth_profiles:
      cass_auth:
        type: credentials
        username: "{cql_user}"
        password: "{cql_password}"
      cass_bad_auth:
        type: credentials
        username: "{cql_user}"
        password: "definitely_wrong_password"
    connections:
      cass_tls:
        protocol: cassandra
        nodes:
          - "{cql_host}"
        auth_profile: cass_auth
        tls_profile: cass_tls_prof
      cass_plain_bad:
        protocol: cassandra
        nodes:
          - "{cql_host}"
        auth_profile: cass_auth
        tls_profile: cass_untrusted_ca
      cass_wrong_auth:
        protocol: cassandra
        nodes:
          - "{cql_host}"
        auth_profile: cass_bad_auth
        tls_profile: cass_tls_prof
"#
    );
    let registry = Arc::new(ProfileRegistry::new(
        None,
        Some(Arc::new(
            FileProfileLoader::from_yaml_str(&profiles_yaml).unwrap(),
        )),
    ));

    // 1. Negative TLS check: connecting without CA cert to TLS-only Cassandra must fail probe
    let bad_tls_yaml = r#"
test: cassandra.negative.tls
config:
  mock_strategy: disabled
scenario:
  - name: probe_no_tls
    protocol: cassandra
    connection: cass_plain_bad
    auth_profile: cass_auth
    cassandra:
      operation: ping
"#;
    let bad_tls_diag = validate_plan(bad_tls_yaml, None, &registry, None, true, Some("5s")).await;
    assert_eq!(
        bad_tls_diag["valid"], false,
        "connecting without TLS to TLS-only Cassandra must fail: {bad_tls_diag}"
    );

    // 2. Negative Auth check: wrong password must fail with Business classification
    let bad_auth_yaml = r#"
test: cassandra.negative.auth
config:
  mock_strategy: disabled
scenario:
  - name: wrong_password
    protocol: cassandra
    connection: cass_wrong_auth
    cassandra:
      operation: ping
"#;
    let (auth_state, auth_results) = run_plan(bad_auth_yaml, Arc::clone(&registry)).await;
    assert!(matches!(auth_state, RunState::Failed(_)));
    assert!(
        matches!(auth_results[0].status, StepStatus::Failed(_)),
        "auth failure must fail: {:?}",
        auth_results[0]
    );
    assert_eq!(
        auth_results[0].failure_class.as_deref(),
        Some("business"),
        "auth failure must classify as business: {:?}",
        auth_results[0]
    );

    // 3. Positive probe with valid TLS CA and credentials
    let probe_ok_yaml = r#"
test: cassandra.probe.ok
config:
  mock_strategy: disabled
  connection: cass_tls
  auth_profile: cass_auth
  tls_profile: cass_tls_prof
scenario:
  - name: ping_tls
    protocol: cassandra
    cassandra:
      operation: ping
"#;
    let probe_ok = validate_plan(probe_ok_yaml, None, &registry, None, true, Some("10s")).await;
    assert_eq!(probe_ok["valid"], true, "probe should pass: {probe_ok}");

    // 4. Full CRUD + LWT + BATCH + Edge cases + Negative CQL + max_rows cap
    let ks = "atlasuri_cql_test";
    let crud_yaml = format!(
        r#"
test: cassandra.live.crud_lwt_batch
config:
  mock_strategy: disabled
  trace_mode: full
  connection: cass_tls
  auth_profile: cass_auth
  tls_profile: cass_tls_prof
  cassandra:
    consistency: one
    serial_consistency: local_serial
    max_rows: 100
scenario:
  - name: create_keyspace
    protocol: cassandra
    cassandra:
      operation: execute
      query: "CREATE KEYSPACE IF NOT EXISTS {ks} WITH replication = {{'class': 'SimpleStrategy', 'replication_factor': 1}}"
    validate:
      - response.status == 200

  - name: create_table
    protocol: cassandra
    cassandra:
      operation: execute
      query: "CREATE TABLE IF NOT EXISTS {ks}.items (id text PRIMARY KEY, code text, label text, qty int, active boolean, payload_json text, payload_blob blob)"
    validate:
      - response.status == 200

  - name: truncate_table
    protocol: cassandra
    cassandra:
      operation: execute
      query: "TRUNCATE {ks}.items"
    validate:
      - response.status == 200

  - name: insert_parameterized_unicode_leading_zero
    protocol: cassandra
    cassandra:
      operation: execute
      query: "INSERT INTO {ks}.items (id, code, label, qty, active) VALUES (?, ?, ?, ?, ?)"
      params: ["item-1", "00123", "Üñîçødé-🚀", 7, true]
    validate:
      - response.status == 200

  - name: select_verify_types
    protocol: cassandra
    cassandra:
      operation: query
      query: "SELECT id, code, label, qty, active FROM {ks}.items WHERE id = ?"
      params: ["item-1"]
    validate:
      - response.status == 200
      - response.body.row_count == 1
      - response.body.rows[0].code == "00123"
      - response.body.rows[0].label == "Üñîçødé-🚀"
      - response.body.rows[0].qty == 7
      - response.body.rows[0].active == true

  - name: lwt_insert_first_succeeds
    protocol: cassandra
    cassandra:
      operation: execute
      query: "INSERT INTO {ks}.items (id, code, label, qty, active) VALUES (?, ?, ?, ?, ?) IF NOT EXISTS"
      params: ["item-lwt", "00999", "LWT-First", 1, true]
    validate:
      - response.status == 200
      - response.body.applied == true

  - name: lwt_insert_duplicate_not_applied
    protocol: cassandra
    cassandra:
      operation: execute
      query: "INSERT INTO {ks}.items (id, code, label, qty, active) VALUES (?, ?, ?, ?, ?) IF NOT EXISTS"
      params: ["item-lwt", "00999", "LWT-Dup", 2, false]
    validate:
      - response.status == 200
      - response.body.applied == false

  - name: lwt_update_condition_met
    protocol: cassandra
    cassandra:
      operation: execute
      query: "UPDATE {ks}.items SET qty = ? WHERE id = ? IF qty = ?"
      params: [10, "item-lwt", 1]
    validate:
      - response.status == 200
      - response.body.applied == true

  - name: lwt_update_condition_missed
    protocol: cassandra
    cassandra:
      operation: execute
      query: "UPDATE {ks}.items SET qty = ? WHERE id = ? IF qty = ?"
      params: [99, "item-lwt", 1]
    validate:
      - response.status == 200
      - response.body.applied == false

  - name: batch_logged_mutations
    protocol: cassandra
    cassandra:
      operation: batch
      batch_type: logged
      consistency: one
      statements:
        - query: "INSERT INTO {ks}.items (id, code, label, qty, active) VALUES (?, ?, ?, ?, ?)"
          params: ["item-b1", "00201", "Batch-1", 3, true]
        - query: "INSERT INTO {ks}.items (id, code, label, qty, active) VALUES (?, ?, ?, ?, ?)"
          params: ["item-b2", "00202", "Batch-2", 4, false]
        - query: "UPDATE {ks}.items SET qty = ? WHERE id = ?"
          params: [8, "item-1"]
    validate:
      - response.status == 200

  - name: delete_one_row
    protocol: cassandra
    cassandra:
      operation: execute
      query: "DELETE FROM {ks}.items WHERE id = ?"
      params: ["item-b2"]
    validate:
      - response.status == 200

  - name: select_remaining_count
    protocol: cassandra
    cassandra:
      operation: query
      query: "SELECT id, qty FROM {ks}.items"
    validate:
      - response.status == 200
      - response.body.row_count == 3

  - name: insert_json_blob_columns
    protocol: cassandra
    cassandra:
      operation: execute
      query: "INSERT INTO {ks}.items (id, code, label, qty, active, payload_json, payload_blob) VALUES (?, ?, ?, ?, ?, ?, ?)"
      params:
        - "item-json"
        - "00777"
        - "JSON-Blob"
        - 5
        - true
        - event: "order_created"
          code: "00777"
          nested:
            items: ["a", "b"]
        - '{{"blob_event":"payment_authorized","amount":42.5}}'
    validate:
      - response.status == 200

  - name: select_json_blob_columns
    protocol: cassandra
    cassandra:
      operation: query
      query: "SELECT id, payload_json, payload_blob FROM {ks}.items WHERE id = ?"
      params: ["item-json"]
    validate:
      - response.status == 200
      - response.body.row_count == 1
      - response.body.rows[0].payload_json contains "order_created"
      - response.body.rows[0].payload_json contains "00777"
      - response.body.rows[0].payload_blob != ""
"#
    );
    let (crud_state, crud_results) = run_plan(&crud_yaml, Arc::clone(&registry)).await;
    assert_eq!(
        crud_state,
        RunState::Completed,
        "CRUD run should complete: {:?}",
        crud_results
    );
    for r in &crud_results {
        assert_eq!(
            r.status,
            StepStatus::Success,
            "step '{}' failed: {:?}",
            r.step_name,
            r
        );
    }

    // 4b. Negative live CQL checks: max_rows exceeded & nonexistent table
    let max_rows_yaml = format!(
        r#"
test: cassandra.live.negative.max_rows
config:
  mock_strategy: disabled
  connection: cass_tls
  auth_profile: cass_auth
  tls_profile: cass_tls_prof
scenario:
  - name: max_rows_exceeded_negative
    protocol: cassandra
    cassandra:
      operation: query
      query: "SELECT id FROM {ks}.items"
      max_rows: 2
"#
    );
    let (mr_state, mr_results) = run_plan(&max_rows_yaml, Arc::clone(&registry)).await;
    assert!(matches!(mr_state, RunState::Failed(_)));
    assert!(matches!(mr_results[0].status, StepStatus::Failed(_)));
    assert_eq!(mr_results[0].failure_class.as_deref(), Some("business"));

    let bad_table_yaml = format!(
        r#"
test: cassandra.live.negative.bad_table
config:
  mock_strategy: disabled
  connection: cass_tls
  auth_profile: cass_auth
  tls_profile: cass_tls_prof
scenario:
  - name: invalid_cql_table_negative
    protocol: cassandra
    cassandra:
      operation: query
      query: "SELECT id FROM {ks}.does_not_exist"
"#
    );
    let (bt_state, bt_results) = run_plan(&bad_table_yaml, Arc::clone(&registry)).await;
    assert!(matches!(bt_state, RunState::Failed(_)));
    assert!(matches!(bt_results[0].status, StepStatus::Failed(_)));
    assert_eq!(bt_results[0].failure_class.as_deref(), Some("business"));

    // 5. Multi-VU concurrent faker writes + cleanup
    let multi_vu_yaml = format!(
        r#"
test: cassandra.live.multi_vu
config:
  virtual_users: 3
  iterations: 1
  mock_strategy: disabled
  connection: cass_tls
  auth_profile: cass_auth
  tls_profile: cass_tls_prof
scenario:
  - name: vu_insert
    protocol: cassandra
    cassandra:
      operation: execute
      query: "INSERT INTO {ks}.items (id, code, label, qty, active) VALUES (?, ?, ?, ?, ?)"
      params: ["vu-${{$vu_id}}-${{$faker.uuid}}", "00300", "VU-${{$vu_id}}", 1, true]
    validate:
      - response.status == 200
"#
    );
    let (vu_state, vu_results) = run_plan(&multi_vu_yaml, Arc::clone(&registry)).await;
    assert_eq!(vu_state, RunState::Completed);
    assert_eq!(vu_results.len(), 3);
    assert!(vu_results.iter().all(|r| r.status == StepStatus::Success));

    // Cleanup keyspace
    let cleanup_yaml = format!(
        r#"
test: cassandra.live.cleanup
config:
  mock_strategy: disabled
  connection: cass_tls
  auth_profile: cass_auth
  tls_profile: cass_tls_prof
scenario:
  - name: drop_ks
    protocol: cassandra
    cassandra:
      operation: execute
      query: "DROP KEYSPACE IF EXISTS {ks}"
    validate:
      - response.status == 200
"#
    );
    let (clean_state, _) = run_plan(&cleanup_yaml, registry).await;
    assert_eq!(clean_state, RunState::Completed);
}
