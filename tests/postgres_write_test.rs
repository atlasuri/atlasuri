//! Comprehensive 6-layer integration test suite for PostgreSQL write/mutation support (#67B):
//! parameterized `INSERT`/`UPDATE`/`DELETE`/`UPSERT`/`RETURNING`, atomic `transaction` blocks + rollback,
//! native JSON type decoding, uniform `{ row_count, rows_affected, rows }` responses, TLS/mTLS,
//! secret redaction, `max_rows`/`max_bytes` guardrails, and negative/edge cases.

use atlasuri::dsl::dsl_parser::TestPlan;
use atlasuri::engine::circuit_breaker::FailureClass;
use atlasuri::engine::compiler::{Compiler, prepare_execution_plan, scrub_plan_for_storage};
use atlasuri::engine::config::StorageConfig;
use atlasuri::engine::error::classify_sqlx_error;
use atlasuri::engine::manager::RunManager;
use atlasuri::engine::probe::validate_plan;
use atlasuri::engine::state::{RunState, StepResult, StepStatus};
use atlasuri::engine::storage::SqlStore;
use atlasuri::profiles::{FileProfileLoader, ProfileRegistry};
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
        .expect("postgres plan should compile");
    let run_id = plan.run_id.clone();
    store
        .store_run(&run_id, &serde_json::to_string(&plan).unwrap())
        .unwrap();
    RunManager::new(plan, Arc::clone(&store))
        .with_profiles(registry)
        .with_resolved_variables(Arc::new(vars))
        .execute()
        .await
        .expect("postgres run should execute");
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
async fn postgres_write_schema_noop_and_error_classification() {
    // 1. Canonical parser + schema validation + secret scrubbing
    let valid_yaml = r#"
test: postgres.write.schema
config:
  mock_strategy: disabled
  trace_mode: full
  postgres:
    endpoint: postgres://noop
    max_rows: 100
    max_bytes: 1048576
scenario:
  - name: insert_noop
    protocol: postgres
    postgres:
      operation: execute
      query: "INSERT INTO users (code, password) VALUES ($1, $2)"
      params: ["00123", "plain-secret-pw"]
    validate:
      - response.status == 200
      - response.body.noop == true
      - response.body.rows_affected == 0
  - name: tx_noop
    protocol: postgres
    postgres:
      operation: transaction
      statements:
        - query: "INSERT INTO users (code) VALUES ($1)"
          params: ["00124"]
        - query: "UPDATE users SET active = $1 WHERE code = $2"
          params: [true, "00124"]
    validate:
      - response.status == 200
      - response.body.noop == true
"#;
    let plan = TestPlan::from_yaml_str(valid_yaml).expect("valid postgres write yaml should parse");
    let compiled = Compiler::compile(&plan).expect("valid postgres write plan should compile");
    let scrubbed = scrub_plan_for_storage(&compiled, &["plain-secret-pw".to_string()]);
    let serialized = serde_json::to_string(&scrubbed).unwrap();
    assert!(!serialized.contains("plain-secret-pw"), "{serialized}");

    let reg = Arc::new(ProfileRegistry::new(None, None));
    let probe = validate_plan(valid_yaml, None, &reg, None, true, Some("5s")).await;
    assert_eq!(probe["valid"], true, "{probe}");

    let (state, results) = run_plan(valid_yaml, reg).await;
    assert_eq!(state, RunState::Completed, "{results:?}");
    assert_eq!(results.len(), 2);

    // 2. Unknown keys in config.postgres, step.postgres, and statements[*] fail loudly
    let bad_yaml = r#"
test: postgres.write.unknown_key
scenario:
  - name: bad
    protocol: postgres
    postgres:
      operation: transaction
      bogus_pg_key: 1
      statements:
        - query: "SELECT 1"
          bad_stmt_key: true
"#;
    let err = TestPlan::from_yaml_str(bad_yaml).unwrap_err().to_string();
    assert!(err.contains("bogus_pg_key"), "{err}");
    assert!(err.contains("bad_stmt_key"), "{err}");

    // 3. sqlx error classification contract
    let timeout_err = classify_sqlx_error(sqlx::Error::PoolTimedOut);
    assert_eq!(timeout_err.failure_class(), FailureClass::System);
    assert_eq!(timeout_err.kind_label(), "timeout");

    let closed_err = classify_sqlx_error(sqlx::Error::PoolClosed);
    assert_eq!(closed_err.failure_class(), FailureClass::System);
    assert_eq!(closed_err.kind_label(), "transport");

    let tls_err = classify_sqlx_error(sqlx::Error::Tls("bad cert".into()));
    assert_eq!(tls_err.failure_class(), FailureClass::Business);
    assert_eq!(tls_err.kind_label(), "tls");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_live_tls_crud_transactions_negative_and_edge_cases() {
    let Ok(pg_url) = std::env::var("ATLASURI_PG_URL") else {
        eprintln!(
            "skipping postgres_live_tls_crud_transactions_negative_and_edge_cases (ATLASURI_PG_URL not set)"
        );
        return;
    };
    let host_url = std::env::var("ATLASURI_PG_HOST_URL").unwrap_or_else(|_| pg_url.clone());
    let pg_user = std::env::var("ATLASURI_PG_USER").unwrap_or_else(|_| "atlasuri".to_string());
    let pg_pw =
        std::env::var("ATLASURI_PG_PASSWORD").unwrap_or_else(|_| "atlasuri_secret_pw".to_string());
    let ca_cert = std::env::var("ATLASURI_PG_CA_CERT")
        .unwrap_or_else(|_| "target/tmp-pg-certs/ca.pem".to_string());
    let client_cert = std::env::var("ATLASURI_PG_CLIENT_CERT")
        .unwrap_or_else(|_| "target/tmp-pg-certs/client.crt".to_string());
    let client_key = std::env::var("ATLASURI_PG_CLIENT_KEY")
        .unwrap_or_else(|_| "target/tmp-pg-certs/client.key".to_string());

    let profiles_yaml = format!(
        r#"
environments:
  default:
    tls_profiles:
      pg_ca:
        ca_cert_path: "{ca_cert}"
        client_cert_path: "{client_cert}"
        client_key_path: "{client_key}"
        domain_name: "localhost"
      pg_untrusted_ca:
        insecure_skip_verify: false
    auth_profiles:
      pg_auth:
        type: credentials
        username: "{pg_user}"
        password: "{pg_pw}"
      pg_bad_auth:
        type: credentials
        username: "{pg_user}"
        password: "wrong-pg-password"
    connections:
      pg_tls:
        protocol: postgres
        url: "{host_url}"
        auth_profile: pg_auth
        tls_profile: pg_ca
      pg_wrong_ca:
        protocol: postgres
        url: "{host_url}"
        auth_profile: pg_auth
        tls_profile: pg_untrusted_ca
      pg_wrong_auth:
        protocol: postgres
        url: "{host_url}"
        auth_profile: pg_bad_auth
        tls_profile: pg_ca
"#
    );

    let registry = Arc::new(ProfileRegistry::new(
        None,
        Some(Arc::new(
            FileProfileLoader::from_yaml_str(&profiles_yaml).unwrap(),
        )),
    ));

    // 1. Live --probe over TLS + mTLS
    let probe_yaml = r#"
test: postgres.live.probe
config:
  mock_strategy: disabled
scenario:
  - name: ping_pg
    protocol: postgres
    connection: pg_tls
    postgres: { operation: ping }
"#;
    let probe = validate_plan(probe_yaml, None, &registry, None, true, Some("10s")).await;
    assert_eq!(probe["valid"], true, "live Postgres probe failed: {probe}");

    // 2. Negative TLS untrusted CA & wrong auth
    let bad_tls_yaml = r#"
test: postgres.live.bad_tls
config:
  mock_strategy: disabled
scenario:
  - name: ping_untrusted_ca
    protocol: postgres
    connection: pg_wrong_ca
    postgres: { operation: ping }
"#;
    let (bad_tls_state, bad_tls_res) = run_plan(bad_tls_yaml, Arc::clone(&registry)).await;
    assert!(
        matches!(bad_tls_state, RunState::Failed(_)),
        "TLS without trusted CA must fail: {bad_tls_res:?}"
    );

    let bad_auth_yaml = r#"
test: postgres.live.bad_auth
config:
  mock_strategy: disabled
scenario:
  - name: ping_bad_auth
    protocol: postgres
    connection: pg_wrong_auth
    postgres: { operation: ping }
"#;
    let (bad_auth_state, bad_auth_res) = run_plan(bad_auth_yaml, Arc::clone(&registry)).await;
    assert!(matches!(bad_auth_state, RunState::Failed(_)));
    assert_eq!(bad_auth_res[0].failure_class.as_deref(), Some("business"));

    // 3. Full CRUD: CREATE TABLE, parameterized INSERT RETURNING, UPSERT, UPDATE, DELETE, native types
    let crud_yaml = r#"
test: postgres.live.crud
config:
  mock_strategy: disabled
  trace_mode: full
  connection: pg_tls
scenario:
  - name: create_table
    protocol: postgres
    postgres:
      operation: execute
      query: |
        CREATE TABLE IF NOT EXISTS atlasuri_items_67b (
          id TEXT PRIMARY KEY,
          code TEXT NOT NULL,
          label TEXT NOT NULL,
          amount DOUBLE PRECISION NOT NULL,
          active BOOLEAN NOT NULL,
          meta JSONB NOT NULL
        )
    validate:
      - response.status == 200

  - name: truncate_table
    protocol: postgres
    postgres:
      operation: execute
      query: "TRUNCATE TABLE atlasuri_items_67b"

  - name: insert_returning
    protocol: postgres
    postgres:
      operation: execute
      query: "INSERT INTO atlasuri_items_67b (id, code, label, amount, active, meta) VALUES ($1, $2, $3, $4, $5, $6) RETURNING *"
      params:
        - "item-1"
        - "00123"
        - "Café 日本語"
        - 149.95
        - true
        - { env: "prod", tags: ["fast", "tls"] }
    validate:
      - response.status == 200
      - response.body.row_count == 1
      - response.body.rows_affected == 1
      - response.body.rows[0].code == "00123"
      - response.body.rows[0].label == "Café 日本語"
      - response.body.rows[0].amount == 149.95
      - response.body.rows[0].active == true
      - response.body.rows[0].meta.env == "prod"

  - name: upsert_no_returning
    protocol: postgres
    postgres:
      operation: execute
      query: "INSERT INTO atlasuri_items_67b (id, code, label, amount, active, meta) VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (id) DO UPDATE SET amount = EXCLUDED.amount, label = EXCLUDED.label"
      params:
        - "item-1"
        - "00123"
        - "Café 日本語 v2"
        - 199.5
        - true
        - { env: "prod", tags: ["upserted"] }
    validate:
      - response.status == 200
      - response.body.row_count == 0
      - response.body.rows_affected == 1

  - name: select_verify
    protocol: postgres
    postgres:
      operation: query
      query: "SELECT id, code, label, amount, active, meta FROM atlasuri_items_67b WHERE code = $1"
      params: ["00123"]
    validate:
      - response.status == 200
      - response.body.row_count == 1
      - response.body.rows[0].label == "Café 日本語 v2"
      - response.body.rows[0].amount == 199.5

  - name: delete_item
    protocol: postgres
    postgres:
      operation: execute
      query: "DELETE FROM atlasuri_items_67b WHERE id = $1"
      params: ["item-1"]
    validate:
      - response.status == 200
      - response.body.rows_affected == 1
"#;
    let (crud_state, crud_res) = run_plan(crud_yaml, Arc::clone(&registry)).await;
    assert_eq!(crud_state, RunState::Completed, "{crud_res:?}");

    // 4. Atomic transaction commit & rollback on constraint violation
    let tx_commit_yaml = r#"
test: postgres.live.tx_commit
config:
  mock_strategy: disabled
  connection: pg_tls
scenario:
  - name: atomic_insert_update
    protocol: postgres
    postgres:
      operation: transaction
      statements:
        - query: "INSERT INTO atlasuri_items_67b (id, code, label, amount, active, meta) VALUES ($1, $2, $3, $4, $5, $6)"
          params: ["tx-1", "00456", "TX Row 1", 10.0, true, {}]
        - query: "INSERT INTO atlasuri_items_67b (id, code, label, amount, active, meta) VALUES ($1, $2, $3, $4, $5, $6)"
          params: ["tx-2", "00789", "TX Row 2", 20.0, false, {}]
        - query: "UPDATE atlasuri_items_67b SET amount = amount + $1 WHERE id = $2 RETURNING id, amount"
          params: [5.5, "tx-1"]
    validate:
      - response.status == 200
      - response.body.committed == true
      - response.body.rows_affected == 3
      - response.body.rows[0].amount == 15.5
"#;
    let (tx_state, tx_res) = run_plan(tx_commit_yaml, Arc::clone(&registry)).await;
    assert_eq!(tx_state, RunState::Completed, "{tx_res:?}");

    let tx_rollback_yaml = r#"
test: postgres.live.tx_rollback
config:
  mock_strategy: disabled
  connection: pg_tls
scenario:
  - name: rollback_on_duplicate
    protocol: postgres
    postgres:
      operation: transaction
      statements:
        - query: "INSERT INTO atlasuri_items_67b (id, code, label, amount, active, meta) VALUES ($1, $2, $3, $4, $5, $6)"
          params: ["tx-should-rollback", "00999", "Should Rollback", 99.0, true, {}]
        - query: "INSERT INTO atlasuri_items_67b (id, code, label, amount, active, meta) VALUES ($1, $2, $3, $4, $5, $6)"
          params: ["tx-1", "00456", "Duplicate PK", 1.0, true, {}]
"#;
    let (rb_state, rb_res) = run_plan(tx_rollback_yaml, Arc::clone(&registry)).await;
    assert!(matches!(rb_state, RunState::Failed(_)));
    assert_eq!(rb_res[0].failure_class.as_deref(), Some("business"));

    let verify_rb_yaml = r#"
test: postgres.live.verify_rollback
config:
  mock_strategy: disabled
  connection: pg_tls
scenario:
  - name: ensure_rolled_back
    protocol: postgres
    postgres:
      operation: query
      query: "SELECT id FROM atlasuri_items_67b WHERE id = $1"
      params: ["tx-should-rollback"]
    validate:
      - response.status == 200
      - response.body.row_count == 0
"#;
    let (vrb_state, vrb_res) = run_plan(verify_rb_yaml, Arc::clone(&registry)).await;
    assert_eq!(vrb_state, RunState::Completed, "{vrb_res:?}");

    // 5. Negative: 23505 business error does not trip CB; max_rows fails loudly; multi-VU faker + cleanup
    let cb_biz_yaml = r#"
test: postgres.live.cb_biz
config:
  mock_strategy: disabled
  connection: pg_tls
  iterations: 4
  circuit_breaker:
    enabled: true
    consecutive_failures: 2
    min_samples: 2
scenario:
  - name: dup_pk
    protocol: postgres
    postgres:
      operation: execute
      query: "INSERT INTO atlasuri_items_67b (id, code, label, amount, active, meta) VALUES ($1, $2, $3, $4, $5, $6)"
      params: ["tx-1", "00456", "Dup", 1.0, true, {}]
"#;
    let (_cb_state, cb_res) = run_plan(cb_biz_yaml, Arc::clone(&registry)).await;
    assert_eq!(
        cb_res.len(),
        4,
        "Postgres 23505 must not trip circuit breaker"
    );
    assert_eq!(cb_res[0].failure_class.as_deref(), Some("business"));

    let cap_yaml = r#"
test: postgres.live.max_rows
config:
  mock_strategy: disabled
  connection: pg_tls
scenario:
  - name: too_many_rows
    protocol: postgres
    postgres:
      operation: query
      query: "SELECT id FROM atlasuri_items_67b"
      max_rows: 1
"#;
    let (cap_state, cap_res) = run_plan(cap_yaml, Arc::clone(&registry)).await;
    assert!(matches!(cap_state, RunState::Failed(_)));
    assert!(matches!(&cap_res[0].status, StepStatus::Failed(m) if m.contains("max_rows")));

    let faker_cleanup_yaml = r#"
test: postgres.live.faker_multivu
config:
  mock_strategy: disabled
  connection: pg_tls
  virtual_users: 3
  iterations: 2
data_sources:
  - name: synth
    generator: faker
    fields:
      id: "${$faker.uuid()}"
      label: "${$faker.name()}"
scenario:
  - name: insert_faker
    protocol: postgres
    postgres:
      operation: execute
      query: "INSERT INTO atlasuri_items_67b (id, code, label, amount, active, meta) VALUES ($1, $2, $3, $4, $5, $6)"
      params: ["${synth.id}", "00555", "${synth.label}", 42.0, true, {}]
    validate:
      - response.status == 200
      - response.body.rows_affected == 1
"#;
    let (fk_state, fk_res) = run_plan(faker_cleanup_yaml, Arc::clone(&registry)).await;
    assert_eq!(fk_state, RunState::Completed, "{fk_res:?}");
    assert_eq!(fk_res.len(), 6);

    let drop_yaml = r#"
test: postgres.live.drop_table
config:
  mock_strategy: disabled
  connection: pg_tls
scenario:
  - name: drop_test_table
    protocol: postgres
    postgres:
      operation: execute
      query: "DROP TABLE IF EXISTS atlasuri_items_67b"
    validate:
      - response.status == 200
"#;
    let (drop_state, _) = run_plan(drop_yaml, Arc::clone(&registry)).await;
    assert_eq!(drop_state, RunState::Completed);
}
