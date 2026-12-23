//! Live end-to-end Azure Cosmos DB NoSQL test suite (#68).
//!
//! Runs against EITHER the local Podman Cosmos DB Emulator OR live Azure Cosmos DB (`evento1`).
//! Env vars:
//! - `ATLASURI_COSMOS_ENDPOINT` (required, e.g. `https://evento1.documents.azure.com:443/`)
//! - `ATLASURI_COSMOS_KEY` (required, primary account key — never printed)
//! - `ATLASURI_COSMOS_ALLOW_EMULATOR_TLS` (`true` for local loopback emulator, default `false`)
//! - `ATLASURI_COSMOS_REGION` (optional, e.g. `"Central US"`)
//! - `ATLASURI_COSMOS_TEST_ENTRA` (`true` to also exercise `AuthProfile::AzureEntra` / `azure_cli`)
//!
//! Run with:
//! `cargo test --test cosmos_live_test -- --ignored --nocapture`

use atlasuri::engine::compiler::prepare_execution_plan;
use atlasuri::engine::config::StorageConfig;
use atlasuri::engine::manager::RunManager;
use atlasuri::engine::probe::validate_plan;
use atlasuri::engine::state::{RunState, StepResult, StepStatus};
use atlasuri::engine::storage::sql_store::SqlStore;
use atlasuri::profiles::{FileProfileLoader, ProfileRegistry};
use azure_core::credentials::Secret;
use azure_data_cosmos::models::{ContainerProperties, PartitionKeyDefinition};
use azure_data_cosmos::options::{
    ConnectionPoolOptions, Region, RoutingStrategy, ServerCertificateValidation,
};
use azure_data_cosmos::{AccountEndpoint, AccountReference, CosmosClient, CosmosRuntime};
use serde_json::Value;
use std::collections::HashSet;
use std::sync::Arc;
use uuid::Uuid;

struct LiveEnv {
    endpoint: String,
    key: String,
    allow_emulator_tls: bool,
    region: String,
    test_entra: bool,
}

impl LiveEnv {
    fn from_env() -> Self {
        let endpoint = std::env::var("ATLASURI_COSMOS_ENDPOINT")
            .expect("ATLASURI_COSMOS_ENDPOINT must be set");
        let key = std::env::var("ATLASURI_COSMOS_KEY").expect("ATLASURI_COSMOS_KEY must be set");
        let allow_emulator_tls = std::env::var("ATLASURI_COSMOS_ALLOW_EMULATOR_TLS")
            .ok()
            .is_some_and(|v| {
                matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes")
            });
        let region = std::env::var("ATLASURI_COSMOS_REGION")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "East US".to_string());
        let test_entra = std::env::var("ATLASURI_COSMOS_TEST_ENTRA")
            .ok()
            .is_some_and(|v| {
                matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes")
            });
        Self {
            endpoint,
            key,
            allow_emulator_tls,
            region,
            test_entra,
        }
    }

    async fn admin_client(&self) -> CosmosClient {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let endpoint: AccountEndpoint = self.endpoint.parse().expect("valid endpoint");
        let account =
            AccountReference::with_authentication_key(endpoint, Secret::from(self.key.clone()));
        let pool = ConnectionPoolOptions::builder()
            .with_server_certificate_validation(if self.allow_emulator_tls {
                ServerCertificateValidation::RequiredUnlessEmulator
            } else {
                ServerCertificateValidation::Required
            })
            .build()
            .unwrap();
        let runtime = CosmosRuntime::builder()
            .with_connection_pool(pool)
            .build()
            .await
            .unwrap();
        CosmosClient::builder()
            .with_runtime(runtime)
            .build(
                account,
                RoutingStrategy::ProximityTo(Region::from(self.region.clone())),
            )
            .await
            .unwrap()
    }

    fn profiles_registry(&self, db_name: &str, container: &str) -> Arc<ProfileRegistry> {
        let profiles = format!(
            r#"environments:
  default:
    auth_profiles:
      cosmos_key:
        type: bearer
        token: env://ATLASURI_COSMOS_KEY
      cosmos_bad_key:
        type: bearer
        token: 'aW52YWxpZC1rZXktZm9yLW5lZ2F0aXZlLXByb2JlLTEyMzQ='
      cosmos_entra:
        type: azure_entra
        credential: azure_cli
        scope: 'https://cosmos.azure.com/.default'
    connections:
      live_cosmos:
        protocol: cosmos
        endpoint: '{}'
        database: '{}'
        container: '{}'
        region: '{}'
        auth_profile: cosmos_key
"#,
            self.endpoint, db_name, container, self.region
        );
        Arc::new(ProfileRegistry::new(
            None,
            Some(Arc::new(
                FileProfileLoader::from_yaml_str(&profiles).unwrap(),
            )),
        ))
    }
}

fn make_temp_store() -> (Arc<SqlStore>, tempfile::TempDir) {
    let tmp = tempfile::tempdir().unwrap();
    let cfg = StorageConfig {
        data_dir: tmp.path().to_path_buf(),
        ..Default::default()
    };
    let store = Arc::new(SqlStore::new(&cfg).unwrap());
    (store, tmp)
}

async fn run_plan(yaml: &str, registry: Arc<ProfileRegistry>) -> (RunState, Vec<StepResult>) {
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
        .expect("run should execute");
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

fn assert_all_ok(label: &str, state: &RunState, results: &[StepResult]) {
    assert_eq!(
        *state,
        RunState::Completed,
        "{label}: expected Completed, got {state:?}; failures: {:?}",
        results
            .iter()
            .filter(|r| !matches!(r.status, StepStatus::Success))
            .map(|r| (&r.step_name, &r.status))
            .collect::<Vec<_>>()
    );
    for r in results {
        assert!(
            matches!(r.status, StepStatus::Success),
            "{label}: step '{}' failed: {:?}",
            r.step_name,
            r.status
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live Cosmos DB test; set ATLASURI_COSMOS_ENDPOINT and ATLASURI_COSMOS_KEY"]
async fn cosmos_live_end_to_end_suite() {
    let env = LiveEnv::from_env();
    let admin = env.admin_client().await;
    let db_name = format!("atlasuri_test_{}", Uuid::new_v4().simple());
    let container_name = "items";

    // Setup temporary DB + container
    admin
        .create_database(&db_name, None)
        .await
        .expect("create temporary test database");
    let db = admin.database_client(&db_name);
    let pk_def = PartitionKeyDefinition::from("/pk");
    let props = ContainerProperties::new(container_name, pk_def);
    db.create_container(props, None)
        .await
        .expect("create temporary test container");

    let registry = env.profiles_registry(&db_name, container_name);
    let emu_flag = env.allow_emulator_tls;

    // Run inside async block so teardown ALWAYS deletes temporary database even on panic/failure.
    let outcome: Result<(), String> = tokio::spawn({
        let env_ep = env.endpoint.clone();
        let env_region = env.region.clone();
        let test_entra = env.test_entra;
        let db_name = db_name.clone();
        let registry = Arc::clone(&registry);
        async move {
            // 0. Live --probe check (valid key passes, invalid key fails)
            let probe_ok_yaml = format!(
                r#"
test: cosmos.live.probe
config: {{ mock_strategy: disabled, connection: live_cosmos, cosmos: {{ allow_emulator_tls: {emu_flag} }} }}
scenario:
  - name: account_check
    protocol: cosmos
    cosmos: {{ operation: query_items, query: "SELECT TOP 1 * FROM c" }}
"#
            );
            let report = validate_plan(
                &probe_ok_yaml,
                Some("default"),
                &registry,
                None,
                true,
                Some("15s"),
            )
            .await;
            assert_eq!(report["valid"], true, "expected valid probe: {report}");

            let probe_bad_yaml = format!(
                r#"
test: cosmos.live.probe_bad
config: {{ mock_strategy: disabled }}
scenario:
  - name: bad_key
    protocol: cosmos
    endpoint: '{env_ep}'
    auth_profile: cosmos_bad_key
    cosmos: {{ database: '{db_name}', allow_emulator_tls: {emu_flag} }}
"#
            );
            let bad_report = validate_plan(
                &probe_bad_yaml,
                Some("default"),
                &registry,
                None,
                true,
                Some("15s"),
            )
            .await;
            if emu_flag {
                println!(
                    "[INFO] 0b. Emulator invalid-key probe returned valid={} (vnext emulator may disable auth checks)",
                    bad_report["valid"]
                );
            } else {
                assert_eq!(
                    bad_report["valid"], false,
                    "expected invalid key probe to fail on live Azure: {bad_report}"
                );
                println!("[OK] 0b. Live Azure invalid-key probe failed as expected");
            }
            println!("[OK] 0. Live validate --probe");

            // 1. Input JSON file -> write -> read back -> assert exact field fidelity
            let file_yaml = format!(
                r#"
test: cosmos.live.file_feed_roundtrip
config:
  mock_strategy: disabled
  connection: live_cosmos
  virtual_users: 1
  iterations: until_eof
  trace_mode: full
  cosmos:
    allow_emulator_tls: {emu_flag}
data_sources:
  - name: seed
    source: json
    path: tests/fixtures/cosmos_input_data.json
    sampling: sequential
scenario:
  - name: write_seed
    protocol: cosmos
    cosmos:
      operation: create_item
      partition_key: "${{$seed.pk}}"
      item:
        id: "${{$seed.id}}"
        pk: "${{$seed.pk}}"
        name: "${{$seed.name}}"
        label: "${{$seed.label}}"
        note: "${{$seed.note}}"
        raw_row: "${{$seed}}"
    extract:
      written_etag: response.body.etag
      write_ru: response.body.request_charge
      activity_id: response.body.activity_id
    validate:
      - response.status == 201
      - response.body.rows_affected == 1
      - response.body.request_charge > 0
      - response.body.etag exists
      - response.body.activity_id exists

  - name: read_back
    protocol: cosmos
    cosmos:
      operation: read_item
      id: "${{$seed.id}}"
      partition_key: "${{$seed.pk}}"
    validate:
      - response.status == 200
      - response.body.row_count == 1
      - response.body.item.id == "${{$seed.id}}"
      - response.body.item.label == "${{$seed.label}}"
      - response.body.item.name == "${{$seed.name}}"
      - response.body.request_charge > 0
"#
            );
            let (state, results) = run_plan(&file_yaml, Arc::clone(&registry)).await;
            assert_all_ok("file_feed_roundtrip", &state, &results);
            assert_eq!(results.len(), 6, "3 records * (write + read)");
            println!("[OK] 1. Input JSON file write -> read -> assert (leading zero, Unicode, escaping)");

            // Verify via parameterized query + source: cosmos streaming data_sources (until_eof)
            let cosmos_ds_yaml = format!(
                r#"
test: cosmos.live.source_cosmos_stream
config:
  mock_strategy: disabled
  connection: live_cosmos
  virtual_users: 1
  iterations: until_eof
  trace_mode: full
  cosmos:
    allow_emulator_tls: {emu_flag}
data_sources:
  - name: db_rows
    source: cosmos
    connection: live_cosmos
    database: '{db_name}'
    container: '{container_name}'
    partition_key: "fixture-batch"
    query: "SELECT c.id, c.pk, c.label FROM c WHERE c.pk = @pk"
    parameters:
      "@pk": "fixture-batch"
    sampling: sequential
scenario:
  - name: verify_streamed_row
    protocol: script
    script: |
      let id = context.db_rows;
      if id == "" {{
        throw "empty streamed row from cosmos data_source";
      }}
"#
            );
            let (state, results) = run_plan(&cosmos_ds_yaml, Arc::clone(&registry)).await;
            assert_all_ok("source_cosmos_stream", &state, &results);
            assert_eq!(results.len(), 3, "expected 3 streamed fixture rows");
            println!("[OK] 2. source: cosmos streaming data_sources (iterations: until_eof)");

            // 2. Faker library random multi-VU insert -> query back -> verify count & uniqueness
            let faker_yaml = format!(
                r#"
test: cosmos.live.faker_multivu
config:
  mock_strategy: disabled
  connection: live_cosmos
  virtual_users: 3
  iterations: 3
  trace_mode: full
  cosmos:
    allow_emulator_tls: {emu_flag}
data_sources:
  - name: synth
    generator: faker
    fields:
      id: "${{$faker.uuid()}}"
      email: "${{$faker.email()}}"
      name: "${{$faker.name()}}"
      username: "${{$faker.username()}}"
      created_at: "${{$faker.iso8601()}}"
      qty: "${{$random.int(10, 999)}}"
      amount: "${{$random.decimal(1.0, 99.9)}}"
scenario:
  - name: insert_faker_doc
    protocol: cosmos
    cosmos:
      operation: create_item
      partition_key: "faker-run"
      item:
        id: "${{$synth.id}}"
        pk: "faker-run"
        email: "${{$synth.email}}"
        name: "${{$synth.name}}"
        username: "${{$synth.username}}"
        created_at: "${{$synth.created_at}}"
        qty: "${{$synth.qty}}"
        amount: "${{$synth.amount}}"
    validate:
      - response.status == 201
      - response.body.request_charge > 0
"#
            );
            let (state, results) = run_plan(&faker_yaml, Arc::clone(&registry)).await;
            assert_all_ok("faker_multivu", &state, &results);
            assert_eq!(results.len(), 9, "3 VUs * 3 iterations");

            let faker_verify_yaml = format!(
                r#"
test: cosmos.live.faker_verify
config:
  mock_strategy: disabled
  connection: live_cosmos
  trace_mode: full
  cosmos:
    allow_emulator_tls: {emu_flag}
scenario:
  - name: query_faker_docs
    protocol: cosmos
    cosmos:
      operation: query_items
      partition_key: "faker-run"
      query: "SELECT * FROM c WHERE c.pk = @pk"
      parameters:
        "@pk": "faker-run"
    validate:
      - response.status == 200
      - response.body.row_count == 9
"#
            );
            let (state, results) = run_plan(&faker_verify_yaml, Arc::clone(&registry)).await;
            assert_all_ok("faker_verify", &state, &results);
            let body: Value = results[0].response.as_ref().unwrap().body.clone().unwrap();
            let rows = body["rows"].as_array().unwrap();
            let ids: HashSet<&str> = rows.iter().map(|r| r["id"].as_str().unwrap()).collect();
            assert_eq!(ids.len(), 9, "expected 9 unique faker UUIDs");
            for row in rows {
                assert!(row["email"].as_str().unwrap().contains("@example.com"));
                assert!(!row["name"].as_str().unwrap().is_empty());
                assert!(row["username"].as_str().unwrap().starts_with("user_"));
                assert!(row["created_at"].as_str().unwrap().contains('T'));
            }
            println!("[OK] 3. Faker library multi-VU random inserts (9/9 unique docs verified)");

            // 3. CRUD, 409 Conflict, ETag 412/200, patch_item + filter predicate, transactional_batch, query caps, delete + 404
            let crud_yaml = format!(
                r#"
test: cosmos.live.full_variations
config:
  mock_strategy: disabled
  connection: live_cosmos
  trace_mode: full
  cosmos:
    allow_emulator_tls: {emu_flag}
scenario:
  - name: upsert_v1
    protocol: cosmos
    cosmos:
      operation: upsert_item
      partition_key: "ops-pk"
      item:
        id: "ops-1"
        pk: "ops-pk"
        status: "draft"
        visits: 1
        tags: ["a"]
        obsolete: "remove-me"
    extract:
      etag_v1: response.body.etag
    validate:
      - response.status == 201
      - response.body.etag exists

  - name: upsert_v2
    protocol: cosmos
    cosmos:
      operation: upsert_item
      partition_key: "ops-pk"
      item:
        id: "ops-1"
        pk: "ops-pk"
        status: "ready"
        visits: 2
        tags: ["a"]
        obsolete: "remove-me"
    extract:
      etag_v2: response.body.etag
    validate:
      - response.status == 200
      - response.body.item.status == "ready"

  - name: replace_ok
    protocol: cosmos
    cosmos:
      operation: replace_item
      id: "ops-1"
      partition_key: "ops-pk"
      if_match: "${{etag_v2}}"
      item:
        id: "ops-1"
        pk: "ops-pk"
        status: "active"
        visits: 5
        tags: ["a"]
        obsolete: "remove-me"
    extract:
      etag_v3: response.body.etag
    validate:
      - response.status == 200
      - response.body.item.visits == 5

  - name: patch_ops
    protocol: cosmos
    cosmos:
      operation: patch_item
      id: "ops-1"
      partition_key: "ops-pk"
      patch_strategy: server_side
      filter_predicate: "FROM c WHERE c.status = 'active'"
      patch_operations:
        - op: set
          path: /tier
          value: "gold"
        - op: add
          path: /tags/-
          value: "vip"
        - op: replace
          path: /status
          value: "verified"
        - op: increment
          path: /visits
          value: 3
        - op: remove
          path: /obsolete
    validate:
      - response.status == 200
      - response.body.item.tier == "gold"
      - response.body.item.status == "verified"
      - response.body.item.visits == 8

  - name: batch_commit
    protocol: cosmos
    cosmos:
      operation: transactional_batch
      partition_key: "ops-pk"
      batch_operations:
        - op: create
          item: {{ id: "batch-1", pk: "ops-pk", val: 10 }}
        - op: upsert
          item: {{ id: "batch-2", pk: "ops-pk", val: 20 }}
        - op: read
          id: "batch-1"
        - op: delete
          id: "batch-2"
    validate:
      - response.status == 200
      - response.body.rows_affected == 4

  - name: cross_partition_query
    protocol: cosmos
    cosmos:
      operation: query_items
      cross_partition: true
      query: "SELECT c.id FROM c WHERE c.pk = @p1 OR c.pk = @p2"
      parameters:
        "@p1": "ops-pk"
        "@p2": "fixture-batch"
      max_item_count: 2
    validate:
      - response.status == 200
      - response.body.row_count >= 1
      - response.body.row_count <= 5

  - name: delete_ops_1
    protocol: cosmos
    cosmos:
      operation: delete_item
      id: "ops-1"
      partition_key: "ops-pk"
    validate:
      - response.status == 204
"#
            );
            let (state, results) = run_plan(&crud_yaml, Arc::clone(&registry)).await;
            assert_all_ok("full_variations", &state, &results);
            println!("[OK] 4. Upsert/Replace(If-Match)/Patch(filter)/TransactionalBatch/CrossPartitionPage/Delete");

            // Negative business error checks: 409 duplicate create, 412 stale ETag replace, 404 read deleted, max_rows cap
            let neg_checks = [
                (
                    "dup_create_409",
                    format!(
                        r#"
test: cosmos.live.dup409
config: {{ mock_strategy: disabled, connection: live_cosmos, cosmos: {{ allow_emulator_tls: {emu_flag} }} }}
scenario:
  - name: dup
    protocol: cosmos
    cosmos: {{ operation: create_item, partition_key: "fixture-batch", item: {{ id: "00123", pk: "fixture-batch" }} }}
"#
                    ),
                    "409",
                    "business",
                ),
                (
                    "stale_etag_412",
                    format!(
                        r#"
test: cosmos.live.etag412
config: {{ mock_strategy: disabled, connection: live_cosmos, cosmos: {{ allow_emulator_tls: {emu_flag} }} }}
scenario:
  - name: stale
    protocol: cosmos
    cosmos: {{ operation: replace_item, id: "00123", partition_key: "fixture-batch", if_match: "\"stale-etag\"", item: {{ id: "00123", pk: "fixture-batch" }} }}
"#
                    ),
                    "412",
                    "business",
                ),
                (
                    "read_deleted_404",
                    format!(
                        r#"
test: cosmos.live.read404
config: {{ mock_strategy: disabled, connection: live_cosmos, cosmos: {{ allow_emulator_tls: {emu_flag} }} }}
scenario:
  - name: missing
    protocol: cosmos
    cosmos: {{ operation: read_item, id: "ops-1", partition_key: "ops-pk" }}
"#
                    ),
                    "404",
                    "business",
                ),
                (
                    "batch_rollback_409",
                    format!(
                        r#"
test: cosmos.live.batch409
config: {{ mock_strategy: disabled, connection: live_cosmos, cosmos: {{ allow_emulator_tls: {emu_flag} }} }}
scenario:
  - name: bad_batch
    protocol: cosmos
    cosmos:
      operation: transactional_batch
      partition_key: "ops-pk"
      batch_operations:
        - op: create
          item: {{ id: "rollback-temp", pk: "ops-pk" }}
        - op: create
          item: {{ id: "batch-1", pk: "ops-pk" }}
"#
                    ),
                    "409",
                    "business",
                ),
                (
                    "max_rows_cap",
                    format!(
                        r#"
test: cosmos.live.max_rows
config: {{ mock_strategy: disabled, connection: live_cosmos, cosmos: {{ allow_emulator_tls: {emu_flag} }} }}
scenario:
  - name: cap
    protocol: cosmos
    cosmos: {{ operation: query_items, partition_key: "fixture-batch", query: "SELECT * FROM c", max_rows: 1 }}
"#
                    ),
                    "max_rows",
                    "business",
                ),
            ];
            for (name, yaml, expected_substr, expected_class) in neg_checks {
                let (_s, res) = run_plan(&yaml, Arc::clone(&registry)).await;
                match &res[0].status {
                    StepStatus::Failed(msg) => {
                        assert!(msg.contains(expected_substr), "{name}: expected '{expected_substr}', got: {msg}");
                        assert_eq!(res[0].failure_class.as_deref(), Some(expected_class), "{name}");
                    }
                    other => panic!("{name}: expected failure, got {other:?}"),
                }
            }
            // Confirm rollback-temp was NOT committed by the failed transactional batch
            let check_rollback = format!(
                r#"
test: cosmos.live.rollback_verify
config: {{ mock_strategy: disabled, connection: live_cosmos, cosmos: {{ allow_emulator_tls: {emu_flag} }} }}
scenario:
  - name: read_rolled_back
    protocol: cosmos
    cosmos: {{ operation: read_item, id: "rollback-temp", partition_key: "ops-pk" }}
"#
            );
            let (_s, res_rb) = run_plan(&check_rollback, Arc::clone(&registry)).await;
            assert!(
                matches!(&res_rb[0].status, StepStatus::Failed(m) if m.contains("404")),
                "expected rolled-back item to return 404, got {:?}",
                res_rb[0].status
            );
            println!("[OK] 5. Negative business checks (409, 412, 404, transactional batch rollback, max_rows)");

            // Optional Azure Entra ID check on live Azure evento1
            if test_entra {
                let entra_yaml = format!(
                    r#"
test: cosmos.live.entra
config:
  mock_strategy: disabled
scenario:
  - name: entra_query
    protocol: cosmos
    endpoint: '{env_ep}'
    auth_profile: cosmos_entra
    cosmos:
      database: '{db_name}'
      container: '{container_name}'
      operation: query_items
      query: "SELECT TOP 1 * FROM c"
"#
                );
                let (_s, res_e) = run_plan(&entra_yaml, Arc::clone(&registry)).await;
                match &res_e[0].status {
                    StepStatus::Success => println!("[OK] 6. Azure Entra ID (azure_cli) data-plane query succeeded ({env_region})"),
                    StepStatus::Failed(m) => println!("[INFO] 6. Azure Entra ID (azure_cli) returned (likely RBAC data-plane role needed): {m}"),
                    other => println!("[INFO] 6. Azure Entra ID status: {other:?}"),
                }
            }

            Ok(())
        }
    })
    .await
    .map_err(|e| format!("live test task panicked: {e}"))
    .and_then(|r| r);

    // Guaranteed cleanup: delete temporary test database regardless of outcome
    let cleanup = db.delete(None).await;
    if let Err(e) = &cleanup {
        eprintln!("WARNING: failed to delete temporary Cosmos DB '{db_name}': {e}");
    } else {
        println!("[CLEANUP] Deleted temporary Cosmos DB '{db_name}'");
    }

    outcome.expect("live Cosmos DB test failed");
    cleanup.expect("temporary Cosmos DB cleanup failed");
}
