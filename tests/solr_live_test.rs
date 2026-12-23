//! Live Podman Apache Solr & 2-Node SolrCloud + ZooKeeper integration test suite (#69).
//!
//! Gated behind environment variables so default offline `cargo test` stays green:
//! - Standalone: `ATLASURI_SOLR_URL` (e.g. `http://127.0.0.1:8983/solr`) and optional
//!   `ATLASURI_SOLR_COLLECTION` (default `atlasuri_test`).
//! - SolrCloud failover: `ATLASURI_SOLR_CLOUD_URL1`, `ATLASURI_SOLR_CLOUD_URL2`, optional
//!   `ATLASURI_SOLR_CLOUD_COLLECTION` (default `atlasuri_cloud`), and optional
//!   `ATLASURI_SOLR_NODE1_CONTAINER` to kill node1 mid-test and assert live failover.

use atlasuri::engine::compiler::prepare_execution_plan;
use atlasuri::engine::config::StorageConfig;
use atlasuri::engine::manager::RunManager;
use atlasuri::engine::probe::validate_plan;
use atlasuri::engine::state::{RunState, StepResult, StepStatus};
use atlasuri::engine::storage::sql_store::SqlStore;
use atlasuri::profiles::{FileProfileLoader, ProfileRegistry};
use std::process::Command;
use std::sync::Arc;
use tempfile::TempDir;

async fn run_live(yaml: &str, registry: Arc<ProfileRegistry>) -> (RunState, Vec<StepResult>) {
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
        .expect("live plan should compile");
    let run_id = plan.run_id.clone();
    store
        .store_run(&run_id, &serde_json::to_string(&plan).unwrap())
        .unwrap();
    RunManager::new(plan, Arc::clone(&store))
        .with_profiles(registry)
        .with_resolved_variables(Arc::new(vars))
        .execute()
        .await
        .expect("live run should execute");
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
async fn solr_live_standalone_end_to_end() {
    let Ok(base_url) = std::env::var("ATLASURI_SOLR_URL") else {
        eprintln!("skipping solr_live_standalone_end_to_end (ATLASURI_SOLR_URL not set)");
        return;
    };
    let collection =
        std::env::var("ATLASURI_SOLR_COLLECTION").unwrap_or_else(|_| "atlasuri_test".to_string());

    let registry = Arc::new(ProfileRegistry::new(
        None,
        Some(Arc::new(
            FileProfileLoader::from_yaml_str(&format!(
                r#"
environments:
  default:
    connections:
      solr_live:
        protocol: solr
        base_url: "{base_url}"
        collection: "{collection}"
"#
            ))
            .unwrap(),
        )),
    ));

    // 1. Live --probe
    let probe_yaml = r#"
test: solr.live.probe
config:
  mock_strategy: disabled
scenario:
  - name: ping
    protocol: solr
    connection: solr_live
    solr:
      operation: ping
"#;
    let probe = validate_plan(probe_yaml, None, &registry, None, true, Some("10s")).await;
    assert_eq!(probe["valid"], true, "standalone probe failed: {probe}");

    // 2. Clean collection, load tests/fixtures/solr_input_data.json, assert leading-zero & Unicode
    let seed_yaml = r#"
test: solr.live.seed_from_file
config:
  virtual_users: 1
  iterations: until_eof
  trace_mode: full
  mock_strategy: disabled
data_sources:
  - name: seed
    source: json
    path: tests/fixtures/solr_input_data.json
    sampling: sequential
scenario:
  - name: index_doc
    protocol: solr
    connection: solr_live
    solr:
      operation: update
      commit: true
      doc:
        id: "${$seed.id}"
        sku: "${$seed.sku}"
        title: "${$seed.title}"
        category: "${$seed.category}"
        price: "${$seed.price}"
        stock: "${$seed.stock}"
    validate:
      - response.status == 200
"#;
    let (state, results) = run_live(seed_yaml, Arc::clone(&registry)).await;
    assert_eq!(state, RunState::Completed);
    assert_eq!(results.len(), 3);
    assert!(
        results.iter().all(|r| r.status == StepStatus::Success),
        "{results:?}"
    );

    // 3. Query, verify leading-zero string "00123" and Unicode "café-日本語", facets, atomic update, XML, delete
    let verify_yaml = r#"
test: solr.live.verify_ops
config:
  virtual_users: 1
  iterations: 1
  trace_mode: full
  mock_strategy: disabled
scenario:
  - name: verify_unicode_and_facets
    protocol: solr
    connection: solr_live
    solr:
      operation: select
      q: "id:solr-001"
      fl: ["id", "sku", "title", "category", "price", "stock"]
      facet: true
      facet_fields: ["category"]
      json_facet:
        count_all: "unique(category)"
    validate:
      - response.status == 200
      - response.body.num_found == 1
      - response.body.rows[0].sku == "00123"
      - response.body.rows[0].title == "Espresso Machine café-日本語"

  - name: atomic_inc_and_set
    protocol: solr
    connection: solr_live
    solr:
      operation: atomic_update
      id: "solr-001"
      commit: true
      set:
        category: "appliances"
      inc:
        stock: 6
    validate:
      - response.status == 200

  - name: verify_atomic_result
    protocol: solr
    connection: solr_live
    solr:
      operation: select
      q: "id:solr-001"
    validate:
      - response.status == 200
      - response.body.rows[0].category == "appliances"
      - response.body.rows[0].stock == 20

  - name: xml_insert
    protocol: solr
    connection: solr_live
    solr:
      operation: update
      format: xml
      commit: true
      xml: "<add><doc><field name='id'>solr-xml-1</field><field name='sku'>00999</field><field name='title'>XML Doc</field><field name='category'>xml</field><field name='stock'>3</field></doc></add>"
    validate:
      - response.status == 200

  - name: delete_xml_doc
    protocol: solr
    connection: solr_live
    solr:
      operation: delete_by_id
      id: "solr-xml-1"
      commit: true
    validate:
      - response.status == 200

  - name: bad_query_400
    protocol: solr
    connection: solr_live
    expected_status: [400]
    solr:
      operation: select
      q: "id:[invalid TO"
    validate:
      - response.status == 400
"#;
    let (state, results) = run_live(verify_yaml, Arc::clone(&registry)).await;
    assert_eq!(state, RunState::Completed);
    for r in &results {
        assert_eq!(r.status, StepStatus::Success, "step failed: {:?}", r);
    }

    // 4. Streaming source: solr cursorMark read
    let stream_yaml = format!(
        r#"
test: solr.live.stream
config:
  virtual_users: 1
  iterations: until_eof
  trace_mode: full
  mock_strategy: disabled
data_sources:
  - name: solr_rows
    source: solr
    connection: solr_live
    collection: "{collection}"
    query: "*:*"
    sort: "id asc"
    page_size: 2
    sampling: sequential
scenario:
  - name: read_row
    protocol: script
    script: |
      context.row_id = context["solr_rows.id"];
      context.row_sku = context["solr_rows.sku"];
    validate:
      - context.row_id != ""
"#
    );
    let (state, results) = run_live(&stream_yaml, Arc::clone(&registry)).await;
    assert_eq!(state, RunState::Completed);
    assert_eq!(results.len(), 3, "expected 3 docs streamed via cursorMark");

    // 5. 3x3 multi-VU faker random inserts + cleanup
    let faker_yaml = r#"
test: solr.live.faker
config:
  virtual_users: 3
  iterations: 3
  trace_mode: full
  mock_strategy: disabled
data_sources:
  - name: fake_items
    generator: faker
    fields:
      id: "faker-${$faker.uuid()}"
      sku: "00${$random.int(100,999)}"
      title: "${$faker.name()}"
      price: "${$random.int(10,500)}"
      stock: "${$random.int(1,50)}"
scenario:
  - name: insert_random
    protocol: solr
    connection: solr_live
    solr:
      operation: update
      soft_commit: true
      doc:
        id: "${$fake_items.id}"
        sku: "${$fake_items.sku}"
        title: "${$fake_items.title}"
        category: "faker"
        stock: "${$fake_items.stock}"
    validate:
      - response.status == 200
"#;
    let (state, results) = run_live(faker_yaml, Arc::clone(&registry)).await;
    assert_eq!(state, RunState::Completed);
    assert_eq!(results.len(), 9);
    assert!(results.iter().all(|r| r.status == StepStatus::Success));

    let cleanup_yaml = r#"
test: solr.live.cleanup
config:
  virtual_users: 1
  iterations: 1
  mock_strategy: disabled
scenario:
  - name: commit_all
    protocol: solr
    connection: solr_live
    solr:
      operation: commit
  - name: verify_faker_count
    protocol: solr
    connection: solr_live
    solr:
      operation: select
      q: "category:faker"
    validate:
      - response.status == 200
      - response.body.num_found == 9
  - name: delete_faker
    protocol: solr
    connection: solr_live
    solr:
      operation: delete_by_query
      delete_query: "category:faker"
      commit: true
    validate:
      - response.status == 200
"#;
    let (state, results) = run_live(cleanup_yaml, Arc::clone(&registry)).await;
    assert_eq!(state, RunState::Completed);
    assert!(results.iter().all(|r| r.status == StepStatus::Success));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn solr_live_solrcloud_failover() {
    let (Ok(url1), Ok(url2)) = (
        std::env::var("ATLASURI_SOLR_CLOUD_URL1"),
        std::env::var("ATLASURI_SOLR_CLOUD_URL2"),
    ) else {
        eprintln!("skipping solr_live_solrcloud_failover (cloud URLs not set)");
        return;
    };
    let collection = std::env::var("ATLASURI_SOLR_CLOUD_COLLECTION")
        .unwrap_or_else(|_| "atlasuri_cloud".to_string());

    let registry = Arc::new(ProfileRegistry::new(
        None,
        Some(Arc::new(
            FileProfileLoader::from_yaml_str(&format!(
                r#"
environments:
  default:
    connections:
      solr_cloud:
        protocol: solrcloud
        endpoints:
          - "{url1}"
          - "{url2}"
        collection: "{collection}"
"#
            ))
            .unwrap(),
        )),
    ));

    // Initial write & read across both healthy nodes
    let init_yaml = r#"
test: solr.cloud.init
config:
  virtual_users: 1
  iterations: 1
  trace_mode: full
  mock_strategy: disabled
scenario:
  - name: ping_cloud
    protocol: solr
    connection: solr_cloud
    solr:
      operation: ping
    validate:
      - response.status == 200
  - name: index_cloud_doc
    protocol: solr
    connection: solr_cloud
    solr:
      operation: update
      commit: true
      doc:
        id: "cloud-001"
        sku: "00123"
        title: "Cloud Replica Doc café-日本語"
    validate:
      - response.status == 200
  - name: read_cloud_doc
    protocol: solr
    connection: solr_cloud
    solr:
      operation: select
      q: "id:cloud-001"
    validate:
      - response.status == 200
      - response.body.num_found == 1
"#;
    let (state, results) = run_live(init_yaml, Arc::clone(&registry)).await;
    assert_eq!(state, RunState::Completed);
    assert!(
        results.iter().all(|r| r.status == StepStatus::Success),
        "{results:?}"
    );

    // Kill node1 if container name provided and prove live failover to node2!
    if let Ok(container) = std::env::var("ATLASURI_SOLR_NODE1_CONTAINER") {
        let stop_out = Command::new("podman")
            .args(["stop", "-t", "2", &container])
            .output()
            .expect("podman stop node1");
        assert!(
            stop_out.status.success(),
            "failed to stop {container}: {:?}",
            stop_out
        );

        let failover_yaml = r#"
test: solr.cloud.failover
config:
  virtual_users: 1
  iterations: 3
  trace_mode: full
  mock_strategy: disabled
  solr:
    unhealthy_cooldown_ms: 10000
scenario:
  - name: read_after_node1_down
    protocol: solr
    connection: solr_cloud
    solr:
      operation: select
      q: "id:cloud-001"
    validate:
      - response.status == 200
      - response.body.num_found == 1
  - name: write_after_node1_down
    protocol: solr
    connection: solr_cloud
    solr:
      operation: update
      commit: true
      doc:
        id: "cloud-failover-doc"
        title: "Written while node1 stopped"
    validate:
      - response.status == 200
"#;
        let (state, results) = run_live(failover_yaml, Arc::clone(&registry)).await;
        assert_eq!(state, RunState::Completed);
        assert_eq!(results.len(), 6);
        assert!(
            results.iter().all(|r| r.status == StepStatus::Success),
            "failover steps failed: {results:?}"
        );
    }
}
