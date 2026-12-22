use atlasuri::dsl::dsl_parser::TestPlan;
use atlasuri::engine::compiler::{Compiler, validate_profile_references};
use atlasuri::engine::data_source::{
    OnExhausted, effective_exhaustion_policy, validate_data_sources,
};
use atlasuri::profiles::{
    ConnectionProfile, ConnectionProtocol, FileProfileLoader, ProfileRegistry,
};
use std::sync::Arc;

#[test]
fn postgres_source_uses_database_validation_and_exhaustion_rules() {
    for source in ["database", "postgres", "Postgres"] {
        let yaml = format!(
            r#"
test: alias.postgres
config:
  iterations: until_eof
data_sources:
  - name: records
    source: {source}
    connection: analytics
    query: SELECT 1
scenario:
  - name: ping
    protocol: script
    script: 'context.done = "yes";'
"#
        );
        let plan = TestPlan::from_yaml_str(&yaml).unwrap();
        let sources = plan.data_sources.as_ref().unwrap();
        validate_data_sources(sources).unwrap();
        let mut missing_connection = sources[0].clone();
        missing_connection.connection = None;
        let error = validate_data_sources(&[missing_connection])
            .unwrap_err()
            .to_string();
        assert!(error.contains("requires 'connection'"), "{error}");
        let mut missing_query = sources[0].clone();
        missing_query.query = None;
        let error = validate_data_sources(&[missing_query])
            .unwrap_err()
            .to_string();
        assert!(error.contains("requires 'query'"), "{error}");
        let (max_uses, exhaustion) = effective_exhaustion_policy(&sources[0], false, true).unwrap();
        assert_eq!(max_uses, Some(1));
        assert_eq!(exhaustion, OnExhausted::StopVu);
        let execution = Compiler::compile(&plan).unwrap();

        let yaml = r#"
environments:
  default:
    connections:
      analytics:
        protocol: postgres
        url: postgres://localhost/db
      invalid:
        protocol: http
        base_url: http://localhost
"#;
        let overlay = FileProfileLoader::from_yaml_str(yaml).unwrap();
        let registry = ProfileRegistry::new(None, Some(Arc::new(overlay)));
        validate_profile_references(&execution, &registry).unwrap();

        let invalid_yaml = serde_yaml::to_string(&plan)
            .unwrap()
            .replace("connection: analytics", "connection: invalid");
        let invalid = TestPlan::from_yaml_str(&invalid_yaml).unwrap();
        let error = validate_profile_references(&Compiler::compile(&invalid).unwrap(), &registry)
            .unwrap_err()
            .to_string();
        assert!(error.contains("expected 'postgres'"), "{error}");
    }
}

#[test]
fn https_connection_alias_uses_http_profile_validation_and_serialization() {
    let connection: ConnectionProfile = serde_json::from_value(serde_json::json!({
        "protocol": "https",
        "base_url": "https://api.example.test"
    }))
    .unwrap();
    assert_eq!(connection.protocol, ConnectionProtocol::Http);
    connection.validate().unwrap();
    assert_eq!(
        serde_json::to_value(&connection).unwrap()["protocol"],
        "http"
    );
    let bad: ConnectionProfile = serde_json::from_value(serde_json::json!({
        "protocol": "https"
    }))
    .unwrap();
    assert!(bad.validate().is_err());
    assert!(
        serde_json::from_value::<ConnectionProfile>(serde_json::json!({
            "protocol": "htps", "base_url": "https://api.example.test"
        }))
        .is_err()
    );
}

#[tokio::test]
#[ignore = "requires ATLASURI_TEST_POSTGRES_URL for a live PostgreSQL server"]
async fn postgres_source_reads_live_rows_with_both_connection_forms() {
    use atlasuri::engine::config::StorageConfig;
    use atlasuri::engine::manager::RunManager;
    use atlasuri::engine::state::{RunState, StepResult, StepStatus};
    use atlasuri::engine::storage::SqlStore;

    let url = std::env::var("ATLASURI_TEST_POSTGRES_URL").unwrap();
    let profile_yaml = format!(
        "environments:\n  default:\n    connections:\n      analytics:\n        protocol: postgres\n        url: '{url}'\n"
    );
    let overlay = FileProfileLoader::from_yaml_str(&profile_yaml).unwrap();
    let registry = Arc::new(ProfileRegistry::new(None, Some(Arc::new(overlay))));

    for source in ["database", "postgres"] {
        for connection in [url.as_str(), "analytics"] {
            let yaml = format!(
                r#"
test: alias.live_postgres
config:
  iterations: until_eof
  mock_strategy: required
  trace_mode: full
data_sources:
  - name: records
    source: {source}
    connection: "{connection}"
    query: "SELECT 7 AS id"
scenario:
  - name: check
    protocol: script
    script: |
      if as_int(typed["records.id"]) != 7 {{
        throw "Wrong seeded value";
      }}
"#
            );
            let plan = TestPlan::from_yaml_str(&yaml).unwrap();
            let execution = Compiler::compile(&plan).unwrap();
            validate_profile_references(&execution, &registry).unwrap();
            let id = execution.run_id.clone();
            let tmp = tempfile::tempdir().unwrap();
            let store = Arc::new(
                SqlStore::new(&StorageConfig {
                    data_dir: tmp.path().to_path_buf(),
                    ..Default::default()
                })
                .unwrap(),
            );
            store
                .store_run(&id, &serde_json::to_string(&execution).unwrap())
                .unwrap();
            RunManager::new(execution, Arc::clone(&store))
                .with_profiles(Arc::clone(&registry))
                .execute()
                .await
                .unwrap();
            let state: RunState =
                serde_json::from_str(&store.get_run_state(&id).unwrap().unwrap()).unwrap();
            assert_eq!(state, RunState::Completed, "{source} {connection}");
            let results: Vec<StepResult> = store
                .get_run_results(&id)
                .unwrap()
                .iter()
                .map(|value| serde_json::from_str(value).unwrap())
                .collect();
            assert_eq!(results.len(), 1);
            assert_eq!(results[0].status, StepStatus::Success);
        }
    }
}
