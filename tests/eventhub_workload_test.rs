use std::process::Command;
#[test]
fn workload_identity_missing_projected_file_fails_before_kafka_send() {
    let dir = tempfile::tempdir().unwrap();
    let plan = dir.path().join("plan.yaml");
    let profiles = dir.path().join("profiles.yaml");
    std::fs::write(
        &plan,
        r#"test: workload.identity
config: {mock_strategy: disabled, timeout: 5s}
scenario:
  - name: publish
    protocol: eventhub
    connection: eventhub
    topic: events
    message: {hello: world}
"#,
    )
    .unwrap();
    std::fs::write(
        &profiles,
        r#"environments:
  default:
    connections:
      eventhub:
        protocol: eventhub
        namespace: example
        azure_entra:
          credential: workload_identity
"#,
    )
    .unwrap();
    let missing = dir.path().join("missing-secret-token");
    let output = Command::new(env!("CARGO_BIN_EXE_atlasuri"))
        .args(["run", "--plan"])
        .arg(&plan)
        .arg("--profiles")
        .arg(&profiles)
        .args(["--format", "json"])
        .env("AZURE_CLIENT_ID", "test-client")
        .env("AZURE_TENANT_ID", "test-tenant")
        .env("AZURE_FEDERATED_TOKEN_FILE", &missing)
        .output()
        .unwrap();
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!output.status.success(), "{text}");
    assert!(
        text.contains("workload identity configuration or federated token file is invalid"),
        "{text}"
    );
    assert!(!text.contains("missing-secret-token"), "token path leaked");
}
