use atlasuri::dsl::schema_check::find_unknown_test_plan_keys;
use atlasuri::engine::compiler::validate_plan_full;
use atlasuri::profiles::ProfileRegistry;
use std::process::Command;
use tempfile::tempdir;

#[test]
fn schema_uses_serde_fields_and_preserves_nested_diagnostics() {
    let yaml = "test: schema\nconfig: {virtual_users: 1}\nscenario:\n  - name: parent\n    loop: {count: 1}\n    do:\n      - name: child\n        protocol: http\n        query_params: {q: value}\n        step_timeout: 1s\n        headres: {}\n";
    let errors = find_unknown_test_plan_keys(yaml).unwrap();
    assert_eq!(errors.len(), 2, "{errors:?}");
    assert_eq!(errors[0].suggestion.as_deref(), Some("timeout"));
    assert_eq!(errors[1].suggestion.as_deref(), Some("headers"));
    assert!(
        errors
            .iter()
            .all(|e| e.path.starts_with("scenario[0].do[0]."))
    );
}

#[test]
fn cli_and_shared_validation_report_the_same_errors_and_warnings() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("plan.yaml");
    let bin = env!("CARGO_BIN_EXE_atlasuri");
    for yaml in [
        "test: bad\nconfig: {virtual_user: 2}\nscenario:\n  - name: s\n    protocol: http\n",
        "test: missing\nconfig: {connection: missing}\nscenario:\n  - name: s\n    protocol: http\n",
        "test: planned\nconfig: {mode: realtime}\nscenario:\n  - name: s\n    protocol: http\n    runtime: python\n",
    ] {
        std::fs::write(&path, yaml).unwrap();
        let output = Command::new(bin)
            .env("RUST_LOG", "off")
            .args(["validate", "--plan", path.to_str().unwrap()])
            .output()
            .unwrap();
        let cli: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let common = validate_plan_full(yaml, None, &ProfileRegistry::empty(), None).unwrap();
        assert_eq!(cli, common);
    }
    let planned = validate_plan_full("test: planned\nconfig: {mode: realtime}\nscenario:\n  - name: s\n    protocol: http\n    runtime: python\n", None, &ProfileRegistry::empty(), None).unwrap();
    assert_eq!(planned["warnings"].as_array().unwrap().len(), 2);
    assert!(
        planned["warnings"]
            .as_array()
            .unwrap()
            .iter()
            .all(|w| w["code"] == "unimplemented_field")
    );
}

#[test]
fn invalid_startup_environment_fails_instead_of_defaulting() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("plan.yaml");
    std::fs::write(
        &path,
        "test: startup\nscenario:\n  - name: s\n    protocol: http\n",
    )
    .unwrap();
    for (key, value) in [
        ("ATLASURI_RETENTION_TTL", "invalid"),
        ("ATLASURI_RETENTION_MAX_RUNS", "-2"),
        ("ATLASURI_RETENTION_SWEEP_INTERVAL", "0s"),
        ("ATLASURI_LIVE_STATS_INTERVAL", "2m"),
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_atlasuri"))
            .env("RUST_LOG", "off")
            .env(key, value)
            .args(["run", "--plan", path.to_str().unwrap()])
            .output()
            .unwrap();
        assert!(!output.status.success(), "{key} was accepted");
        assert!(String::from_utf8_lossy(&output.stderr).contains(key));
    }
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStringExt;
        let output = Command::new(env!("CARGO_BIN_EXE_atlasuri"))
            .env("RUST_LOG", "off")
            .env(
                "ATLASURI_RETENTION_TTL",
                std::ffi::OsString::from_vec(vec![0xff]),
            )
            .args(["run", "--plan", path.to_str().unwrap()])
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains("ATLASURI_RETENTION_TTL"));
    }
}

#[test]
fn planned_fields_warn_in_nested_steps_and_config() {
    let yaml = r#"
test: planned.nested
base: base.yaml
extends: base
functions:
  - {name: f, language: rust, source: f.rs}
config: {mode: replay, source: traffic.log, speed: 2, cron: "* * * * *"}
scenario:
  - name: loop
    loop: {count: 1}
    do:
      - name: nested
        protocol: http
        runtime: python
        transform:
          - {input: value, function: f, output_to: result}
"#;
    let result = validate_plan_full(yaml, None, &ProfileRegistry::empty(), None).unwrap();
    assert_eq!(result["valid"], true, "{result}");
    let warnings = result["warnings"].as_array().unwrap();
    assert_eq!(warnings.len(), 9, "{result}");
    assert_eq!(warnings.iter().filter(|w| w["step"] == "nested").count(), 2);
    assert!(warnings.iter().all(|w| w["code"] == "unimplemented_field"));
}
