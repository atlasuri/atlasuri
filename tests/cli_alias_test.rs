use std::path::Path;
use std::process::Command;

#[test]
fn both_cli_names_report_the_same_version_and_run_the_same_plan() {
    let plan = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("cookbook/recipes/01_http/07_http_offline_mocking.yaml");
    let mut versions = Vec::new();

    for binary in [env!("CARGO_BIN_EXE_atlasuri"), env!("CARGO_BIN_EXE_atl")] {
        let version = Command::new(binary).arg("--version").output().unwrap();
        assert!(version.status.success(), "{binary}");
        versions.push(String::from_utf8(version.stdout).unwrap());

        let run = Command::new(binary)
            .args(["run", "--plan"])
            .arg(&plan)
            .output()
            .unwrap();
        assert!(
            run.status.success(),
            "{binary}: {}\n{}",
            String::from_utf8_lossy(&run.stdout),
            String::from_utf8_lossy(&run.stderr)
        );
    }

    assert_eq!(
        versions[0],
        format!("atlasuri {}\n", env!("CARGO_PKG_VERSION"))
    );
    assert_eq!(versions[0], versions[1]);
}
