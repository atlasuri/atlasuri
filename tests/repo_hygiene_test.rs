use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

/// Maximum line count allowed for any new `src/**/*.rs` file.
const MAX_NEW_FILE_LINES: usize = 1_000;

/// Grandfathered legacy files currently exceeding `MAX_NEW_FILE_LINES`.
///
/// This list is a **ratchet**: caps may only decrease (or entries be removed once split).
/// Do not raise these numbers or add new entries when implementing new features—extract a
/// sibling submodule instead.
const LEGACY_FILE_CAPS: &[(&str, usize)] = &[
    ("src/engine/worker.rs", 4743),
    ("src/engine/compiler.rs", 3219),
    ("src/mcp/server.rs", 3011),
    ("src/dsl/tests.rs", 2892),
    ("src/cluster/manager_grpc.rs", 2505),
    ("src/metrics/compare.rs", 2394),
    ("src/dsl/dsl_parser.rs", 2340),
    ("src/admin/api.rs", 2274),
    ("src/engine/data_source.rs", 2269),
    ("src/engine/manager.rs", 2082),
    ("src/engine/ldap.rs", 1889),
    ("src/profiles/models.rs", 1771),
    ("src/engine/solr.rs", 1759),
    ("src/engine/cosmos.rs", 1706),
    ("src/engine/arrow_flight.rs", 1704),
    ("src/cluster/worker_agent.rs", 1702),
    ("src/profiles/store.rs", 1689),
    ("src/engine/context.rs", 1474),
    ("src/engine/pool.rs", 1393),
    ("src/admin/metrics.rs", 1377),
    ("src/testcases/store.rs", 1364),
    ("src/admin/server.rs", 1345),
    ("src/main.rs", 1305),
    ("src/engine/mapped_data_source.rs", 1297),
    ("src/engine/validate_expr.rs", 1294),
    ("src/engine/elias_fano.rs", 1265),
    ("src/engine/protocol.rs", 1185),
    ("src/metrics/collector.rs", 1176),
    ("src/engine/storage/sql_store/shards.rs", 1170),
    ("src/profiles/mod.rs", 1152),
    ("src/engine/feed_store.rs", 1147),
    ("src/cluster/coordinator.rs", 1134),
    ("src/cli/testcases.rs", 1077),
    ("src/engine/storage/sql_store/runs.rs", 1066),
    ("src/mcp/data_sources.rs", 1045),
    ("src/dsl/schema_check.rs", 1008),
];

fn collect_rs_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let entries = fs::read_dir(dir).expect("failed to read src directory");
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            collect_rs_files(&path, out);
        } else if path.extension().and_then(|e| e.to_str()) == Some("rs") {
            out.push(path);
        }
    }
}

#[test]
fn src_rs_files_respect_line_count_ratchet() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let caps: BTreeMap<&str, usize> = LEGACY_FILE_CAPS.iter().copied().collect();

    let mut files = Vec::new();
    collect_rs_files(&root.join("src"), &mut files);
    files.sort();

    let mut violations = Vec::new();
    for path in files {
        let rel = path
            .strip_prefix(root)
            .expect("path must be inside repo root")
            .to_string_lossy()
            .replace('\\', "/");
        let content = fs::read_to_string(&path).expect("failed to read rust source file");
        let lines = content.lines().count();
        let cap = caps.get(rel.as_str()).copied().unwrap_or(MAX_NEW_FILE_LINES);
        if lines > cap {
            violations.push(format!("{rel}: {lines} lines (cap {cap})"));
        }
    }

    assert!(
        violations.is_empty(),
        "File size ratchet violated. Extract a cohesive sibling submodule instead of appending:\n{}",
        violations.join("\n")
    );
}
