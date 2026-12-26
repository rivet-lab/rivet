//! The live ClickHouse endpoint, user and password come from `tests/common/env.rs` alone, so one cell can run against its own server.

use std::path::{Path, PathBuf};

const ENDPOINT_SPELLINGS: &[&str] = &["127.0.0.1:8123", "localhost:8123", "clickhouse:8123"];

fn rs_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            rs_files(&path, out);
        } else if path.extension().is_some_and(|e| e == "rs") {
            out.push(path);
        }
    }
}

#[test]
fn no_live_file_spells_the_shared_clickhouse_endpoint_but_the_env_seam() {
    let tests = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests");
    let mut files = Vec::new();
    for sub in ["live", "common", "type_roundtrip"] {
        rs_files(&tests.join(sub), &mut files);
    }
    let seam = tests.join("common").join("env.rs");
    let mut hits = Vec::new();
    for file in files.iter().filter(|f| **f != seam) {
        let text = std::fs::read_to_string(file).unwrap();
        for (n, line) in text.lines().enumerate() {
            if line.trim_start().starts_with("//") {
                continue;
            }
            if ENDPOINT_SPELLINGS.iter().any(|s| line.contains(s)) {
                hits.push(format!("{}:{}: {}", file.display(), n + 1, line.trim()));
            }
        }
    }
    assert_eq!(
        hits,
        Vec::<String>::new(),
        "a live file pins the shared ClickHouse endpoint; read `clickhouse_http_addr()` or `CLICKHOUSE_HTTP_URL` from tests/common/env.rs"
    );
}

#[test]
fn the_env_seam_reads_the_clickhouse_endpoint_user_and_password_from_the_environment() {
    let entry = crate::stand::stand().entry("clickhouse").expect("entry");
    assert_eq!(entry.url_env.as_deref(), Some("RIVET_TEST_CLICKHOUSE_URL"));
    let seam = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/common/env.rs");
    let text = std::fs::read_to_string(seam).unwrap();
    for var in [
        "RIVET_TEST_CLICKHOUSE_USER",
        "RIVET_TEST_CLICKHOUSE_PASSWORD",
    ] {
        assert!(
            text.contains(&format!("StandSetting::new(\"{var}\"")),
            "{var} is not read through StandSetting in tests/common/env.rs"
        );
    }
}
