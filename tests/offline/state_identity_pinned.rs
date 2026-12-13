//! The persisted identity of a SQLite state is pinned to what a real two-run cycle of main wrote (ADR-0044 step 2): its schema, the rows it keyed, what the binary reads back from them, and the keys the config derives.

use std::path::{Path, PathBuf};
use std::process::Command;

const RIVET_BIN: &str = env!("CARGO_BIN_EXE_rivet");

const REBLESS: &str = "a deliberate change re-blesses with `cargo build && python3 -m dev.pytools.state_identity bless --source-url postgresql://USER:PASS@127.0.0.1:5432/rivet_state_identity` (a PostgreSQL 16 with wal_level=logical) and says why in the PR";

/// A file of the fixture directory.
fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/state_identity")
        .join(name)
}

/// The stdout of one `state_identity` subcommand, which holds the canonical form.
fn identity(args: &[&str]) -> String {
    let out = Command::new("python3")
        .args(["-m", "dev.pytools.state_identity"])
        .args(args)
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .expect("python3 is a prerequisite of every gate script in this repo");
    assert!(
        out.status.success(),
        "state_identity {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

/// A directory holding the cycle's config as `rivet.yaml` and the empty state the binary creates beside it.
fn fresh() -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().canonicalize().unwrap().join("rivet.yaml");
    std::fs::copy(fixture("cycle.yaml"), &config).unwrap();
    let out = Command::new(RIVET_BIN)
        .args(["state", "show", "-c", "rivet.yaml"])
        .current_dir(config.parent().unwrap())
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "rivet state show on an empty directory: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    (dir, config)
}

/// [`fresh`], with the rows the cycle wrote inserted into the state.
fn loaded() -> (tempfile::TempDir, PathBuf) {
    let (dir, config) = fresh();
    let at = config.parent().unwrap();
    identity(&[
        "load",
        &at.join(".rivet_state.db").display().to_string(),
        &at.display().to_string(),
    ]);
    (dir, config)
}

/// Every distinct value of `column` in `table` of the state beside `config`.
fn cells(config: &Path, table: &str, column: &str) -> Vec<String> {
    let db = rusqlite::Connection::open(config.with_file_name(".rivet_state.db")).unwrap();
    let mut stmt = db
        .prepare(&format!("SELECT DISTINCT {column} FROM {table} ORDER BY 1"))
        .unwrap();
    stmt.query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

#[test]
fn a_fresh_state_has_the_schema_a_real_cycle_wrote() {
    let (_dir, config) = fresh();
    let have = identity(&[
        "schema",
        &config
            .with_file_name(".rivet_state.db")
            .display()
            .to_string(),
    ]);
    let want = std::fs::read_to_string(fixture("schema.txt")).unwrap();
    assert!(
        have == want,
        "the state schema differs from the one a real cycle on main wrote; {REBLESS}\n--- have\n{have}"
    );
}

#[test]
fn the_binary_reads_the_rows_a_real_cycle_wrote_as_main_read_them() {
    let (_dir, config) = loaded();
    let have = identity(&["reads", RIVET_BIN, &config.display().to_string()]);
    let want = std::fs::read_to_string(fixture("reads.txt")).unwrap();
    assert!(
        have == want,
        "`rivet state` reads the rows a real cycle on main wrote differently; {REBLESS}\n--- have\n{have}"
    );
}

#[test]
fn the_keys_the_config_derives_are_the_keys_a_real_cycle_wrote() {
    let (_dir, config) = loaded();
    let cfg = rivet::config::Config::load(&config.display().to_string()).unwrap();
    let source = vec![cfg.source.state_key()];
    for (table, column) in [
        ("run_status", "source"),
        ("export_state", "prefix"),
        ("export_load_spec", "source"),
        ("chunk_run", "source"),
    ] {
        assert_eq!(
            cells(&config, table, column),
            source,
            "{table}.{column} holds the source key a real cycle on main wrote; this build derives another from cycle.yaml"
        );
    }
    let db = rusqlite::Connection::open(config.with_file_name(".rivet_state.db")).unwrap();
    let mut checked = 0;
    for export in cfg.exports.iter().filter(|e| e.partition_by.is_none()) {
        let prefixes: Vec<String> = db
            .prepare("SELECT DISTINCT prefix FROM run_status WHERE export_name = ?1")
            .unwrap()
            .query_map([&export.name], |r| r.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(
            prefixes,
            vec![export.destination.uri()],
            "run_status.prefix of {} holds the destination a real cycle on main wrote; this build derives another from cycle.yaml",
            export.name
        );
        checked += 1;
    }
    assert_eq!(checked, 4, "cycle.yaml has four unpartitioned exports");
}
