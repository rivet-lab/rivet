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

/// Every distinct non-null value of `column` in `table` of the state beside `config`, only in the rows of `export` when one is named.
fn cells(config: &Path, table: &str, column: &str, export: Option<&str>) -> Vec<String> {
    let db = rusqlite::Connection::open(config.with_file_name(".rivet_state.db")).unwrap();
    let filter = if export.is_some() {
        "AND export_name = ?1"
    } else {
        ""
    };
    let sql = format!(
        "SELECT DISTINCT {column} FROM {table} WHERE {column} IS NOT NULL {filter} ORDER BY 1"
    );
    let mut stmt = db.prepare(&sql).unwrap();
    let params: Vec<&str> = export.into_iter().collect();
    stmt.query_map(rusqlite::params_from_iter(params), |r| {
        r.get::<_, String>(0)
    })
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
    let keys = std::fs::read_to_string(fixture("keys.txt")).unwrap();
    let mut checked = 0;
    for line in keys.lines() {
        let [kind, at, export] = line.split_whitespace().collect::<Vec<_>>()[..] else {
            panic!("keys.txt: `{line}` is not `kind table.column export`")
        };
        let (table, column) = at.split_once('.').unwrap();
        let declared = cfg.exports.iter().find(|e| e.name == export);
        let want = match (kind, declared) {
            ("source", _) => cfg.source.state_key(),
            ("uri", Some(e)) => e.destination.uri(),
            ("store", Some(e)) => e.destination.state_key(),
            ("uri" | "store", None) => continue,
            _ => panic!("keys.txt: `{line}` names no kind this test derives"),
        };
        assert_eq!(
            cells(&config, table, column, (export != "*").then_some(export)),
            vec![want],
            "{at} of {export} holds the {kind} key a real cycle on main wrote; this build derives another from cycle.yaml"
        );
        checked += 1;
    }
    assert!(
        checked >= 10,
        "keys.txt names {checked} key cells this test derives; {REBLESS}"
    );
}

#[test]
fn a_run_reads_the_cursor_a_real_cycle_stored_under_the_key_the_config_derives() {
    let (_dir, config) = loaded();
    let cfg = rivet::config::Config::load(&config.display().to_string()).unwrap();
    let store = rivet::state::StateStore::open(&config.display().to_string()).unwrap();
    for export in ["e_inc", "e_keyset"] {
        let stored = cells(&config, "export_state", "last_cursor_value", Some(export));
        assert_eq!(stored.len(), 1, "the cycle stored one cursor for {export}");
        let read = store
            .cursors()
            .get(export, &cfg.source.state_key())
            .unwrap()
            .last_cursor_value;
        assert_eq!(
            read.as_deref(),
            Some(stored[0].as_str()),
            "a run of {export} would not resume from the cursor a real cycle on main stored"
        );
    }
}
