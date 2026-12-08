//! A `#[test]` fn a branch deletes is mapped to a successor no weaker than it. The tool and its ledger live in
//! `dev/pytools/migrate_check.py`; this runs its self-test.

use std::process::Command;

#[test]
fn the_migration_check_grades_its_own_fixture() {
    let out = Command::new("python3")
        .arg("dev/pytools/migrate_check.py")
        .arg("--self-test")
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .expect("python3 is a prerequisite of every gate script in this repo");
    assert_eq!(
        String::from_utf8_lossy(&out.stdout).trim(),
        "migrate_check self-test: ok",
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}
