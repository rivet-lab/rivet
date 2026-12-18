//! The availability-group setup script writes the seeded marker only after a seed that ran: a gate that cannot read the marker seeds again, never skips.

use std::os::unix::fs::PermissionsExt;
use std::path::Path;

const FAKE_DOCKER: &str = r#"#!/usr/bin/env python3
import os, sys
a = sys.argv[1:]
mode = os.environ["FAKE_GATE"]
with open(os.environ["FAKE_LOG"], "a") as f:
    if a[:1] == ["exec"] and "-i" in a and "/tmp/seed.sql" in a:
        f.write("SEED\n")
    elif a[:1] == ["exec"] and a[-2:-1] == ["touch"]:
        f.write("TOUCH " + a[-1] + "\n")
    else:
        f.write("OTHER\n")
if a[:1] == ["exec"] and "test" in a and "-f" in a:
    if mode == "present":
        sys.exit(0)
    if mode == "broken":
        print("Error response from daemon: container is not running", file=sys.stderr)
        sys.exit(125)
    sys.exit(1)
if a[:1] == ["exec"] and "-Q" in a and "planning_probe" in a[a.index("-Q") + 1]:
    if mode == "present":
        print("\n-----------\n          1\n")
        sys.exit(0)
    if mode == "broken":
        print("Sqlcmd: Error: Microsoft ODBC Driver 18 for SQL Server : Login timeout expired.")
        sys.exit(1)
    if mode == "empty":
        sys.exit(1)
    print("\n-----------\n          0\n")
sys.exit(0)
"#;

/// The log lines `bash dev/mssql-ag/setup.sh` leaves against a fake `docker` whose marker gate answers as `mode` says.
fn setup_log(mode: &str) -> Vec<String> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let dir = tempfile::tempdir().expect("a temp dir");
    let fake = dir.path().join("docker");
    std::fs::write(&fake, FAKE_DOCKER).expect("write the fake docker");
    std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755)).expect("chmod");
    let log = dir.path().join("calls.log");
    let path = format!(
        "{}:{}",
        dir.path().display(),
        std::env::var("PATH").unwrap_or_default()
    );
    let out = std::process::Command::new("bash")
        .arg(root.join("dev/mssql-ag/setup.sh"))
        .env("PATH", path)
        .env("FAKE_GATE", mode)
        .env("FAKE_LOG", &log)
        .output()
        .expect("bash runs the setup script");
    assert!(
        out.status.success(),
        "{mode}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    std::fs::read_to_string(&log)
        .expect("the fake docker logged")
        .lines()
        .filter(|l| *l != "OTHER")
        .map(str::to_string)
        .collect()
}

/// A marker gate that reads absent or fails to read seeds before it touches the marker in both containers; one that reads present does not seed.
#[test]
fn the_marker_is_touched_only_after_a_seed_the_gate_could_not_skip() {
    for mode in ["absent", "broken", "empty"] {
        let log = setup_log(mode);
        let seed = log.iter().position(|l| l == "SEED");
        let touch = log.iter().position(|l| l.starts_with("TOUCH"));
        assert!(
            seed.is_some() && seed < touch,
            "{mode}: the marker was touched without a seed first: {log:?}"
        );
    }
    let log = setup_log("present");
    assert!(
        !log.iter().any(|l| l == "SEED"),
        "present: a present marker seeded again: {log:?}"
    );
    assert_eq!(log.iter().filter(|l| l.starts_with("TOUCH")).count(), 2);
}
