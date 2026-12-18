//! The availability-group setup script writes the seeded marker only after a seed that ran: a gate that cannot read the marker seeds again, never skips.

use std::os::unix::fs::PermissionsExt;
use std::path::Path;

const MARKER: &str = "/var/opt/mssql/.rivet-seeded";
const PROJECT: &str = "agcell";

const FAKE_DOCKER: &str = r#"#!/usr/bin/env python3
import os, sys
a = sys.argv[1:]
mode = os.environ["FAKE_GATE"]
primary = os.environ["FAKE_PRIMARY"]
marker = os.environ["FAKE_MARKER"]
def log(line):
    with open(os.environ["FAKE_LOG"], "a") as f:
        f.write(line + "\n")
if a[:1] == ["exec"] and "test" in a and "-f" in a:
    if a == ["exec", primary, "test", "-f", marker]:
        log("GATE")
        if mode == "present":
            sys.exit(0)
        if mode == "broken":
            print("Error response from daemon: container is not running", file=sys.stderr)
            sys.exit(125)
        sys.exit(1)
    log("BADGATE " + " ".join(a))
    sys.exit(0)
if a[:1] == ["exec"] and "-i" in a and "/tmp/seed.sql" in a:
    log("SEED " + a[1])
    if mode == "poison":
        print("Msg 2714, Level 16, State 6: There is already an object named 'users' in the database.", file=sys.stderr)
        sys.exit(1)
    sys.exit(0)
if a[:1] == ["exec"] and a[-2:-1] == ["touch"]:
    log("TOUCH " + a[1] + " " + a[-1])
    sys.exit(0)
if a[:1] == ["exec"] and "-Q" in a and "planning_probe" in a[a.index("-Q") + 1]:
    if mode == "broken":
        print("Sqlcmd: Error: Microsoft ODBC Driver 18 for SQL Server : Login timeout expired.")
        sys.exit(1)
    if mode == "empty":
        sys.exit(1)
    print("\n-----------\n          " + ("1" if mode == "present" else "0") + "\n")
sys.exit(0)
"#;

struct Run {
    ok: bool,
    log: Vec<String>,
}

fn primary() -> String {
    format!("{PROJECT}-mssql-ag-primary-1")
}

fn secondary() -> String {
    format!("{PROJECT}-mssql-ag-secondary-1")
}

/// Runs `bash dev/mssql-ag/setup.sh` against a fake `docker` whose marker gate and seed answer as `mode` says.
fn setup_run(mode: &str) -> Run {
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
        .env("RIVET_AG_PROJECT", PROJECT)
        .env("FAKE_GATE", mode)
        .env("FAKE_PRIMARY", primary())
        .env("FAKE_MARKER", MARKER)
        .env("FAKE_LOG", &log)
        .output()
        .expect("bash runs the setup script");
    Run {
        ok: out.status.success(),
        log: std::fs::read_to_string(&log)
            .unwrap_or_default()
            .lines()
            .map(str::to_string)
            .collect(),
    }
}

/// The first position of a log line that starts with `prefix`.
fn first(log: &[String], prefix: &str) -> Option<usize> {
    log.iter().position(|l| l.starts_with(prefix))
}

/// A marker gate that reads absent or fails to read seeds the primary before it touches the marker on both nodes, one that reads present does not seed, and a failed seed leaves no marker and a non-zero exit.
#[test]
fn the_marker_is_touched_only_after_a_seed_the_gate_could_not_skip() {
    let touches = [
        format!("TOUCH {} {MARKER}", primary()),
        format!("TOUCH {} {MARKER}", secondary()),
    ];
    let seed = format!("SEED {}", primary());
    for mode in ["absent", "broken", "empty", "present", "poison"] {
        let run = setup_run(mode);
        let log = &run.log;
        assert!(
            first(log, "BADGATE").is_none(),
            "{mode}: a gate other than `test -f {MARKER}` on the primary: {log:?}"
        );
        assert_eq!(
            log.iter().filter(|l| *l == "GATE").count(),
            1,
            "{mode}: the marker gate did not run exactly once: {log:?}"
        );
        let gate = first(log, "GATE");
        let seeds: Vec<&String> = log.iter().filter(|l| l.starts_with("SEED")).collect();
        let touched: Vec<&String> = log.iter().filter(|l| l.starts_with("TOUCH")).collect();
        match mode {
            "present" => {
                assert!(run.ok, "{mode}: setup.sh failed: {log:?}");
                assert!(
                    seeds.is_empty(),
                    "{mode}: a present marker seeded again: {log:?}"
                );
                assert_eq!(
                    touched,
                    touches.iter().collect::<Vec<_>>(),
                    "{mode}: {log:?}"
                );
            }
            "poison" => {
                assert!(!run.ok, "{mode}: a failed seed still exited 0: {log:?}");
                assert_eq!(seeds, vec![&seed], "{mode}: {log:?}");
                assert!(
                    touched.is_empty(),
                    "{mode}: the marker was touched after a failed seed: {log:?}"
                );
            }
            _ => {
                assert!(run.ok, "{mode}: setup.sh failed: {log:?}");
                assert_eq!(seeds, vec![&seed], "{mode}: {log:?}");
                assert_eq!(
                    touched,
                    touches.iter().collect::<Vec<_>>(),
                    "{mode}: {log:?}"
                );
                assert!(
                    gate < first(log, "SEED") && first(log, "SEED") < first(log, "TOUCH"),
                    "{mode}: the marker was touched without a gate and a seed first: {log:?}"
                );
            }
        }
    }
}
