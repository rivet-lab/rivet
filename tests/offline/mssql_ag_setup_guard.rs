//! The availability-group setup script writes the seeded marker only after a seed that ran: a gate that cannot read the marker seeds again, never skips.

use std::os::unix::fs::PermissionsExt;
use std::path::Path;

const MARKER: &str = "/var/opt/mssql/.rivet-seeded";
const PROJECT: &str = "agcell";

const FAKE_DOCKER: &str = r#"#!/usr/bin/env python3
import os, re, sys
a = sys.argv[1:]
mode = os.environ["FAKE_GATE"]
primary = os.environ["FAKE_PRIMARY"]
secondary = os.environ["FAKE_SECONDARY"]
marker = os.environ["FAKE_MARKER"]
sqlcmd = "/opt/mssql-tools18/bin/sqlcmd"
def log(line):
    with open(os.environ["FAKE_LOG"], "a") as f:
        f.write(line + "\n")
def real(p):
    return os.path.realpath(p)
def cert_copy(container_side, host_side):
    node, path = container_side.split(":", 1)
    ok = re.fullmatch(r"/tmp/mssql-ag-(primary|secondary)\.(cer|pvk)", path) is not None
    return node in (primary, secondary) and ok and ":" not in host_side and os.path.basename(host_side) == os.path.basename(path)
def cp_allowed(src, dst):
    canonical = {(real(os.environ["FAKE_INIT"]), primary + ":/tmp/stand-init.sql"), (real(os.environ["FAKE_SEED"]), primary + ":/tmp/seed.sql")}
    if (real(src), dst) in canonical:
        return True
    if src.startswith(primary + ":") or src.startswith(secondary + ":"):
        return cert_copy(src, dst)
    if dst.startswith(primary + ":") or dst.startswith(secondary + ":"):
        return cert_copy(dst, src)
    return False
if any(os.path.basename(marker) in x for x in a):
    if a == ["exec", primary, "test", "-f", marker]:
        log("GATE")
        if mode == "present":
            sys.exit(0)
        if mode == "broken":
            print("Error response from daemon: container is not running", file=sys.stderr)
            sys.exit(125)
        sys.exit(1)
    if a in (["exec", primary, "touch", marker], ["exec", secondary, "touch", marker]):
        log("TOUCH " + a[1] + " " + a[-1])
        sys.exit(0)
    log("BADMARKER " + " ".join(a))
    sys.exit(0)
if a[:2] == ["exec", primary] and a[2:3] == [sqlcmd] and "-i" in a:
    path = a[a.index("-i") + 1]
    if path == "/tmp/seed.sql":
        log("SEED " + a[1])
        if mode == "poison":
            print("Msg 2714, Level 16, State 6: There is already an object named 'users' in the database.", file=sys.stderr)
            sys.exit(1)
        sys.exit(0)
    if path == "/tmp/stand-init.sql":
        sys.exit(0)
if a[:1] == ["exec"] and a[1:2] in ([primary], [secondary]) and a[2:3] == [sqlcmd] and "-Q" in a and "-i" not in a:
    sys.exit(0)
if a[:1] == ["exec"] and a[1:2] in ([primary], [secondary]) and a[2:4] == ["rm", "-f"]:
    sys.exit(0)
if a[:4] in (["exec", "-u", "0", primary], ["exec", "-u", "0", secondary]) and a[4:6] == ["chown", "mssql"]:
    sys.exit(0)
if a[:1] == ["cp"]:
    if len(a) == 3 and cp_allowed(a[1], a[2]):
        sys.exit(0)
    log("BADCP " + " ".join(a))
    sys.exit(0)
log("UNKNOWN " + " ".join(a))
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

/// Runs `python3 dev/mssql-ag/setup.py` against a fake `docker` whose marker gate and seed answer as `mode` says.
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
    let out = std::process::Command::new("python3")
        .arg(root.join("dev/mssql-ag/setup.py"))
        .env("PATH", path)
        .env("RIVET_AG_PROJECT", PROJECT)
        .env("FAKE_GATE", mode)
        .env("FAKE_PRIMARY", primary())
        .env("FAKE_SECONDARY", secondary())
        .env("FAKE_MARKER", MARKER)
        .env("FAKE_SEED", root.join("seeds/mssql.sql"))
        .env("FAKE_INIT", root.join("dev/mssql/stand-init.sql"))
        .env("FAKE_LOG", &log)
        .output()
        .expect("python3 runs the setup script");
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
        for refused in ["BADMARKER", "BADCP", "UNKNOWN"] {
            assert!(
                first(log, refused).is_none(),
                "{mode}: {refused}: a docker call outside the allowed shapes (a `docker cp` other than the two canonical seed copies and the certificate copies), a gate other than `test -f {MARKER}` on the primary or a marker write other than the one touch: {log:?}"
            );
        }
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
                assert!(run.ok, "{mode}: setup.py failed: {log:?}");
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
                assert!(run.ok, "{mode}: setup.py failed: {log:?}");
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
