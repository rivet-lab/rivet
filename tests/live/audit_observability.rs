//! AUDIT-RED tests for the `observability` cluster (finding #9).
//!
//! These tests assert the CORRECT behavior of `rivet metrics` / `rivet journal`
//! and are EXPECTED TO FAIL against current code until the findings are fixed.
//! Production code must NOT be touched in this phase.
//!
//! ## Findings under test
//!
//! * **#9** — `rivet metrics` / `journal` use `--config` ONLY to locate the
//!   `.rivet_state.db` next to it; a nonexistent/garbage config path is never
//!   validated, so the command exits 0 with empty/foreign data instead of
//!   reporting "config not found". (A *missing* `--config` FLAG correctly exits
//!   2 — the inconsistency is the bug.)

use crate::common::need::{Postgres, needs};
use crate::common::*;

// ─── Finding #9: metrics/journal must validate the --config PATH ───────────────

#[test]
#[ignore = "live: requires docker compose stand"]
// observability: `rivet metrics -c <missing>.yaml` must refuse the path and exit non-zero (fixed; it used to print "No metrics recorded yet" and exit 0).
fn audit_metrics_refuses_a_missing_config_path() {
    let _pg = needs::<Postgres>();

    // Point --config at a path that does NOT exist, inside a *fresh* empty
    // tempdir so there is no adjacent `.rivet_state.db` either. The only reason
    // the command could exit 0 here is the bug: it never validates that the
    // config file exists, opens an empty DB next to the phantom path, finds no
    // metrics, and prints "No metrics recorded yet." → exit 0.
    let cfg_dir = tempfile::tempdir().unwrap();
    let missing_cfg = cfg_dir.path().join(unique_name("does_not_exist") + ".yaml");
    assert!(
        !missing_cfg.exists(),
        "precondition: the config path must not exist; got {}",
        missing_cfg.display()
    );

    let result = std::process::Command::new(RIVET_BIN)
        .args(["metrics", "--config", missing_cfg.to_str().unwrap()])
        .output()
        .expect("spawn rivet metrics -c <nonexistent>");

    let stdout = String::from_utf8_lossy(&result.stdout);
    let stderr = String::from_utf8_lossy(&result.stderr);

    // CORRECT behavior: a nonexistent config path is a configuration error, so
    // the command must exit non-zero — exactly as a *missing* `--config` flag
    // already does (clap exit 2). Currently exits 0.
    assert!(
        !result.status.success(),
        "rivet metrics with a nonexistent --config must exit non-zero (config not found); \
         got exit {:?}\nstdout:\n{stdout}\nstderr:\n{stderr}",
        result.status.code()
    );

    // And it must NOT silently claim there is simply no history — that masks the
    // operator's typo'd config path with foreign/empty state.
    assert!(
        !stdout.contains("No metrics recorded yet"),
        "rivet metrics must not print 'No metrics recorded yet.' for a nonexistent config — \
         that hides the missing-config error behind empty state; stdout:\n{stdout}"
    );
}

// ─── Finding #24: journal must list the produced file names ────────────────────
