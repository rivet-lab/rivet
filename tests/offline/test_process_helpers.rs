//! The harness helpers that replace unsafe calls keep the property each one exists for.

use std::fs::OpenOptions;
use std::process::{Command, Stdio};

#[allow(dead_code)]
#[path = "../common/child_rss.rs"]
mod child_rss;
#[path = "../common/held_lock.rs"]
mod held_lock;
use crate::state_reset_family::open_file_cap;

/// A released lock is free at once although a spawned process still holds a copy of its descriptor.
#[test]
fn a_released_held_lock_is_free_while_a_process_holds_a_copy_of_its_descriptor() {
    let name = format!("rivet_qa_held_lock_release_{}.lock", std::process::id());
    let held = held_lock::HeldLock::take(&name);
    let mut holder = Command::new("sleep")
        .arg("30")
        .stdin(Stdio::from(held.descriptor_copy().unwrap()))
        .spawn()
        .unwrap();
    drop(held);
    let path = std::env::temp_dir().join(&name);
    let probe = OpenOptions::new().write(true).open(&path).unwrap();
    let taken = probe.try_lock().ok();
    holder.kill().unwrap();
    holder.wait().unwrap();
    std::fs::remove_file(&path).unwrap();
    assert_eq!(
        taken,
        Some(()),
        "the lock stayed held by the descriptor copy"
    );
}

/// A capped command runs under the cap and keeps its arguments, directory and environment edits.
#[test]
fn a_capped_command_keeps_its_args_dir_and_env_and_runs_under_the_cap() {
    let mut cmd = Command::new("sh");
    cmd.args([
        "-c",
        r#"printf '%s|%s|%s|%s' "$(ulimit -n)" "$PWD" "$KEPT" "${DROPPED-unset}""#,
    ])
    .current_dir("/")
    .env("KEPT", "yes")
    .env_remove("DROPPED");
    let out = open_file_cap::with_open_file_cap(&cmd, 64)
        .output()
        .unwrap();
    assert_eq!(String::from_utf8_lossy(&out.stdout), "64|/|yes|unset");
}

/// The largest direct child of one parent is read, whatever its siblings and strangers hold.
#[test]
fn the_child_sampler_reads_the_largest_child_of_its_parent_only() {
    let listing = "  10  2048\n  10  9000\n  11 99999\n  10   100\n   1 77777\n";
    assert_eq!(child_rss::largest_child_in(listing, 10), 9000 * 1024);
    assert_eq!(child_rss::largest_child_in(listing, 12), 0);
    assert_eq!(child_rss::largest_child_in("", 10), 0);
}
