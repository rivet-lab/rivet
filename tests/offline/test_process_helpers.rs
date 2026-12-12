//! The harness helpers that replace unsafe calls keep the property each one exists for.

use std::fs::OpenOptions;
use std::process::{Command, Stdio};

#[path = "../common/held_lock.rs"]
mod held_lock;
use crate::state_reset_family::child_process;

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
    let out = child_process::with_open_file_cap(&cmd, 64)
        .output()
        .unwrap();
    assert_eq!(String::from_utf8_lossy(&out.stdout), "64|/|yes|unset");
}

/// Both `time` report shapes read as bytes, and a report without the line reads as none.
#[test]
fn a_time_report_reads_as_bytes_in_either_shape() {
    let bsd = "        0.04 real         0.00 user         0.03 sys\n   315965440  maximum resident set size\n             0  average shared memory size\n";
    let gnu = "\tCommand being timed: \"true\"\n\tMaximum resident set size (kbytes): 2048\n\tAverage shared text size (kbytes): 0\n";
    assert_eq!(child_process::max_rss_bytes_in(bsd), Some(315_965_440));
    assert_eq!(child_process::max_rss_bytes_in(gnu), Some(2048 * 1024));
    assert_eq!(child_process::max_rss_bytes_in("0.04 real\n"), None);
    assert_eq!(child_process::max_rss_bytes_in(""), None);
}

/// `dd` reads into a buffer of `bytes`, so its resident size passes that many bytes before it exits.
fn resident_for_an_instant(bytes: u64, tail: &str) -> Command {
    let mut cmd = Command::new("sh");
    cmd.args([
        "-c",
        &format!("dd if=/dev/zero of=/dev/null bs={bytes} count=1 2>/dev/null{tail}"),
    ]);
    cmd
}

/// A measured run reports the peak of a grandchild and of a spike that has already exited, and keeps the exit status.
#[test]
fn a_measured_run_reports_the_peak_of_a_grandchild_and_of_a_spike_that_exits() {
    let run = |cmd: Command| {
        let memory = child_process::PeakMemory::new();
        let status = memory.wrap(&cmd).status().unwrap();
        assert!(status.success(), "{status}");
        memory.peak_bytes()
    };
    let grandchild = run(resident_for_an_instant(300 << 20, "; true"));
    let spike = run(resident_for_an_instant(600 << 20, ""));
    assert!(
        grandchild >= 250 << 20,
        "a 300 MB grandchild under sh measured {grandchild} B"
    );
    assert!(
        spike >= 500 << 20,
        "a 600 MB spike that exited measured {spike} B"
    );
    let memory = child_process::PeakMemory::new();
    for cmd in [
        resident_for_an_instant(1 << 20, ""),
        resident_for_an_instant(300 << 20, ""),
        resident_for_an_instant(1 << 20, ""),
    ] {
        assert!(memory.wrap(&cmd).status().unwrap().success());
    }
    assert!(
        memory.peak_bytes() >= 250 << 20,
        "the largest of three runs must be the one reported"
    );
    let memory = child_process::PeakMemory::new();
    let mut failing = Command::new("sh");
    failing.args(["-c", "exit 7"]);
    assert_eq!(
        memory.wrap(&failing).status().unwrap().code(),
        Some(7),
        "the wrapper must pass the child's exit status through"
    );
}

/// A run measured under `time` cannot be handed to a caller that signals it, and an unmeasured one passes through untouched.
#[test]
#[should_panic(expected = "cannot be signalled")]
fn a_measured_run_is_refused_to_a_caller_that_signals_it() {
    let memory = child_process::PeakMemory::new();
    child_process::with_rivet_pid(Command::new("true"), Some(&memory));
}

/// With no measuring the command a signalling caller gets is the one it passed in.
#[test]
fn an_unmeasured_run_reaches_a_signalling_caller_unchanged() {
    let cmd = child_process::with_rivet_pid(Command::new("true"), None);
    assert_eq!(cmd.get_program(), "true");
}

/// A rig that never ran a measured child has no peak to report, and says so.
#[test]
#[should_panic(expected = "no measured run left a report")]
fn a_peak_with_no_measured_run_is_refused_not_read_as_zero() {
    child_process::PeakMemory::new().peak_bytes();
}
