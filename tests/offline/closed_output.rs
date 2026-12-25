//! `rivet ... | head`: a reader that goes away changes neither the work nor the exit code, and a report the disk refused is not a success.

use std::path::Path;
use std::process::{Command, Stdio};

use crate::state_reset_family::child_process::unread;

/// Commands that print and need no database, with the exit code of each.
const PRINTING: [(&[&str], i32); 6] = [
    (&["schema", "config"], 0),
    (&["schema", "errors"], 0),
    (&["completions", "bash"], 0),
    (&["state", "show", "-c", "rivet.yaml"], 0),
    (&["state", "files", "-c", "rivet.yaml"], 0),
    (&["run", "-c", "absent.yaml"], 1),
];

/// The exit code and stderr of `rivet <args>` in `dir`, its two outputs as given.
fn rivet(dir: &Path, args: &[&str], stdout: Stdio, stderr: Stdio) -> (Option<i32>, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_rivet"))
        .args(args)
        .current_dir(dir)
        .stdin(Stdio::null())
        .stdout(stdout)
        .stderr(stderr)
        .spawn()
        .and_then(std::process::Child::wait_with_output)
        .expect("run rivet");
    (
        out.status.code(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

/// A directory with a config, for the commands that read one.
fn configured() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("rivet.yaml"),
        "source: { type: postgres, url: postgresql://localhost/testdb }\nexports:\n  - { name: ev, query: SELECT 1, format: csv, destination: { type: local, path: ./out } }\n",
    )
    .unwrap();
    dir
}

#[test]
fn a_reader_that_goes_away_keeps_the_exit_code() {
    let dir = configured();
    for (args, exit) in PRINTING {
        for (stdout, stderr, closed) in [
            (unread(), Stdio::piped(), "stdout"),
            (Stdio::piped(), unread(), "stderr"),
            (unread(), unread(), "both"),
        ] {
            let (code, said) = rivet(dir.path(), args, stdout, stderr);
            assert_eq!(code, Some(exit), "rivet {args:?}, {closed} closed: {said}");
        }
    }
}

#[test]
fn a_refusal_is_read_on_stderr_when_stdout_is_closed() {
    let dir = configured();
    let (_, said) = rivet(
        dir.path(),
        &["run", "-c", "absent.yaml"],
        unread(),
        Stdio::piped(),
    );
    assert!(
        said.contains("Error: ") && said.contains("absent.yaml"),
        "{said}"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn a_report_the_disk_refused_is_not_a_success() {
    let dir = configured();
    for (args, _) in PRINTING.iter().filter(|(_, exit)| *exit == 0) {
        let full = std::fs::OpenOptions::new()
            .write(true)
            .open("/dev/full")
            .unwrap();
        let (code, said) = rivet(dir.path(), args, full.into(), Stdio::piped());
        assert_eq!(code, Some(1), "rivet {args:?}: {said}");
        assert!(
            said.contains("RIVET_CLI_OUTPUT_UNWRITABLE"),
            "rivet {args:?}: {said}"
        );
    }
}
