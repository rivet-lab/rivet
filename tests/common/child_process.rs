//! A child run under a wrapper process: a lowered limit, or a report of the memory the child peaked at.

use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};

/// A child's output whose reader is already gone, as in `rivet ... | head`.
pub fn unread() -> Stdio {
    std::io::pipe().expect("pipe").1.into()
}

/// `cmd` re-run as `program lead... <cmd>`; its directory and environment edits carry over.
pub fn wrapped(cmd: &Command, program: &str, lead: &[&str]) -> Command {
    let mut outer = Command::new(program);
    outer.args(lead).arg(cmd.get_program()).args(cmd.get_args());
    if let Some(dir) = cmd.get_current_dir() {
        outer.current_dir(dir);
    }
    for (key, value) in cmd.get_envs() {
        match value {
            Some(value) => outer.env(key, value),
            None => outer.env_remove(key),
        };
    }
    outer
}

/// `cmd` re-run as `sh -c 'ulimit <limit> <most> && exec ...'`: the limit binds the child alone, and the `exec` keeps its pid.
pub fn with_cap(cmd: &Command, limit: &str, most: u64) -> Command {
    let script = format!(r#"ulimit {limit} "$0" && exec "$@""#);
    wrapped(cmd, "/bin/sh", &["-c", &script, &most.to_string()])
}

/// The maximum resident bytes in a `time -l` (BSD, bytes) or `time -v` (GNU, KiB) report; `None` when the report holds no such line.
pub fn max_rss_bytes_in(report: &str) -> Option<u64> {
    report.lines().find_map(|line| {
        let line = line.trim();
        if let Some((label, kib)) = line.split_once(':') {
            let kib: u64 = kib.trim().parse().ok()?;
            return label
                .starts_with("Maximum resident set size")
                .then(|| kib * 1024);
        }
        let (bytes, label) = line.split_once(char::is_whitespace)?;
        (label.trim() == "maximum resident set size")
            .then(|| bytes.parse::<u64>().ok())
            .flatten()
    })
}

/// `cmd` unchanged, for a caller that signals the child or reads its pid; panics when `memory` runs the child under `time`, whose pid is not rivet's.
pub fn with_rivet_pid(cmd: Command, memory: Option<&PeakMemory>) -> Command {
    assert!(
        memory.is_none(),
        "a run measured under `time` cannot be signalled or have its pid read: the pid is `time`'s, not rivet's"
    );
    cmd
}

/// The reports of the runs measured through [`PeakMemory::wrap`]: each is what the kernel kept as the largest resident size of that child and every process it reaped.
pub struct PeakMemory {
    dir: tempfile::TempDir,
    runs: AtomicU64,
}

impl PeakMemory {
    /// An empty set of reports.
    pub fn new() -> Self {
        Self {
            dir: tempfile::tempdir().expect("a directory for the memory reports"),
            runs: AtomicU64::new(0),
        }
    }

    /// `cmd` re-run under `time`, which writes the child's report to a file of its own and passes the exit status and the output through.
    pub fn wrap(&self, cmd: &Command) -> Command {
        let report = self.dir.path().join(format!(
            "run-{}.txt",
            self.runs.fetch_add(1, Ordering::Relaxed)
        ));
        let flag = if cfg!(target_os = "macos") {
            "-l"
        } else {
            "-v"
        };
        wrapped(
            cmd,
            "/usr/bin/time",
            &[flag, "-o", &report.display().to_string()],
        )
    }

    /// The largest resident size over every measured run; panics when no run left a report or one is unreadable.
    pub fn peak_bytes(&self) -> u64 {
        let reports: Vec<_> = std::fs::read_dir(self.dir.path())
            .expect("the memory report directory")
            .map(|entry| entry.expect("a memory report entry").path())
            .collect();
        assert!(
            !reports.is_empty(),
            "no measured run left a report in {}: the child never ran under `time`",
            self.dir.path().display()
        );
        reports
            .iter()
            .map(|path| report_peak(path))
            .max()
            .unwrap_or(0)
    }
}

/// The peak in one report file.
fn report_peak(path: &Path) -> u64 {
    let text = std::fs::read_to_string(path)
        .unwrap_or_else(|e| panic!("memory report {}: {e}", path.display()));
    max_rss_bytes_in(&text).unwrap_or_else(|| {
        panic!(
            "memory report {} names no maximum resident set size:\n{text}",
            path.display()
        )
    })
}
