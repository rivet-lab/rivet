//! Multi-export execution by spawning one `rivet` child process per export (`--parallel-export-processes`).

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::mpsc;

use crate::config::ExportConfig;
use crate::error::Result;
use crate::pipeline::aggregate;
use crate::pipeline::parent_ui;
use crate::pipeline::run_set;
use crate::state::StateStore;

use crate::host_env::EnvVar;
use crate::pipeline::aggregate::ChildReports;
use crate::pipeline::ipc::ChildEvent;
use crate::pipeline::parent_ui::{ChildWaitStatus, UiMessage, sanitize_terminal};

/// Tells the cards how the process of `export_name` ended.
fn closed(cards: &mpsc::Sender<UiMessage>, export_name: String, wait_status: ChildWaitStatus) {
    show(
        cards,
        UiMessage::ChildClosed {
            export_name,
            wait_status,
        },
    );
}

/// Hands `message` to the cards; without them the run goes on.
fn show(cards: &mpsc::Sender<UiMessage>, message: UiMessage) {
    crate::error::best_effort("sending an event to the cards", cards.send(message));
}

/// A child of the run that ended: its export and what `wait` said.
type Ended = (String, std::io::Result<std::process::ExitStatus>);

/// The children of one run: at most `slots` alive at once, the next one starts when one ends.
struct Children {
    slots: usize,
    alive: usize,
    ends: mpsc::Sender<Ended>,
    ended: mpsc::Receiver<Ended>,
}

impl Children {
    /// No child yet, for a run that holds `slots` of them at once.
    fn of(slots: usize) -> Self {
        let (ends, ended) = mpsc::channel();
        Self {
            slots,
            alive: 0,
            ends,
            ended,
        }
    }

    /// The child to settle before another may start; none while a slot is free.
    fn before_the_next(&mut self) -> Option<Ended> {
        if self.alive < self.slots {
            return None;
        }
        self.next_ended()
    }

    /// The next child to end; none once every child has.
    fn next_ended(&mut self) -> Option<Ended> {
        self.alive = self.alive.checked_sub(1)?;
        self.ended.recv().ok()
    }

    /// Wait for `child` on a thread of its own, its `readers` drained before its end is told.
    fn watch(
        &mut self,
        name: String,
        mut child: std::process::Child,
        readers: Vec<std::thread::JoinHandle<()>>,
    ) {
        let ends = self.ends.clone();
        let watcher = std::thread::Builder::new()
            .name(format!("rivet-reap-{name}"))
            .spawn(move || {
                let status = child.wait();
                child_reaper::deregister(child.id());
                for reader in readers {
                    crate::workers::join_helper("child reader", reader);
                }
                crate::error::best_effort("telling a child's end", ends.send((name, status)));
            });
        match watcher {
            Ok(_) => self.alive += 1,
            Err(e) => log::debug!("ipc: failed to spawn reaper thread: {e:#}"),
        }
    }
}

/// How many children of `exports` run at once: the bound of `--parallel-exports`, and every stream that runs until stopped.
pub(super) fn at_once(exports: &[&ExportConfig]) -> usize {
    let (streams, bounded): (Vec<&ExportConfig>, Vec<&ExportConfig>) = exports
        .iter()
        .copied()
        .partition(|e| e.cdc.as_ref().is_some_and(|c| c.runs_until_stopped()));
    let slots = crate::workers::effective_pool(None, bounded.len()).min(bounded.len());
    seeded!(
        "a-process-for-every-export-at-once",
        exports.len(),
        slots + streams.len()
    )
}

/// What the ended children of a run left behind.
#[derive(Default)]
struct Failed {
    /// The reason of each export whose child failed.
    wait_failures: BTreeMap<String, String>,
    exit_codes: Vec<i32>,
}

impl Failed {
    /// Take the end of one child and close its card.
    fn settle(&mut self, cards: &mpsc::Sender<UiMessage>, (name, status): Ended) {
        let msg = match status {
            Ok(status) if status.success() => None,
            Ok(status) => {
                self.exit_codes.extend(status.code());
                let code = status
                    .code()
                    .map(|c| c.to_string())
                    .unwrap_or_else(|| "signal".to_string());
                Some(format!("exited with status {code}"))
            }
            Err(e) => Some(format!("wait failed: {e:#}")),
        };
        let Some(msg) = msg else {
            closed(cards, name, ChildWaitStatus::Success);
            return;
        };
        self.wait_failures.insert(name.clone(), msg.clone());
        closed(cards, name, ChildWaitStatus::Failed(msg));
    }

    /// One line for each export that failed or was not started, the failed ones in the order of `exports`.
    fn told_with(
        &self,
        exports: &[&ExportConfig],
        not_started: &BTreeMap<String, String>,
    ) -> Vec<String> {
        exports
            .iter()
            .filter_map(|e| Some((&e.name, self.wait_failures.get(&e.name)?)))
            .map(|(name, msg)| format!("export '{name}' {msg}"))
            .chain(
                not_started
                    .iter()
                    .map(|(name, msg)| format!("export '{name}': {msg}")),
            )
            .collect()
    }
}

/// Decode one stdout line from a CHILD PROCESS and adopt the process-local counters it carries into this process's totals.
fn adopt_child_event(line: &str, retries_seen: &mut u64) -> serde_json::Result<ChildEvent> {
    let ev: ChildEvent = serde_json::from_str(line)?;
    if let ChildEvent::Finished { dest_retries, .. } = &ev {
        let seen = (*dest_retries).max(*retries_seen);
        crate::destination::add_transient_retries(seen - *retries_seen);
        *retries_seen = seen;
    }
    Ok(ev)
}

/// The command that runs `export` alone in a process of its own.
fn export_command(exe: &Path, config: &Path, export: &ExportConfig, siblings: bool) -> Command {
    let mut cmd = child_command(exe);
    cmd.args(forwarded_globals())
        .arg("run")
        .arg("--config")
        .arg(config)
        .arg("--export")
        .arg(export.name.as_str());
    if siblings {
        cmd.env(EnvVar::ConcurrentSiblings.name(), "1");
    }
    cmd
}

/// Print the error the failed children share, if they do; the kept stderr of every child as one text.
fn say_failures(
    exports: &[&ExportConfig],
    failed: &BTreeMap<String, String>,
    stderr_bufs: &BTreeMap<String, StderrBuf>,
) -> String {
    let (stderr_snapshot, truncated_snapshot) = kept_stderr(stderr_bufs);
    let dump = render_child_stderr(exports, &stderr_snapshot, &truncated_snapshot);
    let any_success = exports.iter().any(|e| !failed.contains_key(&e.name));
    let failed_msgs = last_words(failed, &stderr_snapshot);
    if let Some(banner) = representative_error(&failed_msgs, any_success, 3) {
        eprint!("{banner}");
    }
    dump
}

/// What the parent run asks of every child.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct ChildFlags<'a> {
    pub(super) validate: bool,
    pub(super) reconcile: bool,
    pub(super) resume: bool,
    pub(super) force: bool,
    pub(super) strict: bool,
    pub(super) params: Option<&'a BTreeMap<String, String>>,
}

impl ChildFlags<'_> {
    /// What an `apply` of a whole config asks: only `--resume` and `--force` reach its children.
    pub(super) fn of_apply(resume: bool, force: bool) -> Self {
        Self {
            resume,
            force,
            ..Self::default()
        }
    }
}

/// Re-invoke this binary once per export, at most [`at_once`] at the same time.
pub(super) fn run_exports_as_child_processes(
    _run_set_allows: run_set::ChildProcessesOk,
    config_path: &str,
    exports: &[&ExportConfig],
    asked: ChildFlags<'_>,
    name_floor: usize,
) -> (Result<()>, BTreeMap<String, String>, String, ChildReports) {
    let none_started = |e| (Err(e), BTreeMap::new(), String::new(), ChildReports::new());
    let exe = match std::env::current_exe() {
        Ok(p) => p,
        Err(e) => return none_started(executable_unresolved(e)),
    };

    let config_arg = Path::new(config_path)
        .canonicalize()
        .unwrap_or_else(|_| std::path::PathBuf::from(config_path));

    if let Err(e) = StateStore::open(config_path) {
        return none_started(
            e.context("failed to open / migrate state DB before spawning children"),
        );
    }

    log::info!(
        "running {} exports as separate rivet processes, at most {} at once (each child: single `--export`; SQLite state WAL allows concurrent writers; IPC card UI on)",
        exports.len(),
        at_once(exports)
    );

    let (tx, rx) = mpsc::channel::<UiMessage>();

    eprintln!(
        "  … starting {} export process(es); waiting for the first child event",
        exports.len()
    );

    let n_cards = exports.len();
    let ui_handle = std::thread::Builder::new()
        .name("rivet-ipc-ui".into())
        .spawn(move || parent_ui::run_ui(rx, name_floor, n_cards))
        .ok();

    let stderr_bufs: BTreeMap<String, StderrBuf> = exports
        .iter()
        .map(|e| (e.name.clone(), Default::default()))
        .collect();

    let child_reports: std::sync::Arc<std::sync::Mutex<ChildReports>> = Default::default();

    let mut children = Children::of(at_once(exports));
    let mut failed = Failed::default();
    let mut spawn_failures: BTreeMap<String, String> = BTreeMap::new();
    child_reaper::install_once();
    let flags = child_flags(asked);
    for export in exports {
        if let Some(ended) = children.before_the_next() {
            failed.settle(&tx, ended);
        }
        let mut cmd = export_command(&exe, &config_arg, export, has_siblings(exports.len()));
        cmd.args(&flags);
        log::debug!("spawning child for export '{}': {:?}", export.name, cmd);
        match cmd.spawn() {
            Ok(mut child) => {
                child_reaper::register(child.id());
                let mut readers = Vec::with_capacity(2);
                if let Some(stdout) = child.stdout.take() {
                    let reports = std::sync::Arc::clone(&child_reports);
                    readers.extend(read_events(export, stdout, tx.clone(), reports));
                }
                if let Some((stderr, buf)) = child.stderr.take().zip(stderr_bufs.get(&export.name))
                {
                    let buf = std::sync::Arc::clone(buf);
                    readers.extend(read_stderr(&export.name, stderr, buf));
                }
                children.watch(export.name.clone(), child, readers);
            }
            Err(e) => {
                spawn_failures.insert(export.name.clone(), format!("spawn failed: {e:#}"));
            }
        }
    }

    while let Some(ended) = children.next_ended() {
        failed.settle(&tx, ended);
    }

    drop(tx);
    if let Some(h) = ui_handle {
        crate::workers::join_helper("card", h);
    }

    let failures = failed.told_with(exports, &spawn_failures);
    let mut all_failures = spawn_failures;
    all_failures.extend(failed.wait_failures);
    let stderr_dump = say_failures(exports, &all_failures, &stderr_bufs);

    let result = aggregate_child_result(&failures, &failed.exit_codes);
    let reports = std::mem::take(&mut *child_reports.lock().unwrap_or_else(|p| p.into_inner()));
    (result, all_failures, stderr_dump, reports)
}

/// How many lines of a child's stderr are kept.
const CHILD_STDERR_LINE_CAP: usize = 5_000;

/// The kept stderr lines of a child, and how many more it wrote.
type StderrBuf = std::sync::Arc<std::sync::Mutex<(Vec<String>, usize)>>;

/// The flags of the parent run that every child repeats.
fn child_flags(asked: ChildFlags<'_>) -> Vec<String> {
    let mut flags: Vec<String> = Vec::new();
    if asked.validate {
        flags.push("--validate".into());
    }
    if asked.reconcile {
        flags.push("--reconcile".into());
    }
    if asked.resume {
        flags.push("--resume".into());
    }
    if asked.force {
        flags.push("--force".into());
    }
    if asked.strict {
        flags.push("--strict".into());
    }
    if let Some(p) = asked.params {
        for (k, v) in p {
            flags.extend(["--param".into(), format!("{k}={v}")]);
        }
    }
    flags
}

/// Read a child's events off its stdout into its report and the display.
fn read_events(
    export: &ExportConfig,
    stdout: std::process::ChildStdout,
    tx: mpsc::Sender<UiMessage>,
    sink: std::sync::Arc<std::sync::Mutex<ChildReports>>,
) -> Option<std::thread::JoinHandle<()>> {
    let export_name = export.name.clone();
    let legs = aggregate::snapshot_leg_names(export);
    std::thread::Builder::new()
        .name(format!("rivet-ipc-rx-{}", export.name))
        .spawn(move || {
            let reader = BufReader::new(stdout);
            let mut retries_seen = 0u64;
            for line in reader.lines() {
                let line = match line {
                    Ok(l) => l,
                    Err(e) => {
                        log::debug!("ipc: child '{}' stdout read error: {:#}", export_name, e);
                        break;
                    }
                };
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                match adopt_child_event(trimmed, &mut retries_seen) {
                    Ok(ev) => {
                        sink.lock()
                            .unwrap_or_else(|p| p.into_inner())
                            .entry(export_name.clone())
                            .or_default()
                            .take(&export_name, &legs, &ev);
                        show(&tx, UiMessage::Event(ev));
                    }
                    Err(e) => {
                        log::debug!(
                            "ipc: child '{}' emitted unparsable line: {} ({:#})",
                            export_name,
                            trimmed,
                            e
                        );
                    }
                }
            }
        })
        .ok()
}

/// Keep the first lines of a child's stderr in `buf`, and count the rest.
fn read_stderr(
    name: &str,
    stderr: std::process::ChildStderr,
    buf: StderrBuf,
) -> Option<std::thread::JoinHandle<()>> {
    std::thread::Builder::new()
        .name(format!("rivet-ipc-err-{}", name))
        .spawn(move || {
            let reader = BufReader::new(stderr);
            for line in reader.lines() {
                let Ok(line) = line else { break };
                let line = sanitize_terminal(&line);
                let mut guard = match buf.lock() {
                    Ok(g) => g,
                    Err(p) => p.into_inner(),
                };
                if guard.0.len() >= CHILD_STDERR_LINE_CAP {
                    guard.1 += 1;
                } else {
                    guard.0.push(line);
                }
            }
        })
        .ok()
}

/// What each failed child said last: its last stderr line, or why it failed when it wrote none.
fn last_words(
    all_failures: &BTreeMap<String, String>,
    stderr_snapshot: &BTreeMap<String, Vec<String>>,
) -> Vec<(String, String)> {
    all_failures
        .iter()
        .map(|(name, reason)| {
            let msg = stderr_snapshot
                .get(name)
                .and_then(|lines| lines.iter().rev().find(|l| !l.trim().is_empty()))
                .cloned()
                .unwrap_or_else(|| reason.clone());
            (name.clone(), msg)
        })
        .collect()
}

/// The kept stderr lines of each child, and how many more it wrote.
fn kept_stderr(
    bufs: &BTreeMap<String, StderrBuf>,
) -> (BTreeMap<String, Vec<String>>, BTreeMap<String, usize>) {
    let mut stderr_snapshot: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut truncated_snapshot: BTreeMap<String, usize> = BTreeMap::new();
    for (name, buf) in bufs {
        let guard = match buf.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        if !guard.0.is_empty() {
            stderr_snapshot.insert(name.clone(), guard.0.clone());
        }
        if guard.1 > 0 {
            truncated_snapshot.insert(name.clone(), guard.1);
        }
    }
    (stderr_snapshot, truncated_snapshot)
}

/// The command every child starts from: its output piped to the parent, and both markers of a child that leaves the self-check to that parent.
pub(super) fn child_command(exe: &Path) -> Command {
    let mut cmd = Command::new(exe);
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .env(EnvVar::IpcEvents.name(), "1")
        .env(EnvVar::ParentOwnsSelfCheck.name(), "1");
    cmd
}

/// #153: when K+ children fail with the SAME error class before any success, surface ONE representative excerpt instead of a silent wait then a flood of identical ✗ cards (the field.
pub(super) fn error_class(msg: &str) -> String {
    let mask_token = |tok: &str| -> String {
        if tok.chars().any(|c| c.is_ascii_digit()) {
            "#".to_string()
        } else {
            tok.to_string()
        }
    };
    let mut out = String::with_capacity(msg.len());
    let mut run = String::new();
    for c in msg.chars() {
        if c.is_ascii_alphanumeric() {
            run.push(c);
        } else {
            if !run.is_empty() {
                out.push_str(&mask_token(&run));
                run.clear();
            }
            out.push(c);
        }
    }
    if !run.is_empty() {
        out.push_str(&mask_token(&run));
    }
    out.split_whitespace().collect::<Vec<_>>().join(" ")
}

pub(super) fn representative_error(
    failed: &[(String, String)],
    any_success: bool,
    threshold: usize,
) -> Option<String> {
    if any_success || failed.len() < threshold {
        return None;
    }
    let mut counts: BTreeMap<String, (usize, String)> = BTreeMap::new();
    for (_, msg) in failed {
        let m = msg.trim();
        if m.is_empty() {
            continue;
        }
        let e = counts.entry(error_class(m)).or_insert((0, m.to_string()));
        e.0 += 1;
    }
    let (n, sample) = counts.into_values().max_by_key(|(n, _)| *n)?;
    if n < threshold {
        return None;
    }
    let more = failed.len() - n;
    let tail = if more > 0 {
        format!(" (and {more} more child failure(s), not all this class)")
    } else {
        format!(" (all {n} children failed alike)")
    };
    Some(format!(
        "\n  ⚠ {n} children failed with the same error before any succeeded — \
         representative:\n      {sample}{tail}\n      (full per-child stderr follows at batch end)\n"
    ))
}

/// The failure of a parent that cannot name its own binary to spawn children from.
fn executable_unresolved(e: std::io::Error) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::CLI_EXECUTABLE_UNRESOLVED,
        format!(
            "failed to resolve rivet executable for child processes: {:#}",
            e
        ),
    )
}

/// Build the parent's final result from the children's outcomes.
fn aggregate_child_result(failures: &[String], child_exit_codes: &[i32]) -> anyhow::Result<()> {
    if failures.is_empty() {
        return Ok(());
    }
    let msg = failures.join("; ");
    match worst_exit_code(child_exit_codes) {
        Some(code) => Err(anyhow::Error::from(crate::error::PreclassifiedExit(code)).context(msg)),
        None => Err(crate::error::coded(
            crate::error::codes::RUN_UNITS_FAILED,
            msg.clone(),
        )),
    }
}

/// The most stop-worthy class among failed children's codes.
fn worst_exit_code(codes: &[i32]) -> Option<i32> {
    use crate::error::ExitClass;
    codes
        .iter()
        .map(|&c| ExitClass::from_code(c).unwrap_or(ExitClass::Internal))
        .max_by_key(|k| k.stop_rank())
        .map(ExitClass::code)
}

/// Best-effort reaping of subprocess-export children when the parent receives a targeted SIGTERM/SIGINT.
#[cfg(unix)]
mod child_reaper {
    use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};

    /// Far above any real export fan-out; the registry is fixed so the handler touches no allocator.
    const CAP: usize = 512;
    /// The value of a slot that holds no child.
    const EMPTY: i32 = 0;
    static SLOTS: [AtomicI32; CAP] = [const { AtomicI32::new(EMPTY) }; CAP];
    static INSTALLED: AtomicBool = AtomicBool::new(false);

    /// Record a live child PID so the handler can signal it.
    pub(super) fn register(pid: u32) {
        if seeded!("children-orphaned-on-sigterm", true, false) {
            return;
        }
        let Ok(pid) = i32::try_from(pid) else {
            return;
        };
        for slot in &SLOTS {
            if slot
                .compare_exchange(EMPTY, pid, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return;
            }
        }
        log::debug!("child_reaper: registry full ({CAP}); pid {pid} not tracked");
    }

    /// Clear a PID once the parent has `wait`ed it — so a future PID reuse can never be signalled by a late crash.
    pub(super) fn deregister(pid: u32) {
        let Ok(pid) = i32::try_from(pid) else {
            return;
        };
        for slot in &SLOTS {
            if slot
                .compare_exchange(pid, EMPTY, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return;
            }
        }
    }

    /// A slot holds a child while it is not the empty marker.
    fn holds_child(pid: i32) -> bool {
        pid != EMPTY
    }

    extern "C" fn handle(sig: libc::c_int) {
        for slot in &SLOTS {
            let pid = slot.load(Ordering::Acquire);
            if holds_child(pid) {
                #[expect(
                    unsafe_code,
                    reason = "a signal handler may only call async-signal-safe libc"
                )]
                // SAFETY: `kill` is async-signal-safe and takes a plain PID, no pointer.
                unsafe {
                    libc::kill(pid, libc::SIGTERM)
                };
            }
        }
        #[expect(
            unsafe_code,
            reason = "a signal handler may only call async-signal-safe libc"
        )]
        // SAFETY: `signal` and `raise` are async-signal-safe and take no pointer.
        unsafe {
            libc::signal(sig, libc::SIG_DFL);
            libc::raise(sig);
        }
    }

    /// Install the SIGTERM/SIGINT handler exactly once for the parent process.
    #[expect(unsafe_code, reason = "sigaction has no safe spelling")]
    pub(super) fn install_once() {
        if INSTALLED.swap(true, Ordering::SeqCst) {
            return;
        }
        #[expect(clippy::as_conversions)]
        // SAFETY: `sigaction` is given a zeroed, fully initialised struct and `handle` is async-signal-safe.
        unsafe {
            let mut act: libc::sigaction = std::mem::zeroed();
            act.sa_sigaction = handle as extern "C" fn(libc::c_int) as libc::sighandler_t;
            libc::sigemptyset(&raw mut act.sa_mask);
            act.sa_flags = 0;
            libc::sigaction(libc::SIGTERM, &raw const act, std::ptr::null_mut());
            libc::sigaction(libc::SIGINT, &raw const act, std::ptr::null_mut());
        }
    }

    #[cfg(test)]
    mod tests {
        use crate::pipeline::parallel_children::child_reaper;

        /// Only the empty marker is a free slot.
        #[test]
        fn only_the_empty_marker_is_a_free_slot() {
            assert!(!child_reaper::holds_child(child_reaper::EMPTY));
            assert!(child_reaper::holds_child(1));
            assert!(child_reaper::holds_child(i32::MAX));
        }

        /// After the install neither stop signal ends the process the default way.
        #[test]
        #[expect(unsafe_code, reason = "sigaction has no safe spelling")]
        fn an_installed_reaper_answers_both_stop_signals() {
            let held = |sig| {
                // SAFETY: a null new action only reads the current one into a zeroed, fully initialised struct.
                unsafe {
                    let mut act: libc::sigaction = std::mem::zeroed();
                    libc::sigaction(sig, std::ptr::null(), &raw mut act);
                    act.sa_sigaction
                }
            };
            child_reaper::install_once();
            for sig in [libc::SIGTERM, libc::SIGINT] {
                assert_ne!(held(sig), libc::SIG_DFL, "signal {sig}");
            }
        }

        /// A registered pid holds a slot until it is deregistered.
        #[test]
        fn a_registered_pid_holds_a_slot_until_deregistered() {
            const PID: i32 = 4_194_301;
            let held = || {
                child_reaper::SLOTS
                    .iter()
                    .map(|s| s.load(std::sync::atomic::Ordering::Acquire))
                    .any(|v| v == PID && child_reaper::holds_child(v))
            };
            let pid = u32::try_from(PID).unwrap();
            child_reaper::register(pid);
            assert!(held());
            child_reaper::deregister(pid);
            assert!(!held());
        }
    }
}

#[cfg(not(unix))]
mod child_reaper {
    pub(super) fn register(_pid: u32) {}
    pub(super) fn deregister(_pid: u32) {}
    pub(super) fn install_once() {}
}

/// The global flags a child inherits from this process; every other global flag is the parent's alone.
pub const FORWARDED_GLOBALS: &[&str] = &["--no-notify", "--lock-wait"];

/// The argv that hands the global `flag` on as this process holds it.
fn forwarded(flag: &str) -> Vec<String> {
    match flag {
        "--no-notify" if crate::notify::silenced() => vec![flag.to_string()],
        "--lock-wait" => vec![flag.to_string(), crate::state::lock_wait_s().to_string()],
        _ => Vec::new(),
    }
}

/// The argv of the forwarded global flags, as this process holds them.
fn forwarded_globals() -> Vec<String> {
    FORWARDED_GLOBALS
        .iter()
        .flat_map(|f| forwarded(f))
        .collect()
}

#[cfg(all(test, unix))]
mod children_tests {
    use crate::config::Config;
    use crate::pipeline::parallel_children::{Children, Failed, at_once};
    use crate::pipeline::parent_ui::{ChildWaitStatus, UiMessage};

    /// A shell child that runs `script`.
    fn shell(script: &str) -> std::io::Result<std::process::Child> {
        std::process::Command::new("sh")
            .args(["-c", script])
            .spawn()
    }

    /// How many children a MySQL run of `tables` tables and `streams` endless CDC streams holds at once.
    fn held(tables: usize, streams: usize) -> crate::error::Result<usize> {
        let to = "format: parquet, destination: {type: local, path: ./out}";
        let mut yaml = String::from("source: {type: mysql, url: \"mysql://h/d\"}\nexports:\n");
        for i in 0..tables {
            yaml += &format!("  - {{name: t{i}, table: t{i}, {to}}}\n");
        }
        for i in 0..streams {
            yaml += &format!(
                "  - {{name: s{i}, table: s{i}, mode: cdc, cdc: {{until_current: false, checkpoint: ./s{i}, server_id: {}}}, {to}}}\n",
                i + 10
            );
        }
        let config = Config::from_yaml(&yaml)?;
        Ok(at_once(&config.exports.iter().collect::<Vec<_>>()))
    }

    /// A run holds sixteen children at once, a smaller one all of its own.
    #[test]
    fn a_run_holds_at_most_sixteen_children_at_once() {
        assert_eq!(
            [1, 15, 16, 17, 150].map(|n| held(n, 0).unwrap()),
            [1, 15, 16, 16, 16]
        );
    }

    /// A stream that ends only when it is stopped takes no slot, so it keeps no other export waiting.
    #[test]
    fn an_endless_stream_takes_no_slot() {
        let held = [(0, 20), (150, 3), (2, 1)].map(|(t, s)| held(t, s).unwrap());
        assert_eq!(held, [20, 19, 3]);
    }

    /// The child past the slots waits for whichever ends first, not for the first one started.
    #[test]
    fn the_next_child_starts_when_any_one_ends() {
        let mut children = Children::of(2);
        assert!(children.before_the_next().is_none());
        children.watch("large".into(), shell("sleep 2").unwrap(), Vec::new());
        assert!(children.before_the_next().is_none(), "a slot is free");
        children.watch("small".into(), shell("exit 0").unwrap(), Vec::new());
        let (name, status) = children.before_the_next().unwrap();
        assert_eq!((name.as_str(), status.unwrap().success()), ("small", true));
        assert!(children.before_the_next().is_none(), "its slot is free");
        assert_eq!(children.next_ended().unwrap().0, "large");
        assert!(children.next_ended().is_none(), "every child has ended");
    }

    /// Each child's end closes its card; a failed one leaves its reason and its exit code.
    #[test]
    fn a_failed_child_leaves_its_reason_and_code() {
        let (tx, cards) = std::sync::mpsc::channel();
        let mut failed = Failed::default();
        for (name, script) in [("a", "exit 0"), ("b", "exit 3"), ("c", "kill -9 $$")] {
            failed.settle(&tx, (name.into(), shell(script).unwrap().wait()));
        }
        failed.settle(&tx, ("d".into(), Err(std::io::Error::other("gone"))));
        drop(tx);
        let reasons: Vec<_> = failed
            .wait_failures
            .iter()
            .map(|(n, w)| format!("{n} {w}"))
            .collect();
        assert_eq!(
            reasons,
            [
                "b exited with status 3",
                "c exited with status signal",
                "d wait failed: gone"
            ]
        );
        assert_eq!(failed.exit_codes, [3]);
        let closed: Vec<bool> = cards
            .iter()
            .map(|m| {
                matches!(
                    m,
                    UiMessage::ChildClosed {
                        wait_status: ChildWaitStatus::Success,
                        ..
                    }
                )
            })
            .collect();
        assert_eq!(closed, [true, false, false, false]);
    }
}

#[cfg(test)]
mod forwarded_tests {
    use crate::pipeline::parallel_children;

    /// The wait is handed on with its seconds; `--no-notify` only when this process was given it.
    #[test]
    fn each_forwarded_global_is_handed_on_as_this_process_holds_it() {
        crate::notify::silence();
        assert_eq!(parallel_children::forwarded("--no-notify"), ["--no-notify"]);
        let wait = parallel_children::forwarded("--lock-wait");
        assert_eq!(wait[0], "--lock-wait");
        assert_eq!(wait[1], crate::state::lock_wait_s().to_string());
        assert_eq!(
            parallel_children::forwarded("--no-notify").is_empty(),
            !crate::notify::silenced()
        );
        assert!(parallel_children::forwarded("--json-errors").is_empty());
    }

    /// In a process of its own: the wait set by `--lock-wait` is read back and handed on, and `--no-notify` only once this process is silenced.
    #[test]
    fn the_forwarded_globals_are_what_this_process_was_given() {
        const MARK: &str = "rivet_forwarded_globals_child_marker";
        if std::env::args().any(|a| a == MARK) {
            crate::state::set_lock_wait(7);
            assert_eq!(crate::state::lock_wait_s(), 7);
            assert_eq!(parallel_children::forwarded_globals(), ["--lock-wait", "7"]);
            crate::notify::silence();
            assert_eq!(
                parallel_children::forwarded_globals(),
                ["--no-notify", "--lock-wait", "7"]
            );
            return;
        }
        let out = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "pipeline::parallel_children::forwarded_tests::the_forwarded_globals_are_what_this_process_was_given",
                "--skip",
                MARK,
            ])
            .output()
            .unwrap();
        assert!(
            out.status.success() && String::from_utf8_lossy(&out.stdout).contains("1 passed"),
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    }
}

#[cfg(test)]
mod foreign_counter_tests {
    use crate::pipeline::parent_ui;

    use crate::pipeline::ipc::ChildEvent;
    use crate::pipeline::parallel_children::adopt_child_event;

    /// The process boundary MUST still fold the child's retry counter.
    #[test]
    fn a_child_processs_finished_line_folds_its_foreign_retry_counter() {
        let _serial = parent_ui::retry_counter_test_lock()
            .lock()
            .unwrap_or_else(|p| p.into_inner());

        let line = |name: &str, dest_retries: u64| {
            serde_json::to_string(&ChildEvent::Finished {
                export_name: name.into(),
                run_id: format!("{name}_20260814T000000"),
                status: "success".into(),
                total_rows: 10,
                files_produced: 1,
                bytes_written: 100,
                duration_ms: 5,
                peak_rss_mb: 7,
                error_message: None,
                dest_retries,
                bytes_read: 0,
                mode: "full".into(),
            })
            .unwrap()
        };

        let before = crate::destination::transient_retries_total();
        for (name, n) in [("orders", 3u64), ("events", 4u64)] {
            let ev =
                adopt_child_event(&line(name, n), &mut 0).expect("child wire format must parse");
            assert!(matches!(ev, ChildEvent::Finished { .. }));
        }
        let grew_by = crate::destination::transient_retries_total() - before;
        assert!(
            grew_by >= 7,
            "both children's foreign counters must be folded (grew by {grew_by}, want >= 7)"
        );
    }

    /// One child's `Finished` lines each carry its CUMULATIVE process counter, so the parent adds only the growth since that child's previous line.
    #[test]
    fn one_childs_cumulative_counter_is_folded_once_across_its_finished_lines() {
        let _serial = parent_ui::retry_counter_test_lock()
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let before = crate::destination::transient_retries_total();
        let mut seen = 0;
        for (name, cumulative) in [
            ("pg_cdc__snapshot_items", 1_000u64),
            ("pg_cdc", 1_500),
            ("pg_cdc", 1_200),
        ] {
            let line = serde_json::to_string(&ChildEvent::Finished {
                export_name: name.into(),
                run_id: format!("{name}_run"),
                status: "success".into(),
                total_rows: 10,
                files_produced: 1,
                bytes_written: 100,
                duration_ms: 5,
                peak_rss_mb: 7,
                error_message: None,
                dest_retries: cumulative,
                bytes_read: 0,
                mode: "full".into(),
            })
            .unwrap();
            adopt_child_event(&line, &mut seen).expect("child wire format must parse");
        }
        assert_eq!(seen, 1_500, "the child's record is its highest value");
        let grew_by = crate::destination::transient_retries_total() - before;
        assert!(
            (1_500..1_550).contains(&grew_by),
            "the child's retries are its highest cumulative value, 1500 (grew by {grew_by})"
        );
    }

    /// A line the child could not have written is rejected BEFORE the fold (the `?` in `adopt_child_event`), so the reader keeps going and the counter is untouched.
    #[test]
    fn an_unparsable_line_is_rejected_before_the_fold() {
        let mut seen = 0;
        assert!(adopt_child_event("{not json", &mut seen).is_err());
        assert!(adopt_child_event(r#"{"type":"nope"}"#, &mut seen).is_err());
        assert_eq!(seen, 0, "a rejected line moves no child's record");
    }
}

#[cfg(test)]
mod exit_propagation_tests {
    use crate::error::{ExitClass, classify_exit};
    use crate::pipeline::parallel_children::{aggregate_child_result, worst_exit_code};

    #[test]
    fn worst_code_prefers_data_integrity_over_drift_and_generic() {
        assert_eq!(worst_exit_code(&[1, 4, 3, 2]), Some(3));
        assert_eq!(worst_exit_code(&[1, 4, 2]), Some(4));
        assert_eq!(worst_exit_code(&[1, 2]), Some(2));
        assert_eq!(worst_exit_code(&[1, 1]), Some(1));
        assert_eq!(worst_exit_code(&[]), None);
    }

    #[test]
    fn a_refused_or_internal_child_outranks_a_retryable_one() {
        assert_eq!(worst_exit_code(&[5, 2]), Some(5));
        assert_eq!(worst_exit_code(&[1, 5]), Some(5));
        assert_eq!(worst_exit_code(&[6, 2]), Some(6));
        assert_eq!(worst_exit_code(&[3, 6, 5]), Some(3));
    }

    #[test]
    fn a_panicked_child_exit_101_is_reported_as_internal_not_passed_through() {
        assert_eq!(worst_exit_code(&[1, 101]), Some(6));
        assert_eq!(worst_exit_code(&[2, 101]), Some(6));
        assert_eq!(worst_exit_code(&[3, 101]), Some(3));
    }

    #[test]
    fn child_data_integrity_exit_3_is_not_downgraded_to_1() {
        let failures = vec!["export 'a' exited with status 3".to_string()];
        let err = aggregate_child_result(&failures, &[3]).unwrap_err();
        assert_eq!(
            classify_exit(&err),
            ExitClass::DataIntegrity.code(),
            "a child's data-integrity exit must survive to the parent's exit code"
        );
    }

    #[test]
    fn child_schema_drift_exit_4_survives() {
        let failures = vec!["export 'a' exited with status 4".to_string()];
        let err = aggregate_child_result(&failures, &[4]).unwrap_err();
        assert_eq!(classify_exit(&err), ExitClass::SchemaDrift.code());
    }

    #[test]
    fn generic_only_children_stay_generic_1() {
        let failures = vec!["export 'a' exited with status 1".to_string()];
        let err = aggregate_child_result(&failures, &[1]).unwrap_err();
        assert_eq!(classify_exit(&err), ExitClass::Generic.code());
    }

    #[test]
    fn no_failures_is_ok() {
        assert!(aggregate_child_result(&[], &[]).is_ok());
    }
}

fn render_child_stderr(
    exports: &[&ExportConfig],
    buffers: &BTreeMap<String, Vec<String>>,
    truncated: &BTreeMap<String, usize>,
) -> String {
    let any = exports
        .iter()
        .any(|e| buffers.get(&e.name).is_some_and(|v| !v.is_empty()));
    if !any {
        return String::new();
    }
    let mut out = String::new();
    out.push('\n');
    out.push_str("  child stderr (captured to keep the live card stack stable):\n");
    for export in exports {
        let Some(lines) = buffers.get(&export.name) else {
            continue;
        };
        if lines.is_empty() {
            continue;
        }
        out.push_str(&format!(
            "  ── {} ──\n",
            crate::redact::one_line(&export.name)
        ));
        for line in lines {
            out.push_str("    | ");
            out.push_str(line);
            out.push('\n');
        }
        if let Some(extra) = truncated.get(&export.name) {
            out.push_str(&format!(
                "    | … (truncated, {} more line(s) dropped)\n",
                extra
            ));
        }
    }
    out
}

/// Whether a child of a run of `exports` exports shares the server counters with sibling processes.
fn has_siblings(exports: usize) -> bool {
    exports > 1
}

#[cfg(test)]
mod tests {
    use crate::pipeline::parallel_children::{
        ChildFlags, child_flags, has_siblings, render_child_stderr,
    };
    use crate::pipeline::parent_ui::sanitize_terminal;
    use std::collections::BTreeMap;

    /// One export runs alone; two or more run as siblings.
    #[test]
    fn a_child_has_siblings_only_beside_another_export() {
        assert!(!has_siblings(0));
        assert!(!has_siblings(1));
        assert!(has_siblings(2));
        assert!(has_siblings(3));
    }

    /// The children of an `apply` get the flags it was given and no other.
    #[test]
    fn an_apply_hands_resume_and_force_to_its_children() {
        let flags = |resume, force| child_flags(ChildFlags::of_apply(resume, force));
        assert!(flags(false, false).is_empty());
        assert_eq!(flags(true, false), ["--resume"]);
        assert_eq!(flags(false, true), ["--force"]);
        assert_eq!(flags(true, true), ["--resume", "--force"]);
    }

    fn make_export(name: &str) -> crate::config::ExportConfig {
        let yaml = format!(
            "name: {name}\nquery: \"SELECT 1\"\nformat: parquet\ndestination:\n  type: local\n  path: /tmp\n"
        );
        serde_yaml_ng::from_str(&yaml).expect("parse test ExportConfig")
    }

    #[test]
    fn empty_buffers_returns_empty_string() {
        let exp = make_export("orders");
        let exports = vec![&exp];
        let out = render_child_stderr(&exports, &BTreeMap::new(), &BTreeMap::new());
        assert!(out.is_empty(), "no stderr → empty output, got: {out:?}");
    }

    #[test]
    fn single_export_with_stderr_lines_rendered() {
        let exp = make_export("orders");
        let exports = vec![&exp];
        let mut buffers = BTreeMap::new();
        buffers.insert(
            "orders".to_string(),
            vec!["INFO starting".to_string(), "WARN slow query".to_string()],
        );
        let out = render_child_stderr(&exports, &buffers, &BTreeMap::new());
        assert!(out.contains("── orders ──"), "should have header: {out}");
        assert!(out.contains("INFO starting"), "should have line 1: {out}");
        assert!(out.contains("WARN slow query"), "should have line 2: {out}");
        assert!(out.contains("| "), "lines prefixed with |: {out}");
    }

    #[test]
    fn truncated_count_appended() {
        let exp = make_export("payments");
        let exports = vec![&exp];
        let mut buffers = BTreeMap::new();
        buffers.insert("payments".to_string(), vec!["some line".to_string()]);
        let mut truncated = BTreeMap::new();
        truncated.insert("payments".to_string(), 42usize);
        let out = render_child_stderr(&exports, &buffers, &truncated);
        assert!(
            out.contains("42 more line(s) dropped"),
            "truncation note: {out}"
        );
    }

    #[test]
    fn export_not_in_buffers_is_skipped() {
        let exp = make_export("users");
        let exports = vec![&exp];
        let mut buffers = BTreeMap::new();
        buffers.insert("other".to_string(), vec!["line".to_string()]);
        let out = render_child_stderr(&exports, &buffers, &BTreeMap::new());
        assert!(out.is_empty(), "unrelated export not rendered: {out:?}");
    }

    #[test]
    fn multiple_exports_ordering_matches_exports_slice() {
        let exp_a = make_export("alpha");
        let exp_b = make_export("beta");
        let exports = vec![&exp_a, &exp_b];
        let mut buffers = BTreeMap::new();
        buffers.insert("alpha".to_string(), vec!["line_a".to_string()]);
        buffers.insert("beta".to_string(), vec!["line_b".to_string()]);
        let out = render_child_stderr(&exports, &buffers, &BTreeMap::new());
        let pos_a = out.find("alpha").expect("alpha in output");
        let pos_b = out.find("beta").expect("beta in output");
        assert!(pos_a < pos_b, "alpha rendered before beta");
    }

    #[test]
    fn export_with_empty_lines_vec_not_rendered() {
        let exp = make_export("events");
        let exports = vec![&exp];
        let mut buffers = BTreeMap::new();
        buffers.insert("events".to_string(), vec![]);
        let out = render_child_stderr(&exports, &buffers, &BTreeMap::new());
        assert!(out.is_empty(), "empty lines vec → no output: {out:?}");
    }

    /// SEC V9 (CWE-150): a child stderr line carrying ANSI/OSC escape bytes is sanitised by the capture thread (`sanitize_terminal`) before it lands in the buffer, so the rendered block re-emitted to the operator's terminal holds no raw terminal-control bytes.
    #[test]
    fn captured_child_stderr_escapes_stripped_before_render() {
        let dangerous = |s: &str| -> Vec<char> {
            s.chars()
                .filter(|&c| {
                    let cp = u32::from(c);
                    (cp <= 0x1f && c != '\t' && c != '\n')
                        || cp == 0x7f
                        || (0x80..=0x9f).contains(&cp)
                })
                .collect()
        };
        let exp = make_export("orders");
        let exports = vec![&exp];
        let raw = "ERROR \u{1b}]0;pwned\u{07}\u{1b}[2Jboom";
        let mut buffers = BTreeMap::new();
        buffers.insert("orders".to_string(), vec![sanitize_terminal(raw)]);
        let out = render_child_stderr(&exports, &buffers, &BTreeMap::new());
        assert!(
            dangerous(&out).is_empty(),
            "child stderr render leaked control bytes: {out:?}"
        );
        assert!(out.contains("pwned") && out.contains("boom"));
    }
}

#[cfg(test)]
mod representative_tests {
    use crate::pipeline::parallel_children::{error_class, representative_error};

    /// #197 (roast 2026-08-09): direct exact-string coverage of error_class, the pure class-key masker.
    #[test]
    fn error_class_masks_variable_tokens_exactly() {
        assert_eq!(error_class("token for host-42"), "token for host-#");
        assert_eq!(
            error_class("dir /tmp/rivet-stage-aB3xQ9k: denied"),
            "dir /tmp/rivet-stage-#: denied"
        );
        assert_eq!(error_class("plain words only"), "plain words only");
        assert_eq!(error_class("ends here"), "ends here");
        assert_eq!(error_class("a b"), "a b");
        assert_eq!(error_class("two   spaces"), "two spaces");
    }

    #[test]
    fn representative_collapses_a_common_mode_failure() {
        let failed: Vec<(String, String)> = (0..70)
            .map(|i| {
                (
                    format!("t{i}"),
                    format!("Error: could not obtain token for host-{i}"),
                )
            })
            .collect();
        let banner = representative_error(&failed, false, 3).expect("common-mode → banner");
        assert!(banner.contains("70 children failed"), "{banner}");
        assert!(banner.contains("could not obtain token"), "{banner}");
    }

    #[test]
    fn representative_suppressed_on_mixed_or_below_threshold() {
        let two: Vec<(String, String)> = (0..2)
            .map(|i| (format!("t{i}"), "Error: x".into()))
            .collect();
        assert!(
            representative_error(&two, false, 3).is_none(),
            "below threshold"
        );
        let many: Vec<(String, String)> = (0..10)
            .map(|i| (format!("t{i}"), "Error: x".into()))
            .collect();
        assert!(
            representative_error(&many, true, 3).is_none(),
            "a batch with a success is not a common-mode failure"
        );
    }

    /// #153 D2 (roast 2026-08-09): a per-child RANDOM ALPHANUMERIC token (a staging-dir suffix, a hex id) must not defeat the common-mode banner.
    #[test]
    fn representative_collapses_random_alphanumeric_suffixes() {
        let failed: Vec<(String, String)> = (0..40)
            .map(|i| {
                let a = char::from(b'a' + u8::try_from(i % 20).unwrap());
                let b = char::from(b'A' + u8::try_from((i * 3) % 20).unwrap());
                let suffix = format!("{a}{i}x{b}{}k", i * 7 + 3);
                (
                    format!("child{i}"),
                    format!("Error: could not create staging dir /tmp/rivet-stage-{suffix}: Permission denied (os error 13)"),
                )
            })
            .collect();
        let banner = representative_error(&failed, false, 3)
            .expect("random suffixes must still collapse to ONE common-mode class");
        assert!(banner.contains("40 children failed"), "{banner}");
    }

    #[test]
    fn representative_picks_the_dominant_class_when_mixed() {
        let mut failed: Vec<(String, String)> = (0..8)
            .map(|i| (format!("a{i}"), format!("Error: token for host-{i}")))
            .collect();
        failed.push(("b".into(), "Error: disk full".into()));
        let banner = representative_error(&failed, false, 3).unwrap();
        assert!(
            banner.contains("8 children failed"),
            "dominant class: {banner}"
        );
        assert!(
            banner.contains("more child failure(s)"),
            "names the tail: {banner}"
        );
    }

    #[test]
    fn unclassified_child_failures_and_an_unresolved_executable_carry_their_codes() {
        use crate::pipeline::parallel_children::{aggregate_child_result, executable_unresolved};
        let err = aggregate_child_result(&["orders: boom".to_string()], &[]).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_RUN_UNITS_FAILED", 1);
        assert_eq!(format!("{err}"), "orders: boom");
        let err = executable_unresolved(std::io::Error::other("no such file"));
        crate::error::assert_coded(&err, "RIVET_CLI_EXECUTABLE_UNRESOLVED", 1);
    }
}
