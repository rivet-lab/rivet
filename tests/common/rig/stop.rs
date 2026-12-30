//! STOP — a run stopped from outside (docs/sabotage-matrix.yaml, the `sigkill_*`, `graceful_*` and
//! `dead_owner_*` rows): parked at a point the test can see, sent one signal, reaped, and read for
//! what it left. A primitive panics unless the run was parked there and alive when the signal went,
//! so a cell cannot grade a run nobody stopped. [`Rig::stopped_then_run`] is the one grade after it:
//! the stop is not a success, and the next run delivers the source (the default oracle) or gives
//! the same coded refusal twice. [`graceful_is_worse`] holds a SIGTERM or SIGINT to the SIGKILL of
//! the same point.

use crate::common::rig::sabotage::Survived;
use crate::common::rig::*;
use crate::common::signal::signal_pid;
use rustix::process::Signal;

/// The signal that stops the run.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Stop {
    /// SIGKILL: no handler, no destructor.
    Kill,
    /// SIGTERM: a scheduler timeout, `docker stop`, a pod eviction.
    Term,
    /// SIGINT: Ctrl-C.
    Int,
}

impl Stop {
    /// The signal.
    fn signal(self) -> Signal {
        match self {
            Stop::Kill => Signal::KILL,
            Stop::Term => Signal::TERM,
            Stop::Int => Signal::INT,
        }
    }
}

/// A process held still by SIGSTOP; dropping this sends SIGCONT, on a panic too.
pub struct Held(u32);

impl Held {
    /// Stop the child `pid` this test started and wait until none of its threads runs.
    pub fn stop(pid: u32) -> Self {
        signal_pid(pid, Signal::STOP)
            .unwrap_or_else(|e| panic!("SIGSTOP was not delivered to {pid}: {e}"));
        let held = Self(pid);
        let t0 = std::time::Instant::now();
        while !stands_still(pid) {
            assert!(
                t0.elapsed() < std::time::Duration::from_secs(30),
                "fixture: {pid} still runs 30 s after SIGSTOP"
            );
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        held
    }
}

/// Whether each thread of the process `pid` is stopped or gone; off Linux, where no `/proc` says it, true.
fn stands_still(pid: u32) -> bool {
    let Ok(threads) = std::fs::read_dir(format!("/proc/{pid}/task")) else {
        return true;
    };
    threads.flatten().all(|thread| {
        std::fs::read_to_string(thread.path().join("stat")).map_or(true, |stat| {
            let state = stat.rsplit(") ").next().unwrap_or_default();
            state.starts_with(['T', 'Z', 'X'])
        })
    })
}

impl Drop for Held {
    fn drop(&mut self) {
        let _ = signal_pid(self.0, Signal::CONT);
    }
}

/// Where the run is parked when the signal arrives: `RIVET_TEST_BLOCK_AT=before_commit_rename`, a stream at its own pause point.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Parked {
    /// Its first part is staged and no part is committed.
    FirstPartStaged,
    /// A part is committed and the next one is staged.
    APartCommitted,
    /// Both workers of a `parallel: 2` run have a part staged and no part is committed.
    BothWorkersStaged,
    /// A CDC run holds a durable part its source was not told of.
    PartUnacknowledged,
    /// A PostgreSQL run has its snapshot open and has read nothing.
    SnapshotOpen,
    /// At this named point of `crates/rivet-core/src/test_hook.rs`.
    Point(&'static str),
}

impl Parked {
    /// The `RIVET_TEST_PAUSE_AT` point the run announces itself held at, `None` where the staged files show it.
    fn announced(self) -> Option<&'static str> {
        match self {
            Parked::PartUnacknowledged => Some("cdc_after_parts_before_ack"),
            Parked::SnapshotOpen => Some("pg_after_snapshot_open"),
            Parked::Point(point) => Some(point),
            Parked::FirstPartStaged | Parked::APartCommitted | Parked::BothWorkersStaged => None,
        }
    }
}

impl Parked {
    /// Whether the run held here has already delivered its export: the cursor is stored after the manifest and `_SUCCESS`.
    fn delivered(self) -> bool {
        self == Parked::Point("after_cursor_commit")
    }
}

/// What a stopped run left.
#[derive(Clone, Debug, PartialEq)]
pub struct Left {
    /// Its exit code; `None` when the signal ended it.
    pub exit: Option<i32>,
    /// The signal that ended it, if one did.
    pub signal: Option<i32>,
    /// Committed part files in the destination.
    pub parts: usize,
    /// Staged `.tmp` files in the destination.
    pub staged: usize,
    /// Whether the stopped run wrote `_SUCCESS`.
    pub success: bool,
    /// `run_status` rows the stopped process opened that are still `running`.
    pub running: i64,
    /// Rows of the export's run lease (Postgres state; SQLite holds it by `flock`).
    pub leases: i64,
}

/// A stopped run and how the next run ended.
#[derive(Clone, Debug, PartialEq)]
pub struct StoppedRun {
    pub left: Left,
    pub next: Survived,
}

/// Why `left` is not what a stopped run may leave, else `None`.
pub(crate) fn not_a_stop(left: &Left, how: Stop) -> Option<String> {
    let class = match (left.exit, left.signal) {
        (None, Some(s)) if s == how.signal().as_raw() => None,
        (Some(c), None) if (1..=5).contains(&c) || c == 128 + how.signal().as_raw() => None,
        (Some(0), _) => Some("exited 0: a stopped run reported success".to_string()),
        (exit, signal) => Some(format!(
            "ended outside the exit-class table (exit {exit:?}, signal {signal:?})"
        )),
    };
    class.or_else(|| {
        left.success
            .then(|| "left `_SUCCESS` over an export it did not finish".to_string())
    })
}

/// Why a graceful stop left a worse state than the SIGKILL of the same point, else `None`.
pub fn graceful_is_worse(graceful: &StoppedRun, killed: &StoppedRun) -> Option<String> {
    let (g, k) = (&graceful.left, &killed.left);
    let more = |what: &str, g: i64, k: i64| {
        (g > k).then(|| format!("left {g} {what}, the SIGKILL left {k}"))
    };
    more(
        "staged `.tmp` file(s)",
        i64::try_from(g.staged).unwrap(),
        i64::try_from(k.staged).unwrap(),
    )
    .or_else(|| more("`running` run_status row(s)", g.running, k.running))
    .or_else(|| more("run lease row(s)", g.leases, k.leases))
    .or_else(|| {
        (killed.next == Survived::Delivered && graceful.next != Survived::Delivered)
            .then(|| "the next run was refused, after the SIGKILL it delivered".to_string())
    })
}

/// The count of `running` run_status rows of the export that the process `pid` opened (a run id ends in `_<pid>`).
pub(crate) fn its_running_rows(pid: u32) -> String {
    let tail = format!("_{pid}");
    format!(
        "SELECT COUNT(*) FROM run_status WHERE status = 'running' AND export_name = '{{export}}' \
         AND substr(run_id, length(run_id) - {} + 1) = '{tail}'",
        tail.len()
    )
}

/// Why a run seen with `parts` committed and `staged` staged files is not parked at `at` yet, else `None`.
pub(crate) fn not_parked(at: Parked, parts: usize, staged: usize) -> Option<&'static str> {
    match at {
        Parked::FirstPartStaged | Parked::BothWorkersStaged if parts > 0 => {
            Some("a part is committed already")
        }
        Parked::APartCommitted if parts == 0 => Some("no part is committed"),
        Parked::PartUnacknowledged => (parts == 0).then_some("no part is durable"),
        Parked::Point(_) => None,
        Parked::SnapshotOpen => (parts + staged > 0).then_some("a part is written already"),
        _ if staged == 0 => Some("no part is staged"),
        Parked::BothWorkersStaged => (staged < 2).then_some("one worker alone has a part staged"),
        Parked::FirstPartStaged | Parked::APartCommitted => None,
    }
}

impl Rig {
    /// Committed parts and staged `.tmp` files of this rig's local destination.
    fn parts_and_staged(&self) -> (usize, usize) {
        let files = crate::common::runner::files_under(&self.out_dir());
        let ending = |tail: &str| {
            files
                .iter()
                .filter(|f| f.to_string_lossy().ends_with(tail))
                .count()
        };
        (ending(".parquet"), ending(".tmp"))
    }

    /// The environment that holds a CDC run for `ms` once a part is durable and not yet acknowledged, and whether a run is held there now.
    pub fn held_with_a_part_unacknowledged(
        &self,
        ms: u64,
    ) -> ([(&'static str, String); 2], impl Fn(&Rig) -> bool + use<>) {
        self.held_at("cdc_after_parts_before_ack", ms)
    }

    /// The environment that holds a run for `ms` at the pause point `point`, and whether a run is held there now.
    pub fn held_at(
        &self,
        point: &str,
        ms: u64,
    ) -> ([(&'static str, String); 2], impl Fn(&Rig) -> bool + use<>) {
        let marker = self.config_path().with_file_name("held.marker");
        let _ = std::fs::remove_file(&marker);
        let envs = [
            ("RIVET_TEST_PAUSE_AT", format!("{point}:{ms}")),
            ("RIVET_TEST_PAUSE_MARKER", marker.display().to_string()),
        ];
        (envs, move |_: &Rig| marker.is_file())
    }

    /// Start `rivet run` with `extra` arguments and `envs`, park it at `at`, send `how` and reap it; panics unless it was parked there and alive when the signal went.
    pub fn stopped(&self, at: Parked, how: Stop, extra: &[&str], envs: &[(&str, &str)]) -> Left {
        use std::os::unix::process::ExitStatusExt as _;
        const WINDOW_MS: u64 = 4000;
        let block_ms = match at {
            Parked::FirstPartStaged | Parked::BothWorkersStaged => "600000".to_string(),
            Parked::APartCommitted
            | Parked::PartUnacknowledged
            | Parked::SnapshotOpen
            | Parked::Point(_) => WINDOW_MS.to_string(),
        };
        let marked = || {
            let marker = std::fs::metadata(self.out_dir().join("_SUCCESS")).ok()?;
            marker.modified().ok()
        };
        let marked_before = marked();
        let (held, is_held) = self.held_at(at.announced().unwrap_or_default(), WINDOW_MS);
        let announced = at.announced().is_some();
        let mut envs = envs.to_vec();
        if announced {
            envs.extend(held.iter().map(|(name, value)| (*name, value.as_str())));
        } else {
            envs.push(("RIVET_TEST_BLOCK_AT", "before_commit_rename"));
            envs.push(("RIVET_TEST_BLOCK_MS", &block_ms));
        }
        let mut run = self.spawn_mid_run_args(extra, &envs, |rig| {
            let (parts, staged) = rig.parts_and_staged();
            not_parked(at, parts, staged).is_none() && (!announced || is_held(rig))
        });
        let seen = std::time::Instant::now();
        assert!(
            run.try_wait().expect("try_wait").is_none(),
            "stop: the run ended before the signal"
        );
        let pid = run.id();
        signal_pid(pid, how.signal())
            .unwrap_or_else(|e| panic!("stop: the signal was not delivered: {e}"));
        assert!(
            seen.elapsed().as_millis() < u128::from(WINDOW_MS / 2),
            "stop: the signal went {:?} after the run was seen parked, past half its window",
            seen.elapsed()
        );
        let status = run.wait().expect("reap the stopped run");
        let (parts, staged) = self.parts_and_staged();
        Left {
            exit: status.code(),
            signal: status.signal(),
            parts,
            staged,
            success: marked().is_some_and(|at| Some(at) != marked_before),
            running: self.state_count(&its_running_rows(pid)),
            leases: self.state_count(&format!(
                "SELECT COUNT(*) FROM state_lease WHERE lease_key = '{}'",
                self.lease_key()
            )),
        }
    }

    /// `rivet <args>` held at the named `point` and killed there by SIGKILL; panics unless it was held.
    pub fn killed_at(&self, args: &[&str], point: &str) {
        self.killed_at_env(args, point, &[]);
    }

    /// [`Rig::killed_at`] with `envs` set.
    pub fn killed_at_env(&self, args: &[&str], point: &str, envs: &[(&str, &str)]) {
        use std::os::unix::process::ExitStatusExt as _;
        let (held, is_held) = self.held_at(point, 60_000);
        let held = held.each_ref().map(|(name, value)| (*name, value.as_str()));
        let envs = [envs, &held].concat();
        let mut child = self
            .signalable_command(&self.cli_argv(args), &envs)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .expect("spawn rivet");
        let since = std::time::Instant::now();
        while !is_held(self) {
            let ended = child.try_wait().expect("try_wait");
            let late = since.elapsed().as_secs() > 60;
            if late {
                let _ = child.kill();
            }
            assert!(
                ended.is_none() && !late,
                "fixture: `rivet {}` never reached {point}: {ended:?}",
                args.join(" ")
            );
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        signal_pid(child.id(), Signal::KILL).expect("SIGKILL");
        let status = child.wait().expect("reap the killed process");
        assert_eq!(status.signal(), Some(Signal::KILL.as_raw()), "{status:?}");
    }

    /// [`Rig::stopped`], held to [`not_a_stop`], then `validate`, which refuses a stop that left no manifest, then the next plain run: it delivers the source or gives one coded refusal twice.
    pub fn stopped_then_run(&self, at: Parked, how: Stop, envs: &[(&str, &str)]) -> StoppedRun {
        let left = self.stopped(at, how, &[], envs);
        assert!(
            left.success || !at.delivered(),
            "a run held at {at:?} has no `_SUCCESS` yet: {left:?}"
        );
        let judged = Left {
            success: left.success && !at.delivered(),
            ..left.clone()
        };
        if let Some(why) = not_a_stop(&judged, how) {
            panic!("a run stopped by {how:?} at {at:?} {why}: {left:?}");
        }
        let ended = |file: &str| self.out_dir().join(file).exists();
        if !ended("manifest.json") && !ended("_SUCCESS") {
            self.validate_fails("RIVET_VERIFY_DELIVERY_UNFINISHED");
        }
        let next = self.delivers_or_refuses(&["run"], envs);
        StoppedRun { left, next }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        Left, Parked, Signal, Stop, StoppedRun, Survived, graceful_is_worse, its_running_rows,
        not_a_stop, not_parked,
    };

    fn left(exit: Option<i32>, signal: Option<i32>) -> Left {
        Left {
            exit,
            signal,
            parts: 1,
            staged: 1,
            success: false,
            running: 1,
            leases: 0,
        }
    }

    fn stopped(left: Left, next: Survived) -> StoppedRun {
        StoppedRun { left, next }
    }

    #[test]
    fn a_stop_is_the_signal_itself_or_an_exit_of_the_class_table_and_never_a_success() {
        assert_eq!(
            not_a_stop(&left(None, Some(Signal::KILL.as_raw())), Stop::Kill),
            None
        );
        assert_eq!(not_a_stop(&left(Some(1), None), Stop::Term), None);
        assert_eq!(
            not_a_stop(&left(Some(128 + Signal::INT.as_raw()), None), Stop::Int),
            None
        );
        assert_eq!(
            not_a_stop(&left(Some(0), None), Stop::Term).as_deref(),
            Some("exited 0: a stopped run reported success")
        );
        for other in [
            left(Some(101), None),
            left(None, Some(Signal::SEGV.as_raw())),
        ] {
            let why = not_a_stop(&other, Stop::Term).expect("outside the table");
            assert!(
                why.starts_with("ended outside the exit-class table"),
                "{why}"
            );
        }
        let marked = Left {
            success: true,
            ..left(None, Some(Signal::TERM.as_raw()))
        };
        assert_eq!(
            not_a_stop(&marked, Stop::Term).as_deref(),
            Some("left `_SUCCESS` over an export it did not finish")
        );
    }

    #[test]
    fn a_graceful_stop_is_worse_when_it_leaves_more_or_the_next_run_no_longer_delivers() {
        let killed = stopped(left(None, Some(Signal::KILL.as_raw())), Survived::Delivered);
        let same = stopped(left(None, Some(Signal::TERM.as_raw())), Survived::Delivered);
        assert_eq!(graceful_is_worse(&same, &killed), None);
        let cleaner = Left {
            staged: 0,
            running: 0,
            ..left(Some(1), None)
        };
        assert_eq!(
            graceful_is_worse(&stopped(cleaner, Survived::Delivered), &killed),
            None
        );
        let term = || left(None, Some(Signal::TERM.as_raw()));
        let more = [
            (
                Left {
                    staged: 2,
                    ..term()
                },
                "left 2 staged `.tmp` file(s), the SIGKILL left 1",
            ),
            (
                Left {
                    running: 2,
                    ..term()
                },
                "left 2 `running` run_status row(s), the SIGKILL left 1",
            ),
            (
                Left {
                    leases: 1,
                    ..term()
                },
                "left 1 run lease row(s), the SIGKILL left 0",
            ),
        ];
        for (l, why) in more {
            assert_eq!(
                graceful_is_worse(&stopped(l, Survived::Delivered), &killed).as_deref(),
                Some(why)
            );
        }
        let refused = stopped(
            left(None, Some(Signal::TERM.as_raw())),
            Survived::Refused("Error: [RIVET_X] no".to_string()),
        );
        assert_eq!(
            graceful_is_worse(&refused, &killed).as_deref(),
            Some("the next run was refused, after the SIGKILL it delivered")
        );
        assert_eq!(graceful_is_worse(&refused, &refused), None);
    }

    #[test]
    fn a_run_is_parked_only_with_a_staged_part_and_the_committed_parts_its_point_names() {
        assert_eq!(not_parked(Parked::FirstPartStaged, 0, 1), None);
        assert_eq!(not_parked(Parked::APartCommitted, 1, 1), None);
        assert_eq!(
            not_parked(Parked::FirstPartStaged, 1, 1),
            Some("a part is committed already")
        );
        assert_eq!(
            not_parked(Parked::APartCommitted, 0, 1),
            Some("no part is committed")
        );
        for at in [Parked::FirstPartStaged, Parked::APartCommitted] {
            let parts = usize::from(at == Parked::APartCommitted);
            assert_eq!(not_parked(at, parts, 0), Some("no part is staged"));
        }
    }

    #[test]
    fn running_rows_are_counted_for_one_process_of_one_export() {
        let db = rusqlite::Connection::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE TABLE run_status (run_id TEXT, export_name TEXT, status TEXT);
             INSERT INTO run_status VALUES
               ('t_20261008T000000.000_4242', 't', 'running'),
               ('t_20261008T000000.001_14242', 't', 'running'),
               ('t_20261008T000000.002_4242', 't', 'failed'),
               ('u_20261008T000000.003_4242', 'u', 'running');",
        )
        .unwrap();
        let sql = its_running_rows(4242).replace("{export}", "t");
        let n: i64 = db.query_row(&sql, [], |r| r.get(0)).unwrap();
        assert_eq!(n, 1, "{sql}");
    }
}
