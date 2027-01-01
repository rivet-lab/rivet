//! The redo logs a mining session reads: which ones cover the window, and what a changed set of logs means.

use crate::error::Result;
use crate::scalar::to_u32;
use crate::source::oracle::Ora;
use crate::source::oracle::cdc::position::{OraIdentity, Scns};
use crate::source::oracle::cdc::query::{lit, rows, scalar};
use oracledb::Connection;
use std::collections::BTreeMap;

/// One redo log file as the catalog lists it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LogFile {
    pub name: String,
    pub thread: u32,
    pub(crate) sequence: u64,
    pub first: u64,
    /// Exclusive upper SCN; `u64::MAX` for the current online group.
    pub next: u64,
}

/// The files that cover `[start, end]` — archived copies preferred, one per (thread, sequence).
pub(crate) fn plan_logs(
    archived: &[LogFile],
    online: &[LogFile],
    start: u64,
    end: u64,
) -> Result<Vec<LogFile>> {
    let mut by_seq: BTreeMap<(u32, u64), LogFile> = BTreeMap::new();
    for f in archived.iter().chain(online) {
        by_seq
            .entry((f.thread, f.sequence))
            .or_insert_with(|| f.clone());
    }
    let mut threads: BTreeMap<u32, Vec<LogFile>> = BTreeMap::new();
    for ((thread, _), f) in by_seq {
        if f.next > start && f.first <= end {
            threads.entry(thread).or_default().push(f);
        }
    }
    let log_gap = |why: String| {
        seeded!(
            "oracle-cdc-log-gap-uncoded",
            crate::seeded::uncoded(why),
            crate::source::cdc::checkpoint_identity::log_gap(why)
        )
    };
    if threads.is_empty() {
        return Err(log_gap(format!(
            "oracle cdc: no redo log covers SCN {start}..{end} — the archived logs the checkpoint \
             needs are gone. The changes between the checkpoint and the oldest available log are \
             LOST to this stream. {}",
            crate::source::cdc::checkpoint_identity::RECOVER
        )));
    }
    let mut out = Vec::new();
    for (thread, files) in threads {
        let oldest = files.first().ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::INTERNAL_SOURCE_INVARIANT,
                format!("oracle cdc: thread {thread} was listed with no redo log"),
            )
        })?;
        if oldest.first > start {
            return Err(log_gap(format!(
                "oracle cdc: the oldest redo log still available for thread {thread} starts at SCN \
                 {} but the checkpoint needs {start} — the archives in between were deleted and the \
                 changes they held are LOST to this stream. {}",
                oldest.first,
                crate::source::cdc::checkpoint_identity::RECOVER
            )));
        }
        for [older, newer] in files.array_windows() {
            if newer.sequence != older.sequence + 1 {
                return Err(log_gap(format!(
                    "oracle cdc: redo sequence {} of thread {thread} is missing (have {} then {}) — \
                     the changes it held are LOST to this stream. Restore the archived log, or: {}",
                    older.sequence + 1,
                    older.sequence,
                    newer.sequence,
                    crate::source::cdc::checkpoint_identity::RECOVER
                )));
            }
        }
        out.extend(files);
    }
    Ok(out)
}

/// How many times one stream re-plans its logs after the redo log set changed under LogMiner.
const REMINE_ATTEMPTS: u32 = 5;

/// Whether an ORA code means a registered redo file no longer holds what was listed.
pub(crate) fn log_set_changed(code: u32) -> bool {
    matches!(code, 310 | 1291 | 1368)
}

/// Whether a rendered driver error (never rivet's own `oracle cdc:` verdict) carries any ORA code [`log_set_changed`] accepts.
pub(crate) fn names_a_log_set_change(rendered: &str) -> bool {
    !rendered.contains("oracle cdc:")
        && rendered
            .match_indices("ORA-")
            .filter_map(|(i, _)| rendered.get(i + 4..i + 9)?.parse().ok())
            .any(log_set_changed)
}

/// A registered log set rivet itself found unsound.
#[derive(Debug)]
pub(crate) enum LogSetFault {
    /// `V$LOGMNR_LOGS.STATUS = 4` inside `[low_water, end]`: a needed file is missing from the list.
    Hole(u64, u64),
    /// An online member was reused for another sequence before the read was known complete.
    Reused { name: String, sequence: u64 },
}

impl std::fmt::Display for LogSetFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Hole(lo, hi) => write!(
                f,
                "oracle cdc: LogMiner reports a missing log file inside SCN {lo}..{hi} — the \
                 changes it held are LOST to this stream. Restore the archived log, or: {}",
                crate::source::cdc::checkpoint_identity::RECOVER
            ),
            Self::Reused { name, sequence } => write!(
                f,
                "oracle cdc: the online redo log {name} was reused while LogMiner read sequence \
                 {sequence}, so its tail may be unread; nothing past it was checkpointed, so \
                 rerunning resumes without loss"
            ),
        }
    }
}

impl std::error::Error for LogSetFault {}

impl crate::error::Coded for LogSetFault {
    fn code(&self) -> crate::error::Code {
        match self {
            Self::Hole(..) => crate::error::codes::SOURCE_CDC_LOG_GAP,
            Self::Reused { .. } => crate::error::codes::SOURCE_CDC_LOG_SET_CHANGED,
        }
    }
}

/// Whether `e` may be cured by re-listing the logs.
pub(crate) fn re_plannable(e: &anyhow::Error) -> bool {
    e.is::<LogSetFault>() || names_a_log_set_change(&format!("{e:#}"))
}

/// Whether a `COUNT(*)` of online members still holding a file's sequence proves it unreused.
pub(crate) fn still_holds(count: Option<&str>) -> bool {
    count.is_some_and(|c| c != "0")
}

/// Whether the read of online file `f` must be proven whole before a group committed at `commit` is queued (`None`.
pub(crate) fn read_past(f: &LogFile, commit: Option<u64>) -> bool {
    commit.is_none_or(|c| c >= f.next)
}

/// The wait before re-plan `attempt` (0-based) after `e`, or `None` when `e` is not [`re_plannable`] or the attempts are spent.
pub(crate) fn remine_backoff(e: &anyhow::Error, attempt: u32) -> Option<std::time::Duration> {
    (attempt < REMINE_ATTEMPTS && re_plannable(e))
        .then(|| std::time::Duration::from_millis(200 << attempt))
}

/// Spend one of `spent` re-plans on `e`: the wait before it, or `e` as the final error.
pub(crate) fn spend_remine(spent: &mut u32, e: anyhow::Error) -> Result<std::time::Duration> {
    let Some(wait) = remine_backoff(&e, *spent) else {
        return Err(log_set_changed_error(e));
    };
    *spent += 1;
    log::warn!(target: "rivet::source::oracle::cdc",
        "oracle cdc: re-planning the redo logs in {wait:?} (attempt {spent} of \
         {REMINE_ATTEMPTS}) after: {e:#}"
    );
    Ok(wait)
}

/// `e` as rivet's own verdict when the log set kept changing (no setup hint rides on it), else `e`.
pub(crate) fn log_set_changed_error(e: anyhow::Error) -> anyhow::Error {
    if !names_a_log_set_change(&format!("{e:#}")) {
        return e;
    }
    e.context(crate::error::CodedError::new(
        crate::error::codes::SOURCE_CDC_LOG_SET_CHANGED,
        format!(
            "oracle cdc: the redo log changed under LogMiner {REMINE_ATTEMPTS} times while mining \
             (a log switch reused or archived a file it had registered); nothing past the last \
             acknowledged change was checkpointed, so rerunning resumes without loss"
        ),
    ))
}

/// The available redo files of the current incarnation, online read FIRST.
pub(super) fn list_logs(
    conn: &Connection,
    resetlogs: &str,
) -> Result<(Vec<LogFile>, Vec<LogFile>)> {
    let parse = |r: Vec<Option<String>>| -> Option<LogFile> {
        let n = |i: usize| r.get(i)?.as_deref()?.parse::<u64>().ok();
        Some(LogFile {
            name: r.first()?.clone()?,
            thread: to_u32(n(1)?),
            sequence: n(2)?,
            first: n(3)?,
            next: n(4).unwrap_or(u64::MAX),
        })
    };
    let online = rows(
        conn,
        "SELECT MIN(f.member), TO_CHAR(l.thread#), TO_CHAR(l.sequence#), \
                TO_CHAR(l.first_change#), \
                CASE WHEN l.status = 'CURRENT' THEN NULL ELSE TO_CHAR(l.next_change#) END \
           FROM v$log l JOIN v$logfile f ON f.group# = l.group# \
          WHERE l.status <> 'UNUSED' GROUP BY l.thread#, l.sequence#, l.first_change#, \
                l.next_change#, l.status ORDER BY l.thread#, l.sequence#",
    )?;
    let archived = rows(
        conn,
        &format!(
            "SELECT name, TO_CHAR(thread#), TO_CHAR(sequence#), TO_CHAR(first_change#), \
                    TO_CHAR(next_change#) FROM v$archived_log \
              WHERE status = 'A' AND deleted = 'NO' AND name IS NOT NULL \
                AND resetlogs_change# = {resetlogs} ORDER BY dest_id, thread#, sequence#"
        ),
    )?;
    Ok((
        archived.into_iter().filter_map(parse).collect(),
        online.into_iter().filter_map(parse).collect(),
    ))
}

/// Fail with [`LogSetFault::Reused`] when the online file `f` no longer holds the sequence it was read for.
pub(super) fn prove_not_reused(conn: &Connection, f: LogFile) -> Result<()> {
    let held = scalar(
        conn,
        &format!(
            "SELECT TO_CHAR(COUNT(*)) FROM v$log l JOIN v$logfile m ON m.group# = l.group# \
              WHERE m.member = {} AND l.thread# = {} AND l.sequence# = {}",
            lit(&f.name),
            f.thread,
            f.sequence
        ),
    )?;
    if still_holds(held.as_deref()) {
        return Ok(());
    }
    Err(LogSetFault::Reused {
        name: f.name,
        sequence: f.sequence,
    }
    .into())
}

/// The refusal of a log LogMiner found redo missing from.
pub(super) fn missing_redo(info: &str) -> anyhow::Error {
    crate::source::cdc::checkpoint_identity::log_gap(format!(
        "oracle cdc: LogMiner reports missing redo ({info}) — the changes it held are LOST to \
         this stream. Restore the archived log, or: {}",
        crate::source::cdc::checkpoint_identity::RECOVER
    ))
}

/// The records a mining session reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Records {
    /// Those of committed transactions, without the ones that only support them.
    Committed,
    /// Every one.
    All,
}

/// Add the files covering `[from.low_water, frontier]` and start LogMiner; the online ones may be reused while they are read.
pub(super) fn register_logs(
    conn: &Connection,
    identity: &OraIdentity,
    (from, frontier): (Scns, Scns),
    records: Records,
) -> Result<Vec<LogFile>> {
    let (archived, online) = list_logs(conn, &identity.resetlogs)?;
    let files = plan_logs(&archived, &online, from.low_water, frontier.commit_scn)?;
    let reusable: Vec<LogFile> = files
        .iter()
        .filter(|f| online.contains(f))
        .cloned()
        .collect();
    let adds: String = files
        .iter()
        .enumerate()
        .map(|(i, f)| {
            let how = if i == 0 { "NEW" } else { "ADDFILE" };
            format!(
                "SYS.DBMS_LOGMNR.ADD_LOGFILE({}, SYS.DBMS_LOGMNR.{how}); ",
                lit(&f.name)
            )
        })
        .collect();
    conn.execute(
        &format!(
            "BEGIN {adds}SYS.DBMS_LOGMNR.START_LOGMNR(STARTSCN => {}, ENDSCN => {}, \
             OPTIONS => SYS.DBMS_LOGMNR.DICT_FROM_ONLINE_CATALOG{}); END;",
            from.low_water,
            frontier.commit_scn,
            match records {
                Records::Committed => " + SYS.DBMS_LOGMNR.COMMITTED_DATA_ONLY",
                Records::All => "",
            }
        ),
        &[],
    )
    .ora()?;
    let missing = scalar(
        conn,
        "SELECT TO_CHAR(COUNT(*)) FROM v$logmnr_logs WHERE status = 4",
    )?;
    if missing.as_deref() != Some("0") {
        return Err(LogSetFault::Hole(from.low_water, frontier.commit_scn).into());
    }
    Ok(reusable)
}

#[cfg(test)]
mod tests {
    use crate::source::oracle::cdc::logs::{
        LogSetFault, REMINE_ATTEMPTS, log_set_changed, log_set_changed_error,
        names_a_log_set_change, plan_logs, re_plannable, read_past, remine_backoff, spend_remine,
        still_holds,
    };
    use crate::source::oracle::cdc::test_support::log;

    /// Only the documented "registered file no longer matches" codes re-plan; grants and corruption do not.
    #[test]
    fn only_a_changed_log_set_is_re_mined() {
        for (code, want) in [
            (310, true),
            (1291, true),
            (1368, true),
            (0, false),
            (309, false),
            (311, false),
            (353, false),
            (368, false),
            (1031, false),
            (1284, false),
            (1290, false),
            (1292, false),
            (1307, false),
            (1367, false),
            (1369, false),
        ] {
            assert_eq!(log_set_changed(code), want, "ORA-{code:05}");
        }
    }

    /// The code is read from the driver's rendering; rivet's own verdicts never re-mine.
    #[test]
    fn a_log_set_change_is_read_from_the_driver_text_only() {
        for (text, want) in [
            (
                "oracle: ORA-01368: Redo log file header mismatch for thread 1 sequence 5757.",
                true,
            ),
            (
                "oracle: ORA-06512: at line 1\nORA-01291: missing log file",
                true,
            ),
            ("oracle: ORA-00310: archived log contains sequence 7", true),
            ("oracle: ORA-01031: insufficient privileges", false),
            ("oracle: ORA-1368", false),
            ("oracle: ORA-013", false),
            ("no code at all", false),
            (
                "oracle cdc: LogMiner reports missing redo (ORA-01291) — LOST",
                false,
            ),
        ] {
            assert_eq!(names_a_log_set_change(text), want, "{text}");
        }
    }

    /// A hole or a reused online file re-plans too, each naming itself when it stays; rivet's other verdicts do not.
    #[test]
    fn a_hole_in_the_registered_list_is_re_planned_and_still_says_lost_when_it_stays() {
        let hole = anyhow::Error::from(LogSetFault::Hole(10, 20));
        assert!(re_plannable(&hole));
        assert!(
            format!("{:#}", log_set_changed_error(hole))
                .starts_with("oracle cdc: LogMiner reports a missing log file inside SCN 10..20")
        );
        let reused = anyhow::Error::from(LogSetFault::Reused {
            name: "/redo01.log".into(),
            sequence: 7,
        });
        assert!(re_plannable(&reused));
        assert!(format!("{:#}", log_set_changed_error(reused)).starts_with(
            "oracle cdc: the online redo log /redo01.log was reused while LogMiner read sequence 7"
        ));
        assert!(re_plannable(&test_anyhow!(
            "oracle: ORA-01368: Redo log file header mismatch"
        )));
        assert!(!re_plannable(&test_anyhow!(
            "oracle: ORA-01031: insufficient privileges"
        )));
        assert!(!re_plannable(&test_anyhow!(
            "oracle cdc: redo sequence 7 of thread 1 is missing — LOST"
        )));
    }

    /// An online file is proven whole only once a queued group lies past its end, or the window is drained.
    #[test]
    fn an_online_read_is_proven_once_the_stream_is_past_the_file() {
        let closed = log("/redo01.log", 7, 100, 200);
        let current = log("/redo02.log", 8, 200, u64::MAX);
        for (f, commit, want) in [
            (&closed, Some(199), false),
            (&closed, Some(200), true),
            (&closed, Some(201), true),
            (&closed, None, true),
            (&current, Some(u64::MAX - 1), false),
            (&current, None, true),
        ] {
            assert_eq!(read_past(f, commit), want, "{} at {commit:?}", f.name);
        }
        assert!(still_holds(Some("1")));
        assert!(!still_holds(Some("0")));
        assert!(!still_holds(None), "an unread count proves nothing");
    }

    /// One stream spends exactly five re-plans on a log that keeps changing, then fails naming it.
    #[test]
    fn a_stream_spends_its_re_plan_budget_once_then_says_what_happened() {
        let changed = || test_anyhow!("oracle: ORA-01368: Redo log file header mismatch");
        let mut spent = 0;
        let waits: Vec<u128> = std::iter::from_fn(|| spend_remine(&mut spent, changed()).ok())
            .take(10)
            .map(|d| d.as_millis())
            .collect();
        assert_eq!((waits, spent), (vec![200, 400, 800, 1600, 3200], 5));
        let last = spend_remine(&mut spent, changed()).unwrap_err();
        assert!(format!("{last:#}").starts_with("oracle cdc: the redo log changed"));
        let mut fresh = 0;
        let grants = spend_remine(&mut fresh, test_anyhow!("oracle: ORA-01031: x"));
        assert_eq!(
            (format!("{:#}", grants.unwrap_err()), fresh),
            ("oracle: ORA-01031: x".into(), 0)
        );
    }

    /// Five re-plans with doubling waits from 200 ms, then the error; never for a non-log error.
    #[test]
    fn re_mining_is_bounded_with_a_doubling_backoff() {
        let grants = test_anyhow!("oracle: ORA-01031: insufficient privileges");
        assert_eq!(remine_backoff(&grants, 0), None);
        let changed = test_anyhow!("oracle: ORA-01368: Redo log file header mismatch");
        let ms = |a| remine_backoff(&changed, a).map(|d| d.as_millis());
        assert_eq!(
            (0..=REMINE_ATTEMPTS + 1).map(ms).collect::<Vec<_>>(),
            [
                Some(200),
                Some(400),
                Some(800),
                Some(1600),
                Some(3200),
                None,
                None
            ]
        );
    }

    /// A spent re-plan budget leads with what happened; any other error passes through untouched.
    #[test]
    fn a_log_set_that_kept_changing_says_so() {
        let shown = format!(
            "{:#}",
            log_set_changed_error(test_anyhow!(
                "oracle: ORA-01368: Redo log file header mismatch for thread 1 sequence 5757."
            ))
        );
        assert!(
            shown.starts_with("oracle cdc: the redo log changed under LogMiner 5 times")
                && shown.ends_with(
                    "ORA-01368: Redo log file header mismatch for thread 1 sequence 5757."
                ),
            "{shown}"
        );
        let other = "oracle: ORA-01031: insufficient privileges";
        assert_eq!(
            format!("{:#}", log_set_changed_error(test_anyhow!("{other}"))),
            other
        );
    }

    #[test]
    fn logs_prefer_the_archive_and_cover_the_window() {
        let archived = [log("a1", 1, 100, 200), log("a2", 2, 200, 300)];
        let online = [log("o2", 2, 200, 300), log("o3", 3, 300, u64::MAX)];
        let got = plan_logs(&archived, &online, 250, 350).unwrap();
        let names: Vec<_> = got.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(names, ["a2", "o3"]);
        let from_a_boundary = plan_logs(&archived, &online, 200, 350).unwrap();
        assert_eq!(
            from_a_boundary[0].name, "a2",
            "a log that ends where the window starts holds none of it"
        );
    }

    #[test]
    fn a_start_before_the_oldest_log_or_a_sequence_hole_is_a_data_loss_refusal() {
        let coded = |e: anyhow::Error| {
            assert_eq!(
                crate::error::error_code(&e),
                Some("RIVET_SOURCE_CDC_LOG_GAP"),
                "{e}"
            );
            assert_eq!(crate::error::classify_exit(&e), 5, "{e}");
            e.to_string()
        };
        let e = coded(
            plan_logs(
                &[log("a2", 2, 200, 300)],
                &[log("o3", 3, 300, u64::MAX)],
                150,
                350,
            )
            .unwrap_err(),
        );
        assert!(e.contains("LOST"), "{e}");
        let e = coded(
            plan_logs(
                &[log("a1", 1, 100, 200)],
                &[log("o3", 3, 300, u64::MAX)],
                150,
                350,
            )
            .unwrap_err(),
        );
        assert!(e.contains("sequence 2"), "{e}");
        let e = coded(plan_logs(&[], &[], 150, 350).unwrap_err());
        assert!(e.contains("no redo log covers"), "{e}");
        let exact = plan_logs(
            &[log("a2", 2, 150, 300)],
            &[log("o3", 3, 300, u64::MAX)],
            150,
            350,
        )
        .expect("a log whose first SCN is the checkpoint's covers it");
        let names: Vec<_> = exact.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(names, ["a2", "o3"]);
    }
}
