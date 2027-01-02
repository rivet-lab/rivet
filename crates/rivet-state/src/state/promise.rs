//! What the runs of an export promised to their destination: the one record `--resume`, `validate` and `load` ask.

use std::collections::HashMap;

use crate::config::unit_name::split_giant;
use crate::error::Result;
use crate::state::run_status_store::{is_at, own_runs};
use crate::state::{FileRecord, RunScope, StateStore, TargetTable};

/// Where the rows of a delivered run have to be found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Standing {
    /// In the files of this run: no later run delivers them again.
    Own,
    /// In what came after: the next run read these rows again, since this one failed its checks.
    ReadAgain,
    /// Elsewhere: a later read from the first key, a newer split or a later baseline holds them.
    Replaced,
    /// Partly elsewhere: a later time window read again the rows still inside it, and no run those that had left it.
    BeforeWindow,
    /// Nobody tells: the chain of cursors breaks after this run or a later one, and no read from the first key came after.
    NotTold(Break),
}

/// Where the chain of cursors breaks: a run started at another key than the run before it ended at, or does not tell where.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Break {
    pub before: String,
    /// The key the run before ended at, when its record tells one.
    pub ended: Option<String>,
    pub after: String,
    /// The key the run after started at, when its record tells one.
    pub started: Option<String>,
}

impl Break {
    /// The warning that files of the `gone` runs of `export` are lost and nobody tells whether their rows are elsewhere.
    fn warning(&self, export: &str, gone: &[&str]) -> String {
        let named: Vec<&str> = gone.iter().take(5).copied().collect();
        let ended = match &self.ended {
            Some(key) => format!("ended at `{key}`"),
            None => "does not tell where it ended".to_string(),
        };
        let started = match &self.started {
            Some(key) => {
                format!("started at `{key}`, as after `rivet state accept` moved the cursor")
            }
            None => "does not tell where it started".to_string(),
        };
        format!(
            "export '{export}': files of {} run(s) that no load took are gone ({}{}), and rivet \
             cannot tell whether a later run delivered their rows: run {} {ended}, and the next one, \
             {}, {started}. They are not read again. If the destination has to hold them: empty it, `rivet state reset -c <config> \
             --export {export}`, then `rivet run`",
            gone.len(),
            named.join(", "),
            if gone.len() > named.len() {
                ", ..."
            } else {
                ""
            },
            self.before,
            self.after,
        )
    }
}

/// A run that delivered files, told from the state alone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PromisedRun {
    pub run_id: String,
    pub export: String,
    /// The destination it recorded.
    pub prefix: String,
    pub started_at: String,
    pub finished_at: String,
    /// The extraction strategy the run recorded; `None` on a run whose metrics were lost.
    pub strategy: Option<String>,
    /// The key the run read past; `None` when it read from the first key.
    pub cursor_low: Option<String>,
    pub cursor_high: Option<String>,
    pub schema_fingerprint: Option<String>,
    /// The parts it logged, in write order; of a change stream's run that stands, those no later baseline holds.
    pub files: Vec<FileRecord>,
    pub standing: Standing,
    /// The warehouse tables `rivet load` recorded it as loaded into.
    pub loaded_into: Vec<TargetTable>,
}

/// Every run of one export that delivered files, oldest first, each with its [`Standing`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Promise {
    runs: Vec<PromisedRun>,
}

/// The runs no load took, by what the state tells of their rows; oldest first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Due {
    /// Those whose files have to be at the destination still.
    pub stands: Vec<PromisedRun>,
    /// Those whose rows may be elsewhere, each with the break that hides them.
    pub not_told: Vec<(PromisedRun, Break)>,
}

impl Due {
    /// A warning for each break in the chain that hides a run of `export` whose files are `gone`.
    pub fn lost_untold(&self, export: &str, gone: impl Fn(&PromisedRun) -> bool) -> Vec<String> {
        let mut lost: Vec<(&Break, Vec<&str>)> = Vec::new();
        for (run, gap) in self.not_told.iter().filter(|(run, _)| gone(run)) {
            match lost.iter_mut().find(|(known, _)| *known == gap) {
                Some((_, runs)) => runs.push(&run.run_id),
                None => lost.push((gap, vec![&run.run_id])),
            }
        }
        lost.iter()
            .map(|(gap, runs)| gap.warning(export, runs))
            .collect()
    }
}

impl Promise {
    /// The runs no load took whose files have to be at the destination, and those nobody can tell it of.
    pub fn due(self) -> Due {
        let (mut stands, mut not_told) = (Vec::new(), Vec::new());
        for run in self.runs.into_iter().filter(|r| r.loaded_into.is_empty()) {
            match run.standing.clone() {
                Standing::Own => stands.push(run),
                Standing::NotTold(gap) => not_told.push((run, gap)),
                Standing::ReadAgain | Standing::Replaced | Standing::BeforeWindow => {}
            }
        }
        let stands = seeded!(
            "lost-file-of-an-earlier-run-untold",
            stands.into_iter().rev().take(1).collect(),
            stands
        );
        Due { stands, not_told }
    }

    /// The newest run that delivered to `uri` itself, unless a load took it: `cleanup_source` may have removed its files.
    pub fn newest_at(&self, uri: &str) -> Option<&PromisedRun> {
        let newest = self.runs.iter().rev().find(|run| run.is_at(uri));
        newest.filter(|run| run.loaded_into.is_empty())
    }
}

/// One recorded run with what decides whether it is due.
struct Recorded {
    run: PromisedRun,
    /// Whether its metrics tell how far it read; a run that died before they were stored may leave them without a range.
    ranged: bool,
    page_highs: Vec<String>,
}

/// Where a run started to read.
#[derive(Debug, PartialEq, Eq)]
enum Start {
    FirstKey,
    /// Where its time window began: rows before that are in no later run.
    Window,
    /// Past the key the run before it ended at.
    Past(String),
    /// In its own middle: a killed run that was resumed records where the resume went on.
    OwnPage,
    /// Where the stream stood: the change runs before it are due beside it.
    Stream,
    /// At a key its record does not tell: where the run before it ended, if both read past a cursor.
    Unknown,
}

/// A table of a change stream taken whole; the changes drained before it are in it.
struct Baseline {
    table: String,
    completed_at: String,
    /// Where its run delivered; `None` when the ledger lost that run.
    prefix: Option<String>,
}

/// Take out of the change run `run` the files whose table has a later baseline under the same destination; a file in no table's folder is of any.
fn drop_rebased(run: &mut PromisedRun, baselines: &[Baseline]) {
    let here: Vec<&Baseline> = baselines
        .iter()
        .filter(|b| {
            b.prefix
                .as_ref()
                .is_none_or(|p| is_within(p, &run.prefix, &run.export))
        })
        .collect();
    let finished = run.finished_at.as_str();
    run.files.retain(|file| {
        let of_file = |b: &&&Baseline| file.file_name.starts_with(&format!("{}/", b.table));
        let any = !here.iter().any(|b| of_file(&b));
        here.iter()
            .filter(|b| any || of_file(b))
            .all(|b| b.completed_at.as_str() <= finished)
    });
}

/// Whether `prefix` is `uri` or a folder under it.
fn is_within(prefix: &str, uri: &str, export: &str) -> bool {
    is_at(prefix, uri, export) || prefix.starts_with(&format!("{}/", uri.trim_end_matches('/')))
}

/// What the metrics tell of each run, its best row at place 1: a successful one, else one with a range, else the newest.
const TOLD_BY_METRICS: &str = "SELECT run_id AS of_run, mode AS told_mode, cursor_min AS told_min, \
     cursor_max AS told_max, schema_fingerprint AS told_fingerprint, status AS told_status, \
     ROW_NUMBER() OVER (PARTITION BY run_id ORDER BY CASE WHEN status = 'success' THEN 0 \
     WHEN cursor_max IS NOT NULL THEN 1 ELSE 2 END, id DESC) AS place \
     FROM export_metrics";

/// The name every first page of a keyset read from the first key carries.
const FIRST_PAGE: &str = "_keyset_start";

impl Recorded {
    /// Where the run started to read.
    fn start(&self) -> Start {
        let first = |f: &FileRecord| f.file_name.contains(FIRST_PAGE);
        match self.run.strategy.as_deref() {
            Some("cdc") => Start::Stream,
            Some("timewindow") => Start::Window,
            Some("full" | "chunked") => Start::FirstKey,
            _ if self.run.files.iter().any(first) => Start::FirstKey,
            Some("incremental" | "keyset") => match &self.run.cursor_low {
                Some(low) if self.page_highs.contains(low) => Start::OwnPage,
                Some(low) => Start::Past(low.clone()),
                None if self.ranged => Start::FirstKey,
                None => Start::Unknown,
            },
            Some(_) | None => Start::Unknown,
        }
    }

    /// Whether the run read past a cursor, so that the next run goes on where it ended.
    fn hands_on(&self) -> bool {
        matches!(self.run.strategy.as_deref(), Some("incremental" | "keyset"))
    }

    /// Whether the run was closed at the key it started after: what it delivered failed its checks and the next run read those rows again.
    fn read_again(&self) -> bool {
        matches!(self.start(), Start::Past(low) if self.run.cursor_high.as_ref() == Some(&low))
    }

    /// Set the key the run read past to `high`, where the run before it ended; with no such key its rows are not told.
    fn reads_past(&mut self, high: Option<String>) {
        if high.is_none() {
            self.run.strategy = None;
        }
        self.run.cursor_low = high;
    }

    /// The run with the standing its own record and the `baselines` of its stream leave it.
    fn settled(mut self, baselines: &[Baseline]) -> PromisedRun {
        if self.run.standing != Standing::Replaced && self.read_again() {
            self.run.standing = Standing::ReadAgain;
        }
        if self.run.standing == Standing::Own && self.start() == Start::Stream {
            let all = self.run.files.clone();
            drop_rebased(&mut self.run, baselines);
            if self.run.files.is_empty() {
                self.run.standing = Standing::Replaced;
                self.run.files = all;
            }
        }
        self.run
    }

    /// Take `low`, where the next run started, as the end of this one if its record tells none; whether the two meet.
    fn ends_at(&mut self, low: &str) -> bool {
        if self.start() == Start::Unknown {
            self.run.cursor_high = Some(low.to_string());
        }
        self.run.cursor_high.as_deref() == Some(low)
    }
}

/// The break between `before` and the run `after` it, which started at `started`.
fn break_between(before: &Recorded, after: &Recorded, started: Option<String>) -> Standing {
    Standing::NotTold(Break {
        before: before.run.run_id.clone(),
        ended: before.run.cursor_high.clone(),
        after: after.run.run_id.clone(),
        started,
    })
}

/// Mark as replaced the runs of `newest_first` before the one that read from the first key, as not told those before a break in the chain, apart those before a time window, and give each run the key it read past.
fn mark_chain(newest_first: &mut [Recorded]) {
    let mut later: Option<&mut Recorded> = None;
    let mut next = None;
    let mut hidden: Option<Standing> = None;
    for recorded in newest_first {
        match (&next, later.take()) {
            (Some(Start::FirstKey), at) => {
                recorded.run.standing = Standing::Replaced;
                later = at;
                continue;
            }
            (Some(Start::Window), _) => hidden = Some(Standing::BeforeWindow),
            (Some(Start::Past(low)), Some(at)) if !recorded.ends_at(low) => {
                hidden = Some(break_between(recorded, at, Some(low.clone())));
            }
            (Some(Start::Unknown), Some(at)) if !at.hands_on() && !recorded.hands_on() => {
                hidden = Some(break_between(recorded, at, None));
            }
            (Some(Start::OwnPage | Start::Unknown), Some(at)) => {
                at.reads_past(recorded.run.cursor_high.clone());
            }
            (Some(Start::Past(_) | Start::OwnPage | Start::Unknown | Start::Stream) | None, _) => {}
        }
        if let Some(standing) = &hidden {
            recorded.run.standing = standing.clone();
        }
        let start = recorded.start();
        if matches!(start, Start::FirstKey | Start::Window) {
            recorded.run.cursor_low = None;
        }
        next = Some(start);
        later = Some(recorded);
    }
}

/// The runs of the `units` of a split export, each newest first, with all but the newest of each and those an earlier split left behind marked as replaced: a unit that ran again began the newest split.
fn mark_newest_split(units: Vec<Vec<Recorded>>) -> Vec<Recorded> {
    let again = units.iter().filter(|runs| runs.len() > 1);
    let began = again
        .filter_map(|runs| runs.first())
        .map(|unit| unit.run.started_at.clone())
        .min();
    let of_this_split = |run: &PromisedRun| began.as_ref().is_none_or(|at| run.finished_at >= *at);
    let mut split = Vec::new();
    for runs in units {
        for (place, mut unit) in runs.into_iter().enumerate() {
            if place > 0 || !of_this_split(&unit.run) {
                unit.run.standing = Standing::Replaced;
            }
            split.push(unit);
        }
    }
    split
}

/// When the newest of the `runs` that stand began.
fn newest_standing(runs: &[Recorded]) -> Option<String> {
    let standing = runs.iter().filter(|r| r.run.standing == Standing::Own);
    standing.map(|r| r.run.started_at.clone()).max()
}

impl PromisedRun {
    /// Whether the run delivered to `uri` itself.
    pub fn is_at(&self, uri: &str) -> bool {
        is_at(&self.prefix, uri, &self.export)
    }

    /// Whether the run delivered to `uri` or to a folder under it.
    pub fn is_within(&self, uri: &str) -> bool {
        is_within(&self.prefix, uri, &self.export)
    }
}

/// The run history of one export, as [`History::promise`] reads it.
pub struct History<'a> {
    pub(super) store: &'a StateStore,
    pub(super) scope: RunScope<'a>,
}

impl History<'_> {
    /// What the export promised: every run of it and of its `--split` units that delivered files, wherever each delivered. The units of a split are one read from the first key.
    pub fn promise(&self) -> Result<Promise> {
        let mut whole = self.delivered(self.scope)?;
        mark_chain(&mut whole);
        let mut split = mark_newest_split(self.units()?);
        let replaced = match newest_standing(&split) > newest_standing(&whole) {
            true => &mut whole,
            false => &mut split,
        };
        for recorded in replaced {
            recorded.run.standing = Standing::Replaced;
        }
        let mut runs = whole;
        runs.append(&mut split);
        runs.sort_by(|a, b| b.run.started_at.cmp(&a.run.started_at));
        let baselines = match runs.iter().any(|r| r.start() == Start::Stream) {
            true => self.baselines()?,
            false => Vec::new(),
        };
        let runs = runs.into_iter().rev();
        Ok(Promise {
            runs: runs.map(|r| r.settled(&baselines)).collect(),
        })
    }

    /// Record that `run_id`, begun under another prefix, goes on at `prefix` from `at`: all its parts are there.
    pub fn goes_on_at(&self, run_id: &str, prefix: &str, at: &str) -> Result<()> {
        let own = own_runs();
        self.store.db.execute(
            &format!(
                "UPDATE run_status SET prefix = ?4, started_at = ?5 \
                 WHERE {own} AND run_id = ?3 AND prefix <> ?4"
            ),
            &[
                self.scope.export.into(),
                self.scope.source.into(),
                run_id.into(),
                prefix.into(),
                at.into(),
            ],
        )?;
        Ok(())
    }

    /// The names the newest baselines of the change stream were exported under.
    pub fn baseline_exports(&self) -> Result<Vec<String>> {
        self.store.db.query(
            "SELECT DISTINCT r.export_name FROM cdc_snapshot s \
             JOIN run_status r ON r.run_id = s.run_id \
             WHERE s.export_name = ?1 AND r.export_name <> ?1",
            &[self.scope.export.into()],
            |r| r.text(0),
        )
    }

    /// The baselines of the change stream.
    fn baselines(&self) -> Result<Vec<Baseline>> {
        self.store.db.query(
            "SELECT s.table_name, s.completed_at, r.prefix FROM cdc_snapshot s \
             LEFT JOIN run_status r ON r.run_id = s.run_id WHERE s.export_name = ?1",
            &[self.scope.export.into()],
            |r| Baseline {
                table: r.text(0),
                completed_at: r.text(1),
                prefix: r.opt_text(2),
            },
        )
    }

    /// The runs [`History::delivered`] finds of each `--split` unit of the export.
    fn units(&self) -> Result<Vec<Vec<Recorded>>> {
        let names = self.store.db.query(
            "SELECT DISTINCT export_name FROM run_status WHERE export_name LIKE ?1 || '#%'",
            &[self.scope.export.into()],
            |r| r.text(0),
        )?;
        let units = names
            .iter()
            .filter(|n| split_giant(n) == Some(self.scope.export));
        units
            .map(|unit| self.delivered(RunScope::new(unit, self.scope.source)))
            .collect()
    }

    /// The warehouse tables each run of `scope` was loaded into, by its id.
    fn loaded_into(&self, scope: RunScope<'_>) -> Result<HashMap<String, Vec<TargetTable>>> {
        let own = own_runs();
        let rows = self.store.db.query(
            &format!(
                "SELECT source_run_id, target_server, target_table FROM loaded_source_run \
                 WHERE source_run_id IN (SELECT run_id FROM run_status WHERE {own}) \
                 ORDER BY target_server, target_table"
            ),
            &[scope.export.into(), scope.source.into()],
            |r| (r.text(0), TargetTable::new(r.text(1), r.text(2))),
        )?;
        let mut loaded: HashMap<String, Vec<TargetTable>> = HashMap::new();
        for (run, target) in rows {
            loaded.entry(run).or_default().push(target);
        }
        Ok(loaded)
    }

    /// Every successful run of `scope` that logged a part, newest first.
    fn delivered(&self, scope: RunScope<'_>) -> Result<Vec<Recorded>> {
        let own = own_runs();
        let params = [scope.export.into(), scope.source.into()];
        let mut files: HashMap<String, (Vec<FileRecord>, Vec<String>)> = HashMap::new();
        for (file, high) in self.store.parts().files_of_runs(
            &format!("SELECT run_id FROM run_status WHERE {own} AND status = 'success'"),
            &params,
        )? {
            let (kept, highs) = files.entry(file.run_id.clone()).or_default();
            kept.push(file);
            highs.extend(high);
        }
        let mut loaded = self.loaded_into(scope)?;
        let runs = self.store.db.query(
            &format!(
                "SELECT run_id, started_at, finished_at, prefix, \
                 told_mode, told_min, told_max, told_fingerprint, told_status \
                 FROM run_status LEFT JOIN ({TOLD_BY_METRICS} \
                 WHERE run_id IN (SELECT run_id FROM run_status WHERE {own})) told \
                 ON told.of_run = run_status.run_id AND told.place = 1 \
                 WHERE {own} AND status = 'success' ORDER BY started_at DESC"
            ),
            &params,
            |r| Recorded {
                run: PromisedRun {
                    run_id: r.text(0),
                    export: self.scope.export.to_string(),
                    prefix: r.text(3),
                    started_at: r.text(1),
                    finished_at: r.opt_text(2).unwrap_or_default(),
                    strategy: r.opt_text(4),
                    cursor_low: r.opt_text(5),
                    cursor_high: r.opt_text(6),
                    schema_fingerprint: r.opt_text(7),
                    files: Vec::new(),
                    standing: Standing::Own,
                    loaded_into: Vec::new(),
                },
                ranged: r.opt_text(6).is_some() || r.opt_text(8).as_deref() == Some("success"),
                page_highs: Vec::new(),
            },
        )?;
        Ok(runs
            .into_iter()
            .filter_map(|mut recorded| {
                let (kept, highs) = files.remove(&recorded.run.run_id)?;
                recorded.run.files = kept;
                recorded.run.loaded_into = loaded.remove(&recorded.run.run_id).unwrap_or_default();
                recorded.page_highs = highs;
                Some(recorded)
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use crate::state::{
        ContinuedRun, DurablePart, FilePart, LoadRecord, LoadStatus, MetricRow, Promise,
        PromisedRun, ReadRange, RunScope, Standing, StateStore, TargetTable,
    };

    const SOURCE: &str = "postgres://h:5432/db";
    const URI: &str = "file:///out";

    /// A finished run number `n` with its strategy, cursor range and parts.
    struct Ran<'a> {
        n: u8,
        mode: &'a str,
        range: [Option<&'a str>; 2],
        parts: &'a [(&'a str, Option<&'a str>)],
    }

    /// Record `ran` as successful at `URI`.
    fn record(s: &StateStore, ran: &Ran<'_>) {
        record_as(s, "orders", &format!("r{}", ran.n), ran);
    }

    /// [`record`] under the name `export`, as the run `run`.
    fn record_as(s: &StateStore, export: &str, run: &str, ran: &Ran<'_>) {
        let at = format!("2027-01-0{}T00:00:00Z", ran.n);
        s.runs().begin_run(run, export, URI, &at).unwrap();
        s.runs().record_run_source(run, SOURCE).unwrap();
        s.runs().finish_run(run, "success", &at).unwrap();
        for (file_name, cursor_high) in ran.parts {
            s.parts()
                .record_file(FilePart {
                    run_id: run,
                    export_name: export,
                    file_name,
                    rows: 1,
                    bytes: 1,
                    format: "parquet",
                    compression: None,
                    cursor_high: *cursor_high,
                    content_fingerprint: "",
                    content_md5: "",
                })
                .unwrap();
        }
        let [low, high] = ran.range.map(|v| v.map(str::to_string));
        s.metrics()
            .record_metric_full(&MetricRow {
                export_name: export.into(),
                run_id: run.into(),
                status: "success".into(),
                mode: Some(ran.mode.into()),
                cursor_min: low,
                cursor_max: high,
                ..Default::default()
            })
            .unwrap();
    }

    /// A run that goes on under the prefix it began at keeps its row; under another prefix it takes that one and the time it went on, and no other run does.
    #[test]
    fn a_run_that_goes_on_elsewhere_is_recorded_there() {
        let s = StateStore::open_in_memory().unwrap();
        let (day, next) = ("2026-08-21T23:00:00Z", "2026-08-22T01:00:00Z");
        for run in ["r1", "r2"] {
            s.runs().begin_run(run, "orders", URI, day).unwrap();
            s.runs().record_run_source(run, SOURCE).unwrap();
        }
        let wrote = |run| s.runs().where_run_wrote(run).unwrap();
        let history = s.history(RunScope::new("orders", SOURCE));
        history.goes_on_at("r1", URI, next).unwrap();
        assert_eq!(wrote("r1"), Some((URI.into(), day.into())));
        history.goes_on_at("r1", "file:///next", next).unwrap();
        assert_eq!(wrote("r1"), Some(("file:///next".into(), next.into())));
        assert_eq!(wrote("r2"), Some((URI.into(), day.into())));
    }

    /// Record incremental run `n` as successful and killed before its metrics, with the `range` its end stored.
    fn died(s: &StateStore, n: u8, range: Option<(&str, &str)>) {
        let (run, at) = (format!("r{n}"), format!("2027-01-0{n}T00:00:00Z"));
        s.runs().begin_run(&run, "orders", URI, &at).unwrap();
        s.runs().record_run_source(&run, SOURCE).unwrap();
        s.parts()
            .record_durable_part(DurablePart {
                run_id: &run,
                export_name: "orders",
                file_name: "a.parquet",
                rows: 1,
                bytes: 1,
                format: "parquet",
                compression: None,
                mode: "incremental",
                cursor_high: None,
                content_fingerprint: "",
                content_md5: "",
            })
            .unwrap();
        let (low, high) = range.unzip();
        let range = ReadRange {
            low,
            high,
            schema_fingerprint: None,
        };
        ContinuedRun::own(s, &run)
            .finish("success", &at, &range)
            .unwrap();
        s.runs().interrupt_dead_runs("orders", SOURCE, &at).unwrap();
    }

    /// The due runs of `s` at `URI` with the key each read past.
    fn due(s: &StateStore) -> Vec<(String, Option<String>)> {
        s.history(RunScope::new("orders", SOURCE))
            .promise()
            .unwrap()
            .due()
            .stands
            .into_iter()
            .map(|d| (d.run_id, d.cursor_low))
            .collect()
    }

    /// An incremental run past `low` up to `high`.
    fn inc<'a>(n: u8, low: Option<&'a str>, high: &'a str) -> Ran<'a> {
        Ran {
            n,
            mode: "incremental",
            range: [low, Some(high)],
            parts: &[("a.parquet", None)],
        }
    }

    /// The owned form of what `due` answers.
    fn named(runs: &[(&str, Option<&str>)]) -> Vec<(String, Option<String>)> {
        let owned = |(r, l): &(&str, Option<&str>)| (r.to_string(), l.map(str::to_string));
        runs.iter().map(owned).collect()
    }

    /// Every run since the last read from the first key is due; a run before it and one that delivered nothing are not.
    #[test]
    fn every_run_since_the_last_read_from_the_first_key_is_due() {
        let s = StateStore::open_in_memory().unwrap();
        record(&s, &inc(1, None, "5"));
        record(&s, &inc(2, Some("5"), "9"));
        record(&s, &inc(3, None, "9"));
        record(&s, &inc(4, Some("9"), "12"));
        record(
            &s,
            &Ran {
                parts: &[],
                ..inc(5, Some("12"), "12")
            },
        );
        record(&s, &inc(6, Some("12"), "20"));
        let want = named(&[("r3", None), ("r4", Some("9")), ("r6", Some("12"))]);
        assert_eq!(due(&s), want);
        let one = s
            .history(RunScope::new("orders", SOURCE))
            .promise()
            .unwrap()
            .due()
            .stands;
        let places = ["file:///out/", "file:///", "file:///ou", "file:///out/a"];
        let at = |d: &PromisedRun| places.map(|uri| (d.is_at(uri), d.is_within(uri)));
        let (here, above, neither) = ((true, true), (false, true), (false, false));
        assert_eq!(one.first().map(at), Some([here, above, neither, neither]));
    }

    /// A run that died between its end and its metrics keeps its range, and one an earlier release left without a range takes the keys of its neighbours.
    #[test]
    fn a_run_that_died_before_its_metrics_hides_no_run_before_it() {
        let wanted = named(&[("r1", None), ("r2", Some("5")), ("r3", Some("9"))]);
        for told in [true, false] {
            let s = StateStore::open_in_memory().unwrap();
            record(&s, &inc(1, None, "5"));
            died(&s, 2, told.then_some(("5", "9")));
            record(&s, &inc(3, Some("9"), "12"));
            assert_eq!(due(&s), wanted, "range stored: {told}");
            let runs = s
                .history(RunScope::new("orders", SOURCE))
                .promise()
                .unwrap()
                .due()
                .stands;
            let high = runs.get(1).and_then(|r| r.cursor_high.as_deref());
            assert_eq!(high, Some("9"), "range stored: {told}");
        }
    }

    /// A run closed at the key it started after is not due, and the runs before it still are.
    #[test]
    fn a_run_whose_rows_the_next_one_read_again_is_not_due() {
        let s = StateStore::open_in_memory().unwrap();
        record(&s, &inc(1, None, "5"));
        died(&s, 2, Some(("5", "5")));
        record(&s, &inc(3, Some("5"), "12"));
        assert_eq!(due(&s), named(&[("r1", None), ("r3", Some("5"))]));
    }

    /// Of two neighbours without a range the later one's rows are not told.
    #[test]
    fn two_runs_without_a_range_do_not_read_from_the_first_key() {
        let s = StateStore::open_in_memory().unwrap();
        record(&s, &inc(1, None, "5"));
        died(&s, 2, None);
        died(&s, 3, None);
        let runs = s
            .history(RunScope::new("orders", SOURCE))
            .promise()
            .unwrap()
            .due()
            .stands;
        let told: Vec<_> = runs.iter().map(|r| r.strategy.as_deref()).collect();
        assert_eq!(told, [Some("incremental"), Some("incremental"), None]);
    }

    /// Each run of the history `s` by what the record tells of it.
    fn standings(s: &StateStore) -> Vec<&'static str> {
        let promise = s.history(RunScope::new("orders", SOURCE)).promise();
        let told = |run: PromisedRun| match run.standing {
            Standing::Own => "own",
            Standing::ReadAgain => "read again",
            Standing::Replaced => "replaced",
            Standing::BeforeWindow => "before a window",
            Standing::NotTold(_) => "not told",
        };
        promise.unwrap().runs.into_iter().map(told).collect()
    }

    /// Only a read from the first key replaces the runs before it: a time window does not, and a run whose mode is not on record goes on where a cursor run ended or hides them.
    #[test]
    fn only_a_read_from_the_first_key_replaces_the_runs_before_it() {
        let of = |mode| Ran {
            mode,
            range: [None, None],
            ..inc(1, None, "5")
        };
        for (before, mode, want) in [
            ("full", "full", ["replaced", "own"]),
            ("full", "chunked", ["replaced", "own"]),
            ("timewindow", "timewindow", ["before a window", "own"]),
            ("incremental", "timewindow", ["before a window", "own"]),
            ("timewindow", "full", ["replaced", "own"]),
            ("full", "", ["not told", "own"]),
            ("timewindow", "", ["not told", "own"]),
        ] {
            let s = StateStore::open_in_memory().unwrap();
            record(&s, &of(before));
            record(&s, &Ran { n: 2, ..of(mode) });
            assert_eq!(standings(&s), want, "{before}, then {mode:?}");
        }
        let s = StateStore::open_in_memory().unwrap();
        record(&s, &inc(1, None, "5"));
        record(&s, &Ran { n: 2, ..of("") });
        record(&s, &inc(3, Some("9"), "12"));
        assert_eq!(standings(&s), ["own"; 3], "the neighbours tell its keys");
        let history = s.history(RunScope::new("orders", SOURCE));
        let middle = history.promise().unwrap().runs.swap_remove(1);
        let keys = [middle.cursor_low, middle.cursor_high];
        assert_eq!(keys.map(Option::unwrap), ["5", "9"]);
    }

    /// A break in the cursor chain and a full read each end the walk; only the break leaves the runs before it not told.
    #[test]
    fn the_walk_ends_at_a_break_and_at_a_full_read() {
        let s = StateStore::open_in_memory().unwrap();
        record(&s, &inc(1, None, "5"));
        record(&s, &inc(2, Some("7"), "9"));
        record(&s, &inc(3, Some("9"), "11"));
        assert_eq!(due(&s), named(&[("r2", Some("7")), ("r3", Some("9"))]));
        let untold = |s: &StateStore| {
            let history = s.history(RunScope::new("orders", SOURCE));
            let due = history.promise().unwrap().due();
            let lost = |run: &str| due.lost_untold("orders", |r| r.run_id == run);
            [lost("r1"), lost("r2")].map(|said| said.join("\n"))
        };
        let [said, other] = untold(&s);
        for want in [
            "(r1)",
            "r1 ended at `5`",
            "r2, started at `7`",
            "state reset",
        ] {
            assert!(said.contains(want), "{want}: {said}");
        }
        assert_eq!(other, "", "a run after the break is due, not untold");
        let full = Ran {
            mode: "chunked",
            range: [Some("9"), Some("20")],
            ..inc(4, None, "20")
        };
        record(&s, &full);
        assert_eq!(due(&s), named(&[("r4", None)]));
        assert_eq!(untold(&s), ["", ""], "the full read replaced them");
    }

    /// A resumed keyset run reads past the run before it, and its first page names a read from the first key.
    #[test]
    fn a_resumed_keyset_run_starts_where_the_run_before_it_ended() {
        let s = StateStore::open_in_memory().unwrap();
        let paged = |n, low, high, parts| Ran {
            n,
            mode: "keyset",
            range: [Some(low), Some(high)],
            parts,
        };
        record(
            &s,
            &paged(1, "1", "9", &[("old_keyset_start.parquet", Some("9"))]),
        );
        record(
            &s,
            &paged(2, "1", "4", &[("x_keyset_start.parquet", Some("4"))]),
        );
        record(
            &s,
            &paged(
                3,
                "6",
                "8",
                &[
                    ("x_keyset_1.parquet", Some("6")),
                    ("x_keyset_2.parquet", Some("8")),
                ],
            ),
        );
        assert_eq!(due(&s), named(&[("r2", None), ("r3", Some("4"))]));
    }

    /// The files of a change stream are due back to the newest baseline of their own table under the same destination.
    #[test]
    fn a_change_stream_is_due_back_to_the_baseline_of_each_table() {
        let s = StateStore::open_in_memory().unwrap();
        for n in 1..=4 {
            let cdc = Ran {
                mode: "cdc",
                range: [None, None],
                parts: &[("a/1.parquet", None), ("b/1.parquet", None)],
                ..inc(n, None, "")
            };
            record(&s, &cdc);
        }
        let files = |s: &StateStore| -> Vec<String> {
            let due = s
                .history(RunScope::new("orders", SOURCE))
                .promise()
                .unwrap()
                .due()
                .stands;
            due.iter()
                .flat_map(|d| {
                    d.files
                        .iter()
                        .map(|f| format!("{}:{}", d.run_id, f.file_name))
                })
                .map(|f| f.replace("/1.parquet", ""))
                .collect()
        };
        let taken = |table: &str, at: &str, run: &str, uri: &str| {
            s.runs().begin_run(run, "leg", uri, at).unwrap();
            s.baselines()
                .mark_snapshot_done("orders", table, uri, run)
                .unwrap();
            s.db.execute(
                "UPDATE cdc_snapshot SET completed_at = ?1 WHERE run_id = ?2",
                &[at.into(), run.into()],
            )
            .unwrap();
        };
        assert_eq!(files(&s).len(), 8, "no baseline recorded");
        taken("a", "2027-01-09T00:00:00Z", "b0", "file:///elsewhere");
        assert_eq!(files(&s).len(), 8, "a baseline of another destination");
        taken("a", "2027-01-01T00:00:00Z", "b1", "file:///out/a/snapshot");
        taken("b", "2027-01-04T00:00:00Z", "b2", "file:///out/b/snapshot");
        assert_eq!(files(&s), ["r1:a", "r2:a", "r3:a", "r4:a", "r4:b"]);
        let legs = |export| s.history(RunScope::new(export, SOURCE)).baseline_exports();
        assert_eq!(legs("orders").unwrap(), ["leg"]);
        assert_eq!(legs("leg").unwrap(), Vec::<String>::new());
    }

    /// The units of a split are one read of the whole: they replace the run before them and the units of an earlier split, and a later whole run replaces them.
    #[test]
    fn the_units_of_the_newest_split_are_due_instead_of_what_they_replaced() {
        let s = StateStore::open_in_memory().unwrap();
        let whole = |n| Ran {
            mode: "chunked",
            range: [None, None],
            ..inc(n, None, "")
        };
        let ids = || -> Vec<String> { due(&s).into_iter().map(|(run, _)| run).collect() };
        record(&s, &whole(1));
        for (n, unit) in [
            (2, "orders#0"),
            (3, "orders#1"),
            (4, "orders#2"),
            (4, "orders#x"),
        ] {
            record_as(&s, unit, &format!("{unit}-{n}"), &whole(n));
        }
        assert_eq!(ids(), ["orders#0-2", "orders#1-3", "orders#2-4"]);
        for (n, unit) in [(5, "orders#1"), (6, "orders#0")] {
            record_as(&s, unit, &format!("{unit}-{n}"), &whole(n));
        }
        assert_eq!(ids(), ["orders#1-5", "orders#0-6"]);
        record(&s, &whole(7));
        assert_eq!(ids(), ["r7"]);
        record_as(&s, "orders#0", "orders#0-7", &whole(7));
        assert_eq!(ids(), ["r7"], "begun together");
    }

    /// Every run that logged a part is told with its standing and the tables that took it; the newest at a destination is none once a load took it, and another source's runs are not told.
    #[test]
    fn every_delivered_run_is_told_with_its_standing_and_its_tables() {
        let s = StateStore::open_in_memory().unwrap();
        record(&s, &inc(1, None, "5"));
        record(&s, &inc(2, None, "7"));
        died(&s, 3, Some(("7", "7")));
        record(&s, &inc(4, Some("7"), "9"));
        record(
            &s,
            &Ran {
                parts: &[],
                ..inc(5, Some("9"), "9")
            },
        );
        for (server, table) in [("ch:9000", "b"), ("", "p.d.a")] {
            s.db.execute(
                "INSERT INTO loaded_source_run (target_server, target_table, source_run_id, load_id, loaded_at) \
                 VALUES (?1, ?2, 'r2', 'l', '2027-01-09T00:00:00Z')",
                &[server.into(), table.into()],
            )
            .unwrap();
        }
        let promise = |source| {
            s.history(RunScope::new("orders", source))
                .promise()
                .unwrap()
        };
        let told = promise(SOURCE);
        let standing: Vec<_> = told
            .runs
            .iter()
            .map(|r| (r.run_id.as_str(), r.standing.clone()))
            .collect();
        assert_eq!(
            standing,
            [
                ("r1", Standing::Replaced),
                ("r2", Standing::Own),
                ("r3", Standing::ReadAgain),
                ("r4", Standing::Own),
            ]
        );
        let tables: Vec<_> = told.runs.iter().map(|r| r.loaded_into.clone()).collect();
        let took = vec![
            TargetTable::new("", "p.d.a"),
            TargetTable::new("ch:9000", "b"),
        ];
        assert_eq!(tables, [vec![], took, vec![], vec![]]);
        let newest = |p: &Promise, uri| p.newest_at(uri).map(|r| r.run_id.clone());
        assert_eq!(newest(&told, "file:///out/").as_deref(), Some("r4"));
        assert_eq!(newest(&told, "file:///elsewhere"), None);
        assert_eq!(
            told.due()
                .stands
                .into_iter()
                .map(|r| r.run_id)
                .collect::<Vec<_>>(),
            ["r4"]
        );
        assert!(promise("postgres://h:5432/other").runs.is_empty());
        s.db.execute(
            "INSERT INTO loaded_source_run (target_table, source_run_id, load_id, loaded_at) \
             VALUES ('t', 'r4', 'l', '2027-01-09T00:00:00Z')",
            &[],
        )
        .unwrap();
        assert_eq!(newest(&promise(SOURCE), URI), None);
    }

    /// A run `rivet load` took is not due, and the runs before it still are.
    #[test]
    fn a_loaded_run_is_not_due() {
        let s = StateStore::open_in_memory().unwrap();
        record(&s, &inc(1, None, "5"));
        record(&s, &inc(2, Some("5"), "9"));
        s.loads()
            .store_load(&LoadRecord {
                load_id: "l".into(),
                export_name: "orders".into(),
                target: TargetTable::new("", "db.orders"),
                warehouse: "clickhouse".into(),
                mode: "append".into(),
                source_run_ids: vec!["r2".into()],
                rows_loaded: 1,
                status: LoadStatus::Success.as_str().into(),
                finished_at: "2027-01-03T00:00:00Z".into(),
                source_ident: String::new(),
            })
            .unwrap();
        assert_eq!(due(&s), named(&[("r1", None)]));
    }
}
