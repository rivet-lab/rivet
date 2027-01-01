//! Which delivered runs of an export have to be at their destination: the one answer `--resume`, `validate` and `load` share.

use std::collections::HashMap;

use crate::error::Result;
use crate::state::run_status_store::{is_at, own_runs};
use crate::state::{FileRecord, RunScope, Runs};

/// A delivered run whose files have to be at the destination, told from the state alone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DueRun {
    pub run_id: String,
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
    /// The parts it logged, in write order.
    pub files: Vec<FileRecord>,
}

/// One recorded run with what decides whether it is due.
struct Recorded {
    run: DueRun,
    loaded: bool,
    page_highs: Vec<String>,
}

/// Where a run started to read.
#[derive(Debug, PartialEq, Eq)]
enum Start {
    FirstKey,
    /// Past the key the run before it ended at.
    Past(String),
    /// In its own middle: a killed run that was resumed records where the resume went on.
    OwnPage,
    /// Where the stream stood: the change runs before it are due beside it.
    Stream,
}

/// A table of a change stream taken whole; the changes drained before it are in it.
struct Baseline {
    table: String,
    completed_at: String,
    /// Where its run delivered; `None` when the ledger lost that run.
    prefix: Option<String>,
}

/// Take out of the change run `run` the files whose table has a later baseline under the same destination; a file in no table's folder is of any.
fn drop_rebased(run: &mut DueRun, baselines: &[Baseline]) {
    let here: Vec<&Baseline> = baselines
        .iter()
        .filter(|b| b.prefix.as_ref().is_none_or(|p| is_within(p, &run.prefix)))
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
fn is_within(prefix: &str, uri: &str) -> bool {
    is_at(prefix, uri) || prefix.starts_with(&format!("{}/", uri.trim_end_matches('/')))
}

/// The name every first page of a keyset read from the first key carries.
const FIRST_PAGE: &str = "_keyset_start";

impl Recorded {
    /// Where the run started to read.
    fn start(&self) -> Start {
        let paged = matches!(self.run.strategy.as_deref(), Some("incremental" | "keyset"));
        if self.run.strategy.as_deref() == Some("cdc") {
            return Start::Stream;
        }
        let first = |f: &FileRecord| f.file_name.contains(FIRST_PAGE);
        match &self.run.cursor_low {
            Some(low) if paged && !self.run.files.iter().any(first) => {
                match self.page_highs.contains(low) {
                    true => Start::OwnPage,
                    false => Start::Past(low.clone()),
                }
            }
            Some(_) | None => Start::FirstKey,
        }
    }
}

/// The runs of `newest_first` back to the one that read from the first key, each with the key it read past; what ran before that one is superseded.
fn standing(newest_first: Vec<Recorded>) -> Vec<Recorded> {
    let mut chain: Vec<Recorded> = Vec::new();
    let mut next = None;
    for mut recorded in newest_first {
        let high = recorded.run.cursor_high.clone();
        match &next {
            Some(Start::FirstKey) => break,
            Some(Start::Past(low)) if high.as_ref() != Some(low) => break,
            Some(Start::OwnPage) => {
                if let Some(later) = chain.last_mut() {
                    later.run.cursor_low.clone_from(&high);
                }
            }
            Some(Start::Past(_) | Start::Stream) | None => {}
        }
        let start = recorded.start();
        if start == Start::FirstKey {
            recorded.run.cursor_low = None;
        }
        next = Some(start);
        chain.push(recorded);
    }
    chain
}

impl DueRun {
    /// Whether the run delivered to `uri` itself.
    pub fn is_at(&self, uri: &str) -> bool {
        is_at(&self.prefix, uri)
    }

    /// Whether the run delivered to `uri` or to a folder under it.
    pub fn is_within(&self, uri: &str) -> bool {
        is_within(&self.prefix, uri)
    }
}

impl Runs<'_> {
    /// The runs of `scope` whose parts have to be at the destination still, oldest first, wherever each delivered: not those `rivet load` recorded as loaded, nor those a later read from the first key or a later baseline superseded.
    pub fn due_runs(&self, scope: RunScope<'_>) -> Result<Vec<DueRun>> {
        let baselines = self.baselines_of(scope)?;
        let due: Vec<DueRun> = standing(self.delivered(scope)?)
            .into_iter()
            .filter(|r| !r.loaded)
            .filter_map(|mut r| {
                if r.start() == Start::Stream {
                    drop_rebased(&mut r.run, &baselines);
                }
                (!r.run.files.is_empty()).then_some(r)
            })
            .map(|r| r.run)
            .rev()
            .collect();
        Ok(seeded!(
            "lost-file-of-an-earlier-run-untold",
            due.into_iter().rev().take(1).collect(),
            due
        ))
    }

    /// The baselines of the change stream `scope` names.
    fn baselines_of(&self, scope: RunScope<'_>) -> Result<Vec<Baseline>> {
        self.store.db.query(
            "SELECT s.table_name, s.completed_at, r.prefix FROM cdc_snapshot s \
             LEFT JOIN run_status r ON r.run_id = s.run_id WHERE s.export_name = ?1",
            &[scope.export.into()],
            |r| Baseline {
                table: r.text(0),
                completed_at: r.text(1),
                prefix: r.opt_text(2),
            },
        )
    }

    /// Every successful run of `scope` that logged a part, newest first.
    fn delivered(&self, scope: RunScope<'_>) -> Result<Vec<Recorded>> {
        let own = own_runs();
        let of_run = |column: &str| {
            format!(
                "(SELECT m.{column} FROM export_metrics m WHERE m.run_id = run_status.run_id \
                 AND m.status = 'success' ORDER BY m.id DESC LIMIT 1)"
            )
        };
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
        let runs = self.store.db.query(
            &format!(
                "SELECT run_id, started_at, finished_at, prefix, \
                 CAST((SELECT COUNT(*) FROM loaded_source_run l \
                       WHERE l.source_run_id = run_status.run_id) AS BIGINT), {}, {}, {}, {} \
                 FROM run_status WHERE {own} AND status = 'success' ORDER BY started_at DESC",
                of_run("mode"),
                of_run("cursor_min"),
                of_run("cursor_max"),
                of_run("schema_fingerprint"),
            ),
            &params,
            |r| Recorded {
                run: DueRun {
                    run_id: r.text(0),
                    prefix: r.text(3),
                    started_at: r.text(1),
                    finished_at: r.opt_text(2).unwrap_or_default(),
                    strategy: r.opt_text(5),
                    cursor_low: r.opt_text(6),
                    cursor_high: r.opt_text(7),
                    schema_fingerprint: r.opt_text(8),
                    files: Vec::new(),
                },
                loaded: r.i64(4) > 0,
                page_highs: Vec::new(),
            },
        )?;
        Ok(runs
            .into_iter()
            .filter_map(|mut recorded| {
                let (kept, highs) = files.remove(&recorded.run.run_id)?;
                recorded.run.files = kept;
                recorded.page_highs = highs;
                Some(recorded)
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use crate::state::{DueRun, FilePart, MetricRow, RunScope, StateStore};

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
        let (run, at) = (
            format!("r{}", ran.n),
            format!("2027-01-0{}T00:00:00Z", ran.n),
        );
        s.runs().begin_run(&run, "orders", URI, &at).unwrap();
        s.runs().record_run_source(&run, SOURCE).unwrap();
        s.runs().finish_run(&run, "success", &at).unwrap();
        for (file_name, cursor_high) in ran.parts {
            s.parts()
                .record_file(FilePart {
                    run_id: &run,
                    export_name: "orders",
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
                export_name: "orders".into(),
                run_id: run,
                status: "success".into(),
                mode: Some(ran.mode.into()),
                cursor_min: low,
                cursor_max: high,
                ..Default::default()
            })
            .unwrap();
    }

    /// The due runs of `s` at `URI` with the key each read past.
    fn due(s: &StateStore) -> Vec<(String, Option<String>)> {
        s.runs()
            .due_runs(RunScope::new("orders", SOURCE))
            .unwrap()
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
        let one = s.runs().due_runs(RunScope::new("orders", SOURCE)).unwrap();
        let places = ["file:///out/", "file:///", "file:///ou", "file:///out/a"];
        let at = |d: &DueRun| places.map(|uri| (d.is_at(uri), d.is_within(uri)));
        let (here, above, neither) = ((true, true), (false, true), (false, false));
        assert_eq!(one.first().map(at), Some([here, above, neither, neither]));
    }

    /// A break in the cursor chain and a full read each end the walk.
    #[test]
    fn the_walk_ends_at_a_break_and_at_a_full_read() {
        let s = StateStore::open_in_memory().unwrap();
        record(&s, &inc(1, None, "5"));
        record(&s, &inc(2, Some("7"), "9"));
        assert_eq!(due(&s), named(&[("r2", Some("7"))]));
        let full = Ran {
            mode: "chunked",
            range: [Some("9"), Some("20")],
            ..inc(3, None, "20")
        };
        record(&s, &full);
        assert_eq!(due(&s), named(&[("r3", None)]));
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
            let due = s.runs().due_runs(RunScope::new("orders", SOURCE)).unwrap();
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
    }

    /// A run `rivet load` took is not due, and the runs before it still are.
    #[test]
    fn a_loaded_run_is_not_due() {
        use crate::state::{LoadRecord, LoadStatus, TargetTable};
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
