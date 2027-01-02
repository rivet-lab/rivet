use crate::error::Result;
use crate::scalar::to_i64;

use std::collections::HashSet;

use crate::state::StateStore;
use crate::state::cursor::placeholders;
use crate::state::metrics::ReadRange;
use crate::state::metrics::whole_runs;
use crate::state::row::StateParam;

/// The `run_status` ledger — a best-effort ADVISORY record of each export run's lifecycle.
pub struct RunStatusRow {
    pub run_id: String,
    pub export_name: String,
    pub prefix: String,
    pub status: String,
    pub started_at: String,
    pub finished_at: String,
}

/// What `finish_run_checked` did — the CLI's three honest answers.
#[derive(Debug, PartialEq, Eq)]
pub enum FinishOutcome {
    /// The row was `running` and is now `interrupted`.
    Stamped,
    /// Nothing to do — the row already carries this terminal status.
    AlreadyTerminal(String),
    /// No such run id: refuse loudly, never "success" on a typo.
    NotFound,
}

/// The `run_status.stops_on_lost_lease` value of a run that stops with `RIVET_STATE_RUN_LEASE_LOST` when its export lease is taken over.
const STOPS_ON_LOST_LEASE: i64 = 1;

/// How a run ends when another run takes its export lease, as its ledger row records it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OnLeaseLoss {
    /// The run stops with `RIVET_STATE_RUN_LEASE_LOST` and publishes nothing.
    Stops,
    /// The row carries no mark: a release without the stop wrote it, and it can still publish a manifest.
    NotRecorded,
}

impl OnLeaseLoss {
    /// The mark read from `run_status.stops_on_lost_lease`; an absent or unknown value is no record.
    fn from_column(value: Option<i64>) -> Self {
        if value == Some(STOPS_ON_LOST_LEASE) {
            Self::Stops
        } else {
            Self::NotRecorded
        }
    }
}

/// A run the state records as `running`, with how it ends when its lease is lost.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedRun {
    pub run_id: String,
    pub on_lease_loss: OnLeaseLoss,
    /// The URI of the destination prefix it wrote under.
    pub prefix: String,
    /// The mode the run read in, when it recorded a part or its end.
    pub mode: Option<String>,
}

/// The mode a `run_status` row's run recorded in its metrics.
const MODE_OF_THE_RUN: &str = "(SELECT MAX(m.mode) FROM export_metrics m WHERE m.run_id = run_status.run_id AND m.mode <> '')";

/// The `run_status` rows of `?1` (export) reading `?2` (source), or recorded before sources were: the one place a run history is scoped.
pub(super) fn own_runs() -> &'static str {
    seeded!(
        "prefix-verdict-keyed-by-export",
        "export_name = ?1 AND (source = ?2 OR source IS NOT NULL OR source IS NULL)",
        "export_name = ?1 AND (source = ?2 OR source IS NULL)"
    )
}

/// The rows of [`own_runs`] that are still `running`.
fn dead_run_rows() -> String {
    format!("{} AND status = 'running'", own_runs())
}

/// Whether the destination `prefix` a run of `export` recorded is `uri`, a trailing slash or a relative spelling aside.
pub(super) fn is_at(prefix: &str, uri: &str, export: &str) -> bool {
    let (prefix, want) = (prefix.trim_end_matches('/'), uri.trim_end_matches('/'));
    crate::config::destination::continues_at(prefix, want, export)
}

/// The `export_metrics` rows of `?1` whose run is among the `run_status` rows `runs` selects, has no run, or is a run the ledger lost: the one place a metric history is scoped.
pub(super) fn scoped_metrics(runs: &str) -> String {
    format!(
        "export_name = ?1 AND ( \
         run_id IN (SELECT run_id FROM run_status WHERE {runs}) \
         OR run_id IS NULL OR run_id NOT IN (SELECT run_id FROM run_status))"
    )
}

/// A table that holds rows of a run and names the run but not its source.
#[derive(Debug, Clone, Copy)]
pub(super) enum RunTable {
    Metrics,
    Files,
    CdcSnapshots,
}

impl RunTable {
    /// The table's name in the state database.
    fn name(self) -> &'static str {
        match self {
            Self::Metrics => "export_metrics",
            Self::Files => "file_log",
            Self::CdcSnapshots => "cdc_snapshot",
        }
    }
}

/// Whether a row recorded under the source `stored` belongs to `scope`; a row of no source belongs to every source, and a scope of no source holds every row.
pub(super) fn is_of_scope(scope: RunScope<'_>, stored: Option<&str>) -> bool {
    seeded!(
        "run-history-read-by-export-name",
        true,
        scope.source.is_empty() || crate::state::checkpoint::chunk_run_is_of(scope.source, stored)
    )
}

/// One export of one source: the key a run lease, a dead run's row and a prefix verdict read the run history by.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunScope<'a> {
    pub export: &'a str,
    pub source: &'a str,
}

impl<'a> RunScope<'a> {
    /// The runs of `export` reading `source` (`SourceConfig::state_key`).
    pub fn new(export: &'a str, source: &'a str) -> Self {
        Self { export, source }
    }
}

/// The status of the runs.
pub struct Runs<'a> {
    pub(super) store: &'a StateStore,
}

/// The runs of one export that the state records at one destination.
pub struct RunsAt<'a> {
    store: &'a StateStore,
    scope: RunScope<'a>,
    uri: &'a str,
}

impl<'a> RunsAt<'a> {
    /// The runs of `scope` at the destination `uri`.
    pub fn new(store: &'a StateStore, scope: RunScope<'a>, uri: &'a str) -> Self {
        Self { store, scope, uri }
    }

    /// The newest run and its status, whatever that status is.
    pub fn newest(&self) -> Result<Option<(String, String)>> {
        self.newest_where("")
    }

    /// The newest run that also meets the SQL condition `extra`, and its status.
    fn newest_where(&self, extra: &str) -> Result<Option<(String, String)>> {
        let recorded = self.store.db.query(
            &format!(
                "SELECT run_id, status, prefix FROM run_status WHERE {} {extra} ORDER BY started_at DESC",
                own_runs()
            ),
            &[self.scope.export.into(), self.scope.source.into()],
            |r| ((r.text(0), r.text(1)), r.text(2)),
        )?;
        Ok(recorded
            .into_iter()
            .find_map(|(run, prefix)| is_at(&prefix, self.uri, self.scope.export).then_some(run)))
    }

    /// The newest run of a `--split` unit (`{export}#{i}`) of the export that did not end in success.
    pub fn unfinished_unit(&self) -> Result<Option<String>> {
        let recorded = self.store.db.query(
            "SELECT run_id, export_name, prefix, source FROM run_status \
             WHERE export_name LIKE ?1 || '#%' AND status <> 'success' ORDER BY started_at DESC",
            &[self.scope.export.into()],
            |r| (r.text(0), r.text(1), r.text(2), r.opt_text(3)),
        )?;
        let is_unit = |name: &str| {
            name.strip_prefix(self.scope.export)
                .and_then(|rest| rest.strip_prefix('#'))
                .is_some_and(|ordinal| ordinal.parse::<usize>().is_ok())
        };
        Ok(recorded
            .into_iter()
            .find(|(_, name, prefix, source)| {
                is_unit(name)
                    && is_at(prefix, self.uri, self.scope.export)
                    && is_of_scope(self.scope, source.as_deref())
            })
            .map(|(run, ..)| run))
    }
}

/// The run an attempt ends: its own, or the one it went on with in its place.
pub struct ContinuedRun<'a> {
    store: &'a StateStore,
    run_id: &'a str,
    opened_as: &'a str,
}

impl<'a> ContinuedRun<'a> {
    /// The run `run_id` of an attempt that opened it.
    pub fn own(store: &'a StateStore, run_id: &'a str) -> Self {
        Self::new(store, run_id, run_id)
    }

    /// The run `run_id`, continued by the attempt opened as `opened_as`.
    pub fn new(store: &'a StateStore, run_id: &'a str, opened_as: &'a str) -> Self {
        Self {
            store,
            run_id,
            opened_as,
        }
    }

    /// End the run over the `range` it read; of a continued one the attempt's start moves to its row and the attempt's own row goes, so one delivery is one run.
    pub fn finish(&self, status: &str, finished_at: &str, range: &ReadRange<'_>) -> Result<()> {
        if self.opened_as == self.run_id {
            return self.close_over(status, finished_at, range);
        }
        let (runs, db) = (self.store.runs(), &self.store.db);
        db.transaction(|| {
            self.close_over(status, finished_at, range)?;
            db.execute(
                "UPDATE run_status SET started_at = (SELECT a.started_at FROM run_status a WHERE a.run_id = ?2) \
                 WHERE run_id = ?1 AND EXISTS (SELECT 1 FROM run_status a WHERE a.run_id = ?2)",
                &[self.run_id.into(), self.opened_as.into()],
            )?;
            db.execute(
                "DELETE FROM run_status WHERE run_id = ?2 AND EXISTS (SELECT 1 FROM run_status r WHERE r.run_id = ?1)",
                &[self.run_id.into(), self.opened_as.into()],
            )?;
            runs.finish_run(self.opened_as, status, finished_at)
        })
    }

    /// End the run's own row, and store `range` on its open metrics row in the same request, so a run that dies before its final metrics still tells how far it read.
    fn close_over(&self, status: &str, finished_at: &str, range: &ReadRange<'_>) -> Result<()> {
        const KEEP: &str = "UPDATE export_metrics SET cursor_min = ?2, cursor_max = ?3, \
             schema_fingerprint = COALESCE(?4, schema_fingerprint) \
             WHERE status <> 'success' AND cursor_max IS NULL \
             AND id = (SELECT MAX(id) FROM export_metrics WHERE run_id = ?1)";
        let kept = [
            self.run_id.into(),
            range.low.into(),
            range.high.into(),
            range.schema_fingerprint.into(),
        ];
        match &self.store.db.state_ref {
            crate::state::StateRef::Postgres(_) => {
                let closed = [status.into(), finished_at.into()];
                let params: Vec<StateParam> = kept.into_iter().chain(closed).collect();
                self.store.db.execute(
                    &format!(
                        "WITH kept AS ({KEEP}) \
                         UPDATE run_status SET status = ?5, finished_at = ?6 WHERE run_id = ?1"
                    ),
                    &params,
                )?;
                Ok(())
            }
            crate::state::StateRef::Sqlite(_) => self.store.db.transaction(|| {
                self.store.db.execute(KEEP, &kept)?;
                self.store
                    .runs()
                    .finish_run(self.run_id, status, finished_at)
            }),
        }
    }
}

impl Runs<'_> {
    /// Record an export run as `running` at its START.
    pub fn begin_run(
        &self,
        run_id: &str,
        export_name: &str,
        prefix: &str,
        started_at: &str,
    ) -> Result<()> {
        let (stamp, status_slot, mut params) = match &self.store.db.state_ref {
            crate::state::StateRef::Postgres(_) => (
                "to_char(clock_timestamp() AT TIME ZONE 'UTC', \
                 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"+00:00\"')",
                "?4",
                vec![run_id.into(), export_name.into(), prefix.into()],
            ),
            crate::state::StateRef::Sqlite(_) => (
                "?4",
                "?5",
                vec![
                    run_id.into(),
                    export_name.into(),
                    prefix.into(),
                    started_at.into(),
                ],
            ),
        };
        params.push(seeded!("run-recorded-success-at-its-start", "success", "running").into());
        self.store.db.execute(
            &format!(
                "INSERT INTO run_status
                   (run_id, export_name, prefix, status, started_at, finished_at, stops_on_lost_lease)
                 VALUES (?1, ?2, ?3, {status_slot}, {stamp}, NULL, {STOPS_ON_LOST_LEASE})
                 ON CONFLICT(run_id) DO UPDATE SET
                     export_name = excluded.export_name,
                     prefix      = excluded.prefix,
                     status      = 'running',
                     started_at  = excluded.started_at,
                     finished_at = NULL,
                     stops_on_lost_lease = excluded.stops_on_lost_lease"
            ),
            &params,
        )?;
        Ok(())
    }

    /// Transition a run to a terminal status (`success` | `failed` | `interrupted`) at finalize.
    pub fn finish_run(&self, run_id: &str, status: &str, finished_at: &str) -> Result<()> {
        self.store.db.execute(
            "UPDATE run_status SET status = ?2, finished_at = ?3 WHERE run_id = ?1",
            &[run_id.into(), status.into(), finished_at.into()],
        )?;
        Ok(())
    }

    /// Is a LIVE extract writing `prefix`?
    pub fn has_active_run_on_prefix(&self, prefix: &str) -> Result<bool> {
        let sql = format!(
            "SELECT 1 FROM run_status r WHERE {} LIMIT 1",
            live_on_prefix("r", "?1")
        );
        Ok(self
            .store
            .db
            .query_opt(&sql, &[prefix.into()], |_| ())?
            .is_some())
    }

    /// The prefix and start time the ledger holds for `run_id`.
    pub fn where_run_wrote(&self, run_id: &str) -> Result<Option<(String, String)>> {
        self.store.db.query_opt(
            "SELECT prefix, started_at FROM run_status WHERE run_id = ?1",
            &[run_id.into()],
            |r| (r.text(0), r.text(1)),
        )
    }

    /// The status of ONE run-status row, or `None` when no row exists.
    pub fn run_status_of(&self, run_id: &str) -> Result<Option<String>> {
        let sql = "SELECT status FROM run_status WHERE run_id = ?1";
        Ok(self
            .store
            .db
            .query(sql, &[run_id.into()], |r| r.text(0))?
            .into_iter()
            .next())
    }

    /// The newest journaled run of `scope` and its status, or `None` when the ledger holds none.
    pub fn newest_run(&self, scope: RunScope<'_>) -> Result<Option<(String, String)>> {
        self.store.db.query_opt(
            &format!(
                "SELECT run_id, status FROM run_status WHERE {} ORDER BY started_at DESC LIMIT 1",
                own_runs()
            ),
            &[scope.export.into(), scope.source.into()],
            |r| (r.text(0), r.text(1)),
        )
    }

    /// Whether the newest `export_metrics` row of `scope`'s runs is `failed`; a row of no run, or of a run the ledger lost, counts, and one of a run refused before it began (an empty `mode`) does not. A good repair settles the failed run before it; one that failed or died leaves it as it was.
    pub fn last_run_failed(&self, scope: RunScope<'_>) -> Result<bool> {
        let newest = self.store.db.query_opt(
            &format!(
                "SELECT status FROM export_metrics WHERE {} AND ({} OR status = 'success') {} ORDER BY id DESC LIMIT 1",
                scoped_metrics(own_runs()),
                whole_runs(),
                seeded!(
                    "refusal-counted-as-a-failed-run",
                    "",
                    "AND (mode IS NULL OR mode <> '')"
                )
            ),
            &[scope.export.into(), scope.source.into()],
            |r| r.text(0),
        )?;
        Ok(newest.as_deref() == Some("failed"))
    }

    /// The newest run of `scope` that finished `success` at the destination `uri`.
    pub fn newest_success_run(&self, scope: RunScope<'_>, uri: &str) -> Result<Option<String>> {
        self.newest_success_run_where(scope, uri, "")
    }

    /// The newest run of `scope` that finished `success` at `uri` and logged at least one part.
    pub fn newest_delivering_run(&self, scope: RunScope<'_>, uri: &str) -> Result<Option<String>> {
        self.newest_success_run_where(
            scope,
            uri,
            "AND EXISTS (SELECT 1 FROM file_log f WHERE f.run_id = run_status.run_id)",
        )
    }

    /// The newest `success` run of `scope` at `uri` that also meets `extra`; `None` when `rivet load` has consumed it, since `cleanup_source` may have removed its delivery.
    fn newest_success_run_where(
        &self,
        scope: RunScope<'_>,
        uri: &str,
        extra: &str,
    ) -> Result<Option<String>> {
        let here = RunsAt::new(self.store, scope, uri);
        match here.newest_where(&format!("AND status = 'success' {extra}"))? {
            Some((run, _)) if self.was_loaded(&run)? => Ok(None),
            newest => Ok(newest.map(|(run, _)| run)),
        }
    }

    /// Whether `rivet load` recorded `run_id` as a source run it loaded.
    fn was_loaded(&self, run_id: &str) -> Result<bool> {
        Ok(self
            .store
            .db
            .query_opt(
                "SELECT 1 FROM loaded_source_run WHERE source_run_id = ?1 LIMIT 1",
                &[run_id.into()],
                |_| (),
            )?
            .is_some())
    }

    /// The condition that drops from `table` the rows of `scope.export` whose run another source made, with its parameters numbered from `first`; empty when no other source used the name.
    pub(super) fn drop_other_sources(
        &self,
        table: RunTable,
        scope: RunScope<'_>,
        first: usize,
    ) -> Result<(String, Vec<StateParam>)> {
        let table = table.name();
        let others: Vec<String> = self
            .store.db.query(
                &format!(
                    "SELECT DISTINCT s.source FROM {table} t JOIN run_status s ON s.run_id = t.run_id \
                     WHERE t.export_name = ?1 AND s.source IS NOT NULL"
                ),
                &[scope.export.into()],
                |r| r.text(0),
            )?
            .into_iter()
            .filter(|stored| !is_of_scope(scope, Some(stored)))
            .collect();
        if others.is_empty() {
            return Ok((String::new(), Vec::new()));
        }
        let marks = placeholders(first, others.len());
        Ok((
            format!(
                " AND NOT EXISTS (SELECT 1 FROM run_status s \
                 WHERE s.run_id = {table}.run_id AND s.source IN ({marks}))"
            ),
            others.into_iter().map(StateParam::from).collect(),
        ))
    }

    /// The export and the source `run_id` recorded, or `None` for a run of no source and one the ledger never saw.
    pub fn scope_of_run(&self, run_id: &str) -> Result<Option<(String, String)>> {
        self.store.db.query_opt(
            "SELECT export_name, source FROM run_status WHERE run_id = ?1 AND source IS NOT NULL",
            &[run_id.into()],
            |r| (r.text(0), r.text(1)),
        )
    }

    /// Whether a run of `scope` finished `success` at the destination `uri`.
    pub fn has_recorded_success(&self, scope: RunScope<'_>, uri: &str) -> Result<bool> {
        let recorded = self.store.db.query(
            "SELECT DISTINCT prefix, source FROM run_status WHERE export_name = ?1 AND status = 'success'",
            &[scope.export.into()],
            |r| (r.text(0), r.opt_text(1)),
        )?;
        Ok(recorded.iter().any(|(p, stored)| {
            is_at(p, uri, scope.export) && is_of_scope(scope, stored.as_deref())
        }))
    }

    /// The destination prefix one run recorded at its start, or `None` when the ledger never saw it.
    pub fn run_prefix_of(&self, run_id: &str) -> Result<Option<String>> {
        let sql = "SELECT prefix FROM run_status WHERE run_id = ?1";
        Ok(self
            .store
            .db
            .query(sql, &[run_id.into()], |r| r.text(0))?
            .into_iter()
            .next())
    }

    /// The newest `running` row of `export_name`: the run a held run lease belongs to.
    pub fn newest_running_run(&self, export_name: &str, source: &str) -> Result<Option<String>> {
        self.store.db.query_opt(
            &format!(
                "SELECT run_id FROM run_status WHERE {} AND status = 'running' ORDER BY started_at DESC LIMIT 1",
                own_runs()
            ),
            &[export_name.into(), source.into()],
            |r| r.text(0),
        )
    }

    /// The run-status rows, newest first — `rivet state runs`.
    pub fn recent_run_status(&self, last: usize, running_only: bool) -> Result<Vec<RunStatusRow>> {
        const COLS: &str =
            "run_id, export_name, prefix, status, started_at, COALESCE(finished_at, '')";
        let sql = if running_only {
            format!(
                "SELECT {COLS} FROM run_status WHERE status = 'running' \
                 ORDER BY started_at DESC LIMIT ?1"
            )
        } else {
            format!("SELECT {COLS} FROM run_status ORDER BY started_at DESC LIMIT ?1")
        };
        self.store
            .db
            .query(&sql, &[to_i64(last).into()], |r| RunStatusRow {
                run_id: r.text(0),
                export_name: r.text(1),
                prefix: r.text(2),
                status: r.text(3),
                started_at: r.text(4),
                finished_at: r.text(5),
            })
    }

    /// [`Self::begin_run`] by a run that holds the export's run lease on `source`.
    pub fn begin_run_under_lease(
        &self,
        run_id: &str,
        export_name: &str,
        source: &str,
        prefix: &str,
        started_at: &str,
    ) -> Result<()> {
        self.store.db.transaction(|| {
            seeded!(
                "dead-runs-stay-running",
                0,
                self.interrupt_dead_runs(export_name, source, started_at)?
            );
            self.begin_run(run_id, export_name, prefix, started_at)?;
            self.record_run_source(run_id, source)
        })
    }

    /// Record that `run_id` applied the sealed plan `plan_id` to exit 0; returns whether a run row took it.
    pub fn record_applied_plan(&self, run_id: &str, plan_id: &str) -> Result<bool> {
        let n = self.store.db.execute(
            "UPDATE run_status SET plan_id = ?2 WHERE run_id = ?1",
            &[run_id.into(), plan_id.into()],
        )?;
        Ok(n > 0)
    }

    /// The newest finished run of `export_name` that applied the sealed plan `plan_id` to exit 0.
    pub fn run_that_applied_plan(
        &self,
        export_name: &str,
        plan_id: &str,
    ) -> Result<Option<String>> {
        self.store.db.query_opt(
            "SELECT run_id FROM run_status WHERE export_name = ?1 AND plan_id = ?2 \
             AND status IN ('success', 'skipped') ORDER BY started_at DESC LIMIT 1",
            &[export_name.into(), plan_id.into()],
            |r| r.text(0),
        )
    }

    /// Whether the newest successful run of `export_name` from `source` applied the sealed plan `plan_id`.
    pub fn cursor_last_moved_by_plan(
        &self,
        export_name: &str,
        source: &str,
        plan_id: &str,
    ) -> Result<bool> {
        let newest = self.store.db.query_opt(
            &format!(
                "SELECT COALESCE(plan_id, '') FROM run_status WHERE {} AND status = 'success' ORDER BY started_at DESC LIMIT 1",
                own_runs()
            ),
            &[export_name.into(), source.into()],
            |r| r.text(0),
        )?;
        Ok(newest.as_deref() == Some(plan_id))
    }

    /// Record the source `run_id` reads, which scopes the run lease that closes its row if it dies.
    pub fn record_run_source(&self, run_id: &str, source: &str) -> Result<()> {
        self.store.db.execute(
            "UPDATE run_status SET source = ?2 WHERE run_id = ?1",
            &[run_id.into(), source.into()],
        )?;
        Ok(())
    }

    /// The dead runs [`Self::interrupt_dead_runs`] closes, each with how it ends on a lost lease.
    pub fn dead_runs(&self, export_name: &str, source: &str) -> Result<Vec<RecordedRun>> {
        self.store.db.query(
            &format!(
                "SELECT run_id, stops_on_lost_lease, {MODE_OF_THE_RUN}, COALESCE(prefix, '') FROM run_status WHERE {}",
                dead_run_rows()
            ),
            &[export_name.into(), source.into()],
            |r| RecordedRun {
                run_id: r.text(0),
                on_lease_loss: OnLeaseLoss::from_column(r.opt_i64(1)),
                prefix: r.text(3),
                mode: r.opt_text(2),
            },
        )
    }

    /// The runs of `scope` at the destination `prefix` that failed, or were closed as dead by another run or by `rivet state finish-run`, from the newest successful run there of a mode outside `keeps_parts` on: that run reached the destination and removed the parts of every such run before it.
    pub fn unfinished_runs_nobody_cleaned_after(
        &self,
        scope: RunScope<'_>,
        prefix: &str,
        keeps_parts: &[&str],
    ) -> Result<Vec<RecordedRun>> {
        let ended = seeded!(
            "failed-runs-parts-forgotten",
            "'interrupted'",
            "'interrupted', 'failed'"
        );
        let closed = self.store.db.query(
            &format!(
                "SELECT run_id, stops_on_lost_lease, started_at, {MODE_OF_THE_RUN} FROM run_status \
                 WHERE {} AND prefix = ?3 AND status IN ({ended})",
                own_runs()
            ),
            &[scope.export.into(), scope.source.into(), prefix.into()],
            |r| {
                let run = RecordedRun {
                    run_id: r.text(0),
                    on_lease_loss: OnLeaseLoss::from_column(r.opt_i64(1)),
                    prefix: prefix.to_string(),
                    mode: r.opt_text(3),
                };
                (run, r.text(2))
            },
        )?;
        if closed.is_empty() {
            return Ok(Vec::new());
        }
        let cleaned = self.newest_delivery_outside(scope, prefix, keeps_parts)?;
        Ok(closed
            .into_iter()
            .filter(|(_, started)| cleaned.as_ref().is_none_or(|at| started >= at))
            .map(|(run, _)| run)
            .collect())
    }

    /// When the newest successful run of `scope` at `prefix` whose recorded mode is not among `modes` started.
    fn newest_delivery_outside(
        &self,
        scope: RunScope<'_>,
        prefix: &str,
        modes: &[&str],
    ) -> Result<Option<String>> {
        let mut params = vec![scope.export.into(), scope.source.into(), prefix.into()];
        params.extend(modes.iter().map(|mode| (*mode).into()));
        let listed: String = (4..).zip(modes).map(|(n, _)| format!(", ?{n}")).collect();
        let delivered = seeded!(
            "failed-run-counts-as-cleaned",
            "",
            " AND status = 'success'"
        );
        self.store.db.query_opt(
            &format!(
                "SELECT s.started_at FROM export_metrics m \
                 JOIN (SELECT run_id, started_at FROM run_status WHERE {} AND prefix = ?3{delivered}) s \
                 ON s.run_id = m.run_id \
                 WHERE m.export_name = ?1 AND m.mode NOT IN (''{listed}) ORDER BY m.id DESC LIMIT 1",
                own_runs()
            ),
            &params,
            |r| r.text(0),
        )
    }

    /// Stamp `interrupted` on every `running` row of `export_name` reading `source` or recorded before sources were, in the run status and in the metrics, a run whose status row did get closed included.
    pub(crate) fn interrupt_dead_runs(
        &self,
        export_name: &str,
        source: &str,
        finished_at: &str,
    ) -> Result<usize> {
        self.store.db.transaction(|| {
            self.store
                .metrics()
                .interrupt_open_rows(export_name, source)?;
            self.store.db.execute(
                &format!(
                    "UPDATE run_status SET status = 'interrupted', finished_at = ?3 WHERE {}",
                    dead_run_rows()
                ),
                &[export_name.into(), source.into(), finished_at.into()],
            )
        })
    }

    /// The `rivet state finish-run` escape hatch.
    pub fn finish_run_checked(&self, run_id: &str, finished_at: &str) -> Result<FinishOutcome> {
        let n = self.store.db.transaction(|| {
            self.store.db.execute(
                "UPDATE export_metrics SET status = 'interrupted'
                 WHERE run_id = ?1 AND status = 'running'",
                &[run_id.into()],
            )?;
            self.store.db.execute(
                "UPDATE run_status SET status = 'interrupted', finished_at = ?2
                 WHERE run_id = ?1 AND status = 'running'",
                &[run_id.into(), finished_at.into()],
            )
        })?;
        if n > 0 {
            return Ok(FinishOutcome::Stamped);
        }
        let sql = "SELECT status FROM run_status WHERE run_id = ?1";
        let status = self.store.db.query(sql, &[run_id.into()], |r| r.text(0))?;
        match status.into_iter().next() {
            Some(status) => Ok(FinishOutcome::AlreadyTerminal(status)),
            None => Ok(FinishOutcome::NotFound),
        }
    }

    /// Terminal-stamp the `running` rows of split units a `--split --resume` RECONSTRUCTION has ceased to exist.
    pub fn interrupt_ceased_split_units(
        &self,
        giant: &str,
        prefix: &str,
        kept: usize,
        finished_at: &str,
    ) -> Result<Vec<String>> {
        let sql = format!(
            "SELECT r.run_id, r.export_name FROM run_status r
             WHERE r.export_name LIKE ?1 || '#%' AND r.status = 'running' AND {}",
            prefix_overlaps("r", "?2")
        );
        let rows = self
            .store
            .db
            .query(&sql, &[giant.into(), prefix.into()], |r| {
                (r.text(0), r.text(1))
            })?;
        let mut stamped = Vec::new();
        for (run_id, name) in rows {
            let ceased = name
                .strip_prefix(giant)
                .and_then(|s| s.strip_prefix('#'))
                .and_then(|s| s.parse::<usize>().ok())
                .is_some_and(|ord| ord >= kept);
            if !ceased {
                continue;
            }
            self.finish_run(&run_id, "interrupted", finished_at)?;
            stamped.push(name);
        }
        Ok(stamped)
    }

    /// The run_ids of the runs [`has_active_run_on_prefix`] answers `true` for.
    pub fn active_run_ids_on_prefix(&self, prefix: &str) -> Result<HashSet<String>> {
        let sql = format!(
            "SELECT r.run_id FROM run_status r WHERE {}",
            live_on_prefix("r", "?1")
        );
        Ok(self
            .store
            .db
            .query(&sql, &[prefix.into()], |r| r.text(0))?
            .into_iter()
            .collect())
    }
}

/// The prefix-containment predicate on LITERAL path text, either direction.
pub(super) fn prefix_overlaps(alias: &str, param: &str) -> String {
    if seeded!("state-prefix-match-reads-text-as-pattern", true, false) {
        return format!(
            "(rtrim({alias}.prefix, '/') = rtrim({param}, '/') \
             OR {alias}.prefix LIKE rtrim({param}, '/') || '/%' \
             OR rtrim({param}, '/') LIKE rtrim({alias}.prefix, '/') || '/%')"
        );
    }
    format!(
        "(rtrim({alias}.prefix, '/') = rtrim({param}, '/') \
         OR substr({alias}.prefix, 1, length(rtrim({param}, '/')) + 1) = rtrim({param}, '/') || '/' \
         OR substr(rtrim({param}, '/'), 1, length(rtrim({alias}.prefix, '/')) + 1) = rtrim({alias}.prefix, '/') || '/')"
    )
}

/// A `running` row on the prefix that no newer SUCCESS of the same export has superseded.
fn live_on_prefix(alias: &str, param: &str) -> String {
    format!(
        "{overlap} AND {alias}.status = 'running' AND NOT EXISTS (\
           SELECT 1 FROM run_status r2 WHERE r2.export_name = {alias}.export_name \
           AND {newer_overlap} AND r2.started_at > {alias}.started_at \
           AND r2.status = 'success')",
        overlap = prefix_overlaps(alias, param),
        newer_overlap = prefix_overlaps("r2", param),
    )
}

#[cfg(any(test, feature = "testkit"))]
impl StateStore {
    /// The Postgres state named by `RIVET_TEST_STATE_URL`, or `None` after recording the skip.
    pub fn postgres_for_test() -> Option<Self> {
        let Ok(url) = crate::host_env::EnvVar::TestStateUrl.var() else {
            crate::skip_log::skip_live("RIVET_TEST_STATE_URL unset");
            return None;
        };
        if !url.starts_with("postgres") {
            crate::skip_log::skip_live("RIVET_TEST_STATE_URL is not a postgres URL");
            return None;
        }
        Some(
            Self::open_at_ref(&crate::state::StateRef::Postgres(url.into()))
                .unwrap_or_else(|e| test_panic!("open the Postgres test state: {e:?}")),
        )
    }
}

impl Runs<'_> {
    /// Strip the lease-stop mark of `run_id`, so its row reads as one an older release wrote.
    pub fn forget_lease_stop_mark(&self, run_id: &str) -> Result<()> {
        self.store.db.execute(
            "UPDATE run_status SET stops_on_lost_lease = NULL WHERE run_id = ?1",
            &[run_id.into()],
        )?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::state::StateStore;
    use crate::state::metrics::ReadRange;
    use crate::state::run_status_store::{
        ContinuedRun, FinishOutcome, OnLeaseLoss, RecordedRun, RunScope, RunsAt, live_on_prefix,
        prefix_overlaps,
    };
    use std::collections::HashSet;

    /// In a process of its own whose environment names a Postgres state nothing serves: it is opened, not skipped.
    #[test]
    fn a_named_postgres_state_is_opened_and_not_skipped() {
        const MARK: &str = "rivet_named_postgres_state_child_marker";
        if std::env::args().any(|a| a == MARK) {
            drop(StateStore::postgres_for_test());
            return;
        }
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .env("RIVET_TEST_STATE_URL", "postgres://u@127.0.0.1:1/db")
            .args([
                "--exact",
                "state::run_status_store::tests::a_named_postgres_state_is_opened_and_not_skipped",
                "--nocapture",
                "--skip",
                MARK,
            ])
            .output()
            .unwrap();
        let said = String::from_utf8_lossy(&child.stderr);
        assert!(said.contains("open the Postgres test state"), "{said}");
    }

    /// Every reader of a run history answers for one source; a row of no source, of no recorded run, and of the same source spelled without its port, counts.
    #[test]
    fn every_history_reader_leaves_out_the_runs_of_another_source() {
        const A: &str = "postgres://a:5432/db";
        const B: &str = "postgres://b:5432/db";
        let s = StateStore::open_in_memory().unwrap();
        let log = |run: &str, source: Option<&str>, prefix: &str| {
            if let Some(source) = source {
                s.runs()
                    .begin_run(run, "orders", prefix, "2026-01-01T00:00:00Z")
                    .unwrap();
                s.runs()
                    .finish_run(run, "success", "2026-01-01T00:01:00Z")
                    .unwrap();
                if !source.is_empty() {
                    s.runs().record_run_source(run, source).unwrap();
                }
            }
            s.metrics()
                .record_metric_full(&crate::state::MetricRow {
                    export_name: "orders".into(),
                    run_id: run.into(),
                    status: "success".into(),
                    ..Default::default()
                })
                .unwrap();
        };
        log("own", Some(A), "file:///a");
        log("own_no_port", Some("postgres://a/db"), "file:///a");
        log("no_source", Some(""), "file:///n");
        log("no_run", None, "");
        log("other", Some(B), "file:///b");

        let mine = ["no_run", "no_source", "own", "own_no_port"];
        let theirs = ["no_run", "no_source", "other"];
        for (source, want) in [(A, &mine[..]), (B, &theirs[..])] {
            let scope = RunScope::new("orders", source);
            let sorted = |mut runs: Vec<String>| {
                runs.sort();
                runs
            };
            let metrics = s.metrics().get_metrics(Some(scope), 10).unwrap();
            let metrics = metrics.into_iter().filter_map(|m| m.run_id).collect();
            assert_eq!(sorted(metrics), want, "metrics of {source}");
        }
        let newest = |source| {
            s.metrics()
                .get_last_success_metric(RunScope::new("orders", source))
                .unwrap()
                .and_then(|m| m.run_id)
        };
        assert_eq!(newest(A).as_deref(), Some("no_run"));
        assert_eq!(newest(B).as_deref(), Some("other"));
        let beside = |run| {
            s.metrics()
                .last_success_beside("orders", run)
                .unwrap()
                .and_then(|m| m.run_id)
        };
        assert_eq!(beside("no_run").as_deref(), Some("other"));
        assert_eq!(beside("own").as_deref(), Some("no_run"));
        let recorded = |source, uri| {
            s.runs()
                .has_recorded_success(RunScope::new("orders", source), uri)
                .unwrap()
        };
        assert!(recorded(A, "file:///a") && recorded(A, "file:///n"));
        assert!(!recorded(A, "file:///b") && recorded(B, "file:///b"));
        assert_eq!(s.metrics().get_metrics(None, 10).unwrap().len(), 5);
        assert_eq!(
            s.metrics()
                .get_metrics(Some(RunScope::new("orders", "")), 10)
                .unwrap()
                .len(),
            5,
            "a scope of no source holds every row"
        );
    }

    /// The runs at a destination are read by its address and source, and only a numbered unit of the export is its split unit.
    #[test]
    fn the_runs_at_a_destination_are_the_newest_run_and_the_unfinished_split_unit() {
        const A: &str = "postgres://a:5432/db";
        let s = StateStore::open_in_memory().unwrap();
        let log = |run: &str, export: &str, uri: &str, day: u32| {
            s.runs()
                .begin_run(run, export, uri, &format!("2026-01-0{day}T00:00:00Z"))
                .unwrap();
            s.runs().record_run_source(run, A).unwrap();
        };
        let ended = |run: &str, status: &str| {
            s.db.execute(
                "UPDATE run_status SET status = ?1 WHERE run_id = ?2",
                &[status.into(), run.into()],
            )
            .unwrap();
        };
        log("old", "orders", "file:///a", 1);
        log("new", "orders", "file:///a", 2);
        ended("old", "success");
        log("unit", "orders#3", "file:///s", 3);
        log("named", "orders#late", "file:///n", 3);
        log("done", "orders#4", "file:///d", 3);
        ended("done", "success");
        let at = |source, uri| {
            let here = RunsAt::new(&s, RunScope::new("orders", source), uri);
            (here.newest().unwrap(), here.unfinished_unit().unwrap())
        };
        let running = Some(("new".to_string(), "running".to_string()));
        assert_eq!(at(A, "file:///a"), (running, None));
        assert_eq!(at(A, "file:///s"), (None, Some("unit".into())));
        for (source, uri) in [
            (A, "file:///n"),
            (A, "file:///d"),
            (A, "file:///other"),
            ("postgres://b:5432/db", "file:///a"),
            ("postgres://b:5432/db", "file:///s"),
        ] {
            assert_eq!(at(source, uri), (None, None), "{source} at {uri}");
        }
    }

    /// A delivery and a checkpoint another source left under the export's name are not this source's.
    #[test]
    fn a_delivery_and_a_checkpoint_belong_to_their_source() {
        const A: &str = "postgres://a:5432/db";
        const B: &str = "postgres://b:5432/db";
        let s = StateStore::open_in_memory().unwrap();
        let (a, b) = (RunScope::new("orders", A), RunScope::new("orders", B));
        s.runs()
            .begin_run("rb", "orders", "file:///b", "2026-01-01T00:00:00Z")
            .unwrap();
        s.runs().record_run_source("rb", B).unwrap();
        s.db.execute(
            "INSERT INTO cdc_snapshot (export_name, table_name, run_id, completed_at) VALUES ('orders', 't', 'rb', '')",
            &[],
        )
        .unwrap();
        assert!(
            s.baselines().cdc_delivery_recorded(b).unwrap()
                && !s.baselines().cdc_delivery_recorded(a).unwrap()
        );
        s.runs()
            .begin_run("rc", "orders", "file:///c", "2026-01-01T00:00:00Z")
            .unwrap();
        s.runs()
            .record_run_source("rc", "postgres://c:5432/db")
            .unwrap();
        s.db.execute(
            "INSERT INTO file_log (run_id, export_name, file_name, row_count, bytes, format, created_at) VALUES ('rc', 'orders', 'p', 1, 1, 'parquet', '')",
            &[],
        )
        .unwrap();
        assert!(
            !s.baselines().cdc_delivery_recorded(a).unwrap(),
            "a snapshot of one source and a part of another are neither this source's"
        );
        for insert in [
            "INSERT INTO chunk_run (run_id, export_name, plan_hash, status, created_at, updated_at, source) VALUES ('rb', 'orders', '', 'in_progress', '', '', 'postgres://b:5432/db')",
            "INSERT INTO export_state (export_name, prefix, resume_run_id) VALUES ('orders', 'postgres://b:5432/db', 'rb')",
        ] {
            s.db.execute(insert, &[]).unwrap();
            assert!(
                s.chunk_runs().has_resumable_checkpoint(b).unwrap()
                    && !s.chunk_runs().has_resumable_checkpoint(a).unwrap()
            );
            s.db.execute("DELETE FROM chunk_run", &[]).unwrap();
        }
        s.db.execute("UPDATE export_state SET prefix = ''", &[])
            .unwrap();
        assert!(s.chunk_runs().has_resumable_checkpoint(a).unwrap());
    }

    /// A run begun by this release records that it stops on a lost lease, a row an older release wrote reads as no record, and a re-begun row takes the mark of the release that begins it again.
    #[test]
    fn a_run_records_that_it_stops_on_a_lost_lease_and_an_old_row_reads_as_no_record() {
        let s = StateStore::open_in_memory().unwrap();
        for run in ["new", "old"] {
            s.runs()
                .begin_run(run, "orders", "file:///out", "2026-01-01T00:00:00Z")
                .unwrap();
            s.runs().record_run_source(run, "pg://a/db").unwrap();
        }
        s.runs().forget_lease_stop_mark("old").unwrap();
        let mut dead = s.runs().dead_runs("orders", "pg://a/db").unwrap();
        dead.sort_by(|a, b| a.run_id.cmp(&b.run_id));
        assert_eq!(
            dead,
            [
                RecordedRun {
                    run_id: "new".into(),
                    on_lease_loss: OnLeaseLoss::Stops,
                    prefix: "file:///out".into(),
                    mode: None,
                },
                RecordedRun {
                    run_id: "old".into(),
                    on_lease_loss: OnLeaseLoss::NotRecorded,
                    prefix: "file:///out".into(),
                    mode: None,
                },
            ]
        );
        s.runs()
            .begin_run("old", "orders", "file:///out", "2026-01-02T00:00:00Z")
            .unwrap();
        let again = s.runs().dead_runs("orders", "pg://a/db").unwrap();
        assert!(
            again.iter().all(|r| r.on_lease_loss == OnLeaseLoss::Stops),
            "{again:?}"
        );
    }

    /// The runs `dead_runs` names are the runs `interrupt_dead_runs` closes, a row recorded before sources were included.
    #[test]
    fn the_dead_runs_named_are_the_dead_runs_closed() {
        let s = StateStore::open_in_memory().unwrap();
        for (run, source) in [
            ("a", Some("pg://a/db")),
            ("legacy", None),
            ("b", Some("pg://b/db")),
        ] {
            s.runs()
                .begin_run(run, "orders", "file:///out", "2026-01-01T00:00:00Z")
                .unwrap();
            if let Some(source) = source {
                s.runs().record_run_source(run, source).unwrap();
            }
        }
        let mut named: Vec<String> = s
            .runs()
            .dead_runs("orders", "pg://a/db")
            .unwrap()
            .into_iter()
            .map(|r| r.run_id)
            .collect();
        named.sort();
        assert_eq!(named, ["a", "legacy"]);
        assert_eq!(
            s.runs()
                .interrupt_dead_runs("orders", "pg://a/db", "2026-01-02T00:00:00Z")
                .unwrap(),
            named.len()
        );
        assert!(
            s.runs()
                .dead_runs("orders", "pg://a/db")
                .unwrap()
                .is_empty()
        );
    }

    /// A lease holder on one source closes its export's dead `running` rows of that source and of no recorded source, in both tables, closes the metrics row a finished run (`o3`) left `running`, and leaves finished rows, another source's live run and other exports alone.
    #[test]
    fn the_dead_runs_of_an_export_on_its_source_are_stamped_interrupted_and_nothing_else() {
        let s = StateStore::open_in_memory().unwrap();
        for (run, export, source) in [
            ("o1", "orders", Some("pg://a/db")),
            ("o2", "orders", None),
            ("o3", "orders", Some("pg://a/db")),
            ("o4", "orders", Some("pg://b/db")),
            ("u1", "users", Some("pg://a/db")),
        ] {
            s.runs()
                .begin_run(run, export, "file:///out", "2026-01-01T00:00:00Z")
                .unwrap();
            if let Some(source) = source {
                s.runs().record_run_source(run, source).unwrap();
            }
            s.metrics()
                .project_running_aggregate(run, export, "full", "parquet")
                .unwrap();
        }
        s.runs()
            .finish_run("o3", "success", "2026-01-01T00:01:00Z")
            .unwrap();
        let statuses = |table: &str| {
            s.db.query(
                &format!("SELECT run_id || '=' || status FROM {table} ORDER BY run_id"),
                &[],
                |r| r.text(0),
            )
            .unwrap()
        };
        assert_eq!(
            s.runs()
                .interrupt_dead_runs("orders", "pg://a/db", "2026-01-02T00:00:00Z")
                .unwrap(),
            2
        );
        assert_eq!(
            statuses("run_status"),
            [
                "o1=interrupted",
                "o2=interrupted",
                "o3=success",
                "o4=running",
                "u1=running"
            ]
        );
        assert_eq!(
            statuses("export_metrics"),
            [
                "o1=interrupted",
                "o2=interrupted",
                "o3=interrupted",
                "o4=running",
                "u1=running"
            ]
        );
        assert_eq!(
            s.runs()
                .interrupt_dead_runs("orders", "pg://a/db", "2026-01-03T00:00:00Z")
                .unwrap(),
            0
        );
    }

    /// The run a refusal names is the export's newest row still `running` on its source.
    #[test]
    fn the_newest_running_run_of_an_export_is_its_own_latest_unfinished_row() {
        let s = StateStore::open_in_memory().unwrap();
        assert_eq!(
            s.runs().newest_running_run("orders", "pg://a/db").unwrap(),
            None
        );
        for (run, export, at) in [
            ("orders_1", "orders", "2026-01-01T00:00:00Z"),
            ("orders_2", "orders", "2026-01-02T00:00:00Z"),
            ("orders_3", "orders", "2026-01-03T00:00:00Z"),
            ("orders_4", "orders", "2026-01-04T00:00:00Z"),
            ("users_9", "users", "2026-01-09T00:00:00Z"),
        ] {
            s.runs().begin_run(run, export, "file:///out", at).unwrap();
            s.runs().record_run_source(run, "pg://a/db").unwrap();
        }
        s.runs().record_run_source("orders_4", "pg://b/db").unwrap();
        s.runs()
            .finish_run("orders_3", "success", "2026-01-03T00:01:00Z")
            .unwrap();
        assert_eq!(
            s.runs()
                .newest_running_run("orders", "pg://a/db")
                .unwrap()
                .as_deref(),
            Some("orders_2")
        );
        assert_eq!(
            s.runs()
                .newest_running_run("orders", "pg://b/db")
                .unwrap()
                .as_deref(),
            Some("orders_4")
        );
    }

    fn seed_run(s: &StateStore, run: &str, source: Option<&str>, status: &str, at: &str) {
        s.runs()
            .begin_run(run, "orders", "file:///out", at)
            .unwrap();
        if let Some(source) = source {
            s.runs().record_run_source(run, source).unwrap();
        }
        if status != "running" {
            s.runs().finish_run(run, status, at).unwrap();
        }
    }

    fn seed_metric(s: &StateStore, run: &str, status: &str) {
        s.db.execute(
            "INSERT INTO export_metrics (export_name, run_id, run_at, duration_ms, total_rows, \
             status, mode, format, files_produced, files_committed, bytes_written, retries) \
             VALUES ('orders', ?1, '2026-01-01T00:00:00Z', 0, 0, ?2, 'full', 'parquet', 0, 0, 0, 0)",
            &[run.into(), status.into()],
        )
        .unwrap();
    }

    /// Only the newest successful run of this source says which plan moved its cursor last.
    #[test]
    fn a_cursor_is_last_moved_by_the_plan_of_this_sources_newest_success() {
        let (a, b) = ("pg://a/db", "pg://b/db");
        let s = StateStore::open_in_memory().unwrap();
        let moved = |plan: &str| {
            s.runs()
                .cursor_last_moved_by_plan("orders", a, plan)
                .unwrap()
        };
        assert!(!moved("p1"), "no run yet");
        seed_run(&s, "a1", Some(a), "success", "2026-01-01T00:00:00Z");
        assert!(s.runs().record_applied_plan("a1", "p1").unwrap());
        seed_run(&s, "a2", Some(a), "failed", "2026-01-02T00:00:00Z");
        seed_run(&s, "b1", Some(b), "success", "2026-01-03T00:00:00Z");
        assert!(moved("p1") && !moved("p2"));
        seed_run(&s, "a3", Some(a), "success", "2026-01-04T00:00:00Z");
        assert!(!moved("p1"), "a later run without the plan");
    }

    /// Another source's newer unfinished or failed run is not this source's newest run, its failure, or its success; its own history, a row of no recorded source and a single source read as before.
    #[test]
    fn a_run_history_is_read_per_source_and_a_row_of_no_source_belongs_to_every_source() {
        let a = RunScope::new("orders", "pg://a/db");
        let b = RunScope::new("orders", "pg://b/db");
        let s = StateStore::open_in_memory().unwrap();
        seed_run(&s, "a1", Some(a.source), "success", "2026-01-01T00:00:00Z");
        seed_metric(&s, "a1", "success");
        seed_run(&s, "b1", Some(b.source), "running", "2026-01-02T00:00:00Z");
        seed_run(&s, "b2", Some(b.source), "failed", "2026-01-03T00:00:00Z");
        seed_metric(&s, "b2", "failed");
        let a_newest = s.runs().newest_run(a).unwrap();
        assert_eq!(a_newest, Some(("a1".into(), "success".into())));
        assert_eq!(
            s.runs().newest_run(b).unwrap(),
            Some(("b2".into(), "failed".into()))
        );
        assert!(
            !s.runs().last_run_failed(a).unwrap(),
            "b's failure is not a's"
        );
        assert!(s.runs().last_run_failed(b).unwrap());
        assert_eq!(
            s.runs()
                .newest_success_run(a, "file:///out")
                .unwrap()
                .as_deref(),
            Some("a1")
        );
        assert_eq!(s.runs().newest_success_run(b, "file:///out").unwrap(), None);

        seed_run(&s, "a2", Some(a.source), "running", "2026-01-04T00:00:00Z");
        assert_eq!(
            s.runs().newest_run(a).unwrap(),
            Some(("a2".into(), "running".into())),
            "a's own unfinished run is still its newest"
        );
        seed_metric(&s, "a2", "failed");
        assert!(
            s.runs().last_run_failed(a).unwrap(),
            "a's own failure still counts"
        );

        seed_run(&s, "old", None, "failed", "2026-01-05T00:00:00Z");
        seed_metric(&s, "old", "failed");
        for scope in [a, b] {
            assert_eq!(
                s.runs().newest_run(scope).unwrap(),
                Some(("old".into(), "failed".into())),
                "a pre-source row is every source's newest"
            );
            assert!(s.runs().last_run_failed(scope).unwrap());
        }
    }

    /// The record of a run refused before it began (an empty `mode`) neither makes the last run failed nor hides one that did fail.
    #[test]
    fn a_refused_run_is_not_the_last_failed_run() {
        let s = StateStore::open_in_memory().unwrap();
        let at = RunScope::new("orders", "pg://a/db");
        let refused = |run: &str| {
            let row = crate::state::MetricRow {
                export_name: at.export.into(),
                run_id: run.into(),
                status: "failed".into(),
                mode: Some(String::new()),
                ..Default::default()
            };
            s.metrics().record_metric_full(&row).unwrap();
        };
        seed_metric(&s, "done", "success");
        refused("no1");
        assert!(!s.runs().last_run_failed(at).unwrap());
        seed_metric(&s, "broke", "failed");
        refused("no2");
        assert!(s.runs().last_run_failed(at).unwrap());
    }

    /// A metric row whose run has no status row still counts toward `last_run_failed`, as it did before sources were scoped.
    #[test]
    fn a_failed_metric_of_a_run_the_ledger_never_recorded_counts_for_every_source() {
        let s = StateStore::open_in_memory().unwrap();
        seed_metric(&s, "ghost", "failed");
        assert!(
            s.runs()
                .last_run_failed(RunScope::new("orders", "pg://a/db"))
                .unwrap()
        );
        assert!(
            !s.runs()
                .last_run_failed(RunScope::new("users", "pg://a/db"))
                .unwrap()
        );
    }

    /// The newest delivering run of a scope is the newest success of its own source that logged a part; a newer success that logged none, another source's and a run `rivet load` consumed are not it.
    #[test]
    fn the_newest_delivering_run_is_the_newest_success_of_the_scope_that_logged_a_part() {
        let a = RunScope::new("orders", "pg://a/db");
        let b = RunScope::new("orders", "pg://b/db");
        let s = StateStore::open_in_memory().unwrap();
        let log_part = |run: &str| {
            s.parts()
                .record_file(crate::state::FilePart {
                    run_id: run,
                    export_name: "orders",
                    file_name: "p.parquet",
                    rows: 1,
                    bytes: 1,
                    format: "parquet",
                    compression: None,
                    cursor_high: None,
                    content_fingerprint: "",
                    content_md5: "",
                })
                .unwrap();
        };
        seed_run(&s, "a1", Some(a.source), "success", "2026-01-01T00:00:00Z");
        log_part("a1");
        seed_run(&s, "a2", Some(a.source), "success", "2026-01-02T00:00:00Z");
        seed_run(&s, "b1", Some(b.source), "success", "2026-01-03T00:00:00Z");
        log_part("b1");
        let uri = "file:///out";
        assert_eq!(
            s.runs().newest_success_run(a, uri).unwrap().as_deref(),
            Some("a2")
        );
        assert_eq!(
            s.runs().newest_delivering_run(a, uri).unwrap().as_deref(),
            Some("a1")
        );
        assert_eq!(
            s.runs().newest_delivering_run(b, uri).unwrap().as_deref(),
            Some("b1")
        );
        assert_eq!(
            s.runs()
                .newest_delivering_run(RunScope::new("users", a.source), uri)
                .unwrap(),
            None
        );
        assert_eq!(
            s.runs()
                .newest_delivering_run(a, "file:///elsewhere")
                .unwrap(),
            None
        );
        s.db.execute(
            "INSERT INTO loaded_source_run (target_table, source_run_id, load_id, loaded_at, source_ident) \
             VALUES ('t', 'a1', 'l1', '2026-01-04T00:00:00Z', 'x')",
            &[],
        )
        .unwrap();
        assert_eq!(s.runs().newest_delivering_run(a, uri).unwrap(), None);
    }

    /// A run closed with its range keeps the range on its open metrics row beside its end, and leaves the row of another run and a range stored before alone; on PostgreSQL both come of one request.
    fn assert_closed_with_its_range(s: &StateStore, tag: &str) {
        let (a, b) = (format!("{tag}-a"), format!("{tag}-b"));
        for run in [&a, &b] {
            s.runs()
                .begin_run(run, tag, "file:///out", "2026-01-01T00:00:00Z")
                .unwrap();
            s.metrics()
                .project_running_aggregate(run, tag, "incremental", "parquet")
                .unwrap();
        }
        let range = |low, high| ReadRange {
            low: Some(low),
            high: Some(high),
            schema_fingerprint: Some("f"),
        };
        for (low, high) in [("5", "9"), ("9", "12")] {
            ContinuedRun::own(s, &a)
                .finish("success", "2026-01-01T01:00:00Z", &range(low, high))
                .unwrap();
        }
        let told = |run: &str| {
            let sql = "SELECT r.status, m.cursor_min, m.cursor_max, m.schema_fingerprint \
                       FROM run_status r JOIN export_metrics m ON m.run_id = r.run_id \
                       WHERE r.run_id = ?1";
            let row = |r: &crate::state::row::StateRow<'_>| {
                (r.text(0), r.opt_text(1), r.opt_text(2), r.opt_text(3))
            };
            s.db.query(sql, &[run.into()], row).unwrap()
        };
        let own = |v: &str| Some(v.to_string());
        assert_eq!(told(&a), [("success".into(), own("5"), own("9"), own("f"))]);
        assert_eq!(told(&b), [("running".into(), None, None, None)]);
    }

    #[test]
    fn a_run_is_closed_with_its_range_in_one_request() {
        assert_closed_with_its_range(&StateStore::open_in_memory().unwrap(), "lite");
        let Some(s) = StateStore::postgres_for_test() else {
            return;
        };
        let tag = format!("range{}", std::process::id());
        assert_closed_with_its_range(&s, &tag);
        let run = format!("{tag}-b");
        ContinuedRun::own(&s, &run)
            .finish("failed", "t", &ReadRange::default())
            .unwrap();
        let sql = "SELECT CAST(CASE WHEN r.xmin = m.xmin THEN 1 ELSE 0 END AS BIGINT) \
                   FROM run_status r JOIN export_metrics m ON m.run_id = r.run_id WHERE r.run_id = ?1";
        let together = s.db.query(sql, &[run.as_str().into()], |r| r.i64(0));
        assert_eq!(together.unwrap(), [1], "two requests are two transactions");
    }

    /// The three queries that decide "is this prefix live?" compose ONE containment fragment and ONE supersession fragment.
    #[test]
    fn the_liveness_predicate_is_one_fragment() {
        let overlap = prefix_overlaps("r", "?1");
        assert_eq!(
            overlap,
            "(rtrim(r.prefix, '/') = rtrim(?1, '/') \
             OR substr(r.prefix, 1, length(rtrim(?1, '/')) + 1) = rtrim(?1, '/') || '/' \
             OR substr(rtrim(?1, '/'), 1, length(rtrim(r.prefix, '/')) + 1) = rtrim(r.prefix, '/') || '/')"
        );
        let live = live_on_prefix("r", "?1");
        assert!(live.starts_with(&overlap), "{live}");
        assert!(live.contains("r.status = 'running'"), "{live}");
        assert!(
            live.contains("r2.started_at > r.started_at AND r2.status = 'success'"),
            "supersession needs a newer SUCCESS: {live}"
        );
        assert!(
            live.contains(&prefix_overlaps("r2", "?1")),
            "the successor is matched by the SAME containment: {live}"
        );
    }

    /// The escape hatch's three answers, each decisive.
    #[test]
    fn finish_run_checked_stamps_only_a_live_row_and_says_why_otherwise() {
        let s = StateStore::open_in_memory().unwrap();
        s.runs()
            .begin_run("r1", "orders", "gs://b/p", "2026-08-21T00:00:00Z")
            .unwrap();
        assert_eq!(
            s.runs()
                .finish_run_checked("nope", "2026-08-21T01:00:00Z")
                .unwrap(),
            FinishOutcome::NotFound
        );
        assert_eq!(
            s.runs()
                .finish_run_checked("r1", "2026-08-21T01:00:00Z")
                .unwrap(),
            FinishOutcome::Stamped
        );
        assert!(!s.runs().has_active_run_on_prefix("gs://b/p").unwrap());
        assert_eq!(
            s.runs()
                .finish_run_checked("r1", "2026-08-21T02:00:00Z")
                .unwrap(),
            FinishOutcome::AlreadyTerminal("interrupted".into())
        );
        let rows = s.runs().recent_run_status(10, false).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].run_id, "r1");
        assert_eq!(rows[0].status, "interrupted");
        assert!(s.runs().recent_run_status(10, true).unwrap().is_empty());
    }

    /// A repair is shown among the runs and predicts nothing: no reader of whole runs returns it, a good one settles the failed run before it, and one that failed changes no verdict.
    #[test]
    fn a_repair_is_no_whole_run() {
        let at = RunScope::new("orders", "pg/a");
        for (run, repair, failed) in [
            ("success", "success", false),
            ("success", "failed", false),
            ("failed", "success", false),
            ("failed", "failed", true),
            ("failed", "running", true),
        ] {
            let s = StateStore::open_in_memory().unwrap();
            for (id, mode, status) in [
                ("r1", "chunked", "success"),
                ("r2", "chunked", run),
                ("fix", crate::state::REPAIR_MODE, repair),
            ] {
                let row = crate::state::MetricRow {
                    export_name: "orders".into(),
                    run_id: id.into(),
                    status: status.into(),
                    mode: Some(mode.into()),
                    total_rows: 1,
                    schema_fingerprint: Some(id.into()),
                    ..Default::default()
                };
                s.metrics().record_metric_full(&row).unwrap();
            }
            let case = format!("a {repair} repair after a {run} run");
            assert_eq!(s.runs().last_run_failed(at).unwrap(), failed, "{case}");
            let good = Some(if run == "success" { "r2" } else { "r1" });
            let newest = s.metrics().get_last_success_metric(at).unwrap();
            assert_eq!(newest.unwrap().run_id.as_deref(), good, "{case}");
            let beside = s.metrics().last_success_beside("orders", "r3").unwrap();
            assert_eq!(beside.unwrap().run_id.as_deref(), good, "{case}");
            assert_eq!(s.metrics().whole_run_history(at, 9).unwrap().len(), 2);
            assert_eq!(s.metrics().get_metrics(Some(at), 9).unwrap().len(), 3);
        }
    }

    /// Closing a run closes its metric row and no other run's.
    #[test]
    fn a_closed_run_leaves_no_running_metric() {
        let s = StateStore::open_in_memory().unwrap();
        for run in ["r1", "r2"] {
            seed_run(&s, run, Some("pg/a"), "running", "2026-08-21T00:00:00Z");
            seed_metric(&s, run, "running");
        }
        s.runs()
            .finish_run_checked("r1", "2026-08-21T01:00:00Z")
            .unwrap();
        let status = |run: &str| {
            let row = s.metrics().get_metric_by_run_id(run).unwrap();
            row.unwrap().status
        };
        assert_eq!([status("r1"), status("r2")], ["interrupted", "running"]);
    }

    /// Round-10 mutants: `run_status_of` stubbed to Some("xyzzy") survived.
    #[test]
    fn run_status_of_reports_the_row_or_none() {
        let s = StateStore::open_in_memory().unwrap();
        assert_eq!(s.runs().run_status_of("nope").unwrap(), None);
        s.runs()
            .begin_run("r1", "orders", "gs://b/p", "2026-08-21T00:00:00Z")
            .unwrap();
        assert_eq!(
            s.runs().run_status_of("r1").unwrap().as_deref(),
            Some("running")
        );
        s.runs()
            .finish_run("r1", "success", "2026-08-21T01:00:00Z")
            .unwrap();
        assert_eq!(
            s.runs().run_status_of("r1").unwrap().as_deref(),
            Some("success")
        );
    }

    /// Round-4 split-wedge closure, ledger half.
    #[test]
    fn ceased_split_units_are_stamped_and_live_ordinals_survive() {
        let s = StateStore::open_in_memory().unwrap();
        for ord in 0..8 {
            s.runs()
                .begin_run(
                    &format!("r{ord}"),
                    &format!("orders#{ord}"),
                    "gs://b/orders",
                    "2026-08-21T00:00:00Z",
                )
                .unwrap();
        }
        s.runs()
            .begin_run("rx", "unrelated", "gs://b/other", "2026-08-21T00:00:00Z")
            .unwrap();
        s.runs()
            .begin_run(
                "rf",
                "orders#7",
                "gs://other/orders",
                "2026-08-21T00:00:00Z",
            )
            .unwrap();
        let stamped = s
            .runs()
            .interrupt_ceased_split_units("orders", "gs://b/orders", 5, "2026-08-21T01:00:00Z")
            .unwrap();
        let mut names = stamped.clone();
        names.sort();
        assert_eq!(names, ["orders#5", "orders#6", "orders#7"]);
        let active = s.runs().active_run_ids_on_prefix("gs://b/orders").unwrap();
        for ord in 0..5 {
            assert!(active.contains(&format!("r{ord}")), "r{ord} must stay live");
        }
        for ord in 0..5 {
            s.runs()
                .finish_run(&format!("r{ord}"), "success", "2026-08-21T02:00:00Z")
                .unwrap();
        }
        assert!(
            !s.runs().has_active_run_on_prefix("gs://b/orders").unwrap(),
            "with every kept unit finished and every ceased one stamped, the \
             prefix must read idle — this is the wedge the stamp exists to close"
        );
        assert!(s.runs().has_active_run_on_prefix("gs://b/other").unwrap());
        assert!(
            s.runs()
                .has_active_run_on_prefix("gs://other/orders")
                .unwrap(),
            "the OTHER config's same-name giant is out of scope — prefix-scoping is the guard"
        );
    }

    /// The load's skip set is keyed on `run_id` alone, and a CDC run's manifest GROWS under one id (the sink rewrites a `Success` superset at every commit-boundary roll).
    #[test]
    fn active_run_ids_names_the_in_flight_run_and_forgets_the_finished_one() {
        let dir = tempfile::tempdir().unwrap();
        let st = crate::state::StateStore::open_sqlite(dir.path().join("s.db").to_str().unwrap())
            .unwrap();
        let prefix = "gs://b/exports/orders/";
        st.runs()
            .begin_run("run_a", "orders", prefix, "2026-08-01T10:00:00Z")
            .unwrap();
        st.runs()
            .begin_run("run_b", "customers", prefix, "2026-08-01T10:00:01Z")
            .unwrap();
        let active = st.runs().active_run_ids_on_prefix(prefix).unwrap();
        assert!(
            active.contains("run_a") && active.contains("run_b"),
            "both in-flight runs must be named; got {active:?}"
        );
        st.runs()
            .finish_run("run_a", "success", "2026-08-01T10:05:00Z")
            .unwrap();
        let active = st.runs().active_run_ids_on_prefix(prefix).unwrap();
        assert!(
            !active.contains("run_a"),
            "a finished run is no longer active — it must be recordable as consumed"
        );
        assert!(
            active.contains("run_b"),
            "the still-running sibling stays active"
        );
    }

    const P: &str = "gs://b/exports/orders/";

    /// Two independent StateStore connections to ONE shared Postgres state db behave like two rivet PROCESSES on a shared-Postgres deployment.
    #[test]
    fn a_running_successor_does_not_supersede_but_a_finished_one_does() {
        let st = StateStore::open_in_memory().expect("state");
        let (pa, pb) = ("gs://b/e/runA/", "gs://b/e/runB/");
        st.runs()
            .begin_run("r1", "e", pa, "2026-01-01T00:00:01Z")
            .unwrap();
        assert!(
            st.runs().has_active_run_on_prefix(pa).unwrap(),
            "r1 is running"
        );

        st.runs()
            .begin_run("r2", "e", pb, "2026-01-01T00:00:02Z")
            .unwrap();
        assert!(
            st.runs().has_active_run_on_prefix(pa).unwrap(),
            "a RUNNING successor has re-done nothing, so r1's prefix must stay \
             active — releasing it here is what lets the collector delete a live \
             writer's committed parts"
        );

        st.runs()
            .finish_run("r2", "success", "2026-01-01T00:00:09Z")
            .unwrap();
        assert!(
            !st.runs().has_active_run_on_prefix("gs://b/e/").unwrap(),
            "a FINISHED successor under the same base supersedes it — no age timer, no second clock"
        );
        assert!(
            st.runs().has_active_run_on_prefix(pa).unwrap(),
            "a success that never touched r1's prefix is not r1's successor"
        );
    }

    #[test]
    fn pg_shared_state_cross_connection_visibility_and_supersession() {
        let Ok(url) = crate::host_env::EnvVar::TestStateUrl.var() else {
            return crate::skip_log::skip_live("RIVET_TEST_STATE_URL unset");
        };
        if !url.starts_with("postgres") {
            return crate::skip_log::skip_live("RIVET_TEST_STATE_URL is not a postgres URL");
        }
        let pg = crate::state::StateRef::Postgres(url.into());
        let a = StateStore::open_at_ref(&pg).expect("conn A");
        let b = StateStore::open_at_ref(&pg).expect("conn B");

        let pid = std::process::id();
        let exp = format!("conc_test_{pid}");
        let (r1, r2) = (format!("r1_{pid}"), format!("r2_{pid}"));
        let pa = format!("gs://b/{exp}/runA/");
        let pb = format!("gs://b/{exp}/runB/");

        a.runs()
            .begin_run(&r1, &exp, &pa, "2026-01-01T00:00:01Z")
            .unwrap();
        assert!(
            b.runs().has_active_run_on_prefix(&pa).unwrap(),
            "conn B must see conn A's active run on the shared Postgres state (multi-process gc signal)"
        );

        b.runs()
            .begin_run(&r2, &exp, &pb, "2026-01-01T00:00:02Z")
            .unwrap();
        assert!(
            a.runs().has_active_run_on_prefix(&pa).unwrap(),
            "run1 is STILL active: a newer run that is itself running has not \
             re-done anything, so it cannot release run1's prefix to the collector"
        );

        b.runs()
            .finish_run(&r2, "success", "2026-01-01T00:00:09Z")
            .unwrap();
        assert!(
            !a.runs()
                .has_active_run_on_prefix(&format!("gs://b/{exp}/"))
                .unwrap(),
            "a FINISHED successor under the same base supersedes the crashed run1 — that \
             is what makes a stale `running` row releasable without comparing two clocks"
        );
        assert!(
            a.runs().has_active_run_on_prefix(&pa).unwrap(),
            "a success that never wrote under run1's own prefix is not its successor"
        );
        b.runs()
            .begin_run(&r2, &exp, &pb, "2026-01-01T00:00:02Z")
            .unwrap();
        assert!(
            a.runs().has_active_run_on_prefix(&pb).unwrap(),
            "run2 (newest, same export) is the active run"
        );

        b.runs()
            .finish_run(&r2, "success", "2026-01-01T00:00:03Z")
            .unwrap();
        assert!(
            !a.runs().has_active_run_on_prefix(&pb).unwrap(),
            "a finished run must not count as active"
        );
        a.runs()
            .finish_run(&r1, "success", "2026-01-01T00:00:04Z")
            .ok();
    }

    #[test]
    fn begin_marks_active_then_finish_clears_it() {
        let s = StateStore::open_in_memory().unwrap();
        assert!(
            !s.runs().has_active_run_on_prefix(P).unwrap(),
            "empty → not active"
        );
        s.runs()
            .begin_run("r1", "orders", P, "2026-01-01T00:00:00Z")
            .unwrap();
        assert!(
            s.runs().has_active_run_on_prefix(P).unwrap(),
            "a running run makes the prefix active"
        );
        s.runs()
            .finish_run("r1", "success", "2026-01-01T00:01:00Z")
            .unwrap();
        assert!(
            !s.runs().has_active_run_on_prefix(P).unwrap(),
            "a finished run leaves the prefix inactive"
        );
    }

    #[test]
    fn active_is_scoped_to_the_prefix() {
        let s = StateStore::open_in_memory().unwrap();
        s.runs()
            .begin_run("r1", "orders", P, "2026-01-01T00:00:00Z")
            .unwrap();
        assert!(
            !s.runs()
                .has_active_run_on_prefix("gs://b/exports/users/")
                .unwrap(),
            "a run on a DIFFERENT prefix does not make this one active"
        );
    }

    /// A newer FAILED run does not supersede a live one — only a SUCCESS does.
    #[test]
    fn a_newer_failed_run_does_not_supersede_a_live_one() {
        let s = StateStore::open_in_memory().unwrap();
        s.runs()
            .begin_run("old", "orders", P, "2026-08-28T10:00:00Z")
            .unwrap();
        s.runs()
            .begin_run("new", "orders", P, "2026-08-28T10:05:00Z")
            .unwrap();
        s.runs()
            .finish_run("new", "failed", "2026-08-28T10:05:01Z")
            .unwrap();
        assert!(
            s.runs().has_active_run_on_prefix(P).unwrap(),
            "a FAILED successor proves somebody tried, not that the old run is \
             dead — treating it as supersession lets gc delete a live run's \
             just-flushed parts"
        );
        assert_eq!(
            s.runs().active_run_ids_on_prefix(P).unwrap(),
            std::collections::HashSet::from(["old".to_string()]),
            "the live run must still be NAMED active for the load's exclusion"
        );
        s.runs()
            .begin_run("new2", "orders", P, "2026-08-28T10:10:00Z")
            .unwrap();
        s.runs()
            .finish_run("new2", "success", "2026-08-28T10:11:00Z")
            .unwrap();
        assert!(
            !s.runs().has_active_run_on_prefix(P).unwrap(),
            "a newer SUCCESS is the one honest supersession signal"
        );
    }

    #[test]
    fn a_superseded_running_row_no_longer_counts_as_active() {
        let s = StateStore::open_in_memory().unwrap();
        s.runs()
            .begin_run("r1", "orders", P, "2026-01-01T00:00:00Z")
            .unwrap();
        s.runs()
            .begin_run("r2", "orders", P, "2026-01-01T00:00:05Z")
            .unwrap();
        assert!(
            s.runs().has_active_run_on_prefix(P).unwrap(),
            "r2 is running and newest → active"
        );
        s.runs()
            .finish_run("r2", "success", "2026-01-01T00:01:00Z")
            .unwrap();
        assert!(
            !s.runs().has_active_run_on_prefix(P).unwrap(),
            "r1 is `running` but SUPERSEDED by the finished r2 → NOT active (no clock)"
        );
    }

    /// Shared state DB, two configs both exporting `users` into DIFFERENT prefixes.
    #[test]
    fn a_success_of_a_same_named_export_on_another_prefix_does_not_supersede() {
        let s = StateStore::open_in_memory().unwrap();
        s.runs()
            .begin_run("a", "users", "pa/", "2026-01-01T00:00:00Z")
            .unwrap();
        s.runs()
            .begin_run("b", "users", "pb/", "2026-01-01T00:00:05Z")
            .unwrap();
        s.runs()
            .finish_run("b", "success", "2026-01-01T00:01:00Z")
            .unwrap();
        assert!(
            s.runs().has_active_run_on_prefix("pa/").unwrap(),
            "a newer success on ANOTHER prefix is not a successor of `a`"
        );
        assert_eq!(
            s.runs().active_run_ids_on_prefix("pa/").unwrap(),
            HashSet::from(["a".to_string()])
        );
    }

    #[test]
    fn a_lone_crashed_running_row_still_counts_as_active() {
        let s = StateStore::open_in_memory().unwrap();
        s.runs()
            .begin_run("r1", "orders", P, "2026-01-01T00:00:00Z")
            .unwrap();
        assert!(
            s.runs().has_active_run_on_prefix(P).unwrap(),
            "a lone crashed running run keeps the prefix active (deferred, not deleted)"
        );
    }

    #[test]
    fn begin_rearms_running_on_a_resumed_run_id() {
        let s = StateStore::open_in_memory().unwrap();
        s.runs()
            .begin_run("r1", "orders", P, "2026-01-01T00:00:00Z")
            .unwrap();
        s.runs()
            .finish_run("r1", "failed", "2026-01-01T00:01:00Z")
            .unwrap();
        assert!(!s.runs().has_active_run_on_prefix(P).unwrap());
        s.runs()
            .begin_run("r1", "orders", P, "2026-01-01T00:02:00Z")
            .unwrap();
        assert!(
            s.runs().has_active_run_on_prefix(P).unwrap(),
            "re-begin on the same run_id re-arms running"
        );
    }

    #[test]
    fn finish_on_an_absent_run_is_a_noop() {
        let s = StateStore::open_in_memory().unwrap();
        s.runs()
            .finish_run("ghost", "success", "2026-01-01T00:00:00Z")
            .unwrap();
        assert!(!s.runs().has_active_run_on_prefix(P).unwrap());
    }

    #[test]
    fn active_matches_a_partitioned_child_prefix() {
        let s = StateStore::open_in_memory().unwrap();
        let child = "gs://b/exports/orders/created_at=2023-01-01/";
        s.runs()
            .begin_run("r1", "orders", child, "2026-01-01T00:00:00Z")
            .unwrap();
        assert!(
            s.runs()
                .has_active_run_on_prefix("gs://b/exports/orders/")
                .unwrap(),
            "a partitioned child run makes its base prefix active"
        );
    }

    #[test]
    fn active_matches_a_load_prefix_under_a_cdc_base() {
        let s = StateStore::open_in_memory().unwrap();
        s.runs()
            .begin_run("cdc1", "cdc", "gs://b/exports/", "2026-01-01T00:00:00Z")
            .unwrap();
        assert!(
            s.runs()
                .has_active_run_on_prefix("gs://b/exports/orders/")
                .unwrap(),
            "a per-table child of a live CDC base prefix counts as active"
        );
        assert!(
            !s.runs()
                .has_active_run_on_prefix("gs://b/other/orders/")
                .unwrap(),
            "an unrelated prefix outside the CDC base is NOT active"
        );
    }

    #[test]
    fn active_is_boundary_safe_against_a_string_sibling() {
        let s = StateStore::open_in_memory().unwrap();
        s.runs()
            .begin_run(
                "r1",
                "arch",
                "gs://b/exports/orders_archive/p.parquet",
                "2026-01-01T00:00:00Z",
            )
            .unwrap();
        assert!(
            !s.runs()
                .has_active_run_on_prefix("gs://b/exports/orders")
                .unwrap(),
            "a sibling prefix that merely string-starts-with must not count as active"
        );
    }

    /// The path containment the ledger must answer, spelled on literal characters.
    fn literal_overlap(run: &str, query: &str) -> bool {
        let (r, q) = (run.trim_end_matches('/'), query.trim_end_matches('/'));
        r == q || r.starts_with(&format!("{q}/")) || q.starts_with(&format!("{r}/"))
    }

    /// Hostile path segments paired with a look-alike that differs in exactly the characters a LIKE pattern or an escape would swallow.
    const HOSTILE_SEGMENTS: &[(&str, &str)] = &[
        ("a\\b", "ab"),
        ("p\\q", "pq"),
        ("a\\", "a"),
        ("\\", "x"),
        ("a\\\\b", "a\\b"),
        ("a\\_b", "a_b"),
        ("a\\%b", "a%b"),
        ("a_b", "aXb"),
        ("a%b", "aXYb"),
        ("%", "x"),
        ("_", "x"),
        ("a'b", "a\"b"),
        ("caf\u{e9}", "cafe"),
        ("\u{65e5}\u{672c}", "\u{672c}\u{672c}"),
        ("a b", "a  b"),
        ("Up", "up"),
    ];

    /// Every (run prefix, query prefix) pair the hostile segments produce, in the shapes gc and cleanup ask.
    fn hostile_prefix_pairs() -> Vec<(String, String)> {
        let mut pairs = Vec::new();
        for (seg, twin) in HOSTILE_SEGMENTS {
            let base = format!("gs://b/v1/{seg}/");
            let other = format!("gs://b/v1/{twin}/");
            pairs.push((base.clone(), base.clone()));
            pairs.push((base.clone(), format!("{base}orders/")));
            pairs.push((format!("{base}d=1/"), base.clone()));
            pairs.push((format!("{base}d=1/"), format!("{base}d=1")));
            pairs.push((base.clone(), format!("{other}orders/")));
            pairs.push((other.clone(), format!("{base}orders/")));
            pairs.push((format!("{other}d=1/"), base.clone()));
            pairs.push((base.clone(), format!("{base}x")));
            pairs.push((format!("{base}x"), base.clone()));
        }
        pairs
    }

    /// The decision gc and cleanup take from the ledger equals literal path containment for every hostile pair.
    fn assert_ledger_decides_by_literal_containment(s: &StateStore, tag: &str) {
        let mut wrong = Vec::new();
        for (i, (run_prefix, query)) in hostile_prefix_pairs().iter().enumerate() {
            let run = format!("{tag}_{i}");
            let export = format!("{tag}_exp_{i}");
            s.runs()
                .begin_run(&run, &export, run_prefix, "2026-01-01T00:00:00Z")
                .unwrap();
            let want = literal_overlap(run_prefix, query);
            let single = s.runs().has_active_run_on_prefix(query).unwrap();
            let named = s
                .runs()
                .active_run_ids_on_prefix(query)
                .unwrap()
                .contains(&run);
            s.runs()
                .finish_run(&run, "success", "2026-01-01T00:00:01Z")
                .unwrap();
            if single != want || named != want {
                wrong.push(format!(
                    "run {run_prefix:?} query {query:?}: want {want}, has_active {single}, active_ids {named}"
                ));
            }
        }
        assert!(
            wrong.is_empty(),
            "the ledger's liveness answer must be path containment on the literal text:\n{}",
            wrong.join("\n")
        );
    }

    /// The split path closes the ceased units of a giant under exactly the prefixes that literally contain its run's prefix.
    fn assert_split_stamp_decides_by_literal_containment(s: &StateStore, tag: &str) {
        let mut wrong = Vec::new();
        for (i, (run_prefix, query)) in hostile_prefix_pairs().iter().enumerate() {
            let giant = format!("{tag}_g{i}");
            let run = format!("{tag}_s{i}");
            s.runs()
                .begin_run(
                    &run,
                    &format!("{giant}#4"),
                    run_prefix,
                    "2026-01-01T00:00:00Z",
                )
                .unwrap();
            let want = literal_overlap(run_prefix, query);
            let stamped = !s
                .runs()
                .interrupt_ceased_split_units(&giant, query, 2, "2026-01-01T00:00:01Z")
                .unwrap()
                .is_empty();
            s.runs()
                .finish_run(&run, "success", "2026-01-01T00:00:02Z")
                .ok();
            if stamped != want {
                wrong.push(format!(
                    "run {run_prefix:?} query {query:?}: want {want}, stamped {stamped}"
                ));
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    fn unique_tag(kind: &str) -> String {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        format!("{kind}_{}_{nanos}", std::process::id())
    }

    /// Begin `run` of `export` at `prefix`, record `mode` as its metric when given, and close it as `status`.
    fn closed_run(s: &StateStore, run: &str, export: &str, prefix: &str, mode: &str, status: &str) {
        s.runs()
            .begin_run(
                run,
                export,
                prefix,
                &format!("2026-01-0{}T00:00:00Z", &run[run.len() - 1..]),
            )
            .unwrap();
        s.runs().record_run_source(run, "pg://a/db").unwrap();
        if !mode.is_empty() {
            s.metrics()
                .project_running_aggregate(run, export, mode, "parquet")
                .unwrap();
        }
        s.runs()
            .finish_run(run, status, "2026-01-09T00:00:00Z")
            .unwrap();
    }

    /// Failed runs and closed dead ones are named until a run of a mode that removes parts succeeds at their destination, and from the newest such run on.
    fn assert_closed_dead_runs_are_named_until_a_run_removes_their_parts(s: &StateStore, t: &str) {
        let (here, there) = (format!("file:///{t}/a"), format!("file:///{t}/b"));
        let run = |n: u8| format!("{t}_{n}");
        let named = |prefix: &str| -> Vec<String> {
            let scope = RunScope::new(t, "pg://a/db");
            let runs = s
                .runs()
                .unfinished_runs_nobody_cleaned_after(scope, prefix, &["timewindow", "cdc"])
                .unwrap();
            let mut ids: Vec<String> = runs.into_iter().map(|r| r.run_id).collect();
            ids.sort();
            ids
        };
        closed_run(s, &run(1), t, &here, "", "interrupted");
        closed_run(s, &run(2), t, &here, "timewindow", "success");
        closed_run(s, &run(3), t, &here, "cdc", "success");
        closed_run(s, &run(4), t, &there, "full", "success");
        assert_eq!(named(&here), [run(1)]);
        assert!(named(&there).is_empty());
        closed_run(s, &run(5), t, &here, "chunked", "interrupted");
        closed_run(s, &run(6), t, &here, "timewindow", "success");
        assert_eq!(named(&here), [run(1), run(5)]);
        for (n, status) in [(7, "failed"), (8, "skipped")] {
            closed_run(s, &run(n), t, &here, "full", status);
            assert_eq!(named(&here), [run(1), run(5), run(7)], "{status}");
        }
        closed_run(s, &run(9), t, &here, "full", "success");
        assert!(named(&here).is_empty());
    }

    #[test]
    fn sqlite_state_names_closed_dead_runs_until_a_run_removes_their_parts() {
        let s = StateStore::open_in_memory().unwrap();
        assert_closed_dead_runs_are_named_until_a_run_removes_their_parts(&s, &unique_tag("dead"));
    }

    #[test]
    fn postgres_state_names_closed_dead_runs_until_a_run_removes_their_parts() {
        let Some(s) = StateStore::postgres_for_test() else {
            return;
        };
        assert_closed_dead_runs_are_named_until_a_run_removes_their_parts(&s, &unique_tag("dead"));
    }

    #[test]
    fn sqlite_state_decides_liveness_by_literal_path_containment() {
        let s = StateStore::open_in_memory().unwrap();
        assert_ledger_decides_by_literal_containment(&s, &unique_tag("lit"));
        assert_split_stamp_decides_by_literal_containment(&s, &unique_tag("spl"));
    }

    #[test]
    fn postgres_state_decides_liveness_by_literal_path_containment() {
        let Some(s) = StateStore::postgres_for_test() else {
            return;
        };
        assert_ledger_decides_by_literal_containment(&s, &unique_tag("lit"));
        assert_split_stamp_decides_by_literal_containment(&s, &unique_tag("spl"));
    }
}
