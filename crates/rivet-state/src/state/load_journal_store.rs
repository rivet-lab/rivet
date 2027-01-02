use crate::scalar::to_i64;
use anyhow::OrCode as _;
use std::collections::{BTreeSet, HashSet};

use crate::error::Result;

use crate::state::StateStore;
use crate::state::row::StateParam;
use crate::state::run_status_store::prefix_overlaps;

/// A warehouse table as the ledger knows it: the server that holds it and its full name there.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TargetTable {
    /// The server's address, empty where the table's name alone says which one it is and on rows written before v42.
    pub server: String,
    /// The fully-qualified name (`proj.ds.table` / `db.schema.table`).
    pub table: String,
}

impl TargetTable {
    /// The table `table` on `server`.
    pub fn new(server: impl Into<String>, table: impl Into<String>) -> Self {
        Self {
            server: server.into(),
            table: table.into(),
        }
    }

    /// The key of the lease that lets one process at a time write the table.
    pub fn lease_key(&self) -> String {
        match self.server.as_str() {
            "" => self.table.clone(),
            server => format!("{}@{server}", self.table),
        }
    }

    /// The table's name and its server as query parameters.
    fn params(&self) -> [StateParam; 2] {
        [self.table.as_str().into(), self.server.as_str().into()]
    }
}

#[cfg(any(test, feature = "testkit"))]
impl From<&str> for TargetTable {
    /// The table `table` of a warehouse whose table names say which server holds them.
    fn from(table: &str) -> Self {
        Self::new("", table)
    }
}

/// The most runs one statement names.
pub(super) const RUNS_ASKED_TOGETHER: usize = 500;

/// The rows of the table `?1` on the server `?2`, those that name no server yet included.
const OF_TARGET: &str = "target_table = ?1 AND target_server IN (?2, '')";

/// 1 where the query `rows` finds a row, else 0.
fn found(rows: &str) -> String {
    format!("CAST(CASE WHEN EXISTS ({rows}) THEN 1 ELSE 0 END AS BIGINT)")
}

/// The sources the loads of a target came from, one look-up each: `''` where a load named none.
const SOURCES_OF_TARGET: &str = "WITH RECURSIVE told(server, source) AS ( \
     SELECT at.server, (SELECT MIN(COALESCE(l.source_ident, '')) FROM loaded_source_run l \
                        WHERE l.target_table = ?1 AND l.target_server = at.server) \
     FROM (SELECT CAST(?2 AS TEXT) AS server UNION SELECT '') at \
     UNION ALL \
     SELECT told.server, (SELECT MIN(COALESCE(l.source_ident, '')) FROM loaded_source_run l \
                          WHERE l.target_table = ?1 AND l.target_server = told.server \
                          AND COALESCE(l.source_ident, '') > told.source) \
     FROM told WHERE told.source IS NOT NULL)";

/// One `rivet load` invocation's ledger record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadRecord {
    pub load_id: String,
    pub export_name: String,
    /// The table the rows landed in.
    pub target: TargetTable,
    pub warehouse: String,
    pub mode: String,
    pub source_run_ids: Vec<String>,
    pub rows_loaded: i64,
    pub status: String,
    pub finished_at: String,
    /// WHICH SOURCE these rows came from (`engine:schema.table`), so a later load of the same target from a DIFFERENT database is refusable.
    pub source_ident: String,
}

/// One extraction run an earlier load of a table consumed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeliveredRun {
    pub run_id: String,
    /// Whether the run is an export of the table rather than a drain of its change stream.
    pub export_leg: bool,
    /// Whether the load that consumed it, or the run itself, carried a row.
    pub carried_rows: bool,
}

/// The extraction runs a table already holds.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LoadedRuns {
    /// Those of the runs asked about that are loaded.
    pub run_ids: HashSet<String>,
    /// Whether any run is loaded, asked about or not.
    pub any: bool,
    /// The sources the runs came from, each once, in order.
    pub sources: Vec<String>,
}

/// What earlier loads of a table left for the one that holds its lease.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LeftBehind {
    /// Loads of the table that name no server.
    pub unnamed_server: bool,
    /// A load that began and never said how it ended.
    pub writing: bool,
}

/// The status of one `load_run` row — the one vocabulary the writers and the ownership rule share.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LoadStatus {
    Success,
    Failed,
    Refused,
    Writing,
}

impl LoadStatus {
    /// The text stored in `load_run.status`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Failed => "failed",
            Self::Refused => "refused",
            Self::Writing => "writing",
        }
    }
}

/// The loads into a warehouse.
pub struct Loads<'a> {
    pub(super) store: &'a StateStore,
}

impl Loads<'_> {
    /// Log one load into `load_run` and — only for a **successful** load.
    pub fn store_load(&self, rec: &LoadRecord) -> Result<()> {
        self.store_load_beside(rec, &[])
    }

    /// [`Self::store_load`] of a load that also wrote what the runs `writing` had delivered: its row names them, so the table is known as rivet's own, and none of them counts as loaded.
    pub fn store_load_beside(&self, rec: &LoadRecord, writing: &[String]) -> Result<()> {
        let read: Vec<&String> = rec.source_run_ids.iter().chain(writing).collect();
        let run_ids_json =
            serde_json::to_string(&read).or_code(&crate::error::codes::INTERNAL_STATE_INVARIANT)?;
        let mark_loaded = rec.status == LoadStatus::Success.as_str();
        self.store.db.repeatable(|| {
            if seeded!(
                "unnamed-loads-never-adopted",
                false,
                mark_loaded && !read.is_empty()
            ) {
                self.name_the_server(&rec.target)?;
            }
            self.store.db.execute(
                "INSERT INTO load_run
                   (load_id, export_name, target_table, warehouse, mode,
                    source_run_ids, rows_loaded, status, finished_at, target_server)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
                 ON CONFLICT (load_id) DO UPDATE SET
                     export_name    = excluded.export_name,
                     target_table   = excluded.target_table,
                     warehouse      = excluded.warehouse,
                     mode           = excluded.mode,
                     source_run_ids = excluded.source_run_ids,
                     rows_loaded    = excluded.rows_loaded,
                     status         = excluded.status,
                     finished_at    = excluded.finished_at,
                     target_server  = excluded.target_server",
                &[
                    rec.load_id.as_str().into(),
                    rec.export_name.as_str().into(),
                    rec.target.table.as_str().into(),
                    rec.warehouse.as_str().into(),
                    rec.mode.as_str().into(),
                    run_ids_json.as_str().into(),
                    rec.rows_loaded.into(),
                    rec.status.as_str().into(),
                    rec.finished_at.as_str().into(),
                    rec.target.server.as_str().into(),
                ],
            )?;
            if mark_loaded {
                for rid in &rec.source_run_ids {
                    self.store.db.execute(
                        "INSERT INTO loaded_source_run
                           (target_table, source_run_id, load_id, loaded_at, source_ident,
                            target_server)
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                         ON CONFLICT (target_server, target_table, source_run_id) DO UPDATE SET
                             load_id      = excluded.load_id,
                             loaded_at    = excluded.loaded_at,
                             source_ident = excluded.source_ident",
                        &[
                            rec.target.table.as_str().into(),
                            rid.as_str().into(),
                            rec.load_id.as_str().into(),
                            rec.finished_at.as_str().into(),
                            rec.source_ident.as_str().into(),
                            rec.target.server.as_str().into(),
                        ],
                    )?;
                }
            }
            Ok(())
        })
    }

    /// Record as failed every load into `target` left as `writing`: the caller holds the table's lease, so no process is writing it.
    pub fn close_dead(&self, target: &TargetTable) -> Result<()> {
        if seeded!("dead-load-left-writing", true, false) {
            return Ok(());
        }
        self.store.db.execute(
            &format!(
                "UPDATE load_run SET status = '{}' WHERE {OF_TARGET} AND status = '{}'",
                LoadStatus::Failed.as_str(),
                LoadStatus::Writing.as_str(),
            ),
            &target.params(),
        )?;
        Ok(())
    }

    /// Write `target`'s server into the rows of its table that name none.
    fn name_the_server(&self, target: &TargetTable) -> Result<()> {
        self.set_server(target, "")
    }

    /// Write `to`'s server into every row of its table that names `from`.
    fn set_server(&self, to: &TargetTable, from: &str) -> Result<()> {
        for ledger in ["load_run", "loaded_source_run"] {
            self.store.db.execute(
                &format!(
                    "UPDATE {ledger} SET target_server = ?2 \
                     WHERE target_table = ?1 AND target_server = ?3"
                ),
                &[
                    to.table.as_str().into(),
                    to.server.as_str().into(),
                    from.into(),
                ],
            )?;
        }
        Ok(())
    }

    /// Record every load of `to`'s table on the server `from` as one on `to`'s server.
    pub fn move_table(&self, to: &TargetTable, from: &str) -> Result<()> {
        self.store.db.transaction(|| self.set_server(to, from))
    }

    /// Whether loads of `target`'s table are on record with no server named, and whether one into `target` is left as `writing`, in one answer.
    pub fn left_behind(&self, target: &TargetTable) -> Result<LeftBehind> {
        let unnamed = |ledger: &str| {
            found(&format!(
                "SELECT 1 FROM {ledger} WHERE target_table = ?1 AND target_server = ''"
            ))
        };
        let writing = found(&format!(
            "SELECT 1 FROM load_run WHERE {OF_TARGET} AND status = '{}'",
            LoadStatus::Writing.as_str()
        ));
        let found = self.store.db.query_opt(
            &format!(
                "SELECT {} + {}, {writing}",
                unnamed("load_run"),
                unnamed("loaded_source_run")
            ),
            &target.params(),
            |r| LeftBehind {
                unnamed_server: r.i64(0) > 0,
                writing: r.i64(1) > 0,
            },
        )?;
        Ok(found.unwrap_or_default())
    }

    /// The servers a load of `target`'s table landed on, other than its own, in order.
    pub fn other_servers(&self, target: &TargetTable) -> Result<Vec<String>> {
        self.store.db.query(
            "SELECT DISTINCT target_server FROM loaded_source_run \
             WHERE target_table = ?1 AND target_server NOT IN (?2, '') ORDER BY target_server",
            &target.params(),
            |r| r.text(0),
        )
    }

    /// Every `(server, table)` the ledger records a load of, in order.
    pub fn targets(&self) -> Result<Vec<TargetTable>> {
        self.store.db.query(
            "SELECT target_server, target_table FROM load_run \
             UNION SELECT target_server, target_table FROM loaded_source_run ORDER BY 1, 2",
            &[],
            |r| TargetTable::new(r.text(0), r.text(1)),
        )
    }

    /// Whether `rows`, a query, finds a row; it is read no further than its first.
    fn any(&self, rows: &str, params: &[StateParam]) -> Result<bool> {
        let sql = format!("SELECT {}", found(rows));
        let found = self.store.db.query_opt(&sql, params, |r| r.i64(0))?;
        Ok(found.unwrap_or(0) > 0)
    }

    /// Whether a load into `target` ever succeeded with a run read or a row written, the only record that makes the table rivet's own.
    pub fn has_landed_load(&self, target: &TargetTable) -> Result<bool> {
        let sql = seeded!(
            "failed-first-load-owns-target",
            format!(
                "SELECT 1 FROM (SELECT 1 AS x FROM load_run WHERE {OF_TARGET} \
             AND (status IN ('failed','writing') OR (status = '{}' AND source_run_ids <> '[]')) \
             UNION ALL SELECT 1 AS x FROM loaded_source_run WHERE {OF_TARGET}) owned",
                LoadStatus::Success.as_str(),
            ),
            format!(
                "SELECT 1 FROM (SELECT 1 AS x FROM load_run WHERE {OF_TARGET} \
             AND status = '{}' AND (source_run_ids <> '[]' OR rows_loaded > 0) \
             UNION ALL SELECT 1 AS x FROM loaded_source_run WHERE {OF_TARGET}) owned",
                LoadStatus::Success.as_str(),
            )
        );
        self.any(&sql, &target.params())
    }

    /// Whether a load into `target` is on record as started and never as finished.
    pub fn has_unfinished_load(&self, target: &TargetTable) -> Result<bool> {
        let sql = format!(
            "SELECT 1 FROM load_run WHERE {OF_TARGET} AND mode <> 'compact' \
             AND status IN ('{}', '{}')",
            LoadStatus::Writing.as_str(),
            LoadStatus::Failed.as_str(),
        );
        self.any(&sql, &target.params())
    }

    /// The baseline legs loaded into `target`, by this state's own run records.
    pub fn loaded_baseline_legs(&self, target: &TargetTable) -> Result<(i64, i64)> {
        Ok(self
            .store
            .db
            .query_opt(
                &format!(
                    "SELECT COUNT(DISTINCT m.run_id), COALESCE(MAX(m.total_rows), 0) \
                     FROM loaded_source_run l JOIN export_metrics m ON m.run_id = l.source_run_id \
                     WHERE {OF_TARGET} AND m.status = 'success' AND m.mode <> 'cdc'"
                ),
                &target.params(),
                |r| (r.i64(0), r.i64(1)),
            )?
            .unwrap_or((0, 0)))
    }

    /// Whether a `rivet compact` ever merged rows into `target`.
    pub fn has_merged_rows(&self, target: &TargetTable) -> Result<bool> {
        let sql = format!(
            "SELECT 1 FROM load_run WHERE {OF_TARGET} AND mode = 'compact' \
             AND status = '{}' AND rows_loaded > 0",
            LoadStatus::Success.as_str(),
        );
        self.any(&sql, &target.params())
    }

    /// Whether a run that [`Self::delivered_runs`] names, not one of `except`, carried a row.
    pub fn carried_before(&self, table: &str, prefix: &str, except: &[&str]) -> Result<bool> {
        if except.len() > RUNS_ASKED_TOGETHER {
            let runs = self.delivered_runs(table, prefix)?;
            return Ok(runs
                .iter()
                .any(|run| run.carried_rows && !except.contains(&run.run_id.as_str())));
        }
        let mut params: Vec<StateParam> = vec![table.into(), prefix.into()];
        params.extend(except.iter().map(|run| StateParam::from(*run)));
        let but: String = (3..)
            .take(except.len())
            .map(|n| format!(" AND l.source_run_id <> ?{n}"))
            .collect();
        let around = prefix_overlaps("s", "?2");
        self.any(
            &format!(
                "SELECT 1 WHERE EXISTS (SELECT 1 FROM load_run r \
                     CROSS JOIN loaded_source_run l CROSS JOIN run_status s \
                     WHERE r.export_name = ?1 AND r.rows_loaded > 0 AND l.load_id = r.load_id{but} \
                     AND s.run_id = l.source_run_id AND {around}) \
                 OR EXISTS (SELECT 1 FROM load_run r CROSS JOIN loaded_source_run l \
                     CROSS JOIN export_metrics m CROSS JOIN run_status s \
                     WHERE r.export_name = ?1 AND l.load_id = r.load_id{but} \
                     AND m.run_id = l.source_run_id AND m.status = 'success' \
                     AND m.mode <> 'cdc' AND m.total_rows > 0 \
                     AND s.run_id = l.source_run_id AND {around})"
            ),
            &params,
        )
    }

    /// The runs staged at or around `prefix` that loads of `table` consumed, into whichever database each one named.
    pub fn delivered_runs(&self, table: &str, prefix: &str) -> Result<Vec<DeliveredRun>> {
        let sql = format!(
            "SELECT l.source_run_id, \
                    CAST(MAX(CASE WHEN m.mode <> 'cdc' THEN 1 ELSE 0 END) AS BIGINT), \
                    CAST(MAX(CASE WHEN r.rows_loaded > 0 \
                                    OR (m.mode <> 'cdc' AND m.total_rows > 0) \
                              THEN 1 ELSE 0 END) AS BIGINT) \
             FROM loaded_source_run l \
             JOIN load_run r ON r.load_id = l.load_id \
             JOIN run_status s ON s.run_id = l.source_run_id \
             LEFT JOIN export_metrics m ON m.run_id = l.source_run_id AND m.status = 'success' \
             WHERE r.export_name = ?1 AND {} \
             GROUP BY l.source_run_id ORDER BY l.source_run_id",
            prefix_overlaps("s", "?2")
        );
        self.store
            .db
            .query(&sql, &[table.into(), prefix.into()], |r| DeliveredRun {
                run_id: r.text(0),
                export_leg: r.i64(1) > 0,
                carried_rows: r.i64(2) > 0,
            })
    }

    /// Which of `runs` are already loaded into `target`, whether any run is, and the sources the loaded ones came from.
    pub fn loaded_among(&self, target: &TargetTable, runs: &[&str]) -> Result<LoadedRuns> {
        let mut params = target.params().to_vec();
        let of_runs = match runs.len() <= RUNS_ASKED_TOGETHER {
            true => {
                let places: Vec<String> = (3..).take(runs.len()).map(|n| format!("?{n}")).collect();
                params.extend(runs.iter().map(|run| StateParam::from(*run)));
                match places.is_empty() {
                    true => "AND 1 = 0".to_string(),
                    false => format!("AND source_run_id IN ({})", places.join(", ")),
                }
            }
            false => String::new(),
        };
        let rows = self.store.db.query(
            &format!(
                "{SOURCES_OF_TARGET} \
                 SELECT source_run_id, '' FROM loaded_source_run WHERE {OF_TARGET} {of_runs} \
                 UNION ALL SELECT '', source FROM told WHERE source IS NOT NULL"
            ),
            &params,
            |r| (r.text(0), r.text(1)),
        )?;
        let mut loaded = LoadedRuns {
            any: !rows.is_empty(),
            ..LoadedRuns::default()
        };
        let asked: HashSet<&str> = runs.iter().copied().collect();
        let mut sources = BTreeSet::new();
        for (run, source) in rows {
            if asked.contains(run.as_str()) {
                loaded.run_ids.insert(run);
            }
            if !source.is_empty() {
                sources.insert(source);
            }
        }
        loaded.sources = sources.into_iter().collect();
        Ok(loaded)
    }

    /// The extraction runs already loaded into `target`.
    pub fn loaded_source_run_ids(&self, target: &TargetTable) -> Result<HashSet<String>> {
        let rows = self.store.db.query(
            &format!("SELECT source_run_id FROM loaded_source_run WHERE {OF_TARGET}"),
            &target.params(),
            |r| r.text(0),
        )?;
        Ok(rows.into_iter().collect())
    }

    /// Whether a load recorded the extraction run `run_id` as loaded, into any table.
    pub fn is_loaded(&self, run_id: &str) -> Result<bool> {
        self.any(
            "SELECT 1 FROM loaded_source_run WHERE source_run_id = ?1",
            &[run_id.into()],
        )
    }

    /// Recent `load_run` rows of `target`, newest first.
    pub fn recent_loads_of(&self, target: &TargetTable, limit: usize) -> Result<Vec<LoadRecord>> {
        let [table, server] = target.params();
        self.load_runs(
            &format!("WHERE {OF_TARGET} ORDER BY finished_at DESC LIMIT ?3"),
            &[table, server, to_i64(limit).into()],
        )
    }

    /// Recent `load_run` rows, newest first; optionally filtered to one table, on whichever server.
    pub fn recent_loads(
        &self,
        target_table: Option<&str>,
        limit: usize,
    ) -> Result<Vec<LoadRecord>> {
        let limit = to_i64(limit).into();
        match target_table {
            Some(t) => self.load_runs(
                "WHERE target_table = ?1 ORDER BY finished_at DESC LIMIT ?2",
                &[t.into(), limit],
            ),
            None => self.load_runs("ORDER BY finished_at DESC LIMIT ?1", &[limit]),
        }
    }

    /// The `load_run` rows `clause` picks and orders.
    fn load_runs(&self, clause: &str, params: &[StateParam]) -> Result<Vec<LoadRecord>> {
        self.store.db.query(
            &format!(
                "SELECT load_id, export_name, target_table, warehouse, mode, source_run_ids, \
                 rows_loaded, status, finished_at, target_server FROM load_run {clause}"
            ),
            params,
            |r| LoadRecord {
                source_ident: String::new(),
                load_id: r.text(0),
                export_name: r.text(1),
                target: TargetTable::new(r.text(9), r.text(2)),
                warehouse: r.text(3),
                mode: r.text(4),
                source_run_ids: serde_json::from_str(&r.text(5)).unwrap_or_default(),
                rows_loaded: r.i64(6),
                status: r.text(7),
                finished_at: r.text(8),
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use crate::state::StateStore;
    use crate::state::load_journal_store::{LoadRecord, TargetTable};
    use std::collections::HashSet;

    /// Only a successful load that consumed runs makes a table rivet's own.
    #[test]
    fn a_table_is_rivets_own_only_after_its_first_successful_load() {
        let s = StateStore::open_in_memory().unwrap();
        assert!(!s.loads().has_landed_load(&"p.d.t".into()).unwrap());
        let mut compact = rec("compact", "p.d.t", &[], 0, "failed");
        compact.mode = "compact".into();
        s.loads().store_load(&compact).unwrap();
        assert!(
            !s.loads().has_unfinished_load(&"p.d.t".into()).unwrap(),
            "a failed compact is no load"
        );
        s.loads()
            .store_load(&rec("skip", "p.d.t", &[], 0, "success"))
            .unwrap();
        assert!(
            !s.loads().has_landed_load(&"p.d.t".into()).unwrap(),
            "an up-to-date skip wrote nothing"
        );
        s.loads()
            .store_load(&rec("rows", "p.d.rows", &[], 3, "success"))
            .unwrap();
        assert!(
            s.loads().has_landed_load(&"p.d.rows".into()).unwrap(),
            "rows of a run that had not ended, as rivet 0.35.0 recorded them"
        );
        s.loads()
            .store_load_beside(
                &rec("empty", "p.d.empty", &["r8"], 0, "success"),
                &["r9".into()],
            )
            .unwrap();
        assert!(s.loads().has_landed_load(&"p.d.empty".into()).unwrap());
        assert!(
            s.loads().is_loaded("r8").unwrap() && !s.loads().is_loaded("r9").unwrap(),
            "a run that had not ended is read again"
        );
        for status in ["refused", "failed", "writing"] {
            s.loads()
                .store_load(&rec(status, "p.d.t", &["r1"], 0, status))
                .unwrap();
            assert_eq!(
                s.loads().has_unfinished_load(&"p.d.t".into()).unwrap(),
                status != "refused",
                "a refused load wrote nothing"
            );
            assert!(
                !s.loads().has_landed_load(&"p.d.t".into()).unwrap(),
                "a {status} load before any success does not make the table rivet's own"
            );
        }
        assert!(
            s.loads()
                .loaded_source_run_ids(&"p.d.t".into())
                .unwrap()
                .is_empty(),
            "nor does it consume the run"
        );
        assert!(!s.loads().is_loaded("r1").unwrap());
        s.loads()
            .store_load(&rec("ok", "p.d.t", &["r1"], 5, "success"))
            .unwrap();
        assert!(s.loads().has_landed_load(&"p.d.t".into()).unwrap());
        assert!(s.loads().is_loaded("r1").unwrap() && !s.loads().is_loaded("r2").unwrap());
        s.loads()
            .store_load(&rec("later", "p.d.t", &["r2"], 0, "failed"))
            .unwrap();
        assert!(
            s.loads().has_landed_load(&"p.d.t".into()).unwrap(),
            "a later failure does not disown it"
        );
        assert!(!s.loads().has_landed_load(&"p.d.none".into()).unwrap());
    }

    /// Only a successful compaction that merged rows counts; a load, a skip, a failure or another table does not.
    #[test]
    fn rows_were_merged_only_by_a_successful_compact_that_merged_some() {
        let s = StateStore::open_in_memory().unwrap();
        let compact = |id: &str, target: &str, rows, status: &str| {
            let mut r = rec(id, target, &[], rows, status);
            r.mode = "compact".into();
            r
        };
        s.loads()
            .store_load(&rec("load", "p.d.t", &["r1"], 9, "success"))
            .unwrap();
        s.loads()
            .store_load(&compact("skip", "p.d.t", 0, "success"))
            .unwrap();
        s.loads()
            .store_load(&compact("fail", "p.d.t", 4, "failed"))
            .unwrap();
        s.loads()
            .store_load(&compact("other", "p.d.other", 4, "success"))
            .unwrap();
        assert!(!s.loads().has_merged_rows(&"p.d.t".into()).unwrap());
        s.loads()
            .store_load(&compact("ok", "p.d.t", 1, "success"))
            .unwrap();
        assert!(s.loads().has_merged_rows(&"p.d.t".into()).unwrap());
    }

    /// A baseline leg is a loaded run this state recorded as a successful non-stream export.
    #[test]
    fn the_loaded_baseline_legs_are_the_successful_non_stream_runs_of_that_table() {
        let s = StateStore::open_in_memory().unwrap();
        let metric = |run: &str, mode: &str, status: &str, rows| {
            s.metrics()
                .record_metric_full(&crate::state::MetricRow {
                    export_name: "customers".into(),
                    run_id: run.into(),
                    total_rows: rows,
                    status: status.into(),
                    mode: Some(mode.into()),
                    ..Default::default()
                })
                .unwrap();
        };
        assert_eq!(
            s.loads().loaded_baseline_legs(&"p.d.t".into()).unwrap(),
            (0, 0)
        );
        metric("base", "keyset", "success", 0);
        metric("stream", "cdc", "success", 9);
        metric("crashed", "keyset", "failed", 4);
        metric("elsewhere", "keyset", "success", 6);
        assert_eq!(
            s.loads().loaded_baseline_legs(&"p.d.t".into()).unwrap(),
            (0, 0),
            "a run nothing loaded into the table is not its leg"
        );
        s.loads()
            .store_load(&rec(
                "L1",
                "p.d.t",
                &["base", "stream", "crashed"],
                0,
                "success",
            ))
            .unwrap();
        s.loads()
            .store_load(&rec("L2", "p.d.other", &["elsewhere"], 6, "success"))
            .unwrap();
        assert_eq!(
            s.loads().loaded_baseline_legs(&"p.d.t".into()).unwrap(),
            (1, 0)
        );
        metric("rebase", "full", "success", 2);
        s.loads()
            .store_load(&rec("L3", "p.d.t", &["rebase"], 2, "success"))
            .unwrap();
        assert_eq!(
            s.loads().loaded_baseline_legs(&"p.d.t".into()).unwrap(),
            (2, 2)
        );
    }

    fn rec(load_id: &str, target: &str, runs: &[&str], rows: i64, status: &str) -> LoadRecord {
        LoadRecord {
            source_ident: String::new(),
            load_id: load_id.into(),
            export_name: "customers".into(),
            target: target.into(),
            warehouse: "bigquery".into(),
            mode: "cdc".into(),
            source_run_ids: runs.iter().map(|s| s.to_string()).collect(),
            rows_loaded: rows,
            status: status.into(),
            finished_at: format!("2026-01-01T00:00:0{}Z", load_id.len() % 10),
        }
    }

    /// Closing what a dead process left touches the open loads of that table on that server, and no other row.
    #[test]
    fn a_dead_load_is_closed_in_both_state_backends() {
        let mut stores = vec![StateStore::open_in_memory().unwrap()];
        stores.extend(StateStore::postgres_for_test());
        for s in &stores {
            let name = |t: &str| format!("p.d.{t}_{}", std::process::id());
            let on = |server: &str, t: &str| TargetTable::new(server, name(t));
            for (id, target, status) in [
                ("open", on("a", "dead"), "writing"),
                ("done", on("a", "dead"), "success"),
                ("refused", on("a", "dead"), "refused"),
                ("unnamed", on("", "dead"), "writing"),
                ("elsewhere", on("b", "dead"), "writing"),
                ("other", on("a", "alive"), "writing"),
            ] {
                let mut r = rec(
                    &format!("{id}_{}", std::process::id()),
                    "",
                    &["r1"],
                    1,
                    status,
                );
                r.target = target;
                s.loads().store_load(&r).unwrap();
            }
            s.loads().close_dead(&on("a", "dead")).unwrap();
            let held = |target: TargetTable| {
                let rows = s.loads().recent_loads_of(&target, 9).unwrap();
                let mut held: Vec<String> = rows
                    .iter()
                    .map(|r| {
                        let id = r.load_id.split('_').next().unwrap_or_default();
                        format!("{id} {}", r.status)
                    })
                    .collect();
                held.sort();
                held
            };
            let own = [
                "done success",
                "open failed",
                "refused refused",
                "unnamed failed",
            ];
            assert_eq!(held(on("a", "dead")), own);
            assert!(held(on("b", "dead")).contains(&"elsewhere writing".to_string()));
            assert_eq!(held(on("a", "alive")), ["other writing"]);
        }
    }

    /// A load asks which of its runs are loaded, in one statement however many they are, and is told of no other.
    #[test]
    fn a_load_is_told_only_of_the_runs_it_asks_about() {
        let s = StateStore::open_in_memory().unwrap();
        let target = crate::state::TargetTable::from("db.among");
        let none = s.loads().loaded_among(&target, &["r1"]).unwrap();
        assert_eq!(none, crate::state::LoadedRuns::default());
        let mut record = rec("L1", "db.among", &["r1", "r2"], 2, "success");
        record.source_ident = "postgres:public.t".into();
        s.loads().store_load(&record).unwrap();
        let many: Vec<String> = (0..600).map(|n| format!("r{n}")).collect();
        let many: Vec<&str> = many.iter().map(String::as_str).collect();
        for (asked, want) in [
            (&["r1", "new"][..], &["r1"][..]),
            (&many, &["r1", "r2"]),
            (&many[3..], &[]),
            (&[], &[]),
        ] {
            let sent = StateStore::sent_by(|| {
                let got = s.loads().loaded_among(&target, asked).unwrap();
                let want = want.iter().map(ToString::to_string).collect();
                assert_eq!((got.run_ids, got.any), (want, true), "{}", asked.len());
                assert_eq!(got.sources, ["postgres:public.t"]);
            });
            assert_eq!(sent.len(), 1, "{sent:?}");
        }
    }

    /// The source-ownership guard reads `loaded_runs`.
    #[test]
    fn a_load_records_the_source_identity_the_ownership_guard_reads_back() {
        let s = StateStore::open_in_memory().unwrap();
        let mut r = rec("L1", "p.d.orders", &["r1"], 100, "success");
        r.source_ident = "postgres:public.orders".into();
        s.loads().store_load(&r).unwrap();

        assert_eq!(
            s.loads()
                .loaded_among(&"p.d.orders".into(), &[])
                .unwrap()
                .sources,
            vec!["postgres:public.orders".to_string()],
            "the guard cannot refuse a second source if the first one's identity was never stored"
        );

        let mut r2 = rec("L2", "p.d.orders", &["r2"], 50, "success");
        r2.source_ident = "mysql:rivet.orders".into();
        s.loads().store_load(&r2).unwrap();
        let got = s
            .loads()
            .loaded_among(&"p.d.orders".into(), &[])
            .unwrap()
            .sources;
        assert_eq!(
            got,
            vec![
                "mysql:rivet.orders".to_string(),
                "postgres:public.orders".to_string()
            ],
            "two sources under one target table must both be recorded — that pair IS the refusal"
        );

        let mut r3 = rec("L3", "p.d.other", &["r3"], 10, "success");
        r3.source_ident = String::new();
        s.loads().store_load(&r3).unwrap();
        assert!(
            s.loads()
                .loaded_among(&"p.d.other".into(), &[])
                .unwrap()
                .sources
                .is_empty(),
            "an unidentified load must not manufacture a phantom owner"
        );
    }

    #[test]
    fn a_load_whose_skip_set_write_fails_records_nothing() {
        let s = StateStore::open_in_memory().unwrap();
        s.exec_for_test(
            "CREATE TRIGGER fail_mark BEFORE INSERT ON loaded_source_run \
             BEGIN SELECT RAISE(ABORT, 'injected'); END;",
        );
        s.loads()
            .store_load(&rec("L1", "p.d.t", &["r1"], 10, "success"))
            .unwrap_err();
        assert!(
            s.loads()
                .recent_loads(Some("p.d.t"), 10)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn store_load_records_run_and_marks_source_runs() {
        let s = StateStore::open_in_memory().unwrap();
        s.loads()
            .store_load(&rec("L1", "p.d.customers", &["r1", "r2"], 100, "success"))
            .unwrap();

        let loaded = s
            .loads()
            .loaded_source_run_ids(&"p.d.customers".into())
            .unwrap();
        assert_eq!(loaded, HashSet::from(["r1".to_string(), "r2".to_string()]));
        assert!(
            s.loads()
                .loaded_source_run_ids(&"p.d.other".into())
                .unwrap()
                .is_empty()
        );

        let loads = s.loads().recent_loads(Some("p.d.customers"), 10).unwrap();
        assert_eq!(loads.len(), 1);
        assert_eq!(loads[0].rows_loaded, 100);
        assert_eq!(loads[0].source_run_ids, vec!["r1", "r2"]);
    }

    #[test]
    fn failed_load_leaves_its_source_runs_retryable() {
        let s = StateStore::open_in_memory().unwrap();
        s.loads()
            .store_load(&rec("L1", "p.d.t", &["r1", "r2"], 0, "failed"))
            .unwrap();
        assert!(
            s.loads()
                .loaded_source_run_ids(&"p.d.t".into())
                .unwrap()
                .is_empty(),
            "a failed load must leave its runs retryable, never mark them loaded"
        );
        let loads = s.loads().recent_loads(Some("p.d.t"), 10).unwrap();
        assert_eq!(loads.len(), 1);
        assert_eq!(loads[0].status, "failed");
        assert_eq!(
            loads[0].source_run_ids,
            vec!["r1", "r2"],
            "the audit row still records what the failed load attempted"
        );

        s.loads()
            .store_load(&rec("L2", "p.d.t", &["r1", "r2"], 100, "success"))
            .unwrap();
        assert_eq!(
            s.loads().loaded_source_run_ids(&"p.d.t".into()).unwrap(),
            HashSet::from(["r1".to_string(), "r2".to_string()])
        );
    }

    #[test]
    fn store_load_is_idempotent_on_load_id_and_source_run() {
        let s = StateStore::open_in_memory().unwrap();
        let r = rec("L1", "p.d.t", &["r1"], 10, "success");
        s.loads().store_load(&r).unwrap();
        s.loads().store_load(&r).unwrap();
        assert_eq!(s.loads().recent_loads(None, 10).unwrap().len(), 1);
        assert_eq!(
            s.loads()
                .loaded_source_run_ids(&"p.d.t".into())
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn recent_loads_filters_by_target_and_orders_newest_first() {
        let s = StateStore::open_in_memory().unwrap();
        s.loads()
            .store_load(&rec("La", "p.d.a", &["r1"], 1, "success"))
            .unwrap();
        s.loads()
            .store_load(&rec("Lbb", "p.d.b", &["r2"], 2, "success"))
            .unwrap();
        s.loads()
            .store_load(&rec("Lccc", "p.d.b", &["r3"], 3, "failed"))
            .unwrap();

        let all = s.loads().recent_loads(None, 10).unwrap();
        assert_eq!(all.len(), 3);
        assert_eq!(all[0].load_id, "Lccc");

        let only_b = s.loads().recent_loads(Some("p.d.b"), 10).unwrap();
        assert_eq!(only_b.len(), 2);
        assert!(only_b.iter().all(|l| l.target.table == "p.d.b"));
    }

    /// Grade [`Loads::delivered_runs`] on `s` under names of `tag`: the runs of one prefix that loads of one table consumed, in any database.
    fn assert_delivered_runs(s: &StateStore, tag: &str) {
        let (table, prefix) = (format!("t{tag}"), format!("gs://b/{tag}/t/"));
        let load = |run: &str, table: &str, prefix: &str, db: &str, rows, mode, exported| {
            let run = format!("{tag}-{run}");
            s.runs()
                .begin_run(&run, "x", prefix, "2026-01-01T00:00:00Z")
                .unwrap();
            s.metrics()
                .record_metric_full(&crate::state::MetricRow {
                    export_name: "x".into(),
                    run_id: run.clone(),
                    total_rows: exported,
                    status: "success".into(),
                    mode: Some(String::from(mode)),
                    ..Default::default()
                })
                .unwrap();
            let id = format!("L-{run}");
            let mut r = rec(&id, &format!("{db}.{table}"), &[&run], rows, "success");
            r.export_name = table.into();
            s.loads().store_load(&r).unwrap();
        };
        let snapshot = format!("{prefix}snapshot/");
        let stream = format!("gs://b/{tag}/");
        load("base", &table, &snapshot, "home", 0, "keyset", 6);
        load("change", &table, &stream, "home", 5, "cdc", 5);
        load("idle", &table, &prefix, "home", 0, "cdc", 9);
        load("moved", &table, &prefix, "other", 2, "incremental", 2);
        load("prefix", &table, "gs://b/elsewhere/", "home", 3, "full", 3);
        load("table", "another", &prefix, "home", 3, "full", 3);
        let mut refused = rec("no", "home.t", &["unloaded"], 0, "refused");
        refused.export_name = table.clone();
        s.loads().store_load(&refused).unwrap();
        let got: Vec<(String, bool, bool)> = s
            .loads()
            .delivered_runs(&table, &prefix)
            .unwrap()
            .into_iter()
            .map(|r| (r.run_id, r.export_leg, r.carried_rows))
            .collect();
        let want = [
            ("base", true, true),
            ("change", false, true),
            ("idle", false, false),
            ("moved", true, true),
        ];
        assert_eq!(
            got,
            want.map(|(run, leg, rows)| (format!("{tag}-{run}"), leg, rows))
        );
        let carried = |except: &[&str]| {
            let ids: Vec<String> = except.iter().map(|run| format!("{tag}-{run}")).collect();
            let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
            s.loads().carried_before(&table, &prefix, &ids).unwrap()
        };
        assert!(carried(&[]));
        assert!(carried(&["base", "moved"]), "change carried rows");
        assert!(!carried(&["base", "moved", "change"]), "idle carried none");
    }

    #[test]
    fn sqlite_state_names_the_runs_a_table_was_loaded_from() {
        assert_delivered_runs(&StateStore::open_in_memory().unwrap(), "lite");
    }

    #[test]
    fn postgres_state_names_the_runs_a_table_was_loaded_from() {
        let Some(s) = StateStore::postgres_for_test() else {
            return;
        };
        assert_delivered_runs(&s, &format!("pg{}", std::process::id()));
    }

    /// Two servers with one table name keep their own runs, owners and lists; `tag` keeps the rows of a shared database apart.
    fn assert_servers_are_apart(s: &StateStore, tag: &str) {
        let table = format!("db.{tag}");
        let at = |server: &str| TargetTable::new(server, table.as_str());
        let id = |name: &str| format!("{tag}-{name}");
        let load = |name: &str, server: &str, runs: &[&str], status: &str| {
            let ids: Vec<String> = runs.iter().map(|r| id(r)).collect();
            let runs: Vec<&str> = ids.iter().map(String::as_str).collect();
            let mut r = rec(&id(name), "", &runs, i64::from(!runs.is_empty()), status);
            r.target = at(server);
            r.source_ident = format!("postgres:{name}");
            s.loads().store_load(&r).unwrap();
        };
        let runs = |server: &str| {
            let mut runs: Vec<String> = s
                .loads()
                .loaded_source_run_ids(&at(server))
                .unwrap()
                .into_iter()
                .collect();
            runs.sort();
            runs
        };
        let owned = |server: &str| s.loads().has_landed_load(&at(server)).unwrap();

        load("old", "", &["r1"], "success");
        assert!(s.loads().left_behind(&at("a")).unwrap().unnamed_server);
        assert!(
            owned("a") && owned("b"),
            "a row that names no server is anyone's"
        );
        assert!(s.loads().other_servers(&at("a")).unwrap().is_empty());
        load("skip", "b", &[], "success");
        load("refused", "b", &["r2"], "refused");
        load("failed", "b", &["r2"], "failed");
        assert_eq!(
            runs("a"),
            [id("r1")],
            "a load that landed nothing names no server"
        );

        load("first", "a", &["r1", "r2"], "success");
        assert!(!s.loads().left_behind(&at("a")).unwrap().unnamed_server);
        assert_eq!((runs("a"), runs("b")), (vec![id("r1"), id("r2")], vec![]));
        assert_eq!((owned("a"), owned("b")), (true, false));
        assert!(s.loads().has_unfinished_load(&at("b")).unwrap());
        assert!(!s.loads().has_unfinished_load(&at("a")).unwrap());
        assert_eq!(s.loads().other_servers(&at("b")).unwrap(), ["a"]);
        assert_eq!(s.loads().recent_loads_of(&at("a"), 10).unwrap().len(), 2);
        assert_eq!(s.loads().recent_loads(Some(&table), 10).unwrap().len(), 5);

        load("second", "b", &["r1"], "success");
        assert_eq!(
            (runs("a"), runs("b")),
            (vec![id("r1"), id("r2")], vec![id("r1")])
        );
        assert_eq!(
            s.loads().loaded_among(&at("b"), &[]).unwrap().sources,
            ["postgres:second"]
        );

        s.loads().move_table(&at("c"), "a").unwrap();
        assert_eq!((runs("a"), runs("c")), (vec![], vec![id("r1"), id("r2")]));
        assert_eq!(s.loads().recent_loads_of(&at("c"), 10).unwrap().len(), 2);
        assert_eq!(runs("b"), [id("r1")]);
        let known = s.loads().targets().unwrap();
        let known: Vec<&str> = known
            .iter()
            .filter(|t| t.table == table)
            .map(|t| t.server.as_str())
            .collect();
        assert_eq!(known, ["b", "c"]);
    }

    #[test]
    fn sqlite_state_keeps_the_loads_of_two_servers_apart() {
        assert_servers_are_apart(&StateStore::open_in_memory().unwrap(), "lite");
    }

    #[test]
    fn postgres_state_keeps_the_loads_of_two_servers_apart() {
        let Some(s) = StateStore::postgres_for_test() else {
            return;
        };
        assert_servers_are_apart(&s, &format!("pg{}", std::process::id()));
    }

    /// Two servers' tables have two leases, and a table that names no server the one it always had.
    #[test]
    fn the_lease_of_a_table_names_its_server() {
        assert_eq!(TargetTable::new("", "p.d.t").lease_key(), "p.d.t");
        assert_eq!(
            TargetTable::new("a:9000", "db.t").lease_key(),
            "db.t@a:9000"
        );
    }
}
