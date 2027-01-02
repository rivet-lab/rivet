use crate::scalar::to_i64;
use anyhow::OrCode as _;
use std::collections::HashSet;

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

/// The rows of the table `?1` on the server `?2`, those that name no server yet included.
const OF_TARGET: &str = "target_table = ?1 AND target_server IN (?2, '')";

/// What a table a load writes held when it was counted.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct HeldRows {
    pub rows: u64,
    /// What tells this table from another one put in its place; named only where the warehouse removes rows by itself, so that their number tells nothing.
    pub made: Option<String>,
}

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
    /// What the target held once this load was done; unset where it was not counted.
    pub held: Option<HeldRows>,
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
        let held = rec.held.as_ref().map_or(Ok(String::new()), |held| {
            serde_json::to_string(held).or_code(&crate::error::codes::INTERNAL_STATE_INVARIANT)
        })?;
        let mark_loaded = rec.status == LoadStatus::Success.as_str();
        self.store.db.transaction(|| {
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
                    source_run_ids, rows_loaded, status, finished_at, target_server, held)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
                 ON CONFLICT (load_id) DO UPDATE SET
                     export_name    = excluded.export_name,
                     target_table   = excluded.target_table,
                     warehouse      = excluded.warehouse,
                     mode           = excluded.mode,
                     source_run_ids = excluded.source_run_ids,
                     rows_loaded    = excluded.rows_loaded,
                     status         = excluded.status,
                     finished_at    = excluded.finished_at,
                     target_server  = excluded.target_server,
                     held           = excluded.held",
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
                    held.as_str().into(),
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

    /// Whether loads of `table` are on record with no server named.
    pub fn has_unnamed_server(&self, table: &str) -> Result<bool> {
        self.any(
            "SELECT COUNT(*) FROM (SELECT 1 AS x FROM load_run \
             WHERE target_table = ?1 AND target_server = '' \
             UNION ALL SELECT 1 AS x FROM loaded_source_run \
             WHERE target_table = ?1 AND target_server = '') unnamed",
            &[table.into()],
        )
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

    /// Whether `sql`, a count, finds a row.
    fn any(&self, sql: &str, params: &[StateParam]) -> Result<bool> {
        let found = self.store.db.query_opt(sql, params, |r| r.i64(0))?;
        Ok(found.unwrap_or(0) > 0)
    }

    /// The sources whose runs are loaded into `target`.
    pub fn loaded_source_idents(&self, target: &TargetTable) -> Result<Vec<String>> {
        let mut out = self.store.db.query(
            &format!(
                "SELECT DISTINCT source_ident FROM loaded_source_run \
                 WHERE {OF_TARGET} AND source_ident IS NOT NULL AND source_ident <> ''"
            ),
            &target.params(),
            |r| r.text(0),
        )?;
        out.sort();
        out.dedup();
        Ok(out)
    }

    /// Whether a load into `target` ever succeeded with a run read or a row written, the only record that makes the table rivet's own.
    pub fn has_landed_load(&self, target: &TargetTable) -> Result<bool> {
        let sql = seeded!(
            "failed-first-load-owns-target",
            format!(
                "SELECT COUNT(*) FROM (SELECT 1 AS x FROM load_run WHERE {OF_TARGET} \
             AND (status IN ('failed','writing') OR (status = '{}' AND source_run_ids <> '[]')) \
             UNION ALL SELECT 1 AS x FROM loaded_source_run WHERE {OF_TARGET}) owned",
                LoadStatus::Success.as_str(),
            ),
            format!(
                "SELECT COUNT(*) FROM (SELECT 1 AS x FROM load_run WHERE {OF_TARGET} \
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
            "SELECT COUNT(*) FROM load_run WHERE {OF_TARGET} AND mode <> 'compact' \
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
            "SELECT COUNT(*) FROM load_run WHERE {OF_TARGET} AND mode = 'compact' \
             AND status = '{}' AND rows_loaded > 0",
            LoadStatus::Success.as_str(),
        );
        self.any(&sql, &target.params())
    }

    /// The runs staged at or around `prefix` that loads of `table` consumed, into whichever database each one named.
    pub fn delivered_runs(&self, table: &str, prefix: &str) -> Result<Vec<DeliveredRun>> {
        let runs = self.delivered_and("''", &[table.into(), prefix.into()])?;
        Ok(runs.into_iter().map(|(run, _)| run).collect())
    }

    /// [`Self::delivered_runs`], and what the last load that wrote `target` left in it; unset where that is not on record.
    pub fn delivered_into(
        &self,
        table: &str,
        prefix: &str,
        target: &TargetTable,
    ) -> Result<(Vec<DeliveredRun>, Option<HeldRows>)> {
        let held = format!(
            "(SELECT h.held FROM load_run h WHERE h.target_table = ?3 \
              AND h.target_server IN (?4, '') \
              AND (h.held <> '' OR h.rows_loaded > 0 OR h.status IN ('{}', '{}')) \
              ORDER BY h.finished_at DESC LIMIT 1)",
            LoadStatus::Failed.as_str(),
            LoadStatus::Writing.as_str(),
        );
        let [name, server] = target.params();
        let runs = self.delivered_and(&held, &[table.into(), prefix.into(), name, server])?;
        let held = runs.first().and_then(|(_, held)| held.clone());
        let held = held
            .filter(|held| !held.is_empty())
            .map(|held| serde_json::from_str(&held))
            .transpose()
            .or_code(&crate::error::codes::INTERNAL_STATE_INVARIANT)?;
        Ok((runs.into_iter().map(|(run, _)| run).collect(), held))
    }

    /// The runs of [`Self::delivered_runs`], each beside the value of the SQL expression `and`.
    fn delivered_and(
        &self,
        and: &str,
        params: &[StateParam],
    ) -> Result<Vec<(DeliveredRun, Option<String>)>> {
        let sql = format!(
            "SELECT l.source_run_id, \
                    CAST(MAX(CASE WHEN m.mode <> 'cdc' THEN 1 ELSE 0 END) AS BIGINT), \
                    CAST(MAX(CASE WHEN r.rows_loaded > 0 \
                                    OR (m.mode <> 'cdc' AND m.total_rows > 0) \
                              THEN 1 ELSE 0 END) AS BIGINT), \
                    {and} \
             FROM loaded_source_run l \
             JOIN load_run r ON r.load_id = l.load_id \
             JOIN run_status s ON s.run_id = l.source_run_id \
             LEFT JOIN export_metrics m ON m.run_id = l.source_run_id AND m.status = 'success' \
             WHERE r.export_name = ?1 AND {} \
             GROUP BY l.source_run_id ORDER BY l.source_run_id",
            prefix_overlaps("s", "?2")
        );
        self.store.db.query(&sql, params, |r| {
            let run = DeliveredRun {
                run_id: r.text(0),
                export_leg: r.i64(1) > 0,
                carried_rows: r.i64(2) > 0,
            };
            (run, r.opt_text(3))
        })
    }

    /// The extraction runs already loaded into `target`.
    pub fn loaded_source_run_ids(&self, target: &TargetTable) -> Result<HashSet<String>> {
        Ok(self
            .store
            .db
            .query(
                &format!("SELECT source_run_id FROM loaded_source_run WHERE {OF_TARGET}"),
                &target.params(),
                |r| r.text(0),
            )?
            .into_iter()
            .collect())
    }

    /// Whether a load recorded the extraction run `run_id` as loaded, into any table.
    pub fn is_loaded(&self, run_id: &str) -> Result<bool> {
        self.any(
            "SELECT COUNT(*) FROM loaded_source_run WHERE source_run_id = ?1",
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
                held: None,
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
    use crate::state::load_journal_store::{HeldRows, LoadRecord, TargetTable};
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
            held: None,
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

    /// The source-ownership guard reads `loaded_source_idents`.
    #[test]
    fn a_load_records_the_source_identity_the_ownership_guard_reads_back() {
        let s = StateStore::open_in_memory().unwrap();
        let mut r = rec("L1", "p.d.orders", &["r1"], 100, "success");
        r.source_ident = "postgres:public.orders".into();
        s.loads().store_load(&r).unwrap();

        assert_eq!(
            s.loads()
                .loaded_source_idents(&"p.d.orders".into())
                .unwrap(),
            vec!["postgres:public.orders".to_string()],
            "the guard cannot refuse a second source if the first one's identity was never stored"
        );

        let mut r2 = rec("L2", "p.d.orders", &["r2"], 50, "success");
        r2.source_ident = "mysql:rivet.orders".into();
        s.loads().store_load(&r2).unwrap();
        let mut got = s
            .loads()
            .loaded_source_idents(&"p.d.orders".into())
            .unwrap();
        got.sort();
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
                .loaded_source_idents(&"p.d.other".into())
                .unwrap()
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
    }

    /// What the last load left in a table is told until a load that did not count it wrote, or may have; loads of nothing, refused ones and other tables change nothing.
    fn assert_what_a_load_left(s: &StateStore, tag: &str) {
        let (table, prefix) = (format!("h{tag}"), format!("gs://h/{tag}/"));
        let target = TargetTable::new("one", format!("db.{table}"));
        let held = |rows| HeldRows {
            rows,
            made: Some("m".into()),
        };
        s.runs()
            .begin_run(&table, "x", &prefix, "2026-01-01T00:00:00Z")
            .unwrap();
        let left = || {
            let (runs, left) = s.loads().delivered_into(&table, &prefix, &target).unwrap();
            assert_eq!(runs.len(), 1, "{left:?}");
            left
        };
        let steps: [(_, _, &str, _, _); 10] = [
            ("one", 5, "success", None, None),
            ("one", 5, "success", Some(held(9)), Some(held(9))),
            ("one", 0, "success", None, Some(held(9))),
            ("one", 0, "refused", None, Some(held(9))),
            ("two", 5, "success", Some(held(3)), Some(held(9))),
            ("one", 0, "writing", None, None),
            ("one", 0, "success", Some(held(0)), Some(held(0))),
            ("one", 0, "failed", None, None),
            ("", 1, "success", Some(held(4)), Some(held(4))),
            ("one", 1, "success", None, None),
        ];
        for (at, (server, rows, status, held, want)) in steps.into_iter().enumerate() {
            let runs: &[&str] = if at == 0 { &[&table] } else { &[] };
            let mut r = rec(&format!("H{tag}-{at}"), "", runs, rows, status);
            r.target = TargetTable::new(server, format!("db.{table}"));
            r.export_name.clone_from(&table);
            r.finished_at = format!("2026-01-01T00:00:{at:02}Z");
            r.held = held;
            s.loads().store_load(&r).unwrap();
            assert_eq!(left(), want, "step {at}");
        }
    }

    #[test]
    fn what_a_load_left_is_told_in_both_state_backends() {
        assert_what_a_load_left(&StateStore::open_in_memory().unwrap(), "lite");
        if let Some(s) = StateStore::postgres_for_test() {
            assert_what_a_load_left(&s, &format!("pg{}", std::process::id()));
        }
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
        assert!(s.loads().has_unnamed_server(&table).unwrap());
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
        assert!(!s.loads().has_unnamed_server(&table).unwrap());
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
            s.loads().loaded_source_idents(&at("b")).unwrap(),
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
