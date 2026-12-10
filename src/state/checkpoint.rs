use rusqlite::TransactionBehavior;

use crate::error::Result;

use super::{RunScope, StateConn, StateStore};

/// One row from `chunk_task` for display / debugging.
#[derive(Debug, Clone)]
pub struct ChunkTaskInfo {
    pub chunk_index: i64,
    pub start_key: String,
    pub end_key: String,
    pub status: String,
    pub attempts: i64,
    pub last_error: Option<String>,
    pub rows_written: Option<i64>,
    pub file_name: Option<String>,
}

/// Whether a chunk run stored under `stored` (`None`: it recorded no source) belongs to the stream reading `source`.
pub(super) fn chunk_run_is_of(source: &str, stored: Option<&str>) -> bool {
    seeded!(
        "reset-chunks-by-export-name",
        true,
        stored.is_none_or(|s| s == source || crate::config::canonical_source_key(s) == source)
    )
}

/// Chunk checkpoint store — reads and writes `chunk_run` and `chunk_task`.
impl StateStore {
    /// Distinct `export_name` values with an `in_progress` chunk run of `source`; one that recorded no source counts.
    pub fn list_export_names_with_in_progress_chunk_runs(
        &self,
        source: &str,
    ) -> Result<Vec<String>> {
        let mut names: Vec<String> = self
            .query(
                "SELECT export_name, source FROM chunk_run WHERE status = 'in_progress' ORDER BY export_name ASC",
                &[],
                |r| (r.text(0), r.opt_text(1)),
            )?
            .into_iter()
            .filter(|(_, stored)| chunk_run_is_of(source, stored.as_deref()))
            .map(|(name, _)| name)
            .collect();
        names.dedup();
        Ok(names)
    }

    /// Whether `scope` has a resumable checkpoint: an in-progress chunk run or a held run id of its source, or of none.
    pub fn has_resumable_checkpoint(&self, scope: RunScope<'_>) -> Result<bool> {
        let in_progress = self
            .query(
                "SELECT source FROM chunk_run WHERE export_name = ?1 AND status = 'in_progress'",
                &[scope.export.into()],
                |r| r.opt_text(0),
            )?
            .iter()
            .any(|stored| chunk_run_is_of(scope.source, stored.as_deref()));
        if in_progress {
            return Ok(true);
        }
        self.has_resume_run_id(scope)
    }

    /// Latest `in_progress` chunk run of `export_name` under `source`, or (`None`) the one that recorded no source.
    pub(super) fn in_progress_chunk_run(
        &self,
        export_name: &str,
        source: Option<&str>,
    ) -> Result<Option<(String, String)>> {
        let by = match source {
            Some(_) => seeded!(
                "chunk-run-resumed-by-another-source",
                "?2 = ?2",
                "source = ?2"
            ),
            None => "source IS NULL AND ?2 = ''",
        };
        self.query_opt(
            &format!(
                "SELECT run_id, plan_hash FROM chunk_run \
                 WHERE export_name = ?1 AND status = 'in_progress' AND {by} \
                 ORDER BY created_at DESC LIMIT 1"
            ),
            &[export_name.into(), source.unwrap_or_default().into()],
            |r| (r.text(0), r.text(1)),
        )
    }

    /// The in-progress chunk run of `export_name` under `source`.
    pub(super) fn unfinished_chunk_run(
        &self,
        export_name: &str,
        source: &str,
    ) -> Result<Option<String>> {
        if let Some((own, _)) = self.in_progress_chunk_run(export_name, Some(source))? {
            return Ok(Some(own));
        }
        let Some((unowned, _)) = self.in_progress_chunk_run(export_name, None)? else {
            return Ok(None);
        };
        let ambiguous = self.another_source_of(export_name, source)?.is_some();
        Ok((!ambiguous).then_some(unowned))
    }

    /// The latest successful run of `export_name` that ended after chunk run `run_id` was opened, when that chunk run recorded no source.
    pub(super) fn finished_after_unsourced_chunk_run(
        &self,
        export_name: &str,
        run_id: &str,
    ) -> Result<Option<String>> {
        self.query_opt(
            "SELECT m.run_id FROM export_metrics m JOIN chunk_run c ON c.run_id = ?2 \
             WHERE m.export_name = ?1 AND m.status = 'success' AND c.source IS NULL \
               AND m.run_id <> c.run_id AND m.run_at > c.created_at \
             ORDER BY m.id DESC LIMIT 1",
            &[export_name.into(), run_id.into()],
            |r| r.text(0),
        )
    }

    /// Latest `in_progress` chunk run of `export_name` under any source (test inspection).
    #[cfg(test)]
    pub(crate) fn find_in_progress_chunk_run(
        &self,
        export_name: &str,
    ) -> Result<Option<(String, String)>> {
        self.query_opt(
            "SELECT run_id, plan_hash FROM chunk_run \
             WHERE export_name = ?1 AND status = 'in_progress' ORDER BY created_at DESC LIMIT 1",
            &[export_name.into()],
            |r| (r.text(0), r.text(1)),
        )
    }

    /// Open an `in_progress` chunk run that records no source and no tasks.
    pub fn create_chunk_run(
        &self,
        run_id: &str,
        export_name: &str,
        plan_hash: &str,
        max_chunk_attempts: u32,
    ) -> Result<()> {
        self.insert_chunk_run(run_id, export_name, None, plan_hash, max_chunk_attempts)
    }

    fn insert_chunk_run(
        &self,
        run_id: &str,
        export_name: &str,
        source: Option<&str>,
        plan_hash: &str,
        max_chunk_attempts: u32,
    ) -> Result<()> {
        let now = chrono::Utc::now().to_rfc3339();
        self.execute(
            "INSERT INTO chunk_run (run_id, export_name, source, plan_hash, status, max_chunk_attempts, created_at, updated_at)
             VALUES (?1, ?2, ?3, ?4, 'in_progress', ?5, ?6, ?6)",
            &[
                run_id.into(),
                export_name.into(),
                source.map(str::to_string).into(),
                plan_hash.into(),
                (max_chunk_attempts as i64).into(),
                now.as_str().into(),
            ],
        )?;
        Ok(())
    }

    /// Open the `in_progress` chunk run of `key`'s stream with its task list and anchor the stream on it, in one transaction.
    pub fn open_chunk_run(
        &self,
        key: &super::ProgressKey,
        run_id: &str,
        plan_hash: &str,
        max_chunk_attempts: u32,
        ranges: &[(i64, i64)],
    ) -> Result<()> {
        self.transaction(|| {
            self.insert_chunk_run(
                run_id,
                &key.export_name,
                Some(&key.source),
                plan_hash,
                max_chunk_attempts,
            )?;
            self.insert_chunk_tasks(run_id, ranges)?;
            self.set_resume_run_id(key, run_id)
        })
    }

    /// Record `key`'s stream as the owner of a chunk run that recorded no source, and anchor the stream on it.
    pub(super) fn adopt_chunk_run(&self, key: &super::ProgressKey, run_id: &str) -> Result<()> {
        self.transaction(|| {
            self.execute(
                "UPDATE chunk_run SET source = ?1 WHERE run_id = ?2 AND source IS NULL",
                &[key.source.as_str().into(), run_id.into()],
            )?;
            self.set_resume_run_id(key, run_id)
        })
    }

    /// Latest chunk run of `export_name` under `source` in any status; a run that recorded no source counts.
    pub(super) fn latest_chunk_run_of(
        &self,
        export_name: &str,
        source: &str,
    ) -> Result<Option<(String, String)>> {
        Ok(self
            .get_latest_chunk_run(RunScope::new(export_name, source))?
            .map(|(run_id, plan_hash, ..)| (run_id, plan_hash)))
    }

    /// Insert `pending` tasks for `ranges`, numbered from 0, all or none.
    pub fn insert_chunk_tasks(&self, run_id: &str, ranges: &[(i64, i64)]) -> Result<()> {
        self.insert_chunk_tasks_from(run_id, 0, ranges)
    }

    /// Plan `ranges` as `pending` tasks after the last task of `run_id`; `replace` drops the tasks it holds first.
    pub fn replan_chunk_tasks(
        &self,
        run_id: &str,
        replace: bool,
        ranges: &[(i64, i64)],
    ) -> Result<()> {
        self.transaction(|| {
            if replace {
                self.execute("DELETE FROM chunk_task WHERE run_id = ?1", &[run_id.into()])?;
            }
            let next = self.query_opt(
                "SELECT COALESCE(MAX(chunk_index), -1) + 1 FROM chunk_task WHERE run_id = ?1",
                &[run_id.into()],
                |r| r.i64(0),
            )?;
            self.insert_chunk_tasks_from(run_id, next.unwrap_or(0), ranges)
        })
    }

    /// Insert `pending` tasks for `ranges`, numbered from `first`, all or none.
    fn insert_chunk_tasks_from(
        &self,
        run_id: &str,
        first: i64,
        ranges: &[(i64, i64)],
    ) -> Result<()> {
        let now = chrono::Utc::now().to_rfc3339();
        self.transaction(|| {
            for (i, (start, end)) in ranges.iter().enumerate() {
                self.execute(
                    "INSERT INTO chunk_task (run_id, chunk_index, start_key, end_key, status, attempts, updated_at)
                     VALUES (?1, ?2, ?3, ?4, 'pending', 0, ?5)",
                    &[
                        run_id.into(),
                        (first + i as i64).into(),
                        start.to_string().into(),
                        end.to_string().into(),
                        now.as_str().into(),
                    ],
                )?;
            }
            Ok(())
        })
    }

    /// Mark tasks left `running` after a crash as `pending` so they can be retried.
    pub fn reset_stale_running_chunk_tasks(&self, run_id: &str) -> Result<usize> {
        let now = chrono::Utc::now().to_rfc3339();
        self.execute(
            "UPDATE chunk_task SET status = 'pending', updated_at = ?1
             WHERE run_id = ?2 AND status = 'running'",
            &[now.into(), run_id.into()],
        )
    }

    /// Un-pin chunks a prior run gave up on so an explicit `--resume` retries them.
    pub fn reset_failed_chunk_tasks_for_resume(&self, run_id: &str) -> Result<usize> {
        let now = chrono::Utc::now().to_rfc3339();
        self.execute(
            "UPDATE chunk_task SET status = 'pending', attempts = 0, updated_at = ?1
             WHERE run_id = ?2 AND status = 'failed'",
            &[now.into(), run_id.into()],
        )
    }

    fn claim_next_chunk_in_sqlite_tx(
        tx: &rusqlite::Transaction<'_>,
        now: &str,
        run_id: &str,
    ) -> Result<Option<(i64, String, String)>> {
        let mut stmt = tx.prepare(
            "UPDATE chunk_task
             SET status = 'running', attempts = attempts + 1, updated_at = ?1
             WHERE rowid = (
               SELECT ct.rowid FROM chunk_task ct
               INNER JOIN chunk_run cr ON cr.run_id = ct.run_id
               WHERE ct.run_id = ?2
                 AND cr.status = 'in_progress'
                 AND (
                   ct.status = 'pending'
                   OR (ct.status = 'failed' AND ct.attempts < cr.max_chunk_attempts)
                 )
               ORDER BY ct.chunk_index ASC
               LIMIT 1
             )
             RETURNING chunk_index, start_key, end_key",
        )?;
        let mut rows = stmt.query(rusqlite::params![now, run_id])?;
        let out = match rows.next()? {
            Some(row) => Some((row.get(0)?, row.get(1)?, row.get(2)?)),
            None => None,
        };
        Ok(out)
    }

    /// Atomically claim the next pending or retryable failed chunk on this store's connection.
    pub fn claim_next_chunk_task(&self, run_id: &str) -> Result<Option<(i64, String, String)>> {
        let now = chrono::Utc::now().to_rfc3339();
        match &self.conn {
            StateConn::Sqlite(conn) => {
                let _turn = seeded!(
                    "sqlite-chunk-claim-takes-no-turn",
                    None,
                    Some(self.write_turn())
                );
                let tx =
                    rusqlite::Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
                let res = Self::claim_next_chunk_in_sqlite_tx(&tx, &now, run_id)?;
                tx.commit()?;
                Ok(res)
            }
            StateConn::Postgres(client) => {
                let mut client = client.borrow_mut();
                let rows = client
                    .query(
                        "UPDATE chunk_task
                         SET status = 'running', attempts = attempts + 1, updated_at = $1
                         WHERE id = (
                             SELECT ct.id FROM chunk_task ct
                             INNER JOIN chunk_run cr ON cr.run_id = ct.run_id
                             WHERE ct.run_id = $2
                               AND cr.status = 'in_progress'
                               AND (
                                 ct.status = 'pending'
                                 OR (ct.status = 'failed' AND ct.attempts < cr.max_chunk_attempts)
                               )
                             ORDER BY ct.chunk_index ASC
                             LIMIT 1
                             FOR UPDATE SKIP LOCKED
                         )
                         RETURNING chunk_index, start_key, end_key",
                        &[&now, &run_id],
                    )
                    .map_err(|e| {
                        crate::error::coded(
                            crate::error::codes::STATE_BACKEND_FAILED,
                            format!("state(pg): claim chunk: {}", super::pg_detail(&e)),
                        )
                    })?;
                Ok(rows.first().map(|row| (row.get(0), row.get(1), row.get(2))))
            }
        }
    }

    pub fn complete_chunk_task(
        &self,
        run_id: &str,
        chunk_index: i64,
        rows_written: i64,
        file_name: Option<&str>,
    ) -> Result<()> {
        let now = chrono::Utc::now().to_rfc3339();
        self.execute(
            "UPDATE chunk_task
             SET status = 'completed', rows_written = ?1, file_name = ?2, last_error = NULL, updated_at = ?3
             WHERE run_id = ?4 AND chunk_index = ?5",
            &[
                rows_written.into(),
                file_name.into(),
                now.into(),
                run_id.into(),
                chunk_index.into(),
            ],
        )?;
        Ok(())
    }

    /// Mark a chunk failed.
    pub fn fail_chunk_task(
        &self,
        run_id: &str,
        chunk_index: i64,
        err: &str,
        retryable: bool,
    ) -> Result<()> {
        let now = chrono::Utc::now().to_rfc3339();
        let sql = if retryable {
            "UPDATE chunk_task SET status = 'failed', last_error = ?1, updated_at = ?2
             WHERE run_id = ?3 AND chunk_index = ?4"
        } else {
            "UPDATE chunk_task SET status = 'failed', last_error = ?1, updated_at = ?2,
                    attempts = (SELECT max_chunk_attempts FROM chunk_run WHERE run_id = ?3)
             WHERE run_id = ?3 AND chunk_index = ?4"
        };
        self.execute(
            sql,
            &[err.into(), now.into(), run_id.into(), chunk_index.into()],
        )?;
        Ok(())
    }

    pub fn count_chunk_tasks_total(&self, run_id: &str) -> Result<usize> {
        let n = self
            .query_opt(
                "SELECT COUNT(*) FROM chunk_task WHERE run_id = ?1",
                &[run_id.into()],
                |r| r.i64(0),
            )?
            .unwrap_or(0);
        Ok(n as usize)
    }

    pub fn count_chunk_tasks_not_completed(&self, run_id: &str) -> Result<i64> {
        Ok(self
            .query_opt(
                "SELECT COUNT(*) FROM chunk_task WHERE run_id = ?1 AND status != 'completed'",
                &[run_id.into()],
                |r| r.i64(0),
            )?
            .unwrap_or(0))
    }

    /// The count of `run_id`'s tasks not completed and all its tasks, read behind any writer removing the run's rows.
    pub fn settle_chunk_run(
        &self,
        run_id: &str,
        planned: usize,
    ) -> Result<(i64, Vec<ChunkTaskInfo>)> {
        let lock = match &self.conn {
            StateConn::Sqlite(_) => "",
            StateConn::Postgres(_) => seeded!(
                "chunk-run-end-check-blind-to-removed-rows",
                "",
                seeded!("checkpoint-gone-at-completion", "", " FOR UPDATE")
            ),
        };
        let tasks = self.chunk_tasks_of(run_id, lock)?;
        let run = self.query_opt(
            &format!("SELECT status FROM chunk_run WHERE run_id = ?1{lock}"),
            &[run_id.into()],
            |r| r.text(0),
        )?;
        if (run.is_none() || tasks.len() != planned)
            && seeded!(
                "chunk-run-end-check-blind-to-removed-rows",
                false,
                seeded!("checkpoint-gone-at-completion", false, true)
            )
        {
            self.execute(
                "UPDATE export_state SET resume_run_id = NULL, resume_owner = NULL \
                 WHERE resume_run_id = ?1",
                &[run_id.into()],
            )?;
            crate::rivet_bail!(
                crate::error::codes::STATE_CHUNK_CHECKPOINT_GONE,
                "chunk checkpoint run '{run_id}' lost its checkpoint rows while it ran (its \
                 `chunk_run` row or planned chunk tasks are gone), so the parts it wrote are in no \
                 manifest. Run the export again: it starts a new chunk run."
            );
        }
        let pending = tasks.iter().filter(|t| t.status != "completed").count();
        Ok((pending as i64, tasks))
    }

    /// Mark the chunk run completed; refuses when its row is gone (the checkpoint was removed under the run).
    pub fn finalize_chunk_run_completed(&self, run_id: &str) -> Result<()> {
        let now = chrono::Utc::now().to_rfc3339();
        let updated = self.transaction(|| {
            self.execute(
                "UPDATE export_state SET resume_run_id = NULL, resume_owner = NULL \
                 WHERE resume_run_id = ?1",
                &[run_id.into()],
            )?;
            self.execute(
                "UPDATE chunk_run SET status = 'completed', updated_at = ?1 WHERE run_id = ?2",
                &[now.as_str().into(), run_id.into()],
            )
        })?;
        if updated == 0 && seeded!("checkpoint-gone-at-completion", false, true) {
            crate::rivet_bail!(
                crate::error::codes::STATE_CHUNK_CHECKPOINT_GONE,
                "chunk checkpoint run '{run_id}' has no `chunk_run` row left to complete: its \
                 checkpoint rows were removed while it ran, so the parts it wrote are in no \
                 manifest. Run the export again: it starts a new chunk run."
            );
        }
        Ok(())
    }

    /// Reset a single completed chunk task back to `pending` so the next `--resume` run re-exports it.
    pub fn reset_chunk_task_for_re_export(
        &self,
        run_id: &str,
        chunk_index: i64,
        reason: &str,
    ) -> Result<usize> {
        let now = chrono::Utc::now().to_rfc3339();
        self.execute(
            "UPDATE chunk_task
             SET status = 'pending',
                 attempts = 0,
                 file_name = NULL,
                 rows_written = NULL,
                 last_error = ?1,
                 updated_at = ?2
             WHERE run_id = ?3
               AND chunk_index = ?4
               AND status = 'completed'",
            &[reason.into(), now.into(), run_id.into(), chunk_index.into()],
        )
    }

    /// Remove the chunk runs and tasks of `export_name` that belong to `source` (one that recorded no source belongs to every source) and the chunked resume anchor of `source`, a respelling of it re-keyed onto it first (abandon resume).
    pub fn reset_chunk_checkpoint(&self, export_name: &str, source: &str) -> Result<usize> {
        seeded!(
            "reset-chunks-respelled-source-kept",
            (),
            self.adopt_respelled_source(export_name, source)?
        );
        let run_ids: Vec<String> = self
            .query(
                "SELECT run_id, source FROM chunk_run WHERE export_name = ?1",
                &[export_name.into()],
                |r| (r.text(0), r.opt_text(1)),
            )?
            .into_iter()
            .filter(|(_, stored)| chunk_run_is_of(source, stored.as_deref()))
            .map(|(run_id, _)| run_id)
            .collect();
        self.transaction(|| {
            let mut removed = 0;
            for rid in &run_ids {
                self.execute(
                    "DELETE FROM chunk_task WHERE run_id = ?1",
                    &[rid.as_str().into()],
                )?;
                removed += self.execute(
                    "DELETE FROM chunk_run WHERE run_id = ?1",
                    &[rid.as_str().into()],
                )?;
                self.forget_run_shape(rid)?;
            }
            self.execute(
                "UPDATE export_state SET resume_run_id = NULL, resume_owner = NULL \
                 WHERE export_name = ?1 AND prefix IN (?2, '') AND resume_owner = 'chunked'",
                &[export_name.into(), source.into()],
            )?;
            Ok(removed)
        })
    }

    /// Latest chunk_run row of `scope` (any status; a run that recorded no source counts), for `rivet state chunks` and the prefix verdict.
    pub fn get_latest_chunk_run(
        &self,
        scope: RunScope<'_>,
    ) -> Result<Option<(String, String, String, String)>> {
        self.query_opt(
            "SELECT run_id, plan_hash, status, updated_at FROM chunk_run
             WHERE export_name = ?1 AND (source = ?2 OR source IS NULL)
             ORDER BY updated_at DESC LIMIT 1",
            &[scope.export.into(), scope.source.into()],
            |r| (r.text(0), r.text(1), r.text(2), r.text(3)),
        )
    }

    pub fn list_chunk_tasks_for_run(&self, run_id: &str) -> Result<Vec<ChunkTaskInfo>> {
        self.chunk_tasks_of(run_id, "")
    }

    /// The tasks of `run_id` in chunk order, `lock` appended to the SELECT.
    fn chunk_tasks_of(&self, run_id: &str, lock: &str) -> Result<Vec<ChunkTaskInfo>> {
        self.query(
            &format!(
                "SELECT chunk_index, start_key, end_key, status, attempts, last_error, rows_written, file_name
                 FROM chunk_task WHERE run_id = ?1 ORDER BY chunk_index ASC{lock}"
            ),
            &[run_id.into()],
            |r| ChunkTaskInfo {
                chunk_index: r.i64(0),
                start_key: r.text(1),
                end_key: r.text(2),
                status: r.text(3),
                attempts: r.i64(4),
                last_error: r.opt_text(5),
                rows_written: r.opt_i64(6),
                file_name: r.opt_text(7),
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Another source's in-progress chunk run is not a resumable checkpoint of this source; a run of no source is, for every source.
    #[test]
    fn a_resumable_checkpoint_is_one_of_the_scope_s_own_source_or_of_none() {
        let s = StateStore::open_in_memory().unwrap();
        let (a, b) = ("pg://a/db", "pg://b/db");
        assert!(
            !s.has_resumable_checkpoint(RunScope::new("orders", a))
                .unwrap()
        );
        s.insert_chunk_run("rb", "orders", Some(b), "h", 3).unwrap();
        assert!(
            s.has_resumable_checkpoint(RunScope::new("orders", b))
                .unwrap()
        );
        assert!(
            !s.has_resumable_checkpoint(RunScope::new("orders", a))
                .unwrap(),
            "source B's chunk run is not source A's checkpoint"
        );
        assert!(
            !s.has_resumable_checkpoint(RunScope::new("other", b))
                .unwrap()
        );
        s.insert_chunk_run("rold", "orders", None, "h", 3).unwrap();
        assert!(
            s.has_resumable_checkpoint(RunScope::new("orders", a))
                .unwrap()
        );
    }

    fn store_on_disk() -> (tempfile::TempDir, StateStore) {
        let dir = tempfile::tempdir().expect("tempdir");
        let cfg = dir.path().join("rivet.yaml");
        std::fs::write(&cfg, "# test").expect("write cfg");
        let s = StateStore::open(cfg.to_str().unwrap()).expect("open store");
        (dir, s)
    }

    /// The latest chunk run of a scope is its own source's, a run that recorded no source belongs to every source.
    #[test]
    fn the_latest_chunk_run_is_read_per_source() {
        let s = StateStore::open_in_memory().expect("open");
        let a = RunScope::new("orders", "pg://a/db");
        let b = RunScope::new("orders", "pg://b/db");
        s.insert_chunk_run("a1", "orders", Some(a.source), "ph-a", 3)
            .unwrap();
        std::thread::sleep(std::time::Duration::from_millis(5));
        s.insert_chunk_run("b1", "orders", Some(b.source), "ph-b", 3)
            .unwrap();
        let run_of = |scope| {
            s.get_latest_chunk_run(scope)
                .unwrap()
                .map(|(run, plan, status, _)| (run, plan, status))
        };
        assert_eq!(
            run_of(a),
            Some(("a1".into(), "ph-a".into(), "in_progress".into()))
        );
        assert_eq!(
            run_of(b),
            Some(("b1".into(), "ph-b".into(), "in_progress".into()))
        );
        assert_eq!(run_of(RunScope::new("users", a.source)), None);
        std::thread::sleep(std::time::Duration::from_millis(5));
        s.insert_chunk_run("old", "orders", None, "ph-old", 3)
            .unwrap();
        for scope in [a, b] {
            assert_eq!(run_of(scope).map(|r| r.0), Some("old".into()));
        }
    }

    /// Completing a chunk run whose row is gone is a coded refusal; one whose row is there completes.
    #[test]
    fn completing_a_chunk_run_whose_row_is_gone_is_refused() {
        let (_dir, s) = store_on_disk();
        s.create_chunk_run("run_1", "orders", "h", 1).unwrap();
        s.finalize_chunk_run_completed("run_1").unwrap();
        assert!(s.find_in_progress_chunk_run("orders").unwrap().is_none());

        s.create_chunk_run("run_2", "orders", "h", 1).unwrap();
        assert_eq!(s.reset_chunk_checkpoint("orders", "pg/a").unwrap(), 2);
        let err = s
            .finalize_chunk_run_completed("run_2")
            .expect_err("the row was removed under the run");
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_STATE_CHUNK_CHECKPOINT_GONE")
        );
        assert_eq!(
            err.to_string(),
            "chunk checkpoint run 'run_2' has no `chunk_run` row left to complete: its \
             checkpoint rows were removed while it ran, so the parts it wrote are in no \
             manifest. Run the export again: it starts a new chunk run."
        );
    }

    /// A run whose `chunk_run` row or planned tasks are gone is refused by code; one whole is counted as it stands.
    #[test]
    fn settling_a_chunk_run_whose_rows_are_gone_is_refused_and_a_whole_one_is_counted() {
        let (_dir, s) = store_on_disk();
        s.create_chunk_run("run_1", "orders", "h", 1).unwrap();
        s.insert_chunk_tasks("run_1", &[(0, 9), (10, 19), (20, 29)])
            .unwrap();
        s.claim_next_chunk_task("run_1").unwrap();
        s.complete_chunk_task("run_1", 0, 3, Some("f.parquet"))
            .unwrap();
        let (pending, tasks) = s.settle_chunk_run("run_1", 3).unwrap();
        assert_eq!((pending, tasks.len()), (2, 3));
        for (planned, what) in [(4, "a task short"), (2, "a task over")] {
            let err = s.settle_chunk_run("run_1", planned).expect_err(what);
            assert_eq!(
                crate::error::error_code(&err),
                Some("RIVET_STATE_CHUNK_CHECKPOINT_GONE"),
                "{what}"
            );
        }
        let key = crate::state::ProgressKey {
            export_name: "orders".into(),
            source: "p".into(),
            stream: String::new(),
            schema: String::new(),
            population: String::new(),
            column: None,
            landing: Default::default(),
            mode: "chunked",
            continues_high_water: false,
            resumable: true,
            shape: Default::default(),
        };
        s.set_resume_run_id(&key, "run_1").unwrap();
        s.execute("DELETE FROM chunk_run WHERE run_id = ?1", &["run_1".into()])
            .unwrap();
        let err = s
            .settle_chunk_run("run_1", 3)
            .expect_err("no chunk_run row");
        assert_eq!(s.get_resume_run_id("orders", "p").unwrap(), None);
        assert_eq!(
            err.to_string(),
            "chunk checkpoint run 'run_1' lost its checkpoint rows while it ran (its \
             `chunk_run` row or planned chunk tasks are gone), so the parts it wrote are in no \
             manifest. Run the export again: it starts a new chunk run."
        );
    }

    #[test]
    fn two_in_progress_runs_for_one_export_are_rejected_by_the_partial_unique_index() {
        let (_dir, s) = store_on_disk();
        s.create_chunk_run("run_1", "orders", "h", 1).unwrap();
        assert!(
            s.create_chunk_run("run_2", "orders", "h", 1).is_err(),
            "a second in_progress run for the same export must be rejected"
        );
        assert!(s.create_chunk_run("run_3", "widgets", "h", 1).is_ok());
        s.finalize_chunk_run_completed("run_1").unwrap();
        assert!(s.create_chunk_run("run_4", "orders", "h", 1).is_ok());
    }

    /// A claim runs on the store's own connection: an in-memory store claims its own chunks.
    #[test]
    fn claim_runs_on_the_stores_own_connection() {
        let s = StateStore::open_in_memory().unwrap();
        s.create_chunk_run("run_m", "orders", "h", 1).unwrap();
        s.insert_chunk_tasks("run_m", &[(1, 5)]).unwrap();
        assert_eq!(s.claim_next_chunk_task("run_m").unwrap().unwrap().0, 0);
        assert!(s.claim_next_chunk_task("run_m").unwrap().is_none());
    }

    /// Two worker-held stores on one database interleave claims without handing out a chunk twice.
    #[test]
    fn claim_next_chunk_task_on_two_held_stores_claims_distinct_chunks() {
        let (_dir, s) = store_on_disk();
        s.create_chunk_run("run_w", "orders", "h", 1).unwrap();
        s.insert_chunk_tasks("run_w", &[(1, 5), (6, 10), (11, 15)])
            .unwrap();
        let a = StateStore::open_at_ref(s.state_ref()).unwrap();
        let b = StateStore::open_at_ref(s.state_ref()).unwrap();
        let mut got = vec![
            a.claim_next_chunk_task("run_w").unwrap().unwrap().0,
            b.claim_next_chunk_task("run_w").unwrap().unwrap().0,
            a.claim_next_chunk_task("run_w").unwrap().unwrap().0,
        ];
        got.sort();
        assert_eq!(got, vec![0, 1, 2]);
        assert!(b.claim_next_chunk_task("run_w").unwrap().is_none());
        assert!(a.claim_next_chunk_task("run_w").unwrap().is_none());
    }

    /// A chunk that failed for a DETERMINISTIC reason must not be re-claimed.
    #[test]
    fn a_permanently_failed_chunk_is_not_reclaimed() {
        let (_dir, s) = store_on_disk();
        s.create_chunk_run("run_p", "orders", "h", 4).unwrap();
        s.insert_chunk_tasks("run_p", &[(1, 5)]).unwrap();
        s.claim_next_chunk_task("run_p").unwrap().expect("claim");

        s.fail_chunk_task(
            "run_p",
            0,
            "mysql: statement timeout after 300s (max_execution_time from \
             tuning.statement_timeout_s) — this query exceeded its time budget (ERROR 3024)",
            false,
        )
        .unwrap();

        assert!(
            s.claim_next_chunk_task("run_p").unwrap().is_none(),
            "a chunk that failed on a deterministic error was re-claimed; the next attempt runs \
             the identical query against the identical data and cannot succeed. Retrying it to \
             the attempt cap spends the source's time budget N times over."
        );
    }

    /// #200-4: an explicit `--resume` must un-pin a permanently-failed chunk so the operator's fix is actually retried.
    #[test]
    fn resume_un_pins_a_permanently_failed_chunk() {
        let (_dir, s) = store_on_disk();
        s.create_chunk_run("run_r", "orders", "h", 4).unwrap();
        s.insert_chunk_tasks("run_r", &[(1, 5)]).unwrap();
        s.claim_next_chunk_task("run_r").unwrap().expect("claim");
        s.fail_chunk_task("run_r", 0, "deterministic boom (ERROR 3024)", false)
            .unwrap();
        assert!(
            s.claim_next_chunk_task("run_r").unwrap().is_none(),
            "precondition: a permanently-failed chunk is not re-claimable while pinned"
        );

        let n = s.reset_failed_chunk_tasks_for_resume("run_r").unwrap();
        assert_eq!(n, 1, "exactly the one failed chunk is re-queued");

        let claimed = s
            .claim_next_chunk_task("run_r")
            .unwrap()
            .expect("the un-pinned chunk must be re-claimable after resume");
        assert_eq!(claimed.0, 0, "the same chunk index");
        assert_eq!((claimed.1.as_str(), claimed.2.as_str()), ("1", "5"));
    }

    /// The reset is surgical: a COMPLETED chunk is never re-queued (that would re-do finished work), only `failed` ones are.
    #[test]
    fn resume_reset_leaves_completed_chunks_alone() {
        let (_dir, s) = store_on_disk();
        s.create_chunk_run("run_c", "orders", "h", 4).unwrap();
        s.insert_chunk_tasks("run_c", &[(1, 5), (6, 10)]).unwrap();
        s.claim_next_chunk_task("run_c").unwrap().unwrap();
        s.complete_chunk_task("run_c", 0, 3, Some("part0.csv"))
            .unwrap();
        s.claim_next_chunk_task("run_c").unwrap().unwrap();
        s.fail_chunk_task("run_c", 1, "boom", false).unwrap();

        let n = s.reset_failed_chunk_tasks_for_resume("run_c").unwrap();
        assert_eq!(
            n, 1,
            "only the failed chunk is re-queued, not the completed one"
        );
        let claimed = s.claim_next_chunk_task("run_c").unwrap().expect("claim");
        assert_eq!(claimed.0, 1, "the completed chunk 0 must not be re-queued");
        assert!(
            s.claim_next_chunk_task("run_c").unwrap().is_none(),
            "chunk 0 stays completed — nothing else to claim"
        );
    }

    /// The control: a TRANSIENT failure must still be retried, or the fix above would have turned a retry budget into a one-shot.
    #[test]
    fn a_transiently_failed_chunk_is_still_reclaimed() {
        let (_dir, s) = store_on_disk();
        s.create_chunk_run("run_t", "orders", "h", 4).unwrap();
        s.insert_chunk_tasks("run_t", &[(1, 5)]).unwrap();
        s.claim_next_chunk_task("run_t").unwrap().expect("claim");
        s.fail_chunk_task("run_t", 0, "connection reset by peer", true)
            .unwrap();
        assert!(
            s.claim_next_chunk_task("run_t").unwrap().is_some(),
            "a transient failure must still be retried"
        );
    }

    #[test]
    fn replanned_tasks_follow_the_stored_ones_or_replace_them() {
        let (_dir, s) = store_on_disk();
        s.create_chunk_run("run_a", "orders", "deadbeef", 2)
            .unwrap();
        s.create_chunk_run("run_b", "other", "deadbeef", 2).unwrap();
        s.insert_chunk_tasks("run_a", &[(1, 5), (6, 10)]).unwrap();
        s.insert_chunk_tasks("run_b", &[(1, 5)]).unwrap();
        s.complete_chunk_task("run_a", 0, 3, Some("part0.csv"))
            .unwrap();
        let plan = |run: &str| -> Vec<(i64, String, String, String)> {
            s.list_chunk_tasks_for_run(run)
                .unwrap()
                .into_iter()
                .map(|t| (t.chunk_index, t.start_key, t.end_key, t.status))
                .collect()
        };
        let task =
            |i: i64, lo: &str, hi: &str, status: &str| (i, lo.into(), hi.into(), status.into());
        s.replan_chunk_tasks("run_a", false, &[(11, 15), (16, 17)])
            .unwrap();
        assert_eq!(
            plan("run_a"),
            [
                task(0, "1", "5", "completed"),
                task(1, "6", "10", "pending"),
                task(2, "11", "15", "pending"),
                task(3, "16", "17", "pending"),
            ]
        );
        s.replan_chunk_tasks("run_a", true, &[(1, 20)]).unwrap();
        assert_eq!(plan("run_a"), [task(0, "1", "20", "pending")]);
        assert_eq!(plan("run_b"), [task(0, "1", "5", "pending")], "another run");
    }

    /// A resumed unit extends its plan while its sibling writes the same state file.
    #[test]
    fn a_replan_beside_another_writer_of_the_state_waits_for_it() {
        let (dir, s) = store_on_disk();
        s.create_chunk_run("run_a", "orders", "deadbeef", 2)
            .unwrap();
        s.create_chunk_run("run_b", "other", "deadbeef", 2).unwrap();
        s.insert_chunk_tasks("run_a", &[(1, 5)]).unwrap();
        s.insert_chunk_tasks("run_b", &[(1, 5)]).unwrap();
        let cfg = dir.path().join("rivet.yaml");
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let writer = {
            let stop = stop.clone();
            std::thread::spawn(move || {
                let other = StateStore::open(cfg.to_str().unwrap()).expect("second store");
                let mut n = 0u64;
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    other
                        .fail_chunk_task("run_b", 0, "x", true)
                        .expect("the other writer");
                    n += 1;
                }
                n
            })
        };
        let mut failed = Vec::new();
        for i in 0..1000i64 {
            if let Err(e) = s.replan_chunk_tasks("run_a", false, &[(10 + i, 10 + i)]) {
                failed.push(format!("{i}: {e:#}"));
            }
        }
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        let writes = writer.join().unwrap();
        assert!(
            failed.is_empty(),
            "{} of 1000 replans failed beside {writes} writes: {}",
            failed.len(),
            failed[0]
        );
        assert_eq!(s.count_chunk_tasks_total("run_a").unwrap(), 1001);
    }

    /// A sibling store that holds the write lock 4 ms at a time and takes it again at once must not starve a replan.
    #[test]
    fn a_replan_beside_a_writer_that_never_lets_go_gets_its_turn() {
        let (dir, s) = store_on_disk();
        s.create_chunk_run("run_a", "orders", "deadbeef", 2)
            .unwrap();
        s.create_chunk_run("run_b", "other", "deadbeef", 2).unwrap();
        s.insert_chunk_tasks("run_b", &[(1, 5)]).unwrap();
        let cfg = dir.path().join("rivet.yaml");
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let writer = {
            let stop = stop.clone();
            std::thread::spawn(move || {
                let other = StateStore::open(cfg.to_str().unwrap()).expect("second store");
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    other
                        .transaction(|| {
                            other.fail_chunk_task("run_b", 0, "x", true)?;
                            std::thread::sleep(std::time::Duration::from_millis(4));
                            Ok(())
                        })
                        .expect("the sibling");
                }
            })
        };
        std::thread::sleep(std::time::Duration::from_millis(50));
        let mut slow = Vec::new();
        for i in 0..3i64 {
            let t0 = std::time::Instant::now();
            let r = s.replan_chunk_tasks("run_a", false, &[(10 + i, 10 + i)]);
            if r.is_err() || t0.elapsed() > std::time::Duration::from_secs(2) {
                slow.push(format!("{i}: {r:?} after {:?}", t0.elapsed()));
            }
        }
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        writer.join().unwrap();
        assert!(slow.is_empty(), "starved: {slow:?}");
        assert_eq!(
            s.count_chunk_tasks_total("run_a").unwrap(),
            3,
            "every replan landed"
        );
    }
    /// The same sibling, each of its transactions held past the turn queue's patience (a slow or descheduled writer, the CI load of #660).
    #[test]
    fn a_replan_beside_a_writer_slower_than_the_turn_patience_gets_its_turn() {
        let (dir, s) = store_on_disk();
        s.create_chunk_run("run_a", "orders", "deadbeef", 2)
            .unwrap();
        s.create_chunk_run("run_b", "other", "deadbeef", 2).unwrap();
        s.insert_chunk_tasks("run_b", &[(1, 5)]).unwrap();
        let cfg = dir.path().join("rivet.yaml");
        let hold = super::super::write_turn::PATIENCE * 2;
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let writer = {
            let stop = stop.clone();
            std::thread::spawn(move || {
                let other = StateStore::open(cfg.to_str().unwrap()).expect("second store");
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    other
                        .transaction(|| {
                            other.fail_chunk_task("run_b", 0, "x", true)?;
                            std::thread::sleep(hold);
                            Ok(())
                        })
                        .expect("the sibling");
                }
            })
        };
        std::thread::sleep(hold / 2);
        let mut slow = Vec::new();
        for i in 0..3i64 {
            let t0 = std::time::Instant::now();
            let r = s.replan_chunk_tasks("run_a", false, &[(10 + i, 10 + i)]);
            if r.is_err() || t0.elapsed() > std::time::Duration::from_secs(3) {
                slow.push(format!("{i}: {r:?} after {:?}", t0.elapsed()));
            }
        }
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        writer.join().unwrap();
        assert!(slow.is_empty(), "starved: {slow:?}");
        assert_eq!(s.count_chunk_tasks_total("run_a").unwrap(), 3);
    }

    fn sqlite_path_of(s: &StateStore) -> std::path::PathBuf {
        match &s.state_ref {
            super::super::StateRef::Sqlite(p) => p.clone(),
            super::super::StateRef::Postgres(_) => unreachable!("a SQLite store"),
        }
    }

    fn wait_until(what: &str, mut ready: impl FnMut() -> bool) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !ready() {
            assert!(
                std::time::Instant::now() < deadline,
                "never reached: {what}"
            );
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
    }

    /// A second writer that ran out of patience behind a held lock keeps a place beside the first overdue one.
    #[test]
    fn a_replan_that_runs_out_of_patience_behind_an_overdue_writer_gets_its_turn() {
        use std::sync::mpsc::channel;
        let (dir, s) = store_on_disk();
        s.create_chunk_run("run_a", "orders", "deadbeef", 2)
            .unwrap();
        s.create_chunk_run("run_b", "other", "deadbeef", 2).unwrap();
        s.insert_chunk_tasks("run_b", &[(1, 5)]).unwrap();
        let db = sqlite_path_of(&s);
        let cfg = dir.path().join("rivet.yaml");
        let (held_tx, held_rx) = channel();
        let (release_tx, release_rx) = channel::<()>();
        let holder = {
            let cfg = cfg.clone();
            std::thread::spawn(move || {
                let x = StateStore::open(cfg.to_str().unwrap()).expect("holder store");
                x.transaction(|| {
                    held_tx.send(()).unwrap();
                    let _ = release_rx.recv();
                    Ok(())
                })
                .expect("the holder");
            })
        };
        held_rx.recv().unwrap();
        let cfg_replan = cfg.clone();
        let sibling = std::thread::spawn(move || {
            let w = StateStore::open(cfg.to_str().unwrap()).expect("sibling store");
            w.transaction(|| w.fail_chunk_task("run_b", 0, "x", true))
                .expect("the sibling");
        });
        wait_until("the sibling holds the first overdue place", || {
            super::super::write_turn::counts(&db).1 >= 1
        });
        let replan = std::thread::scope(|sc| {
            let r = sc.spawn(|| {
                let x = StateStore::open(cfg_replan.to_str().unwrap()).expect("replan store");
                x.replan_chunk_tasks("run_a", false, &[(10, 10)])
            });
            let reached = {
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
                loop {
                    if super::super::write_turn::counts(&db).1 >= 2 {
                        break true;
                    }
                    if std::time::Instant::now() >= deadline {
                        break false;
                    }
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
            };
            release_tx.send(()).unwrap();
            (reached, r.join().unwrap())
        });
        sibling.join().unwrap();
        holder.join().unwrap();
        assert!(replan.0, "the second overdue writer got no place");
        assert!(replan.1.is_ok(), "{:?}", replan.1);
        assert_eq!(s.count_chunk_tasks_total("run_a").unwrap(), 1);
    }

    /// A chunk claim takes its turn in the in-process write queue like any other write.
    #[test]
    fn a_chunk_claim_beside_a_writer_that_never_lets_go_gets_its_turn() {
        let (_dir, s) = store_on_disk();
        s.create_chunk_run("run_a", "orders", "deadbeef", 2)
            .unwrap();
        s.insert_chunk_tasks("run_a", &[(1, 5), (6, 10)]).unwrap();
        let db = sqlite_path_of(&s);
        for i in 0..2i64 {
            let before = super::super::write_turn::counts(&db).0;
            let r = s.claim_next_chunk_task("run_a");
            assert!(matches!(&r, Ok(Some((idx, _, _))) if *idx == i), "{r:?}");
            assert_eq!(
                super::super::write_turn::counts(&db).0,
                before + 1,
                "claim {i} asked for no turn"
            );
        }
        assert_eq!(s.claim_next_chunk_task("run_a").unwrap(), None);
    }

    #[test]
    fn chunk_claim_complete_and_finalize() {
        let (_dir, s) = store_on_disk();
        s.create_chunk_run("run_a", "orders", "deadbeef", 2)
            .unwrap();
        s.insert_chunk_tasks("run_a", &[(1, 5), (6, 10)]).unwrap();

        let t0 = s.claim_next_chunk_task("run_a").unwrap().expect("claim 0");
        assert_eq!(t0.0, 0);
        assert_eq!(t0.1, "1");
        assert_eq!(t0.2, "5");

        s.complete_chunk_task("run_a", 0, 3, Some("part0.csv"))
            .unwrap();

        let t1 = s.claim_next_chunk_task("run_a").unwrap().expect("claim 1");
        assert_eq!(t1.0, 1);
        s.complete_chunk_task("run_a", 1, 2, Some("part1.csv"))
            .unwrap();

        assert_eq!(s.count_chunk_tasks_not_completed("run_a").unwrap(), 0);
        s.finalize_chunk_run_completed("run_a").unwrap();
    }

    #[test]
    fn chunk_fail_then_retry_until_max() {
        let (_dir, s) = store_on_disk();
        s.create_chunk_run("run_b", "orders", "ab", 2).unwrap();
        s.insert_chunk_tasks("run_b", &[(1, 2)]).unwrap();

        let t = s.claim_next_chunk_task("run_b").unwrap().unwrap();
        assert_eq!(t.0, 0);
        s.fail_chunk_task("run_b", 0, "boom", true).unwrap();

        let t2 = s.claim_next_chunk_task("run_b").unwrap().unwrap();
        assert_eq!(t2.0, 0);
        s.fail_chunk_task("run_b", 0, "again", true).unwrap();

        assert!(s.claim_next_chunk_task("run_b").unwrap().is_none());
        assert_eq!(s.count_chunk_tasks_not_completed("run_b").unwrap(), 1);
    }

    #[test]
    fn reset_chunk_checkpoint_clears_runs() {
        let (_dir, s) = store_on_disk();
        s.create_chunk_run("r1", "e", "h", 1).unwrap();
        s.insert_chunk_tasks("r1", &[(0, 1)]).unwrap();
        assert_eq!(s.reset_chunk_checkpoint("e", "pg/a").unwrap(), 1);
        assert!(s.find_in_progress_chunk_run("e").unwrap().is_none());
    }

    #[test]
    fn list_in_progress_exports_orders_and_deduplicates() {
        let (_dir, s) = store_on_disk();
        assert!(
            s.list_export_names_with_in_progress_chunk_runs("pg/a")
                .unwrap()
                .is_empty()
        );
        s.create_chunk_run("r_old", "zebra", "h", 1).unwrap();
        s.finalize_chunk_run_completed("r_old").unwrap();
        s.create_chunk_run("r_a", "alpha", "h1", 1).unwrap();
        s.create_chunk_run("r_b", "beta", "h2", 1).unwrap();
        assert_eq!(
            s.list_export_names_with_in_progress_chunk_runs("pg/a")
                .unwrap(),
            vec!["alpha".to_string(), "beta".to_string()]
        );
    }
}

/// One table's SHAPE at the moment a strategy was chosen for it.
#[derive(Debug, Clone)]
pub struct StrategySnapshot {
    pub export_name: String,
    pub source_schema: Option<String>,
    pub source_table: String,
    pub row_estimate: Option<i64>,
    /// Physical size from the catalog — `DATA_LENGTH` on MySQL, `pg_total_ relation_size` on PostgreSQL.
    pub total_bytes: Option<i64>,
    pub avg_row_bytes: Option<i64>,
    pub chosen_mode: String,
    /// `keyset` / `range` / `full` / `incremental`.
    pub strategy_kind: Option<String>,
    pub key_column: Option<String>,
    pub chunk_size: Option<i64>,
    /// The catalog's ORIGINAL row claim when a probe replaced it (None = the snapshot's row_estimate IS the catalog figure).
    pub catalog_rows: Option<i64>,
    /// Rows per key-unit from the stratified sample (None = not probed).
    pub density: Option<f64>,
    /// probed / counted / catalog-exact / catalog-triaged / unverified.
    pub estimate_method: Option<String>,
    pub probe_k: Option<i64>,
    pub probe_w: Option<i64>,
}

impl StateStore {
    /// Append a strategy snapshot.
    pub fn record_strategy_snapshot(&self, s: &StrategySnapshot) -> Result<()> {
        let now = chrono::Utc::now().to_rfc3339();
        let ver = env!("CARGO_PKG_VERSION");
        self.execute(
            "INSERT INTO strategy_snapshot (
                 export_name, source_schema, source_table, row_estimate, total_bytes,
                 avg_row_bytes, chosen_mode, strategy_kind, key_column, chunk_size,
                 rivet_version, captured_at,
                 catalog_rows, density, estimate_method, probe_k, probe_w
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12,
                 ?13, ?14, ?15, ?16, ?17)",
            &[
                s.export_name.as_str().into(),
                s.source_schema.as_deref().into(),
                s.source_table.as_str().into(),
                s.row_estimate.into(),
                s.total_bytes.into(),
                s.avg_row_bytes.into(),
                s.chosen_mode.as_str().into(),
                s.strategy_kind.as_deref().into(),
                s.key_column.as_deref().into(),
                s.chunk_size.into(),
                ver.into(),
                now.into(),
                s.catalog_rows.into(),
                s.density.into(),
                s.estimate_method.as_deref().into(),
                s.probe_k.into(),
                s.probe_w.into(),
            ],
        )?;
        Ok(())
    }
}
