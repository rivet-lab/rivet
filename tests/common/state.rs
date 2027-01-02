//! Questions about rivet's state, answered from whichever backend the run used (see `state_db`).

#![allow(dead_code)]

pub use crate::common::state_db::{Cell, Row, StateAt, StateBackend, StateDb};

/// One `export_metrics` row, read in a single query. Only the columns the
/// live-metrics tests assert on are surfaced; extend as callers need more.
#[derive(Debug)]
pub struct MetricsRow {
    pub run_id: String,
    pub status: String,
    pub total_rows: Option<i64>,
    pub source_type: Option<String>,
    pub destination_type: Option<String>,
    pub rivet_version: Option<String>,
    pub batch_size: Option<i64>,
    pub chunk_size: Option<i64>,
    pub parallel: Option<i64>,
    pub files_committed: Option<i64>,
    pub longest_chunk_ms: Option<i64>,
    pub pg_temp_bytes_delta: Option<i64>,
    pub source_count: Option<i64>,
    pub reconciled: Option<bool>,
    pub validated: Option<bool>,
    pub schema_fingerprint: Option<String>,
    pub quality_passed: Option<bool>,
    pub batch_size_memory_mb: Option<i64>,
    pub skip_reason: Option<String>,
    pub peak_rss_mb: Option<i64>,
    pub retries: Option<i64>,
}

impl StateDb {
    /// `run_id` of the most recent `export_metrics` row for `export`.
    pub fn latest_run_id(&self, export: &str) -> String {
        self.row(
            "SELECT run_id FROM export_metrics WHERE export_name = $1 ORDER BY id DESC LIMIT 1",
            &[export],
        )
        .expect("an export_metrics row must exist after the run")
        .get::<Option<String>>(0)
        .expect("export_metrics.run_id must be set by the run path")
    }

    /// The stored `run_journal.journal_json` for `export`'s newest run (the recorded journal, not `rivet journal`'s subset).
    pub fn latest_journal_json(&self, export: &str) -> String {
        self.row(
            "SELECT journal_json FROM run_journal WHERE export_name = $1 ORDER BY finished_at DESC LIMIT 1",
            &[export],
        )
        .expect("a run_journal row must exist after the run")
        .get(0)
    }

    /// The persisted incremental cursor for `export`, or `None` without an `export_state` row or a cursor in it.
    pub fn cursor_value(&self, export: &str) -> Option<String> {
        self.row(
            "SELECT last_cursor_value FROM export_state WHERE export_name = $1",
            &[export],
        )
        .and_then(|r| r.get(0))
    }

    /// Name the last run of `export` as the one to continue, as a process killed before it cleared its resume point leaves it; returns that run id.
    pub fn put_back_the_resume_point(&self, export: &str) -> String {
        let run_id = self.latest_run_id(export);
        self.execute(
            "UPDATE export_state SET resume_run_id = $1, resume_owner = 'keyset' WHERE export_name = $2",
            &[&run_id, export],
        );
        run_id
    }

    /// The column the persisted cursor belongs to (`export_state.cursor_column`), or `None` without a row or on a pre-v26 row.
    pub fn cursor_column(&self, export: &str) -> Option<String> {
        self.row(
            "SELECT cursor_column FROM export_state WHERE export_name = $1",
            &[export],
        )
        .and_then(|r| r.get(0))
    }

    /// The `load_run.status` of every load into `target_table`, oldest first.
    pub fn load_statuses(&self, target_table: &str) -> Vec<String> {
        self.rows(
            "SELECT status FROM load_run WHERE target_table = $1 ORDER BY finished_at",
            &[target_table],
        )
        .iter()
        .map(|r| r.get(0))
        .collect()
    }

    /// The column names and primary key recorded for `rivet load`, or `None` without a row.
    pub fn load_spec(
        &self,
        export: &str,
        unit: Option<&str>,
    ) -> Option<(Vec<String>, Option<Vec<String>>)> {
        let row = self.row(
            "SELECT columns_json, primary_key_json FROM export_load_spec \
             WHERE export_name = $1 AND unit = $2",
            &[export, unit.unwrap_or("")],
        )?;
        Some(parse_load_spec(row.get(0), row.get(1)))
    }

    /// `(column, rivet_type as recorded)` of the load spec: the TYPE half, what the warehouse DDL is typed from.
    pub fn load_spec_types(&self, export: &str, unit: Option<&str>) -> Vec<(String, String)> {
        let columns: Option<String> = self
            .row(
                "SELECT columns_json FROM export_load_spec WHERE export_name = $1 AND unit = $2",
                &[export, unit.unwrap_or("")],
            )
            .and_then(|r| r.get(0));
        columns
            .map(|c| {
                serde_json::from_str::<Vec<serde_json::Value>>(&c)
                    .expect("columns_json")
                    .iter()
                    .map(|v| {
                        (
                            v["name"].as_str().expect("column name").to_string(),
                            v["rivet_type"].to_string(),
                        )
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    /// The full `export_metrics` row for `run_id`, read in one query.
    pub fn metrics_row(&self, run_id: &str) -> MetricsRow {
        let r = self
            .row(
                "SELECT run_id, status, total_rows, source_type, destination_type, \
                        rivet_version, batch_size, chunk_size, parallel, files_committed, \
                        longest_chunk_ms, pg_temp_bytes_delta, source_count, reconciled, validated, \
                        schema_fingerprint, quality_passed, batch_size_memory_mb, skip_reason, \
                        peak_rss_mb, retries \
                 FROM export_metrics WHERE run_id = $1",
                &[run_id],
            )
            .unwrap_or_else(|| panic!("no export_metrics row for run {run_id}"));
        MetricsRow {
            run_id: r.get(0),
            status: r.get(1),
            total_rows: r.get(2),
            source_type: r.get(3),
            destination_type: r.get(4),
            rivet_version: r.get(5),
            batch_size: r.get(6),
            chunk_size: r.get(7),
            parallel: r.get(8),
            files_committed: r.get(9),
            longest_chunk_ms: r.get(10),
            pg_temp_bytes_delta: r.get(11),
            source_count: r.get(12),
            reconciled: r.get(13),
            validated: r.get(14),
            schema_fingerprint: r.get(15),
            quality_passed: r.get(16),
            batch_size_memory_mb: r.get(17),
            skip_reason: r.get(18),
            peak_rss_mb: r.get(19),
            retries: r.get(20),
        }
    }

    /// `(metric, delta)` rows from `export_harm` for `run_id`, sorted by metric.
    pub fn harm_rows(&self, run_id: &str) -> Vec<(String, i64)> {
        self.rows(
            "SELECT metric, delta FROM export_harm WHERE run_id = $1 ORDER BY metric",
            &[run_id],
        )
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect()
    }

    /// `export_shape` for one export: `(column, max_byte_len)`, sorted.
    pub fn shape_rows(&self, export: &str) -> Vec<(String, i64)> {
        self.rows(
            "SELECT column_name, max_byte_len FROM export_shape \
             WHERE export_name LIKE $1 || '#at %' ORDER BY column_name",
            &[export],
        )
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect()
    }

    /// The recorded status of one run: `running` after a crash, terminal after a finish.
    pub fn run_status_of(&self, run_id: &str) -> Option<String> {
        self.row("SELECT status FROM run_status WHERE run_id = $1", &[run_id])
            .map(|r| r.get(0))
    }

    /// Every export-run `(name, status, duration_ms, total_rows)`, oldest first, unfiltered by status.
    pub fn export_runs(&self) -> Vec<(String, String, i64, i64)> {
        self.rows(
            "SELECT export_name, status, COALESCE(duration_ms, 0), COALESCE(total_rows, 0) \
             FROM export_metrics ORDER BY id",
            &[],
        )
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2), r.get(3)))
        .collect()
    }

    /// `run_id` of `export`'s newest `chunk_run`.
    pub fn chunk_run_id(&self, export: &str) -> Option<String> {
        self.row(
            "SELECT run_id FROM chunk_run WHERE export_name = $1 ORDER BY created_at DESC LIMIT 1",
            &[export],
        )
        .map(|r| r.get(0))
    }

    /// Status of `export`'s newest `chunk_run`.
    pub fn chunk_run_status(&self, export: &str) -> Option<String> {
        self.row(
            "SELECT status FROM chunk_run WHERE export_name = $1 ORDER BY created_at DESC LIMIT 1",
            &[export],
        )
        .map(|r| r.get(0))
    }

    /// Status of chunk `chunk_index` of `run_id`.
    pub fn chunk_task_status(&self, run_id: &str, chunk_index: i64) -> Option<String> {
        self.row(
            &format!(
                "SELECT status FROM chunk_task WHERE run_id = $1 AND chunk_index = {chunk_index}"
            ),
            &[run_id],
        )
        .map(|r| r.get(0))
    }

    /// `(completed, running, pending, failed)` chunk tasks of `run_id`, in one query.
    pub fn chunk_task_status_counts(&self, run_id: &str) -> (i64, i64, i64, i64) {
        let r = self
            .row(
                "SELECT COUNT(*) FILTER (WHERE status = 'completed'), \
                        COUNT(*) FILTER (WHERE status = 'running'), \
                        COUNT(*) FILTER (WHERE status = 'pending'), \
                        COUNT(*) FILTER (WHERE status = 'failed') \
                 FROM chunk_task WHERE run_id = $1",
                &[run_id],
            )
            .expect("an aggregate returns a row");
        (r.get(0), r.get(1), r.get(2), r.get(3))
    }

    /// `export`'s `run_status` statuses, oldest first.
    pub fn run_statuses(&self, export: &str) -> Vec<String> {
        self.rows(
            "SELECT status FROM run_status WHERE export_name = $1 ORDER BY started_at, run_id",
            &[export],
        )
        .iter()
        .map(|r| r.get(0))
        .collect()
    }

    /// How many parts `export`'s manifest (`file_log`) records.
    pub fn manifest_count(&self, export: &str) -> i64 {
        self.row(
            "SELECT COUNT(*) FROM file_log WHERE export_name = $1",
            &[export],
        )
        .expect("an aggregate returns a row")
        .get(0)
    }

    /// The rows `export`'s manifest records across its parts.
    pub fn manifest_total_rows(&self, export: &str) -> i64 {
        self.row(
            "SELECT CAST(COALESCE(SUM(row_count), 0) AS BIGINT) FROM file_log WHERE export_name = $1",
            &[export],
        )
        .expect("an aggregate returns a row")
        .get(0)
    }

    /// How many `export_metrics` rows `export` has.
    pub fn metric_count(&self, export: &str) -> i64 {
        self.row(
            "SELECT COUNT(*) FROM export_metrics WHERE export_name = $1",
            &[export],
        )
        .expect("an aggregate returns a row")
        .get(0)
    }

    /// `total_rows` of `export`'s newest `export_metrics` row.
    pub fn latest_metric_total_rows(&self, export: &str) -> Option<i64> {
        self.row(
            "SELECT total_rows FROM export_metrics WHERE export_name = $1 ORDER BY id DESC LIMIT 1",
            &[export],
        )
        .and_then(|r| r.get(0))
    }

    /// `validated` of `export`'s newest `export_metrics` row (NULL reads `None`).
    pub fn latest_metric_validated(&self, export: &str) -> Option<bool> {
        self.row(
            "SELECT validated FROM export_metrics WHERE export_name = $1 ORDER BY id DESC LIMIT 1",
            &[export],
        )
        .and_then(|r| r.get(0))
    }

    /// The `run_id`s of `export`'s runs still marked `running`, newest first: the liveness signal `gc_orphans` and the load's consumed-set both read.
    pub fn running_run_ids(&self, export: &str) -> Vec<String> {
        self.rows(
            "SELECT run_id FROM run_status WHERE export_name = $1 AND status = 'running' ORDER BY started_at DESC",
            &[export],
        )
        .iter()
        .map(|r| r.get(0))
        .collect()
    }

    /// Make every insert into `chunk_task` fail, so a chunk run whose task list never lands can be graded.
    pub fn install_task_insert_failure(&self) {
        self.fail_writes("fail_task", "insert", "chunk_task", "1 = 1");
    }

    /// Undo [`StateDb::install_task_insert_failure`].
    pub fn remove_task_insert_failure(&self) {
        self.allow_writes("fail_task", "chunk_task");
    }

    /// Make the ledger lose every run a load into the warehouse table `table` consumes: the row that marks it loaded fails.
    pub fn lose_the_ledger_rows_of(&self, table: &str) {
        let when = format!("NEW.target_table LIKE '%.{table}'");
        self.fail_writes(
            &format!("lost_{table}"),
            "insert",
            "loaded_source_run",
            &when,
        );
    }

    /// Undo [`StateDb::lose_the_ledger_rows_of`].
    pub fn keep_the_ledger_rows_of(&self, table: &str) {
        self.allow_writes(&format!("lost_{table}"), "loaded_source_run");
    }

    /// Make the state refuse to clear the resume point of a run.
    pub fn keep_resume_points(&self) {
        let when = "NEW.resume_run_id IS NULL AND OLD.resume_run_id IS NOT NULL";
        self.fail_writes("kept_resume_point", "update", "export_state", when);
    }

    /// Undo [`StateDb::keep_resume_points`].
    pub fn release_resume_points(&self) {
        self.allow_writes("kept_resume_point", "export_state");
    }

    /// Make the state refuse the row every run ends with.
    pub fn refuse_the_end_of_runs(&self) {
        self.fail_writes("lost_end", "insert", "export_metrics", "1 = 1");
    }

    /// Undo [`StateDb::refuse_the_end_of_runs`].
    pub fn take_the_end_of_runs(&self) {
        self.allow_writes("lost_end", "export_metrics");
    }

    /// Make the state refuse every position a CDC stream keeps after its first.
    pub fn refuse_positions(&self) {
        self.fail_writes("lost_position", "update", "cdc_position", "1 = 1");
    }

    /// Undo [`StateDb::refuse_positions`].
    pub fn take_positions(&self) {
        self.allow_writes("lost_position", "cdc_position");
    }

    /// Install the trigger `name`, which fails every `write` (`insert`, `update`) of a row of the state table `table` that `when` holds for.
    fn fail_writes(&self, name: &str, write: &str, table: &str, when: &str) {
        match self.backend() {
            StateBackend::Sqlite => {
                self.execute(
                    &format!(
                        "CREATE TRIGGER {name} BEFORE {write} ON {table} WHEN {when} \
                         BEGIN SELECT RAISE(ABORT, 'injected {table} {write} failure'); END"
                    ),
                    &[],
                );
            }
            StateBackend::Postgres => {
                self.execute(
                    &format!(
                        "CREATE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
                         RAISE EXCEPTION 'injected {table} {write} failure'; END $$"
                    ),
                    &[],
                );
                self.execute(
                    &format!(
                        "CREATE TRIGGER {name} BEFORE {write} ON {table} \
                         FOR EACH ROW WHEN ({when}) EXECUTE FUNCTION {name}()"
                    ),
                    &[],
                );
            }
        }
    }

    /// Remove the trigger `name` of [`StateDb::fail_writes`].
    fn allow_writes(&self, name: &str, table: &str) {
        match self.backend() {
            StateBackend::Sqlite => {
                self.execute(&format!("DROP TRIGGER {name}"), &[]);
            }
            StateBackend::Postgres => {
                self.execute(&format!("DROP TRIGGER {name} ON {table}"), &[]);
                self.execute(&format!("DROP FUNCTION {name}()"), &[]);
            }
        }
    }
}

/// The state schema this tree's rivet writes, read from a SQLite state it creates.
pub fn this_trees_state_schema() -> i64 {
    let dir = tempfile::tempdir().expect("a temp dir");
    let db = dir.path().join(".rivet_state.db");
    drop(rivet::state::StateStore::open_at_path(&db).expect("this tree creates a state"));
    StateDb::open(StateAt::Sqlite(db)).schema_version()
}

/// The Postgres state backend the gate grades (`RIVET_GATE_STATE_URL`), handed to every rivet child as `RIVET_STATE_URL`; `None` is SQLite beside the config.
pub fn state_url_under_test() -> Option<String> {
    std::env::var("RIVET_GATE_STATE_URL")
        .ok()
        .filter(|u| StateBackend::of_url(u) == StateBackend::Postgres)
}

/// The state backend as the DuckDB container reaches it: the stand's published `127.0.0.1:5433` is the `postgres-state` service's own port inside the compose network.
pub fn state_url_in_container(url: &str) -> String {
    url.replace("@127.0.0.1:5433/", "@postgres-state:5432/")
}

/// `INSTALL`, `LOAD` and `ATTACH` of a run's state backend as `alias`: a Postgres URL when the gate grades one, else a SQLite file in the container.
pub fn state_attach_sql(state_db: &str, alias: &str) -> String {
    match StateBackend::of_url(state_db) {
        StateBackend::Postgres => format!(
            "INSTALL postgres; LOAD postgres; ATTACH '{}' AS {alias} (TYPE postgres, READ_ONLY);",
            state_url_in_container(state_db)
        ),
        StateBackend::Sqlite => format!(
            "INSTALL sqlite; LOAD sqlite; ATTACH '{state_db}' AS {alias} (TYPE sqlite, READ_ONLY);"
        ),
    }
}

/// The Postgres state a rivet child spawned with `envs` uses (the last `RIVET_STATE_URL` wins, as in the child's environment), else the backend under test; `None` is SQLite.
pub fn state_url_for(envs: &[(&str, &str)]) -> Option<String> {
    match StateAt::resolve(envs, std::path::Path::new("")) {
        StateAt::Postgres(url) => Some(url),
        StateAt::Sqlite(_) => None,
    }
}

/// Every metrics row `(name, status, duration_ms, total_rows)`, oldest first, of the exports named in `names` and of their `<name>#<n>` split units, from the backend the run used.
pub fn recorded_export_runs(
    cfg: &std::path::Path,
    names: &[&str],
) -> Vec<(String, String, i64, i64)> {
    const SQL: &str = "SELECT export_name, status, duration_ms, total_rows FROM export_metrics \
                       WHERE export_name = $1 OR export_name LIKE $1 || '#%' ORDER BY id";
    let db = StateDb::next_to_config(cfg);
    names
        .iter()
        .flat_map(|name| db.rows(SQL, &[name]))
        .map(|r| (r.get(0), r.get(1), r.get(2), r.get(3)))
        .collect()
}

/// The newest `export_metrics` row of one export: how the run ended and what it recorded.
#[derive(Debug)]
pub struct RunOutcome {
    pub status: String,
    pub retries: i64,
    pub error_class: Option<String>,
    pub error_message: Option<String>,
}

/// The newest `export_metrics` row of `export` (a retried run is one row), from the backend the run used.
pub fn recorded_run_outcome(cfg: &std::path::Path, export: &str) -> Option<RunOutcome> {
    StateDb::next_to_config(cfg)
        .row(
            "SELECT status, COALESCE(retries, 0), error_class, error_message \
             FROM export_metrics WHERE export_name = $1 ORDER BY id DESC LIMIT 1",
            &[export],
        )
        .map(|r| RunOutcome {
            status: r.get(0),
            retries: r.get(1),
            error_class: r.get(2),
            error_message: r.get(3),
        })
}

/// The newest recorded run of `export` failed and its recorded error holds every `cause` (case-insensitive).
pub fn assert_recorded_failure(cfg: &std::path::Path, export: &str, causes: &[&str]) -> RunOutcome {
    let out = recorded_run_outcome(cfg, export)
        .unwrap_or_else(|| panic!("the failed run of '{export}' recorded no export_metrics row"));
    let said = out.error_message.clone().unwrap_or_default().to_lowercase();
    assert!(
        out.status == "failed" && causes.iter().all(|c| said.contains(&c.to_lowercase())),
        "the recorded run must be failed with an error naming {causes:?}; recorded: {out:?}"
    );
    out
}

/// The column names and primary key of one `export_load_spec` row, as stored (JSON text).
fn parse_load_spec(
    columns: Option<String>,
    key: Option<String>,
) -> (Vec<String>, Option<Vec<String>>) {
    let names = columns
        .map(|c| {
            serde_json::from_str::<Vec<serde_json::Value>>(&c)
                .expect("columns_json")
                .iter()
                .map(|v| v["name"].as_str().expect("column name").to_string())
                .collect()
        })
        .unwrap_or_default();
    let key = key.map(|k| serde_json::from_str(&k).expect("primary_key_json"));
    (names, key)
}

/// The load spec `export` recorded (columns, key), from the backend the run used.
pub fn recorded_load_spec(
    cfg: &std::path::Path,
    export: &str,
    unit: Option<&str>,
) -> Option<(Vec<String>, Option<Vec<String>>)> {
    StateDb::next_to_config(cfg).load_spec(export, unit)
}

/// `(cursor_min, cursor_max)` of `export`'s latest successful `export_metrics` row, from the backend the run used.
pub fn recorded_cursor_bounds(
    cfg: &std::path::Path,
    export: &str,
) -> Option<(Option<String>, Option<String>)> {
    StateDb::next_to_config(cfg)
        .row(
            "SELECT cursor_min, cursor_max FROM export_metrics \
             WHERE export_name = $1 AND status = 'success' ORDER BY id DESC LIMIT 1",
            &[export],
        )
        .map(|r| (r.get(0), r.get(1)))
}

/// The primary key recorded for `export`, from the backend the run used.
pub fn recorded_primary_key(cfg: &std::path::Path, export: &str) -> Option<Vec<String>> {
    recorded_load_spec(cfg, export, None).and_then(|(_, key)| key)
}

/// Delete `export`'s `cdc_snapshot` rows under destination `dest` from the backend the run used, as the documented SQL does; returns how many went.
pub fn clear_cdc_snapshot(cfg: &std::path::Path, export: &str, dest: &str) -> u64 {
    StateDb::next_to_config(cfg).execute(
        "DELETE FROM cdc_snapshot WHERE export_name = $1 \
         AND (prefix = '' OR prefix LIKE '%' || $2 || '%')",
        &[export, dest],
    )
}

/// The recorded runs of `giant` took ten times the longest of `next`, so what a schedule predicts does not hang on the machine's speed.
pub fn record_as_dominating(cfg: &std::path::Path, giant: &str, next: &str) {
    const SQL: &str = "UPDATE export_metrics SET duration_ms = 10 * (SELECT MAX(duration_ms) + 1 \
                       FROM export_metrics WHERE export_name = $2) WHERE export_name = $1";
    let stamped = StateDb::next_to_config(cfg).execute(SQL, &[giant, next]);
    assert!(stamped > 0, "the priming run recorded no row of '{giant}'");
}

/// Record every run of `export` as still `running`, in the backend the run used; returns how many rows changed.
pub fn stamp_runs_running(cfg: &std::path::Path, export: &str) -> u64 {
    StateDb::next_to_config(cfg).execute(
        "UPDATE run_status SET status = 'running', finished_at = NULL WHERE export_name = $1",
        &[export],
    )
}

/// Record every run of `export` as written by a release that did not stop on a lost lease, in the backend the run used; returns how many rows changed.
pub fn stamp_runs_without_the_lease_stop_mark(cfg: &std::path::Path, export: &str) -> u64 {
    StateDb::next_to_config(cfg).execute(
        "UPDATE run_status SET stops_on_lost_lease = NULL WHERE export_name = $1",
        &[export],
    )
}

/// `export`'s `run_status` statuses (oldest first) and its stored cursor, from the backend the run used.
pub fn run_statuses_and_cursor(
    cfg: &std::path::Path,
    export: &str,
) -> (Vec<String>, Option<String>) {
    let db = StateDb::next_to_config(cfg);
    (db.run_statuses(export), db.cursor_value(export))
}

/// File-log rows the state holds for `export`, from the backend the run used.
pub fn file_log_rows(cfg: &std::path::Path, export: &str) -> i64 {
    StateDb::next_to_config(cfg).manifest_count(export)
}

/// `load_run.status` for `target_table`, oldest first, from the backend the run used.
pub fn ledger_load_statuses(cfg: &std::path::Path, target_table: &str) -> Vec<String> {
    StateDb::next_to_config(cfg).load_statuses(target_table)
}

/// `(status, rows_loaded)` of every load whose target table is `table` (bare or qualified, any case; a table at an address by the name it is loaded under), oldest first, from the backend the run used.
pub fn ledger_loads(cfg: &std::path::Path, table: &str) -> Vec<(String, i64)> {
    StateDb::next_to_config(cfg)
        .rows(
            "SELECT CASE WHEN target_table LIKE '%://%' THEN export_name ELSE target_table END, \
             status, rows_loaded FROM load_run ORDER BY finished_at",
            &[],
        )
        .iter()
        .map(|r| (r.get::<String>(0), r.get::<String>(1), r.get::<i64>(2)))
        .filter(|(target, _, _)| {
            target
                .rsplit('.')
                .next()
                .is_some_and(|leaf| leaf.eq_ignore_ascii_case(table))
        })
        .map(|(_, status, rows)| (status, rows))
        .collect()
}

const STATE_ADMIN: &str = "host=127.0.0.1 port=5433 user=rivet password=rivet dbname=postgres";

/// A fresh database on the state server, dropped (with anything it holds) when the guard goes.
pub struct ScratchStateDb {
    pub name: String,
}

impl ScratchStateDb {
    /// Create `<tag>_<unique>` on the state server.
    pub fn new(tag: &str) -> Self {
        let name = crate::common::unique_name(tag);
        let mut c = postgres::Client::connect(STATE_ADMIN, postgres::NoTls).expect("state server");
        c.batch_execute(&format!("CREATE DATABASE {name}")).unwrap();
        Self { name }
    }
    /// A `RIVET_STATE_URL` for it.
    pub fn url(&self) -> String {
        format!("postgresql://rivet:rivet@127.0.0.1:5433/{}", self.name)
    }
    /// A direct client on it.
    pub fn client(&self) -> postgres::Client {
        postgres::Client::connect(&self.url(), postgres::NoTls).expect("scratch state DB")
    }
    /// Fail every write as the server fails it on a full disk (SQLSTATE 53100).
    pub fn fill_up(&self) {
        self.answer_writes(
            "RAISE EXCEPTION 'could not extend file: No space left on device' \
             USING ERRCODE = '53100'",
        );
    }

    /// Undo [`ScratchStateDb::fill_up`].
    pub fn free_up(&self) {
        self.answer_writes("RETURN NULL");
    }

    /// Run the PL/pgSQL statement `answer` before every write of any state table.
    fn answer_writes(&self, answer: &str) {
        self.client()
            .batch_execute(&format!(
                "CREATE OR REPLACE FUNCTION state_disk() RETURNS trigger LANGUAGE plpgsql AS $$ \
                 BEGIN {answer}; END $$; \
                 DO $$ DECLARE t text; BEGIN \
                 FOR t IN SELECT tablename FROM pg_tables WHERE schemaname = 'public' LOOP \
                 EXECUTE format('CREATE OR REPLACE TRIGGER state_disk BEFORE INSERT OR UPDATE \
                 ON %I FOR EACH STATEMENT EXECUTE FUNCTION state_disk()', t); END LOOP; END $$"
            ))
            .expect("change what the state's disk answers");
    }

    /// Close it to new connections and end the sessions it has.
    pub fn cut_off(&self) {
        let mut c = postgres::Client::connect(STATE_ADMIN, postgres::NoTls).expect("state server");
        c.batch_execute(&format!(
            "ALTER DATABASE {} ALLOW_CONNECTIONS false",
            self.name
        ))
        .expect("close the scratch state DB");
        let ended = c
            .query(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1",
                &[&self.name],
            )
            .expect("end its sessions");
        assert!(
            !ended.is_empty(),
            "sabotage: no session on the state database {} to end",
            self.name
        );
    }
    /// Open it to connections again.
    pub fn let_in(&self) {
        let mut c = postgres::Client::connect(STATE_ADMIN, postgres::NoTls).expect("state server");
        c.batch_execute(&format!(
            "ALTER DATABASE {} ALLOW_CONNECTIONS true",
            self.name
        ))
        .expect("open the scratch state DB");
    }
}

/// A schema of its own on the state server's `postgres` database, dropped on drop: a PostgreSQL
/// state that holds nothing, reached through `search_path`, without creating a database.
pub struct ScratchStateSchema {
    pub name: String,
}

impl ScratchStateSchema {
    /// Create `<tag>_<unique>` on the state server.
    pub fn new(tag: &str) -> Self {
        let name = crate::common::unique_name(tag);
        let mut c = postgres::Client::connect(STATE_ADMIN, postgres::NoTls).expect("state server");
        c.batch_execute(&format!("CREATE SCHEMA {name}")).unwrap();
        Self { name }
    }
    /// A `RIVET_STATE_URL` whose tables live in this schema.
    pub fn url(&self) -> String {
        format!(
            "postgresql://rivet:rivet@127.0.0.1:5433/postgres?options=-csearch_path%3D{}",
            self.name
        )
    }
    /// End, once, the session that records a load as successful, under that write; the server takes the next session at once.
    pub fn end_the_session_that_closes_a_load(&self) {
        self.client()
            .batch_execute(
                "CREATE SEQUENCE closed_loads; \
                 CREATE OR REPLACE FUNCTION closes_a_load() RETURNS trigger LANGUAGE plpgsql AS $$ \
                 BEGIN IF nextval('closed_loads') = 1 THEN \
                 PERFORM pg_terminate_backend(pg_backend_pid()); END IF; RETURN NEW; END $$; \
                 CREATE OR REPLACE TRIGGER closes_a_load BEFORE UPDATE ON load_run FOR EACH ROW \
                 WHEN (NEW.status = 'success') EXECUTE FUNCTION closes_a_load()",
            )
            .expect("arm the end of the session");
    }

    /// How often a load was recorded as successful since [`ScratchStateSchema::end_the_session_that_closes_a_load`].
    pub fn loads_closed(&self) -> i64 {
        self.client()
            .query_one("SELECT last_value FROM closed_loads WHERE is_called", &[])
            .expect("a load reached its closing record")
            .get(0)
    }

    /// A direct client on it.
    pub fn client(&self) -> postgres::Client {
        let mut c = postgres::Client::connect(STATE_ADMIN, postgres::NoTls).expect("state server");
        c.batch_execute(&format!("SET search_path = {}", self.name))
            .unwrap();
        c
    }
}

impl Drop for ScratchStateSchema {
    fn drop(&mut self) {
        if let Ok(mut c) = postgres::Client::connect(STATE_ADMIN, postgres::NoTls) {
            let _ = c.batch_execute(&format!("DROP SCHEMA IF EXISTS {} CASCADE", self.name));
        }
    }
}

impl Drop for ScratchStateDb {
    fn drop(&mut self) {
        if let Ok(mut c) = postgres::Client::connect(STATE_ADMIN, postgres::NoTls) {
            let _ = c.batch_execute(&format!(
                "DROP DATABASE IF EXISTS {} WITH (FORCE)",
                self.name
            ));
        }
    }
}
