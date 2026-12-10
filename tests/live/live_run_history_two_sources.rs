//! Two sources reading ONE export name into ONE state store: every reader of the run history answers for its own source.
//! A and B each deliver; what `rivet metrics`, `state files`, `journal`, `validate` and `check` say about A rests on A's runs only.
//!
//! Oracles: the rows A delivered (DuckDB over A's destination), the parts on A's disk, and the state DB re-read by the test.

use crate::common::*;

const A_ROWS: i64 = 10;
const B_ROWS: i64 = 60;

/// Source A and source B delivered one export name into one state store, B last.
struct Pair {
    a: Rig,
    cfg: std::path::PathBuf,
    export: String,
    a_host: std::path::PathBuf,
    ledger: Ledger,
    _other: SecondDatabase,
    _table: Box<dyn std::any::Any>,
}

impl Pair {
    /// `rivet <args>` over A's config, stdout and stderr joined.
    fn said(&self, args: &[&str]) -> (Option<i32>, String) {
        let url = self.ledger.url();
        let out = self.a.cli_env(args, &[("RIVET_STATE_URL", url.as_str())]);
        let said = format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        (out.status.code(), said)
    }

    /// The stdout of `rivet <args>` over A's config.
    fn printed(&self, args: &[&str]) -> (Option<i32>, String) {
        let url = self.ledger.url();
        let out = self.a.cli_env(args, &[("RIVET_STATE_URL", url.as_str())]);
        (
            out.status.code(),
            String::from_utf8_lossy(&out.stdout).into_owned(),
        )
    }

    /// The run id of B's run, the newest of the export.
    fn b_run_id(&self) -> String {
        self.ledger.text(
            &self.cfg,
            &format!(
                "SELECT run_id FROM run_status WHERE export_name = '{}' ORDER BY started_at DESC LIMIT 1",
                self.export
            ),
        )
    }

    /// The `*.parquet` parts under A's destination.
    fn a_parts(&self) -> Vec<String> {
        fn walk(dir: &std::path::Path, out: &mut Vec<String>) {
            for e in std::fs::read_dir(dir).into_iter().flatten().flatten() {
                let p = e.path();
                match p.is_dir() {
                    true => walk(&p, out),
                    false => {
                        if p.extension().is_some_and(|x| x == "parquet") {
                            out.push(p.file_name().unwrap().to_string_lossy().into_owned());
                        }
                    }
                }
            }
        }
        let mut out = Vec::new();
        walk(&self.a_host, &mut out);
        out.sort();
        out
    }
}

/// A (when `a_delivers`) delivered `A_ROWS`, then B (same export name, another database) delivered `B_ROWS`, into destinations of their own or one shared.
fn pair(engine: SqlEngine, ledger: Ledger, shared_destination: bool, a_delivers: bool) -> Pair {
    engine.alive();
    let other = engine.second_database("run_hist");
    let (table, guard) = engine.range_table("run_hist");
    engine.insert(&table, 1..=A_ROWS, 180, Some(10));
    other.table_with(&table, 1..=B_ROWS);
    let (a_host, a_container) = live_shared_workdir(&format!("run_hist_a_{table}"));
    let (b_host, _) = live_shared_workdir(&format!("run_hist_b_{table}"));
    let a_url = engine.url().to_string();
    let a = engine
        .staged(engine.rig(&table), "full", &[])
        .source_url(&a_url)
        .dest_path(a_host.clone());
    let url = ledger.url();
    let envs = [("RIVET_STATE_URL", url.as_str())];
    if a_delivers {
        let first = a.run_args_env(&[], &envs);
        assert!(
            first.status.success(),
            "A's run must deliver:\n{}",
            String::from_utf8_lossy(&first.stderr)
        );
        duckdb_assert_complete(
            &a_container,
            if engine.folds_upper() { "ID" } else { "id" },
            A_ROWS,
            "A after its own run",
        );
    }
    let b = a.source_url(&other.url()).dest_path(if shared_destination {
        a_host.clone()
    } else {
        b_host
    });
    let second = b.run_args_env(&[], &envs);
    assert!(
        second.status.success(),
        "B's run must deliver:\n{}",
        String::from_utf8_lossy(&second.stderr)
    );
    let a = b.source_url(&a_url).dest_path(a_host.clone());
    let cfg = a.config_path();
    let export = a.export_name().to_string();
    let sources = ledger.count(
        &cfg,
        &format!("SELECT COUNT(DISTINCT source) FROM run_status WHERE export_name = '{export}'"),
    );
    assert_eq!(
        sources,
        if a_delivers { 2 } else { 1 },
        "fixture: the state holds the runs of the sources that delivered"
    );
    Pair {
        a,
        cfg,
        export,
        a_host,
        ledger,
        _other: other,
        _table: guard,
    }
}

/// The JSON array a command printed, found between the first `[` and the last `]` of its output.
fn json_array(said: &str) -> Vec<serde_json::Value> {
    let (Some(open), Some(close)) = (said.find('['), said.rfind(']')) else {
        panic!("no JSON array in:\n{said}");
    };
    serde_json::from_str(&said[open..=close]).expect("JSON array")
}

/// `rivet metrics` over A's config shows A's runs, never B's.
fn metrics_show_only_this_sources_runs(engine: SqlEngine, ledger: Ledger) {
    let p = pair(engine, ledger, false, true);
    let (code, said) = p.printed(&["metrics", "--json"]);
    let shown: Vec<i64> = json_array(&said)
        .iter()
        .filter_map(|r| r["total_rows"].as_i64())
        .collect();
    assert!(
        code == Some(0) && !shown.is_empty() && shown.iter().all(|&n| n == A_ROWS),
        "`rivet metrics` over A's config shows A's runs only ({A_ROWS} rows each), got rows {shown:?} (exit {code:?}):\n{said}"
    );
}

/// `rivet state files` over A's config lists the parts on A's disk and no other source's.
fn state_files_list_only_this_sources_parts(engine: SqlEngine, ledger: Ledger) {
    let p = pair(engine, ledger, false, true);
    let (_, said) = p.printed(&["state", "files", "--json"]);
    let mut listed: Vec<String> = json_array(&said)
        .iter()
        .filter_map(|r| r["file_name"].as_str().map(str::to_string))
        .collect();
    listed.sort();
    assert_eq!(
        listed,
        p.a_parts(),
        "`rivet state files` over A's config lists the parts on A's disk and no other source's:\n{said}"
    );
}

/// `rivet journal` over A's config names A's runs, never B's.
fn journal_names_only_this_sources_runs(engine: SqlEngine, ledger: Ledger) {
    let p = pair(engine, ledger, false, true);
    let b_run = p.b_run_id();
    assert!(!b_run.is_empty(), "fixture: B's run is on the ledger");
    let (_, said) = p.said(&["journal", "--export", &p.export, "--last", "20"]);
    assert!(
        !said.contains(&b_run),
        "`rivet journal` over A's config names B's run {b_run}:\n{said}"
    );
}

/// `rivet check` over A's config, whose source A never read, takes its row count from the catalog and not from B's run at the shared destination.
fn check_overlays_only_this_sources_measured_rows(engine: SqlEngine, ledger: Ledger) {
    let p = pair(engine, ledger, true, false);
    let (code, said) = p.printed(&["check", "--export", &p.export, "--json"]);
    assert!(
        code == Some(0) && !said.contains("measured"),
        "`rivet check` over A's config reports a row count measured by B's run (exit {code:?}):\n{said}"
    );
}

macro_rules! history_cells {
    ($($name:ident => $body:ident,)*) => {$(
        #[test]
        #[ignore = "live: requires docker compose postgres"]
        fn $name() {
            $body(SqlEngine::Pg, Ledger::Sqlite);
        }
    )*};
}

history_cells! {
    metrics_show_only_this_sources_runs_postgres_sqlite_state => metrics_show_only_this_sources_runs,
    state_files_list_only_this_sources_parts_postgres_sqlite_state => state_files_list_only_this_sources_parts,
    journal_names_only_this_sources_runs_postgres_sqlite_state => journal_names_only_this_sources_runs,
    check_overlays_only_this_sources_measured_rows_postgres_sqlite_state => check_overlays_only_this_sources_measured_rows,
}

/// Another source delivered under A's export name into the shared state store; A's first CDC run is then refused after its anchor.
fn a_first_cdc_run_refused_beside_another_sources_delivery_releases_its_anchor_postgres(
    ledger: Ledger,
) {
    let slot = unique_name("rh_slot");
    let _guard = Slot::new(slot.clone());
    let table = unique_name("rh_cdc");
    let _table = PgTable::adopt_on(POSTGRES_CDC_URL, table.clone());
    let mut cdc =
        postgres::Client::connect(POSTGRES_CDC_URL, postgres::NoTls).expect("connect postgres-cdc");
    cdc.batch_execute(&format!(
        "CREATE TABLE {table} (id BIGINT PRIMARY KEY, ts TIMESTAMP); \
         INSERT INTO {table} SELECT g, TIMESTAMP '2024-01-01' + g * INTERVAL '1 second' FROM generate_series(1, 5) g"
    ))
    .expect("create and seed the cdc table");

    let (other_table, _other_guard) = SqlEngine::Pg.range_table("rh_other");
    SqlEngine::Pg.insert(&other_table, 1..=B_ROWS, 180, Some(10));
    let url = ledger.url();
    let envs = [("RIVET_STATE_URL", url.as_str())];
    let b = SqlEngine::Pg
        .staged(SqlEngine::Pg.rig(&other_table), "full", &[])
        .export_named(&table);
    let delivered = b.run_args_env(&[], &envs);
    assert!(
        delivered.status.success(),
        "B's run must deliver:\n{}",
        String::from_utf8_lossy(&delivered.stderr)
    );

    let a = Rig::pg_cdc(&table, &slot)
        .cdc("initial: snapshot")
        .export_line("columns: {ts: timestamp_ns}")
        .a_failed_run_may_leave(
            &[Leftover::ObservedSchema, Leftover::ChunkCheckpoint],
            "the baseline leg stores the schema its first batch resolved; the cell grades below that the release removed the captured_tables record",
        );
    let refused = a.run_args_env(&[], &envs);
    let said = String::from_utf8_lossy(&refused.stderr).into_owned();
    assert!(
        refused.status.code() == Some(1) && said.contains("RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH"),
        "fixture: A's first run is refused after its anchor, got {:?}:\n{said}",
        refused.status.code()
    );
    let slots: i64 = cdc
        .query_one(
            "SELECT COUNT(*) FROM pg_replication_slots WHERE slot_name = $1",
            &[&slot],
        )
        .expect("pg_replication_slots")
        .get(0);
    assert_eq!(
        slots, 0,
        "A's first CDC run was refused after its anchor and left its replication slot because another source delivered under the same export name"
    );
    let recorded = ledger.count(
        &a.config_path(),
        &format!(
            "SELECT COUNT(*) FROM export_state WHERE export_name = '{table}' AND stream IS NOT NULL"
        ),
    );
    assert_eq!(
        recorded, 0,
        "A's first CDC run was refused after its anchor and left its captured_tables record because another source delivered under the same export name"
    );
}

#[test]
#[ignore = "live: requires docker compose --profile cdc postgres-cdc"]
fn a_first_cdc_run_refused_beside_another_sources_delivery_releases_its_anchor_postgres_state_postgres()
 {
    a_first_cdc_run_refused_beside_another_sources_delivery_releases_its_anchor_postgres(
        Ledger::Postgres(ScratchStateDb::new("run_hist")),
    );
}
