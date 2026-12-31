//! `on_schema_drift` on a CDC export: a column retyped between two runs must be
//! refused under `fail` before a single change is acknowledged, and captured in
//! full once the operator switches to `warn`. MongoDB is out of scope: its CDC
//! schema is the fixed document blob, so a field's type cannot drift a column.

use crate::common::need::*;
use crate::common::*;
use crate::live_cdc_column_grants::GrantUser;
use crate::live_clickhouse_load::{
    BUCKET, Db, MINIO_ENV, PASSWORD_ENV, S3_BUCKET, ch, into_clickhouse, load, load_line, on_s3,
};
use mysql::prelude::Queryable as _;
use rivet::config::SourceType;

const DRIFT_FAIL: &str = "on_schema_drift: fail";
const DRIFT_WARN: &str = "on_schema_drift: warn";

/// DuckDB over the declared parts: both deferred changes, as inserts, with their values.
fn duckdb_assert_deferred_changes_landed(out: &std::path::Path, second_v: i64) {
    assert_eq!(
        duckdb_declared_dir_id_set(out),
        [1, 2].into_iter().collect(),
        "both changes deferred by the refusal must be captured once drift is accepted"
    );
    assert_eq!(
        duckdb_declared_dir_scalar(out, "count(*) FILTER (WHERE __op = 'insert')"),
        2,
        "each deferred change lands exactly once, as an insert"
    );
    assert_eq!(
        duckdb_declared_dir_scalar(out, "sum(v)"),
        10 + second_v,
        "the deferred values must land intact through the widened type"
    );
}

/// The refusal names the export and the retyped column, and says how to accept it.
fn assert_drift_refusal(said: &str, export: &str) {
    assert!(
        said.contains(&format!("schema drift detected for export '{export}'")),
        "the run must name schema drift on its export:\n{said}"
    );
    assert!(
        said.contains("type changed: v"),
        "the refusal must name the retyped column `v`:\n{said}"
    );
    assert!(
        said.contains("set `on_schema_drift: warn` to accept"),
        "the refusal must name the knob that accepts the change:\n{said}"
    );
}

#[test]
#[ignore = "live: requires docker compose mysql-cdc (binlog ROW)"]
fn mysql_cdc_retyped_column_refuses_under_fail_and_defers_not_drops() {
    let (mysql_cdc, _duckdb) = needs::<(MysqlCdc, DuckDb)>();
    let tbl = unique_name("cdc_drift_my");
    let mut c = mysql::Pool::new(mysql_cdc.url().as_str())
        .and_then(|p| p.get_conn())
        .expect("connect mysql-cdc");
    c.query_drop(format!("DROP TABLE IF EXISTS {tbl}")).unwrap();
    c.query_drop(format!("CREATE TABLE {tbl} (id INT PRIMARY KEY, v INT)"))
        .unwrap();
    let _guard = MysqlCdcTable(tbl.clone());

    let mut rig = Rig::mysql_cdc(&tbl).export_line(DRIFT_FAIL);
    rig.run_ok(); // anchors the stream and records the schema baseline

    c.query_drop(format!("INSERT INTO {tbl} VALUES (1, 10)"))
        .unwrap();
    c.query_drop(format!("ALTER TABLE {tbl} MODIFY v BIGINT"))
        .unwrap();
    c.query_drop(format!("INSERT INTO {tbl} VALUES (2, 30000000000)"))
        .unwrap();

    let ckpt_before = std::fs::read(rig.checkpoint()).ok();
    assert_drift_refusal(&rig.run_expect_fail(), rig.export_name());
    assert_eq!(
        std::fs::read(rig.checkpoint()).ok(),
        ckpt_before,
        "a refused run must not advance the checkpoint past changes it never wrote"
    );

    rig.replace_export_line("on_schema_drift", DRIFT_WARN);
    rig.run_ok();
    duckdb_assert_deferred_changes_landed(&rig.out_dir(), 30000000000);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_cdc_retyped_column_refuses_under_fail_and_defers_not_drops() {
    let (postgres_cdc, _duckdb) = needs::<(PostgresCdc, DuckDb)>();
    use postgres::NoTls;
    let tbl = unique_name("cdc_drift_pg");
    let slot = unique_name("rivet_drift_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id INT PRIMARY KEY, v INT)"
    ))
    .unwrap();
    let _tbl = PgTable::adopt_on(&postgres_cdc.url(), tbl.clone());

    let mut rig = Rig::pg_cdc(&tbl, &slot).export_line(DRIFT_FAIL);
    rig.run_ok(); // creates the slot and records the schema baseline

    c.batch_execute(&format!(
        "INSERT INTO {tbl} VALUES (1, 10); ALTER TABLE {tbl} ALTER COLUMN v TYPE BIGINT; \
         INSERT INTO {tbl} VALUES (2, 30000000000)"
    ))
    .unwrap();

    let flushed = |c: &mut postgres::Client| -> Option<String> {
        c.query_one(
            "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1",
            &[&slot],
        )
        .unwrap()
        .get(0)
    };
    let before = flushed(&mut c);
    assert_drift_refusal(&rig.run_expect_fail(), rig.export_name());
    assert_eq!(
        flushed(&mut c),
        before,
        "a refused run must not advance the slot past changes it never wrote"
    );

    rig.replace_export_line("on_schema_drift", DRIFT_WARN);
    rig.run_ok();
    duckdb_assert_deferred_changes_landed(&rig.out_dir(), 30000000000);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mssql_cdc_retyped_column_refuses_under_fail_and_defers_not_drops() {
    let (_mssql_cdc, _duckdb) = needs::<(InTurn<MssqlCdc>, DuckDb)>();
    let table = unique_name("cdc_drift_ms");
    let ci = format!("dbo_{table}");
    mssql_cdc_drop_table(&format!("dbo.{table}"));
    mssql_cdc_exec(&format!(
        "CREATE TABLE dbo.{table}(id INT PRIMARY KEY, v INT)"
    ));
    enable_cdc(&table, &ci);
    let _guard = MssqlCdcTable {
        table: table.clone(),
        ci: ci.clone(),
    };

    let mut rig = Rig::mssql_cdc(&table, &ci).export_line(DRIFT_FAIL);
    rig.run_ok(); // pins the anchor and records the schema baseline

    mssql_cdc_exec(&format!("INSERT INTO dbo.{table} VALUES (1, 10)"));
    mssql_cdc_exec(&format!("ALTER TABLE dbo.{table} ALTER COLUMN v BIGINT"));
    // The capture instance keeps `v` as INT, so the value must fit the old type.
    mssql_cdc_exec(&format!("INSERT INTO dbo.{table} VALUES (2, 20)"));
    wait_for_capture(&ci, 2);

    let ckpt_before = std::fs::read(rig.checkpoint()).ok();
    assert_drift_refusal(&rig.run_expect_fail(), rig.export_name());
    assert_eq!(
        std::fs::read(rig.checkpoint()).ok(),
        ckpt_before,
        "a refused run must not advance the checkpoint past changes it never wrote"
    );

    rig.replace_export_line("on_schema_drift", DRIFT_WARN);
    rig.run_ok();
    duckdb_assert_deferred_changes_landed(&rig.out_dir(), 20);
}

/// The `load:` line of an export into ClickHouse keyed by `column`.
fn keyed_by(column: &str) -> String {
    format!(
        "load: {{ target: clickhouse, url: \"{CLICKHOUSE_HTTP_URL}\", database: d, user: u, \
         password_env: {PASSWORD_ENV}, pk: [{column}] }}"
    )
}

/// Whether the stored baseline of the rig's export records `v` with the given Arrow type.
fn stored_v_is(rig: &Rig, arrow: &str) -> bool {
    rig.state_count(&format!(
        "SELECT COUNT(*) FROM export_schema WHERE export_name LIKE '{{export}}#streamed %' \
         AND columns_json LIKE '%{{\"name\":\"v\",\"type\":\"{arrow}\"%'"
    )) > 0
}

/// A CDC run that drifted under the default policy and is then refused after the drift check leaves the stored baseline as it found it; the retry that ends clean moves it.
fn a_refused_cdc_run_leaves_the_stored_baseline_as_it_found_it(rig: Rig, retype: &dyn Fn()) {
    let mut rig = rig.top_line(&keyed_by("id"));
    rig.run_ok();
    assert!(stored_v_is(&rig, "Int32"));
    retype();
    rig.replace_top_line("load:", &keyed_by("nope"));
    let refused = rig.run_expect_fail();
    assert!(
        refused.contains("RIVET_LOAD_KEY_COLUMN_INVALID"),
        "the run must be refused after the drift check, got:\n{refused}"
    );
    assert!(
        stored_v_is(&rig, "Int32") && !stored_v_is(&rig, "Int64"),
        "a refused run must not store the schema it observed"
    );
    rig.replace_top_line("load:", &keyed_by("id"));
    rig.run_ok();
    assert!(
        stored_v_is(&rig, "Int64"),
        "the run that ended clean stores the schema it observed"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_cdc_a_refused_run_leaves_the_stored_baseline_as_it_found_it() {
    let postgres_cdc = needs::<PostgresCdc>();
    use postgres::NoTls;
    let tbl = unique_name("cdc_keep_pg");
    let slot = unique_name("rivet_keep_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id INT PRIMARY KEY, v INT)"
    ))
    .unwrap();
    let _tbl = PgTable::adopt_on(&postgres_cdc.url(), tbl.clone());
    let c = std::cell::RefCell::new(c);
    a_refused_cdc_run_leaves_the_stored_baseline_as_it_found_it(Rig::pg_cdc(&tbl, &slot), &|| {
        c.borrow_mut()
            .batch_execute(&format!(
                "INSERT INTO {tbl} VALUES (1, 10); ALTER TABLE {tbl} ALTER COLUMN v TYPE BIGINT; \
                 INSERT INTO {tbl} VALUES (2, 30000000000)"
            ))
            .unwrap();
    });
}

#[test]
#[ignore = "live: requires docker compose mysql-cdc (binlog ROW)"]
fn mysql_cdc_a_refused_run_leaves_the_stored_baseline_as_it_found_it() {
    let mysql_cdc = needs::<MysqlCdc>();
    let tbl = unique_name("cdc_keep_my");
    let mut c = mysql::Pool::new(mysql_cdc.url().as_str())
        .and_then(|p| p.get_conn())
        .expect("connect mysql-cdc");
    c.query_drop(format!("DROP TABLE IF EXISTS {tbl}")).unwrap();
    c.query_drop(format!("CREATE TABLE {tbl} (id INT PRIMARY KEY, v INT)"))
        .unwrap();
    let _guard = MysqlCdcTable(tbl.clone());
    let c = std::cell::RefCell::new(c);
    a_refused_cdc_run_leaves_the_stored_baseline_as_it_found_it(Rig::mysql_cdc(&tbl), &|| {
        let mut c = c.borrow_mut();
        c.query_drop(format!("INSERT INTO {tbl} VALUES (1, 10)"))
            .unwrap();
        c.query_drop(format!("ALTER TABLE {tbl} MODIFY v BIGINT"))
            .unwrap();
        c.query_drop(format!("INSERT INTO {tbl} VALUES (2, 30000000000)"))
            .unwrap();
    });
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mssql_cdc_a_refused_run_leaves_the_stored_baseline_as_it_found_it() {
    let _mssql_cdc = needs::<InTurn<MssqlCdc>>();
    let table = unique_name("cdc_keep_ms");
    let ci = format!("dbo_{table}");
    mssql_cdc_drop_table(&format!("dbo.{table}"));
    mssql_cdc_exec(&format!(
        "CREATE TABLE dbo.{table}(id INT PRIMARY KEY, v INT)"
    ));
    enable_cdc(&table, &ci);
    let _guard = MssqlCdcTable {
        table: table.clone(),
        ci: ci.clone(),
    };
    a_refused_cdc_run_leaves_the_stored_baseline_as_it_found_it(
        Rig::mssql_cdc(&table, &ci),
        &|| {
            mssql_cdc_exec(&format!("INSERT INTO dbo.{table} VALUES (1, 10)"));
            mssql_cdc_exec(&format!("ALTER TABLE dbo.{table} ALTER COLUMN v BIGINT"));
            mssql_cdc_exec(&format!("INSERT INTO dbo.{table} VALUES (2, 20)"));
            wait_for_capture(&ci, 2);
        },
    );
}

/// Accept one HTTP POST on a loopback port; its body arrives on the channel.
pub(crate) fn one_shot_webhook() -> (String, std::sync::mpsc::Receiver<String>) {
    use std::io::{Read as _, Write as _};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/hook", listener.local_addr().unwrap());
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let Ok((mut s, _)) = listener.accept() else {
            return;
        };
        s.set_read_timeout(Some(std::time::Duration::from_secs(2)))
            .unwrap();
        let mut buf = Vec::new();
        let mut chunk = [0u8; 4096];
        while let Ok(n) = s.read(&mut chunk) {
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&chunk[..n]);
            let text = String::from_utf8_lossy(&buf);
            if let Some((head, body)) = text.split_once("\r\n\r\n") {
                let want = head
                    .lines()
                    .find_map(|l| {
                        l.to_ascii_lowercase()
                            .strip_prefix("content-length:")
                            .map(|v| v.trim().parse::<usize>().unwrap_or(0))
                    })
                    .unwrap_or(0);
                if body.len() >= want {
                    break;
                }
            }
        }
        let _ = s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n");
        let text = String::from_utf8_lossy(&buf).into_owned();
        let _ = tx.send(
            text.split_once("\r\n\r\n")
                .map(|(_, b)| b.to_string())
                .unwrap_or_default(),
        );
    });
    (url, rx)
}

#[test]
#[ignore = "live: requires docker compose mysql-cdc (binlog ROW)"]
fn a_failed_cdc_run_sends_the_failure_notification() {
    let mysql_cdc = needs::<MysqlCdc>();
    let tbl = unique_name("cdc_notify_my");
    let mut c = mysql::Pool::new(mysql_cdc.url().as_str())
        .and_then(|p| p.get_conn())
        .expect("connect mysql-cdc");
    c.query_drop(format!("DROP TABLE IF EXISTS {tbl}")).unwrap();
    c.query_drop(format!("CREATE TABLE {tbl} (id INT PRIMARY KEY, v INT)"))
        .unwrap();
    let _guard = MysqlCdcTable(tbl.clone());

    let (url, got) = one_shot_webhook();
    let rig = Rig::mysql_cdc(&tbl)
        .export_line(DRIFT_FAIL)
        .top_line(&format!(
            "notifications:\n  slack:\n    webhook_url: \"{url}\"\n    on: [failure]"
        ));
    rig.run_ok(); // a success sends nothing under `on: [failure]`
    c.query_drop(format!("ALTER TABLE {tbl} MODIFY v BIGINT"))
        .unwrap();
    c.query_drop(format!("INSERT INTO {tbl} VALUES (1, 30000000000)"))
        .unwrap();

    assert_drift_refusal(&rig.run_expect_fail(), rig.export_name());
    let body = got
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("a failed CDC run must POST its failure notification to the configured webhook");
    let payload: serde_json::Value = serde_json::from_str(&body).expect("webhook body is JSON");
    let text = payload["attachments"][0]["text"]
        .as_str()
        .unwrap_or_default();
    assert!(
        text.contains(rig.export_name()) && text.contains("status: `failed`"),
        "the notification must name the export and its failed status: {text}"
    );
}

#[test]
#[ignore = "live: requires docker compose mysql-cdc (binlog ROW)"]
fn a_cdc_export_names_the_batch_knobs_its_drain_ignores() {
    let (mysql_cdc, _duckdb) = needs::<(MysqlCdc, DuckDb)>();
    let tbl = unique_name("cdc_knobs_my");
    let mut c = mysql::Pool::new(mysql_cdc.url().as_str())
        .and_then(|p| p.get_conn())
        .expect("connect mysql-cdc");
    c.query_drop(format!("DROP TABLE IF EXISTS {tbl}")).unwrap();
    c.query_drop(format!("CREATE TABLE {tbl} (id INT PRIMARY KEY, v INT)"))
        .unwrap();
    let _guard = MysqlCdcTable(tbl.clone());

    let rig = Rig::mysql_cdc(&tbl)
        .export_line("compression: gzip")
        .export_line("max_file_size: 256MB");
    let said = rig.run_ok_capture();
    assert!(
        said.contains("mode: cdc ignores compression, max_file_size on the change stream"),
        "the run must name the knobs the drain ignores:\n{said}"
    );
    c.query_drop(format!("INSERT INTO {tbl} VALUES (1, 10)"))
        .unwrap();
    rig.run_ok();
    assert_eq!(
        duckdb_declared_dir_id_set(&rig.out_dir()),
        [1].into_iter().collect(),
        "the ignored knobs must not cost the stream a change"
    );
}

// ── CDC drain: harm bracket + open forensics ────────────────────────────────

/// A MySQL CDC run records the source-harm counters of its own window, and a run
/// that FAILS (schema drift under `fail`) still records the server it ran against.
#[test]
#[ignore = "live: requires docker compose mysql-cdc (binlog ROW)"]
fn mysql_cdc_run_persists_source_harm_and_server_context_even_when_it_fails() {
    let (mysql_cdc, _duckdb) = needs::<(MysqlCdc, DuckDb)>();
    let tbl = unique_name("cdc_harm_my");
    let mut c = mysql::Pool::new(mysql_cdc.url().as_str())
        .and_then(|p| p.get_conn())
        .expect("connect mysql-cdc");
    c.query_drop(format!("DROP TABLE IF EXISTS {tbl}")).unwrap();
    c.query_drop(format!("CREATE TABLE {tbl} (id INT PRIMARY KEY, v INT)"))
        .unwrap();
    let _guard = MysqlCdcTable(tbl.clone());

    let rig = Rig::mysql_cdc(&tbl).export_line("on_schema_drift: fail");
    rig.run_ok(); // anchor
    c.query_drop(format!("INSERT INTO {tbl} VALUES (1, 10)"))
        .unwrap();
    rig.run_ok();
    assert_eq!(
        duckdb_declared_dir_id_set(&rig.out_dir()),
        [1].into_iter().collect(),
        "the captured change lands"
    );
    let db = StateDb::next_to_config(&rig.config_path());
    crate::live_metrics_persist::assert_harm_contract(
        &db,
        &db.latest_run_id(rig.export_name()),
        crate::live_metrics_persist::MYSQL_HARM_COUNTERS,
    );

    c.query_drop(format!("ALTER TABLE {tbl} MODIFY v BIGINT"))
        .unwrap();
    c.query_drop(format!("INSERT INTO {tbl} VALUES (2, 30000000000)"))
        .unwrap();
    rig.run_expect_fail();
    let failed = db.latest_run_id(rig.export_name());
    let conn =
        rusqlite::Connection::open(rig.config_path().parent().unwrap().join(".rivet_state.db"))
            .expect("open state db");
    let (status, server_ctx): (String, Option<String>) = conn
        .query_row(
            "SELECT status, server_context_json FROM export_metrics WHERE run_id = ?1",
            [&failed],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .expect("the failed CDC run has a metrics row");
    assert_eq!(
        status, "failed",
        "fixture: the drift refusal must fail the run"
    );
    let sc = server_ctx.expect("a failed CDC run must still record the server it ran against");
    assert!(
        sc.contains("\"engine\":\"mysql\"") && sc.contains("max_execution_time_ms"),
        "{sc}"
    );
    crate::live_metrics_persist::assert_harm_contract(
        &db,
        &failed,
        crate::live_metrics_persist::MYSQL_HARM_COUNTERS,
    );
}

/// The `export_schema` baseline rivet 0.30.0 stored for this table (measured with the
/// 0.30.0 release binary on 2026-09-30): the bare `numeric` absent, `date[]` as its List.
const BASELINE_0_30_0: &str = r#"[{"name":"id","type":"Int64"},{"name":"d","type":"List(Field { data_type: Date32, nullable: true })"}]"#;

/// Upgrading from 0.30.0 under `fail`: server-text columns join the baseline silently; a new column still refuses.
#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_cdc_upgrade_baseline_takes_server_text_silently_and_still_refuses_a_new_column() {
    let (postgres_cdc, _duckdb) = needs::<(PostgresCdc, DuckDb)>();
    use postgres::NoTls;
    let tbl = unique_name("cdc_drift_upg");
    let slot = unique_name("rivet_drift_upg_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, n NUMERIC, d DATE[], m NUMERIC[])"
    ))
    .unwrap();
    let _tbl = PgTable::adopt_on(&postgres_cdc.url(), tbl.clone());

    let rig = Rig::pg_cdc(&tbl, &slot).export_line(DRIFT_FAIL);
    rig.run_ok(); // creates the slot
    let db = rig.config_path().parent().unwrap().join(".rivet_state.db");
    let state = rusqlite::Connection::open(&db).unwrap();
    let streamed = format!("{}#streamed %", rig.export_name());
    let baseline = || -> String {
        state
            .query_row(
                "SELECT columns_json FROM export_schema WHERE export_name LIKE ?1",
                [&streamed],
                |r| r.get(0),
            )
            .unwrap()
    };
    let put = state
        .execute(
            "UPDATE export_schema SET columns_json = ?1, export_name = ?2 WHERE export_name LIKE ?3",
            [BASELINE_0_30_0, rig.export_name(), &streamed],
        )
        .unwrap();
    assert_eq!(put, 1, "the 0.30.0 baseline is in place");

    c.batch_execute(&format!(
        "INSERT INTO {tbl} VALUES (1, 1.50, ARRAY['2024-01-01'::date], ARRAY[1.5::numeric])"
    ))
    .unwrap();
    rig.run_ok();
    let migrated: Vec<(String, String)> =
        serde_json::from_str::<Vec<serde_json::Value>>(&baseline())
            .unwrap()
            .iter()
            .map(|c| {
                (
                    c["name"].as_str().unwrap().to_string(),
                    c["type"].as_str().unwrap().to_string(),
                )
            })
            .collect();
    for (name, ty) in [
        ("id", "Int64"),
        ("n", "Utf8"),
        ("m", "Utf8"),
        ("d", "List(Field { data_type: Date32, nullable: true })"),
    ] {
        assert!(
            migrated.contains(&(name.to_string(), ty.to_string())),
            "the baseline must now hold {name}: {ty}: {migrated:?}"
        );
    }
    assert_eq!(
        duckdb_declared_dir_id_set(&rig.out_dir()),
        [1].into_iter().collect(),
        "the run after the upgrade captures the change"
    );

    c.batch_execute(&format!(
        "ALTER TABLE {tbl} ADD COLUMN extra INT; INSERT INTO {tbl} VALUES (2, 2, NULL, NULL, 7)"
    ))
    .unwrap();
    let said = rig.run_expect_fail();
    assert!(
        said.contains(&format!(
            "schema drift detected for export '{}'",
            rig.export_name()
        )) && said.contains("extra"),
        "a genuinely new column still drifts under `fail`:\n{said}"
    );
}

/// The `export_schema` row the previous release's refused snapshot left for a bare `numeric` and a `numeric[]`: the native names.
const BASELINE_A_REFUSED_SNAPSHOT_LEFT: &str = r#"[{"name":"id","type":"Int64"},{"name":"n","type":"numeric"},{"name":"m","type":"_numeric"}]"#;

fn parquet_parts(dir: &std::path::Path) -> usize {
    std::fs::read_dir(dir)
        .map(|d| {
            d.filter_map(Result::ok)
                .filter(|e| e.path().extension().is_some_and(|x| x == "parquet"))
                .count()
        })
        .unwrap_or(0)
}

/// After a refused snapshot of the previous release, the first run on this release snapshots every row once, reads no drift, and the stream then delivers a new row, under `policy`.
fn a_snapshot_after_a_refused_run_is_taken_without_drift(policy: Option<&str>) {
    use postgres::NoTls;
    let tbl = unique_name("cdc_snap_upg");
    let slot = unique_name("rivet_snap_upg_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(postgres_cdc_url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, n NUMERIC, m NUMERIC[]); \
         INSERT INTO {tbl} VALUES (1, 1.50, ARRAY[2.5::numeric]), (2, 'NaN', NULL), (3, NULL, '{{}}')"
    ))
    .unwrap();
    let _tbl = PgTable::adopt_on(postgres_cdc_url(), tbl.clone());
    let mut rig = Rig::pg_cdc(&tbl, &slot).cdc_line("initial: snapshot");
    if let Some(line) = policy {
        rig = rig.export_line(line);
    }
    let shown = rig.cli(&["state", "show"]);
    assert!(
        shown.status.success(),
        "{}",
        String::from_utf8_lossy(&shown.stderr)
    );
    let db = rig.config_path().parent().unwrap().join(".rivet_state.db");
    let state = rusqlite::Connection::open(&db).expect("the state db");
    let put = state
        .execute(
            "INSERT OR REPLACE INTO export_schema (export_name, columns_json, updated_at) VALUES (?1, ?2, '2026-11-01T00:00:00Z')",
            [rig.export_name(), BASELINE_A_REFUSED_SNAPSHOT_LEFT],
        )
        .expect("the previous release's baseline");
    assert_eq!(put, 1, "the previous release's baseline is in place");

    let out = rig.run();
    let said = String::from_utf8_lossy(&out.stderr).to_string();
    assert!(
        out.status.success(),
        "the snapshot after the upgrade must deliver:\n{said}"
    );
    assert!(
        !said.contains("type changed") && !said.contains("schema drift"),
        "the upgrade is not drift:\n{said}"
    );
    let snapshot = rig.out_dir().join("snapshot");
    assert_eq!(
        dir_parquet_id_set(&snapshot),
        [1, 2, 3].into_iter().collect(),
        "the snapshot holds every row"
    );
    let parts = parquet_parts(&snapshot);
    assert_eq!(parts, 1, "one snapshot part, not one per attempt");

    c.batch_execute(&format!(
        "INSERT INTO {tbl} VALUES (4, 4.5, ARRAY[1::numeric])"
    ))
    .unwrap();
    rig.run_ok();
    assert_eq!(
        parquet_parts(&snapshot),
        parts,
        "the snapshot is not taken again"
    );
    assert!(
        dir_parquet_id_set(&rig.out_dir()).contains(&4),
        "the stream delivers the row after the snapshot"
    );
}

/// Upgrading over a refused snapshot under `on_schema_drift: fail`.
#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_cdc_snapshot_after_a_refused_run_is_taken_without_drift_under_fail() {
    let _postgres_cdc = needs::<PostgresCdc>();
    a_snapshot_after_a_refused_run_is_taken_without_drift(Some(DRIFT_FAIL));
}

/// Upgrading over a refused snapshot under the default drift policy.
#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_cdc_snapshot_after_a_refused_run_is_taken_without_drift_under_the_default_policy() {
    let _postgres_cdc = needs::<PostgresCdc>();
    a_snapshot_after_a_refused_run_is_taken_without_drift(None);
}

// ── a column added while a run is open (#644) ────────────────────────────────

/// How long the open run parks after each part, so the test changes the table while it is open.
const HOT_PAUSE: &str = "cdc_after_parts_before_ack:20000";

/// Pin and baseline rows 1-2, then start a CONTINUOUS run that reads row 3 under the old schema
/// and parks after its part. Returns the open run and the file it touches each time it parks.
fn park_an_open_run(scn: &mut CdcScenario) -> (Spawned<'_>, std::path::PathBuf) {
    let t = scn.table.clone();
    scn.sql(&format!("INSERT INTO {t} (id, v) VALUES (1, 10)"));
    scn.sql(&format!("INSERT INTO {t} (id, v) VALUES (2, 20)"));
    scn.settle();
    scn.rig.run_ok();
    scn.sql(&format!("INSERT INTO {t} (id, v) VALUES (3, 30)"));
    scn.settle();
    scn.rig
        .replace_cdc_line("until_current", "until_current: false");
    scn.rig.replace_cdc_line("max_events", "max_events: 3");
    let marker = scn.rig.out_dir().join("..").join("hot-add.paused");
    let marker_env = marker.display().to_string();
    let child = scn.rig.spawn_args_env(
        &[],
        &[
            ("RIVET_TEST_PAUSE_AT", HOT_PAUSE),
            ("RIVET_TEST_PAUSE_MARKER", &marker_env),
        ],
    );
    wait_for_file(&marker, "the open run never parked after its first part");
    (child, marker)
}

fn wait_for_file(marker: &std::path::Path, what: &str) {
    let opened = std::time::Instant::now();
    while !marker.is_file() {
        assert!(
            opened.elapsed() < std::time::Duration::from_secs(120),
            "{what}"
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
}

/// Pin and baseline rows 1-2, then a CONTINUOUS run reads row 3 under the old schema and parks
/// after its part; meanwhile the table gains `c` and rows 4-5 carry values in it. Returns what the
/// open run said and its exit.
pub(crate) fn run_while_a_column_is_added(
    scn: &mut CdcScenario,
    exec: &dyn Fn(&str),
    add_column: &str,
) -> (std::process::Output, String) {
    let t = scn.table.clone();
    let (child, _) = park_an_open_run(scn);
    exec(add_column);
    exec(&format!(
        "INSERT INTO {t} (id, v, c) VALUES (4, 40, 'four')"
    ));
    exec(&format!(
        "INSERT INTO {t} (id, v, c) VALUES (5, 50, 'five')"
    ));
    let out = child.wait_with_output().expect("reap the open run");
    let said = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    (out, said)
}

/// The open run is stopped (SIGKILL) at its next park after the roll a new column forces: row 4 has
/// a part by then, but the run died before its manifest and ack. The run that follows, from the
/// stored checkpoint, must deliver row 4: the roll may not have moved the checkpoint past it. The
/// rig oracle grades that run against the source (a row the source holds and no declared part does).
fn a_stop_after_the_column_roll_resumes_at_the_row_that_carried_it(
    mut scn: CdcScenario,
    exec: &dyn Fn(&str),
) {
    let t = scn.table.clone();
    let (mut child, marker) = park_an_open_run(&mut scn);
    std::fs::remove_file(&marker).expect("clear the first park");
    exec(&format!("ALTER TABLE {t} ADD COLUMN c VARCHAR(16)"));
    exec(&format!(
        "INSERT INTO {t} (id, v, c) VALUES (4, 40, 'four')"
    ));
    wait_for_file(&marker, "the open run never parked after the column roll");
    child.kill().expect("stop the open run");
    child.wait().expect("reap the open run");
    drop(child);
    scn.rig
        .replace_cdc_line("until_current", "until_current: true");
    scn.rig
        .replace_cdc_line("max_events", "max_events: 1000000");
    scn.rig.run_ok();
}

/// Every value of the added column reaches the warehouse: the open run, then load and compact,
/// read back through `bq`.
fn a_hot_added_column_lands_every_value(mut scn: CdcScenario, exec: &dyn Fn(&str), bq: &BqLive) {
    let table = scn.table.clone();
    let changes = format!("{table}__changes");
    let _cleanup = bq.cleanup(&[&table, &changes]);
    let (out, said) = run_while_a_column_is_added(
        &mut scn,
        exec,
        &format!("ALTER TABLE {table} ADD COLUMN c VARCHAR(16)"),
    );
    assert!(out.status.success(), "the open run ends clean:\n{said}");
    scn.rig
        .replace_cdc_line("until_current", "until_current: true");
    scn.rig.load_ok(&[], &[]);
    let compact = scn.rig.cli(&["compact"]);
    assert!(
        compact.status.success(),
        "{}",
        String::from_utf8_lossy(&compact.stderr)
    );
    let rows = bq.read_bq_rows(&format!(
        "SELECT id, c FROM `{}.{}.{table}` ORDER BY id",
        bq.project, bq.dataset
    ));
    let got: Vec<(String, Option<String>)> = rows
        .iter()
        .map(|r| {
            (
                r["id"].as_str().unwrap_or_default().to_string(),
                r["c"].as_str().map(str::to_string),
            )
        })
        .collect();
    let want = |id: &str, c: Option<&str>| (id.to_string(), c.map(str::to_string));
    assert_eq!(
        got,
        vec![
            want("1", None),
            want("2", None),
            want("3", None),
            want("4", Some("four")),
            want("5", Some("five")),
        ],
        "every value of the added column is in the base:\n{said}"
    );
}

/// The base-and-buffer CDC shape of the digest cell, draining one change per part.
fn hot_shape(r: Rig, t: &str, bq: &BqLive) -> Rig {
    r.cdc("backfill: auto")
        .cdc("rollover: 1")
        .cdc("max_events: 1000000")
        .also_batch_export("baseline", t, "chunked")
        .also_export_line("chunk_by_key: id")
        .dest_gcs_live(&bq.bucket, &bq.prefix)
        .top_line(&bq.load_line(", pk: [id]"))
}

#[test]
#[ignore = "live: requires mysql-cdc + BigQuery creds"]
fn mysql_cdc_a_column_added_while_a_run_is_open_lands_every_value() {
    let Some(bq) = BqLive::from_env("hot_add_my") else {
        return;
    };
    let _mysql_cdc = needs::<MysqlCdc>();
    let scn = CdcScenario::mysql_with("hot_add_my", "id BIGINT PRIMARY KEY, v INT", |r, t| {
        hot_shape(r, t, &bq)
    });
    let exec = |q: &str| {
        mysql::Pool::new(mysql_cdc_url())
            .and_then(|p| p.get_conn())
            .expect("connect mysql-cdc")
            .query_drop(q)
            .expect(q)
    };
    a_hot_added_column_lands_every_value(scn, &exec, &bq);
}

#[test]
#[ignore = "live: requires postgres-cdc + BigQuery creds"]
fn pg_cdc_a_column_added_while_a_run_is_open_lands_every_value() {
    let Some(bq) = BqLive::from_env("hot_add_pg") else {
        return;
    };
    let _postgres_cdc = needs::<PostgresCdc>();
    let scn = CdcScenario::pg_with("hot_add_pg", "id BIGINT PRIMARY KEY, v INT", |r, t| {
        hot_shape(r, t, &bq)
    });
    let exec = |q: &str| {
        postgres::Client::connect(postgres_cdc_url(), postgres::NoTls)
            .expect("connect postgres-cdc")
            .batch_execute(q)
            .expect(q)
    };
    a_hot_added_column_lands_every_value(scn, &exec, &bq);
}

/// SQL Server's capture instance never carries a column added after it was created, so the open
/// run cannot write its values: it must stop by code, not end clean over a column it never read.
#[test]
#[ignore = "live: requires docker compose stand"]
fn mssql_cdc_a_column_added_while_a_run_is_open_stops_by_code() {
    let _mssql_cdc = needs::<InTurn<MssqlCdc>>();
    let mut scn = CdcScenario::mssql_with("hot_add_ms", "id BIGINT PRIMARY KEY, v INT", |r, _| {
        r.cdc("until_current: true")
            .cdc("rollover: 1")
            .cdc("max_events: 1000000")
            .a_failed_run_may_leave(
                &[
                    Leftover::OrphanPart,
                    Leftover::FileLog,
                    Leftover::CdcFlush,
                    Leftover::CdcCheckpoint,
                ],
                "the stop comes at the end of the drain: the parts it committed before the column was added stay, and the checkpoint follows them",
            )
    });
    let table = scn.table.clone();
    let (out, said) = run_while_a_column_is_added(
        &mut scn,
        &|q: &str| mssql_cdc_exec(q),
        &format!("ALTER TABLE dbo.{table} ADD c VARCHAR(16)"),
    );
    assert_eq!(
        out.status.code(),
        Some(1),
        "a refusal, not a clean end:\n{said}"
    );
    assert!(
        said.contains("[RIVET_SOURCE_CDC_PREREQUISITE]")
            && said.contains(&table)
            && said.contains("a column added after the instance was created")
            && said.contains("Re-enable the table with the full column"),
        "the stop names its code, the table and the remedy:\n{said}"
    );
    // The remedy as printed: a capture instance that covers `c`, pointed at, then a re-baseline.
    let ci2 = format!("{}_c", scn.table);
    enable_cdc(&table, &ci2);
    let _second = MssqlCdcTable {
        table: table.clone(),
        ci: ci2.clone(),
    };
    scn.rig
        .replace_cdc_line("capture_instance", &format!("capture_instance: {ci2}"));
    scn.rig
        .replace_cdc_line("until_current", "until_current: true");
    scn.rig
        .replace_cdc_line("max_events", "max_events: 1000000");
    follow_rebaseline_remedy(&mut scn.rig, false);
    let c: Vec<String> = read_all_parts(&scn.rig.out_dir().join("snapshot"))
        .iter()
        .flat_map(|b| {
            let col = b
                .column_by_name("c")
                .expect("the re-baseline carries `c`")
                .clone();
            (0..b.num_rows())
                .filter(|i| !col.is_null(*i))
                .map(|i| arrow::util::display::array_value_to_string(&col, i).unwrap())
                .collect::<Vec<_>>()
        })
        .collect();
    let mut c = c;
    c.sort();
    assert_eq!(
        c,
        ["five", "four"],
        "the remedy delivers every value of `c`"
    );
}

/// DROP `b` and ADD `c` in one statement while the run is open: the image keeps the schema's
/// arity under a new name, which the log alone cannot tell from a rename of `b`. The catalog,
/// read again, says `c` is new: its values land under `c`, never under `b`.
fn equal_arity_drop_and_add(mut scn: CdcScenario, exec: &dyn Fn(&str)) {
    let table = scn.table.clone();
    let (out, said) = run_while_a_column_is_added(
        &mut scn,
        exec,
        &format!("ALTER TABLE {table} DROP COLUMN b, ADD COLUMN c VARCHAR(16)"),
    );
    assert!(out.status.success(), "the open run ends clean:\n{said}");
    let mut under_b = Vec::new();
    let mut under_c = Vec::new();
    for batch in read_all_parts(&scn.rig.out_dir()) {
        for (name, into) in [("b", &mut under_b), ("c", &mut under_c)] {
            if let Some(col) = batch.column_by_name(name) {
                for i in (0..batch.num_rows()).filter(|i| !col.is_null(*i)) {
                    into.push(arrow::util::display::array_value_to_string(col, i).unwrap());
                }
            }
        }
    }
    under_c.sort();
    assert_eq!(
        under_c,
        ["five", "four"],
        "c's values land under c:\n{said}"
    );
    assert!(
        under_b.is_empty(),
        "nothing lands under the dropped b: {under_b:?}"
    );
}

fn equal_arity_shape(r: Rig) -> Rig {
    r.cdc("rollover: 1").cdc("max_events: 1000000")
}

#[test]
#[ignore = "live: requires docker compose mysql-cdc (binlog_row_metadata=FULL)"]
fn mysql_cdc_a_drop_and_add_at_one_arity_while_a_run_is_open_lands_under_the_new_name() {
    let mysql_cdc = needs::<MysqlCdc>();
    let scn = CdcScenario::mysql_with(
        "hot_swap_my",
        "id BIGINT PRIMARY KEY, v INT, b VARCHAR(16)",
        |r, _| equal_arity_shape(r),
    );
    let exec = |q: &str| {
        mysql::Pool::new(mysql_cdc.url().as_str())
            .and_then(|p| p.get_conn())
            .expect("connect mysql-cdc")
            .query_drop(q)
            .expect(q)
    };
    equal_arity_drop_and_add(scn, &exec);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_cdc_a_drop_and_add_at_one_arity_while_a_run_is_open_lands_under_the_new_name() {
    let postgres_cdc = needs::<PostgresCdc>();
    let scn = CdcScenario::pg_with(
        "hot_swap_pg",
        "id BIGINT PRIMARY KEY, v INT, b VARCHAR(16)",
        |r, _| equal_arity_shape(r),
    );
    let exec = |q: &str| {
        postgres::Client::connect(&postgres_cdc.url(), postgres::NoTls)
            .expect("connect postgres-cdc")
            .batch_execute(q)
            .expect(q)
    };
    equal_arity_drop_and_add(scn, &exec);
}

#[test]
#[ignore = "live: requires docker compose mysql-cdc (binlog_row_metadata=FULL)"]
fn mysql_cdc_a_stop_after_the_column_added_roll_resumes_at_the_row_that_carried_it() {
    let mysql_cdc = needs::<MysqlCdc>();
    let scn = CdcScenario::mysql_with("hot_stop_my", "id BIGINT PRIMARY KEY, v INT", |r, _| {
        equal_arity_shape(r)
    });
    let exec = |q: &str| {
        mysql::Pool::new(mysql_cdc.url().as_str())
            .and_then(|p| p.get_conn())
            .expect("connect mysql-cdc")
            .query_drop(q)
            .expect(q)
    };
    a_stop_after_the_column_roll_resumes_at_the_row_that_carried_it(scn, &exec);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_cdc_a_stop_after_the_column_added_roll_resumes_at_the_row_that_carried_it() {
    let postgres_cdc = needs::<PostgresCdc>();
    let scn = CdcScenario::pg_with("hot_stop_pg", "id BIGINT PRIMARY KEY, v INT", |r, _| {
        equal_arity_shape(r)
    });
    let exec = |q: &str| {
        postgres::Client::connect(&postgres_cdc.url(), postgres::NoTls)
            .expect("connect postgres-cdc")
            .batch_execute(q)
            .expect(q)
    };
    a_stop_after_the_column_roll_resumes_at_the_row_that_carried_it(scn, &exec);
}

/// MongoDB's form of a hot ADD COLUMN: documents written while the run is open carry a field
/// the earlier ones lack. The change lands the whole document in `document`, so the field is in
/// it, not dropped.
#[test]
#[ignore = "live: requires docker compose mongo replica set"]
fn mongo_cdc_delivers_a_column_added_to_the_source() {
    let _mongo = needs::<MongoRs>();
    let db = unique_name("hot_field");
    let m = MongoTest::connect(mongo_rs_port(), &db);
    let _guard = MongoDbGuard {
        port: mongo_rs_port(),
        db: db.clone(),
    };
    m.create_empty_collection("t");
    let mut rig = Rig::mongo_cdc("t")
        .source_url(&MongoTest::url(mongo_rs_port(), &db))
        .cdc("rollover: 1")
        .cdc("max_events: 1000000");
    m.insert_many("t", vec![mongodb::bson::doc! { "_id": 1, "v": 1 }]);
    rig.run_ok();
    m.insert_many("t", vec![mongodb::bson::doc! { "_id": 2, "v": 2 }]);
    rig.replace_cdc_line("until_current", "until_current: false");
    rig.replace_cdc_line("max_events", "max_events: 2");
    let marker = rig.out_dir().join("..").join("hot-field.paused");
    let marker_env = marker.display().to_string();
    let child = rig.spawn_args_env(
        &[],
        &[
            ("RIVET_TEST_PAUSE_AT", HOT_PAUSE),
            ("RIVET_TEST_PAUSE_MARKER", &marker_env),
        ],
    );
    let opened = std::time::Instant::now();
    while !marker.is_file() {
        assert!(
            opened.elapsed() < std::time::Duration::from_secs(120),
            "the open run never parked after its first part"
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    m.insert_many(
        "t",
        vec![mongodb::bson::doc! { "_id": 3, "v": 3, "c": "three" }],
    );
    let out = child.wait_with_output().expect("reap the open run");
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let docs = delivered_documents(&read_all_parts(&rig.out_dir()));
    assert!(
        docs.iter()
            .any(|d| d.contains("\"c\"") && d.contains("three")),
        "the new field is in the document: {docs:?}"
    );
}

/// A PostgreSQL CDC stream is unchanged by a column with no Arrow type added to the table: the stream delivers the row and reads no drift under `fail`, as before.
#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_cdc_stream_takes_an_added_column_without_an_arrow_type_without_drift() {
    let postgres_cdc = needs::<PostgresCdc>();
    use postgres::NoTls;
    let tbl = unique_name("cdc_added_inet");
    let slot = unique_name("rivet_added_inet_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v INT)"
    ))
    .unwrap();
    let _tbl = PgTable::adopt_on(&postgres_cdc.url(), tbl.clone());
    let rig = Rig::pg_cdc(&tbl, &slot).export_line(DRIFT_FAIL);
    rig.run_ok();
    c.batch_execute(&format!(
        "ALTER TABLE {tbl} ADD COLUMN x inet; INSERT INTO {tbl} VALUES (1, 1, '10.0.0.1')"
    ))
    .unwrap();
    let out = rig.run();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        dir_parquet_id_set(&rig.out_dir()),
        [1].into_iter().collect(),
        "the row after the added column is delivered"
    );
}

/// Pin and baseline rows 1-2, then a run left open reads row 3 and parks; meanwhile `retype` makes `v` a text column and rows 4-5 are written into it.
pub(crate) fn run_while_a_column_is_retyped(
    scn: &mut CdcScenario,
    exec: &dyn Fn(&str),
    retype: &str,
) -> (std::process::Output, String) {
    let t = scn.table.clone();
    let (child, _) = park_an_open_run(scn);
    exec(retype);
    exec(&insert_into(&t, "id, v", "4, '007'"));
    exec(&insert_into(&t, "id, v", "5, 'five'"));
    let out = child.wait_with_output().expect("reap the open run");
    let said = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    (out, said)
}

/// `v` retyped from an integer to text while the run is open: what was written before keeps its type, what was written after lands as written.
fn an_open_run_delivers_the_text_as_written(
    mut scn: CdcScenario,
    exec: &dyn Fn(&str),
    retype: &str,
) {
    let retype = format!("ALTER TABLE {} {retype}", scn.table);
    let (out, said) = run_while_a_column_is_retyped(&mut scn, exec, &retype);
    assert!(out.status.success(), "the open run ends clean:\n{said}");
    let mut rows = delivered_cells(&read_all_parts(&scn.rig.out_dir()), "v");
    rows.retain(|(id, _)| id != "1" && id != "2");
    let want = [("3", "30"), ("4", "007"), ("5", "five")];
    assert_eq!(
        rows,
        want.map(|(i, v)| (i.to_string(), v.to_string())),
        "every value as it was written:\n{said}"
    );
    let types: std::collections::BTreeSet<String> = read_all_parts(&scn.rig.out_dir())
        .iter()
        .map(|b| b.column_by_name("v").expect("v").data_type().to_string())
        .collect();
    assert_eq!(types.len(), 2, "one type before, one after: {types:?}");
}

/// A field written as a number and then as text: each change's document holds the value as written.
fn mongo_carries_each_value_as_written(label: &str) {
    let mut scn = CdcScenario::mongo_with(label, |r, _| r);
    scn.rig.run_ok();
    scn.insert(1);
    scn.update(1);
    scn.rig.run_ok();
    assert_eq!(
        delivered_documents(&read_all_parts(&scn.rig.out_dir())),
        [r#"{"_id":1,"v":1}"#, r#"{"_id":1,"v":"99"}"#]
    );
}

/// The CDC row `cdc_column_retyped_while_a_run_is_open` on the source `kind`.
fn a_column_retyped_while_a_run_is_open_lands_as_written(kind: SourceType) {
    const COLS: &str = "id BIGINT PRIMARY KEY, v INT";
    needs_stream::<()>(kind);
    match LiveSource::of(kind) {
        LiveSource::Sql(SqlEngine::Pg) => an_open_run_delivers_the_text_as_written(
            CdcScenario::pg_with("hot_type_pg", COLS, |r, _| equal_arity_shape(r)),
            &|q| {
                postgres::Client::connect(postgres_cdc_url(), postgres::NoTls)
                    .and_then(|mut c| c.batch_execute(q))
                    .expect(q)
            },
            "ALTER COLUMN v TYPE VARCHAR(16)",
        ),
        LiveSource::Sql(SqlEngine::Mysql) => an_open_run_delivers_the_text_as_written(
            CdcScenario::mysql_with("hot_type_my", COLS, |r, _| equal_arity_shape(r)),
            &|q| cdc_conn().query_drop(q).expect(q),
            "MODIFY COLUMN v VARCHAR(16)",
        ),
        LiveSource::Sql(SqlEngine::Mssql) => an_open_run_delivers_the_text_as_written(
            CdcScenario::mssql_with("hot_type_ms", COLS, |r, _| {
                equal_arity_shape(r.cdc("until_current: true"))
            }),
            &|q| mssql_cdc_exec(q),
            "ALTER COLUMN v VARCHAR(16)",
        ),
        #[cfg(feature = "oracle")]
        LiveSource::Sql(SqlEngine::Oracle) => {
            let mut scn = CdcScenario::oracle_with("hot_type_or", |r, _| r);
            scn.rig
                .replace_cdc_line("until_current", "until_current: false");
            assert_refused(
                &scn.rig.run(),
                Refused::by_code("RIVET_CONFIG_CDC_CONTINUOUS_UNSUPPORTED", 1),
            );
        }
        LiveSource::Mongo => {
            mongo_carries_each_value_as_written("hot_type_mo");
        }
    }
}

/// One column of [`written_before_the_retype`]: its type at the write, its type at the run, the literal written, and the cell the part holds as Arrow prints it.
type Retyped = (&'static str, &'static str, &'static str, &'static str);

/// The statement that alters column `column` of `table` to `to`, by the engine's template `alter`.
fn retype(alter: &str, table: &str, column: &str, to: &str) -> String {
    format!(
        "ALTER TABLE {table} {}",
        alter.replace("{c}", column).replace("{t}", to)
    )
}

/// Row 1 is written, every column of `cols` is retyped by `alter`, and one bounded run reads the change: each value is the one written, as the server converts it.
fn written_before_the_retype(
    build: impl FnOnce(&str) -> CdcScenario,
    exec: &dyn Fn(&str),
    alter: &str,
    cols: &[Retyped],
    taken: &dyn Fn(&mut Rig),
) {
    let names: Vec<String> = (0..cols.len()).map(|i| format!("c{i}")).collect();
    let spec: Vec<String> = names
        .iter()
        .zip(cols)
        .map(|(n, c)| format!("{n} {} NULL", c.0))
        .collect();
    let mut scn = build(&format!("id BIGINT PRIMARY KEY, {}", spec.join(", ")));
    let t = scn.table.clone();
    let literals: Vec<&str> = cols.iter().map(|c| c.2).collect();
    let cells = format!("1, {}", literals.join(", "));
    scn.sql(&insert_into(
        &t,
        &format!("id, {}", names.join(", ")),
        &cells,
    ));
    scn.settle();
    for (n, c) in names.iter().zip(cols) {
        exec(&retype(alter, &t, n, c.1));
    }
    taken(&mut scn.rig);
    scn.rig.run_ok();
    let got: Vec<String> = names
        .iter()
        .zip(cols)
        .map(|(n, c)| {
            let rows = delivered_cells(&read_all_parts(&scn.rig.out_dir()), n);
            assert_eq!(rows.len(), 1, "one change: {rows:?}");
            format!("{} -> {}: {}", c.0, c.1, rows[0].1)
        })
        .collect();
    let want: Vec<String> = cols
        .iter()
        .map(|c| format!("{} -> {}: {}", c.0, c.1, c.3))
        .collect();
    assert_eq!(got, want, "each value as it was written");
}

/// The run stops at a column whose earlier rows no log tells of, and `rivet state accept` takes it.
pub(crate) fn accepts_what_no_log_tells(rig: &mut Rig) {
    assert_refused(&rig.run(), NOT_LOGGED);
    accept_the_earlier_rows(rig, "keeps what it held");
}

/// The PostgreSQL cells of [`written_before_the_retype`].
const PG_RETYPED: [Retyped; 13] = [
    ("INT", "BIGINT", "-1", "-1"),
    ("INT", "VARCHAR(16)", "-1", "-1"),
    ("NUMERIC(10,2)", "VARCHAR(16)", "1.50", "1.50"),
    ("NUMERIC(10,2)", "NUMERIC(12,4)", "1.50", "1.5000"),
    ("BOOLEAN", "VARCHAR(16)", "TRUE", "true"),
    ("DATE", "VARCHAR(16)", "'2024-01-02'", "2024-01-02"),
    ("TIME", "VARCHAR(16)", "'03:04:05.5'", "03:04:05.5"),
    (
        "TIMESTAMPTZ",
        "VARCHAR(40)",
        "'2024-01-02 03:04:05+03'",
        "2024-01-02 00:04:05+00",
    ),
    ("INTERVAL", "TEXT", "'1 day'", "1 day"),
    (
        "UUID",
        "TEXT",
        "'0a1b2c3d-0000-4000-8000-000000000001'",
        "0a1b2c3d-0000-4000-8000-000000000001",
    ),
    ("BYTEA", "TEXT", "'\\x0102'", "\\x0102"),
    ("TEXT", "INT", "'007'", "7"),
    ("TEXT", "DATE", "'2024-01-02'", "2024-01-02"),
];

/// A value too long for the type its column has now is refused, whatever the row holds since; the column altered back, as the refusal says, every change lands.
fn refused_until_altered_back(
    mut scn: CdcScenario,
    exec: &dyn Fn(&str),
    alter: &str,
    taken: &dyn Fn(&mut Rig),
) {
    let t = scn.table.clone();
    scn.sql(&insert_into(&t, "id, v", "1, 'abcdefgh'"));
    scn.sql(&format!("UPDATE {t} SET v = 'abc' WHERE id = 1"));
    scn.settle();
    exec(&retype(alter, &t, "v", "VARCHAR(4)"));
    taken(&mut scn.rig);
    for _ in 0..2 {
        let refused = scn.rig.run();
        assert_refused(
            &refused,
            Refused::by_code("RIVET_SOURCE_CDC_CELL_UNSUPPORTED", 5),
        );
        let said = String::from_utf8_lossy(&refused.stderr).into_owned();
        assert!(
            said.contains("alter the column back to the type it was written as"),
            "the refusal names the way that loses nothing:\n{said}"
        );
    }
    exec(&retype(alter, &t, "v", "VARCHAR(16)"));
    scn.rig.run_ok();
    exec(&retype(alter, &t, "v", "VARCHAR(4)"));
    taken(&mut scn.rig);
    scn.rig.run_ok();
    let cells = delivered_cells(&read_all_parts(&scn.rig.out_dir()), "v");
    let values: Vec<&str> = cells.iter().map(|(_, v)| v.as_str()).collect();
    assert_eq!(values, ["abc", "abcdefgh"], "every change, once");
}

/// The capture job of the CDC database, stopped until this is dropped.
struct StoppedCapture;

impl StoppedCapture {
    fn now() -> Self {
        stop_capture_job();
        StoppedCapture
    }
}

impl Drop for StoppedCapture {
    fn drop(&mut self) {
        resume_capture_job();
    }
}

/// A column altered while the capture job is stopped: the stored change still has the old type, so the run is refused; the job started, as the refusal says, the change lands as the server converts it.
fn refused_until_the_capture_job_follows(mut scn: CdcScenario, alter: &str) {
    let t = scn.table.clone();
    scn.sql(&insert_into(&t, "id, v", "1, '2024-01-02'"));
    scn.settle();
    {
        let _stopped = StoppedCapture::now();
        mssql_cdc_exec(&retype(alter, &t, "v", "VARCHAR(16)"));
        let refused = scn.rig.run();
        assert_refused(
            &refused,
            Refused::by_code("RIVET_SOURCE_CDC_PREREQUISITE", 1),
        );
        let said = String::from_utf8_lossy(&refused.stderr).into_owned();
        assert!(
            said.contains("EXEC sys.sp_cdc_start_job @job_type = N'capture'"),
            "the refusal names the statement that lets the change through:\n{said}"
        );
    }
    scn.rig.run_ok();
    assert_eq!(
        delivered_cells(&read_all_parts(&scn.rig.out_dir()), "v"),
        [("1".to_string(), "2024-01-02".to_string())]
    );
}

/// A MySQL label outside ASCII, in a character set of its own, is delivered as it was written after its `ENUM` is put in another order. Fix cell of #1793.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_label_in_another_character_set_keeps_its_value_through_a_reorder() {
    let _mysql = needs::<MysqlCdc>();
    written_before_the_retype(
        |cols| CdcScenario::mysql("label_type_my", cols),
        &|q| cdc_conn().query_drop(q).expect(q),
        "MODIFY COLUMN {c} {t}",
        &[(
            "ENUM('a','\u{e9}') CHARACTER SET latin2",
            "ENUM('\u{e9}','a') CHARACTER SET latin2",
            "'\u{e9}'",
            "\u{e9}",
        )],
        &|_| {},
    );
}

/// The CDC row `cdc_value_written_before_a_type_change` on the source `kind`. Fix cell of #2033 (postgres).
fn a_value_written_before_a_type_change_lands_as_written(kind: SourceType) {
    needs_stream::<()>(kind);
    match LiveSource::of(kind) {
        LiveSource::Sql(SqlEngine::Pg) => {
            const ALTER: &str = "ALTER COLUMN {c} TYPE {t} USING {c}::{t}";
            let exec = |q: &str| {
                postgres::Client::connect(postgres_cdc_url(), postgres::NoTls)
                    .and_then(|mut c| c.batch_execute(q))
                    .expect(q)
            };
            let over: [fn(CdcScenario) -> CdcScenario; 2] = [|s| s, CdcScenario::on_text_slot];
            for slot in over {
                let pinned = |label: &str, cols: &str| {
                    let scn = slot(CdcScenario::pg_with(label, cols, |rig, _| rig));
                    scn.rig.run_ok();
                    scn
                };
                written_before_the_retype(
                    |cols| pinned("pre_type_pg", cols),
                    &exec,
                    ALTER,
                    &PG_RETYPED,
                    &accepts_what_no_log_tells,
                );
                refused_until_altered_back(
                    pinned("back_type_pg", "id BIGINT PRIMARY KEY, v VARCHAR(16)"),
                    &exec,
                    ALTER,
                    &accepts_what_no_log_tells,
                );
            }
            a_label_the_enum_lacks_is_refused_by_name_and_passes_as_an_old_value();
        }
        LiveSource::Sql(SqlEngine::Mysql) => {
            const ALTER: &str = "MODIFY COLUMN {c} {t}";
            let exec = |q: &str| cdc_conn().query_drop(q).expect(q);
            written_before_the_retype(
                |cols| CdcScenario::mysql("pre_type_my", cols),
                &exec,
                ALTER,
                &[
                    ("ENUM('on','off')", "ENUM('off','on')", "'off'", "off"),
                    ("SET('a','b')", "SET('b','a')", "'b'", "b"),
                    ("ENUM('on','off')", "VARCHAR(16)", "'off'", "off"),
                    ("SET('a','b')", "VARCHAR(16)", "'a,b'", "a,b"),
                    ("VARCHAR(16)", "SET('a','b')", "'a,b'", "a,b"),
                    ("MEDIUMINT", "BIGINT", "-1", "-1"),
                    ("MEDIUMINT", "VARCHAR(16)", "-1", "-1"),
                    ("BINARY(4)", "VARBINARY(8)", "'ab'", "61620000"),
                    ("BIT(1)", "VARCHAR(16)", "b'1'", "1"),
                    (
                        "ENUM('a','\u{e9}') CHARACTER SET latin2",
                        "ENUM('\u{e9}','a') CHARACTER SET latin2",
                        "'\u{e9}'",
                        "\u{e9}",
                    ),
                    (
                        "SET('a','\u{e9}') CHARACTER SET latin2",
                        "VARCHAR(16)",
                        "'a,\u{e9}'",
                        "a,\u{e9}",
                    ),
                    (
                        "VARCHAR(8) CHARACTER SET latin1",
                        "VARBINARY(8)",
                        "'\u{e9}'",
                        "e9",
                    ),
                    (
                        "VARCHAR(8) CHARACTER SET latin1",
                        "VARCHAR(8) CHARACTER SET utf8mb4",
                        "'\u{e9}'",
                        "\u{e9}",
                    ),
                    (
                        "VARBINARY(8)",
                        "VARCHAR(8) CHARACTER SET latin1",
                        "x'C3A9'",
                        "\u{c3}\u{a9}",
                    ),
                    (
                        "TIMESTAMP",
                        "DATETIME",
                        "'2024-01-02 03:04:05'",
                        "2024-01-02T03:04:05",
                    ),
                    ("DATE", "VARCHAR(16)", "'2024-01-02'", "2024-01-02"),
                    ("TIME(3)", "VARCHAR(16)", "'03:04:05.6'", "03:04:05.600"),
                    (
                        "DATETIME",
                        "VARCHAR(32)",
                        "'2024-01-02 03:04:05'",
                        "2024-01-02 03:04:05",
                    ),
                    (
                        "TIMESTAMP(3) NULL",
                        "VARCHAR(32)",
                        "'2024-01-02 03:04:05.6'",
                        "2024-01-02 03:04:05.600",
                    ),
                    ("FLOAT", "VARCHAR(16)", "0.1", "0.1"),
                    ("DOUBLE", "VARCHAR(32)", "1e20", "1e20"),
                    ("VARCHAR(8)", "CHAR(8)", "'ab  '", "ab"),
                    (
                        "VARCHAR(32)",
                        "JSON",
                        "'{\"b\":1,\"a\":2}'",
                        "{\"a\": 2, \"b\": 1}",
                    ),
                ],
                &accepts_what_no_log_tells,
            );
            refused_until_altered_back(
                CdcScenario::mysql("back_type_my", "id BIGINT PRIMARY KEY, v VARCHAR(16)"),
                &exec,
                ALTER,
                &accepts_what_no_log_tells,
            );
        }
        LiveSource::Sql(SqlEngine::Mssql) => {
            const ALTER: &str = "ALTER COLUMN {c} {t}";
            written_before_the_retype(
                |cols| CdcScenario::mssql("pre_type_ms", cols),
                &|q| mssql_cdc_exec(q),
                ALTER,
                &[
                    ("SMALLINT", "BIGINT", "-1", "-1"),
                    ("INT", "VARCHAR(16)", "-1", "-1"),
                    ("DECIMAL(10,2)", "VARCHAR(16)", "1.50", "1.50"),
                    ("BIT", "VARCHAR(16)", "1", "1"),
                    ("DATE", "VARCHAR(16)", "'2024-01-02'", "2024-01-02"),
                    ("TIME(0)", "VARCHAR(16)", "'03:04:05'", "03:04:05"),
                    (
                        "DATETIMEOFFSET(0)",
                        "VARCHAR(40)",
                        "'2024-01-02 03:04:05 +03:00'",
                        "2024-01-02 03:04:05 +03:00",
                    ),
                    (
                        "UNIQUEIDENTIFIER",
                        "VARCHAR(40)",
                        "'0a1b2c3d-0000-4000-8000-000000000001'",
                        "0A1B2C3D-0000-4000-8000-000000000001",
                    ),
                ],
                &|_| {},
            );
            refused_until_the_capture_job_follows(
                CdcScenario::mssql("lag_type_ms", "id BIGINT PRIMARY KEY, v DATE"),
                ALTER,
            );
        }
        #[cfg(feature = "oracle")]
        LiveSource::Sql(SqlEngine::Oracle) => {
            let mut scn = CdcScenario::oracle_with("pre_type_or", |r, _| r);
            scn.rig.run_ok();
            let t = scn.table.clone();
            scn.insert(1);
            scn.sql(&format!("ALTER TABLE {t} ADD (w VARCHAR2(16))"));
            scn.sql(&format!("ALTER TABLE {t} DROP COLUMN v"));
            scn.sql(&format!("ALTER TABLE {t} RENAME COLUMN w TO v"));
            accepts_what_no_log_tells(&mut scn.rig);
            assert_refused(
                &scn.rig.run(),
                Refused::by_code("RIVET_SOURCE_CDC_UNDECODABLE", 5),
            );
        }
        LiveSource::Mongo => {
            mongo_carries_each_value_as_written("pre_type_mo");
        }
    }
}

/// What a run says over a column whose earlier values the log never carried.
const NOT_LOGGED: Refused<'_> = Refused::by_code("RIVET_SOURCE_CDC_COLUMN_NOT_LOGGED", 5);

/// What `state accept` says of the rows not changed since a column was added.
const NULL_STAYS: &str = "NULL in every row not changed since they were";

/// Keep what the rows not changed since the columns moved hold, as `says`.
fn accept_the_earlier_rows(rig: &mut Rig, says: &str) {
    let kept = rig.cli(&["state", "accept", "--export", rig.export_name()]);
    let said = String::from_utf8_lossy(&kept.stdout).into_owned();
    assert!(
        kept.status.success() && said.contains(says),
        "{said}{}",
        String::from_utf8_lossy(&kept.stderr)
    );
}

/// A column added with a default reaches the rows not changed since, those changed before it was added included (Oracle cannot mine a change made before the ALTER): `check` and `doctor` pass, a column dropped before the load takes no value with it, and ClickHouse, reading the parts from the store itself, holds the rows `source` reads.
fn a_default_reaches_the_earlier_rows(
    mut scn: CdcScenario,
    db: &Db,
    exec: &dyn Fn(&str),
    add: &dyn Fn(&str, bool) -> String,
    source: &dyn Fn(&str) -> Vec<String>,
) {
    let t = scn.table.clone();
    let (view, [id, c, d]) = match t == t.to_uppercase() {
        true => (format!("RIVET_{t}"), ["ID", "C", "D"]),
        false => (t.clone(), ["id", "c", "d"]),
    };
    let mut loading = MINIO_ENV.to_vec();
    loading.push((PASSWORD_ENV, CLICKHOUSE_PASSWORD.get()));
    let run = |scn: &CdcScenario| {
        let out = scn.rig.run_args_env(&[], &MINIO_ENV);
        let said = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "{said}");
    };
    let same = |scn: &CdcScenario| {
        scn.rig.load_ok(&[], &loading);
        let held = ch(&format!(
            "SELECT concat_ws(' ', toString({id}), ifNull(toString({c}), 'NULL'), ifNull(toString({d}), 'NULL')) \
             FROM {}.{view} ORDER BY {id} FORMAT TSVRaw",
            db.0
        ));
        assert_eq!(held.lines().collect::<Vec<_>>(), source(&t));
    };
    for id in 1..=3 {
        scn.insert(id);
    }
    run(&scn);
    scn.rig.load_ok(&[], &loading);
    exec(&format!("ALTER TABLE {t} {}", add("c", false)));
    scn.insert(4);
    run(&scn);
    if view == t {
        scn.update(1);
    }
    exec(&format!("ALTER TABLE {t} {}", add("d", true)));
    scn.insert(5);
    exec(&format!("UPDATE {t} SET d = NULL WHERE id = 2"));
    let check = scn.rig.cli_env(&["check"], &MINIO_ENV);
    assert!(
        check.status.success(),
        "{}",
        String::from_utf8_lossy(&check.stderr)
    );
    let doctor = scn.rig.cli_env(&["doctor"], &MINIO_ENV);
    let said = [doctor.stdout, doctor.stderr].concat();
    assert!(!String::from_utf8_lossy(&said).contains("RIVET_SOURCE_CDC_COLUMN_NOT_LOGGED"));
    run(&scn);
    same(&scn);
    scn.update(3);
    exec(&format!("UPDATE {t} SET d = 9 WHERE id = 4"));
    run(&scn);
    same(&scn);
    scn.insert(6);
    run(&scn);
    exec(&format!("ALTER TABLE {t} {}", add("e", true)));
    scn.insert(7);
    run(&scn);
    exec(&format!("ALTER TABLE {t} DROP COLUMN d"));
    scn.insert(8);
    run(&scn);
    scn.rig.load_ok(&[], &loading);
    let e = if view == t { "e" } else { "E" };
    let held = ch(&format!(
        "SELECT concat_ws(' ', toString({id}), ifNull(toString({e}), 'NULL')) FROM {}.{view} \
          ORDER BY {id} FORMAT TSVRaw",
        db.0
    ));
    assert_eq!(held, "1 7\n2 7\n3 7\n4 7\n5 7\n6 7\n7 7\n8 7");
    let gone = format!(
        "SELECT ifNull(toString({d}), 'NULL') FROM {}.{view} WHERE {id} = 8 FORMAT TSVRaw",
        db.0
    );
    assert_eq!(ch(&gone), "NULL", "row 8 never had the dropped column");
    exec(&format!(
        "ALTER TABLE {t} {}",
        add("d", true).replace("DEFAULT 7", "DEFAULT 8")
    ));
    scn.insert(9);
    exec(&format!("UPDATE {t} SET d = 9"));
    run(&scn);
    let conflict = Refused::by_code("RIVET_LOAD_TARGET_OBJECT_CONFLICT", 5);
    let said = scn
        .rig
        .refuses_twice_then(&["load"], &loading, conflict, vec![]);
    assert!(
        said.contains("was there before the source added the column of that name"),
        "{said}"
    );
    assert_eq!(ch(&gone), "NULL");
}

/// What changes a table, by the table's name.
type Statement<'a> = &'a dyn Fn(&str) -> String;

/// Two changes of a table whose earlier rows hold values the log never carried, each as its statement and what the refusal says of it, and what `state accept` says of the first.
struct Unlogged<'a> {
    changes: [(Statement<'a>, &'a str); 2],
    accepted: &'a str,
}

/// A value of its own in every earlier row stops every command, twice: first until the operator keeps what those rows hold, then until the stream is re-baselined.
fn stops_until_accepted_or_re_baselined(
    mut scn: CdcScenario,
    exec: &dyn Fn(&str),
    unlogged: Unlogged<'_>,
) {
    let t = scn.table.clone();
    let [(first, first_said), (second, second_said)] = unlogged.changes;
    for id in 1..=3 {
        scn.insert(id);
    }
    scn.rig.run_ok();
    exec(&first(&t));
    scn.insert(5);
    for command in ["check", "doctor"] {
        scn.rig
            .refuses_twice_then(&[command], &[], NOT_LOGGED, vec![]);
    }
    let goes_on = Remedy::wrong(
        "tells the drift check to go on",
        Then::Refuses(NOT_LOGGED),
        |r| {
            r.replace_export_line("on_schema_drift", "on_schema_drift: continue");
        },
    );
    let accepts = Remedy::new("run `rivet state accept", Then::DeliversTheSource, |r| {
        accept_the_earlier_rows(r, unlogged.accepted);
        exec(&format!("UPDATE {t} SET v = v + 1"));
    });
    let said =
        scn.rig
            .refuses_twice_and_walks_out(&["run"], &[], NOT_LOGGED, vec![goes_on, accepts]);
    assert!(said.to_lowercase().contains(first_said), "{said}");
    exec(&second(&t));
    scn.insert(6);
    let said = scn
        .rig
        .refuses_twice_then(&["run"], &[], NOT_LOGGED, vec![]);
    assert!(
        said.contains(REBASELINE_REMEDY) && said.to_lowercase().contains(second_said),
        "{said}"
    );
    follow_rebaseline_remedy(&mut scn.rig, true);
    scn.insert(7);
    scn.rig.run_ok();
}

/// [`stops_until_accepted_or_re_baselined`] over two columns `add` gives a table with a value of its own in every row.
fn stops_at_two_added_columns(
    scn: CdcScenario,
    exec: &dyn Fn(&str),
    add: &dyn Fn(&str, &str) -> String,
) {
    let unlogged = Unlogged {
        changes: [
            (&|t| add(t, "d"), "has column(s) d this stream"),
            (&|t| add(t, "e"), "has column(s) e this stream"),
        ],
        accepted: NULL_STAYS,
    };
    stops_until_accepted_or_re_baselined(scn, exec, unlogged);
}

/// A default added while a run is open: that run goes on past it, and ClickHouse holds the value, its last space too, in the rows the run read before.
fn an_open_run_takes_the_added_default(mut scn: CdcScenario, db: &Db, exec: &dyn Fn(&str)) {
    let add = format!(
        "ALTER TABLE {} ADD COLUMN c VARCHAR(16) DEFAULT 'none '",
        scn.table
    );
    let (out, said) = run_while_a_column_is_added(&mut scn, exec, &add);
    assert!(out.status.success(), "{said}");
    scn.rig
        .replace_cdc_line("until_current", "until_current: true");
    scn.rig.run_ok();
    load(&scn.rig);
    let held = ch(&format!(
        "SELECT concat_ws(' ', toString(id), ifNull(c, 'NULL')) FROM {}.{} ORDER BY id FORMAT TSVRaw",
        db.0, scn.table
    ));
    assert_eq!(held, "1 none \n2 none \n3 none \n4 four\n5 five");
}

/// SQL Server: the capture instance goes on without a word over a column dropped and added again under its name, so the run stops, twice, until the capture is enabled again and the stream re-baselined.
fn a_column_added_under_a_dropped_name_stops_the_capture_instance(mut scn: CdcScenario) {
    scn.insert(1);
    scn.settle();
    scn.rig.run_ok();
    let t = scn.table.clone();
    mssql_cdc_exec(&format!("ALTER TABLE dbo.{t} DROP COLUMN w"));
    mssql_cdc_exec(&format!(
        "ALTER TABLE dbo.{t} ADD w VARCHAR(16) NOT NULL DEFAULT 'new'"
    ));
    let prerequisite = Refused::by_code("RIVET_SOURCE_CDC_PREREQUISITE", 1);
    let said = scn
        .rig
        .refuses_twice_then(&["run"], &[], prerequisite, vec![]);
    assert!(said.contains("dropped and added again"), "{said}");
    let again = format!("{t}_again");
    enable_cdc(&t, &again);
    let _second = MssqlCdcTable {
        table: t.clone(),
        ci: again.clone(),
    };
    scn.rig
        .replace_cdc_line("capture_instance", &format!("capture_instance: {again}"));
    let gone = Refused::by_code("RIVET_SOURCE_CDC_LOG_GAP", 5);
    scn.rig.refuses_twice_then(&["run"], &[], gone, vec![]);
    follow_rebaseline_remedy(&mut scn.rig, true);
}

/// How the columns of one engine move and are read back.
#[derive(Clone, Copy)]
struct Moving<'a> {
    db: &'a Db,
    /// Runs statements parted by `;`.
    exec: &'a dyn Fn(&str),
    /// The first column of every row a query answers with, `||` joining two texts in it.
    rows: &'a dyn Fn(&str) -> Vec<String>,
    /// The type a value is cast to for its text.
    text: &'a str,
    /// The columns of a table whose `w` moves.
    cols: &'a str,
    /// The type change that writes the values of `w` anew.
    rewrite: &'a str,
    /// A scenario of this label over these columns, shaped before its first run.
    scn: &'a dyn Fn(&str, &str, Shape<'_>) -> CdcScenario,
    /// Whether a run can stay open while a column moves.
    stays_open: bool,
}

/// What a scenario's rig is made into before its first run.
type Shape<'a> = &'a dyn Fn(Rig, &str) -> Rig;

/// The rows of a table and of its ClickHouse table, whose columns are `cols` by now, are the same.
fn loaded_table_equals_the_source(scn: &CdcScenario, cols: &[&str], on: Moving<'_>) {
    load(&scn.rig);
    let t = &scn.table;
    let (view, is_upper) = match *t == t.to_uppercase() {
        true => (format!("RIVET_{t}"), true),
        false => (t.clone(), false),
    };
    let stored = |c: &str| match is_upper {
        true => c.to_uppercase(),
        false => c.to_string(),
    };
    let held: Vec<String> = cols
        .iter()
        .map(|c| format!("ifNull(toString({}), 'NULL')", stored(c)))
        .collect();
    let held = ch(&format!(
        "SELECT concat_ws(' ', {}) FROM {}.{view} ORDER BY {} FORMAT TSVRaw",
        held.join(", "),
        on.db.0,
        stored("id")
    ));
    let want: Vec<String> = cols
        .iter()
        .map(|c| format!("COALESCE(CAST({c} AS {}), 'NULL')", on.text))
        .collect();
    let want = (on.rows)(&format!(
        "SELECT {} FROM {t} ORDER BY id",
        want.join(" || ' ' || ")
    ));
    assert_eq!(held.lines().collect::<Vec<_>>(), want, "{cols:?}");
}

/// A renamed column holds its values in the rows not changed since: read by a run between the renames or not, loaded or not, its old name taken by a new column, no row changed after it, and its own fill kept.
fn a_rename_reaches_the_earlier_rows(mut scn: CdcScenario, on: Moving<'_>) {
    let t = scn.table.clone();
    let exec = on.exec;
    let alter = |what: &str| exec(&format!("ALTER TABLE {t} {what}"));
    for id in 1..=3 {
        scn.insert(id);
    }
    exec(&format!("UPDATE {t} SET w = 'one'"));
    scn.rig.run_ok();
    loaded_table_equals_the_source(&scn, &["id", "v", "w"], on);
    exec(&format!("UPDATE {t} SET w = 'late' WHERE id = 2"));
    scn.rig.run_ok();
    alter("RENAME COLUMN w TO x");
    exec(&format!("UPDATE {t} SET x = 'new' WHERE id = 3"));
    scn.rig.run_ok();
    alter("RENAME COLUMN x TO y");
    alter("ADD w NUMERIC(9) DEFAULT 7");
    scn.insert(4);
    scn.rig.run_ok();
    loaded_table_equals_the_source(&scn, &["id", "v", "y", "w"], on);
    alter("RENAME COLUMN w TO q");
    scn.rig.run_ok();
    loaded_table_equals_the_source(&scn, &["id", "v", "y", "q"], on);
    scn.insert(5);
    exec(&format!("UPDATE {t} SET y = 'last' WHERE id = 1"));
    scn.rig.run_ok();
    loaded_table_equals_the_source(&scn, &["id", "v", "y", "q"], on);
}

/// A column renamed while a run is open: the rows that run read before the rename and those after it stand under the new name.
fn an_open_run_takes_the_new_name(mut scn: CdcScenario, on: Moving<'_>) {
    let t = scn.table.clone();
    let (child, _) = park_an_open_run(&mut scn);
    (on.exec)(&format!("ALTER TABLE {t} RENAME COLUMN v TO x"));
    for id in 4..=5 {
        (on.exec)(&insert_into(&t, "id, x", &format!("{id}, {id}")));
    }
    let out = child.wait_with_output().expect("reap the open run");
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    scn.rig
        .replace_cdc_line("until_current", "until_current: true");
    scn.rig.run_ok();
    loaded_table_equals_the_source(&scn, &["id", "x"], on);
}

/// A column dropped and added again under its name stops the stream, and so does a type change that writes the values of every row anew.
fn a_replaced_or_rewritten_column_stops(scn: CdcScenario, on: Moving<'_>) {
    let replaced =
        |t: &str| format!("ALTER TABLE {t} DROP COLUMN w; ALTER TABLE {t} ADD w VARCHAR(16)");
    let rewritten = |t: &str| format!("ALTER TABLE {t} {}", on.rewrite);
    let unlogged = Unlogged {
        changes: [
            (
                &replaced,
                "column `w` stands under a name another column had",
            ),
            (
                &rewritten,
                "column `w` was altered and the values of every row were written anew",
            ),
        ],
        accepted: "every row not changed since keeps what it held",
    };
    stops_until_accepted_or_re_baselined(scn, on.exec, unlogged);
}

/// Run `q` on the CDC PostgreSQL server.
fn pg_exec(q: &str) {
    postgres::Client::connect(postgres_cdc_url(), postgres::NoTls)
        .and_then(|mut c| c.batch_execute(q))
        .expect(q);
}

/// A renamed column is carried, between runs and under an open one, and a replaced or rewritten column stops the stream.
fn a_moved_column_is_carried_or_stops(on: Moving<'_>) {
    let loaded = |r: Rig, table: &str| {
        let mut rig = into_clickhouse(r, on.db);
        if table == table.to_uppercase() {
            let line = load_line(CLICKHOUSE_HTTP_URL.get(), on.db, "");
            rig.set_top_line(&line.replace("pk: [id]", "pk: auto"));
        }
        rig
    };
    a_rename_reaches_the_earlier_rows((on.scn)("mv_name", on.cols, &loaded), on);
    if on.stays_open {
        let open = |r: Rig, _: &str| into_clickhouse(equal_arity_shape(r), on.db);
        let plain = "id BIGINT PRIMARY KEY, v BIGINT";
        an_open_run_takes_the_new_name((on.scn)("mv_open", plain, &open), on);
    }
    let baselined = |r: Rig, _: &str| r.cdc("initial: snapshot").export_line(DRIFT_WARN);
    a_replaced_or_rewritten_column_stops((on.scn)("mv_stop", on.cols, &baselined), on);
}

/// [`a_moved_column_is_carried_or_stops`] on the source `kind`, a PostgreSQL scenario over the slot `slot` gives it.
fn columns_move_on(kind: SourceType, db: &Db, slot: fn(CdcScenario) -> CdcScenario) {
    const COLS: &str = "id BIGINT PRIMARY KEY, v BIGINT, w VARCHAR(16)";
    match LiveSource::of(kind) {
        LiveSource::Sql(SqlEngine::Pg) => a_moved_column_is_carried_or_stops(Moving {
            db,
            exec: &pg_exec,
            rows: &|q| {
                let rows = postgres::Client::connect(postgres_cdc_url(), postgres::NoTls)
                    .and_then(|mut c| c.query(q, &[]))
                    .expect(q);
                rows.iter().map(|r| r.get(0)).collect()
            },
            text: "VARCHAR",
            cols: COLS,
            rewrite: "ALTER COLUMN w TYPE VARCHAR(16) USING upper(w) || '!'",
            scn: &|label, cols, shape| slot(CdcScenario::pg_with(label, cols, shape)),
            stays_open: true,
        }),
        LiveSource::Sql(SqlEngine::Mysql) => a_moved_column_is_carried_or_stops(Moving {
            db,
            exec: &|q| {
                for q in q.split("; ") {
                    cdc_conn().query_drop(q).expect(q);
                }
            },
            rows: &|q| {
                let mut conn = cdc_conn();
                conn.query_drop("SET sql_mode = 'PIPES_AS_CONCAT'")
                    .and_then(|()| conn.query(q))
                    .expect(q)
            },
            text: "CHAR",
            cols: COLS,
            rewrite: "MODIFY COLUMN w CHAR(16)",
            scn: &|label, cols, shape| CdcScenario::mysql_with(label, cols, shape),
            stays_open: true,
        }),
        #[cfg(feature = "oracle")]
        LiveSource::Sql(SqlEngine::Oracle) => a_moved_column_is_carried_or_stops(Moving {
            db,
            exec: &|q| q.split("; ").for_each(ora_exec),
            rows: &|q| ora_text_rows(q).into_iter().flatten().flatten().collect(),
            text: "VARCHAR2(64)",
            cols: "id NUMBER(18) PRIMARY KEY, v NUMBER(18), w VARCHAR2(16)",
            rewrite: "MODIFY w CHAR(16)",
            scn: &|label, cols, shape| CdcScenario::oracle_cols_with(label, cols, shape),
            stays_open: false,
        }),
        LiveSource::Sql(SqlEngine::Mssql) | LiveSource::Mongo => {
            panic!("{kind:?} renames no captured column")
        }
    }
}

/// The CDC row `cdc_added_column_the_server_fills` on the source `kind`. Fix cell of #1951 (postgres, mysql, mssql).
fn an_added_column_the_server_fills_reaches_the_earlier_rows(kind: SourceType) {
    const COLS: &str = "id BIGINT PRIMARY KEY, v BIGINT";
    let add = |name: &str, filled: bool| {
        let default = if filled { " DEFAULT 7" } else { "" };
        format!("ADD COLUMN {name} INT{default}")
    };
    needs_stream::<(ClickHouse, FakeGcs, Minio)>(kind);
    ensure_gcs_bucket(BUCKET);
    ensure_minio_bucket(S3_BUCKET);
    let db = Db::new("rivet_added");
    let line = load_line(
        CLICKHOUSE_HTTP_URL.get(),
        &db,
        ", named_collection: rivet_stand_minio",
    );
    let baselined = |r: Rig, _: &str| r.cdc("initial: snapshot").export_line(DRIFT_WARN);
    let loaded = |r: Rig, _: &str| on_s3(r.cdc("initial: snapshot")).top_line(&line);
    let open = |r: Rig, _: &str| into_clickhouse(equal_arity_shape(r), &db);
    match LiveSource::of(kind) {
        LiveSource::Sql(SqlEngine::Pg) => {
            let connect = || postgres::Client::connect(postgres_cdc_url(), postgres::NoTls);
            let exec = pg_exec;
            let source = |t: &str| {
                let q = format!(
                    "SELECT concat_ws(' ', id, coalesce(c::text, 'NULL'), coalesce(d::text, 'NULL')) \
                     FROM {t} ORDER BY id"
                );
                let rows = connect().and_then(|mut c| c.query(&q, &[])).expect(&q);
                rows.iter().map(|r| r.get(0)).collect()
            };
            let per_row = |t: &str, name: &str| {
                format!("ALTER TABLE {t} ADD COLUMN {name} DOUBLE PRECISION DEFAULT random()")
            };
            let over: [fn(CdcScenario) -> CdcScenario; 2] = [|s| s, CdcScenario::on_text_slot];
            let on = |slot: fn(CdcScenario) -> CdcScenario| {
                let scn = slot(CdcScenario::pg_with("add_dflt_pg", COLS, loaded));
                a_default_reaches_the_earlier_rows(scn, &db, &exec, &add, &source);
                let scn = slot(CdcScenario::pg_with("add_rows_pg", COLS, baselined));
                stops_at_two_added_columns(scn, &exec, &per_row);
                let scn = slot(CdcScenario::pg_with("hot_dflt_pg", COLS, open));
                an_open_run_takes_the_added_default(scn, &db, &exec);
            };
            std::thread::scope(|threads| {
                for slot in over {
                    let (on, db) = (&on, &db);
                    threads.spawn(move || on(slot));
                    threads.spawn(move || columns_move_on(kind, db, slot));
                }
            });
        }
        LiveSource::Sql(SqlEngine::Mysql) => {
            let exec = |q: &str| cdc_conn().query_drop(q).expect(q);
            let source = |t: &str| {
                let q = format!(
                    "SELECT concat_ws(' ', id, ifnull(c, 'NULL'), ifnull(d, 'NULL')) FROM {t} ORDER BY id"
                );
                cdc_conn().query(&q).expect(&q)
            };
            std::thread::scope(|threads| {
                threads.spawn(|| columns_move_on(kind, &db, |s| s));
                let scn = CdcScenario::mysql_with("add_dflt_my", COLS, loaded);
                a_default_reaches_the_earlier_rows(scn, &db, &exec, &add, &source);
                let scn = CdcScenario::mysql_with("add_rows_my", COLS, baselined);
                let per_row = |t: &str, name: &str| {
                    format!("ALTER TABLE {t} ADD COLUMN {name} BIGINT AS (id * 2) STORED")
                };
                stops_at_two_added_columns(scn, &exec, &per_row);
                let mut without_process = None;
                let mut scn = CdcScenario::mysql_with("drop_dflt_my", COLS, |r, t| {
                    let user = without_process.insert(GrantUser::whole_table(t));
                    r.source_url(&user.url()).export_line(DRIFT_WARN)
                });
                scn.rig.run_ok();
                scn.insert(1);
                scn.rig.run_ok();
                let t = scn.table.clone();
                exec(&format!(
                    "ALTER TABLE {t} ADD COLUMN c BIGINT, ALGORITHM=COPY"
                ));
                let check = scn.rig.cli(&["check"]);
                assert!(check.status.success(), "a rebuilt table holds NULL in c");
                exec(&format!(
                    "ALTER TABLE {t} ADD COLUMN d BIGINT DEFAULT 7, ALGORITHM=COPY"
                ));
                exec(&format!("ALTER TABLE {t} ALTER COLUMN d DROP DEFAULT"));
                scn.rig
                    .refuses_twice_then(&["check"], &[], NOT_LOGGED, vec![]);
                let scn = CdcScenario::mysql_with("hot_dflt_my", COLS, open);
                an_open_run_takes_the_added_default(scn, &db, &exec);
            });
        }
        LiveSource::Sql(SqlEngine::Mssql) => {
            let mut scn = CdcScenario::mssql_with("add_dflt_ms", COLS, baselined);
            scn.insert(1);
            scn.settle();
            scn.rig.run_ok();
            mssql_cdc_exec(&format!(
                "ALTER TABLE dbo.{} ADD d INT NOT NULL DEFAULT 7",
                scn.table
            ));
            let prerequisite = Refused::by_code("RIVET_SOURCE_CDC_PREREQUISITE", 1);
            scn.rig
                .refuses_twice_then(&["run"], &[], prerequisite, vec![]);
            let cols = "id BIGINT PRIMARY KEY, v BIGINT, w VARCHAR(16)";
            a_column_added_under_a_dropped_name_stops_the_capture_instance(
                CdcScenario::mssql_with("mv_stop_ms", cols, baselined),
            );
        }
        #[cfg(feature = "oracle")]
        LiveSource::Sql(SqlEngine::Oracle) => {
            let add = |name: &str, filled: bool| {
                let default = if filled { "7" } else { "NULL" };
                format!("ADD ({name} NUMBER(9) DEFAULT {default})")
            };
            let source = |t: &str| {
                let rows = ora_text_rows(&format!(
                    "SELECT id || ' ' || NVL(TO_CHAR(c), 'NULL') || ' ' || NVL(TO_CHAR(d), 'NULL') \
                       FROM {t} ORDER BY id"
                ));
                rows.into_iter().flatten().flatten().collect()
            };
            let loaded = |r: Rig, t: &str| {
                let mut rig = loaded(r, t);
                rig.set_top_line(&line.replace("pk: [id]", "pk: auto"));
                rig
            };
            std::thread::scope(|threads| {
                threads.spawn(|| columns_move_on(kind, &db, |s| s));
                let scn = CdcScenario::oracle_with("add_dflt_or", loaded);
                a_default_reaches_the_earlier_rows(scn, &db, &ora_exec, &add, &source);
                let scn = CdcScenario::oracle_with("add_rows_or", baselined);
                stops_at_two_added_columns(scn, &ora_exec, &|t, name| {
                    format!("ALTER TABLE {t} ADD ({name} RAW(16) DEFAULT SYS_GUID())")
                });
            });
        }
        LiveSource::Mongo => {
            let mut scn = CdcScenario::mongo_with("add_dflt_mo", |r, _| r);
            scn.rig.run_ok();
            scn.insert(1);
            scn.insert(2);
            scn.update(1);
            scn.update(2);
            scn.rig.run_ok();
            let docs = delivered_documents(&read_all_parts(&scn.rig.out_dir()));
            assert_eq!(
                docs.len(),
                4,
                "every document filled later is a change: {docs:?}"
            );
        }
    }
}

/// A PostgreSQL type of the CDC database, dropped with this.
struct CdcPgType(String);

impl Drop for CdcPgType {
    fn drop(&mut self) {
        let dropped = postgres::Client::connect(postgres_cdc_url(), postgres::NoTls)
            .and_then(|mut c| c.batch_execute(&format!("DROP TYPE IF EXISTS {} CASCADE", self.0)));
        if let Err(e) = dropped {
            eprintln!("type {} is left: {e}", self.0);
        }
    }
}

/// A text column turned into an enum that lacks the label an earlier change wrote: the change is refused by name on every run, and one that holds the label only as the row's old value is delivered.
fn a_label_the_enum_lacks_is_refused_by_name_and_passes_as_an_old_value() {
    for old_value_only in [false, true] {
        let mut scn = CdcScenario::pg("label_gone_pg", "id BIGINT PRIMARY KEY, v VARCHAR(16)");
        let t = scn.table.clone();
        let mood = CdcPgType(unique_name("label_gone_mood"));
        scn.sql(&format!("CREATE TYPE {} AS ENUM ('sad')", mood.0));
        scn.sql(&format!("ALTER TABLE {t} REPLICA IDENTITY FULL"));
        scn.sql(&insert_into(&t, "id, v", "1, 'glad'"));
        if old_value_only {
            scn.rig.run_ok();
        }
        scn.sql(&format!("UPDATE {t} SET v = 'sad' WHERE id = 1"));
        let to_enum = "ALTER COLUMN {c} TYPE {t} USING {c}::{t}";
        scn.sql(&retype(to_enum, &t, "v", &mood.0));
        accepts_what_no_log_tells(&mut scn.rig);
        if old_value_only {
            scn.rig.run_ok();
            let mut cells = delivered_cells(&read_all_parts(&scn.rig.out_dir()), "v");
            cells.sort();
            let want = ["glad", "sad"].map(|v| ("1".to_string(), v.to_string()));
            assert_eq!(cells, want, "both changes, once each");
            continue;
        }
        for _ in 0..2 {
            let refused = scn.rig.run();
            assert_refused(
                &refused,
                Refused::by_code("RIVET_SOURCE_CDC_CELL_UNSUPPORTED", 5),
            );
            let said = String::from_utf8_lossy(&refused.stderr).into_owned();
            assert!(said.contains("v (written as character varying"), "{said}");
        }
    }
}

/// Row 2 is written after `after` was run on a table `made` by its own statements; the stream reads on and both rows hold the default of the column nobody altered.
fn the_neighbour_reads_on(mut scn: CdcScenario, exec: &dyn Fn(&str), made: &[&str], after: &str) {
    let t = scn.table.clone();
    scn.insert(1);
    for q in made {
        exec(&q.replace("{t}", &t));
    }
    scn.settle();
    scn.rig.run_ok();
    exec(&after.replace("{t}", &t));
    scn.insert(2);
    scn.settle();
    scn.rig.run_ok();
    let mut parts = read_all_parts(&scn.rig.out_dir().join("snapshot"));
    parts.extend(read_all_parts(&scn.rig.out_dir()));
    let d = if t == t.to_uppercase() { "D" } else { "d" };
    let mut cells = delivered_cells(&parts, d);
    cells.sort();
    cells.dedup();
    let want = ["1", "2"].map(|id| (id.to_string(), "7".to_string()));
    assert_eq!(cells, want, "after `{after}`");
}

/// The cells of the column `d` in the baseline and in the change files of `scn`, NULLs as an empty text.
fn cells_of_d(scn: &CdcScenario) -> Vec<(String, String)> {
    let mut parts = read_all_parts(&scn.rig.out_dir().join("snapshot"));
    parts.extend(read_all_parts(&scn.rig.out_dir()));
    let rows: usize = parts.iter().map(|b| b.num_rows()).sum();
    let mut cells = delivered_cells(&parts, "d");
    assert_eq!(cells.len(), rows, "a delivered row has no value in `d`");
    cells.sort();
    cells.dedup();
    cells
}

/// A PostgreSQL scenario that takes a baseline, over each kind of slot.
fn baselined_over_each_slot(label: &str) -> Vec<CdcScenario> {
    let over: [fn(CdcScenario) -> CdcScenario; 2] = [CdcScenario::on_text_slot, |s| s];
    let shape = |r: Rig, _: &str| r.cdc("initial: snapshot").export_line(DRIFT_WARN);
    over.map(|slot| {
        slot(CdcScenario::pg_with(
            label,
            "id BIGINT PRIMARY KEY, v INT",
            shape,
        ))
    })
    .into_iter()
    .collect()
}

/// A change made before the baseline on a slot older than it is not written over the baseline's row. Fix cell of #2151.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_change_older_than_the_baseline_is_not_written_over_it_postgres() {
    let (_postgres_cdc, _duckdb) = needs::<(PostgresCdc, DuckDb)>();
    for mut scn in baselined_over_each_slot("old_change_pg") {
        let t = scn.table.clone();
        scn.insert(1);
        pg_exec(&format!("ALTER TABLE {t} ADD COLUMN d INT DEFAULT 7"));
        scn.rig.run_ok();
        assert_eq!(cells_of_d(&scn), [("1".to_string(), "7".to_string())]);
        scn.insert(2);
        scn.rig.run_ok();
        let want = ["1", "2"].map(|id| (id.to_string(), "7".to_string()));
        assert_eq!(
            cells_of_d(&scn),
            want,
            "the stream goes on after the baseline"
        );
    }
}

/// The re-baseline that a stop for an unlogged column prescribes delivers every value of the column. Fix cell of #2151.
#[test]
#[ignore = "live: requires docker compose stand"]
fn the_rebaseline_after_an_unlogged_column_delivers_its_values_postgres() {
    let (_postgres_cdc, _duckdb) = needs::<(PostgresCdc, DuckDb)>();
    for mut scn in baselined_over_each_slot("old_rebase_pg") {
        let t = scn.table.clone();
        scn.insert(1);
        scn.insert(2);
        scn.rig.run_ok();
        pg_exec(&format!("UPDATE {t} SET v = 20 WHERE id = 2"));
        pg_exec(&format!(
            "ALTER TABLE {t} ADD COLUMN d TEXT NOT NULL DEFAULT gen_random_uuid()::text"
        ));
        let said = scn.rig.run_expect_fail();
        assert!(
            said.contains("[RIVET_SOURCE_CDC_COLUMN_NOT_LOGGED]"),
            "{said}"
        );
        follow_rebaseline_remedy(&mut scn.rig, true);
        let ids: Vec<String> = cells_of_d(&scn).into_iter().map(|(id, _)| id).collect();
        assert_eq!(ids, ["1", "2"], "one value for each row");
    }
}

/// A baseline broken off after its first chunk keeps the slot where it stood: a delete of a row it had read is delivered.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_broken_off_baseline_keeps_the_changes_made_since_postgres() {
    let _postgres_cdc = needs::<PostgresCdc>();
    for checkpoint in [true, false] {
        let recipe = |r: Rig, t: &str| {
            let r = r
                .cdc("backfill: auto")
                .also_batch_export("baseline", t, "chunked")
                .also_export_line("chunk_column: id")
                .also_export_line("chunk_size: 1");
            r.also_export_line(&format!("chunk_checkpoint: {checkpoint}"))
        };
        let mut scn = CdcScenario::pg_with("half_base_pg", "id BIGINT PRIMARY KEY, v INT", recipe);
        let t = scn.table.clone();
        for id in 1..=3 {
            scn.insert(id);
        }
        let at = if checkpoint {
            "after_chunk_complete:0"
        } else {
            "after_file_write"
        };
        let crash = scn.rig.run_args_env(&[], &[("RIVET_TEST_PANIC_AT", at)]);
        assert!(!crash.status.success(), "the crash run must not exit 0");
        assert!(total_parquet_rows(&scn.rig.out_dir().join("snapshot")) > 0);
        pg_exec(&format!("DELETE FROM {t} WHERE id = 1"));
        scn.rig.run_ok();
        let changes = read_all_parts(&scn.rig.out_dir());
        let deleted = delivered_cells(&changes, "__op");
        assert!(
            deleted.contains(&("1".to_string(), "delete".to_string())),
            "the delete made after the broken-off baseline: {deleted:?}"
        );
    }
}

/// The CDC row `cdc_neighbour_of_a_retyped_column` on the source `kind`.
fn a_neighbour_of_a_retyped_column_reads_on(kind: SourceType) {
    const COLS: &str = "id BIGINT PRIMARY KEY, v INT";
    needs_stream::<()>(kind);
    let baselined = |r: Rig, _: &str| r.cdc("initial: snapshot").export_line(DRIFT_WARN);
    match LiveSource::of(kind) {
        LiveSource::Sql(SqlEngine::Pg) => {
            let over: [fn(CdcScenario) -> CdcScenario; 2] = [CdcScenario::on_text_slot, |s| s];
            for slot in over {
                for after in [
                    "ALTER TABLE {t} ALTER COLUMN v TYPE BIGINT",
                    "VACUUM FULL {t}",
                ] {
                    the_neighbour_reads_on(
                        slot(CdcScenario::pg_with("near_type_pg", COLS, baselined)),
                        &pg_exec,
                        &["ALTER TABLE {t} ADD COLUMN d INT DEFAULT 7"],
                        after,
                    );
                }
            }
        }
        LiveSource::Sql(SqlEngine::Mysql) => the_neighbour_reads_on(
            CdcScenario::mysql_with("near_type_my", COLS, baselined),
            &|q| cdc_conn().query_drop(q).expect(q),
            &["ALTER TABLE {t} ADD COLUMN d INT DEFAULT 7"],
            "ALTER TABLE {t} MODIFY COLUMN v BIGINT",
        ),
        LiveSource::Sql(SqlEngine::Mssql) => the_neighbour_reads_on(
            CdcScenario::mssql_with(
                "near_type_ms",
                &format!("{COLS}, d INT DEFAULT 7"),
                baselined,
            ),
            &|q| mssql_cdc_exec(q),
            &[],
            "ALTER TABLE dbo.{t} ALTER COLUMN v BIGINT",
        ),
        #[cfg(feature = "oracle")]
        LiveSource::Sql(SqlEngine::Oracle) => the_neighbour_reads_on(
            CdcScenario::oracle_cols_with(
                "near_type_or",
                "id NUMBER(18) PRIMARY KEY, v NUMBER(9)",
                baselined,
            ),
            &|q| ora_exec(q),
            &["ALTER TABLE {t} ADD (d NUMBER(9) DEFAULT 7)"],
            "ALTER TABLE {t} MODIFY (v NUMBER(18))",
        ),
        LiveSource::Mongo => mongo_carries_each_value_as_written("near_type_mo"),
    }
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_added_column_the_server_fills_reaches_the_earlier_rows_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_added_column_the_server_fills_reaches_the_earlier_rows(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_added_column_the_server_fills_reaches_the_earlier_rows_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_added_column_the_server_fills_reaches_the_earlier_rows(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_added_column_the_server_fills_reaches_the_earlier_rows_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_added_column_the_server_fills_reaches_the_earlier_rows(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_added_column_the_server_fills_reaches_the_earlier_rows_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_added_column_the_server_fills_reaches_the_earlier_rows(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_added_column_the_server_fills_reaches_the_earlier_rows_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    an_added_column_the_server_fills_reaches_the_earlier_rows(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_retyped_while_a_run_is_open_lands_as_written_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_column_retyped_while_a_run_is_open_lands_as_written(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_retyped_while_a_run_is_open_lands_as_written_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_column_retyped_while_a_run_is_open_lands_as_written(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_retyped_while_a_run_is_open_lands_as_written_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_column_retyped_while_a_run_is_open_lands_as_written(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_retyped_while_a_run_is_open_lands_as_written_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_column_retyped_while_a_run_is_open_lands_as_written(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_retyped_while_a_run_is_open_lands_as_written_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_column_retyped_while_a_run_is_open_lands_as_written(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_value_written_before_a_type_change_lands_as_written_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_value_written_before_a_type_change_lands_as_written(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_value_written_before_a_type_change_lands_as_written_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_value_written_before_a_type_change_lands_as_written(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_value_written_before_a_type_change_lands_as_written_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_value_written_before_a_type_change_lands_as_written(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_value_written_before_a_type_change_lands_as_written_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_value_written_before_a_type_change_lands_as_written(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_value_written_before_a_type_change_lands_as_written_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_value_written_before_a_type_change_lands_as_written(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_neighbour_of_a_retyped_column_reads_on_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_neighbour_of_a_retyped_column_reads_on(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_neighbour_of_a_retyped_column_reads_on_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_neighbour_of_a_retyped_column_reads_on(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_neighbour_of_a_retyped_column_reads_on_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_neighbour_of_a_retyped_column_reads_on(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_neighbour_of_a_retyped_column_reads_on_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_neighbour_of_a_retyped_column_reads_on(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_neighbour_of_a_retyped_column_reads_on_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_neighbour_of_a_retyped_column_reads_on(SourceType::Mongo)
}

// @generated end
