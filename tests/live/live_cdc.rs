//! Live CDC regression — locks the invariants the CDC build kept getting wrong.

use crate::common::MysqlCdcTable as Table;
use crate::common::need::*;
use crate::common::*;
use crate::live_cdc_batch_values::ungraded;
use mysql::prelude::Queryable;
use rivet::config::SourceType;

fn conn() -> mysql::PooledConn {
    mysql::Pool::new(mysql_cdc_url())
        .expect("mysql pool")
        .get_conn()
        .expect("mysql conn")
}

/// The CDC rig for this file — ONE builder behind both accessors below.
fn cdc_rig(tbl: &str, ckpt: &std::path::Path, out: &std::path::Path) -> Rig {
    Rig::mysql_cdc(tbl)
        .checkpoint_path(ckpt.to_path_buf())
        .dest_path(out.to_path_buf())
}

/// Config PATH in a CALLER-owned dir, via [`Rig::config_in`].
fn cdc_config(
    d: &tempfile::TempDir,
    tbl: &str,
    ckpt: &std::path::Path,
    out: &std::path::Path,
) -> std::path::PathBuf {
    cdc_rig(tbl, ckpt, out).config_in(d.path())
}

/// Template-equivalence golden.
#[test]
fn rig_renders_the_exact_legacy_cdc_template() {
    let yaml = Rig::mysql_cdc("t1")
        .export_named("t1")
        .checkpoint_path("/tmp/ck".into())
        .dest_path("/tmp/o".into())
        .yaml();
    let legacy = format!(
        "source: {{ type: mysql, url: \"{}\" }}\nexports:\n  - name: t1\n    table: t1\n    mode: cdc\n    format: parquet\n    cdc: {{ until_current: true, checkpoint: \"/tmp/ck\", server_id: {} }}\n    destination: {{ type: local, path: \"/tmp/o\" }}\n",
        mysql_cdc_url(),
        server_id_for("t1"),
    );
    assert_eq!(
        yaml, legacy,
        "the rig must not drift from the proven template"
    );
}

/// The single `.parquet` part written under `dir` (CDC + batch each write one for these small fixtures).
fn find_parquet_part(dir: &std::path::Path) -> std::path::PathBuf {
    std::fs::read_dir(dir)
        .unwrap()
        .filter_map(|e| e.ok().map(|e| e.path()))
        .find(|p| p.extension().is_some_and(|x| x == "parquet"))
        .expect("a .parquet part")
}

/// `(column, Arrow type)` for the part.
fn parquet_fields(dir: &std::path::Path) -> Vec<(String, arrow::datatypes::DataType)> {
    let f = std::fs::File::open(find_parquet_part(dir)).unwrap();
    let b = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(f).unwrap();
    b.schema()
        .fields()
        .iter()
        .map(|f| (f.name().clone(), f.data_type().clone()))
        .collect()
}

/// The single string value under `col` in the part.
fn parquet_one_string(dir: &std::path::Path, col: &str) -> String {
    use arrow::array::{Array, StringArray};
    let f = std::fs::File::open(find_parquet_part(dir)).unwrap();
    let mut r = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(f)
        .unwrap()
        .build()
        .unwrap();
    let batch = r.next().expect("a row").unwrap();
    let idx = batch.schema().index_of(col).expect("column present");
    let arr = batch
        .column(idx)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("string column");
    arr.value(0).to_string()
}

fn full_config(d: &tempfile::TempDir, tbl: &str, out: &std::path::Path) -> std::path::PathBuf {
    full_rig(tbl, out, "parquet").config_in(d.path())
}

/// The `<tbl>_batch` table-form full export against a Postgres `url`.
fn pg_full_rig(tbl: &str, url: &str, out: &std::path::Path) -> Rig {
    Rig::pg_batch(tbl)
        .export_named(&format!("{tbl}_batch"))
        .source_url(url)
        .dest_path(out.to_path_buf())
}

/// The `<tbl>_batch` SELECT-* full export against the CDC MySQL.
fn full_rig(tbl: &str, out: &std::path::Path, format: &'static str) -> Rig {
    Rig::mysql_batch(&format!("{tbl}_batch"))
        .query(&format!("SELECT * FROM {tbl}"))
        .source_url(mysql_cdc_url())
        .with_format(format)
        .dest_path(out.to_path_buf())
}

#[test]
#[ignore = "live: requires docker compose mysql (binlog ROW + REPLICATION grant)"]
fn cdc_column_types_match_a_batch_full_export() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("rivet_cdc_types");
    let _drop = Table(tbl.clone());
    let mut c = conn();
    c.query_drop(format!(
        "CREATE TABLE {tbl} (id INT PRIMARY KEY, amount DECIMAL(10,2), n BIGINT, meta JSON)"
    ))
    .unwrap();
    c.query_drop(format!(
        r#"INSERT INTO {tbl} VALUES (1, 12.34, 9000000000, '{{"k":1}}')"#
    ))
    .unwrap();

    let ckpt = d.path().join("cdc.ckpt");
    Rig::mysql_cdc(&tbl)
        .checkpoint_path(ckpt.clone())
        .pin_binlog_here();
    c.query_drop(format!(
        r#"INSERT INTO {tbl} VALUES (2, 56.78, 9000000001, '{{"k":2}}')"#
    ))
    .unwrap();

    let cdc_out = d.path().join("cdc");
    let batch_out = d.path().join("batch");
    std::fs::create_dir_all(&cdc_out).unwrap();
    std::fs::create_dir_all(&batch_out).unwrap();
    run_rivet_ok(&cdc_config(&d, &tbl, &ckpt, &cdc_out));
    run_rivet_ok(&full_config(&d, &tbl, &batch_out));

    let cdc: std::collections::HashMap<_, _> = parquet_fields(&cdc_out).into_iter().collect();
    for (name, batch_ty) in parquet_fields(&batch_out) {
        let cdc_ty = cdc
            .get(&name)
            .unwrap_or_else(|| panic!("cdc output is missing source column {name}"));
        assert_eq!(
            cdc_ty, &batch_ty,
            "column {name}: cdc type {cdc_ty:?} must match batch type {batch_ty:?}"
        );
    }
    assert!(cdc.contains_key("__op") && cdc.contains_key("__pos"));
}

#[test]
#[ignore = "live: requires docker compose mysql (binlog ROW + REPLICATION grant)"]
fn cdc_captures_json_as_valid_json() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("rivet_cdc_json");
    let _drop = Table(tbl.clone());
    let mut c = conn();
    c.query_drop(format!(
        "CREATE TABLE {tbl} (id INT PRIMARY KEY, meta JSON)"
    ))
    .unwrap();
    let ckpt = d.path().join("cdc.ckpt");
    Rig::mysql_cdc(&tbl)
        .checkpoint_path(ckpt.clone())
        .pin_binlog_here();
    c.query_drop(format!(
        r#"INSERT INTO {tbl} VALUES (1, '{{"a":1,"b":[2,3]}}')"#
    ))
    .unwrap();

    let out = d.path().join("out");
    std::fs::create_dir_all(&out).unwrap();
    run_rivet_ok(&cdc_config(&d, &tbl, &ckpt, &out));

    let json = parquet_one_string(&out, "meta");
    let parsed: serde_json::Value = serde_json::from_str(&json)
        .unwrap_or_else(|e| panic!("meta is not valid JSON ({e}): {json}"));
    assert_eq!(parsed["a"], 1);
    assert_eq!(parsed["b"][1], 3);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_cdc_delivers_a_column_added_to_the_source() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("rivet_cdc_drift");
    let _drop = Table(tbl.clone());
    let mut c = conn();
    c.query_drop(format!("CREATE TABLE {tbl} (id INT PRIMARY KEY, v INT)"))
        .unwrap();
    let ckpt = d.path().join("cdc.ckpt");
    Rig::mysql_cdc(&tbl)
        .checkpoint_path(ckpt.clone())
        .pin_binlog_here();

    c.query_drop(format!("INSERT INTO {tbl} VALUES (1, 10)"))
        .unwrap();
    let out1 = d.path().join("out1");
    std::fs::create_dir_all(&out1).unwrap();
    run_rivet_ok(&cdc_config(&d, &tbl, &ckpt, &out1));
    let f1: std::collections::HashMap<_, _> = parquet_fields(&out1).into_iter().collect();
    assert!(!f1.contains_key("w"), "run 1 predates the added column");

    c.query_drop(format!("ALTER TABLE {tbl} ADD COLUMN w VARCHAR(20)"))
        .unwrap();
    c.query_drop(format!("INSERT INTO {tbl} VALUES (2, 20, 'hello')"))
        .unwrap();

    let out2 = d.path().join("out2");
    std::fs::create_dir_all(&out2).unwrap();
    run_rivet_ok(&cdc_config(&d, &tbl, &ckpt, &out2));
    let f2: std::collections::HashMap<_, _> = parquet_fields(&out2).into_iter().collect();
    assert!(
        f2.contains_key("w"),
        "run 2 must re-resolve and pick up the column added between runs"
    );
    assert_eq!(parquet_one_string(&out2, "w"), "hello");
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_throughput_drains_a_large_backlog() {
    let (_mysql_cdc, _duckdb) = needs::<(MysqlCdc, DuckDb)>();
    const N: i64 = 5_000;
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("rivet_cdc_bench");
    let _drop = Table(tbl.clone());
    let mut c = conn();
    c.query_drop(format!("CREATE TABLE {tbl} (id INT PRIMARY KEY, v INT)"))
        .unwrap();
    let ckpt = d.path().join("cdc.ckpt");
    Rig::mysql_cdc(&tbl)
        .checkpoint_path(ckpt.clone())
        .pin_binlog_here();

    let mut id = 0;
    while id < N {
        let end = (id + 1000).min(N);
        let vals: Vec<String> = (id..end).map(|i| format!("({i},{i})")).collect();
        c.query_drop(format!("INSERT INTO {tbl} VALUES {}", vals.join(",")))
            .unwrap();
        id = end;
    }

    let out = d.path().join("out");
    std::fs::create_dir_all(&out).unwrap();
    let t = std::time::Instant::now();
    run_rivet_ok(&cdc_config(&d, &tbl, &ckpt, &out));
    let secs = t.elapsed().as_secs_f64();

    assert_eq!(manifest_rows(&out), N, "all {N} changes must be captured");
    assert_eq!(
        duckdb_dir_scalar(&out, "count(DISTINCT id)", None),
        N,
        "the destination must HOLD all {N} ids, not merely count them"
    );

    eprintln!(
        "CDC throughput: {N} changes drained in {secs:.2}s = {:.0} rows/s",
        f64_of(N) / secs
    );
    assert!(
        secs < 60.0,
        "draining {N} changes took {secs:.1}s (>60s — perf regression?)"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_cdc_orders_the_changes_of_one_transaction() {
    let _mysql_cdc = needs::<MysqlCdc>();
    const N: i64 = 200;
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("rivet_cdc_seq");
    let _drop = Table(tbl.clone());
    let mut c = conn();
    c.query_drop(format!(
        "CREATE TABLE {tbl} (id INT PRIMARY KEY, counter BIGINT)"
    ))
    .unwrap();
    c.query_drop(format!("INSERT INTO {tbl} VALUES (1, 0)"))
        .unwrap();
    let ckpt = d.path().join("cdc.ckpt");
    Rig::mysql_cdc(&tbl)
        .checkpoint_path(ckpt.clone())
        .pin_binlog_here();

    c.query_drop("START TRANSACTION").unwrap();
    for i in 1..=N {
        c.query_drop(format!("UPDATE {tbl} SET counter = {i} WHERE id = 1"))
            .unwrap();
    }
    c.query_drop("COMMIT").unwrap();

    let out = d.path().join("out");
    std::fs::create_dir_all(&out).unwrap();
    run_rivet_ok(&cdc_config(&d, &tbl, &ckpt, &out));

    assert_intra_transaction_seq(&out, N);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_sum_reconciles_across_intra_txn_updates() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("rivet_cdc_sum");
    let _drop = Table(tbl.clone());
    let mut c = conn();
    c.query_drop(format!(
        "CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v BIGINT NOT NULL)"
    ))
    .unwrap();
    let ckpt = d.path().join("cdc.ckpt");
    Rig::mysql_cdc(&tbl)
        .checkpoint_path(ckpt.clone())
        .pin_binlog_here();

    for txn in cdc_sum_workload(&tbl) {
        c.query_drop("START TRANSACTION").unwrap();
        for stmt in txn {
            c.query_drop(stmt).unwrap();
        }
        c.query_drop("COMMIT").unwrap();
    }
    let source_sum: i64 = c
        .query_first(format!("SELECT COALESCE(SUM(v), 0) FROM {tbl}"))
        .unwrap()
        .unwrap();

    let out = d.path().join("out");
    std::fs::create_dir_all(&out).unwrap();
    run_rivet_ok(&cdc_config(&d, &tbl, &ckpt, &out));

    let changes = read_cdc_changes(&out);
    assert!(
        intra_txn_multi_change_count(&changes) > 0,
        "workload must exercise intra-transaction multi-updates or the sum passes vacuously"
    );
    let target_sum = deduped_current_sum(changes, SourceType::Mysql);
    assert_eq!(
        source_sum, target_sum,
        "deduped-by-(__pos,__seq) SUM(v) must equal the source's SUM(v)"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_cdc_idle_first_run_then_change_is_captured() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("cdc_idle_bin");
    let mut c = conn();
    c.query_drop(format!("DROP TABLE IF EXISTS {tbl}")).unwrap();
    c.query_drop(format!("CREATE TABLE {tbl} (id INT PRIMARY KEY, v INT)"))
        .unwrap();
    let _guard = Table(tbl.clone());

    let ckpt = d.path().join("cdc.ckpt");
    let out1 = d.path().join("out1");
    std::fs::create_dir_all(&out1).unwrap();
    run_rivet_ok(&cdc_config(&d, &tbl, &ckpt, &out1));
    assert_eq!(manifest_rows(&out1), 0, "idle run 1 captures nothing");
    assert!(
        ckpt.exists(),
        "an idle first run must still pin the open position to the checkpoint"
    );

    c.query_drop(format!("INSERT INTO {tbl} VALUES (1, 100)"))
        .unwrap();

    let out2 = d.path().join("out2");
    std::fs::create_dir_all(&out2).unwrap();
    run_rivet_ok(&cdc_config(&d, &tbl, &ckpt, &out2));
    assert_eq!(
        manifest_rows(&out2),
        1,
        "the change between an idle run and the next run must be captured, not skipped"
    );
    assert_eq!(
        cdc_id_ops(&out2),
        vec![(1, "insert".to_string())],
        "the captured parquet must hold exactly THE change (a count of 1 could be a wrong row)"
    );
}

#[test]
#[ignore = "live: requires docker compose mysql (binlog ROW + REPLICATION grant)"]
fn mysql_cdc_crash_before_the_ack_is_reread_on_resume() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("rivet_cdc_crash");
    let _drop = Table(tbl.clone());
    let mut c = conn();
    c.query_drop(format!("CREATE TABLE {tbl} (id INT PRIMARY KEY, v INT)"))
        .unwrap();
    let ckpt = d.path().join("cdc.ckpt");
    Rig::mysql_cdc(&tbl)
        .checkpoint_path(ckpt.clone())
        .pin_binlog_here();
    c.query_drop(format!("INSERT INTO {tbl} VALUES (1,10),(2,20)"))
        .unwrap();

    let crash_out = d.path().join("crash");
    std::fs::create_dir_all(&crash_out).unwrap();
    let crashed = cdc_rig(&tbl, &ckpt, &crash_out).run_args_env(
        &[],
        &[("RIVET_TEST_PANIC_AT", "cdc_after_flush_before_ack")],
    );
    assert!(
        !crashed.status.success(),
        "the injected crash must fail run 1"
    );

    let out2 = d.path().join("out2");
    std::fs::create_dir_all(&out2).unwrap();
    run_rivet_ok(&cdc_config(&d, &tbl, &ckpt, &out2));
    assert_eq!(
        manifest_rows(&out2),
        2,
        "resume after a crash before the checkpoint re-reads both changes (no loss)"
    );
    assert_eq!(
        cdc_id_ops(&out2),
        vec![(1, "insert".to_string()), (2, "insert".to_string())],
        "the re-read parquet must hold exactly the un-acked changes"
    );
}

fn pg_cdc_config(
    d: &tempfile::TempDir,
    tbl: &str,
    slot: &str,
    out: &std::path::Path,
) -> std::path::PathBuf {
    Rig::pg_cdc(tbl, slot)
        .dest_path(out.to_path_buf())
        .config_in(d.path())
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn postgres_cdc_resume_captures_only_new_changes() {
    let postgres_cdc = needs::<PostgresCdc>();
    use postgres::NoTls;
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("rivet_cdc_pg");
    let slot = unique_name("rivet_regr_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id INT PRIMARY KEY, v INT)"
    ))
    .unwrap();
    let _tbl = PgTable::adopt_on(&postgres_cdc.url(), tbl.clone());
    anchor_slot(&mut c, &slot, &[&tbl]);

    c.execute(&format!("INSERT INTO {tbl} VALUES (1,10),(2,20)"), &[])
        .unwrap();
    let out1 = d.path().join("out1");
    std::fs::create_dir_all(&out1).unwrap();
    run_rivet_ok(&pg_cdc_config(&d, &tbl, &slot, &out1));
    assert_eq!(manifest_rows(&out1), 2, "run 1 drains the 2 changes");

    c.execute(&format!("INSERT INTO {tbl} VALUES (3,30),(4,40)"), &[])
        .unwrap();
    let out2 = d.path().join("out2");
    std::fs::create_dir_all(&out2).unwrap();
    run_rivet_ok(&pg_cdc_config(&d, &tbl, &slot, &out2));
    assert_eq!(
        manifest_rows(&out2),
        2,
        "resume drains only the 2 new changes (slot advanced, no re-read)"
    );
    assert_eq!(
        cdc_id_ops(&out2),
        vec![(3, "insert".to_string()), (4, "insert".to_string())],
        "the resumed parquet must hold exactly the NEW changes (count 2 cannot tell new-2 from wrong-2)"
    );
}

/// A steady-state PostgreSQL CDC run opens at most two source connections: the run's own and the change stream's.
#[test]
#[ignore = "live: requires docker compose stand"]
fn postgres_cdc_steady_state_run_opens_no_extra_source_connection() {
    let postgres_cdc = needs::<PostgresCdc>();
    let (forward, via) = respelled_source(&postgres_cdc.url());
    let mut scn = CdcScenario::pg_with("conns_pg", "id BIGINT PRIMARY KEY, v BIGINT", |r, _| {
        r.source_url(&via)
    });
    let opened = scn.steady_state_connections(&forward);
    assert_eq!(
        opened, 2,
        "a steady-state PostgreSQL CDC run opens one connection for the run, one for the change stream, and no third"
    );
}

/// A steady-state MySQL CDC run opens at most the two source connections the release before it opened.
#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_cdc_steady_state_run_opens_no_extra_source_connection() {
    let mysql_cdc = needs::<MysqlCdc>();
    let (forward, via) = respelled_source(&mysql_cdc.url());
    let mut scn = CdcScenario::mysql_with("conns_my", "id BIGINT PRIMARY KEY, v BIGINT", |r, _| {
        r.source_url(&via)
    });
    let opened = scn.steady_state_connections(&forward);
    assert!(
        (1..=2).contains(&opened),
        "a steady-state MySQL CDC run opens the run's own connection and the stream's, got {opened}"
    );
}

/// A steady-state SQL Server CDC run opens at most the two source connections the release before it opened.
#[test]
#[ignore = "live: requires docker compose stand"]
fn mssql_cdc_steady_state_run_opens_no_extra_source_connection() {
    let mssql_cdc = needs::<InTurn<MssqlCdc>>();
    let (forward, via) = respelled_source(&mssql_cdc.url());
    let mut scn = CdcScenario::mssql_with("conns_ms", "id BIGINT PRIMARY KEY, v BIGINT", |r, _| {
        r.source_url(&via)
    });
    let opened = scn.steady_state_connections(&forward);
    assert!(
        (1..=2).contains(&opened),
        "a steady-state SQL Server CDC run opens the run's own connection and the stream's, got {opened}"
    );
}

/// A steady-state MongoDB CDC run opens at most the six source connections the release before it opened.
#[test]
#[ignore = "live: requires docker compose stand"]
fn mongo_cdc_steady_state_run_opens_no_extra_source_connection() {
    let _mongo_rs = needs::<MongoRs>();
    let (forward, _) = respelled_source(&mongo_rs_url());
    let mut scn = CdcScenario::mongo_with("conns_mg", |r, _| r.source_url_through(&forward));
    let opened = scn.steady_state_connections(&forward);
    assert!(
        (1..=6).contains(&opened),
        "a steady-state MongoDB CDC run opens at most six source connections, got {opened}"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn postgres_cdc_orders_the_changes_of_one_transaction() {
    let postgres_cdc = needs::<PostgresCdc>();
    use postgres::NoTls;
    const N: i64 = 200;
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("rivet_cdc_pg_seq");
    let slot = unique_name("rivet_seq_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id INT PRIMARY KEY, counter BIGINT); \
         ALTER TABLE {tbl} REPLICA IDENTITY FULL; INSERT INTO {tbl} VALUES (1, 0)"
    ))
    .unwrap();
    let _tbl = PgTable::adopt_on(&postgres_cdc.url(), tbl.clone());
    anchor_slot(&mut c, &slot, &[&tbl]);

    c.batch_execute(&format!(
        "DO $$ BEGIN FOR i IN 1..{N} LOOP UPDATE {tbl} SET counter = i WHERE id = 1; END LOOP; END $$"
    ))
    .unwrap();

    let out = d.path().join("out");
    std::fs::create_dir_all(&out).unwrap();
    run_rivet_ok(&pg_cdc_config(&d, &tbl, &slot, &out));

    assert_intra_transaction_seq(&out, N);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_cdc_sum_reconciles_across_intra_txn_updates() {
    let postgres_cdc = needs::<PostgresCdc>();
    use postgres::NoTls;
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("rivet_cdc_pg_sum");
    let slot = unique_name("rivet_sum_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v BIGINT NOT NULL); \
         ALTER TABLE {tbl} REPLICA IDENTITY FULL"
    ))
    .unwrap();
    let _tbl = PgTable::adopt_on(&postgres_cdc.url(), tbl.clone());
    anchor_slot(&mut c, &slot, &[&tbl]);

    for txn in cdc_sum_workload(&tbl) {
        c.batch_execute(&format!("BEGIN; {}; COMMIT", txn.join("; ")))
            .unwrap();
    }
    let source_sum: i64 = c
        .query_one(
            &format!("SELECT COALESCE(SUM(v), 0)::bigint FROM {tbl}"),
            &[],
        )
        .unwrap()
        .get::<_, i64>(0);

    let out = d.path().join("out");
    std::fs::create_dir_all(&out).unwrap();
    run_rivet_ok(&pg_cdc_config(&d, &tbl, &slot, &out));

    let changes = read_cdc_changes(&out);
    assert!(
        intra_txn_multi_change_count(&changes) > 0,
        "workload must exercise intra-transaction multi-updates or the sum passes vacuously"
    );
    let target_sum = deduped_current_sum(changes, SourceType::Postgres);
    assert_eq!(
        source_sum, target_sum,
        "deduped-by-(__pos,__seq) SUM(v) must equal the source's SUM(v)"
    );
}

/// Assert every source column of the batch export is byte-for-byte identical.
fn assert_cdc_matches_batch(cdc_out: &std::path::Path, batch_out: &std::path::Path) {
    let batch = read_one_batch(batch_out);
    let cdc = read_one_batch(cdc_out);
    for (i, field) in batch.schema().fields().iter().enumerate() {
        let name = field.name();
        let cidx = cdc
            .schema()
            .index_of(name)
            .unwrap_or_else(|_| panic!("cdc output is missing source column {name}"));
        assert_eq!(
            batch.column(i).to_data(),
            cdc.column(cidx).to_data(),
            "column {name}: CDC differs from the batch export (type or value drift)"
        );
    }
    assert!(cdc.schema().index_of("__op").is_ok() && cdc.schema().index_of("__pos").is_ok());
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_csv_rendering_matches_batch_csv() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("cdc_csv_my");
    let mut c = conn();
    c.query_drop(format!("DROP TABLE IF EXISTS {tbl}")).unwrap();
    c.query_drop(format!(
        "CREATE TABLE {tbl} (id INT PRIMARY KEY, amount DECIMAL(18,4), dt DATETIME(6), \
         d DATE, t TIME(6), note VARCHAR(40))"
    ))
    .unwrap();
    let _guard = Table(tbl.clone());

    let out = d.path().join("out");
    let batch_out = d.path().join("batch");
    let ckpt = d.path().join("cdc.ckpt");
    std::fs::create_dir_all(&out).unwrap();
    std::fs::create_dir_all(&batch_out).unwrap();
    let cdc_rig = Rig::mysql_cdc(&tbl)
        .with_format("csv")
        .checkpoint_path(ckpt.clone())
        .dest_path(out.clone());
    let cfg = cdc_rig.config_path();
    run_rivet_ok(&cfg);
    c.query_drop(format!(
        "INSERT INTO {tbl} VALUES \
         (1, 999999999999.9999, '2035-08-07 09:08:07.987654', '2024-03-15', \
          '23:59:59.999999', 'plain text'), \
         (2, NULL, NULL, NULL, NULL, NULL)"
    ))
    .unwrap();
    run_rivet_ok(&cfg);
    let batch_rig = full_rig(&tbl, &batch_out, "csv");
    run_rivet_ok(&batch_rig.config_path());

    let read_csv = |dir: &std::path::Path| -> Vec<String> {
        let p = std::fs::read_dir(dir)
            .unwrap()
            .filter_map(|e| e.ok().map(|e| e.path()))
            .find(|p| p.extension().is_some_and(|x| x == "csv"))
            .expect("a .csv part");
        std::fs::read_to_string(p)
            .unwrap()
            .lines()
            .map(|l| l.to_string())
            .collect()
    };
    let cdc_lines = read_csv(&out);
    let batch_lines = read_csv(&batch_out);
    assert_eq!(
        cdc_lines.len(),
        batch_lines.len(),
        "same row count + header"
    );
    const DATA_COLS: usize = 6;
    for (cl, bl) in cdc_lines.iter().zip(batch_lines.iter()) {
        let cdc_tail: Vec<&str> = cl.rsplitn(DATA_COLS + 1, ',').collect();
        let cdc_data: Vec<&str> = cdc_tail[..DATA_COLS].iter().rev().copied().collect();
        let batch_data: Vec<&str> = bl.split(',').collect();
        assert_eq!(
            cdc_data, batch_data,
            "CSV rendering differs between CDC and batch"
        );
    }
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_non_utc_server_timezone_matches_batch_and_utc_instant() {
    let mysql_cdc = needs::<Alone<MysqlCdc>>();
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("cdc_tz_my");
    let root_url = mysql_cdc.url().replace("rivet:rivet@", "root:rivet@");
    let mut admin = mysql::Conn::new(mysql::Opts::from_url(&root_url).unwrap()).unwrap();
    use mysql::prelude::Queryable as _;
    let old_tz: String = admin
        .query_first("SELECT @@global.time_zone")
        .unwrap()
        .unwrap();
    admin
        .query_drop("SET GLOBAL time_zone = '+09:00'")
        .expect("set global tz");
    struct TzGuard(String, String);
    impl Drop for TzGuard {
        fn drop(&mut self) {
            if let Ok(mut c) = mysql::Conn::new(mysql::Opts::from_url(&self.1).unwrap()) {
                use mysql::prelude::Queryable as _;
                let _ = c.query_drop(format!("SET GLOBAL time_zone = '{}'", self.0));
            }
        }
    }
    let _tz = TzGuard(old_tz, root_url);

    let mut c = conn();
    c.query_drop(format!("DROP TABLE IF EXISTS {tbl}")).unwrap();
    c.query_drop(format!(
        "CREATE TABLE {tbl} (id INT PRIMARY KEY, ts TIMESTAMP(6), dt DATETIME(6))"
    ))
    .unwrap();
    let _guard = Table(tbl.clone());

    let out = d.path().join("out");
    let batch_out = d.path().join("batch");
    let ckpt = d.path().join("cdc.ckpt");
    std::fs::create_dir_all(&out).unwrap();
    std::fs::create_dir_all(&batch_out).unwrap();
    run_rivet_ok(&cdc_config(&d, &tbl, &ckpt, &out));
    c.query_drop(format!(
        "INSERT INTO {tbl} VALUES (1, '2024-06-15 12:00:00', '2024-06-15 12:00:00')"
    ))
    .unwrap();
    run_rivet_ok(&cdc_config(&d, &tbl, &ckpt, &out));
    run_rivet_ok(&full_config(&d, &tbl, &batch_out));
    assert_cdc_matches_batch(&out, &batch_out);

    use arrow::array::TimestampMicrosecondArray;
    let b = read_one_batch(&out);
    let val = |col: &str| -> i64 {
        b.column(b.schema().index_of(col).unwrap())
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap()
            .value(0)
    };
    assert_eq!(
        val("ts"),
        1_718_420_400_000_000,
        "TIMESTAMP must be the UTC instant 2024-06-15T03:00:00Z"
    );
    assert_eq!(
        val("dt"),
        1_718_452_800_000_000,
        "DATETIME must stay the literal wall-clock 12:00:00"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_cdc_non_utc_database_timezone_matches_batch() {
    let _postgres_cdc = needs::<PostgresCdc>();
    let d = tempfile::tempdir().unwrap();
    let cdc_db = CdcDb::new("cdc_tz");
    let tbl = unique_name("cdc_tz_pg");
    let slot = unique_name("rivet_tz_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = cdc_db.connect();
    c.batch_execute(&format!(
        "ALTER DATABASE {} SET timezone TO 'Asia/Tokyo'",
        cdc_db.name()
    ))
    .expect("set db tz");
    c.batch_execute(&format!(
        "CREATE TABLE {tbl} (id INT PRIMARY KEY, tstz TIMESTAMPTZ, ts TIMESTAMP)"
    ))
    .unwrap();
    anchor_slot(&mut c, &slot, &[&tbl]);
    c.batch_execute(&format!(
        "INSERT INTO {tbl} VALUES (1, '2024-06-15T03:00:00Z', '2024-06-15 12:00:00')"
    ))
    .unwrap();

    let out = d.path().join("out");
    let batch_out = d.path().join("batch");
    std::fs::create_dir_all(&out).unwrap();
    std::fs::create_dir_all(&batch_out).unwrap();
    let rig = Rig::pg_cdc(&tbl, &slot)
        .source_url(cdc_db.url())
        .dest_path(out.clone());
    run_rivet_ok(&rig.config_path());
    let batch_rig = pg_full_rig(&tbl, cdc_db.url(), &batch_out);
    run_rivet_ok(&batch_rig.config_path());
    assert_cdc_matches_batch(&out, &batch_out);

    use arrow::array::TimestampMicrosecondArray;
    let b = read_one_batch(&out);
    let tstz = b
        .column(b.schema().index_of("tstz").unwrap())
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .unwrap();
    assert_eq!(
        tstz.value(0),
        1_718_420_400_000_000,
        "TIMESTAMPTZ must be the UTC instant regardless of the rendered zone"
    );
    let ts = b
        .column(b.schema().index_of("ts").unwrap())
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .unwrap();
    assert_eq!(
        ts.value(0),
        1_718_452_800_000_000,
        "naive TIMESTAMP must stay the literal wall-clock"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_cdc_unchanged_toast_recovers_from_replica_identity_full() {
    let postgres_cdc = needs::<PostgresCdc>();
    use postgres::NoTls;
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("cdc_toast_full");
    let slot = unique_name("rivet_toast_full_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {tbl}; \
         CREATE TABLE {tbl} (id INT PRIMARY KEY, small TEXT, big TEXT); \
         ALTER TABLE {tbl} ALTER COLUMN big SET STORAGE EXTERNAL; \
         ALTER TABLE {tbl} REPLICA IDENTITY FULL;"
    ))
    .unwrap();
    anchor_slot(&mut c, &slot, &[&tbl]);
    let _tbl = PgTable::adopt_on(&postgres_cdc.url(), tbl.clone());
    c.batch_execute(&format!(
        "INSERT INTO {tbl} (id, small, big) VALUES \
           (1, 'a', (SELECT string_agg(md5(g::text || random()::text), '') \
                     FROM generate_series(1, 200) g)); \
         UPDATE {tbl} SET small = 'b' WHERE id = 1;"
    ))
    .unwrap();
    let real: String = c
        .query_one(&format!("SELECT big FROM {tbl} WHERE id = 1"), &[])
        .unwrap()
        .get(0);

    let out = d.path().join("out");
    std::fs::create_dir_all(&out).unwrap();
    let batches = Rig::pg_cdc(&tbl, &slot).dest_path(out).run_and_read();

    use arrow::array::{Array, StringArray};
    let mut bigs = Vec::new();
    for b in &batches {
        let idx = b.schema().index_of("big").expect("big column present");
        let arr = b
            .column(idx)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("big is a string column");
        for i in 0..arr.len() {
            if !arr.is_null(i) {
                bigs.push(arr.value(i).to_string());
            }
        }
    }
    assert!(
        !bigs.iter().any(|v| v == "unchanged-toast-datum"),
        "the literal TOAST marker must NEVER be written as data; got {bigs:?}"
    );
    assert!(
        bigs.iter().filter(|v| **v == real).count() >= 2,
        "both the INSERT and the recovered UPDATE row must carry the real value"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_cdc_unchanged_toast_without_full_identity_fails_loud() {
    let postgres_cdc = needs::<PostgresCdc>();
    use postgres::NoTls;
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("cdc_toast_default");
    let slot = unique_name("rivet_toast_default_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {tbl}; \
         CREATE TABLE {tbl} (id INT PRIMARY KEY, small TEXT, big TEXT); \
         ALTER TABLE {tbl} ALTER COLUMN big SET STORAGE EXTERNAL;"
    ))
    .unwrap();
    anchor_slot(&mut c, &slot, &[&tbl]);
    let _tbl = PgTable::adopt_on(&postgres_cdc.url(), tbl.clone());
    c.batch_execute(&format!(
        "INSERT INTO {tbl} (id, small, big) VALUES \
           (1, 'a', (SELECT string_agg(md5(g::text || random()::text), '') \
                     FROM generate_series(1, 200) g)); \
         UPDATE {tbl} SET small = 'b' WHERE id = 1;"
    ))
    .unwrap();

    let out = d.path().join("out");
    std::fs::create_dir_all(&out).unwrap();
    let err = Rig::pg_cdc(&tbl, &slot).dest_path(out).run_expect_fail();
    assert!(
        err.contains("unchanged-TOAST"),
        "must fail loud on an unrecoverable TOAST datum; got: {err}"
    );
    assert!(
        err.contains("REPLICA IDENTITY FULL"),
        "must name the upstream fix; got: {err}"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_cdc_non_iso_datestyle_and_escape_bytea_match_batch() {
    let _postgres_cdc = needs::<PostgresCdc>();
    let d = tempfile::tempdir().unwrap();
    let cdc_db = CdcDb::new("cdc_fmt");
    let tbl = unique_name("cdc_fmt_pg");
    let slot = unique_name("rivet_fmt_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = cdc_db.connect();
    c.batch_execute(&format!(
        "ALTER DATABASE {db} SET datestyle TO 'German, DMY'; \
         ALTER DATABASE {db} SET bytea_output TO 'escape'",
        db = cdc_db.name()
    ))
    .expect("set db formats");
    c.batch_execute(&format!(
        "CREATE TABLE {tbl} (id INT PRIMARY KEY, d DATE, ts TIMESTAMP, blob BYTEA)"
    ))
    .unwrap();
    anchor_slot(&mut c, &slot, &[&tbl]);
    c.batch_execute(&format!(
        "INSERT INTO {tbl} VALUES (1, '2024-03-05', '2024-03-05 12:00:00', '\\xdeadbeef')"
    ))
    .unwrap();

    let out = d.path().join("out");
    let batch_out = d.path().join("batch");
    std::fs::create_dir_all(&out).unwrap();
    std::fs::create_dir_all(&batch_out).unwrap();
    let rig = Rig::pg_cdc(&tbl, &slot)
        .source_url(cdc_db.url())
        .dest_path(out.clone());
    run_rivet_ok(&rig.config_path());
    let batch_rig = pg_full_rig(&tbl, cdc_db.url(), &batch_out);
    run_rivet_ok(&batch_rig.config_path());
    assert_cdc_matches_batch(&out, &batch_out);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_cdc_lmt_timestamptz_under_a_named_zone_matches_batch() {
    let _postgres_cdc = needs::<PostgresCdc>();
    let d = tempfile::tempdir().unwrap();
    let cdc_db = CdcDb::new("cdc_lmt");
    let tbl = unique_name("cdc_lmt_pg");
    let slot = unique_name("rivet_lmt_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = cdc_db.connect();
    c.batch_execute(&format!(
        "ALTER DATABASE {db} SET timezone TO 'Europe/Berlin'",
        db = cdc_db.name()
    ))
    .expect("set db timezone");
    c.batch_execute(&format!(
        "CREATE TABLE {tbl} (id INT PRIMARY KEY, ts TIMESTAMPTZ)"
    ))
    .unwrap();
    anchor_slot(&mut c, &slot, &[&tbl]);
    c.batch_execute(&format!(
        "INSERT INTO {tbl} VALUES (1, '1850-01-01 00:00:00+00'), (2, '2024-03-05 12:00:00+00')"
    ))
    .unwrap();

    let out = d.path().join("out");
    let batch_out = d.path().join("batch");
    std::fs::create_dir_all(&out).unwrap();
    std::fs::create_dir_all(&batch_out).unwrap();
    let rig = Rig::pg_cdc(&tbl, &slot)
        .source_url(cdc_db.url())
        .dest_path(out.clone());
    run_rivet_ok(&rig.config_path());
    let batch_rig = pg_full_rig(&tbl, cdc_db.url(), &batch_out);
    run_rivet_ok(&batch_rig.config_path());
    assert_cdc_matches_batch(&out, &batch_out);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_cdc_domain_columns_decode_as_their_base_type_and_match_batch() {
    let _postgres_cdc = needs::<PostgresCdc>();
    let d = tempfile::tempdir().unwrap();
    let cdc_db = CdcDb::new("cdc_domain");
    let tbl = unique_name("cdc_domain_pg");
    let slot = unique_name("rivet_domain_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = cdc_db.connect();
    c.batch_execute(&format!(
        "CREATE DOMAIN posint AS integer CHECK (VALUE > 0); \
         CREATE DOMAIN day_d AS date; \
         CREATE DOMAIN workday AS day_d; \
         CREATE DOMAIN flag AS boolean; \
         CREATE TABLE {tbl} (id INT PRIMARY KEY, qty posint, d workday, ok flag)"
    ))
    .unwrap();
    anchor_slot(&mut c, &slot, &[&tbl]);
    c.batch_execute(&format!(
        "INSERT INTO {tbl} VALUES (1, 5, '2024-02-29', true), (2, 7, '1999-12-31', false)"
    ))
    .unwrap();

    let out = d.path().join("out");
    let batch_out = d.path().join("batch");
    std::fs::create_dir_all(&out).unwrap();
    std::fs::create_dir_all(&batch_out).unwrap();
    let rig = Rig::pg_cdc(&tbl, &slot)
        .source_url(cdc_db.url())
        .dest_path(out.clone());
    run_rivet_ok(&rig.config_path());
    let batch_rig = pg_full_rig(&tbl, cdc_db.url(), &batch_out);
    run_rivet_ok(&batch_rig.config_path());
    assert_cdc_matches_batch(&out, &batch_out);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_cdc_update_and_delete_carry_the_row() {
    let _mysql_cdc = needs::<MysqlCdc>();
    CdcScenario::mysql(
        "cdc_updel_my",
        "id INT PRIMARY KEY, amount DECIMAL(18,4), dt DATETIME(6), \
         tm TIME(6), en ENUM('a','b','c'), st SET('x','y','z'), vb VARBINARY(8), \
         big BIGINT UNSIGNED, note TEXT",
    )
    .run_and_assert_update_and_delete(
        "1, 1.5000, '2024-01-01 00:00:00', '01:02:03', 'a', 'x', 0xAA, 1, 'v1'",
        "amount=999999999999.9999, dt='2035-08-07 09:08:07.987654', \
         tm='23:59:59.999999', en='c', st='x,y,z', vb=0xDEADBEEF, \
         big=18446744073709551615, note='üñíçødé v2'",
        arrow::array::Int32Array::from(vec![1]),
        |tbl, out| full_rig(tbl, out, "parquet"),
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn postgres_cdc_update_and_delete_carry_the_row() {
    let postgres_cdc = needs::<PostgresCdc>();
    CdcScenario::pg_with(
        "cdc_updel_pg",
        "id BIGINT PRIMARY KEY, amount NUMERIC(18,2), ts TIMESTAMPTZ, u UUID, \
         tags TEXT[], nums INTEGER[], iv INTERVAL, note TEXT",
        |rig, _| rig,
    )
    .run_and_assert_update_and_delete(
        "1, 1.50, '2024-01-01T00:00:00Z', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380011', \
         ARRAY['a'], ARRAY[1], INTERVAL '1 day', 'v1'",
        "amount=999999999999.99, ts='2035-08-07T09:08:07.987654Z', \
         u='ffffffff-ffff-ffff-ffff-ffffffffffff', \
         tags=ARRAY['with,comma', NULL], nums=ARRAY[7, NULL, 9], \
         iv=INTERVAL '1 year 2 mons 3 days', note='üñíçødé v2'",
        arrow::array::Int64Array::from(vec![1]),
        |tbl, out| pg_full_rig(tbl, &postgres_cdc.url(), out),
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_cdc_hostile_floats_match_batch_and_nan_numeric_fails_loudly() {
    let postgres_cdc = needs::<PostgresCdc>();
    use postgres::NoTls;
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("cdc_hostile_pg");
    let slot = unique_name("rivet_hostile_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (
           id INT PRIMARY KEY, f8 FLOAT8, f4 REAL, n NUMERIC(18,2))"
    ))
    .unwrap();
    let _tbl = PgTable::adopt_on(&postgres_cdc.url(), tbl.clone());
    anchor_slot(&mut c, &slot, &[&tbl]);

    c.batch_execute(&format!(
        "INSERT INTO {tbl} VALUES
           (1, 'Infinity', '-Infinity', 1.50),
           (2, '-Infinity', 'NaN', NULL),
           (3, 'NaN', 'Infinity', 0.01),
           (4, NULL, NULL, NULL)"
    ))
    .unwrap();
    let cdc_out = d.path().join("cdc");
    let batch_out = d.path().join("batch");
    std::fs::create_dir_all(&cdc_out).unwrap();
    std::fs::create_dir_all(&batch_out).unwrap();
    run_rivet_ok(&pg_cdc_config(&d, &tbl, &slot, &cdc_out));
    let batch_rig = pg_full_rig(&tbl, &postgres_cdc.url(), &batch_out);
    run_rivet_ok(&batch_rig.config_path());
    assert_cdc_matches_batch(&cdc_out, &batch_out);

    c.execute(
        &format!("INSERT INTO {tbl} VALUES (5, 1.0, 1.0, 'NaN')"),
        &[],
    )
    .unwrap();
    let out = run_rivet_env(
        &[
            "run",
            "--config",
            pg_cdc_config(&d, &tbl, &slot, &cdc_out).to_str().unwrap(),
        ],
        &[],
    );
    assert!(
        !out.status.success(),
        "CDC must fail loudly on NaN::numeric, like batch — not NULL it silently"
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("RIVET_SOURCE_CDC_CELL_UNSUPPORTED")
            && stderr.contains("column 'n' is Decimal128(18, 2)")
            && stderr.contains("\"NaN\"")
            && stderr.contains("NaN/Infinity"),
        "the failure must name the column, the payload and why: {stderr}"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_hostile_zero_date_and_nul_string_match_batch() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("cdc_hostile_my");
    let mut c = conn();
    c.query_drop(format!("DROP TABLE IF EXISTS {tbl}")).unwrap();
    c.query_drop(format!(
        "CREATE TABLE {tbl} (id INT PRIMARY KEY, dt DATETIME, s VARCHAR(20), \
         ts TIMESTAMP NULL, ts6 TIMESTAMP(6) NULL)"
    ))
    .unwrap();
    let _guard = Table(tbl.clone());

    let out = d.path().join("out");
    let batch_out = d.path().join("batch");
    let ckpt = d.path().join("cdc.ckpt");
    std::fs::create_dir_all(&out).unwrap();
    std::fs::create_dir_all(&batch_out).unwrap();
    run_rivet_ok(&cdc_config(&d, &tbl, &ckpt, &out));
    c.query_drop("SET SESSION sql_mode=''").unwrap();
    c.query_drop(format!(
        "INSERT INTO {tbl} VALUES (1, '0000-00-00 00:00:00', CONCAT('a', CHAR(0), 'b'), \
         '0000-00-00 00:00:00', '0000-00-00 00:00:00.000000'), \
         (2, '2024-03-15 12:00:00', 'plain', '2024-03-15 12:00:00', '2024-03-15 12:00:00.500000')"
    ))
    .unwrap();
    run_rivet_ok(&cdc_config(&d, &tbl, &ckpt, &out));
    run_rivet_ok(&full_config(&d, &tbl, &batch_out));
    assert_cdc_matches_batch(&out, &batch_out);

    use arrow::array::{Array, TimestampMicrosecondArray};
    let b = read_one_batch(&out);
    let dt_idx = b.schema().index_of("dt").unwrap();
    let dt = b
        .column(dt_idx)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .unwrap();
    assert!(dt.is_null(0), "zero-date degrades to NULL (documented)");
    assert!(!dt.is_null(1), "a real datetime stays");
    for col in ["ts", "ts6"] {
        let arr = b.column(b.schema().index_of(col).unwrap());
        assert!(
            arr.is_null(0),
            "{col}: a zero TIMESTAMP is NULL, not 1970-01-01"
        );
        assert!(!arr.is_null(1), "{col}: a real TIMESTAMP stays");
    }
    let s = parquet_one_string(&out, "s");
    assert_eq!(s.as_bytes(), b"a\0b", "embedded NUL survives byte-for-byte");
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_zero_date_is_null_and_the_run_warns_with_the_count_batch_and_cdc_mysql() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("cdc_zero_warn_my");
    let mut c = conn();
    c.query_drop(format!("DROP TABLE IF EXISTS {tbl}")).unwrap();
    c.query_drop(format!(
        "CREATE TABLE {tbl} (id INT PRIMARY KEY, d DATE, dt DATETIME, ts TIMESTAMP NULL)"
    ))
    .unwrap();
    let _guard = Table(tbl.clone());

    let out = d.path().join("out");
    let batch_out = d.path().join("batch");
    let ckpt = d.path().join("cdc.ckpt");
    std::fs::create_dir_all(&out).unwrap();
    std::fs::create_dir_all(&batch_out).unwrap();
    run_rivet_ok(&cdc_config(&d, &tbl, &ckpt, &out));
    c.query_drop("SET SESSION sql_mode=''").unwrap();
    c.query_drop(format!(
        "INSERT INTO {tbl} VALUES (1, '0000-00-00', '0000-00-00 00:00:00', '0000-00-00 00:00:00'), \
         (2, '2026-00-00', '2026-00-00 00:00:00', '2024-03-15 12:00:00'), \
         (3, '2024-03-15', '2024-03-15 12:00:00', '2024-03-15 12:00:00')"
    ))
    .unwrap();

    let warns = |o: &std::process::Output| {
        let err = String::from_utf8_lossy(&o.stderr).into_owned();
        assert!(o.status.success(), "rivet run failed:\n{err}");
        err
    };
    let cdc = warns(&run_rivet_with_warn_log(&[
        "run",
        "--config",
        cdc_config(&d, &tbl, &ckpt, &out).to_str().unwrap(),
    ]));
    for (col, n) in [("d", 2), ("dt", 2), ("ts", 1)] {
        let line =
            format!("column `{col}`: {n} MySQL zero or partial date value(s) written as NULL");
        assert!(cdc.contains(&line), "cdc run must warn `{line}`:\n{cdc}");
    }
    let batch = warns(&run_rivet_with_warn_log(&[
        "run",
        "--config",
        full_config(&d, &tbl, &batch_out).to_str().unwrap(),
    ]));
    for (col, n) in [("d", 2), ("dt", 2), ("ts", 1)] {
        let line =
            format!("column `{col}`: {n} MySQL zero or partial date value(s) written as NULL");
        assert!(
            batch.contains(&line),
            "batch run must warn `{line}`:\n{batch}"
        );
    }
    assert!(
        batch.contains("zero or partial dates written as NULL: d=2, dt=2"),
        "the batch summary carries the fidelity row:\n{batch}"
    );
    assert_cdc_matches_batch(&out, &batch_out);
    for dir in [&out, &batch_out] {
        let delivered = read_one_batch(dir);
        for (col, nulls) in [("d", 2), ("dt", 2), ("ts", 1)] {
            assert_eq!(
                delivered.column_by_name(col).unwrap().null_count(),
                nulls,
                "column {col}: the delivered file holds the NULL cells the WARN counted"
            );
        }
    }
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_qualified_overrides_target_one_table_bare_applies_to_the_rest() {
    let _mysql_cdc = needs::<MysqlCdc>();
    use arrow::datatypes::DataType;
    let d = tempfile::tempdir().unwrap();
    let ta = unique_name("cdc_qo_a");
    let tb = unique_name("cdc_qo_b");
    let mut c = conn();
    for t in [&ta, &tb] {
        c.query_drop(format!("DROP TABLE IF EXISTS {t}")).unwrap();
        c.query_drop(format!("CREATE TABLE {t} (id INT PRIMARY KEY, v INT)"))
            .unwrap();
    }
    let (_g1, _g2) = (Table(ta.clone()), Table(tb.clone()));

    let out = d.path().join("out");
    let ckpt = d.path().join("cdc.ckpt");
    std::fs::create_dir_all(&out).unwrap();
    let rig = Rig::mysql_cdc(&ta)
        .tables(&[&ta, &tb])
        .export_named("app_cdc")
        .export_line(&format!(
            "columns: {{ v: text, \"{tb}.v\": \"decimal(20,4)\" }}"
        ))
        .checkpoint_path(ckpt.clone())
        .dest_path(out.clone());
    let cfg = rig.config_path();

    run_rivet_ok(&cfg);
    c.query_drop(format!("INSERT INTO {ta} VALUES (1, -42)"))
        .unwrap();
    c.query_drop(format!("INSERT INTO {tb} VALUES (1, 7)"))
        .unwrap();
    run_rivet_ok(&cfg);

    let ty_of = |t: &str| {
        parquet_fields(&out.join(t))
            .into_iter()
            .find(|(n, _)| n == "v")
            .map(|(_, ty)| ty)
            .unwrap()
    };
    assert_eq!(ty_of(&ta), DataType::Utf8, "bare `v: text` applies to a");
    assert_eq!(
        ty_of(&tb),
        DataType::Decimal128(20, 4),
        "qualified key wins over the bare one for b"
    );
    assert_eq!(parquet_one_string(&out.join(&ta), "v"), "-42");
    use arrow::array::Decimal128Array;
    let b = read_one_batch(&out.join(&tb));
    let bv = b
        .column(b.schema().index_of("v").unwrap())
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .unwrap();
    assert_eq!(bv.value(0), 70_000, "7 at scale 4");
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_multi_table_same_column_name_different_types_resolve_per_table() {
    let _mysql_cdc = needs::<MysqlCdc>();
    use arrow::datatypes::DataType;
    let d = tempfile::tempdir().unwrap();
    let ta = unique_name("cdc_nm_int");
    let tb = unique_name("cdc_nm_dec");
    let tc = unique_name("cdc_nm_enum");
    let mut c = conn();
    for (t, ty) in [
        (&ta, "INT"),
        (&tb, "DECIMAL(10,2)"),
        (&tc, "ENUM('on','off')"),
    ] {
        c.query_drop(format!("DROP TABLE IF EXISTS {t}")).unwrap();
        c.query_drop(format!("CREATE TABLE {t} (id INT PRIMARY KEY, v {ty})"))
            .unwrap();
    }
    let (_g1, _g2, _g3) = (Table(ta.clone()), Table(tb.clone()), Table(tc.clone()));

    let out = d.path().join("out");
    let ckpt = d.path().join("cdc.ckpt");
    std::fs::create_dir_all(&out).unwrap();
    let rig = Rig::mysql_cdc(&ta)
        .tables(&[&ta, &tb, &tc])
        .export_named("app_cdc")
        .checkpoint_path(ckpt.clone())
        .dest_path(out.clone());
    let cfg = rig.config_path();

    run_rivet_ok(&cfg);
    c.query_drop(format!("INSERT INTO {ta} VALUES (1, -42)"))
        .unwrap();
    c.query_drop(format!("INSERT INTO {tb} VALUES (1, 13.37)"))
        .unwrap();
    c.query_drop(format!("INSERT INTO {tc} VALUES (1, 'off')"))
        .unwrap();
    run_rivet_ok(&cfg);

    let ty_of = |t: &str| {
        parquet_fields(&out.join(t))
            .into_iter()
            .find(|(n, _)| n == "v")
            .map(|(_, ty)| ty)
            .unwrap()
    };
    assert_eq!(ty_of(&ta), DataType::Int32, "a.v stays INT");
    assert_eq!(ty_of(&tb), DataType::Decimal128(10, 2), "b.v stays DECIMAL");
    assert_eq!(ty_of(&tc), DataType::Utf8, "c.v stays ENUM→Utf8");
    assert_eq!(parquet_one_string(&out.join(&tc), "v"), "off");
    use arrow::array::{Decimal128Array, Int32Array};
    let a = read_one_batch(&out.join(&ta));
    let av = a
        .column(a.schema().index_of("v").unwrap())
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert_eq!(av.value(0), -42);
    let b = read_one_batch(&out.join(&tb));
    let bv = b
        .column(b.schema().index_of("v").unwrap())
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .unwrap();
    assert_eq!(bv.value(0), 1337, "13.37 at scale 2");
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_cdc_initial_snapshot_covers_preexisting_rows() {
    let (_mysql_cdc, _duckdb) = needs::<(MysqlCdc, DuckDb)>();
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("cdc_init_my");
    let mut c = conn();
    c.query_drop(format!("DROP TABLE IF EXISTS {tbl}")).unwrap();
    c.query_drop(format!("CREATE TABLE {tbl} (id INT PRIMARY KEY, v INT)"))
        .unwrap();
    let _guard = Table(tbl.clone());
    c.query_drop(format!("INSERT INTO {tbl} VALUES (1,10),(2,20)"))
        .unwrap();

    let out = d.path().join("out");
    let ckpt = d.path().join("cdc.ckpt");
    std::fs::create_dir_all(&out).unwrap();
    let rig = Rig::mysql_cdc(&tbl)
        .cdc_line("initial: snapshot")
        .checkpoint_path(ckpt.clone())
        .dest_path(out.clone());
    let cfg = rig.config_path();

    run_rivet_ok(&cfg);
    let snap = out.join("snapshot");
    assert_eq!(
        manifest_rows(&snap),
        2,
        "pre-existing rows land in snapshot/"
    );
    assert_eq!(manifest_rows(&out), 0, "nothing to drain yet");
    assert_eq!(
        duckdb_dir_parquet_id_set(&snap)
            .into_iter()
            .collect::<Vec<i64>>(),
        vec![1, 2],
        "snapshot parquet must hold exactly the pre-existing ids (independent re-read)"
    );
    let snap_parts = || {
        std::fs::read_dir(&snap)
            .unwrap()
            .filter(|e| {
                e.as_ref()
                    .unwrap()
                    .path()
                    .extension()
                    .is_some_and(|x| x == "parquet")
            })
            .count()
    };
    assert_eq!(snap_parts(), 1);

    c.query_drop(format!("INSERT INTO {tbl} VALUES (3,30)"))
        .unwrap();
    run_rivet_ok(&cfg);
    assert_eq!(manifest_rows(&out), 1, "the post-snapshot change streams");
    assert_eq!(
        cdc_id_ops(&out),
        vec![(3, "insert".to_string())],
        "streamed parquet must hold exactly the post-snapshot change (not just a count of 1)"
    );
    assert_eq!(snap_parts(), 1, "run 2 must NOT re-snapshot");
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_initial_snapshot_leg_drops_batch_meta_columns_for_load_parity() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("cdc_init_meta");
    let mut c = conn();
    c.query_drop(format!("DROP TABLE IF EXISTS {tbl}")).unwrap();
    c.query_drop(format!("CREATE TABLE {tbl} (id INT PRIMARY KEY, v INT)"))
        .unwrap();
    let _guard = Table(tbl.clone());
    c.query_drop(format!("INSERT INTO {tbl} VALUES (1,10),(2,20)"))
        .unwrap();

    let out = d.path().join("out");
    let ckpt = d.path().join("cdc.ckpt");
    std::fs::create_dir_all(&out).unwrap();
    let rig = Rig::mysql_cdc(&tbl)
        .cdc_line("initial: snapshot")
        .export_line("meta_columns: { exported_at: true, row_hash: true }")
        .checkpoint_path(ckpt.clone())
        .dest_path(out.clone());
    let cfg = rig.config_path();
    run_rivet_ok(&cfg);

    let snap = out.join("snapshot");
    let snap_cols: Vec<String> = parquet_fields(&snap).into_iter().map(|(n, _)| n).collect();
    assert!(
        !snap_cols.iter().any(|c| c == "_rivet_exported_at"),
        "snapshot leg must NOT carry `_rivet_exported_at` — only the batch leg can \
         produce it, so it would break column parity with the CDC leg's __changes \
         append; got {snap_cols:?}"
    );
    assert!(
        snap_cols.iter().any(|c| c == "_rivet_row_hash"),
        "snapshot leg MUST carry `_rivet_row_hash` — both legs produce it, and a \
         column only one leg wrote leaves half the __changes table NULL; got \
         {snap_cols:?}"
    );
    assert!(
        snap_cols.iter().any(|c| c == "id") && snap_cols.iter().any(|c| c == "v"),
        "snapshot leg still carries the source columns; got {snap_cols:?}"
    );

    c.query_drop(format!("INSERT INTO {tbl} VALUES (3,30)"))
        .unwrap();
    run_rivet_ok(&cfg);
    let cdc_cols: Vec<String> = parquet_fields(&out).into_iter().map(|(n, _)| n).collect();
    let cdc_data: Vec<&String> = cdc_cols.iter().filter(|c| !c.starts_with("__")).collect();
    let snap_data: Vec<&String> = snap_cols.iter().filter(|c| !c.starts_with("__")).collect();
    assert_eq!(
        cdc_data, snap_data,
        "the CDC stream's data columns must equal the snapshot's — else the shared \
         __changes append mismatches"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_initial_snapshot_vanished_slot_fails_loudly_not_recreates() {
    let postgres_cdc = needs::<PostgresCdc>();
    use postgres::NoTls;
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("cdc_init_vslot");
    let slot = unique_name("rivet_initv_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id INT PRIMARY KEY, v INT); \
         INSERT INTO {tbl} VALUES (1,10)"
    ))
    .unwrap();
    let _tbl = PgTable::adopt_on(&postgres_cdc.url(), tbl.clone());

    let out = d.path().join("out");
    std::fs::create_dir_all(&out).unwrap();
    let rig = Rig::pg_cdc(&tbl, &slot)
        .cdc_line("initial: snapshot")
        .dest_path(out.clone());
    let cfg = rig.config_path();

    run_rivet_ok(&cfg);
    assert_eq!(manifest_rows(&out.join("snapshot")), 1);

    c.execute("SELECT pg_drop_replication_slot($1)", &[&slot])
        .unwrap();
    c.execute(&format!("INSERT INTO {tbl} VALUES (2,20)"), &[])
        .unwrap();

    let res = run_rivet_env(&["run", "--config", cfg.to_str().unwrap()], &[]);
    assert!(
        !res.status.success(),
        "a vanished slot with a completed snapshot behind it must FAIL, not silently re-anchor"
    );
    let stderr = String::from_utf8_lossy(&res.stderr);
    let expected = format!(
        "pg cdc: slot '{slot}' is missing but this export's snapshot is on record (the \
         state DB's `cdc_snapshot` row or the destination's snapshot/_SUCCESS marker) — the slot \
         was dropped or invalidated, and the changes since then are no longer in the log. \
         {REBASELINE_REMEDY}"
    );
    assert!(
        stderr.contains(&expected),
        "the refusal must name the snapshot it found, and only that:\n{stderr}"
    );
}

/// The slot-created warning's remedy, followed as printed.
#[test]
#[ignore = "live: requires docker compose postgres (wal_level=logical) + the rivet-duckdb oracle"]
fn postgres_cdc_rebaseline_remedy_recovers_the_lost_rows() {
    let postgres_cdc = needs::<PostgresCdc>();
    use postgres::NoTls;
    let tbl = unique_name("cdc_slotgap");
    let slot = unique_name("rivet_slotgap");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id INT PRIMARY KEY, v INT)"
    ))
    .unwrap();
    let _tbl = PgTable::adopt_on(&postgres_cdc.url(), tbl.clone());
    let mut rig = Rig::pg_cdc(&tbl, &slot);
    rig.run_ok();
    c.batch_execute(&format!("INSERT INTO {tbl} VALUES (1, 10)"))
        .unwrap();
    rig.run_ok();
    c.execute("SELECT pg_drop_replication_slot($1)", &[&slot])
        .unwrap();
    c.batch_execute(&format!("INSERT INTO {tbl} VALUES (2, 20)"))
        .unwrap();
    let said = rig.run_ok_capture_known_defect(
        "undelivered rows",
        "known defect: a PostgreSQL slot dropped under a stream with no checkpoint or baseline \
         is re-created with only a warning, so the row written in the gap is lost until the \
         warning's re-baseline runs",
    );
    assert!(
        said.contains(&format!("pg cdc: creating replication slot '{slot}'"))
            && said.contains(REBASELINE_REMEDY),
        "the re-created slot warns with the re-baseline remedy:\n{said}"
    );
    follow_rebaseline_remedy(&mut rig, false);
    assert_eq!(
        dir_parquet_id_set(&rig.out_dir().join("snapshot")),
        [1, 2].into(),
        "the remedy's baseline holds the row written while the slot was gone"
    );
}

/// A slot lost under a completed baseline.
#[test]
#[ignore = "live: requires docker compose postgres (wal_level=logical) + the rivet-duckdb oracle"]
fn postgres_cdc_log_gone_before_the_first_changes_run_is_refused() {
    let postgres_cdc = needs::<PostgresCdc>();
    use postgres::NoTls;
    let tbl = unique_name("cdc_slotref");
    let slot = unique_name("rivet_slotref");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id INT PRIMARY KEY, v INT); \
         INSERT INTO {tbl} VALUES (1, 10)"
    ))
    .unwrap();
    let _tbl = PgTable::adopt_on(&postgres_cdc.url(), tbl.clone());
    let mut rig = Rig::pg_cdc(&tbl, &slot).cdc_line("initial: snapshot");
    rig.run_ok();
    c.execute("SELECT pg_drop_replication_slot($1)", &[&slot])
        .unwrap();
    c.batch_execute(&format!("INSERT INTO {tbl} VALUES (2, 20)"))
        .unwrap();
    let said = rig.run_expect_fail();
    assert!(
        said.contains("is missing but this export's snapshot is on record")
            && said.contains(REBASELINE_REMEDY),
        "the refusal names the re-baseline remedy:\n{said}"
    );
    follow_rebaseline_remedy(&mut rig, true);
    assert_eq!(
        dir_parquet_id_set(&rig.out_dir().join("snapshot")),
        [1, 2].into(),
        "the re-read baseline holds the row written while the slot was gone"
    );
}

/// A `tables:` stream whose slot was lost under a completed baseline.
#[test]
#[ignore = "live: requires docker compose postgres (wal_level=logical) + the rivet-duckdb oracle"]
fn pg_multi_table_missing_slot_refusal_remedy_re_reads_every_table() {
    let postgres_cdc = needs::<PostgresCdc>();
    use postgres::NoTls;
    let (ta, tb) = (unique_name("cdc_mrb_a"), unique_name("cdc_mrb_b"));
    let slot = unique_name("rivet_mrb_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    for t in [&ta, &tb] {
        c.batch_execute(&format!(
            "DROP TABLE IF EXISTS {t}; CREATE TABLE {t} (id INT PRIMARY KEY, v INT); \
             INSERT INTO {t} VALUES (1, 10)"
        ))
        .unwrap();
    }
    let _guards = (
        PgTable::adopt_on(&postgres_cdc.url(), ta.clone()),
        PgTable::adopt_on(&postgres_cdc.url(), tb.clone()),
    );
    let mut rig = Rig::pg_cdc(&ta, &slot)
        .tables(&[&ta, &tb])
        .cdc_line("initial: snapshot");
    rig.run_ok();
    c.execute("SELECT pg_drop_replication_slot($1)", &[&slot])
        .unwrap();
    for t in [&ta, &tb] {
        c.execute(&format!("INSERT INTO {t} VALUES (2, 20)"), &[])
            .unwrap();
    }
    let said = rig.run_expect_fail();
    assert!(
        said.contains("is missing but this export's snapshot is on record")
            && said.contains(REBASELINE_REMEDY),
        "the refusal names the re-baseline remedy:\n{said}"
    );
    follow_rebaseline_remedy(&mut rig, true);
    for t in [&ta, &tb] {
        assert_eq!(
            dir_parquet_id_set(&rig.out_dir().join(t).join("snapshot")),
            [1, 2].into(),
            "table {t}: the re-read baseline holds the row written while the slot was gone"
        );
    }
}

/// A truncate after its rows went out as change parts.
#[test]
#[ignore = "live: requires docker compose postgres (wal_level=logical) + the rivet-duckdb oracle"]
fn pg_truncate_refusal_remedy_leaves_no_removed_row_live_in_the_prefix() {
    let postgres_cdc = needs::<PostgresCdc>();
    use postgres::NoTls;
    let tbl = unique_name("cdc_trrb");
    let slot = unique_name("rivet_trrb");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id INT PRIMARY KEY, v INT)"
    ))
    .unwrap();
    let _tbl = PgTable::adopt_on(&postgres_cdc.url(), tbl.clone());
    let mut rig = Rig::pg_cdc(&tbl, &slot);
    rig.run_ok();
    c.execute(&format!("INSERT INTO {tbl} VALUES (1, 10)"), &[])
        .unwrap();
    rig.run_ok();
    c.execute(&format!("TRUNCATE {tbl}"), &[]).unwrap();
    c.execute(&format!("INSERT INTO {tbl} VALUES (2, 20)"), &[])
        .unwrap();
    let said = rig.run_expect_fail();
    assert!(
        said.contains("was TRUNCATEd") && said.contains(REBASELINE_REMEDY),
        "the refusal names the slot advance and the re-baseline remedy:\n{said}"
    );
    let past: String = c
        .query_one(&past_the_truncate_sql(&slot, &tbl), &[])
        .unwrap()
        .get(0);
    c.execute(
        &format!("SELECT pg_replication_slot_advance('{slot}', '{past}')"),
        &[],
    )
    .unwrap();
    follow_rebaseline_remedy(&mut rig, false);
    assert_eq!(
        dir_parquet_id_set(&rig.out_dir().join("snapshot")),
        [2].into(),
        "the remedy's baseline holds the row written after the truncate, and only it"
    );
}

/// A `tables:` stream whose truncate transaction also wrote another table.
#[test]
#[ignore = "live: requires docker compose postgres (wal_level=logical) + the rivet-duckdb oracle"]
fn pg_multi_table_truncate_remedy_recovers_the_other_tables_row_the_advance_skipped() {
    let postgres_cdc = needs::<PostgresCdc>();
    use postgres::NoTls;
    let (ta, tb) = (unique_name("cdc_mtr_a"), unique_name("cdc_mtr_b"));
    let slot = unique_name("rivet_mtr_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    for t in [&ta, &tb] {
        c.batch_execute(&format!(
            "DROP TABLE IF EXISTS {t}; CREATE TABLE {t} (id INT PRIMARY KEY, v INT); \
             INSERT INTO {t} VALUES (1, 10)"
        ))
        .unwrap();
    }
    let _guards = (
        PgTable::adopt_on(&postgres_cdc.url(), ta.clone()),
        PgTable::adopt_on(&postgres_cdc.url(), tb.clone()),
    );
    let mut rig = Rig::pg_cdc(&ta, &slot)
        .tables(&[&ta, &tb])
        .cdc_line("initial: snapshot");
    rig.run_ok();
    c.batch_execute(&format!(
        "BEGIN; TRUNCATE {ta}; INSERT INTO {tb} VALUES (2, 20); COMMIT"
    ))
    .unwrap();
    c.execute(&format!("INSERT INTO {ta} VALUES (2, 20)"), &[])
        .unwrap();
    let said = rig.run_expect_fail();
    assert!(
        said.contains("was TRUNCATEd") && said.contains(REBASELINE_REMEDY),
        "the refusal names the slot advance and the re-baseline remedy:\n{said}"
    );
    let past: String = c
        .query_one(&past_the_truncate_sql(&slot, &ta), &[])
        .unwrap()
        .get(0);
    c.execute(
        &format!("SELECT pg_replication_slot_advance('{slot}', '{past}')"),
        &[],
    )
    .unwrap();
    follow_rebaseline_remedy(&mut rig, true);
    assert_eq!(
        dir_parquet_id_set(&rig.out_dir().join(&ta).join("snapshot")),
        [2].into(),
        "the truncated table's baseline holds only the row written after the truncate"
    );
    assert_eq!(
        dir_parquet_id_set(&rig.out_dir().join(&tb).join("snapshot")),
        [1, 2].into(),
        "the other table's baseline holds the row its truncate transaction wrote"
    );
}

/// Three empty `(id, v)` tables on the PostgreSQL CDC stand, their guards, and a connection.
fn pg_trio(label: &str) -> ([String; 3], Vec<PgTable>, postgres::Client) {
    let names = ["a", "b", "c"].map(|x| unique_name(&format!("{label}_{x}")));
    let mut c =
        postgres::Client::connect(postgres_cdc_url(), postgres::NoTls).expect("connect postgres");
    for t in &names {
        c.batch_execute(&format!(
            "DROP TABLE IF EXISTS {t}; CREATE TABLE {t} (id INT PRIMARY KEY, v INT)"
        ))
        .unwrap();
    }
    let guards = names
        .iter()
        .map(|t| PgTable::adopt_on(postgres_cdc_url(), t.clone()))
        .collect();
    (names, guards, c)
}

/// Three empty `(id, v)` tables on the MySQL CDC stand, their guards, and a connection.
fn mysql_trio(label: &str) -> ([String; 3], [Table; 3], mysql::PooledConn) {
    let names = ["a", "b", "c"].map(|x| unique_name(&format!("{label}_{x}")));
    let mut c = conn();
    for t in &names {
        c.query_drop(format!("DROP TABLE IF EXISTS {t}")).unwrap();
        c.query_drop(format!("CREATE TABLE {t} (id INT PRIMARY KEY, v INT)"))
            .unwrap();
    }
    (names.clone(), names.map(Table), c)
}

/// How a churn reaches one table of a [`Trio`].
pub(crate) type Churner = Box<dyn FnMut(&str, Churn)>;

/// Three captured tables of the source `kind`, the rig that streams the first, how a churn reaches each, and what it holds: the tables' guards.
pub(crate) struct Trio {
    pub(crate) rig: Rig,
    pub(crate) names: [String; 3],
    pub(crate) exec: Churner,
    _held: Box<dyn std::any::Any>,
}

/// [`Trio`] of the source `kind` under `tag`; SQL Server builds no three-table capture.
pub(crate) fn cdc_trio(kind: SourceType, tag: &str) -> Trio {
    match LiveSource::of(kind) {
        LiveSource::Sql(SqlEngine::Pg) => {
            let (names, guards, mut c) = pg_trio(tag);
            let slot = unique_name("rivet_rejoin_slot");
            Trio {
                rig: Rig::pg_cdc(&names[0], &slot),
                names,
                exec: Box::new(move |t, op| c.batch_execute(&op.sql(t)).unwrap()),
                _held: Box::new((Slot::new(slot), guards)),
            }
        }
        LiveSource::Sql(SqlEngine::Mysql) => {
            let (names, guards, mut c) = mysql_trio(tag);
            Trio {
                rig: Rig::mysql_cdc(&names[0]),
                names,
                exec: Box::new(move |t, op| c.query_drop(op.sql(t)).unwrap()),
                _held: Box::new(guards),
            }
        }
        LiveSource::Sql(SqlEngine::Mssql) => no_cell(kind),
        #[cfg(feature = "oracle")]
        LiveSource::Sql(SqlEngine::Oracle) => {
            let (tables, names) = crate::live_cdc_oracledb::ora_trio(tag);
            Trio {
                rig: Rig::oracle_cdc(tables[0].name()),
                names,
                exec: Box::new(|t, op| ora_exec(&op.sql(t))),
                _held: Box::new(tables),
            }
        }
        LiveSource::Mongo => {
            let db = unique_name(tag);
            let m = MongoTest::connect(mongo_rs_port(), &db);
            let guard = MongoDbGuard {
                port: mongo_rs_port(),
                db: db.clone(),
            };
            Trio {
                rig: Rig::mongo_cdc("a").source_url(&MongoTest::url(mongo_rs_port(), &db)),
                names: ["a", "b", "c"].map(String::from),
                exec: Box::new(move |t, op| crate::live_cdc_mongo::mongo_churn(&m, t, op)),
                _held: Box::new(guard),
            }
        }
    }
}

/// RIVET_STATE_CDC_TABLE_REJOINED: a table of a stream of the source `kind` removed from `tables:` and put back is refused until it is re-baselined.
fn a_table_removed_from_tables_and_put_back_is_refused_until_rebaselined(kind: SourceType) {
    needs_stream::<()>(kind);
    let mut trio = cdc_trio(kind, "cdc_rejoin");
    let [a, b, c] = &trio.names;
    a_table_put_back_is_refused_until_rebaselined(trio.rig, [a, b, c], &mut *trio.exec);
}

#[test]
#[ignore = "live: requires docker compose postgres (wal_level=logical) + the rivet-duckdb oracle"]
fn postgres_cdc_table_switched_over_a_baseline_is_refused_then_continues() {
    let _postgres_cdc = needs::<PostgresCdc>();
    let (t, _guards, mut c) = pg_trio("cdc_switch");
    let slot = unique_name("rivet_switch_slot");
    let _slot = Slot::new(slot.clone());
    a_table_switched_over_a_baseline_is_refused_and_switched_back_continues(
        Rig::pg_cdc(&t[0], &slot),
        [&t[0], &t[1]],
        &|r, t| r.repoint(t),
        &mut |t, op| c.batch_execute(&op.sql(t)).unwrap(),
    );
}

#[test]
#[ignore = "live: requires docker compose --profile cdc mysql-cdc + the rivet-duckdb oracle"]
fn mysql_cdc_table_switched_over_a_baseline_is_refused_then_continues() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let (t, _guards, mut c) = mysql_trio("cdc_switch");
    a_table_switched_over_a_baseline_is_refused_and_switched_back_continues(
        Rig::mysql_cdc(&t[0]),
        [&t[0], &t[1]],
        &|r, t| r.repoint(t),
        &mut |t, op| c.query_drop(op.sql(t)).unwrap(),
    );
}

/// Unchanged: a table added to `tables:` that the stream never captured gets its baseline.
#[test]
#[ignore = "live: requires docker compose postgres (wal_level=logical) + the rivet-duckdb oracle"]
fn pg_table_added_to_tables_mid_stream_is_baselined() {
    let _postgres_cdc = needs::<PostgresCdc>();
    let ([ta, tb, tc], _guards, mut c) = pg_trio("cdc_join");
    let slot = unique_name("rivet_join_slot");
    let _slot = Slot::new(slot.clone());
    for t in [&ta, &tb, &tc] {
        c.batch_execute(&format!("INSERT INTO {t} VALUES (1, 10), (2, 20)"))
            .unwrap();
    }
    let mut rig = Rig::pg_cdc(&ta, &slot)
        .tables(&[&ta, &tc])
        .cdc_line("initial: snapshot");
    rig.run_ok();
    rig = rig.tables(&[&ta, &tb, &tc]);
    rig.run_ok();
    assert_eq!(
        dir_parquet_id_set(&rig.out_dir().join(&tb).join("snapshot")),
        [1, 2].into(),
        "the joining table's baseline holds its rows"
    );
}

/// `rollover: 1` in config mode, over each slot kind.
#[test]
#[ignore = "live: requires docker compose postgres (wal_level=logical) + the rivet-duckdb oracle"]
fn pg_cdc_rollover_1_delivers_the_commits_behind_an_idle_runs_barrier() {
    let _postgres_cdc = needs::<PostgresCdc>();
    for text in [false, true] {
        let mut s = CdcScenario::pg_with("cdc_roll1", "id BIGINT PRIMARY KEY, v BIGINT", |r, _| {
            r.cdc("rollover: 1")
        });
        if text {
            s = s.on_text_slot();
        }
        s.rig.run_ok();
        s.rig.run_ok();
        for id in 1..=3 {
            s.insert(id);
        }
        s.rig.run_ok();
        assert_eq!(
            dir_parquet_id_set(&s.rig.out_dir()),
            [1, 2, 3].into(),
            "three single-row commits behind two idle runs' barriers"
        );
    }
}

/// A changes-only stream `s` that ran once and whose checkpoint is deleted is refused by code on two runs, and the re-baseline remedy it prints delivers the row written meanwhile; returns the rig for the caller to grade its snapshot.
pub(crate) fn missing_checkpoint_remedy_rebaselines(mut s: CdcScenario) -> Rig {
    s.insert(1);
    s.rig.run_ok();
    std::fs::remove_file(s.rig.checkpoint()).expect("the checkpoint the run wrote");
    s.insert(2);
    let want = Refused::by_code("RIVET_SOURCE_CDC_CHECKPOINT_INVALID", 5);
    let out = s.rig.run_args(&[]);
    assert_refused(&out, want);
    let said = String::from_utf8_lossy(&out.stderr).to_string();
    assert!(
        said.contains("is missing, but the state DB records that export")
            && said.contains("rivet state reset -c")
            && said.contains(REBASELINE_REMEDY),
        "the refusal names the state record and both remedies:\n{said}"
    );
    assert_refused(&s.rig.run_args(&[]), want);
    follow_rebaseline_remedy(&mut s.rig, false);
    s.rig
}

/// The printed re-baseline remedy for a lost changes-only checkpoint re-reads the missed row.
#[test]
#[ignore = "live: requires docker compose --profile cdc mysql-cdc + the rivet-duckdb oracle"]
fn mysql_missing_checkpoint_refusal_on_a_changes_only_stream_remedy_recovers_the_row_written_while_it_was_gone()
 {
    let _mysql_cdc = needs::<MysqlCdc>();
    let s = CdcScenario::mysql_with("cdc_ckgap", "id INT PRIMARY KEY, v BIGINT", |r, _| r);
    s.rig.run_ok();
    let rig = missing_checkpoint_remedy_rebaselines(s);
    assert_eq!(
        dir_parquet_id_set(&rig.out_dir().join("snapshot")),
        [1, 2].into(),
        "the remedy's baseline holds the row written while the checkpoint was gone"
    );
}

#[test]
#[ignore = "live: requires docker compose --profile cdc mysql-cdc + the rivet-duckdb oracle"]
fn mysql_lost_checkpoint_on_a_changes_only_stream_is_refused_not_reanchored() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let mut s = CdcScenario::mysql_with("cdc_ckno", "id INT PRIMARY KEY, v BIGINT", |r, _| r);
    assert_a_lost_checkpoint_is_refused_not_reanchored(&mut s, false);
}

#[test]
#[ignore = "live: requires docker compose --profile cdc mysql-cdc + the rivet-duckdb oracle"]
fn mysql_lost_checkpoint_under_a_baseline_stream_is_refused_not_reanchored() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let mut s = CdcScenario::mysql_with("cdc_cksn", "id INT PRIMARY KEY, v BIGINT", |r, _| {
        r.cdc_line("initial: snapshot")
    });
    assert_a_lost_checkpoint_is_refused_not_reanchored(&mut s, true);
}

#[test]
#[ignore = "live: requires docker compose --profile cdc mysql-cdc + the rivet-duckdb oracle"]
fn mysql_state_reset_lifts_a_lost_checkpoint_refusal() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let mut s = CdcScenario::mysql_with("cdc_ckrst", "id INT PRIMARY KEY, v BIGINT", |r, _| r);
    assert_state_reset_lifts_a_lost_checkpoint_refusal(&mut s);
}

/// A checkpoint lost under a completed baseline.
#[test]
#[ignore = "live: requires docker compose --profile cdc mysql-cdc + the rivet-duckdb oracle"]
fn mysql_cdc_rebaseline_remedy_recovers_the_lost_rows() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let mut s = CdcScenario::mysql_with("cdc_ckref", "id INT PRIMARY KEY, v BIGINT", |r, _| {
        r.cdc_line("initial: snapshot")
    });
    s.insert(1);
    s.rig.run_ok();
    std::fs::remove_file(s.rig.checkpoint()).expect("the checkpoint the run wrote");
    s.insert(2);
    let said = s.rig.run_expect_fail();
    assert!(
        said.contains("is missing but prior-run evidence exists")
            && said.contains(REBASELINE_REMEDY),
        "the refusal names the re-baseline remedy:\n{said}"
    );
    follow_rebaseline_remedy(&mut s.rig, true);
    assert_eq!(
        dir_parquet_id_set(&s.rig.out_dir().join("snapshot")),
        [1, 2].into(),
        "the re-read baseline holds the row written while the checkpoint was gone"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_mixed_transaction_ending_on_uncaptured_table_advances_checkpoint() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let d = tempfile::tempdir().unwrap();
    let orders = unique_name("cdc_mix_orders");
    let audit = unique_name("cdc_mix_audit");
    let mut c = conn();
    for t in [&orders, &audit] {
        c.query_drop(format!("DROP TABLE IF EXISTS {t}")).unwrap();
        c.query_drop(format!("CREATE TABLE {t} (id INT PRIMARY KEY, v INT)"))
            .unwrap();
    }
    let (_g1, _g2) = (Table(orders.clone()), Table(audit.clone()));

    let out1 = d.path().join("out1");
    let out2 = d.path().join("out2");
    let ckpt = d.path().join("cdc.ckpt");
    std::fs::create_dir_all(&out1).unwrap();
    std::fs::create_dir_all(&out2).unwrap();
    run_rivet_ok(&cdc_config(&d, &orders, &ckpt, &out1));

    c.query_drop("START TRANSACTION").unwrap();
    c.query_drop(format!("INSERT INTO {orders} VALUES (1, 10)"))
        .unwrap();
    c.query_drop(format!("INSERT INTO {audit} VALUES (1, 99)"))
        .unwrap();
    c.query_drop("COMMIT").unwrap();

    run_rivet_ok(&cdc_config(&d, &orders, &ckpt, &out1));
    assert_eq!(
        cdc_id_ops(&out1),
        vec![(1, "insert".to_string())],
        "exactly the ORDERS row — the audit row must not be routed here"
    );

    run_rivet_ok(&cdc_config(&d, &orders, &ckpt, &out2));
    assert_eq!(
        manifest_rows(&out2),
        0,
        "checkpoint must have advanced past the mixed transaction"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_cdc_mixed_transaction_ending_on_uncaptured_table_advances_checkpoint() {
    let postgres_cdc = needs::<PostgresCdc>();
    use postgres::NoTls;
    let d = tempfile::tempdir().unwrap();
    let orders = unique_name("cdc_mixp_o");
    let audit = unique_name("cdc_mixp_a");
    let slot = unique_name("rivet_mixp_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {orders}; DROP TABLE IF EXISTS {audit}; \
         CREATE TABLE {orders} (id INT PRIMARY KEY, v INT); \
         CREATE TABLE {audit} (id INT PRIMARY KEY, v INT)"
    ))
    .unwrap();
    let (_t1, _t2) = (
        PgTable::adopt_on(&postgres_cdc.url(), orders.clone()),
        PgTable::adopt_on(&postgres_cdc.url(), audit.clone()),
    );
    anchor_slot(&mut c, &slot, &[&orders, &audit]);
    c.batch_execute(&format!(
        "BEGIN; INSERT INTO {orders} VALUES (1,10); INSERT INTO {audit} VALUES (1,99); COMMIT;"
    ))
    .unwrap();

    let out1 = d.path().join("out1");
    let out2 = d.path().join("out2");
    std::fs::create_dir_all(&out1).unwrap();
    std::fs::create_dir_all(&out2).unwrap();
    run_rivet_ok(&pg_cdc_config(&d, &orders, &slot, &out1));
    assert_eq!(
        cdc_id_ops(&out1),
        vec![(1, "insert".to_string())],
        "exactly the ORDERS row — the audit row must not be routed here"
    );
    run_rivet_ok(&pg_cdc_config(&d, &orders, &slot, &out2));
    assert_eq!(
        manifest_rows(&out2),
        0,
        "slot advanced past the mixed transaction"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_schema_qualified_table_config_captures_events() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("cdc_qual_my");
    let mut c = conn();
    c.query_drop(format!("DROP TABLE IF EXISTS {tbl}")).unwrap();
    c.query_drop(format!("CREATE TABLE {tbl} (id INT PRIMARY KEY, v INT)"))
        .unwrap();
    let _guard = Table(tbl.clone());

    let out = d.path().join("out");
    let ckpt = d.path().join("cdc.ckpt");
    std::fs::create_dir_all(&out).unwrap();
    let qualified = format!("rivet.{tbl}");
    run_rivet_ok(&cdc_config(&d, &qualified, &ckpt, &out));
    c.query_drop(format!("INSERT INTO {tbl} VALUES (1, 10)"))
        .unwrap();
    run_rivet_ok(&cdc_config(&d, &qualified, &ckpt, &out));
    assert_eq!(
        cdc_id_ops(&out),
        vec![(1, "insert".to_string())],
        "a db-qualified table: the ROW must land, not merely a count of 1"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_cdc_schema_qualified_table_config_captures_events() {
    let postgres_cdc = needs::<PostgresCdc>();
    use postgres::NoTls;
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("cdc_qual_pg");
    let slot = unique_name("rivet_qual_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id INT PRIMARY KEY, v INT)"
    ))
    .unwrap();
    let _tbl = PgTable::adopt_on(&postgres_cdc.url(), tbl.clone());
    anchor_slot(&mut c, &slot, &[&tbl]);
    c.execute(&format!("INSERT INTO {tbl} VALUES (1, 10)"), &[])
        .unwrap();

    let out = d.path().join("out");
    std::fs::create_dir_all(&out).unwrap();
    let qualified = format!("public.{tbl}");
    run_rivet_ok(&pg_cdc_config(&d, &qualified, &slot, &out));
    assert_eq!(
        cdc_id_ops(&out),
        vec![(1, "insert".to_string())],
        "a schema-qualified table: the ROW must land, not merely a count of 1"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_initial_snapshot_of_an_empty_table_converges_despite_skip_empty() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("cdc_init_empty");
    let mut c = conn();
    c.query_drop(format!("DROP TABLE IF EXISTS {tbl}")).unwrap();
    c.query_drop(format!("CREATE TABLE {tbl} (id INT PRIMARY KEY, v INT)"))
        .unwrap();
    let _guard = Table(tbl.clone());

    let out = d.path().join("out");
    let ckpt = d.path().join("cdc.ckpt");
    std::fs::create_dir_all(&out).unwrap();
    let rig = Rig::mysql_cdc(&tbl)
        .cdc_line("initial: snapshot")
        .export_line("skip_empty: true")
        .checkpoint_path(ckpt.clone())
        .dest_path(out.clone());
    let cfg = rig.config_path();

    run_rivet_ok(&cfg);
    let marker = out.join("snapshot").join("_SUCCESS");
    assert!(
        marker.exists(),
        "an EMPTY snapshot must still write _SUCCESS or the handoff never converges"
    );
    let stamp = std::fs::metadata(&marker).unwrap().modified().unwrap();

    c.query_drop(format!("INSERT INTO {tbl} VALUES (1, 10)"))
        .unwrap();
    run_rivet_ok(&cfg);
    assert_eq!(
        std::fs::metadata(&marker).unwrap().modified().unwrap(),
        stamp,
        "run 2 must not re-snapshot"
    );
    assert_eq!(manifest_rows(&out), 1, "the change streams normally");
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn postgres_cdc_initial_snapshot_covers_preexisting_rows() {
    let (postgres_cdc, _duckdb) = needs::<(PostgresCdc, DuckDb)>();
    use postgres::NoTls;
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("cdc_init_pg");
    let slot = unique_name("rivet_init_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id INT PRIMARY KEY, v INT); \
         INSERT INTO {tbl} VALUES (1,10),(2,20)"
    ))
    .unwrap();
    let _tbl = PgTable::adopt_on(&postgres_cdc.url(), tbl.clone());

    let out = d.path().join("out");
    std::fs::create_dir_all(&out).unwrap();
    let rig = Rig::pg_cdc(&tbl, &slot)
        .cdc_line("initial: snapshot")
        .dest_path(out.clone());
    let cfg = rig.config_path();

    run_rivet_ok(&cfg);
    assert_eq!(manifest_rows(&out.join("snapshot")), 2);
    assert_eq!(
        duckdb_dir_parquet_id_set(&out.join("snapshot"))
            .into_iter()
            .collect::<Vec<i64>>(),
        vec![1, 2],
        "snapshot parquet must hold exactly the pre-existing ids (independent re-read)"
    );
    assert_eq!(manifest_rows(&out), 0);

    c.execute(&format!("INSERT INTO {tbl} VALUES (3,30)"), &[])
        .unwrap();
    run_rivet_ok(&cfg);
    assert_eq!(manifest_rows(&out), 1, "the post-snapshot change streams");
    assert_eq!(
        cdc_id_ops(&out),
        vec![(3, "insert".to_string())],
        "streamed parquet must hold exactly the post-snapshot change (not just a count of 1)"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_column_overrides_apply_like_batch() {
    let mysql_cdc = needs::<MysqlCdc>();
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("cdc_ovr");
    let mut c = conn();
    c.query_drop(format!("DROP TABLE IF EXISTS {tbl}")).unwrap();
    c.query_drop(format!(
        "CREATE TABLE {tbl} (id INT PRIMARY KEY, bigu BIGINT UNSIGNED)"
    ))
    .unwrap();
    let _guard = Table(tbl.clone());

    let ckpt = d.path().join("cdc.ckpt");
    Rig::mysql_cdc(&tbl)
        .checkpoint_path(ckpt.clone())
        .pin_binlog_here();
    c.query_drop(format!(
        "INSERT INTO {tbl} VALUES (1, 18446744073709551615)"
    ))
    .unwrap();

    let cdc_out = d.path().join("cdc");
    let batch_out = d.path().join("batch");
    std::fs::create_dir_all(&cdc_out).unwrap();
    std::fs::create_dir_all(&batch_out).unwrap();
    let cdc_rig = Rig::mysql_cdc(&tbl)
        .export_line("columns: { bigu: \"decimal(20,0)\" }")
        .checkpoint_path(ckpt.clone())
        .dest_path(cdc_out.clone());
    let batch_rig = Rig::mysql_batch(&tbl)
        .export_named(&format!("{tbl}_batch"))
        .source_url(&mysql_cdc.url())
        .export_line("columns: { bigu: \"decimal(20,0)\" }")
        .dest_path(batch_out.clone());
    run_rivet_ok(&cdc_rig.config_path());
    run_rivet_ok(&batch_rig.config_path());

    let fields: std::collections::HashMap<_, _> = parquet_fields(&cdc_out).into_iter().collect();
    assert_eq!(
        fields.get("bigu"),
        Some(&arrow::datatypes::DataType::Decimal128(20, 0)),
        "the override must reach the CDC schema"
    );
    assert_cdc_matches_batch(&cdc_out, &batch_out);
}

/// A `float64` override on a MySQL DECIMAL reads the binlog's decimal text as the server's own DOUBLE, in CDC and batch alike.
#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_cdc_float_override_on_a_decimal_matches_the_servers_double_and_batch() {
    let mysql_cdc = needs::<MysqlCdc>();
    use arrow::array::{Array, Float64Array, Int32Array};
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("cdc_f64dec");
    let mut c = conn();
    c.query_drop(format!(
        "CREATE TABLE {tbl} (id INT PRIMARY KEY, amount DECIMAL(10,2))"
    ))
    .unwrap();
    let _guard = Table(tbl.clone());
    let ckpt = d.path().join("cdc.ckpt");
    Rig::mysql_cdc(&tbl)
        .checkpoint_path(ckpt.clone())
        .pin_binlog_here();
    c.query_drop(format!(
        "INSERT INTO {tbl} VALUES (1, 12345.67), (2, -0.10), (3, 0.05), (4, NULL)"
    ))
    .unwrap();
    let want: Vec<(i32, Option<f64>)> = c
        .query(format!(
            "SELECT id, CAST(amount AS DOUBLE) FROM {tbl} ORDER BY id"
        ))
        .unwrap();

    let cdc_out = d.path().join("cdc");
    let batch_out = d.path().join("batch");
    std::fs::create_dir_all(&cdc_out).unwrap();
    std::fs::create_dir_all(&batch_out).unwrap();
    Rig::mysql_cdc(&tbl)
        .export_line("columns: { amount: float64 }")
        .checkpoint_path(ckpt)
        .dest_path(cdc_out.clone())
        .run_ok();
    Rig::mysql_batch(&tbl)
        .export_named(&format!("{tbl}_batch"))
        .source_url(&mysql_cdc.url())
        .export_line("columns: { amount: float64 }")
        .dest_path(batch_out.clone())
        .run_ok();

    let b = read_one_batch(&cdc_out);
    let ids = b
        .column_by_name("id")
        .unwrap()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let amounts = b
        .column_by_name("amount")
        .unwrap()
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("the override makes the CDC column Float64");
    let mut got: Vec<(i32, Option<f64>)> = (0..b.num_rows())
        .map(|i| {
            (
                ids.value(i),
                (!amounts.is_null(i)).then(|| amounts.value(i)),
            )
        })
        .collect();
    got.sort_by_key(|r| r.0);
    assert_eq!(
        got, want,
        "CDC values must equal MySQL's own CAST(amount AS DOUBLE)"
    );
    assert_cdc_matches_batch(&cdc_out, &batch_out);
}

/// A bare PostgreSQL `numeric` arrives on CDC as the server's exact text, labelled server_text.
#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_cdc_bare_numeric_is_delivered_as_labelled_server_text() {
    let postgres_cdc = needs::<PostgresCdc>();
    use arrow::array::{Array, Int64Array, StringArray};
    use postgres::NoTls;
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("cdc_bare_num");
    let slot = unique_name("rivet_bare_num_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, n NUMERIC)"
    ))
    .unwrap();
    let _tbl = PgTable::adopt_on(&postgres_cdc.url(), tbl.clone());
    anchor_slot(&mut c, &slot, &[&tbl]);
    c.batch_execute(&format!(
        "INSERT INTO {tbl} VALUES (1, 1.50), (2, -0.000001234),
           (3, 123456789012345678901234567890.123456789012), (4, 'NaN'), (5, NULL)"
    ))
    .unwrap();
    let want: Vec<(i64, Option<String>)> = c
        .query(&format!("SELECT id, n::text FROM {tbl} ORDER BY id"), &[])
        .unwrap()
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect();

    let out = d.path().join("cdc");
    std::fs::create_dir_all(&out).unwrap();
    let said = Rig::pg_cdc(&tbl, &slot)
        .dest_path(out.clone())
        .run_ok_capture();
    assert!(
        !said.contains("fidelity="),
        "a server-text column is not a policy violation: {said}"
    );

    let b = read_one_batch(&out);
    let field = b.schema().field_with_name("n").unwrap().clone();
    assert_eq!(field.data_type(), &arrow::datatypes::DataType::Utf8);
    assert_eq!(
        field.metadata().get("rivet.text_form").map(String::as_str),
        Some("server_text")
    );
    assert_eq!(
        field.metadata().get("rivet.fidelity").map(String::as_str),
        Some("logical_string")
    );
    let ids = b
        .column_by_name("id")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let ns = b
        .column_by_name("n")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let mut got: Vec<(i64, Option<String>)> = (0..b.num_rows())
        .map(|i| {
            (
                ids.value(i),
                (!ns.is_null(i)).then(|| ns.value(i).to_string()),
            )
        })
        .collect();
    got.sort_by_key(|r| r.0);
    assert_eq!(got, want, "each value is the server's own n::text");
}

/// Every `n` the parts under `dir` hold, by id, as `want` prints it.
fn delivered_n(
    dir: &std::path::Path,
    want: &arrow::datatypes::DataType,
) -> std::collections::BTreeMap<i64, Option<String>> {
    use arrow::array::{Array, Int64Array};
    let mut rows = std::collections::BTreeMap::new();
    for b in read_all_parts(dir) {
        let ids = b.column_by_name("id").unwrap();
        let ids = ids.as_any().downcast_ref::<Int64Array>().unwrap();
        let n = b.column_by_name("n").unwrap();
        assert_eq!(n.data_type(), want);
        for r in 0..b.num_rows() {
            let value =
                (!n.is_null(r)).then(|| arrow::util::display::array_value_to_string(n, r).unwrap());
            assert!(rows.insert(ids.value(r), value).is_none(), "one row per id");
        }
    }
    rows
}

/// A `ddl` column declared `declared` is the server's `n::printed` in the snapshot leg and in the stream leg, and `unheld` stops the stream by code.
fn a_declared_numeric_is_one_value_on_both_legs(
    (ddl, declared, printed): (&str, &str, &str),
    want: &arrow::datatypes::DataType,
    unheld: Option<&str>,
) {
    let postgres_cdc = needs::<PostgresCdc>();
    use postgres::NoTls;
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("cdc_num_decl");
    let slot = unique_name("rivet_num_decl_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, n {ddl})"
    ))
    .unwrap();
    let _tbl = PgTable::adopt_on(&postgres_cdc.url(), tbl.clone());
    let mut insert = |rows: &str| {
        c.batch_execute(&format!("INSERT INTO {tbl} VALUES {rows}"))
            .unwrap();
    };
    let out = d.path().join("out");
    std::fs::create_dir_all(&out).unwrap();
    let rig = Rig::pg_cdc(&tbl, &slot)
        .cdc_line("initial: snapshot")
        .export_line(&format!("columns: {{ n: \"{declared}\" }}"))
        .dest_path(out.clone());

    insert("(1, 1.50), (2, 0), (3, 10), (4, NULL)");
    rig.run_ok_capture();
    let mut got = delivered_n(&out.join("snapshot"), want);
    assert_eq!(got.len(), 4, "the snapshot leg of {ddl} as {declared}");
    insert("(5, 2.50), (6, 99999999.99), (7, -10), (8, NULL)");
    rig.run_ok_capture();
    got.extend(delivered_n(&out, want));
    let server: std::collections::BTreeMap<i64, Option<String>> =
        postgres::Client::connect(&postgres_cdc.url(), NoTls)
            .expect("the oracle session")
            .query(&format!("SELECT id, n::{printed}::text FROM {tbl}"), &[])
            .unwrap()
            .iter()
            .map(|r| (r.get(0), r.get(1)))
            .collect();
    assert_eq!(got, server, "{ddl} declared {declared}");
    if let Some(value) = unheld {
        insert(&format!("(9, {value})"));
        assert_refused(
            &rig.run(),
            Refused::by_code("RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5),
        );
    }
}

/// A PostgreSQL numeric declared `text`, and one without precision declared `decimal`, read the same in the snapshot leg and the stream leg.
#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_cdc_a_declared_numeric_is_one_value_in_the_snapshot_and_the_stream() {
    use arrow::datatypes::DataType;
    a_declared_numeric_is_one_value_on_both_legs(
        ("NUMERIC(18,2)", "text", "text"),
        &DataType::Utf8,
        None,
    );
    a_declared_numeric_is_one_value_on_both_legs(
        ("NUMERIC", "decimal(10,2)", "numeric(10,2)"),
        &DataType::Decimal128(10, 2),
        Some("1.005"),
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_cdc_multi_table_stream_uses_one_slot_and_resumes() {
    let postgres_cdc = needs::<PostgresCdc>();
    use postgres::NoTls;
    let d = tempfile::tempdir().unwrap();
    let t1 = unique_name("rivet_cdc_ma");
    let t2 = unique_name("rivet_cdc_mb");
    let slot = unique_name("rivet_multi_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    for t in [&t1, &t2] {
        c.batch_execute(&format!(
            "DROP TABLE IF EXISTS {t}; CREATE TABLE {t} (id INT PRIMARY KEY, v INT)"
        ))
        .unwrap();
    }
    let (_g1, _g2) = (
        PgTable::adopt_on(&postgres_cdc.url(), t1.clone()),
        PgTable::adopt_on(&postgres_cdc.url(), t2.clone()),
    );

    let out = d.path().join("out");
    std::fs::create_dir_all(&out).unwrap();
    let rig = Rig::pg_cdc(&t1, &slot)
        .tables(&[&t1, &t2])
        .export_named("app_cdc")
        .dest_path(out.clone());
    let cfg = rig.config_path();

    run_rivet_ok(&cfg);
    let n: i64 = c
        .query_one(
            "SELECT count(*)::bigint FROM pg_replication_slots WHERE slot_name = $1",
            &[&slot],
        )
        .unwrap()
        .get(0);
    assert_eq!(n, 1, "two tables ride ONE slot");

    c.execute(&format!("INSERT INTO {t1} VALUES (1,10),(2,20)"), &[])
        .unwrap();
    c.execute(&format!("INSERT INTO {t2} VALUES (7,70)"), &[])
        .unwrap();
    run_rivet_ok(&cfg);
    assert_eq!(manifest_rows(&out.join(&t1)), 2, "table 1 sub-prefix");
    assert_eq!(manifest_rows(&out.join(&t2)), 1, "table 2 sub-prefix");
    assert_eq!(
        cdc_id_ops(&out.join(&t1)),
        vec![(1, "insert".to_string()), (2, "insert".to_string())],
        "table 1 parquet holds exactly its own changes (routing, not just counts)"
    );
    assert_eq!(
        cdc_id_ops(&out.join(&t2)),
        vec![(7, "insert".to_string())],
        "table 2 parquet holds exactly its own changes (routing, not just counts)"
    );

    run_rivet_ok(&cfg);
    assert_eq!(manifest_rows(&out.join(&t1)), 0, "no re-read for table 1");
    assert_eq!(manifest_rows(&out.join(&t2)), 0, "no re-read for table 2");
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_cdc_multi_table_check_target_emits_one_resolver_document_per_table() {
    let postgres_cdc = needs::<PostgresCdc>();
    use postgres::NoTls;
    let t1 = unique_name("rivet_cdc_tr_a");
    let t2 = unique_name("rivet_cdc_tr_b");
    let slot = unique_name("rivet_tr_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    for t in [&t1, &t2] {
        c.batch_execute(&format!(
            "DROP TABLE IF EXISTS {t}; CREATE TABLE {t} (id INT PRIMARY KEY, v INT)"
        ))
        .unwrap();
    }
    let (_g1, _g2) = (
        PgTable::adopt_on(&postgres_cdc.url(), t1.clone()),
        PgTable::adopt_on(&postgres_cdc.url(), t2.clone()),
    );

    let rig = Rig::pg_cdc(&t1, &slot)
        .tables(&[&t1, &t2])
        .export_named("app_cdc")
        .export_line(&format!("columns: {{ \"{t2}.v\": text }}"));
    let out = rig.cli(&["check", "--target", "bigquery", "--json"]);
    assert!(
        out.status.success(),
        "check --target must succeed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);

    let docs: Vec<serde_json::Value> = stdout
        .lines()
        .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
        .filter(|v| v.get("columns").is_some())
        .collect();
    assert_eq!(
        docs.len(),
        2,
        "one resolver document per captured table — got {} from:\n{stdout}",
        docs.len()
    );
    let by_table = |t: &str| {
        docs.iter()
            .find(|d| d["table"] == serde_json::json!(t))
            .unwrap_or_else(|| panic!("no resolver document for table {t} in:\n{stdout}"))
    };
    for t in [&t1, &t2] {
        let d = by_table(t);
        assert_eq!(
            d["export"],
            serde_json::json!("app_cdc"),
            "each document still names the EXPORT the operator wrote"
        );
        let cols: Vec<&str> = d["columns"]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| c["column"].as_str().unwrap())
            .collect();
        assert_eq!(cols, vec!["id", "v"], "table {t} columns");
    }
    let target_of = |t: &str| {
        by_table(t)["columns"].as_array().unwrap()[1]["target_type"]
            .as_str()
            .unwrap()
            .to_string()
    };
    assert_eq!(target_of(&t1), "INT64", "bare table keeps its source type");
    assert_eq!(
        target_of(&t2),
        "STRING",
        "the `<table>.<column>` override applies to its own table only — the \
         same precedence the capture uses"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_multi_table_stream_one_binlog_connection_and_resumes() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let d = tempfile::tempdir().unwrap();
    let ta = unique_name("cdc_multi_a");
    let tb = unique_name("cdc_multi_b");
    let mut c = conn();
    for t in [&ta, &tb] {
        c.query_drop(format!("DROP TABLE IF EXISTS {t}")).unwrap();
        c.query_drop(format!("CREATE TABLE {t} (id INT PRIMARY KEY, v INT)"))
            .unwrap();
    }
    let (_g1, _g2) = (Table(ta.clone()), Table(tb.clone()));

    let out = d.path().join("out");
    let ckpt = d.path().join("cdc.ckpt");
    std::fs::create_dir_all(&out).unwrap();
    let rig = Rig::mysql_cdc(&ta)
        .tables(&[&ta, &tb])
        .export_named("app_cdc")
        .checkpoint_path(ckpt.clone())
        .dest_path(out.clone());
    let cfg = rig.config_path();

    run_rivet_ok(&cfg);
    assert!(ckpt.exists(), "idle first run pins the shared checkpoint");

    c.query_drop(format!("INSERT INTO {ta} VALUES (1,10),(2,20)"))
        .unwrap();
    c.query_drop(format!("INSERT INTO {tb} VALUES (7,70)"))
        .unwrap();
    run_rivet_ok(&cfg);
    assert_eq!(manifest_rows(&out.join(&ta)), 2);
    assert_eq!(manifest_rows(&out.join(&tb)), 1);
    assert_eq!(
        cdc_id_ops(&out.join(&ta)),
        vec![(1, "insert".to_string()), (2, "insert".to_string())],
        "table a parquet holds exactly its own changes (routing, not just counts)"
    );
    assert_eq!(
        cdc_id_ops(&out.join(&tb)),
        vec![(7, "insert".to_string())],
        "table b parquet holds exactly its own changes (routing, not just counts)"
    );

    run_rivet_ok(&cfg);
    assert_eq!(manifest_rows(&out.join(&ta)), 0, "resume: no re-read");
    assert_eq!(manifest_rows(&out.join(&tb)), 0, "resume: no re-read");
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_multi_table_to_gcs_lands_per_table_prefixes() {
    let (_mysql_cdc, gcs) = needs::<(MysqlCdc, FakeGcs)>();
    let gcs_url = gcs.url();
    let d = tempfile::tempdir().unwrap();
    let ta = unique_name("cdc_gcs_a");
    let tb = unique_name("cdc_gcs_b");
    let mut c = conn();
    for t in [&ta, &tb] {
        c.query_drop(format!("DROP TABLE IF EXISTS {t}")).unwrap();
        c.query_drop(format!("CREATE TABLE {t} (id INT PRIMARY KEY, v INT)"))
            .unwrap();
    }
    let (_g1, _g2) = (Table(ta.clone()), Table(tb.clone()));

    let bucket = "rivet-qa-cdc-gcs";
    ensure_gcs_bucket(bucket);
    let prefix = unique_name("cdcgcs");
    let ckpt = d.path().join("cdc.ckpt");
    let rig = Rig::mysql_cdc(&ta)
        .tables(&[&ta, &tb])
        .export_named("app_cdc")
        .checkpoint_path(ckpt.clone())
        .dest_gcs(bucket, &prefix, &gcs_url);
    let cfg = rig.config_path();
    let root = format!("{prefix}/app_cdc");

    run_rivet_ok(&cfg);
    c.query_drop(format!("INSERT INTO {ta} VALUES (1,10),(2,20)"))
        .unwrap();
    c.query_drop(format!("INSERT INTO {tb} VALUES (7,70)"))
        .unwrap();
    run_rivet_ok(&cfg);

    let body = reqwest::blocking::get(format!("{gcs_url}/storage/v1/b/{bucket}/o?prefix={prefix}"))
        .expect("gcs list request")
        .text()
        .expect("gcs list body");
    let json: serde_json::Value = serde_json::from_str(&body).expect("gcs list json");
    let keys: Vec<&str> = json["items"]
        .as_array()
        .map(|items| items.iter().filter_map(|o| o["name"].as_str()).collect())
        .unwrap_or_default();

    for t in [&ta, &tb] {
        assert!(
            keys.iter()
                .any(|k| *k == format!("{root}/{t}/manifest.json")),
            "per-table manifest key missing for {t}; keys: {keys:?}"
        );
        assert!(
            keys.iter().any(|k| *k == format!("{root}/{t}/_SUCCESS")),
            "per-table _SUCCESS key missing for {t}; keys: {keys:?}"
        );
        assert!(
            keys.iter()
                .any(|k| k.starts_with(&format!("{root}/{t}/cdc-")) && k.ends_with(".parquet")),
            "per-table part key missing for {t}; keys: {keys:?}"
        );
        assert!(
            !keys.iter().any(|k| k.contains(&format!("{t}cdc-"))
                || k.contains(&format!("{t}manifest"))
                || k.contains(&format!("{t}_SUCCESS"))),
            "mangled flat key (missing '/') detected for {t}; keys: {keys:?}"
        );
    }
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_cdc_log_gone_before_the_first_changes_run_is_refused() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("cdc_1236");
    let mut c = conn();
    c.query_drop(format!("DROP TABLE IF EXISTS {tbl}")).unwrap();
    c.query_drop(format!("CREATE TABLE {tbl} (id INT PRIMARY KEY, v INT)"))
        .unwrap();
    let _guard = Table(tbl.clone());

    let ckpt = d.path().join("cdc.ckpt");
    std::fs::write(&ckpt, r#"{"file":"binlog.999999","pos":4}"#).unwrap();
    c.query_drop(format!("INSERT INTO {tbl} VALUES (1, 10)"))
        .unwrap();

    let out_dir = d.path().join("out");
    std::fs::create_dir_all(&out_dir).unwrap();
    let cfg = cdc_config(&d, &tbl, &ckpt, &out_dir);
    let out = run_rivet_env(&["run", "--config", cfg.to_str().unwrap()], &[]);
    assert!(
        !out.status.success(),
        "resuming from a purged/missing binlog must FAIL, not silently re-anchor"
    );
    assert!(
        !out_dir.join("_SUCCESS").exists(),
        "no _SUCCESS may be written for the failed run"
    );
}

/// A checkpoint past the end of the server's binlog, as after a crash that lost the tail of the log, is the log-gap refusal and moves nothing.
#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_cdc_checkpoint_past_the_end_of_the_binlog_is_a_log_gap() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let rig = Rig::mysql_cdc("users");
    rig.run_ok();
    let saved = std::fs::read_to_string(rig.checkpoint()).unwrap();
    let mut at: serde_json::Value = serde_json::from_str(&saved).unwrap();
    at["pos"] = serde_json::json!(4_000_000_000_u64);
    std::fs::write(rig.checkpoint(), at.to_string()).unwrap();
    let out = rig.run();
    assert_refused(&out, Refused::by_code("RIVET_SOURCE_CDC_LOG_GAP", 5));
    let kept = std::fs::read_to_string(rig.checkpoint()).unwrap();
    assert_eq!(kept, at.to_string(), "a refused run moves no checkpoint");
}

/// A stream the server ends because another reader took its `server_id` says so by code and names the setting.
#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_cdc_stream_that_loses_its_server_id_names_the_setting() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let mut first = Rig::mysql_cdc("users");
    first.replace_cdc_line("until_current", "until_current: false");
    let second = Rig::mysql_cdc("users");
    let mut stream = first.spawn_args_env(&[], &[]);
    let begun = std::time::Instant::now();
    while stream.try_wait().expect("poll the stream").is_none() {
        assert!(
            begun.elapsed() < std::time::Duration::from_secs(60),
            "the stream outlived every reader with its server_id"
        );
        second.run();
        std::thread::sleep(std::time::Duration::from_millis(500));
    }
    let out = stream.wait_with_output().expect("reap the stream");
    assert_refused(&out, Refused::by_code("RIVET_SOURCE_CDC_PREREQUISITE", 1));
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(said.contains("`cdc.server_id:`"), "{said}");
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_corrupt_checkpoint_fails_loud_not_silently_absent() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("cdc_corrupt_bin");
    let mut c = conn();
    c.query_drop(format!("DROP TABLE IF EXISTS {tbl}")).unwrap();
    c.query_drop(format!("CREATE TABLE {tbl} (id INT PRIMARY KEY, v INT)"))
        .unwrap();
    let _guard = Table(tbl.clone());

    let ckpt = d.path().join("cdc.ckpt");
    let out1 = d.path().join("out1");
    std::fs::create_dir_all(&out1).unwrap();
    run_rivet_ok(&cdc_config(&d, &tbl, &ckpt, &out1));
    assert!(ckpt.exists(), "run 1 pins a checkpoint");

    std::fs::write(&ckpt, b"{ not valid json at all").unwrap();
    c.query_drop(format!("INSERT INTO {tbl} VALUES (1, 100)"))
        .unwrap();

    let out2 = d.path().join("out2");
    std::fs::create_dir_all(&out2).unwrap();
    let res = run_rivet_env(
        &[
            "run",
            "--config",
            cdc_config(&d, &tbl, &ckpt, &out2).to_str().unwrap(),
        ],
        &[],
    );
    assert!(
        !res.status.success(),
        "a corrupt checkpoint must fail the run, not silently re-anchor and skip changes"
    );
    let stderr = String::from_utf8_lossy(&res.stderr);
    assert!(
        stderr.contains("corrupt or truncated"),
        "the failure must name the corrupt checkpoint, got:\n{stderr}"
    );
    assert_refused(
        &res,
        Refused::by_code("RIVET_SOURCE_CDC_CHECKPOINT_INVALID", 5),
    );
    assert!(
        stderr.contains(REBASELINE_REMEDY),
        "the refusal ends with the re-baseline remedy:\n{stderr}"
    );
    assert!(
        !out2.join("_SUCCESS").exists(),
        "no _SUCCESS may be written for the failed run"
    );
}

/// Over a checkpoint without this release's mark, `check`, `doctor` and `plan` pass and leave the file byte for byte.
fn a_read_only_command_leaves_an_old_checkpoint(rig: &Rig, ckpt: &std::path::Path) {
    let mut saved: serde_json::Value =
        serde_json::from_slice(&std::fs::read(ckpt).unwrap()).unwrap();
    let marked = saved.as_object_mut().unwrap().remove("confirmed_first");
    assert_eq!(marked, Some(true.into()), "fixture: this release marks it");
    let old = serde_json::to_vec(&saved).unwrap();
    std::fs::write(ckpt, &old).unwrap();
    for command in ["check", "doctor", "plan"] {
        let out = rig.cli(&[command]);
        let said = String::from_utf8_lossy(&out.stderr);
        assert!(!said.contains("CDC_LOG_GAP"), "{command}: {said}");
        assert_eq!(std::fs::read(ckpt).unwrap(), old, "`{command}` wrote it");
    }
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_cdc_vanished_slot_with_checkpoint_fails_loudly_not_recreates() {
    let postgres_cdc = needs::<PostgresCdc>();
    use postgres::NoTls;
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("rivet_cdc_gone");
    let slot = unique_name("rivet_gone_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id INT PRIMARY KEY, v INT)"
    ))
    .unwrap();
    let _tbl = PgTable::adopt_on(&postgres_cdc.url(), tbl.clone());

    let out1 = d.path().join("out1");
    std::fs::create_dir_all(&out1).unwrap();
    let ckpt = d.path().join("cdc.ckpt");
    let rig_for = |out: &std::path::Path| {
        Rig::pg_cdc(&tbl, &slot)
            .checkpoint_path(ckpt.clone())
            .dest_path(out.to_path_buf())
    };
    let rig1 = rig_for(&out1);
    run_rivet_ok(&rig1.config_path());
    c.execute(&format!("INSERT INTO {tbl} VALUES (1,10)"), &[])
        .unwrap();
    let out2 = d.path().join("out2");
    std::fs::create_dir_all(&out2).unwrap();
    let rig2 = rig_for(&out2);
    run_rivet_ok(&rig2.config_path());
    assert_eq!(manifest_rows(&out2), 1, "run 2 captured the change");
    assert!(ckpt.exists(), "checkpoint persisted");
    a_read_only_command_leaves_an_old_checkpoint(&rig2, &ckpt);

    c.execute("SELECT pg_drop_replication_slot($1)", &[&slot])
        .unwrap();
    c.execute(&format!("INSERT INTO {tbl} VALUES (2,20)"), &[])
        .unwrap();

    let out3 = d.path().join("out3");
    std::fs::create_dir_all(&out3).unwrap();
    let rig3 = rig_for(&out3);
    let out = rig3.run_args(&[]);
    assert!(
        !out.status.success(),
        "a vanished slot with an existing checkpoint must fail the run, not silently re-create"
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    let expected = format!(
        "pg cdc: slot '{slot}' is missing but the checkpoint file holds a position from a prior \
         run — the slot was dropped or invalidated, and the changes since then are no longer in \
         the log. {REBASELINE_REMEDY}"
    );
    assert!(
        stderr.contains(&expected),
        "the refusal must name the checkpoint it found, and only that:\n{stderr}"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_cdc_corrupt_checkpoint_fails_loud_not_silently_absent() {
    let postgres_cdc = needs::<PostgresCdc>();
    use postgres::NoTls;
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("rivet_cdc_pgcorrupt");
    let slot = unique_name("rivet_corrupt_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id INT PRIMARY KEY, v INT)"
    ))
    .unwrap();
    let _tbl = PgTable::adopt_on(&postgres_cdc.url(), tbl.clone());

    let ckpt = d.path().join("cdc.ckpt");
    let rig_for = |out: &std::path::Path| {
        Rig::pg_cdc(&tbl, &slot)
            .checkpoint_path(ckpt.clone())
            .dest_path(out.to_path_buf())
    };

    let out1 = d.path().join("out1");
    std::fs::create_dir_all(&out1).unwrap();
    let rig1 = rig_for(&out1);
    run_rivet_ok(&rig1.config_path());

    c.execute(&format!("INSERT INTO {tbl} VALUES (1,10)"), &[])
        .unwrap();
    let out2 = d.path().join("out2");
    std::fs::create_dir_all(&out2).unwrap();
    let rig2 = rig_for(&out2);
    run_rivet_ok(&rig2.config_path());
    assert_eq!(manifest_rows(&out2), 1, "run 2 captures the change");
    assert!(ckpt.exists(), "run 2 pins a checkpoint");

    std::fs::write(&ckpt, b"{ truncated").unwrap();
    c.execute(&format!("INSERT INTO {tbl} VALUES (2,20)"), &[])
        .unwrap();

    let out3 = d.path().join("out3");
    std::fs::create_dir_all(&out3).unwrap();
    let rig3 = rig_for(&out3);
    let res = rig3.run_args(&[]);
    assert!(
        !res.status.success(),
        "a corrupt checkpoint must fail the run, not be read as absent and re-anchor"
    );
    let stderr = String::from_utf8_lossy(&res.stderr);
    assert!(
        stderr.contains("corrupt or truncated"),
        "the failure must name the corrupt checkpoint, got:\n{stderr}"
    );
    assert_refused(
        &res,
        Refused::by_code("RIVET_SOURCE_CDC_CHECKPOINT_INVALID", 5),
    );
    assert!(
        stderr.contains(REBASELINE_REMEDY),
        "the refusal ends with the re-baseline remedy:\n{stderr}"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn doctor_reports_cdc_slot_health_and_flags_foreign_inactive_slots() {
    let postgres_cdc = needs::<PostgresCdc>();
    use postgres::NoTls;
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("rivet_cdc_doc");
    let own_slot = unique_name("rivet_doc_slot");
    let _own_slot = Slot::new(own_slot.clone());
    let foreign_slot = unique_name("abandoned_tool_slot");
    let _foreign = Slot::new(foreign_slot.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id INT PRIMARY KEY, v INT)"
    ))
    .unwrap();
    let _tbl = PgTable::adopt_on(&postgres_cdc.url(), tbl.clone());
    text_slot(&mut c, &foreign_slot);

    let out_dir = d.path().join("out");
    std::fs::create_dir_all(&out_dir).unwrap();
    let cfg = pg_cdc_config(&d, &tbl, &own_slot, &out_dir);
    let out = run_rivet(&["doctor", "--config", cfg.to_str().unwrap(), "--json"]);
    let report: serde_json::Value =
        serde_json::from_slice(&out.stdout).expect("doctor --json output");
    let checks = report["checks"].as_array().expect("checks array");

    let own = checks
        .iter()
        .find(|c| c["name"].as_str().unwrap_or("").contains(&own_slot))
        .expect("own-slot check present");
    assert_eq!(own["ok"], true, "absent slot is healthy: {own}");

    let foreign = checks
        .iter()
        .find(|c| {
            c["name"]
                .as_str()
                .unwrap_or("")
                .contains("other inactive slots")
        })
        .expect("foreign-slots check present");
    assert!(
        foreign["detail"]
            .as_str()
            .unwrap_or("")
            .contains(&foreign_slot),
        "the abandoned slot must be named: {foreign}"
    );
    assert_eq!(
        report["all_ok"], true,
        "small foreign slot must not fail doctor"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn postgres_cdc_idle_first_run_then_change_is_captured() {
    let postgres_cdc = needs::<PostgresCdc>();
    use postgres::NoTls;
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("rivet_cdc_pgidle");
    let slot = unique_name("rivet_idle_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id INT PRIMARY KEY, v INT)"
    ))
    .unwrap();
    let _tbl = PgTable::adopt_on(&postgres_cdc.url(), tbl.clone());

    let out1 = d.path().join("out1");
    std::fs::create_dir_all(&out1).unwrap();
    run_rivet_ok(&pg_cdc_config(&d, &tbl, &slot, &out1));
    assert_eq!(manifest_rows(&out1), 0, "idle run 1 drains nothing");

    c.execute(&format!("INSERT INTO {tbl} VALUES (1,10)"), &[])
        .unwrap();

    let out2 = d.path().join("out2");
    std::fs::create_dir_all(&out2).unwrap();
    run_rivet_ok(&pg_cdc_config(&d, &tbl, &slot, &out2));
    assert_eq!(
        manifest_rows(&out2),
        1,
        "the change between an idle run and the next run must be captured, not skipped"
    );
    assert_eq!(
        cdc_id_ops(&out2),
        vec![(1, "insert".to_string())],
        "the captured parquet must hold exactly THE change (a count of 1 could be a wrong row)"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn postgres_cdc_crash_before_the_ack_is_reread_on_resume() {
    let (postgres_cdc, _duckdb) = needs::<(PostgresCdc, DuckDb)>();
    use postgres::NoTls;
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("rivet_cdc_pgcrash");
    let slot = unique_name("rivet_crash_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id INT PRIMARY KEY, v INT)"
    ))
    .unwrap();
    let _tbl = PgTable::adopt_on(&postgres_cdc.url(), tbl.clone());
    anchor_slot(&mut c, &slot, &[&tbl]);
    c.execute(&format!("INSERT INTO {tbl} VALUES (1,10),(2,20)"), &[])
        .unwrap();

    let crash_out = d.path().join("crash");
    std::fs::create_dir_all(&crash_out).unwrap();
    let crashed = run_rivet_env(
        &[
            "run",
            "--config",
            pg_cdc_config(&d, &tbl, &slot, &crash_out).to_str().unwrap(),
        ],
        &[("RIVET_TEST_PANIC_AT", "cdc_after_flush_before_ack")],
    );
    assert!(
        !crashed.status.success(),
        "the injected crash must fail run 1"
    );

    let out2 = d.path().join("out2");
    std::fs::create_dir_all(&out2).unwrap();
    run_rivet_ok(&pg_cdc_config(&d, &tbl, &slot, &out2));
    assert_eq!(
        manifest_rows(&out2),
        2,
        "the slot stayed put across the crash → resume re-reads both (no loss)"
    );
    let mut read_by_duckdb = duckdb_dir_parquet_ids(&out2);
    read_by_duckdb.sort_unstable();
    assert_eq!(
        read_by_duckdb,
        vec![1, 2],
        "DuckDB reads each un-acked change once"
    );
    assert_eq!(
        cdc_id_ops(&out2),
        vec![(1, "insert".to_string()), (2, "insert".to_string())],
        "the re-read parquet must hold exactly the un-acked changes"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn roast_pg_cdc_crash_in_a_re_drain_pass_stays_at_least_once() {
    let (postgres_cdc, _duckdb) = needs::<(PostgresCdc, DuckDb)>();
    use postgres::NoTls;
    let d = tempfile::tempdir().unwrap();
    let a = unique_name("rivet_cdc_rdcap");
    let b = unique_name("rivet_cdc_rdforgn");
    let slot = unique_name("rivet_rd_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {a}; DROP TABLE IF EXISTS {b}; \
         CREATE TABLE {a} (id BIGINT PRIMARY KEY, v INT); \
         CREATE TABLE {b} (id BIGINT PRIMARY KEY, v INT)"
    ))
    .unwrap();
    let _ta = PgTable::adopt_on(&postgres_cdc.url(), a.clone());
    let _tb = PgTable::adopt_on(&postgres_cdc.url(), b.clone());
    anchor_slot(&mut c, &slot, &[&a, &b]);
    c.execute(
        &format!("INSERT INTO {b} SELECT g, g FROM generate_series(1, 100) g"),
        &[],
    )
    .unwrap();
    c.execute(
        &format!("INSERT INTO {a} SELECT g, g FROM generate_series(0, 11) g"),
        &[],
    )
    .unwrap();

    let out = d.path().join("out");
    std::fs::create_dir_all(&out).unwrap();
    let rig = Rig::pg_cdc(&a, &slot)
        .cdc("rollover: 5")
        .dest_path(out.clone());
    let crashed = rig.run_args_env(&[], &[("RIVET_TEST_PANIC_AT", "cdc_after_ack")]);
    assert!(
        !crashed.status.success(),
        "the injected crash must fail run 1"
    );

    let rig2 = Rig::pg_cdc(&a, &slot).dest_path(out.clone());
    run_rivet_ok(&rig2.config_path());

    let ids = duckdb_dir_parquet_i64(&out, "id");
    let distinct: std::collections::BTreeSet<i64> = ids.iter().copied().collect();
    let want: std::collections::BTreeSet<i64> = (0..12).collect();
    assert_eq!(
        distinct, want,
        "A's 12-row transaction must survive the mid-re-drain crash whole — got {:?} \
         (a pass-1 ack that overshot into A's un-read transaction lost part of it)",
        distinct
    );
    assert_eq!(
        ids.len(),
        12,
        "no duplication across the crash + resume — got {} rows for 12 distinct ids",
        ids.len()
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn roast_pg_cdc_large_transaction_is_atomic_across_a_mid_flush_crash() {
    let (postgres_cdc, _duckdb) = needs::<(PostgresCdc, DuckDb)>();
    for make_slot in SLOT_KINDS {
        let d = tempfile::tempdir().unwrap();
        let tbl = unique_name("rivet_cdc_pgatomic");
        let slot = unique_name("rivet_atomic_slot");
        let _slot = Slot::new(slot.clone());
        let mut c = postgres::Client::connect(&postgres_cdc.url(), postgres::NoTls)
            .expect("connect postgres");
        c.batch_execute(&format!(
            "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v INT)"
        ))
        .unwrap();
        let _tbl = PgTable::adopt_on(&postgres_cdc.url(), tbl.clone());
        make_slot(&mut c, &slot, &[&tbl]);
        c.execute(
            &format!("INSERT INTO {tbl} SELECT g, g FROM generate_series(0, 11) g"),
            &[],
        )
        .unwrap();

        let out = d.path().join("out");
        std::fs::create_dir_all(&out).unwrap();
        let rig = Rig::pg_cdc(&tbl, &slot)
            .cdc("rollover: 5")
            .dest_path(out.clone());
        let crashed = rig.run_args_env(&[], &[("RIVET_TEST_PANIC_AT", "cdc_after_ack")]);
        assert!(
            !crashed.status.success(),
            "the injected crash must fail run 1"
        );

        let rig2 = Rig::pg_cdc(&tbl, &slot).dest_path(out.clone());
        run_rivet_ok(&rig2.config_path());

        let got: std::collections::BTreeSet<i64> =
            duckdb_dir_parquet_i64(&out, "id").into_iter().collect();
        let want: std::collections::BTreeSet<i64> = (0..12).collect();
        assert_eq!(
            got,
            want,
            "the 12-row transaction must survive the mid-flush crash whole — got {} ids \
         (a mid-transaction ack advanced the slot past the commit and lost the tail)",
            got.len()
        );
    }
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn roast_mysql_cdc_large_transaction_is_atomic_across_a_mid_flush_crash() {
    let (_mysql_cdc, _duckdb) = needs::<(MysqlCdc, DuckDb)>();
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("rivet_cdc_myatomic");
    let mut c = conn();
    c.query_drop(format!("DROP TABLE IF EXISTS {tbl}")).unwrap();
    c.query_drop(format!("CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v INT)"))
        .unwrap();
    let _drop = Table(tbl.clone());

    let out = d.path().join("out");
    std::fs::create_dir_all(&out).unwrap();
    let rig = Rig::mysql_cdc(&tbl)
        .cdc("rollover: 5")
        .dest_path(out.clone());
    rig.run_ok();
    let vals = (0..12)
        .map(|i| format!("({i},{i})"))
        .collect::<Vec<_>>()
        .join(",");
    c.query_drop(format!("INSERT INTO {tbl} VALUES {vals}"))
        .unwrap();

    let crashed = rig.run_args_env(&[], &[("RIVET_TEST_PANIC_AT", "cdc_after_ack")]);
    assert!(
        !crashed.status.success(),
        "the injected crash must fail run 1"
    );

    run_rivet_ok(&rig.config_path());

    let got: std::collections::BTreeSet<i64> =
        duckdb_dir_parquet_i64(&out, "id").into_iter().collect();
    let want: std::collections::BTreeSet<i64> = (0..12).collect();
    assert_eq!(
        got,
        want,
        "the 12-row transaction must survive the mid-flush crash whole — got {} ids \
         (a mid-transaction ack advanced the binlog checkpoint past the commit and lost the tail)",
        got.len()
    );
}

/// Rows of the spilled transaction in the two crash-mid-tail tests.
pub(crate) const SPILL_CRASH_ROWS: i64 = 12;

/// Run 1 spills the transaction's tail and crashes at the first ack that follows a roll with parts; returns its stderr.
pub(crate) fn crash_with_a_spilled_tail(rig: &Rig) -> String {
    let crashed = rig.run_with_envs(&[
        ("RIVET_CDC_MAX_TX_ROWS", "4"),
        ("RIVET_CDC_SPILL_DIR", "1"),
        ("RIVET_TEST_PANIC_AT", "cdc_after_ack_of_parts"),
    ]);
    assert!(
        !crashed.status.success(),
        "the injected crash must fail run 1"
    );
    let log = String::from_utf8_lossy(&crashed.stderr).to_string();
    assert!(
        log.contains("passed the in-memory cap") && log.contains(" from disk ("),
        "the fixture is inert unless run 1 SPILLED and replayed part of the tail \
         before the crash. stderr: {log}"
    );
    log
}

/// The union of both runs' parts (`ids`, read by DuckDB) must hold the transaction exactly once.
pub(crate) fn assert_spilled_transaction_whole_once(ids: &[i64]) {
    let got: std::collections::BTreeSet<i64> = ids.iter().copied().collect();
    let want: std::collections::BTreeSet<i64> = (0..SPILL_CRASH_ROWS).collect();
    assert_eq!(
        got, want,
        "every row of the spilled transaction must survive the crash — a missing \
         row means the sink checkpointed and acked past the commit while the rest \
         of the tail was still in the dead process's spill file"
    );
    assert_eq!(
        ids.len(),
        usize::try_from(SPILL_CRASH_ROWS).unwrap(),
        "no row may arrive twice across the crash + resume"
    );
}

/// A crash while a spilled PostgreSQL transaction is replayed must lose none of it on resume.
#[test]
#[ignore = "live: requires docker compose stand"]
fn roast_pg_cdc_a_crash_mid_spilled_tail_loses_no_transaction_on_resume() {
    let (postgres_cdc, _duckdb) = needs::<(PostgresCdc, DuckDb)>();
    use postgres::NoTls;
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("cdc_spillcrash_pg");
    let slot = unique_name("rivet_spillcrash_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v INT)"
    ))
    .unwrap();
    let _tbl = PgTable::adopt_on(&postgres_cdc.url(), tbl.clone());
    anchor_slot(&mut c, &slot, &[&tbl]);
    c.execute(
        &format!(
            "INSERT INTO {tbl} SELECT g, g FROM generate_series(0, {}) g",
            SPILL_CRASH_ROWS - 1
        ),
        &[],
    )
    .unwrap();

    let out = d.path().join("out");
    std::fs::create_dir_all(&out).unwrap();
    let rig = Rig::pg_cdc(&tbl, &slot)
        .cdc("rollover: 5")
        .dest_path(out.clone());
    crash_with_a_spilled_tail(&rig);
    let resumed =
        rig.run_with_envs(&[("RIVET_CDC_MAX_TX_ROWS", "4"), ("RIVET_CDC_SPILL_DIR", "1")]);
    assert!(
        resumed.status.success(),
        "the resume run must succeed: {}",
        String::from_utf8_lossy(&resumed.stderr)
    );
    assert_spilled_transaction_whole_once(&duckdb_dir_parquet_i64(&out, "id"));
}

/// A crash while a spilled MySQL transaction is replayed must lose none of it on resume.
#[test]
#[ignore = "live: requires docker compose stand"]
fn roast_mysql_cdc_a_crash_mid_spilled_tail_loses_no_transaction_on_resume() {
    let (_mysql_cdc, _duckdb) = needs::<(MysqlCdc, DuckDb)>();
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("cdc_spillcrash_my");
    let mut c = conn();
    c.query_drop(format!("DROP TABLE IF EXISTS {tbl}")).unwrap();
    c.query_drop(format!("CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v INT)"))
        .unwrap();
    let _drop = Table(tbl.clone());

    let out = d.path().join("out");
    std::fs::create_dir_all(&out).unwrap();
    let rig = Rig::mysql_cdc(&tbl)
        .cdc("rollover: 5")
        .dest_path(out.clone());
    rig.run_ok();
    let vals = (0..SPILL_CRASH_ROWS)
        .map(|i| format!("({i},{i})"))
        .collect::<Vec<_>>()
        .join(",");
    c.query_drop(format!("INSERT INTO {tbl} VALUES {vals}"))
        .unwrap();

    crash_with_a_spilled_tail(&rig);
    let resumed =
        rig.run_with_envs(&[("RIVET_CDC_MAX_TX_ROWS", "4"), ("RIVET_CDC_SPILL_DIR", "1")]);
    assert!(
        resumed.status.success(),
        "the resume run must succeed: {}",
        String::from_utf8_lossy(&resumed.stderr)
    );
    assert_spilled_transaction_whole_once(&duckdb_dir_parquet_i64(&out, "id"));
}

fn pg_full_config(d: &tempfile::TempDir, tbl: &str, out: &std::path::Path) -> std::path::PathBuf {
    Rig::pg_batch(&format!("{tbl}_batch"))
        .query(&format!("SELECT * FROM {tbl}"))
        .source_url(postgres_cdc_url())
        .dest_path(out.to_path_buf())
        .config_in(d.path())
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_cdc_column_types_match_batch_export() {
    let postgres_cdc = needs::<PostgresCdc>();
    use postgres::NoTls;
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("rivet_cdc_pgtypes");
    let slot = unique_name("rivet_types_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id int PRIMARY KEY, amount numeric(10,2), \
         meta jsonb, label text, ts timestamp, tstz timestamptz, u uuid)"
    ))
    .unwrap();
    let _tbl = PgTable::adopt_on(&postgres_cdc.url(), tbl.clone());
    anchor_slot(&mut c, &slot, &[&tbl]);
    c.execute(
        &format!(
            "INSERT INTO {tbl} VALUES (1, 12.34, '{{\"k\":1}}', 'hi', \
             '2026-06-23 10:00:00', '2026-06-23 10:00:00+00', gen_random_uuid())"
        ),
        &[],
    )
    .unwrap();

    let cdc_out = d.path().join("cdc");
    let batch_out = d.path().join("batch");
    std::fs::create_dir_all(&cdc_out).unwrap();
    std::fs::create_dir_all(&batch_out).unwrap();
    run_rivet_ok(&pg_cdc_config(&d, &tbl, &slot, &cdc_out));
    run_rivet_ok(&pg_full_config(&d, &tbl, &batch_out));

    let cdc: std::collections::HashMap<_, _> = parquet_fields(&cdc_out).into_iter().collect();
    let batch: std::collections::HashMap<_, _> = parquet_fields(&batch_out).into_iter().collect();
    for col in ["id", "amount", "meta", "label", "ts", "tstz", "u"] {
        assert_eq!(
            cdc.get(col),
            batch.get(col),
            "column {col}: CDC type must match the batch export (full parity)"
        );
    }
}

#[test]
#[ignore = "live: requires docker compose mysql (binlog ROW + REPLICATION grant)"]
fn mysql_cdc_resume_captures_only_new_changes() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("rivet_cdc_regr");
    let _drop = Table(tbl.clone());
    let mut c = conn();
    c.query_drop(format!("CREATE TABLE {tbl} (id INT PRIMARY KEY, v INT)"))
        .unwrap();

    let ckpt = d.path().join("cdc.ckpt");
    Rig::mysql_cdc(&tbl)
        .checkpoint_path(ckpt.clone())
        .pin_binlog_here();

    c.query_drop(format!("INSERT INTO {tbl} VALUES (1,10),(2,20)"))
        .unwrap();
    let out1 = d.path().join("out1");
    std::fs::create_dir_all(&out1).unwrap();
    run_rivet_ok(&cdc_config(&d, &tbl, &ckpt, &out1));
    assert_eq!(
        manifest_rows(&out1),
        2,
        "run 1 should capture the 2 new changes"
    );

    c.query_drop(format!("INSERT INTO {tbl} VALUES (3,30),(4,40)"))
        .unwrap();
    let out2 = d.path().join("out2");
    std::fs::create_dir_all(&out2).unwrap();
    run_rivet_ok(&cdc_config(&d, &tbl, &ckpt, &out2));
    assert_eq!(
        manifest_rows(&out2),
        2,
        "resume must capture exactly the 2 changes since the checkpoint (no gap, no dup)"
    );
    assert_eq!(
        cdc_id_ops(&out2),
        vec![(3, "insert".to_string()), (4, "insert".to_string())],
        "the resumed parquet must hold exactly the NEW changes (count 2 cannot tell new-2 from wrong-2)"
    );
}

#[test]
#[ignore = "live: requires docker compose mysql (binlog ROW + REPLICATION grant)"]
fn cdc_run_is_recorded_in_state_db() {
    let (_mysql_cdc, _duckdb) = needs::<(MysqlCdc, DuckDb)>();
    let tbl = unique_name("rivet_cdc_regr");
    let _drop = Table(tbl.clone());
    let mut c = conn();
    c.query_drop(format!("CREATE TABLE {tbl} (id INT PRIMARY KEY, v INT)"))
        .unwrap();

    let d = tempfile::tempdir().unwrap();
    let ckpt = d.path().join("cdc.ckpt");
    Rig::mysql_cdc(&tbl)
        .checkpoint_path(ckpt.clone())
        .pin_binlog_here();
    c.query_drop(format!("INSERT INTO {tbl} VALUES (1,10),(2,20),(3,30)"))
        .unwrap();
    let rig = Rig::mysql_cdc(&tbl)
        .checkpoint_path(ckpt.clone())
        .census_oracle();
    rig.run_ok();
    let out = rig.out_dir();
    let db = out.parent().expect("shared dir").join(".rivet_state.db");

    let sql = rusqlite::Connection::open(&db).expect("state db");

    let (rows, mode): (i64, String) = sql
        .query_row(
            "SELECT total_rows, mode FROM export_metrics WHERE export_name = ?1 ORDER BY rowid DESC LIMIT 1",
            [&tbl],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .expect("export_metrics row for the cdc run");
    assert_eq!(mode, "cdc");
    assert_eq!(rows, 3, "metric total_rows = captured changes");

    let census = rig.row_census();
    assert_eq!(
        census.delivered, 3,
        "the parquet must hold the three changes an independent reader can count, \
         not the three rivet says it wrote: {census:?}"
    );
    assert_eq!(
        census.metrics, census.file_log,
        "and rivet's two ledgers must agree with each other and with the artifacts \
         — a metric that outruns the file log is a run claiming rows no part \
         declares: {census:?}"
    );

    let journal: String = sql
        .query_row(
            "SELECT journal_json FROM run_journal WHERE export_name = ?1 ORDER BY rowid DESC LIMIT 1",
            [&tbl],
            |r| r.get(0),
        )
        .expect("run_journal row for the cdc run");
    assert!(
        journal.contains("RunCompleted") && journal.contains("FileWritten"),
        "cdc journal must carry FileWritten + RunCompleted, got: {journal}"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn postgres_cdc_delivers_a_column_added_to_the_source() {
    let (postgres_cdc, _duckdb) = needs::<(PostgresCdc, DuckDb)>();
    use postgres::NoTls;
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("rivet_cdc_pgdrift");
    let slot = unique_name("rivet_drift_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id INT PRIMARY KEY, v INT)"
    ))
    .unwrap();
    let _tbl = PgTable::adopt_on(&postgres_cdc.url(), tbl.clone());
    anchor_slot(&mut c, &slot, &[&tbl]);

    c.execute(&format!("INSERT INTO {tbl} VALUES (1, 10)"), &[])
        .unwrap();
    let out1 = d.path().join("out1");
    std::fs::create_dir_all(&out1).unwrap();
    run_rivet_ok(&pg_cdc_config(&d, &tbl, &slot, &out1));
    assert!(
        !duckdb_dir_parquet_has_column(&out1, "w"),
        "run 1 predates the added column"
    );

    c.batch_execute(&format!(
        "ALTER TABLE {tbl} ADD COLUMN w TEXT; INSERT INTO {tbl} VALUES (2, 20, 'hello')"
    ))
    .unwrap();

    let out2 = d.path().join("out2");
    std::fs::create_dir_all(&out2).unwrap();
    run_rivet_ok(&pg_cdc_config(&d, &tbl, &slot, &out2));
    assert!(
        duckdb_dir_parquet_has_column(&out2, "w"),
        "run 2 must re-resolve and pick up the column added between runs"
    );
    assert_eq!(parquet_one_string(&out2, "w"), "hello");
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_cdc_until_current_terminates_under_sustained_writes() {
    let (postgres_cdc, _duckdb) = needs::<(PostgresCdc, DuckDb)>();
    use postgres::NoTls;
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("rivet_cdc_pghb");
    let slot = unique_name("rivet_hb_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v INT)"
    ))
    .unwrap();
    let _tbl = PgTable::adopt_on(&postgres_cdc.url(), tbl.clone());
    anchor_slot(&mut c, &slot, &[&tbl]);

    for i in 0..30i64 {
        c.execute(&format!("INSERT INTO {tbl} VALUES ({i},{i})"), &[])
            .unwrap();
    }

    let tbl_bg = tbl.clone();
    let _bg = BgWriter::spawn(move |stop| {
        let mut w = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("bg connect");
        let mut i = 10_000i64;
        while !stop.load(std::sync::atomic::Ordering::Relaxed) {
            let _ = w.execute(&format!("INSERT INTO {tbl_bg} VALUES ({i},{i})"), &[]);
            i += 1;
            std::thread::sleep(std::time::Duration::from_millis(15));
        }
    });

    let out = d.path().join("out");
    std::fs::create_dir_all(&out).unwrap();
    let elapsed = run_rivet_bounded(
        &pg_cdc_config(&d, &tbl, &slot, &out),
        std::time::Duration::from_secs(30),
    );

    assert!(
        elapsed.is_some(),
        "until_current must terminate under sustained writes (killed at the 30s ceiling)"
    );
    let ids: std::collections::BTreeSet<i64> =
        duckdb_dir_parquet_i64(&out, "id").into_iter().collect();
    for i in 0..30 {
        assert!(
            ids.contains(&i),
            "backlog id {i} must be captured, got {} ids",
            ids.len()
        );
    }
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_until_current_terminates_under_sustained_writes() {
    let (_mysql_cdc, _duckdb) = needs::<(MysqlCdc, DuckDb)>();
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("rivet_cdc_myhb");
    let _drop = Table(tbl.clone());
    let mut c = conn();
    c.query_drop(format!("CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v INT)"))
        .unwrap();
    let ckpt = d.path().join("cdc.ckpt");
    Rig::mysql_cdc(&tbl)
        .checkpoint_path(ckpt.clone())
        .pin_binlog_here();

    let vals: Vec<String> = (0..30).map(|i| format!("({i},{i})")).collect();
    c.query_drop(format!("INSERT INTO {tbl} VALUES {}", vals.join(",")))
        .unwrap();

    let tbl_bg = tbl.clone();
    let mut bg = BgWriter::spawn(move |stop_bg| {
        let mut w = conn();
        let mut i = 10_000i64;
        while !stop_bg.load(std::sync::atomic::Ordering::Relaxed) {
            let _ = w.query_drop(format!("INSERT INTO {tbl_bg} VALUES ({i},{i})"));
            i += 1;
            std::thread::sleep(std::time::Duration::from_millis(15));
        }
    });

    let out = d.path().join("out");
    std::fs::create_dir_all(&out).unwrap();
    let elapsed = run_rivet_bounded(
        &cdc_config(&d, &tbl, &ckpt, &out),
        std::time::Duration::from_secs(30),
    );
    bg.stop();

    assert!(
        elapsed.is_some(),
        "until_current must terminate under sustained writes (killed at the 30s ceiling)"
    );
    let ids: std::collections::BTreeSet<i64> =
        duckdb_dir_parquet_i64(&out, "id").into_iter().collect();
    for i in 0..30 {
        assert!(
            ids.contains(&i),
            "backlog id {i} must be captured, got {} ids",
            ids.len()
        );
    }
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn postgres_cdc_until_current_open_bound_two_runs_lose_nothing() {
    let (postgres_cdc, _duckdb) = needs::<(PostgresCdc, DuckDb)>();
    use postgres::NoTls;
    let tbl = unique_name("rivet_cdc_pgob");
    let slot = unique_name("rivet_ob_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v INT)"
    ))
    .unwrap();
    let _tbl = PgTable::adopt_on(&postgres_cdc.url(), tbl.clone());
    anchor_slot(&mut c, &slot, &[&tbl]);

    for i in 0..30i64 {
        c.execute(&format!("INSERT INTO {tbl} VALUES ({i},{i})"), &[])
            .unwrap();
    }

    let tbl_bg = tbl.clone();
    let bg_url = postgres_cdc.url();
    let mut bg = BgWriter::spawn(move |stop_bg| {
        let mut w = postgres::Client::connect(&bg_url, NoTls).expect("bg connect");
        let mut i = 10_000i64;
        while !stop_bg.load(std::sync::atomic::Ordering::Relaxed) {
            let vals: Vec<String> = (i..i + 10).map(|k| format!("({k},{k})")).collect();
            let _ = w.batch_execute(&format!("INSERT INTO {tbl_bg} VALUES {}", vals.join(",")));
            i += 10;
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
    });

    let rig = Rig::pg_cdc(&tbl, &slot).cdc("rollover: 5");
    let cfg = rig.config_path();
    let elapsed = run_rivet_bounded(&cfg, std::time::Duration::from_secs(30));
    bg.stop();
    assert!(
        elapsed.is_some(),
        "run 1 must terminate at the open-time WAL bound under sustained writes \
         (killed at the 30s ceiling ⇒ the drain chased the moving head)"
    );

    let rig2 = Rig::pg_cdc(&tbl, &slot).dest_path(rig.out_dir());
    let elapsed2 = run_rivet_bounded(&rig2.config_path(), std::time::Duration::from_secs(60));
    assert!(
        elapsed2.is_some(),
        "run 2 (no writers) must drain the tail and exit"
    );

    let got: std::collections::BTreeSet<i64> = duckdb_dir_parquet_i64(&rig.out_dir(), "id")
        .into_iter()
        .collect();
    let want: std::collections::BTreeSet<i64> = c
        .query(&format!("SELECT id FROM {tbl}"), &[])
        .unwrap()
        .iter()
        .map(|r| r.get::<_, i64>(0))
        .collect();
    assert_eq!(
        got, want,
        "run1 ∪ run2 must hold exactly the source's committed ids — the bound \
         defers the tail to run 2, never drops it"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_cdc_until_current_open_bound_two_runs_lose_nothing() {
    let (_mysql_cdc, _duckdb) = needs::<(MysqlCdc, DuckDb)>();
    let tbl = unique_name("rivet_cdc_myob");
    let _drop = Table(tbl.clone());
    let mut c = conn();
    c.query_drop(format!("CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v INT)"))
        .unwrap();
    let rig = Rig::mysql_cdc(&tbl);
    rig.pin_binlog_here();

    let vals: Vec<String> = (0..30).map(|i| format!("({i},{i})")).collect();
    c.query_drop(format!("INSERT INTO {tbl} VALUES {}", vals.join(",")))
        .unwrap();

    let tbl_bg = tbl.clone();
    let mut bg = BgWriter::spawn(move |stop_bg| {
        let mut w = conn();
        let mut i = 10_000i64;
        while !stop_bg.load(std::sync::atomic::Ordering::Relaxed) {
            let _ = w.query_drop(format!("INSERT INTO {tbl_bg} VALUES ({i},{i})"));
            i += 1;
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
    });

    let cfg = rig.config_path();
    let elapsed = run_rivet_bounded(&cfg, std::time::Duration::from_secs(30));
    bg.stop();
    assert!(
        elapsed.is_some(),
        "run 1 must terminate under sustained writes (NON_BLOCK EOF; killed at 30s)"
    );

    let elapsed2 = run_rivet_bounded(&cfg, std::time::Duration::from_secs(60));
    assert!(
        elapsed2.is_some(),
        "run 2 (no writers) must drain the tail and exit"
    );

    let got: std::collections::BTreeSet<i64> = duckdb_dir_parquet_i64(&rig.out_dir(), "id")
        .into_iter()
        .collect();
    let want: std::collections::BTreeSet<i64> = c
        .query_map(format!("SELECT id FROM {tbl}"), |id: i64| id)
        .unwrap()
        .into_iter()
        .collect();
    assert_eq!(
        got, want,
        "run1 ∪ run2 must hold exactly the source's committed ids — the bound \
         defers the tail to run 2, never drops it"
    );
}

/// A throwaway PostgreSQL database on the CDC server.
#[test]
#[ignore = "live: requires docker compose stand"]
fn roast_pg_cdc_refuses_a_partitioned_parent_before_acking_the_slot() {
    let _postgres_cdc = needs::<PostgresCdc>();
    let cdc_db = CdcDb::new("cdc_part");
    let slot = unique_name("rivet_part_slot");
    let _slot = Slot::new(slot.clone());
    let parent = unique_name("rivet_cdc_par").to_lowercase();
    let part = format!("{parent}_2026_01");
    let mut c = cdc_db.connect();
    c.batch_execute(&format!(
        "CREATE TABLE {parent} (id BIGINT NOT NULL, ts DATE NOT NULL, v INT) \
         PARTITION BY RANGE (ts); \
         CREATE TABLE {part} PARTITION OF {parent} \
         FOR VALUES FROM ('2026-01-01') TO ('2026-02-01')"
    ))
    .unwrap();
    anchor_slot(&mut c, &slot, &[&parent, &part]);
    c.execute(
        &format!("INSERT INTO {parent} VALUES (1,'2026-01-05',10),(2,'2026-01-06',20)"),
        &[],
    )
    .unwrap();
    let source_rows: i64 = c
        .query_one(&format!("SELECT count(*) FROM {parent}"), &[])
        .unwrap()
        .get(0);
    assert_eq!(source_rows, 2, "fixture seeded 2 rows through the parent");
    let before: String = c
        .query_one(
            "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1",
            &[&slot],
        )
        .unwrap()
        .get(0);

    let wrong = Rig::pg_cdc(&format!("public.{parent}"), &slot).source_url(cdc_db.url());
    let out = run_rivet(&["run", "--config", wrong.config_path().to_str().unwrap()]);
    let said = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        !out.status.success(),
        "capturing a partitioned parent must fail at open, not ship a 0-row \
         success — output:\n{said}"
    );
    assert!(
        said.contains(&part),
        "the refusal must name the PARTITION `{part}` — listing the partitions is \
         the remediation, and a user who could guess that would not have hit this. \
         Output:\n{said}"
    );

    let moved: bool = c
        .query_one(
            &format!(
                "SELECT confirmed_flush_lsn <> '{before}'::pg_lsn \
                 FROM pg_replication_slots WHERE slot_name = $1"
            ),
            &[&slot],
        )
        .unwrap()
        .get(0);
    assert!(
        !moved,
        "the refused run acked the slot anyway — the 2 changes are unreachable \
         now and the guard bought nothing"
    );

    let right = Rig::pg_cdc(&format!("public.{part}"), &slot)
        .source_url(cdc_db.url())
        .census_key("id");
    right.run_ok();
    let captured: usize = right
        .read_declared_parts()
        .iter()
        .map(|b| b.num_rows())
        .sum();
    assert_eq!(
        captured,
        usize::try_from(source_rows).unwrap(),
        "the corrected run must recover all {source_rows} changes from the \
         un-acked slot — that is what makes the refusal a delay, not a loss"
    );

    let snapshot = Rig::pg_batch(&format!("public.{parent}"))
        .source_url(cdc_db.url())
        .mode("full");
    let snapshot_rows: usize = snapshot.run_and_read().iter().map(|b| b.num_rows()).sum();
    assert_eq!(
        snapshot_rows,
        usize::try_from(source_rows).unwrap(),
        "`mode: full` on the partitioned parent must read every row — it is the \
         second remediation the refusal names, and a message may only promise \
         what a test has run"
    );
}

/// The manifest-scoped read-back must disagree with a glob.
#[test]
#[ignore = "live: requires docker compose stand"]
fn the_cdc_reader_reads_the_manifest_declared_parts_not_the_directory() {
    let _postgres_cdc = needs::<PostgresCdc>();
    let cdc_db = CdcDb::new("cdc_declared");
    let tbl = unique_name("rivet_cdc_decl").to_lowercase();
    let slot = unique_name("rivet_decl_slot").to_lowercase();
    let _slot = Slot::new(slot.clone());
    let mut c = cdc_db.connect();
    c.batch_execute(&format!(
        "CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v INT)"
    ))
    .unwrap();
    anchor_slot(&mut c, &slot, &[&tbl]);
    for i in 1..=2i64 {
        c.execute(&format!("INSERT INTO {tbl} VALUES ({i},{i})"), &[])
            .unwrap();
    }

    let rig = Rig::pg_cdc(&format!("public.{tbl}"), &slot)
        .source_url(cdc_db.url())
        .cdc("rollover: 1");
    run_rivet_ok(&rig.config_path());
    let out = rig.out_dir();

    let before = cdc_id_ops(&out);
    assert_eq!(
        before.len(),
        2,
        "the fixture must produce TWO parts' worth of rows, or the manifest edit \
         below cannot express under-declaration: {before:?}"
    );
    let files_on_disk = std::fs::read_dir(&out)
        .unwrap()
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().is_some_and(|x| x == "parquet"))
        .count();
    assert_eq!(files_on_disk, 2, "two committed parts on disk");

    for entry in std::fs::read_dir(&out).unwrap().flatten() {
        let path = entry.path();
        let is_manifest = path
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.starts_with("manifest") && n.ends_with(".json"));
        if !is_manifest {
            continue;
        }
        let mut doc: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        if let Some(parts) = doc.get_mut("parts").and_then(|p| p.as_array_mut())
            && parts.len() > 1
        {
            parts.pop();
        }
        std::fs::write(&path, doc.to_string()).unwrap();
    }

    let after = cdc_id_ops(&out);
    assert!(
        after.len() < before.len(),
        "the reader must follow the MANIFEST: both parquet files are still on disk, \
         so a directory scan reads {} rows either way and reports delivery no \
         consumer would ever see. Got {after:?} after under-declaring, {before:?} \
         before",
        before.len()
    );
    assert_eq!(after.len(), 1, "exactly the still-declared part: {after:?}");
}

/// A configured MySQL VIEW must be refused at open — the binlog can never name it.
#[test]
#[ignore = "live: requires docker compose stand"]
fn roast_mysql_cdc_refuses_a_view_whose_binlog_identity_is_the_base_table() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let d = tempfile::tempdir().unwrap();
    let base = unique_name("cdc_vbase");
    let view = format!("{base}_v");
    let mut c = conn();
    c.query_drop(format!("DROP VIEW IF EXISTS {view}")).unwrap();
    c.query_drop(format!("DROP TABLE IF EXISTS {base}"))
        .unwrap();
    c.query_drop(format!("CREATE TABLE {base} (id INT PRIMARY KEY, v INT)"))
        .unwrap();
    c.query_drop(format!("CREATE VIEW {view} AS SELECT * FROM {base}"))
        .unwrap();
    let _g = Table(base.clone());
    struct ViewGuard(String);
    impl Drop for ViewGuard {
        fn drop(&mut self) {
            if let Ok(mut c) = mysql::Conn::new(mysql::Opts::from_url(mysql_cdc_url()).unwrap()) {
                use mysql::prelude::Queryable as _;
                let _ = c.query_drop(format!("DROP VIEW IF EXISTS {}", self.0));
            }
        }
    }
    let _vg = ViewGuard(view.clone());

    let msg = Rig::mysql_cdc(&view)
        .checkpoint_path(d.path().join("v.ckpt"))
        .dest_path(d.path().join("out"))
        .run_expect_fail();
    assert!(
        msg.contains("VIEW") && msg.contains("base table"),
        "the refusal must name what the relation IS and what to capture instead — \
         shipping a 0-row success past an advanced checkpoint is the alternative. \
         Got: {msg}"
    );
    assert!(
        msg.contains("NOT lost"),
        "MySQL binlog retention is reader-independent, so this is recoverable by \
         deleting the checkpoint; an operator told to re-snapshot would do work they \
         do not need. Got: {msg}"
    );
    assert!(
        !msg.contains("REPLICATION SLAVE") && !msg.contains("binlog_format"),
        "a routing/config refusal must not be prefixed with a permissions hint — an \
         operator would go read the grants docs for a problem that is not there. \
         Got: {msg}"
    );

    let base_rig = || {
        Rig::mysql_cdc(&base)
            .checkpoint_path(d.path().join("b.ckpt"))
            .dest_path(d.path().join("out_base"))
    };
    base_rig().run_ok();
    c.query_drop(format!("INSERT INTO {base} VALUES (1,10),(2,20),(3,30)"))
        .unwrap();
    let rows: usize = base_rig().run_and_read().iter().map(|b| b.num_rows()).sum();
    assert_eq!(
        rows, 3,
        "the guard must refuse only what the binlog cannot name — a base table has \
         to keep working, or the fix is worse than the defect"
    );
}

/// The three routing hazards an adversarial pass found in the FIRST version of this guard.
#[test]
#[ignore = "live: requires docker compose stand"]
fn roast_pg_cdc_refuses_a_config_whose_resolved_identity_routing_cannot_match() {
    let _postgres_cdc = needs::<PostgresCdc>();
    let cdc_db = CdcDb::new("cdc_ident");
    let slot = unique_name("rivet_ident_slot").to_lowercase();
    let _slot = Slot::new(slot.clone());
    let mut c = cdc_db.connect();
    c.batch_execute(
        "CREATE TABLE \"MixedCase\" (id int, v text); \
         CREATE TABLE mixedcase (id int, other_col text, extra text); \
         CREATE UNLOGGED TABLE unlg (id int primary key, v text)",
    )
    .unwrap();
    anchor_slot(&mut c, &slot, &["\"MixedCase\"", "mixedcase"]);

    for (cfg, must_say) in [
        ("MixedCase", "public.mixedcase"),
        ("rivet.public.mixedcase", "public.mixedcase"),
        ("public.unlg", "SET LOGGED"),
    ] {
        let rig = Rig::pg_cdc(cfg, &slot).source_url(cdc_db.url());
        let out = run_rivet(&["run", "--config", rig.config_path().to_str().unwrap()]);
        let said = format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(
            !out.status.success(),
            "`{cfg}` must be refused — it either captures nothing or writes rows \
             under another table's schema, silently. Output:\n{said}"
        );
        assert!(
            said.contains(must_say),
            "the refusal for `{cfg}` must name `{must_say}` — that is the whole \
             remediation. Output:\n{said}"
        );
        assert!(
            !said.contains("wal_level=logical and a role"),
            "a routing refusal must not be prefixed with the permissions hint. \
             Output:\n{said}"
        );
    }

    c.batch_execute(&format!("CREATE TABLE plain_ok (id int primary key, v text); ALTER PUBLICATION {slot} ADD TABLE plain_ok"))
        .unwrap();
    c.execute("INSERT INTO plain_ok VALUES (1,'a'),(2,'b')", &[])
        .unwrap();
    let ok = Rig::pg_cdc("public.plain_ok", &slot).source_url(cdc_db.url());
    let rows: usize = ok.run_and_read().iter().map(|b| b.num_rows()).sum();
    assert_eq!(
        rows, 2,
        "the guard must refuse only what routing cannot match — an ordinary table \
         has to keep working, or the fix is worse than the defect"
    );
}

/// A dotted `table:` is read as `schema.table` everywhere.
#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_cdc_a_relation_named_with_a_dot_is_refused_by_a_remedy_that_can_be_followed() {
    let _postgres_cdc = needs::<PostgresCdc>();
    let cdc_db = CdcDb::new("cdc_dotted");
    let slot = unique_name("rivet_dotted_slot").to_lowercase();
    let _slot = Slot::new(slot.clone());
    let mut c = cdc_db.connect();
    c.batch_execute(
        "CREATE TABLE public.\"d.a\" (id int primary key, v text); \
         CREATE SCHEMA d_s; \
         CREATE TABLE d_s.t (id bigint primary key, v text); \
         CREATE TABLE public.\"d_s.t\" (id bigint primary key, v text)",
    )
    .unwrap();
    text_slot(&mut c, &slot);
    for (cfg, code, needle) in [
        ("d.a", "RIVET_SOURCE_TABLE_NOT_FOUND", "does not exist"),
        (
            "public.\"d.a\"",
            "RIVET_SOURCE_CDC_TABLE_UNRESOLVED",
            "Rename the relation",
        ),
        (
            "public.d.a",
            "RIVET_SOURCE_CDC_TABLE_UNRESOLVED",
            "rename it",
        ),
    ] {
        let rig = Rig::pg_cdc(cfg, &slot).source_url(cdc_db.url());
        let out = rig.run();
        assert_refused(&out, Refused::by_code(code, 1));
        let said = String::from_utf8_lossy(&out.stderr).to_string()
            + &String::from_utf8_lossy(&out.stdout);
        assert!(
            said.contains(needle),
            "`{cfg}`: the refusal must say `{needle}`: {said}"
        );
    }
    c.batch_execute(
        "INSERT INTO d_s.t VALUES (1,'in'),(2,'in'); INSERT INTO public.\"d_s.t\" VALUES (9,'foreign')",
    )
    .unwrap();
    let rig = Rig::pg_cdc("d_s.t", &slot).source_url(cdc_db.url());
    let batches = rig.run_and_read();
    let mut ids = ids_of(&batches);
    ids.sort_unstable();
    assert_eq!(
        ids,
        vec![1, 2],
        "only the relation `d_s.t` is captured: the dotted-name twin cannot route into the export"
    );
}

/// A PostgreSQL stream whose slot or publication the server would refuse (a table without a replica identity, a publication of the operator's own that is short, an account without the rights): `check`, `doctor` and `run` give one refusal, and all three pass once it is cured.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_first_stream_postgres_cannot_start_is_refused_by_every_command() {
    let _postgres_cdc = needs::<PostgresCdc>();
    let login = |attributes| PgRole::on(postgres_cdc_url(), "rivet_firststream", attributes);
    let role = login("REPLICATION");
    let no_slots = login("NOREPLICATION");
    let read_only = login("REPLICATION");
    let db = CdcDb::new("cdc_firststream");
    let slot = || unique_name("rivet_firststream").to_lowercase();
    let table = |name: &str, cols: &str| pg_table_on(db.url(), name, cols);
    let c = std::cell::RefCell::new(db.connect());
    let sql = |sql: String| c.borrow_mut().batch_execute(&sql).unwrap();

    for (name, cols, then) in [
        ("keyless", "id int, v int", ""),
        (
            "nothing",
            "id int PRIMARY KEY, v int",
            "ALTER TABLE nothing REPLICA IDENTITY NOTHING",
        ),
        ("deferred", "id int PRIMARY KEY DEFERRABLE, v int", ""),
        (
            "unindexed",
            "id int NOT NULL CONSTRAINT gone UNIQUE, v int",
            "ALTER TABLE unindexed REPLICA IDENTITY USING INDEX gone; ALTER TABLE unindexed DROP CONSTRAINT gone",
        ),
    ] {
        let _table = table(name, cols);
        sql(then.to_string());
        let slot = slot();
        let _slot = Slot::new(slot.clone());
        let rig = Rig::pg_cdc(name, &slot)
            .source_url(db.url())
            .census_key("id");
        refused_until(name, &rig, || {
            sql(format!("ALTER TABLE {name} REPLICA IDENTITY FULL"))
        });
    }

    let (_a, _b) = (
        table("a", "id int PRIMARY KEY"),
        table("b", "id int PRIMARY KEY"),
    );
    for (publication, over, cure) in [
        ("lacks", "TABLE b", "ADD TABLE a"),
        (
            "inserts",
            "TABLE a WITH (publish = 'insert')",
            "SET (publish = 'insert, update, delete, truncate')",
        ),
    ] {
        sql(format!("CREATE PUBLICATION {publication} FOR {over}"));
        let slot = slot();
        let _slot = Slot::new(slot.clone());
        let rig = Rig::pg_cdc("a", &slot)
            .source_url(db.url())
            .cdc_line(&format!("publication: {publication}"));
        refused_until(publication, &rig, || {
            sql(format!("ALTER PUBLICATION {publication} {cure}"))
        });
    }

    let grant = format!("GRANT CREATE ON DATABASE {} TO", db.name());
    sql(format!("GRANT SELECT ON a, b TO {}", role.name));
    let (first, later) = (slot(), slot());
    let (_first, _later) = (Slot::new(first.clone()), Slot::new(later.clone()));
    let rig = Rig::pg_cdc("a", &first).source_url(&role.url(db.url()));
    refused_until("no CREATE on the database", &rig, || {
        sql(format!(
            "{grant} {0}; ALTER TABLE a OWNER TO {0}",
            role.name
        ))
    });
    let rig = Rig::pg_cdc("b", &later).source_url(&role.url(db.url()));
    refused_until("not the owner of the table", &rig, || {
        sql(format!("ALTER TABLE b OWNER TO {}", role.name))
    });

    for (case, who, cure) in [
        ("no REPLICATION", &no_slots, "REPLICATION"),
        (
            "a read-only session",
            &read_only,
            "RESET default_transaction_read_only",
        ),
    ] {
        let name = format!("t_{}", who.name);
        let _table = table(&name, "id int PRIMARY KEY");
        sql(format!(
            "ALTER TABLE {name} OWNER TO {0}; {grant} {0}",
            who.name
        ));
        if cure.starts_with("RESET") {
            sql(format!(
                "ALTER ROLE {} SET default_transaction_read_only = on",
                who.name
            ));
        }
        let slot = slot();
        let _slot = Slot::new(slot.clone());
        let rig = Rig::pg_cdc(&name, &slot).source_url(&who.url(db.url()));
        refused_until(case, &rig, || {
            sql(format!("ALTER ROLE {} {cure}", who.name))
        });
    }
}

/// A PostgreSQL stream that grows by a table its account does not own: `check`, `doctor` and `run` give one refusal, and all three pass once the account owns it.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_table_postgres_cannot_add_to_a_stream_is_refused_by_every_command() {
    let _postgres_cdc = needs::<PostgresCdc>();
    let role = PgRole::on(postgres_cdc_url(), "rivet_grownstream", "REPLICATION");
    let db = CdcDb::new("cdc_grownstream");
    let (_a, _b) = ["a", "b"]
        .map(|t| pg_table_on(db.url(), t, "id int PRIMARY KEY"))
        .into();
    let slot = unique_name("rivet_grownstream").to_lowercase();
    let _slot = Slot::new(slot.clone());
    let mut c = db.connect();
    c.batch_execute(&format!(
        "GRANT CREATE ON DATABASE {1} TO {0}; ALTER TABLE a OWNER TO {0}; GRANT SELECT ON b TO {0}",
        role.name,
        db.name()
    ))
    .unwrap();
    let rig = Rig::pg_cdc("a", &slot)
        .source_url(&role.url(db.url()))
        .tables(&["a"]);
    rig.run_ok();
    let rig = rig.tables(&["a", "b"]);
    assert_refused(
        &rig.run_args(&[]),
        Refused::by_code("RIVET_SOURCE_CDC_PREREQUISITE", 1),
    );
    refused_until("not the owner of the added table", &rig, || {
        c.batch_execute(&format!("ALTER TABLE b OWNER TO {}", role.name))
            .unwrap()
    });
    let published: i64 = c
        .query_one("SELECT count(*) FROM pg_publication_tables", &[])
        .unwrap()
        .get(0);
    assert_eq!(published, 2, "the publication carries both tables");
}

/// Hands `judge` a stream per right to read the log that its login lacks.
pub(crate) fn a_stream_waits_for_each_right(judge: RightJudge<'_>) {
    let _postgres_cdc = needs::<PostgresCdc>();
    let role = PgRole::on(postgres_cdc_url(), "rivet_logrights", "NOREPLICATION");
    let db = CdcDb::new("cdc_logrights");
    let _table = pg_table_on(db.url(), "t", "id int PRIMARY KEY");
    let slot = unique_name("rivet_logrights").to_lowercase();
    let _slot = Slot::new(slot.clone());
    let mut c = db.connect();
    c.batch_execute(&format!(
        "GRANT CREATE ON DATABASE {1} TO {0}; ALTER TABLE t OWNER TO {0}",
        role.name,
        db.name()
    ))
    .unwrap();
    let rig = Rig::pg_cdc("t", &slot).source_url(&role.url(db.url()));
    judge("REPLICATION", &rig, &mut || {
        c.batch_execute(&format!("ALTER ROLE {} REPLICATION", role.name))
            .unwrap()
    });
}

/// A TRUNCATE on a captured table must FAIL the run, not vanish.
#[test]
#[ignore = "live: requires docker compose stand"]
fn roast_pg_cdc_refuses_a_truncate_instead_of_silently_diverging() {
    let _postgres_cdc = needs::<PostgresCdc>();
    let cdc_db = CdcDb::new("cdc_trunc");
    let tbl = unique_name("rivet_cdc_tr").to_lowercase();
    let other = unique_name("rivet_cdc_trother").to_lowercase();
    let slot = unique_name("rivet_trunc_slot").to_lowercase();
    let _slot = Slot::new(slot.clone());
    let mut c = cdc_db.connect();
    c.batch_execute(&format!(
        "CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v INT); \
         CREATE TABLE {other} (id BIGINT PRIMARY KEY, v INT)"
    ))
    .unwrap();
    anchor_slot(&mut c, &slot, &[&tbl, &other]);
    c.execute(&format!("INSERT INTO {tbl} VALUES (1,10),(2,20)"), &[])
        .unwrap();
    c.execute(&format!("TRUNCATE {tbl}"), &[]).unwrap();
    let source_rows: i64 = c
        .query_one(&format!("SELECT count(*) FROM {tbl}"), &[])
        .unwrap()
        .get(0);
    assert_eq!(
        source_rows, 0,
        "the fixture's TRUNCATE must have emptied it"
    );

    let rig = Rig::pg_cdc(&format!("public.{tbl}"), &slot)
        .a_failed_run_may_leave(
            &[
                Leftover::OrphanPart,
                Leftover::FileLog,
                Leftover::CdcFlush,
                Leftover::CdcCheckpoint,
            ],
            "the stream delivers the rows it read before the TRUNCATE it refuses",
        )
        .source_url(cdc_db.url());
    let said = rig.run_expect_fail();
    assert!(
        said.contains("TRUNCATE"),
        "a TRUNCATE on a captured table must fail the run — shipping the 2 inserts \
         as a success leaves them in the destination with nothing to retract them. \
         Output:\n{said}"
    );
    assert!(
        said.contains("TRUNCATE") && said.contains(REBASELINE_REMEDY),
        "the refusal must name what happened AND the re-snapshot that recovers \
         from it — a bail with no way forward just moves the operator's problem. \
         Output:\n{said}"
    );

    let past_the_first: String = c
        .query_one(&past_the_truncate_sql(&slot, &tbl), &[])
        .unwrap()
        .get(0);
    let advance = format!("`SELECT pg_replication_slot_advance('{slot}', '{past_the_first}')`");
    assert!(
        said.contains(&advance),
        "the refusal must print the way OUT of the wedge, not only the re-snapshot: \
         re-snapshotting alone leaves the slot where it is. Want {advance}, got:\n{said}"
    );

    let other_slot = unique_name("rivet_trunc_slot_b").to_lowercase();
    let _other_slot = Slot::new(other_slot.clone());
    anchor_slot(&mut c, &other_slot, &[&tbl, &other]);
    c.execute(&format!("INSERT INTO {other} VALUES (7,70)"), &[])
        .unwrap();
    c.execute(&format!("TRUNCATE {tbl}"), &[]).unwrap();
    let bystander = Rig::pg_cdc(&format!("public.{other}"), &other_slot).source_url(cdc_db.url());
    let rows: usize = bystander.run_and_read().iter().map(|b| b.num_rows()).sum();
    assert_eq!(
        rows, 1,
        "an export that does not capture the truncated table must complete and \
         capture its own change"
    );

    let third_slot = unique_name("rivet_trunc_slot_c").to_lowercase();
    let _third_slot = Slot::new(third_slot.clone());
    anchor_slot(&mut c, &third_slot, &[&tbl, &other]);
    c.execute(&format!("INSERT INTO {tbl} VALUES (9,90)"), &[])
        .unwrap();
    c.execute(&format!("TRUNCATE {other}, {tbl}"), &[]).unwrap();
    let multi = Rig::pg_cdc(&format!("public.{tbl}"), &third_slot)
        .a_failed_run_may_leave(
            &[
                Leftover::OrphanPart,
                Leftover::FileLog,
                Leftover::CdcFlush,
                Leftover::CdcCheckpoint,
            ],
            "the stream delivers the rows it read before the TRUNCATE it refuses",
        )
        .source_url(cdc_db.url());
    let said2 = multi.run_expect_fail();
    assert!(
        said2.contains(&tbl),
        "a TRUNCATE naming our table SECOND in a list must still refuse, and name \
         OUR table rather than whichever came first. Output:\n{said2}"
    );
    c.execute(&format!("INSERT INTO {tbl} VALUES (77,770)"), &[])
        .unwrap();
    let _still_wedged = rig.run_expect_fail();
    let past: String = c
        .query_one(&past_the_truncate_sql(&slot, &tbl), &[])
        .unwrap()
        .get(0);
    c.execute(
        &format!("SELECT pg_replication_slot_advance('{slot}', '{past}')"),
        &[],
    )
    .unwrap();
    c.execute(&format!("INSERT INTO {tbl} VALUES (88,880)"), &[])
        .unwrap();
    let resumed = Rig::pg_cdc(&format!("public.{tbl}"), &slot)
        .source_url(cdc_db.url())
        .no_oracle(
            "the stream delivered (1,10),(2,20) before the TRUNCATE it refused; the refusal \
             prescribes a re-snapshot this test does not take, so the destination keeps them",
        );
    resumed.run_ok();
    let mut ids: Vec<i64> = read_cdc_changes(&resumed.out_dir())
        .iter()
        .map(|c| c.id)
        .collect();
    ids.sort_unstable();
    assert_eq!(
        ids,
        vec![77, 88],
        "after the advance the stream must deliver every clean change behind the truncate"
    );
}

/// MySQL peer of `roast_pg_cdc_refuses_a_truncate_instead_of_silently_diverging`.
#[test]
#[ignore = "live: requires docker compose stand"]
fn roast_mysql_cdc_refuses_a_truncate_instead_of_silently_diverging() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("cdc_mtr");
    let other = unique_name("cdc_mtrother");
    let mut c = conn();
    for t in [&tbl, &other] {
        c.query_drop(format!("DROP TABLE IF EXISTS {t}")).unwrap();
        c.query_drop(format!("CREATE TABLE {t} (id INT PRIMARY KEY, v INT)"))
            .unwrap();
    }
    let _g1 = Table(tbl.clone());
    let _g2 = Table(other.clone());

    let ck = d.path().join("tr.ckpt");
    let rig = || {
        Rig::mysql_cdc(&tbl)
            .checkpoint_path(ck.clone())
            .dest_path(d.path().join("out"))
    };
    rig().run_ok();

    c.query_drop(format!("INSERT INTO {tbl} VALUES (1,10),(2,20)"))
        .unwrap();
    c.query_drop(format!("TRUNCATE {tbl}")).unwrap();
    let left: Option<i64> = c
        .query_first(format!("SELECT count(*) FROM {tbl}"))
        .unwrap();
    assert_eq!(left, Some(0), "the fixture's TRUNCATE must have emptied it");

    let msg = rig().run_expect_fail();
    assert!(
        msg.contains("TRUNCATE") && msg.contains(REBASELINE_REMEDY),
        "the run must refuse and name both what happened and the re-snapshot that \
         recovers from it — shipping the 2 inserts as a success leaves them in the \
         destination with nothing to retract them. Got: {msg}"
    );

    let other_ck = d.path().join("tr_other.ckpt");
    let other_rig = || {
        Rig::mysql_cdc(&other)
            .checkpoint_path(other_ck.clone())
            .dest_path(d.path().join("out_other"))
    };
    other_rig().run_ok();
    c.query_drop(format!("INSERT INTO {other} VALUES (7,70)"))
        .unwrap();
    c.query_drop(format!("TRUNCATE {tbl}")).unwrap();
    let rows: usize = other_rig()
        .run_and_read()
        .iter()
        .map(|b| b.num_rows())
        .sum();
    assert_eq!(
        rows, 1,
        "an export that does not capture the truncated table must complete and \
         capture its own change"
    );
}

/// An unqualified `table:` means the relation the search_path resolves.
#[test]
#[ignore = "live: requires docker compose stand"]
fn roast_pg_cdc_a_bare_table_name_beside_a_same_named_relation_gets_no_foreign_row() {
    let _postgres_cdc = needs::<PostgresCdc>();
    let cdc_db = CdcDb::new("cdc_bare");
    let tbl = unique_name("rivet_cdc_bare").to_lowercase();
    let slot = unique_name("rivet_bare_slot").to_lowercase();
    let _slot = Slot::new(slot.clone());
    let mut c = cdc_db.connect();
    c.batch_execute(&format!(
        "CREATE TABLE {tbl} (id int PRIMARY KEY, v text); \
         CREATE SCHEMA other; \
         CREATE TABLE other.{tbl} (zzz int PRIMARY KEY, qqq text)"
    ))
    .unwrap();
    anchor_slot(&mut c, &slot, &[&tbl, &format!("other.{tbl}")]);
    c.batch_execute(&format!(
        "INSERT INTO {tbl} VALUES (1,'mine'); \
         INSERT INTO other.{tbl} VALUES (2,'FROM_OTHER_SCHEMA')"
    ))
    .unwrap();
    let rig = Rig::pg_cdc(&tbl, &slot).source_url(cdc_db.url());
    rig.run_ok();
    assert_eq!(
        ids_read_all(&rig.out_dir()),
        vec![1],
        "only the search_path table's row; never the other schema's"
    );

    c.batch_execute(&format!("TRUNCATE other.{tbl}")).unwrap();
    rig.run_ok();
    assert_eq!(ids_read_all(&rig.out_dir()), vec![1]);
    c.batch_execute("DROP SCHEMA other CASCADE").unwrap();
    c.batch_execute(&format!(
        "CREATE SCHEMA mv; CREATE TABLE mv.src(id int, v text); \
         INSERT INTO mv.src VALUES (9,'from_a_matview'); \
         CREATE MATERIALIZED VIEW mv.{tbl} AS SELECT id, v FROM mv.src; \
         INSERT INTO {tbl} VALUES (3,'only')"
    ))
    .unwrap();
    rig.run_ok();
    assert_eq!(
        ids_read_all(&rig.out_dir()),
        vec![1, 3],
        "the matview's row never reaches this export"
    );
}

struct CdcDb {
    name: String,
    url: String,
}
impl CdcDb {
    fn new(label: &str) -> Self {
        let name = unique_name(label).to_lowercase();
        let mut admin = postgres::Client::connect(postgres_cdc_url(), postgres::NoTls)
            .expect("connect cdc admin");
        admin
            .batch_execute(&format!("CREATE DATABASE {name}"))
            .expect("create dedicated cdc db");
        let base = postgres_cdc_url()
            .rsplit_once('/')
            .expect("cdc url has a /db path")
            .0;
        Self {
            url: format!("{base}/{name}"),
            name,
        }
    }
    fn url(&self) -> &str {
        &self.url
    }
    fn name(&self) -> &str {
        &self.name
    }
    fn connect(&self) -> postgres::Client {
        postgres::Client::connect(&self.url, postgres::NoTls).expect("connect dedicated cdc db")
    }
}
impl Drop for CdcDb {
    fn drop(&mut self) {
        if let Ok(mut admin) = postgres::Client::connect(postgres_cdc_url(), postgres::NoTls) {
            let _ = admin.batch_execute(&format!(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
                 WHERE datname = '{}' AND pid <> pg_backend_pid()",
                self.name
            ));
            let _ = admin.batch_execute(&format!("DROP DATABASE IF EXISTS {}", self.name));
        }
    }
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn roast_pg_cdc_reaches_open_bound_past_a_large_empty_ddl_span() {
    let (_postgres_cdc, _duckdb) = needs::<(PostgresCdc, DuckDb)>();
    let cdc_db = CdcDb::new("cdc_ddlspan");
    let a = unique_name("rivet_cdc_ddlspan");
    let slot = unique_name("rivet_ddl_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = cdc_db.connect();
    c.batch_execute(&format!("CREATE TABLE {a} (id BIGINT PRIMARY KEY, v INT)"))
        .unwrap();
    anchor_slot(&mut c, &slot, &[&a]);
    for i in 0..40 {
        c.batch_execute(&format!(
            "CREATE TABLE {a}_ddl_{i} (x int); DROP TABLE {a}_ddl_{i}"
        ))
        .unwrap();
    }
    for i in 0..12i64 {
        c.execute(&format!("INSERT INTO {a} VALUES ({i},{i})"), &[])
            .unwrap();
    }

    let d = tempfile::tempdir().unwrap();
    let out = d.path().join("out");
    std::fs::create_dir_all(&out).unwrap();
    let rig = Rig::pg_cdc(&a, &slot)
        .source_url(cdc_db.url())
        .cdc("rollover: 5")
        .dest_path(out.clone());
    run_rivet_ok(&rig.config_path());

    let got: std::collections::BTreeSet<i64> =
        duckdb_dir_parquet_i64(&out, "id").into_iter().collect();
    let want: std::collections::BTreeSet<i64> = (0..12).collect();
    assert_eq!(
        got,
        want,
        "one bounded run must capture all of A's in-bound rows past the large \
         empty DDL span — got {} ids (the run stopped after one window of the \
         empty span and wrote _SUCCESS with in-bound data unread)",
        got.len()
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn roast_pg_cdc_empty_transaction_churn_must_not_pin_the_slot() {
    let _postgres_cdc = needs::<PostgresCdc>();
    let cdc_db = CdcDb::new("cdc_empty");
    let tbl = unique_name("rivet_cdc_pgempty");
    let slot = unique_name("rivet_empty_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = cdc_db.connect();
    c.batch_execute(&format!(
        "CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v INT)"
    ))
    .unwrap();
    anchor_slot(&mut c, &slot, &[&tbl]);

    let rig = Rig::pg_cdc(&tbl, &slot).source_url(cdc_db.url());
    let cfg = rig.config_path();
    run_rivet_ok(&cfg);
    let before: String = c
        .query_one(
            "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1",
            &[&slot],
        )
        .unwrap()
        .get(0);

    for i in 0..20 {
        c.batch_execute(&format!(
            "CREATE TABLE {tbl}_junk_{i} (id INT); DROP TABLE {tbl}_junk_{i}"
        ))
        .unwrap();
    }

    run_rivet_ok(&cfg);
    let advanced: bool = c
        .query_one(
            &format!(
                "SELECT confirmed_flush_lsn > '{before}'::pg_lsn \
                 FROM pg_replication_slots WHERE slot_name = $1"
            ),
            &[&slot],
        )
        .unwrap()
        .get(0);
    assert!(
        advanced,
        "a zero-yield run must advance the slot past the empty-transaction span \
         (confirmed_flush_lsn stuck at {before} — WAL pinned behind DDL noise)"
    );
}

/// `rivet cdc --max-events` must not be able to WEDGE a checkpointed CLI run.
#[test]
#[ignore = "live: requires docker compose stand"]
fn roast_mysql_cdc_cli_max_events_below_a_transaction_still_advances_the_checkpoint() {
    let mysql_cdc = needs::<MysqlCdc>();
    let mut c = conn();
    let tbl = unique_name("rivet_cdc_cap");
    c.query_drop(format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v INT)"
    ))
    .expect("create table");
    let _t = MysqlCdcTable(tbl.clone());

    let d = tempfile::tempdir().unwrap();
    let ckpt = d.path().join("ck");
    Rig::mysql_cdc(&tbl)
        .checkpoint_path(ckpt.clone())
        .pin_binlog_here();

    c.query_drop(format!(
        "INSERT INTO {tbl} VALUES (1,1),(2,2),(3,3),(4,4),(5,5)"
    ))
    .expect("seed one transaction");

    let ckpt_s = ckpt.to_str().unwrap().to_string();
    let tbl_q = tbl.clone();
    let sid = server_id_for(&tbl).to_string();
    let cdc_run = move || {
        run_rivet_args_bounded(
            &[
                "cdc",
                "--source",
                &mysql_cdc.url(),
                "--server-id",
                &sid,
                "--table",
                &tbl_q,
                "--checkpoint",
                &ckpt_s,
                "--max-events",
                "2",
            ],
            std::time::Duration::from_secs(60),
        )
    };

    let first = cdc_run().expect("run 1 must terminate");
    let ids1 = ndjson_after_ids(&first, &tbl);
    assert_eq!(
        ids1,
        (1..=5).collect::<std::collections::BTreeSet<i64>>(),
        "a cap of 2 inside a 5-row transaction must reach the boundary, not cut it; got {ids1:?}\n{first}"
    );

    let second = cdc_run().expect("run 2 must terminate");
    let ids2 = ndjson_after_ids(&second, &tbl);
    assert!(
        ids2.is_empty(),
        "run 2 must emit nothing — the checkpoint advanced past the transaction. Re-emitting \
         {ids2:?} is the wedge: pre-fix no boundary was ever saved, so every run re-printed the \
         same prefix and the export never progressed"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn roast_pg_cdc_ndjson_until_current_terminates_and_emits_backlog() {
    let postgres_cdc = needs::<PostgresCdc>();
    use postgres::NoTls;
    let tbl = unique_name("rivet_cdc_pgnd");
    let slot = unique_name("rivet_nd_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v INT)"
    ))
    .unwrap();
    let _tbl = PgTable::adopt_on(&postgres_cdc.url(), tbl.clone());
    anchor_slot(&mut c, &slot, &[&tbl]);

    for i in 0..30i64 {
        c.execute(&format!("INSERT INTO {tbl} VALUES ({i},{i})"), &[])
            .unwrap();
    }

    let tbl_bg = tbl.clone();
    let bg_url = postgres_cdc.url();
    let mut bg = BgWriter::spawn(move |stop_bg| {
        let mut w = postgres::Client::connect(&bg_url, NoTls).expect("bg connect");
        let mut i = 10_000i64;
        while !stop_bg.load(std::sync::atomic::Ordering::Relaxed) {
            let vals: Vec<String> = (i..i + 10).map(|k| format!("({k},{k})")).collect();
            let _ = w.batch_execute(&format!("INSERT INTO {tbl_bg} VALUES {}", vals.join(",")));
            i += 10;
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
    });

    let out = run_rivet_args_bounded(
        &[
            "cdc",
            "--source",
            &postgres_cdc.url(),
            "--slot",
            &slot,
            "--table",
            &tbl,
        ],
        std::time::Duration::from_secs(30),
    );
    bg.stop();
    let stdout = out.expect("bounded NDJSON run must terminate under sustained writes");

    let ids = ndjson_after_ids(&stdout, &tbl);
    for i in 0..30 {
        assert!(
            ids.contains(&i),
            "backlog id {i} must be emitted to stdout, got {} ids",
            ids.len()
        );
    }
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn roast_pg_cdc_reaches_open_bound_past_a_large_uncaptured_transaction() {
    let (_postgres_cdc, _duckdb) = needs::<(PostgresCdc, DuckDb)>();
    let cdc_db = CdcDb::new("cdc_dens");
    let a = unique_name("rivet_cdc_capa");
    let b = unique_name("rivet_cdc_forgnb");
    let slot = unique_name("rivet_dens_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = cdc_db.connect();
    c.batch_execute(&format!(
        "CREATE TABLE {a} (id BIGINT PRIMARY KEY, v INT); \
         CREATE TABLE {b} (id BIGINT PRIMARY KEY, v INT)"
    ))
    .unwrap();
    anchor_slot(&mut c, &slot, &[&a, &b]);

    c.execute(
        &format!("INSERT INTO {b} SELECT g, g FROM generate_series(1, 200) g"),
        &[],
    )
    .unwrap();
    for i in 0..30i64 {
        c.execute(&format!("INSERT INTO {a} VALUES ({i},{i})"), &[])
            .unwrap();
    }

    let rig = Rig::pg_cdc(&a, &slot)
        .source_url(cdc_db.url())
        .cdc("rollover: 5");
    run_rivet_ok(&rig.config_path());

    let got: std::collections::BTreeSet<i64> = duckdb_dir_parquet_i64(&rig.out_dir(), "id")
        .into_iter()
        .collect();
    let want: std::collections::BTreeSet<i64> = (0..30).collect();
    assert_eq!(
        got,
        want,
        "a single bounded run must capture ALL of A's in-bound rows past the \
         large uncaptured B transaction — got {} ids (the slot starved on B and \
         exhausted before reaching A)",
        got.len()
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn roast_pg_cdc_drain_releases_pinned_wal_and_advances_xmin() {
    let _postgres_cdc = needs::<PostgresCdc>();
    let d = tempfile::tempdir().unwrap();
    let cdc_db = CdcDb::new("cdc_walret");
    let tbl = unique_name("rivet_cdc_walret");
    let slot = unique_name("rivet_walret_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = cdc_db.connect();
    c.batch_execute(&format!(
        "CREATE TABLE {tbl} (id bigint primary key, v int, pad text)"
    ))
    .unwrap();
    anchor_slot(&mut c, &slot, &[&tbl]);

    let confirmed = |c: &mut postgres::Client| -> String {
        c.query_one(
            "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1",
            &[&slot],
        )
        .unwrap()
        .get(0)
    };
    let cf_before = confirmed(&mut c);
    c.execute(
        &format!(
            "INSERT INTO {tbl} SELECT g, g%1000, repeat('x',80) FROM generate_series(1,20000) g"
        ),
        &[],
    )
    .unwrap();
    let pinned_before: i64 = c
        .query_one(
            &format!("SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), '{cf_before}'::pg_lsn)::bigint"),
            &[],
        )
        .unwrap()
        .get(0);
    assert!(
        pinned_before > 1_000_000,
        "the slot must pin a real amount of WAL before the drain (got {pinned_before} bytes)"
    );

    let out = d.path().join("out");
    std::fs::create_dir_all(&out).unwrap();
    let rig = Rig::pg_cdc(&tbl, &slot)
        .source_url(cdc_db.url())
        .dest_path(out.clone());
    run_rivet_ok(&rig.config_path());

    assert_eq!(
        manifest_rows(&out),
        20000,
        "the drain must capture the whole backlog"
    );
    let cf_after = confirmed(&mut c);
    let advanced: i64 = c
        .query_one(
            &format!("SELECT pg_wal_lsn_diff('{cf_after}'::pg_lsn, '{cf_before}'::pg_lsn)::bigint"),
            &[],
        )
        .unwrap()
        .get(0);
    assert!(
        advanced > 1_000_000,
        "the drain must RELEASE the pinned WAL by advancing confirmed_flush past the multi-MB \
         backlog — it advanced only {advanced} bytes (an un-acked drain leaves confirmed_flush \
         pinned: the disk-fill harm; catalog_xmin/vacuum follows the same advance)"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn roast_pg_cdc_captures_a_silent_update_a_watermark_sync_would_miss() {
    let (postgres_cdc, _duckdb) = needs::<(PostgresCdc, DuckDb)>();
    use postgres::NoTls;
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("rivet_cdc_silent");
    let slot = unique_name("rivet_silent_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {tbl}; \
         CREATE TABLE {tbl} (id bigint primary key, v bigint, updated_at timestamptz)"
    ))
    .unwrap();
    let _tbl = PgTable::adopt_on(&postgres_cdc.url(), tbl.clone());
    anchor_slot(&mut c, &slot, &[&tbl]);

    c.execute(
        &format!("INSERT INTO {tbl} VALUES (1, 0, '2020-01-01T00:00:00Z')"),
        &[],
    )
    .unwrap();
    let wm_before: chrono::DateTime<chrono::Utc> = c
        .query_one(&format!("SELECT updated_at FROM {tbl} WHERE id=1"), &[])
        .unwrap()
        .get(0);

    c.execute(&format!("UPDATE {tbl} SET v = 42 WHERE id = 1"), &[])
        .unwrap();
    let wm_after: chrono::DateTime<chrono::Utc> = c
        .query_one(&format!("SELECT updated_at FROM {tbl} WHERE id=1"), &[])
        .unwrap()
        .get(0);
    assert_eq!(
        wm_before, wm_after,
        "the silent update must NOT bump updated_at — a watermark sync would miss it"
    );

    let out = d.path().join("out");
    std::fs::create_dir_all(&out).unwrap();
    run_rivet_ok(&pg_cdc_config(&d, &tbl, &slot, &out));

    let ops = cdc_id_ops(&out);
    assert_eq!(
        ops,
        vec![(1, "insert".to_string()), (1, "update".to_string())],
        "CDC must capture the insert AND the silent update the watermark missed — got {ops:?}"
    );
    let vcs: Vec<i64> = duckdb_dir_parquet_i64(&out, "v");
    assert_eq!(
        vcs,
        vec![0, 42],
        "the captured after-images must carry the silent update's NEW value (0 then 42) — got {vcs:?}"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn roast_pg_cdc_oversized_transaction_bails_loud_not_oom() {
    let postgres_cdc = needs::<PostgresCdc>();
    use postgres::NoTls;
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("rivet_cdc_bigtx");
    let slot = unique_name("rivet_bigtx_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id bigint primary key, v bigint)"
    ))
    .unwrap();
    let _tbl = PgTable::adopt_on(&postgres_cdc.url(), tbl.clone());
    anchor_slot(&mut c, &slot, &[&tbl]);
    c.execute(
        &format!("INSERT INTO {tbl} SELECT g, g FROM generate_series(1, 20) g"),
        &[],
    )
    .unwrap();

    let out = d.path().join("out");
    std::fs::create_dir_all(&out).unwrap();
    let rig = Rig::pg_cdc(&tbl, &slot).dest_path(out);
    let output = rig.run_with_envs(&[
        ("RIVET_CDC_MAX_TX_ROWS", "10"),
        ("RIVET_CDC_SPILL_DIR", "0"),
    ]);
    assert!(
        !output.status.success(),
        "an over-cap transaction must FAIL the run, not OOM or silently truncate"
    );
    let err = String::from_utf8_lossy(&output.stderr);
    assert!(
        err.contains("more than 10 rows") && err.contains("buffered whole"),
        "the failure must name the cap and the never-split-a-transaction reason — got:\n{err}"
    );
}

#[test]
#[ignore = "live+gate-only: requires the cdc-standby profile — python3 -m dev.pytools.cdc_stand standby (pg-cdc-standby on :5436)"]
fn roast_pg_cdc_bounded_on_a_standby_fails_loud() {
    let standby_url = PG_STANDBY_URL;
    if !tcp_open("127.0.0.1:5436") {
        skip_live(
            "roast_pg_cdc_bounded_on_a_standby_fails_loud: cdc-standby not up on :5436 \
             (bring it up with `python3 -m dev.pytools.cdc_stand standby`)",
        );
        return;
    }
    let _pg_cdc_standby = needs::<PgCdcStandby>();
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("t_standby");
    let slot = unique_name("standby_slot");
    let _slot = Slot::on(standby_url, slot.clone());
    let out = d.path().join("out");
    std::fs::create_dir_all(&out).unwrap();
    let rig = Rig::pg_cdc(&tbl, &slot)
        .source_url(standby_url)
        .dest_path(out);
    let err = rig.run_expect_fail();
    assert!(
        err.contains("standby") && err.contains("recovery") && err.contains("until_current: false"),
        "the failure must name the standby and the escape (stream continuously / point at the \
         primary) — got:\n{err}"
    );
    let mut sc = postgres::Client::connect(standby_url, postgres::NoTls).expect("connect standby");
    let slot_created: bool = sc
        .query_one(
            "SELECT EXISTS(SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)",
            &[&slot],
        )
        .unwrap()
        .get(0);
    assert!(
        !slot_created,
        "the proactive recovery check must refuse a standby BEFORE creating a slot — a slot \
         named '{slot}' was left on the standby, meaning the run blocked on slot creation and \
         leaked a WAL-pinning slot instead of failing fast"
    );
}

#[test]
#[ignore = "live+gate-only: requires the cdc-standby profile — python3 -m dev.pytools.cdc_stand standby (pg-cdc-primary :5437 → pg-cdc-standby :5436)"]
fn pg_cdc_streams_changes_from_a_standby_in_continuous_mode() {
    let (_pg_cdc_primary, _pg_cdc_standby, _duckdb) =
        needs::<(PgCdcPrimary, PgCdcStandby, DuckDb)>();
    let (primary_url, standby_url) = (PG_STANDBY_PRIMARY_URL, PG_STANDBY_URL);
    let mut p = postgres::Client::connect(primary_url, postgres::NoTls).expect("connect primary");
    let mut sb = postgres::Client::connect(standby_url, postgres::NoTls).expect("connect standby");
    let tbl = unique_name("t_standby_stream");
    let slot = unique_name("standby_stream_slot");
    let _slot = Slot::on(standby_url, slot.clone());
    p.batch_execute(&format!("CREATE TABLE {tbl} (id INT PRIMARY KEY, v INT)"))
        .unwrap();
    let _tbl = PgTable::adopt_on(primary_url, tbl.clone());
    let replicated = |sb: &mut postgres::Client, sql: &str, want: i64| {
        for _ in 0..60 {
            if sb.query_one(sql, &[]).ok().map(|r| r.get::<_, i64>(0)) == Some(want) {
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(500));
        }
        panic!("fixture: the standby never reached {want} for `{sql}`");
    };
    replicated(
        &mut sb,
        &format!("SELECT COUNT(*) FROM pg_class WHERE relname = '{tbl}'"),
        1,
    );

    let _published = publish_for_the_standby(&slot, &tbl);
    let rig = Rig::pg_cdc_standby(&tbl, &slot).continuous();
    let first = rig.run_nudged(&[]);
    assert!(
        first.status.success(),
        "a continuous run must stream from a PostgreSQL 16 standby:\n{}",
        String::from_utf8_lossy(&first.stderr)
    );

    p.batch_execute(&format!("INSERT INTO {tbl} VALUES (1, 10), (2, 20)"))
        .unwrap();
    replicated(&mut sb, &format!("SELECT COUNT(*) FROM {tbl}"), 2);
    let second = rig.run();
    assert!(
        second.status.success(),
        "the second standby run:\n{}",
        String::from_utf8_lossy(&second.stderr)
    );
    assert_eq!(
        duckdb_declared_dir_id_set(&rig.out_dir()),
        [1, 2].into_iter().collect(),
        "both changes made on the primary must be captured from the standby"
    );
}

const PG_FAILOVER_PRIMARY: &str = PG_STANDBY_PRIMARY_URL;
const PG_FAILOVER_STANDBY: &str = PG_STANDBY_URL;
const PG_FAILOVER_URL: &str = "RIVET_FAILOVER_URL";

/// A capture on the primary (ids 1-2).
struct PgFailover {
    rig: Rig,
    _guards: (PgTable, Slot, Slot),
}

/// `(op, id)` of every row in `batches`, the id read as i64 whatever its integer width.
fn op_ids(batches: &[arrow::record_batch::RecordBatch]) -> Vec<(String, i64)> {
    use arrow::array::{Array, Int64Array, StringArray};
    let mut out = Vec::new();
    for b in batches {
        let op = b.column(b.schema().index_of("__op").unwrap()).clone();
        let id = arrow::compute::cast(
            b.column(b.schema().index_of("id").unwrap()),
            &arrow::datatypes::DataType::Int64,
        )
        .unwrap();
        let op = op.as_any().downcast_ref::<StringArray>().unwrap();
        let id = id.as_any().downcast_ref::<Int64Array>().unwrap();
        for i in 0..b.num_rows() {
            out.push((op.value(i).to_string(), id.value(i)));
        }
    }
    out
}

/// Run `rig` against `url` while the primary keeps logging standby snapshots (a slot created on a standby waits for one).
fn run_on(rig: &Rig, url: &str) -> std::process::Output {
    rig.run_nudged(&[(PG_FAILOVER_URL, url)])
}

/// The capture before the switch, and the rows the standby holds after it.
fn pg_failover(tag: &str, with_checkpoint: bool, mark: impl FnOnce(Rig) -> Rig) -> PgFailover {
    let mut p = postgres::Client::connect(PG_FAILOVER_PRIMARY, postgres::NoTls).unwrap();
    let mut sb = postgres::Client::connect(PG_FAILOVER_STANDBY, postgres::NoTls).unwrap();
    let tbl = unique_name(tag);
    let slot = unique_name(&format!("{tag}_slot"));
    p.batch_execute(&format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id INT PRIMARY KEY, v INT)"
    ))
    .unwrap();
    let guards = (
        PgTable::adopt_on(PG_FAILOVER_PRIMARY, tbl.clone()),
        Slot::on(PG_FAILOVER_PRIMARY, slot.clone()),
        Slot::on(PG_FAILOVER_STANDBY, slot.clone()),
    );
    let mut rig = Rig::pg_cdc(&tbl, &slot)
        .source_url_env(PG_FAILOVER_URL)
        .continuous();
    if with_checkpoint {
        let ckpt = rig.checkpoint();
        rig = rig.checkpoint_path(ckpt);
    }
    let rig = mark(rig);
    let on_primary = |rig: &Rig| {
        let out = run_on(rig, PG_FAILOVER_PRIMARY);
        assert!(
            out.status.success(),
            "fixture: a run on the primary failed:\n{}",
            String::from_utf8_lossy(&out.stderr)
        );
    };
    on_primary(&rig);
    p.batch_execute(&format!("INSERT INTO {tbl} VALUES (1, 10), (2, 20)"))
        .unwrap();
    on_primary(&rig);
    assert_eq!(
        op_ids(&read_all_parts(&rig.out_dir())),
        vec![("insert".into(), 1), ("insert".into(), 2)],
        "fixture: the primary capture holds ids 1-2"
    );
    p.batch_execute(&format!("INSERT INTO {tbl} VALUES (3, 30), (4, 40)"))
        .unwrap();
    let rows = format!("SELECT COUNT(*) FROM {tbl}");
    for _ in 0..60 {
        if sb.query_one(&rows, &[]).ok().map(|r| r.get::<_, i64>(0)) == Some(4) {
            return PgFailover {
                rig,
                _guards: guards,
            };
        }
        std::thread::sleep(std::time::Duration::from_millis(500));
    }
    panic!("fixture: the standby never received ids 3-4");
}

/// With a checkpoint, a failover to a server without the slot is refused.
#[test]
#[ignore = "live+gate-only: requires the cdc-standby profile — python3 -m dev.pytools.cdc_stand standby (pg-cdc-primary :5437 → pg-cdc-standby :5436)"]
fn a_pg_failover_to_the_standby_with_a_checkpoint_is_refused_not_resumed_on_a_new_slot() {
    let (_pg_cdc_primary, _pg_cdc_standby) = needs::<(PgCdcPrimary, PgCdcStandby)>();
    let f = pg_failover("pg_fo_ckpt", true, |r| r);
    let parts_before = read_all_parts(&f.rig.out_dir()).len();
    let out = run_on(&f.rig, PG_FAILOVER_STANDBY);
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success()
            && said.contains("is missing but the checkpoint file holds a position"),
        "the switch to a server without the slot is refused by name:\n{said}"
    );
    assert_eq!(
        read_all_parts(&f.rig.out_dir()).len(),
        parts_before,
        "no part was written"
    );
}

/// Strict known defect (graded by the rig oracle).
#[test]
#[ignore = "live+gate-only: requires the cdc-standby profile — python3 -m dev.pytools.cdc_stand standby (pg-cdc-primary :5437 → pg-cdc-standby :5436)"]
fn a_pg_failover_to_the_standby_without_a_checkpoint_loses_the_rows_written_during_the_switch() {
    let (_pg_cdc_primary, _pg_cdc_standby) = needs::<(PgCdcPrimary, PgCdcStandby)>();
    let f = pg_failover("pg_fo_nockpt", false, |r| {
        r.oracle_known_defect(
            "undelivered rows",
            "known defect: a PostgreSQL CDC failover without `cdc.checkpoint` creates a new slot on the \
             new server with only a warning, so the rows written during the switch are lost \
             (PostgreSQL CDC failover step)",
        )
    });
    let out = run_on(&f.rig, PG_FAILOVER_STANDBY);
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success() && said.contains("creating replication slot"),
        "the run on the standby creates a new slot and warns:\n{said}"
    );
    assert_eq!(
        op_ids(&read_all_parts(&f.rig.out_dir())),
        vec![("insert".into(), 1), ("insert".into(), 2)],
        "ids 3-4, written during the switch, are not captured"
    );
}

/// Strict known defect (PostgreSQL CDC failover step).
#[test]
#[ignore = "live+gate-only: requires the cdc-standby profile — python3 -m dev.pytools.cdc_stand standby (pg-cdc-primary :5437 → pg-cdc-standby :5436)"]
#[should_panic(expected = "rivet did not follow the failover")]
fn pg_cdc_follows_a_failover_to_the_standby() {
    let (_pg_cdc_primary, _pg_cdc_standby) = needs::<(PgCdcPrimary, PgCdcStandby)>();
    let f = pg_failover("pg_fo_follow", true, |r| r);
    let out = run_on(&f.rig, PG_FAILOVER_STANDBY);
    assert!(
        out.status.success(),
        "rivet did not follow the failover to the standby:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        op_ids(&read_all_parts(&f.rig.out_dir())),
        (1..=4)
            .map(|i| ("insert".to_string(), i))
            .collect::<Vec<_>>(),
        "across the failover every change is captured exactly once, none skipped"
    );
}

/// Finding #3: MySQL CDC enriches ENUM/SET labels from information_schema.COLUMNS.
#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_cross_database_enum_enriches_from_the_tables_own_schema() {
    let mysql_cdc = needs::<MysqlCdc>();
    let d = tempfile::tempdir().unwrap();
    let dbname = unique_name("rivet_xdb").to_lowercase();
    let qualified = format!("{dbname}.orders");

    let root_url = mysql_cdc.url().replace("rivet:rivet@", "root:rivet@");
    let mut admin = mysql::Conn::new(mysql::Opts::from_url(&root_url).unwrap()).unwrap();
    admin
        .query_drop(format!("CREATE DATABASE {dbname}"))
        .expect("create cross db");
    struct DbGuard(String, String);
    impl Drop for DbGuard {
        fn drop(&mut self) {
            if let Ok(mut c) = mysql::Conn::new(mysql::Opts::from_url(&self.1).unwrap()) {
                let _ = c.query_drop(format!("DROP DATABASE IF EXISTS {}", self.0));
            }
        }
    }
    let _guard = DbGuard(dbname.clone(), root_url.clone());
    admin
        .query_drop(format!(
            "CREATE TABLE {dbname}.orders \
             (id INT PRIMARY KEY, status ENUM('active','shipped','off'))"
        ))
        .expect("create cross-db table");
    admin
        .query_drop(format!("GRANT SELECT ON {dbname}.* TO 'rivet'@'%'"))
        .expect("grant select");
    admin.query_drop("FLUSH PRIVILEGES").unwrap();

    let out = d.path().join("out");
    let ckpt = d.path().join("cdc.ckpt");
    std::fs::create_dir_all(&out).unwrap();
    let cfg = cdc_config(&d, &qualified, &ckpt, &out);

    run_rivet_ok(&cfg);
    admin
        .query_drop(format!("INSERT INTO {dbname}.orders VALUES (1, 'off')"))
        .expect("insert enum row");
    run_rivet_ok(&cfg);

    assert_eq!(
        parquet_one_string(&out, "status"),
        "off",
        "a cross-database ENUM must enrich to its LABEL from the table's own schema, \
         not the connection's default DATABASE()"
    );
}

/// Closes the CDC/incremental → warehouse LOAD quadrant.
#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_changes_parquet_loads_into_a_warehouse_and_dedups_to_current_state() {
    let (_mysql_cdc, _duckdb) = needs::<(MysqlCdc, DuckDb)>();
    let d = tempfile::tempdir().unwrap();
    let (host_dir, container_dir) = duckdb_shared_workdir(&unique_name("cdc_load"));
    let tbl = unique_name("cdc_load");
    let mut c = conn();
    c.query_drop(format!("DROP TABLE IF EXISTS {tbl}")).unwrap();
    c.query_drop(format!("CREATE TABLE {tbl} (id INT PRIMARY KEY, v INT)"))
        .unwrap();
    let _guard = Table(tbl.clone());
    c.query_drop(format!("INSERT INTO {tbl} VALUES (1,10),(2,20)"))
        .unwrap();

    let ckpt = d.path().join("cdc.ckpt");
    let rig = Rig::mysql_cdc(&tbl)
        .cdc_line("initial: snapshot")
        .export_line("meta_columns: { exported_at: true, row_hash: true }")
        .checkpoint_path(ckpt.clone())
        .dest_path(host_dir.clone());
    let cfg = rig.config_path();
    run_rivet_ok(&cfg);

    c.query_drop(format!("UPDATE {tbl} SET v = 100 WHERE id = 1"))
        .unwrap();
    c.query_drop(format!("INSERT INTO {tbl} VALUES (3,30)"))
        .unwrap();
    run_rivet_ok(&cfg);

    let changes = format!(
        "read_parquet(['{c}/snapshot/*.parquet','{c}/cdc-*.parquet'], union_by_name=true)",
        c = container_dir,
    );

    let desc = duckdb_run_sql_json(&format!("DESCRIBE SELECT * FROM {changes}"));
    let cols = duckdb_parse_describe(&desc);
    let mut got_cols: Vec<String> = cols.keys().cloned().collect();
    got_cols.sort();
    assert_eq!(
        got_cols,
        vec![
            "__op".to_string(),
            "__pos".to_string(),
            "__seq".to_string(),
            "_rivet_row_hash".to_string(),
            "id".to_string(),
            "v".to_string(),
        ],
        "the unioned __changes must carry EXACTLY the 3 CDC meta columns + the \
         both-legs `_rivet_row_hash` + the source data columns; any other column is \
         a leaked snapshot-leg meta_column (fda1653 — breaks the warehouse load, \
         silent under count/sum checks)"
    );

    let sql = format!(
        "SELECT id, v FROM (
           SELECT id, v, ROW_NUMBER() OVER (
             PARTITION BY id ORDER BY (__pos IS NOT NULL) DESC, __seq DESC
           ) AS rn FROM {changes}
         ) WHERE rn = 1 ORDER BY id"
    );
    let res = duckdb_run_sql_json(&sql);
    let got: Vec<(String, String)> = res["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| {
            let a = r.as_array().unwrap();
            (
                a[0].as_str().unwrap().to_string(),
                a[1].as_str().unwrap().to_string(),
            )
        })
        .collect();
    assert_eq!(
        got,
        vec![
            ("1".into(), "100".into()),
            ("2".into(), "20".into()),
            ("3".into(), "30".into()),
        ],
        "CDC __changes must LOAD (both legs into one table) and DEDUP to the source's \
         current state — id=1 updated to 100, id=2 unchanged, id=3 insert-only"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn both_legs_of_an_initial_snapshot_export_claim_one_source_identity() {
    let mysql_cdc = needs::<MysqlCdc>();
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("cdc_ident");
    let mut c = conn();
    c.query_drop(format!("DROP TABLE IF EXISTS {tbl}")).unwrap();
    c.query_drop(format!("CREATE TABLE {tbl} (id INT PRIMARY KEY, v INT)"))
        .unwrap();
    let _guard = Table(tbl.clone());
    c.query_drop(format!("INSERT INTO {tbl} VALUES (1,10),(2,20)"))
        .unwrap();

    let out = d.path().join("out");
    std::fs::create_dir_all(&out).unwrap();
    let ckpt = d.path().join("cdc.ckpt");
    let rig = Rig::mysql_cdc(&tbl)
        .source_url_env("MYSQL_CDC_URL")
        .cdc_line("initial: snapshot")
        .checkpoint_path(ckpt.clone())
        .dest_path(out.clone());
    let out_run = rig.run_args_env(&[], &[("MYSQL_CDC_URL", &mysql_cdc.url())]);
    assert!(
        out_run.status.success(),
        "the snapshot+cdc run must succeed; stderr:\n{}",
        String::from_utf8_lossy(&out_run.stderr)
    );

    let source_of = |p: &std::path::Path| -> (String, Option<String>) {
        let body =
            std::fs::read_to_string(p).unwrap_or_else(|e| panic!("read {}: {e}", p.display()));
        let m: serde_json::Value = serde_json::from_str(&body).unwrap();
        (
            m["source"]["engine"]
                .as_str()
                .unwrap_or_default()
                .to_string(),
            m["source"]["table"].as_str().map(str::to_string),
        )
    };
    let drain = source_of(&out.join("manifest.json"));
    let leg = source_of(&out.join("snapshot").join("manifest.json"));

    assert!(
        !drain.0.is_empty() && !leg.0.is_empty(),
        "fixture is inert — one leg wrote no manifest: drain={drain:?} leg={leg:?}"
    );
    assert_eq!(
        drain, leg,
        "the two legs of ONE export disagree about their source: a load over this prefix sees \
         two identities and refuses to load either"
    );
    assert_eq!(
        leg.1.as_deref(),
        Some(tbl.as_str()),
        "the snapshot leg must record the DECLARED table, not whatever its synthesized export \
         name happens to parse to"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn roast_pg_cdc_destination_placeholders_resolve_like_the_batch_path() {
    let postgres_cdc = needs::<PostgresCdc>();
    use postgres::NoTls;
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("cdc_placeholder");
    let slot = unique_name("rivet_placeholder_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {tbl}; \
         CREATE TABLE {tbl} (id INT PRIMARY KEY, v TEXT);"
    ))
    .unwrap();
    anchor_slot(&mut c, &slot, &[&tbl]);
    struct SlotGuard(String);
    impl Drop for SlotGuard {
        fn drop(&mut self) {
            if let Ok(mut c) = postgres::Client::connect(postgres_cdc_url(), postgres::NoTls) {
                let _ = c.execute(
                    &format!("SELECT pg_drop_replication_slot('{}')", self.0),
                    &[],
                );
            }
        }
    }
    let _slot_guard = SlotGuard(slot.clone());
    c.batch_execute(&format!(
        "INSERT INTO {tbl} (id, v) VALUES (1, 'a'), (2, 'b'), (3, 'c');"
    ))
    .unwrap();

    let base = d.path().join("out");
    std::fs::create_dir_all(&base).unwrap();
    Rig::pg_cdc(&tbl, &slot)
        .dest_path(base.join("{date}"))
        .run_ok();

    let literal = base.join("{date}");
    let resolved = base.join(chrono::Utc::now().format("%Y-%m-%d").to_string());

    let parquet_in = |p: &std::path::Path| -> usize {
        std::fs::read_dir(p)
            .map(|rd| {
                rd.filter_map(|e| e.ok())
                    .filter(|e| e.path().extension().is_some_and(|x| x == "parquet"))
                    .count()
            })
            .unwrap_or(0)
    };
    let at_resolved = parquet_in(&resolved);
    assert!(
        at_resolved > 0,
        "no parquet at the RESOLVED prefix the reader computes ({}) — the \
         template reached `create_destination` unexpanded, so validate, load and \
         gc all look somewhere the drain never wrote",
        resolved.display()
    );
    assert_eq!(
        parquet_in(&literal),
        0,
        "parquet landed under the LITERAL `{{date}}` directory ({}) — the write \
         address and the read address disagree",
        literal.display()
    );
}

/// The binlog-compression guard, live.
#[test]
#[ignore = "live+exclusive: flips a :3306 GLOBAL every new session inherits — set RIVET_TEST_EXCLUSIVE=1"]
fn mysql_cdc_refuses_a_compressed_binlog_instead_of_capturing_nothing() {
    if binlog_compression_needs_the_stand() {
        return;
    }
    let mysql = needs::<Alone<Mysql>>();
    let root_url = MYSQL_URL.replace("rivet:rivet@", "root:rivet@");
    let _meta = RowMetadata::set(&mysql, &root_url, "FULL");
    let mut admin = match mysql::Conn::new(mysql::Opts::from_url(&root_url).unwrap()) {
        Ok(c) => c,
        Err(e) => panic!("cdc-profile MySQL admin connection: {e}"),
    };
    let supported: Option<String> = admin
        .query_first("SELECT @@global.binlog_transaction_compression")
        .ok()
        .flatten();
    if supported.is_none() {
        skip_live("server has no binlog_transaction_compression (pre-8.0.20)");
        return;
    }

    struct CompressionGuard(String);
    impl Drop for CompressionGuard {
        fn drop(&mut self) {
            if let Ok(mut c) = mysql::Conn::new(mysql::Opts::from_url(&self.0).unwrap()) {
                let _ = c.query_drop("SET GLOBAL binlog_transaction_compression = OFF");
            }
        }
    }
    admin
        .query_drop("SET GLOBAL binlog_transaction_compression = ON")
        .expect("set global binlog_transaction_compression");
    let _restore = CompressionGuard(root_url.clone());

    let tbl = unique_name("cdc_compressed");
    let batch_conn =
        || mysql::Conn::new(mysql::Opts::from_url(MYSQL_URL).unwrap()).expect("batch mysql");
    let mut c = batch_conn();
    c.query_drop(format!("DROP TABLE IF EXISTS {tbl}")).unwrap();
    c.query_drop(format!("CREATE TABLE {tbl} (id INT PRIMARY KEY, v INT)"))
        .unwrap();
    struct BatchTable(String);
    impl Drop for BatchTable {
        fn drop(&mut self) {
            if let Ok(mut c) = mysql::Conn::new(mysql::Opts::from_url(MYSQL_URL).unwrap()) {
                let _ = c.query_drop(format!("DROP TABLE IF EXISTS {}", self.0));
            }
        }
    }
    let _guard = BatchTable(tbl.clone());

    let d = tempfile::tempdir().unwrap();
    let out = d.path().join("out");
    let ckpt = d.path().join("cdc.ckpt");
    std::fs::create_dir_all(&out).unwrap();

    let cfg_into = |dest: &std::path::Path| {
        Rig::mysql_cdc(&tbl)
            .source_url(&root_url)
            .checkpoint_path(ckpt.clone())
            .dest_path(dest.to_path_buf())
            .config_in(d.path())
    };
    let cfg = cfg_into(&out);
    let out_text = {
        let o = run_rivet(&["run", "--config", cfg.to_str().unwrap()]);
        assert!(
            !o.status.success(),
            "a compressed binlog must FAIL the run, not capture nothing:\n{}",
            String::from_utf8_lossy(&o.stdout)
        );
        format!(
            "{}{}",
            String::from_utf8_lossy(&o.stdout),
            String::from_utf8_lossy(&o.stderr)
        )
    };
    assert!(
        out_text.contains("binlog_transaction_compression"),
        "the refusal must name the setting so it is actionable:\n{out_text}"
    );

    drop(_restore);
    admin
        .query_drop("SET GLOBAL binlog_transaction_compression = OFF")
        .unwrap();
    let out1 = d.path().join("out1");
    let out2 = d.path().join("out2");
    std::fs::create_dir_all(&out1).unwrap();
    std::fs::create_dir_all(&out2).unwrap();
    run_rivet_ok(&cfg_into(&out1));
    let mut fresh = batch_conn();
    fresh
        .query_drop(format!("INSERT INTO {tbl} VALUES (1, 10), (2, 20)"))
        .unwrap();
    run_rivet_ok(&cfg_into(&out2));
    assert_eq!(
        manifest_rows(&out2),
        2,
        "with compression off the same table must capture both rows"
    );
}

/// True (and a skip is recorded) unless the stand is ours alone.
fn binlog_compression_needs_the_stand() -> bool {
    let shared = std::env::var("RIVET_TEST_EXCLUSIVE").is_err();
    if shared {
        skip_live(
            "flips MySQL's global binlog_transaction_compression, which every session opened \
             meanwhile inherits — run with RIVET_TEST_EXCLUSIVE=1 and --test-threads=1",
        );
    }
    shared
}

/// #200-2: the STREAM-time sibling of the open-time guard above.
#[test]
#[ignore = "live+exclusive: flips a :3306 GLOBAL every new session inherits — set RIVET_TEST_EXCLUSIVE=1"]
fn mysql_cdc_compressed_payload_in_stream_refuses_not_skips() {
    if binlog_compression_needs_the_stand() {
        return;
    }
    let mysql = needs::<Alone<Mysql>>();
    let root_url = MYSQL_URL.replace("rivet:rivet@", "root:rivet@");
    let _meta = RowMetadata::set(&mysql, &root_url, "FULL");
    let mut admin = match mysql::Conn::new(mysql::Opts::from_url(&root_url).unwrap()) {
        Ok(c) => c,
        Err(e) => panic!("cdc-profile MySQL admin connection: {e}"),
    };
    let supported: Option<String> = admin
        .query_first("SELECT @@global.binlog_transaction_compression")
        .ok()
        .flatten();
    if supported.is_none() {
        skip_live("server has no binlog_transaction_compression (pre-8.0.20)");
        return;
    }

    struct CompressionGuard(String);
    impl Drop for CompressionGuard {
        fn drop(&mut self) {
            if let Ok(mut c) = mysql::Conn::new(mysql::Opts::from_url(&self.0).unwrap()) {
                let _ = c.query_drop("SET GLOBAL binlog_transaction_compression = OFF");
            }
        }
    }
    let _restore = CompressionGuard(root_url.clone());
    admin
        .query_drop("SET GLOBAL binlog_transaction_compression = OFF")
        .unwrap();

    let tbl = unique_name("cdc_cmp_stream");
    let mut c = mysql::Conn::new(mysql::Opts::from_url(MYSQL_URL).unwrap()).expect("batch mysql");
    c.query_drop(format!("DROP TABLE IF EXISTS {tbl}")).unwrap();
    c.query_drop(format!("CREATE TABLE {tbl} (id INT PRIMARY KEY, v TEXT)"))
        .unwrap();
    struct BatchTable(String);
    impl Drop for BatchTable {
        fn drop(&mut self) {
            if let Ok(mut c) = mysql::Conn::new(mysql::Opts::from_url(MYSQL_URL).unwrap()) {
                let _ = c.query_drop(format!("DROP TABLE IF EXISTS {}", self.0));
            }
        }
    }
    let _guard = BatchTable(tbl.clone());

    let d = tempfile::tempdir().unwrap();
    let ckpt = d.path().join("cdc.ckpt");
    let cfg_into = |dest: &std::path::Path| {
        Rig::mysql_cdc(&tbl)
            .source_url(&root_url)
            .checkpoint_path(ckpt.clone())
            .dest_path(dest.to_path_buf())
            .config_in(d.path())
    };

    let out1 = d.path().join("out1");
    std::fs::create_dir_all(&out1).unwrap();
    run_rivet_ok(&cfg_into(&out1));

    admin
        .query_drop("SET GLOBAL binlog_transaction_compression = ON")
        .unwrap();
    let mut writer = mysql::Conn::new(mysql::Opts::from_url(MYSQL_URL).unwrap()).expect("writer");
    writer.query_drop("BEGIN").unwrap();
    for i in 1..=50 {
        writer
            .query_drop(format!(
                "INSERT INTO {tbl} VALUES ({i}, REPEAT('rivet-compressible-', 200))"
            ))
            .unwrap();
    }
    writer.query_drop("COMMIT").unwrap();

    admin
        .query_drop("SET GLOBAL binlog_transaction_compression = OFF")
        .unwrap();
    let out2 = d.path().join("out2");
    std::fs::create_dir_all(&out2).unwrap();
    let o = run_rivet(&["run", "--config", cfg_into(&out2).to_str().unwrap()]);
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    );
    assert!(
        !o.status.success(),
        "a compressed transaction in the stream must FAIL the resume, not silently \
         skip it and report success:\n{text}"
    );
    assert!(
        text.contains("Transaction_payload_event")
            && text.contains("binlog_transaction_compression"),
        "the stream-time refusal must name the event + the setting so it is actionable:\n{text}"
    );
    assert!(
        !out2.join("_SUCCESS").exists(),
        "a refused resume must not write _SUCCESS"
    );
}

/// `rivet cdc --output --rollover N`.
#[test]
#[ignore = "live: requires docker compose mysql-cdc (binlog)"]
fn roast_mysql_cdc_cli_rollover_keeps_transactions_whole_and_two_runs_do_not_clobber() {
    let (_mysql, _duckdb) = needs::<(MysqlCdc, DuckDb)>();
    let mut c = conn();
    let tbl = unique_name("rivet_cdc_roll");
    c.query_drop(format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v INT)"
    ))
    .expect("create table");
    let _t = MysqlCdcTable(tbl.clone());

    let d = tempfile::tempdir().unwrap();
    let ckpt = d.path().join("ck");
    let out = d.path().join("out");
    std::fs::create_dir_all(&out).unwrap();
    Rig::mysql_cdc(&tbl)
        .checkpoint_path(ckpt.clone())
        .pin_binlog_here();

    let ckpt_s = ckpt.to_str().unwrap().to_string();
    let out_s = out.to_str().unwrap().to_string();
    let tbl_q = tbl.clone();
    let sid = server_id_for(&tbl).to_string();
    let cdc_run = move || {
        run_rivet_env(
            &[
                "cdc",
                "--source",
                mysql_cdc_url(),
                "--server-id",
                &sid,
                "--table",
                &tbl_q,
                "--checkpoint",
                &ckpt_s,
                "--output",
                &out_s,
                "--rollover",
                "2",
            ],
            &[],
        )
    };

    c.query_drop(format!("INSERT INTO {tbl} VALUES (1,1),(2,2),(3,3)"))
        .expect("tx1");
    let r1 = cdc_run();
    assert!(
        r1.status.success(),
        "cdc run 1 failed:\n{}",
        String::from_utf8_lossy(&r1.stderr)
    );
    let parts_after_1 = files_with_extension(&out, "parquet").len();
    assert_eq!(
        duckdb_total_parquet_rows(&out),
        3,
        "run 1 must capture the whole transaction"
    );
    assert_eq!(
        parts_after_1, 1,
        "a 3-row transaction at --rollover 2 must land as ONE part: the sink rolls at a \
         COMMIT boundary, so splitting it into 2 parts means a crash between them leaves \
         half a transaction durable"
    );

    c.query_drop(format!("INSERT INTO {tbl} VALUES (4,4),(5,5),(6,6)"))
        .expect("tx2");
    let r2 = cdc_run();
    assert!(
        r2.status.success(),
        "cdc run 2 failed:\n{}",
        String::from_utf8_lossy(&r2.stderr)
    );

    let ids = duckdb_dir_parquet_id_set(&out);
    let _ = parts_after_1;
    assert!(
        (4..=6).all(|i| ids.contains(&i)),
        "run 2 captured nothing of its own (ids {ids:?}) — the fixture is inert, so the \
         union below would pass without testing anything"
    );
    assert_eq!(
        ids,
        (1..=6).collect::<std::collections::BTreeSet<i64>>(),
        "both runs' rows must survive in one --output directory; a missing 1..=3 is the \
         clobber class (run 2's first part overwriting run 1's) AFTER the checkpoint \
         advanced past them — gone from the binlog and the destination both"
    );
}

/// `rivet cdc --stream` and `--server-id`.
#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_cdc_cli_stream_with_a_cap_terminates_and_accepts_a_server_id() {
    let mysql_cdc = needs::<MysqlCdc>();
    let mut c = conn();
    let tbl = unique_name("rivet_cdc_stream");
    c.query_drop(format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v INT)"
    ))
    .expect("create table");
    let _t = MysqlCdcTable(tbl.clone());

    let d = tempfile::tempdir().unwrap();
    let ckpt = d.path().join("ck");
    Rig::mysql_cdc(&tbl)
        .checkpoint_path(ckpt.clone())
        .pin_binlog_here();
    c.query_drop(format!("INSERT INTO {tbl} VALUES (1,1),(2,2),(3,3)"))
        .expect("tx1");
    c.query_drop(format!("INSERT INTO {tbl} VALUES (4,4),(5,5),(6,6)"))
        .expect("tx2");

    let out = run_rivet_args_bounded(
        &[
            "cdc",
            "--source",
            &mysql_cdc.url(),
            "--table",
            &tbl,
            "--checkpoint",
            ckpt.to_str().unwrap(),
            "--stream",
            "--max-events",
            "2",
            "--server-id",
            "919191",
        ],
        std::time::Duration::from_secs(60),
    );
    let stdout = out.expect(
        "`--stream --max-events` must TERMINATE on its own — a continuous drain that only \
         stops when the watchdog kills it wedges every scheduler slot it runs in",
    );

    let ids = ndjson_after_ids(&stdout, &tbl);
    assert_eq!(
        ids,
        (1..=3).collect::<std::collections::BTreeSet<i64>>(),
        "a cap of 2 must stop at tx1's boundary: {{1,2}} means it cut the transaction, \
         {{1..=6}} means the cap stopped nothing"
    );
    run_rivet_args_bounded(
        &[
            "cdc",
            "--source",
            &mysql_cdc.url(),
            "--table",
            &tbl,
            "--checkpoint",
            ckpt.to_str().unwrap(),
            "--server-id",
            "919191",
        ],
        std::time::Duration::from_secs(60),
    )
    .expect("the follow-up bounded run terminates");

    let ckpt2 = d.path().join("ck2");
    Rig::mysql_cdc(&tbl)
        .checkpoint_path(ckpt2.clone())
        .pin_binlog_here();
    let never = run_rivet_args_bounded(
        &[
            "cdc",
            "--source",
            &mysql_cdc.url(),
            "--table",
            &tbl,
            "--checkpoint",
            ckpt2.to_str().unwrap(),
            "--stream",
            "--server-id",
            "919192",
        ],
        std::time::Duration::from_secs(15),
    );
    assert!(
        never.is_none(),
        "`--stream` with no cap must keep running until it is stopped — it terminated on \
         its own, which is the BOUNDED behaviour and means the flag never reached \
         `until_current` (dispatch.rs: `until_current: !stream`)"
    );
}

/// The PostgreSQL `--output` leg of the capped-run cell below.
#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_cdc_cli_a_capped_run_leaves_its_remainder_to_the_next_run() {
    let postgres_cdc = needs::<PostgresCdc>();
    use postgres::NoTls;
    let tbl = unique_name("rivet_cdc_pgdefer");
    let slot = unique_name("rivet_defer_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v INT)"
    ))
    .unwrap();
    let _tbl = PgTable::adopt_on(&postgres_cdc.url(), tbl.clone());
    let out = tempfile::tempdir().unwrap();
    let dir = out.path().to_str().unwrap().to_string();
    let run = |cap: &[&str]| {
        let url = postgres_cdc.url();
        let mut args = vec!["cdc", "--source", &url, "--slot", &slot];
        args.extend(["--table", &tbl, "--output", &dir]);
        args.extend(cap);
        run_rivet_args_bounded(&args, std::time::Duration::from_secs(60))
            .expect("a bounded `rivet cdc` run terminates");
    };
    run(&[]);
    c.batch_execute(&format!("INSERT INTO {tbl} VALUES (1,1),(2,2),(3,3)"))
        .unwrap();
    c.batch_execute(&format!("INSERT INTO {tbl} VALUES (4,4),(5,5),(6,6)"))
        .unwrap();
    run(&["--max-events", "2"]);
    let ids: std::collections::BTreeSet<i64> =
        read_cdc_changes(out.path()).iter().map(|c| c.id).collect();
    assert_eq!(ids, (1..=3).collect(), "the cap stops at tx1's commit");
    run(&[]);
}

/// A `--max-events` run that stops at its cap owes the rest to the stream's next run.
#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_cdc_cli_a_capped_run_leaves_its_remainder_to_the_next_run() {
    let mysql_cdc = needs::<MysqlCdc>();
    let mut c = conn();
    let tbl = unique_name("rivet_cdc_defer");
    c.query_drop(format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v INT)"
    ))
    .expect("create table");
    let _t = MysqlCdcTable(tbl.clone());
    let d = tempfile::tempdir().unwrap();
    let ckpt = d.path().join("ck").to_str().unwrap().to_string();
    let run = |cap: &[&str]| {
        let url = mysql_cdc.url();
        let mut args = vec!["cdc", "--source", &url, "--table", &tbl];
        args.extend(["--checkpoint", &ckpt]);
        args.extend(cap);
        run_rivet_args_bounded(&args, std::time::Duration::from_secs(60))
            .expect("a bounded `rivet cdc` run terminates")
    };
    run(&[]);
    c.query_drop(format!("INSERT INTO {tbl} VALUES (1,1),(2,2),(3,3)"))
        .expect("tx1");
    c.query_drop(format!("INSERT INTO {tbl} VALUES (4,4),(5,5),(6,6)"))
        .expect("tx2");
    let capped = ndjson_after_ids(&run(&["--max-events", "2"]), &tbl);
    assert_eq!(capped, (1..=3).collect(), "the cap stops at tx1's commit");
    let rest = ndjson_after_ids(&run(&[]), &tbl);
    assert_eq!(rest, (4..=6).collect(), "the next run delivers tx2");
}

/// A PARTIAL_JSON binlog must be REFUSED, not silently skipped.
#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_cdc_refuses_a_partial_json_binlog_instead_of_dropping_the_update() {
    let mysql_cdc = needs::<MysqlCdc>();
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("cdc_pj");
    let root_url = mysql_cdc.url().replace("rivet:rivet@", "root:rivet@");
    let mut writer = mysql::Conn::new(mysql::Opts::from_url(&root_url).unwrap()).unwrap();
    use mysql::prelude::Queryable as _;
    writer
        .query_drop("SET SESSION binlog_row_value_options = 'PARTIAL_JSON'")
        .expect("set partial json on this session only");

    writer
        .query_drop(format!("DROP TABLE IF EXISTS {tbl}"))
        .unwrap();
    writer
        .query_drop(format!("CREATE TABLE {tbl} (id INT PRIMARY KEY, doc JSON)"))
        .unwrap();
    let _guard = Table(tbl.clone());
    writer
        .query_drop(format!(
            "INSERT INTO {tbl} VALUES (1, JSON_OBJECT('a', 1, 'pad', REPEAT('x', 400)))"
        ))
        .unwrap();

    let ck = d.path().join("pj.ckpt");
    let rig = || {
        Rig::mysql_cdc(&tbl)
            .checkpoint_path(ck.clone())
            .dest_path(d.path().join("out"))
    };
    rig().run_ok();

    writer
        .query_drop(format!(
            "UPDATE {tbl} SET doc = JSON_SET(doc, '$.a', 2) WHERE id = 1"
        ))
        .unwrap();

    let msg = rig().run_expect_fail();
    assert!(
        msg.contains("partial-JSON"),
        "the run must REFUSE and name the shape it met. Silently skipping the diff \
         loses the update while the checkpoint advances past it — a subset loss no \
         count check can see. Got: {msg}"
    );
    assert!(
        msg.contains("binlog_row_value_options"),
        "the message must name the SETTING to change — it is the only remediation an \
         operator gets: {msg}"
    );
    assert!(
        msg.contains("re-read"),
        "the message must say the un-acked span is re-read; an operator who believes \
         the data is already gone has no reason to fix the source and re-run: {msg}"
    );

    let other = unique_name("cdc_pj_other");
    writer
        .query_drop(format!("DROP TABLE IF EXISTS {other}"))
        .unwrap();
    writer
        .query_drop(format!("CREATE TABLE {other} (id INT PRIMARY KEY, v INT)"))
        .unwrap();
    let _other_guard = Table(other.clone());
    let other_ck = d.path().join("other.ckpt");
    let other_rig = || {
        Rig::mysql_cdc(&other)
            .checkpoint_path(other_ck.clone())
            .dest_path(d.path().join("out_other"))
    };
    other_rig().run_ok();

    writer
        .query_drop(format!(
            "UPDATE {tbl} SET doc = JSON_SET(doc, '$.a', 3) WHERE id = 1"
        ))
        .unwrap();
    writer
        .query_drop(format!("INSERT INTO {other} VALUES (7, 70)"))
        .unwrap();

    let rows: usize = other_rig()
        .run_and_read()
        .iter()
        .map(|b| b.num_rows())
        .sum();
    assert_eq!(
        rows, 1,
        "an export that does NOT capture the partial-JSON table must complete and \
         capture its own change — the undecodable event belongs to another table, \
         and the routing filter would have dropped it anyway"
    );
}

/// Sets a global MySQL variable on the server at `root_url` and restores the prior value on drop.
pub(crate) struct RowMetadata(String, String, String);

impl RowMetadata {
    /// `binlog_row_metadata` of the batch server the cell holds alone.
    pub(crate) fn set(alone: &Sole<Mysql>, root_url: &str, to: &str) -> Self {
        Self::set_variable(alone, root_url, "binlog_row_metadata", to)
    }

    /// The global `name` of the batch server the cell holds alone.
    pub(crate) fn set_variable(_alone: &Sole<Mysql>, root_url: &str, name: &str, to: &str) -> Self {
        let mut c = mysql::Conn::new(mysql::Opts::from_url(root_url).unwrap()).expect("root conn");
        let was: String = c
            .query_first(format!("SELECT @@GLOBAL.{name}"))
            .expect("read the variable")
            .expect("a value");
        c.query_drop(format!("SET GLOBAL {name}={to}"))
            .expect("SET GLOBAL");
        Self(root_url.to_string(), name.to_string(), was)
    }
}

impl Drop for RowMetadata {
    fn drop(&mut self) {
        if let Ok(mut c) = mysql::Conn::new(mysql::Opts::from_url(&self.0).unwrap()) {
            let _ = c.query_drop(format!("SET GLOBAL {}={}", self.1, self.2));
        }
    }
}

/// A table on the isolated :3306 server, dropped on scope exit.
pub(crate) struct BatchServerTable(pub(crate) String, pub(crate) String);

impl Drop for BatchServerTable {
    fn drop(&mut self) {
        if let Ok(mut c) = mysql::Conn::new(mysql::Opts::from_url(&self.0).unwrap()) {
            let _ = c.query_drop(format!("DROP TABLE IF EXISTS {}", self.1));
        }
    }
}

/// A `(id, a, b)` table on :3306 as root, for the row-metadata refusals.
pub(crate) fn row_metadata_fixture(prefix: &str) -> (String, mysql::PooledConn, BatchServerTable) {
    let root_url = MYSQL_URL.replace("rivet:rivet@", "root:rivet@");
    let table = unique_name(prefix).to_lowercase();
    let mut c = mysql::Pool::new(root_url.as_str())
        .and_then(|p| p.get_conn())
        .expect("root conn on :3306");
    c.query_drop(format!("DROP TABLE IF EXISTS {table}"))
        .unwrap();
    c.query_drop(format!(
        "CREATE TABLE {table}(id INT PRIMARY KEY, a VARCHAR(9), b VARCHAR(9))"
    ))
    .unwrap();
    let guard = BatchServerTable(root_url.clone(), table.clone());
    (root_url, c, guard)
}

/// No run may leave a part, a delivered row, or a successful ledger row behind.
fn assert_nothing_delivered(rig: &Rig) {
    assert!(
        files_with_extension(&rig.out_dir(), "parquet").is_empty(),
        "a refused run must write no part"
    );
    let runs = StateDb::next_to_config(&rig.config_path()).export_runs();
    assert!(
        !runs.is_empty()
            && runs
                .iter()
                .all(|(_, status, _, rows)| status == "failed" && *rows == 0),
        "the ledger must record the run as failed with no rows: {runs:?}"
    );
}

/// docs/reference/compatibility.md: a `mode: cdc` run sends no session-level `SET` either.
#[test]
#[ignore = "live: requires docker compose --profile pool up -d pgbouncer (transaction mode, pool_size=1)"]
fn a_cdc_run_refused_through_a_transaction_pooler_leaves_its_session_as_it_was_postgres() {
    let alone = pgbouncer_alone();
    let engine = SqlEngine::Pg;
    let (table, _guard) = engine.range_table("guar_pool_cdc");
    let slot = unique_name("guar_pool_slot");
    let _slot = Slot::on(&alone.postgres().url(), slot.clone());
    let before = pooled_session_without_set_formats(&alone);
    let rig = Rig::pg_cdc(&table, &slot).source_url(&alone.url());
    for cycle in 1..=2 {
        let out = rig.run();
        assert!(
            !out.status.success(),
            "cycle {cycle}: the server behind the pooler runs wal_level = replica"
        );
        assert_refused(&out, Refused::by_code("RIVET_SOURCE_CDC_PREREQUISITE", 1));
        assert_eq!(
            pooled_session(&alone),
            before,
            "cycle {cycle}: the refused CDC run changed the session of the pooled connection"
        );
    }
    let slots: i64 = pg_connect()
        .query_one(
            "SELECT count(*) FROM pg_replication_slots WHERE slot_name = $1",
            &[&slot],
        )
        .unwrap()
        .get(0);
    assert_eq!(slots, 0, "a refused capture creates no slot");
}

/// `binlog_row_metadata = MINIMAL` at open is refused before the first run pins an anchor.
#[test]
#[ignore = "live: requires docker compose up -d mysql (:3306, log_bin=ON)"]
fn mysql_cdc_refuses_minimal_row_metadata_at_open() {
    let mysql = needs::<Alone<Mysql>>();
    let (root_url, mut c, t) = row_metadata_fixture("rivet_cdc_min");
    let _meta = RowMetadata::set(&mysql, &root_url, "MINIMAL");
    let d = tempfile::tempdir().unwrap();
    let ckpt = d.path().join("cdc.ckpt");
    let rig = Rig::mysql_cdc(&t.1)
        .source_url(&root_url)
        .checkpoint_path(ckpt.clone());
    c.query_drop(format!("INSERT INTO {} VALUES (1,'AAA','BBB')", t.1))
        .unwrap();

    let out = rig.run();
    let said = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(!out.status.success(), "MINIMAL must fail the run:\n{said}");
    assert!(said.contains("[RIVET_SOURCE_CDC_PREREQUISITE]"), "{said}");
    assert!(
        said.contains("the server has binlog_row_metadata = MINIMAL"),
        "the refusal names the setting and its value: {said}"
    );
    assert!(
        said.contains("`SET PERSIST binlog_row_metadata = FULL;`"),
        "the refusal names the SQL fix: {said}"
    );
    assert!(
        said.contains(REBASELINE_REMEDY),
        "the recovery is anchor first, then snapshot: {said}"
    );
    assert!(
        !ckpt.exists(),
        "a refused first run must not pin an anchor inside a MINIMAL span"
    );
    assert_eq!(
        duckdb_total_parquet_rows(&rig.out_dir()),
        0,
        "no row delivered"
    );
    assert_nothing_delivered(&rig);

    let doc = run_rivet(&[
        "doctor",
        "--config",
        rig.config_path().to_str().unwrap(),
        "--json",
    ]);
    let report: serde_json::Value =
        serde_json::from_slice(&doc.stdout).expect("doctor --json output");
    let check = report["checks"]
        .as_array()
        .expect("checks array")
        .iter()
        .find(|c| c["name"] == "CDC binlog server config")
        .unwrap_or_else(|| panic!("doctor ran no CDC binlog server config check: {report}"))
        .clone();
    assert_eq!(check["ok"], false, "doctor must fail MINIMAL: {check}");
    assert!(
        check.to_string().contains("binlog_row_metadata"),
        "doctor names the setting: {check}"
    );
}

/// Under `initial: snapshot` the MINIMAL refusal comes before the anchor and the snapshot leg write anything.
#[test]
#[ignore = "live: requires docker compose up -d mysql (:3306, log_bin=ON)"]
fn mysql_cdc_initial_snapshot_is_refused_before_any_write() {
    let mysql = needs::<Alone<Mysql>>();
    let (root_url, mut c, t) = row_metadata_fixture("rivet_cdc_minsnap");
    let _meta = RowMetadata::set(&mysql, &root_url, "MINIMAL");
    c.query_drop(format!("INSERT INTO {} VALUES (1,'AAA','BBB')", t.1))
        .unwrap();
    let d = tempfile::tempdir().unwrap();
    let (ckpt, out) = (d.path().join("cdc.ckpt"), d.path().join("out"));
    let err = Rig::mysql_cdc(&t.1)
        .source_url(&root_url)
        .cdc("initial: snapshot")
        .checkpoint_path(ckpt.clone())
        .dest_path(out.clone())
        .run_expect_fail();
    assert!(err.contains("[RIVET_SOURCE_CDC_PREREQUISITE]"), "{err}");
    assert_refused_before_any_write(&out, &ckpt);
}

/// A PostgreSQL routing refusal.
#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_cdc_initial_snapshot_is_refused_before_any_write() {
    let _postgres_cdc = needs::<PostgresCdc>();
    let cdc_db = CdcDb::new("cdc_refsnap");
    let slot = unique_name("rivet_refsnap_slot");
    let _slot = Slot::new(slot.clone());
    let name = unique_name("rivet_cdc_refsnap").to_lowercase();
    let mut c = cdc_db.connect();
    c.batch_execute(&format!(
        "CREATE TABLE {name}_base (id BIGINT PRIMARY KEY, v INT); \
         INSERT INTO {name}_base VALUES (1,10),(2,20); \
         CREATE VIEW {name} AS SELECT id, v FROM {name}_base"
    ))
    .unwrap();
    let d = tempfile::tempdir().unwrap();
    let (ckpt, out) = (d.path().join("cdc.ckpt"), d.path().join("out"));
    let err = Rig::pg_cdc(&name, &slot)
        .source_url(cdc_db.url())
        .cdc("initial: snapshot")
        .checkpoint_path(ckpt.clone())
        .dest_path(out.clone())
        .run_expect_fail();
    assert!(err.contains("is a VIEW"), "{err}");
    assert_refused_before_any_write(&out, &ckpt);
    let slot_exists: bool = c
        .query_one(
            "SELECT EXISTS(SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)",
            &[&slot],
        )
        .unwrap()
        .get(0);
    assert!(!slot_exists, "a refused run must create no slot");
}

/// ...and under the FULL the stack pins, a reorder across the resume boundary maps BY NAME.
#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_cdc_full_row_metadata_maps_a_reorder_by_name_and_stays_quiet() {
    let (_mysql_cdc, _duckdb) = needs::<(MysqlCdc, DuckDb)>();
    let table = unique_name("rivet_cdc_full");
    let mut c = conn();
    c.query_drop(format!("DROP TABLE IF EXISTS {table}"))
        .unwrap();
    c.query_drop(format!(
        "CREATE TABLE {table}(id INT PRIMARY KEY, a VARCHAR(9), b VARCHAR(9))"
    ))
    .unwrap();
    let _t = Table(table.clone());

    let d = tempfile::tempdir().unwrap();
    let ckpt = d.path().join("cdc.ckpt");
    let rig = Rig::mysql_cdc(&table).checkpoint_path(ckpt.clone());
    rig.pin_binlog_here();

    c.query_drop(format!("INSERT INTO {table} VALUES (1,'AAA','BBB')"))
        .unwrap();
    c.query_drop(format!(
        "ALTER TABLE {table} MODIFY COLUMN b VARCHAR(9) AFTER id"
    ))
    .unwrap();

    let out = rig.out_dir();
    let said = rig.run_ok_capture();
    assert_eq!(
        duckdb_dir_parquet_distinct_strings(&out, "a"),
        ["AAA".to_string()].into_iter().collect(),
    );
    assert_eq!(
        duckdb_dir_parquet_distinct_strings(&out, "b"),
        ["BBB".to_string()].into_iter().collect()
    );
    assert!(!said.contains("binlog_row_metadata"), "{said}");
}

/// PostgreSQL crash between the checkpoint write and the slot ack.
#[test]
#[ignore = "live: requires docker compose stand"]
fn roast_pg_cdc_crash_between_checkpoint_and_ack_re_reads_and_releases_the_slot() {
    let (postgres_cdc, _duckdb) = needs::<(PostgresCdc, DuckDb)>();
    use postgres::NoTls;
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("rivet_cdc_pgckpt");
    let slot = unique_name("rivet_ckpt_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v INT)"
    ))
    .unwrap();
    let _tbl = PgTable::adopt_on(&postgres_cdc.url(), tbl.clone());
    anchor_slot(&mut c, &slot, &[&tbl]);
    for g in 0..12 {
        c.execute(&format!("INSERT INTO {tbl} VALUES ({g}, {g})"), &[])
            .unwrap();
    }

    let ckpt = d.path().join("cdc.ckpt");
    let out = d.path().join("out");
    std::fs::create_dir_all(&out).unwrap();
    let rig = Rig::pg_cdc(&tbl, &slot)
        .cdc("rollover: 3")
        .checkpoint_path(ckpt.clone())
        .dest_path(out.clone());
    let crashed = rig.run_args_env(
        &[],
        &[("RIVET_TEST_PANIC_AT", "cdc_after_checkpoint_before_ack")],
    );
    assert!(
        !crashed.status.success(),
        "the injected crash must fail run 1 — a fault that did not fire leaves this \
         test asserting an ordinary two-run export"
    );

    let confirmed = |c: &mut postgres::Client| -> String {
        c.query_one(
            "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1",
            &[&slot],
        )
        .map(|r| r.get(0))
        .expect("the slot must exist after the crashed run")
    };
    let after_crash = confirmed(&mut c);

    let out2 = d.path().join("out2");
    std::fs::create_dir_all(&out2).unwrap();
    let rig2 = Rig::pg_cdc(&tbl, &slot)
        .checkpoint_path(ckpt.clone())
        .dest_path(out2.clone());
    run_rivet_ok(&rig2.config_path());

    let mut got: std::collections::BTreeSet<i64> =
        duckdb_dir_parquet_i64(&out, "id").into_iter().collect();
    got.extend(duckdb_dir_parquet_i64(&out2, "id"));
    let want: std::collections::BTreeSet<i64> = (0..12).collect();
    assert_eq!(
        got, want,
        "every row must survive a crash between the checkpoint write and the slot \
         ack. A missing id means resume trusted the checkpoint FILE over the slot \
         and started past changes the slot had never released."
    );
    let after_resume = confirmed(&mut c);
    let advanced: i64 = c
        .query_one(
            &format!(
                "SELECT pg_wal_lsn_diff('{after_resume}'::pg_lsn, '{after_crash}'::pg_lsn)::bigint"
            ),
            &[],
        )
        .map(|r| r.get(0))
        .expect("compare the two anchor positions");

    assert!(
        advanced > 0,
        "the resume must ADVANCE the slot past what it re-read: confirmed_flush_lsn \
         went {after_crash} -> {after_resume} ({advanced} B). Standing still means \
         the WAL the crash pinned is pinned for good, and an operator who \
         crash-loops fills the disk"
    );
    assert!(
        !duckdb_dir_parquet_i64(&out2, "id").is_empty(),
        "the resume leg delivered NOTHING: the un-acked span was not re-read, so this \
         cell proves nothing about the boundary it exists for"
    );
}

/// A slot nobody is draining pins WAL forever, and `run` used to say nothing.
#[test]
#[ignore = "live: requires docker compose stand"]
fn roast_pg_cdc_run_warns_about_an_abandoned_slot_pinning_wal() {
    let (postgres_cdc, _duckdb) = needs::<(PostgresCdc, DuckDb)>();
    use postgres::NoTls;
    let tbl = unique_name("rivet_cdc_slotwarn");
    let slot = unique_name("rivet_warn_slot").to_lowercase();
    let _slot = Slot::new(slot.clone());
    let orphan = unique_name("rivet_orphan_slot").to_lowercase();
    let _orphan_guard = Slot::new(orphan.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id BIGINT PRIMARY KEY)"
    ))
    .unwrap();
    let _tbl = PgTable::adopt_on(&postgres_cdc.url(), tbl.clone());
    for s in [&slot, &orphan] {
        anchor_slot(&mut c, s, &[&tbl]);
    }
    c.execute(&format!("INSERT INTO {tbl} VALUES (1)"), &[])
        .unwrap();

    let rig = Rig::pg_cdc(&tbl, &slot);
    let quiet = rig.run_ok_capture();
    assert_eq!(
        duckdb_dir_parquet_i64(&rig.out_dir(), "id"),
        vec![1],
        "the run must still CAPTURE while it warns — a warning path that broke the \
         export would be worse than the silence it replaced"
    );
    assert!(
        !quiet.to_lowercase().contains("pinning"),
        "a healthy instance must stay silent, or the message is noise on every \
         scheduler cycle and stops being read. Got:\n{quiet}"
    );

    let loud = Rig::pg_cdc(&tbl, &slot).run_with_env("RIVET_TEST_SLOT_WAL_BAR", "1");
    let said = format!(
        "{}{}",
        String::from_utf8_lossy(&loud.stdout),
        String::from_utf8_lossy(&loud.stderr)
    );
    assert!(
        loud.status.success(),
        "a retention WARNING must never fail the run — the export is the thing that \
         drains the slot, so refusing here would make the problem permanent:\n{said}"
    );
    assert!(
        said.contains(&orphan),
        "the run must name the ABANDONED slot — it is the one nothing is draining, \
         and an operator cannot drop what they were not told about. Got:\n{said}"
    );
    assert!(
        said.contains("pg_drop_replication_slot"),
        "and hand over the command, not just the diagnosis. Got:\n{said}"
    );
    assert!(
        said.contains(&slot) && said.contains("This run will drain it"),
        "our OWN slot gets the other message — saying it will be drained, so nobody \
         drops a slot that was about to recover. Got:\n{said}"
    );
}

/// A stream over `truncated` and `kept` that a TRUNCATE ends after it delivered what it had read.
fn pg_rig_refused_at_a_truncate(slot: &str, truncated: &str, kept: &str) -> Rig {
    Rig::pg_cdc(truncated, slot)
        .a_failed_run_may_leave(
            &[
                Leftover::OrphanPart,
                Leftover::FileLog,
                Leftover::CdcFlush,
                Leftover::CdcCheckpoint,
            ],
            "the stream delivers the rows it read before the TRUNCATE it refuses",
        )
        .tables(&[truncated, kept])
}

/// The TRUNCATE refusal must not throw away what it has already read.
#[test]
#[ignore = "live: requires docker compose stand"]
fn roast_pg_cdc_truncate_refusal_delivers_the_rows_it_already_read() {
    let (postgres_cdc, _duckdb) = needs::<(PostgresCdc, DuckDb)>();
    use postgres::NoTls;
    let ta = unique_name("rivet_cdc_trka").to_lowercase();
    let tb = unique_name("rivet_cdc_trkb").to_lowercase();
    let slot = unique_name("rivet_trk_slot").to_lowercase();
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {ta}; DROP TABLE IF EXISTS {tb}; \
         CREATE TABLE {ta}(id int PRIMARY KEY, v text); \
         CREATE TABLE {tb}(id int PRIMARY KEY, v text)"
    ))
    .unwrap();
    let _ta = PgTable::adopt_on(&postgres_cdc.url(), ta.clone());
    let _tb = PgTable::adopt_on(&postgres_cdc.url(), tb.clone());
    anchor_slot(&mut c, &slot, &[&ta, &tb]);

    c.execute(
        &format!("INSERT INTO {tb} VALUES (1,'B_MUST_SURVIVE')"),
        &[],
    )
    .unwrap();
    c.execute(&format!("INSERT INTO {ta} VALUES (1,'a1')"), &[])
        .unwrap();
    c.execute(&format!("TRUNCATE {ta}"), &[]).unwrap();

    let rig = pg_rig_refused_at_a_truncate(&slot, &format!("public.{ta}"), &format!("public.{tb}"));
    let said = rig.run_expect_fail();
    assert!(
        said.to_lowercase().contains("truncate"),
        "the run must still REFUSE — deferring the bail must not turn it into a \
         silent success. Got:\n{said}"
    );

    let got: std::collections::BTreeSet<String> =
        duckdb_dir_parquet_distinct_strings(&rig.out_dir().join(format!("public.{tb}")), "v");
    assert!(
        got.contains("B_MUST_SURVIVE"),
        "the bystander's insert committed BEFORE the truncate and must be delivered \
         — the remedy advances the slot past this point, so anything not delivered \
         here is lost for good. Got: {got:?}"
    );

    let remaining: Vec<String> = slot_lines(&mut c, &slot)
        .into_iter()
        .map(|(_, line)| line)
        .filter(|d| !d.starts_with("BEGIN") && !d.starts_with("COMMIT"))
        .filter(|d| d.contains(&ta) || d.contains(&tb))
        .collect();
    assert_eq!(
        remaining.len(),
        1,
        "the slot must hold ONLY the truncate — anything else of OURS still in it is \
         what `pg_replication_slot_advance` would destroy. Got: {remaining:?}"
    );
    assert!(
        remaining[0].contains("TRUNCATE"),
        "and that one thing is the truncate itself: {remaining:?}"
    );
}

/// A backlog written under MINIMAL is refused at its rows event once the server is FULL again.
#[test]
#[ignore = "live: requires docker compose up -d mysql (:3306, log_bin=ON)"]
fn mysql_cdc_refuses_a_minimal_backlog_after_the_server_is_switched_to_full() {
    let (mysql, _duckdb) = needs::<(Alone<Mysql>, DuckDb)>();
    let (root_url, mut c, t) = row_metadata_fixture("rivet_cdc_wire");
    let table = t.1.clone();
    let _meta = RowMetadata::set(&mysql, &root_url, "FULL");
    let d = tempfile::tempdir().unwrap();
    let ckpt = d.path().join("cdc.ckpt");
    let rig = Rig::mysql_cdc(&table)
        .source_url(&root_url)
        .checkpoint_path(ckpt.clone());
    rig.pin_binlog_here();
    let anchored = std::fs::read_to_string(&ckpt).unwrap();
    let file = serde_json::from_str::<serde_json::Value>(&anchored).unwrap()["file"]
        .as_str()
        .unwrap()
        .to_string();

    c.query_drop("SET GLOBAL binlog_row_metadata=MINIMAL")
        .unwrap();
    c.query_drop(format!("INSERT INTO {table} VALUES (1,'AAA','BBB')"))
        .unwrap();
    c.query_drop("SET GLOBAL binlog_row_metadata=FULL").unwrap();
    c.query_drop(format!(
        "ALTER TABLE {table} MODIFY COLUMN b VARCHAR(9) AFTER id"
    ))
    .unwrap();
    c.query_drop(format!("INSERT INTO {table} VALUES (2,'CCC','DDD')"))
        .unwrap();
    let now: String = c
        .query_first("SELECT @@GLOBAL.binlog_row_metadata")
        .unwrap()
        .unwrap();
    assert_eq!(now, "FULL", "the server must LOOK healthy at open");

    let out = rig.run();
    let said = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        !out.status.success(),
        "a nameless backlog must fail the run:\n{said}"
    );
    assert!(said.contains("[RIVET_SOURCE_CDC_UNDECODABLE]"), "{said}");
    assert!(
        said.contains(&format!(
            "`rivet`.`{table}`: the rows event ending at binlog position {file}:"
        )),
        "the refusal names the table and the binlog position: {said}"
    );
    assert!(said.contains("binlog_row_metadata = MINIMAL"), "{said}");
    assert!(
        said.contains("`SET PERSIST binlog_row_metadata = FULL;`"),
        "{said}"
    );
    assert_eq!(
        std::fs::read_to_string(&ckpt).unwrap(),
        anchored,
        "the checkpoint must not advance past a refused event"
    );
    assert_eq!(
        duckdb_total_parquet_rows(&rig.out_dir()),
        0,
        "no row delivered"
    );
    assert_nothing_delivered(&rig);
}

/// A folded-twin refusal must name BOTH relations — resolution-first.
#[test]
#[ignore = "live: requires docker compose stand"]
fn roast_pg_cdc_folded_twin_refusal_names_both_relations() {
    let _postgres_cdc = needs::<PostgresCdc>();
    let cdc_db = CdcDb::new("cdc_twin");
    let slot = unique_name("rivet_twin_slot").to_lowercase();
    let _slot = Slot::new(slot.clone());
    let mut c = cdc_db.connect();
    c.batch_execute(
        "CREATE TABLE \"MixedCase\" (id int, v text); \
         CREATE TABLE mixedcase (id int, other_col text, extra text)",
    )
    .unwrap();
    anchor_slot(&mut c, &slot, &["\"MixedCase\"", "mixedcase"]);

    let rig = Rig::pg_cdc("MixedCase", &slot).source_url(cdc_db.url());
    let said = rig.run_expect_fail();
    assert!(
        said.contains("public.mixedcase") && said.contains("public.MixedCase"),
        "the refusal must name BOTH relations — the folded one the probe resolves AND \
         the byte-exact one the router would capture. An operator shown only one \
         cannot know the collision exists. Got:\n{said}"
    );
    assert!(
        !said.contains("wal_level=logical and a role"),
        "a config problem must not wear the permissions hint. Got:\n{said}"
    );
}

/// A second database `db` on the CDC server, readable by `rivet`.
struct OtherDb(String);

impl OtherDb {
    fn with(db: &str, table: &str, ids: &[i64]) -> Self {
        let root = mysql::Pool::new("mysql://root:rivet@127.0.0.1:3307/rivet").expect("root pool");
        let mut rc = root.get_conn().expect("root conn");
        rc.query_drop(format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
        rc.query_drop(format!("CREATE DATABASE {db}")).unwrap();
        rc.query_drop(format!(
            "CREATE TABLE {db}.{table}(id INT PRIMARY KEY, v VARCHAR(20))"
        ))
        .unwrap();
        for id in ids {
            rc.query_drop(format!("INSERT INTO {db}.{table} VALUES ({id}, 'foreign')"))
                .unwrap();
        }
        rc.query_drop(format!("GRANT SELECT ON {db}.* TO 'rivet'@'%'"))
            .unwrap();
        rc.query_drop("FLUSH PRIVILEGES").unwrap();
        OtherDb(db.to_string())
    }

    fn insert(&self, table: &str, id: i64) {
        let root = mysql::Pool::new("mysql://root:rivet@127.0.0.1:3307/rivet").expect("root pool");
        root.get_conn()
            .unwrap()
            .query_drop(format!(
                "INSERT INTO {}.{table} VALUES ({id}, 'foreign')",
                self.0
            ))
            .unwrap();
    }
}

impl Drop for OtherDb {
    fn drop(&mut self) {
        if let Ok(p) = mysql::Pool::new("mysql://root:rivet@127.0.0.1:3307/rivet")
            && let Ok(mut rc) = p.get_conn()
        {
            let _ = rc.query_drop(format!("DROP DATABASE IF EXISTS {}", self.0));
        }
    }
}

/// Every `id` in every Parquet part under `dir`, recursively, sorted.
fn ids_read_all(dir: &std::path::Path) -> Vec<i64> {
    use arrow::array::{Array, Int64Array};
    let mut ids = Vec::new();
    for f in crate::common::files_under(dir) {
        if f.extension().is_none_or(|x| x != "parquet") {
            continue;
        }
        let file = std::fs::File::open(&f).unwrap();
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
            .unwrap()
            .build()
            .unwrap();
        for b in reader {
            let b = b.unwrap();
            let col = b.column_by_name("id").expect("an id column");
            let col = arrow::compute::cast(col, &arrow::datatypes::DataType::Int64).unwrap();
            let col = col.as_any().downcast_ref::<Int64Array>().unwrap();
            ids.extend((0..col.len()).map(|i| col.value(i)));
        }
    }
    ids.sort_unstable();
    ids
}

/// #675: a bare name means the connection's own database when that database holds it.
#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_cdc_a_bare_name_captures_its_own_database_beside_a_same_named_table() {
    let _mysql_cdc = needs::<InTurn<MysqlCdc>>();
    let table = unique_name("rivet_cdc_amb").to_lowercase();
    let mut c = conn();
    c.query_drop(format!("DROP TABLE IF EXISTS {table}"))
        .unwrap();
    c.query_drop(format!(
        "CREATE TABLE {table}(id INT PRIMARY KEY, v VARCHAR(20))"
    ))
    .unwrap();
    let _t = Table(table.clone());
    for id in [1, 2] {
        c.query_drop(format!("INSERT INTO {table} VALUES ({id}, 'own')"))
            .unwrap();
    }
    let other = OtherDb::with(&format!("amb_{}", std::process::id()), &table, &[101, 102]);

    let d = tempfile::tempdir().unwrap();
    let rig = Rig::mysql_cdc(&table)
        .checkpoint_path(d.path().join("cdc.ckpt"))
        .cdc_line("initial: snapshot");
    rig.pin_binlog_here();
    rig.run_ok();
    c.query_drop(format!("INSERT INTO {table} VALUES (3, 'own')"))
        .unwrap();
    other.insert(&table, 103);
    rig.run_ok();
    assert_eq!(
        ids_read_all(&rig.out_dir()),
        vec![1, 2, 3],
        "the baseline and the changes are the connection database's rows; the other database's never"
    );
}

/// #675, as `rivet init --mode cdc` writes it.
#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_cdc_an_init_config_runs_as_written_beside_a_same_named_table() {
    let mysql_cdc = needs::<InTurn<MysqlCdc>>();
    let table = unique_name("rivet_cdc_init_amb").to_lowercase();
    let mut c = conn();
    c.query_drop(format!("DROP TABLE IF EXISTS {table}"))
        .unwrap();
    c.query_drop(format!(
        "CREATE TABLE {table}(id INT PRIMARY KEY, v VARCHAR(20))"
    ))
    .unwrap();
    let _t = Table(table.clone());
    for id in [1, 2] {
        c.query_drop(format!("INSERT INTO {table} VALUES ({id}, 'own')"))
            .unwrap();
    }
    let other = OtherDb::with(&format!("amb_init_{}", std::process::id()), &table, &[101]);
    let d = tempfile::tempdir().unwrap();
    let cfg = d.path().join("cdc.yaml");
    let url = mysql_cdc.url();
    let env = [("RIVET_AMB_URL", url.as_str())];
    let init = run_rivet_env(
        &[
            "init",
            "--source-env",
            "RIVET_AMB_URL",
            "--table",
            &table,
            "--mode",
            "cdc",
            "-o",
            cfg.to_str().unwrap(),
        ],
        &env,
    );
    assert!(
        init.status.success(),
        "{}",
        String::from_utf8_lossy(&init.stderr)
    );
    let yaml = std::fs::read_to_string(&cfg).unwrap();
    assert!(
        yaml.contains(&format!("table: {table}")),
        "init writes the bare name, as before:\n{yaml}"
    );
    let run = |what: &str| {
        let out = run_rivet_env(&["run", "-c", cfg.to_str().unwrap()], &env);
        assert!(
            out.status.success(),
            "{what}: the generated config must run as written:\n{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    };
    run("first run");
    c.query_drop(format!("INSERT INTO {table} VALUES (3, 'own')"))
        .unwrap();
    other.insert(&table, 102);
    run("second run");
    assert_eq!(ids_read_all(&d.path().join("output")), vec![1, 2, 3]);
}

/// #675 across the upgrade.
#[test]
#[ignore = "live: requires docker compose --profile cdc mysql-cdc + RIVET_PREV_RELEASE_BIN"]
fn mysql_cdc_a_previous_release_stream_continues_beside_a_same_named_table() {
    let _mysql_cdc = needs::<InTurn<MysqlCdc>>();
    let table = unique_name("rivet_cdc_amb_up").to_lowercase();
    let mut c = conn();
    c.query_drop(format!("DROP TABLE IF EXISTS {table}"))
        .unwrap();
    c.query_drop(format!(
        "CREATE TABLE {table}(id INT PRIMARY KEY, v VARCHAR(20))"
    ))
    .unwrap();
    let _t = Table(table.clone());
    for id in [1, 2] {
        c.query_drop(format!("INSERT INTO {table} VALUES ({id}, 'own')"))
            .unwrap();
    }
    let d = tempfile::tempdir().unwrap();
    let rig = Rig::mysql_cdc(&table)
        .checkpoint_path(d.path().join("cdc.ckpt"))
        .cdc_line("initial: snapshot");
    let Some(old) = rig.as_previous_release() else {
        return;
    };
    rig.pin_binlog_here();
    old.run_ok();
    c.query_drop(format!("INSERT INTO {table} VALUES (3, 'own')"))
        .unwrap();
    old.run_ok();
    let other = OtherDb::with(&format!("amb_up_{}", std::process::id()), &table, &[101]);
    c.query_drop(format!("INSERT INTO {table} VALUES (4, 'own')"))
        .unwrap();
    other.insert(&table, 102);
    rig.run_ok();
    assert_eq!(
        ids_read_all(&rig.out_dir()),
        vec![1, 2, 3, 4],
        "one baseline, every change once, nothing of the other database"
    );
}

/// #675, kept: a bare name the connection's database does not hold.
#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_cdc_a_bare_name_only_another_database_holds_is_still_captured() {
    let _mysql_cdc = needs::<InTurn<MysqlCdc>>();
    let table = unique_name("rivet_cdc_elsewhere").to_lowercase();
    let other = OtherDb::with(&format!("amb_else_{}", std::process::id()), &table, &[]);
    let d = tempfile::tempdir().unwrap();
    let rig = Rig::mysql_cdc(&table)
        .checkpoint_path(d.path().join("cdc.ckpt"))
        .no_oracle("the oracle reads the bare name in the connection's database, which does not hold it; the parts are read below");
    rig.pin_binlog_here();
    rig.run_ok();
    other.insert(&table, 7);
    other.insert(&table, 8);
    rig.run_ok();
    assert_eq!(ids_read_all(&rig.out_dir()), vec![7, 8]);
}

/// #675: a bare name and its qualified twin in ONE stream are refused by code at config load.
#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_cdc_a_bare_name_beside_its_qualified_twin_is_refused() {
    let _mysql_cdc = needs::<InTurn<MysqlCdc>>();
    let table = unique_name("rivet_cdc_twin").to_lowercase();
    let mut c = conn();
    c.query_drop(format!("DROP TABLE IF EXISTS {table}"))
        .unwrap();
    c.query_drop(format!(
        "CREATE TABLE {table}(id INT PRIMARY KEY, v VARCHAR(20))"
    ))
    .unwrap();
    let _t = Table(table.clone());
    let db = format!("amb_twin_{}", std::process::id());
    let _other = OtherDb::with(&db, &table, &[]);
    let d = tempfile::tempdir().unwrap();
    let twin = format!("{db}.{table}");
    let rig = Rig::mysql_cdc(&table)
        .checkpoint_path(d.path().join("cdc.ckpt"))
        .tables(&[&table, &twin]);
    let said = rig.run_expect_fail();
    assert!(
        said.contains("[RIVET_CONFIG_CDC_SHAPE_INVALID]") && said.contains(&twin),
        "{said}"
    );
}

/// A TRUNCATE in the SAME transaction as a row change must still refuse.
#[test]
#[ignore = "live: requires docker compose stand"]
fn roast_pg_cdc_truncate_inside_a_transaction_with_rows_still_refuses() {
    let postgres_cdc = needs::<PostgresCdc>();
    use postgres::NoTls;
    let tbl = unique_name("rivet_cdc_wedge").to_lowercase();
    let slot = unique_name("rivet_wedge_slot").to_lowercase();
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl}(id int PRIMARY KEY, v text)"
    ))
    .unwrap();
    let _tbl = PgTable::adopt_on(&postgres_cdc.url(), tbl.clone());
    anchor_slot(&mut c, &slot, &[&tbl]);

    c.batch_execute(&format!(
        "BEGIN; INSERT INTO {tbl} VALUES (1,'a'); TRUNCATE {tbl}; COMMIT"
    ))
    .unwrap();

    let rig = Rig::pg_cdc(&format!("public.{tbl}"), &slot);
    let said = rig.run_expect_fail();
    assert!(
        said.to_lowercase().contains("truncate"),
        "the refusal must fire even though the truncate shares its transaction with \
         a row change — deferring it here strands it forever, because the COMMIT \
         that would flush the buffer is never reached. Got:\n{said}"
    );

    c.execute(&format!("INSERT INTO {tbl} VALUES (2,'after')"), &[])
        .unwrap();
    let again = Rig::pg_cdc(&format!("public.{tbl}"), &slot);
    let said2 = again.run_expect_fail();
    assert!(
        said2.to_lowercase().contains("truncate"),
        "the truncate still heads the window, so the refusal repeats — what must NOT \
         happen is a green run reporting zero rows over it. Got:\n{said2}"
    );
}

/// Classification must ask about the relation RESOLUTION elected.
#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_cdc_classification_asks_about_the_resolved_relation_not_the_search_path_one() {
    let _postgres_cdc = needs::<PostgresCdc>();
    let cdc_db = CdcDb::new("cdc_resolved");
    let slot = unique_name("rivet_resolved_slot");
    let _slot = Slot::new(slot.clone());
    let name = unique_name("rivet_cdc_rv").to_lowercase();
    let mut c = cdc_db.connect();
    c.batch_execute(&format!(
        "CREATE SCHEMA IF NOT EXISTS deep; \
         CREATE TABLE deep.{name} (id BIGINT PRIMARY KEY, v INT); \
         CREATE VIEW public.{name} AS SELECT id, v FROM deep.{name}"
    ))
    .unwrap();
    anchor_slot(&mut c, &slot, &[&format!("deep.{name}")]);
    c.execute(
        &format!("INSERT INTO deep.{name} VALUES (1,10),(2,20)"),
        &[],
    )
    .unwrap();

    let rig = Rig::pg_cdc(&name, &slot)
        .source_url(cdc_db.url())
        .census_key("id");
    let out = rig.run_args(&[]);
    let said = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        !said.contains("is a VIEW"),
        "the view is the relation resolution DISCARDED — refusing the config because \
         of it contradicts the warning printed moments earlier in the same run, and \
         sends the operator to 'capture the BASE table' which is what rivet already \
         resolved to. Output:\n{said}"
    );
    assert!(
        out.status.success(),
        "a config the router would capture must not be refused:\n{said}"
    );
    let rows = read_all_parts(&rig.out_dir())
        .iter()
        .map(|b| b.num_rows())
        .sum::<usize>();
    assert_eq!(
        rows, 2,
        "and it must actually capture the base table's two rows — a green run over \
         zero rows would pass the assertions above while proving nothing"
    );
}

/// A MATERIALIZED VIEW is not a guaranteed zero — refuse it and you refuse a capture that works.
#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_cdc_matview_is_a_loud_partial_not_a_refusal() {
    let _postgres_cdc = needs::<PostgresCdc>();
    let cdc_db = CdcDb::new("cdc_matview");
    let slot = unique_name("rivet_mv_slot");
    let _slot = Slot::new(slot.clone());
    let base = unique_name("rivet_cdc_mvb").to_lowercase();
    let mv = format!("{base}_mv");
    let mut c = cdc_db.connect();
    c.batch_execute(&format!(
        "CREATE TABLE {base} (id BIGINT PRIMARY KEY, v INT); \
         INSERT INTO {base} VALUES (1,10); \
         CREATE MATERIALIZED VIEW {mv} AS SELECT id, v FROM {base} WITH DATA; \
         CREATE UNIQUE INDEX ON {mv} (id)"
    ))
    .unwrap();
    text_slot(&mut c, &slot);
    c.batch_execute(&format!(
        "INSERT INTO {base} VALUES (2,20); REFRESH MATERIALIZED VIEW CONCURRENTLY {mv}"
    ))
    .unwrap();

    let rig = Rig::pg_cdc(&format!("public.{mv}"), &slot)
        .source_url(cdc_db.url())
        .census_key("id");
    let out = rig.run_args(&[]);
    let said = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        out.status.success(),
        "a matview refreshed CONCURRENTLY emits rows under its own name (MEASURED), \
         so refusing it refuses a working capture:\n{said}"
    );
    assert!(
        said.to_lowercase().contains("concurrently"),
        "and the run must WARN what it is actually delivering — refresh deltas, only \
         from CONCURRENTLY refreshes, never the base table's own changes. Silence \
         here is how someone ships a matview capture that sits at 0 rows forever \
         because their refresh is the plain form:\n{said}"
    );
    let rows = read_all_parts(&rig.out_dir())
        .iter()
        .map(|b| b.num_rows())
        .sum::<usize>();
    assert!(
        rows > 0,
        "the CONCURRENTLY refresh's delta must reach the destination — a green run \
         over zero rows makes the assertions above vacuous:\n{said}"
    );
}

/// The routing WARNING must print once per run, like the note beside it.
#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_cdc_says_the_inheritance_gap_once_per_run_not_twice() {
    let _postgres_cdc = needs::<PostgresCdc>();
    let cdc_db = CdcDb::new("cdc_partial_once");
    let slot = unique_name("rivet_partial_slot");
    let _slot = Slot::new(slot.clone());
    let parent = unique_name("rivet_cdc_inh").to_lowercase();
    let child = format!("{parent}_child");
    let mut c = cdc_db.connect();
    c.batch_execute(&format!(
        "CREATE TABLE {parent} (id BIGINT PRIMARY KEY, v INT); \
         CREATE TABLE {child} () INHERITS ({parent})"
    ))
    .unwrap();
    anchor_slot(&mut c, &slot, &[&parent, &child]);
    c.execute(&format!("INSERT INTO {parent} VALUES (1,10)"), &[])
        .unwrap();

    let rig = Rig::pg_cdc(&format!("public.{parent}"), &slot).source_url(cdc_db.url());
    let out = run_rivet(&["run", "--config", rig.config_path().to_str().unwrap()]);
    let said = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        out.status.success(),
        "an inheritance parent routes its OWN rows, so this run must succeed:\n{said}"
    );
    let times = said.matches(&child).filter(|_| true).count();
    assert!(
        times >= 1,
        "the fixture is not inert — the inheritance gap must be reported at all, \
         naming the child whose direct writes would be dropped:\n{said}"
    );
    let delivered: usize = read_all_parts(&rig.out_dir())
        .iter()
        .map(|b| b.num_rows())
        .sum();
    assert_eq!(
        delivered, 1,
        "the parent's own row must still be captured — the inheritance gap is about \
         rows written DIRECTLY to a child, not about the parent's"
    );
    assert_eq!(
        said.matches("inheritance child table(s)").count(),
        1,
        "and exactly ONCE per run. The precheck runs twice (preflight, then open) \
         and the note beside this warning is already gated on that; this one was \
         not, so a `Partial` config repeats it on every scheduler cycle \
         forever:\n{said}"
    );
}

/// A relative `cdc.checkpoint:` must resolve against the CONFIG's directory.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_relative_cdc_checkpoint_follows_the_config_not_the_working_directory() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let mut c = conn();
    let tbl = unique_name("rivet_ckcwd").to_lowercase();
    c.query_drop(format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v INT)"
    ))
    .expect("create table");
    let _t = MysqlCdcTable(tbl.clone());

    let out = tempfile::tempdir().expect("out dir");
    let rig = Rig::mysql_cdc(&tbl)
        .relative_checkpoint("./relative.ckpt")
        .dest_path(out.path().to_path_buf());
    let cwd_a = tempfile::tempdir().expect("cwd A");
    let cwd_b = tempfile::tempdir().expect("cwd B");
    let run_from = |dir: &std::path::Path| {
        let o = rig.run_in_dir(dir);
        assert!(
            o.status.success(),
            "run from {} failed:\n{}",
            dir.display(),
            String::from_utf8_lossy(&o.stderr)
        );
    };

    run_from(cwd_a.path());
    c.query_drop(format!("INSERT INTO {tbl} VALUES (1,10),(2,20)"))
        .expect("seed between runs");
    run_from(cwd_b.path());
    c.query_drop(format!("INSERT INTO {tbl} VALUES (3,30)"))
        .expect("seed after");
    run_from(cwd_b.path());

    let got: std::collections::BTreeSet<i64> = read_cdc_changes(out.path())
        .iter()
        .map(|ch| ch.id)
        .collect();
    assert_eq!(
        got,
        [1, 2, 3]
            .into_iter()
            .collect::<std::collections::BTreeSet<_>>(),
        "every row written across the three runs must be delivered. Before the fix \
         this returned [3]: run 2 resolved `./relative.ckpt` against ITS OWN working \
         directory, found nothing, and re-anchored at the current binlog position — \
         `status: success, rows: 0`, with ids 1 and 2 gone from both the stream and \
         the destination"
    );
}

/// The re-anchor warning must name the place rivet actually looked.
#[test]
#[ignore = "live: requires docker compose stand"]
fn the_reanchor_warning_names_the_config_relative_path_it_looked_at() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let mut c = conn();
    let tbl = unique_name("rivet_anchorwarn").to_lowercase();
    c.query_drop(format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v INT)"
    ))
    .expect("create table");
    let _t = MysqlCdcTable(tbl.clone());

    let out = tempfile::tempdir().expect("out dir");
    let rig = Rig::mysql_cdc(&tbl)
        .relative_checkpoint("./anchorwarn.ckpt")
        .dest_path(out.path().to_path_buf());

    let o = rig.run_args(&[]);
    let said = format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    );
    assert!(o.status.success(), "the anchor run must succeed:\n{said}");
    assert!(
        said.contains("no checkpoint at"),
        "a first run re-anchors at the current binlog position and MUST say so at \
         `warn` — silent here is what round 9 measured as three green runs \
         delivering [3] of [1,2,3]. Got:\n{said}"
    );
    let expected = rig
        .config_path()
        .parent()
        .expect("config dir")
        .join("anchorwarn.ckpt");
    assert!(
        said.contains(&expected.display().to_string()),
        "the warning must name the path rivet LOOKED AT ({}), not a bare relative \
         spelling — the operator reading it is deciding whether to re-snapshot. \
         Got:\n{said}",
        expected.display()
    );
    c.query_drop(format!("INSERT INTO {tbl} VALUES (5,50)"))
        .expect("seed after the anchor");
    rig.run_ok();
    let after: std::collections::BTreeSet<i64> = read_cdc_changes(out.path())
        .iter()
        .map(|ch| ch.id)
        .collect();
    assert_eq!(
        after,
        [5].into_iter().collect::<std::collections::BTreeSet<i64>>(),
        "the run that emitted the warning must really have pinned an anchor — \
         everything after it is captured, and nothing before"
    );
    assert!(
        said.contains("CONFIG FILE's directory") && !said.contains("process working directory"),
        "the warning must explain the resolution that is in force. It said `resolved \
         against the process working directory` until round 15 — true before round 9 \
         and false since, which sends the operator to a directory the file was never \
         written to. Got:\n{said}"
    );
}

/// A bounded run EMITS its barrier, and each cycle's is distinct.
#[test]
#[ignore = "live+exclusive: holds an observer slot — set RIVET_TEST_EXCLUSIVE=1"]
fn a_bounded_run_emits_a_distinct_barrier_per_cycle() {
    use postgres::NoTls;

    if std::env::var("RIVET_TEST_EXCLUSIVE").is_err() {
        skip_live(
            "holds a passive observer slot, which two neighbours correctly report as \
             an abandoned foreign slot — run with RIVET_TEST_EXCLUSIVE=1 and \
             --test-threads=1",
        );
        return;
    }
    let _postgres_cdc = needs::<PostgresCdc>();
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("rivet_barrier").to_lowercase();
    let slot = unique_name("rivet_barrier_slot").to_lowercase();
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(postgres_cdc_url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v INT)"
    ))
    .expect("create table");
    let _t = PgTable::adopt_on(postgres_cdc_url(), tbl.clone());

    anchor_slot(&mut c, &slot, &[&tbl]);

    let out = tempfile::tempdir().expect("out dir");
    let rig = Rig::pg_cdc(&tbl, &slot)
        .relative_checkpoint("./barrier.ckpt")
        .dest_path(out.path().to_path_buf());
    let _ = &d;

    let mut nonces: Vec<String> = Vec::new();
    for cycle in 0..2 {
        let watcher = unique_name("rivet_barrier_watch_slot").to_lowercase();
        let _w = Slot::new(watcher.clone());
        text_slot(&mut c, &watcher);
        c.batch_execute(&format!("INSERT INTO {tbl} VALUES ({cycle}, {cycle})"))
            .expect("seed");
        rig.run_ok();

        let rows = c
            .query(
                "SELECT data FROM pg_logical_slot_get_changes($1, NULL, NULL)",
                &[&watcher],
            )
            .expect("read the watcher");
        let found: Vec<String> = rows
            .iter()
            .map(|r| r.get::<_, String>(0))
            .filter(|l| l.starts_with("message:") && l.contains(&format!("content:{slot}-")))
            .collect();
        assert_eq!(
            found.len(),
            1,
            "cycle {cycle}: a bounded run must emit exactly ONE barrier. Zero means \
             the emit failed and the run fell back to the approximate ceiling \
             (which still terminates — that is the fail-OPEN design — but the \
             exactness is gone). More than one means a cycle emitted twice and a \
             later drain can stop at the wrong marker. Saw: {found:?}"
        );
        let nonce = found[0]
            .split(" content:")
            .nth(1)
            .expect("the barrier carries content")
            .trim()
            .to_string();
        assert!(
            nonce.contains(&slot),
            "the nonce must carry the SLOT, so two exports draining the same \
             database cannot end each other's runs: {nonce}"
        );
        nonces.push(nonce);
    }

    assert_ne!(
        nonces[0], nonces[1],
        "each cycle needs its OWN nonce. With a constant one, cycle N+1 stops at \
         cycle N's leftover barrier — which sits in the WAL ahead of everything \
         written since — and reports a clean drain over an unread backlog"
    );

    let got: std::collections::BTreeSet<i64> = read_cdc_changes(out.path())
        .iter()
        .map(|ch| ch.id)
        .collect();
    assert_eq!(
        got,
        [0, 1]
            .into_iter()
            .collect::<std::collections::BTreeSet<i64>>(),
        "both cycles' rows must be delivered: the barrier bounds a drain, it does \
         not shorten it, and a boundary that also drops data is not a boundary"
    );
}

/// A MySQL checkpoint from ANOTHER server must be refused, not resumed from.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_mysql_checkpoint_from_another_server_is_refused() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let mut c = conn();
    let tbl = unique_name("rivet_srvid").to_lowercase();
    c.query_drop(format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v INT)"
    ))
    .expect("create table");
    let _t = MysqlCdcTable(tbl.clone());

    let out = tempfile::tempdir().expect("out dir");
    let rig = Rig::mysql_cdc(&tbl)
        .relative_checkpoint("./srvid.ckpt")
        .dest_path(out.path().to_path_buf());
    rig.run_ok();

    let ckpt = rig
        .config_path()
        .parent()
        .expect("config dir")
        .join("srvid.ckpt");
    let text = std::fs::read_to_string(&ckpt).expect("the anchor wrote a checkpoint");
    let mut doc: serde_json::Value = serde_json::from_str(&text).expect("checkpoint json");
    let recorded = doc
        .get("server_uuid")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    assert!(
        !recorded.is_empty(),
        "the fixture is inert: rivet recorded no server identity, so the check below \
         would pass over an unverifiable checkpoint and prove nothing"
    );

    doc["server_uuid"] = serde_json::json!("00000000-1111-2222-3333-444444444444");
    std::fs::write(&ckpt, doc.to_string()).expect("forge the identity");

    c.query_drop(format!("INSERT INTO {tbl} VALUES (1,10)"))
        .expect("a change to resume into");
    let said = rig.run_expect_fail();
    assert!(
        said.contains("00000000-1111-2222-3333-444444444444") && said.contains(&recorded),
        "the refusal must name BOTH servers — an operator whose failover just \
         happened needs to know which is which. Got:\n{said}"
    );
    assert!(
        said.contains(REBASELINE_REMEDY),
        "and name the recovery: coordinates cannot be carried to a new server at \
         all, so a re-snapshot is the only path. Got:\n{said}"
    );

    assert!(
        read_cdc_changes(out.path()).is_empty(),
        "a refused resume must deliver nothing — reading from a foreign server's \
         coordinates is exactly what the refusal exists to prevent"
    );
}

/// The identity the anchor records must SURVIVE the first captured transaction.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_mysql_checkpoint_keeps_the_server_identity_after_a_captured_transaction() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let mut c = conn();
    let tbl = unique_name("rivet_srvid_keep").to_lowercase();
    c.query_drop(format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v INT)"
    ))
    .expect("create table");
    let _t = MysqlCdcTable(tbl.clone());

    let out = tempfile::tempdir().expect("out dir");
    let rig = Rig::mysql_cdc(&tbl)
        .relative_checkpoint("./keep.ckpt")
        .dest_path(out.path().to_path_buf());
    rig.run_ok();
    let ckpt = rig
        .config_path()
        .parent()
        .expect("config dir")
        .join("keep.ckpt");
    let read = |label: &str| -> serde_json::Value {
        serde_json::from_str(&std::fs::read_to_string(&ckpt).expect(label)).expect("json")
    };
    let anchored = read("the anchor wrote a checkpoint");
    let uuid = anchored["server_uuid"]
        .as_str()
        .unwrap_or_default()
        .to_string();
    assert!(
        !uuid.is_empty(),
        "inert fixture: the anchor recorded no identity"
    );

    c.query_drop(format!("INSERT INTO {tbl} VALUES (1,10)"))
        .expect("a change to capture");
    rig.run_ok();
    assert!(
        !read_cdc_changes(out.path()).is_empty(),
        "inert fixture: nothing was captured, so no commit rewrote the checkpoint"
    );

    let committed = read("the commit rewrote the checkpoint");
    assert_ne!(
        committed["pos"], anchored["pos"],
        "inert fixture: the position did not advance past the anchor"
    );
    assert_eq!(
        committed["server_uuid"].as_str(),
        Some(uuid.as_str()),
        "the commit save must carry the server identity the anchor recorded — without \
         it the next resume cannot tell this server from a foreign one: {committed}"
    );
    assert!(
        committed.get("gtid_executed").is_some(),
        "the GTID tier must survive too: {committed}"
    );
}

/// REGENERATE `tests/fixtures/pgoutput/*.hex` from the rig's own scenarios.
#[test]
#[ignore = "live+writes: regenerates tests/fixtures/pgoutput from the pg-cdc stand"]
fn regenerate_the_pgoutput_fixture_from_the_rig_scenarios() {
    use postgres::NoTls;

    if std::env::var("RIVET_REGENERATE_FIXTURES").is_err() {
        skip_live(
            "regenerate_the_pgoutput_fixture: set RIVET_REGENERATE_FIXTURES=1 to \
             rewrite tests/fixtures/pgoutput — it is a generator, not a check",
        );
        return;
    }
    let _postgres_cdc = needs::<PostgresCdc>();

    let mut c = postgres::Client::connect(postgres_cdc_url(), NoTls).expect("connect postgres");
    let tbl = "rivet_pgout_fx";
    let slot = unique_name("rivet_pgout_fx_slot");
    let _slot = Slot::new(slot.clone());
    let pubn = "rivet_pgout_fx_pub";

    let _ = c.batch_execute(&format!("DROP PUBLICATION IF EXISTS {pubn}"));
    let _ = c.batch_execute(&format!("DROP TABLE IF EXISTS {tbl}"));

    c.batch_execute(&pg_hard_types_ddl(tbl))
        .expect("create the hard-types table");
    let _t = PgTable::adopt_on(postgres_cdc_url(), tbl.to_string());
    c.batch_execute(&format!("CREATE PUBLICATION {pubn} FOR TABLE {tbl}"))
        .expect("publication");
    c.execute(
        "SELECT pg_create_logical_replication_slot($1, 'pgoutput')",
        &[&slot],
    )
    .expect("pgoutput slot");

    c.batch_execute(&in_one_transaction(&[
        pg_hard_types_row(tbl, 42),
        pg_all_null_row(tbl, 43),
        pg_hard_types_row(tbl, 44),
    ]))
    .expect("a multi-row transaction");
    c.batch_execute(&format!(
        "BEGIN; UPDATE {tbl} SET txt='u1' WHERE id=42; DELETE FROM {tbl} WHERE id=43; COMMIT;"
    ))
    .expect("update + delete under DEFAULT identity");
    c.batch_execute(&format!("ALTER TABLE {tbl} REPLICA IDENTITY FULL"))
        .expect("full identity");
    c.batch_execute(&format!(
        "BEGIN; UPDATE {tbl} SET txt='u-full' WHERE id=44; COMMIT;"
    ))
    .expect("update under FULL identity");
    c.batch_execute(&format!("TRUNCATE {tbl}"))
        .expect("truncate");

    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/pgoutput");
    std::fs::create_dir_all(&dir).expect("fixture dir");
    for (file, binary) in [("messages.hex", false), ("binary_values.hex", true)] {
        if binary {
            c.batch_execute(&in_one_transaction(&[
                pg_hard_types_row(tbl, 52),
                pg_all_null_row(tbl, 53),
                pg_hard_types_row(tbl, 54),
            ]))
            .expect("re-seed for the binary capture");
            c.batch_execute(&format!("ALTER TABLE {tbl} REPLICA IDENTITY DEFAULT"))
                .expect("back to default identity");
            c.batch_execute(&format!(
                "BEGIN; UPDATE {tbl} SET txt='u2' WHERE id=52; DELETE FROM {tbl} WHERE id=53; COMMIT;"
            ))
            .expect("re-seed update + delete");
            c.batch_execute(&format!("ALTER TABLE {tbl} REPLICA IDENTITY FULL"))
                .expect("full identity");
            c.batch_execute(&format!(
                "BEGIN; UPDATE {tbl} SET txt='u2-full' WHERE id=54; COMMIT;"
            ))
            .expect("re-seed full-identity update");
            c.batch_execute(&format!("TRUNCATE {tbl}"))
                .expect("re-seed truncate");
        }
        c.batch_execute("SELECT pg_logical_emit_message(false, 'rivet', 'fixture-barrier-nonce')")
            .expect("emit a barrier");
        let sql = format!(
            "SELECT encode(data,'hex') FROM pg_logical_slot_get_binary_changes($1, NULL, NULL, \
             'proto_version','1','publication_names','{pubn}','messages','true'{}) ",
            if binary { ",'binary','true'" } else { "" }
        );
        let rows = c.query(sql.as_str(), &[&slot]).expect("read the slot");
        let hex: Vec<String> = rows.iter().map(|r| r.get::<_, String>(0)).collect();
        assert!(
            hex.len() >= 8,
            "{file}: captured only {} messages — the scenario did not produce a \
             fixture worth grading against",
            hex.len()
        );
        std::fs::write(dir.join(file), hex.join("\n") + "\n").expect("write the fixture");
        eprintln!(
            "wrote {} ({} messages)",
            dir.join(file).display(),
            hex.len()
        );
    }

    let _ = c.batch_execute(&format!("DROP PUBLICATION IF EXISTS {pubn}"));
}

/// The SYMPTOM half of the two-phase probe.
#[test]
#[ignore = "live+exclusive: RESTARTS postgres-cdc — set RIVET_TEST_EXCLUSIVE=1"]
fn a_rolled_back_prepared_transaction_is_never_published_postgres() {
    use postgres::NoTls;

    if std::env::var("RIVET_TEST_EXCLUSIVE").is_err() {
        skip_live(
            "restarts postgres-cdc, which breaks concurrent tests — run with \
             RIVET_TEST_EXCLUSIVE=1 and --test-threads=1",
        );
        return;
    }
    let postgres_cdc = needs::<Alone<PostgresCdc>>();

    let _setting = PgSetting::set_with_restart(
        &postgres_cdc,
        "max_prepared_transactions",
        "10",
        "rivet-postgres-cdc-1",
    );
    assert_ne!(
        PgSetting::current("max_prepared_transactions"),
        "0",
        "the flip did not land — every assertion below would then pass over a \
         server that cannot PREPARE at all, which is not evidence of anything"
    );

    let tbl = unique_name("rivet_2pcsym").to_lowercase();
    let slot = unique_name("rivet_2pcsym_slot").to_lowercase();
    let mut c = postgres::Client::connect(postgres_cdc_url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v INT)"
    ))
    .expect("create table");
    let _tbl = PgTable::adopt_on(postgres_cdc_url(), tbl.clone());
    let _slot = Slot::new(slot.clone());

    let out = tempfile::tempdir().expect("out dir");
    let rig = Rig::pg_cdc(&tbl, &slot).dest_path(out.path().to_path_buf());
    rig.run_ok();

    c.batch_execute(&format!(
        "BEGIN; INSERT INTO {tbl} VALUES (1, 100); PREPARE TRANSACTION 'rivet_p1'"
    ))
    .expect("prepare");
    c.batch_execute(&format!("INSERT INTO {tbl} VALUES (2, 200)"))
        .expect("an unrelated commit while the branch is prepared");
    let outstanding: i64 = c
        .query_one("SELECT count(*) FROM pg_prepared_xacts", &[])
        .expect("count prepared")
        .get(0);
    assert!(
        outstanding >= 1,
        "the fixture is inert: no prepared transaction was outstanding, so there is \
         nothing that could have been published early"
    );
    c.batch_execute("ROLLBACK PREPARED 'rivet_p1'")
        .expect("roll the branch back");

    let live: Vec<i64> = c
        .query(&format!("SELECT id FROM {tbl} ORDER BY id"), &[])
        .expect("read the source")
        .iter()
        .map(|r| r.get::<_, i64>(0))
        .collect();
    assert_eq!(live, vec![2], "the source must hold only the committed row");

    rig.run_ok();
    let got: std::collections::BTreeSet<i64> = read_cdc_changes(out.path())
        .iter()
        .map(|ch| ch.id)
        .collect();
    assert_eq!(
        got,
        [2].into_iter().collect::<std::collections::BTreeSet<i64>>(),
        "id=1 was ROLLED BACK and must never reach the destination. PostgreSQL is \
         immune by construction — a non-two-phase slot decodes only at COMMIT \
         PREPARED and a rollback emits no records — and this asserts the property \
         rather than the mechanism, so it also fails if the decoding model changes."
    );
}

/// PostgreSQL's slot must stay NON-two-phase.
#[test]
#[ignore = "live: requires docker compose stand"]
fn the_pg_slot_is_not_two_phase_so_a_prepared_transaction_cannot_be_published_early() {
    let postgres_cdc = needs::<PostgresCdc>();
    use postgres::NoTls;
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("rivet_2pc").to_lowercase();
    let slot = unique_name("rivet_2pc_slot").to_lowercase();
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v INT)"
    ))
    .expect("create table");
    let _tbl = PgTable::adopt_on(&postgres_cdc.url(), tbl.clone());
    let _slot = Slot::new(slot.clone());

    let out = tempfile::tempdir().expect("out dir");
    let rig = Rig::pg_cdc(&tbl, &slot).dest_path(out.path().to_path_buf());
    rig.run_ok();

    c.batch_execute(&format!("INSERT INTO {tbl} VALUES (1, 10)"))
        .expect("seed after the anchor");
    rig.run_ok();
    let got: std::collections::BTreeSet<i64> = read_cdc_changes(out.path())
        .iter()
        .map(|ch| ch.id)
        .collect();
    assert_eq!(
        got,
        [1].into_iter().collect::<std::collections::BTreeSet<i64>>(),
        "the slot rivet created must actually capture — a two-phase assertion over \
         an inert slot grades nothing"
    );

    let row = c
        .query_one(
            "SELECT two_phase, plugin FROM pg_replication_slots WHERE slot_name = $1",
            &[&slot],
        )
        .expect("rivet must have created its slot during the run");
    let two_phase: bool = row.get(0);
    let plugin: String = row.get(1);
    assert_eq!(plugin, "pgoutput", "the reader this immunity reasons about");
    assert!(
        !two_phase,
        "the slot became TWO-PHASE. PostgreSQL then decodes a transaction at \\
         `PREPARE TRANSACTION`, before it is committed — and rivet has no framing \\
         for a prepared transaction anywhere in the sink, so a `ROLLBACK PREPARED` \\
         would leave those rows published under the next transaction's position. \\
         That is exactly what MySQL's XA path did (measured: source held one row, \\
         rivet delivered two). Enabling two-phase decoding needs the per-xid \\
         framing FIRST."
    );
    let _ = d;
}

/// A fresh `(id, v)` table for the XA cells and the guard that drops it.
fn xa_table(c: &mut mysql::PooledConn, prefix: &str) -> (String, MysqlCdcTable) {
    let tbl = unique_name(prefix).to_lowercase();
    c.query_drop(format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v INT)"
    ))
    .expect("create table");
    (tbl.clone(), MysqlCdcTable(tbl))
}

/// Prepares an XA branch that writes `ids` into `branch`, commits `after` into `tbl`, and rolls the branch back.
fn xa_branch_then_commit(
    c: &mut mysql::PooledConn,
    branch: &str,
    ids: std::ops::Range<i64>,
    tbl: &str,
    after: i64,
) {
    let xid = format!("x{}-{branch}", std::process::id());
    let rows: Vec<String> = ids.map(|i| format!("({i},100)")).collect();
    c.query_drop(format!(
        "XA START '{xid}'; INSERT INTO {branch} VALUES {}; XA END '{xid}'; \
         XA PREPARE '{xid}'",
        rows.join(",")
    ))
    .expect("prepare an XA branch");
    c.query_drop(format!("INSERT INTO {tbl} VALUES ({after},200)"))
        .expect("an unrelated commit");
    c.query_drop(format!("XA ROLLBACK '{xid}'"))
        .expect("roll the branch back");
}

/// A PREPARED XA branch must never be published by another transaction's commit, and stops the run only when it touches a captured table.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_prepared_xa_branch_is_never_published_by_another_transactions_commit() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let mut c = conn();
    let (tbl, _t) = xa_table(&mut c, "rivet_xa");

    let out = tempfile::tempdir().expect("out dir");
    let rig = Rig::mysql_cdc(&tbl).dest_path(out.path().to_path_buf());
    rig.run_ok();

    let spilling = [("RIVET_CDC_MAX_TX_ROWS", "4")];
    let (other, _o) = xa_table(&mut c, "rivet_xa_oth");
    xa_branch_then_commit(&mut c, &other, 1..13, &tbl, 101);
    let o = rig.run_with_envs(&spilling);
    let said = String::from_utf8_lossy(&o.stderr).to_string();
    assert!(
        o.status.success() && said.contains("passed the in-memory cap"),
        "a spilled branch of a table nobody captures is dropped, not refused: {said}"
    );

    xa_branch_then_commit(&mut c, &tbl, 1..13, &tbl, 102);

    let live: Vec<i64> = c
        .query(format!("SELECT id FROM {tbl} ORDER BY id"))
        .expect("read the source");
    assert_eq!(
        live,
        vec![101, 102],
        "the fixture is inert: the source must hold ONLY the committed row, or there \
         is no fabrication to detect"
    );

    let o = rig.run_args(&[]);
    let said = format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    );
    let got: std::collections::BTreeSet<i64> = read_cdc_changes(out.path())
        .iter()
        .map(|ch| ch.id)
        .collect();
    assert!(
        got.iter().eq([&101]),
        "ids 1 to 12 were ROLLED BACK and must never reach the destination; delivered {got:?}. \
         Before the fix such a branch was delivered at `status: success` — a row that never \
         existed, which no later change event can retract."
    );
    assert!(
        !o.status.success() && said.contains("XA PREPARE") && said.contains(&tbl),
        "the run must refuse, and NAME the branch and the table — publishing nothing \
         while exiting 0 would advance the checkpoint past the branch and turn this \
         into silent loss. Got:\n{said}"
    );

    let o = rig.run_with_envs(&spilling);
    let said = String::from_utf8_lossy(&o.stderr);
    assert!(
        !o.status.success() && said.contains("XA PREPARE") && said.contains(&tbl),
        "the same branch is refused when most of it was spilled: {said}"
    );
}

/// `rivet doctor` must grade the checkpoint the RUN will open.
#[test]
#[ignore = "live: requires docker compose stand"]
fn doctor_grades_the_checkpoint_the_run_opens_not_one_relative_to_the_shell() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let mut c = conn();
    let tbl = unique_name("rivet_ckdoctor").to_lowercase();
    c.query_drop(format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v INT)"
    ))
    .expect("create table");
    let _t = MysqlCdcTable(tbl.clone());

    let out = tempfile::tempdir().expect("out dir");
    let rig = Rig::mysql_cdc(&tbl)
        .relative_checkpoint("./doctor.ckpt")
        .dest_path(out.path().to_path_buf());

    rig.run_ok();
    let ckpt = rig
        .config_path()
        .parent()
        .expect("config dir")
        .join("doctor.ckpt");
    assert!(
        ckpt.is_file(),
        "the fixture is inert: run 1 wrote no checkpoint at {}, so both doctor \
         invocations below would agree on `not yet written` and prove nothing",
        ckpt.display()
    );

    let say = |o: &std::process::Output| {
        let text = format!(
            "{}{}",
            String::from_utf8_lossy(&o.stdout),
            String::from_utf8_lossy(&o.stderr)
        );
        text.lines()
            .find(|l| l.contains("CDC checkpoint"))
            .unwrap_or("<no CDC checkpoint check ran>")
            .to_string()
    };

    c.query_drop(format!("INSERT INTO {tbl} VALUES (7,70)"))
        .expect("seed after the anchor");
    rig.run_ok();
    let resumed: std::collections::BTreeSet<i64> = read_cdc_changes(out.path())
        .iter()
        .map(|ch| ch.id)
        .collect();
    assert_eq!(
        resumed,
        [7].into_iter().collect::<std::collections::BTreeSet<i64>>(),
        "the checkpoint under test must be a live resume position, not an inert file"
    );

    let elsewhere = tempfile::tempdir().expect("a different working directory");
    let from_config = say(&rig.cli_in_dir(&["doctor"], rig.config_path().parent().unwrap()));
    let from_elsewhere = say(&rig.cli_in_dir(&["doctor"], elsewhere.path()));

    assert!(
        from_config.contains("binlog."),
        "the control half is broken — doctor run from the config's own directory \
         must read the position the run just wrote, got:\n{from_config}"
    );
    let identity =
        |line: &str| -> String { line.split(", backlog").next().unwrap_or(line).to_string() };
    assert_eq!(
        identity(&from_config),
        identity(&from_elsewhere),
        "doctor described two different checkpoints for one config. The verdict \
         from another working directory is the one deployments actually see, and \
         `no checkpoint yet` is GREEN — so a position below binlog retention grades \
         [OK] and the run then dies with ERROR 1236.\n  from config:    {from_config}\n  from elsewhere: {from_elsewhere}"
    );
}

/// An existing CWD-relative checkpoint must keep working.
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_existing_working_directory_checkpoint_is_not_stranded_by_the_new_resolution() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let mut c = conn();
    let tbl = unique_name("rivet_ckcompat").to_lowercase();
    c.query_drop(format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v INT)"
    ))
    .expect("create table");
    let _t = MysqlCdcTable(tbl.clone());

    let out = tempfile::tempdir().expect("out dir");
    let rig = Rig::mysql_cdc(&tbl)
        .relative_checkpoint("./legacy.ckpt")
        .dest_path(out.path().to_path_buf());
    let cfg = rig.config_path();
    let cwd = tempfile::tempdir().expect("cwd");

    let run = || {
        let o = rig.run_in_dir(cwd.path());
        assert!(
            o.status.success(),
            "run failed:\n{}",
            String::from_utf8_lossy(&o.stderr)
        );
        format!(
            "{}{}",
            String::from_utf8_lossy(&o.stdout),
            String::from_utf8_lossy(&o.stderr)
        )
    };

    run();
    let by_config = cfg.parent().expect("config dir").join("legacy.ckpt");
    assert!(by_config.is_file(), "run 1 must have written a checkpoint");
    rig.move_checkpoint(&by_config, &cwd.path().join("legacy.ckpt"), cwd.path());

    c.query_drop(format!("INSERT INTO {tbl} VALUES (1,10),(2,20)"))
        .expect("seed between runs");
    let said = run();
    assert!(
        said.contains("relative to the working directory"),
        "the run must SAY it fell back, and where the file should move to — a silent \
         fallback leaves the deployment permanently dependent on where rivet is \
         invoked from. Got:\n{said}"
    );
    c.query_drop(format!("INSERT INTO {tbl} VALUES (3,30)"))
        .expect("seed after");
    run();

    let got: std::collections::BTreeSet<i64> = read_cdc_changes(out.path())
        .iter()
        .map(|ch| ch.id)
        .collect();
    assert_eq!(
        got,
        [1, 2, 3]
            .into_iter()
            .collect::<std::collections::BTreeSet<_>>(),
        "and nothing may be skipped across the upgrade: an existing checkpoint that \
         the new resolution cannot see would re-anchor at the current position, \
         which is the loss this whole change removes"
    );
}

/// One opaque leaf must not discard the whole JSON document.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_json_opaque_leaf_is_refused_loudly_and_only_for_the_captured_table() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let mut c = conn();
    let tbl = unique_name("rivet_jsop").to_lowercase();
    let bystander = format!("{tbl}_other");
    c.query_drop(format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, doc JSON); \
         DROP TABLE IF EXISTS {bystander}; \
         CREATE TABLE {bystander} (id BIGINT PRIMARY KEY, doc JSON)"
    ))
    .expect("create tables");
    let _t = MysqlCdcTable(tbl.clone());
    let _b = MysqlCdcTable(bystander.clone());

    let out = tempfile::tempdir().expect("out dir");
    let rig = Rig::mysql_cdc(&tbl).dest_path(out.path().to_path_buf());
    rig.run_ok();

    c.query_drop(format!(
        "INSERT INTO {bystander} VALUES (1, JSON_OBJECT('amt', CAST(1.50 AS DECIMAL(10,2)))); \
         INSERT INTO {tbl} VALUES (1, '{{\"sku\": \"A1\"}}')"
    ))
    .expect("seed");
    rig.run_ok();
    let delivered: usize = read_all_parts(out.path())
        .iter()
        .map(|b| b.num_rows())
        .sum();
    assert_eq!(
        delivered, 1,
        "an opaque leaf in an UNCAPTURED table must not affect this run — the binlog \
         dump is server-wide, so a refusal there would wedge capture of every table \
         that merely shares the stream"
    );

    c.query_drop(format!(
        "INSERT INTO {tbl} VALUES (2, JSON_OBJECT('amt', CAST(9.99 AS DECIMAL(10,2))))"
    ))
    .expect("seed opaque");
    let said = rig.run_expect_fail();
    assert!(
        said.contains("doc"),
        "the refusal must name the COLUMN — an operator cannot act on 'some JSON \
         somewhere'. Got:\n{said}"
    );
    assert!(
        said.contains(REBASELINE_REMEDY),
        "and hand over what actually works: the server renders this document \
         correctly for a snapshot read, so the stream's re-baseline is the way out. \
         Got:\n{said}"
    );
}

/// An idle cycle must not blind `validate --depth full`.
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_idle_cycle_does_not_blind_validate_to_a_missing_part() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let mut c = conn();
    let tbl = unique_name("rivet_vblind").to_lowercase();
    c.query_drop(format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v INT)"
    ))
    .expect("create table");
    let _t = MysqlCdcTable(tbl.clone());

    let out = tempfile::tempdir().expect("out dir");
    let rig = Rig::mysql_cdc(&tbl).dest_path(out.path().to_path_buf());
    rig.run_ok();
    c.query_drop(format!("INSERT INTO {tbl} VALUES (1,10),(2,20),(3,30)"))
        .expect("seed");
    rig.run_ok();
    let parts = files_with_extension(out.path(), "parquet");
    assert_eq!(parts.len(), 1, "fixture: one part must have been written");

    rig.run_ok();
    let canonical: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(out.path().join("manifest.json")).expect("read canonical"),
    )
    .expect("parse canonical");
    assert_eq!(
        canonical["parts"].as_array().map(Vec::len),
        Some(0),
        "fixture: the idle cycle must really have emptied the canonical pointer — \
         without that this test grades nothing"
    );

    std::fs::remove_file(&parts[0]).expect("delete the part");
    let v = rig.cli(&["validate", "--depth", "full"]);
    let said = format!(
        "{}{}",
        String::from_utf8_lossy(&v.stdout),
        String::from_utf8_lossy(&v.stderr)
    );
    assert!(
        !v.status.success(),
        "a deleted part must fail validation. Before the fix this exited 0 with \
         `PASSED, 0 parts verified` — the canonical declared nothing, so validate \
         verified nothing and said so in words that read as a clean bill of \
         health:\n{said}"
    );
    assert!(
        said.to_uppercase().contains("MISSING"),
        "and it must name the missing part, not merely fail:\n{said}"
    );
}

/// A bounded run must reach its OPEN-TIME bound across an empty-transaction span.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_bounded_run_reaches_its_bound_across_an_empty_transaction_span() {
    let _postgres_cdc = needs::<PostgresCdc>();
    let cdc_db = CdcDb::new("cdc_empty_span");
    let slot = unique_name("rivet_espan_slot").to_lowercase();
    let _slot = Slot::new(slot.clone());
    let tbl = unique_name("rivet_cdc_espan").to_lowercase();
    let mut c = cdc_db.connect();
    c.batch_execute(&format!(
        "CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v INT)"
    ))
    .unwrap();
    anchor_slot(&mut c, &slot, &[&tbl]);

    c.execute(&format!("INSERT INTO {tbl} VALUES (1,10)"), &[])
        .unwrap();
    for i in 0..6 {
        c.batch_execute(&format!(
            "CREATE TEMP TABLE espan_tmp{i}(x int); DROP TABLE espan_tmp{i}"
        ))
        .unwrap();
    }
    c.execute(
        &format!("INSERT INTO {tbl} VALUES (2,20),(3,30),(4,40)"),
        &[],
    )
    .unwrap();

    let rig = Rig::pg_cdc(&format!("public.{tbl}"), &slot)
        .source_url(cdc_db.url())
        .cdc_line("rollover: 5");
    rig.run_ok();

    let got: std::collections::BTreeSet<i64> = read_cdc_changes(&rig.out_dir())
        .iter()
        .map(|c| c.id)
        .collect();
    assert_eq!(
        got,
        [1, 2, 3, 4]
            .into_iter()
            .collect::<std::collections::BTreeSet<_>>(),
        "ONE bounded run must deliver every row committed before it opened. Before \
         the fix this returned {{1}} — the run met the empty DDL span, exhausted, and \
         wrote `_SUCCESS` over a prefix missing three quarters of its data, with the \
         slot still pinned behind it"
    );
}

/// After a mid-window roll, a failed final part must leave the slot at the last WRITTEN commit.
#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_cdc_a_failed_final_part_after_a_mid_window_roll_leaves_the_slot_behind_it() {
    let _postgres_cdc = needs::<PostgresCdc>();
    use std::collections::BTreeSet;
    let cdc_db = CdcDb::new("cdc_ack_write");
    let slot = unique_name("rivet_ackw_slot").to_lowercase();
    let _slot = Slot::new(slot.clone());
    let ta = unique_name("rivet_cdc_ackw_a").to_lowercase();
    let tb = unique_name("rivet_cdc_ackw_b").to_lowercase();
    let mut c = cdc_db.connect();
    for t in [&ta, &tb] {
        c.batch_execute(&format!(
            "CREATE TABLE {t} (id BIGINT PRIMARY KEY, v INT, pad TEXT)"
        ))
        .unwrap();
    }
    anchor_slot(&mut c, &slot, &[&ta, &tb]);
    c.execute(
        &format!(
            "INSERT INTO {ta} VALUES (1, 10, repeat('x', 700000)), (2, 20, repeat('y', 700000))"
        ),
        &[],
    )
    .unwrap();
    let after_t1: String = c
        .query_one("SELECT pg_current_wal_lsn()::text", &[])
        .unwrap()
        .get(0);
    c.execute(&format!("INSERT INTO {tb} VALUES (21, 210, 't2')"), &[])
        .unwrap();
    c.execute(&format!("INSERT INTO {tb} VALUES (31, 310, 't3')"), &[])
        .unwrap();

    let d = tempfile::tempdir().unwrap();
    let out = d.path().join("out");
    std::fs::create_dir_all(&out).unwrap();
    std::fs::write(out.join(&tb), b"in the way").unwrap();
    let rig = Rig::pg_cdc(&ta, &slot)
        .source_url(cdc_db.url())
        .tables(&[&ta, &tb])
        .export_named("ackw_cdc")
        .cdc_line("rollover: 1000")
        .cdc_line("rollover_memory_mb: 1")
        .a_failed_run_may_leave(
            &[
                Leftover::OrphanPart,
                Leftover::FileLog,
                Leftover::CdcFlush,
                Leftover::CdcCheckpoint,
            ],
            "the mid-window roll commits table A's part before the final part fails",
        )
        .dest_path(out.clone());
    let said = rig.run_expect_fail();

    let ids = |dir: &std::path::Path| -> BTreeSet<i64> {
        read_cdc_changes(dir).iter().map(|c| c.id).collect()
    };
    assert_eq!(
        ids(&out.join(&ta)),
        BTreeSet::from([1, 2]),
        "fixture: run 1 must have rolled and declared T1's part BEFORE it failed — \
         otherwise there was no mid-window ack and this grades an ordinary failed run:\n{said}"
    );
    let held: bool = c
        .query_one(
            &format!(
                "SELECT confirmed_flush_lsn <= '{after_t1}'::pg_lsn \
                 FROM pg_replication_slots WHERE slot_name = $1"
            ),
            &[&slot],
        )
        .unwrap()
        .get(0);
    let confirmed: String = c
        .query_one(
            "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1",
            &[&slot],
        )
        .unwrap()
        .get(0);

    assert!(
        held,
        "the failed run acknowledged the slot past what it wrote: confirmed_flush_lsn \
         {confirmed} is beyond {after_t1}, the WAL position right after T1 — the only \
         transaction whose part was written"
    );

    std::fs::remove_file(out.join(&tb)).unwrap();
    rig.run_ok();
    assert_eq!(
        ids(&out.join(&tb)),
        BTreeSet::from([21, 31]),
        "T2 and T3 were committed before run 1 opened and never written; the re-run \
         must deliver them. confirmed_flush_lsn after the failed run was {confirmed} \
         (T1 ended at or before {after_t1}):\n{said}"
    );
}

/// A fresh table named after `prefix` for the one-transaction fixtures, and its guard.
fn pg_one_transaction_table(
    c: &mut postgres::Client,
    url: &str,
    prefix: &str,
) -> (String, PgTable) {
    let tbl = unique_name(prefix);
    c.batch_execute(&format!("CREATE TABLE {tbl} {ONE_TRANSACTION_DDL}"))
        .unwrap();
    (tbl.clone(), PgTable::adopt_on(url, tbl))
}

/// A stream of `tbl` through `slot` whose rows are counted in the source, the parts and the state.
fn pg_counted_rig(tbl: &str, slot: &str) -> Rig {
    Rig::pg_cdc(tbl, slot).census_oracle()
}

/// A PostgreSQL transaction past the memory cap spills with no setting that asks for it and delivers exactly the rows a transaction under the cap delivers.
#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_cdc_a_transaction_past_the_memory_cap_spills_rather_than_failing() {
    let (postgres_cdc, _duckdb) = needs::<(PostgresCdc, DuckDb)>();
    use postgres::NoTls;
    const ROWS: usize = 400;
    const CAP: usize = 50;
    /// Rows in the SECOND transaction, which follows the spilled one in the same peek window.
    const TAIL_TX: usize = 3;

    let d = tempfile::tempdir().unwrap();
    let mut c = postgres::Client::connect(&postgres_cdc.url(), NoTls).expect("connect postgres");
    let (tbl, _tbl) = pg_one_transaction_table(&mut c, &postgres_cdc.url(), "cdc_spill_pg");
    let slot_spill = unique_name("rivet_spill_slot");
    let _slot_spill = Slot::new(slot_spill.clone());
    let slot_plain = unique_name("rivet_plain_slot");
    let _slot_plain = Slot::new(slot_plain.clone());
    for slot in [&slot_spill, &slot_plain] {
        anchor_slot(&mut c, slot, &[&tbl]);
    }
    c.batch_execute(&one_transaction_of(&tbl, ROWS)).unwrap();
    c.batch_execute(&transaction_over(&tbl, ROWS + 1..=ROWS + TAIL_TX))
        .unwrap();

    let out_plain = d.path().join("out_plain");
    std::fs::create_dir_all(&out_plain).unwrap();

    let spill_rig = pg_counted_rig(&tbl, &slot_spill);
    let out_spill = spill_rig.out_dir();
    let a = spill_rig.run_with_env("RIVET_CDC_MAX_TX_ROWS", &CAP.to_string());
    assert!(
        a.status.success(),
        "a transaction past the cap must SPILL, not fail the run: {}",
        String::from_utf8_lossy(&a.stderr)
    );
    let log_a = String::from_utf8_lossy(&a.stderr).to_string();
    assert!(
        log_a.contains("passed the in-memory cap"),
        "the run must SAY it spilled — a silent spill and a cap that was never \
         reached are indistinguishable, and this test would then prove nothing \
         about spilling at all. stderr: {log_a}"
    );
    assert_spill_evidence(&log_a, CAP, OwnSpill::Transaction(ROWS));

    let plain_rig = Rig::pg_cdc(&tbl, &slot_plain).dest_path(out_plain.clone());
    plain_rig.run_ok();

    let census = spill_rig.row_census();
    assert_eq!(
        census.source,
        i64::try_from(ROWS + TAIL_TX).unwrap(),
        "the fixture itself must hold what the test thinks it does, or every \
         comparison below is against the wrong number: {census:?}"
    );
    assert!(
        census.agrees(),
        "source, delivered parquet, export_metrics and file_log must all agree — \
         a spilled tail that never reached the destination, or reached it without \
         being counted, shows up here and nowhere else: {census:?}"
    );

    let spilled = cdc_id_ops(&out_spill);
    let buffered = cdc_id_ops(&out_plain);
    assert_eq!(
        buffered.len(),
        ROWS + TAIL_TX,
        "the unspilled leg is the ORACLE — if it is short the comparison below \
         proves nothing"
    );
    assert_eq!(
        spilled, buffered,
        "a spilled transaction must deliver exactly what a buffered one does — \
         same rows, same order, same ops"
    );

    let mut ids: Vec<i64> = spilled.iter().map(|(id, _)| *id).collect();
    ids.sort_unstable();
    ids.dedup();
    assert_eq!(
        ids.len(),
        ROWS + TAIL_TX,
        "every id exactly once across the memory head, the disk tail, and the \
         transaction that follows them"
    );
    assert_eq!(
        spilled.last().map(|(id, _)| *id),
        Some(i64::try_from(ROWS + TAIL_TX).unwrap()),
        "the transaction AFTER the spilled one must still arrive, and arrive last \
         — ending the read window to drain a tail defers it, and a run that treats \
         that early end as `drained` silently leaves it for the next cycle"
    );

    fn spill_leaks(dir: &std::path::Path, found: &mut Vec<String>) {
        let Ok(rd) = std::fs::read_dir(dir) else {
            return;
        };
        for e in rd.flatten() {
            let p = e.path();
            if p.is_dir() {
                spill_leaks(&p, found);
            } else if p
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("rivet-spill-"))
            {
                found.push(p.display().to_string());
            }
        }
    }
    let mut leaked = Vec::new();
    spill_leaks(d.path(), &mut leaked);
    spill_leaks(std::path::Path::new(".rivet/spill"), &mut leaked);
    assert!(
        leaked.is_empty(),
        "a spill must not outlive the transaction it held — a CDC run leaking one \
         per oversized transaction fills a disk on a scheduler: {leaked:?}"
    );
}

/// A stream over a fresh MySQL table that got one transaction of each size in `rows` after the stream's anchor, and the table's guard.
fn one_transaction_rig(rows: &[usize], pad: usize) -> (Rig, Table) {
    let tbl = unique_name("cdc_onetx_my");
    let mut c = conn();
    c.query_drop(format!("DROP TABLE IF EXISTS {tbl}")).unwrap();
    c.query_drop(format!("CREATE TABLE {tbl} {ONE_TRANSACTION_DDL}"))
        .unwrap();
    let guard = Table(tbl.clone());
    let rig = Rig::mysql_cdc(&tbl).census_oracle().measure_peak_memory();
    rig.pin_binlog_here();
    let mut last = 0;
    for n in rows {
        mysql_seed_one_transaction_wide(&mut c, &tbl, last + 1..=last + n, pad);
        last += n;
    }
    (rig, guard)
}

/// The source, the delivered parquet, `export_metrics` and `file_log` all hold exactly `rows` rows.
fn assert_whole_by_row_census(rig: &Rig, rows: usize) {
    let census = rig.row_census();
    assert!(
        census.agrees() && usize::try_from(census.source) == Ok(rows),
        "want {rows} rows on every side: {census:?}"
    );
}

/// A MySQL transaction past the memory cap spills with no setting that asks for it and delivers all of it.
#[test]
#[ignore = "live: requires docker compose mysql-cdc (binlog ROW + REPLICATION grant)"]
fn mysql_cdc_a_transaction_past_the_memory_cap_spills_rather_than_failing() {
    let (_mysql_cdc, _duckdb) = needs::<(MysqlCdc, DuckDb)>();
    const ROWS: usize = 400;
    const CAP: usize = 50;
    /// The transaction that FOLLOWS the spilled one.
    const TAIL_TX: usize = 3;

    let (rig, _t) = one_transaction_rig(&[ROWS, TAIL_TX], 200);
    let out = rig.run_with_env("RIVET_CDC_MAX_TX_ROWS", &CAP.to_string());
    assert!(
        out.status.success(),
        "a transaction past the cap must SPILL, not fail the run: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let log = String::from_utf8_lossy(&out.stderr).to_string();

    assert_spill_evidence(&log, CAP, OwnSpill::Transaction(ROWS));

    assert_whole_by_row_census(&rig, ROWS + TAIL_TX);

    let changes = cdc_id_ops(&rig.out_dir());
    let mut ids: Vec<i64> = changes.iter().map(|(id, _)| *id).collect();
    ids.sort_unstable();
    ids.dedup();
    assert_eq!(
        ids.len(),
        ROWS + TAIL_TX,
        "every id exactly once across the memory head and the disk tail"
    );
    assert_eq!(
        changes.last().map(|(id, _)| *id),
        Some(i64::try_from(ROWS + TAIL_TX).unwrap()),
        "the transaction AFTER the spilled one must still arrive, and arrive last"
    );
}

/// A MySQL transaction twelve times larger costs the run next to no more memory, and is delivered whole in one part.
#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_cdc_memory_does_not_grow_with_the_transaction() {
    let (_mysql_cdc, _duckdb) = needs::<(MysqlCdc, DuckDb)>();
    let peak = |rows: usize| {
        let (rig, _t) = one_transaction_rig(&[rows], 1000);
        rig.run_ok();
        assert_whole_by_row_census(&rig, rows);
        assert_eq!(
            declared_parquet_parts(&rig.out_dir()).len(),
            1,
            "one transaction, one part"
        );
        rig.peak_child_rss_bytes() >> 20
    };
    let (small, large) = (peak(5_000), peak(60_000));
    assert!(
        large < small + 48,
        "the peak grew from {small} MiB at 5,000 rows to {large} MiB at 60,000"
    );
}

/// A PostgreSQL transaction twelve times larger costs the run next to no more memory, through either plugin, and is delivered whole in one part.
#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_cdc_memory_does_not_grow_with_the_transaction() {
    let (postgres_cdc, _duckdb) = needs::<(PostgresCdc, DuckDb)>();
    let mut c = postgres::Client::connect(&postgres_cdc.url(), postgres::NoTls).unwrap();
    for make_slot in SLOT_KINDS {
        let mut peak = |rows: usize| {
            let slot = unique_name("rivet_mem_slot");
            let _slot = Slot::new(slot.clone());
            let (tbl, _tbl) = pg_one_transaction_table(&mut c, &postgres_cdc.url(), "cdc_mem_pg");
            make_slot(&mut c, &slot, &[&tbl]);
            c.batch_execute(&transaction_over_wide(&tbl, 1..=rows, 1000))
                .unwrap();
            let rig = pg_counted_rig(&tbl, &slot).measure_peak_memory();
            rig.run_ok();
            assert_whole_by_row_census(&rig, rows);
            assert_eq!(
                declared_parquet_parts(&rig.out_dir()).len(),
                1,
                "one transaction, one part"
            );
            rig.peak_child_rss_bytes() >> 20
        };
        let (small, large) = (peak(5_000), peak(60_000));
        assert!(
            large < small + 48,
            "the peak grew from {small} MiB at 5,000 rows to {large} MiB at 60,000"
        );
    }
}

/// Every transaction of two tables read in one peek arrives once when the peek is longer than a portion, and a TRUNCATE at its far end still refuses past the right commit.
#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_cdc_a_peek_longer_than_a_portion_is_delivered_whole_up_to_a_truncate() {
    let (postgres_cdc, _duckdb) = needs::<(PostgresCdc, DuckDb)>();
    let mut c = postgres::Client::connect(&postgres_cdc.url(), postgres::NoTls).unwrap();
    for make_slot in SLOT_KINDS {
        let slot = unique_name("rivet_lp_slot");
        let _slot = Slot::new(slot.clone());
        let (ta, _ta) = pg_one_transaction_table(&mut c, &postgres_cdc.url(), "cdc_lpa");
        let (tb, _tb) = pg_one_transaction_table(&mut c, &postgres_cdc.url(), "cdc_lpb");
        make_slot(&mut c, &slot, &[&ta, &tb]);
        for ids in [1..=4_990, 4_991..=5_010, 5_011..=17_000, 17_001..=17_020] {
            c.batch_execute(&format!(
                "BEGIN; {}; {}; COMMIT",
                transaction_over(&ta, ids.clone()),
                transaction_over(&tb, ids)
            ))
            .unwrap();
        }
        c.batch_execute(&format!(
            "BEGIN; TRUNCATE {ta}; {}; COMMIT",
            transaction_over(&tb, 20_001..=26_000)
        ))
        .unwrap();
        let rig = pg_rig_refused_at_a_truncate(&slot, &ta, &tb);
        let said = rig.run_expect_fail();
        let past: String = c
            .query_one(past_the_truncate_sql(&slot, &ta).as_str(), &[])
            .unwrap()
            .get(0);
        assert!(
            said.contains(&past),
            "the refusal names the commit of the TRUNCATE, {past}:\n{said}"
        );
        for t in [&ta, &tb] {
            let parts = rig.out_dir().join(t);
            assert_eq!(dir_parquet_id_set(&parts), (1..=17_020).collect(), "{t}");
            assert_eq!(total_parquet_rows(&parts), 17_020, "{t}: each row once");
        }
    }
}

/// An anchor whose identity query FAILS must refuse to write the checkpoint.
#[test]
#[ignore = "live: requires docker compose mysql-cdc (binlog ROW + REPLICATION grant)"]
fn mysql_anchor_refuses_to_write_an_unverifiable_checkpoint() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let tbl = unique_name("cdc_anchor_id");
    let mut c = conn();
    use mysql::prelude::Queryable;
    c.query_drop(format!("DROP TABLE IF EXISTS {tbl}")).unwrap();
    c.query_drop(format!("CREATE TABLE {tbl} (id INT PRIMARY KEY, v INT)"))
        .unwrap();
    let _t = MysqlCdcTable(tbl.clone());

    let rig = Rig::mysql_cdc(&tbl);
    let out = rig.run_with_envs(&[("RIVET_TEST_ERROR_AT", "mysql_identity_query")]);
    assert!(
        !out.status.success(),
        "an anchor that cannot record the server's identity must FAIL, not write \
         a checkpoint the resume can never verify"
    );
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        err.contains("UNVERIFIABLE anchor"),
        "the refusal must say WHY the anchor was not written: {err}"
    );
    assert!(
        !rig.checkpoint().exists(),
        "no checkpoint may exist — a half-anchor with an empty uuid is exactly \
         the artifact this refusal exists to prevent"
    );
}

/// A rolled-back MyISAM statement is framed as its OWN transaction.
#[test]
#[ignore = "live: requires docker compose mysql-cdc (binlog ROW + REPLICATION grant)"]
fn roast_mysql_cdc_a_rolled_back_myisam_statement_is_framed_as_its_own_transaction() {
    let _mysql_cdc = needs::<MysqlCdc>();
    use mysql::prelude::Queryable;
    const KEPT_BY_MYISAM: usize = 6;
    const COMMITTED: usize = 3;

    let tbl = unique_name("cdc_rollback_my");
    let mut c = conn();
    c.query_drop(format!("DROP TABLE IF EXISTS {tbl}")).unwrap();
    c.query_drop(format!(
        "CREATE TABLE {tbl} {ONE_TRANSACTION_DDL} ENGINE=MyISAM"
    ))
    .unwrap();
    let _t = MysqlCdcTable(tbl.clone());

    let rig = Rig::mysql_cdc(&tbl).census_oracle();
    rig.pin_binlog_here();

    mysql_seed_rolled_back_transaction(&mut c, &tbl, 1..=KEPT_BY_MYISAM);
    mysql_seed_one_transaction(&mut c, &tbl, 100..=99 + COMMITTED);

    rig.run_ok();

    let changes = read_cdc_changes(&rig.out_dir());
    let mut ids: Vec<i64> = changes.iter().map(|c| c.id).collect();
    ids.sort_unstable();
    let mut expected: Vec<i64> = (1..=i64::try_from(KEPT_BY_MYISAM).unwrap()).collect();
    expected.extend(100..=99 + i64::try_from(COMMITTED).unwrap());
    assert_eq!(
        ids, expected,
        "a MyISAM rollback KEEPS its rows — they are in the binlog and in the \
         source, so rivet must deliver them. Dropping them would be the loss."
    );

    let pos_of = |want: i64| {
        changes
            .iter()
            .find(|c| c.id == want)
            .map(|c| c.pos.clone())
            .unwrap_or_else(|| panic!("id {want} missing from the delivered changes"))
    };
    assert_ne!(
        pos_of(1),
        pos_of(100),
        "the rolled-back statement and the committed transaction are TWO \
         transactions and must carry two commit positions — one shared position \
         means the buffer survived its marker and was published under the next \
         transaction's commit"
    );
}

/// Round-5 completeness critic.
#[test]
#[ignore = "live: requires docker compose --profile cdc mysql-cdc + uv"]
fn cdc_drain_row_hash_matches_the_independent_implementation() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let d = tempfile::tempdir().unwrap();
    let tbl = unique_name("cdc_rowhash_val");
    let mut c = conn();
    c.query_drop(format!("DROP TABLE IF EXISTS {tbl}")).unwrap();
    c.query_drop(format!(
        "CREATE TABLE {tbl} (id INT PRIMARY KEY, a VARCHAR(64) NULL, b VARCHAR(64) NOT NULL)"
    ))
    .unwrap();
    let _guard = Table(tbl.clone());

    let ckpt = d.path().join("cdc.ckpt");
    let out = d.path().join("out");
    std::fs::create_dir_all(&out).unwrap();
    let rig = Rig::mysql_cdc(&tbl)
        .export_line("meta_columns: { row_hash: true }")
        .checkpoint_path(ckpt.clone())
        .dest_path(out.clone());
    let cfg = rig.config_path();
    run_rivet_ok(&cfg);

    c.exec_drop(
        format!("INSERT INTO {tbl} (id, a, b) VALUES (?,?,?),(?,?,?),(?,?,?),(?,?,?)"),
        (
            1,
            Option::<String>::None,
            "plain",
            2,
            Some(String::new()),
            "x",
            3,
            Some("a\u{1f}b".to_string()),
            "sep",
            4,
            Some("a, b".to_string()),
            "[c]",
        ),
    )
    .unwrap();
    run_rivet_ok(&cfg);

    let q = format!(
        "SELECT id, a, b, _rivet_row_hash AS h FROM read_parquet('{}/cdc-*.parquet') ORDER BY id",
        out.display()
    );
    let duck = uv_python()
        .args(["dev/pytools/duckcli.py", "-json", "-c", &q])
        .output()
        .expect("spawn `uv run` for duckcli — install uv (the oracle is pinned by uv.lock)");
    assert!(
        duck.status.success(),
        "duckdb read failed: {}",
        String::from_utf8_lossy(&duck.stderr)
    );
    let rows: serde_json::Value =
        serde_json::from_slice(&duck.stdout).expect("duckdb -json output");
    let rows = rows.as_array().expect("array");
    assert_eq!(
        rows.len(),
        4,
        "fixture: all four corpus rows must be captured"
    );

    let py_script = d.path().join("check.py");
    std::fs::write(
        &py_script,
        format!(
            "import sys, json\nsys.path.insert(0, '{repo}/dev/release_oracle')\nfrom rowhash import row_hash_of\nrows = json.load(sys.stdin)\nfor r in rows:\n    cells = [str(r['id']), r['a'], r['b']]\n    exp = row_hash_of(cells)\n    got = int(r['h'])\n    assert exp == got, f\"row {{r['id']}}: independent={{exp}} rivet={{got}}\"\nprint('OK', len(rows))\n",
            repo = env!("CARGO_MANIFEST_DIR")
        ),
    )
    .unwrap();
    let mut child = uv_python()
        .arg(&py_script)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("spawn `uv run` for the independent hasher (xxhash, pinned by uv.lock)");
    use std::io::Write as _;
    child.stdin.take().unwrap().write_all(&duck.stdout).unwrap();
    let py_out = child.wait_with_output().unwrap();
    assert!(
        py_out.status.success(),
        "the independent implementation DISAGREES with the drain leg's \
         _rivet_row_hash:\n{}\n{}",
        String::from_utf8_lossy(&py_out.stdout),
        String::from_utf8_lossy(&py_out.stderr)
    );
    assert!(
        String::from_utf8_lossy(&py_out.stdout).contains("OK 4"),
        "positive control: the checker must have graded all four rows"
    );
}

/// `uv run python` in the repo root: the interpreter with the uv-pinned duckdb and xxhash.
fn uv_python() -> std::process::Command {
    let mut c = std::process::Command::new("uv");
    c.args(["run", "--frozen", "--quiet", "python"])
        .current_dir(env!("CARGO_MANIFEST_DIR"));
    c
}

/// Delivered CDC cells as text, one `(op, cells)` per change in `cols` order, sorted.
fn pg_wire_cells(
    batches: &[arrow::record_batch::RecordBatch],
    cols: &[&str],
) -> Vec<(String, Vec<Option<String>>)> {
    use arrow::array::{Array, StringArray};
    let text = |b: &arrow::record_batch::RecordBatch, name: &str| {
        let col = b
            .column_by_name(name)
            .unwrap_or_else(|| panic!("delivered batch has no column {name:?}"));
        arrow::compute::cast(col, &arrow::datatypes::DataType::Utf8).unwrap()
    };
    let mut rows = Vec::new();
    for b in batches {
        let op = text(b, "__op");
        let op = op.as_any().downcast_ref::<StringArray>().unwrap();
        let cells: Vec<_> = cols.iter().map(|c| text(b, c)).collect();
        for i in 0..b.num_rows() {
            let row = cells
                .iter()
                .map(|a| {
                    let a = a.as_any().downcast_ref::<StringArray>().unwrap();
                    (!a.is_null(i)).then(|| a.value(i).to_string())
                })
                .collect();
            rows.push((op.value(i).to_string(), row));
        }
    }
    rows.sort();
    rows
}

fn pg_wire_row(op: &str, cells: &[Option<&str>]) -> (String, Vec<Option<String>>) {
    (
        op.to_string(),
        cells.iter().map(|c| c.map(str::to_string)).collect(),
    )
}

/// A schema whose name holds `: ` delivers its changes: the relation is cut at the operation, not at the first `: `.
#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_cdc_a_relation_name_holding_colon_space_is_delivered_not_dropped() {
    let _postgres_cdc = needs::<PostgresCdc>();
    for make_slot in SLOT_KINDS {
        let cdc_db = CdcDb::new("cdc_wire_rel");
        let slot = unique_name("rivet_wire_rel_slot").to_lowercase();
        let _slot = Slot::new(slot.clone());
        let mut c = cdc_db.connect();
        c.batch_execute(&format!(
            "CREATE SCHEMA \"s: x\"; \
         CREATE TABLE \"s: x\".orders (id int primary key, v text); \
         ALTER DATABASE {} SET search_path TO \"s: x\", public",
            cdc_db.name()
        ))
        .unwrap();
        make_slot(&mut c, &slot, &["\"s: x\".orders"]);
        c.batch_execute(
            "INSERT INTO \"s: x\".orders VALUES (1,'a'),(2,'b'),(3,'c'); \
         UPDATE \"s: x\".orders SET v = 'a2' WHERE id = 1; \
         DELETE FROM \"s: x\".orders WHERE id = 2",
        )
        .unwrap();
        let rig = Rig::pg_cdc("orders", &slot).source_url(cdc_db.url());
        let batches = rig.run_and_read();
        assert_eq!(
            batches.iter().map(|b| b.num_rows()).sum::<usize>(),
            5,
            "three inserts, an update and a delete reach the destination"
        );
        let got = pg_wire_cells(&batches, &["id", "v"]);
        assert_eq!(
            got,
            vec![
                pg_wire_row("delete", &[Some("2"), None]),
                pg_wire_row("insert", &[Some("1"), Some("a")]),
                pg_wire_row("insert", &[Some("2"), Some("b")]),
                pg_wire_row("insert", &[Some("3"), Some("c")]),
                pg_wire_row("update", &[Some("1"), Some("a2")]),
            ],
            "every change of the relation reaches the destination"
        );
    }
}

/// Column names holding `[`, `]:` and quotes come back as the names the table has, with their own values.
#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_cdc_column_names_holding_brackets_are_delivered_under_their_own_names() {
    let _postgres_cdc = needs::<PostgresCdc>();
    for make_slot in SLOT_KINDS {
        let cdc_db = CdcDb::new("cdc_wire_col");
        let slot = unique_name("rivet_wire_col_slot").to_lowercase();
        let _slot = Slot::new(slot.clone());
        let mut c = cdc_db.connect();
        c.batch_execute(
            "CREATE TABLE public.t (v text, \"k[1\" int primary key, \"a[b]:c\" text, \
         \"x]: y\" int, \"q\"\"r'\" text)",
        )
        .unwrap();
        make_slot(&mut c, &slot, &["public.t"]);
        c.batch_execute(
            "INSERT INTO public.t VALUES ('r',3,'zz',12,'p'),('q',2,'yy',11,'o'); \
         UPDATE public.t SET \"a[b]:c\" = 's1new' WHERE \"k[1\" = 3; \
         DELETE FROM public.t WHERE \"k[1\" = 2",
        )
        .unwrap();
        let rig = Rig::pg_cdc("public.t", &slot).source_url(cdc_db.url());
        let batches = rig.run_and_read();
        assert_eq!(
            batches.iter().map(|b| b.num_rows()).sum::<usize>(),
            4,
            "two inserts, an update and a delete reach the destination"
        );
        let got = pg_wire_cells(&batches, &["k[1", "a[b]:c", "x]: y", "q\"r'"]);
        assert_eq!(
            got,
            vec![
                pg_wire_row("delete", &[Some("2"), None, None, None]),
                pg_wire_row("insert", &[Some("2"), Some("yy"), Some("11"), Some("o")]),
                pg_wire_row("insert", &[Some("3"), Some("zz"), Some("12"), Some("p")]),
                pg_wire_row("update", &[Some("3"), Some("s1new"), Some("12"), Some("p")]),
            ],
            "each cell sits under the column the source gave it"
        );
    }
}

/// Types whose test_decoding text IS the server's text keep arriving as that text, beside names and values that hold the wire's separators.
#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_cdc_server_text_types_and_separator_values_are_delivered_unchanged() {
    let _postgres_cdc = needs::<PostgresCdc>();
    let cdc_db = CdcDb::new("cdc_wire_text");
    let slot = unique_name("rivet_wire_text_slot").to_lowercase();
    let _slot = Slot::new(slot.clone());
    let mut c = cdc_db.connect();
    c.batch_execute(
        "CREATE TYPE mood AS ENUM ('sad','ok'); \
         CREATE TABLE public.srv (id int primary key, ip inet, net cidr, mac macaddr, \
         m money, mo mood, pt point, rg int4range, \"Mixed Case\" text, \"o'brien\" text, \
         t text)",
    )
    .unwrap();
    anchor_slot(&mut c, &slot, &["public.srv"]);
    c.batch_execute(
        "INSERT INTO public.srv VALUES \
         (1, '10.0.0.1/24', '10.1.0.0/16', '08:00:2b:01:02:03', 1234.56, 'ok', '(1,2)', '[1,5)', \
          'c: d', 'e [f]: g', 'new-tuple: x'), \
         (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 'caf\u{e9}', '\"q\"', 'it''s')",
    )
    .unwrap();
    let cols = [
        "id",
        "ip",
        "net",
        "mac",
        "m",
        "mo",
        "pt",
        "rg",
        "Mixed Case",
        "o'brien",
        "t",
    ];
    let select = cols
        .iter()
        .map(|c| format!("\"{c}\"::text"))
        .collect::<Vec<_>>()
        .join(", ");
    let mut want: Vec<(String, Vec<Option<String>>)> = c
        .query(&format!("SELECT {select} FROM public.srv"), &[])
        .unwrap()
        .iter()
        .map(|r| {
            (
                "insert".to_string(),
                (0..cols.len()).map(|i| r.get(i)).collect(),
            )
        })
        .collect();
    want.sort();
    let rig = Rig::pg_cdc("public.srv", &slot).source_url(cdc_db.url());
    let batches = rig.run_and_read();
    assert_eq!(
        batches.iter().map(|b| b.num_rows()).sum::<usize>(),
        want.len(),
        "every inserted row reaches the destination"
    );
    assert_eq!(
        pg_wire_cells(&batches, &cols),
        want,
        "each cell is the server's own ::text"
    );
}

const MYSQL_STAMP_COLS: [&str; 6] = ["dt0", "dt3", "dt6", "ts0", "ts6", "dtn"];

const MYSQL_STAMP_SEED: [&str; 4] = [
    "1, '2024-02-29 13:14:15', '2024-02-29 13:14:15.500', '2024-02-29 13:14:15.123456', '2024-02-29 13:14:15', '2024-02-29 13:14:15.120000', NULL",
    "2, '2000-01-01 00:00:00', '2000-01-01 00:00:00.000', '2000-01-01 00:00:00.000000', '2000-01-01 00:00:01', '2000-01-01 00:00:01.000000', '2000-01-01 00:00:00.000000'",
    "3, '9999-12-31 23:59:59', '9999-12-31 23:59:59.999', '9999-12-31 23:59:59.999999', '2037-12-31 23:59:59', '2037-12-31 23:59:59.999999', '2024-02-29 13:14:15.500000'",
    "4, '0001-01-01 00:00:00', '0001-01-01 00:00:00.001', '0001-01-01 00:00:00.000001', '1970-01-01 00:00:01', '1970-01-01 00:00:01.000001', '2024-02-29 13:14:15.000500'",
];

const MYSQL_STAMP_CHANGES: [&str; 5] = [
    "INSERT INTO {t} VALUES (10, '2024-03-01 01:02:03', '2024-03-01 01:02:03.250', '2024-03-01 01:02:03.250000', '2024-03-01 01:02:03', '2024-03-01 01:02:03.250000', '2024-03-01 01:02:03.250000')",
    "INSERT INTO {t} VALUES (11, '2024-03-02 00:00:00', '2024-03-02 00:00:00.000', '2024-03-02 00:00:00.000000', '2024-03-02 00:00:01', '2024-03-02 00:00:01.000000', '2024-03-02 00:00:00.000000')",
    "UPDATE {t} SET dt6 = '2024-02-29 13:14:15.500000', ts6 = '2024-02-29 13:14:15.500000' WHERE id = 1",
    "UPDATE {t} SET dt6 = '2024-02-29 13:14:15.000000', dtn = NULL WHERE id = 3",
    "DELETE FROM {t} WHERE id = 2",
];

/// A MySQL datetime and timestamp column declared `text` carries the same bytes on the batch export, the CDC snapshot and the change stream.
#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_cdc_a_datetime_or_timestamp_as_text_is_the_batch_text_byte_for_byte() {
    let mysql_cdc = needs::<MysqlCdc>();
    use mysql::prelude::Queryable as _;
    let d = tempfile::tempdir().unwrap();
    let t = unique_name("my_stamp_text");
    let _drop = Table(t.clone());
    let mut c = conn();
    c.query_drop(format!("DROP TABLE IF EXISTS {t}")).unwrap();
    c.query_drop(format!(
        "CREATE TABLE {t} (id INT PRIMARY KEY, dt0 DATETIME, dt3 DATETIME(3), dt6 DATETIME(6), \
         ts0 TIMESTAMP NULL, ts6 TIMESTAMP(6) NULL, dtn DATETIME(6) NULL)"
    ))
    .unwrap();
    for row in MYSQL_STAMP_SEED {
        c.query_drop(format!("INSERT INTO {t} VALUES ({row})"))
            .unwrap();
    }
    let declared = "columns: {dt0: text, dt3: text, dt6: text, ts0: text, ts6: text, dtn: text}";
    let leg = |rig: Rig, side: Side, out: &std::path::Path| {
        let run = rig.export_line(declared).run();
        run_cells(&run, side, out, "id", &MYSQL_STAMP_COLS)
    };
    let batch_leg = |name: &str| {
        let out = d.path().join(name);
        std::fs::create_dir_all(&out).unwrap();
        leg(
            Rig::mysql_batch(&t)
                .source_url(&mysql_cdc.url())
                .dest_path(out.clone()),
            Side::Batch,
            &out,
        )
    };
    let batch = batch_leg("batch").unwrap_or_else(|e| panic!("batch was refused: {e}"));
    let ckpt = d.path().join("cdc.ckpt");
    let (snap, stream) = (d.path().join("snap"), d.path().join("stream"));
    for out in [&snap, &stream] {
        std::fs::create_dir_all(out).unwrap();
    }
    let snapshot = leg(
        cdc_rig(&t, &ckpt, &snap).cdc("initial: snapshot"),
        Side::Stream,
        &snap.join("snapshot"),
    )
    .unwrap_or_else(|e| panic!("snapshot was refused: {e}"));
    for change in MYSQL_STAMP_CHANGES {
        c.query_drop(change.replace("{t}", &t)).unwrap();
    }
    let stream = leg(cdc_rig(&t, &ckpt, &stream), Side::Stream, &stream)
        .unwrap_or_else(|e| panic!("stream was refused: {e}"));
    let after = batch_leg("after").unwrap_or_else(|e| panic!("batch after was refused: {e}"));
    let cell = |m: &std::collections::BTreeMap<String, String>, k: String| {
        m.get(&k).cloned().unwrap_or_default()
    };
    for id in 1..=4 {
        assert_eq!(
            cell(&snapshot, format!(":{id}")),
            cell(&batch, format!(":{id}")),
            "snapshot {id}"
        );
    }
    for (op, id, from) in [
        ("insert", 10, &after),
        ("insert", 11, &after),
        ("update", 1, &after),
        ("update", 3, &after),
        ("delete", 2, &batch),
    ] {
        assert_eq!(
            cell(&stream, format!("{op}:{id}")),
            cell(from, format!(":{id}")),
            "{op} {id}"
        );
    }
}

/// A MySQL zero datetime declared `text` is the batch text on the change stream.
#[test]
#[ignore = "live: requires docker compose --profile cdc mysql-cdc"]
fn a_mysql_zero_datetime_declared_text_is_the_batch_text_on_the_stream() {
    let mysql_cdc = needs::<MysqlCdc>();
    use mysql::prelude::Queryable as _;
    let d = tempfile::tempdir().unwrap();
    let t = unique_name("my_zero_text");
    let _drop = Table(t.clone());
    let mut c = conn();
    c.query_drop(format!("DROP TABLE IF EXISTS {t}")).unwrap();
    c.query_drop(format!(
        "CREATE TABLE {t} (id INT PRIMARY KEY, dt DATETIME(6) NULL)"
    ))
    .unwrap();
    c.query_drop(format!(
        "INSERT INTO {t} VALUES (1, '2024-02-29 13:14:15.5')"
    ))
    .unwrap();
    let declared = "columns: {dt: text}";
    let leg = |rig: Rig, side: Side, out: &std::path::Path| {
        let run = rig.export_line(declared).run();
        run_cells(&run, side, out, "id", &["dt"])
    };
    let ckpt = d.path().join("cdc.ckpt");
    let (snap, stream, batch) = (
        d.path().join("snap"),
        d.path().join("stream"),
        d.path().join("batch"),
    );
    for out in [&snap, &stream, &batch] {
        std::fs::create_dir_all(out).unwrap();
    }
    leg(
        cdc_rig(&t, &ckpt, &snap).cdc("initial: snapshot"),
        Side::Stream,
        &snap.join("snapshot"),
    )
    .unwrap_or_else(|e| panic!("snapshot was refused: {e}"));
    c.query_drop("SET SESSION sql_mode=''").unwrap();
    c.query_drop(format!("INSERT INTO {t} VALUES (2, '0000-00-00 00:00:00')"))
        .unwrap();
    let streamed = leg(ungraded(cdc_rig(&t, &ckpt, &stream)), Side::Stream, &stream)
        .unwrap_or_else(|e| panic!("stream was refused: {e}"));
    let batched = leg(
        ungraded(
            Rig::mysql_batch(&t)
                .source_url(&mysql_cdc.url())
                .dest_path(batch.clone()),
        ),
        Side::Batch,
        &batch,
    )
    .unwrap_or_else(|e| panic!("batch was refused: {e}"));
    assert_eq!(
        streamed.get("insert:2"),
        batched.get(":2"),
        "a zero datetime declared text reads differently on the stream and on batch"
    );
}

/// A PostgreSQL timestamp declared `text` reads the same on the batch export and the change stream.
#[test]
#[ignore = "live: requires docker compose postgres (wal_level=logical)"]
fn a_pg_timestamp_declared_text_is_one_verdict_on_batch_and_the_stream() {
    let _postgres_cdc = needs::<PostgresCdc>();
    let cdc_db = CdcDb::new("cdc_ts_text");
    let slot = unique_name("rivet_ts_text_slot").to_lowercase();
    let _slot = Slot::new(slot.clone());
    let mut c = cdc_db.connect();
    c.batch_execute("CREATE TABLE public.tst (id int primary key, t timestamp, z timestamptz)")
        .unwrap();
    anchor_slot(&mut c, &slot, &["public.tst"]);
    c.batch_execute(
        "INSERT INTO public.tst VALUES (2, '2024-02-29 13:14:15', '2024-02-29 13:14:15+00'), \
         (3, '2024-02-29 13:14:15.5', '2024-02-29 13:14:15.5+00')",
    )
    .unwrap();
    let declared = "columns: {t: text, z: text}";
    let stream = Rig::pg_cdc("public.tst", &slot)
        .source_url(cdc_db.url())
        .export_line(declared);
    let streamed = run_cells(
        &stream.run(),
        Side::Stream,
        &stream.out_dir(),
        "id",
        &["t", "z"],
    );
    let out = tempfile::tempdir().unwrap();
    let batch = Rig::pg_batch("public.tst")
        .source_url(cdc_db.url())
        .dest_path(out.path().to_path_buf())
        .export_line(declared);
    let batched = run_cells(&batch.run(), Side::Batch, out.path(), "id", &["t", "z"]);
    let server = c
        .query_one("SELECT t::text, z::text FROM public.tst WHERE id = 3", &[])
        .unwrap();
    let word = |v: &Result<_, String>| match v {
        Ok(_) => "delivered".to_string(),
        Err(e) => e.clone(),
    };
    assert!(
        batched.is_ok() == streamed.is_ok(),
        "batch and the stream disagree on a timestamp declared text: batch {}, stream {}",
        word(&batched),
        word(&streamed)
    );
    assert_eq!(
        streamed.as_ref().unwrap().get("insert:3"),
        batched.as_ref().unwrap().get(":3"),
        "a timestamp declared text reads differently on the stream and on batch"
    );
    let server = format!(
        "{} | {}",
        server.get::<_, String>(0),
        server.get::<_, String>(1)
    );
    assert_eq!(
        streamed.unwrap()["insert:3"],
        server,
        "the server's own text"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_cdc_first_snapshot_that_failed_validate_is_taken_again() {
    let _postgres_cdc = needs::<PostgresCdc>();
    let (t, _guards, mut c) = pg_trio("cdc_vfirst");
    let slot = unique_name("rivet_vfirst_slot");
    let _slot = Slot::new(slot.clone());
    crate::live_operator_contract::failed_validate_first_snapshot_is_taken_again(
        Rig::pg_cdc(&t[0], &slot),
        "id",
        &mut |op| c.batch_execute(&op.sql(&t[0])).unwrap(),
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_cdc_added_table_snapshot_that_failed_validate_is_taken_again() {
    let _postgres_cdc = needs::<PostgresCdc>();
    let (t, _guards, mut c) = pg_trio("cdc_vadd");
    let slot = unique_name("rivet_vadd_slot");
    let _slot = Slot::new(slot.clone());
    crate::live_operator_contract::failed_validate_added_table_snapshot_is_taken_again(
        Rig::pg_cdc(&t[0], &slot),
        [&t[0], &t[1], &t[2]],
        "id",
        &mut |t, op| c.batch_execute(&op.sql(t)).unwrap(),
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_cdc_first_snapshot_that_failed_validate_is_taken_again() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let (t, _guards, mut c) = mysql_trio("cdc_vfirst");
    crate::live_operator_contract::failed_validate_first_snapshot_is_taken_again(
        Rig::mysql_cdc(&t[0]),
        "id",
        &mut |op| c.query_drop(op.sql(&t[0])).unwrap(),
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_cdc_added_table_snapshot_that_failed_validate_is_taken_again() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let (t, _guards, mut c) = mysql_trio("cdc_vadd");
    crate::live_operator_contract::failed_validate_added_table_snapshot_is_taken_again(
        Rig::mysql_cdc(&t[0]),
        [&t[0], &t[1], &t[2]],
        "id",
        &mut |t, op| c.query_drop(op.sql(t)).unwrap(),
    );
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_table_removed_and_put_back_is_refused_until_rebaselined_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_table_removed_from_tables_and_put_back_is_refused_until_rebaselined(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_table_removed_and_put_back_is_refused_until_rebaselined_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_table_removed_from_tables_and_put_back_is_refused_until_rebaselined(SourceType::Mysql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_table_removed_and_put_back_is_refused_until_rebaselined_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_table_removed_from_tables_and_put_back_is_refused_until_rebaselined(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_table_removed_and_put_back_is_refused_until_rebaselined_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_table_removed_from_tables_and_put_back_is_refused_until_rebaselined(SourceType::Mongo)
}

// @generated end
