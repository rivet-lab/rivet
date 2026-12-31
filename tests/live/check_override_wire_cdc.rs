//! `rivet check` refuses what the baseline leg of a `mode: cdc` export refuses, with the run's code and exit class.
//!
//! The first run of an export with `initial: snapshot` writes its baseline through a synthesized `mode: full` leg
//! that the stream's own admission never sees; `check` and `doctor` admit that leg too while it is pending.

use crate::check_override_wire::check_and_run_refuse_alike_by;
use crate::common::need::*;
use crate::common::*;
use crate::live_int_to_float_override::readback_only;
use rivet::config::SourceType;
use std::collections::BTreeSet;

const WIRE: Refused<'static> = Refused::by_code("RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH", 1);

fn declare(rig: Rig, column: &str, declared: &str) -> Rig {
    rig.export_line("columns:")
        .export_line(&format!("  {column}: \"{declared}\""))
}

/// `rig` with `column` declared int64 over an initial snapshot when `snap`, else as it is.
fn int64_on_the_baseline(rig: Rig, column: &str, snap: bool) -> Rig {
    if snap {
        declare(rig.cdc_line("initial: snapshot"), column, "int64")
    } else {
        rig
    }
}

fn as_csv(rig: Rig, column: &str) -> Rig {
    declare(rig.with_format("csv"), column, "decimal(60,10)")
}

fn pending_baseline_is_refused_by_check_like_the_run(mut scn: CdcScenario, want: Refused<'_>) {
    scn.insert(1);
    scn.settle();
    let name = scn.rig.export_name().to_string();
    let rig = a_refused_baseline_may_leave_its_schema_and_checkpoint(scn.rig);
    check_and_run_refuse_alike_by(rig, &name, want);
}

/// Declares the observed schema and range checkpoint a refused baseline leg leaves behind.
pub(crate) fn a_refused_baseline_may_leave_its_schema_and_checkpoint(rig: Rig) -> Rig {
    rig.a_failed_run_may_leave(
        &[Leftover::ObservedSchema, Leftover::ChunkCheckpoint],
        "the refused baseline leg stored the schema it observed and its range checkpoint before the baseline plan refused",
    )
}

fn both_check_spellings_accept(rig: &Rig, name: &str) {
    for args in [
        &["check", "--export", name][..],
        &["check", "--export", name, "--type-report"][..],
    ] {
        let o = rig.cli(args);
        assert_eq!(
            o.status.code(),
            Some(0),
            "{args:?}: {}",
            String::from_utf8_lossy(&o.stderr)
        );
    }
}

fn a_done_baseline_is_not_admitted_again(mut scn: CdcScenario, column: &str) {
    scn.insert(1);
    scn.settle();
    scn.rig.run_ok();
    let name = scn.rig.export_name().to_string();
    scn.rig
        .amend_export_lines(&["columns:", &format!("  {column}: \"string\"")]);
    both_check_spellings_accept(&scn.rig, &name);
}

fn a_pending_baseline_over_columns_the_run_writes_is_accepted(mut scn: CdcScenario) {
    scn.insert(1);
    scn.settle();
    let name = scn.rig.export_name().to_string();
    both_check_spellings_accept(&scn.rig, &name);
    let doctor = doctor_json(&scn.rig);
    assert_eq!(
        doctor["all_ok"], true,
        "doctor refused what the run delivers: {doctor}"
    );
    scn.rig.run_ok();
}

fn a_stream_only_export_is_not_admitted_as_a_batch(mut scn: CdcScenario) {
    scn.insert(1);
    scn.settle();
    let name = scn.rig.export_name().to_string();
    both_check_spellings_accept(&scn.rig, &name);
    scn.rig.run_ok();
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_pending_baseline_wire_mismatch_is_refused_by_check_postgres() {
    let _postgres_cdc = needs::<PostgresCdc>();
    pending_baseline_is_refused_by_check_like_the_run(
        CdcScenario::pg_with(
            "cdcw_wire_pg",
            "id BIGINT PRIMARY KEY, v DOUBLE PRECISION",
            |r, _| declare(r.cdc_line("initial: snapshot"), "v", "string"),
        ),
        WIRE,
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_pending_baseline_csv_decimal256_is_accepted_by_check_postgres() {
    let _postgres_cdc = needs::<PostgresCdc>();
    a_pending_baseline_over_columns_the_run_writes_is_accepted(CdcScenario::pg_with(
        "cdcw_csv_pg",
        "id BIGINT PRIMARY KEY, v NUMERIC(10,2)",
        |r, _| as_csv(r.cdc_line("initial: snapshot"), "v"),
    ));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_done_baseline_is_not_admitted_again_postgres() {
    let _postgres_cdc = needs::<PostgresCdc>();
    a_done_baseline_is_not_admitted_again(
        CdcScenario::pg_with("cdcw_done_pg", "id BIGINT PRIMARY KEY, v BIGINT", |r, _| {
            r.cdc_line("initial: snapshot")
        }),
        "v",
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_only_export_is_not_admitted_as_a_batch_postgres() {
    let _postgres_cdc = needs::<PostgresCdc>();
    a_stream_only_export_is_not_admitted_as_a_batch(CdcScenario::pg_with(
        "cdcw_only_pg",
        "id BIGINT PRIMARY KEY, v BIGINT",
        |r, _| declare(r, "v", "string"),
    ));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_pending_baseline_wire_mismatch_is_refused_by_check_mysql() {
    let _mysql_cdc = needs::<MysqlCdc>();
    pending_baseline_is_refused_by_check_like_the_run(
        CdcScenario::mysql_with(
            "cdcw_wire_my",
            "id BIGINT PRIMARY KEY, v VARCHAR(200)",
            |r, _| declare(r.cdc_line("initial: snapshot"), "v", "binary"),
        ),
        WIRE,
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_pending_baseline_csv_decimal256_is_accepted_by_check_mysql() {
    let _mysql_cdc = needs::<MysqlCdc>();
    a_pending_baseline_over_columns_the_run_writes_is_accepted(CdcScenario::mysql_with(
        "cdcw_csv_my",
        "id BIGINT PRIMARY KEY, v DECIMAL(10,2)",
        |r, _| as_csv(r.cdc_line("initial: snapshot"), "v"),
    ));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_done_baseline_is_not_admitted_again_mysql() {
    let _mysql_cdc = needs::<MysqlCdc>();
    a_done_baseline_is_not_admitted_again(
        CdcScenario::mysql_with("cdcw_done_my", "id BIGINT PRIMARY KEY, v BIGINT", |r, _| {
            r.cdc_line("initial: snapshot")
        }),
        "v",
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_only_export_is_not_admitted_as_a_batch_mysql() {
    let _mysql_cdc = needs::<MysqlCdc>();
    a_stream_only_export_is_not_admitted_as_a_batch(CdcScenario::mysql_with(
        "cdcw_only_my",
        "id BIGINT PRIMARY KEY, v BIGINT",
        |r, _| declare(r, "v", "string"),
    ));
}

fn doctor_json(rig: &Rig) -> serde_json::Value {
    let out = rig.cli(&["doctor", "--json"]);
    serde_json::from_slice(&out.stdout).expect("doctor --json parses")
}

fn doctor_all_ok(rig: &Rig) -> serde_json::Value {
    doctor_json(rig)["all_ok"].clone()
}

fn assert_doctor_refuses_and_nothing_was_delivered(rig: &Rig) {
    assert_eq!(
        doctor_all_ok(rig),
        false,
        "doctor passed what the run refuses"
    );
    assert!(
        files_with_extension(&rig.out_dir(), "parquet").is_empty(),
        "a refused run delivered a part"
    );
}

const PREREQUISITE: Refused<'static> = Refused::by_code("RIVET_SOURCE_CDC_PREREQUISITE", 1);

fn prerequisite_refused_alike(rig: &Rig, name: &str) -> String {
    let run = rig.run_args(&["--export", name]);
    assert_refused(&run, PREREQUISITE);
    assert_refused(&rig.cli(&["check", "--export", name]), PREREQUISITE);
    String::from_utf8_lossy(&run.stderr).into_owned()
}

/// `check`, `doctor` and the anchor run all accept the stream of `rig`.
fn admitted_by_check_doctor_and_run(rig: &Rig) {
    both_check_spellings_accept(rig, rig.export_name());
    assert_eq!(
        doctor_all_ok(rig),
        true,
        "doctor refused what the run reads"
    );
    rig.run_ok();
}

/// A replica-set collection `t` holding `{_id: 1, v: "1", kept: 7}`, its change-stream rig, handle and drop guard.
pub(crate) fn kept_document(label: &str) -> (Rig, MongoTest, MongoDbGuard) {
    let (port, db) = (mongo_rs_port(), unique_name(label));
    let m = MongoTest::connect(port, &db);
    let guard = MongoDbGuard {
        port,
        db: db.clone(),
    };
    m.upsert_fields("t", 1, mongodb::bson::doc! { "v": "1", "kept": 7 });
    let rig = Rig::mongo_cdc("t").source_url(&MongoTest::url(port, &db));
    (rig, m, guard)
}

fn a_capture_instance_over_part_of_the_table(label: &str) -> (Rig, MssqlCdcTable) {
    let table = unique_name(label);
    let ci = format!("dbo_{table}");
    mssql_cdc_exec(&format!(
        "CREATE TABLE dbo.{table} (id BIGINT PRIMARY KEY, kept BIGINT, left_out BIGINT)"
    ));
    let guard = MssqlCdcTable {
        table: table.clone(),
        ci: ci.clone(),
    };
    mssql_cdc_exec(&format!(
        "EXEC sys.sp_cdc_enable_table @source_schema=N'dbo', @source_name=N'{table}', \
         @role_name=NULL, @capture_instance=N'{ci}', @captured_column_list=N'id,kept'"
    ));
    let rig = Rig::mssql_cdc(&table, &ci).repoint(&format!("dbo.{table}"));
    (rig, guard)
}

/// The operator-contract row `check_doctor_run_refuse_a_partial_cdc_row_image` on the source `kind`.
fn a_partial_cdc_row_image_is_refused_by_check_doctor_and_run(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(SqlEngine::Pg) => {
            let _postgres_cdc = needs::<PostgresCdc>();
            let cols = "id BIGINT PRIMARY KEY, v BIGINT, kept BIGINT DEFAULT 7";
            let mut scn = CdcScenario::pg_with("cdcw_image_pg", cols, |r, _| r);
            admitted_by_check_doctor_and_run(&scn.rig);
            scn.insert(1);
            scn.rig.run_ok();
            scn.update(1);
            scn.rig.run_ok();
            let read = |col| {
                let mut values = dir_parquet_i64(&scn.rig.out_dir(), col);
                values.sort_unstable();
                values
            };
            assert_eq!(read("v"), [1, 99], "the inserted and the updated value");
            assert_eq!(read("kept"), [7, 7], "the column the update left alone");
        }
        LiveSource::Sql(SqlEngine::Mysql) => {
            let mysql = needs::<Alone<Mysql>>();
            let (root_url, _c, t) = crate::live_cdc::row_metadata_fixture("cdcw_image_my");
            let _names = crate::live_cdc::RowMetadata::set(&mysql, &root_url, "FULL");
            let _image = crate::live_cdc::RowMetadata::set_variable(
                &mysql,
                &root_url,
                "binlog_row_image",
                "MINIMAL",
            );
            let rig = Rig::mysql_cdc(&t.1)
                .source_url(&root_url)
                .cdc_line("initial: snapshot");
            let name = rig.export_name().to_string();
            let said = prerequisite_refused_alike(&rig, &name);
            assert!(said.contains("binlog_row_image = MINIMAL"), "{said}");
            assert_doctor_refuses_and_nothing_was_delivered(&rig);
        }
        LiveSource::Sql(SqlEngine::Mssql) => {
            let _mssql_cdc = needs::<InTurn<MssqlCdc>>();
            let (rig, _table) = a_capture_instance_over_part_of_the_table("cdcw_part_ms");
            let rig = rig.cdc_line("initial: snapshot");
            let name = rig.export_name().to_string();
            let said = prerequisite_refused_alike(&rig, &name);
            assert!(said.contains("2 of 3 columns"), "{said}");
            assert_doctor_refuses_and_nothing_was_delivered(&rig);
        }
        #[cfg(feature = "oracle")]
        LiveSource::Sql(SqlEngine::Oracle) => {
            needs_stream::<()>(kind);
            let t = OracleTable::create("cdcw_img", "id NUMBER(18) PRIMARY KEY, v NUMBER(18)");
            ora_exec(&format!("GRANT SELECT ON {} TO c##rivetcdc", t.name()));
            let rig = Rig::oracle_cdc(t.name()).cdc_line("initial: snapshot");
            let name = rig.export_name().to_string();
            let said = prerequisite_refused_alike(&rig, &name);
            assert!(
                said.contains("SUPPLEMENTAL LOG DATA (ALL) COLUMNS"),
                "{said}"
            );
            assert_doctor_refuses_and_nothing_was_delivered(&rig);
        }
        LiveSource::Mongo => {
            needs_stream::<()>(kind);
            let (rig, m, _guard) = kept_document("cdcw_image_mo");
            admitted_by_check_doctor_and_run(&rig);
            m.upsert_set("t", 1, "v", "99");
            rig.run_ok();
            let update = dir_parquet_display(&rig.out_dir(), "document");
            assert_eq!(update.len(), 1, "{update:?}");
            let document = update[0].as_deref().expect("a document");
            let document: serde_json::Value = serde_json::from_str(document).expect("JSON");
            assert_eq!(document["v"], "99", "the updated field: {document}");
            assert_eq!(document["kept"], 7, "the field it left alone: {document}");
        }
    }
}

fn a_full_capture_instance_then_altered(label: &str, alter: &[&str]) -> (Rig, MssqlCdcTable) {
    let table = unique_name(label);
    let ci = format!("dbo_{table}");
    mssql_cdc_exec(&format!(
        "CREATE TABLE dbo.{table} (id BIGINT PRIMARY KEY, kept BIGINT, gone BIGINT)"
    ));
    let guard = MssqlCdcTable {
        table: table.clone(),
        ci: ci.clone(),
    };
    mssql_cdc_exec(&format!(
        "EXEC sys.sp_cdc_enable_table @source_schema=N'dbo', @source_name=N'{table}', \
         @role_name=NULL, @capture_instance=N'{ci}'"
    ));
    wait_for_a_max_lsn();
    for statement in alter {
        mssql_cdc_exec(&format!("ALTER TABLE dbo.{table} {statement}"));
    }
    let rig = Rig::mssql_cdc(&table, &ci).repoint(&format!("dbo.{table}"));
    (rig, guard)
}

fn a_dropped_column_is_accepted_by_check_doctor_and_run(rig: &Rig) {
    let name = rig.export_name().to_string();
    both_check_spellings_accept(rig, &name);
    let doctor = doctor_json(rig);
    assert_eq!(
        doctor["all_ok"], true,
        "doctor refused a drop the run accepts: {doctor}"
    );
    rig.run_ok();
}

fn doctor_capture_instance_detail(rig: &Rig) -> String {
    let report = doctor_json(rig);
    let checks = report["checks"].as_array().expect("checks array");
    let instance = checks
        .iter()
        .find(|c| {
            c["name"]
                .as_str()
                .is_some_and(|n| n.contains("CDC capture instance"))
        })
        .expect("the capture instance check is present");
    format!("{instance}")
}

fn a_run_over_an_instance_with_no_readable_floor_succeeds(rig: &Rig) {
    rig.run_ok();
}

fn doctor_calls_an_instance_in_no_catalog_missing_at_once(table: &str) {
    let absent = format!("dbo_{table}_absent");
    let rig = Rig::mssql_cdc(table, &absent)
        .repoint(&format!("dbo.{table}"))
        .cdc_line("initial: snapshot");
    let started = std::time::Instant::now();
    let said = doctor_capture_instance_detail(&rig);
    assert!(
        said.contains("cdc.change_tables has no capture instance with this name")
            && said.contains("sp_cdc_enable_table"),
        "doctor names the missing instance and the remedy: {said}"
    );
    assert!(
        !said.contains("capture job"),
        "a missing instance is not a capture job that has not scanned: {said}"
    );
    assert!(
        started.elapsed() < std::time::Duration::from_secs(8),
        "a missing instance is answered without the unscanned wait: {:?}",
        started.elapsed()
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn doctor_does_not_call_an_instance_missing_while_the_capture_job_has_not_reached_it_mssql() {
    let mssql_cdc = needs::<Alone<MssqlCdc>>();
    let _stalled = stall_capture_job(&mssql_cdc);
    let scn = CdcScenario::mssql_with(
        "cdcw_floor_ms",
        "id BIGINT PRIMARY KEY, v BIGINT",
        |r, t| r.repoint(&format!("dbo.{t}")).cdc_line("initial: snapshot"),
    );
    assert_eq!(
        mssql_cdc_query_i64(&format!(
            "SELECT COUNT(*) FROM cdc.change_tables WHERE capture_instance = N'dbo_{}' \
             AND sys.fn_cdc_get_min_lsn(N'dbo_{}') IS NULL",
            scn.table, scn.table
        )),
        1,
        "fixture: the instance is in the catalog and its minimum LSN is NULL"
    );
    let said = doctor_capture_instance_detail(&scn.rig);
    assert!(
        !said.contains("does not exist"),
        "doctor calls an existing instance missing: {said}"
    );
    assert!(
        said.contains("capture job"),
        "doctor names the true state, the capture job has not scanned the instance yet: {said}"
    );
    a_run_over_an_instance_with_no_readable_floor_succeeds(&scn.rig);
    doctor_calls_an_instance_in_no_catalog_missing_at_once(&scn.table);
}

/// A stream that names no capture instance is refused by `check` as by `doctor` and the run.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_change_stream_of_no_capture_instance_is_refused_by_check_doctor_and_run() {
    let _mssql_cdc = needs::<InTurn<MssqlCdc>>();
    let mut scn =
        CdcScenario::mssql_with("cdcw_noci", "id BIGINT PRIMARY KEY, v BIGINT", |r, t| {
            r.repoint(&format!("dbo.{t}"))
        });
    both_check_spellings_accept(&scn.rig, scn.rig.export_name());
    scn.rig
        .replace_cdc_line("capture_instance:", "until_current: true");
    let want = Refused::by_code("RIVET_CONFIG_MODE_SETTING_INVALID", 1);
    for command in ["check", "doctor"] {
        assert_refused(&scn.rig.cli(&[command]), want);
    }
    assert_refused(&scn.rig.run(), want);
}

/// Before the first scan of the capture job the database has no max LSN: `doctor` does not call CDC disabled, the baseline is taken, and the changes since the instance began follow it.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_capture_job_that_has_not_scanned_yet_is_not_called_cdc_off() {
    let mssql_cdc = needs::<InTurn<MssqlCdc>>();
    let db = unique_name("cdcw_unscanned");
    let on = |sql: &str| mssql_cdc_exec(&format!("USE [{db}]; {sql}"));
    let job = |enabled: u8| {
        format!(
            "EXEC msdb.dbo.sp_update_job @job_name = N'cdc.{db}_capture', @enabled = {enabled};"
        )
    };
    let _db = crate::live_cdc_mssql::NoCdcDb::holding(&db, "t");
    on("EXEC sys.sp_cdc_enable_db;");
    on(&format!(
        "EXEC sys.sp_cdc_add_job @job_type = N'capture', @start_job = 0; {}",
        job(0)
    ));
    on(
        "EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N't', @role_name = NULL, \
        @capture_instance = N'dbo_t'; INSERT dbo.t VALUES (2, 20);",
    );
    let max_lsn =
        format!("USE [{db}]; SELECT CASE WHEN sys.fn_cdc_get_max_lsn() IS NULL THEN 0 ELSE 1 END");
    assert_eq!(mssql_cdc_query_i64(&max_lsn), 0, "fixture: no scan yet");

    let rig = Rig::mssql_cdc("dbo.t", "dbo_t")
        .source_url(&mssql_cdc.url().replace("/rivet", &format!("/{db}")))
        .cdc_line("initial: snapshot");
    let report = doctor_json(&rig);
    assert_eq!(report["all_ok"], true, "{report}");
    assert!(
        report.to_string().contains("has not scanned the log yet"),
        "{report}"
    );
    rig.run_ok();
    let ids = |dir: &std::path::Path| {
        let mut ids = dir_parquet_i64(dir, "id");
        ids.sort_unstable();
        ids
    };
    assert_eq!(ids(&rig.out_dir().join("snapshot")), [1, 2]);

    on(&format!(
        "INSERT dbo.t VALUES (3, 30); {} EXEC sys.sp_cdc_start_job @job_type = N'capture';",
        job(1)
    ));
    let captured = format!("USE [{db}]; SELECT COUNT(*) FROM cdc.dbo_t_CT");
    let asked = std::time::Instant::now();
    while mssql_cdc_query_i64(&captured) < 2 {
        assert!(
            asked.elapsed() < std::time::Duration::from_secs(60),
            "fixture: nothing captured"
        );
        std::thread::sleep(std::time::Duration::from_millis(250));
    }
    assert_eq!(
        doctor_all_ok(&rig),
        true,
        "the anchor before the instance is no lost position"
    );
    rig.run_ok();
    let changes: Vec<_> = files_with_extension(&rig.out_dir(), "parquet");
    assert!(!changes.is_empty(), "the second run delivered the changes");
    assert_eq!(
        ids(&rig.out_dir()),
        [2, 3],
        "every change since the instance began"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_added_after_another_was_dropped_is_refused_by_check_doctor_and_run_mssql() {
    let _mssql_cdc = needs::<InTurn<MssqlCdc>>();
    let (rig, _table) = a_full_capture_instance_then_altered(
        "cdcw_swap_ms",
        &["DROP COLUMN gone", "ADD fresh BIGINT NULL"],
    );
    let rig = rig.cdc_line("initial: snapshot");
    let name = rig.export_name().to_string();
    let said = prerequisite_refused_alike(&rig, &name);
    assert!(said.contains("2 of 3 columns"), "{said}");
    assert_doctor_refuses_and_nothing_was_delivered(&rig);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_dropped_after_the_instance_was_created_is_accepted_by_check_and_doctor_mssql() {
    let _mssql_cdc = needs::<InTurn<MssqlCdc>>();
    let (rig, _table) = a_full_capture_instance_then_altered("cdcw_drop_ms", &["DROP COLUMN gone"]);
    a_dropped_column_is_accepted_by_check_doctor_and_run(&rig.cdc_line("initial: snapshot"));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_pending_baseline_wire_mismatch_is_refused_by_check_mssql() {
    let _mssql_cdc = needs::<InTurn<MssqlCdc>>();
    pending_baseline_is_refused_by_check_like_the_run(
        CdcScenario::mssql_with("cdcw_wire_ms", "id BIGINT PRIMARY KEY, v FLOAT", |r, t| {
            declare(
                r.repoint(&format!("dbo.{t}")).cdc_line("initial: snapshot"),
                "v",
                "string",
            )
        }),
        WIRE,
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_done_baseline_is_not_admitted_again_mssql() {
    let _mssql_cdc = needs::<InTurn<MssqlCdc>>();
    a_done_baseline_is_not_admitted_again(
        CdcScenario::mssql_with("cdcw_done_ms", "id BIGINT PRIMARY KEY, v BIGINT", |r, t| {
            r.repoint(&format!("dbo.{t}")).cdc_line("initial: snapshot")
        }),
        "v",
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_only_export_is_not_admitted_as_a_batch_mssql() {
    let _mssql_cdc = needs::<InTurn<MssqlCdc>>();
    a_stream_only_export_is_not_admitted_as_a_batch(CdcScenario::mssql_with(
        "cdcw_only_ms",
        "id BIGINT PRIMARY KEY, v BIGINT",
        |r, t| declare(r.repoint(&format!("dbo.{t}")), "v", "string"),
    ));
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_pending_baseline_wire_mismatch_is_refused_by_check_oracle() {
    let _oracle = needs::<InTurn<Oracle>>();
    pending_baseline_is_refused_by_check_like_the_run(
        CdcScenario::oracle_with("cdcw_wire_or", |r, _| {
            declare(r.cdc_line("initial: snapshot"), "V", "decimal(50,2)")
        }),
        WIRE,
    );
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_done_baseline_is_not_admitted_again_oracle() {
    let _oracle = needs::<InTurn<Oracle>>();
    a_done_baseline_is_not_admitted_again(
        CdcScenario::oracle_with("cdcw_done_or", |r, _| r.cdc_line("initial: snapshot")),
        "V",
    );
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_only_export_is_not_admitted_as_a_batch_oracle() {
    let _oracle = needs::<InTurn<Oracle>>();
    a_stream_only_export_is_not_admitted_as_a_batch(CdcScenario::oracle_with(
        "cdcw_only_or",
        |r, _| declare(r, "V", "string"),
    ));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_pending_baseline_over_columns_the_run_writes_is_accepted_postgres() {
    let _postgres_cdc = needs::<PostgresCdc>();
    a_pending_baseline_over_columns_the_run_writes_is_accepted(CdcScenario::pg_with(
        "cdcw_ok_pg",
        "id BIGINT PRIMARY KEY, v BIGINT",
        |r, _| r.cdc_line("initial: snapshot"),
    ));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_pending_baseline_over_columns_the_run_writes_is_accepted_mysql() {
    let _mysql_cdc = needs::<MysqlCdc>();
    a_pending_baseline_over_columns_the_run_writes_is_accepted(CdcScenario::mysql_with(
        "cdcw_ok_my",
        "id BIGINT PRIMARY KEY, v BIGINT",
        |r, _| r.cdc_line("initial: snapshot"),
    ));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_pending_baseline_over_columns_the_run_writes_is_accepted_mssql() {
    let _mssql_cdc = needs::<InTurn<MssqlCdc>>();
    a_pending_baseline_over_columns_the_run_writes_is_accepted(CdcScenario::mssql_with(
        "cdcw_ok_ms",
        "id BIGINT PRIMARY KEY, v BIGINT",
        |r, t| r.repoint(&format!("dbo.{t}")).cdc_line("initial: snapshot"),
    ));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_pending_baseline_over_columns_the_run_writes_is_accepted_mongo() {
    let _mongo_rs = needs::<MongoRs>();
    a_pending_baseline_over_columns_the_run_writes_is_accepted(CdcScenario::mongo_with(
        "cdcw_ok_mo",
        |r, _| r.cdc_line("initial: snapshot"),
    ));
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_pending_baseline_over_columns_the_run_writes_is_accepted_oracle() {
    let _oracle = needs::<InTurn<Oracle>>();
    a_pending_baseline_over_columns_the_run_writes_is_accepted(CdcScenario::oracle_with(
        "cdcw_ok_or",
        |r, _| r.cdc_line("initial: snapshot"),
    ));
}

/// A numeric, float or text column under an integer override gets the one answer of the override table on the baseline leg and on a stream-only export: the run and both `check` spellings refuse it at plan time, naming the declared type and a remedy a `mode: cdc` export can take.
fn a_non_integer_under_an_integer_override_is_refused_alike_on_every_leg(
    baseline: CdcScenario,
    stream: CdcScenario,
    column: &str,
    literal: &str,
    qualified: impl Fn(&str) -> String,
) {
    for (mut scn, anchored) in [(baseline, false), (stream, true)] {
        if anchored {
            scn.rig.run_ok();
        }
        let t = qualified(&scn.table);
        scn.sql(&format!("INSERT INTO {t} (id, v) VALUES (1, {literal})"));
        scn.settle();
        if anchored {
            scn.rig
                .amend_export_lines(&["columns:", &format!("  {column}: \"int64\"")]);
        }
        let name = scn.rig.export_name().to_string();
        let rig = a_refused_baseline_may_leave_its_schema_and_checkpoint(scn.rig);
        let said = check_and_run_refuse_alike_by(rig, &name, WIRE);
        assert!(said.contains("int64"), "{said}");
        assert!(
            said.contains("a `mode: cdc` export has no `query:`: remove the override"),
            "{said}"
        );
    }
}

fn numeric_scenarios(
    make: impl Fn(&str, bool) -> CdcScenario,
    column: &str,
    literal: &str,
    qualified: impl Fn(&str) -> String,
) {
    a_non_integer_under_an_integer_override_is_refused_alike_on_every_leg(
        make("snap", true),
        make("strm", false),
        column,
        literal,
        qualified,
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_numeric_under_an_integer_override_is_refused_alike_on_every_leg_postgres() {
    let _postgres_cdc = needs::<PostgresCdc>();
    numeric_scenarios(
        |tag, snap| {
            CdcScenario::pg_with(
                &format!("cdcn_{tag}_pg"),
                "id BIGINT PRIMARY KEY, v NUMERIC(10,2)",
                move |r, _| int64_on_the_baseline(r, "v", snap),
            )
        },
        "v",
        "43.00",
        str::to_string,
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_text_under_an_integer_override_is_refused_alike_on_every_leg_postgres() {
    let _postgres_cdc = needs::<PostgresCdc>();
    numeric_scenarios(
        |tag, snap| {
            CdcScenario::pg_with(
                &format!("cdct_{tag}_pg"),
                "id BIGINT PRIMARY KEY, v TEXT",
                move |r, _| int64_on_the_baseline(r, "v", snap),
            )
        },
        "v",
        "'2'",
        str::to_string,
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_numeric_under_an_integer_override_is_refused_alike_on_every_leg_mysql() {
    let _mysql_cdc = needs::<MysqlCdc>();
    numeric_scenarios(
        |tag, snap| {
            CdcScenario::mysql_with(
                &format!("cdcn_{tag}_my"),
                "id BIGINT PRIMARY KEY, v DECIMAL(10,2)",
                move |r, _| int64_on_the_baseline(r, "v", snap),
            )
        },
        "v",
        "43.00",
        str::to_string,
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_numeric_under_an_integer_override_is_refused_alike_on_every_leg_mssql() {
    let _mssql_cdc = needs::<InTurn<MssqlCdc>>();
    numeric_scenarios(
        |tag, snap| {
            CdcScenario::mssql_with(
                &format!("cdcn_{tag}_ms"),
                "id BIGINT PRIMARY KEY, v NUMERIC(10,2)",
                move |r, t| {
                    let r = r.repoint(&format!("dbo.{t}"));
                    int64_on_the_baseline(r, "v", snap)
                },
            )
        },
        "v",
        "43.00",
        |t| format!("dbo.{t}"),
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_text_under_an_integer_override_is_refused_alike_on_every_leg_mssql() {
    let _mssql_cdc = needs::<InTurn<MssqlCdc>>();
    numeric_scenarios(
        |tag, snap| {
            CdcScenario::mssql_with(
                &format!("cdct_{tag}_ms"),
                "id BIGINT PRIMARY KEY, v VARCHAR(20)",
                move |r, t| {
                    let r = r.repoint(&format!("dbo.{t}"));
                    int64_on_the_baseline(r, "v", snap)
                },
            )
        },
        "v",
        "'2'",
        |t| format!("dbo.{t}"),
    );
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_numeric_under_an_integer_override_is_refused_alike_on_every_leg_oracle() {
    let _oracle = needs::<InTurn<Oracle>>();
    numeric_scenarios(
        |tag, snap| {
            CdcScenario::oracle_cols_with(
                &format!("cdcn_{tag}_or"),
                "id NUMBER(18) PRIMARY KEY, v NUMBER(10,2)",
                move |r, _| int64_on_the_baseline(r, "V", snap),
            )
        },
        "V",
        "43.00",
        str::to_string,
    );
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_text_under_an_integer_override_is_refused_alike_on_every_leg_oracle() {
    let _oracle = needs::<InTurn<Oracle>>();
    numeric_scenarios(
        |tag, snap| {
            CdcScenario::oracle_cols_with(
                &format!("cdct_{tag}_or"),
                "id NUMBER(18) PRIMARY KEY, v VARCHAR2(20)",
                move |r, _| int64_on_the_baseline(r, "V", snap),
            )
        },
        "V",
        "'2'",
        str::to_string,
    );
}

/// A json override over a column whose text is never JSON gets the one answer of the override table on the baseline leg and on a stream-only export: `check` and the run refuse it at plan time, and the remedy the refusal prints, applied over the state the refusal left, delivers the row.
fn a_json_override_over_a_never_json_column_is_refused_alike_on_every_leg(
    make: impl Fn(&str, &str, bool) -> CdcScenario,
    column: &str,
    types: &[(&str, &str, &str, bool)],
    text_is_never_json: bool,
    qualified: impl Fn(&str) -> String,
) {
    for (i, (ty, literal, needle, remedy)) in types.iter().enumerate() {
        for (mut scn, anchored) in [
            (make(&format!("snap{i}"), ty, true), false),
            (make(&format!("strm{i}"), ty, false), true),
        ] {
            if anchored {
                scn.rig.run_ok();
            }
            let t = qualified(&scn.table);
            scn.sql(&format!("INSERT INTO {t} (id, v) VALUES (1, {literal})"));
            scn.settle();
            if anchored {
                scn.rig
                    .amend_export_lines(&["columns:", &format!("  {column}: \"json\"")]);
            }
            let name = scn.rig.export_name().to_string();
            scn.rig =
                a_refused_baseline_may_leave_its_schema_and_checkpoint(readback_only(scn.rig));
            let said =
                crate::check_override_wire::check_and_run_refuse_alike_of(&scn.rig, &name, WIRE);
            let text = format!("declare `{column}: text` to deliver the column as text");
            assert_eq!(said.contains(&text), *remedy, "{ty}: {said}");
            assert_eq!(
                said.contains("its text is never JSON"),
                text_is_never_json,
                "{ty}: {said}"
            );
            apply_the_remedy(&mut scn.rig, column, *remedy);
            scn.rig.run_ok();
            if *remedy && !anchored {
                scn.sql(&format!("INSERT INTO {t} (id, v) VALUES (2, {literal})"));
                scn.settle();
                scn.rig.run_ok();
            }
            let spelled = |dir: std::path::PathBuf| -> BTreeSet<String> {
                dir_parquet_display(&dir, column)
                    .into_iter()
                    .flatten()
                    .collect()
            };
            let (baseline, stream) = (
                spelled(scn.rig.out_dir().join("snapshot")),
                spelled(scn.rig.out_dir()),
            );
            let leg = if anchored { &stream } else { &baseline };
            assert!(
                leg.iter().any(|v| v.contains(*needle)),
                "{ty} (remedy text: {remedy}): the remedy ran green and delivered no {needle}: baseline {baseline:?}, stream {stream:?}"
            );
            assert!(
                baseline.is_empty() || stream.is_empty() || baseline == stream,
                "{ty} (remedy text: {remedy}): one `__changes` log holds two spellings: baseline {baseline:?}, stream {stream:?}"
            );
            if *remedy && !anchored {
                assert!(
                    !baseline.is_empty() && !stream.is_empty(),
                    "{ty}: the text remedy must deliver both legs: baseline {baseline:?}, stream {stream:?}"
                );
            }
        }
    }
}

/// Applies the remedy a refusal printed: the column declared `text`, or the override removed.
fn apply_the_remedy(rig: &mut Rig, column: &str, text: bool) {
    let declared = if text {
        format!("  {column}: \"text\"")
    } else {
        "#".to_string()
    };
    rig.replace_export_line(&format!("  {column}:"), &declared);
    if !text {
        rig.replace_export_line("columns:", "#");
    }
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_json_override_over_a_never_json_column_is_refused_alike_on_every_leg_mssql() {
    let _mssql_cdc = needs::<InTurn<MssqlCdc>>();
    let make = |tag: &str, ty: &str, snap: bool| {
        CdcScenario::mssql_with(
            &format!("cdcj_{tag}_ms"),
            &format!("id BIGINT PRIMARY KEY, v {ty}"),
            move |r, t| {
                let r = r.repoint(&format!("dbo.{t}"));
                if snap {
                    declare(r.cdc_line("initial: snapshot"), "v", "json")
                } else {
                    r
                }
            },
        )
    };
    a_json_override_over_a_never_json_column_is_refused_alike_on_every_leg(
        make,
        "v",
        &[
            ("DATETIME2", "'1999-01-02 03:04:05'", "1999-01-02", true),
            (
                "DATETIMEOFFSET",
                "'1999-01-02 03:04:05 +00:00'",
                "1999-01-02",
                true,
            ),
            ("DATE", "'1999-01-02'", "1999-01-02", false),
            (
                "UNIQUEIDENTIFIER",
                "'550e8400-e29b-41d4-a716-446655440000'",
                "550e8400e29b41d4a716446655440000",
                false,
            ),
            ("XML", "'<a>1</a>'", "<a>1</a>", true),
            (
                "GEOGRAPHY",
                "geography::STGeomFromText('POINT(1 2)', 4326)",
                "e6100000",
                true,
            ),
            (
                "GEOMETRY",
                "geometry::STGeomFromText('POINT(1 2)', 0)",
                "00000000",
                true,
            ),
            ("HIERARCHYID", "hierarchyid::Parse('/1/')", "58", true),
            ("SQL_VARIANT", "CAST(N'abc' AS SQL_VARIANT)", "abc", true),
        ],
        true,
        |t| format!("dbo.{t}"),
    );
    a_json_override_over_a_never_json_column_is_refused_alike_on_every_leg(
        |tag, ty, snap| make(&format!("b{tag}"), ty, snap),
        "v",
        &[
            ("VARBINARY(8)", "0x01020304", "01020304", false),
            ("BINARY(4)", "0x0A0B0C0D", "0a0b0c0d", false),
        ],
        false,
        |t| format!("dbo.{t}"),
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_json_override_over_a_never_json_column_is_refused_alike_on_every_leg_mysql() {
    let _mysql_cdc = needs::<MysqlCdc>();
    a_json_override_over_a_never_json_column_is_refused_alike_on_every_leg(
        |tag, ty, snap| {
            CdcScenario::mysql_with(
                &format!("cdcj_{tag}_my"),
                &format!("id BIGINT PRIMARY KEY, v {ty}"),
                move |r, _| {
                    if snap {
                        declare(r.cdc_line("initial: snapshot"), "v", "json")
                    } else {
                        r
                    }
                },
            )
        },
        "v",
        &[
            ("DATE", "'1999-01-02'", "1999-01-02", true),
            ("DATETIME", "'1999-01-02 03:04:05'", "1999-01-02", true),
            (
                "TIMESTAMP NULL",
                "'1999-01-02 03:04:05'",
                "1999-01-02",
                true,
            ),
            ("TIME", "'03:04:05'", "03:04:05", false),
            ("BIT(1)", "b'1'", "\u{1}", true),
            ("BIT(8)", "b'00000101'", "\u{5}", true),
            ("BINARY(4)", "X'01020304'", "\u{1}\u{2}\u{3}\u{4}", true),
            ("VARBINARY(8)", "X'01020304'", "\u{1}\u{2}\u{3}\u{4}", true),
            ("BLOB", "X'01020304'", "\u{1}\u{2}\u{3}\u{4}", true),
        ],
        true,
        str::to_string,
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_json_override_over_a_never_json_column_is_refused_alike_on_every_leg_postgres() {
    let _postgres_cdc = needs::<PostgresCdc>();
    let pair = unique_name("cdcj_pair");
    let _pair = CdcPgType::create(&pair);
    let row = format!("ROW(1, 'x')::{pair}");
    a_json_override_over_a_never_json_column_is_refused_alike_on_every_leg(
        |tag, ty, snap| {
            CdcScenario::pg_with(
                &format!("cdcj_{tag}_pg"),
                &format!("id BIGINT PRIMARY KEY, v {ty}"),
                move |r, _| {
                    if snap {
                        declare(r.cdc_line("initial: snapshot"), "v", "json")
                    } else {
                        r
                    }
                },
            )
        },
        "v",
        &[
            ("DATE", "'1999-01-02'", "1999-01-02", true),
            ("TIME", "'03:04:05'", "03:04:05", true),
            ("TIMESTAMP", "'1999-01-02 03:04:05'", "1999-01-02", true),
            (
                "TIMESTAMPTZ",
                "'1999-01-02 03:04:05+00'",
                "1999-01-02",
                true,
            ),
            (
                "UUID",
                "'550e8400-e29b-41d4-a716-446655440000'",
                "550e8400-e29b-41d4-a716-446655440000",
                true,
            ),
            ("INTERVAL", "'1 day'", "P1D", true),
            ("XML", "'<a>1</a>'", "<a>1</a>", true),
            ("INET", "'10.0.0.1'", "10.0.0.1", true),
            ("POINT", "'(1,2)'", "(1,2)", true),
            ("INT4RANGE", "'[1,5)'", "[1,5)", true),
            ("TSVECTOR", "'a b'", "'a'", true),
            (pair.as_str(), row.as_str(), "(1,x)", true),
        ],
        true,
        str::to_string,
    );
}

struct CdcPgType(String);

impl CdcPgType {
    fn create(name: &str) -> Self {
        let mut pg = postgres::Client::connect(postgres_cdc_url(), postgres::NoTls)
            .expect("connect the cdc stand");
        pg.batch_execute(&format!("CREATE TYPE {name} AS (a INT, b TEXT)"))
            .expect("create the composite");
        Self(name.to_string())
    }
}

impl Drop for CdcPgType {
    fn drop(&mut self) {
        if let Ok(mut pg) = postgres::Client::connect(postgres_cdc_url(), postgres::NoTls) {
            let _ = pg.batch_execute(&format!("DROP TYPE IF EXISTS {} CASCADE", self.0));
        }
    }
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_json_override_over_a_never_json_column_is_refused_alike_on_every_leg_oracle() {
    let _oracle = needs::<InTurn<Oracle>>();
    a_json_override_over_a_never_json_column_is_refused_alike_on_every_leg(
        |tag, ty, snap| {
            CdcScenario::oracle_cols_with(
                &format!("cdcj_{tag}_or"),
                &format!("id NUMBER(18) PRIMARY KEY, v {ty}"),
                move |r, _| {
                    if snap {
                        declare(r.cdc_line("initial: snapshot"), "V", "json")
                    } else {
                        r
                    }
                },
            )
        },
        "V",
        &[
            ("DATE", "DATE '1999-01-02'", "1999-01-02", true),
            (
                "TIMESTAMP WITH LOCAL TIME ZONE",
                "TIMESTAMP '1999-01-02 03:04:05 +00:00'",
                "1999-01-02",
                true,
            ),
            ("RAW(8)", "HEXTORAW('0102')", "0102", true),
        ],
        true,
        str::to_string,
    );
    a_cdc_export_of_an_xmltype_table_is_refused_as_unmineable();
}

#[cfg(feature = "oracle")]
const XMLTYPE_DOCUMENT: &str = "<a>1</a>";

/// Every parquet part under `dir` at any depth (the snapshot leg writes under `snapshot/`); 0 when `dir` does not exist.
#[cfg(feature = "oracle")]
fn parts_under(dir: &std::path::Path) -> usize {
    std::fs::read_dir(dir).map_or(0, |entries| {
        entries
            .flatten()
            .map(|e| {
                let path = e.path();
                if path.is_dir() {
                    parts_under(&path)
                } else {
                    usize::from(path.extension().is_some_and(|x| x == "parquet"))
                }
            })
            .sum()
    })
}

/// A CDC export of a table holding an XMLTYPE column stops UNSUPPORTED, in `run` and in `check` alike, on the snapshot and the stream leg whatever `columns:` declares, and leaves no part at any depth of the output.
#[cfg(feature = "oracle")]
fn a_cdc_export_of_an_xmltype_table_is_refused_as_unmineable() {
    let unsupported = Refused::by_code("RIVET_SOURCE_CDC_TABLE_UNSUPPORTED", 1);
    let scenario = |tag: &str, snapshot_as: Option<&'static str>| {
        let mut scn = CdcScenario::oracle_cols_with(
            &format!("cdcj_x{tag}_or"),
            "id NUMBER(18) PRIMARY KEY, v XMLTYPE",
            move |r, _| match snapshot_as {
                Some(declared) => declare(r.cdc_line("initial: snapshot"), "V", declared),
                None => r,
            },
        );
        let table = scn.table.clone();
        scn.sql(&format!(
            "INSERT INTO {table} (id, v) VALUES (1, XMLTYPE('{XMLTYPE_DOCUMENT}'))"
        ));
        scn
    };
    let left_parts = std::cell::RefCell::new(Vec::<String>::new());
    let run_refuses = |rig: &Rig, name: &str, tag: &str| {
        let run = rig.run_args(&["--export", name]);
        assert_refused(&run, unsupported);
        let said = String::from_utf8_lossy(&run.stderr).into_owned();
        assert!(said.contains("V XMLTYPE"), "{tag}: {said}");
        let checked = rig.cli(&["check", "--export", name]);
        assert_refused(&checked, unsupported);
        let said = String::from_utf8_lossy(&checked.stderr).into_owned();
        assert!(said.contains("V XMLTYPE"), "{tag} check: {said}");
        let reported = rig.cli(&["check", "--export", name, "--type-report"]);
        assert_refused(&reported, unsupported);
        let said = String::from_utf8_lossy(&reported.stderr).into_owned();
        assert!(
            said.contains("V XMLTYPE"),
            "{tag} check --type-report: {said}"
        );
        let left = parts_under(&rig.out_dir());
        if left > 0 {
            left_parts
                .borrow_mut()
                .push(format!("{tag}: {left} part(s)"));
        }
    };
    let mut snap = scenario("snapjson", Some("json"));
    let name = snap.rig.export_name().to_string();
    snap.rig = a_refused_baseline_may_leave_its_schema_and_checkpoint(readback_only(snap.rig));
    run_refuses(&snap.rig, &name, "snapshot, json");
    apply_the_remedy(&mut snap.rig, "V", true);
    run_refuses(&snap.rig, &name, "snapshot, text");
    for (tag, declared) in [("strm", None), ("strmjson", Some("json"))] {
        let mut scn = scenario(tag, None);
        if let Some(d) = declared {
            scn.rig
                .amend_export_lines(&["columns:", &format!("  V: \"{d}\"")]);
        }
        let name = scn.rig.export_name().to_string();
        run_refuses(&readback_only(scn.rig), &name, tag);
    }
    let left = left_parts.into_inner();
    assert!(left.is_empty(), "a refused run left parts: {left:?}");
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_partial_cdc_row_image_is_refused_by_check_doctor_and_run_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_partial_cdc_row_image_is_refused_by_check_doctor_and_run(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_partial_cdc_row_image_is_refused_by_check_doctor_and_run_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_partial_cdc_row_image_is_refused_by_check_doctor_and_run(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_partial_cdc_row_image_is_refused_by_check_doctor_and_run_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_partial_cdc_row_image_is_refused_by_check_doctor_and_run(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_partial_cdc_row_image_is_refused_by_check_doctor_and_run_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_partial_cdc_row_image_is_refused_by_check_doctor_and_run(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_partial_cdc_row_image_is_refused_by_check_doctor_and_run_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_partial_cdc_row_image_is_refused_by_check_doctor_and_run(SourceType::Mongo)
}

// @generated end
