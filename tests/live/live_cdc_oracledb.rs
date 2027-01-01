//! Live Oracle CDC (LogMiner, ADR-0037) through the Rig.

use std::path::Path;

use crate::common::need::*;
use crate::common::*;
use crate::live_cdc::{
    SPILL_CRASH_ROWS, assert_spilled_transaction_whole_once, crash_with_a_spilled_tail,
};
use crate::live_cdc_batch_values::ungraded;
use rivet::config::SourceType;

/// A `RIVET` table the capture user can read, logged with ALL columns (a whole row per change).
pub(crate) fn cdc_table(prefix: &str, columns: &str) -> OracleTable {
    logged(OracleTable::create(prefix, columns))
}

/// `t`, logged with ALL columns and readable by the capture user.
fn logged(t: OracleTable) -> OracleTable {
    ora_exec(&format!(
        "ALTER TABLE {} ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS",
        t.name()
    ));
    ora_exec(&format!(
        "GRANT SELECT, FLASHBACK ON {} TO c##rivetcdc",
        t.name()
    ));
    t
}

fn rig(t: &OracleTable, ckpt: &Path, out: &Path) -> Rig {
    std::fs::create_dir_all(out).unwrap();
    Rig::oracle_cdc(t.name())
        .checkpoint_path(ckpt.to_path_buf())
        .dest_path(out.to_path_buf())
}

/// A captured table of `cols` whose every clean run DuckDB compares with the source.
fn graded(label: &str, cols: &str) -> CdcScenario {
    CdcScenario::oracle_cols_with(label, cols, |rig, _| rig.duckdb_oracle())
}

/// Run `rig`, then require `ids` distinct ids over all its runs.
fn run_and_assert_complete(rig: &Rig, ids: i64, why: &str) {
    rig.run_ok();
    rig.assert_complete("ID", ids, why);
}

/// Run `rig`, then require `changes` distinct changes over all its runs, and read the last one's.
fn changes_and_assert_complete(rig: &Rig, changes: i64, why: &str) -> Vec<CdcChange> {
    rig.run_ok();
    rig.assert_complete("(__pos, __seq)", changes, why);
    read_cdc_changes(&rig.out_dir())
}

/// Two runs of `rig` are refused with each of `words`, and leave the one row delivered before them.
fn refused_and_assert_complete(rig: &Rig, words: &[&str]) {
    for _ in 0..2 {
        let err = rig.run_expect_fail();
        assert!(words.iter().all(|w| err.contains(w)), "{err}");
    }
    rig.assert_complete("ID", 1, "the row delivered before the refusal");
}

/// Commit the row `(id, v)` into `table`.
fn put(table: &str, id: i64, v: i64) {
    ora_exec(&format!("INSERT INTO {table} VALUES ({id}, {v})"));
}

/// Three `(id, v)` capture tables and their config spellings (`RIVET.<name>`).
pub(crate) fn ora_trio(label: &str) -> (Vec<OracleTable>, [String; 3]) {
    let tables: Vec<OracleTable> = ["a", "b", "c"]
        .iter()
        .map(|x| {
            cdc_table(
                &format!("{label}_{x}"),
                "id NUMBER(18) PRIMARY KEY, v NUMBER(18)",
            )
        })
        .collect();
    let names = [0, 1, 2].map(|i| format!("RIVET.{}", tables[i].name()));
    (tables, names)
}

fn ops(v: &[(i64, &str)]) -> Vec<(i64, String)> {
    v.iter().map(|(i, o)| (*i, o.to_string())).collect()
}

/// An `int4` override on an integer NUMBER holding a value past int32 fails the CDC run by column, like batch.
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_an_int_override_on_a_number_past_int32_fails_by_column_not_null() {
    let _oracle = needs::<InTurn<Oracle>>();
    let d = tempfile::tempdir().unwrap();
    let t = cdc_table("ora_cover", "id NUMBER(18) PRIMARY KEY, amount NUMBER(18)");
    let ckpt = d.path().join("cdc.ckpt");
    let over = r#"columns: { AMOUNT: int4 }"#;
    rig(&t, &ckpt, &d.path().join("anchor"))
        .export_line(over)
        .run_ok();
    let anchored = std::fs::read(&ckpt).unwrap();
    ora_exec(&format!("INSERT INTO {} VALUES (1, 5000000000)", t.name()));

    let batch = Rig::oracle_batch(t.name())
        .export_line(over)
        .run_expect_fail();
    let out = rig(&t, &ckpt, &d.path().join("out"))
        .export_line(over)
        .run_args(&[]);
    assert_refused(
        &out,
        Refused::by_code("RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5),
    );
    let err = String::from_utf8_lossy(&out.stderr).to_string();
    assert!(
        err.contains("column 'AMOUNT' is Int32") && err.contains("\"5000000000\""),
        "CDC must refuse naming the column, its type and the value: {err}\nbatch: {batch}"
    );
    assert_eq!(
        std::fs::read(&ckpt).unwrap(),
        anchored,
        "a refused flush must not advance the checkpoint past the row"
    );
}

/// A `date` override on a DATE holding 13:14 refuses the flush by column instead of dropping the time, and never checkpoints.
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_a_date_override_refuses_a_time_of_day_not_drops_it() {
    let _oracle = needs::<InTurn<Oracle>>();
    let d = tempfile::tempdir().unwrap();
    let t = cdc_table("ora_cdate", "id NUMBER(18) PRIMARY KEY, dt DATE");
    let ckpt = d.path().join("cdc.ckpt");
    let over = r#"columns: { DT: date }"#;
    rig(&t, &ckpt, &d.path().join("anchor"))
        .export_line(over)
        .run_ok();
    let anchored = std::fs::read(&ckpt).unwrap();
    ora_exec(&format!(
        "INSERT INTO {} VALUES (1, TO_DATE('2024-03-15 13:14:00', 'YYYY-MM-DD HH24:MI:SS'))",
        t.name()
    ));

    let err = rig(&t, &ckpt, &d.path().join("out"))
        .export_line(over)
        .run_expect_fail();
    assert!(
        err.contains("RIVET_SOURCE_VALUE_UNREPRESENTABLE")
            && err.contains("column 'DT' is Date32")
            && err.contains("has a time of day, which a `date` override would drop"),
        "CDC must refuse naming the column and the dropped time: {err}"
    );
    assert_eq!(
        std::fs::read(&ckpt).unwrap(),
        anchored,
        "a refused flush must not advance the checkpoint past the row"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_lost_checkpoint_is_refused_not_reanchored() {
    let _oracle = needs::<InTurn<Oracle>>();
    let mut s = CdcScenario::oracle_with("ora_ckno", |r, _| r);
    assert_a_lost_checkpoint_is_refused_not_reanchored(&mut s, false);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_state_reset_lifts_a_lost_checkpoint_refusal() {
    let _oracle = needs::<InTurn<Oracle>>();
    let mut s = CdcScenario::oracle_with("ora_ckrst", |r, _| r);
    assert_state_reset_lifts_a_lost_checkpoint_refusal(&mut s);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_transaction_open_across_a_run_keeps_its_early_rows() {
    let _oracle = needs::<InTurn<Oracle>>();
    let d = tempfile::tempdir().unwrap();
    let t = cdc_table("ora_cspan", "id NUMBER(18) PRIMARY KEY, v NUMBER(18)");
    let ckpt = d.path().join("cdc.ckpt");
    rig(&t, &ckpt, &d.path().join("anchor")).run_ok();

    let open = ora_conn();
    open.execute(&format!("INSERT INTO {} VALUES (1, 10)", t.name()), &[])
        .unwrap();
    ora_exec(&format!("INSERT INTO {} VALUES (2, 20)", t.name()));
    let out1 = d.path().join("out1");
    rig(&t, &ckpt, &out1).run_ok();
    assert_eq!(
        cdc_id_ops(&out1),
        ops(&[(2, "insert")]),
        "only the committed row"
    );

    open.execute(&format!("INSERT INTO {} VALUES (3, 30)", t.name()), &[])
        .unwrap();
    open.commit().unwrap();
    let out2 = d.path().join("out2");
    rig(&t, &ckpt, &out2).run_ok();
    assert_eq!(
        cdc_id_ops(&out2),
        ops(&[(1, "insert"), (3, "insert")]),
        "the spanning transaction arrives whole, its pre-run row included"
    );
}

/// The key of a captured table is read once in a run, by a statement that binds its name, which the server parses once for every table. Fix cell of #1884.
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_reads_the_key_of_a_table_without_its_name_in_the_statement() {
    let _oracle = needs::<InTurn<Oracle>>();
    let (forward, via) = respelled_source(oracle_cdc_url());
    let mut scn = CdcScenario::oracle_with("bound_or", |r, _| r.source_url(&via));
    scn.rig.run_ok();
    scn.insert(1);
    scn.settle();
    let before = forward.sent_count("all_constraints");
    scn.rig.run_ok();
    assert_eq!(cdc_id_ops(&scn.rig.out_dir()), ops(&[(1, "insert")]));
    let asked = forward.sent_count("all_constraints") - before;
    assert_eq!(asked, 1, "a run reads the key once");
    let named = format!(
        "c.constraint_type = 'P' AND c.table_name = '{}'",
        scn.table.to_uppercase()
    );
    let named = forward.sent_count(&named);
    assert_eq!(named, 0, "the statement holds the table's name");
}

/// A primary-key UPDATE is a delete of the old key then an insert of the new row (ADR-0030).
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_a_primary_key_update_is_a_delete_then_an_insert() {
    let _oracle = needs::<InTurn<Oracle>>();
    let d = tempfile::tempdir().unwrap();
    let t = cdc_table("ora_pkmv", "v NUMBER(18), id NUMBER(18) PRIMARY KEY");
    let ckpt = d.path().join("cdc.ckpt");
    rig(&t, &ckpt, &d.path().join("anchor")).run_ok();
    ora_exec(&format!(
        "INSERT INTO {} (v, id) SELECT level * 10, level FROM dual CONNECT BY level <= 3",
        t.name()
    ));
    ora_exec(&format!("UPDATE {} SET id = 9 WHERE id = 3", t.name()));
    ora_exec(&format!("UPDATE {} SET id = id + 1 WHERE id < 9", t.name()));
    let out = d.path().join("out");
    rig(&t, &ckpt, &out).run_ok();
    let changes = read_cdc_changes(&out);
    let del = changes
        .iter()
        .find(|c| c.id == 3 && c.op == "delete" && c.v == 30);
    let ins = changes.iter().find(|c| c.id == 9 && c.op == "insert");
    assert!(
        del.zip(ins)
            .is_some_and(|(d, i)| d.pos == i.pos && i.seq > d.seq && i.v == 30),
        "3 -> 9 is the old row's delete then the new row's insert at one position: {changes:?}"
    );
    let source: i64 = ora_text_rows(&format!(
        "SELECT TO_CHAR(SUM(v * 1000 + id)) FROM {}",
        t.name()
    ))[0][0]
        .as_deref()
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(source, 10_002 + 20_003 + 30_009);
    let keyed: Vec<CdcChange> = changes
        .into_iter()
        .map(|c| CdcChange {
            v: c.v * 1000 + c.id,
            ..c
        })
        .collect();
    assert_eq!(
        deduped_current_sum(keyed, SourceType::Oracle),
        source,
        "deduped by (__pos, __seq), the capture holds exactly the source's rows"
    );
}

/// NULL written over a trailing NULL: the redo names no row, and the change is delivered, alone and between two key moves of its row.
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_an_update_that_changes_nothing_does_not_stop_the_stream() {
    let (_oracle, _duckdb) = needs::<(InTurn<Oracle>, DuckDb)>();
    let mut s = graded(
        "ora_noop",
        "id NUMBER(18) PRIMARY KEY, v NUMBER(18), bd BINARY_DOUBLE DEFAULT BINARY_DOUBLE_NAN, \
         note NVARCHAR2(20)",
    );
    let name = s.table.clone();
    (1..=3).for_each(|id| s.insert(id));
    s.rig.run_ok();
    s.sql(&format!("UPDATE {name} SET note = NULL WHERE id = 2"));
    ora_exec(&format!(
        "BEGIN UPDATE {name} SET id = id + 10; UPDATE {name} SET note = NULL WHERE id = 12; \
         UPDATE {name} SET id = 23 - id; END;"
    ));
    let changes = changes_and_assert_complete(
        &s.rig,
        14,
        "every change once: 2 updates that change nothing and 6 key moves of two rows each",
    );
    let unmoved: Vec<_> = changes
        .iter()
        .filter(|c| c.op == "update")
        .map(|c| (c.id, c.v))
        .collect();
    assert_eq!(unmoved, vec![(2, 2), (12, 2)], "{changes:?}");
    let keyed: Vec<CdcChange> = changes
        .into_iter()
        .map(|c| CdcChange {
            v: c.v * 1000 + c.id,
            ..c
        })
        .collect();
    assert_eq!(
        deduped_current_sum(keyed, SourceType::Oracle),
        1_012 + 2_011 + 3_010,
        "deduped by (__pos, __seq), the capture holds exactly the source's rows"
    );
}

/// Rows that differ ONLY in their key, renumbered by one statement.
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_a_renumber_over_rows_with_equal_images_keeps_every_row() {
    let _oracle = needs::<InTurn<Oracle>>();
    let d = tempfile::tempdir().unwrap();
    let t = cdc_table("ora_pkeq", "v NUMBER(18), id NUMBER(18) PRIMARY KEY");
    let ckpt = d.path().join("cdc.ckpt");
    rig(&t, &ckpt, &d.path().join("anchor")).run_ok();
    ora_exec(&format!(
        "INSERT INTO {} (v, id) SELECT 7, level FROM dual CONNECT BY level <= 4",
        t.name()
    ));
    ora_exec(&format!("UPDATE {} SET id = id + 1", t.name()));
    let out = d.path().join("out");
    rig(&t, &ckpt, &out).run_ok();
    let source: i64 = ora_text_rows(&format!(
        "SELECT TO_CHAR(SUM(v * 1000 + id)) FROM {}",
        t.name()
    ))[0][0]
        .as_deref()
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(source, 7_002 + 7_003 + 7_004 + 7_005);
    let keyed: Vec<CdcChange> = read_cdc_changes(&out)
        .into_iter()
        .map(|c| CdcChange {
            v: c.v * 1000 + c.id,
            ..c
        })
        .collect();
    assert_eq!(
        deduped_current_sum(keyed, SourceType::Oracle),
        source,
        "deduped by (__pos, __seq), the capture holds keys 2..=5, one row each"
    );
}

/// The change events the wide-row cell captures: two inserts, and a delete and an insert for each of the two key moves.
const WIDE_ROW_EVENTS: usize = 6;

/// A heap row of more than 255 columns (stored as chained pieces) whose key moves.
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_a_key_move_of_a_row_wider_than_255_columns_is_captured_not_refused() {
    let _oracle = needs::<InTurn<Oracle>>();
    let wide: String = (1..=278).map(|i| format!(", c{i} NUMBER(18)")).collect();
    for (prefix, cols, changes) in [(
        "ora_wide",
        format!("v NUMBER(18), id NUMBER(18) PRIMARY KEY{wide}"),
        [
            "INSERT INTO {t} (v, id, c278) VALUES (10, 1, 5)",
            "INSERT INTO {t} (v, id, c278) VALUES (10, 2, 5)",
            "UPDATE {t} SET id = id + 1, c278 = 6",
        ],
    )] {
        let d = tempfile::tempdir().unwrap();
        let t = cdc_table(prefix, &cols);
        let ckpt = d.path().join("cdc.ckpt");
        rig(&t, &ckpt, &d.path().join("anchor")).run_ok();
        for sql in &changes {
            ora_exec(&sql.replace("{t}", t.name()));
        }
        let out = d.path().join("out");
        rig(&t, &ckpt, &out).run_ok();
        let source: i64 = ora_text_rows(&format!(
            "SELECT TO_CHAR(SUM(v * 1000 + id)) FROM {}",
            t.name()
        ))[0][0]
            .as_deref()
            .unwrap()
            .parse()
            .unwrap();
        let captured = read_cdc_changes(&out);
        let shape: Vec<(i64, String)> = captured.iter().map(|c| (c.id, c.op.clone())).collect();
        assert_eq!(
            captured.len(),
            WIDE_ROW_EVENTS,
            "{prefix}: two inserts and two key moves are six events, none read twice: {shape:?}"
        );
        let keyed: Vec<CdcChange> = captured
            .into_iter()
            .map(|c| CdcChange {
                v: c.v * 1000 + c.id,
                ..c
            })
            .collect();
        assert_eq!(
            deduped_current_sum(keyed, SourceType::Oracle),
            source,
            "{prefix}: the deduped capture is the source"
        );
    }
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_sum_reconciles_across_intra_txn_updates() {
    let _oracle = needs::<InTurn<Oracle>>();
    let d = tempfile::tempdir().unwrap();
    let t = cdc_table(
        "ora_csum",
        "id NUMBER(18) PRIMARY KEY, v NUMBER(18) NOT NULL",
    );
    let ckpt = d.path().join("cdc.ckpt");
    rig(&t, &ckpt, &d.path().join("anchor")).run_ok();
    for txn in cdc_sum_workload(t.name()) {
        ora_tx(&txn);
    }
    let source_sum: i64 =
        ora_text_rows(&format!("SELECT TO_CHAR(NVL(SUM(v), 0)) FROM {}", t.name()))[0][0]
            .as_deref()
            .unwrap()
            .parse()
            .unwrap();
    let out = d.path().join("out");
    rig(&t, &ckpt, &out).run_ok();
    let changes = read_cdc_changes(&out);
    assert!(
        intra_txn_multi_change_count(&changes) > 0,
        "the workload must touch one key several times per transaction"
    );
    assert_eq!(
        deduped_current_sum(changes, SourceType::Oracle),
        source_sum,
        "deduped by (__pos, __seq), the capture sums to the source"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn roast_oracle_cdc_large_transaction_is_atomic_across_a_mid_flush_crash() {
    let _oracle = needs::<InTurn<Oracle>>();
    let d = tempfile::tempdir().unwrap();
    let t = cdc_table("ora_cbig", "id NUMBER(18) PRIMARY KEY, v NUMBER(18)");
    let ckpt = d.path().join("cdc.ckpt");
    rig(&t, &ckpt, &d.path().join("anchor")).run_ok();
    ora_tx(
        &(1..=12)
            .map(|i| format!("INSERT INTO {} VALUES ({i}, {i})", t.name()))
            .collect::<Vec<_>>(),
    );
    let crash = d.path().join("crash");
    let crashed = rig(&t, &ckpt, &crash)
        .cdc("rollover: 5")
        .run_with_envs(&[("RIVET_TEST_PANIC_AT", "cdc_after_ack")]);
    assert!(
        !crashed.status.success(),
        "the injected crash fails the run"
    );
    let out2 = d.path().join("out2");
    rig(&t, &ckpt, &out2).cdc("rollover: 5").run_ok();
    let mut ids: Vec<i64> = cdc_id_ops(&crash)
        .into_iter()
        .chain(cdc_id_ops(&out2))
        .map(|(i, _)| i)
        .collect();
    ids.sort_unstable();
    ids.dedup();
    assert_eq!(
        ids,
        (1..=12).collect::<Vec<_>>(),
        "no row of the transaction is lost"
    );
}

/// An anchor pinned while other sessions commit records a real low-water SCN, never 0.
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_anchor_under_concurrent_commits_never_records_low_water_zero() {
    let _oracle = needs::<InTurn<Oracle>>();
    let d = tempfile::tempdir().unwrap();
    let t = cdc_table("ora_clw", "id NUMBER(18) PRIMARY KEY");
    let churn = OracleTable::create("ora_clw_churn", "id NUMBER(18)");
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let loaders: Vec<_> = (0..6)
        .map(|_| {
            let sql = format!(
                "BEGIN FOR i IN 1..500 LOOP INSERT INTO {} VALUES (i); COMMIT; END LOOP; END;",
                churn.name()
            );
            let stop = stop.clone();
            std::thread::spawn(move || {
                let conn = ora_conn();
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    conn.execute(&sql, &[]).unwrap();
                }
            })
        })
        .collect();
    let low_waters: Vec<String> = (0..5)
        .map(|i| {
            let ckpt = d.path().join(format!("cdc{i}.ckpt"));
            rig(&t, &ckpt, &d.path().join(format!("out{i}"))).run_ok();
            let v: serde_json::Value =
                serde_json::from_str(&std::fs::read_to_string(&ckpt).unwrap()).unwrap();
            v["low_water"].as_str().unwrap().to_string()
        })
        .collect();
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    for l in loaders {
        l.join().unwrap();
    }
    assert!(
        !low_waters.iter().any(|l| l == "0"),
        "a transaction with no start SCN yet must not pin the anchor at SCN 0: {low_waters:?}"
    );
    for i in 0..5 {
        let ckpt = d.path().join(format!("cdc{i}.ckpt"));
        rig(&t, &ckpt, &d.path().join(format!("resume{i}"))).run_ok();
    }
}

/// A checkpoint whose low-water is 0, as rivet 0.30 could write it, is refused as that defect.
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_a_0_30_low_water_zero_checkpoint_is_refused_precisely_not_as_lost() {
    let _oracle = needs::<InTurn<Oracle>>();
    let d = tempfile::tempdir().unwrap();
    let t = cdc_table("ora_clw0", "id NUMBER(18) PRIMARY KEY");
    let ckpt = d.path().join("cdc.ckpt");
    rig(&t, &ckpt, &d.path().join("anchor")).run_ok();
    rewrite_checkpoint(&ckpt, |v| v["low_water"] = "0".into());
    ora_exec(&format!("INSERT INTO {} VALUES (1)", t.name()));
    let rig = rig(&t, &ckpt, &d.path().join("out"));
    let doctor = rig.cli(&["doctor"]);
    let said = format!(
        "{}{}",
        String::from_utf8_lossy(&doctor.stdout),
        String::from_utf8_lossy(&doctor.stderr)
    );
    assert!(
        !doctor.status.success() && said.contains("records a low-water SCN of 0"),
        "doctor names the unusable checkpoint before a run does: {said}"
    );
    let err = rig.run_expect_fail();
    assert!(err.contains("records a low-water SCN of 0"), "{err}");
    assert!(err.contains(REBASELINE_REMEDY), "{err}");
    assert!(!err.contains("LOST"), "{err}");
}

/// An Oracle UPDATE of one column still carries the untouched ones, and a DELETE the whole row.
pub(crate) fn typed_columns_of_an_update_and_a_delete() {
    let d = tempfile::tempdir().unwrap();
    let t = cdc_table(
        "ora_cupd",
        "id NUMBER(18) PRIMARY KEY, v NUMBER(18), amount NUMBER(12,2), note VARCHAR2(20)",
    );
    ora_exec(&format!(
        "INSERT INTO {} VALUES (1, 10, 1.25, 'keep')",
        t.name()
    ));
    ora_exec(&format!(
        "INSERT INTO {} VALUES (2, 20, 2.50, 'gone')",
        t.name()
    ));
    let ckpt = d.path().join("cdc.ckpt");
    rig(&t, &ckpt, &d.path().join("anchor")).run_ok();
    ora_exec(&format!("UPDATE {} SET v = 11 WHERE id = 1", t.name()));
    ora_exec(&format!("DELETE FROM {} WHERE id = 2", t.name()));
    let out = d.path().join("out");
    rig(&t, &ckpt, &out).run_ok();
    assert_eq!(cdc_id_ops(&out), ops(&[(1, "update"), (2, "delete")]));
    let rows = duckdb_run_sql_json(&format!(
        "SELECT ID, __op, CAST(AMOUNT AS VARCHAR), NOTE FROM read_parquet('{}/*.parquet') \
         ORDER BY 1",
        stage_for_duckdb(&out)
    ));
    let expect = serde_json::json!([
        ["1", "update", "1.25", "keep"],
        ["2", "delete", "2.50", "gone"]
    ]);
    assert_eq!(
        rows["rows"], expect,
        "an UPDATE of one column still carries the untouched ones, and a DELETE the whole row"
    );
}

/// The types the preview captures, with edge values.
pub(crate) fn type_table() -> OracleTable {
    cdc_table(
        "ora_ctypes",
        "id NUMBER(10) PRIMARY KEY, n_bare NUMBER, n_dec NUMBER(38,10), n_int NUMBER(9), \
         n_big NUMBER(18), bf BINARY_FLOAT, bd BINARY_DOUBLE, d DATE, ts TIMESTAMP(6), \
         ts9 TIMESTAMP(9), tstz TIMESTAMP(6) WITH TIME ZONE, \
         tsltz TIMESTAMP(6) WITH LOCAL TIME ZONE, vc VARCHAR2(100 CHAR), nvc NVARCHAR2(50), \
         ch CHAR(5 CHAR), rw RAW(16), ym INTERVAL YEAR(9) TO MONTH, \
         ids INTERVAL DAY(9) TO SECOND(9), rid ROWID",
    )
}

pub(crate) fn seed_types(table: &str) {
    seed_types_with(table, "");
}

/// The rows of [`seed_types`], each followed by `rest`.
fn seed_types_with(table: &str, rest: &str) {
    let rows = [
        "1, 123.45, 1.5, 42, 9007199254740993, 1.5, 2.25, \
         TO_DATE('2024-02-29 13:14:15','YYYY-MM-DD HH24:MI:SS'), \
         TO_TIMESTAMP('2024-02-29 13:14:15.123456','YYYY-MM-DD HH24:MI:SS.FF'), \
         TO_TIMESTAMP('2024-02-29 13:14:15.123456789','YYYY-MM-DD HH24:MI:SS.FF'), \
         TO_TIMESTAMP_TZ('2024-02-29 10:00:00.5 +02:00','YYYY-MM-DD HH24:MI:SS.FF TZH:TZM'), \
         TO_TIMESTAMP_TZ('2024-02-29 10:00:00 -03:00','YYYY-MM-DD HH24:MI:SS TZH:TZM'), \
         'it''s, \"q\"', N'unicode ✓', 'ab', HEXTORAW('00FF10'), \
         INTERVAL '-1200-3' YEAR(4) TO MONTH, \
         INTERVAL '-5 04:03:02.123456' DAY(4) TO SECOND(9), CHARTOROWID('AAAR3sAAEAAAACXA+/')",
        "2, 12345678901234567890.123456789, 1234567890123456789012345678.0123456789, \
         -999999999, -999999999999999999, BINARY_FLOAT_NAN, BINARY_DOUBLE_INFINITY, \
         TO_DATE('0001-01-01','YYYY-MM-DD'), \
         TO_TIMESTAMP('9999-12-31 23:59:59.999999','YYYY-MM-DD HH24:MI:SS.FF'), NULL, \
         TO_TIMESTAMP_TZ('2024-07-01 10:00:00 Europe/Berlin','YYYY-MM-DD HH24:MI:SS TZR'), \
         NULL, '   ', NULL, 'x', HEXTORAW('01'), INTERVAL '0-0' YEAR TO MONTH, \
         INTERVAL '0 00:00:00' DAY TO SECOND, CHARTOROWID('0000000F.0003.0001')",
        "3, 1E124, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, '', N'日本語', \
         NULL, NULL, NULL, NULL, NULL",
        "4, -0.000000000000000000000000000000000000001, 0.5, 0, 0, -0.1, 0.1, NULL, NULL, \
         NULL, NULL, NULL, NULL, NULL, NULL, NULL, INTERVAL '-0-1' YEAR TO MONTH, \
         INTERVAL '-1 02:03:04.000000005' DAY TO SECOND(9), CHARTOROWID('12ABCDEF.0123.03FF')",
    ];
    let rows = rows.map(|row| format!("{row}{rest}"));
    add_each(table, &rows.each_ref().map(String::as_str));
}

/// Add each of `rows` to `table`, a transaction a row.
fn add_each(table: &str, rows: &[&str]) {
    for row in rows {
        ora_exec(&format!("INSERT INTO {table} VALUES ({row})"));
    }
}

/// SQL for every column of the parquet under `dir` (CDC meta columns dropped when `cdc`), by `ID`.
fn cells_sql(dir: &Path, cdc: bool) -> String {
    let cols = if cdc {
        "* EXCLUDE (__op, __pos, __seq)"
    } else {
        "*"
    };
    let newest = if cdc {
        "QUALIFY row_number() OVER (PARTITION BY ID ORDER BY __pos DESC, __seq DESC) = 1"
    } else {
        ""
    };
    format!(
        "SELECT {cols} FROM read_parquet('{}/*.parquet') {newest} ORDER BY ID",
        stage_for_duckdb(dir)
    )
}

/// The four seeded rows of a [`type_table`] the stream left, read as `cdc`, are the ones batch left under `batch`.
fn assert_stream_cells_are_batch(cdc: &serde_json::Value, batch: &Path, why: &str) {
    let batch = duckdb_run_sql_json(&cells_sql(batch, false));
    assert_eq!(
        cdc["rows"].as_array().map(Vec::len),
        Some(4),
        "every seeded row is captured: {cdc}"
    );
    assert_eq!(
        (&cdc["columns"], &cdc["rows"]),
        (&batch["columns"], &batch["rows"]),
        "{why}"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_non_utc_session_matches_batch() {
    let (_oracle, _duckdb) = needs::<(InTurn<Oracle>, DuckDb)>();
    struct Trigger;
    impl Drop for Trigger {
        fn drop(&mut self) {
            let _ = ora_system_conn().execute("DROP TRIGGER system.rivet_cdc_odd_session", &[]);
        }
    }
    ora_system_exec(
        "CREATE OR REPLACE TRIGGER system.rivet_cdc_odd_session AFTER LOGON ON c##rivetcdc.SCHEMA \
         BEGIN \
           EXECUTE IMMEDIATE q'[ALTER SESSION SET NLS_DATE_FORMAT = 'DD-MON-RR']'; \
           EXECUTE IMMEDIATE q'[ALTER SESSION SET NLS_TIMESTAMP_FORMAT = 'DD-MON-RR HH.MI.SSXFF AM']'; \
           EXECUTE IMMEDIATE q'[ALTER SESSION SET NLS_TIMESTAMP_TZ_FORMAT = 'DD-MON-RR HH.MI.SSXFF AM TZR']'; \
           EXECUTE IMMEDIATE q'[ALTER SESSION SET NLS_NUMERIC_CHARACTERS = ',.']'; \
           EXECUTE IMMEDIATE q'[ALTER SESSION SET TIME_ZONE = 'Asia/Tokyo']'; \
         END;",
    );
    let _trigger = Trigger;
    let d = tempfile::tempdir().unwrap();
    let t = type_table();
    let ckpt = d.path().join("cdc.ckpt");
    let declared = "columns: {TS9: timestamp}";
    rig(&t, &ckpt, &d.path().join("anchor"))
        .export_line(declared)
        .run_ok();
    seed_types(t.name());
    let cdc_out = d.path().join("cdc");
    let ran = rig(&t, &ckpt, &cdc_out).export_line(declared).run();
    let said = String::from_utf8_lossy(&ran.stderr);
    assert!(ran.status.success(), "{said}");
    assert!(
        !said.contains(UNREAD_TEXT),
        "every captured type is read from the printed text: {said}"
    );
    let batch = Rig::oracle_batch(t.name()).export_line(declared);
    batch.run_ok();
    assert_stream_cells_are_batch(
        &duckdb_run_sql_json(&cells_sql(&cdc_out, true)),
        &batch.out_dir(),
        "an odd capture session decodes every value exactly as the batch export",
    );
    assert_eq!(
        (utc_micros(&cdc_out, "TSTZ"), utc_micros(&cdc_out, "TSLTZ")),
        (
            [
                (1, Some(1_709_193_600_500_000)),
                (2, Some(1_719_820_800_000_000))
            ]
            .into(),
            [(1, Some(1_709_211_600_000_000)), (2, None)].into()
        ),
        "10:00:00.5 +02:00 and 10:00 Europe/Berlin (summer); 10:00 -03:00: their UTC instants"
    );
}

/// The microsecond-timestamp column `col` of ids 1 and 2 under `dir`, as raw UTC microseconds.
fn utc_micros(dir: &Path, col: &str) -> std::collections::BTreeMap<i64, Option<i64>> {
    use arrow::array::{Array, AsArray};
    use arrow::datatypes::{DataType, Int64Type, TimeUnit};
    let mut out = std::collections::BTreeMap::new();
    for b in read_all_parts(dir) {
        let ts = b
            .column_by_name(col)
            .unwrap_or_else(|| panic!("{col} column"));
        assert!(
            matches!(
                ts.data_type(),
                DataType::Timestamp(TimeUnit::Microsecond, _)
            ),
            "{col} is {:?}",
            ts.data_type()
        );
        let ts = arrow::compute::cast(ts, &DataType::Int64).unwrap();
        let (ts, ids) = (
            ts.as_primitive::<Int64Type>(),
            arrow::compute::cast(b.column_by_name("ID").expect("ID"), &DataType::Int64).unwrap(),
        );
        let ids = ids.as_primitive::<Int64Type>();
        for i in 0..b.num_rows() {
            if ids.value(i) <= 2 {
                out.insert(ids.value(i), (!ts.is_null(i)).then(|| ts.value(i)));
            }
        }
    }
    out
}

/// Drops a view on scope exit.
struct OraView(String);
impl Drop for OraView {
    fn drop(&mut self) {
        let sql = format!("DROP VIEW {}", self.0);
        let _ = std::panic::catch_unwind(|| ora_exec(&sql));
    }
}

/// A VIEW exists and has columns, but no redo ever names it.
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_refuses_a_view_before_the_first_ack() {
    let _oracle = needs::<InTurn<Oracle>>();
    let d = tempfile::tempdir().unwrap();
    let base = cdc_table("ora_cvb", "id NUMBER(18) PRIMARY KEY, v NUMBER(18)");
    let view = OraView(format!("{}_V", base.name()));
    ora_exec(&format!(
        "CREATE VIEW {} AS SELECT id, v FROM {}",
        view.0,
        base.name()
    ));
    ora_exec(&format!(
        "GRANT SELECT, FLASHBACK ON {} TO c##rivetcdc",
        view.0
    ));
    ora_exec(&format!("INSERT INTO {} VALUES (1, 10)", base.name()));
    let (ckpt, out) = (d.path().join("cdc.ckpt"), d.path().join("out"));
    std::fs::create_dir_all(&out).unwrap();
    let err = Rig::oracle_cdc(&view.0)
        .checkpoint_path(ckpt.clone())
        .dest_path(out.clone())
        .run_expect_fail();
    assert!(
        err.contains(&view.0),
        "the refusal must name the view: {err}"
    );
    assert_eq!(
        total_parquet_rows(&out),
        0,
        "a refused view delivers nothing"
    );
    assert_refused_before_any_write(&out, &ckpt);
}

/// A change written before an ALTER and mined after it cannot be decoded by the online dictionary.
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_a_change_older_than_an_alter_is_refused_by_code() {
    let _oracle = needs::<InTurn<Oracle>>();
    let d = tempfile::tempdir().unwrap();
    let t = cdc_table("ora_cmid", "id NUMBER(18) PRIMARY KEY, v NUMBER(18)");
    let ckpt = d.path().join("cdc.ckpt");
    let anchor = rig(&t, &ckpt, &d.path().join("anchor"));
    anchor.run_ok();
    let anchored = std::fs::read(&ckpt).unwrap();
    ora_exec(&format!("INSERT INTO {} VALUES (1, 10)", t.name()));
    ora_exec(&format!("ALTER TABLE {} ADD (w NUMBER(18))", t.name()));
    let out = d.path().join("out");
    let err = anchor.twin().dest_path(out.clone()).run_expect_fail();
    assert!(
        err.contains("[RIVET_SOURCE_CDC_UNDECODABLE]"),
        "the pre-ALTER change must be refused by code: {err}"
    );
    assert_eq!(
        total_parquet_rows(&out),
        0,
        "a refused window delivers nothing"
    );
    assert_eq!(
        std::fs::read(&ckpt).unwrap(),
        anchored,
        "the checkpoint must not advance past the refused change"
    );
}

/// Two tables in one export share one mining window and one checkpoint.
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_two_tables_share_one_window_and_resume() {
    let _oracle = needs::<InTurn<Oracle>>();
    let d = tempfile::tempdir().unwrap();
    let (tables, names) = ora_trio("ora_cmux");
    let ckpt = d.path().join("cdc.ckpt");
    let both = [names[0].as_str(), names[1].as_str()];
    let run_into = |dir: &str| {
        let out = d.path().join(dir);
        rig(&tables[0], &ckpt, &out).tables(&both).run_ok();
        out
    };
    run_into("anchor");
    ora_tx(&[
        format!("INSERT INTO {} VALUES (1, 10)", tables[0].name()),
        format!("INSERT INTO {} VALUES (2, 20)", tables[1].name()),
    ]);
    ora_exec(&format!("INSERT INTO {} VALUES (3, 30)", tables[2].name()));
    let out1 = run_into("out1");
    let per_table = |out: &Path, i: usize| {
        let prefix = std::fs::read_dir(out)
            .unwrap()
            .flatten()
            .map(|e| e.path())
            .find(|p| p.is_dir() && p.to_string_lossy().contains(tables[i].name()))
            .unwrap_or_else(|| {
                panic!(
                    "no sub-prefix for {} under {}",
                    tables[i].name(),
                    out.display()
                )
            });
        cdc_id_ops(&prefix)
    };
    assert_eq!(
        (per_table(&out1, 0), per_table(&out1, 1)),
        (ops(&[(1, "insert")]), ops(&[(2, "insert")])),
        "one transaction over two captured tables lands in each table's prefix"
    );
    ora_exec(&format!("INSERT INTO {} VALUES (4, 40)", tables[1].name()));
    let out2 = run_into("out2");
    assert!(
        per_table(&out2, 0).is_empty(),
        "run 2 has nothing new for the first table"
    );
    assert_eq!(
        per_table(&out2, 1),
        ops(&[(4, "insert")]),
        "run 2 delivers only the change after run 1's checkpoint"
    );
}

/// One block that inserts row `id` and ends it with `commit`.
fn committed_row(table: &str, id: &str, commit: &str) -> String {
    format!("BEGIN INSERT INTO {table} VALUES ({id}, {id}); {commit}; END;")
}

/// Commits whose redo is still in the server's memory at a run's bound are delivered, not skipped; the trickle keeps the server from flushing it on its own.
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_commits_not_yet_on_disk_at_the_bound_are_delivered() {
    let (_oracle, _duckdb) = needs::<(InTurn<Oracle>, DuckDb)>();
    let mut s = graded("ora_nowait", "id NUMBER(18) PRIMARY KEY, v NUMBER(18)");
    s.rig.run_ok();
    let table = s.table.clone();
    let mut writer = BgWriter::spawn(move |stop| {
        let conn = ora_conn();
        let mut id = 0;
        while !stop.load(std::sync::atomic::Ordering::Relaxed) {
            id += 1;
            let row = committed_row(&table, &id.to_string(), "COMMIT WRITE BATCH NOWAIT");
            conn.execute(&row, &[]).unwrap();
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
    });
    for _ in 0..8 {
        s.rig.run_ok();
    }
    writer.stop();
    let committed = s.count();
    assert!(committed > 100, "fixture: the writer committed");
    run_and_assert_complete(&s.rig, committed, "every commit is delivered once");
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_mixed_transaction_ending_on_uncaptured_table() {
    let _oracle = needs::<InTurn<Oracle>>();
    let d = tempfile::tempdir().unwrap();
    let orders = cdc_table("ora_cmixo", "id NUMBER(18) PRIMARY KEY, v NUMBER(18)");
    let audit = cdc_table("ora_cmixa", "id NUMBER(18) PRIMARY KEY, v NUMBER(18)");
    let ckpt = d.path().join("cdc.ckpt");
    rig(&orders, &ckpt, &d.path().join("anchor")).run_ok();
    ora_tx(&[
        format!("INSERT INTO {} VALUES (1, 10)", orders.name()),
        format!("INSERT INTO {} VALUES (1, 99)", audit.name()),
    ]);
    let out1 = d.path().join("out1");
    rig(&orders, &ckpt, &out1).run_ok();
    assert_eq!(
        cdc_id_ops(&out1),
        ops(&[(1, "insert")]),
        "exactly the orders row"
    );
    let out2 = d.path().join("out2");
    rig(&orders, &ckpt, &out2).run_ok();
    assert!(
        cdc_id_ops(&out2).is_empty(),
        "the mixed transaction is not re-read"
    );
}

/// Run `rig` expecting the TRUNCATE refusal; a pass shows what it captured instead.
pub(crate) fn expect_truncate_refusal(rig: &Rig, out: &Path, table: &str, ctx: &str) {
    let r = rig.run_args(&[]);
    let err = String::from_utf8_lossy(&r.stderr);
    assert!(
        !r.status.success(),
        "{ctx}: the run must refuse the TRUNCATE, but exited 0 having captured {:?}",
        cdc_id_ops(out)
    );
    assert!(
        err.contains(&format!("oracle cdc: `RIVET.{table}` was TRUNCATEd"))
            && err.contains(REBASELINE_REMEDY)
            && err.contains("RIVET_SOURCE_CDC_TRUNCATED"),
        "{ctx}: stderr:\n{err}"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_refuses_a_truncate_of_a_captured_table_on_every_rerun() {
    let _oracle = needs::<InTurn<Oracle>>();
    let d = tempfile::tempdir().unwrap();
    let t = cdc_table("ora_ctr", "id NUMBER(18) PRIMARY KEY, v NUMBER(18)");
    let ckpt = d.path().join("cdc.ckpt");
    rig(&t, &ckpt, &d.path().join("anchor")).run_ok();
    ora_exec(&format!("INSERT INTO {} VALUES (1, 10)", t.name()));
    ora_exec(&format!("INSERT INTO {} VALUES (2, 20)", t.name()));
    let out1 = d.path().join("out1");
    rig(&t, &ckpt, &out1).run_ok();
    assert_eq!(cdc_id_ops(&out1), ops(&[(1, "insert"), (2, "insert")]));
    ora_exec(&format!("TRUNCATE TABLE {}", t.name()));
    ora_exec(&format!("INSERT INTO {} VALUES (3, 30)", t.name()));
    let out2 = d.path().join("out2");
    expect_truncate_refusal(&rig(&t, &ckpt, &out2), &out2, t.name(), "run 2");
    let out3 = d.path().join("out3");
    expect_truncate_refusal(&rig(&t, &ckpt, &out3), &out3, t.name(), "run 3");
    assert!(
        cdc_id_ops(&out2).is_empty() && cdc_id_ops(&out3).is_empty(),
        "nothing past the truncate is delivered"
    );
}

/// Rows written past the buffer cache (`APPEND`) reach the stream as inserts, long and multi-table ones included.
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_a_direct_path_insert_is_delivered() {
    let (_oracle, _duckdb) = needs::<(InTurn<Oracle>, DuckDb)>();
    let mut s = graded(
        "ora_direct",
        "id NUMBER(18) PRIMARY KEY, v NUMBER(18), note VARCHAR2(4000)",
    );
    let t = s.table.clone();
    s.insert(1);
    s.rig.run_ok();
    for write in [
        format!(
            "INSERT /*+ APPEND */ INTO {t} SELECT 10 + level, 10 + level, 'd' FROM dual CONNECT BY level <= 5"
        ),
        format!("INSERT /*+ APPEND */ INTO {t} SELECT 20, 20, RPAD('d', 4000, 'd') FROM dual"),
        format!(
            "MERGE /*+ APPEND */ INTO {t} t USING (SELECT level + 14 id FROM dual CONNECT BY level <= 3) s \
             ON (t.id = s.id) WHEN MATCHED THEN UPDATE SET v = 1500 \
             WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.id, 'm')"
        ),
    ] {
        ora_exec(&write);
    }
    s.insert(30);
    changes_and_assert_complete(
        &s.rig,
        10,
        "1 plain insert, 8 direct ones and the update of the merge",
    );
    let count = |op: &str| {
        read_cdc_changes(&s.rig.out_dir())
            .iter()
            .filter(|c| c.op == op)
            .count()
    };
    assert_eq!(
        (count("insert"), count("update"), count("delete")),
        (9, 1, 0)
    );
}

/// Every DDL that takes rows out of a captured table, or swaps others in, without row changes stops the stream on every run.
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_refuses_a_ddl_that_moves_rows_without_row_changes() {
    let (_oracle, _duckdb) = needs::<(InTurn<Oracle>, DuckDb)>();
    const COLS: &str = "id NUMBER(18) NOT NULL, v NUMBER(18) NOT NULL";
    const PARTS: &str = "PARTITION BY RANGE (v) (PARTITION p1 VALUES LESS THAN (10), \
                         PARTITION p2 VALUES LESS THAN (MAXVALUE))";
    let plain = OracleTable::create("ora_rm_x", COLS);
    let parted = OracleTable::create("ora_rm_p", COLS);
    let parent = OracleTable::create("ora_rm_up", "id NUMBER(18) PRIMARY KEY");
    ora_exec(&format!("ALTER TABLE {} MODIFY {PARTS}", parted.name()));
    ora_exec(&format!("INSERT INTO {} VALUES (1)", parent.name()));
    let (x, p, up) = (plain.name(), parted.name(), parent.name());
    let cases: [(&str, bool, String); 7] = [
        (
            "rename and back",
            false,
            "ALTER TABLE {t} RENAME TO {t}_away; ALTER TABLE {t}_away RENAME TO {t}".into(),
        ),
        (
            "drop partition",
            true,
            "ALTER TABLE {t} DROP PARTITION p1".into(),
        ),
        (
            "exchange",
            true,
            format!("ALTER TABLE {{t}} EXCHANGE PARTITION p1 WITH TABLE {x}"),
        ),
        (
            "exchange from the other side",
            false,
            format!("ALTER TABLE {p} EXCHANGE PARTITION p1 WITH TABLE {{t}}"),
        ),
        (
            "move including rows",
            false,
            "ALTER TABLE {t} MOVE INCLUDING ROWS WHERE id > 1".into(),
        ),
        (
            "truncate of a parent",
            false,
            format!("TRUNCATE TABLE {up} CASCADE"),
        ),
        ("drop and create", false, String::new()),
    ];
    for (what, partitioned, ddl) in cases {
        let d = tempfile::tempdir().unwrap();
        let t = cdc_table("ora_rm", COLS);
        let name = t.name().to_string();
        if partitioned {
            ora_exec(&format!("ALTER TABLE {name} MODIFY {PARTS}"));
        }
        if what == "truncate of a parent" {
            ora_exec(&format!(
                "ALTER TABLE {name} ADD FOREIGN KEY (id) REFERENCES {up} (id) ON DELETE CASCADE"
            ));
        }
        let ckpt = d.path().join("cdc.ckpt");
        let keyed = |t: &OracleTable, out: &Path| rig(t, &ckpt, out).census_key("ID");
        keyed(&t, &d.path().join("anchor")).run_ok();
        put(&name, 1, 1);
        let out1 = d.path().join("out1");
        let before = keyed(&t, &out1).duckdb_oracle();
        run_and_assert_complete(&before, 1, what);
        let _guard = if ddl.is_empty() {
            drop(t);
            Some(logged(OracleTable::create_exact(&name, COLS)))
        } else {
            for one in ddl.replace("{t}", &name).split("; ") {
                ora_exec(one);
            }
            Some(t)
        };
        let t = OracleTable::adopt(name.clone());
        for run in ["run 2", "run 3"] {
            let out = d.path().join(run);
            let r = keyed(&t, &out).run_args(&[]);
            let err = String::from_utf8_lossy(&r.stderr);
            assert_eq!(r.status.code(), Some(5), "{what}, {run}: {err}");
            assert!(
                err.contains("RIVET_SOURCE_CDC_TRUNCATED")
                    && err.contains(&format!("oracle cdc: `RIVET.{name}`"))
                    && err.contains(REBASELINE_REMEDY),
                "{what}, {run}: {err}"
            );
            assert!(
                cdc_id_ops(&out).is_empty(),
                "{what}, {run}: nothing is delivered"
            );
        }
    }
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_truncate_refusal_delivers_the_rows_before_it_once() {
    let (_oracle, _duckdb) = needs::<(InTurn<Oracle>, DuckDb)>();
    let d = tempfile::tempdir().unwrap();
    let t = cdc_table(
        "ora_ctp",
        "id NUMBER(18) PRIMARY KEY, v NUMBER(18), d DATE NOT NULL",
    );
    ora_exec(&format!(
        "ALTER TABLE {} MODIFY PARTITION BY RANGE (d) (PARTITION p1 VALUES LESS THAN \
         (DATE '2025-01-01'), PARTITION p2 VALUES LESS THAN (MAXVALUE))",
        t.name()
    ));
    let ckpt = d.path().join("cdc.ckpt");
    rig(&t, &ckpt, &d.path().join("anchor")).run_ok();
    for (id, day) in [(1, "2024-01-01"), (2, "2026-01-01")] {
        ora_exec(&format!(
            "INSERT INTO {} VALUES ({id}, {id}0, DATE '{day}')",
            t.name()
        ));
    }
    ora_exec(&format!(
        "ALTER TABLE {} TRUNCATE PARTITION p1 UPDATE INDEXES",
        t.name()
    ));
    ora_exec(&format!(
        "INSERT INTO {} VALUES (3, 30, DATE '2024-02-01')",
        t.name()
    ));
    let refusing = |out: &std::path::Path| {
        rig(&t, &ckpt, out).a_failed_run_may_leave(
            &[
                Leftover::OrphanPart,
                Leftover::FileLog,
                Leftover::CdcFlush,
                Leftover::CdcCheckpoint,
            ],
            "the stream delivers the rows it read before the TRUNCATE it refuses, and its checkpoint follows them",
        )
    };
    let out1 = d.path().join("out1");
    expect_truncate_refusal(&refusing(&out1), &out1, t.name(), "run 1");
    let out2 = d.path().join("out2");
    expect_truncate_refusal(&refusing(&out2), &out2, t.name(), "run 2");
    let mut all = cdc_id_ops(&out1);
    all.extend(cdc_id_ops(&out2));
    assert_eq!(
        all,
        ops(&[(1, "insert"), (2, "insert")]),
        "the rows before the truncate land once, and none after it"
    );
    assert_eq!(
        duckdb_dir_scalar(&out1, "count(*) * 100 + sum(\"ID\")", None),
        203,
        "DuckDB reads exactly ids 1 and 2 in run 1's parts"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_a_truncate_of_an_uncaptured_table_does_not_refuse() {
    let _oracle = needs::<InTurn<Oracle>>();
    let d = tempfile::tempdir().unwrap();
    let orders = cdc_table("ora_ctuo", "id NUMBER(18) PRIMARY KEY, v NUMBER(18)");
    let other = cdc_table("ora_ctuu", "id NUMBER(18) PRIMARY KEY, v NUMBER(18)");
    let ckpt = d.path().join("cdc.ckpt");
    rig(&orders, &ckpt, &d.path().join("anchor")).run_ok();
    put(orders.name(), 1, 10);
    put(other.name(), 1, 99);
    ora_exec(&format!("TRUNCATE TABLE {}", other.name()));
    put(orders.name(), 2, 20);
    let out = d.path().join("out");
    rig(&orders, &ckpt, &out).run_ok();
    assert_eq!(cdc_id_ops(&out), ops(&[(1, "insert"), (2, "insert")]));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_schema_qualified_table_config_captures_events() {
    let _oracle = needs::<InTurn<Oracle>>();
    let d = tempfile::tempdir().unwrap();
    let t = cdc_table("ora_cq", "id NUMBER(18) PRIMARY KEY, v NUMBER(18)");
    let ckpt = d.path().join("cdc.ckpt");
    let lower = format!("rivet.{}", t.name().to_lowercase());
    let r = |out: &Path| rig(&t, &ckpt, out).tables(&[lower.as_str()]);
    r(&d.path().join("anchor")).run_ok();
    ora_exec(&format!("INSERT INTO {} VALUES (7, 70)", t.name()));
    let out = d.path().join("out");
    r(&out).run_ok();
    assert_eq!(cdc_id_ops(&out), ops(&[(7, "insert")]));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_corrupt_checkpoint_fails_loud_not_silently_absent() {
    let _oracle = needs::<InTurn<Oracle>>();
    let d = tempfile::tempdir().unwrap();
    let t = cdc_table("ora_cbad", "id NUMBER(18) PRIMARY KEY, v NUMBER(18)");
    let ckpt = d.path().join("cdc.ckpt");
    std::fs::write(&ckpt, "{\"low_water\": \"12").unwrap();
    let err = rig(&t, &ckpt, &d.path().join("out")).run_expect_fail();
    assert!(err.contains("corrupt or truncated"), "{err}");
    assert!(
        err.contains("Error: [RIVET_SOURCE_CDC_CHECKPOINT_INVALID]")
            && err.contains(REBASELINE_REMEDY),
        "refused by code, ending with the re-baseline remedy:\n{err}"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_checkpoint_from_another_database_is_refused() {
    let _oracle = needs::<InTurn<Oracle>>();
    let d = tempfile::tempdir().unwrap();
    let t = cdc_table("ora_cdbid", "id NUMBER(18) PRIMARY KEY, v NUMBER(18)");
    let ckpt = d.path().join("cdc.ckpt");
    rig(&t, &ckpt, &d.path().join("anchor")).run_ok();
    rewrite_checkpoint(&ckpt, |v| v["dbid"] = "1".into());
    let err = rig(&t, &ckpt, &d.path().join("out")).run_expect_fail();
    assert!(err.contains("written against another database"), "{err}");
}

/// The capture account reads the PDB's incarnation, as doctor reports, and a checkpoint from an earlier one is refused.
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_checkpoint_from_before_a_pdb_rewind_is_refused() {
    let (_oracle, _duckdb) = needs::<(InTurn<Oracle>, DuckDb)>();
    let mut s = graded("ora_rewind", "id NUMBER(18) PRIMARY KEY, v NUMBER(18)");
    s.rig.run_ok();
    let doctor = s.rig.cli(&["doctor"]);
    let said = String::from_utf8_lossy(&doctor.stdout);
    for line in [
        "[OK]  CDC tables — 1 table(s) capturable",
        "[OK]  CDC supplemental logging — ALL COLUMNS logging on every captured table",
        "[OK]  CDC redo mining — ARCHIVELOG + minimal supplemental logging (DBID ",
    ] {
        assert!(said.contains(line), "{line}\n{said}");
    }
    assert!(!said.contains("cannot see a flashback"), "{said}");
    s.insert(1);
    s.rig.run_ok();
    s.insert(2);
    rewrite_checkpoint(&s.rig.checkpoint(), |v| {
        let at: u64 = v["pdb_incarnation"].as_str().unwrap().parse().unwrap();
        v["pdb_incarnation"] = (at + 1).to_string().into();
    });
    refused_and_assert_complete(&s.rig, &["was rewound"]);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_table_without_all_column_logging_is_refused() {
    let _oracle = needs::<InTurn<Oracle>>();
    let d = tempfile::tempdir().unwrap();
    let t = OracleTable::create("ora_cnolog", "id NUMBER(18) PRIMARY KEY, v NUMBER(18)");
    ora_exec(&format!(
        "GRANT SELECT, FLASHBACK ON {} TO c##rivetcdc",
        t.name()
    ));
    let err = rig(&t, &d.path().join("cdc.ckpt"), &d.path().join("out")).run_expect_fail();
    assert!(
        err.contains("ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS"),
        "the refusal names the statement that fixes it: {err}"
    );
}

/// Under `initial: snapshot` the logging refusal comes before the anchor and the snapshot leg write anything.
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_initial_snapshot_is_refused_before_any_write() {
    let _oracle = needs::<InTurn<Oracle>>();
    let d = tempfile::tempdir().unwrap();
    let t = OracleTable::create("ora_csnaplog", "id NUMBER(18) PRIMARY KEY, v NUMBER(18)");
    ora_exec(&format!(
        "GRANT SELECT, FLASHBACK ON {} TO c##rivetcdc",
        t.name()
    ));
    ora_exec(&format!("INSERT INTO {} VALUES (1, 1)", t.name()));
    let (ckpt, out) = (d.path().join("cdc.ckpt"), d.path().join("out"));
    let err = rig(&t, &ckpt, &out)
        .cdc("initial: snapshot")
        .run_expect_fail();
    assert!(err.contains("[RIVET_SOURCE_CDC_PREREQUISITE]"), "{err}");
    assert_refused_before_any_write(&out, &ckpt);
}

/// A NUMBER infinity in the stream stops the run by the batch export's code and names its column, on a retry too.
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_a_number_infinity_is_refused_by_code() {
    let (_oracle, _duckdb) = needs::<(InTurn<Oracle>, DuckDb)>();
    let mut s = graded(
        "ora_inf",
        "id NUMBER(18) PRIMARY KEY, v NUMBER(18), f FLOAT",
    );
    s.rig.run_ok();
    s.insert(1);
    s.rig.run_ok();
    let t = s.table.clone();
    s.sql(&format!(
        "UPDATE {t} SET f = UTL_RAW.CAST_TO_NUMBER('FF65') WHERE id = 1"
    ));
    for _ in 0..2 {
        let err = s.rig.run_expect_fail();
        assert!(
            err.contains("RIVET_SOURCE_VALUE_UNREPRESENTABLE") && err.contains("`.F holds"),
            "{err}"
        );
    }
    s.rig
        .assert_complete("ID", 1, "only the row both modes can write is delivered");
}

/// A captured text with half of a surrogate pair stops the stream by code and column, never delivered with a replaced character, and the value corrected at the source does not lift it; the re-baseline the text names delivers the source.
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_half_of_a_surrogate_pair_is_refused_until_the_stream_is_rebaselined() {
    let (_oracle, _duckdb) = needs::<(InTurn<Oracle>, DuckDb)>();
    for columns in ["n NVARCHAR2(20)", "n NVARCHAR2(20), c CLOB", "n NCLOB"] {
        let mut s = graded(
            "ora_half",
            &format!("id NUMBER(18) PRIMARY KEY, v NUMBER(18), {columns}"),
        );
        ora_await_history(&s.table);
        s.rig.run_ok();
        s.insert(1);
        s.rig.run_ok();
        let (t, half) = (s.table.clone(), "UTL_RAW.CAST_TO_NVARCHAR2('D83D0078')");
        s.sql(&format!("UPDATE {t} SET n = {half} WHERE id = 1"));
        s.sql(&format!("UPDATE {t} SET n = N'x' WHERE id = 1"));
        let same = Refused::by_code("RIVET_SOURCE_CDC_CELL_UNSUPPORTED", 5);
        let said = s.rig.refuses_twice_and_walks_out(
            &["run"],
            &[],
            same,
            vec![
                Remedy::wrong(
                    "corrects the value and runs again",
                    Then::Refuses(same),
                    |_| {},
                ),
                Remedy::new(
                    "Re-baseline the stream in one run",
                    Then::DeliversTheSource,
                    |r| apply_rebaseline_remedy(r, false),
                ),
            ],
        );
        assert!(said.contains(".N holds a text with half"), "{said}");
        run_and_assert_complete(&s.rig, 1, "the re-baselined stream goes on with the row");
    }
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_a_column_neither_the_log_nor_the_history_gives_is_refused_by_name() {
    let _oracle = needs::<InTurn<Oracle>>();
    let d = tempfile::tempdir().unwrap();
    let t = cdc_table("ora_long", "id NUMBER(18) PRIMARY KEY, body LONG, u UROWID");
    let rig = rig(&t, &d.path().join("cdc.ckpt"), &d.path().join("out"));
    let checked = rig.cli(&["check"]);
    let said = String::from_utf8_lossy(&checked.stderr);
    assert!(
        !checked.status.success() && said.contains("BODY LONG, U UROWID"),
        "check names the column before a run does: {said}"
    );
    let err = rig.run_expect_fail();
    assert!(err.contains("BODY LONG, U UROWID"), "{err}");
}

/// The columns LogMiner prints no value of, beside a plain one.
const UNPRINTED: &str =
    "id NUMBER(18) PRIMARY KEY, v NUMBER(18), c CLOB, n NCLOB, b BLOB, j JSON, f BOOLEAN";

/// Require `code` and `words` from `check` and then from a run of `rig`, which writes no file to `out`.
fn refused_before_any_write(rig: &Rig, out: &Path, code: &str, words: &str) {
    let checked = rig.cli(&["check"]);
    let said = String::from_utf8_lossy(&checked.stderr).into_owned();
    assert!(!checked.status.success(), "check refuses too: {said}");
    for told in [said, rig.run_expect_fail()] {
        assert!(told.contains(code) && told.contains(words), "{told}");
    }
    assert_eq!(std::fs::read_dir(out).unwrap().count(), 0);
}

/// A table read from its row history is refused when the login may not read it, and when its rows do not keep their ROWID.
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_a_table_whose_history_cannot_be_read_is_refused_before_any_write() {
    let (_oracle, _duckdb) = needs::<(InTurn<Oracle>, DuckDb)>();
    let mut s = graded("ora_nohist", UNPRINTED);
    let (name, out) = (s.table.clone(), s.rig.out_dir());
    ora_exec(&format!("REVOKE FLASHBACK ON {name} FROM c##rivetcdc"));
    let advice = format!(
        "GRANT FLASHBACK ON \"RIVET\".\"{}\" TO",
        name.to_uppercase()
    );
    refused_before_any_write(&s.rig, &out, "RIVET_SOURCE_CDC_PREREQUISITE", &advice);
    ora_exec(&format!("GRANT FLASHBACK ON {name} TO c##rivetcdc"));
    ora_exec(&format!("ALTER TABLE {name} ENABLE ROW MOVEMENT"));
    refused_before_any_write(
        &s.rig,
        &out,
        "RIVET_SOURCE_CDC_TABLE_UNSUPPORTED",
        "DISABLE ROW MOVEMENT",
    );
    ora_exec(&format!("ALTER TABLE {name} DISABLE ROW MOVEMENT"));
    ora_await_history(&name);
    s.rig.run_ok();
    s.insert(1);
    run_and_assert_complete(&s.rig, 1, "the row committed once the stream may run");
}

/// Beside a JSON column every captured type is read from the row history, and each value is the one batch gives.
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_every_type_read_from_the_row_history_matches_batch() {
    let (_oracle, _duckdb) = needs::<(InTurn<Oracle>, DuckDb)>();
    let sets = [
        "c = TO_CLOB(RPAD('c', 4000, 'c')) || RPAD('😀', 3000, 'd'), n = N'é中', \
         b = UTL_RAW.COPIES(HEXTORAW('00FF'), 1000), f = TRUE, \
         j = JSON('{\"a\": [1, 2.50, null], \"s\": \"é\"}') WHERE id = 1",
        "c = EMPTY_CLOB(), n = EMPTY_CLOB(), b = EMPTY_BLOB(), f = FALSE, j = JSON('{}') WHERE id = 2",
        "c = 'small', j = JSON('\"text\"') WHERE id = 3",
    ];
    for (declared, as_text) in [
        ("columns: {TS9: timestamp}", false),
        (
            "columns: {TS9: timestamp, B: text, F: text, BF: text, RW: text, D: text}",
            true,
        ),
    ] {
        let graded = |rig: Rig| if as_text { ungraded(rig) } else { rig };
        let d = tempfile::tempdir().unwrap();
        let t = type_table();
        let name = t.name();
        ora_exec(&format!(
            "ALTER TABLE {name} ADD (c CLOB, n NCLOB, b BLOB, j JSON, f BOOLEAN)"
        ));
        ora_await_history(name);
        let ckpt = d.path().join("cdc.ckpt");
        graded(rig(&t, &ckpt, &d.path().join("anchor")).export_line(declared)).run_ok();
        seed_types_with(name, ", NULL, NULL, NULL, NULL, NULL");
        for set in sets {
            ora_exec(&format!("UPDATE {name} SET {set}"));
        }
        let out = d.path().join("cdc");
        graded(rig(&t, &ckpt, &out).export_line(declared)).run_ok();
        let batch = graded(Rig::oracle_batch(name).export_line(declared));
        batch.run_ok();
        assert_stream_cells_are_batch(
            &duckdb_run_sql_json(&cells_sql(&out, true)),
            &batch.out_dir(),
            declared,
        );
    }
}

/// The statements of one transaction and the changes delivered of it.
type Step<'a> = (Vec<String>, &'a [(i64, &'a str)]);

/// Every way a transaction changes rows read from their history, each in its own transaction, is delivered by what it left, an added column after it included.
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_a_transaction_over_rows_read_from_the_history_is_delivered_by_its_outcome() {
    let (_oracle, _duckdb) = needs::<(InTurn<Oracle>, DuckDb)>();
    let s = graded("ora_hist", UNPRINTED);
    let t = s.table.clone();
    ora_await_history(&t);
    s.rig.run_ok();
    let put = |id: i64, v: i64| {
        format!(
            "INSERT INTO {t} VALUES ({id}, {v}, 'c{v}', 'n{v}', HEXTORAW('0{v}'), JSON('{{\"v\":{v}}}'), TRUE)"
        )
    };
    let set = |what: &str, id: i64| format!("UPDATE {t} SET {what} WHERE id = {id}");
    let drop = |id: i64| format!("DELETE FROM {t} WHERE id = {id}");
    let steps: [Step<'_>; 14] = [
        (
            vec![put(1, 1), put(2, 2), put(3, 3)],
            &[(1, "insert"), (2, "insert"), (3, "insert")],
        ),
        (vec![set("v = 4", 1)], &[(1, "update")]),
        (
            vec![set("c = RPAD(c, 3000, 'x')", 2), set("f = FALSE", 2)],
            &[(2, "update")],
        ),
        (vec![put(4, 4), drop(4)], &[]),
        (vec![put(5, 5), set("v = 6", 5)], &[(5, "insert")]),
        (vec![set("v = 7", 5), drop(5)], &[(5, "delete")]),
        (vec![drop(3), put(3, 8)], &[(3, "delete"), (3, "insert")]),
        (
            vec![set("id = 90", 1), set("id = 1", 2), set("id = 2", 90)],
            &[(1, "delete"), (2, "delete"), (2, "insert"), (1, "insert")],
        ),
        (
            vec![format!(
                "DECLARE l CLOB; BEGIN SELECT c INTO l FROM {t} WHERE id = 1 FOR UPDATE; \
                 DBMS_LOB.WRITEAPPEND(l, 3, 'end'); END;"
            )],
            &[(1, "update")],
        ),
        (
            vec![set("j = JSON_TRANSFORM(j, SET '$.w' = 1)", 1)],
            &[(1, "update")],
        ),
        (
            vec![
                put(6, 6),
                "SAVEPOINT kept".into(),
                put(7, 7),
                set("v = 9", 1),
                "ROLLBACK TO kept".into(),
            ],
            &[(6, "insert")],
        ),
        (vec![set("v = v", 6)], &[(6, "update")]),
        (
            vec![format!(
                "INSERT /*+ APPEND */ INTO {t} SELECT level + 9, 1, 'direct', 'n', HEXTORAW('0A'), JSON('[]'), FALSE \
                 FROM dual CONNECT BY level <= 3"
            )],
            &[(10, "insert"), (11, "insert"), (12, "insert")],
        ),
        (
            vec![format!(
                "DECLARE l CLOB; BEGIN SELECT c INTO l FROM {t} WHERE id = 6 FOR UPDATE; END;"
            )],
            &[],
        ),
    ];
    let mut expected = Vec::new();
    for (statements, delivered) in &steps {
        ora_tx(statements);
        expected.extend(ops(delivered));
    }
    let delivered = |expected: &[(i64, String)], why: &str| {
        let count = i64::try_from(expected.len()).unwrap();
        let changes = changes_and_assert_complete(&s.rig, count, why);
        let got: Vec<(i64, String)> = changes.iter().map(|c| (c.id, c.op.clone())).collect();
        assert_eq!(got, expected, "{changes:?}");
    };
    delivered(&expected, "each change of the steps");
    ora_tx(&[put(20, 20)]);
    ora_tx(&[set("c = EMPTY_CLOB()", 2)]);
    ora_exec(&format!("ALTER TABLE {t} ADD (w NUMBER(18))"));
    expected.extend(ops(&[(20, "insert"), (2, "update")]));
    delivered(&expected, "the changes older than an added column");
}

/// A change whose row the log names by its key, by its transaction or wrongly is delivered like any other: values outside the row, chained and moved rows, rows inserted many at a time, direct path and a rollback in part.
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_a_change_whose_row_the_log_does_not_name_is_delivered() {
    let (_oracle, _duckdb) = needs::<(InTurn<Oracle>, DuckDb)>();
    let long = "TO_CLOB(RPAD('x', 4000, 'x')) || RPAD('y', 4000, 'y')";
    let json = format!("JSON('[\"' || {long} || '\"]')");
    let clob = ["CLOB", "EMPTY_CLOB()", "'s'", long];
    for ([kind, empty, small, large], key) in [
        (clob, "PRIMARY KEY (id)"),
        (clob, "PRIMARY KEY (k, id)"),
        (clob, "CHECK (id > 0)"),
        (
            ["JSON", "JSON('{}')", "JSON('[1]')", &json],
            "PRIMARY KEY (id)",
        ),
        (["BOOLEAN", "TRUE", "FALSE", "NULL"], "PRIMARY KEY (id)"),
    ] {
        let wide = "VARCHAR2(4000)";
        let s = graded(
            "ora_unnamed",
            &format!(
                "id NUMBER(18), v NUMBER(9), k VARCHAR2(9), p {wide}, q {wide}, x {kind}, {key}"
            ),
        );
        let t = s.table.clone();
        ora_await_history(&t);
        s.rig.run_ok();
        let put = |hint: &str, from: i64, rows: i64, wide: u32, x: &str| {
            format!(
                "INSERT {hint} INTO {t} SELECT {from} + level, 1, 'k' || level, RPAD('p', {wide}, 'p'), \
                 RPAD('q', {wide}, 'q'), {x} FROM dual CONNECT BY level <= {rows}"
            )
        };
        let set = |what: &str, from: i64, to: i64| {
            format!("UPDATE {t} SET {what} WHERE id BETWEEN {from} AND {to}")
        };
        let all = |op: &'static str, ids: std::ops::RangeInclusive<i64>| {
            ids.map(|id| (op.to_string(), id)).collect::<Vec<_>>()
        };
        let mut steps = vec![
            (
                vec![
                    put("", 0, 1, 1, empty),
                    put("", 1, 1, 1, large),
                    put("", 2, 1, 1, "NULL"),
                    put("", 3, 1, 1, small),
                ],
                all("insert", 1..=4),
            ),
            (vec![put("", 10, 5, 4000, empty)], all("insert", 11..=15)),
            (vec![put("", 20, 30, 9, large)], all("insert", 21..=50)),
            (
                vec![
                    put("", 60, 1, 1, small),
                    put("", 61, 12, 900, small),
                    put("", 73, 1, 1, small),
                ],
                all("insert", 61..=74),
            ),
            (
                vec![set(&format!("x = {empty}"), 1, 30)],
                all("update", 1..=4),
            ),
            (
                vec![set(&format!("x = {large}"), 21, 40)],
                all("update", 21..=40),
            ),
            (
                vec![set("p = RPAD('m', 3000, 'm')", 21, 50)],
                all("update", 21..=50),
            ),
            (
                vec![set(&format!("x = {small}"), 35, 50), set("q = NULL", 1, 1)],
                [all("update", 1..=1), all("update", 35..=50)].concat(),
            ),
            (
                vec![format!(
                    "MERGE INTO {t} t USING (SELECT level + 45 i FROM dual CONNECT BY level <= 10) s \
                     ON (t.id = s.i) WHEN MATCHED THEN UPDATE SET q = 'm', x = {empty} \
                     WHEN NOT MATCHED THEN INSERT VALUES (s.i, 1, 'm', 'm', 'm', {empty})"
                )],
                [all("insert", 51..=55), all("update", 46..=50)].concat(),
            ),
            (
                vec![put("/*+ APPEND */", 100, 20, 9, empty)],
                all("insert", 101..=120),
            ),
            (
                vec![put("/*+ APPEND */", 120, 20, 9, large)],
                all("insert", 121..=140),
            ),
            (
                vec![
                    put("", 200, 1, 1, empty),
                    "SAVEPOINT kept".into(),
                    put("", 201, 3, 1, empty),
                    "ROLLBACK TO kept".into(),
                ],
                all("insert", 201..=201),
            ),
            (
                vec![
                    put("", 210, 3, 1, empty),
                    format!("DELETE FROM {t} WHERE id IN (2, 30, 211, 212, 213)"),
                ],
                vec![("delete".into(), 2), ("delete".into(), 30)],
            ),
        ];
        steps[4]
            .1
            .extend([all("update", 11..=15), all("update", 21..=30)].concat());
        if key.starts_with("PRIMARY") {
            steps.push((
                vec![set(&format!("id = id + 300, x = {empty}"), 3, 4)],
                [all("delete", 3..=4), all("insert", 303..=304)].concat(),
            ));
        }
        for (statements, _) in &steps {
            ora_tx(statements);
        }
        let count: usize = steps.iter().map(|(_, want)| want.len()).sum();
        let changes = changes_and_assert_complete(
            &s.rig,
            i64::try_from(count).unwrap(),
            "each change of the steps",
        );
        let mut got = changes.iter().map(|c| (c.op.clone(), c.id));
        for (statements, want) in &steps {
            let mut told: Vec<(String, i64)> = got.by_ref().take(want.len()).collect();
            told.sort();
            assert_eq!(told, *want, "{kind}, {key}: {statements:?}");
        }
        assert_eq!(got.count(), 0, "{kind}, {key}");
    }
}

/// A change the log names by no row of the table, alone in its run, is delivered: a large value written in place, a row whose place another one took, and a row longer than a block.
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_a_change_the_log_names_by_a_lost_or_partial_row_is_delivered() {
    let (_oracle, _duckdb) = needs::<(InTurn<Oracle>, DuckDb)>();
    let each = |ids: std::ops::RangeInclusive<i64>, sql: &dyn Fn(i64) -> String| {
        ids.map(sql).collect::<Vec<_>>()
    };
    let long = "RPAD('x', 4000, 'x')";
    let clob = format!("TO_CLOB({long}) || {long}");
    let json = format!("JSON('[\"' || TO_CLOB({long}) || RPAD('y', 1000, 'y') || '\"]')");
    for (kind, value, width, op, changes) in [
        ("CLOB", clob.as_str(), 9, "update", 60),
        ("CLOB", "NULL", 900, "delete", 90),
        ("JSON", json.as_str(), 3000, "insert", 30),
    ] {
        let s = graded(
            "ora_misnamed",
            &format!("id NUMBER(18) PRIMARY KEY, v NUMBER(9), p VARCHAR2(4000), x {kind}"),
        );
        let t = s.table.clone();
        ora_await_history(&t);
        s.rig.run_ok();
        let put = |id: i64| {
            let values = format!("{id}, 1, RPAD('p', {width}, 'p'), {value}");
            insert_into(&t, "id, v, p, x", &values)
        };
        if op != "insert" {
            for sql in each(1..=30, &put) {
                ora_exec(&sql);
            }
            s.rig.run_ok();
        }
        let steps = match op {
            "update" => each(1..=30, &|id| {
                format!(
                    "DECLARE l VARCHAR2(8000) := RPAD('z', 8000, 'z'); \
                     BEGIN UPDATE {t} SET x = l WHERE id = {id}; END;"
                )
            }),
            "delete" => {
                let gone = each(1..=30, &|id| format!("DELETE FROM {t} WHERE id = {id}"));
                [gone, each(31..=60, &put)].concat()
            }
            _ => each(1..=30, &put),
        };
        for sql in steps {
            ora_exec(&sql);
        }
        let told = changes_and_assert_complete(&s.rig, changes, "each row by each statement");
        let mut ids: Vec<i64> = told.iter().filter(|c| c.op == op).map(|c| c.id).collect();
        ids.sort_unstable();
        assert_eq!(ids, (1..=30).collect::<Vec<_>>(), "{kind}, {op}");
    }
}

/// The times the server read the whole of `table` for its history.
fn whole_reads_of(table: &str) -> i64 {
    let name = table.to_uppercase();
    let counted = ora_text_rows_on(
        &ORACLE_URL.replace("rivet:rivet@", "system:rivet@"),
        &format!(
            "SELECT TO_CHAR(NVL(SUM(executions), 0)) FROM v$sql \
             WHERE sql_text LIKE 'SELECT /*+ FULL(V) */%\"{name}\"%'"
        ),
    );
    let count = counted[0][0].as_deref().expect("a count");
    count.parse().expect("a number")
}

/// Changes the log does not name are read by the places it gives of them, never by a read of the whole table; only rows longer than a block that LogMiner does not decode cost one, and one a run.
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_a_change_the_log_does_not_name_costs_no_read_of_the_whole_table() {
    let (_oracle, _duckdb) = needs::<(InTurn<Oracle>, DuckDb)>();
    let (keyed, keyless) = ("NUMBER(18) PRIMARY KEY", "NUMBER(18)");
    let large = "TO_CLOB(RPAD('a', 4000, 'a')) || RPAD('b', 4000, 'b')";
    let long = "RPAD('p', 4000, 'p')";
    for (key, kind, value, wide, reads) in [
        (keyed, "CLOB", large, false, 0),
        (keyless, "CLOB", large, false, 0),
        (keyless, "CLOB", "EMPTY_CLOB()", true, 0),
        (keyed, "JSON", "JSON('{}')", false, 0),
        (keyed, "BOOLEAN", "TRUE", false, 0),
        (keyed, "BOOLEAN", "TRUE", true, 1),
    ] {
        let width = if wide { 4000 } else { 40 };
        let s = graded(
            "ora_noscan",
            &format!("id {key}, v NUMBER(9), p VARCHAR2({width}), q VARCHAR2({width}), x {kind}"),
        );
        let t = s.table.clone();
        ora_await_history(&t);
        s.rig.run_ok();
        let text = if wide { long } else { "'p'" };
        let row = |id: i64| {
            insert_into(
                &t,
                "id, v, p, q, x",
                &format!("{id}, 1, {text}, {text}, {value}"),
            )
        };
        let many = |hint: &str, from: i64, rows: i64| {
            format!(
                "INSERT {hint} INTO {t} SELECT {from} + level, 1, {text}, {text}, {value} \
                 FROM dual CONNECT BY level <= {rows}"
            )
        };
        ora_tx(&[many("", 0, 1500)]);
        ora_tx(&[many("/*+ APPEND */", 2000, 200)]);
        ora_tx(&[
            row(3001),
            "SAVEPOINT s".into(),
            row(3002),
            "ROLLBACK TO s".into(),
            row(3003),
        ]);
        let gone = |id: i64| format!("DELETE FROM {t} WHERE id = {id}");
        ora_tx(&[row(3004), gone(3004)]);
        ora_exec(&format!(
            "UPDATE {t} SET x = {value}, v = 2 WHERE id = 3001"
        ));
        ora_exec(&gone(3001));
        ora_exec(&insert_into(&t, "id, v, x", "3005, 1, NULL"));
        ora_exec(&format!("UPDATE {t} SET x = NULL WHERE id = 3005"));
        let changes = changes_and_assert_complete(&s.rig, 1706, "each row by each transaction");
        assert_eq!(changes.len(), 1706, "{key} {kind} {wide}");
        assert_eq!(whole_reads_of(&t), reads, "{key} {kind} {wide}");
    }
}

/// A transaction longer than one question to the history, which comes back to its first rows at the end.
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_a_long_transaction_over_the_row_history_delivers_every_row_once() {
    let (_oracle, _duckdb) = needs::<(InTurn<Oracle>, DuckDb)>();
    let s = graded("ora_histlong", UNPRINTED);
    let t = s.table.clone();
    ora_await_history(&t);
    s.rig.run_ok();
    ora_tx(&[
        format!(
            "INSERT INTO {t} SELECT level, level, 'c' || level, NULL, NULL, JSON('{{}}'), TRUE \
             FROM dual CONNECT BY level <= 2500"
        ),
        format!("UPDATE {t} SET v = v + 1 WHERE id <= 20"),
    ]);
    ora_exec(&format!("UPDATE {t} SET id = id + 1 WHERE id > 1000"));
    let changes = changes_and_assert_complete(
        &s.rig,
        5_500,
        "2500 inserts and 1500 key moves of two rows each",
    );
    assert_eq!(changes.len(), 5_500);
    let sum: i64 = (1..=2500).sum::<i64>() + 20;
    assert_eq!(deduped_current_sum(changes, SourceType::Oracle), sum);
}

/// Small undo that is kept for a second, in place of the server's own until dropped.
struct ScarceUndo(String);

impl ScarceUndo {
    /// Put it in place beside the server's own undo tablespace.
    fn put() -> Self {
        let own = ora_text_rows_on(
            &ORACLE_URL.replace("rivet:rivet@", "system:rivet@"),
            "SELECT p.value, REGEXP_SUBSTR(f.file_name, '^.*/') FROM v$parameter p \
             JOIN dba_data_files f ON f.tablespace_name = p.value WHERE p.name = 'undo_tablespace'",
        );
        let cell = |i: usize| own[0][i].clone().expect("the undo tablespace");
        let held = Self(cell(0));
        for sql in [
            format!(
                "CREATE UNDO TABLESPACE rivet_scarce DATAFILE '{}rivet_scarce.dbf' \
                 SIZE 8M REUSE AUTOEXTEND OFF",
                cell(1)
            ),
            "ALTER SYSTEM SET undo_tablespace = rivet_scarce".into(),
            "ALTER SYSTEM SET undo_retention = 1".into(),
        ] {
            ora_system_exec(&sql);
        }
        held
    }
}

impl Drop for ScarceUndo {
    fn drop(&mut self) {
        let conn = ora_system_conn();
        let _ = conn.execute("ALTER SYSTEM SET undo_retention = 900", &[]);
        let back = format!("ALTER SYSTEM SET undo_tablespace = {}", self.0);
        let _ = conn.execute(&back, &[]);
        let gone = "DROP TABLESPACE rivet_scarce INCLUDING CONTENTS AND DATAFILES";
        for _ in 0..20 {
            if conn.execute(gone, &[]).is_ok() {
                return;
            }
            std::thread::sleep(std::time::Duration::from_secs(1));
        }
    }
}

/// A change whose undo the server has overwritten stops the run with a code that names the setting, on every run.
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_a_change_older_than_the_undo_is_refused_by_code() {
    let (_oracle, _duckdb) = needs::<(InTurn<Oracle>, DuckDb)>();
    let mut s = graded("ora_histold", UNPRINTED);
    let t = s.table.clone();
    ora_await_history(&t);
    s.rig.run_ok();
    s.insert(9);
    s.rig.run_ok();
    let _undo = ScarceUndo::put();
    for id in 1..=2 {
        s.insert(id);
    }
    ora_exec(&format!("UPDATE {t} SET v = 1, c = 'changed'"));
    let churned = OracleTable::create("ora_churn", "id NUMBER(18), note VARCHAR2(4000)");
    ora_exec(&format!(
        "BEGIN INSERT INTO {n} VALUES (1, 'x'); \
         FOR i IN 1..12000 LOOP UPDATE {n} SET note = RPAD(i, 4000, 'x'); COMMIT; END LOOP; \
         FOR i IN 1..200 LOOP UPDATE {t} SET v = i; COMMIT; END LOOP; END;",
        n = churned.name()
    ));
    refused_and_assert_complete(&s.rig, &["RIVET_SOURCE_CDC_UNDECODABLE", "UNDO_RETENTION"]);
}

/// A change the row history cannot be read back to stops the run with a code, on every run.
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_a_change_whose_history_is_gone_is_refused_by_code() {
    let (_oracle, _duckdb) = needs::<(InTurn<Oracle>, DuckDb)>();
    let mut s = graded("ora_histgone", UNPRINTED);
    let t = s.table.clone();
    ora_await_history(&t);
    s.rig.run_ok();
    s.insert(9);
    s.rig.run_ok();
    s.insert(1);
    ora_exec(&format!("ALTER TABLE {t} DROP COLUMN v"));
    refused_and_assert_complete(
        &s.rig,
        &["RIVET_SOURCE_CDC_UNDECODABLE", "before such a DDL"],
    );
}

/// A large value the server has overwritten while it still keeps the undo stops the run with a code that names the column's own setting, and in a column written before that setting keeps every value.
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_a_large_value_kept_shorter_than_the_undo_is_refused_by_code() {
    let (_oracle, _duckdb) = needs::<(InTurn<Oracle>, DuckDb)>();
    for (retention, kept) in [("NONE", false), ("MIN 900", true)] {
        let mut s = graded("ora_histlob", UNPRINTED);
        let t = s.table.clone();
        s.insert(9);
        let rewrite = format!(
            "BEGIN FOR i IN 1..400 LOOP UPDATE {t} SET c = TO_CLOB(RPAD(i, 4000, 'x')) || \
             RPAD(i, 30000, 'y'); COMMIT; END LOOP; END;"
        );
        ora_exec(&rewrite);
        ora_exec(&format!("DELETE FROM {t}"));
        ora_exec(&format!(
            "ALTER TABLE {t} MODIFY LOB (c) (RETENTION {retention})"
        ));
        ora_await_history(&t);
        s.rig.run_ok();
        s.insert(9);
        s.rig.run_ok();
        ora_exec(&rewrite);
        if kept {
            changes_and_assert_complete(&s.rig, 401, "the insert and each rewrite");
        } else {
            refused_and_assert_complete(
                &s.rig,
                &["RIVET_SOURCE_CDC_UNDECODABLE", "(RETENTION MIN <seconds>)"],
            );
        }
    }
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_refuses_a_table_it_cannot_resolve_before_the_first_ack() {
    let _oracle = needs::<InTurn<Oracle>>();
    let d = tempfile::tempdir().unwrap();
    let t = cdc_table("ora_ctypo", "id NUMBER(18) PRIMARY KEY, v NUMBER(18)");
    let ckpt = d.path().join("cdc.ckpt");
    let real = format!("RIVET.{}", t.name());
    let typo = format!("RIVET.{}_NOPE", t.name());
    ora_exec(&format!("INSERT INTO {} VALUES (1, 10)", t.name()));
    let err = rig(&t, &ckpt, &d.path().join("out"))
        .tables(&[real.as_str(), typo.as_str()])
        .run_expect_fail();
    assert!(
        err.contains("[RIVET_SOURCE_TABLE_NOT_FOUND]") && err.contains("not found or not readable"),
        "{err}"
    );
    assert!(
        !ckpt.exists(),
        "no anchor is written for a config that cannot run"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_byte_cap_counts_the_first_row_and_defers_not_drops() {
    let _oracle = needs::<InTurn<Oracle>>();
    let d = tempfile::tempdir().unwrap();
    let t = cdc_table("ora_ccap", "id NUMBER(18) PRIMARY KEY, v NUMBER(18)");
    let ckpt = d.path().join("cdc.ckpt");
    rig(&t, &ckpt, &d.path().join("anchor")).run_ok();
    ora_exec(&format!("INSERT INTO {} VALUES (1, 10)", t.name()));

    let refused = rig(&t, &ckpt, &d.path().join("refused")).run_with_envs(&[
        ("RIVET_CDC_MAX_TX_BYTES", "1"),
        ("RIVET_CDC_SPILL_DIR", "0"),
    ]);
    let err = String::from_utf8_lossy(&refused.stderr);
    assert!(
        !refused.status.success()
            && err.contains(
                "oracle cdc: one commit SCN (one or more transactions) needs more than 1 bytes"
            ),
        "a one-row transaction past the byte cap must refuse, naming what it buffered: {err}"
    );

    let out = d.path().join("out");
    rig(&t, &ckpt, &out).run_ok();
    assert_eq!(
        cdc_id_ops(&out),
        ops(&[(1, "insert")]),
        "the refused transaction is re-read on the next run, never skipped"
    );
}

/// Insert `rows` rows into `table (id, v)` in one transaction, `id` counted by the expression `id` over LEVEL.
fn add_rows(table: &str, id: &str, rows: i64) {
    let select = format!("SELECT {id}, LEVEL FROM dual CONNECT BY LEVEL <= {rows}");
    SqlEngine::Oracle.insert_select(table, "id, v", &select);
}

/// An Oracle transaction past the memory cap goes to disk with no setting that asks for it, and delivers the rows a transaction under the cap delivers, in the same order, with the next one behind it.
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_a_transaction_past_the_memory_cap_spills_rather_than_failing() {
    let _oracle = needs::<InTurn<Oracle>>();
    let d = tempfile::tempdir().unwrap();
    let t = cdc_table("ora_cspill", "id NUMBER(18) PRIMARY KEY, v NUMBER(18)");
    let stream = |leg: &str| {
        let ckpt = d.path().join(leg).join("cdc.ckpt");
        (rig(&t, &ckpt, &d.path().join(leg).join("out")), ckpt)
    };
    let ((spilling, ckpt), (whole, _)) = (stream("spilling"), stream("whole"));
    spilling.run_ok();
    whole.run_ok();
    add_rows(t.name(), "MOD(LEVEL + 199, 400) + 1", 400);
    add_rows(t.name(), "400 + LEVEL", 3);

    let said = spilling.run_with_envs(&[("RIVET_CDC_MAX_TX_ROWS", "50")]);
    let log = String::from_utf8_lossy(&said.stderr);
    assert!(
        said.status.success()
            && log.contains("oracle cdc: commit SCN at ")
            && log.contains("passed the in-memory cap at 51 rows")
            && log.contains("delivered 0 rows from memory and 400 from disk"),
        "{log}"
    );
    whole.run_ok();
    let ids: Vec<i64> = (201..=400).chain(1..=200).chain(401..=403).collect();
    let delivered = |leg: &Rig| -> Vec<(i64, i64)> {
        let changes = read_cdc_changes(&leg.out_dir());
        changes.iter().map(|c| (c.id, c.seq)).collect()
    };
    let spilled = delivered(&spilling);
    assert_eq!(spilled.iter().map(|(id, _)| *id).collect::<Vec<_>>(), ids);
    assert_eq!(
        spilled,
        delivered(&whole),
        "the same rows, numbers and order"
    );
    let spill = ckpt.with_file_name(".rivet-spill");
    assert_eq!(
        std::fs::read_dir(&spill).unwrap().count(),
        0,
        "nothing is left in {}",
        spill.display()
    );
}

/// A crash while a transaction is read back from disk loses none of it on resume.
#[test]
#[ignore = "live: requires docker compose stand"]
fn roast_oracle_cdc_a_crash_mid_spilled_tail_loses_no_transaction_on_resume() {
    let _oracle = needs::<InTurn<Oracle>>();
    let d = tempfile::tempdir().unwrap();
    let t = cdc_table("ora_cspcrash", "id NUMBER(18) PRIMARY KEY, v NUMBER(18)");
    let out = d.path().join("out");
    let rig = rig(&t, &d.path().join("cdc.ckpt"), &out).cdc("rollover: 5");
    rig.run_ok();
    add_rows(t.name(), "LEVEL - 1", SPILL_CRASH_ROWS);
    crash_with_a_spilled_tail(&rig);
    let resumed = rig.run_with_env("RIVET_CDC_MAX_TX_ROWS", "4");
    let log = String::from_utf8_lossy(&resumed.stderr);
    assert!(
        resumed.status.success() && !log.contains("from disk"),
        "the first acknowledgement follows the whole transaction: {log}"
    );
    let ids: Vec<i64> = cdc_id_ops(&out).into_iter().map(|(id, _)| id).collect();
    assert_spilled_transaction_whole_once(&ids);
}

/// An Oracle transaction twelve times larger costs the run next to no more memory, and is delivered whole in one part.
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_memory_does_not_grow_with_the_transaction() {
    let _oracle = needs::<InTurn<Oracle>>();
    let peak = |rows: i64| {
        let s = CdcScenario::oracle_cols_with(
            "ora_cmem",
            "id NUMBER(18) PRIMARY KEY, v NUMBER(18), pad VARCHAR2(1000)",
            |rig, _| rig.measure_peak_memory(),
        );
        s.rig.run_ok();
        let select = format!(
            "SELECT LEVEL, LEVEL, RPAD('x', 1000, 'x') FROM dual CONNECT BY LEVEL <= {rows}"
        );
        SqlEngine::Oracle.insert_select(&s.table, "id, v, pad", &select);
        s.rig.run_ok();
        let parts = declared_parquet_parts(&s.rig.out_dir());
        assert_eq!(parts.len(), 1, "one transaction, one part");
        assert_eq!(
            i64::try_from(total_parquet_rows(&s.rig.out_dir())).unwrap(),
            rows
        );
        s.rig.peak_child_rss_bytes() >> 20
    };
    let (small, large) = (peak(5_000), peak(60_000));
    assert!(
        large < small + 48,
        "the peak grew from {small} MiB at 5,000 rows to {large} MiB at 60,000"
    );
}

/// Runs whose LogMiner session has every online redo group reused under it deliver every row exactly once.
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_a_redo_log_switch_during_mining_is_re_mined_not_failed() {
    let oracle = needs::<InTurn<Oracle>>();
    use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
    let d = tempfile::tempdir().unwrap();
    let t = cdc_table("ora_cswitch", "id NUMBER(18) PRIMARY KEY, v NUMBER(18)");
    let ckpt = d.path().join("cdc.ckpt");
    rig(&t, &ckpt, &d.path().join("anchor")).run_ok();
    const BATCH: i64 = 50;
    const RUNS: usize = 6;
    const FILL: i64 = 50_000;
    const FILL_BASE: i64 = 1_000_000_000;
    const READING: &str = "SELECT TO_CHAR(COUNT(*)) FROM v$session s JOIN v$sql q \
                           ON q.sql_id IN (s.sql_id, s.prev_sql_id) \
                           WHERE s.username = 'C##RIVETCDC' \
                           AND q.sql_fulltext LIKE '%FROM V$LOGMNR_CONTENTS%'";
    let root = oracle
        .url()
        .replace("rivet:rivet@", "system:rivet@")
        .replace("/FREEPDB1", "/FREE");
    let groups: usize = ora_text_rows_on(&root, "SELECT TO_CHAR(COUNT(*)) FROM v$log")[0][0]
        .as_deref()
        .unwrap()
        .parse()
        .unwrap();
    let stop = std::sync::Arc::new(AtomicBool::new(false));
    let writer = {
        let (stop, table) = (stop.clone(), t.name().to_string());
        std::thread::spawn(move || {
            let conn = ora_conn();
            let mut written = 0;
            while !stop.load(Relaxed) {
                let sql = format!(
                    "BEGIN FOR i IN {}..{} LOOP INSERT INTO {table} VALUES (i, i); COMMIT; \
                     END LOOP; END;",
                    written + 1,
                    written + BATCH
                );
                conn.execute(&sql, &[]).unwrap();
                written += BATCH;
                std::thread::sleep(std::time::Duration::from_millis(100));
            }
            written
        })
    };
    let mut failures = Vec::new();
    let mut unmet = Vec::new();
    let out = d.path().join("out");
    for n in 0..RUNS {
        let base = FILL_BASE + i64::try_from(n).unwrap() * FILL;
        ora_exec(&format!(
            "INSERT INTO {} SELECT {base} + LEVEL, LEVEL FROM dual CONNECT BY LEVEL <= {FILL}",
            t.name()
        ));
        ora_exec_on(&root, "ALTER SYSTEM SWITCH LOGFILE");
        let done = AtomicBool::new(false);
        let started = std::time::Instant::now();
        let (run, switched_at) = std::thread::scope(|s| {
            let switcher = s.spawn(|| {
                let cdb = ora_conn_to(&root);
                let reading = || {
                    let row = cdb.query(READING, &[]).unwrap().next().unwrap().unwrap();
                    row.get::<String>(0).unwrap() != "0"
                };
                while !reading() {
                    if done.load(Relaxed) {
                        return None;
                    }
                    std::thread::sleep(std::time::Duration::from_millis(10));
                }
                let seen = started.elapsed();
                for _ in 0..groups {
                    cdb.execute("ALTER SYSTEM SWITCH LOGFILE", &[]).unwrap();
                }
                Some((seen, started.elapsed()))
            });
            let run = rig(&t, &ckpt, &out).run();
            done.store(true, Relaxed);
            (run, switcher.join().unwrap())
        });
        let err = String::from_utf8_lossy(&run.stderr).into_owned();
        let replans = err.matches("re-planning the redo logs").count();
        eprintln!(
            "run {n}: {replans} re-plan(s); read seen/switched at {switched_at:?} of {:?}",
            started.elapsed()
        );
        if replans == 0 {
            unmet.push((n, switched_at));
        }
        if !run.status.success() {
            failures.push(err.lines().last().unwrap_or_default().to_string());
        }
    }
    stop.store(true, Relaxed);
    let written = writer.join().unwrap();
    rig(&t, &ckpt, &out).run_ok();
    assert!(
        failures.is_empty(),
        "{} of {RUNS} runs failed with {groups} log switches each: {failures:#?}",
        failures.len()
    );
    let want: Vec<(i64, String)> = (1..=written)
        .chain(FILL_BASE + 1..=FILL_BASE + i64::try_from(RUNS).unwrap() * FILL)
        .map(|i| (i, "insert".to_string()))
        .collect();
    assert_eq!(
        cdc_id_ops(&out),
        want,
        "every row exactly once across the runs"
    );
    assert!(
        unmet.is_empty(),
        "runs (index, (read seen, switched)) that met no changed log set, so they proved \
         nothing: {unmet:?}"
    );
}

/// A stream whose rows were all read before its online logs were reused mines them again, delivers each row once, and names the columns it was granted.
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_an_open_stream_mines_again_when_its_logs_were_reused_after_the_read() {
    use rivet::source::cdc::{CdcConfig, CdcOpts, DrainMode, PeekBound, create_change_stream};
    use rivet::source::engine_interface::{NothingKept, SourceLink};
    use rivet_core::facade::test_stub::warn_log::{
        captured_warnings_mentioning, install_warn_capture,
    };
    install_warn_capture();
    let (oracle, _duckdb) = needs::<(InTurn<Oracle>, DuckDb)>();
    let d = tempfile::tempdir().unwrap();
    let s = graded("ora_reused", "id NUMBER(18) PRIMARY KEY, v NUMBER(18)");
    s.rig.run_ok();
    let ckpt = d.path().join("cdc.ckpt");
    std::fs::copy(s.rig.checkpoint(), &ckpt).unwrap();
    for id in 1..=3 {
        put(&s.table, id, id);
    }
    let name = format!("RIVET.{}", s.table);
    let engine = rivet::engines::of(SourceType::Oracle);
    let url = oracle_cdc_url().to_string();
    let mut opts = CdcOpts::of(SourceType::Oracle, vec![name.clone()]);
    let granted = engine
        .resolve_column_grants(
            SourceLink::alone(&url, None),
            std::slice::from_ref(&name),
            &Default::default(),
            None,
        )
        .unwrap();
    opts.resolved_grants = Some(granted);
    let cfg = CdcConfig {
        config_dir: d.path().to_path_buf(),
        url: url.into(),
        checkpoint: Some(ckpt),
        drain: DrainMode::BoundedAtOpen,
        tls: None,
        opts,
    };
    let mut stream =
        create_change_stream(engine, &cfg, &NothingKept, PeekBound::Unbounded).unwrap();
    assert_eq!(stream.retention_warnings(), Vec::<String>::new());
    let readable = stream.readable_columns(&name).expect("the resolved grants");
    assert_eq!(readable.columns, ["ID", "V"]);
    let first = stream.next_change().expect("the first row").unwrap();
    let root = oracle
        .url()
        .replace("rivet:rivet@", "system:rivet@")
        .replace("/FREEPDB1", "/FREE");
    let groups = ora_text_rows_on(&root, "SELECT TO_CHAR(group#) FROM v$log").len();
    for _ in 0..groups {
        ora_exec_on(&root, "ALTER SYSTEM SWITCH LOGFILE");
    }
    let mut seen = vec![format!("{:?}", first.after)];
    while let Some(change) = stream.next_change() {
        seen.push(format!("{:?}", change.unwrap().after));
    }
    assert_eq!(seen.len(), 3, "each row once: {seen:?}");
    assert_eq!(
        seen.iter().collect::<std::collections::BTreeSet<_>>().len(),
        3,
        "{seen:?}"
    );
    let said = captured_warnings_mentioning("was reused while LogMiner read");
    assert!(
        !said.is_empty() && said.iter().all(|l| l.contains("re-planning the redo logs")),
        "the reused logs were not mined again: {said:?}"
    );
    run_and_assert_complete(
        &s.rig,
        3,
        "a run from the same checkpoint delivers the same rows",
    );
}

type StampCells = std::collections::BTreeMap<String, String>;

/// What the batch export and the CDC snapshot and change stream of one table of temporal columns deliver under one declaration.
#[derive(Debug)]
struct StampLegs {
    batch: Result<StampCells, String>,
    snapshot: Result<StampCells, String>,
    stream: Result<StampCells, String>,
    batch_after: Result<StampCells, String>,
}

const TS9_SEED: [&str; 4] = [
    "1, TIMESTAMP '2024-02-29 13:14:15.123456789', TIMESTAMP '2024-02-29 10:00:00.123456789 +02:00', TIMESTAMP '2024-02-29 13:14:15.123456789 +00:00'",
    "2, TIMESTAMP '2262-04-11 23:47:16.854775807', TIMESTAMP '2262-04-11 23:47:16.854775807 +00:00', TIMESTAMP '2262-04-11 23:47:16.854775807 +00:00'",
    "3, TIMESTAMP '2024-02-29 13:14:15.500000000', TIMESTAMP '2024-02-29 13:14:15.500000000 +00:00', TIMESTAMP '2024-02-29 13:14:15.500000000 +00:00'",
    "4, TIMESTAMP '2024-02-29 13:14:15', TIMESTAMP '2024-02-29 13:14:15 +00:00', TIMESTAMP '2024-02-29 13:14:15 +00:00'",
];

const TS9_CHANGES: [&str; 6] = [
    "INSERT INTO {t} VALUES (10, TIMESTAMP '2000-01-01 12:00:00.000000001', TIMESTAMP '2000-01-01 12:00:00.000000001 +00:00', TIMESTAMP '2000-01-01 12:00:00.000000001 +00:00')",
    "INSERT INTO {t} VALUES (11, TIMESTAMP '2000-01-01 12:00:00.250000000', TIMESTAMP '2000-01-01 12:00:00.250000000 +00:00', TIMESTAMP '2000-01-01 12:00:00.250000000 +00:00')",
    "INSERT INTO {t} VALUES (12, TIMESTAMP '2000-01-01 12:00:00', TIMESTAMP '2000-01-01 12:00:00 +00:00', TIMESTAMP '2000-01-01 12:00:00 +00:00')",
    "UPDATE {t} SET t9 = TIMESTAMP '1999-12-31 23:59:59.999999999' WHERE id = 1",
    "UPDATE {t} SET t9 = TIMESTAMP '1999-12-31 23:59:59.500000000', z9 = TIMESTAMP '1999-12-31 23:59:59 +00:00' WHERE id = 3",
    "DELETE FROM {t} WHERE id = 2",
];

fn ts9_legs(declared: &str, seed: &[&str], changes: &[&str]) -> StampLegs {
    stamp_legs(
        "id NUMBER(10) PRIMARY KEY, t9 TIMESTAMP(9), z9 TIMESTAMP(9) WITH TIME ZONE, l9 TIMESTAMP(9) WITH LOCAL TIME ZONE",
        &["T9", "Z9", "L9"],
        None,
        declared,
        seed,
        changes,
    )
}

fn stamp_legs(
    ddl: &str,
    cols: &[&str],
    no_oracle: Option<&str>,
    declared: &str,
    seed: &[&str],
    changes: &[&str],
) -> StampLegs {
    let verdict =
        |run: &std::process::Output, side: Side, dir: &Path| run_cells(run, side, dir, "ID", cols);
    let t = cdc_table("ora_ts9", ddl);
    for row in seed {
        ora_exec(&format!("INSERT INTO {} VALUES ({row})", t.name()));
    }
    let d = tempfile::tempdir().unwrap();
    let with = |r: Rig| {
        let r = match declared {
            "" => r,
            line => r.export_line(line),
        };
        match no_oracle {
            Some(why) => r.no_oracle(why),
            None => r,
        }
    };
    let batch_leg = || {
        let r = with(Rig::oracle_batch(t.name()));
        let run = r.run();
        verdict(&run, Side::Batch, &r.out_dir())
    };
    let batch = batch_leg();
    let ckpt = d.path().join("cdc.ckpt");
    let (snap, stream) = (d.path().join("snap"), d.path().join("stream"));
    let snap_run = with(rig(&t, &ckpt, &snap).cdc("initial: snapshot")).run();
    let snapshot = verdict(&snap_run, Side::Stream, &snap.join("snapshot"));
    for change in changes {
        ora_exec(&change.replace("{t}", t.name()));
    }
    let stream_run = with(rig(&t, &ckpt, &stream)).run();
    StampLegs {
        batch,
        snapshot,
        stream: verdict(&stream_run, Side::Stream, &stream),
        batch_after: batch_leg(),
    }
}

fn stamp_cells(leg: &Result<StampCells, String>, what: &str) -> StampCells {
    leg.clone()
        .unwrap_or_else(|e| panic!("{what} was refused: {e}"))
}

/// The snapshot rows `seeded` and every `(op, id)` change the stream delivered carry the cells the batch export carries, before the changes for a delete and after them otherwise.
fn assert_stream_is_batch(
    legs: &StampLegs,
    label: &str,
    seeded: std::ops::RangeInclusive<i64>,
    changed: &[(&str, i64)],
) {
    let (batch, after) = (
        stamp_cells(&legs.batch, "batch"),
        stamp_cells(&legs.batch_after, "batch after the changes"),
    );
    let (snapshot, stream) = (
        stamp_cells(&legs.snapshot, "snapshot"),
        stamp_cells(&legs.stream, "stream"),
    );
    let cell = |m: &StampCells, k: &str| m.get(k).cloned().unwrap_or_default();
    for id in seeded {
        let k = format!(":{id}");
        assert_eq!(
            cell(&snapshot, &k),
            cell(&batch, &k),
            "{label}: snapshot {id}"
        );
    }
    for (op, id) in changed {
        let from = if *op == "delete" { &batch } else { &after };
        assert_eq!(
            cell(&stream, &format!("{op}:{id}")),
            cell(from, &format!(":{id}")),
            "{label}: {op} {id}"
        );
    }
}

/// Under every declaration that delivers a TIMESTAMP(9) column the change stream carries the digits the batch export carries.
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_timestamp9_is_delivered_as_batch_delivers_it() {
    let _oracle = needs::<InTurn<Oracle>>();
    for declared in [
        "columns: {T9: timestamp_ns, Z9: timestamp_tz_ns, L9: timestamp_tz_ns}",
        "columns: {T9: text, Z9: text, L9: text}",
        "",
    ] {
        let legs = ts9_legs(declared, &TS9_SEED, &TS9_CHANGES);
        assert_stream_is_batch(
            &legs,
            declared,
            1..=4,
            &[
                ("insert", 10),
                ("insert", 11),
                ("insert", 12),
                ("update", 1),
                ("update", 3),
                ("delete", 2),
            ],
        );
    }
}

/// An undeclared TIMESTAMP(9) column is delivered as nanosecond text by the batch export, the CDC snapshot and the change stream alike, in years outside 1677..2262 too.
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_timestamp9_undeclared_is_nanosecond_text_on_batch_and_cdc() {
    let _oracle = needs::<InTurn<Oracle>>();
    let mut seed = TS9_SEED.to_vec();
    seed.push("5, TIMESTAMP '1500-03-04 05:06:07.123456789', TIMESTAMP '1500-03-04 05:06:07.123456789 +00:00', TIMESTAMP '1500-03-04 05:06:07.123456789 +00:00'");
    let mut changes = TS9_CHANGES.to_vec();
    changes.push("INSERT INTO {t} VALUES (13, TIMESTAMP '9999-06-07 08:09:10.999999999', TIMESTAMP '9999-06-07 08:09:10.999999999 +00:00', TIMESTAMP '9999-06-07 08:09:10.999999999 +00:00')");
    let legs = ts9_legs("", &seed, &changes);
    assert_stream_is_batch(
        &legs,
        "undeclared",
        1..=5,
        &[
            ("insert", 10),
            ("insert", 11),
            ("insert", 12),
            ("insert", 13),
            ("update", 1),
            ("update", 3),
            ("delete", 2),
        ],
    );
    let batch = stamp_cells(&legs.batch, "batch");
    let one = batch.get(":1").expect("row 1");
    assert!(
        one.contains("2024-02-29T13:14:15.123456789")
            && one.contains("2024-02-29T08:00:00.123456789Z"),
        "{one}"
    );
    let five = batch.get(":5").expect("row 5");
    assert!(five.contains("1500-03-04T05:06:07.123456789"), "{five}");
    let thirteen = stamp_cells(&legs.stream, "stream");
    assert!(
        thirteen
            .get("insert:13")
            .expect("insert 13")
            .contains("9999-06-07T08:09:10.999999999"),
        "{thirteen:?}"
    );
}

/// A TIMESTAMP(9) value past the nanosecond range under `timestamp_ns` is refused by one code on batch and CDC.
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_timestamp9_past_the_nanosecond_range_is_one_refusal_on_batch_and_cdc() {
    let _oracle = needs::<InTurn<Oracle>>();
    let far = "INSERT INTO {t} VALUES (5, TIMESTAMP '9999-12-31 23:59:59.999999999', TIMESTAMP '9999-12-31 23:59:59.999999999 +00:00', TIMESTAMP '9999-12-31 23:59:59.999999999 +00:00')";
    let legs = ts9_legs(
        "columns: {T9: timestamp_ns, Z9: timestamp_tz_ns, L9: timestamp_tz_ns}",
        &TS9_SEED,
        &[far],
    );
    let want = |side: Side| Err(side.refused(Some("RIVET_SOURCE_VALUE_UNREPRESENTABLE"), Some(5)));
    assert_eq!(legs.batch_after, want(Side::Batch));
    assert_eq!(legs.stream, want(Side::Stream));
}

/// A TIMESTAMP WITH LOCAL TIME ZONE value Oracle stored outside its range stops the batch export and the CDC snapshot with RIVET_SOURCE_VALUE_UNREPRESENTABLE and the change stream with RIVET_SOURCE_CDC_UNDECODABLE, never a delivery.
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_an_ltz_value_outside_the_range_is_refused_by_code_on_batch_snapshot_and_stream() {
    let _oracle = needs::<InTurn<Oracle>>();
    let t = cdc_table(
        "ora_ltzcdc",
        "id NUMBER(10) PRIMARY KEY, l TIMESTAMP(6) WITH LOCAL TIME ZONE",
    );
    ora_insert_from_zone(
        t.name(),
        "+00:00",
        1,
        "TIMESTAMP '2024-02-29 10:00:00 +00:00'",
    );
    let ungraded = |r: Rig| {
        r.no_oracle("Oracle cannot print the stored out-of-range value (ORA-01877), so the oracle's source read fails")
    };
    let d = tempfile::tempdir().unwrap();
    let ckpt = d.path().join("cdc.ckpt");
    let (snap, stream) = (d.path().join("snap"), d.path().join("stream"));
    let snap_run = rig(&t, &ckpt, &snap).cdc("initial: snapshot").run();
    assert_eq!(
        run_cells(
            &snap_run,
            Side::Stream,
            &snap.join("snapshot"),
            "ID",
            &["L"]
        ),
        Ok(std::collections::BTreeMap::from([(
            ":1".to_string(),
            "Microsecond:1709200800000000".to_string()
        )])),
        "a value inside the range is delivered"
    );
    ora_insert_from_zone(
        t.name(),
        "+14:00",
        2,
        "TIMESTAMP '9999-12-31 10:00:00 +00:00'",
    );
    let want = |side: Side, code: &str| Err(side.refused(Some(code), Some(5)));
    let stream_run = ungraded(rig(&t, &ckpt, &stream)).run();
    assert_eq!(
        run_cells(&stream_run, Side::Stream, &stream, "ID", &["L"]),
        want(Side::Stream, "RIVET_SOURCE_CDC_UNDECODABLE")
    );
    let batch = Rig::oracle_batch(t.name());
    assert_eq!(
        run_cells(&batch.run(), Side::Batch, &batch.out_dir(), "ID", &["L"]),
        want(Side::Batch, "RIVET_SOURCE_VALUE_UNREPRESENTABLE")
    );
    let (again, again_out) = (d.path().join("again.ckpt"), d.path().join("again"));
    let again_run = ungraded(rig(&t, &again, &again_out).cdc("initial: snapshot")).run();
    assert_eq!(
        run_cells(
            &again_run,
            Side::Stream,
            &again_out.join("snapshot"),
            "ID",
            &["L"]
        ),
        want(Side::Stream, "RIVET_SOURCE_VALUE_UNREPRESENTABLE")
    );
}

const DATE_DDL: &str = "id NUMBER(10) PRIMARY KEY, d0 DATE";

const DATE_SEED: [&str; 4] = [
    "1, TO_DATE('2024-02-29 13:14:15', 'YYYY-MM-DD HH24:MI:SS')",
    "2, TO_DATE('0001-01-01 00:00:00', 'YYYY-MM-DD HH24:MI:SS')",
    "3, TO_DATE('9999-12-31 23:59:59', 'YYYY-MM-DD HH24:MI:SS')",
    "4, NULL",
];

const DATE_CHANGES: [&str; 4] = [
    "INSERT INTO {t} VALUES (10, TO_DATE('2000-01-01 00:00:00', 'YYYY-MM-DD HH24:MI:SS'))",
    "INSERT INTO {t} VALUES (11, NULL)",
    "UPDATE {t} SET d0 = TO_DATE('1999-12-31 23:59:59', 'YYYY-MM-DD HH24:MI:SS') WHERE id = 1",
    "DELETE FROM {t} WHERE id = 2",
];

/// An Oracle DATE declared `text` carries the digits the batch export carries on the CDC snapshot and change stream.
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_date_declared_text_is_the_batch_text() {
    let _oracle = needs::<InTurn<Oracle>>();
    let legs = stamp_legs(
        DATE_DDL,
        &["D0"],
        None,
        "columns: {D0: text}",
        &DATE_SEED,
        &DATE_CHANGES,
    );
    assert_stream_is_batch(
        &legs,
        "date as text",
        1..=4,
        &[("insert", 10), ("insert", 11), ("update", 1), ("delete", 2)],
    );
}

/// A Julian-only DATE (1500-02-29) declared `text` is delivered by the change stream as the batch export delivers it.
#[test]
#[ignore = "live: requires the oracle service with LogMiner prerequisites"]
fn an_oracle_julian_date_declared_text_is_delivered_by_the_stream_as_batch_delivers_it() {
    let _oracle = needs::<InTurn<Oracle>>();
    let julian = "INSERT INTO {t} VALUES (20, TO_DATE('1500-02-29', 'YYYY-MM-DD'))";
    let legs = stamp_legs(
        DATE_DDL,
        &["D0"],
        Some(
            "the oracle reads a Julian-only date as text with a leading sign space, so it cannot grade the batch text",
        ),
        "columns: {D0: text}",
        &DATE_SEED,
        &[julian],
    );
    assert_stream_is_batch(&legs, "julian date as text", 1..=4, &[("insert", 20)]);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_first_snapshot_that_failed_validate_is_taken_again() {
    let _oracle = needs::<InTurn<Oracle>>();
    let (tables, t) = ora_trio("ora_vfirst");
    crate::live_operator_contract::failed_validate_first_snapshot_is_taken_again(
        Rig::oracle_cdc(tables[0].name()),
        "ID",
        &mut |op| ora_exec(&op.sql(&t[0])),
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_added_table_snapshot_that_failed_validate_is_taken_again() {
    let _oracle = needs::<InTurn<Oracle>>();
    let (tables, t) = ora_trio("ora_vadd");
    crate::live_operator_contract::failed_validate_added_table_snapshot_is_taken_again(
        Rig::oracle_cdc(tables[0].name()),
        [&t[0], &t[1], &t[2]],
        "ID",
        &mut |t, op| ora_exec(&op.sql(t)),
    );
}

/// The columns of the contents query around the SQL text of a change.
const PRINTED_TEXT: &str =
    "TO_CHAR(STATUS), INFO, SQL_REDO, ROW_ID, TO_CHAR(SCN), USERNAME, TO_CHAR(CSF)";

/// What a run says when it cannot read the SQL text of a change.
const UNREAD_TEXT: &str = "has a shape rivet does not know";

/// A change whose SQL text LogMiner splits over several rows, with quotes, line ends and wide characters, is read as the batch reads the row.
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_a_change_printed_over_several_rows_is_read_whole() {
    let (_oracle, _duckdb) = needs::<(InTurn<Oracle>, DuckDb)>();
    let d = tempfile::tempdir().unwrap();
    let t = cdc_table(
        "ora_long",
        "id NUMBER(18) PRIMARY KEY, v VARCHAR2(4000), n NVARCHAR2(1000), w VARCHAR2(4000), r RAW(2000)",
    );
    let ckpt = d.path().join("cdc.ckpt");
    rig(&t, &ckpt, &d.path().join("anchor")).run_ok();
    add_each(
        t.name(),
        &[
            "1, RPAD('''', 4000, ''''), RPAD(UNISTR('\\0416'), 1000, UNISTR('\\D83D\\DE00')), \
         RPAD('\" = NULL and \"', 4000, 'x'), UTL_RAW.COPIES('00FF', 1000)",
            "2, RPAD(UNISTR('\\0416'), 4000, UNISTR('\\0416')), UNISTR('\\005C') || 'x''' || CHR(10), \
         'a' || CHR(10) || CHR(13) || CHR(9) || 'b'';', NULL",
            "3, NULL, NULL, 'NULL', NULL",
        ],
    );
    let out = d.path().join("cdc");
    let ran = rig(&t, &ckpt, &out).run();
    let said = String::from_utf8_lossy(&ran.stderr);
    assert!(ran.status.success(), "{said}");
    assert!(!said.contains(UNREAD_TEXT), "{said}");
    assert_eq!(dir_parquet_i64(&out, "ID"), [1, 2, 3]);
}

/// A change printed in a shape rivet does not know is asked for column by column, under the exact spelling of each name, and delivered.
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_a_change_printed_in_an_unknown_shape_is_delivered() {
    let (_oracle, _duckdb) = needs::<(InTurn<Oracle>, DuckDb)>();
    let t = cdc_table(
        "ora_shape",
        "id NUMBER(18) PRIMARY KEY, v NUMBER(18), \"_x\" NUMBER(18)",
    );
    let (forward, via) = respelled_source(oracle_cdc_url());
    let rig = Rig::oracle_cdc(t.name()).source_url(&via);
    rig.run_ok();
    SqlEngine::Oracle.insert_select(t.name(), "id, v, \"_x\"", "SELECT 1, 10, 7 FROM dual");
    ora_exec(&format!("UPDATE {} SET v = 20, \"_x\" = 8", t.name()));
    forward.reword(
        PRINTED_TEXT,
        "'0','',REPLACE(SQL_REDO,'update','merge into'),ROW_ID,'1','','0'",
    );
    let out = rig.run();
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{said}");
    assert!(said.contains(UNREAD_TEXT), "{said}");
    assert_eq!(
        cdc_id_ops(&rig.out_dir()),
        ops(&[(1, "insert"), (1, "update")])
    );
    assert_eq!(dir_parquet_i64(&rig.out_dir(), "V"), [10, 20]);
    assert_eq!(dir_parquet_i64(&rig.out_dir(), "_x"), [7, 8]);
}

/// A mined number of a size no NUMBER has stops the run with a code, not the process. Fix cell of #1899.
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_a_garbled_number_stops_the_run_with_a_code() {
    let _oracle = needs::<InTurn<Oracle>>();
    let t = cdc_table("ora_garble", "id NUMBER(18) PRIMARY KEY, v NUMBER(18)");
    let (forward, via) = respelled_source(oracle_cdc_url());
    let rig = Rig::oracle_cdc(t.name()).source_url(&via);
    rig.run_ok();
    put(t.name(), 1, 10);
    forward.reword(
        PRINTED_TEXT,
        "'0','',REPLACE(SQL_REDO,'''10''','''1E9223372036854775807'''),ROW_ID,1,'',0",
    );
    let out = rig.run();
    assert_refused(
        &out,
        Refused::by_code("RIVET_SOURCE_CDC_CELL_UNSUPPORTED", 5),
    );
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("1E9223372036854775807"),
        "fixture: the refused value is the garbled one"
    );
    forward.stop_rewording();
    rig.run_ok();
    assert_eq!(cdc_id_ops(&rig.out_dir()), ops(&[(1, "insert")]));
}
