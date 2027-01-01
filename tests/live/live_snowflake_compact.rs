//! `rivet compact` on Snowflake: the buffer folds into the base inside one transaction, graded by the rig's DuckDB reader and the source, never by rivet's counters.

use crate::common::need::*;
use crate::common::*;

fn said_of(out: &std::process::Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    )
}

fn load_ok(rig: &Rig) -> String {
    let out = rig.cli(&["load"]);
    let said = said_of(&out);
    assert!(out.status.success(), "rivet load failed:\n{said}");
    said
}

fn compact_ok(rig: &Rig) -> String {
    let out = rig.cli(&["compact"]);
    let said = said_of(&out);
    assert!(out.status.success(), "rivet compact failed:\n{said}");
    said
}

fn num(v: &serde_json::Value) -> i64 {
    match v {
        serde_json::Value::String(s) => s.parse().expect("a number"),
        other @ (serde_json::Value::Null
        | serde_json::Value::Bool(_)
        | serde_json::Value::Number(_)
        | serde_json::Value::Array(_)
        | serde_json::Value::Object(_)) => other.as_i64().expect("a number"),
    }
}

/// `(rows, live rows, flagged rows, NULL flags, SUM(key) over live rows)` of the base.
fn base_profile(sf: &SfLive, table: &str, key: &str) -> (i64, i64, i64, i64, i64) {
    let r = &sf.read(&format!(
        "SELECT COUNT(*), COUNT_IF(NOT __is_deleted), COUNT_IF(__is_deleted), \
         COUNT_IF(__is_deleted IS NULL), COALESCE(SUM(IFF(__is_deleted, 0, {key})), 0) FROM {}",
        sf.fq(table)
    ))[0];
    (num(&r[0]), num(&r[1]), num(&r[2]), num(&r[3]), num(&r[4]))
}

/// Every `(key, value, flag)` of the base, ordered by key: the second client's whole read.
fn base_rows(sf: &SfLive, table: &str, key: &str, value: &str) -> Vec<(i64, Option<i64>, bool)> {
    sf.read(&format!(
        "SELECT {key}, {value}, __is_deleted FROM {} ORDER BY 1",
        sf.fq(table)
    ))
    .iter()
    .map(|r| {
        (
            num(&r[0]),
            (!r[1].is_null()).then(|| num(&r[1])),
            r[2].as_bool()
                .unwrap_or_else(|| r[2].as_str() == Some("true")),
        )
    })
    .collect()
}

fn is_transient(sf: &SfLive, table: &str) -> Option<bool> {
    sf.read(&format!(
        "SELECT is_transient FROM {}.INFORMATION_SCHEMA.TABLES WHERE table_schema = '{}' AND table_name = '{}'",
        sf.database(),
        sf.schema().to_uppercase(),
        table.to_uppercase()
    ))
    .first()
    .map(|r| r[0].as_str() == Some("YES"))
}

/// A stream over `table`, spelled as its engine's catalog spells it, with a batch recipe as its baseline.
fn shape(rig: Rig, table: &str, pk: &str, sf: &SfLive) -> Rig {
    rig.cdc("backfill: auto")
        .also_batch_export("baseline", table, "full")
        .dest_gcs_live(&sf.bucket, &sf.prefix)
        .top_line(&sf.load_line(&format!(", pk: [{pk}]")))
}

/// A stream of `engine` over `(id, v)` shaped for `sf`, its stand entry declared.
fn id_v_stream(engine: SqlEngine, label: &str, sf: &SfLive) -> CdcScenario {
    needs_stream::<()>(engine.source_type());
    let cols = "id BIGINT PRIMARY KEY, v INT";
    let shaped = |r: Rig, t: &str| shape(r, t, "id", sf);
    match engine {
        SqlEngine::Pg => CdcScenario::pg_with(label, cols, shaped),
        SqlEngine::Mysql => CdcScenario::mysql_with(label, cols, shaped),
        SqlEngine::Mssql => CdcScenario::mssql_with(label, cols, shaped),
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => {
            CdcScenario::oracle_with(label, |r, t| shape(r, &format!("RIVET.{t}"), "ID", sf))
        }
    }
}

/// Baseline, a delta of inserts, an update and a delete, a key repeated in the buffer, an insert deleted in the same buffer, then a replay of an already merged buffer from `__merging`: the base ends as the source, once.
fn snowflake_compact_cycle(mut scn: CdcScenario, key: &str, value: &str, sf: &SfLive) {
    let table = scn.landed();
    let changes = format!("{table}__changes");
    let merging = format!("{table}__changes__merging");
    let saved = format!("{table}__saved");
    let _cleanup = sf.cleanup(&[&table, &saved]);
    for id in 1..=5 {
        scn.insert(id);
    }
    scn.settle();

    scn.rig.run_ok();
    let said = load_ok(&scn.rig);
    assert!(said.contains("layout=base+buffer"), "{said}");
    assert_eq!(sf.kind(&table).as_deref(), Some("BASE TABLE"));
    assert_eq!(
        base_profile(sf, &table, key),
        (5, 5, 0, 0, 15),
        "five live rows, no NULL flag"
    );
    compact_ok(&scn.rig);
    assert_eq!(
        base_profile(sf, &table, key),
        (5, 5, 0, 0, 15),
        "a baseline the stream re-captured merges into the same five keys"
    );
    assert_eq!(sf.kind(&changes), None, "no buffer survives a compact");

    for id in 6..=8 {
        scn.insert(id);
    }
    scn.update(1);
    scn.delete(2);
    scn.settle();
    scn.rig.run_ok();
    load_ok(&scn.rig);
    assert_eq!(sf.counts(&changes, "__seq").0, 5, "the five changes wait");
    assert_eq!(
        is_transient(sf, &changes),
        Some(true),
        "the buffer is disposable"
    );
    assert_eq!(
        base_profile(sf, &table, key).0,
        5,
        "the base waits for compact"
    );
    sf.exec(&format!(
        "CREATE TABLE {} AS SELECT * FROM {}",
        sf.fq(&saved),
        sf.fq(&changes)
    ));

    let said = compact_ok(&scn.rig);
    assert!(
        said.contains("COMPACT OK") && said.contains("5 change row(s)"),
        "{said}"
    );
    let (n, live, gone, nulls, sum) = base_profile(sf, &table, key);
    assert_eq!(
        (n, gone, nulls),
        (8, 1, 0),
        "nothing deleted, the delete flagged"
    );
    assert_eq!(live, scn.count(), "live rows == source");
    assert_eq!(sum, 1 + 3 + 4 + 5 + 6 + 7 + 8);
    let rows = base_rows(sf, &table, key, value);
    assert!(
        rows.contains(&(1, Some(99), false)),
        "the update landed: {rows:?}"
    );
    assert!(
        rows.contains(&(2, Some(2), true)),
        "the tombstone keeps its values: {rows:?}"
    );
    assert_eq!(sf.kind(&changes), None, "the buffer is dropped");
    assert_eq!(sf.kind(&merging), None, "nothing is left over");

    sf.exec(&format!(
        "CREATE TABLE {} AS SELECT * FROM {}",
        sf.fq(&merging),
        sf.fq(&saved)
    ));
    let said = compact_ok(&scn.rig);
    assert!(
        said.contains("COMPACT OK"),
        "the leftover is merged: {said}"
    );
    assert_eq!(
        base_rows(sf, &table, key, value),
        rows,
        "merging a buffer again changes nothing"
    );
    assert_eq!(sf.kind(&merging), None, "the leftover is dropped");

    scn.insert(10);
    scn.settle();
    scn.rig.run_ok();
    load_ok(&scn.rig);
    scn.update(10);
    scn.insert(11);
    scn.delete(11);
    scn.settle();
    scn.rig.run_ok();
    load_ok(&scn.rig);
    let said = compact_ok(&scn.rig);
    assert!(said.contains("COMPACT OK"), "{said}");
    let rows = base_rows(sf, &table, key, value);
    assert!(
        rows.contains(&(10, Some(99), false)),
        "the later change won: {rows:?}"
    );
    assert!(
        rows.iter().all(|r| r.0 != 11),
        "an insert deleted inside one buffer never reaches the base: {rows:?}"
    );
    let (n, live, gone, nulls, _) = base_profile(sf, &table, key);
    assert_eq!((n, gone, nulls), (9, 1, 0));
    assert_eq!(live, scn.count(), "live rows == source");
    assert!(
        compact_ok(&scn.rig).contains("COMPACT SKIP"),
        "a second compact is a no-op"
    );
}

/// A baseline staged under `layout: log_view` carries no `__is_deleted`: loaded into a base under the default layout, every row lands live.
fn a_baseline_staged_without_the_flag_lands_live(
    mut scn: CdcScenario,
    pk: &str,
    key: &str,
    sf: &SfLive,
) {
    let table = scn.landed();
    let _cleanup = sf.cleanup(&[&table]);
    for id in 1..=5 {
        scn.insert(id);
    }
    scn.settle();
    scn.rig
        .set_top_line(&sf.load_line(&format!(", pk: [{pk}], layout: log_view")));
    scn.rig.run_ok();
    scn.rig
        .set_top_line(&sf.load_line(&format!(", pk: [{pk}]")));
    let said = load_ok(&scn.rig);
    assert!(said.contains("layout=base+buffer"), "{said}");
    assert_eq!(
        base_profile(sf, &table, key),
        (5, 5, 0, 0, 15),
        "five live rows, no NULL flag"
    );
}

#[test]
#[ignore = "live: requires postgres-cdc + Snowflake creds"]
fn snowflake_baseline_without_the_flag_lands_live_postgres() {
    let Some(sf) = SfLive::from_env("sfb_pg") else {
        return;
    };
    let scn = id_v_stream(SqlEngine::Pg, "sfb_pg", &sf);
    a_baseline_staged_without_the_flag_lands_live(scn, "id", "id", &sf);
}

#[test]
#[ignore = "live: requires mysql-cdc + Snowflake creds"]
fn snowflake_baseline_without_the_flag_lands_live_mysql() {
    let Some(sf) = SfLive::from_env("sfb_my") else {
        return;
    };
    let scn = id_v_stream(SqlEngine::Mysql, "sfb_my", &sf);
    a_baseline_staged_without_the_flag_lands_live(scn, "id", "id", &sf);
}

#[test]
#[ignore = "live: requires mssql-cdc + Snowflake creds"]
fn snowflake_baseline_without_the_flag_lands_live_mssql() {
    let Some(sf) = SfLive::from_env("sfb_ms") else {
        return;
    };
    let scn = id_v_stream(SqlEngine::Mssql, "sfb_ms", &sf);
    a_baseline_staged_without_the_flag_lands_live(scn, "id", "id", &sf);
}

#[test]
#[ignore = "live: requires mongo-rs + Snowflake creds"]
fn snowflake_baseline_without_the_flag_lands_live_mongo() {
    let Some(sf) = SfLive::from_env("sfb_mg") else {
        return;
    };
    let _mongo = needs::<MongoRs>();
    let scn = CdcScenario::mongo_with("sfb_mg", |r, t| shape(r, t, "_id", &sf));
    a_baseline_staged_without_the_flag_lands_live(scn, "_id", "CAST(_id AS INT)", &sf);
}

#[test]
#[ignore = "live: requires postgres-cdc + Snowflake creds"]
fn snowflake_compact_cycle_postgres() {
    let Some(sf) = SfLive::from_env("sfc_pg") else {
        return;
    };
    let scn = id_v_stream(SqlEngine::Pg, "sfc_pg", &sf);
    snowflake_compact_cycle(scn, "id", "v", &sf);
}

#[test]
#[ignore = "live: requires mysql-cdc + Snowflake creds"]
fn snowflake_compact_cycle_mysql() {
    let Some(sf) = SfLive::from_env("sfc_my") else {
        return;
    };
    let scn = id_v_stream(SqlEngine::Mysql, "sfc_my", &sf);
    snowflake_compact_cycle(scn, "id", "v", &sf);
}

#[test]
#[ignore = "live: requires mssql-cdc + Snowflake creds"]
fn snowflake_compact_cycle_mssql() {
    let Some(sf) = SfLive::from_env("sfc_ms") else {
        return;
    };
    let scn = id_v_stream(SqlEngine::Mssql, "sfc_ms", &sf);
    snowflake_compact_cycle(scn, "id", "v", &sf);
}

#[test]
#[ignore = "live: requires mongo-rs + Snowflake creds"]
fn snowflake_compact_cycle_mongo() {
    let Some(sf) = SfLive::from_env("sfc_mg") else {
        return;
    };
    let _mongo = needs::<MongoRs>();
    let scn = CdcScenario::mongo_with("sfc_mg", |r, t| shape(r, t, "_id", &sf));
    snowflake_compact_cycle(scn, "CAST(_id AS INT)", "CAST(document:v AS INT)", &sf);
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: needs Oracle + Snowflake creds"]
fn an_oracle_baseline_staged_without_the_flag_is_live_in_its_snowflake_base() {
    let Some(sf) = SfLive::from_env("sfb_ora") else {
        return;
    };
    let scn = id_v_stream(SqlEngine::Oracle, "sfb_ora", &sf);
    a_baseline_staged_without_the_flag_lands_live(scn, "ID", "ID", &sf);
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: needs Oracle + Snowflake creds"]
fn an_oracle_stream_compacts_into_its_snowflake_base() {
    let Some(sf) = SfLive::from_env("sfc_ora") else {
        return;
    };
    let scn = id_v_stream(SqlEngine::Oracle, "sfc_ora", &sf);
    snowflake_compact_cycle(scn, "ID", "V", &sf);
}

/// The `(id, v)` rows of the Oracle table `t`, ordered by id.
#[cfg(feature = "oracle")]
fn oracle_pairs(t: &str) -> Vec<(i64, i64)> {
    ora_text_rows(&format!(
        "SELECT TO_CHAR(id), TO_CHAR(v) FROM {t} ORDER BY id"
    ))
    .iter()
    .map(|r| {
        let n = |i: usize| r[i].as_deref().expect("a number").parse().expect("an id");
        (n(0), n(1))
    })
    .collect()
}

/// A key updated twice in one transaction and across two, a key moved, a key deleted and inserted again, a load that dies after appending (log_view) or two loads before one compact (base_buffer), a column added: Snowflake holds Oracle's rows after each cycle.
#[cfg(feature = "oracle")]
fn oracle_changes_keep_their_order(layout: &str) {
    let Some(sf) = SfLive::from_env("sfo_ora") else {
        return;
    };
    let _oracle = needs::<InTurn<Oracle>>();
    let mut s = CdcScenario::oracle_with("sfo_ora", |rig, _| {
        rig.cdc("initial: snapshot")
            .dest_gcs_live(&sf.bucket, &format!("{}/{layout}", sf.prefix))
            .top_line(&sf.load_line(&format!(", pk: [ID], layout: {layout}")))
    });
    let (t, table) = (s.table.clone(), s.landed());
    let _cleanup = sf.cleanup(&[&table]);
    let live = |columns: &str| {
        sf.read(&format!(
            "SELECT {columns} FROM {} WHERE NOT COALESCE(__is_deleted, FALSE) ORDER BY ID",
            sf.fq(&table)
        ))
    };
    let load = |s: &CdcScenario, step: &str| {
        load_ok(&s.rig);
        if layout == "base_buffer" {
            compact_ok(&s.rig);
        }
        let landed: Vec<(i64, i64)> = live("ID, V")
            .iter()
            .map(|r| (num(&r[0]), num(&r[1])))
            .collect();
        assert_eq!(landed, oracle_pairs(&t), "{layout}, {step}");
    };
    (1..=5).for_each(|id| s.insert(id));
    s.rig.run_ok();
    load(&s, "snapshot");

    s.insert(6);
    ora_exec(&format!(
        "BEGIN UPDATE {t} SET v = 30 WHERE id = 3; UPDATE {t} SET v = 31 WHERE id = 3; END;"
    ));
    s.sql(&format!("UPDATE {t} SET v = 98 WHERE id = 1"));
    s.sql(&format!("UPDATE {t} SET v = 97 WHERE id = 1"));
    ora_exec(&format!(
        "BEGIN UPDATE {t} SET id = 9 WHERE id = 4; DELETE FROM {t} WHERE id = 2; END;"
    ));
    s.rig.run_ok();
    load(&s, "changes");

    s.insert(2);
    s.delete(9);
    s.rig.run_ok();
    if layout == "log_view" {
        let crashed = s
            .rig
            .load_args_env(&[], &[("RIVET_TEST_PANIC_AT", "load_after_append")]);
        assert!(!crashed.status.success(), "the hook must stop the load");
    } else {
        load_ok(&s.rig);
        s.sql(&format!("UPDATE {t} SET v = 55 WHERE id IN (2, 5)"));
        s.rig.run_ok();
    }
    load(
        &s,
        "a second load of the same rows, or two loads in one buffer",
    );

    s.sql(&format!("ALTER TABLE {t} ADD (w NUMBER(18))"));
    s.insert(7);
    s.sql(&format!("UPDATE {t} SET w = id * 10 WHERE id > 5"));
    s.rig.run_ok();
    load(&s, "a column added");
    let added: Vec<(i64, Option<i64>)> = live("ID, W")
        .iter()
        .map(|r| (num(&r[0]), (!r[1].is_null()).then(|| num(&r[1]))))
        .collect();
    assert_eq!(
        added,
        vec![
            (1, None),
            (2, None),
            (3, None),
            (5, None),
            (6, Some(60)),
            (7, Some(70))
        ],
        "{layout}"
    );
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: needs Oracle + Snowflake creds"]
fn the_order_of_oracle_changes_decides_the_live_snowflake_row() {
    oracle_changes_keep_their_order("log_view");
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: needs Oracle + Snowflake creds"]
fn the_order_of_oracle_changes_decides_the_snowflake_row_compact_leaves() {
    oracle_changes_keep_their_order("base_buffer");
}

/// SIGKILL of a load whose changes are in the buffer and not in the ledger, run again before or after a compact, and what a cut-off compact leaves of its buffer (renamed and not merged, merged and not dropped): the base equals Oracle each time.
#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: needs Oracle + Snowflake creds"]
fn a_killed_oracle_load_or_compact_leaves_its_snowflake_base_right() {
    let Some(sf) = SfLive::from_env("sfk_ora") else {
        return;
    };
    let _oracle = needs::<InTurn<Oracle>>();
    let mut s = id_v_stream(SqlEngine::Oracle, "sfk_ora", &sf);
    let (t, table) = (s.table.clone(), s.landed());
    let kept = format!("{table}__kept");
    let _cleanup = sf.cleanup(&[&table, &kept]);
    (1..=6).for_each(|id| s.insert(id));
    let buffer = format!("{table}__changes");
    let merging = format!("{buffer}__merging");
    let compacted = |step: &str| {
        compact_ok(&s.rig);
        let live: Vec<(i64, i64)> = base_rows(&sf, &table, "ID", "V")
            .into_iter()
            .filter(|r| !r.2)
            .map(|r| (r.0, r.1.expect("a value")))
            .collect();
        assert_eq!(live, oracle_pairs(&t), "{step}");
        assert!(sf.kind(&buffer).is_none(), "{step}: the buffer stays");
        assert!(sf.kind(&merging).is_none(), "{step}: the leftover stays");
    };
    let change = |sql: &str| {
        ora_exec(&sql.replace("{t}", &t));
        s.rig.run_ok();
    };
    let killed_load = |rows: i64| {
        let state = s.rig.state_db(&[]);
        state.hold_the_ledger_rows_of(&table);
        s.rig.killed_once(&["load"], &[], "an appended buffer", || {
            sf.kind(&buffer).is_some() && sf.counts(&buffer, "ID").0 == rows
        });
        state.release_the_ledger_rows_of(&table);
    };
    s.rig.run_ok();
    load_ok(&s.rig);
    compacted("the baseline");

    change("UPDATE {t} SET v = v + 10 WHERE id < 4");
    killed_load(3);
    load_ok(&s.rig);
    assert_eq!(
        sf.counts(&buffer, "ID"),
        (6, 3),
        "the killed load's rows again"
    );
    compacted("a killed load, run again");

    change("DELETE FROM {t} WHERE id < 3");
    killed_load(2);
    compacted("a killed load, compacted before it is run again");
    change("UPDATE {t} SET v = v + 100 WHERE id > 2");
    load_ok(&s.rig);
    assert_eq!(
        sf.counts(&buffer, "ID"),
        (6, 6),
        "two deletes again, four updates"
    );
    compacted("the killed load's rows again beside newer ones");

    let [kept, log, left] = [&kept, &buffer, &merging].map(|n| sf.fq(n));
    let keep = format!("CREATE TRANSIENT TABLE {kept} CLONE {log}");
    let leave = format!("ALTER TABLE {kept} RENAME TO {left}");
    change("UPDATE {t} SET v = v + 1000 WHERE id > 3");
    load_ok(&s.rig);
    sf.exec(&keep);
    change("DELETE FROM {t} WHERE id = 6");
    load_ok(&s.rig);
    sf.exec(&format!(
        "DELETE FROM {log} WHERE __pos IN (SELECT __pos FROM {kept})"
    ));
    assert_eq!(sf.counts(&buffer, "ID").0, 1, "the later delete alone");
    sf.exec(&leave);
    compacted("a compact cut off before its merge");

    change("UPDATE {t} SET v = v + 5000 WHERE id > 3");
    load_ok(&s.rig);
    sf.exec(&keep);
    compacted("a whole compact");
    change("DELETE FROM {t} WHERE id = 5");
    load_ok(&s.rig);
    sf.exec(&leave);
    compacted("a compact cut off between its merge and its drop");
}

/// Every type the Oracle stream captures: a thousand rows the snapshot loads and the same rows the stream loads under a moved key read back equal in Snowflake, before and after the updates and deletes of a third cycle.
#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: needs Oracle + Snowflake creds"]
fn an_oracle_stream_row_reaches_snowflake_as_the_snapshot_row_does() {
    let Some(sf) = SfLive::from_env("types_ora") else {
        return;
    };
    let _oracle = needs::<InTurn<Oracle>>();
    let source = crate::live_cdc_oracledb::type_table();
    let t = source.name();
    crate::live_cdc_oracledb::seed_types(t);
    ora_exec(&format!(
        "INSERT INTO {t} SELECT 1000 + LEVEL, LEVEL / 8, LEVEL / 1024, LEVEL, LEVEL * 1000003, \
         LEVEL / 4, LEVEL / 7, DATE '1970-01-01' + LEVEL * 13, \
         TIMESTAMP '1999-12-31 23:59:59.999999' + NUMTODSINTERVAL(LEVEL * 7919, 'SECOND'), \
         TIMESTAMP '2024-01-01 00:00:00.123456789' + NUMTODSINTERVAL(LEVEL, 'MINUTE'), \
         FROM_TZ(TIMESTAMP '2024-03-31 00:30:00.5' + NUMTODSINTERVAL(LEVEL, 'HOUR'), '+05:30'), \
         TIMESTAMP '2024-10-27 00:30:00.25 +00:00' + NUMTODSINTERVAL(LEVEL, 'HOUR'), \
         'row ' || LEVEL, N'строка ' || LEVEL, 'c' || MOD(LEVEL, 1000), \
         HEXTORAW(LPAD(TO_CHAR(LEVEL, 'FMXXXX'), 8, '0')) FROM DUAL CONNECT BY LEVEL <= 1000"
    ));
    let rig = Rig::oracle_cdc(t)
        .cdc("initial: snapshot")
        .dest_gcs_live(&sf.bucket, &sf.prefix)
        .top_line(&sf.load_line(", pk: [ID], layout: log_view"));
    let table = format!("RIVET_{t}");
    let _cleanup = sf.cleanup(&[&table]);
    let rows = || {
        sf.read(&format!(
            "SELECT * EXCLUDE (ID, BF, BD, D, TS, __is_deleted), TO_VARCHAR(BF), TO_VARCHAR(BD), \
             TO_VARCHAR(D, 'UUUU-MM-DD HH24:MI:SS.FF9'), TO_VARCHAR(TS, 'UUUU-MM-DD HH24:MI:SS.FF9') \
             FROM {} WHERE NOT COALESCE(__is_deleted, FALSE) ORDER BY ID",
            sf.fq(&table)
        ))
    };
    rig.run_ok();
    load_ok(&rig);
    let snapshot = rows();
    assert_eq!(snapshot.len(), 1004);
    ora_exec(&format!("UPDATE {t} SET id = id + 100000"));
    rig.run_ok();
    load_ok(&rig);
    let gone = sf.read(&format!(
        "SELECT COUNT(*) FROM {} WHERE __is_deleted AND ID < 100000",
        sf.fq(&table)
    ));
    assert_eq!(
        num(&gone[0][0]),
        1004,
        "every key moved, so every live row came from the stream"
    );
    assert_eq!(rows(), snapshot);
    ora_exec(&format!(
        "BEGIN DELETE FROM {t} WHERE MOD(id, 5) = 0; \
         UPDATE {t} SET vc = vc || '!', n_dec = -n_dec, ts9 = NULL WHERE MOD(id, 3) = 0; END;"
    ));
    rig.run_ok();
    load_ok(&rig);
    let left = ora_text_rows(&format!("SELECT TO_CHAR(COUNT(*)) FROM {t}"));
    assert_eq!(Some(rows().len().to_string()), left[0][0]);
}

/// `rivet init --mode cdc` with a Snowflake target, then check and three cycles of run, load and compact as written: the base equals Oracle.
#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: needs Oracle + Snowflake creds"]
fn an_oracle_config_init_writes_loads_into_snowflake_as_written() {
    use crate::live_init_delta::rivet_ok_in;
    let Some(sf) = SfLive::from_env("sfi_ora") else {
        return;
    };
    let _oracle = needs::<Oracle>();
    let mut s = CdcScenario::oracle_with("sfi_ora", |rig, _| rig);
    let (t, table) = (s.table.clone(), s.landed());
    let _cleanup = sf.cleanup(&[&table]);
    let dir = tempfile::tempdir().expect("config dir");
    let mut args = vec![
        "init",
        "--source",
        oracle_cdc_url(),
        "--schema",
        "RIVET",
        "--table",
        &t,
        "--mode",
        "cdc",
        "--gcs-bucket",
        &sf.bucket,
        "--output",
        "rivet.yaml",
    ];
    args.extend(sf.init_flags());
    let said = rivet_ok_in(dir.path(), &args, &[]);
    assert!(said.contains("rivet compact -c"), "{said}");
    let written = std::fs::read_to_string(dir.path().join("rivet.yaml")).expect("a config");
    let _gcs = ConfigGcsPrefixes::of(&written);
    let rivet = |verb: &str| {
        let db = [("DATABASE_URL", oracle_cdc_url())];
        rivet_ok_in(dir.path(), &[verb, "-c", "rivet.yaml"], &db)
    };
    (1..=10).for_each(|id| s.insert(id));
    rivet("check");
    for cycle in 1..=3 {
        for verb in ["run", "load", "compact"] {
            rivet(verb);
        }
        let live: Vec<(i64, i64)> = base_rows(&sf, &table, "ID", "V")
            .into_iter()
            .filter(|r| !r.2)
            .map(|r| (r.0, r.1.expect("a value")))
            .collect();
        assert_eq!(live, oracle_pairs(&t), "cycle {cycle}");
        s.insert(10 + cycle);
        s.update(cycle);
        s.delete(cycle + 5);
    }
}

/// An incremental export under the default layout: the first cycle lands the base, later cycles fill the buffer, and `rivet compact` folds it in.
fn an_incremental_buffer_compacts_into_its_base(e: SqlEngine) {
    let Some(sf) = SfLive::from_env("sfc_inc") else {
        return;
    };
    e.alive();
    let (table, _guard) = e.table("sfc_inc");
    let changes = format!("{table}__changes");
    let _cleanup = sf.cleanup(&[&table]);
    e.insert(&table, 1..=10, 10, Some(1));
    let rig = e
        .rig(&table)
        .restage("incremental", &["cursor_column: id"])
        .dest_gcs_live(&sf.bucket, &sf.prefix)
        .top_line(&sf.load_line(", pk: [id]"));
    rig.run_ok();
    load_ok(&rig);
    assert_eq!(sf.kind(&table).as_deref(), Some("BASE TABLE"));
    assert_eq!(sf.kind(&changes), None, "no buffer yet");

    e.insert(&table, 11..=13, 5, Some(2));
    rig.run_ok();
    load_ok(&rig);
    assert_eq!(
        sf.kind(&table).as_deref(),
        Some("BASE TABLE"),
        "no view over a buffer"
    );
    assert_eq!(sf.counts(&changes, "id"), (3, 3));
    assert_eq!(
        sf.counts(&table, "id"),
        (10, 10),
        "the base waits for compact"
    );

    let said = compact_ok(&rig);
    assert!(
        said.contains("COMPACT OK") && said.contains("3 change row(s)"),
        "{said}"
    );
    assert_eq!(sf.counts(&table, "id"), (13, 13));
    assert_eq!(sf.kind(&changes), None);
    assert!(compact_ok(&rig).contains("COMPACT SKIP"));
}

#[test]
#[ignore = "live: requires docker compose up -d postgres + Snowflake creds"]
fn snowflake_incremental_buffer_compacts_into_its_base_postgres() {
    an_incremental_buffer_compacts_into_its_base(SqlEngine::Pg);
}

#[test]
#[ignore = "live: requires docker compose up -d mysql + Snowflake creds"]
fn snowflake_incremental_buffer_compacts_into_its_base_mysql() {
    an_incremental_buffer_compacts_into_its_base(SqlEngine::Mysql);
}

/// A log+view table's view under the base name stops `rivet load` and `rivet compact` once the default layout is back: the coded conflict names `load.layout: log_view`, and the view and the log are as they were.
fn a_view_under_the_base_name_stops_load_and_compact(e: SqlEngine) {
    let Some(sf) = SfLive::from_env("sfc_view") else {
        return;
    };
    e.alive();
    let (table, _guard) = e.table("sfc_view");
    let changes = format!("{table}__changes");
    let _cleanup = sf.cleanup(&[&table]);
    e.insert(&table, 1..=10, 10, Some(1));
    let rig = e
        .rig(&table)
        .restage("incremental", &["cursor_column: id"])
        .dest_gcs_live(&sf.bucket, &sf.prefix)
        .top_line(&sf.load_line(", pk: [id], layout: log_view"));
    rig.run_ok();
    load_ok(&rig);
    e.insert(&table, 11..=13, 5, Some(2));
    rig.run_ok();
    load_ok(&rig);
    assert_eq!(sf.kind(&table).as_deref(), Some("VIEW"));
    assert_eq!(sf.counts(&changes, "id"), (13, 13));

    let rig = rig.clear_top_lines().top_line(&sf.load_line(", pk: [id]"));
    e.insert(&table, 14..=15, 5, Some(3));
    rig.run_ok();
    for cmd in ["load", "compact"] {
        let out = rig.cli(&[cmd]);
        assert_refused(
            &out,
            Refused::by_code("RIVET_LOAD_TARGET_OBJECT_CONFLICT", 5),
        );
        assert!(
            said_of(&out).contains("`load.layout: log_view`"),
            "{cmd}: the remedy is named:\n{}",
            said_of(&out)
        );
        assert_eq!(
            sf.kind(&table).as_deref(),
            Some("VIEW"),
            "{cmd} left the view alone"
        );
        assert_eq!(
            sf.counts(&changes, "id"),
            (13, 13),
            "{cmd} wrote nothing to the log"
        );
    }
}

#[test]
#[ignore = "live: requires docker compose up -d postgres + Snowflake creds"]
fn snowflake_view_under_the_base_name_stops_load_and_compact_postgres() {
    a_view_under_the_base_name_stops_load_and_compact(SqlEngine::Pg);
}

#[test]
#[ignore = "live: requires docker compose up -d mysql + Snowflake creds"]
fn snowflake_view_under_the_base_name_stops_load_and_compact_mysql() {
    a_view_under_the_base_name_stops_load_and_compact(SqlEngine::Mysql);
}
