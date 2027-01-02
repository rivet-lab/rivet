//! A keyed load's key and order columns are admitted by the type they land as (docs/operator-contract-matrix.yaml, load_key_columns_admitted_by_landed_type): an incremental cursor that lands as text, and a primary-key column that lands finer-collapsed, are refused by code before the warehouse is touched, and the named remedy delivers the source.

use crate::common::need::*;
use crate::common::*;
use rivet::config::SourceType;

const INEXACT: Refused<'_> = Refused::by_code("RIVET_LOAD_KEY_COLUMN_LANDS_INEXACT", 5);

/// The incremental export of `table` into `w`, keyed on `pk`, cursor `cursor`, graded by the second client.
fn incremental(e: SqlEngine, w: &Warehouse, table: &str, cursor: &str, pk: &str) -> Rig {
    let line = format!("cursor_column: {cursor}");
    w.shape(e.staged(e.rig(table), "incremental", &[line.as_str()]), pk)
}

/// `rivet state reset` of the rig's export, which must succeed.
fn reset_state(rig: &Rig) {
    let out = rig.cli(&["state", "reset", "--export", rig.export_name()]);
    assert!(out.status.success(), "state reset: {out:?}");
}

/// The rig's destination emptied and its state reset, so the oracle grades the parts of the remedy alone.
fn rebaseline(rig: &Rig) {
    assert!(rig.empty_fake_gcs_destination() > 0);
    reset_state(rig);
}

/// A cursor of the source type `bare`, a number with no precision, lands as text: the load is refused twice and by `check`, the warehouse is unchanged, and `decimal(20,0)` under `columns:` then delivers the source in numeric order across a digit boundary.
fn a_bare_number_cursor_is_refused(e: SqlEngine, bare: &str, kind: WarehouseKind) {
    kind.needs_source::<()>(e.source_type());
    let Some(mut w) = Warehouse::of(kind, "kadm") else {
        return;
    };
    let (table, _guard) = e.create(
        "kadm",
        &format!(
            "id {} PRIMARY KEY, ver {bare} NOT NULL, v VARCHAR(10)",
            e.range_int()
        ),
    );
    let (id, ver) = match e.folds_upper() {
        true => ("ID", "VER"),
        false => ("id", "ver"),
    };
    let declared = format!("columns: {{ {ver}: \"decimal(20,0)\" }}");
    w.adopt(&table);
    for row in ["1, 9, 'old1'", "2, 99, 'old2'"] {
        e.exec(&format!("INSERT INTO {table} (id, ver, v) VALUES ({row})"));
    }
    let mut rig = incremental(e, &w, &table, "ver", id);
    rig.run_ok();
    let before = w.fingerprint(&rig, &table);

    assert_refused(&rig.cli(&["check"]), INEXACT);
    assert_refused(&rig.cli_env(&["load"], &w.load_envs()), INEXACT);
    assert_eq!(
        w.fingerprint(&rig, &table),
        before,
        "a refused load touches no warehouse object"
    );
    let text = rig.refuses_twice_and_walks_out(
        &["load"],
        &w.load_envs(),
        INEXACT,
        vec![
            Remedy::wrong(
                "declared the column and reloaded without running the export again",
                Then::Refuses(INEXACT),
                |rig| {
                    rig.amend_export_lines(&[&declared]);
                },
            ),
            Remedy::new(
                &format!("Declare `{ver}` under the export's `columns:` as a `decimal(p,s)` that holds its values (`decimal(20,0)` for whole numbers)"),
                Then::DeliversTheSource,
                |rig| {
                    rebaseline(rig);
                    e.exec(&format!(
                        "UPDATE {table} SET ver = 100, v = 'new2' WHERE id = 2"
                    ));
                    rig.run_ok();
                },
            )
            .in_place(),
        ],
    );
    assert!(text.every_remedy_applied(), "a remedy was not walked");
    assert!(
        text.contains("orders `99` after `100`")
            && text.contains("in the source that lands as text"),
        "the refusal names the order column and why:\n{text}"
    );
    assert_eq!(
        w.pairs(&rig, &table, id, ver, false, false),
        vec![(1, 9), (2, 100)],
        "the view orders VER as a number: 100 replaces 99"
    );
}

/// An Oracle cursor that lands as a number, or is text in the source too, loads as it did before the admission.
#[cfg(feature = "oracle")]
fn oracle_neighbour_cursor_is_admitted(
    kind: WarehouseKind,
    ddl: &str,
    first: &str,
    next: &str,
    read: &str,
    want: i64,
) {
    let e = SqlEngine::Oracle;
    kind.needs_source::<()>(e.source_type());
    let Some(mut w) = Warehouse::of(kind, "kadmn") else {
        return;
    };
    let (table, _guard) = e.create(
        "kadmn",
        &format!("id NUMBER(10) PRIMARY KEY, ver {ddl} NOT NULL, v VARCHAR2(10)"),
    );
    w.adopt(&table);
    e.exec(&format!(
        "INSERT INTO {table} (id, ver, v) VALUES (1, {first}, 'old1')"
    ));
    let rig = incremental(e, &w, &table, "ver", "ID");
    rig.run_ok();
    w.load(&rig);
    e.exec(&format!(
        "UPDATE {table} SET ver = {next}, v = 'new1' WHERE id = 1"
    ));
    rig.run_ok();
    w.load(&rig);
    assert_eq!(
        w.pairs(&rig, &table, "ID", read, false, false),
        vec![(1, want)],
        "{ddl}: the cursor column is admitted and the load delivers the update"
    );
}

/// An MSSQL `datetime2(7)` primary-key column declared `timestamp_ns` is admitted and the load keeps both rows that differ below a microsecond; with no declaration, or declared `timestamp`, the load is refused twice and by `check`, the warehouse is unchanged, and `timestamp_ns` then keeps both rows, read back by the second client.
fn mssql_sub_microsecond_key(kind: WarehouseKind, declared: Option<&str>, via_query: bool) {
    let e = SqlEngine::Mssql;
    kind.needs_source::<()>(e.source_type());
    let Some(mut w) = Warehouse::of(kind, "kadmk") else {
        return;
    };
    let (table, _guard) = e.create(
        "kadmk",
        "dev INT NOT NULL, ts DATETIME2(7) NOT NULL, seq INT NOT NULL",
    );
    w.adopt(&table);
    e.exec(&format!(
        "INSERT INTO {table} (dev, ts, seq) VALUES (1, '2024-01-01 00:00:00.1234561', 1)"
    ));
    let source = if via_query {
        e.rig(&table)
            .query(&format!("SELECT dev, ts, seq FROM {table}"))
    } else {
        e.rig(&table)
    };
    let line = declared.map(|ty| format!("columns: {{ ts: {ty} }}"));
    let lines: Vec<&str> = ["cursor_column: seq"]
        .into_iter()
        .chain(line.as_deref())
        .collect();
    let mut rig = w
        .shape(e.staged(source, "incremental", &lines), "dev, ts")
        .no_oracle(
            "the two rows share a microsecond, so the undeclared landing has one key for both; the view is read back by the second client",
        );
    rig.run_ok();
    e.exec(&format!(
        "INSERT INTO {table} (dev, ts, seq) VALUES (1, '2024-01-01 00:00:00.1234569', 2)"
    ));
    rig.run_ok();
    if declared == Some("timestamp_ns") {
        assert!(rig.cli(&["check"]).status.success(), "check admits the key");
        let load = rig.cli_env(&["load"], &w.load_envs());
        assert!(load.status.success(), "the load: {load:?}");
        assert_eq!(
            w.pairs(&rig, &table, "seq", "dev", false, false),
            vec![(1, 1), (2, 1)],
            "both rows that differ below a microsecond are in the view"
        );
        return;
    }
    let before = w.fingerprint(&rig, &table);

    assert_refused(&rig.cli(&["check"]), INEXACT);
    let refused = rig.cli_env(&["load"], &w.load_envs());
    assert_refused(&refused, INEXACT);
    assert_refused(&rig.cli_env(&["load"], &w.load_envs()), INEXACT);
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&refused.stdout),
        String::from_utf8_lossy(&refused.stderr)
    );
    assert!(
        text.contains("primary-key column `ts` is a `datetime2`")
            && text.contains("as `timestamp_ns`"),
        "the refusal names the key column, its source type and the remedy:\n{text}"
    );
    assert_eq!(
        w.fingerprint(&rig, &table),
        before,
        "a refused load touches no warehouse object"
    );

    rebaseline(&rig);
    rig.set_export_lines(&["cursor_column: seq", "columns: { ts: timestamp_ns }"]);
    let run = rig.cli(&["run"]);
    assert!(run.status.success(), "the remedy's run: {run:?}");
    let load = rig.cli_env(&["load"], &w.load_envs());
    assert!(load.status.success(), "the remedy's load: {load:?}");
    assert_eq!(
        w.pairs(&rig, &table, "seq", "dev", false, false),
        vec![(1, 1), (2, 1)],
        "both rows that differ below a microsecond are in the view"
    );
}

/// `rig`, whose key lands at microseconds, run without the default oracle.
fn in_microseconds(rig: Rig) -> Rig {
    rig.no_oracle(
        "the declared microsecond landing drops what the source's key holds below a microsecond, which the oracle reads the source at",
    )
}

/// An MSSQL CDC export keyed on a `datetime2(7)` column declared `timestamp_ns` is admitted by `check` and `load`; with no declaration, or declared `timestamp`, `check` refuses it by the code `load` refuses it by.
fn mssql_cdc_sub_microsecond_key_check_agrees_with_load(
    kind: WarehouseKind,
    declared: Option<&str>,
) {
    let inexact = declared != Some("timestamp_ns");
    let Some(mut w) = Warehouse::of(kind, "kadmc") else {
        return;
    };
    let mut scn = CdcScenario::mssql_with(
        "kadmc",
        "dev INT NOT NULL, ts DATETIME2(7) NOT NULL, seq INT NOT NULL, PRIMARY KEY (dev, ts)",
        |rig, _| {
            let rig = w.shape(rig.cdc("initial: snapshot"), "dev, ts");
            let rig = match declared {
                Some(ty) => rig.export_line(&format!("columns: {{ ts: {ty} }}")),
                None => rig,
            };
            match inexact {
                true => in_microseconds(rig),
                false => rig,
            }
        },
    );
    let table = scn.table.clone();
    w.adopt(&table);
    scn.sql(&format!(
        "INSERT INTO dbo.{table} (dev, ts, seq) VALUES (1, '2024-01-01 00:00:00.1234561', 1)"
    ));
    scn.settle();
    check_agrees_with_load(&w, &scn, inexact);
}

/// One run of `scn`, then `check` and `load` both refuse its key as landing inexactly when `inexact`, and both admit it otherwise.
fn check_agrees_with_load(w: &Warehouse, scn: &CdcScenario, inexact: bool) {
    scn.rig.run_ok();
    if inexact {
        assert_refused(&scn.rig.cli_env(&["load"], &w.load_envs()), INEXACT);
        assert_refused(&scn.rig.cli(&["check"]), INEXACT);
        return;
    }
    assert!(
        scn.rig.cli(&["check"]).status.success(),
        "check admits the key"
    );
    let load = scn.rig.cli_env(&["load"], &w.load_envs());
    assert!(load.status.success(), "the load: {load:?}");
}

/// Row `seq` of the Oracle table `table`, its key `nanos` nanoseconds past a microsecond.
#[cfg(feature = "oracle")]
fn insert_fine_key(table: &str, nanos: u32, seq: i64) {
    SqlEngine::Oracle.exec(&format!(
        "INSERT INTO {table} (dev, ts, seq) VALUES (1, TIMESTAMP '2024-01-01 00:00:00.123456{nanos}', {seq})"
    ));
}

/// An Oracle CDC export keyed on a `TIMESTAMP(9)` column: declared as microsecond `timestamp` it is refused by `check` and by `load`, declared as `timestamp_ns` both admit it.
#[cfg(feature = "oracle")]
fn oracle_cdc_sub_microsecond_key_check_agrees_with_load(kind: WarehouseKind) {
    for (declared, inexact) in [("timestamp", true), ("timestamp_ns", false)] {
        let Some(mut w) = Warehouse::of(kind, "kadmc") else {
            return;
        };
        let scn = CdcScenario::oracle_cols_with(
            "kadmc",
            "dev NUMBER(10) NOT NULL, ts TIMESTAMP(9) NOT NULL, seq NUMBER(10) NOT NULL, PRIMARY KEY (dev, ts)",
            |rig, _| {
                let rig = w
                    .shape(rig.cdc("initial: snapshot"), "DEV, TS")
                    .export_line(&format!("columns: {{ TS: {declared} }}"));
                match inexact {
                    true => in_microseconds(rig),
                    false => rig,
                }
            },
        );
        w.adopt(&scn.landed());
        insert_fine_key(&scn.table, 100, 1);
        check_agrees_with_load(&w, &scn, inexact);
    }
}

/// An Oracle `TIMESTAMP(9)` primary-key column declared as microsecond `timestamp`: the load is refused twice and by `check`, the warehouse is unchanged, and `timestamp_ns` then keeps both rows that differ below a microsecond.
#[cfg(feature = "oracle")]
fn oracle_sub_microsecond_key_is_refused(kind: WarehouseKind, via_query: bool) {
    let e = SqlEngine::Oracle;
    kind.needs_source::<()>(e.source_type());
    let Some(mut w) = Warehouse::of(kind, "kadmo") else {
        return;
    };
    let (table, _guard) = e.create(
        "kadmo",
        "dev NUMBER(10) NOT NULL, ts TIMESTAMP(9) NOT NULL, seq NUMBER(10) NOT NULL",
    );
    w.adopt(&table);
    insert_fine_key(&table, 100, 1);
    let source = if via_query {
        e.rig(&table)
            .query(&format!("SELECT dev, ts, seq FROM {table}"))
    } else {
        e.rig(&table)
    };
    let mut rig = w
        .shape(
            e.staged(
                source,
                "incremental",
                &["cursor_column: seq", "columns: { TS: timestamp }"],
            ),
            "DEV, TS",
        )
        .no_oracle(
            "the TIMESTAMP(9) rows differ below a microsecond, which the oracle reads the delivered column at; the view is read back by the second client",
        );
    rig.run_ok();
    insert_fine_key(&table, 900, 2);
    rig.run_ok();
    let before = w.fingerprint(&rig, &table);

    assert_refused(&rig.cli(&["check"]), INEXACT);
    let refused = rig.cli_env(&["load"], &w.load_envs());
    assert_refused(&refused, INEXACT);
    assert_refused(&rig.cli_env(&["load"], &w.load_envs()), INEXACT);
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&refused.stdout),
        String::from_utf8_lossy(&refused.stderr)
    );
    assert!(
        text.contains("primary-key column `TS` is a `timestamp(9)`")
            && text.contains("as `timestamp_ns`"),
        "the refusal names the key column, its source type and the remedy:\n{text}"
    );
    assert_eq!(
        w.fingerprint(&rig, &table),
        before,
        "a refused load touches no warehouse object"
    );

    rebaseline(&rig);
    rig.replace_export_line("columns:", "columns: { TS: timestamp_ns }");
    let run = rig.cli(&["run"]);
    assert!(run.status.success(), "the remedy's run: {run:?}");
    let load = rig.cli_env(&["load"], &w.load_envs());
    assert!(load.status.success(), "the remedy's load: {load:?}");
    assert_eq!(
        w.pairs(&rig, &table, "SEQ", "DEV", false, false),
        vec![(1, 1), (2, 1)],
        "both rows that differ below a microsecond are in the view"
    );
}

/// A primary-key column of type `ty`, at most a microsecond fine, read through `query:` when `via_query`, is admitted by `check` and `load` and keeps both rows that differ by one microsecond.
fn a_microsecond_key_is_admitted(e: SqlEngine, ty: &str, kind: WarehouseKind, via_query: bool) {
    kind.needs_source::<()>(e.source_type());
    let Some(mut w) = Warehouse::of(kind, "kadmx") else {
        return;
    };
    let (table, _guard) = e.create(
        "kadmx",
        &format!("dev INT NOT NULL, ts {ty} NOT NULL, seq INT NOT NULL"),
    );
    w.adopt(&table);
    e.exec(&format!(
        "INSERT INTO {table} (dev, ts, seq) VALUES (1, '2024-01-01 00:00:00.123456', 1)"
    ));
    let mut rig = incremental(e, &w, &table, "seq", "dev, ts");
    if via_query {
        rig = rig.query(&format!("SELECT dev, ts, seq FROM {table}"));
    }
    rig.run_ok();
    assert!(rig.cli(&["check"]).status.success(), "check admits the key");
    w.load(&rig);
    e.exec(&format!(
        "INSERT INTO {table} (dev, ts, seq) VALUES (1, '2024-01-01 00:00:00.123457', 2)"
    ));
    rig.run_ok();
    w.load(&rig);
    assert_eq!(
        w.pairs(&rig, &table, "seq", "dev", false, false),
        vec![(1, 1), (2, 1)],
        "a microsecond key is admitted and both rows are delivered"
    );
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_oracle_number_cursor_is_refused_into_clickhouse() {
    let (_oracle, _clickhouse, _gcs) = needs::<(Oracle, ClickHouse, FakeGcs)>();
    a_bare_number_cursor_is_refused(SqlEngine::Oracle, "NUMBER", WarehouseKind::ClickHouse);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_numeric_cursor_with_no_precision_is_refused() {
    let (_pg, _clickhouse, _gcs) = needs::<(Postgres, ClickHouse, FakeGcs)>();
    a_bare_number_cursor_is_refused(SqlEngine::Pg, "NUMERIC", WarehouseKind::ClickHouse);
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_oracle_integer_cursor_is_admitted_into_clickhouse() {
    let (_oracle, _clickhouse, _gcs) = needs::<(Oracle, ClickHouse, FakeGcs)>();
    oracle_neighbour_cursor_is_admitted(
        WarehouseKind::ClickHouse,
        "NUMBER(10,0)",
        "9",
        "100",
        "VER",
        100,
    );
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_oracle_text_cursor_is_admitted_into_clickhouse() {
    let (_oracle, _clickhouse, _gcs) = needs::<(Oracle, ClickHouse, FakeGcs)>();
    oracle_neighbour_cursor_is_admitted(
        WarehouseKind::ClickHouse,
        "VARCHAR2(10)",
        "'a1'",
        "'b2'",
        "ID",
        1,
    );
}

/// The operator-contract row `load_primary_key_landing_finer_than_microsecond` on the source `kind`.
fn a_sub_microsecond_key_is_refused_into_clickhouse(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(SqlEngine::Pg) => {
            a_microsecond_key_is_admitted(
                SqlEngine::Pg,
                "TIMESTAMP(6)",
                WarehouseKind::ClickHouse,
                false,
            );
        }
        LiveSource::Sql(SqlEngine::Mysql) => {
            a_microsecond_key_is_admitted(
                SqlEngine::Mysql,
                "DATETIME(6)",
                WarehouseKind::ClickHouse,
                false,
            );
        }
        LiveSource::Sql(SqlEngine::Mssql) => {
            mssql_sub_microsecond_key(WarehouseKind::ClickHouse, Some("timestamp"), false);
            mssql_sub_microsecond_key(WarehouseKind::ClickHouse, None, false);
        }
        #[cfg(feature = "oracle")]
        LiveSource::Sql(SqlEngine::Oracle) => {
            oracle_sub_microsecond_key_is_refused(WarehouseKind::ClickHouse, false);
        }
        LiveSource::Mongo => no_cell(kind),
    }
}

/// The operator-contract row `load_key_that_is_its_own_cursor_is_admitted` on the source `kind`: a number key that lands as text pages or orders the export, and every run reaches the view across a digit boundary.
fn a_key_that_is_its_own_cursor_loads_every_run(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(SqlEngine::Pg) => {
            a_number_key_orders_the_runs(SqlEngine::Pg, "NUMERIC");
            a_cursor_whose_twin_is_in_the_key_is_refused(SqlEngine::Pg, "NUMERIC", "INT");
        }
        #[cfg(feature = "oracle")]
        LiveSource::Sql(SqlEngine::Oracle) => {
            a_number_key_orders_the_runs(SqlEngine::Oracle, "NUMBER");
            a_cursor_whose_twin_is_in_the_key_is_refused(SqlEngine::Oracle, "NUMBER", "NUMBER(10)");
        }
        LiveSource::Sql(e) => a_number_key_orders_the_runs(e, &e.decimal(20, 0)),
        LiveSource::Mongo => a_resume_export_loads_every_run(),
    }
}

/// An incremental export of `e` whose primary key of type `ty` is its cursor too: two runs, each loaded.
fn a_number_key_orders_the_runs(e: SqlEngine, ty: &str) {
    let warehouse = WarehouseKind::ClickHouse;
    warehouse.needs_source::<()>(e.source_type());
    let Some(mut w) = Warehouse::of(warehouse, "kadmi") else {
        return;
    };
    let shape = format!("id {ty} NOT NULL PRIMARY KEY, v INT NOT NULL");
    let (table, _guard) = e.create("kadmi", &shape);
    w.adopt(&table);
    let (key, value) = if e.folds_upper() {
        ("ID", "V")
    } else {
        ("id", "v")
    };
    let rig = incremental(e, &w, &table, "id", key);
    let mut want = Vec::new();
    for ids in [9..=99, 100..=1000] {
        e.insert_rows(&table, "id, v", ids.clone(), |id| format!("({id}, {id})"));
        want.extend(ids.map(|id| (id, id)));
        rig.run_ok();
        let check = rig.cli(&["check"]);
        assert!(check.status.success(), "check admits the key: {check:?}");
        w.load(&rig);
        let loaded = w.pairs(&rig, &table, key, value, false, false);
        assert_eq!(loaded, want, "every row of every run, each once");
    }
}

/// A cursor `VER` of type `text`, which lands as text, beside another column `ver` of type `number` in the load's key: `check` refuses it by the rule `load` asks too, whichever column stands first.
fn a_cursor_whose_twin_is_in_the_key_is_refused(e: SqlEngine, text: &str, number: &str) {
    let Some(mut w) = Warehouse::of(WarehouseKind::ClickHouse, "kadmt") else {
        return;
    };
    let id = if e.folds_upper() { "ID" } else { "id" };
    let (cursor, twin) = (
        format!("\"VER\" {text} NOT NULL"),
        format!("\"ver\" {number} NOT NULL"),
    );
    for pair in [[&cursor, &twin], [&twin, &cursor]] {
        let shape = format!("id {number} PRIMARY KEY, {}, {}", pair[0], pair[1]);
        let (table, _guard) = e.create("kadmt", &shape);
        w.adopt(&table);
        let rig = incremental(e, &w, &table, "VER", &format!("{id}, ver"));
        assert_refused(&rig.cli(&["check"]), INEXACT);
    }
}

/// A `mongo.resume` export of whole-number `_id`s: two runs, each loaded.
fn a_resume_export_loads_every_run() {
    let warehouse = WarehouseKind::ClickHouse;
    warehouse.needs_source::<()>(SourceType::Mongo);
    let Some(w) = Warehouse::of(warehouse, "kadmi") else {
        return;
    };
    let mdb = unique_name("kadmi");
    let url = mongo_url(SourceType::Mongo, &mdb);
    let m = MongoTest::connect_url(&url, &mdb);
    m.seed_int_id("t", 95);
    let rig = Rig::mongo_batch("t")
        .source_url(&url)
        .mongo("page_size: 500, resume: true");
    let rig = w.shape(rig, "_id");
    for last in [95, 1005] {
        if last > 95 {
            m.append_int_id("t", 96, last - 95);
        }
        rig.run_ok();
        let check = rig.cli(&["check"]);
        assert!(check.status.success(), "check admits the key: {check:?}");
        w.load(&rig);
        let value = "substring(JSONExtractString(document, 'v'), 4)";
        let loaded = w.pairs(&rig, "t", "_id", value, false, false);
        let want: Vec<(i64, i64)> = (1..=last).map(|i| (i, i)).collect();
        assert_eq!(loaded, want, "every document of every run, each once");
    }
}

/// MongoDB has no `query:` export whose key could land: the run refuses the option by code, quoting the query.
fn mongo_refuses_a_query_export() {
    let _mongo = needs::<Mongo>();
    let sql = "SELECT ts FROM kadmq";
    let rig = Rig::mongo_batch("kadmq")
        .source_url(&mongo_url(SourceType::Mongo, "rivet"))
        .query(sql);
    let out = rig.run();
    assert_refused(
        &out,
        Refused::by_code("RIVET_CONFIG_SOURCE_OPTION_UNSUPPORTED", 1),
    );
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(said.contains(sql), "the refusal quotes the query:\n{said}");
}

/// The operator-contract row `load_key_landing_of_a_query_export` on the source `kind`.
fn a_sub_microsecond_query_key_is_refused_into_clickhouse(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(SqlEngine::Pg) => {
            a_microsecond_key_is_admitted(
                SqlEngine::Pg,
                "TIMESTAMP(6)",
                WarehouseKind::ClickHouse,
                true,
            );
        }
        LiveSource::Sql(SqlEngine::Mysql) => {
            a_microsecond_key_is_admitted(
                SqlEngine::Mysql,
                "DATETIME(6)",
                WarehouseKind::ClickHouse,
                true,
            );
        }
        LiveSource::Sql(SqlEngine::Mssql) => {
            mssql_sub_microsecond_key(WarehouseKind::ClickHouse, Some("timestamp"), true);
            mssql_sub_microsecond_key(WarehouseKind::ClickHouse, None, true);
        }
        #[cfg(feature = "oracle")]
        LiveSource::Sql(SqlEngine::Oracle) => {
            oracle_sub_microsecond_key_is_refused(WarehouseKind::ClickHouse, true);
        }
        LiveSource::Mongo => mongo_refuses_a_query_export(),
    }
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_mssql_sub_microsecond_key_lands_at_its_precision_into_clickhouse() {
    let (_mssql, _clickhouse, _gcs) = needs::<(Mssql, ClickHouse, FakeGcs)>();
    mssql_sub_microsecond_key(WarehouseKind::ClickHouse, Some("timestamp_ns"), false);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_mssql_sub_microsecond_query_key_lands_at_its_precision_into_clickhouse() {
    let (_mssql, _clickhouse, _gcs) = needs::<(Mssql, ClickHouse, FakeGcs)>();
    mssql_sub_microsecond_key(WarehouseKind::ClickHouse, Some("timestamp_ns"), true);
}

#[test]
#[ignore = "live: requires clickhouse + fake-gcs + mssql-cdc with SQL Server Agent"]
fn an_mssql_cdc_sub_microsecond_key_declared_timestamp_check_agrees_with_load_into_clickhouse() {
    let (_mssql_cdc, _clickhouse, _gcs) = needs::<(InTurn<MssqlCdc>, ClickHouse, FakeGcs)>();
    for declared in [Some("timestamp"), None] {
        mssql_cdc_sub_microsecond_key_check_agrees_with_load(WarehouseKind::ClickHouse, declared);
    }
}

#[test]
#[ignore = "live: requires clickhouse + fake-gcs + mssql-cdc with SQL Server Agent"]
fn an_mssql_cdc_sub_microsecond_key_is_admitted_at_its_precision_into_clickhouse() {
    let (_mssql_cdc, _clickhouse, _gcs) = needs::<(InTurn<MssqlCdc>, ClickHouse, FakeGcs)>();
    mssql_cdc_sub_microsecond_key_check_agrees_with_load(
        WarehouseKind::ClickHouse,
        Some("timestamp_ns"),
    );
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_oracle_stream_keyed_finer_than_a_microsecond_is_refused_by_check_as_by_load() {
    let (_oracle, _clickhouse, _gcs) = needs::<(InTurn<Oracle>, ClickHouse, FakeGcs)>();
    oracle_cdc_sub_microsecond_key_check_agrees_with_load(WarehouseKind::ClickHouse);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_mssql_microsecond_key_is_admitted_into_clickhouse() {
    let (_mssql, _clickhouse, _gcs) = needs::<(Mssql, ClickHouse, FakeGcs)>();
    let (e, kind) = (SqlEngine::Mssql, WarehouseKind::ClickHouse);
    a_microsecond_key_is_admitted(e, "DATETIME2(6)", kind, false);
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_sub_microsecond_key_is_refused_into_clickhouse_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_sub_microsecond_key_is_refused_into_clickhouse(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_sub_microsecond_key_is_refused_into_clickhouse_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_sub_microsecond_key_is_refused_into_clickhouse(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_sub_microsecond_key_is_refused_into_clickhouse_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_sub_microsecond_key_is_refused_into_clickhouse(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_sub_microsecond_key_is_refused_into_clickhouse_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_sub_microsecond_key_is_refused_into_clickhouse(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_sub_microsecond_query_key_is_refused_into_clickhouse_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_sub_microsecond_query_key_is_refused_into_clickhouse(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_sub_microsecond_query_key_is_refused_into_clickhouse_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_sub_microsecond_query_key_is_refused_into_clickhouse(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_sub_microsecond_query_key_is_refused_into_clickhouse_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_sub_microsecond_query_key_is_refused_into_clickhouse(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_sub_microsecond_query_key_is_refused_into_clickhouse_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_sub_microsecond_query_key_is_refused_into_clickhouse(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_sub_microsecond_query_key_is_refused_into_clickhouse_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_sub_microsecond_query_key_is_refused_into_clickhouse(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_key_that_is_its_own_cursor_loads_every_run_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_key_that_is_its_own_cursor_loads_every_run(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_key_that_is_its_own_cursor_loads_every_run_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_key_that_is_its_own_cursor_loads_every_run(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_key_that_is_its_own_cursor_loads_every_run_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_key_that_is_its_own_cursor_loads_every_run(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_key_that_is_its_own_cursor_loads_every_run_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_key_that_is_its_own_cursor_loads_every_run(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_key_that_is_its_own_cursor_loads_every_run_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_key_that_is_its_own_cursor_loads_every_run(SourceType::Mongo)
}

// @generated end
