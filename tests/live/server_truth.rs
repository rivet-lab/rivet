//! The answers of a source's catalog that decide which rows are read, held against the rows the server has.
//!
//! A method is asked about every [`TableShape`] the engine can hold; the oracle is the
//! server's own count of the same rows, read by the test's client.

use rivet::config::SourceType;
use rivet::source::Source;
use rivet_core::facade::sql::TableName;

use crate::common::need::needs_source;
use crate::common::*;

const NO_KEY_TO_PAGE: Refused<'_> = Refused::by_code("RIVET_PLAN_CHUNK_KEY_UNUSABLE", 1);
const NO_KEY_TO_MERGE: Refused<'_> = Refused::by_code("RIVET_LOAD_PRIMARY_KEY_MISSING", 1);

/// The key column of every shaped table, as the catalog of `engine` spells it.
fn key_of(engine: SqlEngine) -> &'static str {
    if engine.folds_upper() { "K" } else { "k" }
}

/// Whether the server holds the key `k` of a table of `shape` over every row, so that it is named and nothing stops.
fn holds(shape: TableShape) -> bool {
    matches!(shape, TableShape::Keyed | TableShape::KeyCarriesAnother)
}

/// Every shaped table the engine can hold, with its shape.
fn shaped(engine: SqlEngine) -> Vec<(TableShape, Shaped)> {
    let tables: Vec<_> = TableShape::ALL
        .into_iter()
        .filter_map(|shape| Some((shape, engine.shaped(shape)?)))
        .collect();
    assert!(
        tables.iter().any(|(shape, _)| *shape == TableShape::Keyed),
        "every engine has a table with a key"
    );
    tables
}

/// A column named as a keyset key holds another value in every row and no NULL.
pub fn named_keys_hold(s: &mut dyn Source, engine: SqlEngine) {
    let mut lies = Vec::new();
    for (shape, t) in shaped(engine) {
        let table = &t.table;
        let said = s
            .introspect_for_chunking(TableName::written(table))
            .expect("introspect");
        let rows = engine.count(&format!("SELECT COUNT(*) FROM {table}"));
        for key in &said.keyset_keys {
            let distinct = engine.count(&format!("SELECT COUNT(DISTINCT {key}) FROM {table}"));
            if distinct != rows {
                lies.push(format!(
                    "{shape:?}: {key} is a keyset key, {distinct} values in {rows} rows"
                ));
            }
        }
        if holds(shape) {
            assert_eq!(said.keyset_keys, [key_of(engine)], "a proven key is named");
            assert_eq!(said.single_int_pk.as_deref(), Some(key_of(engine)));
        }
    }
    assert!(lies.is_empty(), "{engine:?}: {lies:#?}");
}

/// The primary key tells every row of its table from the others; a UNION counts its values, as MySQL drops a DISTINCT over a key it takes at its word.
pub fn the_primary_key_tells_rows_apart(s: &mut dyn Source, engine: SqlEngine) {
    let mut lies = Vec::new();
    for (shape, t) in shaped(engine) {
        let table = &t.table;
        let key = s
            .catalog()
            .primary_key(TableName::written(table))
            .expect("primary_key");
        if holds(shape) {
            assert_eq!(key, Some(vec![key_of(engine).to_string()]));
        }
        let Some(key) = key else { continue };
        let key = key.join(", ");
        let rows = engine.count(&format!("SELECT COUNT(*) FROM {table}"));
        let apart = engine.count(&format!(
            "SELECT COUNT(*) FROM (SELECT {key} FROM {table} UNION SELECT {key} FROM {table}) d"
        ));
        if apart != rows {
            lies.push(format!(
                "{shape:?}: ({key}) is the primary key, {apart} values in {rows} rows"
            ));
        }
    }
    assert!(lies.is_empty(), "{engine:?}: {lies:#?}");
}

/// The key of a TimescaleDB hypertable holds over its chunks, which its catalog beside the parent tells from other child tables.
pub fn a_hypertable_keeps_its_key() {
    let db = SqlEngine::Pg.scratch_database("cut");
    db.table_with("cut", 1..=3);
    db.table_with("chunk", 4..=6);
    let mut client = postgres::Client::connect(&db.url(), postgres::NoTls).expect("connect");
    let mut run = |sql: &str| client.batch_execute(sql).expect(sql);
    run("ALTER TABLE chunk INHERIT cut");
    run(&SqlEngine::Pg.create_schema_sql("_timescaledb_catalog"));
    run(
        "SELECT 'public'::name AS schema_name, 'chunk'::name AS table_name \
           INTO _timescaledb_catalog.hypertable",
    );
    let key = || {
        let mut s = rivet::engines::connect(SourceType::Postgres, &db.url(), None, None).unwrap();
        s.catalog().primary_key(TableName::written("cut")).unwrap()
    };
    assert_eq!(key(), None, "a parent the extension does not cut");
    run("UPDATE _timescaledb_catalog.hypertable SET table_name = 'cut'");
    assert_eq!(key(), Some(vec!["id".to_string()]));
}

/// The engine of `kind`, which has tables.
fn sql(kind: SourceType) -> SqlEngine {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => engine,
        LiveSource::Mongo => panic!("a collection has no key beside `_id`"),
    }
}

/// The values of `v`, which differ in every shaped row, that the source holds.
fn source_rows(engine: SqlEngine, table: &str) -> i64 {
    engine.count(&format!("SELECT COUNT(DISTINCT v) FROM {table}"))
}

/// Pages of one row over every shaped table by its column `k` deliver every row, or the run stops with the code and `chunk_column: k` or `mode: full` delivers them.
fn a_key_the_server_does_not_hold_stops_the_pages(kind: SourceType) {
    needs_source::<()>(kind);
    let engine = sql(kind);
    let mut stopped = Vec::new();
    for (shape, t) in shaped(engine) {
        let export = |mode: &str, lines: &[&str]| engine.staged(engine.rig(&t.table), mode, lines);
        let all = |rig: &Rig| {
            let v = if engine.folds_upper() { "V" } else { "v" };
            let rows = Warehouse::declared_pairs(&rig.out_dir(), v, v, false).len();
            assert_eq!(
                i64::try_from(rows).unwrap(),
                source_rows(engine, &t.table),
                "{shape:?}"
            );
        };
        let mut rig = export("chunked", &["chunk_by_key: k", "chunk_size: 1"]);
        let out = rig.run();
        if out.status.success() {
            all(&rig);
            continue;
        }
        let whole = Remedy::new("mode: full", Then::DeliversTheSource, |r| {
            r.rebuilt(|r| engine.staged(r, "full", &[]))
        });
        let another = Remedy::wrong(
            "pages by a column with no index",
            Then::Refuses(NO_KEY_TO_PAGE),
            |r| r.rebuilt(|r| engine.staged(r, "chunked", &["chunk_by_key: v", "chunk_size: 1"])),
        );
        rig.refuses_twice_and_walks_out(&["run"], &[], NO_KEY_TO_PAGE, vec![another, whole]);
        all(&rig);
        stopped.push(shape);
    }
    assert!(!stopped.into_iter().any(holds), "a proven key pages");
    a_pair_key_switched_off_stops_the_pages(engine);
}

/// Pages by both columns of a key that is switched off and repeats, in three rows of each four, stop with the code, and `mode: full` delivers every row; not on an engine that switches no key off.
fn a_pair_key_switched_off_stops_the_pages(engine: SqlEngine) {
    let (kind, off) = match engine {
        SqlEngine::Pg | SqlEngine::Mysql => return,
        SqlEngine::Mssql => ("NONCLUSTERED", "ALTER INDEX ALL ON {t} DISABLE"),
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => ("", "ALTER TABLE {t} DISABLE PRIMARY KEY"),
    };
    let int = engine.range_int();
    let columns = format!("k {int}, w {int}, v {int}, PRIMARY KEY {kind} (k, w)");
    let (table, _guard) = engine.create("pair", &columns);
    engine.exec(&off.replace("{t}", &table));
    engine.insert_rows(&table, "k, w, v", 1..=20, |i| {
        format!("({}, 1, {i})", i / 4)
    });
    let pages = |r: Rig, by: &str| engine.staged(r, "chunked", &[by, "chunk_size: 3"]);
    let whole = Remedy::new("mode: full", Then::DeliversTheSource, |r| {
        r.rebuilt(|r| engine.staged(r, "full", &[]))
    });
    let another = Remedy::wrong(
        "pages by a column with no index",
        Then::Refuses(NO_KEY_TO_PAGE),
        |r| r.rebuilt(|r| pages(r, "chunk_by_key: v")),
    );
    pages(engine.rig(&table), "chunk_by_key: [k, w]").refuses_twice_and_walks_out(
        &["run"],
        &[],
        NO_KEY_TO_PAGE,
        vec![another, whole],
    );
}

/// An incremental load over every shaped table with no `pk:` serves every row after two cycles, or it stops with the code and `pk:` naming the columns that tell the rows apart serves them.
fn a_key_the_server_does_not_hold_stops_the_load(kind: SourceType) {
    WarehouseKind::ClickHouse.needs_source::<()>(kind);
    let engine = sql(kind);
    let v = if engine.folds_upper() { "V" } else { "v" };
    let mut stopped = Vec::new();
    for (shape, t) in shaped(engine) {
        let w = Warehouse::of(WarehouseKind::ClickHouse, "heldkey").expect("ClickHouse");
        let keyed = w.clickhouse_load_line(CLICKHOUSE_HTTP_URL.get(), v);
        let plain = keyed.replace(&format!(", pk: [{v}]"), "");
        assert_ne!(plain, keyed);
        let export = engine.staged(engine.rig(&t.table), "incremental", &["cursor_column: v"]);
        let mut rig = w.shape(export, v).census_key(v);
        rig.replace_top_line("load:", &plain);
        let all = || {
            let sql = format!(
                "SELECT toString(count()) AS n FROM {}.{}",
                w.database(),
                t.table
            );
            let served = clickhouse_run_sql_json(&sql)[0]["n"]
                .as_str()
                .expect("a count")
                .to_string();
            assert_eq!(
                served,
                source_rows(engine, &t.table).to_string(),
                "{shape:?}"
            );
        };
        rig.run_ok();
        let first = rig.load_args_env(&[], &w.load_envs());
        engine.add_shaped(&t.table, Some(900), 100);
        if holds(shape) {
            engine.exec(&format!("UPDATE {} SET v = 200 WHERE v = 1", t.table));
        }
        rig.run_ok();
        if first.status.success() {
            w.load(&rig);
            all();
            continue;
        }
        let again = Remedy::wrong(
            "runs the export again",
            Then::Refuses(NO_KEY_TO_MERGE),
            |r| r.run_ok(),
        );
        let named = Remedy::new(
            "declare the columns that tell its rows apart",
            Then::DeliversTheSource,
            |r| {
                r.replace_top_line("load:", &keyed);
            },
        )
        .in_place();
        rig.refuses_twice_and_walks_out(
            &["load"],
            &w.load_envs(),
            NO_KEY_TO_MERGE,
            vec![again, named],
        );
        all();
        stopped.push(shape);
    }
    assert!(!stopped.into_iter().any(holds), "a proven key merges");
}

/// PostgreSQL 18: pages by a unique column whose NOT NULL was never checked stop, as it still holds a NULL no page reads; checked, the column is a key again.
#[test]
#[ignore = "live: requires the optional PostgreSQL 18 server of dev/stand"]
fn pg18_a_not_null_never_checked_makes_no_page_key() {
    if !pg_modern_alive() {
        let cell = "pg18_a_not_null_never_checked_makes_no_page_key: pg18-batch (:5518) is not up";
        return skip_needs(Need::Stand, cell);
    }
    let table = unique_name("nncheck");
    let mut client = postgres::Client::connect(POSTGRES_MODERN_URL, postgres::NoTls).unwrap();
    let mut run = |sql: &str| client.batch_execute(sql).expect(sql);
    run(&format!(
        "SELECT NULLIF(g, 3) AS k, g AS v INTO {table} FROM generate_series(1, 5) g; \
         ALTER TABLE {table} ADD UNIQUE (k), ADD CONSTRAINT held NOT NULL k NOT VALID"
    ));
    let paged = |r: Rig| SqlEngine::Pg.staged(r, "chunked", &["chunk_by_key: k", "chunk_size: 2"]);
    let mut rig = paged(Rig::pg_batch(&table).source_url(POSTGRES_MODERN_URL));
    let another = Remedy::wrong("runs again", Then::Refuses(NO_KEY_TO_PAGE), |_| {});
    let whole = Remedy::new("mode: full", Then::DeliversTheSource, |r| {
        r.rebuilt(|r| SqlEngine::Pg.staged(r, "full", &[]))
    });
    rig.refuses_twice_and_walks_out(&["run"], &[], NO_KEY_TO_PAGE, vec![another, whole]);
    run(&format!(
        "UPDATE {table} SET k = 3 WHERE k IS NULL; ALTER TABLE {table} VALIDATE CONSTRAINT held"
    ));
    let checked = paged(Rig::pg_batch(&table).source_url(POSTGRES_MODERN_URL));
    checked.run_ok();
    let rows = Warehouse::declared_pairs(&checked.out_dir(), "v", "v", false).len();
    assert_eq!(rows, 5, "a key the server has checked pages over every row");
    run(&drop_table_sql(&table));
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_key_the_server_does_not_hold_stops_the_load_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_key_the_server_does_not_hold_stops_the_load(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_key_the_server_does_not_hold_stops_the_load_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_key_the_server_does_not_hold_stops_the_load(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_key_the_server_does_not_hold_stops_the_load_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_key_the_server_does_not_hold_stops_the_load(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_key_the_server_does_not_hold_stops_the_load_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_key_the_server_does_not_hold_stops_the_load(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_key_the_server_does_not_hold_stops_the_pages_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_key_the_server_does_not_hold_stops_the_pages(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_key_the_server_does_not_hold_stops_the_pages_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_key_the_server_does_not_hold_stops_the_pages(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_key_the_server_does_not_hold_stops_the_pages_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_key_the_server_does_not_hold_stops_the_pages(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_key_the_server_does_not_hold_stops_the_pages_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_key_the_server_does_not_hold_stops_the_pages(SourceType::Oracle)
}

// @generated end
