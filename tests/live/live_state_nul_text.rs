//! Live cells: a cursor and a keyset key that hold a NUL are kept in either state backend, and the next run goes on after them.

use crate::common::need::{PostgresState, needs_source};
use crate::common::*;
use crate::live_sabotage::MONGO_PORT;
use crate::property_no_debris_after_stop::Src;
use rivet::config::SourceType;

/// The type of a text key that keeps and tells apart every character.
fn key_type(engine: SqlEngine) -> &'static str {
    match engine {
        SqlEngine::Pg => "VARCHAR(60) COLLATE \"C\"",
        SqlEngine::Mysql => "VARCHAR(60) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin",
        SqlEngine::Mssql => "NVARCHAR(60) COLLATE Latin1_General_BIN2",
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => "VARCHAR2(60)",
    }
}

/// The key `head`, what the engine can hold of a NUL, and `tail`; PostgreSQL holds none, so its keys look like the state's own escape.
fn nul_key(engine: SqlEngine, head: &str, tail: &str) -> String {
    match engine {
        SqlEngine::Pg => format!(r"'rivet:escaped:{head}\0{tail}'"),
        SqlEngine::Mysql => format!("CONCAT('{head}', CHAR(0), '{tail}')"),
        SqlEngine::Mssql => format!("N'{head}' + NCHAR(0) + N'{tail}'"),
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => format!("'{head}' || CHR(0) || '{tail}'"),
    }
}

/// What the exports of a text key keep in the state: a cursor, a keyset resume key, the bounds of parallel ranges.
const SHAPES: [&[&str]; 3] = [
    &["mode: incremental", "cursor_column: k"],
    &[
        "mode: chunked",
        "chunk_by_key: k",
        "chunk_size: 2",
        "chunk_checkpoint: true",
        "keyset_incremental: true",
    ],
    &[
        "mode: chunked",
        "chunk_by_key: k",
        "chunk_size: 2",
        "chunk_checkpoint: true",
        "keyset_incremental: true",
        "parallel: 2",
    ],
];

/// Two runs of `rig` on `state` with `more` between them deliver `first` and then `all` rows, and a third adds none, nor does one on a PostgreSQL copy of a SQLite state.
fn goes_on_after_a_nul(rig: Rig, state: String, more: impl FnOnce(), first: i64, all: i64) {
    let on_sqlite = state.is_empty();
    let rig = rig.on_state(state);
    let delivered = || dir_manifest_copy_total_rows(&rig.out_dir());
    rig.run_ok();
    assert_eq!(delivered(), first, "the first run");
    more();
    rig.run_ok();
    assert_eq!(delivered(), all, "the run after the key with a NUL");
    rig.run_ok();
    assert_eq!(delivered(), all, "a run with nothing new");
    if on_sqlite {
        let copy = ScratchStateSchema::new("nul_copy");
        let url = copy.url();
        let copied = rig.cli_env(&["state", "copy", "--to", &url], &[]);
        let said = String::from_utf8_lossy(&copied.stderr).into_owned();
        assert!(copied.status.success(), "state copy:\n{said}");
        let rig = rig.on_state(url);
        rig.run_ok();
        assert_eq!(
            dir_manifest_copy_total_rows(&rig.out_dir()),
            all,
            "a run on the copied state"
        );
    }
}

/// An export whose last key holds a NUL goes on after it, with the state in SQLite and in PostgreSQL. Fix cell of #2120.
fn a_key_with_a_nul_is_kept_in_the_state(kind: SourceType) {
    needs_source::<PostgresState>(kind);
    let states = || {
        let schema = ScratchStateSchema::new("nul_text");
        [(String::new(), None), (schema.url(), Some(schema))]
    };
    let engine = match Src::of(kind) {
        Src::Sql(engine) => engine,
        Src::Mongo => {
            for (url, _schema) in states() {
                let db = unique_name("nul_text");
                let _guard = MongoDbGuard {
                    port: MONGO_PORT,
                    db: db.clone(),
                };
                let mongo = MongoTest::connect(MONGO_PORT, &db);
                let add = |ids: &[&str]| {
                    let docs = ids
                        .iter()
                        .map(|id| mongodb::bson::doc! { "_id": *id, "v": 1 });
                    mongo.insert_many("t", docs.collect());
                };
                add(&["a", "b", "k\0c"]);
                let rig = Rig::mongo_batch("t")
                    .source_url(&MongoTest::url(MONGO_PORT, &db))
                    .mongo("page_size: 2, resume: true");
                goes_on_after_a_nul(rig, url, || add(&["k\0d", "z\0"]), 3, 5);
            }
            return;
        }
    };
    let key = |head: &str, tail: &str| nul_key(engine, head, tail);
    for shape in SHAPES {
        for (url, _schema) in states() {
            let k = engine.col("k");
            let columns = format!("{k} {} PRIMARY KEY, id INTEGER NOT NULL", key_type(engine));
            let (table, _guard) = engine.create("nul_text", &columns);
            let add = |id: i64, key: String| {
                engine.exec(&format!(
                    "INSERT INTO {table} ({k}, id) VALUES ({key}, {id})"
                ));
            };
            add(1, "'a'".into());
            add(2, "'b'".into());
            add(3, key("k", "c"));
            let rig = shape.iter().fold(engine.rig(&table), |rig, line| {
                match line.strip_prefix("mode: ") {
                    Some(mode) => rig.mode(mode),
                    None => rig.export_line(line),
                }
            });
            let more = || {
                add(4, key("k", "d"));
                add(5, key("z", ""));
            };
            goes_on_after_a_nul(rig, url, more, 3, 5);
        }
    }
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_key_with_a_nul_is_kept_in_the_state_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_key_with_a_nul_is_kept_in_the_state(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_key_with_a_nul_is_kept_in_the_state_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_key_with_a_nul_is_kept_in_the_state(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_key_with_a_nul_is_kept_in_the_state_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_key_with_a_nul_is_kept_in_the_state(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_key_with_a_nul_is_kept_in_the_state_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_key_with_a_nul_is_kept_in_the_state(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_key_with_a_nul_is_kept_in_the_state_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_key_with_a_nul_is_kept_in_the_state(SourceType::Mongo)
}

// @generated end
