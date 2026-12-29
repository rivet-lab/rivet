//! The refusals of `rivet init`, walked: refused twice writing nothing, one plausible wrong step still refused, and each printed remedy leads to a scaffold that delivers the source.

use crate::common::need::{Postgres, needs, needs_source};
use crate::common::*;
use crate::live_sabotage::MONGO_PORT;
use rivet::config::SourceType;

/// `rig` started in its own directory, so the paths `init` writes and a scaffold names resolve beside its config.
pub(crate) fn at_home(rig: Rig) -> Rig {
    let config = rig.config_path();
    rig.in_dir(config.parent().expect("a config has a directory"))
}

/// The remedy `sentence`: what `apply` does, then the scaffold `file` run as init's next steps say.
pub(crate) fn scaffolded<'a>(
    sentence: &str,
    file: &'a str,
    apply: impl FnOnce(&mut Rig) + 'a,
) -> Remedy<'a> {
    Remedy::new(sentence, Then::DeliversTheSource, apply).rerun_as(&["run", "--config", file])
}

/// Run `rivet <argv>` of `rig`, which must exit 0.
pub(crate) fn init_ok(rig: &Rig, argv: &[&str]) {
    let out = rig.cli(argv);
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "rivet {argv:?}: {said}");
}

/// `init -o` over a config: refused with the config left byte for byte; a new path and the old config moved aside each give a scaffold that delivers.
#[test]
#[ignore = "live: requires docker compose stand"]
fn init_over_an_existing_config_is_refused_and_walked_out() {
    const EXISTS: Refused<'_> = Refused::by_code("RIVET_INIT_CONFIG_EXISTS", 5);
    let _stand = needs::<Postgres>();
    let engine = SqlEngine::Pg;
    let (table, _guard) = engine.table("init_twice");
    engine.insert(&table, 1..=20, 5, None);
    let url = engine.url();
    let init = |file: &'static str| ["init", "--source", url, "--table", &table, "-o", file];
    let mut rig = at_home(engine.rig(&table));
    let taken = rig.config_path().with_file_name("a.yaml");
    init_ok(&rig, &init("a.yaml"));
    let written = std::fs::read(&taken).expect("the first scaffold");
    rig.refuses_twice_and_walks_out(
        &init("a.yaml"),
        &[("DATABASE_URL", url)],
        EXISTS,
        vec![
            Remedy::wrong("empties the config", Then::Refuses(EXISTS), |_| {
                assert_eq!(std::fs::read(&taken).unwrap(), written, "left as it was");
                std::fs::write(&taken, "").expect("empty the config");
            }),
            scaffolded("write elsewhere with `-o <new-path>`", "b.yaml", |r| {
                init_ok(r, &init("b.yaml"));
            }),
            scaffolded("Move it aside", "a.yaml", |r| {
                std::fs::rename(&taken, taken.with_extension("old")).expect("move it aside");
                init_ok(r, &init("a.yaml"));
            }),
        ],
    );
}

/// `init` whose every table has a name the `table:` gate refuses, on the source `kind`: a SQL engine's CDC scaffold gives way to a batch mode, a MongoDB collection has to be renamed.
fn an_init_of_nothing_exportable_is_refused_and_walked_out(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => only_ungated_table(engine),
        LiveSource::Mongo => only_ungated_collection(),
    }
}

const NOTHING: Refused<'_> = Refused::by_code("RIVET_INIT_NOTHING_EXPORTABLE", 5);

/// The table is found by `--include` alone, so the refusal is about its name and nothing else on the stand; on SQL Server it lives in a database of the cell's own, where no other cell's DDL deadlocks the scan.
fn only_ungated_table(engine: SqlEngine) {
    engine.alive();
    if let SqlEngine::Mssql = engine {
        let db = engine.scratch_database("init_gate");
        let table = unique_name("init_gate");
        let hyphenated = format!("{table}-x");
        db.table_with(&format!("[{hyphenated}]"), 1..=20);
        ungated_table_is_refused(engine, &db.url(), &table, &hyphenated);
        return;
    }
    let (table, _guard) = engine.table("init_gate");
    engine.insert(&table, 1..=20, 5, None);
    let hyphenated = format!("{table}-x");
    engine.rename(&table, &hyphenated);
    let _back = Renamed(engine, &hyphenated, &table);
    ungated_table_is_refused(engine, engine.url(), &table, &hyphenated);
}

/// `init` over the database at `url`, whose table `hyphenated` alone is included, is refused twice and walked out.
fn ungated_table_is_refused(engine: SqlEngine, url: &str, table: &str, hyphenated: &str) {
    let schema = engine.own_schema();
    let init = |file: &'static str, mode: &'static str| {
        let find = ["--schema", schema, "--include", hyphenated];
        let mut argv = vec!["init", "--source", url, "--mode", mode, "-o", file];
        argv.extend(find);
        argv
    };
    at_home(engine.rig(table).source_url(url)).refuses_twice_and_walks_out(
        &init("a.yaml", "cdc"),
        &[("DATABASE_URL", url)],
        NOTHING,
        vec![
            Remedy::wrong("another `-o` name", Then::Refuses(NOTHING), |_| {})
                .rerun_as(&init("b.yaml", "cdc")),
            Remedy::new(
                "export it with `query:` in a batch mode",
                Then::DeliversTheSource,
                move |r| {
                    let place = r.config_path().with_file_name("a.yaml");
                    assert!(!place.exists(), "a refused init wrote a config");
                    init_ok(r, &init("a.yaml", "full"));
                },
            )
            .rerun_as(&["run", "--config", "a.yaml"]),
        ],
    );
}

/// A table renamed for a cell, given its own name back when the cell ends so its guard finds it.
struct Renamed<'a>(SqlEngine, &'a str, &'a str);

impl Drop for Renamed<'_> {
    fn drop(&mut self) {
        self.0.rename(self.1, self.2);
    }
}

/// A database whose one collection has a hyphen in its name.
fn only_ungated_collection() {
    needs_source::<()>(SourceType::Mongo);
    let db = unique_name("init_gate");
    let _guard = MongoDbGuard {
        port: MONGO_PORT,
        db: db.clone(),
    };
    let m = MongoTest::connect(MONGO_PORT, &db);
    m.seed_int_id("my-coll", 20);
    let url = MongoTest::url(MONGO_PORT, &db);
    let init = ["init", "--source", &url, "-o", "a.yaml"];
    let full = ["init", "--source", &url, "--mode", "full", "-o", "a.yaml"];
    let rig = Rig::mongo_batch("my_coll").source_url(&url);
    at_home(rig).refuses_twice_and_walks_out(
        &init,
        &[("DATABASE_URL", &url)],
        NOTHING,
        vec![
            Remedy::wrong("a batch mode", Then::Refuses(NOTHING), |_| {}).rerun_as(&full),
            Remedy::new("rename the collection", Then::DeliversTheSource, |r| {
                let to = mongodb::bson::doc! {
                    "renameCollection": format!("{db}.my-coll"), "to": format!("{db}.my_coll"),
                };
                m.run_command_on("admin", to)
                    .expect("rename the collection");
                init_ok(r, &init);
            })
            .rerun_as(&["run", "--config", "a.yaml"]),
        ],
    );
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_init_of_nothing_exportable_is_refused_and_walked_out_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_init_of_nothing_exportable_is_refused_and_walked_out(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_init_of_nothing_exportable_is_refused_and_walked_out_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_init_of_nothing_exportable_is_refused_and_walked_out(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_init_of_nothing_exportable_is_refused_and_walked_out_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_init_of_nothing_exportable_is_refused_and_walked_out(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_init_of_nothing_exportable_is_refused_and_walked_out_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_init_of_nothing_exportable_is_refused_and_walked_out(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_init_of_nothing_exportable_is_refused_and_walked_out_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    an_init_of_nothing_exportable_is_refused_and_walked_out(SourceType::Mongo)
}

// @generated end
