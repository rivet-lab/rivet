//! `rivet apply` stopped, split and loaded, one cell per engine: units that run `parallel:` crash and are resumed into
//! ClickHouse, a whole `apply` is killed and run again, a sealed plan whose apply died is applied again, and
//! `rivet load --pool` loads several tables. Oracles: DuckDB over the parts the manifests declare, and ClickHouse's
//! own answer.

use crate::common::need::*;
use crate::common::*;
use crate::live_sabotage::MONGO_PORT;
use rivet::config::SourceType;

/// Rows of the large table of a cell.
const ROWS: i64 = 40;
/// Rows of each small table of a cell.
const FEW: i64 = 5;
/// The variable every rig here names its source by.
const SOURCE: &str = "DATABASE_URL";

/// A source of three tables, one export each, the first the largest.
struct Tables {
    rig: Rig,
    names: [String; 3],
    key: String,
    url: String,
    _guards: Vec<Box<dyn std::any::Any>>,
}

impl Tables {
    /// Three tables of `kind`, their export modes as `large` and `mode: full`.
    fn new(kind: SourceType, tag: &str, large: &[&str]) -> Self {
        match LiveSource::of(kind) {
            LiveSource::Sql(engine) => Self::sql(engine, tag, large),
            LiveSource::Mongo => Self::mongo(tag),
        }
    }

    /// Three SQL tables; the first is read chunked by `large`.
    fn sql(engine: SqlEngine, tag: &str, large: &[&str]) -> Self {
        engine.alive();
        let made = [ROWS, FEW, FEW].map(|rows| {
            let (table, guard) = engine.range_table(tag);
            engine.insert(&table, 1..=rows, 60, Some(1));
            (table, guard)
        });
        let names = made.each_ref().map(|(table, _)| table.clone());
        let rig = engine
            .staged(engine.rig(&names[0]), "chunked", large)
            .also_batch_export(&names[1], &names[1], "full")
            .also_export_line("parallel_safe: true")
            .also_batch_export(&names[2], &names[2], "full")
            .also_export_line("parallel_safe: true")
            .source_url_env(SOURCE);
        Self {
            rig,
            names,
            key: if engine.folds_upper() { "ID" } else { "id" }.to_string(),
            url: engine.url().to_string(),
            _guards: made.map(|(_, guard)| guard).into(),
        }
    }

    /// Three MongoDB collections of one database, read whole.
    fn mongo(tag: &str) -> Self {
        let db = unique_name(tag);
        let source = MongoTest::connect(MONGO_PORT, &db);
        let names = ["a", "b", "c"].map(|c| format!("{db}_{c}"));
        for (name, rows) in names.iter().zip([ROWS, FEW, FEW]) {
            source.seed_int_id(name, rows);
        }
        let rig = Rig::mongo_batch(&names[0])
            .export_line("parallel_safe: true")
            .also_batch_export(&names[1], &names[1], "full")
            .also_export_line("parallel_safe: true")
            .also_batch_export(&names[2], &names[2], "full")
            .also_export_line("parallel_safe: true")
            .source_url_env(SOURCE);
        let url = MongoTest::url(MONGO_PORT, &db);
        let guard = MongoDbGuard {
            port: MONGO_PORT,
            db,
        };
        Self {
            rig,
            names,
            key: "_id".to_string(),
            url,
            _guards: vec![Box::new(guard)],
        }
    }

    /// Each export and the rows its table holds.
    fn held(&self) -> impl Iterator<Item = (&String, i64)> {
        self.names.iter().zip([ROWS, FEW, FEW])
    }

    /// `rivet apply` of the whole config with `more` arguments and `envs`.
    fn apply(&self, more: &[&str], envs: &[(&str, &str)]) -> std::process::Output {
        let envs = [&[(SOURCE, self.url.as_str())], envs].concat();
        self.rig.apply_env(&self.rig.config_path(), more, &envs)
    }

    /// [`Tables::apply`], which must exit 0; what it said.
    fn applied(&self, more: &[&str]) -> String {
        exited_0(&format!("apply {more:?}"), &self.apply(more, &[]))
    }

    /// One pooled apply, recorded as sixty seconds for the large table and one for a small one, so the next `--split` divides the large one however slow the stand is.
    fn primed(&self) {
        self.applied(&["--pool", "2"]);
        let db = StateDb::next_to_config(&self.rig.config_path());
        for (name, rows) in self.held() {
            let ms = if rows == ROWS { 60_000 } else { 1_000 };
            let sql =
                format!("UPDATE export_metrics SET duration_ms = {ms} WHERE export_name = $1");
            db.execute(&sql, &[name]);
        }
    }

    /// DuckDB finds every key of every table in the parts the manifests declare, each prefix is marked whole, and no row is there twice, but in a small table an earlier apply delivered already (`primed`).
    fn delivered(&self, after: &str, primed: bool) {
        for (name, rows) in self.held() {
            let dir = self.rig.out_dir_for(name);
            assert!(
                dir.join("_SUCCESS").is_file(),
                "{after}: {name} has no _SUCCESS"
            );
            let mut ids = self.declared(name);
            let rows_there = ids.len();
            ids.dedup();
            let once = primed && rows == FEW || rows_there == ids.len();
            assert_eq!(
                (ids, once),
                ((1..=rows).collect(), true),
                "{after}: (keys, once) of {name}"
            );
        }
    }

    /// Every key of the export `name` in the parts its manifests declare, sorted.
    fn declared(&self, name: &str) -> Vec<i64> {
        let dir = self.rig.out_dir_for(name);
        let pairs = Warehouse::declared_pairs(&dir, &self.key, &self.key, false);
        let mut ids: Vec<i64> = pairs.into_iter().map(|(id, _)| id).collect();
        ids.sort_unstable();
        ids
    }
}

/// What `out` said, once it exited 0.
fn exited_0(what: &str, out: &std::process::Output) -> String {
    let said = said(out);
    assert!(out.status.success(), "{what}:\n{said}");
    said
}

/// Both streams of `out`.
fn said(out: &std::process::Output) -> String {
    [&out.stdout, &out.stderr]
        .map(|s| String::from_utf8_lossy(s).into_owned())
        .concat()
}

/// `(rows, keys)` of `table` in the ClickHouse database `db`; `None` when it is not there.
fn served(db: &str, table: &str, key: &str) -> Option<(i64, i64)> {
    let there = clickhouse_run_sql_json(&format!(
        "SELECT name FROM system.tables WHERE database = '{db}' AND name = '{table}'"
    ));
    if there.is_empty() {
        return None;
    }
    let rows = clickhouse_run_sql_json(&format!(
        "SELECT toInt32(count()) AS n, toInt32(uniqExact(`{key}`)) AS k FROM {db}.`{table}`"
    ));
    let int = |f: &str| rows[0][f].as_i64().expect("an Int32");
    Some((int("n"), int("k")))
}

/// `apply --pool 2 --split` of a table whose units each run `parallel: 2`, range and keyset: a unit fails, a load then serves no part of the table as the whole, and `--resume` and a load bring ClickHouse every row once.
fn a_split_run_with_parallel_units_is_resumed_and_loaded_whole(kind: SourceType) {
    WarehouseKind::ClickHouse.needs_source::<()>(kind);
    for (key, crash) in [
        (
            "chunk_column: id",
            ("RIVET_TEST_ERROR_AT", "chunk_export:1"),
        ),
        (
            "chunk_by_key: id",
            ("RIVET_TEST_ERROR_AT", "keyset_parallel_worker:1"),
        ),
    ] {
        let w = Warehouse::of(WarehouseKind::ClickHouse, "poolsplit").expect("a ClickHouse");
        let lines = [key, "chunk_size: 5", "parallel: 2", "parallel_safe: true"];
        let mut t = Tables::new(kind, "poolsplit", &lines);
        t.rig = w.shape(t.rig, &t.key);
        t.primed();
        assert!(t.rig.empty_fake_gcs_destination() > 0, "a staged run");
        let failed = t.apply(&["--pool", "2", "--split"], &[crash]);
        let text = said(&failed);
        assert!(
            text.contains(&format!("{}#1", t.names[0])),
            "fixture: no split:\n{text}"
        );
        assert!(!failed.status.success(), "{key}: a unit failed:\n{text}");
        let envs = [&[(SOURCE, t.url.as_str())], &w.load_envs()[..]].concat();
        let early = t.rig.load_args_env(&["--pool", "2"], &envs);
        let whole = served(w.database(), &t.names[0], &t.key);
        assert!(
            whole.is_none(),
            "{key}: a load over an unfinished split served {whole:?}:\n{}",
            said(&early)
        );
        t.applied(&["--pool", "2", "--split", "--resume"]);
        let envs = [&[(SOURCE, t.url.as_str())], &w.load_envs()[..]].concat();
        exited_0("load", &t.rig.load_args_env(&["--pool", "2"], &envs));
        for (name, rows) in t.held() {
            assert_eq!(
                served(w.database(), name, &t.key),
                Some((rows, rows)),
                "{key}: (rows, keys) of {name}"
            );
        }
    }
}

/// The whole `rivet apply` of three exports killed by SIGKILL while one is held between its part and its manifest, by waves, in a pool and in a split pool: the same command with `--resume`, and without it, delivers every table once.
fn a_whole_apply_killed_is_finished_by_the_same_command(kind: SourceType) {
    needs_source::<()>(kind);
    let sql = matches!(LiveSource::of(kind), LiveSource::Sql(_));
    let lines = [
        "chunk_by_key: id",
        "chunk_size: 5",
        "chunk_checkpoint: true",
        "parallel_safe: true",
    ];
    let ways: &[&[&str]] = &[&[], &["--pool", "2"], &["--pool", "2", "--split"]];
    for way in &ways[..if sql { 3 } else { 2 }] {
        for resume in [true, false] {
            let primed = way.contains(&"--split");
            let t = Tables::new(kind, "applykill", &lines);
            if primed {
                t.primed();
                std::fs::remove_dir_all(t.rig.out_dir()).expect("empty the large prefix");
            }
            let config = t.rig.config_path();
            let apply = [&["apply", config.to_str().expect("utf-8")], *way].concat();
            t.rig
                .killed_at_env(&apply, "after_file_write", &[(SOURCE, &t.url)]);
            let left = t
                .names
                .iter()
                .filter(|n| t.rig.out_dir_for(n).join("_SUCCESS").exists());
            assert!(left.count() < 3, "fixture: the apply had finished");
            let more = [*way, if resume { &["--resume"] } else { &[] }].concat();
            let text = t.applied(&more);
            assert_eq!(
                text.contains(&format!("{}#1", t.names[0])),
                primed,
                "{text}"
            );
            t.delivered(&format!("apply {more:?} after the kill"), primed);
        }
    }
}

/// `rivet apply <plan>` that died after its first part, then the same plan applied again: every row is delivered once, and a third apply answers with the run that applied it and writes nothing.
fn a_plan_whose_apply_died_is_applied_again(kind: SourceType) {
    needs_source::<()>(kind);
    let t = Tables::new(kind, "planagain", &["chunk_by_key: id", "chunk_size: 5"]);
    let dir = tempfile::tempdir().expect("a plan directory");
    let plan = dir.path().join("plan.json");
    let env = [(SOURCE, t.url.as_str())];
    let export = t.names[0].as_str();
    exited_0("plan", &t.rig.plan_json_env(&plan, &[], &env));
    let armed = [env[0], ("RIVET_TEST_PANIC_AT", "after_file_write")];
    let died = t.rig.apply_env(&plan, &[], &armed);
    assert_eq!(died.status.code(), Some(101), "fixture: {}", said(&died));
    let out = t.rig.out_dir_for(export);
    assert!(
        !out.join("_SUCCESS").exists(),
        "a dead apply is not a success"
    );
    exited_0("the plan again", &t.rig.apply_env(&plan, &[], &env));
    let source: Vec<i64> = (1..=ROWS).collect();
    assert_eq!(t.declared(export), source, "keys after the second apply");
    let third = exited_0("the plan a third time", &t.rig.apply_env(&plan, &[], &env));
    assert!(third.contains("was already applied by run"), "{third}");
    assert_eq!(t.declared(export), source, "keys after the third apply");
}

/// `rivet load --pool 3` of three tables into ClickHouse, one of them missing a staged part: that one fails and is not served, the other two hold their source, and after a new export the same command serves all three.
fn a_pooled_load_of_several_tables_serves_each_or_fails_it_alone(kind: SourceType) {
    WarehouseKind::ClickHouse.needs_source::<()>(kind);
    let w = Warehouse::of(WarehouseKind::ClickHouse, "poolload").expect("a ClickHouse");
    let mut t = Tables::new(kind, "poolload", &["chunk_by_key: id", "chunk_size: 5"]);
    t.rig = w.shape(t.rig, &t.key);
    let env = [(SOURCE, t.url.as_str())];
    let run = || exited_0("run", &t.rig.run_args_env(&[], &env));
    let envs = [&env[..], &w.load_envs()].concat();
    let load = || t.rig.load_args_env(&["--pool", "3"], &envs);
    run();
    let staged = t.rig.fake_gcs_destination_names();
    let gone = staged
        .iter()
        .find(|n| n.ends_with(".parquet") && n.contains(t.names[0].as_str()))
        .expect("a staged part of the first export");
    let (bucket, _) = t.rig.fake_gcs_destination();
    assert_eq!(fake_gcs_delete_prefix(bucket, gone), 1);
    let failed = load();
    let text = said(&failed);
    let which = t
        .names
        .each_ref()
        .map(|n| text.contains(&format!("LOAD FAILED [{n}]")));
    assert_eq!(
        (failed.status.success(), which),
        (false, [true, false, false]),
        "{text}"
    );
    let of = |name: &str| served(w.database(), name, &t.key);
    assert!(
        of(&t.names[0]).is_none_or(|n| n == (0, 0)),
        "the failed table serves {:?}",
        of(&t.names[0])
    );
    for name in &t.names[1..] {
        assert_eq!(of(name), Some((FEW, FEW)), "beside the failure: {name}");
    }
    run();
    exited_0("load", &load());
    for (name, rows) in t.held() {
        assert_eq!(of(name), Some((rows, rows)), "(rows, keys) of {name}");
    }
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_split_run_with_parallel_units_is_resumed_and_loaded_whole_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_split_run_with_parallel_units_is_resumed_and_loaded_whole(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_split_run_with_parallel_units_is_resumed_and_loaded_whole_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_split_run_with_parallel_units_is_resumed_and_loaded_whole(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_split_run_with_parallel_units_is_resumed_and_loaded_whole_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_split_run_with_parallel_units_is_resumed_and_loaded_whole(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_split_run_with_parallel_units_is_resumed_and_loaded_whole_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_split_run_with_parallel_units_is_resumed_and_loaded_whole(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_whole_apply_killed_is_finished_by_the_same_command_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_whole_apply_killed_is_finished_by_the_same_command(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_whole_apply_killed_is_finished_by_the_same_command_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_whole_apply_killed_is_finished_by_the_same_command(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_whole_apply_killed_is_finished_by_the_same_command_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_whole_apply_killed_is_finished_by_the_same_command(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_whole_apply_killed_is_finished_by_the_same_command_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_whole_apply_killed_is_finished_by_the_same_command(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_whole_apply_killed_is_finished_by_the_same_command_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_whole_apply_killed_is_finished_by_the_same_command(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_plan_whose_apply_died_is_applied_again_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_plan_whose_apply_died_is_applied_again(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_plan_whose_apply_died_is_applied_again_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_plan_whose_apply_died_is_applied_again(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_plan_whose_apply_died_is_applied_again_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_plan_whose_apply_died_is_applied_again(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_plan_whose_apply_died_is_applied_again_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_plan_whose_apply_died_is_applied_again(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_plan_whose_apply_died_is_applied_again_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_plan_whose_apply_died_is_applied_again(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_pooled_load_of_several_tables_serves_each_or_fails_it_alone_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_pooled_load_of_several_tables_serves_each_or_fails_it_alone(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_pooled_load_of_several_tables_serves_each_or_fails_it_alone_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_pooled_load_of_several_tables_serves_each_or_fails_it_alone(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_pooled_load_of_several_tables_serves_each_or_fails_it_alone_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_pooled_load_of_several_tables_serves_each_or_fails_it_alone(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_pooled_load_of_several_tables_serves_each_or_fails_it_alone_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_pooled_load_of_several_tables_serves_each_or_fails_it_alone(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_pooled_load_of_several_tables_serves_each_or_fails_it_alone_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_pooled_load_of_several_tables_serves_each_or_fails_it_alone(SourceType::Mongo)
}

// @generated end
