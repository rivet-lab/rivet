//! The refusals of `rivet load` into ClickHouse, walked: refused twice with the warehouse as it was, one plausible wrong step still refused, and the printed remedy delivers the source, for the next round too.

use crate::common::need::{ClickHouse, DuckDb, FakeGcs, Postgres, needs};
use crate::common::*;
use crate::live_load_missing_part::{Pipeline, into_a_new_prefix};
use crate::live_load_missing_table::{Served, key_of, run_beside};
use crate::live_sabotage::stopped_mid_run;
use rivet::config::SourceType;
use std::rc::Rc;

/// What an operator did, and doing it.
type Step<'a> = (&'static str, Box<dyn FnOnce(&mut Rig) + 'a>);

/// A batch export of PostgreSQL in the mode of `pipeline`, loaded into a ClickHouse database of its own.
fn served(pipeline: Pipeline) -> Served {
    let _stand = needs::<(ClickHouse, FakeGcs, Postgres)>();
    Served::batch_export::<()>(SourceType::Postgres, |e, rig| pipeline.stage(e, rig))
        .expect("the stand has a ClickHouse")
}

/// Every object of the database `db`: its name, engine, identity and rows.
fn objects(db: &str) -> Vec<serde_json::Value> {
    clickhouse_run_sql_json(&format!(
        "SELECT name, engine, toString(uuid) AS id, total_rows FROM system.tables \
         WHERE database = '{db}' ORDER BY name"
    ))
}

/// The load of `s` refuses as `want` twice, again after the wrong step `wrong`, all with the warehouse as it was, and takes the rows once `sentence` is applied by `apply`.
fn walked_out(
    s: &mut Served,
    want: Refused<'_>,
    wrong: Step<'_>,
    sentence: &str,
    apply: impl FnOnce(&mut Rig),
) {
    let (db, envs) = (s.w.database().to_string(), s.w.load_envs());
    let before = objects(&db);
    let untouched = |when: &str| assert_eq!(objects(&db), before, "{when} writes nothing");
    s.export_rig_mut().refuses_twice_and_walks_out(
        &["load"],
        &envs,
        want,
        vec![
            Remedy::wrong(wrong.0, Then::Refuses(want), |r| {
                untouched("two refused loads");
                (wrong.1)(r);
            }),
            Remedy::new(sentence, Then::DeliversTheSource, |r| {
                untouched("a load after the wrong step");
                apply(r);
            })
            .in_place(),
        ],
    );
}

/// The warehouse serves the source, and again once one more round is exported and loaded.
fn delivers_this_round_and_the_next(s: &mut Served) {
    let db = s.w.database().to_string();
    assert_eq!(s.served_by(&db), s.source_keys(), "the remedy's load");
    s.export_a_round();
    s.w.load(s.export_rig());
    assert_eq!(s.served_by(&db), s.source_keys(), "the round after it");
}

/// The step that runs the export of `s` again.
fn runs_again<'a>(s: &Served) -> Step<'a> {
    let files = Rc::clone(&s.files);
    (
        "runs the export again",
        Box::new(move |r| run_beside(&files, r, false)),
    )
}

/// A way past a table rivet did not load.
#[derive(Clone, Copy, Debug)]
enum Way {
    Drop,
    Rename,
    AnotherTable,
}

/// Someone's table under the name an export lands in is refused with its row kept; dropped, renamed or left alone for another database, the load delivers the source.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_load_over_someones_table_is_refused_and_walked_out() {
    const FOREIGN: Refused<'_> = Refused::by_code("RIVET_LOAD_TARGET_NOT_RIVETS", 5);
    for way in [Way::Drop, Way::Rename, Way::AnotherTable] {
        let mut s = served(Pipeline::Full);
        let home = s.w.database().to_string();
        let theirs = format!("{home}.{}", s.landed());
        clickhouse_create_table(
            &theirs,
            "ENGINE = MergeTree ORDER BY note AS SELECT 'theirs' AS note",
        );
        s.export_a_round();
        let again = runs_again(&s);
        let kept = |name: &str| {
            let rows = clickhouse_run_sql_json(&format!("SELECT note FROM {name}"));
            assert_eq!(rows, [serde_json::json!({"note": "theirs"})], "{name}");
        };
        let other = Warehouse::of(WarehouseKind::ClickHouse, "gonetab").expect("a ClickHouse");
        let line = other.clickhouse_load_line(CLICKHOUSE_HTTP_URL.get(), s.key_column());
        walked_out(
            &mut s,
            FOREIGN,
            again,
            match way {
                Way::Drop | Way::Rename => "Drop or rename it",
                Way::AnotherTable => "or load into another table",
            },
            |r| {
                kept(&theirs);
                match way {
                    Way::Drop => clickhouse_drop(&theirs),
                    Way::Rename => {
                        clickhouse_run_sql_json(&format!("RENAME TABLE {theirs} TO {home}.aside"));
                    }
                    Way::AnotherTable => {
                        r.replace_top_line("load:", &line);
                    }
                }
            },
        );
        let _home = match way {
            Way::AnotherTable => std::mem::replace(&mut s.w, other),
            Way::Drop | Way::Rename => other,
        };
        delivers_this_round_and_the_next(&mut s);
        match way {
            Way::Drop => {}
            Way::Rename => kept(&format!("{home}.aside")),
            Way::AnotherTable => kept(&theirs),
        }
    }
}

/// A whole-table load over the view and change log of an incremental one is refused; with both dropped it delivers the source.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_load_over_a_change_log_is_refused_and_walked_out() {
    let mut s = served(Pipeline::Incremental);
    s.two_rounds_loaded();
    s.export_rig_mut().set_export_lines(&["max_file_size: 4KB"]);
    s.export_rig_mut().rebuilt(|r| r.mode("full"));
    s.export_a_round();
    let view = format!("{}.{}", s.w.database(), s.landed());
    let again = runs_again(&s);
    walked_out(
        &mut s,
        Refused::by_code("RIVET_LOAD_TARGET_OBJECT_CONFLICT", 5),
        again,
        &format!("drop the view and `{view}__changes`"),
        |_| clickhouse_drop(&format!("{view}, {view}__changes")),
    );
    delivers_this_round_and_the_next(&mut s);
}

/// A source column added between an incremental export's whole-table load and its first delta: the table is not turned into a change log until it has the column too.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_change_log_over_a_table_without_a_new_column_is_refused_and_walked_out() {
    let mut s = served(Pipeline::Incremental);
    s.export_a_round();
    s.w.load(s.export_rig());
    SqlEngine::Pg.exec(&format!("ALTER TABLE {} ADD COLUMN extra BIGINT", s.table));
    s.export_a_round();
    let table = format!("{}.{}", s.w.database(), s.landed());
    let again = runs_again(&s);
    walked_out(
        &mut s,
        Refused::by_code("RIVET_LOAD_ADOPTION_COLUMN_MISMATCH", 5),
        again,
        "column(s) to the table (ALTER TABLE … ADD COLUMN",
        |_| {
            clickhouse_run_sql_json(&format!(
                "ALTER TABLE {table} ADD COLUMN extra Nullable(Int64)"
            ));
        },
    );
    delivers_this_round_and_the_next(&mut s);
}

/// A run whose part is gone is refused; the export read again from the start under a new prefix delivers the source.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_load_of_a_run_without_its_part_is_refused_and_walked_out() {
    let mut s = served(Pipeline::Incremental);
    s.two_rounds_loaded();
    s.export_a_round();
    let (bucket, _) = s.export_rig().fake_gcs_destination();
    let staged = s.export_rig().fake_gcs_destination_names();
    let part = staged.iter().find(|n| n.ends_with(".parquet"));
    let part = part.expect("the round staged a part");
    assert_eq!(fake_gcs_delete_prefix(bucket, part), 1, "{part}");
    let files = Rc::clone(&s.files);
    let again = runs_again(&s);
    walked_out(
        &mut s,
        Refused::by_code("RIVET_LOAD_RUN_NOT_LOADABLE", 5),
        again,
        "so set a new `destination.prefix`",
        |r| {
            into_a_new_prefix(r);
            let reset = r.cli(&["state", "reset", "--export", r.export_name()]);
            assert!(reset.status.success(), "state reset: {reset:?}");
            files.borrow_mut().clear();
            run_beside(&files, r, false);
        },
    );
    delivers_this_round_and_the_next(&mut s);
}

/// Another export staged inside this one's prefix is refused; under a prefix of its own this export's next run loads.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_load_of_a_prefix_two_exports_share_is_refused_and_walked_out() {
    let mut s = served(Pipeline::Full);
    let mut inside = served(Pipeline::Full);
    s.export_a_round();
    let (bucket, prefix) = s.export_rig().fake_gcs_destination();
    let (bucket, prefix) = (bucket.to_string(), prefix.trim_end_matches('/').to_string());
    inside
        .export_rig_mut()
        .rebuilt(|r| r.dest_gcs(&bucket, &prefix, FAKE_GCS_ENDPOINT));
    inside.export_a_round();
    let files = Rc::clone(&s.files);
    let again = runs_again(&s);
    walked_out(
        &mut s,
        Refused::by_code("RIVET_LOAD_SOURCES_SHARED", 5),
        again,
        "Give each export a DISTINCT destination prefix",
        |r| {
            into_a_new_prefix(r);
            files.borrow_mut().clear();
            run_beside(&files, r, false);
        },
    );
    delivers_this_round_and_the_next(&mut s);
}

/// An oversized object under the name of a manifest is refused unread; with it removed the load delivers the source.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_load_beside_an_oversized_manifest_is_refused_and_walked_out() {
    let mut s = served(Pipeline::Full);
    s.export_a_round();
    let (bucket, prefix) = s.export_rig().fake_gcs_destination();
    let (bucket, planted) = (bucket.to_string(), format!("{prefix}stray/manifest.json"));
    let over = usize::try_from(rivet::manifest::MANIFEST_MAX_BYTES).expect("a size") + 1;
    fake_gcs_put(&bucket, &planted, &vec![b' '; over]);
    let again = runs_again(&s);
    walked_out(
        &mut s,
        Refused::by_code("RIVET_LOAD_STAGING_OBJECT_UNSAFE", 5),
        again,
        &planted,
        |_| assert_eq!(fake_gcs_delete_prefix(&bucket, &planted), 1, "{planted}"),
    );
    delivers_this_round_and_the_next(&mut s);
}

/// An export no run recorded the column types of, its state database lost, is refused; run again, it loads.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_load_without_recorded_types_is_refused_and_walked_out() {
    let mut s = served(Pipeline::Full);
    s.export_a_round();
    let cfg = s.export_rig().config_path();
    let state = cfg.with_file_name(".rivet_state.db");
    std::fs::remove_file(&state).expect("the state database");
    let files = Rc::clone(&s.files);
    walked_out(
        &mut s,
        Refused::by_code("RIVET_LOAD_SPEC_MISSING", 5),
        (
            "checks the export",
            Box::new(|r| assert!(r.cli(&["check"]).status.success(), "check")),
        ),
        "Run it for this export first",
        |r| run_beside(&files, r, false),
    );
    delivers_this_round_and_the_next(&mut s);
}

/// A NULL list ClickHouse cannot hold is refused with no table made; each printed way to spell the column delivers both rows.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_load_of_a_null_list_is_refused_and_walked_out() {
    let _stand = needs::<(ClickHouse, FakeGcs, Postgres)>();
    for (spelled, lists) in [
        ("COALESCE(a, '{}') AS a", ["[1,2]", "[]"].map(Some)),
        ("a::text AS a", [Some("{1,2}"), None]),
    ] {
        let w = Warehouse::of(WarehouseKind::ClickHouse, "nulllist").expect("a ClickHouse");
        let (table, _guard) = SqlEngine::Pg.create("nulllist", "id BIGINT PRIMARY KEY, a INT[]");
        SqlEngine::Pg.insert_rows(&table, "id, a", 1..=2, |i| match i {
            1 => "(1, '{1,2}')".to_string(),
            _ => format!("({i}, NULL)"),
        });
        let mut rig = w.shape(SqlEngine::Pg.rig(&table).mode("full"), "id");
        rig.run_ok();
        let (bucket, prefix) = rig.fake_gcs_destination();
        assert_eq!(
            fake_gcs_parquet_total_rows(bucket, &prefix),
            2,
            "staged rows"
        );
        let want = Refused::by_code("RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE", 5);
        rig.refuses_twice_and_walks_out(
            &["load"],
            &w.load_envs(),
            want,
            vec![
                Remedy::wrong("resets the export's state", Then::Refuses(want), |r| {
                    let reset = r.cli(&["state", "reset", "--export", r.export_name()]);
                    assert!(reset.status.success(), "state reset: {reset:?}");
                }),
                Remedy::new(spelled, Then::DeliversTheSource, |r| {
                    assert_eq!(objects(w.database()), [""; 0], "no table is made");
                    r.rebuilt(|r| r.query(&format!("SELECT id, {spelled} FROM {table}")));
                    r.run_ok();
                })
                .in_place(),
            ],
        );
        let source = [
            (1, lists[0].map(String::from)),
            (2, lists[1].map(String::from)),
        ];
        assert_eq!(w.texts(&table, "id", "toString(a)"), source, "{spelled}");
    }
}

/// A split run over the prefix of a plain one is refused; staged by one split run alone, under a new prefix or the cleared one, the load delivers the source.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_load_of_two_split_generations_is_refused_and_walked_out() {
    const MIXED: Refused<'_> = Refused::by_code("RIVET_LOAD_SPLIT_GENERATIONS_MIXED", 5);
    let _stand = needs::<(ClickHouse, FakeGcs, Postgres)>();
    let ids = 1..=2000;
    for (sentence, fresh) in [
        ("Load into a FRESH destination prefix", true),
        ("clear the stale generation", false),
    ] {
        let w = Warehouse::of(WarehouseKind::ClickHouse, "splitgen").expect("a ClickHouse");
        let (table, _guard) = SqlEngine::Pg.range_table("splitgen");
        SqlEngine::Pg.insert(&table, ids.clone(), 10, Some(1));
        let small = unique_name("splitgen_small");
        let rig = SqlEngine::Pg
            .rig(&table)
            .mode("chunked")
            .export_line("chunk_by_key: id")
            .export_line("chunk_size: 100")
            .export_line("parallel_safe: true")
            .export_line("tuning: { batch_size: 10, throttle_ms: 15 }")
            .also_export(&small, &format!("SELECT id FROM {table} WHERE id <= 10"))
            .also_export_line("parallel_safe: true");
        let mut rig = w.shape(rig, "id");
        let pool = |rig: &Rig, extra: &[&str]| {
            let argv = [&["--pool", "2"], extra].concat();
            let out = rig.apply_env(&rig.config_path(), &argv, &[]);
            assert!(out.status.success(), "apply {argv:?}: {out:?}");
        };
        pool(&rig, &[]);
        pool(&rig, &["--split"]);
        rig.refuses_twice_and_walks_out(
            &["load"],
            &w.load_envs(),
            MIXED,
            vec![
                Remedy::wrong("runs the export again", Then::Refuses(MIXED), |r| {
                    r.run_ok()
                }),
                Remedy::new(sentence, Then::DeliversTheSource, |r| {
                    match fresh {
                        true => into_a_new_prefix(r),
                        false => assert!(r.empty_fake_gcs_destination() > 0, "a staged run"),
                    }
                    pool(r, &["--split"]);
                })
                .in_place(),
            ],
        );
        let source: Vec<(i64, i64)> = ids.clone().map(|i| (i, i * 10)).collect();
        let held = w.pairs(&rig, &table, "id", "ext_id", false, false);
        assert_eq!(held, source, "{sentence}: every source row once");
    }
}

/// A keyset export of `table` in pages of a hundred and a small one beside it, both free to run in a pool.
fn splittable(e: SqlEngine, w: &Warehouse, table: &str, small: &str) -> Rig {
    let lines = ["chunk_by_key: id", "chunk_size: 100", "parallel_safe: true"];
    let rig = e
        .staged(e.rig(table), "chunked", &lines)
        .also_export(small, &format!("SELECT id FROM {table} WHERE id <= 10"))
        .also_export_line("parallel_safe: true");
    w.shape(rig, key_of(e))
}

/// The state of `rig`, its export recorded as sixty times the small one, so that a pool splits it.
fn outlasting(rig: &Rig, small: &str) -> StateDb {
    let db = StateDb::next_to_config(&rig.config_path());
    for (name, ms) in [(rig.export_name(), 60_000), (small, 1_000)] {
        let sql = format!("UPDATE export_metrics SET duration_ms = {ms} WHERE export_name = $1");
        assert!(db.execute(&sql, &[name]) > 0, "fixture: no run of {name}");
    }
    db
}

/// `apply --pool 2 --split` of `rig`, its export recorded as sixty times the small one, which must split it and end well.
fn split_in_two(rig: &Rig, small: &str) {
    let config = rig.config_path();
    outlasting(rig, small);
    let out = rig.apply_env(&config, &["--pool", "2", "--split"], &[]);
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "the split run:\n{said}");
    let unit = format!("{}#1", rig.export_name());
    assert!(said.contains(&unit), "fixture: no split:\n{said}");
}

/// A load types its table from the columns the split run delivered: of an export that never ended a whole run, and of one whose source gained a column since its last whole run. Fix cell of #2194.
fn a_split_export_loads_the_columns_it_delivered(kind: SourceType) {
    let LiveSource::Sql(e) = LiveSource::of(kind) else {
        unreachable!("the capability seam refuses chunked mode on {kind:?}")
    };
    let mut wrong = Vec::new();
    for warehouse in [WarehouseKind::ClickHouse, WarehouseKind::Iceberg] {
        warehouse.needs_source::<(FakeGcs, DuckDb)>(kind);
        for ran_whole in [false, true] {
            let w = Warehouse::of(warehouse, "splitcol").expect("a local warehouse");
            let (table, _guard) = e.range_table("splitcol");
            e.insert(&table, 1..=1000, 10, Some(1));
            let small = unique_name("splitcol_small");
            let mut rig = splittable(e, &w, &table, &small);
            let dies: &[(&str, &str)] = match ran_whole {
                true => &[],
                false => &[("RIVET_TEST_ERROR_AT", "sink_part_write:0")],
            };
            let first = rig.apply_env(&rig.config_path(), &["--pool", "2"], dies);
            let at = format!("{warehouse:?}, a whole run before: {ran_whole}");
            if first.status.success() != ran_whole {
                wrong.push(format!("{at}: the first run: {first:?}"));
                continue;
            }
            if ran_whole {
                w.load(&rig);
                e.exec(&format!("ALTER TABLE {table} ADD added {} NULL", e.int64()));
                e.exec(&format!("UPDATE {table} SET added = id + 7"));
                match warehouse == WarehouseKind::Iceberg {
                    true => std::fs::remove_dir_all(rig.out_dir()).expect("the staged run"),
                    false => w.restage(&mut rig),
                }
            }
            split_in_two(&rig, &small);
            let out = rig.load_args_env(&[], &w.load_envs());
            let (value, want): (&str, fn(i64) -> i64) = match ran_whole {
                true => ("added", |i| i + 7),
                false => ("ext_id", |i| i * 10),
            };
            let said = String::from_utf8_lossy(&out.stderr);
            if !out.status.success() || said.contains("SILENTLY omitted") {
                wrong.push(format!("{at}: {}\n{said}", out.status));
                continue;
            }
            let value = match e.folds_upper() {
                true => value.to_uppercase(),
                false => value.to_string(),
            };
            let held = w.pairs(&rig, &table, key_of(e), &value, false, false);
            let source: Vec<(i64, i64)> = (1..=1000).map(|i| (i, want(i))).collect();
            if held != source {
                wrong.push(format!("{at}: {} rows, not the source's", held.len()));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The export of `rig` split in two beside one that fails, its second part ended and its first dead before its last chunk, `change` made at the source, then continued; what the continuation said.
fn split_over(
    at: WarehouseKind,
    e: SqlEngine,
    rig: &Rig,
    small: &str,
    change: &[String],
) -> std::process::Output {
    let config = rig.config_path();
    let first = rig.apply_env(&config, &["--pool", "2"], &[]);
    assert!(first.status.success(), "fixture: {first:?}");
    let db = outlasting(rig, small);
    match at == WarehouseKind::Iceberg {
        true => std::fs::remove_dir_all(rig.out_dir()).expect("the whole run"),
        false => assert!(rig.empty_fake_gcs_destination() > 0, "the whole run"),
    }
    e.exec(&format!("ALTER TABLE {small} DROP COLUMN mark"));
    let split = ["--pool", "2", "--split"];
    let died = rig.apply_env(
        &config,
        &split,
        &[("RIVET_TEST_ERROR_AT", "chunk_export:3")],
    );
    assert!(!died.status.success(), "fixture: no part died");
    let said = String::from_utf8_lossy(&died.stderr);
    assert_eq!(ended_parts(&db, rig), ["#1"], "fixture:\n{said}");
    for sql in change {
        e.exec(sql);
    }
    rig.apply_env(&config, &[&split[..], &["--resume"]].concat(), &[])
}

/// The parts of the split export of `rig` that ended well.
fn ended_parts(db: &StateDb, rig: &Rig) -> Vec<String> {
    let sql = "SELECT export_name FROM export_metrics WHERE export_name LIKE $1 AND status = 'success' ORDER BY export_name";
    let name = rig.export_name();
    let ended = db.rows(sql, &[&format!("{name}#%")]);
    ended
        .iter()
        .map(|row| row.get::<String>(0).replace(name, ""))
        .collect()
}

/// The parts of one split read before and after a column changed make no table of two types, and one of them still holds the column the other lost.
fn a_split_continued_over_a_changed_column(kind: SourceType) {
    const STOPPED: Refused<'_> = Refused::by_code("RIVET_RUN_COLUMN_TYPE_CHANGED", 4);
    const RETYPED: Refused<'_> = Refused::by_code("RIVET_LOAD_COLUMN_TYPE_CHANGED", 5);
    let LiveSource::Sql(e) = LiveSource::of(kind) else {
        unreachable!("the capability seam refuses chunked mode on {kind:?}")
    };
    for warehouse in [WarehouseKind::ClickHouse, WarehouseKind::Iceberg] {
        warehouse.needs_source::<(FakeGcs, DuckDb)>(kind);
        for retyped in [true, false] {
            let at = format!("{warehouse:?}, retyped: {retyped}");
            let w = Warehouse::of(warehouse, "splitover").expect("a local warehouse");
            let (table, _guard) = e.range_table("splitover");
            for ids in [1..=1000, 1001..=2000, 5001..=5100] {
                e.insert(&table, ids, 10, Some(1));
            }
            let noon = e.timestamp_literal("2026-01-02 12:00:00.000001");
            let (was, held) = match retyped {
                true => (e.timestamp(), noon.as_str()),
                false => ("VARCHAR(9)", "'was'"),
            };
            e.exec(&format!("ALTER TABLE {table} ADD c2 {was}"));
            e.exec(&format!("UPDATE {table} SET c2 = {held}"));
            let mut change = vec![format!("ALTER TABLE {table} DROP COLUMN c2")];
            if retyped {
                change.push(format!("ALTER TABLE {table} ADD c2 {}", e.int64()));
                change.push(format!("UPDATE {table} SET c2 = id * 7"));
            }
            let (small, _small) = e.range_table("splitover_small");
            e.insert(&small, 1..=10, 10, Some(1));
            let marked = format!("ALTER TABLE {small} ADD mark {} NULL", e.int64());
            e.exec(&marked);
            let lines = ["chunk_column: id", "chunk_size: 500", "parallel_safe: true"];
            let rig = e
                .staged(e.rig(&table), "chunked", &lines)
                .also_export(&small, &format!("SELECT id, mark FROM {small}"))
                .also_export_line("parallel_safe: true");
            let rig = stopped_mid_run(rig, &[Leftover::ResumePoint]);
            let mut rig = w.shape(rig, key_of(e));
            let continued = split_over(warehouse, e, &rig, &small, &change);
            let split = |r: &Rig, extra: &[&str]| {
                let argv = [&["--pool", "2", "--split"], extra].concat();
                r.apply_env(&r.config_path(), &argv, &[])
            };
            let whole = |r: &Rig, out: std::process::Output| {
                let db = StateDb::next_to_config(&r.config_path());
                assert_eq!(ended_parts(&db, r), ["#0", "#1"], "{at}: {out:?}");
            };
            if retyped {
                assert_refused(&continued, STOPPED);
                whole(&rig, split(&rig, &["--resume"]));
                rig.refuses_twice_and_walks_out(
                    &["load"],
                    &w.load_envs(),
                    RETYPED,
                    vec![
                        Remedy::wrong("continues the split again", Then::Refuses(RETYPED), |r| {
                            whole(r, split(r, &["--resume"]))
                        }),
                        Remedy::new("without `--resume`", Then::DeliversTheSource, |r| {
                            e.exec(&marked);
                            let out = split(r, &[]);
                            assert!(out.status.success(), "{at}: {out:?}");
                        })
                        .in_place(),
                    ],
                );
            } else {
                whole(&rig, continued);
                for _ in 0..2 {
                    let out = rig.load_args_env(&["--export", rig.export_name()], &w.load_envs());
                    assert!(out.status.success(), "{at}: {out:?}");
                }
            }
            let c2 = if e.folds_upper() { "C2" } else { "c2" };
            let keys = (1..=2000).chain(5001..=5100);
            if retyped {
                let source: Vec<(i64, i64)> = keys.map(|i| (i, i * 7)).collect();
                let held = w.pairs(&rig, &table, key_of(e), c2, false, false);
                assert_eq!(held, source, "{at}");
            } else {
                let held = w.landed_texts(&rig, &table, key_of(e), c2);
                assert!(held.iter().map(|(key, _)| *key).eq(keys), "{at}: {held:?}");
                let lost = |(key, c2): &(i64, Option<String>)| {
                    c2.is_none()
                        .then_some(*key)
                        .ok_or(c2.as_deref() == Some("was"))
                };
                let read_after: Vec<i64> = held.iter().filter_map(|row| lost(row).ok()).collect();
                assert!(
                    held.iter().all(|row| lost(row) != Err(false)),
                    "{at}: {held:?}"
                );
                assert!(
                    read_after.into_iter().eq(1501..=2000),
                    "{at}: the chunk read after the drop"
                );
            }
        }
    }
}

/// A load of a split prefix whose state database is lost is refused; with the prefix emptied before the next run it delivers the source.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_load_of_a_split_prefix_without_recorded_types_is_refused_and_walked_out() {
    const MISSING: Refused<'_> = Refused::by_code("RIVET_LOAD_SPEC_MISSING", 5);
    let _stand = needs::<(ClickHouse, FakeGcs, Postgres)>();
    let w = Warehouse::of(WarehouseKind::ClickHouse, "splitlost").expect("a ClickHouse");
    let (table, _guard) = SqlEngine::Pg.range_table("splitlost");
    SqlEngine::Pg.insert(&table, 1..=1000, 10, Some(1));
    let small = unique_name("splitlost_small");
    let mut rig = splittable(SqlEngine::Pg, &w, &table, &small);
    let first = rig.apply_env(&rig.config_path(), &["--pool", "2"], &[]);
    assert!(first.status.success(), "fixture: {first:?}");
    w.restage(&mut rig);
    split_in_two(&rig, &small);
    let state = rig.config_path().with_file_name(".rivet_state.db");
    std::fs::remove_file(&state).expect("the state database");
    rig.refuses_twice_and_walks_out(
        &["load"],
        &w.load_envs(),
        MISSING,
        vec![
            Remedy::wrong("checks the export", Then::Refuses(MISSING), |r| {
                assert!(r.cli(&["check"]).status.success(), "check")
            }),
            Remedy::new(
                "empty that prefix before the run",
                Then::DeliversTheSource,
                |r| {
                    assert!(r.empty_fake_gcs_destination() > 0, "the split's files");
                    r.run_ok();
                },
            )
            .in_place(),
        ],
    );
    let source: Vec<(i64, i64)> = (1..=1000).map(|i| (i, i * 10)).collect();
    assert_eq!(w.pairs(&rig, &table, "id", "ext_id", false, false), source);
}

/// `rivet load` beside a live run of its export, stopped once it staged a part: the load delivers the round before it and removes no file, and with that run ended the next load delivers the source.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_load_beside_a_live_run_delivers_the_round_before_it() {
    for pipeline in [Pipeline::Full, Pipeline::Incremental] {
        let _stand = needs::<(ClickHouse, FakeGcs, Postgres)>();
        let mut source = None;
        let stage = |e, rig| {
            let (rig, front) = pipeline.stage(e, rig).behind_a_forward();
            source = Some(front);
            rig
        };
        let mut s = Served::batch_export::<()>(SourceType::Postgres, stage)
            .expect("the stand has a ClickHouse");
        let front = source.expect("the forwarder of the source");
        s.export_a_round();
        let (db, first) = (s.w.database().to_string(), s.source_keys());
        let before = s.export_rig().fake_gcs_destination_names();
        SqlEngine::Pg.insert(&s.table, 21..=600, 10, Some(1));
        let new_parts = |r: &Rig| {
            let names = r.fake_gcs_destination_names().into_iter();
            names
                .filter(|n| n.ends_with(".parquet") && !before.contains(n))
                .collect::<Vec<_>>()
        };
        let reads = front.hold_reads_once(s.export_rig().new_gcs_parts_counter(&before));
        let live = s.export_rig().spawn_mid_run(&[], |_| reads.reached());
        let held = Held::stop(live.id());
        front.let_answers_through();
        let staged = new_parts(s.export_rig());
        SqlEngine::Pg.without_the_rows_past(&s.table, 20, || s.w.load(s.export_rig()));
        assert_eq!(s.served_by(&db), first, "{pipeline:?}: the round before");
        let left = s.export_rig().fake_gcs_destination_names();
        assert!(
            before.iter().chain(&staged).all(|n| left.contains(n)),
            "{pipeline:?}: a load beside a live run removes no file: {left:?}"
        );
        drop(held);
        let out = live.wait_with_output().expect("reap the run");
        assert!(out.status.success(), "{pipeline:?}: the live run: {out:?}");
        s.w.load(s.export_rig());
        let source: Vec<String> = (1..=600).map(|k| k.to_string()).collect();
        assert_eq!(s.served_by(&db), source, "{pipeline:?}: once it has ended");
    }
}

/// How the warehouse goes away under a load.
#[derive(Clone, Copy, Debug)]
enum Away {
    /// The load's requests are cut.
    Request,
    /// They are, and what the load left is dropped by hand.
    RequestAndTables,
    /// The answers are cut, so a statement that ran looks failed.
    Reply,
}

/// The connection to ClickHouse cut at three points of what a whole load sends or is answered: the load fails twice while the warehouse is away, and with it back the next load serves the source; a table whose rename was not answered is refused until it is dropped.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_load_whose_warehouse_goes_away_fails_and_the_next_one_delivers() {
    const WHOLE: usize = 1 << 30;
    let through_a_forwarder = |pipeline| {
        let mut s = served(pipeline);
        s.export_a_round();
        let (forward, away) = respelled_source(CLICKHOUSE_HTTP_URL.get());
        let line = s.w.clickhouse_load_line(&away, s.key_column());
        s.export_rig_mut().replace_top_line("load:", &line);
        s.export_rig_mut()
            .rebuilt(crate::live_clickhouse_load::whose_load_fails_after_a_write);
        (s, forward)
    };
    for (away, pipeline) in [
        (Away::Request, Pipeline::Full),
        (Away::RequestAndTables, Pipeline::Full),
        (Away::Reply, Pipeline::Incremental),
    ] {
        let (s, forward) = through_a_forwarder(pipeline);
        forward.cut_replies_after(WHOLE);
        s.w.load(s.export_rig());
        let whole = match away {
            Away::Request | Away::RequestAndTables => forward.sent_bytes(),
            Away::Reply => WHOLE - forward.replies_left(),
        };
        let points = match away {
            Away::Request | Away::RequestAndTables => [8, 16, 24],
            Away::Reply => [4, 12, 15],
        };
        for point in points {
            let (mut s, forward) = through_a_forwarder(pipeline);
            let at = format!("{away:?} cut at {point}/32 of {whole} bytes");
            match away {
                Away::Request | Away::RequestAndTables => {
                    forward.cut_requests_after(whole * point / 32)
                }
                Away::Reply => forward.cut_replies_after(whole * point / 32),
            }
            for _ in 0..2 {
                let out = s.export_rig().load_args_env(&[], &s.w.load_envs());
                let said = String::from_utf8_lossy(&out.stderr);
                assert!(
                    !out.status.success() && said.contains("ClickHouse statement failed"),
                    "{at}: a load that lost its warehouse must fail and name it:\n{said}"
                );
            }
            forward.heal();
            let db = s.w.database().to_string();
            let left = objects(&db);
            eprintln!("{at}: left {left:?}");
            let named = left
                .iter()
                .any(|o| o["name"] == s.export_rig().export_name());
            assert_eq!(named, matches!((away, point), (Away::Reply, 15)), "{at}");
            if named {
                let out = s.export_rig().load_args_env(&[], &s.w.load_envs());
                let said = String::from_utf8_lossy(&out.stderr);
                assert!(
                    !out.status.success() && said.contains("RIVET_LOAD_TARGET_NOT_RIVETS"),
                    "{at}: a table no finished load recorded is refused:\n{said}"
                );
            }
            if named || matches!(away, Away::RequestAndTables) {
                for name in left.iter().filter_map(|o| o["name"].as_str()) {
                    clickhouse_drop(&format!("{db}.{name}"));
                }
            }
            s.w.load(s.export_rig());
            assert_eq!(s.served_by(&db), s.source_keys(), "{at}");
        }
    }
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_split_continued_over_a_changed_column_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_split_continued_over_a_changed_column(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_split_continued_over_a_changed_column_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_split_continued_over_a_changed_column(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_split_continued_over_a_changed_column_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_split_continued_over_a_changed_column(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_split_continued_over_a_changed_column_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_split_continued_over_a_changed_column(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_split_export_loads_the_columns_it_delivered_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_split_export_loads_the_columns_it_delivered(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_split_export_loads_the_columns_it_delivered_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_split_export_loads_the_columns_it_delivered(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_split_export_loads_the_columns_it_delivered_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_split_export_loads_the_columns_it_delivered(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_split_export_loads_the_columns_it_delivered_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_split_export_loads_the_columns_it_delivered(SourceType::Oracle)
}

// @generated end
