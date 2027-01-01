//! The refusals of `rivet run` and `rivet apply` over a source, a plan or a prefix that cannot be exported as asked, walked: refused twice, one plausible wrong step still refused, and each printed remedy delivers the source.

use crate::common::need::{Mongo, Postgres, needs};
use crate::common::*;
use crate::live_sabotage::{interrupted, mongo_rig, seeded, state};
use std::path::PathBuf;

/// A PostgreSQL export of a fresh table of `columns` holding `row` of each id, in `mode` with `lines`, and the table's drop guard.
fn exported(
    tag: &str,
    columns: &str,
    (ids, row): (i64, fn(i64) -> String),
    (mode, lines): (&str, &[&str]),
) -> (Rig, Box<dyn std::any::Any>) {
    let _stand = needs::<Postgres>();
    let (table, guard) = SqlEngine::Pg.create(tag, columns);
    SqlEngine::Pg.insert_rows(&table, "id, v", 1..=ids, row);
    (staged(Rig::pg_batch(&table), mode, lines), guard)
}

/// `rig` in `mode` with `lines` for its settings.
fn staged(rig: Rig, mode: &str, lines: &[&str]) -> Rig {
    SqlEngine::Pg.staged(rig, mode, lines)
}

/// The remedy `sentence`, which sets the export to `mode` with `lines` and delivers the source.
fn restaged<'a>(sentence: &str, mode: &'a str, lines: &'a [&'a str]) -> Remedy<'a> {
    Remedy::new(sentence, Then::DeliversTheSource, move |r| {
        r.rebuilt(|r| staged(r, mode, lines));
    })
}

/// A chunk column with NULL values is refused; a NOT NULL column, a query without the NULL rows and `mode: full` each deliver.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_chunk_key_with_nulls_is_refused_and_walked_out() {
    const NULLS: Refused<'_> = Refused::by_code("RIVET_PLAN_CHUNK_KEY_NULL", 5);
    let row = |i: i64| match i % 10 {
        0 => format!("({i}, NULL)"),
        _ => format!("({i}, {i})"),
    };
    let by_v: &[&str] = &["chunk_column: v", "chunk_size: 10"];
    let (mut rig, _guard) = exported(
        "ref_null",
        "id INT PRIMARY KEY, v INT",
        (40, row),
        ("chunked", by_v),
    );
    let filtered = format!(
        "SELECT id, v FROM {} WHERE v IS NOT NULL",
        rig.export_name()
    );
    rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        NULLS,
        vec![
            restaged(
                "use a NOT NULL column for chunk_column",
                "chunked",
                &["chunk_column: id", "chunk_size: 10"],
            ),
            Remedy::new(
                "add `WHERE v IS NOT NULL` to the query",
                Then::DeliversTheSource,
                |r| r.rebuilt(|r| r.query(&filtered)),
            ),
            restaged("use `mode: full`", "full", &[]),
            Remedy::wrong("takes a wider chunk", Then::Refuses(NULLS), |r| {
                r.replace_export_line("chunk_size:", "chunk_size: 1000");
            }),
        ],
    );
}

/// A key of a type the planner probe cannot read is refused; another key column, no `parallel:` and `mode: full` each deliver.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_key_the_probe_cannot_read_is_refused_and_walked_out() {
    const UNREADABLE: Refused<'_> = Refused::by_code("RIVET_SOURCE_PROBE_UNREADABLE", 5);
    let lines: &[&str] = &[
        "chunk_by_key: id",
        "chunk_size: 200",
        "parallel: 4",
        "keyset_incremental: true",
    ];
    let (mut rig, _guard) = exported(
        "ref_probe",
        "id REAL PRIMARY KEY, v INT NOT NULL UNIQUE",
        (3000, |i| format!("({i}.5, {i})")),
        ("chunked", lines),
    );
    rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        UNREADABLE,
        vec![
            restaged(
                "Chunk, page or partition this export on a column of one of those types",
                "chunked",
                &[
                    "chunk_by_key: v",
                    "chunk_size: 200",
                    "parallel: 4",
                    "keyset_incremental: true",
                ],
            ),
            restaged(
                "remove `parallel:` from a keyset export",
                "chunked",
                &[
                    "chunk_by_key: id",
                    "chunk_size: 200",
                    "keyset_incremental: true",
                ],
            ),
            restaged("use `mode: full`", "full", &[]),
            Remedy::wrong("takes fewer workers", Then::Refuses(UNREADABLE), |r| {
                r.replace_export_line("parallel:", "parallel: 2");
            }),
        ],
    );
}

/// A repair over a chunk run that is still in progress is refused; `--resume` finishes the run, and `rivet state reset-chunks` lets the next one start over.
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unfinished_chunk_run_is_refused_and_walked_out() {
    const UNFINISHED: Refused<'_> = Refused::by_code("RIVET_STATE_CHUNK_RUN_UNFINISHED", 5);
    let _stand = needs::<Postgres>();
    let (table, mut rig, _guard) = interrupted(SqlEngine::Pg, "ref_unfinished");
    let repair = ["repair", "--export", table.as_str(), "--execute"];
    rig.refuses_twice_and_walks_out(
        &repair,
        &[],
        UNFINISHED,
        vec![
            Remedy::new("--resume", Then::DeliversTheSource, |_| {})
                .rerun_as(&["run", "--export", &table, "--resume"]),
            Remedy::new("rivet state reset-chunks", Then::DeliversTheSource, |r| {
                state(r, "reset-chunks", &table)
            })
            .rerun_as(&["run", "--export", &table]),
            Remedy::wrong("resets the cursor", Then::Refuses(UNFINISHED), |r| {
                state(r, "reset", &table);
            }),
        ],
    );
}

/// A repair over a `manifest.json` that does not parse is refused; with it restored the repair delivers the source, with it removed the next run does.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_damaged_manifest_is_refused_and_walked_out() {
    const DAMAGED: Refused<'_> = Refused::by_code("RIVET_DEST_CONTROL_ARTIFACT_INVALID", 5);
    let _stand = needs::<Postgres>();
    let (table, _guard) = seeded(SqlEngine::Pg, "ref_manifest");
    let lines = [
        "chunk_column: id",
        "chunk_size: 10",
        "chunk_checkpoint: true",
    ];
    let mut rig = staged(Rig::pg_batch(&table), "chunked", &lines);
    rig.run_ok();
    SqlEngine::Pg.exec(&format!("DELETE FROM {table} WHERE id = 5"));
    let manifest = rig.out_dir().join("manifest.json");
    let whole = std::fs::read(&manifest).expect("a manifest");
    std::fs::write(&manifest, &whole[..whole.len() / 2]).expect("cut the manifest");
    rig.refuses_twice_and_walks_out(
        &["repair", "--export", &table, "--execute"],
        &[],
        DAMAGED,
        vec![
            Remedy::new(
                "once the cause below is gone, run `rivet repair --execute` again",
                Then::DeliversTheSource,
                |_| {
                    std::fs::write(&manifest, &whole).expect("restore the manifest");
                },
            ),
            Remedy::wrong("removes `_SUCCESS`", Then::Refuses(DAMAGED), |r| {
                std::fs::remove_file(r.out_dir().join("_SUCCESS")).expect("a marker");
            }),
            Remedy::wrong(
                "removes it and runs the export again",
                Then::DeliversTheSource,
                |_| {
                    std::fs::remove_file(&manifest).expect("remove the manifest");
                },
            )
            .rerun_as(&["run", "--export", &table]),
        ],
    );
    let kept: Vec<(i64, i64)> = (1..=40).filter(|id| *id != 5).map(|id| (id, id)).collect();
    assert_eq!(
        Warehouse::declared_pairs(&rig.out_dir(), "id", "id", true),
        kept,
        "the source's rows, by the newest run"
    );
}

/// A batch export over a prefix that holds a change stream's manifest is refused; from its own prefix it delivers the source.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_prefix_of_the_other_mode_is_refused_and_walked_out() {
    const OTHER_MODE: Refused<'_> = Refused::by_code("RIVET_DEST_PREFIX_MODE_MISMATCH", 5);
    let _stand = needs::<Postgres>();
    let (table, _guard) = seeded(SqlEngine::Pg, "ref_mode");
    let mut rig = Rig::pg_batch(&table);
    let theirs = rig.out_dir().join("manifest.json");
    std::fs::create_dir_all(rig.out_dir()).expect("the prefix");
    let stream = br#"{"manifest_version":1,"run_id":"prior-cdc","mode":"cdc","parts":[]}"#;
    std::fs::write(&theirs, stream).expect("a change stream's manifest");
    let own = tempfile::tempdir().expect("a prefix of its own");
    rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        OTHER_MODE,
        vec![
            Remedy::wrong("resets its state", Then::Refuses(OTHER_MODE), |r| {
                state(r, "reset", &table);
            }),
            Remedy::new(
                "Give this export its own prefix",
                Then::DeliversTheSource,
                |r| r.rebuilt(|r| r.dest_path(own.path().to_path_buf())),
            ),
        ],
    );
    let kept = std::fs::read(&theirs).expect("the other export's manifest");
    assert_eq!(kept, stream, "the change stream's manifest is untouched");
}

/// How a sealed plan went stale.
#[derive(Clone, Copy, Debug)]
enum Stale {
    /// Another run moved the cursor.
    Cursor,
    /// It was made more than 24 hours ago.
    Age,
}

/// A plan another run overtook, or one older than a day, is refused; planned again or applied with `--force` it delivers the source.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stale_plan_is_refused_and_walked_out() {
    const STALE: Refused<'_> = Refused::by_code("RIVET_PLAN_ARTIFACT_STALE", 5);
    const URL: &str = "RIVET_REFUSED_PLAN_URL";
    let _stand = needs::<Postgres>();
    let envs = [(URL, SqlEngine::Pg.url())];
    for how in [Stale::Cursor, Stale::Age] {
        let (table, _guard) = seeded(SqlEngine::Pg, "ref_plan");
        let rig = Rig::pg_batch(&table).source_url_env(URL);
        let mut rig = match how {
            Stale::Cursor => staged(rig, "incremental", &["cursor_column: id"]),
            Stale::Age => rig,
        };
        let holder = tempfile::tempdir().expect("a directory for the plan");
        let plan: PathBuf = holder.path().join("plan.json");
        let planned = |r: &Rig| {
            let out = r.plan_json_env(&plan, &[], &envs);
            assert!(
                out.status.success(),
                "rivet plan:\n{}",
                String::from_utf8_lossy(&out.stderr)
            );
        };
        let run = |r: &Rig| {
            let out = r.run_args_env(&[], &envs);
            assert!(out.status.success(), "rivet run");
        };
        run(&rig);
        planned(&rig);
        SqlEngine::Pg.insert(&table, 1001..=1005, 60, Some(10));
        match how {
            Stale::Cursor => run(&rig),
            Stale::Age => {
                let sealed = std::fs::read(&plan).expect("the plan");
                let mut sealed: serde_json::Value =
                    serde_json::from_slice(&sealed).expect("plan json");
                sealed["created_at"] = serde_json::json!("2026-01-01T00:00:00Z");
                std::fs::write(&plan, sealed.to_string()).expect("age the plan");
            }
        }
        let apply = ["apply", plan.to_str().expect("utf-8")];
        let forced = [apply[0], apply[1], "--force"];
        let (table, stale) = (&table, std::fs::read(&plan).expect("the plan"));
        rig.refuses_twice_and_walks_out(
            &apply,
            &envs,
            STALE,
            vec![
                Remedy::new("pass --force", Then::DeliversTheSource, |_| {}).rerun_as(&forced),
                Remedy::wrong("resets the chunk runs", Then::Refuses(STALE), |r| {
                    let reset = r.cli_env(&["state", "reset-chunks", "--export", table], &envs);
                    assert!(reset.status.success(), "rivet state reset-chunks");
                }),
                Remedy::new(
                    "Regenerate with `rivet plan`",
                    Then::DeliversTheSource,
                    |r| {
                        assert_eq!(std::fs::read(&plan).expect("the plan"), stale, "{how:?}");
                        planned(r);
                    },
                ),
            ],
        );
    }
}

/// A MongoDB collection of two `_id` types is refused under `page_size`; read in one ordered scan, or with one type, it delivers.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_key_of_two_types_is_refused_and_walked_out() {
    use mongodb::bson::Bson;
    const UNORDERED: Refused<'_> = Refused::by_code("RIVET_SOURCE_KEYSET_KEY_UNORDERED", 5);
    let _stand = needs::<Mongo>();
    let (rig, db) = mongo_rig("ref_ids");
    let m = MongoTest::connect(db.port, &db.db);
    m.append_one("t", "zzz", "s");
    let mut rig = rig.mongo("page_size: 10").export_line("parallel: 2");
    rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        UNORDERED,
        vec![
            Remedy::new(
                "Remove `page_size`, `resume` and `parallel`",
                Then::DeliversTheSource,
                |r| r.rebuilt(|r| r.restage("full", &[]).mongo("")),
            ),
            Remedy::wrong("drops only `parallel`", Then::Refuses(UNORDERED), |r| {
                r.rebuilt(|r| r.restage("full", &[]));
            }),
            Remedy::new(
                "normalise `_id` to one type",
                Then::DeliversTheSource,
                |_| {
                    m.delete_bson_id("t", Bson::String("zzz".to_string()));
                    m.append_one("t", 9999i64, "s");
                },
            ),
        ],
    );
}

/// An Oracle export of ten rows, `TS` a unique TIMESTAMP(9) a second and some nanoseconds apart, in `mode` with `lines`, and the table's drop guard.
#[cfg(feature = "oracle")]
fn nanosecond_rows(tag: &str, mode: &str, lines: &[&str]) -> (Rig, Box<dyn std::any::Any>) {
    let _stand = needs::<crate::common::need::Oracle>();
    let (table, guard) = SqlEngine::Oracle.create(
        tag,
        "ID NUMBER(10) PRIMARY KEY, TS TIMESTAMP(9) NOT NULL UNIQUE",
    );
    SqlEngine::Oracle.insert_rows(&table, "ID, TS", 1..=10, |id| {
        format!("({id}, TIMESTAMP '2024-01-01 00:00:{id:02}.123456789')")
    });
    let rig = Rig::oracle_batch(&table);
    (SqlEngine::Oracle.staged(rig, mode, lines), guard)
}

/// An incremental cursor finer than the microsecond rivet keeps is refused; cast in a query, or another cursor column, it delivers.
#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cursor_finer_than_a_microsecond_is_refused_and_walked_out() {
    const FINER: Refused<'_> = Refused::by_code("RIVET_SOURCE_CURSOR_FINER_THAN_MICROSECOND", 5);
    let (mut rig, _guard) = nanosecond_rows("ref_finecur", "incremental", &["cursor_column: TS"]);
    let cast = format!(
        "SELECT ID, CAST(TS AS TIMESTAMP(6)) AS TS FROM {}",
        rig.export_name()
    );
    rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        FINER,
        vec![
            Remedy::new(
                "Read it as CAST(TS AS TIMESTAMP(6)) in a `query:`",
                Then::DeliversTheSource,
                |r| r.rebuilt(|r| r.query(&cast)),
            ),
            Remedy::new(
                "use a cursor column with at most 6 fractional digits",
                Then::DeliversTheSource,
                |r| {
                    r.replace_export_line("cursor_column:", "cursor_column: ID");
                },
            ),
            Remedy::wrong(
                "declares the column a microsecond timestamp",
                Then::Refuses(FINER),
                |r| {
                    r.amend_export_lines(&["columns: { TS: timestamp }"]);
                },
            ),
        ],
    );
}

/// A refilled source is refused though a text of the query names a table that holds rows past the cursor. Fix cell of #2123.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_table_named_only_in_a_text_of_the_query_does_not_hide_a_refilled_source() {
    let (rig, _guard) = exported(
        "ref_text",
        "id BIGINT PRIMARY KEY, v INT",
        (40, |i| format!("({i}, {i})")),
        ("incremental", &["cursor_column: id"]),
    );
    let (other, _other) = SqlEngine::Pg.create("ref_text_other", "id BIGINT PRIMARY KEY, v INT");
    SqlEngine::Pg.insert_rows(&other, "id, v", 1..=50, |i| format!("({i}, {i})"));
    let table = rig.export_name().to_string();
    let rig = rig.query(&format!(
        r"SELECT id, v, E'it\\'s from {other} x' AS note FROM {table} WHERE v > 0"
    ));
    rig.run_ok();
    SqlEngine::Pg.exec(&format!("TRUNCATE {table}"));
    SqlEngine::Pg.insert_rows(&table, "id, v", 1..=5, |i| format!("({i}, {i})"));
    let out = rig.cli(&["run"]);
    let err = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(5), "{err}");
    assert!(err.contains("RIVET_STATE_CURSOR_PAST_SOURCE"), "{err}");
}
