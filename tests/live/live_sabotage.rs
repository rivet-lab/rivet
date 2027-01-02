//! Sabotage (docs/sabotage-matrix.yaml): deliberate failure as gate cells, one generator per row and
//! one cell per engine. After every scenario the only acceptable outcomes are exit 0 with the
//! destination equal to the source (the default oracle at the rig's seam), or a refusal that repeats
//! and whose named remedy leads there. A cell asserts that; one that fails today is an
//! `open_defect_*` cell acknowledged in dev/release_oracle/known_red.py.
//!
//! `refusal_*` rows walk the error-code registry through `Rig::refuses_twice_and_walks_out`: refuse,
//! refuse again, each remedy the text names, and one wrong remedy. `corrupt_*` rows damage what a
//! run reads about itself (`Rig::damage`, `Rig::edit_state`) and grade the next command through
//! `Rig::delivers_or_refuses`.

use crate::common::need::{Azurite, FakeGcs, Minio, Mongo, Postgres, PostgresState, needs};
use crate::common::*;
use crate::live_cdc_column_grants_mongo::ViewAccount;
use rivet::config::SourceType;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};

pub(crate) const N: i64 = 40;
pub(crate) const MONGO_PORT: u16 = 27017;
/// The mode of a loaded export, the YAML lines that go with it, and whether it reads a column list instead of the whole table.
type Logged = (&'static str, &'static [&'static str], bool);
/// An `incremental` export by `id`: its change log is the table its first load made, sorted by the key.
const BY_CURSOR: Logged = ("incremental", &["cursor_column: id"], true);
/// A `keyset_incremental` export by `id`: its change log sorts by nothing.
const BY_KEY_PAGES: Logged = (
    "chunked",
    &[
        "chunk_by_key: id",
        "chunk_size: 100",
        "chunk_checkpoint: true",
        "keyset_incremental: true",
    ],
    false,
);
const WIDENED: Refused<'_> = Refused::by_code("RIVET_LOAD_TARGET_OBJECT_CONFLICT", 5);

const RANGE_CHECKPOINT: &[&str] = &[
    "chunk_column: id",
    "chunk_size: 5",
    "chunk_checkpoint: true",
];
const KEYSET_INCREMENTAL: &[&str] = &[
    "chunk_by_key: id",
    "chunk_size: 4",
    "chunk_checkpoint: true",
    "keyset_incremental: true",
];

/// The tasks of this export's chunk runs, for a state edit.
const ITS_TASKS: &str = "run_id IN (SELECT run_id FROM chunk_run WHERE export_name = '{export}')";

/// A fresh standard table holding ids `1..=N`, and its drop guard.
pub(crate) fn seeded(engine: SqlEngine, tag: &str) -> (String, Box<dyn std::any::Any>) {
    engine.alive();
    let (table, guard) = engine.range_table(tag);
    engine.insert(&table, 1..=N, 180, Some(10));
    (table, guard)
}

/// A full export of `N` documents of a fresh database on the standalone MongoDB, and its drop guard.
pub(crate) fn mongo_rig(tag: &str) -> (Rig, MongoDbGuard) {
    mongo_rig_of(tag, N)
}

/// [`mongo_rig`] over `docs` documents.
fn mongo_rig_of(tag: &str, docs: i64) -> (Rig, MongoDbGuard) {
    let _mongo = needs::<Mongo>();
    let db = unique_name(tag);
    let guard = MongoDbGuard {
        port: MONGO_PORT,
        db: db.clone(),
    };
    MongoTest::connect(MONGO_PORT, &db).seed_int_id("t", docs);
    (
        Rig::mongo_batch("t")
            .export_named(&db)
            .source_url(&MongoTest::url(MONGO_PORT, &db)),
        guard,
    )
}

/// Panic unless the invocation exited 0.
fn ok(out: std::process::Output) {
    assert!(
        out.status.success(),
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

/// `rivet state <verb> --export <this rig's export>`, which must succeed.
pub(crate) fn state(rig: &Rig, verb: &str, export: &str) {
    ok(rig.cli(&["state", verb, "--export", export]));
}

// refusal_*: the registry, refuse -> again -> each named remedy -> one wrong remedy

/// RIVET_STATE_CURSOR_OWNER_MISMATCH: an incremental export whose `cursor_column` was changed with no reset.
fn cursor_owner_mismatch(engine: SqlEngine) {
    let (table, _guard) = seeded(engine, "sab_owner");
    let out = tempfile::tempdir().unwrap();
    let on = |rig: Rig, column: &str| {
        engine
            .staged(rig, "incremental", &[&format!("cursor_column: {column}")])
            .dest_path(out.path().to_path_buf())
    };
    let rig = on(engine.rig(&table), "id");
    rig.run_ok();
    engine.insert(&table, N + 1..=N + 3, 170, Some(10));
    let mut rig = on(rig, "ext_id");
    rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        Refused::by_code("RIVET_STATE_CURSOR_OWNER_MISMATCH", 5),
        vec![
            Remedy::new(
                &format!("`rivet state reset -c <config> --export {table}` starts"),
                Then::DeliversTheSource,
                |r| state(r, "reset", &table),
            ),
            Remedy::new(
                "or restore the previous cursor",
                Then::DeliversTheSource,
                |r| r.rebuilt(|r| on(r, "id")),
            ),
            Remedy::wrong(
                "runs `rivet state reset-chunks`, the sibling of the command the text names",
                Then::Refuses(Refused::by_code("RIVET_STATE_CURSOR_OWNER_MISMATCH", 5)),
                |r| state(r, "reset-chunks", &table),
            ),
        ],
    );
}

/// RIVET_STATE_CURSOR_INCOMPARABLE: a stored cursor the source cannot compare with the cursor column.
fn cursor_incomparable(engine: SqlEngine) {
    let (table, mut rig, _guard) = cursor_edited(engine, "not-a-number");
    rig.refused_before_the_run(
        true,
        &[],
        Refused::by_code("RIVET_STATE_CURSOR_INCOMPARABLE", 5),
    );
    rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        Refused::by_code("RIVET_STATE_CURSOR_INCOMPARABLE", 5),
        vec![
            Remedy::new(
                &format!("`rivet state reset -c <config> --export {table}` starts"),
                Then::DeliversTheSource,
                |r| state(r, "reset", &table),
            ),
            Remedy::wrong(
                "runs `rivet state reset-chunks`, the sibling of the command the text names",
                Then::Refuses(Refused::by_code("RIVET_STATE_CURSOR_INCOMPARABLE", 5)),
                |r| state(r, "reset-chunks", &table),
            ),
        ],
    );
}

/// A text cursor MySQL reads as 0: the next run is not refused, reads the table from its start and delivers the source.
fn cursor_coerced_to_zero(engine: SqlEngine) {
    let (table, rig, _guard) = cursor_edited(engine, "not-a-number");
    rig.run_ok();
    let last = manifest_rows(&rig.out_dir());
    assert_eq!(last, N + 3, "{table}: the run read every row again");
}

/// RIVET_STATE_CURSOR_PAST_MANIFEST: a stored cursor moved past the `cursor_high` of the destination's success manifest.
fn cursor_past_manifest(engine: SqlEngine) {
    let (table, mut rig, _guard) = cursor_edited(engine, &(N + 2).to_string());
    rig.refused_before_the_run(
        true,
        &[],
        Refused::by_code("RIVET_STATE_CURSOR_PAST_MANIFEST", 5),
    );
    rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        Refused::by_code("RIVET_STATE_CURSOR_PAST_MANIFEST", 5),
        vec![
            Remedy::new(
                &format!("`rivet state reset -c <config> --export {table}` starts"),
                Then::DeliversTheSource,
                |r| state(r, "reset", &table),
            ),
            Remedy::wrong(
                "runs `rivet state reset-chunks`, the sibling of the command the text names",
                Then::Refuses(Refused::by_code("RIVET_STATE_CURSOR_PAST_MANIFEST", 5)),
                |r| state(r, "reset-chunks", &table),
            ),
        ],
    );
}

/// RIVET_STATE_CURSOR_STREAM_MISMATCH: an incremental export repointed at another table with no reset.
fn cursor_stream_mismatch(engine: SqlEngine) {
    engine.alive();
    let (a, _ga) = engine.table("sab_stream_a");
    let (b, _gb) = engine.table("sab_stream_b");
    engine.insert(&a, 101..=110, 170, Some(10));
    engine.insert(&b, 1..=10, 180, Some(10));
    let (first, second) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let staged = |rig: Rig, out: &std::path::Path| {
        engine
            .staged(rig, "incremental", &["cursor_column: id"])
            .dest_path(out.to_path_buf())
    };
    let rig = staged(engine.rig(&a), first.path());
    rig.run_ok();
    let mut rig = staged(rig.repoint(&b), second.path());
    let own = unique_name("sab_own");
    let refused = Refused::by_code("RIVET_STATE_CURSOR_STREAM_MISMATCH", 5);
    rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        refused,
        vec![
            Remedy::new(
                &format!("`rivet state reset -c <config> --export {a}` starts `"),
                Then::DeliversTheSource,
                |r| state(r, "reset", &a),
            ),
            Remedy::new("need their own names", Then::DeliversTheSource, |r| {
                r.rebuilt(|r| r.export_named(&own))
            }),
            Remedy::wrong(
                "runs `rivet state reset-chunks`, the sibling of the command the text names",
                Then::Refuses(refused),
                |r| state(r, "reset-chunks", &a),
            ),
        ],
    );
}

/// A range-chunked, checkpointed run of a fresh `N`-row table that crashed after its third chunk.
pub(crate) fn interrupted(engine: SqlEngine, tag: &str) -> (String, Rig, Box<dyn std::any::Any>) {
    interrupted_with(engine, tag, &[])
}

/// [`interrupted`] with `extra` settings beside the range checkpoint.
fn interrupted_with(
    engine: SqlEngine,
    tag: &str,
    extra: &[&str],
) -> (String, Rig, Box<dyn std::any::Any>) {
    stopped_by(
        engine,
        tag,
        extra,
        ("RIVET_TEST_PANIC_AT", "after_chunk_complete:2"),
    )
}

/// A range-chunked, checkpointed run of a fresh `N`-row table that `fault` stops after its third chunk.
fn stopped_by(
    engine: SqlEngine,
    tag: &str,
    extra: &[&str],
    fault: (&str, &str),
) -> (String, Rig, Box<dyn std::any::Any>) {
    let (table, guard) = seeded(engine, tag);
    let lines: Vec<&str> = RANGE_CHECKPOINT.iter().chain(extra).copied().collect();
    let rig = engine.staged(engine.rig(&table), "chunked", &lines);
    let stopped = rig.run_with_env(fault.0, fault.1);
    assert!(
        !stopped.status.success(),
        "fixture: the run stops after its third chunk"
    );
    (table, rig, guard)
}

/// `rig` run once by the pinned pre-0.32 release, whose unfinished chunk runs record no source; `None`, with the skip recorded, when that release is not there.
fn run_by_the_carrier(rig: &Rig, envs: &[(&str, &str)]) -> Option<std::process::Output> {
    let old = rig.as_migration_carrier()?;
    ok(rig.cli(&["--version"]));
    Some(old.run_with_envs(envs))
}

/// The state of an unfinished range-chunk run the pinned release left on a fresh `N`-row table, then a run of the export as `then` has it, also by that release: the table, this build's rig staged as the unfinished run was, and the drop guard; `None`, with the skip recorded, when the release is not there or the pass grades the shared PostgreSQL state.
fn left_by_the_carrier(
    engine: SqlEngine,
    tag: &str,
    then: impl FnOnce(Rig) -> Rig,
) -> Option<(String, Rig, Box<dyn std::any::Any>)> {
    if not_sqlite_state("a state database only the pinned release has written") {
        return None;
    }
    let (table, guard) = seeded(engine, tag);
    let out = tempfile::tempdir().unwrap();
    let whole = |rig: Rig| {
        engine
            .staged(rig, "chunked", RANGE_CHECKPOINT)
            .source_url(engine.url())
            .dest_path(out.path().to_path_buf())
    };
    let rig = whole(engine.rig(&table));
    let stopped = run_by_the_carrier(&rig, &[("RIVET_TEST_PANIC_AT", "after_chunk_complete:2")])?;
    assert!(
        !stopped.status.success(),
        "fixture: the pinned release stops after its third chunk"
    );
    let rig = then(rig);
    ok(run_by_the_carrier(&rig, &[])?);
    let rig = whole(rig);
    ok(rig.cli(&["state", "show"]));
    Some((table, rig, Box::new((guard, out))))
}

/// Refuse `rig`'s run twice as `code`, then walk out: `state reset-chunks` starts a full pass that delivers the source, and `state reset` does not lift the refusal.
fn walks_out_of_an_unsourced_chunk_run(rig: &mut Rig, export: &str, code: &'static str) {
    let refused = Refused::by_code(code, 5);
    rig.refuses_twice_and_walks_out(
        RERUN,
        &[],
        refused,
        vec![
            Remedy::new(
                &format!("`rivet state reset-chunks -c <config> --export {export}` abandons run"),
                Then::DeliversTheSource,
                |r| state(r, "reset-chunks", export),
            ),
            Remedy::wrong(
                "runs `rivet state reset` where the text names `rivet state reset-chunks`",
                Then::Refuses(refused),
                |r| state(r, "reset", export),
            ),
        ],
    );
}

/// The sabotage row `refusal_state_chunk_run_superseded` on the source `kind`.
fn an_old_unsourced_chunk_run_with_a_finished_run_after_it_is_refused_and_walked_out(
    kind: SourceType,
) {
    let engine = sql(kind);
    let finished = |rig: Rig| Shape::Full.staged(engine, rig);
    let Some((table, mut rig, _guard)) = left_by_the_carrier(engine, "sab_superseded", finished)
    else {
        return;
    };
    walks_out_of_an_unsourced_chunk_run(&mut rig, &table, "RIVET_STATE_CHUNK_RUN_SUPERSEDED");
}

/// The sabotage row `refusal_state_chunk_run_owner_unknown` on the source `kind`.
fn an_old_unsourced_chunk_run_under_a_name_two_sources_share_is_refused_and_walked_out(
    kind: SourceType,
) {
    let engine = sql(kind);
    let (_forward, url) = respelled_source(engine.url());
    let beside = tempfile::tempdir().unwrap();
    let other = |rig: Rig| {
        Shape::Incremental
            .staged(engine, rig)
            .source_url(&url)
            .dest_path(beside.path().to_path_buf())
    };
    let Some((table, mut rig, _guard)) = left_by_the_carrier(engine, "sab_unowned", other) else {
        return;
    };
    walks_out_of_an_unsourced_chunk_run(&mut rig, &table, "RIVET_STATE_CHUNK_RUN_OWNER_UNKNOWN");
}

/// RIVET_STATE_INTERRUPTED_RUN_OWNER_MISMATCH: an unfinished range-chunk run, and the export now runs as `incremental`.
fn interrupted_run_owner_mismatch(engine: SqlEngine) {
    let (table, rig, _guard) = interrupted(engine, "sab_interrupted");
    let mut rig = engine.staged(rig, "incremental", &["cursor_column: id"]);
    let refused = Refused::by_code("RIVET_STATE_INTERRUPTED_RUN_OWNER_MISMATCH", 5);
    rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        refused,
        vec![
            Remedy::new(
                "restore the `chunked` settings and run once to finish run",
                Then::DeliversTheSource,
                |r| r.rebuilt(|r| engine.staged(r, "chunked", RANGE_CHECKPOINT)),
            ),
            Remedy::new(
                "abandons it and the next run starts with a full pass",
                Then::DeliversTheSource,
                |r| state(r, "reset-chunks", &table),
            ),
            Remedy::wrong(
                "runs `rivet state reset` where the text names `rivet state reset-chunks`",
                Then::Refuses(refused),
                |r| state(r, "reset", &table),
            ),
            Remedy::wrong(
                "empties the destination and runs again",
                Then::Refuses(refused),
                |r| {
                    std::fs::remove_dir_all(r.out_dir()).expect("empty the destination");
                    std::fs::create_dir_all(r.out_dir()).expect("the destination directory");
                },
            ),
        ],
    );
}

/// RIVET_STATE_INTERRUPTED_RUN_OWNER_MISMATCH on MongoDB: a `resume: true` run stopped after its first page, and the export now runs without `resume`.
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unfinished_mongo_resume_run_without_resume_is_refused_and_walked_out() {
    const RESUMED: &str = "page_size: 20, resume: true";
    let refused = Refused::by_code("RIVET_STATE_INTERRUPTED_RUN_OWNER_MISMATCH", 5);
    let (rig, _guard) = mongo_rig("sab_munfinished");
    let rig = stopped_mid_run(rig.mongo(RESUMED), &[]);
    let crashed = rig.run_with_env("RIVET_TEST_PANIC_AT", "after_keyset_page:0");
    assert!(!crashed.status.success(), "fixture: the run stops mid-way");
    let export = rig.export_name().to_string();
    let said = rig.mongo("page_size: 20").refuses_twice_and_walks_out(
        &["run"],
        &[],
        refused,
        vec![
            Remedy::new(
                "restore the checkpoint setting",
                Then::DeliversTheSource,
                |r| r.rebuilt(|r| r.mongo(RESUMED)),
            ),
            Remedy::new(
                "abandons it and the next run starts with a full pass",
                Then::DeliversTheSource,
                |r| state(r, "reset", &export),
            ),
            Remedy::wrong(
                "empties the destination and runs again",
                Then::Refuses(refused),
                |r| {
                    std::fs::remove_dir_all(r.out_dir()).expect("empty the destination");
                    std::fs::create_dir_all(r.out_dir()).expect("the destination directory");
                },
            ),
        ],
    );
    assert!(
        said.contains("runs without the checkpoint that run was opened with"),
        "{}",
        &*said
    );
}

/// RIVET_STATE_CHUNK_PLAN_CHANGED: an unfinished range-chunk run, and a run under another `chunk_size`.
fn chunk_plan_changed(engine: SqlEngine) {
    let (table, rig, _guard) = interrupted(engine, "sab_plan_changed");
    let mut rig = engine.staged(
        rig,
        "chunked",
        &[
            "chunk_column: id",
            "chunk_size: 7",
            "chunk_checkpoint: true",
        ],
    );
    let refused = Refused::by_code("RIVET_STATE_CHUNK_PLAN_CHANGED", 5);
    rig.refused_before_the_run(true, &[], refused);
    rig.refuses_twice_and_walks_out(
        RERUN,
        &[],
        refused,
        vec![
            Remedy::new(
                "restore the query and the chunk settings the interrupted run had and run once to finish it",
                Then::DeliversTheSource,
                |r| r.rebuilt(|r| engine.staged(r, "chunked", RANGE_CHECKPOINT)),
            ),
            Remedy::new(
                "abandons it and the next run starts over",
                Then::DeliversTheSource,
                |r| state(r, "reset-chunks", &table),
            ),
            Remedy::wrong(
                "runs `rivet state reset` where the text names `rivet state reset-chunks`",
                Then::Refuses(refused),
                |r| state(r, "reset", &table),
            ),
        ],
    );
}

/// RIVET_STATE_RUN_SHAPE_CHANGED: an unfinished range-chunk run, and a run under another `compression`.
fn run_shape_changed(engine: SqlEngine) {
    let (table, rig, _guard) = interrupted(engine, "sab_run_shape");
    let lines: Vec<&str> = RANGE_CHECKPOINT
        .iter()
        .copied()
        .chain(["compression: snappy"])
        .collect();
    let mut rig = engine.staged(rig, "chunked", &lines);
    let refused = Refused::by_code("RIVET_STATE_RUN_SHAPE_CHANGED", 5);
    rig.refused_before_the_run(true, &[], refused);
    rig.refuses_twice_and_walks_out(
        RERUN,
        &[],
        refused,
        vec![
            Remedy::new(
                "restore `compression` as run",
                Then::DeliversTheSource,
                |r| r.rebuilt(|r| engine.staged(r, "chunked", RANGE_CHECKPOINT)),
            ),
            Remedy::new(
                "abandons it and the next run starts with a full pass",
                Then::DeliversTheSource,
                |r| state(r, "reset-chunks", &table),
            ),
            Remedy::wrong(
                "runs `rivet state reset` where the text names `rivet state reset-chunks`",
                Then::Refuses(refused),
                |r| state(r, "reset", &table),
            ),
        ],
    );
}

/// RIVET_STATE_CHUNK_WINDOWS_BROKEN: an unfinished range-chunk run whose stored windows overlap, and a run.
fn chunk_windows_broken(engine: SqlEngine) {
    let (table, mut rig, _guard) = interrupted(engine, "sab_windows");
    rig.edit_state(
        &format!("UPDATE chunk_task SET end_key = '38' WHERE chunk_index = 6 AND {ITS_TASKS}"),
        1,
    );
    let refused = Refused::by_code("RIVET_STATE_CHUNK_WINDOWS_BROKEN", 5);
    rig.refused_before_the_run(true, &[], refused);
    rig.refuses_twice_and_walks_out(
        RERUN,
        &[],
        refused,
        vec![
            Remedy::new(
                "abandons the run; the next run plans the export again and reads every key",
                Then::DeliversTheSource,
                |r| state(r, "reset-chunks", &table),
            ),
            Remedy::wrong(
                "runs `rivet state reset` where the text names `rivet state reset-chunks`",
                Then::Refuses(refused),
                |r| state(r, "reset", &table),
            ),
        ],
    );
}

/// RIVET_STATE_KEYSET_SEQUENTIAL_ANCHOR_UNFINISHED: an unfinished sequential keyset-incremental run, and the export now runs with `parallel: 2`.
fn keyset_sequential_anchor_unfinished(engine: SqlEngine) {
    let (table, _guard) = seeded(engine, "sab_anchor");
    let rig = engine.staged(engine.rig(&table), "chunked", KEYSET_INCREMENTAL);
    let crash = rig.run_with_env("RIVET_TEST_PANIC_AT", "keyset_after_data_complete");
    assert!(
        !crash.status.success(),
        "fixture: the run crashes after its last page"
    );
    let parallel: Vec<&str> = KEYSET_INCREMENTAL
        .iter()
        .copied()
        .chain(["parallel: 2"])
        .collect();
    let mut rig = engine.staged(rig, "chunked", &parallel);
    let refused = Refused::by_code("RIVET_STATE_KEYSET_SEQUENTIAL_ANCHOR_UNFINISHED", 5);
    rig.refused_before_the_run(true, &[], refused);
    rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        refused,
        vec![
            Remedy::new(
                "Re-run once with `parallel: 1` to finish run",
                Then::DeliversTheSource,
                |r| r.rebuilt(|r| engine.staged(r, "chunked", KEYSET_INCREMENTAL)),
            ),
            Remedy::wrong(
                "runs `rivet state reset-chunks` and keeps `parallel: 2`",
                Then::Refuses(refused),
                |r| state(r, "reset-chunks", &table),
            ),
        ],
    );
}

/// RIVET_STATE_SCHEMA_NEWER: a state database a newer rivet migrated.
fn state_schema_newer(mut rig: Rig, export: &str) {
    if state_url_under_test().is_some() {
        return skip_live(
            "a SQLite state whose schema version one cell may raise; this pass grades the shared Postgres state (RIVET_GATE_STATE_URL)",
        );
    }
    rig.run_ok();
    rig.edit_state("UPDATE schema_version SET version = version + 100", 1);
    let refused = Refused::by_code("RIVET_STATE_SCHEMA_NEWER", 5);
    rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        refused,
        vec![
            Remedy::new(
                "point this one at a state DB it created",
                Then::DeliversTheSource,
                |r| {
                    let db = r.config_path().with_file_name(".rivet_state.db");
                    std::fs::remove_file(db).expect("remove the newer state database");
                },
            ),
            Remedy::wrong(
                "runs `rivet state reset` on the newer state database",
                Then::Refuses(refused),
                |r| {
                    let _ = r.cli(&["state", "reset", "--export", export]);
                },
            ),
        ],
    );
}

// corrupt_*: a complete export's manifest, marker and parts

/// A complete range-chunked export of a fresh `N`-row table in four parts (`chunk_count`: a row estimate at or below a bare `chunk_size` plans one snapshot part instead).
fn complete(engine: SqlEngine, tag: &str) -> (Rig, Box<dyn std::any::Any>) {
    let (table, guard) = seeded(engine, tag);
    let rig = engine.staged(
        engine.rig(&table),
        "chunked",
        &["chunk_column: id", "chunk_count: 4"],
    );
    let said = rig.run_ok_capture();
    let parts = rig.manifest_parts().len();
    assert_eq!(
        parts, 4,
        "fixture: {N} ids range-chunked with `chunk_count: 4` are four parts, the manifest names {parts}\n{said}"
    );
    (rig, guard)
}

/// One way to damage a complete export.
#[derive(Clone, Copy)]
enum Harm {
    ManifestTruncated,
    ManifestNotJson,
    ManifestDropsAPart,
    ManifestNamesAGhostPart,
    ManifestRemoved,
    PartTruncated,
    PartReplacedByItsSibling,
    PartRemoved,
    PrefixRemoved,
}

/// The first part of `rig`'s export whose byte size differs from that of its first part.
fn sibling_of_another_size(rig: &Rig) -> std::path::PathBuf {
    let size = |p: &std::path::PathBuf| std::fs::metadata(p).expect("a delivered part").len();
    let parts = rig.manifest_parts();
    let first = size(&parts[0]);
    let other = parts.iter().find(|p| size(p) != first);
    other
        .expect("fixture: two parts of different sizes")
        .clone()
}

/// Damage `rig`'s complete export.
fn harm(rig: &Rig, how: Harm) {
    let manifest = rig.out_dir().join("manifest.json");
    let part = |n: usize| rig.manifest_parts()[n].clone();
    match how {
        Harm::ManifestTruncated => Rig::damage(&manifest, Damage::Truncated),
        Harm::ManifestNotJson => Rig::damage(&manifest, Damage::NotJson),
        Harm::ManifestDropsAPart => Rig::damage(
            &manifest,
            Damage::Json(&|m| {
                m["parts"].as_array_mut().expect("parts").pop();
            }),
        ),
        Harm::ManifestNamesAGhostPart => Rig::damage(
            &manifest,
            Damage::Json(&|m| {
                let parts = m["parts"].as_array_mut().expect("parts");
                let mut ghost = parts[0].clone();
                ghost["path"] = serde_json::json!("ghost.parquet");
                parts.push(ghost);
            }),
        ),
        Harm::ManifestRemoved => Rig::damage(&manifest, Damage::Removed),
        Harm::PartTruncated => Rig::damage(&part(0), Damage::Truncated),
        Harm::PartReplacedByItsSibling => {
            Rig::damage(&part(0), Damage::ReplacedBy(&sibling_of_another_size(rig)));
        }
        Harm::PartRemoved => Rig::damage(&part(0), Damage::Removed),
        Harm::PrefixRemoved => {
            for gone in rig.manifest_parts() {
                Rig::damage(&gone, Damage::Removed);
            }
            Rig::damage(&manifest, Damage::Removed);
            Rig::damage(&rig.out_dir().join("_SUCCESS"), Damage::Removed);
        }
    }
}

impl Harm {
    /// The one `RIVET_VERIFY_*` code `validate` names for this damage.
    fn finding(self) -> &'static str {
        match self {
            Harm::ManifestTruncated | Harm::ManifestNotJson | Harm::ManifestDropsAPart => {
                "RIVET_VERIFY_MANIFEST_INCONSISTENT"
            }
            Harm::ManifestNamesAGhostPart | Harm::PartRemoved => "RIVET_VERIFY_PART_MISSING",
            Harm::ManifestRemoved => "RIVET_VERIFY_MANIFEST_MISSING",
            Harm::PartTruncated | Harm::PartReplacedByItsSibling => {
                "RIVET_VERIFY_PART_SIZE_MISMATCH"
            }
            Harm::PrefixRemoved => "RIVET_VERIFY_DELIVERY_ABSENT",
        }
    }
}

/// `validate` fails on the damaged export every time and names the code of `how`; the next run delivers the source and `validate` passes.
fn validate_sees(rig: Rig, how: Harm) {
    harm(&rig, how);
    rig.validate_fails(how.finding());
    rig.run_ok();
    ok(rig.cli(&["validate"]));
}

fn validate_sees_sql(engine: SqlEngine, how: Harm) {
    let (rig, _guard) = complete(engine, "sab_validate");
    validate_sees(rig, how);
}

fn validate_sees_mongo(how: Harm) {
    let (rig, _guard) = mongo_rig("sab_validate");
    rig.run_ok();
    validate_sees(rig, how);
}

fn state_schema_newer_mongo() {
    let (rig, _guard) = mongo_rig("sab_newer");
    let export = rig.export_name().to_string();
    state_schema_newer(rig, &export);
}

fn state_schema_newer_sql(engine: SqlEngine) {
    let (table, _guard) = seeded(engine, "sab_newer");
    state_schema_newer(engine.rig(&table), &table);
}

/// [`validate_sees`] over a MongoDB export of several parts, which its parallel reader writes.
fn validate_sees_mongo_parts(how: Harm) {
    let (rig, _guard) = mongo_rig("sab_validate");
    let rig = rig.mongo("page_size: 10").export_line("parallel: 2");
    rig.run_ok();
    assert!(
        rig.manifest_parts().len() > 1,
        "fixture: a parallel run writes several parts"
    );
    validate_sees(rig, how);
}

/// The complete export of `rig` loses its marker: the next run delivers the source and writes the marker again.
fn marker_removed(rig: &Rig) {
    let marker = rig.out_dir().join("_SUCCESS");
    Rig::damage(&marker, Damage::Removed);
    rig.run_ok();
    assert!(marker.is_file(), "the run wrote `_SUCCESS` again");
    ok(rig.cli(&["validate"]));
}

// corrupt_*: the checkpoint rows and parts of an unfinished range-chunk run

/// A plain re-run, which resumes an unfinished checkpointed run.
const RERUN: &[&str] = &["run"];
/// The explicit resume of an unfinished checkpointed run.
const RESUME: &[&str] = &["run", "--resume"];

/// Edit the checkpoint of an unfinished run; `argv` then delivers the source or refuses, and a delivered export validates.
fn continued_after(engine: SqlEngine, argv: &[&str], sabotage: impl FnOnce(&Rig)) {
    continued_after_with(engine, &[], argv, sabotage);
}

/// [`continued_after`] with `extra` settings beside the range checkpoint; under `verify: content` `validate` is refused on the local destination, so the oracle and the declared ids grade it.
fn continued_after_with(
    engine: SqlEngine,
    extra: &[&str],
    argv: &[&str],
    sabotage: impl FnOnce(&Rig),
) {
    let (_table, rig, _guard) = interrupted_with(engine, "sab_resume", extra);
    sabotage(&rig);
    if rig.delivers_or_refuses(argv, &[]) == Survived::Delivered {
        let ids = declared_ids(&rig);
        let distinct: std::collections::BTreeSet<i64> = ids.iter().copied().collect();
        assert!(
            argv != RESUME || ids == (1..=N).collect::<Vec<_>>(),
            "`rivet {}` exited 0 over a success manifest declaring {} row(s) and {} of {N} source ids",
            argv.join(" "),
            ids.len(),
            distinct.len()
        );
        if !extra.contains(&"verify: content") {
            ok(rig.cli(&["validate"]));
        }
    }
}

/// Sorted ids of the parts the success manifests of `rig`'s destination declare: the cell's own read of what a recovered run delivered, beside the default oracle's.
fn declared_ids(rig: &Rig) -> Vec<i64> {
    declared_keys(rig, "id")
}

/// [`declared_ids`] of the integer column `key`, whatever case and Parquet type it has.
fn declared_keys(rig: &Rig, key: &str) -> Vec<i64> {
    let mut ids: Vec<i64> = rig
        .read_declared_parts()
        .iter()
        .flat_map(|b| {
            let schema = b.schema();
            let i = schema
                .fields()
                .iter()
                .position(|f| f.name().eq_ignore_ascii_case(key))
                .expect("the key column");
            let col = arrow::compute::cast(b.column(i), &arrow::datatypes::DataType::Int64)
                .expect("an integer key");
            let col = col
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .expect("a 64-bit key");
            col.values().to_vec()
        })
        .collect();
    ids.sort_unstable();
    ids
}

/// [`continued_after`] by a plain re-run.
fn resume_after(engine: SqlEngine, sabotage: impl FnOnce(&Rig)) {
    continued_after(engine, RERUN, sabotage);
}

/// A pending chunk task marked `completed` in the checkpoint.
fn task_marked_completed(engine: SqlEngine, argv: &[&str]) {
    continued_after(engine, argv, |rig| {
        rig.edit_state(
            &format!(
                "UPDATE chunk_task SET status = 'completed' WHERE chunk_index = 5 AND {ITS_TASKS}"
            ),
            1,
        )
    });
}

/// A pending chunk task whose upper bound was lowered, leaving a hole between two tasks.
fn task_bounds_edited(engine: SqlEngine, argv: &[&str]) {
    continued_after(engine, argv, |rig| {
        rig.edit_state(
            &format!("UPDATE chunk_task SET end_key = '33' WHERE chunk_index = 6 AND {ITS_TASKS}"),
            1,
        )
    });
}

/// Every chunk task of the unfinished run deleted, its `chunk_run` row kept.
fn tasks_deleted(engine: SqlEngine, argv: &[&str]) {
    continued_after(engine, argv, |rig| {
        rig.edit_state(&format!("DELETE FROM chunk_task WHERE {ITS_TASKS}"), 8)
    });
}

/// The `chunk_run` row of the unfinished run deleted, its tasks kept.
fn chunk_run_deleted(engine: SqlEngine) {
    resume_after(engine, |rig| {
        rig.edit_state("DELETE FROM chunk_run WHERE export_name = '{export}'", 1)
    });
}

/// The unfinished `chunk_run` row marked `completed`.
fn chunk_run_marked_completed(engine: SqlEngine) {
    resume_after(engine, |rig| {
        rig.edit_state(
            "UPDATE chunk_run SET status = 'completed' WHERE export_name = '{export}'",
            1,
        )
    });
}

/// One range row of a parallel keyset run that failed at its range 5 alone, damaged by `edit`; a plain re-run then delivers the source or refuses, and a delivered export validates.
fn keyset_ranges_edited(engine: SqlEngine, edit: &str) {
    let (_table, rig, _guard) = shaped(engine, "sab_ranges", Shape::KeysetCheckpointParallel);
    let out = rig.run_with_env("RIVET_TEST_ERROR_AT", "keyset_parallel_worker:5");
    assert_eq!(out.status.code(), Some(1), "fixture: range 5 fails the run");
    let pending = "SELECT COUNT(*) FROM keyset_range WHERE export_name = '{export}' AND done = 0";
    assert_eq!(
        rig.state_count(pending),
        1,
        "fixture: range 5 alone is left"
    );
    rig.edit_state(&format!("{edit} AND export_name = '{{export}}'"), 1);
    if rig.delivers_or_refuses(RERUN, &[]) == Survived::Delivered {
        assert_eq!(
            declared_ids(&rig),
            (1..=LIVE_ROWS).collect::<Vec<_>>(),
            "after `{edit}`"
        );
        ok(rig.cli(&["validate"]));
    }
}

/// The parts the crashed run committed, oldest first.
fn committed_parts(rig: &Rig) -> Vec<std::path::PathBuf> {
    let mut parts = files_with_extension(&rig.out_dir(), "parquet");
    parts.sort();
    assert_eq!(
        parts.len(),
        3,
        "fixture: the crashed run committed three parts"
    );
    parts
}

/// A part the unfinished run committed, truncated before the resume.
fn committed_part_truncated(engine: SqlEngine, argv: &[&str]) {
    continued_after(engine, argv, |rig| {
        Rig::damage(&committed_parts(rig)[0], Damage::Truncated)
    });
}

/// A part the unfinished run committed, deleted before the resume.
fn committed_part_removed(engine: SqlEngine) {
    resume_after(engine, |rig| {
        Rig::damage(&committed_parts(rig)[0], Damage::Removed)
    });
}

/// A run stopped by an error after three chunks leaves a failed manifest declaring them; the `file_log` row of the second is gone before the resume, which reads that chunk again and delivers the source.
fn declared_chunk_unlogged(engine: SqlEngine) {
    let (_table, rig, _guard) = stopped_by(
        engine,
        "sab_unlogged",
        &[],
        ("RIVET_TEST_ERROR_AT", "chunk_export:3"),
    );
    assert!(
        rig.out_dir().join("manifest.json").is_file(),
        "fixture: the failed run left a manifest declaring its committed chunks"
    );
    rig.edit_state(
        "DELETE FROM file_log WHERE export_name = '{export}' AND file_name LIKE '%chunk1\\_%' ESCAPE '\\'",
        1,
    );
    assert_eq!(rig.delivers_or_refuses(RERUN, &[]), Survived::Delivered);
    assert_eq!(declared_ids(&rig), (1..=N).collect::<Vec<_>>());
    assert_eq!(
        delivered_part_files(&rig),
        declared_part_files(&rig),
        "the superseded part is not left in the prefix beside its re-export"
    );
    ok(rig.cli(&["validate"]));
}

/// The sorted names of the parquet files lying directly in the rig's destination.
fn delivered_part_files(rig: &Rig) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(rig.out_dir())
        .expect("read the destination")
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n.ends_with(".parquet"))
        .collect();
    names.sort();
    names
}

/// The sorted names of the committed parts `manifest.json` declares.
fn declared_part_files(rig: &Rig) -> Vec<String> {
    let text = std::fs::read_to_string(rig.out_dir().join("manifest.json")).expect("read manifest");
    let doc: serde_json::Value = serde_json::from_str(&text).expect("parse manifest");
    let mut names: Vec<String> = doc["parts"]
        .as_array()
        .expect("a parts array")
        .iter()
        .filter(|p| p["status"] == "committed")
        .map(|p| {
            let path = p["path"].as_str().expect("a part path");
            path.rsplit('/').next().unwrap_or(path).to_string()
        })
        .collect();
    names.sort();
    names
}

/// A part the unfinished run committed, replaced by the bytes of its sibling (of another size) before the resume.
fn committed_part_replaced(engine: SqlEngine, argv: &[&str]) {
    continued_after(engine, argv, |rig| {
        let parts = committed_parts(rig);
        let size = |p: &std::path::Path| std::fs::metadata(p).unwrap().len();
        assert_ne!(
            size(&parts[0]),
            size(&parts[1]),
            "premise: the sibling has another size; the same size is the `verify: content` cell"
        );
        Rig::damage(&parts[0], Damage::ReplacedBy(&parts[1]))
    });
}

/// Under `verify: content`, a part the unfinished run committed, replaced by its sibling's rows at exactly its own size: `--resume` reads the chunk again and delivers the source.
fn committed_part_replaced_at_its_size(engine: SqlEngine) {
    continued_after_with(engine, &["verify: content"], RESUME, |rig| {
        let parts = committed_parts(rig);
        let before = std::fs::metadata(&parts[0]).unwrap().len();
        Rig::damage(&parts[0], Damage::ReplacedAtItsSize(&parts[1]));
        assert_eq!(
            std::fs::metadata(&parts[0]).unwrap().len(),
            before,
            "premise: the replaced part keeps its size"
        );
    });
}

/// After a sabotage the export delivers the source, or is refused by code naming `remedy_text`, whose `remedy` then delivers it.
fn delivers_or_is_led_out(rig: &Rig, remedy_text: &str, remedy: impl FnOnce(&Rig)) {
    if let Survived::Refused(said) = rig.delivers_or_refuses(&["run"], &[]) {
        assert!(
            said.contains(remedy_text),
            "a refusal nothing leads out of: the text does not name `{remedy_text}`\n{said}"
        );
        remedy(rig);
        rig.run_ok();
    }
}

/// The stored plan fingerprint of the unfinished run edited: the resume is refused by code naming `rivet state reset-chunks`, which leads out.
fn plan_fingerprint_edited(engine: SqlEngine) {
    let (table, rig, _guard) = interrupted(engine, "sab_fingerprint");
    rig.edit_state(
        "UPDATE chunk_run SET plan_hash = 'deadbeef' WHERE export_name = '{export}'",
        1,
    );
    delivers_or_is_led_out(&rig, "rivet state reset-chunks", |r| {
        state(r, "reset-chunks", &table)
    });
}

// corrupt_*: the stored cursor of an incremental export

/// An incremental export of ids `1..=N` on `id`, then three more source rows; its cursor row is edited before the next run.
fn cursor_edited(engine: SqlEngine, value: &str) -> (String, Rig, Box<dyn std::any::Any>) {
    let (table, guard) = seeded(engine, "sab_cursor");
    let rig = engine.staged(engine.rig(&table), "incremental", &["cursor_column: id"]);
    rig.run_ok();
    engine.insert(&table, N + 1..=N + 3, 170, Some(10));
    rig.edit_state(
        &format!(
            "UPDATE export_state SET last_cursor_value = '{value}' WHERE export_name = '{{export}}'"
        ),
        1,
    );
    (table, rig, guard)
}

/// The cursor moved back: the run delivers the source or refuses.
fn cursor_moved(engine: SqlEngine, value: i64) {
    let (_table, rig, _guard) = cursor_edited(engine, &value.to_string());
    rig.delivers_or_refuses(&["run"], &[]);
}

/// The cursor moved forward past rows the export never delivered: the run delivers the source, or is refused by code naming `rivet state reset`, which leads out.
fn cursor_moved_forward(engine: SqlEngine) {
    let (table, rig, _guard) = cursor_edited(engine, &(N + 2).to_string());
    delivers_or_is_led_out(&rig, "rivet state reset", |r| state(r, "reset", &table));
}

/// A cursor value that is not of the cursor column's type: the run delivers the source, or is refused by code naming `rivet state reset`, which leads out.
fn cursor_of_another_type(engine: SqlEngine) {
    let (table, rig, _guard) = cursor_edited(engine, "not-a-number");
    delivers_or_is_led_out(&rig, "rivet state reset", |r| state(r, "reset", &table));
}

// takeaway_* and beside_*: a live run of each shape, met mid-export

/// Rows of a table a slowed run reads for about three seconds.
pub(crate) const LIVE_ROWS: i64 = 200;
/// Documents of a MongoDB collection whose export stays alive long enough to be met.
const MONGO_LIVE: i64 = 300_000;

/// The batch shapes a live run is met in.
#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Shape {
    Full,
    Incremental,
    Range,
    RangeCheckpoint,
    Keyset,
    KeysetCheckpoint,
    RangeCheckpointParallel,
    KeysetCheckpointParallel,
    RangeParallel,
    KeysetParallel,
}

impl Shape {
    /// `rig` staged in this shape on `engine`.
    fn staged(self, engine: SqlEngine, rig: Rig) -> Rig {
        let (mode, lines): (&str, &[&str]) = match self {
            Shape::Full => ("full", &[]),
            Shape::Incremental => ("incremental", &["cursor_column: id"]),
            Shape::Range => ("chunked", &["chunk_column: id", "chunk_count: 10"]),
            Shape::RangeCheckpoint => (
                "chunked",
                &[
                    "chunk_column: id",
                    "chunk_size: 20",
                    "chunk_checkpoint: true",
                ],
            ),
            Shape::Keyset => ("chunked", &["chunk_by_key: id", "chunk_size: 20"]),
            Shape::KeysetCheckpoint => (
                "chunked",
                &[
                    "chunk_by_key: id",
                    "chunk_size: 20",
                    "chunk_checkpoint: true",
                ],
            ),
            Shape::RangeCheckpointParallel => (
                "chunked",
                &[
                    "chunk_column: id",
                    "chunk_size: 20",
                    "chunk_checkpoint: true",
                    "parallel: 2",
                ],
            ),
            Shape::KeysetCheckpointParallel => (
                "chunked",
                &[
                    "chunk_by_key: id",
                    "chunk_size: 20",
                    "chunk_checkpoint: true",
                    "parallel: 2",
                ],
            ),
            Shape::RangeParallel => (
                "chunked",
                &["chunk_column: id", "chunk_size: 20", "parallel: 2"],
            ),
            Shape::KeysetParallel => (
                "chunked",
                &["chunk_by_key: id", "chunk_size: 2", "parallel: 2"],
            ),
        };
        engine.staged(rig, mode, lines)
    }

    /// Whether a live run of this shape is mid-export: a part committed, or (one part at the end) at once.
    fn mid_run(self, rig: &Rig) -> bool {
        self.ends_with_its_part() || rig.has_a_part()
    }

    /// Whether a run of this shape commits one part, at its end.
    fn ends_with_its_part(self) -> bool {
        matches!(self, Shape::Full | Shape::Incremental)
    }
}

/// A rig whose run a cell stops mid-export: what that run may leave for the next one, and what `also` (a keyset-checkpoint run's page high-water, its resume anchor in `export_state`; the schema a run observed before its state store filled up).
pub(crate) fn stopped_mid_run(rig: Rig, also: &[Leftover]) -> Rig {
    let mut leaves = vec![
        Leftover::OrphanPart,
        Leftover::FileLog,
        Leftover::ChunkCheckpoint,
    ];
    leaves.extend_from_slice(also);
    rig.a_failed_run_may_leave(
        &leaves,
        "the cell takes a resource away mid-export: the parts written and the checkpoint rows recorded before it stay for the next run",
    )
}

/// An export of a fresh `LIVE_ROWS`-row table in `shape`: the table, the rig and the drop guard.
pub(crate) fn shaped(
    engine: SqlEngine,
    tag: &str,
    shape: Shape,
) -> (String, Rig, Box<dyn std::any::Any>) {
    engine.alive();
    let (table, guard) = engine.range_table(tag);
    engine.insert(&table, 1..=LIVE_ROWS, 180, Some(10));
    if matches!(
        shape,
        Shape::KeysetCheckpointParallel | Shape::KeysetParallel
    ) {
        engine.refresh_row_estimate(&table);
    }
    let rig = shape.staged(engine, engine.rig(&table));
    (table, rig, guard)
}

/// [`shaped`], slowed so its run can be met, and declared as a run a cell stops mid-export.
pub(crate) fn live(
    engine: SqlEngine,
    tag: &str,
    shape: Shape,
) -> (String, Rig, Box<dyn std::any::Any>) {
    let (table, rig, guard) = shaped(engine, tag, shape);
    let anchor: &[Leftover] = match shape {
        Shape::KeysetCheckpoint => &[Leftover::ResumePoint],
        Shape::Full
        | Shape::Incremental
        | Shape::Range
        | Shape::RangeCheckpoint
        | Shape::Keyset
        | Shape::RangeCheckpointParallel
        | Shape::KeysetCheckpointParallel
        | Shape::RangeParallel
        | Shape::KeysetParallel => &[],
    };
    (table, stopped_mid_run(rig, anchor).slowed(150), guard)
}

/// A resumable export of `MONGO_LIVE` documents of a fresh database on the standalone MongoDB.
pub(crate) fn mongo_live(tag: &str) -> (Rig, MongoTest, MongoDbGuard) {
    mongo_live_leaving(tag, &[])
}

/// [`mongo_live`] whose stopped run may `also` leave what [`stopped_mid_run`] names.
fn mongo_live_leaving(tag: &str, also: &[Leftover]) -> (Rig, MongoTest, MongoDbGuard) {
    mongo_live_of(tag, also, MONGO_LIVE)
}

/// [`mongo_live_leaving`] over `docs` documents.
fn mongo_live_of(tag: &str, also: &[Leftover], docs: i64) -> (Rig, MongoTest, MongoDbGuard) {
    let _mongo = needs::<Mongo>();
    let db = unique_name(tag);
    let guard = MongoDbGuard {
        port: MONGO_PORT,
        db: db.clone(),
    };
    let m = MongoTest::connect(MONGO_PORT, &db);
    m.seed_int_id("t", docs);
    let rig = Rig::mongo_batch("t")
        .source_url(&MongoTest::url(MONGO_PORT, &db))
        .mongo("page_size: 20000, resume: true");
    (stopped_mid_run(rig, also), m, guard)
}

/// With the resource back, a plain run delivers the source and the export validates.
pub(crate) fn recovers(rig: &Rig, envs: &[(&str, &str)]) {
    ok(rig.run_with_envs(envs));
    ok(rig.cli_env(&["validate"], envs));
}

/// Do `act` beside a run of `rig`, which reads through `front`, while its reads are kept back once `parts` counts one.
fn at_a_held_read<T>(
    (rig, front): &(Rig, TcpForward),
    envs: &[(&str, &str)],
    parts: impl Fn() -> usize + Send + Sync + 'static,
    act: impl FnOnce(&Rig) -> T,
) -> Met<T> {
    let held = front.hold_reads_once(parts);
    rig.beside_a_live_run(envs, |_| held.reached(), |r| held.during(|| act(r)))
}

/// The run `met` lost a resource, which `give_back` gives back: the run delivers or fails loudly, so does every run while the resource is away, and with it back a run delivers the source.
fn taken_away<G>(rig: &Rig, envs: &[(&str, &str)], met: Met<G>, give_back: impl FnOnce(G)) {
    Rig::delivered_or_failed_loudly("the run a resource was taken from", &met.run);
    for _ in 0..2 {
        rig.delivers_or_fails_loudly(&["run"], envs);
    }
    give_back(met.acted);
    recovers(rig, envs);
}

/// Every session of the login a live run reads as (a login the cell creates) killed on the server.
fn source_session_killed(engine: SqlEngine, shape: Shape) {
    let (table, rig, _guard) = live(engine, "sab_kill", shape);
    let reader = match shape.ends_with_its_part() {
        true => engine.reader(&table),
        false => engine.second_login(&table),
    };
    let behind = rig.source_url(reader.url()).behind_a_forward();
    let rig = &behind.0;
    let met = if shape.ends_with_its_part() {
        rig.beside_a_held_run(|_| reader.reads(), |_| reader.kill_sessions())
    } else {
        at_a_held_read(&behind, &[], rig.parts_counter(), |_| {
            reader.kill_sessions()
        })
    };
    Rig::delivered_or_failed_loudly("the run whose source session was killed", &met.run);
    recovers(rig, &[]);
}

/// The run `out`, whose readers lost their connections in the middle of `unit`, read it again and delivered the source.
fn read_again(rig: &Rig, unit: &str, out: std::process::Output) {
    let said = String::from_utf8_lossy(&out.stderr).into_owned();
    ok(out);
    assert!(
        said.lines()
            .any(|l| l.contains(&format!("': {unit} ")) && l.contains(" retry 1/")),
        "sabotage: no {unit} was read again\n{said}"
    );
    ok(rig.cli(&["validate"]));
}

/// Every session of the login a run reads as (a login the cell creates) is killed on the server once it has delivered a part.
fn killed_sessions_read_again(engine: SqlEngine, shape: Shape, unit: &str) {
    let (table, rig, _guard) = live(engine, "sab_again", shape);
    let reader = engine.second_login(&table);
    let behind = rig.source_url(reader.url()).behind_a_forward();
    let rig = &behind.0;
    let met = at_a_held_read(&behind, &[], rig.parts_counter(), |_| {
        reader.kill_sessions()
    });
    read_again(rig, unit, met.run);
}

/// Every connection of `rig` is cut once it has delivered a part, and none is let through until the first `unit` is read again.
fn cut_connections_read_again(rig: Rig, unit: &str) {
    let (rig, front) = rig.behind_a_forward();
    let held = front.hold_reads_once(rig.parts_counter());
    let mut run = rig.spawn_mid_run(&[], |_| held.reached());
    held.during(|| front.cut_replies_after(0));
    let t0 = std::time::Instant::now();
    while t0.elapsed() < std::time::Duration::from_secs(120)
        && !run.stderr_so_far().contains(" retry 1/")
        && run.try_wait().expect("poll the run").is_none()
    {
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
    front.heal();
    read_again(&rig, unit, run.wait_with_output().expect("reap the run"));
}

/// The cursor of a live MongoDB export killed on the server.
fn source_session_killed_mongo() {
    let (rig, m, _guard) = mongo_live("sab_kill");
    let behind = rig.behind_a_forward();
    let rig = &behind.0;
    let met = at_a_held_read(&behind, &[], rig.parts_counter(), |_| {
        let killed = m.kill_readers("t");
        assert!(
            killed > 0,
            "sabotage: no cursor on the collection appeared to kill"
        );
    });
    Rig::delivered_or_failed_loudly("the run whose cursor was killed", &met.run);
    recovers(rig, &[]);
}

/// The local destination made read-only once the live run has committed a part.
fn destination_read_only(rig: Rig) {
    let behind = rig.behind_a_forward();
    let rig = &behind.0;
    let met = at_a_held_read(&behind, &[], rig.parts_counter(), |r| {
        r.read_only(Local::Destination)
    });
    taken_away(rig, &[], met, drop);
}

fn destination_read_only_sql(engine: SqlEngine, shape: Shape) {
    let (_table, rig, _guard) = live(engine, "sab_rodest", shape);
    destination_read_only(rig);
}

fn destination_read_only_mongo() {
    let (rig, _m, _guard) = mongo_live("sab_rodest");
    destination_read_only(rig);
}

/// Whether this pass grades the shared Postgres state, where a cell on the SQLite state's own files (`what`) records a skip.
pub(crate) fn not_sqlite_state(what: &str) -> bool {
    let shared = state_url_under_test().is_some();
    if shared {
        skip_live(&format!(
            "{what}; this pass grades Postgres state (RIVET_GATE_STATE_URL)"
        ));
    }
    shared
}

/// The SQLite state files made read-only once the live run of `rig` has committed a part.
fn state_read_only(rig: Rig) {
    let behind = rig.behind_a_forward();
    let rig = &behind.0;
    let met = at_a_held_read(&behind, &[], rig.parts_counter(), |r| {
        r.read_only(Local::State)
    });
    taken_away(rig, &[], met, drop);
}

/// [`state_read_only`] for a run that commits its one part at the end, held still once it has opened the state.
fn state_read_only_before_the_part(rig: &Rig) {
    let opened = |r: &Rig| r.config_path().with_file_name(".rivet_state.db").is_file();
    let met = rig.beside_a_held_run(opened, |r| r.read_only(Local::State));
    taken_away(rig, &[], met, drop);
}

fn state_read_only_sql(engine: SqlEngine, shape: Shape) {
    if not_sqlite_state("a read-only SQLite state file") {
        return;
    }
    let (_table, rig, _guard) = live(engine, "sab_rostate", shape);
    if shape.ends_with_its_part() {
        state_read_only_before_the_part(&rig);
    } else {
        state_read_only(rig);
    }
}

fn state_read_only_mongo() {
    if not_sqlite_state("a read-only SQLite state file") {
        return;
    }
    let (rig, _m, _guard) = mongo_live("sab_rostate");
    state_read_only(rig);
}

/// The SELECT of the login `rig` reads as taken by `revoke` once the live run has committed a part, and given back by `grant` in the end.
fn select_revoked(rig: Rig, revoke: impl FnOnce(), grant: impl FnOnce()) {
    let behind = rig.behind_a_forward();
    let rig = &behind.0;
    let met = at_a_held_read(&behind, &[], rig.parts_counter(), |_| revoke());
    Rig::delivered_or_failed_loudly("the run whose SELECT was revoked", &met.run);
    for _ in 0..2 {
        let again = rig.delivers_or_fails_loudly(&["run"], &[]);
        assert!(
            matches!(again, Stopped::Failed(_)),
            "a run with no SELECT on its table exited 0"
        );
    }
    grant();
    recovers(rig, &[]);
}

/// [`select_revoked`] of a role of its own on the MongoDB with access control.
fn find_revoked_from_a_role() {
    let account = ViewAccount::new(&unique_name("sab_revoke"), "t");
    account.admin.seed_int_id("t", MONGO_LIVE);
    let list = account.privilege("", &["listCollections"]);
    let reads = vec![account.privilege("t", &["find"]), list.clone()];
    account.grant(reads.clone());
    let may = |privileges: Vec<mongodb::bson::Document>| {
        account.on_admin(
            mongodb::bson::doc! { "updateRole": &account.role, "privileges": privileges },
        );
    };
    let rig = Rig::mongo_batch("t")
        .source_url(&account.url())
        .mongo("page_size: 20000, resume: true");
    select_revoked(stopped_mid_run(rig, &[]), || may(vec![list]), || may(reads));
}

/// The object stores a bucket is removed from under a live run.
#[derive(Clone, Copy)]
enum Store {
    S3,
    Gcs,
    Azure,
}

impl Store {
    /// The address of the stand's store.
    fn endpoint(self) -> String {
        match self {
            Store::S3 => needs::<(Postgres, Minio)>().1.url(),
            Store::Gcs => needs::<(Postgres, FakeGcs)>().1.url(),
            Store::Azure => {
                needs::<(Postgres, Azurite)>();
                AZURITE_ENDPOINT.to_string()
            }
        }
    }

    /// `rig` writing to a new `bucket` of the store reached at `endpoint`, with the environment that signs it in.
    fn takes(
        self,
        rig: Rig,
        bucket: &str,
        endpoint: &str,
    ) -> (Rig, Vec<(&'static str, &'static str)>) {
        match self {
            Store::S3 => {
                ensure_minio_bucket(bucket);
                let envs = vec![
                    ("RIVET_TEST_MINIO_AK", MINIO_ACCESS_KEY),
                    ("RIVET_TEST_MINIO_SK", MINIO_SECRET_KEY),
                    ("AWS_EC2_METADATA_DISABLED", "true"),
                ];
                (rig.dest_s3(bucket, "p", endpoint), envs)
            }
            Store::Gcs => {
                ensure_gcs_bucket(bucket);
                (rig.dest_gcs(bucket, "p", endpoint), Vec::new())
            }
            Store::Azure => {
                ensure_azure_container(bucket);
                let envs = vec![("RIVET_TEST_AZURITE_KEY", AZURITE_KEY)];
                (rig.dest_azure_at(bucket, "p", endpoint), envs)
            }
        }
    }
}

/// A live run whose store keeps back its answers for longer than rivet waits before it asks goes on when they come; once the store answers nothing at all, the wait ends within three minutes and is tried again, and with the store back the run delivers the source. Fix cell of #2135.
fn store_falls_silent(store: Store) {
    /// More than the answers to one request, less than those to the requests of a run.
    const HELD_AFTER: usize = 1500;
    const GIVEN_UP: &str = "the store gave no answer";
    let (_table, rig, _guard) = live(SqlEngine::Pg, "sab_silent", Shape::RangeCheckpoint);
    let bucket = unique_name("sab-silent").replace('_', "-");
    let (store_front, through) = respelled_source(&store.endpoint());
    let (rig, envs) = store.takes(rig, &bucket, &through);
    store_front.hold_answers_after(HELD_AFTER);
    let run = rig.spawn_mid_run(&envs, |_| store_front.holds_an_answer());
    std::thread::sleep(std::time::Duration::from_secs(40));
    let said = run.stderr_so_far();
    assert!(
        !said.contains(GIVEN_UP),
        "a slow store is waited for: {said}"
    );
    store_front.let_answers_through();
    store_front.hold_answers_after(0);
    let silent = std::time::Instant::now();
    while !run.stderr_so_far().contains(GIVEN_UP) {
        let said = run.stderr_so_far();
        assert!(silent.elapsed().as_secs() < 180, "still waiting: {said}");
        std::thread::sleep(std::time::Duration::from_millis(200));
    }
    store_front.let_answers_through();
    let run = run.wait_with_output().expect("reap the run");
    let said = String::from_utf8_lossy(&run.stderr);
    assert!(run.status.success(), "the retry delivers: {said}");
    recovers(&rig, &envs);
}

/// The bucket of a live range-checkpoint export removed once it holds an object, then created again empty.
fn bucket_removed(store: Store) {
    let endpoint = store.endpoint();
    let engine = SqlEngine::Pg;
    let (_table, rig, _guard) = live(engine, "sab_bucket", Shape::RangeCheckpoint);
    let bucket = unique_name("sab-bucket").replace('_', "-");
    let b = bucket.as_str();
    let (rig, envs) = store.takes(rig, b, &endpoint);
    let behind = rig.behind_a_forward();
    let rig = &behind.0;
    let in_it = bucket.clone();
    let gone = std::sync::Arc::new(AtomicBool::new(false));
    let is_gone = gone.clone();
    let objects = move || match store {
        _ if is_gone.load(SeqCst) => usize::MAX,
        Store::S3 => minio_object_names(&in_it, "p").len(),
        Store::Gcs => fake_gcs_names(&in_it, "p").len(),
        Store::Azure => azure_blob_names(&in_it, "p").len(),
    };
    let remove = |_: &Rig| match store {
        Store::S3 => remove_minio_bucket(b),
        Store::Gcs => remove_gcs_bucket(b),
        Store::Azure => remove_azure_container(b),
    };
    let create = |()| match store {
        Store::S3 => ensure_minio_bucket(b),
        Store::Gcs => ensure_gcs_bucket(b),
        Store::Azure => ensure_azure_container(b),
    };
    let met = at_a_held_read(&behind, &envs, objects, |r| {
        gone.store(true, SeqCst);
        remove(r)
    });
    taken_away(rig, &envs, met, create);
    remove(rig);
}

/// The Postgres state database of a live range-checkpoint export closed to connections, its sessions ended, then opened again.
fn postgres_state_cut_off() {
    needs::<(Postgres, PostgresState)>();
    let (_table, rig, _guard) = live(SqlEngine::Pg, "sab_pgstate", Shape::RangeCheckpoint);
    let db = ScratchStateDb::new("sab_state");
    let url = db.url();
    let envs = [("RIVET_STATE_URL", url.as_str())];
    let behind = rig.behind_a_forward();
    let rig = &behind.0;
    let met = at_a_held_read(&behind, &envs, rig.parts_counter(), |_| db.cut_off());
    taken_away(rig, &envs, met, |()| db.let_in());
}

/// RIVET_STATE_CHUNK_CHECKPOINT_GONE: a trigger in the SQLite state removes a chunk run's rows when its second task completes.
fn chunk_checkpoint_gone(engine: SqlEngine) {
    if not_sqlite_state("a SQLite state one cell arms with a trigger") {
        return;
    }
    let (table, _guard) = seeded(engine, "sab_gone");
    let rig = engine.staged(engine.rig(&table), "chunked", RANGE_CHECKPOINT);
    rig.run_ok();
    let mut rig = stopped_mid_run(rig, &[]);
    rig.edit_state(
        "CREATE TRIGGER sab_checkpoint_gone AFTER UPDATE OF status ON chunk_task \
         WHEN NEW.status = 'completed' AND NEW.chunk_index = 1 BEGIN \
         DELETE FROM chunk_task WHERE run_id = NEW.run_id; \
         DELETE FROM chunk_run WHERE run_id = NEW.run_id; END",
        0,
    );
    let refused = Refused::by_code("RIVET_STATE_CHUNK_CHECKPOINT_GONE", 5);
    rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        refused,
        vec![
            Remedy::new(
                "Run the export again: it starts a new chunk run",
                Then::DeliversTheSource,
                |r| r.edit_state("DROP TRIGGER sab_checkpoint_gone", 0),
            ),
            Remedy::wrong(
                "runs `rivet state reset-chunks` while what removes the rows is still there",
                Then::Refuses(refused),
                |r| state(r, "reset-chunks", &table),
            ),
        ],
    );
}

/// RIVET_STATE_RUN_IN_PROGRESS: `rivet state reset` beside a live checkpointed run of `rig`'s export, walked out by waiting and by stopping the process.
fn run_in_progress(live_rig: impl Fn() -> (String, Rig, Box<dyn std::any::Any>)) {
    let refused = Refused::by_code("RIVET_STATE_RUN_IN_PROGRESS", 2);
    for stop in [false, true] {
        let (export, rig, _guard) = live_rig();
        let (mut rig, front) = rig.behind_a_forward();
        let twin = rig.twin();
        let held = front.hold_reads_once(twin.parts_counter());
        let mut run = twin.spawn_mid_run(&[], |_| held.reached());
        let pid = run.id();
        let reset = ["state", "reset", "--export", export.as_str()];
        let sibling = ["state", "reset-chunks", "--export", export.as_str()];
        let remedies = if stop {
            vec![
                Remedy::wrong(
                    "asks for stuck checkpoints to be cleared, which the live run's is not",
                    Then::DeliversTheSource,
                    |_| {},
                )
                .rerun_as(&["state", "reset-chunks", "--stuck-checkpoints"]),
                Remedy::new(
                    "or stop that process (its pid ends the run id), then repeat this command",
                    Then::DeliversTheSource,
                    |_| {
                        front.let_answers_through();
                        run.kill().expect("stop the live run");
                        assert!(!run.wait().expect("reap").success());
                    },
                )
                .in_place(),
            ]
        } else {
            vec![
                Remedy::wrong(
                    "runs `rivet state reset-chunks`, the sibling command, beside the live run",
                    Then::Refuses(refused),
                    |_| {},
                )
                .rerun_as(&sibling),
                Remedy::new("Wait for it to finish", Then::DeliversTheSource, |_| {
                    front.let_answers_through();
                    assert!(run.wait().expect("reap").success(), "the live run finishes");
                })
                .in_place(),
            ]
        };
        let said = rig.refuses_twice_and_walks_out(&reset, &[], refused, remedies);
        assert!(
            said.contains(&format!("_{pid}' is in progress")),
            "the refusal names a run id that ends in the live run's pid {pid}\n{said}"
        );
        recovers(&rig, &[]);
    }
}

/// A live checkpointed export of `kind`: its export name, rig and drop guard.
pub(crate) fn live_export(kind: SourceType, tag: &str) -> (String, Rig, Box<dyn std::any::Any>) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => live(engine, tag, Shape::RangeCheckpoint),
        LiveSource::Mongo => mongo_live_export(tag),
    }
}

/// A live resumable MongoDB export as [`live`] hands one back: its export name, rig and drop guard.
fn mongo_live_export(tag: &str) -> (String, Rig, Box<dyn std::any::Any>) {
    let (rig, _m, guard) = mongo_live(tag);
    (rig.export_name().to_string(), rig, Box::new(guard))
}

/// `rivet state reset --lock-wait 2` while another process holds the export's run lease (this
/// cell, through rivet's own lease): it waits, says who holds it, and stops by
/// `RIVET_STATE_LOCK_TIMEOUT` (exit 2, retryable) twice; the same wait again stops again, and the
/// remedy, a wait long enough for the holder to let go, takes the lease and resets.
fn lock_wait_times_out(live_rig: impl Fn() -> (String, Rig, Box<dyn std::any::Any>)) {
    let timed_out = Refused::by_code("RIVET_STATE_LOCK_TIMEOUT", 2);
    let (export, mut rig, _guard) = live_rig();
    rig.run_ok();
    let held = rig.hold_the_lease(rig.lease_key(), rig.state_url(&[]));
    let reset = [
        "--lock-wait",
        "2",
        "state",
        "reset",
        "--export",
        export.as_str(),
    ];
    let waits = [
        "--lock-wait",
        "600",
        "state",
        "reset",
        "--export",
        export.as_str(),
    ];
    let said = rig.refuses_twice_and_walks_out(
        &reset,
        &[],
        timed_out,
        vec![
            Remedy::wrong(
                "waits the same two seconds again",
                Then::Refuses(timed_out),
                |_| {},
            ),
            Remedy::new(
                "give `--lock-wait` more seconds",
                Then::DeliversTheSource,
                move |_| {
                    std::thread::spawn(move || {
                        std::thread::sleep(std::time::Duration::from_secs(2));
                        drop(held);
                    });
                },
            )
            .in_place()
            .rerun_as(&waits),
        ],
    );
    assert!(
        said.contains("waiting up to 2 s"),
        "the wait is said: {said}"
    );
    recovers(&rig, &[]);
}

fn lock_wait_times_out_sql(engine: SqlEngine) {
    lock_wait_times_out(|| live(engine, "sab_wait", Shape::RangeCheckpoint));
}

fn run_in_progress_sql(engine: SqlEngine) {
    run_in_progress(|| live(engine, "sab_live", Shape::RangeCheckpoint));
}

fn run_in_progress_mongo() {
    run_in_progress(|| mongo_live_export("sab_live"));
}

/// The lease file of a live checkpointed run deleted, then `rivet state reset`: each command delivers or refuses by code, and a run then delivers the source.
fn lease_file_removed(live_rig: impl FnOnce() -> (String, Rig, Box<dyn std::any::Any>)) {
    if not_sqlite_state(
        "the lease file of a SQLite state (a Postgres state's lease is an advisory lock)",
    ) {
        return;
    }
    let (table, rig, _guard) = live_rig();
    let met = rig.beside_a_run_that_waits(&[], 5, |r| {
        r.delete_lease_files();
        r.cli(&["state", "reset", "--export", &table])
    });
    Rig::delivered_or_refused(
        "`rivet state reset` after the lease file was deleted",
        &met.acted,
    );
    Rig::delivered_or_refused("the live run whose lease file was deleted", &met.run);
    recovers(&rig, &[]);
}

/// A second `rivet run` of the export 700 ms after the first, either of which may take the lease (docs/sabotage-matrix.yaml beside_run_same_instant): each delivers or refuses by code, and a run then delivers the source.
fn second_run_beside(engine: SqlEngine, shape: Shape) {
    let (_table, rig, _guard) = live(engine, "sab_two", shape);
    let met = rig.beside_a_live_run_it_may_refuse(
        &[],
        |r| shape.mid_run(r),
        |r| {
            std::thread::sleep(std::time::Duration::from_millis(700));
            r.run()
        },
        |second| second.status.success(),
    );
    Rig::delivered_or_refused("the second run beside a live one", &met.acted);
    Rig::delivered_or_refused("the live run a second one met", &met.run);
    recovers(&rig, &[]);
}

/// How many rounds a same-instant cell makes, and how many runs a round starts together.
const ROUNDS: usize = 3;
const AT_ONCE: usize = 8;

/// `ROUNDS` rounds of `AT_ONCE` runs of one unthrottled export started together, each round on a fresh state and destination (docs/sabotage-matrix.yaml beside_run_same_instant): each run delivers or refuses by code, no part is declared by two runs, every part is named after its run, and a run then delivers the source.
fn runs_at_one_instant(engine: SqlEngine, shape: Shape) {
    let (table, _rig, _guard) = shaped(engine, "sab_inst", shape);
    for round in 0..ROUNDS {
        let rig = shape.staged(engine, engine.rig(&table));
        for out in rig.runs_at_once(AT_ONCE) {
            Rig::delivered_or_refused("a run started beside others", &out);
        }
        let (twice, odd) = (
            rig.parts_declared_twice(),
            rig.parts_not_named_by_their_run(),
        );
        assert!(
            twice.is_empty(),
            "round {round}: runs started together declare one part: {twice:?}"
        );
        assert!(
            odd.is_empty(),
            "round {round}: a part is named after the run that declares it, these are not: {odd:?}"
        );
        if round + 1 == ROUNDS {
            recovers(&rig, &[]);
        }
    }
}

/// One parallel MongoDB run: every part is named after its run.
fn parallel_parts_named_by_their_run_mongo() {
    let (rig, _guard) = mongo_rig("sab_name");
    let rig = rig.mongo("page_size: 10").export_line("parallel: 2");
    rig.run_ok();
    assert!(
        rig.manifest_parts().len() > 1,
        "fixture: a parallel run writes several worker parts"
    );
    let odd = rig.parts_not_named_by_their_run();
    assert!(
        odd.is_empty(),
        "a part is named after the run that declares it, these are not: {odd:?}"
    );
}

/// `rivet state reset` and `rivet state reset-chunks` beside a live incremental run that continues a stored cursor.
fn state_reset_beside(engine: SqlEngine) {
    let (table, _guard) = seeded(engine, "sab_reset");
    let rig = Shape::Incremental.staged(engine, engine.rig(&table));
    rig.run_ok();
    engine.insert(&table, N + 1..=N + LIVE_ROWS, 170, Some(10));
    let rig = rig.slowed(150);
    // A reset that reaches the lease before the run refuses the run and removes the cursor itself.
    let met = rig.beside_a_live_run_it_may_refuse(
        &[],
        |_| true,
        |r| {
            [
                r.cli(&["state", "reset", "--export", &table]),
                r.cli(&["state", "reset-chunks", "--export", &table]),
            ]
        },
        |acted| acted.iter().any(|out| out.status.success()),
    );
    for out in &met.acted {
        Rig::delivered_or_refused("a state command beside a live incremental run", out);
    }
    Rig::delivered_or_refused("the live run a state command met", &met.run);
    recovers(&rig, &[]);
}

/// The rig's seam under `state_reset_beside`: a run refused while the action beside it holds the run lease is left ungraded, whatever the action changed while that run was alive. A first run paused after its snapshot holds the lease, so the second is refused by code every time; the action removes the cursor row and waits for the first run.
#[test]
#[ignore = "live: requires docker compose postgres"]
fn a_run_refused_while_the_action_beside_it_holds_the_lease_is_left_ungraded_postgres() {
    let engine = SqlEngine::Pg;
    let (table, _guard) = seeded(engine, "sab_took_over");
    let rig = Shape::Incremental.staged(engine, engine.rig(&table));
    rig.run_ok();
    engine.insert(&table, N + 1..=N + 3, 170, Some(10));
    let marker = std::env::temp_dir().join(format!("rivet-took-over-{}", std::process::id()));
    let _ = std::fs::remove_file(&marker);
    let marker_env = marker.to_string_lossy().into_owned();
    let holder = rig.spawn_args_env(
        &[],
        &[
            ("RIVET_TEST_PAUSE_AT", "pg_after_snapshot_open:4000"),
            ("RIVET_TEST_PAUSE_MARKER", &marker_env),
        ],
    );
    let t0 = std::time::Instant::now();
    while !marker.exists() {
        assert!(
            t0.elapsed() < std::time::Duration::from_secs(60),
            "fixture: the first run never paused after its snapshot"
        );
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
    let met = rig.beside_a_live_run_it_may_refuse(
        &[],
        |_| true,
        move |r| {
            r.edit_state("DELETE FROM export_state WHERE export_name = '{export}'", 1);
            holder
                .wait_with_output()
                .expect("reap the run that holds the lease")
        },
        |held| held.status.success(),
    );
    let _ = std::fs::remove_file(&marker);
    let said = String::from_utf8_lossy(&met.run.stderr);
    assert!(
        said.contains("RIVET_STATE_RUN_IN_PROGRESS"),
        "premise: the run beside the held lease is refused by code\n{said}"
    );
    assert!(
        met.acted.status.success(),
        "the run that held the lease delivers\n{}",
        String::from_utf8_lossy(&met.acted.stderr)
    );
}

/// One command beside a live checkpointed run that continues a complete export: it delivers, refuses by code or fails verification; the run delivers or refuses by code; a run then delivers the source.
fn command_beside(engine: SqlEngine, tag: &str, command: &[&str]) {
    let (_table, rig, _guard) = live(engine, tag, Shape::RangeCheckpoint);
    command_beside_run(&rig, command);
}

/// [`command_beside`] a live run of `rig`.
fn command_beside_run(rig: &Rig, command: &[&str]) {
    let export = rig.export_name().to_string();
    let argv: Vec<&str> = command
        .iter()
        .map(|a| if *a == "{export}" { &export } else { *a })
        .collect();
    let met = rig.beside_a_run_that_waits(&[], 5, |r| r.cli(&argv));
    let what = format!("`rivet {}` beside a live run", command.join(" "));
    Rig::delivered_or_failed_loudly(&what, &met.acted);
    Rig::delivered_or_refused("the live run a command met", &met.run);
    recovers(rig, &[]);
}

/// `rivet repair --execute` beside a live checkpointed run held mid-export: refused by the run's lease; the run delivers or refuses by code; a run then delivers the source.
fn repair_beside_a_live_run(engine: SqlEngine) {
    let (table, rig, _guard) = live(engine, "sab_repair", Shape::RangeCheckpoint);
    let argv = ["repair", "--export", table.as_str(), "--execute"];
    let met = rig.beside_a_held_run(Rig::has_a_part, |r| r.cli(&argv));
    let what = "`rivet repair --execute` beside a live run";
    Rig::delivered_or_failed_loudly(what, &met.acted);
    let said = String::from_utf8_lossy(&met.acted.stderr);
    assert!(
        said.contains("RIVET_STATE_RUN_IN_PROGRESS"),
        "{what} was not refused by the run's lease (exit {:?})\n{said}",
        met.acted.status.code()
    );
    Rig::delivered_or_refused("the live run a command met", &met.run);
    recovers(&rig, &[]);
}

// kill_*: the process killed at a named point of each runner

/// Crash `rig`'s run at `point` (a fault hook of crates/rivet-core/src/test_hook.rs: a panic, or a hard exit of a parallel worker).
pub(crate) fn crashed_at(rig: &Rig, point: &str) {
    let crash = rig.run_with_env("RIVET_TEST_PANIC_AT", point);
    assert!(
        matches!(crash.status.code(), Some(101 | 70)),
        "fixture: the run crashes at `{point}`, it ended with {:?}\n{}",
        crash.status.code(),
        String::from_utf8_lossy(&crash.stderr)
    );
}

/// Between a crash at `point` and its recovery every state command answers, and `validate` passes or fails loudly.
fn state_answers(rig: &Rig, point: &str) {
    let export = rig.export_name().to_string();
    for argv in [
        vec!["state", "show"],
        vec!["state", "chunks", "--export", export.as_str()],
        vec!["state", "runs"],
    ] {
        let out = rig.cli(&argv);
        assert!(
            out.status.success(),
            "after a crash at `{point}` `rivet {}` did not answer\n{}",
            argv.join(" "),
            String::from_utf8_lossy(&out.stderr)
        );
    }
    rig.delivers_or_fails_loudly(&["validate"], &[]);
}

/// The process killed at each of `points` of a run in `shape`: the state commands answer, then a plain run delivers the source and the export validates.
fn killed_at(engine: SqlEngine, shape: Shape, points: &[&str]) {
    for point in points {
        let (_table, rig, _guard) = shaped(engine, "sab_killed", shape);
        crashed_at(&rig, point);
        state_answers(&rig, point);
        recovers(&rig, &[]);
        the_prefix_holds_each_declared_row_once(&rig, point);
    }
}

/// A reader that takes every file of the prefix after the recovery reads what the success manifests declare, and no row of the crashed run twice.
fn the_prefix_holds_each_declared_row_once(rig: &Rig, point: &str) {
    let declared: usize = rig.read_declared_parts().iter().map(|b| b.num_rows()).sum();
    let present = total_parquet_rows(&rig.out_dir());
    assert!(declared > 0, "nothing was declared after a kill at {point}");
    assert_eq!(
        present, declared,
        "after a kill at {point} the prefix holds {present} rows and its manifests declare {declared}"
    );
    rig.assert_every_part_records_its_checksums(&format!("after a kill at {point}"));
}

/// [`killed_at`] for a `mode: full` MongoDB export.
fn killed_at_mongo(points: &[&str]) {
    for point in points {
        let (rig, _guard) = mongo_rig("sab_killed");
        crashed_at(&rig, point);
        state_answers(&rig, point);
        recovers(&rig, &[]);
        the_prefix_holds_each_declared_row_once(&rig, point);
    }
}

/// After a crash and a source that moved on, `argv` delivers the source as it is now: each of its `rows` ids declared once, and a passing `validate`.
fn recovers_to_the_source_as_it_is(rig: &Rig, argv: &[&str], rows: i64) {
    let how = rig.delivers_or_refuses(argv, &[]);
    assert!(
        how == Survived::Delivered,
        "`rivet {}` after a crash and a source that moved on did not deliver it: {how:?}",
        argv.join(" ")
    );
    let ids = declared_ids(rig);
    assert!(
        ids == (1..=rows).collect::<Vec<_>>(),
        "`rivet {}` exited 0 over a success manifest declaring {} row(s) for {rows} source ids",
        argv.join(" "),
        ids.len()
    );
    ok(rig.cli(&["validate"]));
}

/// A checkpointed run in `shape` crashed at `point`, then three more source rows; `argv` continues it.
fn killed_then_source_grows(engine: SqlEngine, shape: Shape, point: &str, argv: &[&str]) {
    let (table, rig, _guard) = shaped(engine, "sab_grows", shape);
    crashed_at(&rig, point);
    engine.insert(&table, LIVE_ROWS + 1..=LIVE_ROWS + 3, 170, Some(10));
    recovers_to_the_source_as_it_is(&rig, argv, LIVE_ROWS + 3);
}

/// A parallel keyset run crashed as its last range committed, then three more source rows; `RERUN` continues it.
fn killed_at_the_last_range_then_source_grows(engine: SqlEngine) {
    let (table, rig, _guard) = shaped(engine, "sab_grows", Shape::KeysetCheckpointParallel);
    rig.crash_as_the_last_keyset_range_commits();
    engine.insert(&table, LIVE_ROWS + 1..=LIVE_ROWS + 3, 170, Some(10));
    recovers_to_the_source_as_it_is(&rig, RERUN, LIVE_ROWS + 3);
}

/// [`killed_at_the_last_range_then_source_grows`] whose committed ranges recorded no highest key, as a state written before `keyset_range.max_key` holds them.
fn killed_with_no_recorded_top_then_source_grows(engine: SqlEngine) {
    let (table, rig, _guard) = shaped(engine, "sab_top", Shape::KeysetCheckpointParallel);
    rig.crash_as_the_last_keyset_range_commits();
    let recorded = rig.state_count(
        "SELECT COUNT(*) FROM keyset_range WHERE export_name = '{export}' AND max_key IS NOT NULL",
    );
    assert!(
        recorded > 0,
        "fixture: no committed range recorded a highest key, so there is none to forget"
    );
    rig.edit_state(
        "UPDATE keyset_range SET max_key = NULL WHERE export_name = '{export}' AND max_key IS NOT NULL",
        u64::try_from(recorded).unwrap(),
    );
    engine.insert(&table, LIVE_ROWS + 1..=LIVE_ROWS + 3, 170, Some(10));
    recovers_to_the_source_as_it_is(&rig, RERUN, LIVE_ROWS + 3);
}

/// A range-checkpoint run of an empty table crashed after its one task completed, then `N` source rows; `argv` continues it.
fn killed_over_an_empty_table_then_source_fills(engine: SqlEngine, argv: &[&str]) {
    engine.alive();
    let (table, _guard) = engine.range_table("sab_fills");
    let rig = engine.staged(engine.rig(&table), "chunked", RANGE_CHECKPOINT);
    crashed_at(&rig, "after_chunk_complete:0");
    engine.insert(&table, 1..=N, 180, Some(10));
    recovers_to_the_source_as_it_is(&rig, argv, N);
}

/// The first `chunk_task` insert of a chunk run fails (a trigger in the SQLite state): the run fails loudly twice and leaves no unfinished chunk run; with the trigger dropped a run delivers the source.
fn chunk_run_open_fails(engine: SqlEngine) {
    if not_sqlite_state("a SQLite state one cell arms with a trigger") {
        return;
    }
    let (table, _guard) = seeded(engine, "sab_open");
    let rig = engine.staged(engine.rig(&table), "chunked", RANGE_CHECKPOINT);
    rig.run_ok();
    rig.edit_state(
        "CREATE TRIGGER sab_open_fails BEFORE INSERT ON chunk_task \
         BEGIN SELECT RAISE(FAIL, 'sabotage: the state does not take this row'); END",
        0,
    );
    for _ in 0..2 {
        let how = rig.delivers_or_fails_loudly(&["run"], &[]);
        assert!(
            matches!(how, Stopped::Failed(_)),
            "a run whose chunk tasks the state did not take exited 0"
        );
        rig.edit_state(
            "DELETE FROM chunk_run WHERE export_name = '{export}' AND status = 'in_progress'",
            0,
        );
    }
    rig.edit_state("DROP TRIGGER sab_open_fails", 0);
    recovers(&rig, &[]);
}

// edit_*: a config edited between two runs, with no reset

/// One edit of an export's config between two runs.
#[derive(Clone, Copy, Debug)]
enum ConfigEdit {
    DestinationPath,
    Format,
    Compression,
    Tuning,
    Exports,
}

impl ConfigEdit {
    /// The source rows added before the edited run of an incremental export, and the fewest parts that run writes for them.
    fn grows(self) -> (i64, usize) {
        match self {
            ConfigEdit::Tuning => (60, 2),
            ConfigEdit::DestinationPath
            | ConfigEdit::Format
            | ConfigEdit::Compression
            | ConfigEdit::Exports => (3, 1),
        }
    }
}

/// `rig` after `edit`; a moved destination is `fresh`.
fn edited(rig: Rig, edit: ConfigEdit, fresh: &std::path::Path) -> Rig {
    match edit {
        ConfigEdit::DestinationPath => rig.dest_path(fresh.to_path_buf()),
        ConfigEdit::Format => rig.with_format("csv"),
        ConfigEdit::Compression => rig.export_line("compression: gzip"),
        ConfigEdit::Tuning => rig
            .export_line("tuning: { batch_size: 2 }")
            .export_line("max_file_size: 1KB"),
        ConfigEdit::Exports => rig.without_other_exports(),
    }
}

/// After `edit` with no reset the run delivers the source: every one of `rows` source ids declared once where the config now points, and `validate` passes.
fn delivers_whole(rig: &Rig, edit: ConfigEdit, rows: i64) {
    let how = rig.delivers_or_refuses(RERUN, &[]);
    assert!(
        how == Survived::Delivered,
        "after {edit:?} was edited `rivet run` did not deliver the source: {how:?}"
    );
    let ids = declared_ids(rig);
    let distinct: std::collections::BTreeSet<i64> = ids.iter().copied().collect();
    assert!(
        ids == (1..=rows).collect::<Vec<_>>(),
        "after {edit:?} was edited `rivet run` exited 0 over a destination that declares {} row(s) and {} of {rows} source ids",
        ids.len(),
        distinct.len()
    );
    ok(rig.cli(&["validate"]));
}

/// An incremental export that ran once, then `edit` and more source rows: the run continues, in as many parts as the edit asks for.
fn edited_incremental(engine: SqlEngine, edit: ConfigEdit) {
    let (table, _guard) = seeded(engine, "sab_edit");
    let rig = Shape::Incremental.staged(engine, engine.rig(&table));
    rig.run_ok();
    let before = files_with_extension(&rig.out_dir(), "parquet").len();
    let (rows, parts) = edit.grows();
    engine.insert(&table, N + 1..=N + rows, 170, Some(10));
    let fresh = tempfile::tempdir().unwrap();
    let rig = edited(rig, edit, fresh.path());
    delivers_whole(&rig, edit, N + rows);
    let wrote = files_with_extension(&rig.out_dir(), "parquet").len() - before;
    assert!(
        wrote >= parts,
        "after {edit:?} was edited the run wrote {wrote} part(s) for {rows} rows, at least {parts} expected"
    );
}

/// An incremental export that ran once, a second export added beside it and later removed: the first continues through both edits and the second is delivered whole while it is there.
fn export_added_then_removed(engine: SqlEngine) {
    let (table, _guard) = seeded(engine, "sab_edit");
    let (other, _other_guard) = seeded(engine, "sab_edit_b");
    let rig = Shape::Incremental.staged(engine, engine.rig(&table));
    rig.run_ok();
    engine.insert(&table, N + 1..=N + 3, 170, Some(10));
    let rig = rig.also_batch_export(&other, &other, "full");
    ok(rig.run());
    assert_eq!(declared_ids(&rig), (1..=N + 3).collect::<Vec<_>>());
    let added = files_with_extension(&rig.out_dir_for(&other), "parquet");
    assert_eq!(
        read_ids(&rig.out_dir_for(&other)),
        (1..=N).collect::<Vec<_>>()
    );

    engine.insert(&table, N + 4..=N + 6, 170, Some(10));
    engine.insert(&other, N + 1..=N + 3, 170, Some(10));
    let out = rig.out_dir_for(&other);
    let rig = rig.without_other_exports();
    delivers_whole(&rig, ConfigEdit::Exports, N + 6);
    assert_eq!(files_with_extension(&out, "parquet"), added);
}

/// A table with its guard, the warehouse it is loaded into and the rig of its export.
type Loaded = (String, Box<dyn std::any::Any>, Warehouse, Rig);

/// A table of `e` with a 64-bit `id` and an integer `v` of type `value`, and an export of its `id, v` whose first run is loaded into a ClickHouse database.
fn loaded_once(e: SqlEngine, value: &str, (mode, lines, by_query): Logged) -> Option<Loaded> {
    WarehouseKind::ClickHouse.needs_source::<()>(e.source_type());
    let w = Warehouse::of(WarehouseKind::ClickHouse, "sabcol")?;
    let (id, v) = (e.col("id"), e.col("v"));
    let (table, guard) = e.create(
        "sab_col",
        &format!("{id} {} PRIMARY KEY, {v} {value}", e.int64()),
    );
    let rig = e.rig(&table).restage(mode, lines);
    let rig = match by_query {
        true => rig.query(&format!("SELECT {id}, {v} FROM {table}")),
        false => rig,
    };
    let rig = w.shape(rig, "id");
    add_rows(e, &table, 1..=10, "");
    rig.run_ok();
    w.load(&rig);
    Some((table, guard, w, rig))
}

/// [`loaded_once`], and a second loaded run, after which ClickHouse holds a change log.
fn logged_in_the_warehouse(e: SqlEngine, value: &str, pipeline: Logged) -> Option<Loaded> {
    let (table, guard, w, rig) = loaded_once(e, value, pipeline)?;
    add_rows(e, &table, 11..=13, "");
    rig.run_ok();
    w.load(&rig);
    assert_eq!(
        w.loaded_pairs(&table, "id", "v", true),
        (1..=13).map(|g| (g, g)).collect::<Vec<_>>(),
        "before the edit ClickHouse holds the source"
    );
    Some((table, guard, w, rig))
}

/// Insert rows `(id, id)` for `ids` into `table`, each with `id * 10` in the column `extra` when one is named.
fn add_rows(e: SqlEngine, table: &str, ids: std::ops::RangeInclusive<i64>, extra: &str) {
    let (id, v) = (e.col("id"), e.col("v"));
    match extra.is_empty() {
        true => e.insert_rows(table, &format!("{id}, {v}"), ids, |g| format!("({g}, {g})")),
        false => e.insert_rows(table, &format!("{id}, {v}, {extra}"), ids, |g| {
            format!("({g}, {g}, {g}0)")
        }),
    }
}

/// An incremental export by column list into ClickHouse: a column the source gains lands once the query names it, a column the source drops stops the run until the query forgets it, and the loaded rows stay the source's.
fn query_column_added_then_removed(e: SqlEngine) {
    let Some((table, _guard, w, rig)) = logged_in_the_warehouse(e, e.int64(), BY_CURSOR) else {
        return;
    };
    let (id, v, extra) = (e.col("id"), e.col("v"), e.col("extra"));
    let source = || e.id_v_pairs(&table);
    let loaded = || w.loaded_pairs(&table, "id", "v", true);

    e.exec(&format!("ALTER TABLE {table} ADD {extra} {}", e.int64()));
    add_rows(e, &table, 14..=16, "");
    rig.run_ok();
    w.load(&rig);
    assert_eq!(
        loaded(),
        source(),
        "a column the query does not name changes nothing"
    );

    let rig = rig.query(&format!("SELECT {id}, {v}, {extra} FROM {table}"));
    add_rows(e, &table, 17..=19, &extra);
    rig.run_ok();
    w.load(&rig);
    assert_eq!(
        loaded(),
        source(),
        "the rows after the query named the column"
    );
    let landed: Vec<(i64, i64)> = (1..=19)
        .map(|g| (g, if g < 17 { -1 } else { g * 10 }))
        .collect();
    assert_eq!(
        w.loaded_pairs(&table, "id", "ifNull(extra, -1)", true),
        landed,
        "the new column holds the values of the rows exported since the query named it"
    );

    e.exec(&format!("ALTER TABLE {table} DROP COLUMN {extra}"));
    add_rows(e, &table, 20..=22, "");
    let staged = rig.fake_gcs_destination_names();
    let out = rig.run();
    assert!(
        !out.status.success(),
        "a run whose query names a dropped column must fail"
    );
    assert_eq!(
        rig.fake_gcs_destination_names(),
        staged,
        "a failed run stages nothing"
    );

    let rig = rig.query(&format!("SELECT {id}, {v} FROM {table}"));
    rig.run_ok();
    w.load(&rig);
    assert_eq!(
        loaded(),
        source(),
        "the rows after the query forgot the column"
    );
}

/// `rig` loads into `w`, then twice over: `change` gives every source row another value under its old cursor value, `state reset` has the next run read the table again, and the view of `table` serves the values `source` holds, before and after ClickHouse merges the log, and after a further delta that `grow` adds.
fn equal_cursor_serves_the_newest(
    w: &Warehouse,
    rig: &Rig,
    (table, key, value): (&str, &str, &str),
    change: &dyn Fn(i64),
    grow: &dyn Fn(),
    source: &dyn Fn() -> Vec<(i64, i64)>,
) {
    let serves_the_source = |when: &str| {
        w.load(rig);
        let held = || w.loaded_pairs(table, key, value, true);
        assert_eq!(held(), source(), "{when}");
        w.merge_change_log(table);
        assert_eq!(held(), source(), "{when}, once ClickHouse merged the log");
    };
    let reads_the_table_again = |version: i64| {
        change(version);
        ok(rig.cli(&["state", "reset", "--export", rig.export_name()]));
        rig.run_ok();
    };
    rig.run_ok();
    w.load(rig);
    reads_the_table_again(1);
    serves_the_source("after a whole pass over the log");
    reads_the_table_again(2);
    reads_the_table_again(3);
    serves_the_source("after two whole passes landed by one load");
    grow();
    rig.run_ok();
    serves_the_source("after a delta that follows the whole passes");
}

/// The sabotage row `equal_cursor_versions_clickhouse` on the source `kind`.
fn a_row_read_again_at_an_equal_cursor_replaces_the_loaded_one(kind: SourceType) {
    WarehouseKind::ClickHouse.needs_source::<()>(kind);
    let w = Warehouse::of(WarehouseKind::ClickHouse, "sabtie").expect("the stand's ClickHouse");
    match LiveSource::of(kind) {
        LiveSource::Sql(e) => {
            for (mode, lines) in [
                ("incremental", &["cursor_column: id"][..]),
                ("chunked", KEYSET_INCREMENTAL),
            ] {
                let (id, v) = (e.col("id"), e.col("v"));
                let columns = format!("{id} {} PRIMARY KEY, {v} {}", e.int64(), e.int64());
                let (table, _guard) = e.create("sab_tie", &columns);
                add_rows(e, &table, 1..=10, "");
                let rig = w.shape(e.rig(&table).restage(mode, lines), "id");
                equal_cursor_serves_the_newest(
                    &w,
                    &rig,
                    (&table, "id", "v"),
                    &|_| e.exec(&format!("UPDATE {table} SET {v} = {v} + 100")),
                    &|| add_rows(e, &table, 11..=13, ""),
                    &|| e.id_v_pairs(&table),
                );
            }
        }
        LiveSource::Mongo => {
            let db = unique_name("sab_tie");
            let m = MongoTest::connect(MONGO_PORT, &db);
            m.seed_string_id("t", 10);
            let rig = Rig::mongo_batch("t")
                .source_url(&MongoTest::url(MONGO_PORT, &db))
                .mongo("page_size: 3, resume: true");
            let value = std::cell::Cell::new(0);
            let write = |q: mongodb::bson::Document, v: i64| {
                let update = mongodb::bson::doc! {
                    "q": q, "u": { "$set": { "v": v } }, "multi": true, "upsert": true
                };
                m.run_command_on(
                    &db,
                    mongodb::bson::doc! { "update": "t", "updates": [update] },
                )
                .expect("another value in the documents");
            };
            equal_cursor_serves_the_newest(
                &w,
                &w.shape(rig, "_id"),
                (
                    "t",
                    "toInt64(substring(_id, 5))",
                    "JSONExtractInt(toString(document), 'v')",
                ),
                &|version| {
                    write(mongodb::bson::doc! {}, version * 100);
                    value.set(version * 100);
                },
                &|| write(mongodb::bson::doc! { "_id": "sku-00011" }, 11),
                &|| {
                    let served = |g| if value.get() == 0 { g } else { value.get() };
                    let grown = (m.count("t") > 10).then_some((11, 11));
                    (1..=10).map(|g| (g, served(g))).chain(grown).collect()
                },
            );
            m.drop_database();
        }
    }
}

/// An incremental export into ClickHouse, already `loaded`, whose source column is widened from 32 to 64 bits: the load is refused by code on every attempt, `rivet validate` leaves the refusal, and the `ALTER TABLE` the refusal prints, run as printed, lets the load deliver the source.
fn source_column_widened(e: SqlEngine, loaded: Option<Loaded>) {
    let Some((table, _guard, w, mut rig)) = loaded else {
        return;
    };
    let (id, v) = (e.col("id"), e.col("v"));
    e.widen_to_int64(&table, &v);
    e.insert_rows(&table, &format!("{id}, {v}"), 14..=14, |g| {
        format!("({g}, 5000000000)")
    });
    rig.run_ok();
    let before = w.fingerprint(&rig, &table);
    let out = rig.cli_env(&["load"], &w.load_envs());
    assert_refused(&out, WIDENED);
    let said = String::from_utf8_lossy(&out.stderr).into_owned();
    assert_eq!(
        w.fingerprint(&rig, &table),
        before,
        "a refused load touches no warehouse object"
    );
    let remedy = said
        .split_once("widen it with `")
        .and_then(|(_, rest)| rest.split_once("` (not possible"))
        .unwrap_or_else(|| {
            panic!("the refusal prints the statement that widens the column:\n{said}")
        })
        .0
        .to_string();

    rig.refuses_twice_and_walks_out(
        &["load"],
        &w.load_envs(),
        WIDENED,
        vec![
            Remedy::wrong(
                "checks the staged files with `rivet validate`",
                Then::Refuses(WIDENED),
                |r| ok(r.cli(&["validate"])),
            ),
            Remedy::new("widen it with `ALTER TABLE", Then::DeliversTheSource, |r| {
                assert_eq!(
                    w.fingerprint(r, &table),
                    before,
                    "no refused load touched a warehouse object"
                );
                clickhouse_run_sql_json(&remedy);
            })
            .in_place(),
        ],
    );
    assert_eq!(
        w.loaded_pairs(&table, "id", "v", true),
        e.id_v_pairs(&table),
        "after the printed statement the load delivers the source"
    );
}

/// A full export that ran once, then another destination path: the next run is a full pass delivered there.
fn edited_full(kind: SourceType) {
    let seeded = seeded_full(kind, N);
    seeded.rig.run_ok();
    let fresh = tempfile::tempdir().unwrap();
    let rig = seeded.rig.dest_path(fresh.path().to_path_buf());
    let how = rig.delivers_or_refuses(RERUN, &[]);
    assert!(
        how == Survived::Delivered,
        "after the destination path was edited `rivet run` did not deliver the source: {how:?}"
    );
    assert_eq!(declared_keys(&rig, seeded.key), (1..=N).collect::<Vec<_>>());
    ok(rig.cli(&["validate"]));
}

/// An unfinished range-checkpoint run, then `edit` (a moved destination): the run delivers the source.
fn edited_unfinished(engine: SqlEngine, edit: ConfigEdit) {
    let (_table, rig, _guard) = interrupted(engine, "sab_edit");
    let fresh = tempfile::tempdir().unwrap();
    let rig = edited(rig, edit, fresh.path());
    delivers_whole(&rig, edit, N);
}

/// Refuse `rig`'s run twice with RIVET_STATE_CURSOR_DESTINATION_MISMATCH after `edit` of an export that delivered to `first`, then walk out: the edit undone continues, `state reset` (over an emptied destination when the full pass lands where the old parts are) delivers the source, and neither `state reset-chunks` nor `state accept` lifts it.
fn walks_out_of_a_cursor_destination_mismatch(
    rig: &mut Rig,
    edit: ConfigEdit,
    first: &std::path::Path,
) {
    let export = rig.export_name().to_string();
    let refused = Refused::by_code("RIVET_STATE_CURSOR_DESTINATION_MISMATCH", 5);
    let (restore, reset) = match edit {
        ConfigEdit::Format => (
            "restore the destination and format the export had to continue",
            "empty that location first if the full pass lands in it too",
        ),
        ConfigEdit::DestinationPath
        | ConfigEdit::Compression
        | ConfigEdit::Tuning
        | ConfigEdit::Exports => (
            "restore the destination and format the export had to continue",
            "starts over with a full pass delivered to",
        ),
    };
    rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        refused,
        vec![
            Remedy::new(restore, Then::DeliversTheSource, |r| {
                r.rebuilt(|r| r.with_format("parquet").dest_path(first.to_path_buf()))
            }),
            Remedy::new(reset, Then::DeliversTheSource, |r| {
                if matches!(edit, ConfigEdit::Format) {
                    std::fs::remove_dir_all(r.out_dir()).expect("empty the destination");
                    std::fs::create_dir_all(r.out_dir()).expect("the destination directory");
                }
                state(r, "reset", &export);
            }),
            Remedy::wrong(
                "runs `rivet state reset-chunks`, the sibling of the command the text names",
                Then::Refuses(refused),
                |r| state(r, "reset-chunks", &export),
            ),
            Remedy::wrong(
                "runs `rivet state accept`, which keeps a cursor under an edited query",
                Then::Refuses(refused),
                |r| state(r, "accept", &export),
            ),
        ],
    );
}

/// An export of the source `kind` that continues from its stored progress: its rig over ids `1..=N`, its source URL, how its source grows by ids, and its drop guard; MongoDB's is a `resume: true` export, which continues from a stored `_id`.
pub(crate) struct Continuing {
    pub(crate) rig: Rig,
    url: String,
    pub(crate) grow: Box<dyn Fn(std::ops::RangeInclusive<i64>)>,
    /// Deletes the rows of these ids.
    cut: Box<dyn Fn(std::ops::RangeInclusive<i64>)>,
    _guard: Box<dyn std::any::Any>,
}

/// Delete the rows of `ids` from `table`.
fn cut(engine: SqlEngine, table: &str, ids: std::ops::RangeInclusive<i64>) {
    let (lo, hi) = ids.into_inner();
    engine.exec(&format!(
        "DELETE FROM {table} WHERE id BETWEEN {lo} AND {hi}"
    ));
}

/// [`Continuing`] of the source `kind` under `tag`.
pub(crate) fn continuing(kind: SourceType, tag: &str) -> Continuing {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            let (table, guard) = seeded(engine, tag);
            let from = table.clone();
            Continuing {
                cut: Box::new(move |ids| cut(engine, &from, ids)),
                rig: Shape::Incremental.staged(engine, engine.rig(&table)),
                url: engine.url().to_string(),
                grow: Box::new(move |ids| engine.insert(&table, ids, 170, Some(10))),
                _guard: guard,
            }
        }
        LiveSource::Mongo => {
            let _mongo = needs::<Mongo>();
            let db = unique_name(tag);
            let guard = MongoDbGuard {
                port: MONGO_PORT,
                db: db.clone(),
            };
            let mongo = MongoTest::connect(MONGO_PORT, &db);
            mongo.seed_int_id("t", N);
            let url = MongoTest::url(MONGO_PORT, &db);
            let same = MongoTest::connect(MONGO_PORT, &db);
            Continuing {
                cut: Box::new(move |ids| ids.for_each(|id| same.delete_one("t", id))),
                rig: Rig::mongo_batch("t")
                    .source_url(&url)
                    .mongo("page_size: 4, resume: true"),
                url,
                grow: Box::new(move |ids| {
                    for id in ids {
                        mongo.upsert_set("t", id, "v", "new");
                    }
                }),
                _guard: Box::new(guard),
            }
        }
    }
}

/// RIVET_STATE_CURSOR_DESTINATION_MISMATCH: an export of the source `kind` that ran once, then `edit` (its destination moved, or its format changed in place) and three more source rows.
fn cursor_destination_mismatch(kind: SourceType, edit: ConfigEdit) {
    let source = continuing(kind, "sab_edit");
    let (first, second) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let rig = source.rig.dest_path(first.path().to_path_buf());
    rig.run_ok();
    (source.grow)(N + 1..=N + 3);
    let mut rig = edited(rig, edit, second.path());
    walks_out_of_a_cursor_destination_mismatch(&mut rig, edit, first.path());
}

/// The parts `rig` has delivered so far.
fn parts_so_far(rig: &Rig) -> Vec<std::path::PathBuf> {
    std::fs::read_dir(rig.out_dir())
        .expect("the destination")
        .map(|entry| entry.expect("an entry").path())
        .filter(|path| path.extension().is_some_and(|e| e == "parquet"))
        .collect()
}

/// `parts`, delivered before `rivet state accept` and lost after the run that followed it, are missed by `validate` and read again by `--resume`.
fn parts_lost_after_the_acceptance_are_read_again(
    rig: &Rig,
    parts: &[std::path::PathBuf],
    env: &[(&str, &str)],
) {
    ok(rig.run_args_env(&[], env));
    assert!(!parts.is_empty(), "fixture: a part delivered before");
    for part in parts {
        std::fs::remove_file(part).expect("lose the part");
    }
    let checked = rig.cli_env(&["validate"], env);
    assert_eq!(checked.status.code(), Some(3), "validate misses the part");
    ok(rig.run_args_env(&["--resume"], env));
}

/// Refuse `rig`'s run twice with RIVET_STATE_CURSOR_SOURCE_RESPELLED, then walk out: `state accept` continues from the moved progress, `state accept` then `state reset` over an emptied destination delivers the source whole, a destination of its own delivers it whole, and neither `state reset` nor `state reset-chunks` lifts the refusal.
fn walks_out_of_a_respelled_source(rig: &mut Rig) {
    let export = rig.export_name().to_string();
    let refused = Refused::by_code("RIVET_STATE_CURSOR_SOURCE_RESPELLED", 5);
    let fresh = tempfile::tempdir().unwrap();
    rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        refused,
        vec![
            Remedy::new("moves the progress from", Then::DeliversTheSource, |r| {
                let delivered = parts_so_far(r);
                state(r, "accept", &export);
                parts_lost_after_the_acceptance_are_read_again(r, &delivered, &[]);
            }),
            Remedy::new(
                &format!(
                    "`rivet state accept` followed by `rivet state reset -c <config> --export {export}` starts"
                ),
                Then::DeliversTheSource,
                |r| {
                    state(r, "accept", &export);
                    state(r, "reset", &export);
                    std::fs::remove_dir_all(r.out_dir()).expect("empty the destination");
                    std::fs::create_dir_all(r.out_dir()).expect("the destination directory");
                },
            ),
            Remedy::new(
                "or point this export at a destination of its own",
                Then::DeliversTheSource,
                |r| r.rebuilt(|r| r.dest_path(fresh.path().to_path_buf())),
            ),
            Remedy::wrong(
                "runs `rivet state reset`, which clears only the progress under the source the config names now",
                Then::Refuses(refused),
                |r| state(r, "reset", &export),
            ),
            Remedy::wrong(
                "runs `rivet state reset-chunks`, the sibling of the command the text names",
                Then::Refuses(refused),
                |r| state(r, "reset-chunks", &export),
            ),
        ],
    );
}

/// RIVET_STATE_CURSOR_SOURCE_RESPELLED: an export of the source `kind` that ran once against `127.0.0.1`, then the same server reached through a forwarder on another loopback port and three more source rows.
fn an_incremental_export_reached_under_another_host_spelling_is_refused_and_walked_out(
    kind: SourceType,
) {
    let source = continuing(kind, "sab_respell");
    source.rig.run_ok();
    (source.grow)(N + 1..=N + 3);
    let (_forward, url) = respelled_source(&source.url);
    let mut rig = source.rig.source_url(&url);
    walks_out_of_a_respelled_source(&mut rig);
}

/// RIVET_STATE_CURSOR_SOURCE_RESPELLED: a checkpointed run of the source `kind` (range chunks and keyset; MongoDB: `resume: true`) killed against `127.0.0.1`, then the same server reached through a forwarder on another loopback port.
fn an_interrupted_run_reached_under_another_host_spelling_is_refused_and_walked_out(
    kind: SourceType,
) {
    const AFTER_A_PAGE: &str = "after_keyset_page:1";
    let killed: Vec<(Rig, String, Box<dyn std::any::Any>)> = match LiveSource::of(kind) {
        LiveSource::Sql(engine) => [
            (Shape::RangeCheckpoint, "after_chunk_complete:1"),
            (Shape::KeysetCheckpoint, AFTER_A_PAGE),
        ]
        .into_iter()
        .map(|(shape, at)| {
            let (_, rig, guard) = shaped(engine, "sab_respell_run", shape);
            rig.run_with_env("RIVET_TEST_PANIC_AT", at);
            (rig, engine.url().to_string(), guard)
        })
        .collect(),
        LiveSource::Mongo => {
            let source = continuing(kind, "sab_respell_run");
            source.rig.run_with_env("RIVET_TEST_PANIC_AT", AFTER_A_PAGE);
            vec![(source.rig, source.url, source._guard)]
        }
    };
    for (rig, url, _guard) in killed {
        assert!(rig.has_a_part(), "fixture: the killed run left a part");
        let (_forward, url) = respelled_source(&url);
        walks_out_of_a_respelled_source(&mut rig.source_url(&url));
    }
}

/// Refuse `rig`'s run twice with RIVET_STATE_EXPORT_RENAMED, then walk out: `state accept` continues from the moved progress, the old name `old` put back continues, `state accept` then `state reset` over an emptied destination and a destination of its own deliver the source whole, and neither `state reset` nor `state reset-chunks` lifts the refusal.
fn walks_out_of_a_rename(rig: &mut Rig, old: &str) {
    let export = rig.export_name().to_string();
    let refused = Refused::by_code("RIVET_STATE_EXPORT_RENAMED", 5);
    let fresh = tempfile::tempdir().unwrap();
    rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        refused,
        vec![
            Remedy::new("moves the progress from", Then::DeliversTheSource, |r| {
                state(r, "accept", &export)
            }),
            Remedy::new(
                "or put the old name back",
                Then::DeliversTheSource,
                |r| r.rebuilt(|r| r.export_named(old)),
            ),
            Remedy::new(
                &format!(
                    "`rivet state accept` followed by `rivet state reset -c <config> --export {export}`"
                ),
                Then::DeliversTheSource,
                |r| {
                    state(r, "accept", &export);
                    state(r, "reset", &export);
                    std::fs::remove_dir_all(r.out_dir()).expect("empty the destination");
                    std::fs::create_dir_all(r.out_dir()).expect("the destination directory");
                },
            ),
            Remedy::new(
                "give it a destination of its own",
                Then::DeliversTheSource,
                |r| r.rebuilt(|r| r.dest_path(fresh.path().to_path_buf())),
            ),
            Remedy::wrong(
                "runs `rivet state reset`, which clears only the progress of the new name",
                Then::Refuses(refused),
                |r| state(r, "reset", &export),
            ),
            Remedy::wrong(
                "runs `rivet state reset-chunks`, the sibling of the command the text names",
                Then::Refuses(refused),
                |r| state(r, "reset-chunks", &export),
            ),
        ],
    );
}

/// Every one of the first `N + 3` rows is in the parts of `rig` once.
fn holds_each_row_once(rig: &Rig) {
    let all = usize::try_from(N + 3).expect("a row count");
    assert_eq!(rows_delivered(rig), all, "every row once");
}

/// Kill `rig`'s run after its file is delivered and before the run is closed.
fn dies_with_its_file_delivered(rig: &Rig, env: &[(&str, &str)]) {
    let before = parts_so_far(rig).len();
    let dies = [env, &[("RIVET_TEST_PANIC_AT", "after_manifest_update")]].concat();
    rig.run_args_env(&[], &dies);
    assert!(
        parts_so_far(rig).len() > before,
        "fixture: a dead run's part"
    );
}

/// RIVET_STATE_EXPORT_RENAMED: an export of the source `kind` that ran once and then died with its file delivered, then only its name edited; on a SQL engine a `keyset_incremental` export is refused the same way.
fn a_renamed_export_is_refused_and_walked_out(kind: SourceType) {
    let source = continuing(kind, "sab_rename");
    source.rig.run_ok();
    (source.grow)(N + 1..=N + 3);
    dies_with_its_file_delivered(&source.rig, &[]);
    let old = source.rig.export_name().to_string();
    let mut rig = source.rig.export_named(&format!("{old}_v2"));
    walks_out_of_a_rename(&mut rig, &old);
    if kind == SourceType::Mongo {
        return;
    }
    let engine = sql(kind);
    let (table, _guard) = seeded(engine, "sab_rename_ks");
    let rig = engine.staged(engine.rig(&table), "chunked", KEYSET_INCREMENTAL);
    rig.run_ok();
    engine.insert(&table, N + 1..=N + 3, 170, Some(10));
    dies_with_its_file_delivered(&rig, &[]);
    let renamed = format!("{}_v2", rig.export_name());
    let rig = rig.export_named(&renamed);
    let refused = Refused::by_code("RIVET_STATE_EXPORT_RENAMED", 5);
    assert_refused(&rig.run(), refused);
    state(&rig, "accept", &renamed);
    rig.run_ok();
    holds_each_row_once(&rig);
    plan_and_apply_of_a_renamed_export_are_refused_until_the_progress_is_accepted(engine);
}

/// Refuse `rig`'s run twice with RIVET_STATE_CURSOR_PAST_SOURCE, then walk out: `state reset` over an emptied destination and the export under another name and destination deliver the source whole, and `state reset-chunks` leaves the refusal.
fn walks_out_of_a_refilled_source(rig: &mut Rig) {
    let export = rig.export_name().to_string();
    let refused = Refused::by_code("RIVET_STATE_CURSOR_PAST_SOURCE", 5);
    let fresh = tempfile::tempdir().unwrap();
    rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        refused,
        vec![
            Remedy::new(
                &format!("`rivet state reset -c <config> --export {export}` starts over"),
                Then::DeliversTheSource,
                |r| {
                    state(r, "reset", &export);
                    std::fs::remove_dir_all(r.out_dir()).expect("empty the destination");
                    std::fs::create_dir_all(r.out_dir()).expect("the destination directory");
                },
            ),
            Remedy::new(
                "give the export another name, a destination",
                Then::DeliversTheSource,
                |r| {
                    r.rebuilt(|r| {
                        r.export_named(&format!("{export}_v2"))
                            .dest_path(fresh.path().to_path_buf())
                    })
                },
            ),
            Remedy::wrong(
                "runs `rivet state reset-chunks`, the sibling of the command the text names",
                Then::Refuses(refused),
                |r| state(r, "reset-chunks", &export),
            ),
        ],
    );
}

/// The rows the parts of `rig` hold.
fn rows_delivered(rig: &Rig) -> usize {
    let parts = read_all_parts(&rig.out_dir());
    parts.iter().map(|batch| batch.num_rows()).sum()
}

/// RIVET_STATE_CURSOR_PAST_SOURCE: an export that ran twice, the second time over an unchanged source, then its three newest rows deleted: refused, and `state accept` moves the cursor back so that rows added after the newest one left are delivered; with every row gone `state accept` is refused too. The same on a SQL engine for `keyset_incremental`.
fn a_source_whose_newest_rows_are_gone_is_refused_and_walked_out(kind: SourceType) {
    let source = continuing(kind, "sab_refill");
    let mut rig = source.rig;
    rig.run_ok();
    rig.run_ok();
    (source.cut)(N - 2..=N);
    walks_out_of_a_refilled_source(&mut rig);
    accepts_the_newest_row_left(&rig, &*source.grow, &*source.cut);
    if kind == SourceType::Mongo {
        return;
    }
    let engine = sql(kind);
    let (table, _guard) = seeded(engine, "sab_refill_ks");
    let rig = engine.staged(engine.rig(&table), "chunked", KEYSET_INCREMENTAL);
    rig.run_ok();
    rig.run_ok();
    cut(engine, &table, N - 2..=N);
    accepts_the_newest_row_left(
        &rig,
        &|ids| engine.insert(&table, ids, 170, Some(10)),
        &|ids| cut(engine, &table, ids),
    );
}

/// The way back of a `rig` whose three newest source rows are gone: `state accept`, a quiet run, and the ids used again delivered once more; a part lost from before the move is warned of; an emptied source is refused by the run and by `state accept`.
fn accepts_the_newest_row_left(
    rig: &Rig,
    grow: &dyn Fn(std::ops::RangeInclusive<i64>),
    cut: &dyn Fn(std::ops::RangeInclusive<i64>),
) {
    let refused = Refused::by_code("RIVET_STATE_CURSOR_PAST_SOURCE", 5);
    let before = rows_delivered(rig);
    assert_refused(&rig.run(), refused);
    state(rig, "accept", rig.export_name());
    rig.run_ok();
    assert_eq!(rows_delivered(rig), before, "nothing below the cursor");
    let earlier = parts_so_far(rig);
    grow(N - 2..=N + 1);
    rig.run_ok();
    assert_eq!(
        rows_delivered(rig),
        before + 4,
        "the rows after the newest one left"
    );
    let warns = |asked: &[&str]| {
        let stops = [("RIVET_TEST_PANIC_AT", "after_source_read")];
        let said = String::from_utf8_lossy(&rig.cli_env(asked, &stops).stderr).into_owned();
        said.contains("cannot tell whether a later run delivered their rows")
    };
    let asked = [&["validate"][..], &["run", "--resume"]];
    assert_eq!(asked.map(warns), [false, false], "every file is there");
    let aside = |part: &std::path::Path| part.with_extension("aside");
    for part in &earlier {
        std::fs::rename(part, aside(part)).expect("lose the part");
    }
    assert_eq!(asked.map(warns), [true, true], "a part is gone");
    for part in &earlier {
        std::fs::rename(aside(part), part).expect("put the part back");
    }
    rig.run_ok();
    cut(1..=N + 1);
    assert_refused(&rig.run(), refused);
    let accept = rig.cli_env(&["state", "accept", "--export", rig.export_name()], &[]);
    assert_refused(&accept, refused);
}

/// The state database file of `rig`.
pub(crate) fn state_file(rig: &Rig) -> std::path::PathBuf {
    rig.config_path().with_file_name(".rivet_state.db")
}

/// Refuse `rig`'s run twice with RIVET_STATE_PROGRESS_LOST, then walk out: the state database put back from `kept` continues, `state accept` continues from the manifest's cursor, an emptied destination and a destination of its own deliver the source whole, and neither `state reset` nor `state reset-chunks` lifts the refusal.
fn walks_out_of_a_lost_state(rig: &mut Rig, kept: &std::path::Path) {
    let export = rig.export_name().to_string();
    let refused = Refused::by_code("RIVET_STATE_PROGRESS_LOST", 5);
    let fresh = tempfile::tempdir().unwrap();
    rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        refused,
        vec![
            Remedy::new(
                "put back the state database that run wrote",
                Then::DeliversTheSource,
                |r| {
                    std::fs::copy(kept, state_file(r)).expect("the state put back");
                },
            ),
            Remedy::new("takes cursor", Then::DeliversTheSource, |r| {
                state(r, "accept", &export)
            }),
            Remedy::new(
                "To start over with a full pass, empty",
                Then::DeliversTheSource,
                |r| {
                    std::fs::remove_dir_all(r.out_dir()).expect("empty the destination");
                    std::fs::create_dir_all(r.out_dir()).expect("the destination directory");
                },
            ),
            Remedy::new(
                "give the export a destination of its own",
                Then::DeliversTheSource,
                |r| r.rebuilt(|r| r.dest_path(fresh.path().to_path_buf())),
            ),
            Remedy::wrong(
                "runs `rivet state reset`, which has nothing to clear",
                Then::Refuses(refused),
                |r| state(r, "reset", &export),
            ),
            Remedy::wrong(
                "runs `rivet state reset-chunks`, which has nothing to clear",
                Then::Refuses(refused),
                |r| state(r, "reset-chunks", &export),
            ),
        ],
    );
}

/// RIVET_STATE_PROGRESS_LOST: an export of the source `kind` that ran twice, the second time with no new row, then its state database deleted and three more source rows; on a SQL engine a `keyset_incremental` export is refused the same way.
fn an_export_whose_state_was_lost_is_refused_and_walked_out(kind: SourceType) {
    if state_url_under_test().is_some() {
        skip_live("the state database of this test is a file it deletes");
        return;
    }
    let source = continuing(kind, "sab_lost");
    source.rig.run_ok();
    source.rig.run_ok();
    (source.grow)(N + 1..=N + 3);
    let aside = tempfile::tempdir().unwrap();
    let kept = aside.path().join("state.db");
    let mut rig = source.rig;
    std::fs::rename(state_file(&rig), &kept).expect("lose the state");
    walks_out_of_a_lost_state(&mut rig, &kept);
    if kind == SourceType::Mongo {
        return;
    }
    let engine = sql(kind);
    let (table, _guard) = seeded(engine, "sab_lost_ks");
    let rig = engine.staged(engine.rig(&table), "chunked", KEYSET_INCREMENTAL);
    rig.run_ok();
    engine.insert(&table, N + 1..=N + 3, 170, Some(10));
    std::fs::remove_file(state_file(&rig)).expect("lose the state");
    let refused = Refused::by_code("RIVET_STATE_PROGRESS_LOST", 5);
    assert_refused(&rig.run(), refused);
    state(&rig, "accept", rig.export_name());
    rig.run_ok();
}

/// RIVET_STATE_CURSOR_DESTINATION_MISMATCH across stores: an incremental export that delivered to a local directory, then its destination is an S3 bucket; `state reset-chunks` leaves the refusal and `state reset` delivers the source into the bucket.
fn cursor_destination_moved_to_another_store() {
    let (_pg, minio) = needs::<(Postgres, Minio)>();
    let engine = SqlEngine::Pg;
    let (table, _guard) = seeded(engine, "sab_store");
    let first = tempfile::tempdir().unwrap();
    let rig = Shape::Incremental
        .staged(engine, engine.rig(&table))
        .dest_path(first.path().to_path_buf());
    rig.run_ok();
    engine.insert(&table, N + 1..=N + 3, 170, Some(10));
    let bucket = unique_name("sab-store").replace('_', "-");
    ensure_minio_bucket(&bucket);
    let envs = [
        ("RIVET_TEST_MINIO_AK", MINIO_ACCESS_KEY),
        ("RIVET_TEST_MINIO_SK", MINIO_SECRET_KEY),
        ("AWS_EC2_METADATA_DISABLED", "true"),
    ];
    let mut rig = rig.dest_s3(&bucket, "p", &minio.url());
    let refused = Refused::by_code("RIVET_STATE_CURSOR_DESTINATION_MISMATCH", 5);
    rig.refuses_twice_and_walks_out(
        &["run"],
        &envs,
        refused,
        vec![
            Remedy::wrong(
                "runs `rivet state reset-chunks`, the sibling of the command the text names",
                Then::Refuses(refused),
                |r| state(r, "reset-chunks", &table),
            ),
            Remedy::new(
                "starts over with a full pass delivered to",
                Then::DeliversTheSource,
                |r| state(r, "reset", &table),
            )
            .in_place(),
        ],
    );
}

/// A cursor stored before its destination was recorded (the row holds none): after `grows` adds source rows a run of `rig` with the config unchanged continues and records it, and a destination moved after more rows is refused twice.
fn continues_then_refuses_a_moved_destination(rig: Rig, grows: impl Fn(i64)) {
    let second = tempfile::tempdir().unwrap();
    rig.run_ok();
    rig.edit_state(
        "UPDATE export_state SET destination = NULL WHERE export_name = '{export}'",
        1,
    );
    grows(N + 1);
    rig.run_ok();
    grows(N + 4);
    let mut rig = rig.dest_path(second.path().to_path_buf());
    let refused = Refused::by_code("RIVET_STATE_CURSOR_DESTINATION_MISMATCH", 5);
    rig.refuses_twice_then(&["run"], &[], refused, vec![]);
}

/// [`continues_then_refuses_a_moved_destination`] for an incremental export.
fn cursor_stored_before_destinations_were_recorded(engine: SqlEngine) {
    let (table, _guard) = seeded(engine, "sab_adopt");
    let first = tempfile::tempdir().unwrap();
    let rig = Shape::Incremental
        .staged(engine, engine.rig(&table))
        .dest_path(first.path().to_path_buf());
    continues_then_refuses_a_moved_destination(rig, |from| {
        engine.insert(&table, from..=from + 2, 170, Some(10))
    });
}

/// [`continues_then_refuses_a_moved_destination`] for a MongoDB `resume` export.
fn cursor_stored_before_destinations_were_recorded_mongo() {
    let _mongo = needs::<Mongo>();
    let db = unique_name("sab_adopt");
    let _guard = MongoDbGuard {
        port: MONGO_PORT,
        db: db.clone(),
    };
    let mongo = MongoTest::connect(MONGO_PORT, &db);
    mongo.seed_int_id("adopted", N);
    let first = tempfile::tempdir().unwrap();
    let rig = Rig::mongo_batch("adopted")
        .source_url(&MongoTest::url(MONGO_PORT, &db))
        .mongo("page_size: 4, resume: true")
        .dest_path(first.path().to_path_buf());
    continues_then_refuses_a_moved_destination(rig, |from| {
        (from..=from + 2).for_each(|id| mongo.upsert_set("adopted", id, "v", "new"))
    });
}

/// An unfinished range-checkpoint run whose parts are parquet, and the export now writes csv: refused twice, nothing walked (the cell a Postgres state grades whole).
fn interrupted_run_format_mismatch_is_refused_twice(engine: SqlEngine) {
    let (_table, rig, _guard) = interrupted(engine, "sab_edit");
    let mut rig = rig.with_format("csv");
    let refused = Refused::by_code("RIVET_STATE_INTERRUPTED_RUN_OWNER_MISMATCH", 5);
    rig.refuses_twice_then(&["run"], &[], refused, vec![]);
}

/// RIVET_STATE_INTERRUPTED_RUN_OWNER_MISMATCH: an unfinished range-checkpoint run whose parts are parquet, and the export now writes csv; `rivet run --resume` is refused like the plain run.
fn interrupted_run_format_mismatch(engine: SqlEngine) {
    let (table, rig, _guard) = interrupted(engine, "sab_edit");
    let mut rig = rig.with_format("csv");
    let refused = Refused::by_code("RIVET_STATE_INTERRUPTED_RUN_OWNER_MISMATCH", 5);
    rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        refused,
        vec![
            Remedy::new(
                "restore `format: parquet` and run once to finish run",
                Then::DeliversTheSource,
                |r| r.rebuilt(|r| r.with_format("parquet")),
            ),
            Remedy::new(
                "abandons it and the next run starts with a full pass as `csv`",
                Then::DeliversTheSource,
                |r| state(r, "reset-chunks", &table),
            ),
            Remedy::wrong(
                "runs `rivet state reset` where the text names `rivet state reset-chunks`",
                Then::Refuses(refused),
                |r| state(r, "reset", &table),
            ),
            Remedy::wrong("runs `rivet run --resume`", Then::Refuses(refused), |_| {})
                .rerun_as(&["run", "--resume"]),
        ],
    );
}

/// [`interrupted_run_format_mismatch`] on MongoDB, whose `resume: true` run stopped after its first page.
fn interrupted_mongo_run_format_mismatch() {
    let refused = Refused::by_code("RIVET_STATE_INTERRUPTED_RUN_OWNER_MISMATCH", 5);
    let (rig, _guard) = mongo_rig("sab_mformat");
    let rig = stopped_mid_run(rig.mongo("page_size: 20, resume: true"), &[]);
    crashed_at(&rig, "after_keyset_page:0");
    let export = rig.export_name().to_string();
    rig.with_format("csv").refuses_twice_and_walks_out(
        &["run"],
        &[],
        refused,
        vec![
            Remedy::new(
                "restore `format: parquet` and run once to finish run",
                Then::DeliversTheSource,
                |r| r.rebuilt(|r| r.with_format("parquet")),
            ),
            Remedy::new(
                "abandons it and the next run starts with a full pass as `csv`",
                Then::DeliversTheSource,
                |r| state(r, "reset", &export),
            ),
            Remedy::wrong("runs `rivet run --resume`", Then::Refuses(refused), |_| {})
                .rerun_as(&["run", "--resume"]),
        ],
    );
}

// versions_*: the previous release and this build on one state and one prefix

/// This rig, its twin that runs the previous release, and a state database of the cell's own when the pass grades the shared Postgres state (which the old binary must not migrate back and forth under other cells).
fn two_versions(rig: Rig) -> Option<(Rig, Rig, Option<ScratchStateDb>)> {
    let old = rig.as_previous_release()?;
    let version = |r: &Rig| String::from_utf8_lossy(&r.cli(&["--version"]).stdout).to_string();
    assert_ne!(
        version(&old),
        version(&rig),
        "fixture: the previous release answers `--version` as this build does"
    );
    let state = state_url_under_test().map(|_| ScratchStateDb::new("sab_versions"));
    Some((rig, old, state))
}

/// The state URL of a cell's own state database, as the environment of each invocation.
fn on_state(url: &Option<String>) -> Vec<(&str, &str)> {
    url.iter()
        .map(|u| ("RIVET_STATE_URL", u.as_str()))
        .collect()
}

/// This build runs first, then the previous release on the same state and prefix (a downgrade): it delivers the source or refuses by code, and this build then delivers the source.
fn new_then_old(rig: Rig, grow: impl Fn(i64)) {
    let Some((new, old, state)) = two_versions(rig) else {
        return;
    };
    let url = state.as_ref().map(ScratchStateDb::url);
    let envs = on_state(&url);
    ok(new.run_with_envs(&envs));
    grow(1);
    old.delivers_or_refuses(&["run"], &envs);
    grow(2);
    recovers(&new, &envs);
}

/// The two binaries take turns on one export, the previous release first (a job still pinned to it during a rolling upgrade): it delivers before this build has run, each later turn delivers the source or refuses by code, and this build delivers last.
fn versions_alternate(rig: Rig, grow: impl Fn(i64)) {
    let Some((new, old, state)) = two_versions(rig) else {
        return;
    };
    let url = state.as_ref().map(ScratchStateDb::url);
    let envs = on_state(&url);
    ok(old.run_with_envs(&envs));
    grow(1);
    recovers(&new, &envs);
    grow(2);
    old.delivers_or_refuses(&["run"], &envs);
    grow(3);
    recovers(&new, &envs);
}

/// This build starts 700 ms into a live run of the previous release on a state the old binary created: each delivers the source or refuses by code, and this build then delivers the source.
fn new_beside_a_live_old_run(rig: Rig) {
    let Some((new, old, state)) = two_versions(rig) else {
        return;
    };
    let url = state.as_ref().map(ScratchStateDb::url);
    let envs = on_state(&url);
    let met = old.beside_a_live_run(
        &envs,
        |_| true,
        |_| {
            std::thread::sleep(std::time::Duration::from_millis(700));
            new.run_with_envs(&envs)
        },
    );
    Rig::delivered_or_refused(
        "this build beside a live run of the previous release",
        &met.acted,
    );
    Rig::delivered_or_refused("the live run of the previous release", &met.run);
    recovers(&new, &envs);
}

/// The state schema version the cell's state holds: its own Postgres database, else the SQLite file beside `rig`'s config.
fn schema_on(rig: &Rig, db: Option<&ScratchStateDb>) -> i64 {
    match db {
        Some(db) => db
            .client()
            .query_one("SELECT MAX(version) FROM rivet_schema_version", &[])
            .expect("rivet_schema_version")
            .get(0),
        None => rusqlite::Connection::open(
            rig.config_path()
                .parent()
                .expect("a config directory")
                .join(".rivet_state.db"),
        )
        .expect("the SQLite state")
        .query_row("SELECT MAX(version) FROM schema_version", [], |r| r.get(0))
        .expect("schema_version"),
    }
}

/// A lease on the cell's state held as another live rivet holds one (an `flock`ed lease file beside the SQLite state, or an unexpired `state_lease` row of a holder on another host); the closure lets it go.
fn hold_a_lease(rig: &Rig, db: Option<&ScratchStateDb>) -> Box<dyn FnOnce() + Send> {
    match db {
        Some(db) => {
            db.client()
                .execute(
                    "INSERT INTO state_lease (lease_key, holder, expires_at) VALUES \
                     ('sab_cell_holder', 'elsewhere:4242:1', now() + interval '600 seconds')",
                    &[],
                )
                .expect("hold a state_lease row");
            let url = db.url();
            Box::new(move || {
                postgres::Client::connect(&url, postgres::NoTls)
                    .expect("the scratch state")
                    .execute(
                        "DELETE FROM state_lease WHERE lease_key = 'sab_cell_holder'",
                        &[],
                    )
                    .expect("release the state_lease row");
            })
        }
        None => {
            let path = rig
                .config_path()
                .parent()
                .expect("a config directory")
                .join(".rivet_state.db.lease-sab_cell_holder");
            let file = std::fs::File::create(&path).expect("a lease file beside the state");
            file.try_lock().expect("fixture: lock the lease file");
            Box::new(move || {
                file.unlock().expect("release the lease file lock");
                drop(file);
            })
        }
    }
}

/// This build refused beside a paused run of the pinned lease-era release leaves the state as it was; that release then runs again, and the refusal is walked out of.
fn old_runs_again_after_this_build_was_refused_beside_it(engine: SqlEngine, pg_state: bool) {
    if !pg_state
        && not_sqlite_state("the SQLite state beside the config, as the previous release keeps it")
    {
        return;
    }
    let (_table, mut new, _guard) = shaped(engine, "sab_oldagain", Shape::Full);
    let Some(old) = new.as_lease_carrier() else {
        return;
    };
    let db = pg_state.then(|| ScratchStateDb::new("sab_oldagain"));
    let url = db.as_ref().map(ScratchStateDb::url);
    let envs = on_state(&url);
    let marker = new
        .config_path()
        .with_file_name("paused-under-the-run-lease");
    let marker_text = marker.display().to_string();
    let mut paused = envs.clone();
    paused.push(("RIVET_TEST_PAUSE_AT", "pg_after_snapshot_open:20000"));
    paused.push(("RIVET_TEST_PAUSE_MARKER", marker_text.as_str()));
    let met = old.beside_a_live_run(
        &paused,
        |_| marker.exists(),
        |_| {
            let before = schema_on(&new, db.as_ref());
            let out = new.run_with_envs(&envs);
            (before, out, schema_on(&new, db.as_ref()))
        },
    );
    let (run, (before, beside, after)) = met.answered_while_alive();
    assert_eq!(
        after, before,
        "this build, stopped beside a live run of the previous release, moved the state schema from v{before}"
    );
    ok(run);
    ok(old.run_with_envs(&envs));
    let refused = Refused::beside_a_live_run_at_schema(before);
    assert_refused(&beside, refused);
    assert!(
        before != this_trees_state_schema(),
        "the pinned release writes this tree's state schema v{before}: no migration to refuse or walk out of; pin a release from before the last migration"
    );
    let export = new.export_name().to_string();
    let reset = ["state", "reset", "--export", export.as_str()];
    let release = hold_a_lease(&new, db.as_ref());
    let remedy = match pg_state {
        false => Remedy::new(
            "Stop or wait for that run of the older release, then run again",
            Then::DeliversTheSource,
            move |_| release(),
        ),
        true => Remedy::new(
            "give `--lock-wait` the seconds it needs",
            Then::DeliversTheSource,
            move |_| {
                std::thread::spawn(move || {
                    std::thread::sleep(std::time::Duration::from_secs(2));
                    release();
                });
            },
        )
        .rerun_as(&["--lock-wait", "600", "run"]),
    };
    new.refuses_twice_and_walks_out(
        &["run"],
        &envs,
        refused,
        vec![
            Remedy::wrong(
                "runs `rivet state reset` beside the holder",
                Then::Refuses(refused),
                |_| {},
            )
            .rerun_as(&reset),
            remedy.in_place(),
        ],
    );
    assert!(
        schema_on(&new, db.as_ref()) > before,
        "the walk ends with this build's schema"
    );
    recovers(&new, &envs);
}

/// An incremental export of a fresh `N`-row table, and what adds three rows to it per step.
fn growing(engine: SqlEngine, tag: &str) -> (Rig, impl Fn(i64), Box<dyn std::any::Any>) {
    let (table, guard) = seeded(engine, tag);
    let rig = Shape::Incremental.staged(engine, engine.rig(&table));
    let grow = move |step: i64| {
        let from = N + 3 * (step - 1);
        engine.insert(&table, from + 1..=from + 3, 170, Some(10));
    };
    (rig, grow, guard)
}

fn new_then_old_sql(engine: SqlEngine) {
    let (rig, grow, _guard) = growing(engine, "sab_downgrade");
    new_then_old(rig, grow);
}

fn versions_alternate_sql(engine: SqlEngine) {
    let (rig, grow, _guard) = growing(engine, "sab_rolling");
    versions_alternate(rig, grow);
}

fn new_beside_a_live_old_run_sql(engine: SqlEngine) {
    let (_table, rig, _guard) = live(engine, "sab_oldlive", Shape::Incremental);
    new_beside_a_live_old_run(rig);
}

// exhaust_*: a resource that runs out under a live run

/// Two runs with the resource still exhausted both fail loudly.
fn fails_loudly_twice(rig: &Rig, what: &str) {
    for _ in 0..2 {
        let again = rig.delivers_or_fails_loudly(&["run"], &[]);
        assert!(matches!(again, Stopped::Failed(_)), "{what} exited 0");
    }
}

/// The volume under the local destination of a live run fills up once it has committed a part: the run delivers or fails loudly, every run into the full volume fails loudly, and with the space back a run delivers the source.
fn destination_fills_up(rig: Rig) {
    let Some(volume) = TinyVolume::mounted(4) else {
        return;
    };
    let behind = rig.dest_path(volume.path().join("out")).behind_a_forward();
    let rig = &behind.0;
    let met = at_a_held_read(&behind, &[], rig.parts_counter(), |_| volume.fill());
    Rig::delivered_or_failed_loudly("the run whose destination filled up", &met.run);
    fails_loudly_twice(rig, "a run into a destination with no space left");
    volume.free();
    recovers(rig, &[]);
}

/// What a run whose state store filled up leaves beside a stopped run's parts.
const STATE_FULL: &[Leftover] = &[Leftover::ObservedSchema, Leftover::UnfinishedRecord];

/// The volume under the SQLite state of a live run fills up once it has committed a part: the run delivers or fails loudly, so does every run while it is full, and with the space back a run delivers the source and closes the `running` rows the stopped run could not.
fn state_volume_fills_up(rig: Rig) {
    let Some(volume) = TinyVolume::mounted(4) else {
        return;
    };
    let dir = volume.path().join("cfg");
    std::fs::create_dir(&dir).expect("mkdir the config directory");
    let behind = rig.config_dir(dir).behind_a_forward();
    let rig = &behind.0;
    let met = at_a_held_read(&behind, &[], rig.parts_counter(), |_| volume.fill());
    taken_away(rig, &[], met, |()| volume.free());
    for table in ["run_status", "export_metrics"] {
        let open = rig.state_count(&format!(
            "SELECT count(*) FROM {table} WHERE export_name = '{{export}}' AND status = 'running'"
        ));
        assert_eq!(
            open, 0,
            "the run after the space came back left {open} `running` row(s) in {table}: the stop of the run that could not record it was never closed"
        );
    }
}

fn state_volume_fills_up_sql(engine: SqlEngine) {
    if not_sqlite_state("a SQLite state on a volume that fills up") {
        return;
    }
    let (_table, rig, _guard) = shaped(engine, "sab_stateful", Shape::RangeCheckpoint);
    state_volume_fills_up(stopped_mid_run(rig, STATE_FULL).slowed(150));
}

/// [`crashed_runs_rows_closed_by_the_next`] on a `mode: full` export of `engine`.
fn crashed_runs_rows_are_closed_by_the_next_sql(engine: SqlEngine) {
    let (_table, rig, _guard) = shaped(engine, "sab_dead", Shape::Full);
    crashed_runs_rows_closed_by_the_next(&rig);
}

/// A run of `rig` that resumes nothing crashes after its part and leaves its `running` rows; the next run closes them `interrupted` and delivers the source.
fn crashed_runs_rows_closed_by_the_next(rig: &Rig) {
    let crash = rig.run_with_env("RIVET_TEST_PANIC_AT", "after_file_write");
    assert!(
        !crash.status.success(),
        "fixture: the run crashes after its part"
    );
    let open = |table: &str| {
        rig.state_count(&format!(
            "SELECT count(*) FROM {table} WHERE export_name = '{{export}}' AND status = 'running'"
        ))
    };
    assert_eq!(
        open("run_status"),
        1,
        "fixture: the crashed run left its run-status row `running`"
    );
    recovers(rig, &[]);
    for table in ["run_status", "export_metrics"] {
        assert_eq!(
            open(table),
            0,
            "the next run left the crashed run's row in {table} `running`"
        );
    }
}

/// The most open files a capped run gets: stdin, stdout, stderr and five more, fewer than a run needs for its config, state, source and part.
const FEW_FILES: u64 = 8;

/// Every run capped at `FEW_FILES` open files fails loudly, never by a crash, and a run without the cap then delivers the source.
fn out_of_file_descriptors(rig: Rig) {
    let capped = rig.twin().open_files(FEW_FILES);
    fails_loudly_twice(&capped, "a run capped below the files it needs");
    recovers(&rig, &[]);
}

/// Rows of eight megabytes in the table a capped run cannot hold.
const HUGE_ROWS: i64 = 12;

/// Runs of `big` under an address-space cap the export `small` delivers under both end by a failed allocation, with no `_SUCCESS`, and without the cap a run delivers the source.
fn out_of_memory(small: Rig, big: Rig) {
    if !cfg!(target_os = "linux") {
        skip_live("a run under a memory cap: only Linux takes a lower RLIMIT_AS");
        return;
    }
    let small = stopped_mid_run(small, &[]);
    let cap = (1..=10)
        .map(|step| step * 125_000)
        .find(|kib| small.twin().memory_cap_kib(*kib).run().status.success())
        .expect("fixture: the small export delivers under a cap");
    let big = stopped_mid_run(big, &[]);
    let capped = big.twin().memory_cap_kib(cap);
    for _ in 0..2 {
        let out = capped.run();
        let said = String::from_utf8_lossy(&out.stderr);
        assert!(
            !out.status.success() && said.contains("memory allocation of"),
            "a run capped at {cap} KiB ended with {:?}, not by a failed allocation:\n{said}",
            out.status
        );
        assert!(
            !big.out_dir().join("_SUCCESS").exists(),
            "a run out of memory left `_SUCCESS`"
        );
    }
    recovers(&big, &[]);
}

// ddl_*: the source table changed under a live run

/// One change of the table a live run reads.
#[derive(Clone, Copy, PartialEq)]
enum Ddl {
    DropColumn,
    AlterColumnType,
    DropTable,
}

impl Ddl {
    /// The statement on `engine`.
    fn sql(self, engine: SqlEngine, table: &str) -> String {
        match (self, engine) {
            (Ddl::DropColumn, _) => format!("ALTER TABLE {table} DROP COLUMN time_spent"),
            (Ddl::DropTable, _) => format!("DROP TABLE {table}"),
            (Ddl::AlterColumnType, SqlEngine::Pg) => {
                format!("ALTER TABLE {table} ALTER COLUMN time_spent TYPE TEXT")
            }
            (Ddl::AlterColumnType, SqlEngine::Mysql) => {
                format!("ALTER TABLE {table} MODIFY time_spent VARCHAR(40) NULL")
            }
            (Ddl::AlterColumnType, SqlEngine::Mssql) => {
                format!("ALTER TABLE {table} ALTER COLUMN time_spent VARCHAR(40) NULL")
            }
            #[cfg(feature = "oracle")]
            (Ddl::AlterColumnType, SqlEngine::Oracle) => {
                unreachable!("ORA-01439: Oracle changes the type of an empty column only")
            }
        }
    }
}

/// `ddl` on the table of a live range-checkpoint run once it has committed a part, the statement back before the run ends: the run delivers or fails loudly; a dropped table fails every run loudly until it is there again with the rows it held, and where the catalog numbers a table the interrupted run is then refused until `rivet state reset-chunks`; then a run delivers the source as it is now.
fn table_changed_under_it(engine: SqlEngine, ddl: Ddl) {
    let (table, rig, _guard) = live(engine, "sab_ddl", Shape::RangeCheckpoint);
    let (copy, _copy_guard) = engine.range_table("sab_ddl_copy");
    engine.exec(&format!("INSERT INTO {copy} SELECT * FROM {table}"));
    let behind = rig.behind_a_forward();
    let met = at_a_held_read(&behind, &[], behind.0.parts_counter(), |_| {
        engine.exec(&ddl.sql(engine, &table))
    });
    let (rig, _front) = behind;
    let (run, ()) = met.answered_while_alive();
    Rig::delivered_or_failed_loudly("the run whose table changed under it", &run);
    if ddl == Ddl::DropTable {
        fails_loudly_twice(&rig, "a run of a dropped table");
        engine.range_table_again(&table);
        engine.exec(&format!("INSERT INTO {table} SELECT * FROM {copy}"));
        if engine.numbers_a_new_table() {
            return refused_over_a_new_table_until_its_run_is_abandoned(rig);
        }
    }
    recovers(&rig, &[]);
}

/// The interrupted range-checkpoint run of `rig`, whose table was created again, is refused twice by a text that names the way out, and that way out delivers the source.
fn refused_over_a_new_table_until_its_run_is_abandoned(mut rig: Rig) {
    let export = rig.export_name().to_string();
    let refused = Refused::by_code("RIVET_STATE_RUN_SHAPE_CHANGED", 5);
    let said = rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        refused,
        vec![
            Remedy::wrong(
                "runs `rivet state accept`, which answers the same event under a stored cursor",
                Then::Refuses(refused),
                |r| state(r, "accept", &export),
            ),
            Remedy::new(
                "and the next run reads the new table from the start",
                Then::DeliversTheSource,
                |r| state(r, "reset-chunks", &export),
            ),
        ],
    );
    assert!(said.contains("was dropped and created again"), "{said}");
    recovers(&rig, &[]);
}

/// `update` on every document of the collection of a live MongoDB export, held once it has committed a part until the update is done: the run delivers or fails loudly, and then a run delivers the documents as they are now.
fn documents_changed_under_it(update: mongodb::bson::Document) {
    let (rig, m, guard) = mongo_live("sab_ddl");
    m.run_command_on(
        &guard.db,
        mongodb::bson::doc! { "aggregate": "t", "pipeline": [{ "$out": "t_was" }], "cursor": {} },
    )
    .expect("the documents are kept as they were");
    let rig = rig.documents_were("t_was");
    let met = rig.beside_a_held_run(Rig::has_a_part, |_| {
        let said = m
            .run_command_on(
                &guard.db,
                mongodb::bson::doc! { "update": "t", "updates": [{ "q": {}, "u": [update], "multi": true }] },
            )
            .expect("the update runs");
        assert_eq!(
            said.get_i32("nModified").map(i64::from),
            Ok(MONGO_LIVE),
            "every document changed: {said}"
        );
    });
    let (run, ()) = met.answered_while_alive();
    Rig::delivered_or_failed_loudly("the run whose documents changed under it", &run);
    recovers(&rig, &[]);
}

/// Oracle refuses to change the type of a column that holds values (ORA-01439) while a run reads it: the table is as it was, and the run delivers the source.
#[cfg(feature = "oracle")]
fn retype_refused_under_it(engine: SqlEngine) {
    let (table, rig, _guard) = live(engine, "sab_ddl", Shape::RangeCheckpoint);
    let behind = rig.behind_a_forward();
    let rig = &behind.0;
    let met = at_a_held_read(&behind, &[], rig.parts_counter(), |_| {
        let refused = ora_conn_to(engine.url())
            .execute(
                &format!("ALTER TABLE {table} MODIFY time_spent VARCHAR2(40)"),
                &[],
            )
            .map(|_| ())
            .expect_err("Oracle changed the type of a column that holds values");
        assert!(format!("{refused:?}").contains("ORA-01439"), "{refused:?}");
    });
    let (run, ()) = met.answered_while_alive();
    assert!(
        run.status.success(),
        "the table did not change, so the run delivers:\n{}",
        String::from_utf8_lossy(&run.stderr)
    );
    recovers(rig, &[]);
}

/// The collection of a live MongoDB export dropped once it has committed a part, then seeded again with the documents it held: the run delivers or fails loudly (a run that ends with exit 0 is graded against the collection put back), and the collection put back is another stream, refused until `rivet state reset`, after which a run delivers the source.
fn collection_dropped_under_it() {
    let (rig, m, _guard) = mongo_live("sab_ddl");
    let (rig, front) = rig.behind_a_forward();
    let held = front.hold_reads_once(rig.parts_counter());
    let met = rig.beside_a_live_run_over_a_source_taken(
        &[],
        |_| held.reached(),
        |_| held.during(|| m.drop_collection("t")),
        |_, ()| m.seed_int_id("t", MONGO_LIVE),
    );
    let (run, ()) = met.answered_while_alive();
    Rig::delivered_or_failed_loudly("the run whose collection was dropped under it", &run);
    m.seed_int_id("t", MONGO_LIVE);
    refused_as_another_stream_then_reset_recovers(&rig);
}

/// Documents of the collection a held read finds dropped.
const HELD_READ_DOCS: i64 = 1_500;

/// The MongoDB options of a resumable keyset export, whose progress is bound to the collection it was written for.
const KEYSET_RESUME: &str = "page_size: 1000, resume: true";

/// What happens to the collection while the proxy holds the reads.
#[derive(Clone, Copy)]
enum UnderHold {
    Dropped,
    DroppedAndCreatedAgain,
}

/// A MongoDB export of `HELD_READ_DOCS` documents delivered once, then run again while a wire proxy holds `held` reads `pick` accepts and the collection is dropped, or dropped and created again with the same documents, under them: the second run is refused by code and leaves the first run's marker and manifests as they were, and with the collection put back a run delivers the source (a resumable keyset export first needs `rivet state reset`, its stored cursor being another stream's).
fn collection_changed_under_a_held_read(
    opts: Option<&str>,
    parallel: Option<usize>,
    pick: fn(&mongodb::bson::Document) -> bool,
    held: usize,
    under: UnderHold,
) {
    let _mongo = needs::<Mongo>();
    let db = unique_name("sab_ddl_held");
    let _guard = MongoDbGuard {
        port: MONGO_PORT,
        db: db.clone(),
    };
    let m = MongoTest::connect(MONGO_PORT, &db);
    m.seed_int_id("t", HELD_READ_DOCS);
    let hold = WireHold::holding(MONGO_PORT, pick);
    let mut rig = Rig::mongo_batch("t").source_url(&MongoTest::url(hold.port(), &db));
    if let Some(opts) = opts {
        rig = rig.mongo(opts);
    }
    if let Some(workers) = parallel {
        rig = rig.export_line(&format!("parallel: {workers}"));
    }
    let rig = stopped_mid_run(rig, &[]);
    rig.run_ok();
    let delivered = markers_and_manifests(&rig);
    assert!(
        !delivered.is_empty(),
        "fixture: the first run left no marker or manifest"
    );
    hold.arm();
    let met = rig.beside_a_live_run_over_a_source_taken(
        &[],
        |_| hold.holds(held),
        |_| {
            match under {
                UnderHold::Dropped => m.drop_collection("t"),
                UnderHold::DroppedAndCreatedAgain => m.seed_int_id("t", HELD_READ_DOCS),
            }
            hold.release();
        },
        |_, ()| m.seed_int_id("t", HELD_READ_DOCS),
    );
    let (run, ()) = met.answered_while_alive();
    assert_refused(
        &run,
        Refused::by_code("RIVET_SOURCE_COLLECTION_NOT_FOUND", 1),
    );
    let named = match under {
        UnderHold::Dropped => "was dropped while the run read it",
        UnderHold::DroppedAndCreatedAgain => "was dropped and created again while the run read it",
    };
    assert!(
        String::from_utf8_lossy(&run.stderr).contains(named),
        "the refusal names the change ({named}):\n{}",
        String::from_utf8_lossy(&run.stderr)
    );
    assert!(
        markers_and_manifests(&rig) == delivered,
        "the run whose collection was dropped before a read changed the marker or manifests of the run before it"
    );
    m.seed_int_id("t", HELD_READ_DOCS);
    match opts {
        Some(KEYSET_RESUME) => refused_as_another_stream_then_reset_recovers(&rig),
        _ => recovers(&rig, &[]),
    }
}

/// A run over a collection put back after the one a stored keyset cursor was written for is refused `RIVET_STATE_CURSOR_STREAM_MISMATCH`, every time, and after `rivet state reset` a run delivers the source.
fn refused_as_another_stream_then_reset_recovers(rig: &Rig) {
    for _ in 0..2 {
        assert_refused(
            &rig.run(),
            Refused::by_code("RIVET_STATE_CURSOR_STREAM_MISMATCH", 5),
        );
    }
    state(rig, "reset", rig.export_name());
    recovers(rig, &[]);
}

/// The `_id` of every document the rig's manifests declare, as text, sorted.
fn declared_text_ids(rig: &Rig) -> Vec<String> {
    let mut ids: Vec<String> = rig
        .read_declared_parts()
        .iter()
        .flat_map(|b| {
            let at = b.schema().index_of("_id").expect("an _id column");
            let text = arrow::compute::cast(b.column(at), &arrow::datatypes::DataType::Utf8)
                .expect("an _id column casts to text");
            let text = text
                .as_any()
                .downcast_ref::<arrow::array::StringArray>()
                .expect("text");
            text.iter()
                .flatten()
                .map(str::to_string)
                .collect::<Vec<_>>()
        })
        .collect();
    ids.sort();
    ids
}

/// First `_id` of the documents a collection holds once it is created again with ids the old one never held.
const OTHER_FIRST_ID: i64 = 1_000_000;

/// Documents of the collection created again with other ids.
const OTHER_DOCS: i64 = 10;

/// A resumable keyset MongoDB export refused after its first page because its collection was dropped and created again with other ids: the next run delivers exactly the new collection, or is refused by code until the operator's remedy, after which a run delivers exactly the new collection.
fn collection_created_again_with_other_ids_after_a_refused_resume() {
    let _mongo = needs::<Mongo>();
    let db = unique_name("sab_ddl_other");
    let _guard = MongoDbGuard {
        port: MONGO_PORT,
        db: db.clone(),
    };
    let m = MongoTest::connect(MONGO_PORT, &db);
    m.seed_int_id("t", HELD_READ_DOCS);
    let hold = WireHold::holding(MONGO_PORT, a_later_keyset_page);
    let rig = Rig::mongo_batch("t")
        .source_url(&MongoTest::url(hold.port(), &db))
        .mongo(KEYSET_RESUME);
    let rig = stopped_mid_run(rig, &[Leftover::ResumePoint]);
    hold.arm();
    let met = rig.beside_a_live_run_over_a_source_taken(
        &[],
        |_| hold.holds(1),
        |_| {
            m.seed_int_id_from("t", OTHER_FIRST_ID, OTHER_DOCS);
            hold.release();
        },
        |_, ()| (),
    );
    let (run, ()) = met.answered_while_alive();
    assert_refused(
        &run,
        Refused::by_code("RIVET_SOURCE_COLLECTION_NOT_FOUND", 1),
    );
    let new_ids: Vec<String> = {
        let mut ids: Vec<String> = (OTHER_FIRST_ID..OTHER_FIRST_ID + OTHER_DOCS)
            .map(|i| i.to_string())
            .collect();
        ids.sort();
        ids
    };
    match rig.delivers_or_refuses(&["run"], &[]) {
        Survived::Delivered => {}
        Survived::Refused(said) => {
            assert!(
                said.contains("RIVET_STATE_CURSOR_STREAM_MISMATCH"),
                "the run after the refusal is refused by the code of the stored progress:
{said}"
            );
            state(&rig, "reset", rig.export_name());
            ok(rig.run());
        }
    }
    let delivered = declared_text_ids(&rig);
    assert!(
        delivered == new_ids,
        "the run after the refusal exited 0 over a manifest declaring {} document(s) ({} .. {}) for a collection of {} created again as {} .. {}",
        delivered.len(),
        delivered.first().map_or("-", String::as_str),
        delivered.last().map_or("-", String::as_str),
        OTHER_DOCS,
        OTHER_FIRST_ID,
        OTHER_FIRST_ID + OTHER_DOCS - 1
    );
    ok(rig.cli(&["validate"]));
}

/// Every `_SUCCESS` marker and manifest under the rig's destination with its bytes.
fn markers_and_manifests(rig: &Rig) -> Vec<(std::path::PathBuf, Vec<u8>)> {
    let mut found: Vec<_> = files_under(&rig.out_dir())
        .into_iter()
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n == "_SUCCESS" || n.starts_with("manifest"))
        })
        .map(|p| {
            let bytes = std::fs::read(&p).expect("read a marker or manifest");
            (p, bytes)
        })
        .collect();
    found.sort();
    found
}

/// The collection of a MongoDB export dropped only after its run has delivered and exited 0: the run is graded against the collection put back, never against the one that is gone.
fn collection_dropped_after_the_run_ended() {
    const DOCS: i64 = 2_000;
    let (rig, m, _guard) = mongo_live_of("sab_ddl_late", &[], DOCS);
    let restored = std::cell::Cell::new(false);
    let met = rig.beside_a_live_run_over_a_source_taken(
        &[],
        |_| true,
        |_| (),
        |_, ()| {
            m.drop_collection("t");
            m.seed_int_id("t", DOCS);
            restored.set(true);
        },
    );
    assert!(
        restored.get(),
        "fixture: the run did not exit 0 before the collection was dropped"
    );
    Rig::delivered_or_failed_loudly(
        "the run that ended before its collection was dropped",
        &met.run,
    );
}

// clock_*: the state dated ahead of the host clock

/// A moment no run of this suite reaches.
const AHEAD: &str = "2099-01-01T00:00:00.000000+00:00";

/// Set `columns` of this export's rows in `table` to [`AHEAD`].
fn dated_ahead(rig: &Rig, table: &str, columns: &[&str]) {
    let set: Vec<String> = columns.iter().map(|c| format!("{c} = '{AHEAD}'")).collect();
    rig.edit_state(
        &format!(
            "UPDATE {table} SET {} WHERE export_name = '{{export}}'",
            set.join(", ")
        ),
        1,
    );
}

/// The next run delivers the source or refuses by code, and a delivered export validates.
fn delivers_and_validates_or_refuses(rig: &Rig) {
    if rig.delivers_or_refuses(RERUN, &[]) == Survived::Delivered {
        ok(rig.cli(&["validate"]));
    }
}

/// An incremental export ran once and every run its state records is dated ahead (the host clock stepped back, or the run was on a host whose clock ran fast); three more source rows: the run delivers the source or refuses by code, and a delivered export validates.
fn clock_back_incremental(engine: SqlEngine) {
    let (rig, grow, _guard) = growing(engine, "sab_clock");
    rig.run_ok();
    grow(1);
    dated_ahead(&rig, "run_status", &["started_at", "finished_at"]);
    dated_ahead(&rig, "export_metrics", &["run_at"]);
    delivers_and_validates_or_refuses(&rig);
}

/// An unfinished range-checkpoint run whose `running` rows are dated ahead: the next run delivers the source or refuses by code, and a delivered export validates.
fn clock_back_unfinished(engine: SqlEngine) {
    let (_table, rig, _guard) = interrupted(engine, "sab_clock");
    dated_ahead(&rig, "run_status", &["started_at"]);
    dated_ahead(&rig, "export_metrics", &["run_at"]);
    dated_ahead(&rig, "chunk_run", &["created_at", "updated_at"]);
    delivers_and_validates_or_refuses(&rig);
}

/// A run, then one under a wall clock a day behind it over `grow`n rows, then one under the host's clock again: each delivers the source, or the stepped one refuses by code, and a delivered export validates.
fn clock_stepped_back_under_the_run(rig: &Rig, grow: impl Fn(i64)) {
    if !cfg!(target_os = "linux") {
        skip_live("a run under its own clock: the preloaded clock is built for Linux");
        return;
    }
    rig.run_ok();
    grow(1);
    let behind = rig.twin().clock_back(86_400);
    delivers_and_validates_or_refuses(&behind);
    let today = chrono::Utc::now().format("_%Y%m%dT").to_string();
    let dated_today = rig.state_count(&format!(
        "SELECT COUNT(*) FROM run_status WHERE export_name = '{{export}}' AND run_id LIKE '%{today}%'"
    ));
    assert_eq!(
        dated_today, 1,
        "fixture: one of the two runs ran under the other clock"
    );
    grow(2);
    recovers(rig, &[]);
}

// hostile_*: values a naive reader mangles

/// How one run of a hostile value ended, and that the next run of it ends the same way: both deliver (the default oracle compares the value with the source, and the export validates) or both fail loudly.
fn delivered_or_failed_loudly_twice(rig: &Rig, what: &str) {
    let first = rig.delivers_or_fails_loudly(&["run"], &[]);
    let again = rig.delivers_or_fails_loudly(&["run"], &[]);
    let delivered = first == Stopped::Delivered;
    assert_eq!(
        delivered,
        again == Stopped::Delivered,
        "{what}: one run delivered and the next failed"
    );
    eprintln!(
        "hostile: {what}: {}",
        if delivered {
            "delivered"
        } else {
            "failed loudly"
        }
    );
    if delivered {
        ok(rig.cli(&["validate"]));
    }
}

/// Each `(column type, SQL literal)` alone in a table of its own, exported whole twice: delivered as the source holds it, or a loud failure both times.
fn hostile(engine: SqlEngine, values: &[(&str, &str)]) {
    engine.alive();
    for (column, value) in values {
        let columns = format!("id {} PRIMARY KEY, v {column}", engine.int64());
        let (table, _guard) = engine.create("sab_hostile", &columns);
        engine.exec(&format!("INSERT INTO {table} (id, v) VALUES (1, {value})"));
        let shown: String = value.chars().take(60).collect();
        delivered_or_failed_loudly_twice(&engine.rig(&table), &format!("{column} {shown}"));
    }
}

/// The document `{ _id: id, v: value }` added to the collection `t` of `db`.
fn one_document(db: &str, id: i64, value: mongodb::bson::Bson) {
    MongoTest::connect(MONGO_PORT, db)
        .insert_many("t", vec![mongodb::bson::doc! { "_id": id, "v": value }]);
}

/// Each value alone in a collection of its own, exported whole twice: delivered as the source holds it, or a loud failure both times.
fn hostile_mongo(values: Vec<(&str, mongodb::bson::Bson)>) {
    let _mongo = needs::<Mongo>();
    for (what, value) in values {
        let db = unique_name("sab_hostile");
        let _guard = MongoDbGuard {
            port: MONGO_PORT,
            db: db.clone(),
        };
        one_document(&db, 1, value);
        let rig = Rig::mongo_batch("t").source_url(&MongoTest::url(MONGO_PORT, &db));
        delivered_or_failed_loudly_twice(&rig, what);
    }
}

/// A cell of `HUGE` bytes.
const HUGE: usize = 8 << 20;

/// Text with a NUL where the engine stores one, control characters, quotes and a backslash, characters outside the basic plane and right-to-left text, and the empty string.
fn hostile_text(engine: SqlEngine) -> Vec<(&'static str, &'static str)> {
    match engine {
        SqlEngine::Pg => vec![
            ("TEXT", r"E'a\tb\nc\rd'"),
            ("TEXT", r#"E'it''s "quoted" back\\slash'"#),
            ("TEXT", "'😀𝄞 שלום é'"),
            ("TEXT", "''"),
        ],
        SqlEngine::Mysql => vec![
            ("TEXT CHARACTER SET utf8mb4", "CONCAT('a', CHAR(0), 'b')"),
            (
                "TEXT CHARACTER SET utf8mb4",
                "CONCAT('a', CHAR(9), 'b', CHAR(10), 'c', CHAR(13), 'd')",
            ),
            (
                "TEXT CHARACTER SET utf8mb4",
                r#"CONCAT('it''s "quoted" back', CHAR(92), 'slash')"#,
            ),
            ("TEXT CHARACTER SET utf8mb4", "'😀𝄞 שלום é'"),
            ("TEXT CHARACTER SET utf8mb4", "''"),
        ],
        SqlEngine::Mssql => vec![
            ("NVARCHAR(MAX)", "N'a' + NCHAR(0) + N'b'"),
            (
                "NVARCHAR(MAX)",
                "N'a' + NCHAR(9) + N'b' + NCHAR(10) + N'c' + NCHAR(13) + N'd'",
            ),
            ("NVARCHAR(MAX)", r#"N'it''s "quoted" back\slash'"#),
            ("NVARCHAR(MAX)", "N'😀𝄞 שלום é'"),
            ("NVARCHAR(MAX)", "N''"),
        ],
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => vec![
            ("NVARCHAR2(200)", "'a' || CHR(0) || 'b'"),
            (
                "NVARCHAR2(200)",
                "'a' || CHR(9) || 'b' || CHR(10) || 'c' || CHR(13) || 'd'",
            ),
            ("NVARCHAR2(200)", r#"'it''s "quoted" back\slash'"#),
            (
                "NVARCHAR2(200)",
                r"UNISTR('\D83D\DE00\D834\DD1E \05E9\05DC\05D5\05DD \00E9')",
            ),
        ],
    }
}

/// Bytes that are not UTF-8, in a binary column and (where the engine has one) a single-byte text column.
fn hostile_bytes(engine: SqlEngine) -> Vec<(&'static str, &'static str)> {
    match engine {
        SqlEngine::Pg => vec![("BYTEA", r"'\x00fffe80'::bytea"), ("BYTEA", r"'\x'::bytea")],
        SqlEngine::Mysql => vec![
            ("VARBINARY(16)", "x'00FFFE80'"),
            ("VARBINARY(16)", "x''"),
            ("VARCHAR(16) CHARACTER SET latin1", "x'FFFE80'"),
        ],
        SqlEngine::Mssql => vec![
            ("VARBINARY(16)", "0x00FFFE80"),
            ("VARBINARY(16)", "0x"),
            ("VARCHAR(16)", "CHAR(255) + CHAR(254) + CHAR(128)"),
        ],
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => vec![("RAW(16)", "HEXTORAW('00FFFE80')")],
    }
}

/// One text cell of `HUGE` bytes.
fn hostile_huge(engine: SqlEngine) -> Vec<(&'static str, &'static str)> {
    match engine {
        SqlEngine::Pg => vec![("TEXT", "repeat('x', 8388608)")],
        SqlEngine::Mysql => vec![("LONGTEXT", "REPEAT('x', 8388608)")],
        SqlEngine::Mssql => vec![(
            "VARCHAR(MAX)",
            "REPLICATE(CAST('x' AS VARCHAR(MAX)), 8388608)",
        )],
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => vec![("CLOB", "RPAD(TO_CLOB('x'), 8388608, 'x')")],
    }
}

/// The ends of each numeric type, and the values that are not numbers.
fn hostile_numbers(engine: SqlEngine) -> Vec<(&'static str, &'static str)> {
    match engine {
        SqlEngine::Pg => vec![
            ("BIGINT", "-9223372036854775808"),
            ("BIGINT", "9223372036854775807"),
            ("NUMERIC(38,0)", "99999999999999999999999999999999999999"),
            (
                "NUMERIC(40,20)",
                "12345678901234567890.12345678901234567890",
            ),
            ("NUMERIC", "'NaN'"),
            ("DOUBLE PRECISION", "'NaN'"),
            ("DOUBLE PRECISION", "'Infinity'"),
            ("DOUBLE PRECISION", "'-Infinity'"),
            ("DOUBLE PRECISION", "1.7976931348623157e308"),
        ],
        SqlEngine::Mysql => vec![
            ("BIGINT", "-9223372036854775808"),
            ("BIGINT", "9223372036854775807"),
            ("BIGINT UNSIGNED", "18446744073709551615"),
            (
                "DECIMAL(65,0)",
                "99999999999999999999999999999999999999999999999999999999999999999",
            ),
            ("DOUBLE", "1.7976931348623157E308"),
        ],
        SqlEngine::Mssql => vec![
            ("BIGINT", "-9223372036854775808"),
            ("BIGINT", "9223372036854775807"),
            ("DECIMAL(38,0)", "99999999999999999999999999999999999999"),
            ("FLOAT", "1.79E308"),
            ("MONEY", "922337203685477.5807"),
        ],
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => vec![
            ("NUMBER(38)", "99999999999999999999999999999999999999"),
            ("NUMBER", "1E125"),
            ("BINARY_DOUBLE", "BINARY_DOUBLE_INFINITY"),
            ("BINARY_DOUBLE", "BINARY_DOUBLE_NAN"),
        ],
    }
}

/// The first and last moment each date type holds, and the values that are not moments.
fn hostile_dates(engine: SqlEngine) -> Vec<(&'static str, &'static str)> {
    match engine {
        SqlEngine::Pg => vec![
            ("DATE", "'0001-01-01'"),
            ("DATE", "'9999-12-31'"),
            ("DATE", "'infinity'"),
            ("TIMESTAMP", "'infinity'"),
            ("TIMESTAMP", "'-infinity'"),
            ("TIMESTAMP", "'294276-12-31 23:59:59.999999'"),
            ("TIMESTAMPTZ", "'0001-01-01 00:00:00+00'"),
        ],
        SqlEngine::Mysql => vec![
            ("DATE", "'1000-01-01'"),
            ("DATE", "'9999-12-31'"),
            ("DATETIME(6)", "'9999-12-31 23:59:59.999999'"),
            ("TIME", "'-838:59:59'"),
            ("YEAR", "1901"),
        ],
        SqlEngine::Mssql => vec![
            ("DATE", "'0001-01-01'"),
            ("DATE", "'9999-12-31'"),
            ("DATETIME2(7)", "'9999-12-31 23:59:59.9999999'"),
            ("DATETIMEOFFSET", "'0001-01-02 00:00:00 +14:00'"),
            ("DATETIME", "'1753-01-01'"),
        ],
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => vec![
            ("DATE", "DATE '9999-12-31'"),
            ("DATE", "DATE '-4712-01-01'"),
            ("TIMESTAMP(9)", "TIMESTAMP '9999-12-31 23:59:59.999999999'"),
            ("TIMESTAMP(6)", "TIMESTAMP '9999-12-31 23:59:59.999999'"),
        ],
    }
}

// cells: one per engine, each named in docs/sabotage-matrix.yaml

/// The sabotage row `refusal_state_cursor_owner_mismatch` on the source `kind`.
fn a_changed_cursor_column_is_refused_and_walked_out(kind: SourceType) {
    let engine = sql(kind);
    cursor_owner_mismatch(engine);
}

/// The sabotage row `refusal_state_cursor_incomparable` on the source `kind`.
fn a_stored_cursor_of_another_type_is_refused_or_reads_the_table_again(kind: SourceType) {
    let engine = sql(kind);
    if matches!(engine, SqlEngine::Mysql) {
        return cursor_coerced_to_zero(engine);
    }
    cursor_incomparable(engine);
}

/// The sabotage row `refusal_state_cursor_past_manifest` on the source `kind`.
fn a_cursor_past_the_manifest_is_refused_and_walked_out(kind: SourceType) {
    let engine = sql(kind);
    cursor_past_manifest(engine);
}

/// The sabotage row `refusal_state_cursor_stream_mismatch` on the source `kind`.
fn a_repointed_incremental_export_is_refused_and_walked_out(kind: SourceType) {
    let engine = sql(kind);
    cursor_stream_mismatch(engine);
}

/// The sabotage row `refusal_state_interrupted_run_owner_mismatch` on the source `kind`.
fn an_unfinished_chunk_run_under_another_mode_is_refused_and_walked_out(kind: SourceType) {
    let engine = sql(kind);
    interrupted_run_owner_mismatch(engine);
}

/// The sabotage row `refusal_state_chunk_plan_changed` on the source `kind`.
fn a_changed_chunk_plan_is_refused_on_resume_and_walked_out(kind: SourceType) {
    let engine = sql(kind);
    chunk_plan_changed(engine);
}

/// The sabotage row `refusal_state_run_shape_changed` on the source `kind`.
fn a_changed_run_shape_is_refused_on_resume_and_walked_out(kind: SourceType) {
    let engine = sql(kind);
    run_shape_changed(engine);
}

/// The sabotage row `refusal_state_chunk_windows_broken` on the source `kind`.
fn broken_chunk_windows_are_refused_on_resume_and_walked_out(kind: SourceType) {
    let engine = sql(kind);
    chunk_windows_broken(engine);
}

/// The sabotage row `refusal_state_keyset_sequential_anchor_unfinished` on the source `kind`.
fn an_unfinished_sequential_keyset_run_under_parallel_is_refused_and_walked_out(kind: SourceType) {
    let engine = sql(kind);
    keyset_sequential_anchor_unfinished(engine);
}

/// The sabotage row `refusal_state_schema_newer` on the source `kind`.
fn a_newer_state_schema_is_refused_and_walked_out(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            state_schema_newer_sql(engine);
        }
        LiveSource::Mongo => {
            state_schema_newer_mongo();
        }
    }
}

/// The sabotage row `corrupt_manifest_truncated` on the source `kind`.
fn validate_sees_a_truncated_manifest(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            validate_sees_sql(engine, Harm::ManifestTruncated);
        }
        LiveSource::Mongo => {
            validate_sees_mongo(Harm::ManifestTruncated);
        }
    }
}

/// The sabotage row `corrupt_manifest_not_json` on the source `kind`.
fn validate_sees_a_manifest_that_is_not_json(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            validate_sees_sql(engine, Harm::ManifestNotJson);
        }
        LiveSource::Mongo => {
            validate_sees_mongo(Harm::ManifestNotJson);
        }
    }
}

/// The sabotage row `corrupt_manifest_drops_a_part` on the source `kind`.
fn validate_sees_a_manifest_that_drops_a_part(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => validate_sees_sql(engine, Harm::ManifestDropsAPart),
        LiveSource::Mongo => validate_sees_mongo_parts(Harm::ManifestDropsAPart),
    }
}

/// The sabotage row `corrupt_manifest_names_a_ghost_part` on the source `kind`.
fn validate_sees_a_manifest_naming_a_part_that_is_not_there(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            validate_sees_sql(engine, Harm::ManifestNamesAGhostPart);
        }
        LiveSource::Mongo => {
            validate_sees_mongo(Harm::ManifestNamesAGhostPart);
        }
    }
}

/// The sabotage row `corrupt_success_without_manifest` on the source `kind`.
fn validate_fails_on_a_marker_without_a_manifest(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            validate_sees_sql(engine, Harm::ManifestRemoved);
        }
        LiveSource::Mongo => {
            validate_sees_mongo(Harm::ManifestRemoved);
        }
    }
}

/// An export of the source `kind` that continued a stored cursor, then the files of its first run damaged: the last run does not answer for them, and the way out `validate` prints delivers the source.
fn validate_sees_an_earlier_run_that_is_gone(kind: SourceType) {
    let Continuing {
        rig, grow, _guard, ..
    } = continuing(kind, "sab_earlier");
    rig.run_ok();
    grow(N + 1..=N + 3);
    rig.run_ok();
    rig.validate_answers_for(
        "--resume`, which reads the rows of every missing file again",
        |_| {
            ok(rig.run_args(&["--resume"]));
        },
    );
}

/// The sabotage row `corrupt_prefix_removed` on the source `kind`: the whole prefix, and the files of one earlier run of a cursor export.
fn validate_fails_on_a_removed_prefix_of_a_recorded_delivery(kind: SourceType) {
    validate_sees_an_earlier_run_that_is_gone(kind);
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            validate_sees_sql(engine, Harm::PrefixRemoved);
        }
        LiveSource::Mongo => {
            validate_sees_mongo(Harm::PrefixRemoved);
        }
    }
}

/// The sabotage row `corrupt_manifest_without_success` on the source `kind`.
fn a_run_restores_a_removed_success_marker(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            let (rig, _guard) = complete(engine, "sab_marker");
            marker_removed(&rig);
        }
        LiveSource::Mongo => {
            let (rig, _guard) = mongo_rig("sab_marker");
            rig.run_ok();
            marker_removed(&rig);
        }
    }
}

/// The sabotage row `corrupt_part_truncated` on the source `kind`.
fn validate_sees_a_truncated_part(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            validate_sees_sql(engine, Harm::PartTruncated);
        }
        LiveSource::Mongo => {
            validate_sees_mongo(Harm::PartTruncated);
        }
    }
}

/// The sabotage row `corrupt_part_replaced` on the source `kind`.
fn validate_sees_a_part_replaced_by_its_sibling(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => validate_sees_sql(engine, Harm::PartReplacedByItsSibling),
        LiveSource::Mongo => validate_sees_mongo_parts(Harm::PartReplacedByItsSibling),
    }
}

/// The sabotage row `corrupt_part_removed` on the source `kind`.
fn validate_sees_a_removed_part(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            validate_sees_sql(engine, Harm::PartRemoved);
        }
        LiveSource::Mongo => {
            validate_sees_mongo(Harm::PartRemoved);
        }
    }
}

/// The sabotage row `corrupt_chunk_task_marked_completed` on the source `kind`.
fn a_resume_over_a_task_marked_completed_delivers_or_refuses(kind: SourceType) {
    let engine = sql(kind);
    task_marked_completed(engine, RERUN);
}

/// The sabotage row `corrupt_keyset_range_rows` on the source `kind`.
fn a_resume_over_edited_keyset_ranges_delivers_or_refuses(kind: SourceType) {
    let engine = sql(kind);
    for edit in [
        "UPDATE keyset_range SET done = 1 WHERE range_index = 5",
        "UPDATE keyset_range SET lo = hi WHERE range_index = 5",
        "DELETE FROM keyset_range WHERE range_index = 5",
        "UPDATE keyset_range SET done = 0, max_key = NULL WHERE range_index = 0",
    ] {
        keyset_ranges_edited(engine, edit);
    }
}

/// The sabotage row `corrupt_chunk_task_bounds` on the source `kind`.
fn a_resume_over_edited_task_bounds_delivers_or_refuses(kind: SourceType) {
    let engine = sql(kind);
    task_bounds_edited(engine, RERUN);
}

/// The sabotage row `corrupt_chunk_tasks_deleted` on the source `kind`.
fn a_resume_over_deleted_tasks_delivers_or_refuses(kind: SourceType) {
    let engine = sql(kind);
    tasks_deleted(engine, RERUN);
}

/// The sabotage row `corrupt_chunk_run_deleted` on the source `kind`.
fn a_resume_over_a_deleted_chunk_run_delivers_or_refuses(kind: SourceType) {
    let engine = sql(kind);
    chunk_run_deleted(engine);
}

/// The sabotage row `corrupt_chunk_run_marked_completed` on the source `kind`.
fn a_resume_over_a_chunk_run_marked_completed_delivers_or_refuses(kind: SourceType) {
    let engine = sql(kind);
    chunk_run_marked_completed(engine);
}

/// The sabotage row `corrupt_chunk_plan_fingerprint` on the source `kind`.
fn an_edited_plan_fingerprint_delivers_or_is_refused_by_code_and_led_out(kind: SourceType) {
    let engine = sql(kind);
    plan_fingerprint_edited(engine);
}

/// The sabotage row `corrupt_committed_part_truncated` on the source `kind`.
fn a_resume_over_a_truncated_committed_part_delivers_or_refuses(kind: SourceType) {
    let engine = sql(kind);
    committed_part_truncated(engine, RERUN);
}

/// The sabotage row `corrupt_committed_part_removed` on the source `kind`.
fn a_resume_over_a_removed_committed_part_delivers_or_refuses(kind: SourceType) {
    let engine = sql(kind);
    committed_part_removed(engine);
}

/// The sabotage row `corrupt_declared_chunk_unlogged` on the source `kind`.
fn a_resume_over_a_declared_chunk_missing_from_file_log_delivers_the_source(kind: SourceType) {
    let engine = sql(kind);
    declared_chunk_unlogged(engine);
}

/// The sabotage row `corrupt_committed_part_replaced` on the source `kind`.
fn a_resume_over_a_replaced_committed_part_delivers_or_refuses(kind: SourceType) {
    let engine = sql(kind);
    committed_part_replaced(engine, RERUN);
}

/// The sabotage row `corrupt_committed_part_replaced_at_its_size` on the source `kind`.
fn a_resume_under_verify_content_over_a_part_replaced_at_its_size_delivers(kind: SourceType) {
    let engine = sql(kind);
    committed_part_replaced_at_its_size(engine);
}

/// The sabotage row `corrupt_cursor_moved_back` on the source `kind`.
fn a_cursor_moved_back_delivers_or_refuses(kind: SourceType) {
    let engine = sql(kind);
    cursor_moved(engine, 5);
}

/// The sabotage row `corrupt_cursor_moved_forward` on the source `kind`.
fn a_cursor_moved_forward_delivers_or_is_refused_by_code_and_led_out(kind: SourceType) {
    let engine = sql(kind);
    cursor_moved_forward(engine);
}

/// The sabotage row `refusal_state_cursor_destination_mismatch` on the source `kind`, and a placeholder of the path replaced by a folder. Fix cell of #2207.
fn an_incremental_export_whose_destination_path_is_edited_is_refused_and_walked_out(
    kind: SourceType,
) {
    cursor_destination_mismatch(kind, ConfigEdit::DestinationPath);
    a_placeholder_replaced_by_a_folder_is_another_destination(kind);
}

/// An export of the source `kind` that delivered under `{date}` or `{export}` and then names a fixed folder there is refused until `state reset` delivers the source into that folder.
fn a_placeholder_replaced_by_a_folder_is_another_destination(kind: SourceType) {
    for placeholder in ["{date}", "{export}"] {
        let source = continuing(kind, "sab_folder");
        let root = tempfile::tempdir().unwrap();
        let rig = source.rig.dest_path(root.path().join(placeholder));
        rig.run_ok();
        (source.grow)(N + 1..=N + 3);
        let mut rig = rig.dest_path(root.path().join("main"));
        let export = rig.export_name().to_string();
        let refused = Refused::by_code("RIVET_STATE_CURSOR_DESTINATION_MISMATCH", 5);
        let said = rig.refuses_twice_and_walks_out(
            &["run"],
            &[],
            refused,
            vec![
                Remedy::wrong(
                    "runs `rivet state accept`, which keeps a cursor under an edited query",
                    Then::Refuses(refused),
                    |r| state(r, "accept", &export),
                ),
                Remedy::new(
                    "starts over with a full pass delivered to",
                    Then::DeliversTheSource,
                    |r| state(r, "reset", &export),
                ),
            ],
        );
        assert!(said.contains(placeholder), "{said}");
    }
}

/// The sabotage row `edit_format_incremental` on the source `kind`.
fn an_incremental_export_whose_format_is_edited_is_refused_and_walked_out(kind: SourceType) {
    cursor_destination_mismatch(kind, ConfigEdit::Format);
}

/// The sabotage row `beside_run_same_instant` on the source `engine`.
fn incremental_runs_started_together_each_declare_their_own_part(engine: SqlEngine) {
    runs_at_one_instant(engine, Shape::Incremental);
}

/// The sabotage row `corrupt_cursor_wrong_type` on the source `kind`.
fn a_cursor_of_another_type_delivers_or_is_refused_by_code_and_led_out(kind: SourceType) {
    let engine = sql(kind);
    cursor_of_another_type(engine);
}

// cells: a resource taken away mid-run, two processes on one export, `--resume` over a damaged checkpoint

/// The sabotage row `takeaway_source_session_full` on the source `kind`.
fn a_full_run_whose_source_session_is_killed_delivers_or_fails_loudly(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            source_session_killed(engine, Shape::Full);
        }
        LiveSource::Mongo => {
            source_session_killed_mongo();
        }
    }
}

/// The sabotage row `takeaway_source_session_incremental` on the source `kind`.
fn a_incremental_run_whose_source_session_is_killed_delivers_or_fails_loudly(kind: SourceType) {
    let engine = sql(kind);
    source_session_killed(engine, Shape::Incremental);
}

/// The sabotage row `takeaway_source_session_range` on the source `kind`.
fn a_range_run_whose_source_session_is_killed_delivers(kind: SourceType) {
    let engine = sql(kind);
    killed_sessions_read_again(engine, Shape::Range, "chunk");
}

/// The sabotage row `takeaway_source_session_range_checkpoint` on the source `kind`.
fn a_range_checkpoint_run_whose_source_session_is_killed_delivers_or_fails_loudly(
    kind: SourceType,
) {
    let engine = sql(kind);
    source_session_killed(engine, Shape::RangeCheckpoint);
}

/// The sabotage row `takeaway_source_session_keyset` on the source `kind`.
fn a_keyset_run_whose_source_session_is_killed_delivers(kind: SourceType) {
    let engine = sql(kind);
    killed_sessions_read_again(engine, Shape::Keyset, "page");
}

/// The sabotage row `takeaway_source_session_keyset_checkpoint` on the source `kind`.
fn a_keyset_checkpoint_run_whose_source_session_is_killed_delivers_or_fails_loudly(
    kind: SourceType,
) {
    let engine = sql(kind);
    source_session_killed(engine, Shape::KeysetCheckpoint);
}

/// The sabotage row `takeaway_source_session_range_parallel` on the source `kind`.
fn a_range_parallel_run_whose_source_sessions_are_killed_delivers(kind: SourceType) {
    killed_sessions_read_again(sql(kind), Shape::RangeParallel, "chunk");
}

/// The sabotage row `takeaway_source_session_keyset_parallel` on the source `kind`.
fn a_keyset_parallel_run_whose_connections_are_cut_delivers(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            let (_table, rig, _guard) = live(engine, "sab_cut", Shape::KeysetParallel);
            cut_connections_read_again(rig, "range");
        }
        LiveSource::Mongo => {
            for (parallel, unit) in [("parallel: 2", "range"), ("parallel: 1", "page")] {
                let (rig, _m, _guard) = mongo_live("sab_cut");
                cut_connections_read_again(rig.export_line(parallel), unit);
            }
        }
    }
}

/// The sabotage row `takeaway_destination_read_only_range` on the source `kind`.
fn a_range_run_whose_destination_turns_read_only_delivers_or_fails_loudly(kind: SourceType) {
    let engine = sql(kind);
    destination_read_only_sql(engine, Shape::Range);
}

/// The sabotage row `takeaway_destination_read_only_range_checkpoint` on the source `kind`.
fn a_range_checkpoint_run_whose_destination_turns_read_only_delivers_or_fails_loudly(
    kind: SourceType,
) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            destination_read_only_sql(engine, Shape::RangeCheckpoint);
        }
        LiveSource::Mongo => {
            destination_read_only_mongo();
        }
    }
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_whose_s3_bucket_is_removed_delivers_or_fails_loudly_postgres() {
    let (_pg, _minio) = needs::<(Postgres, Minio)>();
    bucket_removed(Store::S3);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_whose_gcs_bucket_is_removed_delivers_or_fails_loudly_postgres() {
    let (_pg, _gcs) = needs::<(Postgres, FakeGcs)>();
    bucket_removed(Store::Gcs);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_whose_azure_bucket_is_removed_delivers_or_fails_loudly_postgres() {
    let (_pg, _azurite) = needs::<(Postgres, Azurite)>();
    bucket_removed(Store::Azure);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_whose_s3_store_falls_silent_waits_or_ends() {
    let (_pg, _store) = needs::<(Postgres, Minio)>();
    store_falls_silent(Store::S3);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_whose_gcs_store_falls_silent_waits_or_ends() {
    let (_pg, _store) = needs::<(Postgres, FakeGcs)>();
    store_falls_silent(Store::Gcs);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_whose_azure_store_falls_silent_waits_or_ends() {
    let (_pg, _store) = needs::<(Postgres, Azurite)>();
    store_falls_silent(Store::Azure);
}

/// The sabotage row `takeaway_state_read_only_incremental` on the source `kind`.
fn a_incremental_run_whose_state_turns_read_only_delivers_or_fails_loudly(kind: SourceType) {
    let engine = sql(kind);
    state_read_only_sql(engine, Shape::Incremental);
}

/// The sabotage row `takeaway_state_read_only_range` on the source `kind`.
fn a_range_run_whose_state_turns_read_only_delivers_or_fails_loudly(kind: SourceType) {
    let engine = sql(kind);
    state_read_only_sql(engine, Shape::Range);
}

/// The sabotage row `takeaway_state_read_only_range_checkpoint` on the source `kind`.
fn a_range_checkpoint_run_whose_state_turns_read_only_delivers_or_fails_loudly(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            state_read_only_sql(engine, Shape::RangeCheckpoint);
        }
        LiveSource::Mongo => {
            state_read_only_mongo();
        }
    }
}

#[test]
#[ignore = "live: requires postgres + postgres-state"]
fn a_run_whose_postgres_state_is_cut_off_delivers_or_fails_loudly_postgres() {
    postgres_state_cut_off();
}

/// The sabotage row `takeaway_select_revoked` on the source `kind`; Oracle answers a login without SELECT that the table does not exist.
fn a_run_whose_select_is_revoked_fails_loudly_and_recovers(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            let (table, rig, _guard) = live(engine, "sab_revoke", Shape::RangeCheckpoint);
            let reader = engine.second_login(&table);
            let rig = rig.source_url(reader.url());
            let refused_then_granted = || {
                if !matches!(engine, SqlEngine::Mysql) {
                    let code = match engine.folds_upper() {
                        true => "RIVET_SOURCE_TABLE_NOT_FOUND",
                        false => "RIVET_SOURCE_QUERY_FAILED",
                    };
                    let want = Refused::by_code(code, 1);
                    let full = engine.rig(&table).source_url(reader.url());
                    full.refused_by_every_command(&[], want);
                }
                reader.grant();
            };
            select_revoked(rig, || reader.revoke(), refused_then_granted);
        }
        LiveSource::Mongo => find_revoked_from_a_role(),
    }
}

/// The sabotage row `refusal_state_chunk_checkpoint_gone` on the source `kind`.
fn a_chunk_checkpoint_removed_under_its_run_is_refused_and_walked_out(kind: SourceType) {
    let engine = sql(kind);
    chunk_checkpoint_gone(engine);
}

/// The sabotage row `refusal_state_run_in_progress` on the source `kind`.
fn a_state_reset_beside_a_live_run_is_refused_and_walked_out(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            run_in_progress_sql(engine);
        }
        LiveSource::Mongo => {
            run_in_progress_mongo();
        }
    }
}

/// The sabotage row `beside_run_incremental` on the source `kind`.
fn a_second_incremental_run_beside_a_live_one_delivers_or_refuses(kind: SourceType) {
    let engine = sql(kind);
    second_run_beside(engine, Shape::Incremental);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn parallel_parts_are_named_after_their_run_mongo() {
    parallel_parts_named_by_their_run_mongo();
}

/// The sabotage row `beside_run_range` on the source `kind`.
fn a_second_range_run_beside_a_live_one_delivers_or_refuses(kind: SourceType) {
    let engine = sql(kind);
    second_run_beside(engine, Shape::Range);
}

/// The sabotage row `beside_run_keyset` on the source `kind`.
fn a_second_keyset_run_beside_a_live_one_delivers_or_refuses(kind: SourceType) {
    let engine = sql(kind);
    second_run_beside(engine, Shape::Keyset);
}

/// The sabotage row `beside_run_keyset_checkpoint` on the source `kind`.
fn a_second_keyset_checkpoint_run_beside_a_live_one_delivers_or_refuses(kind: SourceType) {
    let engine = sql(kind);
    second_run_beside(engine, Shape::KeysetCheckpoint);
}

/// The sabotage row `beside_state_reset` on the source `kind`.
fn a_state_reset_beside_a_live_incremental_run_delivers_or_refuses(kind: SourceType) {
    let engine = sql(kind);
    state_reset_beside(engine);
}

/// The sabotage row `beside_lease_file_removed` on the source `kind`.
fn a_deleted_lease_file_beside_a_live_run_delivers_or_refuses(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            lease_file_removed(|| live(engine, "sab_lease", Shape::RangeCheckpoint));
        }
        LiveSource::Mongo => {
            lease_file_removed(|| mongo_live_export("sab_lease"));
        }
    }
}

/// The sabotage row `beside_validate` on the source `kind`.
fn validate_beside_a_live_run_delivers_or_fails_loudly(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => command_beside(engine, "sab_validate", &["validate"]),
        LiveSource::Mongo => {
            let (rig, _m, _guard) = mongo_live("sab_validate");
            command_beside_run(&rig, &["validate"]);
        }
    }
}

/// The sabotage row `beside_reconcile` on the source `kind`.
fn reconcile_beside_a_live_run_delivers_or_fails_loudly(kind: SourceType) {
    let engine = sql(kind);
    command_beside(
        engine,
        "sab_reconcile",
        &["reconcile", "--export", "{export}"],
    );
}

/// The sabotage row `beside_repair` on the source `kind`.
fn repair_beside_a_live_run_delivers_or_fails_loudly(kind: SourceType) {
    let engine = sql(kind);
    repair_beside_a_live_run(engine);
}

/// The sabotage row `corrupt_chunk_task_marked_completed_resume` on the source `kind`.
fn run_resume_over_a_task_marked_completed_delivers_or_refuses(kind: SourceType) {
    let engine = sql(kind);
    task_marked_completed(engine, RESUME);
}

/// The sabotage row `corrupt_chunk_task_bounds_resume` on the source `kind`.
fn run_resume_over_edited_task_bounds_delivers_or_refuses(kind: SourceType) {
    let engine = sql(kind);
    task_bounds_edited(engine, RESUME);
}

/// The sabotage row `corrupt_chunk_tasks_deleted_resume` on the source `kind`.
fn run_resume_over_deleted_tasks_delivers_or_refuses(kind: SourceType) {
    let engine = sql(kind);
    tasks_deleted(engine, RESUME);
}

/// The sabotage row `corrupt_committed_part_truncated_resume` on the source `kind`.
fn run_resume_over_a_truncated_committed_part_delivers_or_refuses(kind: SourceType) {
    let engine = sql(kind);
    committed_part_truncated(engine, RESUME);
}

/// The sabotage row `corrupt_committed_part_replaced_resume` on the source `kind`.
fn run_resume_over_a_replaced_committed_part_delivers_or_refuses(kind: SourceType) {
    let engine = sql(kind);
    committed_part_replaced(engine, RESUME);
}

/// The sabotage row `kill_full` on the source `kind`.
fn a_full_run_killed_at_each_point_recovers(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            killed_at(
                engine,
                Shape::Full,
                &[
                    "after_source_read",
                    "after_file_write",
                    "after_manifest_update",
                ],
            );
        }
        LiveSource::Mongo => {
            killed_at_mongo(&["after_file_write", "after_manifest_update"]);
        }
    }
}

/// The sabotage row `kill_incremental` on the source `kind`.
fn a_incremental_run_killed_at_each_point_recovers(kind: SourceType) {
    let engine = sql(kind);
    killed_at(
        engine,
        Shape::Incremental,
        &[
            "after_source_read",
            "after_file_write",
            "after_manifest_update",
            "after_cursor_commit",
        ],
    );
}

/// The sabotage row `kill_range` on the source `kind`.
fn a_range_run_killed_at_each_point_recovers(kind: SourceType) {
    let engine = sql(kind);
    killed_at(
        engine,
        Shape::Range,
        &["after_file_write", "after_manifest_update"],
    );
}

/// The sabotage row `kill_range_checkpoint` on the source `kind`.
fn a_range_checkpoint_run_killed_at_each_point_recovers(kind: SourceType) {
    let engine = sql(kind);
    killed_at(
        engine,
        Shape::RangeCheckpoint,
        &[
            "after_chunk_file:2",
            "after_chunk_complete:2",
            "after_chunk_complete:9",
            "after_manifest_update",
        ],
    );
}

/// The sabotage row `kill_range_checkpoint_parallel` on the source `kind`.
fn a_range_checkpoint_parallel_run_killed_at_each_point_recovers(kind: SourceType) {
    let engine = sql(kind);
    killed_at(
        engine,
        Shape::RangeCheckpointParallel,
        &["after_chunk_file:2", "after_chunk_complete:2"],
    );
}

/// The sabotage row `kill_keyset` on the source `kind`.
fn a_keyset_run_killed_at_each_point_recovers(kind: SourceType) {
    let engine = sql(kind);
    killed_at(
        engine,
        Shape::Keyset,
        &[
            "keyset_after_open_before_first_page",
            "after_keyset_page:2",
            "keyset_after_data_complete",
            "after_manifest_update",
        ],
    );
}

/// The sabotage row `kill_keyset_checkpoint` on the source `kind`.
fn a_keyset_checkpoint_run_killed_at_each_point_recovers(kind: SourceType) {
    let engine = sql(kind);
    killed_at(
        engine,
        Shape::KeysetCheckpoint,
        &[
            "keyset_after_open_before_first_page",
            "after_keyset_page:2",
            "keyset_after_data_complete",
            "after_manifest_update",
        ],
    );
}

/// The sabotage row `kill_keyset_checkpoint_parallel` on the source `kind`.
fn a_keyset_checkpoint_parallel_run_killed_at_each_point_recovers(kind: SourceType) {
    let engine = sql(kind);
    killed_at(
        engine,
        Shape::KeysetCheckpointParallel,
        &["keyset_parallel_range_committed:0"],
    );
}

/// The sabotage row `kill_then_source_grows_range_checkpoint` on the source `kind`.
fn a_range_checkpoint_run_killed_before_the_source_grows_delivers_the_source(kind: SourceType) {
    let engine = sql(kind);
    killed_then_source_grows(
        engine,
        Shape::RangeCheckpoint,
        "after_chunk_complete:2",
        RERUN,
    );
}

/// The sabotage row `kill_then_source_grows_range_checkpoint_resume` on the source `kind`.
fn a_range_checkpoint_run_killed_before_the_source_grows_is_resumed_to_the_source(
    kind: SourceType,
) {
    let engine = sql(kind);
    killed_then_source_grows(
        engine,
        Shape::RangeCheckpoint,
        "after_chunk_complete:2",
        RESUME,
    );
}

/// The sabotage row `kill_then_source_grows_range_checkpoint_parallel` on the source `kind`.
fn a_range_checkpoint_parallel_run_killed_before_the_source_grows_delivers_the_source(
    kind: SourceType,
) {
    let engine = sql(kind);
    killed_then_source_grows(
        engine,
        Shape::RangeCheckpointParallel,
        "after_chunk_complete:2",
        RERUN,
    );
}

/// The sabotage row `kill_then_source_grows_range_checkpoint_parallel_resume` on the source `kind`.
fn a_range_checkpoint_parallel_run_killed_before_the_source_grows_is_resumed_to_the_source(
    kind: SourceType,
) {
    let engine = sql(kind);
    killed_then_source_grows(
        engine,
        Shape::RangeCheckpointParallel,
        "after_chunk_complete:2",
        RESUME,
    );
}

/// The sabotage row `kill_then_source_grows_keyset_checkpoint` on the source `kind`.
fn a_keyset_checkpoint_run_killed_before_the_source_grows_delivers_the_source(kind: SourceType) {
    let engine = sql(kind);
    killed_then_source_grows(
        engine,
        Shape::KeysetCheckpoint,
        "after_keyset_page:2",
        RERUN,
    );
}

/// The sabotage row `kill_then_source_grows_keyset_checkpoint_parallel` on the source `kind`.
fn a_keyset_checkpoint_parallel_run_killed_before_the_source_grows_delivers_the_source(
    kind: SourceType,
) {
    let engine = sql(kind);
    killed_at_the_last_range_then_source_grows(engine);
}

/// The sabotage row `kill_then_source_grows_keyset_checkpoint_parallel_no_recorded_top` on the source `kind`.
fn a_keyset_checkpoint_parallel_run_with_no_recorded_top_killed_before_the_source_grows_delivers_the_source(
    kind: SourceType,
) {
    let engine = sql(kind);
    killed_with_no_recorded_top_then_source_grows(engine);
}

/// The sabotage row `kill_then_source_fills_empty_range_checkpoint` on the source `kind`.
fn a_run_killed_over_an_empty_table_before_it_fills_delivers_the_source(kind: SourceType) {
    let engine = sql(kind);
    killed_over_an_empty_table_then_source_fills(engine, RERUN);
}

/// The sabotage row `kill_then_source_fills_empty_range_checkpoint_resume` on the source `kind`.
fn a_run_killed_over_an_empty_table_before_it_fills_is_resumed_to_the_source(kind: SourceType) {
    let engine = sql(kind);
    killed_over_an_empty_table_then_source_fills(engine, RESUME);
}

/// The sabotage row `kill_chunk_run_open_fails` on the source `kind`.
fn a_chunk_run_whose_tasks_the_state_refuses_leaves_no_run_and_recovers(kind: SourceType) {
    let engine = sql(kind);
    chunk_run_open_fails(engine);
}

/// The sibling entry points read the same record: `rivet plan` and `rivet apply <plan>` under another host spelling are refused with RIVET_STATE_CURSOR_SOURCE_RESPELLED, and nothing is written by either.
#[test]
#[ignore = "live: requires docker compose postgres"]
fn plan_and_apply_under_another_host_spelling_are_refused_postgres() {
    let engine = SqlEngine::Pg;
    let (table, _guard) = seeded(engine, "sab_respell_plan");
    let rig = Shape::Incremental
        .staged(engine, engine.rig(&table))
        .source_url_env("DATABASE_URL");
    let spelled = engine.url().to_string();
    let (_forward, respelled) = respelled_source(&spelled);
    let plan = rig.out_dir().with_file_name("respelled-plan.json");
    let early = rig.plan_json_env(&plan, &[], &[("DATABASE_URL", &respelled)]);
    assert!(
        early.status.success() && plan.is_file(),
        "a plan before any progress exists is written"
    );
    let first = rig.run_args_env(&[], &[("DATABASE_URL", &spelled)]);
    assert!(first.status.success(), "the first run delivers");
    engine.insert(&table, N + 1..=N + 3, 170, Some(10));
    let parts = std::fs::read_dir(rig.out_dir()).unwrap().count();
    let refused = Refused::by_code("RIVET_STATE_CURSOR_SOURCE_RESPELLED", 5);
    let applied = rig.apply_env(&plan, &[], &[("DATABASE_URL", &respelled)]);
    assert_refused(&applied, refused);
    let planned = rig.plan_json_env(
        &plan.with_file_name("respelled-plan-2.json"),
        &[],
        &[("DATABASE_URL", &respelled)],
    );
    assert_refused(&planned, refused);
    assert_eq!(
        std::fs::read_dir(rig.out_dir()).unwrap().count(),
        parts,
        "neither refusal wrote a part"
    );
}

/// The sibling entry points: `rivet plan` and `rivet apply` of a plan sealed before the old name ran are refused with RIVET_STATE_EXPORT_RENAMED under a new export name, write nothing, and a plan sealed after `state accept` applies.
fn plan_and_apply_of_a_renamed_export_are_refused_until_the_progress_is_accepted(
    engine: SqlEngine,
) {
    let (table, _guard) = seeded(engine, "sab_rename_plan");
    let rig = Shape::Incremental
        .staged(engine, engine.rig(&table))
        .source_url_env("DATABASE_URL");
    let env = [("DATABASE_URL", engine.url())];
    let (old, plan) = (
        rig.export_name().to_string(),
        rig.out_dir().with_file_name("renamed-plan.json"),
    );
    let renamed = format!("{old}_v2");
    let rig = rig.export_named(&renamed);
    ok(rig.plan_json_env(&plan, &[], &env));
    let rig = rig.export_named(&old);
    ok(rig.run_args_env(&[], &env));
    let delivered = parts_so_far(&rig);
    engine.insert(&table, N + 1..=N + 3, 170, Some(10));
    dies_with_its_file_delivered(&rig, &env);
    let rig = rig.export_named(&renamed);
    let parts = std::fs::read_dir(rig.out_dir()).unwrap().count();
    let refused = Refused::by_code("RIVET_STATE_EXPORT_RENAMED", 5);
    let late = plan.with_file_name("renamed-plan-2.json");
    assert_refused(&rig.plan_json_env(&late, &[], &env), refused);
    assert!(!late.exists(), "a refused plan writes no artifact");
    assert_refused(&rig.apply_env(&plan, &[], &env), refused);
    assert_eq!(
        std::fs::read_dir(rig.out_dir()).unwrap().count(),
        parts,
        "neither refusal wrote a part"
    );
    ok(rig.cli_env(&["state", "accept", "--export", &renamed], &env));
    ok(rig.plan_json_env(&late, &[], &env));
    ok(rig.apply_env(&late, &[], &env));
    holds_each_row_once(&rig);
    parts_lost_after_the_acceptance_are_read_again(&rig, &delivered, &env);
}

/// Upgrade: a cursor the previous release wrote under `127.0.0.1` is refused by this build under another loopback port of the same server, and `state accept` continues it; the cell skips without `RIVET_PREV_RELEASE_BIN`.
#[test]
#[ignore = "live: requires docker compose postgres and RIVET_PREV_RELEASE_BIN"]
fn a_cursor_written_by_the_previous_release_is_refused_under_another_host_spelling_and_walked_out_postgres()
 {
    let engine = SqlEngine::Pg;
    let (table, _guard) = seeded(engine, "sab_respell_up");
    if state_url_under_test().is_some() {
        skip_live("the previous release must not meet the shared Postgres state migrated past it");
        return;
    }
    let rig = Shape::Incremental.staged(engine, engine.rig(&table));
    let Some((rig, old, _)) = two_versions(rig) else {
        return;
    };
    old.run_ok();
    ok(rig.cli(&["state", "show"]));
    engine.insert(&table, N + 1..=N + 3, 170, Some(10));
    let (_forward, url) = respelled_source(engine.url());
    let mut rig = rig.source_url(&url);
    walks_out_of_a_respelled_source(&mut rig);
}

/// The sabotage row `edit_destination_path_unfinished_checkpoint` on the source `kind`.
fn an_unfinished_run_whose_destination_path_is_edited_delivers_the_source(kind: SourceType) {
    let engine = sql(kind);
    edited_unfinished(engine, ConfigEdit::DestinationPath);
}

/// The sabotage row `edit_format_unfinished_checkpoint` on the source `kind`.
fn an_unfinished_run_whose_format_is_edited_is_refused_and_walked_out(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => interrupted_run_format_mismatch(engine),
        LiveSource::Mongo => interrupted_mongo_run_format_mismatch(),
    }
}

/// The sabotage row `edit_compression_incremental` on the source `kind`.
fn an_incremental_export_whose_compression_is_edited_delivers_the_source(kind: SourceType) {
    let engine = sql(kind);
    edited_incremental(engine, ConfigEdit::Compression);
}

/// The sabotage row `edit_tuning_incremental` on the source `kind`.
fn an_incremental_export_whose_tuning_is_edited_delivers_the_source(kind: SourceType) {
    let engine = sql(kind);
    edited_incremental(engine, ConfigEdit::Tuning);
}

/// The sabotage row `edit_export_added_then_removed` on the source `kind`.
fn an_export_added_beside_an_incremental_one_and_removed_delivers_the_source(kind: SourceType) {
    export_added_then_removed(sql(kind));
}

/// The sabotage row `edit_query_column_added_then_removed_clickhouse` on the source `kind`.
fn a_query_column_added_then_removed_loads_the_source_into_the_warehouse(kind: SourceType) {
    query_column_added_then_removed(sql(kind));
}

/// The sabotage row `source_column_widened_clickhouse` on the source `kind`.
fn a_widened_source_column_is_refused_by_the_load_until_its_log_is_widened(kind: SourceType) {
    let e = sql(kind);
    source_column_widened(e, logged_in_the_warehouse(e, e.int32(), BY_CURSOR));
}

/// The sabotage row `source_column_widened_before_the_log_clickhouse` on the source `kind`.
fn a_widened_source_column_is_refused_by_the_first_append_with_its_table_untouched(
    kind: SourceType,
) {
    let e = sql(kind);
    source_column_widened(e, loaded_once(e, e.int32(), BY_CURSOR));
}

/// The sabotage row `source_column_widened_keyset_clickhouse` on the source `kind`.
fn a_widened_source_column_is_refused_by_a_keyset_load_until_its_log_is_widened(kind: SourceType) {
    let e = sql(kind);
    source_column_widened(e, logged_in_the_warehouse(e, e.int32(), BY_KEY_PAGES));
}

/// The sabotage row `edit_destination_path_full` on the source `kind`.
fn a_full_export_whose_destination_path_is_edited_delivers_the_source(kind: SourceType) {
    edited_full(kind);
}

/// The sabotage row `edit_destination_path_cursor_stored_before_destinations_were_recorded` on the source `kind`.
fn a_cursor_stored_before_destinations_were_recorded_continues_then_refuses_a_moved_destination(
    kind: SourceType,
) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            cursor_stored_before_destinations_were_recorded(engine);
        }
        LiveSource::Mongo => {
            cursor_stored_before_destinations_were_recorded_mongo();
        }
    }
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_export_moved_to_another_store_is_refused_and_walked_out_postgres() {
    let (_pg, _minio) = needs::<(Postgres, Minio)>();
    cursor_destination_moved_to_another_store();
}

/// The sabotage row `edit_format_unfinished_checkpoint_refused_twice` on the source `kind`.
fn an_unfinished_run_whose_format_is_edited_is_refused_twice(kind: SourceType) {
    let engine = sql(kind);
    interrupted_run_format_mismatch_is_refused_twice(engine);
}

/// The sabotage row `versions_new_then_old` on the source `kind`.
fn the_previous_release_after_this_build_delivers_or_refuses(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            new_then_old_sql(engine);
        }
        LiveSource::Mongo => {
            let (rig, _guard) = mongo_rig("sab_downgrade");
            new_then_old(rig, |_| ());
        }
    }
}

/// The sabotage row `versions_take_turns` on the source `kind`.
fn the_two_releases_taking_turns_deliver_or_refuse(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            versions_alternate_sql(engine);
        }
        LiveSource::Mongo => {
            let (rig, _guard) = mongo_rig("sab_rolling");
            versions_alternate(rig, |_| ());
        }
    }
}

#[test]
#[ignore = "live: requires docker compose postgres + RIVET_LEASE_CARRIER_BIN"]
fn the_previous_release_runs_again_after_this_build_was_refused_beside_it_on_sqlite_state_postgres()
{
    old_runs_again_after_this_build_was_refused_beside_it(SqlEngine::Pg, false);
}

#[test]
#[ignore = "live: requires docker compose postgres + a PostgreSQL state server + RIVET_LEASE_CARRIER_BIN"]
fn the_previous_release_runs_again_after_this_build_was_refused_beside_it_on_postgres_state_postgres()
 {
    needs::<(Postgres, PostgresState)>();
    old_runs_again_after_this_build_was_refused_beside_it(SqlEngine::Pg, true);
}

/// The sabotage row `versions_new_beside_live_old` on the source `kind`.
fn this_build_beside_a_live_run_of_the_previous_release_delivers_or_refuses(kind: SourceType) {
    let engine = sql(kind);
    new_beside_a_live_old_run_sql(engine);
}

/// The sabotage row `exhaust_destination_volume_full` on the source `kind`.
fn a_run_whose_destination_volume_fills_up_delivers_or_fails_loudly(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            let (_table, rig, _guard) = live(engine, "sab_full", Shape::RangeCheckpoint);
            destination_fills_up(rig);
        }
        LiveSource::Mongo => {
            let (rig, _m, _guard) = mongo_live("sab_full");
            destination_fills_up(rig);
        }
    }
}

/// The sabotage row `crash_running_rows_closed` on the source `kind`.
fn a_crashed_runs_rows_are_closed_by_the_next(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            crashed_runs_rows_are_closed_by_the_next_sql(engine);
        }
        LiveSource::Mongo => {
            let (rig, _m, _guard) = mongo_live("sab_dead");
            crashed_runs_rows_closed_by_the_next(&rig.mongo("page_size: 20000"));
        }
    }
}

/// The sabotage row `exhaust_state_volume_full` on the source `kind`.
fn a_run_whose_state_volume_fills_up_delivers_or_fails_loudly(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            state_volume_fills_up_sql(engine);
        }
        LiveSource::Mongo => {
            if not_sqlite_state("a SQLite state on a volume that fills up") {
                return;
            }
            let (rig, _m, _guard) = mongo_live_leaving("sab_stateful", STATE_FULL);
            state_volume_fills_up(rig);
        }
    }
}

/// The sabotage row `exhaust_open_files` on the source `kind`.
fn a_run_out_of_file_descriptors_fails_loudly_and_the_next_delivers(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            let (_table, rig, _guard) = shaped(engine, "sab_fds", Shape::RangeCheckpoint);
            out_of_file_descriptors(rig);
        }
        LiveSource::Mongo => {
            let (rig, _guard) = mongo_rig("sab_fds");
            out_of_file_descriptors(rig);
        }
    }
}

/// The sabotage row `exhaust_memory_cap` on the source `kind`.
fn a_run_out_of_memory_leaves_no_success_and_the_next_delivers(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            let (small, _guard) = seeded(engine, "sab_mem_small");
            let (column, value) = hostile_huge(engine)[0];
            let columns = format!("id {} PRIMARY KEY, v {column}", engine.int64());
            let (big, _big_guard) = engine.create("sab_mem_big", &columns);
            for id in 1..=HUGE_ROWS {
                engine.insert_rows(&big, "id, v", id..=id, |id| format!("({id}, {value})"));
            }
            out_of_memory(engine.rig(&small), engine.rig(&big));
        }
        LiveSource::Mongo => {
            let (small, _guard) = mongo_rig("sab_mem_small");
            let db = unique_name("sab_mem_big");
            let _big_guard = MongoDbGuard {
                port: MONGO_PORT,
                db: db.clone(),
            };
            for id in 1..=HUGE_ROWS {
                one_document(&db, id, "x".repeat(8_388_608).into());
            }
            let url = MongoTest::url(MONGO_PORT, &db);
            out_of_memory(small, Rig::mongo_batch("t").source_url(&url));
        }
    }
}

/// The sabotage row `clock_process_under_a_stepped_clock` on the source `kind`.
fn a_run_under_a_clock_set_before_the_last_run_delivers_or_refuses(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            let (rig, grow, _guard) = growing(engine, "sab_stepped");
            clock_stepped_back_under_the_run(&rig, grow);
        }
        LiveSource::Mongo => {
            let (rig, _guard) = mongo_rig("sab_stepped");
            let db = rig.export_name().to_string();
            clock_stepped_back_under_the_run(&rig, |step| {
                one_document(&db, 1000 + step, step.into());
            });
        }
    }
}

/// The sabotage row `ddl_column_dropped` on the source `kind`.
fn a_column_dropped_under_a_live_run_delivers_or_fails_loudly(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => table_changed_under_it(engine, Ddl::DropColumn),
        LiveSource::Mongo => documents_changed_under_it(mongodb::bson::doc! { "$unset": "v" }),
    }
}

/// The sabotage row `ddl_column_retyped` on the source `kind`.
fn a_column_retyped_under_a_live_run_delivers_or_fails_loudly(kind: SourceType) {
    match LiveSource::of(kind) {
        #[cfg(feature = "oracle")]
        LiveSource::Sql(SqlEngine::Oracle) => retype_refused_under_it(SqlEngine::Oracle),
        LiveSource::Sql(engine) => table_changed_under_it(engine, Ddl::AlterColumnType),
        LiveSource::Mongo => documents_changed_under_it(
            mongodb::bson::doc! { "$set": { "v": { "$strLenCP": "$v" } } },
        ),
    }
}

/// The sabotage row `ddl_table_dropped` on the source `kind`.
fn a_table_dropped_under_a_live_run_delivers_or_fails_loudly(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            table_changed_under_it(engine, Ddl::DropTable);
        }
        LiveSource::Mongo => {
            collection_dropped_under_it();
        }
    }
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_collection_dropped_before_a_keyset_page_is_refused_by_code_mongo() {
    collection_changed_under_a_held_read(
        Some(KEYSET_RESUME),
        None,
        a_later_keyset_page,
        1,
        UnderHold::Dropped,
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_collection_dropped_before_a_full_scan_is_refused_by_code_mongo() {
    collection_changed_under_a_held_read(None, None, the_full_scan, 1, UnderHold::Dropped);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_collection_dropped_before_an_id_range_read_is_refused_by_code_mongo() {
    collection_changed_under_a_held_read(
        Some("page_size: 1000"),
        Some(4),
        an_id_range_worker,
        4,
        UnderHold::Dropped,
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_collection_created_again_under_a_later_keyset_page_is_refused_by_code_mongo() {
    collection_changed_under_a_held_read(
        Some(KEYSET_RESUME),
        None,
        a_later_keyset_page,
        1,
        UnderHold::DroppedAndCreatedAgain,
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_collection_created_again_with_other_ids_after_a_refused_resume_is_read_whole_mongo() {
    collection_created_again_with_other_ids_after_a_refused_resume();
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_collection_created_again_under_a_full_scan_is_refused_by_code_mongo() {
    collection_changed_under_a_held_read(
        None,
        None,
        the_full_scan,
        1,
        UnderHold::DroppedAndCreatedAgain,
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_collection_created_again_under_an_id_range_read_is_refused_by_code_mongo() {
    collection_changed_under_a_held_read(
        Some("page_size: 1000"),
        Some(4),
        an_id_range_worker,
        4,
        UnderHold::DroppedAndCreatedAgain,
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_collection_created_again_before_the_workers_connect_is_refused_by_code_mongo() {
    collection_changed_under_a_held_read(
        Some("page_size: 1000"),
        Some(4),
        the_id_sample,
        1,
        UnderHold::DroppedAndCreatedAgain,
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_collection_dropped_after_its_run_delivered_is_graded_against_it_put_back_mongo() {
    collection_dropped_after_the_run_ended();
}

/// The sabotage row `clock_state_ahead_incremental` on the source `kind`.
fn an_incremental_export_whose_state_is_dated_ahead_delivers_or_refuses(kind: SourceType) {
    let engine = sql(kind);
    clock_back_incremental(engine);
}

/// The sabotage row `clock_state_ahead_unfinished` on the source `kind`.
fn an_unfinished_run_whose_state_is_dated_ahead_delivers_or_refuses(kind: SourceType) {
    let engine = sql(kind);
    clock_back_unfinished(engine);
}

/// The sabotage row `hostile_text` on the source `kind`.
fn hostile_text_is_delivered_or_fails_loudly(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            hostile(engine, &hostile_text(engine));
        }
        LiveSource::Mongo => {
            hostile_mongo(vec![
                (
                    "a string with a NUL",
                    mongodb::bson::Bson::String("a\0b".into()),
                ),
                (
                    "control characters",
                    mongodb::bson::Bson::String("a\tb\nc\rd".into()),
                ),
                (
                    "outside the basic plane",
                    mongodb::bson::Bson::String("😀𝄞 שלום é".into()),
                ),
                (
                    "the empty string",
                    mongodb::bson::Bson::String(String::new()),
                ),
            ]);
        }
    }
}

/// The sabotage row `hostile_bytes` on the source `kind`.
fn bytes_that_are_not_utf8_are_delivered_or_fail_loudly(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            hostile(engine, &hostile_bytes(engine));
        }
        LiveSource::Mongo => {
            hostile_mongo(vec![(
                "bytes that are not UTF-8",
                mongodb::bson::Bson::Binary(mongodb::bson::Binary {
                    subtype: mongodb::bson::spec::BinarySubtype::Generic,
                    bytes: vec![0x00, 0xff, 0xfe, 0x80],
                }),
            )]);
        }
    }
}

/// The sabotage row `hostile_huge_cell` on the source `kind`.
fn a_huge_cell_is_delivered_or_fails_loudly(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            hostile(engine, &hostile_huge(engine));
        }
        LiveSource::Mongo => {
            hostile_mongo(vec![(
                "a string of HUGE bytes",
                mongodb::bson::Bson::String("x".repeat(HUGE)),
            )]);
        }
    }
}

/// The sabotage row `hostile_numbers` on the source `kind`.
fn the_ends_of_each_numeric_type_are_delivered_or_fail_loudly(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            hostile(engine, &hostile_numbers(engine));
        }
        LiveSource::Mongo => {
            hostile_mongo(vec![
                ("the least int64", mongodb::bson::Bson::Int64(i64::MIN)),
                ("the greatest int64", mongodb::bson::Bson::Int64(i64::MAX)),
                ("NaN", mongodb::bson::Bson::Double(f64::NAN)),
                ("infinity", mongodb::bson::Bson::Double(f64::INFINITY)),
                ("the greatest double", mongodb::bson::Bson::Double(f64::MAX)),
            ]);
        }
    }
}

/// The sabotage row `hostile_dates` on the source `kind`.
fn the_ends_of_each_date_type_are_delivered_or_fail_loudly(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            hostile(engine, &hostile_dates(engine));
        }
        LiveSource::Mongo => {
            hostile_mongo(vec![
                (
                    "the first date",
                    mongodb::bson::Bson::DateTime(mongodb::bson::DateTime::MIN),
                ),
                (
                    "the last date",
                    mongodb::bson::Bson::DateTime(mongodb::bson::DateTime::MAX),
                ),
                (
                    "the year 1",
                    mongodb::bson::Bson::DateTime(mongodb::bson::DateTime::from_millis(
                        -62_135_596_800_000,
                    )),
                ),
                (
                    "the year 9999",
                    mongodb::bson::Bson::DateTime(mongodb::bson::DateTime::from_millis(
                        253_402_300_799_999,
                    )),
                ),
            ]);
        }
    }
}

/// The sabotage row `refusal_state_lock_timeout` on the source `kind`.
fn a_state_reset_waiting_beside_a_live_run_times_out_and_is_walked_out(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            lock_wait_times_out_sql(engine);
        }
        LiveSource::Mongo => {
            lock_wait_times_out(|| mongo_live_export("sab_wait"));
        }
    }
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_changed_cursor_column_is_refused_and_walked_out_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_changed_cursor_column_is_refused_and_walked_out(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_changed_cursor_column_is_refused_and_walked_out_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_changed_cursor_column_is_refused_and_walked_out(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_changed_cursor_column_is_refused_and_walked_out_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_changed_cursor_column_is_refused_and_walked_out(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_changed_cursor_column_is_refused_and_walked_out_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_changed_cursor_column_is_refused_and_walked_out(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stored_cursor_of_another_type_is_refused_or_reads_the_table_again_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_stored_cursor_of_another_type_is_refused_or_reads_the_table_again(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stored_cursor_of_another_type_is_refused_or_reads_the_table_again_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_stored_cursor_of_another_type_is_refused_or_reads_the_table_again(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stored_cursor_of_another_type_is_refused_or_reads_the_table_again_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_stored_cursor_of_another_type_is_refused_or_reads_the_table_again(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stored_cursor_of_another_type_is_refused_or_reads_the_table_again_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_stored_cursor_of_another_type_is_refused_or_reads_the_table_again(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cursor_past_the_manifest_is_refused_and_walked_out_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_cursor_past_the_manifest_is_refused_and_walked_out(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cursor_past_the_manifest_is_refused_and_walked_out_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_cursor_past_the_manifest_is_refused_and_walked_out(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cursor_past_the_manifest_is_refused_and_walked_out_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_cursor_past_the_manifest_is_refused_and_walked_out(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cursor_past_the_manifest_is_refused_and_walked_out_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_cursor_past_the_manifest_is_refused_and_walked_out(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_source_whose_newest_rows_are_gone_is_refused_and_walked_out_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_source_whose_newest_rows_are_gone_is_refused_and_walked_out(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_source_whose_newest_rows_are_gone_is_refused_and_walked_out_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_source_whose_newest_rows_are_gone_is_refused_and_walked_out(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_source_whose_newest_rows_are_gone_is_refused_and_walked_out_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_source_whose_newest_rows_are_gone_is_refused_and_walked_out(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_source_whose_newest_rows_are_gone_is_refused_and_walked_out_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_source_whose_newest_rows_are_gone_is_refused_and_walked_out(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_source_whose_newest_rows_are_gone_is_refused_and_walked_out_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_source_whose_newest_rows_are_gone_is_refused_and_walked_out(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_repointed_incremental_export_is_refused_and_walked_out_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_repointed_incremental_export_is_refused_and_walked_out(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_repointed_incremental_export_is_refused_and_walked_out_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_repointed_incremental_export_is_refused_and_walked_out(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_repointed_incremental_export_is_refused_and_walked_out_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_repointed_incremental_export_is_refused_and_walked_out(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_repointed_incremental_export_is_refused_and_walked_out_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_repointed_incremental_export_is_refused_and_walked_out(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unfinished_chunk_run_under_another_mode_is_refused_and_walked_out_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_unfinished_chunk_run_under_another_mode_is_refused_and_walked_out(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unfinished_chunk_run_under_another_mode_is_refused_and_walked_out_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_unfinished_chunk_run_under_another_mode_is_refused_and_walked_out(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unfinished_chunk_run_under_another_mode_is_refused_and_walked_out_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_unfinished_chunk_run_under_another_mode_is_refused_and_walked_out(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unfinished_chunk_run_under_another_mode_is_refused_and_walked_out_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_unfinished_chunk_run_under_another_mode_is_refused_and_walked_out(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_changed_chunk_plan_is_refused_on_resume_and_walked_out_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_changed_chunk_plan_is_refused_on_resume_and_walked_out(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_changed_chunk_plan_is_refused_on_resume_and_walked_out_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_changed_chunk_plan_is_refused_on_resume_and_walked_out(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_changed_chunk_plan_is_refused_on_resume_and_walked_out_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_changed_chunk_plan_is_refused_on_resume_and_walked_out(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_changed_chunk_plan_is_refused_on_resume_and_walked_out_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_changed_chunk_plan_is_refused_on_resume_and_walked_out(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_changed_run_shape_is_refused_on_resume_and_walked_out_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_changed_run_shape_is_refused_on_resume_and_walked_out(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_changed_run_shape_is_refused_on_resume_and_walked_out_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_changed_run_shape_is_refused_on_resume_and_walked_out(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_changed_run_shape_is_refused_on_resume_and_walked_out_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_changed_run_shape_is_refused_on_resume_and_walked_out(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_changed_run_shape_is_refused_on_resume_and_walked_out_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_changed_run_shape_is_refused_on_resume_and_walked_out(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn broken_chunk_windows_are_refused_on_resume_and_walked_out_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    broken_chunk_windows_are_refused_on_resume_and_walked_out(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn broken_chunk_windows_are_refused_on_resume_and_walked_out_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    broken_chunk_windows_are_refused_on_resume_and_walked_out(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn broken_chunk_windows_are_refused_on_resume_and_walked_out_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    broken_chunk_windows_are_refused_on_resume_and_walked_out(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn broken_chunk_windows_are_refused_on_resume_and_walked_out_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    broken_chunk_windows_are_refused_on_resume_and_walked_out(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unfinished_sequential_keyset_run_under_parallel_is_refused_and_walked_out_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_unfinished_sequential_keyset_run_under_parallel_is_refused_and_walked_out(
        SourceType::Postgres,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unfinished_sequential_keyset_run_under_parallel_is_refused_and_walked_out_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_unfinished_sequential_keyset_run_under_parallel_is_refused_and_walked_out(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unfinished_sequential_keyset_run_under_parallel_is_refused_and_walked_out_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_unfinished_sequential_keyset_run_under_parallel_is_refused_and_walked_out(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unfinished_sequential_keyset_run_under_parallel_is_refused_and_walked_out_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_unfinished_sequential_keyset_run_under_parallel_is_refused_and_walked_out(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_newer_state_schema_is_refused_and_walked_out_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_newer_state_schema_is_refused_and_walked_out(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_newer_state_schema_is_refused_and_walked_out_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_newer_state_schema_is_refused_and_walked_out(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_newer_state_schema_is_refused_and_walked_out_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_newer_state_schema_is_refused_and_walked_out(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_newer_state_schema_is_refused_and_walked_out_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_newer_state_schema_is_refused_and_walked_out(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_newer_state_schema_is_refused_and_walked_out_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_newer_state_schema_is_refused_and_walked_out(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_chunk_checkpoint_removed_under_its_run_is_refused_and_walked_out_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_chunk_checkpoint_removed_under_its_run_is_refused_and_walked_out(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_chunk_checkpoint_removed_under_its_run_is_refused_and_walked_out_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_chunk_checkpoint_removed_under_its_run_is_refused_and_walked_out(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_chunk_checkpoint_removed_under_its_run_is_refused_and_walked_out_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_chunk_checkpoint_removed_under_its_run_is_refused_and_walked_out(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_chunk_checkpoint_removed_under_its_run_is_refused_and_walked_out_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_chunk_checkpoint_removed_under_its_run_is_refused_and_walked_out(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_export_whose_destination_path_is_edited_is_refused_and_walked_out_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_incremental_export_whose_destination_path_is_edited_is_refused_and_walked_out(
        SourceType::Postgres,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_export_whose_destination_path_is_edited_is_refused_and_walked_out_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_incremental_export_whose_destination_path_is_edited_is_refused_and_walked_out(
        SourceType::Mysql,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_export_whose_destination_path_is_edited_is_refused_and_walked_out_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_incremental_export_whose_destination_path_is_edited_is_refused_and_walked_out(
        SourceType::Mssql,
    )
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_export_whose_destination_path_is_edited_is_refused_and_walked_out_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_incremental_export_whose_destination_path_is_edited_is_refused_and_walked_out(
        SourceType::Oracle,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_export_whose_destination_path_is_edited_is_refused_and_walked_out_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    an_incremental_export_whose_destination_path_is_edited_is_refused_and_walked_out(
        SourceType::Mongo,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_export_reached_under_another_host_spelling_is_refused_and_walked_out_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_incremental_export_reached_under_another_host_spelling_is_refused_and_walked_out(
        SourceType::Postgres,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_export_reached_under_another_host_spelling_is_refused_and_walked_out_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_incremental_export_reached_under_another_host_spelling_is_refused_and_walked_out(
        SourceType::Mysql,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_export_reached_under_another_host_spelling_is_refused_and_walked_out_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_incremental_export_reached_under_another_host_spelling_is_refused_and_walked_out(
        SourceType::Mssql,
    )
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_export_reached_under_another_host_spelling_is_refused_and_walked_out_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_incremental_export_reached_under_another_host_spelling_is_refused_and_walked_out(
        SourceType::Oracle,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_export_reached_under_another_host_spelling_is_refused_and_walked_out_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    an_incremental_export_reached_under_another_host_spelling_is_refused_and_walked_out(
        SourceType::Mongo,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_interrupted_run_reached_under_another_host_spelling_is_refused_and_walked_out_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_interrupted_run_reached_under_another_host_spelling_is_refused_and_walked_out(
        SourceType::Postgres,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_interrupted_run_reached_under_another_host_spelling_is_refused_and_walked_out_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_interrupted_run_reached_under_another_host_spelling_is_refused_and_walked_out(
        SourceType::Mysql,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_interrupted_run_reached_under_another_host_spelling_is_refused_and_walked_out_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_interrupted_run_reached_under_another_host_spelling_is_refused_and_walked_out(
        SourceType::Mssql,
    )
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_interrupted_run_reached_under_another_host_spelling_is_refused_and_walked_out_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_interrupted_run_reached_under_another_host_spelling_is_refused_and_walked_out(
        SourceType::Oracle,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_interrupted_run_reached_under_another_host_spelling_is_refused_and_walked_out_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    an_interrupted_run_reached_under_another_host_spelling_is_refused_and_walked_out(
        SourceType::Mongo,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_renamed_export_is_refused_and_walked_out_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_renamed_export_is_refused_and_walked_out(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_renamed_export_is_refused_and_walked_out_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_renamed_export_is_refused_and_walked_out(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_renamed_export_is_refused_and_walked_out_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_renamed_export_is_refused_and_walked_out(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_renamed_export_is_refused_and_walked_out_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_renamed_export_is_refused_and_walked_out(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_renamed_export_is_refused_and_walked_out_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_renamed_export_is_refused_and_walked_out(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_export_whose_state_was_lost_is_refused_and_walked_out_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_export_whose_state_was_lost_is_refused_and_walked_out(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_export_whose_state_was_lost_is_refused_and_walked_out_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_export_whose_state_was_lost_is_refused_and_walked_out(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_export_whose_state_was_lost_is_refused_and_walked_out_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_export_whose_state_was_lost_is_refused_and_walked_out(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_export_whose_state_was_lost_is_refused_and_walked_out_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_export_whose_state_was_lost_is_refused_and_walked_out(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_export_whose_state_was_lost_is_refused_and_walked_out_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    an_export_whose_state_was_lost_is_refused_and_walked_out(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_sees_a_truncated_manifest_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    validate_sees_a_truncated_manifest(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_sees_a_truncated_manifest_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    validate_sees_a_truncated_manifest(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_sees_a_truncated_manifest_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    validate_sees_a_truncated_manifest(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_sees_a_truncated_manifest_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    validate_sees_a_truncated_manifest(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_sees_a_truncated_manifest_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    validate_sees_a_truncated_manifest(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_sees_a_manifest_that_is_not_json_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    validate_sees_a_manifest_that_is_not_json(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_sees_a_manifest_that_is_not_json_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    validate_sees_a_manifest_that_is_not_json(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_sees_a_manifest_that_is_not_json_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    validate_sees_a_manifest_that_is_not_json(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_sees_a_manifest_that_is_not_json_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    validate_sees_a_manifest_that_is_not_json(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_sees_a_manifest_that_is_not_json_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    validate_sees_a_manifest_that_is_not_json(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_sees_a_manifest_that_drops_a_part_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    validate_sees_a_manifest_that_drops_a_part(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_sees_a_manifest_that_drops_a_part_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    validate_sees_a_manifest_that_drops_a_part(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_sees_a_manifest_that_drops_a_part_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    validate_sees_a_manifest_that_drops_a_part(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_sees_a_manifest_that_drops_a_part_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    validate_sees_a_manifest_that_drops_a_part(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_sees_a_manifest_that_drops_a_part_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    validate_sees_a_manifest_that_drops_a_part(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_sees_a_manifest_naming_a_part_that_is_not_there_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    validate_sees_a_manifest_naming_a_part_that_is_not_there(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_sees_a_manifest_naming_a_part_that_is_not_there_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    validate_sees_a_manifest_naming_a_part_that_is_not_there(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_sees_a_manifest_naming_a_part_that_is_not_there_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    validate_sees_a_manifest_naming_a_part_that_is_not_there(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_sees_a_manifest_naming_a_part_that_is_not_there_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    validate_sees_a_manifest_naming_a_part_that_is_not_there(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_sees_a_manifest_naming_a_part_that_is_not_there_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    validate_sees_a_manifest_naming_a_part_that_is_not_there(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_fails_on_a_marker_without_a_manifest_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    validate_fails_on_a_marker_without_a_manifest(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_fails_on_a_marker_without_a_manifest_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    validate_fails_on_a_marker_without_a_manifest(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_fails_on_a_marker_without_a_manifest_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    validate_fails_on_a_marker_without_a_manifest(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_fails_on_a_marker_without_a_manifest_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    validate_fails_on_a_marker_without_a_manifest(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_fails_on_a_marker_without_a_manifest_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    validate_fails_on_a_marker_without_a_manifest(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_restores_a_removed_success_marker_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_run_restores_a_removed_success_marker(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_restores_a_removed_success_marker_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_run_restores_a_removed_success_marker(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_restores_a_removed_success_marker_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_run_restores_a_removed_success_marker(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_restores_a_removed_success_marker_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_run_restores_a_removed_success_marker(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_restores_a_removed_success_marker_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_run_restores_a_removed_success_marker(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_sees_a_truncated_part_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    validate_sees_a_truncated_part(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_sees_a_truncated_part_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    validate_sees_a_truncated_part(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_sees_a_truncated_part_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    validate_sees_a_truncated_part(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_sees_a_truncated_part_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    validate_sees_a_truncated_part(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_sees_a_truncated_part_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    validate_sees_a_truncated_part(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_sees_a_part_replaced_by_its_sibling_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    validate_sees_a_part_replaced_by_its_sibling(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_sees_a_part_replaced_by_its_sibling_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    validate_sees_a_part_replaced_by_its_sibling(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_sees_a_part_replaced_by_its_sibling_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    validate_sees_a_part_replaced_by_its_sibling(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_sees_a_part_replaced_by_its_sibling_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    validate_sees_a_part_replaced_by_its_sibling(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_sees_a_part_replaced_by_its_sibling_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    validate_sees_a_part_replaced_by_its_sibling(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_sees_a_removed_part_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    validate_sees_a_removed_part(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_sees_a_removed_part_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    validate_sees_a_removed_part(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_sees_a_removed_part_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    validate_sees_a_removed_part(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_sees_a_removed_part_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    validate_sees_a_removed_part(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_sees_a_removed_part_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    validate_sees_a_removed_part(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_fails_on_a_removed_prefix_of_a_recorded_delivery_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    validate_fails_on_a_removed_prefix_of_a_recorded_delivery(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_fails_on_a_removed_prefix_of_a_recorded_delivery_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    validate_fails_on_a_removed_prefix_of_a_recorded_delivery(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_fails_on_a_removed_prefix_of_a_recorded_delivery_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    validate_fails_on_a_removed_prefix_of_a_recorded_delivery(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_fails_on_a_removed_prefix_of_a_recorded_delivery_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    validate_fails_on_a_removed_prefix_of_a_recorded_delivery(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_fails_on_a_removed_prefix_of_a_recorded_delivery_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    validate_fails_on_a_removed_prefix_of_a_recorded_delivery(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_over_a_task_marked_completed_delivers_or_refuses_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_resume_over_a_task_marked_completed_delivers_or_refuses(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_over_a_task_marked_completed_delivers_or_refuses_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_resume_over_a_task_marked_completed_delivers_or_refuses(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_over_a_task_marked_completed_delivers_or_refuses_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_resume_over_a_task_marked_completed_delivers_or_refuses(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_over_a_task_marked_completed_delivers_or_refuses_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_resume_over_a_task_marked_completed_delivers_or_refuses(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_over_edited_task_bounds_delivers_or_refuses_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_resume_over_edited_task_bounds_delivers_or_refuses(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_over_edited_task_bounds_delivers_or_refuses_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_resume_over_edited_task_bounds_delivers_or_refuses(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_over_edited_task_bounds_delivers_or_refuses_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_resume_over_edited_task_bounds_delivers_or_refuses(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_over_edited_task_bounds_delivers_or_refuses_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_resume_over_edited_task_bounds_delivers_or_refuses(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_over_deleted_tasks_delivers_or_refuses_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_resume_over_deleted_tasks_delivers_or_refuses(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_over_deleted_tasks_delivers_or_refuses_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_resume_over_deleted_tasks_delivers_or_refuses(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_over_deleted_tasks_delivers_or_refuses_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_resume_over_deleted_tasks_delivers_or_refuses(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_over_deleted_tasks_delivers_or_refuses_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_resume_over_deleted_tasks_delivers_or_refuses(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_over_a_deleted_chunk_run_delivers_or_refuses_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_resume_over_a_deleted_chunk_run_delivers_or_refuses(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_over_a_deleted_chunk_run_delivers_or_refuses_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_resume_over_a_deleted_chunk_run_delivers_or_refuses(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_over_a_deleted_chunk_run_delivers_or_refuses_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_resume_over_a_deleted_chunk_run_delivers_or_refuses(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_over_a_deleted_chunk_run_delivers_or_refuses_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_resume_over_a_deleted_chunk_run_delivers_or_refuses(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_over_a_chunk_run_marked_completed_delivers_or_refuses_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_resume_over_a_chunk_run_marked_completed_delivers_or_refuses(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_over_a_chunk_run_marked_completed_delivers_or_refuses_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_resume_over_a_chunk_run_marked_completed_delivers_or_refuses(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_over_a_chunk_run_marked_completed_delivers_or_refuses_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_resume_over_a_chunk_run_marked_completed_delivers_or_refuses(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_over_a_chunk_run_marked_completed_delivers_or_refuses_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_resume_over_a_chunk_run_marked_completed_delivers_or_refuses(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_edited_plan_fingerprint_delivers_or_is_refused_by_code_and_led_out_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_edited_plan_fingerprint_delivers_or_is_refused_by_code_and_led_out(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_edited_plan_fingerprint_delivers_or_is_refused_by_code_and_led_out_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_edited_plan_fingerprint_delivers_or_is_refused_by_code_and_led_out(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_edited_plan_fingerprint_delivers_or_is_refused_by_code_and_led_out_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_edited_plan_fingerprint_delivers_or_is_refused_by_code_and_led_out(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_edited_plan_fingerprint_delivers_or_is_refused_by_code_and_led_out_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_edited_plan_fingerprint_delivers_or_is_refused_by_code_and_led_out(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_over_a_truncated_committed_part_delivers_or_refuses_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_resume_over_a_truncated_committed_part_delivers_or_refuses(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_over_a_truncated_committed_part_delivers_or_refuses_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_resume_over_a_truncated_committed_part_delivers_or_refuses(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_over_a_truncated_committed_part_delivers_or_refuses_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_resume_over_a_truncated_committed_part_delivers_or_refuses(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_over_a_truncated_committed_part_delivers_or_refuses_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_resume_over_a_truncated_committed_part_delivers_or_refuses(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_over_a_removed_committed_part_delivers_or_refuses_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_resume_over_a_removed_committed_part_delivers_or_refuses(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_over_a_removed_committed_part_delivers_or_refuses_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_resume_over_a_removed_committed_part_delivers_or_refuses(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_over_a_removed_committed_part_delivers_or_refuses_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_resume_over_a_removed_committed_part_delivers_or_refuses(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_over_a_removed_committed_part_delivers_or_refuses_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_resume_over_a_removed_committed_part_delivers_or_refuses(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_over_a_declared_chunk_missing_from_file_log_delivers_the_source_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_resume_over_a_declared_chunk_missing_from_file_log_delivers_the_source(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_over_a_declared_chunk_missing_from_file_log_delivers_the_source_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_resume_over_a_declared_chunk_missing_from_file_log_delivers_the_source(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_over_a_declared_chunk_missing_from_file_log_delivers_the_source_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_resume_over_a_declared_chunk_missing_from_file_log_delivers_the_source(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_over_a_declared_chunk_missing_from_file_log_delivers_the_source_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_resume_over_a_declared_chunk_missing_from_file_log_delivers_the_source(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_over_a_replaced_committed_part_delivers_or_refuses_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_resume_over_a_replaced_committed_part_delivers_or_refuses(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_over_a_replaced_committed_part_delivers_or_refuses_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_resume_over_a_replaced_committed_part_delivers_or_refuses(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_over_a_replaced_committed_part_delivers_or_refuses_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_resume_over_a_replaced_committed_part_delivers_or_refuses(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_over_a_replaced_committed_part_delivers_or_refuses_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_resume_over_a_replaced_committed_part_delivers_or_refuses(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_under_verify_content_over_a_part_replaced_at_its_size_delivers_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_resume_under_verify_content_over_a_part_replaced_at_its_size_delivers(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_under_verify_content_over_a_part_replaced_at_its_size_delivers_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_resume_under_verify_content_over_a_part_replaced_at_its_size_delivers(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_under_verify_content_over_a_part_replaced_at_its_size_delivers_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_resume_under_verify_content_over_a_part_replaced_at_its_size_delivers(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_under_verify_content_over_a_part_replaced_at_its_size_delivers_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_resume_under_verify_content_over_a_part_replaced_at_its_size_delivers(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cursor_moved_back_delivers_or_refuses_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_cursor_moved_back_delivers_or_refuses(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cursor_moved_back_delivers_or_refuses_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_cursor_moved_back_delivers_or_refuses(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cursor_moved_back_delivers_or_refuses_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_cursor_moved_back_delivers_or_refuses(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cursor_moved_back_delivers_or_refuses_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_cursor_moved_back_delivers_or_refuses(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cursor_moved_forward_delivers_or_is_refused_by_code_and_led_out_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_cursor_moved_forward_delivers_or_is_refused_by_code_and_led_out(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cursor_moved_forward_delivers_or_is_refused_by_code_and_led_out_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_cursor_moved_forward_delivers_or_is_refused_by_code_and_led_out(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cursor_moved_forward_delivers_or_is_refused_by_code_and_led_out_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_cursor_moved_forward_delivers_or_is_refused_by_code_and_led_out(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cursor_moved_forward_delivers_or_is_refused_by_code_and_led_out_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_cursor_moved_forward_delivers_or_is_refused_by_code_and_led_out(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cursor_of_another_type_delivers_or_is_refused_by_code_and_led_out_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_cursor_of_another_type_delivers_or_is_refused_by_code_and_led_out(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cursor_of_another_type_delivers_or_is_refused_by_code_and_led_out_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_cursor_of_another_type_delivers_or_is_refused_by_code_and_led_out(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cursor_of_another_type_delivers_or_is_refused_by_code_and_led_out_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_cursor_of_another_type_delivers_or_is_refused_by_code_and_led_out(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cursor_of_another_type_delivers_or_is_refused_by_code_and_led_out_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_cursor_of_another_type_delivers_or_is_refused_by_code_and_led_out(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_old_unsourced_chunk_run_under_a_name_two_sources_share_is_refused_and_walked_out_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_old_unsourced_chunk_run_under_a_name_two_sources_share_is_refused_and_walked_out(
        SourceType::Postgres,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_old_unsourced_chunk_run_under_a_name_two_sources_share_is_refused_and_walked_out_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_old_unsourced_chunk_run_under_a_name_two_sources_share_is_refused_and_walked_out(
        SourceType::Mysql,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_old_unsourced_chunk_run_under_a_name_two_sources_share_is_refused_and_walked_out_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_old_unsourced_chunk_run_under_a_name_two_sources_share_is_refused_and_walked_out(
        SourceType::Mssql,
    )
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_old_unsourced_chunk_run_under_a_name_two_sources_share_is_refused_and_walked_out_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_old_unsourced_chunk_run_under_a_name_two_sources_share_is_refused_and_walked_out(
        SourceType::Oracle,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_old_unsourced_chunk_run_with_a_finished_run_after_it_is_refused_and_walked_out_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_old_unsourced_chunk_run_with_a_finished_run_after_it_is_refused_and_walked_out(
        SourceType::Postgres,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_old_unsourced_chunk_run_with_a_finished_run_after_it_is_refused_and_walked_out_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_old_unsourced_chunk_run_with_a_finished_run_after_it_is_refused_and_walked_out(
        SourceType::Mysql,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_old_unsourced_chunk_run_with_a_finished_run_after_it_is_refused_and_walked_out_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_old_unsourced_chunk_run_with_a_finished_run_after_it_is_refused_and_walked_out(
        SourceType::Mssql,
    )
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_old_unsourced_chunk_run_with_a_finished_run_after_it_is_refused_and_walked_out_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_old_unsourced_chunk_run_with_a_finished_run_after_it_is_refused_and_walked_out(
        SourceType::Oracle,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_over_edited_keyset_ranges_delivers_or_refuses_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_resume_over_edited_keyset_ranges_delivers_or_refuses(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_over_edited_keyset_ranges_delivers_or_refuses_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_resume_over_edited_keyset_ranges_delivers_or_refuses(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_over_edited_keyset_ranges_delivers_or_refuses_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_resume_over_edited_keyset_ranges_delivers_or_refuses(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_over_edited_keyset_ranges_delivers_or_refuses_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_resume_over_edited_keyset_ranges_delivers_or_refuses(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_run_whose_source_session_is_killed_delivers_or_fails_loudly_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_full_run_whose_source_session_is_killed_delivers_or_fails_loudly(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_run_whose_source_session_is_killed_delivers_or_fails_loudly_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_full_run_whose_source_session_is_killed_delivers_or_fails_loudly(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_run_whose_source_session_is_killed_delivers_or_fails_loudly_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_full_run_whose_source_session_is_killed_delivers_or_fails_loudly(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_run_whose_source_session_is_killed_delivers_or_fails_loudly_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_full_run_whose_source_session_is_killed_delivers_or_fails_loudly(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_run_whose_source_session_is_killed_delivers_or_fails_loudly_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_full_run_whose_source_session_is_killed_delivers_or_fails_loudly(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_incremental_run_whose_source_session_is_killed_delivers_or_fails_loudly_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_incremental_run_whose_source_session_is_killed_delivers_or_fails_loudly(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_incremental_run_whose_source_session_is_killed_delivers_or_fails_loudly_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_incremental_run_whose_source_session_is_killed_delivers_or_fails_loudly(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_incremental_run_whose_source_session_is_killed_delivers_or_fails_loudly_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_incremental_run_whose_source_session_is_killed_delivers_or_fails_loudly(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_incremental_run_whose_source_session_is_killed_delivers_or_fails_loudly_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_incremental_run_whose_source_session_is_killed_delivers_or_fails_loudly(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_run_whose_source_session_is_killed_delivers_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_range_run_whose_source_session_is_killed_delivers(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_run_whose_source_session_is_killed_delivers_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_range_run_whose_source_session_is_killed_delivers(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_run_whose_source_session_is_killed_delivers_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_range_run_whose_source_session_is_killed_delivers(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_run_whose_source_session_is_killed_delivers_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_range_run_whose_source_session_is_killed_delivers(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_checkpoint_run_whose_source_session_is_killed_delivers_or_fails_loudly_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_range_checkpoint_run_whose_source_session_is_killed_delivers_or_fails_loudly(
        SourceType::Postgres,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_checkpoint_run_whose_source_session_is_killed_delivers_or_fails_loudly_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_range_checkpoint_run_whose_source_session_is_killed_delivers_or_fails_loudly(
        SourceType::Mysql,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_checkpoint_run_whose_source_session_is_killed_delivers_or_fails_loudly_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_range_checkpoint_run_whose_source_session_is_killed_delivers_or_fails_loudly(
        SourceType::Mssql,
    )
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_checkpoint_run_whose_source_session_is_killed_delivers_or_fails_loudly_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_range_checkpoint_run_whose_source_session_is_killed_delivers_or_fails_loudly(
        SourceType::Oracle,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_run_whose_source_session_is_killed_delivers_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_keyset_run_whose_source_session_is_killed_delivers(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_run_whose_source_session_is_killed_delivers_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_keyset_run_whose_source_session_is_killed_delivers(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_run_whose_source_session_is_killed_delivers_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_keyset_run_whose_source_session_is_killed_delivers(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_run_whose_source_session_is_killed_delivers_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_keyset_run_whose_source_session_is_killed_delivers(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_checkpoint_run_whose_source_session_is_killed_delivers_or_fails_loudly_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_keyset_checkpoint_run_whose_source_session_is_killed_delivers_or_fails_loudly(
        SourceType::Postgres,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_checkpoint_run_whose_source_session_is_killed_delivers_or_fails_loudly_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_keyset_checkpoint_run_whose_source_session_is_killed_delivers_or_fails_loudly(
        SourceType::Mysql,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_checkpoint_run_whose_source_session_is_killed_delivers_or_fails_loudly_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_keyset_checkpoint_run_whose_source_session_is_killed_delivers_or_fails_loudly(
        SourceType::Mssql,
    )
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_checkpoint_run_whose_source_session_is_killed_delivers_or_fails_loudly_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_keyset_checkpoint_run_whose_source_session_is_killed_delivers_or_fails_loudly(
        SourceType::Oracle,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_parallel_run_whose_source_sessions_are_killed_delivers_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_range_parallel_run_whose_source_sessions_are_killed_delivers(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_parallel_run_whose_source_sessions_are_killed_delivers_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_range_parallel_run_whose_source_sessions_are_killed_delivers(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_parallel_run_whose_source_sessions_are_killed_delivers_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_range_parallel_run_whose_source_sessions_are_killed_delivers(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_parallel_run_whose_source_sessions_are_killed_delivers_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_range_parallel_run_whose_source_sessions_are_killed_delivers(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_parallel_run_whose_connections_are_cut_delivers_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_keyset_parallel_run_whose_connections_are_cut_delivers(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_parallel_run_whose_connections_are_cut_delivers_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_keyset_parallel_run_whose_connections_are_cut_delivers(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_parallel_run_whose_connections_are_cut_delivers_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_keyset_parallel_run_whose_connections_are_cut_delivers(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_parallel_run_whose_connections_are_cut_delivers_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_keyset_parallel_run_whose_connections_are_cut_delivers(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_parallel_run_whose_connections_are_cut_delivers_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_keyset_parallel_run_whose_connections_are_cut_delivers(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_run_whose_destination_turns_read_only_delivers_or_fails_loudly_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_range_run_whose_destination_turns_read_only_delivers_or_fails_loudly(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_run_whose_destination_turns_read_only_delivers_or_fails_loudly_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_range_run_whose_destination_turns_read_only_delivers_or_fails_loudly(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_run_whose_destination_turns_read_only_delivers_or_fails_loudly_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_range_run_whose_destination_turns_read_only_delivers_or_fails_loudly(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_run_whose_destination_turns_read_only_delivers_or_fails_loudly_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_range_run_whose_destination_turns_read_only_delivers_or_fails_loudly(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_checkpoint_run_whose_destination_turns_read_only_delivers_or_fails_loudly_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_range_checkpoint_run_whose_destination_turns_read_only_delivers_or_fails_loudly(
        SourceType::Postgres,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_checkpoint_run_whose_destination_turns_read_only_delivers_or_fails_loudly_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_range_checkpoint_run_whose_destination_turns_read_only_delivers_or_fails_loudly(
        SourceType::Mysql,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_checkpoint_run_whose_destination_turns_read_only_delivers_or_fails_loudly_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_range_checkpoint_run_whose_destination_turns_read_only_delivers_or_fails_loudly(
        SourceType::Mssql,
    )
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_checkpoint_run_whose_destination_turns_read_only_delivers_or_fails_loudly_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_range_checkpoint_run_whose_destination_turns_read_only_delivers_or_fails_loudly(
        SourceType::Oracle,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_checkpoint_run_whose_destination_turns_read_only_delivers_or_fails_loudly_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_range_checkpoint_run_whose_destination_turns_read_only_delivers_or_fails_loudly(
        SourceType::Mongo,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_incremental_run_whose_state_turns_read_only_delivers_or_fails_loudly_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_incremental_run_whose_state_turns_read_only_delivers_or_fails_loudly(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_incremental_run_whose_state_turns_read_only_delivers_or_fails_loudly_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_incremental_run_whose_state_turns_read_only_delivers_or_fails_loudly(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_incremental_run_whose_state_turns_read_only_delivers_or_fails_loudly_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_incremental_run_whose_state_turns_read_only_delivers_or_fails_loudly(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_incremental_run_whose_state_turns_read_only_delivers_or_fails_loudly_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_incremental_run_whose_state_turns_read_only_delivers_or_fails_loudly(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_run_whose_state_turns_read_only_delivers_or_fails_loudly_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_range_run_whose_state_turns_read_only_delivers_or_fails_loudly(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_run_whose_state_turns_read_only_delivers_or_fails_loudly_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_range_run_whose_state_turns_read_only_delivers_or_fails_loudly(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_run_whose_state_turns_read_only_delivers_or_fails_loudly_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_range_run_whose_state_turns_read_only_delivers_or_fails_loudly(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_run_whose_state_turns_read_only_delivers_or_fails_loudly_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_range_run_whose_state_turns_read_only_delivers_or_fails_loudly(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_checkpoint_run_whose_state_turns_read_only_delivers_or_fails_loudly_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_range_checkpoint_run_whose_state_turns_read_only_delivers_or_fails_loudly(
        SourceType::Postgres,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_checkpoint_run_whose_state_turns_read_only_delivers_or_fails_loudly_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_range_checkpoint_run_whose_state_turns_read_only_delivers_or_fails_loudly(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_checkpoint_run_whose_state_turns_read_only_delivers_or_fails_loudly_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_range_checkpoint_run_whose_state_turns_read_only_delivers_or_fails_loudly(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_checkpoint_run_whose_state_turns_read_only_delivers_or_fails_loudly_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_range_checkpoint_run_whose_state_turns_read_only_delivers_or_fails_loudly(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_checkpoint_run_whose_state_turns_read_only_delivers_or_fails_loudly_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_range_checkpoint_run_whose_state_turns_read_only_delivers_or_fails_loudly(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_whose_select_is_revoked_fails_loudly_and_recovers_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_run_whose_select_is_revoked_fails_loudly_and_recovers(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_whose_select_is_revoked_fails_loudly_and_recovers_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_run_whose_select_is_revoked_fails_loudly_and_recovers(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_whose_select_is_revoked_fails_loudly_and_recovers_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_run_whose_select_is_revoked_fails_loudly_and_recovers(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_whose_select_is_revoked_fails_loudly_and_recovers_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_run_whose_select_is_revoked_fails_loudly_and_recovers(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_whose_select_is_revoked_fails_loudly_and_recovers_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_run_whose_select_is_revoked_fails_loudly_and_recovers(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_state_reset_beside_a_live_run_is_refused_and_walked_out_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_state_reset_beside_a_live_run_is_refused_and_walked_out(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_state_reset_beside_a_live_run_is_refused_and_walked_out_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_state_reset_beside_a_live_run_is_refused_and_walked_out(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_state_reset_beside_a_live_run_is_refused_and_walked_out_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_state_reset_beside_a_live_run_is_refused_and_walked_out(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_state_reset_beside_a_live_run_is_refused_and_walked_out_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_state_reset_beside_a_live_run_is_refused_and_walked_out(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_state_reset_beside_a_live_run_is_refused_and_walked_out_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_state_reset_beside_a_live_run_is_refused_and_walked_out(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_state_reset_waiting_beside_a_live_run_times_out_and_is_walked_out_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_state_reset_waiting_beside_a_live_run_times_out_and_is_walked_out(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_state_reset_waiting_beside_a_live_run_times_out_and_is_walked_out_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_state_reset_waiting_beside_a_live_run_times_out_and_is_walked_out(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_state_reset_waiting_beside_a_live_run_times_out_and_is_walked_out_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_state_reset_waiting_beside_a_live_run_times_out_and_is_walked_out(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_state_reset_waiting_beside_a_live_run_times_out_and_is_walked_out_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_state_reset_waiting_beside_a_live_run_times_out_and_is_walked_out(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_state_reset_waiting_beside_a_live_run_times_out_and_is_walked_out_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_state_reset_waiting_beside_a_live_run_times_out_and_is_walked_out(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_second_incremental_run_beside_a_live_one_delivers_or_refuses_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_second_incremental_run_beside_a_live_one_delivers_or_refuses(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_second_incremental_run_beside_a_live_one_delivers_or_refuses_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_second_incremental_run_beside_a_live_one_delivers_or_refuses(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_second_incremental_run_beside_a_live_one_delivers_or_refuses_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_second_incremental_run_beside_a_live_one_delivers_or_refuses(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_second_incremental_run_beside_a_live_one_delivers_or_refuses_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_second_incremental_run_beside_a_live_one_delivers_or_refuses(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_second_range_run_beside_a_live_one_delivers_or_refuses_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_second_range_run_beside_a_live_one_delivers_or_refuses(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_second_range_run_beside_a_live_one_delivers_or_refuses_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_second_range_run_beside_a_live_one_delivers_or_refuses(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_second_range_run_beside_a_live_one_delivers_or_refuses_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_second_range_run_beside_a_live_one_delivers_or_refuses(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_second_range_run_beside_a_live_one_delivers_or_refuses_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_second_range_run_beside_a_live_one_delivers_or_refuses(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_second_keyset_run_beside_a_live_one_delivers_or_refuses_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_second_keyset_run_beside_a_live_one_delivers_or_refuses(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_second_keyset_run_beside_a_live_one_delivers_or_refuses_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_second_keyset_run_beside_a_live_one_delivers_or_refuses(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_second_keyset_run_beside_a_live_one_delivers_or_refuses_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_second_keyset_run_beside_a_live_one_delivers_or_refuses(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_second_keyset_run_beside_a_live_one_delivers_or_refuses_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_second_keyset_run_beside_a_live_one_delivers_or_refuses(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_second_keyset_checkpoint_run_beside_a_live_one_delivers_or_refuses_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_second_keyset_checkpoint_run_beside_a_live_one_delivers_or_refuses(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_second_keyset_checkpoint_run_beside_a_live_one_delivers_or_refuses_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_second_keyset_checkpoint_run_beside_a_live_one_delivers_or_refuses(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_second_keyset_checkpoint_run_beside_a_live_one_delivers_or_refuses_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_second_keyset_checkpoint_run_beside_a_live_one_delivers_or_refuses(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_second_keyset_checkpoint_run_beside_a_live_one_delivers_or_refuses_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_second_keyset_checkpoint_run_beside_a_live_one_delivers_or_refuses(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_runs_started_together_each_declare_their_own_part_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    incremental_runs_started_together_each_declare_their_own_part(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_runs_started_together_each_declare_their_own_part_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    incremental_runs_started_together_each_declare_their_own_part(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_runs_started_together_each_declare_their_own_part_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    incremental_runs_started_together_each_declare_their_own_part(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_runs_started_together_each_declare_their_own_part_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    incremental_runs_started_together_each_declare_their_own_part(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_state_reset_beside_a_live_incremental_run_delivers_or_refuses_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_state_reset_beside_a_live_incremental_run_delivers_or_refuses(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_state_reset_beside_a_live_incremental_run_delivers_or_refuses_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_state_reset_beside_a_live_incremental_run_delivers_or_refuses(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_state_reset_beside_a_live_incremental_run_delivers_or_refuses_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_state_reset_beside_a_live_incremental_run_delivers_or_refuses(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_state_reset_beside_a_live_incremental_run_delivers_or_refuses_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_state_reset_beside_a_live_incremental_run_delivers_or_refuses(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_deleted_lease_file_beside_a_live_run_delivers_or_refuses_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_deleted_lease_file_beside_a_live_run_delivers_or_refuses(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_deleted_lease_file_beside_a_live_run_delivers_or_refuses_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_deleted_lease_file_beside_a_live_run_delivers_or_refuses(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_deleted_lease_file_beside_a_live_run_delivers_or_refuses_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_deleted_lease_file_beside_a_live_run_delivers_or_refuses(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_deleted_lease_file_beside_a_live_run_delivers_or_refuses_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_deleted_lease_file_beside_a_live_run_delivers_or_refuses(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_deleted_lease_file_beside_a_live_run_delivers_or_refuses_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_deleted_lease_file_beside_a_live_run_delivers_or_refuses(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_beside_a_live_run_delivers_or_fails_loudly_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    validate_beside_a_live_run_delivers_or_fails_loudly(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_beside_a_live_run_delivers_or_fails_loudly_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    validate_beside_a_live_run_delivers_or_fails_loudly(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_beside_a_live_run_delivers_or_fails_loudly_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    validate_beside_a_live_run_delivers_or_fails_loudly(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_beside_a_live_run_delivers_or_fails_loudly_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    validate_beside_a_live_run_delivers_or_fails_loudly(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_beside_a_live_run_delivers_or_fails_loudly_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    validate_beside_a_live_run_delivers_or_fails_loudly(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn reconcile_beside_a_live_run_delivers_or_fails_loudly_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    reconcile_beside_a_live_run_delivers_or_fails_loudly(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn reconcile_beside_a_live_run_delivers_or_fails_loudly_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    reconcile_beside_a_live_run_delivers_or_fails_loudly(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn reconcile_beside_a_live_run_delivers_or_fails_loudly_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    reconcile_beside_a_live_run_delivers_or_fails_loudly(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn reconcile_beside_a_live_run_delivers_or_fails_loudly_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    reconcile_beside_a_live_run_delivers_or_fails_loudly(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn repair_beside_a_live_run_delivers_or_fails_loudly_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    repair_beside_a_live_run_delivers_or_fails_loudly(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn repair_beside_a_live_run_delivers_or_fails_loudly_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    repair_beside_a_live_run_delivers_or_fails_loudly(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn repair_beside_a_live_run_delivers_or_fails_loudly_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    repair_beside_a_live_run_delivers_or_fails_loudly(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn repair_beside_a_live_run_delivers_or_fails_loudly_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    repair_beside_a_live_run_delivers_or_fails_loudly(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn run_resume_over_a_task_marked_completed_delivers_or_refuses_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    run_resume_over_a_task_marked_completed_delivers_or_refuses(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn run_resume_over_a_task_marked_completed_delivers_or_refuses_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    run_resume_over_a_task_marked_completed_delivers_or_refuses(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn run_resume_over_a_task_marked_completed_delivers_or_refuses_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    run_resume_over_a_task_marked_completed_delivers_or_refuses(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn run_resume_over_a_task_marked_completed_delivers_or_refuses_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    run_resume_over_a_task_marked_completed_delivers_or_refuses(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn run_resume_over_edited_task_bounds_delivers_or_refuses_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    run_resume_over_edited_task_bounds_delivers_or_refuses(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn run_resume_over_edited_task_bounds_delivers_or_refuses_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    run_resume_over_edited_task_bounds_delivers_or_refuses(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn run_resume_over_edited_task_bounds_delivers_or_refuses_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    run_resume_over_edited_task_bounds_delivers_or_refuses(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn run_resume_over_edited_task_bounds_delivers_or_refuses_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    run_resume_over_edited_task_bounds_delivers_or_refuses(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn run_resume_over_deleted_tasks_delivers_or_refuses_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    run_resume_over_deleted_tasks_delivers_or_refuses(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn run_resume_over_deleted_tasks_delivers_or_refuses_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    run_resume_over_deleted_tasks_delivers_or_refuses(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn run_resume_over_deleted_tasks_delivers_or_refuses_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    run_resume_over_deleted_tasks_delivers_or_refuses(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn run_resume_over_deleted_tasks_delivers_or_refuses_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    run_resume_over_deleted_tasks_delivers_or_refuses(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn run_resume_over_a_truncated_committed_part_delivers_or_refuses_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    run_resume_over_a_truncated_committed_part_delivers_or_refuses(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn run_resume_over_a_truncated_committed_part_delivers_or_refuses_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    run_resume_over_a_truncated_committed_part_delivers_or_refuses(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn run_resume_over_a_truncated_committed_part_delivers_or_refuses_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    run_resume_over_a_truncated_committed_part_delivers_or_refuses(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn run_resume_over_a_truncated_committed_part_delivers_or_refuses_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    run_resume_over_a_truncated_committed_part_delivers_or_refuses(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn run_resume_over_a_replaced_committed_part_delivers_or_refuses_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    run_resume_over_a_replaced_committed_part_delivers_or_refuses(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn run_resume_over_a_replaced_committed_part_delivers_or_refuses_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    run_resume_over_a_replaced_committed_part_delivers_or_refuses(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn run_resume_over_a_replaced_committed_part_delivers_or_refuses_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    run_resume_over_a_replaced_committed_part_delivers_or_refuses(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn run_resume_over_a_replaced_committed_part_delivers_or_refuses_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    run_resume_over_a_replaced_committed_part_delivers_or_refuses(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_run_killed_at_each_point_recovers_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_full_run_killed_at_each_point_recovers(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_run_killed_at_each_point_recovers_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_full_run_killed_at_each_point_recovers(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_run_killed_at_each_point_recovers_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_full_run_killed_at_each_point_recovers(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_run_killed_at_each_point_recovers_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_full_run_killed_at_each_point_recovers(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_run_killed_at_each_point_recovers_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_full_run_killed_at_each_point_recovers(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_incremental_run_killed_at_each_point_recovers_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_incremental_run_killed_at_each_point_recovers(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_incremental_run_killed_at_each_point_recovers_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_incremental_run_killed_at_each_point_recovers(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_incremental_run_killed_at_each_point_recovers_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_incremental_run_killed_at_each_point_recovers(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_incremental_run_killed_at_each_point_recovers_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_incremental_run_killed_at_each_point_recovers(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_run_killed_at_each_point_recovers_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_range_run_killed_at_each_point_recovers(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_run_killed_at_each_point_recovers_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_range_run_killed_at_each_point_recovers(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_run_killed_at_each_point_recovers_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_range_run_killed_at_each_point_recovers(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_run_killed_at_each_point_recovers_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_range_run_killed_at_each_point_recovers(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_checkpoint_run_killed_at_each_point_recovers_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_range_checkpoint_run_killed_at_each_point_recovers(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_checkpoint_run_killed_at_each_point_recovers_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_range_checkpoint_run_killed_at_each_point_recovers(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_checkpoint_run_killed_at_each_point_recovers_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_range_checkpoint_run_killed_at_each_point_recovers(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_checkpoint_run_killed_at_each_point_recovers_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_range_checkpoint_run_killed_at_each_point_recovers(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_checkpoint_parallel_run_killed_at_each_point_recovers_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_range_checkpoint_parallel_run_killed_at_each_point_recovers(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_checkpoint_parallel_run_killed_at_each_point_recovers_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_range_checkpoint_parallel_run_killed_at_each_point_recovers(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_checkpoint_parallel_run_killed_at_each_point_recovers_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_range_checkpoint_parallel_run_killed_at_each_point_recovers(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_checkpoint_parallel_run_killed_at_each_point_recovers_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_range_checkpoint_parallel_run_killed_at_each_point_recovers(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_run_killed_at_each_point_recovers_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_keyset_run_killed_at_each_point_recovers(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_run_killed_at_each_point_recovers_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_keyset_run_killed_at_each_point_recovers(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_run_killed_at_each_point_recovers_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_keyset_run_killed_at_each_point_recovers(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_run_killed_at_each_point_recovers_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_keyset_run_killed_at_each_point_recovers(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_checkpoint_run_killed_at_each_point_recovers_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_keyset_checkpoint_run_killed_at_each_point_recovers(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_checkpoint_run_killed_at_each_point_recovers_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_keyset_checkpoint_run_killed_at_each_point_recovers(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_checkpoint_run_killed_at_each_point_recovers_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_keyset_checkpoint_run_killed_at_each_point_recovers(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_checkpoint_run_killed_at_each_point_recovers_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_keyset_checkpoint_run_killed_at_each_point_recovers(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_checkpoint_parallel_run_killed_at_each_point_recovers_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_keyset_checkpoint_parallel_run_killed_at_each_point_recovers(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_checkpoint_parallel_run_killed_at_each_point_recovers_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_keyset_checkpoint_parallel_run_killed_at_each_point_recovers(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_checkpoint_parallel_run_killed_at_each_point_recovers_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_keyset_checkpoint_parallel_run_killed_at_each_point_recovers(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_checkpoint_parallel_run_killed_at_each_point_recovers_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_keyset_checkpoint_parallel_run_killed_at_each_point_recovers(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_checkpoint_run_killed_before_the_source_grows_delivers_the_source_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_range_checkpoint_run_killed_before_the_source_grows_delivers_the_source(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_checkpoint_run_killed_before_the_source_grows_delivers_the_source_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_range_checkpoint_run_killed_before_the_source_grows_delivers_the_source(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_checkpoint_run_killed_before_the_source_grows_delivers_the_source_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_range_checkpoint_run_killed_before_the_source_grows_delivers_the_source(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_checkpoint_run_killed_before_the_source_grows_delivers_the_source_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_range_checkpoint_run_killed_before_the_source_grows_delivers_the_source(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_checkpoint_run_killed_before_the_source_grows_is_resumed_to_the_source_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_range_checkpoint_run_killed_before_the_source_grows_is_resumed_to_the_source(
        SourceType::Postgres,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_checkpoint_run_killed_before_the_source_grows_is_resumed_to_the_source_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_range_checkpoint_run_killed_before_the_source_grows_is_resumed_to_the_source(
        SourceType::Mysql,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_checkpoint_run_killed_before_the_source_grows_is_resumed_to_the_source_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_range_checkpoint_run_killed_before_the_source_grows_is_resumed_to_the_source(
        SourceType::Mssql,
    )
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_checkpoint_run_killed_before_the_source_grows_is_resumed_to_the_source_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_range_checkpoint_run_killed_before_the_source_grows_is_resumed_to_the_source(
        SourceType::Oracle,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_checkpoint_parallel_run_killed_before_the_source_grows_delivers_the_source_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_range_checkpoint_parallel_run_killed_before_the_source_grows_delivers_the_source(
        SourceType::Postgres,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_checkpoint_parallel_run_killed_before_the_source_grows_delivers_the_source_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_range_checkpoint_parallel_run_killed_before_the_source_grows_delivers_the_source(
        SourceType::Mysql,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_checkpoint_parallel_run_killed_before_the_source_grows_delivers_the_source_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_range_checkpoint_parallel_run_killed_before_the_source_grows_delivers_the_source(
        SourceType::Mssql,
    )
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_checkpoint_parallel_run_killed_before_the_source_grows_delivers_the_source_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_range_checkpoint_parallel_run_killed_before_the_source_grows_delivers_the_source(
        SourceType::Oracle,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_checkpoint_parallel_run_killed_before_the_source_grows_is_resumed_to_the_source_postgres()
 {
    let _driven = Driven::stack(SourceType::Postgres);
    a_range_checkpoint_parallel_run_killed_before_the_source_grows_is_resumed_to_the_source(
        SourceType::Postgres,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_checkpoint_parallel_run_killed_before_the_source_grows_is_resumed_to_the_source_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_range_checkpoint_parallel_run_killed_before_the_source_grows_is_resumed_to_the_source(
        SourceType::Mysql,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_checkpoint_parallel_run_killed_before_the_source_grows_is_resumed_to_the_source_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_range_checkpoint_parallel_run_killed_before_the_source_grows_is_resumed_to_the_source(
        SourceType::Mssql,
    )
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_checkpoint_parallel_run_killed_before_the_source_grows_is_resumed_to_the_source_oracle()
{
    let _driven = Driven::stack(SourceType::Oracle);
    a_range_checkpoint_parallel_run_killed_before_the_source_grows_is_resumed_to_the_source(
        SourceType::Oracle,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_checkpoint_run_killed_before_the_source_grows_delivers_the_source_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_keyset_checkpoint_run_killed_before_the_source_grows_delivers_the_source(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_checkpoint_run_killed_before_the_source_grows_delivers_the_source_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_keyset_checkpoint_run_killed_before_the_source_grows_delivers_the_source(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_checkpoint_run_killed_before_the_source_grows_delivers_the_source_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_keyset_checkpoint_run_killed_before_the_source_grows_delivers_the_source(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_checkpoint_run_killed_before_the_source_grows_delivers_the_source_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_keyset_checkpoint_run_killed_before_the_source_grows_delivers_the_source(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_checkpoint_parallel_run_killed_before_the_source_grows_delivers_the_source_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_keyset_checkpoint_parallel_run_killed_before_the_source_grows_delivers_the_source(
        SourceType::Postgres,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_checkpoint_parallel_run_killed_before_the_source_grows_delivers_the_source_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_keyset_checkpoint_parallel_run_killed_before_the_source_grows_delivers_the_source(
        SourceType::Mysql,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_checkpoint_parallel_run_killed_before_the_source_grows_delivers_the_source_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_keyset_checkpoint_parallel_run_killed_before_the_source_grows_delivers_the_source(
        SourceType::Mssql,
    )
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_checkpoint_parallel_run_killed_before_the_source_grows_delivers_the_source_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_keyset_checkpoint_parallel_run_killed_before_the_source_grows_delivers_the_source(
        SourceType::Oracle,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_checkpoint_parallel_run_with_no_recorded_top_killed_before_the_source_grows_delivers_the_source_postgres()
 {
    let _driven = Driven::stack(SourceType::Postgres);
    a_keyset_checkpoint_parallel_run_with_no_recorded_top_killed_before_the_source_grows_delivers_the_source(
        SourceType::Postgres,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_checkpoint_parallel_run_with_no_recorded_top_killed_before_the_source_grows_delivers_the_source_mysql()
 {
    let _driven = Driven::stack(SourceType::Mysql);
    a_keyset_checkpoint_parallel_run_with_no_recorded_top_killed_before_the_source_grows_delivers_the_source(
        SourceType::Mysql,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_checkpoint_parallel_run_with_no_recorded_top_killed_before_the_source_grows_delivers_the_source_mssql()
 {
    let _driven = Driven::stack(SourceType::Mssql);
    a_keyset_checkpoint_parallel_run_with_no_recorded_top_killed_before_the_source_grows_delivers_the_source(
        SourceType::Mssql,
    )
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_checkpoint_parallel_run_with_no_recorded_top_killed_before_the_source_grows_delivers_the_source_oracle()
 {
    let _driven = Driven::stack(SourceType::Oracle);
    a_keyset_checkpoint_parallel_run_with_no_recorded_top_killed_before_the_source_grows_delivers_the_source(
        SourceType::Oracle,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_killed_over_an_empty_table_before_it_fills_delivers_the_source_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_run_killed_over_an_empty_table_before_it_fills_delivers_the_source(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_killed_over_an_empty_table_before_it_fills_delivers_the_source_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_run_killed_over_an_empty_table_before_it_fills_delivers_the_source(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_killed_over_an_empty_table_before_it_fills_delivers_the_source_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_run_killed_over_an_empty_table_before_it_fills_delivers_the_source(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_killed_over_an_empty_table_before_it_fills_delivers_the_source_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_run_killed_over_an_empty_table_before_it_fills_delivers_the_source(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_killed_over_an_empty_table_before_it_fills_is_resumed_to_the_source_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_run_killed_over_an_empty_table_before_it_fills_is_resumed_to_the_source(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_killed_over_an_empty_table_before_it_fills_is_resumed_to_the_source_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_run_killed_over_an_empty_table_before_it_fills_is_resumed_to_the_source(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_killed_over_an_empty_table_before_it_fills_is_resumed_to_the_source_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_run_killed_over_an_empty_table_before_it_fills_is_resumed_to_the_source(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_killed_over_an_empty_table_before_it_fills_is_resumed_to_the_source_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_run_killed_over_an_empty_table_before_it_fills_is_resumed_to_the_source(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_chunk_run_whose_tasks_the_state_refuses_leaves_no_run_and_recovers_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_chunk_run_whose_tasks_the_state_refuses_leaves_no_run_and_recovers(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_chunk_run_whose_tasks_the_state_refuses_leaves_no_run_and_recovers_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_chunk_run_whose_tasks_the_state_refuses_leaves_no_run_and_recovers(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_chunk_run_whose_tasks_the_state_refuses_leaves_no_run_and_recovers_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_chunk_run_whose_tasks_the_state_refuses_leaves_no_run_and_recovers(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_chunk_run_whose_tasks_the_state_refuses_leaves_no_run_and_recovers_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_chunk_run_whose_tasks_the_state_refuses_leaves_no_run_and_recovers(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cursor_stored_before_destinations_were_recorded_continues_then_refuses_a_moved_destination_postgres()
 {
    let _driven = Driven::stack(SourceType::Postgres);
    a_cursor_stored_before_destinations_were_recorded_continues_then_refuses_a_moved_destination(
        SourceType::Postgres,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cursor_stored_before_destinations_were_recorded_continues_then_refuses_a_moved_destination_mysql()
 {
    let _driven = Driven::stack(SourceType::Mysql);
    a_cursor_stored_before_destinations_were_recorded_continues_then_refuses_a_moved_destination(
        SourceType::Mysql,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cursor_stored_before_destinations_were_recorded_continues_then_refuses_a_moved_destination_mssql()
 {
    let _driven = Driven::stack(SourceType::Mssql);
    a_cursor_stored_before_destinations_were_recorded_continues_then_refuses_a_moved_destination(
        SourceType::Mssql,
    )
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cursor_stored_before_destinations_were_recorded_continues_then_refuses_a_moved_destination_oracle()
 {
    let _driven = Driven::stack(SourceType::Oracle);
    a_cursor_stored_before_destinations_were_recorded_continues_then_refuses_a_moved_destination(
        SourceType::Oracle,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cursor_stored_before_destinations_were_recorded_continues_then_refuses_a_moved_destination_mongo()
 {
    let _driven = Driven::stack(SourceType::Mongo);
    a_cursor_stored_before_destinations_were_recorded_continues_then_refuses_a_moved_destination(
        SourceType::Mongo,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unfinished_run_whose_destination_path_is_edited_delivers_the_source_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_unfinished_run_whose_destination_path_is_edited_delivers_the_source(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unfinished_run_whose_destination_path_is_edited_delivers_the_source_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_unfinished_run_whose_destination_path_is_edited_delivers_the_source(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unfinished_run_whose_destination_path_is_edited_delivers_the_source_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_unfinished_run_whose_destination_path_is_edited_delivers_the_source(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unfinished_run_whose_destination_path_is_edited_delivers_the_source_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_unfinished_run_whose_destination_path_is_edited_delivers_the_source(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_export_whose_format_is_edited_is_refused_and_walked_out_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_incremental_export_whose_format_is_edited_is_refused_and_walked_out(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_export_whose_format_is_edited_is_refused_and_walked_out_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_incremental_export_whose_format_is_edited_is_refused_and_walked_out(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_export_whose_format_is_edited_is_refused_and_walked_out_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_incremental_export_whose_format_is_edited_is_refused_and_walked_out(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_export_whose_format_is_edited_is_refused_and_walked_out_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_incremental_export_whose_format_is_edited_is_refused_and_walked_out(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_export_whose_format_is_edited_is_refused_and_walked_out_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    an_incremental_export_whose_format_is_edited_is_refused_and_walked_out(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unfinished_run_whose_format_is_edited_is_refused_and_walked_out_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_unfinished_run_whose_format_is_edited_is_refused_and_walked_out(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unfinished_run_whose_format_is_edited_is_refused_and_walked_out_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_unfinished_run_whose_format_is_edited_is_refused_and_walked_out(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unfinished_run_whose_format_is_edited_is_refused_and_walked_out_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_unfinished_run_whose_format_is_edited_is_refused_and_walked_out(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unfinished_run_whose_format_is_edited_is_refused_and_walked_out_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_unfinished_run_whose_format_is_edited_is_refused_and_walked_out(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unfinished_run_whose_format_is_edited_is_refused_and_walked_out_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    an_unfinished_run_whose_format_is_edited_is_refused_and_walked_out(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unfinished_run_whose_format_is_edited_is_refused_twice_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_unfinished_run_whose_format_is_edited_is_refused_twice(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unfinished_run_whose_format_is_edited_is_refused_twice_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_unfinished_run_whose_format_is_edited_is_refused_twice(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unfinished_run_whose_format_is_edited_is_refused_twice_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_unfinished_run_whose_format_is_edited_is_refused_twice(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unfinished_run_whose_format_is_edited_is_refused_twice_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_unfinished_run_whose_format_is_edited_is_refused_twice(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_export_whose_compression_is_edited_delivers_the_source_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_incremental_export_whose_compression_is_edited_delivers_the_source(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_export_whose_compression_is_edited_delivers_the_source_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_incremental_export_whose_compression_is_edited_delivers_the_source(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_export_whose_compression_is_edited_delivers_the_source_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_incremental_export_whose_compression_is_edited_delivers_the_source(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_export_whose_compression_is_edited_delivers_the_source_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_incremental_export_whose_compression_is_edited_delivers_the_source(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_export_whose_tuning_is_edited_delivers_the_source_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_incremental_export_whose_tuning_is_edited_delivers_the_source(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_export_whose_tuning_is_edited_delivers_the_source_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_incremental_export_whose_tuning_is_edited_delivers_the_source(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_export_whose_tuning_is_edited_delivers_the_source_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_incremental_export_whose_tuning_is_edited_delivers_the_source(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_export_whose_tuning_is_edited_delivers_the_source_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_incremental_export_whose_tuning_is_edited_delivers_the_source(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_export_whose_destination_path_is_edited_delivers_the_source_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_full_export_whose_destination_path_is_edited_delivers_the_source(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_export_whose_destination_path_is_edited_delivers_the_source_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_full_export_whose_destination_path_is_edited_delivers_the_source(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_export_whose_destination_path_is_edited_delivers_the_source_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_full_export_whose_destination_path_is_edited_delivers_the_source(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_export_whose_destination_path_is_edited_delivers_the_source_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_full_export_whose_destination_path_is_edited_delivers_the_source(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_export_whose_destination_path_is_edited_delivers_the_source_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_full_export_whose_destination_path_is_edited_delivers_the_source(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_export_added_beside_an_incremental_one_and_removed_delivers_the_source_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_export_added_beside_an_incremental_one_and_removed_delivers_the_source(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_export_added_beside_an_incremental_one_and_removed_delivers_the_source_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_export_added_beside_an_incremental_one_and_removed_delivers_the_source(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_export_added_beside_an_incremental_one_and_removed_delivers_the_source_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_export_added_beside_an_incremental_one_and_removed_delivers_the_source(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_export_added_beside_an_incremental_one_and_removed_delivers_the_source_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_export_added_beside_an_incremental_one_and_removed_delivers_the_source(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_query_column_added_then_removed_loads_the_source_into_the_warehouse_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_query_column_added_then_removed_loads_the_source_into_the_warehouse(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_query_column_added_then_removed_loads_the_source_into_the_warehouse_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_query_column_added_then_removed_loads_the_source_into_the_warehouse(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_query_column_added_then_removed_loads_the_source_into_the_warehouse_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_query_column_added_then_removed_loads_the_source_into_the_warehouse(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_query_column_added_then_removed_loads_the_source_into_the_warehouse_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_query_column_added_then_removed_loads_the_source_into_the_warehouse(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_widened_source_column_is_refused_by_the_load_until_its_log_is_widened_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_widened_source_column_is_refused_by_the_load_until_its_log_is_widened(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_widened_source_column_is_refused_by_the_load_until_its_log_is_widened_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_widened_source_column_is_refused_by_the_load_until_its_log_is_widened(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_widened_source_column_is_refused_by_the_load_until_its_log_is_widened_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_widened_source_column_is_refused_by_the_load_until_its_log_is_widened(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_widened_source_column_is_refused_by_the_load_until_its_log_is_widened_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_widened_source_column_is_refused_by_the_load_until_its_log_is_widened(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_widened_source_column_is_refused_by_the_first_append_with_its_table_untouched_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_widened_source_column_is_refused_by_the_first_append_with_its_table_untouched(
        SourceType::Postgres,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_widened_source_column_is_refused_by_the_first_append_with_its_table_untouched_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_widened_source_column_is_refused_by_the_first_append_with_its_table_untouched(
        SourceType::Mysql,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_widened_source_column_is_refused_by_the_first_append_with_its_table_untouched_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_widened_source_column_is_refused_by_the_first_append_with_its_table_untouched(
        SourceType::Mssql,
    )
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_widened_source_column_is_refused_by_the_first_append_with_its_table_untouched_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_widened_source_column_is_refused_by_the_first_append_with_its_table_untouched(
        SourceType::Oracle,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_widened_source_column_is_refused_by_a_keyset_load_until_its_log_is_widened_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_widened_source_column_is_refused_by_a_keyset_load_until_its_log_is_widened(
        SourceType::Postgres,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_widened_source_column_is_refused_by_a_keyset_load_until_its_log_is_widened_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_widened_source_column_is_refused_by_a_keyset_load_until_its_log_is_widened(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_widened_source_column_is_refused_by_a_keyset_load_until_its_log_is_widened_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_widened_source_column_is_refused_by_a_keyset_load_until_its_log_is_widened(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_widened_source_column_is_refused_by_a_keyset_load_until_its_log_is_widened_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_widened_source_column_is_refused_by_a_keyset_load_until_its_log_is_widened(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_row_read_again_at_an_equal_cursor_replaces_the_loaded_one_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_row_read_again_at_an_equal_cursor_replaces_the_loaded_one(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_row_read_again_at_an_equal_cursor_replaces_the_loaded_one_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_row_read_again_at_an_equal_cursor_replaces_the_loaded_one(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_row_read_again_at_an_equal_cursor_replaces_the_loaded_one_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_row_read_again_at_an_equal_cursor_replaces_the_loaded_one(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_row_read_again_at_an_equal_cursor_replaces_the_loaded_one_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_row_read_again_at_an_equal_cursor_replaces_the_loaded_one(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_row_read_again_at_an_equal_cursor_replaces_the_loaded_one_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_row_read_again_at_an_equal_cursor_replaces_the_loaded_one(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_previous_release_after_this_build_delivers_or_refuses_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    the_previous_release_after_this_build_delivers_or_refuses(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_previous_release_after_this_build_delivers_or_refuses_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    the_previous_release_after_this_build_delivers_or_refuses(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_previous_release_after_this_build_delivers_or_refuses_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    the_previous_release_after_this_build_delivers_or_refuses(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn the_previous_release_after_this_build_delivers_or_refuses_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    the_previous_release_after_this_build_delivers_or_refuses(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_previous_release_after_this_build_delivers_or_refuses_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    the_previous_release_after_this_build_delivers_or_refuses(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_two_releases_taking_turns_deliver_or_refuse_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    the_two_releases_taking_turns_deliver_or_refuse(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_two_releases_taking_turns_deliver_or_refuse_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    the_two_releases_taking_turns_deliver_or_refuse(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_two_releases_taking_turns_deliver_or_refuse_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    the_two_releases_taking_turns_deliver_or_refuse(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn the_two_releases_taking_turns_deliver_or_refuse_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    the_two_releases_taking_turns_deliver_or_refuse(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_two_releases_taking_turns_deliver_or_refuse_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    the_two_releases_taking_turns_deliver_or_refuse(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn this_build_beside_a_live_run_of_the_previous_release_delivers_or_refuses_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    this_build_beside_a_live_run_of_the_previous_release_delivers_or_refuses(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn this_build_beside_a_live_run_of_the_previous_release_delivers_or_refuses_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    this_build_beside_a_live_run_of_the_previous_release_delivers_or_refuses(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn this_build_beside_a_live_run_of_the_previous_release_delivers_or_refuses_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    this_build_beside_a_live_run_of_the_previous_release_delivers_or_refuses(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn this_build_beside_a_live_run_of_the_previous_release_delivers_or_refuses_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    this_build_beside_a_live_run_of_the_previous_release_delivers_or_refuses(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_whose_destination_volume_fills_up_delivers_or_fails_loudly_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_run_whose_destination_volume_fills_up_delivers_or_fails_loudly(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_whose_destination_volume_fills_up_delivers_or_fails_loudly_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_run_whose_destination_volume_fills_up_delivers_or_fails_loudly(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_whose_destination_volume_fills_up_delivers_or_fails_loudly_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_run_whose_destination_volume_fills_up_delivers_or_fails_loudly(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_whose_destination_volume_fills_up_delivers_or_fails_loudly_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_run_whose_destination_volume_fills_up_delivers_or_fails_loudly(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_whose_destination_volume_fills_up_delivers_or_fails_loudly_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_run_whose_destination_volume_fills_up_delivers_or_fails_loudly(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_whose_state_volume_fills_up_delivers_or_fails_loudly_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_run_whose_state_volume_fills_up_delivers_or_fails_loudly(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_whose_state_volume_fills_up_delivers_or_fails_loudly_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_run_whose_state_volume_fills_up_delivers_or_fails_loudly(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_whose_state_volume_fills_up_delivers_or_fails_loudly_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_run_whose_state_volume_fills_up_delivers_or_fails_loudly(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_whose_state_volume_fills_up_delivers_or_fails_loudly_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_run_whose_state_volume_fills_up_delivers_or_fails_loudly(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_whose_state_volume_fills_up_delivers_or_fails_loudly_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_run_whose_state_volume_fills_up_delivers_or_fails_loudly(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_crashed_runs_rows_are_closed_by_the_next_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_crashed_runs_rows_are_closed_by_the_next(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_crashed_runs_rows_are_closed_by_the_next_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_crashed_runs_rows_are_closed_by_the_next(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_crashed_runs_rows_are_closed_by_the_next_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_crashed_runs_rows_are_closed_by_the_next(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_crashed_runs_rows_are_closed_by_the_next_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_crashed_runs_rows_are_closed_by_the_next(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_crashed_runs_rows_are_closed_by_the_next_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_crashed_runs_rows_are_closed_by_the_next(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_out_of_file_descriptors_fails_loudly_and_the_next_delivers_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_run_out_of_file_descriptors_fails_loudly_and_the_next_delivers(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_out_of_file_descriptors_fails_loudly_and_the_next_delivers_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_run_out_of_file_descriptors_fails_loudly_and_the_next_delivers(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_out_of_file_descriptors_fails_loudly_and_the_next_delivers_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_run_out_of_file_descriptors_fails_loudly_and_the_next_delivers(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_out_of_file_descriptors_fails_loudly_and_the_next_delivers_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_run_out_of_file_descriptors_fails_loudly_and_the_next_delivers(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_out_of_file_descriptors_fails_loudly_and_the_next_delivers_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_run_out_of_file_descriptors_fails_loudly_and_the_next_delivers(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_out_of_memory_leaves_no_success_and_the_next_delivers_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_run_out_of_memory_leaves_no_success_and_the_next_delivers(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_out_of_memory_leaves_no_success_and_the_next_delivers_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_run_out_of_memory_leaves_no_success_and_the_next_delivers(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_out_of_memory_leaves_no_success_and_the_next_delivers_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_run_out_of_memory_leaves_no_success_and_the_next_delivers(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_out_of_memory_leaves_no_success_and_the_next_delivers_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_run_out_of_memory_leaves_no_success_and_the_next_delivers(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_out_of_memory_leaves_no_success_and_the_next_delivers_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_run_out_of_memory_leaves_no_success_and_the_next_delivers(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_dropped_under_a_live_run_delivers_or_fails_loudly_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_column_dropped_under_a_live_run_delivers_or_fails_loudly(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_dropped_under_a_live_run_delivers_or_fails_loudly_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_column_dropped_under_a_live_run_delivers_or_fails_loudly(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_dropped_under_a_live_run_delivers_or_fails_loudly_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_column_dropped_under_a_live_run_delivers_or_fails_loudly(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_dropped_under_a_live_run_delivers_or_fails_loudly_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_column_dropped_under_a_live_run_delivers_or_fails_loudly(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_dropped_under_a_live_run_delivers_or_fails_loudly_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_column_dropped_under_a_live_run_delivers_or_fails_loudly(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_retyped_under_a_live_run_delivers_or_fails_loudly_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_column_retyped_under_a_live_run_delivers_or_fails_loudly(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_retyped_under_a_live_run_delivers_or_fails_loudly_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_column_retyped_under_a_live_run_delivers_or_fails_loudly(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_retyped_under_a_live_run_delivers_or_fails_loudly_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_column_retyped_under_a_live_run_delivers_or_fails_loudly(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_retyped_under_a_live_run_delivers_or_fails_loudly_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_column_retyped_under_a_live_run_delivers_or_fails_loudly(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_retyped_under_a_live_run_delivers_or_fails_loudly_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_column_retyped_under_a_live_run_delivers_or_fails_loudly(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_table_dropped_under_a_live_run_delivers_or_fails_loudly_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_table_dropped_under_a_live_run_delivers_or_fails_loudly(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_table_dropped_under_a_live_run_delivers_or_fails_loudly_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_table_dropped_under_a_live_run_delivers_or_fails_loudly(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_table_dropped_under_a_live_run_delivers_or_fails_loudly_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_table_dropped_under_a_live_run_delivers_or_fails_loudly(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_table_dropped_under_a_live_run_delivers_or_fails_loudly_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_table_dropped_under_a_live_run_delivers_or_fails_loudly(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_table_dropped_under_a_live_run_delivers_or_fails_loudly_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_table_dropped_under_a_live_run_delivers_or_fails_loudly(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn hostile_text_is_delivered_or_fails_loudly_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    hostile_text_is_delivered_or_fails_loudly(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn hostile_text_is_delivered_or_fails_loudly_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    hostile_text_is_delivered_or_fails_loudly(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn hostile_text_is_delivered_or_fails_loudly_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    hostile_text_is_delivered_or_fails_loudly(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn hostile_text_is_delivered_or_fails_loudly_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    hostile_text_is_delivered_or_fails_loudly(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn hostile_text_is_delivered_or_fails_loudly_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    hostile_text_is_delivered_or_fails_loudly(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn bytes_that_are_not_utf8_are_delivered_or_fail_loudly_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    bytes_that_are_not_utf8_are_delivered_or_fail_loudly(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn bytes_that_are_not_utf8_are_delivered_or_fail_loudly_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    bytes_that_are_not_utf8_are_delivered_or_fail_loudly(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn bytes_that_are_not_utf8_are_delivered_or_fail_loudly_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    bytes_that_are_not_utf8_are_delivered_or_fail_loudly(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn bytes_that_are_not_utf8_are_delivered_or_fail_loudly_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    bytes_that_are_not_utf8_are_delivered_or_fail_loudly(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn bytes_that_are_not_utf8_are_delivered_or_fail_loudly_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    bytes_that_are_not_utf8_are_delivered_or_fail_loudly(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_huge_cell_is_delivered_or_fails_loudly_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_huge_cell_is_delivered_or_fails_loudly(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_huge_cell_is_delivered_or_fails_loudly_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_huge_cell_is_delivered_or_fails_loudly(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_huge_cell_is_delivered_or_fails_loudly_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_huge_cell_is_delivered_or_fails_loudly(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_huge_cell_is_delivered_or_fails_loudly_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_huge_cell_is_delivered_or_fails_loudly(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_huge_cell_is_delivered_or_fails_loudly_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_huge_cell_is_delivered_or_fails_loudly(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_ends_of_each_numeric_type_are_delivered_or_fail_loudly_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    the_ends_of_each_numeric_type_are_delivered_or_fail_loudly(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_ends_of_each_numeric_type_are_delivered_or_fail_loudly_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    the_ends_of_each_numeric_type_are_delivered_or_fail_loudly(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_ends_of_each_numeric_type_are_delivered_or_fail_loudly_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    the_ends_of_each_numeric_type_are_delivered_or_fail_loudly(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn the_ends_of_each_numeric_type_are_delivered_or_fail_loudly_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    the_ends_of_each_numeric_type_are_delivered_or_fail_loudly(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_ends_of_each_numeric_type_are_delivered_or_fail_loudly_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    the_ends_of_each_numeric_type_are_delivered_or_fail_loudly(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_ends_of_each_date_type_are_delivered_or_fail_loudly_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    the_ends_of_each_date_type_are_delivered_or_fail_loudly(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_ends_of_each_date_type_are_delivered_or_fail_loudly_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    the_ends_of_each_date_type_are_delivered_or_fail_loudly(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_ends_of_each_date_type_are_delivered_or_fail_loudly_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    the_ends_of_each_date_type_are_delivered_or_fail_loudly(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn the_ends_of_each_date_type_are_delivered_or_fail_loudly_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    the_ends_of_each_date_type_are_delivered_or_fail_loudly(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_ends_of_each_date_type_are_delivered_or_fail_loudly_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    the_ends_of_each_date_type_are_delivered_or_fail_loudly(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_export_whose_state_is_dated_ahead_delivers_or_refuses_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_incremental_export_whose_state_is_dated_ahead_delivers_or_refuses(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_export_whose_state_is_dated_ahead_delivers_or_refuses_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_incremental_export_whose_state_is_dated_ahead_delivers_or_refuses(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_export_whose_state_is_dated_ahead_delivers_or_refuses_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_incremental_export_whose_state_is_dated_ahead_delivers_or_refuses(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_export_whose_state_is_dated_ahead_delivers_or_refuses_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_incremental_export_whose_state_is_dated_ahead_delivers_or_refuses(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unfinished_run_whose_state_is_dated_ahead_delivers_or_refuses_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_unfinished_run_whose_state_is_dated_ahead_delivers_or_refuses(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unfinished_run_whose_state_is_dated_ahead_delivers_or_refuses_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_unfinished_run_whose_state_is_dated_ahead_delivers_or_refuses(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unfinished_run_whose_state_is_dated_ahead_delivers_or_refuses_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_unfinished_run_whose_state_is_dated_ahead_delivers_or_refuses(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unfinished_run_whose_state_is_dated_ahead_delivers_or_refuses_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_unfinished_run_whose_state_is_dated_ahead_delivers_or_refuses(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_under_a_clock_set_before_the_last_run_delivers_or_refuses_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_run_under_a_clock_set_before_the_last_run_delivers_or_refuses(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_under_a_clock_set_before_the_last_run_delivers_or_refuses_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_run_under_a_clock_set_before_the_last_run_delivers_or_refuses(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_under_a_clock_set_before_the_last_run_delivers_or_refuses_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_run_under_a_clock_set_before_the_last_run_delivers_or_refuses(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_under_a_clock_set_before_the_last_run_delivers_or_refuses_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_run_under_a_clock_set_before_the_last_run_delivers_or_refuses(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_under_a_clock_set_before_the_last_run_delivers_or_refuses_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_run_under_a_clock_set_before_the_last_run_delivers_or_refuses(SourceType::Mongo)
}

// @generated end
