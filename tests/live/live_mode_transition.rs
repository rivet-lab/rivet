//! Mode transitions (ADR-0033): what an incremental export inherits from the export's previous mode.

use crate::common::need::{Mongo, needs};
use crate::common::*;
use rivet::config::SourceType;
use std::path::Path;

struct Stage(&'static str, &'static [&'static str]);

const FULL: Stage = Stage("full", &[]);
const TIME_WINDOW: Stage = Stage(
    "time_window",
    &["time_column: server_time", "days_window: 1"],
);
const RANGE_CHUNKED: Stage = Stage(
    "chunked",
    &[
        "chunk_column: id",
        "chunk_size: 4",
        "chunk_checkpoint: true",
    ],
);
const KEYSET: Stage = Stage("chunked", &["chunk_by_key: id", "chunk_size: 4"]);
const KEYSET_CHECKPOINT: Stage = Stage(
    "chunked",
    &[
        "chunk_by_key: id",
        "chunk_size: 4",
        "chunk_checkpoint: true",
    ],
);
const PARALLEL_KEYSET: Stage = Stage(
    "chunked",
    &["chunk_by_key: id", "chunk_size: 4", "parallel: 2"],
);
const PARALLEL_KEYSET_CHECKPOINT: Stage = Stage(
    "chunked",
    &[
        "chunk_by_key: id",
        "chunk_size: 4",
        "parallel: 2",
        "chunk_checkpoint: true",
    ],
);
const RANGE_CHUNKED_PLAIN: Stage = Stage("chunked", &["chunk_column: id", "chunk_size: 4"]);
const KEYSET_INCREMENTAL_ID: Stage = Stage(
    "chunked",
    &[
        "chunk_by_key: id",
        "chunk_size: 4",
        "chunk_checkpoint: true",
        "keyset_incremental: true",
    ],
);
const KEYSET_INCREMENTAL_EXT_ID: Stage = Stage(
    "chunked",
    &[
        "chunk_by_key: ext_id",
        "chunk_size: 4",
        "chunk_checkpoint: true",
        "keyset_incremental: true",
    ],
);
const PARALLEL_KEYSET_INCREMENTAL_ID: Stage = Stage(
    "chunked",
    &[
        "chunk_by_key: id",
        "chunk_size: 4",
        "parallel: 2",
        "chunk_checkpoint: true",
        "keyset_incremental: true",
    ],
);
const PARALLEL_KEYSET_INCREMENTAL_EXT_ID: Stage = Stage(
    "chunked",
    &[
        "chunk_by_key: ext_id",
        "chunk_size: 4",
        "parallel: 2",
        "chunk_checkpoint: true",
        "keyset_incremental: true",
    ],
);
const INCREMENTAL_ID: Stage = Stage("incremental", &["cursor_column: id"]);
const INCREMENTAL_TIME: Stage = Stage("incremental", &["cursor_column: server_time"]);
const INCREMENTAL_TIME_SETTLED: Stage = Stage(
    "incremental",
    &["cursor_column: server_time", "settle: { after: 1h }"],
);
const INCREMENTAL_COALESCE: Stage = Stage(
    "incremental",
    &[
        "cursor_column: server_time",
        "cursor_fallback_column: updated_at",
        "incremental_cursor_mode: coalesce",
    ],
);

enum Expect {
    Continues,
    FullPass,
    Refused(&'static [&'static str]),
}

fn transition(engine: SqlEngine, prior: Stage, next: Stage, expect: Expect) {
    transition_with(engine, prior, next, expect, |_| {});
}

/// Run `prior` over ids 1..=10, add ids 11..=13, restage the same rig to `next` in the same destination and check what its run adds.
fn transition_with(
    engine: SqlEngine,
    prior: Stage,
    next: Stage,
    expect: Expect,
    between: impl Fn(&Path),
) {
    engine.alive();
    let (table, _guard) = engine.range_table("mode_transition");
    engine.insert(&table, 1..=10, 180, Some(10));
    let dest = Stages::fresh();
    let added = || delivered_ids(engine, dest.added().path());

    let rig = staged_for(engine, engine.rig(&table), &prior, dest.path());
    rig.run_ok();
    assert_eq!(added(), (1..=10).collect::<Vec<_>>());
    between(&rig.config_path().with_file_name(".rivet_state.db"));

    engine.insert(&table, 11..=13, 170, Some(10));
    let rig = staged_for(engine, rig, &next, dest.path());
    match expect {
        Expect::Continues => {
            rig.run_ok();
            assert_eq!(added(), vec![11, 12, 13]);
        }
        Expect::FullPass => {
            rig.run_ok();
            assert_eq!(added(), (1..=13).collect::<Vec<_>>());
        }
        Expect::Refused(names) => {
            for command in ["check", "doctor", "plan"] {
                let out = rig.cli(&[command]);
                let said = String::from_utf8_lossy(&out.stderr);
                assert!(!out.status.success(), "{command} passes a refused run");
                assert!(said.contains("state reset"), "{command}: {said}");
            }
            let said = rig.run_expect_fail();
            for n in names {
                let n = &catalog_names(engine, n);
                assert!(said.contains(n.as_str()), "refusal must name {n}:\n{said}");
            }
            assert!(said.contains("state reset"), "{said}");
            assert!(added().is_empty(), "nothing exported");

            let reset = rig.cli(&["state", "reset", "--export", &table]);
            assert!(
                reset.status.success(),
                "{}",
                String::from_utf8_lossy(&reset.stderr)
            );
            rig.run_ok();
            assert_eq!(added(), (1..=13).collect::<Vec<_>>());
        }
    }
}

/// A MongoDB database of its own on the stand, and its name.
fn mongo_database(label: &str) -> (MongoTest, String) {
    let db = unique_name(label);
    (MongoTest::connect(27017, &db), db)
}

/// Export `_id` 1..=10 with `prior`, add 11..=13, switch to `page_size` + `resume`, check the first resumed run.
fn mongo_switch_to_resume(kind: SourceType, prior: Option<&str>, parallel: bool, expect: Expect) {
    let _mongo = needs::<Mongo>();
    let (m, db) = mongo_database("mt_mongo");
    m.seed_int_id("t", 10);
    let dest = Stages::fresh();
    let mut rig = Rig::mongo_batch("t").source_url(&mongo_url(kind, &db));
    if let Some(opts) = prior {
        rig = rig.mongo(opts);
    }
    let lines: &[&str] = if parallel { &["parallel: 2"] } else { &[] };
    let rig = rig
        .restage("full", lines)
        .dest_path(dest.path().to_path_buf());
    rig.run_ok();
    let added = || mongo_ids(dest.added().path());
    assert_eq!(added(), (1..=10).collect::<Vec<_>>());

    for i in 11..=13 {
        m.upsert_set("t", i, "v", "new");
    }
    let rig = rig.mongo("page_size: 4, resume: true").restage("full", &[]);
    match expect {
        Expect::Continues => {
            rig.run_ok();
            assert_eq!(added(), vec![11, 12, 13]);
        }
        Expect::FullPass => {
            rig.run_ok();
            assert_eq!(added(), (1..=13).collect::<Vec<_>>());
        }
        Expect::Refused(_) => unreachable!("no Mongo switch to resume is refused"),
    }
}

fn forget_cursor_column(state_db: &Path) {
    rusqlite::Connection::open(state_db)
        .unwrap()
        .execute("UPDATE export_state SET cursor_column = NULL", [])
        .unwrap();
}

/// A full export switched to incremental; on MongoDB to `resume`.
fn full_then_incremental(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Mongo => mongo_switch_to_resume(kind, None, false, Expect::FullPass),
        LiveSource::Sql(e) => transition(e, FULL, INCREMENTAL_ID, Expect::FullPass),
    }
}

fn time_window_then_incremental(e: SqlEngine) {
    transition(e, TIME_WINDOW, INCREMENTAL_ID, Expect::FullPass);
}

fn range_chunked_then_incremental(e: SqlEngine) {
    transition(e, RANGE_CHUNKED, INCREMENTAL_ID, Expect::FullPass);
}

/// A keyset export switched to incremental on its key; on MongoDB a paged export to `resume`.
fn keyset_then_incremental_same_key(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Mongo => {
            mongo_switch_to_resume(kind, Some("page_size: 4"), false, Expect::Continues)
        }
        LiveSource::Sql(e) => transition(e, KEYSET, INCREMENTAL_ID, Expect::Continues),
    }
}

fn keyset_checkpoint_then_incremental_same_key(e: SqlEngine) {
    transition(e, KEYSET_CHECKPOINT, INCREMENTAL_ID, Expect::Continues);
}

/// A parallel keyset export switched to incremental on its key; on MongoDB a parallel paged export to `resume`.
fn parallel_keyset_then_incremental_same_key(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Mongo => {
            mongo_switch_to_resume(kind, Some("page_size: 4"), true, Expect::Continues)
        }
        LiveSource::Sql(e) => transition(e, PARALLEL_KEYSET, INCREMENTAL_ID, Expect::Continues),
    }
}

fn keyset_then_incremental_other_column(e: SqlEngine) {
    transition(
        e,
        KEYSET_CHECKPOINT,
        INCREMENTAL_TIME,
        Expect::Refused(&["`id`", "`server_time`"]),
    );
}

/// Both keyset runners refuse: the parallel one reads its anchor in its own call (`run_keyset_parallel`).
fn keyset_incremental_key_change(e: SqlEngine) {
    transition(
        e,
        KEYSET_INCREMENTAL_ID,
        KEYSET_INCREMENTAL_EXT_ID,
        Expect::Refused(&["`id`", "`ext_id`"]),
    );
    transition(
        e,
        PARALLEL_KEYSET_INCREMENTAL_ID,
        PARALLEL_KEYSET_INCREMENTAL_EXT_ID,
        Expect::Refused(&["`id`", "`ext_id`"]),
    );
}

fn incremental_then_keyset_incremental_same_key(e: SqlEngine) {
    transition(e, INCREMENTAL_ID, KEYSET_INCREMENTAL_ID, Expect::Continues);
}

fn incremental_cursor_change(e: SqlEngine) {
    transition(
        e,
        INCREMENTAL_ID,
        INCREMENTAL_TIME,
        Expect::Refused(&["`id`", "`server_time`"]),
    );
}

fn incremental_single_to_coalesce(e: SqlEngine) {
    transition(
        e,
        INCREMENTAL_TIME,
        INCREMENTAL_COALESCE,
        Expect::Refused(&["`server_time`", "coalesce(server_time,updated_at)"]),
    );
}

fn incremental_adding_settle(e: SqlEngine) {
    transition(
        e,
        INCREMENTAL_TIME,
        INCREMENTAL_TIME_SETTLED,
        Expect::Continues,
    );
}

/// MT6: a pre-v26 incremental cursor is attributed to the column the run's key
/// descriptor names; switching `cursor_column` without a reset is refused, never run
/// against the old column's value (exit 0, zero rows, on MySQL).
fn legacy_incremental_state_then_other_column(e: SqlEngine) {
    transition_with(
        e,
        INCREMENTAL_ID,
        INCREMENTAL_TIME,
        Expect::Refused(&["`id`", "`server_time`"]),
        forget_cursor_column,
    );
}

fn legacy_keyset_state_then_other_column(e: SqlEngine) {
    transition_with(
        e,
        KEYSET_CHECKPOINT,
        INCREMENTAL_TIME,
        Expect::Refused(&["`id`", "`server_time`"]),
        forget_cursor_column,
    );
}

/// The stream refusal's remedy for an export whose query or source was edited.
const RESTORE: &str = "restore what it read to continue from the stored progress";

/// The stream refusal's reset remedy for `export`, applied through the CLI; with `into`, the full pass then lands in that empty destination, apart from the rows the export delivered before the edit.
fn reset_remedy<'a>(export: &'a str, into: Option<&'a Path>) -> crate::common::Remedy<'a> {
    crate::common::Remedy::new(
        &format!("`rivet state reset -c <config> --export {export}` starts `"),
        Then::DeliversTheSource,
        move |r| {
            let reset = r.cli(&["state", "reset", "--export", export]);
            let said = String::from_utf8_lossy(&reset.stderr);
            assert!(reset.status.success(), "{said}");
            if let Some(out) = into {
                r.rebuilt(|r| r.dest_path(out.to_path_buf()));
            }
        },
    )
}

/// A rig whose runs the default oracle does not grade, for `why`: the cell reads what each run added to the destination itself.
fn read_by_the_cell(rig: Rig, why: &str) -> Rig {
    rig.no_oracle(why)
}

/// The stream refusal's accept remedy for `export`: `before` edits the source, then the CLI keeps the stored progress.
fn accept_remedy<'a>(export: &'a str, before: impl FnOnce() + 'a) -> crate::common::Remedy<'a> {
    crate::common::Remedy::new(
        &format!("`rivet state accept -c <config> --export {export}` keeps it"),
        Then::DeliversTheSource,
        move |r| {
            before();
            accept(r, export);
        },
    )
}

/// `rivet state accept` for `export`, which must succeed and show in the journal.
fn accept(rig: &Rig, export: &str) {
    let accept = rig.cli(&["state", "accept", "--export", export]);
    let said = String::from_utf8_lossy(&accept.stderr);
    assert!(accept.status.success(), "{said}");
    let journal = rig.cli(&["journal", "--export", export]);
    let journal = String::from_utf8_lossy(&journal.stdout).to_string();
    for want in [
        "accepted: stored progress (cursor `10`) written reading",
        "by `rivet state accept`",
    ] {
        assert!(
            journal.contains(want),
            "the journal shows the acceptance ({want}):\n{journal}"
        );
    }
}

/// A run after an accepted edit is a run like any other: exit 0 and nothing delivered again.
fn continues_after_the_acceptance(rig: &Rig, ids: &dyn Fn() -> Vec<i64>) {
    let before = ids();
    let again = rig.run();
    let said = String::from_utf8_lossy(&again.stderr);
    assert!(
        again.status.success(),
        "the run after the accepted one:\n{said}"
    );
    assert_eq!(
        ids(),
        before,
        "the run after the accepted one delivers nothing again"
    );
}

/// P-22: a parallel keyset run resumed after a crash stores the highest key it delivered.
fn resumed_parallel_keyset_then_incremental(e: SqlEngine) {
    e.alive();
    let (table, _guard) = e.table("mode_transition");
    e.insert(&table, 1..=300, 180, Some(10));
    e.insert(&table, 400..=400, 180, Some(10));
    e.refresh_row_estimate(&table);
    let dest = Stages::fresh();
    let parallel = Stage(
        "chunked",
        &[
            "chunk_by_key: id",
            "chunk_size: 4",
            "parallel: 4",
            "chunk_checkpoint: true",
        ],
    );
    let rig = staged_for(e, e.rig(&table), &parallel, dest.path());
    rig.crash_as_the_last_keyset_range_commits();
    rig.run_ok();
    assert_eq!(
        delivered_ids(e, dest.added().path()).len(),
        301,
        "the resumed run delivers every row"
    );

    let rig = staged_for(e, rig, &INCREMENTAL_ID, dest.path());
    rig.run_ok();
    let again = delivered_ids(e, dest.added().path());
    assert!(
        again.is_empty(),
        "P-22: a resumed parallel keyset run stored a cursor below its own maximum: incremental on the key re-delivered {} row(s) up to id {}",
        again.len(),
        again.last().unwrap_or(&0)
    );
}

/// An edited `query:` filter under the same FROM is another stream: refused twice by code; with `walk`, the old filter restored continues, a reset delivers the new filter's rows in full, another destination changes nothing, and `state accept` keeps the cursor in the same destination.
fn edited_query_filter(e: SqlEngine, walk: bool) {
    e.alive();
    let (table, _guard) = e.table("mode_transition");
    e.insert(&table, 1..=5, 180, Some(0));
    e.insert(&table, 6..=10, 180, Some(1));
    let dest = Stages::fresh();
    let (fresh, third) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (first, third) = (dest.path(), third.path());
    let filtered =
        |spent: i32| format!("SELECT id, time_spent FROM {table} WHERE time_spent = {spent}");

    let rig = staged_for(e, e.rig(&table).query(&filtered(1)), &INCREMENTAL_ID, first);
    rig.run_ok();
    assert_eq!(
        delivered_ids(e, dest.added().path()),
        (6..=10).collect::<Vec<_>>()
    );

    if !walk {
        let rig = staged_for(e, rig.query(&filtered(0)), &INCREMENTAL_ID, fresh.path());
        let (stored, now) = ("where time_spent = 1)", "where time_spent = 0)");
        let ids = |o: &Path| delivered_ids(e, o);
        return refused_twice_for_the_stream(&rig, fresh.path(), stored, now, &ids);
    }
    let mut rig = staged_for(e, rig.query(&filtered(0)), &INCREMENTAL_ID, first);
    let said = rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        STREAM_REFUSED,
        vec![
            reset_remedy(&table, Some(fresh.path())),
            crate::common::Remedy::new(RESTORE, Then::DeliversTheSource, |r| {
                r.rebuilt(|r| r.query(&filtered(1)))
            }),
            crate::common::Remedy::wrong(
                "pointed the export at another destination",
                Then::Refuses(STREAM_REFUSED),
                |r| r.rebuilt(|r| r.dest_path(third.to_path_buf())),
            ),
        ],
    );
    for want in [
        "where time_spent = 1)",
        "where time_spent = 0)",
        "cursor `10`",
        &format!("`rivet state accept -c <config> --export {table}` keeps it"),
    ] {
        assert!(said.contains(want), "the refusal names {want}:\n{said}");
    }
    assert!(
        delivered_ids(e, third).is_empty(),
        "a refused run writes nothing"
    );
    if !said.every_remedy_applied() {
        return assert_eq!(
            delivered_ids(e, fresh.path()),
            (1..=5).collect::<Vec<_>>(),
            "the reset delivers the new filter's rows in full"
        );
    }
    rig.rebuilt(|r| r.dest_path(first.to_path_buf()));
    e.insert(&table, 11..=12, 170, Some(0));
    e.insert(&table, 13..=13, 170, Some(1));
    accept(&rig, &table);
    let rig = read_by_the_cell(
        rig,
        "an accepted edit keeps the cursor, so the destination holds the old filter's rows below it and none of the new filter's, and the oracle reads all of it against the new filter",
    );
    rig.run_ok();
    assert_eq!(
        delivered_ids(e, dest.added().path()),
        vec![11, 12],
        "the accepted run keeps the cursor (none of 1..=5) and reads the new filter (not 13)"
    );
    continues_after_the_acceptance(&rig, &|| delivered_ids(e, first));
}

/// A cosmetic edit of the text after `FROM <table>` (an alias renamed, two predicates swapped) is refused like any other; `state accept` keeps the cursor and the next runs continue.
fn incremental_query_cosmetic_edit_is_refused_until_accepted(e: SqlEngine) {
    e.alive();
    let (table, _guard) = e.table("mode_transition");
    e.insert(&table, 1..=5, 180, Some(0));
    e.insert(&table, 6..=10, 180, Some(1));
    let out = tempfile::tempdir().unwrap();
    let out = out.path();
    let spelled = |alias: &str, swapped: bool| {
        let (a, b) = (format!("{alias}.time_spent = 1"), format!("{alias}.id > 0"));
        let (a, b) = if swapped { (b, a) } else { (a, b) };
        format!("SELECT {alias}.id, {alias}.time_spent FROM {table} {alias} WHERE {a} AND {b}")
    };
    let rig = staged_for(
        e,
        e.rig(&table).query(&spelled("a", false)),
        &INCREMENTAL_ID,
        out,
    );
    rig.run_ok();
    assert_eq!(delivered_ids(e, out), (6..=10).collect::<Vec<_>>());

    let mut rig = staged_for(e, rig.query(&spelled("b", true)), &INCREMENTAL_ID, out);
    let said = rig.refuses_twice_then(
        &["run"],
        &[],
        STREAM_REFUSED,
        vec![accept_remedy(&table, || {
            e.insert(&table, 11..=11, 170, Some(1));
            e.insert(&table, 12..=12, 170, Some(0));
        })],
    );
    for want in [
        "a where a.time_spent = 1 and a.id > 0)",
        "b where b.id > 0 and b.time_spent = 1)",
    ] {
        assert!(said.contains(want), "the refusal names {want}:\n{said}");
    }
    assert_eq!(
        delivered_ids(e, out),
        (6..=11).collect::<Vec<_>>(),
        "the accepted run continues from the cursor: 11 and nothing again"
    );
    continues_after_the_acceptance(&rig, &|| delivered_ids(e, out));
}

/// The WARN lines of a run's stderr, timestamps dropped.
fn warn_lines(out: &std::process::Output) -> Vec<String> {
    String::from_utf8_lossy(&out.stderr)
        .lines()
        .filter(|l| l.contains(" WARN "))
        .map(|l| l.split_once("] ").map_or(l, |(_, said)| said).to_string())
        .collect()
}

/// A `${param}` in the filter whose value changes between runs (by `--param`, then by the environment) continues from the stored cursor with no refusal and no new warning; an edit of the text around it is refused twice.
fn incremental_query_param_value_changes_between_runs(e: SqlEngine) {
    e.alive();
    let (table, _guard) = e.table("mode_transition");
    e.insert(&table, 1..=5, 180, Some(0));
    e.insert(&table, 6..=10, 180, Some(1));
    let dest = Stages::fresh();
    let added = || delivered_ids(e, dest.added().path());
    let written = format!("SELECT id, time_spent FROM {table} WHERE time_spent = ${{spent}}");

    let rig = staged_for(
        e,
        e.rig(&table)
            .query(&written)
            .source_url(&e.url_that_reads_the_log()),
        &INCREMENTAL_ID,
        dest.path(),
    );
    let one = rig.run_args(&["--param", "spent=1"]);
    assert!(
        one.status.success(),
        "{}",
        String::from_utf8_lossy(&one.stderr)
    );
    assert_eq!(added(), (6..=10).collect::<Vec<_>>());

    e.insert(&table, 11..=11, 170, Some(0));
    e.insert(&table, 12..=12, 170, Some(1));
    let graded = rig.twin();
    let rig = read_by_the_cell(
        rig,
        "one destination holds the rows of the runs under `spent=1` and under `spent=0`, and the oracle reads all of it against one value's rows",
    );
    let other = rig.run_args(&["--param", "spent=0"]);
    let said = String::from_utf8_lossy(&other.stderr).to_string();
    assert!(
        other.status.success(),
        "another value of the placeholder is not an edit of the query:\n{said}"
    );
    assert_eq!(
        added(),
        vec![11],
        "the run continues from the stored cursor under the new value"
    );
    let new_warnings: Vec<String> = warn_lines(&other)
        .into_iter()
        .filter(|w| !warn_lines(&one).contains(w))
        .filter(|w| !w.contains("already has parts from a prior run"))
        .collect();
    assert_eq!(
        new_warnings,
        Vec::<String>::new(),
        "a changed value warns of nothing (the second run into one prefix is told of the first run's parts)"
    );

    let by_env = rig.run_args_env(&[], &[("spent", "1")]);
    let said = String::from_utf8_lossy(&by_env.stderr).to_string();
    assert!(
        by_env.status.success(),
        "the value from the environment:\n{said}"
    );
    assert_eq!(
        added(),
        vec![12],
        "the environment's value continues from the same cursor"
    );

    let edited = format!("{written} AND id > 0");
    let rig = graded.query(&edited);
    for cycle in 1..=2 {
        let o = rig.run_args(&["--param", "spent=1"]);
        let said = String::from_utf8_lossy(&o.stderr).to_string();
        assert_eq!(o.status.code(), Some(5), "cycle {cycle}: {said}");
        for want in [
            STREAM_CODE,
            "where time_spent = ${spent})",
            "where time_spent = ${spent} and id > 0)",
            "state accept",
        ] {
            assert!(said.contains(want), "cycle {cycle}: {want} in:\n{said}");
        }
        assert!(added().is_empty(), "cycle {cycle}");
    }
}

/// P-18: the same source spelled without its default port keeps its cursor, on MongoDB its `resume` position.
fn source_url_without_its_default_port_continues(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Mongo => mongo_url_without_its_default_port_continues(kind),
        LiveSource::Sql(e) => sql_url_without_its_default_port_continues(e),
    }
}

/// The `resume` position under a URL that drops MongoDB's default port.
fn mongo_url_without_its_default_port_continues(kind: SourceType) {
    let _mongo = needs::<Mongo>();
    let (m, db) = mongo_database("mt_port");
    m.seed_int_id("t", 10);
    let dest = Stages::fresh();
    let url = mongo_url(kind, &db);
    let rig = Rig::mongo_batch("t")
        .source_url(&url)
        .mongo("page_size: 4, resume: true")
        .dest_path(dest.path().to_path_buf());
    rig.run_ok();
    assert_eq!(mongo_ids(dest.added().path()), (1..=10).collect::<Vec<_>>());
    for i in 11..=13 {
        m.upsert_set("t", i, "v", "new");
    }
    let (host, _) = url.rsplit_once(':').expect("the stand URL names a port");
    let respelled = format!("{host}/{db}");
    rig.source_url(&respelled).run_ok();
    assert_eq!(mongo_ids(dest.added().path()), vec![11, 12, 13]);
}

/// The stored cursor under a URL that drops the engine's default port.
fn sql_url_without_its_default_port_continues(e: SqlEngine) {
    e.alive();
    let (table, _guard) = e.table("mode_transition");
    e.insert(&table, 1..=10, 180, Some(10));
    let dest = Stages::fresh();
    let rig = staged_for(e, e.rig(&table), &INCREMENTAL_ID, dest.path());
    rig.run_ok();
    assert_eq!(
        delivered_ids(e, dest.added().path()),
        (1..=10).collect::<Vec<_>>()
    );

    e.insert(&table, 11..=13, 170, Some(10));
    let respelled = e.url().replace(&format!(":{}/", e.default_port()), "/");
    assert_ne!(respelled, e.url(), "the stand URL names the default port");
    let rig = rig.source_url(&respelled);
    let rig = if matches!(e, SqlEngine::Mysql) {
        read_by_the_cell(
            rig,
            "the oracle attaches the source by the config's URL, and DuckDB's MySQL attach takes none without its port",
        )
    } else {
        rig
    };
    rig.run_ok();
    let ids = delivered_ids(e, dest.added().path());
    assert!(
        ids == vec![11, 12, 13],
        "P-18: the source URL without its default port lost the cursor: the run delivered ids {ids:?}, the delta is [11, 12, 13]"
    );
}

/// Run `rig` and require that it delivered exactly the source rows `ids` added since the last run.
fn delivers_only(e: SqlEngine, rig: &Rig, dest: &Stages, ids: [i64; 3], after: &str) {
    rig.run_ok();
    let got = delivered_ids(e, dest.added().path());
    assert!(
        got == ids,
        "{after}: the run delivered ids {got:?}, the delta is {ids:?}"
    );
}

/// An incremental export of a fresh table of ten rows, not run yet: the table, its guard, the destination and the rig.
fn ready_to_run(e: SqlEngine) -> (String, Box<dyn std::any::Any>, Stages, Rig) {
    e.alive();
    let (table, guard) = e.table("mode_transition");
    e.insert(&table, 1..=10, 180, Some(10));
    let dest = Stages::fresh();
    let rig = staged_for(e, e.rig(&table), &INCREMENTAL_ID, dest.path());
    (table, guard, dest, rig)
}

/// The password of the source login rotated, then another login that reads the same table: the cursor is kept under both, and the old password is refused by the server.
fn incremental_source_credentials_changed(e: SqlEngine) {
    let (table, _guard, dest, rig) = ready_to_run(e);
    let mut login = e.second_login(&table);
    let rig = rig.source_url(login.url());
    rig.run_ok();
    assert_eq!(
        delivered_ids(e, dest.added().path()),
        (1..=10).collect::<Vec<_>>()
    );

    e.insert(&table, 11..=13, 170, Some(10));
    let rotated = login.rotate_password().to_string();
    let stale = rig.run();
    let said = String::from_utf8_lossy(&stale.stderr);
    assert!(
        !stale.status.success() && said.contains("RIVET_SOURCE_CONNECT_FAILED"),
        "the old password was not refused at connect:\n{said}"
    );
    assert!(delivered_ids(e, dest.added().path()).is_empty());
    let rig = rig.source_url(&rotated);
    delivers_only(e, &rig, &dest, [11, 12, 13], "a rotated password");

    e.insert(&table, 14..=16, 170, Some(10));
    let other = e.second_login(&table);
    let rig = rig.source_url(other.url());
    delivers_only(e, &rig, &dest, [14, 15, 16], "another login");
}

/// Two servers read with one password that holds `;pwd=`: each is a source of its own, so the second, delivered to a destination of its own, holds the table whole.
fn a_password_holding_a_property_keeps_two_servers_apart(e: SqlEngine) {
    let (table, _guard, _dest, rig) = ready_to_run(e);
    let mut login = e.second_login(&table);
    let url = login.lengthen_password(";pwd=y7").to_string();
    let (_forward, other) = respelled_source(&url);
    let mut rig = read_by_the_cell(
        rig,
        "the oracle attaches the source by the config's URL, which carries a raw `;` it does not read",
    );
    for (server, url) in [("first", &url), ("second", &other)] {
        let out = tempfile::tempdir().unwrap();
        rig = staged_for(e, rig.source_url(url), &INCREMENTAL_ID, out.path());
        let ran = rig.run();
        let ids = delivered_ids(e, out.path());
        assert!(
            ran.status.success() && ids == (1..=10).collect::<Vec<_>>(),
            "the {server} server delivered ids {ids:?} of 1..=10, exit {:?}:\n{}",
            ran.status.code(),
            String::from_utf8_lossy(&ran.stderr)
        );
    }
}

/// Only the login changes and it finds the bare table name in a schema of its own: refused twice, walked out by a reset, the first login, the schema named in the export or an acceptance. On MySQL the URL names the database, so the run continues.
fn incremental_login_picks_another_schema(e: SqlEngine) {
    let (table, _guard, dest, rig) = ready_to_run(e);
    rig.run_ok();
    assert_eq!(
        delivered_ids(e, dest.added().path()),
        (1..=10).collect::<Vec<_>>()
    );
    let login = e.second_login(&table);
    let mut rig = rig.source_url(login.url());
    let Some(own) = login.table_in_its_own_schema(e.int64(), 1..=7) else {
        e.insert(&table, 11..=13, 170, Some(10));
        return delivers_only(e, &rig, &dest, [11, 12, 13], "a login on MySQL");
    };
    let qualified = format!("{}.{table}", e.own_schema());
    let elsewhere = tempfile::tempdir().unwrap();
    let said = rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        STREAM_REFUSED,
        vec![
            reset_remedy(&table, None),
            crate::common::Remedy::wrong(
                "pointed the export at another destination",
                Then::Refuses(STREAM_REFUSED),
                |r| r.rebuilt(|r| r.dest_path(elsewhere.path().to_path_buf())),
            ),
            crate::common::Remedy::new(RESTORE, Then::DeliversTheSource, |r| {
                r.rebuilt(|r| r.source_url(e.url()))
            }),
            crate::common::Remedy::new(
                "name the schema in the export (`table: schema.name`)",
                Then::DeliversTheSource,
                |r| r.rebuilt(|r| r.repoint(&qualified)),
            ),
            accept_remedy(&table, || {
                e.insert(&table, 11..=12, 170, Some(10));
                own.copy(11..=12);
            }),
        ],
    );
    for want in [
        format!("`{table} in schema {}`", e.own_schema()),
        format!("`{table} in schema {}`", own.name),
    ] {
        assert!(said.contains(&want), "the refusal names {want}:\n{said}");
    }
    let delta = delivered_ids(e, dest.added().path());
    if said.every_remedy_applied() {
        assert_eq!(delta, vec![11, 12], "the accepted run keeps the cursor");
    } else {
        assert_eq!(
            delta,
            (1..=7).collect::<Vec<_>>(),
            "the reset delivers the login's own table in full"
        );
    }
}

/// Only the letter case of the database in the URL changes: where the server holds two such databases the other one is another stream, refused twice and walked out; elsewhere it is the same database and the run continues from the cursor.
fn incremental_database_differs_only_in_case(e: SqlEngine) {
    e.alive();
    let Some([upper, lower]) = e.databases_apart_by_case("mt_case") else {
        let (table, _guard, dest, rig) = ready_to_run(e);
        rig.run_ok();
        let before = dest.added();
        assert_eq!(
            delivered_ids(e, before.path()),
            (1..=10).collect::<Vec<_>>()
        );
        let (server, database) = e.url().rsplit_once('/').expect("a database path");
        let rig = rig.source_url(&format!("{server}/{}", database.to_uppercase()));
        e.insert(&table, 11..=13, 170, Some(10));
        return delivers_only(e, &rig, &dest, [11, 12, 13], "the same database");
    };
    let view = unique_name("mode_transition");
    upper.view_with(&view, 1..=10);
    lower.view_with(&view, 1..=7);
    let dest = Stages::fresh();
    let rig = staged_for(e, e.rig(&view), &INCREMENTAL_ID, dest.path()).source_url(&upper.url());
    rig.run_ok();
    assert_eq!(
        delivered_ids(e, dest.added().path()),
        (1..=10).collect::<Vec<_>>()
    );
    let (elsewhere, full) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let mut rig = rig.source_url(&lower.url());
    let said = rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        STREAM_REFUSED,
        vec![
            reset_remedy(&view, Some(full.path())),
            crate::common::Remedy::wrong(
                "pointed the export at another destination",
                Then::Refuses(STREAM_REFUSED),
                |r| r.rebuilt(|r| r.dest_path(elsewhere.path().to_path_buf())),
            ),
            crate::common::Remedy::new(RESTORE, Then::DeliversTheSource, |r| {
                r.rebuilt(|r| r.source_url(&upper.url()))
            }),
            accept_remedy(&view, || lower.insert(&view, 8..=12)),
        ],
    );
    for name in [&upper.name, &lower.name] {
        assert!(said.contains(name), "the refusal names {name}:\n{said}");
    }
    if said.every_remedy_applied() {
        let all = delivered_ids(e, full.path());
        assert_eq!(
            all,
            (1..=7).collect::<Vec<_>>(),
            "the reset delivers in full"
        );
        let delta = delivered_ids(e, dest.added().path());
        assert_eq!(delta, vec![11, 12], "the accepted run keeps the cursor");
    }
}

/// An interrupted range-chunk run resumed under a login that finds the bare table name in a schema of its own: refused twice, finished by the first login or abandoned by `state reset-chunks`. On MySQL the resume finishes the run.
fn an_interrupted_run_login_picks_another_schema(e: SqlEngine) {
    e.alive();
    let (table, _guard) = e.range_table("mode_transition");
    e.insert(&table, 1..=10, 180, Some(10));
    let dest = Stages::fresh();
    let rig = staged_for(e, e.rig(&table), &RANGE_CHUNKED, dest.path());
    let crash = rig.run_with_env("RIVET_TEST_PANIC_AT", "after_chunk_complete:1");
    assert_eq!(crash.status.code(), Some(101), "the run is interrupted");
    let login = e.second_login(&table);
    let mut rig = rig.source_url(login.url());
    let Some(_own) = login.table_in_its_own_schema(e.range_int(), 1..=10) else {
        rig.run_ok();
        let ids = delivered_ids(e, dest.path());
        return assert_eq!(ids, (1..=10).collect::<Vec<_>>());
    };
    let refused = Refused::by_code("RIVET_STATE_RUN_SHAPE_CHANGED", 5);
    let said = rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        refused,
        vec![
            crate::common::Remedy::new(
                "abandons it and the next run starts with a full pass",
                Then::DeliversTheSource,
                |r| {
                    let reset = r.cli(&["state", "reset-chunks", "--export", &table]);
                    assert!(reset.status.success());
                },
            ),
            crate::common::Remedy::wrong(
                "runs `rivet state reset` where the text names `rivet state reset-chunks`",
                Then::Refuses(refused),
                |r| {
                    let reset = r.cli(&["state", "reset", "--export", &table]);
                    assert!(reset.status.success());
                },
            ),
            crate::common::Remedy::new(
                "restore `source.url` as run",
                Then::DeliversTheSource,
                |r| r.rebuilt(|r| r.source_url(e.url())),
            ),
        ],
    );
    let ids = delivered_ids(e, dest.path());
    let whole = (1..=10).filter(|id| ids.contains(id)).count();
    assert!(said.contains("source.url") && whole == 10, "{ids:?}");
}

/// A table created again under a login that is not told of it: the run warns, continues from the cursor and is quiet after.
fn a_login_that_cannot_tell_a_new_table_is_warned(e: SqlEngine) {
    let (table, _guard, dest, rig) = ready_to_run(e);
    rig.run_ok();
    dest.added();
    e.drop_and_create_again(&table);
    e.insert(&table, 11..=13, 170, Some(10));
    for (warned, delta) in [(true, vec![11, 12, 13]), (false, vec![])] {
        let out = rig.run();
        let said = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "{said}");
        assert_eq!(said.contains("altered or created again"), warned, "{said}");
        assert_eq!(delivered_ids(e, dest.added().path()), delta);
    }
}

/// Two MySQL tables with the same columns, made in one second and read by two exports of one run, in turn or at once: while neither is altered a run in turn opens one connection, as with no progress to bind, and after both were altered a run opens one more, over which the log is read for both; a machine too slow to ask of both within the time one look serves is asked once more. A table last read before the others has the earlier part of the log read for it, and is refused when that part holds its replacement.
fn altered_tables_of_one_run_share_one_read_of_the_log(e: SqlEngine) {
    let (table, _guard) = e.range_table("mode_transition");
    let other = e.twin_made_at_once(&table);
    let _other = MysqlTable::adopt(other.clone());
    e.insert(&table, 1..=10, 180, Some(10));
    e.insert(&other, 1..=3, 180, Some(10));
    let dest = Stages::fresh();
    let read = e.rig(&table).source_url(&e.url_that_reads_the_log());
    let rig = staged_for(e, read, &INCREMENTAL_ID, dest.path());
    let rig = (INCREMENTAL_ID.1.iter()).fold(
        rig.also_batch_export("other", &other, INCREMENTAL_ID.0),
        |rig, line| rig.also_export_line(line),
    );
    let (mut rig, forward) = rig.behind_a_forward();
    rig.run_ok();
    for at_once in [false, true] {
        if at_once {
            rig.rebuilt(|rig| rig.top_line("parallel_exports: true"));
        }
        let mut runs = || {
            [false, true].map(|altered| {
                for table in [&table, &other].into_iter().filter(|_| altered) {
                    e.exec(&format!("ALTER TABLE {table} ENGINE = InnoDB"));
                }
                let before = forward.accepted();
                let out = rig.run();
                let said = String::from_utf8_lossy(&out.stderr);
                assert!(
                    out.status.success() && !said.contains("does not tell"),
                    "{said}"
                );
                forward.accepted() - before
            })
        };
        let first = runs();
        let opened = match first[1] == first[0] + 1 {
            true => first,
            false => runs(),
        };
        assert_eq!(opened[1], opened[0] + 1, "at once: {at_once}");
        assert!(at_once || opened[0] == 1, "{opened:?}");
    }
    e.drop_and_create_again(&other);
    for (run, refused) in [(&["--export", &table][..], false), (&[], true)] {
        e.exec(&format!("ALTER TABLE {table} ENGINE = InnoDB"));
        let out = rig.run_args(run);
        let said = String::from_utf8_lossy(&out.stderr);
        assert!(!said.contains("does not tell"), "{said}");
        assert_eq!(
            said.contains(&format!(
                "table `rivet.{other}` was dropped and created again"
            )),
            refused
        );
        assert_eq!(out.status.success(), !refused, "{said}");
        assert!(
            !said.contains(&format!("table `rivet.{table}` was")),
            "{said}"
        );
    }
}

/// A MySQL table swapped for one named like a schema-change tool's copy: the tool's own statement is read on from the cursor without a warning, and the same swap by hand is refused.
fn a_copy_is_told_by_the_trace_of_its_tool(e: SqlEngine) {
    for (by, copied) in [("/* gh-ost */", true), ("", false)] {
        let (table, _guard) = e.range_table("mode_transition");
        e.insert(&table, 1..=10, 180, Some(10));
        let dest = Stages::fresh();
        let read = e.rig(&table).source_url(&e.url_that_reads_the_log());
        let rig = staged_for(e, read, &INCREMENTAL_ID, dest.path());
        rig.run_ok();
        dest.added();
        let (copy, old) = (format!("_{table}_new"), format!("_{table}_old"));
        e.range_table_again(&copy);
        let _old = MysqlTable::adopt(old.clone());
        e.copy_rows(&table, &copy);
        e.insert(&copy, 11..=11, 170, Some(10));
        e.exec(&format!(
            "RENAME {by} TABLE {table} TO {old}, {copy} TO {table}"
        ));
        let out = rig.run();
        if !copied {
            crate::common::assert_refused(&out, STREAM_REFUSED);
            continue;
        }
        let said = String::from_utf8_lossy(&out.stderr);
        assert!(
            out.status.success() && !said.contains("does not tell"),
            "{said}"
        );
        assert_eq!(delivered_ids(e, dest.added().path()), [11]);
    }
}

/// The source table dropped and created again with the rows it held and more: refused twice, walked out by a reset, an export of its own or an acceptance that keeps the cursor; an `ALTER` before it stops nothing. A MySQL login that may not read the log is warned and the run continues.
fn incremental_table_dropped_and_created_again(e: SqlEngine) {
    e.alive();
    if !e.numbers_a_new_table() {
        a_login_that_cannot_tell_a_new_table_is_warned(e);
        altered_tables_of_one_run_share_one_read_of_the_log(e);
        a_copy_is_told_by_the_trace_of_its_tool(e);
    }
    let (table, _guard) = e.range_table("mode_transition");
    e.insert(&table, 1..=10, 180, Some(10));
    let dest = Stages::fresh();
    let read = e.rig(&table).source_url(&e.url_that_reads_the_log());
    let mut rig = staged_for(e, read, &INCREMENTAL_ID, dest.path());
    rig.run_ok();
    e.exec(&format!("CREATE INDEX {table}_i ON {table} (time_spent)"));
    rig.run_ok();
    assert_eq!(
        delivered_ids(e, dest.added().path()),
        (1..=10).collect::<Vec<_>>()
    );
    e.drop_and_create_again(&table);
    e.insert(&table, 11..=13, 170, Some(10));
    for command in ["check", "plan"] {
        let out = rig.cli(&[command]);
        let said = String::from_utf8_lossy(&out.stderr);
        assert!(
            !out.status.success() && said.contains("RIVET_STATE_CURSOR_STREAM_MISMATCH"),
            "{command} passes a table created again:\n{said}"
        );
    }
    let elsewhere = tempfile::tempdir().unwrap();
    let own = format!("{table}_own");
    let said = rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        STREAM_REFUSED,
        vec![
            crate::common::Remedy::new(
                &format!("`rivet state reset -c <config> --export {table}` starts over"),
                Then::DeliversTheSource,
                |r| {
                    let reset = r.cli(&["state", "reset", "--export", &table]);
                    assert!(reset.status.success());
                },
            ),
            crate::common::Remedy::new(
                "give the export a name, a destination",
                Then::DeliversTheSource,
                |r| {
                    r.rebuilt(|r| {
                        r.export_named(&own)
                            .dest_path(elsewhere.path().to_path_buf())
                    })
                },
            ),
            crate::common::Remedy::wrong(
                "runs `rivet state reset-chunks`, the sibling of the command the text names",
                Then::Refuses(STREAM_REFUSED),
                |r| {
                    let reset = r.cli(&["state", "reset-chunks", "--export", &table]);
                    assert!(reset.status.success());
                },
            ),
            crate::common::Remedy::new(
                &format!("`rivet state accept -c <config> --export {table}` takes it"),
                Then::DeliversTheSource,
                |r| accept(r, &table),
            ),
        ],
    );
    let delta = delivered_ids(e, dest.added().path());
    if said.every_remedy_applied() {
        assert_eq!(delta, [11, 12, 13], "the accepted run keeps the cursor");
    }
    rig.run_ok();
}

/// An interrupted range-chunk run over a table dropped and created again: refused twice and abandoned by `state reset-chunks`. Fix cell of #1831 (postgres, mssql, oracle).
fn an_interrupted_run_table_created_again(e: SqlEngine) {
    e.alive();
    let (table, _guard) = e.range_table("mode_transition");
    e.insert(&table, 1..=10, 180, Some(10));
    let dest = Stages::fresh();
    let read = e.rig(&table).source_url(&e.url_that_reads_the_log());
    let mut rig = staged_for(e, read, &RANGE_CHUNKED, dest.path());
    let crash = rig.run_with_env("RIVET_TEST_PANIC_AT", "after_chunk_complete:1");
    assert_eq!(crash.status.code(), Some(101), "the run is interrupted");
    e.drop_and_create_again(&table);
    let refused = Refused::by_code("RIVET_STATE_RUN_SHAPE_CHANGED", 5);
    let said = rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        refused,
        vec![
            crate::common::Remedy::wrong(
                "runs `rivet state accept`, which answers the same event under a stored cursor",
                Then::Refuses(refused),
                |r| {
                    let accept = r.cli(&["state", "accept", "--export", &table]);
                    assert!(accept.status.success());
                },
            ),
            crate::common::Remedy::new(
                "and the next run reads the new table from the start",
                Then::DeliversTheSource,
                |r| {
                    let reset = r.cli(&["state", "reset-chunks", "--export", &table]);
                    assert!(reset.status.success());
                },
            ),
        ],
    );
    for part in [
        "was dropped and created again",
        "`rivet state reset-chunks -c <config> --export",
    ] {
        assert!(said.contains(part), "{part}: {said}");
    }
    assert!(!said.contains("restore"), "{said}");
}

/// The source URL moved from `url:` to `url_file:` to `url_env:`: the cursor is kept under each.
fn incremental_source_url_moved_between_slots(e: SqlEngine) {
    let (table, _guard, dest, rig) = ready_to_run(e);
    rig.run_ok();
    assert_eq!(
        delivered_ids(e, dest.added().path()),
        (1..=10).collect::<Vec<_>>()
    );

    let secrets = tempfile::tempdir().unwrap();
    let file = secrets.path().join("db.url");
    std::fs::write(&file, e.url()).unwrap();
    e.insert(&table, 11..=13, 170, Some(10));
    let rig = rig.source_url_file(file.to_str().unwrap());
    delivers_only(e, &rig, &dest, [11, 12, 13], "`url_file:`");

    let rig = rig.source_url_env("MOVED_DATABASE_URL");
    e.insert(&table, 14..=16, 170, Some(10));
    let out = rig.run_with_envs(&[("MOVED_DATABASE_URL", e.url())]);
    assert!(
        out.status.success(),
        "`url_env:`: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let got = delivered_ids(e, dest.added().path());
    assert!(
        got == [14, 15, 16],
        "`url_env:`: the run delivered ids {got:?}, the delta is [14, 15, 16]"
    );
}

/// The first run of an incremental export over an empty table delivers nothing; the rows that arrive later are delivered whole, and the run after that only the next ones.
fn incremental_first_run_over_an_empty_table(e: SqlEngine) {
    e.alive();
    let (table, _guard) = e.table("mode_transition");
    let dest = Stages::fresh();
    let rig = staged_for(e, e.rig(&table), &INCREMENTAL_ID, dest.path());
    rig.run_ok();
    assert!(delivered_ids(e, dest.added().path()).is_empty());

    e.insert(&table, 1..=10, 180, Some(10));
    rig.run_ok();
    assert_eq!(
        delivered_ids(e, dest.added().path()),
        (1..=10).collect::<Vec<_>>()
    );
    e.insert(&table, 11..=13, 170, Some(10));
    delivers_only(e, &rig, &dest, [11, 12, 13], "the run after the first rows");
}

/// A chunked export over a table that is empty, then holds one row, then ten: every run exits 0, delivers the table as it is and passes `validate`.
fn chunked_over_an_empty_then_one_row_table(e: SqlEngine) {
    e.alive();
    let (table, _guard) = e.table("mode_transition");
    let dest = Stages::fresh();
    let rig = staged_for(e, e.rig(&table), &RANGE_CHUNKED_PLAIN, dest.path());
    let mut held = 0;
    for rows in [0, 1, 10] {
        if rows > held {
            e.insert(&table, held + 1..=rows, 180, Some(10));
            held = rows;
        }
        rig.run_ok();
        assert_eq!(
            delivered_ids(e, dest.added().path()),
            (1..=rows).collect::<Vec<_>>(),
            "the pass over a table of {rows} rows"
        );
        let out = rig.cli(&["validate"]);
        assert!(
            out.status.success(),
            "validate after the pass over {rows} rows: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
}

/// Two incremental exports in one config, the first run alone with `--export` three times while both tables grow, then a run of both: each export delivers every row of its table once.
fn incremental_one_export_run_alone_then_all(e: SqlEngine) {
    let (table, _guard, dest, rig) = ready_to_run(e);
    let (other, _other_guard) = e.table("mode_transition_b");
    e.insert(&other, 1..=5, 180, Some(10));
    let key = if e.folds_upper() { "ID" } else { "id" };
    let rig = rig
        .also_batch_export(&other, &other, "incremental")
        .also_export_line(&format!("cursor_column: {key}"));
    let alone = ["--export", table.as_str()];
    for round in 0..3 {
        let from = 1 + round * 10;
        if round > 0 {
            e.insert(&table, from..=from + 9, 170, Some(10));
            e.insert(&other, from - 5..=from + 4, 170, Some(10));
        }
        let out = rig.run_args(&alone);
        assert!(
            out.status.success(),
            "round {round}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(
            delivered_ids(e, dest.added().path()),
            (from..=from + 9).collect::<Vec<_>>(),
            "round {round}"
        );
        assert!(delivered_ids(e, &rig.out_dir_for(&other)).is_empty());
    }
    e.insert(&table, 31..=33, 170, Some(10));
    rig.run_ok();
    assert_eq!(delivered_ids(e, dest.added().path()), vec![31, 32, 33]);
    assert_eq!(
        delivered_ids(e, &rig.out_dir_for(&other)),
        (1..=25).collect::<Vec<_>>()
    );
}

/// Two source URLs that differ before an `@` in their query are two sources: a destination of its own gets the table whole.
fn two_hosts_with_an_at_in_the_query_are_two_sources(e: SqlEngine, tail: &str) {
    e.alive();
    let (table, _guard) = e.table("at_in_query");
    e.insert(&table, 1..=10, 180, Some(10));
    let (first, second) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let why = "the oracle attaches the source by the config's URL, which carries a query it does not read";
    let rig = read_by_the_cell(
        staged_for(e, e.rig(&table), &INCREMENTAL_ID, first.path())
            .source_url(&format!("{}{tail}", e.url())),
        why,
    );
    rig.run_ok();
    assert_eq!(delivered_ids(e, first.path()), (1..=10).collect::<Vec<_>>());
    let (_forward, other) = respelled_source(e.url());
    rig.source_url(&format!("{other}{tail}"))
        .dest_path(second.path().to_path_buf())
        .run_ok();
    let ids = delivered_ids(e, second.path());
    assert!(
        ids == (1..=10).collect::<Vec<_>>(),
        "an @ in the query merged two sources: the second delivered ids {ids:?}, the source holds 1..=10"
    );
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn two_hosts_with_an_at_in_the_query_are_two_sources_postgres() {
    two_hosts_with_an_at_in_the_query_are_two_sources(SqlEngine::Pg, "?application_name=svc@corp");
}

/// The same table name read through another `search_path` is another stream: refused twice by code; the old source restored continues, a reset delivers the other schema's rows in full, another destination changes nothing.
#[test]
#[ignore = "live: requires docker compose postgres"]
fn same_table_in_another_schema_is_another_stream_postgres() {
    same_table_in_another_schema(true);
}

/// The refusal alone, no remedy walked: graded in full whatever the state backend.
#[test]
#[ignore = "live: requires docker compose postgres"]
fn same_table_in_another_schema_is_refused_twice_postgres() {
    same_table_in_another_schema(false);
}

/// The body of the two other-schema cells; `walk` adds the remedies.
fn same_table_in_another_schema(walk: bool) {
    let e = SqlEngine::Pg;
    e.alive();
    let (table, _guard) = e.table("mode_transition");
    e.insert(&table, 1..=10, 180, Some(10));
    let schema = ScratchSchema::new("mt_schema");
    e.exec(&format!(
        "CREATE TABLE {s}.{table} (LIKE public.{table} INCLUDING ALL); \
         INSERT INTO {s}.{table} SELECT * FROM public.{table} WHERE id <= 7",
        s = schema.name
    ));
    let dest = Stages::fresh();
    let (fresh, third) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (first, third) = (dest.path(), third.path());
    let rig = staged_for(e, e.rig(&table), &INCREMENTAL_ID, first);
    rig.run_ok();
    assert_eq!(read_ids(dest.added().path()), (1..=10).collect::<Vec<_>>());

    let elsewhere = format!("{}?options=-csearch_path%3D{}", postgres_url(), schema.name);
    if !walk {
        let rig = staged_for(e, rig, &INCREMENTAL_ID, fresh.path()).source_url(&elsewhere);
        let stored = format!("`{table} under the server's own search_path`");
        let now = format!("`{table} under search_path {}`", schema.name);
        return refused_twice_for_the_stream(&rig, fresh.path(), &stored, &now, &read_ids);
    }
    let mut rig = rig.source_url(&elsewhere);
    let said = rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        STREAM_REFUSED,
        vec![
            reset_remedy(&table, None),
            crate::common::Remedy::wrong(
                "pointed the export at another destination",
                Then::Refuses(STREAM_REFUSED),
                |r| r.rebuilt(|r| r.dest_path(third.to_path_buf())),
            ),
            crate::common::Remedy::new(RESTORE, Then::DeliversTheSource, |r| {
                r.rebuilt(|r| r.source_url(postgres_url()))
            }),
            accept_remedy(&table, || {
                e.insert(&table, 11..=12, 170, Some(10));
                e.exec(&format!(
                    "INSERT INTO {}.{table} SELECT * FROM public.{table} WHERE id > 10",
                    schema.name
                ));
            }),
        ],
    );
    let delta = read_ids(dest.added().path());
    if said.every_remedy_applied() {
        assert_eq!(
            delta,
            vec![11, 12],
            "the accepted run keeps the cursor: none of the other schema's 1..=7"
        );
        continues_after_the_acceptance(&rig, &|| read_ids(first));
    } else {
        assert_eq!(
            delta,
            (1..=7).collect::<Vec<_>>(),
            "the reset delivers the other schema's rows in full"
        );
    }
    for want in [
        format!("`{table} under the server's own search_path`"),
        format!("`{table} under search_path {}`", schema.name),
    ] {
        assert!(said.contains(&want), "the refusal names {want}:\n{said}");
    }
    assert!(read_ids(third).is_empty(), "a refused run writes nothing");
}

const STREAM_CODE: &str = "RIVET_STATE_CURSOR_STREAM_MISMATCH";
const STREAM_REFUSED: Refused<'_> = Refused::by_code(STREAM_CODE, 5);
/// The stream refusal's remedy for two exports that share a name.
const OWN_NAMES: &str = "two exports sharing a name in one state database need their own names";

/// Two runs in a row refuse with the stream code (exit 5) naming both streams, and write nothing to `out`.
fn refused_twice_for_the_stream(
    rig: &Rig,
    out: &Path,
    stored: &str,
    now: &str,
    ids: &dyn Fn(&Path) -> Vec<i64>,
) {
    for cycle in 1..=2 {
        let o = rig.run();
        let said = String::from_utf8_lossy(&o.stderr).to_string();
        assert_eq!(
            o.status.code(),
            Some(5),
            "cycle {cycle}: a refusal, not a run:\n{said}"
        );
        for want in [STREAM_CODE, stored, now, "state reset"] {
            assert!(
                said.contains(want),
                "cycle {cycle}: refusal must name {want}:\n{said}"
            );
        }
        assert!(ids(out).is_empty(), "cycle {cycle}: nothing exported");
        assert!(!out.join("_SUCCESS").exists(), "cycle {cycle}: no _SUCCESS");
    }
}

/// `stage` on this rig, with key and cursor columns named as the engine's catalog holds them (Oracle folds to upper case).
fn staged_for(engine: SqlEngine, rig: Rig, stage: &Stage, out: &Path) -> Rig {
    engine
        .staged(rig, stage.0, stage.1)
        .dest_path(out.to_path_buf())
}

/// `text` with the fixture's column names spelled as the engine's catalog holds them.
fn catalog_names(engine: SqlEngine, text: &str) -> String {
    if !engine.folds_upper() {
        return text.to_string();
    }
    ["server_time", "updated_at", "ext_id", "`id`"]
        .iter()
        .fold(text.to_string(), |t, n| t.replace(n, &n.to_uppercase()))
}

/// Sorted ids re-read from every part under `out`, whatever case and integer type the engine gives the column.
pub(crate) fn delivered_ids(engine: SqlEngine, out: &Path) -> Vec<i64> {
    use arrow::array::{Array, Int64Array};
    let col = if engine.folds_upper() { "ID" } else { "id" };
    let mut v = Vec::new();
    for b in read_all_parts(out) {
        let ids = arrow::compute::cast(
            b.column_by_name(col).expect("the id column"),
            &arrow::datatypes::DataType::Int64,
        )
        .expect("an integer id");
        let ids = ids.as_any().downcast_ref::<Int64Array>().unwrap();
        v.extend((0..ids.len()).map(|i| ids.value(i)));
    }
    v.sort_unstable();
    v
}

/// Export table A (ids 101..=110) with `stage`, repoint the SAME export at table B (ids 1..=10) without a reset.
fn stream_repoint(engine: SqlEngine, stage: Stage) {
    engine.alive();
    let (a, _ga) = engine.table("stream_a");
    let (b, _gb) = engine.table("stream_b");
    engine.insert(&a, 101..=110, 170, Some(10));
    engine.insert(&b, 1..=10, 180, Some(10));
    let (first, second) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let ids = |out: &Path| delivered_ids(engine, out);

    let rig = staged_for(engine, engine.rig(&a), &stage, first.path());
    rig.run_ok();
    assert_eq!(ids(first.path()), (101..=110).collect::<Vec<_>>());

    let mut rig = staged_for(engine, rig.repoint(&b), &stage, second.path());
    let own = unique_name("own");
    let said = rig.refuses_twice_then(
        &["run"],
        &[],
        STREAM_REFUSED,
        vec![
            crate::common::Remedy::new(
                &format!("`rivet state reset -c <config> --export {a}` starts `"),
                Then::DeliversTheSource,
                |r| {
                    let reset = r.cli(&["state", "reset", "--export", &a]);
                    let said = String::from_utf8_lossy(&reset.stderr);
                    assert!(reset.status.success(), "{said}");
                },
            ),
            crate::common::Remedy::new(OWN_NAMES, Then::DeliversTheSource, |r| {
                r.rebuilt(|r| r.export_named(&own))
            }),
        ],
    );
    assert!(said.contains(&a) && said.contains(&b), "{said}");
    assert_eq!(ids(second.path()), (1..=10).collect::<Vec<_>>());
}

/// Two configs, one export name, one state, two tables: the second is refused until it has its own name. A SQLite state sits beside its config, so there the second config takes the first one's directory.
fn stream_shared_name(engine: SqlEngine, stage: Stage) {
    engine.alive();
    let (a, _ga) = engine.table("stream_a");
    let (b, _gb) = engine.table("stream_b");
    engine.insert(&a, 101..=110, 170, Some(10));
    engine.insert(&b, 1..=10, 180, Some(10));
    let (first, second) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let ids = |out: &Path| delivered_ids(engine, out);
    let shared = unique_name("shared");

    let one = staged_for(
        engine,
        engine.rig(&a).export_named(&shared),
        &stage,
        first.path(),
    );
    one.run_ok();
    assert_eq!(ids(first.path()), (101..=110).collect::<Vec<_>>());

    let two = if state_url_under_test().is_some() {
        engine.rig(&b).export_named(&shared)
    } else {
        one.repoint(&b)
    };
    let mut two = staged_for(engine, two, &stage, second.path());
    let own = unique_name("own");
    let said = two.refuses_twice_then(
        &["run"],
        &[],
        STREAM_REFUSED,
        vec![crate::common::Remedy::new(
            OWN_NAMES,
            Then::DeliversTheSource,
            |r| r.rebuilt(|r| r.export_named(&own)),
        )],
    );
    assert!(said.contains(&a) && said.contains(&b), "{said}");
    assert_eq!(ids(second.path()), (1..=10).collect::<Vec<_>>());
}

/// The `rivet init` shape (`query:`): a column added to the SELECT keeps the cursor; another FROM table is refused.
fn stream_query_repoint(engine: SqlEngine) {
    engine.alive();
    let (a, _ga) = engine.table("stream_a");
    let (b, _gb) = engine.table("stream_b");
    engine.insert(&a, 101..=110, 170, Some(10));
    engine.insert(&b, 1..=10, 180, Some(10));
    let (dest, other_out) = (Stages::fresh(), tempfile::tempdir().unwrap());
    let ids = |out: &Path| delivered_ids(engine, out);
    let stage = INCREMENTAL_ID;

    let rig = engine
        .rig(&a)
        .query(&format!("SELECT id, ext_id, server_time FROM {a}"));
    let rig = staged_for(engine, rig, &stage, dest.path());
    rig.run_ok();
    assert_eq!(ids(dest.added().path()), (101..=110).collect::<Vec<_>>());

    engine.insert(&a, 111..=113, 160, Some(10));
    let wider = rig.query(&format!(
        "select id, ext_id, server_time, time_spent   from {a}"
    ));
    let wider = read_by_the_cell(
        wider,
        "the parts delivered before the projection was widened hold no `time_spent`, and the oracle reads the whole destination against the wider query",
    );
    wider.run_ok();
    assert_eq!(
        ids(dest.added().path()),
        vec![111, 112, 113],
        "the cursor is kept"
    );

    let other = wider.query(&format!("SELECT id, ext_id, server_time FROM {b}"));
    let other = staged_for(engine, other, &stage, other_out.path());
    refused_twice_for_the_stream(&other, other_out.path(), &a, &b, &ids);
    let reset = other.cli(&["state", "reset", "--export", &a]);
    assert!(
        reset.status.success(),
        "{}",
        String::from_utf8_lossy(&reset.stderr)
    );
    other.run_ok();
    assert_eq!(ids(other_out.path()), (1..=10).collect::<Vec<_>>());
}

/// MongoDB parallel pages without `resume`: repointed at another collection, the same export reads it whole.
fn mongo_parallel_repoint(kind: SourceType) {
    let _mongo = needs::<Mongo>();
    let (m, db) = mongo_database("mt_parallel");
    m.seed_int_id("lo", 10);
    for i in 101..=110 {
        m.upsert_set("hi", i, "v", "row");
    }
    let (first, second) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let rig = Rig::mongo_batch("hi")
        .export_named(&unique_name("hi"))
        .source_url(&mongo_url(kind, &db))
        .mongo("page_size: 4")
        .restage("full", &["parallel: 2"])
        .dest_path(first.path().to_path_buf());
    rig.run_ok();
    assert_eq!(mongo_ids(first.path()), (101..=110).collect::<Vec<_>>());
    let rig = rig.repoint("lo").dest_path(second.path().to_path_buf());
    rig.run_ok();
    assert_eq!(mongo_ids(second.path()), (1..=10).collect::<Vec<_>>());
}

/// Mongo `resume`: export collection `hi` (`_id` 101..=110), then read `lo` (`_id` 1..=10) under the same export name and state.
fn mongo_stream(kind: SourceType, shared_name: bool) {
    let _mongo = needs::<Mongo>();
    let (m, db) = mongo_database("mt_stream");
    m.seed_int_id("lo", 10);
    for i in 101..=110 {
        m.upsert_set("hi", i, "v", "row");
    }
    let (first, second) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let name = unique_name("hi");
    let rig_for = |coll: &str, out: &Path| {
        Rig::mongo_batch(coll)
            .export_named(&name)
            .source_url(&mongo_url(kind, &db))
            .mongo("page_size: 4, resume: true")
            .dest_path(out.to_path_buf())
    };
    let rig = rig_for("hi", first.path());
    rig.run_ok();
    assert_eq!(mongo_ids(first.path()), (101..=110).collect::<Vec<_>>());

    let rig = if shared_name && state_url_under_test().is_some() {
        rig_for("lo", second.path())
    } else {
        rig.repoint("lo").dest_path(second.path().to_path_buf())
    };
    refused_twice_for_the_stream(&rig, second.path(), "hi", "lo", &mongo_ids);

    let rig = if shared_name {
        rig.export_named(&unique_name("own"))
    } else {
        let reset = rig.cli(&["state", "reset", "--export", &name]);
        assert!(
            reset.status.success(),
            "{}",
            String::from_utf8_lossy(&reset.stderr)
        );
        rig
    };
    rig.run_ok();
    assert_eq!(mongo_ids(second.path()), (1..=10).collect::<Vec<_>>());
}

const INTERRUPTED_CODE: &str = "RIVET_STATE_INTERRUPTED_RUN_OWNER_MISMATCH";

enum Remedy {
    FinishTheRun,
    Reset,
}

/// P-06: a checkpointed run of `prior` crashes at `crash_at` with part of ids 1..=10 delivered, then the export becomes `mode: incremental` with no reset. `abandon` is the state subcommand the refusal names.
fn crashed_run_then_incremental(
    engine: SqlEngine,
    prior: Stage,
    crash_at: &str,
    abandon: &str,
    remedy: Remedy,
) {
    engine.alive();
    let (table, _guard) = engine.range_table("crashed_run");
    engine.insert(&table, 1..=10, 180, Some(10));
    let dest = Stages::fresh();
    let out = dest.path();
    let ids = |out: &Path| delivered_ids(engine, out);
    let added = || delivered_ids(engine, dest.added().path());
    let source: Vec<i64> = (1..=10).collect();
    let keeps_a_high_water = prior.1.iter().any(|l| l.starts_with("chunk_by_key"));

    let run = staged_for(engine, engine.rig(&table), &prior, out);
    let crash = run.run_with_env("RIVET_TEST_PANIC_AT", crash_at);
    assert!(!crash.status.success(), "the first run must crash");
    assert_eq!(
        added(),
        vec![1, 2, 3, 4],
        "ids 1..=4 landed first:
{}",
        String::from_utf8_lossy(&crash.stderr)
    );

    let incremental = staged_for(engine, run, &INCREMENTAL_ID, out);
    for cycle in 1..=2 {
        let o = incremental.run();
        let said = String::from_utf8_lossy(&o.stderr).to_string();
        let got = added();
        assert!(
            got.is_empty(),
            "cycle {cycle}: the incremental run delivered {} of {} source ids ({got:?}) past an \
             unfinished run, exit {:?}",
            got.len(),
            source.len(),
            o.status.code()
        );
        assert_eq!(o.status.code(), Some(5), "cycle {cycle}:\n{said}");
        let command = format!("rivet state {abandon} -c <config> --export {table}");
        for want in [
            INTERRUPTED_CODE,
            "of mode `",
            "runs as `incremental`",
            &command,
        ] {
            assert!(
                said.contains(want),
                "cycle {cycle}: must name {want}:\n{said}"
            );
        }
        assert!(!out.join("_SUCCESS").exists(), "cycle {cycle}");
    }

    match remedy {
        Remedy::FinishTheRun => {
            let run = staged_for(engine, incremental, &prior, out);
            run.run_ok();
            assert_eq!(ids(out), source, "the interrupted run finished");
            dest.added();
            engine.insert(&table, 11..=13, 170, Some(10));
            let incremental = staged_for(engine, run, &INCREMENTAL_ID, out);
            incremental.run_ok();
            if keeps_a_high_water {
                assert_eq!(added(), vec![11, 12, 13], "MT2");
            } else {
                assert_eq!(added(), (1..=13).collect::<Vec<_>>(), "MT1");
            }
        }
        Remedy::Reset => {
            let reset = incremental.cli(&["state", abandon, "--export", &table]);
            assert!(
                reset.status.success(),
                "{}",
                String::from_utf8_lossy(&reset.stderr)
            );
            incremental.run_ok();
            assert_eq!(added(), source, "a full pass after the reset");
        }
    }
}

fn crashed_keyset_then_incremental(engine: SqlEngine, remedy: Remedy) {
    crashed_run_then_incremental(
        engine,
        KEYSET_CHECKPOINT,
        "after_keyset_page:0",
        "reset",
        remedy,
    );
}

fn crashed_range_chunk_then_incremental(engine: SqlEngine, remedy: Remedy) {
    crashed_run_then_incremental(
        engine,
        RANGE_CHUNKED,
        "after_chunk_complete:0",
        "reset-chunks",
        remedy,
    );
}

/// Sorted `(id, time_spent)` of every part under `out`, whatever the engine's integer widths and name case.
fn delivered_spent(engine: SqlEngine, out: &Path) -> Vec<(i64, i64)> {
    use arrow::array::{Array, Int64Array};
    let name = |col: &str| match engine.folds_upper() {
        true => col.to_uppercase(),
        false => col.to_string(),
    };
    let mut rows = Vec::new();
    for b in read_all_parts(out) {
        let ints = |col: &str| -> Vec<i64> {
            let cast = arrow::compute::cast(
                b.column_by_name(&name(col)).expect("the column"),
                &arrow::datatypes::DataType::Int64,
            )
            .expect("an integer column");
            let a = cast.as_any().downcast_ref::<Int64Array>().unwrap();
            (0..a.len()).map(|i| a.value(i)).collect()
        };
        rows.extend(ints("id").into_iter().zip(ints("time_spent")));
    }
    rows.sort_unstable();
    rows
}

/// One checkpointed runner shape: its stage, the same stage with the checkpoint removed, where its first run crashes, the state subcommand that abandons it, how many rows the source holds, and whether the table's `id` is its primary key.
struct Checkpointed {
    prior: Stage,
    plain: Stage,
    crash_at: &'static str,
    abandon: &'static str,
    rows: i64,
    primary_key: bool,
}

const RANGE_CHUNK_RUN: Checkpointed = Checkpointed {
    prior: RANGE_CHUNKED,
    plain: RANGE_CHUNKED_PLAIN,
    crash_at: "after_chunk_complete:0",
    abandon: "reset-chunks",
    rows: 10,
    primary_key: true,
};
/// A range-chunk run over a table that fits in one chunk: with a real row estimate the planner runs the uncheckpointed stage as a single pass.
const ONE_CHUNK_RANGE_RUN: Checkpointed = Checkpointed {
    prior: RANGE_CHUNKED,
    plain: RANGE_CHUNKED_PLAIN,
    crash_at: "after_chunk_complete:0",
    abandon: "reset-chunks",
    rows: 3,
    primary_key: true,
};
/// MySQL only (ADR-0020): no `chunk_column` and no single-integer primary key, so the planner pages a unique key by keyset; the table fits in one chunk.
const ONE_CHUNK_AUTO_KEYSET_RUN: Checkpointed = Checkpointed {
    prior: Stage("chunked", &["chunk_size: 4", "chunk_checkpoint: true"]),
    plain: Stage("chunked", &["chunk_size: 4"]),
    crash_at: "after_keyset_page:0",
    abandon: "reset",
    rows: 3,
    primary_key: false,
};
const KEYSET_RUN: Checkpointed = Checkpointed {
    prior: KEYSET_CHECKPOINT,
    plain: KEYSET,
    crash_at: "after_keyset_page:0",
    abandon: "reset",
    rows: 10,
    primary_key: true,
};
const PARALLEL_KEYSET_RUN: Checkpointed = Checkpointed {
    prior: PARALLEL_KEYSET_CHECKPOINT,
    plain: PARALLEL_KEYSET,
    crash_at: "keyset_parallel_range_committed:0",
    abandon: "reset",
    rows: 10,
    primary_key: true,
};

/// MT10: a checkpointed run crashes with a part of ids 1..=`shape.rows` delivered (the row estimate refreshed first, so the plan does not follow the engine's guess), then the export drops its checkpoint with no reset: refused twice, nothing written. After `remedy` the uncheckpointed run delivers the source as it is (as a single pass when the table fits in one chunk), and the checkpoint put back starts a fresh run over rows changed since.
fn crashed_run_then_checkpoint_removed(engine: SqlEngine, shape: Checkpointed, remedy: Remedy) {
    engine.alive();
    let (table, _guard) = match shape.primary_key {
        true => engine.range_table("ckpt_removed"),
        false => engine.table_without_a_primary_key("ckpt_removed"),
    };
    engine.insert(&table, 1..=shape.rows, 180, Some(10));
    engine.refresh_row_estimate(&table);
    let one_chunk = shape.rows <= 4;
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (crashed, plain_out, fresh) = (dirs[0].path(), dirs[1].path(), dirs[2].path());
    let ids = |out: &Path| delivered_ids(engine, out);
    let source: Vec<i64> = (1..=shape.rows).collect();

    let run = staged_for(engine, engine.rig(&table), &shape.prior, crashed);
    let crash = run.run_with_env("RIVET_TEST_PANIC_AT", shape.crash_at);
    assert!(!crash.status.success(), "the first run must crash");
    assert!(
        !ids(crashed).is_empty(),
        "the crashed run delivered a part first:\n{}",
        String::from_utf8_lossy(&crash.stderr)
    );

    let plain = staged_for(engine, run, &shape.plain, plain_out);
    for cycle in 1..=2 {
        let o = plain.run();
        let said = String::from_utf8_lossy(&o.stderr).to_string();
        let got = ids(plain_out);
        assert!(
            got.is_empty(),
            "cycle {cycle}: the run without the checkpoint delivered {} of {} source ids \
             ({got:?}) beside an unfinished run, exit {:?}",
            got.len(),
            source.len(),
            o.status.code()
        );
        assert_eq!(o.status.code(), Some(5), "cycle {cycle}:\n{said}");
        let command = format!("rivet state {} -c <config> --export {table}", shape.abandon);
        for want in [
            INTERRUPTED_CODE,
            "of mode `",
            "runs without the checkpoint that run was opened with",
            "restore the checkpoint setting (`chunk_checkpoint: true`",
            &command,
        ] {
            assert!(
                said.contains(want),
                "cycle {cycle}: must name {want}:\n{said}"
            );
        }
        assert!(!plain_out.join("_SUCCESS").exists(), "cycle {cycle}");
    }

    let plain = match remedy {
        Remedy::FinishTheRun => {
            let run = staged_for(engine, plain, &shape.prior, crashed);
            run.run_ok();
            assert_eq!(ids(crashed), source, "the interrupted run finished");
            staged_for(engine, run, &shape.plain, plain_out)
        }
        Remedy::Reset => {
            let reset = plain.cli(&["state", shape.abandon, "--export", &table]);
            assert!(
                reset.status.success(),
                "{}",
                String::from_utf8_lossy(&reset.stderr)
            );
            plain
        }
    };
    let change = |ids: &str, to: i64| {
        engine.exec(&format!(
            "UPDATE {table} SET time_spent = {to} WHERE id IN ({ids})"
        ))
    };
    let expect = |changed: &[(i64, i64)]| -> Vec<(i64, i64)> {
        let to = |id: i64| changed.iter().find(|c| c.0 == id).map_or(10, |c| c.1);
        (1..=shape.rows).map(|id| (id, to(id))).collect()
    };
    change("1, 5, 9", 99);
    plain.run_ok();
    assert_eq!(
        delivered_spent(engine, plain_out),
        expect(&[(1, 99), (5, 99), (9, 99)]),
        "the run without the checkpoint, once the unfinished run is settled"
    );
    if one_chunk {
        let single_passes = plain.state_count(
            "SELECT COUNT(*) FROM export_metrics WHERE export_name = '{export}' \
             AND mode = 'full' AND status = 'success'",
        );
        assert_eq!(
            single_passes, 1,
            "a table that fits in one chunk runs as a single pass"
        );
    }

    change("2, 6, 10", 77);
    let again = staged_for(engine, plain, &shape.prior, fresh);
    let said = again.run_ok_capture();
    assert!(
        !said.contains("resuming it"),
        "no run is left to resume:\n{said}"
    );
    assert_eq!(
        delivered_spent(engine, fresh),
        expect(&[(1, 99), (5, 99), (9, 99), (2, 77), (6, 77), (10, 77)]),
        "the checkpoint back on reads the source as it is now"
    );
}

/// The checkpoint-removed run, finished through the checkpoint the refusal names.
fn crashed_checkpoint_removed_finish(engine: SqlEngine, shape: Checkpointed) {
    crashed_run_then_checkpoint_removed(engine, shape, Remedy::FinishTheRun)
}

/// The checkpoint-removed run, abandoned through the reset the refusal names.
fn crashed_checkpoint_removed_reset(engine: SqlEngine, shape: Checkpointed) {
    crashed_run_then_checkpoint_removed(engine, shape, Remedy::Reset)
}

/// MT10 on MongoDB: a `resume: true` run crashes after its first page, then `resume` is removed.
fn crashed_resume_then_resume_removed_mongo(kind: SourceType, remedy: Remedy) {
    let _mongo = needs::<Mongo>();
    let (m, db) = mongo_database("mt_resume_off");
    m.seed_int_id("t", 10);
    let (crashed, plain_out) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let strings = |dir: &Path, col: &str| dir_parquet_distinct_strings(dir, col);
    let source: Vec<i64> = (1..=10).collect();
    let resumable = |rig: Rig| {
        rig.mongo("page_size: 4, resume: true")
            .restage("full", &[])
            .dest_path(crashed.path().to_path_buf())
    };
    let unresumable = |rig: Rig| {
        rig.mongo("page_size: 4")
            .restage("full", &[])
            .dest_path(plain_out.path().to_path_buf())
    };

    let run = resumable(
        Rig::mongo_batch("t")
            .source_url(&mongo_url(kind, &db))
            .export_named(&db),
    );
    let crash = run.run_with_env("RIVET_TEST_PANIC_AT", "after_keyset_page:0");
    assert!(!crash.status.success(), "the first run must crash");
    assert_eq!(
        mongo_ids(crashed.path()),
        vec![1, 2, 3, 4],
        "page 0 landed first"
    );

    let plain = unresumable(run);
    for cycle in 1..=2 {
        let o = plain.run();
        let said = String::from_utf8_lossy(&o.stderr).to_string();
        let got = mongo_ids(plain_out.path());
        assert!(
            got.is_empty(),
            "cycle {cycle}: the run without `resume` delivered {} of {} source ids ({got:?}) \
             beside an unfinished run, exit {:?}",
            got.len(),
            source.len(),
            o.status.code()
        );
        assert_eq!(o.status.code(), Some(5), "cycle {cycle}:\n{said}");
        for want in [
            INTERRUPTED_CODE,
            "of mode `keyset`",
            "MongoDB's `source.mongo.resume: true`",
            &format!("rivet state reset -c <config> --export {db}"),
        ] {
            assert!(
                said.contains(want),
                "cycle {cycle}: must name {want}:\n{said}"
            );
        }
    }

    let plain = match remedy {
        Remedy::FinishTheRun => {
            let run = resumable(plain);
            run.run_ok();
            assert_eq!(
                mongo_ids(crashed.path()),
                source,
                "the interrupted run finished"
            );
            unresumable(run)
        }
        Remedy::Reset => {
            let reset = plain.cli(&["state", "reset", "--export", &db]);
            assert!(
                reset.status.success(),
                "{}",
                String::from_utf8_lossy(&reset.stderr)
            );
            plain
        }
    };
    for id in [1, 5, 9] {
        m.upsert_set("t", id, "v", "changed");
    }
    plain.run_ok();
    assert_eq!(mongo_ids(plain_out.path()), source);
    let changed = strings(plain_out.path(), "document")
        .iter()
        .filter(|d| d.contains("changed"))
        .count();
    assert_eq!(
        changed, 3,
        "the run without `resume` reads the source as it is now"
    );
}

/// P-02: config A crashes after chunk 0; config B (same export name, table name and chunk settings, ANOTHER database) must deliver its own rows, twice; A then resumes its own run.
fn range_chunk_shared_name_another_source(engine: SqlEngine) {
    engine.alive_with_second_database();
    let other = engine.second_database("chunk_other");
    let (table, _guard) = engine.range_table("chunk_shared");
    engine.insert(&table, 1..=10, 180, Some(10));
    other.table_with(&table, 1..=30);
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let ids = |out: &Path| delivered_ids(engine, out);

    let a = staged_for(engine, engine.rig(&table), &RANGE_CHUNKED, dirs[0].path());
    let crash = a.run_with_env("RIVET_TEST_PANIC_AT", "after_chunk_complete:0");
    assert!(!crash.status.success(), "config A must crash");
    let partial = ids(dirs[0].path());
    assert!(
        !partial.is_empty() && partial.len() < 10,
        "A crashed mid-run: {partial:?}"
    );

    let mut b = a.source_url(&other.url());
    for (cycle, out) in [(1, dirs[1].path()), (2, dirs[2].path())] {
        b = staged_for(engine, b, &RANGE_CHUNKED, out);
        let o = b.run();
        let got = ids(out);
        assert_eq!(
            got,
            (1..=30).collect::<Vec<_>>(),
            "cycle {cycle}: B delivered {} of its 30 source ids, exit {:?}:\n{}",
            got.len(),
            o.status.code(),
            String::from_utf8_lossy(&o.stderr)
        );
        assert!(o.status.success(), "cycle {cycle}");
    }

    let a = staged_for(
        engine,
        b.source_url(engine.url()),
        &RANGE_CHUNKED,
        dirs[0].path(),
    );
    let said = a.run_ok_capture();
    assert!(
        said.contains("resuming it"),
        "A resumes its own run:\n{said}"
    );
    assert_eq!(ids(dirs[0].path()), (1..=10).collect::<Vec<_>>());
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn a_one_chunk_auto_keyset_run_without_its_checkpoint_is_refused_as_its_own_mode_finish_the_run_mysql()
 {
    crashed_run_then_checkpoint_removed(
        SqlEngine::Mysql,
        ONE_CHUNK_AUTO_KEYSET_RUN,
        Remedy::FinishTheRun,
    );
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn a_one_chunk_auto_keyset_run_without_its_checkpoint_is_refused_as_its_own_mode_reset_mysql() {
    crashed_run_then_checkpoint_removed(SqlEngine::Mysql, ONE_CHUNK_AUTO_KEYSET_RUN, Remedy::Reset);
}

/// The edited filter, refused twice, with every named remedy walked.
fn incremental_query_filter_edited(e: SqlEngine) {
    edited_query_filter(e, true)
}

/// The edited filter, refused twice, with no remedy walked.
fn incremental_query_filter_edited_is_refused_twice(e: SqlEngine) {
    edited_query_filter(e, false)
}

/// An incremental export repointed at another table.
fn incremental_repointed_at_another_table(e: SqlEngine) {
    stream_repoint(e, INCREMENTAL_ID)
}

/// A keyset_incremental export repointed at another table; on MongoDB a `resume` export at another collection.
fn keyset_incremental_repointed_at_another_table(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Mongo => mongo_stream(kind, false),
        LiveSource::Sql(e) => stream_repoint(e, KEYSET_INCREMENTAL_ID),
    }
}

/// A parallel keyset_incremental export repointed at another table; on MongoDB the parallel reader stores no position, so another collection is read whole.
fn parallel_keyset_incremental_repointed_at_another_table(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Mongo => mongo_parallel_repoint(kind),
        LiveSource::Sql(e) => stream_repoint(e, PARALLEL_KEYSET_INCREMENTAL_ID),
    }
}

/// Two configs share an export name over two tables; on MongoDB over two collections.
fn incremental_shared_name_another_table(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Mongo => mongo_stream(kind, true),
        LiveSource::Sql(e) => stream_shared_name(e, INCREMENTAL_ID),
    }
}

/// A crashed keyset run met by incremental, then finished.
fn crashed_keyset_then_incremental_finish_the_run(e: SqlEngine) {
    crashed_keyset_then_incremental(e, Remedy::FinishTheRun)
}

/// A crashed keyset run met by incremental, then reset.
fn crashed_keyset_then_incremental_reset(e: SqlEngine) {
    crashed_keyset_then_incremental(e, Remedy::Reset)
}

/// A crashed range-chunk run met by incremental, then finished.
fn crashed_range_chunk_then_incremental_finish_the_run(e: SqlEngine) {
    crashed_range_chunk_then_incremental(e, Remedy::FinishTheRun)
}

/// A crashed range-chunk run met by incremental, then reset.
fn crashed_range_chunk_then_incremental_reset(e: SqlEngine) {
    crashed_range_chunk_then_incremental(e, Remedy::Reset)
}

/// A crashed range-chunk run without its checkpoint, then finished.
fn crashed_range_chunk_then_checkpoint_removed_finish_the_run(e: SqlEngine) {
    crashed_checkpoint_removed_finish(e, RANGE_CHUNK_RUN)
}

/// A crashed range-chunk run without its checkpoint, then reset.
fn crashed_range_chunk_then_checkpoint_removed_reset(e: SqlEngine) {
    crashed_checkpoint_removed_reset(e, RANGE_CHUNK_RUN)
}

/// The same over a table that fits in one chunk, then finished.
fn one_chunk_range_run_without_its_checkpoint_finished(e: SqlEngine) {
    crashed_checkpoint_removed_finish(e, ONE_CHUNK_RANGE_RUN)
}

/// The same over a table that fits in one chunk, then reset.
fn one_chunk_range_run_without_its_checkpoint_reset(e: SqlEngine) {
    crashed_checkpoint_removed_reset(e, ONE_CHUNK_RANGE_RUN)
}

/// A crashed keyset run without its checkpoint (MongoDB: without `resume`), then finished.
fn crashed_keyset_then_checkpoint_removed_finish_the_run(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Mongo => crashed_resume_then_resume_removed_mongo(kind, Remedy::FinishTheRun),
        LiveSource::Sql(e) => crashed_checkpoint_removed_finish(e, KEYSET_RUN),
    }
}

/// A crashed keyset run without its checkpoint (MongoDB: without `resume`), then reset.
fn crashed_keyset_then_checkpoint_removed_reset(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Mongo => crashed_resume_then_resume_removed_mongo(kind, Remedy::Reset),
        LiveSource::Sql(e) => crashed_checkpoint_removed_reset(e, KEYSET_RUN),
    }
}

/// A crashed parallel keyset run without its checkpoint, then finished.
fn crashed_parallel_keyset_then_checkpoint_removed_finish_the_run(e: SqlEngine) {
    crashed_checkpoint_removed_finish(e, PARALLEL_KEYSET_RUN)
}

/// A crashed parallel keyset run without its checkpoint, then reset.
fn crashed_parallel_keyset_then_checkpoint_removed_reset(e: SqlEngine) {
    crashed_checkpoint_removed_reset(e, PARALLEL_KEYSET_RUN)
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn full_then_incremental_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    full_then_incremental(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn full_then_incremental_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    full_then_incremental(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn full_then_incremental_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    full_then_incremental(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn full_then_incremental_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    full_then_incremental(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn full_then_incremental_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    full_then_incremental(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn time_window_then_incremental_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    time_window_then_incremental(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn time_window_then_incremental_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    time_window_then_incremental(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn time_window_then_incremental_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    time_window_then_incremental(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn time_window_then_incremental_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    time_window_then_incremental(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn range_chunked_then_incremental_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    range_chunked_then_incremental(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn range_chunked_then_incremental_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    range_chunked_then_incremental(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn range_chunked_then_incremental_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    range_chunked_then_incremental(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn range_chunked_then_incremental_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    range_chunked_then_incremental(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn keyset_then_incremental_same_key_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    keyset_then_incremental_same_key(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn keyset_then_incremental_same_key_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    keyset_then_incremental_same_key(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn keyset_then_incremental_same_key_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    keyset_then_incremental_same_key(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn keyset_then_incremental_same_key_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    keyset_then_incremental_same_key(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn keyset_then_incremental_same_key_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    keyset_then_incremental_same_key(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn keyset_checkpoint_then_incremental_same_key_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    keyset_checkpoint_then_incremental_same_key(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn keyset_checkpoint_then_incremental_same_key_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    keyset_checkpoint_then_incremental_same_key(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn keyset_checkpoint_then_incremental_same_key_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    keyset_checkpoint_then_incremental_same_key(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn keyset_checkpoint_then_incremental_same_key_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    keyset_checkpoint_then_incremental_same_key(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn parallel_keyset_then_incremental_same_key_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    parallel_keyset_then_incremental_same_key(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn parallel_keyset_then_incremental_same_key_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    parallel_keyset_then_incremental_same_key(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn parallel_keyset_then_incremental_same_key_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    parallel_keyset_then_incremental_same_key(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn parallel_keyset_then_incremental_same_key_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    parallel_keyset_then_incremental_same_key(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn parallel_keyset_then_incremental_same_key_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    parallel_keyset_then_incremental_same_key(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn keyset_then_incremental_other_column_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    keyset_then_incremental_other_column(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn keyset_then_incremental_other_column_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    keyset_then_incremental_other_column(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn keyset_then_incremental_other_column_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    keyset_then_incremental_other_column(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn keyset_then_incremental_other_column_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    keyset_then_incremental_other_column(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn keyset_incremental_key_change_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    keyset_incremental_key_change(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn keyset_incremental_key_change_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    keyset_incremental_key_change(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn keyset_incremental_key_change_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    keyset_incremental_key_change(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn keyset_incremental_key_change_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    keyset_incremental_key_change(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_then_keyset_incremental_same_key_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    incremental_then_keyset_incremental_same_key(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_then_keyset_incremental_same_key_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    incremental_then_keyset_incremental_same_key(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_then_keyset_incremental_same_key_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    incremental_then_keyset_incremental_same_key(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_then_keyset_incremental_same_key_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    incremental_then_keyset_incremental_same_key(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_cursor_change_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    incremental_cursor_change(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_cursor_change_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    incremental_cursor_change(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_cursor_change_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    incremental_cursor_change(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_cursor_change_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    incremental_cursor_change(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_single_to_coalesce_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    incremental_single_to_coalesce(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_single_to_coalesce_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    incremental_single_to_coalesce(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_single_to_coalesce_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    incremental_single_to_coalesce(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_single_to_coalesce_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    incremental_single_to_coalesce(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_adding_settle_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    incremental_adding_settle(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_adding_settle_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    incremental_adding_settle(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_adding_settle_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    incremental_adding_settle(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_adding_settle_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    incremental_adding_settle(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn legacy_keyset_state_then_other_column_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    legacy_keyset_state_then_other_column(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn legacy_keyset_state_then_other_column_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    legacy_keyset_state_then_other_column(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn legacy_keyset_state_then_other_column_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    legacy_keyset_state_then_other_column(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn legacy_keyset_state_then_other_column_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    legacy_keyset_state_then_other_column(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn legacy_incremental_state_then_other_column_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    legacy_incremental_state_then_other_column(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn legacy_incremental_state_then_other_column_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    legacy_incremental_state_then_other_column(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn legacy_incremental_state_then_other_column_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    legacy_incremental_state_then_other_column(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn legacy_incremental_state_then_other_column_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    legacy_incremental_state_then_other_column(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resumed_parallel_keyset_then_incremental_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    resumed_parallel_keyset_then_incremental(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resumed_parallel_keyset_then_incremental_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    resumed_parallel_keyset_then_incremental(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resumed_parallel_keyset_then_incremental_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    resumed_parallel_keyset_then_incremental(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn resumed_parallel_keyset_then_incremental_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    resumed_parallel_keyset_then_incremental(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_url_without_its_default_port_continues_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    source_url_without_its_default_port_continues(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_url_without_its_default_port_continues_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    source_url_without_its_default_port_continues(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_url_without_its_default_port_continues_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    source_url_without_its_default_port_continues(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn source_url_without_its_default_port_continues_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    source_url_without_its_default_port_continues(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_url_without_its_default_port_continues_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    source_url_without_its_default_port_continues(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_source_credentials_changed_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    incremental_source_credentials_changed(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_source_credentials_changed_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    incremental_source_credentials_changed(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_source_credentials_changed_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    incremental_source_credentials_changed(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_source_credentials_changed_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    incremental_source_credentials_changed(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_password_holding_a_property_keeps_two_servers_apart_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_password_holding_a_property_keeps_two_servers_apart(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_password_holding_a_property_keeps_two_servers_apart_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_password_holding_a_property_keeps_two_servers_apart(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_password_holding_a_property_keeps_two_servers_apart_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_password_holding_a_property_keeps_two_servers_apart(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_password_holding_a_property_keeps_two_servers_apart_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_password_holding_a_property_keeps_two_servers_apart(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_source_url_moved_between_slots_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    incremental_source_url_moved_between_slots(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_source_url_moved_between_slots_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    incremental_source_url_moved_between_slots(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_source_url_moved_between_slots_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    incremental_source_url_moved_between_slots(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_source_url_moved_between_slots_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    incremental_source_url_moved_between_slots(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn chunked_over_an_empty_then_one_row_table_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    chunked_over_an_empty_then_one_row_table(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn chunked_over_an_empty_then_one_row_table_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    chunked_over_an_empty_then_one_row_table(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn chunked_over_an_empty_then_one_row_table_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    chunked_over_an_empty_then_one_row_table(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn chunked_over_an_empty_then_one_row_table_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    chunked_over_an_empty_then_one_row_table(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_first_run_over_an_empty_table_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    incremental_first_run_over_an_empty_table(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_first_run_over_an_empty_table_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    incremental_first_run_over_an_empty_table(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_first_run_over_an_empty_table_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    incremental_first_run_over_an_empty_table(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_first_run_over_an_empty_table_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    incremental_first_run_over_an_empty_table(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_one_export_run_alone_then_all_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    incremental_one_export_run_alone_then_all(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_one_export_run_alone_then_all_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    incremental_one_export_run_alone_then_all(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_one_export_run_alone_then_all_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    incremental_one_export_run_alone_then_all(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_one_export_run_alone_then_all_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    incremental_one_export_run_alone_then_all(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_query_filter_edited_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    incremental_query_filter_edited(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_query_filter_edited_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    incremental_query_filter_edited(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_query_filter_edited_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    incremental_query_filter_edited(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_query_filter_edited_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    incremental_query_filter_edited(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_query_filter_edited_is_refused_twice_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    incremental_query_filter_edited_is_refused_twice(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_query_filter_edited_is_refused_twice_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    incremental_query_filter_edited_is_refused_twice(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_query_filter_edited_is_refused_twice_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    incremental_query_filter_edited_is_refused_twice(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_query_filter_edited_is_refused_twice_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    incremental_query_filter_edited_is_refused_twice(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_query_cosmetic_edit_is_refused_until_accepted_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    incremental_query_cosmetic_edit_is_refused_until_accepted(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_query_cosmetic_edit_is_refused_until_accepted_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    incremental_query_cosmetic_edit_is_refused_until_accepted(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_query_cosmetic_edit_is_refused_until_accepted_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    incremental_query_cosmetic_edit_is_refused_until_accepted(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_query_cosmetic_edit_is_refused_until_accepted_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    incremental_query_cosmetic_edit_is_refused_until_accepted(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_query_param_value_changes_between_runs_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    incremental_query_param_value_changes_between_runs(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_query_param_value_changes_between_runs_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    incremental_query_param_value_changes_between_runs(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_query_param_value_changes_between_runs_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    incremental_query_param_value_changes_between_runs(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_query_param_value_changes_between_runs_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    incremental_query_param_value_changes_between_runs(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_login_picks_another_schema_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    incremental_login_picks_another_schema(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_login_picks_another_schema_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    incremental_login_picks_another_schema(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_login_picks_another_schema_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    incremental_login_picks_another_schema(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_login_picks_another_schema_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    incremental_login_picks_another_schema(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_database_differs_only_in_case_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    incremental_database_differs_only_in_case(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_database_differs_only_in_case_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    incremental_database_differs_only_in_case(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_database_differs_only_in_case_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    incremental_database_differs_only_in_case(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_database_differs_only_in_case_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    incremental_database_differs_only_in_case(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_interrupted_run_login_picks_another_schema_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_interrupted_run_login_picks_another_schema(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_interrupted_run_login_picks_another_schema_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_interrupted_run_login_picks_another_schema(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_interrupted_run_login_picks_another_schema_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_interrupted_run_login_picks_another_schema(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_interrupted_run_login_picks_another_schema_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_interrupted_run_login_picks_another_schema(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_table_dropped_and_created_again_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    incremental_table_dropped_and_created_again(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_table_dropped_and_created_again_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    incremental_table_dropped_and_created_again(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_table_dropped_and_created_again_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    incremental_table_dropped_and_created_again(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_table_dropped_and_created_again_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    incremental_table_dropped_and_created_again(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_interrupted_run_table_created_again_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_interrupted_run_table_created_again(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_interrupted_run_table_created_again_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_interrupted_run_table_created_again(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_interrupted_run_table_created_again_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_interrupted_run_table_created_again(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_interrupted_run_table_created_again_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_interrupted_run_table_created_again(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_repointed_at_another_table_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    incremental_repointed_at_another_table(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_repointed_at_another_table_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    incremental_repointed_at_another_table(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_repointed_at_another_table_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    incremental_repointed_at_another_table(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_repointed_at_another_table_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    incremental_repointed_at_another_table(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_query_repointed_at_another_table_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    stream_query_repoint(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_query_repointed_at_another_table_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    stream_query_repoint(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_query_repointed_at_another_table_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    stream_query_repoint(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_query_repointed_at_another_table_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    stream_query_repoint(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn keyset_incremental_repointed_at_another_table_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    keyset_incremental_repointed_at_another_table(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn keyset_incremental_repointed_at_another_table_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    keyset_incremental_repointed_at_another_table(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn keyset_incremental_repointed_at_another_table_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    keyset_incremental_repointed_at_another_table(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn keyset_incremental_repointed_at_another_table_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    keyset_incremental_repointed_at_another_table(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn keyset_incremental_repointed_at_another_table_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    keyset_incremental_repointed_at_another_table(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn parallel_keyset_incremental_repointed_at_another_table_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    parallel_keyset_incremental_repointed_at_another_table(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn parallel_keyset_incremental_repointed_at_another_table_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    parallel_keyset_incremental_repointed_at_another_table(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn parallel_keyset_incremental_repointed_at_another_table_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    parallel_keyset_incremental_repointed_at_another_table(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn parallel_keyset_incremental_repointed_at_another_table_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    parallel_keyset_incremental_repointed_at_another_table(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn parallel_keyset_incremental_repointed_at_another_table_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    parallel_keyset_incremental_repointed_at_another_table(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_shared_name_another_table_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    incremental_shared_name_another_table(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_shared_name_another_table_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    incremental_shared_name_another_table(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_shared_name_another_table_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    incremental_shared_name_another_table(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_shared_name_another_table_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    incremental_shared_name_another_table(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_shared_name_another_table_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    incremental_shared_name_another_table(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn crashed_keyset_then_incremental_finish_the_run_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    crashed_keyset_then_incremental_finish_the_run(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn crashed_keyset_then_incremental_finish_the_run_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    crashed_keyset_then_incremental_finish_the_run(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn crashed_keyset_then_incremental_finish_the_run_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    crashed_keyset_then_incremental_finish_the_run(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn crashed_keyset_then_incremental_finish_the_run_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    crashed_keyset_then_incremental_finish_the_run(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn crashed_keyset_then_incremental_reset_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    crashed_keyset_then_incremental_reset(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn crashed_keyset_then_incremental_reset_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    crashed_keyset_then_incremental_reset(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn crashed_keyset_then_incremental_reset_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    crashed_keyset_then_incremental_reset(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn crashed_keyset_then_incremental_reset_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    crashed_keyset_then_incremental_reset(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn crashed_range_chunk_then_incremental_finish_the_run_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    crashed_range_chunk_then_incremental_finish_the_run(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn crashed_range_chunk_then_incremental_finish_the_run_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    crashed_range_chunk_then_incremental_finish_the_run(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn crashed_range_chunk_then_incremental_finish_the_run_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    crashed_range_chunk_then_incremental_finish_the_run(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn crashed_range_chunk_then_incremental_finish_the_run_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    crashed_range_chunk_then_incremental_finish_the_run(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn crashed_range_chunk_then_incremental_reset_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    crashed_range_chunk_then_incremental_reset(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn crashed_range_chunk_then_incremental_reset_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    crashed_range_chunk_then_incremental_reset(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn crashed_range_chunk_then_incremental_reset_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    crashed_range_chunk_then_incremental_reset(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn crashed_range_chunk_then_incremental_reset_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    crashed_range_chunk_then_incremental_reset(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn crashed_range_chunk_then_checkpoint_removed_finish_the_run_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    crashed_range_chunk_then_checkpoint_removed_finish_the_run(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn crashed_range_chunk_then_checkpoint_removed_finish_the_run_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    crashed_range_chunk_then_checkpoint_removed_finish_the_run(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn crashed_range_chunk_then_checkpoint_removed_finish_the_run_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    crashed_range_chunk_then_checkpoint_removed_finish_the_run(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn crashed_range_chunk_then_checkpoint_removed_finish_the_run_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    crashed_range_chunk_then_checkpoint_removed_finish_the_run(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn crashed_range_chunk_then_checkpoint_removed_reset_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    crashed_range_chunk_then_checkpoint_removed_reset(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn crashed_range_chunk_then_checkpoint_removed_reset_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    crashed_range_chunk_then_checkpoint_removed_reset(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn crashed_range_chunk_then_checkpoint_removed_reset_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    crashed_range_chunk_then_checkpoint_removed_reset(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn crashed_range_chunk_then_checkpoint_removed_reset_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    crashed_range_chunk_then_checkpoint_removed_reset(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_one_chunk_range_run_without_its_checkpoint_is_refused_as_its_own_mode_finish_the_run_postgres()
{
    let _driven = Driven::stack(SourceType::Postgres);
    one_chunk_range_run_without_its_checkpoint_finished(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_one_chunk_range_run_without_its_checkpoint_is_refused_as_its_own_mode_finish_the_run_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    one_chunk_range_run_without_its_checkpoint_finished(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_one_chunk_range_run_without_its_checkpoint_is_refused_as_its_own_mode_finish_the_run_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    one_chunk_range_run_without_its_checkpoint_finished(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_one_chunk_range_run_without_its_checkpoint_is_refused_as_its_own_mode_finish_the_run_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    one_chunk_range_run_without_its_checkpoint_finished(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_one_chunk_range_run_without_its_checkpoint_is_refused_as_its_own_mode_reset_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    one_chunk_range_run_without_its_checkpoint_reset(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_one_chunk_range_run_without_its_checkpoint_is_refused_as_its_own_mode_reset_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    one_chunk_range_run_without_its_checkpoint_reset(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_one_chunk_range_run_without_its_checkpoint_is_refused_as_its_own_mode_reset_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    one_chunk_range_run_without_its_checkpoint_reset(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_one_chunk_range_run_without_its_checkpoint_is_refused_as_its_own_mode_reset_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    one_chunk_range_run_without_its_checkpoint_reset(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn crashed_keyset_then_checkpoint_removed_finish_the_run_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    crashed_keyset_then_checkpoint_removed_finish_the_run(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn crashed_keyset_then_checkpoint_removed_finish_the_run_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    crashed_keyset_then_checkpoint_removed_finish_the_run(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn crashed_keyset_then_checkpoint_removed_finish_the_run_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    crashed_keyset_then_checkpoint_removed_finish_the_run(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn crashed_keyset_then_checkpoint_removed_finish_the_run_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    crashed_keyset_then_checkpoint_removed_finish_the_run(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn crashed_keyset_then_checkpoint_removed_finish_the_run_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    crashed_keyset_then_checkpoint_removed_finish_the_run(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn crashed_keyset_then_checkpoint_removed_reset_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    crashed_keyset_then_checkpoint_removed_reset(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn crashed_keyset_then_checkpoint_removed_reset_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    crashed_keyset_then_checkpoint_removed_reset(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn crashed_keyset_then_checkpoint_removed_reset_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    crashed_keyset_then_checkpoint_removed_reset(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn crashed_keyset_then_checkpoint_removed_reset_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    crashed_keyset_then_checkpoint_removed_reset(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn crashed_keyset_then_checkpoint_removed_reset_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    crashed_keyset_then_checkpoint_removed_reset(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn crashed_parallel_keyset_then_checkpoint_removed_finish_the_run_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    crashed_parallel_keyset_then_checkpoint_removed_finish_the_run(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn crashed_parallel_keyset_then_checkpoint_removed_finish_the_run_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    crashed_parallel_keyset_then_checkpoint_removed_finish_the_run(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn crashed_parallel_keyset_then_checkpoint_removed_finish_the_run_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    crashed_parallel_keyset_then_checkpoint_removed_finish_the_run(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn crashed_parallel_keyset_then_checkpoint_removed_finish_the_run_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    crashed_parallel_keyset_then_checkpoint_removed_finish_the_run(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn crashed_parallel_keyset_then_checkpoint_removed_reset_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    crashed_parallel_keyset_then_checkpoint_removed_reset(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn crashed_parallel_keyset_then_checkpoint_removed_reset_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    crashed_parallel_keyset_then_checkpoint_removed_reset(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn crashed_parallel_keyset_then_checkpoint_removed_reset_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    crashed_parallel_keyset_then_checkpoint_removed_reset(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn crashed_parallel_keyset_then_checkpoint_removed_reset_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    crashed_parallel_keyset_then_checkpoint_removed_reset(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn range_chunk_shared_name_another_source_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    range_chunk_shared_name_another_source(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn range_chunk_shared_name_another_source_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    range_chunk_shared_name_another_source(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn range_chunk_shared_name_another_source_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    range_chunk_shared_name_another_source(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live+gate-only: requires the oracle-latin1 service"]
fn range_chunk_shared_name_another_source_oracle() {
    let _driven = Driven::gate_only(SourceType::Oracle);
    range_chunk_shared_name_another_source(sql(SourceType::Oracle))
}

// @generated end
