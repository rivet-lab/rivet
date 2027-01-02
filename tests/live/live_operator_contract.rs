//! The operator contract, from the 2026-10-07 CLI sweep by hand (docs/operator-contract-matrix.yaml):
//! what rivet's exit, its refusal text and its advice commands promise an operator, one generator
//! per pattern and one cell per engine. A cell asserts the correct behaviour; one that fails today
//! is a cell acknowledged in dev/release_oracle/known_red.py.
//!
//! Oracles: the exit code and `Error:` line of the real binary, the destination re-read, the
//! source, and the engine's own catalog. Refusals with a remedy go through `Rig::refuses_twice_then`;
//! a CDC stream that cannot continue goes through `Rig::refuses_twice_and_walks_out`.

use crate::common::need::*;
use crate::common::*;
use crate::live_cdc_schema_drift::accepts_what_no_log_tells;
use rivet::config::SourceType;

const ROWS: i64 = 40;
const MONGO_PORT: u16 = 27017;

/// A fresh `(id, v)` table holding `v = id` for ids `1..=n`, and its drop guard.
fn id_v_table(engine: SqlEngine, tag: &str, n: i64) -> (String, Box<dyn std::any::Any>) {
    keyed_table(engine, tag, n, engine.int64())
}

/// [`id_v_table`] with the integer key type range chunking takes on this engine (Oracle: `NUMBER(18)`).
fn range_table(engine: SqlEngine, tag: &str, n: i64) -> (String, Box<dyn std::any::Any>) {
    let key = if engine.folds_upper() {
        "NUMBER(18)"
    } else {
        engine.int64()
    };
    keyed_table(engine, tag, n, key)
}

/// An `(id, v)` table whose key has type `key`, holding `v = id` for ids `1..=n`.
fn keyed_table(
    engine: SqlEngine,
    tag: &str,
    n: i64,
    key: &str,
) -> (String, Box<dyn std::any::Any>) {
    engine.alive();
    let (id, v, int) = (engine.col("id"), engine.col("v"), engine.int64());
    let (table, guard) = engine.create(tag, &format!("{id} {key} PRIMARY KEY, {v} {int} NOT NULL"));
    insert_ids(engine, &table, 1..=n);
    (table, guard)
}

/// A fresh database on the standalone MongoDB with `n` int-`_id` documents in `t`: its URL, handle and drop guard.
fn mongo_db(tag: &str, n: i64) -> (String, MongoTest, MongoDbGuard) {
    let _mongo = needs::<Mongo>();
    let db = unique_name(tag);
    let guard = MongoDbGuard {
        port: MONGO_PORT,
        db: db.clone(),
    };
    let m = MongoTest::connect(MONGO_PORT, &db);
    m.seed_int_id("t", n);
    (MongoTest::url(MONGO_PORT, &db), m, guard)
}

/// Insert `ids` with `v = id`.
fn insert_ids(engine: SqlEngine, table: &str, ids: std::ops::RangeInclusive<i64>) {
    let (id, v) = (engine.col("id"), engine.col("v"));
    let rows: Vec<String> = ids.map(|g| format!("({g}, {g})")).collect();
    // SQL Server takes at most 1000 row values per INSERT.
    for batch in rows.chunks(1000) {
        engine.exec(&format!(
            "INSERT INTO {table} ({id}, {v}) VALUES {}",
            batch.join(", ")
        ));
    }
}

/// Everything an invocation printed, whitespace collapsed.
fn text(out: &std::process::Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    )
    .split_whitespace()
    .collect::<Vec<_>>()
    .join(" ")
}

/// Rows in every parquet part under `out`.
fn parquet_rows(out: &std::path::Path) -> usize {
    read_all_parts(out).iter().map(|b| b.num_rows()).sum()
}

/// Every file under `dir`, recursively.
fn files_below(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    rd.filter_map(Result::ok)
        .flat_map(|e| {
            if e.path().is_dir() {
                files_below(&e.path())
            } else {
                vec![e.path()]
            }
        })
        .collect()
}

/// `url` with its host and port replaced by one nothing listens on.
fn unreachable(url: &str) -> String {
    let (scheme, rest) = url.split_once("://").expect("a URL");
    let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
    let user = authority
        .rsplit_once('@')
        .map_or(String::new(), |(u, _)| format!("{u}@"));
    format!("{scheme}://{user}127.0.0.1:9/{path}")
}

/// `url` with its credentials replaced by ones the server refuses, keeping the source it names.
fn refused_credentials(url: &str) -> String {
    let (scheme, rest) = url.split_once("://").expect("a URL");
    let hosts = rest.rsplit_once('@').map_or(rest, |(_, h)| h);
    format!("{scheme}://nobody_rivet:wrong@{hosts}")
}

/// The MinIO credentials a rig's S3 destination reads.
const MINIO_ENV: &[(&str, &str)] = &[
    ("RIVET_TEST_MINIO_AK", MINIO_ACCESS_KEY),
    ("RIVET_TEST_MINIO_SK", MINIO_SECRET_KEY),
    ("AWS_EC2_METADATA_DISABLED", "true"),
];

/// A bucket the empty-prefix cells create and never write to.
const EMPTY_PREFIX_BUCKET: &str = "oc-emptyprefix";

const RANGE_CHECKPOINT: &[&str] = &[
    "chunk_column: id",
    "chunk_size: 5",
    "chunk_checkpoint: true",
];

/// A range-chunked, checkpointed rig over `table`.
fn range_checkpoint_rig(engine: SqlEngine, table: &str) -> Rig {
    RANGE_CHECKPOINT
        .iter()
        .fold(engine.rig(table).mode("chunked"), |r, l| r.export_line(l))
}

/// A checkpointed export of `ROWS` rows on one engine.
struct Checkpointed {
    rig: Rig,
    url: String,
    /// The `RIVET_TEST_ERROR_AT` value that fails the second part of a run.
    second_part: &'static str,
    /// The collection of a MongoDB rig, whose next run reads only what arrived since.
    collection: Option<MongoTest>,
    _guard: Box<dyn std::any::Any>,
}

impl Checkpointed {
    fn new(kind: SourceType, tag: &str) -> Self {
        match LiveSource::of(kind) {
            LiveSource::Sql(engine) => {
                let (table, guard) = range_table(engine, tag, ROWS);
                Self {
                    rig: range_checkpoint_rig(engine, &table),
                    url: engine.url().to_string(),
                    second_part: "chunk_export:1",
                    collection: None,
                    _guard: Box::new(guard),
                }
            }
            LiveSource::Mongo => {
                let (url, m, guard) = mongo_db(tag, ROWS);
                Self {
                    rig: Rig::mongo_batch("t")
                        .source_url(&url)
                        .mongo("page_size: 5, resume: true")
                        .export_line("parallel: 2"),
                    url,
                    second_part: "keyset_parallel_worker_midrange:0",
                    collection: Some(m),
                    _guard: Box::new(guard),
                }
            }
        }
    }

    /// A run of `args` that has parts to write and fails at the second one.
    fn cut_after_a_part(&self, args: &[&str]) {
        if let Some(m) = &self.collection {
            m.append_int_id("t", ROWS + 1, 20);
        }
        let env = [("RIVET_TEST_ERROR_AT", self.second_part)];
        let cut = self.rig.run_args_env(args, &env);
        assert!(!cut.status.success(), "fixture: the second part fails");
    }
}

// (a) exit 0 over a wrong destination

/// RESULTS 1: a run without the checkpoint beside an unfinished checkpointed run is refused, so no finished run can stand beside a checkpoint a later run would resume.
fn stale_chunk_checkpoint(engine: SqlEngine) {
    let (table, _guard) = range_table(engine, "oc_stale", ROWS);
    let mut rig = range_checkpoint_rig(engine, &table);
    let crash = rig.run_with_env("RIVET_TEST_PANIC_AT", "after_chunk_complete:2");
    assert!(
        !crash.status.success(),
        "fixture: the first run crashes after its third chunk"
    );
    rig.replace_export_line("chunk_checkpoint", "chunk_checkpoint: false");
    let export = table.clone();
    rig.refuses_twice_then(
        &["run"],
        &[],
        Refused::by_code("RIVET_STATE_INTERRUPTED_RUN_OWNER_MISMATCH", 5),
        vec![
            Remedy::new(
                "restore the checkpoint setting",
                Then::DeliversTheSource,
                |r| {
                    r.replace_export_line("chunk_checkpoint", "chunk_checkpoint: true");
                },
            ),
            Remedy::new(
                "abandons it and the next run starts with a full pass",
                Then::DeliversTheSource,
                move |r| {
                    let reset = r.cli(&["state", "reset-chunks", "--export", &export]);
                    assert!(reset.status.success(), "{}", text(&reset));
                },
            ),
        ],
    );
}

/// `rig` whose failing `--validate` or `--reconcile` run may leave `left`: the flag judges an export that wrote every part, so what the export wrote stays.
fn a_judged_run_may_leave(rig: Rig, left: &[Leftover]) -> Rig {
    rig.a_failed_run_may_leave(
        left,
        "`run --validate` and `run --reconcile` judge an export that wrote every part: what it wrote stays",
    )
}

/// [`a_judged_run_may_leave`] for a `run --validate` export, whose parts, manifest and success row stay.
fn delivered_run_may_stay(rig: Rig) -> Rig {
    a_judged_run_may_leave(rig, &[Leftover::DeliveredRun])
}

/// `rig` for a first CDC run that fails after its baseline wrote parts: its anchor, the stream's state row and `left` stay.
fn kept_anchor_may_stay(rig: Rig, left: &[Leftover]) -> Rig {
    let anchor = [Leftover::CdcCheckpoint, Leftover::ChunkCheckpoint];
    rig.a_failed_run_may_leave(
        &[&anchor, left].concat(),
        "a first run whose baseline wrote parts keeps the anchor it created, the stream's own state row, and what the baseline left",
    )
}

/// `rig` for a first CDC run whose baseline refuses the override `columns`: the schema of its first batch stays.
fn with_a_refused_baseline(rig: Rig, columns: &str) -> Rig {
    rig.cdc("initial: snapshot").export_line(columns).a_failed_run_may_leave(
        &[Leftover::ObservedSchema],
        "the baseline leg stores the schema its first batch resolved before the converter refuses the override",
    )
}

/// `rig` whose run that `quality:` fails may leave its parts, the record of them, the checkpoint a paged run resumes from, and `more`.
fn a_graded_run_may_leave(rig: Rig, more: &[Leftover]) -> Rig {
    let written = [
        Leftover::OrphanPart,
        Leftover::FileLog,
        Leftover::ChunkCheckpoint,
    ];
    rig.a_failed_run_may_leave(
        &[&written, more].concat(),
        "the quality gate judges the parts after they are written; a paged run keeps its checkpoint to resume",
    )
}

/// RESULTS 2: `run --validate` over a destination that fails verification exits as `rivet validate` does on that prefix.
fn run_validate_flag(engine: SqlEngine) {
    let (table, _guard) = id_v_table(engine, "oc_validate", ROWS);
    run_validate_flag_on(engine.rig(&table));
}

fn run_validate_flag_on(rig: Rig) {
    let passing = rig.run_args(&["--validate"]);
    assert!(
        passing.status.success() && text(&passing).contains("validated: pass"),
        "fixture: `run --validate` passes while the destination meets the policy\n{}",
        text(&passing)
    );
    let marker = rig.out_dir().join("_SUCCESS");
    assert!(
        marker.exists(),
        "a passing `run --validate` writes _SUCCESS"
    );
    let family = rig.export_name().to_string();
    let mut rig = delivered_run_may_stay(rig);
    let planted = plant_lost_split_part(&rig.out_dir(), &family);
    let said = rig.refuses_twice_then(
        &["run", "--validate"],
        &[],
        Refused::by_code("RIVET_VALIDATE_FAILED", 3),
        Vec::new(),
    );
    assert!(
        said.split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .contains("validated: FAIL"),
        "the summary of a run that failed `--validate` says `validated: FAIL`\n{said}"
    );
    assert!(
        !marker.exists(),
        "a run that failed `--validate` leaves no _SUCCESS, its own or an earlier run's"
    );
    let standalone = rig.cli(&["validate"]);
    assert_eq!(
        standalone.status.code(),
        Some(3),
        "`rivet validate`, which the failure names, gives the same prefix the same exit class\n{}",
        text(&standalone)
    );
    let resumed = rig.run_args(&["--resume"]);
    assert!(
        resumed.status.success(),
        "`--resume` does not take a prefix whose run failed `--validate` as complete\n{}",
        text(&resumed)
    );
    std::fs::remove_file(planted).expect("unplant");
}

const UNREAD_BUCKET: &str = "rivet-qa-unread-manifest";

/// The credentials the object stores of [`each_fronted_store`] take.
const STORE_KEYS: [(&str, &str); 3] = [
    ("RIVET_TEST_MINIO_AK", MINIO_ACCESS_KEY),
    ("RIVET_TEST_MINIO_SK", MINIO_SECRET_KEY),
    ("RIVET_TEST_AZURITE_KEY", AZURITE_KEY),
];

/// Hand `grade` a rig into S3, GCS and Azure each, behind a front that withholds `object`, with the names under its prefix.
fn each_fronted_store(
    table: &str,
    object: &'static str,
    fresh: impl Fn() -> Rig,
    grade: impl Fn(&StoreFront, &Rig, &dyn Fn() -> Vec<String>),
) {
    ensure_minio_bucket(UNREAD_BUCKET);
    ensure_gcs_bucket(UNREAD_BUCKET);
    ensure_azure_container(UNREAD_BUCKET);
    type Dest = fn(Rig, &str, &str) -> Rig;
    type Names = fn(&str, &str) -> Vec<String>;
    let stores: [(&str, Dest, Names); 3] = [
        (
            MINIO_ENDPOINT,
            |r, p, at| r.dest_s3(UNREAD_BUCKET, p, at),
            minio_object_names,
        ),
        (
            FAKE_GCS_ENDPOINT,
            |r, p, at| r.dest_gcs(UNREAD_BUCKET, p, at),
            fake_gcs_names,
        ),
        (
            AZURITE_ENDPOINT,
            |r, p, at| r.dest_azure_at(UNREAD_BUCKET, p, at),
            azure_blob_names,
        ),
    ];
    for (endpoint, dest, names) in stores {
        let front = StoreFront::start(endpoint, object);
        let prefix = unique_name(table);
        let rig = delivered_run_may_stay(dest(fresh(), &prefix, &front.respell(endpoint)));
        grade(&front, &rig, &|| names(UNREAD_BUCKET, &prefix));
    }
}

/// RESULTS 2: `run --validate` into S3, GCS and Azure that take the parts and refuse to read `manifest.json` back is not a pass; once they answer, the same command passes.
fn run_validate_over_an_unread_manifest(table: &str, fresh: impl Fn() -> Rig) {
    each_fronted_store(table, "manifest.json", fresh, |front, rig, names| {
        let marked = || {
            let all = names();
            assert!(all.iter().any(|n| n.ends_with(".parquet")), "{all:?}");
            all.iter().any(|n| n.ends_with("_SUCCESS"))
        };
        let graded = |args: &[&str]| {
            let out = rig.cli_env(args, &STORE_KEYS);
            let said = text(&out);
            (
                out.status.code(),
                said.contains("[RIVET_VALIDATE_UNVERIFIED]"),
                said.split_whitespace()
                    .skip_while(|w| *w != "validated:")
                    .nth(1)
                    .map(str::to_string),
                marked(),
            )
        };
        let verdict = |v: &str| Some(v.to_string());

        assert_eq!(
            graded(&["run", "--validate"]),
            (Some(1), true, verdict("FAIL"), false),
            "(exit, coded, card, _SUCCESS) while the store does not return the manifest: {:?}",
            names()
        );
        assert!(front.refused() > 0, "fixture: the read was refused");
        assert_eq!(
            graded(&["validate"]).0,
            Some(1),
            "`rivet validate` gives the same prefix the same exit"
        );
        front.allow_reads();
        assert_eq!(
            graded(&["run", "--validate"]),
            (Some(0), false, verdict("pass"), true),
            "(exit, coded, card, _SUCCESS) once the store answers: {:?}",
            names()
        );
    });
}

/// RESULTS 2: `rivet validate` of an incremental prefix in S3, GCS and Azure that do not return the manifest copy of an earlier run is not a pass, after a run without rows and after one with `more`; once they answer, it passes. `run --validate` delivers `more` and passes all the while.
fn validate_over_an_unread_run_copy(table: &str, fresh: impl Fn() -> Rig, more: &dyn Fn(i64)) {
    let next = std::cell::Cell::new(ROWS + 1);
    each_fronted_store(table, "manifest-", fresh, |front, rig, names| {
        let run = || {
            let out = rig.cli_env(&["run"], &STORE_KEYS);
            assert!(out.status.success(), "{}", text(&out));
        };
        let validated = |exit: i32, status: &str, coded: bool| {
            let out = rig.cli_env(&["validate"], &STORE_KEYS);
            let said = text(&out);
            assert_eq!(
                (
                    out.status.code(),
                    said.contains(&format!("status: {status}")),
                    said.contains("[RIVET_VALIDATE_UNVERIFIED]"),
                    said.contains("[RIVET_VERIFY_MANIFEST_READ_ERROR]"),
                ),
                (Some(exit), true, coded, coded),
                "(exit, {status}, exit code named, copy named)\n{said}\n{:?}",
                names()
            );
        };
        front.allow_reads();
        run();
        for grows in [false, true] {
            if grows {
                more(next.replace(next.get() + 1));
            }
            run();
            validated(0, "PASSED", false);
            front.withhold_reads();
            validated(1, "FAILED", true);
            assert!(front.refused() > 0, "fixture: the read was refused");
            more(next.replace(next.get() + 1));
            let out = rig.cli_env(&["run", "--validate"], &STORE_KEYS);
            let said = text(&out);
            assert!(
                out.status.success()
                    && said.contains("validated: pass")
                    && names().iter().any(|n| n.ends_with("_SUCCESS")),
                "`run --validate` grades its own rows\n{said}\n{:?}",
                names()
            );
            front.allow_reads();
            validated(0, "PASSED", false);
        }
    });
}

/// The refusal of a validation that `verify: content` can never pass.
const UNMEETABLE: Refused<'static> = Refused::by_code("RIVET_CONFIG_VERIFY_CONTENT_UNAVAILABLE", 1);

/// The remedy of that refusal which edits the export.
fn verify_size<'a>() -> Remedy<'a> {
    Remedy::new(
        "set `verify: size` on the export",
        Then::DeliversTheSource,
        |r| {
            r.replace_export_line("verify:", "verify: size");
        },
    )
}

/// `verify: content` on a destination that lists no part MD5: `check` warns, `rivet validate` and `run --validate` / `--reconcile` are refused before anything runs, the plain run is unchanged and both remedies deliver.
fn unmeetable_content_verify(rig: Rig, kind: &str, envs: &[(&str, &str)], grow: &dyn Fn()) {
    let mut rig = rig.export_line("verify: content");
    let name = rig.export_name().to_string();
    let plain = rig.run_with_envs(envs);
    assert!(
        plain.status.success(),
        "a run without `--validate` is unchanged\n{}",
        text(&plain)
    );
    grow();
    let checked = rig.cli_env(&["check"], envs);
    let said = text(&checked);
    let warning = format!(
        "export '{name}': `verify: content` can never be met on a `{kind}` destination, so `rivet run --validate` / `--reconcile` and `rivet validate` refuse it (RIVET_CONFIG_VERIFY_CONTENT_UNAVAILABLE); set `verify: size` to validate it"
    );
    assert!(
        checked.status.success()
            && said.contains(&warning)
            && !said.contains("--validate # export"),
        "`check` warns and does not suggest the refused command\n{said}"
    );
    let refused = rig.cli_env(&["validate"], envs);
    assert_refused(&refused, UNMEETABLE);
    assert!(
        text(&refused).contains("pass `--depth light`"),
        "{}",
        text(&refused)
    );
    let light = rig.cli_env(&["validate", "--depth", "light"], envs);
    assert!(light.status.success(), "{}", text(&light));
    assert_refused(&rig.cli_env(&["run", "--reconcile"], envs), UNMEETABLE);
    let without = Remedy::new(
        "run without `--validate` / `--reconcile`",
        Then::DeliversTheSource,
        |_| {},
    )
    .rerun_as(&["run"]);
    let mut remedies = vec![verify_size()];
    if kind == "local" {
        remedies.push(without);
    }
    rig.refuses_twice_then(&["run", "--validate"], envs, UNMEETABLE, remedies);
}

/// [`unmeetable_content_verify`] over an incremental export of `engine` on a local destination.
fn unmeetable_content_verify_sql(engine: SqlEngine) {
    let (table, _guard) = id_v_table(engine, "oc_unmeet", ROWS);
    let rig = engine
        .rig(&table)
        .mode("incremental")
        .export_line("cursor_column: id");
    unmeetable_content_verify(rig, "local", &[], &|| insert_ids(engine, &table, 41..=45));
}

/// `run --validate` of a stream whose first snapshot could never pass `verify: content` is refused before the stream anchors, and delivers once the policy is met.
fn unmeetable_content_verify_baseline(mut s: CdcScenario) {
    s.insert(1);
    s.settle();
    s.rig
        .refuses_twice_then(&["run", "--validate"], &[], UNMEETABLE, vec![verify_size()]);
}

/// The first-snapshot stream shape of [`unmeetable_content_verify_baseline`].
fn unmeetable_baseline(r: Rig, _table: &str) -> Rig {
    r.cdc("initial: snapshot").export_line("verify: content")
}

/// A first snapshot that fails `--validate` is not recorded as done: with its parts lost, the next run takes the table again.
pub(crate) fn failed_validate_first_snapshot_is_taken_again(
    rig: Rig,
    key: &str,
    exec: &mut dyn FnMut(Churn),
) {
    exec(Churn::Insert(1));
    exec(Churn::Insert(3));
    let rig = kept_anchor_may_stay(
        delivered_run_may_stay(rig.cdc_line("initial: snapshot")),
        &[],
    );
    let out = rig.out_dir();
    let snap = out.join("snapshot");
    let failed = lose_the_failed_validate_snapshot(&rig, &snap);
    exec(Churn::Delete(1));
    exec(Churn::Insert(5));
    rig.run_ok();
    exec(Churn::Insert(7));
    rig.run_ok();
    let mut got = delivered_keys(&out, key);
    got.dedup();
    assert_eq!(
        got,
        ["1", "3", "5", "7"],
        "every row and the delete made after the failed snapshot reach the destination\n{failed}"
    );
    assert!(
        snap.join("_SUCCESS").exists(),
        "the run that took the snapshot again marks it"
    );
}

/// As [`failed_validate_first_snapshot_is_taken_again`], for a table added to a stream that already exists.
pub(crate) fn failed_validate_added_table_snapshot_is_taken_again(
    rig: Rig,
    [ta, tc, tb]: [&str; 3],
    key: &str,
    exec: &mut dyn FnMut(&str, Churn),
) {
    for t in [ta, tc, tb] {
        exec(t, Churn::Insert(1));
        exec(t, Churn::Insert(3));
    }
    let rig = rig.tables(&[ta, tc]).cdc_line("initial: snapshot");
    rig.run_ok();
    let rig = delivered_run_may_stay(rig.tables(&[ta, tc, tb])).a_failed_run_may_leave(
        &[Leftover::ResumePoint],
        "the stream's state row records the new table list before its baseline runs",
    );
    let out = rig.out_dir().join(tb);
    let snap = out.join("snapshot");
    exec(ta, Churn::Insert(5));
    let failed = lose_the_failed_validate_snapshot(&rig, &snap);
    rig.run_ok();
    let mut streamed = delivered_keys(&rig.out_dir().join(ta), key);
    streamed.dedup();
    assert_eq!(
        streamed,
        ["1", "3", "5"],
        "the change the stream had pending when the baseline failed reaches the destination\n{failed}"
    );
    let mut got = delivered_keys(&out, key);
    got.dedup();
    assert_eq!(
        got,
        ["1", "3"],
        "the added table's rows reach the destination after its failed snapshot\n{failed}"
    );
    assert!(
        snap.join("_SUCCESS").exists(),
        "the run that took the snapshot again marks it"
    );
}

/// Run `--validate` into a verification failure and remove the parts its snapshot wrote.
fn lose_the_failed_validate_snapshot(rig: &Rig, snap: &std::path::Path) -> String {
    let planted = plant_lost_split_part(snap, rig.export_name());
    let failed = rig.run_args(&["--validate"]);
    assert_eq!(
        failed.status.code(),
        Some(3),
        "fixture: the snapshot leg fails `--validate`\n{}",
        text(&failed)
    );
    let lost = parts_below(snap);
    assert!(
        !lost.is_empty(),
        "fixture: the failed snapshot wrote a part"
    );
    for part in &lost {
        std::fs::remove_file(part).expect("lose a part of the failed snapshot");
    }
    std::fs::remove_file(planted).expect("unplant");
    text(&failed)
}

/// Sorted values of column `key` in every part anywhere under `out`, as text; a baseline part has no `__op`.
fn delivered_keys(out: &std::path::Path, key: &str) -> Vec<String> {
    use arrow::array::{Array, StringArray};
    let mut keys = Vec::new();
    let dirs: std::collections::BTreeSet<_> = parts_below(out)
        .iter()
        .filter_map(|p| p.parent().map(std::path::Path::to_path_buf))
        .collect();
    for b in dirs.iter().flat_map(|d| read_all_parts(d)) {
        let Some(col) = b.column_by_name(key) else {
            assert_eq!(key, "__op", "every part holds the key column");
            continue;
        };
        let col = arrow::compute::cast(col, &arrow::datatypes::DataType::Utf8).expect("text");
        let col = col.as_any().downcast_ref::<StringArray>().expect("Utf8");
        keys.extend((0..col.len()).map(|i| col.value(i).to_string()));
    }
    keys.sort_unstable();
    keys
}

/// Every parquet part under `out`.
fn parts_below(out: &std::path::Path) -> Vec<std::path::PathBuf> {
    files_below(out)
        .into_iter()
        .filter(|p| p.extension().is_some_and(|e| e == "parquet"))
        .collect()
}

/// A run that fails `--validate` leaves stored progress where it was: with that run's parts lost, the next run delivers its rows again.
fn failed_validate_holds_progress(
    rig: Rig,
    key: &str,
    source: &dyn Fn() -> Vec<String>,
    grow: &dyn Fn(std::ops::RangeInclusive<i64>),
) {
    let sorted = || {
        let mut keys = source();
        keys.sort_unstable();
        keys
    };
    rig.run_ok();
    grow(41..=45);
    let passed = rig.run_args(&["--validate"]);
    assert!(
        passed.status.success() && text(&passed).contains("validated: pass"),
        "fixture: a passing `--validate` run\n{}",
        text(&passed)
    );
    let out = rig.out_dir();
    let family = rig.export_name().to_string();
    let rig = delivered_run_may_stay(rig);
    rig.run_ok();
    assert_eq!(
        delivered_keys(&out, key),
        sorted(),
        "a passing `--validate` run advances stored progress: nothing is delivered twice"
    );
    grow(46..=50);
    let kept = parts_below(&out);
    let planted = plant_lost_split_part(&out, &family);
    let failed = rig.run_args(&["--validate"]);
    assert_eq!(
        failed.status.code(),
        Some(3),
        "fixture: the run fails `--validate`\n{}",
        text(&failed)
    );
    let lost: Vec<_> = parts_below(&out)
        .into_iter()
        .filter(|p| !kept.contains(p))
        .collect();
    assert!(!lost.is_empty(), "fixture: the failed run wrote a part");
    std::fs::remove_file(planted).expect("unplant");
    for part in &lost {
        std::fs::remove_file(part).expect("lose a part of the failed run");
    }
    rig.run_ok();
    assert_eq!(
        delivered_keys(&out, key),
        sorted(),
        "the next run delivers the rows of the run that failed `--validate`\n{}",
        text(&failed)
    );
    assert!(
        text(&failed).contains(HELD_CURSOR),
        "the failed run says its cursor was held\n{}",
        text(&failed)
    );
}

/// What a run that holds its cursor logs.
const HELD_CURSOR: &str = "incremental cursor NOT advanced — the run failed, has no manifest or did not pass `--validate`, so the next run re-exports this window rather than skip past it";

const KEYSET_INCREMENTAL: &[&str] = &[
    "chunk_by_key: id",
    "chunk_size: 7",
    "chunk_checkpoint: true",
    "keyset_incremental: true",
];

/// [`failed_validate_holds_progress`] on a SQL engine, `mode` shaped by `lines`.
fn sql_failed_validate_holds_progress(engine: SqlEngine, mode: &str, lines: &[&str]) {
    let (table, _guard) = id_v_table(engine, "oc_vprogress", ROWS);
    let rig = lines
        .iter()
        .fold(engine.rig(&table).mode(mode), |r, l| r.export_line(l));
    failed_validate_holds_progress(
        rig,
        "id",
        &|| {
            engine
                .id_v_pairs(&table)
                .into_iter()
                .map(|(id, _)| id.to_string())
                .collect()
        },
        &|ids| insert_ids(engine, &table, ids),
    );
}

/// `mode: incremental` under [`failed_validate_holds_progress`].
fn incremental_failed_validate(engine: SqlEngine) {
    sql_failed_validate_holds_progress(engine, "incremental", &["cursor_column: id"]);
}

/// Sequential `keyset_incremental` under [`failed_validate_holds_progress`].
fn keyset_failed_validate(engine: SqlEngine) {
    sql_failed_validate_holds_progress(engine, "chunked", KEYSET_INCREMENTAL);
}

/// Parallel `keyset_incremental` under [`failed_validate_holds_progress`].
fn parallel_keyset_failed_validate(engine: SqlEngine) {
    let parallel = [KEYSET_INCREMENTAL, &["parallel: 4"]].concat();
    sql_failed_validate_holds_progress(engine, "chunked", &parallel);
}

/// A `--validate` that could not verify (an unlistable directory under the prefix, exit 1) holds the cursor too.
fn unverified_validate_holds_progress(engine: SqlEngine) {
    use std::os::unix::fs::PermissionsExt;
    let (table, _guard) = id_v_table(engine, "oc_vunverified", ROWS);
    let rig = engine
        .rig(&table)
        .mode("incremental")
        .export_line("cursor_column: id");
    let rig = delivered_run_may_stay(rig);
    rig.run_ok();
    insert_ids(engine, &table, 41..=45);
    let out = rig.out_dir();
    let kept = parts_below(&out);
    let sealed = out.join("sealed");
    std::fs::create_dir(&sealed).expect("a directory under the prefix");
    let mode = |m| std::fs::set_permissions(&sealed, std::fs::Permissions::from_mode(m));
    mode(0o000).expect("seal it");
    let failed = rig.run_args(&["--validate"]);
    mode(0o755).expect("unseal it");
    std::fs::remove_dir(&sealed).expect("drop it");
    let said = text(&failed);
    assert!(
        failed.status.code() == Some(1) && said.contains("RIVET_VALIDATE_UNVERIFIED"),
        "fixture: the verdict is `could not verify`\n{said}"
    );
    for part in parts_below(&out).iter().filter(|p| !kept.contains(p)) {
        std::fs::remove_file(part).expect("lose a part of the failed run");
    }
    rig.run_ok();
    assert_eq!(
        delivered_keys(&out, "id").len(),
        45,
        "the next run delivers the rows of the run that could not be verified\n{said}"
    );
    assert!(
        said.contains(HELD_CURSOR),
        "the failed run says its cursor was held\n{said}"
    );
}

/// A strategy that keeps no cursor between runs: after a failed `--validate` the next run delivers the whole table, as before.
fn failed_validate_rereads_the_whole_table(engine: SqlEngine, mode: &str, lines: &[&str]) {
    let (table, _guard) = range_table(engine, "oc_vwhole", ROWS);
    let rig = lines
        .iter()
        .fold(engine.rig(&table).mode(mode), |r, l| r.export_line(l));
    rig.run_ok();
    insert_ids(engine, &table, 41..=45);
    let family = rig.export_name().to_string();
    let rig = delivered_run_may_stay(rig);
    let out = rig.out_dir();
    let kept = parts_below(&out);
    let planted = plant_lost_split_part(&out, &family);
    let failed = rig.run_args(&["--validate"]);
    assert_eq!(
        failed.status.code(),
        Some(3),
        "fixture: the run fails `--validate`\n{}",
        text(&failed)
    );
    std::fs::remove_file(planted).expect("unplant");
    for part in parts_below(&out).iter().filter(|p| !kept.contains(p)) {
        std::fs::remove_file(part).expect("lose a part of the failed run");
    }
    let before = delivered_keys(&out, "id").len();
    rig.run_ok();
    assert_eq!(
        delivered_keys(&out, "id").len() - before,
        45,
        "{mode} {lines:?}: the next run reads every row again"
    );
}

/// The environment that keeps a cell's state in SQLite beside the config, whichever backend the gate grades.
const SQLITE_STATE: &[(&str, &str)] = &[("RIVET_STATE_URL", "")];

/// Run `rig` once on the SQLite state; panic unless it succeeds.
fn first_run_on_sqlite(rig: &Rig) {
    let out = rig.run_with_envs(SQLITE_STATE);
    assert!(
        out.status.success(),
        "fixture: the first run succeeds\n{}",
        text(&out)
    );
}

/// An incremental export of ids `1..=10` that has run once on the SQLite state, then three more source rows.
fn incremental_with_a_pending_delta(engine: SqlEngine, tag: &str) -> (Rig, Box<dyn std::any::Any>) {
    let (table, guard) = id_v_table(engine, tag, 10);
    let rig = engine
        .rig(&table)
        .mode("incremental")
        .export_line("cursor_column: id");
    first_run_on_sqlite(&rig);
    insert_ids(engine, &table, 11..=13);
    (rig, guard)
}

/// Issue 1350: over the prefix `rig` delivered to, the next run reads past its cursor and is not told to clear the rows it will not read again.
fn cursor_run_keeps_its_prefix(rig: &Rig, add: &dyn Fn()) {
    for pass in 0..2 {
        add();
        let said = rig.run_ok_capture();
        assert!(
            !said.contains("clear the prefix"),
            "pass {pass}: the prefix holds rows this export never reads again\n{said}"
        );
    }
}

/// [`cursor_run_keeps_its_prefix`] for `mode: incremental` and `keyset_incremental` of `engine`.
fn sql_cursor_run_keeps_its_prefix(engine: SqlEngine) {
    for (mode, lines) in [
        ("incremental", &["cursor_column: id"][..]),
        ("chunked", KEYSET_INCREMENTAL),
    ] {
        let (table, _guard) = id_v_table(engine, "oc_keepprefix", ROWS);
        let rig = lines
            .iter()
            .fold(engine.rig(&table).mode(mode), |r, l| r.export_line(l));
        rig.run_ok();
        let next = std::cell::Cell::new(ROWS + 1);
        cursor_run_keeps_its_prefix(&rig, &|| {
            let id = next.replace(next.get() + 1);
            insert_ids(engine, &table, id..=id);
        });
    }
}

/// [`cursor_run_keeps_its_prefix`] for a MongoDB `resume: true` export.
fn mongo_cursor_run_keeps_its_prefix() {
    let (url, m, _guard) = mongo_db("oc_keepprefix", ROWS);
    let rig = Rig::mongo_batch("t")
        .source_url(&url)
        .mongo("page_size: 40, resume: true");
    rig.run_ok();
    let next = std::cell::Cell::new(ROWS + 1);
    cursor_run_keeps_its_prefix(&rig, &|| {
        let id = next.replace(next.get() + 1);
        m.append_int_id("t", id, 1);
    });
}

/// `check` and `run` of `rig` each say once that a row which appears late under a lower `key` is skipped, or never when `warned` is false.
fn late_rows_are_warned_of(rig: &Rig, key: &str, warned: bool) {
    let text = format!("with a lower `{key}` is never exported");
    let check = rig.cli(&["check"]);
    let check = String::from_utf8_lossy(&check.stderr).into_owned();
    for said in [check, rig.run_ok_capture()] {
        assert_eq!(said.matches(&text).count(), usize::from(warned), "{said}");
    }
}

/// [`late_rows_are_warned_of`] for the two ways `engine` continues past a stored id, and for a whole re-read.
fn sql_late_rows_are_warned_of(engine: SqlEngine) {
    for (mode, lines, warned) in [
        ("incremental", &["cursor_column: id"][..], true),
        ("chunked", KEYSET_INCREMENTAL, true),
        ("full", &[][..], false),
    ] {
        let (table, _guard) = id_v_table(engine, "oc_late", ROWS);
        let rig = lines
            .iter()
            .fold(engine.rig(&table).mode(mode), |r, l| r.export_line(l));
        late_rows_are_warned_of(&rig, "id", warned);
    }
}

/// [`late_rows_are_warned_of`] for a MongoDB export with and without `resume`.
fn mongo_late_rows_are_warned_of() {
    let (url, _m, _guard) = mongo_db("oc_late", ROWS);
    for (opts, warned) in [
        ("page_size: 40, resume: true", true),
        ("page_size: 40", false),
    ] {
        let rig = Rig::mongo_batch("t").source_url(&url).mongo(opts);
        late_rows_are_warned_of(&rig, "_id", warned);
    }
}

/// RESULTS 3: a run over a state it cannot write is refused before it exports, and runs once the state is writable.
fn read_only_state(engine: SqlEngine) {
    let (rig, _guard) = incremental_with_a_pending_delta(engine, "oc_rostate");
    read_only_state_on(rig);
}

/// RESULTS 3 on MongoDB: a `full` export that has run once, over a state it can no longer write.
fn mongo_read_only_state() {
    let (url, _m, _guard) = mongo_db("oc_rostate", ROWS);
    let rig = Rig::mongo_batch("t").source_url(&url);
    first_run_on_sqlite(&rig);
    read_only_state_on(rig);
}

/// `rig` has run once on the SQLite state: for each read-only shape, lock it, refuse twice, unlock, deliver.
fn read_only_state_on(mut rig: Rig) {
    for shape in [Local::State, Local::StateDirectory] {
        let locked = rig.read_only(shape);
        let refused = Refused::by_code("RIVET_STATE_NOT_WRITABLE", 1);
        rig.refused_before_the_run(true, SQLITE_STATE, refused);
        let said = rig.refuses_twice_then(
            &["run"],
            SQLITE_STATE,
            refused,
            vec![Remedy::new(
                "Make the state database writable and run again.",
                Then::DeliversTheSource,
                move |_| drop(locked),
            )],
        );
        assert!(
            !said.contains("Another rivet process"),
            "{shape:?}: a read-only state is not another process's lock\n{said}"
        );
    }
}

/// An upgrade that a reader of a state outside WAL keeps from being stored is refused by code before a run exports or a `finish-run` claims its stamp, and runs once the reader is gone.
#[test]
#[ignore = "live: requires RIVET_MIGRATION_CARRIER_BIN"]
fn an_upgrade_beside_a_reader_of_a_state_outside_wal_is_refused_and_runs_after_it() {
    let _pg = needs::<Postgres>();
    let (table, _guard) = id_v_table(SqlEngine::Pg, "oc_upreader", 10);
    let mut rig = SqlEngine::Pg
        .rig(&table)
        .mode("incremental")
        .export_line("cursor_column: id");
    let Some(old) = rig.as_migration_carrier() else {
        return;
    };
    first_run_on_sqlite(&old);
    insert_ids(SqlEngine::Pg, &table, 11..=13);
    let reader = rusqlite::Connection::open(rig.config_path().with_file_name(".rivet_state.db"))
        .expect("the state the older release wrote");
    reader
        .execute_batch("PRAGMA journal_mode=DELETE; BEGIN;")
        .expect("leave WAL");
    let run_id: String = reader
        .query_row("SELECT run_id FROM run_status", [], |r| r.get(0))
        .expect("the older release's run, read in a transaction left open");
    let locked = Refused::by_code("RIVET_STATE_MIGRATION_LOCKED", 2);
    let out = rig.cli_env(&["state", "finish-run", "--run-id", &run_id], SQLITE_STATE);
    assert_refused(&out, locked);
    rig.refuses_twice_then(
        &["run"],
        SQLITE_STATE,
        locked,
        vec![Remedy::new(
            "Close that program or wait for it to finish, then run again.",
            Then::DeliversTheSource,
            move |_| drop(reader),
        )],
    );
}

/// HDW-1: a CDC run whose ledger row cannot be written is refused by code before it reads its stream, and the run that follows the remedy delivers every change.
fn cdc_run_over_a_state_that_refuses_its_ledger_row(mut s: CdcScenario) {
    s.rig.run_ok();
    for id in 1..=3 {
        s.insert(id);
    }
    s.settle();
    let state = rusqlite::Connection::open(s.rig.config_path().with_file_name(".rivet_state.db"))
        .expect("the SQLite state beside the config");
    state
        .execute_batch(
            "CREATE TRIGGER oc_no_run_status BEFORE INSERT ON run_status \
             BEGIN SELECT RAISE(ABORT, 'run_status is frozen'); END;",
        )
        .expect("freeze run_status");
    let before = files_under(&s.rig.out_dir());
    let out = s.rig.run_with_envs(SQLITE_STATE);
    assert_refused(&out, Refused::by_code("RIVET_STATE_NOT_WRITABLE", 1));
    assert!(
        text(&out).contains("run_status is frozen"),
        "the refusal names its cause\n{}",
        text(&out)
    );
    assert_eq!(
        files_under(&s.rig.out_dir()),
        before,
        "a refused run writes nothing"
    );
    state
        .execute_batch("DROP TRIGGER oc_no_run_status")
        .expect("unfreeze run_status");
    s.rig.run_ok();
    assert!(
        files_under(&s.rig.out_dir()).len() > before.len(),
        "the run after the remedy delivers the changes the refused run left in the stream"
    );
}

/// Sorted names of every file under `dir`.
fn files_under(dir: &std::path::Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

/// Sorted `id` values of every part under `out`, whatever the column's integer width (Oracle delivers NUMBER(19) as a decimal).
fn delivered_ids(out: &std::path::Path) -> Vec<i64> {
    use arrow::array::{Array, Int64Array};
    let mut ids = Vec::new();
    for b in read_all_parts(out) {
        let col = b.column_by_name("id").expect("an id column");
        let col =
            arrow::compute::cast(col, &arrow::datatypes::DataType::Int64).expect("an integer id");
        let col = col.as_any().downcast_ref::<Int64Array>().expect("Int64");
        ids.extend((0..col.len()).map(|i| col.value(i)));
    }
    ids.sort_unstable();
    ids
}

/// `rig` over a state that refuses a write after the manifest: the failed run keeps what it delivered.
fn fails_after_its_manifest(rig: Rig) -> Rig {
    rig.a_failed_run_may_leave(
        &[Leftover::DeliveredRun],
        "the state write fails after the rows and the manifest are durable: the exit is a verdict on a delivered run",
    )
}

/// RESULTS 3 (the write after the manifest): a run whose cursor write fails delivers its rows and does not exit 0.
fn cursor_write_fails(engine: SqlEngine) {
    let (rig, _guard) = incremental_with_a_pending_delta(engine, "oc_nocursor");
    let rig = fails_after_its_manifest(rig);
    let state = rusqlite::Connection::open(rig.config_path().with_file_name(".rivet_state.db"))
        .expect("the SQLite state beside the config");
    let cursor = |state: &rusqlite::Connection| -> String {
        state
            .query_row("SELECT last_cursor_value FROM export_state", [], |r| {
                r.get(0)
            })
            .expect("one export_state row")
    };
    assert_eq!(
        cursor(&state),
        "10",
        "fixture: the first run stored its cursor"
    );
    state
        .execute_batch(
            "CREATE TRIGGER oc_frozen_u BEFORE UPDATE ON export_state \
             BEGIN SELECT RAISE(ABORT, 'export_state is frozen'); END; \
             CREATE TRIGGER oc_frozen_i BEFORE INSERT ON export_state \
             BEGIN SELECT RAISE(ABORT, 'export_state is frozen'); END;",
        )
        .expect("freeze export_state");
    let out = rig.run_with_envs(SQLITE_STATE);
    assert_refused(&out, Refused::by_code("RIVET_STATE_CURSOR_NOT_STORED", 1));
    assert!(
        text(&out).contains("export_state is frozen"),
        "the failure names its cause\n{}",
        text(&out)
    );
    assert_eq!(
        cursor(&state),
        "10",
        "the cursor stays where the last stored run left it"
    );
    assert_eq!(
        delivered_ids(&rig.out_dir()),
        (1..=13).collect::<Vec<i64>>(),
        "the run that could not store its cursor delivered its rows once"
    );
}

/// A keyset run whose resume point the state does not clear delivers its rows and exits 1; once the state takes writes again, the next run is a run of its own over the new rows.
fn anchor_not_released(engine: SqlEngine) {
    let (table, _guard) = id_v_table(engine, "oc_anchor", ROWS);
    let rig = KEYSET_INCREMENTAL
        .iter()
        .fold(engine.rig(&table).mode("chunked"), |r, l| r.export_line(l));
    let rig = fails_after_its_manifest(rig);
    first_run_on_sqlite(&rig);
    let state = StateDb::for_run(&rig.config_path(), SQLITE_STATE);
    state.keep_resume_points();
    insert_ids(engine, &table, ROWS + 1..=ROWS + 3);
    let out = rig.run_with_envs(SQLITE_STATE);
    assert_refused(&out, Refused::by_code("RIVET_STATE_BACKEND_FAILED", 1));
    let said = text(&out);
    for part in [
        "injected export_state update failure",
        "clear its resume point",
        "repair the state database and run again",
    ] {
        assert!(said.contains(part), "the refusal names {part}\n{said}");
    }
    let run_id = || {
        let manifest = std::fs::read(rig.out_dir().join("manifest.json")).expect("a manifest");
        let manifest: serde_json::Value = serde_json::from_slice(&manifest).expect("JSON");
        manifest["run_id"].as_str().expect("a run id").to_owned()
    };
    let kept = run_id();
    state.release_resume_points();
    insert_ids(engine, &table, ROWS + 4..=ROWS + 5);
    first_run_on_sqlite(&rig);
    assert_ne!(run_id(), kept, "the next run is a run of its own");
    assert_eq!(manifest_rows(&rig.out_dir()), 2);
}

/// 2026-10-14 sweep P6: a `cursor_column` spelled in another case than the column is refused by code, and the spelling the refusal names delivers.
fn cursor_column_in_another_case(engine: SqlEngine) {
    let (table, _guard) = id_v_table(engine, "oc_cursorcase", ROWS);
    let mut rig = engine
        .rig(&table)
        .mode("incremental")
        .export_line("cursor_column: V");
    rig.refuses_twice_then(
        &["run"],
        &[],
        Refused::by_code("RIVET_CONFIG_CURSOR_COLUMN_CASE", 1),
        vec![Remedy::new(
            "Set `cursor_column: v`.",
            Then::DeliversTheSource,
            |r| {
                r.replace_export_line("cursor_column", "cursor_column: v");
            },
        )],
    );
}

/// A source table dropped after a green run: the export stops as `RIVET_SOURCE_TABLE_NOT_FOUND` (exit 1)
/// on that run and the next, naming its `table:` and the remedy, while the sibling export of the same
/// config keeps delivering.
fn dropped_source_table(engine: SqlEngine) {
    let (table, _guard) = id_v_table(engine, "oc_dropped", ROWS);
    let (sibling, _sibling_guard) = id_v_table(engine, "oc_sibling", ROWS);
    dropped_source_is_refused(
        engine.rig(&table),
        &sibling,
        [
            &format!("(`table: {table}`)"),
            "remove the export from `exports:`",
        ],
        "RIVET_SOURCE_TABLE_NOT_FOUND",
        || engine.exec(&format!("DROP TABLE {table}")),
    );
}

/// The run of `rig` is refused by `code`, naming the source `named` and `remedy`, on every cycle after `drop` took its source away, while the export of `sibling` beside it delivers.
fn dropped_source_is_refused(
    rig: Rig,
    sibling: &str,
    [named, remedy]: [&str; 2],
    code: &'static str,
    drop: impl FnOnce(),
) {
    let rig = rig.also_batch_export("sibling", sibling, "full");
    rig.run_ok();
    drop();
    for cycle in 1..=2 {
        let out = rig.run();
        assert_refused(&out, Refused::by_code(code, 1));
        let said = text(&out);
        assert!(
            said.contains(named) && said.contains(remedy),
            "cycle {cycle}: the refusal names the export's source and the remedy\n{said}"
        );
        assert!(
            said.contains("1 success · 1 failed"),
            "cycle {cycle}: the sibling export of the same run still delivers\n{said}"
        );
        assert_eq!(
            parquet_rows(&rig.out_dir_for("sibling")),
            usize::try_from(ROWS).unwrap() * (cycle + 1),
            "cycle {cycle}: every run so far delivered the sibling"
        );
    }
}

/// RESULTS 4: a second `full` run beside a live one is refused, or the prefix still holds each key once.
fn concurrent_full_runs(engine: SqlEngine) {
    let (table, _guard) = id_v_table(engine, "oc_twofull", 200);
    concurrent_full_runs_on(engine.rig(&table));
}

fn concurrent_full_runs_on(rig: Rig) {
    two_full_runs(rig.slowed(200), 200, 1500);
}

/// Start `rig`, start it again `after_ms` later while the first is alive: both exiting 0 must not leave more than `N` rows, and at least one delivers. Each run is reaped, and so graded, as it ends: a refused run is graded while the other is still alive, so the other one's writes are not taken for its own. Which of the two is refused is not fixed: a first run that is still creating its state database takes the lease no earlier than the second.
#[allow(non_snake_case)]
fn two_full_runs(rig: Rig, N: i64, after_ms: u64) {
    let mut first = rig.spawn_args_env(&[], &[]);
    std::thread::sleep(std::time::Duration::from_millis(after_ms));
    assert!(
        first.try_wait().unwrap().is_none(),
        "fixture: the first run is alive when the second starts"
    );
    let mut second = rig.spawn_args_env(&[], &[]);
    let (mut a, mut b) = (None, None);
    while a.is_none() || b.is_none() {
        if a.is_none() {
            a = first.try_wait().unwrap();
        }
        if b.is_none() {
            b = second.try_wait().unwrap();
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    let (first, second) = (a.unwrap(), b.unwrap());
    let rows = parquet_rows(&rig.out_dir());
    assert!(
        first.success() || second.success(),
        "neither of two concurrent full runs delivered: {first:?}, {second:?}"
    );
    assert!(
        !(first.success() && second.success()) || i64::try_from(rows).unwrap() == N,
        "two concurrent full runs both exited 0 and the prefix holds {rows} rows for {N} keys"
    );
}

/// 2026-10-14 sweep P6: a run into a bucket that does not exist is refused RIVET_DEST_CONTAINER_NOT_FOUND, naming the bucket.
fn run_into_a_missing_bucket(rig: &Rig, bucket: &str, batch: bool, envs: &[(&str, &str)]) {
    let absent = Refused::by_code("RIVET_DEST_CONTAINER_NOT_FOUND", 1);
    rig.refused_before_the_run(batch, envs, absent);
    let out = rig.cli_env(&["run"], envs);
    assert_refused(&out, absent);
    assert!(
        text(&out).contains(bucket),
        "the refusal names the missing bucket `{bucket}`\n{}",
        text(&out)
    );
}

/// RESULTS 5: `validate` on a bucket that does not exist cannot verify (exit 1) and names the missing bucket.
fn validate_on_a_missing_bucket(rig: Rig, envs: &[(&str, &str)]) {
    let out = rig.cli_env(&["validate"], envs);
    let said = text(&out);
    assert!(
        !out.status.success(),
        "`validate` on a bucket that does not exist exited 0{}\n{said}",
        if said.contains("legacy_run") {
            " with `status: legacy_run`"
        } else {
            ""
        },
    );
    assert_eq!(
        out.status.code(),
        Some(1),
        "could-not-verify is exit 1\n{said}"
    );
    assert!(
        said.contains("[RIVET_VERIFY_MANIFEST_READ_ERROR]")
            && said.contains("the bucket or container does not exist")
            && !said.contains("legacy_run"),
        "the verdict names the missing bucket under its verify code\n{said}"
    );
}

/// The neighbour of [`validate_on_a_missing_bucket`]: an empty prefix of a bucket that exists is still a legacy prefix, exit 0.
fn validate_on_an_empty_prefix(rig: Rig, envs: &[(&str, &str)]) {
    let out = rig.cli_env(&["validate"], envs);
    let said = text(&out);
    assert!(
        out.status.success() && said.contains("legacy_run"),
        "`validate` on an empty prefix of an existing bucket is `legacy_run`, exit 0\n{said}"
    );
}

/// A delivered run whose prefix is then removed: `validate` stops as data integrity by code, naming the export, not `legacy_run`.
fn validate_on_a_recorded_delivery_that_is_gone(
    rig: Rig,
    envs: &[(&str, &str)],
    remove_prefix: impl FnOnce(),
) {
    let run = rig.run_args_env(&[], envs);
    assert!(
        run.status.success(),
        "the delivering run failed\n{}",
        text(&run)
    );
    remove_prefix();
    let out = rig.cli_env(&["validate"], envs);
    let said = text(&out);
    assert_eq!(out.status.code(), Some(3), "{said}");
    assert!(
        said.contains("[RIVET_VERIFY_DELIVERY_ABSENT]")
            && said.contains("or: run `rivet run -c ")
            && !said.contains("legacy_run"),
        "the verdict names the gone delivery under its verify code and the remedy\n{said}"
    );
}

// (b) a failure before the first write

/// A bucket the before-the-first-write store cells export into, one prefix per cell.
const NOCONN_BUCKET: &str = "oc-noconn";

/// Where a cell's export lands, read through the store's own API.
enum Store {
    Local(std::path::PathBuf),
    S3(String),
    Gcs(String),
    Azure(String),
}

impl Store {
    /// Every file at the destination by its path below the prefix, read fresh.
    fn files(&self) -> std::collections::BTreeMap<String, Vec<u8>> {
        let hold = tempfile::tempdir().expect("a directory to read the destination into");
        let root = match self {
            Store::Local(dir) => dir.clone(),
            Store::S3(prefix) => {
                minio_pull_prefix(NOCONN_BUCKET, prefix, hold.path());
                hold.path().to_path_buf()
            }
            Store::Gcs(prefix) => {
                gcs_pull_prefix(FAKE_GCS_ENDPOINT, NOCONN_BUCKET, prefix, None, hold.path());
                hold.path().to_path_buf()
            }
            Store::Azure(prefix) => {
                azure_pull_prefix(AZURITE_ENDPOINT, NOCONN_BUCKET, prefix, hold.path());
                hold.path().to_path_buf()
            }
        };
        files_below(&root)
            .into_iter()
            .map(|p| {
                let key = p.strip_prefix(&root).expect("below the root");
                (
                    key.display().to_string(),
                    std::fs::read(&p).expect("a destination file"),
                )
            })
            .collect()
    }
}

/// What `files` say of the export: the marker and the canonical manifest's status.
fn marker_and_manifest(files: &std::collections::BTreeMap<String, Vec<u8>>) -> String {
    let named = |name: &str| {
        files
            .iter()
            .find(|(k, _)| k.rsplit('/').next() == Some(name))
            .map(|(_, v)| v)
    };
    let status = named("manifest.json")
        .and_then(|b| serde_json::from_slice::<serde_json::Value>(b).ok())
        .and_then(|m| m["status"].as_str().map(str::to_string));
    format!(
        "`_SUCCESS` {}, manifest.json `{}`",
        if named("_SUCCESS").is_some() {
            "kept"
        } else {
            "absent"
        },
        status.as_deref().unwrap_or("absent")
    )
}

/// The paths added, rewritten or removed between two readings of a destination.
fn changed(
    before: &std::collections::BTreeMap<String, Vec<u8>>,
    after: &std::collections::BTreeMap<String, Vec<u8>>,
) -> Vec<String> {
    let mut out: Vec<String> = after
        .iter()
        .filter(|(k, v)| before.get(*k) != Some(*v))
        .map(|(k, _)| format!("+{k}"))
        .collect();
    out.extend(
        before
            .keys()
            .filter(|k| !after.contains_key(*k))
            .map(|k| format!("-{k}")),
    );
    out
}

/// RESULTS 8 (owner decision 2026-10-07): a run that never connected writes nothing over an earlier run's record, twice. Before the first export it leaves its failed manifest, the only record there (`validate` exits 1), and the next one leaves that; after a complete export it leaves the whole export, which `validate` still passes.
fn never_connected(mut rig: Rig, url: &str, envs: &[(&str, &str)], store: &Store) {
    let dead = unreachable(url);
    let unreached = |rig: &Rig,
                     before: &std::collections::BTreeMap<String, Vec<u8>>,
                     over: &str| {
        for cycle in 1..=2 {
            let out = rig.run_args_env(&[], envs);
            assert!(!out.status.success(), "fixture: nothing listens at {dead}");
            let after = store.files();
            assert!(
                &after == before,
                "a run that never connected left {} over {over} (cycle {cycle}, exit {:?}); changed: {:?}",
                marker_and_manifest(&after),
                out.status.code(),
                changed(before, &after)
            );
        }
    };
    rig.rebuilt(|r| r.source_url(&dead));
    let only = rig.run_args_env(&[], envs);
    assert!(!only.status.success(), "fixture: nothing listens at {dead}");
    let only_failed = store.files();
    assert_eq!(
        marker_and_manifest(&only_failed),
        "`_SUCCESS` absent, manifest.json `failed`",
        "the only run of a prefix records its failure there, and no marker"
    );
    let unvalidated = rig.cli_env(&["validate"], envs);
    assert_eq!(
        unvalidated.status.code(),
        Some(1),
        "`validate` on a prefix whose only run failed\n{}",
        text(&unvalidated)
    );
    unreached(&rig, &only_failed, "the failed manifest of the only run");
    rig.rebuilt(|r| r.source_url(url));
    let first = rig.run_args_env(&[], envs);
    assert!(first.status.success(), "{}", text(&first));
    let complete = store.files();
    assert_eq!(
        marker_and_manifest(&complete),
        "`_SUCCESS` kept, manifest.json `success`",
        "fixture: a complete export"
    );
    rig.rebuilt(|r| r.source_url(&dead));
    unreached(&rig, &complete, "a complete export");
    let validated = rig.cli_env(&["validate"], envs);
    assert!(
        validated.status.success(),
        "`validate` no longer passes the complete export after a run that never connected\n{}",
        text(&validated)
    );
}

fn never_connected_sql(engine: SqlEngine) {
    let (table, _guard) = id_v_table(engine, "oc_noconn", ROWS);
    let rig = engine.rig(&table);
    let store = Store::Local(rig.out_dir());
    never_connected(rig, engine.url(), &[], &store);
}

/// A fresh PostgreSQL table and a prefix of [`NOCONN_BUCKET`] for one store cell.
fn noconn_on_a_store() -> (Rig, String, Box<dyn std::any::Any>) {
    let (table, guard) = id_v_table(SqlEngine::Pg, "oc_noconn", ROWS);
    (Rig::pg_batch(&table), unique_name("p"), guard)
}

/// The neighbour of [`never_connected`]: a run that failed after its first part withdraws `_SUCCESS` and leaves a failed manifest naming that part.
fn failed_after_a_part(kind: SourceType) {
    let c = Checkpointed::new(kind, "oc_afterpart");
    c.rig.run_ok();
    let store = Store::Local(c.rig.out_dir());
    let complete = store.files();
    c.cut_after_a_part(&[]);
    let after = store.files();
    let manifest: serde_json::Value =
        serde_json::from_slice(&after["manifest.json"]).expect("a JSON manifest");
    assert_eq!(
        marker_and_manifest(&after),
        "`_SUCCESS` absent, manifest.json `failed`",
        "a run that wrote a part and then failed leaves a prefix nobody may read as whole"
    );
    assert!(
        manifest["part_count"].as_u64() >= Some(1),
        "the failed manifest names the parts the run wrote: {}",
        manifest["part_count"]
    );
    let mut wide = Checkpointed::new(kind, "oc_journal");
    if wide.collection.is_none() {
        wide.rig = wide.rig.export_line("parallel: 2");
    }
    wide.cut_after_a_part(&[]);
    for rig in [&c.rig, &wide.rig] {
        let journal = rig.state_db(&[]).latest_journal_json(rig.export_name());
        assert!(
            journal.contains("ChunkFailed"),
            "the journal of the failed run names no failed unit: {journal}"
        );
    }
    assert!(
        complete
            .iter()
            .all(|(k, v)| { k == "_SUCCESS" || k == "manifest.json" || after.get(k) == Some(v) }),
        "the failed run rewrote a file of the complete export: {:?}",
        changed(&complete, &after)
    );
}

/// A source lost for good after the first file of a checkpointed run ends it by the lost connection (exit 2), not as a retry that would duplicate; `--resume` then delivers every row.
fn source_lost_after_a_file(kind: SourceType) {
    let mut c = Checkpointed::new(kind, "oc_lost");
    c.rig = c
        .rig
        .export_line("tuning: {max_retries: 1}")
        .a_failed_run_may_leave(
            &[
                Leftover::OrphanPart,
                Leftover::ChunkCheckpoint,
                Leftover::FileLog,
                Leftover::ObservedSchema,
            ],
            "a checkpointed run that lost its source keeps what it read for `--resume`",
        );
    if c.collection.is_some() {
        c.rig.replace_export_line("parallel", "parallel: 1");
    } else {
        c.rig.replace_export_line("chunk_size", "chunk_size: 20");
    }
    let (rig, front) = c.rig.behind_a_forward();
    let (envs, is_held) = rig.held_at("after_file_write", 2000);
    let envs = envs.each_ref().map(|(name, value)| (*name, value.as_str()));
    let live = rig.spawn_mid_run(&envs, is_held);
    front.cut_replies_after(0);
    let cut = live.wait_with_output().expect("reap the run");
    assert_refused(&cut, Refused::by_code("RIVET_SOURCE_CONNECT_FAILED", 2));
    front.heal();
    let resumed = rig.run_args(&["--resume"]);
    assert!(resumed.status.success(), "{}", text(&resumed));
    assert_eq!(
        parquet_rows(&rig.out_dir()),
        usize::try_from(ROWS).unwrap(),
        "every row once after the resume"
    );
}

/// The parts of a run that failed stay, named by its failed manifest, until the next run reads their rows again: that run removes them first, so a reader of every file sees each row once.
fn failed_run_parts_go(kind: SourceType) {
    let (rig, _guard) = full_source(kind, "oc_failparts");
    let mut shapes = vec![rig()];
    if let LiveSource::Sql(engine) = LiveSource::of(kind) {
        let id = engine.col("id");
        let keyed = |mode: &str, key: &str| rig().mode(mode).export_line(&format!("{key}: {id}"));
        shapes.push(keyed("incremental", "cursor_column"));
        shapes.push(
            keyed("chunked", "chunk_column")
                .export_line("chunk_size: 20")
                .export_line("parallel: 2"),
        );
        shapes.push(keyed("chunked", "chunk_by_key").export_line("chunk_size: 20"));
        shapes.push(
            keyed("time_window", "time_column")
                .export_line("time_column_type: unix")
                .export_line("days_window: 40000"),
        );
    }
    for shape in shapes {
        let graded = shape.export_line("quality: {row_count_max: 1}");
        let mut rig = a_graded_run_may_leave(graded, &[]);
        let failed = rig.run_args(&[]);
        assert_refused(&failed, Refused::by_code("RIVET_RUN_QUALITY_FAILED", 3));
        assert!(
            parquet_rows(&rig.out_dir()) > 0,
            "fixture: the failed run wrote no part"
        );
        rig.replace_export_line("quality", "quality: {row_count_max: 1000}");
        rig.run_ok();
        assert_eq!(
            parquet_rows(&rig.out_dir()),
            usize::try_from(ROWS).unwrap(),
            "rows of every file after the next run"
        );
    }
}

/// The temp files of a run killed while it read are in `TMPDIR` until the next run, which removes them.
fn temp_files_of_a_killed_run(kind: SourceType) {
    let c = Checkpointed::new(kind, "oc_spool");
    let spool = tempfile::tempdir().expect("a spool directory");
    let env = [("TMPDIR", spool.path().to_str().expect("utf-8"))];
    let left = || std::fs::read_dir(spool.path()).expect("list").count();
    c.rig.killed_at_env(&["run"], "after_source_read", &env);
    assert!(left() > 0, "fixture: the killed run held no temp file");
    let next = c.rig.run_args_env(&["--resume"], &env);
    assert!(next.status.success(), "{}", text(&next));
    assert_eq!(left(), 0, "temp files of the killed run after the next one");
}

/// A resume that never connected leaves the prefix of the run that failed after its first chunk as it was: the parts, and the failed manifest that names them.
fn resume_never_connected(engine: SqlEngine) {
    let (table, _guard) = range_table(engine, "oc_resnoconn", ROWS);
    let mut rig = range_checkpoint_rig(engine, &table);
    let cut = rig.run_with_env("RIVET_TEST_ERROR_AT", "chunk_export:1");
    assert!(!cut.status.success(), "fixture: the second chunk fails");
    let store = Store::Local(rig.out_dir());
    let before = store.files();
    assert_eq!(
        marker_and_manifest(&before),
        "`_SUCCESS` absent, manifest.json `failed`",
        "fixture: an unfinished run that wrote parts"
    );
    let dead = unreachable(engine.url());
    rig.rebuilt(|r| r.source_url(&dead));
    let out = rig.run_args(&["--resume"]);
    assert!(!out.status.success(), "fixture: nothing listens at {dead}");
    let after = store.files();
    assert!(
        after == before,
        "a resume that never connected changed the unfinished run's prefix: {:?}",
        changed(&before, &after)
    );
}

/// docs/cloud-destinations.md, Resume: over a prefix that holds `_SUCCESS`, a `--resume --force` that never connected leaves the marker and manifest; one that wrote a part and then failed withdraws the marker.
fn forced_resume_over_a_marker(kind: SourceType) {
    let mut c = Checkpointed::new(kind, "oc_forcedres");
    c.rig.run_ok();
    let store = Store::Local(c.rig.out_dir());
    let complete = store.files();
    let dead = unreachable(&c.url);
    c.rig.rebuilt(|r| r.source_url(&dead));
    let unreached = c.rig.run_args(&["--resume", "--force"]);
    assert!(
        !unreached.status.success(),
        "fixture: nothing listens at {dead}"
    );
    let after = store.files();
    assert!(
        after == complete,
        "a forced resume that never connected left {}; changed: {:?}",
        marker_and_manifest(&after),
        changed(&complete, &after)
    );
    let url = c.url.clone();
    c.rig.rebuilt(|r| r.source_url(&url));
    c.cut_after_a_part(&["--resume", "--force"]);
    assert_eq!(
        marker_and_manifest(&store.files()),
        "`_SUCCESS` absent, manifest.json `failed`",
        "a forced resume that wrote a part and then failed"
    );
}

/// `apply --resume` after a run that never connected runs the export again: its journal says the last run failed, whatever marker an earlier run left.
fn wave_retry_after_never_connected(mut rig: Rig, url: &str, grow: impl FnOnce()) {
    rig.run_ok();
    let dead = refused_credentials(url);
    rig.rebuilt(|r| r.source_url(&dead));
    assert!(
        !rig.run().status.success(),
        "fixture: the server refuses {dead}"
    );
    rig.rebuilt(|r| r.source_url(url));
    grow();
    let store = Store::Local(rig.out_dir());
    let parts = || {
        store
            .files()
            .keys()
            .filter(|k| k.ends_with(".parquet"))
            .count()
    };
    let before = parts();
    let retry = rig.apply_env(&rig.config_path(), &["--resume"], &[]);
    assert!(retry.status.success(), "{}", text(&retry));
    assert!(
        parts() > before,
        "`apply --resume` skipped the export whose last run never connected: no new part\n{}",
        text(&retry)
    );
}

fn wave_retry_sql(engine: SqlEngine) {
    let (table, _guard) = id_v_table(engine, "oc_retry", ROWS);
    let grown = table.clone();
    wave_retry_after_never_connected(engine.rig(&table), engine.url(), move || {
        insert_ids(engine, &grown, ROWS + 1..=ROWS + 5)
    });
}

/// A run on another host failed and left the state; the source URL restored, `run --resume` is refused as complete and `apply --resume` skips: the failed run belongs to the other source.
fn resume_after_a_run_on_another_host_failed(mut rig: Rig, url: &str) {
    rig.run_ok();
    let other = unreachable(url);
    rig.rebuilt(|r| r.source_url(&other));
    assert!(
        !rig.run().status.success(),
        "fixture: nothing listens at {other}"
    );
    rig.rebuilt(|r| r.source_url(url));
    let store = Store::Local(rig.out_dir());
    let parts = || {
        store
            .files()
            .keys()
            .filter(|k| k.ends_with(".parquet"))
            .count()
    };
    let before = parts();
    assert_refused(&rig.run_args(&["--resume"]), ALREADY_COMPLETE);
    let applied = rig.apply_env(&rig.config_path(), &["--resume"], &[]);
    assert!(applied.status.success(), "{}", text(&applied));
    assert_eq!(
        parts(),
        before,
        "`apply --resume` re-exported a complete export whose newest failed run read another host\n{}",
        text(&applied)
    );
}

/// The operator-contract row `resume_after_a_run_on_another_host_failed` on the source `kind`.
fn a_resume_after_a_run_on_another_host_failed_is_refused_as_complete(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            let (table, _guard) = id_v_table(engine, "oc_other_host", ROWS);
            resume_after_a_run_on_another_host_failed(engine.rig(&table), engine.url());
        }
        LiveSource::Mongo => {
            let (url, _m, _guard) = mongo_db("oc_other_host", 20);
            resume_after_a_run_on_another_host_failed(Rig::mongo_batch("t").source_url(&url), &url);
        }
    }
}

/// `validate` answers for the deliveries of the config's own source, and `metrics`, `journal` and `state files` list the runs of every source under the export's name.
fn delivery_of_another_host(mut rig: Rig, url: &str) {
    rig.run_ok();
    let export = rig.export_name().to_string();
    let other = unreachable(url);
    let answers = |rig: &Rig| {
        let rows = |args: &[&str]| {
            let out = rig.cli(args);
            assert!(out.status.success(), "{args:?}: {}", text(&out));
            serde_json::from_slice::<Vec<serde_json::Value>>(&out.stdout)
                .unwrap_or_else(|e| panic!("{args:?} printed no JSON list: {e}\n{}", text(&out)))
        };
        let statuses: Vec<String> = rows(&["metrics", "--export", &export, "--json"])
            .iter()
            .map(|m| m["status"].as_str().unwrap_or_default().to_string())
            .collect();
        let files = rows(&["state", "files", "--export", &export, "--json"]).len();
        let journal = rig.cli(&["journal", "--export", &export]);
        (statuses, files, text(&journal).matches("run_id:").count())
    };
    rig.rebuilt(|r| r.source_url(&other));
    std::fs::remove_file(rig.out_dir().join("manifest.json")).expect("the first run's manifest");
    std::fs::remove_file(rig.out_dir().join("_SUCCESS")).expect("the first run's marker");
    let validate = rig.cli(&["validate"]);
    assert!(
        validate.status.success(),
        "validate reports the delivery of another host as lost\n{}",
        text(&validate)
    );
    rig.rebuilt(|r| r.source_url(url));
    let lost = rig.cli(&["validate"]);
    assert!(
        lost.status.code() == Some(3) && text(&lost).contains("[RIVET_VERIFY_DELIVERY_ABSENT]"),
        "validate misses the lost delivery of this source\n{}",
        text(&lost)
    );
    rig.rebuilt(|r| r.source_url(&other));
    assert!(
        !rig.run().status.success(),
        "fixture: nothing listens at {other}"
    );
    let both = (vec!["failed".to_string(), "success".to_string()], 1, 2);
    assert_eq!(answers(&rig), both, "a run is missing under the other host");
    rig.rebuilt(|r| r.source_url(url));
    assert_eq!(answers(&rig), both, "a run is missing under the first host");
}

/// The operator-contract row `delivery_of_another_host` on the source `kind`.
fn validate_calls_a_delivery_lost_only_for_its_own_source(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            let (table, _guard) = id_v_table(engine, "oc_history", ROWS);
            delivery_of_another_host(engine.rig(&table), engine.url());
        }
        LiveSource::Mongo => {
            let (url, _m, _guard) = mongo_db("oc_history", 20);
            delivery_of_another_host(Rig::mongo_batch("t").source_url(&url), &url);
        }
    }
}

// (c) refusal -> remedy

const ALREADY_COMPLETE: Refused<'_> = Refused::by_code("RIVET_DEST_ALREADY_COMPLETE", 5);

/// RESULTS 12: `--resume` over a complete prefix is refused by code; `--resume --force` then runs as a plain run does, as the refusal says (what it leaves beside the complete export is [`forced_resume_beside`]), and `state reset-chunks` leaves the refusal.
fn resume_force(engine: SqlEngine) {
    let (table, _guard) = range_table(engine, "oc_resume", ROWS);
    resume_force_on(range_checkpoint_rig(engine, &table));
}

fn resume_force_on(mut rig: Rig) {
    rig.run_ok();
    let export = rig.export_name().to_string();
    rig.refuses_twice_and_walks_out(
        &["run", "--resume"],
        &[],
        ALREADY_COMPLETE,
        vec![
            Remedy::new("Pass --force to go on", Then::DeliversTheSource, |_| {})
                .rerun_as(&["run", "--resume", "--force"]),
            Remedy::wrong(
                "runs `rivet state reset-chunks`, which abandons a run this prefix does not have",
                Then::Refuses(ALREADY_COMPLETE),
                move |r| {
                    r.cli(&["state", "reset-chunks", "--export", &export]);
                },
            ),
        ],
    );
    let newest = || rig.state_db(&[]).latest_run_id(rig.export_name());
    let apply = |args: &[&str]| {
        let out = rig.apply_env(&rig.config_path(), args, &[]);
        assert!(out.status.success(), "{}", text(&out));
        newest()
    };
    let finished = newest();
    assert_eq!(
        apply(&["--resume"]),
        finished,
        "a finished export is skipped"
    );
    assert_ne!(
        apply(&["--resume", "--force"]),
        finished,
        "`apply --resume --force` skipped a finished export"
    );
}

const CHECKPOINT_INVALID: Refused<'_> = Refused::by_code("RIVET_SOURCE_CDC_CHECKPOINT_INVALID", 5);
const TRUNCATED: Refused<'_> = Refused::by_code("RIVET_SOURCE_CDC_TRUNCATED", 5);

/// A change carries a column the table no longer has, and another stands in its place.
const COLUMN_REPLACED: Refused<'_> = Refused::by_code("RIVET_SOURCE_CDC_UNDECODABLE", 5);

/// A capture instance without a column its table has.
const INSTANCE_LACKS_A_COLUMN: Refused<'_> = Refused::by_code("RIVET_SOURCE_CDC_PREREQUISITE", 1);

/// What the refusal says of `--resume --force` over a complete prefix: it runs as a plain run does (`rerun_rows` rows: the table again, or the delta past a continued key), the old parts stay byte for byte, and manifest.json names only the new ones.
fn forced_resume_beside(rig: Rig, rerun_rows: i64) {
    rig.run_ok();
    let store = Store::Local(rig.out_dir());
    let complete = store.files();
    let forced = rig.run_args(&["--resume", "--force"]);
    assert!(forced.status.success(), "{}", text(&forced));
    let after = store.files();
    let part = |k: &str| k.ends_with(".parquet");
    assert!(
        complete
            .iter()
            .filter(|(k, _)| part(k))
            .all(|(k, v)| after.get(k) == Some(v)),
        "`--resume --force` rewrote or removed a part of the complete export, which the refusal says it does not: {:?}",
        changed(&complete, &after)
    );
    let manifest: serde_json::Value =
        serde_json::from_slice(&after["manifest.json"]).expect("a JSON manifest");
    let named: Vec<&str> = manifest["parts"]
        .as_array()
        .expect("a manifest lists its parts")
        .iter()
        .filter_map(|p| p["path"].as_str())
        .collect();
    assert_eq!(
        (
            marker_and_manifest(&after).as_str(),
            &manifest["row_count"],
            named.iter().filter(|p| complete.contains_key(**p)).count()
        ),
        (
            "`_SUCCESS` kept, manifest.json `success`",
            &serde_json::json!(rerun_rows),
            0
        ),
        "manifest.json describes only the new run, as the refusal says: {named:?}"
    );
    assert!(
        named.iter().all(|p| after.contains_key(*p)) && named.is_empty() == (rerun_rows == 0),
        "the new run's parts are beside the complete export: {named:?}"
    );
}

fn forced_resume_beside_sql(engine: SqlEngine) {
    let (table, _guard) = range_table(engine, "oc_beside", ROWS);
    forced_resume_beside(range_checkpoint_rig(engine, &table), ROWS);
}

/// The re-baseline remedy every CDC data-loss refusal ends with, followed as printed. Last in a walk: it moves the source-side anchor, which no copy of the refused state brings back.
fn rebaseline<'a>(has_baseline: bool) -> Remedy<'a> {
    Remedy::new(REBASELINE_REMEDY, Then::DeliversTheSource, move |r| {
        apply_rebaseline_remedy(r, has_baseline)
    })
}

/// What an operator does first: the checkpoint file goes, and nothing else.
fn deletes_only_the_checkpoint(then: Then<'_>) -> Remedy<'_> {
    Remedy::wrong("deletes the checkpoint file and nothing else", then, |r| {
        let _ = std::fs::remove_file(r.checkpoint());
    })
}

/// A stream with a baseline (`initial: snapshot`) and one drained change, then a checkpoint that is not JSON; returns the bytes it held.
fn with_a_corrupt_checkpoint(mut s: CdcScenario) -> (CdcScenario, Vec<u8>) {
    s.insert(1);
    s.settle();
    s.rig.run_ok();
    s.insert(2);
    s.settle();
    s.rig.run_ok();
    let good =
        std::fs::read(s.rig.checkpoint()).expect("fixture: the baseline run wrote a checkpoint");
    std::fs::write(s.rig.checkpoint(), b"{not json").expect("corrupt the checkpoint");
    (s, good)
}

/// RESULTS 14: the heterogeneous-`_id` refusal of a resumed keyset run names "Remove `page_size`"; without it the export runs.
fn mongo_heterogeneous_resume_remedy() {
    let _mongo = needs::<Mongo>();
    let db = unique_name("oc_mhet");
    let m = MongoTest::connect(MONGO_PORT, &db);
    let _guard = MongoDbGuard {
        port: MONGO_PORT,
        db: db.clone(),
    };
    m.seed_int_id("t", 100);
    let mut rig = Rig::mongo_batch("t")
        .source_url(&MongoTest::url(MONGO_PORT, &db))
        .mongo("page_size: 40, resume: true")
        .a_failed_run_may_leave(
            &[Leftover::ChunkCheckpoint],
            "the refused resume run records the shape of the run it opens, with its anchor, before the guard refuses; the next run continues it",
        );
    rig.run_ok();
    m.insert_many("t", vec![mongodb::bson::doc! { "_id": "zzz", "v": "s" }]);
    rig.refuses_twice_then(
        &["run"],
        &[],
        Refused::by_code("RIVET_SOURCE_KEYSET_KEY_UNORDERED", 5),
        vec![Remedy::new(
            "Remove `page_size`, `resume` and `parallel`",
            Then::DeliversTheSource,
            |r| r.rebuilt(|r| r.mongo("")),
        )],
    );
}

/// RESULTS 15: a PostgreSQL CDC run refused for a table that does not exist leaves no replication slot, and creating the table then runs; with a baseline (`initial: snapshot`) or as a changes-only stream.
fn pg_cdc_missing_table_leaves_no_slot(baseline: bool) {
    let slot = unique_name("oc_noslot");
    let _guard = Slot::new(slot.clone());
    let table = unique_name("oc_absent");
    let _table = PgTable::adopt_on(postgres_cdc_url(), table.clone());
    let mut rig = Rig::pg_cdc(&table, &slot);
    if baseline {
        rig = rig.cdc("initial: snapshot");
    }
    // A changes-only stream anchors after the table is created: rows inserted before that are not its to deliver.
    let seed = if baseline {
        format!("; INSERT INTO {table} VALUES (1, 1)")
    } else {
        String::new()
    };
    rig.refuses_twice_then(
        &["run"],
        &[],
        Refused::by_code("RIVET_SOURCE_TABLE_NOT_FOUND", 1),
        vec![Remedy::new(
            "Create the table",
            Then::DeliversTheSource,
            |_| {
                let mut pg = postgres::Client::connect(postgres_cdc_url(), postgres::NoTls)
                    .expect("connect postgres-cdc");
                let left: i64 = pg
                    .query_one(
                        "SELECT COUNT(*) FROM pg_replication_slots WHERE slot_name = $1",
                        &[&slot],
                    )
                    .expect("pg_replication_slots")
                    .get(0);
                assert_eq!(
                    left, 0,
                    "a PostgreSQL CDC run refused for a table that does not exist left its replication slot"
                );
                pg.batch_execute(&format!(
                    "CREATE TABLE {table} (id BIGINT PRIMARY KEY, v BIGINT){seed}"
                ))
                .expect("create the table the refusal named");
            },
        )],
    );
}

// (d) the exit-code contract

/// The runs of `rig` the state records as failed before they began.
fn refusals_recorded(rig: &Rig) -> i64 {
    rig.state_count(
        "SELECT COUNT(*) FROM export_metrics WHERE export_name = '{export}' AND status = 'failed' AND mode = ''",
    )
}

/// A second run of a `mode: cdc` export while the first holds its stream open (paused at `cdc_after_open`) is refused as `RIVET_STATE_RUN_IN_PROGRESS` with the retryable exit 2, the first delivers, and the same command run again delivers.
fn second_cdc_run_beside_a_live_one(mut s: CdcScenario) {
    s.rig.run_ok();
    for id in 1..=5 {
        s.insert(id);
    }
    s.settle();
    let opened = |r: &Rig| {
        r.state_count(
            "SELECT count(*) FROM run_status WHERE export_name = '{export}' AND status = 'running'",
        ) > 0
    };
    let (first, second) = s
        .rig
        .beside_a_live_run(
            &[("RIVET_TEST_PAUSE_AT", "cdc_after_open:6000")],
            opened,
            Rig::run,
        )
        .answered_while_alive();
    assert!(
        first.status.success(),
        "the live stream finishes:\n{}",
        String::from_utf8_lossy(&first.stderr)
    );
    assert_refused(&second, Refused::by_code("RIVET_STATE_RUN_IN_PROGRESS", 2));
    assert_eq!(refusals_recorded(&s.rig), 1, "the refused run is recorded");
    s.rig.run_ok();
}

/// 2026-10-15 gate class B: on one PostgreSQL state, a run of an export name on another source runs beside a live run of that name, and a run on the same source is refused by code with the retryable exit 2 and delivers once the live run ends.
fn one_export_name_on_two_sources() {
    let Some(state) = pg_state_url() else {
        return;
    };
    let _stand = needs::<(Postgres, Mysql, PostgresState)>();
    let name = unique_name("oc_twosrc");
    let (pg_table, _pg) = id_v_table(SqlEngine::Pg, "oc_twosrc", ROWS);
    let (my_table, _my) = id_v_table(SqlEngine::Mysql, "oc_twosrc", ROWS);
    let first = SqlEngine::Pg.rig(&pg_table).export_named(&name);
    let other_source = SqlEngine::Mysql.rig(&my_table).export_named(&name);
    let same_source = SqlEngine::Pg.rig(&pg_table).export_named(&name);
    let on_state = [("RIVET_STATE_URL", state.as_str())];
    let opened = |_: &Rig| {
        let mut db = postgres::Client::connect(&state, postgres::NoTls).expect("the state server");
        // Before the first run creates `run_status` the query fails: not open yet.
        db.query_one(
            "SELECT count(*) FROM run_status WHERE export_name = $1 AND status = 'running'",
            &[&name],
        )
        .is_ok_and(|row| row.get::<_, i64>(0) > 0)
    };
    let (live, (beside, refused)) = first
        .beside_a_live_run(
            &[
                ("RIVET_STATE_URL", state.as_str()),
                ("RIVET_TEST_PAUSE_AT", "pg_after_snapshot_open:20000"),
            ],
            opened,
            |_| {
                (
                    other_source.run_with_envs(&on_state),
                    same_source.run_with_envs(&on_state),
                )
            },
        )
        .answered_while_alive();
    assert!(
        beside.status.success(),
        "a run of `{name}` on another source runs beside the live one:\n{}",
        String::from_utf8_lossy(&beside.stderr)
    );
    assert_refused(&refused, Refused::by_code("RIVET_STATE_RUN_IN_PROGRESS", 2));
    assert!(
        live.status.success(),
        "the live run delivers:\n{}",
        String::from_utf8_lossy(&live.stderr)
    );
    let retried = same_source.run_with_envs(&on_state);
    assert!(
        retried.status.success(),
        "the refused command, run again once the live run ended, delivers:\n{}",
        String::from_utf8_lossy(&retried.stderr)
    );
}

/// RESULTS 11: a second run beside a live checkpointed run is refused as `RIVET_STATE_RUN_IN_PROGRESS` (exit 2, retryable).
fn second_run_beside_a_live_checkpointed_one(engine: SqlEngine) {
    let (table, _guard) = range_table(engine, "oc_live", 300);
    let rig = engine
        .rig(&table)
        .mode("chunked")
        .export_line("chunk_column: id")
        .export_line("chunk_size: 150")
        .export_line("chunk_checkpoint: true")
        .slowed(600);
    second_run_beside(rig, 300);
}

/// The second run of `rig` while its first is mid-export is refused as `RIVET_STATE_RUN_IN_PROGRESS` (exit 2), the first delivers `n` rows, and the refused command run again delivers.
fn second_run_beside(rig: Rig, n: usize) {
    let (first, second) = rig
        .beside_a_held_run(Rig::has_a_part, Rig::run)
        .answered_while_alive();
    assert!(first.status.success(), "the live run finishes");
    let delivered: usize = read_all_parts(&rig.out_dir())
        .iter()
        .map(|b| b.num_rows())
        .sum();
    assert_eq!(
        delivered, n,
        "the live run delivers every row beside the refused one"
    );
    assert_refused(&second, Refused::by_code("RIVET_STATE_RUN_IN_PROGRESS", 2));
    assert_eq!(refusals_recorded(&rig), 1, "the refused run is recorded");
    rig.run_ok();
}

/// Mac report C: a TRUNCATE inside the stream is refused as `RIVET_SOURCE_CDC_TRUNCATED` (exit 5), every cycle; the re-baseline (after `first`, the engine's own step) delivers the source. Returns the walk.
fn truncate_is_refused_by_code(s: CdcScenario, first: impl FnOnce(&mut Rig)) -> Walk {
    rows_gone_unlogged_are_refused_by_code(s, CdcScenario::truncate, first)
}

/// The rows `vanish` takes from the captured name without a row event are refused as `RIVET_SOURCE_CDC_TRUNCATED` (exit 5), every cycle; the re-baseline (after `first`, the engine's own step) delivers the source. Returns the walk.
fn rows_gone_unlogged_are_refused_by_code(
    mut s: CdcScenario,
    vanish: impl FnOnce(&mut CdcScenario),
    first: impl FnOnce(&mut Rig),
) -> Walk {
    s.rig.run_ok();
    s.insert(1);
    s.settle();
    s.rig.run_ok();
    vanish(&mut s);
    s.insert(2);
    s.settle();
    s.rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        Refused::by_code("RIVET_SOURCE_CDC_TRUNCATED", 5),
        vec![
            moves_the_files_only(TRUNCATED),
            Remedy::new(REBASELINE_REMEDY, Then::DeliversTheSource, |r| {
                first(r);
                apply_rebaseline_remedy(r, false)
            }),
        ],
    )
}

/// Both reports, RESULTS 13: a corrupt checkpoint is refused as `RIVET_SOURCE_CDC_CHECKPOINT_INVALID` (exit 5), every cycle; restoring the file or the re-baseline delivers the source, and deleting the file alone ends as `delete_alone`.
fn corrupt_checkpoint_is_refused_by_code(stream: impl Fn() -> CdcScenario, delete_alone: Then<'_>) {
    let refused = Refused::by_code("RIVET_SOURCE_CDC_CHECKPOINT_INVALID", 5);
    let (mut s, _) = with_a_corrupt_checkpoint(stream());
    let given_up = vec![deletes_only_the_checkpoint(delete_alone), rebaseline(true)];
    s.rig
        .refuses_twice_and_walks_out(&["run"], &[], refused, given_up);
    let (mut s, good) = with_a_corrupt_checkpoint(stream());
    let restored = Remedy::new("Restore the file", Then::DeliversTheSource, move |r| {
        std::fs::write(r.checkpoint(), &good).expect("restore the checkpoint")
    });
    s.rig
        .refuses_twice_then(&["run"], &[], refused, vec![restored]);
}

/// `rivet check`, `doctor`, `plan` (a batch export has one) and `run` each refuse the config of `rig` as `want`.
fn every_command_refuses(rig: &Rig, batch: bool, want: Refused<'_>) {
    rig.refused_before_the_run(batch, &[], want);
    assert_refused(&rig.run(), want);
}

/// `rivet check`, `doctor` and `plan` pass the config of `rig`, and `run` delivers `rows`.
fn every_command_accepts(rig: &Rig, rows: usize) {
    for command in ["check", "doctor", "plan"] {
        let out = rig.cli(&[command]);
        assert!(out.status.success(), "{command}:\n{}", text(&out));
    }
    rig.run_ok();
    assert_eq!(parquet_rows(&rig.out_dir()), rows);
}

const ROW_HASH_INVALID: &str = "RIVET_CONFIG_ROW_HASH_INVALID";
const META_COLLISION: &str = "RIVET_CONFIG_META_COLUMN_COLLISION";
const QUALITY_UNKNOWN: &str = "RIVET_CONFIG_QUALITY_COLUMN_UNKNOWN";

/// A `mode: full` rig over `n` rows of the source `kind`, its key column's name, and what drops the table.
fn full_rig(kind: SourceType, tag: &str, n: i64) -> (Rig, String, Box<dyn std::any::Any>) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            let (table, guard) = engine.create(
                tag,
                &format!(
                    "{} {} PRIMARY KEY, {} {}",
                    engine.col("id"),
                    engine.int64(),
                    engine.col("v"),
                    engine.int64()
                ),
            );
            if n > 0 {
                insert_ids(engine, &table, 1..=n);
            }
            (engine.rig(&table), engine.col("id"), guard)
        }
        LiveSource::Mongo => {
            let (url, m, guard) = mongo_db(tag, n.max(1));
            if n == 0 {
                m.delete_one("t", 1);
            }
            let rig = Rig::mongo_batch("t").source_url(&url);
            (rig, "_id".to_string(), Box::new(guard))
        }
    }
}

/// A `quality` or `row_hash` rule on a column the export does not deliver: check, doctor, plan and run give one refusal.
fn a_rule_on_a_missing_column_is_refused_by_every_command(kind: SourceType) {
    needs_source::<()>(kind);
    let (mut rig, _, _guard) = full_rig(kind, "oc_rule", 3);
    for (line, code) in [
        (
            "quality: { unique_columns: [nope], unique_max_entries: 9 }",
            QUALITY_UNKNOWN,
        ),
        (
            "quality: { null_ratio_max: { nope: 0.5 } }",
            QUALITY_UNKNOWN,
        ),
        ("meta_columns: { row_hash: [nope] }", ROW_HASH_INVALID),
    ] {
        rig.set_export_lines(&[line]);
        every_command_refuses(&rig, true, Refused::by_code(code, 1));
    }
}

/// `row_hash` and `quality` over the key of an EMPTY table: check, doctor, plan and run all pass.
fn rules_over_an_empty_table_pass_every_command(kind: SourceType) {
    needs_source::<()>(kind);
    let (mut rig, key, _guard) = full_rig(kind, "oc_rule_empty", 0);
    let quality = format!("quality: {{ unique_columns: [{key}], unique_max_entries: 9 }}");
    let hash = format!("meta_columns: {{ row_hash: [{key}] }}");
    rig.set_export_lines(&[&quality, &hash]);
    every_command_accepts(&rig, 0);
}

/// Settings the rows or the columns of the table cannot carry (a NULL `chunk_column`, `chunk_by_days` on an integer, a missing `time_column`, a source column named `_rivet_row_hash`, a sparse key, a value of the first row by the key that its `columns:` type cannot hold): check, doctor, plan and run give one answer.
fn a_read_the_table_cannot_carry_is_refused_by_every_command(kind: SourceType) {
    needs_source::<()>(kind);
    let engine = sql(kind);
    let (id, v, int) = ("id", "v", engine.range_int());
    let own = |tag: &str, columns: &str, rows: i64, row: &dyn Fn(i64) -> String| {
        let (table, guard) = engine.create(tag, columns);
        engine.insert_rows(&table, &format!("{id}, {v}"), 1..=rows, row);
        engine.refresh_row_estimate(&table);
        (engine.rig(&table), guard)
    };
    let plain = format!("{id} {int}, {v} {int}");

    let (rig, _null) = own("oc_nullkey", &plain, 10, &|i| match i {
        7 => "(NULL, 7)".to_string(),
        _ => format!("({i}, {i})"),
    });
    let rig = engine.staged(rig, "chunked", &["chunk_column: id", "chunk_size: 4"]);
    every_command_refuses(&rig, true, Refused::by_code("RIVET_PLAN_CHUNK_KEY_NULL", 5));

    let keyed = format!("{id} {int} PRIMARY KEY, {v} {int}");
    let (rig, _dense) = own("oc_dense", &keyed, 10, &|i| format!("({i}, {i})"));
    let rig = engine.staged(rig, "chunked", &["chunk_column: id", "chunk_by_days: 100"]);
    every_command_refuses(
        &rig,
        true,
        Refused::by_code("RIVET_SOURCE_PROBE_UNREADABLE", 5),
    );
    let rig = engine.staged(rig, "time_window", &["time_column: ts", "days_window: 7"]);
    every_command_refuses(&rig, true, Refused::by_code("RIVET_SOURCE_QUERY_FAILED", 1));

    let clash = format!("{keyed}, {} {int}", engine.quoted("_rivet_row_hash"));
    let (rig, _clash) = own("oc_clash", &clash, 3, &|i| format!("({i}, {i})"));
    let rig = rig.restage("full", &["meta_columns: { row_hash: true }"]);
    every_command_refuses(&rig, true, Refused::by_code(META_COLLISION, 1));

    let (rig, _sparse) = own("oc_sparse", &keyed, 500, &|i| format!("({}, {i})", i * 20));
    let rig = engine.staged(rig, "chunked", &["chunk_column: id", "chunk_size: 10"]);
    if matches!(engine, SqlEngine::Mysql) {
        every_command_accepts(&rig, 500);
    } else {
        every_command_refuses(
            &rig,
            true,
            Refused::by_code("RIVET_PLAN_CHUNK_KEY_SPARSE", 1),
        );
    }

    let cents = format!("{id} {int} PRIMARY KEY, {v} {}", engine.decimal(10, 2));
    let (rig, _cents) = own("oc_firstrow", &cents, 2, &|i| match i {
        1 => "(2, 1.00)".to_string(),
        _ => "(1, 9.50)".to_string(),
    });
    let table = rig.export_name().to_string();
    engine.exec(&format!("CREATE INDEX {table}_v ON {table} ({v})"));
    let held = if engine.folds_upper() { "V" } else { v };
    let whole = format!("columns: {{ {held}: \"decimal(20,0)\" }}");
    let rig = engine.staged(rig, "full", &[&whole]);
    every_command_refuses(
        &rig,
        true,
        Refused::by_code("RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5),
    );
}

/// A change stream whose files cannot hold the columns rivet adds (a `row_hash` list naming a missing column, a source column `_rivet_row_hash` or `__op`): check, doctor and run give one refusal.
fn a_stream_with_a_reserved_or_missing_column_is_refused_by_every_command(kind: SourceType) {
    needs_stream::<()>(kind);
    let refuse = |mut s: CdcScenario, line: &str, code: &str| {
        s.insert(1);
        s.settle();
        s.rig.set_export_lines(&[line]);
        every_command_refuses(&s.rig, false, Refused::by_code(code, 1));
    };
    let s = stream_with_column(kind, "oc_hashcol", None, |r| r);
    s.rig.run_ok();
    refuse(s, "meta_columns: { row_hash: [nope] }", ROW_HASH_INVALID);
    if kind == SourceType::Mongo {
        return;
    }
    let s = stream_with_column(kind, "oc_hashtwice", Some("_rivet_row_hash"), |r| r);
    s.rig.run_ok();
    refuse(s, "meta_columns: { row_hash: true }", META_COLLISION);
    let s = stream_with_column(kind, "oc_opcol", Some("__op"), |r| r);
    refuse(s, "compression: snappy", "RIVET_LOAD_RESERVED_COLUMN");
}

/// An incremental read of a cursor spelled in another case, of a `settle.column` the table does not have and (Oracle) of a cursor finer than a microsecond: check, doctor, plan and run give one refusal, and the read spelled right passes all four.
fn an_incremental_read_the_table_cannot_carry_is_refused_by_every_command(kind: SourceType) {
    needs_source::<()>(kind);
    let engine = sql(kind);
    let (table, _guard) = id_v_table(engine, "oc_increads", ROWS);
    let mut rig = engine.rig(&table).mode("incremental");
    rig.set_export_lines(&["cursor_column: V"]);
    every_command_refuses(
        &rig,
        true,
        Refused::by_code("RIVET_CONFIG_CURSOR_COLUMN_CASE", 1),
    );
    let cursor = format!("cursor_column: {}", engine.col("id"));
    rig.set_export_lines(&[&cursor, "settle: { column: nope, after: 1h }"]);
    every_command_refuses(&rig, true, Refused::by_code("RIVET_SOURCE_QUERY_FAILED", 1));
    #[cfg(feature = "oracle")]
    if let SqlEngine::Oracle = engine {
        let (fine, _fine) = engine.create("oc_finecur", "ID NUMBER(9), TS TIMESTAMP(9) NOT NULL");
        let rig = engine.rig(&fine).mode("incremental");
        let rig = rig
            .export_line("cursor_column: TS")
            .export_line("columns: { TS: timestamp }");
        every_command_refuses(
            &rig,
            true,
            Refused::by_code("RIVET_SOURCE_CURSOR_FINER_THAN_MICROSECOND", 5),
        );
    }
    rig.set_export_lines(&[&cursor]);
    every_command_accepts(&rig, usize::try_from(ROWS).unwrap());
}

/// A change stream whose `load.pk` names a column the table does not have: check, doctor and run give one refusal, and `run` passes the real key.
fn a_stream_keyed_by_a_missing_column_is_refused_by_every_command(kind: SourceType) {
    needs_stream::<ClickHouse>(kind);
    let mut s = stream_with_column(kind, "oc_streamkey", None, |r| r);
    s.rig.run_ok();
    let load = |pk: &str| {
        format!(
            "load: {{ target: clickhouse, url: \"{CLICKHOUSE_HTTP_URL}\", database: default, \
             user: {}, password_env: OC_CH_PASSWORD, pk: [{pk}] }}",
            CLICKHOUSE_USER.get()
        )
    };
    s.rig.set_top_line(&load("nope"));
    every_command_refuses(
        &s.rig,
        false,
        Refused::by_code("RIVET_LOAD_KEY_COLUMN_INVALID", 1),
    );
    s.rig.set_top_line(&load(s.pk()));
    s.rig.run_ok();
}

/// What `on_schema_drift: fail` says of a table changed since the last run.
const DRIFTED: Refused<'_> = Refused::by_code("RIVET_RUN_SCHEMA_DRIFT", 4);

/// The export of `rig`, whose last run left an unreadable column list: check, doctor, plan (a batch export) and run give one refusal under `fail`; under `warn` a batch `run` passes, and a stream, which could not tell a column added since, is refused again.
fn an_unreadable_column_list_is_refused(rig: &mut Rig, batch: bool) {
    let list = if batch {
        "{export}#at %"
    } else {
        "{export}#streamed %"
    };
    let broken = "UPDATE export_schema SET columns_json = '{broken' WHERE export_name LIKE";
    rig.edit_state(&format!("{broken} '{list}'"), 1);
    let unreadable = || Refused::by_code("RIVET_STATE_RECORD_UNREADABLE", 1);
    every_command_refuses(rig, batch, unreadable());
    rig.replace_export_line("on_schema_drift", "on_schema_drift: warn");
    if batch {
        rig.run_ok();
    } else {
        every_command_refuses(rig, batch, unreadable());
    }
}

/// `on_schema_drift: fail` over a table with a column added, dropped or retyped since the last run, with or without new rows, and over a column list that cannot be read: check, doctor, plan and run give one refusal, `run` writes no file, and the table put back passes.
fn a_table_changed_since_the_last_run_is_refused_by_every_command(kind: SourceType) {
    needs_source::<()>(kind);
    let LiveSource::Sql(engine) = LiveSource::of(kind) else {
        let (rig, _, _guard) = full_rig(kind, "oc_drift", 3);
        let mut rig = rig.export_line("on_schema_drift: fail");
        rig.run_ok();
        return an_unreadable_column_list_is_refused(&mut rig, true);
    };
    let narrow = engine.int32();
    let modes: [(&str, &[&str]); 4] = [
        ("full", &[]),
        ("incremental", &["cursor_column: id"]),
        ("chunked", &["chunk_column: id", "chunk_size: 2"]),
        ("chunked", &["chunk_by_key: id", "chunk_size: 2"]),
    ];
    for (mode, lines) in modes {
        let key = if engine.folds_upper() {
            "NUMBER(18)"
        } else {
            engine.int64()
        };
        let cols = format!("id {key} PRIMARY KEY, v {narrow}, w {narrow}");
        let (table, _guard) = engine.create("oc_drift", &cols);
        let row = |i: i64| engine.insert_rows(&table, "id, v", i..=i, |i| format!("({i}, {i})"));
        (1..=3).for_each(row);
        let lines = [lines, &["on_schema_drift: fail"]].concat();
        let mut rig = engine.staged(engine.rig(&table), mode, &lines);
        rig.run_ok();
        let written = parquet_rows(&rig.out_dir());
        let refused = |rig: &Rig| {
            every_command_refuses(rig, true, DRIFTED);
            assert_eq!(parquet_rows(&rig.out_dir()), written, "{mode} {lines:?}");
        };
        engine.exec(&format!("ALTER TABLE {table} ADD extra {narrow}"));
        refused(&rig);
        engine.exec(&format!("ALTER TABLE {table} DROP COLUMN extra"));
        check_passes(&rig);
        row(4);
        engine.exec(&format!("ALTER TABLE {table} DROP COLUMN w"));
        refused(&rig);
        engine.exec(&format!("ALTER TABLE {table} ADD w {narrow}"));
        check_passes(&rig);
        engine.widen_to_int64(&table, "v");
        refused(&rig);
        an_unreadable_column_list_is_refused(&mut rig, true);
    }
}

/// The same over a change stream: a column added since the last run (SQL Server: retyped, since its capture instance refuses an added one first), or a column list that cannot be read, is one refusal of check, doctor and run.
fn a_stream_changed_since_the_last_run_is_refused_by_every_command(kind: SourceType) {
    needs_stream::<()>(kind);
    let fail = |r: Rig| r.export_line("on_schema_drift: fail");
    let mut s = stream_with_column(kind, "oc_streamdrift", None, fail);
    s.rig.run_ok();
    every_command_passes_the_stream(&s.rig);
    if let LiveSource::Sql(engine) = LiveSource::of(kind) {
        let (table, narrow) = (s.table.clone(), engine.int32());
        let change = if matches!(engine, SqlEngine::Mssql) {
            format!("ALTER COLUMN v {narrow}")
        } else {
            format!("ADD extra {narrow}")
        };
        s.sql(&format!("ALTER TABLE {table} {change}"));
        every_command_refuses(&s.rig, false, DRIFTED);
    }
    an_unreadable_column_list_is_refused(&mut s.rig, false);
}

/// `rivet check`, `doctor` and `run` pass the stream of `rig`.
fn every_command_passes_the_stream(rig: &Rig) {
    check_passes(rig);
    rig.run_ok();
}

/// An `(id, v)` table of three rows whose column names are written without quotes, and its drop guard.
fn plain_table(engine: SqlEngine, tag: &str) -> (String, Box<dyn std::any::Any>) {
    let int = engine.int64();
    let key = if engine.folds_upper() {
        "NUMBER(18)"
    } else {
        int
    };
    let (table, guard) = engine.create(tag, &format!("id {key} PRIMARY KEY, v {int}"));
    engine.insert_rows(&table, "id, v", 1..=3, |i| format!("({i}, {i})"));
    (table, guard)
}

/// The table or collection of an export dropped after a run, with or without a stored cursor: check, doctor, plan and run give one refusal.
fn a_source_dropped_since_the_last_run_is_refused_by_every_command(kind: SourceType) {
    needs_source::<()>(kind);
    let LiveSource::Sql(engine) = LiveSource::of(kind) else {
        let (rig, _, guard) = full_rig(kind, "oc_gone", 3);
        rig.run_ok();
        drop(guard);
        let missing = Refused::by_code("RIVET_SOURCE_COLLECTION_NOT_FOUND", 1);
        return every_command_refuses(&rig, true, missing);
    };
    for (mode, lines) in [("full", &[][..]), ("incremental", &["cursor_column: id"])] {
        let (table, _guard) = plain_table(engine, "oc_gone");
        let rig = engine.staged(engine.rig(&table), mode, lines);
        rig.run_ok();
        engine.drop_table(&table);
        let missing = Refused::by_code("RIVET_SOURCE_TABLE_NOT_FOUND", 1);
        every_command_refuses(&rig, true, missing);
    }
}

/// A `columns:` key spelled in another case than its column, or naming no column, over a batch export and a change stream: check, doctor, plan and run give one refusal, and no part is written.
fn an_override_key_in_another_case_is_refused_by_every_command(kind: SourceType) {
    needs_source::<()>(kind);
    let other_case = |name: &str| {
        let upper = name.to_uppercase();
        if upper == name {
            name.to_lowercase()
        } else {
            upper
        }
    };
    const NO_COLUMN: &str = "columns: { no_such_column: string }";
    let refused = |rig: &Rig, batch: bool, code: &str| {
        every_command_refuses(rig, batch, Refused::by_code(code, 1));
        assert!(files_with_extension(&rig.out_dir(), "parquet").is_empty());
    };
    let another_case = "RIVET_CONFIG_COLUMN_OVERRIDE_CASE";
    let no_column = "RIVET_CONFIG_COLUMN_OVERRIDE_UNKNOWN";
    for baseline in [false, true] {
        let shape = |rig: Rig| match baseline {
            true => rig.cdc("initial: snapshot").export_line(NO_COLUMN),
            false => rig.export_line(NO_COLUMN),
        };
        let s = stream_with_column(kind, "oc_case", None, shape);
        refused(&s.rig, false, no_column);
    }
    let LiveSource::Sql(engine) = LiveSource::of(kind) else {
        for (key, code) in [(None, no_column), (Some(()), another_case)] {
            let (rig, id, _guard) = full_rig(kind, "oc_case", 3);
            let line = key.map(|()| format!("columns: {{ {}: string }}", other_case(&id)));
            refused(
                &rig.export_line(line.as_deref().unwrap_or(NO_COLUMN)),
                true,
                code,
            );
        }
        return;
    };
    let modes: [(&str, &[&str]); 3] = [
        ("full", &[]),
        ("incremental", &["cursor_column: id"]),
        ("chunked", &["chunk_column: id", "chunk_size: 2"]),
    ];
    let (table, _guard) = plain_table(engine, "oc_case");
    let delivered = if engine.folds_upper() { "V" } else { "v" };
    let line = format!("columns: {{ {}: int64 }}", other_case(delivered));
    for (mode, lines) in modes {
        for (columns, code) in [(line.as_str(), another_case), (NO_COLUMN, no_column)] {
            let rig = engine.staged(engine.rig(&table), mode, lines);
            refused(&rig.export_line(columns), true, code);
        }
    }
}

/// `rivet check` and `doctor` pass the config of `rig`.
fn check_passes(rig: &Rig) {
    for command in ["check", "doctor"] {
        let out = rig.cli(&[command]);
        assert!(out.status.success(), "{command}:\n{}", text(&out));
    }
}

/// A change stream over a state it cannot write, one over a prefix that holds a batch export's manifest, and a stream or an export into a bucket that does not exist: every command gives one refusal.
fn a_stream_with_no_place_to_store_is_refused_by_every_command(kind: SourceType) {
    let minio = needs_source_and_stream::<Minio>(kind);
    a_missing_bucket_is_refused(kind, &minio.url());
    let s = stream_with_column(kind, "oc_streamplace", None, |r| r);
    s.rig.run_ok();
    let locked = s.rig.read_only(Local::State);
    let unwritable = Refused::by_code("RIVET_STATE_NOT_WRITABLE", 1);
    s.rig
        .refused_before_the_run(false, SQLITE_STATE, unwritable);
    assert_refused(&s.rig.run_with_envs(SQLITE_STATE), unwritable);
    drop(locked);
    std::fs::write(
        s.rig.out_dir().join("manifest.json"),
        br#"{"manifest_version":1,"run_id":"prior-batch","mode":"batch","parts":[]}"#,
    )
    .unwrap();
    every_command_refuses(
        &s.rig,
        false,
        Refused::by_code("RIVET_DEST_PREFIX_MODE_MISMATCH", 5),
    );
}

/// A destination that names `{partition}` without `partition_by:`: check, doctor, plan and run give one refusal.
fn a_partition_token_without_partition_by_is_refused_by_every_command(kind: SourceType) {
    needs_source::<()>(kind);
    let (rig, _, _guard) = full_rig(kind, "oc_token", 3);
    every_command_accepts(&rig, 3);
    let out = rig.out_dir().join("day={partition}");
    every_command_refuses(
        &rig.dest_path(out),
        true,
        Refused::by_code("RIVET_PLAN_PARTITION_TOKEN_UNEXPANDED", 1),
    );
}

/// A change stream or an export into a bucket that does not exist: check, doctor, plan and run give one refusal, and check only warns about a store that refuses the credentials.
fn a_missing_bucket_is_refused(kind: SourceType, store: &str) {
    a_stream_into_a_missing_bucket_is_refused(kind, store);
    let bucket = unique_name("oc-nobucket").replace('_', "-");
    let (rig, _, _guard) = full_rig(kind, "oc_nobucket", 3);
    let rig = rig.dest_s3(&bucket, "p", store);
    run_into_a_missing_bucket(&rig, &bucket, true, MINIO_ENV);
    let denied = [MINIO_ENV[0], ("RIVET_TEST_MINIO_SK", "wrong")];
    let checked = rig.cli_env(&["check"], &denied);
    let said = text(&checked);
    assert!(
        checked.status.success() && said.contains("the destination could not be checked: "),
        "{said}"
    );
}

/// A change stream with a change to read, moved into a bucket that does not exist: check, doctor and run give one refusal and the checkpoint stays.
fn a_stream_into_a_missing_bucket_is_refused(kind: SourceType, store: &str) {
    let bucket = unique_name("oc-nobucket").replace('_', "-");
    let mut s = stream_with_column(kind, "oc_nobucketcdc", None, |r| r);
    s.rig.run_ok();
    s.insert(1);
    s.settle();
    let rig = s.rig.dest_s3(&bucket, "p", store);
    run_into_a_missing_bucket(&rig, &bucket, false, MINIO_ENV);
}

/// A change stream whose login lacks a right to read the log: check, doctor and run give one refusal, and pass once it is granted. Fix cell of #1943.
fn a_stream_its_login_may_not_read_is_refused_by_every_command(kind: SourceType) {
    each_missing_log_right(kind, &mut |right, rig, grant| {
        unreadable_until(right, rig, grant)
    });
    if kind == SourceType::Mssql {
        use crate::live_cdc_column_grants_mssql as grants;
        grants::a_computed_column_is_refused_without_its_formula_and_delivered_after_the_printed_grant();
        grants::a_computed_column_over_a_column_left_out_of_the_capture_is_refused();
    }
}

/// The stand entry of the logins of [`each_missing_log_right`], the scope they take it in, and what hands their streams to a judge.
type LogRights = (((&'static str, &'static str), Scope), fn(RightJudge<'_>));

/// The [`LogRights`] of the source `kind`.
fn log_rights(kind: SourceType) -> LogRights {
    let shared = (stream_entry(kind), Scope::ObjectsOnly);
    match kind {
        SourceType::Postgres => (shared, crate::live_cdc::a_stream_waits_for_each_right),
        SourceType::Mysql => (
            shared,
            crate::live_cdc_column_grants::a_stream_waits_for_each_right,
        ),
        SourceType::Mssql => (
            (stream_entry(kind), Scope::InTurn),
            crate::live_cdc_column_grants_mssql::a_stream_waits_for_each_right,
        ),
        #[cfg(not(feature = "oracle"))]
        SourceType::Oracle => unreachable!("the Oracle cell needs the `oracle` feature"),
        #[cfg(feature = "oracle")]
        SourceType::Oracle => (
            shared,
            crate::live_cdc_column_grants_oracle::a_stream_waits_for_each_right,
        ),
        SourceType::Mongo => (
            (
                (MongoAuthRs::NAME, MongoAuthRs::SERVICE),
                Scope::ObjectsOnly,
            ),
            crate::live_cdc_column_grants_mongo::a_stream_waits_for_each_right,
        ),
    }
}

/// The stand entry the logins of [`each_missing_log_right`] live on, and the scope they take it in.
pub(crate) fn log_right_entry(kind: SourceType) -> ((&'static str, &'static str), Scope) {
    log_rights(kind).0
}

/// Hands `judge` a change stream of the source `kind` per right to read the log that its login lacks.
pub(crate) fn each_missing_log_right(kind: SourceType, judge: RightJudge<'_>) {
    log_rights(kind).1(judge)
}

/// A stream over a column whose name is lower case and starts with an underscore delivers its changes.
fn a_stream_over_an_underscored_column_is_delivered(kind: SourceType) {
    needs_stream::<()>(kind);
    let mut s = stream_with_column(kind, "oc_undercol", Some("_x"), |r| r);
    s.rig.run_ok();
    let columns = format!("id, v, {}", sql(kind).quoted("_x"));
    s.sql(&insert_into(&s.table, &columns, "1, 1, 7"));
    s.settle();
    s.rig.run_ok();
    assert_eq!(parquet_rows(&s.rig.out_dir()), 1);
}

/// The CDC stream of the source `kind` a checkpoint row walks, `initial: snapshot` from its first run.
pub(crate) fn checkpoint_stream(kind: SourceType, tag: &str) -> CdcScenario {
    stream_with_column(kind, tag, None, |r| r.cdc("initial: snapshot"))
}

/// The CDC stream of the source `kind` over `(id, v)` and the BIGINT column `extra`, shaped by `shape` before its first run.
fn stream_with_column(
    kind: SourceType,
    tag: &str,
    extra: Option<&str>,
    shape: impl FnOnce(Rig) -> Rig,
) -> CdcScenario {
    let cols = |int: &str, engine: SqlEngine| {
        let extra = extra.map(|c| format!(", {} {int}", engine.quoted(c)));
        format!("id {int} PRIMARY KEY, v {int}{}", extra.unwrap_or_default())
    };
    match LiveSource::of(kind) {
        LiveSource::Sql(e @ SqlEngine::Pg) => {
            CdcScenario::pg_with(tag, &cols("BIGINT", e), |r, _| {
                let ckpt = r.checkpoint();
                shape(r).checkpoint_path(ckpt)
            })
        }
        LiveSource::Sql(e @ SqlEngine::Mysql) => {
            CdcScenario::mysql_with(tag, &cols("BIGINT", e), |r, _| shape(r))
        }
        LiveSource::Sql(e @ SqlEngine::Mssql) => {
            CdcScenario::mssql_with(tag, &cols("BIGINT", e), |r, _| shape(r))
        }
        #[cfg(feature = "oracle")]
        LiveSource::Sql(e @ SqlEngine::Oracle) => {
            CdcScenario::oracle_cols_with(tag, &cols("NUMBER(18)", e), |r, _| shape(r))
        }
        LiveSource::Mongo => CdcScenario::mongo_with(tag, |r, _| shape(r)),
    }
}

/// Run `other.yaml`, written beside the config of `rig`: the same stream and checkpoint under an export, a destination and (PostgreSQL) a slot of its own.
pub(crate) fn another_config_reads_the_checkpoint(rig: &Rig) -> Option<Slot> {
    let config = rig.config_path();
    let dir = config.parent().expect("the rig's directory").to_path_buf();
    let mine = std::fs::read_to_string(&config).expect("the rendered config");
    let name = rig.export_name().to_string();
    let out = rig.out_dir().display().to_string();
    let mut other = mine
        .replace(
            &format!("- name: {name}\n"),
            &format!("- name: {name}_other\n"),
        )
        .replace(
            &format!("path: \"{out}\""),
            &format!("path: \"{out}_other\""),
        );
    let slot = mine.split("slot: ").nth(1).map(|rest| {
        let slot = rest
            .split([',', '}', '\n', ' '])
            .next()
            .expect("the config names its slot")
            .to_string();
        let slot_other = unique_name("oc_ckshare_other_slot");
        other = other.replace(&format!("slot: {slot}"), &format!("slot: {slot_other}"));
        Slot::new(slot_other)
    });
    assert!(
        other.contains("_other\n") && other.contains(&format!("{out}_other")),
        "{other}"
    );
    std::fs::write(dir.join("other.yaml"), &other).unwrap();
    let first = run_rivet_in_dir(&dir, &["run", "--config", "other.yaml"], &[]);
    assert!(
        first.status.success(),
        "the other config reads first:\n{}",
        String::from_utf8_lossy(&first.stderr)
    );
    slot
}

/// RIVET_SOURCE_CDC_CHECKPOINT_SHARED on the source `kind`: a second config of the stream (its own export, destination and slot, one checkpoint) read the checkpoint first; this export is refused on every attempt, its own checkpoint or the other config deleted delivers, the shared file deleted does not.
fn a_checkpoint_another_config_reads_is_refused_and_walked_out(kind: SourceType) {
    needs_stream::<()>(kind);
    let mut s = checkpoint_stream(kind, "oc_ckshare");
    s.insert(1);
    s.settle();
    let config = s.rig.config_path();
    let dir = config.parent().expect("the rig's directory").to_path_buf();
    let _slot = another_config_reads_the_checkpoint(&s.rig);
    let other_cfg = dir.join("other.yaml");
    s.insert(2);
    s.settle();
    let own = dir.join("own.ckpt");
    let mut remedies = vec![Remedy::new(
        "Give this export a `cdc.checkpoint` of its own",
        Then::DeliversTheSource,
        move |r| {
            r.own_checkpoint(own);
        },
    )];
    // The in-place remedy is for an edited copy of the other config: on PostgreSQL the other
    // one reads its own slot here, so it is not this stream's copy and that remedy is not its.
    if _slot.is_none() {
        remedies.push(Remedy::new(
            "delete or rename that config",
            Then::DeliversTheSource,
            move |_| std::fs::remove_file(&other_cfg).expect("the other config goes"),
        ));
    }
    remedies.push(deletes_only_the_checkpoint(Then::Refuses(
        Refused::by_code("RIVET_SOURCE_CDC_CHECKPOINT_SHARED", 5),
    )));
    let shared = Refused::by_code("RIVET_SOURCE_CDC_CHECKPOINT_SHARED", 5);
    assert_refused(&s.rig.run(), shared);
    assert_eq!(
        refusals_recorded(&s.rig),
        1,
        "the refused stream is recorded"
    );
    s.rig
        .refuses_twice_and_walks_out(&["run"], &[], shared, remedies);
}

/// `rivet cdc` over the checkpoint a `mode: cdc` export owns is refused `RIVET_SOURCE_CDC_CHECKPOINT_SHARED` (exit 5) before it reads or acks a change, the checkpoint untouched, the file present or gone; the export then delivers every change.
fn cdc_command_is_refused_an_export_checkpoint(mut s: CdcScenario) {
    s.insert(1);
    s.settle();
    s.rig.run_ok();
    s.insert(2);
    s.settle();
    let ckpt = s.rig.checkpoint();
    let held = std::fs::read(&ckpt).expect("the export wrote its checkpoint");
    let refused = Refused::by_code("RIVET_SOURCE_CDC_CHECKPOINT_SHARED", 5);
    for _ in 0..2 {
        let out = s.rig.cli_cdc_raw(true, &[]);
        assert_refused(&out, refused);
        assert!(
            String::from_utf8_lossy(&out.stderr).contains("Nothing was read"),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(
            std::fs::read(&ckpt).expect("the checkpoint stays"),
            held,
            "the refused command left the export's position alone"
        );
    }
    s.rig.run_ok();
    std::fs::remove_file(&ckpt).expect("lose the checkpoint file");
    assert_refused(&s.rig.cli_cdc_raw(true, &[]), refused);
    assert!(!ckpt.exists(), "the refusal does not recreate the file");
}

/// The operator-contract row `rivet_cdc_command_on_an_export_checkpoint` on the source `kind`.
fn rivet_cdc_is_refused_the_checkpoint_an_export_owns(kind: SourceType) {
    needs_stream::<()>(kind);
    match LiveSource::of(kind) {
        LiveSource::Sql(SqlEngine::Pg) => {
            cdc_command_is_refused_an_export_checkpoint(CdcScenario::pg_with(
                "oc_ckcmd",
                "id BIGINT PRIMARY KEY, v BIGINT",
                |r, _| {
                    let ckpt = r.checkpoint();
                    r.cdc("initial: snapshot").checkpoint_path(ckpt)
                },
            ));
        }
        LiveSource::Sql(SqlEngine::Mysql) => {
            cdc_command_is_refused_an_export_checkpoint(CdcScenario::mysql_with(
                "oc_ckcmd",
                "id BIGINT PRIMARY KEY, v BIGINT",
                |r, _| r.cdc("initial: snapshot"),
            ));
        }
        LiveSource::Sql(SqlEngine::Mssql) => {
            cdc_command_is_refused_an_export_checkpoint(CdcScenario::mssql_with(
                "oc_ckcmd",
                "id BIGINT PRIMARY KEY, v BIGINT",
                |r, _| r.cdc("initial: snapshot"),
            ));
        }
        #[cfg(feature = "oracle")]
        LiveSource::Sql(SqlEngine::Oracle) => {
            cdc_command_is_refused_an_export_checkpoint(CdcScenario::oracle_with(
                "oc_ckcmd",
                |r, _| r.cdc("initial: snapshot"),
            ));
        }
        LiveSource::Mongo => {
            cdc_command_is_refused_an_export_checkpoint(CdcScenario::mongo_with(
                "oc_ckcmd",
                |r, _| r.cdc("initial: snapshot"),
            ));
        }
    }
}

/// RESULTS 17 (PostgreSQL): a slot dropped under a baselined stream is refused as `RIVET_SOURCE_CDC_LOG_GAP` (exit 5); the re-baseline delivers the source.
fn pg_dropped_slot_is_refused_by_code(after_a_changes_run: bool) {
    let slot = unique_name("oc_slotgone_slot");
    let _slot = Slot::new(slot.clone());
    let table = unique_name("oc_slotgone");
    let mut pg = postgres::Client::connect(postgres_cdc_url(), postgres::NoTls)
        .expect("connect postgres-cdc");
    pg.batch_execute(&format!("CREATE TABLE {table} (id BIGINT PRIMARY KEY, v BIGINT); INSERT INTO {table} VALUES (1, 1), (2, 2)"))
        .unwrap();
    let _table = PgCdcTable(table.clone());
    let mut rig = Rig::pg_cdc(&table, &slot).cdc("initial: snapshot");
    rig.run_ok();
    if after_a_changes_run {
        pg.batch_execute(&format!("INSERT INTO {table} VALUES (3, 3)"))
            .unwrap();
        rig.run_ok();
    }
    pg.batch_execute(&format!("INSERT INTO {table} VALUES (4, 4)"))
        .unwrap();
    pg.execute("SELECT pg_drop_replication_slot($1)", &[&slot])
        .expect("drop the cell's own slot");
    rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        Refused::by_code("RIVET_SOURCE_CDC_LOG_GAP", 5),
        vec![
            deletes_only_the_checkpoint(Then::Refuses(Refused::by_code(LOG_GAP, 5))),
            rebaseline(true),
        ],
    );
}

/// The slot the rig's config names.
fn slot_of(rig: &Rig) -> String {
    let yaml = std::fs::read_to_string(rig.config_path()).expect("the rendered config");
    yaml.split("slot: ")
        .nth(1)
        .and_then(|rest| rest.split([',', '}', '\n', ' ']).next())
        .expect("fixture: the config names its slot")
        .to_string()
}

/// Move the slot named in the rig's config to the server's current WAL position.
fn advance_the_slot(rig: &mut Rig) {
    let slot = slot_of(rig);
    postgres::Client::connect(rig.cdc_source_url(), postgres::NoTls)
        .expect("connect postgres-cdc")
        .execute(
            "SELECT pg_replication_slot_advance($1, pg_current_wal_lsn())",
            &[&slot],
        )
        .expect("advance the cell's own slot");
}

/// A PostgreSQL stream not run yet, on a `test_decoding` slot, or with no slot, so its first run makes the slot and the publication.
fn pg_on_its_own_slot(tag: &str, text: bool) -> CdcScenario {
    let s = CdcScenario::pg_with(tag, "id BIGINT PRIMARY KEY, v BIGINT", |r, _| r);
    if text {
        return s.on_text_slot();
    }
    drop(Slot::new(slot_of(&s.rig)));
    s
}

/// On a `pgoutput` slot `rivet state accept` is refused as the run is; then the slot is dropped, as the refusal says.
fn drop_the_slot_accept_cannot_keep(rig: &mut Rig) {
    let kept = rig.cli(&["state", "accept", "--export", rig.export_name()]);
    assert_refused(&kept, TRUNCATED);
    let slot = slot_of(rig);
    postgres::Client::connect(postgres_cdc_url(), postgres::NoTls)
        .expect("connect postgres-cdc")
        .execute("SELECT pg_drop_replication_slot($1)", &[&slot])
        .expect("drop the cell's own slot");
}

/// Drops a table on the postgres-cdc stand.
struct PgCdcTable(String);

impl Drop for PgCdcTable {
    fn drop(&mut self) {
        if let Ok(mut c) = postgres::Client::connect(postgres_cdc_url(), postgres::NoTls) {
            let _ = c.batch_execute(&format!("DROP TABLE IF EXISTS {}", self.0));
        }
    }
}

// (e) advice parity

const PLAN_UNREADABLE: Refused<'_> = Refused::by_code("RIVET_PLAN_SOURCE_UNREADABLE", 1);
const TABLE_NOT_FOUND: Refused<'_> = Refused::by_code("RIVET_SOURCE_TABLE_NOT_FOUND", 1);
const COLLECTION_NOT_FOUND: Refused<'_> = Refused::by_code("RIVET_SOURCE_COLLECTION_NOT_FOUND", 1);

/// RESULTS 10: `plan` over a table that does not exist is refused as `RIVET_SOURCE_TABLE_NOT_FOUND` by the planning `run` executes, and seals no artifact.
fn plan_on_a_missing_table(engine: SqlEngine) {
    engine.alive();
    plan_refused_and_unsealed(engine.rig(&unique_name("oc_absent")), TABLE_NOT_FOUND);
}

/// RESULTS 10 (hand sweep): `plan` with a password the source refuses fails by code and seals no artifact.
fn plan_with_a_wrong_password(engine: SqlEngine) {
    let (table, _guard) = id_v_table(engine, "oc_planpw", 3);
    let url = with_password(engine.url(), "not_the_password");
    plan_refused_and_unsealed(engine.rig(&table).source_url(&url), PLAN_UNREADABLE);
}

/// `url` with its password replaced, as the user `rivet` where it names none.
fn with_password(url: &str, password: &str) -> String {
    let (scheme, rest) = url.split_once("://").expect("a URL");
    let (userinfo, host) = rest.rsplit_once('@').unwrap_or(("rivet", rest));
    let user = userinfo.split_once(':').map_or(userinfo, |(u, _)| u);
    format!("{scheme}://{user}:{password}@{host}")
}

/// `plan` over a source it cannot read ends as the refusal `want` and writes no plan file.
fn plan_refused_and_unsealed(rig: Rig, want: Refused<'_>) {
    let dir = tempfile::tempdir().unwrap();
    let plan = dir.path().join("plan.json");
    let out = rig.plan_json_env(&plan, &[], &[]);
    assert!(
        !out.status.success() && !plan.exists(),
        "`plan` over a source it cannot read exited {} and {} the artifact\n{}",
        out.status
            .code()
            .map_or("on a signal".to_string(), |c| c.to_string()),
        if plan.exists() {
            "sealed"
        } else {
            "did not seal"
        },
        text(&out)
    );
    assert_refused(&out, want);
}

/// Mac report E: `doctor` is not green for a CDC export on a server whose `wal_level` the run refuses.
fn doctor_agrees_on_a_server_without_logical_wal() {
    needs::<(Postgres, PostgresCdc)>();
    let (table, _guard) = SqlEngine::Pg.table("oc_nowal");
    let slot = unique_name("oc_nowal_slot");
    let _slot = Slot::new(slot.clone());
    let rig = Rig::pg_cdc(&table, &slot).source_url(postgres_url());
    let run = rig
        .run_after(&["doctor", "--json"], &[], Pairing::GreenOnly)
        .run;
    assert!(
        !run.status.success(),
        "fixture: the batch stand runs wal_level=replica, which CDC refuses"
    );
}

// (f) single rows

/// RESULTS 9: a `RIVET_STATE_URL` rivet cannot use is refused, not replaced by a SQLite file beside the config.
fn unusable_state_url(engine: SqlEngine) {
    let (table, _guard) = id_v_table(engine, "oc_stateurl", 10);
    unusable_state_url_on(engine.rig(&table), None);
}

/// Refuse the typo twice, then each remedy: unset it, and (with a state server) the corrected URL.
fn unusable_state_url_on(mut rig: Rig, corrected: Option<&str>) {
    let mut remedies = vec![
        Remedy::new(
            "unset it to keep the state in `.rivet_state.db` beside the config",
            Then::DeliversTheSource,
            |_| {},
        )
        .rerun_env(&[]),
    ];
    if let Some(url) = corrected {
        remedies.push(
            Remedy::new(
                "Set RIVET_STATE_URL to a `postgres://` or `postgresql://` URL",
                Then::DeliversTheSource,
                |_| {},
            )
            .rerun_env(&[("RIVET_STATE_URL", url)]),
        );
    }
    rig.refuses_twice_then(
        &["run"],
        &[(
            "RIVET_STATE_URL",
            "postgre://rivet:rivet@127.0.0.1:5433/rivet_nope",
        )],
        Refused::by_code("RIVET_STATE_URL_SCHEME_UNSUPPORTED", 1),
        remedies,
    );
}

// round two: the rows round one left as gaps

/// RESULTS 11 on MongoDB: a resumable paged export beside its own live run.
fn mongo_second_run_beside_a_live_resumable_one() {
    let (url, _m, _guard) = mongo_db("oc_live", MONGO_SLOW);
    let rig = Rig::mongo_batch("t")
        .source_url(&url)
        .mongo("page_size: 500, resume: true");
    second_run_beside(rig, usize::try_from(MONGO_SLOW).unwrap());
}

/// RESULTS 12 on MongoDB: `--resume` over a complete paged snapshot names `--force`, and `--resume --force` runs as a plain run does; `resume: true` makes the export a cursor (ADR-0041 owner decision 7).
fn mongo_resume_force() {
    let (url, _m, _guard) = mongo_db("oc_resume", ROWS);
    resume_force_on(
        Rig::mongo_batch("t")
            .source_url(&url)
            .mongo("page_size: 10"),
    );
}

/// The earlier night's finding: range chunking takes an Oracle `NUMBER(19)` primary key (scale 0) as an integer key, and refuses a value past i64.
#[cfg(feature = "oracle")]
fn oracle_range_chunking_takes_a_number_19_key() {
    let (table, _guard) = id_v_table(SqlEngine::Oracle, "oc_n19", ROWS);
    let out = range_checkpoint_rig(SqlEngine::Oracle, &table).run();
    assert!(
        out.status.success(),
        "range chunking refused an Oracle NUMBER(19) integer key (exit {:?})\n{}",
        out.status.code(),
        text(&out)
    );
    SqlEngine::Oracle.exec(&format!(
        "INSERT INTO {table} (\"id\", \"v\") VALUES (9999999999999999999, 0)"
    ));
    let past = range_checkpoint_rig(SqlEngine::Oracle, &table).run();
    assert!(
        !past.status.success() && text(&past).contains("within the 64-bit range"),
        "a NUMBER(19) key past the 64-bit range is refused, not sliced\n{}",
        text(&past)
    );
}

/// A `mode: chunked` config (chunk_size 4) the planner refuses over 10 rows, run over 3 rows first, the row estimate refreshed both times: one config gets one verdict whatever the estimate, so the small table is refused too.
fn chunked_config_verdict_ignores_the_row_estimate(
    engine: SqlEngine,
    key: &str,
    lines: &[&str],
    refusal: &str,
) {
    engine.alive();
    let (id, amount, int) = (engine.col("id"), engine.col("amount"), engine.int64());
    let columns = format!("{id} {int} {key}, {amount} DECIMAL(10,2) NOT NULL");
    let (table, _guard) = engine.create("oc_estimate", &columns);
    let grow = |ids: std::ops::RangeInclusive<i64>| {
        let rows: Vec<String> = ids.map(|g| format!("({g}, {g}.50)")).collect();
        engine.exec(&format!(
            "INSERT INTO {table} ({id}, {amount}) VALUES {}",
            rows.join(", ")
        ));
        engine.refresh_row_estimate(&table);
    };
    let rig = lines
        .iter()
        .fold(engine.rig(&table).mode("chunked"), |r, l| r.export_line(l));

    grow(1..=3);
    let small = rig.run();
    let delivered = parquet_rows(&rig.out_dir());
    grow(4..=10);
    let large = rig.run();
    assert!(
        !large.status.success() && text(&large).contains(refusal),
        "over 10 rows the config is refused (`{refusal}`):\n{}",
        text(&large)
    );
    assert!(
        !small.status.success() && text(&small).contains(refusal),
        "the config refused over 10 rows (`{refusal}`) ran over 3 rows: exit {:?}, {delivered} rows delivered",
        small.status.code()
    );
}

/// [`chunked_config_verdict_ignores_the_row_estimate`] with a DECIMAL `chunk_column`, which range chunking cannot slice.
fn decimal_chunk_column_verdict(engine: SqlEngine) {
    chunked_config_verdict_ignores_the_row_estimate(
        engine,
        "PRIMARY KEY",
        &["chunk_column: amount", "chunk_size: 4"],
        "is not an integer-family column",
    );
}

/// [`chunked_config_verdict_ignores_the_row_estimate`] with no `chunk_column` over a table that has no key to page by.
fn keyless_table_verdict(engine: SqlEngine) {
    chunked_config_verdict_ignores_the_row_estimate(
        engine,
        "NOT NULL",
        &["chunk_size: 4"],
        "chunked mode found no safe shape",
    );
}

/// Documents enough that a MongoDB read (which `tuning.throttle_ms` does not slow) outlives the start of a second run.
const MONGO_SLOW: i64 = 300_000;

const LOG_GAP: &str = "RIVET_SOURCE_CDC_LOG_GAP";
const CDC_PREREQUISITE: &str = "RIVET_SOURCE_CDC_PREREQUISITE";

/// SQL Server: the change table cleaned past the checkpoint (what retention does) is refused as a log gap, pinned checkpoint or not.
fn mssql_cleanup_past_the_checkpoint(after_a_changes_run: bool) {
    let mut s = CdcScenario::mssql_with("oc_gap", "id BIGINT PRIMARY KEY, v BIGINT", |r, _| {
        r.cdc("initial: snapshot")
    });
    s.insert(1);
    s.settle();
    s.rig.run_ok();
    if after_a_changes_run {
        s.insert(2);
        s.settle();
        s.rig.run_ok();
    }
    s.update(1);
    s.insert(3);
    s.settle();
    mssql_cdc_exec(&format!(
        "DECLARE @lw binary(10) = sys.fn_cdc_get_max_lsn(); \
         EXEC sys.sp_cdc_cleanup_change_table @capture_instance = N'dbo_{}', \
         @low_water_mark = @lw, @threshold = 5000;",
        s.table
    ));
    s.rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        Refused::by_code(LOG_GAP, 5),
        vec![
            deletes_only_the_checkpoint(Then::Refuses(CHECKPOINT_INVALID)),
            rebaseline(true),
        ],
    );
}

/// A single-node replica set in its own container with the smallest oplog the server accepts (990 MB), removed on drop.
struct ThrowawayReplicaSet {
    container: String,
    port: u16,
}

impl ThrowawayReplicaSet {
    fn docker(args: &[&str]) -> std::process::Output {
        std::process::Command::new("docker")
            .args(args)
            .output()
            .expect("docker on PATH")
    }

    fn start() -> Self {
        let container = unique_name("rivet_oc_oplog");
        let image = format!(
            "mongo:{}",
            std::env::var("MONGO_VERSION").unwrap_or_else(|_| "7".into())
        );
        let run = Self::docker(&[
            "run",
            "-d",
            "--rm",
            "--name",
            &container,
            "-p",
            "127.0.0.1::27017",
            &image,
            "--replSet",
            "rs0",
            "--oplogSize",
            "990",
            "--bind_ip_all",
        ]);
        assert!(
            run.status.success(),
            "fixture: docker run {image}:\n{}",
            text(&run)
        );
        let mut rs = Self { container, port: 0 };
        let mapped = text(&Self::docker(&["port", &rs.container, "27017/tcp"]));
        rs.port = mapped
            .lines()
            .find_map(|l| l.trim().rsplit_once(':')?.1.parse().ok())
            .unwrap_or_else(|| panic!("fixture: no mapped port in `{mapped}`"));
        let t0 = std::time::Instant::now();
        while !rs
            .mongosh("try { rs.initiate({_id: 'rs0', members: [{_id: 0, host: '127.0.0.1:27017'}]}) } catch (e) {}; print(db.hello().isWritablePrimary)")
            .contains("true")
        {
            assert!(
                t0.elapsed().as_secs() < 90,
                "fixture: the throwaway replica set never elected a primary"
            );
            std::thread::sleep(std::time::Duration::from_millis(500));
        }
        rs
    }

    /// Evaluate `js` in the container's `mongosh`; stdout and stderr together.
    fn mongosh(&self, js: &str) -> String {
        text(&Self::docker(&[
            "exec",
            &self.container,
            "mongosh",
            "--quiet",
            "--eval",
            js,
        ]))
    }

    /// Write more than one oplog of filler and keep writing (the server truncates nothing newer than its last checkpoint, and only as a later write closes a truncate marker) until the oplog no longer holds anything as old as this call; `halfway` runs with the filler half written.
    fn roll_the_oplog(&self, halfway: &dyn Fn()) {
        let before: i64 = self
            .mongosh("print(db.hello().operationTime.t)")
            .trim()
            .parse()
            .expect("fixture: the server's operationTime");
        std::thread::sleep(std::time::Duration::from_secs(2));
        let fill = || {
            let said = self.mongosh(
                "const f = db.getSiblingDB('oc_filler').f; const p = 'x'.repeat(15 * 1024 * 1024); \
                 for (let i = 0; i < 40; i++) { f.insertOne({p}); } db.getSiblingDB('oc_filler').dropDatabase(); print('filled')",
            );
            assert!(said.contains("filled"), "fixture: filler writes:\n{said}");
        };
        fill();
        halfway();
        fill();
        let t0 = std::time::Instant::now();
        loop {
            let first = self.mongosh(
                "const f = db.getSiblingDB('oc_filler').f; const p = 'x'.repeat(15 * 1024 * 1024); \
                 for (let i = 0; i < 5; i++) { f.insertOne({p}); } f.drop(); \
                 print(db.getSiblingDB('local').oplog.rs.find().sort({$natural: 1}).limit(1).next().ts.t)",
            );
            if first.trim().parse::<i64>().is_ok_and(|t| t > before) {
                return;
            }
            assert!(
                t0.elapsed().as_secs() < 240,
                "fixture: more than 1.2 GB of writes did not roll a 990 MB oplog: its first entry is at {first}, the checkpoint at {before}"
            );
            std::thread::sleep(std::time::Duration::from_secs(5));
        }
    }
}

impl Drop for ThrowawayReplicaSet {
    fn drop(&mut self) {
        let _ = Self::docker(&["rm", "-f", "-v", &self.container]);
    }
}

/// One run of `files` and one `rivet cdc` to stdout of `printed`, a second reader of the same stream with a checkpoint of its own, which prints `changes` changes.
fn both_outputs_drain(files: &Rig, printed: &Rig, changes: usize) {
    files.run_ok();
    let lines = printed.cli_cdc_ndjson(true);
    assert_eq!(
        lines.len(),
        changes,
        "`rivet cdc` to stdout printed {lines:?}"
    );
}

/// A continuous run of `open` over a table with one waiting change and then silence, while `elsewhere` keeps writing to another table, ends by itself, writes that change and moves its checkpoint. The position it moved to.
fn a_continuous_run_ends_over_a_silent_table(open: &Rig, mut elsewhere: impl FnMut()) -> String {
    let at = || std::fs::read_to_string(open.checkpoint()).expect("a checkpoint");
    let parts = || {
        crate::common::files_under(&open.out_dir())
            .iter()
            .filter(|p| p.extension().is_some_and(|e| e == "parquet"))
            .count()
    };
    let (before, baseline) = (at(), parts());
    let mut live = open.spawn_mid_run(&[], |_| true);
    let t0 = std::time::Instant::now();
    let ended = loop {
        if let Some(status) = live.try_wait().unwrap() {
            break status;
        }
        if t0.elapsed().as_secs() > 120 {
            live.kill().unwrap();
            panic!("a continuous run over a silent table did not end; checkpoint {before}");
        }
        elsewhere();
        std::thread::sleep(std::time::Duration::from_millis(50));
    };
    assert!(ended.success(), "silence is not a failure: {ended}");
    assert_eq!(parts(), baseline + 1, "the change it read is written");
    assert_ne!(at(), before, "past the log it read");
    at()
}

/// A reader pinned where a continuous run ended prints the one change written after it.
fn resumes_with_one_change(reader: Rig) {
    let position = std::fs::read_to_string(reader.checkpoint()).unwrap();
    assert_eq!(reader.cli_cdc_ndjson(true).len(), 1, "after {position}");
}

/// `rig` with a baseline first, reading a replica set the cell starts itself.
fn on_a_replica_set_of_its_own(rig: Rig) -> Rig {
    rig.cdc("initial: snapshot")
}

/// MongoDB: the oplog rolled past the resume token is refused as a log gap; rolled past an older token, with a run in between, it is not. Server-wide, hence on a replica set of the cell's own.
pub(crate) fn mongo_oplog_rolled_past_the_checkpoint(after_a_changes_run: bool) {
    let rs = ThrowawayReplicaSet::start();
    let mut s = CdcScenario::mongo_on(rs.port, "oc_gap", |r, _| r.cdc("initial: snapshot"));
    s.insert(1);
    s.rig.run_ok();
    if after_a_changes_run {
        let printed = Rig::mongo_cdc(s.rig.cdc_table()).source_url(s.rig.cdc_source_url());
        let reader = || Rig::mongo_cdc(s.rig.cdc_table()).source_url(s.rig.cdc_source_url());
        let mut open = on_a_replica_set_of_its_own(reader());
        let resumed = reader();
        open.run_ok();
        open.replace_cdc_line("until_current", "until_current: false");
        both_outputs_drain(&s.rig, &printed, 0);
        s.insert(2);
        both_outputs_drain(&s.rig, &printed, 1);
        let next = std::cell::RefCell::new(&mut s);
        rs.roll_the_oplog(&|| {
            both_outputs_drain(&next.borrow().rig, &printed, 0);
            let mut tick = 0;
            let path = open.cdc_source_url().rsplit('/').next().unwrap();
            let other = MongoTest::connect(rs.port, path.split('?').next().unwrap());
            let at = a_continuous_run_ends_over_a_silent_table(&open, || {
                tick += 1;
                other.append_int_id("oc_busy", tick, 1);
            });
            resumed.pin_checkpoint_here(&at);
            next.borrow_mut().insert(4);
        });
        resumes_with_one_change(resumed);
        both_outputs_drain(&s.rig, &printed, 1);
    }
    s.update(1);
    s.insert(3);
    rs.roll_the_oplog(&|| ());
    let said = s.rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        Refused::by_code(LOG_GAP, 5),
        vec![
            deletes_only_the_checkpoint(Then::Refuses(CHECKPOINT_INVALID)),
            rebaseline(true),
        ],
    );
    assert!(
        said.contains(REBASELINE_REMEDY) && !said.contains("change streams require a replica set"),
        "the refusal names the re-baseline and not a setup cause:\n{said}"
    );
    assert_eq!(
        parquet_rows(&s.rig.out_dir().join("snapshot")),
        if after_a_changes_run { 4 } else { 2 },
        "the re-baseline run delivered every document the source holds"
    );
}

const REPLICA_PRIMARY: &str = "mysql://root:rivet@127.0.0.1:3308/rivet";
const REPLICA_ROOT: &str = "mysql://root:rivet@127.0.0.1:3309/rivet";
const REPLICA_RIVET: &str = "mysql://rivet:rivet@127.0.0.1:3309/rivet";
const REPLICA_NOLOG_RIVET: &str = "mysql://rivet:rivet@127.0.0.1:3310/rivet";

/// Drops a table on the replica stand's primary (the drop replicates).
struct ReplicatedTable(String);

impl Drop for ReplicatedTable {
    fn drop(&mut self) {
        use mysql::prelude::Queryable as _;
        if let Ok(mut c) = mysql::Conn::new(REPLICA_PRIMARY) {
            let _ = c.query_drop(format!("DROP TABLE IF EXISTS {}", self.0));
        }
    }
}

/// RESULTS 17 (MySQL): the binlogs purged past the checkpoint are refused as a log gap; ones a run read to the end first are not. Server-wide on the replica (:3309), hence serial.
fn mysql_binlogs_purged_past_the_checkpoint(after_a_changes_run: bool) {
    use mysql::prelude::Queryable as _;
    let mut p = mysql::Conn::new(REPLICA_PRIMARY).expect("connect mysql-primary :3308");
    let mut r = mysql::Conn::new(REPLICA_ROOT).expect("connect mysql-replica :3309");
    let running: Option<mysql::Row> = r.query_first("SHOW REPLICA STATUS").unwrap();
    let io: Option<String> = running.and_then(|row| row.get("Replica_SQL_Running"));
    if io.as_deref() != Some("Yes") {
        crate::live_cdc_replica::ensure_replication();
    }
    let table = unique_name("oc_purge");
    let tables = [table.clone(), format!("{table}_busy")].map(ReplicatedTable);
    for ReplicatedTable(name) in &tables {
        p.query_drop(format!(
            "CREATE TABLE {name} (id BIGINT PRIMARY KEY, v BIGINT)"
        ))
        .unwrap();
    }
    let mut seen = 0;
    let mut write = |p: &mut mysql::Conn, r: &mut mysql::Conn, id: i64| {
        p.query_drop(format!("INSERT INTO {table} VALUES ({id}, {id})"))
            .unwrap();
        seen += 1;
        let q = format!("SELECT COUNT(*) FROM {table}");
        let t0 = std::time::Instant::now();
        while r.query_first::<i64, _>(&q).ok().flatten() != Some(seen) {
            assert!(
                t0.elapsed().as_secs() < 30,
                "fixture: the replica never held row {id}"
            );
            std::thread::sleep(std::time::Duration::from_millis(200));
        }
    };
    write(&mut p, &mut r, 1);
    let mut rig = Rig::mysql_cdc(&table)
        .source_url(REPLICA_RIVET)
        .cdc("initial: snapshot");
    rig.run_ok();
    let purge = |r: &mut mysql::Conn, between: &mut dyn FnMut(&mut mysql::Conn)| {
        r.query_drop("FLUSH BINARY LOGS").unwrap();
        between(r);
        let last: mysql::Row = r.query_first("SHOW MASTER STATUS").unwrap().unwrap();
        let file: String = last.get(0).unwrap();
        r.query_drop(format!("PURGE BINARY LOGS TO '{file}'"))
            .unwrap();
    };
    if after_a_changes_run {
        let printed = Rig::mysql_cdc(&table).source_url(REPLICA_RIVET);
        let drain = |changes| both_outputs_drain(&rig, &printed, changes);
        let mut open = Rig::mysql_cdc(&table)
            .source_url(REPLICA_RIVET)
            .cdc("initial: snapshot")
            .cdc("max_events: 2");
        open.run_ok();
        open.replace_cdc_line("until_current", "until_current: false");
        drain(0);
        write(&mut p, &mut r, 2);
        drain(1);
        let resumed = Rig::mysql_cdc(&table).source_url(REPLICA_RIVET);
        purge(&mut r, &mut |r| {
            drain(0);
            let mut other = mysql::Conn::new(REPLICA_PRIMARY).unwrap();
            let mut tick = 0;
            let at = a_continuous_run_ends_over_a_silent_table(&open, || {
                tick += 1;
                other
                    .query_drop(format!("REPLACE INTO {} VALUES (1, {tick})", tables[1].0))
                    .unwrap();
            });
            resumed.pin_checkpoint_here(&at);
            write(&mut p, r, 4);
        });
        resumes_with_one_change(resumed);
        drain(1);
    }
    write(&mut p, &mut r, 3);
    purge(&mut r, &mut |_| ());
    rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        Refused::by_code("RIVET_SOURCE_CDC_LOG_GAP", 5),
        vec![
            deletes_only_the_checkpoint(Then::Refuses(CHECKPOINT_INVALID)),
            rebaseline(true),
        ],
    );
}

/// Both reports, E/I: `doctor` is not green for a CDC export whose prerequisite the run then refuses.
fn doctor_agrees_where_the_stream_is_refused(rig: Rig) {
    let run = rig
        .run_after(&["doctor", "--json"], &[], Pairing::GreenOnly)
        .run;
    assert!(
        !run.status.success(),
        "fixture: the stream lacks its prerequisite, so the run refuses"
    );
}

/// RESULTS 16: three `rivet cdc` drains to stdout over one stream emit three changes once, not on every run.
fn cdc_stdout_emits_each_change_once(mut s: CdcScenario) {
    let anchor = s.rig.cli_cdc_ndjson(true);
    assert_eq!(
        anchor.len(),
        0,
        "fixture: nothing changed before the anchor run"
    );
    for id in 1..=3 {
        s.insert(id);
    }
    s.settle();
    let drains: Vec<usize> = (0..3).map(|_| s.rig.cli_cdc_ndjson(true).len()).collect();
    assert_eq!(
        drains,
        [3, 0, 0],
        "three `rivet cdc` runs to stdout over three changes emitted {drains:?} events"
    );
}

/// `rivet init --mode <mode>` over `table`: the config it wrote, of that mode.
fn init_config(url: &str, table: &str, mode: &str) -> InitConfig {
    let cfg = InitConfig::generate(url, &["--table", table, "--mode", mode]);
    assert!(
        cfg.init.status.success(),
        "`rivet init --mode {mode}` failed (exit {:?})\n{}",
        cfg.init.status.code(),
        text(&cfg.init)
    );
    assert!(
        cfg.yaml().contains(&format!("mode: {mode}")),
        "fixture: `rivet init --mode {mode}` wrote an export of that mode\n{}",
        cfg.yaml()
    );
    cfg
}

/// The generated config runs as written, and `check` over it agrees with that run; the default oracle grades what it delivered.
fn generated_config_runs(cfg: &InitConfig) {
    let out = cfg.run_after(&["check"], &[], Pairing::SameRefusal).run;
    assert!(
        out.status.success(),
        "the config `rivet init` wrote does not run (exit {:?})\n{}\n--- config ---\n{}",
        out.status.code(),
        text(&out),
        cfg.yaml()
    );
}

/// RESULTS 19 and the sweep's general row: the config `rivet init --mode <mode>` writes for `table` runs as written.
fn init_config_runs(url: &str, table: &str, mode: &str) {
    generated_config_runs(&init_config(url, table, mode));
}

/// [`init_config_runs`] over the standard table of a batch engine.
fn init_batch_config_runs(engine: SqlEngine, mode: &str) {
    engine.alive();
    let (table, _guard) = engine.table("oc_init");
    engine.insert(&table, 1..=20, 120, Some(5));
    init_config_runs(engine.url(), &table, mode);
}

/// RESULTS 20: `check` names the strategy `run` then uses for `mode: chunked` with no chunk column.
fn check_names_the_strategy_run_uses(engine: SqlEngine) {
    let (table, _guard) = range_table(engine, "oc_nochunk", ROWS);
    // The table fits one default chunk: the planner may run it as one unchunked pass.
    let (check, chunk_parts) = check_then_run(engine.rig(&table).mode("chunked"));
    assert_eq!(
        check.contains("Strategy: chunked("),
        chunk_parts > 0,
        "`check` said `Strategy: chunked` and `run` exported {ROWS} rows as one unchunked part, or the reverse ({chunk_parts} chunk part(s))\n{check}"
    );
    assert!(
        !check.contains("column: ?"),
        "`check` names the column the run ranges on\n{check}"
    );
    // Eight chunks of five rows: the planner range-chunks on the primary key it resolved.
    let (check, chunk_parts) = check_then_run(
        engine
            .rig(&table)
            .mode("chunked")
            .export_line("chunk_size: 5"),
    );
    let key = check
        .split_once("Strategy: chunked(")
        .and_then(|(_, rest)| rest.split_once(", size=5)"))
        .map(|(key, _)| key.to_string())
        .unwrap_or_default();
    assert!(
        key.eq_ignore_ascii_case("id")
            && check.contains(&format!("Mode: chunked (column: {key}, size: 5)")),
        "`check` names the range chunking the run uses, on the primary key, in both lines\n{check}"
    );
    assert_eq!(chunk_parts, 8, "the run writes one part per chunk of five");
}

/// RESULTS 20 (stale estimate): `mode: chunked` over a table whose catalog estimate is stale and below `chunk_size` is still range-chunked by `check` and by `run`.
fn a_stale_low_estimate_does_not_run_chunked_as_one_pass(kind: SourceType) {
    let engine = sql(kind);
    let (table, _guard) = keyed_table_with_stale_estimate(engine, "oc_staleest", 5, ROWS);
    let (check, chunk_parts) = check_then_run(
        engine
            .rig(&table)
            .mode("chunked")
            .export_line("chunk_size: 5"),
    );
    if !matches!(engine, SqlEngine::Mysql | SqlEngine::Mssql) {
        assert!(
            check.contains("Row estimate: ~5 "),
            "fixture: the catalog still estimates the five rows it was analyzed over\n{check}"
        );
    }
    assert!(
        check.contains("Strategy: chunked(") && !check.contains("Strategy: full-scan"),
        "`check` names the range chunking for a table of {ROWS} rows and chunk_size 5\n{check}"
    );
    assert_eq!(
        chunk_parts, 8,
        "the run writes one part per chunk of five, whatever the catalog estimated\n{check}"
    );
}

/// An `(id, v)` table of `ids 1..=n` whose catalog estimate stays at the `analyzed` rows it was last analyzed over.
fn keyed_table_with_stale_estimate(
    engine: SqlEngine,
    tag: &str,
    analyzed: i64,
    n: i64,
) -> (String, Box<dyn std::any::Any>) {
    engine.alive();
    let (id, v, int) = (engine.col("id"), engine.col("v"), engine.int64());
    let key = if engine.folds_upper() {
        "NUMBER(18)"
    } else {
        int
    };
    let (table, guard) = engine.create(tag, &format!("{id} {key} PRIMARY KEY, {v} {int} NOT NULL"));
    match engine {
        SqlEngine::Mysql => engine.exec(&format!("ALTER TABLE {table} STATS_AUTO_RECALC = 0")),
        SqlEngine::Pg => engine.exec(&format!(
            "ALTER TABLE {table} SET (autovacuum_enabled = false)"
        )),
        SqlEngine::Mssql => {}
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => {}
    }
    insert_ids(engine, &table, 1..=analyzed);
    engine.refresh_row_estimate(&table);
    insert_ids(engine, &table, analyzed + 1..=n);
    (table, guard)
}

/// What `check` printed for `rig`, then how many range-chunk parts its `run` wrote (0 for one unchunked pass).
fn check_then_run(rig: Rig) -> (String, usize) {
    let c = rig.run_after(&["check"], &[], Pairing::SameRefusal);
    let check = text(&c.preflight);
    assert!(
        c.run.status.success(),
        "`run` after a green `check` failed:\n{}",
        text(&c.run)
    );
    let parts: Vec<String> = files_below(&rig.out_dir())
        .iter()
        .filter(|p| p.extension().is_some_and(|e| e == "parquet"))
        .map(|p| p.file_name().unwrap().to_string_lossy().into_owned())
        .collect();
    assert_eq!(
        parquet_rows(&rig.out_dir()),
        usize::try_from(ROWS).unwrap(),
        "fixture: the run delivers the table"
    );
    let chunk_parts = parts.iter().filter(|n| n.contains("_chunk")).count();
    assert!(
        chunk_parts == 0 || chunk_parts == parts.len(),
        "a run is range-chunked or it is not: {parts:?}"
    );
    (check, chunk_parts)
}

/// RESULTS 15 (standby twin): a bounded CDC run refused on a PostgreSQL standby leaves nothing, and pointing at the primary then runs.
fn standby_refusal_leaves_nothing_and_its_remedy_runs() {
    let tbl = unique_name("oc_standby");
    let slot = unique_name("oc_standby_slot");
    let mut p = postgres::Client::connect(PG_STANDBY_PRIMARY_URL, postgres::NoTls)
        .expect("connect the cdc-standby primary");
    let mut sb = postgres::Client::connect(PG_STANDBY_URL, postgres::NoTls)
        .expect("connect the cdc-standby replica");
    let _slot = Slot::on(PG_STANDBY_URL, slot.clone());
    let _slot_primary = Slot::on(PG_STANDBY_PRIMARY_URL, slot.clone());
    p.batch_execute(&format!(
        "CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v BIGINT); INSERT INTO {tbl} VALUES (1, 1), (2, 2)"
    ))
    .unwrap();
    let _tbl = PgTable::adopt_on(PG_STANDBY_PRIMARY_URL, tbl.clone());
    let t0 = std::time::Instant::now();
    let q = format!("SELECT COUNT(*) FROM {tbl}");
    while sb.query_one(&q, &[]).ok().map(|r| r.get::<_, i64>(0)) != Some(2) {
        assert!(
            t0.elapsed().as_secs() < 30,
            "fixture: the standby never held the table"
        );
        std::thread::sleep(std::time::Duration::from_millis(300));
    }
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let nudger = {
        let stop = stop.clone();
        std::thread::spawn(move || {
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                let _ = p.execute("SELECT pg_log_standby_snapshot()", &[]);
                std::thread::sleep(std::time::Duration::from_millis(300));
            }
        })
    };
    let mut rig = Rig::pg_cdc_standby(&tbl, &slot).cdc("initial: snapshot");
    let verdict = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        rig.refuses_twice_then(
            &["run"],
            &[],
            Refused::by_code(CDC_PREREQUISITE, 1),
            vec![Remedy::new(
                "point the source at the primary",
                Then::DeliversTheSource,
                |r| r.rebuilt(|r| r.source_url(PG_STANDBY_PRIMARY_URL)),
            )],
        )
    }));
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    nudger.join().expect("the standby nudger");
    if let Err(panic) = verdict {
        std::panic::resume_unwind(panic);
    }
}

/// The operator-contract row `stale_chunk_checkpoint` on the source `kind`.
fn a_run_without_the_checkpoint_beside_an_unfinished_run_is_refused(kind: SourceType) {
    stale_chunk_checkpoint(sql(kind));
}

/// The operator-contract row `unmeetable_content_verify` on the source `kind`.
fn an_unmeetable_content_verify_is_refused_before_the_run(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            unmeetable_content_verify_sql(engine);
        }
        LiveSource::Mongo => {
            let (url, _m, _guard) = mongo_db("oc_unmeet", ROWS);
            unmeetable_content_verify(Rig::mongo_batch("t").source_url(&url), "local", &[], &|| {});
        }
    }
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unmeetable_content_verify_is_refused_before_the_run_s3() {
    let (_pg, minio) = needs::<(Postgres, Minio)>();
    ensure_minio_bucket(NOCONN_BUCKET);
    let (table, _guard) = id_v_table(SqlEngine::Pg, "oc_unmeet_s3", ROWS);
    let prefix = unique_name("oc_unmeet");
    let rig = SqlEngine::Pg
        .rig(&table)
        .mode("incremental")
        .export_line("cursor_column: id")
        .dest_s3(NOCONN_BUCKET, &prefix, &minio.url());
    unmeetable_content_verify(rig, "s3", MINIO_ENV, &|| {
        insert_ids(SqlEngine::Pg, &table, 41..=45)
    });
}

/// The operator-contract row `unmeetable_content_verify_baseline` on the source `kind`.
fn an_unmeetable_content_verify_baseline_is_refused_before_the_anchor(kind: SourceType) {
    needs_stream::<()>(kind);
    match LiveSource::of(kind) {
        LiveSource::Sql(SqlEngine::Pg) => {
            unmeetable_content_verify_baseline(CdcScenario::pg_with(
                "oc_unmeet",
                "id BIGINT PRIMARY KEY, v BIGINT",
                unmeetable_baseline,
            ));
        }
        LiveSource::Sql(SqlEngine::Mysql) => {
            unmeetable_content_verify_baseline(CdcScenario::mysql_with(
                "oc_unmeet",
                "id BIGINT PRIMARY KEY, v BIGINT",
                unmeetable_baseline,
            ));
        }
        LiveSource::Sql(SqlEngine::Mssql) => {
            unmeetable_content_verify_baseline(CdcScenario::mssql_with(
                "oc_unmeet",
                "id BIGINT PRIMARY KEY, v BIGINT",
                unmeetable_baseline,
            ));
        }
        #[cfg(feature = "oracle")]
        LiveSource::Sql(SqlEngine::Oracle) => {
            unmeetable_content_verify_baseline(CdcScenario::oracle_with(
                "oc_unmeet",
                unmeetable_baseline,
            ));
        }
        LiveSource::Mongo => {
            unmeetable_content_verify_baseline(CdcScenario::mongo_with(
                "oc_unmeet",
                unmeetable_baseline,
            ));
        }
    }
}

/// [`Rig::run`] with a directory standing where `prefix` takes its `_SUCCESS`; whether the run named the missing marker and its summary document counts it failed.
fn run_without_its_marker(rig: &Rig, prefix: &std::path::Path) -> bool {
    let blocker = prefix.join("_SUCCESS");
    std::fs::create_dir_all(&blocker).expect("a directory where rivet writes `_SUCCESS`");
    let doc = rig.config_path().with_file_name("unmarked.json");
    let out = rig.run_args(&["--summary-output", doc.to_str().expect("utf-8")]);
    std::fs::remove_dir(&blocker).expect("unblock the destination");
    assert!(!out.status.success(), "fixture: the marker write fails");
    let doc = std::fs::read_to_string(&doc).expect("a summary document");
    let doc: serde_json::Value = serde_json::from_str(&doc).expect("JSON");
    text(&out).contains("[RIVET_DEST_SUCCESS_MARKER_NOT_WRITTEN]") && doc["failed_count"] == 1
}

/// Sorted integer keys of every part directly under `dir`.
fn integer_keys(dir: &std::path::Path, key: &str) -> Vec<i64> {
    let mut keys: Vec<i64> = read_all_parts(dir)
        .iter()
        .flat_map(|b| {
            let col = b.column_by_name(key).expect("the key column");
            let col = arrow::compute::cast(col, &arrow::datatypes::DataType::Int64).expect("int");
            let col = col.as_any().downcast_ref::<arrow::array::Int64Array>();
            col.expect("Int64").values().to_vec()
        })
        .collect();
    keys.sort_unstable();
    keys
}

/// A run whose `_SUCCESS` cannot be written delivered its window: it exits by the marker's code and records the load spec, and the next run takes no row again and marks the prefix, `skip_empty` included.
fn a_missing_success_marker_is_a_delivery(kind: SourceType) {
    let (rig, key, _held): (Rig, &str, Box<dyn std::any::Any>) = match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            let (table, guard) = id_v_table(engine, "oc_unmarked", ROWS);
            let rig = engine
                .rig(&table)
                .mode("incremental")
                .export_line("cursor_column: id");
            (rig, "id", guard)
        }
        LiveSource::Mongo => {
            let (url, _, guard) = mongo_db("oc_unmarked", ROWS);
            let rig = Rig::mongo_batch("t").source_url(&url);
            let rig = rig.mongo("page_size: 10, resume: true");
            (rig, "_id", Box::new(guard))
        }
    };
    let rig = rig.export_line("skip_empty: true");
    let out = rig.out_dir();
    let coded = run_without_its_marker(&rig, &out);
    let specs =
        rig.state_count("SELECT COUNT(*) FROM export_load_spec_run WHERE export_name = '{export}'");
    let empty_coded = run_without_its_marker(&rig, &out);
    let next = rig.run();
    assert_eq!(
        (
            [coded, empty_coded],
            specs,
            next.status.code(),
            integer_keys(&out, key),
            out.join("_SUCCESS").is_file()
        ),
        ([true, true], 1, Some(0), (1..=ROWS).collect(), true),
        "([delivery, empty run] coded, load specs, next exit, delivered keys, _SUCCESS)\n{}",
        text(&next)
    );
}

/// What a failed run told whoever watches it: its exit, the last webhook body, whether each asked-for sign says `failed` with `code`, and the webhooks it sent.
fn told_failed(
    rig: &Rig,
    got: &std::sync::mpsc::Receiver<String>,
    flags: &[&str],
    code: &str,
) -> (Option<i32>, usize, bool, i64) {
    let doc = rig.config_path().with_file_name("told.json");
    let doc_arg = ["--summary-output", doc.to_str().expect("utf-8")];
    let out = rig.run_args(&[flags, &doc_arg].concat());
    assert!(text(&out).contains(code), "fixture: {code}\n{}", text(&out));
    let first = got.recv_timeout(std::time::Duration::from_secs(2)).ok();
    let hooks: Vec<String> = first.into_iter().chain(got.try_iter()).collect();
    let named = hooks
        .iter()
        .all(|h| h.contains("status: `failed`") && h.contains(code));
    let doc = std::fs::read_to_string(&doc).expect("a summary document");
    let doc: serde_json::Value = serde_json::from_str(&doc).expect("JSON");
    let failed = doc["failed_count"].as_i64().expect("failed_count");
    (out.status.code(), hooks.len(), named, failed)
}

/// Inserts the row of one id.
type Grow = Box<dyn Fn(i64)>;

/// A rig of the source `kind` that pages by key past its last run, its source's next row, and the drop guard.
fn a_growing_source(kind: SourceType, tag: &str) -> (Rig, Grow, Box<dyn std::any::Any>) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            let (table, guard) = id_v_table(engine, tag, ROWS);
            let rig = KEYSET_INCREMENTAL
                .iter()
                .fold(engine.rig(&table).mode("chunked"), |r, l| r.export_line(l));
            let grow = move |id| insert_ids(engine, &table, id..=id);
            (rig, Box::new(grow), guard)
        }
        LiveSource::Mongo => {
            let (url, m, guard) = mongo_db(tag, ROWS);
            let rig = Rig::mongo_batch("t").source_url(&url);
            let rig = rig.mongo("page_size: 10, resume: true");
            let grow = move |id| m.append_int_id("t", id, 1);
            (rig, Box::new(grow), Box::new(guard))
        }
    }
}

/// #1093: a run that exits non-zero says so once in its webhook and its summary document, whether `--validate` failed it, the state kept its resume point, or a finished prefix refused `--resume`; the recorded refusal does not lift itself.
fn a_run_that_exits_failed_is_told_failed(kind: SourceType) {
    let (url, got) = crate::property_no_debris_after_stop::webhook_receiver();
    let hook = format!("notifications:\n  slack:\n    webhook_url: \"{url}\"\n    on: [failure]");
    let (rig, grow, _held) = a_growing_source(kind, "oc_told");
    let rig = delivered_run_may_stay(rig.top_line(&hook));
    rig.run_ok();
    let out = rig.out_dir();
    grow(ROWS + 1);
    let planted = plant_lost_split_part(&out, rig.export_name());
    let invalid = told_failed(&rig, &got, &["--validate"], "RIVET_VALIDATE_FAILED");
    std::fs::remove_file(planted).expect("unplant");
    let state = StateDb::next_to_config(&rig.config_path());
    state.keep_resume_points();
    grow(ROWS + 2);
    let unreleased = told_failed(&rig, &got, &[], "RIVET_STATE_BACKEND_FAILED");
    state.release_resume_points();
    let (fresh, _source) = full_source(kind, "oc_toldfull");
    let rig = fresh().top_line(&hook);
    rig.run_ok();
    let refused =
        [0, 1].map(|_| told_failed(&rig, &got, &["--resume"], "RIVET_DEST_ALREADY_COMPLETE"));
    let recorded = refusals_recorded(&rig);
    let told = |exit| (Some(exit), 1, true, 1);
    assert_eq!(
        (invalid, unreleased, refused, recorded),
        (told(3), told(1), [told(5), told(5)], 2),
        "(exit, webhooks, each names the code, failed_count) of a failed --validate, a kept resume point, a refused --resume twice; the refusals recorded"
    );
}

/// A CDC baseline or stream whose `_SUCCESS` cannot be written delivered: it exits by the marker's code, and the next run writes the marker without taking the table or the change again.
fn a_cdc_run_without_its_success_marker_is_a_delivery(kind: SourceType) {
    needs_stream::<()>(kind);
    let mut s = checkpoint_stream(kind, "oc_cdcmark");
    let key = match LiveSource::of(kind) {
        LiveSource::Sql(engine) if engine.folds_upper() => "ID",
        LiveSource::Sql(_) => "id",
        LiveSource::Mongo => "_id",
    };
    s.insert(1);
    s.insert(3);
    s.settle();
    let out = s.rig.out_dir();
    let snap = out.join("snapshot");
    let baseline = run_without_its_marker(&s.rig, &snap);
    s.insert(5);
    s.settle();
    let stream = run_without_its_marker(&s.rig, &out);
    s.rig.run_ok();
    let mut changes = integer_keys(&out, key);
    changes.retain(|k| *k == 5);
    let marked = [&snap, &out].map(|dir| dir.join("_SUCCESS").is_file());
    assert_eq!(
        (baseline, stream, integer_keys(&snap, key), changes, marked),
        (true, true, vec![1, 3], vec![5], [true, true]),
        "(baseline coded, stream coded, baseline keys, change 5, _SUCCESS of both)"
    );
}

/// A first CDC run whose baseline wrote its parts and not `manifest.json` keeps the anchor and says so: a delete made before the next run reaches the destination.
fn a_first_cdc_run_whose_baseline_wrote_parts_keeps_its_anchor(kind: SourceType) {
    needs_stream::<()>(kind);
    let mut s = checkpoint_stream(kind, "oc_cdckept");
    if matches!(LiveSource::of(kind), LiveSource::Sql(SqlEngine::Pg)) {
        s.sql("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name LIKE 'oc_cdckept_slot%' AND NOT active");
    }
    let left = [
        Leftover::OrphanPart,
        Leftover::FileLog,
        Leftover::ObservedSchema,
    ];
    s.rig = kept_anchor_may_stay(s.rig, &left);
    let key = match LiveSource::of(kind) {
        LiveSource::Sql(engine) if engine.folds_upper() => "ID",
        LiveSource::Sql(_) => "id",
        LiveSource::Mongo => "_id",
    };
    s.insert(1);
    s.insert(3);
    s.settle();
    let out = s.rig.out_dir();
    let blocker = out.join("snapshot").join("manifest.json");
    std::fs::create_dir_all(&blocker).expect("a directory where rivet writes `manifest.json`");
    let stopped = s.rig.run();
    std::fs::remove_dir(&blocker).expect("unblock the destination");
    let said = text(&stopped);
    let first = (
        stopped.status.success(),
        said.contains("[RIVET_DEST_MANIFEST_NOT_WRITTEN]"),
        said.matches("stopped on its first run after its baseline wrote parts")
            .count(),
    );
    s.delete(1);
    s.insert(5);
    s.settle();
    s.rig.run_ok();
    let deleted = delivered_keys(&out, "__op").contains(&"delete".to_string());
    let mut got = delivered_keys(&out, key);
    got.dedup();
    assert_eq!(
        (first, deleted, got),
        (
            (false, true, 1),
            true,
            ["1", "3", "5"].map(String::from).to_vec()
        ),
        "((first exit, coded, kept said), delete delivered, keys)\n{said}"
    );
}

/// The operator-contract row `run_validate_exit` on the source `kind`.
fn run_validate_fails_the_run_over_a_failed_validation(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            run_validate_flag(engine);
        }
        LiveSource::Mongo => {
            let (url, _m, _guard) = mongo_db("oc_validate", ROWS);
            run_validate_flag_on(Rig::mongo_batch("t").source_url(&url));
        }
    }
}

/// The operator-contract row `run_validate_unread_manifest` on the source `kind`.
fn run_validate_does_not_pass_over_a_manifest_the_store_withholds(kind: SourceType) {
    let _stores = needs_source::<(Minio, FakeGcs, Azurite)>(kind);
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            let (table, _guard) = id_v_table(engine, "oc_unread", ROWS);
            run_validate_over_an_unread_manifest("oc_unread", || engine.rig(&table));
        }
        LiveSource::Mongo => {
            let (url, _m, _guard) = mongo_db("oc_unread", ROWS);
            run_validate_over_an_unread_manifest("oc_unread", || {
                Rig::mongo_batch("t").source_url(&url)
            });
        }
    }
}

/// The operator-contract row `validate_unread_run_copy` on the source `kind`.
fn validate_does_not_pass_over_a_run_copy_the_store_withholds(kind: SourceType) {
    let _stores = needs_source::<(Minio, FakeGcs, Azurite)>(kind);
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            let (table, _guard) = id_v_table(engine, "oc_copy", ROWS);
            let rig = || {
                let rig = engine.rig(&table).mode("incremental");
                rig.export_line("cursor_column: id")
            };
            let more = |id| insert_ids(engine, &table, id..=id);
            validate_over_an_unread_run_copy("oc_copy", rig, &more);
        }
        LiveSource::Mongo => {
            let (url, m, _guard) = mongo_db("oc_copy", ROWS);
            let rig = || {
                let rig = Rig::mongo_batch("t").source_url(&url);
                rig.mongo("page_size: 100, resume: true")
            };
            validate_over_an_unread_run_copy("oc_copy", rig, &|id| m.append_int_id("t", id, 1));
        }
    }
}

/// One bit changed at each of `spots` places spread over the file `part` of a delivered `rig` fails `rivet validate` with the part's checksum code, and the file put back passes.
fn each_changed_bit_fails_validate(rig: &Rig, part: &std::path::Path, spots: usize) {
    let validated = |exit: i32, coded: bool, what: &str| {
        let out = rig.cli(&["validate"]);
        let said = text(&out);
        assert_eq!(
            (
                out.status.code(),
                said.contains("[RIVET_VERIFY_PART_CHECKSUM_MISMATCH]"),
            ),
            (Some(exit), coded),
            "(exit, part named) with {what} in {}\n{said}",
            part.display()
        );
    };
    let good = std::fs::read(part).unwrap();
    assert!(good.len() > spots, "fixture: {} bytes", good.len());
    validated(0, false, "no change");
    for i in 0..spots {
        let at = i * good.len() / spots;
        let mut bad = good.clone();
        bad[at] ^= 1;
        std::fs::write(part, bad).unwrap();
        validated(3, true, &format!("bit 0 of byte {at} changed"));
    }
    std::fs::write(part, good).unwrap();
    validated(0, false, "the file put back");
}

/// The operator-contract row `validate_changed_part` on the source `kind`.
fn validate_does_not_pass_a_part_whose_bytes_changed(kind: SourceType) {
    needs_source::<()>(kind);
    let graded = |fresh: &dyn Fn() -> Rig| {
        for format in ["parquet", "csv"] {
            let rig = fresh().with_format(format);
            rig.run_ok();
            let parts = files_with_extension(&rig.out_dir(), format);
            each_changed_bit_fails_validate(&rig, &parts[0], 24);
        }
    };
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            let (table, _guard) = id_v_table(engine, "oc_bit", ROWS);
            graded(&|| engine.rig(&table));
        }
        LiveSource::Mongo => {
            let (url, _m, _guard) = mongo_db("oc_bit", ROWS);
            graded(&|| Rig::mongo_batch("t").source_url(&url));
        }
    }
}

/// The operator-contract row `validate_part_without_a_checksum` on the source `kind`.
fn validate_names_the_parts_without_a_recorded_checksum(kind: SourceType) {
    needs_source::<()>(kind);
    let graded = |rig: Rig| {
        rig.run_ok();
        let validated = |args: &[&str], said: bool| {
            let out = rig.cli(args);
            let printed = text(&out);
            assert!(out.status.success(), "{printed}");
            assert_eq!(
                printed.contains("RIVET_VERIFY_CHECKSUM_NOT_RECORDED"),
                said,
                "{args:?}\n{printed}"
            );
            printed
        };
        validated(&["validate"], false);

        let manifest = rig.out_dir().join("manifest.json");
        let mut m: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&manifest).unwrap()).unwrap();
        m["parts"][0]["content_fingerprint"] = "".into();
        let parts = m["parts"].as_array().unwrap().len();
        let bytes = serde_json::to_vec_pretty(&m).unwrap();
        std::fs::write(&manifest, &bytes).unwrap();
        std::fs::write(
            rig.out_dir().join("_SUCCESS"),
            rivet::manifest::success_marker_body(&bytes),
        )
        .unwrap();

        let printed = validated(&["validate"], true);
        let line = format!(
            "warning: [RIVET_VERIFY_CHECKSUM_NOT_RECORDED] 1 of {parts} part(s) have no recorded checksum"
        );
        assert!(
            printed.contains(&line) && printed.contains("status: PASSED"),
            "{printed}"
        );
        validated(&["validate", "--format", "json"], true);
        validated(&["validate", "--depth", "sample"], false);
    };
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            let (table, _guard) = id_v_table(engine, "oc_nosum", ROWS);
            graded(engine.rig(&table));
        }
        LiveSource::Mongo => {
            let (url, _m, _guard) = mongo_db("oc_nosum", ROWS);
            graded(Rig::mongo_batch("t").source_url(&url));
        }
    }
}

/// The operator-contract row `validate_changed_cdc_part` on the source `kind`: the baseline's part, and a change part of a run that was not the last.
fn validate_does_not_pass_a_cdc_part_whose_bytes_changed(kind: SourceType) {
    needs_stream::<()>(kind);
    let mut s = checkpoint_stream(kind, "oc_cdcbit");
    s.insert(1);
    s.settle();
    s.rig.run_ok();
    let out = s.rig.out_dir();
    let baseline = files_with_extension(&out.join("snapshot"), "parquet").remove(0);
    let known = files_with_extension(&out, "parquet");
    s.insert(3);
    s.settle();
    s.rig.run_ok();
    let mut earlier = files_with_extension(&out, "parquet");
    earlier.retain(|p| !known.contains(p));
    s.insert(5);
    s.settle();
    s.rig.run_ok();
    for part in [&baseline, &earlier[0]] {
        each_changed_bit_fails_validate(&s.rig, part, 24);
    }
}

/// The operator-contract row `run_reconcile_failure_is_a_failed_run` on the source `kind`.
fn a_run_that_failed_reconcile_is_recorded_failed_and_not_loaded(kind: SourceType) {
    WarehouseKind::ClickHouse.needs_source::<()>(kind);
    let Some(w) = Warehouse::of(WarehouseKind::ClickHouse, "oc_recon") else {
        return;
    };
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            let (table, _guard) = id_v_table(engine, "oc_recon", ROWS);
            let id = engine.col("id");
            let rig = engine.staged(engine.rig(&table), "full", &[LOGS_ITS_FIRST_BATCH]);
            let delete = || engine.exec(&format!("DELETE FROM {table} WHERE {id} = 1"));
            let restore = || insert_ids(engine, &table, 1..=1);
            failed_reconcile_is_not_loaded(
                &w,
                rig.slowed(1000),
                [&table, &id],
                None,
                [&delete, &restore],
            );
        }
        LiveSource::Mongo => {
            let (_, m, guard) = mongo_db("oc_recon", ROWS);
            let hold = WireHold::holding(MONGO_PORT, a_later_keyset_page);
            let rig = Rig::mongo_batch("t")
                .source_url(&MongoTest::url(hold.port(), &guard.db))
                .mongo("page_size: 10");
            let delete = || m.delete_one("t", 1);
            let restore = || m.append_int_id("t", 1, 1);
            failed_reconcile_is_not_loaded(&w, rig, ["t", "_id"], Some(&hold), [&delete, &restore]);
        }
    }
}

/// A chunk whose source rows went away: `reconcile` exits non-zero and names it, and `repair --execute` writes a new part beside the delivered one, whose bytes stay.
fn a_drifted_chunk_fails_reconcile_and_is_repaired_beside_its_part(kind: SourceType) {
    let e = sql(kind);
    let (table, _guard) = range_table(e, "oc_drift", 100);
    let rig = e.rig(&table).restage(
        "chunked",
        &[
            "chunk_column: id",
            "chunk_size: 50",
            "chunk_checkpoint: true",
        ],
    );
    rig.run_ok();
    let parts = || {
        let mut parts = files_with_extension(&rig.out_dir(), "parquet");
        parts.sort();
        parts
            .into_iter()
            .map(|p| (std::fs::read(&p).unwrap(), p))
            .collect::<Vec<_>>()
    };
    let delivered = parts();
    assert_eq!(delivered.len(), 2, "fixture: one part per chunk");

    e.exec(&format!("DELETE FROM {table} WHERE {} <= 20", e.col("id")));
    let audit = rig.cli(&["reconcile", "--export", &table]);
    let said = String::from_utf8_lossy(&audit.stderr);
    assert_eq!(
        audit.status.code(),
        Some(3),
        "a mismatch exits non-zero:\n{said}"
    );
    assert!(said.contains("disagree with the source"), "{said}");

    let repair = rig.cli(&["repair", "--export", &table, "--execute"]);
    assert!(
        repair.status.success(),
        "{}",
        String::from_utf8_lossy(&repair.stderr)
    );
    let after = parts();
    let kept = after.iter().filter(|p| delivered.contains(p)).count();
    assert_eq!(
        (kept, after.len()),
        (2, 3),
        "repair must keep both delivered parts byte for byte and add one"
    );
}

/// `repair --execute` that brings a chunked export to the count its failed `run --reconcile` took makes that run a success: `_SUCCESS` is back and the parts list every source row once.
fn repair_settles_a_failed_run_reconcile(kind: SourceType) {
    let e = sql(kind);
    let (table, _guard) = range_table(e, "oc_repair", 40);
    e.exec(&format!("DELETE FROM {table} WHERE {} = 5", e.col("id")));
    let rig = e
        .rig(&table)
        .mode("chunked")
        .slowed(400)
        .export_line("chunk_column: id")
        .export_line("chunk_size: 20")
        .export_line("chunk_checkpoint: true");
    let rig = a_judged_run_may_leave(
        rig,
        &[
            Leftover::OrphanPart,
            Leftover::FileLog,
            Leftover::ChunkCheckpoint,
            Leftover::ResumePoint,
            Leftover::ObservedSchema,
        ],
    );
    let (rig, front) = rig.behind_a_forward();
    let held = front.hold_reads_once(rig.parts_counter());
    let run = rig.spawn_mid_run_args(&["--reconcile"], &[], |_| held.reached());
    held.during(|| insert_ids(e, &table, 5..=5));
    let failed = run.wait_with_output().expect("reap the --reconcile run");
    let recorded = || {
        let out = rig.out_dir();
        let text = std::fs::read_to_string(out.join("manifest.json")).expect("a manifest");
        let manifest: serde_json::Value = serde_json::from_str(&text).expect("a JSON manifest");
        let status = manifest["status"].as_str().expect("a status").to_string();
        (status, out.join("_SUCCESS").exists())
    };
    assert_eq!(
        (failed.status.code(), recorded()),
        (Some(3), ("failed".to_string(), false)),
        "the run that missed row 5:\n{}",
        String::from_utf8_lossy(&failed.stderr)
    );
    assert!(
        !text(&failed).contains("--resume"),
        "every chunk is done, so nothing is left to resume:\n{}",
        text(&failed)
    );
    let repair = rig.cli(&["repair", "--export", rig.export_name(), "--execute"]);
    assert_eq!(
        (repair.status.code(), recorded()),
        (Some(0), ("success".to_string(), true)),
        "the repair:\n{}",
        String::from_utf8_lossy(&repair.stderr)
    );
    assert_eq!(
        ids_of(&rig.read_declared_parts()),
        (1..=40).collect::<Vec<_>>(),
        "the listed parts hold every source row once"
    );
}

/// A `repair --execute` that could not update `manifest.json` leaves its chunk owed: `reconcile` still flags it, and the repair run again lists what the source holds.
fn a_repair_the_manifest_does_not_name_is_still_owed(kind: SourceType) {
    let e = sql(kind);
    let (table, _guard) = range_table(e, "oc_repair_owed", 40);
    let rig = e
        .rig(&table)
        .mode("chunked")
        .export_line("chunk_column: id")
        .export_line("chunk_size: 20")
        .export_line("chunk_checkpoint: true");
    rig.run_ok();
    e.exec(&format!("DELETE FROM {table} WHERE {} = 5", e.col("id")));
    let cli = |args: &[&str]| rig.cli(&[args, &["--export", rig.export_name()]].concat());
    let manifest = rig.out_dir().join("manifest.json");
    let whole = std::fs::read(&manifest).expect("a manifest");
    std::fs::write(&manifest, b"{not a manifest").expect("damage the manifest");
    let refused = cli(&["repair", "--execute"]);
    std::fs::write(&manifest, whole).expect("restore the manifest");
    let said = text(&refused);
    assert_eq!(refused.status.code(), Some(5), "{said}");
    for (step, args, code) in [
        ("reconcile still flags the chunk", &["reconcile"][..], 3),
        ("the repair run again", &["repair", "--execute"], 0),
        ("reconcile after it", &["reconcile"], 0),
    ] {
        let out = cli(args);
        assert_eq!(out.status.code(), Some(code), "{step}:\n{}", text(&out));
    }
    for want in [
        "[RIVET_DEST_CONTROL_ARTIFACT_INVALID]",
        "run `rivet repair --execute` again",
    ] {
        assert!(said.contains(want), "{want} in\n{said}");
    }
    assert_eq!(
        ids_of(&rig.read_declared_parts()),
        (1..=40).filter(|id| *id != 5).collect::<Vec<_>>(),
        "the listed parts hold every source row once"
    );
}

/// Every `repair --execute` has its own row in `rivet metrics` that says how it ended: refused, killed (closed by the next repair), good.
fn a_repair_is_recorded_as_it_ended(kind: SourceType) {
    let e = sql(kind);
    let (table, _guard) = range_table(e, "oc_repair_row", 40);
    let rig = e
        .rig(&table)
        .mode("chunked")
        .export_line("chunk_column: id")
        .export_line("chunk_size: 20")
        .export_line("chunk_checkpoint: true");
    rig.run_ok();
    e.exec(&format!("DELETE FROM {table} WHERE {} = 5", e.col("id")));
    let repair = ["repair", "--execute", "--export", rig.export_name()];
    let recorded = || {
        let out = rig.cli(&["metrics", "--json"]);
        let rows: Vec<serde_json::Value> =
            serde_json::from_slice(&out.stdout).expect("a JSON array of metrics");
        rows.iter()
            .map(|r| {
                let said = |key: &str| r[key].as_str().unwrap_or_default().to_string();
                (said("mode"), said("status"), r["total_rows"].as_i64())
            })
            .collect::<Vec<_>>()
    };
    let row = |mode: &str, status: &str, rows| (mode.to_string(), status.to_string(), Some(rows));
    let manifest = rig.out_dir().join("manifest.json");
    let whole = std::fs::read(&manifest).expect("a manifest");
    std::fs::write(&manifest, b"{not a manifest").expect("damage the manifest");
    let refused = rig.cli(&repair);
    std::fs::write(&manifest, whole).expect("restore the manifest");
    assert_eq!(refused.status.code(), Some(5), "{}", text(&refused));
    rig.killed_at(&repair, "repair_after_parts");
    let good = rig.cli(&repair);
    assert_eq!(good.status.code(), Some(0), "{}", text(&good));
    assert_eq!(
        recorded(),
        [
            row("repair", "success", 19),
            row("repair", "interrupted", 19),
            row("repair", "failed", 19),
            row("chunked", "success", 40),
        ]
    );
}

/// A `repair --execute` whose chunk fails exits with that chunk's error, beside a repaired chunk and alone; the chunk stays owed until a repair delivers it.
fn a_repair_with_a_failed_chunk_is_a_failure(kind: SourceType) {
    let e = sql(kind);
    let (table, _guard) = range_table(e, "oc_repair_part", 40);
    let rig = e
        .rig(&table)
        .mode("chunked")
        .export_line("chunk_column: id")
        .export_line("chunk_size: 20")
        .export_line("chunk_checkpoint: true")
        .export_line("compression: none")
        .export_line("max_file_size: 200B")
        .export_line("parquet: { row_group_strategy: fixed_rows, row_group_rows: 5 }")
        .export_line("tuning: { batch_size: 5 }");
    rig.run_ok();
    let id = e.col("id");
    e.exec(&format!("DELETE FROM {table} WHERE {id} = 5 OR {id} > 21"));
    let cli = |args: &[&str]| rig.cli(&[args, &["--export", rig.export_name()]].concat());
    for (planned, executed) in [(2, 1), (1, 0)] {
        let out = rig.cli_env(
            &[
                "repair",
                "--execute",
                "--format=json",
                "--export",
                rig.export_name(),
            ],
            &[("RIVET_TEST_ERROR_AT", "sink_part_write:1")],
        );
        let said = text(&out);
        assert_eq!(out.status.code(), Some(1), "{said}");
        let want = format!("[RIVET_CLI_TEST_FAULT_INJECTED] repair: 1 of {planned} chunks");
        assert!(said.contains(&want), "{want} in\n{said}");
        let report: serde_json::Value = serde_json::from_slice(&out.stdout).expect("a report");
        let count = |key: &str| report["summary"][key].as_i64();
        assert_eq!(
            (count("planned"), count("executed"), count("failed")),
            (Some(planned), Some(executed), Some(1))
        );
        assert_eq!(cli(&["validate", "--depth", "full"]).status.code(), Some(0));
        assert_eq!(cli(&["reconcile"]).status.code(), Some(3));
    }
    for args in [&["repair", "--execute"][..], &["reconcile"]] {
        let out = cli(args);
        assert_eq!(out.status.code(), Some(0), "{args:?}:\n{}", text(&out));
    }
    assert_eq!(
        ids_of(&rig.read_declared_parts()),
        (1..=21).filter(|id| *id != 5).collect::<Vec<_>>(),
        "the listed parts hold every source row once"
    );
}

/// Rows `1..=40` of `(id, v)` where a rule over `v` fails: 5 and 6 hold one value and 7 holds NULL.
fn spoiled_table(e: SqlEngine, tag: &str) -> (String, Box<dyn std::any::Any>) {
    e.alive();
    let (id, v, int) = (e.col("id"), e.col("v"), e.int64());
    let (table, guard) = e.create(tag, &format!("{id} {int} PRIMARY KEY, {v} {int}"));
    insert_ids(e, &table, 1..=40);
    e.exec(&format!("UPDATE {table} SET {v} = 5 WHERE {id} = 6"));
    e.exec(&format!("UPDATE {table} SET {v} = NULL WHERE {id} = 7"));
    (table, guard)
}

/// A run stopped after its first parts and continued is graded on every part: a repeated value and a NULL the stopped run wrote fail it, and CSV parts, which cannot be graded, never pass.
fn a_continued_run_is_graded_on_every_part(kind: SourceType) {
    let e = sql(kind);
    let (table, _guard) = spoiled_table(e, "oc_quality_all");
    let (strict, loose) = (
        "quality: { unique_columns: [v], null_ratio_max: { v: 0.0 } }",
        "quality: { null_ratio_max: { v: 0.03 }, row_count_min: 40, row_count_max: 40 }",
    );
    let repeated = "column 'v': 1 duplicate values out of 40 rows";
    let nulls = "column 'v': null ratio 0.0250 exceeds threshold 0.0000";
    for (paging, point) in [
        ("chunk_column: id", "after_chunk_complete:0"),
        ("chunk_by_key: id", "after_keyset_page:0"),
    ] {
        for (format, rules, code, says) in [
            ("parquet", strict, 3, &[repeated, nulls][..]),
            ("parquet", loose, 0, &[]),
            ("csv", strict, 1, &["[RIVET_RUN_QUALITY_UNVERIFIED]"]),
        ] {
            let rig = e
                .rig(&table)
                .mode("chunked")
                .with_format(format)
                .export_line(paging)
                .export_line("chunk_size: 20")
                .export_line("chunk_checkpoint: true")
                .export_line(rules);
            let rig = a_graded_run_may_leave(rig, &[Leftover::ResumePoint]);
            let stopped = rig.run_args_env(&[], &[("RIVET_TEST_PANIC_AT", point)]);
            assert!(!stopped.status.success(), "fixture: {}", text(&stopped));
            let continued = rig.cli(&["run", "--resume", "--export", rig.export_name()]);
            let said = text(&continued);
            let case = format!("{paging}, {format}, {rules}:\n{said}");
            assert_eq!(continued.status.code(), Some(code), "{case}");
            for want in says {
                assert!(said.contains(want), "{want} in {case}");
            }
            let marked = rig.out_dir().join("_SUCCESS").exists();
            assert_eq!(marked, code == 0, "_SUCCESS, {case}");
        }
    }
}

/// `apply --pool --split` grades the whole export, not each unit: its row count passes, and a value repeated in two units fails it and every unit of it, again under `--resume`; `validate` answers for a unit that is not the last one, and a whole run brings its rows back.
fn a_split_export_is_graded_as_one(kind: SourceType) {
    let e = sql(kind);
    let (table, _guard) = range_table(e, "oc_quality_split", 40);
    let (id, v) = (e.col("id"), e.col("v"));
    let small = unique_name("oc_quality_small");
    let rig = e
        .rig(&table)
        .mode("chunked")
        .export_line("chunk_column: id")
        .export_line("chunk_size: 5")
        .export_line("parallel_safe: true")
        .export_line("tuning: { batch_size: 1, throttle_ms: 75 }")
        .export_line("quality: { row_count_min: 40, row_count_max: 40, unique_columns: [v] }")
        .also_export(
            &small,
            &format!("SELECT {id}, {v} FROM {table} WHERE {id} = 1"),
        )
        .also_export_line("parallel_safe: true");
    let rig = a_graded_run_may_leave(rig, &[Leftover::ResumePoint]);
    let config = rig.config_path();
    let apply = |more: &[&str]| rig.apply_env(&config, &[&["--pool", "2"], more].concat(), &[]);
    let marked = || rig.out_dir().join("_SUCCESS").exists();
    let primed = apply(&[]);
    assert!(primed.status.success(), "fixture: {}", text(&primed));

    let whole = apply(&["--split"]);
    let unit = format!("{}#1", rig.export_name());
    assert!(
        text(&whole).contains(&unit),
        "fixture: no split:\n{}",
        text(&whole)
    );
    assert_eq!(
        (whole.status.code(), marked()),
        (Some(0), true),
        "{}",
        text(&whole)
    );

    let again = "or: run `rivet run -c ";
    rig.validate_answers_for(again, |_| {
        for argv in [&["run", "--export", rig.export_name()][..], &["validate"]] {
            let out = rig.cli(argv);
            assert!(out.status.success(), "{argv:?}:\n{}", text(&out));
        }
        std::fs::remove_dir_all(rig.out_dir()).expect("empty the destination");
        let out = apply(&["--split"]);
        assert!(out.status.success(), "{}", text(&out));
    });

    e.exec(&format!("UPDATE {table} SET {v} = 5 WHERE {id} = 40"));
    let repeated = "column 'v': 1 duplicate values out of 40 rows";
    for more in [&["--split"][..], &["--split", "--resume"]] {
        let failed = apply(more);
        let said = text(&failed);
        assert_eq!(
            (failed.status.code(), marked()),
            (Some(3), false),
            "{more:?}:\n{said}"
        );
        assert!(said.contains(repeated), "{more:?}: {repeated} in\n{said}");
    }
}

/// The export line that makes a run log its first batch at debug level.
const LOGS_ITS_FIRST_BATCH: &str = "parquet: {row_group_strategy: auto}";

/// Run `--reconcile`, doing `act` while the run stands still: stopped once its first rows are read, or at the command `hold` holds, and before the source can be counted.
fn reconcile_run_beside(
    rig: &Rig,
    hold: Option<&WireHold>,
    act: impl FnOnce(),
) -> std::process::Output {
    if let Some(h) = hold {
        h.arm();
    }
    let mut run = rig.spawn_args_env(&["--validate", "--reconcile"], &[("RUST_LOG", "debug")]);
    let t0 = std::time::Instant::now();
    while !hold.map_or_else(
        || run.stderr_so_far().contains("parquet row_group_rows="),
        |h| h.holds(1),
    ) {
        assert!(
            run.try_wait().expect("try_wait").is_none() && t0.elapsed().as_secs() < 120,
            "fixture: the run never reached the point between its read and its count\n{}",
            run.stderr_so_far()
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    let still = hold.is_none().then(|| crate::common::Held::stop(run.id()));
    act();
    drop(still);
    if let Some(h) = hold {
        h.release();
    }
    run.wait_with_output().expect("reap the --reconcile run")
}

/// `run --reconcile` does not count a CDC baseline: a row deleted while the first run reads the table fails neither that run nor the next, and its delete is delivered.
fn a_cdc_baseline_under_reconcile_is_not_counted(kind: SourceType) {
    needs_stream::<()>(kind);
    let mut s = checkpoint_stream(kind, "oc_basecnt");
    (1..=ROWS).for_each(|id| s.insert(id));
    s.settle();
    let (hold, spare, key) = match LiveSource::of(kind) {
        LiveSource::Mongo => {
            let port = mongo_rs_port();
            let hold = WireHold::holding(port, the_count_or_a_resumed_stream_past_the_scan());
            let url = s.rig.cdc_source_url();
            let through = url.replace(&format!(":{port}/"), &format!(":{}/", hold.port()));
            s.rig = s.rig.source_url(&through);
            (Some(hold), Rig::mongo_cdc("unused"), "_id")
        }
        LiveSource::Sql(engine) => {
            s.rig = s.rig.slowed(1000).export_line(LOGS_ITS_FIRST_BATCH);
            (
                None,
                engine.rig("unused"),
                if engine.folds_upper() { "ID" } else { "id" },
            )
        }
    };
    let rig = std::mem::replace(&mut s.rig, spare);
    let first = reconcile_run_beside(&rig, hold.as_ref(), || {
        s.delete(1);
        s.settle();
    });
    s.rig = rig;
    assert_eq!(
        (
            first.status.code(),
            text(&first).contains("reconcile MISMATCH")
        ),
        (Some(0), false),
        "the first run\n{}",
        text(&first)
    );
    s.insert(100);
    s.settle();
    s.rig.run_ok();
    let out = s.rig.out_dir();
    let mut got: Vec<i64> = delivered_keys(&out, key)
        .iter()
        .map(|k| k.parse().expect("an integer key"))
        .collect();
    got.sort_unstable();
    got.dedup();
    let want: Vec<i64> = (1..=ROWS).chain([100]).collect();
    let deletes = delivered_keys(&out, "__op")
        .iter()
        .filter(|op| *op == "delete")
        .count();
    assert_eq!(
        (got, deletes),
        (want, 1),
        "every row, and the delete of row 1"
    );
}

/// A `--reconcile` run whose first row `delete` takes away once it is read ends failed, with no `_SUCCESS`; a load after it leaves the table of the good run, and the next run and load deliver the source.
fn failed_reconcile_is_not_loaded(
    w: &Warehouse,
    rig: Rig,
    [table, key]: [&str; 2],
    hold: Option<&WireHold>,
    [delete, restore]: [&dyn Fn(); 2],
) {
    let rig = w.shape(rig, key);
    let rig = a_judged_run_may_leave(rig, &[Leftover::OrphanPart, Leftover::FileLog]);
    let served = || -> Vec<i64> {
        let rows = w.pairs(&rig, table, key, key, false, false);
        rows.into_iter().map(|(k, _)| k).collect()
    };
    let named = |end: &str| {
        let mut names = rig.fake_gcs_destination_names();
        names.retain(|n| n.ends_with(end));
        names.len()
    };
    let all: Vec<i64> = (1..=ROWS).collect();
    rig.run_ok();
    w.load(&rig);
    assert_eq!(served(), all, "fixture: the good run is loaded");

    let failed = reconcile_run_beside(&rig, hold, delete);
    let (runs, _) = run_statuses_and_cursor(&rig.config_path(), rig.export_name());
    assert_eq!(
        (
            failed.status.code(),
            text(&failed).contains("reconcile MISMATCH for"),
            text(&failed).contains("validated: pass"),
            runs,
            named("_SUCCESS"),
        ),
        (
            Some(3),
            true,
            true,
            vec!["success".to_string(), "failed".to_string()],
            0
        ),
        "(exit, by --reconcile, intact parts pass --validate, recorded runs, _SUCCESS objects)\n{}",
        text(&failed)
    );
    restore();
    w.load(&rig);
    assert_eq!(served(), all, "the failed run is not loaded");
    delete();
    rig.run_ok();
    w.load(&rig);
    assert_eq!(
        served(),
        all[1..],
        "the next run and load deliver the source"
    );
}

/// The operator-contract row `run_validate_holds_the_incremental_cursor` on the source `kind`.
fn run_validate_failure_holds_the_incremental_cursor(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            incremental_failed_validate(engine);
        }
        LiveSource::Mongo => run_validate_failure_holds_the_incremental_cursor_on_mongo(),
    }
}

/// The operator-contract row `run_validate_holds_the_keyset_cursor` on the source `kind`.
fn run_validate_failure_holds_the_keyset_cursor(kind: SourceType) {
    keyset_failed_validate(sql(kind));
}

fn run_validate_failure_holds_the_incremental_cursor_on_mongo() {
    let (url, m, _guard) = mongo_db("oc_vprogress", ROWS);
    failed_validate_holds_progress(
        Rig::mongo_batch("t")
            .source_url(&url)
            .mongo("page_size: 7, resume: true"),
        "_id",
        &|| m.ids("t"),
        &|ids| {
            let docs = ids
                .map(|i| mongodb::bson::doc! { "_id": i, "v": format!("row{i}") })
                .collect();
            m.insert_many("t", docs)
        },
    );
}

/// The operator-contract row `run_validate_holds_the_parallel_keyset_cursor` on the source `kind`.
fn run_validate_failure_holds_the_parallel_keyset_cursor(kind: SourceType) {
    parallel_keyset_failed_validate(sql(kind));
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn run_validate_unverified_holds_the_incremental_cursor_postgres() {
    unverified_validate_holds_progress(SqlEngine::Pg);
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn run_validate_failure_leaves_a_whole_table_reread_unchanged_postgres() {
    let pg = SqlEngine::Pg;
    failed_validate_rereads_the_whole_table(pg, "full", &[]);
    failed_validate_rereads_the_whole_table(pg, "chunked", RANGE_CHECKPOINT);
    let keyset = ["chunk_by_key: id", "chunk_size: 7"];
    failed_validate_rereads_the_whole_table(pg, "chunked", &keyset);
    let checkpoint = [&keyset[..], &["chunk_checkpoint: true"]].concat();
    failed_validate_rereads_the_whole_table(pg, "chunked", &checkpoint);
}

/// The operator-contract row `cursor_run_keeps_its_prefix` on the source `kind`.
fn a_run_past_its_cursor_is_not_told_to_clear_its_prefix(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            sql_cursor_run_keeps_its_prefix(engine);
        }
        LiveSource::Mongo => {
            mongo_cursor_run_keeps_its_prefix();
        }
    }
}

/// The operator-contract row `cursor_run_warns_of_late_rows` on the source `kind`.
fn a_run_past_its_cursor_warns_of_late_rows(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            sql_late_rows_are_warned_of(engine);
        }
        LiveSource::Mongo => {
            mongo_late_rows_are_warned_of();
        }
    }
}

/// The operator-contract row `read_only_state` on the source `kind`.
fn a_run_over_a_read_only_state_is_refused_and_runs_once_it_is_writable(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            read_only_state(engine);
        }
        LiveSource::Mongo => {
            mongo_read_only_state();
        }
    }
}

/// A run killed after it was recorded a success and before it cleared its resume point is not continued: the next run has an id of its own, which `rivet load` has not taken, and delivers the rows `grow` added.
fn a_finished_run_is_not_continued(rig: &Rig, grow: impl FnOnce()) {
    rig.run_ok();
    let state = StateDb::next_to_config(&rig.config_path());
    let finished = state.put_back_the_resume_point(rig.export_name());
    grow();
    rig.run_ok();
    assert_ne!(state.latest_run_id(rig.export_name()), finished);
}

/// The operator-contract row `cursor_write_fails` on the source `kind`. Fix cell of #1972.
fn a_run_whose_cursor_write_fails_delivers_and_does_not_exit_0(kind: SourceType) {
    let engine = sql(kind);
    cursor_write_fails(engine);
    anchor_not_released(engine);
}

/// The operator-contract row `finished_run_is_not_continued` on the source `kind`. Fix cell of #1971.
fn a_run_recorded_as_a_success_is_not_continued(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            let (table, _guard) = id_v_table(engine, "oc_finished", ROWS);
            let rig = KEYSET_INCREMENTAL
                .iter()
                .fold(engine.rig(&table).mode("chunked"), |r, l| r.export_line(l));
            let more = || insert_ids(engine, &table, ROWS + 1..=ROWS + 3);
            a_finished_run_is_not_continued(&rig, more);
        }
        LiveSource::Mongo => {
            let (url, m, _guard) = mongo_db("oc_finished", 1);
            m.seed_objectid("t", ROWS);
            let rig = Rig::mongo_batch("t")
                .source_url(&url)
                .mongo("page_size: 10, resume: true");
            a_finished_run_is_not_continued(&rig, || m.append_objectid("t", 5));
        }
    }
}

/// The operator-contract row `cursor_column_case_code` on the source `kind`.
fn a_cursor_column_in_another_case_is_refused_by_code(kind: SourceType) {
    cursor_column_in_another_case(sql(kind));
}

/// The operator-contract row `dropped_source_table_is_coded` on the source `kind`.
fn a_dropped_source_table_is_refused_by_code_and_its_sibling_delivers(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => dropped_source_table(engine),
        LiveSource::Mongo => {
            let (url, m, _guard) = mongo_db("oc_dropped", ROWS);
            m.seed_int_id("sibling", ROWS);
            dropped_source_is_refused(
                Rig::mongo_batch("t").source_url(&url),
                "sibling",
                [".t` does not exist", "Check the `table:` name"],
                "RIVET_SOURCE_COLLECTION_NOT_FOUND",
                || m.drop_collection("t"),
            );
        }
    }
}

#[test]
#[ignore = "live: requires docker compose postgres mysql postgres-state (RIVET_TEST_STATE_URL)"]
fn one_export_name_runs_beside_itself_on_another_source_and_is_refused_on_the_same() {
    one_export_name_on_two_sources();
}

/// The operator-contract row `concurrent_full_runs` on the source `kind`.
fn a_second_concurrent_full_run_does_not_double_the_prefix(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            concurrent_full_runs(engine);
        }
        LiveSource::Mongo => {
            let (url, _m, _guard) = mongo_db("oc_twofull", MONGO_SLOW);
            two_full_runs(Rig::mongo_batch("t").source_url(&url), MONGO_SLOW, 150);
        }
    }
}

/// The operator-contract row `failed_before_first_write` on the source `kind`.
fn a_run_that_never_connected_keeps_the_export_complete(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            never_connected_sql(engine);
        }
        LiveSource::Mongo => {
            let (url, _m, _guard) = mongo_db("oc_noconn", 20);
            let rig = Rig::mongo_batch("t").source_url(&url);
            let store = Store::Local(rig.out_dir());
            never_connected(rig, &url, &[], &store);
        }
    }
}

/// The operator-contract row `resume_force_remedy` on the source `kind`.
fn resume_force_runs_over_a_complete_prefix(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            resume_force(engine);
        }
        LiveSource::Mongo => {
            mongo_resume_force();
        }
    }
}

/// The operator-contract row `run_in_progress_code` on the source `kind`.
fn a_second_run_beside_a_live_checkpointed_run_is_refused_by_code(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            second_run_beside_a_live_checkpointed_one(engine);
        }
        LiveSource::Mongo => {
            mongo_second_run_beside_a_live_resumable_one();
        }
    }
}

/// The operator-contract row `plan_unreadable_source` on the source `kind`.
fn plan_refuses_a_table_that_does_not_exist(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            plan_on_a_missing_table(engine);
        }
        LiveSource::Mongo => {
            let (url, _m, _guard) = mongo_db("oc_plan", 1);
            plan_refused_and_unsealed(
                Rig::mongo_batch("absent").source_url(&url),
                COLLECTION_NOT_FOUND,
            );
        }
    }
}

/// The operator-contract row `plan_wrong_password` on the source `kind`.
fn plan_refuses_a_password_the_source_rejects(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => plan_with_a_wrong_password(engine),
        LiveSource::Mongo => {
            let (url, _m, _guard) = mongo_db("oc_planpw", 3);
            let url = with_password(&url, "not_the_password");
            plan_refused_and_unsealed(Rig::mongo_batch("t").source_url(&url), PLAN_UNREADABLE);
        }
    }
}

/// The operator-contract row `unusable_state_url` on the source `kind`.
fn an_unusable_state_url_is_refused_and_each_remedy_runs(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(SqlEngine::Pg) => {
            needs::<(Postgres, PostgresState)>();
            let (table, _guard) = id_v_table(SqlEngine::Pg, "oc_stateurl", 10);
            let state = ScratchStateDb::new("oc_stateurl");
            unusable_state_url_on(SqlEngine::Pg.rig(&table), Some(&state.url()));
        }
        LiveSource::Sql(SqlEngine::Mysql) => {
            unusable_state_url(SqlEngine::Mysql);
        }
        LiveSource::Sql(SqlEngine::Mssql) => {
            unusable_state_url(SqlEngine::Mssql);
        }
        #[cfg(feature = "oracle")]
        LiveSource::Sql(SqlEngine::Oracle) => {
            unusable_state_url(SqlEngine::Oracle);
        }
        LiveSource::Mongo => {
            let (url, _m, _guard) = mongo_db("oc_stateurl", 10);
            unusable_state_url_on(Rig::mongo_batch("t").source_url(&url), None);
        }
    }
}

/// The operator-contract row `corrupt_checkpoint_code` on the source `kind`.
fn a_corrupt_cdc_checkpoint_is_refused_by_code(kind: SourceType) {
    needs_stream::<()>(kind);
    match LiveSource::of(kind) {
        LiveSource::Sql(SqlEngine::Pg) => {
            corrupt_checkpoint_is_refused_by_code(
                || {
                    CdcScenario::pg_with("oc_ckptc", "id BIGINT PRIMARY KEY, v BIGINT", |r, _| {
                        r.cdc("initial: snapshot").relative_checkpoint("cdc.ckpt")
                    })
                },
                Then::DeliversTheSource,
            );
        }
        LiveSource::Sql(SqlEngine::Mysql) => {
            corrupt_checkpoint_is_refused_by_code(
                || {
                    CdcScenario::mysql_with(
                        "oc_ckptc",
                        "id BIGINT PRIMARY KEY, v BIGINT",
                        |r, _| r.cdc("initial: snapshot"),
                    )
                },
                Then::Refuses(CHECKPOINT_INVALID),
            );
        }
        LiveSource::Sql(SqlEngine::Mssql) => {
            corrupt_checkpoint_is_refused_by_code(
                || {
                    CdcScenario::mssql_with(
                        "oc_ckptc",
                        "id BIGINT PRIMARY KEY, v BIGINT",
                        |r, _| r.cdc("initial: snapshot"),
                    )
                },
                Then::Refuses(CHECKPOINT_INVALID),
            );
        }
        #[cfg(feature = "oracle")]
        LiveSource::Sql(SqlEngine::Oracle) => {
            corrupt_checkpoint_is_refused_by_code(
                || CdcScenario::oracle_with("oc_ckptc", |r, _| r.cdc("initial: snapshot")),
                Then::Refuses(CHECKPOINT_INVALID),
            );
        }
        LiveSource::Mongo => {
            corrupt_checkpoint_is_refused_by_code(
                || CdcScenario::mongo_with("oc_ckptc", |r, _| r.cdc("initial: snapshot")),
                Then::Refuses(CHECKPOINT_INVALID),
            );
        }
    }
}

/// The operator-contract row `cdc_run_in_progress_code` on the source `kind`.
fn a_second_cdc_run_beside_a_live_one_is_refused_by_code(kind: SourceType) {
    needs_stream::<()>(kind);
    match LiveSource::of(kind) {
        LiveSource::Sql(SqlEngine::Pg) => {
            second_cdc_run_beside_a_live_one(CdcScenario::pg(
                "oc_cdc2",
                "id BIGINT PRIMARY KEY, v BIGINT",
            ));
        }
        LiveSource::Sql(SqlEngine::Mysql) => {
            second_cdc_run_beside_a_live_one(CdcScenario::mysql(
                "oc_cdc2",
                "id BIGINT PRIMARY KEY, v BIGINT",
            ));
        }
        LiveSource::Sql(SqlEngine::Mssql) => {
            second_cdc_run_beside_a_live_one(CdcScenario::mssql(
                "oc_cdc2",
                "id BIGINT PRIMARY KEY, v BIGINT",
            ));
        }
        #[cfg(feature = "oracle")]
        LiveSource::Sql(SqlEngine::Oracle) => {
            second_cdc_run_beside_a_live_one(CdcScenario::oracle_with("oc_cdc2", |r, _| r));
        }
        LiveSource::Mongo => {
            second_cdc_run_beside_a_live_one(CdcScenario::mongo_with("oc_cdc2", |r, _| r));
        }
    }
}

/// SQL Server itself refuses the TRUNCATE of a captured table (Msg 4711), so the rows stay and the stream delivers the change after it.
fn mssql_refuses_to_truncate_a_captured_table() {
    let mut s = CdcScenario::mssql("oc_trunc", "id BIGINT PRIMARY KEY, v BIGINT");
    s.insert(1);
    s.settle();
    s.rig.run_ok();
    mssql_cdc_exec(&format!(
        "BEGIN TRY TRUNCATE TABLE dbo.{}; THROW 50001, 'the TRUNCATE of a captured table ran', 1; END TRY \
         BEGIN CATCH IF ERROR_NUMBER() <> 4711 THROW; END CATCH",
        s.table
    ));
    s.insert(2);
    s.settle();
    s.rig.run_ok();
    assert_eq!(
        s.id_v_pairs(),
        [(1, 1), (2, 2)],
        "the refused TRUNCATE kept the row"
    );
    assert_eq!(
        parquet_rows(&s.rig.out_dir()),
        2,
        "each insert is delivered once"
    );
}

/// The operator-contract row `cdc_truncate_code` on the source `kind`.
fn a_cdc_truncate_is_refused_by_code(kind: SourceType) {
    needs_stream::<()>(kind);
    match LiveSource::of(kind) {
        LiveSource::Sql(SqlEngine::Pg) => {
            let said = truncate_is_refused_by_code(
                CdcScenario::pg_in_its_own_database("oc_trunc", "id BIGINT PRIMARY KEY, v BIGINT"),
                advance_the_slot,
            );
            assert!(
                said.contains("First get the slot past this commit:"),
                "the refusal names PostgreSQL's own first step:\n{said}"
            );
        }
        LiveSource::Sql(SqlEngine::Mysql) => {
            truncate_is_refused_by_code(
                CdcScenario::mysql("oc_trunc", "id BIGINT PRIMARY KEY, v BIGINT"),
                |_| {},
            );
        }
        LiveSource::Sql(SqlEngine::Mssql) => {
            mssql_refuses_to_truncate_a_captured_table();
        }
        #[cfg(feature = "oracle")]
        LiveSource::Sql(SqlEngine::Oracle) => {
            let s = CdcScenario::oracle_with("oc_trunc", |r, _| r);
            truncate_is_refused_by_code(s, |_| {});
        }
        LiveSource::Mongo => {
            let s = CdcScenario::mongo_with("oc_trunc", |r, _| r);
            truncate_is_refused_by_code(s, |_| {});
        }
    }
}

/// SQL Server's capture instance follows the renamed table, so the stream refuses the other table under the configured name, every cycle.
fn the_table_its_capture_instance_does_not_follow_is_refused() {
    let mut s = CdcScenario::mssql("oc_repl", "id BIGINT PRIMARY KEY, v BIGINT");
    s.insert(1);
    s.settle();
    s.rig.run_ok();
    s.replace_table(7, false);
    let mismatch = "RIVET_CONFIG_CDC_CAPTURE_INSTANCE_MISMATCH";
    for _ in 0..2 {
        assert_refused(&s.rig.run(), Refused::by_code(mismatch, 1));
    }
    assert_eq!(
        parquet_rows(&s.rig.out_dir()),
        1,
        "nothing was read past it"
    );
}

/// The operator-contract row `cdc_table_replaced_code` on the source `kind`.
fn a_replaced_cdc_table_is_refused_by_code(kind: SourceType) {
    needs_stream::<()>(kind);
    for recreated in [false, true] {
        let vanish = |s: &mut CdcScenario| s.replace_table(7, recreated);
        match LiveSource::of(kind) {
            LiveSource::Sql(SqlEngine::Pg) => {
                for text in [false, true] {
                    let s = pg_on_its_own_slot("oc_repl", text);
                    let first = if text {
                        advance_the_slot
                    } else {
                        drop_the_slot_accept_cannot_keep
                    };
                    let said = rows_gone_unlogged_are_refused_by_code(s, vanish, first);
                    assert_eq!(said.contains("rivet state accept"), text, "{said}");
                    let new_slot = "First drop the slot: SELECT pg_drop_replication_slot(";
                    assert_eq!(said.contains(new_slot), !text, "{said}");
                }
            }
            LiveSource::Sql(SqlEngine::Mysql) => {
                let s = CdcScenario::mysql("oc_repl", "id BIGINT PRIMARY KEY, v BIGINT");
                rows_gone_unlogged_are_refused_by_code(s, vanish, |_| {});
            }
            LiveSource::Sql(SqlEngine::Mssql) => {
                return the_table_its_capture_instance_does_not_follow_is_refused();
            }
            #[cfg(feature = "oracle")]
            LiveSource::Sql(SqlEngine::Oracle) => {
                let s = CdcScenario::oracle_with("oc_repl", |r, _| r);
                rows_gone_unlogged_are_refused_by_code(s, vanish, |_| {});
            }
            LiveSource::Mongo => {
                let s = CdcScenario::mongo_with("oc_repl", |r, _| r);
                rows_gone_unlogged_are_refused_by_code(s, vanish, |_| {});
            }
        }
    }
}

/// The wrong remedy that moves the destination's files out and nothing else: the refusal `still` stands.
fn moves_the_files_only(still: Refused<'_>) -> Remedy<'_> {
    Remedy::wrong(
        "moves the destination's files out and nothing else",
        Then::Refuses(still),
        |r| {
            let out = r.out_dir();
            std::fs::rename(&out, out.with_extension("aside")).expect("move the parts");
            std::fs::create_dir_all(&out).expect("recreate the destination");
        },
    )
}

/// `b` dropped and `c` added between a write and the run that reads it: refused by code on every run, and adding `b` back delivers each value under the name it was written by.
fn a_replaced_column_is_refused_until_put_back(
    mut s: CdcScenario,
    exec: impl Fn(&str),
    taken: &dyn Fn(&mut Rig),
) {
    let pair = |id: &str, cell: &str| (id.to_string(), cell.to_string());
    let t = s.table.clone();
    s.rig.run_ok();
    s.sql(&insert_into(&t, "id, v, b", "1, 10, '007'"));
    s.sql(&format!(
        "ALTER TABLE {t} DROP COLUMN b, ADD COLUMN c BIGINT"
    ));
    s.sql(&insert_into(&t, "id, v, c", "2, 20, 5"));
    s.sql(&format!("DELETE FROM {t} WHERE id = 1"));
    s.rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        COLUMN_REPLACED,
        vec![
            moves_the_files_only(COLUMN_REPLACED),
            Remedy::new(
                "add `b` back to the table with the type it had",
                Then::DeliversTheSource,
                |r| {
                    exec(&format!("ALTER TABLE {t} ADD COLUMN b VARCHAR(16)"));
                    taken(r);
                },
            ),
        ],
    );
    assert_eq!(
        delivered_cells(&read_all_parts(&s.rig.out_dir()), "b"),
        [pair("1", "007")]
    );
    assert_eq!(
        delivered_cells(&read_all_parts(&s.rig.out_dir()), "c"),
        [pair("2", "5")]
    );
    s.sql(&format!("ALTER TABLE {t} DROP COLUMN b"));
    s.sql(&insert_into(&t, "id, v, c", "3, 30, 6"));
    s.rig.run_ok();
    assert_eq!(
        delivered_cells(&read_all_parts(&s.rig.out_dir()), "c"),
        [pair("2", "5"), pair("3", "6")]
    );
}

/// The operator-contract row `cdc_replaced_column_code` on the source `kind`.
fn a_cdc_column_replaced_after_the_write_never_takes_its_value(kind: SourceType) {
    const COLS: &str = "id BIGINT PRIMARY KEY, v BIGINT, b VARCHAR(16)";
    needs_stream::<()>(kind);
    match LiveSource::of(kind) {
        LiveSource::Sql(SqlEngine::Pg) => a_replaced_column_is_refused_until_put_back(
            CdcScenario::pg_with("oc_repl", COLS, |r, _| r),
            |q| {
                postgres::Client::connect(postgres_cdc_url(), postgres::NoTls)
                    .and_then(|mut c| c.batch_execute(q))
                    .expect(q)
            },
            &accepts_what_no_log_tells,
        ),
        LiveSource::Sql(SqlEngine::Mysql) => a_replaced_column_is_refused_until_put_back(
            CdcScenario::mysql_with("oc_repl", COLS, |r, _| r),
            |q| mysql::prelude::Queryable::query_drop(&mut cdc_conn(), q).expect(q),
            &accepts_what_no_log_tells,
        ),
        LiveSource::Sql(SqlEngine::Mssql) => {
            let mut s = CdcScenario::mssql("oc_repl", COLS);
            let t = s.table.clone();
            s.sql(&insert_into(&t, "id, v, b", "1, 10, '007'"));
            s.settle();
            mssql_cdc_exec(&format!("ALTER TABLE dbo.{t} DROP COLUMN b"));
            mssql_cdc_exec(&format!("ALTER TABLE dbo.{t} ADD c BIGINT"));
            let ci = format!("{t}_c");
            let _second = MssqlCdcTable {
                table: t.clone(),
                ci: ci.clone(),
            };
            s.rig.refuses_twice_and_walks_out(
                &["run"],
                &[],
                INSTANCE_LACKS_A_COLUMN,
                vec![
                    moves_the_files_only(INSTANCE_LACKS_A_COLUMN),
                    Remedy::new(
                        "Re-enable the table with the full column list",
                        Then::DeliversTheSource,
                        |r| {
                            enable_cdc(&t, &ci);
                            r.replace_cdc_line(
                                "capture_instance",
                                &format!("capture_instance: {ci}"),
                            );
                            apply_rebaseline_remedy(r, false);
                        },
                    ),
                ],
            );
        }
        #[cfg(feature = "oracle")]
        LiveSource::Sql(SqlEngine::Oracle) => {
            let mut s = CdcScenario::oracle_cols_with(
                "oc_repl",
                "id NUMBER(18) PRIMARY KEY, v NUMBER(18), b VARCHAR2(16)",
                |r, _| r,
            );
            s.rig.run_ok();
            let t = s.table.clone();
            s.sql(&insert_into(&t, "id, v, b", "1, 10, '007'"));
            s.sql(&format!("ALTER TABLE {t} DROP COLUMN b"));
            s.sql(&format!("ALTER TABLE {t} ADD (c NUMBER(18))"));
            s.rig.refuses_twice_and_walks_out(
                &["run"],
                &[],
                COLUMN_REPLACED,
                vec![moves_the_files_only(COLUMN_REPLACED), rebaseline(false)],
            );
        }
        LiveSource::Mongo => {
            let db = unique_name("oc_repl");
            let m = MongoTest::connect(mongo_rs_port(), &db);
            let _db = MongoDbGuard {
                port: mongo_rs_port(),
                db: db.clone(),
            };
            m.create_empty_collection("t");
            let rig = Rig::mongo_cdc("t").source_url(&MongoTest::url(mongo_rs_port(), &db));
            rig.run_ok();
            m.upsert_set("t", 1, "b", "007");
            m.run_command_on(
                &db,
                mongodb::bson::doc! { "update": "t", "updates": [
                    { "q": { "_id": 1 }, "u": { "$unset": { "b": "" }, "$set": { "c": 5 } } },
                ] },
            )
            .expect("replace the field");
            rig.run_ok();
            assert_eq!(
                delivered_documents(&read_all_parts(&rig.out_dir())),
                [r#"{"_id":1,"b":"007"}"#, r#"{"_id":1,"c":5}"#]
            );
        }
    }
}

/// The operator-contract row `log_gone_before_the_first_changes_run` on the source `kind`.
fn retained_changes_removed_before_the_first_changes_run_are_refused_by_code(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(SqlEngine::Pg) => {
            needs_stream::<()>(kind);
            pg_dropped_slot_is_refused_by_code(false);
        }
        LiveSource::Sql(SqlEngine::Mysql) => {
            needs::<(Alone<MysqlPrimary>, MysqlReplica)>();
            mysql_binlogs_purged_past_the_checkpoint(false);
        }
        LiveSource::Sql(SqlEngine::Mssql) => {
            needs_stream::<()>(kind);
            mssql_cleanup_past_the_checkpoint(false);
        }
        #[cfg(feature = "oracle")]
        LiveSource::Sql(SqlEngine::Oracle) => no_cell(kind),
        LiveSource::Mongo => {
            needs::<()>();
            mongo_oplog_rolled_past_the_checkpoint(false);
        }
    }
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_refused_cdc_run_on_a_missing_table_leaves_no_slot_postgres() {
    let _postgres_cdc = needs::<PostgresCdc>();
    pg_cdc_missing_table_leaves_no_slot(true);
}

/// The operator-contract row `refused_changes_only_cdc_run_leaves_a_slot` on the source `kind`.
fn a_refused_cdc_run_leaves_no_checkpoint(kind: SourceType) {
    if kind == SourceType::Mongo {
        needs_stream::<Mongo>(kind);
    } else {
        needs_stream::<()>(kind);
    }
    match LiveSource::of(kind) {
        LiveSource::Sql(SqlEngine::Pg) => {
            pg_cdc_missing_table_leaves_no_slot(false);
        }
        LiveSource::Sql(SqlEngine::Mysql) => a_refused_cdc_run_leaves_no_checkpoint_on_mysql(),
        LiveSource::Sql(SqlEngine::Mssql) => {
            a_refused_cdc_run_leaves_no_checkpoint_on_mssql();
        }
        #[cfg(feature = "oracle")]
        LiveSource::Sql(SqlEngine::Oracle) => a_refused_cdc_run_leaves_no_checkpoint_on_oracle(),
        LiveSource::Mongo => a_refused_cdc_run_leaves_no_checkpoint_on_mongo(),
    }
}

/// The operator-contract row `first_cdc_run_refused_after_its_anchor` on the source `kind`.
fn a_first_cdc_run_refused_after_its_anchor_releases_it(kind: SourceType) {
    needs_stream::<()>(kind);
    match LiveSource::of(kind) {
        LiveSource::Sql(SqlEngine::Pg) => {
            pg_cdc_first_run_refused_after_the_anchor_releases_it();
        }
        LiveSource::Sql(SqlEngine::Mysql) => {
            a_first_cdc_run_refused_after_its_anchor_releases_it_on_mysql()
        }
        LiveSource::Sql(SqlEngine::Mssql) => {
            a_first_cdc_run_refused_after_its_anchor_releases_it_on_mssql()
        }
        #[cfg(feature = "oracle")]
        LiveSource::Sql(SqlEngine::Oracle) => {
            a_first_cdc_run_refused_after_its_anchor_releases_it_on_oracle()
        }
        LiveSource::Mongo => no_cell(kind),
    }
}

/// RESULTS 16: a first PostgreSQL CDC run refused after its baseline began leaves no replication slot and no recorded capture, and the corrected config then delivers the source.
fn pg_cdc_first_run_refused_after_the_anchor_releases_it() {
    let slot = unique_name("oc_relslot");
    let _guard = Slot::new(slot.clone());
    let table = unique_name("oc_rel");
    let _table = PgTable::adopt_on(postgres_cdc_url(), table.clone());
    let mut pg = postgres::Client::connect(postgres_cdc_url(), postgres::NoTls)
        .expect("connect postgres-cdc");
    pg.batch_execute(&format!(
        "CREATE TABLE {table} (id BIGINT PRIMARY KEY, ts TIMESTAMP); \
         INSERT INTO {table} SELECT g, TIMESTAMP '2024-01-01' + g * INTERVAL '1 second' FROM generate_series(1, 5) g"
    ))
    .expect("create and seed the table");
    let mut rig =
        with_a_refused_baseline(Rig::pg_cdc(&table, &slot), "columns: {ts: timestamp_ns}");
    rig.refuses_twice_then(
        &["run"],
        &[],
        Refused::by_code("RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH", 1),
        vec![Remedy::new(
            "columns",
            Then::DeliversTheSource,
            |r| {
                let slots: i64 = pg
                    .query_one(
                        "SELECT COUNT(*) FROM pg_replication_slots WHERE slot_name = $1",
                        &[&slot],
                    )
                    .expect("pg_replication_slots")
                    .get(0);
                assert_eq!(
                    slots, 0,
                    "a first CDC run refused after its anchor left its replication slot"
                );
                let rows = r.state_count(
                    "SELECT COUNT(*) FROM export_state WHERE export_name = '{export}' AND stream IS NOT NULL",
                );
                assert_eq!(
                    rows, 0,
                    "a first CDC run refused after its anchor left its captured_tables record"
                );
                r.rebuilt(|r| r.restage("cdc", &[]));
            },
        )],
    );
}

fn a_first_cdc_run_refused_after_its_anchor_releases_it_on_mysql() {
    use mysql::prelude::Queryable as _;
    let table = unique_name("oc_rel");
    let _table = MysqlCdcTable(table.clone());
    mysql::Conn::new(mysql_cdc_url())
        .expect("connect mysql-cdc")
        .query_drop(format!(
            "CREATE TABLE {table} (id BIGINT PRIMARY KEY, ts DATETIME(6)); \
             INSERT INTO {table} VALUES (1, '2024-01-01 00:00:01'), (2, '2024-01-01 00:00:02'), (3, '2024-01-01 00:00:03'), (4, '2024-01-01 00:00:04'), (5, '2024-01-01 00:00:05')"
        ))
        .expect("create and seed the table");
    let mut rig = with_a_refused_baseline(Rig::mysql_cdc(&table), "columns: {ts: timestamp_ns}");
    rig.refuses_twice_then(
        &["run"],
        &[],
        Refused::by_code("RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH", 1),
        vec![Remedy::new(
            "columns",
            Then::DeliversTheSource,
            |r| {
                assert!(
                    !r.checkpoint().exists(),
                    "a first CDC run refused after its anchor left its checkpoint"
                );
                let rows = r.state_count(
                    "SELECT COUNT(*) FROM export_state WHERE export_name = '{export}' AND stream IS NOT NULL",
                );
                assert_eq!(
                    rows, 0,
                    "a first CDC run refused after its anchor left its captured_tables record"
                );
                r.rebuilt(|r| r.restage("cdc", &[]));
            },
        )],
    );
}

fn a_first_cdc_run_refused_after_its_anchor_releases_it_on_mssql() {
    let table = unique_name("oc_rel");
    let ci = format!("dbo_{table}");
    mssql_cdc_exec(&format!(
        "CREATE TABLE dbo.{table} (id BIGINT PRIMARY KEY, v FLOAT); \
         INSERT INTO dbo.{table} VALUES (1, 11), (2, 12), (3, 13), (4, 14), (5, 15)"
    ));
    let _table = MssqlCdcTable {
        table: table.clone(),
        ci: ci.clone(),
    };
    enable_cdc(&table, &ci);
    let mut rig = with_a_refused_baseline(Rig::mssql_cdc(&table, &ci), "columns: {v: string}");
    rig.refuses_twice_then(
        &["run"],
        &[],
        Refused::by_code("RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH", 1),
        vec![Remedy::new(
            "columns",
            Then::DeliversTheSource,
            |r| {
                assert!(
                    !r.checkpoint().exists(),
                    "a first CDC run refused after its anchor left its checkpoint"
                );
                let rows = r.state_count(
                    "SELECT COUNT(*) FROM export_state WHERE export_name = '{export}' AND stream IS NOT NULL",
                );
                assert_eq!(
                    rows, 0,
                    "a first CDC run refused after its anchor left its captured_tables record"
                );
                r.rebuilt(|r| r.restage("cdc", &[]));
            },
        )],
    );
}

#[cfg(feature = "oracle")]
fn a_first_cdc_run_refused_after_its_anchor_releases_it_on_oracle() {
    let t = OracleTable::create("oc_rel", "id NUMBER(18) PRIMARY KEY, dt DATE");
    ora_exec(&format!(
        "ALTER TABLE {} ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS",
        t.name()
    ));
    ora_exec(&format!("GRANT SELECT ON {} TO c##rivetcdc", t.name()));
    for id in 1..=5 {
        ora_exec(&format!(
            "INSERT INTO {} VALUES ({id}, TO_DATE('2024-03-15 13:14:0{id}', 'YYYY-MM-DD HH24:MI:SS'))",
            t.name()
        ));
    }
    let mut rig = with_a_refused_baseline(Rig::oracle_cdc(t.name()), "columns: {DT: date}");
    rig.refuses_twice_then(
        &["run"],
        &[],
        Refused::by_code("RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5),
        vec![Remedy::new(
            "timestamp",
            Then::DeliversTheSource,
            |r| {
                assert!(
                    !r.checkpoint().exists(),
                    "a first CDC run refused after its anchor left its checkpoint"
                );
                let rows = r.state_count(
                    "SELECT COUNT(*) FROM export_state WHERE export_name = '{export}' AND stream IS NOT NULL",
                );
                assert_eq!(
                    rows, 0,
                    "a first CDC run refused after its anchor left its captured_tables record"
                );
                r.rebuilt(|r| r.restage("cdc", &[]));
            },
        )],
    );
}

/// The MySQL twin of RESULTS 15: a first CDC run refused for a table that does not exist leaves no checkpoint, and creating the table then runs.
fn a_refused_cdc_run_leaves_no_checkpoint_on_mysql() {
    use mysql::prelude::Queryable as _;
    let table = unique_name("oc_absent");
    let _table = MysqlCdcTable(table.clone());
    let mut rig = Rig::mysql_cdc(&table);
    rig.refuses_twice_then(
        &["run"],
        &[],
        Refused::by_code("RIVET_SOURCE_TABLE_NOT_FOUND", 1),
        vec![Remedy::new(
            "Create the table",
            Then::DeliversTheSource,
            |_| {
                mysql::Conn::new(mysql_cdc_url())
                    .expect("connect mysql-cdc")
                    .query_drop(format!(
                        "CREATE TABLE {table} (id BIGINT PRIMARY KEY, v BIGINT)"
                    ))
                    .expect("create the table the refusal named");
            },
        )],
    );
}

/// The SQL Server twin of RESULTS 15: a first CDC run refused for a capture instance over part of the columns leaves no checkpoint, and enabling the whole table then runs.
fn a_refused_cdc_run_leaves_no_checkpoint_on_mssql() {
    let (table, ci, _guard) = mssql_stdout_table("oc_nolckpt", Some("id,keep,last"));
    let mut rig = Rig::mssql_cdc(&table, &ci);
    rig.refuses_twice_then(
        &["run"],
        &[],
        Refused::by_code(CDC_PREREQUISITE, 1),
        vec![Remedy::new(
            "Re-enable the table with the full column list",
            Then::DeliversTheSource,
            |r| {
                assert!(!r.checkpoint().exists(), "a refused run left its checkpoint");
                mssql_cdc_exec(&format!(
                    "EXEC sys.sp_cdc_disable_table @source_schema=N'dbo', @source_name=N'{table}', @capture_instance=N'{ci}'; \
                     DELETE FROM dbo.{table}"
                ));
                enable_cdc(&table, &ci);
            },
        )],
    );
}

/// The MongoDB twin of RESULTS 15: a first CDC run refused on a standalone server leaves no checkpoint, and the same export on a replica set then runs.
fn a_refused_cdc_run_leaves_no_checkpoint_on_mongo() {
    let (url, _m, _guard) = mongo_db("oc_nolckpt", 3);
    let db = unique_name("oc_nolckpt");
    let port = mongo_rs_port();
    let _rs_guard = MongoDbGuard {
        port,
        db: db.clone(),
    };
    MongoTest::connect(port, &db).create_empty_collection("t");
    let mut rig = Rig::mongo_cdc("t").source_url(&url);
    rig.refuses_twice_then(
        &["run"],
        &[],
        Refused::by_code(CDC_PREREQUISITE, 1),
        vec![Remedy::new("replica set", Then::DeliversTheSource, |r| {
            assert!(
                !r.checkpoint().exists(),
                "a refused run left its checkpoint"
            );
            r.rebuilt(|r| r.source_url(&MongoTest::url(port, &db)));
        })],
    );
}

/// The Oracle twin of RESULTS 15: a first CDC run refused for a table without all-column logging leaves no checkpoint, and adding the logging then runs.
#[cfg(feature = "oracle")]
fn a_refused_cdc_run_leaves_no_checkpoint_on_oracle() {
    let t = OracleTable::create("oc_nolckpt", "id NUMBER(18) PRIMARY KEY, v NUMBER(18)");
    ora_exec(&format!("GRANT SELECT ON {} TO c##rivetcdc", t.name()));
    let name = t.name().to_string();
    let mut rig = Rig::oracle_cdc(t.name());
    rig.refuses_twice_then(
        &["run"],
        &[],
        Refused::by_code(CDC_PREREQUISITE, 1),
        vec![Remedy::new(
            "supplemental",
            Then::DeliversTheSource,
            move |r| {
                assert_eq!(
                    std::fs::metadata(r.checkpoint()).map(|m| m.len()).ok(),
                    None,
                    "a first CDC run refused for its prerequisite left its checkpoint"
                );
                ora_exec(&format!(
                    "ALTER TABLE {name} ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS"
                ));
            },
        )],
    );
}

/// The operator-contract row `doctor_cdc_prerequisite` on the source `kind`.
fn doctor_is_not_green_where_the_cdc_run_refuses(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(SqlEngine::Pg) => {
            doctor_agrees_on_a_server_without_logical_wal();
        }
        LiveSource::Sql(SqlEngine::Mysql) => {
            needs::<(Alone<MysqlPrimary>, MysqlReplicaNolog)>();
            doctor_is_not_green_where_the_cdc_run_refuses_on_mysql()
        }
        LiveSource::Sql(SqlEngine::Mssql) => {
            needs_stream::<()>(kind);
            let table = unique_name("oc_nocap");
            mssql_cdc_exec(&format!(
                "CREATE TABLE dbo.{table} (id BIGINT PRIMARY KEY, v BIGINT)"
            ));
            let _table = MssqlCdcTable {
                table: table.clone(),
                ci: format!("dbo_{table}"),
            };
            doctor_agrees_where_the_stream_is_refused(Rig::mssql_cdc(
                &table,
                &format!("dbo_{table}"),
            ));
        }
        #[cfg(feature = "oracle")]
        LiveSource::Sql(SqlEngine::Oracle) => {
            needs_stream::<()>(kind);
            let t = OracleTable::create("oc_nolog", "id NUMBER(18) PRIMARY KEY, v NUMBER(18)");
            ora_exec(&format!("GRANT SELECT ON {} TO c##rivetcdc", t.name()));
            doctor_agrees_where_the_stream_is_refused(Rig::oracle_cdc(t.name()));
        }
        LiveSource::Mongo => {
            let (url, _m, _guard) = mongo_db("oc_standalone", 3);
            doctor_agrees_where_the_stream_is_refused(Rig::mongo_cdc("t").source_url(&url));
        }
    }
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn removing_page_size_runs_after_the_heterogeneous_id_refusal_mongo() {
    mongo_heterogeneous_resume_remedy();
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_that_never_connected_keeps_the_export_complete_s3() {
    let (_pg, minio) = needs::<(Postgres, Minio)>();
    ensure_minio_bucket(NOCONN_BUCKET);
    let (rig, prefix, _guard) = noconn_on_a_store();
    never_connected(
        rig.dest_s3(NOCONN_BUCKET, &prefix, &minio.url()),
        SqlEngine::Pg.url(),
        MINIO_ENV,
        &Store::S3(prefix),
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_that_never_connected_keeps_the_export_complete_gcs() {
    let (_pg, gcs) = needs::<(Postgres, FakeGcs)>();
    ensure_gcs_bucket(NOCONN_BUCKET);
    let (rig, prefix, _guard) = noconn_on_a_store();
    never_connected(
        rig.dest_gcs(NOCONN_BUCKET, &prefix, &gcs.url()),
        SqlEngine::Pg.url(),
        &[],
        &Store::Gcs(prefix),
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_that_never_connected_keeps_the_export_complete_azure() {
    let (_pg, _azurite) = needs::<(Postgres, Azurite)>();
    ensure_azure_container(NOCONN_BUCKET);
    let (rig, prefix, _guard) = noconn_on_a_store();
    never_connected(
        rig.dest_azure(NOCONN_BUCKET, &prefix),
        SqlEngine::Pg.url(),
        &[("RIVET_TEST_AZURITE_KEY", AZURITE_KEY)],
        &Store::Azure(prefix),
    );
}

/// The operator-contract row `wave_retry_after_failed_before_first_write` on the source `kind`.
fn a_wave_retry_reruns_the_export_whose_last_run_never_connected(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            wave_retry_sql(engine);
        }
        LiveSource::Mongo => {
            let (url, _m, _guard) = mongo_db("oc_retry", 20);
            wave_retry_after_never_connected(Rig::mongo_batch("t").source_url(&url), &url, || {});
        }
    }
}

/// The operator-contract row `forced_resume_beside` on the source `kind`.
fn a_forced_resume_over_a_complete_prefix_lands_beside_it(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            forced_resume_beside_sql(engine);
        }
        LiveSource::Mongo => {
            let (url, _m, _guard) = mongo_db("oc_beside", ROWS);
            forced_resume_beside(
                Rig::mongo_batch("t")
                    .source_url(&url)
                    .mongo("page_size: 10, resume: true"),
                0,
            );
        }
    }
}

/// The operator-contract row `forced_resume_over_a_marker` on the source `kind`.
fn a_forced_resume_keeps_the_marker_until_it_writes(kind: SourceType) {
    forced_resume_over_a_marker(kind);
}

/// The operator-contract row `failed_after_a_part` on the source `kind`.
fn a_run_that_failed_after_a_part_withdraws_the_marker(kind: SourceType) {
    failed_after_a_part(kind);
}

/// The operator-contract row `source_lost_after_a_file` on the source `kind`.
fn a_run_that_lost_its_source_after_a_file_keeps_the_cause(kind: SourceType) {
    source_lost_after_a_file(kind);
}

/// The operator-contract row `failed_run_parts_go` on the source `kind`.
fn the_parts_of_a_failed_run_go_with_the_next_run(kind: SourceType) {
    failed_run_parts_go(kind);
}

/// The operator-contract row `temp_files_of_a_killed_run` on the source `kind`.
fn the_temp_files_of_a_killed_run_go_with_the_next_run(kind: SourceType) {
    temp_files_of_a_killed_run(kind);
}

/// The operator-contract row `resume_failed_before_first_write` on the source `kind`.
fn a_resume_that_never_connected_leaves_the_unfinished_run_as_it_was(kind: SourceType) {
    resume_never_connected(sql(kind));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_into_a_missing_bucket_is_refused_by_code_s3() {
    let (minio, _pg) = needs::<(Minio, Postgres)>();
    let bucket = unique_name("oc-runnobucket").replace('_', "-");
    let (table, _guard) = id_v_table(SqlEngine::Pg, "oc_runnobucket", 3);
    let rig = Rig::pg_batch(&table).dest_s3(&bucket, "p", &minio.url());
    run_into_a_missing_bucket(&rig, &bucket, true, MINIO_ENV);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_into_a_missing_bucket_is_refused_by_code_gcs() {
    let (gcs, _pg) = needs::<(FakeGcs, Postgres)>();
    let bucket = unique_name("oc_runnobucket");
    let (table, _guard) = id_v_table(SqlEngine::Pg, "oc_runnobucket", 3);
    let rig = Rig::pg_batch(&table).dest_gcs(&bucket, "p", &gcs.url());
    run_into_a_missing_bucket(&rig, &bucket, true, &[]);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_into_a_missing_bucket_is_refused_by_code_azure() {
    let (_azurite, _pg) = needs::<(Azurite, Postgres)>();
    let bucket = unique_name("oc-runnobucket").replace('_', "-");
    let (table, _guard) = id_v_table(SqlEngine::Pg, "oc_runnobucket", 3);
    let rig = Rig::pg_batch(&table).dest_azure(&bucket, "p");
    run_into_a_missing_bucket(
        &rig,
        &bucket,
        true,
        &[("RIVET_TEST_AZURITE_KEY", AZURITE_KEY)],
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_fails_on_a_missing_bucket_s3() {
    let minio = needs::<Minio>();
    let rig = Rig::pg_batch("oc_nobucket").dest_s3(
        &unique_name("oc-nobucket").replace('_', "-"),
        "p",
        &minio.url(),
    );
    validate_on_a_missing_bucket(rig, MINIO_ENV);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_reads_an_empty_prefix_of_an_existing_bucket_as_legacy_s3() {
    let minio = needs::<Minio>();
    ensure_minio_bucket(EMPTY_PREFIX_BUCKET);
    let rig = Rig::pg_batch("oc_emptyprefix").dest_s3(
        EMPTY_PREFIX_BUCKET,
        &unique_name("p"),
        &minio.url(),
    );
    validate_on_an_empty_prefix(rig, MINIO_ENV);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_fails_on_a_missing_bucket_gcs() {
    let gcs = needs::<FakeGcs>();
    validate_on_a_missing_bucket(
        Rig::pg_batch("oc_nobucket").dest_gcs(&unique_name("oc_nobucket"), "p", &gcs.url()),
        &[],
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_reads_an_empty_prefix_of_an_existing_bucket_as_legacy_gcs() {
    let gcs = needs::<FakeGcs>();
    ensure_gcs_bucket(EMPTY_PREFIX_BUCKET);
    let rig = Rig::pg_batch("oc_emptyprefix").dest_gcs(
        EMPTY_PREFIX_BUCKET,
        &unique_name("p"),
        &gcs.url(),
    );
    validate_on_an_empty_prefix(rig, &[]);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_fails_on_a_missing_bucket_azure() {
    let _azurite = needs::<Azurite>();
    let rig =
        Rig::pg_batch("oc_nobucket").dest_azure(&unique_name("oc-nobucket").replace('_', "-"), "p");
    validate_on_a_missing_bucket(rig, &[("RIVET_TEST_AZURITE_KEY", AZURITE_KEY)]);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_reads_an_empty_prefix_of_an_existing_bucket_as_legacy_azure() {
    let _azurite = needs::<Azurite>();
    ensure_azure_container(EMPTY_PREFIX_BUCKET);
    let rig = Rig::pg_batch("oc_emptyprefix").dest_azure(EMPTY_PREFIX_BUCKET, &unique_name("p"));
    validate_on_an_empty_prefix(rig, &[("RIVET_TEST_AZURITE_KEY", AZURITE_KEY)]);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_fails_on_a_recorded_delivery_that_is_gone_s3() {
    let (_pg, minio) = needs::<(Postgres, Minio)>();
    ensure_minio_bucket(EMPTY_PREFIX_BUCKET);
    let (table, _guard) = id_v_table(SqlEngine::Pg, "oc_deliverygone", 3);
    let prefix = unique_name("gone");
    let rig = Rig::pg_batch(&table).dest_s3(EMPTY_PREFIX_BUCKET, &prefix, &minio.url());
    validate_on_a_recorded_delivery_that_is_gone(rig, MINIO_ENV, || {
        minio_delete_prefix(EMPTY_PREFIX_BUCKET, &prefix)
    });
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_fails_on_a_recorded_delivery_that_is_gone_gcs() {
    let (_pg, gcs) = needs::<(Postgres, FakeGcs)>();
    ensure_gcs_bucket(EMPTY_PREFIX_BUCKET);
    let (table, _guard) = id_v_table(SqlEngine::Pg, "oc_deliverygone", 3);
    let prefix = unique_name("gone");
    let rig = Rig::pg_batch(&table).dest_gcs(EMPTY_PREFIX_BUCKET, &prefix, &gcs.url());
    validate_on_a_recorded_delivery_that_is_gone(rig, &[], || {
        assert!(fake_gcs_delete_prefix(EMPTY_PREFIX_BUCKET, &prefix) > 0);
    });
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_fails_on_a_recorded_delivery_that_is_gone_azure() {
    let (_pg, _azurite) = needs::<(Postgres, Azurite)>();
    ensure_azure_container(EMPTY_PREFIX_BUCKET);
    let (table, _guard) = id_v_table(SqlEngine::Pg, "oc_deliverygone", 3);
    let prefix = unique_name("gone");
    let rig = Rig::pg_batch(&table).dest_azure(EMPTY_PREFIX_BUCKET, &prefix);
    validate_on_a_recorded_delivery_that_is_gone(
        rig,
        &[("RIVET_TEST_AZURITE_KEY", AZURITE_KEY)],
        || azure_delete_prefix(EMPTY_PREFIX_BUCKET, &prefix),
    );
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle"]
fn range_chunking_takes_a_number_19_key_and_refuses_one_past_64_bits_oracle() {
    oracle_range_chunking_takes_a_number_19_key();
}

/// The operator-contract row `decimal_chunk_column_verdict_follows_the_estimate` on the source `kind`.
fn a_decimal_chunk_column_is_refused_whatever_the_row_estimate(kind: SourceType) {
    decimal_chunk_column_verdict(sql(kind));
}

/// The operator-contract row `keyless_table_verdict_follows_the_estimate` on the source `kind`.
fn a_keyless_table_is_refused_whatever_the_row_estimate(kind: SourceType) {
    keyless_table_verdict(sql(kind));
}

/// 2026-10-14 sweep P6: a `mode: cdc` export over a standalone MongoDB is refused by code, twice, before any checkpoint.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_export_on_a_standalone_server_is_refused_by_code_mongo() {
    let (url, _m, _guard) = mongo_db("oc_cdcstand", 3);
    let rig = Rig::mongo_cdc("t").source_url(&url);
    for cycle in 1..=2 {
        let out = rig.run();
        assert_refused(&out, Refused::by_code("RIVET_SOURCE_CDC_PREREQUISITE", 1));
        assert!(
            text(&out).contains("standalone") && !text(&out).contains("RawDocumentBuf"),
            "cycle {cycle}: the refusal names the standalone and carries no raw driver dump\n{}",
            text(&out)
        );
        assert_eq!(
            std::fs::read(rig.checkpoint()).ok(),
            None,
            "cycle {cycle}: the refused stream left no checkpoint"
        );
    }
}

/// A stream that names no capture instance is refused by `check` as by `doctor` and the run.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_change_stream_of_no_capture_instance_is_refused_by_check_doctor_and_run() {
    let _mssql_cdc = needs::<InTurn<MssqlCdc>>();
    let mut scn =
        CdcScenario::mssql_with("cdcw_noci", "id BIGINT PRIMARY KEY, v BIGINT", |r, t| {
            r.repoint(&format!("dbo.{t}"))
        });
    assert!(scn.rig.cli(&["check"]).status.success());
    scn.rig
        .replace_cdc_line("capture_instance:", "until_current: true");
    every_command_refuses(
        &scn.rig,
        false,
        Refused::by_code("RIVET_CONFIG_MODE_SETTING_INVALID", 1),
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_query_over_a_mongo_collection_is_refused_by_every_command() {
    let (url, _m, _guard) = mongo_db("oc_query", 3);
    let rig = Rig::mongo_batch("t").source_url(&url);
    every_command_accepts(&rig, 3);
    let rig = Rig::mongo_batch("t")
        .source_url(&url)
        .query("SELECT * FROM t");
    assert!(
        rig.cli(&["check"]).status.success(),
        "the whole collection is read"
    );
    let (server, _) = url.rsplit_once('/').unwrap();
    let want = Refused::by_code("RIVET_CONFIG_SOURCE_URL_INVALID", 1);
    every_command_refuses(&rig.source_url(server), true, want);
    let rig = Rig::mongo_batch("t").source_url(&url);
    every_command_refuses(
        &rig.query("SELECT _id FROM t"),
        true,
        Refused::by_code("RIVET_CONFIG_SOURCE_OPTION_UNSUPPORTED", 1),
    );
}

/// A row wider than 64 MiB, each value of it under `max_value_mb`, is delivered whole.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_row_over_sixty_four_megabytes_is_delivered() {
    let _mysql = needs::<Mysql>();
    let wide = "SELECT 1 AS id, REPEAT('a', 40000000) AS a, REPEAT('b', 40000000) AS b";
    let rig = Rig::mysql_batch("wide").query(wide);
    rig.run_ok();
    let parts = read_all_parts(&rig.out_dir());
    let widths = |i| {
        let texts = |b: &arrow::record_batch::RecordBatch| {
            arrow::util::display::array_value_to_string(b.column(i), 0)
                .unwrap()
                .len()
        };
        parts.iter().map(texts).collect::<Vec<_>>()
    };
    assert_eq!((widths(1), widths(2)), (vec![40_000_000], vec![40_000_000]));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_mysql_url_without_a_database_is_refused_by_every_command_and_by_check_strict() {
    let _mysql = needs::<Mysql>();
    let (rig, key, _guard) = full_rig(SourceType::Mysql, "oc_nodb", 3);
    let (server, _) = MYSQL_URL.rsplit_once('/').unwrap();
    let rig = rig
        .mode("chunked")
        .export_line(&format!("chunk_by_key: {key}"));
    every_command_accepts(&rig, 3);
    let rig = rig.source_url(server);
    let want = Refused::by_code("RIVET_CONFIG_SOURCE_URL_INVALID", 1);
    assert_refused(&rig.cli(&["check", "--strict"]), want);
    every_command_refuses(&rig, true, want);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn check_refuses_a_collection_that_does_not_exist_as_run_does_mongo() {
    let (url, _m, _guard) = mongo_db("oc_checkabsent", 1);
    let rig = Rig::mongo_batch("absent").source_url(&url);
    let (check, run) = (rig.cli(&["check"]), rig.run());
    let refusal = "does not exist — an export of it would succeed with 0 rows";
    assert!(
        !check.status.success() && text(&check).contains(refusal),
        "`check` is not green over a collection `run` refuses\n{}",
        text(&check)
    );
    assert_refused(
        &check,
        Refused::by_code("RIVET_SOURCE_COLLECTION_NOT_FOUND", 1),
    );
    assert!(
        text(&run).contains(refusal),
        "`run` refuses the absent collection\n{}",
        text(&run)
    );
    assert_refused(
        &run,
        Refused::by_code("RIVET_SOURCE_COLLECTION_NOT_FOUND", 1),
    );
    let present = Rig::mongo_batch("t").source_url(&url);
    assert!(
        present.cli(&["check"]).status.success(),
        "`check` stays green over a collection that exists"
    );
}

/// The operator-contract row `log_gone_after_a_changes_run` on the source `kind`.
fn retained_changes_removed_after_a_changes_run_are_refused_by_code(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(SqlEngine::Pg) => {
            needs_stream::<()>(kind);
            pg_dropped_slot_is_refused_by_code(true);
        }
        LiveSource::Sql(SqlEngine::Mysql) => {
            needs::<(Alone<MysqlPrimary>, MysqlReplica)>();
            mysql_binlogs_purged_past_the_checkpoint(true);
        }
        LiveSource::Sql(SqlEngine::Mssql) => {
            needs_stream::<()>(kind);
            mssql_cleanup_past_the_checkpoint(true);
        }
        #[cfg(feature = "oracle")]
        LiveSource::Sql(SqlEngine::Oracle) => no_cell(kind),
        LiveSource::Mongo => {
            needs::<()>();
            mongo_oplog_rolled_past_the_checkpoint(true);
        }
    }
}

/// An Oracle stream with a baseline and one drained change, with a third row waiting; returns it for the walk.
#[cfg(feature = "oracle")]
fn oracle_stream_with_a_change_waiting(label: &str, shape: impl FnOnce(Rig) -> Rig) -> CdcScenario {
    let mut s = CdcScenario::oracle_with(label, |r, _| shape(r.cdc("initial: snapshot")));
    s.insert(1);
    s.rig.run_ok();
    s.insert(2);
    s.rig.run_ok();
    s.insert(3);
    s
}

/// The common walk of an Oracle CDC data-loss refusal: refused twice by `code`; the checkpoint deleted alone is refused under the baseline; the re-baseline recipe as printed delivers the source.
#[cfg(feature = "oracle")]
fn oracle_walk_out_of(mut s: CdcScenario, code: &'static str) {
    s.rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        Refused::by_code(code, 5),
        vec![
            deletes_only_the_checkpoint(Then::Refuses(CHECKPOINT_INVALID)),
            rebaseline(true),
        ],
    );
}

/// MySQL: rows logged while the server had `binlog_row_metadata = MINIMAL` and reordered since cannot be named: refused as `RIVET_SOURCE_CDC_UNDECODABLE` (exit 5) on every run; the checkpoint deleted alone is refused under the baseline; with the server back on FULL the re-baseline recipe as printed delivers the source.
#[test]
#[ignore = "live: requires docker compose up -d mysql (:3306, log_bin=ON)"]
fn a_nameless_backlog_is_refused_by_code_mysql() {
    let mysql = needs::<Alone<Mysql>>();
    use mysql::prelude::Queryable as _;
    let (root_url, mut c, t) = crate::live_cdc::row_metadata_fixture("oc_nameless");
    let table = t.1.clone();
    let _meta = crate::live_cdc::RowMetadata::set(&mysql, &root_url, "FULL");
    c.query_drop(format!("INSERT INTO {table} VALUES (1,'AAA','BBB')"))
        .unwrap();
    let mut rig = Rig::mysql_cdc(&table)
        .source_url(&root_url)
        .cdc("initial: snapshot");
    rig.run_ok();
    c.query_drop("SET GLOBAL binlog_row_metadata=MINIMAL")
        .unwrap();
    c.query_drop(format!("INSERT INTO {table} VALUES (2,'CCC','DDD')"))
        .unwrap();
    c.query_drop("SET GLOBAL binlog_row_metadata=FULL").unwrap();
    c.query_drop(format!(
        "ALTER TABLE {table} MODIFY COLUMN b VARCHAR(9) AFTER id"
    ))
    .unwrap();
    c.query_drop(format!("INSERT INTO {table} VALUES (3,'EEE','FFF')"))
        .unwrap();
    rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        Refused::by_code("RIVET_SOURCE_CDC_UNDECODABLE", 5),
        vec![
            deletes_only_the_checkpoint(Then::Refuses(CHECKPOINT_INVALID)),
            rebaseline(true),
        ],
    );
}

/// A source value the output type cannot hold is refused as `RIVET_SOURCE_VALUE_UNREPRESENTABLE` (exit 5) on every run of a batch export; emptying the destination changes nothing; each remedy the text names (map the value in the export's `query:`, declare the column `text`) delivers the source.
fn an_unrepresentable_value_is_refused_by_code(e: SqlEngine) {
    e.alive();
    let (id, t) = (e.col("id"), e.col("t"));
    let (col_type, plain, hostile, mapped, cast_sentence) = match e {
        SqlEngine::Pg => (
            "TIMESTAMP",
            "'2024-01-01 00:00:00'",
            "'infinity'",
            format!("CASE WHEN {t} = 'infinity' THEN '9999-12-31' ELSE {t} END"),
            text_remedy(&t),
        ),
        SqlEngine::Mysql => (
            "BIGINT",
            "1",
            "9007199254740993",
            format!("CAST({t} AS CHAR)"),
            "Declare `decimal(20,0)` to keep the integer".to_string(),
        ),
        other @ SqlEngine::Mssql => {
            panic!("no unrepresentable-value fixture on {other:?}")
        }
        #[cfg(feature = "oracle")]
        other @ SqlEngine::Oracle => {
            panic!("no unrepresentable-value fixture on {other:?}")
        }
    };
    let (table, _guard) = e.create(
        "unrep",
        &format!("{id} {} PRIMARY KEY, {t} {col_type}", e.int64()),
    );
    e.exec(&format!(
        "INSERT INTO {table} ({id}, {t}) VALUES (1, {plain})"
    ));
    e.exec(&format!(
        "INSERT INTO {table} ({id}, {t}) VALUES (2, {hostile})"
    ));
    let mut rig = e
        .rig("unrep")
        .query(&format!("SELECT {id}, {t} FROM {table} ORDER BY {id}"));
    let declared = matches!(e, SqlEngine::Mysql);
    if declared {
        rig = rig.export_line("columns: { t: float8 }");
    }
    let same = Refused::by_code("RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5);
    let mut remedies = vec![
        Remedy::wrong(
            "empties the destination and runs again",
            Then::Refuses(same),
            |r| {
                for f in std::fs::read_dir(r.out_dir())
                    .expect("the destination")
                    .flatten()
                {
                    let _ = std::fs::remove_file(f.path());
                }
            },
        ),
        Remedy::new(&cast_sentence, Then::DeliversTheSource, {
            let (id, t, table) = (id.clone(), t.clone(), table.clone());
            move |r| {
                if declared {
                    r.set_export_lines(&["columns: { t: \"decimal(20,0)\" }"]);
                    return;
                }
                r.rebuilt(|rig| {
                    rig.query(&format!(
                        "SELECT {id}, {mapped} AS {t} FROM {table} ORDER BY {id}"
                    ))
                })
            }
        }),
    ];
    if declared {
        remedies.push(Remedy::new(
            "or remove the override",
            Then::DeliversTheSource,
            |r| r.set_export_lines(&[]),
        ));
    }
    if matches!(e, SqlEngine::Pg) {
        remedies.push(Remedy::new(&cast_sentence, Then::DeliversTheSource, |r| {
            r.set_export_lines(&["columns: { t: text }"])
        }));
    }
    rig.refuses_twice_and_walks_out(&["run"], &[], same, remedies);
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn an_unrepresentable_value_is_refused_by_code_postgres() {
    an_unrepresentable_value_is_refused_by_code(SqlEngine::Pg);
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn an_unrepresentable_value_is_refused_by_code_mysql() {
    an_unrepresentable_value_is_refused_by_code(SqlEngine::Mysql);
}

/// The column type, a plain value, a value the reader refuses as `RIVET_SOURCE_VALUE_UNREPRESENTABLE`, and the export line that makes it unreadable, on `e`.
fn worker_refusal_fixture(
    e: SqlEngine,
) -> (&'static str, &'static str, &'static str, &'static str) {
    match e {
        SqlEngine::Pg => ("TIMESTAMP", "'2024-01-01 00:00:00'", "'infinity'", ""),
        SqlEngine::Mysql => ("BIGINT", "1", "9007199254740993", "columns: { t: float8 }"),
        SqlEngine::Mssql => (
            "DATETIME2(7)",
            "'2024-01-01 00:00:00'",
            "'1600-01-01'",
            "columns: { t: timestamp_ns }",
        ),
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => (
            "NUMBER(10, 4)",
            "1.5",
            "1.2345",
            "columns: { t: \"decimal(10,2)\" }",
        ),
    }
}

/// A coded refusal met by one parallel worker exits as the same refusal does with one worker: its code and exit 5, on the keyset (`chunk_by_key`) and the range-chunk (`chunk_column`) fan-outs; the parallel run still names its runner's failure line.
fn a_refusal_in_one_worker_exits_as_with_one_worker(e: SqlEngine) {
    const N: i64 = 2000;
    let (table, _guard) = range_table(e, "oc_wref", N);
    let (col_type, plain, hostile, line) = worker_refusal_fixture(e);
    let (id, t) = (e.col("id"), e.col("t"));
    e.exec(&format!("ALTER TABLE {table} ADD {t} {col_type}"));
    e.exec(&format!("UPDATE {table} SET {t} = {plain}"));
    e.exec(&format!(
        "UPDATE {table} SET {t} = {hostile} WHERE {id} = {}",
        N - 50
    ));
    let refused = Refused::by_code("RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5);
    for (key, fan_out) in [
        ("chunk_by_key", "parallel keyset failed on"),
        ("chunk_column", "chunks failed:"),
    ] {
        for parallel in [1, 4] {
            let mut rig = e
                .rig(&table)
                .mode("chunked")
                .export_line(&format!("{key}: id"))
                .export_line("chunk_size: 200")
                .export_line(&format!("parallel: {parallel}"))
                .a_failed_run_may_leave(
                    &[
                        Leftover::OrphanPart,
                        Leftover::FileLog,
                        Leftover::ObservedSchema,
                    ],
                    "the value is met near the end of the key range: the pages and chunks read before it were written, and their parts, file_log rows and observed schema stay as the record of what the run wrote",
                );
            if !line.is_empty() {
                rig = rig.export_line(line);
            }
            let out = rig.run();
            assert_refused(&out, refused);
            assert_eq!(
                text(&out).contains(fan_out),
                parallel > 1,
                "{key}, parallel {parallel}: the runner that met the value is the one asked for"
            );
        }
    }
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn a_refusal_in_one_worker_exits_as_with_one_worker_postgres() {
    a_refusal_in_one_worker_exits_as_with_one_worker(SqlEngine::Pg);
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn a_refusal_in_one_worker_exits_as_with_one_worker_mysql() {
    a_refusal_in_one_worker_exits_as_with_one_worker(SqlEngine::Mysql);
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn a_refusal_in_one_worker_exits_as_with_one_worker_mssql() {
    a_refusal_in_one_worker_exits_as_with_one_worker(SqlEngine::Mssql);
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle"]
fn a_refusal_in_one_worker_exits_as_with_one_worker_oracle() {
    a_refusal_in_one_worker_exits_as_with_one_worker(SqlEngine::Oracle);
}

/// A coded refusal met by one chunk of a CHECKPOINTED export (`chunk_checkpoint: true`) exits by its code and class with one worker and with four, and so does the `--resume` that re-meets it: never the incomplete run's `RIVET_RUN_UNITS_FAILED` and exit 1, which a scheduler would resume forever. The run names its runner's failure line and the resume remedy.
fn a_refusal_in_a_checkpointed_chunk_exits_by_code_and_so_does_its_resume(e: SqlEngine) {
    const N: i64 = 2000;
    let (table, _guard) = range_table(e, "oc_ckref", N);
    let (col_type, plain, hostile, line) = worker_refusal_fixture(e);
    let (id, t) = (e.col("id"), e.col("t"));
    e.exec(&format!("ALTER TABLE {table} ADD {t} {col_type}"));
    e.exec(&format!("UPDATE {table} SET {t} = {plain}"));
    e.exec(&format!(
        "UPDATE {table} SET {t} = {hostile} WHERE {id} = {}",
        N - 50
    ));
    let refused = Refused::by_code("RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5);
    for (parallel, runner) in [
        (1, "chunk checkpoint errors:"),
        (4, "parallel checkpoint worker errors:"),
    ] {
        let mut rig = e
            .rig(&table)
            .mode("chunked")
            .export_line("chunk_column: id")
            .export_line("chunk_size: 200")
            .export_line("chunk_checkpoint: true")
            .export_line(&format!("parallel: {parallel}"))
            .a_failed_run_may_leave(
                &[
                    Leftover::OrphanPart,
                    Leftover::FileLog,
                    Leftover::ObservedSchema,
                    Leftover::ChunkCheckpoint,
                ],
                "the value is met near the end of the key range: the chunks read before it were written and checkpointed, and their parts, file_log rows, chunk tasks and observed schema stay as the record of what the run wrote",
            );
        if !line.is_empty() {
            rig = rig.export_line(line);
        }
        for (cycle, args) in [("the run", &[][..]), ("its --resume", &["--resume"][..])] {
            let out = rig.run_args(args);
            assert_refused(&out, refused);
            let said = text(&out);
            assert!(
                said.contains(runner) && said.contains("--resume"),
                "parallel {parallel}, {cycle}: the runner that met the value and the remedy are named: {said}"
            );
        }
    }
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn a_refusal_in_a_checkpointed_chunk_exits_by_code_and_so_does_its_resume_postgres() {
    a_refusal_in_a_checkpointed_chunk_exits_by_code_and_so_does_its_resume(SqlEngine::Pg);
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn a_refusal_in_a_checkpointed_chunk_exits_by_code_and_so_does_its_resume_mysql() {
    a_refusal_in_a_checkpointed_chunk_exits_by_code_and_so_does_its_resume(SqlEngine::Mysql);
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn a_refusal_in_a_checkpointed_chunk_exits_by_code_and_so_does_its_resume_mssql() {
    a_refusal_in_a_checkpointed_chunk_exits_by_code_and_so_does_its_resume(SqlEngine::Mssql);
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle"]
fn a_refusal_in_a_checkpointed_chunk_exits_by_code_and_so_does_its_resume_oracle() {
    a_refusal_in_a_checkpointed_chunk_exits_by_code_and_so_does_its_resume(SqlEngine::Oracle);
}

/// MongoDB: a coded failure in one `_id`-range worker (the test hook's `RIVET_CLI_TEST_FAULT_INJECTED`) is the run's code and exit, not the aggregate's `RIVET_RUN_UNITS_FAILED`; the run still names its runner's failure line.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_coded_failure_in_one_worker_keeps_its_code_mongo() {
    let (url, _m, _guard) = mongo_db("oc_wref", 4000);
    let rig = Rig::mongo_batch("t")
        .source_url(&url)
        .mongo("page_size: 500")
        .export_line("parallel: 4");
    let out = rig.run_with_env("RIVET_TEST_ERROR_AT", "keyset_parallel_worker:2");
    assert_refused(&out, Refused::by_code("RIVET_CLI_TEST_FAULT_INJECTED", 1));
    assert!(
        text(&out).contains("parallel keyset failed on 1 range(s)"),
        "the parallel runner met the fault: {}",
        text(&out)
    );
}

/// A captured cell the stream cannot carry (`NaN` into a NUMERIC column) is refused as `RIVET_SOURCE_CDC_CELL_UNSUPPORTED` (exit 5) on every run; the checkpoint deleted alone meets the cell again; "leave the column out of the capture" (the column dropped at the source) and the re-baseline recipe as printed deliver the source.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cell_the_stream_cannot_carry_is_refused_by_code_postgres() {
    let postgres_cdc = needs::<PostgresCdc>();
    let mut s = CdcScenario::pg_with(
        "oc_nan",
        "id BIGINT PRIMARY KEY, v BIGINT, n NUMERIC(18, 2)",
        |r, _| r.cdc("initial: snapshot"),
    );
    s.insert(1);
    s.rig.run_ok();
    s.insert(2);
    s.rig.run_ok();
    let table = s.table.clone();
    s.sql(&format!("INSERT INTO {table} VALUES (3, 3, 'NaN')"));
    s.rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        Refused::by_code("RIVET_SOURCE_CDC_CELL_UNSUPPORTED", 5),
        vec![
            deletes_only_the_checkpoint(Then::Refuses(Refused::by_code(
                "RIVET_SOURCE_CDC_CELL_UNSUPPORTED",
                5,
            ))),
            Remedy::new(
                "leave the column out of the capture",
                Then::DeliversTheSource,
                move |r| {
                    postgres::Client::connect(&postgres_cdc.url(), postgres::NoTls)
                        .expect("connect postgres-cdc")
                        .batch_execute(&format!("ALTER TABLE {table} DROP COLUMN n"))
                        .expect("leave the column out at the source");
                    apply_rebaseline_remedy(r, true)
                },
            ),
        ],
    );
}

/// Drops the domains a PostgreSQL cell created, under either name.
struct PgDomains(Vec<String>);

impl Drop for PgDomains {
    fn drop(&mut self) {
        if let Ok(mut c) = postgres::Client::connect(postgres_cdc_url(), postgres::NoTls) {
            let _ = c.batch_execute(&format!(
                "DROP DOMAIN IF EXISTS {} CASCADE",
                self.0.join(", ")
            ));
        }
    }
}

/// The destination's files moved out and the export's `cdc_snapshot` rows deleted, as the printed text says; returns how many rows went.
fn move_the_destination_out_and_clear_the_snapshot_rows(rig: &Rig, tag: &str) -> u64 {
    let out = rig.out_dir();
    std::fs::rename(&out, out.with_extension(tag)).expect("move the destination's files aside");
    std::fs::create_dir_all(&out).expect("recreate the destination");
    clear_cdc_snapshot(
        &rig.config_path(),
        rig.export_name(),
        &out.to_string_lossy(),
    )
}

fn drop_the_slot(slot: &str) {
    postgres::Client::connect(postgres_cdc_url(), postgres::NoTls)
        .expect("connect postgres-cdc")
        .execute("SELECT pg_drop_replication_slot($1)", &[&slot])
        .expect("drop the cell's own slot");
}

/// How the domain a change was written under stops meaning what it meant: its base, the written value, the DDL that follows given the domain and the table, and a value written after it.
struct LabelShift {
    base: &'static str,
    value: &'static str,
    ddl: fn(&str, &str) -> String,
    later: &'static str,
}

/// The column moves to the plain type, and the domain is dropped.
const NAME_LEFT_FREE: LabelShift = LabelShift {
    base: "bytea",
    value: r"'\x0102ff'",
    ddl: |dom, table| format!("ALTER TABLE {table} ALTER COLUMN b TYPE bytea; DROP DOMAIN {dom}"),
    later: r"'\x03'",
};

/// The column moves to the plain type, and a boolean domain takes the dropped domain's name.
const TAKEN_BY_A_BOOLEAN: LabelShift = LabelShift {
    base: "date",
    value: "'2024-01-02'",
    ddl: |dom, table| {
        format!(
            "ALTER TABLE {table} ALTER COLUMN b TYPE date; DROP DOMAIN {dom}; CREATE DOMAIN {dom} AS boolean"
        )
    },
    later: "'2024-01-03'",
};

/// Move the catalog horizon of a slot nothing has read past the columns of `table`, which a neighbour's slot or open transaction may hold back.
fn settle_the_columns(slot: &str, table: &str) {
    let mut server = postgres::Client::connect(postgres_cdc_url(), postgres::NoTls)
        .expect("connect postgres-cdc");
    let settled = || {
        let row = server
            .query_one(
                "SELECT bool_and(age(a.xmin) > age(s.catalog_xmin) AND age(c.xmin) > age(s.catalog_xmin)) \
                 FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid, pg_replication_slots s \
                 WHERE c.relname = $1::text AND a.attnum > 0 AND s.slot_name = $2::text",
                &[&table, &slot],
            )
            .expect("read the slot's horizon");
        if !row.get::<_, bool>(0) {
            let advance =
                format!("SELECT pg_replication_slot_advance('{slot}', pg_current_wal_lsn())");
            for step in ["SELECT txid_current()", "CHECKPOINT", &advance] {
                server.batch_execute(step).expect("move the horizon");
            }
        }
        row.get(0)
    };
    assert!(
        crate::live_cdc_axis::within_a_minute(settled),
        "fixture: the horizon of {slot} never passed {table}"
    );
}

/// A domain renamed after a change was written under it, which is delivered, and one more change under it before `shift`, refused on the next read by the text parser: the scenario, its domains' guard and the slot. Fix cell of #2183.
fn a_stream_refused_under(shift: &LabelShift) -> (CdcScenario, PgDomains, String) {
    let dom = unique_name("oc_dom");
    let first = format!("{dom}_first");
    let domains = PgDomains(vec![dom.clone(), format!("{dom}_new"), first.clone()]);
    let mut s = CdcScenario::pg_with("oc_lbl", "id BIGINT PRIMARY KEY, v BIGINT", |r, _| {
        r.cdc("initial: snapshot")
    });
    let (slot, table) = (slot_of(&s.rig), s.table.clone());
    s.sql(&format!(
        "CREATE DOMAIN {first} AS {}; ALTER TABLE {table} ADD COLUMN b {first}",
        shift.base
    ));
    drop_the_slot(&slot);
    s.sql(&format!(
        "SELECT pg_create_logical_replication_slot('{slot}', 'test_decoding')"
    ));
    settle_the_columns(&slot, &table);
    s.insert(1);
    s.rig.run_ok();
    let fourth = insert_into(&table, "id, v, b", &format!("4, 4, {}", shift.value));
    s.sql(&format!("{fourth}; ALTER DOMAIN {first} RENAME TO {dom}"));
    s.rig.run_ok();
    s.sql(&format!(
        "INSERT INTO {table} VALUES (2, 2, {}); {}; INSERT INTO {table} VALUES (3, 3, {})",
        shift.value,
        (shift.ddl)(&dom, &table),
        shift.later
    ));
    (s, domains, slot)
}

/// A value under a domain its column left after it was written, the name left free or taken by a boolean domain, is refused as `RIVET_SOURCE_CDC_CELL_UNSUPPORTED` (exit 5) on every run; a re-baseline that keeps the slot is refused again at the same position; the name given its old meaning for one run delivers every change; the printed order (the slot dropped first, the destination's files moved out, the `cdc_snapshot` rows deleted) delivers the source.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_value_under_a_domain_its_column_left_is_refused_and_the_printed_remedy_delivers_postgres() {
    let _postgres_cdc = needs::<PostgresCdc>();
    for (shift, old_meaning) in [
        (NAME_LEFT_FREE, false),
        (TAKEN_BY_A_BOOLEAN, false),
        (TAKEN_BY_A_BOOLEAN, true),
    ] {
        let (mut s, domains, slot) = a_stream_refused_under(&shift);
        let refused = Refused::by_code("RIVET_SOURCE_CDC_CELL_UNSUPPORTED", 5);
        let sentence = format!(
            "first drop its slot (`SELECT pg_drop_replication_slot('{slot}')` on the source)"
        );
        let dom = &domains.0[0];
        let give_the_old_meaning = format!(
            "ALTER DOMAIN {dom} RENAME TO {dom}_new; CREATE DOMAIN {dom} AS {}",
            shift.base
        );
        let remedy = if old_meaning {
            Remedy::new(
                "make the name mean its old type for one run",
                Then::DeliversTheSource,
                move |_| {
                    postgres::Client::connect(postgres_cdc_url(), postgres::NoTls)
                        .expect("connect postgres-cdc")
                        .batch_execute(&give_the_old_meaning)
                        .expect("give the name its old meaning");
                },
            )
        } else {
            Remedy::new(&sentence, Then::DeliversTheSource, move |r| {
                drop_the_slot(&slot);
                let cleared =
                    move_the_destination_out_and_clear_the_snapshot_rows(r, "pre-rebaseline");
                assert!(cleared > 0, "fixture: the baseline's `cdc_snapshot` row");
            })
        };
        s.rig.refuses_twice_and_walks_out(
            &["run"],
            &[],
            refused,
            vec![deletes_only_the_checkpoint(Then::Refuses(refused)), remedy],
        );
    }
}

/// A re-baseline run before the slot is dropped skips the refused change and writes a snapshot and `cdc_snapshot` rows; the slot dropped after it ends in `RIVET_SOURCE_CDC_LOG_GAP`; the printed recovery (those files moved out and those rows deleted again) delivers the source.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_rebaseline_run_before_the_slot_drop_is_recovered_by_the_printed_text_postgres() {
    let _postgres_cdc = needs::<PostgresCdc>();
    let (mut s, _domains, slot) = a_stream_refused_under(&NAME_LEFT_FREE);
    let refused = Refused::by_code("RIVET_SOURCE_CDC_CELL_UNSUPPORTED", 5);
    let sentence = "If a re-baseline already ran before the slot was dropped";
    s.rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        refused,
        vec![
            deletes_only_the_checkpoint(Then::Refuses(refused)),
            Remedy::new(sentence, Then::DeliversTheSource, move |r| {
                let cleared =
                    move_the_destination_out_and_clear_the_snapshot_rows(r, "pre-rebaseline");
                assert!(cleared > 0, "fixture: the baseline's `cdc_snapshot` row");
                let config = r.config_path().display().to_string();
                let early = rivet_command(&["run", "--config", &config], &[])
                    .output()
                    .expect("run the early re-baseline");
                assert_eq!(
                    early.status.code(),
                    Some(0),
                    "the early re-baseline skips the refused change"
                );
                drop_the_slot(&slot);
                let gap = rivet_command(&["run", "--config", &config], &[])
                    .output()
                    .expect("run after the slot drop");
                let said = String::from_utf8_lossy(&gap.stderr).into_owned();
                assert!(
                    gap.status.code() == Some(5) && said.contains("RIVET_SOURCE_CDC_LOG_GAP"),
                    "the slot dropped after the early run is a log gap:\n{said}"
                );
                let cleared =
                    move_the_destination_out_and_clear_the_snapshot_rows(r, "pre-recovery");
                assert!(
                    cleared > 0,
                    "the early run wrote `cdc_snapshot` rows to delete"
                );
            }),
        ],
    );
}

/// MySQL: a `BIT(64)` with bit 63 set is delivered by a stream as the UInt64 the source holds, and the rig oracle grades the delivered rows against the source.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_bit64_value_with_bit_63_in_a_stream_is_delivered_mysql() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let mut s = CdcScenario::mysql_with(
        "oc_bit",
        "id BIGINT PRIMARY KEY, v BIGINT, b BIT(64)",
        |r, _| r.cdc("initial: snapshot"),
    );
    s.insert(1);
    s.settle();
    s.rig.run_ok();
    let table = s.table.clone();
    s.sql(&format!(
        "INSERT INTO {table} VALUES (2, 2, b'1{}')",
        "0".repeat(63)
    ));
    s.settle();
    let batches = s.drain_and_read();
    let top: Vec<u64> = batches
        .iter()
        .flat_map(|b| {
            let col = b.column_by_name("b").expect("the BIT column is delivered");
            let col = col
                .as_any()
                .downcast_ref::<arrow::array::UInt64Array>()
                .expect("a BIT(64) is delivered as UInt64");
            col.iter().flatten().collect::<Vec<_>>()
        })
        .collect();
    assert!(top.contains(&(1u64 << 63)), "bit 63 is kept, got {top:?}");
}

/// MySQL: a binary-charset ENUM whose label is bytes MySQL writes as the hex literal `x'f09f9a80'` is delivered by a stream, its label read from the binlog table map, and the rig oracle grades the delivered rows against the source.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_hex_enum_label_in_a_stream_is_delivered_from_the_table_map_mysql() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let mut s = CdcScenario::mysql_with(
        "oc_enum_hex",
        "id BIGINT PRIMARY KEY, v BIGINT, e ENUM(0xF09F9A80) CHARACTER SET binary",
        |r, _| r.cdc("initial: snapshot"),
    );
    s.insert(1);
    s.settle();
    s.rig.run_ok();
    s.insert(2);
    s.settle();
    s.rig.run_ok();
    let table = s.table.clone();
    s.sql(&format!("INSERT INTO {table} VALUES (3, 3, 1)"));
    s.settle();
    let batches = s.drain_and_read();
    let labels: Vec<String> = batches
        .iter()
        .flat_map(|b| {
            let col = b.column_by_name("e").expect("the ENUM column is delivered");
            (0..b.num_rows())
                .map(|i| arrow::util::display::array_value_to_string(col, i).unwrap())
                .collect::<Vec<_>>()
        })
        .collect();
    assert!(
        labels.iter().any(|l| l == "\u{1F680}"),
        "the hex ENUM label is delivered from the table map, got {labels:?}"
    );
}

/// The checkpoint field that names the server a stream of the source `kind` read, and a value no server holds; `Err` with every field of the checkpoint where none names a server.
fn checkpoint_identity(
    kind: SourceType,
) -> Result<(&'static str, &'static str), &'static [&'static str]> {
    const NO_SERVER: &str = "00000000-0000-0000-0000-000000000000";
    match LiveSource::of(kind) {
        LiveSource::Sql(SqlEngine::Pg) => Err(&["lsn", "confirmed_first"]),
        LiveSource::Mongo => Err(&["_data", "rt", "ct", "ord", "idu"]),
        LiveSource::Sql(SqlEngine::Mysql) => Ok(("server_uuid", NO_SERVER)),
        LiveSource::Sql(SqlEngine::Mssql) => Ok(("family_guid", NO_SERVER)),
        #[cfg(feature = "oracle")]
        LiveSource::Sql(SqlEngine::Oracle) => Ok(("dbid", "1")),
    }
}

/// A PostgreSQL slot or a MongoDB resume token belongs to the server it came from, so the checkpoint holds `fields_without_a_server` alone and the stream goes on from it.
fn a_checkpoint_names_no_server(s: &mut CdcScenario, fields_without_a_server: &[&str]) {
    s.insert(1);
    s.rig.run_ok();
    s.insert(2);
    s.rig.run_ok();
    let text = std::fs::read_to_string(s.rig.checkpoint()).expect("the checkpoint file");
    let checkpoint: serde_json::Value = serde_json::from_str(&text).expect("a JSON checkpoint");
    let fields: Vec<&str> = checkpoint
        .as_object()
        .expect("an object")
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(
        fields, fields_without_a_server,
        "a new field may be the identity of a server, which a run then has to compare"
    );
    s.insert(3);
    s.rig.run_ok();
}

/// A checkpoint of the source `kind` whose identity names another server is refused as `RIVET_SOURCE_CDC_FOREIGN_CHECKPOINT` (exit 5) on every run; the checkpoint deleted alone is refused under the baseline; the re-baseline recipe as printed delivers the source.
fn a_checkpoint_of_another_server_is_refused_or_names_no_server(kind: SourceType) {
    needs_stream::<()>(kind);
    let mut s = checkpoint_stream(kind, "oc_foreign");
    let (field, foreign) = match checkpoint_identity(kind) {
        Ok(identity) => identity,
        Err(fields) => return a_checkpoint_names_no_server(&mut s, fields),
    };
    s.insert(1);
    s.settle();
    s.rig.run_ok();
    s.insert(2);
    s.settle();
    s.rig.run_ok();
    s.insert(3);
    s.settle();
    rewrite_checkpoint(&s.rig.checkpoint(), |v| v[field] = foreign.into());
    s.rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        Refused::by_code("RIVET_SOURCE_CDC_FOREIGN_CHECKPOINT", 5),
        vec![
            deletes_only_the_checkpoint(Then::Refuses(CHECKPOINT_INVALID)),
            rebaseline(true),
        ],
    );
}

/// RESULTS 17 (Oracle): a checkpoint whose SCN the retained redo no longer reaches is refused as `RIVET_SOURCE_CDC_LOG_GAP` (exit 5) on every run; the re-baseline delivers the source.
#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_checkpoint_past_the_retained_redo_is_refused_by_code_oracle() {
    let _oracle = needs::<InTurn<Oracle>>();
    let s = oracle_stream_with_a_change_waiting("oc_ogap", |r| r);
    rewrite_checkpoint(&s.rig.checkpoint(), |v| v["low_water"] = "1".into());
    oracle_walk_out_of(s, "RIVET_SOURCE_CDC_LOG_GAP");
}

/// Oracle: a change written before an ALTER is refused as `RIVET_SOURCE_CDC_UNDECODABLE` (exit 5) on every run, nothing delivered; the re-baseline (anchored past the ALTER) delivers the source.
#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_change_older_than_an_alter_is_refused_by_code_oracle() {
    let _oracle = needs::<InTurn<Oracle>>();
    let s = oracle_stream_with_a_change_waiting("oc_oalt", |r| r);
    ora_exec(&format!("ALTER TABLE {} ADD (w NUMBER(18))", s.table));
    oracle_walk_out_of(s, "RIVET_SOURCE_CDC_UNDECODABLE");
}

fn doctor_is_not_green_where_the_cdc_run_refuses_on_mysql() {
    use mysql::prelude::Queryable as _;
    let table = unique_name("oc_nolog");
    let _table = ReplicatedTable(table.clone());
    mysql::Conn::new(REPLICA_PRIMARY)
        .expect("connect mysql-primary :3308")
        .query_drop(format!(
            "CREATE TABLE {table} (id BIGINT PRIMARY KEY, v BIGINT)"
        ))
        .unwrap();
    std::thread::sleep(std::time::Duration::from_secs(2));
    doctor_agrees_where_the_stream_is_refused(
        Rig::mysql_cdc(&table).source_url(REPLICA_NOLOG_RIVET),
    );
}

/// The operator-contract row `cdc_stdout_emits_each_change_once` on the source `kind`.
fn cdc_to_stdout_emits_each_change_once(kind: SourceType) {
    needs_stream::<()>(kind);
    match LiveSource::of(kind) {
        LiveSource::Sql(SqlEngine::Pg) => {
            cdc_stdout_emits_each_change_once(CdcScenario::pg_with(
                "oc_ndjson",
                "id BIGINT PRIMARY KEY, v BIGINT",
                |r, _| r.relative_checkpoint("cdc.ckpt"),
            ));
        }
        LiveSource::Sql(SqlEngine::Mysql) => {
            cdc_stdout_emits_each_change_once(CdcScenario::mysql_with(
                "oc_ndjson",
                "id BIGINT PRIMARY KEY, v BIGINT",
                |r, _| r,
            ));
        }
        LiveSource::Sql(SqlEngine::Mssql) => {
            cdc_stdout_emits_each_change_once(CdcScenario::mssql_with(
                "oc_ndjson",
                "id BIGINT PRIMARY KEY, v BIGINT",
                |r, t| r.repoint(&format!("dbo.{t}")),
            ));
        }
        #[cfg(feature = "oracle")]
        LiveSource::Sql(SqlEngine::Oracle) => {
            cdc_stdout_emits_each_change_once(CdcScenario::oracle_with("oc_ndjson", |r, _| r));
        }
        LiveSource::Mongo => {
            cdc_stdout_emits_each_change_once(CdcScenario::mongo_with("oc_ndjson", |r, _| r));
        }
    }
}

/// The `after` image of `id` in the source, as the JSON array a whole NDJSON image must equal.
fn mysql_source_row(table: &str, id: i64) -> serde_json::Value {
    use mysql::prelude::Queryable as _;
    let row: (i64, String, String, String) = cdc_conn()
        .query_first(format!("SELECT id, a, b, c FROM {table} WHERE id = {id}"))
        .unwrap()
        .expect("the source row");
    serde_json::json!([row.0, row.1, row.2, row.3])
}

/// The `after` arrays of the NDJSON change lines in `lines`.
fn ndjson_after_images(lines: &[String]) -> Vec<serde_json::Value> {
    lines
        .iter()
        .map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap()["after"].clone())
        .collect()
}

/// `rivet cdc` to stdout over a MySQL change written by `set` under a partial `binlog_row_image` (the after image or the before image short) is refused `RIVET_SOURCE_CDC_PREREQUISITE` before it prints a line, and again on the repeat (the checkpoint did not pass it); whole images before it match the source; the re-baseline the refusal names delivers the next change.
fn cdc_stdout_refuses_a_partial_image_mysql(image: &str, set: &str) {
    use mysql::prelude::Queryable as _;
    let mut s = CdcScenario::mysql_with(
        "oc_ndjson_part",
        "id INT PRIMARY KEY, a VARCHAR(20), b TEXT, c VARCHAR(20)",
        |r, _| r,
    );
    let table = s.table.clone();
    assert_eq!(
        s.rig.cli_cdc_ndjson(true).len(),
        0,
        "fixture: the anchor run"
    );
    s.sql(&format!(
        "INSERT INTO {table} VALUES (1, 'a1', 'b1', 'c1'), (2, 'a2', 'b2', 'c2')"
    ));
    let whole = s.rig.cli_cdc_ndjson(true);
    assert_eq!(
        ndjson_after_images(&whole),
        [mysql_source_row(&table, 1), mysql_source_row(&table, 2)],
        "the whole images before the partial one are the source rows"
    );
    let ckpt = s.rig.checkpoint();
    assert!(ckpt.exists(), "the anchor wrote a checkpoint");
    let mut writer = mysql::Conn::new(
        mysql::Opts::from_url(&mysql_cdc_url().replace("rivet:rivet@", "root:rivet@")).unwrap(),
    )
    .expect("connect as root");
    writer
        .query_drop(format!("SET SESSION binlog_row_image = '{image}'"))
        .unwrap();
    writer
        .query_drop(format!("UPDATE {table} SET {set} WHERE id = 1"))
        .unwrap();
    for _ in 0..2 {
        let out = s.rig.cli_cdc_raw(true, &[]);
        assert_refused(&out, Refused::by_code("RIVET_SOURCE_CDC_PREREQUISITE", 1));
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            !stdout.lines().any(|l| l.trim_start().starts_with('{')),
            "{image} {set}: a refused image prints no change line:\n{stdout}"
        );
        let said = format!("{stdout}{}", String::from_utf8_lossy(&out.stderr));
        assert!(
            said.contains("a PARTIAL image")
                && said.contains("binlog_row_image = FULL")
                && said.contains("Re-baseline the stream in one run: delete the checkpoint file"),
            "{image} {set}: the refusal names the cause and the re-baseline:\n{said}"
        );
        assert!(
            ckpt.exists(),
            "{image} {set}: the refused run keeps the checkpoint, and the repeat is refused the same way"
        );
    }
    writer
        .query_drop("SET SESSION binlog_row_image = 'FULL'")
        .unwrap();
    writer
        .query_drop(format!(
            "UPDATE {table} SET a = 'a1', b = 'b1', c = 'c1' WHERE id = 1"
        ))
        .unwrap();
    std::fs::remove_file(&ckpt).expect("the remedy deletes the checkpoint");
    assert_eq!(
        s.rig.cli_cdc_ndjson(true).len(),
        0,
        "{image} {set}: the re-baseline anchors past the partial change"
    );
    s.sql(&format!("UPDATE {table} SET c = 'C1y' WHERE id = 1"));
    assert_eq!(
        ndjson_after_images(&s.rig.cli_cdc_ndjson(true)),
        [mysql_source_row(&table, 1)],
        "{image} {set}: after the re-baseline the next change is delivered whole"
    );
}

/// A PostgreSQL update of one column prints the whole row, and a delete prints its key: neither is a partial image, so `rivet cdc` to stdout refuses none.
fn cdc_to_stdout_prints_whole_images_on_pg() {
    let cols = "id BIGINT PRIMARY KEY, v BIGINT, kept BIGINT DEFAULT 7";
    let mut s = CdcScenario::pg_with("oc_ndjson_part", cols, |r, _| {
        r.relative_checkpoint("cdc.ckpt")
    });
    assert_eq!(
        s.rig.cli_cdc_ndjson(true).len(),
        0,
        "fixture: the anchor run"
    );
    s.insert(1);
    s.update(1);
    s.delete(1);
    let lines = s.rig.cli_cdc_ndjson(true);
    assert_eq!(
        ndjson_after_images(&lines),
        [
            serde_json::json!([1, 1, 7]),
            serde_json::json!([1, 99, 7]),
            serde_json::Value::Null
        ],
        "{lines:?}"
    );
    let delete: serde_json::Value = serde_json::from_str(&lines[2]).unwrap();
    assert_eq!(
        (&delete["op"], &delete["before"]),
        (&serde_json::json!("delete"), &serde_json::json!([1])),
        "the delete prints its key: {delete}"
    );
}

/// A MongoDB update of one field prints the whole document, so `rivet cdc` to stdout refuses no image.
fn cdc_to_stdout_prints_whole_documents_on_mongo() {
    let (rig, m, _guard) = crate::check_override_wire_cdc::kept_document("oc_ndjson_part");
    assert_eq!(rig.cli_cdc_ndjson(true).len(), 0, "fixture: the anchor run");
    m.upsert_set("t", 1, "v", "99");
    let lines = rig.cli_cdc_ndjson(true);
    let after = ndjson_after_images(&lines);
    assert_eq!(after.len(), 1, "{lines:?}");
    let document = after[0][1].as_str().expect("the document as text");
    let document: serde_json::Value = serde_json::from_str(document).expect("JSON");
    assert_eq!(
        document,
        serde_json::json!({ "_id": 1, "v": "99", "kept": 7 })
    );
}

/// `rivet cdc` to stdout over an Oracle table without all-column logging, whose redo would carry a partial image, is refused twice by `RIVET_SOURCE_CDC_PREREQUISITE`, prints no line and leaves no checkpoint.
#[cfg(feature = "oracle")]
fn cdc_to_stdout_refuses_a_table_without_all_column_logging_on_oracle() {
    let t = OracleTable::create("oc_ndpart", "id NUMBER(18) PRIMARY KEY, v NUMBER(18)");
    ora_exec(&format!("GRANT SELECT ON {} TO c##rivetcdc", t.name()));
    let rig = Rig::oracle_cdc(t.name());
    for cycle in 1..=2 {
        let out = rig.cli_cdc_raw(true, &[]);
        assert_refused(&out, Refused::by_code(CDC_PREREQUISITE, 1));
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            !stdout.lines().any(|l| l.trim_start().starts_with('{')),
            "cycle {cycle}: a refused stream prints no change line:\n{stdout}"
        );
        assert!(!rig.checkpoint().exists(), "cycle {cycle}: no checkpoint");
    }
}

/// The operator-contract row `cdc_stdout_refuses_a_partial_image` on the source `kind`.
fn cdc_to_stdout_refuses_a_partial_image(kind: SourceType) {
    needs_stream::<()>(kind);
    match LiveSource::of(kind) {
        LiveSource::Sql(SqlEngine::Pg) => cdc_to_stdout_prints_whole_images_on_pg(),
        LiveSource::Sql(SqlEngine::Mysql) => {
            cdc_stdout_refuses_a_partial_image_mysql("MINIMAL", "c = 'C1x'");
            cdc_stdout_refuses_a_partial_image_mysql("NOBLOB", "c = 'C1x'");
            cdc_stdout_refuses_a_partial_image_mysql("NOBLOB", "b = 'B1x'");
            cdc_stdout_refuses_a_partial_image_mysql(
                "MINIMAL",
                "id = id, a = 'A1x', b = 'B1x', c = 'C1x'",
            );
        }
        LiveSource::Sql(SqlEngine::Mssql) => cdc_to_stdout_refuses_a_partial_image_on_mssql(),
        #[cfg(feature = "oracle")]
        LiveSource::Sql(SqlEngine::Oracle) => {
            cdc_to_stdout_refuses_a_table_without_all_column_logging_on_oracle();
        }
        LiveSource::Mongo => cdc_to_stdout_prints_whole_documents_on_mongo(),
    }
}

#[derive(Clone, Copy, Debug)]
enum FileSurface {
    CdcOutputCsv,
    RunModeCdc,
}

/// Every cell of columns a, b and c delivered under `dir` (CSV text, or Parquet parts), as one string.
fn delivered_abc(surface: FileSurface, dir: &std::path::Path) -> String {
    if !dir.exists() {
        return String::new();
    }
    let files = crate::common::files_under(dir);
    match surface {
        FileSurface::CdcOutputCsv => files
            .iter()
            .filter(|f| f.extension().is_some_and(|x| x == "csv"))
            .map(|f| std::fs::read_to_string(f).unwrap())
            .collect(),
        FileSurface::RunModeCdc => {
            let mut dirs: Vec<_> = files
                .iter()
                .filter(|f| f.extension().is_some_and(|x| x == "parquet"))
                .filter_map(|f| f.parent().map(std::path::Path::to_path_buf))
                .collect();
            dirs.sort();
            dirs.dedup();
            let mut cells = Vec::new();
            for batch in dirs.iter().flat_map(|d| read_all_parts(d)) {
                for c in ["a", "b", "c"] {
                    if let Some(col) = batch.column_by_name(c) {
                        for i in 0..batch.num_rows() {
                            cells
                                .push(arrow::util::display::array_value_to_string(col, i).unwrap());
                        }
                    }
                }
            }
            cells.join(",")
        }
    }
}

/// A MySQL change written by `set` under a partial `binlog_row_image` is refused `RIVET_SOURCE_CDC_PREREQUISITE` by the file sink (`rivet cdc --output`, then `run` with `mode: cdc`) with none of its values delivered, again on the repeat, and the remedy it names delivers the next change whole.
fn cdc_files_refuse_a_partial_image_mysql(
    surface: FileSurface,
    image: &str,
    set: &str,
    marker: &str,
) {
    use mysql::prelude::Queryable as _;
    let what = format!("{surface:?} {image} {set}");
    let mut s = CdcScenario::mysql_with(
        "oc_files_part",
        "id INT PRIMARY KEY, a VARCHAR(20), b TEXT, c VARCHAR(20)",
        |r, _| r,
    );
    let table = s.table.clone();
    let csv_out = tempfile::tempdir().unwrap();
    let csv_arg = csv_out.path().display().to_string();
    let drain = |s: &CdcScenario| match surface {
        FileSurface::CdcOutputCsv => s
            .rig
            .cli_cdc_raw(true, &["--output", &csv_arg, "--format", "csv"]),
        FileSurface::RunModeCdc => s.rig.run(),
    };
    let dir = |s: &CdcScenario| match surface {
        FileSurface::CdcOutputCsv => csv_out.path().to_path_buf(),
        FileSurface::RunModeCdc => s.rig.out_dir(),
    };
    let ok = |out: std::process::Output, what: &str| {
        assert!(out.status.success(), "{what}: {out:?}");
    };
    ok(drain(&s), &format!("{what}: the anchor run"));
    s.sql(&format!(
        "INSERT INTO {table} VALUES (1, 'a1', 'b1', 'c1'), (2, 'a2', 'b2', 'c2')"
    ));
    ok(drain(&s), &format!("{what}: the whole inserts"));
    let whole = delivered_abc(surface, &dir(&s));
    for v in ["a1", "b1", "c1", "a2", "b2", "c2"] {
        assert!(
            whole.contains(v),
            "{what}: whole image cell {v} delivered: {whole}"
        );
    }
    let ckpt = s.rig.checkpoint();
    assert!(ckpt.exists(), "{what}: the anchor wrote a checkpoint");
    let mut writer = mysql::Conn::new(
        mysql::Opts::from_url(&mysql_cdc_url().replace("rivet:rivet@", "root:rivet@")).unwrap(),
    )
    .expect("connect as root");
    writer
        .query_drop(format!("SET SESSION binlog_row_image = '{image}'"))
        .unwrap();
    writer
        .query_drop(format!("UPDATE {table} SET {set} WHERE id = 1"))
        .unwrap();
    for _ in 0..2 {
        let out = drain(&s);
        eprintln!("{what}: exit {:?}", out.status.code());
        assert_refused(&out, Refused::by_code("RIVET_SOURCE_CDC_PREREQUISITE", 1));
        let said = format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(
            said.contains("a PARTIAL image") && said.contains("binlog_row_image = FULL"),
            "{what}: the refusal names the cause and the setting:\n{said}"
        );
        assert!(
            !delivered_abc(surface, &dir(&s)).contains(marker),
            "{what}: a refused image delivers none of its values ({marker})"
        );
        assert!(
            ckpt.exists(),
            "{what}: the refused run keeps the checkpoint, so the repeat is refused the same way"
        );
    }
    writer
        .query_drop("SET SESSION binlog_row_image = 'FULL'")
        .unwrap();
    writer
        .query_drop(format!(
            "UPDATE {table} SET id = 1, a = 'a1', b = 'b1', c = 'c1' WHERE id IN (1, 11)"
        ))
        .unwrap();
    match surface {
        FileSurface::CdcOutputCsv => {
            std::fs::remove_file(&ckpt).expect("the remedy deletes the checkpoint");
            ok(drain(&s), &format!("{what}: the re-baseline run"));
        }
        FileSurface::RunModeCdc => follow_rebaseline_remedy(&mut s.rig, false),
    }
    s.sql(&format!("UPDATE {table} SET c = 'C1y' WHERE id = 1"));
    ok(drain(&s), &format!("{what}: the run after the re-baseline"));
    let after = delivered_abc(surface, &dir(&s));
    assert!(
        after.contains("C1y") && !after.contains(marker),
        "{what}: after the remedy the next change is delivered whole and the refused one never: {after}"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_to_files_refuses_a_partial_before_image_mysql() {
    let _mysql_cdc = needs::<MysqlCdc>();
    for surface in [FileSurface::CdcOutputCsv, FileSurface::RunModeCdc] {
        cdc_files_refuse_a_partial_image_mysql(surface, "NOBLOB", "b = 'B1x'", "B1x");
        cdc_files_refuse_a_partial_image_mysql(
            surface,
            "MINIMAL",
            "id = id, a = 'A1x', b = 'B1x', c = 'C1x'",
            "B1x",
        );
        cdc_files_refuse_a_partial_image_mysql(
            surface,
            "MINIMAL",
            "id = 11, a = 'A1x', b = 'B1x', c = 'C1x'",
            "B1x",
        );
    }
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_to_files_still_refuses_a_partial_after_image_mysql() {
    let _mysql_cdc = needs::<MysqlCdc>();
    for surface in [FileSurface::CdcOutputCsv, FileSurface::RunModeCdc] {
        cdc_files_refuse_a_partial_image_mysql(surface, "MINIMAL", "c = 'C1x'", "C1x");
        cdc_files_refuse_a_partial_image_mysql(surface, "NOBLOB", "c = 'C1x'", "C1x");
    }
}

/// A four-column SQL Server table with two rows and a capture instance over `captured` (all columns when `None`); its name, instance and guard.
fn mssql_stdout_table(tag: &str, captured: Option<&str>) -> (String, String, MssqlCdcTable) {
    let table = unique_name(tag);
    let ci = format!("dbo_{table}");
    mssql_cdc_exec(&format!(
        "CREATE TABLE dbo.{table} (id INT PRIMARY KEY, keep INT, dropped INT, last INT)"
    ));
    let guard = MssqlCdcTable {
        table: table.clone(),
        ci: ci.clone(),
    };
    let list = captured.map_or(String::new(), |c| format!(", @captured_column_list=N'{c}'"));
    mssql_cdc_exec(&format!(
        "EXEC sys.sp_cdc_enable_table @source_schema=N'dbo', @source_name=N'{table}', \
         @role_name=NULL, @capture_instance=N'{ci}'{list};"
    ));
    wait_for_a_max_lsn();
    mssql_cdc_exec(&format!(
        "INSERT INTO dbo.{table} VALUES (1, 10, 100, 1000), (2, 20, 200, 2000)"
    ));
    wait_for_capture(&ci, 2);
    (table, ci, guard)
}

/// `rivet cdc` to stdout over a capture instance that omits a column is refused `RIVET_SOURCE_CDC_PREREQUISITE` with and without `--table` and prints no line; over a whole instance both forms print the same lines, the source rows.
fn cdc_to_stdout_refuses_a_partial_image_on_mssql() {
    let (table, ci, _guard) = mssql_stdout_table("oc_ndjson_part", Some("id,keep,last"));
    let rig = Rig::mssql_cdc(&table, &ci);
    for (form, out) in [
        ("with --table", rig.cli_cdc_raw(false, &[])),
        ("without --table", rig.cli_cdc_raw_all_tables(false, &[])),
    ] {
        eprintln!("{form}");
        assert_refused(&out, Refused::by_code("RIVET_SOURCE_CDC_PREREQUISITE", 1));
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            !stdout.lines().any(|l| l.trim_start().starts_with('{')),
            "{form}: a capture instance that omits a column prints no change line:\n{stdout}"
        );
        let said = format!("{stdout}{}", String::from_utf8_lossy(&out.stderr));
        assert!(
            said.contains("3 of 4 columns")
                && said.contains("Re-enable the table with the full column list"),
            "{form}: the refusal names the instance's arity and the remedy:\n{said}"
        );
    }
    let (whole, wci, _wguard) = mssql_stdout_table("oc_ndjson_whole", None);
    let wrig = Rig::mssql_cdc(&whole, &wci);
    let lines = |out: std::process::Output| -> Vec<String> {
        assert!(out.status.success(), "a whole instance is drained: {out:?}");
        String::from_utf8_lossy(&out.stdout)
            .lines()
            .filter(|l| l.trim_start().starts_with('{'))
            .map(str::to_string)
            .collect()
    };
    let with_table = lines(wrig.cli_cdc_raw(false, &[]));
    assert_eq!(
        ndjson_after_images(&with_table),
        [
            serde_json::json!([1, 10, 100, 1000]),
            serde_json::json!([2, 20, 200, 2000])
        ],
        "a whole instance prints the source rows"
    );
    assert_eq!(
        lines(wrig.cli_cdc_raw_all_tables(false, &[])),
        with_table,
        "a whole instance prints the same lines without --table"
    );
}

/// The operator-contract row `init_mode_forced_full` on the source `kind`.
fn the_config_init_writes_runs_full(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            init_batch_config_runs(engine, "full");
        }
        LiveSource::Mongo => {
            let (url, _m, _guard) = mongo_db("oc_init", 20);
            init_config_runs(&url, "t", "full");
        }
    }
}

/// The operator-contract row `init_mode_forced_incremental` on the source `kind`.
fn the_config_init_writes_runs_incremental(kind: SourceType) {
    init_batch_config_runs(sql(kind), "incremental");
}

/// The operator-contract row `init_mode_forced_chunked` on the source `kind`.
fn the_config_init_writes_runs_chunked(kind: SourceType) {
    init_batch_config_runs(sql(kind), "chunked");
}

/// The operator-contract row `init_mode_forced_cdc` on the source `kind`.
fn the_config_init_writes_runs_cdc(kind: SourceType) {
    needs_stream::<()>(kind);
    match LiveSource::of(kind) {
        LiveSource::Sql(SqlEngine::Pg) => {
            let mut s =
                CdcScenario::pg_with("oc_initc", "id BIGINT PRIMARY KEY, v BIGINT", |r, _| r);
            s.insert(1);
            let cfg = init_config(postgres_cdc_url(), &s.table, "cdc");
            let _slot = cfg.field("slot").map(Slot::new);
            generated_config_runs(&cfg);
        }
        LiveSource::Sql(SqlEngine::Mysql) => {
            let mut s =
                CdcScenario::mysql_with("oc_initc", "id BIGINT PRIMARY KEY, v BIGINT", |r, _| r);
            s.insert(1);
            init_config_runs(mysql_cdc_url(), &s.table, "cdc");
        }
        LiveSource::Sql(SqlEngine::Mssql) => the_config_init_writes_runs_cdc_on_mssql(),
        #[cfg(feature = "oracle")]
        LiveSource::Sql(SqlEngine::Oracle) => {
            crate::live_init_delta::the_config_init_writes_runs_cdc_on_oracle()
        }
        LiveSource::Mongo => {
            let db = unique_name("oc_initc");
            let _guard = MongoDbGuard {
                port: mongo_rs_port(),
                db: db.clone(),
            };
            MongoTest::connect(mongo_rs_port(), &db).seed_int_id("t", 3);
            init_config_runs(&MongoTest::url(mongo_rs_port(), &db), "t", "cdc");
        }
    }
}

fn the_config_init_writes_runs_cdc_on_mssql() {
    let table = unique_name("oc_initc");
    let ci = format!("ci_{table}");
    mssql_cdc_exec(&format!(
        "CREATE TABLE dbo.{table} (id BIGINT PRIMARY KEY, v BIGINT)"
    ));
    let _table = MssqlCdcTable {
        table: table.clone(),
        ci: ci.clone(),
    };
    enable_cdc(&table, &ci);
    mssql_cdc_exec(&format!("INSERT INTO dbo.{table} VALUES (1, 1)"));
    wait_for_capture(&ci, 1);
    let cfg = init_config(mssql_cdc_url(), &format!("dbo.{table}"), "cdc");
    assert_eq!(
        cfg.field("capture_instance").as_deref(),
        Some(ci.as_str()),
        "`rivet init --mode cdc` wrote a capture instance cdc.change_tables does not hold for dbo.{table}"
    );
    generated_config_runs(&cfg);
}

#[test]
#[ignore = "live+gate-only: the cdc-standby pair (dev/pytools/cdc_stand)"]
fn the_config_init_writes_runs_cdc_on_a_standby_postgres() {
    let (_primary, _standby) = needs::<(PgCdcPrimary, PgCdcStandby)>();
    let tbl = unique_name("oc_inits");
    let mut p = postgres::Client::connect(PG_STANDBY_PRIMARY_URL, postgres::NoTls)
        .expect("connect the cdc-standby primary");
    p.batch_execute(&format!(
        "CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v BIGINT); INSERT INTO {tbl} VALUES (1, 1)"
    ))
    .unwrap();
    let _tbl = PgTable::adopt_on(PG_STANDBY_PRIMARY_URL, tbl.clone());
    std::thread::sleep(std::time::Duration::from_secs(2));
    let cfg = init_config(PG_STANDBY_URL, &tbl, "cdc");
    let slot = cfg.field("slot").expect("init names a slot");
    let _slot = Slot::on(PG_STANDBY_URL, slot.clone());
    let _published = publish_for_the_standby(&slot, &tbl);
    generated_config_runs(&cfg);
}

/// The operator-contract row `check_names_the_strategy_run_uses` on the source `kind`.
fn check_names_the_strategy_run_uses_for_chunked_with_no_column(kind: SourceType) {
    check_names_the_strategy_run_uses(sql(kind));
}

#[test]
#[ignore = "live+gate-only: the cdc-standby pair (dev/pytools/cdc_stand)"]
fn a_bounded_cdc_run_refused_on_a_standby_leaves_nothing_and_its_remedy_runs_postgres() {
    let (_primary, _standby) = needs::<(PgCdcPrimary, PgCdcStandby)>();
    standby_refusal_leaves_nothing_and_its_remedy_runs();
}

/// The operator-contract row `cdc_run_ledger_row` on the source `kind`.
fn a_cdc_run_over_a_state_that_refuses_its_ledger_row_is_refused(kind: SourceType) {
    needs_stream::<()>(kind);
    match LiveSource::of(kind) {
        LiveSource::Sql(SqlEngine::Pg) => {
            cdc_run_over_a_state_that_refuses_its_ledger_row(CdcScenario::pg(
                "oc_hdw1",
                "id BIGINT PRIMARY KEY, v BIGINT",
            ));
        }
        LiveSource::Sql(SqlEngine::Mysql) => {
            cdc_run_over_a_state_that_refuses_its_ledger_row(CdcScenario::mysql(
                "oc_hdw1",
                "id BIGINT PRIMARY KEY, v BIGINT",
            ));
        }
        LiveSource::Sql(SqlEngine::Mssql) => {
            cdc_run_over_a_state_that_refuses_its_ledger_row(CdcScenario::mssql(
                "oc_hdw1",
                "id BIGINT PRIMARY KEY, v BIGINT",
            ));
        }
        #[cfg(feature = "oracle")]
        LiveSource::Sql(SqlEngine::Oracle) => {
            cdc_run_over_a_state_that_refuses_its_ledger_row(CdcScenario::oracle_with(
                "oc_hdw1",
                |r, _| r,
            ));
        }
        LiveSource::Mongo => {
            cdc_run_over_a_state_that_refuses_its_ledger_row(CdcScenario::mongo_with(
                "oc_hdw1",
                |r, _| r,
            ));
        }
    }
}

const PART_GONE: Refused<'_> = Refused::by_code("RIVET_DEST_COMMITTED_PART_GONE", 5);
const FOREIGN_EXPORT: Refused<'_> = Refused::by_code("RIVET_DEST_PREFIX_FOREIGN_EXPORT", 5);

/// An incremental rig and a `keyset_incremental` rig over `table`.
fn cursor_rigs(engine: SqlEngine, table: &str) -> [Rig; 2] {
    let keyset = [
        "chunk_by_key: id",
        "chunk_size: 10",
        "chunk_checkpoint: true",
        "keyset_incremental: true",
    ];
    [
        engine
            .rig(table)
            .mode("incremental")
            .export_line("cursor_column: id"),
        keyset
            .iter()
            .fold(engine.rig(table).mode("chunked"), |r, l| r.export_line(l)),
    ]
}

/// A range-chunked and a keyset rig over `table`, both checkpointed, and a `mode: full` rig.
fn finished_rigs(engine: SqlEngine, table: &str) -> [Rig; 3] {
    let keyset = [
        "chunk_by_key: id",
        "chunk_size: 10",
        "chunk_checkpoint: true",
    ];
    [
        range_checkpoint_rig(engine, table),
        keyset
            .iter()
            .fold(engine.rig(table).mode("chunked"), |r, l| r.export_line(l)),
        engine.rig(table),
    ]
}

/// The last part the prefix's current `manifest.json` counts as delivered.
fn a_committed_part(out: &std::path::Path) -> String {
    let m: serde_json::Value =
        serde_json::from_slice(&std::fs::read(out.join("manifest.json")).expect("a manifest"))
            .unwrap();
    let parts = m["parts"].as_array().expect("fixture: parts");
    let held = parts.iter().rfind(|p| p["status"] == "committed");
    held.and_then(|p| p["path"].as_str())
        .expect("fixture: a delivered part")
        .to_string()
}

/// The first part the prefix's current `manifest.json` names.
fn a_declared_part(out: &std::path::Path) -> String {
    let m: serde_json::Value =
        serde_json::from_slice(&std::fs::read(out.join("manifest.json")).expect("a manifest"))
            .unwrap();
    m["parts"][0]["path"]
        .as_str()
        .expect("fixture: a declared part")
        .to_string()
}

/// Class C x Complete is Delta: `apply --resume` and `run --resume` over a finished cursor export deliver the rows appended since, graded after each by the rig oracle against the source (#1342 A).
fn resume_cursor_delivers_the_delta(engine: SqlEngine) {
    for i in 0..2 {
        let (table, _guard) = range_table(engine, "oc_vdelta", ROWS);
        let rig = cursor_rigs(engine, &table).into_iter().nth(i).unwrap();
        rig.run_ok();
        let mut high = ROWS;
        for entry in ["apply", "run"] {
            insert_ids(engine, &table, high + 1..=high + 5);
            high += 5;
            let out = match entry {
                "apply" => rig.apply_env(&rig.config_path(), &["--resume"], &[]),
                _ => rig.run_args(&["--resume"]),
            };
            assert!(
                out.status.success(),
                "rig {i}, {entry} --resume: {}",
                text(&out)
            );
        }
    }
}

/// `--resume` reads the rows of the gone `part` again and says so, a second one goes on over the whole delivery, and the rig oracle grades the destination against the source after each.
fn delivers_again(rig: &Rig, part: &str) {
    let out = rig.run_args(&["--resume"]);
    let said = text(&out);
    assert!(out.status.success(), "the part is read again: {said}");
    for words in [part, "read again", "A row deleted since is absent"] {
        assert!(said.contains(words), "says '{words}': {said}");
    }
    assert!(
        !rig.out_dir().join(part).exists(),
        "its rows land under another name"
    );
    let again = rig.apply_env(&rig.config_path(), &["--resume"], &[]);
    let said = text(&again);
    assert!(again.status.success(), "a whole delivery: {said}");
    assert!(
        !said.contains("read again"),
        "nothing is left to read: {said}"
    );
}

/// Class P x CompleteGone: a finished checkpointed export whose manifest lost a part delivers that part again, and the one that replaced it after it (#1364).
fn resume_delivers_a_gone_part_again(mut rig: Rig) {
    rig.run_ok();
    for _ in 0..2 {
        let part = a_committed_part(&rig.out_dir());
        std::fs::remove_file(rig.out_dir().join(&part)).expect("remove the part");
        delivers_again(&rig, &part);
    }
    let gone = || {
        let part = rig.out_dir().join(a_committed_part(&rig.out_dir()));
        std::fs::remove_file(part).expect("remove the part");
    };
    gone();
    let out = rig.run_args(&["--resume", "--validate", "--reconcile"]);
    assert!(out.status.success(), "{}", text(&out));
    for (gate, verdict) in [("validated:", "pass"), ("reconcile:", "MATCH")] {
        let said = text(&out);
        let (_, told) = said.split_once(gate).expect("the gate is told");
        assert!(told.trim_start().starts_with(verdict), "{gate} {told}");
    }
    gone();
    let left = files_under(&rig.out_dir());
    rig.rebuilt(|r| r.export_line("quality: { row_count_min: 1000000 }"));
    let out = rig.run_args(&["--resume"]);
    assert!(
        text(&out).contains("RIVET_RUN_QUALITY_FAILED"),
        "{}",
        text(&out)
    );
    assert_eq!(out.status.code(), Some(3), "{}", text(&out));
    assert_eq!(files_under(&rig.out_dir()), left, "nothing was kept");
}

/// Class S x CompleteGone: a finished export whose manifest lost a part is refused under `apply --resume` and `run --resume`, naming the part, and the printed remedy delivers the source (#1342 B).
fn resume_refuses_a_gone_part(mut rig: Rig, range: &str) {
    rig.run_ok();
    let intact = rig.apply_env(&rig.config_path(), &["--resume"], &[]);
    assert!(
        intact.status.success(),
        "an intact finished export is skipped: {}",
        text(&intact)
    );
    let part = a_declared_part(&rig.out_dir());
    std::fs::remove_file(rig.out_dir().join(&part)).expect("remove the part");
    let applied = rig.apply_env(&rig.config_path(), &["--resume"], &[]);
    assert_refused(&applied, PART_GONE);
    assert!(
        text(&applied).contains(&part),
        "the refusal names '{part}': {}",
        text(&applied)
    );
    assert!(
        text(&applied).contains(range),
        "the refusal names the part's range ({range}): {}",
        text(&applied)
    );
    assert_refused(&rig.run_args(&["--resume", "--force"]), PART_GONE);
    let export = rig.export_name().to_string();
    let kept = export.clone();
    rig.refuses_twice_and_walks_out(
        &["run", "--resume"],
        &[],
        PART_GONE,
        vec![
            Remedy::new(
                "Run `rivet state reset -c <config> --export",
                Then::DeliversTheSource,
                move |r| {
                    let reset = r.cli(&["state", "reset", "--export", &export]);
                    assert!(reset.status.success(), "{}", text(&reset));
                },
            )
            .rerun_as(&["run"]),
            Remedy::wrong(
                "resets the export's state and keeps `--resume`",
                Then::Refuses(PART_GONE),
                move |r| {
                    r.cli(&["state", "reset", "--export", &kept]);
                },
            ),
        ],
    );
}

/// Class C x CompleteGone: a part is gone, so `--resume` reads its run's cursor range again, as the source holds it now, and then the new rows; so it does where every run left nothing at all, and where only the manifests are gone (#1359, #1364).
fn resume_delivers_the_last_runs_gone_part_again(engine: SqlEngine) {
    for lines in [
        &["mode: incremental", "cursor_column: id"][..],
        &[
            "mode: chunked",
            "chunk_by_key: id",
            "chunk_size: 10",
            "keyset_incremental: true",
        ][..],
        &[
            "mode: chunked",
            "chunk_by_key: id",
            "chunk_size: 10",
            "keyset_incremental: true",
            "parallel: 3",
        ][..],
    ] {
        let (table, _guard) = range_table(engine, "oc_vlast", ROWS);
        let mut rig = engine.rig(&table);
        for line in lines {
            rig = match line.strip_prefix("mode: ") {
                Some(mode) => rig.mode(mode),
                None => rig.export_line(line),
            };
        }
        rig.run_ok();
        insert_ids(engine, &table, ROWS + 1..=ROWS + 3);
        rig.run_ok();
        for (kept, words) in [
            (None, "read again"),
            (Some("parquet"), "it was written again"),
        ] {
            files_under(&rig.out_dir())
                .iter()
                .filter(|f| kept.is_none_or(|ext| !f.ends_with(ext)))
                .map(|f| rig.out_dir().join(f))
                .filter(|f| f.is_file())
                .for_each(|f| std::fs::remove_file(f).expect("remove a delivered file"));
            let out = rig.run_args(&["--resume"]);
            assert!(out.status.success(), "{}", text(&out));
            let told = text(&out).matches(words).count();
            assert!(told >= 2, "says '{words}' of each run: {}", text(&out));
        }
        insert_ids(engine, &table, ROWS + 4..=ROWS + 5);
        rig.run_ok();
        let part = a_declared_part(&rig.out_dir());
        std::fs::remove_file(rig.out_dir().join(&part)).expect("remove the last run's part");
        engine.exec(&format!(
            "DELETE FROM {table} WHERE {} = {}",
            engine.col("id"),
            ROWS + 4
        ));
        insert_ids(engine, &table, ROWS + 6..=ROWS + 10);
        delivers_again(&rig, &part);
    }
}

/// A finished export whose `_SUCCESS` alone was removed keeps its delivery: `--resume` runs as base did, not refused as lost.
fn resume_after_a_removed_marker(rig: Rig) {
    rig.run_ok();
    std::fs::remove_file(rig.out_dir().join("_SUCCESS")).expect("remove the marker");
    let out = rig.run_args(&["--resume"]);
    assert!(out.status.success(), "{}", text(&out));
}

/// Foreign export: `--resume` over a prefix holding another export's manifest is refused by its own code (owner decision 6).
fn resume_refuses_a_foreign_export(owner: Rig, intruder: Rig) {
    owner.run_ok();
    let mut intruder = intruder.dest_path(owner.out_dir());
    let applied = intruder.apply_env(&intruder.config_path(), &["--resume"], &[]);
    assert_refused(&applied, FOREIGN_EXPORT);
    let export = intruder.export_name().to_string();
    intruder.refuses_twice_and_walks_out(
        &["run", "--resume"],
        &[],
        FOREIGN_EXPORT,
        vec![
            Remedy::new(
                "Give the export its own destination prefix",
                Then::DeliversTheSource,
                |r| {
                    r.resume_into_fresh_dest();
                },
            ),
            Remedy::wrong(
                "resets the export's state and keeps the prefix",
                Then::Refuses(FOREIGN_EXPORT),
                move |r| {
                    r.cli(&["state", "reset", "--export", &export]);
                },
            ),
        ],
    );
}

const NO_CHECKPOINT: Refused<'_> = Refused::by_code("RIVET_CLI_OPTION_UNSUPPORTED", 1);

/// `--resume` of a range-chunked export with `chunk_checkpoint: true` and no run in progress is refused and names the plain run, which then delivers every row; after it the export is already complete.
fn resume_with_nothing_in_progress_is_refused(kind: SourceType) {
    let engine = sql(kind);
    let (table, _guard) = range_table(engine, "oc_vnorun", ROWS);
    let rig = engine.rig(&table).restage(
        "chunked",
        &[
            "chunk_column: id",
            "chunk_size: 10",
            "chunk_checkpoint: true",
        ],
    );
    let refused = rig.run_args(&["--resume"]);
    assert_refused(&refused, NO_CHECKPOINT);
    let said = text(&refused);
    assert!(
        said.contains("no in-progress chunk checkpoint") && said.contains("run without --resume"),
        "{said}"
    );
    rig.run_ok();
    assert_refused(&rig.run_args(&["--resume"]), ALREADY_COMPLETE);
}

/// R1 (owner decision 1): `--resume` of a keyset export that keeps no checkpoint is refused under `run` and `apply`, before and after a finished run.
fn resume_without_a_checkpoint_is_refused(engine: SqlEngine) {
    let (table, _guard) = range_table(engine, "oc_vnockpt", ROWS);
    let mut rig = engine
        .rig(&table)
        .mode("chunked")
        .export_line("chunk_by_key: id")
        .export_line("chunk_size: 10");
    assert_refused(&rig.run_args(&["--resume"]), NO_CHECKPOINT);
    rig.run_ok();
    assert_refused(
        &rig.apply_env(&rig.config_path(), &["--resume"], &[]),
        NO_CHECKPOINT,
    );
    rig.refuses_twice_and_walks_out(
        &["run", "--resume"],
        &[],
        NO_CHECKPOINT,
        vec![
            Remedy::new(
                "without --resume for a full pass",
                Then::DeliversTheSource,
                |_| {},
            )
            .rerun_as(&["run"]),
            Remedy::new(
                "set chunk_checkpoint: true",
                Then::Refuses(ALREADY_COMPLETE),
                |r| {
                    r.amend_export_lines(&["chunk_checkpoint: true"]);
                },
            ),
            Remedy::wrong("passes --force", Then::Refuses(NO_CHECKPOINT), |_| {})
                .rerun_as(&["run", "--resume", "--force"]),
        ],
    );
}

/// `table` under the name `to` in the same schema, so a run of it fails before it writes.
fn rename_table(engine: SqlEngine, from: &str, to: &str) {
    let target = to.rsplit('.').next().unwrap_or(to);
    match engine {
        SqlEngine::Mssql => engine.exec(&format!("EXEC sp_rename '{from}', '{target}'")),
        SqlEngine::Mysql => engine.exec(&format!("RENAME TABLE {from} TO {to}")),
        SqlEngine::Pg => engine.exec(&format!("ALTER TABLE {from} RENAME TO {target}")),
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => engine.exec(&format!("ALTER TABLE {from} RENAME TO {target}")),
    }
}

/// A run that fails between the gone part and the next `--resume` hides nothing: the part is read again.
fn resume_delivers_a_gone_part_after_a_failed_run(engine: SqlEngine) {
    let (table, _guard) = range_table(engine, "oc_vfailed", ROWS);
    let rig = engine
        .rig(&table)
        .mode("incremental")
        .export_line("cursor_column: id");
    rig.run_ok();
    insert_ids(engine, &table, ROWS + 1..=ROWS + 5);
    rig.run_ok();
    let part = a_declared_part(&rig.out_dir());
    std::fs::remove_file(rig.out_dir().join(&part)).expect("remove the last run's part");
    let away = format!("{table}_away");
    rename_table(engine, &table, &away);
    let failed = rig.run_args(&[]);
    rename_table(engine, &away, &table);
    assert!(
        !failed.status.success(),
        "fixture: the run over a missing table fails: {}",
        text(&failed)
    );
    insert_ids(engine, &table, ROWS + 6..=ROWS + 10);
    delivers_again(&rig, &part);
}

/// `Lost`: the state records a delivery at the prefix and the prefix holds no manifest, so `--resume` is refused, also with `--force` and after a later run died; the printed remedy delivers the source.
fn resume_refuses_a_lost_delivery(mut rig: Rig) {
    rig.run_ok();
    for control in ["manifest.json", "_SUCCESS"] {
        std::fs::remove_file(rig.out_dir().join(control)).expect("remove a control object");
    }
    assert_refused(&rig.run_args(&["--resume"]), PART_GONE);
    let killed = rig.run_args_env(&[], &[("RIVET_TEST_PANIC_AT", "after_source_read")]);
    assert!(
        !killed.status.success(),
        "fixture: the later run dies: {}",
        text(&killed)
    );
    assert_refused(&rig.run_args(&["--resume", "--force"]), PART_GONE);
    assert_refused(
        &rig.apply_env(&rig.config_path(), &["--resume"], &[]),
        PART_GONE,
    );
    let export = rig.export_name().to_string();
    let kept = export.clone();
    rig.refuses_twice_and_walks_out(
        &["run", "--resume"],
        &[],
        PART_GONE,
        vec![
            Remedy::new(
                "Run `rivet state reset -c <config> --export",
                Then::DeliversTheSource,
                move |r| {
                    let reset = r.cli(&["state", "reset", "--export", &export]);
                    assert!(reset.status.success(), "{}", text(&reset));
                },
            )
            .rerun_as(&["run"]),
            Remedy::wrong(
                "resets the export's state and keeps `--resume`",
                Then::Refuses(PART_GONE),
                move |r| {
                    r.cli(&["state", "reset", "--export", &kept]);
                },
            ),
        ],
    );
}

/// Class C x Lost: the parts are all there and no manifest names them, so `--resume` writes the manifest again and goes on, also after a later run died.
fn resume_writes_a_lost_manifest_again(rig: Rig) {
    rig.run_ok();
    for control in files_under(&rig.out_dir()) {
        if !control.ends_with("parquet") {
            std::fs::remove_file(rig.out_dir().join(control)).expect("remove a control object");
        }
    }
    let killed = rig.run_args_env(&[], &[("RIVET_TEST_PANIC_AT", "after_source_read")]);
    assert!(
        !killed.status.success(),
        "fixture: the later run dies: {}",
        text(&killed)
    );
    let out = rig.run_args(&["--resume"]);
    assert!(out.status.success(), "{}", text(&out));
    assert!(
        text(&out).contains("it was written again"),
        "{}",
        text(&out)
    );
}

fn resume_lost_sql(engine: SqlEngine) {
    for i in 0..2 {
        let (table, _guard) = range_table(engine, "oc_vlost", ROWS);
        let rig = engine.rig(&table);
        match i {
            0 => resume_refuses_a_lost_delivery(rig),
            _ => resume_writes_a_lost_manifest_again(
                rig.mode("incremental").export_line("cursor_column: id"),
            ),
        }
    }
    let (table, _guard) = range_table(engine, "oc_vmarker", ROWS);
    resume_after_a_removed_marker(engine.rig(&table));
}

fn resume_lost_mongo() {
    let (url, _m, _guard) = mongo_db("oc_vlost", ROWS);
    resume_refuses_a_lost_delivery(Rig::mongo_batch("t").source_url(&url));
    let (url, _m, _guard) = mongo_db("oc_vmarker", ROWS);
    resume_after_a_removed_marker(Rig::mongo_batch("t").source_url(&url));
}

/// Owner decision 7: MongoDB `full` with `resume: true` and `page_size` is a cursor, so `apply --resume` and `run --resume` deliver the documents appended since, graded by the rig oracle.
fn resume_mongo_cursor_delivers_the_delta() {
    let (url, m, _guard) = mongo_db("oc_vmdelta", 1);
    m.seed_objectid("t", ROWS);
    let rig = Rig::mongo_batch("t")
        .source_url(&url)
        .mongo("page_size: 10, resume: true");
    rig.run_ok();
    for entry in ["apply", "run"] {
        m.append_objectid("t", 5);
        let out = match entry {
            "apply" => rig.apply_env(&rig.config_path(), &["--resume"], &[]),
            _ => rig.run_args(&["--resume"]),
        };
        assert!(out.status.success(), "{entry} --resume: {}", text(&out));
    }
}

/// A later run killed before it writes hides nothing: a gone part of the delivered manifest is read again.
fn resume_delivers_a_gone_part_after_a_killed_run(rig: Rig, grow: impl FnOnce(), point: &str) {
    rig.run_ok();
    grow();
    rig.run_ok();
    let part = a_declared_part(&rig.out_dir());
    std::fs::remove_file(rig.out_dir().join(&part)).expect("remove the last run's part");
    let killed = rig.run_args_env(&[], &[("RIVET_TEST_PANIC_AT", point)]);
    assert!(
        !killed.status.success(),
        "fixture: the later run dies at {point}: {}",
        text(&killed)
    );
    delivers_again(&rig, &part);
}

/// The last run is gone with its manifests and `manifest.json` is the one before it, as a bucket set back to an older version holds it: the rows of that run are read again before the stored cursor is held to the manifest.
fn resume_delivers_the_last_run_of_a_prefix_set_back(rig: Rig, grow: impl FnOnce()) {
    rig.run_ok();
    let older = files_under(&rig.out_dir());
    let alias = rig.out_dir().join("manifest.json");
    let named = std::fs::read(&alias).expect("the first manifest");
    grow();
    rig.run_ok();
    let part = a_declared_part(&rig.out_dir());
    for file in files_under(&rig.out_dir()) {
        if !older.contains(&file) {
            std::fs::remove_file(rig.out_dir().join(&file)).expect("remove the last run's file");
        }
    }
    std::fs::write(&alias, named).expect("put the older manifest back");
    delivers_again(&rig, &part);
}

/// A run lost its file in the folder of the day before, under a destination written with `{date}`: its rows are read again into that folder.
fn resume_delivers_a_gone_part_of_an_earlier_day(rig: Rig, grow: impl FnOnce()) {
    let root = tempfile::tempdir().expect("a destination root");
    let day = |ago: u64| {
        let day = chrono::Utc::now() - std::time::Duration::from_secs(ago * 86_400);
        root.path().join(day.format("%Y-%m-%d").to_string())
    };
    let mut rig = rig.dest_path(day(1));
    rig.run_ok();
    let part = a_declared_part(&day(1));
    let held = total_parquet_rows(&day(1));
    std::fs::remove_file(day(1).join(&part)).expect("remove the earlier day's part");
    grow();
    rig.rebuilt(|r| r.dest_path(root.path().join("{date}")));
    delivers_again(&rig, &part);
    assert_eq!(
        total_parquet_rows(&day(1)),
        held,
        "the earlier day is whole"
    );
    assert!(
        day(0).join("manifest.json").is_file(),
        "the new rows are today's"
    );
}

/// Where a cell of two days delivers, by the name of a day's folder.
struct DayStore<'a> {
    dest: &'a dyn Fn(Rig, &str) -> Rig,
    rows: &'a dyn Fn(&str) -> usize,
    /// Move what the first folder holds to the second; a cloud store keeps the `running` manifest the run wrote when it began.
    shift: &'a dyn Fn(&str, &str),
    /// Remove the named object of a folder, every one for `""`, and count them.
    lose: &'a dyn Fn(&str, &str) -> usize,
}

/// Call `cell` with the folders of days in a local folder, then in GCS under two slashes.
fn in_each_day_store(cell: impl Fn(&DayStore<'_>)) {
    let root = tempfile::tempdir().expect("a destination root");
    let at = |day: &str| root.path().join(day);
    cell(&DayStore {
        dest: &|rig, day| rig.dest_path(at(day)),
        rows: &|day| total_parquet_rows(&at(day)),
        shift: &|first, last| {
            std::fs::create_dir_all(at(last)).expect("the later day");
            for name in files_under(&at(first)) {
                std::fs::rename(at(first).join(&name), at(last).join(&name)).expect("move the run");
            }
        },
        lose: &|day, name| {
            let named = files_under(&at(day));
            let named = named.iter().filter(|f| name.is_empty() || *f == name);
            named
                .map(|f| std::fs::remove_file(at(day).join(f)).expect("remove it"))
                .count()
        },
    });
    ensure_gcs_bucket(UNREAD_BUCKET);
    let prefix = unique_name("oc_vnextday");
    let names = |day: &str| fake_gcs_names(UNREAD_BUCKET, &format!("{prefix}/{day}/"));
    cell(&DayStore {
        dest: &|rig, day| {
            rig.dest_gcs(
                UNREAD_BUCKET,
                &format!("{prefix}//{day}"),
                FAKE_GCS_ENDPOINT,
            )
        },
        rows: &|day| match names(day).iter().any(|n| n.ends_with(".parquet")) {
            true => fake_gcs_parquet_total_rows(UNREAD_BUCKET, &format!("{prefix}/{day}/")),
            false => 0,
        },
        shift: &|first, last| {
            for name in names(first) {
                let bytes = fake_gcs_bytes(UNREAD_BUCKET, &name);
                fake_gcs_put(UNREAD_BUCKET, &name.replace(first, last), &bytes);
                fake_gcs_delete_prefix(UNREAD_BUCKET, &name);
                if name.contains("/manifest-") {
                    let mut began: serde_json::Value =
                        serde_json::from_slice(&bytes).expect("a manifest");
                    began["status"] = "running".into();
                    fake_gcs_put(UNREAD_BUCKET, &name, began.to_string().as_bytes());
                }
            }
        },
        lose: &|day, name| {
            let under = names(day);
            let named = under
                .iter()
                .filter(|key| key.ends_with(&format!("/{name}")) || name.is_empty());
            named
                .map(|key| fake_gcs_delete_prefix(UNREAD_BUCKET, key))
                .sum()
        },
    });
}

/// The folder of the day before, under `{date}`, lost everything, then its `manifest.json` and `_SUCCESS` alone: `validate` says so, `--resume` leaves it a finished delivery, and `validate` agrees.
fn resume_finishes_an_earlier_day_again(rig: Rig, store: &DayStore<'_>) {
    let now = chrono::Utc::now();
    let [today, day] = [0, 24].map(|ago| {
        let day = now - std::time::Duration::from_hours(ago);
        day.format("%Y-%m-%d").to_string()
    });
    let mut rig = (store.dest)(rig, &day);
    rig.run_ok();
    let state = rig.config_path().with_file_name(".rivet_state.db");
    rusqlite::Connection::open(state)
        .and_then(|state| {
            state.execute(
                "UPDATE run_status SET started_at = replace(started_at, ?1, ?2), \
                 finished_at = replace(finished_at, ?1, ?2)",
                [&today, &day],
            )
        })
        .expect("date the run to the day before");
    let rows = (store.rows)(&day);
    rig.rebuilt(|r| (store.dest)(r, "{date}"));
    let ends = &["manifest.json", "_SUCCESS"][..];
    for lost in [&[""][..], ends, ends] {
        for name in lost {
            assert_ne!((store.lose)(&day, name), 0, "`{name}` was there");
        }
        let told = rig.cli(&["validate"]);
        assert_eq!(told.status.code(), Some(3), "{lost:?}: {}", text(&told));
        let out = rig.run_args(&["--resume"]);
        assert!(out.status.success(), "{lost:?}: {}", text(&out));
        let told = rig.cli(&["validate"]);
        assert!(told.status.success(), "{lost:?}: {}", text(&told));
        assert_eq!((store.rows)(&day), rows, "{lost:?}: each row once");
    }
}

/// A run that began the day before and died at `point` is finished today under `{date}`: every row is delivered once over both folders, `validate` passes and `--resume` misses none of them.
fn resume_leaves_a_run_finished_a_day_later(rig: Rig, store: &DayStore<'_>, point: &str) {
    let day = |ago: u64| {
        let day = chrono::Utc::now() - std::time::Duration::from_secs(ago * 86_400);
        day.format("%Y-%m-%d").to_string()
    };
    let held = || i64::try_from((store.rows)(&day(0)) + (store.rows)(&day(1))).expect("a count");
    let mut rig = (store.dest)(rig, &day(1));
    let killed = rig.run_args_env(&[], &[("RIVET_TEST_PANIC_AT", point)]);
    assert!(
        !killed.status.success(),
        "fixture: the run dies at {point}: {}",
        text(&killed)
    );
    rig.rebuilt(|r| (store.dest)(r, "{date}"));
    rig.run_ok();
    assert_eq!(held(), ROWS, "{point}: every row is delivered once");
    if point == KEYSET_DEATHS[0] {
        (store.shift)(&day(1), &day(0));
        began_on(&rig, &day(1), &day(0));
    }
    let checked = rig.cli(&["validate"]);
    assert!(checked.status.success(), "{point}: {}", text(&checked));
    let out = rig.run_args(&["--resume"]);
    assert!(out.status.success(), "{}", text(&out));
    assert!(
        !text(&out).contains("gone from the destination"),
        "no file is missing: {}",
        text(&out)
    );
    assert_eq!(held(), ROWS, "{point}: the rows are read once");
}

/// Record that the delivered run of `rig`, whose folder stays the one of its `first` day, ended on its `last`: 0.35.0 left that of a killed run it finished later.
fn began_on(rig: &Rig, first: &str, last: &str) {
    let state = rig.config_path().with_file_name(".rivet_state.db");
    let recorded = rusqlite::Connection::open(state)
        .and_then(|state| {
            state.execute(
                "UPDATE run_status SET started_at = replace(started_at, ?1, ?2) \
                 WHERE run_id IN (SELECT run_id FROM file_log)",
                [last, first],
            )
        })
        .expect("record when the run began");
    assert_eq!(recorded, 1, "fixture: one delivered run is on record");
}

/// Where a keyset run dies the day before: with no page delivered, and with its first one.
const KEYSET_DEATHS: [&str; 2] = ["keyset_after_open_before_first_page", "after_keyset_page:0"];

/// A later run killed once its cursor is stored hides no run before it: the gone part of the first run is read again.
fn resume_delivers_a_gone_part_before_a_run_killed_at_its_end(rig: Rig, grow: impl FnOnce()) {
    rig.run_ok();
    let part = a_declared_part(&rig.out_dir());
    std::fs::remove_file(rig.out_dir().join(&part)).expect("remove the first run's part");
    grow();
    let killed = rig.run_args_env(&[], &[("RIVET_TEST_PANIC_AT", "after_cursor_commit")]);
    assert!(
        !killed.status.success(),
        "fixture: the later run dies once its cursor is stored: {}",
        text(&killed)
    );
    delivers_again(&rig, &part);
}

fn resume_killed_sql(engine: SqlEngine) {
    let _gcs = needs_source::<FakeGcs>(engine.source_type());
    let (table, _guard) = range_table(engine, "oc_vnextday", ROWS);
    for (index, point) in [
        (0, "after_manifest_update"),
        (1, KEYSET_DEATHS[0]),
        (1, KEYSET_DEATHS[1]),
    ] {
        in_each_day_store(|store| {
            let [incremental, keyset] = cursor_rigs(engine, &table);
            let rig = if index == 0 { incremental } else { keyset };
            resume_leaves_a_run_finished_a_day_later(rig, store, point);
        });
    }
    in_each_day_store(|store| {
        let [incremental, _] = cursor_rigs(engine, &table);
        resume_finishes_an_earlier_day_again(incremental, store);
    });
    let (table, _guard) = range_table(engine, "oc_vkilledend", ROWS);
    let rig = engine
        .rig(&table)
        .mode("incremental")
        .export_line("cursor_column: id");
    resume_delivers_a_gone_part_before_a_run_killed_at_its_end(rig, || {
        insert_ids(engine, &table, ROWS + 1..=ROWS + 5);
    });
    let (table, _guard) = range_table(engine, "oc_vsetback", ROWS);
    let rig = engine
        .rig(&table)
        .mode("incremental")
        .export_line("cursor_column: id");
    resume_delivers_the_last_run_of_a_prefix_set_back(rig, || {
        insert_ids(engine, &table, ROWS + 1..=ROWS + 5);
    });
    let (table, _guard) = range_table(engine, "oc_vday", ROWS);
    let rig = engine
        .rig(&table)
        .mode("incremental")
        .export_line("cursor_column: id");
    resume_delivers_a_gone_part_of_an_earlier_day(rig, || {
        insert_ids(engine, &table, ROWS + 1..=ROWS + 5);
    });
    let (table, _guard) = range_table(engine, "oc_vkilled", ROWS);
    let rig = engine
        .rig(&table)
        .mode("incremental")
        .export_line("cursor_column: id");
    resume_delivers_a_gone_part_after_a_killed_run(
        rig,
        || insert_ids(engine, &table, ROWS + 1..=ROWS + 5),
        "after_source_read",
    );
}

fn resume_killed_mongo() {
    let _gcs = needs_source::<FakeGcs>(SourceType::Mongo);
    let (url, m, _guard) = mongo_db("oc_vnextday", 1);
    m.seed_objectid("t", ROWS);
    let rig = || {
        Rig::mongo_batch("t")
            .source_url(&url)
            .mongo("page_size: 10, resume: true")
    };
    for point in KEYSET_DEATHS {
        in_each_day_store(|store| resume_leaves_a_run_finished_a_day_later(rig(), store, point));
    }
    in_each_day_store(|store| resume_finishes_an_earlier_day_again(rig(), store));
    let (url, m, _guard) = mongo_db("oc_vkilledend", 1);
    m.seed_objectid("t", ROWS);
    let rig = Rig::mongo_batch("t")
        .source_url(&url)
        .mongo("page_size: 10, resume: true");
    resume_delivers_a_gone_part_before_a_run_killed_at_its_end(rig, || m.append_objectid("t", 5));
    let (url, m, _guard) = mongo_db("oc_vsetback", 1);
    m.seed_objectid("t", ROWS);
    let rig = Rig::mongo_batch("t")
        .source_url(&url)
        .mongo("page_size: 10, resume: true");
    resume_delivers_the_last_run_of_a_prefix_set_back(rig, || m.append_objectid("t", 5));
    let (url, m, _guard) = mongo_db("oc_vkilled", 1);
    m.seed_objectid("t", ROWS);
    let rig = Rig::mongo_batch("t")
        .source_url(&url)
        .mongo("page_size: 10, resume: true");
    resume_delivers_a_gone_part_after_a_killed_run(
        rig,
        || m.append_objectid("t", 5),
        "keyset_after_open_before_first_page",
    );
}

/// What a cell removes from the last delivery before a later run writes and fails.
#[derive(Clone, Copy, Debug)]
enum Removed {
    Nothing,
    APart,
    Everything,
}

/// A later run that writes parts, then fails its quality gate, leaves a failed `manifest.json` and no `_SUCCESS`: over an intact delivery `--resume` continues and delivers the source; over a gone part, and over a delivery that is gone whole, it reads that part again too.
fn resume_after_a_run_that_wrote_and_failed(rig: Rig, grow: impl FnOnce(), removed: Removed) {
    let rig = rig
        .export_line("quality:")
        .export_line("  row_count_max: 60");
    let mut rig = a_graded_run_may_leave(rig, &[]);
    rig.run_ok();
    let part = a_declared_part(&rig.out_dir());
    match removed {
        Removed::Nothing => {}
        Removed::APart => {
            std::fs::remove_file(rig.out_dir().join(&part)).expect("remove the delivered part");
        }
        Removed::Everything => {
            for f in std::fs::read_dir(rig.out_dir())
                .expect("the prefix")
                .flatten()
            {
                let _ = std::fs::remove_file(f.path());
            }
        }
    }
    grow();
    let failed = rig.run_args(&[]);
    assert!(
        !failed.status.success(),
        "fixture: the later run fails its gate: {}",
        text(&failed)
    );
    assert!(
        rig.out_dir().join("manifest.json").exists(),
        "fixture: the failed run wrote its manifest"
    );
    if let Removed::Nothing = removed {
        rig.replace_export_line("  row_count_max:", "  row_count_max: 100000");
        let resumed = rig.run_args(&["--resume"]);
        assert!(
            resumed.status.success(),
            "an intact delivery continues: {}",
            text(&resumed)
        );
        return;
    }
    rig.replace_export_line("  row_count_max:", "  row_count_max: 100000");
    delivers_again(&rig, &part);
}

fn resume_wrote_and_failed_sql(engine: SqlEngine) {
    for removed in [Removed::Nothing, Removed::APart, Removed::Everything] {
        let (table, _guard) = range_table(engine, "oc_vwrote", ROWS);
        let rig = engine
            .rig(&table)
            .mode("incremental")
            .export_line("cursor_column: id");
        resume_after_a_run_that_wrote_and_failed(
            rig,
            || insert_ids(engine, &table, ROWS + 1..=ROWS + 100),
            removed,
        );
    }
}

fn resume_wrote_and_failed_mongo() {
    for removed in [Removed::Nothing, Removed::APart, Removed::Everything] {
        let (url, m, _guard) = mongo_db("oc_vwrote", 1);
        m.seed_objectid("t", ROWS);
        let rig = Rig::mongo_batch("t")
            .source_url(&url)
            .mongo("page_size: 10, resume: true");
        resume_after_a_run_that_wrote_and_failed(rig, || m.append_objectid("t", 100), removed);
    }
}

/// Amendment to owner decision 8: a cursor run that delivered no row does not hide the last run that did; its gone part is read again, also where the run's manifest copy went with it.
fn resume_over_a_gone_part_behind_an_empty_run(rig: Rig, grow: impl FnOnce(), copy_too: bool) {
    rig.run_ok();
    let part = a_declared_part(&rig.out_dir());
    let copies: Vec<_> = std::fs::read_dir(rig.out_dir())
        .expect("the prefix")
        .flatten()
        .map(|f| f.path())
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("manifest-") && n.ends_with(".json"))
        })
        .collect();
    assert_eq!(
        copies.len(),
        1,
        "fixture: the delivering run wrote one copy"
    );
    let empty = rig.run_args(&[]);
    assert!(
        empty.status.success(),
        "fixture: the empty run succeeds: {}",
        text(&empty)
    );
    std::fs::remove_file(rig.out_dir().join(&part)).expect("remove the delivering run's part");
    if copy_too {
        std::fs::remove_file(&copies[0]).expect("remove the delivering run's manifest copy");
    }
    grow();
    delivers_again(&rig, &part);
}

/// A cursor run that delivered no row, then a run that wrote a part and failed, do not hide the last run that delivered: its gone part is read again.
fn resume_delivers_a_gone_part_behind_an_empty_and_a_failed_run(rig: Rig, grow: impl FnOnce()) {
    let rig = rig
        .export_line("quality:")
        .export_line("  row_count_max: 60");
    let mut rig = a_graded_run_may_leave(rig, &[]);
    rig.run_ok();
    let part = a_declared_part(&rig.out_dir());
    let empty = rig.run_args(&[]);
    assert!(
        empty.status.success(),
        "fixture: the empty run succeeds: {}",
        text(&empty)
    );
    grow();
    let failed = rig.run_args(&[]);
    assert!(
        !failed.status.success(),
        "fixture: the later run fails its gate: {}",
        text(&failed)
    );
    std::fs::remove_file(rig.out_dir().join(&part)).expect("remove the delivering run's part");
    rig.replace_export_line("  row_count_max:", "  row_count_max: 100000");
    delivers_again(&rig, &part);
}

fn resume_empty_then_failed_sql(engine: SqlEngine) {
    let (table, _guard) = range_table(engine, "oc_vemptyf", ROWS);
    let rig = engine
        .rig(&table)
        .mode("incremental")
        .export_line("cursor_column: id");
    resume_delivers_a_gone_part_behind_an_empty_and_a_failed_run(rig, || {
        insert_ids(engine, &table, ROWS + 1..=ROWS + 100)
    });
}

fn resume_empty_then_failed_mongo() {
    let (url, m, _guard) = mongo_db("oc_vemptyf", 1);
    m.seed_objectid("t", ROWS);
    let rig = Rig::mongo_batch("t")
        .source_url(&url)
        .mongo("page_size: 10, resume: true");
    resume_delivers_a_gone_part_behind_an_empty_and_a_failed_run(rig, || {
        m.append_objectid("t", 100)
    });
}

/// A delivery `rivet load` recorded and `cleanup_source` removed (parts, manifests, marker) was consumed on purpose: `run --resume` and `apply --resume` deliver the rows past the cursor instead of refusing it as lost.
fn resume_after_a_load_cleaned_the_delivery(rig: Rig, grow: impl FnOnce(), new_rows: i64) {
    let rig = rig
        .no_oracle("rivet load consumed the first delivery; the destination holds only the delta");
    rig.run_ok();
    rig.edit_state(
        "INSERT INTO loaded_source_run (target_table, source_run_id, load_id, loaded_at) \
         SELECT 'w.d.t', run_id, 'load-1', '2026-12-05T00:00:00Z' FROM run_status \
         WHERE export_name = '{export}'",
        1,
    );
    for f in std::fs::read_dir(rig.out_dir())
        .expect("the prefix")
        .flatten()
    {
        std::fs::remove_file(f.path()).expect("the load's cleanup");
    }
    grow();
    let resumed = rig.run_args(&["--resume"]);
    assert!(
        resumed.status.success(),
        "a consumed delivery is not lost: {}",
        text(&resumed)
    );
    let manifest: serde_json::Value = serde_json::from_slice(
        &std::fs::read(rig.out_dir().join("manifest.json")).expect("the delta's manifest"),
    )
    .expect("a manifest");
    assert_eq!(
        manifest["row_count"], new_rows,
        "the delta is delivered: {manifest}"
    );
    let applied = rig.apply_env(&rig.config_path(), &["--resume"], &[]);
    assert!(
        applied.status.success(),
        "apply --resume over a consumed delivery runs: {}",
        text(&applied)
    );
}

fn resume_after_load_sql(engine: SqlEngine) {
    let (table, _guard) = range_table(engine, "oc_vloaded", ROWS);
    let rig = engine
        .rig(&table)
        .mode("incremental")
        .export_line("cursor_column: id");
    resume_after_a_load_cleaned_the_delivery(
        rig,
        || insert_ids(engine, &table, ROWS + 1..=ROWS + 5),
        5,
    );
}

fn resume_after_load_mongo() {
    let (url, m, _guard) = mongo_db("oc_vloaded", 1);
    m.seed_objectid("t", ROWS);
    let rig = Rig::mongo_batch("t")
        .source_url(&url)
        .mongo("page_size: 10, resume: true");
    resume_after_a_load_cleaned_the_delivery(rig, || m.append_objectid("t", 5), 5);
}

fn resume_empty_run_sql(engine: SqlEngine, copy_too: bool) {
    let (table, _guard) = range_table(engine, "oc_vempty", ROWS);
    let rig = engine
        .rig(&table)
        .mode("incremental")
        .export_line("cursor_column: id");
    resume_over_a_gone_part_behind_an_empty_run(
        rig,
        || insert_ids(engine, &table, ROWS + 1..=ROWS + 5),
        copy_too,
    );
}

fn resume_empty_run_mongo(copy_too: bool) {
    let (url, m, _guard) = mongo_db("oc_vempty", 1);
    m.seed_objectid("t", ROWS);
    let rig = Rig::mongo_batch("t")
        .source_url(&url)
        .mongo("page_size: 10, resume: true");
    resume_over_a_gone_part_behind_an_empty_run(rig, || m.append_objectid("t", 5), copy_too);
}

/// A finished export of `ROWS` rows of the source `kind` under `tag` in each shape a resume reads a part's range from, the range its refusal names, and its drop guard; MongoDB's are a plain and a paged scan.
fn finished_exports(
    kind: SourceType,
    tag: &str,
) -> Vec<(Rig, &'static str, Box<dyn std::any::Any>)> {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => ["key range", "key range", "range not recorded"]
            .into_iter()
            .enumerate()
            .map(|(i, range)| {
                let (table, guard) = range_table(engine, tag, ROWS);
                let rig = finished_rigs(engine, &table).into_iter().nth(i).unwrap();
                (rig, range, guard)
            })
            .collect(),
        LiveSource::Mongo => [
            (None, "range not recorded"),
            (Some("page_size: 10"), "key range"),
        ]
        .into_iter()
        .map(|(options, range)| {
            let (url, m, guard) = mongo_db(tag, ROWS);
            let rig = Rig::mongo_batch("t").source_url(&url);
            let rig = match options {
                Some(o) => rig.mongo(o),
                None => rig,
            };
            let held: Box<dyn std::any::Any> = Box::new((m, guard));
            (rig, range, held)
        })
        .collect(),
    }
}

/// A table (MongoDB: a collection) of `ROWS` rows of the source `kind` under `tag`, a fresh rig of its full export on each call, and its drop guard.
fn full_source(kind: SourceType, tag: &str) -> (Box<dyn Fn() -> Rig>, Box<dyn std::any::Any>) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            let (table, guard) = range_table(engine, tag, ROWS);
            (Box::new(move || engine.rig(&table)), guard)
        }
        LiveSource::Mongo => {
            let (url, m, guard) = mongo_db(tag, ROWS);
            (
                Box::new(move || Rig::mongo_batch("t").source_url(&url)),
                Box::new((m, guard)),
            )
        }
    }
}

/// RIVET_DEST_COMMITTED_PART_GONE on the source `kind`: a finished export with a declared part gone is refused by `--resume` and walked out where no record tells the part's rows, and delivers them again where one does.
fn resume_over_a_finished_export_with_a_gone_part_is_refused(kind: SourceType) {
    for (rig, range, _guard) in finished_exports(kind, "oc_vgone") {
        match range {
            "key range" => resume_delivers_a_gone_part_again(rig),
            _ => resume_refuses_a_gone_part(rig, range),
        }
    }
}

/// RIVET_DEST_PREFIX_FOREIGN_EXPORT on the source `kind`: `--resume` of an export whose prefix holds another export's manifest is refused and walked out.
fn resume_over_another_exports_prefix_is_refused(kind: SourceType) {
    let (rig, _guard) = full_source(kind, "oc_vforeign");
    resume_refuses_a_foreign_export(rig(), rig().export_named("oc_vforeign_other"));
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn resume_over_a_finished_cursor_export_delivers_the_delta_postgres() {
    resume_cursor_delivers_the_delta(SqlEngine::Pg);
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn resume_over_a_finished_cursor_export_delivers_the_delta_mysql() {
    resume_cursor_delivers_the_delta(SqlEngine::Mysql);
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn resume_over_a_finished_cursor_export_delivers_the_delta_mssql() {
    resume_cursor_delivers_the_delta(SqlEngine::Mssql);
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle"]
fn resume_over_a_finished_cursor_export_delivers_the_delta_oracle() {
    resume_cursor_delivers_the_delta(SqlEngine::Oracle);
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn resume_over_the_last_runs_gone_part_delivers_it_again_postgres() {
    resume_delivers_the_last_runs_gone_part_again(SqlEngine::Pg);
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn resume_over_the_last_runs_gone_part_delivers_it_again_mysql() {
    resume_delivers_the_last_runs_gone_part_again(SqlEngine::Mysql);
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn resume_over_the_last_runs_gone_part_delivers_it_again_mssql() {
    resume_delivers_the_last_runs_gone_part_again(SqlEngine::Mssql);
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle"]
fn resume_over_the_last_runs_gone_part_delivers_it_again_oracle() {
    resume_delivers_the_last_runs_gone_part_again(SqlEngine::Oracle);
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn resume_of_a_keyset_export_without_a_checkpoint_is_refused_postgres() {
    resume_without_a_checkpoint_is_refused(SqlEngine::Pg);
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn resume_of_a_keyset_export_without_a_checkpoint_is_refused_mysql() {
    resume_without_a_checkpoint_is_refused(SqlEngine::Mysql);
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn resume_of_a_keyset_export_without_a_checkpoint_is_refused_mssql() {
    resume_without_a_checkpoint_is_refused(SqlEngine::Mssql);
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle"]
fn resume_of_a_keyset_export_without_a_checkpoint_is_refused_oracle() {
    resume_without_a_checkpoint_is_refused(SqlEngine::Oracle);
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn resume_over_a_gone_part_delivers_it_again_after_a_failed_run_postgres() {
    resume_delivers_a_gone_part_after_a_failed_run(SqlEngine::Pg);
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn resume_over_a_lost_delivery_is_refused_postgres() {
    resume_lost_sql(SqlEngine::Pg);
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn resume_over_a_gone_part_delivers_it_again_after_a_failed_run_mysql() {
    resume_delivers_a_gone_part_after_a_failed_run(SqlEngine::Mysql);
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn resume_over_a_lost_delivery_is_refused_mysql() {
    resume_lost_sql(SqlEngine::Mysql);
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn resume_over_a_gone_part_delivers_it_again_after_a_failed_run_mssql() {
    resume_delivers_a_gone_part_after_a_failed_run(SqlEngine::Mssql);
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn resume_over_a_lost_delivery_is_refused_mssql() {
    resume_lost_sql(SqlEngine::Mssql);
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle"]
fn resume_over_a_gone_part_delivers_it_again_after_a_failed_run_oracle() {
    resume_delivers_a_gone_part_after_a_failed_run(SqlEngine::Oracle);
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle"]
fn resume_over_a_lost_delivery_is_refused_oracle() {
    resume_lost_sql(SqlEngine::Oracle);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_a_lost_delivery_is_refused_mongo() {
    resume_lost_mongo();
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_a_finished_cursor_export_delivers_the_delta_mongo() {
    resume_mongo_cursor_delivers_the_delta();
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn resume_over_a_gone_part_delivers_it_again_after_a_killed_run_postgres() {
    resume_killed_sql(SqlEngine::Pg);
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn resume_over_a_gone_part_delivers_it_again_after_a_killed_run_mysql() {
    resume_killed_sql(SqlEngine::Mysql);
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn resume_over_a_gone_part_delivers_it_again_after_a_killed_run_mssql() {
    resume_killed_sql(SqlEngine::Mssql);
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle"]
fn resume_over_a_gone_part_delivers_it_again_after_a_killed_run_oracle() {
    resume_killed_sql(SqlEngine::Oracle);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_a_gone_part_delivers_it_again_after_a_killed_run_mongo() {
    resume_killed_mongo();
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn resume_over_the_last_delivery_after_a_run_that_wrote_and_failed_postgres() {
    resume_wrote_and_failed_sql(SqlEngine::Pg);
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn resume_over_the_last_delivery_after_a_run_that_wrote_and_failed_mysql() {
    resume_wrote_and_failed_sql(SqlEngine::Mysql);
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn resume_over_the_last_delivery_after_a_run_that_wrote_and_failed_mssql() {
    resume_wrote_and_failed_sql(SqlEngine::Mssql);
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle"]
fn resume_over_the_last_delivery_after_a_run_that_wrote_and_failed_oracle() {
    resume_wrote_and_failed_sql(SqlEngine::Oracle);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_the_last_delivery_after_a_run_that_wrote_and_failed_mongo() {
    resume_wrote_and_failed_mongo();
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn resume_over_a_gone_part_behind_an_empty_run_delivers_it_again_postgres() {
    resume_empty_run_sql(SqlEngine::Pg, false);
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn resume_over_a_gone_part_and_its_copy_behind_an_empty_run_delivers_it_again_postgres() {
    resume_empty_run_sql(SqlEngine::Pg, true);
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn resume_over_a_gone_part_behind_an_empty_run_delivers_it_again_mysql() {
    resume_empty_run_sql(SqlEngine::Mysql, false);
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn resume_over_a_gone_part_and_its_copy_behind_an_empty_run_delivers_it_again_mysql() {
    resume_empty_run_sql(SqlEngine::Mysql, true);
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn resume_over_a_gone_part_behind_an_empty_run_delivers_it_again_mssql() {
    resume_empty_run_sql(SqlEngine::Mssql, false);
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn resume_over_a_gone_part_and_its_copy_behind_an_empty_run_delivers_it_again_mssql() {
    resume_empty_run_sql(SqlEngine::Mssql, true);
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle"]
fn resume_over_a_gone_part_behind_an_empty_run_delivers_it_again_oracle() {
    resume_empty_run_sql(SqlEngine::Oracle, false);
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle"]
fn resume_over_a_gone_part_and_its_copy_behind_an_empty_run_delivers_it_again_oracle() {
    resume_empty_run_sql(SqlEngine::Oracle, true);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_a_gone_part_behind_an_empty_run_delivers_it_again_mongo() {
    resume_empty_run_mongo(false);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_a_gone_part_and_its_copy_behind_an_empty_run_delivers_it_again_mongo() {
    resume_empty_run_mongo(true);
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn resume_over_a_gone_part_behind_an_empty_and_a_failed_run_delivers_it_again_postgres() {
    resume_empty_then_failed_sql(SqlEngine::Pg);
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn resume_over_a_gone_part_behind_an_empty_and_a_failed_run_delivers_it_again_mysql() {
    resume_empty_then_failed_sql(SqlEngine::Mysql);
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn resume_over_a_gone_part_behind_an_empty_and_a_failed_run_delivers_it_again_mssql() {
    resume_empty_then_failed_sql(SqlEngine::Mssql);
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle"]
fn resume_over_a_gone_part_behind_an_empty_and_a_failed_run_delivers_it_again_oracle() {
    resume_empty_then_failed_sql(SqlEngine::Oracle);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_a_gone_part_behind_an_empty_and_a_failed_run_delivers_it_again_mongo() {
    resume_empty_then_failed_mongo();
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn resume_over_a_delivery_rivet_load_consumed_delivers_the_delta_postgres() {
    resume_after_load_sql(SqlEngine::Pg);
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn resume_over_a_delivery_rivet_load_consumed_delivers_the_delta_mysql() {
    resume_after_load_sql(SqlEngine::Mysql);
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn resume_over_a_delivery_rivet_load_consumed_delivers_the_delta_mssql() {
    resume_after_load_sql(SqlEngine::Mssql);
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle"]
fn resume_over_a_delivery_rivet_load_consumed_delivers_the_delta_oracle() {
    resume_after_load_sql(SqlEngine::Oracle);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_a_delivery_rivet_load_consumed_delivers_the_delta_mongo() {
    resume_after_load_mongo();
}

/// On a `test_decoding` slot a copy with the same rows, swapped in under the captured name, is refused until `rivet state accept` keeps the stream; then the changes made after the swap are delivered.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_copy_swapped_in_for_a_cdc_table_is_read_on_after_state_accept() {
    needs_stream::<()>(SourceType::Postgres);
    let mut s = pg_on_its_own_slot("oc_copy", true);
    s.rig.run_ok();
    s.insert(7);
    s.settle();
    s.rig.run_ok();
    s.replace_table(7, false);
    s.insert(8);
    let accept = "(a schema-change tool swapped it in), run `rivet state accept -c";
    s.rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        TRUNCATED,
        vec![
            deletes_only_the_checkpoint(Then::Refuses(TRUNCATED)),
            Remedy::new(accept, Then::DeliversTheSource, |r| {
                let kept = r.cli(&["state", "accept", "--export", r.export_name()]);
                assert!(kept.status.success(), "{}", text(&kept));
            }),
        ],
    );
    let rows = parquet_rows(&s.rig.out_dir());
    assert_eq!(rows, 2, "row 7 is not delivered again, row 8 is");
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_checkpoint_another_config_reads_is_refused_and_walked_out_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_checkpoint_another_config_reads_is_refused_and_walked_out(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_checkpoint_another_config_reads_is_refused_and_walked_out_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_checkpoint_another_config_reads_is_refused_and_walked_out(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_checkpoint_another_config_reads_is_refused_and_walked_out_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_checkpoint_another_config_reads_is_refused_and_walked_out(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_checkpoint_another_config_reads_is_refused_and_walked_out_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_checkpoint_another_config_reads_is_refused_and_walked_out(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_checkpoint_another_config_reads_is_refused_and_walked_out_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_checkpoint_another_config_reads_is_refused_and_walked_out(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_checkpoint_of_another_server_is_refused_or_names_no_server_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_checkpoint_of_another_server_is_refused_or_names_no_server(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_checkpoint_of_another_server_is_refused_or_names_no_server_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_checkpoint_of_another_server_is_refused_or_names_no_server(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_checkpoint_of_another_server_is_refused_or_names_no_server_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_checkpoint_of_another_server_is_refused_or_names_no_server(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_checkpoint_of_another_server_is_refused_or_names_no_server_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_checkpoint_of_another_server_is_refused_or_names_no_server(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_checkpoint_of_another_server_is_refused_or_names_no_server_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_checkpoint_of_another_server_is_refused_or_names_no_server(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_a_finished_export_with_a_gone_part_is_refused_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    resume_over_a_finished_export_with_a_gone_part_is_refused(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_a_finished_export_with_a_gone_part_is_refused_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    resume_over_a_finished_export_with_a_gone_part_is_refused(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_a_finished_export_with_a_gone_part_is_refused_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    resume_over_a_finished_export_with_a_gone_part_is_refused(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_a_finished_export_with_a_gone_part_is_refused_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    resume_over_a_finished_export_with_a_gone_part_is_refused(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_a_finished_export_with_a_gone_part_is_refused_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    resume_over_a_finished_export_with_a_gone_part_is_refused(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_another_exports_prefix_is_refused_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    resume_over_another_exports_prefix_is_refused(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_another_exports_prefix_is_refused_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    resume_over_another_exports_prefix_is_refused(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_another_exports_prefix_is_refused_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    resume_over_another_exports_prefix_is_refused(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_another_exports_prefix_is_refused_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    resume_over_another_exports_prefix_is_refused(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_another_exports_prefix_is_refused_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    resume_over_another_exports_prefix_is_refused(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stale_low_estimate_does_not_run_chunked_as_one_pass_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_stale_low_estimate_does_not_run_chunked_as_one_pass(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stale_low_estimate_does_not_run_chunked_as_one_pass_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_stale_low_estimate_does_not_run_chunked_as_one_pass(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stale_low_estimate_does_not_run_chunked_as_one_pass_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_stale_low_estimate_does_not_run_chunked_as_one_pass(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stale_low_estimate_does_not_run_chunked_as_one_pass_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_stale_low_estimate_does_not_run_chunked_as_one_pass(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_config_init_writes_runs_full_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    the_config_init_writes_runs_full(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_config_init_writes_runs_full_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    the_config_init_writes_runs_full(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_config_init_writes_runs_full_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    the_config_init_writes_runs_full(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn the_config_init_writes_runs_full_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    the_config_init_writes_runs_full(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_config_init_writes_runs_full_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    the_config_init_writes_runs_full(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_config_init_writes_runs_incremental_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    the_config_init_writes_runs_incremental(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_config_init_writes_runs_incremental_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    the_config_init_writes_runs_incremental(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_config_init_writes_runs_incremental_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    the_config_init_writes_runs_incremental(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn the_config_init_writes_runs_incremental_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    the_config_init_writes_runs_incremental(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_config_init_writes_runs_chunked_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    the_config_init_writes_runs_chunked(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_config_init_writes_runs_chunked_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    the_config_init_writes_runs_chunked(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_config_init_writes_runs_chunked_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    the_config_init_writes_runs_chunked(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn the_config_init_writes_runs_chunked_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    the_config_init_writes_runs_chunked(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_config_init_writes_runs_cdc_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    the_config_init_writes_runs_cdc(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_config_init_writes_runs_cdc_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    the_config_init_writes_runs_cdc(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_config_init_writes_runs_cdc_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    the_config_init_writes_runs_cdc(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn the_config_init_writes_runs_cdc_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    the_config_init_writes_runs_cdc(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_config_init_writes_runs_cdc_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    the_config_init_writes_runs_cdc(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_without_the_checkpoint_beside_an_unfinished_run_is_refused_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_run_without_the_checkpoint_beside_an_unfinished_run_is_refused(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_without_the_checkpoint_beside_an_unfinished_run_is_refused_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_run_without_the_checkpoint_beside_an_unfinished_run_is_refused(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_without_the_checkpoint_beside_an_unfinished_run_is_refused_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_run_without_the_checkpoint_beside_an_unfinished_run_is_refused(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_without_the_checkpoint_beside_an_unfinished_run_is_refused_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_run_without_the_checkpoint_beside_an_unfinished_run_is_refused(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn run_validate_fails_the_run_over_a_failed_validation_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    run_validate_fails_the_run_over_a_failed_validation(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn run_validate_fails_the_run_over_a_failed_validation_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    run_validate_fails_the_run_over_a_failed_validation(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn run_validate_fails_the_run_over_a_failed_validation_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    run_validate_fails_the_run_over_a_failed_validation(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn run_validate_fails_the_run_over_a_failed_validation_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    run_validate_fails_the_run_over_a_failed_validation(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn run_validate_fails_the_run_over_a_failed_validation_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    run_validate_fails_the_run_over_a_failed_validation(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn run_validate_does_not_pass_over_a_manifest_the_store_withholds_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    run_validate_does_not_pass_over_a_manifest_the_store_withholds(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn run_validate_does_not_pass_over_a_manifest_the_store_withholds_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    run_validate_does_not_pass_over_a_manifest_the_store_withholds(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn run_validate_does_not_pass_over_a_manifest_the_store_withholds_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    run_validate_does_not_pass_over_a_manifest_the_store_withholds(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn run_validate_does_not_pass_over_a_manifest_the_store_withholds_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    run_validate_does_not_pass_over_a_manifest_the_store_withholds(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn run_validate_does_not_pass_over_a_manifest_the_store_withholds_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    run_validate_does_not_pass_over_a_manifest_the_store_withholds(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_does_not_pass_over_a_run_copy_the_store_withholds_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    validate_does_not_pass_over_a_run_copy_the_store_withholds(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_does_not_pass_over_a_run_copy_the_store_withholds_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    validate_does_not_pass_over_a_run_copy_the_store_withholds(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_does_not_pass_over_a_run_copy_the_store_withholds_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    validate_does_not_pass_over_a_run_copy_the_store_withholds(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_does_not_pass_over_a_run_copy_the_store_withholds_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    validate_does_not_pass_over_a_run_copy_the_store_withholds(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_does_not_pass_over_a_run_copy_the_store_withholds_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    validate_does_not_pass_over_a_run_copy_the_store_withholds(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_does_not_pass_a_part_whose_bytes_changed_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    validate_does_not_pass_a_part_whose_bytes_changed(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_does_not_pass_a_part_whose_bytes_changed_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    validate_does_not_pass_a_part_whose_bytes_changed(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_does_not_pass_a_part_whose_bytes_changed_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    validate_does_not_pass_a_part_whose_bytes_changed(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_does_not_pass_a_part_whose_bytes_changed_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    validate_does_not_pass_a_part_whose_bytes_changed(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_does_not_pass_a_part_whose_bytes_changed_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    validate_does_not_pass_a_part_whose_bytes_changed(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_names_the_parts_without_a_recorded_checksum_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    validate_names_the_parts_without_a_recorded_checksum(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_names_the_parts_without_a_recorded_checksum_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    validate_names_the_parts_without_a_recorded_checksum(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_names_the_parts_without_a_recorded_checksum_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    validate_names_the_parts_without_a_recorded_checksum(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_names_the_parts_without_a_recorded_checksum_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    validate_names_the_parts_without_a_recorded_checksum(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_names_the_parts_without_a_recorded_checksum_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    validate_names_the_parts_without_a_recorded_checksum(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_does_not_pass_a_cdc_part_whose_bytes_changed_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    validate_does_not_pass_a_cdc_part_whose_bytes_changed(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_does_not_pass_a_cdc_part_whose_bytes_changed_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    validate_does_not_pass_a_cdc_part_whose_bytes_changed(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_does_not_pass_a_cdc_part_whose_bytes_changed_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    validate_does_not_pass_a_cdc_part_whose_bytes_changed(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_does_not_pass_a_cdc_part_whose_bytes_changed_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    validate_does_not_pass_a_cdc_part_whose_bytes_changed(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_does_not_pass_a_cdc_part_whose_bytes_changed_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    validate_does_not_pass_a_cdc_part_whose_bytes_changed(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_missing_success_marker_is_a_delivery_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_missing_success_marker_is_a_delivery(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_missing_success_marker_is_a_delivery_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_missing_success_marker_is_a_delivery(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_missing_success_marker_is_a_delivery_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_missing_success_marker_is_a_delivery(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_missing_success_marker_is_a_delivery_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_missing_success_marker_is_a_delivery(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_missing_success_marker_is_a_delivery_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_missing_success_marker_is_a_delivery(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_that_exits_failed_is_told_failed_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_run_that_exits_failed_is_told_failed(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_that_exits_failed_is_told_failed_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_run_that_exits_failed_is_told_failed(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_that_exits_failed_is_told_failed_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_run_that_exits_failed_is_told_failed(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_that_exits_failed_is_told_failed_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_run_that_exits_failed_is_told_failed(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_that_exits_failed_is_told_failed_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_run_that_exits_failed_is_told_failed(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_run_without_its_success_marker_is_a_delivery_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_cdc_run_without_its_success_marker_is_a_delivery(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_run_without_its_success_marker_is_a_delivery_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_cdc_run_without_its_success_marker_is_a_delivery(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_run_without_its_success_marker_is_a_delivery_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_cdc_run_without_its_success_marker_is_a_delivery(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_run_without_its_success_marker_is_a_delivery_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_cdc_run_without_its_success_marker_is_a_delivery(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_run_without_its_success_marker_is_a_delivery_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_cdc_run_without_its_success_marker_is_a_delivery(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_first_cdc_run_whose_baseline_wrote_parts_keeps_its_anchor_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_first_cdc_run_whose_baseline_wrote_parts_keeps_its_anchor(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_first_cdc_run_whose_baseline_wrote_parts_keeps_its_anchor_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_first_cdc_run_whose_baseline_wrote_parts_keeps_its_anchor(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_first_cdc_run_whose_baseline_wrote_parts_keeps_its_anchor_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_first_cdc_run_whose_baseline_wrote_parts_keeps_its_anchor(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_first_cdc_run_whose_baseline_wrote_parts_keeps_its_anchor_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_first_cdc_run_whose_baseline_wrote_parts_keeps_its_anchor(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_first_cdc_run_whose_baseline_wrote_parts_keeps_its_anchor_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_first_cdc_run_whose_baseline_wrote_parts_keeps_its_anchor(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_that_failed_reconcile_is_recorded_failed_and_not_loaded_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_run_that_failed_reconcile_is_recorded_failed_and_not_loaded(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_that_failed_reconcile_is_recorded_failed_and_not_loaded_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_run_that_failed_reconcile_is_recorded_failed_and_not_loaded(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_that_failed_reconcile_is_recorded_failed_and_not_loaded_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_run_that_failed_reconcile_is_recorded_failed_and_not_loaded(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_that_failed_reconcile_is_recorded_failed_and_not_loaded_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_run_that_failed_reconcile_is_recorded_failed_and_not_loaded(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_that_failed_reconcile_is_recorded_failed_and_not_loaded_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_run_that_failed_reconcile_is_recorded_failed_and_not_loaded(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn repair_settles_a_failed_run_reconcile_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    repair_settles_a_failed_run_reconcile(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn repair_settles_a_failed_run_reconcile_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    repair_settles_a_failed_run_reconcile(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn repair_settles_a_failed_run_reconcile_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    repair_settles_a_failed_run_reconcile(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn repair_settles_a_failed_run_reconcile_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    repair_settles_a_failed_run_reconcile(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_drifted_chunk_fails_reconcile_and_is_repaired_beside_its_part_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_drifted_chunk_fails_reconcile_and_is_repaired_beside_its_part(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_drifted_chunk_fails_reconcile_and_is_repaired_beside_its_part_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_drifted_chunk_fails_reconcile_and_is_repaired_beside_its_part(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_drifted_chunk_fails_reconcile_and_is_repaired_beside_its_part_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_drifted_chunk_fails_reconcile_and_is_repaired_beside_its_part(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_drifted_chunk_fails_reconcile_and_is_repaired_beside_its_part_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_drifted_chunk_fails_reconcile_and_is_repaired_beside_its_part(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_with_nothing_in_progress_is_refused_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    resume_with_nothing_in_progress_is_refused(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_with_nothing_in_progress_is_refused_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    resume_with_nothing_in_progress_is_refused(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_with_nothing_in_progress_is_refused_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    resume_with_nothing_in_progress_is_refused(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_with_nothing_in_progress_is_refused_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    resume_with_nothing_in_progress_is_refused(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_repair_the_manifest_does_not_name_is_still_owed_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_repair_the_manifest_does_not_name_is_still_owed(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_repair_the_manifest_does_not_name_is_still_owed_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_repair_the_manifest_does_not_name_is_still_owed(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_repair_the_manifest_does_not_name_is_still_owed_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_repair_the_manifest_does_not_name_is_still_owed(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_repair_the_manifest_does_not_name_is_still_owed_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_repair_the_manifest_does_not_name_is_still_owed(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_repair_is_recorded_as_it_ended_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_repair_is_recorded_as_it_ended(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_repair_is_recorded_as_it_ended_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_repair_is_recorded_as_it_ended(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_repair_is_recorded_as_it_ended_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_repair_is_recorded_as_it_ended(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_repair_is_recorded_as_it_ended_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_repair_is_recorded_as_it_ended(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_repair_with_a_failed_chunk_is_a_failure_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_repair_with_a_failed_chunk_is_a_failure(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_repair_with_a_failed_chunk_is_a_failure_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_repair_with_a_failed_chunk_is_a_failure(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_repair_with_a_failed_chunk_is_a_failure_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_repair_with_a_failed_chunk_is_a_failure(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_repair_with_a_failed_chunk_is_a_failure_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_repair_with_a_failed_chunk_is_a_failure(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_continued_run_is_graded_on_every_part_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_continued_run_is_graded_on_every_part(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_continued_run_is_graded_on_every_part_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_continued_run_is_graded_on_every_part(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_continued_run_is_graded_on_every_part_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_continued_run_is_graded_on_every_part(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_continued_run_is_graded_on_every_part_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_continued_run_is_graded_on_every_part(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_split_export_is_graded_as_one_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_split_export_is_graded_as_one(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_split_export_is_graded_as_one_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_split_export_is_graded_as_one(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_split_export_is_graded_as_one_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_split_export_is_graded_as_one(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_split_export_is_graded_as_one_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_split_export_is_graded_as_one(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_baseline_under_reconcile_is_not_counted_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_cdc_baseline_under_reconcile_is_not_counted(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_baseline_under_reconcile_is_not_counted_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_cdc_baseline_under_reconcile_is_not_counted(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_baseline_under_reconcile_is_not_counted_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_cdc_baseline_under_reconcile_is_not_counted(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_baseline_under_reconcile_is_not_counted_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_cdc_baseline_under_reconcile_is_not_counted(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_baseline_under_reconcile_is_not_counted_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_cdc_baseline_under_reconcile_is_not_counted(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unmeetable_content_verify_is_refused_before_the_run_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_unmeetable_content_verify_is_refused_before_the_run(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unmeetable_content_verify_is_refused_before_the_run_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_unmeetable_content_verify_is_refused_before_the_run(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unmeetable_content_verify_is_refused_before_the_run_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_unmeetable_content_verify_is_refused_before_the_run(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unmeetable_content_verify_is_refused_before_the_run_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_unmeetable_content_verify_is_refused_before_the_run(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unmeetable_content_verify_is_refused_before_the_run_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    an_unmeetable_content_verify_is_refused_before_the_run(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unmeetable_content_verify_baseline_is_refused_before_the_anchor_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_unmeetable_content_verify_baseline_is_refused_before_the_anchor(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unmeetable_content_verify_baseline_is_refused_before_the_anchor_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_unmeetable_content_verify_baseline_is_refused_before_the_anchor(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unmeetable_content_verify_baseline_is_refused_before_the_anchor_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_unmeetable_content_verify_baseline_is_refused_before_the_anchor(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unmeetable_content_verify_baseline_is_refused_before_the_anchor_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_unmeetable_content_verify_baseline_is_refused_before_the_anchor(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unmeetable_content_verify_baseline_is_refused_before_the_anchor_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    an_unmeetable_content_verify_baseline_is_refused_before_the_anchor(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn run_validate_failure_holds_the_incremental_cursor_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    run_validate_failure_holds_the_incremental_cursor(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn run_validate_failure_holds_the_incremental_cursor_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    run_validate_failure_holds_the_incremental_cursor(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn run_validate_failure_holds_the_incremental_cursor_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    run_validate_failure_holds_the_incremental_cursor(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn run_validate_failure_holds_the_incremental_cursor_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    run_validate_failure_holds_the_incremental_cursor(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn run_validate_failure_holds_the_incremental_cursor_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    run_validate_failure_holds_the_incremental_cursor(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn run_validate_failure_holds_the_keyset_cursor_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    run_validate_failure_holds_the_keyset_cursor(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn run_validate_failure_holds_the_keyset_cursor_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    run_validate_failure_holds_the_keyset_cursor(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn run_validate_failure_holds_the_keyset_cursor_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    run_validate_failure_holds_the_keyset_cursor(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn run_validate_failure_holds_the_keyset_cursor_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    run_validate_failure_holds_the_keyset_cursor(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn run_validate_failure_holds_the_parallel_keyset_cursor_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    run_validate_failure_holds_the_parallel_keyset_cursor(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn run_validate_failure_holds_the_parallel_keyset_cursor_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    run_validate_failure_holds_the_parallel_keyset_cursor(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn run_validate_failure_holds_the_parallel_keyset_cursor_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    run_validate_failure_holds_the_parallel_keyset_cursor(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn run_validate_failure_holds_the_parallel_keyset_cursor_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    run_validate_failure_holds_the_parallel_keyset_cursor(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_past_its_cursor_is_not_told_to_clear_its_prefix_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_run_past_its_cursor_is_not_told_to_clear_its_prefix(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_past_its_cursor_is_not_told_to_clear_its_prefix_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_run_past_its_cursor_is_not_told_to_clear_its_prefix(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_past_its_cursor_is_not_told_to_clear_its_prefix_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_run_past_its_cursor_is_not_told_to_clear_its_prefix(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_past_its_cursor_is_not_told_to_clear_its_prefix_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_run_past_its_cursor_is_not_told_to_clear_its_prefix(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_past_its_cursor_is_not_told_to_clear_its_prefix_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_run_past_its_cursor_is_not_told_to_clear_its_prefix(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_past_its_cursor_warns_of_late_rows_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_run_past_its_cursor_warns_of_late_rows(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_past_its_cursor_warns_of_late_rows_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_run_past_its_cursor_warns_of_late_rows(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_past_its_cursor_warns_of_late_rows_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_run_past_its_cursor_warns_of_late_rows(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_past_its_cursor_warns_of_late_rows_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_run_past_its_cursor_warns_of_late_rows(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_past_its_cursor_warns_of_late_rows_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_run_past_its_cursor_warns_of_late_rows(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_over_a_read_only_state_is_refused_and_runs_once_it_is_writable_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_run_over_a_read_only_state_is_refused_and_runs_once_it_is_writable(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_over_a_read_only_state_is_refused_and_runs_once_it_is_writable_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_run_over_a_read_only_state_is_refused_and_runs_once_it_is_writable(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_over_a_read_only_state_is_refused_and_runs_once_it_is_writable_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_run_over_a_read_only_state_is_refused_and_runs_once_it_is_writable(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_over_a_read_only_state_is_refused_and_runs_once_it_is_writable_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_run_over_a_read_only_state_is_refused_and_runs_once_it_is_writable(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_over_a_read_only_state_is_refused_and_runs_once_it_is_writable_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_run_over_a_read_only_state_is_refused_and_runs_once_it_is_writable(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_run_over_a_state_that_refuses_its_ledger_row_is_refused_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_cdc_run_over_a_state_that_refuses_its_ledger_row_is_refused(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_run_over_a_state_that_refuses_its_ledger_row_is_refused_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_cdc_run_over_a_state_that_refuses_its_ledger_row_is_refused(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_run_over_a_state_that_refuses_its_ledger_row_is_refused_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_cdc_run_over_a_state_that_refuses_its_ledger_row_is_refused(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_run_over_a_state_that_refuses_its_ledger_row_is_refused_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_cdc_run_over_a_state_that_refuses_its_ledger_row_is_refused(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_run_over_a_state_that_refuses_its_ledger_row_is_refused_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_cdc_run_over_a_state_that_refuses_its_ledger_row_is_refused(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_whose_cursor_write_fails_delivers_and_does_not_exit_0_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_run_whose_cursor_write_fails_delivers_and_does_not_exit_0(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_whose_cursor_write_fails_delivers_and_does_not_exit_0_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_run_whose_cursor_write_fails_delivers_and_does_not_exit_0(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_whose_cursor_write_fails_delivers_and_does_not_exit_0_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_run_whose_cursor_write_fails_delivers_and_does_not_exit_0(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_whose_cursor_write_fails_delivers_and_does_not_exit_0_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_run_whose_cursor_write_fails_delivers_and_does_not_exit_0(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_recorded_as_a_success_is_not_continued_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_run_recorded_as_a_success_is_not_continued(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_recorded_as_a_success_is_not_continued_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_run_recorded_as_a_success_is_not_continued(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_recorded_as_a_success_is_not_continued_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_run_recorded_as_a_success_is_not_continued(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_recorded_as_a_success_is_not_continued_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_run_recorded_as_a_success_is_not_continued(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_recorded_as_a_success_is_not_continued_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_run_recorded_as_a_success_is_not_continued(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cursor_column_in_another_case_is_refused_by_code_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_cursor_column_in_another_case_is_refused_by_code(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cursor_column_in_another_case_is_refused_by_code_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_cursor_column_in_another_case_is_refused_by_code(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cursor_column_in_another_case_is_refused_by_code_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_cursor_column_in_another_case_is_refused_by_code(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cursor_column_in_another_case_is_refused_by_code_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_cursor_column_in_another_case_is_refused_by_code(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_second_concurrent_full_run_does_not_double_the_prefix_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_second_concurrent_full_run_does_not_double_the_prefix(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_second_concurrent_full_run_does_not_double_the_prefix_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_second_concurrent_full_run_does_not_double_the_prefix(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_second_concurrent_full_run_does_not_double_the_prefix_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_second_concurrent_full_run_does_not_double_the_prefix(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_second_concurrent_full_run_does_not_double_the_prefix_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_second_concurrent_full_run_does_not_double_the_prefix(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_second_concurrent_full_run_does_not_double_the_prefix_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_second_concurrent_full_run_does_not_double_the_prefix(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_that_never_connected_keeps_the_export_complete_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_run_that_never_connected_keeps_the_export_complete(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_that_never_connected_keeps_the_export_complete_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_run_that_never_connected_keeps_the_export_complete(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_that_never_connected_keeps_the_export_complete_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_run_that_never_connected_keeps_the_export_complete(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_that_never_connected_keeps_the_export_complete_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_run_that_never_connected_keeps_the_export_complete(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_that_never_connected_keeps_the_export_complete_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_run_that_never_connected_keeps_the_export_complete(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_that_failed_after_a_part_withdraws_the_marker_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_run_that_failed_after_a_part_withdraws_the_marker(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_that_failed_after_a_part_withdraws_the_marker_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_run_that_failed_after_a_part_withdraws_the_marker(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_that_failed_after_a_part_withdraws_the_marker_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_run_that_failed_after_a_part_withdraws_the_marker(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_that_failed_after_a_part_withdraws_the_marker_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_run_that_failed_after_a_part_withdraws_the_marker(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_that_failed_after_a_part_withdraws_the_marker_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_run_that_failed_after_a_part_withdraws_the_marker(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_that_lost_its_source_after_a_file_keeps_the_cause_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_run_that_lost_its_source_after_a_file_keeps_the_cause(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_that_lost_its_source_after_a_file_keeps_the_cause_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_run_that_lost_its_source_after_a_file_keeps_the_cause(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_that_lost_its_source_after_a_file_keeps_the_cause_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_run_that_lost_its_source_after_a_file_keeps_the_cause(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_that_lost_its_source_after_a_file_keeps_the_cause_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_run_that_lost_its_source_after_a_file_keeps_the_cause(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_that_lost_its_source_after_a_file_keeps_the_cause_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_run_that_lost_its_source_after_a_file_keeps_the_cause(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_parts_of_a_failed_run_go_with_the_next_run_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    the_parts_of_a_failed_run_go_with_the_next_run(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_parts_of_a_failed_run_go_with_the_next_run_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    the_parts_of_a_failed_run_go_with_the_next_run(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_parts_of_a_failed_run_go_with_the_next_run_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    the_parts_of_a_failed_run_go_with_the_next_run(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn the_parts_of_a_failed_run_go_with_the_next_run_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    the_parts_of_a_failed_run_go_with_the_next_run(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_parts_of_a_failed_run_go_with_the_next_run_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    the_parts_of_a_failed_run_go_with_the_next_run(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_temp_files_of_a_killed_run_go_with_the_next_run_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    the_temp_files_of_a_killed_run_go_with_the_next_run(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_temp_files_of_a_killed_run_go_with_the_next_run_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    the_temp_files_of_a_killed_run_go_with_the_next_run(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_temp_files_of_a_killed_run_go_with_the_next_run_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    the_temp_files_of_a_killed_run_go_with_the_next_run(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn the_temp_files_of_a_killed_run_go_with_the_next_run_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    the_temp_files_of_a_killed_run_go_with_the_next_run(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_temp_files_of_a_killed_run_go_with_the_next_run_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    the_temp_files_of_a_killed_run_go_with_the_next_run(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_that_never_connected_leaves_the_unfinished_run_as_it_was_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_resume_that_never_connected_leaves_the_unfinished_run_as_it_was(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_that_never_connected_leaves_the_unfinished_run_as_it_was_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_resume_that_never_connected_leaves_the_unfinished_run_as_it_was(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_that_never_connected_leaves_the_unfinished_run_as_it_was_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_resume_that_never_connected_leaves_the_unfinished_run_as_it_was(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_that_never_connected_leaves_the_unfinished_run_as_it_was_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_resume_that_never_connected_leaves_the_unfinished_run_as_it_was(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_forced_resume_over_a_complete_prefix_lands_beside_it_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_forced_resume_over_a_complete_prefix_lands_beside_it(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_forced_resume_over_a_complete_prefix_lands_beside_it_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_forced_resume_over_a_complete_prefix_lands_beside_it(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_forced_resume_over_a_complete_prefix_lands_beside_it_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_forced_resume_over_a_complete_prefix_lands_beside_it(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_forced_resume_over_a_complete_prefix_lands_beside_it_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_forced_resume_over_a_complete_prefix_lands_beside_it(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_forced_resume_over_a_complete_prefix_lands_beside_it_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_forced_resume_over_a_complete_prefix_lands_beside_it(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_forced_resume_keeps_the_marker_until_it_writes_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_forced_resume_keeps_the_marker_until_it_writes(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_forced_resume_keeps_the_marker_until_it_writes_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_forced_resume_keeps_the_marker_until_it_writes(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_forced_resume_keeps_the_marker_until_it_writes_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_forced_resume_keeps_the_marker_until_it_writes(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_forced_resume_keeps_the_marker_until_it_writes_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_forced_resume_keeps_the_marker_until_it_writes(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_forced_resume_keeps_the_marker_until_it_writes_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_forced_resume_keeps_the_marker_until_it_writes(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_wave_retry_reruns_the_export_whose_last_run_never_connected_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_wave_retry_reruns_the_export_whose_last_run_never_connected(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_wave_retry_reruns_the_export_whose_last_run_never_connected_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_wave_retry_reruns_the_export_whose_last_run_never_connected(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_wave_retry_reruns_the_export_whose_last_run_never_connected_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_wave_retry_reruns_the_export_whose_last_run_never_connected(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_wave_retry_reruns_the_export_whose_last_run_never_connected_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_wave_retry_reruns_the_export_whose_last_run_never_connected(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_wave_retry_reruns_the_export_whose_last_run_never_connected_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_wave_retry_reruns_the_export_whose_last_run_never_connected(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_after_a_run_on_another_host_failed_is_refused_as_complete_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_resume_after_a_run_on_another_host_failed_is_refused_as_complete(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_after_a_run_on_another_host_failed_is_refused_as_complete_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_resume_after_a_run_on_another_host_failed_is_refused_as_complete(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_after_a_run_on_another_host_failed_is_refused_as_complete_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_resume_after_a_run_on_another_host_failed_is_refused_as_complete(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_after_a_run_on_another_host_failed_is_refused_as_complete_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_resume_after_a_run_on_another_host_failed_is_refused_as_complete(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_after_a_run_on_another_host_failed_is_refused_as_complete_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_resume_after_a_run_on_another_host_failed_is_refused_as_complete(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_calls_a_delivery_lost_only_for_its_own_source_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    validate_calls_a_delivery_lost_only_for_its_own_source(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_calls_a_delivery_lost_only_for_its_own_source_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    validate_calls_a_delivery_lost_only_for_its_own_source(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_calls_a_delivery_lost_only_for_its_own_source_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    validate_calls_a_delivery_lost_only_for_its_own_source(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_calls_a_delivery_lost_only_for_its_own_source_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    validate_calls_a_delivery_lost_only_for_its_own_source(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_calls_a_delivery_lost_only_for_its_own_source_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    validate_calls_a_delivery_lost_only_for_its_own_source(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_force_runs_over_a_complete_prefix_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    resume_force_runs_over_a_complete_prefix(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_force_runs_over_a_complete_prefix_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    resume_force_runs_over_a_complete_prefix(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_force_runs_over_a_complete_prefix_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    resume_force_runs_over_a_complete_prefix(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_force_runs_over_a_complete_prefix_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    resume_force_runs_over_a_complete_prefix(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_force_runs_over_a_complete_prefix_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    resume_force_runs_over_a_complete_prefix(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_second_run_beside_a_live_checkpointed_run_is_refused_by_code_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_second_run_beside_a_live_checkpointed_run_is_refused_by_code(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_second_run_beside_a_live_checkpointed_run_is_refused_by_code_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_second_run_beside_a_live_checkpointed_run_is_refused_by_code(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_second_run_beside_a_live_checkpointed_run_is_refused_by_code_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_second_run_beside_a_live_checkpointed_run_is_refused_by_code(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_second_run_beside_a_live_checkpointed_run_is_refused_by_code_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_second_run_beside_a_live_checkpointed_run_is_refused_by_code(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_second_run_beside_a_live_checkpointed_run_is_refused_by_code_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_second_run_beside_a_live_checkpointed_run_is_refused_by_code(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_second_cdc_run_beside_a_live_one_is_refused_by_code_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_second_cdc_run_beside_a_live_one_is_refused_by_code(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_second_cdc_run_beside_a_live_one_is_refused_by_code_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_second_cdc_run_beside_a_live_one_is_refused_by_code(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_second_cdc_run_beside_a_live_one_is_refused_by_code_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_second_cdc_run_beside_a_live_one_is_refused_by_code(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_second_cdc_run_beside_a_live_one_is_refused_by_code_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_second_cdc_run_beside_a_live_one_is_refused_by_code(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_second_cdc_run_beside_a_live_one_is_refused_by_code_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_second_cdc_run_beside_a_live_one_is_refused_by_code(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn plan_refuses_a_table_that_does_not_exist_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    plan_refuses_a_table_that_does_not_exist(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn plan_refuses_a_table_that_does_not_exist_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    plan_refuses_a_table_that_does_not_exist(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn plan_refuses_a_table_that_does_not_exist_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    plan_refuses_a_table_that_does_not_exist(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn plan_refuses_a_table_that_does_not_exist_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    plan_refuses_a_table_that_does_not_exist(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn plan_refuses_a_table_that_does_not_exist_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    plan_refuses_a_table_that_does_not_exist(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn plan_refuses_a_password_the_source_rejects_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    plan_refuses_a_password_the_source_rejects(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn plan_refuses_a_password_the_source_rejects_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    plan_refuses_a_password_the_source_rejects(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn plan_refuses_a_password_the_source_rejects_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    plan_refuses_a_password_the_source_rejects(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn plan_refuses_a_password_the_source_rejects_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    plan_refuses_a_password_the_source_rejects(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn plan_refuses_a_password_the_source_rejects_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    plan_refuses_a_password_the_source_rejects(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_dropped_source_table_is_refused_by_code_and_its_sibling_delivers_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_dropped_source_table_is_refused_by_code_and_its_sibling_delivers(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_dropped_source_table_is_refused_by_code_and_its_sibling_delivers_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_dropped_source_table_is_refused_by_code_and_its_sibling_delivers(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_dropped_source_table_is_refused_by_code_and_its_sibling_delivers_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_dropped_source_table_is_refused_by_code_and_its_sibling_delivers(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_dropped_source_table_is_refused_by_code_and_its_sibling_delivers_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_dropped_source_table_is_refused_by_code_and_its_sibling_delivers(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_dropped_source_table_is_refused_by_code_and_its_sibling_delivers_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_dropped_source_table_is_refused_by_code_and_its_sibling_delivers(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unusable_state_url_is_refused_and_each_remedy_runs_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_unusable_state_url_is_refused_and_each_remedy_runs(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unusable_state_url_is_refused_and_each_remedy_runs_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_unusable_state_url_is_refused_and_each_remedy_runs(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unusable_state_url_is_refused_and_each_remedy_runs_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_unusable_state_url_is_refused_and_each_remedy_runs(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unusable_state_url_is_refused_and_each_remedy_runs_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_unusable_state_url_is_refused_and_each_remedy_runs(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unusable_state_url_is_refused_and_each_remedy_runs_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    an_unusable_state_url_is_refused_and_each_remedy_runs(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_corrupt_cdc_checkpoint_is_refused_by_code_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_corrupt_cdc_checkpoint_is_refused_by_code(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_corrupt_cdc_checkpoint_is_refused_by_code_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_corrupt_cdc_checkpoint_is_refused_by_code(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_corrupt_cdc_checkpoint_is_refused_by_code_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_corrupt_cdc_checkpoint_is_refused_by_code(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_corrupt_cdc_checkpoint_is_refused_by_code_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_corrupt_cdc_checkpoint_is_refused_by_code(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_corrupt_cdc_checkpoint_is_refused_by_code_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_corrupt_cdc_checkpoint_is_refused_by_code(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn rivet_cdc_is_refused_the_checkpoint_an_export_owns_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    rivet_cdc_is_refused_the_checkpoint_an_export_owns(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn rivet_cdc_is_refused_the_checkpoint_an_export_owns_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    rivet_cdc_is_refused_the_checkpoint_an_export_owns(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn rivet_cdc_is_refused_the_checkpoint_an_export_owns_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    rivet_cdc_is_refused_the_checkpoint_an_export_owns(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn rivet_cdc_is_refused_the_checkpoint_an_export_owns_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    rivet_cdc_is_refused_the_checkpoint_an_export_owns(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn rivet_cdc_is_refused_the_checkpoint_an_export_owns_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    rivet_cdc_is_refused_the_checkpoint_an_export_owns(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_truncate_is_refused_by_code_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_cdc_truncate_is_refused_by_code(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_truncate_is_refused_by_code_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_cdc_truncate_is_refused_by_code(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_truncate_is_refused_by_code_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_cdc_truncate_is_refused_by_code(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_truncate_is_refused_by_code_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_cdc_truncate_is_refused_by_code(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_truncate_is_refused_by_code_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_cdc_truncate_is_refused_by_code(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_replaced_cdc_table_is_refused_by_code_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_replaced_cdc_table_is_refused_by_code(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_replaced_cdc_table_is_refused_by_code_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_replaced_cdc_table_is_refused_by_code(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_replaced_cdc_table_is_refused_by_code_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_replaced_cdc_table_is_refused_by_code(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_replaced_cdc_table_is_refused_by_code_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_replaced_cdc_table_is_refused_by_code(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_replaced_cdc_table_is_refused_by_code_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_replaced_cdc_table_is_refused_by_code(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_column_replaced_after_the_write_never_takes_its_value_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_cdc_column_replaced_after_the_write_never_takes_its_value(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_column_replaced_after_the_write_never_takes_its_value_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_cdc_column_replaced_after_the_write_never_takes_its_value(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_column_replaced_after_the_write_never_takes_its_value_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_cdc_column_replaced_after_the_write_never_takes_its_value(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_column_replaced_after_the_write_never_takes_its_value_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_cdc_column_replaced_after_the_write_never_takes_its_value(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_column_replaced_after_the_write_never_takes_its_value_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_cdc_column_replaced_after_the_write_never_takes_its_value(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn retained_changes_removed_before_the_first_changes_run_are_refused_by_code_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    retained_changes_removed_before_the_first_changes_run_are_refused_by_code(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose --profile replica"]
fn retained_changes_removed_before_the_first_changes_run_are_refused_by_code_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    retained_changes_removed_before_the_first_changes_run_are_refused_by_code(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn retained_changes_removed_before_the_first_changes_run_are_refused_by_code_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    retained_changes_removed_before_the_first_changes_run_are_refused_by_code(SourceType::Mssql)
}

#[test]
#[ignore = "live+gate-only: docker (a throwaway mongo replica set, `mongosh` in the image)"]
fn retained_changes_removed_before_the_first_changes_run_are_refused_by_code_mongo() {
    let _driven = Driven::gate_only(SourceType::Mongo);
    retained_changes_removed_before_the_first_changes_run_are_refused_by_code(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn retained_changes_removed_after_a_changes_run_are_refused_by_code_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    retained_changes_removed_after_a_changes_run_are_refused_by_code(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose --profile replica"]
fn retained_changes_removed_after_a_changes_run_are_refused_by_code_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    retained_changes_removed_after_a_changes_run_are_refused_by_code(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn retained_changes_removed_after_a_changes_run_are_refused_by_code_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    retained_changes_removed_after_a_changes_run_are_refused_by_code(SourceType::Mssql)
}

#[test]
#[ignore = "live+gate-only: docker (a throwaway mongo replica set, `mongosh` in the image)"]
fn retained_changes_removed_after_a_changes_run_are_refused_by_code_mongo() {
    let _driven = Driven::gate_only(SourceType::Mongo);
    retained_changes_removed_after_a_changes_run_are_refused_by_code(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_refused_cdc_run_leaves_no_checkpoint_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_refused_cdc_run_leaves_no_checkpoint(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_refused_cdc_run_leaves_no_checkpoint_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_refused_cdc_run_leaves_no_checkpoint(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_refused_cdc_run_leaves_no_checkpoint_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_refused_cdc_run_leaves_no_checkpoint(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_refused_cdc_run_leaves_no_checkpoint_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_refused_cdc_run_leaves_no_checkpoint(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_refused_cdc_run_leaves_no_checkpoint_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_refused_cdc_run_leaves_no_checkpoint(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_first_cdc_run_refused_after_its_anchor_releases_it_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_first_cdc_run_refused_after_its_anchor_releases_it(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_first_cdc_run_refused_after_its_anchor_releases_it_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_first_cdc_run_refused_after_its_anchor_releases_it(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_first_cdc_run_refused_after_its_anchor_releases_it_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_first_cdc_run_refused_after_its_anchor_releases_it(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_first_cdc_run_refused_after_its_anchor_releases_it_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_first_cdc_run_refused_after_its_anchor_releases_it(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn doctor_is_not_green_where_the_cdc_run_refuses_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    doctor_is_not_green_where_the_cdc_run_refuses(SourceType::Postgres)
}

#[test]
#[ignore = "live+gate-only: docker compose --profile replica, with replication wired to mysql-replica-nolog :3310 (the stand does it; CI's E2E job does not)"]
fn doctor_is_not_green_where_the_cdc_run_refuses_mysql() {
    let _driven = Driven::gate_only(SourceType::Mysql);
    doctor_is_not_green_where_the_cdc_run_refuses(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn doctor_is_not_green_where_the_cdc_run_refuses_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    doctor_is_not_green_where_the_cdc_run_refuses(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn doctor_is_not_green_where_the_cdc_run_refuses_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    doctor_is_not_green_where_the_cdc_run_refuses(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn doctor_is_not_green_where_the_cdc_run_refuses_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    doctor_is_not_green_where_the_cdc_run_refuses(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_to_stdout_emits_each_change_once_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    cdc_to_stdout_emits_each_change_once(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_to_stdout_emits_each_change_once_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    cdc_to_stdout_emits_each_change_once(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_to_stdout_emits_each_change_once_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    cdc_to_stdout_emits_each_change_once(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_to_stdout_emits_each_change_once_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    cdc_to_stdout_emits_each_change_once(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_to_stdout_emits_each_change_once_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    cdc_to_stdout_emits_each_change_once(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_to_stdout_refuses_a_partial_image_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    cdc_to_stdout_refuses_a_partial_image(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_to_stdout_refuses_a_partial_image_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    cdc_to_stdout_refuses_a_partial_image(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_to_stdout_refuses_a_partial_image_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    cdc_to_stdout_refuses_a_partial_image(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_to_stdout_refuses_a_partial_image_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    cdc_to_stdout_refuses_a_partial_image(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_to_stdout_refuses_a_partial_image_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    cdc_to_stdout_refuses_a_partial_image(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn check_names_the_strategy_run_uses_for_chunked_with_no_column_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    check_names_the_strategy_run_uses_for_chunked_with_no_column(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn check_names_the_strategy_run_uses_for_chunked_with_no_column_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    check_names_the_strategy_run_uses_for_chunked_with_no_column(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn check_names_the_strategy_run_uses_for_chunked_with_no_column_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    check_names_the_strategy_run_uses_for_chunked_with_no_column(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn check_names_the_strategy_run_uses_for_chunked_with_no_column_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    check_names_the_strategy_run_uses_for_chunked_with_no_column(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_rule_on_a_missing_column_is_refused_by_every_command_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_rule_on_a_missing_column_is_refused_by_every_command(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_rule_on_a_missing_column_is_refused_by_every_command_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_rule_on_a_missing_column_is_refused_by_every_command(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_rule_on_a_missing_column_is_refused_by_every_command_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_rule_on_a_missing_column_is_refused_by_every_command(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_rule_on_a_missing_column_is_refused_by_every_command_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_rule_on_a_missing_column_is_refused_by_every_command(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_rule_on_a_missing_column_is_refused_by_every_command_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_rule_on_a_missing_column_is_refused_by_every_command(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn rules_over_an_empty_table_pass_every_command_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    rules_over_an_empty_table_pass_every_command(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn rules_over_an_empty_table_pass_every_command_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    rules_over_an_empty_table_pass_every_command(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn rules_over_an_empty_table_pass_every_command_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    rules_over_an_empty_table_pass_every_command(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn rules_over_an_empty_table_pass_every_command_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    rules_over_an_empty_table_pass_every_command(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn rules_over_an_empty_table_pass_every_command_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    rules_over_an_empty_table_pass_every_command(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_read_the_table_cannot_carry_is_refused_by_every_command_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_read_the_table_cannot_carry_is_refused_by_every_command(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_read_the_table_cannot_carry_is_refused_by_every_command_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_read_the_table_cannot_carry_is_refused_by_every_command(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_read_the_table_cannot_carry_is_refused_by_every_command_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_read_the_table_cannot_carry_is_refused_by_every_command(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_read_the_table_cannot_carry_is_refused_by_every_command_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_read_the_table_cannot_carry_is_refused_by_every_command(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_read_the_table_cannot_carry_is_refused_by_every_command_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_incremental_read_the_table_cannot_carry_is_refused_by_every_command(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_read_the_table_cannot_carry_is_refused_by_every_command_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_incremental_read_the_table_cannot_carry_is_refused_by_every_command(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_read_the_table_cannot_carry_is_refused_by_every_command_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_incremental_read_the_table_cannot_carry_is_refused_by_every_command(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_read_the_table_cannot_carry_is_refused_by_every_command_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_incremental_read_the_table_cannot_carry_is_refused_by_every_command(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_keyed_by_a_missing_column_is_refused_by_every_command_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_stream_keyed_by_a_missing_column_is_refused_by_every_command(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_keyed_by_a_missing_column_is_refused_by_every_command_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_stream_keyed_by_a_missing_column_is_refused_by_every_command(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_keyed_by_a_missing_column_is_refused_by_every_command_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_stream_keyed_by_a_missing_column_is_refused_by_every_command(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_keyed_by_a_missing_column_is_refused_by_every_command_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_stream_keyed_by_a_missing_column_is_refused_by_every_command(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_keyed_by_a_missing_column_is_refused_by_every_command_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_stream_keyed_by_a_missing_column_is_refused_by_every_command(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_table_changed_since_the_last_run_is_refused_by_every_command_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_table_changed_since_the_last_run_is_refused_by_every_command(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_table_changed_since_the_last_run_is_refused_by_every_command_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_table_changed_since_the_last_run_is_refused_by_every_command(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_table_changed_since_the_last_run_is_refused_by_every_command_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_table_changed_since_the_last_run_is_refused_by_every_command(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_table_changed_since_the_last_run_is_refused_by_every_command_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_table_changed_since_the_last_run_is_refused_by_every_command(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_table_changed_since_the_last_run_is_refused_by_every_command_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_table_changed_since_the_last_run_is_refused_by_every_command(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_changed_since_the_last_run_is_refused_by_every_command_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_stream_changed_since_the_last_run_is_refused_by_every_command(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_changed_since_the_last_run_is_refused_by_every_command_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_stream_changed_since_the_last_run_is_refused_by_every_command(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_changed_since_the_last_run_is_refused_by_every_command_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_stream_changed_since_the_last_run_is_refused_by_every_command(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_changed_since_the_last_run_is_refused_by_every_command_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_stream_changed_since_the_last_run_is_refused_by_every_command(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_changed_since_the_last_run_is_refused_by_every_command_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_stream_changed_since_the_last_run_is_refused_by_every_command(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_source_dropped_since_the_last_run_is_refused_by_every_command_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_source_dropped_since_the_last_run_is_refused_by_every_command(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_source_dropped_since_the_last_run_is_refused_by_every_command_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_source_dropped_since_the_last_run_is_refused_by_every_command(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_source_dropped_since_the_last_run_is_refused_by_every_command_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_source_dropped_since_the_last_run_is_refused_by_every_command(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_source_dropped_since_the_last_run_is_refused_by_every_command_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_source_dropped_since_the_last_run_is_refused_by_every_command(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_source_dropped_since_the_last_run_is_refused_by_every_command_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_source_dropped_since_the_last_run_is_refused_by_every_command(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_override_key_in_another_case_is_refused_by_every_command_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_override_key_in_another_case_is_refused_by_every_command(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_override_key_in_another_case_is_refused_by_every_command_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_override_key_in_another_case_is_refused_by_every_command(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_override_key_in_another_case_is_refused_by_every_command_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_override_key_in_another_case_is_refused_by_every_command(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_override_key_in_another_case_is_refused_by_every_command_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_override_key_in_another_case_is_refused_by_every_command(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_override_key_in_another_case_is_refused_by_every_command_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    an_override_key_in_another_case_is_refused_by_every_command(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_with_no_place_to_store_is_refused_by_every_command_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_stream_with_no_place_to_store_is_refused_by_every_command(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_with_no_place_to_store_is_refused_by_every_command_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_stream_with_no_place_to_store_is_refused_by_every_command(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_with_no_place_to_store_is_refused_by_every_command_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_stream_with_no_place_to_store_is_refused_by_every_command(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_with_no_place_to_store_is_refused_by_every_command_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_stream_with_no_place_to_store_is_refused_by_every_command(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_with_no_place_to_store_is_refused_by_every_command_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_stream_with_no_place_to_store_is_refused_by_every_command(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_partition_token_without_partition_by_is_refused_by_every_command_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_partition_token_without_partition_by_is_refused_by_every_command(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_partition_token_without_partition_by_is_refused_by_every_command_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_partition_token_without_partition_by_is_refused_by_every_command(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_partition_token_without_partition_by_is_refused_by_every_command_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_partition_token_without_partition_by_is_refused_by_every_command(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_partition_token_without_partition_by_is_refused_by_every_command_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_partition_token_without_partition_by_is_refused_by_every_command(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_partition_token_without_partition_by_is_refused_by_every_command_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_partition_token_without_partition_by_is_refused_by_every_command(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_its_login_may_not_read_is_refused_by_every_command_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_stream_its_login_may_not_read_is_refused_by_every_command(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_its_login_may_not_read_is_refused_by_every_command_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_stream_its_login_may_not_read_is_refused_by_every_command(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_its_login_may_not_read_is_refused_by_every_command_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_stream_its_login_may_not_read_is_refused_by_every_command(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_its_login_may_not_read_is_refused_by_every_command_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_stream_its_login_may_not_read_is_refused_by_every_command(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_its_login_may_not_read_is_refused_by_every_command_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_stream_its_login_may_not_read_is_refused_by_every_command(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_with_a_reserved_or_missing_column_is_refused_by_every_command_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_stream_with_a_reserved_or_missing_column_is_refused_by_every_command(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_with_a_reserved_or_missing_column_is_refused_by_every_command_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_stream_with_a_reserved_or_missing_column_is_refused_by_every_command(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_with_a_reserved_or_missing_column_is_refused_by_every_command_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_stream_with_a_reserved_or_missing_column_is_refused_by_every_command(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_with_a_reserved_or_missing_column_is_refused_by_every_command_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_stream_with_a_reserved_or_missing_column_is_refused_by_every_command(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_with_a_reserved_or_missing_column_is_refused_by_every_command_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_stream_with_a_reserved_or_missing_column_is_refused_by_every_command(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_over_an_underscored_column_is_delivered_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_stream_over_an_underscored_column_is_delivered(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_over_an_underscored_column_is_delivered_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_stream_over_an_underscored_column_is_delivered(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_over_an_underscored_column_is_delivered_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_stream_over_an_underscored_column_is_delivered(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_over_an_underscored_column_is_delivered_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_stream_over_an_underscored_column_is_delivered(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_decimal_chunk_column_is_refused_whatever_the_row_estimate_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_decimal_chunk_column_is_refused_whatever_the_row_estimate(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_decimal_chunk_column_is_refused_whatever_the_row_estimate_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_decimal_chunk_column_is_refused_whatever_the_row_estimate(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_decimal_chunk_column_is_refused_whatever_the_row_estimate_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_decimal_chunk_column_is_refused_whatever_the_row_estimate(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_decimal_chunk_column_is_refused_whatever_the_row_estimate_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_decimal_chunk_column_is_refused_whatever_the_row_estimate(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyless_table_is_refused_whatever_the_row_estimate_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_keyless_table_is_refused_whatever_the_row_estimate(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyless_table_is_refused_whatever_the_row_estimate_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_keyless_table_is_refused_whatever_the_row_estimate(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyless_table_is_refused_whatever_the_row_estimate_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_keyless_table_is_refused_whatever_the_row_estimate(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyless_table_is_refused_whatever_the_row_estimate_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_keyless_table_is_refused_whatever_the_row_estimate(SourceType::Oracle)
}

// @generated end
