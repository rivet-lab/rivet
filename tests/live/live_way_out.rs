//! What a stop tells the operator to do, done to the letter and followed to the whole delivery (docs/operator-contract-matrix.yaml, the `way_out_*` rows).

use crate::common::need::*;
use crate::common::*;
use crate::live_cdc_axis::{delivered, stream};
use crate::live_clickhouse_load::whose_load_fails_after_a_write;
use crate::live_sabotage::{mongo_rig, seeded, stopped_mid_run};
use rivet::config::SourceType;

/// Rows an incremental export delivered before the harm, and the rows its source gains after it.
const FIRST: i64 = 60;
const LATER: i64 = 10;
/// Rows of a table read in chunks over a line that breaks, and the filler that makes a chunk outweigh a login.
const WIDE: i64 = 4_000;
const FILLER: &str = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ-_0123456789abcdefghijklmnopqrstuvwxyz";

/// What a delivered export lost.
#[derive(Clone, Copy, Debug)]
enum Lost {
    Part,
    PartTail,
    Manifest,
    Everything,
}

impl Lost {
    const ALL: [Lost; 4] = [Lost::Part, Lost::PartTail, Lost::Manifest, Lost::Everything];

    /// The finding `validate` names.
    fn finding(self) -> &'static str {
        match self {
            Lost::Part => "RIVET_VERIFY_PART_MISSING",
            Lost::PartTail => "RIVET_VERIFY_PART_SIZE_MISMATCH",
            Lost::Manifest => "RIVET_VERIFY_MANIFEST_MISSING",
            Lost::Everything => "RIVET_VERIFY_DELIVERY_ABSENT",
        }
    }

    /// Take it from the local destination of `rig`.
    fn take(self, rig: &Rig) {
        let out = rig.out_dir();
        match self {
            Lost::Part => Rig::damage(&rig.manifest_parts()[0], Damage::Removed),
            Lost::PartTail => Rig::damage(&rig.manifest_parts()[0], Damage::Truncated),
            Lost::Manifest => Rig::damage(&out.join("manifest.json"), Damage::Removed),
            Lost::Everything => {
                std::fs::remove_dir_all(&out).expect("remove the destination");
                std::fs::create_dir_all(&out).expect("recreate it empty");
            }
        }
    }
}

/// The stand's ClickHouse user whose inserts may touch a thousand partitions (dev/clickhouse/rivet_user.xml).
const WIDE_INSERT_USER: &str = "rivet_wide_insert";

/// The `validate` stop that found lost rows.
const LOST_ROWS: Refused<'_> = Refused::by_code("RIVET_VALIDATE_FAILED", 3);

/// `rig` with a new, empty local destination beside the old one.
fn at_a_new_prefix(rig: &mut Rig) {
    let fresh = rig.out_dir().with_extension("anew");
    rig.rebuilt(|r| r.dest_path(fresh));
}

/// The sorted integer keys `column` of the parts the success manifests of `rig` declare.
fn keys(rig: &Rig, column: &str) -> Vec<i64> {
    keys_in(&rig.out_dir(), column)
}

/// The sorted integer keys `column` of the parts the success manifests in `dir` declare.
fn keys_in(dir: &std::path::Path, column: &str) -> Vec<i64> {
    let mut ids: Vec<i64> = Warehouse::declared_pairs(dir, column, column, false)
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    ids.sort_unstable();
    ids
}

/// The name the key column lands under.
fn key_of(engine: SqlEngine) -> &'static str {
    match engine.folds_upper() {
        true => "ID",
        false => "id",
    }
}

/// The matrix row `way_out_validate_incremental` on the source `kind`.
fn validate_says_how_an_incremental_export_delivers_lost_rows_again(kind: SourceType) {
    needs_source::<()>(kind);
    let engine = sql(kind);
    for lost in Lost::ALL {
        eprintln!("{kind:?}: {lost:?}");
        let (table, _guard) = engine.range_table("wayinc");
        engine.insert(&table, 1..=FIRST, 180, Some(10));
        let mut rig = engine.staged(engine.rig(&table), "incremental", &["cursor_column: id"]);
        rig.run_ok();
        lost.take(&rig);
        engine.insert(&table, FIRST + 1..=FIRST + LATER, 170, Some(10));
        let said = rig.refuses_twice_then(
            &["validate"],
            &[],
            LOST_ROWS,
            vec![Remedy::new(
                "set a new `destination.prefix` (`path` for a local one; the lost run can stay selected under the old one), run `rivet state reset -c <config> --export <name>`, then `rivet run`",
                Then::DeliversTheSource,
                |rig| {
                    at_a_new_prefix(rig);
                    let reset = rig.cli(&["state", "reset", "--export", rig.export_name()]);
                    assert!(reset.status.success(), "state reset: {reset:?}");
                    rig.run_ok();
                },
            )],
        );
        assert!(said.contains(&format!("[{}]", lost.finding())), "{said}");
        assert_eq!(
            keys(&rig, key_of(engine)),
            (1..=FIRST + LATER).collect::<Vec<_>>(),
            "{lost:?}: every row of the source, once"
        );
    }
    a_lost_partition_is_delivered_again(engine);
}

/// An incremental `partition_by` export whose first partition is gone: done as `validate` prints, both partitions are delivered, every row once.
fn a_lost_partition_is_delivered_again(engine: SqlEngine) {
    let (table, _guard) = engine.range_table("waybucket");
    engine.insert(&table, 1..=FIRST, 3 * 24 * 60, Some(10));
    let root = tempfile::tempdir().expect("a destination");
    let (old, new) = (root.path().join("old"), root.path().join("new"));
    let bucket = match engine.folds_upper() {
        true => "partition_by: SERVER_TIME",
        false => "partition_by: server_time",
    };
    let keyed = ["cursor_column: id", bucket];
    let rig = engine.rig(&table).dest_path(old.join("{partition}"));
    let mut rig = engine.staged(rig, "incremental", &keyed);
    rig.run_ok();
    std::fs::remove_dir_all(&old).expect("remove the delivered partition");
    engine.insert(&table, FIRST + 1..=FIRST + LATER, 60, Some(10));
    let out = rig.cli(&["validate"]);
    assert_refused(&out, LOST_ROWS);
    let said = String::from_utf8_lossy(&out.stdout);
    assert!(
        said.contains("[RIVET_VERIFY_PARTITION_NOT_DELIVERED]")
            && said
                .contains("run `rivet state reset -c <config> --export <name>`, then `rivet run`"),
        "{said}"
    );
    rig.rebuilt(|r| r.dest_path(new.join("{partition}")));
    let reset = rig.cli(&["state", "reset", "--export", rig.export_name()]);
    assert!(reset.status.success(), "state reset: {reset:?}");
    rig.run_ok();
    let mut ids: Vec<i64> = std::fs::read_dir(&new)
        .expect("the partitions")
        .flat_map(|d| keys_in(&d.expect("a partition").path(), key_of(engine)))
        .collect();
    ids.sort_unstable();
    assert_eq!(ids, (1..=FIRST + LATER).collect::<Vec<_>>());
    assert!(rig.cli(&["validate"]).status.success());
}

/// The matrix row `way_out_validate_window` on the source `kind`: the window moved on past the rows a lost part held.
fn validate_says_how_a_window_delivers_lost_rows_again(kind: SourceType) {
    needs_source::<()>(kind);
    let engine = sql(kind);
    let (table, _guard) = engine.range_table("waywin");
    engine.insert(&table, 1..=FIRST, 3 * 24 * 60, Some(10));
    let (wide, passed) = ("days_window: 7", "days_window: 1");
    let window = ["time_column: server_time", wide];
    let mut rig = engine.staged(engine.rig(&table), "time_window", &window);
    rig.run_ok();
    Lost::Part.take(&rig);
    engine.insert(&table, FIRST + 1..=FIRST + LATER, 60, Some(10));
    rig.replace_export_line("days_window:", passed);
    rig.refuses_twice_then(
        &["validate"],
        &[],
        LOST_ROWS,
        vec![Remedy::new(
            "first set `days_window` wide enough to reach the lost rows",
            Then::DeliversTheSource,
            |rig| {
                rig.replace_export_line("days_window:", wide);
                rig.run_ok();
            },
        )],
    );
}

/// The matrix row `way_out_validate_cdc` on the source `kind`.
fn validate_says_how_a_stream_delivers_lost_rows_again(kind: SourceType) {
    needs_stream::<()>(kind);
    let mut scn = stream(kind, "waycdc", 2, &|rig| rig.cdc("initial: snapshot"));
    scn.rig.run_ok();
    scn.insert(3);
    scn.settle();
    scn.rig.run_ok();
    Lost::Part.take(&scn.rig);
    scn.insert(4);
    scn.settle();
    let said = scn.rig.refuses_twice_then(
        &["validate"],
        &[],
        LOST_ROWS,
        vec![Remedy::new(
            "take a new baseline: set a new `destination.prefix` (`path` for a local one) for this export",
            Then::DeliversTheSource,
            |rig| {
                at_a_new_prefix(rig);
                rig.run_ok();
            },
        )],
    );
    assert!(
        said.contains(&format!("[{}]", Lost::Part.finding())),
        "{said}"
    );
    let out = scn.rig.out_dir();
    let mut baseline = delivered(kind, &out.join("snapshot"));
    baseline.sort_unstable();
    assert_eq!(baseline, [1, 2, 3, 4], "the baseline holds every row, once");
    assert_eq!(
        delivered(kind, &out),
        [4],
        "the stream goes on with the one change after the last read"
    );
}

/// The matrix row `way_out_retry_would_duplicate` on the source `kind`: a line that breaks after parts were written, without and with a checkpoint.
fn a_break_after_written_parts_names_the_run_that_delivers(kind: SourceType) {
    needs_source::<()>(kind);
    let engine = sql(kind);
    let (table, _guard) = engine.create(
        "wayretry",
        &format!(
            "id {} PRIMARY KEY, v VARCHAR(200), at {}",
            engine.range_int(),
            engine.timestamp()
        ),
    );
    let at_column = if engine.folds_upper() { "AT" } else { "at" };
    let at = engine.timestamp_literal("2026-01-01 00:00:00.000000");
    engine.insert_rows(&table, "id, v, at", 1..=WIDE, |i| {
        format!("({i}, '{i}{FILLER}', {at})")
    });
    for (checkpoint, partitioned) in [(false, false), (true, false), (false, true)] {
        let (line, url) = respelled_source(engine.url());
        let kept = format!("chunk_checkpoint: {checkpoint}");
        let bucket = format!("partition_by: {at_column}");
        let mut chunks = vec![
            "chunk_column: id",
            "chunk_size: 400",
            kept.as_str(),
            "tuning: { max_retries: 1 }",
        ];
        if partitioned {
            chunks.push(&bucket);
        }
        let out = tempfile::tempdir().expect("a destination");
        let mut rig = engine.rig(&table).source_url(&url);
        if partitioned {
            rig = rig.dest_path(out.path().join("{partition}"));
        }
        let rig = stopped_mid_run(engine.staged(rig, "chunked", &chunks), &[]);
        line.cut_replies_after(usize::try_from(WIDE).expect("a count") * FILLER.len() / 2);
        let broken = rig.run();
        assert_refused(
            &broken,
            Refused::by_code("RIVET_RUN_RETRY_WOULD_DUPLICATE", 3),
        );
        let said = String::from_utf8_lossy(&broken.stderr).into_owned();
        let named = format!("rivet run -c <config> --export {}", rig.export_name());
        let (sentence, argv): (String, &[&str]) = match checkpoint {
            true => (format!("`{named} --resume`"), &["run", "--resume"]),
            false => (format!("`{named}` again"), &["run"]),
        };
        assert!(
            said.contains(&sentence),
            "`{sentence}` is not named:\n{said}"
        );
        line.heal();
        let after = rig.cli(argv);
        assert!(after.status.success(), "{sentence}: {after:?}");
        let delivered_to = match partitioned {
            true => out.path().join(format!("{at_column}=2026-01-01")),
            false => rig.out_dir(),
        };
        assert_eq!(
            keys_in(&delivered_to, key_of(engine)),
            (1..=WIDE).collect::<Vec<_>>(),
            "{sentence}: every row of the source, once"
        );
    }
}

/// The matrix row `way_out_spill_dir` on the source `kind`: a spill directory that cannot be made.
fn an_unusable_spill_directory_is_named_with_its_variable(kind: SourceType) {
    needs_stream::<()>(kind);
    let mut scn = stream(kind, "wayspill", 0, &|rig| rig);
    scn.rig.run_ok();
    scn.insert_together(&(1..=40).collect::<Vec<_>>());
    scn.settle();
    let held = tempfile::tempdir().expect("a directory for the blocker");
    let file = held.path().join("file");
    std::fs::write(&file, "x").expect("a file where a directory is wanted");
    let dir = file.join("spill");
    let dir = dir.to_str().expect("a UTF-8 path");
    let envs = [("RIVET_CDC_MAX_TX_ROWS", "4"), ("RIVET_CDC_SPILL_DIR", dir)];
    let said = scn.rig.refuses_twice_then(
        &["run"],
        &envs,
        Refused::by_code("RIVET_SOURCE_CDC_SPILL_UNWRITABLE", 1),
        vec![
            Remedy::new(
                "Point RIVET_CDC_SPILL_DIR at a directory this user may write",
                Then::DeliversTheSource,
                |_| (),
            )
            .rerun_env(&[
                envs[0],
                (
                    "RIVET_CDC_SPILL_DIR",
                    held.path().to_str().expect("a UTF-8 path"),
                ),
            ]),
        ],
    );
    assert!(said.contains(dir), "the directory is named: {said}");
    let mut ids = delivered(kind, &scn.rig.out_dir());
    ids.sort_unstable();
    assert_eq!(ids, (1..=40).collect::<Vec<_>>());
}

/// The matrix row `way_out_ca_file_missing` on the source `kind`: the file is named before any dial, and no retry helps.
fn a_ca_file_that_is_not_there_is_named_before_the_dial(kind: SourceType) {
    needs_source::<()>(kind);
    let (rig, guard): (Rig, Box<dyn std::any::Any>) = match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            let (table, guard) = seeded(engine, "wayca");
            (engine.rig(&table), guard)
        }
        LiveSource::Mongo => {
            let (rig, guard) = mongo_rig("wayca");
            (rig, Box::new(guard))
        }
    };
    let mut rig = rig;
    let own = rig.swap_tls_lines(vec!["tls: { mode: verify-full, ca_file: nope.pem }".into()]);
    let shown = rig.cli(&["state", "show"]);
    assert!(
        shown.status.success(),
        "a command that reads no source needs no CA: {shown:?}"
    );
    let code = match kind == SourceType::Oracle {
        true => "RIVET_CONFIG_SOURCE_OPTION_UNSUPPORTED",
        false => "RIVET_CONFIG_TLS_CA_INVALID",
    };
    let said = rig.refuses_twice_then(
        &["run"],
        &[],
        Refused::by_code(code, 1),
        vec![Remedy::new("tls.ca_file", Then::DeliversTheSource, |rig| {
            rig.swap_tls_lines(own);
        })],
    );
    assert!(said.contains("ca_file"), "the setting is named: {said}");
    drop(guard);
}

/// The matrix row `way_out_state_not_a_database` on the source `kind`: the file moved aside, the run stops on the lost progress and names the command that keeps it.
fn a_state_file_that_is_no_database_is_moved_aside_and_the_progress_kept(kind: SourceType) {
    needs_source::<()>(kind);
    if crate::live_sabotage::not_sqlite_state("a state file that is no database") {
        return;
    }
    let engine = sql(kind);
    let (table, _guard) = engine.range_table("waystate");
    engine.insert(&table, 1..=FIRST, 180, Some(10));
    let mut rig = engine.staged(engine.rig(&table), "incremental", &["cursor_column: id"]);
    rig.run_ok();
    engine.insert(&table, FIRST + 1..=FIRST + LATER, 170, Some(10));
    let db = rig.config_path().with_file_name(".rivet_state.db");
    std::fs::write(&db, "not a database".repeat(900)).expect("overwrite the state");
    let aside = db.with_extension("aside");
    rig.refuses_twice_then(
        &["run"],
        &[],
        Refused::by_code("RIVET_STATE_FILE_CORRUPT", 1),
        vec![Remedy::new(
            "move it aside and re-run: rivet rebuilds the state, and an export that reads past a stored cursor then stops and says how to keep its progress or start it over",
            Then::Refuses(Refused::by_code("RIVET_STATE_PROGRESS_LOST", 5)),
            |_| std::fs::rename(&db, &aside).expect("move the state aside"),
        )],
    );
    rig.refuses_twice_then(
        &["run"],
        &[],
        Refused::by_code("RIVET_STATE_PROGRESS_LOST", 5),
        vec![Remedy::new(
            "rivet state accept",
            Then::DeliversTheSource,
            |rig| {
                let kept = rig.cli(&["state", "accept", "--export", rig.export_name()]);
                assert!(kept.status.success(), "state accept: {kept:?}");
            },
        )],
    );
    assert_eq!(
        keys(&rig, key_of(engine)),
        (1..=FIRST + LATER).collect::<Vec<_>>(),
        "every row once: the run goes on past the kept progress"
    );
}

/// A MongoDB collection whose name `table:` cannot spell is exported through a view under a plain name, as the refusal says.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_dashed_collection_is_exported_through_a_view() {
    let (mut rig, guard) = mongo_rig("wayview");
    let mongo = MongoTest::connect(guard.port, &guard.db);
    mongo.seed_int_id("t-eu", FIRST);
    rig.rebuilt(|r| r.repoint("t-eu"));
    rig.refuses_twice_then(
        &["run"],
        &[],
        Refused::by_code("RIVET_CONFIG_EXPORT_SOURCE_INVALID", 1),
        vec![Remedy::new(
            "a batch export reads a view of the collection under a plain name",
            Then::DeliversTheSource,
            |rig| {
                mongo.create_view("t_eu", "t-eu");
                rig.rebuilt(|r| r.repoint("t_eu"));
            },
        )],
    );
    assert_eq!(keys(&rig, "_id"), (1..=FIRST).collect::<Vec<_>>());
}

/// A MongoDB stream with a baseline over `table` of a fresh database, the database, and its drop guard.
fn mongo_stream(label: &str, table: &str) -> (Rig, MongoTest, MongoDbGuard) {
    let (db, port) = (unique_name(label), mongo_rs_port());
    let guard = MongoDbGuard {
        port,
        db: db.clone(),
    };
    let rig = Rig::mongo_cdc(table)
        .source_url(&MongoTest::url(port, &db))
        .cdc_line("initial: snapshot");
    (rig, MongoTest::connect(port, &db), guard)
}

/// Run the stream `rig` again: its baseline holds the first rows and its own folder the later ones, each once.
fn the_change_follows_the_baseline(rig: &Rig) {
    rig.run_ok();
    let baseline = keys_in(&rig.out_dir().join("snapshot"), "_id");
    assert_eq!(baseline, (1..=FIRST).collect::<Vec<_>>());
    let later = FIRST + 1..=FIRST + LATER;
    assert_eq!(keys(rig, "_id"), later.collect::<Vec<_>>());
}

/// A MongoDB stream over a collection whose name `table:` cannot spell delivers once the collection is renamed, as the refusal says: the baseline, then a change.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_dashed_collection_is_streamed_after_a_rename() {
    needs::<(MongoRs, DuckDb)>();
    let (mut rig, mongo, _db) = mongo_stream("waydash", "t-eu");
    mongo.seed_int_id("t-eu", FIRST);
    rig.refuses_twice_then(
        &["run"],
        &[],
        Refused::by_code("RIVET_CONFIG_EXPORT_SOURCE_INVALID", 1),
        vec![Remedy::new(
            "for `mode: cdc` rename the collection",
            Then::DeliversTheSource,
            |rig| {
                mongo.rename_collection("t-eu", "t_eu");
                rig.rebuilt(|r| r.repoint("t_eu"));
            },
        )],
    );
    mongo.append_int_id("t_eu", FIRST + 1, LATER);
    the_change_follows_the_baseline(&rig);
}

/// A MongoDB stream over a view, a time series collection or a collection of the server, which no change event names, is refused by `run`, `check` and `doctor`; the collection under the view delivers its baseline and a change, and `mode: full` delivers the one named.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_over_a_view_is_refused_before_it_stays_empty() {
    needs::<(MongoRs, DuckDb)>();
    let (mut rig, mongo, _db) = mongo_stream("wayviewcdc", "seen");
    mongo.seed_int_id("base", FIRST);
    mongo.create_view("seen", "base");
    mongo.create_time_series("metered", "at");
    for name in ["seen", "metered", "system.views"] {
        rig.rebuilt(|r| r.repoint(name));
        for command in ["check", "doctor"] {
            let out = rig.cli(&[command]);
            let said = String::from_utf8_lossy(&out.stderr);
            assert!(
                !out.status.success() && said.contains("RIVET_SOURCE_CDC_TABLE_UNRESOLVED"),
                "rivet {command} over {name}: {said}"
            );
        }
    }
    rig.rebuilt(|r| r.repoint("seen"));
    rig.refuses_twice_then(
        &["run"],
        &[],
        Refused::by_code("RIVET_SOURCE_CDC_TABLE_UNRESOLVED", 1),
        vec![
            Remedy::new(
                "export it with `mode: full`",
                Then::DeliversTheSource,
                |rig| rig.rebuilt(Rig::into_full_batch),
            ),
            Remedy::new("Set `table:` to `base`", Then::DeliversTheSource, |rig| {
                rig.rebuilt(|r| r.repoint("base"))
            }),
        ],
    );
    mongo.append_int_id("base", FIRST + 1, LATER);
    the_change_follows_the_baseline(&rig);
}

/// CDC off for the whole SQL Server database: `run`, `check` and `doctor` name `sp_cdc_enable_db` and no missing grant, and the two named procedures make the stream deliver.
#[test]
#[ignore = "live: requires docker compose stand"]
fn change_data_capture_off_for_the_database_is_named_as_that() {
    let (mssql_cdc, _duckdb) = needs::<(InTurn<MssqlCdc>, DuckDb)>();
    let db = unique_name("way_cdc_off");
    let _db = crate::live_cdc_mssql::NoCdcDb::holding(&db, "t");
    let rig = Rig::mssql_cdc("dbo.t", "dbo_t")
        .source_url(&mssql_cdc.url().replace("/rivet", &format!("/{db}")))
        .cdc_line("initial: snapshot");
    for command in ["run", "check", "doctor"] {
        let out = rig.cli(&[command]);
        let said = format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(
            said.contains("sp_cdc_enable_db") && !said.contains("SELECT on the cdc schema"),
            "rivet {command}: {said}"
        );
    }
    refused_until("CDC is off for the database", &rig, || {
        mssql_cdc_exec(&format!(
            "USE [{db}]; EXEC sys.sp_cdc_enable_db; EXEC sys.sp_cdc_enable_table \
             @source_schema = N'dbo', @source_name = N't', @role_name = NULL, \
             @capture_instance = N'dbo_t';"
        ));
    });
    let snapshot = rig.out_dir().join("snapshot");
    assert_eq!(delivered(SourceType::Mssql, &snapshot), [1]);
}

/// An Oracle stream over a table with a BFILE column: batch with the other columns named in `query:` delivers it, as the refusal says.
#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_over_a_bfile_is_exported_in_batch_without_it() {
    needs_source_and_stream::<()>(SourceType::Oracle);
    let scn =
        CdcScenario::oracle_cols_with("waybfile", "id NUMBER(9) PRIMARY KEY, w BFILE", |rig, _| {
            rig
        });
    SqlEngine::Oracle.insert_rows(&scn.table, "id, w", 1..=1, |id| format!("({id}, NULL)"));
    for _ in 0..2 {
        let out = scn.rig.run();
        assert_refused(
            &out,
            Refused::by_code("RIVET_SOURCE_CDC_TABLE_UNSUPPORTED", 1),
        );
        let said = String::from_utf8_lossy(&out.stderr).into_owned();
        assert!(
            said.contains("left out by naming the others in `query:`"),
            "{said}"
        );
    }
    let batch = SqlEngine::Oracle
        .rig(&scn.table)
        .query(&format!("SELECT id FROM {}", scn.table));
    batch.run_ok();
    assert_eq!(keys(&batch, "ID"), [1]);
}

/// An incremental load by day over more days than one ClickHouse insert takes, `loaded` when its first rows are in the table already: the stop names what delivers it, for a first load a coarser `granularity:`, for a loaded table the user's limit.
fn a_load_over_too_many_partitions_is_led_out(loaded: bool) {
    let Some(mut w) = Warehouse::of(WarehouseKind::ClickHouse, "wayparts") else {
        return;
    };
    let e = SqlEngine::Pg;
    let (table, _guard) = e.create(
        "wayparts",
        "id BIGINT PRIMARY KEY, v BIGINT NOT NULL, at TIMESTAMP NOT NULL",
    );
    w.adopt(&table);
    let days = |ids| {
        e.insert_rows(&table, "id, v, at", ids, |i| {
            format!("({i}, {i}, TIMESTAMP '2026-01-01' + INTERVAL '{i} days')")
        });
    };
    let by = |granularity: &str| {
        format!("load: {{ partition: {{ column: at, granularity: {granularity} }} }}")
    };
    let rig = e.staged(
        e.rig(&table),
        "incremental",
        &["cursor_column: id", &by("day")],
    );
    let mut rig = whose_load_fails_after_a_write(w.shape(rig, "id"));
    days(1..=10);
    if loaded {
        rig.run_ok();
        rig.load_ok(&[], &w.load_envs());
    }
    days(11..=150);
    rig.run_ok();
    let coarser = Remedy::new(
        "Set a coarser `granularity:` under the export's `load.partition:`",
        Then::DeliversTheSource,
        |rig| {
            rig.replace_export_line("load:", &by("month"));
        },
    );
    let raised = Remedy::new(
        "raise `max_partitions_per_insert_block` for the load's user",
        Then::DeliversTheSource,
        |rig| w.load_as_clickhouse_user(rig, "id", WIDE_INSERT_USER),
    );
    rig.refuses_twice_then(
        &["load"],
        &w.load_envs(),
        Refused::by_code("RIVET_LOAD_WAREHOUSE_REJECTED", 1),
        vec![if loaded { raised } else { coarser }],
    );
    assert_eq!(
        w.pairs(&rig, &table, "id", "v", false, false),
        (1..=150).map(|i| (i, i)).collect::<Vec<_>>()
    );
}

/// The matrix row `way_out_too_many_partitions`.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_load_over_too_many_partitions_names_the_coarser_granularity() {
    let (_pg, _clickhouse, _gcs) = needs::<(Postgres, ClickHouse, FakeGcs)>();
    a_load_over_too_many_partitions_is_led_out(false);
    a_load_over_too_many_partitions_is_led_out(true);
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_says_how_an_incremental_export_delivers_lost_rows_again_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    validate_says_how_an_incremental_export_delivers_lost_rows_again(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_says_how_an_incremental_export_delivers_lost_rows_again_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    validate_says_how_an_incremental_export_delivers_lost_rows_again(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_says_how_an_incremental_export_delivers_lost_rows_again_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    validate_says_how_an_incremental_export_delivers_lost_rows_again(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_says_how_an_incremental_export_delivers_lost_rows_again_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    validate_says_how_an_incremental_export_delivers_lost_rows_again(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_says_how_a_window_delivers_lost_rows_again_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    validate_says_how_a_window_delivers_lost_rows_again(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_says_how_a_window_delivers_lost_rows_again_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    validate_says_how_a_window_delivers_lost_rows_again(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_says_how_a_window_delivers_lost_rows_again_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    validate_says_how_a_window_delivers_lost_rows_again(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_says_how_a_window_delivers_lost_rows_again_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    validate_says_how_a_window_delivers_lost_rows_again(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_says_how_a_stream_delivers_lost_rows_again_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    validate_says_how_a_stream_delivers_lost_rows_again(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_says_how_a_stream_delivers_lost_rows_again_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    validate_says_how_a_stream_delivers_lost_rows_again(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_says_how_a_stream_delivers_lost_rows_again_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    validate_says_how_a_stream_delivers_lost_rows_again(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_says_how_a_stream_delivers_lost_rows_again_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    validate_says_how_a_stream_delivers_lost_rows_again(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_says_how_a_stream_delivers_lost_rows_again_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    validate_says_how_a_stream_delivers_lost_rows_again(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_break_after_written_parts_names_the_run_that_delivers_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_break_after_written_parts_names_the_run_that_delivers(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_break_after_written_parts_names_the_run_that_delivers_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_break_after_written_parts_names_the_run_that_delivers(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_break_after_written_parts_names_the_run_that_delivers_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_break_after_written_parts_names_the_run_that_delivers(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_break_after_written_parts_names_the_run_that_delivers_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_break_after_written_parts_names_the_run_that_delivers(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unusable_spill_directory_is_named_with_its_variable_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_unusable_spill_directory_is_named_with_its_variable(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unusable_spill_directory_is_named_with_its_variable_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_unusable_spill_directory_is_named_with_its_variable(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unusable_spill_directory_is_named_with_its_variable_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_unusable_spill_directory_is_named_with_its_variable(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unusable_spill_directory_is_named_with_its_variable_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_unusable_spill_directory_is_named_with_its_variable(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_ca_file_that_is_not_there_is_named_before_the_dial_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_ca_file_that_is_not_there_is_named_before_the_dial(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_ca_file_that_is_not_there_is_named_before_the_dial_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_ca_file_that_is_not_there_is_named_before_the_dial(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_ca_file_that_is_not_there_is_named_before_the_dial_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_ca_file_that_is_not_there_is_named_before_the_dial(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_ca_file_that_is_not_there_is_named_before_the_dial_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_ca_file_that_is_not_there_is_named_before_the_dial(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_ca_file_that_is_not_there_is_named_before_the_dial_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_ca_file_that_is_not_there_is_named_before_the_dial(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_state_file_that_is_no_database_is_moved_aside_and_the_progress_kept_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_state_file_that_is_no_database_is_moved_aside_and_the_progress_kept(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_state_file_that_is_no_database_is_moved_aside_and_the_progress_kept_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_state_file_that_is_no_database_is_moved_aside_and_the_progress_kept(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_state_file_that_is_no_database_is_moved_aside_and_the_progress_kept_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_state_file_that_is_no_database_is_moved_aside_and_the_progress_kept(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_state_file_that_is_no_database_is_moved_aside_and_the_progress_kept_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_state_file_that_is_no_database_is_moved_aside_and_the_progress_kept(SourceType::Oracle)
}

// @generated end
