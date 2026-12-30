//! Every field of the `cdc:` block and every crash point of a CDC run, on every engine that has it (docs/cdc-axis-matrix.yaml).

use crate::common::need::*;
use crate::common::*;
use mysql::prelude::Queryable as _;
use rivet::config::SourceType;
use rivet_scenarios::cdc_axis::{CdcDrill, CdcHook};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

/// The parts one manifest declares: `(file, rows)`, under the run that wrote it.
struct Copy {
    run: String,
    parts: Vec<(String, i64)>,
}

/// Every run's manifest directly under `dir`, each held against the bytes of the files it declares.
fn manifests(dir: &Path) -> Vec<Copy> {
    let named = |p: &Path| {
        let name = p.file_name().unwrap_or_default().to_string_lossy();
        name.starts_with("manifest-")
    };
    let copies = files_with_extension(dir, "json").into_iter();
    copies
        .filter(|p| named(p))
        .map(|p| {
            let text = std::fs::read_to_string(&p).expect("read the manifest");
            let doc: serde_json::Value = serde_json::from_str(&text).expect("the manifest is JSON");
            let parts = doc["parts"].as_array().expect("a parts list");
            let parts: Vec<_> = parts.iter().map(|part| the_file_of(dir, part)).collect();
            let rows: i64 = parts.iter().map(|(_, rows)| rows).sum();
            assert_eq!(
                doc["part_count"].as_i64(),
                i64::try_from(parts.len()).ok(),
                "{p:?}"
            );
            assert_eq!(doc["row_count"].as_i64(), Some(rows), "{p:?}");
            let run = doc["run_id"].as_str().expect("a run id").to_string();
            Copy { run, parts }
        })
        .collect()
}

/// The `(name, rows)` of a declared part whose size and digest are those of the file on disk.
fn the_file_of(dir: &Path, part: &serde_json::Value) -> (String, i64) {
    let name = part["path"].as_str().expect("a part path").to_string();
    let bytes = std::fs::read(dir.join(&name)).expect("a declared part is on disk");
    let md5 = openssl::hash::hash(openssl::hash::MessageDigest::md5(), &bytes).expect("md5");
    assert_eq!(
        part["size_bytes"].as_i64(),
        i64::try_from(bytes.len()).ok(),
        "{name}"
    );
    assert_eq!(
        part["content_md5"].as_str(),
        Some(openssl::base64::encode_block(&md5).as_str()),
        "{name}: the manifest's digest is not the file's"
    );
    (name, part["rows"].as_i64().expect("a part's rows"))
}

/// The names of the data files directly under `dir`.
fn on_disk(dir: &Path) -> BTreeSet<String> {
    let files = ["parquet", "csv"].map(|ext| files_with_extension(dir, ext));
    let name = |p: std::path::PathBuf| p.file_name().unwrap().to_string_lossy().into_owned();
    files.into_iter().flatten().map(name).collect()
}

/// The data files of `rig` against its manifests and its state: every file has its `file_log` row, every run one `export_metrics` row with the rows of its files, `success` but for the `crashed` run, whose status is given; returns the files no manifest declares.
fn the_records_match_the_disk(rig: &Rig, crashed: Option<(&str, &str)>) -> BTreeSet<String> {
    let copies = manifests(&rig.out_dir());
    let disk = on_disk(&rig.out_dir());
    let db = rig.state_db(&[]);
    let mut logged: BTreeMap<String, (i64, i64)> = BTreeMap::new();
    let mut names = BTreeSet::new();
    for row in db.rows(
        "SELECT run_id, file_name, row_count FROM file_log WHERE export_name = $1",
        &[rig.export_name()],
    ) {
        let of_run = logged.entry(row.get(0)).or_default();
        *of_run = (of_run.0 + row.get::<i64>(2), of_run.1 + 1);
        let name: String = row.get(1);
        names.insert(name.rsplit('/').next().unwrap_or_default().to_string());
    }
    let unlogged: Vec<_> = disk.difference(&names).collect();
    assert!(
        unlogged.is_empty(),
        "files with no file_log row: {unlogged:?}"
    );
    let mut declared: BTreeMap<&str, (i64, i64)> = BTreeMap::new();
    for copy in &copies {
        let of_run = declared.entry(&copy.run).or_default();
        let rows: i64 = copy.parts.iter().map(|(_, rows)| rows).sum();
        *of_run = (
            of_run.0 + rows,
            of_run.1 + i64::try_from(copy.parts.len()).expect("a count"),
        );
    }
    for (run, held) in &logged {
        let metrics = db.rows(
            "SELECT status, total_rows, files_committed FROM export_metrics WHERE run_id = $1",
            &[run],
        );
        assert_eq!(metrics.len(), 1, "{run}: one export_metrics row per run");
        let row = &metrics[0];
        assert_eq!(
            (row.get::<Option<i64>>(1), row.get::<Option<i64>>(2)),
            (Some(held.0), Some(held.1)),
            "{run}: export_metrics against the rows and files of file_log"
        );
        let status: String = row.get(0);
        let dead = crashed.filter(|(dead, _)| dead == run);
        assert_eq!(
            status,
            dead.map_or("success", |(_, status)| status),
            "{run}"
        );
        if dead.is_none() {
            assert_eq!(
                declared.get(run.as_str()),
                Some(held),
                "{run}: its manifest"
            );
        }
    }
    let listed: BTreeSet<String> = copies
        .iter()
        .flat_map(|c| c.parts.iter().map(|(name, _)| name.clone()))
        .collect();
    disk.difference(&listed).cloned().collect()
}

/// The ids the manifests under `dir` declare, each as often as it was delivered.
pub(crate) fn delivered(kind: SourceType, dir: &Path) -> Vec<i64> {
    let (key, value) = match kind {
        SourceType::Oracle => ("ID", "V"),
        SourceType::Mongo => ("_id", "document.v"),
        SourceType::Postgres | SourceType::Mysql | SourceType::Mssql => ("id", "v"),
    };
    let pairs = Warehouse::declared_pairs(dir, key, value, false);
    let own = pairs.iter().all(|(id, v)| id == v);
    assert!(own, "every row was written as (id, id): {pairs:?}");
    pairs.into_iter().map(|(id, _)| id).collect()
}

/// An empty stream of `kind` whose `cdc:` block holds `lines` too; PostgreSQL keeps a checkpoint file as every other engine does.
pub(crate) fn stream(
    kind: SourceType,
    label: &str,
    rows: i64,
    shape: &dyn Fn(Rig) -> Rig,
) -> CdcScenario {
    CdcScenario::seeded(kind, label, rows, &|rig, _| {
        shape(if kind == SourceType::Postgres {
            rig.relative_checkpoint("cdc.ckpt")
        } else {
            rig
        })
    })
}

/// The live cell of `drill` on `kind`.
fn a_cdc_stream(kind: SourceType, drill: CdcDrill) {
    needs_stream::<()>(kind);
    match drill {
        CdcDrill::Backfill => a_baseline_then_the_delta(kind, "axis_backfill", &|rig| {
            let table = rig.cdc_table().to_string();
            rig.cdc("backfill: auto")
                .also_batch_export("baseline", &table, "full")
        }),
        CdcDrill::Initial => {
            a_baseline_then_the_delta(kind, "axis_initial", &|rig| rig.cdc("initial: snapshot"))
        }
        CdcDrill::Checkpoint => the_position_file_decides_the_start(kind),
        CdcDrill::Capped => a_capped_run_defers_the_rest(kind),
        CdcDrill::MemoryRoll => a_memory_budget_cuts_parts(kind),
        CdcDrill::OwnStream => the_own_fields_name_the_stream(kind),
        CdcDrill::Tables => two_tables_in_one_export(kind),
    }
}

/// Two rows before the anchor land in the snapshot leg alone, a later one in the stream alone, and an idle run adds nothing.
fn a_baseline_then_the_delta(kind: SourceType, label: &str, shape: &dyn Fn(Rig) -> Rig) {
    let mut scn = stream(kind, label, 2, shape);
    let out = scn.rig.out_dir();
    let legs = || [out.join("snapshot"), out.clone()].map(|dir| delivered(kind, &dir));
    scn.rig.run_ok();
    assert_eq!(
        legs(),
        [vec![1, 2], vec![]],
        "the first run holds the baseline"
    );
    scn.insert(3);
    scn.settle();
    scn.rig.run_ok();
    assert_eq!(
        legs(),
        [vec![1, 2], vec![3]],
        "the next run holds the delta alone"
    );
    scn.rig.run_ok();
    assert_eq!(legs(), [vec![1, 2], vec![3]], "an idle run adds nothing");
}

/// An earlier position file delivers the change made since it again; PostgreSQL, whose slot holds the position, refuses a dropped slot while the file is there.
fn the_position_file_decides_the_start(kind: SourceType) {
    let mut scn = stream(kind, "axis_ckpt", 0, &|rig| rig);
    let (out, file) = (scn.rig.out_dir(), scn.rig.checkpoint());
    scn.rig.run_ok();
    scn.insert(1);
    scn.settle();
    scn.rig.run_ok();
    let earlier = std::fs::read(&file).expect("a run writes the position file");
    scn.insert(2);
    scn.settle();
    scn.rig.run_ok();
    assert_eq!(delivered(kind, &out), vec![1, 2]);
    if kind == SourceType::Postgres {
        let slot = field(&scn.rig, "slot");
        scn.sql(&format!("SELECT pg_drop_replication_slot('{slot}')"));
        let said = scn.rig.run_expect_fail();
        assert!(
            said.contains("is missing but the checkpoint file holds"),
            "{said}"
        );
        assert_eq!(
            delivered(kind, &out),
            vec![1, 2],
            "the refused run delivers nothing"
        );
        return;
    }
    std::fs::write(&file, earlier).expect("put the earlier file back");
    scn.rig.run_ok();
    assert_eq!(
        delivered(kind, &out),
        vec![1, 2, 2],
        "read again from the earlier position"
    );
}

/// Whether `probe` came true within a minute.
fn within_a_minute(mut probe: impl FnMut() -> bool) -> bool {
    let start = std::time::Instant::now();
    while start.elapsed().as_secs() < 60 {
        if probe() {
            return true;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    false
}

/// Commits of one, two and one rows under `max_events: 2, rollover: 1`, all made while a continuous run is held just after it opened: it has no end fixed at its open, stops at its cap on a commit (MongoDB: on a change) and is crashed there, so the rest is owed by the bounded run that follows and graded there. Oracle has bounded runs alone, so its changes are there before the capped run starts.
fn a_capped_run_defers_the_rest(kind: SourceType) {
    let bounded = kind == SourceType::Oracle;
    let mut scn = stream(kind, "axis_cap", 0, &|rig| {
        let rig = if kind == SourceType::Mssql {
            rig.cdc("until_current: true")
        } else {
            rig
        };
        rig.with_format("csv")
            .cdc("max_events: 2")
            .cdc("rollover: 1")
    });
    let out = scn.rig.out_dir();
    let parts = || files_with_extension(&out, "csv").len();
    scn.rig.run_ok();
    let write = |scn: &mut CdcScenario| {
        scn.insert(1);
        scn.insert_together(&[2, 3]);
        scn.insert(4);
        scn.settle();
    };
    scn.rig
        .replace_cdc_line("until_current:", "until_current: false");
    if bounded {
        write(&mut scn);
        let said = scn.rig.run_expect_fail();
        assert!(
            said.contains("Oracle CDC is always a bounded drain"),
            "{said}"
        );
        scn.rig
            .replace_cdc_line("until_current:", "until_current: true");
    }
    let held = out.with_file_name("capped.opened");
    let marker = held.display().to_string();
    let crash = ("RIVET_TEST_PANIC_AT", CdcHook::BeforeManifest.id());
    let hold = [
        crash,
        ("RIVET_TEST_PAUSE_AT", "cdc_after_open:15000"),
        ("RIVET_TEST_PAUSE_MARKER", &marker),
    ];
    let open_rig = scn.rig.twin();
    let mut live = open_rig.spawn_args_env(&[], if bounded { &hold[..1] } else { &hold });
    if !bounded {
        assert!(within_a_minute(|| held.is_file()), "the run never opened");
        write(&mut scn);
    }
    let ended = within_a_minute(|| live.try_wait().expect("look at the run").is_some());
    if !ended {
        live.kill().expect("stop the run");
    }
    let run = live.wait_with_output().expect("reap the run");
    let said = String::from_utf8_lossy(&run.stderr);
    assert!(
        ended && said.contains("injected crash at"),
        "the cap ends the run:\n{said}"
    );
    let at_the_cap = if kind == SourceType::Mongo { 2 } else { 3 };
    assert_eq!(
        dir_manifest_copy_total_rows(&out),
        at_the_cap,
        "a run stops at its cap"
    );
    assert_eq!(parts(), 2, "a part per commit");
    let db = scn.rig.state_db(&[]);
    let running = db.running_run_ids(scn.rig.export_name());
    let [dead] = running.as_slice() else {
        panic!("one run stays running: {running:?}")
    };
    scn.rig
        .replace_cdc_line("until_current:", "until_current: true");
    scn.rig.run_ok();
    assert_eq!(
        dir_manifest_copy_total_rows(&out),
        4,
        "the rest arrives once"
    );
    assert!(
        files_with_extension(&out, "parquet").is_empty(),
        "`csv` writes no Parquet"
    );
    let undeclared = the_records_match_the_disk(&scn.rig, Some((dead, "interrupted")));
    assert!(
        undeclared.is_empty(),
        "every file is declared: {undeclared:?}"
    );
}

/// Ten commits of 500 rows are past one megabyte of buffered changes: more than one part, every row once.
fn a_memory_budget_cuts_parts(kind: SourceType) {
    let mut scn = stream(kind, "axis_mem", 0, &|rig| rig.cdc("rollover_memory_mb: 1"));
    let out = scn.rig.out_dir();
    scn.rig.run_ok();
    for first in (1..=5000).step_by(500) {
        scn.insert_together(&(first..first + 500).collect::<Vec<i64>>());
    }
    scn.settle();
    scn.rig.run_ok();
    assert_eq!(delivered(kind, &out), (1..=5000).collect::<Vec<i64>>());
    assert!(
        on_disk(&out).len() > 1,
        "the budget cuts more than one part"
    );
    let read_back = scn.rig.cli(&["validate"]);
    assert!(
        read_back.status.success(),
        "the recorded checksums cover every part: {}",
        String::from_utf8_lossy(&read_back.stderr)
    );
    let undeclared = the_records_match_the_disk(&scn.rig, None);
    assert!(undeclared.is_empty(), "{undeclared:?}");
}

/// The value the rig's `cdc:` block gives `name`.
fn field(rig: &Rig, name: &str) -> String {
    let text = std::fs::read_to_string(rig.config_path()).expect("read the config");
    let doc: serde_yaml_ng::Value = serde_yaml_ng::from_str(&text).expect("the config is YAML");
    let value = &doc["exports"][0]["cdc"][name];
    let number = value.as_u64().map(|n| n.to_string());
    let text = value.as_str().map(str::to_string).or(number);
    text.unwrap_or_else(|| panic!("cdc.{name} is {value:?}"))
}

/// The fields of `kind`'s own stream decide what a run reads.
fn the_own_fields_name_the_stream(kind: SourceType) {
    match kind {
        SourceType::Postgres => the_named_slot_and_publication_are_read(),
        SourceType::Mysql => the_dump_registers_under_the_named_id(),
        SourceType::Mssql => the_named_capture_instance_is_read(),
        SourceType::Mongo | SourceType::Oracle => panic!("{kind:?}: no field of its own"),
    }
}

/// PostgreSQL: another slot does not hold the pending change; the named publication is read with the default one gone, and named when it is gone itself.
fn the_named_slot_and_publication_are_read() {
    let kind = SourceType::Postgres;
    let named = unique_name("axis_pub");
    let mut scn = CdcScenario::seeded(kind, "axis_own", 0, &|rig, _| {
        rig.cdc(&format!("publication: {named}"))
    });
    let (out, own) = (scn.rig.out_dir(), field(&scn.rig, "slot"));
    let table = scn.table.clone();
    scn.sql(&format!("CREATE PUBLICATION {named} FOR TABLE {table}"));
    scn.sql(&format!("DROP PUBLICATION {own}"));
    scn.rig.run_ok();
    scn.insert(1);
    let other = unique_name("axis_other_slot");
    let _other = Slot::new(other.clone());
    scn.rig.replace_cdc_line("slot:", &format!("slot: {other}"));
    scn.rig.run_ok();
    assert_eq!(
        delivered(kind, &out),
        Vec::<i64>::new(),
        "a new slot starts here"
    );
    scn.rig.replace_cdc_line("slot:", &format!("slot: {own}"));
    scn.rig.run_ok();
    assert_eq!(
        delivered(kind, &out),
        vec![1],
        "its own slot held the change"
    );
    scn.insert(2);
    scn.sql(&format!("DROP PUBLICATION {named}"));
    let said = scn.rig.run_expect_fail();
    assert!(
        said.contains(&named),
        "the refusal names the publication: {said}"
    );
}

/// MySQL: the server lists the open dump under the configured id.
fn the_dump_registers_under_the_named_id() {
    let mut scn = stream(SourceType::Mysql, "axis_own", 0, &|rig| rig);
    scn.rig.run_ok();
    let id = field(&scn.rig, "server_id");
    scn.rig
        .replace_cdc_line("until_current:", "until_current: false");
    let mut live = scn.rig.spawn_args_env(&[], &[]);
    let registered = || {
        let rows: Vec<mysql::Row> = cdc_conn().query("SHOW REPLICAS").expect("list the dumps");
        rows.iter()
            .any(|r| r.get::<u64, _>(0).map(|n| n.to_string()) == Some(id.clone()))
    };
    let named = within_a_minute(registered);
    live.kill().expect("stop the stream");
    live.wait().expect("reap the stream");
    assert!(named, "no dump registered under {id}");
}

/// SQL Server: a name no instance has is refused, and the pending change waits for the right one.
fn the_named_capture_instance_is_read() {
    let kind = SourceType::Mssql;
    let mut scn = stream(kind, "axis_own", 0, &|rig| rig);
    let (out, own) = (scn.rig.out_dir(), field(&scn.rig, "capture_instance"));
    scn.rig.run_ok();
    scn.insert(1);
    scn.settle();
    scn.rig.replace_cdc_line(
        "capture_instance:",
        "capture_instance: dbo_no_such_instance",
    );
    let said = scn.rig.run_expect_fail();
    assert!(said.contains("dbo_no_such_instance"), "{said}");
    scn.rig
        .replace_cdc_line("capture_instance:", &format!("capture_instance: {own}"));
    scn.rig.run_ok();
    assert_eq!(delivered(kind, &out), vec![1]);
}

/// Two tables in one export land under a prefix each, and an idle run adds nothing; SQL Server: refused, a capture instance holds one table.
fn two_tables_in_one_export(kind: SourceType) {
    let mut second = stream(kind, "axis_tab_b", 0, &|rig| rig);
    let mut scn = stream(kind, "axis_tab", 0, &|rig| {
        let own = rig.cdc_table().to_string();
        rig.tables(&[&own, second.rig.cdc_table()])
    });
    if kind == SourceType::Mssql {
        let said = scn.rig.run_expect_fail();
        assert!(
            said.contains("`tables:` is not yet supported for SQL Server"),
            "{said}"
        );
        return;
    }
    if kind == SourceType::Postgres {
        let (publication, table) = (field(&scn.rig, "slot"), &second.table);
        scn.sql(&format!(
            "ALTER PUBLICATION {publication} ADD TABLE {table}"
        ));
    }
    let beside = (kind == SourceType::Mongo).then(|| {
        let url = scn.rig.cdc_source_url().to_string();
        let db = url.rsplit('/').next().and_then(|s| s.split('?').next());
        let beside = MongoTest::connect_url(&url, db.expect("the URL names a database"));
        beside.create_empty_collection(&second.table);
        beside
    });
    scn.rig.run_ok();
    scn.insert(1);
    if let Some(beside) = beside {
        beside.txn_updates(&second.table, &[(7, "v", "7"), (8, "v", "8")]);
    } else {
        second.insert_together(&[7, 8]);
    }
    let out = scn.rig.out_dir();
    let landed = || [&scn.rig, &second.rig].map(|rig| delivered(kind, &out.join(rig.cdc_table())));
    for run in ["the changes", "nothing"] {
        scn.rig.run_ok();
        assert_eq!(landed(), [vec![1], vec![7, 8]], "a run that owes {run}");
    }
}

/// A run crashed at `hook` over three commits fails at that point; the runs around it deliver every change, and its files are on record.
fn a_crash_at(kind: SourceType, hook: CdcHook) {
    needs_stream::<()>(kind);
    let mut scn = stream(kind, "axis_crash", 0, &|rig| rig.cdc("rollover: 2"));
    let out = scn.rig.out_dir();
    scn.rig.run_ok();
    scn.insert_together(&[1, 2]);
    scn.insert_together(&[3, 4]);
    scn.insert(5);
    scn.settle();
    let crashed = scn.rig.run_with_env("RIVET_TEST_PANIC_AT", hook.id());
    let said = String::from_utf8_lossy(&crashed.stderr);
    assert!(
        !crashed.status.success() && said.contains(&format!("injected crash at '{}'", hook.id())),
        "the run must fail at its crash point:\n{said}"
    );
    let db = scn.rig.state_db(&[]);
    let running = db.running_run_ids(scn.rig.export_name());
    let [dead] = running.as_slice() else {
        panic!("one run stays running: {running:?}")
    };
    let undeclared = the_records_match_the_disk(&scn.rig, Some((dead, "running")));
    let (disk, declared) = (on_disk(&out), delivered(kind, &out));
    let all = vec![1, 2, 3, 4, 5];
    match hook {
        CdcHook::AfterOpen | CdcHook::BeforeResolve => assert!(disk.is_empty(), "{disk:?}"),
        CdcHook::AfterFlushBeforeAck => assert!(declared.is_empty(), "{declared:?}"),
        CdcHook::AfterCheckpointBeforeAck | CdcHook::AfterAck => {
            assert!(
                undeclared.is_empty(),
                "declared before the checkpoint: {undeclared:?}"
            )
        }
        CdcHook::AfterAckOfParts => assert_eq!(declared, all[..2], "the first part, acknowledged"),
        CdcHook::BeforeManifest => assert_eq!(declared, all, "every part, acknowledged"),
    }
    scn.rig.run_ok();
    let after = delivered(kind, &out);
    match hook {
        CdcHook::AfterCheckpointBeforeAck | CdcHook::AfterAck => {
            let ids: BTreeSet<i64> = after.into_iter().collect();
            assert_eq!(ids, all.into_iter().collect());
        }
        CdcHook::AfterOpen
        | CdcHook::BeforeResolve
        | CdcHook::AfterFlushBeforeAck
        | CdcHook::AfterAckOfParts
        | CdcHook::BeforeManifest => assert_eq!(after, all, "every change declared once"),
    }
    the_records_match_the_disk(&scn.rig, Some((dead, "interrupted")));
    let statuses = db.run_statuses(scn.rig.export_name());
    assert_eq!(statuses, ["success", "interrupted", "success"]);
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_backfill_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_cdc_stream(SourceType::Postgres, CdcDrill::Backfill)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_backfill_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_cdc_stream(SourceType::Mysql, CdcDrill::Backfill)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_backfill_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_cdc_stream(SourceType::Mssql, CdcDrill::Backfill)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_backfill_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_cdc_stream(SourceType::Oracle, CdcDrill::Backfill)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_backfill_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_cdc_stream(SourceType::Mongo, CdcDrill::Backfill)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_initial_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_cdc_stream(SourceType::Postgres, CdcDrill::Initial)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_initial_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_cdc_stream(SourceType::Mysql, CdcDrill::Initial)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_initial_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_cdc_stream(SourceType::Mssql, CdcDrill::Initial)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_initial_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_cdc_stream(SourceType::Oracle, CdcDrill::Initial)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_initial_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_cdc_stream(SourceType::Mongo, CdcDrill::Initial)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_checkpoint_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_cdc_stream(SourceType::Postgres, CdcDrill::Checkpoint)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_checkpoint_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_cdc_stream(SourceType::Mysql, CdcDrill::Checkpoint)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_checkpoint_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_cdc_stream(SourceType::Mssql, CdcDrill::Checkpoint)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_checkpoint_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_cdc_stream(SourceType::Oracle, CdcDrill::Checkpoint)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_checkpoint_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_cdc_stream(SourceType::Mongo, CdcDrill::Checkpoint)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_capped_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_cdc_stream(SourceType::Postgres, CdcDrill::Capped)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_capped_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_cdc_stream(SourceType::Mysql, CdcDrill::Capped)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_capped_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_cdc_stream(SourceType::Mssql, CdcDrill::Capped)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_capped_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_cdc_stream(SourceType::Oracle, CdcDrill::Capped)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_capped_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_cdc_stream(SourceType::Mongo, CdcDrill::Capped)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_memory_roll_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_cdc_stream(SourceType::Postgres, CdcDrill::MemoryRoll)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_memory_roll_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_cdc_stream(SourceType::Mysql, CdcDrill::MemoryRoll)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_memory_roll_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_cdc_stream(SourceType::Mssql, CdcDrill::MemoryRoll)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_memory_roll_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_cdc_stream(SourceType::Oracle, CdcDrill::MemoryRoll)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_memory_roll_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_cdc_stream(SourceType::Mongo, CdcDrill::MemoryRoll)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_own_stream_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_cdc_stream(SourceType::Mysql, CdcDrill::OwnStream)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_own_stream_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_cdc_stream(SourceType::Postgres, CdcDrill::OwnStream)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_own_stream_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_cdc_stream(SourceType::Mssql, CdcDrill::OwnStream)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_crash_after_open_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_crash_at(SourceType::Postgres, CdcHook::AfterOpen)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_crash_after_open_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_crash_at(SourceType::Mysql, CdcHook::AfterOpen)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_crash_after_open_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_crash_at(SourceType::Mssql, CdcHook::AfterOpen)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_crash_after_open_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_crash_at(SourceType::Oracle, CdcHook::AfterOpen)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_crash_after_open_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_crash_at(SourceType::Mongo, CdcHook::AfterOpen)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_crash_before_resolve_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_crash_at(SourceType::Postgres, CdcHook::BeforeResolve)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_crash_before_resolve_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_crash_at(SourceType::Mysql, CdcHook::BeforeResolve)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_crash_before_resolve_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_crash_at(SourceType::Mssql, CdcHook::BeforeResolve)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_crash_before_resolve_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_crash_at(SourceType::Oracle, CdcHook::BeforeResolve)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_crash_before_resolve_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_crash_at(SourceType::Mongo, CdcHook::BeforeResolve)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_crash_after_flush_before_ack_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_crash_at(SourceType::Postgres, CdcHook::AfterFlushBeforeAck)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_crash_after_flush_before_ack_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_crash_at(SourceType::Mysql, CdcHook::AfterFlushBeforeAck)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_crash_after_flush_before_ack_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_crash_at(SourceType::Mssql, CdcHook::AfterFlushBeforeAck)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_crash_after_flush_before_ack_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_crash_at(SourceType::Oracle, CdcHook::AfterFlushBeforeAck)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_crash_after_flush_before_ack_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_crash_at(SourceType::Mongo, CdcHook::AfterFlushBeforeAck)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_crash_after_checkpoint_before_ack_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_crash_at(SourceType::Postgres, CdcHook::AfterCheckpointBeforeAck)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_crash_after_checkpoint_before_ack_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_crash_at(SourceType::Mysql, CdcHook::AfterCheckpointBeforeAck)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_crash_after_checkpoint_before_ack_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_crash_at(SourceType::Mssql, CdcHook::AfterCheckpointBeforeAck)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_crash_after_checkpoint_before_ack_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_crash_at(SourceType::Oracle, CdcHook::AfterCheckpointBeforeAck)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_crash_after_checkpoint_before_ack_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_crash_at(SourceType::Mongo, CdcHook::AfterCheckpointBeforeAck)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_crash_after_ack_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_crash_at(SourceType::Postgres, CdcHook::AfterAck)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_crash_after_ack_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_crash_at(SourceType::Mysql, CdcHook::AfterAck)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_crash_after_ack_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_crash_at(SourceType::Mssql, CdcHook::AfterAck)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_crash_after_ack_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_crash_at(SourceType::Oracle, CdcHook::AfterAck)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_crash_after_ack_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_crash_at(SourceType::Mongo, CdcHook::AfterAck)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_crash_after_ack_of_parts_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_crash_at(SourceType::Postgres, CdcHook::AfterAckOfParts)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_crash_after_ack_of_parts_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_crash_at(SourceType::Mysql, CdcHook::AfterAckOfParts)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_crash_after_ack_of_parts_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_crash_at(SourceType::Mssql, CdcHook::AfterAckOfParts)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_crash_after_ack_of_parts_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_crash_at(SourceType::Oracle, CdcHook::AfterAckOfParts)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_crash_after_ack_of_parts_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_crash_at(SourceType::Mongo, CdcHook::AfterAckOfParts)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_crash_before_manifest_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_crash_at(SourceType::Postgres, CdcHook::BeforeManifest)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_crash_before_manifest_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_crash_at(SourceType::Mysql, CdcHook::BeforeManifest)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_crash_before_manifest_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_crash_at(SourceType::Mssql, CdcHook::BeforeManifest)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_crash_before_manifest_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_crash_at(SourceType::Oracle, CdcHook::BeforeManifest)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_crash_before_manifest_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_crash_at(SourceType::Mongo, CdcHook::BeforeManifest)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_tables_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_cdc_stream(SourceType::Postgres, CdcDrill::Tables)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_tables_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_cdc_stream(SourceType::Mysql, CdcDrill::Tables)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_tables_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_cdc_stream(SourceType::Mssql, CdcDrill::Tables)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_tables_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_cdc_stream(SourceType::Oracle, CdcDrill::Tables)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_tables_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_cdc_stream(SourceType::Mongo, CdcDrill::Tables)
}

// @generated end
