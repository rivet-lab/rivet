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
    let (key, value) = if kind == SourceType::Mongo {
        ("_id", "document.v")
    } else if kind == SourceType::Oracle {
        ("ID", "V")
    } else {
        ("id", "v")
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
        CdcDrill::Held => a_change_made_during_a_run_is_delivered(kind),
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
pub(crate) fn within_a_minute(mut probe: impl FnMut() -> bool) -> bool {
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

/// A run of `scn` held at `at` while `act` changes the source, which the run must outlive; it then ends well.
pub(crate) fn a_run_held_at(
    scn: &mut CdcScenario,
    at: CdcHook,
    act: impl FnOnce(&mut CdcScenario),
) {
    let marker = scn
        .rig
        .out_dir()
        .with_file_name(format!("{}.held", at.id()));
    let (point, reached) = (format!("{}:4000", at.id()), marker.display().to_string());
    let hold = [
        ("RIVET_TEST_PAUSE_AT", point.as_str()),
        ("RIVET_TEST_PAUSE_MARKER", reached.as_str()),
    ];
    let twin = scn.rig.twin();
    let mut live = twin.spawn_mid_run(&hold, |_| marker.is_file());
    act(scn);
    let ended = live.try_wait().expect("look at the run").is_some();
    assert!(!ended, "{at:?}: the run ended before the change was made");
    let run = live.wait_with_output().expect("reap the run");
    let said = String::from_utf8_lossy(&run.stderr);
    assert!(run.status.success(), "{at:?}: {said}");
}

/// At each crash point in turn a bounded run that owes one change is held there while another is committed, and the source is then quiet: that run and the next deliver both, once.
fn a_change_made_during_a_run_is_delivered(kind: SourceType) {
    let mut scn = stream(kind, "axis_held", 0, &|rig| {
        if kind == SourceType::Mssql {
            rig.cdc("until_current: true")
        } else {
            rig
        }
    });
    let out = scn.rig.out_dir();
    scn.rig.run_ok();
    let mut made = Vec::new();
    for hook in CdcHook::ALL {
        let owed = i64::try_from(made.len()).expect("a count") + 1;
        scn.insert(owed);
        scn.settle();
        a_run_held_at(&mut scn, *hook, |scn| scn.insert(owed + 1));
        scn.settle();
        scn.rig.run_ok();
        scn.rig.run_ok();
        made.extend([owed, owed + 1]);
        let mut got = delivered(kind, &out);
        got.sort_unstable();
        assert_eq!(
            got, made,
            "{hook:?}: each change once, two quiet runs later"
        );
    }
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

/// PostgreSQL: a slot made after the named publication, so that no neighbour writes between them; another slot does not hold the pending change; the named publication is read with the default one gone, and named when it is gone itself.
fn the_named_slot_and_publication_are_read() {
    let kind = SourceType::Postgres;
    let named = unique_name("axis_pub");
    let mut scn = CdcScenario::seeded(kind, "axis_own", 0, &|rig, _| {
        rig.cdc(&format!("publication: {named}"))
    });
    let (out, own) = (scn.rig.out_dir(), field(&scn.rig, "slot"));
    let table = scn.table.clone();
    let drop_own = format!("DROP PUBLICATION {own}");
    scn.sql(&format!("CREATE PUBLICATION {named} FOR TABLE {table}"));
    scn.sql(&format!("SELECT pg_drop_replication_slot('{own}')"));
    scn.sql(&drop_own);
    let mut server = postgres::Client::connect(postgres_cdc_url(), postgres::NoTls)
        .expect("connect postgres-cdc");
    anchor_slot(&mut server, &own, &[&table]);
    scn.sql(&drop_own);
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

/// A stream of `kind` that keeps its position where the engine keeps it by default: PostgreSQL in its slot alone, SQL Server in none before it delivers, the others in a file.
fn own_position(
    kind: SourceType,
    label: &str,
    rows: i64,
    shape: &dyn Fn(Rig) -> Rig,
) -> CdcScenario {
    CdcScenario::seeded(kind, label, rows, &|rig, _| shape(rig))
}

/// The `(id, operation)` pairs of the changes the declared parts directly under `dir` hold, read by DuckDB, sorted.
fn ops_under(kind: SourceType, dir: &Path) -> Vec<(i64, String)> {
    if declared_parquet_parts(dir).is_empty() {
        return Vec::new();
    }
    let key = if kind == SourceType::Mongo {
        "_id"
    } else {
        "id"
    };
    let mut ops = duckdb_declared_dir_pairs(dir, key, "__op");
    ops.sort();
    ops
}

/// `pairs` as [`ops_under`] reads them back.
fn ops(pairs: &[(i64, &str)]) -> Vec<(i64, String)> {
    pairs.iter().map(|(id, op)| (*id, op.to_string())).collect()
}

/// The first run of an `initial: snapshot` stream delivers the rows that were there, the next one only the change made since, and the baseline is not read again.
fn the_rows_before_the_stream_come_first(kind: SourceType) {
    needs_stream::<()>(kind);
    let mut scn = own_position(kind, "rows_first", 2, &|rig| rig.cdc("initial: snapshot"));
    let out = scn.rig.out_dir();
    scn.rig.run_ok();
    let baseline = delivered(kind, &out.join("snapshot"));
    let source: Vec<i64> = scn.id_v_pairs().into_iter().map(|(id, _)| id).collect();
    assert_eq!(baseline, source, "the baseline holds every row there was");
    assert_eq!(ops_under(kind, &out), [], "nothing changed since");
    scn.insert(3);
    scn.settle();
    scn.rig.run_ok();
    assert_eq!(ops_under(kind, &out), ops(&[(3, "insert")]));
    assert_eq!(
        delivered(kind, &out.join("snapshot")),
        source,
        "one baseline"
    );
}

/// The SCN of the redo a run from the Oracle position in the file `at` reads first.
fn redo_from(at: &Path) -> u64 {
    let text = std::fs::read_to_string(at).expect("a position");
    let position: serde_json::Value = serde_json::from_str(&text).expect("a JSON position");
    let scn = position["low_water"].as_str().expect("low_water");
    scn.parse().expect("an SCN")
}

/// A run after a run delivers the changes made since, an update of a delivered row among them, and nothing it delivered before; `validate` answers for the files of both.
fn a_resumed_stream_delivers_only_the_new_changes(kind: SourceType) {
    needs_stream::<()>(kind);
    let mut scn = own_position(kind, "resumed", 0, &|rig| rig);
    scn.rig.run_ok();
    let position = scn.rig.checkpoint();
    let anchored = if kind == SourceType::Oracle {
        redo_from(&position)
    } else {
        0
    };
    scn.insert(1);
    scn.insert(2);
    scn.settle();
    scn.rig.run_ok();
    let first = ops_under(kind, &scn.rig.out_dir());
    assert_eq!(first, ops(&[(1, "insert"), (2, "insert")]));
    if kind == SourceType::Oracle {
        assert!(redo_from(&position) > anchored, "a delivery moves it");
    }
    let out = scn.rig.resume_into_fresh_dest();
    scn.insert(3);
    scn.update(1);
    scn.settle();
    scn.rig.run_ok();
    assert_eq!(ops_under(kind, &out), ops(&[(1, "update"), (3, "insert")]));
    scn.insert(4);
    scn.settle();
    scn.rig.run_ok();
    let put_back = |files: &[(std::path::PathBuf, Vec<u8>)]| {
        for (path, bytes) in files {
            std::fs::write(path, bytes).expect("put a file back");
        }
    };
    scn.rig
        .validate_answers_for("take a new baseline", put_back);
}

/// A first run with nothing to read keeps the position it opened at, so the change made after it is delivered.
fn an_idle_first_run_keeps_its_position(kind: SourceType) {
    needs_stream::<()>(kind);
    let mut scn = own_position(kind, "idle_first", 0, &|rig| rig);
    scn.rig.run_ok();
    assert_eq!(ops_under(kind, &scn.rig.out_dir()), [], "nothing to read");
    let in_a_file = !matches!(kind, SourceType::Postgres | SourceType::Mssql);
    assert_eq!(scn.rig.checkpoint().exists(), in_a_file, "a position kept");
    scn.insert(1);
    scn.settle();
    let out = scn.rig.resume_into_fresh_dest();
    scn.rig.run_ok();
    assert_eq!(ops_under(kind, &out), ops(&[(1, "insert")]));
}

/// A run that dies with its parts written and nothing acknowledged is read again by the next one: the changes it owed, and only them.
fn a_crash_before_the_ack_is_read_again(kind: SourceType) {
    needs_stream::<()>(kind);
    let mut scn = own_position(kind, "before_ack", 0, &|rig| rig);
    scn.rig.run_ok();
    scn.insert(1);
    scn.settle();
    scn.rig.run_ok();
    scn.insert(2);
    scn.insert(3);
    scn.settle();
    let hook = CdcHook::AfterFlushBeforeAck.id();
    let crashed = scn.rig.run_with_env("RIVET_TEST_PANIC_AT", hook);
    let said = String::from_utf8_lossy(&crashed.stderr);
    let died = said.contains(&format!("injected crash at '{hook}'"));
    assert!(!crashed.status.success() && died, "{said}");
    let out = scn.rig.resume_into_fresh_dest();
    scn.rig.run_ok();
    let again = ops_under(kind, &out);
    let owed = ops(&[(2, "insert"), (3, "insert")]);
    assert_eq!(again, owed, "the un-acked changes are read again");
    assert_eq!(delivered(kind, &out), [2, 3], "read by the second reader");
}

/// A run stalled past its lease with a part written and not declared. Where another run delivered its changes meanwhile it stops with the lost lease, declares nothing, leaves no file and keeps the position; where nobody took the lease (`alone`) it goes on. An idle run then adds nothing.
fn a_stream_stalled_past_its_lease(kind: SourceType, alone: bool) {
    needs_stream::<PostgresState>(kind);
    let mut scn = stream(kind, "lost_lease", 0, &|rig| rig.cdc("rollover: 1"));
    let db = ScratchStateDb::new("cdc_lease_lost");
    let url = db.url();
    let state = [("RIVET_STATE_URL", url.as_str())];
    let run = |scn: &CdcScenario| {
        let ran = scn.rig.run_args_env(&[], &state);
        let said = String::from_utf8_lossy(&ran.stderr);
        assert!(ran.status.success(), "{said}");
    };
    run(&scn);
    scn.insert(1);
    scn.insert(2);
    scn.settle();
    let (held, is_held) = scn.rig.held_with_a_part_unacknowledged(400);
    let mut envs: Vec<(&str, &str)> = held.iter().map(|(k, v)| (*k, v.as_str())).collect();
    envs.extend([state[0], ("RIVET_STATE_LEASE_TTL_S", "3")]);
    let mut stalled = scn.rig.spawn_mid_run(&envs, is_held);
    let stopped = crate::common::Held::stop(stalled.id());
    std::thread::sleep(std::time::Duration::from_secs(8));
    if !alone {
        run(&scn);
    }
    drop(stopped);
    let status = std::process::Child::wait(&mut stalled).expect("reap the stalled run");
    let said = stalled.reaped_beside_a_delivery(status);
    let said = String::from_utf8_lossy(&said.stderr).into_owned();
    let lost = said.contains("RIVET_STATE_RUN_LEASE_LOST");
    let ends = if alone { 0 } else { 2 };
    assert_eq!((status.code(), lost), (Some(ends), !alone), "{said}");
    let out = scn.rig.out_dir();
    assert_eq!(
        on_disk(&out).len(),
        2,
        "the parts of the run that delivered"
    );
    run(&scn);
    assert_eq!(delivered(kind, &out), [1, 2], "every change once");
}

/// [`a_stream_stalled_past_its_lease`] while another run delivers.
fn a_stream_that_lost_its_lease_stops(kind: SourceType) {
    a_stream_stalled_past_its_lease(kind, false);
}

/// [`a_stream_stalled_past_its_lease`] with no other run.
fn a_stream_whose_lease_nobody_took_goes_on(kind: SourceType) {
    a_stream_stalled_past_its_lease(kind, true);
}

/// A bounded run ends at the position the source had when it opened though rows keep coming, and the next run delivers the rest; a row written once the run is open, with no other behind it, is delivered once.
fn a_bounded_run_ends_while_rows_keep_coming(kind: SourceType) {
    needs_stream::<()>(kind);
    let mut scn = own_position(kind, "bounded", 0, &|rig| {
        if kind == SourceType::Mssql {
            rig.cdc("until_current: true")
        } else {
            rig
        }
    });
    let out = scn.rig.out_dir();
    scn.rig.run_ok();
    let backlog: Vec<i64> = (1..=30).collect();
    scn.insert_together(&backlog);
    scn.settle();
    let cfg = scn.rig.config_path();
    let limit = std::time::Duration::from_secs(120);
    let run = std::thread::spawn(move || run_rivet_bounded(&cfg, limit));
    let mut next = 10_000;
    while !run.is_finished() {
        scn.insert(next);
        next += 1;
    }
    assert!(run.join().unwrap().is_some(), "the run chased the writer");
    let first: BTreeSet<i64> = delivered(kind, &out).into_iter().collect();
    assert!(backlog.iter().all(|id| first.contains(id)), "{first:?}");
    scn.settle();
    scn.rig.run_ok();
    let got: BTreeSet<i64> = delivered(kind, &out).into_iter().collect();
    let source: BTreeSet<i64> = scn.id_v_pairs().into_iter().map(|(id, _)| id).collect();
    assert!(source.len() > backlog.len(), "rows came during the run");
    assert_eq!(got, source, "the two runs deliver every row");

    let out = scn.rig.resume_into_fresh_dest();
    scn.insert(50_000);
    scn.settle();
    let rig = scn.rig.twin();
    let run = crate::live_cdc_column_grants::run_parked_at(&rig, "cdc_after_open", 3000, || {
        scn.insert(50_001);
    });
    assert!(run.status.success(), "{run:?}");
    scn.settle();
    scn.rig.run_ok();
    assert_eq!(
        delivered(kind, &out),
        [50_000, 50_001],
        "the row written while the run was open arrives once"
    );
}

/// The first run of a stream and the one after it open the run's own connection and the stream's, and on MongoDB the driver's pool of up to six.
fn a_steady_run_opens_no_extra_connection(kind: SourceType) {
    needs_stream::<()>(kind);
    let mut scn = own_position(kind, "steady", 0, &|rig| rig);
    let (rig, forward) = scn.rig.behind_a_forward();
    scn.rig = rig;
    let opened = scn.connections_of_two_runs(&forward);
    let least = if kind == SourceType::Postgres { 2 } else { 1 };
    let most = if kind == SourceType::Mongo { 3 } else { 2 };
    let allowed = least..=most;
    let within = opened.iter().all(|n| allowed.contains(n));
    assert!(within, "{kind:?} opened {opened:?}");
    if kind == SourceType::Oracle {
        let asked = forward.sent_count("SELECT 1 INTO n FROM session_privs");
        assert!(asked > 0, "a run asks for its rights by the probe");
        let listed = forward.sent_count("SELECT object_name FROM all_objects");
        assert_eq!(listed, 0, "the rights were listed");
    }
}

/// The changes one transaction made to one row replay in the order they were made: SQL engines give them one `__pos` and count `__seq`, MongoDB gives each its own `__pos` and the document as it is when read.
fn the_changes_of_one_transaction_keep_their_order(kind: SourceType) {
    needs_stream::<()>(kind);
    const N: i64 = 200;
    let mut scn = own_position(kind, "one_tx", 0, &|rig| rig);
    scn.rig.run_ok();
    scn.insert(1);
    scn.settle();
    scn.rig.run_ok();
    let out = scn.rig.resume_into_fresh_dest();
    scn.set_in_one_transaction(1, 2..=N);
    scn.settle();
    scn.rig.run_ok();
    let mut changes: Vec<(String, i64, i64)> = if kind == SourceType::Mongo {
        let v = |document: &str| -> i64 {
            let document: serde_json::Value = serde_json::from_str(document).expect("a document");
            document["v"].as_str().expect("v").parse().expect("v")
        };
        let read = read_mongo_cdc_changes(&out).into_iter();
        read.map(|c| (c.pos, c.seq, v(&c.document))).collect()
    } else {
        let read = read_cdc_changes(&out).into_iter();
        read.map(|c| (c.pos, c.seq, c.v)).collect()
    };
    changes.sort();
    let values: Vec<i64> = changes.iter().map(|(_, _, v)| *v).collect();
    let made: Vec<i64> = (2..=N).collect();
    let positions: BTreeSet<&String> = changes.iter().map(|(pos, _, _)| pos).collect();
    let seqs: Vec<i64> = changes.iter().map(|(_, seq, _)| *seq).collect();
    if kind == SourceType::Mongo {
        assert_eq!(positions.len(), made.len(), "each change has its own");
        assert_eq!(values.last(), made.last(), "the last write replays last");
    } else {
        assert_eq!(values, made, "replayed in order");
        assert_eq!(positions.len(), 1, "one commit, one position");
        assert_eq!(seqs, (0..N - 1).collect::<Vec<i64>>());
    }
}

/// The log a stream has not read yet goes away before its first changes run: refused twice with the re-baseline remedy, which delivers every row the source holds.
fn a_log_gone_before_it_is_read_is_refused(kind: SourceType) {
    if kind == SourceType::Mongo {
        needs::<()>();
        return crate::live_operator_contract::mongo_oplog_rolled_past_the_checkpoint(false);
    }
    needs_stream::<()>(kind);
    let shape = |rig: Rig| rig.cdc_line("initial: snapshot");
    let mut scn = own_position(kind, "log_gone", 2, &shape);
    scn.rig.run_ok();
    scn.insert(3);
    scn.update(1);
    scn.settle();
    let cause = scn.lose_the_unread_log();
    let refused = |scn: &CdcScenario| {
        let said = scn.rig.run_expect_fail();
        assert!(said.contains(cause), "names what is gone:\n{said}");
        assert!(said.contains(REBASELINE_REMEDY), "{said}");
    };
    refused(&scn);
    refused(&scn);
    let out = scn.rig.out_dir();
    assert_eq!(ops_under(kind, &out), [], "a refused run declares nothing");
    follow_rebaseline_remedy(&mut scn.rig, true);
    let baseline = dir_parquet_id_set(&scn.rig.out_dir().join("snapshot"));
    assert_eq!(baseline, source_ids(&mut scn), "every row is delivered");
}

/// The ids the source holds.
fn source_ids(scn: &mut CdcScenario) -> BTreeSet<i64> {
    scn.id_v_pairs().into_iter().map(|(id, _)| id).collect()
}

/// A column added between two runs is absent from the first run's files and delivered with its value by the second.
fn a_column_added_between_runs_is_delivered(kind: SourceType) {
    needs_stream::<()>(kind);
    let mut scn = own_position(kind, "added", 0, &|rig| rig);
    scn.rig.run_ok();
    scn.insert(1);
    scn.settle();
    scn.rig.run_ok();
    let (key, added) = (scn.pk(), if scn.pk() == "ID" { "W" } else { "w" });
    let before = scn.rig.out_dir();
    let names = if kind == SourceType::Mongo {
        read_mongo_cdc_changes(&before).remove(0).document
    } else {
        assert_eq!(ops_under(kind, &before), ops(&[(1, "insert")]));
        dir_parquet_has_column(&before, added).to_string()
    };
    assert!(names != "true" && !names.contains("\"w\""), "{names}");
    scn.insert_with_an_added_column(2, 7);
    let out = scn.rig.resume_into_fresh_dest();
    scn.settle();
    scn.rig.run_ok();
    assert_eq!(ops_under(kind, &out), ops(&[(2, "insert")]));
    let field = format!("document.{added}");
    let column = if kind == SourceType::Mongo {
        &field
    } else {
        added
    };
    let landed = Warehouse::declared_pairs(&out, key, column, false);
    assert_eq!(landed, [(2, 7)], "the added column's value");
    if kind == SourceType::Mssql {
        crate::live_cdc_mssql::a_legacy_lob_delete_is_refused_and_its_remedy_delivers();
    }
}

/// `table:` pointed at a second table over the first one's baseline is refused, and pointed back the stream goes on.
fn a_table_switched_over_a_baseline_is_refused(kind: SourceType) {
    needs_stream::<()>(kind);
    let mut pair = ["a", "b"].map(|x| {
        let label = format!("switch_{x}");
        own_position(kind, &label, 0, &|rig| rig)
    });
    let names = [0, 1].map(|i| pair[i].rig.cdc_table().to_string());
    let instances = [0, 1].map(|i| format!("dbo_{}", pair[i].table));
    let spare = own_position(kind, "switch_c", 0, &|rig| rig);
    let rig = std::mem::replace(&mut pair[0].rig, spare.rig);
    a_table_switched_over_a_baseline_is_refused_and_switched_back_continues(
        rig,
        [&names[0], &names[1]],
        &|rig, table| {
            let rig = rig.repoint(table);
            if kind == SourceType::Mssql {
                rig.capture_instance(&instances[usize::from(table == names[1])])
            } else {
                rig
            }
        },
        &mut |table, op| {
            let mongo = kind == SourceType::Mongo;
            let scn = &mut pair[usize::from(!mongo && table == names[1])];
            if mongo {
                scn.table = table.to_string();
            }
            match op {
                Churn::Insert(id) => scn.insert(id),
                Churn::Update(id) => scn.update(id),
                Churn::Delete(id) => scn.delete(id),
            }
            scn.settle();
        },
    );
}

/// Rows a stream lost are named by a refusal, on PostgreSQL by a warning, and the re-baseline it prints delivers every row the source holds.
fn the_rebaseline_remedy_delivers_what_was_lost(kind: SourceType) {
    needs_stream::<()>(kind);
    let baselined = kind == SourceType::Mysql;
    let mut scn = own_position(kind, "rebased", 0, &|rig| {
        if baselined {
            rig.cdc_line("initial: snapshot")
        } else {
            rig
        }
    });
    scn.rig.run_ok();
    match kind {
        SourceType::Mongo => {
            let mut scn = crate::live_cdc::missing_checkpoint_remedy_rebaselines(scn);
            let baseline = delivered(kind, &scn.rig.out_dir().join("snapshot"));
            assert_eq!(baseline, [1, 2], "every row is delivered");
            assert_eq!(source_ids(&mut scn), [1, 2].into());
            return;
        }
        SourceType::Postgres => {
            scn.insert(1);
            scn.rig.run_ok();
            scn.lose_the_unread_log();
            scn.insert(2);
            let said = scn.rig.run_ok_capture_known_defect(
                "undelivered rows",
                "known defect: a PostgreSQL slot dropped under a stream with no checkpoint or baseline \
                 is re-created with only a warning, so the row written in the gap is lost until the \
                 warning's re-baseline runs",
            );
            let made = format!("pg cdc: creating replication slot '{}'", scn.slot());
            assert!(said.contains(&made), "{said}");
            assert!(said.contains(REBASELINE_REMEDY), "{said}");
        }
        SourceType::Mysql => {
            scn.insert(1);
            scn.rig.run_ok();
            std::fs::remove_file(scn.rig.checkpoint()).expect("the checkpoint the run wrote");
            scn.insert(2);
            let said = scn.rig.run_expect_fail();
            let cause = "is missing but prior-run evidence exists";
            assert!(said.contains(cause), "{said}");
            assert!(said.contains(REBASELINE_REMEDY), "{said}");
        }
        SourceType::Mssql => {
            scn.insert(1);
            scn.settle();
            scn.rig.run_ok();
            scn.insert(2);
            scn.insert(3);
            scn.settle();
            let cause = scn.lose_the_unread_log();
            let gap = Refused::by_code("RIVET_SOURCE_CDC_LOG_GAP", 5);
            crate::live_cdc_mssql::assert_refused_alike(&scn.rig, gap);
            let said = scn.rig.run_expect_fail();
            assert!(said.contains(cause), "{said}");
            assert!(said.contains(REBASELINE_REMEDY), "{said}");
        }
        #[cfg(feature = "oracle")]
        SourceType::Oracle => {
            scn.insert(1);
            scn.rig.run_ok();
            scn.truncate();
            scn.insert(2);
            let out = scn.rig.out_dir();
            assert_eq!(ops_under(kind, &out), ops(&[(1, "insert")]));
            crate::live_cdc_oracledb::expect_truncate_refusal(
                &scn.rig,
                &out,
                &scn.table,
                "the run after the truncate",
            );
        }
        #[cfg(not(feature = "oracle"))]
        SourceType::Oracle => unreachable!("this build has no Oracle source"),
    }
    follow_rebaseline_remedy(&mut scn.rig, baselined);
    let baseline = dir_parquet_id_set(&scn.rig.out_dir().join("snapshot"));
    assert_eq!(baseline, source_ids(&mut scn), "every row is delivered");
}

/// An update arrives with the row as it is after it, a delete with its key; the typed columns of each engine are graded against a batch export.
fn an_update_and_a_delete_carry_the_row(kind: SourceType) {
    needs_stream::<()>(kind);
    let mut scn = own_position(kind, "updel", 2, &|rig| rig);
    scn.rig.run_ok();
    let out = scn.rig.resume_into_fresh_dest();
    scn.update(1);
    scn.delete(2);
    scn.settle();
    scn.rig.run_ok();
    let made = ops(&[(1, "update"), (2, "delete")]);
    let (value, first) = if kind == SourceType::Mongo {
        let update = read_mongo_cdc_changes(&out).remove(0);
        (update.document.contains("\"99\""), ops_under(kind, &out))
    } else {
        let read = read_cdc_changes(&out);
        let update = read.iter().find(|c| c.op == "update").expect("an update");
        (update.v == 99, ops_under(kind, &out))
    };
    assert!(value, "the update carries the row after it");
    let made_since: Vec<_> = first.into_iter().filter(|(_, op)| op != "insert").collect();
    assert_eq!(made_since, made);
    match kind {
        SourceType::Postgres => crate::live_cdc::typed_columns_of_an_update_and_a_delete_pg(),
        SourceType::Mysql => crate::live_cdc::typed_columns_of_an_update_and_a_delete_mysql(),
        SourceType::Mssql => crate::live_cdc_mssql::typed_columns_of_an_update_and_a_delete(),
        #[cfg(feature = "oracle")]
        SourceType::Oracle => crate::live_cdc_oracledb::typed_columns_of_an_update_and_a_delete(),
        #[cfg(not(feature = "oracle"))]
        SourceType::Oracle => unreachable!("this build has no Oracle source"),
        SourceType::Mongo => {}
    }
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn postgres_cdc_log_gone_before_the_first_changes_run_is_refused() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_log_gone_before_it_is_read_is_refused(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_cdc_log_gone_before_the_first_changes_run_is_refused() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_log_gone_before_it_is_read_is_refused(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mssql_cdc_log_gone_before_the_first_changes_run_is_refused() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_log_gone_before_it_is_read_is_refused(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_log_gone_before_the_first_changes_run_is_refused() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_log_gone_before_it_is_read_is_refused(SourceType::Oracle)
}

#[test]
#[ignore = "live+gate-only: docker (a throwaway mongo replica set, `mongosh` in the image)"]
fn mongo_cdc_log_gone_before_the_first_changes_run_is_refused() {
    let _driven = Driven::gate_only(SourceType::Mongo);
    a_log_gone_before_it_is_read_is_refused(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn postgres_cdc_initial_snapshot_covers_preexisting_rows() {
    let _driven = Driven::stack(SourceType::Postgres);
    the_rows_before_the_stream_come_first(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_cdc_initial_snapshot_covers_preexisting_rows() {
    let _driven = Driven::stack(SourceType::Mysql);
    the_rows_before_the_stream_come_first(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mssql_cdc_initial_snapshot_covers_preexisting_rows() {
    let _driven = Driven::stack(SourceType::Mssql);
    the_rows_before_the_stream_come_first(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_initial_snapshot_covers_preexisting_rows() {
    let _driven = Driven::stack(SourceType::Oracle);
    the_rows_before_the_stream_come_first(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mongo_cdc_initial_snapshot_covers_preexisting_rows() {
    let _driven = Driven::stack(SourceType::Mongo);
    the_rows_before_the_stream_come_first(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn postgres_cdc_resume_captures_only_new_changes() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_resumed_stream_delivers_only_the_new_changes(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_cdc_resume_captures_only_new_changes() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_resumed_stream_delivers_only_the_new_changes(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mssql_cdc_resume_captures_only_new_changes() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_resumed_stream_delivers_only_the_new_changes(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_resume_captures_only_new_changes() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_resumed_stream_delivers_only_the_new_changes(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mongo_cdc_resume_captures_only_new_changes() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_resumed_stream_delivers_only_the_new_changes(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn postgres_cdc_update_and_delete_carry_the_row() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_update_and_a_delete_carry_the_row(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_cdc_update_and_delete_carry_the_row() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_update_and_a_delete_carry_the_row(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mssql_cdc_update_and_delete_carry_the_row() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_update_and_a_delete_carry_the_row(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_update_and_delete_carry_the_row() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_update_and_a_delete_carry_the_row(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mongo_cdc_update_and_delete_carry_the_row() {
    let _driven = Driven::stack(SourceType::Mongo);
    an_update_and_a_delete_carry_the_row(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn postgres_cdc_idle_first_run_then_change_is_captured() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_idle_first_run_keeps_its_position(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_cdc_idle_first_run_then_change_is_captured() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_idle_first_run_keeps_its_position(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mssql_cdc_idle_first_run_then_change_is_captured() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_idle_first_run_keeps_its_position(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_idle_first_run_then_change_is_captured() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_idle_first_run_keeps_its_position(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mongo_cdc_idle_first_run_then_change_is_captured() {
    let _driven = Driven::stack(SourceType::Mongo);
    an_idle_first_run_keeps_its_position(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn postgres_cdc_crash_before_the_ack_is_reread_on_resume() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_crash_before_the_ack_is_read_again(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_cdc_crash_before_the_ack_is_reread_on_resume() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_crash_before_the_ack_is_read_again(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mssql_cdc_crash_before_the_ack_is_reread_on_resume() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_crash_before_the_ack_is_read_again(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_crash_before_the_ack_is_reread_on_resume() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_crash_before_the_ack_is_read_again(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mongo_cdc_crash_before_the_ack_is_reread_on_resume() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_crash_before_the_ack_is_read_again(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn postgres_cdc_that_lost_its_lease_stops() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_stream_that_lost_its_lease_stops(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_cdc_that_lost_its_lease_stops() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_stream_that_lost_its_lease_stops(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mssql_cdc_that_lost_its_lease_stops() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_stream_that_lost_its_lease_stops(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_that_lost_its_lease_stops() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_stream_that_lost_its_lease_stops(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mongo_cdc_that_lost_its_lease_stops() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_stream_that_lost_its_lease_stops(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn postgres_cdc_whose_lease_nobody_took_goes_on() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_stream_whose_lease_nobody_took_goes_on(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_cdc_whose_lease_nobody_took_goes_on() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_stream_whose_lease_nobody_took_goes_on(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mssql_cdc_whose_lease_nobody_took_goes_on() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_stream_whose_lease_nobody_took_goes_on(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_whose_lease_nobody_took_goes_on() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_stream_whose_lease_nobody_took_goes_on(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mongo_cdc_whose_lease_nobody_took_goes_on() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_stream_whose_lease_nobody_took_goes_on(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn postgres_cdc_delivers_a_column_added_to_the_source() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_column_added_between_runs_is_delivered(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_cdc_delivers_a_column_added_to_the_source() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_column_added_between_runs_is_delivered(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mssql_cdc_delivers_a_column_added_to_the_source() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_column_added_between_runs_is_delivered(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_delivers_a_column_added_to_the_source() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_column_added_between_runs_is_delivered(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mongo_cdc_delivers_a_column_added_to_the_source() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_column_added_between_runs_is_delivered(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn postgres_cdc_orders_the_changes_of_one_transaction() {
    let _driven = Driven::stack(SourceType::Postgres);
    the_changes_of_one_transaction_keep_their_order(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_cdc_orders_the_changes_of_one_transaction() {
    let _driven = Driven::stack(SourceType::Mysql);
    the_changes_of_one_transaction_keep_their_order(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mssql_cdc_orders_the_changes_of_one_transaction() {
    let _driven = Driven::stack(SourceType::Mssql);
    the_changes_of_one_transaction_keep_their_order(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_orders_the_changes_of_one_transaction() {
    let _driven = Driven::stack(SourceType::Oracle);
    the_changes_of_one_transaction_keep_their_order(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mongo_cdc_orders_the_changes_of_one_transaction() {
    let _driven = Driven::stack(SourceType::Mongo);
    the_changes_of_one_transaction_keep_their_order(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn postgres_cdc_until_current_open_bound_two_runs_lose_nothing() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_bounded_run_ends_while_rows_keep_coming(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_cdc_until_current_open_bound_two_runs_lose_nothing() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_bounded_run_ends_while_rows_keep_coming(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mssql_cdc_until_current_open_bound_two_runs_lose_nothing() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_bounded_run_ends_while_rows_keep_coming(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_until_current_open_bound_two_runs_lose_nothing() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_bounded_run_ends_while_rows_keep_coming(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mongo_cdc_until_current_open_bound_two_runs_lose_nothing() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_bounded_run_ends_while_rows_keep_coming(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn postgres_cdc_rebaseline_remedy_recovers_the_lost_rows() {
    let _driven = Driven::stack(SourceType::Postgres);
    the_rebaseline_remedy_delivers_what_was_lost(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_cdc_rebaseline_remedy_recovers_the_lost_rows() {
    let _driven = Driven::stack(SourceType::Mysql);
    the_rebaseline_remedy_delivers_what_was_lost(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mssql_cdc_rebaseline_remedy_recovers_the_lost_rows() {
    let _driven = Driven::stack(SourceType::Mssql);
    the_rebaseline_remedy_delivers_what_was_lost(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_rebaseline_remedy_recovers_the_lost_rows() {
    let _driven = Driven::stack(SourceType::Oracle);
    the_rebaseline_remedy_delivers_what_was_lost(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mongo_cdc_rebaseline_remedy_recovers_the_lost_rows() {
    let _driven = Driven::stack(SourceType::Mongo);
    the_rebaseline_remedy_delivers_what_was_lost(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn postgres_cdc_table_switched_over_a_baseline_is_refused_then_continues() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_table_switched_over_a_baseline_is_refused(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_cdc_table_switched_over_a_baseline_is_refused_then_continues() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_table_switched_over_a_baseline_is_refused(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mssql_cdc_table_switched_over_a_baseline_is_refused_then_continues() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_table_switched_over_a_baseline_is_refused(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_table_switched_over_a_baseline_is_refused_then_continues() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_table_switched_over_a_baseline_is_refused(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mongo_cdc_table_switched_over_a_baseline_is_refused_then_continues() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_table_switched_over_a_baseline_is_refused(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn postgres_cdc_steady_state_run_opens_no_extra_source_connection() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_steady_run_opens_no_extra_connection(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_cdc_steady_state_run_opens_no_extra_source_connection() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_steady_run_opens_no_extra_connection(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mssql_cdc_steady_state_run_opens_no_extra_source_connection() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_steady_run_opens_no_extra_connection(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_steady_state_run_opens_no_extra_source_connection() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_steady_run_opens_no_extra_connection(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mongo_cdc_steady_state_run_opens_no_extra_source_connection() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_steady_run_opens_no_extra_connection(SourceType::Mongo)
}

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

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_held_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_cdc_stream(SourceType::Postgres, CdcDrill::Held)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_held_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_cdc_stream(SourceType::Mysql, CdcDrill::Held)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_held_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_cdc_stream(SourceType::Mssql, CdcDrill::Held)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_held_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_cdc_stream(SourceType::Oracle, CdcDrill::Held)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_axis_held_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_cdc_stream(SourceType::Mongo, CdcDrill::Held)
}

// @generated end
