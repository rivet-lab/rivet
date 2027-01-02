//! Every flag of the `rivet cdc` command on every engine that reads it (docs/cdc-cli-surface-matrix.yaml).

use crate::common::need::*;
use crate::common::position;
use crate::common::*;
use rivet::config::SourceType;
use rivet_scenarios::cdc_flag::{CdcCommand, CdcFlag};

/// A fresh `--output` directory the rig oracle can read, as `(path, its text)`.
fn shared_out(label: &str) -> (std::path::PathBuf, String) {
    let (host, _) = live_shared_workdir(&unique_name(label));
    let text = host.to_str().expect("utf-8 path").to_string();
    (host, text)
}

/// A stream driven by `rivet cdc` alone, and every flag its command lines held.
struct Driver {
    scn: CdcScenario,
    said: Vec<String>,
}

impl Driver {
    /// An empty `(id, v)` table of `kind`, its stream not anchored yet.
    fn new(kind: SourceType, label: &str) -> Self {
        let scn = CdcScenario::seeded(kind, label, 0, &|rig, _| {
            let table = format!("dbo.{}", rig.cdc_table());
            if kind == SourceType::Mssql {
                rig.repoint(&table)
            } else if kind == SourceType::Postgres {
                rig.relative_checkpoint("cdc.ckpt")
            } else {
                rig
            }
        });
        let said = Vec::new();
        Self { scn, said }
    }

    /// The command line of one run: the stream's own flags, then `extra`.
    fn argv(&mut self, extra: &[&str]) -> Vec<String> {
        let mut argv = self.scn.rig.cdc_cli_argv(true);
        argv.extend(extra.iter().map(|a| a.to_string()));
        self.said.extend(argv.iter().cloned());
        argv
    }

    /// One drain that exits 0, graded by the rig oracle.
    fn drain(&mut self, extra: &[&str]) {
        self.argv(extra);
        self.scn.rig.cli_cdc(true, None, extra, &[]);
    }

    /// One drain whose URL comes through `form` in place of `--source`.
    fn drain_from(&mut self, form: &[&str], extra: &[&str], envs: &[(&str, &str)]) {
        self.said.extend(form.iter().map(|a| a.to_string()));
        self.scn.rig.cli_cdc(true, Some(form), extra, envs);
    }

    /// What one run refused with `extra` says.
    fn refused(&mut self, extra: &[&str]) -> String {
        let argv = self.argv(extra);
        let out = run_rivet(&argv.iter().map(String::as_str).collect::<Vec<_>>());
        let err = String::from_utf8_lossy(&out.stderr).into_owned();
        assert!(!out.status.success(), "{extra:?} must be refused:\n{err}");
        err
    }

    /// The value the stream's own command line gives `flag`.
    fn value_of(&self, flag: CdcFlag) -> String {
        let argv = self.scn.rig.cdc_cli_argv(true);
        let at = argv.iter().position(|a| a == flag.name());
        argv[at.unwrap_or_else(|| panic!("no {}", flag.name())) + 1].clone()
    }
}

/// The live cell of `command` on `kind`: its behaviour, and that each flag it stands for was in a command line.
fn a_cdc_command(kind: SourceType, command: CdcCommand) {
    needs_stream::<()>(kind);
    let said = match command {
        CdcCommand::SourceForms => each_source_form_resolves_the_stream(kind),
        CdcCommand::CappedCsv => a_capped_csv_drain_defers_the_rest(kind),
        CdcCommand::OwnOption => the_own_option_names_the_stream(kind),
    };
    for flag in CdcFlag::graded_by(command, kind) {
        let held = said.iter().any(|a| a == flag.name());
        assert!(held, "no command line held {}", flag.name());
    }
}

/// Each source form reads the stream `--source` names: one new change per form, one row declared for it; two forms at once are refused.
fn each_source_form_resolves_the_stream(kind: SourceType) -> Vec<String> {
    const VAR: &str = "RIVET_TEST_CDC_CLI_SURFACE_URL";
    let mut d = Driver::new(kind, "cli_src");
    let url = d.scn.rig.cdc_source_url().to_string();
    let keep = tempfile::tempdir().unwrap();
    let url_file = keep.path().join("url.txt");
    std::fs::write(&url_file, &url).unwrap();
    let url_file = url_file.to_str().unwrap();

    let (host, out) = shared_out("cli_src_anchor");
    d.drain(&["--output", &out]);
    assert_eq!(
        dir_manifest_copy_total_rows(&host),
        0,
        "fixture: nothing changed before the anchor run"
    );
    let forms = [
        ([CdcFlag::Source.name(), &url], vec![]),
        ([CdcFlag::SourceEnv.name(), VAR], vec![(VAR, url.as_str())]),
        ([CdcFlag::SourceFile.name(), url_file], vec![]),
    ];
    for (id, (form, envs)) in (1..).zip(forms) {
        d.scn.insert(id);
        d.scn.settle();
        let (host, out) = shared_out("cli_src");
        d.drain_from(&form, &["--output", &out], &envs);
        assert_eq!(
            dir_manifest_copy_total_rows(&host),
            1,
            "`{}` must read the same stream and deliver only the change made since the last drain",
            form[0]
        );
    }
    let both = d.refused(&[CdcFlag::SourceFile.name(), url_file]);
    assert!(both.contains("cannot be used with"), "{both}");
    d.said
}

/// Commits of one, two and one rows under `--max-events 2 --rollover 1`: the first two commits now, a part each (MongoDB: the first two changes), the rest on the following drain.
fn a_capped_csv_drain_defers_the_rest(kind: SourceType) -> Vec<String> {
    let mut d = Driver::new(kind, "cli_csv");
    let (host, out) = shared_out("cli_csv");
    let sink = ["--output", out.as_str(), "--format", "csv"];
    d.drain(&sink);
    assert_eq!(
        dir_manifest_copy_total_rows(&host),
        0,
        "fixture: nothing changed before the anchor run"
    );
    d.scn.insert(1);
    d.scn.insert_together(&[2, 3]);
    d.scn.insert(4);
    d.scn.settle();
    let mut capped = sink.to_vec();
    capped.extend(["--max-events", "2", "--rollover", "1"]);
    if kind == SourceType::Oracle {
        let err = d.refused(&[&sink[..], &["--stream"]].concat());
        assert!(
            err.contains("Oracle CDC is always a bounded drain"),
            "{err}"
        );
    } else {
        capped.push("--stream");
    }
    d.drain(&capped);
    let at_the_cap = if kind == SourceType::Mongo { 2 } else { 3 };
    assert_eq!(
        dir_manifest_copy_total_rows(&host),
        at_the_cap,
        "a cap of 2 reached inside the second commit stops the drain after that commit (MongoDB: at the change, each has a resume token)"
    );
    let parts = files_with_extension(&host, "csv");
    assert_eq!(
        parts.len(),
        2,
        "`--rollover 1` cuts a part per commit: {parts:?}"
    );
    assert!(
        files_with_extension(&host, "parquet").is_empty(),
        "`--format csv` writes no parquet"
    );
    d.drain(&sink);
    assert_eq!(
        dir_manifest_copy_total_rows(&host),
        4,
        "what the cap left arrives on the following drain"
    );
    d.said
}

/// The option of `kind`'s own stream decides what a drain reads.
fn the_own_option_names_the_stream(kind: SourceType) -> Vec<String> {
    let mut d = Driver::new(kind, "cli_own");
    match kind {
        SourceType::Postgres => a_dropped_slot_is_refused_by_the_checkpoint(&mut d),
        SourceType::Mysql => a_second_dump_under_one_server_id_ends_the_first(&mut d),
        SourceType::Mssql => a_capture_instance_no_table_has_is_refused(&mut d),
        SourceType::Mongo | SourceType::Oracle => panic!("{kind:?}: no option of its own"),
    }
    d.said
}

/// PostgreSQL anchors on the slot; `--checkpoint` is the prior-run evidence that turns a dropped slot into a refusal instead of a fresh anchor.
fn a_dropped_slot_is_refused_by_the_checkpoint(d: &mut Driver) {
    let (host, out) = shared_out("cli_ckpt");
    let sink = ["--output", out.as_str()];
    d.drain(&sink);
    d.scn.insert(1);
    d.drain(&sink);
    assert_eq!(cdc_id_ops(&host), vec![(1, "insert".to_string())]);
    let ckpt = d.scn.rig.checkpoint();
    assert!(
        position::kept(&ckpt).is_some(),
        "`--checkpoint` must write the file it names: {}",
        ckpt.display()
    );
    let slot = d.value_of(CdcFlag::Slot);
    d.scn
        .sql(&format!("SELECT pg_drop_replication_slot('{slot}')"));
    d.scn.insert(2);
    let err = d.refused(&sink);
    assert!(
        err.contains("is missing but a position from a prior run is on record"),
        "a dropped slot with a checkpoint file must be refused, not re-anchored past id 2:\n{err}"
    );
    assert_eq!(
        cdc_id_ops(&host),
        vec![(1, "insert".to_string())],
        "the refused drain delivers nothing"
    );
}

/// SQL Server reads the instance `--capture-instance` names, never one it finds by the table's name.
fn a_capture_instance_no_table_has_is_refused(d: &mut Driver) {
    let (host, out) = shared_out("cli_ci");
    let sink = ["--output", out.as_str()];
    d.drain(&sink);
    d.scn.insert(1);
    d.scn.settle();
    let instance = d.value_of(CdcFlag::CaptureInstance);
    let argv = d.argv(&sink);
    let wrong: Vec<String> = argv
        .iter()
        .map(|a| a.replace(&instance, "dbo_no_such_instance"))
        .collect();
    let refused = run_rivet(&wrong.iter().map(String::as_str).collect::<Vec<_>>());
    let err = String::from_utf8_lossy(&refused.stderr);
    assert!(
        !refused.status.success() && err.contains("dbo_no_such_instance"),
        "an instance no table has must be refused by its name:\n{err}"
    );
    d.drain(&sink);
    assert_eq!(cdc_id_ops(&host), vec![(1, "insert".to_string())]);
}

/// A `rivet cdc --stream` left running, its output in a file; killed when dropped.
struct Dump {
    child: std::process::Child,
    said: tempfile::NamedTempFile,
}

impl Drop for Dump {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Dump {
    /// Start `argv` with its stdout and stderr in one file.
    fn start(argv: &[String]) -> Self {
        let said = tempfile::NamedTempFile::new().expect("a file for the output");
        let to = || said.reopen().expect("reopen the output file");
        let mut cmd = rivet_command(argv, &[]);
        cmd.stdout(to()).stderr(to());
        let child = cmd.spawn().expect("spawn rivet binary");
        Self { child, said }
    }

    /// Everything printed so far.
    fn text(&self) -> String {
        std::fs::read_to_string(self.said.path()).expect("read the output file")
    }

    /// Wait until `done` holds, for at most a minute.
    fn wait_for(&mut self, what: &str, done: impl Fn(&mut Self) -> bool) {
        let start = std::time::Instant::now();
        while !done(self) {
            assert!(
                start.elapsed().as_secs() < 60,
                "{what}: not within a minute:\n{}",
                self.text()
            );
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
    }
}

/// MySQL ends a binlog dump when another registers under its `server_id`: a running stream survives a drain under another id and not one under its own.
fn a_second_dump_under_one_server_id_ends_the_first(d: &mut Driver) {
    let id = d.value_of(CdcFlag::ServerId);
    let other = (id.parse::<u32>().expect("a number") ^ 1).to_string();
    let url = d.scn.rig.cdc_source_url().to_string();
    let table = d.scn.table.clone();
    let beside = |id: &str| {
        let argv = [
            "cdc",
            "--source",
            &url,
            "--table",
            &table,
            "--server-id",
            id,
        ];
        let ceiling = std::time::Duration::from_secs(60);
        run_rivet_args_bounded_env(&argv, &[], ceiling).expect("a bounded drain ends");
    };
    d.drain(&[]);
    let argv = d.argv(&["--stream"]);
    let mut dump = Dump::start(&argv);
    for (row, seen, neighbour) in [(1, 1, Some(&other)), (2, 2, None)] {
        d.scn.insert(row);
        dump.wait_for("the stream delivers the row", |dump| {
            dump.text().matches(&table).count() >= seen
        });
        if let Some(id) = neighbour {
            beside(id);
        }
    }
    beside(&id);
    dump.wait_for("the first dump ends", |dump| {
        dump.child.try_wait().expect("try_wait rivet").is_some()
    });
    let text = dump.text();
    assert!(
        text.contains("same server_uuid/server_id as this replica"),
        "the server must have ended the first dump:\n{text}"
    );
}

/// `--rollover 1` over a slot rivet reads with its text parser: the pending commits must still be delivered.
#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_cdc_cli_rollover_1_delivers_the_pending_changes() {
    let (_postgres_cdc, _duckdb) = needs::<(PostgresCdc, DuckDb)>();
    let mut s = CdcScenario::pg_with("cli_roll1", "id BIGINT PRIMARY KEY, v BIGINT", |r, _| {
        r.relative_checkpoint("cdc.ckpt")
    })
    .on_text_slot();
    let (host, out) = shared_out("cli_roll1");
    let sink = ["--output", out.as_str(), "--rollover", "1"];
    s.rig.cli_cdc(true, None, &sink, &[]);
    for id in 1..=3 {
        s.insert(id);
    }
    let capped = [&sink[..], &["--max-events", "2"]].concat();
    s.rig.cli_cdc(true, None, &capped, &[]);
    assert_eq!(dir_manifest_copy_total_rows(&host), 2);
    s.rig.cli_cdc(true, None, &sink, &[]);
    let mut delivered = duckdb_dir_parquet_ids(&host);
    delivered.sort_unstable();
    assert_eq!(delivered, vec![1, 2, 3]);
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_command_source_forms_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_cdc_command(SourceType::Postgres, CdcCommand::SourceForms)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_command_source_forms_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_cdc_command(SourceType::Mysql, CdcCommand::SourceForms)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_command_source_forms_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_cdc_command(SourceType::Mssql, CdcCommand::SourceForms)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_command_source_forms_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_cdc_command(SourceType::Oracle, CdcCommand::SourceForms)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_command_source_forms_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_cdc_command(SourceType::Mongo, CdcCommand::SourceForms)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_command_capped_csv_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_cdc_command(SourceType::Postgres, CdcCommand::CappedCsv)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_command_capped_csv_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_cdc_command(SourceType::Mysql, CdcCommand::CappedCsv)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_command_capped_csv_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_cdc_command(SourceType::Mssql, CdcCommand::CappedCsv)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_command_capped_csv_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_cdc_command(SourceType::Oracle, CdcCommand::CappedCsv)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_command_capped_csv_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_cdc_command(SourceType::Mongo, CdcCommand::CappedCsv)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_command_own_option_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_cdc_command(SourceType::Postgres, CdcCommand::OwnOption)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_command_own_option_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_cdc_command(SourceType::Mssql, CdcCommand::OwnOption)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_command_own_option_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_cdc_command(SourceType::Mysql, CdcCommand::OwnOption)
}

// @generated end
