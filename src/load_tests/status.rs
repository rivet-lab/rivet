//! What an operator is told of the receiving side, over a config, its state and its files on disk.

use crate::config::load::LoadTarget;
use crate::load::status::{ReceiverQuestion, ask_receiver};
use crate::load::target::{Targets, Warehouse};
use crate::load::{Missing, ObjectKind, TargetLoader};
use crate::load_tests::{FakeLoader, fake_loader, run_manifest};
use crate::source::server_stats::Told;
use crate::state::{LoadRecord, StateStore, TargetTable};
use anyhow::Result;
use std::sync::Arc;

/// A warehouse that holds `objects` with that many rows each, or is `missing` its place.
#[derive(Debug, Default, Clone)]
struct Holding {
    objects: Vec<(&'static str, ObjectKind, u64)>,
    missing: bool,
}

impl Targets for Holding {
    fn warehouse_of(&self, target: &LoadTarget) -> &'static dyn Warehouse {
        crate::targets::targets().warehouse_of(target)
    }

    fn build_loader(
        &self,
        _: &crate::load::plan::LoadPlan,
        _: &str,
        _: &crate::load::result::JobJournal,
    ) -> Box<dyn TargetLoader> {
        let held = |f: FakeLoader, (name, kind, rows): &(&str, ObjectKind, u64)| {
            f.with_kind(name, *kind).with_rows(name, *rows)
        };
        Box::new(self.objects.iter().fold(fake_loader(0), held))
    }

    fn ask_warehouse(
        &self,
        _: &LoadTarget,
        _: &crate::config::DestinationCredential,
    ) -> Result<Option<Missing>> {
        Ok(self.missing.then(|| Missing {
            code: crate::error::codes::LOAD_WAREHOUSE_ANSWER_UNREADABLE,
            text: "no dataset here".into(),
        }))
    }
}

/// A config of one table into Iceberg on disk, in a directory of its own.
struct Site {
    dir: tempfile::TempDir,
    path: String,
}

impl Site {
    /// The config with `load` as its `load:` block, and no state yet; without one it also writes by day and to standard output.
    fn new(load: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("out").display().to_string();
        let path = dir.path().join("rivet.yaml").display().to_string();
        let (by_day, seen) = match load {
            "" => (
                "{date}/",
                "  - { name: seen, query: \"select 1\", mode: full, format: csv, destination: { type: stdout } }\n",
            ),
            _ => ("", ""),
        };
        let text = format!(
            "source: {{ type: postgres, url: \"postgresql://u@127.0.0.1:1/x\" }}\nexports:\n  \
             - {{ name: orders, table: orders, mode: full, format: parquet, \
             destination: {{ type: local, path: \"{out}/{{export}}/{by_day}\" }} }}\n{seen}{load}"
        );
        std::fs::write(&path, text).unwrap();
        Self { dir, path }
    }

    /// The same with the types of the table recorded, as a run leaves them.
    fn exported() -> Self {
        let site = Self::new("load: { target: iceberg }\n");
        let id = crate::state::LoadSpecColumn {
            in_read_key: false,
            finer_than_microsecond: false,
            name: "id".into(),
            source_type: "int8".into(),
            rivet_type: crate::types::RivetType::Int64,
            fidelity: crate::types::TypeFidelity::Exact,
            nullable: false,
            warnings: Vec::new(),
        };
        let state = site.state();
        let specs = state.load_specs();
        specs
            .record_load_spec("orders", None, "", &[id], None, "r1")
            .unwrap();
        site
    }

    fn state(&self) -> StateStore {
        StateStore::open(&self.path).unwrap()
    }

    /// A finished run `run` of 1 row whose files lie in the destination.
    fn stage(&self, run: &str) {
        let at = self.dir.path().join("out/orders");
        std::fs::create_dir_all(&at).unwrap();
        let part = format!("{run}.parquet");
        let mut manifest = run_manifest(run, &part);
        manifest.export_name = "orders".into();
        manifest.mode = "full".into();
        let text = serde_json::to_vec(&manifest).unwrap();
        std::fs::write(at.join(format!("manifest-{run}.json")), text).unwrap();
        std::fs::write(at.join(part), b"PAR1").unwrap();
    }

    /// The ledger says a load of `runs` ended as `status` at `minute`.
    fn load(&self, runs: &[&str], status: &str, minute: u32) {
        let record = LoadRecord {
            load_id: format!("L{minute}"),
            export_name: "orders".into(),
            target: TargetTable::new(String::new(), "db.orders"),
            warehouse: "iceberg".into(),
            mode: "full".into(),
            source_run_ids: runs.iter().map(ToString::to_string).collect(),
            rows_loaded: 7,
            status: status.into(),
            finished_at: format!("2027-01-01T10:{minute:02}:00.5+00:00"),
            source_ident: String::new(),
        };
        self.state().loads().store_load(&record).unwrap();
    }

    /// The rows and the note of the answer to `question` over `held`.
    fn ask(&self, question: ReceiverQuestion, held: &Holding) -> (Vec<Vec<String>>, String) {
        let targets: Arc<dyn Targets> = Arc::new(held.clone());
        match ask_receiver(question, &self.path, &targets).unwrap() {
            Told::Rows(found) => (found.rows, found.note.unwrap_or_default()),
            Told::CannotTell(why) => (Vec::new(), why),
        }
    }
}

/// A config that loads nothing, one never run, and a state of an older release are each told as what they are, and none is written.
#[test]
fn what_cannot_be_read_yet_is_told_and_not_made() {
    use ReceiverQuestion::{Loads, Warehouse};
    let none = Holding::default();
    let plain = Site::new("");
    let fresh = Site::new("load: { target: iceberg }\n");
    for question in [Loads, Warehouse] {
        assert!(plain.ask(question, &none).1.contains("no `load:` block"));
        let (rows, why) = fresh.ask(question, &none);
        assert!(
            rows.is_empty() && why.contains("no state database"),
            "{why}"
        );
    }
    let state = fresh.dir.path().join(".rivet_state.db");
    assert!(!state.exists());
    std::fs::write(&state, b"").unwrap();
    assert!(fresh.ask(Loads, &none).1.contains("is empty"));
    assert_eq!(std::fs::metadata(&state).unwrap().len(), 0);
    let missing = Holding {
        missing: true,
        ..Holding::default()
    };
    assert_eq!(fresh.ask(Warehouse, &missing).1, "no dataset here");
}

/// A run waits until a load takes it; an attempt that failed or took nothing does not count as the last load.
#[test]
fn a_run_waits_until_a_load_that_ended_well_takes_it() {
    let site = Site::exported();
    let none = Holding::default();
    let row = |site: &Site| {
        let (rows, note) = site.ask(ReceiverQuestion::Loads, &none);
        assert_eq!(rows.len(), 1);
        for limit in [
            "a finished run whose files were removed before a load took them is not counted",
            "whether the files of a waiting run still exist was not checked",
        ] {
            assert!(note.contains(limit), "{note}");
        }
        rows[0][3..].join(" ")
    };
    assert_eq!(row(&site), "- - - - 0 0 - 0");
    site.stage("r1");
    let waits = row(&site);
    assert!(waits.starts_with("- - - - 1 1 2026-"), "{waits}");
    std::fs::remove_dir_all(site.dir.path().join("out/orders")).unwrap();
    assert_eq!(row(&site), "- - - - 0 0 - 0");
    site.stage("r1");
    site.load(&["r1"], "failed", 1);
    let failed = row(&site);
    assert!(
        failed.starts_with("- - failed 2027-01-01T10:01:00Z 1 1 "),
        "{failed}"
    );
    site.load(&["r1"], "success", 2);
    assert_eq!(
        row(&site),
        "2027-01-01T10:02:00Z 7 success 2027-01-01T10:02:00Z 0 0 - 0"
    );
    site.load(&[], "success", 3);
    let idle = "2027-01-01T10:02:00Z 7 success, nothing new 2027-01-01T10:03:00Z 0 0 - 0";
    assert_eq!(row(&site), idle);
    site.load(&[], "failed", 4);
    let at = crate::config::DestinationConfig {
        destination_type: crate::config::DestinationType::Local,
        path: Some(site.dir.path().join("out/orders/").display().to_string()),
        ..Default::default()
    }
    .uri();
    let state = site.state();
    let runs = state.runs();
    runs.begin_run("r2", "orders", &at, "2099-01-01T00:00:00Z")
        .unwrap();
    let writing = "2027-01-01T10:02:00Z 7 failed 2027-01-01T10:04:00Z 0 0 - 1";
    assert_eq!(row(&site), writing);
}

/// Each object is named with its rows; a change log is told only where there is one, and a loaded table that is gone is said to be.
#[test]
fn the_warehouse_is_told_with_what_it_holds_and_what_it_lost() {
    let site = Site::exported();
    let ask = |objects: &[(&'static str, ObjectKind, u64)]| {
        let held = Holding {
            objects: objects.to_vec(),
            missing: false,
        };
        let (rows, note) = site.ask(ReceiverQuestion::Warehouse, &held);
        let rows: Vec<String> = rows.iter().map(|r| r.join(" ")).collect();
        (rows, note)
    };
    let absent = vec!["orders db.orders absent -".to_string()];
    let both = [
        ("orders", ObjectKind::View, 5),
        ("orders__changes", ObjectKind::Table, 9),
    ];
    site.load(&["r1"], "failed", 1);
    assert_eq!(ask(&[]), (absent.clone(), String::new()));
    let (foreign, note) = ask(&both[..1]);
    assert_eq!(
        foreign,
        ["orders db.orders view -"],
        "not rivet's, so not read"
    );
    assert!(note.contains("was not counted"), "{note}");

    site.load(&["r1"], "success", 2);
    let told = [
        "orders db.orders view 5",
        "orders db.orders__changes table 9",
    ];
    assert_eq!(ask(&both), (told.map(String::from).to_vec(), String::new()));
    let other = ask(&[("orders", ObjectKind::Other, 5)]);
    assert_eq!(other.0, ["orders db.orders another object -"]);
    let (rows, note) = ask(&[]);
    assert_eq!(rows, absent);
    assert!(
        note.starts_with("table orders: ") && note.contains("dropped or renamed"),
        "{note}"
    );
}

/// A store is counted under the part of its path no run fills in; standard output keeps nothing.
#[test]
fn a_store_is_told_from_the_part_of_its_path_that_stays() {
    let site = Site::new("");
    let day = site.dir.path().join("out/orders/2027-01-01");
    std::fs::create_dir_all(&day).unwrap();
    for (name, bytes) in [("a.parquet", 3), ("b.CSV.gz", 4), ("manifest.json", 5)] {
        std::fs::write(day.join(name), vec![b'x'; bytes]).unwrap();
    }
    let (rows, note) = site.ask(ReceiverQuestion::Stores, &Holding::default());
    assert_eq!(rows.len(), 1);
    assert!(rows[0][0].ends_with("/out/orders/"), "{rows:?}");
    assert_eq!(rows[0][1..5].join(" "), "orders 3 2 12");
    assert!(
        rows[0][5].ends_with('Z') && rows[0][6].starts_with("2027-01-01/"),
        "{rows:?}"
    );
    assert!(
        note.contains("export seen writes to standard output"),
        "{note}"
    );
}

/// Where the config does not plan as a whole, the exports that do are answered and the others named.
#[test]
fn an_export_that_does_not_plan_is_a_note_beside_the_others() {
    let site = Site::exported();
    let text = std::fs::read_to_string(&site.path).unwrap();
    let export = text.lines().find(|l| l.contains("name: orders")).unwrap();
    let second = export.replace("name: orders, table: orders", "name: unrun, table: unrun");
    let both = text.replace(export, &format!("{export}\n{second}"));
    std::fs::write(&site.path, both).unwrap();
    let (rows, note) = site.ask(ReceiverQuestion::Loads, &Holding::default());
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0], "orders");
    assert!(
        note.starts_with("export unrun: ") && !note.ends_with('.'),
        "{note}"
    );
}
