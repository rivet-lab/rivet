//! What moves around rivet while nobody tells it (the source's rows, the delivered files, the warehouse table), at every moment of a run and its load into ClickHouse (docs/sabotage-matrix.yaml).

use crate::common::*;
use crate::live_clickhouse_load::whose_load_fails_after_a_write;
use crate::live_governor::over_a_moving_source;
use crate::live_mode_switch::become_class;
use rivet::config::SourceType;
use rivet::pipeline::for_tests::ModeClass as Class;
use rivet_scenarios::around::{Change, Ends, LOAD_HOLD, Moment};
use rivet_scenarios::transition::classes;
use std::process::Output;
use std::time::{Duration, Instant};

/// How long a run or a load stays at its pause point.
const HOLD_MS: u64 = 4000;

/// An export into ClickHouse that has delivered every row of its source, and the change it meets.
struct Cycle {
    kind: SourceType,
    class: Class,
    change: Change,
    w: Warehouse,
    scn: CdcScenario,
    last: i64,
    /// Whether the MongoDB `_id` is text: ClickHouse cannot order a cursor of a number that lands as text, and a load refuses it.
    text_ids: bool,
    /// What a run that meets a row at each of its messages reads the source through.
    front: Option<TcpForward>,
}

impl Cycle {
    /// The export of `kind` and `class` that `change` will meet, or `None` when the stand has no ClickHouse.
    fn of(kind: SourceType, class: Class, change: Change) -> Option<Self> {
        let mut w = Warehouse::of(WarehouseKind::ClickHouse, "around")?;
        let front = std::cell::Cell::new(None);
        let fronted = change.at(class).contains(&Moment::AtEachMessage);
        let shape = |rig: Rig, pk: &str| {
            let rig = w.shape(rig.cdc("initial: snapshot"), pk);
            if !fronted {
                return rig;
            }
            let (rig, forward) = rig.behind_a_forward();
            front.set(Some(forward));
            rig
        };
        let text_ids = kind == SourceType::Mongo && class == Class::Cursor;
        let seeded = if text_ids { 0 } else { 10 };
        let mut scn = CdcScenario::seeded(kind, "around", seeded, &shape);
        (seeded + 1..=10).for_each(|id| scn.insert_text_id(id));
        w.adopt(&scn.landed());
        let stream = scn.rig.take_cdc_lines();
        become_class(&mut scn, kind, &stream, class);
        scn.rig.rebuilt(whose_load_fails_after_a_write);
        scn.rig.run_ok();
        let loaded = change != Change::FirstLoad;
        if loaded {
            w.load(&scn.rig);
        }
        let mut cycle = Self {
            kind,
            class,
            change,
            w,
            scn,
            last: 10,
            text_ids,
            front: front.take(),
        };
        if loaded {
            cycle.holds_the_source("the first load");
        }
        Some(cycle)
    }

    /// Insert the next row.
    fn add_a_row(&mut self) {
        self.last += 1;
        if self.text_ids {
            self.scn.insert_text_id(self.last);
        } else {
            self.scn.insert(self.last);
        }
    }

    /// The last part the newest run's manifest declares: a load held after its first part has not read it, where there are several.
    fn last_part(&self) -> String {
        let (bucket, prefix) = self.scn.rig.fake_gcs_destination();
        let manifest = fake_gcs_bytes(bucket, &format!("{prefix}manifest.json"));
        let manifest: serde_json::Value = serde_json::from_slice(&manifest).expect("a manifest");
        let parts = manifest["parts"].as_array().expect("its parts");
        let last = parts.last().expect("the run wrote a part");
        format!("{prefix}{}", last["path"].as_str().expect("a path"))
    }

    /// Make the change.
    fn make(&mut self) {
        let bucket = self.scn.rig.fake_gcs_destination().0.to_string();
        match self.change {
            Change::RowWritten => self.add_a_row(),
            Change::TransactionCommitted => self.scn.commit(),
            Change::PartGone => assert_eq!(fake_gcs_delete_prefix(&bucket, &self.last_part()), 1),
            Change::PartCut => {
                let part = self.last_part();
                let whole = fake_gcs_bytes(&bucket, &part);
                fake_gcs_put(&bucket, &part, &whole[..whole.len() / 2]);
            }
            Change::TableDropped => self.w.drop_table(&self.scn.landed()),
            Change::FirstLoad => {
                let out = self.load(&self.met());
                let said = String::from_utf8_lossy(&out.stderr);
                let well = out.status.success();
                assert!(well, "{:?} a load beside the run:\n{said}", self.class);
            }
        }
    }

    /// The export's config for a step the change meets: a row written beside it is graded after the next cycle, over a silent source.
    fn met(&self) -> Rig {
        let rig = self.scn.rig.twin();
        match self.change {
            Change::RowWritten | Change::TransactionCommitted | Change::FirstLoad => {
                over_a_moving_source(rig)
            }
            Change::PartGone | Change::PartCut | Change::TableDropped => rig,
        }
    }

    /// The export's next run through `rig`.
    fn run(&self, rig: &Rig) -> Output {
        self.scn.settle();
        rig.cli(&["run"])
    }

    /// The export's next load through `rig`.
    fn load(&self, rig: &Rig) -> Output {
        rig.load_args_env(&[], &self.w.load_envs())
    }

    /// The next run, with the change made while it is held at `point`.
    fn run_held_at(&mut self, point: &str) -> Output {
        self.scn.settle();
        let rig = self.met();
        let (envs, is_held) = rig.held_at(point, HOLD_MS);
        let envs: Vec<_> = envs.iter().map(|(k, v)| (*k, v.as_str())).collect();
        let met = rig.beside_a_live_run(&envs, is_held, |_| self.make());
        met.answered_while_alive().0
    }

    /// The next run, with the change made once the store has its `_SUCCESS` and keeps the answer back.
    fn run_held_by_the_store(&mut self) -> Output {
        self.scn.settle();
        let (bucket, prefix) = self.scn.rig.fake_gcs_destination();
        let (bucket, prefix) = (bucket.to_string(), prefix);
        let (above, _) = prefix
            .trim_end_matches('/')
            .rsplit_once('/')
            .expect("a prefix above the export's");
        let (front, endpoint) = respelled_source(FAKE_GCS_ENDPOINT);
        let rig = self.met().dest_gcs(&bucket, above, &endpoint);
        let drop_config = || std::fs::remove_file(rig.config_path()).expect("the written config");
        let before = marker(&bucket, &prefix);
        let held = front.hold_reads_once(move || usize::from(marker(&bucket, &prefix) != before));
        drop_config();
        let change = || {
            drop_config();
            self.make()
        };
        let met = rig.beside_a_live_run(&[], |_| held.reached(), |_| held.during(change));
        met.answered_while_alive().0
    }

    /// Runs over one waiting row each, until the change was made before every message a run sends the source; each is followed by a run over a silent source.
    fn runs_met_at_each_message(&mut self) {
        let _busy = (self.kind == SourceType::Mongo).then(|| BusyServer::start(mongo_rs_port()));
        let mut place = 0;
        loop {
            self.add_a_row();
            self.scn.settle();
            let (rig, runs) = (self.met(), self.met());
            let front = self.front.take().expect("a front of the source");
            front.hold_the_request_after(place);
            let ran = std::thread::scope(|threads| {
                let run = threads.spawn(move || runs.cli(&["run"]));
                while !front.holds_the_request() && !run.is_finished() {
                    std::thread::sleep(Duration::from_millis(2));
                }
                let met = front.holds_the_request();
                if met {
                    self.make();
                }
                front.let_the_request_through();
                (met, run.join().expect("the run"))
            });
            self.front = Some(front);
            let (met, out) = ran;
            let what = format!("a row before message {place}");
            self.goes_on(&what, out, || self.run(&rig));
            self.goes_on("a silent source", self.run(&rig), || self.run(&rig));
            if !met {
                break eprintln!("around: {:?} {place} messages", self.kind);
            }
            place += 1;
        }
    }

    /// The next load, with the change made while it is held after its first part.
    fn load_held(&mut self) -> Output {
        let rig = self.met();
        let (envs, is_held) = rig.held_at(LOAD_HOLD, HOLD_MS);
        let mut all = self.w.load_envs();
        all.extend(envs.iter().map(|(k, v)| (*k, v.as_str())));
        std::thread::scope(|threads| {
            let loads = self.met();
            let load = threads.spawn(move || loads.load_args_env(&[], &all));
            while !is_held(&rig) {
                assert!(
                    !load.is_finished(),
                    "the load never held: {:?}",
                    load.join()
                );
                std::thread::sleep(Duration::from_millis(20));
            }
            let since = Instant::now();
            self.make();
            assert!(since.elapsed() < Duration::from_millis(HOLD_MS), "too slow");
            load.join().expect("the load")
        })
    }

    /// Whether `first`, and the same step again when it failed, is a delivery; a stop by a code ends the cell where the change allows it.
    fn goes_on(&self, what: &str, first: Output, again: impl Fn() -> Output) -> bool {
        let first = std::cell::Cell::new(Some(first));
        let what = format!("{:?} {:?} {what}", self.class, self.change);
        let end = Rig::ends_well(&what, || first.take().unwrap_or_else(&again));
        let Survived::Refused(said) = end else {
            return true;
        };
        assert_eq!(self.change.ends(), Ends::DeliversOrStops, "{what}:\n{said}");
        false
    }

    /// [`Self::goes_on`] of a step the change met. One that stopped by a code while it was `held` read half before the change, so the step is then made afresh.
    fn met_by(&self, what: &str, first: Output, held: bool, again: impl Fn() -> Output) -> bool {
        if !held || first.status.success() {
            return self.goes_on(what, first, again);
        }
        let said = String::from_utf8_lossy(&first.stderr);
        let coded = said.contains("[RIVET_") && !said.contains("[RIVET_INTERNAL");
        let stops = coded && self.change.ends() == Ends::DeliversOrStops;
        assert!(stops, "{:?} {what}:\n{said}", self.class);
        self.goes_on(what, again(), &again)
    }

    /// A run and a load both deliver.
    fn cycles(&self, what: &str) -> bool {
        let rig = &self.scn.rig;
        self.goes_on(what, self.run(rig), || self.run(rig))
            && self.goes_on(what, self.load(rig), || self.load(rig))
    }

    /// One cycle with the change at `moment`; whether both steps delivered.
    fn meets(&mut self, moment: Moment) -> bool {
        let what = format!("{moment:?}");
        let rig = self.met();
        if moment == Moment::BeforeRun {
            self.make();
        }
        let ran = match moment {
            Moment::DuringRun(point) => self.run_held_at(point),
            Moment::BeforeRunEnds => self.run_held_by_the_store(),
            Moment::AtEachMessage => {
                self.runs_met_at_each_message();
                self.run(&rig)
            }
            Moment::BeforeRun | Moment::BeforeLoad | Moment::DuringLoad => self.run(&rig),
        };
        let held = matches!(moment, Moment::DuringRun(_) | Moment::BeforeRunEnds);
        if !self.met_by(&what, ran, held, || self.run(&rig)) {
            return false;
        }
        if moment == Moment::BeforeLoad {
            self.make();
        }
        let loaded = match moment {
            Moment::DuringLoad => self.load_held(),
            Moment::BeforeRun
            | Moment::DuringRun(_)
            | Moment::AtEachMessage
            | Moment::BeforeRunEnds
            | Moment::BeforeLoad => self.load(&rig),
        };
        let held = moment == Moment::DuringLoad;
        self.met_by(&what, loaded, held, || self.load(&rig))
    }

    /// ClickHouse serves the source's rows, once each.
    fn holds_the_source(&mut self, what: &str) {
        let value = match LiveSource::of(self.kind) {
            LiveSource::Sql(_) => self.scn.value(),
            LiveSource::Mongo => "toInt64(replaceAll(JSONExtractRaw(document, 'v'), '\"', ''))",
        };
        let (table, pk) = (self.scn.landed(), self.scn.pk());
        let (key, source) = if self.text_ids {
            ("toInt64(_id)", (1..=self.last).map(|i| (i, i)).collect())
        } else {
            (pk, self.scn.id_v_pairs())
        };
        let stream = self.class == Class::Cdc;
        let served = self.w.loaded_pairs(&table, key, value, stream);
        let (class, change) = (self.class, self.change);
        assert_eq!(
            served, source,
            "{class:?} {change:?} {what}: ClickHouse must hold the source"
        );
    }
}

/// The generation the store gave the `_SUCCESS` under `prefix`, if it is there.
fn marker(bucket: &str, prefix: &str) -> Option<String> {
    let named = format!("{prefix}_SUCCESS");
    let listed = fake_gcs_list_json(bucket, &named);
    Some(listed["items"][0]["generation"].as_str()?.to_string())
}

/// `change` at each of its moments, with two rows to deliver, over every class `kind` runs, one export after another moment until rivet stops: ClickHouse holds the source, or rivet stops by a code where the change allows it.
fn a_change_around_rivet(kind: SourceType, change: Change) {
    WarehouseKind::ClickHouse.needs_stream::<()>(kind);
    for class in classes(kind) {
        let mut last: Option<Cycle> = None;
        for moment in change.at(class) {
            let since = Instant::now();
            let Some(mut cycle) = last.take().or_else(|| Cycle::of(kind, class, change)) else {
                return;
            };
            if change == Change::TransactionCommitted {
                cycle.last += 1;
                cycle.scn.insert_open(cycle.last);
            }
            (0..2).for_each(|_| cycle.add_a_row());
            let went_on = cycle.meets(moment);
            if !went_on {
                eprintln!(
                    "around: {class:?} {moment:?}: stopped, {:?}",
                    since.elapsed()
                );
                continue;
            }
            if change.ends() == Ends::Delivers {
                let what = format!("{moment:?}, then silence");
                assert!(cycle.cycles(&what));
                cycle.holds_the_source(&what);
                assert!(cycle.cycles(&what));
            }
            cycle.holds_the_source(&format!("{moment:?}"));
            eprintln!(
                "around: {class:?} {moment:?}: delivered, {:?}",
                since.elapsed()
            );
            last = Some(cycle);
        }
    }
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn around_row_written_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_change_around_rivet(SourceType::Postgres, Change::RowWritten)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn around_row_written_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_change_around_rivet(SourceType::Mysql, Change::RowWritten)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn around_row_written_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_change_around_rivet(SourceType::Mssql, Change::RowWritten)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn around_row_written_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_change_around_rivet(SourceType::Oracle, Change::RowWritten)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn around_row_written_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_change_around_rivet(SourceType::Mongo, Change::RowWritten)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn around_transaction_committed_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_change_around_rivet(SourceType::Postgres, Change::TransactionCommitted)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn around_transaction_committed_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_change_around_rivet(SourceType::Mysql, Change::TransactionCommitted)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn around_transaction_committed_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_change_around_rivet(SourceType::Mssql, Change::TransactionCommitted)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn around_transaction_committed_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_change_around_rivet(SourceType::Oracle, Change::TransactionCommitted)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn around_transaction_committed_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_change_around_rivet(SourceType::Mongo, Change::TransactionCommitted)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn around_part_gone_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_change_around_rivet(SourceType::Postgres, Change::PartGone)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn around_part_gone_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_change_around_rivet(SourceType::Mysql, Change::PartGone)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn around_part_gone_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_change_around_rivet(SourceType::Mssql, Change::PartGone)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn around_part_gone_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_change_around_rivet(SourceType::Oracle, Change::PartGone)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn around_part_gone_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_change_around_rivet(SourceType::Mongo, Change::PartGone)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn around_part_cut_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_change_around_rivet(SourceType::Postgres, Change::PartCut)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn around_part_cut_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_change_around_rivet(SourceType::Mysql, Change::PartCut)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn around_part_cut_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_change_around_rivet(SourceType::Mssql, Change::PartCut)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn around_part_cut_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_change_around_rivet(SourceType::Oracle, Change::PartCut)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn around_part_cut_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_change_around_rivet(SourceType::Mongo, Change::PartCut)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn around_table_dropped_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_change_around_rivet(SourceType::Postgres, Change::TableDropped)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn around_table_dropped_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_change_around_rivet(SourceType::Mysql, Change::TableDropped)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn around_table_dropped_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_change_around_rivet(SourceType::Mssql, Change::TableDropped)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn around_table_dropped_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_change_around_rivet(SourceType::Oracle, Change::TableDropped)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn around_table_dropped_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_change_around_rivet(SourceType::Mongo, Change::TableDropped)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn around_first_load_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_change_around_rivet(SourceType::Postgres, Change::FirstLoad)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn around_first_load_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_change_around_rivet(SourceType::Mysql, Change::FirstLoad)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn around_first_load_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_change_around_rivet(SourceType::Mssql, Change::FirstLoad)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn around_first_load_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_change_around_rivet(SourceType::Oracle, Change::FirstLoad)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn around_first_load_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_change_around_rivet(SourceType::Mongo, Change::FirstLoad)
}

// @generated end
