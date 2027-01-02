//! What a stream's first CDC run created is released when that run ends in a stop.

use crate::access::RunSessions;
use crate::config::{Config, ExportConfig};
use crate::error::Result;
use crate::source::Source;
use crate::source::cdc::Position;
use crate::source::engine_interface::{CdcAnchor, CdcSlots, ReplacedTable, SlotMove, SourceLink};
use crate::state::{ProgressKey, RunScope, SlotStream, StateStore};

use crate::pipeline::cdc_position;
use crate::pipeline::summary::RunSummary;

/// How to ask a server whether a slot exists.
pub(super) trait SlotProbe {
    /// Whether the slot exists on the server.
    fn exists(&self, slot: &str) -> Result<bool>;
}

/// The server-side slot a first run may create, and how to ask about and remove it.
pub(super) trait SlotServer: SlotProbe {
    /// Drop the slot.
    fn drop_slot(&self, slot: &str) -> Result<()>;
}

/// The connection the run already holds, asked about the slot.
struct HeldConnection<'a>(std::cell::RefCell<&'a mut dyn Source>);

impl SlotProbe for HeldConnection<'_> {
    fn exists(&self, slot: &str) -> Result<bool> {
        self.0.borrow_mut().replication_slot_exists(slot)
    }
}

/// The slots of a run's source, asked on its server.
pub(super) struct EngineSlots<'a> {
    slots: &'static dyn CdcSlots,
    url: crate::secret::Secret,
    tls: Option<&'a crate::config::TlsConfig>,
}

impl<'a> EngineSlots<'a> {
    /// The slots of the source `config` names, `None` where its engine keeps none.
    pub(super) fn of(sessions: &RunSessions, config: &'a Config) -> Result<Option<Self>> {
        let slots = sessions.engine(config.source.source_type).cdc_slots();
        slots.map(|slots| Self::at(slots, config)).transpose()
    }

    /// `slots` on the server of the source `config` names.
    fn at(slots: &'static dyn CdcSlots, config: &'a Config) -> Result<Self> {
        Ok(Self {
            slots,
            url: config.source.resolve_url()?,
            tls: config.source.tls.as_ref(),
        })
    }

    fn url(&self) -> &str {
        self.url.expose()
    }

    /// What the stream of `slot` reads once another table stands under a captured name.
    pub(super) fn over_a_replaced_table(&self, slot: &str) -> Result<ReplacedTable> {
        self.slots.over_a_replaced_table(self.url(), slot, self.tls)
    }

    /// The statement that drops `slot` by hand.
    pub(super) fn drop_statement(&self, slot: &str) -> String {
        self.slots.drop_statement(slot)
    }

    /// The output plugin a new slot gets.
    pub(super) fn new_plugin(&self) -> &'static str {
        self.slots.new_plugin()
    }

    /// Move `slot`, read through `publication` over `tables`, to the output plugin a new slot gets.
    pub(super) fn move_slot(
        &self,
        slot: &str,
        publication: Option<&str>,
        tables: &[String],
    ) -> Result<SlotMove> {
        self.slots.move_to_new_plugin(&CdcAnchor {
            source: SourceLink::alone(self.url(), self.tls),
            slot,
            publication,
            tables,
            capture_instance: None,
            checkpoint: None,
            position: None,
            prior: Default::default(),
            keys_owed: &[],
            anew: false,
            export_args: None,
        })
    }
}

impl SlotProbe for EngineSlots<'_> {
    fn exists(&self, slot: &str) -> Result<bool> {
        self.slots.exists(self.url(), slot, self.tls)
    }
}

impl SlotServer for EngineSlots<'_> {
    fn drop_slot(&self, slot: &str) -> Result<()> {
        self.slots.drop_slot(self.url(), slot, self.tls)
    }
}

/// The slot a first run creates, and the engine that keeps it.
struct NewSlot {
    name: String,
    slots: &'static dyn CdcSlots,
}

impl NewSlot {
    /// The remedy that drops the slot by hand.
    fn drop_by_hand(&self) -> String {
        format!(
            "run `{}` on the source",
            self.slots.drop_statement(&self.name)
        )
    }
}

/// A stream's anchors proven absent from the stored record and the server before its first run.
pub(super) struct FirstRun {
    slot: Option<NewSlot>,
    checkpoint: Option<std::path::PathBuf>,
    key: ProgressKey,
    destination: String,
    position: SlotStream,
    export: String,
}

impl FirstRun {
    /// The proof that `export` has never run: no record, no delivery, no checkpoint file, no slot.
    pub(super) fn of(
        sessions: &RunSessions,
        config: &Config,
        export: &ExportConfig,
        state: &StateStore,
        config_path: &str,
        meta: Option<&mut (dyn Source + '_)>,
    ) -> Option<Self> {
        let Some(slots) = sessions.engine(config.source.source_type).cdc_slots() else {
            return Self::proven(config, export, state, config_path, None);
        };
        let held = HeldConnection(std::cell::RefCell::new(meta?));
        seeded!(
            "cdc-first-run-probe-opens-its-own-connection",
            {
                let own = EngineSlots::at(slots, config).ok()?;
                Self::proven(config, export, state, config_path, Some((slots, &own)))
            },
            Self::proven(config, export, state, config_path, Some((slots, &held)))
        )
    }

    /// [`FirstRun::of`] against `server` for the slot its engine keeps.
    fn proven(
        config: &Config,
        export: &ExportConfig,
        state: &StateStore,
        config_path: &str,
        server: Option<(&'static dyn CdcSlots, &dyn SlotProbe)>,
    ) -> Option<Self> {
        let cdc = export.cdc.as_ref()?;
        let key = ProgressKey::cdc(
            &export.name,
            &config.source.state_key(),
            &crate::config::cdc_captured_tables(export),
        );
        let destination = export.destination.state_key();
        if state
            .baselines()
            .captured_tables(&key, &destination)
            .ok()?
            .is_some()
            || state
                .baselines()
                .cdc_delivery_recorded(RunScope::new(&export.name, &key.source))
                .ok()?
        {
            return None;
        }
        let checkpoint = match cdc.checkpoint.as_deref() {
            Some(raw) => {
                let dir = std::path::Path::new(config_path)
                    .parent()
                    .unwrap_or_else(|| std::path::Path::new("."));
                let path = crate::source::cdc::resolve_checkpoint(raw, dir);
                if Position::load(&path).ok()?.is_some() {
                    return None;
                }
                Some(path)
            }
            None => None,
        };
        let slot = match server {
            Some((slots, server)) => {
                let name = crate::config::cdc_slot(export).to_string();
                if server.exists(&name).ok()? {
                    return None;
                }
                Some(NewSlot { name, slots })
            }
            None => None,
        };
        Some(Self {
            slot,
            checkpoint,
            key,
            destination,
            position: cdc_position::stream_of(config, export),
            export: export.name.clone(),
        })
    }

    /// The anchor still to release after the baseline `legs`: none once a leg wrote a part, which only this anchor continues from; a stop then says what is kept.
    pub(super) fn unless_a_leg_wrote_parts(
        self,
        legs: &[(Result<()>, RunSummary)],
    ) -> Option<Self> {
        let wrote = seeded!(
            "baseline-parts-release-the-anchor",
            legs.iter().any(|(_, leg)| leg.validated == Some(false)),
            legs.iter().any(|(_, leg)| leg.files_committed > 0)
        );
        let wrote = seeded!("validate-failed-baseline-releases-its-anchor", false, wrote);
        if !wrote {
            return Some(self);
        }
        if legs.iter().any(|(result, _)| result.is_err()) {
            log::warn!("{}", self.kept_message());
        }
        None
    }

    /// What a stop that keeps the anchor says: what stays, why, and how to give the export up.
    fn kept_message(&self) -> String {
        let (what, remedy) = match (&self.slot, &self.checkpoint) {
            (Some(slot), _) => (
                format!("replication slot '{}'", slot.name),
                slot.drop_by_hand(),
            ),
            (None, Some(path)) => (
                format!("checkpoint '{}'", path.display()),
                delete_file(path),
            ),
            (None, None) => ("anchor".to_string(), "delete the export".to_string()),
        };
        format!(
            "cdc: export '{}' stopped on its first run after its baseline wrote parts, so its {what} stays: the next run continues from it and captures every change made since. To give this export up instead, {remedy}",
            self.export
        )
    }

    /// When `outcome` is a stop and the run delivered nothing, drop the slot, delete the checkpoint and forget the capture this run created.
    pub(super) fn release_after(self, config: &Config, state: &StateStore, outcome: &Result<()>) {
        let slot = self.slot.as_ref();
        let server = slot.and_then(|slot| EngineSlots::at(slot.slots, config).ok());
        self.release(
            state,
            outcome,
            server.as_ref().map(|s| -> &dyn SlotServer { s }),
        );
    }

    /// [`FirstRun::release_after`] against `server` for the slot.
    fn release(self, state: &StateStore, outcome: &Result<()>, server: Option<&dyn SlotServer>) {
        if seeded!(
            "cdc-first-run-refusal-keeps-anchor",
            true,
            seeded!(
                "cdc-anchor-written-before-the-refusal",
                true,
                outcome.is_ok()
            )
        ) {
            return;
        }
        match state
            .baselines()
            .cdc_delivery_recorded(RunScope::new(&self.export, &self.key.source))
        {
            Ok(false) => {}
            Ok(true) => return,
            Err(e) => {
                not_released(
                    &self.export,
                    "anchor",
                    &e,
                    "re-run the export once the state DB is readable",
                );
                return;
            }
        }
        if let (Some(slot), Some(server)) = (&self.slot, server)
            && let Err(e) = server.exists(&slot.name).and_then(|there| match there {
                true => server.drop_slot(&slot.name),
                false => Ok(()),
            })
        {
            not_released(
                &self.export,
                &format!("replication slot '{}'", slot.name),
                &e,
                &slot.drop_by_hand(),
            );
        }
        if let Some(path) = &self.checkpoint
            && let Err(e) = remove_file(path)
        {
            not_released(
                &self.export,
                &format!("checkpoint '{}'", path.display()),
                &e,
                &delete_file(path),
            );
        }
        if let Err(e) = state
            .baselines()
            .forget_captured_tables(&self.key, &self.destination)
        {
            let remedy = format!(
                "delete the `export_state` row of export '{}' from the state DB",
                self.export
            );
            not_released(&self.export, "capture record", &e, &remedy);
        }
        if let Err(e) = state.slot_positions().forget(&self.position) {
            let remedy = format!(
                "delete the `cdc_slot_position` row of export '{}' from the state DB",
                self.export
            );
            not_released(&self.export, "slot position", &e, &remedy);
        }
    }
}

/// The remedy that removes the checkpoint by hand.
fn delete_file(path: &std::path::Path) -> String {
    format!("delete the file '{}'", path.display())
}

/// Remove `path`; an absent file is released already.
fn remove_file(path: &std::path::Path) -> Result<()> {
    match std::fs::remove_file(path) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(anyhow::Error::surfaced(
            &crate::error::codes::SOURCE_CDC_ANCHOR_NOT_RELEASED,
            e,
        )),
        _ => Ok(()),
    }
}

/// The warning for a part of a first run's anchor that stayed, with the remedy that removes it by hand.
fn not_released(export: &str, what: &str, cause: &anyhow::Error, remedy: &str) {
    log::warn!("{}", not_released_message(export, what, cause, remedy));
}

/// The text of [`not_released`].
fn not_released_message(export: &str, what: &str, cause: &anyhow::Error, remedy: &str) -> String {
    format!(
        "[{}] cdc: export '{export}' stopped on its first run and its {what} could not be released: {cause:#}; {remedy}, or leave it: the next run of the export reuses it",
        crate::error::codes::SOURCE_CDC_ANCHOR_NOT_RELEASED.id
    )
}

#[cfg(test)]
mod tests {
    use crate::config::{Config, ExportConfig, SourceType};
    use crate::error::Result;
    use crate::pipeline::cdc_release::{
        EngineSlots, FirstRun, NewSlot, SlotProbe, SlotServer, not_released_message, remove_file,
    };
    use crate::pipeline::summary::RunSummary;
    use crate::pipeline::{cdc_position, test_sessions};
    use crate::source::cdc::Position;
    use crate::source::engine_interface::CdcSlots;
    use crate::state::{ProgressKey, StateStore};
    use std::cell::RefCell;

    struct FakeSlots {
        held: RefCell<Vec<String>>,
        drops: RefCell<Vec<String>>,
        broken: bool,
    }

    impl FakeSlots {
        fn holding(slots: &[&str]) -> Self {
            Self {
                held: RefCell::new(slots.iter().map(|s| s.to_string()).collect()),
                drops: RefCell::new(Vec::new()),
                broken: false,
            }
        }
    }

    impl SlotProbe for FakeSlots {
        fn exists(&self, slot: &str) -> Result<bool> {
            match self.broken {
                true => Err(test_anyhow!("server unreachable")),
                false => Ok(self.held.borrow().iter().any(|s| s == slot)),
            }
        }
    }

    impl SlotServer for FakeSlots {
        fn drop_slot(&self, slot: &str) -> Result<()> {
            match self.broken {
                true => Err(test_anyhow!("slot is active")),
                false => {
                    self.held.borrow_mut().retain(|s| s != slot);
                    self.drops.borrow_mut().push(slot.to_string());
                    Ok(())
                }
            }
        }
    }

    /// The slots of the test engine that keeps some.
    fn pg_slots() -> &'static dyn CdcSlots {
        let engine = test_sessions().engine(SourceType::Postgres);
        engine.cdc_slots().expect("this engine keeps slots")
    }

    const PG_SOURCE: &str = "type: postgres\n  url: \"postgres://u:p@localhost/app\"";
    const PG_DOWN_SOURCE: &str = "type: postgres\n  url: \"postgres://u:p@127.0.0.1:1/app\"";
    const MYSQL_SOURCE: &str = "type: mysql\n  url: \"mysql://u:p@localhost/app\"";

    /// A `mode: cdc` config in `dir` with checkpoint `./cdc/o.ckpt` and slot `s_o`; its path, config and export.
    fn config_in(dir: &std::path::Path) -> (String, Config, ExportConfig) {
        config_with(dir, "o", PG_SOURCE)
    }

    /// [`config_in`] for the export `name` over the `source:` body `source`.
    fn config_with(
        dir: &std::path::Path,
        name: &str,
        source: &str,
    ) -> (String, Config, ExportConfig) {
        let yaml = format!(
            "source:\n  {source}\nexports:\n  - name: {name}\n    table: orders\n    mode: cdc\n    \
             format: parquet\n    cdc:\n      slot: s_o\n      checkpoint: ./cdc/o.ckpt\n    \
             destination: {{ type: local, path: ./out }}\n"
        );
        let path = dir.join("rivet.yaml");
        std::fs::write(&path, yaml).unwrap();
        let path = path.display().to_string();
        let mut config = Config::load(&path).unwrap();
        let export = config.exports.remove(0);
        (path, config, export)
    }

    fn write_checkpoint(dir: &std::path::Path) {
        Position::new(serde_json::json!({"file": "bin.000001", "pos": 4}))
            .save(&dir.join("cdc/o.ckpt"))
            .unwrap();
    }

    fn key_of(config: &Config, export: &ExportConfig) -> ProgressKey {
        ProgressKey::cdc(
            &export.name,
            &config.source.state_key(),
            &crate::config::cdc_captured_tables(export),
        )
    }

    fn stopped() -> Result<()> {
        Err(test_anyhow!("refused"))
    }

    /// An export nothing has touched is proven a first run, with its slot and checkpoint path.
    #[test]
    fn an_untouched_export_is_proven_a_first_run() {
        let dir = tempfile::tempdir().unwrap();
        let (path, config, export) = config_in(dir.path());
        let state = StateStore::open_in_memory().unwrap();
        let slots = FakeSlots::holding(&["another"]);
        let first =
            FirstRun::proven(&config, &export, &state, &path, Some((pg_slots(), &slots))).unwrap();
        assert_eq!(
            first.slot.as_ref().map(|slot| slot.name.as_str()),
            Some("s_o")
        );
        assert_eq!(first.checkpoint, Some(dir.path().join("./cdc/o.ckpt")));
        assert_eq!(first.export, "o");
    }

    /// Each stored trace of an earlier run withholds the proof.
    #[test]
    fn every_trace_of_an_earlier_run_withholds_the_proof() {
        let slots = FakeSlots::holding(&[]);
        let prove = |setup: &dyn Fn(&std::path::Path, &Config, &ExportConfig, &StateStore)| {
            let dir = tempfile::tempdir().unwrap();
            let (path, config, export) = config_in(dir.path());
            let state = StateStore::open_in_memory().unwrap();
            setup(dir.path(), &config, &export, &state);
            FirstRun::proven(&config, &export, &state, &path, Some((pg_slots(), &slots))).is_some()
        };
        assert!(prove(&|_, _, _, _| {}));
        assert!(!prove(&|_, c, e, s| {
            s.baselines()
                .record_captured_tables(&key_of(c, e), &e.destination.state_key())
                .unwrap();
        }));
        assert!(!prove(&|_, _, _, s| {
            s.baselines()
                .mark_snapshot_done("o", "orders", "out/snapshot", "r1")
                .unwrap();
        }));
        assert!(!prove(&|_, _, _, s| {
            s.parts()
                .record_file(crate::state::FilePart {
                    run_id: "r1",
                    export_name: "o",
                    file_name: "cdc-0",
                    rows: 1,
                    bytes: 1,
                    format: "parquet",
                    compression: None,
                    cursor_high: None,
                    content_fingerprint: "",
                    content_md5: "",
                })
                .unwrap();
        }));
        assert!(!prove(&|d, _, _, _| write_checkpoint(d)));
    }

    /// A slot that exists, a probe that fails and a checkpoint that cannot be read all withhold the proof.
    #[test]
    fn a_slot_that_exists_or_cannot_be_probed_withholds_the_proof() {
        let dir = tempfile::tempdir().unwrap();
        let (path, config, export) = config_in(dir.path());
        let state = StateStore::open_in_memory().unwrap();
        let held = FakeSlots::holding(&["s_o"]);
        assert!(
            FirstRun::proven(&config, &export, &state, &path, Some((pg_slots(), &held))).is_none()
        );
        let broken = FakeSlots {
            broken: true,
            ..FakeSlots::holding(&[])
        };
        assert!(
            FirstRun::proven(&config, &export, &state, &path, Some((pg_slots(), &broken)))
                .is_none()
        );
        std::fs::create_dir_all(dir.path().join("cdc")).unwrap();
        std::fs::write(dir.path().join("cdc/o.ckpt"), "{not json").unwrap();
        let none = FakeSlots::holding(&[]);
        assert!(
            FirstRun::proven(&config, &export, &state, &path, Some((pg_slots(), &none))).is_none()
        );
    }

    /// A stop on a first run drops the slot, deletes the checkpoint and forgets the capture.
    #[test]
    fn a_stop_on_a_first_run_releases_what_the_run_created_and_a_success_keeps_it() {
        for outcome_is_stop in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let (path, config, export) = config_in(dir.path());
            let state = StateStore::open_in_memory().unwrap();
            let slots = FakeSlots::holding(&[]);
            let first =
                FirstRun::proven(&config, &export, &state, &path, Some((pg_slots(), &slots)))
                    .unwrap();
            slots.held.borrow_mut().push("s_o".into());
            write_checkpoint(dir.path());
            let key = key_of(&config, &export);
            let dest = export.destination.state_key();
            state
                .baselines()
                .record_captured_tables(&key, &dest)
                .unwrap();
            let position = cdc_position::stream_of(&config, &export);
            let slot_positions = state.slot_positions();
            slot_positions.record(&position, "s_o", "0/10").unwrap();
            let outcome = if outcome_is_stop { stopped() } else { Ok(()) };
            first.release(&state, &outcome, Some(&slots));
            let kept = !outcome_is_stop;
            assert_eq!(slots.exists("s_o").unwrap(), kept);
            let recorded = slot_positions.confirmed(&position, "s_o").unwrap();
            assert_eq!(!recorded.is_empty(), kept);
            assert_eq!(dir.path().join("cdc/o.ckpt").exists(), kept);
            assert_eq!(
                state
                    .baselines()
                    .captured_tables(&key, &dest)
                    .unwrap()
                    .is_some(),
                kept
            );
        }
    }

    /// A stop after a baseline or a durable part keeps the anchor those deliveries are tied to.
    #[test]
    fn a_stop_after_a_delivery_keeps_the_anchor() {
        let dir = tempfile::tempdir().unwrap();
        let (path, config, export) = config_in(dir.path());
        let state = StateStore::open_in_memory().unwrap();
        let slots = FakeSlots::holding(&[]);
        let first =
            FirstRun::proven(&config, &export, &state, &path, Some((pg_slots(), &slots))).unwrap();
        slots.held.borrow_mut().push("s_o".into());
        write_checkpoint(dir.path());
        state
            .baselines()
            .mark_snapshot_done("o", "orders", "out/snapshot", "r1")
            .unwrap();
        first.release(&state, &stopped(), Some(&slots));
        assert!(slots.exists("s_o").unwrap());
        assert!(dir.path().join("cdc/o.ckpt").exists());
        assert!(slots.drops.borrow().is_empty());
    }

    /// A delivery another source's run made under the same export name neither withholds the proof of a first run nor keeps its anchor.
    #[test]
    fn a_delivery_of_another_source_neither_withholds_the_proof_nor_keeps_the_anchor() {
        let dir = tempfile::tempdir().unwrap();
        let (path, config, export) = config_in(dir.path());
        let state = StateStore::open_in_memory().unwrap();
        state
            .runs()
            .begin_run_under_lease("r1", "o", "postgres://other:5432/app", "out", "2026-01-01")
            .unwrap();
        state
            .baselines()
            .mark_snapshot_done("o", "orders", "out/snapshot", "r1")
            .unwrap();
        let slots = FakeSlots::holding(&[]);
        let first = FirstRun::proven(&config, &export, &state, &path, Some((pg_slots(), &slots)))
            .expect("this source has delivered nothing");
        slots.held.borrow_mut().push("s_o".into());
        write_checkpoint(dir.path());
        first.release(&state, &stopped(), Some(&slots));
        assert!(!slots.exists("s_o").unwrap());
        assert!(!dir.path().join("cdc/o.ckpt").exists());
    }

    /// A slot that cannot be dropped does not stop the checkpoint and the capture record from being released.
    #[test]
    fn a_slot_that_cannot_be_dropped_leaves_the_rest_released() {
        let dir = tempfile::tempdir().unwrap();
        let (path, config, export) = config_in(dir.path());
        let state = StateStore::open_in_memory().unwrap();
        let first = FirstRun::proven(
            &config,
            &export,
            &state,
            &path,
            Some((pg_slots(), &FakeSlots::holding(&[]))),
        )
        .unwrap();
        write_checkpoint(dir.path());
        let key = key_of(&config, &export);
        let dest = export.destination.state_key();
        state
            .baselines()
            .record_captured_tables(&key, &dest)
            .unwrap();
        let broken = FakeSlots {
            broken: true,
            ..FakeSlots::holding(&["s_o"])
        };
        first.release(&state, &stopped(), Some(&broken));
        assert!(!dir.path().join("cdc/o.ckpt").exists());
        assert!(
            state
                .baselines()
                .captured_tables(&key, &dest)
                .unwrap()
                .is_none()
        );
    }

    /// A leg that wrote a part keeps the anchor whether it failed or not, and a leg that wrote none leaves it to the release.
    #[test]
    fn a_leg_that_wrote_a_part_keeps_the_anchor_and_a_stop_says_so() {
        use crate::test_stub::warn_log::{captured_warnings_mentioning, install_warn_capture};
        install_warn_capture();
        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let after = |name: &str, source: &str, legs: &[(bool, usize)]| {
            let (path, config, export) = config_with(dir.path(), name, source);
            let slots = FakeSlots::holding(&[]);
            let server: &dyn SlotProbe = &slots;
            let kept = test_sessions()
                .engine(config.source.source_type)
                .cdc_slots();
            let first = FirstRun::proven(
                &config,
                &export,
                &state,
                &path,
                kept.map(|kept| (kept, server)),
            );
            let legs: Vec<_> = legs
                .iter()
                .map(|(ok, files)| {
                    let mut leg = RunSummary::stub_for_testing("r", "leg");
                    leg.files_committed = *files;
                    (if *ok { Ok(()) } else { stopped() }, leg)
                })
                .collect();
            let released = first.unwrap().unless_a_leg_wrote_parts(&legs).is_some();
            let said = captured_warnings_mentioning(&format!("export '{name}' stopped"));
            (released, said)
        };
        let nothing = (true, Vec::new());
        assert_eq!(after("kept_no_legs", PG_SOURCE, &[]), nothing);
        assert_eq!(after("kept_no_part", PG_SOURCE, &[(false, 0)]), nothing);
        let quiet = (false, Vec::new());
        assert_eq!(after("kept_landed", PG_SOURCE, &[(true, 1)]), quiet);
        let (released, said) = after("kept_slot", PG_SOURCE, &[(true, 0), (false, 2)]);
        assert_eq!((released, said.len()), (false, 1), "{said:?}");
        assert!(
            said[0].contains("so its replication slot 's_o' stays: the next run continues from it")
                && said[0].contains("run `DROP SLOT s_o` on the source"),
            "{said:?}"
        );
        let (released, said) = after("kept_file", MYSQL_SOURCE, &[(false, 1)]);
        assert_eq!((released, said.len()), (false, 1), "{said:?}");
        let ckpt = dir.path().join("cdc/o.ckpt").display().to_string();
        assert!(
            said[0].contains(&format!("so its checkpoint '{ckpt}' stays"))
                && said[0].contains(&format!("delete the file '{ckpt}'")),
            "{said:?}"
        );
    }

    /// The warning names the export, the part that stayed, its cause, and the remedy.
    #[test]
    fn the_warning_for_a_part_that_stayed_names_its_code_cause_and_remedy() {
        assert_eq!(
            not_released_message(
                "o",
                "replication slot 's_o'",
                &test_anyhow!("slot is active"),
                "run `DROP SLOT s_o` on the source"
            ),
            "[RIVET_SOURCE_CDC_ANCHOR_NOT_RELEASED] cdc: export 'o' stopped on its first run and its replication slot 's_o' could not be released: slot is active; run `DROP SLOT s_o` on the source, or leave it: the next run of the export reuses it"
        );
    }

    /// A checkpoint that is already gone counts as released.
    #[test]
    fn removing_an_absent_file_is_released_already() {
        let dir = tempfile::tempdir().unwrap();
        assert!(remove_file(&dir.path().join("none")).is_ok());
        assert!(remove_file(dir.path()).is_err());
        let there = dir.path().join("there");
        std::fs::write(&there, b"x").unwrap();
        remove_file(&there).unwrap();
        assert!(!there.exists());
    }

    /// An engine with no slot to probe is still proven a first run, and its slot stays absent from the proof.
    #[test]
    fn an_engine_without_slots_is_proven_a_first_run_by_the_real_entry() {
        let dir = tempfile::tempdir().unwrap();
        let (path, config, export) = config_with(dir.path(), "o", MYSQL_SOURCE);
        let state = StateStore::open_in_memory().unwrap();
        let first = FirstRun::of(test_sessions(), &config, &export, &state, &path, None).unwrap();
        assert!(first.slot.is_none());
        assert_eq!(first.checkpoint, Some(dir.path().join("./cdc/o.ckpt")));
        assert_eq!(first.export, "o");
        write_checkpoint(dir.path());
        assert!(FirstRun::of(test_sessions(), &config, &export, &state, &path, None).is_none());
    }

    /// A source holding `slots` that counts how often it is asked about one, and fails when `broken`.
    fn held(
        slots: &[&str],
        broken: bool,
    ) -> (
        crate::source::catalog::scripted::ScriptedSource,
        std::sync::Arc<std::sync::atomic::AtomicUsize>,
    ) {
        let asked = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = std::sync::Arc::clone(&asked);
        let slots: Vec<String> = slots.iter().map(|s| s.to_string()).collect();
        let source =
            crate::source::catalog::scripted::ScriptedSource::default().slot_with(move |slot| {
                counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                match broken {
                    true => Err(test_anyhow!("connection lost")),
                    false => Ok(slots.iter().any(|s| s == slot)),
                }
            });
        (source, asked)
    }

    /// The proof asks the connection the run holds, once, and a slot there or a broken connection withholds it.
    #[test]
    fn the_slot_is_asked_on_the_connection_the_run_holds() {
        let dir = tempfile::tempdir().unwrap();
        let (path, config, export) = config_in(dir.path());
        let state = StateStore::open_in_memory().unwrap();
        let (mut source, asked) = held(&["another"], false);
        let first = FirstRun::of(
            test_sessions(),
            &config,
            &export,
            &state,
            &path,
            Some(&mut source),
        )
        .unwrap();
        assert_eq!(
            first.slot.as_ref().map(|slot| slot.name.as_str()),
            Some("s_o")
        );
        assert_eq!(asked.load(std::sync::atomic::Ordering::SeqCst), 1);
        let (mut there, there_asked) = held(&["s_o"], false);
        assert!(
            FirstRun::of(
                test_sessions(),
                &config,
                &export,
                &state,
                &path,
                Some(&mut there)
            )
            .is_none()
        );
        assert_eq!(there_asked.load(std::sync::atomic::Ordering::SeqCst), 1);
        let (mut broken, _) = held(&[], true);
        assert!(
            FirstRun::of(
                test_sessions(),
                &config,
                &export,
                &state,
                &path,
                Some(&mut broken)
            )
            .is_none()
        );
    }

    /// A stream with a stored delivery asks no connection, and an engine with no slots asks none either.
    #[test]
    fn no_connection_is_asked_when_the_state_or_the_engine_answers() {
        let dir = tempfile::tempdir().unwrap();
        let (path, config, export) = config_in(dir.path());
        let state = StateStore::open_in_memory().unwrap();
        state
            .baselines()
            .record_captured_tables(&key_of(&config, &export), &export.destination.state_key())
            .unwrap();
        let (mut source, asked) = held(&[], false);
        assert!(
            FirstRun::of(
                test_sessions(),
                &config,
                &export,
                &state,
                &path,
                Some(&mut source)
            )
            .is_none()
        );
        assert_eq!(asked.load(std::sync::atomic::Ordering::SeqCst), 0);
        let other = tempfile::tempdir().unwrap();
        let (path, config, export) = config_with(other.path(), "o", MYSQL_SOURCE);
        let state = StateStore::open_in_memory().unwrap();
        let (mut source, asked) = held(&[], false);
        let first = FirstRun::of(
            test_sessions(),
            &config,
            &export,
            &state,
            &path,
            Some(&mut source),
        )
        .unwrap();
        assert!(first.slot.is_none());
        assert_eq!(asked.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    /// A PostgreSQL source whose server cannot be asked is not proven a first run.
    #[test]
    fn a_postgres_source_that_cannot_be_probed_is_not_proven_a_first_run() {
        let dir = tempfile::tempdir().unwrap();
        let (path, config, export) = config_with(dir.path(), "o", PG_DOWN_SOURCE);
        let state = StateStore::open_in_memory().unwrap();
        assert!(FirstRun::of(test_sessions(), &config, &export, &state, &path, None).is_none());
    }

    /// The server handle reports a server it cannot reach as an error, never as a slot that is there or gone.
    #[test]
    fn an_unreachable_server_is_an_error_for_both_slot_calls() {
        let server = EngineSlots {
            slots: pg_slots(),
            url: "postgres://u:p@127.0.0.1:1/app".into(),
            tls: None,
        };
        assert!(server.exists("s_o").is_err());
        assert!(server.drop_slot("s_o").is_err());
    }

    /// The real release on an engine with no slot deletes the checkpoint and forgets the capture on a stop, and keeps both on `Ok`.
    #[test]
    fn the_real_release_on_an_engine_without_slots_follows_the_outcome() {
        for outcome_is_stop in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let (path, config, export) = config_with(dir.path(), "o", MYSQL_SOURCE);
            let state = StateStore::open_in_memory().unwrap();
            let first =
                FirstRun::of(test_sessions(), &config, &export, &state, &path, None).unwrap();
            write_checkpoint(dir.path());
            let key = key_of(&config, &export);
            let dest = export.destination.state_key();
            state
                .baselines()
                .record_captured_tables(&key, &dest)
                .unwrap();
            let outcome = if outcome_is_stop { stopped() } else { Ok(()) };
            first.release_after(&config, &state, &outcome);
            let kept = !outcome_is_stop;
            assert_eq!(dir.path().join("cdc/o.ckpt").exists(), kept);
            assert_eq!(
                state
                    .baselines()
                    .captured_tables(&key, &dest)
                    .unwrap()
                    .is_some(),
                kept
            );
        }
    }

    /// A slot the real server handle cannot reach is warned with its code and remedy, and the rest is still released.
    #[test]
    fn the_real_release_warns_for_a_slot_it_cannot_reach_and_releases_the_rest() {
        use crate::test_stub::warn_log::{captured_warnings_mentioning, install_warn_capture};
        install_warn_capture();
        let dir = tempfile::tempdir().unwrap();
        let (_, config, export) = config_with(dir.path(), "anchor_release_warn", PG_DOWN_SOURCE);
        let state = StateStore::open_in_memory().unwrap();
        let first = FirstRun {
            slot: Some(NewSlot {
                name: "s_o".to_string(),
                slots: pg_slots(),
            }),
            checkpoint: Some(dir.path().join("cdc/o.ckpt")),
            key: key_of(&config, &export),
            destination: export.destination.state_key(),
            position: cdc_position::stream_of(&config, &export),
            export: export.name.clone(),
        };
        write_checkpoint(dir.path());
        let key = key_of(&config, &export);
        let dest = export.destination.state_key();
        state
            .baselines()
            .record_captured_tables(&key, &dest)
            .unwrap();
        first.release_after(&config, &state, &stopped());
        let said = captured_warnings_mentioning("export 'anchor_release_warn'");
        assert_eq!(said.len(), 1, "{said:?}");
        assert!(
            said[0].starts_with("[RIVET_SOURCE_CDC_ANCHOR_NOT_RELEASED] "),
            "{said:?}"
        );
        assert!(
            said[0].contains("its replication slot 's_o' could not be released"),
            "{said:?}"
        );
        assert!(said[0].contains("DROP SLOT s_o"), "{said:?}");
        assert!(!dir.path().join("cdc/o.ckpt").exists());
        assert!(
            state
                .baselines()
                .captured_tables(&key, &dest)
                .unwrap()
                .is_none()
        );
    }
}
