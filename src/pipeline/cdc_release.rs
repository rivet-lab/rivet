//! What a stream's first CDC run created is released when that run ends in a stop.

use crate::config::{Config, ExportConfig};
use crate::error::Result;
use crate::source::Source;
use crate::source::cdc::{CdcEngine, Position};
use crate::state::{ProgressKey, StateStore};

use super::summary::RunSummary;

/// The state DB's `cdc_snapshot` key of one baseline leg: the identity the leg is recorded and looked up under.
#[derive(Clone)]
pub(super) struct SnapshotKey {
    table: String,
    prefix: String,
}

impl SnapshotKey {
    /// The key `leg`'s baseline is recorded under; none for a leg that names no table.
    pub(super) fn of(leg: &ExportConfig) -> Option<Self> {
        let table = leg.snapshot_label.as_deref().or(leg.table.as_deref())?;
        Some(Self {
            table: table.to_string(),
            prefix: leg.destination.state_key(),
        })
    }

    /// The table the baseline is of.
    pub(super) fn table(&self) -> &str {
        &self.table
    }

    /// Record this baseline as done on run `run_id`.
    pub(super) fn record(&self, state: &StateStore, export_name: &str, run_id: &str) -> Result<()> {
        state.mark_snapshot_done(export_name, &self.table, &self.prefix, run_id)
    }

    /// Whether the state DB holds this baseline as done.
    fn recorded(&self, state: &StateStore, export_name: &str) -> Result<bool> {
        state.snapshot_done(export_name, &self.table, &self.prefix)
    }
}

/// What a first run's baseline legs left that its anchor must outlive (a committed part or a failed verdict), and the legs that ran.
#[derive(Clone)]
pub(super) struct BaselineLeft {
    left: bool,
    legs: Vec<SnapshotKey>,
}

impl BaselineLeft {
    /// A first run with no baseline leg.
    pub(super) const fn none() -> Self {
        Self {
            left: false,
            legs: Vec::new(),
        }
    }

    /// Read once from the legs `pending` planned and the summaries of the legs that ran.
    pub(super) fn of<'a>(
        pending: &[ExportConfig],
        legs: impl IntoIterator<Item = &'a RunSummary>,
    ) -> Self {
        let left = legs.into_iter().any(|leg| {
            let released_by_verdict = seeded!(
                "validate-failed-baseline-releases-its-anchor",
                leg.verdict_failed,
                false
            );
            !released_by_verdict
                && (leg.verdict_failed
                    || seeded!(
                        "committed-baseline-parts-release-the-anchor",
                        false,
                        leg.left_parts()
                    ))
        });
        Self {
            left,
            legs: pending.iter().filter_map(SnapshotKey::of).collect(),
        }
    }

    /// What the next run does with the baseline, read from the `cdc_snapshot` rows the legs left.
    fn next_run(&self, state: &StateStore, export_name: &str) -> NextRun {
        if seeded!(
            "kept-anchor-message-claims-a-retake-it-does-not-make",
            true,
            false
        ) {
            return NextRun::TakesAgain(self.legs.iter().map(|k| k.table.clone()).collect());
        }
        let mut again = Vec::new();
        for key in &self.legs {
            match key.recorded(state, export_name) {
                Ok(true) => {}
                Ok(false) => again.push(key.table.clone()),
                Err(e) => return NextRun::Unread(format!("{e:#}")),
            }
        }
        match (again.is_empty(), self.legs.is_empty()) {
            (true, true) => NextRun::NoBaseline,
            (true, false) => NextRun::ContinuesFromAnchor,
            (false, _) => NextRun::TakesAgain(again),
        }
    }
}

/// What the next run of a stopped first run does with the tables of its baseline.
#[derive(Debug, PartialEq, Eq)]
enum NextRun {
    /// These tables have no `cdc_snapshot` row: the next run reads each in full again.
    TakesAgain(Vec<String>),
    /// Every baseline is recorded: the next run reads no table in full and drains the stream from the anchor.
    ContinuesFromAnchor,
    /// The run had no baseline leg: the next run drains the stream from the anchor.
    NoBaseline,
    /// The state DB could not be read; the cause.
    Unread(String),
}

impl NextRun {
    /// The consequence sentence of the kept-anchor warning.
    fn says(&self) -> String {
        match self {
            Self::TakesAgain(tables) => format!(
                "so the next run takes {} again and delivers every change made since",
                tables
                    .iter()
                    .map(|t| format!("`{t}`"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            Self::ContinuesFromAnchor | Self::NoBaseline => "so the next run takes no table again: it continues from the anchor and delivers every change made since".to_string(),
            Self::Unread(why) => format!(
                "so the next run delivers every change made since (the state DB's `cdc_snapshot` rows could not be read to say whether it also takes a table again: {why})"
            ),
        }
    }

    /// What follows the release commands: a recorded baseline outlives the anchor, so a run after the release is refused until the stream is re-baselined.
    fn after_release(&self) -> String {
        match self {
            Self::ContinuesFromAnchor => format!(
                ". The baseline stays recorded in the state DB, so a run after the release is refused (exit 5) until the stream is re-baselined. {}",
                crate::source::cdc::checkpoint_identity::RECOVER
            ),
            Self::TakesAgain(_) | Self::NoBaseline | Self::Unread(_) => String::new(),
        }
    }
}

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
struct HeldConnection<'a, 'b>(std::cell::RefCell<&'a mut (dyn Source + 'b)>);

impl SlotProbe for HeldConnection<'_, '_> {
    fn exists(&self, slot: &str) -> Result<bool> {
        self.0.borrow_mut().replication_slot_exists(slot)
    }
}

/// The PostgreSQL server of a run's source.
pub(super) struct PgSlots<'a> {
    url: crate::secret::Secret,
    tls: Option<&'a crate::config::TlsConfig>,
}

impl SlotProbe for PgSlots<'_> {
    fn exists(&self, slot: &str) -> Result<bool> {
        crate::source::postgres::cdc::slot_exists(self.url.expose(), slot, self.tls)
    }
}

impl SlotServer for PgSlots<'_> {
    fn drop_slot(&self, slot: &str) -> Result<()> {
        crate::source::postgres::cdc::drop_slot(self.url.expose(), slot, self.tls)
    }
}

/// A stream's anchors proven absent from the stored record and the server before its first run.
pub(super) struct FirstRun {
    slot: Option<String>,
    checkpoint: Option<std::path::PathBuf>,
    key: ProgressKey,
    destination: String,
    export: String,
}

impl FirstRun {
    /// The proof that `export` has never run: no record, no delivery, no checkpoint file, no slot.
    pub(super) fn of(
        config: &Config,
        export: &ExportConfig,
        state: &StateStore,
        config_path: &str,
        meta: Option<&mut (dyn Source + '_)>,
    ) -> Option<Self> {
        match CdcEngine::from(config.source.source_type) {
            CdcEngine::Postgres => {
                let held = HeldConnection(std::cell::RefCell::new(meta?));
                seeded!(
                    "cdc-first-run-probe-opens-its-own-connection",
                    {
                        let own = PgSlots {
                            url: config.source.resolve_url().ok()?,
                            tls: config.source.tls.as_ref(),
                        };
                        Self::proven(config, export, state, config_path, Some(&own))
                    },
                    Self::proven(config, export, state, config_path, Some(&held))
                )
            }
            _ => Self::proven(config, export, state, config_path, None),
        }
    }

    /// [`FirstRun::of`] against `server` for the slot.
    fn proven(
        config: &Config,
        export: &ExportConfig,
        state: &StateStore,
        config_path: &str,
        server: Option<&dyn SlotProbe>,
    ) -> Option<Self> {
        let cdc = export.cdc.as_ref()?;
        let key = ProgressKey::cdc(
            &export.name,
            &config.source.state_key(),
            &crate::config::cdc_captured_tables(export),
        );
        let destination = export.destination.state_key();
        if state.captured_tables(&key, &destination).ok()?.is_some()
            || state.cdc_delivery_recorded(&export.name).ok()?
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
            Some(server) => {
                let slot = cdc
                    .slot
                    .clone()
                    .unwrap_or_else(|| crate::config::DEFAULT_PG_SLOT.to_string());
                if server.exists(&slot).ok()? {
                    return None;
                }
                Some(slot)
            }
            None => None,
        };
        Some(Self {
            slot,
            checkpoint,
            key,
            destination,
            export: export.name.clone(),
        })
    }

    /// When `outcome` is a stop and the run delivered nothing, drop the slot, delete the checkpoint and forget the capture this run created; a stop that leaves a delivery keeps them and says so.
    pub(super) fn release_after(
        self,
        config: &Config,
        state: &StateStore,
        outcome: &Result<()>,
        baseline: BaselineLeft,
    ) {
        let server = match (&self.slot, CdcEngine::from(config.source.source_type)) {
            (Some(_), CdcEngine::Postgres) => config.source.resolve_url().ok().map(|url| PgSlots {
                url,
                tls: config.source.tls.as_ref(),
            }),
            _ => None,
        };
        self.release(
            state,
            outcome,
            baseline,
            server.as_ref().map(|s| s as &dyn SlotServer),
        );
    }

    /// [`FirstRun::release_after`] against `server` for the slot.
    fn release(
        self,
        state: &StateStore,
        outcome: &Result<()>,
        baseline: BaselineLeft,
        server: Option<&dyn SlotServer>,
    ) {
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
        if baseline.left {
            self.say_kept(Kept::Baseline, state, &baseline);
            return;
        }
        match state.cdc_delivery_recorded(&self.export) {
            Ok(false) => {}
            Ok(true) => {
                self.say_kept(Kept::Delivery, state, &baseline);
                return;
            }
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
            && let Err(e) = server.exists(slot).and_then(|there| match there {
                true => server.drop_slot(slot),
                false => Ok(()),
            })
        {
            not_released(
                &self.export,
                &format!("replication slot '{slot}'"),
                &e,
                &drop_slot_remedy(slot),
            );
        }
        if let Some(path) = &self.checkpoint
            && let Err(e) = remove_file(path)
        {
            not_released(
                &self.export,
                &format!("checkpoint '{}'", path.display()),
                &e,
                &delete_checkpoint_remedy(path),
            );
        }
        if let Err(e) = state.forget_captured_tables(&self.key, &self.destination) {
            let remedy = format!(
                "delete the `export_state` row of export '{}' from the state DB",
                self.export
            );
            not_released(&self.export, "capture record", &e, &remedy);
        }
    }
}

impl FirstRun {
    /// Tell the operator the stopped first run keeps its anchor, what the next run does, and the command that releases it.
    fn say_kept(&self, why: Kept, state: &StateStore, baseline: &BaselineLeft) {
        let next = baseline.next_run(state, &self.export);
        if let Some(message) = kept_message(
            &self.export,
            why,
            &next,
            self.slot.as_deref(),
            self.checkpoint.as_deref(),
        ) && seeded!("kept-first-run-anchor-says-nothing", false, true)
        {
            log::warn!("{message}");
        }
    }
}

/// Why a stopped first run keeps its anchor.
#[derive(Clone, Copy)]
enum Kept {
    /// A baseline leg committed a part or failed its verdict.
    Baseline,
    /// The state DB holds a delivery of the run.
    Delivery,
}

/// The step that drops `slot` on the source.
fn drop_slot_remedy(slot: &str) -> String {
    format!("run `SELECT pg_drop_replication_slot('{slot}')` on the source")
}

/// The step that deletes the checkpoint file at `path`.
fn delete_checkpoint_remedy(path: &std::path::Path) -> String {
    format!("delete the file '{}'", path.display())
}

/// The text of the warning for a stopped first run that keeps its anchor; `None` when no slot or checkpoint holds it.
fn kept_message(
    export: &str,
    why: Kept,
    next: &NextRun,
    slot: Option<&str>,
    checkpoint: Option<&std::path::Path>,
) -> Option<String> {
    let mut held = Vec::new();
    let mut release = Vec::new();
    if let Some(slot) = slot {
        held.push(format!(
            "replication slot '{slot}' (it holds WAL on the source until a run succeeds)"
        ));
        release.push(drop_slot_remedy(slot));
    }
    if let Some(path) = checkpoint {
        held.push(format!("checkpoint '{}'", path.display()));
        release.push(delete_checkpoint_remedy(path));
    }
    let after = match why {
        Kept::Baseline => "its baseline delivered part(s)",
        Kept::Delivery => "the state DB recorded a delivery",
    };
    (!held.is_empty()).then(|| {
        format!(
            "[{}] cdc: export '{export}' stopped on its first run after {after}; its anchor stays ({}), {}. To abandon the export instead, {} (the parts already written stay at the destination){}",
            crate::error::codes::SOURCE_CDC_ANCHOR_KEPT.id,
            held.join(" and "),
            next.says(),
            release.join(" and "),
            next.after_release(),
        )
    })
}

/// Remove `path`; an absent file is released already.
fn remove_file(path: &std::path::Path) -> Result<()> {
    match std::fs::remove_file(path) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e.into()),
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
    use super::*;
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
                true => Err(anyhow::anyhow!("server unreachable")),
                false => Ok(self.held.borrow().iter().any(|s| s == slot)),
            }
        }
    }

    impl SlotServer for FakeSlots {
        fn drop_slot(&self, slot: &str) -> Result<()> {
            match self.broken {
                true => Err(anyhow::anyhow!("slot is active")),
                false => {
                    self.held.borrow_mut().retain(|s| s != slot);
                    self.drops.borrow_mut().push(slot.to_string());
                    Ok(())
                }
            }
        }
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
        Err(anyhow::anyhow!("refused"))
    }

    const NO_BASELINE: BaselineLeft = BaselineLeft::none();

    /// A baseline of the one leg `orders` that left a part.
    fn orders_left_a_part() -> BaselineLeft {
        BaselineLeft {
            left: true,
            legs: vec![SnapshotKey {
                table: "orders".into(),
                prefix: "out/snapshot".into(),
            }],
        }
    }

    /// A leg summary that committed `parts` parts and whose verdict `failed` or not.
    fn leg(parts: usize, failed: bool) -> RunSummary {
        let mut s = crate::pipeline::job::synthetic_failed_summary(
            "o__snapshot_orders",
            &anyhow::anyhow!("stop"),
        );
        s.files_committed = parts;
        s.verdict_failed = failed;
        s
    }

    /// A baseline holds the anchor by one leg's committed part or failed verdict, never by having run.
    #[test]
    fn a_baseline_holds_the_anchor_by_its_parts_or_its_verdict() {
        let held = |legs: &[RunSummary]| BaselineLeft::of(&[], legs).left;
        assert_eq!(
            [
                held(&[]),
                held(&[leg(0, false)]),
                held(&[leg(0, false), leg(2, false)]),
                held(&[leg(0, true)]),
            ],
            [false, false, true, true]
        );
    }

    /// A stop after the baseline left parts keeps the slot, the checkpoint and the capture, and warns once with the code and the release commands.
    #[test]
    fn a_stop_after_baseline_parts_keeps_the_anchor_and_says_how_to_release_it() {
        use crate::pipeline::run::run_tail_tests::{
            captured_warnings_mentioning, install_warn_capture,
        };
        install_warn_capture();
        let dir = tempfile::tempdir().unwrap();
        let (path, config, export) = config_with(dir.path(), "anchor_kept_warn", PG_SOURCE);
        let state = StateStore::open_in_memory().unwrap();
        let slots = FakeSlots::holding(&[]);
        let first = FirstRun::proven(&config, &export, &state, &path, Some(&slots)).unwrap();
        slots.held.borrow_mut().push("s_o".into());
        write_checkpoint(dir.path());
        first.release(&state, &stopped(), orders_left_a_part(), Some(&slots));
        assert!(slots.exists("s_o").unwrap());
        assert!(dir.path().join("cdc/o.ckpt").exists());
        let said = captured_warnings_mentioning("export 'anchor_kept_warn'");
        assert_eq!(said.len(), 1, "{said:?}");
        assert!(
            said[0].starts_with("[RIVET_SOURCE_CDC_ANCHOR_KEPT] "),
            "{said:?}"
        );
        assert!(
            said[0].contains("run `SELECT pg_drop_replication_slot('s_o')` on the source"),
            "{said:?}"
        );
    }

    /// The text of the kept-anchor warning for a slot, a checkpoint, both and neither.
    #[test]
    fn the_kept_warning_names_what_holds_the_anchor_and_the_command_for_each() {
        let ckpt = std::path::Path::new("/c/o.ckpt");
        let again = NextRun::TakesAgain(vec!["orders".into()]);
        let say = |slot, checkpoint| kept_message("o", Kept::Baseline, &again, slot, checkpoint);
        assert_eq!(say(None, None), None);
        assert_eq!(
            say(Some("s_o"), None).as_deref(),
            Some(
                "[RIVET_SOURCE_CDC_ANCHOR_KEPT] cdc: export 'o' stopped on its first run after its baseline delivered part(s); its anchor stays (replication slot 's_o' (it holds WAL on the source until a run succeeds)), so the next run takes `orders` again and delivers every change made since. To abandon the export instead, run `SELECT pg_drop_replication_slot('s_o')` on the source (the parts already written stay at the destination)"
            )
        );
        assert_eq!(
            say(None, Some(ckpt)).as_deref(),
            Some(
                "[RIVET_SOURCE_CDC_ANCHOR_KEPT] cdc: export 'o' stopped on its first run after its baseline delivered part(s); its anchor stays (checkpoint '/c/o.ckpt'), so the next run takes `orders` again and delivers every change made since. To abandon the export instead, delete the file '/c/o.ckpt' (the parts already written stay at the destination)"
            )
        );
    }

    /// The consequence the warning states is the one the recorded `cdc_snapshot` rows give: a recorded baseline is not taken again.
    #[test]
    fn the_kept_warning_says_the_next_run_takes_a_table_only_when_its_baseline_is_not_recorded() {
        let state = StateStore::open_in_memory().unwrap();
        let baseline = orders_left_a_part();
        assert_eq!(
            baseline.next_run(&state, "o"),
            NextRun::TakesAgain(vec!["orders".into()])
        );
        state
            .mark_snapshot_done("o", "orders", "out/snapshot", "r1")
            .unwrap();
        assert_eq!(baseline.next_run(&state, "o"), NextRun::ContinuesFromAnchor);
        assert_eq!(
            BaselineLeft::none().next_run(&state, "o"),
            NextRun::NoBaseline
        );
        let said = kept_message(
            "o",
            Kept::Baseline,
            &NextRun::ContinuesFromAnchor,
            Some("s_o"),
            None,
        )
        .unwrap();
        assert!(
            said.contains(
                "its anchor stays (replication slot 's_o' (it holds WAL on the source until a run succeeds)), so the next run takes no table again: it continues from the anchor and delivers every change made since. To abandon"
            ),
            "{said}"
        );
        assert!(
            said.contains(
                "run `SELECT pg_drop_replication_slot('s_o')` on the source (the parts already written stay at the destination). The baseline stays recorded in the state DB, so a run after the release is refused (exit 5) until the stream is re-baselined. Re-baseline the stream in one run: delete the checkpoint file"
            ) && said.contains("delete the export's `cdc_snapshot` rows"),
            "{said}"
        );
    }

    /// A stop that kept the anchor because the state holds only a delivery says so, and names no baseline part.
    #[test]
    fn a_stop_after_a_stream_part_says_a_delivery_was_recorded_not_a_baseline_part() {
        use crate::pipeline::run::run_tail_tests::{
            captured_warnings_mentioning, install_warn_capture,
        };
        install_warn_capture();
        let dir = tempfile::tempdir().unwrap();
        let (path, config, export) = config_with(dir.path(), "anchor_kept_stream", PG_SOURCE);
        let state = StateStore::open_in_memory().unwrap();
        let slots = FakeSlots::holding(&[]);
        let first = FirstRun::proven(&config, &export, &state, &path, Some(&slots)).unwrap();
        slots.held.borrow_mut().push("s_o".into());
        state
            .record_file(crate::state::FilePart {
                run_id: "r1",
                export_name: "anchor_kept_stream",
                file_name: "cdc-0",
                rows: 1,
                bytes: 1,
                format: "parquet",
                compression: None,
                cursor_high: None,
            })
            .unwrap();
        first.release(&state, &stopped(), NO_BASELINE, Some(&slots));
        let said = captured_warnings_mentioning("export 'anchor_kept_stream'");
        assert_eq!(said.len(), 1, "{said:?}");
        assert!(
            said[0].contains("stopped on its first run after the state DB recorded a delivery; its anchor stays (replication slot 's_o'")
                && said[0].contains("so the next run takes no table again: it continues from the anchor"),
            "{said:?}"
        );
        assert!(!said[0].contains("baseline"), "{said:?}");
    }

    /// An export nothing has touched is proven a first run, with its slot and checkpoint path.
    #[test]
    fn an_untouched_export_is_proven_a_first_run() {
        let dir = tempfile::tempdir().unwrap();
        let (path, config, export) = config_in(dir.path());
        let state = StateStore::open_in_memory().unwrap();
        let slots = FakeSlots::holding(&["another"]);
        let first = FirstRun::proven(&config, &export, &state, &path, Some(&slots)).unwrap();
        assert_eq!(first.slot.as_deref(), Some("s_o"));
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
            FirstRun::proven(&config, &export, &state, &path, Some(&slots)).is_some()
        };
        assert!(prove(&|_, _, _, _| {}));
        assert!(!prove(&|_, c, e, s| {
            s.record_captured_tables(&key_of(c, e), &e.destination.state_key())
                .unwrap();
        }));
        assert!(!prove(&|_, _, _, s| {
            s.mark_snapshot_done("o", "orders", "out/snapshot", "r1")
                .unwrap();
        }));
        assert!(!prove(&|_, _, _, s| {
            s.record_file(crate::state::FilePart {
                run_id: "r1",
                export_name: "o",
                file_name: "cdc-0",
                rows: 1,
                bytes: 1,
                format: "parquet",
                compression: None,
                cursor_high: None,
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
        assert!(FirstRun::proven(&config, &export, &state, &path, Some(&held)).is_none());
        let broken = FakeSlots {
            broken: true,
            ..FakeSlots::holding(&[])
        };
        assert!(FirstRun::proven(&config, &export, &state, &path, Some(&broken)).is_none());
        std::fs::create_dir_all(dir.path().join("cdc")).unwrap();
        std::fs::write(dir.path().join("cdc/o.ckpt"), "{not json").unwrap();
        let none = FakeSlots::holding(&[]);
        assert!(FirstRun::proven(&config, &export, &state, &path, Some(&none)).is_none());
    }

    /// A stop on a first run drops the slot, deletes the checkpoint and forgets the capture.
    #[test]
    fn a_stop_on_a_first_run_releases_what_the_run_created_and_a_success_keeps_it() {
        for outcome_is_stop in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let (path, config, export) = config_in(dir.path());
            let state = StateStore::open_in_memory().unwrap();
            let slots = FakeSlots::holding(&[]);
            let first = FirstRun::proven(&config, &export, &state, &path, Some(&slots)).unwrap();
            slots.held.borrow_mut().push("s_o".into());
            write_checkpoint(dir.path());
            let key = key_of(&config, &export);
            let dest = export.destination.state_key();
            state.record_captured_tables(&key, &dest).unwrap();
            let outcome = if outcome_is_stop { stopped() } else { Ok(()) };
            first.release(&state, &outcome, NO_BASELINE, Some(&slots));
            let kept = !outcome_is_stop;
            assert_eq!(slots.exists("s_o").unwrap(), kept);
            assert_eq!(dir.path().join("cdc/o.ckpt").exists(), kept);
            assert_eq!(state.captured_tables(&key, &dest).unwrap().is_some(), kept);
        }
    }

    /// A stop after a baseline or a durable part keeps the anchor those deliveries are tied to.
    #[test]
    fn a_stop_after_a_delivery_keeps_the_anchor() {
        let dir = tempfile::tempdir().unwrap();
        let (path, config, export) = config_in(dir.path());
        let state = StateStore::open_in_memory().unwrap();
        let slots = FakeSlots::holding(&[]);
        let first = FirstRun::proven(&config, &export, &state, &path, Some(&slots)).unwrap();
        slots.held.borrow_mut().push("s_o".into());
        write_checkpoint(dir.path());
        state
            .mark_snapshot_done("o", "orders", "out/snapshot", "r1")
            .unwrap();
        first.release(&state, &stopped(), NO_BASELINE, Some(&slots));
        assert!(slots.exists("s_o").unwrap());
        assert!(dir.path().join("cdc/o.ckpt").exists());
        assert!(slots.drops.borrow().is_empty());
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
            Some(&FakeSlots::holding(&[])),
        )
        .unwrap();
        write_checkpoint(dir.path());
        let key = key_of(&config, &export);
        let dest = export.destination.state_key();
        state.record_captured_tables(&key, &dest).unwrap();
        let broken = FakeSlots {
            broken: true,
            ..FakeSlots::holding(&["s_o"])
        };
        first.release(&state, &stopped(), NO_BASELINE, Some(&broken));
        assert!(!dir.path().join("cdc/o.ckpt").exists());
        assert!(state.captured_tables(&key, &dest).unwrap().is_none());
    }

    /// The warning names the export, the part that stayed, its cause, and the remedy.
    #[test]
    fn the_warning_for_a_part_that_stayed_names_its_code_cause_and_remedy() {
        assert_eq!(
            not_released_message(
                "o",
                "replication slot 's_o'",
                &anyhow::anyhow!("slot is active"),
                "run `SELECT pg_drop_replication_slot('s_o')` on the source"
            ),
            "[RIVET_SOURCE_CDC_ANCHOR_NOT_RELEASED] cdc: export 'o' stopped on its first run and its replication slot 's_o' could not be released: slot is active; run `SELECT pg_drop_replication_slot('s_o')` on the source, or leave it: the next run of the export reuses it"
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
        let first = FirstRun::of(&config, &export, &state, &path, None).unwrap();
        assert_eq!(first.slot, None);
        assert_eq!(first.checkpoint, Some(dir.path().join("./cdc/o.ckpt")));
        assert_eq!(first.export, "o");
        write_checkpoint(dir.path());
        assert!(FirstRun::of(&config, &export, &state, &path, None).is_none());
    }

    /// A source holding `slots` that counts how often it is asked about one.
    struct HeldSource {
        slots: Vec<String>,
        asked: usize,
        broken: bool,
    }

    impl HeldSource {
        fn holding(slots: &[&str]) -> Self {
            Self {
                slots: slots.iter().map(|s| s.to_string()).collect(),
                asked: 0,
                broken: false,
            }
        }
    }

    impl Source for HeldSource {
        fn export(
            &mut self,
            _request: &crate::source::ExportRequest<'_>,
            _sink: &mut dyn crate::source::BatchSink,
        ) -> Result<()> {
            unreachable!("a first-run proof exports nothing")
        }

        fn query_scalar(&mut self, _sql: &str) -> Result<Option<String>> {
            unreachable!("a first-run proof reads no scalar")
        }

        fn type_mappings(
            &mut self,
            _query: &str,
            _overrides: &crate::types::ColumnOverrides,
        ) -> Result<Vec<crate::types::TypeMapping>> {
            unreachable!("a first-run proof reads no types")
        }

        fn replication_slot_exists(&mut self, slot: &str) -> Result<bool> {
            self.asked += 1;
            match self.broken {
                true => Err(anyhow::anyhow!("connection lost")),
                false => Ok(self.slots.iter().any(|s| s == slot)),
            }
        }
    }

    /// The proof asks the connection the run holds, once, and a slot there or a broken connection withholds it.
    #[test]
    fn the_slot_is_asked_on_the_connection_the_run_holds() {
        let dir = tempfile::tempdir().unwrap();
        let (path, config, export) = config_in(dir.path());
        let state = StateStore::open_in_memory().unwrap();
        let mut held = HeldSource::holding(&["another"]);
        let first = FirstRun::of(&config, &export, &state, &path, Some(&mut held)).unwrap();
        assert_eq!(first.slot.as_deref(), Some("s_o"));
        assert_eq!(held.asked, 1);
        let mut there = HeldSource::holding(&["s_o"]);
        assert!(FirstRun::of(&config, &export, &state, &path, Some(&mut there)).is_none());
        assert_eq!(there.asked, 1);
        let mut broken = HeldSource {
            broken: true,
            ..HeldSource::holding(&[])
        };
        assert!(FirstRun::of(&config, &export, &state, &path, Some(&mut broken)).is_none());
    }

    /// A stream with a stored delivery asks no connection, and an engine with no slots asks none either.
    #[test]
    fn no_connection_is_asked_when_the_state_or_the_engine_answers() {
        let dir = tempfile::tempdir().unwrap();
        let (path, config, export) = config_in(dir.path());
        let state = StateStore::open_in_memory().unwrap();
        state
            .record_captured_tables(&key_of(&config, &export), &export.destination.state_key())
            .unwrap();
        let mut held = HeldSource::holding(&[]);
        assert!(FirstRun::of(&config, &export, &state, &path, Some(&mut held)).is_none());
        assert_eq!(held.asked, 0);
        let other = tempfile::tempdir().unwrap();
        let (path, config, export) = config_with(other.path(), "o", MYSQL_SOURCE);
        let state = StateStore::open_in_memory().unwrap();
        let mut held = HeldSource::holding(&[]);
        let first = FirstRun::of(&config, &export, &state, &path, Some(&mut held)).unwrap();
        assert_eq!(first.slot, None);
        assert_eq!(held.asked, 0);
    }

    /// A PostgreSQL source whose server cannot be asked is not proven a first run.
    #[test]
    fn a_postgres_source_that_cannot_be_probed_is_not_proven_a_first_run() {
        let dir = tempfile::tempdir().unwrap();
        let (path, config, export) = config_with(dir.path(), "o", PG_DOWN_SOURCE);
        let state = StateStore::open_in_memory().unwrap();
        assert!(FirstRun::of(&config, &export, &state, &path, None).is_none());
    }

    /// The server handle reports a server it cannot reach as an error, never as a slot that is there or gone.
    #[test]
    fn an_unreachable_server_is_an_error_for_both_slot_calls() {
        let server = PgSlots {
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
            let first = FirstRun::of(&config, &export, &state, &path, None).unwrap();
            write_checkpoint(dir.path());
            let key = key_of(&config, &export);
            let dest = export.destination.state_key();
            state.record_captured_tables(&key, &dest).unwrap();
            let outcome = if outcome_is_stop { stopped() } else { Ok(()) };
            first.release_after(&config, &state, &outcome, NO_BASELINE);
            let kept = !outcome_is_stop;
            assert_eq!(dir.path().join("cdc/o.ckpt").exists(), kept);
            assert_eq!(state.captured_tables(&key, &dest).unwrap().is_some(), kept);
        }
    }

    /// A slot the real server handle cannot reach is warned with its code and remedy, and the rest is still released.
    #[test]
    fn the_real_release_warns_for_a_slot_it_cannot_reach_and_releases_the_rest() {
        use crate::pipeline::run::run_tail_tests::{
            captured_warnings_mentioning, install_warn_capture,
        };
        install_warn_capture();
        let dir = tempfile::tempdir().unwrap();
        let (_, config, export) = config_with(dir.path(), "anchor_release_warn", PG_DOWN_SOURCE);
        let state = StateStore::open_in_memory().unwrap();
        let first = FirstRun {
            slot: Some("s_o".to_string()),
            checkpoint: Some(dir.path().join("cdc/o.ckpt")),
            key: key_of(&config, &export),
            destination: export.destination.state_key(),
            export: export.name.clone(),
        };
        write_checkpoint(dir.path());
        let key = key_of(&config, &export);
        let dest = export.destination.state_key();
        state.record_captured_tables(&key, &dest).unwrap();
        first.release_after(&config, &state, &stopped(), NO_BASELINE);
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
        assert!(
            said[0].contains("SELECT pg_drop_replication_slot('s_o')"),
            "{said:?}"
        );
        assert!(!dir.path().join("cdc/o.ckpt").exists());
        assert!(state.captured_tables(&key, &dest).unwrap().is_none());
    }
}
