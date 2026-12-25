//! What a CDC stream is refused before its first write, asked in one order by `run`, `check`, `doctor` and `plan`.

use super::cdc_job::{
    RunGrants, SnapshotTarget, cdc_tables, checkpoint_of, dir_of, export_args,
    refuse_lost_file_anchor, refuse_mixed_id_types, refuse_unmet_prerequisites,
    rejoins_over_a_baseline, resolve_grants, snapshot_leg, snapshot_plan, snapshot_targets,
    writes_before_the_drain,
};
use super::cdc_tables::{CapturedNumbers, refuse_replaced_tables};
use crate::config::{Config, ExportConfig};
use crate::error::Result;
use crate::source::cdc::PriorRun;
use crate::source::engine_interface::{CdcAnchor, Engines};
use crate::state::{ProgressKey, StateStore};

/// One CDC export and what its admission is asked against.
#[derive(Clone, Copy)]
pub struct Stream<'a> {
    pub engines: Engines,
    pub config: &'a Config,
    pub export: &'a ExportConfig,
    pub config_path: &'a str,
}

/// A CDC export that passed every refusal its run meets before the first write; only [`AdmittedStream::of`] makes one, and the run takes nothing else.
pub struct AdmittedStream<'a> {
    stream: Stream<'a>,
    baselines: Baselines,
    /// The tables whose baseline is not taken yet, by their place in the export.
    pending: Vec<usize>,
    prior: PriorRun,
    grants: Option<RunGrants>,
    captured: Option<CapturedNumbers>,
}

impl<'a> AdmittedStream<'a> {
    /// Admit `stream` over what `state` and its source hold now; writes nothing.
    pub fn of(
        stream: Stream<'a>,
        state: Option<&StateStore>,
        src: Option<&mut (dyn crate::source::Source + 'static)>,
        validated: bool,
    ) -> Result<Self> {
        let Stream {
            engines,
            config,
            export,
            config_path,
        } = stream;
        let mut admitted = Self::surveyed(stream, state)?;
        let legs = admitted.legs(None)?;
        let baseline_first = writes_before_the_drain(&legs);
        if baseline_first {
            if validated {
                super::planning::refuse_unvalidatable_export(export)?;
            }
            refuse_unmet_prerequisites(engines, config, export)?;
        }
        admitted.at_its_anchor(|engine, at| engine.refuse_a_lost_cdc_position(at))?;
        if let Some(state) = state {
            refuse_lost_file_anchor(config, export, state, config_path)?;
            admitted.captured = Some(refuse_replaced_tables(
                engines,
                config,
                export,
                state,
                config_path,
                src,
                &legs,
            )?);
        }
        if baseline_first {
            refuse_mixed_id_types(engines, config, export, dir_of(config_path))?;
        }
        Ok(admitted)
    }

    /// `stream` with what its last run left, refused when another export holds its checkpoint or a table rejoins over its baseline.
    fn surveyed(stream: Stream<'a>, state: Option<&StateStore>) -> Result<Self> {
        let Stream {
            engines,
            config,
            export,
            config_path,
        } = stream;
        let checkpoint = checkpoint_of(config_path, export);
        if let Some((ckpt, me)) = &checkpoint {
            crate::source::cdc::checkpoint_identity::refuse_a_shared_checkpoint(ckpt, me)?;
        }
        let grants = resolve_grants(engines, config, export)?;
        let baselines = Baselines::read(engines, config, export, state)?;
        if let Some(state) = state {
            baselines.refuse_a_rejoined_table(config, export, state)?;
        }
        let resumes = match &checkpoint {
            Some((ckpt, _)) => crate::source::cdc::Position::load(ckpt)?.is_some(),
            None => false,
        };
        let (pending, prior) = snapshot_plan(&baselines.done(), resumes);
        Ok(Self {
            stream,
            baselines,
            pending,
            prior,
            grants,
            captured: None,
        })
    }

    /// What the run would go on to refuse when it opens the stream and reads its log, else its baseline legs; writes nothing.
    pub(super) fn rehearse(self) -> Result<Vec<ExportConfig>> {
        let Stream {
            engines,
            config,
            export,
            ..
        } = self.stream;
        let legs = self.legs(None)?;
        if !writes_before_the_drain(&legs) {
            seeded!(
                "doctor-green-where-the-run-refuses",
                Ok(()),
                refuse_unmet_prerequisites(engines, config, export)
            )?;
        }
        self.at_its_anchor(|engine, at| engine.refuse_a_removed_cdc_table(at))?;
        Ok(legs)
    }

    /// Pin the stream's anchor and record what it captures; the baseline legs the run takes before the drain.
    pub fn begin(&self, state: &StateStore) -> Result<Vec<ExportConfig>> {
        let Stream {
            config,
            export,
            config_path,
            ..
        } = self.stream;
        let captures_changes_only = export
            .cdc
            .as_ref()
            .is_some_and(|cdc| cdc.captures_changes_only());
        let mut anchored_at = None;
        if !captures_changes_only {
            self.baselines.mark_the_unmarked(state, export)?;
            self.at_its_anchor(|engine, at| engine.ensure_cdc_anchor(at))?;
            let (tables, _) = cdc_tables(export)?;
            let capture = ProgressKey::cdc(&export.name, &config.source.state_key(), &tables);
            state.record_captured_tables(&capture, &export.destination.state_key())?;
            anchored_at = checkpoint_of(config_path, export)
                .and_then(|(ckpt, _)| crate::source::cdc::Position::load(&ckpt).ok().flatten())
                .map(|p| p.0.to_string());
        }
        if let Some(captured) = &self.captured {
            captured.record(state)?;
        }
        self.legs(anchored_at.as_deref())
    }

    /// Record which tables the stream read after a run that ended in `outcome`.
    pub(super) fn keep(&self, state: &StateStore, outcome: &Result<()>) {
        if let Some(captured) = &self.captured {
            captured.keep(state, outcome);
        }
    }

    /// The grants every part of the run takes.
    pub(super) fn grants(&self) -> Option<RunGrants> {
        self.grants.clone()
    }

    /// The baseline leg of each pending table, stamped with the position the stream is `anchored_at`.
    fn legs(&self, anchored_at: Option<&str>) -> Result<Vec<ExportConfig>> {
        let Stream { config, export, .. } = self.stream;
        let recipes = crate::config::resolve_backfill(export, &config.exports).map_err(|why| {
            crate::error::coded(crate::error::codes::CONFIG_CDC_SHAPE_INVALID, why)
        })?;
        let grants = self.grants.as_ref();
        let targets = self.pending.iter().map(|&i| &self.baselines.targets[i]);
        targets
            .map(|target| snapshot_leg(config, export, target, &recipes, grants, anchored_at))
            .collect()
    }

    /// Ask this stream's engine `what` of the anchor the stream reads from.
    fn at_its_anchor(
        &self,
        what: impl FnOnce(
            &dyn crate::source::engine_interface::EngineInterface,
            &CdcAnchor<'_>,
        ) -> Result<()>,
    ) -> Result<()> {
        let Stream {
            engines,
            config,
            export,
            config_path,
        } = self.stream;
        let cdc = export.cdc.clone().unwrap_or_default();
        let (tables, _) = cdc_tables(export)?;
        let url = config.source.resolve_url()?;
        let checkpoint = checkpoint_of(config_path, export).map(|(ckpt, _)| ckpt);
        what(
            (engines.of)(config.source.source_type),
            &CdcAnchor {
                url: url.expose(),
                slot: cdc
                    .slot
                    .as_deref()
                    .unwrap_or(crate::config::DEFAULT_PG_SLOT),
                publication: cdc.publication.as_deref(),
                tables: &tables,
                capture_instance: cdc.capture_instance.as_deref(),
                checkpoint: checkpoint.as_deref(),
                tls: config.source.tls.as_ref(),
                prior: self.prior,
                export_args: Some(&export_args(config_path, &export.name)),
            },
        )
    }
}

/// The baseline legs `stream` still has to take, asked of no source.
#[cfg(any(test, feature = "testkit"))]
pub fn pending_legs(stream: Stream<'_>, state: Option<&StateStore>) -> Result<Vec<ExportConfig>> {
    AdmittedStream::surveyed(stream, state)?.legs(None)
}

/// Whether the baseline of `target` is taken, its missing marker written first as a run writes it.
#[cfg(test)]
pub(super) fn taken(
    target: SnapshotTarget,
    export: &ExportConfig,
    state: &StateStore,
) -> Result<bool> {
    let baselines = Baselines::of(vec![target], export, Some(state))?;
    baselines.mark_the_unmarked(state, export)?;
    Ok(baselines.done() == [true])
}

/// What each captured table's baseline left behind: its leg's target, the state row and the `_SUCCESS` marker.
#[derive(Default)]
struct Baselines {
    targets: Vec<SnapshotTarget>,
    recorded: Vec<bool>,
    marked: Vec<bool>,
}

impl Baselines {
    /// The baselines of `export` as `state` and the destination record them; none for a stream that captures changes only.
    fn read(
        engines: Engines,
        config: &Config,
        export: &ExportConfig,
        state: Option<&StateStore>,
    ) -> Result<Self> {
        let cdc = export.cdc.clone().unwrap_or_default();
        if cdc.captures_changes_only() {
            return Ok(Self::default());
        }
        let (tables, multi) = cdc_tables(export)?;
        let targets = snapshot_targets(engines, config, export, &tables, multi)?;
        Self::of(targets, export, state)
    }

    /// What `state` and each destination of `targets` record.
    fn of(
        targets: Vec<SnapshotTarget>,
        export: &ExportConfig,
        state: Option<&StateStore>,
    ) -> Result<Self> {
        let (mut recorded, mut marked) = (Vec::new(), Vec::new());
        for target in &targets {
            let dest = crate::destination::create_destination(&target.dcfg)?;
            marked.push(dest.head("_SUCCESS")?.is_some());
            let row = |state: &StateStore| {
                state.snapshot_done(&export.name, &target.label, &target.dcfg.state_key())
            };
            recorded.push(seeded!(
                "bucket-cleanup-retakes-the-baseline",
                false,
                state.map(row).transpose()?.unwrap_or(false)
            ));
        }
        Ok(Self {
            targets,
            recorded,
            marked,
        })
    }

    /// Whether each table's baseline is recorded or marked, in the order of the tables.
    fn done(&self) -> Vec<bool> {
        let both = self.recorded.iter().zip(&self.marked);
        both.map(|(recorded, marked)| *recorded || *marked)
            .collect()
    }

    /// Write the marker of every baseline that is recorded without one.
    fn mark_the_unmarked(&self, state: &StateStore, export: &ExportConfig) -> Result<()> {
        let flags = self.recorded.iter().zip(&self.marked);
        for (target, (recorded, marked)) in self.targets.iter().zip(flags) {
            if *recorded && !*marked {
                mark_an_unmarked_baseline(state, export, target)?;
            }
        }
        Ok(())
    }

    /// Refuse a table that comes back to the stream over a baseline taken before it left; writes nothing.
    fn refuse_a_rejoined_table(
        &self,
        config: &Config,
        export: &ExportConfig,
        state: &StateStore,
    ) -> Result<()> {
        let tables: Vec<String> = self.targets.iter().map(|t| t.label.clone()).collect();
        let capture = ProgressKey::cdc(&export.name, &config.source.state_key(), &tables);
        let captured = seeded!(
            "baseline-mark-outlives-capture",
            tables.clone(),
            state
                .captured_tables(&capture, &export.destination.state_key())?
                .unwrap_or_else(|| tables.clone())
        );
        let Some(i) = rejoins_over_a_baseline(&captured, &tables, &self.done()) else {
            return Ok(());
        };
        let t = &tables[i];
        let snap = super::finalize::destination_uri_for_manifest(&self.targets[i].dcfg);
        let snap = snap.trim_end_matches('/');
        let dir = snap.strip_suffix("/snapshot").unwrap_or(snap);
        crate::rivet_bail!(
            crate::error::codes::STATE_CDC_TABLE_REJOINED,
            "export '{}': table `{t}` is not among the tables this stream captured on its last \
             run ({}), but a baseline is already recorded complete where its own would go (the \
             state DB's `cdc_snapshot` row or `{snap}/_SUCCESS`) — its baseline would be \
             skipped, and no change made to `{t}` while it was out of the capture was read; \
             nothing was read or written.\n  \
             Hint: re-baseline `{t}`: move every file out of `{dir}` (the snapshot/_SUCCESS \
             marker goes with them); delete the `cdc_snapshot` row of export '{}', table `{t}` \
             from the state DB; and if a warehouse load consumes this stream, truncate that \
             table's `__changes` table before the next load. The next run reads `{t}` in full \
             and captures it from there.",
            export.name,
            captured.join(", "),
            export.name,
        );
    }
}

/// Write the run copy and `_SUCCESS` that the runs of a recorded baseline left missing.
fn mark_an_unmarked_baseline(
    state: &StateStore,
    export: &ExportConfig,
    target: &SnapshotTarget,
) -> Result<()> {
    let key = target.dcfg.state_key();
    let leg = match state.snapshot_run_id(&export.name, &target.label, &key)? {
        Some(run) => state.get_metric_by_run_id(&run)?,
        None => None,
    };
    leg.map_or(Ok(()), |leg| {
        let family = export.family();
        super::finalize::mark_unmarked_runs_of(state, &leg.export_name, &target.dcfg, &family)
            .stop()
    })
}
