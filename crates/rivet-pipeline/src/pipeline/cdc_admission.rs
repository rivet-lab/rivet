//! What a CDC stream is refused before its first write, asked in one order by `run`, `check`, `doctor` and `plan`.

use crate::config::{Config, ExportConfig};
use crate::error::Result;
use crate::pipeline::cdc_job::{
    RunGrants, SnapshotTarget, at_the_anchor, baseline_is_marked, captures_changes_only,
    cdc_tables, checkpoint_of, dir_of, refuse_lost_file_anchor, refuse_mixed_id_types,
    refuse_unmet_prerequisites, rejoins_over_a_baseline, resolve_grants, snapshot_leg,
    snapshot_plan, snapshot_targets, writes_before_the_drain,
};
use crate::pipeline::cdc_tables::{CapturedNumbers, refuse_replaced_tables};
use crate::pipeline::finalize;
use crate::pipeline::planning;
use crate::source::cdc::PriorRun;
use crate::source::engine_interface::{
    CdcAnchor, EngineInterface, Engines, KeptConnections, NothingKept,
};
use crate::state::{ProgressKey, StateStore};

/// One CDC export and what its admission is asked against.
#[derive(Clone, Copy)]
pub struct Stream<'a> {
    pub engines: Engines,
    pub config: &'a Config,
    pub export: &'a ExportConfig,
    pub config_path: &'a str,
    /// The connections its questions are asked over.
    pub kept: &'a dyn KeptConnections,
}

impl<'a> Stream<'a> {
    /// The stream of `export`, asked about outside a run.
    pub fn alone(
        engines: Engines,
        config: &'a Config,
        export: &'a ExportConfig,
        config_path: &'a str,
    ) -> Self {
        Self {
            engines,
            config,
            export,
            config_path,
            kept: &NothingKept,
        }
    }
}

/// Who asks the admission of a stream.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Asker {
    /// `check`, `doctor` or `plan`: no stream is opened after it.
    Rehearsal,
    /// `run`, with or without `--validate`/`--reconcile`.
    Run { validated: bool },
}

impl Asker {
    /// The run started with `opts`.
    pub(super) fn of_run(opts: &crate::pipeline::RunOptions<'_>) -> Self {
        Self::Run {
            validated: opts.validate || opts.reconcile,
        }
    }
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
    /// The run opens its log at once, so what the open refuses is not asked on connections of its own.
    opens_at_once: bool,
}

impl<'a> AdmittedStream<'a> {
    /// Admit `stream` over what `state` and its source hold now; writes nothing.
    pub fn of(
        stream: Stream<'a>,
        state: Option<&StateStore>,
        src: Option<&mut (dyn crate::source::Source + 'static)>,
        asker: Asker,
    ) -> Result<Self> {
        let Stream {
            engines,
            config,
            export,
            config_path,
            ..
        } = stream;
        let mut admitted = Self::surveyed(stream, state)?;
        let legs = admitted.legs(None)?;
        let baseline_first = writes_before_the_drain(&legs);
        if baseline_first && asker == (Asker::Run { validated: true }) {
            planning::refuse_unvalidatable_export(export)?;
        }
        if baseline_first {
            refuse_mixed_id_types(engines, config, export, dir_of(config_path))?;
        }
        admitted.opens_at_once = asker != Asker::Rehearsal && !baseline_first;
        if !admitted.opens_at_once {
            admitted.refuse_what_the_open_refuses()?;
        }
        if let Some(state) = state {
            let captured =
                refuse_lost_file_anchor(config, export, state, config_path).and_then(|()| {
                    refuse_replaced_tables(engines, config, export, state, config_path, src, &legs)
                });
            admitted.captured = Some(captured.map_err(|e| admitted.first_refusal(e))?);
        }
        if baseline_first && asker != Asker::Rehearsal {
            admitted.refuse_override_of_no_column()?;
        }
        Ok(admitted)
    }

    /// Refuse a source the capture open would refuse, then a position it could not go on from.
    fn refuse_what_the_open_refuses(&self) -> Result<()> {
        seeded!(
            "doctor-green-where-the-run-refuses",
            Ok(()),
            refuse_unmet_prerequisites(self.stream)
        )?;
        self.at_its_anchor(|engine, at| engine.refuse_a_lost_cdc_position(at))
    }

    /// What a rehearsal says of a run stopped by `later`: the refusal left to the open comes first when both hold.
    pub(super) fn first_refusal(&self, later: anyhow::Error) -> anyhow::Error {
        if !self.opens_at_once {
            return later;
        }
        self.refuse_what_the_open_refuses().err().unwrap_or(later)
    }

    /// `stream` with what its last run left, refused when another export holds its checkpoint or a table rejoins over its baseline.
    fn surveyed(stream: Stream<'a>, state: Option<&StateStore>) -> Result<Self> {
        let Stream {
            config,
            export,
            config_path,
            ..
        } = stream;
        let checkpoint = checkpoint_of(config_path, export);
        if let Some((ckpt, me)) = &checkpoint {
            crate::source::cdc::checkpoint_identity::refuse_a_shared_checkpoint(ckpt, me)?;
        }
        let grants = resolve_grants(stream)?;
        let baselines = Baselines::read(stream, state)?;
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
            opens_at_once: false,
        })
    }

    /// What the run would go on to refuse when it reads its log, else its baseline legs; writes nothing.
    pub(super) fn rehearse(self, state: Option<&StateStore>) -> Result<Vec<ExportConfig>> {
        let legs = self.legs(None)?;
        self.at_its_anchor(|engine, at| engine.refuse_a_removed_cdc_table(at))?;
        if let Some(state) = state {
            crate::pipeline::cdc_added::refuse_ahead(self.stream, state, &self.pending)?;
        }
        self.refuse_override_of_no_column()?;
        Ok(legs)
    }

    /// Refuse a `columns:` key no captured table has, as the run refuses it once it has read them all; a table whose columns cannot be read is left to the step that reads it.
    fn refuse_override_of_no_column(&self) -> Result<()> {
        let Stream {
            engines,
            config,
            export,
            ..
        } = self.stream;
        let overrides = crate::pipeline::load_spec::declared_overrides(config, export)?;
        if overrides.is_empty() {
            return Ok(());
        }
        let (tables, multi) = cdc_tables(export)?;
        let url = config.source.resolve_url()?;
        let open = (engines.of)(config.source.source_type);
        let meta = crate::pipeline::cdc::CaptureMeta::Open(open);
        let tls = config.source.tls.as_ref();
        let mut resolver = crate::pipeline::cdc::schema_resolver(engines, meta, open, &url, tls)?;
        let mut read = Vec::with_capacity(tables.len());
        for target in snapshot_targets(self.stream, &tables, multi)? {
            let readable = self.grants.as_ref().and_then(|g| g.get(&target.label));
            let of_table = crate::types::overrides_for_unit(&overrides, Some(&target.label));
            match resolver.resolve(&target.read, &of_table, readable) {
                Ok(columns) => read.push((target.label, columns)),
                Err(e) => {
                    log::debug!(
                        "cdc: the columns of `{}` are judged by the run: {e:#}",
                        target.label
                    );
                    return Ok(());
                }
            }
        }
        refuse_overrides_outside(&overrides, read.iter().map(|(t, c)| (t.as_str(), c)))
    }

    /// Pin the stream's anchor and record what it captures; the baseline legs the run takes before the drain.
    pub fn begin(&self, state: &StateStore) -> Result<Vec<ExportConfig>> {
        let Stream {
            config,
            export,
            config_path,
            ..
        } = self.stream;
        let mut anchored_at = None;
        if !captures_changes_only(export) {
            self.baselines.settle_the_recorded(state, export)?;
            self.at_its_anchor(|engine, at| engine.ensure_cdc_anchor(at))
                .map_err(|e| self.first_refusal(e))?;
            let (tables, _) = cdc_tables(export)?;
            let capture = ProgressKey::cdc(&export.name, &config.source.state_key(), &tables);
            state
                .baselines()
                .record_captured_tables(&capture, &export.destination.state_key())?;
            anchored_at = checkpoint_of(config_path, export)
                .and_then(|(ckpt, _)| crate::source::cdc::Position::load(&ckpt).ok().flatten())
                .map(|p| p.0.to_string());
        }
        if let Some(captured) = &self.captured {
            captured.record_marks(export, state)?;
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

    /// The stream that was admitted.
    pub(super) fn stream(&self) -> Stream<'a> {
        self.stream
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
        let targets = &self.baselines.targets;
        self.pending
            .iter()
            .map(|&i| {
                let target = targets.get(i).ok_or_else(|| {
                    crate::error::coded(
                        crate::error::codes::INTERNAL_RUN_INVARIANT,
                        format!("cdc: no target for captured table {i}, which owes a baseline"),
                    )
                })?;
                snapshot_leg(config, export, target, &recipes, grants, anchored_at)
            })
            .collect()
    }

    /// Ask this stream's engine `what` of the anchor the stream reads from.
    fn at_its_anchor(
        &self,
        what: impl FnOnce(&dyn EngineInterface, &CdcAnchor<'_>) -> Result<()>,
    ) -> Result<()> {
        at_the_anchor(self.stream, self.prior, what)
    }
}

/// Refuse a key of `overrides` that none of the captured `tables` it applies to has.
pub(super) fn refuse_overrides_outside<'t>(
    overrides: &crate::types::ColumnOverrides,
    tables: impl Iterator<Item = (&'t str, &'t Vec<crate::types::TypeMapping>)>,
) -> Result<()> {
    let tables: Vec<(&str, Vec<&str>)> = tables
        .map(|(t, columns)| (t, columns.iter().map(|m| m.column_name.as_str()).collect()))
        .collect();
    crate::types::refuse_override_of_no_column(overrides.keys(), &tables)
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
    baselines.settle_the_recorded(state, export)?;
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
    fn read(stream: Stream<'_>, state: Option<&StateStore>) -> Result<Self> {
        let export = stream.export;
        let cdc = export.cdc.clone().unwrap_or_default();
        if cdc.captures_changes_only() {
            return Ok(Self::default());
        }
        let (tables, multi) = cdc_tables(export)?;
        let targets = snapshot_targets(stream, &tables, multi)?;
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
            marked.push(baseline_is_marked(target)?);
            let row = |state: &StateStore| {
                state.baselines().snapshot_done(
                    &export.name,
                    &target.label,
                    &target.dcfg.state_key(),
                )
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

    /// Bind every recorded baseline to the destination this stream writes to, and write the marker of each that has none.
    fn settle_the_recorded(&self, state: &StateStore, export: &ExportConfig) -> Result<()> {
        let flags = self.recorded.iter().zip(&self.marked);
        for (target, (recorded, marked)) in self.targets.iter().zip(flags) {
            if !*recorded {
                continue;
            }
            if seeded!("unplaced-baseline-answers-for-every-folder", false, true) {
                let key = target.dcfg.state_key();
                state
                    .baselines()
                    .claim_unplaced(&export.name, &target.label, &key)?;
            }
            if !*marked {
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
                .baselines()
                .captured_tables(&capture, &export.destination.state_key())?
                .unwrap_or_else(|| tables.clone())
        );
        let done = self.done();
        let no_flag = |i: usize| {
            crate::error::coded(
                crate::error::codes::INTERNAL_RUN_INVARIANT,
                format!(
                    "cdc: captured table {i} of {} has no baseline flag or target ({} flags)",
                    tables.len(),
                    done.len()
                ),
            )
        };
        if done.len() != tables.len() {
            return Err(no_flag(done.len()));
        }
        let Some(i) = rejoins_over_a_baseline(&captured, &tables, &done) else {
            return Ok(());
        };
        let target = self.targets.get(i).ok_or_else(|| no_flag(i))?;
        let t = &target.label;
        let snap = crate::pipeline::finalize::destination_uri_for_manifest(&target.dcfg);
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
    let leg = match state
        .baselines()
        .snapshot_run_id(&export.name, &target.label, &key)?
    {
        Some(run) => state.metrics().get_metric_by_run_id(&run)?,
        None => None,
    };
    leg.map_or(Ok(()), |leg| {
        let family = export.family();
        finalize::mark_unmarked_runs_of(state, &leg.export_name, &target.dcfg, &family).stop()
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pipeline::connecting_engine::Connecting;
    use crate::source::catalog::scripted::{ScriptedCatalog, ScriptedSource};
    use crate::types::{RivetType, SourceColumn, TypeMapping};

    /// Every table has one column `amount`, except `dark`, whose columns cannot be read.
    const TABLES: Connecting = Connecting(|| {
        let catalog = ScriptedCatalog::default().mapping_with(|query, _| {
            if query.contains("dark") {
                return Err(test_anyhow!("no such table"));
            }
            let amount = SourceColumn::simple("amount", "int8", true);
            Ok(vec![TypeMapping::from_source(&amount, RivetType::Int64)])
        });
        ScriptedSource::over(catalog)
    });

    /// What a stream of `tables` with the `columns:` key `key` is told by `asker`: its refusal code, else `None`.
    fn told(tables: &str, key: &str, initial: &str, asker: Asker) -> Option<String> {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("out");
        let path = dir.path().join("rivet.yaml");
        let yaml = format!(
            "source: {{ type: postgres, url: \"postgresql://u:p@localhost/app\" }}\nexports:\n  \
             - name: o\n    tables: [{tables}]\n    mode: cdc\n    format: parquet\n    \
             columns: {{ {key}: string }}\n    cdc: {{ checkpoint: ./o.ckpt, slot: s{initial} }}\n    \
             destination: {{ type: local, path: \"{}\" }}\n",
            out.display()
        );
        std::fs::write(&path, yaml).unwrap();
        let path = path.display().to_string();
        let config = Config::load(&path).unwrap();
        let engines = Engines {
            of: |_| &TABLES,
            all: || &[&TABLES],
        };
        let stream = Stream::alone(engines, &config, &config.exports[0], &path);
        let admitted = AdmittedStream::of(stream, None, None, asker);
        let end = match asker {
            Asker::Rehearsal => admitted.and_then(|a| a.rehearse(None)).map(|_| ()),
            Asker::Run { .. } => admitted.map(|_| ()),
        };
        end.err().map(|e| {
            crate::error::error_code(&e)
                .unwrap_or_else(|| panic!("uncoded: {e:#}"))
                .to_string()
        })
    }

    /// A key no captured table has is refused before a baseline is written and by a rehearsal; a stream that opens at once leaves it to the capture, and a table that cannot be read to the step that reads it.
    #[test]
    fn a_key_of_no_captured_table_is_refused_before_the_first_write() {
        const UNKNOWN: Option<&str> = Some("RIVET_CONFIG_COLUMN_OVERRIDE_UNKNOWN");
        let run = Asker::Run { validated: false };
        let snapshot = ", initial: snapshot";
        for (tables, key, initial, asker, expected) in [
            ("a, b", "nope", snapshot, run, UNKNOWN),
            ("a, b", "nope", snapshot, Asker::Rehearsal, UNKNOWN),
            ("a, b", "nope", "", Asker::Rehearsal, UNKNOWN),
            ("a, b", "b.nope", snapshot, run, UNKNOWN),
            ("a, b", "nope", "", run, None),
            ("a, b", "amount", snapshot, run, None),
            ("a, b", "b.amount", snapshot, Asker::Rehearsal, None),
            ("a, dark", "nope", snapshot, run, None),
        ] {
            let got = told(tables, key, initial, asker);
            assert_eq!(got.as_deref(), expected, "{tables} {key} {initial}");
        }
    }
}
