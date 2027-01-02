//! **Layer: Execution** (reads again the units whose parts are gone from the prefix, for the run that delivered them)

use std::collections::{BTreeMap, BTreeSet};

use crate::config::{Config, DestinationConfig, ExportConfig};
use crate::error::Result;
use crate::manifest::{
    ManifestPart, PartStatus, QUARANTINE_PREFIX, RunManifest, SCHEMA_FINGERPRINT_UNAVAILABLE,
};
use crate::pipeline::chunked::attempt::{self, RetryTally};
use crate::pipeline::commit::{self, PartRecord, UnitChecksums};
use crate::pipeline::dead_parts::publish_under_lease;
use crate::pipeline::frame::RunnerFrame;
use crate::pipeline::manifest_reconcile::PartPresence;
use crate::pipeline::manifest_writer::{Commit, write_manifest, write_manifest_as};
use crate::pipeline::prefix_gate::{mode_class, read_manifest};
use crate::pipeline::prefix_verdict::{GonePart, GoneRun, ModeClass, PrefixVerdict};
use crate::pipeline::repair_cmd;
use crate::pipeline::unit_driver::{PageRead, read_window};
use crate::pipeline::{Assembly, RunSummary, single};
use crate::plan::{ExtractionStrategy, ResolvedRunPlan};
use crate::source::engine_interface::Engines;
use crate::state::{FilePart, LoadLease, StateStore};

/// The source rows one unit of a finished run read; a low bound is exclusive and `None` is the first row, a high bound is inclusive.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Window {
    Chunk { index: i64, start: i64, end: i64 },
    Page { lo: Option<String>, hi: String },
    Run { lo: Option<String>, hi: String },
}

/// A unit with a gone part, and every part the unit wrote.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Unit {
    window: Window,
    parts: Vec<String>,
}

/// A finished run with gone parts, each in a unit whose rows its records name; no unit where only its manifest is gone.
struct Broken {
    run: RunManifest,
    units: Vec<Unit>,
    /// The parts the run named that are at the prefix.
    held: BTreeSet<String>,
    /// The objects at the prefix no manifest names.
    beside: Vec<String>,
    /// Where the run delivered: the folder of its own day where the destination names one.
    dest: DestinationConfig,
}

/// The finished runs of an export that the prefix does not hold whole, oldest first.
pub(super) struct Restore {
    runs: Vec<Broken>,
    /// Whether the run then reads the source: a cursor export for its new rows, a checkpointed one for its interrupted run.
    goes_on: bool,
}

/// The verdict over the delivery a restore is about to publish under its plan, told to the summary.
pub(super) type Grade<'g> =
    &'g mut dyn FnMut(&ResolvedRunPlan, &RunManifest, &mut RunSummary) -> Result<()>;

/// One keyset page a run logged: the key it starts after (`None` when no record tells), its last key and its files.
pub(super) struct LoggedPage {
    pub(super) lo: Option<Option<String>>,
    pub(super) hi: String,
    pub(super) files: Vec<String>,
}

/// The pages of `run` from its `logged` parts in write order, where only the last part of a page carries the page's last key; parts after the last such key belong to no page.
pub(super) fn pages_of(
    run: &RunManifest,
    logged: Vec<(String, Option<String>)>,
) -> Vec<LoggedPage> {
    let taken_up = |lo: &String| logged.iter().any(|(_, hi)| hi.as_ref() == Some(lo));
    let mut lo = match run.source.extraction.as_ref() {
        Some(x) => match x.from_first_key {
            Some(true) => Some(None),
            Some(false) => x.cursor_low.clone().filter(|lo| !taken_up(lo)).map(Some),
            None => None,
        },
        None => None,
    };
    let mut pages = Vec::new();
    let mut files = Vec::new();
    for (file, hi) in logged {
        files.push(file);
        if let Some(hi) = hi {
            pages.push(LoggedPage {
                lo: lo.replace(Some(hi.clone())),
                hi,
                files: std::mem::take(&mut files),
            });
        }
    }
    pages
}

/// Whether `current`, the prefix's `manifest.json`, gives way to the restored `manifest`: it is of the same run or of an older one of the export.
fn gives_way(current: &RunManifest, manifest: &RunManifest) -> bool {
    let older =
        current.export_name == manifest.export_name && current.started_at < manifest.started_at;
    current.run_id == manifest.run_id || older
}

/// The rows the whole of `run` read past a cursor, where its manifest records both ends.
fn run_window(run: &RunManifest, strategy: &ExtractionStrategy) -> Option<Window> {
    let x = run.source.extraction.as_ref()?;
    let hi = x.cursor_high.clone()?;
    let lo = match (strategy, x.from_first_key) {
        (ExtractionStrategy::Incremental(_), _) | (_, Some(true)) => {
            x.cursor_low.clone().filter(|_| x.from_first_key.is_none())
        }
        (_, Some(false)) => Some(x.cursor_low.clone()?),
        (_, None) => return None,
    };
    Some(Window::Run { lo, hi })
}

/// The units of `run` that hold `gone`, each once; `None` when the records do not name the rows of one.
fn units_of(
    state: &StateStore,
    plan: &ResolvedRunPlan,
    run: &RunManifest,
    gone: &[GonePart],
) -> Result<Option<Vec<Unit>>> {
    if gone.is_empty() {
        return Ok(Some(Vec::new()));
    }
    let committed: Vec<String> = run
        .parts
        .iter()
        .filter(|p| p.status == PartStatus::Committed)
        .map(|p| p.path.clone())
        .collect();
    let whole = || {
        run_window(run, &plan.strategy).map(|window| {
            vec![Unit {
                window,
                parts: committed.clone(),
            }]
        })
    };
    match &plan.strategy {
        ExtractionStrategy::Chunked(_) => chunks_of(state, run, &committed, gone),
        ExtractionStrategy::Keyset(_) => {
            let logged = state.parts().page_cursor_highs(&run.run_id)?;
            if logged.iter().any(|(_, hi)| hi.is_some()) {
                return Ok(pages_with(pages_of(run, logged), gone));
            }
            Ok(whole())
        }
        ExtractionStrategy::Incremental(_) => Ok(whole()),
        ExtractionStrategy::Snapshot | ExtractionStrategy::TimeWindow { .. } => Ok(None),
    }
}

/// The chunks that wrote `gone`, by the chunk index in a part's name.
fn chunks_of(
    state: &StateStore,
    run: &RunManifest,
    committed: &[String],
    gone: &[GonePart],
) -> Result<Option<Vec<Unit>>> {
    let index = |path: &str| commit::chunk_index_of(path)?.parse::<i64>().ok();
    let tasks = state.chunk_tasks().list_chunk_tasks_for_run(&run.run_id)?;
    let mut units: BTreeMap<i64, Unit> = BTreeMap::new();
    for part in gone {
        let window = index(&part.path).and_then(|i| {
            let task = tasks.iter().find(|t| t.chunk_index == i)?;
            Some((i, task.start_key.parse().ok()?, task.end_key.parse().ok()?))
        });
        let Some((i, start, end)) = window else {
            return Ok(None);
        };
        units.entry(i).or_insert_with(|| Unit {
            window: Window::Chunk {
                index: i,
                start,
                end,
            },
            parts: committed
                .iter()
                .filter(|p| index(p) == Some(i))
                .cloned()
                .collect(),
        });
    }
    Ok(Some(units.into_values().collect()))
}

/// The pages that wrote `gone`; `None` when one belongs to no page or its page starts where no record tells.
fn pages_with(pages: Vec<LoggedPage>, gone: &[GonePart]) -> Option<Vec<Unit>> {
    let held = |page: &LoggedPage| gone.iter().filter(|g| page.files.contains(&g.path)).count();
    let (mut found, mut units) = (0, Vec::new());
    for page in pages {
        match held(&page) {
            0 => continue,
            n => found += n,
        }
        units.push(Unit {
            window: Window::Page {
                lo: page.lo?,
                hi: page.hi,
            },
            parts: page.files,
        });
    }
    (found == gone.len()).then_some(units)
}

/// The name the restored parts of a unit share, made of its old names alone, so a second try writes over the first and never over an old part.
fn restored_base(old: &[String], ext: &str) -> Option<String> {
    let first = old.first()?;
    let stem = first.strip_suffix(&format!(".{ext}")).unwrap_or(first);
    let rotated = |mark: &str| {
        let (head, n) = stem.rsplit_once(mark)?;
        (!n.is_empty() && n.bytes().all(|b| b.is_ascii_digit())).then_some(head)
    };
    let stem = rotated("_part").or_else(|| rotated("_p")).unwrap_or(stem);
    let tag = xxhash_rust::xxh3::xxh3_64(old.join("/").as_bytes());
    let nonce = |n: &str| n.len() == 16 && n.bytes().all(|b| b.is_ascii_hexdigit());
    Some(match stem.rsplit_once('_').filter(|(_, n)| nonce(n)) {
        Some((head, n)) => format!("{head}_{}{:08x}.{ext}", n.get(..8)?, tag >> 32),
        None => format!("{stem}_{tag:016x}.{ext}"),
    })
}

/// The refusal of a restore whose rows now come under other columns than the run delivered.
fn columns_changed(export: &str, run: &str) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::DEST_COMMITTED_PART_GONE,
        format!(
            "export '{export}': --resume refused: parts of run {run} are gone from the destination \
             and the columns of the source are not the ones that run delivered, so the rows read \
             again would not fit beside its other parts; nothing was written. Run `rivet state \
             reset -c <config> --export {export}`, then `rivet run -c <config> --export {export}` \
             without --resume, into a different destination prefix to keep one copy of each row."
        ),
    )
}

/// The parts one unit wrote again, with what its checksums add up to.
struct Again<'u> {
    unit: &'u Unit,
    parts: Vec<PartRecord>,
}

/// One restore at work: its destination, its source and what it wrote so far.
struct Work<'a> {
    plan: &'a ResolvedRunPlan,
    run: &'a RunManifest,
    frame: RunnerFrame,
    sums: UnitChecksums,
}

impl Work<'_> {
    /// Read the rows of `unit` again and write them under names of their own.
    fn read_again(&mut self, engines: Engines, unit: &Unit) -> PageRead {
        let base = restored_base(&unit.parts, &self.frame.ext).unwrap_or_default();
        let mut whole;
        let plan = match unit.window {
            Window::Page { .. } => {
                whole = self.plan.clone();
                whole.max_file_size_bytes = None;
                &whole
            }
            Window::Chunk { .. } | Window::Run { .. } => self.plan,
        };
        let read = attempt::run_with_retries(
            plan,
            "the removed part",
            &RetryTally::default(),
            |_| single::fresh_source(engines, plan),
            |src| read_window(&mut **src, plan, &unit.window),
            |_| {},
        );
        let read = read.and_then(|page| match page {
            Some(page) if page.columns().as_ref() != Some(&self.run.schema_fingerprint) => {
                Err(columns_changed(&plan.export_name, &self.run.run_id))
            }
            page => Ok(page.filter(|_| seeded!("removed-part-read-again-as-empty", false, true))),
        });
        crate::pipeline::unit_driver::seal_page(read, plan, self.frame.dest.as_ref(), &base)
    }

    /// Read every unit again; one that fails takes the parts written so far with it.
    fn read_all<'u>(&mut self, engines: Engines, units: &'u [Unit]) -> Result<Vec<Again<'u>>> {
        let mut done: Vec<Again<'u>> = Vec::new();
        for unit in units {
            let (parts, page) = self.read_again(engines, unit);
            done.push(Again { unit, parts });
            match page {
                Ok(Some(page)) => {
                    commit::accumulate_column_checksums(&mut self.sums.sums, &page.checksums.sums);
                    self.sums.key = page.checksums.key;
                }
                Ok(None) => {}
                Err(e) => {
                    self.forget(&done);
                    return Err(e);
                }
            }
        }
        Ok(done)
    }

    /// Take the parts of `done` out of the prefix: their restore did not go through.
    fn forget(&self, done: &[Again<'_>]) {
        for part in done.iter().flat_map(|a| &a.parts) {
            crate::error::best_effort(
                "remove a part of a failed restore",
                self.frame.dest.remove(&part.file_name),
            );
        }
    }

    /// The run's manifest with the parts of `done` in place of their units' old ones.
    fn manifest(&self, done: &[Again<'_>]) -> Result<RunManifest> {
        let mut manifest = self.run.clone();
        if done.is_empty() {
            return Ok(manifest);
        }
        let old: Vec<usize> = manifest
            .parts
            .iter()
            .enumerate()
            .filter(|(_, p)| p.status == PartStatus::Committed)
            .filter(|(_, p)| done.iter().any(|a| a.unit.parts.contains(&p.path)))
            .map(|(i, _)| i)
            .collect();
        let replaces_all = old.len()
            == manifest
                .parts
                .iter()
                .filter(|p| p.status == PartStatus::Committed)
                .count();
        let new: Vec<ManifestPart> = done
            .iter()
            .flat_map(|a| &a.parts)
            .map(|p| ManifestPart {
                part_id: 0,
                path: p.file_name.clone(),
                rows: p.rows,
                size_bytes: p.bytes,
                content_fingerprint: p.fingerprint.clone(),
                content_md5: p.md5.clone(),
                status: PartStatus::Committed,
            })
            .collect();
        repair_cmd::replace_parts(&mut manifest, &old, &new)?;
        if replaces_all && !self.sums.sums.is_empty() {
            commit::record_checksums(&mut manifest, &self.sums);
        } else {
            commit::forget_checksums(&mut manifest);
        }
        Ok(manifest)
    }

    /// Publish `manifest`: as the prefix's current one where there is none or that is this run's or an older run's of the export, else as the run's own copy alone.
    fn publish(&self, manifest: &RunManifest) -> Result<()> {
        let dest = self.frame.dest.as_ref();
        let current = read_manifest(dest)?.is_none_or(|m| gives_way(&m, manifest));
        match current {
            true => write_manifest(dest, manifest)?.stop(),
            false => write_manifest_as(dest, manifest, Commit::RunCopyOnly)?.stop(),
        }
    }

    /// Record what each unit now holds, so the next removal is found and read again too.
    fn record(&self, state: &StateStore, done: &[Again<'_>]) -> Result<()> {
        let run_id = self.run.run_id.as_str();
        for Again { unit, parts } in done {
            let logged = parts.iter().map(|p| FilePart {
                run_id,
                export_name: &self.plan.export_name,
                file_name: &p.file_name,
                rows: p.rows,
                bytes: i64::try_from(p.bytes).unwrap_or(i64::MAX),
                format: self.plan.format.label(),
                compression: Some(self.plan.compression.label()),
                cursor_high: None,
                content_fingerprint: &p.fingerprint,
                content_md5: &p.md5,
            });
            match &unit.window {
                Window::Page { .. } => {
                    for part in logged {
                        state.parts().replace_page(&unit.parts, part)?;
                    }
                }
                Window::Chunk { .. } | Window::Run { .. } => {
                    state.parts().forget_parts(run_id, &unit.parts)?;
                    for part in logged {
                        state.parts().record_file(part)?;
                    }
                }
            }
            if let Window::Chunk { index, .. } = unit.window {
                let rows = parts.iter().map(|p| p.rows).sum();
                let file = parts.last().map(|p| p.file_name.as_str());
                state
                    .chunk_tasks()
                    .complete_chunk_task(run_id, index, rows, file)?;
            }
        }
        Ok(())
    }

    /// Move out of the prefix what a reader of every file would count twice: what `held` has that outlived their unit, and what an interrupted restore of the same unit left.
    fn set_aside(&self, done: &[Again<'_>], held: &BTreeSet<String>) {
        for Again { unit, parts } in done {
            let base = restored_base(&unit.parts, &self.frame.ext).unwrap_or_default();
            let stem = base.trim_end_matches(&format!(".{}", self.frame.ext));
            let left_over = |path: &&String| {
                unit.parts.contains(path)
                    || (path.starts_with(stem) && parts.iter().all(|p| p.file_name != **path))
            };
            for path in held.iter().filter(left_over) {
                let aside = format!("{QUARANTINE_PREFIX}/{}/{path}", self.run.run_id);
                crate::error::best_effort(
                    "move a replaced part to quarantine",
                    self.frame.dest.r#move(path, &aside),
                );
            }
        }
    }
}

impl Restore {
    /// What `--resume` can read again of the gone parts `found` names; `None` when the records do not tell which rows a part held, or the run was written in another format.
    pub(super) fn of(
        config: &Config,
        export: &ExportConfig,
        plan: &ResolvedRunPlan,
        state: &StateStore,
        found: &PrefixVerdict,
    ) -> Result<Option<Self>> {
        let PrefixVerdict::CompleteGone {
            runs,
            unfinished,
            untracked,
        } = found
        else {
            return Ok(None);
        };
        let goes_on = match mode_class(config, export) {
            ModeClass::Cursor => true,
            ModeClass::CheckpointedPaging => *unfinished,
            ModeClass::Snapshot
            | ModeClass::UncheckpointedPaging
            | ModeClass::Cdc
            | ModeClass::SplitUnit => false,
        };
        let broken: Result<Option<Vec<Broken>>> = runs
            .iter()
            .map(|gone| Broken::of(plan, state, gone, untracked))
            .collect();
        Ok(broken?.map(|runs| Self { runs, goes_on }))
    }

    /// The restores of an export's folders as one, in their order; `None` of none.
    pub(super) fn joined(folders: impl IntoIterator<Item = Self>) -> Option<Self> {
        folders.into_iter().reduce(|mut all, next| {
            all.runs.extend(next.runs);
            all.goes_on |= next.goes_on;
            all
        })
    }

    /// Whether the run reads the source after the restore.
    pub(super) fn goes_on(&self) -> bool {
        self.goes_on
    }

    /// Restore every run before the export runs, each graded before it is published, and add what was read to `summary`.
    pub(super) fn before_run(
        &self,
        assembly: Assembly,
        state: &StateStore,
        plan: &ResolvedRunPlan,
        lease: &LoadLease<'_>,
        summary: &mut RunSummary,
        grade: Grade<'_>,
    ) -> Result<()> {
        for broken in &self.runs {
            summary.run_id.clone_from(&broken.run.run_id);
            let own = ResolvedRunPlan {
                destination: broken.dest.clone(),
                ..plan.clone()
            };
            broken.perform(assembly, (state, lease), &own, summary, grade)?;
        }
        summary.status = "success".into();
        Ok(())
    }
}

impl Broken {
    /// `gone` with the units to read again; `None` when the records do not tell which rows a part held, or the run was written in another format.
    fn of(
        plan: &ResolvedRunPlan,
        state: &StateStore,
        gone: &GoneRun,
        untracked: &[String],
    ) -> Result<Option<Self>> {
        let GoneRun { run, parts } = gone;
        let strategy = run.source.extraction.as_ref().map(|x| x.strategy.as_str());
        let same = run.schema_fingerprint != SCHEMA_FINGERPRINT_UNAVAILABLE
            && strategy == Some(plan.strategy.mode_label())
            && run.format == plan.format.label()
            && run.compression == plan.compression.label();
        if !same && !parts.is_empty() {
            return Ok(None);
        }
        let missing = |path: &String| {
            let gone = |g: &GonePart| g.path == *path && g.presence == PartPresence::Missing;
            parts.iter().any(gone)
        };
        let named = run.parts.iter().map(|p| &p.path).filter(|p| !missing(p));
        let held = named.cloned().collect();
        Ok(units_of(state, plan, run, parts)?.map(|units| Self {
            run: run.clone(),
            units,
            held,
            beside: untracked.to_vec(),
            dest: plan.destination.clone(),
        }))
    }

    /// Read the gone parts' rows again and put them in their run's manifest, under the lease of the export.
    fn perform(
        &self,
        assembly: Assembly,
        (state, lease): (&StateStore, &LoadLease<'_>),
        plan: &ResolvedRunPlan,
        summary: &mut RunSummary,
        grade: Grade<'_>,
    ) -> Result<()> {
        let run = &self.run;
        if matches!(plan.strategy, ExtractionStrategy::Chunked(_)) {
            state
                .progress()
                .refuse_changed_run_shape(&plan.progress_key(), &run.run_id)?;
        }
        let mut work = Work {
            plan,
            run,
            frame: RunnerFrame::open(plan)?,
            sums: UnitChecksums::default(),
        };
        let done = work.read_all(assembly.engines, &self.units)?;
        let manifest = work.manifest(&done)?;
        if seeded!("restored-delivery-ungraded", false, !done.is_empty()) {
            grade(plan, &manifest, summary).inspect_err(|_| work.forget(&done))?;
        }
        let mut held = self.held.clone();
        let kept = |key: &String| assembly.warehouses.keep_beside_the_parts(key, "");
        if !self.beside.iter().any(kept) {
            held.extend(self.beside.iter().cloned());
        }
        work.set_aside(&done, &held);
        publish_under_lease(lease, state, plan, &run.run_id, || work.publish(&manifest))??;
        work.record(state, &done)?;
        self.tell(&plan.export_name, &done);
        for part in done.iter().flat_map(|a| &a.parts) {
            summary.total_rows += part.rows;
            summary.bytes_written += part.bytes;
            summary.files_produced += 1;
            summary.files_committed += 1;
        }
        Ok(())
    }

    /// Say which parts were read again, and that the source may no longer hold what they held.
    fn tell(&self, export: &str, done: &[Again<'_>]) {
        if done.is_empty() {
            log::warn!(
                "export '{export}': the manifest of run {} was gone from the destination, where its \
                 parts all are: it was written again.",
                self.run.run_id
            );
        }
        for Again { unit, parts } in done {
            let held: i64 = self
                .run
                .parts
                .iter()
                .filter(|p| unit.parts.contains(&p.path))
                .map(|p| p.rows)
                .sum();
            let now: i64 = parts.iter().map(|p| p.rows).sum();
            let names: Vec<&str> = parts.iter().map(|p| p.file_name.as_str()).collect();
            log::warn!(
                "export '{export}': {} of run {} gone from the destination: its rows ({}) were \
                 read again as the source holds them now, {now} row(s) where the run delivered \
                 {held}: {}. A row deleted since is absent, a row changed since has its new values.",
                unit.parts.join(", "),
                self.run.run_id,
                unit.window,
                match names.is_empty() {
                    true => "no row is left".to_string(),
                    false => names.join(", "),
                },
            );
        }
    }
}

impl std::fmt::Display for Window {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Window::Chunk { index, start, end } => write!(f, "chunk {index}, {start} .. {end}"),
            Window::Page { lo, hi } | Window::Run { lo, hi } => {
                let lo = lo.as_deref().unwrap_or("the first row");
                write!(f, "after {lo} up to {hi}")
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::manifest::{ExtractionMetadata, RunManifest};
    use crate::pipeline::commit::chunk_index_of;
    use crate::pipeline::restore::{
        Broken, Restore, gives_way, pages_of, pages_with, restored_base, run_window,
    };
    use crate::plan::ExtractionStrategy;

    /// A manifest of a run of `strategy` between `low` and `high`.
    fn run(
        strategy: &str,
        low: Option<&str>,
        high: Option<&str>,
        first: Option<bool>,
    ) -> RunManifest {
        let mut m = crate::pipeline::finalize::tests::split_unit_success("r1", "orders");
        m.source.extraction = Some(ExtractionMetadata {
            strategy: strategy.into(),
            cursor_column: Some("id".into()),
            cursor_type: None,
            cursor_low: low.map(Into::into),
            cursor_high: high.map(Into::into),
            source_row_count: None,
            from_first_key: first,
        });
        m
    }

    /// The prefix's manifest gives way to the same run's and to a newer run's of its export, and to nothing else.
    #[test]
    fn an_older_manifest_of_the_export_gives_way_to_a_restored_run() {
        let of = |run: &str, export: &str, started: &str| {
            let mut m = crate::pipeline::finalize::tests::split_unit_success(run, export);
            m.started_at = started.into();
            m
        };
        let restored = of("r2", "orders", "2027-01-02");
        for (current, want) in [
            (of("r2", "orders", "2027-01-02"), true),
            (of("r1", "orders", "2027-01-01"), true),
            (of("r1", "orders", "2027-01-02"), false),
            (of("r3", "orders", "2027-01-03"), false),
            (of("r1", "users", "2027-01-01"), false),
        ] {
            let said = (&current.run_id, &current.export_name, &current.started_at);
            assert_eq!(gives_way(&current, &restored), want, "{said:?}");
        }
    }

    /// The restores of several folders keep their order and go on where one of them does.
    #[test]
    fn restores_of_several_folders_are_one_in_their_order() {
        let of = |ids: &[&str], goes_on| Restore {
            runs: ids
                .iter()
                .map(|id| Broken {
                    run: crate::pipeline::finalize::tests::split_unit_success(id, "orders"),
                    units: Vec::new(),
                    held: Default::default(),
                    beside: Vec::new(),
                    dest: Default::default(),
                })
                .collect(),
            goes_on,
        };
        assert!(Restore::joined([]).is_none());
        for (first, last) in [(false, true), (true, true), (true, false)] {
            let all = Restore::joined([of(&["r1", "r2"], first), of(&["r3"], last)]).unwrap();
            let ids: Vec<&str> = all.runs.iter().map(|b| b.run.run_id.as_str()).collect();
            assert_eq!((ids, all.goes_on()), (vec!["r1", "r2", "r3"], true));
        }
    }

    fn logged(rows: &[(&str, Option<&str>)]) -> Vec<(String, Option<String>)> {
        rows.iter()
            .map(|(f, hi)| (f.to_string(), hi.map(Into::into)))
            .collect()
    }

    /// A page is every part up to the one with its last key and starts after the page before it; the first starts where the manifest tells, or nowhere known after a resume.
    #[test]
    fn the_pages_of_a_run_follow_from_its_logged_parts() {
        let rows = || {
            logged(&[
                ("a0", None),
                ("a1", Some("10")),
                ("b0", Some("20")),
                ("debris", None),
            ])
        };
        for (low, first, want) in [
            (Some("1"), Some(true), Some(None)),
            (Some("5"), Some(false), Some(Some("5".to_string()))),
            (Some("10"), Some(false), None),
            (Some("1"), None, None),
        ] {
            let pages = pages_of(&run("keyset", low, Some("20"), first), rows());
            let files: Vec<_> = pages.iter().map(|p| p.files.len()).collect();
            assert_eq!(files, [2, 1], "{low:?} {first:?}");
            assert_eq!(pages[0].lo, want, "{low:?} {first:?}");
            assert_eq!(pages[1].lo, Some(Some("10".to_string())));
        }
    }

    /// A gone part outside every page, or in a page with no known start, names no unit.
    #[test]
    fn a_gone_part_without_a_known_page_is_not_read_again() {
        let gone = |path: &str| {
            [crate::pipeline::prefix_verdict::GonePart {
                path: path.into(),
                presence: crate::pipeline::manifest_reconcile::PartPresence::Missing,
                range: crate::pipeline::prefix_verdict::PartRange::Unrecorded,
            }]
        };
        let pages = |first| {
            pages_of(
                &run("keyset", Some("1"), Some("20"), first),
                logged(&[("a", Some("10")), ("b", Some("20")), ("debris", None)]),
            )
        };
        assert_eq!(
            pages_with(pages(None), &gone("b")).map(|u| u.len()),
            Some(1)
        );
        assert_eq!(pages_with(pages(None), &gone("a")), None);
        assert_eq!(pages_with(pages(Some(true)), &gone("debris")), None);
    }

    /// The bounds of a whole run are its manifest's, its first key never taken for an exclusive one.
    #[test]
    fn a_run_is_read_again_between_the_bounds_its_manifest_records() {
        let keyset = ExtractionStrategy::Keyset(crate::plan::KeysetPlan {
            key_column: "id".into(),
            chunk_size: 1_000_000,
            checkpoint: true,
            incremental: false,
            parallel: 1,
            key_rest: Vec::new(),
        });
        let said =
            |m: &RunManifest, s: &ExtractionStrategy| run_window(m, s).map(|w| w.to_string());
        for (first, want) in [
            (Some(true), Some("after the first row up to 9")),
            (Some(false), Some("after 3 up to 9")),
            (None, None),
        ] {
            let m = run("keyset", Some("3"), Some("9"), first);
            assert_eq!(said(&m, &keyset).as_deref(), want, "{first:?}");
        }
        let open = run("keyset", Some("3"), None, Some(true));
        assert_eq!(said(&open, &keyset), None, "no high");
    }

    /// Restored parts keep the chunk they belong to, never take an old name, and take the same one on a second try.
    #[test]
    fn a_restored_part_has_a_name_of_its_own() {
        for old in [
            "orders_20270101_chunk3_29efca5369b477ff_p0.parquet",
            "orders_20270101_chunk3_29efca5369b477ff.parquet",
            "orders_20270101_keyset_start.parquet",
            "orders_20270101_part1.parquet",
        ] {
            let held = [old.to_string()];
            let name = restored_base(&held, "parquet").unwrap();
            assert_ne!(name, old);
            assert_eq!(Some(&name), restored_base(&held, "parquet").as_ref());
            assert_eq!(chunk_index_of(&name), chunk_index_of(old), "{name}");
            let next = restored_base(std::slice::from_ref(&name), "parquet").unwrap();
            assert_ne!(next, name, "a second removal takes another name");
            assert_eq!(chunk_index_of(&next), chunk_index_of(old), "{next}");
        }
    }
}
