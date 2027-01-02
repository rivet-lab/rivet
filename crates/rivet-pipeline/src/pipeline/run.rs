//! **Layer: Coordinator entrypoint** — the `rivet run` orchestrator.

use crate::scalar::to_f64;
use std::path::Path;
use std::sync::PoisonError;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};

use crate::config::{Config, ExportConfig};
use crate::error::Result;
use crate::pipeline::pool;
use crate::pipeline::split;
use crate::state::{CommandState, StateStore};

use crate::pipeline::job::refused::{self, none_started};
use crate::pipeline::run_set::RunSet;
use crate::pipeline::sessions::RunSessions;
use crate::pipeline::summary::RunSummary;
use crate::pipeline::{aggregate, finalize, ipc, job, parallel_children, parent_ui};

/// Per-run configuration flags passed from the CLI to the pipeline.
#[derive(Debug, Clone, Copy)]
pub struct RunOptions<'a> {
    pub validate: bool,
    pub reconcile: bool,
    pub resume: bool,
    /// Override safety gates that would otherwise refuse to start the run.
    pub force: bool,
    pub params: Option<&'a std::collections::BTreeMap<String, String>>,
    /// A CDC export's pending baseline snapshots run concurrently (up to the pool ceiling) — `--parallel-exports`.
    pub parallel_snapshots: bool,
    /// `--strict`: a lossy or unsupported column refuses the run instead of warning.
    pub strict: bool,
    /// The engine assembly the bin hands to the run.
    pub engines: crate::source::engine_interface::Engines,
    /// The warehouse assembly the bin hands to the run.
    pub warehouses: crate::load::target::Warehouses,
    /// The quality measurements the units of a split export share.
    pub(crate) split_quality: Option<&'a crate::pipeline::quality_readback::SplitQuality>,
    /// The source connections the exports of the run share; `None` gives each export its own.
    pub(crate) sessions: Option<&'a crate::pipeline::sessions::RunSessions>,
}

impl<'a> RunOptions<'a> {
    /// The assemblies the run was handed.
    pub(crate) fn assembly(&self) -> crate::pipeline::Assembly {
        crate::pipeline::Assembly {
            engines: self.engines,
            warehouses: self.warehouses,
        }
    }

    /// These options with the connections of `sessions` shared by the exports of the run.
    fn sharing<'s>(self, sessions: &'s RunSessions) -> RunOptions<'s>
    where
        'a: 's,
    {
        RunOptions {
            sessions: Some(sessions),
            ..self
        }
    }
}

impl RunOptions<'_> {
    /// The options of an `apply` of a whole config: no validate, reconcile, params, parallel snapshots or strict.
    pub fn apply(
        crate::pipeline::Assembly {
            engines,
            warehouses,
        }: crate::pipeline::Assembly,
        force: bool,
        resume: bool,
    ) -> Self {
        Self {
            validate: false,
            reconcile: false,
            resume,
            force,
            params: None,
            parallel_snapshots: false,
            strict: false,
            engines,
            warehouses,
            split_quality: None,
            sessions: None,
        }
    }
}

/// True when the current process is running more than one export in this `rivet run` invocation (sequential or `--parallel-exports`).
pub(crate) static MULTI_EXPORT_MODE: AtomicBool = AtomicBool::new(false);

/// True only when multiple exports run **concurrently** in the current process (i.e.
pub(crate) static MULTI_EXPORT_CONCURRENT: AtomicBool = AtomicBool::new(false);

pub(crate) fn multi_export_mode() -> bool {
    MULTI_EXPORT_MODE.load(AtomicOrdering::Relaxed)
}

pub(crate) fn multi_export_concurrent() -> bool {
    MULTI_EXPORT_CONCURRENT.load(AtomicOrdering::Relaxed)
        || crate::host_env::EnvVar::ConcurrentSiblings
            .var_os()
            .is_some()
}

/// What decides how a `rivet run` fans out.
#[derive(Debug, Clone, Copy)]
pub(crate) struct FanOut {
    pub(crate) flag: bool,
    pub(crate) config_flag: bool,
    pub(crate) one_export_named: bool,
    pub(crate) exports: usize,
    pub(crate) sibling_child: bool,
}

/// How a `rivet run` fans out: `(exports_in_parallel, snapshot_legs_may_fan_out)`.
pub(crate) fn run_concurrency(asked: FanOut) -> (bool, bool) {
    let requested = asked.flag || asked.config_flag;
    let exports_parallel = requested && !asked.one_export_named && asked.exports > 1;
    (
        exports_parallel,
        requested && !exports_parallel && !asked.sibling_child,
    )
}

/// One export's result and summary, as `job::run_export_job` returns them.
pub(crate) type ExportOutcome = (Result<()>, RunSummary);

/// Run every export on the shared worker pool (`workers::run_workers`), one state connection per worker.
pub(crate) fn run_export_pool(
    command: &CommandState,
    exports: &[&ExportConfig],
    run: impl Fn(&ExportConfig, &StateStore) -> ExportOutcome + Sync,
) -> (Vec<ExportOutcome>, usize) {
    let workers = crate::workers::effective_pool(None, exports.len());
    let outcomes = crate::workers::run_workers(
        exports,
        workers,
        || match command.store() {
            Ok(state) => Some(state),
            Err(e) => {
                log::error!("export worker: failed to open the state database: {e:#}");
                None
            }
        },
        |state, _, export| Ok(run(export, state)),
        |export| {
            let err = crate::error::coded(
                crate::error::codes::RUN_UNITS_FAILED,
                format!(
                    "export '{}' did not complete: its worker panicked or could not open the state database (the log above names which)",
                    export.name
                ),
            );
            let summary = job::status::synthetic_failed_summary(&export.name, &err);
            Box::new((Err(err), summary))
        },
    );
    let outcomes = outcomes
        .into_iter()
        .map(
            |o: std::result::Result<ExportOutcome, Box<ExportOutcome>>| {
                o.unwrap_or_else(|lost| *lost)
            },
        )
        .collect();
    (outcomes, workers)
}

/// One-line cards: this process renders more than one export itself (not one pinned export, not a subprocess parent).
fn compact_cards(pinned_export: bool, exports: usize, subprocess_parent: bool) -> bool {
    !pinned_export && !subprocess_parent && exports > 1
}

/// Swaps the render flags in for one run and restores the previous values on drop, panic included.
pub(crate) struct RenderFlags(bool, bool);

impl RenderFlags {
    /// Set `multi` and, when given, `concurrent`; the guard puts both back.
    pub(crate) fn set(multi: bool, concurrent: Option<bool>) -> Self {
        let prev_multi = MULTI_EXPORT_MODE.swap(multi, AtomicOrdering::Relaxed);
        let prev_concurrent = match concurrent {
            Some(c) => MULTI_EXPORT_CONCURRENT.swap(c, AtomicOrdering::Relaxed),
            None => MULTI_EXPORT_CONCURRENT.load(AtomicOrdering::Relaxed),
        };
        Self(prev_multi, prev_concurrent)
    }
}

impl Drop for RenderFlags {
    fn drop(&mut self) {
        MULTI_EXPORT_MODE.store(self.0, AtomicOrdering::Relaxed);
        MULTI_EXPORT_CONCURRENT.store(self.1, AtomicOrdering::Relaxed);
    }
}

/// The in-process card UI: installs the ipc sender and runs `parent_ui` until dropped, panic included.
struct CardUi(Option<std::thread::JoinHandle<()>>);

impl CardUi {
    /// Install the sender and spawn the UI thread.
    fn start(name_floor: usize, n_cards: usize) -> Self {
        let (tx, rx) = std::sync::mpsc::channel::<parent_ui::UiMessage>();
        ipc::install_in_process_tx(tx);
        let thread = std::thread::Builder::new()
            .name("rivet-ui".to_string())
            .spawn(move || parent_ui::run_ui(rx, name_floor, n_cards))
            .ok();
        Self(thread)
    }
}

impl Drop for CardUi {
    fn drop(&mut self) {
        ipc::clear_in_process_tx();
        if let Some(t) = self.0.take() {
            crate::workers::join_helper("card", t);
        }
    }
}

/// Write `--summary-output` and print `--json` from `agg`, for a tail whose aggregate path did not write the file.
pub(super) fn emit_machine_document(
    agg: &crate::state::RunAggregate,
    summary_output: Option<&Path>,
    json_output: bool,
) {
    if let Some(out) = summary_output
        && let Err(e) = aggregate::write_json(out, agg)
    {
        log::warn!(
            "aggregate: failed to write summary JSON to {}: {:#}",
            out.display(),
            e
        );
    }
    if json_output {
        print_json_summary(agg);
    }
}

fn print_json_summary(agg: &crate::state::RunAggregate) {
    match serde_json::to_string_pretty(agg) {
        Ok(json) => println!("{json}"),
        Err(e) => eprintln!(
            "rivet: error: failed to serialize run summary as JSON: {:#}",
            e
        ),
    }
}

/// Emit captured child stderr from a parallel run.
fn emit_child_stderr(dump: &str, dir: &Path) {
    if dump.is_empty() {
        return;
    }
    let name = format!(
        "rivet-child-stderr-{}.log",
        chrono::Utc::now().format("%Y%m%dT%H%M%S")
    );
    let path = dir.join(name);
    match crate::private_file::write(&path, dump) {
        Ok(()) => eprintln!(
            "\n  child stderr (full per-export logs) → {}",
            path.display()
        ),
        Err(e) => {
            log::warn!(
                "could not write child stderr to {} ({e}); printing inline",
                path.display()
            );
            eprint!("{dump}");
        }
    }
}

/// Whether THIS process emits the run-over-run throughput self-check for the exports it just ran, or defers to the parent that spawned it.
fn owns_throughput_self_check(reexec_child: bool) -> bool {
    !reexec_child
}

/// Is this process a re-exec'd child whose PARENT owns its self-check?
fn is_reexecd_child(ipc_events: bool, parent_owns_self_check: bool) -> bool {
    ipc_events && parent_owns_self_check
}

/// The ONE call site of [`aggregate::warn_throughput_regressions`].
pub(super) fn self_check_throughput(
    state: &StateStore,
    entries: &[crate::state::RunAggregateEntry],
    modes: &RunModes<'_>,
) {
    self_check_throughput_as(
        state,
        entries,
        modes,
        is_reexecd_child(
            ipc::ipc_events_enabled(),
            crate::host_env::EnvVar::ParentOwnsSelfCheck
                .var_os()
                .is_some(),
        ),
    );
}

/// [`self_check_throughput`] with the "am I a re-exec'd child" answer INJECTED rather than read from the process environment.
fn self_check_throughput_as(
    state: &StateStore,
    entries: &[crate::state::RunAggregateEntry],
    modes: &RunModes<'_>,
    reexec_child: bool,
) {
    if !owns_throughput_self_check(reexec_child) {
        log::debug!(
            "throughput self-check: deferred to the parent process (this is a re-exec'd child; \
             its stderr is captured, the parent prints beside the run aggregate)"
        );
        return;
    }
    let mut by_mode: std::collections::BTreeMap<&str, Vec<crate::state::RunAggregateEntry>> =
        std::collections::BTreeMap::new();
    for e in entries {
        by_mode
            .entry(modes.for_export(&e.export_name))
            .or_default()
            .push(e.clone());
    }
    for (mode, group) in by_mode {
        aggregate::warn_throughput_regressions(state, &group, mode);
    }
}

/// Which concurrency label the throughput self-check applies to each export.
pub(super) struct RunModes<'a> {
    run: &'a str,
    per_export: std::collections::HashMap<String, &'static str>,
}

impl<'a> RunModes<'a> {
    /// Every export ran under the run's one mode.
    pub(super) fn uniform(run: &'a str) -> Self {
        Self {
            run,
            per_export: std::collections::HashMap::new(),
        }
    }

    /// Each named export ran under its OWN mode; anything unnamed under `run`.
    pub(super) fn per_export(
        run: &'a str,
        per_export: std::collections::HashMap<String, &'static str>,
    ) -> Self {
        Self { run, per_export }
    }

    /// The label to attribute ONE export's throughput to.
    fn for_export(&self, export: &str) -> &str {
        self.per_export.get(export).copied().unwrap_or(self.run)
    }
}

/// What [`run`]'s tail does with the aggregate it just built.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TailPlan {
    /// Print the run-summary card and record the `run_aggregate` row.
    aggregate: bool,
    /// Write `--summary-output` from the tail itself (the aggregate path writes it through [`aggregate::persist`], so exactly one of the two does).
    machine_output: bool,
}

/// Does EITHER machine channel ask for the document?
fn machine_document_requested(summary_output: Option<&Path>, json_output: bool) -> bool {
    summary_output.is_some() || json_output
}

/// The tail's routing rule, pure because the value-level oracle needs a live source (a real `run()` needs a database, a destination and a state DB).
fn tail_plan(agg: &crate::state::RunAggregate, machine_output_requested: bool) -> TailPlan {
    TailPlan {
        aggregate: reports_run_aggregate(agg),
        machine_output: machine_output_requested && agg.total_exports <= 1,
    }
}

/// Does this run report a run AGGREGATE — the summary card on stderr and the `run_aggregate` row in the state DB?
fn reports_run_aggregate(agg: &crate::state::RunAggregate) -> bool {
    agg.total_exports > 1
}

/// Warn that `--force` without `--resume` overrides nothing but the rerun-accumulation warning.
fn warn_force_without_resume(force: bool, resume: bool) {
    if force && !resume {
        log::warn!(
            "--force without --resume only silences the rerun-accumulation warning (a prefix that \
             already holds a prior run); it overrides nothing else — with --resume it overrides the \
             gate against a prefix whose _SUCCESS is already present"
        );
    }
}

/// The length of the longest export name, in characters.
fn longest_name(exports: &[&ExportConfig]) -> usize {
    let lengths = exports.iter().map(|e| e.name.chars().count());
    lengths.max().unwrap_or(0)
}

/// See that the state opens, then leave it to the child processes.
fn ready_for_children(command: &mut CommandState) -> Result<()> {
    let opened = command.store().map(drop);
    command.close();
    opened.map_err(|e| e.context("state: failed to initialize state DB before spawning children"))
}

/// Run each export in a process of its own, then report them as one run.
fn run_in_children(
    children_ok: crate::pipeline::run_set::ChildProcessesOk,
    command: &CommandState,
    source: &crate::config::SourceConfig,
    config_dir: &Path,
    exports: &[&ExportConfig],
    opts: &RunOptions<'_>,
    (summary_output, json_output): (Option<&Path>, bool),
) -> Result<()> {
    let config_path = command.config_path();
    let (run_harm, started_at) = RunHarmBracket::open(opts.engines, source);
    let (result, child_failures, stderr_dump, child_reports) =
        parallel_children::run_exports_as_child_processes(
            children_ok,
            config_path,
            exports,
            parallel_children::ChildFlags {
                validate: opts.validate,
                reconcile: opts.reconcile,
                resume: opts.resume,
                force: opts.force,
                strict: opts.strict,
                params: opts.params,
            },
            longest_name(exports),
        );
    let finished_at = chrono::Utc::now();
    run_harm.close_and_warn(HarmWindow::Parallel {
        exports: parallel_children::at_once(exports),
    });
    match command.store() {
        Ok(state) => {
            let entries =
                aggregate::collect_child_entries(&state, exports, &child_failures, &child_reports);
            let agg = aggregate::build(
                entries,
                started_at,
                finished_at,
                Some(config_path),
                run_mode_label(exports.len(), true),
            );
            eprint!("{}", aggregate::text(&agg));
            self_check_throughput(
                &state,
                &agg.per_export,
                &RunModes::uniform(&agg.parallel_mode),
            );
            aggregate::persist(&state, &agg, summary_output);
            if json_output {
                print_json_summary(&agg);
            }
        }
        Err(e) => log::warn!(
            "aggregate: cannot open state DB to record run aggregate: {:#}",
            e
        ),
    }
    emit_child_stderr(&stderr_dump, config_dir);
    result
}

/// What the exports of a run came to, when it began and ended, and how many ran at once.
struct Done {
    outcomes: Vec<ExportOutcome>,
    started_at: chrono::DateTime<chrono::Utc>,
    finished_at: chrono::DateTime<chrono::Utc>,
    workers: usize,
}

/// Run the exports on the shared worker pool.
fn run_on_threads(
    command: &CommandState,
    engines: crate::source::engine_interface::Engines,
    source: &crate::config::SourceConfig,
    exports: &[&ExportConfig],
    run_one: impl Fn(&ExportConfig, &StateStore) -> ExportOutcome + Sync,
) -> Result<Done> {
    log::info!(
        "running {} exports on up to {} worker threads (one state DB connection per worker)",
        exports.len(),
        crate::workers::effective_pool(None, exports.len())
    );
    if let Err(e) = command.store() {
        return Err(
            e.context("state: failed to initialize state DB before spawning export threads")
        );
    }
    let card_ui = CardUi::start(longest_name(exports), exports.len());
    let (run_harm, started_at) = RunHarmBracket::open(engines, source);
    let (outcomes, workers) = run_export_pool(command, exports, run_one);
    drop(card_ui);
    let finished_at = chrono::Utc::now();
    run_harm.close_and_warn(HarmWindow::Parallel { exports: workers });
    Ok(Done {
        outcomes,
        started_at,
        finished_at,
        workers: workers.max(1),
    })
}

/// Run the exports one after another.
fn run_in_turn(
    command: &CommandState,
    exports: &[&ExportConfig],
    started_at: chrono::DateTime<chrono::Utc>,
    run_one: impl Fn(&ExportConfig, &StateStore) -> ExportOutcome,
) -> Result<Done> {
    let state = command.store()?;
    let card_ui = CardUi::start(longest_name(exports), exports.len());
    let outcomes: Vec<ExportOutcome> = exports.iter().map(|e| run_one(e, &state)).collect();
    drop(card_ui);
    if let [(_, summary)] = outcomes.as_slice() {
        summary.print_stderr_block();
    }
    Ok(Done {
        outcomes,
        started_at,
        finished_at: chrono::Utc::now(),
        workers: 1,
    })
}

/// The directory of the config at `config_path`.
fn dir_of(config_path: &str) -> std::path::PathBuf {
    let dir = Path::new(config_path).parent();
    dir.unwrap_or(Path::new(".")).to_path_buf()
}

/// What the record and the notification of a refused run of `export` name.
fn ends_of<'a>(config: &'a Config, export: &'a ExportConfig) -> refused::Ends<'a> {
    refused::Ends {
        source: &config.source,
        destination: &export.destination,
        notifications: config.notifications.as_ref(),
    }
}

/// `rivet run`: every export of the config, or the one named; `parallel` holds `--parallel-exports` and `--parallel-export-processes`, `output` the summary file and `--json`.
pub fn run(
    command: &mut CommandState,
    export_name: Option<&str>,
    asked: RunOptions<'_>,
    parallel: (bool, bool),
    output: (Option<&Path>, bool),
) -> Result<()> {
    let config_path = command.config_path();
    let (engines, params) = (asked.engines, asked.params);
    let (parallel_exports_cli, parallel_export_processes_cli) = parallel;
    warn_force_without_resume(asked.force, asked.resume);
    let config = Config::load_with_params(config_path, params)?;

    let config_dir = dir_of(config_path);

    let stopped = |e| none_started(&config, export_name, e);
    let run_set = RunSet::select(&config, export_name).map_err(stopped)?;
    let expanded = run_set
        .in_process(engines, &config.source, &config_dir, params)
        .map_err(stopped)?;
    let exports: Vec<&ExportConfig> = expanded.iter().collect();

    let (run_parallel, parallel_snapshots) = run_concurrency(FanOut {
        flag: parallel_exports_cli,
        config_flag: config.parallel_exports,
        one_export_named: export_name.is_some(),
        exports: exports.len(),
        sibling_child: multi_export_concurrent(),
    });
    let sessions = RunSessions::of_run(asked.assembly(), exports.len());
    let opts = RunOptions {
        parallel_snapshots,
        ..asked
    }
    .sharing(&sessions);

    let children_ok = run_set
        .run_child_processes(parallel_export_processes_cli)
        .unwrap_or_else(|why| {
            log::warn!("{why}");
            None
        });

    let started_at = chrono::Utc::now();

    if let Some(children_ok) = children_ok {
        let source = &config.source;
        ready_for_children(command).map_err(stopped)?;
        return run_in_children(
            children_ok,
            command,
            source,
            &config_dir,
            &exports,
            &opts,
            output,
        );
    }

    let multi_export = compact_cards(export_name.is_some(), exports.len(), false);
    let _render_flags = RenderFlags::set(multi_export, Some(run_parallel));

    let run_one = |export: &ExportConfig, state: &StateStore| {
        job::run_export_job(config_path, &config, export, state, &config_dir, &opts)
    };
    let done = if run_parallel {
        run_on_threads(command, engines, &config.source, &exports, run_one)
    } else {
        run_in_turn(command, &exports, started_at, run_one)
    }
    .map_err(stopped)?;
    let (mut summaries, mut failures) = (Vec::with_capacity(exports.len()), Vec::new());
    for ((res, mut summary), export) in done.outcomes.into_iter().zip(&exports) {
        refused::close(None, ends_of(&config, export), &res, &mut summary);
        failures.extend(res.err());
        summaries.push(summary);
    }

    let entries = summaries.iter().map(aggregate::entry_from_summary);
    let mode_label = run_mode_label(done.workers, false);
    let state = command.store();
    finish_run_tail(
        state.as_deref(),
        config_path,
        Ended {
            entries: entries.collect(),
            started_at: done.started_at,
            finished_at: done.finished_at,
            modes: RunModes::uniform(mode_label),
        },
        None,
        (failures, ""),
        output,
    )
}

/// What the waves of an `apply` have come to so far.
#[derive(Default)]
struct WaveTally<'a> {
    summaries: Vec<RunSummary>,
    failures: Vec<anyhow::Error>,
    /// The exports that ran in processes of their own, why each failed one did, and what they reported.
    children: Vec<&'a ExportConfig>,
    why: std::collections::BTreeMap<String, String>,
    reports: aggregate::ChildReports,
    stderr: String,
    /// The most exports that ran at once.
    peak: usize,
    modes: std::collections::HashMap<String, &'static str>,
    warned_of_no_gain: bool,
}

impl<'a> WaveTally<'a> {
    /// The aggregate entry of every export of the run, read back from the state when child processes ran them.
    fn entries(
        &self,
        state: &StateStore,
        in_children: bool,
    ) -> Vec<crate::state::RunAggregateEntry> {
        if in_children {
            return aggregate::collect_child_entries(
                state,
                &self.children,
                &self.why,
                &self.reports,
            );
        }
        self.summaries
            .iter()
            .map(aggregate::entry_from_summary)
            .collect()
    }

    /// Run one wave in this process, one export after another.
    fn wave_in_turn(
        &mut self,
        config_path: &str,
        config: &Config,
        state: &StateStore,
        config_dir: &Path,
        opts: &RunOptions<'_>,
        (label, pending): (&str, Vec<&ExportConfig>),
    ) {
        log::info!(
            "apply: wave {} — {} export(s), sequential",
            label,
            pending.len()
        );
        for export in &pending {
            let (res, summary) =
                job::run_export_job(config_path, config, export, state, config_dir, opts);
            self.failures.extend(res.err());
            self.summaries.push(summary);
        }
    }

    /// Run one wave in processes of its own, a batch at a time.
    fn wave_in_children(
        &mut self,
        children_ok: crate::pipeline::run_set::ChildProcessesOk,
        config_path: &str,
        (resume, force): (bool, bool),
        label: &str,
        pending: Vec<&'a ExportConfig>,
    ) {
        let safe_n = pending.iter().filter(|e| is_parallel_safe(e)).count();
        log::info!(
            "apply: wave {} — {} parallel-safe export(s) in parallel, {} run alone",
            label,
            safe_n,
            pending.len() - safe_n
        );
        let batches = cost_gate_batches(&pending);
        let sizes: Vec<usize> = batches.iter().map(Vec::len).collect();
        if !self.warned_of_no_gain
            && let Some(line) = degenerate_parallel_warning(label, &sizes)
        {
            log::warn!("{line}");
            self.warned_of_no_gain = true;
        }
        self.peak = self.peak.max(peak_of(&batches));
        self.modes.extend(wave_batch_modes(&batches));
        let name_floor = longest_name(&pending);
        for batch in &batches {
            let (result, why, stderr, reports) = parallel_children::run_exports_as_child_processes(
                children_ok,
                config_path,
                batch,
                parallel_children::ChildFlags::of_apply(resume, force),
                name_floor,
            );
            self.why.extend(why);
            self.reports.extend(reports);
            self.stderr.push_str(&stderr);
            self.failures.extend(result.err());
        }
        self.children.extend(pending);
    }
}

/// How a wave is named; the exports without one come last.
fn wave_label(wave: u32) -> String {
    match wave {
        u32::MAX => "unscheduled".to_string(),
        wave => wave.to_string(),
    }
}

/// `rivet apply -c config.yaml` (plan→apply cycle).
pub(crate) fn run_waves(
    command: &CommandState,
    opts: RunOptions<'_>,
    parallel_cli: bool,
    summary_output: Option<&Path>,
    json_output: bool,
) -> Result<()> {
    let config_path = command.config_path();
    let config = Config::load_with_params(config_path, None)?;
    let config_dir = dir_of(config_path);
    let (engines, force, resume) = (opts.engines, opts.force, opts.resume);

    let stopped = |e| none_started(&config, None, e);
    let run_set = RunSet::select(&config, None).map_err(stopped)?;
    let children = run_set.child_processes(parallel_cli).unwrap_or_else(|why| {
        log::warn!("{why}");
        None
    });
    let runnable: Vec<ExportConfig> = match &children {
        Some((_, declared)) => declared.iter().map(|e| (*e).clone()).collect(),
        None => seeded!(
            "apply-skips-partition-expansion",
            config.exports.clone(),
            run_set
                .in_process(engines, &config.source, &config_dir, None)
                .map_err(stopped)?
        ),
    };
    let children_ok = children.map(|(ok, _)| ok);
    let parallel = children_ok.is_some();
    let by_wave = group_exports_by_wave(&runnable);
    let total: usize = by_wave.iter().map(|(_, v)| v.len()).sum();
    if total == 0 {
        log::warn!("apply: config '{config_path}' defines no exports");
        return Ok(());
    }
    let sessions = RunSessions::of_run(opts.assembly(), runnable.len());
    let opts = opts.sharing(&sessions);

    let _render_flags = RenderFlags::set(compact_cards(false, total, parallel), None);

    let state = command.store().map_err(stopped)?;
    let (run_harm, started_at) =
        match parallel.then(|| RunHarmBracket::open(engines, &config.source)) {
            Some((bracket, window_start)) => (Some(bracket), window_start),
            None => (None, chrono::Utc::now()),
        };
    let mut tally = WaveTally::default();

    for (wave, exports) in &by_wave {
        let label = wave_label(*wave);
        let pending: Vec<&ExportConfig> = exports
            .iter()
            .copied()
            .filter(|e| finalize::needs_run(&config, e, (resume, force), "apply", &state))
            .collect();
        sessions.wait_no_more(exports.len().abs_diff(pending.len()));
        if pending.is_empty() {
            continue;
        }
        if let Some(header) = wave_header(&label, total, pending.len()) {
            eprintln!("{header}");
        }
        if let Some(children_ok) = children_ok {
            tally.wave_in_children(children_ok, config_path, (resume, force), &label, pending);
        } else {
            tally.wave_in_turn(
                config_path,
                &config,
                &state,
                &config_dir,
                &opts,
                (&label, pending),
            );
        }
    }

    let finished_at = chrono::Utc::now();
    if let Some(bracket) = run_harm
        && let Some(window) = wave_harm_window(tally.peak, tally.children.len())
    {
        bracket.close_and_warn(window);
    }

    let entries = tally.entries(&state, parallel);
    let mode_label = wave_mode_label(tally.peak);
    finish_run_tail(
        Ok(&state),
        config_path,
        Ended {
            entries,
            started_at,
            finished_at,
            modes: RunModes::per_export(mode_label, tally.modes),
        },
        Some((&tally.stderr, &config_dir)),
        (tally.failures, " across waves"),
        (summary_output, json_output),
    )
}

/// Arch-roast follow-up (2026-08-21): the representative-failure fold, written once.
fn fold_failures(mut failures: Vec<anyhow::Error>, context: &str) -> crate::error::Result<()> {
    let Some(primary_idx) = representative_failure_idx(&failures) else {
        return Ok(());
    };
    let primary = failures.remove(primary_idx);
    if failures.is_empty() {
        return Err(primary);
    }
    let others = failures
        .iter()
        .map(|e| format!("{e:#}"))
        .collect::<Vec<_>>()
        .join("; ");
    let class = crate::error::classify_exit(&primary);
    Err(primary
        .context(crate::error::PreclassifiedExit(class))
        .context(format!(
            "{} export(s) failed{}; representative error follows (also: {others})",
            failures.len() + 1,
            context,
        )))
}

/// A run of several exports that ended: what each came to, when it ran and under which modes.
struct Ended<'a> {
    entries: Vec<crate::state::RunAggregateEntry>,
    started_at: chrono::DateTime<chrono::Utc>,
    finished_at: chrono::DateTime<chrono::Utc>,
    modes: RunModes<'a>,
}

/// The waves/pool run tail, written once: ONE aggregate, then the shared routing.
fn finish_run_tail(
    state: std::result::Result<&StateStore, &anyhow::Error>,
    config_path: &str,
    ended: Ended<'_>,
    stderr_artifact: Option<(&str, &Path)>,
    (failures, failure_context): (Vec<anyhow::Error>, &str),
    (summary_output, json_output): (Option<&Path>, bool),
) -> crate::error::Result<()> {
    let modes = &ended.modes;
    let agg = aggregate::build(
        ended.entries,
        ended.started_at,
        ended.finished_at,
        Some(config_path),
        modes.run,
    );
    let plan = tail_plan(
        &agg,
        machine_document_requested(summary_output, json_output),
    );
    if plan.aggregate {
        eprint!("{}", aggregate::text(&agg));
    }
    match state {
        Ok(state) => {
            self_check_throughput(state, &agg.per_export, modes);
            if plan.aggregate {
                aggregate::persist(state, &agg, summary_output);
            }
        }
        Err(e) => log::warn!(
            "aggregate: cannot open state DB to record run aggregate: {:#}",
            e
        ),
    }
    emit_machine_document(
        &agg,
        if plan.machine_output {
            summary_output
        } else {
            None
        },
        json_output,
    );
    if let Some((dump, dir)) = stderr_artifact {
        emit_child_stderr(dump, dir);
    }
    fold_failures(failures, failure_context)
}

/// How the run shaped its concurrency, for the run-level harm line's frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum HarmWindow {
    /// `--pool m`: `exports` exports drained through `slots` slots.
    Pool { exports: usize, slots: usize },
    /// `--parallel-exports` (at most 16 at once, also CDC snapshot legs) / `--parallel-export-processes` (the same 16) / `apply --parallel`.
    Parallel { exports: usize },
    /// A run that ASKED for parallelism and got none.
    Serial { exports: usize },
}

/// The window a wave run actually presented to the source.
fn wave_harm_window(peak: usize, exports: usize) -> Option<HarmWindow> {
    if exports == 0 {
        return None;
    }
    Some(if peak > 1 {
        HarmWindow::Parallel { exports: peak }
    } else {
        HarmWindow::Serial { exports }
    })
}

/// The run-mode label a wave run records on its aggregate.
pub(super) fn wave_mode_label(peak: usize) -> &'static str {
    if peak > 1 {
        "wave-parallel-processes"
    } else {
        "wave-sequential"
    }
}

/// What `apply --parallel` owes the operator when the cost gate bought it NO concurrency.
fn degenerate_parallel_warning(wave: &str, batch_widths: &[usize]) -> Option<String> {
    let exports: usize = batch_widths.iter().sum();
    if exports <= 1 || batch_widths.iter().copied().max().unwrap_or(0) > 1 {
        return None;
    }
    Some(format!(
        "apply --parallel: wave {wave} — all {exports} export(s) run ALONE, one after another, \
         so `--parallel` bought no concurrency here. The cost gate only batches exports marked \
         `parallel_safe: true`, and none of these are (an export with no `parallel_safe:` counts \
         as heavy). Set `parallel_safe: true` on the cheap ones — or regenerate the config with \
         `rivet plan`, which annotates it from the source-aware cost class — to actually overlap \
         them."
    ))
}

/// The POOL's twin of [`degenerate_parallel_warning`].
fn degenerate_pool_warning(safe: usize, heavy: usize, slots: usize) -> Option<String> {
    if slots <= 1 || safe > 0 || heavy <= 1 {
        return None;
    }
    Some(format!(
        "apply --pool: all {heavy} export(s) are heavy, so the pool runs them ALONE, one after \
         another — {slots} slots bought no concurrency here. Only exports marked \
         `parallel_safe: true` overlap EACH OTHER (an export with no `parallel_safe:` counts as \
         heavy, and `rivet init` writes none). Set `parallel_safe: true` on the cheap ones — or \
         annotate the config with `rivet plan --annotate-waves` — to actually overlap them."
    ))
}

/// The wave cost-gate's batching, pure so the SHAPE the run executes is observable without spawning child processes.
fn cost_gate_batches<'a>(pending: &[&'a ExportConfig]) -> Vec<Vec<&'a ExportConfig>> {
    let (safe, lone): (Vec<&ExportConfig>, Vec<&ExportConfig>) =
        pending.iter().copied().partition(|e| is_parallel_safe(e));
    let mut batches: Vec<Vec<&ExportConfig>> = lone.iter().map(|e| vec![*e]).collect();
    if !safe.is_empty() {
        batches.push(safe);
    }
    batches
}

/// The most exports of one of `batches` that run at once.
fn peak_of(batches: &[Vec<&ExportConfig>]) -> usize {
    let held = batches.iter().map(|b| parallel_children::at_once(b));
    held.max().unwrap_or(0)
}

/// Each export's OWN concurrency label, derived from the batch it ran in.
fn wave_batch_modes(batches: &[Vec<&ExportConfig>]) -> Vec<(String, &'static str)> {
    batches
        .iter()
        .flat_map(|batch| {
            let label = wave_mode_label(batch.len());
            batch.iter().map(move |e| (e.name.clone(), label))
        })
        .collect()
}

/// The widest overlap a pool of `slots` can reach over `safe` parallel-safe and `heavy` non-`parallel_safe` exports.
fn pool_peak_concurrency(slots: usize, safe: usize, heavy: usize) -> usize {
    slots.min(safe + heavy.min(1))
}

/// Did the pool actually OVERLAP any work?
fn pool_is_concurrent(slots: usize, safe: usize, heavy: usize) -> bool {
    pool_peak_concurrency(slots, safe, heavy) > 1
}

/// The window a POOL run actually presented to the source.
fn pool_harm_window(slots: usize, safe: usize, heavy: usize) -> Option<HarmWindow> {
    let pending = safe + heavy;
    if pending == 0 {
        return None;
    }
    Some(if pool_is_concurrent(slots, safe, heavy) {
        HarmWindow::Pool {
            exports: pending,
            slots,
        }
    } else {
        HarmWindow::Serial { exports: pending }
    })
}

/// The run-mode label a pool run records — the [`wave_mode_label`] rule on the pool.
pub(super) fn pool_mode_label(concurrent: bool) -> &'static str {
    if concurrent { "pool" } else { "pool-serial" }
}

/// One pool worker's outcome: the export's result, its `RunSummary`, and the `(start_ms, end_ms)` window it occupied relative to the run's start.
type PoolOutcome = (Result<()>, RunSummary, (i64, i64));

/// Each pool export's OWN concurrency label.
fn pool_export_modes(windows: &[(String, i64, i64)]) -> Vec<(String, &'static str)> {
    windows
        .iter()
        .enumerate()
        .map(|(i, (name, start, end))| {
            let overlapped = windows
                .iter()
                .enumerate()
                .any(|(j, (_, other_start, other_end))| {
                    j != i && start < other_end && other_start < end
                });
            (name.clone(), pool_mode_label(overlapped))
        })
        .collect()
}

/// The run-mode label the TOP-LEVEL runner ([`run`]) records.
pub(super) fn run_mode_label(peak: usize, processes: bool) -> &'static str {
    match (peak > 1, processes) {
        (false, _) => "sequential",
        (true, true) => "parallel-processes",
        (true, false) => "parallel-threads",
    }
}

/// Does this export DOMINATE the pool floor (more than its fair share of the predicted total across `m` slots) while being heavy (not `parallel_safe`)?
fn dominates_as_heavy(predicted_secs: f64, total: f64, m: usize, parallel_safe: bool) -> bool {
    predicted_secs > total / to_f64(m.max(1)) && !parallel_safe
}

/// Signed error of the actual makespan against the prediction, in percent (0 when there was no prediction).
fn wave_header(label: &str, total: usize, pending: usize) -> Option<String> {
    (total > 1).then(|| format!("\n  ── wave {label} · {pending} export(s) ──"))
}

/// The pool's closing line: the actual makespan (`actual_ms`) against the predicted one, in minutes.
fn makespan_graded(actual_ms: i64, predicted_secs: f64) -> String {
    let actual_secs = to_f64(actual_ms) / 1000.0;
    format!(
        "  Pool: actual makespan {:.1} min vs predicted {:.1} min ({:+.0}%) — the model grades itself every run",
        actual_secs / 60.0,
        predicted_secs / 60.0,
        makespan_error_pct(actual_secs, predicted_secs),
    )
}

fn makespan_error_pct(actual_secs: f64, predicted_secs: f64) -> f64 {
    if predicted_secs > 0.0 {
        (actual_secs - predicted_secs) / predicted_secs * 100.0
    } else {
        0.0
    }
}

/// What `apply --pool` says when the `--resume` skip leaves nothing to run.
fn nothing_to_run_message(split_noticed: bool) -> String {
    let base = "apply --pool: nothing to run (no exports, or all complete)";
    if split_noticed {
        format!(
            "{base} — every split unit's work is already in the shared prefix, so this run \
             schedules nothing: the predicted-makespan line the `--split` notice above points \
             at does not print. Re-run without `--resume` (or into a fresh prefix) to schedule \
             the units again."
        )
    } else {
        base.to_string()
    }
}

/// The run-window harm verdict, pure so the threshold and wording are unit-tested (its per-export sibling in `job::harm::run_diagnosis` always was.
fn run_harm_verdict(deltas: &[(String, i64)], window: HarmWindow) -> Option<String> {
    let job::harm::Spill {
        total: spills,
        unit,
    } = job::harm::spill_total(deltas);
    if spills < job::harm::SPILL_FLAG_MIN {
        return None;
    }
    let (scope, frame, lever) = match window {
        HarmWindow::Pool { exports, slots } => (
            "pool run",
            format!("the pool window ({exports} exports, {slots} slots)"),
            Some("`--pool` slots"),
        ),
        HarmWindow::Parallel { exports } => (
            "parallel run",
            format!("the run window ({exports} concurrent exports)"),
            Some(
                "the export concurrency (`--pool N` bounds it; `--parallel-exports` and `--parallel-export-processes` run at most 16)",
            ),
        ),
        HarmWindow::Serial { exports } => (
            "serialized run",
            format!("the run window ({exports} exports, run one at a time)"),
            None,
        ),
    };
    let levers = match lever {
        Some(l) => format!("Lower {l}, `chunk_size` pages, or `tuning.batch_size`"),
        None => "Lower `chunk_size` pages or `tuning.batch_size`".to_string(),
    };
    Some(format!(
        "{scope}: source harm — {spills} {unit} server-wide across {frame}: the source \
         spilled to disk while rivet ran. {levers} to shed pressure (foreign clients can \
         contribute, but rivet's window is the frame)."
    ))
}

/// The run-level source-harm bracket: one `before` snapshot, one `after` snapshot, one WARN verdict.
pub(crate) struct RunHarmBracket<'a> {
    engines: crate::source::engine_interface::Engines,
    source: &'a crate::config::SourceConfig,
    before: Option<Vec<(String, i64)>>,
}

/// Probe FIRST, stamp SECOND — the open-side mirror of the `finished_at` rule.
fn snapshot_then_stamp<T>(probe: impl FnOnce() -> T) -> (T, chrono::DateTime<chrono::Utc>) {
    let before = probe();
    (before, chrono::Utc::now())
}

impl<'a> RunHarmBracket<'a> {
    /// Take the `before` snapshot and return it with the window-START stamp, taken after the probe (see [`snapshot_then_stamp`]).
    pub(crate) fn open(
        engines: crate::source::engine_interface::Engines,
        source: &'a crate::config::SourceConfig,
    ) -> (Self, chrono::DateTime<chrono::Utc>) {
        let (before, window_start) =
            snapshot_then_stamp(|| job::harm::harm_snapshot(engines, source));
        (
            Self {
                engines,
                source,
                before,
            },
            window_start,
        )
    }

    /// Take the `after` snapshot and WARN the verdict if the window crossed the shared threshold.
    pub(crate) fn close_and_warn(self, window: HarmWindow) {
        if let (Some(before), Some(after)) = (
            &self.before,
            job::harm::harm_snapshot(self.engines, self.source),
        ) && let Some(line) = run_harm_verdict(&job::harm::harm_deltas(before, &after), window)
        {
            log::warn!("{line}");
        }
    }
}

/// The pool's pick rule, pure for the mutation gate (#166): the first queued export a freeing slot may start.
fn next_eligible(safe_flags: &[bool], heavy_running: bool) -> Option<usize> {
    safe_flags.iter().position(|&safe| safe || !heavy_running)
}

#[derive(Clone, Copy)]
struct PoolSplitCtx<'a> {
    m: usize,
    split: bool,
    resume: bool,
    config: &'a Config,
    config_dir: &'a Path,
    state: &'a StateStore,
}

/// Drop from `effective` the split units an earlier run finished and return their manifests, `None` when nothing is left to run; `force` is [`split::skip_completed`]'s.
fn units_done_before(
    ctx: &PoolSplitCtx<'_>,
    realized: Option<&split::Realized>,
    effective: &mut Vec<ExportConfig>,
    force: bool,
) -> Result<Option<Vec<crate::manifest::RunManifest>>> {
    if !per_unit_skip_applies(ctx.split, ctx.resume) {
        return Ok(Some(Vec::new()));
    }
    let done = split::skip_completed(ctx.config, realized, effective, force, ctx.state);
    if !effective.is_empty() {
        return Ok(Some(done));
    }
    if let Some(r) = realized {
        finalize::repair_missing_split_marker(&r.dest, &r.family)?;
    }
    log::warn!("{}", nothing_to_run_message(realized.is_some()));
    Ok(None)
}

/// Advise on, or under `--split` realize, the split of the export that dominates the pool floor.
fn advise_or_realize_split(
    engines: crate::source::engine_interface::Engines,
    items: &[pool::PoolItem],
    predicted_pre: &[(pool::PoolItem, pool::PredictedFrom)],
    effective: &mut Vec<ExportConfig>,
    ctx: PoolSplitCtx<'_>,
) -> Result<Option<split::Realized>> {
    let PoolSplitCtx {
        m,
        split,
        resume,
        config,
        config_dir,
        state,
    } = ctx;
    let mut realized: Option<split::Realized> = None;
    let advise = pool::advise_split(items, m, 3.0, m.max(2));
    if split {
        match &advise {
            Some((giant, n, broken)) => {
                realized = split::realize(
                    engines,
                    giant,
                    *n,
                    *broken,
                    resume,
                    predicted_pre,
                    effective,
                    config,
                    config_dir,
                    state,
                )?;
            }
            None => {
                let total: f64 = items.iter().map(|i| i.predicted_secs).sum();
                match items
                    .iter()
                    .max_by(|a, b| a.predicted_secs.total_cmp(&b.predicted_secs))
                    .filter(|l| dominates_as_heavy(l.predicted_secs, total, m, l.parallel_safe))
                {
                    Some(l) => log::warn!(
                        "apply --pool --split: '{}' dominates the pool floor but is HEAVY (not \
                         parallel_safe) — its split units would inherit the heavy flag and still \
                         serialize (the C3 floor), so splitting cannot lower the wall. Mark it \
                         `parallel_safe: true` if its rows are independent; running it whole.",
                        l.name
                    ),
                    None => log::info!(
                        "apply --pool --split: no export dominates the pool floor — nothing to \
                         split."
                    ),
                }
            }
        }
    } else if let Some((giant, n, broken)) = &advise {
        let giant_secs = items
            .iter()
            .find(|i| &i.name == giant)
            .map(|i| i.predicted_secs)
            .unwrap_or(0.0);
        log::warn!(
            "apply --pool: export '{}' (~{:.1} min) dominates the pool floor — extra slots cannot \
             beat it. Re-run with `--split` to split it into {} range sub-exports over its key \
             (separate scheduler units, one shared prefix) and drop the wall to ~{:.1} min.",
            giant,
            giant_secs / 60.0,
            n,
            broken / 60.0,
        );
    }
    Ok(realized)
}

struct PoolWorker<'a> {
    command: &'a CommandState,
    config: &'a Config,
    config_dir: &'a Path,
    opts: RunOptions<'a>,
    split_quality: Option<&'a crate::pipeline::quality_readback::SplitQuality>,
    resume: bool,
    started_at: chrono::DateTime<chrono::Utc>,
    queue: &'a std::sync::Mutex<std::collections::VecDeque<&'a ExportConfig>>,
    heavy_running: &'a std::sync::atomic::AtomicBool,
    collected: &'a std::sync::Mutex<Vec<PoolOutcome>>,
}

/// One pool slot: claim the next eligible export, run it, and record its outcome and window until the queue is empty.
fn pool_worker(w: &PoolWorker<'_>) {
    let PoolWorker {
        command,
        config,
        config_dir,
        opts,
        split_quality,
        resume,
        started_at,
        queue,
        heavy_running,
        collected,
    } = *w;
    loop {
        let export = {
            let mut q = queue.lock().unwrap_or_else(PoisonError::into_inner);
            if q.is_empty() {
                break;
            }
            let flags: Vec<bool> = q.iter().map(|e| is_parallel_safe(e)).collect();
            let next = next_eligible(&flags, heavy_running.load(AtomicOrdering::SeqCst));
            match next.and_then(|i| q.remove(i)) {
                Some(e) => {
                    if !is_parallel_safe(e) {
                        heavy_running.store(true, AtomicOrdering::SeqCst);
                    }
                    e
                }
                None => {
                    drop(q);
                    std::thread::sleep(std::time::Duration::from_millis(200));
                    continue;
                }
            }
        };
        struct HeavyGuard<'a>(&'a std::sync::atomic::AtomicBool, bool);
        impl Drop for HeavyGuard<'_> {
            fn drop(&mut self) {
                if self.1 {
                    self.0.store(false, AtomicOrdering::SeqCst);
                }
            }
        }
        let _heavy = HeavyGuard(heavy_running, !is_parallel_safe(export));
        let claimed_at = chrono::Utc::now();
        let pair = match command.store() {
            Ok(st) => {
                let mut unit_opts = opts;
                unit_opts.resume =
                    split::unit_resume(export, &config.source.state_key(), resume, &st);
                unit_opts.split_quality = split_quality;
                job::run_export_job(
                    command.config_path(),
                    config,
                    export,
                    &st,
                    config_dir,
                    &unit_opts,
                )
            }
            Err(e) => {
                let err = crate::error::recoded(
                    &e,
                    crate::error::codes::STATE_NOT_WRITABLE,
                    format!(
                        "export '{}': failed to open state database: {:#}",
                        export.name, e
                    ),
                );
                let summary = job::status::synthetic_failed_summary(&export.name, &err);
                (Err(err), summary)
            }
        };
        let window = (
            (claimed_at - started_at).num_milliseconds(),
            (chrono::Utc::now() - started_at).num_milliseconds(),
        );
        let (res, mut summary) = pair;
        refused::close(None, ends_of(config, export), &res, &mut summary);
        collected
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((res, summary, window));
    }
}

struct PoolTally {
    summaries: Vec<RunSummary>,
    failures: Vec<anyhow::Error>,
    pool_windows: Vec<(String, i64, i64)>,
    oks: Vec<bool>,
}

impl PoolTally {
    /// Split the pool's collected outcomes into summaries, failures, per-export windows and ok flags, in arrival order.
    fn from_outcomes(collected: std::sync::Mutex<Vec<PoolOutcome>>) -> Self {
        let outcomes = collected
            .into_inner()
            .unwrap_or_else(PoisonError::into_inner);
        let mut tally = PoolTally {
            summaries: Vec::new(),
            failures: Vec::new(),
            pool_windows: Vec::new(),
            oks: Vec::new(),
        };
        for (res, summary, (start_ms, end_ms)) in outcomes {
            tally.oks.push(res.is_ok());
            if let Err(e) = res {
                tally.failures.push(e);
            }
            tally
                .pool_windows
                .push((summary.export_name.clone(), start_ms, end_ms));
            tally.summaries.push(summary);
        }
        tally
    }
}

/// Predict the pool's per-export cost, print the makespan line, and return the dispatch order and predicted makespan.
fn predict_and_announce_pool(
    state: &StateStore,
    source: &str,
    effective: &[ExportConfig],
    realized: Option<&split::Realized>,
    m: usize,
) -> (Vec<String>, f64) {
    let no_seeds = std::collections::BTreeMap::new();
    let predicted = pool::predict_items(
        state,
        source,
        effective
            .iter()
            .map(|e| (e.name.as_str(), is_parallel_safe(e))),
        realized.map_or(&no_seeds, |r| &r.seeds),
    );
    let classified: Vec<pool::PredictedFrom> = predicted.iter().map(|(_, f)| f.clone()).collect();
    let items: Vec<pool::PoolItem> = predicted.into_iter().map(|(i, _)| i).collect();
    let order = pool::pool_order(&items);
    let predicted_secs = pool::predicted_makespan_secs(&items, m);
    let floor_secs = pool::makespan_floor_secs(&items, m);
    let (measured_n, attempt_n, placeholder_n) = pool::classification_counts(&classified);
    let pool_line = format!(
        "  Pool: {} export(s) × {} slot(s) — predicted makespan ~{:.1} min (floor {:.1}; {} measured, {} estimated)",
        effective.len(),
        m,
        predicted_secs / 60.0,
        floor_secs / 60.0,
        measured_n,
        attempt_n + placeholder_n,
    );
    if seeded!("pool-lines-on-stdout", true, false) {
        println!("{pool_line}");
    } else {
        eprintln!("{pool_line}");
    }
    if let Some(hedge) = pool::lower_bound_hedge(attempt_n, placeholder_n) {
        eprintln!("        {hedge}");
    }
    (order, predicted_secs)
}

/// The exports a pool run executes: every selected export under `--split`, otherwise only those not already complete; `None` when nothing is left.
fn select_pool_exports(
    engines: crate::source::engine_interface::Engines,
    config: &Config,
    config_dir: &Path,
    split: bool,
    asked: (bool, bool),
    state: &StateStore,
) -> Result<Option<Vec<ExportConfig>>> {
    let effective: Vec<ExportConfig> = seeded!(
        "apply-skips-partition-expansion",
        config.exports.clone(),
        RunSet::select(config, None)?.in_process(engines, &config.source, config_dir, None)?
    )
    .into_iter()
    .filter(|e| {
        if split {
            return true;
        }
        finalize::needs_run(config, e, asked, "apply --pool", state)
    })
    .collect();
    if effective.is_empty() {
        log::warn!("apply --pool: nothing to run (no exports, or all complete)");
        return Ok(None);
    }
    Ok(Some(effective))
}

/// The pool's work queue: the pending exports in dispatch order.
fn pool_queue<'a>(
    pending: &[&'a ExportConfig],
    order: &[String],
) -> std::sync::Mutex<std::collections::VecDeque<&'a ExportConfig>> {
    let by_name: std::collections::HashMap<&str, &ExportConfig> =
        pending.iter().map(|e| (e.name.as_str(), *e)).collect();
    std::sync::Mutex::new(
        order
            .iter()
            .filter_map(|n| by_name.get(n.as_str()).copied())
            .collect(),
    )
}

/// Predict each export's time and, under `--split`, split the one that dominates the pool.
fn split_the_giant(
    engines: crate::source::engine_interface::Engines,
    effective: &mut Vec<ExportConfig>,
    ctx: PoolSplitCtx<'_>,
) -> Result<Option<split::Realized>> {
    let predicted: Vec<(pool::PoolItem, pool::PredictedFrom)> = pool::predict_items(
        ctx.state,
        &ctx.config.source.state_key(),
        effective
            .iter()
            .map(|e| (e.name.as_str(), is_parallel_safe(e))),
        &std::collections::BTreeMap::new(),
    );
    let items: Vec<pool::PoolItem> = predicted.iter().map(|(i, _)| i.clone()).collect();
    advise_or_realize_split(engines, &items, &predicted, effective, ctx)
}

/// `rivet apply <config.yaml> --pool N` (#166).
pub(crate) fn run_pool(
    command: &CommandState,
    opts: RunOptions<'_>,
    m: usize,
    split: bool,
    summary_output: Option<&Path>,
    json_output: bool,
) -> Result<()> {
    let config_path = command.config_path();
    let m = m.max(1);
    let (engines, resume, force) = (opts.engines, opts.resume, opts.force);
    let config = Config::load_with_params(config_path, None)?;
    let config_dir = dir_of(config_path);
    let stopped = |e| none_started(&config, None, e);
    let state = command.store().map_err(stopped)?;

    let Some(mut effective) = select_pool_exports(
        engines,
        &config,
        &config_dir,
        split,
        (resume, force),
        &state,
    )
    .map_err(stopped)?
    else {
        return Ok(());
    };

    let split_ctx = PoolSplitCtx {
        m,
        split,
        resume,
        config: &config,
        config_dir: &config_dir,
        state: &state,
    };
    let realized = split_the_giant(engines, &mut effective, split_ctx).map_err(stopped)?;

    let Some(done_units) =
        units_done_before(&split_ctx, realized.as_ref(), &mut effective, force).map_err(stopped)?
    else {
        return Ok(());
    };

    let split_quality = split::share_quality(&realized, &effective, done_units);

    let source = config.source.state_key();
    let (order, predicted_secs) =
        predict_and_announce_pool(&state, &source, &effective, realized.as_ref(), m);

    let pending: Vec<&ExportConfig> = effective.iter().collect();
    let (safe_pending, heavy_pending) = pool_safe_heavy_split(&pending);
    if let Some(line) = degenerate_pool_warning(safe_pending, heavy_pending, m) {
        log::warn!("{line}");
    }
    let queue = pool_queue(&pending, &order);
    let heavy_running = std::sync::atomic::AtomicBool::new(false);

    let really_concurrent = pool_is_concurrent(m, safe_pending, heavy_pending);
    let _render_flags = RenderFlags::set(false, Some(really_concurrent));
    let card_ui = CardUi::start(longest_name(&pending), pending.len());

    let (run_harm, started_at) = RunHarmBracket::open(engines, &config.source);
    let collected: std::sync::Mutex<Vec<PoolOutcome>> =
        std::sync::Mutex::new(Vec::with_capacity(pending.len()));
    let sessions = RunSessions::of_run(opts.assembly(), effective.len());
    let worker = PoolWorker {
        command,
        config: &config,
        config_dir: &config_dir,
        opts: opts.sharing(&sessions),
        split_quality: split_quality.as_ref(),
        resume,
        started_at,
        queue: &queue,
        heavy_running: &heavy_running,
        collected: &collected,
    };
    std::thread::scope(|s| {
        for _ in 0..m.min(pending.len()) {
            s.spawn(|| pool_worker(&worker));
        }
    });
    let finished_at = chrono::Utc::now();
    drop(card_ui);
    if let Some(window) = pool_harm_window(m, safe_pending, heavy_pending) {
        run_harm.close_and_warn(window);
    }

    eprintln!(
        "{}",
        makespan_graded(
            (finished_at - started_at).num_milliseconds(),
            predicted_secs
        )
    );

    let run = PoolRun {
        state: &state,
        realized: realized.as_ref(),
        split_quality: split_quality.as_ref(),
        concurrent: really_concurrent,
        window: (started_at, finished_at),
    };
    run.finish(collected, config_path, summary_output, json_output)
}

/// A pool whose workers are done.
struct PoolRun<'r> {
    state: &'r StateStore,
    realized: Option<&'r split::Realized>,
    split_quality: Option<&'r crate::pipeline::quality_readback::SplitQuality>,
    concurrent: bool,
    window: (chrono::DateTime<chrono::Utc>, chrono::DateTime<chrono::Utc>),
}

impl PoolRun<'_> {
    /// Settle the split export, then report every export the workers ran.
    fn finish(
        &self,
        collected: std::sync::Mutex<Vec<PoolOutcome>>,
        config_path: &str,
        summary_output: Option<&Path>,
        json_output: bool,
    ) -> Result<()> {
        let PoolTally {
            mut summaries,
            mut failures,
            pool_windows,
            oks,
        } = PoolTally::from_outcomes(collected);
        if let (Some(r), Some(quality)) = (self.realized, self.split_quality) {
            let settled = split::settle(r, quality, &mut summaries, &oks, self.state);
            failures.extend(settled.err());
        }
        let entries = summaries
            .iter()
            .map(aggregate::entry_from_summary)
            .collect();
        let mode_label = pool_mode_label(self.concurrent);
        let modes = RunModes::per_export(
            mode_label,
            pool_export_modes(&pool_windows).into_iter().collect(),
        );
        finish_run_tail(
            Ok(self.state),
            config_path,
            Ended {
                entries,
                started_at: self.window.0,
                finished_at: self.window.1,
                modes,
            },
            None,
            (failures, " in the pool"),
            (summary_output, json_output),
        )
    }
}

/// Group exports by `wave:` in ascending order; an export with no `wave:` runs last (sorted as `u32::MAX`).
fn group_exports_by_wave(exports: &[ExportConfig]) -> Vec<(u32, Vec<&ExportConfig>)> {
    let mut by_wave: std::collections::BTreeMap<u32, Vec<&ExportConfig>> =
        std::collections::BTreeMap::new();
    for e in exports {
        by_wave
            .entry(e.wave.unwrap_or(u32::MAX))
            .or_default()
            .push(e);
    }
    by_wave.into_iter().collect()
}

/// Whether an export may run concurrently with its wave-mates.
fn is_parallel_safe(export: &ExportConfig) -> bool {
    export.parallel_safe.unwrap_or(false)
}

/// The pool queue's `(safe, heavy)` census — the INPUT every pool concurrency claim is computed from ([`pool_is_concurrent`], [`pool_peak_concurrency`], [`pool_harm_window`], [`pool_mode_label`]).
fn pool_safe_heavy_split(pending: &[&ExportConfig]) -> (usize, usize) {
    let heavy = pending.iter().filter(|e| !is_parallel_safe(e)).count();
    (pending.len() - heavy, heavy)
}

/// Whether the pool skips completed work per split unit: only a `--split --resume` run has units to skip.
fn per_unit_skip_applies(split: bool, resume: bool) -> bool {
    split && resume
}

#[cfg(test)]
mod concurrent_siblings_tests {
    use crate::pipeline::run;

    /// A run is concurrent with siblings exactly while `RIVET_CONCURRENT_SIBLINGS` holds a value.
    #[test]
    fn the_sibling_marker_makes_a_run_concurrent() {
        let name = crate::host_env::EnvVar::ConcurrentSiblings.name();
        crate::host_env::remove(name);
        assert!(!run::multi_export_concurrent());
        crate::host_env::set(name, "1");
        assert!(run::multi_export_concurrent());
        crate::host_env::remove(name);
    }
}

#[cfg(test)]
mod wave_tally_tests {
    use crate::pipeline::run::WaveTally;
    use crate::pipeline::summary::RunSummary;
    use crate::state::StateStore;

    /// Exports run in turn are told by their summaries, those of child processes by what the state and the children said.
    #[test]
    fn the_entries_come_from_where_the_exports_ran() {
        let state = StateStore::open_in_memory().unwrap();
        let export = crate::config::sample_export("in_a_child");
        let tally = WaveTally {
            summaries: vec![RunSummary::stub_for_testing("run-1", "in_turn")],
            children: vec![&export],
            why: [("in_a_child".to_string(), "it fell".to_string())].into(),
            ..WaveTally::default()
        };
        let told = |in_children| {
            let entries = tally.entries(&state, in_children).into_iter();
            entries
                .map(|e| (e.export_name, e.error_message))
                .collect::<Vec<_>>()
        };
        assert_eq!(told(false), [("in_turn".to_string(), None)]);
        assert_eq!(
            told(true),
            [("in_a_child".to_string(), Some("it fell".to_string()))]
        );
    }
}

#[cfg(test)]
mod sharing_tests {
    use crate::pipeline::run::RunOptions;
    use crate::pipeline::sessions::RunSessions;

    /// The options of a wave or of a pool carry the connections of their run and stay as they were otherwise.
    #[test]
    fn shared_options_carry_the_connections_of_the_run() {
        let sessions = RunSessions::of_run(crate::pipeline::TEST_ASSEMBLY, 2);
        let alone = RunOptions::apply(crate::pipeline::TEST_ASSEMBLY, true, true);
        assert!(alone.sessions.is_none());
        let shared = alone.sharing(&sessions);
        assert!(
            shared
                .sessions
                .is_some_and(|s| std::ptr::eq(s, &raw const sessions))
        );
        assert!(shared.force && shared.resume && !shared.strict);
    }
}

#[cfg(test)]
mod force_without_resume_tests {
    use crate::pipeline::run;
    use crate::test_stub::warn_log::{captured_warnings_mentioning, install_warn_capture};

    /// Only `--force` without `--resume` warns that it overrides nothing but the rerun warning.
    #[test]
    fn only_force_without_resume_warns() {
        install_warn_capture();
        let count = || captured_warnings_mentioning("--force without --resume").len();
        for (force, resume, warns) in [
            (true, false, true),
            (true, true, false),
            (false, false, false),
            (false, true, false),
        ] {
            let before = count();
            run::warn_force_without_resume(force, resume);
            assert_eq!(
                count() - before,
                usize::from(warns),
                "force {force}, resume {resume}"
            );
        }
    }
}

#[cfg(test)]
mod render_guard_tests {
    use crate::pipeline::ipc;
    use crate::pipeline::run::{
        CardUi, MULTI_EXPORT_CONCURRENT, RenderFlags, compact_cards, emit_child_stderr,
        multi_export_mode, per_unit_skip_applies,
    };
    use std::sync::atomic::Ordering as AtomicOrdering;

    /// What the children said is kept in one file beside the config; a run whose children said nothing leaves none.
    #[test]
    fn the_stderr_of_the_children_is_kept_in_a_file() {
        let dir = tempfile::tempdir().unwrap();
        emit_child_stderr("", dir.path());
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
        emit_child_stderr("[orders] no such table\n", dir.path());
        let kept: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|f| std::fs::read_to_string(f.unwrap().path()).unwrap())
            .collect();
        assert_eq!(kept, ["[orders] no such table\n"]);
    }

    #[test]
    fn the_pool_skips_per_unit_only_under_split_and_resume() {
        assert!(per_unit_skip_applies(true, true));
        assert!(!per_unit_skip_applies(true, false));
        assert!(!per_unit_skip_applies(false, true));
        assert!(!per_unit_skip_applies(false, false));
    }

    #[test]
    fn only_a_process_rendering_several_exports_itself_uses_compact_cards() {
        assert!(compact_cards(false, 2, false));
        assert!(
            !compact_cards(false, 1, false),
            "one export gets the full card"
        );
        assert!(
            !compact_cards(true, 5, false),
            "a pinned --export gets the full card"
        );
        assert!(
            !compact_cards(false, 5, true),
            "subprocess children render their own"
        );
    }

    #[test]
    fn a_panic_under_the_card_ui_clears_the_sender_and_restores_the_flags() {
        let card_ui_panics = || {
            let _flags = RenderFlags::set(true, Some(true));
            let _ui = CardUi::start(0, 0);
            assert!(ipc::IN_PROCESS_TX.lock().unwrap().is_some());
            panic!("a worker panicked");
        };
        #[expect(
            clippy::disallowed_methods,
            reason = "the test catches the panic it provokes"
        )]
        let unwound = std::panic::catch_unwind(card_ui_panics);
        assert!(unwound.is_err());
        assert!(
            ipc::IN_PROCESS_TX
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .is_none()
        );
        assert!(!multi_export_mode());
        assert!(!MULTI_EXPORT_CONCURRENT.load(AtomicOrdering::Relaxed));
    }
}

#[cfg(test)]
mod run_concurrency_tests {
    use crate::pipeline::run::{FanOut, RunSummary, run_concurrency, run_export_pool};

    /// Every export gets its own outcome, in input order, on a pool no wider than the work.
    #[test]
    fn run_export_pool_answers_every_export_in_order() {
        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("rivet.yaml");
        let cfg = crate::config::Config::from_yaml(
            "source:\n  type: mysql\n  url: \"mysql://localhost/test\"\n\
             exports:\n\
             \x20 - {name: a, table: a, format: parquet, destination: {type: local, path: ./o}}\n\
             \x20 - {name: b, table: b, format: parquet, destination: {type: local, path: ./o}}\n\
             \x20 - {name: c, table: c, format: parquet, destination: {type: local, path: ./o}}\n",
        )
        .expect("three exports load");
        let exports: Vec<_> = cfg.exports.iter().collect();
        let (outcomes, workers) = run_export_pool(
            &crate::state::CommandState::of(config_path.to_str().unwrap()),
            &exports,
            |export, _state| {
                let summary = RunSummary {
                    export_name: export.name.clone(),
                    ..Default::default()
                };
                if export.name == "b" {
                    (Err(test_anyhow!("b refused")), summary)
                } else {
                    (Ok(()), summary)
                }
            },
        );
        assert_eq!(workers, 3, "never wider than the work");
        let names: Vec<_> = outcomes
            .iter()
            .map(|(_, s)| s.export_name.as_str())
            .collect();
        assert_eq!(
            names,
            ["a", "b", "c"],
            "one outcome per export, in input order"
        );
        assert!(outcomes[0].0.is_ok() && outcomes[1].0.is_err() && outcomes[2].0.is_ok());
    }

    /// Every input that can flip either answer, each against the row that differs only in it.
    #[test]
    fn run_concurrency_fans_out_exports_or_snapshot_legs_never_both() {
        let rows = [
            ((true, false, false, 3, false), (true, false)),
            ((false, true, false, 3, false), (true, false)),
            ((false, false, false, 3, false), (false, false)),
            ((true, false, true, 3, false), (false, true)),
            ((true, false, false, 1, false), (false, true)),
            ((true, false, false, 2, false), (true, false)),
            ((true, false, false, 1, true), (false, false)),
            ((false, false, false, 1, false), (false, false)),
        ];
        for ((flag, config_flag, one_export_named, exports, sibling_child), want) in rows {
            let asked = FanOut {
                flag,
                config_flag,
                one_export_named,
                exports,
                sibling_child,
            };
            assert_eq!(run_concurrency(asked), want, "{asked:?}");
        }
    }
}

#[cfg(test)]
mod pool_decision_tests {
    use crate::pipeline::run::{
        RunSummary, dominates_as_heavy, makespan_error_pct, makespan_graded, wave_header,
    };
    use crate::pipeline::split::unit_failed as split_unit_failed;

    #[test]
    fn a_heavy_export_dominates_only_above_its_fair_share() {
        assert!(
            dominates_as_heavy(60.0, 100.0, 2, false),
            "60 > 100/2 and heavy"
        );
        assert!(
            !dominates_as_heavy(60.0, 100.0, 2, true),
            "parallel_safe never dominates"
        );
        assert!(
            !dominates_as_heavy(50.0, 100.0, 2, false),
            "exactly the fair share"
        );
        assert!(
            dominates_as_heavy(2.0, 1.5, 0, false),
            "m=0 is one slot, not a divide-by-zero"
        );
    }

    #[test]
    fn makespan_error_is_signed_and_zero_without_a_prediction() {
        assert_eq!(makespan_error_pct(150.0, 100.0), 50.0);
        assert_eq!(makespan_error_pct(50.0, 100.0), -50.0);
        assert_eq!(makespan_error_pct(50.0, 0.0), 0.0);
    }

    #[test]
    fn the_pool_lines_read_minutes_and_a_single_export_has_no_wave_header() {
        assert_eq!(
            makespan_graded(150_000, 120.0),
            "  Pool: actual makespan 2.5 min vs predicted 2.0 min (+25%) — the model grades itself every run"
        );
        assert_eq!(wave_header("1", 1, 1), None);
        assert_eq!(
            wave_header("2", 3, 2).as_deref(),
            Some("\n  ── wave 2 · 2 export(s) ──")
        );
    }

    #[test]
    fn only_a_successful_split_unit_finished_its_share() {
        let unit = |name: &str, status: &str| RunSummary {
            export_name: name.into(),
            status: status.into(),
            ..Default::default()
        };
        let p = Some("orders#");
        assert!(!split_unit_failed(p, &unit("orders#1", "success"), true));
        assert!(
            split_unit_failed(p, &unit("orders#1", "skipped"), true),
            "a skipped unit wrote no window manifest"
        );
        assert!(split_unit_failed(p, &unit("orders#1", "failed"), true));
        assert!(
            split_unit_failed(p, &unit("orders#1", "success"), false),
            "errored"
        );
        assert!(
            !split_unit_failed(p, &unit("users", "failed"), false),
            "not a unit"
        );
        assert!(
            !split_unit_failed(None, &unit("orders#1", "failed"), false),
            "no split"
        );
    }
}

#[cfg(test)]
mod pool_harm_tests {
    use crate::pipeline::run::{HarmWindow, run_harm_verdict};

    fn pool() -> HarmWindow {
        HarmWindow::Pool {
            exports: 154,
            slots: 5,
        }
    }

    /// The pool-window verdict was the untested twin of run_diagnosis's spill flag (same threshold, same filter, zero cover).
    #[test]
    fn pool_harm_verdict_fires_at_threshold_on_tmp_disk_only() {
        let at = vec![("mysql_created_tmp_disk_tables".to_string(), 100_i64)];
        let line = run_harm_verdict(&at, pool()).expect("threshold reached");
        assert!(line.contains("100 tmp-disk spills") && line.contains("154 exports"));
        let below = vec![("mysql_created_tmp_disk_tables".to_string(), 99_i64)];
        assert!(run_harm_verdict(&below, pool()).is_none());
        let other = vec![("mysql_innodb_rows_read".to_string(), 1_000_000_i64)];
        assert!(run_harm_verdict(&other, pool()).is_none());
    }

    /// The run-level verdict must see EVERY engine's spill counter, not just MySQL's.
    #[test]
    fn run_harm_verdict_sees_postgres_temp_files_with_its_own_unit() {
        let pg = vec![
            ("pg_temp_files".to_string(), 60_i64),
            ("pg_temp_files_replica".to_string(), 60_i64),
        ];
        let line = run_harm_verdict(&pg, pool()).expect("120 temp files must reach the threshold");
        assert!(
            line.contains("120 temp-file spills"),
            "PG's count must be summed and named as temp FILES: {line}"
        );
        assert!(
            !line.contains("tmp-disk"),
            "must not print MySQL's unit for a temp_files count: {line}"
        );
        let noise = vec![
            ("pg_tup_returned".to_string(), 9_000_000_i64),
            ("pg_blks_read".to_string(), 5_000_000_i64),
            ("pg_deadlocks".to_string(), 7_i64),
        ];
        assert!(run_harm_verdict(&noise, pool()).is_none());
    }

    /// The line the per-export DIAGNOSIS hedge points at is now emitted by the PARALLEL parents too, so its frame must describe THAT window (concurrent exports, no slot cap) and name a lever that path actually has.
    #[test]
    fn run_harm_verdict_frames_the_parallel_window_in_its_own_terms() {
        let spills = vec![("mysql_created_tmp_disk_tables".to_string(), 300_i64)];
        let par =
            run_harm_verdict(&spills, HarmWindow::Parallel { exports: 12 }).expect("300 >= 100");
        assert!(
            par.contains("12 concurrent exports") && !par.contains("slots"),
            "parallel frame must not claim pool slots: {par}"
        );
        assert!(
            par.contains("export concurrency"),
            "parallel lever must be the concurrency, not `--pool` slots alone: {par}"
        );
        let pooled = run_harm_verdict(&spills, pool()).expect("300 >= 100");
        assert!(
            pooled.contains("5 slots") && pooled.contains("`--pool` slots"),
            "pool frame keeps its slot lever: {pooled}"
        );
    }

    /// The per-export DIAGNOSIS hedge points at "the run-level harm line", and that line exists only where a parent BRACKETS the window.
    #[test]
    fn every_concurrent_export_parent_brackets_the_run_harm_window() {
        let whole = include_str!("run.rs");
        let src = &whole[..whole
            .find("\n#[cfg(test)]")
            .expect("run.rs has test modules")];
        let open = concat!("RunHarmBracket::", "open(");
        let close = concat!(".close_and", "_warn(");
        let anchors = [
            ("run_in_children", "\nfn run_in_children("),
            ("run_on_threads", "\nfn run_on_threads("),
            ("run_waves", "\npub(crate) fn run_waves("),
            ("run_pool", "\npub(crate) fn run_pool("),
        ];
        let mut starts: Vec<(&str, usize)> = anchors
            .iter()
            .map(|(name, sig)| {
                (
                    *name,
                    src.find(sig)
                        .unwrap_or_else(|| panic!("{name}'s signature moved — update the anchor")),
                )
            })
            .collect();
        starts.sort_by_key(|(_, at)| *at);
        for (i, (name, at)) in starts.iter().enumerate() {
            let end = starts.get(i + 1).map(|(_, n)| *n).unwrap_or(src.len());
            let body = &src[*at..end];
            assert!(
                body.contains(open) && body.contains(close),
                "{name} runs exports concurrently, so it must bracket the run-level \
                 harm window — the per-export DIAGNOSIS hedge points at the line it emits"
            );
        }
        assert_eq!(
            src.matches(open).count(),
            4,
            "expected one bracket per concurrent path: run/processes, run/threads, \
             run_waves/parallel, run_pool"
        );
    }

    /// A wave run's harm frame must describe what HAPPENED, not what was asked for.
    #[test]
    fn wave_harm_window_is_framed_by_the_peak_that_actually_overlapped() {
        use crate::pipeline::run::wave_harm_window;
        assert_eq!(
            wave_harm_window(1, 12),
            Some(HarmWindow::Serial { exports: 12 }),
            "a serialized run must not be framed as a concurrent one"
        );
        assert_eq!(
            wave_harm_window(3, 12),
            Some(HarmWindow::Parallel { exports: 3 }),
            "the frame must report the peak width, not the export count"
        );
        assert_eq!(wave_harm_window(0, 0), None);
    }

    /// The POOL's frame is a concurrency claim too, so it must come from the concurrency.
    #[test]
    fn pool_harm_window_is_framed_by_the_concurrency_the_pool_had() {
        use crate::pipeline::run::pool_harm_window;
        assert_eq!(
            pool_harm_window(5, 1, 0),
            Some(HarmWindow::Serial { exports: 1 }),
            "a pool with one export to drain never overlapped anything"
        );
        assert_eq!(
            pool_harm_window(1, 8, 0),
            Some(HarmWindow::Serial { exports: 8 }),
            "`--pool 1` is a serial run whatever the export count"
        );
        assert_eq!(
            pool_harm_window(5, 0, 8),
            Some(HarmWindow::Serial { exports: 8 }),
            "heavies never co-run, so an all-heavy pool overlapped nothing"
        );
        assert_eq!(
            pool_harm_window(5, 1, 7),
            Some(HarmWindow::Pool {
                exports: 8,
                slots: 5
            }),
            "one safe export can co-run with the single running heavy"
        );
        assert_eq!(
            pool_harm_window(5, 12, 0),
            Some(HarmWindow::Pool {
                exports: 12,
                slots: 5
            })
        );
        assert_eq!(
            pool_harm_window(2, 2, 0),
            Some(HarmWindow::Pool {
                exports: 2,
                slots: 2
            })
        );
        assert_eq!(pool_harm_window(5, 0, 0), None);
    }

    /// The run-mode label decides whether the throughput self-check keeps its ACTIONABLE tail ("check governor sheds / adaptive batch shrinks / source load") or excuses the drop as source sharing.
    #[test]
    fn run_mode_labels_report_the_concurrency_that_happened() {
        use crate::pipeline::run::{
            pool_is_concurrent, pool_mode_label, run_mode_label, wave_mode_label,
        };
        assert_eq!(wave_mode_label(3), "wave-parallel-processes");
        assert_eq!(
            wave_mode_label(1),
            "wave-sequential",
            "a `--parallel` run the cost gate serialized did not share the source"
        );
        assert_eq!(
            wave_mode_label(0),
            "wave-sequential",
            "the non-parallel wave path never raises the peak"
        );
        assert_eq!(pool_mode_label(true), "pool");
        assert_eq!(
            pool_mode_label(false),
            "pool-serial",
            "a pool that never overlapped must not be labelled a pool run"
        );
        assert!(pool_is_concurrent(5, 12, 0) && pool_is_concurrent(2, 2, 0));
        assert!(!pool_is_concurrent(5, 1, 0), "one export cannot overlap");
        assert!(!pool_is_concurrent(1, 8, 0), "one slot cannot overlap");
        assert!(!pool_is_concurrent(4, 0, 0));
        assert!(
            !pool_is_concurrent(5, 0, 8),
            "heavies serialize against each other, so an all-heavy queue never \
             overlaps however many slots were asked for"
        );
        assert!(
            pool_is_concurrent(5, 1, 7),
            "one parallel_safe export rides alongside the running heavy"
        );
        assert_eq!(run_mode_label(4, true), "parallel-processes");
        assert_eq!(run_mode_label(4, false), "parallel-threads");
        for processes in [true, false] {
            assert_eq!(
                run_mode_label(1, processes),
                "sequential",
                "a top-level run that overlapped nothing must keep the actionable \
                 attribution, whichever path asked for concurrency"
            );
            assert_eq!(run_mode_label(0, processes), "sequential");
        }
    }

    /// The wave runner's label is a PER-EXPORT fact, not a run-level one.
    #[test]
    fn a_wave_export_is_labelled_by_the_batch_it_ran_in_not_the_runs_widest() {
        use crate::config::{ExportConfig, sample_export};
        use crate::pipeline::run::{
            RunModes, cost_gate_batches, wave_batch_modes, wave_mode_label,
        };
        let safe = |n: &str| {
            let mut e = sample_export(n);
            e.parallel_safe = Some(true);
            e
        };
        let exports = [
            sample_export("orders"),
            sample_export("events"),
            safe("dim_a"),
            safe("dim_b"),
            safe("dim_c"),
        ];
        let pending: Vec<&ExportConfig> = exports.iter().collect();
        let batches = cost_gate_batches(&pending);
        assert_eq!(
            batches.iter().map(Vec::len).collect::<Vec<_>>(),
            vec![1, 1, 3],
            "the cost gate emits one single-child batch per heavy export plus \
             one concurrent batch for the parallel_safe ones"
        );
        let peak = crate::pipeline::run::peak_of(&batches);
        assert_eq!((peak, crate::pipeline::run::peak_of(&[])), (3, 0));
        assert_eq!(wave_mode_label(peak), "wave-parallel-processes");

        let modes: std::collections::HashMap<String, &'static str> =
            wave_batch_modes(&batches).into_iter().collect();
        assert_eq!(modes.len(), exports.len(), "every export gets a label");
        for lone in ["orders", "events"] {
            assert_eq!(
                modes[lone], "wave-sequential",
                "'{lone}' ran in a single-child batch, and batches run one after \
                 another — it shared the source with nothing"
            );
        }
        for batched in ["dim_a", "dim_b", "dim_c"] {
            assert_eq!(
                modes[batched], "wave-parallel-processes",
                "'{batched}' really did run alongside its two siblings"
            );
        }

        let resolver = RunModes::per_export(wave_mode_label(peak), modes);
        assert_eq!(resolver.for_export("orders"), "wave-sequential");
        assert_eq!(resolver.for_export("dim_b"), "wave-parallel-processes");
        assert_eq!(
            resolver.for_export("an-export-no-batch-covered"),
            "wave-parallel-processes",
            "an export the map never saw falls back to the RUN label — hedged \
             text on a serial export is harmless, a false 'check governor \
             sheds' on a concurrent one is not"
        );
    }

    /// The pool's label is a PER-EXPORT fact too, and for a reason its own run-level predicate already documents.
    #[test]
    fn a_pool_export_is_labelled_by_the_overlap_it_measured_not_the_runs_widest() {
        use crate::pipeline::run::{
            RunModes, pool_export_modes, pool_is_concurrent, pool_mode_label,
        };
        assert!(
            pool_is_concurrent(5, 1, 7),
            "one parallel_safe export rides alongside the running heavy"
        );
        let mut windows: Vec<(String, i64, i64)> =
            vec![("dim_small".into(), 0, 50), ("orders".into(), 0, 100)];
        for (i, start) in (100..700).step_by(100).enumerate() {
            windows.push((format!("heavy_{i}"), start, start + 100));
        }
        let modes: std::collections::HashMap<String, &'static str> =
            pool_export_modes(&windows).into_iter().collect();
        assert_eq!(modes.len(), windows.len(), "every export gets a label");
        for overlapped in ["dim_small", "orders"] {
            assert_eq!(
                modes[overlapped],
                pool_mode_label(true),
                "'{overlapped}' really did share the window with a sibling"
            );
        }
        for solo in (0..6).map(|i| format!("heavy_{i}")) {
            assert_eq!(
                modes[&solo], "pool-serial",
                "'{solo}' ran after the safe work drained, alone — it must keep \
                 the actionable pointer however concurrent the RUN was"
            );
        }
        assert_eq!(
            pool_export_modes(&[("a".into(), 0, 100), ("b".into(), 100, 200)])
                .into_iter()
                .map(|(_, m)| m)
                .collect::<Vec<_>>(),
            vec!["pool-serial", "pool-serial"],
            "back-to-back exports did not overlap"
        );

        let resolver = RunModes::per_export(pool_mode_label(true), modes);
        assert_eq!(resolver.for_export("heavy_3"), "pool-serial");
        assert_eq!(resolver.for_export("orders"), "pool");
        assert_eq!(
            resolver.for_export("an-export-no-window-covered"),
            "pool",
            "an export the map never saw falls back to the RUN label — the same \
             fail-safe direction the wave twin uses"
        );

        let whole = include_str!("run.rs");
        let code: String = whole[..whole.find("\n#[cfg(test)]").expect("test modules")]
            .lines()
            .map(|l| l.split("//").next().unwrap_or(""))
            .collect::<Vec<_>>()
            .join("\n");
        let pool_body = &code[code
            .find("\npub(crate) fn run_pool(")
            .expect("run_pool's signature moved — update the anchor")..];
        assert!(
            pool_body.contains("pool_export_modes(&pool_windows)")
                && pool_body.contains("RunModes::per_export("),
            "the pool tail must attribute per export from the windows it \
             measured; `RunModes::uniform` here is the defect"
        );
    }

    /// The column of names is as wide as the longest one, counted in characters.
    #[test]
    fn the_longest_name_is_counted_in_characters() {
        let named = ["ab", "élévé", "abc"].map(crate::config::sample_export);
        let all: Vec<_> = named.iter().collect();
        assert_eq!(crate::pipeline::run::longest_name(&all), 5);
        assert_eq!(crate::pipeline::run::longest_name(&[]), 0);
    }

    /// `apply --parallel` that serialises the whole run must SAY so, at a level the operator sees.
    #[test]
    fn a_degenerate_pool_apply_warns_instead_of_serialising_in_silence() {
        use crate::config::{ExportConfig, sample_export};
        use crate::pipeline::run::{degenerate_pool_warning, pool_safe_heavy_split};
        let safe = |n: &str| {
            let mut e = sample_export(n);
            e.parallel_safe = Some(true);
            e
        };

        let generated = [
            sample_export("orders"),
            sample_export("events"),
            sample_export("users"),
        ];
        let refs: Vec<&ExportConfig> = generated.iter().collect();
        let (s, h) = pool_safe_heavy_split(&refs);
        assert_eq!((s, h), (0, 3), "a generated config is all-heavy");
        let line = degenerate_pool_warning(s, h, 4)
            .expect("a `--pool` run that cannot overlap anything must say so");
        assert!(
            line.contains("no concurrency") && line.contains("3 export(s)"),
            "the warning must name the symptom: {line}"
        );
        assert!(
            line.contains("parallel_safe: true") && line.contains("--annotate-waves"),
            "…and the lever, or it is a complaint rather than a diagnostic: {line}"
        );

        let mixed = [sample_export("orders"), safe("dim_a"), safe("dim_b")];
        let mrefs: Vec<&ExportConfig> = mixed.iter().collect();
        let (ms, mh) = pool_safe_heavy_split(&mrefs);
        assert_eq!(
            degenerate_pool_warning(ms, mh, 4),
            None,
            "a pool with safe exports overlaps them — nothing to warn about"
        );
        assert_eq!(degenerate_pool_warning(0, 3, 1), None);
        assert_eq!(degenerate_pool_warning(0, 1, 4), None);
    }

    /// RED against returning `None` unconditionally (the shipped silence) and against firing when the gate DID batch something (the noise failure.
    #[test]
    fn a_degenerate_parallel_apply_warns_instead_of_serialising_in_silence() {
        use crate::config::{ExportConfig, sample_export};
        use crate::pipeline::run::{cost_gate_batches, degenerate_parallel_warning};
        let widths = |exports: &[ExportConfig]| -> Vec<usize> {
            let refs: Vec<&ExportConfig> = exports.iter().collect();
            cost_gate_batches(&refs).iter().map(Vec::len).collect()
        };
        let safe = |n: &str| {
            let mut e = sample_export(n);
            e.parallel_safe = Some(true);
            e
        };

        let hand_written = [
            sample_export("orders"),
            sample_export("events"),
            sample_export("users"),
        ];
        let w = widths(&hand_written);
        assert_eq!(w, vec![1, 1, 1], "the cost gate serialised the whole wave");
        let line = degenerate_parallel_warning("1", &w)
            .expect("a `--parallel` run with no concurrency must say so");
        assert!(
            line.contains("no concurrency") && line.contains("3 export(s)"),
            "the warning must name the symptom: {line}"
        );
        assert!(
            line.contains("parallel_safe: true") && line.contains("rivet plan"),
            "…and the lever, or it is a complaint rather than a diagnostic: {line}"
        );

        let mixed = [sample_export("orders"), safe("dim_a"), safe("dim_b")];
        assert_eq!(widths(&mixed), vec![1, 2]);
        assert_eq!(degenerate_parallel_warning("1", &widths(&mixed)), None);
        assert_eq!(
            degenerate_parallel_warning("1", &widths(&[safe("only")])),
            None
        );
        assert_eq!(degenerate_parallel_warning("1", &[]), None);

        let whole = include_str!("run.rs");
        let code: String = whole[..whole.find("\n#[cfg(test)]").expect("test modules")]
            .lines()
            .map(|l| l.split("//").next().unwrap_or(""))
            .collect::<Vec<_>>()
            .join("\n");
        let waves = &code[code
            .find("    fn wave_in_children(")
            .expect("wave_in_children's signature moved — update the anchor")..];
        let at = waves
            .find("degenerate_parallel_warning(")
            .expect("wave_in_children must call the diagnostic");
        let statement = &waves[at.max(200) - 200..waves.len().min(at + 400)];
        assert!(
            statement.contains("log::warn!"),
            "the diagnostic must be emitted at WARN — the default log filter is \
             `warn`, so an `info` line about a run being slow reaches nobody:\n\
             {statement}"
        );
        let run_batches = waves
            .find("for batch in &batches {")
            .expect("wave_in_children runs its batches in a loop");
        assert!(
            at < run_batches,
            "the warning must print BEFORE the wave's batches execute — a \
             diagnostic that lands after the slow run has already happened is a \
             post-mortem, not a lever"
        );
    }

    /// The peak a pool can reach is capped by BOTH the slots and the shape of the queue.
    #[test]
    fn pool_peak_counts_the_heavy_serialization_not_just_the_slots() {
        use crate::pipeline::run::{next_eligible, pool_peak_concurrency};
        assert_eq!(pool_peak_concurrency(5, 12, 0), 5);
        assert_eq!(pool_peak_concurrency(5, 3, 0), 3);
        assert_eq!(pool_peak_concurrency(1, 8, 0), 1);
        assert_eq!(pool_peak_concurrency(5, 0, 0), 0);
        assert_eq!(
            pool_peak_concurrency(5, 0, 8),
            1,
            "eight heavies through five slots still run one at a time"
        );
        assert_eq!(pool_peak_concurrency(5, 2, 6), 3);
        assert_eq!(
            pool_peak_concurrency(2, 9, 4),
            2,
            "the slot cap still binds when the queue could go wider"
        );
        assert_eq!(next_eligible(&[false, false, false], true), None);
        assert_eq!(next_eligible(&[false, true, false], true), Some(1));
        assert_eq!(next_eligible(&[false, false], false), Some(0));
    }

    /// The serialized frame must also drop the LEVER.
    #[test]
    fn run_harm_verdict_for_a_serialized_run_names_no_concurrency_lever() {
        let spills = vec![
            ("Created_tmp_disk_tables".to_string(), 40_i64),
            ("mysql_created_tmp_disk_tables".to_string(), 60_i64),
        ];
        let line = run_harm_verdict(&spills, HarmWindow::Serial { exports: 12 })
            .expect("100 reaches the shared threshold");
        assert!(
            line.contains("12 exports, run one at a time"),
            "the frame must say the exports did not overlap: {line}"
        );
        assert!(
            !line.contains("concurrent"),
            "a serialized run must claim no concurrency: {line}"
        );
        assert!(
            !line.contains("--pool") && !line.contains("export concurrency"),
            "there is no concurrency to lower on this path — naming the lever \
             sends the operator to shrink a 1: {line}"
        );
        assert!(
            line.contains("`chunk_size`") && line.contains("`tuning.batch_size`"),
            "the levers this window DOES have must still be named: {line}"
        );
    }

    /// A runner may not spell its own concurrency claim as a LITERAL.
    #[test]
    fn a_runner_never_spells_its_concurrency_claim_as_a_literal() {
        let whole = include_str!("run.rs");
        let src = &whole[..whole
            .find("\n#[cfg(test)]")
            .expect("run.rs has test modules")];
        let code: String = src
            .lines()
            .map(|l| l.split("//").next().unwrap_or(""))
            .collect::<Vec<_>>()
            .join("\n");
        for (needle, owner) in [
            ("\"wave-parallel-processes\"", "wave_mode_label"),
            ("\"wave-sequential\"", "wave_mode_label"),
            ("\"pool\"", "pool_mode_label"),
            ("\"pool-serial\"", "pool_mode_label"),
            ("\"parallel-processes\"", "run_mode_label"),
            ("\"parallel-threads\"", "run_mode_label"),
            ("\"sequential\"", "run_mode_label"),
        ] {
            assert_eq!(
                code.matches(needle).count(),
                1,
                "{needle} must appear ONCE, inside {owner} — a second occurrence is a \
                 runner claiming a concurrency it did not measure"
            );
        }
        for call in [
            "wave_mode_label(tally.peak)",
            "pool_mode_label(self.concurrent)",
            "pool_harm_window(m, safe_pending, heavy_pending)",
            "pool_is_concurrent(m, safe_pending, heavy_pending)",
            "run_mode_label(exports.len(), true)",
            "run_mode_label(done.workers, false)",
        ] {
            assert!(
                code.contains(call),
                "expected the runner to decide from what happened: `{call}`"
            );
        }
        let pool_body = &code[code
            .find("\npub(crate) fn run_pool(")
            .expect("run_pool's signature moved — update the anchor")..];
        assert!(
            !pool_body.contains("HarmWindow::"),
            "the pool must route its harm frame through `pool_harm_window`, not \
             construct a window from the invocation"
        );
    }
}

#[cfg(test)]
pub(crate) mod run_tail_tests {
    use crate::config::ExportConfig;
    use crate::pipeline::run;
    use crate::pipeline::run::{
        RunModes, fold_failures, owns_throughput_self_check, pool_safe_heavy_split,
        reports_run_aggregate, self_check_throughput_as, snapshot_then_stamp, tail_plan,
    };
    use crate::test_stub::warn_log::{captured_warnings_mentioning, install_warn_capture};

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig {
            cases: 256, ..Default::default()
        })]

        /// TOTALITY over any composition: the fold errs IFF the batch holds a failure, and when a DataIntegrityError is anywhere in the mix the representative marker survives the context chain (exit 3, never 1) no matter where it sits or how much noise surrounds it.
        #[test]
        fn fold_failures_errs_iff_nonempty_and_integrity_marker_survives_anywhere(
            plain in 0usize..4,
            integrity_at in proptest::option::of(0usize..4),
        ) {
            let mut failures: Vec<anyhow::Error> =
                (0..plain).map(|i| test_anyhow!("plain failure {i}")).collect();
            if let Some(at) = integrity_at {
                let at = at.min(failures.len());
                failures.insert(
                    at,
                    crate::error::coded(
                        crate::error::codes::RUN_RECONCILE_MISMATCH,
                        "checksum mismatch",
                    ),
                );
            }
            let n = failures.len();
            let out = fold_failures(failures, "prop batch");
            proptest::prop_assert_eq!(out.is_err(), n > 0, "err IFF non-empty (n={})", n);
            if integrity_at.is_some() {
                let err = out.unwrap_err();
                proptest::prop_assert!(
                    crate::error::code_of(&err) == Some(crate::error::codes::RUN_RECONCILE_MISMATCH),
                    "the integrity code must survive the fold's context \
                     chain wherever it sat: {err:#}"
                );
            }
        }
    }

    /// `fold_failures` is the shared representative-failure fold the three orchestrator tails route through (arch-roast 2026-08-21).
    #[test]
    fn fold_failures_returns_ok_only_when_empty_and_keeps_the_typed_marker() {
        use crate::error::{coded, codes};

        assert!(fold_failures(Vec::new(), " in the pool").is_ok());

        let one = fold_failures(
            vec![coded(codes::RUN_RECONCILE_MISMATCH, "rows differ")],
            " across waves",
        )
        .expect_err("a failure must not fold to Ok");
        assert_eq!(
            crate::error::classify_exit(&one),
            3,
            "a single data-integrity failure must still exit 3"
        );

        let many = fold_failures(
            vec![
                test_anyhow!("plain boom"),
                coded(codes::RUN_RECONCILE_MISMATCH, "rows differ"),
            ],
            " in the pool",
        )
        .expect_err("failures must not fold to Ok");
        assert_eq!(
            crate::error::classify_exit(&many),
            3,
            "the data-integrity marker must survive under the summary context, \
             or a mixed batch exits on the wrong reason"
        );
        let msg = format!("{many:#}");
        assert!(
            msg.contains("2 export(s) failed in the pool"),
            "the fold must count every failure and carry the caller's context; got: {msg}"
        );
        assert!(
            msg.contains("plain boom"),
            "the non-representative failures must still be listed; got: {msg}"
        );
    }

    #[test]
    fn fold_failures_exits_on_the_primary_class_never_on_another_exports_text() {
        use crate::error::{CodedError, classify_exit, codes};
        let permanent = vec![
            anyhow::Error::new(CodedError::new(
                codes::CONFIG_NO_EXPORTS,
                "export 'session_timeouts' has a dns_records column",
            )),
            test_anyhow!("unsupported column type"),
        ];
        assert_eq!(classify_exit(&fold_failures(permanent, "").unwrap_err()), 1);
        let retryable = vec![
            crate::test_stub::socket_failed(
                std::io::ErrorKind::ConnectionReset,
                "connection reset by peer",
            ),
            test_anyhow!("permission denied on table x"),
        ];
        assert_eq!(classify_exit(&fold_failures(retryable, "").unwrap_err()), 2);
    }

    /// The aggregate a run of `n` exports leaves its tail, built by the REAL producer (`aggregate::build`) over the per-export entries.
    fn aggregate_of(n: usize) -> crate::state::RunAggregate {
        let entries: Vec<crate::state::RunAggregateEntry> = (0..n)
            .map(|i| crate::state::RunAggregateEntry {
                snapshot_rows: 0,
                export_name: format!("export_{i}"),
                status: "success".to_string(),
                run_id: "this-run".to_string(),
                answered_by_run: None,
                rows: 10,
                files: 1,
                bytes: 0,
                bytes_read: 0,
                duration_ms: 5,
                mode: "full".to_string(),
                error_message: None,
                skip_reason: None,
            })
            .collect();
        let now = chrono::Utc::now();
        run::aggregate::build(
            entries,
            now,
            now,
            Some("cfg.yaml"),
            run::run_mode_label(n, false),
        )
    }

    /// `--json` / `--summary-output` must emit a document on EVERY run, including one that exports nothing.
    #[test]
    fn either_machine_channel_asks_for_the_document() {
        use crate::pipeline::run::machine_document_requested;
        let out = std::path::Path::new("summary.json");
        assert!(machine_document_requested(Some(out), false));
        assert!(machine_document_requested(None, true));
        assert!(machine_document_requested(Some(out), true));
        assert!(!machine_document_requested(None, false));
    }

    #[test]
    fn tail_plan_emits_a_machine_document_for_a_zero_export_run() {
        assert!(
            tail_plan(&aggregate_of(0), true).machine_output,
            "a zero-export run must still write --summary-output / print --json"
        );
        assert!(
            !tail_plan(&aggregate_of(0), true).aggregate,
            "no card, no run_aggregate row"
        );
        assert!(tail_plan(&aggregate_of(1), true).machine_output);
        assert!(!tail_plan(&aggregate_of(1), true).aggregate);
        assert!(tail_plan(&aggregate_of(2), true).aggregate);
        assert!(
            !tail_plan(&aggregate_of(2), true).machine_output,
            "the aggregate path writes --summary-output via persist; a second \
             write here would race it"
        );
        assert!(!tail_plan(&aggregate_of(0), false).machine_output);
        assert!(!tail_plan(&aggregate_of(1), false).machine_output);
    }

    /// Exactly once per export per run — the half that is easy to get backwards.
    #[test]
    fn a_reexecd_child_defers_the_throughput_self_check_to_its_parent() {
        assert!(
            !owns_throughput_self_check(true),
            "a re-exec'd child must defer — its parent aggregates the same row, \
             and the child's stderr is captured to a file"
        );
        assert!(
            owns_throughput_self_check(false),
            "a top-level run owns its own self-check — deferring it to a parent \
             that does not exist is how the check goes silent everywhere"
        );
    }

    /// …and the MARKER the deferral keys on must be one only a real parent can set.
    #[test]
    fn the_documented_ipc_variable_alone_does_not_silence_the_self_check() {
        use crate::pipeline::run::is_reexecd_child;
        assert!(
            !is_reexecd_child(true, false),
            "`RIVET_IPC_EVENTS` is a documented user-facing switch — a process \
             that merely emits NDJSON progress has no parent to defer to, and \
             deferring there is how the check goes silent everywhere"
        );
        assert!(
            !is_reexecd_child(false, true),
            "the internal marker without the IPC stream is not a child either"
        );
        assert!(
            is_reexecd_child(true, true),
            "a real re-exec'd child carries BOTH markers and must defer"
        );
        assert!(
            !is_reexecd_child(false, false),
            "a plain run owns its check"
        );
        use crate::host_env::EnvVar;
        let child = crate::pipeline::parallel_children::child_command("rivet".as_ref());
        for marker in [EnvVar::IpcEvents, EnvVar::ParentOwnsSelfCheck] {
            assert!(
                child
                    .get_envs()
                    .any(|(k, v)| k == marker.name() && v == Some("1".as_ref())),
                "a spawned child carries {}, or it reports a regression into a captured \
                 stderr file while the parent reports it too",
                marker.name()
            );
        }
    }

    /// The same contract one layer up, at the EMISSION.
    #[test]
    fn a_reexecd_child_stays_silent_while_a_parent_emits_the_regression() {
        install_warn_capture();
        let export = "run_tail_selfcheck_probe_export";
        let state = crate::state::StateStore::open_in_memory().expect("in-memory state");
        state
            .metrics()
            .record_metric_full(&crate::state::MetricRow {
                export_name: export.to_string(),
                run_id: "baseline-run".to_string(),
                duration_ms: 5_000,
                total_rows: 20_000,
                status: "success".to_string(),
                mode: Some("full".to_string()),
                ..Default::default()
            })
            .expect("record the baseline success");
        let entries = vec![crate::state::RunAggregateEntry {
            snapshot_rows: 0,
            export_name: export.to_string(),
            status: "success".to_string(),
            run_id: "this-run".to_string(),
            answered_by_run: None,
            rows: 20_000,
            files: 1,
            bytes: 0,
            bytes_read: 0,
            duration_ms: 20_000,
            mode: "full".to_string(),
            error_message: None,
            skip_reason: None,
        }];

        self_check_throughput_as(&state, &entries, &RunModes::uniform("sequential"), true);
        assert!(
            captured_warnings_mentioning(export).is_empty(),
            "a re-exec'd child must emit nothing — its stderr is captured to a \
             file and its parent reports the same export: {:?}",
            captured_warnings_mentioning(export)
        );

        self_check_throughput_as(&state, &entries, &RunModes::uniform("sequential"), false);
        let lines = captured_warnings_mentioning(export);
        assert_eq!(
            lines.len(),
            1,
            "a top-level run must report its own regression exactly once (0 \
             lines also means the WARN capture never installed): {lines:?}"
        );
        assert!(
            lines[0].contains("slower than its last success"),
            "the line must be the run-over-run self-check: {}",
            lines[0]
        );

        if crate::host_env::EnvVar::ParentOwnsSelfCheck
            .var_os()
            .is_none()
        {
            run::self_check_throughput(&state, &entries, &RunModes::uniform("sequential"));
            assert_eq!(
                captured_warnings_mentioning(export).len(),
                2,
                "the seam every tail calls must reach the same report"
            );
        }
    }

    /// The wave runner's per-export label, at the EMISSION.
    #[test]
    fn a_lone_wave_export_keeps_the_actionable_attribution_in_a_wide_run() {
        install_warn_capture();
        let lone = "run_tail_wave_lone_probe_export";
        let batched = "run_tail_wave_batched_probe_export";
        let state = crate::state::StateStore::open_in_memory().expect("in-memory state");
        let mut entries = Vec::new();
        for name in [lone, batched] {
            state
                .metrics()
                .record_metric_full(&crate::state::MetricRow {
                    export_name: name.to_string(),
                    run_id: "baseline-run".to_string(),
                    duration_ms: 5_000,
                    total_rows: 20_000,
                    status: "success".to_string(),
                    mode: Some("full".to_string()),
                    ..Default::default()
                })
                .expect("record the baseline success");
            entries.push(crate::state::RunAggregateEntry {
                snapshot_rows: 0,
                export_name: name.to_string(),
                status: "success".to_string(),
                run_id: "this-run".to_string(),
                answered_by_run: None,
                rows: 20_000,
                files: 1,
                bytes: 0,
                bytes_read: 0,
                duration_ms: 20_000,
                mode: "full".to_string(),
                error_message: None,
                skip_reason: None,
            });
        }
        let mut modes: std::collections::HashMap<String, &'static str> =
            std::collections::HashMap::new();
        modes.insert(lone.to_string(), run::wave_mode_label(1));
        modes.insert(batched.to_string(), run::wave_mode_label(3));
        self_check_throughput_as(
            &state,
            &entries,
            &RunModes::per_export(run::wave_mode_label(3), modes),
            false,
        );

        let lone_lines = captured_warnings_mentioning(lone);
        assert_eq!(lone_lines.len(), 1, "one line per export: {lone_lines:?}");
        assert!(
            lone_lines[0].contains("check governor sheds"),
            "an export that ran in its own single-child batch overlapped \
             nothing — it must keep the actionable pointer: {}",
            lone_lines[0]
        );
        let batched_lines = captured_warnings_mentioning(batched);
        assert_eq!(
            batched_lines.len(),
            1,
            "one line per export: {batched_lines:?}"
        );
        assert!(
            batched_lines[0].contains("share the source")
                && batched_lines[0].contains("wave-parallel-processes"),
            "an export that really did run alongside siblings names its mode: {}",
            batched_lines[0]
        );
    }

    /// The POOL's per-export label, at the EMISSION.
    #[test]
    fn a_lone_pool_export_keeps_the_actionable_attribution_in_a_concurrent_run() {
        install_warn_capture();
        let solo = "run_tail_pool_solo_probe_export";
        let overlapped = "run_tail_pool_overlapped_probe_export";
        let state = crate::state::StateStore::open_in_memory().expect("in-memory state");
        let mut entries = Vec::new();
        for name in [solo, overlapped] {
            state
                .metrics()
                .record_metric_full(&crate::state::MetricRow {
                    export_name: name.to_string(),
                    run_id: "baseline-run".to_string(),
                    duration_ms: 5_000,
                    total_rows: 20_000,
                    status: "success".to_string(),
                    mode: Some("full".to_string()),
                    ..Default::default()
                })
                .expect("record the baseline success");
            entries.push(crate::state::RunAggregateEntry {
                snapshot_rows: 0,
                export_name: name.to_string(),
                status: "success".to_string(),
                run_id: "this-run".to_string(),
                answered_by_run: None,
                rows: 20_000,
                files: 1,
                bytes: 0,
                bytes_read: 0,
                duration_ms: 20_000,
                mode: "full".to_string(),
                error_message: None,
                skip_reason: None,
            });
        }
        let windows = vec![
            ("a_parallel_safe_export".to_string(), 0, 5_000),
            (overlapped.to_string(), 0, 20_000),
            (solo.to_string(), 20_000, 40_000),
        ];
        let modes: std::collections::HashMap<String, &'static str> =
            run::pool_export_modes(&windows).into_iter().collect();
        self_check_throughput_as(
            &state,
            &entries,
            &RunModes::per_export(run::pool_mode_label(true), modes),
            false,
        );

        let solo_lines = captured_warnings_mentioning(solo);
        assert_eq!(solo_lines.len(), 1, "one line per export: {solo_lines:?}");
        assert!(
            solo_lines[0].contains("check governor sheds"),
            "a pool export whose window overlapped nothing must keep the \
             actionable pointer: {}",
            solo_lines[0]
        );
        let overlapped_lines = captured_warnings_mentioning(overlapped);
        assert_eq!(
            overlapped_lines.len(),
            1,
            "one line per export: {overlapped_lines:?}"
        );
        assert!(
            overlapped_lines[0].contains("share the source")
                && overlapped_lines[0].contains("pool"),
            "an export that really did share its window names its mode: {}",
            overlapped_lines[0]
        );
    }

    /// `apply --pool --split`'s notice promises the run's own predicted makespan "prints with the pool schedule".
    #[test]
    fn the_all_complete_split_resume_return_retracts_the_makespan_promise() {
        let plain = run::nothing_to_run_message(false);
        let after_split = run::nothing_to_run_message(true);
        assert!(
            plain.starts_with("apply --pool: nothing to run"),
            "the plain case keeps its one-line message: {plain}"
        );
        assert!(
            !plain.contains("makespan"),
            "with no `--split` notice emitted there is no forward reference to \
             retract: {plain}"
        );
        assert!(
            after_split.contains("makespan") && after_split.contains("does not print"),
            "the `--split` notice pointed at the predicted-makespan line, and \
             this return is above it — say so: {after_split}"
        );
        assert!(
            after_split.contains("--resume"),
            "and name the way out, since the units are complete rather than \
             broken: {after_split}"
        );
    }

    /// The card + `run_aggregate` row are multi-export-only, and it is ONE rule for the three tails that gate it.
    #[test]
    fn only_a_multi_export_run_reports_an_aggregate() {
        assert!(
            !reports_run_aggregate(&aggregate_of(0)),
            "a zero-export run has nothing to aggregate"
        );
        assert!(
            !reports_run_aggregate(&aggregate_of(1)),
            "one export: the per-export card already said it"
        );
        assert!(
            reports_run_aggregate(&aggregate_of(2)),
            "two exports: the aggregate reports"
        );
        assert!(reports_run_aggregate(&aggregate_of(9)));
        assert_eq!(
            tail_plan(&aggregate_of(1), false).aggregate,
            reports_run_aggregate(&aggregate_of(1))
        );
        assert_eq!(
            tail_plan(&aggregate_of(2), false).aggregate,
            reports_run_aggregate(&aggregate_of(2))
        );
    }

    /// The gate's SUBJECT, not just its predicate.
    #[test]
    fn the_aggregate_gate_reads_the_exports_the_run_actually_ran() {
        let fully_skipped = aggregate_of(0);
        assert_eq!(fully_skipped.total_exports, 0);
        assert!(
            !reports_run_aggregate(&fully_skipped),
            "a run that ran nothing must print no card and write no \
             `run_aggregate` row — the pre-skip config count (5) is what said \
             otherwise"
        );
        assert!(reports_run_aggregate(&aggregate_of(5)));

        let whole = include_str!("run.rs");
        let code: String = whole[..whole.find("\n#[cfg(test)]").expect("test modules")]
            .lines()
            .map(|l| l.split("//").next().unwrap_or(""))
            .collect::<Vec<_>>()
            .join("\n");
        let mut sites = 0;
        let gates = [
            concat!("reports_run", "_aggregate("),
            concat!("tail", "_plan("),
        ];
        for (at, _) in gates.iter().flat_map(|g| code.match_indices(g)) {
            if code[..at].trim_end().ends_with("fn") {
                continue;
            }
            let arg = code[at..]
                .split_once('(')
                .and_then(|(_, rest)| rest.split_once(')'))
                .map(|(a, _)| a.split(',').next().unwrap_or("").trim().to_string())
                .expect("a call has arguments");
            assert!(
                arg == "&agg" || arg == "agg",
                "the aggregate gate must be asked about the aggregate the tail \
                 built, not about a count re-derived at the call site (that is \
                 how `run_waves` came to ask about exports it had already \
                 skipped) — got `{arg}`"
            );
            sites += 1;
        }
        assert!(
            sites >= 2,
            "expected the gate inside `tail_plan` plus \
             `finish_run_tail`'s routing through it — found {sites}"
        );
        for tail_fn in ["fn run(", "fn run_waves(", "fn run_pool("] {
            let at = code.find(tail_fn).expect("orchestrator tail exists");
            let body = &code[at..code[at..]
                .find("\npub")
                .or_else(|| code[at..].find("\nfn "))
                .map(|o| at + o)
                .unwrap_or(code.len())];
            assert!(
                body.contains("finish_run_tail("),
                "{tail_fn} no longer routes through finish_run_tail — the \
                 shared-tail invariant (one aggregate, gated card, ungated \
                 self-check) is unenforced for it"
            );
        }
        for (at, _) in code.match_indices("total_exports") {
            let after = code[at + "total_exports".len()..].trim_start();
            assert!(
                !after.starts_with('=') || after.starts_with("=="),
                "run.rs ASSIGNS `total_exports` — a tail that overwrites the \
                 aggregate's own count re-derives the subject the type signature \
                 exists to fix, and it still type-checks: {}",
                code[at..].lines().next().unwrap_or("").trim()
            );
        }
    }

    /// The pool's `(safe, heavy)` census, which every concurrency claim is computed FROM.
    #[test]
    fn the_pool_census_counts_safe_and_heavy_exports_apart() {
        let mk = |name: &str, safe: Option<bool>| -> ExportConfig {
            let line = safe
                .map(|s| format!("parallel_safe: {s}\n"))
                .unwrap_or_default();
            serde_yaml_ng::from_str(&format!(
                "name: {name}\nquery: \"SELECT 1\"\nformat: parquet\ndestination:\n  \
                 type: local\n  path: /tmp\n{line}"
            ))
            .expect("parse test ExportConfig")
        };
        let mixed = [
            mk("s1", Some(true)),
            mk("h1", Some(false)),
            mk("s2", Some(true)),
            mk("h2", None),
            mk("h3", Some(false)),
        ];
        let refs: Vec<&ExportConfig> = mixed.iter().collect();
        assert_eq!(
            pool_safe_heavy_split(&refs),
            (2, 3),
            "two parallel_safe, three heavy (one of them by default)"
        );

        let all_safe: Vec<&ExportConfig> =
            mixed.iter().filter(|e| e.name.starts_with('s')).collect();
        assert_eq!(
            pool_safe_heavy_split(&all_safe),
            (2, 0),
            "no heavy export at all — heavy must be 0, not a divisor"
        );

        let all_heavy: Vec<&ExportConfig> =
            mixed.iter().filter(|e| e.name.starts_with('h')).collect();
        assert_eq!(
            pool_safe_heavy_split(&all_heavy),
            (0, 3),
            "a queue of heavies has ZERO safe exports — the count that decides \
             whether the pool ever overlapped anything"
        );
    }

    /// The window is stamped AFTER the source probe, never before.
    #[test]
    fn the_harm_window_is_stamped_after_the_probe_that_opens_it() {
        let probe_finished = std::cell::Cell::new(None);
        let (before, stamp) = snapshot_then_stamp(|| {
            std::thread::sleep(std::time::Duration::from_millis(25));
            probe_finished.set(Some(chrono::Utc::now()));
            vec![
                ("mysql_created_tmp_disk_tables".to_string(), 7_i64),
                ("mysql_innodb_rows_read".to_string(), 11_i64),
            ]
        });
        assert_eq!(
            before.len(),
            2,
            "the probe's value passes through unchanged"
        );
        let probe_finished = probe_finished.get().expect("the probe ran");
        assert!(
            stamp >= probe_finished,
            "the window start ({stamp}) predates the end of the probe that \
             measures it ({probe_finished}) — the run is being charged for its \
             own instrumentation"
        );
    }

    /// The product half of one `src/pipeline` source file.
    fn pipeline_product_code(text: &str) -> String {
        let mut product = String::with_capacity(text.len());
        let mut skipping = false;
        for line in text.lines() {
            if !skipping && line.starts_with("#[cfg(test)]") {
                skipping = true;
                continue;
            }
            if skipping {
                if line == "}" {
                    skipping = false;
                }
                continue;
            }
            product.push_str(line);
            product.push('\n');
        }
        product
            .lines()
            .map(|line| {
                let bytes = line.as_bytes();
                let (mut in_str, mut escaped, mut cut, mut i) = (false, false, line.len(), 0);
                while i < bytes.len() {
                    match bytes[i] {
                        _ if escaped => escaped = false,
                        b'\\' if in_str => escaped = true,
                        b'"' => in_str = !in_str,
                        b'/' if !in_str && bytes.get(i + 1) == Some(&b'/') => {
                            cut = i;
                            break;
                        }
                        _ => {}
                    }
                    i += 1;
                }
                &line[..cut]
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// Every top-level `fn` in `code`, as `(name, body)`.
    fn top_level_fns(code: &str) -> Vec<(String, String)> {
        let mut out = Vec::new();
        for (at, line) in std::iter::once((0usize, code.lines().next().unwrap_or(""))).chain(
            code.match_indices('\n')
                .map(|(i, _)| (i + 1, code[i + 1..].lines().next().unwrap_or(""))),
        ) {
            let decl = line
                .strip_prefix("pub ")
                .or_else(|| {
                    line.starts_with("pub(")
                        .then(|| line.split_once(") ").map(|(_, r)| r))
                        .flatten()
                })
                .unwrap_or(line);
            let decl = decl.strip_prefix("async ").unwrap_or(decl);
            if !decl.starts_with("fn ") {
                continue;
            }
            let name = decl["fn ".len()..]
                .split(['(', '<'])
                .next()
                .unwrap_or_default()
                .to_string();
            let body_start = at
                + code[at..]
                    .find('{')
                    .unwrap_or_else(|| panic!("no body found for `{name}`"));
            let end = code[body_start..]
                .find("\n}")
                .map(|i| body_start + i)
                .unwrap_or_else(|| panic!("no top-level close found for `{name}`"));
            out.push((name, code[body_start..end].to_string()));
        }
        out
    }

    /// The self-check reaches every orchestrator through ONE seam.
    #[test]
    fn every_orchestrator_tail_routes_the_self_check_through_one_seam() {
        let exempt: &[(&str, &str, &str)] = &[
            (
                "job.rs",
                "run_snapshot_legs",
                "a PER-EXPORT job's legs, not a run tail: it runs a CDC export's \
                 initial-snapshot children. The orchestrator that drives it (run / \
                 run_waves / run_pool) owns the run's self-check, and emitting one \
                 here too would report every export twice.",
            ),
            (
                "apply_cmd.rs",
                "apply_document",
                "the DOCUMENT `rivet apply` emits on --summary-output / --json, built \
                 from one entry after `run_apply_command`'s tail has already run the \
                 self-check on that entry (or from the answering run of a replay, \
                 which ran nothing); a second check here would report it twice.",
            ),
            (
                "run.rs",
                "pool_worker",
                "a per-export worker loop of `run_pool`: `run_pool`'s own \
                 `finish_run_tail` owns the self-check once the workers join, so \
                 one here would report every export twice.",
            ),
        ];

        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/pipeline");
        let mut files: Vec<(String, String)> = Vec::new();
        let mut stack = vec![root.clone()];
        while let Some(dir) = stack.pop() {
            for entry in std::fs::read_dir(&dir).expect("read src/pipeline") {
                let path = entry.expect("dir entry").path();
                if path.is_dir() {
                    stack.push(path);
                    continue;
                }
                if path.extension().and_then(|e| e.to_str()) != Some("rs") {
                    continue;
                }
                let rel = path
                    .strip_prefix(&root)
                    .expect("under pipeline")
                    .to_string_lossy()
                    .replace('\\', "/");
                let text = std::fs::read_to_string(&path).expect("read source");
                files.push((rel, pipeline_product_code(&text)));
            }
        }
        assert!(
            files.len() > 10,
            "the pipeline walk found only {} files — the scanner is blind",
            files.len()
        );

        let helper = concat!("aggregate::warn_throughput", "_regressions(");
        let seam = concat!("self_check", "_throughput(");
        let helper_callers: Vec<String> = files
            .iter()
            .flat_map(|(rel, code)| {
                code.match_indices(helper)
                    .map(move |(i, _)| format!("{rel}:{}", code[..i].lines().count() + 1))
            })
            .collect();
        assert_eq!(
            helper_callers.len(),
            1,
            "the aggregate helper must have exactly ONE caller — the \
             `self_check_throughput` seam. A tail calling it directly skips the \
             re-exec'd-child deferral and reports the same export twice. Callers: \
             {helper_callers:?}"
        );

        let job_entry = concat!("run_export", "_job(");
        let apply_entry = concat!("run_export_job", "_with_chunk_source(");
        let aggregate_build = concat!("aggregate::", "build(");
        let mut candidates: Vec<String> = Vec::new();
        for (rel, code) in &files {
            for (name, body) in top_level_fns(code) {
                let builds = body.matches(aggregate_build).count();
                let drives_an_export =
                    body.contains(job_entry) || body.contains(apply_entry) || builds > 0;
                if !drives_an_export {
                    continue;
                }
                candidates.push(format!("{rel}::{name}"));
                if let Some((_, _, why)) = exempt
                    .iter()
                    .find(|(f, n, _)| *f == rel.as_str() && *n == name)
                {
                    assert!(
                        why.len() > 40,
                        "{rel}::{name} is exempt from the run-over-run self-check \
                         with no real reason given"
                    );
                    continue;
                }
                let direct = body
                    .match_indices(seam)
                    .filter(|(i, _)| !body[..*i].ends_with("fn "))
                    .count();
                let routed = body
                    .match_indices("finish_run_tail(")
                    .filter(|(i, _)| !body[..*i].ends_with("fn "))
                    .count();
                let calls = if builds == 0 { direct + routed } else { direct };
                assert!(
                    calls >= builds.max(1),
                    "{rel}::{name} ends a run (it drives an export to completion \
                     and/or builds {builds} run aggregate(s)) but calls the \
                     throughput self-check {calls} time(s). 'EVERY run \
                     self-reports degradation' is the contract, and it was false \
                     on `apply`, on `apply --pool`, and then on `apply \
                     <plan.json>` for a release each. Route the tail through \
                     `self_check_throughput`, or add it to this test's exemption \
                     list WITH the reason it must not."
                );
            }
        }
        assert!(
            candidates.len() >= 5,
            "expected at least the four orchestrator tails plus the exempt \
             per-export job; parsed {candidates:?}"
        );
        for (file, name, _) in exempt {
            assert!(
                candidates.contains(&format!("{file}::{name}")),
                "the exemption for {file}::{name} is stale — nothing by that name \
                 drives an export any more. Delete it rather than carrying a \
                 reason for code that no longer exists."
            );
        }

        for (rel, code) in files.iter().filter(|(rel, _)| rel != "run.rs") {
            for (at, _) in code.match_indices("RunModes::") {
                let stmt = &code[at..code.len().min(at + 300)];
                assert!(
                    stmt.contains("_mode_label("),
                    "{rel} builds a `RunModes` without asking a `*_mode_label` \
                     decider for the label — the claim must be derived from what \
                     the run did, never spelled at the call site:\n{}",
                    stmt.lines().take(6).collect::<Vec<_>>().join("\n")
                );
            }
        }
    }
}

#[cfg(test)]
mod wave_grouping_tests {
    use crate::pipeline::run::{group_exports_by_wave, is_parallel_safe, next_eligible};
    use crate::pipeline::split::first_name_collision;

    #[test]
    fn a_synthesized_split_unit_colliding_with_an_existing_export_is_detected() {
        use crate::config::sample_export;
        let units = vec![sample_export("orders#0"), sample_export("orders#1")];
        let existing = vec![sample_export("users"), sample_export("orders#0")];
        assert_eq!(first_name_collision(&units, &existing), Some("orders#0"));
        let clean = vec![sample_export("users"), sample_export("events")];
        assert_eq!(first_name_collision(&units, &clean), None);
    }

    /// The pool's pick rule (#166), both directions.
    #[test]
    fn pool_next_eligible_serializes_heavies_and_backfills_safe() {
        assert_eq!(next_eligible(&[false, true], false), Some(0));
        assert_eq!(next_eligible(&[true, false], false), Some(0));
        assert_eq!(next_eligible(&[false, true, false], true), Some(1));
        assert_eq!(next_eligible(&[true, false], true), Some(0));
        assert_eq!(next_eligible(&[false, false], true), None);
        assert_eq!(next_eligible(&[], false), None);
    }

    #[test]
    fn groups_ascending_with_unscheduled_last() {
        let mut a = crate::config::sample_export("a");
        a.wave = Some(3);
        let mut b = crate::config::sample_export("b");
        b.wave = None;
        let mut c = crate::config::sample_export("c");
        c.wave = Some(1);
        let mut d = crate::config::sample_export("d");
        d.wave = Some(1);

        let exports = vec![a, b, c, d];
        let grouped = group_exports_by_wave(&exports);

        let waves: Vec<u32> = grouped.iter().map(|(w, _)| *w).collect();
        assert_eq!(waves, vec![1, 3, u32::MAX], "ascending, unscheduled last");
        let wave1: Vec<&str> = grouped[0].1.iter().map(|e| e.name.as_str()).collect();
        assert_eq!(wave1, vec!["c", "d"], "same-wave keeps input order");
        assert_eq!(grouped[2].1.len(), 1);
        assert_eq!(
            grouped[2].1[0].name, "b",
            "the no-wave export lands in the last group"
        );
    }

    #[test]
    fn parallel_safe_reads_the_plan_flag() {
        let unset = crate::config::sample_export("unset");
        assert!(!is_parallel_safe(&unset), "None is treated as not-safe");

        let mut safe = crate::config::sample_export("safe");
        safe.parallel_safe = Some(true);
        assert!(is_parallel_safe(&safe), "parallel_safe: true → concurrent");

        let mut not_safe = crate::config::sample_export("heavy");
        not_safe.parallel_safe = Some(false);
        assert!(!is_parallel_safe(&not_safe), "parallel_safe: false → alone");
    }
}

pub(crate) use crate::error::representative_failure_idx;

#[cfg(test)]
mod run_end_tests {
    use crate::pipeline::run::{Ended, RunModes, dir_of, finish_run_tail, ready_for_children};
    use crate::state::CommandState;

    /// Relative destinations resolve beside the config.
    #[test]
    fn the_directory_of_a_config_is_its_parent() {
        assert_eq!(
            dir_of("/etc/rivet/a.yaml"),
            std::path::Path::new("/etc/rivet")
        );
    }

    #[test]
    fn children_are_not_started_over_a_state_that_does_not_open() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join(".rivet_state.db"),
            "not a sqlite database ".repeat(60),
        )
        .unwrap();
        let path = dir.path().join("rivet.yaml");
        let mut command = CommandState::of(path.to_str().unwrap());
        let err = ready_for_children(&mut command).unwrap_err();
        assert!(format!("{err:#}").contains("before spawning children"));
    }

    #[test]
    fn no_state_stays_open_while_the_children_run() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rivet.yaml");
        let mut command = CommandState::of(path.to_str().unwrap());
        ready_for_children(&mut command).unwrap();
        assert!(dir.path().join(".rivet_state.db").exists());
        assert_eq!(command.open_stores(), 0);
    }

    #[test]
    fn a_failure_of_the_run_comes_back_from_its_tail() {
        let now = chrono::Utc::now();
        let ended = Ended {
            entries: Vec::new(),
            started_at: now,
            finished_at: now,
            modes: RunModes::uniform("sequential"),
        };
        let unopened = crate::error::coded(crate::error::codes::INTERNAL_RUN_INVARIANT, "no state");
        let err = finish_run_tail(
            Err(&unopened),
            "rivet.yaml",
            ended,
            None,
            (
                vec![crate::error::coded(
                    crate::error::codes::INTERNAL_RUN_INVARIANT,
                    "the export broke",
                )],
                "",
            ),
            (None, false),
        )
        .unwrap_err();
        assert!(format!("{err:#}").contains("the export broke"));
    }
}
