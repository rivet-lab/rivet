//! The `rivet load` ORCHESTRATOR — evicted wholesale from `cli/dispatch.rs` (arch-roast 2026-08-21, Strong, challenge-confirmed).

use crate::config::capability::EngineCapabilities as _;
use crate::config::load::BaseSupport;
use crate::error::Result;
use crate::load;
use crate::load::key_change::{refuse_changed_key, refuse_wider_key};
use crate::load::last_row;
use crate::load::ledger::{closing_status, ledger_load_id, ownership_of, target_of};
use crate::load::missing_tables::{
    is_whole_pass, refuse_changes_without_a_base, refuse_missing_table,
};
use crate::load::partition_budget::{budgeted_uris, partition_budget_ok, partition_label};
use crate::load::pin::{late_runs_stop, pin_plan_to_its_run};
use crate::load::renamed::{self, Renames};
use crate::load::result::{TableDone, Work};
use crate::load::staging::{
    StagedCleanup, bucket_writers, maybe_gc_orphans, writers_at_record, writers_before_fetch,
};
use crate::load::type_change::refuse_retyped_columns;
use crate::state::LoadStatus;
use crate::state::{LoadRecord, StateRef, StateStore, TargetTable};
use anyhow::{Context as _, OrCode as _};

pub struct LoadArgs {
    pub config: String,
    pub run_id: Option<String>,
    /// Rebuild a change log whose partition differs from the config (ADR-0034 D5).
    pub rebuild_changelog: bool,
    /// Worker threads to load the config's tables on.
    pub pool: Option<usize>,
    /// The tables `--export` / `--table` name; every table when both are absent.
    pub selection: load::plan::Selection,
    /// Where the human lines and the `--json` / `--summary-output` document go.
    pub report: load::result::Report,
    /// The target choice the bin assembles (ADR-0044 Rule 7).
    pub targets: std::sync::Arc<dyn load::target::Targets>,
    /// The engine choice the bin assembles (ADR-0044 Rule 7).
    pub engines: fn(
        crate::config::SourceType,
    ) -> &'static dyn crate::source::engine_interface::EngineInterface,
}

/// What every table of one `rivet load` is loaded with.
struct TableLoads<'a> {
    args: &'a LoadArgs,
    run_id: &'a str,
    cfg: &'a crate::config::Config,
    engine: Option<crate::config::SourceType>,
}

impl TableLoads<'_> {
    /// Load one table in its mode, saying what came of it.
    fn load(
        &self,
        plan: &load::plan::LoadPlan,
        state: Option<&StateStore>,
        ledger_errored: bool,
        journal: &load::result::JobJournal,
    ) -> Result<TableDone> {
        let args = self.args;
        let load_id = ledger_load_id(self.run_id, "load", &plan.table);
        let drift = plan.load.allow_source_drift;
        let say = |line: String| args.report.say(&line);
        let mut pinned = pin_plan_to_its_run(plan, state, self.cfg, "load")?;
        let engine = (args.engines)(self.cfg.source.source_type);
        pinned.declares_types = engine.types().declares_types();
        let plan = &pinned;
        let run = TableRun {
            plan,
            run_id: self.run_id,
            allow_source_drift: drift,
            rebuild_changelog: args.rebuild_changelog,
            state,
            load_id: &load_id,
            journal,
        };
        match plan.mode {
            load::plan::LoadMode::Cdc => {
                let pk = require_pk(plan, "cdc")?;
                refuse_unloadable_checkpoint_keys(args.engines, self.cfg, plan, &args.config)?;
                let engine = cdc_engine(self.engine, plan)?;
                match load_one_cdc(run, pk, engine, ledger_errored)? {
                    Some(report) => {
                        say(format!(
                            "CDC LOAD OK [{}]: {}",
                            plan.table,
                            cdc_ok_line(&report)
                        ));
                        Ok(TableDone::Work(cdc_work(&report)))
                    }
                    None => {
                        say(skip_line("CDC LOAD", &plan.table, journal));
                        Ok(TableDone::Skipped(load::result::UP_TO_DATE))
                    }
                }
            }
            load::plan::LoadMode::Incremental => {
                let pk = require_pk(plan, "incremental")?;
                match load_one_incremental(run, pk, &args.config)? {
                    Some(report) => {
                        say(format!(
                            "INCREMENTAL LOAD OK [{}]: {}",
                            plan.table,
                            report.summary()
                        ));
                        Ok(TableDone::Work(Work::loaded(report.rows(), report.wrote())))
                    }
                    None => {
                        say(skip_line("INCREMENTAL LOAD", &plan.table, journal));
                        Ok(TableDone::Skipped(load::result::UP_TO_DATE))
                    }
                }
            }
            load::plan::LoadMode::Full => {
                match load_one(plan, self.run_id, drift, state, &load_id, journal)? {
                    Some(report) => {
                        say(format!(
                            "LOAD OK [{}]: {} row(s) in `{}`{}",
                            plan.table,
                            report.rows_loaded,
                            report.target_table,
                            cleaned_suffix(report.source_cleaned)
                        ));
                        Ok(TableDone::Work(Work::loaded(
                            report.rows_loaded,
                            &report.target_table,
                        )))
                    }
                    None => {
                        say(skip_line("LOAD", &plan.table, journal));
                        Ok(TableDone::Skipped(load::result::UP_TO_DATE))
                    }
                }
            }
        }
    }
}

/// `rivet load`: config-driven warehouse load.
pub fn run_loads(args: LoadArgs) -> Result<()> {
    let plans = load::plan::plan_loads(&args.config, &args.selection, &args.targets)?;
    let run_id = resolve_run_id(args.run_id.clone());
    let state = open_state(
        &args.config,
        "loading without a ledger (no incremental skip / audit log)",
    );
    let ledger_errored = state.is_none();
    let tables: Vec<&str> = plans.iter().map(|p| p.table.as_str()).collect();
    eprintln!(
        "{}: resolved {} table(s) → {} [run_id={}]: {}",
        args.config,
        plans.len(),
        plans.first().map(|p| p.load.target.name()).unwrap_or("?"),
        run_id,
        tables.join(", ")
    );

    let engine = if needs_source_engine(&plans) {
        Some(load::plan::source_engine(&args.config)?)
    } else {
        None
    };
    let cfg = crate::config::Config::load(&args.config).context("parsing rivet config")?;
    let one = TableLoads {
        args: &args,
        run_id: &run_id,
        cfg: &cfg,
        engine,
    };
    let (state_ref, parent_had_state) = hand_off_state(state, args.pool, plans.len());
    let journals = journals_of(&plans);
    let outcomes = load::pool::run_workers(
        &plans,
        load::pool::effective_pool(args.pool, plans.len()),
        || reconnect(state_ref.as_ref(), "load").map(|s| (s, ledger_errored)),
        |worker, idx, plan| {
            let (state, ledger_errored) = (&worker.0, worker.1);
            let journal = journal_at(&journals, idx)?;
            if load::pool::reconnect_failure_is_fatal(parent_had_state, state.is_some()) {
                crate::rivet_bail!(
                    crate::error::codes::LOAD_LEDGER_UNREADABLE,
                    "`{}`: this worker could not reopen the state ledger the run started \
                     with — refusing the table rather than loading it without a lease and \
                     without recording it. Lower `--pool`, or fix the state backend.",
                    plan.table
                );
            }
            let outcome = one.load(plan, state.as_ref(), ledger_errored, journal);
            if let Err(e) = &outcome {
                eprintln!(
                    "  LOAD FAILED [{}]: {}",
                    plan.table,
                    crate::redact::redact_secrets(&format!("{e:#}"))
                );
            }
            let done = outcome.map_err(|e| e.context(format!("load '{}'", plan.table)))?;
            if plan.load.gc_orphans {
                match load::open_store(&plan.destination) {
                    Ok(store) => maybe_gc_orphans(&store, plan, state.as_ref()),
                    Err(e) => eprintln!(
                        "  gc-orphans [{}]: skipped (store unavailable): {e:#}",
                        plan.table
                    ),
                }
            }
            Ok(done)
        },
        |plan| no_outcome_error("load", &plan.table),
    );
    let result = command_result(&run_id, &plans, &outcomes, &journals, "loaded");
    let tables = match aggregate_load_failures(failures_of(outcomes)) {
        Some(e) => Err(e),
        None => Ok(()),
    };
    load::result::exit_of(tables, args.report.finish(&result))
}

/// The document of one load or compact: each plan's entry, in config order.
pub(crate) fn command_result(
    run_id: &str,
    plans: &[load::plan::LoadPlan],
    outcomes: &[Result<TableDone>],
    journals: &[load::result::JobJournal],
    done: &'static str,
) -> load::result::CommandResult {
    load::result::CommandResult {
        run_id: run_id.to_string(),
        per_table: plans
            .iter()
            .zip(outcomes)
            .zip(journals)
            .map(|((plan, outcome), journal)| {
                load::result::table_result(
                    &plan.export_name,
                    &plan.table,
                    &address_of(plan, run_id, done),
                    done,
                    outcome,
                    journal,
                )
            })
            .collect(),
    }
}

/// What `plan`'s table is worked on through, named by its loader's own `fqtn` (building a loader does no I/O).
pub fn address_of(plan: &load::plan::LoadPlan, run_id: &str, done: &str) -> load::result::Address {
    let loader = plan.targets.build_loader(plan, run_id, &Default::default());
    let changes = loader.fqtn(&format!("{}__changes", plan.table));
    let keeps_log = plan.mode != load::plan::LoadMode::Full;
    match done {
        "loaded" => load::result::Address {
            target: if keeps_log {
                changes
            } else {
                loader.fqtn(&plan.table)
            },
            buffer: None,
        },
        _ => load::result::Address {
            target: loader.fqtn(&plan.table),
            buffer: (keeps_log && plan.layout.compacts()).then_some(changes),
        },
    }
}

/// One journal per plan, naming jobs where the plan's warehouse does.
pub fn journals_of(plans: &[load::plan::LoadPlan]) -> Vec<load::result::JobJournal> {
    plans
        .iter()
        .map(|p| load::result::JobJournal::new(p.warehouse().names_jobs()))
        .collect()
}

/// The journal of the plan `idx`, from the list [`journals_of`] built over the same plans.
pub(crate) fn journal_at(
    journals: &[load::result::JobJournal],
    idx: usize,
) -> Result<&load::result::JobJournal> {
    journals.get(idx).ok_or_else(|| {
        crate::error::coded(
            crate::error::codes::INTERNAL_LOAD_INVARIANT,
            format!(
                "load: plan {idx} has no job journal ({} were made)",
                journals.len()
            ),
        )
    })
}

/// The typo warning for a prefix with no manifests.
pub fn empty_prefix_note(
    table: &str,
    prefix: &str,
    empty: bool,
    loaded: &std::collections::HashSet<String>,
) -> Option<String> {
    (empty && loaded.is_empty()).then(|| {
        format!(
            "  load [{table}]: found NO manifests under {prefix} — nothing was ever staged \
             here. If an export should have landed, check the prefix for typos \
             (a wrong prefix reads as permanently 'up to date')."
        )
    })
}

/// Whether a load whose runs resolve to no files is a no-op.
pub fn nothing_to_load(whole_table_pass: bool, no_files: bool) -> bool {
    no_files && !whole_table_pass
}

/// Whether `runs` hold a pass over the whole table: any full load, or a baseline leg of a base-and-buffer stream.
pub fn holds_whole_table_pass(
    plan: &load::plan::LoadPlan,
    runs: &[(String, crate::manifest::RunManifest)],
) -> bool {
    match plan.mode {
        load::plan::LoadMode::Full => true,
        load::plan::LoadMode::Cdc => {
            seeded!(
                "empty-baseline-builds-no-base",
                false,
                plan.layout.compacts()
            ) && runs.iter().any(|(_, m)| is_baseline_leg(m))
        }
        load::plan::LoadMode::Incremental => false,
    }
}

/// Whether the base of a base-and-buffer stream is missing.
fn base_was_never_built(
    plan: &load::plan::LoadPlan,
    state: Option<&StateStore>,
    loader: &dyn load::TargetLoader,
) -> Result<bool> {
    let Some(state) = state else {
        return Ok(false);
    };
    if !(plan.mode == load::plan::LoadMode::Cdc && plan.layout.compacts()) {
        return Ok(false);
    }
    let target = target_of(loader, Some(state), &plan.table);
    Ok(state.loads().loaded_baseline_legs(&target)? == (1, 0)
        && !state.loads().has_merged_rows(&target)?
        && loader.object_kind(&plan.table)? == load::ObjectKind::Absent
        && !buffered_rows_are_gone(plan, state, loader)?)
}

/// Whether a stream's earlier runs delivered rows into a buffer the warehouse no longer has.
fn buffered_rows_are_gone(
    plan: &load::plan::LoadPlan,
    state: &StateStore,
    loader: &dyn load::TargetLoader,
) -> Result<bool> {
    let delivered = state
        .loads()
        .delivered_runs(&plan.table, &plan.gcs_prefix)?;
    Ok(delivered.iter().any(|r| r.carried_rows)
        && loader.object_kind(&format!("{}__changes", plan.table))? == load::ObjectKind::Absent)
}

/// The columns of a base-and-buffer base: the plan's, and the delete flag when the base carries it.
fn base_specs(
    plan: &load::plan::LoadPlan,
    loader: &dyn load::TargetLoader,
) -> Vec<crate::types::target::TargetColumnSpec> {
    let mut specs = plan.specs.clone();
    if load::plan::base_carries_delete_flag(true, plan.deleted_flag) {
        specs.push(load::cdc::flag_spec(loader.warehouse()));
    }
    specs
}

/// Create the empty base an earlier load of an empty baseline left out, so the buffered changes have a table to merge into.
pub fn build_missing_base(
    plan: &load::plan::LoadPlan,
    state: Option<&StateStore>,
    loader: &dyn load::TargetLoader,
) -> Result<()> {
    if !load::before_write(base_was_never_built(plan, state, loader))? {
        return Ok(());
    }
    eprintln!("{}", rebuild_note(&loader.fqtn(&plan.table)));
    load::run_load(
        loader,
        &plan.table,
        &base_specs(plan, loader),
        &[],
        Some(0),
        load::Ownership::Own,
    )?;
    Ok(())
}

/// What a load says when it builds the base an earlier load of an empty baseline left out.
pub fn rebuild_note(target_fqtn: &str) -> String {
    format!(
        "  note: `{target_fqtn}` does not exist although its baseline was loaded: the baseline \
         held no rows, and rivet 0.31 and older created no table for one. Creating it empty \
         now; the changes buffered since are merged into it by `rivet compact`"
    )
}

/// The refusal when another `rivet load` or `rivet compact` holds the table's lease.
fn lease_busy_message(target_fqtn: &str) -> String {
    format!(
        "another `rivet load` or `rivet compact` is writing `{target_fqtn}` right now (the \
         lease is held; it is released when that process ends, crash included). Wait for it, \
         then retry."
    )
}

/// The append input of one table's load: its plan, parts, key and expected delta.
fn append_of<'a>(
    loader: &'a dyn load::TargetLoader,
    plan: &'a load::plan::LoadPlan,
    uris: &'a [String],
    pk: &'a [String],
    expected_delta: u64,
    inputs: &'a LoadInputs,
) -> load::Append<'a> {
    load::Append {
        loader,
        table: &plan.table,
        specs: &plan.specs,
        uris,
        pk,
        expected_delta: Some(expected_delta),
        ownership: inputs.ownership.clone(),
        outranks_held: false,
        renames: &inputs.renames,
    }
}

/// [`append_of`] for a load whose parts, delta and ownership are `inputs`.
fn append_of_inputs<'a>(
    loader: &'a dyn load::TargetLoader,
    plan: &'a load::plan::LoadPlan,
    inputs: &'a LoadInputs,
    pk: &'a [String],
) -> load::Append<'a> {
    load::Append {
        specs: &inputs.specs,
        ..append_of(
            loader,
            plan,
            &inputs.uris,
            pk,
            inputs.integrity.file_rows,
            inputs,
        )
    }
}

/// The plan's columns with the values `runs` say their earlier rows hold, or the refusal of a warehouse that cannot show them.
pub fn filled_specs(
    plan: &load::plan::LoadPlan,
    runs: &[(String, crate::manifest::RunManifest)],
    renames: &Renames,
) -> Result<Vec<crate::types::target::TargetColumnSpec>> {
    let mut specs = plan.specs.clone();
    let mut unshown = std::collections::BTreeSet::new();
    let shows = plan.warehouse().fills_an_added_column();
    for (key, fill) in runs
        .iter()
        .flat_map(|(key, m)| m.filled_columns.iter().flatten().map(move |f| (key, f)))
    {
        let column = renames.name_now(key, &fill.column);
        match specs.iter_mut().find(|s| s.column_name == column) {
            Some(spec) if shows => spec.fill = Some(fill.value.clone()),
            Some(_) => {
                unshown.insert(column);
            }
            None => {}
        }
    }
    if unshown.is_empty() {
        return Ok(specs);
    }
    Err(load::refused(
        crate::error::codes::SOURCE_CDC_COLUMN_NOT_LOGGED,
        format!(
            "`{}`: column(s) {} were added to the source with a value in every earlier row, and a \
             {} load cannot show it in the rows it already loaded, so they would stay NULL; \
             nothing was written. Re-baseline the stream: {}",
            plan.table,
            unshown.into_iter().collect::<Vec<_>>().join(", "),
            plan.load.target.name(),
            crate::source::cdc::checkpoint_identity::RECOVER
        ),
    ))
}

/// Does this invocation have to resolve the source's `__pos` parse ENGINE?
pub fn needs_source_engine(plans: &[load::plan::LoadPlan]) -> bool {
    plans.iter().any(|p| p.mode == load::plan::LoadMode::Cdc)
}

/// Why a load from `mine` into a table last loaded from `other` is refused.
pub fn source_conflict_refusal(target_fqtn: &str, other: &str, mine: &str) -> String {
    format!(
        "target table `{target_fqtn}` was last loaded from `{other}` and this load carries \
         `{mine}` — loading would REPLACE the other source's rows, and both commands would \
         report success. Give this source its own target table."
    )
}

/// Why a CDC snapshot over an earlier full-load table is refused, with the ways out this warehouse takes.
pub fn snapshot_over_full_table_refusal(
    fqtn: &str,
    warehouse: &dyn crate::load::target::Warehouse,
) -> String {
    let keep = if warehouse.keeps_a_full_table_as_baseline() {
        ", or run the stream without `initial: snapshot` to keep the table's rows as the baseline"
    } else {
        ""
    };
    format!(
        "`{fqtn}` is a table from an earlier full load, and this CDC load carries an initial \
         snapshot of the same table — the snapshot is a new baseline, so keep one: drop the \
         table (the snapshot replaces it){keep}"
    )
}

/// Fold every per-plan failure into ONE error, or `None` when nothing failed.
pub fn aggregate_load_failures(mut failures: Vec<anyhow::Error>) -> Option<anyhow::Error> {
    if failures.is_empty() {
        return None;
    }
    let primary_idx = crate::error::representative_failure_idx(&failures)?;
    let primary = failures.remove(primary_idx);
    if failures.is_empty() {
        return Some(primary);
    }
    let others = failures
        .iter()
        .map(|e| format!("{e:#}"))
        .collect::<Vec<_>>()
        .join("; ");
    Some(primary.context(format!(
        "{} load(s) failed; representative error follows (also: {others})",
        failures.len() + 1
    )))
}

/// The parent's state store, or `None` — warned, naming the `fallback` — when it cannot be opened.
pub fn open_state(config: &str, fallback: &str) -> Option<StateStore> {
    match StateStore::open(config) {
        Ok(s) => Some(s),
        Err(e) => {
            eprintln!("  warning: state store unavailable ({e:#}); {fallback}");
            None
        }
    }
}

/// Close the parent store and warn on the pool's connection ceiling.
pub fn hand_off_state(
    state: Option<StateStore>,
    pool: Option<usize>,
    tables: usize,
) -> (Option<StateRef>, bool) {
    let state_ref = state.as_ref().map(|s| s.state_ref().clone());
    let parent_had_state = state.is_some();
    drop(state);
    let ledger = match &state_ref {
        Some(StateRef::Sqlite(_)) => load::pool::LedgerKind::Sqlite,
        Some(StateRef::Postgres(_)) => load::pool::LedgerKind::Postgres,
        None => load::pool::LedgerKind::Absent,
    };
    if let Some(w) = load::pool::pool_ceiling_warning(pool, tables, ledger) {
        eprintln!("  warning: {w}");
    }
    (state_ref, parent_had_state)
}

/// A worker's reconnect to the parent's backend: `Some(None)` when stateless, `None` (warned) when it failed.
pub fn reconnect(state_ref: Option<&StateRef>, verb: &str) -> Option<Option<StateStore>> {
    match state_ref {
        None => Some(None),
        Some(r) => match StateStore::open_at_ref(r) {
            Ok(s) => Some(Some(s)),
            Err(e) => {
                eprintln!(
                    "  warning: state store unavailable to this worker ({e:#}); it takes \
                     no table — the other workers {verb} the queue"
                );
                None
            }
        },
    }
}

/// The failure reported for a table that ended with no outcome of its own.
pub fn no_outcome_error(op: &str, table: &str) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::INTERNAL_LOAD_INVARIANT,
        format!(
            "{op} '{table}' did not complete — it PANICKED (a bug, please report it), or \
         no worker was left to take it (each one panicked or could not reopen the \
         state ledger — see the warnings above). Reported as this table's failure \
         so every other table still aggregates"
        ),
    )
}

/// The failed outcomes, in the order the pool returned them.
pub fn failures_of<T>(outcomes: Vec<Result<T>>) -> Vec<anyhow::Error> {
    outcomes.into_iter().filter_map(Result::err).collect()
}

/// The leases one table's load or compaction holds: none when stateless, and a second one while the ledger does not say on which server its earlier loads landed.
pub struct TableLease<'a>(Vec<crate::state::LoadLease<'a>>);

impl TableLease<'_> {
    /// Whether every lease is still this process's; a stateless load holds none to lose.
    pub fn is_held(&self) -> bool {
        self.0.iter().all(crate::state::LoadLease::is_held)
    }
}

/// The table's lease, under the name the ledger spells and the one the warehouse has `filed` it under, with the loads of it a dead process left open closed; refuses when another load or compact holds it.
pub fn take_table_lease<'a>(
    state: Option<&'a StateStore>,
    target: &TargetTable,
    filed: &str,
) -> Result<TableLease<'a>> {
    let Some(state) = state else {
        return Ok(TableLease(Vec::new()));
    };
    let mut lease = take_leases_of(state, &target.table, &[&target.server])?;
    if filed != target.table && seeded!("snowflake-ledger-tells-case-apart", false, true) {
        let key = TargetTable::new(target.server.as_str(), filed).lease_key();
        lease.0.push(take_lease(state, &key, &target.table)?);
    }
    crate::error::best_effort(
        "closing the loads of this table that a stopped process left open",
        state.loads().close_dead(target),
    );
    Ok(lease)
}

/// The lease of the table `fqtn` on each of `servers`, and the one of its loads that name no server while there are any.
pub(crate) fn take_leases_of<'a>(
    state: &'a StateStore,
    fqtn: &str,
    servers: &[&str],
) -> Result<TableLease<'a>> {
    let mut held = Vec::new();
    for server in servers {
        let key = TargetTable::new(*server, fqtn).lease_key();
        held.push(take_lease(state, &key, fqtn)?);
    }
    if !servers.contains(&"")
        && seeded!(
            "unnamed-loads-taken-by-two-servers",
            false,
            state.loads().has_unnamed_server(fqtn)?
        )
    {
        held.push(take_lease(state, fqtn, fqtn)?);
    }
    Ok(TableLease(held))
}

/// The lease `key` of the table `fqtn`, or the refusal that another process holds it.
fn take_lease<'a>(
    state: &'a StateStore,
    key: &str,
    fqtn: &str,
) -> Result<crate::state::LoadLease<'a>> {
    let what = || format!("the table lease of `{fqtn}`");
    match state.leases().take_lease_waiting(key, &what)? {
        Some(lease) => Ok(lease),
        None => crate::rivet_bail!(
            crate::error::codes::LOAD_TABLE_BUSY,
            "{}",
            lease_busy_message(fqtn)
        ),
    }
}

/// What a load or compact says when its table lease stopped being its own.
fn lease_lost_message(target_fqtn: &str, written: bool) -> String {
    let lost = format!(
        "the lease on `{target_fqtn}` is no longer this process's: it was not renewed within \
         its TTL (the process stalled, the state database was out of reach, or the lease \
         keeper stopped), so another `rivet load` or `rivet compact` may be writing the table"
    );
    match written {
        false => format!(
            "{lost}. This run wrote nothing to the warehouse and recorded nothing as loaded; \
             wait for the other process, then run again."
        ),
        true => format!(
            "{lost} at the same time as this run did. This run's warehouse write is done and \
             is recorded as failed, not as a success: check `{target_fqtn}`, then run again."
        ),
    }
}

/// Stop once the table's lease is not `held`.
pub(crate) fn lease_still_held(held: bool, target_fqtn: &str, written: bool) -> Result<()> {
    if held {
        return Ok(());
    }
    let coded = |code| {
        let message = lease_lost_message(target_fqtn, written);
        Err(anyhow::Error::new(crate::error::CodedError::new(
            code, message,
        )))
    };
    match written {
        false => load::before_write(coded(crate::error::codes::STATE_LEASE_LOST)),
        true => coded(crate::error::codes::LOAD_LEASE_LOST_DURING_WRITE),
    }
}

/// Refuse a keyed CDC table whose checkpoint records keys its engine cannot dedup as one, before any append.
pub fn refuse_unloadable_checkpoint_keys(
    engines: fn(
        crate::config::SourceType,
    ) -> &'static dyn crate::source::engine_interface::EngineInterface,
    cfg: &crate::config::Config,
    plan: &load::plan::LoadPlan,
    config_path: &str,
) -> Result<()> {
    let Some(export) = cfg.exports.iter().find(|e| e.name == plan.export_name) else {
        return Ok(());
    };
    let Some(collection) = plan.unit.as_deref().or(export.table.as_deref()) else {
        return Ok(());
    };
    let dir = std::path::Path::new(config_path)
        .parent()
        .unwrap_or_else(|| std::path::Path::new("."));
    let checkpoint = export.cdc.as_ref().and_then(|c| c.checkpoint.as_deref());
    engines(cfg.source.source_type).refuse_unloadable_checkpoint_keys(checkpoint, dir, collection)
}

/// The resolved dedup key for an append mode (`cdc` / `incremental`).
pub fn require_pk<'a>(plan: &'a load::plan::LoadPlan, mode: &str) -> Result<&'a [String]> {
    if plan.pk.is_empty() {
        let what = match plan.continued_key {
            true => {
                "loads by append (each run carries only the keys past the last one)".to_string()
            }
            false => format!("is mode: {mode}"),
        };
        let why = match plan.load.pk {
            load::plan::KeyColumns::None => {
                "its `load:` block sets `pk: none`, so name the key there instead (e.g. `pk: [id]`)"
            }
            load::plan::KeyColumns::Auto | load::plan::KeyColumns::Columns(_) => {
                "`rivet run` recorded none (a `query:` export, or a table without one), so \
                 declare it in the export's `load:` block (e.g. `pk: [id]`)"
            }
        };
        crate::rivet_bail!(
            crate::error::codes::LOAD_PRIMARY_KEY_MISSING,
            "export `{}` {what} but has no primary key for the current-state dedup view — {why}",
            plan.export_name
        );
    }
    Ok(&plan.pk)
}

/// What a load will consume: the reconciled integrity, the parquet URIs to load, and the extraction run_ids covered.
pub struct LoadInputs {
    /// The plan's columns, each with the value the runs say its earlier rows hold.
    pub specs: Vec<crate::types::target::TargetColumnSpec>,
    pub integrity: load::reconcile::LoadIntegrity,
    pub uris: Vec<String>,
    pub source_run_ids: Vec<String>,
    /// `engine:schema.table` of the manifests this load consumes.
    pub source_ident: String,
    /// Which runs were still WRITING at the moment the manifests were FETCHED.
    pub active_at_fetch: Option<std::collections::HashSet<String>>,
    /// Which runs the BUCKET says are still writing — non-superseded `running` markers.
    pub marker_active: std::collections::HashSet<String>,
    /// The selected run manifests, keyed by their bucket path.
    pub runs: Vec<(String, crate::manifest::RunManifest)>,
    /// The Success runs under the prefix whose files `cleanup_source` may remove.
    pub cleanable: Vec<(String, crate::manifest::RunManifest)>,
    /// Whether the target table, if it exists, is one rivet loaded (per the ledger).
    pub ownership: load::Ownership,
    /// The renames the runs state.
    pub renames: Renames,
}

/// The prior source identity that CONFLICTS with the one this load carries, or `None` when the warehouse table may accept these rows.
pub fn conflicting_source_ident<'a>(mine: &str, prior: &'a [String]) -> Option<&'a String> {
    if mine.is_empty() {
        return None;
    }
    prior
        .iter()
        .find(|p| p.as_str() != mine && identity_engine(p) != identity_engine(mine))
        .or_else(|| {
            prior.iter().find(|p| {
                p.as_str() != mine
                    && p.contains(':')
                    && mine.contains(':')
                    && identity_engine(p) == identity_engine(mine)
            })
        })
}

/// The engine half of an `engine[:schema.table]` identity.
fn identity_engine(ident: &str) -> &str {
    ident.split(':').next().unwrap_or(ident)
}

/// What an empty selection means when the prefix holds manifests and not one is Success.
pub fn no_success_note(
    table: &str,
    prefix: &str,
    manifests_seen: usize,
    success_runs: usize,
    loaded_runs: usize,
) -> Option<String> {
    let so_far = match loaded_runs {
        0 => "nothing has been loaded",
        _ => {
            "this load adds nothing to what earlier loads left in the table, which may lack newer rows"
        }
    };
    (manifests_seen > 0 && success_runs == 0).then(|| {
        format!(
            "  load [{table}]: {manifests_seen} manifest(s) under {prefix} and NOT ONE is Success — \
             every run there was stopped, aborted, failed `--reconcile` or is still writing, so {so_far}. \
             Run `rivet run` for the export, then load; if it stops again, its message names the \
             way on. A crashed run's parts are deliberately left unread; the retry returns \
             them under a new run id."
        )
    })
}

/// The part URIs of `runs`, re-read right before the write that loads them.
pub(crate) fn uris_to_write(
    store: &crate::destination::gcs::GcsStore,
    plan: &load::plan::LoadPlan,
    runs: &[(String, crate::manifest::RunManifest)],
) -> Result<Vec<String>> {
    let uris = load::reconcile::select_load_uris(store, &plan.gcs_prefix, runs, plan.mode);
    load::before_write(uris)
}

/// The selected runs a newer whole-table run replaces: recorded as loaded, their files never read.
fn superseded_runs(
    plan: &load::plan::LoadPlan,
    new: &[(String, crate::manifest::RunManifest)],
) -> Result<Vec<String>> {
    match plan.mode {
        load::plan::LoadMode::Full => Ok(Vec::new()),
        load::plan::LoadMode::Incremental => Ok(split_runs(new, plan.layout).superseded),
        load::plan::LoadMode::Cdc
            if plan.layout.compacts()
                || plan.load.target.base_support() == BaseSupport::TheFiles =>
        {
            let baseline = new
                .iter()
                .filter(|(_, m)| is_baseline_leg(m))
                .cloned()
                .collect();
            load::reconcile::latest_baseline_generation(baseline).map(|(_, ids)| ids)
        }
        load::plan::LoadMode::Cdc => Ok(Vec::new()),
    }
}

/// Refuse a load of `new` over a target that another source's runs last loaded.
fn refuse_another_source(
    state: Option<&StateStore>,
    target: &TargetTable,
    new: &[(String, crate::manifest::RunManifest)],
) -> Result<()> {
    if let Some(s) = state
        && let Some((_, m)) = new.first()
    {
        let mine = crate::manifest::identity_source(m);
        let prior = s.loads().loaded_source_idents(target).map_err(|e| {
            e.context(format!(
                "load: the ledger could not say which source last loaded `{}`, so this \
                 load cannot rule out replacing another source's rows — nothing was written; fix \
                 the state backend and re-run",
                target.table
            ))
        })?;
        if let Some(other) = conflicting_source_ident(&mine, &prior) {
            crate::rivet_bail!(
                crate::error::codes::LOAD_SOURCES_SHARED,
                "{}",
                source_conflict_refusal(&target.table, other, &mine)
            );
        }
    }
    Ok(())
}

/// The extraction runs `target` already holds, by the ledger.
pub(crate) fn already_loaded(
    state: Option<&StateStore>,
    plan: &load::plan::LoadPlan,
    target: &TargetTable,
) -> Result<std::collections::HashSet<String>> {
    Ok(match state {
        Some(s) => match s.loads().loaded_source_run_ids(target) {
            Ok(set) => set,
            Err(e) if load::reconcile::ledger_read_failure_is_fatal(plan.mode) => {
                return Err(crate::error::coded_over(
                    crate::error::codes::LOAD_LEDGER_UNREADABLE,
                    format!(
                        "`{}`: cannot read which extraction runs are already loaded ({e:#}) — \
                     refusing an append load rather than re-consuming every run the target \
                     may already hold. Fix the state backend and re-run; a `full` load is \
                     unaffected because it overwrites.",
                        plan.table
                    ),
                    &e,
                ));
            }
            Err(e) => {
                log::warn!(
                    target: "rivet::load::orchestrate", "load: cannot read the already-loaded set for {} ({e:#}) — \
                     harmless here because this mode OVERWRITES the latest run and never \
                     consults the set",
                    target.table
                );
                std::collections::HashSet::new()
            }
        },
        None => std::collections::HashSet::new(),
    })
}

/// The manifests under a load's prefix, and the runs that may still write there.
pub(crate) struct Staged {
    pub(crate) keyed: Vec<(String, crate::manifest::RunManifest)>,
    active_at_fetch: Option<std::collections::HashSet<String>>,
    marker_active: std::collections::HashSet<String>,
}

/// List the export's own manifests, asking who writes under the prefix before and after the listing.
pub(crate) fn staged_runs(
    store: &crate::destination::gcs::GcsStore,
    plan: &load::plan::LoadPlan,
    state: Option<&StateStore>,
) -> Result<Staged> {
    let active_at_fetch = writers_before_fetch(state, &plan.gcs_prefix);
    let (keyed, foreign) = load::reconcile::own_manifests(
        load::reconcile::fetch_manifests_keyed(store, &plan.gcs_prefix)?,
        &plan.gcs_prefix,
        &plan.export_name,
        plan.mode,
    )?;
    if let Some(note) = foreign {
        eprintln!("{note}");
    }
    let marker_active = bucket_writers(state, &keyed);
    let active_at_fetch = active_at_fetch.map(|mut s| {
        s.extend(marker_active.iter().cloned());
        s
    });
    load::reconcile::ensure_single_export(&keyed)?;
    Ok(Staged {
        keyed,
        active_at_fetch,
        marker_active,
    })
}

/// Print what the operator should know of the columns: the renames, and the drift between the plan and the files.
fn print_column_notes(
    plan: &load::plan::LoadPlan,
    renames: &Renames,
    manifests: &[crate::manifest::RunManifest],
) {
    for warning in &plan.rename_warnings {
        eprintln!("{warning}");
    }
    let known: Vec<String> = plan
        .file_column_names()
        .into_iter()
        .chain(renames.former_names())
        .collect();
    for note in spec_manifest_column_drift(&known, manifests) {
        eprintln!("{note}");
    }
}

/// Reconcile the manifests under a load's prefix into its [`LoadInputs`], mode-aware and ledger-filtered.
pub fn prepare_load(
    store: &crate::destination::gcs::GcsStore,
    plan: &load::plan::LoadPlan,
    state: Option<&StateStore>,
    target: &TargetTable,
    allow_source_drift: bool,
    journal: &load::result::JobJournal,
) -> Result<Option<LoadInputs>> {
    let Staged {
        keyed,
        active_at_fetch,
        marker_active,
    } = staged_runs(store, plan, state)?;
    let loaded = already_loaded(state, plan, target)?;
    if let Some(note) = empty_prefix_note(&plan.table, &plan.gcs_prefix, keyed.is_empty(), &loaded)
    {
        eprintln!("{note}");
    }
    let manifests_seen = keyed.len();
    let success_runs = keyed
        .iter()
        .filter(|(_, m)| m.status == crate::manifest::ManifestStatus::Success)
        .count();
    let listed = keyed.clone();
    let new = load::reconcile::select_runs(keyed, &loaded, plan.mode)?;
    if new.is_empty() {
        if let Some(note) = no_success_note(
            &plan.table,
            &plan.gcs_prefix,
            manifests_seen,
            success_runs,
            loaded.len(),
        ) {
            eprintln!("{note}");
            journal.no_success_staged();
        }
        return Ok(seeded!(
            "empty-staging-empties-the-table",
            (plan.mode == load::plan::LoadMode::Full).then(|| LoadInputs {
                specs: plan.specs.clone(),
                integrity: load::reconcile::LoadIntegrity {
                    source_rows: Some(0),
                    file_rows: 0,
                    manifests: 0,
                },
                uris: Vec::new(),
                source_run_ids: Vec::new(),
                source_ident: String::new(),
                active_at_fetch,
                marker_active,
                runs: new,
                cleanable: Vec::new(),
                ownership: ownership_of(state, target, "load"),
                renames: Renames::default(),
            }),
            None
        ));
    }
    late_runs_stop(&plan.table, &new, plan.pinned_run.as_ref())?;
    let renames = Renames::of(plan, &new)?;
    let specs = filled_specs(plan, &new, &renames)?;
    refuse_another_source(state, target, &new)?;
    let manifests: Vec<_> = new.iter().map(|(_, m)| m.clone()).collect();
    print_column_notes(plan, &renames, &manifests);
    let integrity = load::reconcile::reconcile(&manifests, allow_source_drift)?;
    let superseded = superseded_runs(plan, &new)?;
    let uris = load::reconcile::select_load_uris_except(
        store,
        &plan.gcs_prefix,
        &new,
        plan.mode,
        &superseded,
    )?;
    let source_run_ids: Vec<String> = new.iter().map(|(_, m)| m.run_id.clone()).collect();
    if nothing_to_load(holds_whole_table_pass(plan, &new), uris.is_empty()) {
        eprintln!(
            "  {} → {}: {} run(s) produced no files — nothing to load",
            plan.table,
            plan.load.target.name(),
            source_run_ids.len()
        );
    }
    let source_ident = new
        .first()
        .map(|(_, m)| crate::manifest::identity_source(m))
        .unwrap_or_default();
    let ownership = ownership_of(state, target, "load");
    let cleanable = cleanable_runs(listed, &loaded, &source_run_ids, plan.mode);
    Ok(Some(LoadInputs {
        specs,
        integrity,
        uris,
        source_run_ids,
        source_ident,
        active_at_fetch,
        marker_active,
        runs: new,
        cleanable,
        ownership,
        renames,
    }))
}

/// The inputs every load shares; the full/incremental/CDC specifics are the three closures [`execute_load`] takes.
pub struct LoadJob<'a> {
    pub plan: &'a load::plan::LoadPlan,
    pub state: Option<&'a StateStore>,
    pub load_id: &'a str,
    pub allow_source_drift: bool,
    pub mode: load::plan::LoadMode,
    /// The warehouse adapter this load drives.
    pub loader: Box<dyn load::TargetLoader>,
    /// The object store this load reads its manifests and parts from.
    pub store: crate::destination::gcs::GcsStore,
    /// Where the load records the jobs it ran and the files and runs it consumed.
    pub journal: load::result::JobJournal,
    /// The order the current-state view of a change stream keeps the latest version by.
    pub view_order: Option<load::cdc::CompactOrder>,
}

/// The audit + skip-ledger writer for one load.
pub struct LoadCtx<'a> {
    pub state: Option<&'a StateStore>,
    pub load_id: &'a str,
    pub export_name: &'a str,
    pub target: TargetTable,
    pub warehouse: &'a str,
    pub mode: load::plan::LoadMode,
    /// The source prefix this load consumes — needed to ask the ledger which runs are still WRITING into it, so their (still-growing) manifests are not recorded as fully consumed.
    pub source_prefix: &'a str,
    /// Set once the manifests are known (after `prepare_load`), so the ledger row records WHERE the rows came from and not merely that they arrived.
    pub source_ident: String,
    /// [`LoadInputs::active_at_fetch`], copied beside `source_ident`.
    pub active_at_fetch: Option<std::collections::HashSet<String>>,
    /// [`LoadInputs::marker_active`] — the BUCKET's liveness answer, unioned into the record-time sample below.
    pub marker_active: std::collections::HashSet<String>,
    /// The newest row this load brings, and the run that brings it.
    pub last_row: Option<(String, last_row::LastRow)>,
}

/// The source runs this load may record as CONSUMED.
pub fn consumable_run_ids(
    source_run_ids: &[String],
    active: &std::collections::HashSet<String>,
) -> Vec<String> {
    source_run_ids
        .iter()
        .filter(|id| !active.contains(*id))
        .cloned()
        .collect()
}

/// The Success runs whose files `cleanup_source` may remove.
pub fn cleanable_runs(
    listed: Vec<(String, crate::manifest::RunManifest)>,
    loaded: &std::collections::HashSet<String>,
    loading: &[String],
    mode: load::plan::LoadMode,
) -> Vec<(String, crate::manifest::RunManifest)> {
    listed
        .into_iter()
        .filter(|(_, m)| m.status == crate::manifest::ManifestStatus::Success)
        .filter(|(_, m)| {
            mode == load::plan::LoadMode::Full
                || loaded.contains(&m.run_id)
                || loading.contains(&m.run_id)
        })
        .collect()
}

/// The operator note for source runs still writing into the prefix.
pub fn active_run_note(active_runs: usize, prefix: &str) -> Option<String> {
    if active_runs == 0 {
        return None;
    }
    Some(format!(
        "  note: {active_runs} source run(s) in {prefix} cannot be shown finished from this \
         state (still writing, or finished with no run-status row here) — loaded now, kept \
         retryable so their later parts are not skipped, and read again every cycle until a \
         newer run exists; if no extract is running, point the load at the state DB the \
         extract writes"
    ))
}

impl LoadCtx<'_> {
    /// Best-effort ledger write (a state-DB failure warns but never fails a load), returning the runs the ledger does not hold as consumed by it.
    pub fn record(&self, source_run_ids: &[String], rows_loaded: u64, status: &str) -> Vec<String> {
        Self::or_warn(
            self.try_record(source_run_ids, rows_loaded, status, false),
            source_run_ids,
        )
    }

    /// The runs a ledger write left out; all of `source_run_ids`, warned, when it failed.
    fn or_warn(written: Result<Vec<String>>, source_run_ids: &[String]) -> Vec<String> {
        written.unwrap_or_else(|e| {
            eprintln!(
                "  warning: load ledger write failed (load itself proceeded): {}",
                crate::redact::redact_secrets(&format!("{e:#}"))
            );
            source_run_ids.to_vec()
        })
    }

    /// One ledger row, returning the given runs it left out as still writing; a load that `wrote` its table names them too. The error is the caller's to judge.
    fn try_record(
        &self,
        source_run_ids: &[String],
        rows_loaded: u64,
        status: &str,
        wrote: bool,
    ) -> Result<Vec<String>> {
        let Some(s) = self.state else {
            return Ok(Vec::new());
        };
        let Some(mut active) = writers_at_record(
            self.state,
            self.source_prefix,
            &self.marker_active,
            source_run_ids,
        ) else {
            return Ok(Vec::new());
        };
        let fetch_sample_missing = self.active_at_fetch.is_none();
        match &self.active_at_fetch {
            Some(at_fetch) => active.extend(at_fetch.iter().cloned()),
            None => active.extend(source_run_ids.iter().cloned()),
        }
        let consumable = consumable_run_ids(source_run_ids, &active);
        let left_out = remaining_run_ids(source_run_ids, &consumable);
        if !fetch_sample_missing
            && let Some(note) = active_run_note(active.len(), self.source_prefix)
        {
            eprintln!("{note}");
        }
        let rec = LoadRecord {
            source_ident: self.source_ident.clone(),
            load_id: self.load_id.to_string(),
            export_name: self.export_name.to_string(),
            target: self.target.clone(),
            warehouse: self.warehouse.to_string(),
            mode: self.mode.ledger_str().to_string(),
            source_run_ids: consumable,
            rows_loaded: i64::try_from(rows_loaded)
                .or_code(&crate::error::codes::STATE_BACKEND_FAILED)?,
            status: status.to_string(),
            finished_at: chrono::Utc::now().to_rfc3339(),
        };
        let writing = match seeded!("load-of-a-writing-run-owns-nothing", false, wrote) {
            true => &left_out[..],
            false => &[],
        };
        s.loads().store_load_beside(&rec, writing)?;
        if let Some((run, row)) = &self.last_row
            && status == LoadStatus::Success.as_str()
            && source_run_ids.contains(run)
        {
            let row = serde_json::to_string(row)
                .or_code(&crate::error::codes::INTERNAL_LOAD_INVARIANT)?;
            s.loads().set_last_row(self.load_id, &row)?;
        }
        Ok(left_out)
    }
    /// Nothing new to load — the ledger already covers every run.
    pub fn record_skip(&self) {
        self.record(&[], 0, LoadStatus::Success.as_str());
    }
    /// Runs that produced no files are consumed as a 0-row success, so no later load re-reads them.
    pub fn record_empty_runs(&self, run_ids: &[String]) {
        self.record(run_ids, 0, LoadStatus::Success.as_str());
    }

    /// About to touch the warehouse.
    pub fn record_writing(&self) -> Result<()> {
        if let Some(s) = self.state {
            s.loads().forget_last_row(&self.target)?;
        }
        self.try_record(&[], 0, LoadStatus::Writing.as_str(), true)
            .context("load: the ledger cannot record that this load is about to write, so it does not write — a table written without that record reads as foreign to the next load")?;
        Ok(())
    }
    /// The load errored after consuming `run_ids`.
    #[cfg(any(test, feature = "testkit"))]
    pub fn record_failed(&self, run_ids: &[String]) {
        self.record(run_ids, 0, LoadStatus::Failed.as_str());
    }
    /// The load appended/loaded `rows` from `run_ids`; returns the runs the ledger does not hold as consumed.
    pub fn record_success(&self, run_ids: &[String], rows: u64) -> Vec<String> {
        Self::or_warn(
            self.try_record(run_ids, rows, LoadStatus::Success.as_str(), true),
            run_ids,
        )
    }
}

/// Why a table with nothing to write is skipped, in the words its line ends with.
fn skipped_because(journal: &load::result::JobJournal) -> &'static str {
    match journal.has_success_staged() {
        true => "up to date",
        false => "nothing to load, no staged run is Success",
    }
}

/// The report line of a `table` that `command` had nothing to write to.
fn skip_line(command: &str, table: &str, journal: &load::result::JobJournal) -> String {
    format!("{command} SKIP [{table}]: {}", skipped_because(journal))
}

/// The line of a load with nothing to write.
fn print_up_to_date(job: &LoadJob<'_>) {
    eprintln!("{}", up_to_date_line(job));
}

/// The text of the line of a load with nothing to write, pure so its wording is graded.
pub fn up_to_date_line(job: &LoadJob<'_>) -> String {
    let every_run_loaded = match job.journal.has_success_staged() {
        true => " — every extraction run already loaded",
        false => "",
    };
    format!(
        "  {} {} → {}: {}{every_run_loaded}",
        up_to_date_label(job.mode),
        job.plan.table,
        job.plan.load.target.name(),
        skipped_because(&job.journal),
    )
}

/// How the "up to date — every extraction run already loaded" line names this load.
pub fn up_to_date_label(mode: load::plan::LoadMode) -> &'static str {
    match mode {
        load::plan::LoadMode::Cdc => "cdc load",
        load::plan::LoadMode::Full | load::plan::LoadMode::Incremental => "load",
    }
}

/// The checks a plan's staged parts must pass for its warehouse before any write: the partition budget, then the value ranges and NULL lists.
fn parts_fit_target(
    store: &crate::destination::gcs::GcsStore,
    plan: &load::plan::LoadPlan,
    budgeted: &[String],
    uris: &[String],
) -> Result<()> {
    partition_budget_ok(store, plan, budgeted)?;
    load::target_range::refuse_unholdable_parts(store, plan, uris)
}

/// Prepare a load's inputs, refusing runs whose target table has gone missing or is keyed otherwise.
fn prepare_for_target(job: &LoadJob<'_>, target: &TargetTable) -> Result<Option<LoadInputs>> {
    prepare_load(
        &job.store,
        job.plan,
        job.state,
        target,
        job.allow_source_drift,
        &job.journal,
    )
    .and_then(|inputs| {
        let runs = inputs.as_ref().map_or(&[][..], |i| &i.runs);
        let note = refuse_missing_table(job.plan, job.state, &*job.loader, runs)?;
        if let Some(note) = note {
            log::warn!(target: "rivet::load::missing_tables", "{note}");
        } else {
            warn_of_an_older_copy(job, runs);
        }
        if let Some(i) = &inputs {
            let warehouse = (&*job.loader, target);
            refuse_changed_key(job.plan, job.state, warehouse, (&i.runs, &i.renames))?;
            refuse_wider_key(job.plan, job.state, warehouse, (&i.runs, &i.renames))?;
            refuse_retyped_columns(job.plan, job.state, warehouse, (&i.runs, &i.renames))?;
        }
        Ok(inputs)
    })
}

/// Warn of a table put back from an older copy; a question the warehouse or the ledger leaves open stops no load.
fn warn_of_an_older_copy(job: &LoadJob<'_>, runs: &[(String, crate::manifest::RunManifest)]) {
    let found = seeded!(
        "load-over-an-older-table-is-silent",
        Ok(None),
        last_row::older_copy(job.plan, job.state, &*job.loader, runs)
    );
    match found {
        Ok(None) => {}
        Ok(Some(note)) => log::warn!(target: "rivet::load::last_row", "{note}"),
        Err(e) => log::warn!(
            target: "rivet::load::last_row",
            "`{}`: whether the table still holds the last load's rows was not checked ({e:#})",
            job.plan.table
        ),
    }
}

/// Refuse, before anything is written, a load its target cannot take.
fn may_write(job: &LoadJob<'_>, inputs: &LoadInputs) -> Result<()> {
    let loader = &*job.loader;
    let budgeted = budgeted_uris(job.plan.layout, &inputs.runs, &inputs.uris);
    let appends = job.mode != load::plan::LoadMode::Full;
    load::refuse_view_as_base(loader, &job.plan.table, job.plan.layout.log_is_disposable())
        .and_then(|()| {
            seeded!(
                "load-append-writes-before-asking",
                Ok(()),
                load::before_write(load::ensure_target_own(
                    loader,
                    &job.plan.table,
                    appends,
                    inputs.ownership.clone(),
                ))
            )
        })
        .and_then(|()| {
            load::before_write(parts_fit_target(
                &job.store,
                job.plan,
                &budgeted,
                &inputs.uris,
            ))
        })
}

/// The shared load envelope: open the store, build the loader, reconcile via the ledger, then run + record.
pub fn execute_load<R>(
    job: LoadJob<'_>,
    progress: impl FnOnce(&LoadInputs),
    run: impl FnOnce(
        &dyn load::TargetLoader,
        &crate::destination::gcs::GcsStore,
        &LoadInputs,
        &mut LegLedger<'_>,
    ) -> Result<(u64, R)>,
    done: impl FnOnce(&LoadInputs, &mut R, bool),
) -> Result<Option<R>> {
    let store = &job.store;
    let loader = &job.loader;
    let target = target_of(&**loader, job.state, &job.plan.table);
    let lease = take_table_lease(
        job.state,
        &target,
        &loader.warehouse().table_identity(&target.table),
    )?;
    build_missing_base(job.plan, job.state, &**loader)?;
    let mut ctx = LoadCtx {
        state: job.state,
        load_id: job.load_id,
        export_name: job.plan.table.as_str(),
        target: target.clone(),
        warehouse: job.plan.load.target.name(),
        mode: job.mode,
        source_prefix: job.plan.gcs_prefix.as_str(),
        source_ident: String::new(),
        active_at_fetch: None,
        marker_active: std::collections::HashSet::new(),
        last_row: None,
    };
    let prepared = prepare_for_target(&job, &target);
    let inputs = match seeded!(
        "load-refusal-not-journaled",
        prepared,
        load::before_write(prepared)
    ) {
        Err(e) => {
            seeded!(
                "load-refusal-not-journaled",
                Vec::new(),
                ctx.record(&[], 0, load::ledger::ledger_status(&e))
            );
            return Err(e);
        }
        Ok(Some(i))
            if nothing_to_load(holds_whole_table_pass(job.plan, &i.runs), i.uris.is_empty()) =>
        {
            ctx.active_at_fetch.clone_from(&i.active_at_fetch);
            ctx.marker_active.clone_from(&i.marker_active);
            if let Err(e) = carry_renames(&job, &ctx, &i) {
                ctx.record(&[], 0, closing_status(&e, &[]));
                return Err(e);
            }
            print_up_to_date(&job);
            ctx.record_empty_runs(&i.source_run_ids);
            return Ok(None);
        }
        Ok(Some(i)) => {
            ctx.source_ident.clone_from(&i.source_ident);
            ctx.active_at_fetch.clone_from(&i.active_at_fetch);
            ctx.marker_active.clone_from(&i.marker_active);
            ctx.last_row = last_row::newest_row(store, job.plan, &i.runs);
            i
        }
        Ok(None) => {
            print_up_to_date(&job);
            ctx.record_skip();
            return Ok(None);
        }
    };
    progress(&inputs);
    let mut legs = LegLedger {
        ctx: &ctx,
        consumed: Vec::new(),
        unrecorded: Vec::new(),
    };
    let (rows, mut report, staged) = match may_write(&job, &inputs).and_then(|()| {
        lease_still_held(lease.is_held(), &target.table, false)?;
        carry_renames(&job, &ctx, &inputs)?;
        load::before_write(ctx.record_writing())?;
        let staged = StagedCleanup::planned(job.plan, store, job.state, &inputs);
        let (rows, report) = run(&**loader, store, &inputs, &mut legs)?;
        lease_still_held(lease.is_held(), &target.table, true)?;
        Ok((rows, report, staged))
    }) {
        Ok(v) => v,
        Err(e) => {
            let remaining = remaining_run_ids(&inputs.source_run_ids, &legs.consumed);
            ctx.record(&remaining, 0, closing_status(&e, &legs.consumed));
            return Err(e);
        }
    };
    let remaining = remaining_run_ids(&inputs.source_run_ids, &legs.consumed);
    if closing_record_applies(&remaining, &legs.consumed) {
        let left_out = ctx.record_success(&remaining, rows);
        legs.unrecorded.extend(left_out);
    }
    let cleaned = staged.run(seeded!(
        "cleanup-deletes-what-the-ledger-lost",
        &[][..],
        &legs.unrecorded
    ));
    job.journal
        .consumed(inputs.uris.len(), inputs.source_run_ids.len(), rows);
    done(&inputs, &mut report, cleaned);
    Ok(Some(report))
}

/// Give the loaded tables the column names the runs of `inputs` ended with.
fn carry_renames(job: &LoadJob<'_>, ctx: &LoadCtx<'_>, inputs: &LoadInputs) -> Result<()> {
    let loader = &*job.loader;
    let owed = load::before_write(inputs.renames.owed(job.plan, loader))?;
    if owed.is_empty() {
        return Ok(());
    }
    let own = load::ensure_target_own(loader, &job.plan.table, true, inputs.ownership.clone());
    load::before_write(own.and_then(|()| ctx.record_writing()))?;
    renamed::carry(job.plan, loader, &owed, job.view_order.as_ref())
}

/// Create the base from the baseline's runs and record them, the superseded ones too, as loaded.
fn land_baseline(
    plan: &load::plan::LoadPlan,
    (loader, store, inputs): (
        &dyn load::TargetLoader,
        &crate::destination::gcs::GcsStore,
        &LoadInputs,
    ),
    legs: &mut LegLedger<'_>,
    (baseline, superseded): (&[(String, crate::manifest::RunManifest)], Vec<String>),
    allow_source_drift: bool,
) -> Result<load::LoadReport> {
    let uris = uris_to_write(store, plan, baseline)?;
    let manifests: Vec<_> = baseline.iter().map(|(_, m)| m.clone()).collect();
    let integrity = load::before_write(load::reconcile::reconcile(&manifests, allow_source_drift))?;
    load::refuse_stale_buffer(loader, &plan.table, true)?;
    let specs = base_specs(plan, loader);
    let groups = inputs.renames.groups(&specs, &uris)?;
    let one = load::before_write(renamed::only_group(&plan.table, groups))?;
    let r = load::run_load(
        loader,
        &plan.table,
        one.as_ref().map_or(&specs, |g| &g.specs),
        &uris,
        Some(integrity.file_rows),
        inputs.ownership.clone(),
    )?;
    eprintln!(
        "  baseline → `{}`: {} rows from {} leg(s) (source columns + `__is_deleted`)",
        r.target_table,
        r.rows_loaded,
        baseline.len()
    );
    let ids: Vec<String> = baseline
        .iter()
        .map(|(_, m)| m.run_id.clone())
        .chain(superseded)
        .collect();
    legs.landed(&ids, r.rows_loaded);
    Ok(r)
}

/// Say which baselines a newer one replaces.
fn note_superseded(superseded: &[String]) {
    for id in superseded {
        eprintln!(
            "  note: baseline run {id} is superseded by a newer baseline — recorded as \
             loaded, its files are not read"
        );
    }
}

/// The base-and-buffer CDC load: the first baseline CREATES the physical base (`<table>`, source columns + `__is_deleted`), the stream's runs APPEND into the per-cycle buffer `<table>__changes` that `rivet compact` merges and drops.
pub fn load_one_cdc_base(
    job: LoadJob<'_>,
    pk: &[String],
    allow_source_drift: bool,
) -> Result<Option<load::CdcLoadReport>> {
    let plan = job.plan;
    execute_load(
        job,
        |inputs| {
            eprintln!(
                "  cdc load {} → {} | layout=base+buffer pk={} manifests={} parquet_files={} rows={}",
                plan.table,
                plan.load.target.name(),
                pk.join(","),
                inputs.integrity.manifests,
                inputs.uris.len(),
                inputs.integrity.file_rows,
            );
        },
        |loader, store, inputs, legs| {
            let (baseline, stream): (Vec<_>, Vec<_>) = inputs
                .runs
                .iter()
                .cloned()
                .partition(|(_, m)| is_baseline_leg(m));
            let mut landed: Vec<u64> = Vec::new();
            let mut report: Option<load::CdcLoadReport> = None;
            let mut baseline_leg: Option<load::LoadReport> = None;
            let (baseline, superseded) =
                load::before_write(load::reconcile::latest_baseline_generation(baseline))?;
            note_superseded(&superseded);
            let base_kind = match baseline.as_slice() {
                [] => load::ObjectKind::Absent,
                [_, ..] => load::before_write(loader.object_kind(&plan.table))?,
            };
            let rebaseline =
                whole_table_run_joins_the_log(true, base_kind, load::ObjectKind::Absent);
            let mut buffered = stream.clone();
            if rebaseline {
                load::refuse_stale_buffer(loader, &plan.table, true)?;
                let fqtn = loader.fqtn(&plan.table);
                for (_, m) in &baseline {
                    eprintln!("{}", whole_pass_into_buffer_note(&fqtn, &m.run_id));
                }
                buffered = baseline.iter().cloned().chain(stream).collect();
            }
            let stream = buffered;
            let stream_uris = if stream.is_empty() {
                Vec::new()
            } else {
                uris_to_write(store, plan, &stream)?
            };
            let stream_uris = buffer_uris(stream_uris);
            if !rebaseline && let [_, ..] = baseline.as_slice() {
                let write = (loader, store, inputs);
                let r = land_baseline(
                    plan,
                    write,
                    legs,
                    (&baseline, superseded),
                    allow_source_drift,
                )?;
                landed.push(r.rows_loaded);
                baseline_leg = Some(r);
            }
            if let Some(uris) = stream_uris {
                if baseline_leg.is_none() {
                    refuse_changes_without_a_base(plan, loader)?;
                }
                let manifests: Vec<_> = stream.iter().map(|(_, m)| m.clone()).collect();
                let integrity =
                    load::before_write(load::reconcile::reconcile(&manifests, allow_source_drift))?;
                let ownership = ownership_after_leg(landed.len(), inputs.ownership.clone());
                let append = load::Append {
                    ownership,
                    ..append_of(loader, plan, &uris, pk, integrity.file_rows, inputs)
                };
                let r = load::run_load_buffer(append, "CDC")?;
                landed.push(r.rows_appended);
                report = Some(r);
            }
            if rebaseline {
                flag_what_the_baseline_no_longer_holds(plan, loader, pk)?;
            }
            let mut report = report.unwrap_or_else(|| load::CdcLoadReport {
                rows_appended: 0,
                changes_table: loader.fqtn(&format!("{}__changes", plan.table)),
                target: loader.fqtn(&plan.table),
                target_kind: load::ChangelogTarget::Base,
                source_cleaned: false,
                baseline: None,
            });
            report.baseline = baseline_leg;
            Ok((landed.iter().sum(), report))
        },
        |inputs, report, cleaned| {
            report.source_cleaned = cleaned;
            eprintln!("{}", cdc_done_line(&inputs.integrity, report));
        },
    )
}

/// What a CDC load reports for its table (ADR-0039 D3).
pub fn cdc_work(report: &load::CdcLoadReport) -> Work {
    match seeded!(
        "cdc-load-reports-the-stream-leg-only",
        &None,
        &report.baseline
    ) {
        Some(base) => Work {
            buffer: (report.rows_appended > 0).then(|| report.changes_table.clone()),
            ..Work::loaded(base.rows_loaded + report.rows_appended, &base.target_table)
        },
        None => Work::loaded(report.rows_appended, &report.changes_table),
    }
}

/// Whose the append's names are once this load's own whole-table leg has landed the table.
pub fn ownership_after_leg(legs_landed: usize, before: load::Ownership) -> load::Ownership {
    match legs_landed {
        0 => before,
        _ => load::Ownership::Own,
    }
}

/// The one-line `CDC LOAD OK` verdict: what landed where and what the operator does next — never a struct dump.
pub fn cdc_ok_line(report: &load::CdcLoadReport) -> String {
    let leg = report.baseline.as_ref().map_or(String::new(), |b| {
        format!(
            "baseline: {} row(s) landed in `{}`; ",
            b.rows_loaded, b.target_table
        )
    });
    format!("{leg}{}", cdc_stream_line(report))
}

/// The stream leg's part of [`cdc_ok_line`].
fn cdc_stream_line(report: &load::CdcLoadReport) -> String {
    let cleaned = cleaned_suffix(report.source_cleaned);
    match report.target_kind {
        load::ChangelogTarget::Base if report.rows_appended == 0 => format!(
            "no changes buffered by this load into `{}`; `rivet compact` has nothing new for `{}`{cleaned}",
            report.changes_table, report.target
        ),
        load::ChangelogTarget::Base => format!(
            "{} change row(s) buffered into `{}` — `rivet compact` merges them into `{}`{cleaned}",
            report.rows_appended, report.changes_table, report.target
        ),
        load::ChangelogTarget::Table => format!(
            "{} row(s) merged into `{}`{cleaned}",
            report.rows_appended, report.target
        ),
        load::ChangelogTarget::View => format!(
            "{} row(s) appended to `{}` | current-state view `{}`{cleaned}",
            report.rows_appended, report.changes_table, report.target
        ),
    }
}

/// After a re-baseline joined the buffer: flag each live base row the baseline does not hold as deleted, or say why the base keeps them as they are.
fn flag_what_the_baseline_no_longer_holds(
    plan: &load::plan::LoadPlan,
    loader: &dyn load::TargetLoader,
    pk: &[String],
) -> Result<()> {
    let fqtn = loader.fqtn(&plan.table);
    if !load::plan::base_carries_delete_flag(true, plan.deleted_flag) {
        eprintln!(
            "  note: `{fqtn}` carries no `__is_deleted` flag, so a row the new baseline no \
             longer holds is kept in the base as it is"
        );
        return Ok(());
    }
    let flagged = loader.flag_absent_from_buffer(&plan.table, &plan.specs, pk)?;
    eprintln!(
        "  re-baseline → `{fqtn}`: {flagged} base row(s) the baseline no longer holds are \
         buffered as deleted; `rivet compact` flags them `__is_deleted`, never drops them"
    );
    Ok(())
}

/// The buffer's Parquet, or `None` when the stream's runs produced no parts (an idle drain).
pub fn buffer_uris(uris: Vec<String>) -> Option<Vec<String>> {
    (!uris.is_empty()).then_some(uris)
}

/// A baseline leg is a BATCH run under the stream's prefix; the stream's own drains are `mode: cdc`.
pub fn is_baseline_leg(m: &crate::manifest::RunManifest) -> bool {
    m.mode != "cdc"
}

/// The ledger rows of one load, written per LEG.
pub struct LegLedger<'a> {
    ctx: &'a LoadCtx<'a>,
    consumed: Vec<String>,
    /// Landed runs the ledger does not hold as consumed.
    unrecorded: Vec<String>,
}

impl LegLedger<'_> {
    /// Record `run_ids` as loaded with `rows`, ahead of the load's closing record.
    fn landed(&mut self, run_ids: &[String], rows: u64) {
        let left_out = self.ctx.record_success(run_ids, rows);
        self.unrecorded.extend(left_out);
        self.consumed.extend(run_ids.iter().cloned());
    }
}

/// Whether the load's closing ledger row is written.
pub fn closing_record_applies(remaining: &[String], consumed: &[String]) -> bool {
    !remaining.is_empty() || consumed.is_empty()
}

/// The run ids a load's closing record still covers: every selected run a leg has not already recorded.
pub fn remaining_run_ids(all: &[String], consumed: &[String]) -> Vec<String> {
    all.iter()
        .filter(|id| !consumed.contains(id))
        .cloned()
        .collect()
}

/// The `(source cleaned)` suffix: a load that deleted its staged Parquet says so.
fn cleaned_suffix(source_cleaned: bool) -> &'static str {
    if source_cleaned {
        " (source cleaned)"
    } else {
        ""
    }
}

/// The success trace shared by the CDC + incremental loads.
pub fn cdc_done_line(
    integrity: &load::reconcile::LoadIntegrity,
    report: &load::CdcLoadReport,
) -> String {
    let cleaned = cleaned_suffix(report.source_cleaned);
    match report.target_kind {
        load::ChangelogTarget::View => format!(
            "  integrity ✓ {} → appended {} to {} | current-state view {}{cleaned}",
            integrity.chain_prefix(),
            report.rows_appended,
            report.changes_table,
            report.target,
        ),
        load::ChangelogTarget::Table => format!(
            "  integrity ✓ {} → merged {} row(s) into {}{cleaned}",
            integrity.chain_prefix(),
            report.rows_appended,
            report.target,
        ),
        load::ChangelogTarget::Base => format!(
            "  integrity ✓ {} → base {} | buffered {} row(s) into {}{cleaned}",
            integrity.chain_prefix(),
            report.target,
            report.rows_appended,
            report.changes_table,
        ),
    }
}

/// The full-load sibling of [`cdc_done_line`] — the whole chain, now that the warehouse leg is known.
pub fn full_done_line(
    integrity: &load::reconcile::LoadIntegrity,
    report: &load::LoadReport,
) -> String {
    format!(
        "  integrity ✓ {} → warehouse {} rows in {}{}",
        integrity.chain_prefix(),
        report.rows_loaded,
        report.target_table,
        cleaned_suffix(report.source_cleaned),
    )
}

/// Load a single export's CDC change log: reconcile the run manifests, **append** the change Parquet into `<table>__changes`, and rebuild the current-state dedup view over it.
pub fn spec_manifest_column_drift(
    spec_columns: &[String],
    manifests: &[crate::manifest::RunManifest],
) -> Vec<String> {
    use std::collections::BTreeSet;
    let specs: BTreeSet<&str> = spec_columns.iter().map(|s| s.as_str()).collect();
    let mut notes = Vec::new();
    let mut seen: BTreeSet<String> = BTreeSet::new();
    for m in manifests {
        let Some(cols) = m.column_checksums.as_deref() else {
            continue;
        };
        for c in cols {
            if !specs.contains(c.name.as_str()) && seen.insert(c.name.clone()) {
                notes.push(format!(
                    "  WARNING: staged parquet carries column `{}` (recorded by run {}), \
                     but the spec this load is typed from (the newest run's recorded \
                     columns) lacks it — the load projects only those columns, so this \
                     column's data will be SILENTLY omitted from the warehouse. \
                     Re-extract after aligning the schema, or add the column back.",
                    c.name, m.run_id
                ));
            }
        }
    }
    notes
}

/// A CDC load carrying a snapshot leg over a `<table>` an earlier full load left: two baselines.
pub fn snapshot_over_full_table(snapshot_leg: bool, table: load::ObjectKind) -> bool {
    snapshot_leg && table == load::ObjectKind::Table
}

pub fn rebaseline_shape(uris: &[String], plan_prefix: &str) -> bool {
    let base = plan_prefix.trim_end_matches('/');
    uris.iter().any(|u| {
        u.strip_prefix(base)
            .map(|rest| rest.trim_start_matches('/'))
            .is_some_and(|rest| rest.starts_with("snapshot/"))
    })
}

/// What the re-baseline guard does, given the two signals it can read.
#[derive(Debug, PartialEq, Eq)]
pub enum RebaselineAction {
    Proceed,
    WarnStateless,
    Refuse,
}

/// `ledger` is a TRI-STATE (round-9): `state.is_some()` alone conflated a DB BLIP with absent-by-design.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LedgerSignal {
    Available,
    AbsentByDesign,
    Errored,
}

impl LedgerSignal {
    /// The round-9 tri-state decision, NAMED (arch critic.
    pub fn classify(errored: bool, present: bool) -> Self {
        if errored {
            LedgerSignal::Errored
        } else if present {
            LedgerSignal::Available
        } else {
            LedgerSignal::AbsentByDesign
        }
    }
}

pub fn rebaseline_action(warehouse_has_changes: bool, ledger: LedgerSignal) -> RebaselineAction {
    match (warehouse_has_changes, ledger) {
        (false, _) => RebaselineAction::Proceed,
        (true, LedgerSignal::Available) => RebaselineAction::Refuse,
        (true, LedgerSignal::Errored) => RebaselineAction::Refuse,
        (true, LedgerSignal::AbsentByDesign) => RebaselineAction::WarnStateless,
    }
}

/// The RE-baseline REFUSAL (round-7 refuter, HIGH).
pub fn rebaseline_refusal(
    target_fqtn: &str,
    warehouse: &dyn crate::load::target::Warehouse,
) -> String {
    let quoted = warehouse.quote_fqtn(&format!("{target_fqtn}__changes"));
    rebaseline_refusal_text(&quoted)
}

/// The re-baseline refusal as the stop a CDC load raises before its append.
pub fn rebaseline_stop(
    target_fqtn: &str,
    warehouse: &dyn crate::load::target::Warehouse,
) -> anyhow::Error {
    load::refused(
        crate::error::codes::LOAD_REBASELINE_OVER_CHANGES,
        rebaseline_refusal(target_fqtn, warehouse),
    )
}

/// The snapshot-over-a-full-table refusal as the stop a CDC load raises before its append.
pub fn snapshot_over_full_table_stop(
    fqtn: &str,
    warehouse: &dyn crate::load::target::Warehouse,
) -> anyhow::Error {
    load::refused(
        crate::error::codes::LOAD_TARGET_OBJECT_CONFLICT,
        snapshot_over_full_table_refusal(fqtn, warehouse),
    )
}

fn rebaseline_refusal_text(quoted_changes: &str) -> String {
    format!(
        "refusing to append a RE-baseline: this load carries snapshot parquet, but \
         {quoted_changes} already holds rows of earlier loads. A key the source \
         DELETED since then has no row in the new baseline, so its old row would stay \
         live in the current-state view; and a baseline row without `__pos` loses the \
         dedup to every older change of its key, so the view would keep serving the \
         older value. Nothing was consumed by this refusal. Recovery: \
         1) TRUNCATE TABLE {quoted_changes}; 2) re-run this same `rivet load` \
         — it will then append the baseline into the empty log and proceed \
         (cdc-failure-modes.md)."
    )
}

/// The source engine a CDC plan loads under, or the coded invariant error when none was resolved.
fn cdc_engine(
    engine: Option<crate::config::SourceType>,
    plan: &load::plan::LoadPlan,
) -> Result<crate::config::SourceType> {
    engine.ok_or_else(|| {
        crate::error::coded(
            crate::error::codes::INTERNAL_LOAD_INVARIANT,
            format!(
                "`{}`: a cdc plan reached its load with no source engine resolved",
                plan.table
            ),
        )
    })
}

/// What one table's load takes from the run: its plan, ids, switches and ledger.
struct TableRun<'a> {
    plan: &'a load::plan::LoadPlan,
    run_id: &'a str,
    allow_source_drift: bool,
    rebuild_changelog: bool,
    state: Option<&'a StateStore>,
    load_id: &'a str,
    journal: &'a load::result::JobJournal,
}

/// Load a single export's CDC runs.
fn load_one_cdc(
    run: TableRun<'_>,
    pk: &[String],
    engine: crate::config::SourceType,
    ledger_errored: bool,
) -> Result<Option<load::CdcLoadReport>> {
    let TableRun {
        plan,
        run_id,
        allow_source_drift,
        rebuild_changelog,
        state,
        load_id,
        journal,
    } = run;
    let job = LoadJob {
        plan,
        state,
        load_id,
        allow_source_drift,
        mode: plan.mode,
        loader: plan.targets.build_loader(plan, run_id, journal),
        store: load::open_store(&plan.destination)?,
        journal: journal.clone(),
        view_order: Some(load::cdc::CompactOrder::Cdc(engine)),
    };
    if plan.layout.compacts() {
        return load_one_cdc_base(job, pk, allow_source_drift);
    }
    if job.loader.merges().is_some() {
        let order = load::cdc::CompactOrder::Cdc(engine);
        return load::merge::load_by_merge(job, pk, &order, allow_source_drift);
    }
    execute_load(
        job,
        |inputs| {
            eprintln!(
                "  cdc load {} → {} | engine={} pk={} manifests={} parquet_files={} expected_delta={}",
                plan.table,
                plan.load.target.name(),
                engine.change_order().name,
                pk.join(","),
                inputs.integrity.manifests,
                inputs.uris.len(),
                inputs.integrity.file_rows,
            );
        },
        |loader, _store, inputs, _legs| {
            let shape = rebaseline_shape(&inputs.uris, &plan.gcs_prefix);
            let kind = load::before_write(loader.object_kind(&plan.table))?;
            if snapshot_over_full_table(shape, kind) {
                return Err(snapshot_over_full_table_stop(
                    &loader.fqtn(&plan.table),
                    loader.warehouse(),
                ));
            }
            if shape {
                let ledger = LedgerSignal::classify(ledger_errored, state.is_some());
                let prior = match ledger {
                    LedgerSignal::AbsentByDesign => true,
                    LedgerSignal::Available | LedgerSignal::Errored => {
                        load::before_write(loader.changes_has_prior_changes(&plan.table))?
                    }
                };
                match rebaseline_action(prior, ledger) {
                    RebaselineAction::Refuse => {
                        return Err(rebaseline_stop(
                            &loader.fqtn(&plan.table),
                            loader.warehouse(),
                        ));
                    }
                    RebaselineAction::WarnStateless => eprintln!(
                        "  note: this STATELESS load re-selects the snapshot leg every \
                         cycle (at-least-once, absorbed by the dedup view) — the \
                         re-baseline refusal needs the ledger to tell a genuine \
                         re-baseline from a routine re-load, so it does not apply here.",
                    ),
                    RebaselineAction::Proceed => {}
                }
            }
            let report = load::run_load_cdc(
                append_of_inputs(loader, plan, inputs, pk),
                engine,
                rebuild_changelog,
            )?;
            Ok((report.rows_appended, report))
        },
        |inputs, report, cleaned| {
            report.source_cleaned = cleaned;
            eprintln!("{}", cdc_done_line(&inputs.integrity, report));
        },
    )
}

/// What an incremental load did: landed a whole-table run as `<table>`, or appended deltas to `<table>__changes` behind the view.
#[derive(Debug)]
pub enum IncrementalReport {
    Table(load::LoadReport),
    Changelog(load::CdcLoadReport),
}

impl IncrementalReport {
    /// The rows this load landed.
    pub(crate) fn rows(&self) -> u64 {
        match self {
            IncrementalReport::Table(r) => r.rows_loaded,
            IncrementalReport::Changelog(r) => r.rows_appended,
        }
    }

    /// The object this load wrote, as its loader named it.
    pub(crate) fn wrote(&self) -> &str {
        match self {
            IncrementalReport::Table(r) => &r.target_table,
            IncrementalReport::Changelog(r) => &r.changes_table,
        }
    }

    /// Say whether the load deleted its staged files.
    fn set_source_cleaned(&mut self, cleaned: bool) {
        match self {
            IncrementalReport::Table(r) => r.source_cleaned = cleaned,
            IncrementalReport::Changelog(r) => r.source_cleaned = cleaned,
        }
    }

    /// The integrity line of the leg this report describes.
    fn done_line(&self, integrity: &load::reconcile::LoadIntegrity) -> String {
        match self {
            IncrementalReport::Table(r) => full_done_line(integrity, r),
            IncrementalReport::Changelog(r) => cdc_done_line(integrity, r),
        }
    }

    /// One line saying what landed where.
    pub(crate) fn summary(&self) -> String {
        match self {
            IncrementalReport::Table(r) => format!(
                "{} rows landed as table {}{}",
                r.rows_loaded,
                r.target_table,
                cleaned_suffix(r.source_cleaned)
            ),
            IncrementalReport::Changelog(r) => match r.target_kind {
                load::ChangelogTarget::View => format!(
                    "{} rows appended to {} | current-state view {}{}",
                    r.rows_appended,
                    r.changes_table,
                    r.target,
                    cleaned_suffix(r.source_cleaned)
                ),
                load::ChangelogTarget::Table => format!(
                    "{} rows merged into {}{}",
                    r.rows_appended,
                    r.target,
                    cleaned_suffix(r.source_cleaned)
                ),
                load::ChangelogTarget::Base => format!(
                    "{} rows buffered into {} | `rivet compact` merges them into {}{}",
                    r.rows_appended,
                    r.changes_table,
                    r.target,
                    cleaned_suffix(r.source_cleaned)
                ),
            },
        }
    }
}

/// Whether an incremental run's manifest says it re-read the whole table.
pub(crate) fn is_first_pass(m: &crate::manifest::RunManifest) -> bool {
    m.source
        .extraction
        .as_ref()
        .is_some_and(|e| e.cursor_column.is_some() && e.cursor_low.is_none())
}

/// The pending incremental runs, split: the latest whole-table run (if any) lands as the table, runs started after it are deltas, and runs it supersedes are only recorded.
pub struct SplitRuns {
    pub first_pass: Option<(String, crate::manifest::RunManifest)>,
    pub deltas: Vec<(String, crate::manifest::RunManifest)>,
    pub superseded: Vec<String>,
}

impl SplitRuns {
    pub fn has_deltas(&self) -> bool {
        !self.deltas.is_empty()
    }

    /// The whole-table run joins the deltas: appended into the change log (at least once.
    pub fn whole_table_run_joins_the_log(&mut self) {
        if let Some(first) = self.first_pass.take() {
            self.deltas.push(first);
            self.deltas
                .sort_by(|a, b| a.1.started_at.cmp(&b.1.started_at));
        }
    }
}

/// Runs that land in the change log by one append: only the first of them may re-read rows an earlier run delivered.
pub struct LogPass {
    pub uris: Vec<String>,
    pub rows: u64,
    pub rereads: bool,
}

/// `deltas` (oldest first) cut into the appends that land them; a cut whose runs hold no part is left out.
fn passes_over_the_log(
    store: &crate::destination::gcs::GcsStore,
    plan: &load::plan::LoadPlan,
    deltas: &[(String, crate::manifest::RunManifest)],
) -> Result<Vec<LogPass>> {
    let mut passes = Vec::new();
    for (runs, rereads) in runs_by_pass(deltas) {
        let Some(uris) = buffer_uris(uris_to_write(store, plan, runs)?) else {
            continue;
        };
        let rows = runs.iter().map(|(_, m)| u64::try_from(m.row_count));
        passes.push(LogPass {
            uris,
            rows: rows
                .sum::<std::result::Result<u64, _>>()
                .or_code(&crate::error::codes::INTERNAL_LOAD_INVARIANT)?,
            rereads,
        });
    }
    Ok(passes)
}

/// `deltas` cut before each run that does not say it continued an earlier one, each cut with whether it starts at such a run.
pub fn runs_by_pass(
    deltas: &[(String, crate::manifest::RunManifest)],
) -> impl Iterator<Item = (&[(String, crate::manifest::RunManifest)], bool)> {
    deltas
        .chunk_by(|_, (_, next)| next.continues_an_earlier_run())
        .map(|runs| {
            let continues =
                |(_, m): &(String, crate::manifest::RunManifest)| m.continues_an_earlier_run();
            (runs, !runs.first().is_some_and(continues))
        })
}

/// Land `passes` one after another by `land`, so each may outrank the rows of those before it.
pub fn append_passes<'a>(
    whole: load::Append<'a>,
    passes: &'a [LogPass],
    land: impl Fn(load::Append<'a>) -> Result<load::CdcLoadReport>,
) -> Result<load::CdcLoadReport> {
    let mut landed: Option<load::CdcLoadReport> = None;
    for (nth, pass) in passes.iter().enumerate() {
        let before = landed.map_or(0, |r| r.rows_appended);
        let mut report = land(load::Append {
            uris: &pass.uris,
            expected_delta: Some(pass.rows),
            outranks_held: pass.rereads,
            ownership: seeded!(
                "later-pass-refuses-its-own-table",
                whole.ownership.clone(),
                ownership_after_leg(nth, whole.ownership.clone())
            ),
            ..whole
        })?;
        report.rows_appended += before;
        landed = Some(report);
    }
    landed.ok_or_else(|| {
        crate::error::coded(
            crate::error::codes::INTERNAL_LOAD_INVARIANT,
            "a load of no pass over the log",
        )
    })
}

/// Whether a whole-table run joins the change log rather than landing as `<table>`.
pub fn whole_table_run_joins_the_log(
    base_and_buffer: bool,
    kind: load::ObjectKind,
    changes: load::ObjectKind,
) -> bool {
    match kind {
        load::ObjectKind::Table | load::ObjectKind::View => {
            seeded!("whole-pass-replaces-the-base", !base_and_buffer, true)
        }
        load::ObjectKind::Absent => !base_and_buffer && changes == load::ObjectKind::Table,
        load::ObjectKind::Other => false,
    }
}

/// Why a whole-table pass is appended to the buffer instead of replacing the base.
pub fn whole_pass_into_buffer_note(fqtn: &str, run_id: &str) -> String {
    format!(
        "  note: `{fqtn}` already holds the base, and run {run_id} re-read the whole table — it \
         is appended to the buffer `{fqtn}__changes` for `rivet compact` to merge by key, \
         never replacing the base: a row the pass no longer holds stays in it"
    )
}

/// Why a whole-table run is appended to the change log instead of landing as `<table>`.
pub fn whole_table_run_note(kind: load::ObjectKind, fqtn: &str, run_id: &str) -> String {
    match kind {
        load::ObjectKind::View => format!(
            "  note: `{fqtn}` is already the current-state view over its change log — run \
             {run_id} re-read the whole table, so it is appended to the log (at least once; the \
             view keeps the latest row per key) instead of replacing it"
        ),
        load::ObjectKind::Absent => format!(
            "  note: `{fqtn}` is missing but its change log `{fqtn}__changes` exists — a load \
             that turned the table into that log stopped before building the view — so run \
             {run_id}'s whole pass is appended to the log and the view is built"
        ),
        load::ObjectKind::Table | load::ObjectKind::Other => format!(
            "  note: `{fqtn}` already holds rows from an earlier load, and an incremental load \
             never overwrites a table that exists — it becomes the change log `{fqtn}__changes` \
             and run {run_id}'s whole pass is appended to it (at least once; the view keeps the \
             latest row per key), so rows the source has since dropped stay in the log"
        ),
    }
}

/// Split `runs`; under base-and-buffer a keyset run from the first key is a whole-table run too, since only such a run can build the base.
pub fn split_runs(
    runs: &[(String, crate::manifest::RunManifest)],
    layout: load::plan::CdcLayout,
) -> SplitRuns {
    let keyset_too = seeded!(
        "keyset-pass-builds-no-base",
        false,
        layout.log_is_disposable()
    );
    let first_pass = runs
        .iter()
        .filter(|(_, m)| match keyset_too {
            true => is_whole_pass(m),
            false => is_first_pass(m),
        })
        .max_by(|a, b| a.1.started_at.cmp(&b.1.started_at))
        .cloned();
    let mut out = SplitRuns {
        deltas: Vec::new(),
        superseded: Vec::new(),
        first_pass,
    };
    for (key, m) in runs {
        match &out.first_pass {
            Some((_, f)) if f.run_id == m.run_id => {}
            Some((_, f)) if m.started_at <= f.started_at => out.superseded.push(m.run_id.clone()),
            _ => out.deltas.push((key.clone(), m.clone())),
        }
    }
    out.deltas
        .sort_by(|a, b| a.1.started_at.cmp(&b.1.started_at));
    out
}

/// Why a continued-key export's table, last loaded (newest-first `loads`) as an overwrite, may lack rows.
fn overwritten_delta_warning(
    continued_key: bool,
    loads: &[crate::state::LoadRecord],
    fqtn: &str,
    export: &str,
    config: &str,
) -> Option<String> {
    let last = loads
        .iter()
        .find(|r| r.status == LoadStatus::Success.as_str());
    let overwrote = last.is_some_and(|r| r.mode == load::plan::LoadMode::Full.ledger_str());
    (continued_key && overwrote).then(|| {
        format!(
            "`{fqtn}` was last loaded as a whole-table overwrite, and export `{export}` now \
             loads by append because each run carries only the keys past the last one \
             (`keyset_incremental` / `source.mongo.resume`). rivet 0.31 and older \
             (0.30 and older for `keyset_incremental`) loaded such \
             an export by overwriting the table with each run's new keys, so it may lack rows \
             earlier runs delivered. To restore it: `rivet state reset -c {config} --export \
             {export}`, then `rivet run -c {config}` and `rivet load -c {config}`."
        )
    })
}

/// Load a single export's INCREMENTAL runs.
fn load_one_incremental(
    run: TableRun<'_>,
    pk: &[String],
    config: &str,
) -> Result<Option<IncrementalReport>> {
    let TableRun {
        plan,
        run_id,
        allow_source_drift,
        rebuild_changelog,
        state,
        load_id,
        journal,
    } = run;
    let cursor = plan.cursor_column.clone().ok_or_else(|| {
        crate::error::coded(
            crate::error::codes::CONFIG_MODE_SETTING_INVALID,
            format!(
                "incremental load of `{}` needs the export's `cursor_column:` — the current-state \
             view's latest-per-PK ordering key",
                plan.table
            ),
        )
    })?;
    let job = LoadJob {
        plan,
        state,
        load_id,
        allow_source_drift,
        mode: plan.mode,
        loader: plan.targets.build_loader(plan, run_id, journal),
        store: load::open_store(&plan.destination)?,
        journal: journal.clone(),
        view_order: None,
    };
    let target = target_of(&*job.loader, state, &plan.table);
    let fqtn = &target.table;
    let loads = match state
        .map(|s| s.loads().recent_loads_of(&target, 50))
        .transpose()
    {
        Ok(rows) => rows.unwrap_or_default(),
        Err(e) => {
            log::warn!(
                target: "rivet::load::orchestrate", "could not read the load ledger for `{fqtn}`, so this load cannot tell whether an \
                 earlier load overwrote it with only one run's keys: {e:#}"
            );
            Vec::new()
        }
    };
    if let Some(warning) =
        overwritten_delta_warning(plan.continued_key, &loads, fqtn, &plan.export_name, config)
    {
        log::warn!(target: "rivet::load::orchestrate", "{warning}");
    }
    if job.loader.merges().is_some() {
        let order = load::cdc::CompactOrder::Cursor(load::cdc::CursorKey::of(&cursor, &plan.specs));
        let merged = load::merge::load_by_merge(job, pk, &order, allow_source_drift)?;
        return Ok(merged.map(IncrementalReport::Changelog));
    }
    load_incremental_job(job, pk, &cursor, allow_source_drift, rebuild_changelog)
}

/// Land the whole-table run as the table, and record it and the runs it supersedes as loaded.
fn land_first_pass(
    plan: &load::plan::LoadPlan,
    (loader, store, inputs): (
        &dyn load::TargetLoader,
        &crate::destination::gcs::GcsStore,
        &LoadInputs,
    ),
    legs: &mut LegLedger<'_>,
    (first, mut landed_ids): (&(String, crate::manifest::RunManifest), Vec<String>),
    allow_source_drift: bool,
) -> Result<(load::reconcile::LoadIntegrity, load::LoadReport)> {
    landed_ids.push(first.1.run_id.clone());
    let uris = uris_to_write(store, plan, std::slice::from_ref(first))?;
    let integrity = load::before_write(load::reconcile::reconcile(
        std::slice::from_ref(&first.1),
        allow_source_drift,
    ))?;
    eprintln!(
        "  incremental load {}: run {} holds the whole table (no cursor to resume \
         from) — landing it as `{}`",
        plan.table,
        first.1.run_id,
        loader.fqtn(&plan.table)
    );
    let base_and_buffer = plan.layout.log_is_disposable();
    load::refuse_stale_buffer(loader, &plan.table, base_and_buffer)?;
    let mut base_specs = plan.specs.clone();
    if load::plan::base_carries_delete_flag(base_and_buffer, plan.deleted_flag) {
        base_specs.push(load::cdc::flag_spec(loader.warehouse()));
    }
    let r = load::run_load(
        loader,
        &plan.table,
        &base_specs,
        &uris,
        Some(integrity.file_rows),
        inputs.ownership.clone(),
    )?;
    legs.landed(&landed_ids, r.rows_loaded);
    Ok((integrity, r))
}

/// The incremental load of one job: a whole-table run lands (or joins the log), deltas append.
pub fn load_incremental_job(
    job: LoadJob<'_>,
    pk: &[String],
    cursor: &str,
    allow_source_drift: bool,
    rebuild_changelog: bool,
) -> Result<Option<IncrementalReport>> {
    let plan = job.plan;
    let landed = execute_load(
        job,
        |inputs| {
            eprintln!(
                "  incremental load {} → {} | pk={} cursor={} manifests={} parquet_files={} expected_delta={}",
                plan.table,
                plan.load.target.name(),
                pk.join(","),
                cursor,
                inputs.integrity.manifests,
                inputs.uris.len(),
                inputs.integrity.file_rows,
            );
        },
        |loader, store, inputs, legs| {
            let base_and_buffer = plan.layout.log_is_disposable();
            let mut split = split_runs(&inputs.runs, plan.layout);
            if let Some((_, first)) = split.first_pass.as_ref() {
                let kind = load::before_write(loader.object_kind(&plan.table))?;
                let changes =
                    load::before_write(loader.object_kind(&format!("{}__changes", plan.table)))?;
                if whole_table_run_joins_the_log(base_and_buffer, kind, changes) {
                    load::refuse_stale_buffer(loader, &plan.table, base_and_buffer)?;
                    let fqtn = loader.fqtn(&plan.table);
                    let note = match base_and_buffer {
                        true => whole_pass_into_buffer_note(&fqtn, &first.run_id),
                        false => whole_table_run_note(kind, &fqtn, &first.run_id),
                    };
                    eprintln!("{note}");
                    split.whole_table_run_joins_the_log();
                }
            }
            for id in &split.superseded {
                eprintln!(
                    "  note: run {id} started before the latest whole-table run and is superseded \
                     by it — recorded as loaded, its files are not read"
                );
            }
            let mut rows = 0u64;
            let mut report = None;
            let landed_table = split.first_pass.is_some();
            let passes = passes_over_the_log(store, plan, &split.deltas)?;
            let has_deltas = !passes.is_empty();
            if let Some(first) = split.first_pass {
                let write = (loader, store, inputs);
                let landed = (&first, split.superseded);
                let (integrity, r) =
                    land_first_pass(plan, write, legs, landed, allow_source_drift)?;
                if has_deltas {
                    eprintln!("{}", full_done_line(&integrity, &r));
                }
                report = Some((integrity, IncrementalReport::Table(r)));
            }
            if has_deltas {
                if base_and_buffer && !landed_table {
                    refuse_changes_without_a_base(plan, loader)?;
                }
                let manifests: Vec<_> = split.deltas.iter().map(|(_, m)| m.clone()).collect();
                let integrity =
                    load::before_write(load::reconcile::reconcile(&manifests, allow_source_drift))?;
                let ownership =
                    ownership_after_leg(usize::from(landed_table), inputs.ownership.clone());
                let append = load::Append {
                    ownership,
                    ..append_of(loader, plan, &[], pk, 0, inputs)
                };
                let r = append_passes(append, &passes, |pass| match base_and_buffer {
                    true => load::run_load_buffer(pass, "incremental"),
                    false => load::run_load_incremental(pass, cursor, rebuild_changelog),
                })?;
                rows += r.rows_appended;
                report = Some((integrity, IncrementalReport::Changelog(r)));
            }
            let report = report.ok_or_else(|| {
                load::refused(
                    crate::error::codes::LOAD_RUN_NOT_LOADABLE,
                    "no loadable run among the selected manifests".to_string(),
                )
            })?;
            Ok((rows, report))
        },
        |_, (integrity, report), cleaned| {
            report.set_source_cleaned(cleaned);
            eprintln!("{}", report.done_line(integrity));
        },
    )?;
    Ok(landed.map(|(_, report)| report))
}

/// Load a single resolved table into its warehouse target, reconciling **source → file → warehouse** row counts end-to-end.
fn load_one(
    plan: &load::plan::LoadPlan,
    run_id: &str,
    allow_source_drift: bool,
    state: Option<&StateStore>,
    load_id: &str,
    journal: &load::result::JobJournal,
) -> Result<Option<load::LoadReport>> {
    let job = LoadJob {
        plan,
        state,
        load_id,
        allow_source_drift,
        mode: plan.mode,
        loader: plan.targets.build_loader(plan, run_id, journal),
        store: load::open_store(&plan.destination)?,
        journal: journal.clone(),
        view_order: None,
    };
    execute_load(
        job,
        |inputs| {
            eprintln!(
                "  load {} → {} | columns={} partition={} manifests={} parquet_files={} expected_rows={}",
                plan.table,
                plan.load.target.name(),
                plan.specs.len(),
                partition_label(plan),
                inputs.integrity.manifests,
                inputs.uris.len(),
                inputs.integrity.file_rows,
            );
        },
        |loader, _store, inputs, _legs| full_leg(plan, loader, inputs),
        |inputs, report, cleaned| {
            report.source_cleaned = cleaned;
            eprintln!("{}", full_done_line(&inputs.integrity, report));
        },
    )
}

/// The full-mode load leg: land the latest snapshot.
pub fn full_leg(
    plan: &load::plan::LoadPlan,
    loader: &dyn load::TargetLoader,
    inputs: &LoadInputs,
) -> Result<(u64, load::LoadReport)> {
    let report = load::run_load(
        loader,
        &plan.table,
        &plan.specs,
        &inputs.uris,
        Some(inputs.integrity.file_rows),
        inputs.ownership.clone(),
    )?;
    Ok((report.rows_loaded, report))
}

/// The correlation run-id for a load: the explicit `--run-id` / `RIVET_RUN_ID` if it carries a non-blank value, else a generated one.
pub fn resolve_run_id(explicit: Option<String>) -> String {
    explicit
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(generate_run_id)
}

/// A per-invocation load-run id: microsecond-since-epoch hex + zero-padded pid hex.
pub fn generate_run_id() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    let micros = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_micros())
        .unwrap_or(0);
    format!("{micros:x}{:08x}", std::process::id())
}

#[cfg(test)]
mod load_message_tests {
    use crate::load;
    use crate::load::ledger::ledger_status;
    use crate::load::orchestrate::{
        IncrementalReport, TableLease, journal_at, lease_busy_message, lease_still_held,
        no_success_note, skip_line, skipped_because, take_table_lease,
    };

    /// A prefix without one Success run says what the table holds and never calls it up to date.
    #[test]
    fn a_prefix_with_no_success_run_is_not_up_to_date() {
        assert_eq!(no_success_note("t", "gs://b/p/", 0, 0, 0), None);
        assert_eq!(no_success_note("t", "gs://b/p/", 2, 1, 0), None);
        let first = no_success_note("t", "gs://b/p/", 2, 0, 0).unwrap();
        let later = no_success_note("t", "gs://b/p/", 2, 0, 1).unwrap();
        assert!(
            first.contains("so nothing has been loaded. Run `rivet run`"),
            "{first}"
        );
        assert!(
            later.contains("what earlier loads left in the table"),
            "{later}"
        );
        assert!(!later.contains("nothing has been loaded"), "{later}");
        let journal = load::result::JobJournal::new(false);
        assert_eq!(
            skip_line("CDC LOAD", "t", &journal),
            "CDC LOAD SKIP [t]: up to date"
        );
        journal.no_success_staged();
        assert_eq!(
            skipped_because(&journal),
            "nothing to load, no staged run is Success"
        );
    }

    /// A view rivet does not know is to be dropped, and its change log named; a table may be renamed.
    #[test]
    fn a_foreign_view_is_dropped_and_never_renamed() {
        let said = |kind| {
            let refused = load::ensure_own("db.t", &load::Ownership::Foreign, "replace", kind);
            format!("{:#}", refused.unwrap_err())
        };
        let view = said(load::ObjectKind::View);
        assert!(view.contains("drop it, do not rename it"), "{view}");
        assert!(view.contains("`db.t__changes`"), "{view}");
        let table = said(load::ObjectKind::Table);
        assert!(
            table.contains("Drop or rename it, or load into another table"),
            "{table}"
        );
    }

    /// The lease refusal names the table AND the remedy.
    #[test]
    fn the_lease_refusal_names_the_table_and_the_remedy() {
        let m = lease_busy_message("p.d.orders");
        assert!(m.contains("`p.d.orders`"), "{m}");
        assert!(m.contains("another `rivet load`"), "{m}");
        assert!(m.contains("Wait for it, then retry."), "{m}");
    }

    /// A held lease lets the load go on, and a stateless load has none to lose.
    #[test]
    fn a_held_lease_and_a_stateless_load_go_on() {
        assert!(lease_still_held(true, "p.d.orders", false).is_ok());
        assert!(lease_still_held(true, "p.d.orders", true).is_ok());
        assert!(
            take_table_lease(None, &"p.d.orders".into(), "p.d.orders")
                .unwrap()
                .is_held()
        );
        let state = crate::state::StateStore::open_in_memory().unwrap();
        let key = format!("p.d.held_{}", std::process::id());
        assert!(
            take_table_lease(Some(&state), &key.as_str().into(), &key)
                .unwrap()
                .is_held()
        );
    }

    /// A plan gets the journal made for it, and a plan without one is a coded error, not another plan's journal.
    #[test]
    fn a_plan_gets_its_own_journal_or_a_coded_error() {
        let journals = [false, true].map(load::result::JobJournal::new);
        assert!(std::ptr::eq(
            journal_at(&journals, 1).unwrap(),
            &raw const journals[1]
        ));
        assert_eq!(
            crate::error::error_code(&journal_at(&journals, 2).unwrap_err()),
            Some("RIVET_INTERNAL_LOAD_INVARIANT")
        );
    }

    /// A lease its keeper lost is not held, and the load stops on it by code on either side of the write.
    #[test]
    fn a_lease_its_keeper_lost_stops_the_load() {
        let state = crate::state::StateStore::open_in_memory().unwrap();
        let lease = TableLease(vec![
            crate::state::LoadLease::kept_for_test(&state, "p.d.orders@a"),
            crate::state::LoadLease::kept_for_test(&state, "p.d.orders"),
        ]);
        assert!(lease.is_held());
        assert!(lease_still_held(lease.is_held(), "p.d.orders", false).is_ok());
        lease.0[1].lose_for_test();
        assert!(!lease.is_held());
        let before = lease_still_held(lease.is_held(), "p.d.orders", false).unwrap_err();
        assert!(before.is::<load::Refused>());
        assert_eq!(
            crate::error::error_code(&before),
            Some("RIVET_STATE_LEASE_LOST")
        );
        let after = lease_still_held(lease.is_held(), "p.d.orders", true).unwrap_err();
        assert_eq!(
            crate::error::error_code(&after),
            Some("RIVET_LOAD_LEASE_LOST_DURING_WRITE")
        );
    }

    /// A lease lost before the warehouse write is a coded, retryable stop the ledger records as `refused`.
    #[test]
    fn a_lease_lost_before_the_write_is_a_refusal() {
        let e = lease_still_held(false, "p.d.orders", false).unwrap_err();
        assert!(e.is::<load::Refused>());
        assert_eq!(crate::error::error_code(&e), Some("RIVET_STATE_LEASE_LOST"));
        assert_eq!(crate::error::classify_exit(&e), 2);
        assert_eq!(ledger_status(&e), "refused");
        assert_eq!(
            e.to_string(),
            "the lease on `p.d.orders` is no longer this process's: it was not renewed within \
             its TTL (the process stalled, the state database was out of reach, or the lease \
             keeper stopped), so another `rivet load` or `rivet compact` may be writing the \
             table. This run wrote nothing to the warehouse and recorded nothing as loaded; \
             wait for the other process, then run again."
        );
    }

    /// A lease lost during the warehouse write fails the load, and the ledger keeps the write as rivet's own.
    #[test]
    fn a_lease_lost_during_the_write_is_a_failure() {
        let e = lease_still_held(false, "p.d.orders", true).unwrap_err();
        assert!(!e.is::<load::Refused>());
        assert_eq!(
            crate::error::error_code(&e),
            Some("RIVET_LOAD_LEASE_LOST_DURING_WRITE")
        );
        assert_eq!(crate::error::classify_exit(&e), 3);
        assert_eq!(ledger_status(&e), "failed");
        assert_eq!(
            e.to_string(),
            "the lease on `p.d.orders` is no longer this process's: it was not renewed within \
             its TTL (the process stalled, the state database was out of reach, or the lease \
             keeper stopped), so another `rivet load` or `rivet compact` may be writing the \
             table at the same time as this run did. This run's warehouse write is done and \
             is recorded as failed, not as a success: check `p.d.orders`, then run again."
        );
    }

    /// Both incremental outcomes say what landed where.
    #[test]
    fn the_incremental_summary_says_what_landed_where() {
        let table = IncrementalReport::Table(load::LoadReport {
            rows_loaded: 7,
            target_table: "p.d.orders".into(),
            source_cleaned: false,
        });
        assert_eq!(table.summary(), "7 rows landed as table p.d.orders");
        let delta = IncrementalReport::Changelog(load::CdcLoadReport {
            rows_appended: 3,
            changes_table: "p.d.orders__changes".into(),
            target: "p.d.orders".into(),
            target_kind: load::ChangelogTarget::View,
            source_cleaned: true,
            baseline: None,
        });
        assert_eq!(
            delta.summary(),
            "3 rows appended to p.d.orders__changes | current-state view p.d.orders (source cleaned)"
        );
        let buffered = IncrementalReport::Changelog(load::CdcLoadReport {
            rows_appended: 3,
            changes_table: "p.d.orders__changes".into(),
            target: "p.d.orders".into(),
            target_kind: load::ChangelogTarget::Base,
            source_cleaned: false,
            baseline: None,
        });
        assert_eq!(
            buffered.summary(),
            "3 rows buffered into p.d.orders__changes | `rivet compact` merges them into p.d.orders"
        );
        let integrity = load::reconcile::LoadIntegrity {
            source_rows: None,
            file_rows: 7,
            manifests: 1,
        };
        for (mut report, cleaned) in [(table, true), (delta, false)] {
            report.set_source_cleaned(cleaned);
            let line = report.done_line(&integrity);
            assert!(line.starts_with("  integrity"), "{line}");
            assert_eq!(line.contains(" (source cleaned)"), cleaned, "{line}");
        }
    }
}

#[cfg(test)]
mod overwritten_delta_tests {
    use crate::load::orchestrate::overwritten_delta_warning;
    use crate::state::LoadRecord;

    fn load(mode: &str, status: &str) -> LoadRecord {
        LoadRecord {
            load_id: "l".into(),
            export_name: "t".into(),
            target: "db.t".into(),
            warehouse: "clickhouse".into(),
            mode: mode.into(),
            source_run_ids: vec![],
            rows_loaded: 1,
            status: status.into(),
            finished_at: "2026-10-03T00:00:00Z".into(),
            source_ident: String::new(),
        }
    }

    /// A continued-key export whose newest successful load overwrote its table is warned once, with the remedy.
    #[test]
    fn a_continued_key_export_last_loaded_as_an_overwrite_is_warned_with_its_remedy() {
        let warn = |continued, loads: &[LoadRecord]| {
            overwritten_delta_warning(continued, loads, "db.t", "t", "rivet.yaml")
        };
        assert_eq!(
            warn(
                true,
                &[load("incremental", "failed"), load("full", "success")]
            )
            .as_deref(),
            Some(
                "`db.t` was last loaded as a whole-table overwrite, and export `t` now loads by \
                 append because each run carries only the keys past the last one \
                 (`keyset_incremental` / `source.mongo.resume`). rivet 0.31 and older \
                 (0.30 and older for `keyset_incremental`) loaded such \
                 an export by overwriting the table with each run's new keys, so it may lack rows \
                 earlier runs delivered. To restore it: `rivet state reset -c rivet.yaml --export \
                 t`, then `rivet run -c rivet.yaml` and `rivet load -c rivet.yaml`."
            )
        );
        assert_eq!(
            warn(
                true,
                &[load("incremental", "success"), load("full", "success")]
            ),
            None
        );
        assert_eq!(warn(false, &[load("full", "success")]), None);
        assert_eq!(warn(true, &[load("full", "failed")]), None);
        assert_eq!(warn(true, &[]), None);
    }

    /// An incremental report counts the rows of whichever load it was.
    #[test]
    fn an_incremental_report_counts_the_rows_its_load_landed() {
        let table = crate::load::orchestrate::IncrementalReport::Table(crate::load::LoadReport {
            rows_loaded: 7,
            target_table: "p.d.t".into(),
            source_cleaned: false,
        });
        let log =
            crate::load::orchestrate::IncrementalReport::Changelog(crate::load::CdcLoadReport {
                rows_appended: 40,
                changes_table: "p.d.t__changes".into(),
                target: "p.d.t".into(),
                target_kind: crate::load::ChangelogTarget::View,
                source_cleaned: false,
                baseline: None,
            });
        assert_eq!((table.rows(), log.rows()), (7, 40));
        assert_eq!((table.wrote(), log.wrote()), ("p.d.t", "p.d.t__changes"));
    }
}
