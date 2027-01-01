//! `rivet compact`: merge each base-and-buffer table's buffer into its base and drop the buffer.

use crate::config::load::BaseSupport;
use crate::error::Result;
use crate::load;
use crate::load::key_change::refuse_merge_by_another_key;
use crate::load::ledger::{ledger_load_id, ledger_status, ownership_of, target_of};
use crate::load::lost_column::refuse_lost_columns;
use crate::load::orchestrate::{
    TableLease, already_loaded, command_result, failures_of, hand_off_state, journal_at,
    journals_of, lease_still_held, needs_source_engine, no_outcome_error, open_state, reconnect,
    require_pk, resolve_run_id, staged_runs, take_table_lease,
};
use crate::load::pin::pin_plan_to_its_run;
use crate::load::reconcile::resolve_parts;
use crate::load::renamed::Renames;
use crate::load::result::{TableDone, Work};
use crate::load::staging::{cleanup_target, retire_manifests};
use crate::load::{ObjectKind, Ownership};
use crate::manifest::ManifestStatus;
use crate::scalar::to_i64;
use crate::state::{LoadRecord, StateStore, TargetTable};
use anyhow::Context as _;

/// `rivet compact` arguments.
pub struct CompactArgs {
    pub config: String,
    pub run_id: Option<String>,
    /// Worker threads to merge the config's tables on.
    pub pool: Option<usize>,
    /// The tables `--export` / `--table` name; every table when both are absent.
    pub selection: load::plan::Selection,
    /// Where the human lines and the `--json` / `--summary-output` document go.
    pub report: load::result::Report,
    /// The target choice the bin assembles (ADR-0044 Rule 7).
    pub targets: std::sync::Arc<dyn load::target::Targets>,
}

/// What `rivet compact` may do with the base it is about to MERGE into.
#[derive(Debug, PartialEq, Eq)]
pub enum CompactGate {
    Go,
    /// Proceed, saying why the check could not be made.
    Note(String),
    Refuse(crate::error::Code, String),
}

/// Whether the buffer may be merged into `base_fqtn`, from the two facts the glue can cheaply fetch.
pub fn compact_gate(
    base: ObjectKind,
    ownership: Ownership,
    base_fqtn: &str,
    buffer_fqtn: &str,
) -> CompactGate {
    match (base, ownership) {
        (ObjectKind::Absent, _) => CompactGate::Refuse(
            crate::error::codes::LOAD_COMPACT_BASE_MISSING,
            format!(
                "refusing to compact `{buffer_fqtn}` into `{base_fqtn}`: the base table does not \
             exist. The buffer holds changes for a table that was never loaded — load the \
             backfill first (the `cdc.backfill:` export builds the base), or drop the buffer \
             and set a new `destination.prefix` to discard EVERY change buffered since the last \
             compaction (it accumulates across loads). Nothing was merged and the buffer is untouched"
            ),
        ),
        (ObjectKind::View, _) => CompactGate::Refuse(
            crate::error::codes::LOAD_TARGET_OBJECT_CONFLICT,
            format!(
                "refusing to compact `{buffer_fqtn}` into `{base_fqtn}`: {}",
                load::view_as_base_refusal(base_fqtn, buffer_fqtn)
            ),
        ),
        (ObjectKind::Other, _) => CompactGate::Refuse(
            crate::error::codes::LOAD_TARGET_OBJECT_CONFLICT,
            format!(
                "refusing to compact `{buffer_fqtn}` into `{base_fqtn}`: it exists and is neither a \
             table nor a view"
            ),
        ),
        (ObjectKind::Table, Ownership::Foreign | Ownership::Unfinished) => CompactGate::Refuse(
            crate::error::codes::LOAD_TARGET_NOT_RIVETS,
            format!(
                "refusing to compact `{buffer_fqtn}` into `{base_fqtn}`: it exists, and this state \
             DB's load ledger has no record of a successful rivet load — a MERGE would rewrite someone \
             else's rows. Drop or rename it, or point the export at another table"
            ),
        ),
        (ObjectKind::Table, Ownership::Elsewhere { known, here }) => CompactGate::Refuse(
            crate::error::codes::LOAD_TARGET_NOT_RIVETS,
            format!(
                "refusing to compact `{buffer_fqtn}` into `{base_fqtn}`: it exists, and {}. \
                 Nothing was merged and the buffer is untouched",
                load::elsewhere_reason(&known, &here)
            ),
        ),
        (ObjectKind::Table, Ownership::Unreadable) => CompactGate::Refuse(
            crate::error::codes::LOAD_LEDGER_UNREADABLE,
            format!(
                "refusing to compact `{buffer_fqtn}` into `{base_fqtn}`: the load ledger could not be \
             read to confirm rivet loaded it. This is NOT the stateless case — a ledger is \
             configured and the query failed, so a MERGE may rewrite someone else's rows and the \
             record that would prove otherwise is unavailable. Fix the state backend and re-run; \
             nothing was merged and the buffer is untouched"
            ),
        ),
        (ObjectKind::Table, Ownership::Unknown) => CompactGate::Note(format!(
            "  note: `{base_fqtn}` exists and there is no load ledger to confirm rivet loaded it \
             — compacting on its shape alone"
        )),
        (ObjectKind::Table, Ownership::Own) => CompactGate::Go,
    }
}

/// Why `rivet compact` passes a table by, as its `skip_reason` word and its text, or `None` for a base-and-buffer CDC table.
pub fn compact_skip_reason(
    mode: &load::plan::LoadMode,
    layout: &load::plan::CdcLayout,
    support: BaseSupport,
) -> Option<(&'static str, &'static str)> {
    match mode {
        load::plan::LoadMode::Full => Some((
            "full_load",
            "a full load overwrites its table; nothing to merge",
        )),
        _ if support == BaseSupport::Never => Some((
            "warehouse_never_compacts",
            "this warehouse keeps a change log behind a view and never compacts; nothing to merge",
        )),
        _ if layout.compacts() => None,
        _ if support == BaseSupport::Default => Some((
            "log_view",
            "a changelog + view table (`load.layout: log_view` is written); delete the key to \
             give it a base to merge into",
        )),
        load::plan::LoadMode::Cdc => Some((
            "log_view",
            "a changelog + view table (no `cdc.backfill:` and no `load.layout: base_buffer`); \
             nothing to merge",
        )),
        load::plan::LoadMode::Incremental => Some((
            "log_view",
            "a changelog + view table; `load.layout: base_buffer` gives it a base to merge into",
        )),
    }
}

/// Why `rivet compact` passes the table of `plan` by; one made of the exported files is rewritten in every mode.
fn passed_by(plan: &load::plan::LoadPlan) -> Option<(&'static str, &'static str)> {
    match plan.load.target.keeps_the_exported_files() {
        true => None,
        false => compact_skip_reason(&plan.mode, &plan.layout, plan.load.target.base_support()),
    }
}

/// The compact's skip reason when the run found no buffer to merge.
const NO_BUFFER: &str = "no_buffer";

/// What decides the WINNER in this table's compaction.
pub fn compact_order_of(
    plan: &load::plan::LoadPlan,
    engine: Option<crate::config::SourceType>,
) -> Result<load::cdc::CompactOrder> {
    match plan.mode {
        load::plan::LoadMode::Cdc => Ok(load::cdc::CompactOrder::Cdc(engine.ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::INTERNAL_LOAD_INVARIANT,
                "a cdc plan needs its source engine to rank the buffer",
            )
        })?)),
        load::plan::LoadMode::Full | load::plan::LoadMode::Incremental => plan
            .cursor_column
            .as_deref()
            .map(|c| load::cdc::CompactOrder::Cursor(load::cdc::CursorKey::of(c, &plan.specs)))
            .ok_or_else(|| {
                crate::error::coded(
                    crate::error::codes::CONFIG_MODE_SETTING_INVALID,
                    format!(
                        "compacting `{}` needs the export's `cursor_column:` — the buffer's \
                     latest-per-key ordering",
                        plan.table
                    ),
                )
            }),
    }
}

/// Compact's pre-merge phase, with every stop marked as one.
pub fn compact_preflight(
    loader: &dyn load::TargetLoader,
    table: &str,
    state: Option<&StateStore>,
) -> Result<()> {
    load::before_write(compact_gate_of(loader, table, state))
}

/// The two metadata reads [`compact_gate`] decides on, and the note it may print.
pub fn compact_gate_of(
    loader: &dyn load::TargetLoader,
    table: &str,
    state: Option<&StateStore>,
) -> Result<()> {
    let buffer = format!("{table}__changes");
    if !matches!(loader.object_kind(&buffer)?, load::ObjectKind::Table) {
        return Ok(());
    }
    let base_fqtn = loader.fqtn(table);
    let ownership = ownership_of(state, &target_of(loader, table), "compact");
    match compact_gate(
        loader.object_kind(table)?,
        ownership,
        &base_fqtn,
        &loader.fqtn(&buffer),
    ) {
        CompactGate::Go => Ok(()),
        CompactGate::Note(note) => {
            eprintln!("{note}");
            Ok(())
        }
        CompactGate::Refuse(code, msg) => Err(load::refused(code, msg)),
    }
}

/// What every table of one `rivet compact` is merged with.
struct TableCompactions<'a> {
    report: &'a load::result::Report,
    run_id: &'a str,
    cfg: &'a crate::config::Config,
    engine: Option<crate::config::SourceType>,
}

/// How long the files of a replaced version of a table are kept for its readers.
const KEPT_FOR: chrono::TimeDelta = chrono::TimeDelta::days(5);

impl TableCompactions<'_> {
    /// Compact a table that takes merges into itself, and clean it up when `cleanup_source` says so; the table's address is its prefix, so its lease is the prefix lease too.
    fn rewrite(
        &self,
        pinned: &load::plan::LoadPlan,
        table: &dyn load::merge::MergeControl,
        (state, target): (Option<&StateStore>, &TargetTable),
        lease: &TableLease<'_>,
    ) -> Result<load::merge::Rewritten> {
        let name = &pinned.table;
        if !load::before_write(table.is_rivets())? {
            crate::rivet_bail!(
                crate::error::codes::LOAD_TARGET_NOT_RIVETS,
                "refusing to compact `{}`: rivet did not make a table there; run `rivet load` \
                 first, or point the export at another `destination.prefix`",
                target.table
            );
        }
        lease_still_held(lease.is_held(), &target.table, false)?;
        let done = table.rewrite()?;
        self.report.say(&format!(
            "COMPACT OK [{name}]: {} file(s) written again as {}, {} hidden row(s) left out",
            done.files_before, done.files_after, done.hidden
        ));
        let store = load::open_store(&pinned.destination)?;
        if cleanup_target(pinned, &store, state).is_some() {
            lease_still_held(lease.is_held(), &target.table, true)?;
            let swept = sweep(pinned, table, &store, state, target)?;
            self.report.say(&format!(
                "CLEANUP OK [{name}]: {} version(s) replaced over {} days ago deleted, with {} \
                 file(s) only they needed",
                swept.versions,
                KEPT_FOR.num_days(),
                swept.files
            ));
        }
        Ok(done)
    }

    /// Merge one table's buffer into its base, saying and recording what came of it.
    fn compact(
        &self,
        plan: &load::plan::LoadPlan,
        state: Option<&crate::state::StateStore>,
        journal: &load::result::JobJournal,
    ) -> Result<TableDone> {
        let pinned = pin_plan_to_its_run(plan, state, self.cfg, "compact")?;
        let loader = pinned.targets.build_loader(&pinned, self.run_id, journal);
        let target = target_of(&*loader, &pinned.table);
        let lease = take_table_lease(state, &target)?;
        if let Some(table) = loader.merges() {
            let done = self.rewrite(&pinned, table, (state, &target), &lease);
            if let Some(s) = state {
                let load_id = ledger_load_id(self.run_id, "compact", &plan.table);
                let rows = done.as_ref().map(|d| d.rows).map_err(ledger_status);
                record_compaction(s, load_id, &pinned, target, rows);
            }
            let rows = base_rows_after(loader.as_ref(), &pinned.table);
            return Ok(TableDone::Work(Work::compacted(
                done?.rows, None, false, rows,
            )));
        }
        let pk = require_pk(&pinned, pinned.mode.ledger_str())?;
        let report = match compact_preflight(loader.as_ref(), &pinned.table, state)
            .and_then(|()| refuse_merge_by_another_key(&pinned, state, &target))
            .and_then(|()| {
                let warehouse = (loader.as_ref(), &target);
                refuse_lost_columns(&pinned, state, warehouse, (&[], &Renames::default()))
            })
            .and_then(|()| load::before_write(compact_order_of(&pinned, self.engine)))
            .and_then(|order| {
                lease_still_held(lease.is_held(), &target.table, false).map(|()| order)
            }) {
            Err(e) => Err(e),
            Ok(order) => {
                let mut specs = pinned.specs.clone();
                if load::plan::base_carries_delete_flag(true, pinned.deleted_flag) {
                    specs.push(load::cdc::flag_spec(loader.warehouse()));
                }
                loader
                    .compact(&pinned.table, &specs, pk, order)
                    .and_then(|merged| {
                        lease_still_held(lease.is_held(), &target.table, true).map(|()| merged)
                    })
            }
        };
        if let Some(s) = state {
            let load_id = ledger_load_id(self.run_id, "compact", &plan.table);
            let rows = report
                .as_ref()
                .map(|r| r.changes_rows)
                .map_err(ledger_status);
            record_compaction(s, load_id, &pinned, target, rows);
        }
        let report = report?;
        if report.had_buffer {
            self.report.say(&format!(
                "COMPACT OK [{}]: {} change row(s) merged into `{}` in {} MERGE statement(s); buffer dropped",
                plan.table, report.changes_rows, report.base, report.merge_jobs
            ));
            Ok(TableDone::Work(Work::compacted(
                report.changes_rows,
                journal.dml(),
                pinned.deleted_flag,
                base_rows_after(loader.as_ref(), &pinned.table),
            )))
        } else {
            self.report.say(&format!(
                "COMPACT SKIP [{}]: no `{}__changes` buffer — nothing to merge",
                plan.table, plan.table
            ));
            Ok(TableDone::Skipped(NO_BUFFER))
        }
    }
}

/// Delete the versions of the table that were replaced [`KEPT_FOR`] ago, and the exported and written files nothing else needs.
fn sweep(
    plan: &load::plan::LoadPlan,
    table: &dyn load::merge::MergeControl,
    store: &load::GcsStore,
    state: Option<&StateStore>,
    target: &TargetTable,
) -> Result<load::merge::Swept> {
    let before = chrono::Utc::now() - KEPT_FOR;
    let runs = staged_runs(store, plan, state)?.keyed;
    let recorded = already_loaded(state, plan, target)?;
    let (loaded, pending) = by_load(runs, &recorded, plan.mode);
    let long_ago = |m: &crate::manifest::RunManifest| {
        chrono::DateTime::parse_from_rfc3339(&m.finished_at).is_ok_and(|at| at <= before)
    };
    let parts = |runs: &[(String, crate::manifest::RunManifest)]| -> Vec<String> {
        let of = runs.iter().flat_map(|(key, m)| resolve_parts(key, m));
        of.collect()
    };
    let (ended, _): (Vec<_>, Vec<_>) = loaded.iter().cloned().partition(|(_, m)| long_ago(m));
    let exported = load::merge::Exported {
        loaded: parts(&ended),
        pending: parts(&pending).into_iter().collect(),
    };
    table.sweep(before.timestamp_millis(), &exported, &|files| {
        let loses = |(key, m): &&(String, crate::manifest::RunManifest)| {
            resolve_parts(key, m).any(|part| files.contains(&part))
        };
        let gone: Vec<_> = loaded.iter().filter(loses).cloned().collect();
        retire_manifests(store, &gone)
    })
}

/// The runs a load has taken in, and the ones that still wait for one or are being written.
fn by_load(
    runs: Vec<(String, crate::manifest::RunManifest)>,
    recorded: &std::collections::HashSet<String>,
    mode: load::plan::LoadMode,
) -> (load::reconcile::Keyed, load::reconcile::Keyed) {
    let done = |m: &crate::manifest::RunManifest| m.status == ManifestStatus::Success;
    let newest = runs
        .iter()
        .filter(|(_, m)| done(m) && recorded.contains(&m.run_id))
        .map(|(_, m)| m.started_at.clone())
        .max();
    runs.into_iter().partition(|(_, m)| {
        let overtaken = mode == load::plan::LoadMode::Full && Some(&m.started_at) < newest.as_ref();
        done(m) && (recorded.contains(&m.run_id) || overtaken)
    })
}

/// Write one compaction's row to the load ledger, with the rows it moved or the status it failed with.
fn record_compaction(
    s: &crate::state::StateStore,
    load_id: String,
    pinned: &load::plan::LoadPlan,
    target: TargetTable,
    rows: std::result::Result<u64, &str>,
) {
    let rec = LoadRecord {
        load_id,
        export_name: pinned.table.clone(),
        target,
        warehouse: pinned.load.target.name().to_string(),
        mode: "compact".to_string(),
        source_run_ids: Vec::new(),
        source_ident: String::new(),
        rows_loaded: rows.map_or(0, to_i64),
        status: match rows {
            Ok(_) => crate::state::LoadStatus::Success.as_str().to_string(),
            Err(status) => status.to_string(),
        },
        finished_at: chrono::Utc::now().to_rfc3339(),
    };
    if let Err(e) = s.loads().store_load(&rec) {
        eprintln!(
            "  warning: compact ledger write failed for `{}`: {e:#}",
            rec.target.table
        );
    }
}

/// `rivet compact`: merge every base-and-buffer table's buffer into its base and drop the buffer.
pub fn run_compacts(args: CompactArgs) -> Result<()> {
    let plans = load::plan::plan_loads(&args.config, &args.selection, &args.targets)?;
    let run_id = resolve_run_id(args.run_id.clone());
    let state = open_state(&args.config, "compacting without a ledger");
    let cfg = crate::config::Config::load(&args.config).context("parsing rivet config")?;
    let engine = if needs_source_engine(&plans) {
        Some(load::plan::source_engine(&args.config)?)
    } else {
        None
    };
    let one = TableCompactions {
        report: &args.report,
        run_id: &run_id,
        cfg: &cfg,
        engine,
    };
    let attempted = std::sync::atomic::AtomicUsize::new(0);
    let (state_ref, parent_had_state) = hand_off_state(state, args.pool, plans.len());
    let journals = journals_of(&plans);
    let outcomes = load::pool::run_workers(
        &plans,
        load::pool::effective_pool(args.pool, plans.len()),
        || reconnect(state_ref.as_ref(), "compact"),
        |state, idx, plan| {
            let journal = journal_at(&journals, idx)?;
            if let Some((word, why)) = passed_by(plan) {
                eprintln!("  compact [{}]: skipped — {why}", plan.table);
                return Ok(TableDone::Skipped(word));
            }
            attempted.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if load::pool::reconnect_failure_is_fatal(parent_had_state, state.is_some()) {
                crate::rivet_bail!(
                    crate::error::codes::LOAD_LEDGER_UNREADABLE,
                    "`{}`: this worker could not reopen the state ledger the run started \
                     with — refusing the table rather than compacting it without a lease. \
                     Lower `--pool`, or fix the state backend.",
                    plan.table
                );
            }
            let outcome = one.compact(plan, state.as_ref(), journal);
            if let Err(e) = &outcome {
                eprintln!("  COMPACT FAILED [{}]: {e:#}", plan.table);
            }
            outcome.map_err(|e| e.context(format!("compact '{}'", plan.table)))
        },
        |plan| no_outcome_error("compact", &plan.table),
    );
    let result = command_result(&run_id, &plans, &outcomes, &journals, "compacted");
    let failures = failures_of(outcomes);
    let attempted = attempted
        .load(std::sync::atomic::Ordering::Relaxed)
        .max(failures.len());
    load::result::exit_of(
        tables_outcome(failures, attempted),
        args.report.finish(&result),
    )
}

/// The command's own result: the one failure as it is, several as one error, none as success.
fn tables_outcome(failures: Vec<anyhow::Error>, attempted: usize) -> Result<()> {
    match <[anyhow::Error; 1]>::try_from(failures) {
        Ok([only]) => Err(only),
        Err(none) if none.is_empty() => Ok(()),
        Err(several) => Err(several_failed(several.len(), attempted, &several)),
    }
}

/// The base's row count after its merge, from the warehouse's table metadata (BigQuery `tables.get`, no job).
pub fn base_rows_after(loader: &dyn load::TargetLoader, table: &str) -> Option<u64> {
    loader
        .row_count(table)
        .inspect_err(|e| {
            eprintln!(
                "  note: `{}` merged, but its row count could not be read: {e:#}",
                loader.fqtn(table)
            );
        })
        .ok()
}

/// Several tables' compaction failed: one line naming each, carrying the code of the most stop-worthy one.
pub fn several_failed(n: usize, attempted: usize, failures: &[anyhow::Error]) -> anyhow::Error {
    let message = format!(
        "{n} of {attempted} compacted table(s) failed: {}",
        failures
            .iter()
            .map(|e| format!("{e:#}"))
            .collect::<Vec<_>>()
            .join(" | ")
    );
    let code = crate::error::representative_failure_idx(failures)
        .and_then(|i| failures.get(i))
        .and_then(crate::error::registered_code)
        .unwrap_or(crate::error::codes::RUN_UNITS_FAILED);
    crate::error::coded(code, message)
}

#[cfg(test)]
mod document_tests {
    use crate::config::load::BaseSupport;
    use crate::load::compact;
    use crate::load::plan::{CdcLayout, LoadMode};
    use crate::load::result::Address;
    use crate::load::result::tests::{at, journal_of};
    use crate::load::result::{
        CommandResult, DmlCounts, JobJournal, TableDone, Work, table_result,
    };

    /// No failure is success, one failure is itself, several are one error that counts them.
    #[test]
    fn the_outcome_follows_the_number_of_failed_tables() {
        let failed = |names: &[&str]| -> Option<String> {
            let failures = names
                .iter()
                .map(|n| anyhow::Error::msg(format!("{n} broke")))
                .collect();
            compact::tables_outcome(failures, 3)
                .err()
                .map(|e| format!("{e:#}"))
        };
        assert_eq!(failed(&[]), None);
        assert_eq!(failed(&["a"]).as_deref(), Some("a broke"));
        let several = failed(&["a", "b"]).unwrap();
        assert!(
            several.contains("2 of 3 compacted table(s) failed"),
            "{several}"
        );
    }

    /// A compaction is a row of the ledger under the server and table it merged into.
    #[test]
    fn a_compaction_is_recorded_under_its_server() {
        let state = crate::state::StateStore::open_in_memory().unwrap();
        let orders = crate::state::TargetTable::new("ch-a", "d.orders");
        compact::record_compaction(
            &state,
            "c1".into(),
            &crate::load::plan::test_plan(
                LoadMode::Cdc,
                "gs://b/p/",
                std::sync::Arc::new(crate::load::target::NoTargets),
            ),
            orders.clone(),
            Err("failed"),
        );
        let rows = state.loads().recent_loads_of(&orders, 5).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!((rows[0].mode.as_str(), rows[0].rows_loaded), ("compact", 0));
        assert_eq!(rows[0].status, "failed");
    }

    /// The word `compact_skip_reason` gives a table of this shape.
    fn skipped(
        mode: LoadMode,
        layout: CdcLayout,
        support: BaseSupport,
    ) -> anyhow::Result<TableDone> {
        let (word, _) = compact::compact_skip_reason(&mode, &layout, support).expect("skipped");
        Ok(TableDone::Skipped(word))
    }

    /// The documents `rivet compact` builds from the outcomes the two fixtures describe, key for key.
    #[test]
    fn the_compact_documents_are_the_contract_fixtures() {
        let address = |table: &str| -> Address {
            let fqtn = format!("proj.analytics.{table}");
            let buffer = ["orders", "users", "events"]
                .contains(&table)
                .then(|| format!("{fqtn}__changes"));
            at(&fqtn, buffer.as_deref())
        };
        let entry = |export: &str, table: &str, outcome: anyhow::Result<TableDone>| {
            table_result(
                export,
                table,
                &address(table),
                "compacted",
                &outcome,
                &JobJournal::new(true),
            )
        };
        let merge = journal_of(&[(
            "rivet_compact_orders_1",
            Some(52_428_800),
            Some(DmlCounts {
                inserted: 200,
                updated: 950,
                deleted: 50,
            }),
        )]);
        let doc = CommandResult {
            run_id: "20261006T102300.789-compact".into(),
            per_table: vec![
                table_result(
                    "orders_cdc",
                    "orders",
                    &at(
                        "proj.analytics.orders",
                        Some("proj.analytics.orders__changes"),
                    ),
                    "compacted",
                    &Ok(TableDone::Work(Work::compacted(
                        1200,
                        merge.dml(),
                        false,
                        Some(10_150),
                    ))),
                    &merge,
                ),
                entry(
                    "users_cdc",
                    "users",
                    Ok(TableDone::Skipped(compact::NO_BUFFER)),
                ),
                entry(
                    "countries",
                    "countries",
                    skipped(LoadMode::Full, CdcLayout::LogAndView, BaseSupport::Derived),
                ),
                entry(
                    "audit_cdc",
                    "audit",
                    skipped(LoadMode::Cdc, CdcLayout::LogAndView, BaseSupport::Derived),
                ),
                entry(
                    "events",
                    "events",
                    Err(rivet_core::facade::test_stub::socket_failed(
                        std::io::ErrorKind::ConnectionReset,
                        "table 'events': connection reset by peer",
                    )),
                ),
            ],
        };
        assert_eq!(
            serde_json::to_value(&doc).unwrap(),
            crate::load::result::tests::fixture("compact_result.json")
        );
        let log_only = CommandResult {
            run_id: "20261006T102400.012-compact".into(),
            per_table: vec![table_result(
                "orders_cdc",
                "orders",
                &at("analytics.orders", None),
                "compacted",
                &skipped(LoadMode::Cdc, CdcLayout::LogAndView, BaseSupport::Never),
                &JobJournal::new(true),
            )],
        };
        assert_eq!(
            serde_json::to_value(&log_only).unwrap(),
            crate::load::result::tests::fixture("compact_result_log_only.json")
        );
    }
}

#[cfg(test)]
mod rewrite_tests {
    use std::cell::RefCell;
    use std::collections::{BTreeSet, HashSet};

    use crate::config::load::LoadTarget;
    use crate::error::Result;
    use crate::load::compact::{KEPT_FOR, TableCompactions, by_load, passed_by, record_compaction};
    use crate::load::merge::{Exported, Merge, MergeControl, Merged, Rewritten, Swept};
    use crate::load::orchestrate::take_table_lease;
    use crate::load::plan::{LoadMode, LoadPlan, test_plan};
    use crate::load::reconcile::tests::manifest;
    use crate::manifest::{ManifestStatus, RunManifest};
    use crate::state::{StateStore, TargetTable};

    /// The limit of a cleanup and the names of the loaded and of the pending parts it was given.
    type Asked = (i64, Vec<String>, BTreeSet<String>);

    /// A table that writes down what it is asked; it is rivet's when `rivets` says so.
    #[derive(Default)]
    struct Table {
        rivets: bool,
        rewritten: RefCell<usize>,
        swept: RefCell<Vec<Asked>>,
    }

    impl MergeControl for Table {
        fn is_rivets(&self) -> Result<bool> {
            Ok(self.rivets)
        }
        fn merge(&self, _table: &str, _change: &Merge<'_>) -> Result<Merged> {
            unreachable!("a compaction merges nothing")
        }
        fn rewrite(&self) -> Result<Rewritten> {
            *self.rewritten.borrow_mut() += 1;
            Ok(Rewritten {
                rows: 7,
                ..Default::default()
            })
        }
        fn sweep(
            &self,
            before_ms: i64,
            exported: &Exported,
            retire: &dyn Fn(&BTreeSet<String>) -> Result<()>,
        ) -> Result<Swept> {
            let name = |key: &String| key.rsplit('/').next().unwrap().to_string();
            self.swept.borrow_mut().push((
                before_ms,
                exported.loaded.iter().map(name).collect(),
                exported.pending.iter().map(name).collect(),
            ));
            retire(&exported.loaded.iter().cloned().collect())?;
            Ok(Swept::default())
        }
    }

    /// The run `id` that began and ended `days` ago, with one part of its name.
    fn run(id: &str, days: i64) -> RunManifest {
        let mut m = manifest(id, 1, None);
        let at = chrono::Utc::now() - chrono::TimeDelta::days(days);
        m.started_at = at.to_rfc3339();
        m.finished_at = at.to_rfc3339();
        m.parts[0].path = format!("{id}.parquet");
        m
    }

    /// A plan over a local directory that holds the manifests of `runs`, and what compacts it.
    fn compacted(
        table: &Table,
        cleanup: bool,
        dir: &std::path::Path,
        state: &StateStore,
    ) -> Result<Rewritten> {
        let at = format!("file://{}", dir.display());
        let to = serde_json::json!({ "type": "local", "path": dir });
        let targets = std::sync::Arc::new(crate::load::target::NoTargets);
        let mut plan: LoadPlan = test_plan(LoadMode::Incremental, &at, targets);
        plan.destination = serde_json::from_value(to).unwrap();
        plan.load.cleanup_source = cleanup;
        let yaml = "source: { type: postgres, url: 'postgresql://h/d' }\nexports: []\n";
        let one = TableCompactions {
            report: &crate::load::result::Report::default(),
            run_id: "c",
            cfg: &serde_yaml_ng::from_str(yaml).unwrap(),
            engine: None,
        };
        let target = TargetTable::new("", at);
        let lease = take_table_lease(Some(state), &target).unwrap();
        one.rewrite(&plan, table, (Some(state), &target), &lease)
    }

    /// Record that the table at `dir` holds the runs `ids`.
    fn loaded(state: &StateStore, dir: &std::path::Path, ids: &[&str]) {
        let targets = std::sync::Arc::new(crate::load::target::NoTargets);
        let plan = test_plan(LoadMode::Incremental, "gs://b/p/", targets);
        let target = TargetTable::new("", format!("file://{}", dir.display()));
        record_compaction(state, "l".into(), &plan, target.clone(), Ok(1));
        let mut row = state.loads().recent_loads_of(&target, 1).unwrap().remove(0);
        row.mode = "incremental".into();
        row.source_run_ids = ids.iter().map(|id| (*id).to_string()).collect();
        state.loads().store_load(&row).unwrap();
    }

    /// Only `cleanup_source` deletes: parts of runs loaded over five days ago are offered, parts no load has taken are protected, and the manifest of a run goes with its part.
    #[test]
    fn a_cleanup_is_asked_for_and_offers_only_old_loaded_parts() {
        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_in_memory().unwrap();
        for m in [run("old", 6), run("new", 4), run("waits", 9)] {
            let at = dir.path().join(format!("manifest-{}.json", m.run_id));
            std::fs::write(at, serde_json::to_vec(&m).unwrap()).unwrap();
        }
        loaded(&state, dir.path(), &["old", "new"]);
        let table = Table {
            rivets: true,
            ..Default::default()
        };
        let done = compacted(&table, false, dir.path(), &state).unwrap();
        assert_eq!((done.rows, *table.rewritten.borrow()), (7, 1));
        assert!(table.swept.borrow().is_empty(), "nobody asked to delete");

        let limit = || (chrono::Utc::now() - KEPT_FOR).timestamp_millis();
        let before = limit();
        compacted(&table, true, dir.path(), &state).unwrap();
        let (at, offered, waiting) = table.swept.borrow().first().cloned().unwrap();
        assert!((before..=limit()).contains(&at));
        assert_eq!(offered, ["old.parquet"]);
        assert_eq!(waiting, BTreeSet::from(["waits.parquet".to_string()]));
        let left = |id: &str| dir.path().join(format!("manifest-{id}.json")).exists();
        assert_eq!(
            (left("old"), left("new"), left("waits")),
            (false, true, true)
        );
    }

    /// A table rivet did not make is neither rewritten nor cleaned.
    #[test]
    fn a_table_of_another_writer_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let table = Table::default();
        let refused = compacted(&table, true, dir.path(), &state).unwrap_err();
        let code = crate::error::error_code(&refused);
        assert_eq!(code, Some("RIVET_LOAD_TARGET_NOT_RIVETS"));
        assert_eq!(*table.rewritten.borrow(), 0);
        assert!(table.swept.borrow().is_empty());
    }

    /// A full export is passed by, unless its table is made of the exported files.
    #[test]
    fn a_table_of_the_exported_files_is_never_passed_by() {
        let targets = std::sync::Arc::new(crate::load::target::NoTargets);
        let mut plan = test_plan(LoadMode::Full, "gs://b/p/", targets);
        assert_eq!(passed_by(&plan).map(|(word, _)| word), Some("full_load"));
        plan.load.target = LoadTarget::Iceberg;
        assert_eq!(passed_by(&plan), None);
    }

    /// A run waits until a load records it, unless it is a whole-table run a later loaded one has overtaken.
    #[test]
    fn a_run_waits_until_a_load_has_recorded_it() {
        let mut failed = run("failed", 3);
        failed.status = ManifestStatus::Failed;
        let mut runs = [run("older", 9), run("loaded", 5), run("same", 1), failed];
        runs[2].started_at = runs[1].started_at.clone();
        let split = |mode, recorded: &[&str]| -> Vec<String> {
            let recorded: HashSet<String> = recorded.iter().map(|r| (*r).to_string()).collect();
            let runs = runs.iter().map(|m| (m.run_id.clone(), m.clone()));
            let (done, waiting) = by_load(runs.collect(), &recorded, mode);
            assert_eq!(done.len() + waiting.len(), 4);
            done.into_iter().map(|(id, _)| id).collect()
        };
        let recorded = ["loaded", "failed"];
        assert_eq!(split(LoadMode::Full, &recorded), ["older", "loaded"]);
        assert_eq!(split(LoadMode::Incremental, &recorded), ["loaded"]);
        assert_eq!(split(LoadMode::Cdc, &recorded), ["loaded"]);
        assert!(split(LoadMode::Full, &[]).is_empty());
    }
}
