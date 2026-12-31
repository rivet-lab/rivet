//! `rivet compact`: merge each base-and-buffer table's buffer into its base and drop the buffer.

use crate::config::load::BaseSupport;
use crate::error::Result;
use crate::load;
use crate::load::key_change::refuse_merge_by_another_key;
use crate::load::ledger::{ledger_load_id, ledger_status, ownership_of, target_of};
use crate::load::orchestrate::{
    command_result, failures_of, hand_off_state, journal_at, journals_of, lease_still_held,
    needs_source_engine, no_outcome_error, open_state, reconnect, require_pk, resolve_run_id,
    take_table_lease,
};
use crate::load::pin::pin_plan_to_its_run;
use crate::load::result::{TableDone, Work};
use crate::load::{ObjectKind, Ownership};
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

impl TableCompactions<'_> {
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
        let pk = require_pk(&pinned, pinned.mode.ledger_str())?;
        let report = match compact_preflight(loader.as_ref(), &pinned.table, state)
            .and_then(|()| refuse_merge_by_another_key(&pinned, state, &target))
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
            record_compaction(s, load_id, &pinned, target, &report);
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

/// Write one compaction's row to the load ledger.
fn record_compaction(
    s: &crate::state::StateStore,
    load_id: String,
    pinned: &load::plan::LoadPlan,
    target: TargetTable,
    report: &Result<load::CompactReport>,
) {
    let rec = LoadRecord {
        load_id,
        export_name: pinned.table.clone(),
        target,
        warehouse: pinned.load.target.name().to_string(),
        mode: "compact".to_string(),
        source_run_ids: Vec::new(),
        source_ident: String::new(),
        rows_loaded: report.as_ref().map_or(0, |r| to_i64(r.changes_rows)),
        status: match report {
            Ok(_) => crate::state::LoadStatus::Success.as_str().to_string(),
            Err(e) => ledger_status(e).to_string(),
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
            if let Some((word, why)) =
                compact_skip_reason(&plan.mode, &plan.layout, plan.load.target.base_support())
            {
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
            &Err(anyhow::Error::msg("the merge broke")),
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
