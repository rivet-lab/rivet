//! What a run holds to be true of its columns as it opens, and who tells it: a question before the read, or the read itself.

use crate::access::RunSessions;
use std::cell::RefCell;

use crate::config::IncrementalCursorMode;
use crate::config::capability::EngineCapabilities as _;
use crate::error::Result;
use crate::pipeline::job::open_columns_check::{
    open_probe_failure, plan_open_columns, strategy_key_column,
};
use crate::pipeline::job::settle::warn_then_check_settle;
use crate::pipeline::unit_driver::runner_of;
use crate::pipeline::{BatchRunner, RunSummary, changed_columns, schema_drift};
use crate::plan::type_probe::{ReadAs, described_mappings};
use crate::plan::{ExtractionStrategy, ResolvedRunPlan};
use crate::source::{Described, ExportRequest};
use crate::state::StateStore;
use crate::types::TypeMapping;

/// The state and the type policy a read's own description is judged by.
#[derive(Clone, Copy)]
pub(crate) struct Judging<'a> {
    state: &'a StateStore,
    strict: bool,
    sessions: &'a RunSessions,
}

/// Where a run has the types of its columns from.
#[derive(Clone, Copy)]
pub(crate) enum TypesFrom<'a> {
    /// A question asked and judged before the read.
    Question,
    /// The description the read itself begins with, judged before its first row.
    Read(Judging<'a>),
}

/// Whether the read of `plan` is a window over one cursor column, described by the server as the statement under it is.
fn window_tells_types(plan: &ResolvedRunPlan) -> bool {
    match &plan.strategy {
        ExtractionStrategy::Incremental(cursor) => {
            plan.catalog_query.is_none()
                && cursor.settle.is_none()
                && cursor.mode == IncrementalCursorMode::SingleColumn
                && plan.source.source_type.window_keeps_column_types()
        }
        ExtractionStrategy::Snapshot
        | ExtractionStrategy::Chunked(_)
        | ExtractionStrategy::Keyset(_)
        | ExtractionStrategy::TimeWindow { .. } => false,
    }
}

/// Whether the read of `plan` sends the statement a type question would ask about, or one described alike, so its own description answers it.
pub(super) fn read_tells_types(plan: &ResolvedRunPlan) -> bool {
    !seeded!("types-asked-before-a-read-that-tells-them", true, false)
        && (ReadAs::by(plan) == ReadAs::Statement || window_tells_types(plan))
        && runner_of(plan) == BatchRunner::Single
}

impl<'a> TypesFrom<'a> {
    /// The read of `plan`, judged under `strict`.
    pub(super) fn the_read(state: &'a StateStore, strict: bool, sessions: &'a RunSessions) -> Self {
        Self::Read(Judging {
            state,
            strict,
            sessions,
        })
    }
}

/// Record what the columns of the run are as it opens.
pub(super) fn opened_with(
    plan: &ResolvedRunPlan,
    state: &StateStore,
    summary: &mut RunSummary,
    mappings: Vec<TypeMapping>,
) {
    schema_drift::migrate_baseline(
        state,
        &mut summary.pending_baselines,
        &summary.export_name,
        &mappings,
        schema_drift::BaselineOf::by(plan),
    );
    let cols: Vec<crate::state::SchemaColumn> = mappings
        .iter()
        .map(|m| crate::state::SchemaColumn {
            name: m.column_name.clone(),
            data_type: m
                .arrow_type
                .as_ref()
                .map(|t| format!("{t:?}"))
                .unwrap_or_else(|| m.source_native_type.clone()),
            fill: None,
            mark: m.number.map(crate::state::CatalogMark::numbered),
        })
        .collect();
    if let Some((_, key)) = strategy_key_column(plan) {
        summary.key_native_type = mappings
            .iter()
            .find(|m| m.column_name == key)
            .map(|m| m.source_native_type.clone());
    }
    let baselines = &summary.pending_baselines;
    if let Err(e) = baselines.store_if_absent(state, &summary.export_name, &cols) {
        log::debug!(
            "open-forensics: store_if_absent failed for '{}': {e}",
            summary.export_name
        );
    }
    summary.open_mappings = Some(mappings);
}

/// The refusals the columns of the run call for, before a row is read.
pub(super) fn judge_open_columns(
    plan: &ResolvedRunPlan,
    state: &StateStore,
    summary: &mut RunSummary,
    (strict, sessions): (bool, &RunSessions),
    unresolved: Option<anyhow::Error>,
) -> Result<()> {
    warn_then_check_settle(plan, summary.open_mappings.as_deref())?;
    plan_open_columns(plan, &mut summary.open_mappings, strict, unresolved)?;
    let Some(open) = summary.open_mappings.take() else {
        return Ok(());
    };
    let said = schema_drift::refuse_open_drift(state, plan, &open, summary)
        .and_then(|()| changed_columns::settle(plan, state, sessions, &open, summary));
    summary.open_mappings = Some(open);
    said
}

impl Judging<'_> {
    /// Judge the columns a read described.
    fn judge(
        self,
        plan: &ResolvedRunPlan,
        summary: &mut RunSummary,
        described: &Described<'_>,
    ) -> Result<()> {
        summary.open_finer_than_microsecond = match &described.finer {
            Some(finer) if plan.source_table.is_some() => finer.timestamps.clone(),
            Some(finer) => finer.all(),
            None => Vec::new(),
        };
        let unresolved = match described_mappings(described, &plan.column_overrides) {
            Ok(mappings) => {
                opened_with(plan, self.state, summary, mappings);
                None
            }
            Err(e) => Some(open_probe_failure(plan, e)),
        };
        judge_open_columns(
            plan,
            self.state,
            summary,
            (self.strict, self.sessions),
            unresolved,
        )
    }

    /// Let `read` run with a request that judges its description into `summary`, and refuse a read that described nothing.
    pub(super) fn over<T>(
        self,
        plan: &ResolvedRunPlan,
        summary: &mut RunSummary,
        request: &ExportRequest<'_>,
        read: impl FnOnce(&ExportRequest<'_>) -> Result<T>,
    ) -> Result<T> {
        let heard = RefCell::new((summary, false));
        let judge = |described: Described<'_>| {
            let (summary, told) = &mut *heard.borrow_mut();
            *told = true;
            self.judge(plan, summary, &described)
        };
        let done = read(&request.judged_by(&judge))?;
        if !heard.into_inner().1 {
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_SOURCE_INVARIANT,
                "export '{}': the source read without describing its columns, so no type was checked",
                plan.export_name
            );
        }
        Ok(done)
    }
}

#[cfg(test)]
mod tests {
    use crate::config::{IncrementalCursorMode, SourceType};
    use crate::pipeline::RunSummary;
    use crate::pipeline::open_columns::{TypesFrom, read_tells_types};
    use crate::plan::test_support::test_plan;
    use crate::plan::{ExtractionStrategy, KeysetPlan, ResolvedRunPlan};
    use crate::source::cursor_plan::{IncrementalCursorPlan, SettlePlan};
    use crate::source::{ExportRequest, Finer};
    use crate::state::StateStore;
    use crate::types::{RivetType, SourceColumn, TimeUnit, TypeMapping};

    /// The columns a scripted read describes: a number and a timestamp under the declared types.
    fn columns(declared: &crate::types::ColumnOverrides) -> Vec<TypeMapping> {
        let nanos = RivetType::Timestamp {
            unit: TimeUnit::Nanosecond,
            timezone: None,
        };
        [("id", "bigint", RivetType::Int64), ("at", "ts9", nanos)]
            .into_iter()
            .map(|(name, native, own)| {
                TypeMapping::from_source(
                    &SourceColumn::simple(name, native, true),
                    declared.get(name).cloned().unwrap_or(own),
                )
            })
            .collect()
    }

    /// What the run holds after a read of `plan` under `strict` that describes its columns when `tells`, and whether the read ended well.
    fn read(
        plan: &ResolvedRunPlan,
        strict: bool,
        tells: bool,
    ) -> (crate::error::Result<()>, RunSummary, StateStore) {
        let state = StateStore::open_in_memory().unwrap();
        let mut summary = RunSummary::new(plan);
        let asked = crate::sql::Statement::in_test("q");
        let request = ExportRequest::unwrapped(&asked, &plan.tuning, &plan.column_overrides);
        let TypesFrom::Read(judging) =
            TypesFrom::the_read(&state, strict, crate::pipeline::test_sessions())
        else {
            unreachable!("the read tells them")
        };
        let finer = Finer {
            timestamps: vec!["at".into()],
            times: vec!["tick".into()],
        };
        let done = judging.over(plan, &mut summary, &request, |request| {
            assert!(request.judge.is_some());
            if tells {
                request.tell(&|declared| Ok(columns(declared)), Some(finer.clone()))?;
            }
            Ok(())
        });
        (done, summary, state)
    }

    /// The read's own description becomes the run's columns, its stored schema and its finer columns; a table names its timestamps, a query its times too.
    #[test]
    fn what_a_read_describes_is_what_the_run_opened_with() {
        let mut plan = test_plan();
        let (done, summary, state) = read(&plan, true, true);
        done.unwrap();
        assert_eq!(summary.open_mappings.as_ref().map(Vec::len), Some(2));
        assert_eq!(summary.open_finer_than_microsecond, ["at", "tick"]);
        let baselines = &summary.pending_baselines;
        let stored = baselines.effective(&state, &plan.export_name);
        let stored = stored.unwrap().unwrap();
        assert_eq!(
            stored.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
            ["id", "at"]
        );
        plan.source_table = Some("t".into());
        assert_eq!(
            read(&plan, true, true).1.open_finer_than_microsecond,
            ["at"]
        );
    }

    /// A declared type that cuts what the read says the column holds stops a strict run and passes another.
    #[test]
    fn a_lossy_declared_type_stops_a_strict_read() {
        let mut plan = test_plan();
        let micros = RivetType::Timestamp {
            unit: TimeUnit::Microsecond,
            timezone: None,
        };
        plan.column_overrides.insert("at".into(), micros);
        let refused = read(&plan, true, true).0.unwrap_err();
        crate::error::assert_coded(&refused, "RIVET_TYPE_UNSAFE_MAPPING", 1);
        assert!(read(&plan, false, true).0.is_ok());
    }

    /// A read that ends without describing its columns is refused, since nothing checked their types.
    #[test]
    fn a_read_that_describes_nothing_is_refused() {
        let refused = read(&test_plan(), false, false).0.unwrap_err();
        crate::error::assert_coded(&refused, "RIVET_INTERNAL_SOURCE_INVARIANT", 6);
    }

    /// A window over one cursor column tells the types where the server describes it as the statement itself; an added column, a clock bound or another engine does not.
    #[test]
    fn a_window_over_one_cursor_column_tells_its_types_where_the_server_does() {
        let mut plan = test_plan();
        let cursor = |mode, settle| {
            ExtractionStrategy::Incremental(IncrementalCursorPlan {
                primary_column: "id".into(),
                fallback_column: None,
                mode,
                settle,
            })
        };
        let settle = SettlePlan {
            column: None,
            after_secs: 1,
        };
        let single = IncrementalCursorMode::SingleColumn;
        for (source, mode, settle, tells) in [
            (SourceType::Postgres, single, None, true),
            (SourceType::Postgres, single, Some(settle), false),
            (
                SourceType::Postgres,
                IncrementalCursorMode::Coalesce,
                None,
                false,
            ),
            (SourceType::Mysql, single, None, true),
            (SourceType::Mssql, single, None, true),
            (SourceType::Oracle, single, None, true),
        ] {
            plan.source.source_type = source;
            plan.strategy = cursor(mode, settle);
            assert_eq!(read_tells_types(&plan), tells, "{source:?} {mode:?}");
        }
        plan.source.source_type = SourceType::Postgres;
        plan.strategy = cursor(single, None);
        plan.catalog_query = Some(crate::sql::Statement::in_test("own"));
        assert!(!read_tells_types(&plan), "a window over a window");
    }

    /// Only a full read of the export's own statement tells its types; a window over it and a paged read are asked about before.
    #[test]
    fn only_a_read_of_the_own_statement_tells_its_types() {
        let mut plan = test_plan();
        assert!(read_tells_types(&plan));
        plan.catalog_query = Some(crate::sql::Statement::in_test("own"));
        assert!(!read_tells_types(&plan));
        plan.catalog_query = None;
        plan.strategy = ExtractionStrategy::Keyset(KeysetPlan {
            key_column: "id".into(),
            chunk_size: 10,
            checkpoint: false,
            incremental: false,
            parallel: 0,
            key_rest: Vec::new(),
        });
        assert!(!read_tells_types(&plan));
    }
}
