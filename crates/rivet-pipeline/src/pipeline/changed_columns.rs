//! What became of the columns of a batch export that reads on from its stored progress: the rows it delivered before are not read again, so the run tells what they hold.

use crate::error::{Result, coded, codes};
use crate::journal::RunEvent;
use crate::manifest::{ColumnFill, ColumnRename};
use crate::pipeline::cdc::sink::Fills;
use crate::pipeline::column_moves::{Moves, surely_added};
use crate::pipeline::schema_drift;
use crate::pipeline::summary::RunSummary;
use crate::plan::ResolvedRunPlan;
use crate::plan::type_probe::{ReadAs, probe_mappings};
use crate::source::catalog::Filled;
use crate::source::cdc::value::RivetValue;
use crate::source::engine_interface::Engines;
use crate::sql::TableName;
use crate::state::{CatalogMark, SchemaColumn, StateStore};
use crate::types::TypeMapping;

/// What the rows delivered before this run hold under the columns it reads.
#[derive(Debug, Default, Clone)]
pub struct EarlierRows {
    /// The columns renamed since those rows were delivered.
    pub renamed: Vec<ColumnRename>,
    /// The columns added since, each with the one value those rows have at the source.
    pub filled: Vec<ColumnFill>,
    /// The columns of the run as the next one is judged by; `None` for an export without such rows.
    pub(super) columns: Option<Vec<SchemaColumn>>,
    /// Where the run asks again when the table changes while it reads.
    engines: Option<Engines>,
}

/// The table of `plan` when its run reads on from progress and so never again the rows it delivered.
fn table_read_on(plan: &ResolvedRunPlan) -> Option<TableName<'_>> {
    let table = plan.source_table.as_deref()?;
    (plan.strategy.continues_stored_cursor()
        && !seeded!("batch-columns-known-by-name-alone", true, false))
    .then(|| TableName::written(table))
}

/// The columns of `mappings` that reach a part, each with the number its catalog gives it.
pub(super) fn numbered_columns(mappings: &[TypeMapping]) -> Vec<SchemaColumn> {
    let mut columns = schema_drift::delivered_columns(mappings);
    for column in &mut columns {
        let of = mappings.iter().find(|m| m.column_name == column.name);
        column.mark = of.and_then(|m| m.number).map(CatalogMark::numbered);
    }
    columns
}

/// The interrupted run that the next one of `plan` continues, and whether any row was delivered before.
fn progress_of(state: &StateStore, plan: &ResolvedRunPlan) -> Result<(Option<String>, bool)> {
    let (export, source) = (&plan.export_name, plan.source.state_key());
    let open = state.cursors().get_resume_run_id(export, &source)?;
    let cursor = state.cursors().get(export, &source)?.last_cursor_value;
    let delivered = open.is_some() || cursor.is_some();
    Ok((open, delivered))
}

/// The columns recorded with the rows delivered before, the ones `open` has now, and what became of them; `None` when no such rows or columns are on record.
type Since = Option<(Vec<SchemaColumn>, Moves)>;

/// A run and the columns it opened with.
type Opened = (String, Vec<SchemaColumn>);

/// What became of the recorded columns of `plan`, or of those a run opened `within`, by `now`, refused when a name stands for another column than it did.
fn moves_since(
    plan: &ResolvedRunPlan,
    state: &StateStore,
    now: &[SchemaColumn],
    within: Option<Opened>,
) -> Result<Since> {
    let is_within = within.is_some();
    let (interrupted, delivered) = match &within {
        Some((run, _)) => (Some(run.clone()), true),
        None => progress_of(state, plan)?,
    };
    if !delivered {
        return Ok(None);
    }
    let baselines = schema_drift::baselines_of(plan);
    let opened = within.map(|(_, was)| was).map(Ok);
    let was = opened.or_else(|| baselines.effective(state, &plan.export_name).transpose());
    let Some(was) = was.transpose()? else {
        return Ok(None);
    };
    let moves = Moves::known_by(&was, now);
    if !moves.replaced.is_empty() {
        return Err(replaced_refusal(plan, &moves.replaced));
    }
    if let Some(run) = interrupted.filter(|_| !moves.renamed.is_empty()) {
        return Err(renamed_under_a_run(plan, (&run, is_within), &moves.renamed));
    }
    Ok(Some((was, moves)))
}

/// The refusal `run`, `check` and `plan` give when a name of the table `plan` reads on stands for another column than in the rows delivered before.
pub(super) fn refuse_replaced(
    plan: &ResolvedRunPlan,
    state: &StateStore,
    open: &[TypeMapping],
) -> Result<()> {
    match table_read_on(plan) {
        Some(_) => moves_since(plan, state, &numbered_columns(open), None).map(|_| ()),
        None => Ok(()),
    }
}

/// Settle what the rows delivered before the run of `plan` hold under the columns `open`, and keep it in `summary`; refused when a name stands for another column.
pub(super) fn settle(
    plan: &ResolvedRunPlan,
    state: &StateStore,
    engines: Engines,
    (open, within): (&[TypeMapping], Option<Opened>),
    summary: &mut RunSummary,
) -> Result<()> {
    let Some(table) = table_read_on(plan) else {
        return Ok(());
    };
    let columns = numbered_columns(open);
    let Some((was, moves)) = moves_since(plan, state, &columns, within)? else {
        summary.earlier_rows = EarlierRows {
            renamed: Vec::new(),
            filled: Vec::new(),
            columns: Some(columns),
            engines: Some(engines),
        };
        return Ok(());
    };
    warn_of_likely_renames(plan, &moves, summary);
    let mut told = Vec::new();
    if !moves.added.is_empty() && !seeded!("batch-added-column-left-null", true, false) {
        let mut source = engines.create_source(&plan.source)?;
        told = source.catalog().held_by_older_rows(table, &moves.added)?;
    }
    let proven = surely_added(&was, &columns);
    let held = values_of(plan, told, proven, summary);
    let rules = (engines.of)(plan.source.source_type).cdc_cell_rules();
    let renamed = moves.renamed.iter().map(|(from, to)| ColumnRename {
        from: from.clone(),
        to: to.clone(),
        parts_before: None,
    });
    summary.earlier_rows = EarlierRows {
        renamed: renamed.collect(),
        filled: Fills::of(open, held, rules, &Default::default())?.stated(),
        columns: Some(columns),
        engines: Some(engines),
    };
    for line in renamed_lines(plan, &summary.earlier_rows.renamed) {
        log::info!("{line}");
    }
    Ok(())
}

/// Settle a table that changed while the run read it: the pages read before hold the columns the run opened with, so what came since is told as if the change fell before the run; refused when those pages hold another column under a name.
pub(super) fn settle_within(
    plan: &ResolvedRunPlan,
    state: &StateStore,
    summary: &mut RunSummary,
) -> Result<()> {
    let opened = std::mem::take(&mut summary.earlier_rows);
    let (Some(was), Some(engines)) = (opened.columns, opened.engines) else {
        return Ok(());
    };
    let (read, query) = (ReadAs::by(plan), plan.typed_query());
    let mut source = engines.create_source(&plan.source)?;
    let now = probe_mappings(source.as_mut(), read, query, &plan.column_overrides)?;
    drop(source);
    let within = Some((summary.run_id.clone(), was));
    settle(plan, state, engines, (&now, within), summary)?;
    summary.earlier_rows.renamed = opened.renamed;
    summary.earlier_rows.filled.extend(opened.filled);
    Ok(())
}

/// The value the rows delivered before have in each column of `told`, the ones nobody can tell named in a warning: the server does not say, the columns are not `proven` to be new, or the export delivers another value than the source has.
fn values_of(
    plan: &ResolvedRunPlan,
    told: Vec<Filled>,
    proven: bool,
    summary: &mut RunSummary,
) -> Vec<(String, RivetValue)> {
    let sure = proven && !plan.source.columns_from_grants();
    let (mut held, mut unknown) = (Vec::new(), Vec::new());
    for Filled { column, value } in told {
        let as_it_is = sure && !plan.column_overrides.contains_key(&column);
        match value.filter(|_| as_it_is) {
            Some(value) => held.push((column, value)),
            None => unknown.push(column),
        }
    }
    warn_of_unknown_values(plan, &unknown, summary);
    held
}

/// Hold the columns the run read as the ones the next run is judged by, in their order and with their numbers; a run that wrote no part tells no load what changed, so it leaves the next one the columns it found.
pub(super) fn hold_for_the_next(
    plan: &ResolvedRunPlan,
    state: &StateStore,
    summary: &mut RunSummary,
) {
    let Some(columns) = summary.earlier_rows.columns.take() else {
        return;
    };
    let export = &plan.export_name;
    if summary.manifest_parts.is_empty() {
        return summary.pending_baselines.forget(export);
    }
    let held = summary.pending_baselines.in_force(state, export);
    let mut held = held.unwrap_or_default();
    let mut ordered = Vec::with_capacity(held.len());
    for column in columns {
        if let Some(at) = held.iter().position(|h| h.name == column.name) {
            let of_the_run = held.remove(at);
            ordered.push(SchemaColumn {
                data_type: of_the_run.data_type,
                ..column
            });
        }
    }
    ordered.extend(held);
    summary.pending_baselines.set(export, ordered);
}

/// The two ways out of a refusal over columns whose older rows are not read again.
fn ways_out(export: &str) -> String {
    format!(
        "If what those rows hold is right, `rivet state accept -c <config> --export {export}` \
         takes the columns as they are now and the next run goes on. Otherwise `rivet state reset \
         -c <config> --export {export}` makes the next run read the whole table again, and \
         `rivet load` replaces the rows by their key"
    )
}

/// The refusal of `columns` whose name another column had.
fn replaced_refusal(plan: &ResolvedRunPlan, columns: &[String]) -> anyhow::Error {
    let export = &plan.export_name;
    coded(
        codes::RUN_COLUMN_REPLACED,
        format!(
            "export '{export}': column(s) `{}` are not the ones the export read before: names were \
             exchanged, a column was dropped and added again, or (where the server numbers no \
             column) the columns were put in another order. This run reads only new rows, so the \
             rows delivered before would keep the values of the old column under the name. \
             No row of this run is loaded.\n  Hint: {}.",
            columns.join("`, `"),
            ways_out(export)
        ),
    )
}

/// The refusal of a rename under the interrupted `run`, or while it read the table (`within`): its parts may hold either name.
fn renamed_under_a_run(
    plan: &ResolvedRunPlan,
    (run, within): (&str, bool),
    renamed: &[(String, String)],
) -> anyhow::Error {
    let export = &plan.export_name;
    let told: Vec<String> = renamed
        .iter()
        .map(|(from, to)| format!("`{from}` is now `{to}`"))
        .collect();
    let told = told.join(", ");
    let message = if within {
        format!(
            "export '{export}': {told}, renamed while the run '{run}' read the table, so its \
             files hold one column under two names. The run is recorded failed and `rivet load` \
             does not read it.\n  Hint: run the export again: it reads the rows of this run under \
             the new name."
        )
    } else {
        format!(
            "export '{export}': {told}, and the interrupted run '{run}' has delivered a part of \
             the table already, so its files would hold one column under two names. Nothing was \
             read or written.\n  Hint: `rivet state reset -c <config> --export {export}` abandons \
             that run and makes the next one read the whole table again; or give the column its \
             old name back until the run is finished."
        )
    };
    coded(codes::RUN_COLUMN_REPLACED, message)
}

/// Log `message` and keep it in the journal of the run.
fn warn(plan: &ResolvedRunPlan, message: String, summary: &mut RunSummary) {
    log::warn!("export '{}': {message}", plan.export_name);
    summary.journal.record(RunEvent::Warning {
        context: "changed_columns".into(),
        message,
    });
}

/// Name both columns of each rename only their place tells of.
fn warn_of_likely_renames(plan: &ResolvedRunPlan, moves: &Moves, summary: &mut RunSummary) {
    for (from, to) in &moves.likely {
        let message = format!(
            "column `{to}` stands where `{from}` stood, with the same type. The server does not \
             tell a renamed column from a new one, so the rows delivered before keep their values \
             under `{from}` and hold NULL under `{to}`. If it was renamed, `rivet state reset -c \
             <config> --export {}` makes the next run read the whole table again",
            plan.export_name
        );
        warn(plan, message, summary);
    }
}

/// Name the added columns whose older rows stay NULL though the source may hold a value there.
fn warn_of_unknown_values(plan: &ResolvedRunPlan, unknown: &[String], summary: &mut RunSummary) {
    if unknown.is_empty() {
        return;
    }
    let message = format!(
        "new column(s) `{}` may hold a value in the rows delivered before (a default, an identity \
         or a generated value), and the server does not tell one value for all of them or this \
         login may not read it, so they stay NULL there. If that is wrong, `rivet state reset -c \
         <config> --export {}` makes the next run read the whole table again",
        unknown.join("`, `"),
        plan.export_name
    );
    warn(plan, message, summary);
}

/// The log line of each column `rivet load` gives a new name.
fn renamed_lines(plan: &ResolvedRunPlan, renamed: &[ColumnRename]) -> Vec<String> {
    let line = |ColumnRename { from, to, .. }: &ColumnRename| {
        format!(
            "export '{}': column `{from}` is now `{to}`; the manifest says so and `rivet load` \
             renames it in the warehouse",
            plan.export_name
        )
    };
    renamed.iter().map(line).collect()
}

/// Take the columns the export has now as the ones its delivered rows hold, on the operator's word: what was kept, `None` when no name stands for another column.
pub(super) fn accept(
    plan: &ResolvedRunPlan,
    state: &StateStore,
    engines: Engines,
) -> Result<Option<String>> {
    if table_read_on(plan).is_none() {
        return Ok(None);
    }
    let mut source = engines.create_source(&plan.source)?;
    let open = crate::plan::type_probe::probe_mappings(
        source.as_mut(),
        crate::plan::type_probe::ReadAs::by(plan),
        plan.typed_query(),
        &plan.column_overrides,
    )?;
    accept_columns(plan, state, &open)
}

/// [`accept`] for the columns `open`.
fn accept_columns(
    plan: &ResolvedRunPlan,
    state: &StateStore,
    open: &[TypeMapping],
) -> Result<Option<String>> {
    let baselines = schema_drift::baselines_of(plan);
    let export = &plan.export_name;
    let was = baselines.effective(state, export)?.unwrap_or_default();
    let now = numbered_columns(open);
    let Moves { replaced, .. } = Moves::known_by(&was, &now);
    if replaced.is_empty() {
        return Ok(None);
    }
    state
        .schemas()
        .store_schema(&baselines.stored_key(export), &now)?;
    Ok(Some(format!(
        "the export goes on with the column(s) `{}` as they are now, and every row delivered \
         before keeps what it holds, by `rivet state accept`",
        replaced.join("`, `")
    )))
}

#[cfg(test)]
mod tests {
    use crate::journal::RunEvent;
    use crate::manifest::ColumnRename;
    use crate::pipeline::TEST_ENGINES;
    use crate::pipeline::changed_columns::{
        EarlierRows, accept, accept_columns, hold_for_the_next, numbered_columns, refuse_replaced,
        renamed_lines, settle, settle_within, values_of,
    };
    use crate::pipeline::connecting_engine::Connecting;
    use crate::pipeline::schema_drift::baselines_of;
    use crate::pipeline::summary::RunSummary;
    use crate::plan::{ExtractionStrategy, IncrementalCursorPlan, ResolvedRunPlan};
    use crate::source::catalog::Filled;
    use crate::source::catalog::scripted::{ScriptedCatalog, ScriptedSource};
    use crate::source::cdc::value::RivetValue;
    use crate::source::engine_interface::Engines;
    use crate::state::{SchemaColumn, StateStore};
    use crate::types::{RivetType, SourceColumn, TypeMapping};

    /// An incremental export of the table `orders`.
    fn plan() -> ResolvedRunPlan {
        let mut plan = crate::plan::test_support::test_plan();
        plan.source_table = Some("orders".into());
        plan.strategy = ExtractionStrategy::Incremental(IncrementalCursorPlan {
            primary_column: "id".into(),
            fallback_column: None,
            mode: Default::default(),
            settle: None,
        });
        plan
    }

    /// Columns as (name, number); number 0 is a column of a server that gives none.
    fn open(of: &[(&str, i64)]) -> Vec<TypeMapping> {
        let column = |&(name, number): &(&str, i64)| TypeMapping {
            number: (number > 0).then_some(number),
            ..TypeMapping::from_source(
                &SourceColumn::simple(name, "bigint", true),
                RivetType::Int64,
            )
        };
        of.iter().map(column).collect()
    }

    /// The state of an export that delivered rows with the columns `of`.
    fn delivered(plan: &ResolvedRunPlan, of: &[(&str, i64)]) -> StateStore {
        let state = StateStore::open_in_memory().unwrap();
        state
            .cursors()
            .update_with_column(&plan.progress_key(), "5")
            .unwrap();
        let key = baselines_of(plan).stored_key(&plan.export_name);
        let columns = numbered_columns(&open(of));
        state.schemas().store_schema(&key, &columns).unwrap();
        state
    }

    /// What a run that opens with `now` settles of the rows delivered with `was`, and its warnings.
    fn settled(was: &[(&str, i64)], now: &[(&str, i64)]) -> crate::error::Result<RunSummary> {
        let plan = plan();
        let mut summary = RunSummary::new(&plan);
        let state = delivered(&plan, was);
        settle(
            &plan,
            &state,
            TEST_ENGINES,
            (&open(now), None),
            &mut summary,
        )?;
        Ok(summary)
    }

    fn warnings(summary: &RunSummary) -> Vec<&str> {
        let said = summary.journal.entries.iter();
        said.filter_map(|e| {
            let RunEvent::Warning { message, .. } = &e.event else {
                return None;
            };
            Some(message.as_str())
        })
        .collect()
    }

    fn names(columns: &[SchemaColumn]) -> Vec<&str> {
        columns.iter().map(|c| c.name.as_str()).collect()
    }

    /// Exchanged names stop the run and `check` by code with both ways out, by number and by order; an export that reads its table anew does not ask.
    #[test]
    fn a_replaced_column_is_refused_by_code() {
        for (was, now) in [
            (
                [("id", 1), ("a", 2), ("b", 3)],
                [("id", 1), ("b", 2), ("a", 3)],
            ),
            (
                [("id", 0), ("a", 0), ("b", 0)],
                [("id", 0), ("b", 0), ("a", 0)],
            ),
        ] {
            let plan = plan();
            let state = delivered(&plan, &was);
            let checked = refuse_replaced(&plan, &state, &open(&now)).unwrap_err();
            for err in [checked, settled(&was, &now).err().unwrap()] {
                crate::error::assert_coded(&err, "RIVET_RUN_COLUMN_REPLACED", 4);
                let said = format!("{err:#}");
                assert!(said.contains("state accept") && said.contains("state reset"));
                assert!(said.contains("column(s) `b`, `a` are not"), "{said}");
            }
            let full = ResolvedRunPlan {
                strategy: ExtractionStrategy::Snapshot,
                ..plan
            };
            refuse_replaced(&full, &state, &open(&now)).unwrap();
            let mut summary = RunSummary::new(&full);
            settle(
                &full,
                &state,
                TEST_ENGINES,
                (&open(&now), None),
                &mut summary,
            )
            .unwrap();
            assert!(summary.earlier_rows.columns.is_none());
        }
    }

    /// Without a delivered row nothing is judged: the run only keeps its columns for the next one.
    #[test]
    fn an_export_that_delivered_nothing_keeps_its_columns() {
        let plan = plan();
        let state = delivered(&plan, &[("id", 1), ("a", 2)]);
        let key = plan.progress_key();
        state
            .cursors()
            .reset(&key.export_name, &key.source)
            .unwrap();
        let mut summary = RunSummary::new(&plan);
        let now = open(&[("id", 1), ("a", 3)]);
        settle(&plan, &state, TEST_ENGINES, (&now, None), &mut summary).unwrap();
        let EarlierRows { columns, .. } = summary.earlier_rows;
        assert_eq!(names(&columns.unwrap()), ["id", "a"]);
    }

    /// A rename the numbers prove is stated for the load without a warning; one that only the order tells is a warning with both names.
    #[test]
    fn a_rename_is_stated_where_it_is_proven_and_warned_of_where_not() {
        let proven = settled(&[("id", 1), ("a", 2)], &[("id", 1), ("c", 2)]).unwrap();
        let [renamed] = &proven.earlier_rows.renamed[..] else {
            panic!("one rename: {:?}", proven.earlier_rows)
        };
        assert_eq!((renamed.from.as_str(), renamed.to.as_str()), ("a", "c"));
        assert!(warnings(&proven).is_empty());
        let likely = settled(&[("id", 0), ("a", 0)], &[("id", 0), ("c", 0)]).unwrap();
        assert!(likely.earlier_rows.renamed.is_empty());
        let said = warnings(&likely);
        assert_eq!(said.len(), 1);
        assert!(
            said[0].contains("column `c` stands where `a` stood"),
            "{said:?}"
        );
    }

    /// A rename while an interrupted run waits to be continued is refused: its parts hold the old name.
    #[test]
    fn a_rename_under_an_interrupted_run_is_refused() {
        let plan = plan();
        let state = delivered(&plan, &[("id", 1), ("a", 2)]);
        let key = plan.progress_key();
        state.cursors().set_resume_run_id(&key, "r1").unwrap();
        refuse_replaced(&plan, &state, &open(&[("id", 1), ("a", 2)])).unwrap();
        let err = refuse_replaced(&plan, &state, &open(&[("id", 1), ("c", 2)])).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_RUN_COLUMN_REPLACED", 4);
        assert!(format!("{err:#}").contains("`a` is now `c`, and the interrupted run 'r1'"));
    }

    /// The server is asked what older rows hold only when a column was added.
    #[test]
    fn only_an_added_column_asks_the_server() {
        let same: &[(&str, i64)] = &[("id", 1)];
        assert!(settled(same, same).is_ok());
        let asked = settled(same, &[("id", 1), ("d", 2)]).err().unwrap();
        assert!(format!("{asked:#}").contains("reads nothing"), "{asked:#}");
    }

    /// A told value is taken when the column is surely new and delivered as it is; every other one is named in a warning.
    #[test]
    fn a_value_nobody_can_tell_is_warned_of() {
        let told = || {
            let filled = |(column, value): (&str, Option<i64>)| Filled {
                column: column.into(),
                value: value.map(RivetValue::Int),
            };
            [("d", Some(7)), ("e", None)].map(filled).to_vec()
        };
        let held = |plan: &ResolvedRunPlan, proven| {
            let mut summary = RunSummary::new(plan);
            let held = values_of(plan, told(), proven, &mut summary);
            let held: Vec<String> = held.into_iter().map(|(column, _)| column).collect();
            (held, warnings(&summary).join("\n"))
        };
        let plain = plan();
        let (known, said) = held(&plain, true);
        assert_eq!(known, ["d"]);
        assert!(said.contains("new column(s) `e` may hold"), "{said}");
        let mut declared = plan();
        let of = [("d".to_string(), RivetType::Int32)];
        declared.column_overrides = of.into_iter().collect();
        let mut granted = plan();
        granted.source.columns_from = Some(crate::config::ColumnsFrom::Grants);
        for (plan, proven) in [(&plain, false), (&declared, true), (&granted, true)] {
            let (known, said) = held(plan, proven);
            assert!(known.is_empty() && said.contains("`d`, `e`"), "{said}");
        }
        let mut quiet = RunSummary::new(&plain);
        assert!(values_of(&plain, Vec::new(), true, &mut quiet).is_empty());
        assert!(warnings(&quiet).is_empty());
    }

    /// The next run is judged by the columns in the order and with the numbers this one read, and by the older ones when this one wrote no part.
    #[test]
    fn a_run_leaves_its_columns_to_the_next_only_with_a_part() {
        let plan = plan();
        let state = delivered(&plan, &[("id", 1), ("gone", 2)]);
        let now = open(&[("id", 1), ("n", 3)]);
        for wrote in [true, false] {
            let mut summary = RunSummary::new(&plan);
            summary.earlier_rows.columns = Some(numbered_columns(&now));
            let mut read = numbered_columns(&open(&[("n", 0), ("id", 0)]));
            read[0].data_type = "Utf8".into();
            summary.pending_baselines.set(&plan.export_name, read);
            if wrote {
                summary.manifest_parts.push(crate::manifest::ManifestPart {
                    part_id: 0,
                    path: "p0".into(),
                    rows: 1,
                    size_bytes: 1,
                    content_fingerprint: String::new(),
                    content_md5: String::new(),
                    status: crate::manifest::PartStatus::Committed,
                });
            }
            hold_for_the_next(&plan, &state, &mut summary);
            let held = summary
                .pending_baselines
                .in_force(&state, &plan.export_name);
            let held = held.unwrap();
            let want: &[&str] = if wrote { &["id", "n"] } else { &["id", "gone"] };
            assert_eq!(names(&held), want);
            if wrote {
                let number = held[1].mark.as_ref().map(|m| m.number);
                assert_eq!((held[1].data_type.as_str(), number), ("Utf8", Some(3)));
            }
        }
        let mut untouched = RunSummary::new(&plan);
        hold_for_the_next(&plan, &state, &mut untouched);
        let held = untouched
            .pending_baselines
            .in_force(&state, &plan.export_name);
        assert_eq!(names(&held.unwrap()), ["id", "gone"]);
    }

    /// `state accept` takes the columns as they are only when a name stands for another one, and the next run goes on.
    #[test]
    fn accepting_takes_the_columns_of_now() {
        let plan = plan();
        let was = [("id", 1), ("a", 2)];
        let state = delivered(&plan, &was);
        assert_eq!(accept_columns(&plan, &state, &open(&was)).unwrap(), None);
        let now = open(&[("id", 1), ("a", 3)]);
        let kept = accept_columns(&plan, &state, &now).unwrap().unwrap();
        assert!(kept.contains("column(s) `a` as they are now"), "{kept}");
        refuse_replaced(&plan, &state, &now).unwrap();
        assert_eq!(accept_columns(&plan, &state, &now).unwrap(), None);
    }

    /// A server whose table has the columns `id`, `a` with a new number, and the added `d`, which is 7 in every older row.
    const SERVER: Connecting = Connecting(|| {
        let catalog = ScriptedCatalog::default()
            .mapping(open(&[("id", 1), ("a", 3), ("d", 4)]))
            .filled(&[("d", Some(RivetValue::Int(7)))]);
        ScriptedSource::over(catalog)
    });
    const SERVED: Engines = Engines {
        of: |_| &SERVER,
        all: || &[&SERVER],
    };

    /// The operator's word is taken for the columns the server has now, and no server is asked for an export that reads its table anew.
    #[test]
    fn accepting_asks_the_server_for_the_columns_of_now() {
        let plan = plan();
        let state = delivered(&plan, &[("id", 1), ("a", 2)]);
        let kept = accept(&plan, &state, SERVED).unwrap().unwrap();
        assert!(kept.contains("column(s) `a` as they are now"), "{kept}");
        assert_eq!(accept(&plan, &state, SERVED).unwrap(), None);
        let full = ResolvedRunPlan {
            strategy: ExtractionStrategy::Snapshot,
            ..plan
        };
        assert_eq!(accept(&full, &state, TEST_ENGINES).unwrap(), None);
    }

    /// A table that changed while a run read it is asked for its columns again: an added one is stated with its value, in the order and under the numbers of the server, what was stated at the start stays, and another column under a name or a renamed one stops the run.
    #[test]
    fn a_change_within_a_run_is_settled_by_the_columns_of_now() {
        let plan = plan();
        let state = StateStore::open_in_memory().unwrap();
        let stated = || ColumnRename {
            from: "x".into(),
            to: "a".into(),
            parts_before: None,
        };
        let within = |was: &[(&str, i64)]| {
            let mut summary = RunSummary::new(&plan);
            summary.earlier_rows = EarlierRows {
                renamed: vec![stated()],
                columns: Some(numbered_columns(&open(was))),
                engines: Some(SERVED),
                ..EarlierRows::default()
            };
            settle_within(&plan, &state, &mut summary).map(|()| summary.earlier_rows)
        };
        let told = within(&[("id", 1), ("a", 3)]).unwrap();
        let now = numbered_columns(&open(&[("id", 1), ("a", 3), ("d", 4)]));
        assert_eq!(told.columns, Some(now));
        assert_eq!(told.filled.len(), 1, "{:?}", told.filled);
        assert_eq!(told.filled[0].column, "d");
        assert_eq!(told.renamed, [stated()]);

        let replaced = within(&[("id", 1), ("a", 2)]).unwrap_err();
        crate::error::assert_coded(&replaced, "RIVET_RUN_COLUMN_REPLACED", 4);
        assert!(format!("{replaced:#}").contains("No row of this run is loaded"));

        let renamed = within(&[("id", 1), ("b", 3)]).unwrap_err();
        crate::error::assert_coded(&renamed, "RIVET_RUN_COLUMN_REPLACED", 4);
        let said = format!("{renamed:#}");
        assert!(
            said.contains("`b` is now `a`, renamed while the run"),
            "{said}"
        );
        assert!(said.contains("run the export again"), "{said}");
    }

    /// The value the server tells for an added column is stated for the load.
    #[test]
    fn a_told_value_is_stated_for_the_load() {
        let plan = plan();
        let state = delivered(&plan, &[("id", 1), ("a", 3)]);
        let now = open(&[("id", 1), ("a", 3), ("d", 4)]);
        let mut summary = RunSummary::new(&plan);
        settle(&plan, &state, SERVED, (&now, None), &mut summary).unwrap();
        let [stated] = &summary.earlier_rows.filled[..] else {
            panic!("one value: {:?}", summary.earlier_rows)
        };
        let value = (stated.column.as_str(), &stated.value);
        assert_eq!(value, ("d", &crate::types::FillValue::Text("7".into())));
    }

    /// The log names both names of a column the load renames.
    #[test]
    fn a_stated_rename_is_told_by_both_names() {
        let renamed = settled(&[("id", 1), ("a", 2)], &[("id", 1), ("c", 2)]).unwrap();
        let lines = renamed_lines(&plan(), &renamed.earlier_rows.renamed);
        assert_eq!(lines.len(), 1);
        assert!(lines[0].contains("column `a` is now `c`"), "{lines:?}");
    }
}
