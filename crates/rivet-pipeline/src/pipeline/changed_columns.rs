//! What became of the columns of a batch export that reads on from its stored progress: the rows it delivered before are not read again, so the run tells what they hold.

use crate::error::{Result, coded, codes};
use crate::journal::RunEvent;
use crate::manifest::{ColumnFill, ColumnRename};
use crate::pipeline::cdc::sink::Fills;
use crate::pipeline::column_moves::{Moves, same_column, surely_added};
use crate::pipeline::job::meta_conn::MetaConn;
use crate::pipeline::schema_drift;
use crate::pipeline::summary::RunSummary;
use crate::plan::ResolvedRunPlan;
use crate::source::catalog::Filled;
use crate::source::cdc::value::RivetValue;
use crate::source::engine_interface::Engines;
use crate::sql::TableName;
use crate::state::{CatalogMark, PendingBaselines, SchemaColumn, StateStore};
use crate::types::TypeMapping;

/// What the rows delivered before this run hold under the columns it reads.
#[derive(Debug, Default, Clone)]
pub struct EarlierRows {
    /// The columns renamed since those rows were delivered.
    pub renamed: Vec<ColumnRename>,
    /// The columns added since, each with the one value those rows have at the source.
    pub filled: Vec<ColumnFill>,
    /// The columns of the run as the next one is judged by; `None` for an export without such rows.
    columns: Option<Vec<SchemaColumn>>,
    /// The columns those rows were delivered with that the run no longer reads under any name.
    gone: Vec<SchemaColumn>,
    /// The columns added since those rows were delivered, and whether each is surely new.
    added: (Vec<String>, bool),
}

/// The table of `plan` when its run reads on from progress and so never again the rows it delivered; `None` for a view, whose columns are made anew with it.
fn table_read_on(plan: &ResolvedRunPlan) -> Option<TableName<'_>> {
    let table = plan.source_table.as_deref()?;
    let is_a_view = plan.found_tables.iter().any(|t| t.number.is_none());
    (plan.strategy.continues_stored_cursor()
        && !seeded!("batch-view-compared-as-a-table", false, is_a_view)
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
    let source = plan.source.state_key();
    state.cursors().standing(&plan.export_name, &source)
}

/// Read what is on record for the export of `plan` once for the whole run; a record that cannot be read is told where it is needed.
pub(super) fn learn_recorded(plan: &ResolvedRunPlan, state: &StateStore, summary: &mut RunSummary) {
    if table_read_on(plan).is_none() {
        return;
    }
    let (held, export) = (&mut summary.pending_baselines, plan.export_name.as_str());
    if let Err(e) = held.learn(state, [export, &gone_key(export)]) {
        log::debug!("export '{export}': the recorded columns are asked for again: {e:#}");
    }
}

/// The columns recorded with the rows delivered before.
#[derive(Default)]
struct Recorded {
    /// The ones the newest of those rows were delivered with.
    last: Vec<SchemaColumn>,
    /// The ones only older rows were delivered with.
    gone: Vec<SchemaColumn>,
}

/// The key the columns of `export` that are gone from its table are recorded under.
fn gone_key(export: &str) -> String {
    format!("{export}#gone")
}

impl Recorded {
    /// What `baselines` and `state` hold for `export`, `None` without the columns of a delivered row.
    fn of(baselines: &PendingBaselines, state: &StateStore, export: &str) -> Result<Option<Self>> {
        let Some(last) = baselines.effective(state, export)? else {
            return Ok(None);
        };
        let gone = baselines.effective(state, &gone_key(export))?;
        let gone = gone.filter(|_| !seeded!("batch-gone-column-forgotten", true, false));
        Ok(Some(Self {
            last,
            gone: gone.unwrap_or_default(),
        }))
    }

    /// What became of the columns by `now`; a name a gone column had and another one has now is replaced too.
    fn moves(&self, now: &[SchemaColumn]) -> Moves {
        let mut moves = Moves::known_by(&self.last, now);
        let returned = now.iter().filter(|c| {
            let held = self.gone.iter().find(|g| g.name == c.name);
            held.is_some_and(|g| !same_column(g, c)) && !self.last.iter().any(|w| w.name == c.name)
        });
        moves.replaced.extend(returned.map(|c| c.name.clone()));
        moves
    }

    /// The recorded columns whose names nothing has `now`, without the ones `moves` carries on: renamed for sure, or spelled in other letter case in their place.
    fn gone_by(self, now: &[SchemaColumn], moves: &Moves) -> Vec<SchemaColumn> {
        let stays = |c: &SchemaColumn| !now.iter().any(|n| n.name == c.name);
        let recased = |(from, to): &&(String, String)| from.to_lowercase() == to.to_lowercase();
        let recased = moves.likely.iter().filter(recased);
        let carried: Vec<&String> = moves
            .renamed
            .iter()
            .chain(recased)
            .map(|(f, _)| f)
            .collect();
        let carried = |c: &SchemaColumn| carried.contains(&&c.name);
        let mut gone = self.gone;
        gone.retain(stays);
        for column in self.last {
            if stays(&column) && !carried(&column) && !gone.iter().any(|g| g.name == column.name) {
                gone.push(column);
            }
        }
        gone
    }
}

/// The columns recorded with the rows delivered before and what became of them; `None` when no such rows or columns are on record.
type Since = Option<(Recorded, Moves)>;

/// What became of the recorded columns of `plan` by `now`, refused when a name stands for another column than it did.
fn moves_since(
    plan: &ResolvedRunPlan,
    (baselines, state): (&PendingBaselines, &StateStore),
    now: &[SchemaColumn],
) -> Result<Since> {
    let Some(was) = Recorded::of(baselines, state, &plan.export_name)? else {
        return Ok(None);
    };
    let moves = was.moves(now);
    if moves == Moves::default() && was.gone.is_empty() {
        return Ok(Some((was, moves)));
    }
    let (interrupted, delivered) = progress_of(state, plan)?;
    if !delivered {
        return Ok(None);
    }
    if !moves.replaced.is_empty() {
        return Err(replaced_refusal(plan, &moves.replaced));
    }
    if let Some(run) = interrupted.filter(|_| !moves.renamed.is_empty()) {
        return Err(renamed_under_a_run(plan, &run, &moves.renamed));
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
        Some(_) => {
            let held = schema_drift::baselines_of(plan);
            moves_since(plan, (&held, state), &numbered_columns(open)).map(|_| ())
        }
        None => Ok(()),
    }
}

/// Record the columns `now` of a run that reads the whole table as the ones it is continued by when it stops halfway, where an earlier pass left others; this run is still compared with those.
fn start_over(
    plan: &ResolvedRunPlan,
    state: &StateStore,
    now: &[SchemaColumn],
    summary: &mut RunSummary,
) -> Result<()> {
    let (held, export) = (&mut summary.pending_baselines, &plan.export_name);
    let Some(was) = Recorded::of(held, state, export)? else {
        return Ok(());
    };
    if was.moves(now) == Moves::default() && was.gone.is_empty() {
        return Ok(());
    }
    record((held, state), export, now, &[])?;
    held.set(export, was.last);
    Ok(())
}

/// Store `now` as the columns the rows of `export` were delivered with, and `gone` as the ones only older rows were.
fn record(
    (baselines, state): (&mut PendingBaselines, &StateStore),
    export: &str,
    now: &[SchemaColumn],
    gone: &[SchemaColumn],
) -> Result<()> {
    baselines.store(state, export, now)?;
    baselines.store(state, &gone_key(export), gone)
}

/// Settle what the rows delivered before the run of `plan` hold under the columns `open`, and keep it in `summary`; refused when a name stands for another column.
pub(super) fn settle(
    plan: &ResolvedRunPlan,
    state: &StateStore,
    open: &[TypeMapping],
    summary: &mut RunSummary,
) -> Result<()> {
    if table_read_on(plan).is_none() {
        return Ok(());
    }
    let columns = numbered_columns(open);
    let Some((was, moves)) = moves_since(plan, (&summary.pending_baselines, state), &columns)?
    else {
        start_over(plan, state, &columns, summary)?;
        summary.earlier_rows = EarlierRows {
            columns: Some(columns),
            ..EarlierRows::default()
        };
        return Ok(());
    };
    warn_of_likely_renames(plan, &moves, summary);
    let renamed = moves.renamed.iter().map(|(from, to)| ColumnRename {
        from: from.clone(),
        to: to.clone(),
        parts_before: None,
    });
    summary.earlier_rows = EarlierRows {
        renamed: renamed.collect(),
        filled: Vec::new(),
        added: (moves.added.clone(), surely_added(&was.last, &columns)),
        gone: was.gone_by(&columns, &moves),
        columns: Some(columns),
    };
    for line in renamed_lines(plan, &summary.earlier_rows.renamed) {
        log::info!("{line}");
    }
    Ok(())
}

/// Ask the source of a run that wrote a part, over the connection the run holds, what the rows delivered before hold in the columns added since; a run without one leaves the question to the next.
pub(super) fn ask_of_added(
    plan: &ResolvedRunPlan,
    meta: &mut MetaConn<'_>,
    summary: &mut RunSummary,
) -> Result<()> {
    let (added, proven) = std::mem::take(&mut summary.earlier_rows.added);
    let wrote = !summary.manifest_parts.is_empty();
    let Some(table) = table_read_on(plan).filter(|_| wrote && !added.is_empty()) else {
        return Ok(());
    };
    let mut told = Vec::new();
    if !seeded!("batch-added-column-left-null", true, false) {
        told = (meta.require()?.catalog()).held_by_older_rows(table, &added)?;
    }
    let held = values_of(plan, told, proven, summary);
    let rules = (meta.engines().of)(plan.source.source_type).cdc_cell_rules();
    let open = summary.open_mappings.as_deref().unwrap_or_default();
    summary.earlier_rows.filled = Fills::of(open, held, rules, &Default::default())?.stated();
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
    let gone = std::mem::take(&mut summary.earlier_rows.gone);
    let on_record = summary.pending_baselines.in_force(state, &gone_key(export));
    if on_record.unwrap_or_default() != gone {
        summary.pending_baselines.set(&gone_key(export), gone);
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

/// The `partition_by` export the one of `plan` is a partition of.
fn partitioned(plan: &ResolvedRunPlan) -> Option<&str> {
    let (parent, label) = plan.export_name.rsplit_once("__")?;
    (plan.catalog_query.is_some() && crate::plan::partition::is_child_label(label))
        .then_some(parent)
}

/// The ways out of a refusal over columns whose older rows are not read again; the progress of a partition cannot be accepted.
fn ways_out(plan: &ResolvedRunPlan) -> String {
    let export = &plan.export_name;
    if let Some(parent) = partitioned(plan) {
        return format!(
            "`rivet state reset -c <config> --export {parent}` makes the next run read every \
             partition again, and `rivet load` replaces the rows by their key"
        );
    }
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
             Nothing was read or written.\n  Hint: {}.",
            columns.join("`, `"),
            ways_out(plan)
        ),
    )
}

/// The refusal of a rename under the interrupted `run`, whose parts may hold either name.
fn renamed_under_a_run(
    plan: &ResolvedRunPlan,
    run: &str,
    renamed: &[(String, String)],
) -> anyhow::Error {
    let export = &plan.export_name;
    let told: Vec<String> = renamed
        .iter()
        .map(|(from, to)| format!("`{from}` is now `{to}`"))
        .collect();
    coded(
        codes::RUN_COLUMN_REPLACED,
        format!(
            "export '{export}': {}, and the interrupted run '{run}' has delivered a part of the \
             table already, so its files would hold one column under two names. Nothing was read \
             or written.\n  Hint: `rivet state reset -c <config> --export {export}` abandons that \
             run and makes the next one read the whole table again; or give the column its old \
             name back until the run is finished.",
            told.join(", ")
        ),
    )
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
             tell a renamed column from a new one, so the rows delivered before hold NULL \
             under `{to}`. If it was renamed, `rivet state reset -c \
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
    let now = numbered_columns(open);
    let (mut held, export) = (schema_drift::baselines_of(plan), &plan.export_name);
    let was = Recorded::of(&held, state, export)?.unwrap_or_default();
    let moves = was.moves(&now);
    if moves.replaced.is_empty() {
        return Ok(None);
    }
    let gone = was.gone_by(&now, &moves);
    record((&mut held, state), export, &now, &gone)?;
    Ok(Some(format!(
        "the export goes on with the column(s) `{}` as they are now, and every row delivered \
         before keeps what it holds, by `rivet state accept`",
        moves.replaced.join("`, `")
    )))
}

#[cfg(test)]
mod tests {
    use crate::journal::RunEvent;
    use crate::pipeline::TEST_ENGINES;
    use crate::pipeline::changed_columns::{
        EarlierRows, accept, accept_columns, ask_of_added, gone_key, hold_for_the_next,
        learn_recorded, numbered_columns, refuse_replaced, renamed_lines, settle, values_of,
        ways_out,
    };
    use crate::pipeline::connecting_engine::Connecting;
    use crate::pipeline::job::meta_conn::MetaConn;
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
        settle(&plan, &state, &open(now), &mut summary)?;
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
            settle(&full, &state, &open(&now), &mut summary).unwrap();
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
        settle(&plan, &state, &now, &mut summary).unwrap();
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

    /// One part a run wrote.
    fn part() -> crate::manifest::ManifestPart {
        crate::manifest::ManifestPart {
            part_id: 0,
            path: "p0".into(),
            rows: 1,
            size_bytes: 1,
            content_fingerprint: String::new(),
            content_md5: String::new(),
            status: crate::manifest::PartStatus::Committed,
        }
    }

    /// The server is asked what older rows hold only when a column was added and the run wrote a part.
    #[test]
    fn only_an_added_column_of_a_run_with_a_part_asks_the_server() {
        let (same, more): (&[(&str, i64)], &[_]) = (&[("id", 1)], &[("id", 1), ("d", 2)]);
        for (now, wrote, asks) in [
            (same, true, false),
            (more, false, false),
            (more, true, true),
        ] {
            let mut summary = settled(same, now).unwrap();
            summary.manifest_parts.extend(wrote.then(part));
            let plan = plan();
            let asked = ask_of_added(&plan, &mut MetaConn::empty(&plan.source), &mut summary);
            let refused = asked.err().map(|e| format!("{e:#}"));
            assert_eq!(refused.is_some(), asks, "{refused:?}");
            assert!(refused.is_none_or(|said| said.contains("reads nothing")));
        }
    }

    /// The state after a run over `was` and then one with a part over each of `then`.
    fn delivered_through(
        plan: &ResolvedRunPlan,
        was: &[(&str, i64)],
        then: &[&[(&str, i64)]],
    ) -> StateStore {
        let state = delivered(plan, was);
        for now in then {
            let mut summary = RunSummary::new(plan);
            settle(plan, &state, &open(now), &mut summary).unwrap();
            summary.manifest_parts.push(part());
            let key = &plan.export_name;
            summary
                .pending_baselines
                .set(key, numbered_columns(&open(now)));
            hold_for_the_next(plan, &state, &mut summary);
            summary.pending_baselines.commit(&state);
        }
        state
    }

    /// A name that left the table in an earlier run and comes back is another column, told by its number or only by its name; the same column back, one carried on by a rename or spelled in other letter case, and one gone before the export was reset are not.
    #[test]
    fn a_name_that_comes_back_after_a_run_is_another_column() {
        let plan = plan();
        let refused = |state: &StateStore, now: &[(&str, i64)]| {
            let refused = refuse_replaced(&plan, state, &open(now)).err();
            refused.map(|e| {
                crate::error::assert_coded(&e, "RIVET_RUN_COLUMN_REPLACED", 4);
                format!("{e:#}")
            })
        };
        let two = [("id", 1), ("b", 2)];
        let dropped = delivered_through(&plan, &two, &[&[("id", 1)], &[("id", 1), ("n", 3)]]);
        let back = [("id", 1), ("n", 3), ("b", 4)];
        let said = refused(&dropped, &back).unwrap();
        assert!(said.contains("column(s) `b` are not"), "{said}");
        assert_eq!(refused(&dropped, &[("id", 1), ("b", 2), ("n", 3)]), None);
        let onto = refused(&dropped, &[("id", 1), ("b", 3)]).unwrap();
        assert!(onto.contains("column(s) `b` are not"), "{onto}");

        accept_columns(&plan, &dropped, &open(&back))
            .unwrap()
            .unwrap();
        assert_eq!(refused(&dropped, &back), None);

        let by_name = delivered_through(&plan, &[("id", 0), ("b", 0)], &[&[("id", 0), ("x", 0)]]);
        assert!(refused(&by_name, &[("id", 0), ("b", 0)]).is_some());
        let recased = delivered_through(&plan, &[("id", 0), ("b", 0)], &[&[("id", 0), ("B", 0)]]);
        assert_eq!(refused(&recased, &[("id", 0), ("b", 0)]), None);

        let renamed = delivered_through(&plan, &two, &[&[("id", 1), ("x", 2)]]);
        assert_eq!(refused(&renamed, &[("id", 1), ("x", 2), ("b", 3)]), None);
        assert_eq!(refused(&renamed, &two), None);

        let reset = delivered_through(&plan, &two, &[&[("id", 1)]]);
        let key = plan.progress_key();
        reset
            .cursors()
            .reset(&key.export_name, &key.source)
            .unwrap();
        let mut first = RunSummary::new(&plan);
        settle(&plan, &reset, &open(&[("id", 1)]), &mut first).unwrap();
        first.manifest_parts.push(part());
        hold_for_the_next(&plan, &reset, &mut first);
        first.pending_baselines.commit(&reset);
        reset.cursors().update_with_column(&key, "9").unwrap();
        assert_eq!(refused(&reset, &[("id", 1), ("b", 3)]), None);
    }

    /// A whole pass over other columns than the last one's, stopped halfway, is continued by the columns it began with, and is itself still compared with the earlier ones.
    #[test]
    fn a_whole_pass_stopped_halfway_goes_on_with_its_own_columns() {
        let plan = plan();
        let key = plan.progress_key();
        let now = open(&[("id", 1), ("b", 4), ("c", 5)]);
        let changed = open(&[("id", 1), ("b", 6), ("c", 5)]);
        let passes = |then: &[&[(&str, i64)]], earlier: &[&str]| {
            let state = delivered_through(&plan, &[("id", 1), ("b", 2), ("c", 3)], then);
            state
                .cursors()
                .reset(&key.export_name, &key.source)
                .unwrap();
            let mut first = RunSummary::new(&plan);
            settle(&plan, &state, &now, &mut first).unwrap();
            let before = first.pending_baselines.in_force(&state, &plan.export_name);
            assert_eq!(names(&before.unwrap()), earlier);
            state.cursors().set_resume_run_id(&key, "r1").unwrap();
            refuse_replaced(&plan, &state, &now).unwrap();
            assert!(refuse_replaced(&plan, &state, &changed).is_err());
        };
        passes(&[], &["id", "b", "c"]);
        passes(&[&[("id", 1), ("c", 3)]], &["id", "c"]);
    }

    /// What is on record is read once for a run that reads on, and not for one that reads its table anew.
    #[test]
    fn the_recorded_columns_are_read_once() {
        let full = ResolvedRunPlan {
            strategy: ExtractionStrategy::Snapshot,
            ..plan()
        };
        for (read_by, want) in [(plan(), "b"), (full, "x")] {
            let state = delivered(&plan(), &[("b", 2)]);
            let mut summary = RunSummary::new(&read_by);
            learn_recorded(&read_by, &state, &mut summary);
            let other = numbered_columns(&open(&[("x", 3)]));
            let mut held = baselines_of(&read_by);
            held.store(&state, &read_by.export_name, &other).unwrap();
            let read = summary
                .pending_baselines
                .in_force(&state, &read_by.export_name);
            assert_eq!(names(&read.unwrap()), [want]);
        }
    }

    /// Columns dropped one after another are all remembered, under a name of the export's own.
    #[test]
    fn every_column_gone_from_the_table_is_remembered() {
        let plan = plan();
        let was = [("id", 1), ("b", 2), ("c", 3)];
        let state = delivered_through(&plan, &was, &[&[("id", 1), ("c", 3)], &[("id", 1)]]);
        for back in ["b", "c"] {
            let now = open(&[("id", 1), (back, 4)]);
            assert!(refuse_replaced(&plan, &state, &now).is_err(), "{back}");
        }
        assert_eq!(gone_key("orders"), "orders#gone");
    }

    /// The columns of a view are made anew with it, so they are not compared, while the ones of a table the source found are.
    #[test]
    fn a_view_is_not_compared() {
        let plan = plan();
        let state = delivered(&plan, &[("id", 1), ("a", 2), ("b", 3)]);
        let now = open(&[("id", 1), ("b", 2), ("a", 3)]);
        let found = |number: Option<&str>| ResolvedRunPlan {
            found_tables: vec![crate::state::FoundTable::new(
                "s",
                None,
                "orders",
                number.map(Into::into),
            )],
            ..plan.clone()
        };
        refuse_replaced(&found(None), &state, &now).unwrap();
        assert!(refuse_replaced(&found(Some("7")), &state, &now).is_err());
    }

    /// The stop of a partition names only the reset of the export it belongs to, because its progress cannot be accepted.
    #[test]
    fn a_partition_is_only_told_to_reset_its_export() {
        let partition = ResolvedRunPlan {
            export_name: "orders__x__2026-01-01".into(),
            catalog_query: Some(crate::sql::Statement::in_test("SELECT * FROM orders")),
            ..plan()
        };
        let said = ways_out(&partition);
        assert!(
            said.contains("state reset -c <config> --export orders__x`"),
            "{said}"
        );
        assert!(!said.contains("accept"), "{said}");
        let plain = ResolvedRunPlan {
            catalog_query: None,
            ..partition
        };
        assert!(ways_out(&plain).contains("accept"));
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
                summary.manifest_parts.push(part());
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
        let mut upgraded = RunSummary::new(&plan);
        upgraded.earlier_rows.columns = Some(numbered_columns(&now));
        let mut stored = upgraded
            .pending_baselines
            .in_force(&state, &plan.export_name)
            .unwrap();
        stored[0].data_type = "Decimal128(10, 2)".into();
        let baselines = &mut upgraded.pending_baselines;
        baselines.relabel(&plan.export_name, stored.clone());
        baselines.set(&plan.export_name, numbered_columns(&now));
        hold_for_the_next(&plan, &state, &mut upgraded);
        upgraded.pending_baselines.commit(&state);
        let kept = crate::pipeline::schema_drift::baselines_of(&plan);
        let kept = kept.in_force(&state, &plan.export_name);
        assert_eq!(
            kept,
            Some(stored),
            "the types under today's names are stored"
        );
        let state = delivered(&plan, &[("id", 1), ("gone", 2)]);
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

    /// A server whose table has the columns `id`, `a` with a new number, and the added `d`.
    const SERVER: Connecting = Connecting(|| {
        let catalog = ScriptedCatalog::default().mapping(open(&[("id", 1), ("a", 3), ("d", 4)]));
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

    /// The value the server tells for an added column is stated for the load.
    #[test]
    fn a_told_value_is_stated_for_the_load() {
        let plan = plan();
        let state = delivered(&plan, &[("id", 1), ("a", 3)]);
        let now = open(&[("id", 1), ("a", 3), ("d", 4)]);
        let mut summary = RunSummary::new(&plan);
        settle(&plan, &state, &now, &mut summary).unwrap();
        summary.manifest_parts.push(part());
        summary.open_mappings = Some(now);
        let catalog = ScriptedCatalog::default().filled(&[("d", Some(RivetValue::Int(7)))]);
        let mut meta = MetaConn::holding(&plan.source, ScriptedSource::over(catalog));
        ask_of_added(&plan, &mut meta, &mut summary).unwrap();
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
