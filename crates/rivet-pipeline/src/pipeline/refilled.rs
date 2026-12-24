//! **Layer: Execution** — a stored cursor past every row its source holds: the table was emptied, refilled or lost its newest rows.

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;

use crate::config::SourceType;
use crate::error::Result;
use crate::plan::{ExtractionStrategy, IncrementalCursorPlan, ResolvedRunPlan};
use crate::source::engine_interface::Engines;
use crate::source::{BatchSink, CursorEdge, ExportRequest, Source};
use crate::state::{ProgressKey, StateStore};
use crate::types::CursorState;

/// Keeps the cursor value of the one row a [`CursorEdge`] read answers with.
struct EdgeSink<'a> {
    column: &'a str,
    source: SourceType,
    schema: Option<SchemaRef>,
    rows: usize,
    value: Option<String>,
}

impl BatchSink for EdgeSink<'_> {
    fn on_schema(&mut self, schema: SchemaRef) -> Result<()> {
        self.schema = Some(schema);
        Ok(())
    }

    fn on_batch(&mut self, batch: &RecordBatch) -> Result<()> {
        self.rows += batch.num_rows();
        if let Some(schema) = &self.schema {
            let read = super::sink::extract_last_cursor_value;
            self.value = read(batch, self.column, schema, self.source).or(self.value.take());
        }
        Ok(())
    }

    fn set_source_cursor(&mut self, token: String) {
        self.value = Some(token);
    }

    fn note_nulled(&mut self, _column: &str, _n: u64) {}
}

/// Where the rows a stored cursor walks are looked for.
struct Place {
    query: String,
    /// The table `query` reads whole; `None` for the export's own query, whose filter can hide a row that is still there.
    table: Option<String>,
}

/// The cursor a plan that continues from a stored one walks.
fn cursor_plan(plan: &ResolvedRunPlan) -> Option<IncrementalCursorPlan> {
    #[expect(clippy::wildcard_enum_match_arm)]
    match &plan.strategy {
        ExtractionStrategy::Incremental(p) => Some(p.clone()),
        ExtractionStrategy::Keyset(kp) if kp.incremental => Some(super::keyset::key_plan_of(kp)),
        _ => None,
    }
}

/// The one table a filtered `query:` reads, asked for its cursor columns alone; `None` when it reads more than one.
fn whole_table(plan: &ResolvedRunPlan, cursor: &IncrementalCursorPlan) -> Option<Place> {
    if crate::sql::strip_select_star_from(&plan.base_query).is_some() {
        return None;
    }
    let engine = plan.sql_engine().ok()?;
    let [name] = crate::sql::relations_read(&plan.base_query)
        .try_into()
        .ok()?;
    let written: Vec<String> = name
        .iter()
        .map(|part| {
            if part.quoted {
                crate::sql::quote_ident(engine, &part.name)
            } else {
                part.name.clone()
            }
        })
        .collect();
    let settle = cursor.settle.as_ref().and_then(|s| s.column.as_deref());
    let mut columns: Vec<String> = Vec::new();
    for column in [
        Some(cursor.primary_column.as_str()),
        cursor.fallback_column.as_deref(),
        settle,
    ]
    .into_iter()
    .flatten()
    {
        let column = crate::sql::quote_ident(engine, column);
        if !columns.contains(&column) {
            columns.push(column);
        }
    }
    let table = written.join(".");
    Some(Place {
        query: format!("SELECT {} FROM {table}", columns.join(", ")),
        table: Some(table),
    })
}

/// The rows of the export as its own query reads them.
fn own_rows(plan: &ResolvedRunPlan) -> Place {
    Place {
        query: plan.base_query.clone(),
        table: crate::sql::strip_select_star_from(&plan.base_query).map(str::to_string),
    }
}

/// The row of `place` at `edge`: its cursor value, inside `None` when there is no such row.
fn read_edge(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    walks: &IncrementalCursorPlan,
    place: &Place,
    (edge, stored): (CursorEdge, &CursorState),
) -> Result<Option<Option<String>>> {
    let mut sink = EdgeSink {
        column: walks.column_for_storage_extract(),
        source: plan.source.source_type,
        schema: None,
        rows: 0,
        value: None,
    };
    let request = ExportRequest::unwrapped(&place.query, &plan.tuning, &plan.column_overrides)
        .with_incremental(Some(walks))
        .with_cursor((edge == CursorEdge::AtOrPastCursor).then_some(stored))
        .with_edge(edge);
    src.export(&request, &mut sink)?;
    Ok((sink.rows > 0).then_some(sink.value))
}

/// What the source holds of an export whose stored cursor is past every row of it.
pub(super) struct Behind {
    stored: String,
    /// The newest cursor value there; `None` when it holds no row.
    newest: Option<String>,
    table: Option<String>,
}

/// How far behind `stored` the source is; `None` when it holds a row at or past it, or does not show whether it does.
pub(super) fn behind(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    stored: &CursorState,
) -> Result<Option<Behind>> {
    let (Some(walks), Some(value)) = (cursor_plan(plan), stored.last_cursor_value.clone()) else {
        return Ok(None);
    };
    let at = (CursorEdge::AtOrPastCursor, stored);
    let mut place = own_rows(plan);
    if read_edge(src, plan, &walks, &place, at)?.is_some() {
        return Ok(None);
    }
    if let Some(whole) = whole_table(plan, &walks) {
        match read_edge(src, plan, &walks, &whole, at) {
            Ok(Some(_)) => return Ok(None),
            Ok(None) => place = whole,
            Err(e) => log::debug!(
                "export '{}': its cursor is not a column of {:?}: {e:#}",
                plan.export_name,
                whole.table
            ),
        }
    }
    let newest = read_edge(src, plan, &walks, &place, (CursorEdge::Newest, stored))?;
    if newest.is_none() && place.table.is_none() {
        return Ok(None);
    }
    Ok(Some(Behind {
        stored: value,
        newest: newest.flatten(),
        table: place.table,
    }))
}

/// The refusal of `plan`'s export over a source that is `was` behind its stored cursor.
fn past_source_error(plan: &ResolvedRunPlan, was: &Behind) -> anyhow::Error {
    let (export, stored) = (&plan.export_name, &was.stored);
    let place = was.table.as_ref().map_or_else(
        || "its query".to_string(),
        |table| format!("its table `{table}`"),
    );
    let (holds, deleted) = match &was.newest {
        Some(newest) => (
            format!("the newest row {place} holds is at `{newest}`"),
            format!(
                "If only the newest rows were deleted, `rivet state accept -c <config> --export \
                 {export}` moves the cursor back to `{newest}` and the next run delivers what \
                 comes after it. If the table was refilled"
            ),
        ),
        None => (
            format!("{place} holds no row"),
            format!(
                "If its rows were deleted on purpose, there is nothing to deliver and a run goes \
                 on by itself once a row past `{stored}` is there. If the table is being refilled"
            ),
        ),
    };
    crate::error::coded(
        crate::error::codes::STATE_CURSOR_PAST_SOURCE,
        format!(
            "export '{export}': the stored cursor is `{stored}`, but {holds} — the table was \
             emptied, refilled or lost its newest rows, and a run would never deliver a row below \
             the cursor; nothing was delivered and the cursor is kept.\n  \
             Hint: {deleted}, `rivet state reset -c <config> --export {export}` starts over with \
             a full pass, and a `rivet load` of it REPLACES the rows in the warehouse that have \
             the same key. To keep those, give the export another name, a destination and a \
             warehouse table of its own first."
        ),
    )
}

/// Refuse to call an export up to date when its source `is` behind its stored cursor.
pub(super) fn refuse_when_behind(plan: &ResolvedRunPlan, is: Option<Behind>) -> Result<()> {
    match is.filter(|_| seeded!("refilled-source-called-up-to-date", false, true)) {
        Some(was) => Err(past_source_error(plan, &was)),
        None => Ok(()),
    }
}

/// [`refuse_when_behind`] for a command that reads the progress of `plan` from `state`.
pub(super) fn refuse_progress_past_the_source(
    state: &StateStore,
    plan: &ResolvedRunPlan,
    src: &mut dyn Source,
) -> Result<()> {
    if cursor_plan(plan).is_none() {
        return Ok(());
    }
    let key = plan.progress_key();
    let stored = state.get(&key.export_name, &key.source)?;
    refuse_when_behind(plan, behind(src, plan, &stored)?)
}

/// Move the cursor stored under `key` back to the newest row the source holds, on the operator's word: what was done, `None` when the source is not behind it.
pub(super) fn accept_the_newest_row(
    state: &StateStore,
    plan: &ResolvedRunPlan,
    key: &ProgressKey,
    engines: Engines,
) -> Result<Option<String>> {
    if cursor_plan(plan).is_none() {
        return Ok(None);
    }
    let stored = state.get(&key.export_name, &key.source)?;
    let mut src = engines.create_source(&plan.source)?;
    let Some(was) = behind(src.as_mut(), plan, &stored)? else {
        return Ok(None);
    };
    let Some(newest) = &was.newest else {
        return Err(past_source_error(plan, &was));
    };
    state.update_with_column(key, newest)?;
    Ok(Some(format!(
        "cursor `{}`, past every row the source holds, is moved back to its newest row `{newest}` \
         by `rivet state accept`; the rows up to it are not delivered",
        was.stored
    )))
}
