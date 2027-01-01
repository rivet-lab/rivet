//! **Layer: Execution** — a stored cursor past every row its source holds: the table was emptied, refilled or lost its newest rows.

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;

use crate::config::SourceType;
use crate::error::Result;
use crate::pipeline::keyset;
use crate::pipeline::sink;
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
            let read = sink::extract_last_cursor_value;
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
    if let ExtractionStrategy::Keyset(kp) = &plan.strategy {
        return kp.incremental.then(|| keyset::pages::key_plan_of(kp));
    }
    if let ExtractionStrategy::Incremental(p) = &plan.strategy {
        return Some(p.clone());
    }
    None
}

/// The one table a filtered `query:` reads, asked for its cursor columns alone; `None` when it reads more than one.
fn whole_table(plan: &ResolvedRunPlan, cursor: &IncrementalCursorPlan) -> Option<Place> {
    if crate::sql::strip_select_star_from(&plan.base_query).is_some() {
        return None;
    }
    let engine = plan.sql_engine().ok()?;
    let [name] = crate::sql::relations_read(&crate::sql::shared_text(engine, &plan.base_query))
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
    crate::source::read_export(src, &request, &mut sink)?;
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
        Some(newest) if plan.catalog_query.is_some() => (
            format!("the newest row {place} holds is at `{newest}`"),
            "The progress of a partition cannot be moved back".to_string(),
        ),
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
    let stored = state.cursors().get(&key.export_name, &key.source)?;
    let compared = plan
        .strategy
        .needs_cursor_state()
        .then_some(&stored)
        .filter(|_| seeded!("check-uncodes-an-incomparable-cursor", false, true));
    let was = behind(src, plan, &stored).map_err(|e| {
        crate::pipeline::unit_driver::refuse_an_incomparable_cursor(e, compared, plan)
    })?;
    refuse_when_behind(plan, was)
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
    accepted_newest_row(
        state,
        plan,
        key,
        engines.create_source(&plan.source)?.as_mut(),
    )
}

/// [`accept_the_newest_row`] on the connection `src`.
fn accepted_newest_row(
    state: &StateStore,
    plan: &ResolvedRunPlan,
    key: &ProgressKey,
    src: &mut dyn Source,
) -> Result<Option<String>> {
    let stored = state.cursors().get(&key.export_name, &key.source)?;
    let Some(was) = behind(src, plan, &stored)? else {
        return Ok(None);
    };
    let Some(newest) = &was.newest else {
        return Err(past_source_error(plan, &was));
    };
    state.cursors().update_with_column(key, newest)?;
    Ok(Some(format!(
        "cursor `{}`, past every row the source holds, is moved back to its newest row `{newest}` \
         by `rivet state accept`; the rows up to it are not delivered",
        was.stored
    )))
}

#[cfg(test)]
mod tests {
    use crate::pipeline::refilled::{
        accepted_newest_row, behind, cursor_plan, refuse_progress_past_the_source,
        refuse_when_behind, whole_table,
    };
    use crate::plan::{ExtractionStrategy, IncrementalCursorPlan, ResolvedRunPlan};
    use crate::source::CursorEdge;
    use crate::source::catalog::scripted::ScriptedSource;
    use crate::state::StateStore;
    use crate::types::CursorState;
    use arrow::array::Int64Array;
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use std::sync::Arc;

    const TABLE: &str = "SELECT * FROM orders";
    const FILTERED: &str = "SELECT * FROM orders WHERE open = 1";
    const JOINED: &str = "SELECT a.* FROM orders a JOIN items b ON a.id = b.id";

    fn plan(query: &str) -> ResolvedRunPlan {
        let mut plan = crate::plan::test_support::test_plan();
        plan.export_name = "orders".into();
        plan.base_query = query.into();
        plan.strategy = ExtractionStrategy::Incremental(IncrementalCursorPlan {
            primary_column: "id".into(),
            fallback_column: None,
            mode: Default::default(),
            settle: None,
        });
        plan
    }

    /// A source whose export's own query reads the ids `own` and whose table holds the ids `whole`; `None` when the table has no such column.
    fn source(own: &'static [i64], whole: Option<&'static [i64]>) -> ScriptedSource {
        ScriptedSource::default().export_with(move |request, sink| {
            let ids = if request.query.starts_with("SELECT \"id\" FROM") {
                whole.ok_or_else(|| test_anyhow!("no such column"))?
            } else {
                own
            };
            let newest = ids.iter().copied().max();
            let found = match request.edge.expect("only edges are read") {
                CursorEdge::Newest => {
                    assert!(request.cursor.is_none(), "the newest row has no floor");
                    newest
                }
                CursorEdge::AtOrPastCursor => {
                    let stored = request.cursor.and_then(|c| c.last_cursor_value.as_deref());
                    let stored: i64 = stored
                        .expect("a stored cursor")
                        .parse()
                        .map_err(anyhow::Error::uncoded)?;
                    newest.filter(|id| *id >= stored)
                }
            };
            let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
            sink.on_schema(schema.clone())?;
            if let Some(id) = found {
                let ids = Arc::new(Int64Array::from(vec![id]));
                sink.on_batch(
                    &RecordBatch::try_new(schema, vec![ids]).map_err(anyhow::Error::uncoded)?,
                )?;
            }
            Ok(())
        })
    }

    fn stored(at: Option<&str>) -> CursorState {
        CursorState {
            export_name: "orders".into(),
            last_cursor_value: at.map(str::to_string),
            last_run_at: None,
            cursor_column: Some("id".into()),
        }
    }

    /// The refusal over `source` at cursor 10, checked for its code and exit; `None` when the run goes on.
    fn said(plan: &ResolvedRunPlan, mut source: ScriptedSource) -> Option<String> {
        let is = behind(&mut source, plan, &stored(Some("10"))).unwrap();
        let e = refuse_when_behind(plan, is).err()?;
        assert_eq!(
            crate::error::error_code(&e),
            Some("RIVET_STATE_CURSOR_PAST_SOURCE")
        );
        assert_eq!(crate::error::classify_exit(&e), 5);
        Some(format!("{e:#}"))
    }

    /// A row at the cursor or past it lets the run end up to date; none refuses it, with the newest row and the way on that fits.
    #[test]
    fn a_source_with_no_row_at_or_past_the_cursor_is_refused() {
        let table = plan(TABLE);
        assert_eq!(said(&table, source(&[1, 10], None)), None, "at the cursor");
        assert_eq!(said(&table, source(&[1, 11], None)), None, "past it");
        let below = said(&table, source(&[1, 6], None)).expect("refilled below");
        assert!(
            below.contains("its table `orders` holds is at `6`")
                && below.contains("moves the cursor back to `6`")
                && below.contains("REPLACES the rows in the warehouse"),
            "{below}"
        );
        let empty = said(&table, source(&[], None)).expect("emptied");
        assert!(
            empty.contains("its table `orders` holds no row") && !empty.contains("state accept"),
            "{empty}"
        );
        let mut partition = plan(TABLE);
        partition.catalog_query = Some(TABLE.into());
        let part = said(&partition, source(&[6], None)).expect("a partition");
        assert!(
            part.contains("at `6`") && !part.contains("state accept"),
            "{part}"
        );
    }

    /// A question the source refuses ends by the code `rivet check` gives a refused statement.
    #[test]
    fn a_refused_question_carries_the_query_code() {
        let mut refusing =
            ScriptedSource::default().export_with(|_, _| Err(test_anyhow!("no such column")));
        let e = behind(&mut refusing, &plan(TABLE), &stored(Some("10")))
            .err()
            .expect("refused");
        assert_eq!(
            crate::error::error_code(&e),
            Some("RIVET_SOURCE_QUERY_FAILED")
        );
    }

    /// A filter that hides the newest row is not a refill: the whole table is asked, and where it cannot be only an older row of the query itself refuses.
    #[test]
    fn a_row_a_filter_hides_is_not_a_missing_one() {
        let filtered = plan(FILTERED);
        assert_eq!(said(&filtered, source(&[1], Some(&[1, 10]))), None);
        assert_eq!(said(&filtered, source(&[], Some(&[10]))), None);
        let gone = said(&filtered, source(&[], Some(&[7]))).expect("gone from the table");
        assert!(
            gone.contains("its table `orders` holds is at `7`"),
            "{gone}"
        );
        assert!(said(&filtered, source(&[], Some(&[]))).is_some(), "emptied");
        for query in [FILTERED, JOINED] {
            let unknown = plan(query);
            assert_eq!(said(&unknown, source(&[], None)), None, "{query}");
            let older = said(&unknown, source(&[3], None)).expect(query);
            assert!(older.contains("its query holds is at `3`"), "{older}");
        }
    }

    /// Nothing is asked of a source by an export that continues from no cursor.
    #[test]
    fn an_export_without_a_stored_cursor_is_not_asked() {
        let mut nothing = ScriptedSource::default();
        let first = behind(&mut nothing, &plan(TABLE), &stored(None)).unwrap();
        assert!(first.is_none(), "a first run");
        let mut full = plan(TABLE);
        full.strategy = ExtractionStrategy::Snapshot;
        let is = behind(&mut nothing, &full, &stored(Some("10"))).unwrap();
        assert!(is.is_none(), "a full export");
        let state = StateStore::open_in_memory().unwrap();
        assert!(refuse_progress_past_the_source(&state, &full, &mut nothing).is_ok());
        for (incremental, asked) in [(true, true), (false, false)] {
            full.strategy = ExtractionStrategy::Keyset(crate::plan::KeysetPlan {
                key_column: "id".into(),
                chunk_size: 10,
                checkpoint: true,
                incremental,
                parallel: 0,
                key_rest: Vec::new(),
            });
            assert_eq!(cursor_plan(&full).is_some(), asked);
        }
    }

    /// `check` and `plan` read the cursor from the state and refuse as the run does.
    #[test]
    fn a_command_refuses_the_progress_the_state_holds() {
        let (state, plan) = (StateStore::open_in_memory().unwrap(), plan(TABLE));
        let ask = |ids| refuse_progress_past_the_source(&state, &plan, &mut source(ids, None));
        assert!(ask(&[6]).is_ok(), "no progress yet");
        let key = plan.progress_key();
        state.cursors().update_with_column(&key, "10").unwrap();
        assert!(ask(&[10]).is_ok());
        assert!(ask(&[6]).is_err());
    }

    /// `state accept` stores the newest row left, once, and nothing over an empty source.
    #[test]
    fn accept_moves_the_cursor_back_to_the_newest_row() {
        let (state, plan) = (StateStore::open_in_memory().unwrap(), plan(TABLE));
        let key = plan.progress_key();
        state.cursors().update_with_column(&key, "10").unwrap();
        let at = || {
            state
                .cursors()
                .get(&key.export_name, &key.source)
                .unwrap()
                .last_cursor_value
        };
        let accept = |ids| accepted_newest_row(&state, &plan, &key, &mut source(ids, None));
        assert!(accept(&[]).is_err());
        assert!(accept(&[10]).unwrap().is_none());
        assert_eq!(at().as_deref(), Some("10"), "nothing changed");
        let done = accept(&[6]).unwrap().expect("moved back");
        assert!(
            done.contains("cursor `10`") && done.contains("newest row `6`"),
            "{done}"
        );
        assert_eq!(at().as_deref(), Some("6"));
        assert!(accept(&[6]).unwrap().is_none(), "once");
    }

    /// The table of a one-table query is asked for each column the cursor walks once, under the name the query wrote.
    #[test]
    fn the_whole_table_is_asked_for_the_cursor_columns() {
        let mut walks = cursor_plan(&plan(FILTERED)).unwrap();
        walks.fallback_column = Some("made".into());
        walks.settle = Some(crate::source::cursor_plan::SettlePlan {
            column: Some("id".into()),
            after_secs: 1,
        });
        let asked = |query| whole_table(&plan(query), &walks).map(|p| p.query);
        assert_eq!(
            asked("SELECT * FROM s.\"Big\" WHERE x = 1").as_deref(),
            Some("SELECT \"id\", \"made\" FROM s.\"Big\"")
        );
        assert_eq!(asked(TABLE), None, "read whole already");
        assert_eq!(asked(JOINED), None, "two tables");
        assert_eq!(
            asked(r"SELECT id, E'it\'s from low w' FROM t WHERE x = 1").as_deref(),
            Some("SELECT \"id\", \"made\" FROM t"),
            "a table named inside a string is not the one it reads"
        );
    }
}
