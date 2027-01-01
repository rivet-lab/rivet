//! The warning for a warehouse table put back from an older copy: the newest row the last load wrote is not in it.

use crate::destination::gcs::GcsStore;
use crate::error::{Finding, findings};
use crate::load::ledger::target_of;
use crate::load::missing_tables::{delivers_the_whole_table, remedy};
use crate::load::orchestrate::is_baseline_leg;
use crate::load::part_pos::column_batches;
use crate::load::partition_budget::read_footer;
use crate::load::plan::{LoadMode, LoadPlan};
use crate::load::reconcile::resolve_parts;
use crate::load::target::Warehouse;
use crate::load::{ObjectKind, TargetLoader};
use crate::state::StateStore;
use crate::types::target::TargetType;
use anyhow::{OrCode as _, Result};
use arrow::array::{Array, ArrayRef, StringArray};
use arrow::datatypes::DataType;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use std::sync::Arc;

/// A run manifest under its bucket path.
type Keyed = (String, crate::manifest::RunManifest);

/// The column that carries a change's position in a change log.
const POSITION: &str = "__pos";

/// The value one column holds in the newest row a load wrote, as the staged file spells it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct LastRow {
    pub column: String,
    pub value: String,
}

/// The column a later row of `plan`'s export is told by, `None` where the loaded table keeps none.
fn told_by(plan: &LoadPlan) -> Option<&str> {
    match plan.mode {
        LoadMode::Full => None,
        LoadMode::Incremental => plan.cursor_column.as_deref(),
        LoadMode::Cdc => (!plan.layout.compacts()).then_some(POSITION),
    }
}

/// The run of `runs` whose rows are the newest, a baseline of a change stream left out.
fn newest_run(mode: LoadMode, runs: &[Keyed]) -> Option<&Keyed> {
    runs.iter()
        .filter(|(_, m)| m.row_count > 0 && !(mode == LoadMode::Cdc && is_baseline_leg(m)))
        .max_by(|a, b| a.1.started_at.cmp(&b.1.started_at))
}

/// The newest row `runs` bring and the run that brings it; `None` where it cannot be told.
pub(crate) fn newest_row(
    store: &GcsStore,
    plan: &LoadPlan,
    runs: &[Keyed],
) -> Option<(String, LastRow)> {
    let column = told_by(plan)?;
    let (key, manifest) = newest_run(plan.mode, runs)?;
    let part = resolve_parts(key, manifest).last()?;
    let value = last_value(store, &part, column).unwrap_or_else(|e| {
        log::debug!(target: "rivet::load::last_row", "{part}: no newest row read ({e:#})");
        None
    })?;
    let column = column.to_string();
    Some((manifest.run_id.clone(), LastRow { column, value }))
}

/// The value `column` holds in the last row of the part at `key`.
fn last_value(store: &GcsStore, key: &str, column: &str) -> Result<Option<String>> {
    let (footer, _) = read_footer(store, key)?;
    let Some(group) = footer.num_row_groups().checked_sub(1) else {
        return Ok(None);
    };
    let meta = ArrowReaderMetadata::try_new(Arc::new(footer), ArrowReaderOptions::new())
        .or_code(&crate::error::codes::LOAD_STAGING_OBJECT_UNSAFE)?;
    let mut last = None;
    for batch in column_batches(store, key, &meta, group, &[column])? {
        let batch = batch.or_code(&crate::error::codes::LOAD_STAGING_OBJECT_UNSAFE)?;
        last = batch.column_by_name(column).map(Arc::clone);
    }
    last.map_or(Ok(None), |values| text_of_last(&values))
}

/// The last value of `values` as text a warehouse reads back to the same value; `None` for NULL and for a type without such a text.
fn text_of_last(values: &ArrayRef) -> Result<Option<String>> {
    let Some(at) = values.len().checked_sub(1) else {
        return Ok(None);
    };
    let one = values.slice(at, 1);
    let ty = one.data_type();
    let one = if let DataType::Timestamp(unit, _) = ty {
        cast(&one, &DataType::Timestamp(*unit, None))?
    } else if ty.is_integer()
        || ty.is_decimal()
        || ty.is_string()
        || matches!(ty, DataType::Date32 | DataType::Date64)
    {
        one
    } else {
        return Ok(None);
    };
    let text = cast(&one, &DataType::Utf8)?;
    let text = text.as_any().downcast_ref::<StringArray>();
    Ok(text.and_then(|t| t.iter().flatten().next().map(str::to_string)))
}

/// `values` as `to`.
fn cast(values: &ArrayRef, to: &DataType) -> Result<ArrayRef> {
    arrow::compute::cast(values, to).or_code(&crate::error::codes::INTERNAL_LOAD_INVARIANT)
}

/// The type `column` has in the loaded tables of `plan`.
fn type_of(plan: &LoadPlan, warehouse: &dyn Warehouse, column: &str) -> Option<TargetType> {
    if column == POSITION {
        return Some(warehouse.meta_types().0);
    }
    let spec = plan.specs.iter().find(|s| s.column_name == column)?;
    Some(spec.target_type.clone())
}

/// The query that counts the rows of `fqtn` whose `column` equals the SQL string `text`; a text the warehouse cannot read as `ty` counts as one row, so it never reads as a loss.
pub fn rows_at_sql(
    warehouse: &dyn Warehouse,
    fqtn: &str,
    column: &str,
    (text, ty): (&str, &TargetType),
) -> Option<String> {
    let value = warehouse.parse_text(text, ty)?;
    Some(format!(
        "SELECT COUNT(*) + CASE WHEN {value} IS NULL THEN 1 ELSE 0 END AS N_ FROM {} WHERE {} = {value}",
        warehouse.quote_fqtn(fqtn),
        warehouse.quote_ident(column),
    ))
}

/// How much of a long value the warning shows.
const TOLD_CHARS: usize = 100;

/// The warning's text: the finding, what is missing, and both ways on.
fn older_copy_note(finding: Finding, fqtn: &str, row: &LastRow, plan: &LoadPlan) -> String {
    let again = remedy(plan.mode, &plan.export_name);
    let again = match plan.mode {
        LoadMode::Full | LoadMode::Incremental => again,
        LoadMode::Cdc => format!(
            "give the export `cdc.initial: snapshot` if it has neither that nor `cdc.backfill:`, \
             then {again}. With that baseline exported, empty `{fqtn}` (TRUNCATE TABLE) right \
             before that load"
        ),
    };
    let told: String = row.value.chars().take(TOLD_CHARS).collect();
    let cut = if told == row.value { "" } else { "…" };
    format!(
        "[{}] `{fqtn}` does not hold the newest row the last load wrote (`{}` = {told}{cut}): it was put \
         back from an older copy, or its newest rows were deleted. The rows loaded since that copy \
         are missing, and no load brings them again by itself. If that was not on purpose, {again}",
        finding.id, row.column,
    )
}

/// The warning for a table that lost the newest row of its last load, when `runs` do not deliver the whole table again.
pub fn older_copy(
    plan: &LoadPlan,
    state: Option<&StateStore>,
    loader: &dyn TargetLoader,
    runs: &[Keyed],
) -> Result<Option<String>> {
    let Some(state) = state.filter(|_| !delivers_the_whole_table(plan.mode, runs)) else {
        return Ok(None);
    };
    let target = target_of(loader, Some(state), &plan.table);
    let Some((row, loaded_at)) = state.loads().last_row(&target)? else {
        return Ok(None);
    };
    let row: LastRow =
        serde_json::from_str(&row).or_code(&crate::error::codes::STATE_BACKEND_FAILED)?;
    let Some(ty) = type_of(plan, loader.warehouse(), &row.column) else {
        return Ok(None);
    };
    let mut asked = None;
    for table in [plan.table.clone(), format!("{}__changes", plan.table)] {
        if loader.object_kind(&table)? != ObjectKind::Table {
            continue;
        }
        match loader.rows_at(&table, &row, &ty, &loaded_at)? {
            Some(0) => asked = Some(table),
            None | Some(_) => return Ok(None),
        }
    }
    Ok(asked
        .map(|table| older_copy_note(findings::LOAD_TABLE_OLDER, &loader.fqtn(&table), &row, plan)))
}

#[cfg(test)]
mod tests {
    use crate::load::last_row::text_of_last;
    use arrow::array::{
        ArrayRef, Date32Array, Decimal128Array, FixedSizeBinaryArray, Float64Array, Int64Array,
        StringArray, TimestampMicrosecondArray, TimestampNanosecondArray,
    };
    use std::sync::Arc;

    /// The last row speaks alone, every digit of a time is kept, a zone is told in UTC, and a NULL or a type without an exact text says nothing.
    #[test]
    fn the_last_row_is_told_by_its_exact_text() {
        let day: i64 = 1_704_067_200;
        let told = |values: ArrayRef| text_of_last(&values).unwrap();
        let micro = vec![0, day * 1_000_000 + 123_456];
        let nano = vec![day * 1_000_000_000 + 123_456_700];
        let uuid = FixedSizeBinaryArray::try_from_iter([[7_u8; 16]].into_iter()).unwrap();
        let cents = Decimal128Array::from(vec![305])
            .with_precision_and_scale(9, 1)
            .unwrap();
        let cases: [(ArrayRef, Option<&str>); 9] = [
            (Arc::new(Int64Array::from(vec![9, 3])), Some("3")),
            (Arc::new(Int64Array::from(vec![Some(9), None])), None),
            (
                Arc::new(StringArray::from(vec!["a'\\\"b"])),
                Some("a'\\\"b"),
            ),
            (Arc::new(cents), Some("30.5")),
            (
                Arc::new(Date32Array::from(vec![19_723])),
                Some("2024-01-01"),
            ),
            (
                Arc::new(TimestampMicrosecondArray::from(micro).with_timezone("+05:00")),
                Some("2024-01-01T00:00:00.123456"),
            ),
            (
                Arc::new(TimestampNanosecondArray::from(nano)),
                Some("2024-01-01T00:00:00.123456700"),
            ),
            (Arc::new(Float64Array::from(vec![0.1])), None),
            (Arc::new(uuid), None),
        ];
        for (values, text) in cases {
            let ty = values.data_type().clone();
            assert_eq!(told(values).as_deref(), text, "{ty}");
        }
        assert_eq!(told(Arc::new(Int64Array::from(Vec::<i64>::new()))), None);
    }
}
