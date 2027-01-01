//! The date and timestamp range a warehouse holds, checked against staged Parquet footers before any write.

use anyhow::{Context, Result};
use parquet::file::metadata::ParquetMetaData;

use crate::destination::gcs::{GcsStore, Seen};
use crate::load::held_types::declared_key;
use crate::load::missing_tables::remedy;
use crate::load::part_lists::{self, ListColumn, UnheldNull};
use crate::load::partition_budget;
use crate::load::plan;
use crate::load::renamed::Renames;
use crate::load::target::ListShape;
use crate::types::target::{FileColumn, TargetColumnSpec, TemporalKind, ValueRange};

pub const FOOTER_READERS: usize = 8;

pub type Ranges = [(TemporalKind, ValueRange)];

/// Refuse a part holding a date or timestamp outside `ranges`, or one its footer cannot bound where the warehouse would store it silently.
pub fn refuse_outside_ranges(meta: &ParquetMetaData, uri: &str, ranges: &Ranges) -> Result<()> {
    let Some(out) = partition_budget::temporal_outside(meta, ranges) else {
        return Ok(());
    };
    let (column, range) = (&out.column, out.range);
    let (wh, name, span) = (range.warehouse, range.type_name, range.span());
    let nothing = range.nothing_done;
    match out.value {
        None => crate::rivet_bail!(
            crate::error::codes::LOAD_VALUE_OUT_OF_TARGET_RANGE,
            "{uri}: column `{column}` has no min/max statistics in the Parquet footer, so rivet \
             cannot check it against {wh} {name}'s range ({span}), \
             which {wh} enforces by {}; {nothing}. \
             Re-export the part with statistics enabled (rivet's writer keeps them), or cast \
             the column to text in the export's `query:`.",
            range.enforced
        ),
        Some(value) => crate::rivet_bail!(
            crate::error::codes::LOAD_VALUE_OUT_OF_TARGET_RANGE,
            "{uri}: column `{column}` holds {value}, outside {wh} {name}'s range \
             ({span}). {wh} would {}; {nothing}. Cast the column to text \
             in the export's `query:` to keep the value, or correct it at the source.",
            range.beyond
        ),
    }
}

/// `one` over the footer, and the object it was read from, of every part in `uris`, in order, `FOOTER_READERS` parts at a time.
pub fn map_footers<T: Send>(
    store: &GcsStore,
    uris: &[String],
    one: impl Fn(&str, &str, &ParquetMetaData, &Seen) -> Result<T> + Sync,
) -> Result<Vec<T>> {
    let read = |uri: &String| -> Result<T> {
        let (_, key) = crate::load::split_object_uri(uri)?;
        let (meta, seen) = partition_budget::read_footer(store, key)
            .with_context(|| format!("reading the footer of {uri}"))?;
        one(key, uri, &meta, &seen)
    };
    let mut out = Vec::with_capacity(uris.len());
    for wave in uris.chunks(FOOTER_READERS) {
        let done: Vec<Result<T>> = std::thread::scope(|scope| {
            let readers: Vec<_> = wave.iter().map(|uri| scope.spawn(|| read(uri))).collect();
            readers
                .into_iter()
                .map(|r| r.join().unwrap_or_else(|p| std::panic::resume_unwind(p)))
                .collect()
        });
        for r in done {
            out.push(r?);
        }
    }
    Ok(out)
}

/// How the list columns of a plan load: the form and the NULLs each takes, and the ways on a refusal names.
struct ListCheck<'p> {
    plan: &'p plan::LoadPlan,
    columns: Vec<(String, ListShape)>,
}

impl<'p> ListCheck<'p> {
    /// The columns of `specs` the warehouse of `plan` wants checked, under the names the files hold them by.
    fn of(plan: &'p plan::LoadPlan, specs: &[TargetColumnSpec]) -> Self {
        let warehouse = plan.targets.warehouse_of(&plan.load.target);
        let columns = specs.iter().filter_map(|spec| {
            let shape = warehouse.checked_list(&spec.target_type)?;
            let file = match &spec.read_from {
                None => plan::file_name(&plan.renames, &spec.column_name),
                Some(FileColumn::Named(held)) => held,
                Some(FileColumn::Absent) => return None,
            };
            Some((file.to_string(), shape))
        });
        Self {
            plan,
            columns: columns.collect(),
        }
    }

    /// The list columns of the part, each with what its warehouse column takes.
    fn listed(&self, meta: &ParquetMetaData) -> Vec<ListColumn> {
        let strict = |name: &str| {
            let mut columns = self.columns.iter();
            columns.any(|(c, s)| plan::same_column(c, name) && !s.holds_null)
        };
        part_lists::list_columns(meta)
            .into_iter()
            .map(|name| ListColumn {
                holds_null: !strict(&name),
                name,
            })
            .collect()
    }

    /// The ways on from a part this load cannot take, after `choice`.
    fn again(&self, choice: &str) -> String {
        let (plan, table) = (self.plan, &self.plan.table);
        format!(
            "Nothing was written. {choice}, drop `{table}__changes` and `{table}` where they \
             exist, and deliver the whole table again: {}",
            remedy(plan.mode, &plan.export_name)
        )
    }

    /// Refuse a part whose list was written in the other form than its column is declared in.
    fn refuse_the_other_form(&self, meta: &ParquetMetaData, uri: &str) -> Result<()> {
        if seeded!("list-parts-of-two-forms-mix", true, false) {
            return Ok(());
        }
        let other = self.columns.iter().find(|(column, shape)| {
            part_lists::element_name(meta, column).is_some_and(|held| held != shape.element)
        });
        let Some((column, _)) = other else {
            return Ok(());
        };
        crate::rivet_bail!(
            crate::error::codes::LOAD_TARGET_OBJECT_CONFLICT,
            "{uri}: the list `{column}` was exported before its `list` declaration under \
             `columns:` was added or taken out, and one column cannot hold both forms. {}",
            self.again("Keep the declaration you want")
        )
    }

    /// Refuse a part holding a list in the other form, or a NULL its column cannot keep.
    fn refuse_unholdable(
        &self,
        store: &GcsStore,
        key: &str,
        uri: &str,
        meta: &ParquetMetaData,
    ) -> Result<()> {
        self.refuse_the_other_form(meta, uri)?;
        let cdc = self.plan.mode == plan::LoadMode::Cdc;
        match refuse_null_lists(store, key, uri, meta, &self.listed(meta), cdc)? {
            None => Ok(()),
            Some(column) => crate::rivet_bail!(
                crate::error::codes::LOAD_VALUE_OUT_OF_TARGET_RANGE,
                "{uri}: column `{column}` holds a NULL element, and it is declared `list`: the \
                 plain array it loads as cannot hold one. {}",
                self.again(&format!(
                    "Take `{key}: list` out of `columns:` (the default form keeps the NULL) or \
                     declare `{key}: text`",
                    key = declared_key(self.plan, column)
                ))
            ),
        }
    }
}

/// Refuse a load when a part of `uris` holds a date or timestamp outside the warehouse's range, or a list its warehouse column cannot keep as it is.
pub fn refuse_unholdable_parts(
    store: &GcsStore,
    plan: &plan::LoadPlan,
    renames: &Renames,
    uris: &[String],
) -> Result<()> {
    let warehouse = plan.targets.warehouse_of(&plan.load.target);
    let ranges = match plan.specs.iter().any(holds_temporal)
        && !seeded!("bq-load-skips-range-guard", true, false)
    {
        true => warehouse.orchestrated_ranges(),
        false => &[],
    };
    let skips_lists = seeded!("bigquery-null-array-loads-as-empty", true, false);
    for group in renames.groups(&plan.specs, uris)? {
        let lists = ListCheck::of(plan, &group.specs);
        let skips_lists = skips_lists || lists.columns.is_empty();
        if ranges.is_empty() && skips_lists {
            continue;
        }
        map_footers(store, &group.uris, |key, uri, meta, _| {
            refuse_outside_ranges(meta, uri, ranges)?;
            match skips_lists {
                true => Ok(()),
                false => lists.refuse_unholdable(store, key, uri, meta),
            }
        })
        .with_context(|| format!("export `{}`", plan.export_name))?;
    }
    Ok(())
}

/// Refuse a part holding a NULL list, which a BigQuery REPEATED field cannot keep and would load as `[]`, before any write; else the first of `columns` holding a NULL element it cannot keep.
pub fn refuse_null_lists<'c>(
    store: &GcsStore,
    key: &str,
    uri: &str,
    meta: &ParquetMetaData,
    columns: &'c [ListColumn],
    cdc: bool,
) -> Result<Option<&'c str>> {
    match part_lists::first_unheld_null(store, key, meta, columns, cdc)? {
        None => Ok(None),
        Some((column, UnheldNull::Element)) => {
            Ok(seeded!("plain-list-null-element-unchecked", false, true).then_some(column))
        }
        Some((column, UnheldNull::List)) => crate::rivet_bail!(
            crate::error::codes::LOAD_VALUE_OUT_OF_TARGET_RANGE,
            "{uri}: column `{column}` holds a NULL list, and a BigQuery REPEATED field cannot be NULL: it would load as [], the same value as an empty list. Nothing was written. {}",
            part_lists::null_list_remedy(column, cdc)
        ),
    }
}

/// A column the warehouse declares as a date or a timestamp, or a list of them.
pub fn holds_temporal(spec: &crate::types::target::TargetColumnSpec) -> bool {
    use crate::types::target::TargetType;
    match &spec.target_type {
        TargetType::BigQuery(t) => t.is_temporal(),
        TargetType::Snowflake(_)
        | TargetType::ClickHouse(_)
        | TargetType::DuckDb(_)
        | TargetType::Iceberg(_)
        | TargetType::Unmapped => false,
    }
}
