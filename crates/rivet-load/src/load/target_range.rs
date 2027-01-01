//! The date and timestamp range a warehouse holds, checked against staged Parquet footers before any write.

use anyhow::{Context, Result};
use parquet::file::metadata::ParquetMetaData;

use crate::destination::gcs::{GcsStore, Seen};
use crate::load::part_lists;
use crate::load::partition_budget;
use crate::load::plan;
use crate::types::target::{TemporalKind, ValueRange};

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

/// Refuse a load when a part of `uris` holds a date or timestamp outside the warehouse's range, or a NULL list its table cannot hold.
pub(crate) fn refuse_unholdable_parts(
    store: &GcsStore,
    plan: &plan::LoadPlan,
    uris: &[String],
) -> Result<()> {
    let warehouse = plan.warehouse();
    let types = || plan.specs.iter().map(|s| &s.target_type);
    let ranges = types()
        .map(|t| warehouse.orchestrated_ranges(t))
        .find(|ranges| !ranges.is_empty() && !seeded!("bq-load-skips-range-guard", true, false))
        .unwrap_or_default();
    let list = types()
        .find_map(|t| warehouse.null_list_refusal(t))
        .filter(|_| !seeded!("bigquery-null-array-loads-as-empty", true, false));
    if ranges.is_empty() && list.is_none() {
        return Ok(());
    }
    let cdc = plan.mode == plan::LoadMode::Cdc;
    map_footers(store, uris, |key, uri, meta, _| {
        refuse_outside_ranges(meta, uri, ranges)?;
        match list {
            Some(why) => refuse_null_lists(store, (key, uri), meta, why, cdc),
            None => Ok(()),
        }
    })
    .map(|_| ())
    .with_context(|| format!("export `{}`", plan.export_name))
}

/// Refuse, before any write, a part holding a NULL list, which the table cannot keep for the reason `why`.
pub fn refuse_null_lists(
    store: &GcsStore,
    (key, uri): (&str, &str),
    meta: &ParquetMetaData,
    why: &str,
    cdc: bool,
) -> Result<()> {
    let columns = part_lists::list_columns(meta);
    match part_lists::first_null_list(store, key, meta, &columns, cdc)? {
        None => Ok(()),
        Some(column) => crate::rivet_bail!(
            crate::error::codes::LOAD_VALUE_OUT_OF_TARGET_RANGE,
            "{uri}: column `{column}` holds a NULL list, and {why}. Nothing was written. {}",
            part_lists::null_list_remedy(column, cdc)
        ),
    }
}
