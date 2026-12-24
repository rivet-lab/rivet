//! CDC current-state view: the latest change per key by `(__pos, __seq)`, a deleted row kept with `__is_deleted`.

use crate::config::SourceType;
use crate::config::capability::{Capability, EngineCapabilities as _};
use crate::load::target::Warehouse;
use crate::types::target::{TargetColumnSpec, TargetStatus, TargetType};

/// The engine whose change log a stream loads from; the engine's own `CdcLoad` answer refuses the one with none, coded.
pub(crate) fn loadable_engine(source: SourceType) -> anyhow::Result<SourceType> {
    match source.refusal(Capability::CdcLoad) {
        Some(refusal) => Err(refusal.raise()),
        None => Ok(source),
    }
}

/// What decides the WINNER when a key appears more than once in a compaction buffer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CompactOrder {
    Cdc(SourceType),
    Cursor(CursorKey),
}

/// The cursor column of an incremental load, with the type its values have in the warehouse.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CursorKey {
    pub column: String,
    /// `Unmapped` when the load does not know it: no repaired row is ranked then.
    pub ty: TargetType,
}

impl CursorKey {
    /// The cursor `column` with its type among `specs`.
    pub fn of(column: &str, specs: &[TargetColumnSpec]) -> Self {
        Self {
            column: column.to_string(),
            ty: specs
                .iter()
                .find(|s| s.column_name == column)
                .map_or(TargetType::Unmapped, |s| s.target_type.clone()),
        }
    }
}

impl From<SourceType> for CompactOrder {
    fn from(e: SourceType) -> Self {
        CompactOrder::Cdc(e)
    }
}

impl CompactOrder {
    /// The complete `ORDER BY` clause of the winner-picking `ROW_NUMBER`.
    pub fn order_by(&self, warehouse: &dyn Warehouse) -> String {
        match self {
            CompactOrder::Cdc(engine) => {
                let baseline_last = (seeded!(
                    "snowflake-compact-ranks-baseline-first",
                    false,
                    warehouse.sorts_null_first_descending()
                ))
                .then(|| "__pos IS NOT NULL".to_string());
                baseline_last
                    .into_iter()
                    .chain(order_exprs(*engine, warehouse))
                    .map(|e| format!("{e} DESC"))
                    .collect::<Vec<_>>()
                    .join(", ")
            }
            CompactOrder::Cursor(cursor) => cursor_order_by(warehouse, cursor),
        }
    }
}

/// The `ORDER BY` expressions (most-significant first) that totally-order `engine`'s change log in `warehouse`'s SQL dialect.
fn order_exprs(engine: SourceType, warehouse: &dyn Warehouse) -> Vec<String> {
    warehouse
        .position_order(engine)
        .into_iter()
        .chain(std::iter::once("__seq".to_string()))
        .collect()
}

/// The three CDC meta columns rivet's change log carries, typed for `warehouse`.
pub fn is_meta_column(name: &str) -> bool {
    matches!(name, "__op" | "__pos" | "__seq")
}

pub fn meta_column_specs(warehouse: &dyn Warehouse) -> Vec<TargetColumnSpec> {
    let (str_ty, int_ty) = warehouse.meta_types();
    ["__op", "__pos"]
        .into_iter()
        .map(|name| meta_spec(name, str_ty.clone()))
        .chain(std::iter::once(meta_spec("__seq", int_ty)))
        .collect()
}

pub fn meta_spec(name: &str, ty: TargetType) -> TargetColumnSpec {
    TargetColumnSpec {
        column_name: name.into(),
        autoload_type: ty.clone(),
        target_type: ty,
        status: TargetStatus::Ok,
        note: None,
        cast_sql: None,
    }
}

pub use crate::enrich::DELETE_FLAG_COLUMN;

/// Every name rivet OWNS in a changelog or base+buffer table.
pub fn is_reserved_column(name: &str) -> bool {
    is_meta_column(name) || name == DELETE_FLAG_COLUMN
}

/// The base table's delete flag as a column spec, appended to the source columns of a base-and-buffer load (the baseline Parquet carries it as `false`).
pub fn flag_spec(warehouse: &dyn Warehouse) -> TargetColumnSpec {
    meta_spec(DELETE_FLAG_COLUMN, warehouse.flag_type())
}

/// `left.k = right.k AND …` over the key columns, quoted for `warehouse`.
pub fn key_equality(warehouse: &dyn Warehouse, left: &str, right: &str, pk: &[&str]) -> String {
    pk.iter()
        .map(|k| {
            let k = warehouse.quote_ident(k);
            format!("{left}.{k} = {right}.{k}")
        })
        .collect::<Vec<_>>()
        .join(" AND ")
}

/// The tombstones a re-baseline buffers: every live base row whose key the buffer holds no row for, with the base's last values and `__op = 'delete'`.
pub fn absent_as_deleted_sql(
    warehouse: &dyn Warehouse,
    base_fqtn: &str,
    changes_fqtn: &str,
    columns: &[&str],
    pk: &[&str],
) -> String {
    let q = |c: &str| warehouse.quote_ident(c);
    let cols = columns.iter().map(|c| q(c)).collect::<Vec<_>>().join(", ");
    let picked = columns
        .iter()
        .map(|c| format!("__rivet_t.{}", q(c)))
        .collect::<Vec<_>>()
        .join(", ");
    let (op, flag) = (q("__op"), q(DELETE_FLAG_COLUMN));
    let (base, changes) = (
        warehouse.quote_fqtn(base_fqtn),
        warehouse.quote_fqtn(changes_fqtn),
    );
    format!(
        "INSERT INTO {changes} ({cols}, {op})\n\
         SELECT {picked}, 'delete'\n\
         FROM {base} AS __rivet_t\n\
         WHERE NOT IFNULL(__rivet_t.{flag}, FALSE)\n\
         \x20 AND NOT EXISTS (SELECT 1 FROM {changes} AS __rivet_s WHERE {join})",
        join = key_equality(warehouse, "__rivet_t", "__rivet_s", pk)
    )
}

/// The latest row per key of `changes_fqtn` under `order`, with the ranking column dropped and `filter` (a leading ` AND …` or empty) on the winners.
pub fn winners_sql(
    warehouse: &dyn Warehouse,
    changes_fqtn: &str,
    pk: &[&str],
    order: &CompactOrder,
    filter: &str,
) -> String {
    let partition = quote_partition(warehouse, pk);
    let order = order.order_by(warehouse);
    let except = warehouse.except_keyword();
    let changes = warehouse.quote_fqtn(changes_fqtn);
    format!(
        "SELECT * {except} (__rn) FROM (\n\
         \x20   SELECT *, ROW_NUMBER() OVER (PARTITION BY {partition} ORDER BY {order}) AS __rn\n\
         \x20   FROM {changes}\n\
         \x20 ) WHERE __rn = 1{filter}"
    )
}

/// The one transaction that folds a spent buffer into its base on a warehouse that replaces rows instead of merging them (Snowflake).
pub fn replace_compact_sql(
    warehouse: &dyn Warehouse,
    base_fqtn: &str,
    changes_fqtn: &str,
    columns: &[&str],
    pk: &[&str],
    order: &CompactOrder,
    deleted_flag: bool,
) -> String {
    let winners = winners_sql(warehouse, changes_fqtn, pk, order, "");
    let base = warehouse.quote_fqtn(base_fqtn);
    let target = base_fqtn.rsplit('.').next().unwrap_or(base_fqtn);
    let on = key_equality(warehouse, target, "__rivet_s", pk);
    let q = |c: &str| warehouse.quote_ident(c);
    let flag = |rendered: String| deleted_flag.then_some(rendered);
    let insert_cols = columns
        .iter()
        .map(|c| q(c))
        .chain(flag(q(DELETE_FLAG_COLUMN)))
        .collect::<Vec<_>>()
        .join(", ");
    let insert_vals = columns
        .iter()
        .map(|c| format!("__rivet_s.{}", q(c)))
        .chain(flag("FALSE".to_string()))
        .collect::<Vec<_>>()
        .join(", ");
    let upsert = "COALESCE(__rivet_s.__op, '') <> 'delete'";
    let replaced = if deleted_flag {
        format!("{on} AND {upsert}")
    } else {
        on.clone()
    };
    let tombstone = if deleted_flag {
        format!(
            "UPDATE {base} SET {flag_col} = TRUE FROM (\n  {winners}\n) AS __rivet_s \
             WHERE {on} AND __rivet_s.__op = 'delete';\n",
            flag_col = q(DELETE_FLAG_COLUMN)
        )
    } else {
        String::new()
    };
    format!(
        "BEGIN;\n\
         DELETE FROM {base} USING (\n  {winners}\n) AS __rivet_s WHERE {replaced};\n\
         INSERT INTO {base} ({insert_cols})\n\
         SELECT {insert_vals} FROM (\n  {winners}\n) AS __rivet_s WHERE {upsert};\n\
         {tombstone}COMMIT;\n"
    )
}

/// Build the current-state dedup view over a `<table>__changes` log for `warehouse`.
pub fn dedup_view_sql(
    warehouse: &dyn Warehouse,
    view_fqtn: &str,
    changes_fqtn: &str,
    pk: &[&str],
    engine: SourceType,
) -> String {
    let partition = quote_partition(warehouse, pk);
    let order = std::iter::once("__pos IS NOT NULL".to_string())
        .chain(order_exprs(engine, warehouse))
        .map(|e| format!("{e} DESC"))
        .collect::<Vec<_>>()
        .join(", ");
    build_dedup_view(
        warehouse,
        view_fqtn,
        changes_fqtn,
        &partition,
        &order,
        "COALESCE(__op = 'delete', FALSE)",
    )
}

/// Quote each PK column for `warehouse` and join for a `PARTITION BY`.
fn quote_partition(warehouse: &dyn Warehouse, pk: &[&str]) -> String {
    pk.iter()
        .map(|c| warehouse.quote_ident(c))
        .collect::<Vec<_>>()
        .join(", ")
}

/// The shared current-state view envelope: keep the winning row per PK (`ROW_NUMBER … WHERE __rn = 1`), drop the meta columns from `*`, and project `delete_flag` into [`DELETE_FLAG_COLUMN`].
fn build_dedup_view(
    warehouse: &dyn Warehouse,
    view_fqtn: &str,
    changes_fqtn: &str,
    partition: &str,
    order_by: &str,
    delete_flag: &str,
) -> String {
    format!(
        "CREATE OR REPLACE VIEW {view} AS\n\
         SELECT * {except} (__op, __pos, __seq, __rn),\n\
         \x20      {delete_flag} AS {flag}\n\
         FROM (\n\
         \x20 SELECT *, ROW_NUMBER() OVER (\n\
         \x20   PARTITION BY {partition}\n\
         \x20   ORDER BY {order_by}\n\
         \x20 ) AS __rn\n\
         \x20 FROM {changes}\n\
         )\n\
         WHERE __rn = 1;",
        view = warehouse.quote_fqtn(view_fqtn),
        changes = warehouse.quote_fqtn(changes_fqtn),
        except = warehouse.except_keyword(),
        flag = DELETE_FLAG_COLUMN,
    )
}

/// The greatest cursor wins. A repaired row (`__seq` set) ranks at the cursor it was written over (`__pos`), above the rows of that cursor and below every later one.
fn cursor_order_by(warehouse: &dyn Warehouse, cursor: &CursorKey) -> String {
    let cur = warehouse.quote_ident(&cursor.column);
    let rank = match warehouse.parse_text("__pos", &cursor.ty) {
        Some(over) => {
            format!("CASE WHEN __seq IS NULL THEN {cur} ELSE COALESCE({over}, {cur}) END")
        }
        None => return format!("{cur} IS NOT NULL DESC, {cur} DESC"),
    };
    format!("{rank} IS NOT NULL DESC, {rank} DESC, __seq IS NOT NULL DESC, __seq DESC")
}

/// Build the current-state dedup view for an **incremental** load's change log.
pub fn inc_dedup_view_sql(
    warehouse: &dyn Warehouse,
    view_fqtn: &str,
    changes_fqtn: &str,
    pk: &[&str],
    cursor: &CursorKey,
) -> String {
    let partition = quote_partition(warehouse, pk);
    let order = cursor_order_by(warehouse, cursor);
    build_dedup_view(
        warehouse,
        view_fqtn,
        changes_fqtn,
        &partition,
        &order,
        "FALSE",
    )
}

/// What every compaction MERGE is built from.
pub fn merge_inputs<'a>(
    specs: &'a [TargetColumnSpec],
    pk: &'a [String],
) -> (Vec<&'a str>, Vec<&'a str>, bool) {
    let columns = specs
        .iter()
        .map(|s| s.column_name.as_str())
        .filter(|c| !is_meta_column(c) && *c != DELETE_FLAG_COLUMN)
        .collect();
    let pk_refs = pk.iter().map(String::as_str).collect();
    let deleted_flag = specs.iter().any(|s| s.column_name == DELETE_FLAG_COLUMN);
    (columns, pk_refs, deleted_flag)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every engine loads from its own change log, and Oracle's preview stream is refused with its coded message.
    #[test]
    fn every_engine_loads_its_own_change_log_and_oracle_is_refused_coded() {
        for source in SourceType::ALL {
            match source.refusal(Capability::CdcLoad) {
                None => assert_eq!(loadable_engine(source).unwrap(), source),
                Some(refusal) => {
                    let err = loadable_engine(source).unwrap_err();
                    crate::error::assert_coded(&err, "RIVET_CONFIG_SOURCE_MODE_UNSUPPORTED", 1);
                    assert_eq!(err.to_string(), refusal.why);
                }
            }
        }
        assert!(loadable_engine(SourceType::Oracle).is_err());
    }
}
