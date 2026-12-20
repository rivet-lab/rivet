//! CDC current-state dedup view.
//!
//! rivet CDC appends a change log to `<table>__changes` (free `LOAD DATA` /
//! billed `COPY`); a **view** collapses it to current state. The collapse is one
//! `ROW_NUMBER` window that keeps the latest change per PK:
//!
//! ```sql
//! ROW_NUMBER() OVER (PARTITION BY <pk> ORDER BY <total change order> DESC) = 1
//! ```
//!
//! A deleted row is kept as a **tombstone**, not dropped: the winning change's
//! `__op` becomes a boolean `__is_deleted` column, so the row survives with its
//! last-known values and an auditable delete flag — a delete is never a silent
//! disappearance. Live current state is `WHERE NOT __is_deleted`.
//!
//! The **total change order** is `(__pos, __seq)`:
//! - `__pos` is the commit position — it orders changes *across* transactions,
//!   but every change in one transaction shares it (verified live on all three
//!   engines: 8000 updates of one PK in one transaction → a single `__pos`).
//! - `__seq` (OSS `TxnSeq`) is the intra-transaction ordinal — it breaks that
//!   tie. Without it the dedup picked an arbitrary row (live: `counter = 1` for
//!   a row whose committed value was `8000`).
//!
//! `__pos` is a JSON string whose shape is per source engine, so its parse (the
//! part before `__seq`) is engine-specific — see [`SourceEngine`]. The parse
//! functions are also *warehouse*-specific ([`Warehouse`](crate::load::target::Warehouse)): BigQuery reads JSON
//! with `JSON_VALUE`, Snowflake with `PARSE_JSON(...):path`.

use crate::config::capability::EngineCapabilities as _;
use crate::load::target::Warehouse;
use crate::source::cdc::order;
use crate::types::target::{BqType, TargetColumnSpec, TargetStatus, TargetType};

/// The source engine a change log came from — selects how `__pos` is parsed into a sortable key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceEngine {
    /// `{"file":"binlog.000047","pos":10840633}` — order by file, then numeric pos.
    MySql,
    /// `{"lsn":"3D/484A4908"}` — hex `hi/lo`; zero-pad each half to fixed width so a lexical compare equals a numeric one (raw `"9" > "10"` otherwise).
    Postgres,
    /// `{"lsn":"0000002d000000d80194"}` — fixed-width hex; lexical == numeric.
    SqlServer,
    /// `{"_data":"826A4E0001...","ct":N,"ord":N}`.
    Mongo,
}

impl TryFrom<crate::config::SourceType> for SourceEngine {
    type Error = anyhow::Error;

    /// The change log an engine's stream loads from; the engine's own `CdcLoad` answer refuses the one with none, coded.
    fn try_from(t: crate::config::SourceType) -> anyhow::Result<Self> {
        use crate::config::SourceType;
        use crate::config::capability::Capability;
        if let Some(refusal) = t.refusal(Capability::CdcLoad) {
            return Err(refusal.raise());
        }
        match t {
            SourceType::Postgres => Ok(Self::Postgres),
            SourceType::Mysql => Ok(Self::MySql),
            SourceType::Mssql => Ok(Self::SqlServer),
            SourceType::Mongo => Ok(Self::Mongo),
            SourceType::Oracle => Err(crate::error::coded(
                crate::error::codes::INTERNAL_LOAD_INVARIANT,
                "Oracle answers a CDC load as supported but has no change-log layout",
            )),
        }
    }
}

/// What decides the WINNER when a key appears more than once in a compaction buffer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CompactOrder {
    Cdc(SourceEngine),
    Cursor(String),
}

impl From<SourceEngine> for CompactOrder {
    fn from(e: SourceEngine) -> Self {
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
                    .chain(engine.order_exprs(warehouse))
                    .map(|e| format!("{e} DESC"))
                    .collect::<Vec<_>>()
                    .join(", ")
            }
            CompactOrder::Cursor(column) => cursor_order_by(warehouse, column),
        }
    }
}

impl SourceEngine {
    /// This engine's position order.
    pub fn order_row(self) -> &'static order::Row {
        match self {
            SourceEngine::MySql => &order::MYSQL,
            SourceEngine::Postgres => &order::POSTGRES,
            SourceEngine::SqlServer => &order::SQL_SERVER,
            SourceEngine::Mongo => &order::MONGO,
        }
    }

    /// The `ORDER BY` expressions (most-significant first) that totally-order the change log for this engine in `warehouse`'s SQL dialect.
    pub(crate) fn order_exprs(self, warehouse: &dyn Warehouse) -> Vec<String> {
        let pos = warehouse.position_order(self);
        pos.into_iter()
            .chain(std::iter::once("__seq".to_string()))
            .collect()
    }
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
pub(crate) fn is_reserved_column(name: &str) -> bool {
    is_meta_column(name) || name == DELETE_FLAG_COLUMN
}

/// The base table's delete flag as a column spec, appended to the source columns of a base-and-buffer load (the baseline Parquet carries it as `false`).
pub fn flag_spec(warehouse: &dyn Warehouse) -> TargetColumnSpec {
    meta_spec(DELETE_FLAG_COLUMN, warehouse.flag_type())
}

/// A half-open window on the partition column, as typed SQL literals.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RangeBound {
    pub column: String,
    pub lo: String,
    pub hi_exclusive: String,
    pub all_lo: String,
    pub all_hi_exclusive: String,
}

/// `__rivet_t.k = __rivet_s.k AND …` over the key columns.
fn key_join(warehouse: &dyn Warehouse, pk: &[&str]) -> String {
    key_equality(warehouse, "__rivet_t", "__rivet_s", pk)
}

/// `left.k = right.k AND …` over the key columns, quoted for `warehouse`.
fn key_equality(warehouse: &dyn Warehouse, left: &str, right: &str, pk: &[&str]) -> String {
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

/// The partition column over every row a compaction can touch, as one column `v`.
fn touched_values_sql(
    warehouse: &dyn Warehouse,
    changes_fqtn: &str,
    base_fqtn: &str,
    pk: &[&str],
    column: &str,
    as_date: Option<&TargetType>,
) -> String {
    let (own, base) = match as_date {
        Some(ty) => (
            date_of(&format!("`{column}`"), ty),
            date_of(&format!("__rivet_t.`{column}`"), ty),
        ),
        None => (format!("`{column}`"), format!("__rivet_t.`{column}`")),
    };
    format!(
        "SELECT {own} AS v FROM `{changes_fqtn}` UNION ALL SELECT {base} FROM `{base_fqtn}` AS __rivet_t \
         WHERE EXISTS (SELECT 1 FROM `{changes_fqtn}` AS __rivet_s WHERE {})",
        key_join(warehouse, pk)
    )
}

/// Script-variable budget for keys: BigQuery refuses a variable over 1,048,576 bytes (measured.
const KEY_ARRAY_BYTES: u64 = 700_000;

/// The script-variable element type for a key column's warehouse type.
pub fn key_array_type(target_type: &TargetType) -> Option<&'static str> {
    let TargetType::BigQuery(t) = target_type else {
        return None;
    };
    match t {
        BqType::Int64 => Some("INT64"),
        BqType::String => Some("STRING"),
        BqType::Numeric => Some("NUMERIC"),
        BqType::BigNumeric => Some("BIGNUMERIC"),
        BqType::Date => Some("DATE"),
        BqType::DateTime => Some("DATETIME"),
        BqType::Timestamp => Some("TIMESTAMP"),
        BqType::Bool
        | BqType::Float64
        | BqType::Time
        | BqType::Bytes
        | BqType::Json
        | BqType::Array(_) => None,
    }
}

/// Script statements that set `days` to the partition days a compaction touches, reading the base only for the updated/deleted keys whose row the buffer's own days do not contain (a key whose partition value changed, or a delete that carries no partition value).
fn touched_days_script(
    warehouse: &dyn Warehouse,
    changes_fqtn: &str,
    base_fqtn: &str,
    pk: &[&str],
    column: &str,
    column_type: &TargetType,
    key0: Option<(&str, &str)>,
) -> String {
    let own = date_of(&format!("`{column}`"), column_type);
    let base_day = date_of(&format!("__rivet_t.`{column}`"), column_type);
    let join = key_join(warehouse, pk);
    let unmatched = format!(
        "FROM `{changes_fqtn}` AS __rivet_s WHERE IFNULL(__rivet_s.__op, '') != 'insert' AND NOT EXISTS \
         (SELECT 1 FROM `{base_fqtn}` AS __rivet_t WHERE {join} AND \
         ({base_day} IN UNNEST(days) OR __rivet_t.`{column}` IS NULL))"
    );
    let add_days = |filter: &str| {
        format!(
            "SET days = ARRAY(SELECT DISTINCT d FROM UNNEST(ARRAY_CONCAT(days, (SELECT \
             IFNULL(ARRAY_AGG(DISTINCT {base_day} IGNORE NULLS), []) FROM `{base_fqtn}` AS __rivet_t \
             WHERE {filter}))) AS d);"
        )
    };
    let scan_all = add_days(&format!(
        "EXISTS (SELECT 1 FROM `{changes_fqtn}` AS __rivet_s WHERE {join} AND IFNULL(__rivet_s.__op, '') != 'insert')"
    ));
    let lookup = match key0 {
        Some((k, _)) => format!(
            "SET moved_bytes = (SELECT IFNULL(SUM(BYTE_LENGTH(CAST(__rivet_s.`{k}` AS STRING)) + 16), 0) {unmatched});\n\
             IF moved_bytes > 0 THEN\n\
             \x20 IF moved_bytes <= {KEY_ARRAY_BYTES} THEN\n\
             \x20   SET moved = (SELECT IFNULL(ARRAY_AGG(DISTINCT __rivet_s.`{k}` IGNORE NULLS), []) {unmatched});\n\
             \x20   {}\n\
             \x20 ELSE\n\
             \x20   {scan_all}\n\
             \x20 END IF;\n\
             END IF;",
            add_days(&format!(
                "__rivet_t.`{k}` IN UNNEST(moved) AND EXISTS (SELECT 1 FROM `{changes_fqtn}` AS __rivet_s WHERE {join})"
            ))
        ),
        None => format!("IF EXISTS (SELECT 1 {unmatched}) THEN\n\x20 {scan_all}\nEND IF;"),
    };
    format!(
        "SET days = (SELECT IFNULL(ARRAY_AGG(DISTINCT {own} IGNORE NULLS), []) FROM `{changes_fqtn}`);\n{lookup}"
    )
}

/// Whether a compaction takes its partitions from the buffer alone.
pub fn trusts_buffer_days(order: &CompactOrder) -> bool {
    matches!(order, CompactOrder::Cdc(SourceEngine::MySql))
}

/// The partition column as a `DATE`.
fn date_of(col_sql: &str, target_type: &TargetType) -> String {
    if *target_type == TargetType::BigQuery(BqType::Timestamp) {
        format!("DATE({col_sql}, 'UTC')")
    } else {
        format!("DATE({col_sql})")
    }
}

/// The partition column's warehouse type, `TIMESTAMP` when the specs do not name it.
pub fn column_type_of(specs: &[TargetColumnSpec], col: &str) -> TargetType {
    specs
        .iter()
        .find(|s| s.column_name == col)
        .map_or(TargetType::BigQuery(BqType::Timestamp), |s| {
            s.target_type.clone()
        })
}

/// `(rows, min, max, null_count)` — rows and NULLs of the buffer, min/max of the partition column over everything the compaction touches ([`touched_values_sql`]).
pub fn compact_probe_sql(
    warehouse: &dyn Warehouse,
    changes_fqtn: &str,
    base_fqtn: &str,
    pk: &[String],
    partition_col: Option<&str>,
    time_type: Option<&TargetType>,
    buffer_only: bool,
) -> String {
    let Some(c) = partition_col else {
        return format!(
            "SELECT COUNT(*) AS n, '' AS lo, '' AS hi, 0 AS null_keys FROM `{changes_fqtn}`"
        );
    };
    let pk_refs: Vec<&str> = pk.iter().map(String::as_str).collect();
    let values = if buffer_only {
        let own = time_type.map_or_else(|| format!("`{c}`"), |ty| date_of(&format!("`{c}`"), ty));
        format!("SELECT {own} AS v FROM `{changes_fqtn}`")
    } else {
        touched_values_sql(warehouse, changes_fqtn, base_fqtn, &pk_refs, c, time_type)
    };
    let inside = if time_type.is_some() {
        let (from, until) = PARTITIONED_DAYS;
        let v = format!("IF(v >= DATE '{from}' AND v < DATE '{until}', v, NULL)");
        format!(
            ", IFNULL(CAST(MIN({v}) AS STRING), '{NOTHING_INSIDE}') AS in_lo, \
             IFNULL(CAST(MAX({v}) AS STRING), '{NOTHING_INSIDE}') AS in_hi"
        )
    } else {
        String::new()
    };
    format!(
        "SELECT (SELECT COUNT(*) FROM `{changes_fqtn}`) AS n, \
         IFNULL(CAST(MIN(v) AS STRING), '') AS lo, IFNULL(CAST(MAX(v) AS STRING), '') AS hi, \
         (SELECT COUNTIF(`{c}` IS NULL) FROM `{changes_fqtn}`) AS null_keys{inside} \
         FROM ({values})"
    )
}

/// The days BigQuery's time-unit partitions cover, `[from, until)`.
pub const PARTITIONED_DAYS: (&str, &str) = ("1960-01-01", "2160-01-01");

/// The probe's `in_lo`/`in_hi` when no value lies inside [`PARTITIONED_DAYS`].
pub const NOTHING_INSIDE: &str = "none";

/// Split `[lo, hi]` (inclusive dates) into half-open day windows of at most `step_days`.
pub fn day_windows(
    lo: chrono::NaiveDate,
    hi: chrono::NaiveDate,
    step_days: i64,
) -> Vec<(chrono::NaiveDate, chrono::NaiveDate)> {
    let mut out = Vec::new();
    let mut start = lo;
    let end = hi + chrono::Duration::days(1);
    while start < end {
        let next = (start + chrono::Duration::days(step_days)).min(end);
        out.push((start, next));
        start = next;
    }
    out
}

/// A `date` as a literal of the partition column's BigQuery type.
pub fn time_literal(target_type: &TargetType, date: chrono::NaiveDate) -> String {
    let d = date.format("%Y-%m-%d");
    #[expect(clippy::wildcard_enum_match_arm)]
    match target_type {
        TargetType::BigQuery(BqType::Date) => format!("DATE '{d}'"),
        TargetType::BigQuery(BqType::DateTime) => format!("DATETIME '{d}T00:00:00'"),
        _ => format!("TIMESTAMP '{d} 00:00:00+00'"),
    }
}

/// The compaction MERGE: the latest change per key in `changes` (the buffer) is upserted into `base`.
#[allow(clippy::too_many_arguments)]
pub fn compact_merge_sql(
    warehouse: &dyn Warehouse,
    base_fqtn: &str,
    changes_fqtn: &str,
    columns: &[&str],
    pk: &[&str],
    order: impl Into<CompactOrder>,
    bound: Option<&RangeBound>,
    nulls_only: Option<&str>,
    deleted_flag: bool,
) -> String {
    let filter = match (bound, nulls_only) {
        (Some(b), _) => MergeFilter::Range(b.clone()),
        (None, Some(c)) => MergeFilter::NullKeys(c.to_string()),
        (None, None) => MergeFilter::All,
    };
    compact_merge_filtered_sql(
        warehouse,
        base_fqtn,
        changes_fqtn,
        columns,
        pk,
        &order.into(),
        &filter,
        deleted_flag,
    )
}

/// Which of the buffer's WINNERS one MERGE takes, and the matching constant predicate on the base so BigQuery prunes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MergeFilter {
    All,
    Range(RangeBound),
    /// A day-partitioned base: the winners in `DATE(column) IN UNNEST(chunk)`, the base bounded by `all`.
    Days {
        column: String,
        column_type: TargetType,
        chunk: String,
        all: String,
    },
    NullKeys(String),
}

impl MergeFilter {
    /// The predicate on a row of `alias` — no alias for the buffer's own columns, `T` for the base.
    fn predicate(&self, alias: &str) -> String {
        let base = !alias.is_empty();
        let q = |c: &str| {
            if base {
                format!("{alias}.`{c}`")
            } else {
                format!("`{c}`")
            }
        };
        let upper = |c: &str, hi: &str| {
            if hi.is_empty() {
                String::new()
            } else {
                format!(" AND {c} < {hi}")
            }
        };
        match self {
            MergeFilter::All => String::new(),
            MergeFilter::Range(b) if base => format!(
                " AND ({c} >= {lo}{hi} OR {c} IS NULL)",
                c = q(&b.column),
                lo = b.all_lo,
                hi = upper(&q(&b.column), &b.all_hi_exclusive)
            ),
            MergeFilter::Range(b) => format!(
                " AND {c} >= {lo}{hi}",
                c = q(&b.column),
                lo = b.lo,
                hi = upper(&q(&b.column), &b.hi_exclusive)
            ),
            MergeFilter::Days {
                column,
                column_type,
                all,
                ..
            } if base => format!(
                " AND ({d} IN UNNEST({all}) OR {c} IS NULL)",
                d = date_of(&q(column), column_type),
                c = q(column)
            ),
            MergeFilter::Days {
                column,
                column_type,
                chunk,
                ..
            } => format!(
                " AND {} IN UNNEST({chunk})",
                date_of(&q(column), column_type)
            ),
            MergeFilter::NullKeys(c) => format!(" AND {} IS NULL", q(c)),
        }
    }
}

/// The latest row per key of `changes_fqtn` under `order`, with the ranking column dropped and `filter` (a leading ` AND …` or empty) on the winners.
fn winners_sql(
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

/// [`compact_merge_sql`] over a [`MergeFilter`].
pub fn compact_merge_filtered_sql(
    warehouse: &dyn Warehouse,
    base_fqtn: &str,
    changes_fqtn: &str,
    columns: &[&str],
    pk: &[&str],
    order: &CompactOrder,
    filter: &MergeFilter,
    deleted_flag: bool,
) -> String {
    let winners = winners_sql(warehouse, changes_fqtn, pk, order, &filter.predicate(""));
    let on_keys = key_join(warehouse, pk);
    #[expect(clippy::wildcard_enum_match_arm)]
    let on_bound = match filter {
        MergeFilter::NullKeys(_) => String::new(),
        other => other.predicate("__rivet_t"),
    };
    let flag = |rendered: String| deleted_flag.then_some(rendered);
    let set = columns
        .iter()
        .map(|c| format!("`{c}` = __rivet_s.`{c}`"))
        .chain(flag(format!("`{DELETE_FLAG_COLUMN}` = FALSE")))
        .collect::<Vec<_>>()
        .join(", ");
    let insert_cols = columns
        .iter()
        .map(|c| format!("`{c}`"))
        .chain(flag(format!("`{DELETE_FLAG_COLUMN}`")))
        .collect::<Vec<_>>()
        .join(", ");
    let insert_vals = columns
        .iter()
        .map(|c| format!("__rivet_s.`{c}`"))
        .chain(flag("FALSE".to_string()))
        .collect::<Vec<_>>()
        .join(", ");
    let tombstone = if deleted_flag {
        format!(
            "WHEN MATCHED AND __rivet_s.__op = 'delete' THEN UPDATE SET `{DELETE_FLAG_COLUMN}` = TRUE\n"
        )
    } else {
        "WHEN MATCHED AND __rivet_s.__op = 'delete' THEN DELETE\n".to_string()
    };
    format!(
        "MERGE `{base_fqtn}` AS __rivet_t\n\
         USING (\n\
         \x20 {winners}\n\
         ) AS __rivet_s\n\
         ON {on_keys}{on_bound}\n\
         {tombstone}WHEN MATCHED THEN UPDATE SET {set}\n\
         WHEN NOT MATCHED AND COALESCE(__rivet_s.__op, '') != 'delete' THEN INSERT ({insert_cols}) VALUES ({insert_vals});"
    )
}

/// Build the current-state dedup view over a `<table>__changes` log for `warehouse`.
pub fn dedup_view_sql(
    warehouse: &dyn Warehouse,
    view_fqtn: &str,
    changes_fqtn: &str,
    pk: &[&str],
    engine: SourceEngine,
) -> String {
    let partition = quote_partition(warehouse, pk);
    let order = std::iter::once("__pos IS NOT NULL".to_string())
        .chain(engine.order_exprs(warehouse))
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

/// Build the current-state dedup view for an **incremental** load's change log.
fn cursor_order_by(warehouse: &dyn Warehouse, cursor_column: &str) -> String {
    let cur = warehouse.quote_ident(cursor_column);
    format!("{cur} IS NOT NULL DESC, {cur} DESC")
}

pub fn inc_dedup_view_sql(
    warehouse: &dyn Warehouse,
    view_fqtn: &str,
    changes_fqtn: &str,
    pk: &[&str],
    cursor_column: &str,
) -> String {
    let partition = quote_partition(warehouse, pk);
    let order = cursor_order_by(warehouse, cursor_column);
    build_dedup_view(
        warehouse,
        view_fqtn,
        changes_fqtn,
        &partition,
        &order,
        "FALSE",
    )
}

/// The buffer's range probe answered bounds the compaction cannot read as its key's type.
fn unreadable_range(base: &str, col: &str, lo: &str, hi: &str) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::LOAD_WAREHOUSE_ANSWER_UNREADABLE,
        format!("compact `{base}`: cannot read the buffer's `{col}` range ({lo:?}..{hi:?})"),
    )
}
/// What the compaction probe read from the buffer.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CompactProbe {
    pub rows: u64,
    pub lo: String,
    pub hi: String,
    pub nulls: u64,
    /// A time key's min/max inside [`PARTITIONED_DAYS`], or [`NOTHING_INSIDE`].
    pub in_lo: String,
    pub in_hi: String,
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

/// The MERGE statements one compaction runs, decided from the probe alone.
pub fn plan_compact_merges(
    warehouse: &dyn Warehouse,
    base: &str,
    changes_fqtn: &str,
    specs: &[TargetColumnSpec],
    pk: &[String],
    order: impl Into<CompactOrder>,
    key: Option<&crate::load::plan::PartitionKey>,
    probe: &CompactProbe,
) -> anyhow::Result<Vec<String>> {
    use crate::load::plan::{Granularity, PartitionKey};
    let order = order.into();
    if probe.rows == 0 {
        return Ok(Vec::new());
    }
    let (columns, pk_refs, deleted_flag) = merge_inputs(specs, pk);
    let merge = |bound: Option<&RangeBound>, nulls_only: Option<&str>| {
        compact_merge_sql(
            warehouse,
            base,
            changes_fqtn,
            &columns,
            &pk_refs,
            order.clone(),
            bound,
            nulls_only,
            deleted_flag,
        )
    };
    let part_col = key.and_then(PartitionKey::column);
    let mut merges = Vec::new();
    match (key, part_col) {
        (Some(PartitionKey::Time { granularity, .. }), Some(col)) if !probe.lo.is_empty() => {
            let ty = &column_type_of(specs, col);
            let step = match granularity {
                Granularity::Hour => 166,
                Granularity::Day => 4000,
                Granularity::Month => 4000 * 28,
                Granularity::Year => 4000 * 365,
            };
            let parse = |d: &str| chrono::NaiveDate::parse_from_str(d, "%Y-%m-%d");
            let (Ok(lo_d), Ok(hi_d)) = (parse(&probe.lo), parse(&probe.hi)) else {
                return Err(unreadable_range(base, col, &probe.lo, &probe.hi));
            };
            let upper = |d: chrono::NaiveDate| {
                if chrono::Datelike::year(&d) > 9999 {
                    String::new()
                } else {
                    time_literal(ty, d)
                }
            };
            let all_lo = time_literal(ty, lo_d);
            let past_hi = hi_d + chrono::Duration::days(1);
            let all_hi = upper(past_hi);
            let (Ok(from_d), Ok(until_d)) = (parse(PARTITIONED_DAYS.0), parse(PARTITIONED_DAYS.1))
            else {
                unreachable!("PARTITIONED_DAYS are dates");
            };
            let mut windows = Vec::new();
            if lo_d < from_d {
                windows.push((lo_d, past_hi.min(from_d)));
            }
            let inside = match (parse(&probe.in_lo), parse(&probe.in_hi)) {
                (Ok(a), Ok(b)) => Some((a, b)),
                _ if probe.in_lo == NOTHING_INSIDE && probe.in_hi == NOTHING_INSIDE => None,
                _ => {
                    let (a, b) = (
                        lo_d.max(from_d),
                        hi_d.min(until_d - chrono::Duration::days(1)),
                    );
                    (a <= b).then_some((a, b))
                }
            };
            if let Some((a, b)) = inside {
                windows.extend(day_windows(a, b, step));
            }
            if hi_d >= until_d {
                windows.push((lo_d.max(until_d), past_hi));
            }
            for (from, to) in windows {
                let bound = RangeBound {
                    column: col.to_string(),
                    lo: time_literal(ty, from),
                    hi_exclusive: upper(to),
                    all_lo: all_lo.clone(),
                    all_hi_exclusive: all_hi.clone(),
                };
                merges.push(merge(Some(&bound), None));
            }
            if probe.nulls > 0 {
                merges.push(merge(None, Some(col)));
            }
        }
        (
            Some(PartitionKey::Range {
                interval,
                start,
                end,
                ..
            }),
            Some(col),
        ) if !probe.lo.is_empty() => {
            let (Ok(lo_i), Ok(hi_i)) = (probe.lo.parse::<i64>(), probe.hi.parse::<i64>()) else {
                return Err(unreadable_range(base, col, &probe.lo, &probe.hi));
            };
            if lo_i < *start || hi_i >= *end {
                merges.push(merge(None, None));
                return Ok(merges);
            }
            let step = interval.saturating_mul(4000).max(1);
            let all_hi = hi_i
                .checked_add(1)
                .map_or_else(String::new, |h| h.to_string());
            let mut from = lo_i;
            loop {
                let to = from.checked_add(step);
                let bound = RangeBound {
                    column: col.to_string(),
                    lo: from.to_string(),
                    hi_exclusive: to.map_or_else(String::new, |t| t.to_string()),
                    all_lo: lo_i.to_string(),
                    all_hi_exclusive: all_hi.clone(),
                };
                merges.push(merge(Some(&bound), None));
                match to {
                    Some(t) if t <= hi_i => from = t,
                    _ => break,
                }
            }
            if probe.nulls > 0 {
                merges.push(merge(None, Some(col)));
            }
        }
        _ => merges.push(merge(None, None)),
    }
    Ok(merges)
}

/// Partitions one MERGE statement may touch (BigQuery's cap per DML statement).
pub const MERGE_PARTITION_CAP: usize = 4000;

/// Rename the LIVE buffer out of the way as the script's first act.
#[derive(Clone, Copy)]
pub struct CompactRename<'a> {
    /// The live buffer, fully qualified — what the script renames AWAY.
    pub from_fqtn: &'a str,
    /// The bare table name it becomes.
    pub to_bare: &'a str,
}

/// The `ALTER TABLE … RENAME TO …` line, or nothing on the recovery pass.
fn rename_stmt(rename: Option<CompactRename<'_>>) -> String {
    rename.map_or_else(String::new, |r| {
        format!("ALTER TABLE `{}` RENAME TO `{}`;\n", r.from_fqtn, r.to_bare)
    })
}

/// ONE multi-statement job that compacts a base whose partition key is a DAY column.
pub fn compact_script_sql(
    warehouse: &dyn Warehouse,
    base_fqtn: &str,
    changes_fqtn: &str,
    rename: Option<CompactRename<'_>>,
    specs: &[TargetColumnSpec],
    pk: &[String],
    order: impl Into<CompactOrder>,
    day_column: Option<&str>,
) -> String {
    let order = order.into();
    let buffer_only = trusts_buffer_days(&order);
    let rename = rename_stmt(rename);
    let (columns, pk_refs, deleted_flag) = merge_inputs(specs, pk);
    let merge = |filter: &MergeFilter| {
        compact_merge_filtered_sql(
            warehouse,
            base_fqtn,
            changes_fqtn,
            &columns,
            &pk_refs,
            &order,
            filter,
            deleted_flag,
        )
    };
    let Some(col) = day_column else {
        return format!(
            "DECLARE n INT64 DEFAULT 0;\n\
             {rename}\
             SET n = (SELECT COUNT(*) FROM `{changes_fqtn}`);\n\
             IF n > 0 THEN\n{merge_all}\nEND IF;\n\
             DROP TABLE `{changes_fqtn}`;\n\
             SELECT n AS changes_rows, IF(n > 0, 1, 0) AS merge_jobs;",
            merge_all = merge(&MergeFilter::All)
        );
    };
    let ty = &column_type_of(specs, col);
    let by_days = merge(&MergeFilter::Days {
        column: col.to_string(),
        column_type: ty.clone(),
        chunk: "chunk".to_string(),
        all: "days".to_string(),
    });
    let null_keys = merge(&MergeFilter::NullKeys(col.to_string()));
    let key0 = pk_refs.first().filter(|_| !buffer_only).and_then(|k| {
        specs
            .iter()
            .find(|s| s.column_name == *k)
            .and_then(|s| key_array_type(&s.target_type))
            .map(|t| (*k, t))
    });
    let key_decls = key0.map_or_else(String::new, |(_, t)| {
        format!("DECLARE moved_bytes INT64 DEFAULT 0;\nDECLARE moved ARRAY<{t}> DEFAULT [];\n")
    });
    let touched = if buffer_only {
        format!(
            "SET days = (SELECT IFNULL(ARRAY_AGG(DISTINCT {} IGNORE NULLS), []) FROM `{changes_fqtn}`);",
            date_of(&format!("`{col}`"), ty)
        )
    } else {
        touched_days_script(warehouse, changes_fqtn, base_fqtn, &pk_refs, col, ty, key0)
    };
    format!(
        "DECLARE n INT64 DEFAULT 0;\n\
         DECLARE null_keys INT64 DEFAULT 0;\n\
         DECLARE days ARRAY<DATE> DEFAULT [];\n\
         DECLARE chunk ARRAY<DATE>;\n\
         DECLARE i INT64 DEFAULT 0;\n\
         DECLARE jobs INT64 DEFAULT 0;\n\
         {key_decls}\
         {rename}\
         SET (n, null_keys) = (SELECT AS STRUCT COUNT(*), COUNTIF(`{col}` IS NULL) FROM `{changes_fqtn}`);\n\
         {touched}\n\
         WHILE i < ARRAY_LENGTH(days) DO\n\
         \x20 SET chunk = ARRAY(SELECT d FROM UNNEST(days) AS d WITH OFFSET AS o WHERE o >= i AND o < i + {cap});\n\
         {by_days}\n\
         \x20 SET i = i + {cap};\n\
         \x20 SET jobs = jobs + 1;\n\
         END WHILE;\n\
         IF null_keys > 0 THEN\n{null_keys_merge}\n\x20 SET jobs = jobs + 1;\nEND IF;\n\
         DROP TABLE `{changes_fqtn}`;\n\
         SELECT n AS changes_rows, jobs AS merge_jobs;",
        cap = MERGE_PARTITION_CAP,
        null_keys_merge = null_keys,
    )
}

/// Which compaction a base's partition key gets: one scripted job, or windowed MERGEs then a DROP.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompactArm<'a> {
    /// One scripted job; `day_column` is the DATE-pruned column, `None` for an unbounded MERGE.
    Scripted { day_column: Option<&'a str> },
    /// Hour/month/year or integer-range keys: probe, one MERGE per window, then DROP.
    Windowed,
}

impl<'a> CompactArm<'a> {
    /// The day column a recovered leftover's script prunes by; unbounded off the scripted arm.
    pub fn recovery_day_column(self) -> Option<&'a str> {
        match self {
            CompactArm::Scripted { day_column } => day_column,
            CompactArm::Windowed => None,
        }
    }
}

/// Picks the compaction arm for a base partitioned on `key` (unpartitioned or a load date prunes nothing).
pub fn compact_arm(key: Option<&crate::load::plan::PartitionKey>) -> CompactArm<'_> {
    use crate::load::plan::{Granularity, PartitionKey};
    match key {
        None => CompactArm::Scripted { day_column: None },
        Some(k) if k.is_load_date() => CompactArm::Scripted { day_column: None },
        Some(PartitionKey::Time {
            column,
            granularity: Granularity::Day,
        }) => CompactArm::Scripted {
            day_column: column.as_deref(),
        },
        Some(_) => CompactArm::Windowed,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every engine loads from its own change log, and Oracle's preview stream is refused with its coded message.
    #[test]
    fn a_source_type_derives_its_change_log_and_oracle_is_refused_coded() {
        use crate::config::SourceType as S;
        for (t, want) in [
            (S::Postgres, super::SourceEngine::Postgres),
            (S::Mysql, super::SourceEngine::MySql),
            (S::Mssql, super::SourceEngine::SqlServer),
            (S::Mongo, super::SourceEngine::Mongo),
        ] {
            assert_eq!(super::SourceEngine::try_from(t).unwrap(), want, "{t:?}");
        }
        for t in S::ALL {
            assert_eq!(
                super::SourceEngine::try_from(t).is_ok(),
                t.refusal(crate::config::capability::Capability::CdcLoad)
                    .is_none(),
                "{t:?}: the change-log layout and the CdcLoad answer name the same engines"
            );
        }
        let err = super::SourceEngine::try_from(S::Oracle).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_CONFIG_SOURCE_MODE_UNSUPPORTED", 1);
        assert_eq!(
            err.to_string(),
            S::Oracle
                .refusal(crate::config::capability::Capability::CdcLoad)
                .expect("Oracle refuses a CDC load")
                .why
        );
    }

}
