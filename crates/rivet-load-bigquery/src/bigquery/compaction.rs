//! BigQuery's CDC compaction: the MERGE and the script that fold a change buffer into its base.

use crate::config::capability::{Answer, EngineCapabilities as _};
use crate::enrich::DELETE_FLAG_COLUMN;
use crate::load::cdc::{CompactOrder, key_equality, merge_inputs, winners_sql};
use crate::types::target::{BqType, TargetColumnSpec, TargetType};

/// A half-open window on the partition column, as typed SQL literals.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RangeBound {
    pub column: String,
    pub lo: String,
    pub(crate) hi_exclusive: String,
    pub(crate) all_lo: String,
    pub(crate) all_hi_exclusive: String,
}

/// `__rivet_t.k = __rivet_s.k AND …` over the key columns.
fn key_join(pk: &[&str]) -> String {
    key_equality(&super::BigQuery, "__rivet_t", "__rivet_s", pk)
}

/// The partition column over every row a compaction can touch, as one column `v`.
fn touched_values_sql(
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
        key_join(pk)
    )
}

/// Script-variable budget for keys: BigQuery refuses a variable over 1,048,576 bytes (measured.
const KEY_ARRAY_BYTES: u64 = 700_000;

/// The script-variable element type for a key column's warehouse type.
pub(crate) fn key_array_type(target_type: &TargetType) -> Option<&'static str> {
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
    changes_fqtn: &str,
    base_fqtn: &str,
    pk: &[&str],
    column: &str,
    column_type: &TargetType,
    key0: Option<(&str, &str)>,
) -> String {
    let own = date_of(&format!("`{column}`"), column_type);
    let base_day = date_of(&format!("__rivet_t.`{column}`"), column_type);
    let join = key_join(pk);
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

/// Whether a compaction takes its partitions from the buffer alone: only where the stream refuses an UPDATE without its old partition.
pub(crate) fn trusts_buffer_days(order: &CompactOrder) -> bool {
    match order {
        CompactOrder::Cdc(engine) => match engine.partition_move_without_old_value() {
            Answer::Supported => false,
            Answer::Refused(_) => true,
        },
        CompactOrder::Cursor(_) => false,
    }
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
pub(crate) fn column_type_of(specs: &[TargetColumnSpec], col: &str) -> TargetType {
    specs
        .iter()
        .find(|s| s.column_name == col)
        .map_or(TargetType::BigQuery(BqType::Timestamp), |s| {
            s.target_type.clone()
        })
}

/// `(rows, min, max, null_count)` — rows and NULLs of the buffer, min/max of the partition column over everything the compaction touches ([`touched_values_sql`]).
pub(crate) fn compact_probe_sql(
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
        touched_values_sql(changes_fqtn, base_fqtn, &pk_refs, c, time_type)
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
pub(crate) const PARTITIONED_DAYS: (&str, &str) = ("1960-01-01", "2160-01-01");

/// The probe's `in_lo`/`in_hi` when no value lies inside [`PARTITIONED_DAYS`].
pub(crate) const NOTHING_INSIDE: &str = "none";

/// `date` moved by `days`, or the last date there is when that is past it.
fn days_after(date: chrono::NaiveDate, days: i64) -> chrono::NaiveDate {
    chrono::TimeDelta::try_days(days)
        .and_then(|d| date.checked_add_signed(d))
        .unwrap_or(chrono::NaiveDate::MAX)
}

/// Split `[lo, hi]` (inclusive dates) into half-open day windows of at most `step_days`.
pub(crate) fn day_windows(
    lo: chrono::NaiveDate,
    hi: chrono::NaiveDate,
    step_days: i64,
) -> Vec<(chrono::NaiveDate, chrono::NaiveDate)> {
    let mut out = Vec::new();
    let mut start = lo;
    let end = days_after(hi, 1);
    while start < end {
        let next = days_after(start, step_days).min(end);
        out.push((start, next));
        start = next;
    }
    out
}

/// A `date` as a literal of the partition column's BigQuery type.
pub(crate) fn time_literal(target_type: &TargetType, date: chrono::NaiveDate) -> String {
    let d = date.format("%Y-%m-%d");
    match target_type {
        TargetType::BigQuery(BqType::Date) => format!("DATE '{d}'"),
        TargetType::BigQuery(BqType::DateTime) => format!("DATETIME '{d}T00:00:00'"),
        TargetType::BigQuery(
            BqType::Bool
            | BqType::Int64
            | BqType::Float64
            | BqType::Numeric
            | BqType::BigNumeric
            | BqType::Time
            | BqType::Timestamp
            | BqType::String
            | BqType::Bytes
            | BqType::Json
            | BqType::Array(_),
        )
        | TargetType::Snowflake(_)
        | TargetType::ClickHouse(_)
        | TargetType::DuckDb(_)
        | TargetType::Unmapped => format!("TIMESTAMP '{d} 00:00:00+00'"),
    }
}

/// Which of the buffer's WINNERS one MERGE takes, and the matching constant predicate on the base so BigQuery prunes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum MergeFilter {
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

/// [`compact_merge_sql`] over a [`MergeFilter`].
pub(crate) fn compact_merge_filtered_sql(
    base_fqtn: &str,
    changes_fqtn: &str,
    columns: &[&str],
    pk: &[&str],
    order: &CompactOrder,
    filter: &MergeFilter,
    deleted_flag: bool,
) -> String {
    let wh = &super::BigQuery;
    let winners = winners_sql(wh, changes_fqtn, pk, order, &filter.predicate(""));
    let on_keys = key_join(pk);
    let on_bound = match filter {
        MergeFilter::NullKeys(_) => String::new(),
        MergeFilter::All | MergeFilter::Range(_) | MergeFilter::Days { .. } => {
            filter.predicate("__rivet_t")
        }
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

/// The buffer's range probe answered bounds the compaction cannot read as its key's type.
fn unreadable_range(base: &str, col: &str, lo: &str, hi: &str) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::LOAD_WAREHOUSE_ANSWER_UNREADABLE,
        format!("compact `{base}`: cannot read the buffer's `{col}` range ({lo:?}..{hi:?})"),
    )
}
/// What the compaction probe read from the buffer.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct CompactProbe {
    pub rows: u64,
    pub lo: String,
    pub hi: String,
    pub nulls: u64,
    /// A time key's min/max inside [`PARTITIONED_DAYS`], or [`NOTHING_INSIDE`].
    pub(crate) in_lo: String,
    pub(crate) in_hi: String,
}

/// The MERGE statements one compaction runs, decided from the probe alone.
pub(crate) fn plan_compact_merges(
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
        let filter = match (bound, nulls_only) {
            (Some(b), _) => MergeFilter::Range(b.clone()),
            (None, Some(c)) => MergeFilter::NullKeys(c.to_string()),
            (None, None) => MergeFilter::All,
        };
        compact_merge_filtered_sql(
            base,
            changes_fqtn,
            &columns,
            &pk_refs,
            &order,
            &filter,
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
            let past_hi = days_after(hi_d, 1);
            let all_hi = upper(past_hi);
            let (Ok(from_d), Ok(until_d)) = (parse(PARTITIONED_DAYS.0), parse(PARTITIONED_DAYS.1))
            else {
                let (from, until) = PARTITIONED_DAYS;
                return Err(unreadable_range(base, col, from, until));
            };
            let mut windows = Vec::new();
            if lo_d < from_d {
                windows.push((lo_d, past_hi.min(from_d)));
            }
            let inside = match (parse(&probe.in_lo), parse(&probe.in_hi)) {
                (Ok(a), Ok(b)) => Some((a, b)),
                _ if probe.in_lo == NOTHING_INSIDE && probe.in_hi == NOTHING_INSIDE => None,
                _ => {
                    let (a, b) = (lo_d.max(from_d), hi_d.min(days_after(until_d, -1)));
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
pub(crate) const MERGE_PARTITION_CAP: usize = 4000;

/// Rename the LIVE buffer out of the way as the script's first act.
#[derive(Clone, Copy)]
pub(crate) struct CompactRename<'a> {
    /// The live buffer, fully qualified — what the script renames AWAY.
    pub(crate) from_fqtn: &'a str,
    /// The bare table name it becomes.
    pub(crate) to_bare: &'a str,
}

/// The `ALTER TABLE … RENAME TO …` line, or nothing on the recovery pass.
fn rename_stmt(rename: Option<CompactRename<'_>>) -> String {
    rename.map_or_else(String::new, |r| {
        format!("ALTER TABLE `{}` RENAME TO `{}`;\n", r.from_fqtn, r.to_bare)
    })
}

/// ONE multi-statement job that compacts a base whose partition key is a DAY column.
pub(crate) fn compact_script_sql(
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
        touched_days_script(changes_fqtn, base_fqtn, &pk_refs, col, ty, key0)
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
pub(crate) enum CompactArm<'a> {
    /// One scripted job; `day_column` is the DATE-pruned column, `None` for an unbounded MERGE.
    Scripted { day_column: Option<&'a str> },
    /// Hour/month/year or integer-range keys: probe, one MERGE per window, then DROP.
    Windowed,
}

impl<'a> CompactArm<'a> {
    /// The day column a recovered leftover's script prunes by; unbounded off the scripted arm.
    pub(crate) fn recovery_day_column(self) -> Option<&'a str> {
        match self {
            CompactArm::Scripted { day_column } => day_column,
            CompactArm::Windowed => None,
        }
    }
}

/// Picks the compaction arm for a base partitioned on `key` (unpartitioned or a load date prunes nothing).
pub(crate) fn compact_arm(key: Option<&crate::load::plan::PartitionKey>) -> CompactArm<'_> {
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
