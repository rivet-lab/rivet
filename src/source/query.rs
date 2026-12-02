//! Shared SQL builder for incremental extraction (ADR-0007 / Epic D).

use crate::config::{IncrementalCursorMode, SourceType};
use crate::plan::IncrementalCursorPlan;
use crate::sql::{alias, derived, quote_ident};
use crate::types::CursorState;

/// Output of [`build_incremental_query`]: SQL text with an optional cursor bind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BuiltQuery {
    /// SQL text.
    pub sql: String,
    /// Cursor value to bind at position 1, if any.
    pub cursor_param: Option<String>,
}

impl BuiltQuery {
    fn without_param(sql: String) -> Self {
        Self {
            sql,
            cursor_param: None,
        }
    }
}

/// Build the effective extraction query for a base query + optional incremental cursor.
pub(crate) fn build_incremental_query(
    base_query: &str,
    incremental: Option<&IncrementalCursorPlan>,
    cursor: Option<&CursorState>,
    source_type: SourceType,
) -> BuiltQuery {
    let Some(plan) = incremental else {
        return BuiltQuery::without_param(base_query.to_string());
    };

    let cursor_value = cursor.and_then(|c| c.last_cursor_value.as_deref());
    let primary = quote_ident(source_type, &plan.primary_column);

    let rivet = alias(source_type, "_rivet");
    let from_rivet = derived(source_type, "_rivet");
    let prefix = match plan.mode {
        IncrementalCursorMode::SingleColumn => String::new(),
        IncrementalCursorMode::Coalesce => format!("{rivet}."),
    };
    let prefix = prefix.as_str();
    let cursor = cursor_expr(plan, prefix, source_type);
    let bare = cursor_expr(plan, "", source_type);

    let mut preds: Vec<String> = Vec::new();
    let mut cursor_param = None;
    if let Some(val) = cursor_value {
        let (rhs, param) = cursor_rhs(
            source_type,
            val,
            KeyOf {
                base: base_query,
                expr: &bare,
            },
        );
        preds.push(format!("{cursor} > {rhs}"));
        cursor_param = param;
    }
    if let Some(settle) = &plan.settle {
        preds.extend(settle_predicates(
            plan,
            settle.column.as_deref(),
            settle.after_secs,
            prefix,
            base_query,
            cursor_value,
            source_type,
        ));
    }
    let where_clause = if preds.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", preds.join(" AND "))
    };

    let sql = match plan.mode {
        IncrementalCursorMode::SingleColumn => format!(
            "SELECT * FROM ({base}) {from_rivet}{where_clause} ORDER BY {primary}",
            base = base_query,
        ),
        IncrementalCursorMode::Coalesce => {
            let fallback = quote_ident(source_type, coalesce_fallback(plan));
            let synthetic = quote_ident(
                source_type,
                IncrementalCursorPlan::RIVET_COALESCE_CURSOR_COL,
            );
            format!(
                "SELECT {rivet}.*, {cursor} AS {synthetic} FROM ({base}) {from_rivet}{where_clause} \
                 ORDER BY {cursor}, {rivet}.{primary}, {rivet}.{fallback}",
                base = base_query,
            )
        }
    };
    BuiltQuery { sql, cursor_param }
}

fn coalesce_fallback(plan: &IncrementalCursorPlan) -> &str {
    plan.fallback_column
        .as_deref()
        .expect("coalesce requires fallback_column (enforced by Config::validate)")
}

/// The cursor expression (primary column or its COALESCE) over a table prefix.
fn cursor_expr(plan: &IncrementalCursorPlan, prefix: &str, source_type: SourceType) -> String {
    let primary = quote_ident(source_type, &plan.primary_column);
    match plan.mode {
        IncrementalCursorMode::SingleColumn => format!("{prefix}{primary}"),
        IncrementalCursorMode::Coalesce => {
            let fallback = quote_ident(source_type, coalesce_fallback(plan));
            format!("COALESCE({prefix}{primary}, {prefix}{fallback})")
        }
    }
}

/// Settle predicates: the row has aged past `after_secs`, and when the settle column is not the cursor, the cursor stays below the first still-settling row.
fn settle_predicates(
    plan: &IncrementalCursorPlan,
    settle_column: Option<&str>,
    after_secs: u64,
    prefix: &str,
    base_query: &str,
    last: Option<&str>,
    source_type: SourceType,
) -> Vec<String> {
    let threshold = settle_threshold(source_type, after_secs);
    let target = |pre: &str| match settle_column {
        Some(c) => format!("{pre}{}", quote_ident(source_type, c)),
        None => cursor_expr(plan, pre, source_type),
    };
    let t = target(prefix);
    let mut preds = vec![format!("({t} IS NULL OR {t} < {threshold})")];

    let settle_is_cursor = match (settle_column, plan.mode) {
        (None, _) => true,
        (Some(c), IncrementalCursorMode::SingleColumn) => c == plan.primary_column,
        (Some(_), IncrementalCursorMode::Coalesce) => false,
    };
    if !settle_is_cursor {
        let young_ref = format!("{}.", alias(source_type, "_rivet_young"));
        let young = cursor_expr(plan, &young_ref, source_type);
        let mut young_where = vec![format!("{young} IS NOT NULL")];
        if let Some(v) = last {
            let bare = cursor_expr(plan, "", source_type);
            let of = KeyOf {
                base: base_query,
                expr: &bare,
            };
            young_where.push(format!("{young} > {}", inline_literal(source_type, v, of)));
        }
        young_where.push(format!("{} >= {threshold}", target(&young_ref)));
        preds.push(format!(
            "{cursor} < ALL (SELECT {young} FROM ({base_query}) {from_young} WHERE {cond})",
            from_young = derived(source_type, "_rivet_young"),
            cursor = cursor_expr(plan, prefix, source_type),
            cond = young_where.join(" AND "),
        ));
    }
    preds
}

/// `now − after_secs` on the source clock (every engine reads in a UTC session).
fn settle_threshold(source_type: SourceType, after_secs: u64) -> String {
    match source_type {
        SourceType::Mysql => format!("(NOW() - INTERVAL {after_secs} SECOND)"),
        SourceType::Postgres => format!("(now() - INTERVAL '{after_secs} seconds')"),
        SourceType::Mssql => format!("DATEADD(SECOND, -{after_secs}, SYSUTCDATETIME())"),
        SourceType::Oracle => {
            format!("(SYS_EXTRACT_UTC(SYSTIMESTAMP) - NUMTODSINTERVAL({after_secs}, 'SECOND'))")
        }
        SourceType::Mongo => unreachable!(
            "settle_threshold: MongoDB incremental cursor is not a SQL path (guarded by full-mode-only validation)"
        ),
    }
}

/// Pick the right query builder for an export request.
pub(crate) fn build_export_query(
    request: &crate::source::ExportRequest<'_>,
    source_type: SourceType,
) -> anyhow::Result<BuiltQuery> {
    Ok(match (request.page_limit, request.incremental) {
        (Some(limit), Some(plan)) if !request.key_rest.is_empty() => {
            let key: Vec<&str> = std::iter::once(plan.primary_column.as_str())
                .chain(request.key_rest.iter().map(String::as_str))
                .collect();
            let tuple = |v: &str| key_tuple_values(v, key.len(), request.key_range);
            let cursor = request.cursor.and_then(|c| c.last_cursor_value.as_deref());
            let last = cursor.map(tuple).transpose()?;
            let upper = request.upper_bound.map(tuple).transpose()?;
            build_tuple_keyset_query(
                request.query,
                &key,
                last.as_deref(),
                upper.as_deref(),
                limit,
                source_type,
            )
        }
        (Some(limit), Some(plan)) => {
            let cursor = request.cursor.and_then(|c| c.last_cursor_value.as_deref());
            match request.upper_bound {
                None => build_keyset_query(
                    request.query,
                    &plan.primary_column,
                    cursor,
                    limit,
                    source_type,
                ),
                Some(_) => build_keyset_query_bounded(
                    request.query,
                    &plan.primary_column,
                    cursor,
                    request.upper_bound,
                    limit,
                    source_type,
                ),
            }
        }
        _ => build_incremental_query(
            request.query,
            request.incremental,
            request.cursor,
            source_type,
        ),
    })
}

/// The values of a stored composite-key cursor, refused unless it is a JSON array of `arity` strings, or of a leading part when `prefix`.
fn key_tuple_values(cursor: &str, arity: usize, prefix: bool) -> anyhow::Result<Vec<String>> {
    match serde_json::from_str::<Vec<String>>(cursor) {
        Ok(values) if values.len() == arity || (prefix && (1..arity).contains(&values.len())) => {
            Ok(values)
        }
        _ => crate::rivet_bail!(
            crate::error::codes::STATE_CURSOR_INCOMPARABLE,
            "the stored keyset cursor `{cursor}` is not a value tuple of the {arity}-column \
             `chunk_by_key`; nothing was read"
        ),
    }
}

/// One keyset page over a composite key: rows past the `last` tuple and up to the `upper` tuple, in key order.
pub(crate) fn build_tuple_keyset_query(
    base_query: &str,
    key: &[&str],
    last: Option<&[String]>,
    upper: Option<&[String]>,
    limit: usize,
    source_type: SourceType,
) -> BuiltQuery {
    let cols: Vec<String> = key.iter().map(|k| quote_ident(source_type, k)).collect();
    let order = cols.join(", ");
    let lits = |vals: &[String]| -> Vec<String> {
        vals.iter()
            .zip(&cols)
            .map(|(v, col)| {
                let of = KeyOf {
                    base: base_query,
                    expr: col,
                };
                inline_literal(source_type, v, of)
            })
            .collect()
    };
    let preds: Vec<String> = [
        last.map(|v| tuple_after(cols.get(..v.len()).unwrap_or_default(), &lits(v))),
        upper.map(|v| tuple_at_most(cols.get(..v.len()).unwrap_or_default(), &lits(v))),
    ]
    .into_iter()
    .flatten()
    .collect();
    let filter = if preds.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", preds.join(" AND "))
    };
    BuiltQuery::without_param(format!(
        "SELECT * FROM ({base}) {from_rivet}{filter} ORDER BY {order} {page}",
        from_rivet = derived(source_type, "_rivet"),
        base = base_query,
        page = page_limit_clause(source_type, limit),
    ))
}

/// `(c1, .., cn) > (v1, .., vn)` spelled so a leading-column index range bounds the scan on every engine.
fn tuple_after(cols: &[String], lits: &[String]) -> String {
    match (cols, lits) {
        ([c], [v]) => format!("{c} > {v}"),
        ([c, cs @ ..], [v, vs @ ..]) => {
            format!("{c} >= {v} AND ({c} > {v} OR ({}))", tuple_after(cs, vs))
        }
        _ => unreachable!("tuple_after: key and cursor arity are checked by key_tuple_values"),
    }
}

/// `(c1, .., cn) <= (v1, .., vn)` spelled so a leading-column index range bounds the scan on every engine.
fn tuple_at_most(cols: &[String], lits: &[String]) -> String {
    match (cols, lits) {
        ([c], [v]) => format!("{c} <= {v}"),
        ([c, cs @ ..], [v, vs @ ..]) => {
            format!("{c} <= {v} AND ({c} < {v} OR ({}))", tuple_at_most(cs, vs))
        }
        _ => unreachable!("tuple_at_most: key and bound arity are checked by key_tuple_values"),
    }
}

/// Build one keyset (seek) pagination page (OPT-4).
pub(crate) fn build_keyset_query(
    base_query: &str,
    key_column: &str,
    last: Option<&str>,
    limit: usize,
    source_type: SourceType,
) -> BuiltQuery {
    build_keyset_query_bounded(base_query, key_column, last, None, limit, source_type)
}

/// Keyset page with an optional INCLUSIVE upper bound `<= upper`.
pub(crate) fn build_keyset_query_bounded(
    base_query: &str,
    key_column: &str,
    last: Option<&str>,
    upper: Option<&str>,
    limit: usize,
    source_type: SourceType,
) -> BuiltQuery {
    let key = quote_ident(source_type, key_column);
    let page = page_limit_clause(source_type, limit);
    let of = KeyOf {
        base: base_query,
        expr: &key,
    };
    let upper_pred = |joiner: &str| match upper {
        Some(hi) => format!(
            "{joiner}{k} <= {lit}",
            k = key,
            lit = inline_literal(source_type, hi, of)
        ),
        None => String::new(),
    };
    match last {
        Some(val) => {
            let (rhs, cursor_param) = cursor_rhs(source_type, val, of);
            BuiltQuery {
                sql: format!(
                    "SELECT * FROM ({base}) {from_rivet} WHERE {k} > {rhs}{up} ORDER BY {k} {page}",
                    from_rivet = derived(source_type, "_rivet"),
                    base = base_query,
                    k = key,
                    up = upper_pred(" AND "),
                ),
                cursor_param,
            }
        }
        None => BuiltQuery::without_param(format!(
            "SELECT * FROM ({base}) {from_rivet}{where_up} ORDER BY {k} {page}",
            from_rivet = derived(source_type, "_rivet"),
            base = base_query,
            k = key,
            where_up = upper_pred(" WHERE "),
        )),
    }
}

/// Restrict a base query to a half-open key window `(lo, hi]`.
pub(crate) fn wrap_key_range(
    base_query: &str,
    key_column: &str,
    lo: Option<&str>,
    hi: Option<&str>,
    source_type: SourceType,
) -> String {
    if lo.is_none() && hi.is_none() {
        return base_query.to_string();
    }
    let key = quote_ident(source_type, key_column);
    let of = KeyOf {
        base: base_query,
        expr: &key,
    };
    let mut preds: Vec<String> = Vec::with_capacity(2);
    if let Some(lo) = lo {
        preds.push(format!("{key} > {}", inline_literal(source_type, lo, of)));
    }
    if let Some(hi) = hi {
        preds.push(format!("{key} <= {}", inline_literal(source_type, hi, of)));
    }
    format!(
        "SELECT * FROM ({base}) {from_split} WHERE {preds}",
        from_split = derived(source_type, "_rivet_split"),
        base = base_query,
        preds = preds.join(" AND "),
    )
}

/// The key expression a seek literal is compared against, and the query it ranges over.
#[derive(Clone, Copy)]
pub(crate) struct KeyOf<'a> {
    pub base: &'a str,
    pub expr: &'a str,
}

/// In-SQL literal for a key value, per dialect: the injection-safe inline form, never a bind param.
pub(crate) fn inline_literal(source_type: SourceType, value: &str, of: KeyOf) -> String {
    match source_type {
        SourceType::Mysql => escape_mysql_literal(value),
        SourceType::Postgres => escape_pg_literal(&pg_seek_text(value)),
        SourceType::Mssql => mssql_cursor_literal(value, of),
        SourceType::Oracle => match oracle_seek_text(value) {
            Some(text) => format!(
                "TO_TIMESTAMP({}, '{ORACLE_SIGNED_TIMESTAMP_FORMAT}')",
                escape_oracle_literal(&text)
            ),
            None => escape_oracle_literal(value),
        },
        SourceType::Mongo => unreachable!(
            "inline_literal: MongoDB keyset paging is not a SQL path (guarded by full-mode-only validation)"
        ),
    }
}

/// Dialect-appropriate "first N rows after the ORDER BY" clause for keyset pages.
fn page_limit_clause(source_type: SourceType, limit: usize) -> String {
    match source_type {
        SourceType::Postgres | SourceType::Mysql => format!("LIMIT {limit}"),
        SourceType::Mssql => format!("OFFSET 0 ROWS FETCH NEXT {limit} ROWS ONLY"),
        SourceType::Oracle => format!("FETCH FIRST {limit} ROWS ONLY"),
        SourceType::Mongo => unreachable!(
            "page_limit_clause: MongoDB keyset paging is not a SQL path (guarded by full-mode-only validation)"
        ),
    }
}

/// `base` limited to its first row, as a derived table every dialect accepts.
pub(crate) fn first_row_probe_sql(source_type: SourceType, base: &str) -> String {
    match source_type {
        SourceType::Mssql => format!("SELECT TOP (1) * FROM ({base}) rivet_probe"),
        other => format!(
            "SELECT * FROM ({base}) rivet_probe {}",
            page_limit_clause(other, 1)
        ),
    }
}

/// Produce the `>` right-hand side for the cursor predicate plus any bind value.
fn cursor_rhs(source_type: SourceType, value: &str, of: KeyOf) -> (String, Option<String>) {
    match source_type {
        SourceType::Mysql => ("?".to_string(), Some(value.to_string())),
        SourceType::Postgres => (escape_pg_literal(&pg_seek_text(value)), None),
        SourceType::Mssql => (mssql_cursor_literal(value, of), None),
        SourceType::Oracle => match oracle_seek_text(value) {
            Some(text) => (
                format!("TO_TIMESTAMP(:1, '{ORACLE_SIGNED_TIMESTAMP_FORMAT}')"),
                Some(text),
            ),
            None => (":1".to_string(), Some(value.to_string())),
        },
        SourceType::Mongo => unreachable!(
            "cursor_rhs: MongoDB incremental cursor is not a SQL path (guarded by full-mode-only validation)"
        ),
    }
}

/// Oracle's signed-year timestamp input format, the one that reads a BC year.
const ORACLE_SIGNED_TIMESTAMP_FORMAT: &str = "SYYYY-MM-DD\"T\"HH24:MI:SS.FF";

/// A date or timestamp text whose chrono year is BC (zero or below) or past 9999: the year, the `MM-DD` and the time tail.
struct FarYear<'a> {
    year: i64,
    month_day: &'a str,
    tail: &'a str,
}

/// The fields of `value` when it is a date or timestamp text with a year outside 1..=9999, else `None`.
fn far_year(value: &str) -> Option<FarYear<'_>> {
    if seeded!("keyset-far-year-seek-literal", true, false) {
        return None;
    }
    let (negative, body) = match value.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, value.strip_prefix('+').unwrap_or(value)),
    };
    let (digits, rest) = body.split_once('-')?;
    if digits.len() < 4 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let magnitude: i64 = digits.parse().ok()?;
    let year = if negative { -magnitude } else { magnitude };
    if (1..=9999).contains(&year) {
        return None;
    }
    let month_day = rest.get(..5)?;
    let (month, day) = month_day.split_once('-')?;
    let in_range = |text: &str, top: u8| {
        text.len() == 2
            && text.bytes().all(|b| b.is_ascii_digit())
            && (1..=top).contains(&text.parse::<u8>().unwrap_or(0))
    };
    if !(in_range(month, 12) && in_range(day, 31)) {
        return None;
    }
    let tail = rest.get(5..)?;
    (tail.is_empty() || is_time_tail(tail)).then_some(FarYear {
        year,
        month_day,
        tail,
    })
}

/// True for `T` or a space, then `hh:mm:ss`, an optional `.digits` and an optional `+hh[:mm]` or `-hh[:mm]` zone.
fn is_time_tail(tail: &str) -> bool {
    let Some(clock) = tail.strip_prefix(['T', ' ']) else {
        return false;
    };
    let shape = |text: &str, mask: &[u8]| {
        text.len() == mask.len()
            && text.bytes().zip(mask).all(|(b, m)| match m {
                b'9' => b.is_ascii_digit(),
                _ => b == *m,
            })
    };
    let (time, zone) = match clock.find(['+', '-']) {
        Some(at) => clock.split_at(at),
        None => (clock, ""),
    };
    let (hms, fraction) = time.split_once('.').unwrap_or((time, "0"));
    let zone_ok = zone.is_empty() || shape(&zone[1..], b"99") || shape(&zone[1..], b"99:99");
    shape(hms, b"99:99:99")
        && !fraction.is_empty()
        && fraction.bytes().all(|b| b.is_ascii_digit())
        && zone_ok
}

/// The PostgreSQL text of a seek value: a BC year spelled `YYYY-MM-DD[ time] BC` and a year past 9999 unsigned, every other text as it is.
fn pg_seek_text(value: &str) -> String {
    let Some(far) = far_year(value) else {
        return value.to_string();
    };
    let tail = far.tail.replacen('T', " ", 1);
    match far.year {
        y if y <= 0 => format!("{:04}-{}{tail} BC", 1 - y, far.month_day),
        y => format!("{y}-{}{tail}", far.month_day),
    }
}

/// The Oracle signed-year text of a BC timestamp seek value (Oracle has no year 0, so chrono 0 is -1); `None` for every other text.
fn oracle_seek_text(value: &str) -> Option<String> {
    let far = far_year(value)
        .filter(|f| f.year <= 0 && f.tail.starts_with('T') && f.tail.contains('.'))?;
    Some(format!(
        "-{:04}-{}{}",
        1 - far.year,
        far.month_day,
        far.tail
    ))
}

/// Quote `s` as an Oracle VARCHAR2 literal (`'` doubled).
pub(crate) fn escape_oracle_literal(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// A T-SQL literal: a timestamp (`T` or space form) is typed `DATETIME2(7)` in ISO `T` form (fraction rounded to 100 ns), so it parses the same under any `DATEFORMAT`.
fn mssql_cursor_literal(value: &str, of: KeyOf) -> String {
    use chrono::DurationRound;
    let iso = value.replacen(' ', "T", 1);
    let Ok(dt) = chrono::NaiveDateTime::parse_from_str(&iso, "%Y-%m-%dT%H:%M:%S%.f") else {
        return mssql_text_literal(value, of);
    };
    let fitted = dt
        .duration_round(chrono::TimeDelta::nanoseconds(100))
        .map_or(iso, |r| {
            let mut s = r.format("%Y-%m-%dT%H:%M:%S%.9f").to_string();
            s.truncate(s.len() - 2);
            s
        });
    format!("CAST({} AS DATETIME2(7))", escape_mssql_literal(&fitted))
}

/// A text key literal: plain `'…'` when ASCII, else `N'…'` read through `ISNULL` against the key itself so it takes the key's own type, code page and collation.
fn mssql_text_literal(value: &str, of: KeyOf) -> String {
    if seeded!("seek-literal-typed-by-value", true, false) {
        return escape_mssql_literal(value);
    }
    let lit = escape_mssql_literal(value);
    if value.is_ascii() {
        return lit;
    }
    format!(
        "ISNULL((SELECT TOP 1 {expr} FROM ({base}) {ty} WHERE 1 = 0), {lit})",
        expr = of.expr,
        base = of.base,
        ty = derived(SourceType::Mssql, "_rivet_ty"),
    )
}

/// Quote `s` as a T-SQL literal: `'…'` when ASCII, `N'…'` otherwise, `'` doubled.
pub(crate) fn escape_mssql_literal(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 4);
    out.push_str(if s.is_ascii() { "'" } else { "N'" });
    for c in s.chars() {
        if c == '\'' {
            out.push('\'');
        }
        out.push(c);
    }
    out.push('\'');
    out
}

/// Quote `s` as a MySQL `'…'` string literal, escaping `\` and `'` the MySQL default way (`\\`, `\'`).
pub(crate) fn escape_mysql_literal(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('\'');
    for c in s.chars() {
        match c {
            '\\' => out.push_str(r"\\"),
            '\'' => out.push_str(r"\'"),
            _ => out.push(c),
        }
    }
    out.push('\'');
    out
}

/// Quote `s` as a Postgres `E'…'` string literal, escaping both `'` and `\`.
pub(crate) fn escape_pg_literal(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 3);
    out.push_str("E'");
    for c in s.chars() {
        match c {
            '\\' => out.push_str(r"\\"),
            '\'' => out.push_str(r"\'"),
            _ => out.push(c),
        }
    }
    out.push('\'');
    out
}

#[cfg(test)]
mod tests {
    #[test]
    fn first_row_probe_sql_limits_each_dialect_to_one_row() {
        let q = "SELECT 1 AS a";
        assert_eq!(
            first_row_probe_sql(SourceType::Postgres, q),
            "SELECT * FROM (SELECT 1 AS a) rivet_probe LIMIT 1"
        );
        assert_eq!(
            first_row_probe_sql(SourceType::Mysql, q),
            "SELECT * FROM (SELECT 1 AS a) rivet_probe LIMIT 1"
        );
        assert_eq!(
            first_row_probe_sql(SourceType::Mssql, q),
            "SELECT TOP (1) * FROM (SELECT 1 AS a) rivet_probe"
        );
        assert_eq!(
            first_row_probe_sql(SourceType::Oracle, q),
            "SELECT * FROM (SELECT 1 AS a) rivet_probe FETCH FIRST 1 ROWS ONLY"
        );
    }

    use super::*;

    /// A composite keyset page orders by every key column and seeks past the last tuple.
    #[test]
    fn a_composite_keyset_page_seeks_past_the_last_tuple() {
        let first = build_tuple_keyset_query(
            "SELECT * FROM t",
            &["id", "kind"],
            None,
            None,
            10,
            SourceType::Postgres,
        );
        assert_eq!(
            first.sql,
            r#"SELECT * FROM (SELECT * FROM t) AS _rivet ORDER BY "id", "kind" LIMIT 10"#
        );
        let last = ["5".to_string(), "b'x".to_string(), "9".to_string()];
        let next = build_tuple_keyset_query(
            "SELECT * FROM t",
            &["a", "b", "c"],
            Some(&last),
            None,
            10,
            SourceType::Postgres,
        );
        assert_eq!(
            next.sql,
            "SELECT * FROM (SELECT * FROM t) AS _rivet WHERE \"a\" >= E'5' AND (\"a\" > E'5' OR \
             (\"b\" >= E'b\\'x' AND (\"b\" > E'b\\'x' OR (\"c\" > E'9')))) ORDER BY \"a\", \"b\", \"c\" LIMIT 10"
        );
    }

    /// A request carrying the rest of a composite key builds the tuple page, not the single-column one.
    #[test]
    fn a_request_with_a_key_rest_builds_the_tuple_page() {
        let tuning = crate::tuning::SourceTuning::from_config(None);
        let overrides = crate::types::ColumnOverrides::default();
        let rest = ["kind".to_string()];
        let cursor = cursor_with(Some(r#"["7","b"]"#));
        let key = single("id");
        let request =
            crate::source::ExportRequest::unwrapped("SELECT * FROM t", &tuning, &overrides)
                .with_incremental(Some(&key))
                .with_cursor(Some(&cursor))
                .with_key_rest(&rest)
                .with_page_limit(5);
        let built = build_export_query(&request, SourceType::Postgres).unwrap();
        assert!(
            built.sql.contains(r#"ORDER BY "id", "kind""#) && built.cursor_param.is_none(),
            "{}",
            built.sql
        );
    }

    /// A parallel range worker over a composite key seeks past its lead-only floor and stops at its lead-only ceiling.
    #[test]
    fn a_composite_range_page_seeks_past_its_floor_and_stops_at_its_ceiling() {
        let tuning = crate::tuning::SourceTuning::from_config(None);
        let overrides = crate::types::ColumnOverrides::default();
        let rest = ["kind".to_string()];
        let key = single("id");
        for (floor, upper, want) in [
            (
                Some(r#"["3"]"#),
                Some(r#"["9"]"#),
                r#"WHERE "id" > E'3' AND "id" <= E'9' ORDER BY"#,
            ),
            (
                Some(r#"["3","b"]"#),
                Some(r#"["9"]"#),
                r#"WHERE "id" >= E'3' AND ("id" > E'3' OR ("kind" > E'b')) AND "id" <= E'9' ORDER BY"#,
            ),
            (None, Some(r#"["9"]"#), r#"WHERE "id" <= E'9' ORDER BY"#),
            (Some(r#"["3"]"#), None, r#"WHERE "id" > E'3' ORDER BY"#),
            (
                None,
                Some(r#"["9","m"]"#),
                r#"WHERE "id" <= E'9' AND ("id" < E'9' OR ("kind" <= E'm')) ORDER BY"#,
            ),
        ] {
            let cursor = cursor_with(floor);
            let request =
                crate::source::ExportRequest::unwrapped("SELECT * FROM t", &tuning, &overrides)
                    .with_incremental(Some(&key))
                    .with_cursor(Some(&cursor))
                    .with_key_rest(&rest)
                    .with_upper_bound(upper)
                    .with_key_range(true)
                    .with_page_limit(5);
            let built = build_export_query(&request, SourceType::Postgres).unwrap();
            assert!(
                built.sql.contains(want),
                "{floor:?} {upper:?}: {}",
                built.sql
            );
        }
    }

    /// Only a range worker's floor may name a leading part of the composite key.
    #[test]
    fn a_lead_only_composite_cursor_is_read_only_by_a_range_worker() {
        assert_eq!(key_tuple_values(r#"["1"]"#, 2, true).unwrap(), vec!["1"]);
        for bad in [r#"[]"#, r#"["1","a","x"]"#] {
            let err = key_tuple_values(bad, 2, true).expect_err(bad);
            crate::error::assert_coded(&err, "RIVET_STATE_CURSOR_INCOMPARABLE", 5);
        }
        let tuning = crate::tuning::SourceTuning::from_config(None);
        let overrides = crate::types::ColumnOverrides::default();
        let rest = ["kind".to_string()];
        let key = single("id");
        let cursor = cursor_with(Some(r#"["3"]"#));
        let request =
            crate::source::ExportRequest::unwrapped("SELECT * FROM t", &tuning, &overrides)
                .with_incremental(Some(&key))
                .with_cursor(Some(&cursor))
                .with_key_rest(&rest)
                .with_page_limit(5);
        let err = build_export_query(&request, SourceType::Postgres).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_STATE_CURSOR_INCOMPARABLE", 5);
    }

    /// A stored cursor that is not a tuple of the key's arity is refused as incomparable.
    #[test]
    fn a_composite_keyset_cursor_of_the_wrong_shape_is_refused() {
        for bad in ["42", r#"["1"]"#, r#"["1","a","x"]"#, r#"[1,"a"]"#] {
            let err = key_tuple_values(bad, 2, false).expect_err(bad);
            crate::error::assert_coded(&err, "RIVET_STATE_CURSOR_INCOMPARABLE", 5);
        }
        assert_eq!(
            key_tuple_values(r#"["1","a"]"#, 2, false).unwrap(),
            vec!["1", "a"]
        );
    }

    #[test]
    fn an_oracle_literal_is_varchar2_with_doubled_quotes() {
        assert_eq!(escape_oracle_literal("it's"), "'it''s'");
        assert_eq!(
            escape_oracle_literal("2024-01-01T00:00:00.000000"),
            "'2024-01-01T00:00:00.000000'"
        );
    }

    fn cursor_with(val: Option<&str>) -> CursorState {
        CursorState {
            export_name: "t".into(),
            last_cursor_value: val.map(str::to_string),
            last_run_at: None,
            cursor_column: None,
        }
    }

    fn single(col: &str) -> IncrementalCursorPlan {
        IncrementalCursorPlan {
            primary_column: col.into(),
            fallback_column: None,
            mode: IncrementalCursorMode::SingleColumn,
            settle: None,
        }
    }

    fn coalesce(p: &str, f: &str) -> IncrementalCursorPlan {
        IncrementalCursorPlan {
            primary_column: p.into(),
            fallback_column: Some(f.into()),
            mode: IncrementalCursorMode::Coalesce,
            settle: None,
        }
    }

    fn settled(mut plan: IncrementalCursorPlan, column: Option<&str>) -> IncrementalCursorPlan {
        plan.settle = Some(crate::plan::SettlePlan {
            column: column.map(str::to_string),
            after_secs: 3600,
        });
        plan
    }

    #[test]
    fn none_returns_base_query() {
        let q = build_incremental_query("SELECT 1", None, None, SourceType::Postgres);
        assert_eq!(q.sql, "SELECT 1");
        assert_eq!(q.cursor_param, None);
    }

    #[test]
    fn single_column_first_run_has_no_param() {
        let p = single("updated_at");
        let q = build_incremental_query(
            "SELECT * FROM t",
            Some(&p),
            Some(&cursor_with(None)),
            SourceType::Postgres,
        );
        assert!(q.sql.contains("ORDER BY \"updated_at\""), "{}", q.sql);
        assert!(!q.sql.contains("WHERE"), "{}", q.sql);
        assert_eq!(q.cursor_param, None);
    }

    #[test]
    fn single_column_mysql_uses_question_mark_placeholder() {
        let p = single("id");
        let q = build_incremental_query(
            "SELECT * FROM t",
            Some(&p),
            Some(&cursor_with(Some("42"))),
            SourceType::Mysql,
        );
        assert!(q.sql.contains("WHERE `id` > ?"), "{}", q.sql);
        assert!(
            !q.sql.contains("'42'"),
            "cursor must not appear inline: {}",
            q.sql
        );
        assert_eq!(q.cursor_param.as_deref(), Some("42"));
    }

    #[test]
    fn a_mysql_literal_escapes_the_quote_and_the_backslash() {
        assert_eq!(escape_mysql_literal("250001"), "'250001'");
        assert_eq!(escape_mysql_literal("O'Brien"), r"'O\'Brien'");
        assert_eq!(escape_mysql_literal(r"C:\tmp"), r"'C:\\tmp'");
        assert_eq!(escape_mysql_literal("'; DROP --"), r"'\'; DROP --'");
    }

    /// A page limit with a key plan builds a keyset page, bounded above for a parallel worker.
    #[test]
    fn a_page_limit_with_a_key_plan_builds_a_keyset_page() {
        use crate::config::IncrementalCursorMode;
        let plan = crate::plan::IncrementalCursorPlan {
            primary_column: "id".into(),
            fallback_column: None,
            mode: IncrementalCursorMode::SingleColumn,
            settle: None,
        };
        let tuning = crate::tuning::SourceTuning::from_config(None);
        let overrides = Default::default();
        let request = |page_limit, upper_bound| crate::source::ExportRequest {
            query: "SELECT * FROM t",
            catalog_hint_query: None,
            incremental: Some(&plan),
            cursor: None,
            tuning: &tuning,
            column_overrides: &overrides,
            page_limit,
            base_relation: None,
            upper_bound,
            key_rest: &[],
            key_range: false,
        };
        let page = build_export_query(&request(Some(100), None), SourceType::Postgres).unwrap();
        assert_eq!(
            page.sql,
            build_keyset_query("SELECT * FROM t", "id", None, 100, SourceType::Postgres).sql
        );
        let bounded =
            build_export_query(&request(Some(100), Some("500")), SourceType::Postgres).unwrap();
        assert_eq!(
            bounded.sql,
            build_keyset_query_bounded(
                "SELECT * FROM t",
                "id",
                None,
                Some("500"),
                100,
                SourceType::Postgres
            )
            .sql
        );
        assert_ne!(page.sql, bounded.sql);
        let whole = build_export_query(&request(None, None), SourceType::Postgres).unwrap();
        assert_eq!(
            whole.sql,
            build_incremental_query("SELECT * FROM t", Some(&plan), None, SourceType::Postgres).sql
        );
        assert_ne!(whole.sql, page.sql);
    }

    #[test]
    fn escape_pg_literal_basic() {
        assert_eq!(escape_pg_literal("hello"), r"E'hello'");
        assert_eq!(escape_pg_literal("O'Brien"), r"E'O\'Brien'");
        assert_eq!(escape_pg_literal(r"C:\tmp"), r"E'C:\\tmp'");
        assert_eq!(escape_pg_literal(r"'; DROP --"), r"E'\'; DROP --'");
    }

    const SEEK_KEY: KeyOf<'static> = KeyOf {
        base: "SELECT * FROM t",
        expr: "k",
    };

    /// A BC or past-9999 year reaches PostgreSQL and Oracle in the form each server parses.
    #[test]
    fn far_year_seek_values_take_each_engines_own_form() {
        let pg = |v: &str| inline_literal(SourceType::Postgres, v, SEEK_KEY);
        assert_eq!(pg("-0001-04-26"), "E'0002-04-26 BC'");
        assert_eq!(pg("0000-01-01"), "E'0001-01-01 BC'");
        assert_eq!(
            pg("-0002-11-30T01:02:03.000456"),
            "E'0003-11-30 01:02:03.000456 BC'"
        );
        assert_eq!(pg("+10000-01-02"), "E'10000-01-02'");
        assert_eq!(
            pg("12345-01-02T00:00:00.000000"),
            "E'12345-01-02 00:00:00.000000'"
        );
        let or = |v: &str| inline_literal(SourceType::Oracle, v, SEEK_KEY);
        assert_eq!(
            or("-0001-04-26T00:00:00.000000"),
            "TO_TIMESTAMP('-0002-04-26T00:00:00.000000', 'SYYYY-MM-DD\"T\"HH24:MI:SS.FF')"
        );
        assert_eq!(
            or("0000-01-01T00:00:00.000000000"),
            "TO_TIMESTAMP('-0001-01-01T00:00:00.000000000', 'SYYYY-MM-DD\"T\"HH24:MI:SS.FF')"
        );
        let (rhs, bind) = cursor_rhs(SourceType::Oracle, "-0001-04-26T00:00:00.000000", SEEK_KEY);
        assert_eq!(rhs, "TO_TIMESTAMP(:1, 'SYYYY-MM-DD\"T\"HH24:MI:SS.FF')");
        assert_eq!(bind.as_deref(), Some("-0002-04-26T00:00:00.000000"));
        let (rhs, bind) = cursor_rhs(SourceType::Postgres, "-0001-04-26", SEEK_KEY);
        assert_eq!((rhs.as_str(), bind), ("E'0002-04-26 BC'", None));
    }

    /// Every seek value that is not a far-year date or timestamp text reaches the server exactly as before.
    #[test]
    fn seek_values_next_to_a_far_year_are_unchanged() {
        let neighbours = [
            "2024-03-15",
            "0001-01-01",
            "9999-12-31",
            "0001-01-01T00:00:00.000000",
            "9999-12-31T23:59:59.999999",
            "1970-01-01 00:00:00+00",
            "-5",
            "-0001",
            "-0001-04",
            "-0001-04-2",
            "-0001-04-26x",
            "-0001-04-26 Tuesday",
            "-0001-04-26T",
            "0000-aa-bb",
            "abc-0001-04-26",
            "O'Brien",
            r"C:\tmp",
            "'; DROP --",
            "-é-0001-04-26",
            "-0001-04-é",
            "0000-00-00",
            "0000-13-01",
            "-0001-02-32",
            "-0001-00-10",
            "-0001-0é-26",
            "-0001-04-26Tééé:00",
            "",
        ];
        for v in neighbours {
            for ty in [SourceType::Mysql, SourceType::Postgres, SourceType::Oracle] {
                let expected = match ty {
                    SourceType::Mysql => escape_mysql_literal(v),
                    SourceType::Postgres => escape_pg_literal(v),
                    _ => escape_oracle_literal(v),
                };
                assert_eq!(inline_literal(ty, v, SEEK_KEY), expected, "{ty:?} {v:?}");
                let (rhs, bind) = cursor_rhs(ty, v, SEEK_KEY);
                match ty {
                    SourceType::Postgres => assert_eq!((rhs, bind), (escape_pg_literal(v), None)),
                    SourceType::Mysql => {
                        assert_eq!((rhs.as_str(), bind), ("?", Some(v.to_string())))
                    }
                    _ => assert_eq!((rhs.as_str(), bind), (":1", Some(v.to_string()))),
                }
            }
        }
    }

    /// A BC date key on Oracle (a timestamp text without a fraction) and on MySQL and SQL Server keeps its old form.
    #[test]
    fn far_year_text_is_left_alone_where_the_engine_cannot_hold_it() {
        for v in ["-0001-04-26", "0000-01-01T00:00:00"] {
            assert_eq!(
                inline_literal(SourceType::Mysql, v, SEEK_KEY),
                escape_mysql_literal(v)
            );
            assert_eq!(
                inline_literal(SourceType::Oracle, v, SEEK_KEY),
                escape_oracle_literal(v)
            );
            assert_eq!(
                inline_literal(SourceType::Mssql, v, SEEK_KEY),
                mssql_cursor_literal(v, SEEK_KEY)
            );
        }
    }

    #[test]
    fn single_column_postgres_embeds_escaped_literal() {
        let p = single("id");
        let q = build_incremental_query(
            "SELECT * FROM t",
            Some(&p),
            Some(&cursor_with(Some("42"))),
            SourceType::Postgres,
        );
        assert!(q.sql.contains("WHERE \"id\" > E'42'"), "{}", q.sql);
        assert_eq!(
            q.cursor_param, None,
            "Postgres path never binds — values are embedded as E'…' literals"
        );
    }

    #[test]
    fn cursor_value_with_quote_is_escaped_for_postgres() {
        let p = single("name");
        let q = build_incremental_query(
            "SELECT * FROM t",
            Some(&p),
            Some(&cursor_with(Some("O'Brien"))),
            SourceType::Postgres,
        );
        assert!(q.sql.contains(r"E'O\'Brien'"), "{}", q.sql);
        assert_eq!(q.cursor_param, None);
    }

    #[test]
    fn cursor_value_with_quote_is_bound_for_mysql() {
        let p = single("name");
        let q = build_incremental_query(
            "SELECT * FROM t",
            Some(&p),
            Some(&cursor_with(Some("O'Brien"))),
            SourceType::Mysql,
        );
        assert!(!q.sql.contains("O'Brien"), "{}", q.sql);
        assert!(q.sql.contains("> ?"), "{}", q.sql);
        assert_eq!(q.cursor_param.as_deref(), Some("O'Brien"));
    }

    #[test]
    fn postgres_injection_attempt_is_fully_escaped() {
        let p = single("tenant_id");
        let malicious = "'; DROP TABLE users; --";
        let q = build_incremental_query(
            "SELECT * FROM t",
            Some(&p),
            Some(&cursor_with(Some(malicious))),
            SourceType::Postgres,
        );
        let rhs_start = q.sql.find("> E'").expect("E'-quoted literal");
        let tail = &q.sql[rhs_start..];
        assert!(tail.starts_with("> E'\\';"), "payload not escaped: {tail}");
        assert!(tail.ends_with("--' ORDER BY \"tenant_id\""), "tail: {tail}");
        assert_eq!(q.cursor_param, None);
    }

    #[test]
    fn postgres_backslash_in_cursor_is_doubled() {
        let p = single("path");
        let q = build_incremental_query(
            "SELECT * FROM t",
            Some(&p),
            Some(&cursor_with(Some("C:\\data"))),
            SourceType::Postgres,
        );
        assert!(q.sql.contains(r"E'C:\\data'"), "{}", q.sql);
    }

    #[test]
    fn mysql_injection_attempt_goes_into_bind() {
        let p = single("tenant_id");
        let malicious = "'; DROP TABLE users; --";
        let q = build_incremental_query(
            "SELECT * FROM t",
            Some(&p),
            Some(&cursor_with(Some(malicious))),
            SourceType::Mysql,
        );
        assert!(!q.sql.contains("DROP TABLE"), "{}", q.sql);
        assert_eq!(q.cursor_param.as_deref(), Some(malicious));
    }

    #[test]
    fn coalesce_is_single_level_with_outer_order_by() {
        let p = coalesce("updated_at", "created_at");
        let q = build_incremental_query(
            "SELECT * FROM t",
            Some(&p),
            Some(&cursor_with(Some("2024-01-01"))),
            SourceType::Postgres,
        );
        assert!(
            q.sql.contains("AS \"_rivet_coalesced_cursor\""),
            "synthetic alias missing: {}",
            q.sql
        );
        let order_idx = q.sql.rfind("ORDER BY").expect("ORDER BY present");
        let last_select = q.sql.rfind("SELECT").expect("SELECT present");
        assert!(
            order_idx > last_select,
            "ORDER BY not at outer level: {}",
            q.sql
        );
        assert!(q.sql.contains("WHERE COALESCE"), "{}", q.sql);
        assert!(q.sql.contains("> E'2024-01-01'"), "{}", q.sql);
        assert_eq!(q.cursor_param, None);
    }

    #[test]
    fn keyset_first_page_orders_and_limits_no_where_no_param() {
        let q = build_keyset_query("SELECT * FROM t", "id", None, 1000, SourceType::Postgres);
        assert!(
            !q.sql.contains("WHERE"),
            "first page has no WHERE: {}",
            q.sql
        );
        assert!(q.sql.contains("ORDER BY \"id\""), "{}", q.sql);
        assert!(q.sql.contains("LIMIT 1000"), "{}", q.sql);
        assert_eq!(q.cursor_param, None);
    }

    #[test]
    fn keyset_bounded_upper_is_inline_cursor_stays_the_only_bind() {
        let q = build_keyset_query_bounded(
            "SELECT * FROM t",
            "id",
            Some("100"),
            Some("250001"),
            500,
            SourceType::Mysql,
        );
        assert!(
            q.sql.contains("WHERE `id` > ? AND `id` <= '250001'"),
            "cursor bound `?`, upper inline: {}",
            q.sql
        );
        assert_eq!(
            q.cursor_param.as_deref(),
            Some("100"),
            "only the cursor binds; the upper is inline"
        );
        let first = build_keyset_query_bounded(
            "SELECT * FROM t",
            "id",
            None,
            Some("250001"),
            500,
            SourceType::Postgres,
        );
        assert!(
            first.sql.contains("WHERE \"id\" <= E'250001'"),
            "bounded first page carries only the upper: {}",
            first.sql
        );
        assert_eq!(first.cursor_param, None);
        let seq = build_keyset_query_bounded(
            "SELECT * FROM t",
            "id",
            Some("9"),
            None,
            10,
            SourceType::Postgres,
        );
        assert!(
            !seq.sql.contains("<="),
            "no upper → no <= clause: {}",
            seq.sql
        );
    }

    #[test]
    fn keyset_mssql_uses_offset_fetch_with_bracket_quoting() {
        let first = build_keyset_query("SELECT * FROM t", "id", None, 1000, SourceType::Mssql);
        assert!(!first.sql.contains("WHERE"), "{}", first.sql);
        assert!(first.sql.contains("ORDER BY [id]"), "{}", first.sql);
        assert!(
            first
                .sql
                .contains("OFFSET 0 ROWS FETCH NEXT 1000 ROWS ONLY"),
            "T-SQL has no LIMIT: {}",
            first.sql
        );
        assert!(!first.sql.contains("LIMIT"), "{}", first.sql);

        let next = build_keyset_query(
            "SELECT * FROM t",
            "id",
            Some("00000000-0000-0000-0000-000000000001"),
            500,
            SourceType::Mssql,
        );
        assert!(next.sql.contains("WHERE [id] > '"), "{}", next.sql);
        assert!(
            next.sql.contains("OFFSET 0 ROWS FETCH NEXT 500 ROWS ONLY"),
            "{}",
            next.sql
        );
        assert_eq!(next.cursor_param, None);
    }

    #[test]
    fn keyset_subsequent_page_mysql_binds_value() {
        let q = build_keyset_query("SELECT * FROM t", "id", Some("42"), 500, SourceType::Mysql);
        assert!(q.sql.contains("WHERE `id` > ?"), "{}", q.sql);
        assert!(q.sql.contains("ORDER BY `id`"), "{}", q.sql);
        assert!(q.sql.contains("LIMIT 500"), "{}", q.sql);
        assert!(
            !q.sql.contains("'42'"),
            "value must not be inlined: {}",
            q.sql
        );
        assert_eq!(q.cursor_param.as_deref(), Some("42"));
    }

    #[test]
    fn keyset_subsequent_page_postgres_embeds_escaped_literal() {
        let q = build_keyset_query(
            "SELECT * FROM t",
            "uuid",
            Some("a-b-c"),
            500,
            SourceType::Postgres,
        );
        assert!(q.sql.contains("WHERE \"uuid\" > E'a-b-c'"), "{}", q.sql);
        assert!(q.sql.contains("ORDER BY \"uuid\""), "{}", q.sql);
        assert!(q.sql.contains("LIMIT 500"), "{}", q.sql);
        assert_eq!(q.cursor_param, None);
    }

    #[test]
    fn keyset_value_with_quote_is_escaped_pg_and_bound_mysql() {
        let evil = "O'Brien";
        let pg = build_keyset_query("SELECT * FROM t", "k", Some(evil), 10, SourceType::Postgres);
        assert!(pg.sql.contains(r"E'O\'Brien'"), "{}", pg.sql);
        assert_eq!(pg.cursor_param, None);

        let my = build_keyset_query("SELECT * FROM t", "k", Some(evil), 10, SourceType::Mysql);
        assert!(
            !my.sql.contains("O'Brien"),
            "value must be bound: {}",
            my.sql
        );
        assert_eq!(my.cursor_param.as_deref(), Some(evil));
    }

    #[test]
    fn coalesce_first_run_has_no_where() {
        let p = coalesce("updated_at", "created_at");
        let q = build_incremental_query(
            "SELECT * FROM t",
            Some(&p),
            Some(&cursor_with(None)),
            SourceType::Postgres,
        );
        assert!(!q.sql.contains("WHERE"), "{}", q.sql);
        assert!(q.sql.contains("ORDER BY COALESCE"), "{}", q.sql);
        assert_eq!(q.cursor_param, None);
    }

    #[test]
    fn settle_on_the_cursor_itself_is_a_plain_age_filter_on_first_and_later_runs() {
        let p = settled(single("updated_at"), None);
        let first = build_incremental_query("SELECT * FROM t", Some(&p), None, SourceType::Mysql);
        assert_eq!(
            first.sql,
            "SELECT * FROM (SELECT * FROM t) AS _rivet WHERE (`updated_at` IS NULL OR \
             `updated_at` < (NOW() - INTERVAL 3600 SECOND)) ORDER BY `updated_at`"
        );
        assert_eq!(first.cursor_param, None);

        let next = build_incremental_query(
            "SELECT * FROM t",
            Some(&p),
            Some(&cursor_with(Some("2026-09-11 10:00:00"))),
            SourceType::Mysql,
        );
        assert_eq!(
            next.sql,
            "SELECT * FROM (SELECT * FROM t) AS _rivet WHERE `updated_at` > ? AND \
             (`updated_at` IS NULL OR `updated_at` < (NOW() - INTERVAL 3600 SECOND)) \
             ORDER BY `updated_at`"
        );
        assert_eq!(next.cursor_param.as_deref(), Some("2026-09-11 10:00:00"));
        assert!(!next.sql.contains("ALL ("), "{}", next.sql);

        let explicit = settled(single("updated_at"), Some("updated_at"));
        let q = build_incremental_query(
            "SELECT * FROM t",
            Some(&explicit),
            Some(&cursor_with(Some("x"))),
            SourceType::Mysql,
        );
        assert_eq!(q.sql, next.sql);
    }

    #[test]
    fn a_mssql_timestamp_cursor_is_typed_so_a_datetime_column_accepts_it() {
        assert_eq!(
            mssql_cursor_literal("2024-01-01T10:00:00.456667", OF),
            "CAST('2024-01-01T10:00:00.4566670' AS DATETIME2(7))"
        );
        assert_eq!(
            mssql_cursor_literal("2024-01-01T10:00:00.123456789", OF),
            "CAST('2024-01-01T10:00:00.1234568' AS DATETIME2(7))",
            "a nanosecond fraction is rounded to the 100 ns DATETIME2 holds"
        );
        assert_eq!(
            mssql_cursor_literal("250001", OF),
            "'250001'",
            "a number stays a plain literal"
        );
        assert_eq!(
            mssql_cursor_literal("2024-01-01", OF),
            "'2024-01-01'",
            "a date stays a plain literal"
        );
        assert_eq!(mssql_cursor_literal("O'Brien", OF), "'O''Brien'");
        assert_eq!(
            mssql_cursor_literal("2024-05-10 10:00:00", OF),
            "CAST('2024-05-10T10:00:00.0000000' AS DATETIME2(7))",
            "a space-form timestamp is sent in the DATEFORMAT-independent T form"
        );
    }

    const OF: KeyOf = KeyOf {
        base: "SELECT * FROM t",
        expr: "[k]",
    };

    #[test]
    fn a_non_ascii_mssql_boundary_takes_the_keys_own_type() {
        assert_eq!(
            mssql_cursor_literal("Zoë", OF),
            "ISNULL((SELECT TOP 1 [k] FROM (SELECT * FROM t) AS _rivet_ty WHERE 1 = 0), N'Zoë')"
        );
        assert_eq!(
            mssql_cursor_literal("é'z", OF),
            "ISNULL((SELECT TOP 1 [k] FROM (SELECT * FROM t) AS _rivet_ty WHERE 1 = 0), N'é''z')"
        );
        let q = build_keyset_query_bounded(
            "SELECT * FROM t",
            "k",
            Some("é"),
            Some("ü"),
            5,
            SourceType::Mssql,
        );
        assert_eq!(
            q.sql,
            "SELECT * FROM (SELECT * FROM t) AS _rivet WHERE [k] > ISNULL((SELECT TOP 1 [k] FROM (SELECT * FROM t) AS _rivet_ty WHERE 1 = 0), N'é') AND [k] <= ISNULL((SELECT TOP 1 [k] FROM (SELECT * FROM t) AS _rivet_ty WHERE 1 = 0), N'ü') ORDER BY [k] OFFSET 0 ROWS FETCH NEXT 5 ROWS ONLY"
        );
    }

    #[test]
    fn the_seek_sql_next_to_a_non_ascii_mssql_boundary_is_unchanged() {
        let q = build_keyset_query_bounded(
            "SELECT * FROM t",
            "k",
            Some("abc"),
            Some("xyz"),
            5,
            SourceType::Mssql,
        );
        assert_eq!(
            q.sql,
            "SELECT * FROM (SELECT * FROM t) AS _rivet WHERE [k] > 'abc' AND [k] <= 'xyz' ORDER BY [k] OFFSET 0 ROWS FETCH NEXT 5 ROWS ONLY"
        );
        assert_eq!(
            wrap_key_range(
                "SELECT * FROM t",
                "k",
                Some("1"),
                Some("9"),
                SourceType::Mssql
            ),
            "SELECT * FROM (SELECT * FROM t) AS _rivet_split WHERE [k] > '1' AND [k] <= '9'"
        );
        for v in ["abc", "Zoë", "é'z"] {
            let of = KeyOf {
                base: "SELECT * FROM t",
                expr: "k",
            };
            assert_eq!(
                inline_literal(SourceType::Postgres, v, of),
                escape_pg_literal(v)
            );
            assert_eq!(
                inline_literal(SourceType::Mysql, v, of),
                escape_mysql_literal(v)
            );
            assert_eq!(
                inline_literal(SourceType::Oracle, v, of),
                escape_oracle_literal(v)
            );
            assert_eq!(
                cursor_rhs(SourceType::Postgres, v, of),
                (escape_pg_literal(v), None)
            );
            assert_eq!(
                cursor_rhs(SourceType::Mysql, v, of),
                ("?".to_string(), Some(v.to_string()))
            );
            assert_eq!(
                cursor_rhs(SourceType::Oracle, v, of),
                (":1".to_string(), Some(v.to_string()))
            );
        }
    }

    #[test]
    fn settle_threshold_is_the_source_clock_in_every_dialect() {
        let p = settled(single("ts"), None);
        let pg = build_incremental_query("SELECT * FROM t", Some(&p), None, SourceType::Postgres);
        assert!(
            pg.sql
                .contains("(\"ts\" IS NULL OR \"ts\" < (now() - INTERVAL '3600 seconds'))"),
            "{}",
            pg.sql
        );
        let ms = build_incremental_query("SELECT * FROM t", Some(&p), None, SourceType::Mssql);
        assert!(
            ms.sql
                .contains("([ts] IS NULL OR [ts] < DATEADD(SECOND, -3600, SYSUTCDATETIME()))"),
            "{}",
            ms.sql
        );
    }

    #[test]
    fn settle_on_another_column_bounds_the_cursor_below_the_first_settling_row() {
        let p = settled(single("idlink_va"), Some("server_time"));
        let q = build_incremental_query(
            "SELECT * FROM lva",
            Some(&p),
            Some(&cursor_with(Some("42"))),
            SourceType::Mysql,
        );
        assert_eq!(
            q.sql,
            "SELECT * FROM (SELECT * FROM lva) AS _rivet WHERE `idlink_va` > ? AND \
             (`server_time` IS NULL OR `server_time` < (NOW() - INTERVAL 3600 SECOND)) AND \
             `idlink_va` < ALL (SELECT _rivet_young.`idlink_va` FROM (SELECT * FROM lva) AS \
             _rivet_young WHERE _rivet_young.`idlink_va` IS NOT NULL AND \
             _rivet_young.`idlink_va` > '42' AND \
             _rivet_young.`server_time` >= (NOW() - INTERVAL 3600 SECOND)) ORDER BY `idlink_va`"
        );
        assert_eq!(q.cursor_param.as_deref(), Some("42"));

        let first = build_incremental_query("SELECT * FROM lva", Some(&p), None, SourceType::Mysql);
        assert!(
            first.sql.contains(
                "WHERE _rivet_young.`idlink_va` IS NOT NULL AND \
                 _rivet_young.`server_time` >= (NOW()"
            ),
            "{}",
            first.sql
        );
    }

    #[test]
    fn settle_tail_bound_value_is_escaped_not_spliced() {
        let p = settled(single("k"), Some("ts"));
        let evil = "1' OR '1'='1";
        let pg = build_incremental_query(
            "SELECT * FROM t",
            Some(&p),
            Some(&cursor_with(Some(evil))),
            SourceType::Postgres,
        );
        assert!(pg.sql.contains(r"> E'1\' OR \'1\'=\'1'"), "{}", pg.sql);
        let ms = build_incremental_query(
            "SELECT * FROM t",
            Some(&p),
            Some(&cursor_with(Some(evil))),
            SourceType::Mssql,
        );
        assert!(ms.sql.contains("> '1'' OR ''1''=''1'"), "{}", ms.sql);
    }

    #[test]
    fn settle_in_coalesce_mode_defaults_to_the_coalesced_cursor() {
        let p = settled(coalesce("updated_at", "created_at"), None);
        let q = build_incremental_query(
            "SELECT * FROM t",
            Some(&p),
            Some(&cursor_with(Some("2024-01-01"))),
            SourceType::Postgres,
        );
        let c = "COALESCE(_rivet.\"updated_at\", _rivet.\"created_at\")";
        assert!(
            q.sql.contains(&format!(
                "WHERE {c} > E'2024-01-01' AND ({c} IS NULL OR {c} < (now() - INTERVAL '3600 seconds'))"
            )),
            "{}",
            q.sql
        );
        assert!(!q.sql.contains("ALL ("), "{}", q.sql);

        let other = settled(coalesce("updated_at", "created_at"), Some("created_at"));
        let q =
            build_incremental_query("SELECT * FROM t", Some(&other), None, SourceType::Postgres);
        assert!(
            q.sql
                .contains(&format!("{c} < ALL (SELECT COALESCE(_rivet_young.")),
            "{}",
            q.sql
        );
    }
}
