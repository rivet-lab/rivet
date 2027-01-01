//! Shared SQL builder for incremental extraction (ADR-0007 / Epic D).

use crate::config::IncrementalCursorMode;
use crate::source::CursorEdge;
use crate::source::cursor_plan::IncrementalCursorPlan;
use crate::sql::dialect::SqlEngine;
use crate::sql::{alias, bind_marker, derived, page_limit, quote_ident};
use crate::types::CursorState;

/// Output of [`build_incremental_query`]: SQL text with an optional cursor bind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BuiltQuery {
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

/// Build the effective extraction query for a base query + optional incremental cursor; `upper`, inclusive, asks for the rows an earlier run read, NULL cursors with its first and settled ones without a second wait.
pub(crate) fn build_incremental_query(
    base_query: &str,
    incremental: Option<&IncrementalCursorPlan>,
    cursor: Option<&CursorState>,
    upper: Option<&str>,
    engine: SqlEngine,
) -> anyhow::Result<BuiltQuery> {
    let Some(plan) = incremental else {
        return Ok(BuiltQuery::without_param(base_query.to_string()));
    };

    let cursor_value = cursor.and_then(|c| c.last_cursor_value.as_deref());
    let primary = quote_ident(engine, &plan.primary_column);

    let rivet = alias(engine, "_rivet");
    let from_rivet = derived(engine, "_rivet");
    let prefix = match plan.mode {
        IncrementalCursorMode::SingleColumn => String::new(),
        IncrementalCursorMode::Coalesce => format!("{rivet}."),
    };
    let prefix = prefix.as_str();
    let cursor = cursor_expr(plan, prefix, engine)?;
    let bare = cursor_expr(plan, "", engine)?;

    let mut preds: Vec<String> = Vec::new();
    let mut cursor_param = None;
    if let Some(val) = cursor_value {
        let (rhs, param) = cursor_rhs(
            engine,
            val,
            KeyOf {
                base: base_query,
                expr: &bare,
            },
        );
        preds.push(past(engine, &cursor, val, &rhs));
        cursor_param = param;
    }
    if let Some(hi) = upper {
        let of = KeyOf {
            base: base_query,
            expr: &bare,
        };
        let within = format!("{cursor} <= {}", inline_literal(engine, hi, of));
        preds.push(match cursor_value {
            Some(_) => within,
            None => format!("({within} OR {cursor} IS NULL)"),
        });
    }
    if let Some(settle) = plan.settle.as_ref().filter(|_| upper.is_none()) {
        preds.extend(settle_predicates(
            plan,
            settle.column.as_deref(),
            settle.after_secs,
            prefix,
            base_query,
            cursor_value,
            engine,
        )?);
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
            let fallback = quote_ident(engine, coalesce_fallback(plan)?);
            let synthetic = quote_ident(engine, IncrementalCursorPlan::RIVET_COALESCE_CURSOR_COL);
            format!(
                "SELECT {rivet}.*, {cursor} AS {synthetic} FROM ({base}) {from_rivet}{where_clause} \
                 ORDER BY {cursor}, {rivet}.{primary}, {rivet}.{fallback}",
                base = base_query,
            )
        }
    };
    Ok(BuiltQuery { sql, cursor_param })
}

/// The rows of `base_query` an incremental read selects by `plan`, unordered: every column the read names, in a form a source describes without reading.
pub fn incremental_rows_query(
    base_query: &str,
    plan: &IncrementalCursorPlan,
    engine: SqlEngine,
) -> anyhow::Result<String> {
    let prefix = format!("{}.", alias(engine, "_rivet"));
    let mut preds = vec![format!(
        "{} IS NOT NULL",
        cursor_expr(plan, &prefix, engine)?
    )];
    if let Some(settle) = &plan.settle {
        let (column, after) = (settle.column.as_deref(), settle.after_secs);
        preds.extend(settle_predicates(
            plan, column, after, &prefix, base_query, None, engine,
        )?);
    }
    Ok(format!(
        "SELECT * FROM ({base_query}) {} WHERE {}",
        derived(engine, "_rivet"),
        preds.join(" AND ")
    ))
}

/// The one row of `base_query` at `edge` of the cursor column.
fn build_edge_query(
    base_query: &str,
    plan: &IncrementalCursorPlan,
    cursor_value: Option<&str>,
    edge: CursorEdge,
    engine: SqlEngine,
) -> anyhow::Result<BuiltQuery> {
    let rivet = alias(engine, "_rivet");
    let prefix = format!("{rivet}.");
    let cursor = cursor_expr(plan, &prefix, engine)?;
    let bare = cursor_expr(plan, "", engine)?;
    let of = KeyOf {
        base: base_query,
        expr: &bare,
    };
    let mut preds = vec![format!("{cursor} IS NOT NULL")];
    let mut cursor_param = None;
    let order = match edge {
        CursorEdge::AtOrPastCursor => {
            if let Some(val) = cursor_value {
                let (rhs, param) = cursor_rhs(engine, val, of);
                preds.push(format!("{cursor} >= {rhs}"));
                cursor_param = param;
            }
            ""
        }
        CursorEdge::Newest => {
            if let Some(settle) = &plan.settle {
                let (column, after) = (settle.column.as_deref(), settle.after_secs);
                preds.extend(settle_predicates(
                    plan, column, after, &prefix, base_query, None, engine,
                )?);
            }
            " DESC"
        }
    };
    let synthetic = match plan.mode {
        IncrementalCursorMode::SingleColumn => String::new(),
        IncrementalCursorMode::Coalesce => format!(
            ", {cursor} AS {}",
            quote_ident(engine, IncrementalCursorPlan::RIVET_COALESCE_CURSOR_COL)
        ),
    };
    Ok(BuiltQuery {
        sql: format!(
            "SELECT {rivet}.*{synthetic} FROM ({base_query}) {from_rivet} WHERE {preds} \
             ORDER BY {cursor}{order} {page}",
            from_rivet = derived(engine, "_rivet"),
            preds = preds.join(" AND "),
            page = page_limit(engine, 1),
        ),
        cursor_param,
    })
}

/// The second column of a coalesced cursor, refused when the plan names none.
fn coalesce_fallback(plan: &IncrementalCursorPlan) -> anyhow::Result<&str> {
    plan.fallback_column.as_deref().ok_or_else(|| {
        crate::error::coded(
            crate::error::codes::INTERNAL_SOURCE_INVARIANT,
            format!(
                "the plan reads a coalesced cursor over `{}` and names no fallback column",
                plan.primary_column
            ),
        )
    })
}

/// The cursor expression (primary column or its COALESCE) over a table prefix.
fn cursor_expr(
    plan: &IncrementalCursorPlan,
    prefix: &str,
    engine: SqlEngine,
) -> anyhow::Result<String> {
    let primary = quote_ident(engine, &plan.primary_column);
    Ok(match plan.mode {
        IncrementalCursorMode::SingleColumn => format!("{prefix}{primary}"),
        IncrementalCursorMode::Coalesce => {
            let fallback = quote_ident(engine, coalesce_fallback(plan)?);
            format!("COALESCE({prefix}{primary}, {prefix}{fallback})")
        }
    })
}

/// Settle predicates: the row has aged past `after_secs`, and when the settle column is not the cursor, the cursor stays below the first still-settling row.
fn settle_predicates(
    plan: &IncrementalCursorPlan,
    settle_column: Option<&str>,
    after_secs: u64,
    prefix: &str,
    base_query: &str,
    last: Option<&str>,
    engine: SqlEngine,
) -> anyhow::Result<Vec<String>> {
    let threshold = engine.seconds_ago(after_secs);
    let target = |pre: &str| match settle_column {
        Some(c) => Ok(format!("{pre}{}", quote_ident(engine, c))),
        None => cursor_expr(plan, pre, engine),
    };
    let t = target(prefix)?;
    let mut preds = vec![format!("({t} IS NULL OR {t} < {threshold})")];

    let settle_is_cursor = match (settle_column, plan.mode) {
        (None, _) => true,
        (Some(c), IncrementalCursorMode::SingleColumn) => c == plan.primary_column,
        (Some(_), IncrementalCursorMode::Coalesce) => false,
    };
    if !settle_is_cursor {
        let young_ref = format!("{}.", alias(engine, "_rivet_young"));
        let young = cursor_expr(plan, &young_ref, engine)?;
        let mut young_where = vec![format!("{young} IS NOT NULL")];
        if let Some(v) = last {
            let bare = cursor_expr(plan, "", engine)?;
            let of = KeyOf {
                base: base_query,
                expr: &bare,
            };
            young_where.push(past(engine, &young, v, &inline_literal(engine, v, of)));
        }
        young_where.push(format!("{} >= {threshold}", target(&young_ref)?));
        preds.push(format!(
            "{cursor} < ALL (SELECT {young} FROM ({base_query}) {from_young} WHERE {cond})",
            from_young = derived(engine, "_rivet_young"),
            cursor = cursor_expr(plan, prefix, engine)?,
            cond = young_where.join(" AND "),
        ));
    }
    Ok(preds)
}

/// Pick the right query builder for an export request.
pub fn build_export_query(
    request: &crate::source::ExportRequest<'_>,
    engine: SqlEngine,
) -> anyhow::Result<BuiltQuery> {
    if let (Some(edge), Some(plan)) = (request.edge, request.incremental) {
        let cursor = request.cursor.and_then(|c| c.last_cursor_value.as_deref());
        return build_edge_query(request.query, plan, cursor, edge, engine);
    }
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
                engine,
            )?
        }
        (Some(limit), Some(plan)) => {
            let cursor = request.cursor.and_then(|c| c.last_cursor_value.as_deref());
            match request.upper_bound {
                None => {
                    build_keyset_query(request.query, &plan.primary_column, cursor, limit, engine)
                }
                Some(_) => build_keyset_query_bounded(
                    request.query,
                    &plan.primary_column,
                    cursor,
                    request.upper_bound,
                    limit,
                    engine,
                ),
            }
        }
        _ => build_incremental_query(
            request.query,
            request.incremental,
            request.cursor,
            request.upper_bound,
            engine,
        )?,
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
    engine: SqlEngine,
) -> anyhow::Result<BuiltQuery> {
    let cols: Vec<String> = key.iter().map(|k| quote_ident(engine, k)).collect();
    let order = cols.join(", ");
    let lits = |vals: &[String]| -> Vec<String> {
        vals.iter()
            .zip(&cols)
            .map(|(v, col)| {
                let of = KeyOf {
                    base: base_query,
                    expr: col,
                };
                inline_literal(engine, v, of)
            })
            .collect()
    };
    let floor = last
        .and_then(<[String]>::first)
        .and_then(|lead| engine.seek_floor(lead))
        .zip(cols.first())
        .map(|(floor, lead)| format!("{lead} > {floor}"));
    let preds: Vec<String> = [
        floor,
        last.map(|v| tuple_after(cols.get(..v.len()).unwrap_or_default(), &lits(v)))
            .transpose()?,
        upper
            .map(|v| tuple_at_most(cols.get(..v.len()).unwrap_or_default(), &lits(v)))
            .transpose()?,
    ]
    .into_iter()
    .flatten()
    .collect();
    let filter = if preds.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", preds.join(" AND "))
    };
    Ok(BuiltQuery::without_param(format!(
        "SELECT * FROM ({base}) {from_rivet}{filter} ORDER BY {order} {page}",
        from_rivet = derived(engine, "_rivet"),
        base = base_query,
        page = page_limit(engine, limit),
    )))
}

/// The refusal of a tuple compare whose columns and values do not pair up.
fn unpaired_key(cols: &[String], lits: &[String]) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::INTERNAL_RUN_INVARIANT,
        format!(
            "a keyset page compares {} key column(s) with {} value(s)",
            cols.len(),
            lits.len()
        ),
    )
}

/// `(c1, .., cn) > (v1, .., vn)` spelled so a leading-column index range bounds the scan on every engine.
fn tuple_after(cols: &[String], lits: &[String]) -> anyhow::Result<String> {
    Ok(match (cols, lits) {
        ([c], [v]) => format!("{c} > {v}"),
        ([c, cs @ ..], [v, vs @ ..]) => {
            format!("{c} >= {v} AND ({c} > {v} OR ({}))", tuple_after(cs, vs)?)
        }
        _ => return Err(unpaired_key(cols, lits)),
    })
}

/// `(c1, .., cn) <= (v1, .., vn)` spelled so a leading-column index range bounds the scan on every engine.
fn tuple_at_most(cols: &[String], lits: &[String]) -> anyhow::Result<String> {
    Ok(match (cols, lits) {
        ([c], [v]) => format!("{c} <= {v}"),
        ([c, cs @ ..], [v, vs @ ..]) => {
            format!("{c} <= {v} AND ({c} < {v} OR ({}))", tuple_at_most(cs, vs)?)
        }
        _ => return Err(unpaired_key(cols, lits)),
    })
}

/// Build one keyset (seek) pagination page (OPT-4).
pub(crate) fn build_keyset_query(
    base_query: &str,
    key_column: &str,
    last: Option<&str>,
    limit: usize,
    engine: SqlEngine,
) -> BuiltQuery {
    build_keyset_query_bounded(base_query, key_column, last, None, limit, engine)
}

/// Keyset page with an optional INCLUSIVE upper bound `<= upper`.
pub(crate) fn build_keyset_query_bounded(
    base_query: &str,
    key_column: &str,
    last: Option<&str>,
    upper: Option<&str>,
    limit: usize,
    engine: SqlEngine,
) -> BuiltQuery {
    let key = quote_ident(engine, key_column);
    let page = page_limit(engine, limit);
    let of = KeyOf {
        base: base_query,
        expr: &key,
    };
    let upper_pred = |joiner: &str| match upper {
        Some(hi) => format!(
            "{joiner}{k} <= {lit}",
            k = key,
            lit = inline_literal(engine, hi, of)
        ),
        None => String::new(),
    };
    match last {
        Some(val) => {
            let (rhs, cursor_param) = cursor_rhs(engine, val, of);
            BuiltQuery {
                sql: format!(
                    "SELECT * FROM ({base}) {from_rivet} WHERE {past}{up} ORDER BY {k} {page}",
                    from_rivet = derived(engine, "_rivet"),
                    base = base_query,
                    past = past(engine, &key, val, &rhs),
                    k = key,
                    up = upper_pred(" AND "),
                ),
                cursor_param,
            }
        }
        None => BuiltQuery::without_param(format!(
            "SELECT * FROM ({base}) {from_rivet}{where_up} ORDER BY {k} {page}",
            from_rivet = derived(engine, "_rivet"),
            base = base_query,
            k = key,
            where_up = upper_pred(" WHERE "),
        )),
    }
}

/// Restrict a base query to a half-open key window `(lo, hi]`.
pub fn wrap_key_range(
    base_query: &str,
    key_column: &str,
    lo: Option<&str>,
    hi: Option<&str>,
    engine: SqlEngine,
) -> String {
    if lo.is_none() && hi.is_none() {
        return base_query.to_string();
    }
    let key = quote_ident(engine, key_column);
    let of = KeyOf {
        base: base_query,
        expr: &key,
    };
    let mut preds: Vec<String> = Vec::with_capacity(2);
    if let Some(lo) = lo {
        preds.push(past(engine, &key, lo, &inline_literal(engine, lo, of)));
    }
    if let Some(hi) = hi {
        preds.push(format!("{key} <= {}", inline_literal(engine, hi, of)));
    }
    format!(
        "SELECT * FROM ({base}) {from_split} WHERE {preds}",
        from_split = derived(engine, "_rivet_split"),
        base = base_query,
        preds = preds.join(" AND "),
    )
}

/// The key expression a seek literal is compared against, and the query it ranges over.
#[derive(Clone, Copy)]
pub struct KeyOf<'a> {
    pub base: &'a str,
    pub expr: &'a str,
}

/// In-SQL literal for a key value, per dialect: the injection-safe inline form, never a bind param.
pub fn inline_literal(engine: SqlEngine, value: &str, of: KeyOf<'_>) -> String {
    engine.key_literal(value, of.base, of.expr)
}

/// `base` limited to its first row in the order of `key`, as a derived table every dialect accepts; with no key the source picks the row.
pub(crate) fn first_row_probe_sql(engine: SqlEngine, base: &str, key: &[String]) -> String {
    let columns: Vec<String> = key.iter().map(|c| quote_ident(engine, c)).collect();
    let order = match seeded!("check-probes-an-unordered-row", true, columns.is_empty()) {
        true => String::new(),
        false => format!(" ORDER BY {}", columns.join(", ")),
    };
    engine.select_first(1, true, &format!("* FROM ({base}) rivet_probe{order}"))
}

/// `key > rhs`, where `rhs` stands for `value`, with the constant floor of `value` the server plans the seek by.
fn past(engine: SqlEngine, key: &str, value: &str, rhs: &str) -> String {
    match engine.seek_floor(value) {
        Some(floor) => format!("{key} > {floor} AND {key} > {rhs}"),
        None => format!("{key} > {rhs}"),
    }
}

/// Produce the `>` right-hand side for the cursor predicate plus any bind value.
fn cursor_rhs(engine: SqlEngine, value: &str, of: KeyOf<'_>) -> (String, Option<String>) {
    match bind_marker(engine) {
        Some(marker) => (marker.to_string(), Some(value.to_string())),
        None => (inline_literal(engine, value, of), None),
    }
}

#[cfg(test)]
mod tests {
    /// A seek past a value whose literal is no constant keeps a constant floor beside it, in every read that continues or splits.
    #[test]
    fn a_seek_past_a_datetime_tick_keeps_a_constant_floor() {
        let (engine, base, tick) = (
            SqlEngine::Mssql,
            "SELECT * FROM t",
            "2024-01-01T10:00:00.456667",
        );
        let floor = "[k] > CAST('2024-01-01T10:00:00.4526670' AS DATETIME2(7)) AND [k] > ISNULL(";
        let plan = IncrementalCursorPlan {
            primary_column: "k".into(),
            fallback_column: None,
            mode: IncrementalCursorMode::SingleColumn,
            settle: None,
        };
        let stored = cursor_with(Some(tick));
        let reads = [
            build_incremental_query(base, Some(&plan), Some(&stored), engine).sql,
            build_keyset_query(base, "k", Some(tick), 5, engine).sql,
            wrap_key_range(base, "k", Some(tick), None, engine),
        ];
        for sql in reads {
            assert!(sql.contains(floor), "{sql}");
        }
        let (key, last) = (["k", "id"], [tick.to_string(), "7".to_string()]);
        let page = build_tuple_keyset_query(base, &key, Some(&last), None, 5, engine).unwrap();
        let lead = floor.replace("[k] > ISNULL(", "[k] >= ISNULL(");
        assert!(page.sql.contains(&lead), "{}", page.sql);
        let plain = wrap_key_range(base, "k", Some("7"), None, engine);
        assert!(plain.ends_with("WHERE [k] > '7'"), "{plain}");
    }

    #[test]
    fn first_row_probe_sql_limits_each_dialect_to_one_row() {
        let q = "SELECT 1 AS a";
        assert_eq!(
            first_row_probe_sql(SqlEngine::Postgres, q, &[]),
            "SELECT * FROM (SELECT 1 AS a) rivet_probe LIMIT 1"
        );
        assert_eq!(
            first_row_probe_sql(SqlEngine::Mysql, q, &[]),
            "SELECT * FROM (SELECT 1 AS a) rivet_probe LIMIT 1"
        );
        assert_eq!(
            first_row_probe_sql(SqlEngine::Mssql, q, &[]),
            "SELECT TOP (1) * FROM (SELECT 1 AS a) rivet_probe"
        );
        assert_eq!(
            first_row_probe_sql(SqlEngine::Oracle, q, &[]),
            "SELECT * FROM (SELECT 1 AS a) rivet_probe FETCH FIRST 1 ROWS ONLY"
        );
        let key = ["Org".to_string(), "id".to_string()];
        assert_eq!(
            first_row_probe_sql(SqlEngine::Mssql, q, &key),
            "SELECT TOP (1) * FROM (SELECT 1 AS a) rivet_probe ORDER BY [Org], [id]"
        );
        assert_eq!(
            first_row_probe_sql(SqlEngine::Oracle, q, &key),
            "SELECT * FROM (SELECT 1 AS a) rivet_probe ORDER BY \"Org\", \"id\" FETCH FIRST 1 ROWS ONLY"
        );
    }

    use crate::config::IncrementalCursorMode;
    use crate::source::CursorEdge;
    use crate::source::cursor_plan::IncrementalCursorPlan;
    use crate::source::query::{
        BuiltQuery, KeyOf, build_edge_query, build_export_query, build_keyset_query,
        build_keyset_query_bounded, build_tuple_keyset_query, cursor_rhs, first_row_probe_sql,
        incremental_rows_query, inline_literal, key_tuple_values, tuple_after, tuple_at_most,
        wrap_key_range,
    };
    use crate::sql::dialect::SqlEngine;
    use crate::types::CursorState;

    /// A composite keyset page orders by every key column and seeks past the last tuple.
    #[test]
    fn a_composite_keyset_page_seeks_past_the_last_tuple() {
        let first = build_tuple_keyset_query(
            "SELECT * FROM t",
            &["id", "kind"],
            None,
            None,
            10,
            SqlEngine::Postgres,
        )
        .unwrap();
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
            SqlEngine::Postgres,
        )
        .unwrap();
        assert_eq!(
            next.sql,
            "SELECT * FROM (SELECT * FROM t) AS _rivet WHERE \"a\" >= E'5' AND (\"a\" > E'5' OR \
             (\"b\" >= E'b\\'x' AND (\"b\" > E'b\\'x' OR (\"c\" > E'9')))) ORDER BY \"a\", \"b\", \"c\" LIMIT 10"
        );
    }

    /// A tuple compare that does not pair its columns with its values is refused by code.
    #[test]
    fn a_tuple_compare_that_does_not_pair_up_is_refused() {
        let s = |n: usize| vec!["x".to_string(); n];
        for compare in [tuple_after, tuple_at_most] {
            for (cols, lits) in [(0, 0), (1, 2), (3, 2)] {
                let e = compare(&s(cols), &s(lits)).unwrap_err();
                crate::error::assert_coded(&e, "RIVET_INTERNAL_RUN_INVARIANT", 6);
            }
            assert!(compare(&s(2), &s(2)).is_ok());
        }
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
        let built = build_export_query(&request, SqlEngine::Postgres).unwrap();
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
            let built = build_export_query(&request, SqlEngine::Postgres).unwrap();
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
        let err = build_export_query(&request, SqlEngine::Postgres).unwrap_err();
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
        plan.settle = Some(crate::source::cursor_plan::SettlePlan {
            column: column.map(str::to_string),
            after_secs: 3600,
        });
        plan
    }

    fn build_incremental_query(
        base_query: &str,
        incremental: Option<&IncrementalCursorPlan>,
        cursor: Option<&CursorState>,
        engine: SqlEngine,
    ) -> BuiltQuery {
        crate::source::query::build_incremental_query(base_query, incremental, cursor, None, engine)
            .unwrap()
    }

    /// A coalesced cursor without its second column is refused by code in every statement built over it.
    #[test]
    fn a_coalesced_cursor_without_a_fallback_is_refused_by_code() {
        let mut plan = coalesce("updated_at", "created_at");
        plan.fallback_column = None;
        let pg = SqlEngine::Postgres;
        let whole =
            crate::source::query::build_incremental_query("SELECT 1", Some(&plan), None, None, pg);
        let edge = build_edge_query("SELECT 1", &plan, None, CursorEdge::Newest, pg);
        let rows = incremental_rows_query("SELECT 1", &plan, pg);
        for err in [whole.err(), edge.err(), rows.err()] {
            let err = err.expect("refused");
            crate::error::assert_coded(&err, "RIVET_INTERNAL_SOURCE_INVARIANT", 6);
        }
    }

    /// The rows of an earlier run: up to its high, with the NULL cursors its first run delivered and no second settle wait.
    #[test]
    fn an_upper_bound_asks_for_the_rows_an_earlier_run_read() {
        let build = crate::source::query::build_incremental_query;
        let mut settled = single("updated_at");
        settled.settle = Some(crate::source::cursor_plan::SettlePlan {
            after_secs: 60,
            column: Some("seen_at".into()),
        });
        for plan in [&single("updated_at"), &settled] {
            for (after, want) in [
                (
                    None,
                    "WHERE (\"updated_at\" <= E'9' OR \"updated_at\" IS NULL) ORDER BY",
                ),
                (
                    Some("5"),
                    "WHERE \"updated_at\" > E'5' AND \"updated_at\" <= E'9' ORDER BY",
                ),
            ] {
                let from = cursor_with(after);
                let pg = SqlEngine::Postgres;
                let sql = build("SELECT 1", Some(plan), Some(&from), Some("9"), pg)
                    .unwrap()
                    .sql;
                assert!(sql.contains(want), "{after:?}: {sql}");
            }
        }
        let pair = coalesce("updated_at", "created_at");
        let sql = build("SELECT 1", Some(&pair), None, Some("9"), SqlEngine::Mysql)
            .unwrap()
            .sql;
        assert!(sql.contains("<= '9' OR COALESCE("), "{sql}");
    }

    #[test]
    fn none_returns_base_query() {
        let q = build_incremental_query("SELECT 1", None, None, SqlEngine::Postgres);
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
            SqlEngine::Postgres,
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
            SqlEngine::Mysql,
        );
        assert!(q.sql.contains("WHERE `id` > ?"), "{}", q.sql);
        assert!(
            !q.sql.contains("'42'"),
            "cursor must not appear inline: {}",
            q.sql
        );
        assert_eq!(q.cursor_param.as_deref(), Some("42"));
    }

    /// A page limit with a key plan builds a keyset page, bounded above for a parallel worker.
    #[test]
    fn a_page_limit_with_a_key_plan_builds_a_keyset_page() {
        use crate::config::IncrementalCursorMode;
        let plan = crate::source::cursor_plan::IncrementalCursorPlan {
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
            edge: None,
            judge: None,
        };
        let page = build_export_query(&request(Some(100), None), SqlEngine::Postgres).unwrap();
        assert_eq!(
            page.sql,
            build_keyset_query("SELECT * FROM t", "id", None, 100, SqlEngine::Postgres).sql
        );
        let bounded =
            build_export_query(&request(Some(100), Some("500")), SqlEngine::Postgres).unwrap();
        assert_eq!(
            bounded.sql,
            build_keyset_query_bounded(
                "SELECT * FROM t",
                "id",
                None,
                Some("500"),
                100,
                SqlEngine::Postgres
            )
            .sql
        );
        assert_ne!(page.sql, bounded.sql);
        let whole = build_export_query(&request(None, None), SqlEngine::Postgres).unwrap();
        assert_eq!(
            whole.sql,
            build_incremental_query("SELECT * FROM t", Some(&plan), None, SqlEngine::Postgres).sql
        );
        assert_ne!(whole.sql, page.sql);
    }

    #[test]
    fn single_column_postgres_embeds_escaped_literal() {
        let p = single("id");
        let q = build_incremental_query(
            "SELECT * FROM t",
            Some(&p),
            Some(&cursor_with(Some("42"))),
            SqlEngine::Postgres,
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
            SqlEngine::Postgres,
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
            SqlEngine::Mysql,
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
            SqlEngine::Postgres,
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
            SqlEngine::Postgres,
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
            SqlEngine::Mysql,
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
            SqlEngine::Postgres,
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
        let q = build_keyset_query("SELECT * FROM t", "id", None, 1000, SqlEngine::Postgres);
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
            SqlEngine::Mysql,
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
            SqlEngine::Postgres,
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
            SqlEngine::Postgres,
        );
        assert!(
            !seq.sql.contains("<="),
            "no upper → no <= clause: {}",
            seq.sql
        );
    }

    #[test]
    fn keyset_mssql_uses_offset_fetch_with_bracket_quoting() {
        let first = build_keyset_query("SELECT * FROM t", "id", None, 1000, SqlEngine::Mssql);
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
            SqlEngine::Mssql,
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
        let q = build_keyset_query("SELECT * FROM t", "id", Some("42"), 500, SqlEngine::Mysql);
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
            SqlEngine::Postgres,
        );
        assert!(q.sql.contains("WHERE \"uuid\" > E'a-b-c'"), "{}", q.sql);
        assert!(q.sql.contains("ORDER BY \"uuid\""), "{}", q.sql);
        assert!(q.sql.contains("LIMIT 500"), "{}", q.sql);
        assert_eq!(q.cursor_param, None);
    }

    #[test]
    fn keyset_value_with_quote_is_escaped_pg_and_bound_mysql() {
        let evil = "O'Brien";
        let pg = build_keyset_query("SELECT * FROM t", "k", Some(evil), 10, SqlEngine::Postgres);
        assert!(pg.sql.contains(r"E'O\'Brien'"), "{}", pg.sql);
        assert_eq!(pg.cursor_param, None);

        let my = build_keyset_query("SELECT * FROM t", "k", Some(evil), 10, SqlEngine::Mysql);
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
            SqlEngine::Postgres,
        );
        assert!(!q.sql.contains("WHERE"), "{}", q.sql);
        assert!(q.sql.contains("ORDER BY COALESCE"), "{}", q.sql);
        assert_eq!(q.cursor_param, None);
    }

    #[test]
    fn settle_on_the_cursor_itself_is_a_plain_age_filter_on_first_and_later_runs() {
        let p = settled(single("updated_at"), None);
        let first = build_incremental_query("SELECT * FROM t", Some(&p), None, SqlEngine::Mysql);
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
            SqlEngine::Mysql,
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
            SqlEngine::Mysql,
        );
        assert_eq!(q.sql, next.sql);
    }

    #[test]
    fn a_non_ascii_mssql_keyset_page_types_both_bounds_by_the_key() {
        let q = build_keyset_query_bounded(
            "SELECT * FROM t",
            "k",
            Some("é"),
            Some("ü"),
            5,
            SqlEngine::Mssql,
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
            SqlEngine::Mssql,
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
                SqlEngine::Mssql
            ),
            "SELECT * FROM (SELECT * FROM t) AS _rivet_split WHERE [k] > '1' AND [k] <= '9'"
        );
        for (v, pg, mysql, oracle) in [
            ("abc", "E'abc'", "'abc'", "'abc'"),
            ("Zoë", "E'Zoë'", "'Zoë'", "'Zoë'"),
            ("é'z", r"E'é\'z'", r"'é\'z'", "'é''z'"),
        ] {
            let of = KeyOf {
                base: "SELECT * FROM t",
                expr: "k",
            };
            assert_eq!(inline_literal(SqlEngine::Postgres, v, of), pg);
            assert_eq!(inline_literal(SqlEngine::Mysql, v, of), mysql);
            assert_eq!(inline_literal(SqlEngine::Oracle, v, of), oracle);
            assert_eq!(
                cursor_rhs(SqlEngine::Postgres, v, of),
                (pg.to_string(), None)
            );
            assert_eq!(
                cursor_rhs(SqlEngine::Mysql, v, of),
                ("?".to_string(), Some(v.to_string()))
            );
            assert_eq!(
                cursor_rhs(SqlEngine::Oracle, v, of),
                (":1".to_string(), Some(v.to_string()))
            );
        }
    }

    #[test]
    fn settle_threshold_is_the_source_clock_in_every_dialect() {
        let p = settled(single("ts"), None);
        let pg = build_incremental_query("SELECT * FROM t", Some(&p), None, SqlEngine::Postgres);
        assert!(
            pg.sql
                .contains("(\"ts\" IS NULL OR \"ts\" < (now() - INTERVAL '3600 seconds'))"),
            "{}",
            pg.sql
        );
        let ms = build_incremental_query("SELECT * FROM t", Some(&p), None, SqlEngine::Mssql);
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
            SqlEngine::Mysql,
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

        let first = build_incremental_query("SELECT * FROM lva", Some(&p), None, SqlEngine::Mysql);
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
            SqlEngine::Postgres,
        );
        assert!(pg.sql.contains(r"> E'1\' OR \'1\'=\'1'"), "{}", pg.sql);
        let ms = build_incremental_query(
            "SELECT * FROM t",
            Some(&p),
            Some(&cursor_with(Some(evil))),
            SqlEngine::Mssql,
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
            SqlEngine::Postgres,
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
        let q = build_incremental_query("SELECT * FROM t", Some(&other), None, SqlEngine::Postgres);
        assert!(
            q.sql
                .contains(&format!("{c} < ALL (SELECT COALESCE(_rivet_young.")),
            "{}",
            q.sql
        );
    }
}
