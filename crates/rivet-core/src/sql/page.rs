//! Reads of an export's rows in the order of a key or a cursor: an incremental read, the row at a cursor's edge, a keyset page.

use crate::sql::dialect::{
    SqlEngine, alias, bind_marker, bound_again, derived, page_limit, quote_ident,
};
use crate::sql::statement::Statement;

/// The column a coalesced cursor is read back from.
pub const COALESCED_CURSOR: &str = "_rivet_coalesced_cursor";

/// A statement with the cursor value it binds, if its engine binds one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BuiltQuery {
    pub sql: Statement,
    /// Cursor value to bind at position 1, if any.
    pub cursor_param: Option<String>,
}

impl BuiltQuery {
    /// A statement that binds nothing.
    pub fn without_param(sql: Statement) -> Self {
        Self {
            sql,
            cursor_param: None,
        }
    }

    /// The statement `text` spells, with its bind value.
    fn spelled(text: String, cursor_param: Option<String>) -> Self {
        Self {
            sql: Statement::spelled(text),
            cursor_param,
        }
    }
}

/// The rows a read leaves for later: those younger than `after_secs` by `column`, the cursor itself when `None`.
#[derive(Debug, Clone, Copy)]
pub struct Settling<'a> {
    pub column: Option<&'a str>,
    pub after_secs: u64,
}

/// What an incremental read orders and filters by: a column, coalesced with `fallback` when there is one.
#[derive(Debug, Clone, Copy)]
pub struct CursorColumns<'a> {
    pub primary: &'a str,
    pub fallback: Option<&'a str>,
    pub settling: Option<Settling<'a>>,
}

impl CursorColumns<'_> {
    /// The cursor expression over a table prefix.
    fn expr(&self, engine: SqlEngine, prefix: &str) -> String {
        let primary = quote_ident(engine, self.primary);
        match self.fallback {
            None => format!("{prefix}{primary}"),
            Some(fallback) => format!(
                "COALESCE({prefix}{primary}, {prefix}{})",
                quote_ident(engine, fallback)
            ),
        }
    }

    /// The predicates that leave the settling rows out: the row has aged, and when the settle column is not the cursor, the cursor stays below the first still-settling row past `last`.
    fn settled(
        &self,
        engine: SqlEngine,
        prefix: &str,
        base: &Statement,
        last: Option<&str>,
    ) -> Vec<String> {
        let Some(settling) = self.settling else {
            return Vec::new();
        };
        let threshold = engine.seconds_ago(settling.after_secs);
        let target = |pre: &str| match settling.column {
            Some(c) => format!("{pre}{}", quote_ident(engine, c)),
            None => self.expr(engine, pre),
        };
        let t = target(prefix);
        let mut preds = vec![format!("({t} IS NULL OR {t} < {threshold})")];
        let settles_by_the_cursor = settling
            .column
            .is_none_or(|c| self.fallback.is_none() && c == self.primary);
        if settles_by_the_cursor {
            return preds;
        }
        let young_ref = format!("{}.", alias(engine, "_rivet_young"));
        let young = self.expr(engine, &young_ref);
        let mut young_where = vec![format!("{young} IS NOT NULL")];
        if let Some(v) = last {
            let spelled = || engine.key_literal(v, base, &self.expr(engine, ""));
            let at = bound_again(engine).map_or_else(spelled, str::to_string);
            young_where.push(past(engine, &young, v, &at));
        }
        young_where.push(format!("{} >= {threshold}", target(&young_ref)));
        preds.push(format!(
            "{cursor} < ALL (SELECT {young} FROM ({base}) {from_young} WHERE {cond})",
            from_young = derived(engine, "_rivet_young"),
            cursor = self.expr(engine, prefix),
            cond = young_where.join(" AND "),
        ));
        preds
    }
}

/// `preds` as the WHERE clause of a read, empty without one.
fn where_all(preds: &[String]) -> String {
    match preds.is_empty() {
        true => String::new(),
        false => format!(" WHERE {}", preds.join(" AND ")),
    }
}

/// The right-hand side a cursor value is compared with, plus the value to bind.
fn cursor_rhs(
    engine: SqlEngine,
    value: &str,
    base: &Statement,
    key: &str,
) -> (String, Option<String>) {
    match bind_marker(engine) {
        Some(marker) => (marker.to_string(), Some(value.to_string())),
        None => (engine.key_literal(value, base, key), None),
    }
}

/// `key > rhs`, where `rhs` stands for `value`, with the constant floor of `value` the server plans the seek by.
pub(in crate::sql) fn past(engine: SqlEngine, key: &str, value: &str, rhs: &str) -> String {
    match engine.seek_floor(value) {
        Some(floor) => format!("{key} > {floor} AND {key} > {rhs}"),
        None => format!("{key} > {rhs}"),
    }
}

/// The rows of `base` past `last`, in the order of `cursor`; `upper`, inclusive, asks for the rows an earlier run read, NULL cursors with its first and settled ones without a second wait.
pub fn incremental_sql(
    engine: SqlEngine,
    base: &Statement,
    cursor: CursorColumns<'_>,
    (last, upper): (Option<&str>, Option<&str>),
) -> BuiltQuery {
    let rivet = alias(engine, "_rivet");
    let prefix = match cursor.fallback {
        None => String::new(),
        Some(_) => format!("{rivet}."),
    };
    let expr = cursor.expr(engine, &prefix);
    let mut preds: Vec<String> = Vec::new();
    let mut cursor_param = None;
    if let Some(val) = last {
        let (rhs, param) = cursor_rhs(engine, val, base, &cursor.expr(engine, ""));
        preds.push(past(engine, &expr, val, &rhs));
        cursor_param = param;
    }
    match upper {
        None => preds.extend(cursor.settled(engine, &prefix, base, last)),
        Some(hi) => {
            let hi = engine.key_literal(hi, base, &cursor.expr(engine, ""));
            preds.push(match last {
                Some(_) => format!("{expr} <= {hi}"),
                None => format!("({expr} <= {hi} OR {expr} IS NULL)"),
            });
        }
    }
    let filter = where_all(&preds);
    let from_rivet = derived(engine, "_rivet");
    let primary = quote_ident(engine, cursor.primary);
    let sql = match cursor.fallback {
        None => format!("SELECT * FROM ({base}) {from_rivet}{filter} ORDER BY {primary}"),
        Some(fallback) => {
            let fallback = quote_ident(engine, fallback);
            let synthetic = quote_ident(engine, COALESCED_CURSOR);
            format!(
                "SELECT {rivet}.*, {expr} AS {synthetic} FROM ({base}) {from_rivet}{filter} \
                 ORDER BY {expr}, {rivet}.{primary}, {rivet}.{fallback}"
            )
        }
    };
    BuiltQuery::spelled(sql, cursor_param)
}

/// The rows of `base` an incremental read by `cursor` selects, unordered: every column the read names, in a form a source describes without reading.
pub fn incremental_rows_sql(
    engine: SqlEngine,
    base: &Statement,
    cursor: CursorColumns<'_>,
) -> Statement {
    let prefix = format!("{}.", alias(engine, "_rivet"));
    let mut preds = vec![format!("{} IS NOT NULL", cursor.expr(engine, &prefix))];
    preds.extend(cursor.settled(engine, &prefix, base, None));
    Statement::spelled(format!(
        "SELECT * FROM ({base}) {} WHERE {}",
        derived(engine, "_rivet"),
        preds.join(" AND ")
    ))
}

/// The one row an edge read asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CursorEdge {
    /// A row at or past the request's cursor, whatever its settle window.
    AtOrPastCursor,
    /// The row with the newest cursor value that has settled.
    Newest,
}

/// The one row of `base` at `edge` of the cursor column.
pub fn cursor_edge_sql(
    engine: SqlEngine,
    base: &Statement,
    cursor: CursorColumns<'_>,
    last: Option<&str>,
    edge: CursorEdge,
) -> BuiltQuery {
    let rivet = alias(engine, "_rivet");
    let prefix = format!("{rivet}.");
    let expr = cursor.expr(engine, &prefix);
    let mut preds = vec![format!("{expr} IS NOT NULL")];
    let mut cursor_param = None;
    let order = match edge {
        CursorEdge::AtOrPastCursor => {
            if let Some(val) = last {
                let (rhs, param) = cursor_rhs(engine, val, base, &cursor.expr(engine, ""));
                preds.push(format!("{expr} >= {rhs}"));
                cursor_param = param;
            }
            ""
        }
        CursorEdge::Newest => {
            preds.extend(cursor.settled(engine, &prefix, base, None));
            " DESC"
        }
    };
    let synthetic = match cursor.fallback {
        None => String::new(),
        Some(_) => format!(", {expr} AS {}", quote_ident(engine, COALESCED_CURSOR)),
    };
    let text = format!(
        "SELECT {rivet}.*{synthetic} FROM ({base}) {from_rivet} WHERE {preds} \
         ORDER BY {expr}{order} {page}",
        from_rivet = derived(engine, "_rivet"),
        preds = preds.join(" AND "),
        page = page_limit(engine, 1),
    );
    BuiltQuery::spelled(text, cursor_param)
}

/// One keyset page: at most `limit` rows of `base` past `last` and up to `upper`, in the order of `key`.
pub fn keyset_page_sql(
    engine: SqlEngine,
    base: &Statement,
    key: &str,
    (last, upper): (Option<&str>, Option<&str>),
    limit: usize,
) -> BuiltQuery {
    let key = quote_ident(engine, key);
    let mut preds = Vec::with_capacity(2);
    let mut cursor_param = None;
    if let Some(val) = last {
        let (rhs, param) = cursor_rhs(engine, val, base, &key);
        preds.push(past(engine, &key, val, &rhs));
        cursor_param = param;
    }
    if let Some(hi) = upper {
        preds.push(format!("{key} <= {}", engine.key_literal(hi, base, &key)));
    }
    BuiltQuery::spelled(page_of(engine, base, &preds, &key, limit), cursor_param)
}

/// The text of a page of `base` under `preds`, ordered by `order`.
fn page_of(
    engine: SqlEngine,
    base: &Statement,
    preds: &[String],
    order: &str,
    limit: usize,
) -> String {
    format!(
        "SELECT * FROM ({base}) {}{} ORDER BY {order} {}",
        derived(engine, "_rivet"),
        where_all(preds),
        page_limit(engine, limit),
    )
}

/// One keyset page over a composite key: rows past the `last` tuple and up to the `upper` tuple, in key order.
pub fn tuple_page_sql(
    engine: SqlEngine,
    base: &Statement,
    key: &[&str],
    (last, upper): (Option<&[String]>, Option<&[String]>),
    limit: usize,
) -> anyhow::Result<BuiltQuery> {
    let cols: Vec<String> = key.iter().map(|k| quote_ident(engine, k)).collect();
    let lits = |vals: &[String]| -> Vec<String> {
        vals.iter()
            .zip(&cols)
            .map(|(v, col)| engine.key_literal(v, base, col))
            .collect()
    };
    let floor = last
        .and_then(<[String]>::first)
        .and_then(|lead| engine.seek_floor(lead))
        .zip(cols.first())
        .map(|(floor, lead)| format!("{lead} >= {floor}"));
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
    let text = page_of(engine, base, &preds, &cols.join(", "), limit);
    Ok(BuiltQuery::spelled(text, None))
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

/// `base` limited to its first row in the order of `key`, as a derived table every dialect accepts; with no key the source picks the row.
pub fn first_row_sql(engine: SqlEngine, base: &Statement, key: &[String]) -> Statement {
    let columns: Vec<String> = key.iter().map(|c| quote_ident(engine, c)).collect();
    let order = match seeded!("check-probes-an-unordered-row", true, columns.is_empty()) {
        true => String::new(),
        false => format!(" ORDER BY {}", columns.join(", ")),
    };
    Statement::spelled(engine.select_first(1, true, &format!("* FROM ({base}) rivet_probe{order}")))
}

#[cfg(test)]
mod tests {
    use crate::sql::dialect::SqlEngine;
    use crate::sql::page::{cursor_rhs, first_row_sql, tuple_after, tuple_at_most};
    use crate::sql::statement::Statement;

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

    #[test]
    fn first_row_sql_limits_each_dialect_to_one_row() {
        let q = Statement::in_test("SELECT 1 AS a");
        let of = |key: &[String]| SqlEngine::ALL.map(|e| first_row_sql(e, &q, key).into_text());
        assert_eq!(
            of(&[]),
            [
                "SELECT * FROM (SELECT 1 AS a) rivet_probe LIMIT 1",
                "SELECT * FROM (SELECT 1 AS a) rivet_probe LIMIT 1",
                "SELECT TOP (1) * FROM (SELECT 1 AS a) rivet_probe",
                "SELECT * FROM (SELECT 1 AS a) rivet_probe FETCH FIRST 1 ROWS ONLY",
            ]
        );
        assert_eq!(
            of(&["Org".to_string(), "id".to_string()]),
            [
                "SELECT * FROM (SELECT 1 AS a) rivet_probe ORDER BY \"Org\", \"id\" LIMIT 1",
                "SELECT * FROM (SELECT 1 AS a) rivet_probe ORDER BY `Org`, `id` LIMIT 1",
                "SELECT TOP (1) * FROM (SELECT 1 AS a) rivet_probe ORDER BY [Org], [id]",
                "SELECT * FROM (SELECT 1 AS a) rivet_probe ORDER BY \"Org\", \"id\" FETCH FIRST 1 ROWS ONLY",
            ]
        );
    }

    /// A cursor value is a literal where the engine reads one and a bind where it takes one.
    #[test]
    fn a_cursor_value_is_bound_on_mysql_and_oracle_alone() {
        let base = Statement::in_test("SELECT * FROM t");
        for (v, pg) in [("abc", "E'abc'"), ("Zoë", "E'Zoë'"), ("é'z", r"E'é\'z'")] {
            let rhs = |engine| cursor_rhs(engine, v, &base, "k");
            assert_eq!(rhs(SqlEngine::Postgres), (pg.to_string(), None));
            assert_eq!(
                rhs(SqlEngine::Mysql),
                ("?".to_string(), Some(v.to_string()))
            );
            assert_eq!(
                rhs(SqlEngine::Oracle),
                (":1".to_string(), Some(v.to_string()))
            );
        }
    }
}
