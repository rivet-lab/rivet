//! A key index that answers only the seeks of the sampler, shared by the tests of the cuts.

use crate::error::Result;
use crate::pipeline::keyset::density::PROBE_ROWS;
use crate::source::catalog::scripted::ScriptedSource;
use crate::sql::dialect::SqlEngine;
use crate::sql::first_rows_clause;

/// An indexed key column that answers only first-row seeks, refusing a count or an offset skip.
pub(super) struct Indexed {
    keys: Vec<String>,
    numeric: bool,
    st: SqlEngine,
    refuse: Option<&'static str>,
}

impl Indexed {
    /// `keys` in the order the fake index keeps them.
    pub(super) fn sorted(mut keys: Vec<String>, numeric: bool) -> Vec<String> {
        keys.sort_by(|a, b| Indexed::order(numeric, a, b));
        keys
    }
    /// A PostgreSQL source holding `keys` (sorted here), compared as numbers or as text.
    pub(super) fn postgres(keys: Vec<String>, numeric: bool) -> ScriptedSource {
        Self::on(SqlEngine::Postgres, keys, numeric)
    }
    /// An `st` source holding `keys` (sorted here), compared as numbers or as text.
    pub(super) fn on(st: SqlEngine, keys: Vec<String>, numeric: bool) -> ScriptedSource {
        Self::build(st, keys, numeric, None)
    }
    /// A PostgreSQL source that refuses every statement containing `refuse`.
    pub(super) fn refusing(
        keys: Vec<String>,
        numeric: bool,
        refuse: &'static str,
    ) -> ScriptedSource {
        Self::build(SqlEngine::Postgres, keys, numeric, Some(refuse))
    }
    fn build(
        st: SqlEngine,
        mut keys: Vec<String>,
        numeric: bool,
        refuse: Option<&'static str>,
    ) -> ScriptedSource {
        let order = |a: &String, b: &String| Indexed::order(numeric, a, b);
        keys.sort_by(order);
        let index = Indexed {
            keys,
            numeric,
            st,
            refuse,
        };
        ScriptedSource::default().scalar_with(move |sql| index.answer(sql))
    }
    /// The key order the fake index keeps.
    pub(super) fn order(numeric: bool, a: &str, b: &str) -> std::cmp::Ordering {
        if numeric {
            a.parse::<i128>().unwrap().cmp(&b.parse::<i128>().unwrap())
        } else {
            a.cmp(b)
        }
    }
    /// One quoted literal at the head of `w` in this dialect, and the text after it.
    fn literal<'w>(&self, w: &'w str) -> (String, &'w str) {
        let pg = self.st == SqlEngine::Postgres;
        let backslash = pg || self.st == SqlEngine::Mysql;
        let body = w.strip_prefix(if pg { "E'" } else { "'" }).unwrap();
        let mut v = String::new();
        let mut chars = body.char_indices().peekable();
        while let Some((i, c)) = chars.next() {
            match c {
                '\\' if backslash => v.push(chars.next().unwrap().1),
                '\'' if !backslash && chars.peek().is_some_and(|(_, n)| *n == '\'') => {
                    chars.next();
                    v.push('\'');
                }
                '\'' => return (v, &body[i + 1..]),
                c => v.push(c),
            }
        }
        panic!("unterminated literal: {w}")
    }
    /// The keys, ascending, that the `SELECT k … ORDER BY k [DESC]` statement `head` selects.
    fn hits(&self, head: &str) -> Vec<&String> {
        assert!(
            !head.contains("COUNT") && !head.contains("OFFSET"),
            "a scan: {head}"
        );
        let order = format!(" ORDER BY {}", crate::sql::quote_ident(self.st, "k"));
        let head = head.strip_suffix(" DESC").unwrap_or(head);
        let head = head.strip_suffix(&order).unwrap();
        let preds = head
            .split_once(" WHERE ")
            .map_or(vec![], |(_, w)| self.predicates(w));
        self.keys
            .iter()
            .filter(|k| {
                preds.iter().all(|(op, v)| {
                    let o = Indexed::order(self.numeric, k, v);
                    match op.as_str() {
                        ">" => o.is_gt(),
                        ">=" => o.is_ge(),
                        "<" => o.is_lt(),
                        "<=" => o.is_le(),
                        other => panic!("unexpected operator {other}"),
                    }
                })
            })
            .collect()
    }
    /// The `(operator, value)` predicates of a WHERE clause made of `k <op> '<v>'` and `k IS NOT NULL` joined by AND.
    fn predicates(&self, mut w: &str) -> Vec<(String, String)> {
        let k = format!("{} ", crate::sql::quote_ident(self.st, "k"));
        let mut out = Vec::new();
        while !w.is_empty() {
            w = w
                .strip_prefix(" AND ")
                .unwrap_or(w)
                .strip_prefix(&k)
                .unwrap();
            if let Some(rest) = w.strip_prefix("IS NOT NULL") {
                w = rest;
                continue;
            }
            let (op, rest) = w.split_once(' ').unwrap();
            let (v, rest) = self.literal(rest);
            out.push((op.to_string(), v));
            w = rest;
        }
        out
    }
    /// The statement's answer from the fake index.
    fn answer(&self, sql: &str) -> Result<Option<String>> {
        if self.refuse.is_some_and(|r| sql.contains(r)) {
            test_bail!("invalid input value for the key's type");
        }
        if let Some(inner) = sql.strip_prefix("SELECT COUNT(*) FROM (") {
            let inner = inner.rsplit_once(") ").unwrap().0;
            let head = inner
                .strip_suffix(&format!(" {}", first_rows_clause(self.st, PROBE_ROWS)))
                .unwrap_or_else(|| panic!("not a bounded count: {sql}"));
            let n = self
                .hits(head)
                .len()
                .min(usize::try_from(PROBE_ROWS).unwrap());
            return Ok(Some(n.to_string()));
        }
        let (head, skip) = match sql.rsplit_once(" OFFSET ") {
            Some((h, rest)) => {
                let n = rest
                    .split(' ')
                    .next()
                    .and_then(|d| d.parse::<usize>().ok())
                    .unwrap_or_else(|| panic!("{sql}"));
                (h.strip_suffix(" LIMIT 1").unwrap_or(h), n)
            }
            None => (
                sql.strip_suffix(&format!(" {}", first_rows_clause(self.st, 1)))
                    .unwrap_or_else(|| panic!("not a first-row seek: {sql}")),
                0,
            ),
        };
        assert!(
            skip <= usize::try_from(PROBE_ROWS).unwrap(),
            "a deep probe: {sql}"
        );
        let found = if head.ends_with(" DESC") {
            self.hits(head).into_iter().rev().nth(skip)
        } else {
            self.hits(head).into_iter().nth(skip)
        };
        Ok(found.cloned())
    }
}

/// Owned key strings.
pub(super) fn keys(xs: impl IntoIterator<Item = impl ToString>) -> Vec<String> {
    xs.into_iter().map(|x| x.to_string()).collect()
}
