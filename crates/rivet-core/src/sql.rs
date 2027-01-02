//! Dialect SQL string building — the outbound half of source interaction.
//!
//! Builds and recognises the small SQL strings rivet sends to a source:
//! identifier quoting ([`quote_ident`]), the `SELECT * FROM <ident>` table-form
//! recogniser ([`strip_select_star_from`]), aggregate probes ([`aggregate_sql`]),
//! and scan-free row estimates ([`row_estimate_sql`]). Parsing the scalars read
//! back lives in the inbound mirror, [`crate::scalar`].
//!
//! Column and table names that come from user configuration must never be
//! interpolated raw into query strings — doing so opens a SQL injection vector
//! even when `start`/`end` bounds are typed integers.  Use [`quote_ident`] for
//! every identifier that is not a literal written by the developer.

pub(crate) mod dialect;
mod lexis;
mod page;
mod projection;
mod seek;
mod slice;
mod statement;

use dialect::{SqlEngine, comma_joined, derived};
pub use dialect::{quote_ident, row_estimate_sql};
pub use lexis::{shared_text, without_values};
pub use page::{
    BuiltQuery, COALESCED_CURSOR, CursorColumns, CursorEdge, Settling, cursor_edge_sql,
    first_row_sql, incremental_rows_sql, incremental_sql, keyset_page_sql, tuple_page_sql,
};
pub use projection::{Projection, select_all_of};
pub use seek::{KeyBound, KeySeeks, KeySide};
pub use slice::{
    ChunkWindow, Since, answering_sql, bucket_sql, chunk_count_sql, chunk_sql, key_window_sql,
    null_count_sql, row_count_sql, time_window_sql,
};
pub use statement::Statement;

/// The clause of the first `n` rows, for a test that reads a statement apart.
#[cfg(any(test, feature = "testkit"))]
pub fn first_rows_clause(engine: SqlEngine, n: i64) -> String {
    dialect::first_rows(engine, n)
}

/// The clause of the one row at `offset`, for a test that reads a statement apart.
#[cfg(any(test, feature = "testkit"))]
pub fn row_at_clause(engine: SqlEngine, offset: i64) -> String {
    dialect::row_at(engine, offset)
}

/// `COUNT` of the rows (`None`) or of the rows holding a value in `col`, for every column type the server stores.
fn count_expr(engine: SqlEngine, col: Option<&str>) -> String {
    let (count, through_case) = engine.count_form();
    let Some(col) = col else {
        return format!("{count}(*)");
    };
    let q = quote_ident(engine, col);
    if through_case {
        format!("{count}(CASE WHEN {q} IS NULL THEN NULL ELSE 1 END)")
    } else {
        format!("{count}({q})")
    }
}

/// `SELECT <items> FROM (<query>) <alias>`; a SQL Server query with a bare outer `ORDER BY` gets the `OFFSET 0 ROWS` a derived table requires.
fn select_over(engine: SqlEngine, items: &str, query: &str, alias: &str) -> Statement {
    let offset = engine
        .derived_order_offset()
        .filter(|_| bare_order_by(query))
        .unwrap_or("");
    Statement::spelled(format!(
        "SELECT {items} FROM ({query}{offset}) {}",
        derived(engine, alias)
    ))
}

/// How many rows `base` has, for `--reconcile`.
pub fn reconcile_count_sql(engine: SqlEngine, base: &Statement) -> Statement {
    select_over(engine, &count_expr(engine, None), base, "_rivet_reconcile")
}

/// The counts `counted` asks of `base` as one comma-joined text: its rows (`None`) or its values of a column.
pub fn value_counts_sql(
    engine: SqlEngine,
    base: &Statement,
    counted: &[Option<&str>],
) -> Statement {
    let counts: Vec<String> = counted.iter().map(|c| count_expr(engine, *c)).collect();
    select_over(engine, &comma_joined(engine, &counts), base, "_rivet_rb")
}

/// Whether `query` has an outer `ORDER BY` and no outer `TOP`, and no `OFFSET` or `FOR` after it.
fn bare_order_by(query: &str) -> bool {
    outer_keyword(query, "top").is_none()
        && outer_keyword(query, "order")
            .and_then(|at| query.get(at..))
            .is_some_and(|tail| {
                outer_keyword(tail, "offset").is_none() && outer_keyword(tail, "for").is_none()
            })
}

/// If `base_query` is exactly `SELECT * FROM <ident>` (the `table:` YAML
/// shortcut form), return the table ident; otherwise `None`.
///
/// Lets query builders append a `WHERE`/aggregate directly to the table instead
/// of wrapping the base in a subquery — which keeps the PG numeric catalog-hint
/// parser working and the generated SQL clean. Acceptance is deliberately
/// strict: any trailing clause (WHERE, JOIN, comma, alias, semicolon) → `None`,
/// so a query the user thought was filtered is never rewritten.
///
/// Shared by `pipeline::chunked` (chunk/aggregate/count SQL), `preflight`, and
/// `plan::partition`, so it lives in this leaf rather than being duplicated.
pub fn strip_select_star_from(base_query: &str) -> Option<&str> {
    let trimmed = base_query.trim();
    let after = strip_prefix_ascii_ci(trimmed, "select")
        .map(str::trim_start)
        .and_then(|s| s.strip_prefix('*'))
        .map(str::trim_start)
        .and_then(|s| strip_prefix_ascii_ci(s, "from"))?;
    parse_bare_table_ident(after.trim_start())
}

/// Like [`strip_select_star_from`] but accepts an explicit **plain column-list**
/// projection (`SELECT id, title, … FROM <ident>`) — the shape `rivet init`
/// scaffolds — not just `*`.
///
/// For a chunk-boundary probe (`min`/`max`/null-count/row-count of the chunk
/// column) the projection is irrelevant: with **no `WHERE`** the row set is the
/// whole table, so the column's extremes — and the row count — are identical
/// whether read through the wide projection or straight off the table. Reading
/// off the table lets the planner use the index instead of materialising every
/// wide row into a temp-file spill (the wrap measured ~3.2 GB of temp_files on
/// an 8.6 GB table).
///
/// Acceptance stays strict so a filtered / derived / joined / de-duplicated /
/// renamed query is never rewritten to the bare table: the projection must be
/// bare column references only — any `(` (function / subquery), quote, alias,
/// `DISTINCT`, or other token → `None`; any trailing clause after the table →
/// `None`. On `None` the caller wraps exactly as before.
pub fn strip_simple_projection_from(base_query: &str) -> Option<&str> {
    let trimmed = base_query.trim();
    let after_select = strip_prefix_ascii_ci(trimmed, "select").map(str::trim_start)?;
    // Split on the first whitespace-bounded `from`. The projection is validated
    // below to hold no `(`/quote, so that first `from` is necessarily the
    // table's FROM (a subquery's `from` would sit behind a `(`; a column named
    // `from` would need quoting) — never one inside a literal or derived table.
    let from_at = find_from_keyword(after_select)?;
    let projection = after_select.get(..from_at)?.trim();
    if !is_plain_column_list(projection) {
        return None;
    }
    parse_bare_table_ident(after_select.get(from_at + "from".len()..)?.trim_start())
}

/// Byte offset of the first whitespace/boundary-delimited `from` keyword
/// (ASCII case-insensitive), or `None`. Only meaningful once the preceding text
/// is known paren/quote-free (see [`strip_simple_projection_from`]). The keyword
/// is matched on bytes, so the offset and the byte after the keyword are char boundaries.
fn find_from_keyword(s: &str) -> Option<usize> {
    let bytes = s.as_bytes();
    let mut i = 0;
    while i + 4 <= bytes.len() {
        if seeded!(
            "projection-scan-cut-mid-character",
            s.split_at(i).1.split_at(4).0.eq_ignore_ascii_case("from"),
            bytes
                .get(i..(i + 4))
                .is_some_and(|word| word.eq_ignore_ascii_case(b"from"))
        ) && byte_before(bytes, i).is_none_or(|b| b.is_ascii_whitespace())
            && bytes.get(i + 4).is_none_or(u8::is_ascii_whitespace)
        {
            return Some(i);
        }
        i += 1;
    }
    None
}

/// The byte of `bytes` before the offset `at`; `None` at the start.
fn byte_before(bytes: &[u8], at: usize) -> Option<u8> {
    bytes.get(..at)?.last().copied()
}

/// A comma-separated list whose every item is ONE bare column reference (`col`, `t.col`, `*`); a second token in an item is an alias or a row limiter (`a AS b`, `a b`, `DISTINCT a`, `TOP 5 a`), and the query is then not the table.
fn is_plain_column_list(s: &str) -> bool {
    s.split(',').all(|item| {
        let item = item.trim();
        !item.is_empty()
            && item.chars().all(|c| {
                seeded!(
                    "aliased-projection-read-as-table",
                    c == ' ' || c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '*'),
                    c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '*')
                )
            })
    })
}

/// Validate `after_from` is a bare `[schema.]table` identifier with no trailing
/// clause (WHERE/JOIN/comma/alias/semicolon), returning it. Shared by the `*`
/// and column-list table-form recognisers so the strictness lives in one place.
fn parse_bare_table_ident(after_from: &str) -> Option<&str> {
    let rest = after_from.trim_start();
    let end = rest
        .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '.'))
        .unwrap_or(rest.len());
    let (ident, tail) = rest.split_at_checked(end)?;
    let parts: Vec<&str> = ident.split('.').collect();
    if !(1..=2).contains(&parts.len()) {
        return None;
    }
    for p in &parts {
        let mut chars = p.chars();
        match chars.next() {
            Some(c) if c.is_ascii_alphabetic() || c == '_' => {
                if !chars.all(|c| c.is_ascii_alphanumeric() || c == '_') {
                    return None;
                }
            }
            _ => return None,
        }
    }
    // No trailing payload allowed (WHERE/JOIN/etc.).
    if !tail.trim().is_empty() {
        return None;
    }
    Some(ident)
}

/// `s` without its leading `prefix` (ASCII case-insensitive); `None` when `s` does not start with it.
fn strip_prefix_ascii_ci<'a>(s: &'a str, prefix: &str) -> Option<&'a str> {
    if seeded!("query-prefix-cut-mid-character", true, false) {
        let (head, rest) = s.split_at(prefix.len().min(s.len()));
        return (head.len() == prefix.len() && head.eq_ignore_ascii_case(prefix)).then_some(rest);
    }
    let (head, rest) = s.split_at_checked(prefix.len())?;
    head.eq_ignore_ascii_case(prefix).then_some(rest)
}

/// The end of a column's values an [`aggregate_sql`] asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyEnd {
    Min,
    Max,
}

/// `SELECT <agg>(<col>) FROM …` for the `min` or the `max`, with
/// the `table:` fast path: a `SELECT * FROM <ident>` base aggregates the table
/// directly, anything else is wrapped as `… FROM (<base>) AS _rivet`.
///
/// Single source of truth for the chunked date/range detection
/// (`pipeline::chunked::detect`) and value-based partitioning
/// (`plan::partition`); `col` is quoted for the dialect internally.
pub fn aggregate_sql(
    engine: SqlEngine,
    end: KeyEnd,
    col: &str,
    base_query: &Statement,
) -> Statement {
    let q = quote_ident(engine, col);
    let agg = match end {
        KeyEnd::Min => "min",
        KeyEnd::Max => "max",
    };
    Statement::spelled(match strip_simple_projection_from(base_query) {
        Some(table_ident) => format!("SELECT {agg}({q}) AS rivet_agg FROM {table_ident}"),
        None => format!(
            "SELECT {agg}({q}) AS rivet_agg FROM ({base_query}) {}",
            derived(engine, "_rivet")
        ),
    })
}

/// `SELECT COUNT(*)` over at most `cap` rows of `table_ident`: the read stops at `cap`, so its cost never grows with the table.
pub fn bounded_count_sql(engine: SqlEngine, table_ident: &str, cap: usize) -> Statement {
    let alias = derived(engine, "_rivet_bounded");
    let inner = engine.select_first(cap, true, &format!("1 AS one FROM {table_ident}"));
    Statement::spelled(format!("SELECT COUNT(*) FROM ({inner}) {alias}"))
}

/// One row iff `col` of the base query holds a NULL, read unordered so the server stops at the first one.
pub fn null_key_probe_sql(engine: SqlEngine, col: &str, base_query: &Statement) -> Statement {
    null_row_probe_sql(engine, &[col], base_query)
}

/// One row iff a row of the base query holds NULL in every one of `cols`.
pub fn null_row_probe_sql(engine: SqlEngine, cols: &[&str], base_query: &Statement) -> Statement {
    let from = match strip_simple_projection_from(base_query) {
        Some(table_ident) => table_ident.to_string(),
        None => format!("({base_query}) {}", derived(engine, "_rivet_nullprobe")),
    };
    let null = |col: &&str| format!("{} IS NULL", quote_ident(engine, col));
    let null = cols.iter().map(null).collect::<Vec<_>>().join(" AND ");
    Statement::spelled(engine.select_first(1, false, &format!("1 FROM {from} WHERE {null}")))
}

/// The catalog name Oracle resolves one identifier part to: unquoted folds upper-case, double-quoted stays verbatim.
pub fn oracle_catalog_name(part: &str) -> String {
    match part.strip_prefix('"').and_then(|p| p.strip_suffix('"')) {
        Some(quoted) => quoted.to_string(),
        None => part.to_uppercase(),
    }
}

/// What a server finds under a relation's name: its schema, for a table the catalog's own number of it, and the database it was found in where the server says it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FoundRelation {
    pub schema: String,
    pub number: Option<String>,
    pub database: Option<String>,
}

/// The answers of a CHAR(31)-joined catalog read in their order, each a schema and, behind a CHAR(30) each, a table's number and the database; `None` for a name that finds nothing.
pub fn answers_of(joined: &str) -> Vec<Option<FoundRelation>> {
    joined
        .split('\u{1f}')
        .map(|answer| {
            let mut told = answer
                .split('\u{1e}')
                .map(|part| (!part.is_empty()).then(|| part.to_string()));
            let schema = told.next().flatten()?;
            Some(FoundRelation {
                schema,
                number: told.next().flatten(),
                database: told.next().flatten(),
            })
        })
        .collect()
}

/// What a refusal says of a key the table has and its rows may repeat.
pub const UNHELD_KEY: &str = "A key does not count while the server has it switched off or never \
     checked it over the rows it holds, or while it holds in each table a read gathers and not across them (a \
     PostgreSQL parent with `INHERITS` children, a MySQL MERGE table)";

/// A table name as it is written, whose schema only the methods here tell; a bare name has none, so no caller can assume `public` or `dbo` for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TableName<'a>(&'a str);

impl<'a> TableName<'a> {
    /// The name `written` in a config, a query or a catalog answer.
    pub fn written(written: &'a str) -> Self {
        Self(written)
    }

    /// The whole name, for a server that resolves it itself.
    pub fn as_written(self) -> &'a str {
        self.0
    }

    /// The schema the name states, `None` when the server's session decides it, and the name inside it.
    pub fn schema_and_name(self) -> (Option<&'a str>, &'a str) {
        match self.0.split_once('.') {
            Some((schema, name)) => (Some(schema), name),
            None => (None, self.0),
        }
    }

    /// The read of the whole table.
    pub fn select_all(self) -> Statement {
        Statement::spelled(format!("SELECT * FROM {}", self.0))
    }
}

impl std::fmt::Display for TableName<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

/// `(owner, table)` catalog literals for an Oracle `[owner.]table`: an unquoted
/// part folds upper-case as Oracle resolves it, a double-quoted part stays verbatim.
pub fn oracle_catalog_preds(qualified: TableName<'_>) -> (String, String) {
    let lit = |part: &str| format!("'{}'", oracle_catalog_name(part).replace('\'', "''"));
    let qualified = qualified.as_written();
    match qualified.rsplit_once('.') {
        Some((owner, table)) => (lit(owner), lit(table)),
        None => (
            "SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')".to_string(),
            lit(qualified),
        ),
    }
}

/// Whether `c` may be part of an unquoted identifier.
fn ident_byte(c: u8) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, b'_' | b'$' | b'#') || c >= 0x80
}

/// The byte that closes the quote `c` opens, if it opens one.
fn quote_closer(c: u8) -> Option<u8> {
    match c {
        b'\'' | b'"' | b'`' => Some(c),
        b'[' => Some(b']'),
        _ => None,
    }
}

/// Byte length of the comment that starts `rest`: a `--` line up to its line break, or a `/* */` block with the blocks nested in it (an unclosed one runs to the end); 0 when `rest` starts no comment.
fn comment_len(rest: &[u8]) -> usize {
    if rest.starts_with(b"--") {
        return rest.iter().position(|&c| c == b'\n').unwrap_or(rest.len());
    }
    if !rest.starts_with(b"/*") {
        return 0;
    }
    let (mut i, mut open) = (2, 1usize);
    while i < rest.len() && open > 0 {
        let tail = rest.get(i..).unwrap_or_default();
        if tail.starts_with(b"*/") {
            open -= 1;
            i += 2;
        } else if tail.starts_with(b"/*") {
            open += 1;
            i += 2;
        } else {
            i += 1;
        }
    }
    i
}

/// `rest` past its leading whitespace and comments.
fn skip_blank(rest: &str) -> &str {
    let mut rest = rest.trim_start();
    loop {
        match comment_len(rest.as_bytes()) {
            0 => return rest,
            n => rest = rest.get(n..).unwrap_or("").trim_start(),
        }
    }
}

/// Byte offset of the first `keyword` of `query` outside quotes, comments and parentheses.
fn outer_keyword(query: &str, keyword: &str) -> Option<usize> {
    let (b, kw) = (query.as_bytes(), keyword.as_bytes());
    let (mut depth, mut quote, mut i) = (0usize, None, 0);
    while let Some(&c) = b.get(i) {
        if let Some(end) = quote {
            quote = Some(end).filter(|&e| e != c);
            i += 1;
            continue;
        }
        let tail = b.get(i..).unwrap_or_default();
        let comment = comment_len(tail);
        if comment > 0 {
            i += comment;
            continue;
        }
        quote = quote_closer(c);
        match c {
            b'(' => depth += 1,
            b')' => depth -= usize::from(depth > 0),
            _ => {}
        }
        if depth == 0 && keyword_at(tail, kw) && !byte_before(b, i).is_some_and(ident_byte) {
            return Some(i);
        }
        i += 1;
    }
    None
}

/// Whether `rest` starts with `keyword`, in any letter case, as a whole word.
fn keyword_at(rest: &[u8], keyword: &[u8]) -> bool {
    rest.get(..keyword.len())
        .is_some_and(|word| word.eq_ignore_ascii_case(keyword))
        && rest.get(keyword.len()).is_none_or(|&n| !ident_byte(n))
}

/// One dot-separated part of a relation name, and whether the query quoted it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NamePart {
    pub name: String,
    pub quoted: bool,
}

/// The name part `rest` starts with and what follows it: a quoted one (`"…"`, `[…]`, `` `…` ``, a doubled closer standing for itself) or a bare run of identifier bytes that does not start with a digit.
fn name_part(rest: &str) -> Option<(NamePart, &str)> {
    let first = *rest.as_bytes().first()?;
    let Some(close) = quote_closer(first).filter(|_| first != b'\'') else {
        let len = rest.bytes().take_while(|&c| ident_byte(c)).count();
        let (name, tail) = rest.split_at_checked(len)?;
        let part = NamePart {
            name: name.to_string(),
            quoted: false,
        };
        return (len > 0 && !first.is_ascii_digit()).then_some((part, tail));
    };
    let close = char::from(close);
    let mut name = String::new();
    let mut chars = rest.get(1..)?.chars();
    while let Some(ch) = chars.next() {
        if ch != close {
            name.push(ch);
        } else if chars.as_str().starts_with(close) {
            chars.next();
            name.push(close);
        } else {
            let part = NamePart { name, quoted: true };
            return (!part.name.is_empty()).then_some((part, chars.as_str()));
        }
    }
    None
}

/// Whether a join, a comma list or a stray dotted name follows a relation.
fn joins_another(rest: &str) -> bool {
    const JOINS: [&str; 8] = [
        "join", "inner", "left", "right", "full", "outer", "cross", "natural",
    ];
    rest.starts_with([',', '.'])
        || JOINS
            .iter()
            .any(|kw| keyword_at(rest.as_bytes(), kw.as_bytes()))
}

/// Whether the clause after a relation starts here, so no alias stands between them.
fn ends_relation(rest: &str) -> bool {
    const CLAUSES: [&str; 13] = [
        "where",
        "group",
        "having",
        "order",
        "limit",
        "offset",
        "fetch",
        "union",
        "intersect",
        "except",
        "window",
        "for",
        "option",
    ];
    rest.is_empty()
        || rest.starts_with(';')
        || CLAUSES
            .iter()
            .any(|kw| keyword_at(rest.as_bytes(), kw.as_bytes()))
}

/// The relation the outermost `FROM` of `query` names first, part by part, and the text after that name; comments count as whitespace, and `only` skips PostgreSQL's `ONLY` before the name.
fn outer_name(query: &str, only: bool) -> Option<(Vec<NamePart>, &str)> {
    let from = outer_keyword(query, "from")?;
    let mut rest = skip_blank(query.get(from + 4..)?);
    if only && keyword_at(rest.as_bytes(), b"only") {
        rest = skip_blank(rest.get(4..)?);
    }
    let mut parts = Vec::new();
    loop {
        let (part, tail) = name_part(rest)?;
        parts.push(part);
        rest = skip_blank(tail);
        match rest.strip_prefix('.') {
            Some(after) => rest = skip_blank(after),
            None => return Some((parts, rest)),
        }
    }
}

/// The one relation the outermost `FROM` of `query` reads, part by part (`schema`, `table`); `None` when there is no such `FROM`, or it reads a subquery, a function call, a join or a comma list.
pub fn single_relation(query: &str, only: bool) -> Option<Vec<NamePart>> {
    lone_relation(query, only).map(|(parts, _)| parts)
}

/// [`single_relation`] and the text after its alias.
fn lone_relation(query: &str, only: bool) -> Option<(Vec<NamePart>, &str)> {
    let (parts, mut rest) = outer_name(query, only)?;
    if !ends_relation(rest) && !joins_another(rest) {
        if keyword_at(rest.as_bytes(), b"as") {
            rest = skip_blank(rest.get(2..)?);
        }
        rest = skip_blank(name_part(rest)?.1);
    }
    (!joins_another(rest)).then_some((parts, rest))
}

/// Whether the clauses `rest` of a query are made of names, values, operators and the words listed here: a bare word that stands right after a value and is not listed may start a clause nobody thought of.
fn only_listed_clauses(rest: &str) -> bool {
    const BEFORE_A_VALUE: [&str; 45] = [
        "where", "and", "or", "not", "is", "in", "like", "ilike", "between", "escape", "similar",
        "to", "regexp", "rlike", "collate", "at", "time", "interval", "case", "when", "then",
        "else", "exists", "any", "all", "some", "order", "by", "limit", "offset", "fetch", "next",
        "for", "of", "skip", "option", "percent", "with", "distinct", "from", "nulls", "mod",
        "div", "xor", "no",
    ];
    const AS_A_VALUE: [&str; 19] = [
        "null", "true", "false", "end", "asc", "desc", "first", "last", "row", "rows", "only",
        "ties", "update", "share", "key", "nowait", "locked", "zone", "unknown",
    ];
    let listed = |words: &[&str], word: &str| words.iter().any(|w| w.eq_ignore_ascii_case(word));
    let (mut rest, mut depth, mut after_value) = (skip_blank(rest), 0usize, false);
    while let Some(first) = rest.chars().next() {
        let word = name_part(rest).filter(|(part, _)| !part.quoted);
        let tail = word
            .as_ref()
            .map_or_else(|| skip_token(rest), |(_, tail)| tail);
        match (&word, first) {
            (_, '(') => depth += 1,
            (_, ')') if depth == 0 => return false,
            (_, ')') => depth -= 1,
            _ => {}
        }
        if let Some((part, _)) = word.filter(|_| depth == 0) {
            let leads = listed(&BEFORE_A_VALUE, &part.name);
            if after_value && !leads && !listed(&AS_A_VALUE, &part.name) {
                return false;
            }
            after_value = !leads;
        } else if depth == 0 {
            after_value = first.is_alphanumeric() || matches!(first, ')' | '\'' | '"' | '`' | '[');
        }
        rest = skip_blank(tail);
    }
    true
}

/// Whether each row of `query` is a row of the one relation it reads, so a column holds there what it holds in the relation: one `SELECT` with no join, grouping or set operation, and no other clause than those named here.
pub fn rows_of_one_relation(query: &str) -> bool {
    const KEEPS: [&str; 7] = [
        "where", "order", "limit", "offset", "fetch", "for", "option",
    ];
    const ADDS: [&str; 6] = ["group", "having", "union", "intersect", "except", "minus"];
    let starts = |text: &str, kw: &&str| keyword_at(text.as_bytes(), kw.as_bytes());
    let plain = |rest: &str| {
        rest.trim_matches(|c: char| c.is_whitespace() || c == ';')
            .is_empty()
            || (KEEPS.iter().any(|kw| starts(rest, kw)) && only_listed_clauses(rest))
    };
    starts(skip_blank(query), &"select")
        && lone_relation(query, false).is_some_and(|(_, rest)| plain(rest))
        && ADDS.iter().all(|kw| outer_keyword(query, kw).is_none())
}

/// The relation the outermost `FROM` of `query` names first, for a catalog probe of that table: `None` when a join or a comma list follows the name itself. What follows an alias is not read, so the driving table of `FROM t x CROSS APPLY f(x.id)` is still named.
pub fn first_relation(query: &str) -> Option<Vec<NamePart>> {
    let (parts, rest) = outer_name(query, false)?;
    (!joins_another(rest)).then_some(parts)
}

/// What a word outside quotes means to a scan for the relations a query reads.
#[derive(Clone, Copy, PartialEq, Eq)]
enum FromWord {
    /// `FROM` or `JOIN`: a relation follows.
    Opens,
    /// A word that may stand between `FROM` and the relation's name.
    Modifies,
    /// A word that ends the `FROM` list it stands in.
    Ends,
    /// Any other word: a relation's name where one is expected.
    Other,
}

impl FromWord {
    /// What `word` means where a relation is expected, or where none is.
    fn of(word: &str, expected: bool) -> Self {
        const ENDS: [&str; 14] = [
            "select",
            "values",
            "where",
            "group",
            "having",
            "order",
            "limit",
            "offset",
            "fetch",
            "union",
            "intersect",
            "except",
            "minus",
            "window",
        ];
        let is = |k: &&str| k.eq_ignore_ascii_case(word);
        if ["from", "join"].iter().any(is) {
            FromWord::Opens
        } else if ENDS.iter().any(is) || (expected && is(&"with")) {
            FromWord::Ends
        } else if expected && ["only", "lateral"].iter().any(is) {
            FromWord::Modifies
        } else {
            FromWord::Other
        }
    }
}

/// The dotted name `rest` starts with, as far as it is well formed, and what follows it.
fn dotted_name(rest: &str) -> Option<(Vec<NamePart>, &str)> {
    let (first, mut tail) = name_part(rest)?;
    let mut parts = vec![first];
    while let Some(after) = skip_blank(tail).strip_prefix('.') {
        tail = after;
        let Some((part, next)) = name_part(skip_blank(after)) else {
            break;
        };
        parts.push(part);
        tail = next;
    }
    Some((parts, tail))
}

/// `rest` past its first token when that token is no name: a string or another quoted text, a number, or one character.
fn skip_token(rest: &str) -> &str {
    let mut chars = rest.chars();
    let Some(first) = chars.next() else {
        return "";
    };
    let after = chars.as_str();
    let ident = |c: char| u8::try_from(c).map_or(true, ident_byte);
    match u8::try_from(first).ok().and_then(quote_closer) {
        Some(close) => after
            .split_once(char::from(close))
            .map_or("", |(_, tail)| tail),
        None if ident(first) => after.trim_start_matches(ident),
        None => after,
    }
}

/// Whether `query` is written so that it may return a second result: it runs a procedure, or holds another `SELECT` outside parentheses that no set operator joins to the one before.
pub fn may_return_more_results(query: &str) -> bool {
    let (mut depth, mut selects, mut joined) = (0usize, 0usize, false);
    let mut rest = skip_blank(query);
    while !rest.is_empty() {
        let Some((name, tail)) = dotted_name(rest) else {
            match rest.as_bytes().first() {
                Some(b'(') => depth += 1,
                Some(b')') if depth > 0 => depth -= 1,
                _ => {}
            }
            rest = skip_blank(skip_token(rest));
            continue;
        };
        rest = skip_blank(tail);
        let word = match name.as_slice() {
            [one] if !one.quoted && depth == 0 => one.name.to_ascii_uppercase(),
            _ => continue,
        };
        match word.as_str() {
            "EXEC" | "EXECUTE" => return true,
            "UNION" | "INTERSECT" | "EXCEPT" => joined = true,
            "SELECT" => selects += usize::from(!std::mem::take(&mut joined)),
            _ => {}
        }
    }
    selects > 1
}

/// Every name `query` puts where a relation stands, at any depth and in the order written: after `FROM`, after `JOIN` and after a comma of a `FROM` list. A name a `WITH` defines is among them; a function call is not.
pub fn relations_read(query: &str) -> Vec<Vec<NamePart>> {
    let mut found = Vec::new();
    let mut lists = Vec::new();
    let (mut in_list, mut expected) = (false, false);
    let mut rest = skip_blank(query);
    while !rest.is_empty() {
        let Some((name, tail)) = dotted_name(rest) else {
            if rest.starts_with('(') {
                lists.push(std::mem::replace(&mut in_list, expected));
            } else if rest.starts_with(')') {
                in_list = lists.pop().unwrap_or(false);
                expected = false;
            } else {
                expected = rest.starts_with(',') && in_list;
            }
            rest = skip_blank(skip_token(rest));
            continue;
        };
        rest = skip_blank(tail);
        let word = match name.as_slice() {
            [one] if !one.quoted => FromWord::of(&one.name, expected),
            _ => FromWord::Other,
        };
        match word {
            FromWord::Modifies => {}
            FromWord::Opens | FromWord::Ends => {
                in_list = word == FromWord::Opens;
                expected = in_list;
            }
            FromWord::Other => {
                let ends_here = rest.bytes().next().is_none_or(|b| {
                    ident_byte(b) || quote_closer(b).is_some() || b",);".contains(&b)
                });
                if std::mem::take(&mut expected) && ends_here {
                    found.push(name);
                }
            }
        }
    }
    found
}

/// Extract a `schema.table` (or bare `table`) from a single-relation `SELECT … FROM <name>` query.
pub fn table_from_simple_query(query: &str) -> Option<std::borrow::Cow<'_, str>> {
    let parts = first_relation(query)?;
    let dotted = |part: &NamePart| part.quoted && part.name.contains('.');
    let names: Vec<&str> = parts.iter().map(|part| part.name.as_str()).collect();
    (!parts.iter().any(dotted)).then(|| names.join(".").into())
}

/// The rows `query` selects, as text to compare: the query without its outermost projection and with `?` for the relation its outermost `FROM` names (the stream holds the name), lower-cased and with whitespace folded outside quotes; the whole query when it has no outermost `SELECT ... FROM`.
pub fn row_set(query: &str) -> String {
    let q = query.trim_matches(|c: char| c.is_whitespace() || c == ';');
    let rows = match (outer_keyword(q, "select"), outer_keyword(q, "from")) {
        (Some(select), Some(from)) if select < from => {
            let head = q.get(..select).unwrap_or_default();
            let tail = q.get(from..).unwrap_or_default();
            let cut = outer_relation(q)
                .and_then(|(_, at)| Some((q.get(from..at.start)?, q.get(at.end..)?)));
            match cut {
                Some((before, after)) => format!("{head}{before}?{after}"),
                None => format!("{head}{tail}"),
            }
        }
        _ => q.to_string(),
    };
    let (mut out, mut quote, mut gap) = (String::with_capacity(rows.len()), None, false);
    for c in rows.chars() {
        match quote {
            Some(end) => {
                out.push(c);
                quote = Some(end).filter(|&e| e != c);
            }
            None if c.is_whitespace() => gap = true,
            None => {
                if std::mem::take(&mut gap) && !out.is_empty() {
                    out.push(' ');
                }
                out.push(c.to_ascii_lowercase());
                quote = u8::try_from(c).ok().and_then(quote_closer).map(char::from);
            }
        }
    }
    out
}

/// The first relation the outermost `FROM` of `query` names, quotes stripped (`schema.table`); `None` for a subquery or no `FROM`.
pub fn outer_from_relation(query: &str) -> Option<String> {
    outer_relation(query).map(|(name, _)| name)
}

/// [`outer_from_relation`] with the bytes of `query` that spell the relation.
fn outer_relation(query: &str) -> Option<(String, std::ops::Range<usize>)> {
    let (ident, closer) = (ident_byte, quote_closer);
    let after_from = outer_keyword(query, "from")? + 4;
    let mut rest = skip_blank(query.get(after_from..)?);
    let start = query.len() - rest.len();
    let mut parts: Vec<&str> = Vec::new();
    loop {
        let first = *rest.as_bytes().first()?;
        let (part, tail) = match closer(first).filter(|_| first != b'\'') {
            Some(end) => rest.get(1..)?.split_once(char::from(end))?,
            None => {
                let end = rest.bytes().position(|c| !ident(c)).unwrap_or(rest.len());
                rest.split_at_checked(end)?
            }
        };
        if part.is_empty() {
            return None;
        }
        parts.push(part);
        match tail.strip_prefix('.') {
            Some(next) => rest = next,
            None => return Some((parts.join("."), start..query.len() - tail.len())),
        }
    }
}

/// How one item of an outermost select list names its column.
enum SelectItem {
    Star,
    Bare { base: NamePart, out: NamePart },
    Expression { alias: Option<NamePart> },
}

/// The items of the select list `list`, split at the commas outside quotes, comments and parentheses.
fn split_select_list(list: &str) -> Vec<&str> {
    let b = list.as_bytes();
    let (mut depth, mut quote, mut start, mut resume) = (0usize, None, 0, 0);
    let mut items = Vec::new();
    for (i, &c) in b.iter().enumerate() {
        if i < resume {
            continue;
        }
        if let Some(end) = quote {
            quote = Some(end).filter(|&e| e != c);
        } else if let n @ 1.. = comment_len(b.get(i..).unwrap_or_default()) {
            resume = i + n;
        } else {
            quote = quote_closer(c);
            match c {
                b'(' => depth += 1,
                b')' => depth -= usize::from(depth > 0),
                b',' if depth == 0 => {
                    items.extend(list.get(start..i));
                    start = i + 1;
                }
                _ => {}
            }
        }
    }
    items.extend(list.get(start..));
    items
}

/// The name part `text` is, after an optional `AS`, with nothing following it.
fn alias_only(text: &str) -> Option<NamePart> {
    let text = skip_blank(text);
    let text = match keyword_at(text.as_bytes(), b"as") {
        true => skip_blank(text.get(2..)?),
        false => text,
    };
    let (alias, tail) = name_part(text)?;
    skip_blank(tail).is_empty().then_some(alias)
}

/// What one select-list item is: `*`, a bare column reference with an optional `AS` alias, or an expression with the alias after its last `AS`.
fn select_item(item: &str) -> SelectItem {
    let item = skip_blank(item).trim_end();
    if item.ends_with('*') && !item.contains('(') {
        return SelectItem::Star;
    }
    let mut rest = item;
    let mut parts = Vec::new();
    while let Some((part, tail)) = name_part(rest) {
        parts.push(part);
        rest = skip_blank(tail);
        match rest.strip_prefix('.') {
            Some(after) => rest = skip_blank(after),
            None => break,
        }
    }
    let expression = || {
        let (mut from, mut last) = (0, None);
        for _ in 0..item.len() {
            let Some(at) = item.get(from..).and_then(|t| outer_keyword(t, "as")) else {
                break;
            };
            last = Some(from + at + 2);
            from += at + 2;
        }
        SelectItem::Expression {
            alias: last.and_then(|at| alias_only(item.get(at..)?)),
        }
    };
    let Some(base) = parts.pop() else {
        return expression();
    };
    if rest.is_empty() {
        return SelectItem::Bare {
            out: base.clone(),
            base,
        };
    }
    match keyword_at(rest.as_bytes(), b"as")
        .then(|| alias_only(rest))
        .flatten()
    {
        Some(out) => SelectItem::Bare { base, out },
        None => expression(),
    }
}

/// Whether the select-list name `part` spells `column`: an unquoted one in any letter case, a quoted one exactly.
fn names_column(part: &NamePart, column: &str) -> bool {
    match part.quoted {
        true => part.name == column,
        false => part.name.eq_ignore_ascii_case(column),
    }
}

/// The base column the output column `column` of the outermost `SELECT` of `query` is a bare reference to (`c`, `t.c`, `c AS x`, `*`); `None` for an expression, a `DISTINCT`/`TOP` list, a duplicate name or no select list.
pub fn bare_column_source(query: &str, column: &str) -> Option<NamePart> {
    let query = query.trim_matches(|c: char| c.is_whitespace() || c == ';');
    let select = outer_keyword(query, "select")?;
    let from = outer_keyword(query, "from").filter(|&f| f > select)?;
    let list = skip_blank(query.get(select + 6..from)?);
    if ["distinct", "all", "unique", "top"]
        .iter()
        .any(|kw| keyword_at(list.as_bytes(), kw.as_bytes()))
    {
        return None;
    }
    let mut found = None;
    for item in split_select_list(list) {
        let source = match select_item(item) {
            SelectItem::Star => NamePart {
                name: column.to_string(),
                quoted: true,
            },
            SelectItem::Bare { base, out } if names_column(&out, column) => base,
            SelectItem::Bare { .. } => continue,
            SelectItem::Expression { alias }
                if alias.as_ref().is_some_and(|a| names_column(a, column)) =>
            {
                return None;
            }
            SelectItem::Expression { .. } => continue,
        };
        if found.replace(source).is_some() {
            return None;
        }
    }
    found
}

#[cfg(test)]
mod tests {

    /// `bare_column_source` names the base column of a bare reference and nothing for an expression.
    #[test]
    fn a_bare_reference_names_its_base_column_and_an_expression_none() {
        let src = |q: &str, c: &str| bare_column_source(q, c).map(|p| p.name);
        let some = |s: &str| Some(s.to_string());
        assert_eq!(src("SELECT * FROM t", "c"), some("c"));
        assert_eq!(src("SELECT id, c FROM t", "C"), some("c"));
        assert_eq!(src("SELECT t.c AS x FROM t", "x"), some("c"));
        assert_eq!(src("SELECT t.c AS x FROM t", "c"), None);
        assert_eq!(src("SELECT \"Mixed\" FROM t", "Mixed"), some("Mixed"));
        assert_eq!(src("SELECT COALESCE(c, d) AS c FROM t", "c"), None);
        assert_eq!(
            src("SELECT id, CAST(id AS BIGINT) AS id FROM t", "id"),
            None
        );
        assert_eq!(src("SELECT c + 1 AS c FROM t", "c"), None);
        assert_eq!(src("SELECT c, c FROM t", "c"), None);
        assert_eq!(src("SELECT DISTINCT c FROM t", "c"), None);
        assert_eq!(src("SELECT TOP 5 c FROM t", "c"), None);
        assert_eq!(src("SELECT f(a, b) AS k, c FROM t", "c"), some("c"));
        assert_eq!(src("SELECT 1", "c"), None);
    }

    #[test]
    fn a_row_set_changes_with_the_filter_and_the_source_and_not_with_the_projection_or_layout() {
        let rows = row_set;
        assert_eq!(rows("SELECT * FROM orders"), "from ?");
        assert_eq!(
            rows("select id, added_later\n  from   \"Sales\".Orders ;\n"),
            "from ?",
            "the relation is the stream's to compare"
        );
        assert_eq!(
            rows("SELECT id FROM orders WHERE spent = 1"),
            "from ? where spent = 1"
        );
        assert_ne!(
            rows("SELECT id FROM orders WHERE spent = 1"),
            rows("SELECT id FROM orders WHERE spent = 0")
        );
        assert_ne!(
            rows("SELECT id FROM orders o JOIN a ON a.id = o.id"),
            rows("SELECT id FROM orders o JOIN b ON b.id = o.id")
        );
        assert_ne!(
            rows("SELECT id FROM orders WHERE note = 'a  B'"),
            rows("SELECT id FROM orders WHERE note = 'a b'"),
            "text inside quotes is kept as written"
        );
        assert_eq!(
            rows("SELECT id FROM orders WHERE note = 'a  B'"),
            "from ? where note = 'a  B'"
        );
        assert_eq!(
            rows("SELECT id, extract(year FROM created) y, 'x from y' s FROM [Order Lines] L"),
            "from ? l"
        );
        assert_eq!(
            rows("WITH recent AS (SELECT * FROM archive WHERE d > 1) SELECT id FROM recent"),
            "with recent as (select * from archive where d > 1) from ?"
        );
        assert_eq!(
            rows("SELECT a FROM (SELECT 1 a) x WHERE a > 0"),
            "from (select 1 a) x where a > 0"
        );
        assert_ne!(
            rows("SELECT id FROM a UNION ALL SELECT id FROM b"),
            rows("SELECT id FROM a UNION ALL SELECT id FROM c")
        );
        assert_eq!(rows("SELECT 1"), "select 1");
        assert_eq!(rows("VALUES (1)"), "values (1)");
        assert_eq!(rows("FROM t SELECT x"), "from t select x");
        assert_eq!(rows("selection FROM t"), "selection from t");
        assert_eq!(rows(""), "");
    }

    #[test]
    fn outer_from_relation_names_the_object_a_query_reads_and_nothing_else() {
        let rel = |q: &str| outer_from_relation(q);
        let t = |s: &str| Some(s.to_string());
        assert_eq!(rel("SELECT * FROM orders"), t("orders"));
        assert_eq!(
            rel("SELECT \"id\", \"updated_at\"\nFROM \"orders\"\n"),
            t("orders")
        );
        assert_eq!(
            rel("select `id` from `shop`.`orders` o where o.id > 1"),
            t("shop.orders")
        );
        assert_eq!(
            rel("SELECT id FROM [dbo].[order lines] AS l"),
            t("dbo.order lines")
        );
        assert_eq!(rel("SELECT id FROM RIVET.ORDERS"), t("RIVET.ORDERS"));
        assert_eq!(
            rel(
                "SELECT id, extract(year FROM created) y, 'x from y' s FROM orders JOIN users u ON 1=1"
            ),
            t("orders")
        );
        assert_eq!(
            rel("WITH recent AS (SELECT * FROM archive) SELECT * FROM recent"),
            t("recent")
        );
        assert_eq!(
            rel("SELECT id FROM orders"),
            rel("SELECT id, added_later FROM orders WHERE id > 0"),
            "a changed projection or filter reads the same object"
        );
        assert_ne!(rel("SELECT id FROM orders"), rel("SELECT id FROM orders_b"));
        assert_ne!(
            rel("SELECT id FROM a.orders"),
            rel("SELECT id FROM b.orders")
        );
        assert_eq!(rel("SELECT * FROM (SELECT 1) x"), None);
        assert_eq!(rel("SELECT 1"), None);
        assert_eq!(rel("FROM t"), t("t"));
        assert_eq!(rel("SELECT xfrom FROM t"), t("t"));
        assert_eq!(rel("SELECT fromx FROM t"), t("t"));
        assert_eq!(rel("SELECT 1 FROM\tt"), t("t"));
        assert_eq!(rel("SELECT (SELECT max(id) FROM inner_t) m"), None);
        assert_eq!(rel("SELECT ((1)) FROM t"), t("t"));
        assert_eq!(rel("SELECT ')' FROM t"), t("t"));
        assert_eq!(rel("SELECT \"a(\" FROM t"), t("t"));
        assert_eq!(rel("SELECT [from] FROM t"), t("t"));
        assert_eq!(rel("SELECT 1 FROM t.\"u v\".w x"), t("t.u v.w"));
        assert_eq!(rel("SELECT 1 FROM t."), None);
        assert_eq!(rel("SELECT 1 FROM \"\""), None);
        assert_eq!(rel("SELECT 1 fro"), None);
        assert_eq!(rel("SELECT 1 FROM 'literal'"), None);
        assert_eq!(rel("SELECT fromage FROM"), None);
        assert_eq!(rel("SELECT 'unterminated FROM t"), None);
    }

    #[test]
    fn a_table_name_tells_no_schema_for_a_bare_name_and_reads_as_written() {
        let bare = TableName::written("ord");
        assert_eq!(bare.schema_and_name(), (None, "ord"));
        assert_eq!(bare.select_all(), "SELECT * FROM ord");
        let stated = TableName::written("app.ord");
        assert_eq!(stated.schema_and_name(), (Some("app"), "ord"));
        assert_eq!(stated.select_all(), "SELECT * FROM app.ord");
        assert_eq!(
            (stated.as_written(), stated.to_string()),
            ("app.ord", "app.ord".to_string())
        );
    }

    #[test]
    fn oracle_catalog_names_fold_unquoted_parts_only() {
        let (o, t) = oracle_catalog_preds(TableName::written("rivet.orders"));
        assert_eq!((o.as_str(), t.as_str()), ("'RIVET'", "'ORDERS'"));
        let (o, t) = oracle_catalog_preds(TableName::written("orders"));
        assert_eq!(o, "SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')");
        assert_eq!(t, "'ORDERS'");
        assert_eq!(
            oracle_catalog_preds(TableName::written("\"Mixed\"")).1,
            "'Mixed'"
        );
        assert_eq!(oracle_catalog_preds(TableName::written("o'x")).1, "'O''X'");
    }
    use crate::sql::dialect::{SqlEngine, row_estimate_sql};
    use crate::sql::{
        FoundRelation, KeyEnd, NamePart, Statement, TableName, aggregate_sql, answers_of,
        bare_column_source, bounded_count_sql, comment_len, count_expr, find_from_keyword,
        first_relation, may_return_more_results, null_key_probe_sql, null_row_probe_sql,
        oracle_catalog_preds, outer_from_relation, outer_keyword, relations_read, row_set,
        rows_of_one_relation, select_over, single_relation, skip_blank, split_select_list,
        strip_prefix_ascii_ci, strip_select_star_from, strip_simple_projection_from,
    };

    /// The text a test asks a source with.
    fn asked(query: &str) -> Statement {
        Statement::in_test(query)
    }

    #[test]
    fn strip_select_star_from_accepts_simple_table_forms() {
        assert_eq!(
            strip_select_star_from("SELECT * FROM events"),
            Some("events")
        );
        assert_eq!(
            strip_select_star_from("select *  from  public.orders"),
            Some("public.orders")
        );
    }

    #[test]
    fn strip_select_star_from_rejects_anything_with_a_clause() {
        assert!(strip_select_star_from("SELECT * FROM events WHERE id > 1").is_none());
        assert!(strip_select_star_from("SELECT id FROM events").is_none());
        assert!(strip_select_star_from("SELECT * FROM a JOIN b").is_none());
        assert!(strip_select_star_from("SELECT * FROM events;").is_none());
        assert!(strip_select_star_from("SELECT * FROM a.b.c").is_none());
    }

    #[test]
    fn strip_simple_projection_accepts_plain_column_lists() {
        // The shape `rivet init` scaffolds: an explicit column list off a bare
        // table — the chunk-column probes can read straight off the table.
        assert_eq!(
            strip_simple_projection_from("SELECT id, title, body FROM content_items"),
            Some("content_items")
        );
        // Star still works (a superset of strip_select_star_from).
        assert_eq!(
            strip_simple_projection_from("SELECT * FROM events"),
            Some("events")
        );
        // Schema-qualified table, dotted columns, mixed case / extra whitespace.
        assert_eq!(
            strip_simple_projection_from("select a.x, a.y  from  public.users"),
            Some("public.users")
        );
        // Folded multi-line (YAML `>` block) collapses to one line of columns.
        assert_eq!(
            strip_simple_projection_from("SELECT id, a, b, c, d FROM content_items\n"),
            Some("content_items")
        );
    }

    #[test]
    fn strip_simple_projection_rejects_anything_that_changes_the_row_set() {
        // WHERE / JOIN / GROUP / trailing clause / `;` — the bare table no
        // longer matches the query's rows, so the caller must wrap (None).
        assert!(strip_simple_projection_from("SELECT id FROM t WHERE id > 1").is_none());
        assert!(
            strip_simple_projection_from("SELECT a.id FROM t a JOIN u ON a.id = u.id").is_none()
        );
        assert!(strip_simple_projection_from("SELECT id FROM t GROUP BY id").is_none());
        assert!(strip_simple_projection_from("SELECT id FROM t;").is_none());
        // DISTINCT changes the row count/set (would break the wrapped row COUNT).
        assert!(strip_simple_projection_from("SELECT DISTINCT id FROM t").is_none());
        // A function / expression in the projection — can't reason syntactically.
        assert!(strip_simple_projection_from("SELECT count(*) FROM t").is_none());
        assert!(strip_simple_projection_from("SELECT lower(name) FROM t").is_none());
        // A subquery / derived table: the first `from` is the inner one.
        assert!(strip_simple_projection_from("SELECT id FROM (SELECT id FROM y) z").is_none());
        // A string literal in the projection could hide a `from`.
        assert!(strip_simple_projection_from("SELECT 'from x' FROM t").is_none());
        // Three-part identifier is not `[schema.]table`.
        assert!(strip_simple_projection_from("SELECT id FROM a.b.c").is_none());
    }

    #[test]
    fn strip_simple_projection_rejects_a_projection_that_renames_or_limits() {
        for query in [
            "SELECT legacy_id AS id, name FROM customers",
            "SELECT legacy_id id, name FROM customers",
            "SELECT id, name AS label FROM customers",
            "SELECT TOP 10 id FROM customers",
            "SELECT ALL id FROM customers",
            "SELECT id,, name FROM customers",
        ] {
            assert_eq!(strip_simple_projection_from(query), None, "{query}");
        }
    }

    /// A table name starts with a letter or `_` in each of its parts; a leading digit is not a table.
    #[test]
    fn a_bare_table_ident_starts_with_a_letter_or_an_underscore_in_every_part() {
        for (query, table) in [
            ("SELECT * FROM _staging", Some("_staging")),
            ("SELECT * FROM _raw._orders", Some("_raw._orders")),
            ("SELECT * FROM t1", Some("t1")),
            ("SELECT * FROM 1t", None),
            ("SELECT * FROM public.1t", None),
            ("SELECT * FROM 1s.orders", None),
            ("SELECT * FROM 2024", None),
            ("SELECT * FROM public.", None),
            ("SELECT * FROM .orders", None),
            ("SELECT * FROM", None),
        ] {
            assert_eq!(strip_select_star_from(query), table, "{query}");
            assert_eq!(strip_simple_projection_from(query), table, "{query}");
        }
    }

    /// `FROM` is the keyword only as a whole word: a column that merely contains it does not end the projection.
    #[test]
    fn the_from_keyword_is_a_whole_word_wherever_it_stands() {
        for (text, at) in [
            ("id from t", Some(3)),
            ("id, valid_from from prices", Some(15)),
            ("id, from_date from prices", Some(14)),
            ("from t", Some(0)),
            ("id from", Some(3)),
            ("id fromage", None),
            ("valid_from", None),
            ("fro", None),
            ("", None),
        ] {
            assert_eq!(find_from_keyword(text), at, "{text:?}");
        }
        for (query, table) in [
            ("SELECT id, valid_from FROM prices", Some("prices")),
            ("SELECT id, from_date FROM prices", Some("prices")),
            (
                "SELECT valid_from, from_date, id FROM prices",
                Some("prices"),
            ),
            ("SELECT id FROM", None),
            ("SELECT FROM prices", None),
        ] {
            assert_eq!(strip_simple_projection_from(query), table, "{query}");
        }
    }

    /// Only a statement that starts with SELECT, and reaches FROM right after its `*`, is the table shortcut.
    #[test]
    fn only_a_statement_that_opens_with_select_is_the_table_shortcut() {
        assert_eq!(strip_prefix_ascii_ci("SeLeCt 1", "select"), Some(" 1"));
        assert_eq!(strip_prefix_ascii_ci("select", "select"), Some(""));
        assert_eq!(strip_prefix_ascii_ci("selec", "select"), None);
        assert_eq!(strip_prefix_ascii_ci("", "select"), None);
        assert_eq!(strip_prefix_ascii_ci("delete 1", "select"), None);
        for query in [
            "DELETE * FROM orders",
            "TABLE  * FROM orders",
            "SELECT * JOIN orders",
            "SELECT * frm",
            "SEL",
            "",
        ] {
            assert_eq!(strip_select_star_from(query), None, "{query:?}");
        }
        for query in ["DELETE id FROM orders", "UPDATE id FROM orders", "SEL"] {
            assert_eq!(strip_simple_projection_from(query), None, "{query:?}");
        }
    }

    #[test]
    fn the_alias_of_an_expression_is_the_one_after_its_last_as_and_a_comment_hides_a_comma() {
        let query = "SELECT abcdefgh AS x AS y, /* a, b */ name FROM t";
        assert_eq!(
            bare_column_source(query, "y"),
            None,
            "an expression aliased y is not a bare column"
        );
        assert_eq!(
            bare_column_source(query, "name").map(|p| p.name),
            Some("name".to_string())
        );
        assert_eq!(split_select_list("a, /* x, y */ b"), ["a", " /* x, y */ b"]);
        assert_eq!(split_select_list("a), (b, c), d"), ["a)", " (b, c)", " d"]);
    }

    #[test]
    fn a_bound_over_an_aliased_projection_is_read_from_the_query_not_the_table() {
        let query = "SELECT legacy_id AS id, name FROM customers";
        assert_eq!(
            aggregate_sql(SqlEngine::Postgres, KeyEnd::Min, "id", &asked(query)),
            "SELECT min(\"id\") AS rivet_agg FROM (SELECT legacy_id AS id, name FROM customers) AS _rivet"
        );
        assert_eq!(
            null_key_probe_sql(SqlEngine::Postgres, "id", &asked(query)),
            "SELECT 1 FROM (SELECT legacy_id AS id, name FROM customers) AS _rivet_nullprobe \
             WHERE \"id\" IS NULL LIMIT 1"
        );
    }

    #[test]
    fn aggregate_sql_fast_path_on_table_shortcut() {
        assert_eq!(
            aggregate_sql(
                SqlEngine::Postgres,
                KeyEnd::Min,
                "created_at",
                &asked("SELECT * FROM events")
            ),
            "SELECT min(\"created_at\") AS rivet_agg FROM events"
        );
    }

    #[test]
    fn aggregate_sql_wraps_a_real_query() {
        assert_eq!(
            aggregate_sql(
                SqlEngine::Postgres,
                KeyEnd::Max,
                "created_at",
                &asked("SELECT id, created_at FROM events WHERE x")
            ),
            "SELECT max(\"created_at\") AS rivet_agg FROM (SELECT id, created_at FROM events WHERE x) AS _rivet"
        );
        // dialect quoting flows through.
        assert!(
            aggregate_sql(
                SqlEngine::Mysql,
                KeyEnd::Min,
                "d",
                &asked("SELECT d FROM t WHERE 1")
            )
            .contains("min(`d`)")
        );
    }

    /// The bounded count reads at most `cap` rows on every dialect.
    #[test]
    fn bounded_count_sql_stops_at_the_cap_on_every_dialect() {
        assert_eq!(
            bounded_count_sql(SqlEngine::Postgres, "public.t", 6),
            "SELECT COUNT(*) FROM (SELECT 1 AS one FROM public.t LIMIT 6) AS _rivet_bounded"
        );
        assert_eq!(
            bounded_count_sql(SqlEngine::Mysql, "t", 6),
            "SELECT COUNT(*) FROM (SELECT 1 AS one FROM t LIMIT 6) AS _rivet_bounded"
        );
        assert_eq!(
            bounded_count_sql(SqlEngine::Mssql, "dbo.t", 6),
            "SELECT COUNT(*) FROM (SELECT TOP (6) 1 AS one FROM dbo.t) AS _rivet_bounded"
        );
        assert_eq!(
            bounded_count_sql(SqlEngine::Oracle, "t", 6),
            "SELECT COUNT(*) FROM (SELECT 1 AS one FROM t FETCH FIRST 6 ROWS ONLY) \"_rivet_bounded\""
        );
    }

    #[test]
    fn null_key_probe_sql_is_a_presence_probe_not_a_count() {
        // Bare table / simple projection → probe the table directly (PG `LIMIT 1`).
        assert_eq!(
            null_key_probe_sql(
                SqlEngine::Postgres,
                "id",
                &asked("SELECT id, title FROM orders")
            ),
            "SELECT 1 FROM orders WHERE \"id\" IS NULL LIMIT 1"
        );
        // MSSQL has no LIMIT in this position → TOP 1.
        assert_eq!(
            null_key_probe_sql(SqlEngine::Mssql, "id", &asked("SELECT * FROM orders")),
            "SELECT TOP 1 1 FROM orders WHERE [id] IS NULL"
        );
        // A filtered query can't be reasoned about → wrap, exactly as before.
        assert_eq!(
            null_key_probe_sql(
                SqlEngine::Postgres,
                "id",
                &asked("SELECT id FROM orders WHERE x > 1")
            ),
            "SELECT 1 FROM (SELECT id FROM orders WHERE x > 1) AS _rivet_nullprobe \
             WHERE \"id\" IS NULL LIMIT 1"
        );
        assert_eq!(
            null_row_probe_sql(SqlEngine::Postgres, &["c", "d"], &asked("SELECT * FROM t")),
            "SELECT 1 FROM t WHERE \"c\" IS NULL AND \"d\" IS NULL LIMIT 1"
        );
        // Never a COUNT — that full scan was the whole problem.
        assert!(
            !null_key_probe_sql(SqlEngine::Mysql, "k", &asked("SELECT * FROM t")).contains("COUNT")
        );
    }

    #[test]
    fn row_estimate_sql_is_scan_free_or_skipped_per_dialect() {
        // Postgres: planner stats (reltuples), never COUNT(*).
        let pg = row_estimate_sql(SqlEngine::Postgres, "warranty").expect("PG has an estimate");
        assert!(pg.contains("reltuples") && pg.contains("pg_class"), "{pg}");
        assert!(!pg.contains("COUNT"), "estimate must not scan: {pg}");
        // SQL Server: partition stats (maintained count), never COUNT(*).
        let ms = row_estimate_sql(SqlEngine::Mssql, "dbo.warranty").expect("MSSQL has an estimate");
        assert!(
            ms.contains("sys.partitions") && ms.contains("OBJECT_ID('dbo.warranty')"),
            "{ms}"
        );
        assert!(!ms.contains("COUNT"), "estimate must not scan: {ms}");
        // MySQL: no trustworthy scan-free count (TABLE_ROWS/EXPLAIN ±30-50%) →
        // skipped (None), never a misleading density figure.
        assert!(row_estimate_sql(SqlEngine::Mysql, "warranty").is_none());
        assert!(row_estimate_sql(SqlEngine::Mysql, "shop.warranty").is_none());
    }

    /// [`find_from_keyword`] as 0.31.0 spelled it: defined for ASCII text only.
    fn find_from_keyword_before(s: &str) -> Option<usize> {
        let bytes = s.as_bytes();
        (0..bytes.len().max(3) - 3).find(|&i| {
            s[i..i + 4].eq_ignore_ascii_case("from")
                && (i == 0 || bytes[i - 1].is_ascii_whitespace())
                && (i + 4 == bytes.len() || bytes[i + 4].is_ascii_whitespace())
        })
    }

    /// [`strip_prefix_ascii_ci`] as 0.31.0 spelled it: defined for ASCII text only.
    fn strip_prefix_ascii_ci_before<'a>(s: &'a str, prefix: &str) -> Option<&'a str> {
        if s.len() >= prefix.len() && s[..prefix.len()].eq_ignore_ascii_case(prefix) {
            Some(&s[prefix.len()..])
        } else {
            None
        }
    }

    /// Query-shaped text: SQL words and punctuation in any order, with multi-byte characters among them when `non_ascii`.
    fn query_text(non_ascii: bool) -> impl proptest::strategy::Strategy<Value = String> {
        use proptest::strategy::Strategy as _;
        let mut pieces = vec![
            "select", "SELECT", "from", "FROM", "From", "with", "as", "where", " ", "  ", "\t",
            "\n", "*", ",", ".", ";", "(", ")", "'", "\"", "`", "[", "]", "/*", "*/", "--", "t",
            "id", "a.b", "_x", "1", "$", "#", "fro", "sel",
        ];
        if non_ascii {
            pieces.extend([
                "\u{e9}",
                "\u{446}",
                "\u{2014}",
                "\u{1f600}",
                "\u{a0}",
                "\u{3000}",
            ]);
        }
        proptest::collection::vec(proptest::sample::select(pieces), 0..14).prop_map(|p| p.concat())
    }

    /// Joined answers keep their places, an empty one as `None`, only a table has a number, and a database stands behind it.
    #[test]
    fn joined_answers_keep_their_places() {
        let of = |schema: &str, number: Option<&str>, database: Option<&str>| {
            Some(FoundRelation {
                schema: schema.into(),
                number: number.map(Into::into),
                database: database.map(Into::into),
            })
        };
        let a = |schema: &str, number: Option<&str>| of(schema, number, None);
        assert_eq!(
            answers_of("a\u{1e}7\u{1e}App\u{1f}v\u{1e}\u{1e}App"),
            [of("a", Some("7"), Some("App")), of("v", None, Some("App"))]
        );
        assert_eq!(
            answers_of("a\u{1e}7\u{1f}\u{1f}b\u{1e}\u{1f}c"),
            [a("a", Some("7")), None, a("b", None), a("c", None)]
        );
        assert_eq!(answers_of(""), [None]);
    }

    /// Every relation of a query is named in the order written, at any depth, and nothing that is no relation is.
    #[test]
    fn the_relations_of_a_query_are_all_named() {
        let read = |q: &str| {
            relations_read(q)
                .iter()
                .map(|name| {
                    let part = |p: &NamePart| {
                        if p.quoted {
                            format!("<{}>", p.name)
                        } else {
                            p.name.clone()
                        }
                    };
                    name.iter().map(part).collect::<Vec<_>>().join(".")
                })
                .collect::<Vec<_>>()
                .join(" ")
        };
        for (query, names) in [
            ("SELECT * FROM t", "t"),
            (
                "select a, b from s . t x where a in (1, 2) order by a, b",
                "s.t",
            ),
            (
                "SELECT * FROM \"T\", [u] v, `w` WHERE a = 'from x'",
                "<T> <u> <w>",
            ),
            (
                "SELECT * FROM a JOIN b ON a.i = b.i LEFT JOIN c USING (i), d",
                "a b c d",
            ),
            (
                "SELECT * FROM (SELECT x, y FROM t /* from z */) q, u -- from z",
                "t u",
            ),
            ("SELECT * FROM (a CROSS JOIN b), c", "a b c"),
            (
                "WITH x AS (SELECT * FROM t) SELECT * FROM x UNION ALL SELECT 1, 2 FROM y",
                "t x y",
            ),
            (
                "SELECT * FROM (WITH x AS (SELECT 1 FROM t) SELECT * FROM x) z",
                "t x",
            ),
            ("SELECT * FROM t WITH (NOLOCK), u WITH (NOLOCK)", "t u"),
            ("SELECT * FROM ONLY t, LATERAL f(t.a, 1) g, ONLY (u)", "t u"),
            ("SELECT * FROM t@far, u", "u"),
            (
                "SELECT (SELECT MAX(i) FROM b) m, 1.5 FROM t WHERE EXISTS (SELECT 1 FROM c)",
                "b t c",
            ),
            (
                "SELECT * FROM t GROUP BY a, b HAVING 1 > 0 LIMIT 5, 10",
                "t",
            ),
            ("SELECT \"from\" a, `join` b FROM t", "t"),
            ("SELECT 2from a FROM t", "t"),
            ("SELECT 1", ""),
            ("SELECT * FROM", ""),
            ("SELECT * FROM t )) , u", "t"),
        ] {
            assert_eq!(read(query), names, "{query}");
        }
    }

    /// The one relation a simple query reads, whatever stands around it; a comment is whitespace wherever it stands.
    /// Only one plain `SELECT` over one relation keeps its rows; a join, a grouping, a set operation or any clause not named as keeping them does not.
    #[test]
    fn rows_of_one_relation_declines_what_can_add_a_null() {
        for kept in [
            "SELECT * FROM t",
            " /* c */ select a, b AS c from s.t x ; ",
            "SELECT DISTINCT a FROM t WHERE b IN (SELECT b FROM u GROUP BY b)",
            "SELECT a FROM t AS x WHERE a > 1 ORDER BY a LIMIT 5",
            "SELECT a FROM t ORDER BY a OFFSET 0 ROWS",
            "SELECT a FROM t WHERE model = 1 AND (b = 'x' OR f(c) IS NULL) AND d::date > DATE '2026-01-01'",
            "SELECT a FROM t WHERE CASE WHEN a > 1 THEN true ELSE false END ORDER BY a DESC NULLS LAST",
            "SELECT a FROM t WHERE \"a\" = [b] FETCH FIRST 5 ROWS ONLY",
            "SELECT a FROM t WHERE a > -- of the week\n 1 FOR UPDATE SKIP LOCKED;",
        ] {
            assert!(rows_of_one_relation(kept), "{kept}");
        }
        for made in [
            "SELECT b.a FROM t x LEFT JOIN t b ON b.a = x.a",
            "SELECT b.a FROM t x(a) RIGHT JOIN (VALUES (1)) v(c) ON true",
            "SELECT y.a FROM t x OUTER APPLY f(x.a) y",
            "SELECT a FROM t GROUP BY ROLLUP (a)",
            "SELECT a FROM t WHERE a > 1 GROUP BY a WITH ROLLUP",
            "SELECT a FROM t UNION ALL SELECT NULL",
            "SELECT a FROM t WHERE a > 1 UNION ALL SELECT NULL",
            "WITH c AS (SELECT b.a FROM t x LEFT JOIN t b ON true) SELECT a FROM c",
            "SELECT a FROM (SELECT NULL AS a) x",
            "SELECT 1",
            "SELECT a FROM t WHERE a > 0 MODEL DIMENSION BY (a) MEASURES (b) RULES (b[9] = NULL)",
            "SELECT a FROM t WHERE (a > 0) MODEL DIMENSION BY (a) MEASURES (b) RULES (b[9] = NULL)",
            "SELECT a FROM t WHERE b = 'x' MODEL DIMENSION BY (a) MEASURES (b) RULES (b[9] = NULL)",
            "SELECT a FROM t WHERE b IS NULL MODEL DIMENSION BY (a) MEASURES (b) RULES (b[9] = NULL)",
            "SELECT a FROM t WHERE \"b\" > c QUALIFY d",
            "SELECT a FROM t WHERE (b > c) QUALIFY (d)",
            "SELECT a FROM t ORDER BY a DESC SETTINGS b",
            "SELECT a FROM t WHERE a > 1) UNION (SELECT NULL",
        ] {
            assert!(!rows_of_one_relation(made), "{made}");
        }
    }

    #[test]
    fn single_relation_reads_one_table_and_declines_the_rest() {
        let rel = |q: &str| {
            single_relation(q, true).map(|parts| {
                let shown = |p: &NamePart| match p.quoted {
                    true => format!("<{}>", p.name),
                    false => p.name.clone(),
                };
                parts.iter().map(shown).collect::<Vec<_>>().join(".")
            })
        };
        for (q, want) in [
            ("SELECT a FROM t", Some("t")),
            ("select a from s.t x where a = 1", Some("s.t")),
            (
                "SELECT a FROM ONLY inventory.items",
                Some("inventory.items"),
            ),
            (
                "SELECT a FROM \"T x\".\"a\"\"b\" AS \"X\" ORDER BY a",
                Some("<T x>.<a\"b>"),
            ),
            ("SELECT a FROM [s].[c]]d] WITH (NOLOCK)", Some("<s>.<c]d>")),
            ("SELECT a FROM `m`;", Some("<m>")),
            ("SELECT a FROM t;", Some("t")),
            ("SELECT a FROM s . t LIMIT 5", Some("s.t")),
            ("SELECT a FROM db.s.t", Some("db.s.t")),
            ("SELECT a FROM caf\u{e9} c", Some("caf\u{e9}")),
            (
                "SELECT 'it''s from x' AS y, a_from, fromage FROM t",
                Some("t"),
            ),
            ("SELECT (SELECT 1 FROM i) AS s FROM t", Some("t")),
            ("SELECT a FROM t TABLESAMPLE SYSTEM (1)", Some("t")),
            ("SELECT a -- rows from the last week\nFROM t", Some("t")),
            ("SELECT a\n-- taken from legacy\nFROM t", Some("t")),
            ("SELECT a /* from b */ FROM t", Some("t")),
            (
                "SELECT a /* outer /* from b */ still a comment */ FROM t",
                Some("t"),
            ),
            (
                "SELECT a FROM /* the table */ s /* . */ . t -- from b",
                Some("s.t"),
            ),
            ("SELECT a FROM t -- from b", Some("t")),
            ("SELECT a FROM t /* from b */ WHERE a = 1", Some("t")),
            ("SELECT a FROM t/* from b */x", Some("t")),
            ("SELECT '-- not a comment' AS c FROM t", Some("t")),
            ("SELECT \"a--b\", [c/*d] FROM t", Some("t")),
            ("SELECT a FROM t JOIN u ON 1 = 1", None),
            ("SELECT a FROM t x LEFT JOIN u USING (a)", None),
            ("SELECT a FROM t NATURAL JOIN u", None),
            ("SELECT a FROM t, u", None),
            ("SELECT a FROM t x, u", None),
            ("SELECT a FROM t x.y", None),
            ("SELECT a FROM (SELECT * FROM foo) s", None),
            ("SELECT a FROM generate_series(1, 3)", None),
            ("SELECT a FROM 1", None),
            ("SELECT a FROM \"\"", None),
            ("SELECT a FROM \"never closed", None),
            ("SELECT a FROM s.", None),
            ("SELECT a FROM t AS", None),
            ("SELECT a -- FROM t", None),
            ("SELECT a /* FROM t", None),
            ("SELECT 1", None),
        ] {
            assert_eq!(rel(q).as_deref(), want, "{q:?}");
        }
        assert_eq!(
            rel("SELECT a FROM only"),
            None,
            "ONLY is skipped, and no name follows it"
        );
        let plain = |q: &str| single_relation(q, false).map(|p| p[0].name.clone());
        assert_eq!(plain("SELECT a FROM only").as_deref(), Some("only"));
        assert_eq!(plain("SELECT a FROM ONLY t").as_deref(), Some("ONLY"));
    }

    /// The first relation is named when an alias stands before a join or an APPLY, and not when the join follows the name itself.
    #[test]
    fn first_relation_names_the_driving_table_past_an_alias() {
        let first = |q: &str| {
            first_relation(q).map(|p| {
                p.iter()
                    .map(|p| p.name.as_str())
                    .collect::<Vec<_>>()
                    .join(".")
            })
        };
        for (q, want) in [
            (
                "SELECT o.* FROM dbo.orders o CROSS APPLY dbo.f(o.id) x",
                Some("dbo.orders"),
            ),
            ("SELECT a FROM t x JOIN u ON 1 = 1", Some("t")),
            ("SELECT a FROM t x, u", Some("t")),
            ("SELECT a -- from b\nFROM s . t WHERE a = 1", Some("s.t")),
            ("SELECT 'it''s from x' AS y FROM t", Some("t")),
            ("SELECT a FROM t JOIN u ON 1 = 1", None),
            ("SELECT a FROM t, u", None),
            ("SELECT a FROM (SELECT 1) s", None),
        ] {
            assert_eq!(first(q).as_deref(), want, "{q:?}");
        }
    }

    /// A procedure and a second free-standing `SELECT` may bring a second result; a set operator, a subquery, a CTE and quoted text bring none.
    #[test]
    fn a_second_result_is_expected_of_a_procedure_and_of_a_second_select() {
        for q in [
            "EXEC dbo.report",
            "DECLARE @n int = 1; execute dbo.report @n",
            "SELECT 1 AS id; SELECT 2 AS id",
            "SELECT 1 AS id\nSELECT 2 AS id",
            "SELECT id INTO #z FROM t; SELECT id FROM #z",
            "SELECT (1) AS id; SELECT ((2)) AS id; SELECT 3 AS id",
            "SELECT (1) AS id; SELECT 2 AS id",
            "SELECT 1) SELECT 2",
        ] {
            assert!(may_return_more_results(q), "{q:?}");
        }
        for q in [
            "SELECT id FROM t ORDER BY id",
            "SELECT 1 UNION ALL SELECT 2 EXCEPT SELECT 3",
            "WITH x AS (SELECT id FROM t) SELECT id FROM x",
            "SELECT (SELECT MAX(id) FROM t) AS m, [select], 'exec' FROM t -- select",
            "DECLARE @n int = (SELECT 1); SELECT @n AS n",
        ] {
            assert!(!may_return_more_results(q), "{q:?}");
        }
    }

    /// A `FROM` inside a comment is not the outermost one: the stream of a commented query is its table.
    #[test]
    fn a_comment_is_never_read_as_the_outer_from() {
        for q in [
            "SELECT amount -- rows from the last week\nFROM t",
            "SELECT amount\n-- taken from legacy\nFROM t",
            "SELECT amount /* from b */ FROM t",
            "SELECT amount /* from b\n*/ FROM /* from c */ t",
            "SELECT amount FROM t -- from b",
        ] {
            assert_eq!(outer_from_relation(q).as_deref(), Some("t"), "{q:?}");
        }
    }

    /// Golden byte offsets of the outermost `FROM`: nesting, a quoted `from`, a doubled quote, identifier boundaries, a stray `)`.
    #[test]
    fn the_outer_from_is_found_at_its_byte_offset() {
        let f = |q: &str| outer_keyword(q, "from");
        assert_eq!(f("SELECT a FROM t"), Some(9));
        assert_eq!(f("select a frOm t"), Some(9));
        for q in [
            "SELECT (SELECT x FROM i) FROM t",
            "SELECT 'from' FROM t",
            "SELECT 'it''s from x' FROM t",
            "SELECT aaaaaaaaaaaaaaaaaaaaaaaaaaaa, 'it''s' FROM t",
            "SELECT a_from, fromage FROM t",
            "SELECT a -- from x\nFROM t",
            "SELECT a /* from x */ FROM t",
        ] {
            assert_eq!(f(q), q.rfind("FROM"), "{q:?}");
        }
        assert_eq!(
            f(") FROM t"),
            Some(2),
            "a stray `)` does not hide what follows"
        );
        assert_eq!(f("SELECT 1"), None);
        assert_eq!(f("SELECT (x FROM t)"), None);
        assert_eq!(f("xfrom t"), None, "preceded by an identifier byte");
        assert_eq!(f("from_x"), None, "followed by an identifier byte");
        assert_eq!(f("fro"), None);
        assert_eq!(f("x from"), Some(2), "the end of the text is a boundary");
    }

    /// A comment's length: a line up to its break, a block with the blocks nested in it, the rest of the text when it never closes.
    #[test]
    fn a_comment_ends_at_its_line_break_or_its_matching_close() {
        for (text, len) in [
            ("-- x\ny", 4),
            ("--", 2),
            ("-- to the end", 13),
            ("/* x */y", 7),
            ("/**/y", 4),
            ("/* a /* b */ c */y", 17),
            ("/*  /**/ x */y", 13),
            ("/* never closed", 15),
            ("/* a /* b */ still open", 23),
            ("- not one", 0),
            ("/ * not one", 0),
            ("", 0),
        ] {
            assert_eq!(comment_len(text.as_bytes()), len, "{text:?}");
        }
        assert_eq!(skip_blank("  -- a\n /* b */\n\tx -- c"), "x -- c");
        assert_eq!(skip_blank("-- only a comment"), "");
    }

    /// The hostile shapes of a query, about `mb` bytes each, with whether `single_relation` names a relation in it.
    fn relation_shapes(mb: usize) -> Vec<(&'static str, String, bool)> {
        vec![
            ("dashes", "-".repeat(mb), false),
            ("open blocks", "/*".repeat(mb / 2), false),
            ("closed blocks", "/**/".repeat(mb / 4), false),
            ("open parentheses", "(".repeat(mb), false),
            ("double quotes", "\"".repeat(mb), false),
            ("`from` repeated", "from ".repeat(mb / 5), true),
            (
                "a name of a megabyte of parts",
                format!("SELECT a FROM {}", "a.".repeat(mb / 2)),
                false,
            ),
            (
                "a quoted name never closed",
                format!("SELECT a FROM \"{}", "a".repeat(mb)),
                false,
            ),
            (
                "blanks after FROM",
                format!("SELECT a FROM{}t", " ".repeat(mb)),
                true,
            ),
            (
                "`AS` repeated in one select item",
                format!("SELECT {}c FROM t", "x AS ".repeat(mb / 5)),
                true,
            ),
            (
                "a select list of a megabyte of items",
                format!("SELECT {}c FROM t", "a,".repeat(mb / 2)),
                true,
            ),
            (
                "a dotted name",
                format!("SELECT a FROM {}", "a.".repeat(mb / 2)),
                false,
            ),
            (
                "open brackets",
                format!("SELECT a FROM t {}", "[".repeat(mb)),
                false,
            ),
            (
                "comments after FROM",
                format!("SELECT a FROM {}t", "--\n".repeat(mb / 3)),
                true,
            ),
        ]
    }

    /// Hostile queries are read in one pass: the same answer at a CPU cost that grows with the input.
    #[test]
    fn the_relation_readers_are_linear_on_a_hostile_megabyte() {
        use crate::test_budget::{SCALE, SMALL, linear_cost};
        for ((label, small, named), (_, large, _)) in relation_shapes(SMALL)
            .into_iter()
            .zip(relation_shapes(SMALL * SCALE))
        {
            let (got_small, got_large) = linear_cost(label, small, large, |input: &String| {
                let read = single_relation(input, true).is_some();
                let _ = (
                    outer_from_relation(input),
                    row_set(input).len(),
                    bare_column_source(input, "c"),
                    relations_read(input).len(),
                );
                read
            });
            assert_eq!((got_small, got_large), (named, named), "{label}");
        }
    }

    /// Every recogniser and SQL builder of this module over `query`; a panic is the failure.
    fn recognise_everything(query: &str) {
        let _ = strip_select_star_from(query);
        let _ = strip_simple_projection_from(query);
        let _ = row_set(query);
        let _ = outer_from_relation(query);
        let _ = single_relation(query, true);
        let _ = single_relation(query, false);
        let _ = first_relation(query);
        let _ = bare_column_source(query, "c");
        let _ = relations_read(query);
        for engine in SqlEngine::ALL {
            let _ = aggregate_sql(engine, KeyEnd::Min, "id", &asked(query));
            let _ = null_key_probe_sql(engine, "id", &asked(query));
            assert!(select_over(engine, &count_expr(engine, None), query, "r").contains(query));
            let _ = bounded_count_sql(engine, query, 6);
        }
    }

    /// Only a SQL Server query with a bare outer ORDER BY gets `OFFSET 0 ROWS`; every other shape is wrapped as written.
    #[test]
    fn only_a_bare_outer_order_by_gets_offset_zero_on_sql_server() {
        let wrap = |engine, q: &str| select_over(engine, "COUNT(*)", q, "r").into_text();
        for q in [
            "SELECT a FROM t ORDER BY a",
            "SELECT a FROM t order\nby a DESC -- newest",
            "SELECT [top], [for] FROM t ORDER BY [offset]",
            "SELECT (SELECT TOP 1 b FROM u) AS b FROM t ORDER BY a",
            "SELECT a FROM t FOR SYSTEM_TIME ALL ORDER BY a",
        ] {
            assert_eq!(
                wrap(SqlEngine::Mssql, q),
                format!("SELECT COUNT(*) FROM ({q}\nOFFSET 0 ROWS) AS r")
            );
            for engine in [SqlEngine::Postgres, SqlEngine::Mysql] {
                assert_eq!(wrap(engine, q), format!("SELECT COUNT(*) FROM ({q}) AS r"));
            }
        }
        for q in [
            "SELECT a FROM t",
            "SELECT TOP 5 a FROM t ORDER BY a",
            "SELECT TOP(5) a FROM t ORDER BY a",
            "SELECT a FROM t ORDER BY a OFFSET 1 ROWS",
            "SELECT a FROM t ORDER BY a FOR XML AUTO",
            "SELECT ROW_NUMBER() OVER (ORDER BY a) AS n FROM t",
            "SELECT a FROM t WHERE b = 'order by' -- order by a",
            "SELECT a AS [order] FROM t",
        ] {
            assert_eq!(
                wrap(SqlEngine::Mssql, q),
                format!("SELECT COUNT(*) FROM ({q}) AS r")
            );
        }
        assert_eq!(
            wrap(SqlEngine::Oracle, "SELECT a FROM t ORDER BY a"),
            "SELECT COUNT(*) FROM (SELECT a FROM t ORDER BY a) \"r\""
        );
    }

    /// SQL Server counts in BIGINT, and the engines that refuse `COUNT` over a large-object column count a CASE.
    #[test]
    fn a_count_is_written_for_every_column_type_the_server_stores() {
        assert_eq!(count_expr(SqlEngine::Mssql, None), "COUNT_BIG(*)");
        assert_eq!(
            count_expr(SqlEngine::Mssql, Some("n")),
            "COUNT_BIG(CASE WHEN [n] IS NULL THEN NULL ELSE 1 END)"
        );
        assert_eq!(
            count_expr(SqlEngine::Oracle, Some("C")),
            "COUNT(CASE WHEN \"C\" IS NULL THEN NULL ELSE 1 END)"
        );
        assert_eq!(count_expr(SqlEngine::Oracle, None), "COUNT(*)");
        assert_eq!(
            count_expr(SqlEngine::Postgres, Some("a b")),
            "COUNT(\"a b\")"
        );
        assert_eq!(count_expr(SqlEngine::Mysql, Some("a")), "COUNT(`a`)");
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig {
            cases: 2048, ..Default::default()
        })]

        #[test]
        fn no_recogniser_panics_on_any_query_text(
            query in proptest::prop_oneof![
                query_text(true),
                proptest::prelude::any::<String>(),
            ],
        ) {
            recognise_everything(&query);
            if let Some(at) = find_from_keyword(&query) {
                proptest::prop_assert!(
                    query.is_char_boundary(at) && query.is_char_boundary(at + 4),
                    "{query:?}: {at}"
                );
            }
        }

        #[test]
        fn ascii_query_text_is_recognised_as_before(
            query in proptest::prop_oneof![query_text(false), "[ -~\\t\\n]{0,40}"],
        ) {
            proptest::prop_assert_eq!(
                find_from_keyword(&query),
                find_from_keyword_before(&query),
                "{:?}", query
            );
            for prefix in ["select", "from"] {
                proptest::prop_assert_eq!(
                    strip_prefix_ascii_ci(&query, prefix),
                    strip_prefix_ascii_ci_before(&query, prefix),
                    "{:?} / {}", query, prefix
                );
            }
        }
    }

    #[test]
    fn the_from_keyword_is_found_at_the_same_offset_around_multi_byte_text() {
        for (text, at) in [
            ("a from t", Some(2)),
            ("from t", Some(0)),
            ("a FROM", Some(2)),
            ("a\tFrOm\nt", Some(2)),
            ("afrom t", None),
            ("a fromt", None),
            ("fro", None),
            ("", None),
            ("caf\u{e9} from t", Some(6)),
            ("'\u{43a}\u{43e}\u{444}\u{435}' AS x FROM t", Some(16)),
            ("\u{1f600} from\tt", Some(5)),
            ("\u{e9}", None),
            ("\u{e9}from t", None),
            ("a from\u{e9}", None),
            ("a\u{a0}from t", None),
            ("a from\u{a0}t", None),
            ("\u{2014}\u{2014}\u{2014}", None),
        ] {
            assert_eq!(find_from_keyword(text), at, "{text:?}");
        }
    }

    #[test]
    fn a_keyword_prefix_is_stripped_only_from_text_that_starts_with_it() {
        for (text, prefix, rest) in [
            ("select x", "select", Some(" x")),
            ("SeLeCt", "select", Some("")),
            ("FROM\u{e9}", "from", Some("\u{e9}")),
            ("selec", "select", None),
            ("", "select", None),
            ("selec\u{e9}", "select", None),
            ("\u{e9}select", "select", None),
            ("WITH \u{e9} AS", "select", None),
            ("/* \u{446}\u{435}\u{43d}\u{430} */", "select", None),
            (", '\u{e9}t\u{e9}'", "from", None),
            ("fro\u{2014}", "from", None),
        ] {
            assert_eq!(
                strip_prefix_ascii_ci(text, prefix),
                rest,
                "{text:?} / {prefix}"
            );
        }
    }

    #[test]
    fn a_query_holding_multi_byte_text_is_never_read_as_the_bare_table() {
        for query in [
            "SELECT g AS id, 'caf\u{e9}' AS label FROM generate_series(1, 100) AS g",
            "WITH \u{e9} AS (SELECT 1 AS id) SELECT id FROM \u{e9}",
            "/* \u{446}\u{435}\u{43d}\u{430} */ SELECT 1 AS id",
            "/* ab\u{e9} */ SELECT * FROM orders",
            "SELECT *, '\u{e9}t\u{e9}' AS label FROM orders",
            "SELECT id, '\u{e9}t\u{e9}' AS label FROM orders",
            "SELECT id, /* \u{446}\u{435}\u{43d}\u{430} */ name FROM orders",
            "SELECT id, caf\u{e9} FROM orders",
            "SELECT * FROM caf\u{e9}",
            "SELECT id FROM caf\u{e9}",
            "SELECT * FROM orders -- \u{2014}",
        ] {
            assert_eq!(strip_select_star_from(query), None, "{query}");
            assert_eq!(strip_simple_projection_from(query), None, "{query}");
            assert_eq!(
                aggregate_sql(SqlEngine::Postgres, KeyEnd::Min, "id", &asked(query)),
                format!("SELECT min(\"id\") AS rivet_agg FROM ({query}) AS _rivet"),
            );
            assert_eq!(
                null_key_probe_sql(SqlEngine::Mysql, "id", &asked(query)),
                format!("SELECT 1 FROM ({query}) AS _rivet_nullprobe WHERE `id` IS NULL LIMIT 1"),
            );
        }
    }

    #[test]
    fn multi_byte_text_after_the_table_form_leaves_the_ascii_decision_alone() {
        assert_eq!(
            strip_select_star_from("SELECT * FROM orders\u{3000}"),
            strip_select_star_from("SELECT * FROM orders ")
        );
        assert_eq!(
            strip_simple_projection_from("SELECT id FROM orders WHERE note = '\u{e9}'"),
            strip_simple_projection_from("SELECT id FROM orders WHERE note = 'e'")
        );
        assert_eq!(
            outer_from_relation("SELECT '\u{e9}' x FROM caf\u{e9}.\"t \u{2014}\" o"),
            Some("caf\u{e9}.t \u{2014}".to_string())
        );
        assert_eq!(
            row_set("SELECT '\u{e9}' FROM \u{446} WHERE a = '\u{2014}  B'"),
            "from ? where a = '\u{2014}  B'"
        );
    }
}
