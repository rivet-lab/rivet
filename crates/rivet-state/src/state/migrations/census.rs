//! The column census of both migration ladders: at every version each table holds the same columns on SQLite and Postgres, at a width that agrees, and no Postgres column is narrower than 64 bits.

use std::collections::{BTreeMap, BTreeSet};

use crate::state::StateRef;
use crate::state::migrations::tests;
use crate::state::migrations::{
    MIGRATIONS, PG_MIGRATIONS, PG_VERSION_DDL, SQLITE_VERSION_DDL, TABLE_ROLES, TableRole,
    created_table_names,
};

/// Declares the ladders, one per `StateRef` variant, with `ALL` and each one's variant name read from the declaration.
macro_rules! ladders {
    ($($variant:ident),+ $(,)?) => {
        /// A migration ladder, named as the `StateRef` variant it migrates.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        enum Ladder {
            $($variant),+
        }

        impl Ladder {
            /// Every ladder, in `StateRef` declaration order.
            const ALL: [Ladder; StateRef::VARIANT_NAMES.len()] = [$(Ladder::$variant),+];

            /// The `StateRef` variant this ladder migrates.
            const fn name(self) -> &'static str {
                match self {
                    $(Ladder::$variant => stringify!($variant)),+
                }
            }
        }
    };
}

ladders!(Sqlite, Postgres);

const _: () = {
    let mut i = 0;
    while i < Ladder::ALL.len() {
        assert!(
            same(Ladder::ALL[i].name(), StateRef::VARIANT_NAMES[i]),
            "a ladder is named as its StateRef variant, in declaration order"
        );
        i += 1;
    }
};

/// Whether two strings are byte-equal, usable in a const assertion.
const fn same(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    let mut i = 0;
    while i < a.len() {
        if a[i] != b[i] {
            return false;
        }
        i += 1;
    }
    true
}

impl Ladder {
    /// The migration steps of this ladder.
    fn steps(self) -> &'static [(i64, &'static str)] {
        match self {
            Ladder::Sqlite => MIGRATIONS,
            Ladder::Postgres => PG_MIGRATIONS,
        }
    }

    /// The storage and width a column's declared type states on this backend; `None` is a type the census cannot read.
    fn storage(self, declared: &str) -> Option<Storage> {
        match (self, declared) {
            (Ladder::Sqlite | Ladder::Postgres, "TEXT") => Some(Storage::Text),
            (Ladder::Sqlite, "INTEGER" | "BIGINT") => Some(Storage::Int64),
            (Ladder::Sqlite, "REAL") | (Ladder::Postgres, "DOUBLE PRECISION" | "FLOAT8") => {
                Some(Storage::Float64)
            }
            (Ladder::Sqlite | Ladder::Postgres, "SMALLINT" | "INT2") => Some(Storage::Int16),
            (Ladder::Sqlite | Ladder::Postgres, "INT" | "INT4")
            | (Ladder::Postgres, "INTEGER" | "SERIAL") => Some(Storage::Int32),
            (Ladder::Sqlite | Ladder::Postgres, "INT8")
            | (Ladder::Postgres, "BIGINT" | "BIGSERIAL") => Some(Storage::Int64),
            (Ladder::Postgres, "BOOLEAN" | "BOOL") => Some(Storage::Bool),
            (Ladder::Postgres, "TIMESTAMPTZ") => Some(Storage::Timestamp),
            (Ladder::Sqlite | Ladder::Postgres, _) => None,
        }
    }
}

/// What a column's declared type holds, with its width.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Storage {
    Text,
    Int16,
    Int32,
    Int64,
    Bool,
    Float64,
    Timestamp,
}

impl Storage {
    /// The width of an integer storage in bits; `None` for any other storage.
    fn integer_bits(self) -> Option<u32> {
        match self {
            Storage::Int16 => Some(16),
            Storage::Int32 => Some(32),
            Storage::Int64 => Some(64),
            Storage::Text | Storage::Bool | Storage::Float64 | Storage::Timestamp => None,
        }
    }

    /// Whether a SQLite column of storage `self` and a Postgres column of storage `pg` hold the same values.
    fn agrees_with(self, pg: Storage) -> bool {
        match self {
            Storage::Int64 => matches!(pg, Storage::Int64 | Storage::Bool),
            Storage::Text => matches!(pg, Storage::Text | Storage::Timestamp),
            Storage::Int16
            | Storage::Int32
            | Storage::Bool
            | Storage::Float64
            | Storage::Timestamp => self == pg,
        }
    }
}

/// Each table of a state: its columns with their declared types.
type Schema = BTreeMap<String, BTreeMap<String, String>>;

/// The schema after every version of one ladder.
type Catalog = Vec<(i64, Schema)>;

/// A census finding: one column of one table, first seen at `version`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Finding {
    version: i64,
    table: String,
    column: String,
    what: String,
}

impl std::fmt::Display for Finding {
    /// `v<N> table.column: what`.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "v{} {}.{}: {}",
            self.version, self.table, self.column, self.what
        )
    }
}

/// A finding the census accepts until a dated review closes it.
struct Exemption {
    table: &'static str,
    column: &'static str,
    recorded: &'static str,
    review: &'static str,
    reason: &'static str,
}

const EXEMPT: &[Exemption] = &[Exemption {
    table: "run_status",
    column: "stops_on_lost_lease",
    recorded: "2026-12-14",
    review: "2027-03-14",
    reason: "reads widen through pg_int and the value is spliced into the SQL text, never bound; closed by a BIGINT migration deferred to the bug phase, owner review",
}];

/// The words of `s` joined by one space.
fn squeeze(s: &str) -> String {
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// The leading identifier of `s` and the rest after it.
fn ident(s: &str) -> Result<(String, &str), String> {
    let s = s.trim_start();
    let end = s
        .find(|c: char| !(c.is_alphanumeric() || c == '_'))
        .unwrap_or(s.len());
    match end {
        0 => Err(format!("no identifier at `{s}`")),
        _ => Ok((s[..end].to_lowercase(), s[end..].trim_start())),
    }
}

/// `s` with the case-insensitive keyword phrase `kw` and the spaces after it removed, if it starts with it.
fn keyword<'a>(s: &'a str, kw: &str) -> Option<&'a str> {
    let head = s.get(..kw.len())?;
    head.eq_ignore_ascii_case(kw)
        .then(|| s[kw.len()..].trim_start())
}

/// The declared type at the start of a column definition, up to its first constraint word.
fn column_type(rest: &str) -> Result<String, String> {
    const CONSTRAINT: &[&str] = &[
        "NOT",
        "NULL",
        "DEFAULT",
        "PRIMARY",
        "UNIQUE",
        "REFERENCES",
        "CHECK",
        "COLLATE",
        "GENERATED",
        "AUTOINCREMENT",
        "CONSTRAINT",
    ];
    let words: Vec<String> = rest
        .split_whitespace()
        .map(str::to_uppercase)
        .take_while(|w| !CONSTRAINT.contains(&w.as_str()))
        .collect();
    if words.is_empty() {
        Err(format!("no declared type in `{rest}`"))
    } else {
        Ok(words.join(" "))
    }
}

/// The comma-separated items of a parenthesised table body, commas inside nested parentheses or quotes kept.
fn body_items(body: &str) -> Vec<&str> {
    let (mut out, mut depth, mut quoted, mut start) = (Vec::new(), 0usize, false, 0);
    for (i, c) in body.char_indices() {
        match c {
            '\'' => quoted = !quoted,
            '(' if !quoted => depth += 1,
            ')' if !quoted => depth -= usize::from(depth > 0),
            ',' if !quoted && depth == 0 => {
                out.push(body[start..i].trim());
                start = i + 1;
            }
            _ => {}
        }
    }
    out.push(body[start..].trim());
    out.into_iter().filter(|s| !s.is_empty()).collect()
}

/// Apply a `CREATE TABLE` (the text after those words) to `schema`.
fn create_table(schema: &mut Schema, rest: &str) -> Result<(), String> {
    let (guarded, rest) = match keyword(rest, "IF NOT EXISTS") {
        Some(r) => (true, r),
        None => (false, rest),
    };
    let (name, rest) = ident(rest)?;
    let body = rest
        .strip_prefix('(')
        .and_then(|b| b.strip_suffix(')'))
        .ok_or_else(|| format!("`{name}` has no parenthesised body"))?;
    if schema.contains_key(&name) {
        return if guarded {
            Ok(())
        } else {
            Err(format!("creates `{name}` twice"))
        };
    }
    let mut columns = BTreeMap::new();
    for item in body_items(body) {
        let (first, after) = ident(item)?;
        if ["primary", "unique", "constraint", "foreign", "check"].contains(&first.as_str()) {
            continue;
        }
        columns.insert(first, column_type(after)?);
    }
    schema.insert(name, columns);
    Ok(())
}

/// Apply an `ALTER TABLE` (the text after those words) to `schema`.
fn alter_table(schema: &mut Schema, rest: &str) -> Result<(), String> {
    let (name, action) = ident(rest)?;
    let columns = schema
        .get_mut(&name)
        .ok_or_else(|| format!("alters `{name}`, which does not exist"))?;
    if let Some(r) = keyword(action, "ADD COLUMN") {
        let (guarded, r) = match keyword(r, "IF NOT EXISTS") {
            Some(r) => (true, r),
            None => (false, r),
        };
        let (col, r) = ident(r)?;
        return match (columns.contains_key(&col), guarded) {
            (true, true) => Ok(()),
            (true, false) => Err(format!("adds `{name}.{col}` twice")),
            (false, _) => {
                columns.insert(col, column_type(r)?);
                Ok(())
            }
        };
    }
    if let Some(r) = keyword(action, "DROP COLUMN") {
        let (guarded, r) = match keyword(r, "IF EXISTS") {
            Some(r) => (true, r),
            None => (false, r),
        };
        let (col, _) = ident(r)?;
        return match (columns.remove(&col).is_some(), guarded) {
            (false, false) => Err(format!("drops `{name}.{col}`, which does not exist")),
            (true, _) | (false, true) => Ok(()),
        };
    }
    if let Some(r) = keyword(action, "RENAME COLUMN") {
        let (from, r) = ident(r)?;
        let r = keyword(r, "TO").ok_or_else(|| format!("unread rename of `{name}.{from}`"))?;
        let (to, _) = ident(r)?;
        let declared = columns
            .remove(&from)
            .ok_or_else(|| format!("renames `{name}.{from}`, which does not exist"))?;
        columns.insert(to, declared);
        return Ok(());
    }
    if let Some(r) = keyword(action, "RENAME TO") {
        let (to, _) = ident(r)?;
        let moved = schema.remove(&name).unwrap_or_default();
        schema.insert(to, moved);
        return Ok(());
    }
    if let Some(r) = keyword(action, "ALTER COLUMN") {
        let (col, r) = ident(r)?;
        let retyped = keyword(r, "TYPE").or_else(|| keyword(r, "SET DATA TYPE"));
        return match (retyped, columns.get_mut(&col)) {
            (Some(t), Some(declared)) => {
                *declared = column_type(t.split(" USING ").next().unwrap_or(t))?;
                Ok(())
            }
            (None, Some(_)) => Ok(()),
            (_, None) => Err(format!("alters `{name}.{col}`, which does not exist")),
        };
    }
    if ["ADD PRIMARY KEY", "ADD CONSTRAINT", "DROP CONSTRAINT"]
        .iter()
        .any(|kw| keyword(action, kw).is_some())
    {
        Ok(())
    } else {
        Err(format!("unread ALTER TABLE `{name}` action `{action}`"))
    }
}

/// Apply one migration step's SQL to `schema`; a statement that may change a column and that the census cannot read is an error.
fn apply(schema: &mut Schema, sql: &str) -> Result<(), String> {
    const NO_COLUMN_CHANGE: &[&str] = &[
        "CREATE INDEX",
        "CREATE UNIQUE INDEX",
        "DROP INDEX",
        "INSERT",
        "UPDATE",
        "DELETE",
        "DO ",
        "END ",
        "SELECT",
    ];
    for stmt in sql.split(';').map(squeeze).filter(|s| !s.is_empty()) {
        if let Some(r) = keyword(&stmt, "CREATE TABLE") {
            create_table(schema, r)?;
        } else if let Some(r) = keyword(&stmt, "ALTER TABLE") {
            alter_table(schema, r)?;
        } else if let Some(r) = keyword(&stmt, "DROP TABLE") {
            let (name, _) = ident(keyword(r, "IF EXISTS").unwrap_or(r))?;
            schema.remove(&name);
        } else if !NO_COLUMN_CHANGE
            .iter()
            .any(|kw| keyword(&stmt, kw).is_some())
        {
            return Err(format!("unread statement `{stmt}`"));
        }
    }
    Ok(())
}

/// The schema a fresh state holds after each version of `steps`.
fn replay(steps: &[(i64, &str)]) -> Result<Vec<(i64, Schema)>, String> {
    let mut schema = Schema::new();
    steps
        .iter()
        .map(|&(v, sql)| {
            apply(&mut schema, sql).map_err(|e| format!("v{v}: {e}"))?;
            Ok((v, schema.clone()))
        })
        .collect()
}

/// The findings of one version: tables and columns on one ladder only, storages that disagree, and narrow Postgres integers.
fn version_findings(version: i64, sqlite: &Schema, pg: &Schema) -> Vec<Finding> {
    let finding = |table: &str, column: &str, what: String| Finding {
        version,
        table: table.to_string(),
        column: column.to_string(),
        what,
    };
    let tables: BTreeSet<&String> = sqlite.keys().chain(pg.keys()).collect();
    let mut out = Vec::new();
    for table in tables {
        let (Some(s), Some(p)) = (sqlite.get(table), pg.get(table)) else {
            out.push(finding(
                table,
                "*",
                "the table is on one ladder only".to_string(),
            ));
            continue;
        };
        let columns: BTreeSet<&String> = s.keys().chain(p.keys()).collect();
        for column in columns {
            let what = match (s.get(column), p.get(column)) {
                (Some(st), Some(pt)) => {
                    match (Ladder::Sqlite.storage(st), Ladder::Postgres.storage(pt)) {
                        (Some(ss), Some(ps)) if ps.integer_bits().is_some_and(|b| b < 64) => {
                            Some(format!(
                                "sqlite {st} is {ss:?}, postgres {pt} is {ps:?}: a {}-bit integer in the Postgres ladder",
                                ps.integer_bits().unwrap_or_default()
                            ))
                        }
                        (Some(ss), Some(ps)) if !ss.agrees_with(ps) => Some(format!(
                            "sqlite {st} is {ss:?}, postgres {pt} is {ps:?}: the ladders disagree"
                        )),
                        (Some(_), Some(_)) => None,
                        (None, _) | (_, None) => Some(format!(
                            "sqlite {st}, postgres {pt}: a type the census cannot read"
                        )),
                    }
                }
                (Some(_), None) => Some("the column is on the SQLite ladder only".to_string()),
                (None, Some(_)) => Some("the column is on the Postgres ladder only".to_string()),
                (None, None) => None,
            };
            out.extend(what.map(|w| finding(table, column, w)));
        }
    }
    out
}

/// The census of two ladders: each finding once, at the first version it appears.
fn census(sqlite: &[(i64, &str)], pg: &[(i64, &str)]) -> Result<Vec<Finding>, String> {
    census_of(&replay(sqlite)?, &replay(pg)?)
}

/// The census of two catalogs, each the schema after every version: each finding once, at the first version it appears.
fn census_of(sqlite: &[(i64, Schema)], pg: &[(i64, Schema)]) -> Result<Vec<Finding>, String> {
    let pg: BTreeMap<i64, &Schema> = pg.iter().map(|(v, s)| (*v, s)).collect();
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    for (v, s) in sqlite {
        let p = pg
            .get(v)
            .ok_or_else(|| format!("v{v} is on the SQLite ladder only"))?;
        for f in version_findings(*v, s, p) {
            if seen.insert((f.table.clone(), f.column.clone(), f.what.clone())) {
                out.push(f);
            }
        }
    }
    Ok(out)
}

/// The schema after every version of the shipped ladders: SQLite read from the catalog of a migrated database, Postgres from its ladder text.
fn shipped_catalogs() -> (Catalog, Catalog) {
    let pg =
        replay(PG_MIGRATIONS).unwrap_or_else(|e| panic!("the census cannot read a ladder: {e}"));
    (sqlite_catalog(MIGRATIONS), pg)
}

/// The census of the ladders this build ships.
fn shipped_census() -> Vec<Finding> {
    let (sqlite, pg) = shipped_catalogs();
    census_of(&sqlite, &pg).unwrap_or_else(|e| panic!("the census cannot read a ladder: {e}"))
}

/// One column of one table at one version of one ladder, with its declared type and the width that type states.
struct Entry {
    ladder: Ladder,
    version: i64,
    table: String,
    column: String,
    declared: String,
    storage: Option<Storage>,
}

impl std::fmt::Display for Entry {
    /// `<ladder> v<N> table.column DECLARED Width`.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let width = self
            .storage
            .map_or_else(|| "unread".to_string(), |s| format!("{s:?}"));
        write!(
            f,
            "{} v{} {}.{} {} {width}",
            self.ladder.name().to_lowercase(),
            self.version,
            self.table,
            self.column,
            self.declared
        )
    }
}

/// Every (version, table, column, declared type, width) of one ladder's catalog.
fn entries(ladder: Ladder, catalog: Catalog) -> Vec<Entry> {
    catalog
        .into_iter()
        .flat_map(move |(version, schema)| {
            schema.into_iter().flat_map(move |(table, columns)| {
                columns.into_iter().map(move |(column, declared)| Entry {
                    ladder,
                    version,
                    storage: ladder.storage(&declared),
                    table: table.clone(),
                    column,
                    declared,
                })
            })
        })
        .collect()
}

/// Every (ladder, version, table, column, declared type, width) of the shipped catalogs, SQLite first.
fn listing() -> (Vec<Entry>, Vec<Entry>) {
    let (sqlite, pg) = shipped_catalogs();
    (
        entries(Ladder::Sqlite, sqlite),
        entries(Ladder::Postgres, pg),
    )
}

/// The schema a fresh SQLite database holds after each version of `steps`, read from its catalog.
fn sqlite_catalog(steps: &[(i64, &str)]) -> Catalog {
    let conn = rusqlite::Connection::open_in_memory().unwrap_or_else(|e| panic!("{e}"));
    steps
        .iter()
        .map(|&(v, sql)| {
            conn.execute_batch(sql)
                .unwrap_or_else(|e| panic!("apply v{v}: {e}"));
            (v, sqlite_schema(&conn))
        })
        .collect()
}

/// The tables of `conn` with each column's declared type, as the SQLite catalog states them.
fn sqlite_schema(conn: &rusqlite::Connection) -> Schema {
    let mut tables = conn
        .prepare(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name <> 'sqlite_sequence'",
        )
        .unwrap_or_else(|e| panic!("{e}"));
    let names: Vec<String> = tables
        .query_map([], |r| r.get(0))
        .and_then(|rows| rows.collect())
        .unwrap_or_else(|e| panic!("{e}"));
    let mut catalog = Schema::new();
    for name in names {
        let mut info = conn
            .prepare(&format!("PRAGMA table_info({name})"))
            .unwrap_or_else(|e| panic!("{e}"));
        let columns: BTreeMap<String, String> = info
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(1)?,
                    squeeze(&r.get::<_, String>(2)?).to_uppercase(),
                ))
            })
            .and_then(|rows| rows.collect())
            .unwrap_or_else(|e| panic!("{e}"));
        catalog.insert(name.to_lowercase(), columns);
    }
    catalog
}

/// `steps` with `from` replaced by `to` in the SQL of every version `pick` accepts.
fn mutate(
    steps: &[(i64, &str)],
    pick: fn(i64) -> bool,
    from: &str,
    to: &str,
) -> Vec<(i64, String)> {
    steps
        .iter()
        .map(|&(v, sql)| {
            assert!(
                !pick(v) || sql.contains(from),
                "v{v} has no `{from}` to mutate"
            );
            (
                v,
                if pick(v) {
                    sql.replace(from, to)
                } else {
                    sql.to_string()
                },
            )
        })
        .collect()
}

/// `steps` as the borrowed shape the census reads.
fn borrowed(steps: &[(i64, String)]) -> Vec<(i64, &str)> {
    steps.iter().map(|(v, s)| (*v, s.as_str())).collect()
}

/// The findings no exemption covers, as census lines.
fn open_lines(findings: &[Finding]) -> Vec<String> {
    findings
        .iter()
        .filter(|f| !exempt(f))
        .map(Finding::to_string)
        .collect()
}

/// Whether an exemption covers `f`.
fn exempt(f: &Finding) -> bool {
    EXEMPT
        .iter()
        .any(|e| e.table == f.table && e.column == f.column)
}

#[test]
fn every_version_of_both_ladders_holds_the_same_columns_at_an_agreeing_width() {
    let findings = shipped_census();
    let open: Vec<String> = findings
        .iter()
        .filter(|f| !exempt(f))
        .map(Finding::to_string)
        .collect();
    assert!(
        open.is_empty(),
        "the migration ladders disagree on columns or widths:\n  {}",
        open.join("\n  ")
    );
    for e in EXEMPT {
        assert!(
            findings
                .iter()
                .any(|f| f.table == e.table && f.column == e.column),
            "the exemption for {}.{} (recorded {}) matches no finding any more: delete it",
            e.table,
            e.column,
            e.recorded
        );
    }
}

#[test]
fn every_exemption_is_dated_and_says_why() {
    let day = |s: &str| {
        s.len() == 10
            && s.char_indices()
                .all(|(i, c)| matches!(i, 4 | 7) == (c == '-') && (c == '-' || c.is_ascii_digit()))
    };
    for e in EXEMPT {
        assert!(
            day(e.recorded) && day(e.review) && e.recorded < e.review,
            "{}.{}: recorded {} and review {} must be days, the review after the record",
            e.table,
            e.column,
            e.recorded,
            e.review
        );
        assert!(
            e.reason.split_whitespace().count() >= 8,
            "{}.{}: the reason must say why",
            e.table,
            e.column
        );
    }
}

#[test]
fn a_postgres_bigint_reverted_to_integer_is_a_finding_on_that_column() {
    let mutant = mutate(
        PG_MIGRATIONS,
        |v| v == 19,
        "range_index BIGINT",
        "range_index INTEGER",
    );
    let findings = census(MIGRATIONS, &borrowed(&mutant)).unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(
        open_lines(&findings),
        [
            "v19 keyset_range.range_index: sqlite INTEGER is Int64, postgres INTEGER is Int32: a 32-bit integer in the Postgres ladder"
        ],
        "the v19 class of drift must be named on its column"
    );
}

#[test]
fn the_census_model_agrees_with_the_sqlite_catalog_at_every_version() {
    let model = replay(MIGRATIONS).unwrap_or_else(|e| panic!("{e}"));
    for ((v, catalog), (_, expected)) in sqlite_catalog(MIGRATIONS).iter().zip(&model) {
        assert_eq!(
            catalog, expected,
            "v{v}: the census model differs from the SQLite catalog"
        );
    }
}

#[test]
fn the_sqlite_catalog_is_read_from_sqlite_not_from_the_census_parser() {
    let steps = [(1, "CREATE TABLE t (a TEXT); ALTER TABLE t ADD b INTEGER")];
    assert!(
        replay(&steps).is_err(),
        "the census parser reads only ADD COLUMN, so this step tells the two readers apart"
    );
    let catalog = sqlite_catalog(&steps);
    let columns: Vec<(&str, &str)> = catalog
        .iter()
        .flat_map(|(_, schema)| schema.get("t").into_iter().flatten())
        .map(|(c, d)| (c.as_str(), d.as_str()))
        .collect();
    assert_eq!(
        columns,
        [("a", "TEXT"), ("b", "INTEGER")],
        "the SQLite side must be what a migrated SQLite database declares"
    );
}

#[test]
fn the_census_lists_every_column_of_both_ladders_at_every_version_with_its_width() {
    let (sqlite, pg) = listing();
    let columns = |listed: &[Entry]| -> BTreeSet<(i64, String, String)> {
        listed
            .iter()
            .map(|e| (e.version, e.table.clone(), e.column.clone()))
            .collect()
    };
    assert_eq!(
        columns(&sqlite),
        columns(&pg),
        "the SQLite catalog and the Postgres ladder list different columns"
    );
    let entries: Vec<Entry> = sqlite.into_iter().chain(pg).collect();
    let unread: Vec<String> = entries
        .iter()
        .filter(|e| e.storage.is_none())
        .map(Entry::to_string)
        .collect();
    assert!(
        unread.is_empty(),
        "declared types without a width:\n  {}",
        unread.join("\n  ")
    );
    for e in &entries {
        println!("{e}");
    }
}

#[test]
fn the_shipped_census_reports_postgres_integer_against_sqlite_integer_as_a_width_finding() {
    let named: Vec<String> = shipped_census().iter().map(Finding::to_string).collect();
    assert_eq!(
        named,
        [
            "v40 run_status.stops_on_lost_lease: sqlite INTEGER is Int64, postgres INTEGER is Int32: a 32-bit integer in the Postgres ladder"
        ],
        "INTEGER is 64-bit on SQLite and 32-bit on Postgres; the census must not normalise it"
    );
}

#[test]
fn a_column_narrowed_on_the_sqlite_ladder_only_is_a_finding_in_the_sqlite_catalog() {
    let mutant = mutate(
        MIGRATIONS,
        |v| v == 19 || v == 34,
        "range_index INTEGER NOT NULL",
        "range_index SMALLINT NOT NULL",
    );
    let sqlite = sqlite_catalog(&borrowed(&mutant));
    let pg = replay(PG_MIGRATIONS).unwrap_or_else(|e| panic!("{e}"));
    let findings = census_of(&sqlite, &pg).unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(
        open_lines(&findings),
        [
            "v19 keyset_range.range_index: sqlite SMALLINT is Int16, postgres BIGINT is Int64: the ladders disagree"
        ],
        "a narrowing on one backend must be named on its column"
    );
}

#[test]
fn a_column_widened_on_the_postgres_ladder_only_changes_the_census() {
    let mutant = mutate(
        PG_MIGRATIONS,
        |v| v == 40,
        "stops_on_lost_lease INTEGER",
        "stops_on_lost_lease BIGINT",
    );
    let widened = census(MIGRATIONS, &borrowed(&mutant)).unwrap_or_else(|e| panic!("{e}"));
    assert!(
        widened.is_empty(),
        "widening the exempt column on Postgres closes its finding, so the exemption goes stale: {widened:?}"
    );
}

#[test]
fn the_census_model_agrees_with_the_postgres_catalog_at_every_version() {
    let url = match tests::live_pg_state_url() {
        Ok(url) => url,
        Err(why) => return crate::skip_log::skip_live(why),
    };
    let mut client =
        crate::state::connect_pg(&url).unwrap_or_else(|e| panic!("connect pg state: {e}"));
    client
        .batch_execute(
            "DROP SCHEMA IF EXISTS rivet_census_test CASCADE; \
             CREATE SCHEMA rivet_census_test; SET search_path TO rivet_census_test;",
        )
        .unwrap_or_else(|e| panic!("{e}"));
    let model = replay(PG_MIGRATIONS).unwrap_or_else(|e| panic!("{e}"));
    for ((v, sql), (_, expected)) in PG_MIGRATIONS.iter().zip(&model) {
        client
            .batch_execute(sql)
            .unwrap_or_else(|e| panic!("apply v{v}: {e}"));
        let rows = client
            .query(
                "SELECT table_name::text, column_name::text, udt_name::text FROM information_schema.columns \
                 WHERE table_schema = 'rivet_census_test'",
                &[],
            )
            .unwrap_or_else(|e| panic!("{e}"));
        let mut catalog: BTreeMap<String, BTreeMap<String, Option<Storage>>> = BTreeMap::new();
        for row in rows {
            let udt: String = row.get(2);
            catalog
                .entry(row.get(0))
                .or_default()
                .insert(row.get(1), Ladder::Postgres.storage(&udt.to_uppercase()));
        }
        let expected: BTreeMap<String, BTreeMap<String, Option<Storage>>> = expected
            .iter()
            .map(|(t, cols)| {
                let cols = cols
                    .iter()
                    .map(|(c, d)| (c.clone(), Ladder::Postgres.storage(d)))
                    .collect();
                (t.clone(), cols)
            })
            .collect();
        assert_eq!(
            catalog, expected,
            "v{v}: the census model differs from the Postgres catalog"
        );
    }
    client
        .batch_execute("DROP SCHEMA IF EXISTS rivet_census_test CASCADE;")
        .unwrap_or_else(|e| panic!("{e}"));
}

/// The tables a fresh state holds on either backend: what each ladder leaves, and the version tables.
fn fresh_state_tables() -> BTreeSet<String> {
    let mut tables = created_table_names(SQLITE_VERSION_DDL);
    tables.extend(created_table_names(PG_VERSION_DDL));
    for ladder in Ladder::ALL {
        let versions = replay(ladder.steps()).unwrap_or_else(|e| panic!("{}: {e}", ladder.name()));
        tables.extend(
            versions
                .last()
                .into_iter()
                .flat_map(|(_, s)| s.keys().cloned()),
        );
    }
    tables
}

/// The tables `roles` names that are not in `tables`, and the tables of `tables` it names no role for or more than one.
fn role_drift(tables: &BTreeSet<String>, roles: &[&str]) -> Vec<String> {
    let mut out: Vec<String> = roles
        .iter()
        .filter(|t| !tables.contains(**t))
        .map(|t| format!("`{t}` has a role but no ladder creates it"))
        .collect();
    for t in tables {
        match roles.iter().filter(|r| **r == t.as_str()).count() {
            1 => {}
            0 => out.push(format!("`{t}` has no role in TABLE_ROLES")),
            n => out.push(format!("`{t}` has {n} roles in TABLE_ROLES")),
        }
    }
    out
}

#[test]
fn every_table_a_fresh_state_holds_has_exactly_one_role() {
    let roles: Vec<&str> = TABLE_ROLES.iter().map(|(t, _)| *t).collect();
    assert_eq!(
        role_drift(&fresh_state_tables(), &roles),
        Vec::<String>::new()
    );
}

#[test]
fn a_table_without_a_role_and_a_role_without_a_table_are_drift() {
    let tables: BTreeSet<String> = ["a", "b"].map(String::from).into();
    assert_eq!(role_drift(&tables, &["a", "b"]), Vec::<String>::new());
    assert_eq!(
        role_drift(&tables, &["a", "a", "c"]),
        [
            "`c` has a role but no ladder creates it",
            "`a` has 2 roles in TABLE_ROLES",
            "`b` has no role in TABLE_ROLES",
        ]
    );
}

/// The role each table must carry, stated by how its rows are written: the run record, observations a failed run may add, the delivered files, the observed schema, the position a CDC stream confirmed, the chunk plan, and the next run's start.
const ROLE_BY_HOW_ROWS_ARE_WRITTEN: &[(TableRole, &[&str])] = &[
    (
        TableRole::Journal,
        &["export_metrics", "run_status", "load_run"],
    ),
    (
        TableRole::Telemetry,
        &[
            "run_journal",
            "run_aggregate",
            "export_harm",
            "export_shape",
            "strategy_snapshot",
            "state_lease",
            "schema_version",
            "rivet_schema_version",
        ],
    ),
    (TableRole::FileLog, &["file_log"]),
    (TableRole::ObservedSchema, &["export_schema"]),
    (TableRole::CdcCheckpoint, &["cdc_slot_position"]),
    (
        TableRole::ChunkCheckpoint,
        &["chunk_run", "chunk_task", "keyset_range", "run_shape"],
    ),
    (
        TableRole::ResumePoint,
        &[
            "export_state",
            "export_progression",
            "loaded_source_run",
            "cdc_snapshot",
            "export_load_spec",
            "export_load_spec_run",
            "load_spec_version",
        ],
    ),
];

#[test]
fn every_table_carries_the_role_its_rows_are_written_for() {
    let mut declared: Vec<(&str, TableRole)> = TABLE_ROLES.to_vec();
    declared.sort_by_key(|(t, _)| *t);
    let mut expected: Vec<(&str, TableRole)> = ROLE_BY_HOW_ROWS_ARE_WRITTEN
        .iter()
        .flat_map(|(role, tables)| tables.iter().map(move |t| (*t, *role)))
        .collect();
    expected.sort_by_key(|(t, _)| *t);
    assert_eq!(declared, expected);
}
