//! Everything a stream asks the catalog about its captured tables once it is open, in one statement for all of them.

use crate::config::dial::postgres::Pg as _;
use crate::error::Result;
use crate::source::catalog::{CapturedFacts, CapturedTable, ColumnMark};
use crate::source::postgres::arrow_convert::pg_type_mapping;
use crate::source::postgres::{catalog_numeric_to_decimal_params, prepare_fresh};
use crate::sql::TableName;
use crate::types::{ColumnOverrides, TypeMapping};
use postgres::Client;
use postgres::types::Type;
use std::collections::HashMap;

/// Every column of the tables named in `$2`, each table behind its number in `$1`: its mark, its place in the primary key, and its DECIMAL parameters as `information_schema.columns` shows them to this account. It reads the catalog alone, so it takes no lock on a captured table.
const FACTS_SQL: &str = "SELECT t.at, a.attname::pg_catalog.text, a.attnum::pg_catalog.int8, a.xmin::pg_catalog.text, \
            COALESCE(pg_catalog.pg_relation_filenode(c.oid)::pg_catalog.text, ''), \
            pg_catalog.array_position(k.indkey::pg_catalog.int2[], a.attnum), a.atttypid, \
            CASE WHEN d.shown THEN information_schema._pg_numeric_precision(d.typid, d.typmod)::pg_catalog.int4 END, \
            CASE WHEN d.shown THEN information_schema._pg_numeric_scale(d.typid, d.typmod)::pg_catalog.int4 END \
       FROM unnest($1::pg_catalog.int4[], $2::pg_catalog.text[]) AS t(at, name) \
       CROSS JOIN LATERAL (SELECT oid, relkind, relowner FROM pg_catalog.pg_class \
                            WHERE oid = pg_catalog.to_regclass(t.name) OFFSET 0) c \
       JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped \
       JOIN pg_catalog.pg_type y ON y.oid = a.atttypid \
       CROSS JOIN LATERAL (SELECT information_schema._pg_truetypid(a.*, y.*) AS typid, \
                                  information_schema._pg_truetypmod(a.*, y.*) AS typmod, \
                                  information_schema._pg_truetypid(a.*, y.*) = 1700 AND c.relkind IN ('r', 'v', 'f', 'p') \
                                  AND (pg_catalog.pg_has_role(c.relowner, 'USAGE') \
                                       OR pg_catalog.has_column_privilege(c.oid, a.attnum, \
                                          'SELECT, INSERT, UPDATE, REFERENCES')) AS shown) d \
       LEFT JOIN pg_catalog.pg_index k ON k.indrelid = c.oid AND k.indisprimary \
      ORDER BY t.at, a.attnum";

/// The DECIMAL parameters of the numeric columns of a table that declare them.
pub(super) type Hints = HashMap<String, (u8, i8)>;

/// One column as the catalog holds it.
struct Column {
    mark: ColumnMark,
    /// The place of the column in the primary key.
    in_key: Option<i32>,
    type_oid: u32,
    /// The declared precision and scale of a NUMERIC column the account may see.
    decimal: Option<(i32, i32)>,
}

/// The facts of each of `tables`, `None` for one the catalog lists no column of; the mappings are left out where [`described`] has to give them.
pub(super) fn read(
    client: &mut Client,
    tables: &[CapturedTable],
) -> Result<Vec<Option<(CapturedFacts, Hints)>>> {
    if tables.is_empty() {
        return Ok(Vec::new());
    }
    let numbers: Vec<i32> = (0..).take(tables.len()).collect();
    let names: Vec<&str> = tables.iter().map(|t| t.relation.as_str()).collect();
    let params: [(&(dyn postgres::types::ToSql + Sync), Type); 2] =
        [(&numbers, Type::INT4_ARRAY), (&names, Type::TEXT_ARRAY)];
    let mut columns: HashMap<i32, Vec<Column>> = HashMap::new();
    for row in client.query_typed(FACTS_SQL, &params).pg()? {
        let (precision, scale) = (row.try_get(7).pg()?, row.try_get(8).pg()?);
        let column = Column {
            mark: ColumnMark {
                column: row.try_get(1).pg()?,
                number: Some(row.try_get(2).pg()?),
                definition: row.try_get(3).pg()?,
                rows: row.try_get(4).pg()?,
            },
            in_key: row.try_get(5).pg()?,
            type_oid: row.try_get(6).pg()?,
            decimal: Option::zip(precision, scale),
        };
        let at: i32 = row.try_get(0).pg()?;
        columns.entry(at).or_default().push(column);
    }
    let told = numbers.iter().zip(tables);
    told.map(|(at, table)| {
        let of_table = columns.remove(at);
        of_table.map(|c| facts_of(table, c)).transpose()
    })
    .collect()
}

/// The facts of `table` out of its `columns`, beside its DECIMAL parameters.
fn facts_of(table: &CapturedTable, columns: Vec<Column>) -> Result<(CapturedFacts, Hints)> {
    let hints = hints_of(&columns);
    let known = known_types(table, &columns);
    let mappings = known.map(|known| mapped(&known, &hints)).transpose()?;
    let mut key: Vec<(i32, String)> = columns
        .iter()
        .filter_map(|c| Some((c.in_key?, c.mark.column.clone())))
        .collect();
    key.sort_unstable();
    let key: Vec<String> = key.into_iter().map(|(_, column)| column).collect();
    let facts = CapturedFacts {
        mappings,
        marks: columns.into_iter().map(|c| c.mark).collect(),
        key: (!key.is_empty()).then_some(key),
    };
    Ok((facts, hints))
}

/// The mappings of the read of `table` as the server describes it, for a table with a column of a type the driver does not know by its number.
pub(super) fn described(
    client: &mut Client,
    table: &CapturedTable,
    hints: &Hints,
) -> Result<Vec<TypeMapping>> {
    let described = prepare_fresh(client, &select_of(table)).pg()?;
    let columns = described.columns().iter();
    let typed: Vec<(&str, Type)> = columns.map(|c| (c.name(), c.type_().clone())).collect();
    mapped(&typed, hints)
}

/// The read the stream's schema is resolved from: the readable columns, else the whole table.
fn select_of(table: &CapturedTable) -> String {
    match &table.readable {
        Some(readable) => readable.select.clone(),
        None => TableName::written(&table.relation).select_all(),
    }
}

/// The columns the read of `table` returns with the types the driver knows by number, which a result column of them has; `None` when one is of another type (an enum, a domain, an extension's) or is gone.
fn known_types<'c>(
    table: &'c CapturedTable,
    columns: &'c [Column],
) -> Option<Vec<(&'c str, Type)>> {
    let typed = |c: &'c Column| Some((c.mark.column.as_str(), Type::from_oid(c.type_oid)?));
    match &table.readable {
        None => columns.iter().map(typed).collect(),
        Some(readable) => {
            let named = |name: &String| columns.iter().find(|c| c.mark.column == *name);
            let named = readable.columns.iter().map(named);
            named.map(|c| c.and_then(typed)).collect()
        }
    }
}

/// The DECIMAL parameters of the numeric columns that declare them.
fn hints_of(columns: &[Column]) -> Hints {
    let hint = |c: &Column| {
        let (precision, scale) = c.decimal?;
        let params = catalog_numeric_to_decimal_params(precision, scale)?;
        Some((c.mark.column.clone(), params))
    };
    columns.iter().filter_map(hint).collect()
}

/// The mapping of each of `columns`, with no override.
fn mapped(columns: &[(&str, Type)], hints: &Hints) -> Result<Vec<TypeMapping>> {
    let none = ColumnOverrides::new();
    let one = |(name, t): &(&str, Type)| pg_type_mapping(name, t, &none, Some(hints));
    columns.iter().map(one).collect()
}
