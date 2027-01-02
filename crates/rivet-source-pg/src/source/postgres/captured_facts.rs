//! Everything a stream asks the catalog about its captured tables once it is open, in one statement for all of them.

use crate::config::dial::postgres::Pg as _;
use crate::error::Result;
use crate::source::catalog::{CapturedFacts, CapturedTable, ColumnMark};
use crate::source::postgres::arrow_convert::pg_type_mapping;
use crate::source::postgres::{catalog_numeric_to_decimal_params, prepare_fresh};
use crate::source::postgres::{key_columns, key_holds, mark_columns, mark_of};
use crate::sql::TableName;
use crate::types::{ColumnOverrides, TypeMapping};
use postgres::Client;
use postgres::types::Type;
use std::collections::HashMap;

/// Every column of the tables named in `$2`, each table behind its number in `$1`: its mark, its place in the primary key, and its DECIMAL parameters as `information_schema.columns` shows them to this account. It reads the catalog alone, so it takes no lock on a captured table.
const FACTS_SQL: &str = concat!(
    "SELECT t.at, ",
    mark_columns!(),
    ", \
            pg_catalog.array_position(",
    key_columns!("k"),
    ", a.attnum), a.atttypid, \
            CASE WHEN d.shown THEN information_schema._pg_numeric_precision(d.typid, d.typmod)::pg_catalog.int4 END, \
            CASE WHEN d.shown THEN information_schema._pg_numeric_scale(d.typid, d.typmod)::pg_catalog.int4 END \
       FROM unnest($1::pg_catalog.int4[], $2::pg_catalog.text[]) AS t(at, name) \
       CROSS JOIN LATERAL (SELECT oid, relkind, relowner FROM pg_catalog.pg_class \
                            WHERE oid = pg_catalog.to_regclass(t.name) OFFSET 0) c \
       JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped \
       JOIN pg_catalog.pg_type y ON y.oid = a.atttypid \
       LEFT JOIN pg_catalog.pg_attrdef f ON f.adrelid = a.attrelid AND f.adnum = a.attnum \
       CROSS JOIN LATERAL (SELECT information_schema._pg_truetypid(a.*, y.*) AS typid, \
                                  information_schema._pg_truetypmod(a.*, y.*) AS typmod, \
                                  information_schema._pg_truetypid(a.*, y.*) = 1700 AND c.relkind IN ('r', 'v', 'f', 'p') \
                                  AND (pg_catalog.pg_has_role(c.relowner, 'USAGE') \
                                       OR pg_catalog.has_column_privilege(c.oid, a.attnum, \
                                          'SELECT, INSERT, UPDATE, REFERENCES')) AS shown) d \
       LEFT JOIN pg_catalog.pg_index k ON k.indrelid = c.oid AND k.indisprimary AND ",
    key_holds!("k"),
    " \
      ORDER BY t.at, a.attnum"
);

/// The DECIMAL parameters of the numeric columns of a table that declare them.
pub(super) type Hints = HashMap<String, (u8, i8)>;

/// A column of a read: its name, its type and the number the catalog gives it.
type Typed<'c> = (&'c str, Type, Option<i64>);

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
        let (precision, scale) = (row.try_get(10).pg()?, row.try_get(11).pg()?);
        let column = Column {
            mark: mark_of(&row, 1)?,
            in_key: row.try_get(8).pg()?,
            type_oid: row.try_get(9).pg()?,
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
    let typed: Vec<Typed<'_>> = described
        .columns()
        .iter()
        .map(|c| (c.name(), c.type_().clone(), c.column_id().map(i64::from)))
        .collect();
    mapped(&typed, hints)
}

/// The read the stream's schema is resolved from: the readable columns, else the whole table.
fn select_of(table: &CapturedTable) -> crate::sql::Statement {
    match &table.readable {
        Some(readable) => readable.select.clone(),
        None => TableName::written(&table.relation).select_all(),
    }
}

/// The columns the read of `table` returns with the types the driver knows by number, which a result column of them has; `None` when one is of another type (an enum, a domain, an extension's) or is gone.
fn known_types<'c>(table: &'c CapturedTable, columns: &'c [Column]) -> Option<Vec<Typed<'c>>> {
    let typed = |c: &'c Column| {
        let known = Type::from_oid(c.type_oid)?;
        Some((c.mark.column.as_str(), known, c.mark.number))
    };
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
fn mapped(columns: &[Typed<'_>], hints: &Hints) -> Result<Vec<TypeMapping>> {
    let none = ColumnOverrides::new();
    let one = |(name, t, number): &Typed<'_>| {
        Ok(pg_type_mapping(name, t, &none, Some(hints))?.numbered(*number))
    };
    columns.iter().map(one).collect()
}

#[cfg(test)]
mod tests {
    use crate::connect::postgres::wire_recorder::{Answer, Script, answering_server, sent};
    use crate::source::catalog::{CapturedFacts, CapturedTable, Catalog as _, ColumnMark};
    use crate::source::cdc::ReadableColumns;
    use crate::source::postgres::PostgresSource;
    use crate::types::TypeMapping;
    use postgres::types::Type;

    /// A type number no driver knows, as an enum of the server has.
    const ENUM_OID: u32 = 99_999;

    /// The row of a column: its table's number, its name, its place in the key, its type and its DECIMAL parameters.
    type Listed = (i32, &'static str, Option<i32>, u32, Option<(i32, i32)>);

    /// A cell as the catalog question answers it.
    fn listed(&(at, name, in_key, type_oid, decimal): &Listed) -> Vec<Option<Vec<u8>>> {
        let int4 = |n: i32| n.to_be_bytes().to_vec();
        vec![
            Some(int4(at)),
            Some(name.into()),
            Some(7i64.to_be_bytes().to_vec()),
            Some(b"xmin".to_vec()),
            Some(b"node".to_vec()),
            Some(b"20.-1.0".to_vec()),
            None,
            Some(vec![1]),
            in_key.map(int4),
            Some(type_oid.to_be_bytes().to_vec()),
            decimal.map(|(precision, _)| int4(precision)),
            decimal.map(|(_, scale)| int4(scale)),
        ]
    }

    /// What a source answers of `tables` whose columns the server lists as `rows`, and the statements it was sent after the dial; a read of a table is described as one `int4` column.
    fn told(
        tables: &[CapturedTable],
        rows: &[Listed],
    ) -> (Vec<Option<CapturedFacts>>, Vec<String>) {
        let columns = [
            Type::INT4,
            Type::TEXT,
            Type::INT8,
            Type::TEXT,
            Type::TEXT,
            Type::TEXT,
            Type::TEXT,
            Type::BOOL,
            Type::INT4,
            Type::OID,
            Type::INT4,
            Type::INT4,
        ];
        let (url, queries) = answering_server(Answer::Scripted(vec![
            Script {
                statement: "AS t(at, name)",
                params: vec![Type::INT4_ARRAY.oid(), Type::TEXT_ARRAY.oid()],
                columns: columns.map(|t| t.oid()).to_vec(),
                rows: rows.iter().map(listed).collect(),
            },
            Script {
                statement: "SELECT",
                params: vec![],
                columns: vec![Type::INT4.oid()],
                rows: vec![],
            },
        ]));
        let mut source = PostgresSource::connect(&url).unwrap();
        let facts = source.captured_facts(tables).unwrap();
        drop(source);
        let mut asked = sent(queries);
        asked.retain(|sql| sql.starts_with("SELECT") && !sql.contains("pg_backend_pid"));
        (facts, asked)
    }

    /// `table` captured whole, or with the `readable` columns only.
    fn captured(table: &str, readable: Option<&[&str]>) -> CapturedTable {
        CapturedTable {
            relation: table.into(),
            readable: readable.map(|columns| ReadableColumns {
                columns: columns.iter().map(|c| c.to_string()).collect(),
                select: crate::sql::Statement::in_test(format!(
                    "SELECT {} FROM {table}",
                    columns.join(", ")
                )),
                unreadable: Vec::new(),
            }),
        }
    }

    /// The names and Arrow types of the mappings of `facts`.
    fn typed(facts: &CapturedFacts) -> Vec<(&str, String)> {
        let of = |m: &'_ TypeMapping| format!("{:?}", m.arrow_type.as_ref().unwrap());
        let mappings = facts.mappings.iter().flatten();
        mappings.map(|m| (m.column_name.as_str(), of(m))).collect()
    }

    /// One statement answers for every table whose types the driver knows: each table keeps its own columns, in the order they are read, its key in key order and its DECIMAL parameters, and one the server lists nothing of has no facts.
    #[test]
    fn one_statement_tells_every_table_of_known_types() {
        let int8 = Type::INT8.oid();
        let numeric = Type::NUMERIC.oid();
        let rows = [
            (0, "id", Some(2), int8, None),
            (0, "n", None, numeric, Some((12, 3))),
            (0, "region", Some(1), Type::TEXT.oid(), None),
            (2, "a", None, int8, None),
            (2, "hidden", None, ENUM_OID, None),
            (2, "n", None, numeric, Some((5, 1))),
        ];
        let tables = [
            captured("s.t", None),
            captured("gone", None),
            captured("g", Some(&["n", "a"])),
        ];
        let (facts, asked) = told(&tables, &rows);
        let [Some(t), None, Some(g)] = &facts[..] else {
            panic!("{facts:?}");
        };
        let decimal = |p, s| format!("Decimal128({p}, {s})");
        assert_eq!(
            typed(t),
            [
                ("id", "Int64".into()),
                ("n", decimal(12, 3)),
                ("region", "Utf8".into())
            ]
        );
        assert_eq!(t.key, Some(vec!["region".into(), "id".into()]));
        assert_eq!(typed(g), [("n", decimal(5, 1)), ("a", "Int64".into())]);
        assert_eq!(g.key, None);
        let mark = |column: &str| ColumnMark {
            column: column.into(),
            number: Some(7),
            definition: "xmin".into(),
            rows: "node".into(),
            signs: Some(crate::types::ColumnSigns {
                typed: "20.-1.0".into(),
                default: None,
                fills: true,
            }),
        };
        let numbers = |f: &CapturedFacts| f.mappings.iter().flatten().map(|m| m.number).collect();
        let numbers: [Vec<_>; 2] = [numbers(t), numbers(g)];
        assert_eq!(numbers, [vec![Some(7); 3], vec![Some(7); 2]]);
        assert_eq!(t.marks, ["id", "n", "region"].map(mark));
        assert_eq!(g.marks, ["a", "hidden", "n"].map(mark));
        assert_eq!(asked.len(), 1, "{asked:?}");
    }

    /// Only a table read with a column of a type the driver does not know, or with one that is gone, is described on its own, by the read it is captured with; no table asks nothing.
    #[test]
    fn a_table_the_listing_cannot_type_is_described_alone() {
        let rows = [
            (0, "m", None, ENUM_OID, None),
            (1, "a", None, Type::INT8.oid(), None),
            (2, "a", None, Type::INT8.oid(), None),
        ];
        let tables = [
            captured("s.t", None),
            captured("known", None),
            captured("g", Some(&["a", "gone"])),
        ];
        let (facts, asked) = told(&tables, &rows);
        let of: Vec<_> = facts.iter().flatten().map(typed).collect();
        let described = vec![("c", "Int32".to_string())];
        assert_eq!(
            of,
            [described.clone(), vec![("a", "Int64".into())], described]
        );
        let reads: Vec<&str> = asked[1..]
            .iter()
            .map(|sql| sql.split_once(" /*").map_or(sql.as_str(), |(read, _)| read))
            .collect();
        assert_eq!(reads, ["SELECT * FROM s.t", "SELECT a, gone FROM g"]);
        let (facts, asked) = told(&[], &[]);
        assert!(facts.is_empty() && asked.is_empty(), "{facts:?} {asked:?}");
    }
}
