//! Which added columns hold a value in rows the binlog has no event for, and the value.

use std::collections::HashMap;

use mysql::binlog::value::BinlogValue;
use mysql::consts::ColumnType;
use mysql::prelude::Queryable as _;

use crate::error::{Result, codes};
use crate::source::catalog::Filled;
use crate::source::cdc::value::RivetValue;
use crate::sql::dialect::SqlEngine;
use crate::sql::{TableName, quote_ident};
use anyhow::OrCode as _;

/// `ER_NO_DEFAULT_FOR_FIELD`: the server's answer to `DEFAULT(c)` of a column whose default was dropped.
const NO_DEFAULT_FOR_FIELD: u16 = 1364;

/// `ER_SPECIFIC_ACCESS_DENIED_ERROR` and `ER_UNKNOWN_TABLE`: InnoDB's own column list needs PROCESS, and a server before 8.0 has none.
const NO_INNODB_COLUMNS: [u16; 2] = [1227, 1109];

/// The types InnoDB and the binlog both keep as the bytes themselves.
const AS_BYTES: [&str; 7] = [
    "bit",
    "binary",
    "varbinary",
    "tinyblob",
    "blob",
    "mediumblob",
    "longblob",
];

/// The columns among `added` of `table` that earlier rows hold a value of: InnoDB's stored value where it kept one, else no value for a column that is NOT NULL, generated or has a default now, or had one that was dropped.
pub(super) fn filled_without_a_change(
    conn: &mut mysql::Conn,
    table: TableName<'_>,
    added: &[String],
) -> Result<Vec<Filled>> {
    let columns = columns_of(conn, table)?;
    let stored = stored_values(conn, &columns)?;
    let mut filled = Vec::new();
    for column in added {
        let now = columns.iter().find(|c| c.name == *column);
        let value = match stored.get(column) {
            Some(StoredValue::Null) => continue,
            Some(StoredValue::Bytes(raw)) => match now {
                Some(now) => now.cell(conn, raw)?,
                None => None,
            },
            None if now.is_some_and(|c| c.plain) && !default_was_dropped(conn, table, column)? => {
                continue;
            }
            None => None,
        };
        filled.push(Filled {
            column: column.clone(),
            value,
        });
    }
    Ok(filled)
}

/// One column as the catalog declares it now.
struct Declared {
    schema: String,
    table: String,
    name: String,
    /// The type name without its arguments.
    kind: String,
    unsigned: bool,
    /// Nullable, with no default and not generated.
    plain: bool,
    charset: Option<String>,
    precision: u8,
    scale: u8,
    fraction: u8,
}

/// The columns of `table`.
fn columns_of(conn: &mut mysql::Conn, table: TableName<'_>) -> Result<Vec<Declared>> {
    let (schema, name) = table.schema_and_name();
    let rows: Vec<mysql::Row> = conn.exec(
        "SELECT TABLE_SCHEMA AS s, TABLE_NAME AS t, COLUMN_NAME AS n, LOWER(DATA_TYPE) AS k, \
                COLUMN_TYPE LIKE '%unsigned%' AS u, \
                IS_NULLABLE = 'YES' AND COLUMN_DEFAULT IS NULL AND EXTRA NOT LIKE '%GENERATED%' AS p, \
                CHARACTER_SET_NAME AS c, NUMERIC_PRECISION AS np, NUMERIC_SCALE AS ns, \
                DATETIME_PRECISION AS f \
           FROM information_schema.COLUMNS \
          WHERE TABLE_SCHEMA = COALESCE(?, DATABASE()) AND TABLE_NAME = ?",
        (schema, name),
    ).or_code(&codes::SOURCE_QUERY_FAILED)?;
    rows.into_iter().map(Declared::of).collect()
}

/// The cell `name` of a catalog row.
fn cell_of<T: mysql::prelude::FromValue>(row: &mut mysql::Row, name: &str) -> Result<T> {
    row.take_opt(name)
        .and_then(std::result::Result::ok)
        .ok_or_else(|| {
            crate::error::coded(
                codes::INTERNAL_SOURCE_INVARIANT,
                format!("mysql: the catalog's `{name}` of a column is unreadable"),
            )
        })
}

/// One value as InnoDB keeps it for the rows written before its column was added.
enum StoredValue {
    Null,
    Bytes(Vec<u8>),
}

/// What InnoDB keeps for the rows older than each column of the table of `columns`, by column; empty where the login may not ask, and without a column the partitions disagree on.
fn stored_values(
    conn: &mut mysql::Conn,
    columns: &[Declared],
) -> Result<HashMap<String, StoredValue>> {
    let Some(name) = columns.first().and_then(|c| {
        Some(format!(
            "{}/{}",
            file_name(&c.schema)?,
            file_name(&c.table)?
        ))
    }) else {
        return Ok(HashMap::new());
    };
    let asked = conn.exec(
        "SELECT c.NAME, MAX(c.DEFAULT_VALUE) \
           FROM information_schema.INNODB_TABLES t \
           JOIN information_schema.INNODB_COLUMNS c ON c.TABLE_ID = t.TABLE_ID \
          WHERE LOWER(SUBSTRING_INDEX(t.NAME, '#p#', 1)) = LOWER(?) \
             AND BINARY SUBSTRING_INDEX(t.NAME, '#p#', 1) = BINARY ? \
          GROUP BY c.NAME \
         HAVING MIN(c.HAS_DEFAULT) = 1 AND COUNT(DISTINCT IFNULL(c.DEFAULT_VALUE, 'NULL')) = 1",
        (&name, &name),
    );
    let rows: Vec<(String, Option<String>)> = match asked {
        Ok(rows) => rows,
        Err(mysql::Error::MySqlError(e)) if NO_INNODB_COLUMNS.contains(&e.code) => Vec::new(),
        Err(e) => return Err(e).or_code(&codes::SOURCE_QUERY_FAILED),
    };
    Ok(rows
        .into_iter()
        .filter_map(|(column, value)| match value {
            None => Some((column, StoredValue::Null)),
            Some(hex) => Some((column, StoredValue::Bytes(bytes_of_hex(&hex)?))),
        })
        .collect())
}

/// `name` as InnoDB spells it in a table's file name; `None` for a letter outside ASCII, whose code only the server knows.
fn file_name(name: &str) -> Option<String> {
    name.chars()
        .map(|c| match c {
            '0'..='9' | 'A'..='Z' | 'a'..='z' | '_' => Some(c.to_string()),
            c => c.is_ascii().then(|| format!("@{:04x}", u32::from(c))),
        })
        .collect()
}

/// The bytes of a hex text.
fn bytes_of_hex(hex: &str) -> Option<Vec<u8>> {
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(hex.get(i..i.checked_add(2)?)?, 16).ok())
        .collect()
}

/// The unsigned number of up to eight big-endian bytes.
fn big_endian(raw: &[u8]) -> Option<u64> {
    let mut word = [0u8; 8];
    let start = word.len().checked_sub(raw.len())?;
    word.get_mut(start..)?.copy_from_slice(raw);
    Some(u64::from_be_bytes(word))
}

/// The signed number InnoDB keeps with its sign bit flipped, so that its bytes sort.
fn sign_flipped(raw: &[u8]) -> Option<i64> {
    let bits = u32::try_from(raw.len()).ok()?.checked_mul(8)?;
    let half = 1_i128.checked_shl(bits.checked_sub(1)?)?;
    i64::try_from(i128::from(big_endian(raw)?).checked_sub(half)?).ok()
}

/// The date in the low bits InnoDB keeps it in: five of the day, four of the month, the rest the year.
fn date_of(packed: i64) -> Option<mysql::Value> {
    let packed = u32::try_from(packed).ok()?;
    let part = |shift: u32, mask: u32| u8::try_from((packed >> shift) & mask).ok();
    let year = u16::try_from(packed >> 9).ok()?;
    Some(mysql::Value::Date(
        year,
        part(5, 15)?,
        part(0, 31)?,
        0,
        0,
        0,
        0,
    ))
}

/// The cell the binlog reader makes of `raw` under column type `kind`.
fn as_logged(kind: ColumnType, meta: &[u8], raw: &[u8]) -> Option<RivetValue> {
    use mysql_common::io::ParseBuf;
    let mut buf = ParseBuf(raw);
    let read: BinlogValue<'_> = buf.parse((kind, meta, false, false)).ok()?;
    crate::mysql::cdc::binlog_value_to_rivet(&read)
}

/// How many of the two TIME storage forms read `data` as a value: its first byte is the column's fractional digits, the rest the cell; for the fuzz target.
pub fn read_any_time(data: &[u8]) -> usize {
    let Some((digits, cell)) = data.split_at_checked(1) else {
        return 0;
    };
    [ColumnType::MYSQL_TYPE_TIME, ColumnType::MYSQL_TYPE_TIME2]
        .into_iter()
        .filter(|kind| as_logged(*kind, digits, cell).is_some())
        .count()
}

impl Declared {
    /// The column of one catalog row.
    fn of(mut row: mysql::Row) -> Result<Self> {
        Ok(Self {
            schema: cell_of(&mut row, "s")?,
            table: cell_of(&mut row, "t")?,
            name: cell_of(&mut row, "n")?,
            kind: cell_of(&mut row, "k")?,
            unsigned: cell_of(&mut row, "u")?,
            plain: cell_of(&mut row, "p")?,
            charset: cell_of(&mut row, "c")?,
            precision: cell_of::<Option<u8>>(&mut row, "np")?.unwrap_or(0),
            scale: cell_of::<Option<u8>>(&mut row, "ns")?.unwrap_or(0),
            fraction: cell_of::<Option<u8>>(&mut row, "f")?.unwrap_or(0),
        })
    }

    /// The stream's cell for `raw`, a value of this column in InnoDB's format; `None` for one it cannot be proven to be.
    fn cell(&self, conn: &mut mysql::Conn, raw: &[u8]) -> Result<Option<RivetValue>> {
        if let (Some(charset), false) = (&self.charset, matches!(&*self.kind, "enum" | "set")) {
            return self.text(conn, charset, raw);
        }
        Ok(self.plain_cell(raw))
    }

    /// The UTF-8 text of `raw`, by the server's own conversion; a CHAR loses the spaces that pad it, as in the binlog.
    fn text(
        &self,
        conn: &mut mysql::Conn,
        charset: &str,
        raw: &[u8],
    ) -> Result<Option<RivetValue>> {
        let text: Option<Option<String>> = conn
            .exec_first(
                format!("SELECT CONVERT(CONVERT(CAST(? AS BINARY) USING {charset}) USING utf8mb4)"),
                (raw,),
            )
            .or_code(&codes::SOURCE_QUERY_FAILED)?;
        Ok(text.flatten().map(|text| {
            let kept = if self.kind == "char" {
                text.trim_end_matches(' ')
            } else {
                &text
            };
            RivetValue::Bytes(kept.as_bytes().to_vec())
        }))
    }

    /// The stream's cell for `raw` of a column that is not text.
    fn plain_cell(&self, raw: &[u8]) -> Option<RivetValue> {
        use ColumnType::{
            MYSQL_TYPE_DATETIME2, MYSQL_TYPE_NEWDECIMAL, MYSQL_TYPE_TIME2, MYSQL_TYPE_TIMESTAMP2,
        };
        match &*self.kind {
            "tinyint" | "smallint" | "mediumint" | "int" if self.unsigned => {
                i64::try_from(big_endian(raw)?).ok().map(RivetValue::Int)
            }
            "bigint" if self.unsigned => big_endian(raw).map(RivetValue::UInt),
            "tinyint" | "smallint" | "mediumint" | "int" | "bigint" => {
                sign_flipped(raw).map(RivetValue::Int)
            }
            "float" => Some(RivetValue::Float(f64::from(f32::from_le_bytes(
                raw.try_into().ok()?,
            )))),
            "double" => Some(RivetValue::Float(f64::from_le_bytes(raw.try_into().ok()?))),
            "decimal" => as_logged(MYSQL_TYPE_NEWDECIMAL, &[self.precision, self.scale], raw),
            "datetime" => as_logged(MYSQL_TYPE_DATETIME2, &[self.fraction], raw),
            "timestamp" => as_logged(MYSQL_TYPE_TIMESTAMP2, &[self.fraction], raw),
            "time" => as_logged(MYSQL_TYPE_TIME2, &[self.fraction], raw),
            "date" => Some(RivetValue::from_mysql(&date_of(sign_flipped(raw)?)?)),
            "year" => {
                let year = 1900_u64.checked_add(big_endian(raw)?)?;
                Some(RivetValue::Bytes(year.to_string().into_bytes()))
            }
            "enum" => i64::try_from(big_endian(raw)?).ok().map(RivetValue::Int),
            "set" => Some(RivetValue::Bytes(raw.iter().rev().copied().collect())),
            kind => AS_BYTES
                .contains(&kind)
                .then(|| RivetValue::Bytes(raw.to_vec())),
        }
    }
}

/// Whether the default of a nullable `column` was dropped; one that never had a default answers NULL.
fn default_was_dropped(conn: &mut mysql::Conn, table: TableName<'_>, column: &str) -> Result<bool> {
    let column = quote_ident(SqlEngine::Mysql, column);
    let asked = format!(
        "SELECT DEFAULT({column}) FROM {} LIMIT 0",
        table.as_written()
    );
    match conn.query_drop(asked) {
        Ok(()) => Ok(false),
        Err(mysql::Error::MySqlError(e)) if e.code == NO_DEFAULT_FOR_FIELD => Ok(true),
        Err(e) => Err(e).or_code(&codes::SOURCE_QUERY_FAILED),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_time_cell_is_read_in_the_storage_forms_it_is_long_enough_for() {
        assert_eq!(read_any_time(&[0, 0x80, 0, 0]), 2);
        assert_eq!(
            read_any_time(&[6, 0x80, 0, 0]),
            1,
            "TIME(6) takes six bytes"
        );
        assert_eq!(read_any_time(&[]), 0);
    }

    fn column(kind: &str, unsigned: bool, precision: u8, scale: u8, fraction: u8) -> Declared {
        Declared {
            schema: "s".into(),
            table: "t".into(),
            name: "c".into(),
            kind: kind.into(),
            unsigned,
            plain: false,
            charset: None,
            precision,
            scale,
            fraction,
        }
    }

    /// The bytes MySQL 8.0 shows in `INNODB_COLUMNS.DEFAULT_VALUE` read as the value the column was added with.
    #[test]
    fn a_value_in_innodb_format_reads_as_the_declared_default() {
        let text = |t: &str| RivetValue::Bytes(t.as_bytes().to_vec());
        let at = |micros: u32| {
            chrono::NaiveDate::from_ymd_opt(2024, 1, 2)
                .and_then(|d| d.and_hms_micro_opt(3, 4, 5, micros))
                .map(RivetValue::DateTime)
        };
        let day = chrono::NaiveDate::from_ymd_opt(2024, 2, 3).and_then(|d| d.and_hms_opt(0, 0, 0));
        for (col, hex, want) in [
            (
                column("tinyint", false, 3, 0, 0),
                "7b",
                Some(RivetValue::Int(-5)),
            ),
            (
                column("mediumint", false, 7, 0, 0),
                "7ffffd",
                Some(RivetValue::Int(-3)),
            ),
            (
                column("bigint", true, 20, 0, 0),
                "ffffffffffffffff",
                Some(RivetValue::UInt(u64::MAX)),
            ),
            (
                column("bigint", false, 19, 0, 0),
                "0000000000000000",
                Some(RivetValue::Int(i64::MIN)),
            ),
            (
                column("int", true, 10, 0, 0),
                "00000007",
                Some(RivetValue::Int(7)),
            ),
            (
                column("date", false, 0, 0, 0),
                "8fd043",
                day.map(RivetValue::DateTime),
            ),
            (column("year", false, 0, 0, 0), "7c", Some(text("2024"))),
            (
                column("float", false, 12, 0, 0),
                "0000c03f",
                Some(RivetValue::Float(1.5)),
            ),
            (
                column("double", false, 22, 0, 0),
                "9a9999999999b93f",
                Some(RivetValue::Float(0.1)),
            ),
            (
                column("decimal", false, 12, 3, 0),
                "7ffffff8ff05",
                Some(text("-7.250")),
            ),
            (
                column("timestamp", false, 0, 0, 3),
                "65937d251a7c",
                Some(text("1704164645.678000")),
            ),
            (
                column("datetime", false, 0, 0, 6),
                "99b24431050002a6",
                at(678),
            ),
            (
                column("time", false, 0, 0, 0),
                "7f3748",
                Some(RivetValue::TimeMicros(-45_296_000_000)),
            ),
            (
                column("bit", false, 10, 0, 0),
                "0201",
                Some(RivetValue::Bytes(vec![2, 1])),
            ),
            (
                column("enum", false, 0, 0, 0),
                "02",
                Some(RivetValue::Int(2)),
            ),
            (
                column("set", false, 0, 0, 0),
                "0105",
                Some(RivetValue::Bytes(vec![5, 1])),
            ),
            (column("json", false, 0, 0, 0), "", None),
            (column("tinyint", false, 3, 0, 0), "", None),
        ] {
            let raw = bytes_of_hex(hex).unwrap_or_default();
            assert_eq!(col.plain_cell(&raw), want, "{} {hex}", col.kind);
        }
    }

    /// A table's file name escapes what is not a letter, a digit or an underscore.
    #[test]
    fn a_table_is_found_by_its_file_name() {
        assert_eq!(file_name("Ab_9").as_deref(), Some("Ab_9"));
        assert_eq!(file_name("a-b$").as_deref(), Some("a@002db@0024"));
        assert_eq!(file_name("é"), None);
    }
}
