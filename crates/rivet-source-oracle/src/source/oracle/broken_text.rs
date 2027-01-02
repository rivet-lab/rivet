//! The column of a text that is not valid in its own encoding, found after the driver could not read it.

use crate::error::{Result, codes};
use crate::source::first_at_fault;
use crate::source::oracle::kind::{OraKind, native_label};
use crate::source::oracle::{Ora, OracleSource, each_row};
use crate::sql::dialect::SqlEngine;
use crate::sql::quote_ident;
use oracledb::ToDbValue;

/// The rule a failed read carries when the driver could not read a text for its bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Unreadable;

/// Whether the read failed on the bytes of a text.
fn is_unreadable(e: &anyhow::Error) -> bool {
    crate::error::rule_of::<Unreadable>(e).is_some()
}

/// How an export delivers a column declared as `native` whose text has no UTF-8 form.
fn remedy(column: &str, native: &str) -> String {
    let quoted = quote_ident(SqlEngine::Oracle, column);
    let other = match ["varchar", "nvarchar", "char", "nchar"].contains(&native) {
        true => format!(
            "or deliver the column's bytes, up to 2000 a value: \
             `UTL_RAW.CAST_TO_RAW({quoted}) AS {quoted}` in the export's `query:`."
        ),
        false => "or leave the column out of the export's `query:`.".to_string(),
    };
    format!("Correct the value at the source, {other}")
}

/// The refusal of `column`, whose text has no UTF-8 form.
fn refusal(column: &str, native: &str) -> anyhow::Error {
    crate::error::coded(
        codes::SOURCE_VALUE_UNREPRESENTABLE,
        format!(
            "oracle: column `{column}` holds a text that is not valid in its own encoding, such as \
             an NVARCHAR2 with half of a surrogate pair, so it has no UTF-8 form, and rivet does \
             not replace characters. {}",
            remedy(column, native)
        ),
    )
}

/// The failed read `e` of the first `asked` rows of `sql`, as the refusal of the column whose text is not valid when that is why it failed and a second read finds it.
pub(super) fn named(
    source: &OracleSource,
    sql: &str,
    bind: Option<&dyn ToDbValue>,
    asked: usize,
    e: anyhow::Error,
) -> anyhow::Error {
    if seeded!("oracle-broken-text-unnamed", true, false) || !is_unreadable(&e) {
        return e;
    }
    match broken_column(source, sql, bind, asked) {
        Ok(Some((column, native))) => refusal(&column, &native),
        Ok(None) | Err(_) => e,
    }
}

/// The first text column of `sql` the driver cannot read, with its declared type, looked for in its first `asked` rows, then in all of them, since a scan promises no order.
fn broken_column(
    source: &OracleSource,
    sql: &str,
    bind: Option<&dyn ToDbValue>,
    asked: usize,
) -> Result<Option<(String, String)>> {
    let described = source.describe(sql)?;
    let texts: Vec<(String, String)> = described
        .iter()
        .filter(|m| matches!(OraKind::of(m), OraKind::Text | OraKind::Clob))
        .map(|m| (m.name().to_string(), native_label(m)))
        .collect();
    let broken_in = |rows: &String| {
        first_at_fault(&texts, |some| {
            let columns: Vec<String> = some
                .iter()
                .map(|(name, _)| quote_ident(SqlEngine::Oracle, name))
                .collect();
            let part = format!("SELECT {} FROM {rows}", columns.join(", "));
            read_through(source, &part, bind).is_err_and(|e| is_unreadable(&e))
        })
    };
    let all = format!("({sql}\n)");
    let broken = [format!("{all} WHERE ROWNUM <= {asked}"), all]
        .iter()
        .find_map(broken_in);
    Ok(broken.cloned())
}

/// Rows a request of a second read brings.
const ROWS: u32 = 10_000;

/// Read every row of `sql`, keeping none.
fn read_through(source: &OracleSource, sql: &str, bind: Option<&dyn ToDbValue>) -> Result<()> {
    let binds: Vec<&dyn ToDbValue> = bind.into_iter().collect();
    let mut cursor = source.conn.query(sql, &binds).ora()?;
    each_row(&mut cursor, ROWS, |_| Ok(()), |e| e)
}

#[cfg(test)]
mod tests {
    use crate::source::oracle::broken_text::{is_unreadable, refusal};
    use crate::source::oracle::coded_failure;

    /// A text the driver could not read is told apart by the driver's type, and any other failure is not.
    #[test]
    fn a_read_failed_on_the_bytes_of_a_text_is_marked() {
        let bytes = String::from_utf8(vec![0x63, 0xE9]).unwrap_err();
        let units = String::from_utf16(&[0xD83D, 0x78]).unwrap_err();
        for e in [oracledb::Error::from(bytes), oracledb::Error::from(units)] {
            let e = coded_failure(&e);
            crate::error::assert_coded(&e, "RIVET_SOURCE_QUERY_FAILED", 1);
            assert!(is_unreadable(&e), "{e}");
        }
        let io = oracledb::Error::from(std::io::Error::other("x"));
        assert!(!is_unreadable(&coded_failure(&io)));
    }

    /// The refusal offers the cast only for a type `UTL_RAW` reads.
    #[test]
    fn the_refusal_of_a_text_offers_what_its_type_allows() {
        for (native, cast) in [
            ("varchar", true),
            ("nvarchar", true),
            ("char", true),
            ("nchar", true),
            ("nclob", false),
            ("clob", false),
            ("long", false),
        ] {
            let e = refusal("a\"b", native);
            crate::error::assert_coded(&e, "RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5);
            let said = e.to_string();
            assert!(said.contains("column `a\"b` holds a text"), "{said}");
            let bytes = said.contains("`UTL_RAW.CAST_TO_RAW(\"a\"\"b\") AS \"a\"\"b\"`");
            let without = said.contains("or leave the column out");
            assert_eq!((bytes, without), (cast, !cast), "{native}: {said}");
        }
    }
}
