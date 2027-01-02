//! The column of a text the server could not send: one its database's encoding gives no UTF-8 form.

use crate::connect::postgres::read_pinned_within;
use crate::error::codes;
use crate::source::first_at_fault;
use crate::source::postgres::prepare_fresh;
use crate::sql::dialect::SqlEngine;
use crate::sql::quote_ident;
use crate::tuning::StatementLimits;
use postgres::Client;
use postgres::error::SqlState;
use postgres::types::Type;

/// How an export delivers a column whose text has no UTF-8 form.
pub(crate) fn remedy(column: &str) -> String {
    let quoted = quote_ident(SqlEngine::Postgres, column);
    format!(
        "Correct the value at the source. A batch export can deliver the column's bytes instead: \
         `convert_to(CAST({quoted} AS text), getdatabaseencoding()) AS {quoted}` in the export's `query:`."
    )
}

/// Whether the server refused to send a text for its bytes.
fn has_no_utf8_form(e: &postgres::Error) -> bool {
    e.code().is_some_and(|code| {
        [
            SqlState::UNTRANSLATABLE_CHARACTER,
            SqlState::CHARACTER_NOT_IN_REPERTOIRE,
        ]
        .contains(code)
    })
}

/// Whether a value of `ty` is sent with no text of the database in it.
fn holds_no_text(ty: &Type) -> bool {
    [
        Type::BOOL,
        Type::INT2,
        Type::INT4,
        Type::INT8,
        Type::OID,
        Type::FLOAT4,
        Type::FLOAT8,
        Type::NUMERIC,
        Type::DATE,
        Type::TIME,
        Type::TIMESTAMP,
        Type::TIMESTAMPTZ,
        Type::INTERVAL,
        Type::UUID,
        Type::BYTEA,
    ]
    .contains(ty)
}

/// The failed read `e` of the first `asked` rows of `sql`, as the refusal of the column whose text has no UTF-8 form when that is why it failed and the server finds it there again.
pub(super) fn named(
    client: &mut Client,
    sql: &str,
    limits: StatementLimits,
    asked: usize,
    e: anyhow::Error,
) -> anyhow::Error {
    let refused = e.downcast_ref::<postgres::Error>();
    if seeded!("pg-broken-text-unnamed", true, false) || !refused.is_some_and(has_no_utf8_form) {
        return e;
    }
    match broken_column(client, sql, limits, asked) {
        Some(column) => crate::error::coded(
            codes::SOURCE_VALUE_UNREPRESENTABLE,
            format!(
                "postgres: column `{column}` holds a text with a character that has no UTF-8 form: \
                 the server cannot convert it from the database's encoding, and rivet does not \
                 replace characters. {}",
                remedy(&column)
            ),
        ),
        None => e,
    }
}

/// Why the server cannot count each of `what` over the rows `_rivet_row` of `rows`, the same rows each time it is asked; nothing when it can.
fn refusal_of(
    client: &mut Client,
    limits: StatementLimits,
    rows: &str,
    what: &[&str],
) -> Option<postgres::Error> {
    let counts: Vec<String> = what.iter().map(|w| format!("count({w})")).collect();
    let count = format!("SELECT {} FROM ({rows}) AS _rivet_row", counts.join(", "));
    read_pinned_within(client, limits, |c| {
        c.batch_execute("SET LOCAL synchronize_seqscans = off")?;
        let count = prepare_fresh(c, &count)?;
        c.query_one(&count, &[])
    })
    .err()
}

/// The first column of `sql` whose text the server cannot convert to UTF-8, looked for in its first `asked` rows, then in all of them, since a scan can start anywhere.
fn broken_column(
    client: &mut Client,
    sql: &str,
    limits: StatementLimits,
    asked: usize,
) -> Option<String> {
    let all = format!("SELECT * FROM ({sql}\n) AS _rivet_read");
    let described = read_pinned_within(client, limits, |c| prepare_fresh(c, &all)).ok()?;
    let texts: Vec<(&str, String)> = described
        .columns()
        .iter()
        .filter(|c| !holds_no_text(c.type_()))
        .map(|c| {
            let column = quote_ident(SqlEngine::Postgres, c.name());
            let sent =
                format!("pg_catalog.convert_to(_rivet_row.{column}::pg_catalog.text, 'UTF8')");
            (c.name(), sent)
        })
        .collect();
    [format!("{all} LIMIT {asked}"), all]
        .iter()
        .find_map(|rows| broken_in(client, limits, rows, &texts))
}

/// The first of `texts`, each a column and what the server sends of it, that it cannot send over `rows`; none when it cannot read the rows at all.
fn broken_in(
    client: &mut Client,
    limits: StatementLimits,
    rows: &str,
    texts: &[(&str, String)],
) -> Option<String> {
    let (name, _) = first_at_fault(texts, |some| {
        let sent: Vec<&str> = some.iter().map(|(_, sent)| sent.as_str()).collect();
        refusal_of(client, limits, rows, &sent).is_some_and(|e| has_no_utf8_form(&e))
    })?;
    let reads = refusal_of(client, limits, rows, &["_rivet_row"]).is_none();
    reads.then(|| (*name).to_string())
}
