//! PostgreSQL `Source` implementation.

mod arrow_convert;
mod broken_text;
mod captured_facts;
pub(crate) mod cdc;
pub(crate) mod column_grants;
mod date_text;
mod doctor;
mod engine_types;
mod init;
mod interface;
mod preflight;
use crate::answer::Answer;
use crate::config::dial::postgres::{POSTGRES, Pg as _};
use crate::error::codes;
use crate::scalar::count_u64;
use crate::source::engine_interface::SourceLink;
pub use interface::PostgresEngine;
mod from_parse;
pub(crate) mod pgoutput;
pub(crate) mod pgoutput_stream;
pub(crate) mod publication;
pub(crate) mod retyped;
pub(crate) mod retyped_text;
pub(crate) mod server_stats;
pub(crate) mod slot_move;
pub(crate) mod slot_retention;
pub(crate) mod slots;
pub(crate) mod table_names;
pub(crate) mod td_line;
pub(crate) mod wire_types;

use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::{Schema, SchemaRef};
use postgres::error::SqlState;
use postgres::fallible_iterator::FallibleIterator as _;
use postgres::types::Type;
use postgres::{Client, GenericClient, Transaction};

use crate::config::TlsConfig;
pub use crate::connect::postgres::connect_client;
use crate::connect::postgres::{
    PgTxnGuard, TXN_FORMATS, detect_pg_transaction_pooler, read_pinned_within, set_local_limits,
    text_row_within, text_rows, unchecked_text,
};
use crate::error::Result;
use crate::source::batch_controller::{AdaptiveBatchController, CapRule, FirstBatch, Held};
use crate::source::catalog::{
    Catalog, Declared, Filled, HoldsNull, Since, column_named, declared_nullability, nullability,
};
use crate::source::cdc::ReadableColumns;
use crate::source::query::{BuiltQuery, build_export_query};
use crate::sql::dialect::SqlEngine;
use crate::sql::{TableName, quote_ident};
use crate::tuning::StatementLimits;
use crate::types::{ColumnOverrides, TypeMapping};

use arrow_convert::{
    pg_column_mapping, pg_columns_to_schema, pg_server_text_query, pg_text_columns,
    rows_to_record_batch_typed,
};
use from_parse::try_parse_pg_simple_from_regclass_literal;

/// Whether the PostgreSQL server at `source_url` answers that it is in recovery (a standby).
pub fn pg_in_recovery(source_url: &str, tls: Option<&TlsConfig>) -> bool {
    let probe = connect_client(source_url, tls).and_then(|mut c| {
        Ok(c.query_one("SELECT pg_is_in_recovery()", &[])
            .pg()?
            .get::<_, bool>(0))
    });
    seeded!(
        "init-bounds-a-drain-on-a-standby",
        probe.is_err(),
        probe.unwrap_or(false)
    )
}

/// Whether the index `i` tells every row read from its table apart: it is built, and no child table that inherits its table holds rows beside it; the chunks of a TimescaleDB hypertable do not, as each key of one holds the columns it is cut by.
macro_rules! key_holds {
    ($index:literal) => {
        concat!(
            $index,
            ".indisvalid AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_inherits h \
               JOIN pg_catalog.pg_class p ON p.oid = h.inhparent \
               JOIN pg_catalog.pg_namespace s ON s.oid = p.relnamespace \
              WHERE h.inhparent = ",
            $index,
            ".indrelid AND p.relkind <> 'p' \
                AND CASE WHEN pg_catalog.to_regclass('_timescaledb_catalog.hypertable') IS NULL THEN TRUE \
                    ELSE pg_catalog.strpos(pg_catalog.query_to_xml(pg_catalog.format( \
                         'SELECT 1 FROM _timescaledb_catalog.hypertable WHERE schema_name = %L AND table_name = %L', \
                         s.nspname, p.relname), FALSE, FALSE, '')::pg_catalog.text, '<row>') = 0 END)"
        )
    };
}
pub(crate) use key_holds;

/// The columns the index `i` is unique over, in its order, without the ones it only carries.
macro_rules! key_columns {
    ($index:literal) => {
        concat!(
            "(",
            $index,
            ".indkey::pg_catalog.int2[])[0:",
            $index,
            ".indnkeyatts - 1]"
        )
    };
}
pub(crate) use key_columns;

/// [`key_columns`] of the index `i`.
const KEY_COLUMNS: &str = key_columns!("i");

/// [`key_holds`] of the index `i`.
pub(crate) const KEY_HOLDS: &str = key_holds!("i");

/// The catalog read of the primary key of `table` as one `chr(31)`-joined cell, in key order.
pub(crate) fn primary_key_sql(table: TableName<'_>) -> String {
    format!(
        "SELECT string_agg(a.attname::pg_catalog.text, chr(31) ORDER BY k.ord) \
         FROM pg_index i \
         CROSS JOIN LATERAL unnest({KEY_COLUMNS}) WITH ORDINALITY AS k(attnum, ord) \
         JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum \
         WHERE i.indrelid = to_regclass('{}') AND i.indisprimary AND {}",
        table.as_written().replace('\'', "''"),
        seeded!("unheld-key-told-as-a-key", "TRUE", KEY_HOLDS)
    )
}

/// The columns of `table` that a row may hold a value of with no change in the log, as a JSON list: one the server fills on read, with the value it fills in, and one with a value of its own in every row: an identity, a generated one, or one with a default in a table whose file was rewritten.
fn filled_without_a_change_sql(table: TableName<'_>) -> String {
    format!(
        "WITH RECURSIVE f AS ( \
            SELECT a.attname::pg_catalog.text AS name, a.attnum AS at, a.atttypid AS top, \
                   CASE WHEN a.atthasmissing \
                        THEN (a.attmissingval::pg_catalog.text::pg_catalog.text[])[1] END AS value \
              FROM pg_catalog.pg_class c \
              JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid \
              JOIN pg_catalog.pg_type y ON y.oid = a.atttypid \
             WHERE c.oid = pg_catalog.to_regclass('{}') AND a.attnum > 0 AND NOT a.attisdropped \
               AND (a.atthasmissing OR a.attidentity <> '' OR a.attgenerated <> '' \
                    OR ((a.atthasdef OR y.typdefault IS NOT NULL) \
                        AND pg_catalog.pg_relation_filenode(c.oid) IS DISTINCT FROM c.oid))), \
         d(name, at, value, oid) AS ( \
            SELECT name, at, value, top FROM f \
            UNION ALL \
            SELECT d.name, d.at, d.value, t.typbasetype FROM d JOIN pg_catalog.pg_type t ON t.oid = d.oid \
             WHERE t.typtype = 'd') \
         SELECT pg_catalog.json_agg(pg_catalog.json_build_array(d.name, d.value, \
                    t.oid::pg_catalog.int8, pg_catalog.format_type(t.oid, NULL), \
                    e.typtype::pg_catalog.text) ORDER BY d.at)::pg_catalog.text \
           FROM d JOIN pg_catalog.pg_type t ON t.oid = d.oid \
           LEFT JOIN pg_catalog.pg_type e ON e.oid = t.typelem AND t.typcategory = 'A' \
          WHERE t.typtype <> 'd'",
        table.as_written().replace('\'', "''")
    )
}

/// The most arguments PostgreSQL passes to one function.
const MOST_ARGUMENTS: usize = 100;

/// Whether a row of `table` may hold a value in each of `columns`: read from the rows, in one pass where they all are empty, if their file is not the one the table was created with, and taken as true where a policy hides rows from this login.
fn held_in_rows_sql(table: TableName<'_>, columns: &[&String]) -> String {
    let named = table.as_written();
    let relation = format!(
        "pg_catalog.to_regclass('{}')::pg_catalog.oid",
        named.replace('\'', "''")
    );
    let quoted: Vec<String> = columns
        .iter()
        .map(|column| quote_ident(SqlEngine::Postgres, column))
        .collect();
    let asked: Vec<String> = quoted
        .iter()
        .map(|column| {
            format!("EXISTS (SELECT 1 FROM {named} WHERE {column} IS DISTINCT FROM NULL)")
        })
        .collect();
    format!(
        "SELECT CASE WHEN pg_catalog.pg_relation_filenode({relation}) IS NOT DISTINCT FROM {relation} \
                     THEN NULL \
                     WHEN pg_catalog.row_security_active({relation}) THEN ARRAY[{}] \
                     WHEN NOT EXISTS (SELECT 1 FROM {named} WHERE {} > 0) THEN ARRAY[{}] \
                     ELSE ARRAY[{}] END",
        vec!["true"; asked.len()].join(", "),
        quoted
            .chunks(MOST_ARGUMENTS)
            .map(|some| format!("pg_catalog.num_nonnulls({})", some.join(", ")))
            .collect::<Vec<_>>()
            .join(" + "),
        vec!["false"; asked.len()].join(", "),
        asked.join(", ")
    )
}

/// The columns of a mark, of `pg_class` as `c`, `pg_attribute` as `a` and `pg_attrdef` as `f`: the name, the attribute number, the transaction that last wrote the definition, the file of the rows, the type, the default's own row, and whether a value is kept for older rows.
macro_rules! mark_columns {
    () => {
        "a.attname::pg_catalog.text, a.attnum::pg_catalog.int8, a.xmin::pg_catalog.text, \
         COALESCE(pg_catalog.pg_relation_filenode(c.oid)::pg_catalog.text, ''), \
         pg_catalog.concat_ws('.', a.atttypid, a.atttypmod, a.attcollation), \
         f.oid::pg_catalog.text, a.atthasmissing"
    };
}
pub(super) use mark_columns;

/// The mark in the cells of `row` from `at` on, as [`mark_columns`] lists them.
fn mark_of(row: &postgres::Row, at: usize) -> Result<crate::source::catalog::ColumnMark> {
    let place = |cell: usize| at + cell;
    Ok(crate::source::catalog::ColumnMark {
        column: row.try_get(place(0)).pg()?,
        number: Some(row.try_get(place(1)).pg()?),
        definition: row.try_get(place(2)).pg()?,
        rows: row.try_get(place(3)).pg()?,
        signs: Some(crate::types::ColumnSigns {
            typed: row.try_get(place(4)).pg()?,
            default: row.try_get(place(5)).pg()?,
            fills: row.try_get(place(6)).pg()?,
        }),
    })
}

/// Each column of `table` as [`mark_columns`] lists it.
fn column_marks_sql(table: TableName<'_>) -> String {
    format!(
        concat!(
            "SELECT ",
            mark_columns!(),
            " \
           FROM pg_catalog.pg_class c \
           JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid \
           LEFT JOIN pg_catalog.pg_attrdef f ON f.adrelid = a.attrelid AND f.adnum = a.attnum \
          WHERE c.oid = pg_catalog.to_regclass('{}') AND a.attnum > 0 AND NOT a.attisdropped \
          ORDER BY a.attnum"
        ),
        table.as_written().replace('\'', "''")
    )
}

/// The relation the name in `$1` means, found through the `search_path` as the login's own `SELECT` finds it; an absent one is the server's missing-relation error.
pub(crate) const NAMED_RELATION: &str = "$1::pg_catalog.text::pg_catalog.regclass";

pub struct PostgresSource {
    client: Client,
    /// The limits of the export this connection plans; none until it is told.
    limits: StatementLimits,
    /// True when two consecutive pg_backend_pid() calls returned different values, indicating a transaction-mode connection pooler (pgBouncer, Odyssey, etc.).
    transaction_pooler: bool,
    /// The URL names no database, so the server opens the one named like the login.
    database_of_login: bool,
    /// Whether the server hands a session's counters over when asked to, once it was asked.
    tells_counters: Option<bool>,
    /// An export read on this session and the server was not told what since.
    read_untold: bool,
}

/// Hands what this session read to the server's counters now, so the harm of an export is counted in its own window.
const TELL_COUNTERS: &str = "SELECT pg_catalog.pg_stat_force_next_flush()";

/// Whether `url` leaves the database to the login's name.
fn names_no_database(url: &str) -> bool {
    url.parse::<postgres::Config>()
        .is_ok_and(|config| config.get_dbname().is_none())
}

/// The read of the schema each name of `relations` is found in with the table's number and the database, joined by `chr(31)` in their order (empty for a name that finds nothing), each behind its database too when `with_database`; `None` when nothing is asked.
fn schemas_of_sql(relations: &[Vec<crate::sql::NamePart>], with_database: bool) -> Option<String> {
    let lit = |text: String| format!("'{}'", text.replace('\'', "''"));
    let folded = |part: &crate::sql::NamePart| {
        lit(match part.quoted {
            true => part.name.clone(),
            false => part.name.to_ascii_lowercase(),
        })
    };
    let database = if with_database {
        "current_database() || '.' || "
    } else {
        ""
    };
    let reads: Vec<String> = relations
        .iter()
        .map(|name| {
            let found = match name.as_slice() {
                [table] => {
                    let spelled = match table.quoted {
                        true => crate::sql::quote_ident(
                            crate::sql::dialect::SqlEngine::Postgres,
                            &table.name,
                        ),
                        false => table.name.clone(),
                    };
                    format!("c.oid = to_regclass({})", lit(spelled))
                }
                [schema, table] => format!(
                    "n.nspname = {} AND c.relname = {}",
                    folded(schema),
                    folded(table)
                ),
                _ => "false".to_string(),
            };
            format!(
                "coalesce((SELECT {database}n.nspname::pg_catalog.text || chr(30) || \
                 CASE WHEN c.relkind IN ('r', 'p', 'm', 'f') THEN c.oid::pg_catalog.text ELSE '' END || chr(30) || current_database() FROM pg_catalog.pg_class c \
                 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE {found}), '')"
            )
        })
        .collect();
    (!reads.is_empty()).then(|| format!("SELECT {}", reads.join(" || chr(31) || ")))
}

/// `e` as the typed statement timeout when the server cancelled a read that ran under `statement_timeout_s`; the driver drops a cancel that comes after a statement's last awaited answer, and the next statement then meets the aborted transaction.
fn timed_out(e: anyhow::Error, statement_timeout_s: u64) -> anyhow::Error {
    let cancelled = e
        .downcast_ref::<postgres::Error>()
        .and_then(postgres::Error::code)
        .is_some_and(|code| {
            *code == postgres::error::SqlState::QUERY_CANCELED
                || (!seeded!("pg-cancel-met-as-an-aborted-transaction", true, false)
                    && *code == postgres::error::SqlState::IN_FAILED_SQL_TRANSACTION)
        });
    if cancelled && statement_timeout_s > 0 {
        return crate::source::StatementDurationTimeout::postgres(statement_timeout_s).into();
    }
    e
}

impl PostgresSource {
    /// The ones among `columns` of a `table` written anew that a row may hold a value in; all of them where the server stops the read at its time limit or refuses it to this login.
    fn held_in_rows(&mut self, table: TableName<'_>, columns: &[&String]) -> Result<Vec<Filled>> {
        if columns.is_empty() {
            return Ok(Vec::new());
        }
        let sql = held_in_rows_sql(table, columns);
        let limits = self.limits.for_questions();
        let read = read_pinned_within(&mut self.client, limits, |client| {
            client
                .query_one(&sql, &[])?
                .try_get::<_, Option<Vec<bool>>>(0)
        });
        let untold = [SqlState::QUERY_CANCELED, SqlState::INSUFFICIENT_PRIVILEGE];
        let held = match read {
            Ok(held) => held.unwrap_or_else(|| vec![false; columns.len()]),
            Err(e) if e.code().is_some_and(|code| untold.contains(code)) => {
                vec![true; columns.len()]
            }
            Err(e) => return Err(e).pg(),
        };
        let named = columns.iter().zip(held).filter(|(_, held)| *held);
        Ok(named
            .map(|(column, _)| Filled {
                column: (*column).clone(),
                value: None,
            })
            .collect())
    }

    /// Connect with no transport security (legacy path).
    pub fn connect(url: &str) -> Result<Self> {
        Self::connect_with_tls(url, None)
    }

    /// What `question` reads over the connection kept to `source`, or a new one, which is left for the next question.
    pub(crate) fn asked<T>(
        source: SourceLink<'_>,
        question: impl FnOnce(&mut Client) -> Result<T>,
    ) -> Result<T> {
        let mut src = seeded!(
            "cdc-question-on-a-connection-of-its-own",
            Self::connect_with_tls(source.url, source.tls),
            Self::lent(source)
        )?;
        let told = question(&mut src.client)?;
        source.kept.give(Box::new(src));
        Ok(told)
    }

    /// The connection kept to `source`, or a new one.
    pub(crate) fn lent(source: SourceLink<'_>) -> Result<Self> {
        match source.kept_as() {
            Some(src) => Ok(src),
            None => Self::connect_with_tls(source.url, source.tls),
        }
    }

    /// Connect honoring the user's [`TlsConfig`] through the shared dial, warning on a transaction pooler.
    pub fn connect_with_tls(url: &str, tls: Option<&TlsConfig>) -> Result<Self> {
        let mut client = connect_client(url, tls)?;
        let transaction_pooler = detect_pg_transaction_pooler(&mut client);
        if transaction_pooler {
            log::warn!(target: "rivet::source::postgres",
                "transaction-mode connection pooler detected (pgBouncer/Odyssey) — \
                 SET LOCAL tuning is transaction-scoped; \
                 LISTEN/NOTIFY and advisory locks are unavailable"
            );
        }
        Ok(Self {
            client,
            limits: StatementLimits::default(),
            transaction_pooler,
            database_of_login: names_no_database(url),
            tells_counters: None,
            read_untold: false,
        })
    }

    /// Whether the server has [`TELL_COUNTERS`] (PostgreSQL 15); an older one tells what a session read only when it ends or by a timer.
    fn tells_counters_on_request(&mut self) -> bool {
        let known = self.tells_counters.or_else(|| {
            publication::server_version_num(&mut self.client)
                .ok()
                .map(|v| v >= 150_000)
        });
        self.tells_counters = known;
        known.unwrap_or(false)
    }

    /// Run `read` in a transaction of its own under the limits, or as it is when there are none.
    fn within_limits<T>(&mut self, read: impl FnOnce(&mut Client) -> Result<T>) -> Result<T> {
        let limits = self.limits;
        if limits == StatementLimits::default() {
            return read(&mut self.client);
        }
        let mut guard = PgTxnGuard::begin_with(&mut self.client, &set_local_limits(limits)).pg()?;
        let out = read(guard.client_mut()).map_err(|e| timed_out(e, limits.statement_timeout_s))?;
        guard.commit().pg()?;
        Ok(out)
    }

    /// The text cells of `sql`'s first row, asked in one round trip under the lock limit and no statement limit.
    fn text_row(&mut self, sql: &str) -> Result<Vec<Option<String>>> {
        let limits = StatementLimits {
            statement_timeout_s: 0,
            ..self.limits
        };
        text_row_within(&mut self.client, limits, sql)
            .map_err(|e| anyhow::Error::met(&codes::SOURCE_QUERY_FAILED, &POSTGRES, e))
    }

    /// The first cell of `sql`'s first row, read in a transaction of its own under `statement_timeout_s` (0 = no limit).
    fn scalar_within(&mut self, sql: &str, statement_timeout_s: u64) -> Result<Option<String>> {
        let limits = StatementLimits {
            statement_timeout_s,
            ..self.limits
        };
        let rows = read_pinned_within(&mut self.client, limits, |client| {
            let probe = prepare_fresh(client, sql)?;
            client.query(&probe, &[])
        })
        .map_err(|e| {
            crate::source::StatementDurationTimeout::of_a_question(timed_out(
                anyhow::Error::met(&codes::SOURCE_QUERY_FAILED, &POSTGRES, e),
                statement_timeout_s,
            ))
        })?;
        let Some(row) = rows.first() else {
            return Ok(None);
        };
        if let Ok(Some(v)) = row.try_get::<_, Option<i64>>(0) {
            return Ok(Some(v.to_string()));
        }
        if let Ok(Some(v)) = row.try_get::<_, Option<i32>>(0) {
            return Ok(Some(v.to_string()));
        }
        if let Ok(Some(v)) = row.try_get::<_, Option<f64>>(0) {
            return Ok(Some(v.to_string()));
        }
        let small = if seeded!("unreadable-probe-read-as-no-rows", false, true) {
            row.try_get::<_, Option<i16>>(0)
        } else {
            Ok(None)
        };
        if let Ok(Some(v)) = small {
            return Ok(Some(v.to_string()));
        }
        if let Ok(Some(v)) = row.try_get::<_, Option<u32>>(0) {
            return Ok(Some(v.to_string()));
        }
        if let Ok(Some(v)) = row.try_get::<_, Option<chrono::NaiveDateTime>>(0) {
            return Ok(Some(v.format("%Y-%m-%d %H:%M:%S%.f").to_string()));
        }
        if let Ok(Some(v)) = row.try_get::<_, Option<chrono::NaiveDate>>(0) {
            return Ok(Some(v.format("%Y-%m-%d").to_string()));
        }
        if let Ok(Some(v)) = row.try_get::<_, Option<chrono::DateTime<chrono::Utc>>>(0) {
            return Ok(Some(v.format("%Y-%m-%d %H:%M:%S%.f+00").to_string()));
        }
        if let Ok(Some(v)) = row.try_get::<_, Option<uuid::Uuid>>(0) {
            return Ok(Some(v.to_string()));
        }
        if let Ok(Some(v)) = row.try_get::<_, Option<String>>(0) {
            return Ok(Some(v));
        }
        if matches!(
            row.try_get::<_, Option<arrow_convert::AnyAsString>>(0),
            Ok(None)
        ) {
            return Ok(None);
        }
        if seeded!("unreadable-probe-read-as-no-rows", true, false) {
            return Ok(None);
        }
        crate::rivet_bail!(
            crate::error::codes::SOURCE_PROBE_UNREADABLE,
            "{}",
            unreadable_probe(
                row.columns()
                    .first()
                    .map_or("unknown", |c| c.type_().name()),
                sql
            )
        )
    }
}

/// Prepare `sql` under a text no earlier call sent, so the description is the one this parse fixes.
pub(crate) fn prepare_fresh(
    client: &mut impl GenericClient,
    sql: &str,
) -> std::result::Result<postgres::Statement, postgres::Error> {
    use rand::RngExt;
    client.prepare(&fresh_text(
        sql,
        seeded!(
            "statement-described-by-another-read",
            0,
            rand::rng().random::<u64>()
        ),
    ))
}

/// `sql` followed by a comment carrying `nonce`.
fn fresh_text(sql: &str, nonce: u64) -> String {
    format!("{sql} /* rivet {nonce:016x} */")
}

/// The server's version and the settings a run records.
const SERVER_CONTEXT_SQL: &str = "SELECT version(), current_setting('statement_timeout'), \
     current_setting('idle_in_transaction_session_timeout'), current_setting('TimeZone'), \
     current_setting('max_connections')";

const SERVER_TEXT_SESSION: &str = "SET LOCAL datestyle = 'ISO, MDY'; SET LOCAL bytea_output = 'hex'; \
     SET LOCAL intervalstyle = 'postgres'; SET LOCAL extra_float_digits = 3; SET LOCAL TimeZone = 'UTC';";

/// Sample requested-checkpoint pressure, version-portably.
fn checkpoints_req_sql(has_checkpointer: bool) -> &'static str {
    if has_checkpointer {
        "SELECT num_requested FROM pg_stat_checkpointer"
    } else {
        "SELECT checkpoints_req FROM pg_stat_bgwriter"
    }
}

/// Read the requested-checkpoint counter off a LIVE server connection.
fn pg_sample_checkpoints_req(client: &mut impl GenericClient) -> Option<i64> {
    crate::error::best_effort(
        "postgres: clearing the statistics snapshot",
        client.execute("SELECT pg_stat_clear_snapshot()", &[]),
    );
    let has_checkpointer = client
        .query_one(
            "SELECT to_regclass('pg_catalog.pg_stat_checkpointer') IS NOT NULL",
            &[],
        )
        .ok()
        .and_then(|r| r.try_get::<_, bool>(0).ok())?;
    let sql = checkpoints_req_sql(has_checkpointer);
    client
        .query_one(sql, &[])
        .ok()
        .and_then(|r| r.try_get::<_, i64>(0).ok())
}

/// Probe `pg_class` and `pg_index` for the stats chunked-mode planning needs.
fn avg_row_bytes(row_estimate: i64, rel_size_bytes: i64) -> Option<i64> {
    (row_estimate > 0).then(|| rel_size_bytes / row_estimate)
}

/// The delivered type of every column of `query`, read from the server's description of the statement.
pub fn type_mappings_on(
    client: &mut Client,
    query: &str,
    column_overrides: &ColumnOverrides,
) -> Result<Vec<TypeMapping>> {
    let wrapped = format!("SELECT * FROM ({}) AS _rivet_type_probe LIMIT 0", query);
    let stmt = prepare_fresh(client, &wrapped).pg()?;
    let hints = match reads_a_whole_relation(query) {
        true => described_digits(stmt.columns()),
        false => pg_numeric_catalog_hints_opt(client, query),
    };
    mappings_of(stmt.columns(), column_overrides, hints.as_ref())
}

/// The delivered type of each of the described `columns`.
fn mappings_of(
    columns: &[postgres::Column],
    column_overrides: &ColumnOverrides,
    hints: Option<&HashMap<String, (u8, i8)>>,
) -> Result<Vec<TypeMapping>> {
    columns
        .iter()
        .map(|col| pg_column_mapping(col, column_overrides, hints))
        .collect()
}

/// The refusal the server gives a read of `query` when it starts, a missing `SELECT` right above all, which describing the statement does not ask; no row is read.
fn explain_read(client: &mut Client, query: &str) -> Result<()> {
    let sql = format!("EXPLAIN SELECT * FROM ({query}) AS _rivet_read_probe");
    prepare_fresh(client, &sql)
        .and_then(|probe| client.query(&probe, &[]))
        .map(|_| ())
        .pg()
}

/// Whether `column` of `query` may hold NULL.
pub(crate) fn column_nullable_on(
    client: &mut Client,
    query: &str,
    column: &str,
) -> Result<Answer<(), HoldsNull>> {
    nullable_through_views(client, query, column, rows_of_the_relation(query), 0)
}

/// Views a column is followed through before it is left unclaimed.
const VIEW_DEPTH: usize = 8;

/// [`column_nullable_on`] after `depth` views, `same_rows` when each read only the rows of the next: a view column is asked again of the view's own definition.
fn nullable_through_views(
    client: &mut Client,
    query: &str,
    column: &str,
    same_rows: bool,
    depth: usize,
) -> Result<Answer<(), HoldsNull>> {
    let wrapped = format!("SELECT * FROM ({}) AS _rivet_type_probe LIMIT 0", query);
    let stmt = prepare_fresh(client, &wrapped).pg()?;
    let Some(col) = column_named(stmt.columns(), |c| c.name(), column) else {
        return Ok(nullability(None));
    };
    let (Some(table), Some(attnum)) = (col.table_oid(), col.column_id()) else {
        return Ok(nullability(None));
    };
    let sql = format!("{ATTRIBUTE_SQL} a.attrelid = $1 AND a.attnum = $2");
    let Some(row) = client.query_opt(&sql, &[&table, &attnum]).pg()? else {
        return Ok(nullability(None));
    };
    let attribute = (0..4).map(|i| row.get(i)).collect();
    nullable_as_cataloged(client, attribute, same_rows, depth)
}

/// Whether each row of `query` is a row of the relation it names.
fn rows_of_the_relation(query: &str) -> bool {
    let read = crate::sql::shared_text(crate::sql::dialect::SqlEngine::Postgres, query);
    crate::sql::rows_of_one_relation(&read)
}

/// What the catalog holds of an attribute, as text: whether it is NOT NULL (nothing when it is declared and a table that inherits from this one, or a row older than the declaration, can hold NULL), the kind of its relation, its name, and the definition of a view.
const ATTRIBUTE_SQL: &str = "SELECT CASE WHEN NOT a.attnotnull OR NOT (c.relkind = 'r' AND c.relhassubclass OR EXISTS (\
     SELECT 1 FROM pg_constraint n WHERE n.conrelid = c.oid AND n.contype = 'n' \
     AND NOT n.convalidated AND a.attnum = ANY (n.conkey))) THEN a.attnotnull::pg_catalog.text END, c.relkind::pg_catalog.text, \
     a.attname::pg_catalog.text, CASE WHEN c.relkind = 'v' THEN pg_get_viewdef(c.oid) END \
     FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid WHERE";

/// [`ATTRIBUTE_SQL`] for `column` of the relation the regclass text `relation` names.
fn attribute_named_sql(relation: &str, column: &str) -> String {
    let quoted = |text: &str| text.replace('\'', "''");
    format!(
        "{ATTRIBUTE_SQL} a.attrelid = '{}'::pg_catalog.regclass AND a.attname = '{}' AND a.attnum > 0",
        quoted(relation),
        quoted(column)
    )
}

/// Whether the attribute an answer of [`ATTRIBUTE_SQL`] tells of may hold NULL, a view column followed through the view's definition; a NOT NULL of it holds for the query only when `same_rows`.
fn nullable_as_cataloged(
    client: &mut Client,
    attribute: Vec<Option<String>>,
    same_rows: bool,
    depth: usize,
) -> Result<Answer<(), HoldsNull>> {
    let Ok([Some(not_null), Some(kind), Some(name), definition]) =
        <[Option<String>; 4]>::try_from(attribute)
    else {
        return Ok(nullability(None));
    };
    if seeded!(
        "cursor-nullability-claimed-without-the-table-catalog",
        true,
        matches!(kind.as_str(), "r" | "p")
    ) {
        let declared = Some(declared_of(&not_null));
        return declared_nullability(declared, same_rows, || Ok(Some(true)));
    }
    let traced = seeded!(
        "cursor-nullability-not-traced-to-its-source-column",
        false,
        true
    );
    let Some(view) = view_to_follow(definition, traced, same_rows, depth) else {
        return Ok(nullability(None));
    };
    nullable_through_views(client, &view.sql, &name, view.same_rows, view.depth)
}

/// What a table whose `attnotnull`, as text, is `not_null` declares of the column.
fn declared_of(not_null: &str) -> Declared {
    Declared {
        nullable: not_null != "true",
        in_a_table: true,
    }
}

/// A view's own query, asked after the `depth - 1` views before it; `same_rows` when each of them and this one reads only the rows of the next.
#[derive(Debug, PartialEq)]
struct FollowedView {
    sql: String,
    same_rows: bool,
    depth: usize,
}

/// The view definition to ask again, when tracing is on and the `depth` already followed allows it.
fn view_to_follow(
    definition: Option<String>,
    traced: bool,
    same_rows: bool,
    depth: usize,
) -> Option<FollowedView> {
    let definition = definition.filter(|_| traced && depth < VIEW_DEPTH)?;
    let sql = definition.trim_end().trim_end_matches(';');
    Some(FollowedView {
        sql: sql.to_string(),
        same_rows: same_rows && rows_of_the_relation(sql),
        depth: depth + 1,
    })
}

/// The primary-key column when the key is one column of an integer type.
fn single_int_pk_of(pk_rows: &[(String, String)], qualified: &str) -> Option<String> {
    let [(col, pg_type)] = pk_rows else {
        return None;
    };
    if matches!(pg_type.as_str(), "int2" | "int4" | "int8") {
        return Some(col.clone());
    }
    log::debug!(target: "rivet::source::postgres",
        "introspect_pg_table: PK '{col}' on {qualified} has non-int type '{pg_type}' — skipping auto-resolve"
    );
    None
}

/// The one integer primary-key column of `table`, which an unset `chunk_column` resolves to.
pub(crate) fn single_int_pk_on(
    client: &mut Client,
    table: TableName<'_>,
) -> Result<Option<String>> {
    let pk_sql = format!(
        "SELECT a.attname::pg_catalog.text, t.typname::pg_catalog.text \
         FROM pg_index i \
         JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY({KEY_COLUMNS}) \
         JOIN pg_type t ON t.oid = a.atttypid \
         WHERE i.indrelid = {NAMED_RELATION} \
           AND i.indisprimary"
    );
    let pk_sql = seeded!(
        "pg-batch-catalog-casts-unqualified",
        pk_sql.replace("::pg_catalog.", "::"),
        pk_sql
    );
    let pk_rows = client.query(&pk_sql, &[&table.as_written()]).pg()?;
    let pk_pairs: Vec<(String, String)> = pk_rows.iter().map(|r| (r.get(0), r.get(1))).collect();
    Ok(single_int_pk_of(&pk_pairs, table.as_written()))
}

fn introspect_pg_on(
    client: &mut Client,
    table: TableName<'_>,
) -> Result<crate::source::TableIntrospection> {
    let table = &seeded!(
        "bare-table-name-read-in-a-fixed-schema",
        match table.as_written().contains('.') {
            true => table.to_string(),
            false => format!("public.{table}"),
        },
        table.to_string()
    );
    let (row_estimate, rel_size_bytes) = match client
        .query_opt(
            &format!(
                "SELECT c.reltuples::pg_catalog.int8, pg_relation_size(c.oid)::pg_catalog.int8 \
             FROM pg_class c WHERE c.oid = {NAMED_RELATION}"
            ),
            &[&table],
        )
        .pg()?
    {
        Some(row) => {
            let rt: i64 = row.try_get(0).unwrap_or(0);
            let sz: i64 = row.try_get(1).unwrap_or(0);
            (rt.max(0), sz.max(0))
        }
        None => (0, 0),
    };
    let avg_row_bytes = avg_row_bytes(row_estimate, rel_size_bytes);

    let single_int_pk = single_int_pk_on(client, TableName::written(table))?;

    let keyset_rows = client
        .query(
            &format!(
                "SELECT a.attname::pg_catalog.text, i.indisprimary \
             FROM pg_index i \
             JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0] \
             WHERE i.indrelid = {NAMED_RELATION} \
               AND i.indisunique AND i.indnkeyatts = 1 AND a.attnotnull \
               AND i.indpred IS NULL AND {KEY_HOLDS} \
               AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_constraint n \
                                WHERE n.conrelid = a.attrelid AND n.contype = 'n' \
                                  AND NOT n.convalidated AND a.attnum = ANY(n.conkey))"
            ),
            &[&table],
        )
        .pg()?;
    let keyset_columns: Vec<(String, bool)> = keyset_rows
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    let keyset_keys = crate::source::keyset_keys_primary_first(&keyset_columns);

    let int_columns: Vec<String> = client
        .query(
            &format!(
                "SELECT a.attname::pg_catalog.text FROM pg_attribute a \
                 JOIN pg_type t ON t.oid = a.atttypid \
                 WHERE a.attrelid = {NAMED_RELATION} \
                   AND a.attnum > 0 AND NOT a.attisdropped \
                   AND t.typname IN ('int2', 'int4', 'int8')"
            ),
            &[&table],
        )
        .pg()?
        .iter()
        .map(|r| r.get(0))
        .collect();

    Ok(crate::source::TableIntrospection {
        single_int_pk,
        keyset_keys,
        row_estimate,
        avg_row_bytes,
        int_columns,
        ..Default::default()
    })
}

/// The most rows one portion can ask for: the protocol counts them in 31 bits.
fn portion(rows: usize) -> i32 {
    if seeded!("pg-portal-read-without-a-row-limit", true, false) {
        return 0;
    }
    i32::try_from(rows).unwrap_or(i32::MAX)
}

/// What follows the first `end` in `text`; nothing when there is none.
fn after<'a>(text: &'a str, end: &str) -> &'a str {
    text.split_once(end).map_or("", |(_, rest)| rest)
}

/// What follows the `E'...'` string whose opening quote ends where `text` starts.
fn after_escaped_string(text: &str) -> &str {
    let mut escaped = false;
    let closes = |c: char| {
        let closes = c == '\'' && !escaped;
        escaped = c == '\\' && !escaped;
        closes
    };
    text.split_once(closes).map_or("", |(_, rest)| rest)
}

/// What follows the block comment, nested ones included, whose `/*` ends where `text` starts.
fn after_block_comment(text: &str) -> &str {
    let (mut rest, mut depth) = (text, 1);
    while depth > 0 && !rest.is_empty() {
        rest = if let Some(closed) = rest.strip_prefix("*/") {
            depth -= 1;
            closed
        } else if let Some(opened) = rest.strip_prefix("/*") {
            depth += 1;
            opened
        } else {
            rest.strip_prefix(['*', '/'])
                .unwrap_or_else(|| rest.trim_start_matches(|c| c != '*' && c != '/'))
        };
    }
    rest
}

/// What follows the dollar-quoted string whose first dollar ends where `text` starts, `None` when that dollar opens none.
fn after_dollar_string(text: &str) -> Option<&str> {
    let (tag, body) = text.split_once('$')?;
    let names = |c: char| c == '_' || c.is_alphanumeric();
    tag.chars()
        .all(names)
        .then(|| after(body, &format!("${tag}$")))
}

/// `sql` up to the semicolon that ends it, or all of it when more than comments follow, which the server refuses.
fn one_statement(sql: &str) -> &str {
    let (mut rest, mut before, mut tail) = (sql, ' ', None);
    while let Some(c) = rest.chars().next() {
        let next = rest.strip_prefix(c).unwrap_or("");
        rest = if c == ';' {
            tail = tail.or(Some(rest));
            next
        } else if let Some(comment) = rest.strip_prefix("--") {
            after(comment, "\n")
        } else if let Some(comment) = rest.strip_prefix("/*") {
            after_block_comment(comment)
        } else if tail.is_some() && !c.is_ascii_whitespace() {
            return sql;
        } else {
            match c {
                '\'' if before.eq_ignore_ascii_case(&'e') => after_escaped_string(next),
                '\'' => after(next, "'"),
                '"' => after(next, "\""),
                '$' => after_dollar_string(next).unwrap_or(next),
                _ => next,
            }
        };
        before = c;
    }
    tail.and_then(|tail| sql.strip_suffix(tail)).unwrap_or(sql)
}

/// `sql` under a row limit the planner cannot see, so it plans for the first rows as it does for a cursor and does not sort where an index gives the order.
fn read_in_portions(sql: &str) -> String {
    if seeded!("pg-portal-planned-for-every-row", true, false) {
        return sql.to_owned();
    }
    format!("SELECT * FROM ({sql}\n) AS _rivet_read LIMIT (SELECT NULL::pg_catalog.int8)")
}

/// No parallel plan: a portal read in portions runs one without its workers.
const NO_PARALLEL_PLAN: &str = "; SET LOCAL max_parallel_workers_per_gather = 0";

/// Prepare the read, over its text projection when a column has no Rivet mapping: the statement to run and the one that describes the columns.
fn prepare_read(
    txn: &mut Transaction<'_>,
    built_sql: &str,
    request: &crate::source::ExportRequest<'_>,
    digits: Digits,
) -> Result<(postgres::Statement, postgres::Statement, NumericDigits)> {
    let one = one_statement(built_sql);
    let described = prepare_fresh(txn, &read_in_portions(one)).pg()?;
    let hints = match digits {
        Digits::Described => described_digits(described.columns()),
        Digits::Asked(hints) => hints,
    };
    let numeric_hints = hints.as_ref();
    request.tell(
        &|declared| mappings_of(described.columns(), declared, numeric_hints),
        Some(crate::source::Finer::default()),
    )?;
    let columns = pg_text_columns(
        described.columns().iter().map(|c| (c.name(), c.type_())),
        request.column_overrides,
        numeric_hints,
    );
    let Some(text_sql) = pg_server_text_query(one, &columns) else {
        return Ok((described.clone(), described, hints));
    };
    txn.batch_execute(SERVER_TEXT_SESSION).pg()?;
    let read = prepare_fresh(txn, &read_in_portions(&text_sql)).pg()?;
    Ok((read, described, hints))
}

/// Where the rows of a read go: decoded under one schema, declared to the sink before the first batch.
struct Batches<'a> {
    columns: Vec<(String, Type)>,
    declare: &'a dyn Fn() -> Result<SchemaRef>,
    schema: Option<SchemaRef>,
    max_value_bytes: Option<usize>,
    portion: FirstBatch,
    sink: &'a mut dyn crate::source::BatchSink,
}

impl Batches<'_> {
    /// Hands the rows held to the sink as one batch and counts it in the portion; no rows are no batch.
    fn emit(&mut self, held: &mut Held<postgres::Row>) -> Result<()> {
        if held.rows().is_empty() {
            return Ok(());
        }
        let schema = match &self.schema {
            Some(schema) => schema.clone(),
            None => {
                let schema = (self.declare)()?;
                self.sink.on_schema(schema.clone())?;
                self.schema.insert(schema).clone()
            }
        };
        let batch =
            rows_to_record_batch_typed(&schema, &self.columns, held.rows(), self.max_value_bytes)?;
        held.clear();
        self.portion = self.portion.and(FirstBatch::of(&batch));
        self.sink.on_batch(&batch)
    }
}

/// Run the full export transaction against an open Postgres client: one portal, read a portion at a time, so the server holds no fetched rows; `asked` counts the rows asked for.
fn pg_run_export(
    client: &mut Client,
    built_sql: &str,
    request: &crate::source::ExportRequest<'_>,
    sink: &mut dyn crate::source::BatchSink,
    digits: Digits,
    asked: &mut usize,
) -> Result<(usize, bool)> {
    let (tuning, column_overrides) = (request.tuning, request.column_overrides);
    let mut txn = client.transaction().pg()?;
    txn.batch_execute(&format!(
        "{TXN_FORMATS}{}{NO_PARALLEL_PLAN}{}",
        unchecked_text(),
        set_local_limits(tuning.limits())
    ))
    .pg()?;

    let mut ctl = AdaptiveBatchController::new(tuning, tuning.batch_size);
    ctl.seed_pressure(if tuning.adaptive {
        pg_sample_checkpoints_req(&mut txn).map(count_u64)
    } else {
        None
    });
    let mut total_rows: usize = 0;
    let cap = CapRule::for_engine(SqlEngine::Postgres, Some(tuning.batch_budget_mb()));
    let mut held = Held::default();

    let (read, described, numeric_hints) = prepare_read(&mut txn, built_sql, request, digits)?;
    let numeric_hints = numeric_hints.as_ref();
    let mut out = Batches {
        columns: read
            .columns()
            .iter()
            .map(|c| (c.name().to_string(), c.type_().clone()))
            .collect(),
        declare: &|| {
            pg_columns_to_schema(described.columns(), column_overrides, numeric_hints).map(Arc::new)
        },
        schema: None,
        max_value_bytes: tuning.max_value_bytes(),
        portion: FirstBatch::default(),
        sink,
    };
    let portal = txn.bind(&read, &[]).pg()?;
    let mut first_portion_done = false;
    loop {
        let requested = ctl.target();
        *asked += requested;
        let mut portion_rows = 0;
        let mut rows = txn.query_portal_raw(&portal, portion(requested)).pg()?;
        while let Some(row) = rows.next().pg()? {
            portion_rows += 1;
            let bytes = row.raw_size_bytes();
            if held.takes(row, bytes, usize::MAX) {
                out.emit(&mut held)?;
            }
        }
        drop(rows);
        if !first_portion_done {
            first_portion_done = true;
            crate::test_hook::maybe_pause_at("pg_after_snapshot_open");
        }
        out.emit(&mut held)?;
        ctl.refit(std::mem::take(&mut out.portion), &cap);
        total_rows += portion_rows;

        if let Some((new, under_pressure)) =
            ctl.after_batch(|| pg_sample_checkpoints_req(&mut txn).map(count_u64))
        {
            log::info!(target: "rivet::source::postgres",
                "adaptive batch size → {} ({})",
                new,
                if under_pressure {
                    "pressure"
                } else {
                    "recovery"
                }
            );
        }

        log::info!(target: "rivet::source::postgres", "fetched {} rows so far...", total_rows);

        if is_last_portion(portion_rows, requested) {
            break;
        }
        ctl.throttle(portion_rows);
    }

    let had_schema = out.schema.is_some();
    drop(portal);
    txn.commit().pg()?;
    Ok((total_rows, had_schema))
}

impl Catalog for PostgresSource {
    fn type_mappings(
        &mut self,
        query: &crate::sql::Statement,
        column_overrides: &ColumnOverrides,
    ) -> Result<Vec<TypeMapping>> {
        self.within_limits(|client| type_mappings_on(client, query, column_overrides))
    }

    fn statement_mappings(
        &mut self,
        query: &crate::sql::Statement,
        column_overrides: &ColumnOverrides,
    ) -> Result<Vec<crate::types::TypeMapping>> {
        self.type_mappings(query, column_overrides)
    }

    fn primary_key(&mut self, table: TableName<'_>) -> Result<Option<Vec<String>>> {
        let row = self.text_row(&primary_key_sql(table))?;
        Ok(crate::source::split_key_list(
            row.into_iter().next().flatten(),
        ))
    }

    fn readable_columns(&mut self, table: TableName<'_>) -> Result<Option<ReadableColumns>> {
        column_grants::readable_columns(&mut self.client, table.as_written())
            .map(|(_, _, r)| r)
            .map(Some)
    }

    fn column_nullable(
        &mut self,
        query: &crate::sql::Statement,
        column: &str,
    ) -> Result<Answer<(), HoldsNull>> {
        let Some(relation) = whole_relation(query) else {
            return self.within_limits(|client| column_nullable_on(client, query, column));
        };
        let attribute = self.text_row(&attribute_named_sql(&relation, column))?;
        nullable_as_cataloged(&mut self.client, attribute, true, 0)
    }

    fn finer_than_microsecond_columns(&mut self, _table: TableName<'_>) -> Result<Vec<String>> {
        Ok(Vec::new())
    }

    fn finer_than_microsecond_in_query(
        &mut self,
        _query: &crate::sql::Statement,
    ) -> Result<Vec<String>> {
        Ok(Vec::new())
    }

    fn refuse_read(
        &mut self,
        query: &crate::sql::Statement,
        _cursor: Option<&crate::source::cursor_plan::IncrementalCursorPlan>,
    ) -> Result<()> {
        self.within_limits(|client| explain_read(client, query))
    }

    fn native_column_types(&mut self, _table: TableName<'_>) -> Result<Vec<(String, String)>> {
        Ok(Vec::new())
    }

    fn filled_without_a_change(
        &mut self,
        table: TableName<'_>,
        added: &[String],
        _under_grants: bool,
        since: Since<'_>,
    ) -> Result<Vec<Filled>> {
        let sql = filled_without_a_change_sql(table);
        let json: Option<String> = read_pinned_within(&mut self.client, self.limits, |client| {
            client.batch_execute(SERVER_TEXT_SESSION)?;
            let asked = prepare_fresh(client, &sql)?;
            client.query_one(&asked, &[])?.try_get(0)
        })
        .pg()?;
        let mut filled = match json {
            Some(json) => cdc::cell::held_defaults(&json)?,
            None => Vec::new(),
        };
        filled.retain(|f| added.contains(&f.column));
        if since.rewritten {
            let untold = |c: &&String| !filled.iter().any(|f| f.column == **c);
            let untold: Vec<&String> = added.iter().filter(untold).collect();
            filled.extend(self.held_in_rows(table, &untold)?);
        }
        Ok(filled)
    }

    fn held_by_older_rows(
        &mut self,
        table: TableName<'_>,
        added: &[String],
    ) -> Result<Vec<crate::source::catalog::Filled>> {
        self.filled_without_a_change(table, added, false, Since::default())
    }

    fn column_marks(
        &mut self,
        table: TableName<'_>,
    ) -> Result<Vec<crate::source::catalog::ColumnMark>> {
        let rows = read_pinned_within(&mut self.client, self.limits, |client| {
            client.query_typed(&column_marks_sql(table), &[])
        })
        .pg()?;
        rows.iter().map(|row| mark_of(row, 0)).collect()
    }

    fn captured_relations(
        &mut self,
        captured: &[String],
    ) -> Result<Vec<Option<Vec<crate::sql::NamePart>>>> {
        let exact = |name: String| crate::sql::NamePart { name, quoted: true };
        let mut names = table_names::TableNames::quiet_of(&mut self.client, captured);
        captured
            .iter()
            .map(|cfg| {
                let elected = names.of(&mut self.client, cfg)?.elected.clone();
                Ok(elected.map(|(schema, table)| vec![exact(schema), exact(table)]))
            })
            .collect()
    }

    fn schemas_of(
        &mut self,
        relations: &[Vec<crate::sql::NamePart>],
    ) -> Result<Vec<Option<crate::sql::FoundRelation>>> {
        let Some(sql) = schemas_of_sql(relations, self.database_of_login) else {
            return Ok(Vec::new());
        };
        let found = self
            .text_row(&sql)?
            .into_iter()
            .next()
            .flatten()
            .unwrap_or_default();
        Ok(crate::sql::answers_of(&found))
    }

    fn captured_facts(
        &mut self,
        tables: &[crate::source::catalog::CapturedTable],
    ) -> Result<Vec<Option<crate::source::catalog::CapturedFacts>>> {
        let read = self.within_limits(|client| captured_facts::read(client, tables))?;
        let told = tables.iter().zip(read);
        told.map(|(table, told)| {
            let Some((mut facts, hints)) = told else {
                return Ok(None);
            };
            if facts.mappings.is_none() {
                let mappings =
                    self.within_limits(|client| captured_facts::described(client, table, &hints))?;
                facts.mappings = Some(mappings);
            }
            Ok(Some(facts))
        })
        .collect()
    }
}

impl crate::source::Source for PostgresSource {
    fn pin_incarnation(&mut self, _collection: &str, _incarnation: &str) {}

    fn key_sampler(&mut self) -> Option<&mut dyn crate::source::KeySampler> {
        None
    }

    fn refuse_unstreamable(&mut self, _table: TableName<'_>) -> Result<()> {
        Ok(())
    }

    fn types(&self) -> &'static dyn crate::types::EngineTypes {
        &PostgresEngine
    }

    fn catalog(&mut self) -> &mut dyn Catalog {
        self
    }

    fn introspect_for_chunking(
        &mut self,
        qualified_table: TableName<'_>,
    ) -> Result<crate::source::TableIntrospection> {
        self.within_limits(|client| introspect_pg_on(client, qualified_table))
    }

    fn export(
        &mut self,
        request: &crate::source::ExportRequest<'_>,
        sink: &mut dyn crate::source::BatchSink,
    ) -> Result<()> {
        let built: BuiltQuery =
            build_export_query(request, crate::sql::dialect::SqlEngine::Postgres)?;
        debug_assert!(
            built.cursor_param.is_none(),
            "Postgres path inlines cursor values as E'…' literals — binding is unused"
        );
        log::debug!(target: "rivet::source::postgres",
            "executing query (connection={}): {}",
            if self.transaction_pooler {
                "transaction-pooler"
            } else {
                "direct"
            },
            built.sql
        );

        let hint_query = request.catalog_hint_query.unwrap_or(request.query);
        let digits = match reads_a_whole_relation(hint_query) {
            true => Digits::Described,
            false => Digits::Asked(pg_numeric_catalog_hints_opt(&mut self.client, hint_query)),
        };
        self.read_untold = true;

        let mut asked = 0;
        let (total_rows, had_schema) = pg_run_export(
            &mut self.client,
            &built.sql,
            request,
            sink,
            digits,
            &mut asked,
        )
        .map_err(|e| {
            let (sql, limits) = (one_statement(&built.sql), request.tuning.limits());
            broken_text::named(&mut self.client, sql, limits, asked, e)
        })
        .map_err(|e| timed_out(e, request.tuning.statement_timeout_s))?;

        if empty_result_needs_schema(had_schema) {
            sink.on_schema(Arc::new(Schema::empty()))?;
        }

        log::info!(target: "rivet::source::postgres", "total: {} rows", total_rows);
        Ok(())
    }

    fn limit_statements(&mut self, limits: StatementLimits) -> Result<()> {
        self.limits = limits;
        Ok(())
    }

    fn renew(&mut self, ask: bool) -> bool {
        self.limits = StatementLimits::default();
        if self.tells_counters_on_request() && (ask || self.read_untold) {
            self.read_untold = self.client.simple_query(TELL_COUNTERS).is_err();
        }
        self.tells_counters_on_request() && !self.read_untold
    }

    fn replication_slot_exists(&mut self, slot: &str) -> Result<bool> {
        cdc::slot::slot_exists_on(&mut self.client, slot)
    }

    fn query_scalar(&mut self, sql: &crate::sql::Statement) -> Result<Option<String>> {
        self.scalar_within(sql, self.limits.question_timeout_s)
    }

    fn query_scalar_within(
        &mut self,
        sql: &crate::sql::Statement,
        statement_timeout_s: u64,
    ) -> Result<Option<String>> {
        self.scalar_within(sql, statement_timeout_s)
    }

    /// Snapshot the source-harm counters from `pg_stat_database` for the current database.
    fn harm_counters(&mut self) -> Option<Vec<(String, i64)>> {
        let answer = self
            .client
            .simple_query(&format!("{DATABASE_COUNTERS_SQL}; {SLOT_COUNTERS_SQL}"))
            .or_else(|_| self.client.simple_query(DATABASE_COUNTERS_SQL))
            .ok()?;
        Some(counters_of(&answer))
    }

    /// Governor pressure proxy: `checkpoints_req` — WAL volume forcing checkpoints.
    fn sample_governor_pressure(&mut self) -> Option<u64> {
        pg_sample_checkpoints_req(&mut self.client).map(count_u64)
    }

    fn server_context(&mut self) -> Option<String> {
        let mut told = self
            .text_row(SERVER_CONTEXT_SQL)
            .unwrap_or_default()
            .into_iter();
        let mut next = || told.next().flatten();
        let (version, stmt_timeout, idle_timeout, time_zone, max_conns) =
            (next(), next(), next(), next(), next());
        Some(
            serde_json::json!({
                "engine": "postgres",
                "version": version,
                "statement_timeout": stmt_timeout,
                "idle_in_transaction_session_timeout": idle_timeout,
                "time_zone": time_zone,
                "max_connections": max_conns,
            })
            .to_string(),
        )
    }
}

/// The precision and scale of each NUMERIC column that has them.
type NumericDigits = Option<HashMap<String, (u8, i8)>>;

/// Where an export has the digits of its NUMERIC columns from.
enum Digits {
    /// The description of a read of a whole relation, which carries what the catalog holds.
    Described,
    /// The catalog, asked by the relation the query names.
    Asked(NumericDigits),
}

/// The relation of a `query` that is `SELECT * FROM <relation>` and nothing more, so its columns are the relation's own.
fn whole_relation(query: &str) -> Option<String> {
    let from = query.trim().strip_prefix("SELECT * FROM ")?.trim();
    try_parse_pg_simple_from_regclass_literal(query).filter(|relation| relation == from)
}

/// Whether [`whole_relation`] finds one.
fn reads_a_whole_relation(query: &str) -> bool {
    whole_relation(query).is_some()
}

/// The digits a statement's description tells for its NUMERIC columns.
fn described_digits(columns: &[postgres::Column]) -> NumericDigits {
    let told: HashMap<_, _> = columns
        .iter()
        .filter(|c| *c.type_() == Type::NUMERIC)
        .filter_map(|c| Some((c.name().to_string(), digits_of_modifier(c.type_modifier())?)))
        .collect();
    (!told.is_empty()).then_some(told)
}

/// The precision and scale packed in a NUMERIC type modifier, as `numeric.h` packs them.
fn digits_of_modifier(modifier: i32) -> Option<(u8, i8)> {
    let packed = modifier.checked_sub(4).filter(|m| *m >= 0)?;
    let scale = ((packed & 0x7ff) ^ 1024) - 1024;
    catalog_numeric_to_decimal_params((packed >> 16) & 0xffff, scale)
}

/// What the harm record keeps of the database's counters.
const DATABASE_COUNTERS_SQL: &str = "SELECT blks_read, blks_hit, tup_returned, tup_fetched, \
     temp_files, deadlocks, temp_bytes FROM pg_stat_database WHERE datname = current_database()";

/// What it keeps of the replication slots' counters, which a server has since PostgreSQL 14.
const SLOT_COUNTERS_SQL: &str = "SELECT COALESCE(SUM(spill_txns), 0), COALESCE(SUM(spill_bytes), 0), \
     COALESCE(SUM(total_bytes), 0) FROM pg_stat_replication_slots";

/// The names of the counters, in the order the two questions answer them.
const COUNTER_NAMES: [&str; 10] = [
    "pg_blks_read",
    "pg_blks_hit",
    "pg_tup_returned",
    "pg_tup_fetched",
    "pg_temp_files",
    "pg_deadlocks",
    crate::source::PG_TEMP_BYTES_KEY,
    "pg_slot_spill_txns",
    "pg_slot_spill_bytes",
    "pg_slot_decoded_bytes",
];

/// The counters in the rows of `answer`, by name.
fn counters_of(answer: &[postgres::SimpleQueryMessage]) -> Vec<(String, i64)> {
    let cells = text_rows(answer).flatten();
    COUNTER_NAMES
        .iter()
        .zip(cells)
        .filter_map(|(name, value)| Some(((*name).to_string(), value?.parse().ok()?)))
        .collect()
}

/// When the query is a single-table `SELECT … FROM rel` (no joins, no subquery in `FROM`), PostgreSQL result metadata does not carry `NUMERIC` typmod.
fn pg_numeric_catalog_hints_opt(
    client: &mut Client,
    query: &str,
) -> Option<HashMap<String, (u8, i8)>> {
    match pg_fetch_numeric_catalog_hints(client, query) {
        Ok(m) => m,
        Err(e) => {
            log::warn!(target: "rivet::source::postgres",
                "PG numeric catalog lookup failed — NUMERIC columns will require explicit `columns:` overrides: {e}"
            );
            None
        }
    }
}

fn pg_fetch_numeric_catalog_hints(
    client: &mut Client,
    query: &str,
) -> crate::error::Result<Option<HashMap<String, (u8, i8)>>> {
    let Some(regclass_lit) = try_parse_pg_simple_from_regclass_literal(query) else {
        return Ok(None);
    };
    let locate_sql = format!(
        "SELECT n.nspname::pg_catalog.text, c.relname::pg_catalog.text \
         FROM pg_catalog.pg_class c \
         JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
         WHERE c.oid = {NAMED_RELATION}"
    );
    let row_opt = match client.query_opt(&locate_sql, &[&regclass_lit]) {
        Ok(r) => r,
        Err(e) => {
            log::warn!(target: "rivet::source::postgres", "PG numeric catalog: '{regclass_lit}' regclass lookup failed: {e}");
            return Ok(None);
        }
    };
    let Some(row) = row_opt else {
        return Ok(None);
    };
    let schema: String = row.get(0);
    let table: String = row.get(1);
    let rows = client.query(
        "SELECT column_name::pg_catalog.text, data_type::pg_catalog.text, numeric_precision, numeric_scale \
             FROM information_schema.columns \
             WHERE table_schema = $1 AND table_name = $2 \
             ORDER BY ordinal_position",
        &[&schema, &table],
    ).pg()?;

    let columns: Vec<(String, String, Option<i32>, Option<i32>)> = rows
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2), r.get(3)))
        .collect();
    let map = numeric_hints_of(&columns);
    if let Some(found) = &map {
        log::debug!(target: "rivet::source::postgres",
            "PG numeric catalog: resolved {} DECIMAL/NUMERIC column(s) for relation {regclass_lit}",
            found.len(),
        );
    }
    Ok(map)
}

/// The DECIMAL parameters of each numeric column in `(name, data_type, precision, scale)` rows, or none when no column has them.
fn numeric_hints_of(
    columns: &[(String, String, Option<i32>, Option<i32>)],
) -> Option<HashMap<String, (u8, i8)>> {
    let mut map = HashMap::new();
    for (col, dt, p, s) in columns {
        if is_pg_numeric_information_type(dt)
            && let (Some(p), Some(s)) = (p, s)
            && let Some(pair) = catalog_numeric_to_decimal_params(*p, *s)
        {
            map.insert(col.clone(), pair);
        }
    }
    if map.is_empty() { None } else { Some(map) }
}

fn is_pg_numeric_information_type(dt: &str) -> bool {
    let d = dt.trim().to_ascii_lowercase();
    matches!(d.as_str(), "numeric" | "decimal")
        || d.starts_with("numeric(")
        || d.starts_with("decimal(")
}

/// Match Rivet YAML `decimal(p,s)` / Arrow limits (same bound as overrides).
fn catalog_numeric_to_decimal_params(precision: i32, scale: i32) -> Option<(u8, i8)> {
    if !(1..=76).contains(&precision) || scale > precision {
        return None;
    }
    Some((u8::try_from(precision).ok()?, i8::try_from(scale).ok()?))
}

/// A portion of fewer rows than asked for is the last one of its read.
fn is_last_portion(row_count: usize, requested: usize) -> bool {
    row_count < requested
}

/// The refusal for a non-NULL probe value of a type `query_scalar` has no reader for.
fn unreadable_probe(pg_type: &str, sql: &str) -> String {
    format!(
        "postgres: cannot read a planner probe's `{pg_type}` value. rivet reads a probe as an \
         integer (int2, int4, int8, oid), float8, a string, a date, a timestamp or a uuid, and \
         never takes another type for \"no rows\". Chunk, page or partition this export on a \
         column of one of those types, remove `parallel:` from a keyset export, or use \
         `mode: full`. Probe: {sql}"
    )
}

/// True when the read delivered no schema, so the sink is handed an empty one.
fn empty_result_needs_schema(had_schema: bool) -> bool {
    !had_schema
}

#[cfg(test)]
mod tests {
    use crate::connect::postgres::wire_recorder::{
        Answer, BEGIN_PINNED, Script, answering_server, sent,
    };
    use crate::source::Source as _;
    use crate::source::postgres;

    /// The driver, which parses the URL itself, reads a portless bracketed host and a percent-encoded database.
    #[test]
    fn the_driver_reads_a_portless_bracketed_host_and_an_encoded_database() {
        let read: ::postgres::Config = "postgresql://u:p@[::1]/Sales%20DB".parse().unwrap();
        assert_eq!(read.get_dbname(), Some("Sales DB"));
        assert_eq!(read.get_ports(), &[5432]);
        assert_eq!(format!("{:?}", read.get_hosts()), "[Tcp(\"::1\")]");
    }

    /// A read of a whole relation has its digits from its own description; a query that names columns keeps asking the catalog by their names.
    #[test]
    fn only_a_read_of_a_whole_relation_is_described_by_its_header() {
        for (query, whole) in [
            ("SELECT * FROM public.orders", true),
            ("SELECT * FROM \"My T\"", true),
            ("SELECT id, amount FROM public.orders", false),
            ("SELECT * FROM public.orders WHERE id > 1", false),
            ("SELECT * FROM a JOIN b USING (id)", false),
            ("SELECT * FROM (SELECT * FROM a) x", false),
            ("SELECT *, amount * 2 AS amount FROM a", false),
        ] {
            assert_eq!(postgres::reads_a_whole_relation(query), whole, "{query}");
        }
    }

    /// A NUMERIC modifier unpacks to what the catalog tells: none without digits, a negative scale kept, none past the limits.
    #[test]
    fn a_numeric_modifier_unpacks_to_the_declared_digits() {
        let packed = |p: i32, s: i32| ((p << 16) | (s & 0x7ff)) + 4;
        assert_eq!(postgres::digits_of_modifier(-1), None);
        assert_eq!(postgres::digits_of_modifier(packed(12, 3)), Some((12, 3)));
        assert_eq!(postgres::digits_of_modifier(packed(5, -2)), Some((5, -2)));
        assert_eq!(postgres::digits_of_modifier(packed(76, 0)), Some((76, 0)));
        assert_eq!(postgres::digits_of_modifier(packed(77, 0)), None);
        assert_eq!(postgres::digits_of_modifier(packed(3, 5)), None);
    }

    /// A read is refused ahead by the server's own answer to `EXPLAIN` over the wrapped query, and passes when it plans.
    #[test]
    fn a_read_the_server_refuses_to_start_is_refused_by_explain() {
        let ask = |answer| {
            let (url, queries) = answering_server(answer);
            let mut client = crate::connect::postgres::connect_client(&url, None).unwrap();
            let out = postgres::explain_read(&mut client, "SELECT id FROM orders");
            drop(client);
            (out, sent(queries))
        };
        let (denied, saw) = ask(Answer::Error("42501"));
        assert_eq!(
            crate::error::error_code(&denied.unwrap_err()),
            Some("RIVET_SOURCE_QUERY_FAILED")
        );
        assert_eq!(saw.len(), 1, "{saw:?}");
        assert!(
            saw[0]
                .starts_with("EXPLAIN SELECT * FROM (SELECT id FROM orders) AS _rivet_read_probe"),
            "{saw:?}"
        );
        ask(Answer::Rows(1, vec![vec![Some("Seq Scan")]]))
            .0
            .unwrap();
    }

    /// A server that does not answer is not a standby.
    #[test]
    fn a_server_that_does_not_answer_is_not_in_recovery() {
        assert!(!crate::source::postgres::pg_in_recovery(
            "postgresql://rivet:rivet@127.0.0.1:1/rivet",
            None
        ));
    }

    /// What `read` returns from a server that refuses every prepared statement with `sqlstate`, and what it was sent after the dial.
    fn refused<T>(
        sqlstate: &'static str,
        read: impl FnOnce(&mut postgres::PostgresSource) -> crate::error::Result<T>,
    ) -> (bool, Vec<String>) {
        let (url, queries) = answering_server(Answer::Error(sqlstate));
        let mut source = postgres::PostgresSource::connect(&url).unwrap();
        source.limits.lock_timeout_s = 2;
        let e = read(&mut source)
            .err()
            .expect("the server refuses the read");
        let typed = e.is::<crate::source::StatementDurationTimeout>();
        drop(source);
        let sent = sent(queries);
        let begun = sent.iter().position(|q| q.starts_with("BEGIN"));
        (typed, begun.map_or(Vec::new(), |at| sent[at..].to_vec()))
    }

    /// The key and the server's settings are asked without the export's statement limit, which the record of the settings would name as the server's own.
    #[test]
    fn a_catalog_question_is_not_asked_under_the_statement_limit_of_the_export() {
        use crate::source::Source;
        use crate::source::catalog::Catalog;
        let (url, queries) = answering_server(Answer::Rows(
            5,
            vec![vec![Some("16"), Some("0"), None, None, None]],
        ));
        let mut source = postgres::PostgresSource::connect(&url).unwrap();
        source.limits = crate::tuning::StatementLimits {
            statement_timeout_s: 7,
            lock_timeout_s: 2,
            ..Default::default()
        };
        let context = source.server_context().unwrap();
        assert!(
            context.contains("\"version\":\"16\",\"statement_timeout\":\"0\""),
            "{context}"
        );
        let table = crate::sql::TableName::written("t");
        assert_eq!(source.primary_key(table).unwrap(), Some(vec!["16".into()]));
        drop(source);
        let asked: Vec<_> = sent(queries)
            .into_iter()
            .filter(|q| q.starts_with("BEGIN"))
            .collect();
        assert_eq!(asked.len(), 2, "{asked:?}");
        for question in asked {
            assert!(question.contains("lock_timeout = '2s'"), "{question}");
            assert!(
                !question.contains("SET LOCAL statement_timeout"),
                "{question}"
            );
        }
    }

    /// A counter is recorded under the name of its place, and one the server does not tell is left out.
    #[test]
    fn counters_are_named_by_their_place_and_an_untold_one_is_left_out() {
        use crate::source::Source;
        let (url, _queries) = answering_server(Answer::Rows(
            10,
            vec![(0..10).map(|i| (i != 2).then_some("5")).collect()],
        ));
        let mut source = postgres::PostgresSource::connect(&url).unwrap();
        let told = source.harm_counters().unwrap();
        assert_eq!(told.first(), Some(&("pg_blks_read".to_string(), 5)));
        assert_eq!(told.last(), Some(&("pg_slot_decoded_bytes".to_string(), 5)));
        assert_eq!(told.len(), 9, "{told:?}");
        assert!(told.iter().all(|(name, _)| name != "pg_tup_returned"));
    }

    /// A cancelled read is the typed timeout only when it ran under a statement limit, and any other refusal keeps its own error.
    #[test]
    fn a_cancelled_read_is_a_timeout_only_under_a_limit_of_its_own() {
        for (sqlstate, seconds, timeout, set) in [
            ("57014", 5, true, "; SET LOCAL statement_timeout = '5s'"),
            ("57014", 0, false, ""),
            ("25P02", 5, true, "; SET LOCAL statement_timeout = '5s'"),
            ("25P02", 0, false, ""),
            ("42P01", 5, false, "; SET LOCAL statement_timeout = '5s'"),
        ] {
            let (typed, sent) = refused(sqlstate, |s| s.scalar_within("SELECT 1", seconds));
            assert_eq!(typed, timeout, "{sqlstate} under {seconds} s");
            let begin = format!("{BEGIN_PINNED}{set}; SET LOCAL lock_timeout = '2s'");
            assert_eq!(sent.first(), Some(&begin));
        }
    }

    /// A statement the server cancels right after it confirmed the start leaves an aborted transaction: that is the typed timeout under a statement limit, and the server's own error without one.
    #[test]
    fn a_read_cancelled_between_its_start_and_its_first_rows_is_a_timeout() {
        for (seconds, timeout) in [(5, true), (0, false)] {
            let (url, _queries) = answering_server(Answer::CancelledAfterBind(Script {
                statement: "SELECT id FROM t",
                params: vec![],
                columns: vec![20],
                rows: vec![],
            }));
            let mut client = crate::source::postgres::connect_client(&url, None).unwrap();
            let cfg = crate::tuning::TuningConfig {
                statement_timeout_s: Some(seconds),
                ..Default::default()
            };
            let e = postgres::pg_run_export(
                &mut client,
                "SELECT id FROM t",
                &crate::source::ExportRequest::unwrapped(
                    &crate::sql::Statement::in_test("SELECT id FROM t"),
                    &crate::tuning::SourceTuning::from_config(Some(&cfg)),
                    &crate::types::ColumnOverrides::new(),
                ),
                &mut Seen::default(),
                postgres::Digits::Asked(None),
                &mut 0,
            )
            .map_err(|e| postgres::timed_out(e, seconds))
            .unwrap_err();
            let typed = e.is::<crate::source::StatementDurationTimeout>();
            assert_eq!(typed, timeout, "{seconds} s: {e:#}");
        }
    }

    /// The introspection reads under the limits of the export, and with none as it is.
    #[test]
    fn an_introspection_reads_in_a_transaction_only_under_limits() {
        let table = crate::sql::TableName::written("t");
        let (_, sent) = refused("42P01", |s| s.introspect_for_chunking(table));
        let begin = format!("{BEGIN_PINNED}; SET LOCAL lock_timeout = '2s'");
        assert_eq!(sent.first(), Some(&begin));
        let (_, sent) = refused("42P01", |s| {
            s.limits = crate::tuning::StatementLimits::default();
            s.introspect_for_chunking(table)
        });
        assert!(sent.is_empty(), "{sent:?}");
    }

    /// The recorded `statement_timeout` is the server's own: the context is read under the lock limit of the export and never under its statement limit.
    #[test]
    fn the_server_context_is_read_without_the_statement_limit_of_the_export() {
        use crate::source::Source as _;
        let (url, queries) = answering_server(Answer::Error("42501"));
        let mut source = postgres::PostgresSource::connect(&url).unwrap();
        source.limits = crate::tuning::StatementLimits {
            statement_timeout_s: 5,
            lock_timeout_s: 2,
            ..Default::default()
        };
        source.server_context();
        drop(source);
        let asked = format!("{BEGIN_PINNED}; SET LOCAL lock_timeout = '2s'; SELECT version()");
        let sent = sent(queries);
        assert!(sent.iter().any(|q| q.starts_with(&asked)), "{sent:?}");
    }

    /// The primary key is asked of the server under the name as written, and only a lone integer column is taken.
    #[test]
    fn the_integer_primary_key_is_read_under_the_name_as_written() {
        for (ty, want) in [("int8", Some("id")), ("text", None)] {
            let (url, statements) = answering_server(Answer::Scripted(vec![Script {
                statement: "$1::pg_catalog.text::pg_catalog.regclass",
                params: vec![25],
                columns: vec![25, 25],
                rows: vec![vec![Some(b"id".to_vec()), Some(ty.as_bytes().to_vec())]],
            }]));
            let mut client = postgres::connect_client(&url, None).expect("connect to the stub");
            let key =
                postgres::single_int_pk_on(&mut client, crate::sql::TableName::written("orders"))
                    .expect("the key is read");
            assert_eq!(key.as_deref(), want);
            drop(client);
            assert_eq!(statements.recv().expect("the statements").len(), 1);
        }
    }

    /// A nested comment ends with its outer one, and a dollar opens a string only as a whole tag.
    #[test]
    fn a_comment_and_a_dollar_string_are_as_long_as_the_server_reads_them() {
        for (body, rest) in [
            (" /**/ */x", "x"),
            ("*/x", "x"),
            ("a*/x", "x"),
            (" open", ""),
            ("", ""),
        ] {
            assert_eq!(postgres::after_block_comment(body), rest, "{body}");
        }
        for (body, rest) in [
            ("$a$$ b", Some(" b")),
            ("q$ $$; $q$ tail, and more", Some(" tail, and more")),
            ("q$open", Some("")),
            ("1 + 1", None),
            ("1 $", None),
        ] {
            assert_eq!(postgres::after_dollar_string(body), rest, "{body}");
        }
    }

    /// Only a semicolon outside quotes and comments ends the statement.
    #[test]
    fn a_statement_ends_at_a_semicolon_outside_quotes_and_comments() {
        for (sql, rest) in [
            ("SELECT 1", ""),
            ("SELECT 1", "; -- c"),
            ("SELECT 1 /* a; /* b; */ c; */", "; /* d; */"),
            ("SELECT ';' || 'it''s;', \"a;\"", ";"),
            ("SELECT E'\\';\\\\', 'x\\'", "; -- 'y'"),
            ("SELECT $$;$$, $q$ $$; $q$, a$1", ";"),
            ("SELECT 'é;', é -- it's; so\n, 2", "; "),
            ("SELECT 1", ";; \n"),
            ("SELECT 1; DELETE FROM t", ""),
            ("SELECT 1; 'x'", ""),
            ("SELECT 1 -- open;", ""),
            ("SELECT 'open;", ""),
            ("SELECT E'open;", ""),
            ("SELECT $a$open;", ""),
            ("SELECT /* open;", ""),
        ] {
            assert_eq!(postgres::one_statement(&format!("{sql}{rest}")), sql);
        }
    }

    /// Counts the rows of each batch and the schemas it is handed.
    #[derive(Default)]
    struct Seen(Vec<usize>, usize);

    impl crate::source::BatchSink for Seen {
        fn on_schema(&mut self, _: arrow::datatypes::SchemaRef) -> crate::error::Result<()> {
            self.1 += 1;
            Ok(())
        }
        fn on_batch(
            &mut self,
            batch: &arrow::record_batch::RecordBatch,
        ) -> crate::error::Result<()> {
            self.0.push(batch.num_rows());
            Ok(())
        }
        fn set_source_cursor(&mut self, _: String) {}
        fn note_nulled(&mut self, _: &str, _: u64) {}
    }

    /// The batches of an export of `rows` bigint rows at `tuning`, what `pg_run_export` returned, and what the server was sent.
    fn portions_of(
        rows: i64,
        tuning: &crate::tuning::TuningConfig,
    ) -> (Seen, (usize, bool), Vec<String>) {
        let (url, queries) = answering_server(Answer::Scripted(vec![Script {
            statement: "SELECT id FROM t",
            params: vec![],
            columns: vec![20],
            rows: (0..rows)
                .map(|i| vec![Some(i.to_be_bytes().to_vec())])
                .collect(),
        }]));
        let mut client = crate::source::postgres::connect_client(&url, None).unwrap();
        let mut sink = Seen::default();
        let read = postgres::pg_run_export(
            &mut client,
            "SELECT id FROM t",
            &crate::source::ExportRequest::unwrapped(
                &crate::sql::Statement::in_test("SELECT id FROM t"),
                &crate::tuning::SourceTuning::from_config(Some(tuning)),
                &crate::types::ColumnOverrides::new(),
            ),
            &mut sink,
            postgres::Digits::Asked(None),
            &mut 0,
        )
        .unwrap();
        drop(client);
        let sent = queries.recv().unwrap();
        let begun = sent
            .iter()
            .position(|q| q.contains("SET LOCAL TimeZone"))
            .unwrap();
        (sink, read, sent[begun..].to_vec())
    }

    /// One statement is read a portion at a time, the probe first, until a portion comes back short.
    #[test]
    fn an_export_reads_one_portal_in_portions() {
        let cfg = crate::tuning::TuningConfig {
            batch_size: Some(600),
            throttle_ms: Some(0),
            statement_timeout_s: Some(7),
            lock_timeout_s: Some(3),
            ..Default::default()
        };
        let (sink, read, sent) = portions_of(1_200, &cfg);
        assert_eq!((sink.0, sink.1), (vec![500, 600, 100], 1));
        assert_eq!(read, (1_200, true));
        assert!(
            sent[0].ends_with(
                "; SET LOCAL max_parallel_workers_per_gather = 0; \
                 SET LOCAL statement_timeout = '7s'; SET LOCAL lock_timeout = '3s'"
            ),
            "{sent:?}"
        );
        let read_sql = "SELECT * FROM (SELECT id FROM t\n) AS _rivet_read LIMIT (SELECT NULL::pg_catalog.int8)";
        assert!(sent.iter().any(|q| q.starts_with(read_sql)), "{sent:?}");
        assert_eq!(
            sent.iter()
                .filter(|q| q.starts_with("EXECUTE"))
                .collect::<Vec<_>>(),
            ["EXECUTE 500", "EXECUTE 600", "EXECUTE 600"]
        );
        assert_eq!(sent.last().map(String::as_str), Some("COMMIT"));
        let (sink, read, _) = portions_of(1_100, &cfg);
        assert_eq!((sink.0, read), (vec![500, 600], (1_100, true)));
        let (sink, read, _) = portions_of(0, &cfg);
        assert_eq!((sink.0, sink.1, read), (vec![], 0, (0, false)));
    }

    /// A budget of 1 MB holds 16,384 rows at the 64 bytes a narrow row counts for, fewer than the configured rows.
    #[test]
    fn the_memory_budget_bounds_every_portion_after_the_first() {
        let cfg = crate::tuning::TuningConfig {
            batch_size: Some(20_000),
            batch_size_memory_mb: Some(1),
            throttle_ms: Some(0),
            ..Default::default()
        };
        let (sink, ..) = portions_of(20_000, &cfg);
        assert_eq!(sink.0, [500, 16_384, 3_116]);
    }

    /// The rows of each batch of an export of 1,000 rows of 10 bytes and then 1,000 of 10,000, under a memory budget of `budget_mb`.
    fn batches_of_wide_rows_after_narrow_ones(budget_mb: Option<usize>) -> Vec<usize> {
        let row = |i: usize| vec![Some(vec![b'x'; if i < 1_000 { 10 } else { 10_000 }])];
        let (url, queries) = answering_server(Answer::Scripted(vec![Script {
            statement: "SELECT t FROM t",
            params: vec![],
            columns: vec![25],
            rows: (0..2_000).map(row).collect(),
        }]));
        let cfg = crate::tuning::TuningConfig {
            batch_size_memory_mb: budget_mb,
            throttle_ms: Some(0),
            ..Default::default()
        };
        let mut client = crate::source::postgres::connect_client(&url, None).unwrap();
        let mut sink = Seen::default();
        let read = postgres::pg_run_export(
            &mut client,
            "SELECT t FROM t",
            &crate::source::ExportRequest::unwrapped(
                &crate::sql::Statement::in_test("SELECT t FROM t"),
                &crate::tuning::SourceTuning::from_config(Some(&cfg)),
                &crate::types::ColumnOverrides::new(),
            ),
            &mut sink,
            postgres::Digits::Asked(None),
            &mut 0,
        );
        assert_eq!(read.unwrap(), (2_000, true));
        drop(client);
        drop(queries);
        assert_eq!((sink.0.iter().sum::<usize>(), sink.1), (2_000, 1));
        sink.0
    }

    /// A portion is handed on every megabyte of it, under a small memory budget and a large one.
    #[test]
    fn a_portion_is_handed_on_every_megabyte_whatever_the_budget() {
        let batches = batches_of_wide_rows_after_narrow_ones(Some(1));
        assert_eq!(batches[..2], [500, 605]);
        assert!(batches[2..].iter().all(|r| *r <= 105), "{batches:?}");
        for budget in [None, Some(256)] {
            let batches = batches_of_wide_rows_after_narrow_ones(budget);
            assert_eq!(batches[..2], [500, 605], "{budget:?}");
            assert_eq!(batches[2..], [105, 105, 105, 105, 105, 105, 105, 105, 55]);
        }
    }

    #[test]
    fn an_empty_result_gets_an_empty_schema_and_a_read_one_does_not() {
        assert!(postgres::empty_result_needs_schema(false));
        assert!(!postgres::empty_result_needs_schema(true));
    }

    /// A NOT NULL column cannot be null and a nullable one can.
    #[test]
    fn a_base_column_may_be_null_exactly_when_it_is_not_declared_not_null() {
        for (not_null, nullable) in [("true", false), ("false", true)] {
            let declared = postgres::declared_of(not_null);
            assert_eq!((declared.nullable, declared.in_a_table), (nullable, true));
        }
    }

    /// The column of a whole relation is asked for by name, with a quote in either name doubled.
    #[test]
    fn a_column_of_a_whole_relation_is_asked_for_by_name() {
        assert_eq!(
            postgres::whole_relation(" SELECT * FROM public.t ").as_deref(),
            Some("public.t")
        );
        assert_eq!(
            postgres::whole_relation("SELECT * FROM t WHERE a = 1"),
            None
        );
        let sql = postgres::attribute_named_sql("s.\"o'k\"", "it's");
        assert!(
            sql.ends_with(
                "a.attrelid = 's.\"o''k\"'::pg_catalog.regclass AND a.attname = 'it''s' AND a.attnum > 0"
            ),
            "{sql}"
        );
    }

    /// A view definition is followed only while tracing is on and fewer than VIEW_DEPTH views were crossed.
    #[test]
    fn a_view_is_followed_only_while_traced_and_under_the_depth_bound() {
        let follow = |sql: &str, traced, same_rows, depth| {
            let view = postgres::view_to_follow(Some(sql.to_string()), traced, same_rows, depth);
            view.map(|view| (view.sql, view.same_rows, view.depth))
        };
        let (plain, joined) = ("SELECT a FROM t", "SELECT a FROM t, u");
        let last = postgres::VIEW_DEPTH - 1;
        for (sql, same_rows, depth, still) in [
            (plain, true, 0, true),
            (plain, false, 0, false),
            (joined, true, 2, false),
            (plain, true, last, true),
        ] {
            let want = Some((sql.to_string(), still, depth + 1));
            assert_eq!(follow(&format!("{sql};\n"), true, same_rows, depth), want);
        }
        assert_eq!(follow(plain, true, true, postgres::VIEW_DEPTH), None);
        assert_eq!(follow(plain, false, true, 0), None);
        assert_eq!(postgres::view_to_follow(None, true, true, 0), None);
    }

    /// Only a one-column primary key of an integer type is auto-resolved.
    #[test]
    fn a_primary_key_resolves_only_when_it_is_one_integer_column() {
        let key = |c: &str, t: &str| (c.to_string(), t.to_string());
        for ty in ["int2", "int4", "int8"] {
            assert_eq!(
                postgres::single_int_pk_of(&[key("id", ty)], "public.t").as_deref(),
                Some("id")
            );
        }
        assert!(postgres::single_int_pk_of(&[key("id", "uuid")], "public.t").is_none());
        assert!(postgres::single_int_pk_of(&[key("id", "text")], "public.t").is_none());
        assert!(
            postgres::single_int_pk_of(&[key("a", "int4"), key("b", "int4")], "public.t").is_none()
        );
        assert!(postgres::single_int_pk_of(&[], "public.t").is_none());
    }

    /// Numeric columns with a valid precision and scale are hinted; every other column is left out.
    #[test]
    fn numeric_hints_keep_only_numeric_columns_with_valid_parameters() {
        let col =
            |n: &str, t: &str, p: Option<i32>, s: Option<i32>| (n.to_string(), t.to_string(), p, s);
        let hints = postgres::numeric_hints_of(&[
            col("price", "numeric", Some(12), Some(2)),
            col("rate", "decimal", Some(5), Some(4)),
            col("id", "integer", Some(32), Some(0)),
            col("free", "numeric", None, None),
            col("half", "numeric", Some(10), None),
            col("wide", "numeric", Some(77), Some(0)),
        ])
        .expect("two hinted columns");
        assert_eq!(hints.len(), 2);
        assert_eq!(hints["price"], (12, 2));
        assert_eq!(hints["rate"], (5, 4));
        assert!(postgres::numeric_hints_of(&[col("id", "integer", Some(32), Some(0))]).is_none());
        assert!(postgres::numeric_hints_of(&[]).is_none());
    }

    /// The primary-key read names the catalog, the key order and the table it resolves, quoting a quote in the name.
    #[test]
    fn the_primary_key_read_resolves_the_table_by_its_quoted_name_in_key_order() {
        let sql = postgres::primary_key_sql(crate::sql::TableName::written("public.o'rders"));
        assert!(
            sql.contains("string_agg(a.attname::pg_catalog.text, chr(31) ORDER BY k.ord)"),
            "{sql}"
        );
        assert!(sql.contains("i.indisprimary"), "{sql}");
        assert!(sql.contains("to_regclass('public.o''rders')"), "{sql}");
    }

    #[test]
    fn a_row_takes_the_heap_size_over_the_row_estimate() {
        use crate::source::postgres::avg_row_bytes;
        assert_eq!(avg_row_bytes(100, 8_192), Some(81));
        assert_eq!(avg_row_bytes(1, 8_192), Some(8_192));
        assert_eq!(avg_row_bytes(3, 2), Some(0));
        assert_eq!(avg_row_bytes(0, 8_192), None);
    }

    /// `information_schema` spells a decimal column `numeric`.
    #[test]
    fn only_numeric_and_decimal_are_numeric_information_types() {
        use crate::source::postgres::is_pg_numeric_information_type;
        for dt in [
            "numeric",
            "decimal",
            " NUMERIC ",
            "numeric(10,2)",
            "Decimal(5)",
        ] {
            assert!(is_pg_numeric_information_type(dt), "{dt}");
        }
        for dt in ["integer", "double precision", "numericx", "text", ""] {
            assert!(!is_pg_numeric_information_type(dt), "{dt}");
        }
    }

    #[test]
    fn a_fresh_text_is_the_statement_and_a_comment_no_other_nonce_gives() {
        let sql = "SELECT * FROM (SELECT 1) AS _rivet_type_probe LIMIT 0";
        assert_eq!(
            postgres::fresh_text(sql, 0xab),
            "SELECT * FROM (SELECT 1) AS _rivet_type_probe LIMIT 0 /* rivet 00000000000000ab */"
        );
        assert_ne!(postgres::fresh_text(sql, 1), postgres::fresh_text(sql, 2));
    }

    #[test]
    fn an_unreadable_probe_names_the_type_the_remedy_and_the_probe() {
        assert_eq!(
            postgres::unreadable_probe("numeric", "SELECT max(\"id\") FROM t"),
            "postgres: cannot read a planner probe's `numeric` value. rivet reads a probe as an \
             integer (int2, int4, int8, oid), float8, a string, a date, a timestamp or a uuid, \
             and never takes another type for \"no rows\". Chunk, page or partition this export \
             on a column of one of those types, remove `parallel:` from a keyset export, or use \
             `mode: full`. Probe: SELECT max(\"id\") FROM t"
        );
    }

    #[test]
    fn a_short_portion_ends_the_read() {
        use crate::source::postgres::is_last_portion;
        assert!(is_last_portion(9, 10));
        assert!(
            !is_last_portion(10, 10),
            "a full portion may have more behind it"
        );
    }

    /// The version branch of the checkpoint sampler, pinned offline.
    #[test]
    fn checkpoints_req_sql_matches_the_servers_catalog() {
        use crate::source::postgres::checkpoints_req_sql;
        let modern = checkpoints_req_sql(true);
        assert!(
            modern.contains("pg_stat_checkpointer") && modern.contains("num_requested"),
            "a PG17+ server must be asked for num_requested: {modern}"
        );
        assert!(
            !modern.contains("pg_stat_bgwriter"),
            "the removed relation must never be named on PG17+: {modern}"
        );
        let legacy = checkpoints_req_sql(false);
        assert!(
            legacy.contains("pg_stat_bgwriter") && legacy.contains("checkpoints_req"),
            "a pre-17 server must be asked for checkpoints_req: {legacy}"
        );
        assert!(
            !legacy.contains("pg_stat_checkpointer"),
            "the not-yet-existing relation must never be named pre-17: {legacy}"
        );
    }
    use crate::source::postgres::catalog_numeric_to_decimal_params;

    #[test]
    fn catalog_decimal_bounds() {
        assert_eq!(catalog_numeric_to_decimal_params(18, 2), Some((18, 2)));
        assert!(catalog_numeric_to_decimal_params(0, 2).is_none());
        assert!(catalog_numeric_to_decimal_params(77, 0).is_none());
        assert!(catalog_numeric_to_decimal_params(18, 19).is_none());
        assert_eq!(catalog_numeric_to_decimal_params(76, 0), Some((76, 0)));
        assert_eq!(catalog_numeric_to_decimal_params(18, 18), Some((18, 18)));
        assert_eq!(
            catalog_numeric_to_decimal_params(10, -128),
            Some((10, -128))
        );
        assert!(catalog_numeric_to_decimal_params(10, -129).is_none());
        assert!(catalog_numeric_to_decimal_params(76, 200).is_none());
    }

    /// A bare name is resolved by the server, a qualified one by its two folded parts, and the database is named only for a URL without one.
    #[test]
    fn the_schema_read_asks_for_each_name_of_the_query() {
        use crate::source::postgres::schemas_of_sql;
        let names = crate::sql::relations_read("SELECT * FROM Tab, \"O'x\", S.\"Tab\", d.s.t");
        let sql = schemas_of_sql(&names, false).unwrap();
        for part in [
            "to_regclass('Tab')",
            "to_regclass('\"O''x\"')",
            "n.nspname = 's' AND c.relname = 'Tab'",
            "CASE WHEN c.relkind IN ('r', 'p', 'm', 'f') THEN c.oid",
        ] {
            assert!(sql.contains(part), "{part}: {sql}");
        }
        assert_eq!(sql.matches(" || chr(31) || ").count(), 3, "{sql}");
        assert_eq!(sql.matches("WHERE false)").count(), 1, "{sql}");
        assert_eq!(
            sql.matches("chr(30) || current_database()").count(),
            4,
            "{sql}"
        );
        let named = schemas_of_sql(&names, true).unwrap();
        assert_eq!(named.matches("current_database()").count(), 8, "{named}");
        assert_eq!(schemas_of_sql(&[], false), None);
    }

    /// Only a URL with no database leaves it to the login's name.
    #[test]
    fn a_url_without_a_database_is_told_from_one_with_it() {
        use crate::source::postgres::names_no_database;
        assert!(names_no_database("postgresql://u:p@h:5432"));
        assert!(names_no_database("postgresql://u:p@h:5432/"));
        assert!(!names_no_database("postgresql://u:p@h:5432/db"));
        assert!(!names_no_database("postgresql://u:p@h:5432?dbname=db"));
        assert!(!names_no_database("not a url"));
    }
}
