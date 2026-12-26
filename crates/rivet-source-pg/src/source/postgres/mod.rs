//! PostgreSQL `Source` implementation.

mod arrow_convert;
pub(crate) mod cdc;
pub(crate) mod column_grants;
mod date_text;
mod doctor;
mod engine_types;
mod init;
mod interface;
mod preflight;
use crate::error::codes;
use anyhow::OrCode as _;
pub use interface::PostgresEngine;
mod from_parse;
pub(crate) mod pgoutput;
pub(crate) mod pgoutput_stream;
pub(crate) mod publication;
pub(crate) mod retyped;
pub(crate) mod retyped_text;
pub(crate) mod slot_move;
pub(crate) mod slot_retention;
pub(crate) mod slots;
pub(crate) mod td_line;
pub(crate) mod wire_types;

use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::{Schema, SchemaRef};
use postgres::Client;
use postgres::types::Type;

use crate::config::TlsConfig;
pub use crate::connect::postgres::connect_client;
use crate::connect::postgres::{
    PgTxnGuard, detect_pg_transaction_pooler, read_pinned_within, set_local_limits,
};
use crate::error::Result;
use crate::source::batch_controller::{AdaptiveBatchController, CapRule, FirstBatch, ServerLimit};
use crate::source::catalog::Catalog;
use crate::source::cdc::ReadableColumns;
use crate::source::query::{BuiltQuery, build_export_query};
use crate::sql::TableName;
use crate::sql::dialect::SqlEngine;
use crate::tuning::SourceTuning;
use crate::tuning::StatementLimits;
use crate::types::{ColumnOverrides, TypeMapping};

use arrow_convert::{
    pg_column_mapping, pg_columns_to_schema, pg_server_text_query, pg_text_columns,
    rows_to_record_batch_typed,
};
use from_parse::try_parse_pg_simple_from_regclass_literal;

/// The catalog read of the primary key of `table` as one `chr(31)`-joined cell, in key order.
pub(crate) fn primary_key_sql(table: TableName<'_>) -> String {
    format!(
        "SELECT string_agg(a.attname::pg_catalog.text, chr(31) ORDER BY k.ord) \
         FROM pg_index i \
         CROSS JOIN LATERAL unnest(i.indkey::pg_catalog.int2[]) WITH ORDINALITY AS k(attnum, ord) \
         JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum \
         WHERE i.indrelid = to_regclass('{}') AND i.indisprimary",
        table.as_written().replace('\'', "''")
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
}

/// Whether `url` leaves the database to the login's name.
fn names_no_database(url: &str) -> bool {
    url.parse::<postgres::Config>()
        .is_ok_and(|config| config.get_dbname().is_none())
}

/// The read of the schema each name of `relations` is found in, joined by `chr(31)` in their order (empty for a name that finds nothing), each behind its database when `with_database`; `None` when nothing is asked.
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
                 CASE WHEN c.relkind IN ('r', 'p', 'm', 'f') THEN c.oid::pg_catalog.text ELSE '' END FROM pg_catalog.pg_class c \
                 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE {found}), '')"
            )
        })
        .collect();
    (!reads.is_empty()).then(|| format!("SELECT {}", reads.join(" || chr(31) || ")))
}

/// `e` as the typed statement timeout when the server cancelled a read that ran under `statement_timeout_s`.
fn timed_out(e: anyhow::Error, statement_timeout_s: u64) -> anyhow::Error {
    let cancelled = e
        .downcast_ref::<postgres::Error>()
        .is_some_and(|e| e.code() == Some(&postgres::error::SqlState::QUERY_CANCELED));
    if cancelled && statement_timeout_s > 0 {
        return crate::source::StatementDurationTimeout::postgres(statement_timeout_s).into();
    }
    e
}

impl PostgresSource {
    /// Connect with no transport security (legacy path).
    pub fn connect(url: &str) -> Result<Self> {
        Self::connect_with_tls(url, None)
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
        })
    }

    /// Run `read` in a transaction of its own under the limits, or as it is when there are none.
    fn within_limits<T>(&mut self, read: impl FnOnce(&mut Client) -> Result<T>) -> Result<T> {
        let limits = self.limits;
        if limits == StatementLimits::default() {
            return read(&mut self.client);
        }
        let mut guard = PgTxnGuard::begin_with(&mut self.client, &set_local_limits(limits))
            .or_code(&codes::SOURCE_QUERY_FAILED)?;
        let out = read(guard.client_mut()).map_err(|e| timed_out(e, limits.statement_timeout_s))?;
        guard.commit().or_code(&codes::SOURCE_QUERY_FAILED)?;
        Ok(out)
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
            timed_out(
                anyhow::Error::surfaced(&codes::SOURCE_QUERY_FAILED, e),
                statement_timeout_s,
            )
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
    client: &mut Client,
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

/// The read's prepared `FETCH n FROM _rivet`.
fn fetch_statement(
    client: &mut Client,
    prepared: &mut Vec<(usize, postgres::Statement)>,
    n: usize,
) -> std::result::Result<postgres::Statement, postgres::Error> {
    if let Some((_, held)) = prepared.iter().find(|(size, _)| *size == n) {
        return Ok(held.clone());
    }
    let statement = prepare_fresh(client, &format!("FETCH {n} FROM _rivet"))?;
    prepared.push((n, statement.clone()));
    Ok(statement)
}

const SERVER_TEXT_SESSION: &str = "SET LOCAL datestyle = 'ISO, MDY'; SET LOCAL bytea_output = 'hex'; \
     SET LOCAL intervalstyle = 'postgres'; SET LOCAL extra_float_digits = 3; SET LOCAL TimeZone = 'UTC';";

/// Re-declare `_rivet` over the text projection of `built_sql` when a column has no Rivet mapping; the statement the server first described, or `None` when the cursor stands.
fn declare_server_text(
    client: &mut Client,
    built_sql: &str,
    column_overrides: &ColumnOverrides,
    numeric_hints: Option<&HashMap<String, (u8, i8)>>,
    fetches: &mut Vec<(usize, postgres::Statement)>,
    n: usize,
) -> Result<Option<postgres::Statement>> {
    let declared = fetch_statement(client, fetches, n).or_code(&codes::SOURCE_QUERY_FAILED)?;
    let columns = pg_text_columns(
        declared.columns().iter().map(|c| (c.name(), c.type_())),
        column_overrides,
        numeric_hints,
    );
    let Some(text_sql) = pg_server_text_query(built_sql, &columns) else {
        return Ok(None);
    };
    client
        .batch_execute(&format!(
            "{SERVER_TEXT_SESSION} CLOSE _rivet; DECLARE _rivet NO SCROLL CURSOR FOR {text_sql}"
        ))
        .or_code(&codes::SOURCE_QUERY_FAILED)?;
    fetches.clear();
    Ok(Some(declared))
}

/// Probe `SHOW work_mem` and return the value in bytes.
fn pg_fetch_work_mem_bytes(client: &mut Client) -> Option<i64> {
    let raw: Option<String> = client
        .query_one("SHOW work_mem", &[])
        .ok()
        .and_then(|r| r.try_get::<_, String>(0).ok());
    raw.as_deref().and_then(parse_work_mem)
}

/// Parse a `SHOW work_mem` value like `"4MB"`, `"16384kB"`, `"1GB"`, or a bare number-of-kB string (the older PG default unit) into a byte count.
fn parse_work_mem(raw: &str) -> Option<i64> {
    let s = raw.trim();
    let mut split = 0;
    for (i, ch) in s.char_indices() {
        if !ch.is_ascii_digit() && ch != '.' && ch != '-' {
            split = i;
            break;
        }
        split = i + ch.len_utf8();
    }
    if split == 0 {
        return None;
    }
    let (num_str, unit) = s.split_at(split);
    let num: f64 = num_str.parse().ok()?;
    let unit = unit.trim().to_ascii_lowercase();
    let multiplier: f64 = match unit.as_str() {
        "" | "kb" => 1024.0,
        "mb" => 1024.0 * 1024.0,
        "gb" => 1024.0 * 1024.0 * 1024.0,
        "tb" => 1024.0 * 1024.0 * 1024.0 * 1024.0,
        _ => return None,
    };
    #[expect(clippy::as_conversions)]
    let bytes = (num * multiplier) as i64;
    (bytes > 0).then_some(bytes)
}

/// Sample requested-checkpoint pressure, version-portably.
fn checkpoints_req_sql(has_checkpointer: bool) -> &'static str {
    if has_checkpointer {
        "SELECT num_requested FROM pg_stat_checkpointer"
    } else {
        "SELECT checkpoints_req FROM pg_stat_bgwriter"
    }
}

/// Read the requested-checkpoint counter off a LIVE server connection.
fn pg_sample_checkpoints_req(client: &mut Client) -> Option<i64> {
    let _ = client.execute("SELECT pg_stat_clear_snapshot()", &[]);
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
    let stmt = prepare_fresh(client, &wrapped).or_code(&codes::SOURCE_QUERY_FAILED)?;
    let hints = pg_numeric_catalog_hints_opt(client, query);
    stmt.columns()
        .iter()
        .map(|col| pg_column_mapping(col, column_overrides, hints.as_ref()))
        .collect()
}

/// Whether `column` of `query` may hold NULL.
pub(crate) fn column_nullable_on(
    client: &mut Client,
    query: &str,
    column: &str,
) -> Result<Option<bool>> {
    nullable_through_views(client, query, column, 0)
}

/// Views a column is followed through before it is left unclaimed.
const VIEW_DEPTH: usize = 8;

/// [`column_nullable_on`] after `depth` views: a view column is asked again of the view's own definition.
fn nullable_through_views(
    client: &mut Client,
    query: &str,
    column: &str,
    depth: usize,
) -> Result<Option<bool>> {
    let wrapped = format!("SELECT * FROM ({}) AS _rivet_type_probe LIMIT 0", query);
    let stmt = prepare_fresh(client, &wrapped).or_code(&codes::SOURCE_QUERY_FAILED)?;
    let Some(col) = stmt.columns().iter().find(|c| c.name() == column) else {
        return Ok(None);
    };
    let (Some(table), Some(attnum)) = (col.table_oid(), col.column_id()) else {
        return Ok(None);
    };
    let Some(row) = client
        .query_opt(
            "SELECT a.attnotnull, c.relkind::pg_catalog.text, a.attname::pg_catalog.text, \
         CASE WHEN c.relkind = 'v' THEN pg_get_viewdef(c.oid) END \
         FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid \
         WHERE a.attrelid = $1 AND a.attnum = $2",
            &[&table, &attnum],
        )
        .or_code(&codes::SOURCE_QUERY_FAILED)?
    else {
        return Ok(None);
    };
    let kind: String = row.get(1);
    if seeded!(
        "cursor-nullability-claimed-without-the-table-catalog",
        true,
        matches!(kind.as_str(), "r" | "p")
    ) {
        return Ok(Some(column_may_be_null(row.get::<_, bool>(0))));
    }
    let traced = seeded!(
        "cursor-nullability-not-traced-to-its-source-column",
        false,
        true
    );
    let definition: Option<String> = row.get(3);
    let Some(sql) = view_to_follow(definition, traced, depth) else {
        return Ok(None);
    };
    let name: String = row.get(2);
    nullable_through_views(
        client,
        sql.trim_end().trim_end_matches(';'),
        &name,
        depth + 1,
    )
}

/// Whether a base-table column with this `attnotnull` may hold NULL.
fn column_may_be_null(attnotnull: bool) -> bool {
    !attnotnull
}

/// The view definition to ask again, when tracing is on and the depth allows it.
fn view_to_follow(definition: Option<String>, traced: bool, depth: usize) -> Option<String> {
    definition.filter(|_| traced && depth < VIEW_DEPTH)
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
         JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey) \
         JOIN pg_type t ON t.oid = a.atttypid \
         WHERE i.indrelid = {NAMED_RELATION} \
           AND i.indisprimary"
    );
    let pk_sql = seeded!(
        "pg-batch-catalog-casts-unqualified",
        pk_sql.replace("::pg_catalog.", "::"),
        pk_sql
    );
    let pk_rows = client
        .query(&pk_sql, &[&table.as_written()])
        .or_code(&codes::SOURCE_QUERY_FAILED)?;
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
        .or_code(&codes::SOURCE_QUERY_FAILED)?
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
               AND i.indpred IS NULL AND i.indisvalid"
            ),
            &[&table],
        )
        .or_code(&codes::SOURCE_QUERY_FAILED)?;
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
        .or_code(&codes::SOURCE_QUERY_FAILED)?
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

/// Run the full export transaction against an open Postgres client.
fn pg_run_export(
    client: &mut Client,
    built_sql: &str,
    tuning: &SourceTuning,
    column_overrides: &ColumnOverrides,
    sink: &mut dyn crate::source::BatchSink,
    numeric_hints: Option<&HashMap<String, (u8, i8)>>,
) -> Result<(usize, bool)> {
    let mut guard = PgTxnGuard::begin_with(client, &set_local_limits(tuning.limits()))
        .or_code(&codes::SOURCE_QUERY_FAILED)?;
    let work_mem_bytes = pg_fetch_work_mem_bytes(guard.client_mut());

    guard
        .client_mut()
        .batch_execute(&format!("DECLARE _rivet NO SCROLL CURSOR FOR {built_sql}"))
        .or_code(&codes::SOURCE_QUERY_FAILED)?;

    let configured_batch_size = tuning.batch_size;
    let mut ctl = AdaptiveBatchController::new(tuning, configured_batch_size);
    ctl.seed_pressure(if tuning.adaptive {
        #[expect(clippy::as_conversions)]
        pg_sample_checkpoints_req(guard.client_mut()).map(|v| v as u64)
    } else {
        None
    });
    let mut schema: Option<SchemaRef> = None;
    let mut columns_cache: Option<Vec<(String, Type)>> = None;
    let mut total_rows: usize = 0;
    let max_value_bytes = tuning.max_value_bytes();

    let mut first_fetch_done = false;
    let mut fetches: Vec<(usize, postgres::Statement)> = Vec::new();
    let text_columns = declare_server_text(
        guard.client_mut(),
        built_sql,
        column_overrides,
        numeric_hints,
        &mut fetches,
        ctl.target(),
    )?;
    loop {
        let requested = ctl.target();
        let fetch = fetch_statement(guard.client_mut(), &mut fetches, requested)
            .or_code(&codes::SOURCE_QUERY_FAILED)?;
        let rows = guard
            .client_mut()
            .query(&fetch, &[])
            .or_code(&codes::SOURCE_QUERY_FAILED)?;
        if !first_fetch_done {
            first_fetch_done = true;
            crate::test_hook::maybe_pause_at("pg_after_snapshot_open");
        }
        let Some(first) = rows.first() else {
            break;
        };

        if schema.is_none() {
            let stmt_cols: Vec<(String, Type)> = first
                .columns()
                .iter()
                .map(|c| (c.name().to_string(), c.type_().clone()))
                .collect();
            let s = Arc::new(pg_columns_to_schema(
                text_columns
                    .as_ref()
                    .map_or(first.columns(), |declared| declared.columns()),
                column_overrides,
                numeric_hints,
            )?);
            sink.on_schema(s.clone())?;
            if work_mem_bytes.is_none() {
                ctl.cap_to_estimate(tuning.effective_batch_size(Some(&s)));
            }
            schema = Some(s);
            columns_cache = Some(stmt_cols);
        }

        let row_count = rows.len();
        total_rows += row_count;

        #[expect(clippy::expect_used)]
        let s = schema.as_ref().expect("schema set on first iteration");
        #[expect(clippy::expect_used)]
        let cols = columns_cache
            .as_ref()
            .expect("columns set on first iteration");
        let batch = rows_to_record_batch_typed(s, cols, &rows, max_value_bytes)?;
        drop(rows);

        if let Some(wm) = work_mem_bytes {
            ctl.cap_from_first_batch(
                FirstBatch::of(&batch),
                &CapRule::for_engine(
                    SqlEngine::Postgres,
                    tuning.batch_size_memory_mb,
                    Some(pg_server_limit(wm)),
                ),
            );
        }

        sink.on_batch(&batch)?;

        #[expect(clippy::as_conversions)]
        if let Some((new, under_pressure)) =
            ctl.after_batch(|| pg_sample_checkpoints_req(guard.client_mut()).map(|v| v as u64))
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

        if is_short_fetch(row_count, requested) {
            break;
        }
        ctl.throttle(row_count);
    }

    drop(fetches);
    guard
        .client_mut()
        .batch_execute("CLOSE _rivet")
        .or_code(&codes::SOURCE_QUERY_FAILED)?;
    guard.commit().or_code(&codes::SOURCE_QUERY_FAILED)?;
    Ok((total_rows, schema.is_some()))
}

impl Catalog for PostgresSource {
    fn type_mappings(
        &mut self,
        query: &str,
        column_overrides: &ColumnOverrides,
    ) -> Result<Vec<TypeMapping>> {
        self.within_limits(|client| type_mappings_on(client, query, column_overrides))
    }

    fn statement_mappings(
        &mut self,
        query: &str,
        column_overrides: &ColumnOverrides,
    ) -> Result<Vec<crate::types::TypeMapping>> {
        self.type_mappings(query, column_overrides)
    }

    fn primary_key(&mut self, table: TableName<'_>) -> Result<Option<Vec<String>>> {
        let joined = crate::source::Source::query_scalar(self, &primary_key_sql(table))?;
        Ok(crate::source::split_key_list(joined))
    }

    fn readable_columns(&mut self, table: TableName<'_>) -> Result<Option<ReadableColumns>> {
        column_grants::readable_columns(&mut self.client, table.as_written())
            .map(|(_, _, r)| r)
            .map(Some)
    }

    fn column_nullable(&mut self, query: &str, column: &str) -> Result<Option<bool>> {
        self.within_limits(|client| column_nullable_on(client, query, column))
    }

    fn finer_than_microsecond_columns(&mut self, _table: TableName<'_>) -> Result<Vec<String>> {
        Ok(Vec::new())
    }

    fn finer_than_microsecond_in_query(&mut self, _query: &str) -> Result<Vec<String>> {
        Ok(Vec::new())
    }

    fn refuse_read(
        &mut self,
        _query: &str,
        _cursor: Option<&crate::source::cursor_plan::IncrementalCursorPlan>,
    ) -> Result<()> {
        Ok(())
    }

    fn native_column_types(&mut self, _table: TableName<'_>) -> Result<Vec<(String, String)>> {
        Ok(Vec::new())
    }

    fn filled_without_a_change(
        &mut self,
        table: TableName<'_>,
        added: &[String],
        _under_grants: bool,
    ) -> Result<Vec<crate::source::catalog::Filled>> {
        let sql = filled_without_a_change_sql(table);
        let json: Option<String> = read_pinned_within(&mut self.client, self.limits, |client| {
            client.batch_execute(SERVER_TEXT_SESSION)?;
            let asked = prepare_fresh(client, &sql)?;
            client.query_one(&asked, &[])?.try_get(0)
        })
        .or_code(&codes::SOURCE_QUERY_FAILED)?;
        let Some(json) = json else {
            return Ok(Vec::new());
        };
        Ok(cdc::held_defaults(&json)?
            .into_iter()
            .filter(|f| added.contains(&f.column))
            .collect())
    }

    fn captured_relations(
        &mut self,
        captured: &[String],
    ) -> Result<Vec<Option<Vec<crate::sql::NamePart>>>> {
        let exact = |name: String| crate::sql::NamePart { name, quoted: true };
        captured
            .iter()
            .map(|cfg| {
                let elected = cdc::PgChangeStream::elect_relation(&mut self.client, cfg, false)?;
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
        let found = self.scalar_within(&sql, 0)?.unwrap_or_default();
        Ok(crate::sql::answers_of(&found))
    }
}

impl crate::source::Source for PostgresSource {
    fn pin_incarnation(&mut self, _collection: &str, _incarnation: &str) {}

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
        let numeric_hints = pg_numeric_catalog_hints_opt(&mut self.client, hint_query);

        let (total_rows, had_schema) = pg_run_export(
            &mut self.client,
            &built.sql,
            request.tuning,
            request.column_overrides,
            sink,
            numeric_hints.as_ref(),
        )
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

    fn replication_slot_exists(&mut self, slot: &str) -> Result<bool> {
        cdc::slot_exists_on(&mut self.client, slot)
    }

    fn query_scalar(&mut self, sql: &str) -> Result<Option<String>> {
        self.scalar_within(sql, 0)
    }

    fn query_scalar_within(
        &mut self,
        sql: &str,
        statement_timeout_s: u64,
    ) -> Result<Option<String>> {
        self.scalar_within(sql, statement_timeout_s)
    }

    /// Snapshot the source-harm counters from `pg_stat_database` for the current database.
    fn harm_counters(&mut self) -> Option<Vec<(String, i64)>> {
        let client = &mut self.client;
        let row = client
            .query_one(
                "SELECT blks_read::pg_catalog.int8, blks_hit::pg_catalog.int8, tup_returned::pg_catalog.int8, \
             tup_fetched::pg_catalog.int8, temp_files::pg_catalog.int8, deadlocks::pg_catalog.int8, temp_bytes::pg_catalog.int8 \
             FROM pg_stat_database WHERE datname = current_database()",
                &[],
            )
            .ok()?;
        let names = [
            "pg_blks_read",
            "pg_blks_hit",
            "pg_tup_returned",
            "pg_tup_fetched",
            "pg_temp_files",
            "pg_deadlocks",
            crate::source::PG_TEMP_BYTES_KEY,
        ];
        let mut out = Vec::with_capacity(names.len() + 3);
        for (i, name) in names.iter().enumerate() {
            if let Ok(v) = row.try_get::<_, i64>(i) {
                out.push(((*name).to_string(), v));
            }
        }
        if let Ok(slots) = client.query_one(
            "SELECT COALESCE(SUM(spill_txns), 0)::pg_catalog.int8, COALESCE(SUM(spill_bytes), 0)::pg_catalog.int8, \
             COALESCE(SUM(total_bytes), 0)::pg_catalog.int8 FROM pg_stat_replication_slots",
            &[],
        ) {
            for (i, name) in [
                "pg_slot_spill_txns",
                "pg_slot_spill_bytes",
                "pg_slot_decoded_bytes",
            ]
            .iter()
            .enumerate()
            {
                if let Ok(v) = slots.try_get::<_, i64>(i) {
                    out.push(((*name).to_string(), v));
                }
            }
        }
        Some(out)
    }

    /// Governor pressure proxy: `checkpoints_req` — WAL volume forcing checkpoints.
    fn sample_governor_pressure(&mut self) -> Option<u64> {
        #[expect(clippy::as_conversions)]
        pg_sample_checkpoints_req(&mut self.client).map(|v| v.max(0) as u64)
    }

    fn server_context(&mut self) -> Option<String> {
        let version = self.query_scalar("SELECT version()").ok().flatten();
        let stmt_timeout = self
            .query_scalar("SELECT current_setting('statement_timeout')")
            .ok()
            .flatten();
        let idle_timeout = self
            .query_scalar("SELECT current_setting('idle_in_transaction_session_timeout')")
            .ok()
            .flatten();
        let time_zone = self
            .query_scalar("SELECT current_setting('TimeZone')")
            .ok()
            .flatten();
        let max_conns = self
            .query_scalar("SELECT current_setting('max_connections')")
            .ok()
            .flatten();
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
    ).or_code(&codes::SOURCE_QUERY_FAILED)?;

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
    if precision <= 0 || precision > 76 {
        return None;
    }
    #[expect(clippy::as_conversions)]
    let precision_u = precision as u8;
    if scale < i32::from(i8::MIN) || scale > i32::from(i8::MAX) {
        return None;
    }
    #[expect(clippy::as_conversions)]
    let scale_i = scale as i8;
    #[expect(clippy::as_conversions)]
    if scale_i > precision as i8 {
        return None;
    }
    Some((precision_u, scale_i))
}

/// The server ceiling of Postgres: a FETCH held under `work_mem × 0.9`, a PG row read as 1.2 × its Arrow row and counted twice, since the server rounds each held row up to a power of two.
#[expect(clippy::as_conversions)]
fn pg_server_limit(work_mem: i64) -> ServerLimit {
    ServerLimit {
        bytes: ((work_mem as f64) * 0.9) as usize,
        width_percent: seeded!("pg-fetch-sized-without-rounding", 120, 240),
        min_row_bytes: 144,
    }
}

/// A FETCH that returned fewer rows than asked for drained the cursor.
fn is_short_fetch(row_count: usize, requested: usize) -> bool {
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
    use crate::connect::postgres::wire_recorder::{Answer, BEGIN_PINNED, answering_server, sent};
    use crate::source::Source as _;
    use crate::source::postgres;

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

    /// A cancelled read is the typed timeout only when it ran under a statement limit, and any other refusal keeps its own error.
    #[test]
    fn a_cancelled_read_is_a_timeout_only_under_a_limit_of_its_own() {
        for (sqlstate, seconds, timeout, set) in [
            ("57014", 5, true, "; SET LOCAL statement_timeout = '5s'"),
            ("57014", 0, false, ""),
            ("42P01", 5, false, "; SET LOCAL statement_timeout = '5s'"),
        ] {
            let (typed, sent) = refused(sqlstate, |s| s.scalar_within("SELECT 1", seconds));
            assert_eq!(typed, timeout, "{sqlstate} under {seconds} s");
            let begin = format!("{BEGIN_PINNED}{set}; SET LOCAL lock_timeout = '2s'");
            assert_eq!(sent.first(), Some(&begin));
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

    /// The primary key is asked of the server under the name as written, and only a lone integer column is taken.
    #[test]
    fn the_integer_primary_key_is_read_under_the_name_as_written() {
        use crate::connect::postgres::wire_recorder::{Answer, Script, answering_server};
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

    #[test]
    fn an_empty_result_gets_an_empty_schema_and_a_read_one_does_not() {
        assert!(postgres::empty_result_needs_schema(false));
        assert!(!postgres::empty_result_needs_schema(true));
    }

    /// A NOT NULL column cannot be null and a nullable one can.
    #[test]
    fn a_base_column_may_be_null_exactly_when_it_is_not_declared_not_null() {
        assert!(!postgres::column_may_be_null(true));
        assert!(postgres::column_may_be_null(false));
    }

    /// A view definition is followed only while tracing is on and fewer than VIEW_DEPTH views were crossed.
    #[test]
    fn a_view_is_followed_only_while_traced_and_under_the_depth_bound() {
        let def = || Some("SELECT 1".to_string());
        assert_eq!(
            postgres::view_to_follow(def(), true, 0).as_deref(),
            Some("SELECT 1")
        );
        assert!(postgres::view_to_follow(def(), true, postgres::VIEW_DEPTH - 1).is_some());
        assert!(postgres::view_to_follow(def(), true, postgres::VIEW_DEPTH).is_none());
        assert!(postgres::view_to_follow(def(), false, 0).is_none());
        assert!(postgres::view_to_follow(None, true, 0).is_none());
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

    fn pg_cap(
        arrow_bytes: usize,
        rows: usize,
        work_mem: i64,
        budget_mb: Option<usize>,
    ) -> Option<usize> {
        use crate::source::batch_controller::{AdaptiveBatchController, CapRule, FirstBatch};
        use crate::sql::dialect::SqlEngine;
        let tuning = crate::tuning::SourceTuning::from_config(None);
        let mut ctl = AdaptiveBatchController::new(&tuning, usize::MAX);
        ctl.cap_from_first_batch(
            FirstBatch::measured(arrow_bytes, rows),
            &CapRule::for_engine(
                SqlEngine::Postgres,
                budget_mb,
                Some(postgres::pg_server_limit(work_mem)),
            ),
        )
    }

    #[test]
    fn the_fetch_cap_keeps_the_cursor_under_work_mem() {
        assert_eq!(pg_cap(1_000_000, 1_000, 4 << 20, None), Some(1572));
        assert_eq!(pg_cap(1_000_000, 1_000, 4 << 20, Some(1)), Some(1048));
        assert_eq!(pg_cap(10, 10, 4 << 20, None), Some(26_214));
        assert_eq!(pg_cap(1_000_000, 1_000, 1024, None), Some(100));
        assert_eq!(pg_cap(1_000_000_000, 10, 4 << 20, Some(1)), Some(100));
    }

    #[test]
    fn a_short_fetch_drains_the_cursor() {
        use crate::source::postgres::is_short_fetch;
        assert!(is_short_fetch(9, 10));
        assert!(
            !is_short_fetch(10, 10),
            "a full fetch may have more behind it"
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
        assert!(!sql.contains("current_database()"), "{sql}");
        let named = schemas_of_sql(&names, true).unwrap();
        assert_eq!(named.matches("current_database()").count(), 4, "{named}");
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

    #[test]
    fn parse_work_mem_handles_pg_units() {
        use crate::source::postgres::parse_work_mem;
        assert_eq!(parse_work_mem("4MB"), Some(4 * 1024 * 1024));
        assert_eq!(parse_work_mem("16384kB"), Some(16384 * 1024));
        assert_eq!(parse_work_mem("1GB"), Some(1024 * 1024 * 1024));
        assert_eq!(parse_work_mem("  4MB  "), Some(4 * 1024 * 1024));
        assert_eq!(parse_work_mem("4mb"), Some(4 * 1024 * 1024));
        assert_eq!(parse_work_mem("65536"), Some(65536 * 1024));
        assert_eq!(parse_work_mem(""), None);
        assert_eq!(parse_work_mem("garbage"), None);
        assert_eq!(parse_work_mem("4s"), None);
        assert_eq!(
            parse_work_mem("2TB"),
            Some(2 * 1024 * 1024 * 1024 * 1024),
            "terabytes are 1024^4"
        );
        assert_eq!(parse_work_mem("0.5MB"), Some(512 * 1024));
        assert_eq!(parse_work_mem("0"), None);
        assert_eq!(parse_work_mem("0MB"), None);
    }
}
