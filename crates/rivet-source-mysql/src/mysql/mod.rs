//! MySQL `Source` implementation.

pub(crate) mod added_columns;
mod arrow_convert;
pub(crate) mod cdc;
mod cdc_names;
mod cdc_server;
mod cell_fix;
mod column_alters;
mod column_charset;
mod column_grants;
mod dial;
mod doctor;
mod engine_types;
mod errors;
mod init;
mod interface;
mod preflight;
use crate::answer::Answer;
use crate::error::codes;
use crate::mysql::errors::{MYSQL, My as _};
use crate::scalar::to_f64;
use crate::source::engine_interface::SourceLink;
pub use interface::MysqlEngine;
#[cfg(any(test, feature = "testkit"))]
pub(crate) mod fake_server;
mod folded_name;
mod harmless_ddl;
mod proxy;
mod retyped;
mod same_table;
mod seek_bind;
pub(crate) mod server_stats;
mod statement;
#[cfg(test)]
mod statement_truth;
mod table_map_labels;
mod wire;

use std::sync::Arc;

use arrow::datatypes::{DataType, Schema};
use arrow::record_batch::RecordBatch;
use mysql::prelude::*;
use mysql::{Opts, OptsBuilder, Pool, PoolConstraints, PoolOpts, SslOpts};

use crate::config::{TlsConfig, TlsMode};
use crate::error::Result;
use crate::source::batch_controller::{AdaptiveBatchController, CapRule, FirstBatch, Held};
use crate::source::catalog::{Catalog, HoldsNull, column_named, nullability};
use crate::source::cdc::ReadableColumns;
use crate::source::keyset_key::{UuidKey, uuid_keys};
use crate::source::query::{BuiltQuery, build_export_query};
use crate::sql::TableName;
use crate::sql::dialect::SqlEngine;
use crate::types::ColumnOverrides;

#[cfg(test)]
use arrow_convert::bit_bytes_to_u64;
use arrow_convert::{
    mysql_mapping, mysql_native_type_name, mysql_schema_and_arrow_types, mysql_type_to_rivet,
    nulled_dates, rows_to_record_batch_typed,
};
use proxy::{detect_mysql_proxy_kind, warn_proxy_kind};

pub(crate) use dial::dial_conn;
pub use dial::{connect_pool, connect_session};
pub use proxy::MysqlProxyKind;

pub struct MysqlSource {
    pool: Pool,
    /// The server's address as a URL without its login.
    at: String,
    /// The database the URL names, as it spells it.
    database: Option<String>,
    proxy_kind: MysqlProxyKind,
    session: std::sync::Arc<SessionPlan>,
    described: crate::source::catalog::LastDescribed<Vec<mysql::Column>>,
    /// What the log held about tables as far as it was read.
    logged: Option<same_table::LogRead>,
    /// Where the log ended when it was last asked.
    log_end: Option<same_table::LogEnd>,
}

/// Pool options that prevent eager pre-connection.
fn lean_pool_opts() -> PoolOpts {
    PoolOpts::default()
        .with_constraints(PoolConstraints::new_const::<1, 100>())
        .with_reset_connection(false)
}

/// Sample the FOREIGN-pressure proxy for the concurrency governor.
fn mysql_sample_foreign_pressure(pool: &Pool) -> Option<u64> {
    let mut conn = pool.get_conn().ok()?;
    let rows: Vec<(String, u64)> = conn
        .query("SHOW GLOBAL STATUS LIKE 'Innodb_log_waits'")
        .ok()?;
    if rows.is_empty() {
        return None;
    }
    Some(rows.iter().map(|(_, v)| *v).sum())
}

/// Sample an **extraction-pressure** proxy (Epic 18 C1).
fn mysql_sample_extraction_pressure(pool: &Pool) -> Option<u64> {
    let mut conn = pool.get_conn().ok()?;
    let rows: Vec<(String, u64)> = conn
        .query(
            "SHOW GLOBAL STATUS WHERE Variable_name IN \
             ('Created_tmp_disk_tables', 'Innodb_buffer_pool_wait_free')",
        )
        .ok()?;
    if rows.is_empty() {
        return None;
    }
    Some(rows.iter().map(|(_, v)| *v).sum())
}

impl MysqlSource {
    /// Build a source from an existing pool: the single place that detects the proxy kind, warns once, and wraps the pool.
    pub fn from_pool(pool: Pool) -> Self {
        let proxy_kind = detect_mysql_proxy_kind(&pool);
        Self::with_kind(pool, "mysql://server", false, proxy_kind)
    }

    /// Connect rivet's own pool to `url`.
    fn connect_own(url: &str, tls: Option<&TlsConfig>) -> Result<Self> {
        let pool = connect_pool(url, tls)?;
        let proxy_kind = seeded!(
            "mysql-proxy-probe-dials-its-own-connection",
            match dial_conn(url, tls) {
                Ok(mut probe) => proxy::detect_proxy_on_conn(&mut probe),
                Err(_) => proxy::proxy_kind_of(url, &pool),
            },
            proxy::proxy_kind_of(url, &pool)
        );
        Ok(Self::with_kind(pool, url, true, proxy_kind))
    }

    /// A source over `pool` of the server at `url`, whose proxy kind is known; `keeps_session` when the pool hands connections back unreset (rivet's own).
    fn with_kind(pool: Pool, url: &str, keeps_session: bool, proxy_kind: MysqlProxyKind) -> Self {
        warn_proxy_kind(proxy_kind);
        Self {
            pool,
            at: crate::source::silence::address(url),
            database: Opts::from_url(url)
                .ok()
                .and_then(|opts| opts.get_db_name().map(str::to_string)),
            proxy_kind,
            described: Default::default(),
            logged: None,
            log_end: None,
            session: std::sync::Arc::new(SessionPlan {
                keeps_session,
                ..Default::default()
            }),
        }
    }

    /// Connect with no transport security (legacy path).
    pub fn connect(url: &str) -> Result<Self> {
        Self::connect_own(url, None)
    }

    /// What `question` reads over the connection kept to `source`, or a new one, which is left for the next question.
    pub(crate) fn asked<T>(
        source: SourceLink<'_>,
        question: impl FnOnce(&mut mysql::Conn) -> Result<T>,
    ) -> Result<T> {
        let src = seeded!(
            "cdc-question-on-a-connection-of-its-own",
            Self::connect_with_tls(source.url, source.tls),
            Self::lent(source)
        )?;
        let told = src.ask(|conn| question(conn.as_mut()))?;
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

    /// Connect honoring the user's [`TlsConfig`].
    pub fn connect_with_tls(url: &str, tls: Option<&TlsConfig>) -> Result<Self> {
        Self::connect_own(url, tls)
    }

    /// Expose the proxy classification for diagnostic tools (preflight, integration tests).
    pub fn proxy_kind(&self) -> MysqlProxyKind {
        self.proxy_kind
    }
    /// The database a bare name is found in: the one the URL names, as it spells it, else the one the session is in.
    fn own_database(&self) -> Result<String> {
        match &self.database {
            Some(database) => Ok(database.clone()),
            None => Ok(self
                .ask(|conn| current_database(conn).my())?
                .unwrap_or_default()),
        }
    }

    /// The connection that answered a moment ago, else one of the pool, which has to answer first.
    fn conn(&self) -> Result<mysql::PooledConn> {
        match self.session.take_answered() {
            Some(conn) => Ok(conn),
            None => dial::pooled(&self.pool, &self.at),
        }
    }

    /// Ask `question` on [`Self::conn`]; only a connection that answered is taken again without a ping.
    fn ask<T>(&self, question: impl FnOnce(&mut mysql::PooledConn) -> Result<T>) -> Result<T> {
        let mut conn = self.conn()?;
        let told = question(&mut conn)?;
        self.session.keep_answered(conn);
        Ok(told)
    }

    /// Run `read`, which describes columns and reads no value, given the statement limit in seconds, on a connection under the limits, or as the pool hands it out when there are none; the clock is checked with the first settings of a connection, and by each read of rows.
    fn within_limits<T>(
        &self,
        read: impl FnOnce(&mut mysql::PooledConn, u64) -> Result<T>,
    ) -> Result<T> {
        let limits = self.session.limits();
        self.ask(|conn| {
            if limits == crate::tuning::StatementLimits::default() {
                return read(conn, 0);
            }
            let limited = limits.for_questions();
            let mut guard = match self.session.given(conn.connection_id()) {
                None => MysqlSessionGuard::apply(conn, &self.session, limited)?,
                Some(_) => MysqlSessionGuard::apply_for_catalog(conn, &self.session, limited)?,
            };
            read(guard.conn(), limits.statement_timeout_s)
                .map_err(|e| timed_out(e, limits.statement_timeout_s))
        })
    }

    /// The first cell of `sql`'s first row under `max_execution_time` of `statement_timeout_s` seconds (0 = the server's).
    fn scalar_within(&mut self, sql: &str, statement_timeout_s: u64) -> Result<Option<String>> {
        let limits = self.session.limits_within(statement_timeout_s);
        let row: Option<mysql::Row> = self.ask(|conn| {
            let mut guard = MysqlSessionGuard::apply(conn, &self.session, limits)?;
            guard.conn().query_first(sql).map_err(|e| {
                crate::StatementDurationTimeout::of_a_question(timed_out(
                    anyhow::Error::met(&codes::SOURCE_QUERY_FAILED, &MYSQL, e),
                    statement_timeout_s,
                ))
            })
        })?;
        match row {
            Some(r) => {
                let val: Option<mysql::Value> = r.get(0);
                match val {
                    Some(mysql::Value::Bytes(b)) => {
                        Ok(Some(String::from_utf8_lossy(&b).into_owned()))
                    }
                    Some(mysql::Value::Int(v)) => Ok(Some(v.to_string())),
                    Some(mysql::Value::UInt(v)) => Ok(Some(v.to_string())),
                    Some(mysql::Value::Float(v)) => Ok(Some(v.to_string())),
                    Some(mysql::Value::Double(v)) => Ok(Some(v.to_string())),
                    _ => Ok(None),
                }
            }
            None => Ok(None),
        }
    }
}

/// The largest packet the driver takes or sends, the protocol's own maximum, given so it does not ask the server.
const CLIENT_MAX_ALLOWED_PACKET: usize = 1024 * 1024 * 1024;

/// How the server compares the text of the uuid columns `request` seeks by.
fn uuid_keys_on(
    conn: &mut mysql::PooledConn,
    request: &crate::ExportRequest<'_>,
) -> Result<Vec<UuidKey>> {
    let limit = request.tuning.statement_timeout_s;
    uuid_keys(SqlEngine::Mysql, request, |sql| {
        let answer = conn.query_first(sql);
        answer.map_err(|e| {
            timed_out(
                anyhow::Error::met(&codes::SOURCE_QUERY_FAILED, &MYSQL, e),
                limit,
            )
        })
    })
}

/// `rows` as one batch; uuid text in one of `keys` that the server does not sort as the uuid is refused.
fn batch_sorted_by(
    keys: &[UuidKey],
    (schema, arrow_types): (&Arc<Schema>, &[DataType]),
    rows: &[mysql::Row],
    max_value_bytes: Option<usize>,
) -> Result<RecordBatch> {
    for (key, at) in keys.iter().filter_map(|k| Some((k, k.place(schema)?))) {
        for row in rows {
            if let Some(mysql::Value::Bytes(text)) = row.as_ref(at) {
                key.refuse_unsorted(text)?;
            }
        }
    }
    rows_to_record_batch_typed(schema, arrow_types, rows, max_value_bytes)
}

/// Options under which the driver's handshake reads no `@@` variable (`@@socket`, `@@max_allowed_packet`).
fn session_opts(builder: OptsBuilder) -> OptsBuilder {
    builder
        .prefer_socket(false)
        .max_allowed_packet(Some(seeded!(
            "mysql-client-packet-of-64-mib",
            CLIENT_MAX_ALLOWED_PACKET / 16,
            CLIENT_MAX_ALLOWED_PACKET
        )))
}

/// Apply an enforced [`TlsConfig`] to the driver's SSL options; anything else stays plaintext.
fn with_tls(builder: OptsBuilder, tls: Option<&TlsConfig>) -> Opts {
    match tls {
        Some(cfg) if cfg.mode.is_enforced() => {
            Opts::from(builder.ssl_opts(Some(build_mysql_ssl_opts(cfg))))
        }
        _ => Opts::from(builder),
    }
}

/// Threshold above which `AVG_ROW_LENGTH` is treated as inflated by InnoDB BLOB overflow pages and divided down.
const INNODB_BLOB_OVERFLOW_THRESHOLD_BYTES: i64 = 8 * 1024;

/// Empirical divisor for InnoDB BLOB-page inflation.
const INNODB_BLOB_OVERFLOW_DIVISOR: i64 = 3;

/// Apply the InnoDB BLOB-overflow correction to a raw `AVG_ROW_LENGTH` value.
fn correct_innodb_avg_row_length(raw_bytes: i64) -> i64 {
    if raw_bytes > INNODB_BLOB_OVERFLOW_THRESHOLD_BYTES {
        (raw_bytes / INNODB_BLOB_OVERFLOW_DIVISOR).max(INNODB_BLOB_OVERFLOW_THRESHOLD_BYTES / 2)
    } else {
        raw_bytes
    }
}

/// The statement whose description names the columns of `query`, stopped by the server after `statement_timeout_s` seconds (0 = no limit); the hint leaves the session as it is.
fn type_probe_sql(query: &str, statement_timeout_s: u64) -> String {
    let limit = match statement_timeout_s {
        0 => String::new(),
        s => format!("/*+ MAX_EXECUTION_TIME({}) */ ", s * 1000),
    };
    format!("SELECT {limit}* FROM ({query}) AS _rivet_type_probe LIMIT 0")
}

/// The columns of `query` read as a derived table, described within `statement_timeout_s` seconds.
fn derived_columns(
    conn: &mut mysql::PooledConn,
    query: &str,
    statement_timeout_s: u64,
) -> Result<Vec<mysql::Column>> {
    let result = conn
        .exec_iter(type_probe_sql(query, statement_timeout_s), ())
        .my()?;
    Ok(result.columns().as_ref().to_vec())
}

/// The delivered type of every column of a run that reads `query` as a derived table.
pub fn type_mappings_on(
    conn: &mut mysql::PooledConn,
    query: &str,
    column_overrides: &ColumnOverrides,
    statement_timeout_s: u64,
) -> Result<Vec<crate::types::TypeMapping>> {
    mappings_of(
        &derived_columns(conn, query, statement_timeout_s)?,
        column_overrides,
    )
}

/// The delivered type of every column of a run that sends `query` itself: a derived table stores a literal in a column of another type.
fn statement_mappings_on(
    conn: &mut mysql::PooledConn,
    query: &str,
    column_overrides: &ColumnOverrides,
    statement_timeout_s: u64,
) -> Result<Vec<crate::types::TypeMapping>> {
    if seeded!("mysql-check-describes-a-derived-table", true, false) {
        return type_mappings_on(conn, query, column_overrides, statement_timeout_s);
    }
    let statement = conn.prep(query).my()?;
    let columns = statement.columns().to_vec();
    conn.close(statement).my()?;
    mappings_of(&columns, column_overrides)
}

/// The delivered type of each of the described `columns`.
fn mappings_of(
    columns: &[mysql::Column],
    column_overrides: &ColumnOverrides,
) -> Result<Vec<crate::types::TypeMapping>> {
    columns
        .iter()
        .map(|col| {
            let native = mysql_native_type_name(col);
            let rivet = crate::types::resolve_column(
                &MysqlEngine,
                column_overrides,
                col.name_str().as_ref(),
                &native,
                || mysql_type_to_rivet(col),
            )?;
            let source = crate::types::SourceColumn::simple(col.name_str().as_ref(), native, true);
            Ok(mysql_mapping(&source, rivet))
        })
        .collect()
}

/// The database a bare table name is read in: the one the URL opened, `None` when it named none.
pub(crate) fn current_database(conn: &mut mysql::PooledConn) -> mysql::Result<Option<String>> {
    if seeded!("mysql-no-database-read-as-text", true, false) {
        return conn.query_first("SELECT DATABASE()");
    }
    Ok(conn
        .query_first::<Option<String>, _>("SELECT DATABASE()")?
        .flatten())
}

/// The primary key's column when the key is one integer column.
fn single_int_key(
    conn: &mut mysql::PooledConn,
    schema: &str,
    table: &str,
) -> Result<Option<String>> {
    let pk_first: Option<(String,)> = conn
        .exec_first(
            "SELECT COLUMN_NAME \
         FROM information_schema.STATISTICS \
         WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND INDEX_NAME = 'PRIMARY' AND SEQ_IN_INDEX = 1",
            (schema, table),
        )
        .my()?;

    let Some((col,)) = pk_first else {
        return Ok(None);
    };
    let composite: Option<(String,)> = conn
        .exec_first(
            "SELECT COLUMN_NAME FROM information_schema.STATISTICS \
         WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND INDEX_NAME = 'PRIMARY' AND SEQ_IN_INDEX = 2 \
         LIMIT 1",
            (schema, table),
        )
        .my()?;
    if composite.is_some() {
        log::debug!(target: "rivet::source::mysql",
            "introspect_mysql_table: composite PK on {schema}.{table} — skipping auto-resolve"
        );
        return Ok(None);
    }
    let type_row: Option<(String,)> = conn
        .exec_first(
            "SELECT DATA_TYPE FROM information_schema.COLUMNS \
         WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND COLUMN_NAME = ?",
            (schema, table, &col),
        )
        .my()?;
    Ok(match type_row.map(|(t,)| t.to_ascii_lowercase()) {
        Some(t) if is_mysql_integer_type(&t) => Some(col),
        Some(t) => {
            log::debug!(target: "rivet::source::mysql",
                "introspect_mysql_table: PK '{col}' on {schema}.{table} has non-int type '{t}' — skipping auto-resolve"
            );
            None
        }
        None => None,
    })
}

/// Whether the table bound to the last `?` of the schema `in` is a MERGE table: each of the tables it reads holds its keys alone. MySQL 5.7 opens every table of the server for a name that is not a constant of the question.
macro_rules! key_of_each_part {
    ($in:literal, $name:literal) => {
        concat!(
            "EXISTS (SELECT 1 FROM information_schema.TABLES m WHERE m.TABLE_SCHEMA = ",
            $in,
            " AND m.TABLE_NAME = ",
            $name,
            " AND m.ENGINE = 'MRG_MYISAM')"
        )
    };
}
pub(crate) use key_of_each_part;

/// Probe `information_schema` for stats chunked-mode planning needs.
fn introspect_mysql_on(
    conn: &mut mysql::PooledConn,
    qualified_table: TableName<'_>,
) -> Result<crate::source::TableIntrospection> {
    let (schema, table) = qualified_table.schema_and_name();
    let schema = match schema {
        Some(schema) => schema.to_string(),
        None => match current_database(conn).my()? {
            Some(database) => database,
            None => crate::rivet_bail!(
                crate::error::codes::CONFIG_SOURCE_URL_INVALID,
                "mysql: the source URL names no database, so `{qualified_table}` could be in any of \
                 them; write `table: <database>.{qualified_table}`, or name the database in \
                 `source.url`"
            ),
        },
    };

    let row_stats: Option<(i64, i64, i64)> = conn
        .exec_first(
            "SELECT CAST(IFNULL(TABLE_ROWS, 0) AS SIGNED), \
                CAST(IFNULL(AVG_ROW_LENGTH, 0) AS SIGNED), \
                CAST(IFNULL(DATA_LENGTH, 0) AS SIGNED) \
         FROM information_schema.TABLES \
         WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
            (&schema, &table),
        )
        .my()?;
    let (row_estimate, avg_row_bytes) = match row_stats {
        Some((rows, avg, data_len)) => mysql_row_stats(rows, avg, data_len),
        None => (0, None),
    };

    let single_int_pk = single_int_key(conn, &schema, table)?;

    let keyset_rows: Vec<(String, String, String)> = conn
        .exec(
            concat!(
                "SELECT s.COLUMN_NAME, s.INDEX_NAME, c.IS_NULLABLE \
         FROM information_schema.STATISTICS s \
         JOIN information_schema.COLUMNS c \
           ON c.TABLE_SCHEMA = s.TABLE_SCHEMA AND c.TABLE_NAME = s.TABLE_NAME \
              AND c.COLUMN_NAME = s.COLUMN_NAME \
         WHERE s.TABLE_SCHEMA = ? AND s.TABLE_NAME = ? AND s.NON_UNIQUE = 0 \
           AND s.SEQ_IN_INDEX = 1 \
           AND NOT EXISTS ( \
             SELECT 1 FROM information_schema.STATISTICS s2 \
             WHERE s2.TABLE_SCHEMA = s.TABLE_SCHEMA AND s2.TABLE_NAME = s.TABLE_NAME \
               AND s2.INDEX_NAME = s.INDEX_NAME AND s2.SEQ_IN_INDEX = 2) \
           AND NOT ",
                key_of_each_part!("?", "?")
            ),
            (&schema, &table, &schema, &table),
        )
        .my()?;
    let keyset_keys = crate::keyset_keys_primary_first(&mysql_keyset_columns(keyset_rows));

    let int_columns: Vec<String> = conn
        .exec::<(String,), _, _>(
            "SELECT COLUMN_NAME FROM information_schema.COLUMNS \
             WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? \
               AND DATA_TYPE IN ('tinyint', 'smallint', 'mediumint', 'int', 'bigint')",
            (&schema, &table),
        )
        .my()?
        .into_iter()
        .map(|(c,)| c)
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

/// The row count and the bytes one row takes, from a table's `information_schema.TABLES` row.
fn mysql_row_stats(rows: i64, avg: i64, data_len: i64) -> (i64, Option<i64>) {
    let row_count = rows.max(0);
    let raw_per_row = if avg > 0 {
        Some(avg)
    } else if row_count > 0 {
        Some(data_len / row_count)
    } else {
        None
    };
    let per_row = raw_per_row.map(correct_innodb_avg_row_length);
    (row_count, per_row.filter(|b| *b > 0))
}

/// Whether a lower-cased MySQL `DATA_TYPE` is of the integer family, the only one a range chunk may slice.
fn is_mysql_integer_type(data_type: &str) -> bool {
    matches!(
        data_type,
        "tinyint" | "smallint" | "mediumint" | "int" | "bigint"
    )
}

/// The NOT NULL columns among (column, index name, IS_NULLABLE) rows, each with whether its index is the primary key.
fn mysql_keyset_columns(rows: Vec<(String, String, String)>) -> Vec<(String, bool)> {
    rows.into_iter()
        .filter(|(_, _, is_nullable)| is_nullable.eq_ignore_ascii_case("NO"))
        .map(|(col, index_name, _)| (col, index_name == "PRIMARY"))
        .collect()
}

fn build_mysql_ssl_opts(cfg: &TlsConfig) -> SslOpts {
    let mut ssl = SslOpts::default();
    if let Some(path) = cfg.ca_file.as_ref().filter(|_| cfg.checks_certificate()) {
        ssl = ssl.with_root_cert_path(Some(std::path::PathBuf::from(path)));
    }
    match cfg.mode {
        TlsMode::Require => {
            ssl = ssl
                .with_danger_accept_invalid_certs(true)
                .with_danger_skip_domain_validation(true);
        }
        TlsMode::VerifyCa => {
            ssl = ssl.with_danger_skip_domain_validation(true);
        }
        TlsMode::VerifyFull => {}
        TlsMode::Disable => {}
    }
    if cfg.accept_invalid_certs {
        ssl = ssl.with_danger_accept_invalid_certs(true);
    }
    if cfg.accept_invalid_hostnames {
        ssl = ssl.with_danger_skip_domain_validation(true);
    }
    ssl
}

/// Refuse a session whose clock is not UTC after rivet set `time_zone = '+00:00'`.
fn refuse_a_session_off_utc(zone: &str, offset_s: i64) -> Result<()> {
    if offset_s == 0 || seeded!("mysql-session-off-utc-read", !zone.is_empty(), false) {
        return Ok(());
    }
    let hours = to_f64(offset_s) / 3600.0;
    crate::rivet_bail!(
        crate::error::codes::SOURCE_SESSION_TIME_ZONE_NOT_APPLIED,
        "mysql: after `SET time_zone = '+00:00'` the session that reads is at `{zone}`, \
         {hours:+} h from UTC: the SET did not reach the backend connection (a proxy such as \
         ProxySQL answered it without forwarding it, or sent the read to another backend), so \
         every TIMESTAMP would be written {hours:+} h off as UTC. Nothing was read. Set \
         `default_time_zone = '+00:00'` on the server, let the proxy keep rivet's session \
         variables on one backend (ProxySQL: session-variable tracking, no multiplexing for \
         rivet's user), or connect rivet to MySQL directly."
    )
}

#[cfg(test)]
mod session_time_zone_tests {
    #[test]
    fn a_session_off_utc_is_refused_by_code_and_a_utc_one_reads() {
        crate::mysql::refuse_a_session_off_utc("+00:00", 0).unwrap();
        crate::mysql::refuse_a_session_off_utc("SYSTEM", 0).unwrap();
        for (zone, offset, hours) in [
            ("SYSTEM", 10_800, "+3 h"),
            ("+03:00", 10_800, "+3 h"),
            ("-05:30", -19_800, "-5.5 h"),
        ] {
            let err = crate::mysql::refuse_a_session_off_utc(zone, offset).unwrap_err();
            assert_eq!(
                crate::error::error_code(&err),
                Some("RIVET_SOURCE_SESSION_TIME_ZONE_NOT_APPLIED")
            );
            assert_eq!(crate::error::classify_exit(&err), 5);
            let text = format!("{err:#}");
            assert!(text.contains(hours), "{text}");
            assert!(
                text.contains(zone) && text.contains("default_time_zone"),
                "{text}"
            );
        }
    }
}

/// The server defaults a session is derived from, read once per pool.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ServerDefaults {
    sql_mode: String,
    limits: SessionLimits,
}

/// The two time limits of a session, in the server's own units.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct SessionLimits {
    max_exec_ms: u64,
    lock_wait_s: u64,
}

impl SessionLimits {
    /// `limits` as this server takes them; one that is off is the server's own from `defaults`.
    fn of(limits: crate::tuning::StatementLimits, defaults: Self) -> Self {
        let or = |asked: u64, server: u64| if asked > 0 { asked } else { server };
        Self {
            max_exec_ms: or(limits.statement_timeout_s * 1000, defaults.max_exec_ms),
            lock_wait_s: or(limits.lock_timeout_s, defaults.lock_wait_s),
        }
    }
}

/// Reads the server's `sql_mode` and `max_execution_time` without a `@@` variable, whose read makes ProxySQL stop multiplexing the session.
const SERVER_DEFAULTS: &str = "SHOW GLOBAL VARIABLES WHERE Variable_name IN ('sql_mode', 'max_execution_time', 'lock_wait_timeout')";

/// The session clock's offset from UTC, read without a session variable so a multiplexing proxy keeps multiplexing.
const SESSION_OFFSET: &str = "SELECT TIMESTAMPDIFF(SECOND, UTC_TIMESTAMP(6), NOW(6))";

/// The session settings of one pool's connections.
#[derive(Debug, Default)]
struct SessionPlan {
    /// Whether the pool keeps a connection's session when it is handed back (rivet's own pool).
    keeps_session: bool,
    defaults: std::sync::OnceLock<ServerDefaults>,
    given: std::sync::Mutex<std::collections::HashMap<u32, SessionLimits>>,
    answered: std::sync::Mutex<Option<(mysql::PooledConn, std::time::Instant)>>,
    limits: std::sync::Mutex<crate::tuning::StatementLimits>,
}

/// How long a connection that answered may lie unused and be taken for a live one.
const ASK_AFTER_IDLE: std::time::Duration = std::time::Duration::from_secs(1);

impl SessionPlan {
    /// The limits of the export this source plans; none until it is told.
    fn limits(&self) -> crate::tuning::StatementLimits {
        *self.limits.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// [`SessionPlan::limits`] with `statement_timeout_s` as the statement limit (0 = the server's).
    fn limits_within(&self, statement_timeout_s: u64) -> crate::tuning::StatementLimits {
        crate::tuning::StatementLimits {
            statement_timeout_s,
            ..self.limits()
        }
    }

    /// The limits connection `id` still holds, or `None` when it must be set from scratch.
    fn given(&self, id: u32) -> Option<SessionLimits> {
        if seeded!("mysql-session-set-per-chunk", true, !self.keeps_session) {
            return None;
        }
        self.given
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&id)
            .copied()
    }

    /// The connection that answered within [`ASK_AFTER_IDLE`]; an older one goes back to the pool.
    fn take_answered(&self) -> Option<mysql::PooledConn> {
        let kept = self
            .answered
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        kept.filter(|(_, at)| at.elapsed() <= ASK_AFTER_IDLE)
            .map(|(conn, _)| conn)
    }

    /// Keep `conn`, which answered now, for the next question; the one kept before goes back to the pool, and so does `conn` when the pool is a caller's own, who may wait for it.
    fn keep_answered(&self, conn: mysql::PooledConn) {
        if !self.keeps_session {
            return;
        }
        let kept = Some((conn, std::time::Instant::now()));
        let before = std::mem::replace(
            &mut *self.answered.lock().unwrap_or_else(|e| e.into_inner()),
            kept,
        );
        drop(before);
    }

    /// Record that connection `id` was given `limits`.
    fn record(&self, id: u32, limits: SessionLimits) {
        self.given
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id, limits);
    }

    /// The server defaults, read on `conn` the first time they are asked for.
    fn defaults(&self, conn: &mut mysql::PooledConn) -> Result<ServerDefaults> {
        if let Some(d) = self.defaults.get() {
            return Ok(d.clone());
        }
        let rows: Vec<(String, String)> = conn.query(SERVER_DEFAULTS).my()?;
        let value = |name: &str| {
            rows.iter()
                .find(|(n, _)| n.eq_ignore_ascii_case(name))
                .map(|(_, v)| v.clone())
        };
        let number = |name: &str| value(name).and_then(|v| v.parse().ok()).unwrap_or(0);
        let read = ServerDefaults {
            sql_mode: value("sql_mode").unwrap_or_default(),
            limits: SessionLimits {
                max_exec_ms: number("max_execution_time"),
                lock_wait_s: number("lock_wait_timeout"),
            },
        };
        Ok(self.defaults.get_or_init(|| read).clone())
    }
}

/// The server's `sql_mode` without `NO_BACKSLASH_ESCAPES`, which the inline keyset boundary literals need off.
fn wanted_sql_mode(global: &str) -> String {
    global
        .split(',')
        .map(str::trim)
        .filter(|m| !m.is_empty() && !m.eq_ignore_ascii_case("NO_BACKSLASH_ESCAPES"))
        .collect::<Vec<_>>()
        .join(",")
}

/// The literal SETs a connection needs: the clock and the mode the first time (`given` is `None`), and each limit this read wants other than the connection holds.
fn session_sets(
    defaults: &ServerDefaults,
    given: Option<SessionLimits>,
    wanted: SessionLimits,
) -> Vec<String> {
    let mut sets = Vec::new();
    if given.is_none() {
        sets.push("SET time_zone = '+00:00'".to_string());
        sets.push(format!(
            "SET SESSION sql_mode = '{}'",
            wanted_sql_mode(&defaults.sql_mode)
                .replace('\\', "\\\\")
                .replace('\'', "''")
        ));
    }
    if given.map(|g| g.max_exec_ms) != Some(wanted.max_exec_ms) {
        sets.push(format!(
            "SET SESSION max_execution_time = {}",
            wanted.max_exec_ms
        ));
    }
    if given.unwrap_or(defaults.limits).lock_wait_s != wanted.lock_wait_s {
        sets.push(format!(
            "SET SESSION lock_wait_timeout = {}",
            wanted.lock_wait_s
        ));
    }
    sets
}

/// A pooled connection in the session a read needs.
struct MysqlSessionGuard<'a> {
    conn: &'a mut mysql::PooledConn,
}

impl<'a> MysqlSessionGuard<'a> {
    /// Bring the session to what a read needs and refuse one whose clock is not UTC.
    fn apply(
        conn: &'a mut mysql::PooledConn,
        plan: &SessionPlan,
        limits: crate::tuning::StatementLimits,
    ) -> Result<Self> {
        let guard = Self::apply_for_catalog(conn, plan, limits)?;
        let offset_s: i64 = guard.conn.query_first(SESSION_OFFSET).my()?.unwrap_or(0);
        if offset_s != 0 {
            let zone: Option<String> = guard.conn.query_first("SELECT @@session.time_zone").my()?;
            refuse_a_session_off_utc(zone.as_deref().unwrap_or(""), offset_s)?;
        }
        Ok(guard)
    }

    /// Bring the session to what a catalog question needs, whose answer holds no time.
    fn apply_for_catalog(
        conn: &'a mut mysql::PooledConn,
        plan: &SessionPlan,
        limits: crate::tuning::StatementLimits,
    ) -> Result<Self> {
        let defaults = plan.defaults(conn)?;
        let wanted = SessionLimits::of(limits, defaults.limits);
        let id = conn.connection_id();
        let sets = session_sets(&defaults, plan.given(id), wanted);
        for set in &sets {
            conn.query_drop(set).my()?;
        }
        plan.record(id, wanted);
        Ok(Self { conn })
    }

    fn conn(&mut self) -> &mut mysql::PooledConn {
        self.conn
    }
}

#[cfg(test)]
mod current_database_tests {
    use crate::mysql::fake_server;
    use crate::source::Source as _;

    /// A source whose `SELECT DATABASE()` answers `database`.
    fn opened(database: Option<&'static str>) -> crate::mysql::MysqlSource {
        let url = fake_server::answering("DATABASE()", database);
        crate::mysql::MysqlSource::connect(&url).expect("connect to the fake server")
    }

    /// The database the URL opened is read as text, and none as none.
    #[test]
    fn the_current_database_is_read_whether_or_not_the_url_names_one() {
        for database in [Some("shop"), None] {
            let mut conn = opened(database).pool.get_conn().expect("a connection");
            let read = crate::mysql::current_database(&mut conn).expect("the answer is read");
            assert_eq!(read.as_deref(), database);
        }
    }

    /// A session whose clock is off UTC is refused before a read, one on UTC is read.
    #[test]
    fn a_session_off_utc_reads_nothing() {
        for (offset, reads) in [("0", true), ("7200", false)] {
            let url = fake_server::answering("TIMESTAMPDIFF", Some(offset));
            let mut source = crate::mysql::MysqlSource::connect(&url).expect("connect");
            assert_eq!(
                source
                    .query_scalar(&crate::sql::Statement::in_test("SELECT 1"))
                    .is_ok(),
                reads,
                "{offset}"
            );
        }
    }

    /// Without a database a bare table name is refused by code, and the remedy names the table.
    #[test]
    fn a_bare_table_name_without_a_database_is_refused_by_code() {
        let err = opened(None)
            .introspect_for_chunking(crate::sql::TableName::written("orders"))
            .unwrap_err();
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_CONFIG_SOURCE_URL_INVALID"),
            "{err:#}"
        );
        assert!(
            format!("{err:#}").contains("`table: <database>.orders`"),
            "{err:#}"
        );
    }
}

#[cfg(test)]
mod slot_tests {
    use crate::mysql::fake_server;
    use crate::source::Source as _;

    /// A MySQL source has no replication slot to ask after: the question is refused by code.
    #[test]
    fn a_mysql_source_refuses_a_replication_slot_question() {
        let url = fake_server::answering_counts("1");
        let mut mysql =
            crate::mysql::MysqlSource::connect(&url).expect("connect to the fake server");
        let err = mysql.replication_slot_exists("s").unwrap_err();
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_CONFIG_SOURCE_MODE_UNSUPPORTED"),
            "{err:#}"
        );
    }
}

#[cfg(test)]
mod session_set_tests {
    use crate::mysql::proxy::MysqlProxyKind;
    use crate::mysql::{
        MysqlSource, ServerDefaults, SessionLimits, session_opts, session_sets, wanted_sql_mode,
    };
    use mysql::{Opts, OptsBuilder, Pool, PoolConstraints, PoolOpts};

    fn defaults() -> ServerDefaults {
        ServerDefaults {
            sql_mode: "STRICT_TRANS_TABLES,NO_BACKSLASH_ESCAPES".into(),
            limits: SERVER,
        }
    }

    /// The server's own limits: no statement timeout, a year for a metadata lock.
    const SERVER: SessionLimits = SessionLimits {
        max_exec_ms: 0,
        lock_wait_s: 31_536_000,
    };

    /// The session limits of a read with these two settings.
    fn limits(statement_timeout_s: u64, lock_timeout_s: u64) -> SessionLimits {
        let asked = crate::tuning::StatementLimits {
            statement_timeout_s,
            lock_timeout_s,
            ..Default::default()
        };
        SessionLimits::of(asked, SERVER)
    }

    /// A new connection gets three literal SETs and a lock limit; a reused one none, or one for each limit that changes.
    #[test]
    fn a_connection_is_set_once_by_literals_and_again_only_for_another_limit() {
        let held = Some(limits(300, 0));
        assert_eq!(
            session_sets(&defaults(), None, limits(300, 0)),
            [
                "SET time_zone = '+00:00'",
                "SET SESSION sql_mode = 'STRICT_TRANS_TABLES'",
                "SET SESSION max_execution_time = 300000",
            ]
        );
        assert!(session_sets(&defaults(), held, limits(300, 0)).is_empty());
        assert_eq!(
            session_sets(&defaults(), held, limits(0, 0)),
            ["SET SESSION max_execution_time = 0"],
            "an export without a timeout gets the server's back, as a literal"
        );
        assert_eq!(
            session_sets(&defaults(), held, limits(300, 30)),
            ["SET SESSION lock_wait_timeout = 30"]
        );
        assert!(session_sets(&defaults(), Some(SERVER), limits(0, 0)).is_empty());
        for sql in session_sets(&defaults(), None, limits(1, 1)) {
            assert!(!sql.contains('@'), "a literal, never an expression: {sql}");
        }
    }

    /// The driver's options read no `@@` at the handshake.
    #[test]
    fn the_session_options_ask_the_server_for_no_variable() {
        let opts = Opts::from(session_opts(OptsBuilder::new()));
        assert!(!opts.get_prefer_socket());
        assert_eq!(opts.get_max_allowed_packet(), Some(1_073_741_824));
    }

    /// A source over rivet's own pool keeps each connection's settings, so a reused connection is not set again.
    #[test]
    fn only_a_pool_that_keeps_sessions_skips_the_sets_on_a_reused_connection() {
        let pool = || {
            let lazy = PoolOpts::default()
                .with_constraints(PoolConstraints::new(0, 1).expect("valid pool constraints"));
            Pool::new(
                OptsBuilder::new()
                    .ip_or_hostname(Some("127.0.0.1"))
                    .tcp_port(1)
                    .pool_opts(lazy),
            )
            .expect("a pool with no minimum dials nothing")
        };
        for keeps in [true, false] {
            let source =
                MysqlSource::with_kind(pool(), "mysql://server", keeps, MysqlProxyKind::Direct);
            let plan = &source.session;
            assert_eq!(plan.keeps_session, keeps);
            assert_eq!(plan.given(7), None, "a new connection is set");
            plan.record(7, limits(300, 30));
            let again = session_sets(&defaults(), plan.given(7), limits(300, 30));
            assert_eq!(again.is_empty(), keeps, "keeps_session={keeps}: {again:?}");
        }
    }

    #[test]
    fn the_wanted_sql_mode_is_the_servers_without_no_backslash_escapes() {
        assert_eq!(wanted_sql_mode("NO_BACKSLASH_ESCAPES"), "");
        assert_eq!(
            wanted_sql_mode("ANSI_QUOTES,no_backslash_escapes,STRICT_ALL_TABLES"),
            "ANSI_QUOTES,STRICT_ALL_TABLES"
        );
        assert_eq!(wanted_sql_mode(""), "");
    }
}

/// Whether the server stopped the statement at its time limit: ER_QUERY_TIMEOUT of MySQL, ER_STATEMENT_TIMEOUT of MariaDB.
fn is_statement_timeout(e: &mysql::Error) -> bool {
    matches!(e, mysql::Error::MySqlError(db) if matches!(db.code, 3024 | 1969))
}

/// `e` as the typed statement timeout when the server stopped a read that ran under `statement_timeout_s`.
fn timed_out(e: anyhow::Error, statement_timeout_s: u64) -> anyhow::Error {
    let stopped = e
        .downcast_ref::<mysql::Error>()
        .is_some_and(is_statement_timeout);
    if stopped && statement_timeout_s > 0 {
        return crate::StatementDurationTimeout::mysql(statement_timeout_s).into();
    }
    e
}

/// Execute the MySQL query and stream results to sink.
fn mysql_run_export(
    conn: &mut mysql::PooledConn,
    sample_pool: Option<Pool>,
    sql: &str,
    cursor_param: Option<&str>,
    request: &crate::ExportRequest<'_>,
    sink: &mut dyn crate::BatchSink,
) -> Result<usize> {
    let (tuning, column_overrides) = (request.tuning, request.column_overrides);
    let wrap_timeout = |e: mysql::Error| {
        timed_out(
            anyhow::Error::met(&codes::SOURCE_QUERY_FAILED, &MYSQL, e),
            tuning.statement_timeout_s,
        )
    };

    let uuid_keys = uuid_keys_on(conn, request)?;
    let statement = conn.prep(sql).map_err(wrap_timeout)?;
    request.tell(
        &|declared| mappings_of(&statement.columns(), declared),
        Some(crate::source::Finer::default()),
    )?;
    let (of, markers) = (statement.columns(), statement.num_params());
    let binds = seek_bind::seek_binds(&of, markers, request.incremental, cursor_param);
    let mut result = conn.exec_iter(&statement, binds).map_err(wrap_timeout)?;
    let columns = result.columns().as_ref().to_vec();

    let (schema, arrow_types) = mysql_schema_and_arrow_types(&columns, column_overrides)?;
    let schema = Arc::new(schema);

    sink.on_schema(schema.clone())?;

    let configured_batch_size = tuning.effective_batch_size(Some(&schema));
    let mut ctl = AdaptiveBatchController::new(tuning, configured_batch_size);
    ctl.seed_pressure(if tuning.adaptive {
        sample_pool
            .as_ref()
            .and_then(mysql_sample_extraction_pressure)
    } else {
        None
    });
    let row_set = result.iter().ok_or_else(|| {
        anyhow::Error::new(crate::error::CodedError::new(
            crate::error::codes::INTERNAL_SOURCE_INVARIANT,
            "no result set".to_string(),
        ))
    })?;
    let mut held = Held::default();
    let mut total_rows: usize = 0;
    let (max_value_bytes, described) = (tuning.max_value_bytes(), (&schema, &arrow_types[..]));

    for row_result in row_set {
        let row = row_result.map_err(wrap_timeout)?;
        let bytes = arrow_convert::row_bytes(&row);
        if held.takes(row, bytes, ctl.target()) {
            total_rows += held.rows().len();
            let batch = batch_sorted_by(&uuid_keys, described, held.rows(), max_value_bytes)?;
            for (column, n) in nulled_dates(&schema, &arrow_types, held.rows()) {
                sink.note_nulled(&column, n);
            }
            held.clear();

            ctl.cap_from_first_batch(
                FirstBatch::of(&batch),
                &CapRule::for_engine(SqlEngine::Mysql, tuning.batch_size_memory_mb),
            );

            sink.on_batch(&batch)?;
            ctl.throttle(batch.num_rows());
            if ctl.completes_portion(batch.num_rows()) {
                if let Some((new, under_pressure)) = ctl.after_batch(|| {
                    sample_pool
                        .as_ref()
                        .and_then(mysql_sample_extraction_pressure)
                }) {
                    log::info!(target: "rivet::source::mysql",
                        "adaptive batch size → {} ({})",
                        new,
                        if under_pressure {
                            "pressure"
                        } else {
                            "recovery"
                        }
                    );
                }

                log::info!(target: "rivet::source::mysql", "fetched {} rows so far...", total_rows);
            }
        }
    }

    if !held.rows().is_empty() {
        total_rows += held.rows().len();
        let batch = batch_sorted_by(&uuid_keys, described, held.rows(), max_value_bytes)?;
        for (column, n) in nulled_dates(&schema, &arrow_types, held.rows()) {
            sink.note_nulled(&column, n);
        }
        sink.on_batch(&batch)?;
    }

    drop(result);
    Ok(total_rows)
}

/// Whether the description `columns` of a statement says its column `name` may hold NULL; `None` when it has none of that name.
fn described_nullable(columns: &[mysql::Column], name: &str) -> Option<bool> {
    let column = column_named(columns, |c| c.name_str(), name)?;
    let not_null = mysql::consts::ColumnFlags::NOT_NULL_FLAG;
    Some(!column.flags().contains(not_null))
}

impl Catalog for MysqlSource {
    fn type_mappings(
        &mut self,
        query: &crate::sql::Statement,
        column_overrides: &ColumnOverrides,
    ) -> Result<Vec<crate::types::TypeMapping>> {
        let columns = self.within_limits(|conn, seconds| derived_columns(conn, query, seconds))?;
        let mappings = mappings_of(&columns, column_overrides);
        self.described.keep(query, columns);
        mappings
    }

    fn statement_mappings(
        &mut self,
        query: &crate::sql::Statement,
        column_overrides: &ColumnOverrides,
    ) -> Result<Vec<crate::types::TypeMapping>> {
        self.within_limits(|conn, seconds| {
            statement_mappings_on(conn, query, column_overrides, seconds)
        })
    }

    fn primary_key(&mut self, table: TableName<'_>) -> Result<Option<Vec<String>>> {
        let bare = table.as_written().replace('`', "");
        let (schema, name) = TableName::written(&bare).schema_and_name();
        let cols: Vec<String> = self.ask(|conn| {
            let limits = self.session.limits().for_questions();
            let mut guard = MysqlSessionGuard::apply_for_catalog(conn, &self.session, limits)?;
            let verbatim = guard.conn().no_backslash_escape();
            let written = |name: Option<&str>| mysql::Value::from(name).as_sql(verbatim);
            let sql = format!(
                concat!(
                    "SELECT COLUMN_NAME FROM information_schema.KEY_COLUMN_USAGE \
                     WHERE CONSTRAINT_NAME = 'PRIMARY' \
                     AND TABLE_SCHEMA = COALESCE({schema}, DATABASE()) \
                     AND TABLE_NAME = {name} AND NOT ",
                    key_of_each_part!("COALESCE({schema}, DATABASE())", "{name}"),
                    " ORDER BY ORDINAL_POSITION"
                ),
                schema = written(schema),
                name = written(Some(name))
            );
            let sql = seeded!(
                "unheld-key-told-as-a-key",
                sql.replace("MRG_MYISAM", "-"),
                sql
            );
            guard.conn().query(sql).my()
        })?;
        Ok(crate::source::split_key_list(Some(cols.join("\u{1f}"))))
    }

    fn readable_columns(&mut self, table: TableName<'_>) -> Result<Option<ReadableColumns>> {
        let tables = [table.as_written().to_string()];
        let mut conn = self.conn()?;
        cdc::account_grants::readable_for_batch(conn.as_mut(), &tables)
            .map(|mut readable| readable.remove(table.as_written()))
    }

    fn column_nullable(
        &mut self,
        query: &crate::sql::Statement,
        column: &str,
    ) -> Result<Answer<(), HoldsNull>> {
        let columns = match self.described.take(query) {
            Some(columns) => columns,
            None => self.within_limits(|conn, seconds| derived_columns(conn, query, seconds))?,
        };
        Ok(nullability(described_nullable(&columns, column)))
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
        _query: &crate::sql::Statement,
        _cursor: Option<&crate::source::cursor_plan::IncrementalCursorPlan>,
    ) -> Result<()> {
        Ok(())
    }

    fn native_column_types(&mut self, table: TableName<'_>) -> Result<Vec<(String, String)>> {
        let mut conn = self.conn()?;
        let (schema, bare) = table.schema_and_name();
        let schema = match schema {
            Some(schema) => schema.to_string(),
            None => current_database(&mut conn).my()?.unwrap_or_default(),
        };
        conn.exec(
            "SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS \
             WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
            (&schema, bare),
        )
        .my()
    }

    fn filled_without_a_change(
        &mut self,
        table: TableName<'_>,
        added: &[String],
        under_grants: bool,
    ) -> Result<Vec<crate::source::catalog::Filled>> {
        if under_grants {
            return Ok(Vec::new());
        }
        let mut conn = self.conn()?;
        added_columns::filled_without_a_change(conn.as_mut(), table, added)
    }

    fn column_marks(
        &mut self,
        table: TableName<'_>,
    ) -> Result<Vec<crate::source::catalog::ColumnMark>> {
        let mut conn = self.conn()?;
        column_alters::marks(conn.as_mut(), table)
    }

    fn captured_relations(
        &mut self,
        captured: &[String],
    ) -> Result<Vec<Option<Vec<crate::sql::NamePart>>>> {
        let own = self.own_database()?;
        self.ask(|conn| cdc_names::captured_relations(conn.as_mut(), &own, captured))
    }

    fn schemas_of(
        &mut self,
        relations: &[Vec<crate::sql::NamePart>],
    ) -> Result<Vec<Option<crate::sql::FoundRelation>>> {
        let own = self.own_database()?;
        let mut end = self.log_end.take();
        let found = self.ask(|conn| same_table::found(conn.as_mut(), &own, relations, &mut end));
        self.log_end = end;
        found
    }

    fn same_table(
        &mut self,
        table: &[crate::sql::NamePart],
        was: &crate::sql::Sighting,
        now: &crate::sql::Sighting,
    ) -> Result<Answer<(), crate::source::catalog::Replaced>> {
        let own = self.own_database()?;
        let mut logged = self.logged.take();
        let dial = || Ok(self.conn()?.unwrap());
        let told = same_table::answered(dial, &mut logged, (&own, table), (was, now));
        self.logged = logged;
        told
    }

    fn captured_facts(
        &mut self,
        _tables: &[crate::source::catalog::CapturedTable],
    ) -> Result<Vec<Option<crate::source::catalog::CapturedFacts>>> {
        Ok(Vec::new())
    }
}

impl crate::Source for MysqlSource {
    fn limit_statements(&mut self, limits: crate::tuning::StatementLimits) -> Result<()> {
        *self
            .session
            .limits
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = limits;
        Ok(())
    }

    fn pin_incarnation(&mut self, _collection: &str, _incarnation: &str) {}

    fn key_sampler(&mut self) -> Option<&mut dyn crate::source::KeySampler> {
        None
    }

    fn renew(&mut self, _ask: bool) -> bool {
        self.limit_statements(crate::tuning::StatementLimits::default())
            .is_ok()
    }

    fn replication_slot_exists(&mut self, _slot: &str) -> Result<bool> {
        crate::rivet_bail!(
            crate::error::codes::CONFIG_SOURCE_MODE_UNSUPPORTED,
            "replication slots are not supported for this source"
        )
    }

    fn refuse_unstreamable(&mut self, _table: TableName<'_>) -> Result<()> {
        Ok(())
    }

    fn types(&self) -> &'static dyn crate::types::EngineTypes {
        &MysqlEngine
    }

    fn catalog(&mut self) -> &mut dyn Catalog {
        self
    }

    fn introspect_for_chunking(
        &mut self,
        qualified_table: TableName<'_>,
    ) -> Result<crate::source::TableIntrospection> {
        introspect_mysql_on(&mut self.conn()?, qualified_table)
    }

    fn export(
        &mut self,
        request: &crate::ExportRequest<'_>,
        sink: &mut dyn crate::BatchSink,
    ) -> Result<()> {
        let built: BuiltQuery = build_export_query(request, crate::sql::dialect::SqlEngine::Mysql)?;
        log::debug!(target: "rivet::source::mysql",
            "executing query (connection={}): {}",
            self.proxy_kind.log_label(),
            built.sql
        );

        let limits = request.tuning.limits();
        let sample_pool = if request.tuning.adaptive {
            Some(self.pool.clone())
        } else {
            None
        };
        let total_rows = self.ask(|conn| {
            let mut guard = MysqlSessionGuard::apply(conn, &self.session, limits)?;
            mysql_run_export(
                guard.conn(),
                sample_pool,
                &built.sql,
                built.cursor_param.as_deref(),
                request,
                sink,
            )
        })?;
        if read_no_rows(total_rows) {
            sink.on_schema(Arc::new(Schema::empty()))?;
        }
        log::info!(target: "rivet::source::mysql", "total: {} rows", total_rows);
        Ok(())
    }

    fn query_scalar(&mut self, sql: &crate::sql::Statement) -> Result<Option<String>> {
        self.scalar_within(sql, self.session.limits().question_timeout_s)
    }

    fn query_scalar_within(
        &mut self,
        sql: &crate::sql::Statement,
        statement_timeout_s: u64,
    ) -> Result<Option<String>> {
        self.scalar_within(sql, statement_timeout_s)
    }

    /// Governor FOREIGN-pressure proxy: `Innodb_log_waits` (redo-write pressure a read-only export cannot move).
    fn sample_governor_pressure(&mut self) -> Option<u64> {
        drop(self.session.take_answered());
        mysql_sample_foreign_pressure(&self.pool)
    }

    /// Snapshot the broader source-harm counters from `SHOW GLOBAL STATUS`.
    fn harm_counters(&mut self) -> Option<Vec<(String, i64)>> {
        let rows: Vec<(String, i64)> = self
            .ask(|conn| {
                conn.query(
                    "SHOW GLOBAL STATUS WHERE Variable_name IN \
             ('Innodb_rows_read', 'Innodb_buffer_pool_reads', 'Created_tmp_disk_tables', \
              'Handler_read_rnd_next', 'Innodb_row_lock_waits', 'Innodb_row_lock_time')",
                )
                .my()
            })
            .ok()?;
        if rows.is_empty() {
            return None;
        }
        Some(
            rows.into_iter()
                .map(|(k, v)| (format!("mysql_{}", k.to_lowercase()), v))
                .collect(),
        )
    }

    fn server_context(&mut self) -> Option<String> {
        let rows: Vec<(String, String)> = self
            .ask(|conn| {
                let limits = self.session.limits().for_questions();
                let mut guard = MysqlSessionGuard::apply_for_catalog(conn, &self.session, limits)?;
                guard.conn().query(
                "SHOW GLOBAL VARIABLES WHERE Variable_name IN ('version', 'max_execution_time', \
                 'sql_mode', 'time_zone', 'wait_timeout', 'max_connections')",
            ).my()
            })
            .unwrap_or_default();
        let var = |name: &str| {
            rows.iter()
                .find(|(n, _)| n.eq_ignore_ascii_case(name))
                .map(|(_, v)| v.clone())
        };
        Some(
            serde_json::json!({
                "engine": "mysql",
                "version": var("version"),
                "max_execution_time_ms": var("max_execution_time"),
                "sql_mode": var("sql_mode"),
                "time_zone": var("time_zone"),
                "wait_timeout_s": var("wait_timeout"),
                "max_connections": var("max_connections"),
            })
            .to_string(),
        )
    }
}

/// True when the read returned no rows, so the sink is handed an empty schema.
fn read_no_rows(total_rows: usize) -> bool {
    total_rows == 0
}

#[cfg(test)]
mod tests {
    /// A batch whose uuid cursor the server sorts apart from the uuid is refused; the other rows are built.
    #[test]
    fn a_uuid_cursor_in_upper_case_stops_a_case_sensitive_read() {
        use arrow::datatypes::{DataType, Field, Schema};
        let plan = crate::source::cursor_plan::IncrementalCursorPlan {
            primary_column: "k".into(),
            fallback_column: None,
            mode: crate::config::IncrementalCursorMode::SingleColumn,
            settle: None,
        };
        let tuning = crate::tuning::SourceTuning::from_config(None);
        let declared = [("k".to_string(), crate::types::RivetType::Uuid)].into();
        let asked = crate::sql::Statement::in_test("q");
        let request = crate::source::ExportRequest {
            incremental: Some(&plan),
            ..crate::source::ExportRequest::unwrapped(&asked, &tuning, &declared)
        };
        let no = |_: &str| Ok(Some("no".to_string()));
        let keys = crate::source::keyset_key::uuid_keys(
            crate::sql::dialect::SqlEngine::Mysql,
            &request,
            no,
        );
        let types = [DataType::FixedSizeBinary(16)];
        let schema =
            std::sync::Arc::new(Schema::new(vec![Field::new("k", types[0].clone(), true)]));
        let read = |text: &str| {
            let column = mysql::Column::new(mysql::consts::ColumnType::MYSQL_TYPE_VAR_STRING)
                .with_name(b"k");
            let value = mysql::Value::Bytes(text.as_bytes().to_vec());
            let rows = [mysql_common::row::new_row(
                vec![value],
                std::sync::Arc::from([column]),
            )];
            crate::mysql::batch_sorted_by(keys.as_ref().unwrap(), (&schema, &types), &rows, None)
        };
        let id = "550e8400-e29b-41d4-a716-446655440000";
        assert_eq!(read(id).unwrap().num_rows(), 1);
        let err = read(&id.to_uppercase()).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5);
    }

    /// A column is nullable when the description lacks its NOT NULL flag, and unknown when it lacks the column.
    #[test]
    fn a_described_column_is_nullable_without_the_not_null_flag() {
        use mysql::consts::{ColumnFlags, ColumnType};
        let column = |name: &str, flags| {
            let made = mysql::Column::new(ColumnType::MYSQL_TYPE_LONG);
            made.with_name(name.as_bytes()).with_flags(flags)
        };
        let columns = [
            column("a", ColumnFlags::NOT_NULL_FLAG),
            column("b", ColumnFlags::empty()),
        ];
        let said = ["a", "b", "c"].map(|name| crate::mysql::described_nullable(&columns, name));
        assert_eq!(said, [Some(false), Some(true), None]);
    }

    /// A read takes the lock limit of the export and the statement limit it names itself.
    #[test]
    fn a_read_keeps_the_exports_lock_limit_under_its_own_statement_limit() {
        use crate::tuning::StatementLimits;
        let told = StatementLimits {
            statement_timeout_s: 7,
            lock_timeout_s: 3,
            ..Default::default()
        };
        let plan = crate::mysql::SessionPlan {
            limits: std::sync::Mutex::new(told),
            ..Default::default()
        };
        assert_eq!(plan.limits(), told);
        for statement_timeout_s in [0, 5] {
            let own = StatementLimits {
                statement_timeout_s,
                ..told
            };
            assert_eq!(plan.limits_within(statement_timeout_s), own);
        }
    }

    /// A connection that answered a moment ago is taken as it is; one that lay idle or failed its last question has to answer, and a dead one is replaced.
    #[test]
    fn a_connection_has_to_answer_unless_it_did_a_moment_ago() {
        use crate::mysql::errors::My as _;
        use mysql::prelude::Queryable as _;
        let (url, greeted) = crate::mysql::fake_server::deaf_to_pings();
        let source = crate::mysql::MysqlSource::connect(&url).expect("connect");
        let ask = || source.ask(|conn| conn.query_drop("DO 1").my());
        let dialled = || greeted.load(std::sync::atomic::Ordering::SeqCst);
        ask().expect("the first question");
        let first = dialled();
        ask().expect("a question right after it");
        assert_eq!(dialled(), first, "it answered a moment ago");
        let long_ago = std::time::Instant::now()
            .checked_sub(2 * crate::mysql::ASK_AFTER_IDLE)
            .expect("a machine up for two seconds");
        source
            .session
            .answered
            .lock()
            .unwrap()
            .as_mut()
            .expect("the connection is kept")
            .1 = long_ago;
        ask().expect("a question after a pause");
        assert_eq!(dialled(), first + 1, "it lay idle");
        let failed: crate::error::Result<()> =
            source.ask(|_| crate::rivet_bail!(crate::error::codes::SOURCE_QUERY_FAILED, "no"));
        assert!(failed.is_err());
        ask().expect("a question after a failed one");
        assert_eq!(dialled(), first + 2, "its last question failed");
    }

    /// A source over a caller's pool gives the connection back after every question, so a pool of one connection serves both.
    #[test]
    fn a_callers_pool_has_its_connection_back_after_each_question() {
        use crate::mysql::errors::My as _;
        use mysql::prelude::Queryable as _;
        let (url, _greeted) = crate::mysql::fake_server::deaf_to_pings();
        let one = mysql::PoolOpts::default()
            .with_constraints(mysql::PoolConstraints::new_const::<1, 1>())
            .with_reset_connection(false);
        let opts = crate::mysql::session_opts(mysql::OptsBuilder::from_opts(
            mysql::Opts::from_url(&url).expect("a URL"),
        ));
        let pool = mysql::Pool::new(opts.pool_opts(one)).expect("a pool");
        let source = crate::mysql::MysqlSource::from_pool(pool.clone());
        source
            .ask(|conn| conn.query_drop("DO 1").my())
            .expect("a question");
        assert!(source.session.answered.lock().unwrap().is_none());
        pool.try_get_conn(std::time::Duration::from_secs(5))
            .expect("the pool has its connection");
    }

    #[test]
    fn a_read_of_no_rows_gets_an_empty_schema_and_a_read_of_one_does_not() {
        assert!(crate::mysql::read_no_rows(0));
        assert!(!crate::mysql::read_no_rows(1));
    }

    use crate::mysql::{bit_bytes_to_u64, correct_innodb_avg_row_length};

    /// The row size is the reported average, else the data length over the rows, and nothing when neither is positive.
    #[test]
    fn row_stats_prefer_the_reported_average_and_fall_back_to_data_over_rows() {
        use crate::mysql::mysql_row_stats;
        assert_eq!(mysql_row_stats(100, 50, 9_000), (100, Some(50)));
        assert_eq!(mysql_row_stats(100, 0, 9_000), (100, Some(90)));
        assert_eq!(mysql_row_stats(1, 0, 7), (1, Some(7)));
        assert_eq!(mysql_row_stats(0, 0, 9_000), (0, None));
        assert_eq!(mysql_row_stats(-5, 0, 9_000), (0, None));
        assert_eq!(
            mysql_row_stats(100, 0, 0),
            (100, None),
            "zero bytes is no estimate"
        );
        assert_eq!(
            mysql_row_stats(100, 0, 50),
            (100, None),
            "under a byte a row is no estimate"
        );
        assert_eq!(mysql_row_stats(0, 12, 0), (0, Some(12)));
        assert_eq!(
            mysql_row_stats(10, 41_000, 0),
            (10, Some(correct_innodb_avg_row_length(41_000))),
            "an off-page row length is corrected"
        );
    }

    #[test]
    fn only_the_integer_family_is_an_integer_type() {
        use crate::mysql::is_mysql_integer_type;
        for t in ["tinyint", "smallint", "mediumint", "int", "bigint"] {
            assert!(is_mysql_integer_type(t), "{t}");
        }
        for t in ["decimal", "varchar", "bit", "double", "integer", ""] {
            assert!(!is_mysql_integer_type(t), "{t}");
        }
    }

    /// A nullable column is no keyset key, and only the index named PRIMARY is the primary key.
    #[test]
    fn keyset_columns_are_the_not_null_ones_marked_by_the_primary_index() {
        use crate::mysql::mysql_keyset_columns;
        let row = |c: &str, i: &str, n: &str| (c.to_string(), i.to_string(), n.to_string());
        assert_eq!(
            mysql_keyset_columns(vec![
                row("email", "uq_email", "NO"),
                row("nick", "uq_nick", "YES"),
                row("id", "PRIMARY", "no"),
                row("code", "primary_like", "NO"),
            ]),
            [
                ("email".to_string(), false),
                ("id".to_string(), true),
                ("code".to_string(), false)
            ]
        );
    }

    #[test]
    fn a_type_probe_carries_its_limit_as_a_hint_and_none_without_one() {
        assert_eq!(
            crate::mysql::type_probe_sql("SELECT 1", 2),
            "SELECT /*+ MAX_EXECUTION_TIME(2000) */ * FROM (SELECT 1) AS _rivet_type_probe LIMIT 0"
        );
        assert_eq!(
            crate::mysql::type_probe_sql("SELECT 1", 0),
            "SELECT * FROM (SELECT 1) AS _rivet_type_probe LIMIT 0"
        );
    }

    #[test]
    fn a_statement_timeout_becomes_milliseconds_and_zero_is_no_timeout() {
        let ms = |statement_timeout_s| {
            let asked = crate::tuning::StatementLimits {
                statement_timeout_s,
                lock_timeout_s: 0,
                ..Default::default()
            };
            crate::mysql::SessionLimits::of(asked, crate::mysql::SessionLimits::default())
                .max_exec_ms
        };
        assert_eq!((ms(0), ms(1), ms(300)), (0, 1_000, 300_000));
    }

    /// The server's statement timeout is known by either error code, and no message makes another error one.
    #[test]
    fn a_statement_timeout_is_known_by_its_code_alone() {
        for (code, timeout) in [(3024, true), (1969, true), (1205, false), (1064, false)] {
            let said = mysql::Error::MySqlError(mysql::MySqlError {
                state: "HY000".into(),
                message: "Query execution was interrupted, max_execution_time exceeded".into(),
                code,
            });
            assert_eq!(crate::mysql::is_statement_timeout(&said), timeout, "{code}");
        }
    }

    #[test]
    fn the_pool_opens_one_connection_until_more_are_asked_for() {
        let constraints = crate::mysql::lean_pool_opts().constraints();
        assert_eq!((constraints.min(), constraints.max()), (1, 100));
    }

    /// Each TLS mode and each override sets exactly the driver options it names.
    #[test]
    fn tls_options_follow_the_mode_the_ca_file_and_each_override() {
        use crate::config::{TlsConfig, TlsMode};
        let opts = |cfg: TlsConfig| {
            let ssl = crate::mysql::build_mysql_ssl_opts(&cfg);
            (
                ssl.accept_invalid_certs(),
                ssl.skip_domain_validation(),
                ssl.root_cert_path()
                    .map(|p| p.to_string_lossy().into_owned()),
            )
        };
        let mode = |mode| TlsConfig {
            mode,
            ..Default::default()
        };
        assert_eq!(opts(mode(TlsMode::Require)), (true, true, None));
        assert_eq!(opts(mode(TlsMode::VerifyCa)), (false, true, None));
        assert_eq!(opts(mode(TlsMode::VerifyFull)), (false, false, None));
        assert_eq!(
            opts(TlsConfig {
                ca_file: Some("/etc/ca.pem".into()),
                ..mode(TlsMode::VerifyFull)
            }),
            (false, false, Some("/etc/ca.pem".to_string()))
        );
        assert_eq!(
            opts(TlsConfig {
                ca_file: Some("/etc/ca.pem".into()),
                ..mode(TlsMode::Require)
            }),
            (true, true, None),
            "a file nothing is checked against is not read"
        );
        assert_eq!(
            opts(TlsConfig {
                accept_invalid_certs: true,
                ..mode(TlsMode::VerifyFull)
            }),
            (true, false, None)
        );
        assert_eq!(
            opts(TlsConfig {
                accept_invalid_hostnames: true,
                ..mode(TlsMode::VerifyFull)
            }),
            (false, true, None)
        );
    }

    #[test]
    fn only_an_enforced_tls_mode_turns_on_the_driver_ssl_options() {
        use crate::config::{TlsConfig, TlsMode};
        let ssl = |mode: Option<TlsMode>| {
            let cfg = mode.map(|mode| TlsConfig {
                mode,
                ..Default::default()
            });
            let builder =
                mysql::OptsBuilder::from_opts(mysql::Opts::from_url("mysql://h/db").unwrap());
            crate::mysql::with_tls(builder, cfg.as_ref())
                .get_ssl_opts()
                .is_some()
        };
        assert!(ssl(Some(TlsMode::Require)));
        assert!(!ssl(Some(TlsMode::Disable)));
        assert!(!ssl(None));
    }

    #[test]
    fn bit_bytes_single_byte() {
        assert_eq!(bit_bytes_to_u64(&[0x00]), 0);
        assert_eq!(bit_bytes_to_u64(&[0x01]), 1);
        assert_eq!(bit_bytes_to_u64(&[0xFF]), 255);
    }

    #[test]
    fn bit_bytes_multi_byte() {
        assert_eq!(bit_bytes_to_u64(&[0x01, 0x02]), 258);
        assert_eq!(bit_bytes_to_u64(&[0xFF; 8]), u64::MAX);
    }

    #[test]
    fn bit_bytes_empty() {
        assert_eq!(bit_bytes_to_u64(&[]), 0);
    }

    #[test]
    fn bit_bytes_ascii_digit_bytes_are_bits_not_text() {
        assert_eq!(bit_bytes_to_u64(&[0x39]), 57);
        assert_eq!(bit_bytes_to_u64(&[0x31, 0x32]), 0x3132);
        assert_eq!(bit_bytes_to_u64(&[0x31, 0xFF]), 12799);
    }

    #[test]
    fn innodb_correction_below_threshold_is_identity() {
        assert_eq!(correct_innodb_avg_row_length(82), 82);
        assert_eq!(correct_innodb_avg_row_length(314), 314);
        assert_eq!(correct_innodb_avg_row_length(2_048), 2_048);
        assert_eq!(correct_innodb_avg_row_length(8 * 1024), 8 * 1024);
    }

    #[test]
    fn innodb_correction_above_threshold_divides_by_three() {
        assert_eq!(correct_innodb_avg_row_length(40_978), 40_978 / 3);
        assert_eq!(correct_innodb_avg_row_length(120_000), 40_000);
    }

    #[test]
    fn innodb_correction_does_not_undershoot_floor() {
        let just_above = 8 * 1024 + 1;
        let divided = correct_innodb_avg_row_length(just_above);
        assert!(divided >= 4 * 1024, "got {divided}");
    }
}
