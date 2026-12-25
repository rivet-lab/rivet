//! MySQL `Source` implementation.

mod arrow_convert;
pub(crate) mod cdc;
mod column_charset;
mod column_grants;
mod doctor;
mod engine_types;
mod init;
mod interface;
mod preflight;
use crate::error::codes;
use anyhow::OrCode as _;
pub use interface::MysqlEngine;
#[cfg(any(test, feature = "testkit"))]
pub(crate) mod fake_server;
mod folded_name;
mod harmless_ddl;
mod proxy;
mod statement;
#[cfg(test)]
mod statement_truth;
mod table_map_labels;

use std::sync::Arc;

use arrow::datatypes::Schema;
use mysql::prelude::*;
use mysql::{Conn, Opts, OptsBuilder, Pool, PoolConstraints, PoolOpts, SslOpts};

use crate::config::{TlsConfig, TlsMode};
use crate::error::Result;
use crate::source::batch_controller::{AdaptiveBatchController, CapRule, FirstBatch, ServerLimit};
use crate::source::catalog::Catalog;
use crate::source::cdc::ReadableColumns;
use crate::source::query::{BuiltQuery, build_export_query};
use crate::sql::TableName;
use crate::sql::dialect::SqlEngine;
use crate::tuning::SourceTuning;
use crate::types::ColumnOverrides;

#[cfg(test)]
use arrow_convert::bit_bytes_to_u64;
use arrow_convert::{
    mysql_mapping, mysql_native_type_name, mysql_schema_and_arrow_types, mysql_type_to_rivet,
    nulled_dates, rows_to_record_batch_typed,
};
use proxy::{detect_mysql_proxy_kind, warn_proxy_kind};

pub use proxy::MysqlProxyKind;

pub struct MysqlSource {
    pool: Pool,
    proxy_kind: MysqlProxyKind,
    session: std::sync::Arc<SessionPlan>,
}

/// Pool options that prevent eager pre-connection.
fn lean_pool_opts() -> PoolOpts {
    #[expect(clippy::expect_used)]
    PoolOpts::default()
        .with_constraints(PoolConstraints::new(1, 100).expect("valid pool constraints"))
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
        Self::over(pool, false)
    }

    /// A source over `pool`; `keeps_session` when the pool hands connections back unreset (rivet's own).
    fn over(pool: Pool, keeps_session: bool) -> Self {
        let proxy_kind = detect_mysql_proxy_kind(&pool);
        Self::with_kind(pool, keeps_session, proxy_kind)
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
        Ok(Self::with_kind(pool, true, proxy_kind))
    }

    /// A source over `pool`, whose proxy kind is known.
    fn with_kind(pool: Pool, keeps_session: bool, proxy_kind: MysqlProxyKind) -> Self {
        warn_proxy_kind(proxy_kind);
        Self {
            pool,
            proxy_kind,
            session: std::sync::Arc::new(SessionPlan {
                keeps_session,
                ..Default::default()
            }),
        }
    }

    /// Connect with no transport security (legacy path).
    #[allow(dead_code)]
    pub fn connect(url: &str) -> Result<Self> {
        Self::connect_own(url, None)
    }

    /// Connect honoring the user's [`TlsConfig`].
    pub fn connect_with_tls(url: &str, tls: Option<&TlsConfig>) -> Result<Self> {
        Self::connect_own(url, tls)
    }

    /// Expose the proxy classification for diagnostic tools (preflight, integration tests).
    #[allow(dead_code)]
    pub fn proxy_kind(&self) -> MysqlProxyKind {
        self.proxy_kind
    }
    /// Run `read`, given the statement limit in seconds, on a connection under the lock limit, or as the pool hands it out when there are none.
    fn within_limits<T>(
        &self,
        read: impl FnOnce(&mut mysql::PooledConn, u64) -> Result<T>,
    ) -> Result<T> {
        let limits = self.session.limits();
        let mut conn = self
            .pool
            .get_conn()
            .or_code(&codes::SOURCE_CONNECT_FAILED)?;
        if limits == crate::tuning::StatementLimits::default() {
            return read(&mut conn, 0);
        }
        let lock = self.session.limits_within(0);
        let mut guard = MysqlSessionGuard::apply(&mut conn, &self.session, lock)?;
        read(guard.conn(), limits.statement_timeout_s)
            .map_err(|e| timed_out(e, limits.statement_timeout_s))
    }

    /// The first cell of `sql`'s first row under `max_execution_time` of `statement_timeout_s` seconds (0 = the server's).
    fn scalar_within(&mut self, sql: &str, statement_timeout_s: u64) -> Result<Option<String>> {
        let mut conn = self
            .pool
            .get_conn()
            .or_code(&codes::SOURCE_CONNECT_FAILED)?;
        let limits = self.session.limits_within(statement_timeout_s);
        let mut guard = MysqlSessionGuard::apply(&mut conn, &self.session, limits)?;
        let row: Option<mysql::Row> = guard.conn().query_first(sql).map_err(|e| {
            timed_out(
                anyhow::Error::surfaced(&codes::SOURCE_QUERY_FAILED, e),
                statement_timeout_s,
            )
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

/// Build a MySQL connection pool honoring the configured TLS policy.
pub fn connect_pool(url: &str, tls: Option<&TlsConfig>) -> Result<Pool> {
    crate::source::require_tls_or_loopback(url, tls)?;
    let opts = with_tls(
        session_opts(OptsBuilder::from_opts(
            Opts::from_url(url).or_code(&codes::CONFIG_SOURCE_URL_INVALID)?,
        ))
        .pool_opts(lean_pool_opts()),
        tls,
    );
    let pool = Pool::new(opts).map_err(|e| {
        crate::source::describe_connect_error(
            url,
            anyhow::Error::surfaced(&codes::SOURCE_CONNECT_FAILED, e),
        )
    })?;
    pool.get_conn().map_err(|e| {
        crate::source::describe_connect_error(
            url,
            anyhow::Error::surfaced(&codes::SOURCE_CONNECT_FAILED, e),
        )
    })?;
    Ok(pool)
}

/// Dial one MySQL `Conn` under the same TLS gate and host:port-naming error as [`connect_pool`].
pub(crate) fn dial_conn(url: &str, tls: Option<&TlsConfig>) -> Result<Conn> {
    crate::source::require_tls_or_loopback(url, tls)?;
    let opts = with_tls(
        session_opts(OptsBuilder::from_opts(
            Opts::from_url(url).or_code(&codes::CONFIG_SOURCE_URL_INVALID)?,
        )),
        tls,
    );
    Conn::new(opts).map_err(|e| {
        crate::source::describe_connect_error(
            url,
            anyhow::Error::surfaced(&codes::SOURCE_CONNECT_FAILED, e),
        )
    })
}

/// The largest packet the driver splits its own writes at, given so it does not ask the server.
const CLIENT_MAX_ALLOWED_PACKET: usize = 64 * 1024 * 1024;

/// Options under which the driver's handshake reads no `@@` variable (`@@socket`, `@@max_allowed_packet`).
fn session_opts(builder: OptsBuilder) -> OptsBuilder {
    builder
        .prefer_socket(false)
        .max_allowed_packet(Some(CLIENT_MAX_ALLOWED_PACKET))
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
        s => format!("/*+ MAX_EXECUTION_TIME({}) */ ", s.saturating_mul(1000)),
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
        .or_code(&codes::SOURCE_QUERY_FAILED)?;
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
    let statement = conn.prep(query).or_code(&codes::SOURCE_QUERY_FAILED)?;
    let columns = statement.columns().to_vec();
    conn.close(statement).or_code(&codes::SOURCE_QUERY_FAILED)?;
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

/// Whether `column` of `query` may hold NULL: the `NOT NULL` flag the server sets on the described column.
pub(crate) fn column_nullable_on(
    conn: &mut mysql::PooledConn,
    query: &str,
    column: &str,
    statement_timeout_s: u64,
) -> Result<Option<bool>> {
    let columns = derived_columns(conn, query, statement_timeout_s)?;
    Ok(columns.iter().find(|c| c.name_str() == column).map(|c| {
        !c.flags()
            .contains(mysql::consts::ColumnFlags::NOT_NULL_FLAG)
    }))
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

/// Probe `information_schema` for stats chunked-mode planning needs.
fn introspect_mysql_on(
    conn: &mut mysql::PooledConn,
    qualified_table: TableName<'_>,
) -> Result<crate::source::TableIntrospection> {
    let (schema, table) = qualified_table.schema_and_name();
    let schema = match schema {
        Some(schema) => schema.to_string(),
        None => match current_database(conn).or_code(&codes::SOURCE_QUERY_FAILED)? {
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
        .or_code(&codes::SOURCE_QUERY_FAILED)?;
    let (row_estimate, avg_row_bytes) = match row_stats {
        Some((rows, avg, data_len)) => mysql_row_stats(rows, avg, data_len),
        None => (0, None),
    };

    let pk_first: Option<(String,)> = conn
        .exec_first(
            "SELECT COLUMN_NAME \
         FROM information_schema.STATISTICS \
         WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND INDEX_NAME = 'PRIMARY' AND SEQ_IN_INDEX = 1",
            (&schema, &table),
        )
        .or_code(&codes::SOURCE_QUERY_FAILED)?;
    let single_int_pk = if let Some((col,)) = pk_first {
        let composite: Option<(String,)> = conn.exec_first(
            "SELECT COLUMN_NAME FROM information_schema.STATISTICS \
             WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND INDEX_NAME = 'PRIMARY' AND SEQ_IN_INDEX = 2 \
             LIMIT 1",
            (&schema, &table),
        ).or_code(&codes::SOURCE_QUERY_FAILED)?;
        if composite.is_some() {
            log::debug!(target: "rivet::source::mysql",
                "introspect_mysql_table: composite PK on {schema}.{table} — skipping auto-resolve"
            );
            None
        } else {
            let type_row: Option<(String,)> = conn
                .exec_first(
                    "SELECT DATA_TYPE FROM information_schema.COLUMNS \
                 WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND COLUMN_NAME = ?",
                    (&schema, &table, &col),
                )
                .or_code(&codes::SOURCE_QUERY_FAILED)?;
            match type_row.map(|(t,)| t.to_ascii_lowercase()) {
                Some(t) if is_mysql_integer_type(&t) => Some(col),
                Some(t) => {
                    log::debug!(target: "rivet::source::mysql",
                        "introspect_mysql_table: PK '{col}' on {schema}.{table} has non-int type '{t}' — skipping auto-resolve"
                    );
                    None
                }
                None => None,
            }
        }
    } else {
        None
    };

    let keyset_rows: Vec<(String, String, String)> = conn
        .exec(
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
               AND s2.INDEX_NAME = s.INDEX_NAME AND s2.SEQ_IN_INDEX = 2)",
            (&schema, &table),
        )
        .or_code(&codes::SOURCE_QUERY_FAILED)?;
    let keyset_keys = super::keyset_keys_primary_first(&mysql_keyset_columns(keyset_rows));

    let int_columns: Vec<String> = conn
        .exec::<(String,), _, _>(
            "SELECT COLUMN_NAME FROM information_schema.COLUMNS \
             WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? \
               AND DATA_TYPE IN ('tinyint', 'smallint', 'mediumint', 'int', 'bigint')",
            (&schema, &table),
        )
        .or_code(&codes::SOURCE_QUERY_FAILED)?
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
    if let Some(path) = &cfg.ca_file {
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
    #[expect(clippy::as_conversions)]
    let hours = offset_s as f64 / 3600.0;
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
        super::refuse_a_session_off_utc("+00:00", 0).unwrap();
        super::refuse_a_session_off_utc("SYSTEM", 0).unwrap();
        for (zone, offset, hours) in [
            ("SYSTEM", 10_800, "+3 h"),
            ("+03:00", 10_800, "+3 h"),
            ("-05:30", -19_800, "-5.5 h"),
        ] {
            let err = super::refuse_a_session_off_utc(zone, offset).unwrap_err();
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
            max_exec_ms: or(
                limits.statement_timeout_s.saturating_mul(1000),
                defaults.max_exec_ms,
            ),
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
    limits: std::sync::Mutex<crate::tuning::StatementLimits>,
}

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
        let rows: Vec<(String, String)> = conn
            .query(SERVER_DEFAULTS)
            .or_code(&codes::SOURCE_QUERY_FAILED)?;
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
        let defaults = plan.defaults(conn)?;
        let wanted = SessionLimits::of(limits, defaults.limits);
        let id = conn.connection_id();
        let sets = session_sets(&defaults, plan.given(id), wanted);
        for set in &sets {
            conn.query_drop(set).or_code(&codes::SOURCE_QUERY_FAILED)?;
        }
        plan.record(id, wanted);
        let offset_s: i64 = conn
            .query_first(SESSION_OFFSET)
            .or_code(&codes::SOURCE_QUERY_FAILED)?
            .unwrap_or(0);
        if offset_s != 0 {
            let zone: Option<String> = conn
                .query_first("SELECT @@session.time_zone")
                .or_code(&codes::SOURCE_QUERY_FAILED)?;
            refuse_a_session_off_utc(zone.as_deref().unwrap_or(""), offset_s)?;
        }
        Ok(Self { conn })
    }

    fn conn(&mut self) -> &mut mysql::PooledConn {
        self.conn
    }
}

#[cfg(test)]
mod current_database_tests {
    use crate::source::Source as _;

    /// A source whose `SELECT DATABASE()` answers `database`.
    fn opened(database: Option<&'static str>) -> super::MysqlSource {
        let url = super::fake_server::answering("DATABASE()", database);
        super::MysqlSource::connect(&url).expect("connect to the fake server")
    }

    /// The database the URL opened is read as text, and none as none.
    #[test]
    fn the_current_database_is_read_whether_or_not_the_url_names_one() {
        for database in [Some("shop"), None] {
            let mut conn = opened(database).pool.get_conn().expect("a connection");
            let read = super::current_database(&mut conn).expect("the answer is read");
            assert_eq!(read.as_deref(), database);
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
    use crate::source::Source as _;

    /// A MySQL source has no replication slot to ask after: the question is refused by code.
    #[test]
    fn a_mysql_source_refuses_a_replication_slot_question() {
        let url = super::fake_server::answering_counts("1");
        let mut mysql = super::MysqlSource::connect(&url).expect("connect to the fake server");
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
    use super::*;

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
        assert_eq!(opts.get_max_allowed_packet(), Some(64 * 1024 * 1024));
        assert_eq!(CLIENT_MAX_ALLOWED_PACKET, 67_108_864);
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
            let source = MysqlSource::with_kind(pool(), keeps, MysqlProxyKind::Direct);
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

/// Whether the server stopped the statement at its time limit.
fn is_statement_timeout(e: &mysql::Error) -> bool {
    if let mysql::Error::MySqlError(db) = e
        && (db.code == 3024 || db.code == 1969)
    {
        return true;
    }
    let msg = e.to_string();
    msg.contains("max_execution_time")
        || msg.contains("max_statement_time")
        || msg.contains("maximum statement execution time exceeded")
}

/// `e` as the typed statement timeout when the server stopped a read that ran under `statement_timeout_s`.
fn timed_out(e: anyhow::Error, statement_timeout_s: u64) -> anyhow::Error {
    let stopped = e
        .downcast_ref::<mysql::Error>()
        .is_some_and(is_statement_timeout);
    if stopped && statement_timeout_s > 0 {
        return super::StatementDurationTimeout::mysql(statement_timeout_s).into();
    }
    e
}

/// Execute the MySQL query and stream results to sink.
fn mysql_run_export(
    conn: &mut mysql::PooledConn,
    sample_pool: Option<Pool>,
    sql: &str,
    cursor_param: Option<&str>,
    tuning: &SourceTuning,
    column_overrides: &ColumnOverrides,
    sink: &mut dyn super::BatchSink,
) -> Result<usize> {
    let wrap_timeout = |e: mysql::Error| {
        timed_out(
            anyhow::Error::surfaced(&codes::SOURCE_QUERY_FAILED, e),
            tuning.statement_timeout_s,
        )
    };

    let mut result = match cursor_param {
        Some(val) => conn.exec_iter(sql, (val,)).map_err(&wrap_timeout)?,
        None => conn.exec_iter(sql, ()).map_err(&wrap_timeout)?,
    };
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
    let mut row_buf: Vec<mysql::Row> = Vec::with_capacity(ctl.target());
    let mut total_rows: usize = 0;
    let max_value_bytes = tuning.max_value_bytes();

    for row_result in row_set {
        let row = row_result.map_err(&wrap_timeout)?;
        row_buf.push(row);

        if row_buf.len() >= ctl.target() {
            total_rows += row_buf.len();
            let batch =
                rows_to_record_batch_typed(&schema, &arrow_types, &row_buf, max_value_bytes)?;
            for (column, n) in nulled_dates(&schema, &arrow_types, &row_buf) {
                sink.note_nulled(&column, n);
            }
            row_buf.clear();

            if let Some(new) = ctl.cap_from_first_batch(
                FirstBatch::of(&batch),
                &CapRule::for_engine(
                    SqlEngine::Mysql,
                    tuning.batch_size_memory_mb,
                    None::<ServerLimit>,
                ),
            ) {
                row_buf.reserve(new.saturating_sub(row_buf.capacity()));
            }

            sink.on_batch(&batch)?;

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
            ctl.throttle(batch.num_rows());
        }
    }

    if !row_buf.is_empty() {
        total_rows += row_buf.len();
        let batch = rows_to_record_batch_typed(&schema, &arrow_types, &row_buf, max_value_bytes)?;
        for (column, n) in nulled_dates(&schema, &arrow_types, &row_buf) {
            sink.note_nulled(&column, n);
        }
        sink.on_batch(&batch)?;
    }

    drop(result);
    Ok(total_rows)
}

impl Catalog for MysqlSource {
    fn type_mappings(
        &mut self,
        query: &str,
        column_overrides: &ColumnOverrides,
    ) -> Result<Vec<crate::types::TypeMapping>> {
        self.within_limits(|conn, seconds| type_mappings_on(conn, query, column_overrides, seconds))
    }

    fn statement_mappings(
        &mut self,
        query: &str,
        column_overrides: &ColumnOverrides,
    ) -> Result<Vec<crate::types::TypeMapping>> {
        self.within_limits(|conn, seconds| {
            statement_mappings_on(conn, query, column_overrides, seconds)
        })
    }

    fn primary_key(&mut self, table: TableName<'_>) -> Result<Option<Vec<String>>> {
        let bare = table.as_written().replace('`', "");
        let (schema, name) = TableName::written(&bare).schema_and_name();
        let schema = schema.map_or("DATABASE()".to_string(), |s| {
            format!("'{}'", s.replace('\'', "''"))
        });
        let sql = format!(
            "SELECT COLUMN_NAME FROM information_schema.KEY_COLUMN_USAGE \
             WHERE CONSTRAINT_NAME = 'PRIMARY' AND TABLE_SCHEMA = {schema} \
             AND TABLE_NAME = '{}' ORDER BY ORDINAL_POSITION",
            name.replace('\'', "''")
        );
        let mut conn = self
            .pool
            .get_conn()
            .or_code(&codes::SOURCE_CONNECT_FAILED)?;
        let mut guard =
            MysqlSessionGuard::apply(&mut conn, &self.session, self.session.limits_within(0))?;
        let cols: Vec<String> = guard
            .conn()
            .query(sql)
            .or_code(&codes::SOURCE_QUERY_FAILED)?;
        Ok(crate::source::split_key_list(Some(cols.join("\u{1f}"))))
    }

    fn readable_columns(&mut self, table: TableName<'_>) -> Result<Option<ReadableColumns>> {
        let tables = [table.as_written().to_string()];
        let mut conn = self
            .pool
            .get_conn()
            .or_code(&codes::SOURCE_CONNECT_FAILED)?;
        cdc::MysqlChangeStream::readable_for_batch(conn.as_mut(), &tables)
            .map(|mut readable| readable.remove(table.as_written()))
    }

    fn column_nullable(&mut self, query: &str, column: &str) -> Result<Option<bool>> {
        self.within_limits(|conn, seconds| column_nullable_on(conn, query, column, seconds))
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

    fn native_column_types(&mut self, table: TableName<'_>) -> Result<Vec<(String, String)>> {
        let mut conn = self
            .pool
            .get_conn()
            .or_code(&codes::SOURCE_CONNECT_FAILED)?;
        let (schema, bare) = table.schema_and_name();
        let schema = match schema {
            Some(schema) => schema.to_string(),
            None => current_database(&mut conn)
                .or_code(&codes::SOURCE_QUERY_FAILED)?
                .unwrap_or_default(),
        };
        conn.exec(
            "SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS \
             WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
            (&schema, bare),
        )
        .or_code(&codes::SOURCE_QUERY_FAILED)
    }

    fn captured_relations(
        &mut self,
        _captured: &[String],
    ) -> Result<Vec<Option<Vec<crate::sql::NamePart>>>> {
        Ok(Vec::new())
    }

    fn schemas_of(
        &mut self,
        _relations: &[Vec<crate::sql::NamePart>],
    ) -> Result<Vec<Option<crate::sql::FoundRelation>>> {
        Ok(Vec::new())
    }
}

impl super::Source for MysqlSource {
    fn limit_statements(&mut self, limits: crate::tuning::StatementLimits) -> Result<()> {
        *self
            .session
            .limits
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = limits;
        Ok(())
    }

    fn pin_incarnation(&mut self, _collection: &str, _incarnation: &str) {}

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
        introspect_mysql_on(
            &mut self
                .pool
                .get_conn()
                .or_code(&codes::SOURCE_CONNECT_FAILED)?,
            qualified_table,
        )
    }

    fn export(
        &mut self,
        request: &super::ExportRequest<'_>,
        sink: &mut dyn super::BatchSink,
    ) -> Result<()> {
        let built: BuiltQuery = build_export_query(request, crate::sql::dialect::SqlEngine::Mysql)?;
        log::debug!(target: "rivet::source::mysql",
            "executing query (connection={}): {}",
            self.proxy_kind.log_label(),
            built.sql
        );

        let mut conn = self
            .pool
            .get_conn()
            .or_code(&codes::SOURCE_CONNECT_FAILED)?;

        let limits = request.tuning.limits();
        let mut guard = MysqlSessionGuard::apply(&mut conn, &self.session, limits)?;

        let sample_pool = if request.tuning.adaptive {
            Some(self.pool.clone())
        } else {
            None
        };
        let result = mysql_run_export(
            guard.conn(),
            sample_pool,
            &built.sql,
            built.cursor_param.as_deref(),
            request.tuning,
            request.column_overrides,
            sink,
        );

        let total_rows = result?;
        if read_no_rows(total_rows) {
            sink.on_schema(Arc::new(Schema::empty()))?;
        }
        log::info!(target: "rivet::source::mysql", "total: {} rows", total_rows);
        Ok(())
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

    /// Governor FOREIGN-pressure proxy: `Innodb_log_waits` (redo-write pressure a read-only export cannot move).
    fn sample_governor_pressure(&mut self) -> Option<u64> {
        mysql_sample_foreign_pressure(&self.pool)
    }

    /// Snapshot the broader source-harm counters from `SHOW GLOBAL STATUS`.
    fn harm_counters(&mut self) -> Option<Vec<(String, i64)>> {
        let pool = &self.pool;
        let mut conn = pool.get_conn().ok()?;
        let rows: Vec<(String, i64)> = conn
            .query(
                "SHOW GLOBAL STATUS WHERE Variable_name IN \
             ('Innodb_rows_read', 'Innodb_buffer_pool_reads', 'Created_tmp_disk_tables', \
              'Handler_read_rnd_next', 'Innodb_row_lock_waits', 'Innodb_row_lock_time')",
            )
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
        let rows: Vec<(String, String)> = (|| -> Result<Vec<(String, String)>> {
            let mut conn = self
                .pool
                .get_conn()
                .or_code(&codes::SOURCE_CONNECT_FAILED)?;
            let mut guard =
                MysqlSessionGuard::apply(&mut conn, &self.session, self.session.limits_within(0))?;
            guard.conn().query(
                "SHOW GLOBAL VARIABLES WHERE Variable_name IN ('version', 'max_execution_time', \
                 'sql_mode', 'time_zone', 'wait_timeout', 'max_connections')",
            ).or_code(&codes::SOURCE_QUERY_FAILED)
        })()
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
    /// A read takes the lock limit of the export and the statement limit it names itself.
    #[test]
    fn a_read_keeps_the_exports_lock_limit_under_its_own_statement_limit() {
        use crate::tuning::StatementLimits;
        let told = StatementLimits {
            statement_timeout_s: 7,
            lock_timeout_s: 3,
        };
        let plan = super::SessionPlan {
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

    #[test]
    fn a_read_of_no_rows_gets_an_empty_schema_and_a_read_of_one_does_not() {
        assert!(super::read_no_rows(0));
        assert!(!super::read_no_rows(1));
    }

    use super::{bit_bytes_to_u64, correct_innodb_avg_row_length};

    /// The row size is the reported average, else the data length over the rows, and nothing when neither is positive.
    #[test]
    fn row_stats_prefer_the_reported_average_and_fall_back_to_data_over_rows() {
        use super::mysql_row_stats;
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
        use super::is_mysql_integer_type;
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
        use super::mysql_keyset_columns;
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
            super::type_probe_sql("SELECT 1", 2),
            "SELECT /*+ MAX_EXECUTION_TIME(2000) */ * FROM (SELECT 1) AS _rivet_type_probe LIMIT 0"
        );
        assert_eq!(
            super::type_probe_sql("SELECT 1", 0),
            "SELECT * FROM (SELECT 1) AS _rivet_type_probe LIMIT 0"
        );
    }

    #[test]
    fn a_statement_timeout_becomes_milliseconds_and_zero_is_no_timeout() {
        let ms = |statement_timeout_s| {
            let asked = crate::tuning::StatementLimits {
                statement_timeout_s,
                lock_timeout_s: 0,
            };
            super::SessionLimits::of(asked, super::SessionLimits::default()).max_exec_ms
        };
        assert_eq!((ms(0), ms(1), ms(300)), (0, 1_000, 300_000));
    }

    /// The server's statement timeout is known by either error code or by any one of its three message spellings.
    #[test]
    fn a_statement_timeout_is_known_by_its_code_or_by_its_message() {
        use super::is_statement_timeout;
        let server = |code: u16, message: &str| {
            mysql::Error::MySqlError(mysql::MySqlError {
                state: "HY000".into(),
                message: message.into(),
                code,
            })
        };
        assert!(is_statement_timeout(&server(3024, "interrupted")));
        assert!(is_statement_timeout(&server(1969, "interrupted")));
        for message in [
            "Query execution was interrupted, max_execution_time exceeded",
            "max_statement_time exceeded",
            "Query execution was interrupted, maximum statement execution time exceeded",
        ] {
            assert!(is_statement_timeout(&server(1, message)), "{message}");
        }
        assert!(!is_statement_timeout(&server(
            1205,
            "Lock wait timeout exceeded"
        )));
        assert!(!is_statement_timeout(&server(
            1064,
            "You have an error in your SQL syntax"
        )));
    }

    #[test]
    fn the_pool_opens_one_connection_until_more_are_asked_for() {
        let constraints = super::lean_pool_opts().constraints();
        assert_eq!((constraints.min(), constraints.max()), (1, 100));
    }

    /// Each TLS mode and each override sets exactly the driver options it names.
    #[test]
    fn tls_options_follow_the_mode_the_ca_file_and_each_override() {
        use crate::config::{TlsConfig, TlsMode};
        let opts = |cfg: TlsConfig| {
            let ssl = super::build_mysql_ssl_opts(&cfg);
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
            super::with_tls(builder, cfg.as_ref())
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
