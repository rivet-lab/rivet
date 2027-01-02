//! Oracle Database source (19c+) over Oracle's pure-Rust thin driver `oracledb`.

mod added_columns;
mod arrow_convert;
mod broken_text;
pub(crate) mod cdc;
mod column_alters;
pub(crate) mod column_grants;
mod ddl;
mod doctor;
mod engine_types;
mod errors;
mod init;
mod interface;
mod preflight;
mod server_stats;
use crate::scalar::whole_i64;
pub use interface::OracleEngine;
mod kind;

use kind::OraKind;

use std::ops::ControlFlow;
use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use oracledb::{Connection, Cursor, Metadata, OracleNumber, OracleTimestamp, Row};

use crate::answer::Answer;
use crate::config::{SourceType, TlsConfig};
use crate::error::{ConnectCause, Result};
use crate::source::batch_controller::{AdaptiveBatchController, CapRule, FirstBatch, Held};
use crate::source::catalog::{
    Catalog, Declared, HoldsNull, column_named, declared_nullability, nullability,
};
use crate::source::cdc::ReadableColumns;
use crate::source::engine_interface::SourceLink;
use crate::source::query::{BuiltQuery, build_export_query};
use crate::source::silence::Server;
use crate::source::{BatchSink, ExportRequest, Source};
use crate::sql::TableName;
use crate::sql::dialect::SqlEngine;
use crate::types::{ColumnOverrides, RivetType, TypeMapping};

/// A driver error and each cause under it as one line; the driver prints only its own.
fn with_causes(e: &dyn std::error::Error) -> String {
    let causes = std::iter::successors(e.source(), |c| c.source());
    causes.fold(e.to_string(), |text, cause| format!("{text}: {cause}"))
}

/// Lift the driver's error into a coded anyhow one.
pub(crate) trait Ora<T> {
    fn ora(self) -> Result<T>;
}

impl<T> Ora<T> for std::result::Result<T, oracledb::Error> {
    fn ora(self) -> Result<T> {
        self.map_err(|e| coded_failure(&e))
    }
}

/// The coded failure of the driver's error, classed by the server's number, else by the driver's type.
fn coded_failure(e: &oracledb::Error) -> anyhow::Error {
    let number = server_number(e);
    let class = number.map_or_else(|| driver_class(e), errors::oracle_number_class);
    let stop = failure_of_class(with_causes(e), number, class);
    anyhow::Error::new(
        match e.kind() == &oracledb::ErrorKind::InvalidEncodedString {
            true => stop.ruled(broken_text::Unreadable),
            false => stop,
        },
    )
}

/// The class of a failure the driver raised itself: a closed or silent connection reconnects, a socket error follows its kind, anything else is final.
fn driver_class(e: &oracledb::Error) -> crate::error::retry::RetryClass {
    use crate::error::retry::{TRANSIENT_RECONNECT, classify_driver};
    use oracledb::ErrorKind::{CallTimeoutExceeded, DeadConnection, NotConnected};
    if matches!(e.kind(), DeadConnection) {
        return seeded!(
            "connection-cut-mid-row-not-retried",
            crate::error::retry::PERMANENT,
            TRANSIENT_RECONNECT
        );
    }
    match matches!(e.kind(), NotConnected | CallTimeoutExceeded) {
        true => TRANSIENT_RECONNECT,
        false => seeded!(
            "interrupted-source-read-not-retried",
            crate::error::retry::PERMANENT,
            classify_driver(&crate::error::NO_DRIVER, e)
        ),
    }
}

/// The number the server or its listener gave a failure, carried by the coded stop built from it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct OraNumber(usize);

/// Whether the stop `err` was built from a server failure with one of `numbers`.
pub(crate) fn server_said(err: &anyhow::Error, numbers: &[usize]) -> bool {
    crate::error::rule_of::<OraNumber>(err).is_some_and(|n| numbers.contains(&n.0))
}

/// ORA-00904: the statement names a column the result does not have.
const INVALID_IDENTIFIER: usize = 904;

/// The number the server or its listener gave `e`, `None` when the driver raised it alone.
fn server_number(e: &oracledb::Error) -> Option<usize> {
    #[expect(clippy::wildcard_enum_match_arm)]
    match e.kind() {
        oracledb::ErrorKind::DbError(db) => Some(db.code()),
        oracledb::ErrorKind::ListenerRefusedConnection(_, _, _, number) => Some(*number),
        oracledb::ErrorKind::InvalidServiceName(..) => Some(12514),
        oracledb::ErrorKind::InvalidSid(..) => Some(12505),
        _ => None,
    }
}

/// The coded failure of a driver error `msg` of retry class `class` whose server number is `number`, with a hint where rivet has measured the cause.
fn failure_of_class(
    msg: String,
    number: Option<usize>,
    class: crate::error::retry::RetryClass,
) -> crate::error::CodedError {
    let code = crate::error::codes::SOURCE_QUERY_FAILED;
    let text = match known_failure_hint(&msg) {
        Some(hint) => format!("oracle: {msg}\n  hint: {hint}"),
        None => format!("oracle: {msg}"),
    };
    let stop = crate::error::CodedError::new(code, text)
        .over(class)
        .naming(number.and_then(errors::oracle_absent))
        .refusing_value(number.is_some_and(errors::oracle_refuses_a_value))
        .in_group(number.and_then(errors::oracle_group));
    match number {
        Some(number) => stop.ruled(OraNumber(number)),
        None => stop,
    }
}

/// [`failure_of_class`] by the server's number alone, as a test names a failure.
#[cfg(test)]
fn driver_failure(msg: String, number: Option<usize>) -> anyhow::Error {
    let permanent = crate::error::retry::PERMANENT;
    let class = number.map_or(permanent, errors::oracle_number_class);
    anyhow::Error::new(failure_of_class(msg, number, class))
}

fn known_failure_hint(msg: &str) -> Option<&'static str> {
    if msg.contains("unexpected end of file") {
        return Some(
            "the server closed the connection during setup; with `tls.mode` enforced (tcps), \
             the port is most likely a plain TCP listener rather than a TCPS one",
        );
    }
    msg.contains("unknown TTC message type").then_some(
        "the Oracle thin driver (oracledb 26.0.0-beta.7) lost protocol sync. rivet avoids \
         both known triggers (prefetch_rows=1 for a LOB in a wide row; no statement cache, \
         whose re-execution desyncs on wide rows); please report this query shape",
    )
}

/// Session state pinned on every connection.
const SESSION_PIN: &str = "ALTER SESSION SET \
    TIME_ZONE = '+00:00' \
    NLS_CALENDAR = 'GREGORIAN' \
    NLS_NUMERIC_CHARACTERS = '.,' \
    NLS_SORT = BINARY \
    NLS_COMP = BINARY \
    NLS_DATE_FORMAT = 'YYYY-MM-DD\"T\"HH24:MI:SS\".000000\"' \
    NLS_TIMESTAMP_FORMAT = 'YYYY-MM-DD\"T\"HH24:MI:SS.FF' \
    NLS_TIMESTAMP_TZ_FORMAT = 'YYYY-MM-DD\"T\"HH24:MI:SS.FF TZH:TZM'";

/// More rows than a counters question answers, so they come with the first exchange.
const COUNTER_ROWS: u32 = 20;

/// The run-window harm counters: lock waits (count + ms), disk sorts (the temp spill `job::harm::spill_total` folds via its `temp_files` key), and read volume.
const HARM_COUNTERS_SQL: &str = "\
    SELECT 'oracle_lock_waits', NVL(SUM(total_waits), 0) FROM v$system_event \
      WHERE event LIKE 'enq: TX%' OR event LIKE 'enq: TM%' \
    UNION ALL SELECT 'oracle_lock_wait_ms', NVL(SUM(time_waited_micro), 0) / 1000 FROM v$system_event \
      WHERE event LIKE 'enq: TX%' OR event LIKE 'enq: TM%' \
    UNION ALL SELECT 'oracle_temp_files', value FROM v$sysstat WHERE name = 'sorts (disk)' \
    UNION ALL SELECT 'oracle_physical_reads', value FROM v$sysstat WHERE name = 'physical reads' \
    UNION ALL SELECT 'oracle_consistent_gets', value FROM v$sysstat WHERE name = 'consistent gets'";

/// The parts of an `oracle://user:pass@host:port/service` URL.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct OracleUrl {
    pub user: String,
    pub password: crate::secret::Secret,
    pub host: String,
    pub port: u16,
    pub service: String,
}

/// Parse `oracle://user:pass@host[:port]/service`; userinfo and service are percent-decoded.
pub(crate) fn parse_oracle_url(url: &str) -> Result<OracleUrl> {
    const FORM: &str = "oracle://USER@HOST:PORT/SERVICE, with :PASSWORD after USER \
                        (percent-encode @ : / ? # in the password)";
    let url = url.trim();
    let authority = url
        .get(..9)
        .filter(|scheme| scheme.eq_ignore_ascii_case("oracle://"))
        .and_then(|_| crate::url_text::authority(url))
        .ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::CONFIG_SOURCE_URL_INVALID,
                format!("oracle: URL must start with oracle:// — {FORM}"),
            )
        })?;
    let (path, hostport) = (authority.rest, authority.hosts);
    let userinfo = authority.userinfo.ok_or_else(|| {
        crate::error::coded(
            crate::error::codes::CONFIG_SOURCE_URL_INVALID,
            format!("oracle: URL needs a user before the host — {FORM}"),
        )
    })?;
    let (user, password) = userinfo.split_once(':').unwrap_or((userinfo, ""));
    let service = path
        .strip_prefix('/')
        .map(|p| p.split(['?', '#']).next().unwrap_or_default())
        .unwrap_or_default();
    if service.is_empty() {
        crate::rivet_bail!(
            crate::error::codes::CONFIG_SOURCE_URL_INVALID,
            "oracle: URL has no service name — {FORM}"
        )
    }
    let service = seeded!(
        "url-part-read-raw",
        service.to_string(),
        crate::url_text::pct_decode(service)
    );
    if service.contains('/') {
        crate::rivet_bail!(
            crate::error::codes::CONFIG_SOURCE_URL_INVALID,
            "oracle: the service name {service:?} contains '/' — {FORM}"
        )
    }
    let (host, port) = crate::url_text::split_host_port(hostport, 1521).map_err(|p| {
        crate::error::coded(
            crate::error::codes::CONFIG_SOURCE_URL_INVALID,
            format!("oracle: invalid port {p:?} in URL"),
        )
    })?;
    if host.is_empty() {
        crate::rivet_bail!(
            crate::error::codes::CONFIG_SOURCE_URL_INVALID,
            "oracle: URL has an empty host — {FORM}"
        )
    }
    Ok(OracleUrl {
        user: crate::url_text::pct_decode(user),
        password: crate::url_text::pct_decode(password).into(),
        host: host.to_string(),
        port,
        service,
    })
}

/// The driver connect string: plaintext for no/disabled TLS, `tcps://` otherwise.
fn connect_string(parts: &OracleUrl, tls: Option<&TlsConfig>) -> Result<String> {
    let enforced = tls.is_some_and(|t| t.mode.is_enforced());
    if let Some(t) = tls.filter(|_| enforced)
        && t.ca_file.is_some()
    {
        crate::rivet_bail!(
            crate::error::codes::CONFIG_SOURCE_OPTION_UNSUPPORTED,
            "oracle: `tls.ca_file` is not supported yet — the Oracle driver verifies the server \
             certificate only against the public CA bundle compiled into it (not the system \
             trust store), so a certificate from a private CA cannot be verified; remove \
             `tls.ca_file` if the server's certificate chains to a public CA"
        );
    }
    let scheme = if enforced { "tcps://" } else { "" };
    Ok(format!(
        "{scheme}{}:{}/{}",
        parts.host, parts.port, parts.service
    ))
}

/// Open and pin a connection.
pub(crate) fn connect(url: &str, tls: Option<&TlsConfig>) -> Result<Connection> {
    let parts = parse_oracle_url(url)?;
    crate::source::require_tls_or_loopback(url, tls)?;
    crate::http::install_crypto_provider();
    let config = oracledb::Config::default()
        .set_credentials(&parts.user, parts.password.expose())
        .set_connect_string(&connect_string(&parts, tls)?)
        .ora()?
        .set_stmtcachesize(0)
        .set_transport_connect_timeout(Some(crate::source::TCP_WAIT));
    let again = config.clone();
    let server = Server::at(url, move |at| login(at, again.clone()).map(drop));
    let conn = login(url, config)?;
    crate::source::silence::watch_connections_to(parts.port, &server);
    conn.execute(SESSION_PIN, &[]).ora()?;
    let signed_year: &[&str] = seeded!(
        "oracle-session-signed-year-pin",
        cdc::cell::SIGNED_YEAR_PIN,
        &[]
    );
    for sql in signed_year {
        conn.execute(sql, &[]).ora()?;
    }
    Ok(conn)
}

/// Log in to the server at `url`, which `config` names.
fn login(url: &str, config: oracledb::Config) -> Result<Connection> {
    let wait = crate::source::LOGIN_WAIT;
    crate::source::source_answered(SourceType::Oracle, url, wait, move || {
        oracledb::connect(config)
    })?
    .map_err(|e| dial_failed(url, &e))
}

/// The error of a dial of `url` that the driver ended with `e`.
fn dial_failed(url: &str, e: &oracledb::Error) -> anyhow::Error {
    let said = crate::error::Said::of(&coded_failure(e));
    crate::source::source_dial_failed(SourceType::Oracle, url, dial_cause(url, e), said)
}

/// Why the driver's dial of `url` failed: the number of the server or its listener, else what the driver met; it turns a connect no server answered into its call timeout and drops the socket's error.
fn dial_cause(url: &str, e: &oracledb::Error) -> ConnectCause {
    use oracledb::ErrorKind::{CallTimeoutExceeded, DeadConnection, NotConnected};
    if let Some(number) = server_number(e) {
        return cause_by_number(number);
    }
    let proven = crate::unreachable::cause_by_wire(&crate::error::NO_DRIVER, url, e);
    let cut = matches!(
        e.kind(),
        CallTimeoutExceeded | DeadConnection | NotConnected
    );
    match proven == ConnectCause::Other && cut {
        true => ConnectCause::NoAnswer,
        false => proven,
    }
}

/// The cause an Oracle number names at connect: a refused credential, right or login method; a service or SID the listener does not know; a session or process cap; no listener; a connection that timed out or was cut.
fn cause_by_number(number: usize) -> ConnectCause {
    match number {
        1005 | 1017 | 1045 | 28000 | 28001 | 28040 => ConnectCause::LoginRefused,
        12505 | 12514 => ConnectCause::DatabaseUnknown,
        18 | 20 | 2391 | 12516 | 12519 | 12520 => ConnectCause::ServerBusy,
        12541 => ConnectCause::PortClosed,
        3113 | 3135 | 12170 | 12535 | 12537 | 12606 | 12608 | 12609 => ConnectCause::NoAnswer,
        _ => ConnectCause::Other,
    }
}

/// Rows that come with the execution of a read, before the rest is streamed.
const FIRST_ROWS: u32 = 16;

/// Bytes of a response whose rows are handed on while the rest of it arrives.
const PORTION_BYTES: usize = 1_048_576;

/// A missing view or privilege (ORA-00942 / ORA-01031), as opposed to a failure that says nothing about grants.
fn privilege_denied(err: &anyhow::Error) -> bool {
    server_said(err, &[942, 1031])
}

/// Whether `parse` accepts a read of both harm views; a denial is `false`, any other failure is returned.
fn harm_views_readable(parse: impl Fn(&str) -> Result<()>) -> Result<bool> {
    let mut readable = true;
    for view in ["v$sysstat", "v$system_event"] {
        match parse(&format!("SELECT 1 FROM {view}")) {
            Ok(()) => {}
            Err(e) if privilege_denied(&e) => readable = false,
            Err(e) => return Err(e),
        }
    }
    Ok(readable)
}

/// Whether a statement has used its whole time budget.
fn budget_spent(elapsed: std::time::Duration, budget: std::time::Duration) -> bool {
    elapsed >= budget
}

/// Oracle's cap on a select list's columns.
const MAX_SELECT_COLUMNS: usize = 1000;

/// `base`, suffixed until no result column already has that name.
fn unique_alias(base: &str, names: &[&str]) -> String {
    let mut alias = base.to_string();
    while names.contains(&alias.as_str()) {
        alias.push('_');
    }
    alias
}

/// The refusal of object or collection columns, naming each by name and the `query:` forms that read them.
fn object_columns_refused(objects: &[&str]) -> anyhow::Error {
    let remedy = seeded!(
        "oracle-object-refusal-names-no-remedy",
        "; select their attributes in a `query:`, or leave them out",
        ". In a `query:`, select an object type's scalar attributes (`t.col.attr`), select a \
         collection's elements through `TABLE(t.col)`, or leave the column out. For an \
         SDO_GEOMETRY column, Oracle documents SDO_UTIL.TO_WKBGEOMETRY(t.col), which returns a \
         BLOB, and SDO_UTIL.TO_WKTGEOMETRY(t.col), which returns a CLOB."
    );
    crate::error::coded(
        crate::error::codes::TYPE_UNSAFE_MAPPING,
        format!(
            "oracle: column(s) {objects:?} are object or collection types rivet cannot export \
             (only XMLTYPE is re-read, as text){remedy}"
        ),
    )
}

/// A result column name an outer query cannot reference.
fn alias_required(name: &str) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::SOURCE_QUERY_COLUMN_UNREFERENCEABLE,
        format!(
            "oracle: column {name:?} must be re-read through a conversion, but that name \
             cannot be referenced from an outer query — give it an alias in the \
             `query:` (e.g. `... AS row_id`)"
        ),
    )
}

fn unreferenceable(name: &str) -> bool {
    name == "ROWID" || name.contains('"') || name.len() > 128
}

/// The native type label a mapping reports: the DECLARED type, before re-projection.
fn native_type(meta: &Metadata) -> String {
    declared_type(
        OraKind::of(meta),
        kind::native_label(meta),
        meta.precision(),
        meta.scale(),
    )
}

/// A column's declared type label from its kind, driver label, precision and scale.
fn declared_type(kind: OraKind, base: String, precision: u8, scale: i8) -> String {
    match kind {
        OraKind::Number if precision > 0 && scale != -127 => format!("number({precision},{scale})"),
        OraKind::Timestamp | OraKind::TimestampTz | OraKind::TimestampLtz => {
            format!("{base}({scale})")
        }
        OraKind::Number
        | OraKind::BinaryFloat
        | OraKind::BinaryDouble
        | OraKind::Boolean
        | OraKind::Date
        | OraKind::IntervalDs
        | OraKind::IntervalYm
        | OraKind::Text
        | OraKind::Clob
        | OraKind::Blob
        | OraKind::Raw
        | OraKind::Rowid
        | OraKind::Json
        | OraKind::Object
        | OraKind::Vector
        | OraKind::Other => base,
    }
}

/// An export query's re-projected select list.
#[derive(Debug, PartialEq)]
struct SelectList {
    /// Some column is read through a conversion or carries an empty-value flag.
    rewritten: bool,
    /// Each column's expression, then the LOB empty-value flag columns.
    cols: Vec<String>,
    /// For a LOB column, the index of its flag column.
    empty_flags: Vec<Option<usize>>,
}

/// The select list re-reading each `(name, kind)` column the way the row decoder needs it.
fn select_list(cols: &[(&str, OraKind)]) -> SelectList {
    let names: Vec<&str> = cols.iter().map(|(n, _)| *n).collect();
    let mut rewritten = false;
    let mut exprs = Vec::with_capacity(cols.len());
    let mut flags = Vec::new();
    let mut empty_flags = Vec::with_capacity(cols.len());
    for (i, (name, k)) in cols.iter().enumerate() {
        let quoted = crate::sql::quote_ident(crate::sql::dialect::SqlEngine::Oracle, name);
        match k.projection(&quoted) {
            Some(expr) => {
                rewritten = true;
                exprs.push(format!("{expr} {quoted}"));
            }
            None => exprs.push(quoted.clone()),
        }
        let flagged = k.needs_empty_flag();
        empty_flags.push(flagged.then(|| cols.len() + flags.len()));
        if flagged {
            rewritten = true;
            let alias = unique_alias(&format!("_rivet_empty_{i}"), &names);
            flags.push(format!(
                "CASE WHEN DBMS_LOB.GETLENGTH({quoted}) = 0 THEN 1 END \"{alias}\""
            ));
        }
    }
    if cols.len() + flags.len() > MAX_SELECT_COLUMNS {
        log::warn!(target: "rivet::source::oracle",
            "oracle: {} LOB column(s) read a zero-length value as NULL: the query already \
             has {} columns and Oracle allows {MAX_SELECT_COLUMNS}, so the empty-value flags \
             do not fit — select fewer columns in a `query:` to keep the distinction",
            flags.len(),
            cols.len()
        );
        flags.clear();
        empty_flags.fill(None);
    }
    exprs.extend(flags);
    SelectList {
        rewritten,
        cols: exprs,
        empty_flags,
    }
}

/// An export query as rivet fetches it.
#[derive(Default)]
struct Projection {
    sql: String,
    /// Each exported column's declared type (before re-projection).
    native: Vec<String>,
    /// The DATE and TIMESTAMP columns by name.
    date_columns: Vec<String>,
    /// The INTERVAL columns, by name.
    interval_columns: Vec<String>,
    /// The columns declared finer than a microsecond by name.
    finer: Vec<String>,
    /// For a LOB column, the index of its trailing "zero-length" flag column.
    empty_flags: Vec<Option<usize>>,
    /// The description of `sql`, when it is the export query as it stands.
    metas: Option<Vec<Metadata>>,
}

impl Projection {
    /// The columns whose fraction a file would cut.
    fn finer(&self) -> crate::source::Finer {
        crate::source::Finer {
            timestamps: self.finer.clone(),
            times: Vec::new(),
        }
    }
}

pub struct OracleSource {
    conn: Connection,
    described: crate::source::catalog::LastDescribed<(Projection, Vec<Metadata>)>,
    /// The limit of a question asked outside an export (0 = no limit).
    question_timeout_s: u64,
}

/// The described columns finer than a microsecond by name.
fn finer_timestamps(metas: &[Metadata]) -> Vec<String> {
    metas
        .iter()
        .filter(|m| is_finer_timestamp(&kind::native_label(m), m.scale()))
        .map(|m| m.name().to_string())
        .collect()
}

/// Whether a described column is a TIMESTAMP whose fraction is finer than a microsecond.
fn is_finer_timestamp(native: &str, scale: i8) -> bool {
    native.starts_with("timestamp") && arrow_convert::sub_microsecond(native, scale)
}

impl OracleSource {
    /// What `question` reads over the connection kept to `source`, or a new one, which is left for the next question.
    pub(crate) fn asked<T>(
        source: SourceLink<'_>,
        question: impl FnOnce(&mut Self) -> Result<T>,
    ) -> Result<T> {
        let mut src = Self::lent(source)?;
        let told = question(&mut src)?;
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

    /// Connect to `oracle://user:pass@host:port/service`, honouring the shared TLS config.
    pub fn connect_with_tls(url: &str, tls: Option<&TlsConfig>) -> Result<Self> {
        Ok(Self {
            described: Default::default(),
            conn: connect(url, tls)?,
            question_timeout_s: 0,
        })
    }

    /// Can this user read V$SYSSTAT and V$SYSTEM_EVENT, the harm and governor probes' views?
    pub fn sample_harm_views(url: &str, tls: Option<&TlsConfig>) -> Result<bool> {
        let src = Self::connect_with_tls(url, tls)?;
        harm_views_readable(|sql| src.parses(sql))
    }

    /// Parse `sql` on the server without executing it; a missing table or column fails here.
    pub fn parses(&self, sql: &str) -> Result<()> {
        self.describe(sql).map(drop)
    }

    /// Every row of `sql`, each cell as text, read through the same re-projection as an export.
    pub fn query_rows(&mut self, sql: &str) -> Result<Vec<Vec<Option<String>>>> {
        let sql = self.projected(sql)?.sql;
        let cursor = self.conn.query(&sql, &[]).ora()?;
        let n = cursor.columns().len();
        cursor
            .map(|row| {
                let row = row.ora()?;
                (0..n).map(|i| cell_text(&row, i)).collect()
            })
            .collect()
    }

    /// The first column of every row of `sql`, NULLs dropped.
    pub fn query_list(&mut self, sql: &str) -> Result<Vec<String>> {
        Ok(self
            .query_rows(sql)?
            .into_iter()
            .filter_map(|r| r.into_iter().next().flatten())
            .collect())
    }

    /// Every row of a `(name, number)` query, as integer pairs; `None` when the probe fails.
    fn named_counters(&self, sql: &str) -> Option<Vec<(String, i64)>> {
        let stmt = self
            .conn
            .statement(sql)
            .ok()?
            .prefetch_rows(COUNTER_ROWS)
            .build()
            .ok()?;
        let cursor = stmt.query(&[]).ok()?;
        let mut out = Vec::new();
        for row in cursor {
            let row = row.ok()?;
            let name = cell_text(&row, 0).ok()??;
            let value = whole_i64(cell_text(&row, 1).ok()??.parse().ok()?);
            out.push((name, value));
        }
        Some(out)
    }

    /// The statement `sql`, whose execution brings the first rows of a read that asks for `fetch` at a time.
    fn first_rows_of(&self, sql: &str, fetch: u32) -> Result<oracledb::Statement> {
        self.conn
            .statement(sql)
            .ora()?
            .fetch_array_size(fetch.min(FIRST_ROWS))
            .prefetch_rows(1)
            .build()
            .ora()
    }

    /// Column metadata of `query` without fetching a row.
    fn describe(&self, query: &str) -> Result<Vec<Metadata>> {
        let mut stmt = self
            .conn
            .statement(query)
            .ora()?
            .fetch_lobs()
            .build()
            .ora()?;
        stmt.ensure_fully_parsed().ora()?;
        Ok(stmt.out_metadata().to_vec())
    }

    /// `query` re-projected, with the description of the statement rivet fetches for it.
    fn fetched(&self, query: &str) -> Result<(Projection, Vec<Metadata>)> {
        let mut projection = self.projected(query)?;
        let metas = match projection.metas.take() {
            Some(metas) => metas,
            None => self.describe(&projection.sql)?,
        };
        Ok((projection, metas))
    }

    /// `query` re-projected so every column is one the row decoder reads correctly.
    fn projected(&self, query: &str) -> Result<Projection> {
        let metas = self.describe(query)?;
        let native: Vec<String> = metas.iter().map(native_type).collect();
        let kinds: Vec<(&str, OraKind)> =
            metas.iter().map(|m| (m.name(), OraKind::of(m))).collect();
        let SelectList {
            rewritten,
            cols,
            empty_flags,
        } = select_list(&kinds);
        let sql = if rewritten {
            if let Some(m) = metas.iter().find(|m| unreferenceable(m.name())) {
                return Err(alias_required(m.name()));
            }
            format!("SELECT {} FROM ({query}) \"_rivet_p\"", cols.join(", "))
        } else {
            query.to_string()
        };
        let objects: Vec<&str> = metas
            .iter()
            .filter(|m| OraKind::of(m) == OraKind::Object)
            .map(|m| m.name())
            .collect();
        if !objects.is_empty()
            && let Err(e) = self.describe(&sql)
        {
            if server_said(&e, &[932]) {
                return Err(object_columns_refused(&objects));
            }
            return Err(e);
        }
        let named = |kinds: &[OraKind]| {
            let of = metas.iter().filter(|m| kinds.contains(&OraKind::of(m)));
            of.map(|m| m.name().to_string()).collect::<Vec<_>>()
        };
        let date_columns = named(&[OraKind::Date, OraKind::Timestamp]);
        let interval_columns = named(&[OraKind::IntervalDs, OraKind::IntervalYm]);
        Ok(Projection {
            sql,
            native,
            date_columns,
            interval_columns,
            finer: finer_timestamps(&metas),
            empty_flags,
            metas: (!rewritten).then_some(metas),
        })
    }
}

/// A seek value as it is bound: text, or the timestamp it names when it is before year 1 and the key is a DATE or TIMESTAMP.
enum SeekBind {
    Text(String),
    Stamp(OracleTimestamp),
}

impl SeekBind {
    /// The driver value bound to the placeholder.
    fn as_db(&self) -> &dyn oracledb::ToDbValue {
        match self {
            Self::Text(v) => v,
            Self::Stamp(t) => t,
        }
    }
}

/// How the stored seek value of a key column is spelled: a date or timestamp read as itself (chrono years, 0 is 1 BC), one delivered as text (Oracle years, no year 0), an interval (every part signed), or any other key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SeekKey {
    Other,
    Dated,
    DatedAsText,
    Interval,
}

impl SeekKey {
    /// The spelling for the key of `request`, read from the columns the query describes.
    fn of(request: &ExportRequest<'_>, read: &Projection) -> Self {
        let Some(plan) = request.incremental else {
            return Self::Other;
        };
        let column = &plan.primary_column;
        if read.interval_columns.contains(column) {
            return Self::Interval;
        }
        if !read.date_columns.contains(column) {
            return Self::Other;
        }
        let alone = plan.mode == crate::config::IncrementalCursorMode::SingleColumn;
        match request.column_overrides.get(column) {
            Some(RivetType::String | RivetType::Text) if alone => Self::DatedAsText,
            _ => Self::Dated,
        }
    }
}

/// The bind for a seek value: a date key's value before year 1 is its Oracle timestamp (no year 0), a negative interval has its one sign in front, every other value is its text.
fn seek_bind(value: &str, key: SeekKey) -> SeekBind {
    if key == SeekKey::Interval {
        return SeekBind::Text(seeded!(
            "oracle-negative-interval-seek",
            value.to_string(),
            interval_sign_in_front(value)
        ));
    }
    seeded!(
        "keyset-far-year-seek-literal",
        SeekBind::Text(value.to_string()),
        before_year_one(value, key)
            .map_or_else(|| SeekBind::Text(value.to_string()), SeekBind::Stamp)
    )
}

/// The form Oracle reads back of an interval delivered with a sign on every part: `P-1Y-2M` is `-P1Y2M`, whose parts all share the sign.
fn interval_sign_in_front(value: &str) -> String {
    if value.contains('-') {
        format!("-{}", value.replace('-', ""))
    } else {
        value.to_string()
    }
}

/// The Oracle timestamp of a value before year 1 stored for a DATE or TIMESTAMP key.
fn before_year_one(value: &str, key: SeekKey) -> Option<OracleTimestamp> {
    use chrono::{Datelike, Timelike};
    let t = chrono::NaiveDateTime::parse_from_str(value, "%Y-%m-%dT%H:%M:%S%.f")
        .ok()
        .or_else(|| {
            chrono::NaiveDate::parse_from_str(value, "%Y-%m-%d")
                .ok()
                .and_then(|d| d.and_hms_opt(0, 0, 0))
        })?;
    let year = match key {
        SeekKey::Dated if t.year() <= 0 => t.year() - 1,
        SeekKey::DatedAsText if t.year().is_negative() => t.year(),
        SeekKey::Other | SeekKey::Interval | SeekKey::Dated | SeekKey::DatedAsText => return None,
    };
    OracleTimestamp::new_timestamp(
        i16::try_from(year).ok()?,
        u8::try_from(t.month()).ok()?,
        u8::try_from(t.day()).ok()?,
        u8::try_from(t.hour()).ok()?,
        u8::try_from(t.minute()).ok()?,
        u8::try_from(t.second()).ok()?,
        t.nanosecond(),
    )
    .ok()
}

/// One row cell as text, whatever its type — for scalar catalog probes.
fn cell_text(row: &Row, idx: usize) -> Result<Option<String>> {
    let Some(meta) = row.columns().get(idx) else {
        return Ok(None);
    };
    Ok(match OraKind::of(meta) {
        OraKind::Number => row
            .get::<Option<OracleNumber>>(idx)
            .ora()?
            .map(|n| n.to_string()),
        OraKind::BinaryFloat => row.get::<Option<f32>>(idx).ora()?.map(|v| v.to_string()),
        OraKind::BinaryDouble => row.get::<Option<f64>>(idx).ora()?.map(|v| v.to_string()),
        OraKind::Boolean => row.get::<Option<bool>>(idx).ora()?.map(|v| v.to_string()),
        OraKind::Date | OraKind::Timestamp => row
            .get::<Option<OracleTimestamp>>(idx)
            .ora()?
            .map(|t| arrow_convert::timestamp_micros(&arrow_convert::Stamp::of(&t)))
            .transpose()?
            .and_then(chrono::DateTime::from_timestamp_micros)
            .map(|dt| dt.format("%Y-%m-%dT%H:%M:%S%.6f").to_string()),
        OraKind::TimestampTz
        | OraKind::TimestampLtz
        | OraKind::IntervalDs
        | OraKind::IntervalYm
        | OraKind::Text
        | OraKind::Clob
        | OraKind::Blob
        | OraKind::Raw
        | OraKind::Rowid
        | OraKind::Json
        | OraKind::Object
        | OraKind::Vector
        | OraKind::Other => row.get::<Option<String>>(idx).ora()?,
    })
}

impl OracleSource {
    /// The first cell of `sql`'s first row, within the limit of a question.
    fn scalar_read(&mut self, sql: &str) -> Result<Option<String>> {
        let asked = crate::sql::Statement::spelled_by_owner(sql);
        self.query_scalar_within(&asked, self.question_timeout_s)
    }

    /// The first cell of `sql`'s first row, under the call timeout the connection has.
    fn first_cell(&mut self, sql: &str) -> Result<Option<String>> {
        let sql = self.projected(sql)?.sql;
        let mut cursor = self.conn.query(&sql, &[]).ora()?;
        match cursor.next() {
            Some(row) => cell_text(&row.ora()?, 0),
            None => Ok(None),
        }
    }

    /// One export under `tuning.statement_timeout_s`; `export` clears the call timeout after.
    fn export_within_budget(
        &mut self,
        request: &ExportRequest<'_>,
        sink: &mut dyn BatchSink,
    ) -> Result<()> {
        let projection = self.projected(request.query)?;
        let projected = crate::sql::Statement::spelled_by_owner(&*projection.sql);
        let reprojected = ExportRequest {
            query: &projected,
            ..*request
        };
        let built: BuiltQuery =
            build_export_query(&reprojected, crate::sql::dialect::SqlEngine::Oracle)?;
        let mut ctl =
            AdaptiveBatchController::new(request.tuning, request.tuning.batch_size.max(1));
        let stmt_timeout = (request.tuning.statement_timeout_s > 0)
            .then(|| std::time::Duration::from_secs(request.tuning.statement_timeout_s));
        let max_value_bytes = request.tuning.max_value_bytes();

        let started = std::time::Instant::now();
        let fetch = u32::try_from(request.tuning.batch_size.max(1)).unwrap_or(u32::MAX);
        let stmt = self.first_rows_of(&built.sql, fetch)?;
        self.conn.set_call_timeout(stmt_timeout).ora()?;
        let timed_out = |e: anyhow::Error| match stmt_timeout {
            Some(budget) if budget_spent(started.elapsed(), budget) => {
                crate::source::StatementDurationTimeout::oracle(budget.as_secs()).into()
            }
            _ => e,
        };
        let seek_key = SeekKey::of(request, &projection);
        let seek = built
            .cursor_param
            .as_deref()
            .map(|v| seek_bind(v, seek_key));
        let bind = seek.as_ref().map(SeekBind::as_db);
        let named = |rows: usize, e: anyhow::Error| {
            let asked = rows + request.tuning.batch_size.max(1);
            broken_text::named(self, &built.sql, bind, asked, e)
        };
        let binds: Vec<&dyn oracledb::ToDbValue> = bind.into_iter().collect();
        let mut cursor = stmt
            .query(&binds)
            .ora()
            .map_err(timed_out)
            .map_err(|e| named(0, e))?;
        let (row_index, metas, native) = described(cursor.columns(), &projection)?;
        refuse_sub_micro_cursor(request.incremental, &metas, &native)?;
        request.tell(
            &|declared| arrow_convert::oracle_type_mappings(&metas, &native, declared),
            Some(projection.finer()),
        )?;
        let empty_flags = projection.empty_flags.clone();
        let schema: SchemaRef = Arc::new(arrow_convert::oracle_schema(
            &metas,
            &native,
            request.column_overrides,
        )?);
        ctl.raise_configured_ceiling(request.tuning.effective_batch_size(Some(&schema)));
        sink.on_schema(Arc::clone(&schema))?;

        let long_cells = arrow_convert::LongCells::of(cursor.columns());
        let mut held = Held::default();
        let mut emit = |held: &mut Held<Row>, ctl: &mut AdaptiveBatchController| -> Result<()> {
            let batch = arrow_convert::rows_to_batch(
                held.rows(),
                &schema,
                max_value_bytes,
                &empty_flags,
                &row_index,
                &native,
            )?;
            let n = held.rows().len();
            held.clear();
            sink.on_batch(&batch)?;
            ctl.cap_from_first_batch(
                FirstBatch::of(&batch),
                &CapRule::for_engine(SqlEngine::Oracle, request.tuning.batch_size_memory_mb),
            );
            ctl.after_batch(|| None);
            ctl.throttle(n);
            Ok(())
        };
        let mut rows = 0;
        let take = |row: Row| -> Result<()> {
            rows += 1;
            if let Some(budget) = stmt_timeout
                && budget_spent(started.elapsed(), budget)
            {
                return Err(
                    crate::source::StatementDurationTimeout::oracle(budget.as_secs()).into(),
                );
            }
            let bytes = long_cells.row_bytes(&row);
            if held.takes(row, bytes, ctl.target()) {
                emit(&mut held, &mut ctl)?;
            }
            Ok(())
        };
        each_row(&mut cursor, fetch, take, timed_out).map_err(|e| named(rows, e))?;
        if !held.rows().is_empty() {
            emit(&mut held, &mut ctl)?;
        }
        Ok(())
    }
}

/// Hands the rows of `cursor` to `take`, `fetch` a request, while the answer still arrives; `failed` words an error of the read.
fn each_row(
    cursor: &mut Cursor,
    fetch: u32,
    mut take: impl FnMut(Row) -> Result<()>,
    failed: impl Fn(anyhow::Error) -> anyhow::Error,
) -> Result<()> {
    cursor.set_fetch_array_size(seeded!(
        "oracle-lob-rows-fetched-sixteen-at-a-time",
        fetch.min(FIRST_ROWS),
        fetch
    ));
    let mut taken = Ok(());
    let read = cursor.stream(PORTION_BYTES, &mut |rows| {
        taken = rows.into_iter().try_for_each(&mut take);
        match taken {
            Ok(()) => ControlFlow::Continue(()),
            Err(_) => ControlFlow::Break(()),
        }
    });
    taken?;
    read.ora().map_err(failed)
}

/// Refuse an incremental read whose cursor column the server described as a timestamp finer than a microsecond.
fn refuse_sub_micro_cursor(
    cursor: Option<&crate::source::cursor_plan::IncrementalCursorPlan>,
    metas: &[Metadata],
    native: &[String],
) -> Result<()> {
    let cursor_cols: Vec<(&str, bool, &str)> = metas
        .iter()
        .zip(native)
        .map(|(m, n)| {
            let sub = arrow_convert::sub_microsecond(&kind::native_label(m), m.scale());
            (m.name(), sub, n.as_str())
        })
        .collect();
    if let Some(why) = sub_micro_cursor_refusal(cursor, &cursor_cols) {
        crate::rivet_bail!(
            crate::error::codes::SOURCE_CURSOR_FINER_THAN_MICROSECOND,
            "{why}"
        );
    }
    Ok(())
}

/// The refusal for an incremental cursor on a TIMESTAMP finer than the microsecond rivet stores.
fn sub_micro_cursor_refusal(
    cursor: Option<&crate::source::cursor_plan::IncrementalCursorPlan>,
    cols: &[(&str, bool, &str)],
) -> Option<String> {
    let c = cursor?;
    [
        Some(c.primary_column.as_str()),
        c.fallback_column.as_deref(),
    ]
    .into_iter()
    .flatten()
    .find_map(|want| {
        cols.iter()
            .find(|(name, sub, _)| *sub && name.eq_ignore_ascii_case(want))
            .map(|(name, _, native)| {
                format!(
                    "oracle: incremental cursor column {name} is {} — rivet keeps timestamps \
                         to the microsecond, so the saved cursor falls below its own row and every \
                         run would export that row again. Read it as CAST({name} AS TIMESTAMP(6)) \
                         in a `query:`, or use a cursor column with at most 6 fractional digits.",
                    native.to_uppercase()
                )
            })
    })
}

/// The first `native` columns the server described, or the refusal when it described fewer.
fn described_columns<M>(metas: &[M], native: usize) -> Result<&[M]> {
    metas.get(..native).ok_or_else(|| {
        crate::error::coded(
            crate::error::codes::SOURCE_COLUMNS_CHANGED_UNDER_READ,
            format!(
                "oracle: describing the re-projected statement returned {} columns where the \
                 original statement has {native}: a column left the table between the two. \
                 This read wrote nothing.",
                metas.len()
            ),
        )
    })
}

/// The result columns the schema carries, and where each sits in a row.
fn result_columns<M: Clone>(
    all: &[M],
    native: usize,
    empty_flags: &[Option<usize>],
) -> Option<(Vec<usize>, Vec<M>)> {
    let tail = native + empty_flags.iter().flatten().count();
    let row_index: Vec<usize> = (0..native).chain(tail..all.len()).collect();
    let metas = row_index
        .iter()
        .map(|&i| all.get(i).cloned())
        .collect::<Option<Vec<M>>>()?;
    (all.len() >= tail).then_some((row_index, metas))
}

/// The exported columns of a result: their places, their metadata and their declared types.
fn described(
    all: &[Metadata],
    projection: &Projection,
) -> Result<(Vec<usize>, Vec<Metadata>, Vec<String>)> {
    let Some((row_index, metas)) =
        result_columns(all, projection.native.len(), &projection.empty_flags)
    else {
        crate::rivet_bail!(
            crate::error::codes::SOURCE_COLUMNS_CHANGED_UNDER_READ,
            "oracle: the query returned {} column(s) where its type probe, a moment earlier, \
             described {}: a column left the table between the two. This read wrote nothing.",
            all.len(),
            projection.native.len()
        );
    };
    let mut native = projection.native.clone();
    native.extend(metas.iter().skip(projection.native.len()).map(native_type));
    Ok((row_index, metas, native))
}

/// The name a CDC stream gives a table as `cfg`, each part as the catalog spells it.
fn captured_relation(cfg: &str) -> Vec<crate::sql::NamePart> {
    let parts = match cfg.rsplit_once('.') {
        Some((owner, table)) => vec![owner, table],
        None => vec![cfg],
    };
    let exact = |part| crate::sql::NamePart {
        name: crate::sql::oracle_catalog_name(part),
        quoted: true,
    };
    parts.into_iter().map(exact).collect()
}

/// Rows of a catalog read, every cell as text.
type TextRows = Vec<Vec<Option<String>>>;

/// What `:tab` of `:own` declares of its column `:col`, in the form of [`Declared::read`]; the names are bound for the reason of [`rows_about`].
const DECLARED_SQL: &str = "SELECT c.nullable || NVL2(t.table_name, 'T', '') FROM all_tab_columns c \
     LEFT JOIN all_tables t ON t.owner = c.owner AND t.table_name = c.table_name \
     WHERE c.owner = NVL(:own, SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')) \
       AND c.table_name = :tab AND c.column_name = :col";

/// Every row of the catalog read `sql` about the table `:tab` of `:own` (`None` is the session's schema); the names are bound, so the server parses one statement however many tables are asked.
fn rows_about(conn: &Connection, sql: &str, owner: Option<&str>, table: &str) -> Result<TextRows> {
    text_rows(
        conn.query_named(sql, &[("own", &owner), ("tab", &table)])
            .ora()?,
    )
}

/// Every row of `cursor`, each cell as text.
fn text_rows(cursor: oracledb::Cursor) -> Result<TextRows> {
    let n = cursor.columns().len();
    cursor
        .map(|r| {
            let r = r.ora()?;
            (0..n).map(|i| r.get::<Option<String>>(i).ora()).collect()
        })
        .collect()
}

/// The columns of a table's primary (`P`) and foreign (`R`) keys as `(kind, column)`; one text for every caller, because the server spends most of a second parsing any read of `all_constraints`.
const KEYS_SQL: &str = "SELECT c.constraint_type, cc.column_name \
     FROM all_constraints c JOIN all_cons_columns cc \
       ON cc.owner = c.owner AND cc.constraint_name = c.constraint_name AND cc.table_name = c.table_name \
     WHERE (c.constraint_type = 'R' \
            OR c.constraint_type = 'P' AND c.status = 'ENABLED' AND c.validated = 'VALIDATED') \
       AND c.table_name = :tab \
       AND c.owner = NVL(:own, SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')) \
     ORDER BY cc.position";

/// The columns `keys`, read by [`KEYS_SQL`], gives for the keys of `kind`, in key order.
fn columns_of_kind<'a>(
    kind: &str,
    keys: impl IntoIterator<Item = &'a Vec<Option<String>>>,
) -> Vec<String> {
    keys.into_iter()
        .filter(|r| r.first().is_some_and(|k| k.as_deref() == Some(kind)))
        .filter_map(|r| r.get(1)?.clone())
        .collect()
}

/// The owner (`None` for a bare name) and table of `name` as the catalog spells them; `None` for a name of more parts.
fn owner_and_table(name: &[crate::sql::NamePart]) -> Option<(Option<String>, String)> {
    match name {
        [table] => Some((None, spelled(table))),
        [owner, table] => Some((Some(spelled(owner)), spelled(table))),
        [] | [_, _, _, ..] => None,
    }
}

/// The name `part` has in the catalog: an unquoted one is folded to upper case.
fn spelled(part: &crate::sql::NamePart) -> String {
    match part.quoted {
        true => part.name.clone(),
        false => part.name.to_uppercase(),
    }
}

/// The owner, table and column, as the catalog spells them, that `column` of `query`, written `read` in the shared lexis, is a bare reference to; `None` for an expression, or a query of more than one relation.
fn declared_column(
    read: &str,
    query: &str,
    column: &str,
) -> Option<(Option<String>, String, String)> {
    let (owner, table) = owner_and_table(&crate::sql::single_relation(read, false)?)?;
    let base = seeded!(
        "cursor-nullability-not-traced-to-its-source-column",
        Some(column.to_string()),
        crate::sql::bare_column_source(query, column).map(|part| spelled(&part))
    )?;
    Some((owner, table, base))
}

/// The schema a name is looked up in: the one it carries, or the session's.
const NAMED_OR_CURRENT_SCHEMA: &str = "NVL(:own, SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA'))";

/// What `all_objects` says of a table, view or materialized view: its owner and number, and for a table the second it was last altered in and `Y` once that second is over; one text for every caller, because parsing a read of `all_objects` is among the dearest of the dictionary.
fn object_sql() -> String {
    format!(
        "SELECT NVL2(MIN(o.owner), MIN(o.owner) || CHR(30) \
         || MAX(DECODE(o.object_type, 'TABLE', o.object_id)), NULL), \
         MAX(DECODE(o.object_type, 'TABLE', o.timestamp)), \
         CASE WHEN MAX(DECODE(o.object_type, 'TABLE', o.timestamp)) \
         < TO_CHAR(SYSDATE, 'YYYY-MM-DD:HH24:MI:SS') THEN 'Y' END FROM all_objects o \
         WHERE o.owner = {NAMED_OR_CURRENT_SCHEMA} AND o.object_name = :tab \
         AND o.object_type IN ('TABLE', 'VIEW', 'MATERIALIZED VIEW')"
    )
}

/// The read of the owner a synonym stands for; a bare name is looked up among the public synonyms last.
fn synonym_owner_sql() -> String {
    let synonym = |of: &str| {
        format!(
            "(SELECT MIN(s.table_owner || NVL2(s.db_link, '@' || s.db_link, '') || CHR(30) || b.object_id) \
             FROM all_synonyms s LEFT JOIN all_objects b ON b.owner = s.table_owner \
             AND b.object_name = s.table_name AND b.object_type = 'TABLE' AND s.db_link IS NULL \
             WHERE s.owner = {of} AND s.synonym_name = :tab)"
        )
    };
    format!(
        "SELECT COALESCE({}, {}) FROM dual",
        synonym(NAMED_OR_CURRENT_SCHEMA),
        synonym("NVL2(:own, NULL, 'PUBLIC')")
    )
}

/// The first answer of `ask` to the object read and then the synonym read; the synonyms are not asked for a name that is an object, because parsing `all_synonyms` is among the dearest reads of the dictionary.
fn schema_answer(mut ask: impl FnMut(&str) -> Result<TextRows>) -> Result<Option<String>> {
    for sql in [object_sql(), synonym_owner_sql()] {
        if let Some(found) = ask(&sql)?.into_iter().flatten().next().flatten() {
            return Ok(Some(found));
        }
    }
    Ok(None)
}

impl Catalog for OracleSource {
    fn type_mappings(
        &mut self,
        query: &crate::sql::Statement,
        column_overrides: &ColumnOverrides,
    ) -> Result<Vec<TypeMapping>> {
        let (projection, metas) = self.fetched(query)?;
        let mappings = arrow_convert::oracle_type_mappings(
            described_columns(&metas, projection.native.len())?,
            &projection.native,
            column_overrides,
        );
        self.described.keep(query, (projection, metas));
        mappings
    }

    fn statement_mappings(
        &mut self,
        query: &crate::sql::Statement,
        column_overrides: &ColumnOverrides,
    ) -> Result<Vec<crate::types::TypeMapping>> {
        self.type_mappings(query, column_overrides)
    }

    fn primary_key(&mut self, table: TableName<'_>) -> Result<Option<Vec<String>>> {
        let Some((owner, name)) = owner_and_table(&captured_relation(table.as_written())) else {
            return Ok(None);
        };
        let sql = seeded!(
            "unheld-key-told-as-a-key",
            &KEYS_SQL.replace(
                " AND c.status = 'ENABLED' AND c.validated = 'VALIDATED'",
                ""
            ),
            KEYS_SQL
        );
        let keys = rows_about(&self.conn, sql, owner.as_deref(), &name)?;
        Ok(crate::source::non_empty_keys(columns_of_kind("P", &keys)))
    }

    fn readable_columns(&mut self, table: TableName<'_>) -> Result<Option<ReadableColumns>> {
        column_grants::readable_relation(self, table.as_written())
            .map(|(_, _, r)| r)
            .map(Some)
    }

    fn column_nullable(
        &mut self,
        query: &crate::sql::Statement,
        column: &str,
    ) -> Result<Answer<(), HoldsNull>> {
        let described = |source: &mut Self| -> Result<Option<bool>> {
            let (projection, metas) = match source.described.take(query) {
                Some(fetched) => fetched,
                None => source.fetched(query)?,
            };
            let metas = metas.get(..projection.native.len()).unwrap_or(&metas);
            Ok(column_named(metas, |m| m.name(), column).map(|m| m.nullable()))
        };
        if seeded!(
            "cursor-nullability-claimed-without-the-table-catalog",
            true,
            false
        ) {
            return Ok(nullability(described(self)?));
        }
        let read = crate::sql::shared_text(crate::sql::dialect::SqlEngine::Oracle, query);
        let declared = match declared_column(&read, query, column) {
            Some((owner, table, base)) => {
                let names: [(&str, &dyn oracledb::ToDbValue); 3] =
                    [("own", &owner), ("tab", &table), ("col", &base)];
                text_rows(self.conn.query_named(DECLARED_SQL, &names).ora()?)?
            }
            None => Vec::new(),
        };
        let answer = declared.first().and_then(|row| row.first()?.as_deref());
        let declared = Declared::read(answer);
        declared_nullability(declared, crate::sql::rows_of_one_relation(&read), || {
            described(self)
        })
    }

    fn finer_than_microsecond_columns(&mut self, table: TableName<'_>) -> Result<Vec<String>> {
        let (owner, table) = crate::sql::oracle_catalog_preds(table);
        Ok(declared_wider_columns(self, &owner, &table)?
            .into_iter()
            .filter(|(_, wider)| *wider == crate::source::keyset_key::Wider::FinerTimestamp)
            .map(|(column, _)| column)
            .collect())
    }

    fn finer_than_microsecond_in_query(
        &mut self,
        query: &crate::sql::Statement,
    ) -> Result<Vec<String>> {
        Ok(finer_timestamps(&self.describe(query)?))
    }

    fn refuse_read(
        &mut self,
        query: &crate::sql::Statement,
        cursor: Option<&crate::source::cursor_plan::IncrementalCursorPlan>,
    ) -> Result<()> {
        if cursor.is_none() {
            return Ok(());
        }
        let metas = self.describe(query)?;
        let native: Vec<String> = metas.iter().map(native_type).collect();
        refuse_sub_micro_cursor(cursor, &metas, &native)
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
        added_columns::filled_without_a_change(self, table, added)
    }

    fn held_by_older_rows(
        &mut self,
        table: TableName<'_>,
        added: &[String],
    ) -> Result<Vec<crate::source::catalog::Filled>> {
        self.filled_without_a_change(table, added, false)
    }

    fn column_marks(
        &mut self,
        table: TableName<'_>,
    ) -> Result<Vec<crate::source::catalog::ColumnMark>> {
        column_alters::marks(self, table)
    }

    fn captured_relations(
        &mut self,
        captured: &[String],
    ) -> Result<Vec<Option<Vec<crate::sql::NamePart>>>> {
        Ok(captured
            .iter()
            .map(|c| Some(captured_relation(c)))
            .collect())
    }

    fn schemas_of(
        &mut self,
        relations: &[Vec<crate::sql::NamePart>],
    ) -> Result<Vec<Option<crate::sql::FoundRelation>>> {
        relations
            .iter()
            .map(|name| {
                let Some((owner, table)) = owner_and_table(name) else {
                    return Ok(None);
                };
                let found =
                    schema_answer(|sql| rows_about(&self.conn, sql, owner.as_deref(), &table))?;
                Ok(found.and_then(|f| crate::sql::answers_of(&f).pop().flatten()))
            })
            .collect()
    }

    fn captured_facts(
        &mut self,
        _tables: &[crate::source::catalog::CapturedTable],
    ) -> Result<Vec<Option<crate::source::catalog::CapturedFacts>>> {
        Ok(Vec::new())
    }
}

impl Source for OracleSource {
    /// Only the time of a question is limited: a read waits for no table lock.
    fn limit_statements(&mut self, limits: crate::tuning::StatementLimits) -> Result<()> {
        self.question_timeout_s = limits.question_timeout_s;
        Ok(())
    }

    fn pin_incarnation(&mut self, _collection: &str, _incarnation: &str) {}

    fn key_sampler(&mut self) -> Option<&mut dyn crate::source::KeySampler> {
        None
    }

    fn renew(&mut self, ask: bool) -> bool {
        self.question_timeout_s = 0;
        !ask || self.conn.ping().is_ok()
    }

    fn replication_slot_exists(&mut self, _slot: &str) -> Result<bool> {
        crate::rivet_bail!(
            crate::error::codes::CONFIG_SOURCE_MODE_UNSUPPORTED,
            "replication slots are not supported for this source"
        )
    }

    fn types(&self) -> &'static dyn crate::types::EngineTypes {
        &OracleEngine
    }

    fn catalog(&mut self) -> &mut dyn Catalog {
        self
    }

    fn introspect_for_chunking(
        &mut self,
        qualified_table: TableName<'_>,
    ) -> Result<crate::source::TableIntrospection> {
        introspect_oracle_on(self, qualified_table)
    }

    fn export(&mut self, request: &ExportRequest<'_>, sink: &mut dyn BatchSink) -> Result<()> {
        let result = self.export_within_budget(request, sink);
        let reset = self.conn.set_call_timeout(None).ora();
        result.and(reset)
    }

    fn query_scalar(&mut self, sql: &crate::sql::Statement) -> Result<Option<String>> {
        self.scalar_read(sql)
    }

    fn query_scalar_within(
        &mut self,
        sql: &crate::sql::Statement,
        statement_timeout_s: u64,
    ) -> Result<Option<String>> {
        if statement_timeout_s == 0 {
            return self.first_cell(sql);
        }
        let budget = std::time::Duration::from_secs(statement_timeout_s);
        self.conn.set_call_timeout(Some(budget)).ora()?;
        let started = std::time::Instant::now();
        let read = self.first_cell(sql).map_err(|e| {
            if budget_spent(started.elapsed(), budget) {
                let stop = crate::source::StatementDurationTimeout::oracle(statement_timeout_s);
                crate::source::StatementDurationTimeout::of_a_question(stop.into())
            } else {
                e
            }
        });
        let reset = self.conn.set_call_timeout(None).ora();
        read.and_then(|v| reset.map(|()| v))
    }

    /// Source-harm counters over the run window (needs SELECT on V$SYSSTAT / V$SYSTEM_EVENT, e.g.
    fn harm_counters(&mut self) -> Option<Vec<(String, i64)>> {
        self.named_counters(HARM_COUNTERS_SQL)
    }

    /// Foreign redo-write pressure for the governor.
    fn sample_governor_pressure(&mut self) -> Option<u64> {
        self.scalar_read("SELECT value FROM v$sysstat WHERE name = 'redo log space requests'")
            .ok()
            .flatten()
            .and_then(|s| s.parse::<u64>().ok())
    }

    fn server_context(&mut self) -> Option<String> {
        let version = self.conn.version().ok()?;
        let banner = self
            .scalar_read("SELECT banner_full FROM v$version WHERE ROWNUM = 1")
            .ok()
            .flatten();
        Some(
            serde_json::json!({
                "engine": "oracle",
                "version": format!("{version:?}"),
                "banner": banner,
            })
            .to_string(),
        )
    }

    fn refuse_unstreamable(&mut self, table: TableName<'_>) -> Result<()> {
        cdc::tables::refuse_unmineable_by(table.as_written(), |sql| self.query_rows(sql))
    }
}

/// Whether a catalog column type is a timestamp finer than the microsecond, which the run refuses as a cursor.
pub fn is_sub_microsecond_type(data_type: &str, scale: Option<i32>) -> bool {
    arrow_convert::sub_microsecond(
        &data_type.to_lowercase(),
        scale.map_or(0, |s| i8::try_from(s.max(0)).unwrap_or(i8::MAX)),
    )
}

/// Whether a catalog `(data_type, precision, scale)` is a NUMBER with a scale or a FLOAT.
pub(crate) fn is_inexact_number_type(
    data_type: &str,
    precision: Option<u32>,
    scale: Option<i32>,
) -> bool {
    if seeded!("keyset-key-oracle-inexact-number-admitted", true, false) {
        return false;
    }
    match data_type {
        "FLOAT" => true,
        "NUMBER" => scale != Some(0) && (precision.is_some() || scale.is_some()),
        _ => false,
    }
}

/// The columns of the table named by the catalog literals `owner` and `table` that the catalog declares wider than the type the driver delivers.
pub fn declared_wider_columns(
    src: &mut OracleSource,
    owner: &str,
    table: &str,
) -> Result<Vec<(String, crate::source::keyset_key::Wider)>> {
    use crate::source::keyset_key::Wider;
    Ok(src
        .query_rows(&format!(
            "SELECT column_name, data_type, data_precision, data_scale FROM all_tab_columns \
             WHERE owner = {owner} AND table_name = {table} \
               AND (data_type LIKE 'TIMESTAMP%' OR data_type IN ('NUMBER', 'FLOAT'))"
        ))?
        .into_iter()
        .filter_map(|r| match r.as_slice() {
            [Some(col), Some(ty), precision, scale] => {
                let precision = precision.as_deref().and_then(|v| v.parse().ok());
                let scale = scale.as_deref().and_then(|v| v.parse().ok());
                let kind = if is_sub_microsecond_type(ty, scale) {
                    Wider::FinerTimestamp
                } else if is_inexact_number_type(ty, precision, scale) {
                    Wider::InexactNumber
                } else {
                    return None;
                };
                Some((col.clone(), kind))
            }
            _ => None,
        })
        .collect())
}

/// The widest Oracle `NUMBER(p, 0)` range chunking slices as an integer; a value past i64 is refused when the bounds are read.
const ORACLE_RANGE_INT_MAX_PRECISION: u32 = 19;

/// The `all_tab_columns tc` predicate for an Oracle column range chunking slices as an integer.
fn oracle_range_int_pred() -> String {
    let max_precision = seeded!(
        "oracle-number19-not-integer",
        18,
        ORACLE_RANGE_INT_MAX_PRECISION
    );
    format!(
        "tc.data_type = 'NUMBER' AND tc.data_scale = 0 AND tc.data_precision <= {max_precision}"
    )
}

/// Catalog facts the planner needs to chunk or keyset-page `qualified_table`.
fn introspect_oracle_on(
    src: &mut OracleSource,
    qualified_table: TableName<'_>,
) -> Result<crate::source::TableIntrospection> {
    let (owner, table) = crate::sql::oracle_catalog_preds(qualified_table);
    let row_estimate = src
        .scalar_read(&format!(
            "SELECT NVL(num_rows, 0) FROM all_tables WHERE owner = {owner} AND table_name = {table}"
        ))?
        .and_then(|s| s.parse::<i64>().ok())
        .unwrap_or(0);
    let int_pred = oracle_range_int_pred();
    let int_columns = src.query_list(&format!(
        "SELECT tc.column_name FROM all_tab_columns tc \
         WHERE tc.owner = {owner} AND tc.table_name = {table} AND {int_pred} ORDER BY tc.column_id"
    ))?;
    let single_int_pk = src
        .scalar_read(&format!(
            "SELECT MIN(cc.column_name) FROM all_constraints c \
             JOIN all_cons_columns cc ON cc.owner = c.owner AND cc.constraint_name = c.constraint_name \
             JOIN all_tab_columns tc ON tc.owner = cc.owner AND tc.table_name = cc.table_name \
               AND tc.column_name = cc.column_name \
             WHERE c.constraint_type = 'P' AND c.owner = {owner} AND c.table_name = {table} \
             HAVING COUNT(*) = 1 AND MIN(CASE WHEN {int_pred} THEN 1 ELSE 0 END) = 1"
        ))?;
    let keyset_keys = src
        .query_rows(&format!(
            "SELECT ic.column_name, \
                    MAX(CASE WHEN c.constraint_type = 'P' THEN 1 ELSE 0 END) is_pk \
             FROM all_indexes i \
             JOIN all_ind_columns ic ON ic.index_owner = i.owner AND ic.index_name = i.index_name \
             JOIN all_tab_columns tc ON tc.owner = i.table_owner AND tc.table_name = i.table_name \
               AND tc.column_name = ic.column_name \
             LEFT JOIN all_constraints c ON c.owner = i.table_owner AND c.index_name = i.index_name \
               AND c.constraint_type = 'P' \
             WHERE i.uniqueness = 'UNIQUE' AND i.table_owner = {owner} AND i.table_name = {table} \
               AND tc.nullable = 'N' \
               AND (SELECT COUNT(*) FROM all_ind_columns x \
                    WHERE x.index_owner = i.owner AND x.index_name = i.index_name) = 1 \
             GROUP BY ic.column_name \
             ORDER BY is_pk DESC, ic.column_name"
        ))?
        .into_iter()
        .filter_map(|r| r.into_iter().next().flatten())
        .collect();
    let declared_wider = declared_wider_columns(src, &owner, &table)?;
    let mut introspection = crate::source::TableIntrospection {
        single_int_pk,
        keyset_keys,
        row_estimate,
        avg_row_bytes: None,
        int_columns,
        ..Default::default()
    };
    introspection.declared_wider = declared_wider;
    Ok(introspection)
}

#[cfg(test)]
mod tests {
    use crate::source::oracle;
    use crate::source::oracle::{
        Projection, SeekBind, SeekKey, declared_column, described_columns, owner_and_table,
        schema_answer, seek_bind,
    };

    /// The synonyms are asked only for a name the objects do not hold, and the first answer counts.
    #[test]
    fn the_synonyms_are_asked_only_for_a_name_that_is_no_object() {
        let some = |s: &str| Some(s.to_string());
        for (object, synonym, answer, asked) in [
            (some("APP"), some("HR"), some("APP"), 1),
            (None, some("HR"), some("HR"), 2),
            (None, None, None, 2),
        ] {
            let mut seen = Vec::new();
            let found = schema_answer(|sql| {
                assert!(sql.contains(":own") && sql.contains(":tab"), "{sql}");
                let view = ["all_synonyms", "all_objects"]
                    .into_iter()
                    .find(|view| sql.contains(&format!("FROM {view} ")));
                seen.extend(view);
                Ok(match view {
                    Some("all_objects") => vec![vec![object.clone(), some("s"), some("Y")]],
                    _ => vec![vec![synonym.clone()]],
                })
            });
            assert_eq!(found.unwrap(), answer);
            assert_eq!(seen, ["all_objects", "all_synonyms"][..asked]);
        }
    }

    /// The declaration is read of the column behind a bare reference, each name as the catalog spells it.
    #[test]
    fn the_declaration_read_is_of_the_column_behind_a_bare_reference() {
        let asked = |query: &str| declared_column(query, query, "C");
        let own = |s: &str| s.to_string();
        let named = Some((Some(own("HR")), own("T"), own("A")));
        assert_eq!(asked("SELECT a AS c FROM hr.t"), named);
        let quoted = Some((None, own("T"), own("a")));
        assert_eq!(asked("SELECT \"a\" AS c FROM t"), quoted);
        assert_eq!(asked("SELECT a + 1 AS c FROM t"), None);
        assert_eq!(asked("SELECT a AS c FROM t, u"), None);
        assert_eq!(asked("SELECT a AS c FROM a.b.t"), None);
    }

    /// A bare name has no owner, a qualified one its own, unquoted parts in upper case; a name of three parts is not asked.
    #[test]
    fn the_schema_read_binds_each_name_of_the_query() {
        let names = crate::sql::relations_read("SELECT * FROM t, hr.\"O'x\", a.b.c");
        let bound: Vec<_> = names.iter().map(|n| owner_and_table(n)).collect();
        let own = |s: &str| Some(s.to_string());
        assert_eq!(
            bound,
            [
                Some((None, "T".to_string())),
                Some((own("HR"), "O'x".to_string())),
                None
            ]
        );
    }

    /// A closed port's error keeps the socket's own reason, which the driver prints as a cause.
    #[test]
    fn a_driver_error_prints_its_cause_after_its_own_line() {
        let refused = oracledb::Config::default()
            .set_credentials("u", "p")
            .set_connect_string("127.0.0.1:1/X")
            .and_then(oracledb::connect)
            .unwrap_err();
        let text = with_causes(&refused);
        assert!(text.starts_with(&format!("{refused}: ")), "{text}");
        assert!(text.contains("refused"), "{text}");
    }

    #[test]
    fn a_captured_name_is_looked_up_as_the_catalog_spells_it() {
        let names = |cfg: &str| -> Vec<String> {
            let parts = oracle::captured_relation(cfg);
            assert!(parts.iter().all(|p| p.quoted));
            parts.into_iter().map(|p| p.name).collect()
        };
        assert_eq!(names("rivet.orders"), ["RIVET", "ORDERS"]);
        assert_eq!(names("rivet.\"Orders\""), ["RIVET", "Orders"]);
        assert_eq!(names("orders"), ["ORDERS"]);
    }

    #[test]
    fn a_describe_that_returns_fewer_columns_than_the_original_is_refused_by_code() {
        assert_eq!(described_columns(&[1, 2, 3], 2).unwrap(), &[1, 2]);
        assert_eq!(described_columns(&[1, 2], 2).unwrap(), &[1, 2]);
        let e = described_columns(&[1], 2).unwrap_err();
        assert_eq!(
            crate::error::code_of(&e).map(|c| c.id),
            Some(crate::error::codes::SOURCE_COLUMNS_CHANGED_UNDER_READ.id)
        );
        assert!(e.to_string().contains("returned 1 columns"));
    }

    /// A cursor column that is a date or an interval is spelled as one, a date read alone as text when its override says text.
    #[test]
    fn a_seek_key_is_spelled_by_the_type_of_its_cursor_column() {
        use crate::config::IncrementalCursorMode::{Coalesce, SingleColumn};
        use crate::types::RivetType;
        let tuning = rivet_config::facade::tuning::SourceTuning::from_config(None);
        let read = Projection {
            date_columns: vec!["D".to_string()],
            interval_columns: vec!["I".to_string()],
            ..Projection::default()
        };
        let key = |column: &str, mode, declared: Option<RivetType>| {
            let plan = crate::source::cursor_plan::IncrementalCursorPlan {
                primary_column: column.into(),
                fallback_column: None,
                mode,
                settle: None,
            };
            let overrides = declared
                .map(|t| (column.to_string(), t))
                .into_iter()
                .collect();
            let asked = crate::sql::Statement::in_test("q");
            let mut request = oracle::ExportRequest::unwrapped(&asked, &tuning, &overrides);
            request.incremental = Some(&plan);
            SeekKey::of(&request, &read)
        };
        assert_eq!(key("D", SingleColumn, None), SeekKey::Dated);
        assert_eq!(
            key("D", SingleColumn, Some(RivetType::Date)),
            SeekKey::Dated
        );
        assert_eq!(
            key("D", SingleColumn, Some(RivetType::String)),
            SeekKey::DatedAsText
        );
        assert_eq!(
            key("D", SingleColumn, Some(RivetType::Text)),
            SeekKey::DatedAsText
        );
        assert_eq!(key("N", SingleColumn, None), SeekKey::Other);
        assert_eq!(key("D", Coalesce, None), SeekKey::Dated);
        assert_eq!(key("D", Coalesce, Some(RivetType::Text)), SeekKey::Dated);
        assert_eq!(key("N", Coalesce, None), SeekKey::Other);
        assert_eq!(key("I", SingleColumn, None), SeekKey::Interval);
        assert_eq!(key("I", Coalesce, None), SeekKey::Interval);
        let none = std::iter::empty().collect();
        let asked = crate::sql::Statement::in_test("q");
        let whole = oracle::ExportRequest::unwrapped(&asked, &tuning, &none);
        assert_eq!(SeekKey::of(&whole, &read), SeekKey::Other);
    }

    /// An interval key's negative value binds with one sign in front, and no other key's text is changed.
    #[test]
    fn a_negative_interval_binds_with_its_sign_in_front() {
        let bound = |value: &str, key| match seek_bind(value, key) {
            SeekBind::Text(v) => v,
            SeekBind::Stamp(_) => panic!("{value} binds as a timestamp"),
        };
        for (value, want) in [
            ("P-1Y-1M", "-P1Y1M"),
            ("P-1DT-2H-3.5S", "-P1DT2H3.5S"),
            ("PT-0.5S", "-PT0.5S"),
            ("PT0S", "PT0S"),
            ("P1DT2H", "P1DT2H"),
        ] {
            assert_eq!(bound(value, SeekKey::Interval), want);
            assert_eq!(bound(value, SeekKey::Other), value);
        }
    }

    /// The timestamp a seek value binds as, or `None` when it binds as its text.
    fn stamp_of(value: &str, key: SeekKey) -> Option<(i16, u8, u8, u8, u8, u8, u32)> {
        match seek_bind(value, key) {
            SeekBind::Stamp(t) => Some((
                t.year(),
                t.month(),
                t.day(),
                t.hour(),
                t.minute(),
                t.second(),
                t.nanoseconds(),
            )),
            SeekBind::Text(v) => {
                assert_eq!(v, value);
                None
            }
        }
    }

    /// A DATE or TIMESTAMP key's value before year 1 binds as an Oracle timestamp (no year 0), and every other value binds as its text.
    #[test]
    fn a_seek_value_before_year_one_binds_as_the_timestamp_it_names_and_no_other_does() {
        let dated = SeekKey::Dated;
        assert_eq!(
            stamp_of("-0001-08-24T01:02:03.456789", dated),
            Some((-2, 8, 24, 1, 2, 3, 456_789_000))
        );
        assert_eq!(
            stamp_of("-0001-08-24", dated),
            Some((-2, 8, 24, 0, 0, 0, 0))
        );
        assert_eq!(
            stamp_of("0000-01-01T00:00:00.000000", dated),
            Some((-1, 1, 1, 0, 0, 0, 0))
        );
        assert_eq!(
            stamp_of("-0003-01-01T00:00:00.000000", SeekKey::DatedAsText),
            Some((-3, 1, 1, 0, 0, 0, 0))
        );
        assert_eq!(
            stamp_of("0000-01-01T00:00:00.000000", SeekKey::DatedAsText),
            None
        );
        assert_eq!(
            stamp_of("-0001-12-31T23:59:59.999999", SeekKey::DatedAsText),
            Some((-1, 12, 31, 23, 59, 59, 999_999_000))
        );
        for key in [SeekKey::Dated, SeekKey::DatedAsText] {
            for value in [
                "0001-01-01T00:00:00.000000",
                "2024-02-29T01:02:03.000000",
                "9999-12-31T23:59:59.999999",
                "-5",
                "abc",
                "",
            ] {
                assert_eq!(stamp_of(value, key), None, "{key:?} {value}");
            }
        }
        for value in ["-0001-08-24T01:02:03.456789", "0000-01-01T00:00:00.000000"] {
            assert_eq!(stamp_of(value, SeekKey::Other), None, "text key {value}");
        }
    }

    /// A catalog TIMESTAMP is finer than a microsecond from its seventh fractional digit.
    #[test]
    fn a_catalog_timestamp_is_finer_than_a_microsecond_from_its_seventh_digit() {
        assert!(oracle::is_sub_microsecond_type(
            "TIMESTAMP(9) WITH TIME ZONE",
            Some(9)
        ));
        assert!(oracle::is_sub_microsecond_type("TIMESTAMP(7)", Some(7)));
        assert!(!oracle::is_sub_microsecond_type("TIMESTAMP(6)", Some(6)));
        assert!(!oracle::is_sub_microsecond_type("DATE", None));
    }

    /// A catalog NUMBER with a scale and a FLOAT are inexact; an integer or bare NUMBER and every other type are not.
    #[test]
    fn a_catalog_number_with_a_scale_or_a_float_is_inexact_and_nothing_else() {
        use crate::source::oracle::is_inexact_number_type as w;
        for (t, p, s) in [
            ("NUMBER", Some(10), Some(0)),
            ("NUMBER", Some(38), Some(0)),
            ("NUMBER", None, None),
            ("NUMBER", None, Some(0)),
            ("VARCHAR2", None, None),
            ("DATE", None, None),
            ("BINARY_DOUBLE", None, None),
            ("TIMESTAMP(6)", None, Some(6)),
        ] {
            assert!(!w(t, p, s), "{t} {p:?} {s:?}");
        }
        for (t, p, s) in [
            ("NUMBER", Some(12), Some(2)),
            ("NUMBER", None, Some(2)),
            ("NUMBER", Some(5), Some(-2)),
            ("NUMBER", Some(38), Some(39)),
            ("FLOAT", Some(126), None),
        ] {
            assert!(w(t, p, s), "{t} {p:?} {s:?}");
        }
    }

    /// Only a cursor (primary or coalesce fallback) finer than the microsecond is refused.
    #[test]
    fn a_cursor_finer_than_a_microsecond_is_refused_and_nothing_else() {
        use crate::config::IncrementalCursorMode;
        let plan = |fallback: Option<&str>| crate::source::cursor_plan::IncrementalCursorPlan {
            primary_column: "upd".into(),
            fallback_column: fallback.map(str::to_string),
            mode: IncrementalCursorMode::Coalesce,
            settle: None,
        };
        let cols = [
            ("UPD", false, "timestamp(6)"),
            ("INS", true, "timestamp(9)"),
        ];
        assert_eq!(
            oracle::sub_micro_cursor_refusal(Some(&plan(None)), &cols),
            None
        );
        let why =
            oracle::sub_micro_cursor_refusal(Some(&plan(Some("ins"))), &cols).expect("refused");
        assert!(
            why.starts_with("oracle: incremental cursor column INS is TIMESTAMP(9)"),
            "{why}"
        );
        assert_eq!(
            oracle::sub_micro_cursor_refusal(None, &cols),
            None,
            "not incremental"
        );
    }

    /// The schema skips the LOB empty-value flags and keeps a wrapper's trailing cursor column.
    #[test]
    fn result_columns_keep_the_coalesce_cursor_and_skip_the_lob_flags() {
        let all = ["A", "B", "C", "FLAG_B", "_rivet_coalesced_cursor"];
        let (idx, metas) = oracle::result_columns(&all, 3, &[None, Some(3), None]).unwrap();
        assert_eq!(idx, vec![0, 1, 2, 4]);
        assert_eq!(metas, vec!["A", "B", "C", "_rivet_coalesced_cursor"]);
        let (idx, metas) = oracle::result_columns(&["A", "FLAG_A"], 1, &[Some(1)]).unwrap();
        assert_eq!((idx, metas), (vec![0], vec!["A"]));
        let (idx, _) = oracle::result_columns(&["A", "B"], 2, &[None, None]).unwrap();
        assert_eq!(idx, vec![0, 1]);
    }

    /// A result with fewer columns than the probe described is told apart, not indexed past its end.
    #[test]
    fn a_result_narrower_than_its_probe_has_no_column_layout() {
        assert_eq!(
            oracle::result_columns(&["A", "B"], 3, &[None, None, None]),
            None
        );
        assert_eq!(
            oracle::result_columns(&["A", "B"], 2, &[None, Some(2)]),
            None
        );
        assert_eq!(oracle::result_columns::<&str>(&[], 1, &[None]), None);
        assert!(oracle::result_columns(&["A", "B", "C"], 2, &[None, None]).is_some());
    }
    use crate::config::TlsConfig;
    use crate::error::ConnectCause;
    use crate::source::oracle::kind::OraKind;
    use crate::source::oracle::{
        MAX_SELECT_COLUMNS, OracleUrl, budget_spent, cause_by_number, coded_failure, connect,
        connect_string, declared_type, dial_cause, driver_failure, known_failure_hint,
        parse_oracle_url, privilege_denied, select_list, unique_alias, unreferenceable,
        with_causes,
    };

    /// One packet of the Oracle network protocol; after the accept its length takes four bytes.
    fn packet(kind: u8, accepted: bool, body: &[u8]) -> Vec<u8> {
        let len = u32::try_from(body.len() + 8).unwrap();
        let size = if accepted { len } else { len << 16 };
        [&size.to_be_bytes(), &[kind, 0, 0, 0], body].concat()
    }

    /// The error [`connect`] returns from a server that answers the client's messages with `replies`, one each.
    fn refused_by(replies: Vec<Vec<u8>>) -> anyhow::Error {
        let dial = |port| connect(&format!("oracle://u:p@127.0.0.1:{port}/svc"), None).map(drop);
        answered_by(replies, dial).expect_err("the server refused")
    }

    /// What `dial` of the port makes of a server that answers the client's messages with `replies`, one each.
    fn answered_by<T>(replies: Vec<Vec<u8>>, dial: impl FnOnce(u16) -> T) -> T {
        use std::io::{Read, Write};
        let listener = rivet_core::facade::test_stub::bind();
        let port = listener.local_addr().unwrap().port();
        let server = std::thread::spawn(move || {
            let (mut client, _) = listener.accept().unwrap();
            let mut asked = [0; 16384];
            for reply in replies {
                assert!(client.read(&mut asked).unwrap() > 0, "the client hung up");
                client.write_all(&reply).unwrap();
            }
        });
        let made = dial(port);
        server.join().unwrap();
        made
    }

    /// A listener's accept, then the server's answer to the login: the database error `number`.
    fn database_error(number: u16) -> Vec<Vec<u8>> {
        let mut accept = [0; 41];
        accept[..2].copy_from_slice(&318u16.to_be_bytes());
        accept[24..28].copy_from_slice(&8192u32.to_be_bytes());
        accept[33..37].copy_from_slice(&0x1000_0000u32.to_be_bytes());
        let text = format!("ORA-{number:05}: said by the server");
        let mut error = vec![0, 0, 4];
        error.extend([0; 28]);
        error.push(2);
        error.extend(number.to_be_bytes());
        error.extend([0; 3]);
        error.push(u8::try_from(text.len()).unwrap());
        error.extend(text.as_bytes());
        vec![packet(2, false, &accept), packet(6, true, &error)]
    }

    /// A listener that refuses the connect message with the error `number`.
    fn listener_refusal(number: usize) -> Vec<Vec<u8>> {
        let said = format!("(DESCRIPTION=(ERR={number}))");
        let len = u16::try_from(said.len()).unwrap().to_be_bytes();
        let body = [&[0, 0], &len[..], said.as_bytes()].concat();
        vec![packet(4, false, &body)]
    }

    /// The number of a refused connect fixes its cause; a number rivet does not know leaves the cause open.
    #[test]
    fn a_number_at_connect_names_its_cause() {
        use ConnectCause::*;
        for (cause, numbers) in [
            (LoginRefused, &[1005, 1017, 1045, 28000, 28001, 28040][..]),
            (DatabaseUnknown, &[12505, 12514]),
            (ServerBusy, &[18, 20, 2391, 12516, 12519, 12520]),
            (PortClosed, &[12541]),
            (
                NoAnswer,
                &[3113, 3135, 12170, 12535, 12537, 12606, 12608, 12609],
            ),
            (Other, &[942, 1013, 12528, 12154]),
        ] {
            for number in numbers {
                assert_eq!(cause_by_number(*number), cause, "ORA-{number:05}");
            }
        }
    }

    /// A dial the driver gave up waiting on or lost got no answer; a stream it cannot read leaves the cause open.
    #[test]
    fn a_dial_the_driver_cut_got_no_answer() {
        use std::io::ErrorKind::{InvalidData, TimedOut, UnexpectedEof};
        for (kind, cause) in [
            (TimedOut, ConnectCause::NoAnswer),
            (UnexpectedEof, ConnectCause::NoAnswer),
            (InvalidData, ConnectCause::Other),
        ] {
            let met = oracledb::Error::from(std::io::Error::from(kind));
            assert_eq!(
                dial_cause("oracle://u:p@127.0.0.1:1/X", &met),
                cause,
                "{kind:?}"
            );
        }
    }

    /// The number a listener refuses with reaches the stop, whichever error the driver makes of it.
    #[test]
    fn a_listener_refusal_of_the_driver_gives_the_stop_its_number() {
        for number in [12505, 12514, 12528] {
            let err = refused_by(listener_refusal(number));
            let failed = crate::error::connect_failure(&err).expect("a failed connect");
            assert_eq!(failed.cause(), cause_by_number(number), "{err:#}");
            assert!(err.to_string().contains(&number.to_string()), "{err:#}");
        }
    }

    /// The number a real driver error carries reaches the stop, so the missing table is told by it.
    #[test]
    fn a_database_error_of_the_driver_gives_the_stop_its_number() {
        let dial = |port| {
            let config = oracledb::Config::default()
                .set_credentials("u", "p")
                .set_connect_string(&format!("127.0.0.1:{port}/svc"))
                .unwrap();
            coded_failure(&oracledb::connect(config).map(drop).unwrap_err())
        };
        let absent =
            |number| crate::error::absent_object(&answered_by(database_error(number), dial));
        assert_eq!(absent(942), Some(crate::error::AbsentObject::Relation));
        assert_eq!(absent(1031), None);
    }

    #[test]
    fn a_protocol_desync_carries_the_driver_hint_and_nothing_else_does() {
        let hint = known_failure_hint("internal error: unknown TTC message type 1 at packet 1");
        assert!(hint.is_some_and(|h| h.contains("lost protocol sync")));
        assert_eq!(
            known_failure_hint("ORA-00942: table or view does not exist"),
            None
        );
    }

    #[test]
    fn only_a_missing_view_or_privilege_reads_as_denied() {
        let denied = |number, text: &str| privilege_denied(&driver_failure(text.into(), number));
        assert!(denied(Some(942), "ORA-00942: table or view does not exist"));
        assert!(denied(Some(1031), "ORA-01031: insufficient privileges"));
        assert!(!denied(Some(904), "ORA-00904: \"ORA-01031\": invalid"));
        assert!(!denied(None, "the server quoted ORA-01031"));
    }

    #[test]
    fn the_statement_budget_is_spent_at_its_end_not_before() {
        let s = std::time::Duration::from_secs;
        assert!(!budget_spent(s(1), s(2)));
        assert!(budget_spent(s(2), s(2)));
        assert!(budget_spent(s(3), s(2)));
    }

    #[test]
    fn an_alias_is_suffixed_past_every_taken_name() {
        assert_eq!(unique_alias("_f", &["A", "B"]), "_f");
        assert_eq!(unique_alias("_f", &["_f", "_f_", "X"]), "_f__");
    }

    #[test]
    fn the_declared_type_keeps_precision_scale_and_fraction_digits() {
        let d = |k, p, s| declared_type(k, "base".into(), p, s);
        assert_eq!(d(OraKind::Number, 10, 2), "number(10,2)");
        assert_eq!(d(OraKind::Number, 10, -2), "number(10,-2)");
        assert_eq!(d(OraKind::Number, 0, 0), "base", "bare NUMBER");
        assert_eq!(d(OraKind::Number, 126, -127), "base", "FLOAT");
        assert_eq!(d(OraKind::Number, 1, 0), "number(1,0)");
        assert_eq!(d(OraKind::Timestamp, 0, 9), "base(9)");
        assert_eq!(d(OraKind::TimestampTz, 0, 6), "base(6)");
        assert_eq!(d(OraKind::TimestampLtz, 0, 3), "base(3)");
        assert_eq!(d(OraKind::Text, 40, 0), "base");
    }

    #[test]
    fn each_lob_flag_index_points_past_every_column_and_the_flags_before_it() {
        let got = select_list(&[
            ("ID", OraKind::Number),
            ("C1", OraKind::Clob),
            ("B2", OraKind::Blob),
        ]);
        assert!(got.rewritten);
        assert_eq!(got.empty_flags, vec![None, Some(3), Some(4)]);
        assert_eq!(got.cols.len(), 5);
        assert!(got.cols[3].contains("\"C1\"") && got.cols[4].contains("\"B2\""));
        assert!(!select_list(&[("ID", OraKind::Number)]).rewritten);
    }

    #[test]
    fn lob_flags_are_dropped_only_past_the_select_column_limit() {
        let names: Vec<String> = (0..MAX_SELECT_COLUMNS).map(|i| format!("N{i}")).collect();
        let with_lob = |width: usize| {
            let mut cols: Vec<(&str, OraKind)> = names[..width - 1]
                .iter()
                .map(|n| (n.as_str(), OraKind::Number))
                .collect();
            cols.push(("C", OraKind::Clob));
            select_list(&cols)
        };
        let fits = with_lob(MAX_SELECT_COLUMNS - 1);
        assert_eq!(fits.cols.len(), MAX_SELECT_COLUMNS);
        assert_eq!(fits.empty_flags.last(), Some(&Some(MAX_SELECT_COLUMNS - 1)));
        let over = with_lob(MAX_SELECT_COLUMNS);
        assert_eq!(over.cols.len(), MAX_SELECT_COLUMNS);
        assert!(over.empty_flags.iter().all(Option::is_none));
    }

    #[test]
    fn names_an_outer_query_cannot_reference_are_detected() {
        assert!(unreferenceable("ROWID"));
        assert!(unreferenceable("FROM_TZ(CAST(\"DATE\"ASTIMESTAMP),'UTC')"));
        assert!(unreferenceable(&"A".repeat(129)));
        assert!(!unreferenceable("ROW_ID"));
        assert!(!unreferenceable("rowid"));
        assert!(!unreferenceable(&"A".repeat(128)));
    }

    #[test]
    fn a_full_oracle_url_parses_and_decodes_its_userinfo() {
        let u = parse_oracle_url("oracle://app%40x:p%3Aw@db.example:1522/ORCLPDB1").unwrap();
        assert_eq!(
            u,
            OracleUrl {
                user: "app@x".into(),
                password: "p:w".into(),
                host: "db.example".into(),
                port: 1522,
                service: "ORCLPDB1".into(),
            }
        );
        assert_eq!(parse_oracle_url("oracle://u:p@h/S").unwrap().port, 1521);
    }

    #[test]
    fn a_malformed_oracle_url_is_refused_with_the_expected_shape() {
        for bad in [
            "postgres://u:p@h/S",
            "oracle://h:1521/S",
            "oracle://u:p@h:1521",
            "oracle://u:p@h:1521/",
            "oracle://u:p@:1521/S",
            "oracle://u:p@h:x/S",
        ] {
            assert!(parse_oracle_url(bad).is_err(), "{bad} must be refused");
        }
    }

    #[test]
    fn a_raw_delimiter_in_the_password_is_refused_not_read_two_ways() {
        for bad in [
            "oracle://u:Qm4/Tz8@127.0.0.1:1521/FREEPDB1",
            "oracle://u:k@localhost/q@192.168.0.165:1521/FREEPDB1",
            "oracle://u:p?x@h/S",
            "oracle://u:p@h/S/extra",
        ] {
            assert!(parse_oracle_url(bad).is_err(), "{bad} must be refused");
        }
        let ok = parse_oracle_url("oracle://u:Qm4%2FTz8@127.0.0.1:1521/FREEPDB1").unwrap();
        assert_eq!(
            (ok.password.expose(), ok.host.as_str()),
            ("Qm4/Tz8", "127.0.0.1")
        );
    }

    /// The service name is percent-decoded like the userinfo; a `/` in it is refused whether raw or encoded.
    #[test]
    fn an_oracle_service_name_is_percent_decoded() {
        for (url, service) in [
            ("oracle://u:p@h/ORCL%2Edomain", "ORCL.domain"),
            ("oracle://u:p@h:1522/Sales%20PDB", "Sales PDB"),
            ("oracle://u:p@[::1]/caf%C3%A9", "caf\u{e9}"),
            ("oracle://u:p@h/ORCLPDB1", "ORCLPDB1"),
            ("oracle://u:p@h/ORCL?x=1%2F", "ORCL"),
        ] {
            let u = parse_oracle_url(url).unwrap_or_else(|e| panic!("{url}: {e}"));
            assert_eq!(u.service, service, "{url}");
        }
        for bad in [
            "oracle://u:p@h/a%2Fb",
            "oracle://u:p@h/a%2fb",
            "oracle://u:p@h/a/b",
        ] {
            let err = parse_oracle_url(bad).unwrap_err();
            assert!(err.to_string().contains("contains '/'"), "{bad}: {err}");
        }
    }

    #[test]
    fn ipv6_hosts_and_scheme_case_parse() {
        let u = parse_oracle_url("oracle://u:p@[::1]/S").unwrap();
        assert_eq!((u.host.as_str(), u.port), ("[::1]", 1521));
        let u = parse_oracle_url("oracle://u:p@[::1]:1522/S").unwrap();
        assert_eq!((u.host.as_str(), u.port), ("[::1]", 1522));
        assert!(parse_oracle_url(" ORACLE://u:p@h/S").is_ok());
    }

    #[test]
    fn the_url_form_in_errors_survives_the_credential_redactor() {
        let msg = parse_oracle_url("oracle://h:1521/S")
            .unwrap_err()
            .to_string();
        assert_eq!(crate::redact::redact_secrets(&msg), msg);
        assert!(msg.contains("oracle://USER@HOST:PORT/SERVICE"), "{msg}");
    }

    #[test]
    fn a_tls_setup_eof_names_the_plain_listener() {
        let hint = known_failure_hint("oracle: stream operation failed: unexpected end of file");
        assert!(hint.is_some_and(|h| h.contains("plain TCP listener rather than a TCPS one")));
    }

    #[test]
    fn tls_selects_tcps_and_refuses_a_ca_file_it_cannot_honour() {
        let parts = parse_oracle_url("oracle://u:p@h:1522/S").unwrap();
        assert_eq!(connect_string(&parts, None).unwrap(), "h:1522/S");
        let mut tls = TlsConfig {
            mode: crate::config::TlsMode::VerifyFull,
            ..Default::default()
        };
        assert_eq!(
            connect_string(&parts, Some(&tls)).unwrap(),
            "tcps://h:1522/S"
        );
        tls.ca_file = Some("/ca.pem".into());
        let err = connect_string(&parts, Some(&tls)).unwrap_err().to_string();
        assert!(
            err.contains(
                "only against the public CA bundle compiled into it (not the system trust store)"
            ),
            "{err}"
        );
        tls.mode = crate::config::TlsMode::Disable;
        assert_eq!(connect_string(&parts, Some(&tls)).unwrap(), "h:1522/S");
    }
}

#[cfg(test)]
mod error_code_tests {
    use crate::config::{TlsConfig, TlsMode};
    use crate::source::oracle::{
        Ora, OracleSource, OracleUrl, alias_required, connect_string, driver_failure,
        failure_of_class, harm_views_readable, is_finer_timestamp, object_columns_refused,
        parse_oracle_url,
    };

    /// A password holding every URL delimiter survives fields -> URL -> `parse_oracle_url`.
    #[test]
    fn oracle_url_from_fields_roundtrips_through_parse_oracle_url() {
        let src: crate::config::SourceConfig = serde_yaml_ng::from_str(
            "type: oracle\nhost: db.internal\nuser: 'app@x'\npassword: 'p:a/s@s?w#d!%x'\ndatabase: FREEPDB1\n",
        )
        .unwrap();
        let url = src
            .resolve_url()
            .expect("oracle url built from fields")
            .expose()
            .to_string();
        let parsed = parse_oracle_url(&url).expect("it parses back");
        assert_eq!(parsed.user, "app@x");
        assert_eq!(parsed.password.expose(), "p:a/s@s?w#d!%x");
        assert_eq!(parsed.service, "FREEPDB1");
    }

    /// Only a TIMESTAMP past six fractional digits counts: an interval or a coarser timestamp does not.
    #[test]
    fn only_a_timestamp_past_six_fraction_digits_is_finer_than_a_microsecond() {
        assert!(is_finer_timestamp("timestamp", 9));
        assert!(!is_finer_timestamp("timestamp", 6));
        assert!(!is_finer_timestamp("interval_ds", 9));
        assert!(!is_finer_timestamp("number", 9));
    }

    /// The object-column refusal names the column, the three `query:` forms that read it, and the documented SDO_UTIL functions.
    #[test]
    fn the_object_column_refusal_names_the_query_forms_that_read_it() {
        let err = object_columns_refused(&["O", "VA"]);
        crate::error::assert_coded(&err, "RIVET_TYPE_UNSAFE_MAPPING", 1);
        assert_eq!(
            format!("{err:#}"),
            "oracle: column(s) [\"O\", \"VA\"] are object or collection types rivet cannot export (only XMLTYPE is re-read, as text). In a `query:`, select an object type's scalar attributes (`t.col.attr`), select a collection's elements through `TABLE(t.col)`, or leave the column out. For an SDO_GEOMETRY column, Oracle documents SDO_UTIL.TO_WKBGEOMETRY(t.col), which returns a BLOB, and SDO_UTIL.TO_WKTGEOMETRY(t.col), which returns a CLOB."
        );
    }

    /// A statement failure whose server number is typed permanent exits 1 whatever transient word the identifier it quotes holds.
    #[test]
    fn a_typed_permanent_oracle_number_exits_1_whatever_the_name_it_quotes_holds() {
        for (number, message) in [
            (904, "ORA-00904: \"DEADLOCK_FLAG\": invalid identifier"),
            (904, "ORA-00904: \"login_timeout\": invalid identifier"),
            (
                942,
                "ORA-00942: table or view \"LOGIN_TIMEOUTS\" does not exist",
            ),
            (1031, "ORA-01031: insufficient privileges on dns_cache"),
            (933, "ORA-00933: SQL command not properly ended near dns"),
            (936, "ORA-00936: missing expression near timeout"),
            (900, "ORA-00900: invalid SQL statement dns"),
        ] {
            let err = driver_failure(message.into(), Some(number));
            crate::error::assert_coded(&err, "RIVET_SOURCE_QUERY_FAILED", 1);
        }
    }

    /// A failure is decided by its number, whatever its words say.
    #[test]
    fn an_oracle_failure_is_decided_by_its_number() {
        for (number, message, exit) in [
            (12541, "ORA-12541: TNS:no listener", 2),
            (3113, "ORA-03113: end-of-file on communication channel", 2),
            (18, "ORA-00018: maximum number of sessions exceeded", 2),
            (12170, "ORA-12170: TNS:Connect timeout occurred", 2),
            (1555, "ORA-01555: snapshot too old", 1),
            (1555, "ORA-01555: snapshot too old, login timeout", 1),
            (
                60,
                "ORA-00060: deadlock detected while waiting for resource",
                2,
            ),
        ] {
            let err = driver_failure(message.into(), Some(number));
            assert_eq!(crate::error::classify_exit(&err), exit, "{message}");
        }
    }

    /// The harm views read as readable, denied on either one, or not told by a failure that is no denial.
    #[test]
    fn harm_views_tell_a_denial_from_a_failure() {
        let answer = |view: &'static str, number| {
            harm_views_readable(move |sql| match sql.ends_with(view) {
                true => Err(driver_failure(format!("ORA-{number:05}: no"), Some(number))),
                false => Ok(()),
            })
        };
        assert!(harm_views_readable(|_| Ok(())).unwrap());
        assert!(!answer("v$sysstat", 942).unwrap());
        assert!(!answer("v$system_event", 1031).unwrap());
        assert!(answer("v$sysstat", 1013).is_err());
        assert!(OracleSource::sample_harm_views("oracle://u:p@127.0.0.1:1/X", None).is_err());
    }

    /// A socket read a signal broke off is retried; bytes of the stream the driver cannot read are not.
    #[test]
    fn a_read_broken_off_by_a_signal_is_retried_and_an_undecodable_stream_is_not() {
        use std::io::ErrorKind::{Interrupted, InvalidData};
        for (kind, retried) in [(Interrupted, true), (InvalidData, false)] {
            let failed: std::result::Result<(), _> =
                Err(oracledb::Error::from(std::io::Error::from(kind)));
            let err = failed.ora().unwrap_err();
            assert_eq!(
                crate::error::retry::classify_error(&err).is_transient(),
                retried,
                "{err:#}"
            );
        }
    }

    /// A malformed URL (usage), the driver's failures by phase (environment), an alias-less re-read column (usage) and an unsupported `tls.ca_file` (usage) carry their codes.
    #[test]
    fn oracle_url_driver_alias_and_tls_refusals_carry_their_codes() {
        let err = parse_oracle_url("oracle://h:1521/svc").unwrap_err();
        crate::error::assert_coded(&err, "RIVET_CONFIG_SOURCE_URL_INVALID", 1);
        let err = driver_failure("ORA-03113: end-of-file".into(), Some(3113));
        crate::error::assert_coded(&err, "RIVET_SOURCE_QUERY_FAILED", 2);
        let err = driver_failure("ORA-00942: table or view does not exist".into(), Some(942));
        crate::error::assert_coded(&err, "RIVET_SOURCE_QUERY_FAILED", 1);
        let closed = crate::error::retry::TRANSIENT_RECONNECT;
        let err = anyhow::Error::new(failure_of_class(
            "unexpected end of file".into(),
            None,
            closed,
        ));
        crate::error::assert_coded(&err, "RIVET_SOURCE_QUERY_FAILED", 2);
        assert!(err.to_string().contains("hint:"), "{err}");
        let err = alias_required("ROWID");
        crate::error::assert_coded(&err, "RIVET_SOURCE_QUERY_COLUMN_UNREFERENCEABLE", 1);
        let parts = OracleUrl {
            user: "u".into(),
            password: crate::secret::Secret::default(),
            host: "h".into(),
            port: 1521,
            service: "s".into(),
        };
        let tls = TlsConfig {
            mode: TlsMode::VerifyFull,
            ca_file: Some("ca.pem".into()),
            ..Default::default()
        };
        let err = connect_string(&parts, Some(&tls)).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_CONFIG_SOURCE_OPTION_UNSUPPORTED", 1);
    }
}
