//! The sessions of a change stream on its server: how they open, what an answer means, and what a refused read says.

use crate::config::TlsConfig;
use crate::error::{Result, codes};
use crate::mysql::errors::MYSQL;
use crate::mysql::proxy;
use mysql::Conn;
use mysql::prelude::Queryable;

/// What a MySQL change stream asks of the server and the login, put before a start-up error rivet did not raise itself.
pub(crate) const MYSQL_CDC_HINT: &str = "if this is a permissions/setup error: MySQL CDC needs binlog_format=ROW plus a REPLICATION SLAVE + REPLICATION CLIENT grant (and SELECT on the table) — see the 'MySQL — the binlog grants' section of docs/reference/cdc.md";

/// The source a question past the open is asked on: a re-read of the readable columns, the characters of a column's character set.
pub(super) struct Dial(String, Option<TlsConfig>);

impl Dial {
    /// The source at `url`.
    pub(super) fn of(url: &str, tls: Option<&TlsConfig>) -> Self {
        Self(url.into(), tls.cloned())
    }

    /// A new connection to the source.
    pub(super) fn connect(&self) -> Result<Conn> {
        connect_conn(&self.0, self.1.as_ref())
    }

    /// The connection the questions about the table maps share, opened at the first and again once the server has closed it.
    pub(super) fn question<'c>(
        &self,
        conn: &'c mut Option<mysql::Conn>,
    ) -> Result<&'c mut mysql::Conn> {
        if conn.as_mut().is_some_and(|open| open.ping().is_err()) {
            *conn = None;
        }
        match conn {
            Some(open) => Ok(open),
            None => Ok(conn.insert(self.connect()?)),
        }
    }
}

/// Refuse to stream when the source packs transactions into `Transaction_payload_event` (MySQL 8.0.20+ `binlog_transaction_compression`).
pub(in crate::mysql) fn refuse_replica_without_relog(conn: &mut Conn) -> Result<()> {
    let status: Option<mysql::Row> =
        either_spelling(conn, "SHOW REPLICA STATUS", "SHOW SLAVE STATUS")?;
    let relog: Option<String> = either_spelling(
        conn,
        "SELECT @@global.log_replica_updates",
        "SELECT @@global.log_slave_updates",
    )?;
    replica_relog_refusal(status.is_some(), relog.as_deref())
}

/// Whether the server answered that it has no such name or statement (SQLSTATE 42xxx, 1193), or that this account may not ask.
fn server_cannot_say(e: &mysql::Error) -> bool {
    matches!(e, mysql::Error::MySqlError(e) if e.state.starts_with("42") || e.code == 1193)
}

/// The answer of an open check's read, `None` where [`server_cannot_say`]; a read that failed is an error.
pub(in crate::mysql) fn answer_or_unknown<T>(read: mysql::Result<Option<T>>) -> Result<Option<T>> {
    match read {
        Err(e)
            if server_cannot_say(&e) || seeded!("cdc-open-check-error-read-as-no", true, false) =>
        {
            Ok(None)
        }
        read => read.map_err(unanswered),
    }
}

/// A question of the open the server did not answer: the run stops, since going on would read it as a no.
pub(in crate::mysql) fn unanswered(e: mysql::Error) -> anyhow::Error {
    crate::error::coded_driver(
        crate::error::codes::SOURCE_QUERY_FAILED,
        &MYSQL,
        "mysql cdc: the server did not answer a question asked before the binlog is read",
        e,
    )
}

/// The first of two spellings of one question that this server knows; a read that failed is not asked again.
fn either_spelling<T: mysql::prelude::FromRow>(
    conn: &mut Conn,
    new: &str,
    old: &str,
) -> Result<Option<T>> {
    let read = match conn.query_first(new) {
        Err(e) if server_cannot_say(&e) => conn.query_first(old),
        read => read,
    };
    answer_or_unknown(read)
}

/// The server's error number of a driver error, when the server sent one.
pub(in crate::mysql) fn server_error_code(e: &mysql::Error) -> Option<u16> {
    if let mysql::Error::MySqlError(m) = e {
        Some(m.code)
    } else {
        None
    }
}

/// The server's error for a statement its version does not know.
pub(in crate::mysql) const UNKNOWN_STATEMENT: u16 = 1064;

/// The server's error for a login without the right a statement needs.
const PRIVILEGE_MISSING: u16 = 1227;

/// The refusal for a login without the right to read the binlog; any other failure as it is.
pub(in crate::mysql) fn log_refusal(e: mysql::Error) -> anyhow::Error {
    if server_error_code(&e) == Some(PRIVILEGE_MISSING) {
        crate::source::cdc::log_unreadable("mysql", &e.to_string(), MYSQL_CDC_HINT)
    } else {
        anyhow::Error::met(&codes::SOURCE_QUERY_FAILED, &MYSQL, e)
    }
}

/// Why a configured table the schema probe cannot prepare is refused.
pub(crate) fn table_probe_refusal(table: &str, code: Option<u16>, said: &str) -> anyhow::Error {
    if matches!(code, Some(1146 | 1049)) {
        return crate::source::cdc::table_absent(
            "mysql",
            table,
            "a bare name is read in the connection's database",
        );
    }
    crate::source::cdc::table_unreadable("mysql", table, said)
}

/// A replica whose binlog omits replicated changes would capture nothing and report success.
fn replica_relog_refusal(replicating: bool, relog: Option<&str>) -> Result<()> {
    let relogs = matches!(relog, Some("1" | "ON" | "on") | None);
    if !replicating || relogs {
        return Ok(());
    }
    crate::rivet_bail!(
        crate::error::codes::SOURCE_CDC_PREREQUISITE,
        "mysql cdc: this server is a replica with log_replica_updates = OFF, so the changes it \
         applies from its source never reach its own binlog — reading it would capture NOTHING of \
         them and report success. Set log_replica_updates = ON (log_slave_updates before 8.0.26; \
         it needs a restart), or read the source instead."
    )
}

pub(in crate::mysql) fn refuse_compressed_binlog(conn: &mut Conn) -> Result<()> {
    let raw: Option<String> =
        answer_or_unknown(conn.query_first("SELECT @@global.binlog_transaction_compression"))?;
    compression_refusal(raw.as_deref())
}

/// The verdict on the server's reply, split from the connection so both DIRECTIONS are testable offline.
fn compression_refusal(raw: Option<&str>) -> Result<()> {
    if !binlog_compression_is_on(raw) {
        return Ok(());
    }
    crate::rivet_bail!(
        crate::error::codes::SOURCE_CDC_PREREQUISITE,
        "mysql cdc: the source has binlog_transaction_compression = ON, and this reader cannot \
         expand a Transaction_payload_event — it would capture NOTHING and report success. \
         Turn it off for the replica rivet reads (SET GLOBAL binlog_transaction_compression = OFF; \
         and remove it from my.cnf), then re-run. To shrink the binlog instead, cut RETENTION \
         (binlog_expire_logs_seconds, or `CALL mysql.rds_set_configuration('binlog retention \
         hours', N)` on RDS) — rivet's bounded cycle keeps lag at minutes, so retention only has \
         to cover the longest outage you want to survive."
    )
}

/// Whether the server's reply to `@@global.binlog_transaction_compression` means ON.
fn binlog_compression_is_on(raw: Option<&str>) -> bool {
    matches!(
        raw.map(|v| v.trim().to_ascii_lowercase()).as_deref(),
        Some("1" | "on" | "true")
    )
}

/// The server keeps no binlog, so there is nothing to capture; `detail` is which status query said so.
pub(in crate::mysql) fn binlog_disabled(detail: &str) -> anyhow::Error {
    anyhow::Error::new(crate::error::CodedError::new(
        crate::error::codes::SOURCE_CDC_PREREQUISITE,
        format!("mysql: binlog disabled ({detail})"),
    ))
}

/// Dial through the batch path's [`super::dial_conn`], then refuse a proxy that cannot carry the binlog.
pub(in crate::mysql) fn connect_conn(url: &str, tls: Option<&TlsConfig>) -> Result<Conn> {
    let mut conn = crate::mysql::dial_conn(url, tls)?;
    let kind = proxy::detect_proxy_on_conn(&mut conn);
    if kind.is_proxy() {
        crate::rivet_bail!(
            crate::error::codes::SOURCE_CDC_PREREQUISITE,
            "CDC cannot stream the binlog through {} — it does not proxy the MySQL \
             replication protocol (COM_BINLOG_DUMP). Point the source at the MySQL host \
             directly (the replication endpoint), not the proxy.",
            kind.log_label()
        );
    }
    Ok(conn)
}

/// What a configured MySQL `table:` actually IS, and whether the binlog can ever name it.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum MysqlRoutingVerdict {
    Routable,
    Never(String),
}

/// Pure half of the guard.
pub(crate) fn classify_mysql_routing(
    configured: &str,
    table_type: Option<&str>,
) -> MysqlRoutingVerdict {
    match table_type {
        None => MysqlRoutingVerdict::Routable,
        Some(t) if t.eq_ignore_ascii_case("BASE TABLE") => MysqlRoutingVerdict::Routable,
        Some(t) => MysqlRoutingVerdict::Never(format!(
            "mysql cdc: `{configured}` is a {t}, not a base table. The binlog names the relation \
             rows physically landed in — for a view that is the BASE table — and routing is \
             byte-exact, so every change would be dropped while the checkpoint advanced past it: \
             a run reporting success with 0 rows. Capture the base table(s) the view reads \
             instead. If a run already did this, the changes are NOT lost — MySQL binlog \
             retention does not depend on the reader, so deleting the checkpoint re-reads them."
        )),
    }
}

/// Whether a binlog dump error says the server purged the log the resume position needs (ER_MASTER_FATAL_ERROR_READING_BINLOG with either wording.
pub(crate) fn names_purged_binlog(code: u16, message: &str) -> bool {
    code == 1236
        && (message.contains("Could not find first log file name")
            || message.contains("purged required binary logs"))
}

/// Whether a binlog dump error says the resume position lies past the end of the log the server has, as after a crash that lost its tail.
fn names_position_past_the_log(code: u16, message: &str) -> bool {
    code == 1236
        && message.contains("to start replication from")
        && (message.contains("position > file size") || message.contains("impossible position"))
}

/// Whether a binlog dump error says another replica registered with this reader's `server_id`, in the wording MySQL and MariaDB share.
fn names_a_taken_server_id(code: u16, message: &str) -> bool {
    code == 1236 && message.contains("with the same server_uuid/server_id")
}

/// A binlog dump error as it is shown: the server gives one number, ERROR 1236, to a purged log, a log cut short and a `server_id` in use, so its words tell them apart; anything else is the driver's own error.
pub(in crate::mysql) fn binlog_read_error(e: mysql::Error, file: &str) -> anyhow::Error {
    use crate::source::cdc::checkpoint_identity::{RECOVER, log_gap};
    if let mysql::Error::MySqlError(m) = &e {
        if names_purged_binlog(m.code, &m.message) {
            return log_gap(purged_binlog_message(file, &m.message));
        }
        if names_position_past_the_log(m.code, &m.message) {
            return log_gap(format!(
                "mysql cdc: binlog `{file}` on the server ends before the position the checkpoint \
                 resumes from (ERROR 1236: {}) — the server lost the end of its log, or was \
                 restored or reset, so the changes around the checkpoint cannot be told. {RECOVER}",
                m.message
            ));
        }
        if names_a_taken_server_id(m.code, &m.message) {
            return crate::error::coded(
                codes::SOURCE_CDC_PREREQUISITE,
                format!(
                    "mysql cdc: the server ended this stream because another reader connected with \
                     the same `server_id` (ERROR 1236: {}). Stop that reader, or give this one a \
                     number no other replica or stream of the server uses: `cdc.server_id:` of the \
                     export, `--server-id` of `rivet cdc`. Nothing is lost: the next run resumes \
                     from the checkpoint",
                    m.message
                ),
            );
        }
    }
    anyhow::Error::met(&codes::SOURCE_QUERY_FAILED, &MYSQL, e)
}

/// Refuse a resume position whose binlog the server purged.
pub(crate) fn purged_binlog_message(file: &str, server_said: &str) -> String {
    format!(
        "mysql cdc: the server no longer holds binlog `{file}`, where the checkpoint resumes \
         (ERROR 1236: {server_said}) — it was purged past the checkpoint, and the changes \
         between the checkpoint and the oldest binlog the server still has are no longer in \
         the log. {}",
        crate::source::cdc::checkpoint_identity::RECOVER
    )
}

#[cfg(test)]
mod tests {
    use crate::error::Result;
    use crate::mysql::cdc::session::{
        MYSQL_CDC_HINT, MysqlRoutingVerdict, PRIVILEGE_MISSING, UNKNOWN_STATEMENT,
        answer_or_unknown, binlog_compression_is_on, binlog_read_error, classify_mysql_routing,
        compression_refusal, connect_conn, log_refusal, names_purged_binlog,
        refuse_compressed_binlog, replica_relog_refusal, server_error_code, table_probe_refusal,
    };
    use crate::source::cdc::checkpoint_identity::RECOVER;
    use crate::source::cdc::{DrainMode, assert_setup_hint};

    #[test]
    fn only_a_replica_that_does_not_relog_is_refused() {
        assert!(replica_relog_refusal(true, Some("0")).is_err());
        assert!(replica_relog_refusal(true, Some("OFF")).is_err());
        assert!(replica_relog_refusal(true, Some("1")).is_ok());
        assert!(
            replica_relog_refusal(false, Some("0")).is_ok(),
            "a primary needs no re-logging"
        );
        assert!(
            replica_relog_refusal(true, None).is_ok(),
            "an unreadable setting must not block a source that may be fine"
        );
    }

    /// The MySQL routing guard's decision surface.
    #[test]
    fn a_non_base_relation_is_refused_and_a_base_table_is_not() {
        assert_eq!(
            classify_mysql_routing("rivet.orders", Some("BASE TABLE")),
            MysqlRoutingVerdict::Routable,
            "an ordinary table must stay routable — refusing it would break every config"
        );
        assert_eq!(
            classify_mysql_routing("rivet.orders", Some("base table")),
            MysqlRoutingVerdict::Routable,
            "TABLE_TYPE casing is not something to depend on"
        );
        assert_eq!(
            classify_mysql_routing("rivet.orders", None),
            MysqlRoutingVerdict::Routable,
            "an absent catalog row is the schema probe's error to report, not this \
             guard's — two errors for one cause is worse than one"
        );

        let MysqlRoutingVerdict::Never(why) =
            classify_mysql_routing("rivet.orders_v", Some("VIEW"))
        else {
            panic!("a VIEW can never be routed — the binlog names its BASE table");
        };
        assert!(
            why.contains("rivet.orders_v") && why.contains("VIEW"),
            "the refusal must name the relation and what it is: {why}"
        );
        assert!(
            why.contains("base table(s)"),
            "it must say what to capture instead: {why}"
        );
        assert!(
            why.contains("NOT lost"),
            "MySQL binlog retention is reader-independent, so this IS recoverable by \
             deleting the checkpoint — saying so is the difference between a config \
             fix and a re-snapshot the operator does not need: {why}"
        );
        assert!(matches!(
            classify_mysql_routing("x", Some("SYSTEM VIEW")),
            MysqlRoutingVerdict::Never(_)
        ));
    }

    /// The compression guard's decision, offline.
    #[test]
    fn binlog_compression_is_recognized_in_both_renderings_and_fails_open() {
        for on in ["1", "ON", "on", " on ", "TRUE"] {
            assert!(binlog_compression_is_on(Some(on)), "{on:?} means ON");
        }
        for off in ["0", "OFF", "off", "", "NONE", "ZSTD_unexpected"] {
            assert!(
                !binlog_compression_is_on(Some(off)),
                "{off:?} must not block"
            );
        }
        assert!(
            !binlog_compression_is_on(None),
            "no such variable (pre-8.0.20 / MariaDB) is not a compressed source"
        );
    }

    /// The predicate above says what the reply MEANS.
    #[test]
    fn compression_refusal_blocks_a_compressed_binlog_and_only_that() {
        let err = compression_refusal(Some("ON")).expect_err("ON must refuse");
        let msg = err.to_string();
        assert!(
            msg.contains("binlog_transaction_compression") && msg.contains("capture NOTHING"),
            "the refusal must name the setting and the harm: {msg}"
        );
        for ok in [Some("OFF"), Some("0"), Some(""), None] {
            assert!(
                compression_refusal(ok).is_ok(),
                "{ok:?} is not a compressed binlog — the run must proceed"
            );
        }
    }

    /// A server or account that cannot say is an unknown; a read that was cut off is an error, never a no.
    #[test]
    fn an_open_check_the_server_cut_off_is_an_error_and_one_it_cannot_answer_is_unknown() {
        let said = |code: u16, state: &str| {
            answer_or_unknown::<String>(Err(mysql::Error::MySqlError(mysql::error::MySqlError {
                state: state.into(),
                message: "said".into(),
                code,
            })))
        };
        for (code, state) in [
            (1064, "42000"),
            (1227, "42000"),
            (1142, "42000"),
            (1193, "HY000"),
        ] {
            assert!(said(code, state).unwrap().is_none(), "{code}");
        }
        for (code, state) in [(3024, "HY000"), (1317, "70100"), (1205, "HY000")] {
            let err = said(code, state).unwrap_err();
            assert_eq!(
                crate::error::error_code(&err),
                Some(crate::error::codes::SOURCE_QUERY_FAILED.id),
                "{code}"
            );
        }
    }

    /// The clock and the case rule are the server's own words, and a refused question is an error under a code.
    #[test]
    fn the_clock_and_the_case_rule_are_what_the_server_says() {
        use crate::mysql::fake_server::scripted;
        let conn = |url: String| crate::mysql::dial_conn(&url, None).unwrap();
        let both = |url| crate::mysql::cdc_server::case_and_clock_on(&mut conn(url));
        let folds = |url| crate::mysql::cdc_server::folds_names_on(&mut conn(url));
        let here = both(scripted(&[(
            "system_time_zone",
            Ok(&["0", "SYSTEM", "UTC"]),
        )]));
        let there = both(scripted(&[("system_time_zone", Ok(&["1", "CET", "UTC"]))]));
        assert_eq!(
            (here.unwrap(), there.unwrap()),
            ((false, true), (true, false))
        );
        assert!(folds(scripted(&[("lower_case_table_names", Ok(&["1"]))])).unwrap());
        assert!(!folds(scripted(&[("lower_case_table_names", Ok(&["0"]))])).unwrap());
        let clock = both(scripted(&[("system_time_zone", Err(PRIVILEGE_MISSING))]));
        let case = folds(scripted(&[(
            "lower_case_table_names",
            Err(PRIVILEGE_MISSING),
        )]));
        for refused in [clock.map(drop), case.map(drop)] {
            crate::error::assert_coded(&refused.unwrap_err(), "RIVET_SOURCE_QUERY_FAILED", 1);
        }
    }

    /// An unknown table or database is the coded absent-table refusal.
    #[test]
    fn a_table_the_probe_cannot_prepare_is_absent_only_by_its_error_number() {
        for code in [1146, 1049] {
            let absent = table_probe_refusal("shop.orders", Some(code), "Table doesn't exist");
            assert_eq!(
                crate::error::error_code(&absent),
                Some("RIVET_SOURCE_TABLE_NOT_FOUND"),
                "{code}"
            );
            assert_eq!(
                absent.to_string(),
                "mysql cdc: table `shop.orders` does not exist on this server (a bare name is read \
                 in the connection's database), so no change to it can be captured. Create the \
                 table, or fix `table:` in the export, then re-run. If the table was captured \
                 before and has been dropped, take it out of the config: the rows it had stay \
                 in the destination until you delete them there."
            );
        }
        for other in [Some(1142), None] {
            let denied = table_probe_refusal("orders", other, "SELECT command denied");
            assert_eq!(
                crate::error::error_code(&denied),
                Some("RIVET_SOURCE_QUERY_FAILED")
            );
            assert_eq!(
                denied.to_string(),
                "mysql cdc: cannot read `orders` (SELECT command denied); nothing was read or written."
            );
        }
        let server = mysql::Error::MySqlError(mysql::error::MySqlError {
            state: "42S02".into(),
            message: "Table 'rivet.t' doesn't exist".into(),
            code: 1146,
        });
        assert_eq!(server_error_code(&server), Some(1146));
        let io = mysql::Error::IoError(std::io::Error::other("gone"));
        assert_eq!(server_error_code(&io), None);
    }

    /// A server that writes a compressed binlog, or one without column names, is refused at the open; the same server without them is not.
    #[test]
    fn a_compressed_or_nameless_binlog_is_refused_at_the_open() {
        use crate::mysql::fake_server::{Reply, scripted};
        const NO_PROXY: (&str, Reply) = ("PROXYSQL", Err(UNKNOWN_STATEMENT));
        let dial = |url: &str| connect_conn(url, None).unwrap();
        let code = |r: Result<()>| {
            let e = r.unwrap_err();
            crate::error::error_code(&e).map(str::to_string)
        };
        let bad = scripted(&[
            NO_PROXY,
            ("binlog_transaction_compression", Ok(&["1"])),
            ("binlog_row_metadata", Ok(&["MINIMAL"])),
        ]);
        let good = scripted(&[
            NO_PROXY,
            ("binlog_transaction_compression", Ok(&["0"])),
            ("binlog_row_metadata", Ok(&["FULL"])),
        ]);
        let want = Some("RIVET_SOURCE_CDC_PREREQUISITE".to_string());
        for ask in [
            refuse_compressed_binlog,
            crate::mysql::cdc_server::refuse_nameless_binlog,
        ] {
            assert_eq!(code(ask(&mut dial(&bad))), want);
            ask(&mut dial(&good)).unwrap();
        }
    }

    /// The older statement is asked only of a server that does not know the newer one; a login without the right is refused, by the engine's question too.
    #[test]
    fn only_an_unknown_statement_falls_back_to_the_older_one() {
        use crate::mysql::fake_server::{Reply, scripted};
        use crate::source::engine_interface::EngineInterface as _;
        const OLDER: (&str, Reply) = ("SHOW MASTER STATUS", Ok(&["binlog.000007", "157"]));
        const NO_PROXY: (&str, Reply) = ("PROXYSQL", Err(UNKNOWN_STATEMENT));
        let old = scripted(&[
            NO_PROXY,
            ("SHOW BINARY LOG STATUS", Err(UNKNOWN_STATEMENT)),
            OLDER,
        ]);
        let mut conn = connect_conn(&old, None).unwrap();
        let at = crate::mysql::cdc_server::current_coordinates(&mut conn).unwrap();
        assert_eq!(at, ("binlog.000007".to_string(), 157));

        const OLDER_LIST: (&str, Reply) = ("SHOW SLAVE HOSTS", Ok(&["1"]));
        let asked = |url: &str| {
            let mut conn = connect_conn(url, None).unwrap();
            crate::mysql::cdc_server::refuse_an_unreadable_log(&mut conn, DrainMode::Continuous)
        };
        asked(&scripted(&[
            NO_PROXY,
            ("SHOW REPLICAS", Err(UNKNOWN_STATEMENT)),
            OLDER_LIST,
        ]))
        .unwrap();
        asked(&scripted(&[
            NO_PROXY,
            ("SHOW REPLICAS", Err(PRIVILEGE_MISSING)),
            OLDER_LIST,
        ]))
        .unwrap_err();

        let denied = scripted(&[
            NO_PROXY,
            ("SHOW BINARY LOG STATUS", Err(PRIVILEGE_MISSING)),
            OLDER,
            ("binlog_row_metadata", Ok(&["FULL"])),
        ]);
        let refused = crate::mysql::MysqlEngine
            .refuse_unmet_cdc_prerequisites(
                crate::source::engine_interface::SourceLink::alone(&denied, None),
                &[],
                DrainMode::BoundedAtOpen,
                None,
                true,
            )
            .unwrap_err();
        assert_eq!(
            crate::error::error_code(&refused),
            Some("RIVET_SOURCE_CDC_PREREQUISITE")
        );
        assert!(
            format!("{refused:#}").contains("REPLICATION CLIENT"),
            "{refused:#}"
        );
    }

    /// A login without a right gets the coded refusal in the server's words; any other failure stays the server's own.
    #[test]
    fn only_a_missing_privilege_is_an_unreadable_log() {
        let said = |code| {
            log_refusal(mysql::Error::MySqlError(mysql::error::MySqlError {
                state: "42000".into(),
                message: "you need the REPLICATION SLAVE privilege".into(),
                code,
            }))
        };
        let refused = said(PRIVILEGE_MISSING);
        assert_eq!(
            crate::error::error_code(&refused),
            Some("RIVET_SOURCE_CDC_PREREQUISITE")
        );
        assert!(refused.to_string().contains("REPLICATION SLAVE"));
        assert_eq!(
            crate::error::error_code(&said(1205)),
            Some("RIVET_SOURCE_QUERY_FAILED")
        );
    }

    /// ERROR 1236 is a log gap, a taken `server_id` or the driver's own error by what the server says with it.
    #[test]
    fn each_meaning_of_error_1236_has_its_own_code() {
        const BY_FILE: &str = "Could not find first log file name in binary log index file";
        const BY_GTID: &str = "Cannot replicate because the source purged required binary logs.";
        const SAME_ID: &str = "A replica with the same server_uuid/server_id as this replica \
                               has connected to the source";
        assert!(names_purged_binlog(1236, BY_FILE));
        assert!(names_purged_binlog(1236, BY_GTID));
        assert!(!names_purged_binlog(1236, SAME_ID));
        assert!(!names_purged_binlog(1045, BY_FILE));
        let server = |code, message: &str| {
            mysql::Error::MySqlError(mysql::error::MySqlError {
                state: "HY000".into(),
                message: message.into(),
                code,
            })
        };
        let gap = binlog_read_error(server(1236, BY_FILE), "binlog.000007");
        assert_eq!(crate::error::classify_exit(&gap), 5);
        assert_eq!(
            crate::error::error_code(&gap),
            Some("RIVET_SOURCE_CDC_LOG_GAP")
        );
        assert_eq!(
            gap.to_string(),
            format!(
                "mysql cdc: the server no longer holds binlog `binlog.000007`, where the \
                 checkpoint resumes (ERROR 1236: {BY_FILE}) — it was purged past the checkpoint, \
                 and the changes between the checkpoint and the oldest binlog the server still \
                 has are no longer in the log. {RECOVER}"
            )
        );
        let taken = binlog_read_error(server(1236, SAME_ID), "binlog.000007");
        crate::error::assert_coded(&taken, "RIVET_SOURCE_CDC_PREREQUISITE", 1);
        assert!(taken.to_string().contains("`cdc.server_id:`"), "{taken}");
        for past in [
            "Client requested source to start replication from position > file size",
            "Client requested master to start replication from impossible position",
        ] {
            let cut = binlog_read_error(server(1236, past), "binlog.000007");
            crate::error::assert_coded(&cut, "RIVET_SOURCE_CDC_LOG_GAP", 5);
            assert!(cut.to_string().contains("ends before"), "{cut}");
        }
        for (code, message) in [
            (1236, "log event entry exceeded max_allowed_packet"),
            (
                1236,
                "Client requested source to start replication from a file",
            ),
            (1236, "position > file size"),
            (1045, SAME_ID),
            (1045, "to start replication from position > file size"),
        ] {
            let other = binlog_read_error(server(code, message), "binlog.000007");
            crate::error::assert_coded(&other, "RIVET_SOURCE_QUERY_FAILED", 1);
            assert!(other.to_string().contains(message), "{other}");
        }
    }

    /// The setup hint names its docs section and serves the refusal of an unreadable log.
    #[test]
    fn the_setup_hint_names_a_docs_section_that_exists() {
        assert_setup_hint(MYSQL_CDC_HINT);
    }
}
