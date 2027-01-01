//! The MySQL answers to what an operator asks a running server.

use crate::error::Result;
use crate::mysql::errors::My as _;
use crate::source::engine_interface::SourceLink;
use crate::source::server_stats::{AnswerLimit, ServerQuestion, ServerStats, StatAnswer, StatRows};
use crate::sql::dialect::SqlEngine;
use mysql::prelude::*;
use mysql::{Params, PooledConn};
use std::collections::HashMap;

/// What shows a login the sessions, transactions and locks of the others.
const PROCESS: &str = "the PROCESS privilege";

/// What shows a login who blocks whom and the statement statistics.
const PERFORMANCE_SCHEMA: &str = "SELECT on performance_schema.*";

/// Every session that runs a statement or holds a transaction open but this one; who reads the binary log or replicates is left out.
const ACTIVE_SQL: &str = "SELECT CAST(p.ID AS CHAR), p.USER, p.DB, p.HOST,
    CASE WHEN p.COMMAND = 'Sleep' THEN 'idle in transaction' ELSE 'active' END,
    CASE WHEN p.COMMAND <> 'Sleep' THEN CAST(p.TIME AS CHAR) END,
    CAST(TIMESTAMPDIFF(SECOND, t.trx_started, NOW()) AS CHAR),
    NULLIF(p.STATE, ''), NULL, LEFT(p.INFO, 4000)
 FROM information_schema.PROCESSLIST p
 LEFT JOIN information_schema.INNODB_TRX t ON t.trx_mysql_thread_id = p.ID
 WHERE p.ID <> CONNECTION_ID() AND p.COMMAND NOT IN ('Daemon', 'Connect') AND p.COMMAND NOT LIKE 'Binlog Dump%'
   AND (p.COMMAND <> 'Sleep' OR t.trx_id IS NOT NULL)
 ORDER BY t.trx_started IS NULL, t.trx_started, p.TIME DESC, p.ID
 LIMIT 200";

/// [`ACTIVE_SQL`] for a login that may not read the open transactions.
const ACTIVE_WITHOUT_TRX_SQL: &str = "SELECT CAST(p.ID AS CHAR), p.USER, p.DB, p.HOST, 'active',
    CAST(p.TIME AS CHAR), NULL, NULLIF(p.STATE, ''), NULL, LEFT(p.INFO, 4000)
 FROM information_schema.PROCESSLIST p
 WHERE p.ID <> CONNECTION_ID() AND p.COMMAND NOT IN ('Sleep', 'Daemon', 'Connect') AND p.COMMAND NOT LIKE 'Binlog Dump%'
 ORDER BY p.TIME DESC, p.ID
 LIMIT 200";

/// The waits for a row lock as (waiting transaction, blocking transaction, object, lock) where the server keeps them in `performance_schema`.
const ROW_WAITS: &str = "SELECT d.REQUESTING_ENGINE_TRANSACTION_ID AS waits, d.BLOCKING_ENGINE_TRANSACTION_ID AS holds,
        MIN(CONCAT(l.OBJECT_SCHEMA, '.', l.OBJECT_NAME)) AS object, MIN(CONCAT(l.LOCK_TYPE, ' ', l.LOCK_MODE)) AS lock_mode
    FROM performance_schema.data_lock_waits d
    JOIN performance_schema.data_locks l ON l.ENGINE_LOCK_ID = d.REQUESTING_ENGINE_LOCK_ID AND l.ENGINE = d.ENGINE
    GROUP BY 1, 2";

/// [`ROW_WAITS`] of a server before 8.0.
const ROW_WAITS_5: &str = "SELECT w.requesting_trx_id AS waits, w.blocking_trx_id AS holds,
        MIN(REPLACE(l.lock_table, '`', '')) AS object, MIN(CONCAT(l.lock_type, ' ', l.lock_mode)) AS lock_mode
    FROM information_schema.INNODB_LOCK_WAITS w
    JOIN information_schema.INNODB_LOCKS l ON l.lock_id = w.requested_lock_id
    GROUP BY 1, 2";

/// Each session that waits for a row lock with each session that holds it, the statement of an idle holder being its last one.
fn row_waits_sql(waits: &str) -> String {
    format!(
        "SELECT CAST(w.trx_mysql_thread_id AS CHAR), CAST(h.trx_mysql_thread_id AS CHAR),
            CAST(TIMESTAMPDIFF(SECOND, w.trx_wait_started, NOW()) AS CHAR), x.object, x.lock_mode, LEFT(w.trx_query, 4000),
            b.PROCESSLIST_USER, b.PROCESSLIST_HOST,
            CASE WHEN b.PROCESSLIST_COMMAND = 'Sleep' THEN 'idle in transaction' ELSE 'active' END,
            CAST(TIMESTAMPDIFF(SECOND, h.trx_started, NOW()) AS CHAR), LEFT(COALESCE(h.trx_query, s.SQL_TEXT), 4000)
         FROM ({waits}) x
         JOIN information_schema.INNODB_TRX w ON w.trx_id = x.waits
         JOIN information_schema.INNODB_TRX h ON h.trx_id = x.holds
         LEFT JOIN performance_schema.threads b ON b.PROCESSLIST_ID = h.trx_mysql_thread_id
         LEFT JOIN performance_schema.events_statements_current s ON s.THREAD_ID = b.THREAD_ID AND s.NESTING_EVENT_LEVEL = 0
         ORDER BY w.trx_wait_started, 1, 2
         LIMIT 200"
    )
}

/// Each session that waits for a metadata lock, as DDL and the reads behind it do, with each session that holds one on the same object.
const METADATA_WAITS_SQL: &str = "SELECT DISTINCT CAST(wt.PROCESSLIST_ID AS CHAR), CAST(ht.PROCESSLIST_ID AS CHAR),
    CAST(wt.PROCESSLIST_TIME AS CHAR), COALESCE(CONCAT(w.OBJECT_SCHEMA, '.', w.OBJECT_NAME), LOWER(w.OBJECT_TYPE)),
    CONCAT('METADATA ', w.LOCK_TYPE), LEFT(wt.PROCESSLIST_INFO, 4000), ht.PROCESSLIST_USER, ht.PROCESSLIST_HOST,
    CASE WHEN ht.PROCESSLIST_COMMAND = 'Sleep' THEN 'idle in transaction' ELSE 'active' END,
    CAST(TIMESTAMPDIFF(SECOND, x.trx_started, NOW()) AS CHAR), LEFT(COALESCE(ht.PROCESSLIST_INFO, s.SQL_TEXT), 4000)
 FROM performance_schema.metadata_locks w
 JOIN performance_schema.metadata_locks h ON h.OBJECT_TYPE = w.OBJECT_TYPE AND h.OBJECT_SCHEMA <=> w.OBJECT_SCHEMA
    AND h.OBJECT_NAME <=> w.OBJECT_NAME AND h.LOCK_STATUS = 'GRANTED' AND h.OWNER_THREAD_ID <> w.OWNER_THREAD_ID
    AND NOT (h.LOCK_TYPE = 'INTENTION_EXCLUSIVE' AND w.LOCK_TYPE = 'INTENTION_EXCLUSIVE')
 JOIN performance_schema.threads wt ON wt.THREAD_ID = w.OWNER_THREAD_ID
 JOIN performance_schema.threads ht ON ht.THREAD_ID = h.OWNER_THREAD_ID
 LEFT JOIN performance_schema.events_statements_current s ON s.THREAD_ID = ht.THREAD_ID AND s.NESTING_EVENT_LEVEL = 0
 LEFT JOIN information_schema.INNODB_TRX x ON x.trx_mysql_thread_id = ht.PROCESSLIST_ID
 WHERE w.LOCK_STATUS = 'PENDING'
 LIMIT 200";

/// The sessions that wait for a metadata lock as the process list tells it, where the server does not record who holds one.
const METADATA_WAITERS_SQL: &str =
    "SELECT CAST(p.ID AS CHAR), NULL, CAST(p.TIME AS CHAR), NULL, p.STATE, LEFT(p.INFO, 4000),
    NULL, NULL, NULL, NULL, NULL
 FROM information_schema.PROCESSLIST p
 WHERE p.STATE LIKE 'Waiting for%lock' OR p.STATE LIKE 'Waiting for%flush'
 LIMIT 200";

/// The last statement of every session that runs nothing now.
const LAST_STATEMENTS_SQL: &str = "SELECT CAST(t.PROCESSLIST_ID AS CHAR), LEFT(s.SQL_TEXT, 4000)
 FROM performance_schema.threads t
 JOIN performance_schema.events_statements_current s ON s.THREAD_ID = t.THREAD_ID AND s.NESTING_EVENT_LEVEL = 0
 WHERE t.PROCESSLIST_COMMAND = 'Sleep'";

/// Whether the server records metadata locks; MySQL 5.7 does not unless told to.
const RECORDS_METADATA_LOCKS_SQL: &str = "SELECT ENABLED FROM performance_schema.setup_instruments WHERE NAME = 'wait/lock/metadata/sql/mdl'";

/// The largest tables of schema `?`, or of every user schema.
const TABLES_SQL: &str = "SELECT CONCAT(t.TABLE_SCHEMA, '.', t.TABLE_NAME), CAST(t.TABLE_ROWS AS CHAR),
    CAST(t.DATA_LENGTH + t.INDEX_LENGTH AS CHAR), NULL,
    CONCAT(t.ENGINE, ', indexes ', t.INDEX_LENGTH, ' bytes, free inside ', t.DATA_FREE, ' bytes')
 FROM information_schema.TABLES t
 WHERE t.TABLE_TYPE = 'BASE TABLE' AND t.TABLE_SCHEMA NOT IN ('information_schema', 'performance_schema', 'mysql', 'sys')
   AND t.TABLE_SCHEMA = COALESCE(?, t.TABLE_SCHEMA)
 ORDER BY t.DATA_LENGTH + t.INDEX_LENGTH DESC, 1
 LIMIT 20";

/// The statements that took most time since the server started.
const TOP_SQL: &str = "SELECT LEFT(s.DIGEST_TEXT, 4000), CAST(s.COUNT_STAR AS CHAR), CAST(s.SUM_TIMER_WAIT DIV 1000000000 AS CHAR),
    CONCAT('database ', COALESCE(s.SCHEMA_NAME, '-'), ', rows sent ', s.SUM_ROWS_SENT, ', rows examined ', s.SUM_ROWS_EXAMINED,
        ', without an index ', s.SUM_NO_INDEX_USED, ' times')
 FROM performance_schema.events_statements_summary_by_digest s
 WHERE s.DIGEST_TEXT IS NOT NULL
 ORDER BY s.SUM_TIMER_WAIT DESC
 LIMIT 10";

/// The names and values of `SHOW GLOBAL STATUS` and `SHOW GLOBAL VARIABLES` that make up an answer, each with the measure it is and what it means.
type Measures = &'static [(&'static str, &'static str, &'static str)];

const HEALTH_VARIABLES: Measures = &[
    ("version", "version", ""),
    ("read_only", "read_only", "ON on a replica"),
    ("max_connections", "connection_limit", ""),
];

const HEALTH_STATUS: Measures = &[
    ("Uptime", "uptime_s", ""),
    (
        "Threads_connected",
        "connections",
        "sessions open now, this one included",
    ),
    (
        "Threads_running",
        "running_statements",
        "now, this one included",
    ),
    (
        "Innodb_row_lock_current_waits",
        "row_lock_waits",
        "waiting for a row lock now; metadata locks are not counted, blocked_sessions shows both",
    ),
    (
        "Innodb_log_waits",
        "log_buffer_waits",
        "since the start: writes that waited for the redo log buffer, so a growing count is write pressure",
    ),
    (
        "Innodb_buffer_pool_wait_free",
        "buffer_pool_waits",
        "since the start: reads and writes that waited for a clean page, so a growing count is write pressure",
    ),
    (
        "Innodb_row_lock_time_avg",
        "row_lock_wait_avg_ms",
        "since the start",
    ),
    ("Slow_queries", "slow_queries", "since the start"),
    ("Aborted_connects", "failed_logins", "since the start"),
];

const CHANGE_LOG_VARIABLES: Measures = &[
    ("log_bin", "log_bin", "change capture needs ON"),
    ("binlog_format", "binlog_format", "change capture needs ROW"),
    (
        "binlog_row_image",
        "binlog_row_image",
        "change capture needs FULL",
    ),
    (
        "binlog_row_metadata",
        "binlog_row_metadata",
        "FULL writes the column names into the log",
    ),
    ("gtid_mode", "gtid_mode", ""),
    ("server_id", "server_id", "a reader needs another one"),
    (
        "binlog_expire_logs_seconds",
        "kept_s",
        "the log is removed after this many seconds; 0 is never, or as kept_days says",
    ),
    (
        "expire_logs_days",
        "kept_days",
        "the log is removed after this many days; 0 is never, or as kept_s says",
    ),
];

/// Whether the server refused for want of a right: access to a schema (1044), a privilege (1227), a table (1142) or a column (1143).
fn refused(e: &anyhow::Error) -> bool {
    #[expect(clippy::wildcard_enum_match_arm)]
    e.chain()
        .filter_map(|link| link.downcast_ref::<mysql::Error>())
        .any(|e| match e {
            mysql::Error::MySqlError(e) => matches!(e.code, 1044 | 1142 | 1143 | 1227),
            _ => false,
        })
}

/// `cell` as text; none for NULL.
fn text(cell: &mysql::Value) -> Option<String> {
    match cell {
        mysql::Value::NULL => None,
        mysql::Value::Bytes(b) => Some(String::from_utf8_lossy(b).into_owned()),
        mysql::Value::Int(n) => Some(n.to_string()),
        mysql::Value::UInt(n) => Some(n.to_string()),
        mysql::Value::Float(n) => Some(n.to_string()),
        mysql::Value::Double(n) => Some(n.to_string()),
        mysql::Value::Date(..) | mysql::Value::Time(..) => Some(cell.as_sql(false)),
    }
}

/// The cells of `row` as text.
fn texts(row: &mysql::Row) -> Vec<Option<String>> {
    (0..row.len())
        .map(|i| row.as_ref(i).and_then(text))
        .collect()
}

/// A session with a MySQL server that answers what an operator asks.
pub(crate) struct MysqlStats(PooledConn);

impl MysqlStats {
    /// A read-only session with the server at `source`.
    pub(crate) fn open(source: SourceLink<'_>) -> Result<Self> {
        let mut conn = crate::mysql::connect_session(source.url, source.tls)?;
        conn.query_drop("SET SESSION TRANSACTION READ ONLY").my()?;
        Ok(Self(conn))
    }

    /// The cells `sql` answers as text, stopped by the server at `limit`.
    fn read(
        &mut self,
        limit: &AnswerLimit,
        sql: &str,
        params: impl Into<Params>,
    ) -> Result<StatRows> {
        let seconds = limit.seconds_left();
        self.0
            .query_drop(format!(
                "SET SESSION max_execution_time = {seconds}000, lock_wait_timeout = {seconds}"
            ))
            .my()?;
        let rows: Vec<mysql::Row> = self.0.exec(sql, params).my()?;
        Ok(rows.into_iter().map(|row| texts(&row)).collect())
    }

    /// The values of `SHOW GLOBAL <kind>` of the names in `measures`, as rows in their order; a name this version has not is left out.
    fn measures(&mut self, kind: &str, measures: Measures, answer: &mut StatAnswer) -> Result<()> {
        let names: Vec<String> = measures.iter().map(|(n, ..)| format!("'{n}'")).collect();
        let sql = format!(
            "SHOW GLOBAL {kind} WHERE Variable_name IN ({})",
            names.join(",")
        );
        let found: HashMap<String, String> = self.0.query(sql).my()?.into_iter().collect();
        for (name, measure, about) in measures {
            if let Some(value) = found.get(*name) {
                answer.measure(measure, Some(value.clone()), about);
            }
        }
        Ok(())
    }

    /// Say how many sessions this login cannot see.
    fn note_hidden(&mut self, limit: &AnswerLimit, answer: &mut StatAnswer) -> Result<()> {
        let shown = "SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE COMMAND <> 'Daemon'";
        let shown = self.read(limit, shown, ())?;
        let shown: Option<u64> = shown
            .into_iter()
            .flatten()
            .flatten()
            .next()
            .and_then(|n| n.parse().ok());
        let open: Option<(String, u64)> = self
            .0
            .query_first("SHOW GLOBAL STATUS LIKE 'Threads_connected'")
            .my()?;
        if let (Some(shown), Some((_, open))) = (shown, open)
            && shown < open
        {
            answer.notes.push(format!(
                "this login sees {shown} of {open} sessions; {PROCESS} shows the others"
            ));
        }
        Ok(())
    }

    /// Every session that waits for a lock with every session it waits for.
    fn blocked(&mut self, limit: &AnswerLimit, answer: &mut StatAnswer) -> Result<()> {
        let (major, ..) = self.0.server_version();
        let waits = if (8..10).contains(&major) {
            ROW_WAITS
        } else {
            ROW_WAITS_5
        };
        let grant = format!("{PROCESS} with {PERFORMANCE_SCHEMA}");
        let rows = self.read(limit, &row_waits_sql(waits), ());
        answer.add(rows, refused, "who waits for a row lock", &grant)?;
        let recorded = self.read(limit, RECORDS_METADATA_LOCKS_SQL, ());
        let recorded = match recorded {
            Ok(rows) => rows.into_iter().flatten().flatten().any(|v| v == "YES"),
            Err(e) if refused(&e) => true,
            Err(e) => return Err(e),
        };
        if recorded {
            let rows = self.read(limit, METADATA_WAITS_SQL, ());
            return answer.add(
                rows,
                refused,
                "who waits for a table another session uses",
                &grant,
            );
        }
        let rows = self.read(limit, METADATA_WAITERS_SQL, ())?;
        if !rows.is_empty() {
            answer.notes.push(
                "this server does not record who holds a metadata lock, so blocked_by is unknown for those waits: \
                 the instrument wait/lock/metadata/sql/mdl is off; a session that is idle in transaction is the usual holder"
                    .into(),
            );
        }
        answer.rows.extend(rows);
        Ok(())
    }

    /// The sessions that run or hold a transaction, each with who blocks it.
    fn active(&mut self, limit: &AnswerLimit, answer: &mut StatAnswer) -> Result<()> {
        answer.rows = match self.read(limit, ACTIVE_SQL, ()) {
            Ok(rows) => rows,
            Err(e) if refused(&e) => {
                answer.notes.push(format!(
                    "not shown: open transactions, idle ones among them; {PROCESS} shows them"
                ));
                self.read(limit, ACTIVE_WITHOUT_TRX_SQL, ())?
            }
            Err(e) => return Err(e),
        };
        let mut last = StatAnswer::default();
        let read = self.read(limit, LAST_STATEMENTS_SQL, ());
        let what = "the last statement of an idle session";
        last.add(read, refused, what, PERFORMANCE_SCHEMA)?;
        let mut waits = StatAnswer::default();
        self.blocked(limit, &mut waits)?;
        for row in &mut answer.rows {
            let ran = last.rows.iter().find(|ran| ran.first() == row.first());
            if let (Some(statement @ None), Some(ran)) = (row.last_mut(), ran) {
                *statement = ran.last().cloned().flatten();
            }
            let mut blockers: Vec<&str> = waits
                .rows
                .iter()
                .filter(|wait| wait.first() == row.first())
                .filter_map(|wait| wait.get(1)?.as_deref())
                .collect();
            blockers.dedup();
            if let Some(cell) = row.get_mut(8)
                && !blockers.is_empty()
            {
                *cell = Some(blockers.join(","));
            }
        }
        answer.notes.extend(last.unseen);
        answer.notes.extend(
            waits
                .unseen
                .into_iter()
                .map(|u| format!("blocked_by is not complete: {u}")),
        );
        Ok(())
    }

    /// The settings change capture needs, and the files of the binary log.
    fn change_log(&mut self, limit: &AnswerLimit, answer: &mut StatAnswer) -> Result<()> {
        self.measures("VARIABLES", CHANGE_LOG_VARIABLES, answer)?;
        let is_on = answer
            .rows
            .iter()
            .flatten()
            .flatten()
            .nth(1)
            .is_some_and(|v| v == "ON");
        if !is_on {
            return Ok(());
        }
        let files: Result<Vec<mysql::Row>> = self.0.query("SHOW BINARY LOGS").my();
        let files = match files {
            Ok(files) => files,
            Err(e) if refused(&e) => {
                answer.unseen.push(
                    "the files of the binary log: this login may not read them; the REPLICATION CLIENT privilege shows them".into(),
                );
                return Ok(());
            }
            Err(e) => return Err(e),
        };
        let files: StatRows = files.into_iter().map(|r| texts(&r)).collect();
        let name = |row: Option<&Vec<Option<String>>>| row?.first()?.clone();
        let bytes: u64 = files
            .iter()
            .filter_map(|f| f.get(1)?.as_deref()?.parse::<u64>().ok())
            .sum();
        answer.measure(
            "log_files",
            Some(files.len().to_string()),
            "binary log files kept now",
        );
        answer.measure("log_bytes", Some(bytes.to_string()), "their size together");
        answer.measure(
            "oldest_log",
            name(files.first()),
            "a reader that stopped before it has lost its place",
        );
        answer.measure("newest_log", name(files.last()), "being written");
        let readers = "SELECT 'log_readers', CAST(COUNT(*) AS CHAR), 'replicas and change capture connected now'
            FROM information_schema.PROCESSLIST WHERE COMMAND LIKE 'Binlog Dump%'";
        answer.rows.extend(self.read(limit, readers, ())?);
        self.note_hidden(limit, answer)
    }

    /// The largest tables, and how old their numbers may be.
    fn tables(
        &mut self,
        limit: &AnswerLimit,
        schema: Option<&str>,
        answer: &mut StatAnswer,
    ) -> Result<()> {
        answer.rows = self.read(limit, TABLES_SQL, (schema,))?;
        let kept: Option<(String, String)> = self
            .0
            .query_first("SHOW SESSION VARIABLES LIKE 'information_schema_stats_expiry'")
            .my()?;
        if let Some((_, seconds)) = kept {
            answer.notes.push(format!(
                "the server may show numbers up to {seconds} s old (information_schema_stats_expiry); ANALYZE TABLE renews them"
            ));
        }
        answer
            .notes
            .push("only tables this login may read are listed".into());
        Ok(())
    }
}

impl ServerStats for MysqlStats {
    fn answer(
        &mut self,
        question: ServerQuestion,
        schema: Option<&str>,
        limit: &AnswerLimit,
    ) -> Result<StatAnswer> {
        let mut answer = StatAnswer::default();
        match question {
            ServerQuestion::Health => {
                self.measures("VARIABLES", HEALTH_VARIABLES, &mut answer)?;
                self.measures("STATUS", HEALTH_STATUS, &mut answer)?;
                let transactions = "SELECT 'longest_transaction_s', CAST(TIMESTAMPDIFF(SECOND, MIN(trx_started), NOW()) AS CHAR),
                    'holds back the purge of old row versions while it is open' FROM information_schema.INNODB_TRX";
                let rows = self.read(limit, transactions, ());
                answer.add(rows, refused, "open transactions", PROCESS)?;
            }
            ServerQuestion::ActiveSessions => {
                self.active(limit, &mut answer)?;
                self.note_hidden(limit, &mut answer)?;
            }
            ServerQuestion::BlockedSessions => self.blocked(limit, &mut answer)?,
            ServerQuestion::TableSizes => self.tables(limit, schema, &mut answer)?,
            ServerQuestion::TopQueries => {
                let rows = self.read(limit, TOP_SQL, ());
                answer.add(rows, refused, "statement statistics", PERFORMANCE_SCHEMA)?;
            }
            ServerQuestion::ChangeLog => self.change_log(limit, &mut answer)?,
        }
        Ok(answer)
    }

    fn without_values(&self, statement: &str) -> String {
        crate::sql::without_values(SqlEngine::Mysql, statement)
    }
}
