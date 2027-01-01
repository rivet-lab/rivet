//! The Oracle answers to what an operator asks a running server.

use crate::error::Result;
use crate::source::engine_interface::SourceLink;
use crate::source::oracle::{Ora as _, connect, server_said, text_rows};
use crate::source::server_stats::{AnswerLimit, ServerQuestion, ServerStats, StatAnswer, StatRows};
use crate::sql::dialect::SqlEngine;
use oracledb::Connection;
use std::time::Duration;

/// What shows a login the views of the server.
const CATALOG_ROLE: &str = "the role SELECT_CATALOG_ROLE";

/// The state of the instance and of the database it has open.
const HEALTH_SQL: &str = "SELECT name, value, about FROM (
    SELECT 1 AS place, 'version' AS name, version_full AS value, NULL AS about FROM v_$instance
    UNION ALL SELECT 2, 'started_at', TO_CHAR(startup_time, 'YYYY-MM-DD HH24:MI:SS'), 'server time' FROM v_$instance
    UNION ALL SELECT 3, 'role', LOWER(database_role), LOWER(open_mode) FROM v_$database
    UNION ALL SELECT 4, 'connections', TO_CHAR(COUNT(*)), 'sessions open now, this one included' FROM v_$session WHERE type = 'USER'
    UNION ALL SELECT 5, 'connection_limit', value, 'the parameter sessions; the sessions of the server itself count too' FROM v_$parameter WHERE name = 'sessions'
    UNION ALL SELECT 6, 'running_statements', TO_CHAR(COUNT(*)), 'now, without this one' FROM v_$session
        WHERE type = 'USER' AND status = 'ACTIVE' AND sid <> SYS_CONTEXT('USERENV', 'SID')
    UNION ALL SELECT 7, 'blocked_sessions', TO_CHAR(COUNT(*)), 'waiting for another session now' FROM v_$session WHERE blocking_session IS NOT NULL
    UNION ALL SELECT 8, 'longest_transaction_s', TO_CHAR(ROUND((SYSDATE - MIN(start_date)) * 86400)), 'keeps its undo and redo while it is open' FROM v_$transaction
    UNION ALL SELECT 9, 'redo_log_space_requests', TO_CHAR(value), 'since the start: writes that waited for a log switch, so a growing count is write pressure'
        FROM v_$sysstat WHERE name = 'redo log space requests'
 ) ORDER BY place";

/// The fullest tablespace.
const SPACE_SQL: &str = "SELECT * FROM (SELECT 'fullest_tablespace', tablespace_name, TO_CHAR(ROUND(used_percent, 1), 'FM990.0') || ' percent of what it may grow to'
    FROM dba_tablespace_usage_metrics ORDER BY used_percent DESC) WHERE ROWNUM = 1";

/// Every user session that runs a statement or holds a transaction open but this one.
const ACTIVE_SQL: &str = "SELECT * FROM (
    SELECT TO_CHAR(s.sid), s.username, SYS_CONTEXT('USERENV', 'CON_NAME'), s.machine || NVL2(s.program, ' ' || s.program, NULL),
        CASE WHEN s.status = 'ACTIVE' THEN 'active' ELSE 'idle in transaction' END,
        CASE WHEN s.status = 'ACTIVE' THEN TO_CHAR(s.last_call_et) END,
        TO_CHAR(ROUND((SYSDATE - t.start_date) * 86400)),
        CASE WHEN s.status = 'ACTIVE' AND s.state = 'WAITING' THEN s.event END, TO_CHAR(s.blocking_session),
        (SELECT q.sql_text FROM v_$sql q WHERE q.sql_id = NVL(s.sql_id, s.prev_sql_id) AND ROWNUM = 1)
    FROM v_$session s LEFT JOIN v_$transaction t ON t.addr = s.taddr
    WHERE s.type = 'USER' AND s.sid <> SYS_CONTEXT('USERENV', 'SID') AND (s.status = 'ACTIVE' OR t.addr IS NOT NULL)
    ORDER BY t.start_date NULLS LAST, s.sid
 ) WHERE ROWNUM <= 200";

/// Each waiting session with the one it waits for; the object of a table lock is in the wait itself.
const BLOCKED_SQL: &str = "SELECT * FROM (
    SELECT TO_CHAR(s.sid), TO_CHAR(s.blocking_session), TO_CHAR(s.seconds_in_wait),
        (SELECT o.owner || '.' || o.object_name FROM dba_objects o
         WHERE o.object_id = CASE WHEN s.event LIKE 'enq: TM%' THEN s.p2 ELSE s.row_wait_obj# END), s.event,
        (SELECT q.sql_text FROM v_$sql q WHERE q.sql_id = s.sql_id AND ROWNUM = 1),
        b.username, b.machine || NVL2(b.program, ' ' || b.program, NULL),
        CASE WHEN b.status = 'ACTIVE' THEN 'active' WHEN b.sid IS NOT NULL THEN 'idle in transaction' END,
        TO_CHAR(ROUND((SYSDATE - t.start_date) * 86400)),
        (SELECT q.sql_text FROM v_$sql q WHERE q.sql_id = NVL(b.sql_id, b.prev_sql_id) AND ROWNUM = 1)
    FROM v_$session s
    LEFT JOIN v_$session b ON b.sid = s.blocking_session
    LEFT JOIN v_$transaction t ON t.addr = b.taddr
    WHERE s.blocking_session IS NOT NULL
    ORDER BY s.seconds_in_wait DESC, s.sid
 ) WHERE ROWNUM <= 200";

/// The largest tables with their indexes and LOBs, of schema `:own` or of every schema that is not Oracle's.
const TABLES_SQL: &str = "SELECT * FROM (
    SELECT g.owner || '.' || g.table_name, TO_CHAR(t.num_rows), TO_CHAR(g.bytes), TO_CHAR(t.last_analyzed, 'YYYY-MM-DD HH24:MI'),
        'table ' || g.own || ' bytes, the rest is indexes and LOBs'
    FROM (
        SELECT p.owner, p.table_name, SUM(p.bytes) AS bytes, SUM(p.own) AS own FROM (
            SELECT s.owner, s.segment_name AS table_name, s.bytes, s.bytes AS own FROM dba_segments s WHERE s.segment_type LIKE 'TABLE%'
            UNION ALL
            SELECT i.table_owner, i.table_name, s.bytes, 0 FROM dba_segments s JOIN dba_indexes i ON i.owner = s.owner AND i.index_name = s.segment_name
            WHERE s.segment_type LIKE 'INDEX%' OR s.segment_type = 'LOBINDEX'
            UNION ALL
            SELECT l.owner, l.table_name, s.bytes, 0 FROM dba_segments s JOIN dba_lobs l ON l.owner = s.owner AND l.segment_name = s.segment_name
            WHERE s.segment_type LIKE 'LOB%'
        ) p GROUP BY p.owner, p.table_name
    ) g
    JOIN dba_tables t ON t.owner = g.owner AND t.table_name = g.table_name
    JOIN dba_users u ON u.username = g.owner AND u.oracle_maintained = 'N'
    WHERE g.owner = NVL(:own, g.owner)
    ORDER BY g.bytes DESC, g.table_name
 ) WHERE ROWNUM <= 20";

/// The same of this login's own tables, which it may always read.
const OWN_TABLES_SQL: &str = "SELECT * FROM (
    SELECT USER || '.' || t.table_name, TO_CHAR(t.num_rows), TO_CHAR(SUM(s.bytes)), TO_CHAR(t.last_analyzed, 'YYYY-MM-DD HH24:MI'), 'without indexes and LOBs'
    FROM user_tables t LEFT JOIN user_segments s ON s.segment_name = t.table_name
    WHERE USER = NVL(:own, USER)
    GROUP BY t.table_name, t.num_rows, t.last_analyzed
    ORDER BY SUM(s.bytes) DESC NULLS LAST, t.table_name
 ) WHERE ROWNUM <= 20";

/// The statements that took most time, of those still in the shared pool.
const TOP_SQL: &str = "SELECT * FROM (
    SELECT sql_text, TO_CHAR(executions), TO_CHAR(ROUND(elapsed_time / 1000)),
        'CPU ms ' || ROUND(cpu_time / 1000) || ', rows ' || rows_processed || ', blocks read ' || buffer_gets || ', from disk ' || disk_reads
            || ', last run ' || TO_CHAR(last_active_time, 'YYYY-MM-DD HH24:MI:SS')
    FROM v_$sqlstats ORDER BY elapsed_time DESC
 ) WHERE ROWNUM <= 10";

/// What change capture needs of the redo log, and how much of it is kept.
const CHANGE_LOG_SQL: &str = "SELECT name, value, about FROM (
    SELECT 1 AS place, 'log_mode' AS name, log_mode AS value, 'change capture needs ARCHIVELOG' AS about FROM v_$database
    UNION ALL SELECT 2, 'supplemental_log_min', supplemental_log_data_min, 'change capture needs YES or IMPLICIT' FROM v_$database
    UNION ALL SELECT 3, 'supplemental_log_all', supplemental_log_data_all, 'YES logs every column of a changed row; NO is enough where the captured tables have it of their own' FROM v_$database
    UNION ALL SELECT 4, 'force_logging', force_logging, 'without it a direct-path load into a NOLOGGING table is not in the log' FROM v_$database
    UNION ALL SELECT 5, 'position', TO_CHAR(current_scn), 'the current SCN' FROM v_$database
    UNION ALL SELECT 6, 'archived_logs', TO_CHAR(COUNT(*)), TO_CHAR(NVL(SUM(blocks * block_size), 0)) || ' bytes of archived log kept now' FROM v_$archived_log WHERE deleted = 'NO' AND name IS NOT NULL
    UNION ALL SELECT 7, 'oldest_archived_log', TO_CHAR(MIN(first_time), 'YYYY-MM-DD HH24:MI:SS'), 'server time; a reader that stopped before it has lost its place' FROM v_$archived_log WHERE deleted = 'NO' AND name IS NOT NULL
    UNION ALL SELECT 8, 'redo_logs', TO_CHAR(COUNT(*)), 'groups, the smallest of ' || MIN(bytes) || ' bytes' FROM v_$log
    UNION ALL SELECT 9, 'recovery_area_used_percent', TO_CHAR(ROUND(100 * (space_used - space_reclaimable) / NULLIF(space_limit, 0))), 'of ' || space_limit || ' bytes: the database stops when it is full' FROM v_$recovery_file_dest
 ) ORDER BY place";

/// Whether the server refused for want of a right; a view the login may not read is one that does not exist to it.
fn refused(e: &anyhow::Error) -> bool {
    server_said(e, &[942, 1031])
}

/// An unqualified view name is the server's own (`v_$session` behind the public `v$session`), whatever another login made under it in the schema of this one.
const ONLY_THE_SERVERS_OWN: &str = "ALTER SESSION SET CURRENT_SCHEMA = SYS";

/// A session with an Oracle server that answers what an operator asks.
pub(crate) struct OracleStats(Connection);

impl OracleStats {
    /// A session with the server at `source`.
    pub(crate) fn open(source: SourceLink<'_>) -> Result<Self> {
        let session = connect(source.url, source.tls)?;
        session.execute(ONLY_THE_SERVERS_OWN, &[]).ora()?;
        Ok(Self(session))
    }

    /// The text cells `sql` answers, cancelled on the server at `limit`.
    fn read(&self, limit: &AnswerLimit, sql: &str) -> Result<StatRows> {
        self.0
            .set_call_timeout(Some(Duration::from_secs(limit.seconds_left())))
            .ora()?;
        text_rows(self.0.query(sql, &[]).ora()?)
    }

    /// The text cells `sql` answers about the tables of `:own`.
    fn read_of(&self, limit: &AnswerLimit, sql: &str, schema: Option<&str>) -> Result<StatRows> {
        self.0
            .set_call_timeout(Some(Duration::from_secs(limit.seconds_left())))
            .ora()?;
        let schema = schema.map(str::to_string);
        text_rows(self.0.query_named(sql, &[("own", &schema)]).ora()?)
    }
}

impl ServerStats for OracleStats {
    fn answer(
        &mut self,
        question: ServerQuestion,
        schema: Option<&str>,
        limit: &AnswerLimit,
    ) -> Result<StatAnswer> {
        let mut answer = StatAnswer::default();
        let mut add = |sql: &str, what: &str| {
            let rows = self.read(limit, sql);
            answer.add(rows, refused, what, CATALOG_ROLE)
        };
        match question {
            ServerQuestion::Health => {
                add(HEALTH_SQL, "the state of the instance and its sessions")?;
                add(SPACE_SQL, "the fill of the tablespaces")?;
            }
            ServerQuestion::ActiveSessions => add(ACTIVE_SQL, "sessions")?,
            ServerQuestion::BlockedSessions => add(BLOCKED_SQL, "who blocks whom")?,
            ServerQuestion::TopQueries => {
                add(TOP_SQL, "statement statistics")?;
                answer
                    .notes
                    .push("only statements still in the shared pool are counted".into());
            }
            ServerQuestion::ChangeLog => add(CHANGE_LOG_SQL, "the redo log and its archive")?,
            ServerQuestion::TableSizes => {
                answer.rows = match self.read_of(limit, TABLES_SQL, schema) {
                    Ok(rows) => rows,
                    Err(e) if refused(&e) => {
                        answer.notes.push(format!(
                            "only the tables of this login are listed; {CATALOG_ROLE} shows the others"
                        ));
                        self.read_of(limit, OWN_TABLES_SQL, schema)?
                    }
                    Err(e) => return Err(e),
                };
            }
        }
        Ok(answer)
    }

    fn without_values(&self, statement: &str) -> String {
        crate::sql::without_values(SqlEngine::Oracle, statement)
    }
}
