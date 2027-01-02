//! The SQL Server answers to what an operator asks a running server.

use crate::error::Result;
use crate::mssql::errors::Ms as _;
use crate::mssql::{MssqlSource, scalar_text};
use crate::source::engine_interface::SourceLink;
use crate::source::server_stats::{AnswerLimit, ServerQuestion, ServerStats, StatAnswer, StatRows};
use crate::sql::dialect::SqlEngine;

/// What shows a login the sessions, locks and statements of the server.
const SERVER_STATE: &str = "VIEW SERVER STATE";

/// What shows a login the state of this database.
const DATABASE_STATE: &str = "VIEW DATABASE STATE";

/// The settings of the session that asks: it waits for no lock of others, and not long for one of the catalog.
const SESSION_SQL: &str = "SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED; SET LOCK_TIMEOUT 1000; SET DEADLOCK_PRIORITY LOW;";

/// What the login may be told without any right.
const SERVER_SQL: &str = "SELECT m.name, m.value, m.about FROM (VALUES
    (1, 'version', CAST(SERVERPROPERTY('ProductVersion') AS nvarchar(100)) + ' ' + CAST(SERVERPROPERTY('Edition') AS nvarchar(100)), ''),
    (2, 'database', DB_NAME(), 'its updateability is ' + CAST(DATABASEPROPERTYEX(DB_NAME(), 'Updateability') AS nvarchar(100))),
    (3, 'connection_limit', CAST(@@MAX_CONNECTIONS AS nvarchar(20)), '')
 ) m(place, name, value, about) ORDER BY m.place";

/// What needs [`SERVER_STATE`].
const LOAD_SQL: &str = "SELECT m.name, m.value, m.about FROM (VALUES
    (1, 'started_at', (SELECT CONVERT(nvarchar(19), DATEADD(second, DATEDIFF(second, SYSDATETIME(), SYSUTCDATETIME()), sqlserver_start_time), 120) FROM sys.dm_os_sys_info), 'UTC'),
    (2, 'connections', (SELECT CAST(COUNT(*) AS nvarchar(20)) FROM sys.dm_exec_sessions WHERE is_user_process = 1), 'sessions open now, this one included'),
    (3, 'running_statements', (SELECT CAST(COUNT(*) AS nvarchar(20)) FROM sys.dm_exec_requests r JOIN sys.dm_exec_sessions s ON s.session_id = r.session_id WHERE s.is_user_process = 1 AND r.session_id <> @@SPID), 'now, without this one'),
    (4, 'blocked_sessions', (SELECT CAST(COUNT(*) AS nvarchar(20)) FROM sys.dm_exec_requests WHERE blocking_session_id <> 0), 'waiting for a lock now'),
    (5, 'longest_transaction_s', (SELECT CAST(DATEDIFF(second, MIN(t.transaction_begin_time), SYSDATETIME()) AS nvarchar(20)) FROM sys.dm_tran_session_transactions x JOIN sys.dm_tran_active_transactions t ON t.transaction_id = x.transaction_id WHERE x.is_user_transaction = 1 AND x.session_id <> @@SPID), 'keeps the transaction log from being reused while it is open'),
    (6, 'memory_grants_waiting', (SELECT CAST(COUNT(*) AS nvarchar(20)) FROM sys.dm_exec_query_memory_grants WHERE grant_time IS NULL), 'statements waiting for memory to start'),
    (7, 'page_life_expectancy_s', (SELECT TOP 1 CAST(cntr_value AS nvarchar(20)) FROM sys.dm_os_performance_counters WHERE counter_name = 'Page life expectancy' AND object_name LIKE '%Buffer Manager%'), 'how long a page stays in memory: a fall is read pressure')
 ) m(place, name, value, about) ORDER BY m.place";

/// What needs [`DATABASE_STATE`].
const LOG_SPACE_SQL: &str = "SELECT 'log_used_percent', CAST(CAST(used_log_space_in_percent AS decimal(5, 1)) AS nvarchar(20)),
    'of ' + CAST(total_log_size_in_bytes AS nvarchar(20)) + ' bytes of transaction log' FROM sys.dm_db_log_space_usage";

/// Every session that runs a statement or holds a transaction open but this one.
const ACTIVE_SQL: &str = "SELECT TOP 200 CAST(s.session_id AS nvarchar(20)), s.login_name, DB_NAME(s.database_id),
    COALESCE(NULLIF(s.host_name, ''), s.program_name) + COALESCE(' ' + NULLIF(s.program_name, ''), ''),
    CASE WHEN r.session_id IS NULL THEN 'idle in transaction' ELSE 'active' END,
    CAST(r.total_elapsed_time / 1000 AS nvarchar(20)),
    CAST(DATEDIFF(second, t.began, SYSDATETIME()) AS nvarchar(20)), r.wait_type,
    CAST(NULLIF(r.blocking_session_id, 0) AS nvarchar(20)), LEFT(q.text, 4000)
 FROM sys.dm_exec_sessions s
 LEFT JOIN sys.dm_exec_requests r ON r.session_id = s.session_id
 OUTER APPLY (SELECT MIN(a.transaction_begin_time) AS began FROM sys.dm_tran_session_transactions x
    JOIN sys.dm_tran_active_transactions a ON a.transaction_id = x.transaction_id WHERE x.session_id = s.session_id) t
 OUTER APPLY (SELECT TOP 1 c.most_recent_sql_handle AS last FROM sys.dm_exec_connections c WHERE c.session_id = s.session_id) c
 OUTER APPLY sys.dm_exec_sql_text(COALESCE(r.sql_handle, c.last)) q
 WHERE s.is_user_process = 1 AND s.session_id <> @@SPID AND (r.session_id IS NOT NULL OR s.open_transaction_count > 0)
 ORDER BY CASE WHEN t.began IS NULL THEN 1 ELSE 0 END, t.began, s.session_id";

/// Each waiting session with the one it waits for; a name is joined, because OBJECT_NAME waits for the very lock that is asked about, and left out where `@P1` is 0.
const BLOCKED_SQL: &str = "SELECT TOP 200 CAST(r.session_id AS nvarchar(20)), CAST(r.blocking_session_id AS nvarchar(20)),
    CAST(r.wait_time / 1000 AS nvarchar(20)), COALESCE(o.name, r.wait_resource),
    COALESCE(l.resource_type + ' ' + l.request_mode, r.wait_type), LEFT(q.text, 4000), b.login_name,
    COALESCE(NULLIF(b.host_name, ''), b.program_name) + COALESCE(' ' + NULLIF(b.program_name, ''), ''),
    CASE WHEN b.session_id IS NULL THEN NULL WHEN br.session_id IS NULL THEN 'idle in transaction' ELSE 'active' END,
    CAST(DATEDIFF(second, t.began, SYSDATETIME()) AS nvarchar(20)), LEFT(bq.text, 4000)
 FROM sys.dm_exec_requests r
 LEFT JOIN sys.dm_exec_sessions b ON b.session_id = r.blocking_session_id
 LEFT JOIN sys.dm_exec_requests br ON br.session_id = r.blocking_session_id
 OUTER APPLY (SELECT TOP 1 k.resource_type, k.request_mode, k.resource_database_id, k.resource_associated_entity_id FROM sys.dm_tran_locks k
    WHERE k.request_session_id = r.session_id AND k.request_status IN ('WAIT', 'CONVERT')) l
 OUTER APPLY (SELECT CASE WHEN @P1 = 0 THEN NULL WHEN l.resource_database_id <> DB_ID() THEN 'in database ' + DB_NAME(l.resource_database_id)
    ELSE (SELECT n.name + '.' + j.name FROM sys.objects j JOIN sys.schemas n ON n.schema_id = j.schema_id
        WHERE j.object_id = CASE WHEN l.resource_type = 'OBJECT' THEN l.resource_associated_entity_id
            ELSE (SELECT TOP 1 p.object_id FROM sys.partitions p WHERE p.hobt_id = l.resource_associated_entity_id) END) END AS name) o
 OUTER APPLY (SELECT MIN(a.transaction_begin_time) AS began FROM sys.dm_tran_session_transactions x
    JOIN sys.dm_tran_active_transactions a ON a.transaction_id = x.transaction_id WHERE x.session_id = r.blocking_session_id) t
 OUTER APPLY sys.dm_exec_sql_text(r.sql_handle) q
 OUTER APPLY (SELECT TOP 1 c.most_recent_sql_handle AS last FROM sys.dm_exec_connections c WHERE c.session_id = r.blocking_session_id) c
 OUTER APPLY sys.dm_exec_sql_text(COALESCE(br.sql_handle, c.last)) bq
 WHERE r.blocking_session_id <> 0
 ORDER BY r.wait_time DESC, r.session_id";

/// The largest tables of schema `@P1`, or of every schema; the second cell is the id [`ROWS_SQL`] takes.
const TABLES_SQL: &str = "SELECT TOP 20 SCHEMA_NAME(t.schema_id) + '.' + t.name, CAST(t.object_id AS nvarchar(20)),
    CAST(SUM(p.pages) * 8192 AS nvarchar(30)), NULL,
    CASE WHEN MIN(p.index_id) = 0 THEN 'heap' ELSE 'clustered' END + ', other indexes ' + CAST(COUNT(DISTINCT p.index_id) - 1 AS nvarchar(20))
 FROM sys.tables t
 JOIN (SELECT i.object_id, i.index_id,
        COALESCE((SELECT SUM(u.total_pages) FROM sys.allocation_units u
            WHERE (u.type IN (1, 3) AND u.container_id = i.hobt_id) OR (u.type = 2 AND u.container_id = i.partition_id)), 0) AS pages
       FROM sys.partitions i) p ON p.object_id = t.object_id
 WHERE t.is_ms_shipped = 0 AND SCHEMA_NAME(t.schema_id) = COALESCE(@P1, SCHEMA_NAME(t.schema_id))
 GROUP BY t.object_id, t.schema_id, t.name
 ORDER BY SUM(p.pages) DESC, t.name";

/// The rows of the table `@P1` and when its statistics were renewed; the server counts both under a lock of the table, and this does not wait for it.
const ROWS_SQL: &str = "SET LOCK_TIMEOUT 0; SELECT
    (SELECT CAST(SUM(i.rows) AS nvarchar(20)) FROM sys.partitions i WHERE i.object_id = CAST(@P1 AS int) AND i.index_id IN (0, 1)),
    (SELECT CONVERT(nvarchar(16), MAX(STATS_DATE(s.object_id, s.stats_id)), 120) FROM sys.stats s WHERE s.object_id = CAST(@P1 AS int))";

/// The statements that took most time, of those whose plan is still in memory.
const TOP_SQL: &str = "SELECT LEFT(x.text, 4000), CAST(q.calls AS nvarchar(20)), CAST(q.ms AS nvarchar(20)),
    'CPU ms ' + CAST(q.cpu AS nvarchar(20)) + ', pages read ' + CAST(q.reads AS nvarchar(20)) + ', from disk ' + CAST(q.disk AS nvarchar(20))
        + ', last run ' + CONVERT(nvarchar(19), q.last_run, 120)
 FROM (SELECT TOP 10 SUM(s.execution_count) AS calls, SUM(s.total_elapsed_time) / 1000 AS ms, SUM(s.total_worker_time) / 1000 AS cpu,
        SUM(s.total_logical_reads) AS reads, SUM(s.total_physical_reads) AS disk, MAX(s.last_execution_time) AS last_run, MAX(s.sql_handle) AS handle
       FROM sys.dm_exec_query_stats s GROUP BY s.query_hash ORDER BY SUM(s.total_elapsed_time) DESC) q
 OUTER APPLY sys.dm_exec_sql_text(q.handle) x
 ORDER BY q.ms DESC";

/// What the database catalog says of change capture.
const CDC_SQL: &str = "SELECT m.name, m.value, m.about FROM sys.databases d CROSS APPLY (VALUES
    (1, 'cdc_enabled', CASE WHEN d.is_cdc_enabled = 1 THEN 'yes' ELSE 'no' END, 'change capture of ' + d.name + '; sys.sp_cdc_enable_db turns it on'),
    (2, 'recovery_model', d.recovery_model_desc, ''),
    (3, 'log_reuse_wait', d.log_reuse_wait_desc, 'why the transaction log cannot be reused; REPLICATION is a capture job that has not read it yet')
 ) m(place, name, value, about) WHERE d.database_id = DB_ID() ORDER BY m.place";

/// Each capture instance with the span of changes its table still has.
const INSTANCES_SQL: &str = "SELECT TOP 200 'instance ' + c.capture_instance,
    COALESCE(CONVERT(nvarchar(19), sys.fn_cdc_map_lsn_to_time(sys.fn_cdc_get_min_lsn(c.capture_instance)), 120), 'no change yet'),
    'oldest change kept of ' + COALESCE(n.name + '.' + j.name, 'a dropped table') + ', server time; the newest captured is '
        + COALESCE(CONVERT(nvarchar(19), sys.fn_cdc_map_lsn_to_time(sys.fn_cdc_get_max_lsn()), 120), 'none')
 FROM cdc.change_tables c LEFT JOIN sys.objects j ON j.object_id = c.source_object_id LEFT JOIN sys.schemas n ON n.schema_id = j.schema_id
 ORDER BY c.capture_instance";

/// How long the cleanup job keeps changes.
const JOBS_SQL: &str = "SELECT 'kept_minutes', CAST(j.retention AS nvarchar(20)), 'the cleanup job removes older changes'
 FROM msdb.dbo.cdc_jobs j WHERE j.database_id = DB_ID() AND j.job_type = 'cleanup'";

/// Whether the capture job reads the log, and how far behind it is.
const SCAN_SQL: &str = "SELECT TOP 1 'capture_lag_s', CAST(s.latency AS nvarchar(20)),
    'at the last log scan, which ended at ' + COALESCE(CONVERT(nvarchar(19), s.end_time, 120), 'no time yet: it runs')
 FROM sys.dm_cdc_log_scan_sessions s WHERE s.session_id <> 0 ORDER BY s.session_id DESC";

/// Whether the agent that runs the capture job is up.
const AGENT_SQL: &str = "SELECT 'sql_server_agent', s.status_desc, 'runs the capture job' FROM sys.dm_server_services s WHERE s.servicename LIKE 'SQL Server Agent%'";

/// Whether the server gave one of `numbers` as the cause of `e`.
fn said(e: &anyhow::Error, numbers: &[u32]) -> bool {
    e.chain()
        .filter_map(|link| link.downcast_ref::<tiberius::error::Error>()?.code())
        .any(|number| numbers.contains(&number))
}

/// Whether the server refused for want of a right.
fn refused(e: &anyhow::Error) -> bool {
    said(e, &[229, 230, 262, 297, 300, 371, 916])
}

/// Whether the read met a lock of another session.
fn met_a_lock(e: &anyhow::Error) -> bool {
    said(e, &[1222])
}

/// A session with a SQL Server that answers what an operator asks.
pub(crate) struct MssqlStats(MssqlSource);

impl MssqlStats {
    /// A session with the server at `source` that takes no lock of its own.
    pub(crate) fn open(source: SourceLink<'_>) -> Result<Self> {
        let mut server = MssqlSource::connect_with_tls(source.url, source.tls)?;
        server.answer_within(AnswerLimit::start().seconds_left(), async |client| {
            let set = client.simple_query(SESSION_SQL).await.ms()?;
            set.into_results().await.ms()
        })?;
        Ok(Self(server))
    }

    /// The cells `sql` answers as text, cancelled on the server at `limit`.
    fn read(
        &mut self,
        limit: &AnswerLimit,
        sql: &str,
        params: &[&dyn tiberius::ToSql],
    ) -> Result<StatRows> {
        let rows = self.0.answer_within(limit.seconds_left(), async |client| {
            let answer = client.query(sql, params).await.ms()?;
            answer.into_first_result().await.ms()
        })?;
        Ok(rows
            .iter()
            .map(|row| row.cells().map(|(_, cell)| scalar_text(cell)).collect())
            .collect())
    }

    /// Add the rows of `sql`, or that `grant` shows `what`.
    fn add(
        &mut self,
        limit: &AnswerLimit,
        answer: &mut StatAnswer,
        sql: &str,
        what: &str,
        grant: &str,
    ) -> Result<()> {
        let rows = self.read(limit, sql, &[]);
        answer.add(rows, refused, what, grant)
    }

    /// Who blocks whom; the server checks what this login may see of a table under the lock of that table, so its name can be out of reach.
    fn blocked(&mut self, limit: &AnswerLimit, answer: &mut StatAnswer) -> Result<()> {
        let mut rows = self.read(limit, BLOCKED_SQL, &[&1]);
        if rows.as_ref().is_err_and(met_a_lock) {
            rows = self.read(limit, BLOCKED_SQL, &[&0]);
            answer.notes.push(
                "the names of the tables are behind a lock now, so objects are shown by their ids"
                    .into(),
            );
        }
        answer.add(rows, refused, "who blocks whom", SERVER_STATE)
    }

    /// The largest tables; a table another session changes shows its size alone.
    fn tables(
        &mut self,
        limit: &AnswerLimit,
        schema: Option<&str>,
        answer: &mut StatAnswer,
    ) -> Result<()> {
        answer.rows = match self.read(limit, TABLES_SQL, &[&schema]) {
            Ok(rows) => rows,
            Err(e) if met_a_lock(&e) => {
                answer.unseen.push(
                    "another session is changing a table, and the server lists none to this login until that ends; blocked_sessions shows who it is to a login with VIEW SERVER STATE"
                        .into(),
                );
                return Ok(());
            }
            Err(e) => return Err(e),
        };
        for row in &mut answer.rows {
            let [Some(name), rows, _, renewed, _] = row.as_mut_slice() else {
                continue;
            };
            let id = rows.take();
            let found = match self.read(limit, ROWS_SQL, &[&id.as_deref()]) {
                Ok(found) => found,
                Err(e) if met_a_lock(&e) => {
                    answer.notes.push(format!(
                        "another session is changing {name}, so its rows and the time of its statistics are not shown"
                    ));
                    continue;
                }
                Err(e) => return Err(e),
            };
            let mut cells = found.into_iter().flatten();
            *rows = cells.next().flatten();
            *renewed = cells.next().flatten();
        }
        answer
            .notes
            .push("only tables this login may read are listed".into());
        Ok(())
    }

    /// The state of change capture; its tables exist only where it is on.
    fn change_log(&mut self, limit: &AnswerLimit, answer: &mut StatAnswer) -> Result<()> {
        answer.rows = self.read(limit, CDC_SQL, &[])?;
        let is_on = answer
            .rows
            .iter()
            .flatten()
            .flatten()
            .nth(1)
            .is_some_and(|v| v == "yes");
        if is_on {
            self.add(
                limit,
                answer,
                INSTANCES_SQL,
                "the capture instances",
                "SELECT on the schema cdc",
            )?;
            self.add(
                limit,
                answer,
                JOBS_SQL,
                "how long changes are kept",
                "SELECT on msdb.dbo.cdc_jobs",
            )?;
            self.add(
                limit,
                answer,
                SCAN_SQL,
                "how far the capture job is behind",
                DATABASE_STATE,
            )?;
        }
        self.add(
            limit,
            answer,
            AGENT_SQL,
            "whether SQL Server Agent runs",
            SERVER_STATE,
        )
    }
}

impl ServerStats for MssqlStats {
    fn answer(
        &mut self,
        question: ServerQuestion,
        schema: Option<&str>,
        limit: &AnswerLimit,
    ) -> Result<StatAnswer> {
        let mut answer = StatAnswer::default();
        let all = &mut answer;
        match question {
            ServerQuestion::Health => {
                all.rows = self.read(limit, SERVER_SQL, &[])?;
                self.add(
                    limit,
                    all,
                    LOAD_SQL,
                    "sessions, locks and memory",
                    SERVER_STATE,
                )?;
                self.add(
                    limit,
                    all,
                    LOG_SPACE_SQL,
                    "the fill of the transaction log",
                    DATABASE_STATE,
                )?;
            }
            ServerQuestion::ActiveSessions => {
                self.add(
                    limit,
                    all,
                    ACTIVE_SQL,
                    "sessions of other logins",
                    SERVER_STATE,
                )?;
            }
            ServerQuestion::BlockedSessions => self.blocked(limit, all)?,
            ServerQuestion::TableSizes => self.tables(limit, schema, all)?,
            ServerQuestion::TopQueries => {
                self.add(limit, all, TOP_SQL, "statement statistics", SERVER_STATE)?;
                all.notes
                    .push("only statements whose plan is still in memory are counted".into());
            }
            ServerQuestion::ChangeLog => self.change_log(limit, all)?,
        }
        Ok(answer)
    }

    fn without_values(&self, statement: &str) -> String {
        crate::sql::without_values(SqlEngine::Mssql, statement)
    }
}
