//! The PostgreSQL answers to what an operator asks a running server, and the pgBouncer statistics.

use postgres::error::SqlState;
use postgres::{Client, SimpleQueryMessage};

use crate::config::dial::postgres::Pg as _;
use crate::connect::postgres::{connect_client, read_pinned_within};
use crate::error::Result;
use crate::source::ServerRows;
use crate::source::engine_interface::SourceLink;
use crate::source::server_stats::{AnswerLimit, ServerQuestion, ServerStats, StatAnswer, StatRows};
use crate::sql::dialect::SqlEngine;

/// What shows a login the sessions and statements of the others.
const READ_ALL: &str = "membership in pg_read_all_stats";

/// What PostgreSQL shows as the query of a session or statement the login may not read.
const HIDDEN_QUERY: &str = "<insufficient privilege>";

/// Every client session that is not idle but this one, the longest transaction first.
const ACTIVE_SQL: &str = "SELECT a.pid::pg_catalog.text, a.usename::pg_catalog.text, a.datname::pg_catalog.text,
    COALESCE(NULLIF(a.application_name, ''), host(a.client_addr), 'local'), a.state,
    CASE WHEN a.state = 'active'
         THEN EXTRACT(EPOCH FROM clock_timestamp() - a.query_start)::pg_catalog.int8::pg_catalog.text END,
    EXTRACT(EPOCH FROM clock_timestamp() - a.xact_start)::pg_catalog.int8::pg_catalog.text,
    CASE WHEN a.state = 'active' THEN a.wait_event_type || ': ' || a.wait_event END,
    CASE WHEN a.wait_event_type = 'Lock' THEN array_to_string(pg_blocking_pids(a.pid), ',') END,
    LEFT(a.query, 4000)
 FROM pg_stat_activity a
 WHERE a.pid <> pg_backend_pid() AND a.state <> 'idle'
 ORDER BY a.xact_start NULLS LAST, a.pid
 LIMIT 200";

/// How many client sessions are hidden from this login.
const HIDDEN_SQL: &str = "SELECT COUNT(*)::pg_catalog.text FROM pg_stat_activity
 WHERE state IS NULL AND usesysid IS NOT NULL AND query = '<insufficient privilege>'";

/// Each waiting session with each session it waits for, the longest wait first; who waits is read from `pg_locks`, which every login may read.
const BLOCKED_SQL: &str = "SELECT w.pid::pg_catalog.text, b.pid::pg_catalog.text,
    EXTRACT(EPOCH FROM clock_timestamp() - w.since)::pg_catalog.int8::pg_catalog.text,
    COALESCE(w.relation, w.locktype), w.mode, LEFT(w.query, 4000), b.usename::pg_catalog.text,
    COALESCE(NULLIF(b.application_name, ''), host(b.client_addr), 'local'), b.state,
    EXTRACT(EPOCH FROM clock_timestamp() - b.xact_start)::pg_catalog.int8::pg_catalog.text, LEFT(b.query, 4000)
 FROM (
    SELECT DISTINCT ON (l.pid) l.pid, l.locktype, l.mode, a.query,
        COALESCE((to_jsonb(l) ->> 'waitstart')::timestamptz, a.query_start) AS since,
        (SELECT CASE WHEN r.database IN (0, d.oid) THEN c.relnamespace::pg_catalog.regnamespace::pg_catalog.text || '.' || c.relname
                     ELSE 'oid ' || r.relation::pg_catalog.text END
         FROM pg_locks r
         JOIN pg_database d ON d.datname = current_database()
         LEFT JOIN pg_class c ON c.oid = r.relation
         WHERE r.pid = l.pid AND r.relation IS NOT NULL AND (NOT r.granted OR r.locktype = 'tuple')
         ORDER BY r.granted LIMIT 1) AS relation
    FROM pg_locks l LEFT JOIN pg_stat_activity a ON a.pid = l.pid
    WHERE NOT l.granted AND l.pid IS NOT NULL
    ORDER BY l.pid
 ) w
 CROSS JOIN LATERAL unnest(pg_blocking_pids(w.pid)) AS h(pid)
 LEFT JOIN pg_stat_activity b ON b.pid = h.pid
 ORDER BY w.since, w.pid, b.pid
 LIMIT 200";

/// The largest tables of the schema `$1`, or of every user schema; a table another session locks whole is sized from the catalog, because asking its files would wait.
const TABLES_SQL: &str = "SELECT t.name, t.live::pg_catalog.text, t.bytes::pg_catalog.text, t.analyzed, t.details
 FROM (
    SELECT s.schemaname || '.' || s.relname AS name,
        CASE WHEN COALESCE(s.last_vacuum, s.last_autovacuum, s.last_analyze, s.last_autoanalyze) IS NOT NULL
             THEN s.n_live_tup
             ELSE NULLIF(GREATEST(c.reltuples::pg_catalog.int8, s.n_live_tup, 0), 0) END AS live,
        CASE WHEN EXISTS (
                SELECT 1 FROM pg_locks l JOIN pg_database d ON d.oid = l.database
                WHERE d.datname = current_database() AND l.relation = s.relid
                  AND l.mode = 'AccessExclusiveLock')
             THEN c.relpages::pg_catalog.int8 * current_setting('block_size')::pg_catalog.int8
             ELSE pg_total_relation_size(s.relid) END AS bytes,
        to_char(GREATEST(s.last_analyze, s.last_autoanalyze), 'YYYY-MM-DD HH24:MI') AS analyzed,
        'dead rows ' || s.n_dead_tup || ', last vacuum '
            || COALESCE(to_char(GREATEST(s.last_vacuum, s.last_autovacuum), 'YYYY-MM-DD HH24:MI'), 'never') AS details
    FROM pg_stat_user_tables s JOIN pg_class c ON c.oid = s.relid
    WHERE s.schemaname = COALESCE($1, s.schemaname)
 ) t
 ORDER BY t.bytes DESC NULLS LAST, t.name
 LIMIT 20";

/// The measures every version has.
const HEALTH_SQL: &str = "SELECT m.name, m.value, m.about FROM (VALUES
    (1, 'version', current_setting('server_version'), ''),
    (2, 'started_at', to_char(pg_postmaster_start_time(), 'YYYY-MM-DD HH24:MI:SS'), 'UTC'),
    (3, 'role', CASE WHEN pg_is_in_recovery() THEN 'standby' ELSE 'primary' END, ''),
    (4, 'connections', (SELECT COUNT(*) FROM pg_stat_activity WHERE usesysid IS NOT NULL AND backend_type IS DISTINCT FROM 'logical replication launcher')::pg_catalog.text, 'sessions open now, this one included'),
    (5, 'connection_limit', current_setting('max_connections'), 'of them ' || current_setting('superuser_reserved_connections') || ' are kept for superusers'),
    (6, 'running_statements', (SELECT COUNT(*) FROM pg_stat_activity WHERE state = 'active' AND backend_type = 'client backend' AND pid <> pg_backend_pid())::pg_catalog.text, 'now, without this one'),
    (7, 'blocked_sessions', (SELECT COUNT(DISTINCT pid) FROM pg_locks WHERE NOT granted)::pg_catalog.text, 'waiting for a lock now'),
    (8, 'longest_transaction_s', (SELECT EXTRACT(EPOCH FROM clock_timestamp() - MIN(xact_start))::pg_catalog.int8 FROM pg_stat_activity WHERE backend_type = 'client backend' AND pid <> pg_backend_pid())::pg_catalog.text, 'holds back vacuum while it is open'),
    (9, 'database_bytes', CASE WHEN has_database_privilege(current_database(), 'CONNECT') THEN pg_database_size(current_database())::pg_catalog.text END, 'size of ' || current_database()),
    (10, 'transaction_id_age', (SELECT MAX(age(datfrozenxid)) FROM pg_database)::pg_catalog.text, 'the server stops taking writes near 2147483647'),
    (11, 'deadlocks', (SELECT SUM(deadlocks) FROM pg_stat_database)::pg_catalog.text, 'since the statistics were reset')
 ) AS m(place, name, value, about) ORDER BY m.place";

/// The checkpoint measures; since PostgreSQL 17 the counters live in `pg_stat_checkpointer`.
fn checkpoint_sql(has_checkpointer: bool) -> &'static str {
    if has_checkpointer {
        "SELECT m.name, m.value, 'since ' || COALESCE(to_char(c.stats_reset, 'YYYY-MM-DD HH24:MI'), 'the first start') || ': ' || m.about
         FROM pg_stat_checkpointer c CROSS JOIN LATERAL (VALUES
            (1, 'checkpoints_timed', c.num_timed::pg_catalog.text, 'checkpoints by schedule'),
            (2, 'checkpoints_requested', c.num_requested::pg_catalog.text, 'checkpoints forced, mostly by write load: a growing count is write pressure')
         ) AS m(place, name, value, about) ORDER BY m.place"
    } else {
        "SELECT m.name, m.value, 'since ' || COALESCE(to_char(c.stats_reset, 'YYYY-MM-DD HH24:MI'), 'the first start') || ': ' || m.about
         FROM pg_stat_bgwriter c CROSS JOIN LATERAL (VALUES
            (1, 'checkpoints_timed', c.checkpoints_timed::pg_catalog.text, 'checkpoints by schedule'),
            (2, 'checkpoints_requested', c.checkpoints_req::pg_catalog.text, 'checkpoints forced, mostly by write load: a growing count is write pressure')
         ) AS m(place, name, value, about) ORDER BY m.place"
    }
}

/// What change capture needs of the write-ahead log, then each replication slot with the log it keeps.
const CHANGE_LOG_SQL: &str = "WITH here AS (
    SELECT CASE WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn() ELSE pg_current_wal_lsn() END AS lsn)
 SELECT m.name, m.value, m.about FROM (
    SELECT 1 AS place, 'wal_level' AS name, current_setting('wal_level') AS value, 'change capture needs logical' AS about
    UNION ALL SELECT 2, 'position', here.lsn::pg_catalog.text, 'the end of the write-ahead log now' FROM here
    UNION ALL SELECT 3, 'slots_used', COUNT(*)::pg_catalog.text, 'of ' || current_setting('max_replication_slots') || ' (max_replication_slots)' FROM pg_replication_slots
    UNION ALL SELECT 4, 'slot_log_limit_mb', current_setting('max_slot_wal_keep_size', true), 'max_slot_wal_keep_size: a slot further behind is lost; -1 is no limit, so an unread slot fills the disk'
    UNION ALL SELECT 5, 'publications', COALESCE((SELECT string_agg(pubname::pg_catalog.text, ', ' ORDER BY pubname) FROM pg_publication), 'none'), 'in ' || current_database()
    UNION ALL SELECT 6, 'slot ' || s.slot_name, CASE WHEN s.active THEN 'being read' ELSE 'not being read' END,
        'keeps ' || COALESCE(pg_wal_lsn_diff(here.lsn, s.restart_lsn)::pg_catalog.int8::pg_catalog.text, 'no') || ' bytes of log'
        || COALESCE(', log ' || (to_jsonb(s) ->> 'wal_status'), '') || ', read up to ' || COALESCE(s.confirmed_flush_lsn::pg_catalog.text, s.restart_lsn::pg_catalog.text, 'nothing')
        || COALESCE(', plugin ' || s.plugin, '') || COALESCE(', database ' || s.database, '')
      FROM pg_replication_slots s CROSS JOIN here
 ) m ORDER BY m.place, m.name
 LIMIT 200";

/// The statement extension as this database has it: its schema, whether the server loaded it, whether I/O is timed, and its columns.
const STATEMENTS_VIEW_SQL: &str = "SELECT quote_ident(n.nspname),
    (current_setting('pg_stat_statements.max', true) IS NOT NULL)::pg_catalog.text, current_setting('track_io_timing'),
    (SELECT string_agg(a.attname, ',') FROM pg_attribute a
     WHERE a.attrelid = (quote_ident(n.nspname) || '.pg_stat_statements')::pg_catalog.regclass AND a.attnum > 0)
 FROM pg_extension e JOIN pg_namespace n ON n.oid = e.extnamespace
 WHERE e.extname = 'pg_stat_statements'";

/// The statement that reads the extension in `schema` whose view has `columns`; the names changed in 1.8 and 1.11.
fn top_queries_sql(schema: &str, columns: &str) -> String {
    let has = |name: &str| columns.split(',').any(|c| c == name);
    let (read, write) = match has("shared_blk_read_time") {
        true => ("shared_blk_read_time", "shared_blk_write_time"),
        false => ("blk_read_time", "blk_write_time"),
    };
    let time = match has("total_exec_time") {
        true => "total_exec_time",
        false => "total_time",
    };
    format!(
        "SELECT LEFT(s.query, 4000), s.calls::pg_catalog.text, ROUND(s.{time})::pg_catalog.int8::pg_catalog.text,
            'database ' || COALESCE(d.datname, '-') || ', rows ' || s.rows || ', blocks read ' || s.shared_blks_read
                || ', temporary blocks written ' || s.temp_blks_written || ', I/O ms ' || ROUND(s.{read} + s.{write})::pg_catalog.int8
         FROM {schema}.pg_stat_statements s LEFT JOIN pg_database d ON d.oid = s.dbid
         ORDER BY s.{time} DESC, s.calls DESC
         LIMIT 10"
    )
}

/// Whether the server refused for want of a right.
fn refused(e: &anyhow::Error) -> bool {
    e.chain()
        .filter_map(|link| link.downcast_ref::<postgres::Error>())
        .any(|e| e.code() == Some(&SqlState::INSUFFICIENT_PRIVILEGE))
}

/// Nothing is written, and no function, operator or view another login made runs in the place of the server's own.
const ONLY_THE_SERVERS_OWN: &str =
    "SET TRANSACTION READ ONLY; SET LOCAL search_path = pg_catalog, pg_temp";

/// A session with a PostgreSQL server that answers what an operator asks.
pub(crate) struct PgStats(Client);

impl PgStats {
    /// A session with the server at `source`.
    pub(crate) fn open(source: SourceLink<'_>) -> Result<Self> {
        Ok(Self(connect_client(source.url, source.tls)?))
    }

    /// The text cells `sql` answers in a read-only transaction that the server stops at `limit`.
    fn read(
        &mut self,
        limit: &AnswerLimit,
        sql: &str,
        params: &[&(dyn postgres::types::ToSql + Sync)],
    ) -> Result<StatRows> {
        let seconds = limit.seconds_left();
        let limits = crate::tuning::StatementLimits {
            statement_timeout_s: seconds,
            lock_timeout_s: seconds,
            question_timeout_s: seconds,
            lock_timeout_kept_s: 0,
        };
        let rows = read_pinned_within(&mut self.0, limits, |c| {
            c.batch_execute(ONLY_THE_SERVERS_OWN)?;
            c.query(sql, params)
        })
        .pg()?;
        rows.iter()
            .map(|row| (0..row.len()).map(|i| row.try_get(i).pg()).collect())
            .collect()
    }

    /// The first cell `sql` answers.
    fn one(&mut self, limit: &AnswerLimit, sql: &str) -> Result<Option<String>> {
        let rows = self.read(limit, sql, &[])?;
        Ok(rows.into_iter().flatten().next().flatten())
    }

    /// Say how many sessions this login cannot see.
    fn note_hidden(&mut self, limit: &AnswerLimit, answer: &mut StatAnswer) -> Result<()> {
        let hidden = self.one(limit, HIDDEN_SQL)?.unwrap_or_default();
        if hidden != "0" {
            answer.notes.push(format!(
                "{hidden} sessions of other logins are hidden from this one and not counted as running; {READ_ALL} shows them"
            ));
        }
        Ok(())
    }

    /// The statements that took most time, or why they cannot be read.
    fn top_queries(&mut self, limit: &AnswerLimit, answer: &mut StatAnswer) -> Result<()> {
        let view = self.read(limit, STATEMENTS_VIEW_SQL, &[])?;
        let view = view.into_iter().next().unwrap_or_default();
        let mut cells = view.into_iter().flatten();
        let (Some(schema), Some(loaded), Some(timed), Some(columns)) =
            (cells.next(), cells.next(), cells.next(), cells.next())
        else {
            answer.unseen.push(
                "PostgreSQL keeps statement statistics only with the pg_stat_statements extension, which this database \
                 does not have: add it to shared_preload_libraries, restart, then CREATE EXTENSION pg_stat_statements"
                    .into(),
            );
            return Ok(());
        };
        if loaded == "false" {
            answer.unseen.push(
                "the pg_stat_statements extension is created but not loaded: add it to shared_preload_libraries and restart"
                    .into(),
            );
            return Ok(());
        }
        let found = self.read(limit, &top_queries_sql(&schema, &columns), &[]);
        answer.add(found, refused, "statement statistics", READ_ALL)?;
        if timed == "off" {
            answer
                .notes
                .push("track_io_timing is off, so I/O ms is 0 whatever was read".into());
        }
        let hidden = |row: &Vec<Option<String>>| row.iter().flatten().any(|c| c == HIDDEN_QUERY);
        if answer.rows.iter().any(hidden) {
            answer.notes.push(format!(
                "statements of other logins are hidden from this one; {READ_ALL} shows them"
            ));
        }
        Ok(())
    }
}

impl ServerStats for PgStats {
    fn answer(
        &mut self,
        question: ServerQuestion,
        schema: Option<&str>,
        limit: &AnswerLimit,
    ) -> Result<StatAnswer> {
        let mut answer = StatAnswer::default();
        match question {
            ServerQuestion::Health => {
                answer.rows = self.read(limit, HEALTH_SQL, &[])?;
                let moved = "SELECT (to_regclass('pg_catalog.pg_stat_checkpointer') IS NOT NULL)::pg_catalog.text";
                let moved = self.one(limit, moved)?.is_some_and(|v| v == "true");
                answer
                    .rows
                    .extend(self.read(limit, checkpoint_sql(moved), &[])?);
                self.note_hidden(limit, &mut answer)?;
            }
            ServerQuestion::ActiveSessions => {
                answer.rows = self.read(limit, ACTIVE_SQL, &[])?;
                self.note_hidden(limit, &mut answer)?;
            }
            ServerQuestion::BlockedSessions => {
                answer.rows = self.read(limit, BLOCKED_SQL, &[])?;
                self.note_hidden(limit, &mut answer)?;
            }
            ServerQuestion::TableSizes => answer.rows = self.read(limit, TABLES_SQL, &[&schema])?,
            ServerQuestion::TopQueries => self.top_queries(limit, &mut answer)?,
            ServerQuestion::ChangeLog => answer.rows = self.read(limit, CHANGE_LOG_SQL, &[])?,
        }
        Ok(answer)
    }

    fn without_values(&self, statement: &str) -> String {
        match statement {
            HIDDEN_QUERY => HIDDEN_QUERY.to_string(),
            shown => crate::sql::without_values(SqlEngine::Postgres, shown),
        }
    }
}

/// The pools of the pgBouncer whose admin console answers at `url`.
pub fn pgbouncer_pools(url: &str) -> Result<ServerRows> {
    console_rows(url, "SHOW POOLS")
}

/// The per-database counters of the pgBouncer whose admin console answers at `url`.
pub fn pgbouncer_stats(url: &str) -> Result<ServerRows> {
    console_rows(url, "SHOW STATS")
}

/// The rows the admin console of pgBouncer answers to `sql`; the console speaks the simple query protocol only.
fn console_rows(url: &str, sql: &str) -> Result<ServerRows> {
    let answer = connect_client(url, crate::source::url_tls(url).1.as_ref())?
        .simple_query(sql)
        .pg()?;
    let rows: Vec<_> = answer
        .iter()
        .filter_map(|message| {
            if let SimpleQueryMessage::Row(row) = message {
                Some(row)
            } else {
                None
            }
        })
        .collect();
    let headers: Vec<String> = rows
        .first()
        .map(|row| row.columns().iter().map(|c| c.name().to_string()).collect())
        .unwrap_or_default();
    let rows = rows
        .iter()
        .map(|row| {
            (0..headers.len())
                .map(|i| row.get(i).unwrap_or("NULL").to_string())
                .collect()
        })
        .collect();
    Ok(ServerRows {
        headers,
        rows,
        note: None,
    })
}

#[cfg(test)]
mod tests {
    use crate::source::postgres::server_stats::{checkpoint_sql, top_queries_sql};

    /// Every version of the extension is asked for the columns it has.
    #[test]
    fn the_top_queries_name_the_columns_of_the_installed_version() {
        for (columns, time, read) in [
            (
                "total_time,blk_read_time",
                "ROUND(s.total_time)",
                "ROUND(s.blk_read_time",
            ),
            (
                "total_exec_time,blk_read_time",
                "ROUND(s.total_exec_time)",
                "ROUND(s.blk_read_time",
            ),
            (
                "total_exec_time,shared_blk_read_time",
                "ROUND(s.total_exec_time)",
                "ROUND(s.shared_blk_read_time + s.shared_blk_write_time)",
            ),
        ] {
            let sql = top_queries_sql("ext", columns);
            assert!(sql.contains(time) && sql.contains(read), "{sql}");
            assert!(sql.contains("FROM ext.pg_stat_statements"), "{sql}");
        }
    }

    /// The checkpoint counters are read where the server keeps them.
    #[test]
    fn the_checkpoint_counters_follow_the_view_that_holds_them() {
        assert!(checkpoint_sql(true).contains("FROM pg_stat_checkpointer"));
        assert!(!checkpoint_sql(false).contains("pg_stat_checkpointer"));
    }
}
