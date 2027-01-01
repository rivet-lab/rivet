# `rivet-mcp` — database health for AI agents

`rivet-mcp` is a [Model Context Protocol](https://modelcontextprotocol.io/) server binary that lets an AI agent answer *"is this database healthy enough to extract from right now?"* — before any rows are touched.

It reads PostgreSQL 12 to 18, MySQL 5.7 to 8.4 and pgBouncer. SQL Server, Oracle and MongoDB have no tools.

| Tool | Answers | Rights it needs |
|---|---|---|
| `pg_active_sessions` | sessions that are not idle, how long each query and transaction has run, who blocks whom | `pg_read_all_stats` to see other logins' sessions |
| `pg_checkpoint_pressure` | scheduled and requested checkpoints since the counters were reset | none |
| `pg_table_stats` | the 20 largest tables: live and dead rows, last vacuum and analyze | none |
| `pg_locks` | relation locks of every other session, the waiting ones first | none |
| `pg_top_queries_by_io` | the ten statements with most I/O time | the `pg_stat_statements` extension and `track_io_timing = on`; `pg_read_all_stats` for other logins' statements |
| `mysql_processlist` | `SHOW PROCESSLIST` | `PROCESS` to see other logins' sessions |
| `mysql_key_metrics` | nine counters of `SHOW GLOBAL STATUS` | none |
| `mysql_table_stats` | the 20 largest tables the login may read | `SELECT` on them |
| `pgbouncer_pools` | `SHOW POOLS`: clients waiting and for how long | `PGBOUNCER_ADMIN_URL` of a login in `admin_users` or `stats_users` |
| `pgbouncer_stats` | `SHOW STATS` | the same |

A statement is shown up to 100 characters. An answer holds at most 200 rows and says when it leaves rows out or when the login may not see some sessions. `password=` pairs and credentials in URLs are masked in statements and errors; a password written another way, as in `CREATE ROLE ... PASSWORD '...'`, is not. A call that fails is marked `isError`.

Works with [Claude Desktop](https://claude.ai/), [Claude Code](https://claude.ai/code), and any MCP-compatible client. It runs as a separate binary and never needs write access to the source database.

```bash
export DATABASE_URL="postgresql://..."
rivet-mcp        # DATABASE_URL is the PostgreSQL server; MySQL is given with --mysql-url
```

Add to your MCP client config:

```json
{
  "mcpServers": {
    "rivet": {
      "command": "rivet-mcp",
      "env": { "DATABASE_URL": "postgresql://..." }
    }
  }
}
```
