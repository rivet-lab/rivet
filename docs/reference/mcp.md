# `rivet-mcp` — database health for AI agents

`rivet-mcp` is a [Model Context Protocol](https://modelcontextprotocol.io/) server binary that lets an AI agent answer *"is this database healthy enough to extract from right now?"* — before any rows are touched.

Exposed read-only surfaces:

- **PostgreSQL** — sessions that are not idle (`pg_active_sessions`), checkpoint pressure (`pg_checkpoint_pressure`), live and dead rows per table (`pg_table_stats`), relation locks (`pg_locks`), top queries by I/O time (`pg_top_queries_by_io`, needs the `pg_stat_statements` extension)
- **MySQL** — running queries (`mysql_processlist`), status counters (`mysql_key_metrics`), rows per InnoDB table (`mysql_table_stats`)
- **pgBouncer** — pool saturation and client wait time (`pgbouncer_pools`, `pgbouncer_stats`); both read `PGBOUNCER_ADMIN_URL`

Works with [Claude Desktop](https://claude.ai/), [Claude Code](https://claude.ai/code), and any MCP-compatible client. It runs as a separate binary and never needs write access to the source database.

```bash
export DATABASE_URL="postgresql://..."
rivet-mcp        # reads DATABASE_URL from the environment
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
