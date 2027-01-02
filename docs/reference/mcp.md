# `rivet-mcp`: database health for AI agents

`rivet-mcp` is a [Model Context Protocol](https://modelcontextprotocol.io/) server that lets an AI agent ask a running database server what an operator asks: is it healthy enough to extract from now, who blocks whom, is change capture ready. Of a config that loads a warehouse it also tells whether the data arrived. It runs as a separate binary, only reads, and never needs write access.

It asks PostgreSQL 12 to 18, MySQL 5.7 to 8.4, SQL Server 2019 and 2022, Oracle 21c and 26ai, MongoDB 4.4 to 8.0, and pgBouncer.

## Start it

Give it the config `rivet run` reads; the database of its `source:` is the one to ask, with the same login, TLS and password variables:

```bash
rivet-mcp --config rivet.yaml
```

In an MCP client ([Claude Desktop](https://claude.ai/), [Claude Code](https://claude.ai/code) or another):

```json
{
  "mcpServers": {
    "rivet": {
      "command": "rivet-mcp",
      "args": ["--config", "/path/to/rivet.yaml"]
    }
  }
}
```

Without a config, `--pg-url` (or `DATABASE_URL`) and `--mysql-url` name a PostgreSQL and a MySQL server. One process asks at most one database of each engine; the config wins over a URL of the same engine. With several databases every tool takes `database` (`postgres`, `mysql`, ...), and the tool list names the ones there are.

## The tools

| Tool | Answers |
|---|---|
| `server_health` | version, role, connections and their limit, running statements, blocked sessions, the longest transaction, signs of write or memory pressure |
| `active_sessions` | every session that runs a statement or holds a transaction open, how long, what it waits for and who blocks it |
| `blocked_sessions` | every session that waits for a lock, on which table, and the session that holds it with its last statement |
| `table_sizes` | the 20 largest tables with indexes: estimated rows, bytes, age of the statistics; `schema` restricts it to one schema, in MySQL and MongoDB to one database |
| `top_queries` | the 10 statements that took most time in all, with calls and milliseconds |
| `change_log` | the settings change capture needs, how much of the log is kept and since when, and who reads it |
| `pgbouncer_pools` | `SHOW POOLS`: clients waiting and for how long |
| `pgbouncer_stats` | `SHOW STATS` |

With `--config`, three more tools answer for the receiving side of that config, whatever its warehouse (BigQuery, Snowflake, ClickHouse, Iceberg) and store (local, S3, GCS, Azure) are:

| Tool | Answers |
|---|---|
| `load_status` | for every table `rivet load` fills: the last load that succeeded and its rows, how the last attempt ended, and the finished exports that still wait for a load |
| `warehouse_status` | whether the warehouse lets the login in, and for every table whether it is there and how many rows it holds now, with its change log `<table>__changes` |
| `store_status` | for every place the exports write to: files, exported data files, bytes, the newest exported file |

The pgBouncer tools need `PGBOUNCER_ADMIN_URL` with a login in `admin_users` or `stats_users`.

How to read an answer:

- `-` is "the server says nothing here".
- A note under the table says what the login may not see and which right shows it. When it may see nothing, the answer begins with `Cannot tell`.
- Values in statements of other sessions are shown as `?`: strings, numbers and passwords alike. Where a value may stand without quotes (the arguments of a procedure call, the right side of `SET`) or a session setting decides where a string ends, one `?` stands for all that follows. A statement is cut after 200 characters.
- An answer holds at most 50 rows and says when there are more.
- The server stops a question after 10 seconds. A database that does not answer at all ends the call after 50 seconds.
- A call that fails is marked `isError`.

## Rights

Every tool answers what the login of `rivet run` may see. These rights show the rest; none of them lets the login change data.

| Engine | Sessions, locks, statements | `top_queries` | `change_log` |
|---|---|---|---|
| PostgreSQL | `pg_read_all_stats` | the same, and the `pg_stat_statements` extension; `track_io_timing = on` for I/O times | none |
| MySQL | `PROCESS`, and `SELECT` on `performance_schema.*` | `SELECT` on `performance_schema.*` | `REPLICATION CLIENT` for the log files |
| SQL Server | `VIEW SERVER STATE`, `VIEW DATABASE STATE` | `VIEW SERVER STATE` | `SELECT` on the schema `cdc` and on `msdb.dbo.cdc_jobs`, `VIEW DATABASE STATE` |
| Oracle | `SELECT_CATALOG_ROLE` | the same | the same |
| MongoDB | `clusterMonitor` | `dbAdmin` on the database, and its profiler on | `clusterMonitor` |

`table_sizes` needs no right of its own. PostgreSQL lists every table, also those the login may not read; the other servers list the tables the login may see, and in Oracle other schemas need `SELECT_CATALOG_ROLE`.

What an engine cannot tell:

- MongoDB does not say who holds a lock. `blocked_sessions` names the transactions that are open instead.
- MySQL 5.7 does not record who holds a metadata lock unless `wait/lock/metadata/sql/mdl` is on.
- SQL Server keeps some table names behind the lock another session holds. `table_sizes` then leaves out the rows of that table, and `blocked_sessions` may show its id.
- MongoDB transactions and change capture exist only on a replica set.

## The receiving side

The three tools use the logins of the config: the credentials of `load:` for the warehouse, those of `destination:` for the store, and rivet's state database. They only read, and they need what `rivet load` needs to read: to see and count its tables, to list and read the files.

- `load_status` reads rivet's state and the manifests beside the files. `waiting_rows` are in finished exports no load has taken. The state keeps how a load ended, not the text of its error; that is in the output of `rivet load`.
- An export that failed is not in the answer: `waiting_rows` counts what finished exports left. The exit code and the output of `rivet run` tell of a failed one.
- A finished export whose files were removed from the store before a load took them is not in the answer either, and `load_status` does not check that the files of a waiting export still exist. Each answer says so. `store_status` shows what lies there.
- `loaded_rows` is what the last successful load wrote, not the size of the table. For change capture it counts change records, and so does `waiting_rows`.
- An attempt that says `writing` is running now, or died; `success, nothing new` found no export to take.
- `warehouse_status` counts rows in the warehouse. A table filled by change capture keeps the rows deleted in the source, with `__is_deleted` true, so its count is higher than the source's by those.
- `absent` means that the warehouse shows this login no such table. Where rivet has loaded the table before, a note says so.
- `another object` means that what stands under the name is not of a kind rivet makes. Look at it in the warehouse before the next load, which may refuse to replace it.
- Rows are counted only where rivet has loaded the table: what somebody else put under the name is named and not read. A count that fails is told by its error code, since the text of a warehouse may hold values.
- On Snowflake `warehouse_status` wakes the virtual warehouse, which costs credits. On BigQuery the count of a view reads it, which is billed as a query.
- A question given up after 50 seconds may still run in the warehouse. Until it ends, the same tool does not start it again; the other tools answer.
- `store_status` lists every file under a place, which is the destination up to its first `{date}` or `{partition}`. A place with very many files may not be listed before the time of the call is over.
- A state database of another release is not opened, because opening it would upgrade it. `rivet run` or `rivet load` does that.

## Names of 0.35

The tools of 0.35 named an engine. They are no longer listed, still answer in this release with a note, and go in the next one.

| 0.35 | Now |
|---|---|
| `pg_active_sessions` | `active_sessions` |
| `pg_checkpoint_pressure` | `server_health` |
| `pg_table_stats` | `table_sizes` |
| `pg_locks` | `blocked_sessions` |
| `pg_top_queries_by_io` | `top_queries` |
| `mysql_processlist` | `active_sessions` |
| `mysql_key_metrics` | `server_health` |
| `mysql_table_stats` | `table_sizes` |

The columns follow the new tool, not the old one.
