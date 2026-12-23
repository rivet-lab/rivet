- **An Oracle CDC stream loads into ClickHouse and BigQuery.** `rivet load` refused every `mode: cdc` Oracle
  export under a `load:` block, and `rivet init` wrote none. **Now** the snapshot and the changes
  load into `<table>__changes`, ordered by commit SCN and the change's order within it, behind the
  `<table>` view, and `rivet init --mode cdc` writes the block when a ClickHouse or BigQuery target is named.
  In BigQuery the default is a base table and a buffer that `rivet compact` merges, as for the other
  engines. Snowflake still refuses with `RIVET_CONFIG_SOURCE_MODE_UNSUPPORTED`; the message now
  names the warehouse. **What to do:** to load a stream, add a ClickHouse or BigQuery `load:` block; the table
  lands as `<SCHEMA>_<TABLE>` with upper-case columns, so an explicit `pk:` is `[ID]`, not `[id]`.
