### Fixed

- **`pgbouncer_pools` and `pgbouncer_stats` of `rivet-mcp` answer with the console's rows.** They
  failed on every pgBouncer: its admin console takes the simple query protocol only, and the tools
  used the extended one.
