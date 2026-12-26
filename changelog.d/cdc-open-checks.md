- **A PostgreSQL CDC run whose replica-identity check was cut off could break the application's `UPDATE`
  and `DELETE`.** Before it publishes a table for a new slot (PostgreSQL 14+) the run checks that the
  table has a key. When the server did not answer (a cancelled query, a timeout), the check counted as passed and the
  table was published without one, and PostgreSQL then refuses the application's `UPDATE` and `DELETE` on it. **Now** the run
  stops (`RIVET_SOURCE_QUERY_FAILED`) before it creates anything.
- **A MySQL CDC run on a replica with `log_replica_updates = OFF` could deliver nothing and exit 0** when the
  server did not answer the check that refuses such a replica. In every version through 0.34.0. The same held for the other
  checks before the binlog is read, where a later check still stopped the run. **Now** a check that got no
  answer stops the run; a server or an account that cannot answer it at all is treated as before.
