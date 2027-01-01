- **With the state in PostgreSQL, a state server that restarted or stopped answering broke the run beside it.** A session
  the server closed was never opened again: the run delivered its files, exited 5 and recorded no end, and the next first
  runs of an incremental export did the same. A server that kept its connections and answered nothing held `rivet run`
  without a limit. **Now** a closed session is opened again before the next statement, and a run goes on as if nothing had
  happened unless the session ended inside a transaction. When a statement has no answer for 30 seconds, rivet asks the
  server over a second connection: a server that answers is waited for, one that does not ends the command with exit 2 and
  `RIVET_STATE_BACKEND_FAILED`, or `RIVET_STATE_RUN_LEASE_LOST` when the run's lease expired meanwhile. **What to do:**
  nothing; run a command that exited 2 again. A `keepalives` or `tcp_user_timeout` setting in the state URL is kept.
