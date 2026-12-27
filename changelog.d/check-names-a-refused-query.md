- **`rivet doctor` said good over a `query:` that PostgreSQL or MySQL refuses** (a misspelled statement, an unknown
  column), and `rivet plan` named `RIVET_PLAN_SOURCE_UNREADABLE`. **Now** both end with `RIVET_SOURCE_QUERY_FAILED`
  and exit 1, as `rivet check` and `rivet run` do, and as SQL Server and Oracle already did. **What to do:** correct
  the query the message quotes; a script that matches the old code of `rivet plan` must expect the new one.
