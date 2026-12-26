- **PostgreSQL CDC keeps the values of `GENERATED ... STORED` columns.** The `pgoutput` slots that
  came after 0.34.0 left such a column out: every inserted or updated row carried NULL there at exit
  0, a table keyed by one could not be loaded, and on PostgreSQL 18 the source refused the
  application's own UPDATE and DELETE on it. **Now** rivet's publication sends these columns on
  PostgreSQL 18, and on 14 to 17 a new stream over such a table gets a `test_decoding` slot, as in
  0.34.0. **What to do:** nothing for a slot rivet creates. A `pgoutput` slot already in use for such
  a table stops with `RIVET_SOURCE_CDC_PREREQUISITE` and names the steps.
