- **A busy or absent ClickHouse server stopped `rivet load` with exit 1.** HTTP 429, 502, 503 and 504, and
  the server's "too many simultaneous queries" and "too many parts", were reported as
  `RIVET_LOAD_WAREHOUSE_REJECTED`, so a scheduler did not try again. **Now** they are
  `RIVET_LOAD_WAREHOUSE_UNAVAILABLE`, exit 2. BigQuery's rate limit, which comes as HTTP 403, is reported the
  same way instead of `RIVET_LOAD_WAREHOUSE_ACCESS_DENIED`. **What to do:** nothing.
