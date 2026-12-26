- **`rivet cdc` named another cause than `rivet run` for a login that may not read the change log.** MySQL without
  `REPLICATION SLAVE` ended with no code, after it had written a new checkpoint; Oracle without `SELECT_CATALOG_ROLE`
  ended with `RIVET_SOURCE_QUERY_FAILED`. **Now** both stop with `RIVET_SOURCE_CDC_PREREQUISITE` (exit 1), as `check`,
  `doctor` and `run` do, and write nothing. **What to do:** grant the rights `docs/reference/cdc.md` lists for the
  engine.
