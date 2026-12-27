- **MongoDB CDC over a collection that does not exist, a misspelled `table:` for one, ended with exit 0 and 0 rows on
  every run, and `rivet check` and `rivet doctor` said good; at most the run logged a warning.** **Now** `run`, `rivet
  cdc`, `check` and `doctor` end with `RIVET_SOURCE_COLLECTION_NOT_FOUND`, exit 1. **What to do:** correct the name. If
  the stream starts before the application's first write, create the collection first: `db.createCollection("orders")`.
