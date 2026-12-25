- **`rivet load` into ClickHouse could delete the table of another export and say `LOAD OK`.** Behaviour change. A
  whole-table load fills `<table>__rivet_swap` and swaps it in, but rivet did not reserve that name: with exports loading
  into `orders` and `orders__rivet_swap`, a second load could stop with `RIVET_LOAD_COUNT_MISMATCH` or, for
  `rivet load -e orders`, dropped the other export's table and exited 0. **Now** the load stops before any write with
  `RIVET_LOAD_TARGET_COLLISION` (exit 1). The same check now also covers a load of one export (`-e`, `--table`) whose
  change log or scratch table is the target of an export left out of the selection, on every warehouse. Each warehouse
  reserves only the names it uses, so `<table>__rivet_staging`, `<table>__changes__staging` and
  `<table>__changes__merging` are free on ClickHouse and the first two on Snowflake. **What to do:** give the export
  another `table:`.
