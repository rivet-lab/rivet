- **`rivet load` into Snowflake could put two source tables into one and exit 0.** Behaviour change. Snowflake keeps an
  unquoted name in upper case, so `Orders` and `ORDERS` are one table there, but rivet compared the names letter by
  letter: with both in a config, as `rivet init` writes it, `rivet check` passed, `rivet load` exited 0 and the rows of
  one table were gone. **Now** `rivet check` and `rivet load` stop with `RIVET_LOAD_TARGET_COLLISION` (exit 1) before any
  write, also for `-e` or `--table` when the other table is in the same config. BigQuery and ClickHouse tell the two
  names apart and load both as before. **What to do:** give an export with `query:` another `name:`,
  which its warehouse table then takes, and a `prefix:` of its own, or load one of the two with a config of its own
  whose `load:` block names another schema. Then run and load both again.
