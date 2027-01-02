- **BREAKING: a SQL Server `datetime2(7)` / `datetimeoffset(7)` (the bare types) is exported in microseconds.**
  0.34.0 and 0.35.0 exported nanoseconds, so one `0001-01-01` or `9999-12-31` stopped the run, and BigQuery
  received `INT64` in place of a date. **Now** every date of the type is exported, batch and CDC alike, as
  `datetime2(0..6)` always was. The 7th fractional digit is cut, never rounded; `rivet check` says so and `--strict` refuses
  the column. An `incremental` cursor still keeps every digit, also under `columns: timestamp`, where an idle run
  used to export its newest row again. **What to do:** to keep the 7th digit, declare `columns: { <column>: timestamp_ns }`
  (`timestamp_tz_ns` for `datetimeoffset`, now accepted on batch too). An incremental or CDC export whose table
  was loaded with nanoseconds is refused with `RIVET_LOAD_COLUMN_UNIT_CHANGED` before it writes, and the message prints that declaration;
  a `mode: full` table is replaced. Before the upgrade, run `rivet load` for every run still waiting, so that one load never
  takes nanosecond and microsecond files together. An export without a load and with `on_schema_drift: fail` stops once with
  `RIVET_RUN_SCHEMA_DRIFT`. A `chunk_by_key:` or a load `pk:` on such a column needs the declaration. CSV has six
  digits instead of nine. Finish a chunked run that stopped under the older release with that release, or start it over:
  `--resume` writes its remaining parts in microseconds beside the nanosecond ones.
