# Oracle Database (source)

> **Status: GA** on Oracle AI Database 26ai and Oracle 21c; 19c is not verified. Every change runs
> against 26ai Free
> (release 23.26.3, `gvenzl/oracle-free:23-slim-faststart`, the stand's `oracle` compose service); 21c XE was run by hand.
> `mode: cdc` reads the redo logs through LogMiner (see the Oracle section of
> [cdc.md](cdc.md) for the prerequisites). The driver is Oracle's pure-Rust thin
> driver `oracledb 26.0.0-beta.7` with two fixes of ours, published as
> [`rivet-oracledb`](https://crates.io/crates/rivet-oracledb); no Oracle client install is needed.

## Connecting

```yaml
source:
  type: oracle
  url_env: ORACLE_URL   # oracle://user:password@host:1521/SERVICE
```

- The URL path is the **service name** (Oracle Free's pluggable database is
  `FREEPDB1`), not a SID. Port defaults to 1521. Percent-encode `@`, `:` and `/` in
  the password. The service name is percent-decoded too (`Sales%20PDB` is `Sales PDB`);
  a `/` in it, raw or encoded, is refused.
- `rivet init --source-env ORACLE_URL` scaffolds a config from the catalog of the
  connecting user's schema (`--schema OWNER` for another one).
- Unquoted names are upper-case in Oracle. `table: orders` reads `ORDERS`; a
  quoted mixed-case table (`"MixedCase"`) needs a `query:` — `rivet init` writes one.
  Strategy columns (`chunk_column`, `chunk_by_key`, `cursor_column`) match the
  catalog name exactly; `rivet check` names the real spelling when they do not.

### TLS

`tls.mode` other than `disable` connects with `tcps://`. The driver verifies the
server certificate against the **public CA bundle compiled into it**, not the
system trust store, for every enforced mode. `tls.ca_file` is refused: a server
certificate issued by a private CA cannot be verified yet.

### Privileges

| Grant | Needed for |
|---|---|
| `CREATE SESSION` + `SELECT` on the exported tables | every export |
| `SELECT_CATALOG_ROLE` (or `SELECT` on `V_$SYSSTAT`, `V_$SYSTEM_EVENT`) | source-harm metrics and governor pressure; without it they are absent and `rivet doctor` says so |

Row estimates come from `ALL_TABLES.NUM_ROWS` and need no extra grant.

## Session state

rivet pins its own session so values never depend on database or client
defaults: `TIME_ZONE = '+00:00'`, `NLS_CALENDAR = GREGORIAN`,
`NLS_NUMERIC_CHARACTERS = '.,'`, ISO `NLS_DATE_FORMAT` / `NLS_TIMESTAMP_FORMAT` /
`NLS_TIMESTAMP_TZ_FORMAT`, and `NLS_SORT = NLS_COMP = BINARY` (so a keyset or
cursor seek compares keys the way `ORDER BY` sorts them, even under a logon
trigger that makes the session linguistic).

## Modes

| Mode | Oracle notes |
|---|---|
| `full` | any table, view or `query:` |
| `incremental` | cursor bound as text through the pinned masks |
| `chunked` range | `chunk_column` must be an integer `NUMBER(p ≤ 19, 0)`; a value past 64 bits is refused |
| `chunked` keyset (`chunk_by_key`) | single-column unique NOT NULL key: integer `NUMBER` of any precision, bare `NUMBER`, `VARCHAR2`/`CHAR`, `DATE`, `TIMESTAMP(0..6)`; also `parallel > 1`; or the primary key's columns in order (`chunk_by_key: [a, b]`, sequential) |
| `time_window`, `partition_by` | ANSI `TIMESTAMP '…'` / `DATE '…'` bounds |

A `TIMESTAMP(7..9)` column is delivered as nanosecond text unless a `columns:` declaration says otherwise (see Types); it is not a keyset key, whatever type is delivered (the keyset cursor cannot advance past it exactly, so a page
could not advance), and it is refused as an incremental cursor
(`RIVET_SOURCE_CURSOR_FINER_THAN_MICROSECOND`): the saved cursor would fall below
its own row and every run would export that row again. Read it as
`CAST(col AS TIMESTAMP(6))` in a `query:`, or pick a cursor with at most 6
fractional digits. `rivet init` never scaffolds one as a cursor or a keyset key,
nor a `BINARY_FLOAT`/`BINARY_DOUBLE` or zoned `TIMESTAMP` keyset key.

`columns:` override keys match the result's column names exactly; a key that
matches one only when case is ignored (`created_at` for `CREATED_AT`) is refused
(`RIVET_CONFIG_COLUMN_OVERRIDE_CASE`) by `rivet check`, `doctor`, `plan` and the run, rather than
silently skipped, and so is a key that matches none (`RIVET_CONFIG_COLUMN_OVERRIDE_UNKNOWN`).

### Column overrides

A `columns:` override reads the Oracle column into the declared type:

| Override | Oracle columns it reads |
|---|---|
| `int2`, `int4`, `int8`, `decimal(p ≤ 38, s)` | `NUMBER` |
| `float4` | `NUMBER`, `BINARY_FLOAT` |
| `float8` | `NUMBER`, `BINARY_FLOAT` (widened exactly), `BINARY_DOUBLE` |
| `bool` | `BOOLEAN` |
| `date` | `DATE`, `TIMESTAMP` holding midnight; a value with a time of day is refused with `RIVET_SOURCE_VALUE_UNREPRESENTABLE` (exit 5), the column named, on batch and CDC |
| `timestamp`, `timestamp_tz` | `DATE`, `TIMESTAMP` (zoned ones through their UTC instant) |
| `timestamp_ns`, `timestamp_tz_ns` | the same, keeping all nine fractional digits; a value outside 1677-09-21..2262-04-11 is refused with `RIVET_SOURCE_VALUE_UNREPRESENTABLE` (exit 5) |
| `binary` | `RAW`, `LONG RAW`, `BLOB` |
| `uuid` | a 16-byte `RAW`/`BLOB`; any other length is refused with `RIVET_SOURCE_VALUE_UNREPRESENTABLE` (exit 5) |
| `text` | any exported column: numbers as exact text, `DATE`/`TIMESTAMP` as `SYYYY-MM-DDTHH24:MI:SS.FF6` (`FF9` when a value has sub-microsecond digits), binary floats as shortest round-trip text, `BOOLEAN` as `true`/`false`, `RAW`/`BLOB` as upper-case hex (`RAWTOHEX`) |

Any other pairing (a number type on a character column, `decimal(p > 38, s)`)
fails the run with the column named; `rivet check` does not refuse it yet.

`tuning.statement_timeout_s` is enforced on the server: the driver's call timeout
stops the query at the budget.

## Types

| Oracle | Arrow / Parquet |
|---|---|
| `NUMBER(1..9, 0)` / `NUMBER(10..18, 0)` | Int32 / Int64 |
| `NUMBER(p, s)` otherwise | Decimal128(p, s); `s > p` widens to (s, s), negative `s` to (p − s, 0) |
| bare `NUMBER`, `FLOAT` | exact decimal text (Utf8) with a warning — declare `columns:` to load it as a number; as the cursor of an incremental load it is refused (`RIVET_LOAD_KEY_COLUMN_LANDS_INEXACT`, exit 5) until declared, because the warehouse orders text `99` after `100` |
| `BINARY_FLOAT` / `BINARY_DOUBLE` | Float32 / Float64 (NaN, ±Inf kept) |
| `BOOLEAN` (23ai and later) | Boolean |
| `DATE`, `TIMESTAMP(0..6)` | Timestamp(µs) |
| `TIMESTAMP(7..9)`, zoned or not | Utf8 text `YYYY-MM-DDTHH:MM:SS.fffffffff` in any year, nine fraction digits, a trailing `Z` and UTC for a zoned one; `columns: {COL: timestamp_ns}` (`timestamp_tz_ns` for a zoned one) delivers a native nanosecond timestamp instead (years 1677-09-21..2262-04-11 only), `timestamp` (`timestamp_tz`) reads microseconds and drops the sub-microsecond digits on purpose |
| `TIMESTAMP WITH [LOCAL] TIME ZONE` | Timestamp(µs, UTC) — converted on the server (`SYS_EXTRACT_UTC`) |
| `INTERVAL YEAR TO MONTH` / `DAY TO SECOND` | ISO 8601 duration text |
| `VARCHAR2`, `NVARCHAR2`, `CHAR`, `NCHAR`, `CLOB`, `NCLOB`, `LONG` | Utf8 (a zero-length LOB stays `''`, not NULL) |
| `RAW`, `LONG RAW`, `BLOB` | Binary |
| `JSON`, `XMLTYPE`, `VECTOR`, `ROWID`, `UROWID` | text, serialized on the server |

Refused with the column named (live-tested on a VARRAY and an object type): user-defined object
types, collections and `ANYDATA`. In a `query:`, select an object type's scalar attributes
(`t.col.attr`), select a collection's elements through `TABLE(t.col)`, or leave the column out;
the refusal text names these forms and a live cell runs each. For `SDO_GEOMETRY`, Oracle
documents `SDO_UTIL.TO_WKBGEOMETRY(t.col)` (a BLOB) and `SDO_UTIL.TO_WKTGEOMETRY(t.col)` (a
CLOB); no live cell runs them, because the test stand's Oracle image has no Spatial. An
unaliased `ROWID` in a `query:` is refused too — alias it.

BC dates keep their calendar fields (Oracle `-0001-06-15` is `0001-06-15 BC` in
Parquet); dates before 1582-10-15 are not converted from Oracle's Julian calendar. A
keyset or incremental seek over a BC `DATE` or `TIMESTAMP` key binds the value as a timestamp
(the session formats have no year before 1), and a parallel keyset whose key range starts before year 1 reads in one range.

## Known limits

- The driver is itself a **beta**: Oracle has published no stable `oracledb` crate, so rivet pins
  its fork `rivet-oracledb =26.0.0-beta.7` exactly and moves it only after the Oracle live tests pass on the new
  version. It sits behind the `oracle` cargo feature, which is **on by default**.
- TLS verifies the server against the public CA bundle compiled into the driver
  (`webpki-roots`) only: no system trust store, no `tls.ca_file` (refused), no
  Oracle wallet.
- A `TIMESTAMP(7..9)` column, zoned or not, is delivered as text with all nine fraction digits whatever
  the year, with or without `--strict` (it used to be refused with `RIVET_TYPE_UNSAFE_MAPPING` until a
  `columns:` entry declared it). A `columns:` entry still picks another form: `timestamp_ns` keeps
  all nine digits as a native timestamp (range 1677-09-21..2262-04-11), `timestamp` reads microseconds.
  A change-data-capture export (snapshot and stream) takes the same declarations and
  delivers the same values as batch, an undeclared column included (the same nine-digit text): `timestamp_ns` and `timestamp_tz_ns` keep all nine
  digits, and `text` carries the batch text byte for byte (`SYYYY-MM-DDTHH24:MI:SS.FF6`,
  nine fraction digits when a value is finer than a microsecond; the stream used to print
  a space and a variable fraction). Such a column is also refused as an incremental cursor.
- An `INTERVAL DAY TO SECOND(7..9)` value with a fraction finer than a microsecond is delivered
  with nine fraction digits (`P1DT2H3M4.000000005S`); any other fraction has six, in
  batch and in a change stream.
- A `NUMBER` or `FLOAT` value of Oracle's infinity (what FLOAT arithmetic that overflows
  9.99E125 stores) is refused
  with `RIVET_SOURCE_VALUE_UNREPRESENTABLE` (exit 5) naming the column. Select
  `TO_CHAR(col) AS col` to export the server's own text (infinity prints as `~`).
- CDC (LogMiner) runs only as a bounded drain, to the SCN
  current at open; continuous CDC (`until_current: false`, `rivet cdc --stream`) is refused at config load
  (`RIVET_CONFIG_CDC_CONTINUOUS_UNSUPPORTED`), and an Oracle CDC export loads
  into ClickHouse and BigQuery (a Snowflake `load:` block is refused). Rows written by a direct-path insert
  (`INSERT /*+ APPEND */`) are delivered as inserts; into a `NOLOGGING` table the redo holds no rows and the run is refused.
  A statement that takes rows out of a captured table, or swaps others in, without row changes (a `TRUNCATE` of the table,
  a partition or a subpartition, also through `CASCADE` from a parent, or `TRUNCATE CLUSTER`; `DROP` or `EXCHANGE PARTITION`; `INCLUDING ROWS`;
  the table dropped, alone or with its cluster, or renamed away)
  is refused after the changes before it are delivered and checkpointed, and every
  re-run stops there until you [re-baseline](cdc-failure-modes.md#the-shape-of-every-recovery) the stream. It captures NUMBER, FLOAT, BINARY_FLOAT/DOUBLE, DATE, TIMESTAMP
  (every zone form), VARCHAR2/NVARCHAR2/CHAR/NCHAR, RAW, INTERVAL and ROWID columns and refuses a table
  with any other type by name (`UROWID` too: LogMiner returns no value for it).
- Tested against Oracle AI Database 26ai Free on every change, and against Oracle 21c XE by
  hand (2026-12-24: the live batch and CDC tests, loads into ClickHouse and BigQuery, and a CDC
  comparison with Debezium). 19c has no freely pullable image and is untested.
- A non-Unicode database character set is live-tested on one: a WE8ISO8859P1 PDB
  (national character set AL16UTF16). Latin-1 text in `VARCHAR2`/`CHAR`/`CLOB` and
  non-Latin text (Cyrillic, CJK, a supplementary character) in
  `NVARCHAR2`/`NCHAR`/`NCLOB` arrive byte-exact. Other single-byte and multi-byte
  character sets are untested.
- A CDC run refuses an `NVARCHAR2` or `NCHAR` value with half of a surrogate pair, which has no
  UTF-8 form (`RIVET_SOURCE_CDC_CELL_UNSUPPORTED`, exit 5, with the name of the column). The redo
  log keeps the old value, so correct it at the source, then
  [re-baseline](cdc-failure-modes.md#the-shape-of-every-recovery) the stream. An update that
  replaces a value broken before the stream began is delivered.
- In an `AL32UTF8` database a program can store bytes of another encoding in a `VARCHAR2` or `CHAR`.
  A CDC run refuses such a value in the same way, **but it can miss one among the last three
  characters of the text:** LogMiner takes the healthy characters after it for its missing bytes
  and leaves all of them out without a sign. Written in Windows-1252 bytes, "José" is delivered as
  `Jos`, "Peña" as `Pe` and "Señor" as `Se`. A batch export refuses every such value. This finds the rows at the source:
  `SELECT * FROM t WHERE UTL_I18N.VALIDATE_CHARACTER_ENCODING(c) > 0`.
- A table of exactly 1000 columns that has LOBs: the server-side empty-value flags
  would exceed Oracle's 1000-column select list, so zero-length LOBs read as NULL,
  with a warning. On 21c an export of such a table by `chunk_by_key` fails with
  ORA-01792.
- A `TIMESTAMP` key that holds year 0000 can repeat rows in a `chunk_by_key` export, which
  still ends with success. Oracle has no such year, but 21c stores it when an interval is added
  to a timestamp across 1 BC. The same dates in a `DATE` key are read right.
- Each chunk or page reads its own statement-level snapshot; there is no
  cross-chunk consistency.
