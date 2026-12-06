# Statement truth

A statement reader is graded against what the server did with the same bytes, not against what a
test author thought the server does. Each engine has a stand (servers that run the statements), a
generator (sends them and records what changed) and a fixture (the recording, committed). An offline
Rust test replays every recorded statement through the reader and compares the two verdicts.

MySQL is the first engine: the binlog reader's QUERY-event verdict (`src/source/mysql/cdc.rs`).
Another engine adds a `dev/pytools/statement_truth_<engine>.py` module, a fixture directory and an
adapter next to its reader, and one row in the `ENGINES` table of `dev/pytools/statement_truth.py` (its `--self-test` fails on a row without a module or a fixture); `src/source/statement_truth.rs` does not change.

## The stand

```sh
make statement-truth-up      # starts the three servers, applies the SQL seed, waits until healthy
make statement-truth-down    # removes those three containers only
```

| service | server | `lower_case_table_names` | port |
| --- | --- | --- | --- |
| `mysql-stmt-80` | MySQL 8.0 | 0 | 3331 |
| `mysql-stmt-84` | MySQL 8.4 | 0 | 3332 |
| `mysql-stmt-84-lctn1` | MySQL 8.4 | 1 | 3333 |

Profile `mysql-stmt`; data on tmpfs, a 48 MB buffer pool, binlog `ROW`, `root` with no password on
127.0.0.1. The seed is plain SQL under `dev/stmt_truth/mysql/seed/`, run by the image's init scripts
(`mysql < file.sql` re-applies it: `python3 dev/pytools/statement_truth.py mysql seed`). It holds
one database per client charset family, each with a captured table, an uncaptured table and tables
named in that charset, plus two databases whose own names are not ASCII, and the accounts the
privilege cases use. The rows come from a recursive CTE over the row number. The seed files carry
non-ASCII identifiers on purpose.

## Regenerating and checking

```sh
make statement-truth-generate   # rewrites dev/fixtures/statement_truth/mysql/<server>.jsonl.gz
make statement-truth-check      # regenerates and diffs; exit 1 on any difference
```

`generate` and `check` take `--server NAME` (repeatable) to run one server. `--subset A|B|C|D|E` (any
combination) runs a slice of the corpus and prints its size and speed without touching a fixture;
`--dump PATH` writes the slice for inspection. `check` prints the removed, added and changed rows;
a server patch release that changes only its version string is reported, not failed.

A fixture holds 38,733 rows (322 KB gzipped) per server. The stand is up in about ten seconds
with the images present; the three servers regenerate side by side in about 18 minutes, which `check`
repeats. The password hash a `CREATE USER` or `ALTER USER` event logs is replaced by `<hash>` because it
carries a random salt; nothing else in a regeneration varies.

What is sent, per server:

- A: every collation id the server lists as a client charset (the ones it refuses are recorded in
  the header), against ASCII and native-named tables.
- B: every control byte and every byte 0x80-0xFF in five positions of a statement, once per client
  charset.
- C: every operation (TRUNCATE, DROP, RENAME TABLE, ALTER RENAME TABLE/COLUMN, CHANGE, GRANT,
  REVOKE, FLUSH PRIVILEGES, benign DDL and DML on captured and uncaptured tables, with non-ASCII
  names, literals and comments) at 18 positions (direct, after `-- `, `#`, inside `/* */`, in
  version comments of 5 and 6 digits, spelled with quotes and qualifiers), under `ANSI_QUOTES` and
  `NO_BACKSLASH_ESCAPES` on and off.
- D: gadgets from reviews of the reader. A control byte after `--` inside a multi-table `DELETE` or
  `UPDATE` (statement format) and inside mixed `CHANGE` / `RENAME COLUMN` specs that hide a real
  rename behind a `/*` in a line comment, in utf8mb4 and latin1, under three sql_modes. A blank byte
  (probed on the server per client charset, `SELECT<byte>1000`) after `--` and between `CHANGE`
  and the column, for every collation. Tables whose names only differ from a captured one by a
  non-ASCII suffix (`client` captured, `client` plus an accented letter not), renamed, altered,
  dropped, truncated and written, in utf8mb4, latin1, cp1250 and cp1251.
  Fold near-names: under `lower_case_table_names=1` the server lowers a table name through the utf8mb3
  general_ci table, so a character outside ASCII can resolve to a captured table (`U+212A` KELVIN SIGN
  to `k`, `U+0130` to `i`). The set is read off the server at generation (every BMP code point whose
  `LOWER(CONVERT(CHAR(i USING ucs2) USING utf8mb3))` is one of `[a-z0-9_]`) and recorded in the header
  as `folds`; seed `26_st_fold.sql` holds the captured `st_fold.kinds` and an uncaptured `st_fold.tmp`.
  For every client charset that can encode the character, each fold spelling of `kinds` is sent as
  TRUNCATE, DROP, RENAME TABLE, ALTER RENAME, RENAME COLUMN, CHANGE, a column swap, a swap-in of
  `tmp` over the captured name, and INSERT, UPDATE and DELETE in statement format; a write after a
  swap-in is sent on the same connection as the `RENAME TABLE kinds TO kinds_old, tmp TO kinds` that
  precedes it. The row says which table the server touched, so a spelling that does not fold (lctn0)
  is owed no refusal and one that does (lctn1) is. The client charsets that can encode a fold character
  are utf8mb3, utf8mb4, binary, gb18030, ujis, eucjpms and latin5 (`U+0130` only in the last three).
  The server logs a `DROP TABLE` already spelled with the stored name, so a near-name DROP reaches the
  log as the captured name; the other operations are logged as sent.

- E: partition operations and database drops. Seed `27_st_part.sql` holds `st_part.kinds` (captured, RANGE-partitioned), `swap`, `plain` and `other` (an uncaptured partitioned table), and the databases `st_dropdb` (holds a captured table) and `st_dropother`. Sent in four name spellings and two client collations: `TRUNCATE PARTITION` (one, ALL), `DROP PARTITION` (one, two), `EXCHANGE PARTITION` with a partitioned table, a plain table and `WITHOUT VALIDATION`, `REORGANIZE`, `REBUILD`, `OPTIMIZE` and `ANALYZE PARTITION`, the same on the uncaptured table, a literal that spells one, and the fold spellings of `kinds` for the first three. `DROP DATABASE` and `DROP SCHEMA` of the captured database in seven spellings, of another database, `IF EXISTS` of a missing one, and a literal. A row whose server effect is a loss of rows without a row event and a definition change is classed `data_change`; the reader owes it a stop.

The verdict of a row is read off the server: the `Com_*` counters of the statement, the table
fingerprints before and after, and the bytes the binlog logged. A row is
`{engine, id, case, errno, kind, touched, src, cs, conn, mode, db, sql (hex), expect}`; `src` says
whether `sql` is the logged event or, when the server logged nothing, the bytes sent.

## The replay test

`src/source/statement_truth.rs` loads every fixture of an engine, replays each row through the adapter's
reader and sorts each disagreement: `missed` (the server changed what the reader captures and the
reader passed it), `over` (the reader refused a statement that touched nothing it captures) and `wrong`
(both refused, differently). An adapter is a function from a row to a class; the MySQL one is
`src/source/mysql/statement_truth.rs`. A row the server did not log never reaches a reader and is not graded.

The MySQL adapter calls the binlog reader's own `query_refusal` and `statement_frame`, the way the event loop does, twice:

- Without `columns_from: grants`: the TRUNCATE, DROP TABLE, DROP DATABASE, partition-data-change and statement-format write readers decide, with the exact server fold under `lower_case_table_names` != 0. A rename or a privilege change is not read without the policy, so it is not owed a stop.
- Under the policy: a statement is caught when `query_refusal` refuses it, or, for a privilege row, when `statement_frame` marks a grants re-read. A refusal of a statement that changes nothing is an over-stop. A separate test fails on any ASCII statement owed a stop that passes. The reader lets a refusal that is only a mention of a captured table wait for the catalog compare (the table id and the readable columns against the checkpoint's record) only when `mention_may_wait` reads the statement's leading words, past the comments the server does not run and with no executable comment, as an `ALTER TABLE` whose every specification keeps stored values, `CREATE` or `DROP INDEX`, `GRANT`, `REVOKE`, `CREATE`, `ALTER` or `DROP USER`, `CREATE` or `DROP ROLE`, or `ANALYZE` or `OPTIMIZE TABLE`, and continues when the catalog is unchanged; every other mention stops at once, as in 0.34.0. The replay grades the seam, not the catalog, so an over-stop row is a statement the reader stops at unless that compare finds nothing changed, and a row owed `statement_write`, `data_change` or `truncate` that only such a waiting mention answers is graded as passed (missed), since the compare sees a table whose rows changed without a row event as unchanged. A third test fails if any refusal other than a mention would wait for the compare (`defers_to_catalog`), or if a row owed one of those three classes would wait, with no ledger entry. A fifth test replays a dated ledger of statements that name a captured table but reach only a mention (`MENTION_LEDGER`, in the adapter) through `query_refusal` and `catalog_deferral`, with and without the case fold: a multi-table `UPDATE` or `DELETE`, `WITH ... UPDATE` or `DELETE`, `/*!080000 UPDATE ... */`, `INSERT` or `REPLACE ... SELECT` into a view of the table, `CALL`, `DO`, `SET`, `HANDLER`, `CREATE TABLE ... LIKE`, an `ALTER TABLE` of another table that drops a column, and any statement with an executable comment must stop at once; the index, privilege, account and statistics statements above must wait. A fourth test replays a dated ledger of `ALTER TABLE` statements on a captured table (`COLUMN_VALUE_LEDGER`, in the adapter) through `query_refusal` and `catalog_deferral` under the policy, with and without the case fold: every statement that may erase or rewrite a stored value with no row event (`DROP [COLUMN]`, a drop and re-add in one statement or as the first of two, `CHANGE`, `MODIFY`, `CONVERT TO`, `DISCARD` or `IMPORT TABLESPACE`, a table option, one after `COMMENT` with no comma included, a foreign key added with `ON DELETE CASCADE`, `ON UPDATE CASCADE` or `ON DELETE SET NULL`, a column declared with `REFERENCES`, `ADD CONSTRAINT`, `ADD CHECK`, `ADD PRIMARY KEY`, `ADD PARTITION`, `ADD (...)`, an `ADD` the reader cannot place, a drop inside an executable or six-digit version comment, an unterminated quote) must stop at once as `ColumnChange`, and every one that keeps them (`ADD INDEX`, `KEY`, `UNIQUE`, `FULLTEXT` or `SPATIAL`, `ADD [COLUMN] name type` with no `FOREIGN` or `REFERENCES` word, also with a default expression or `STORED`, a backticked column named `references`, an index, key or constraint drop or rename, a column default or visibility, `ALGORITHM=`, `LOCK=`, `FORCE`, a lone `COMMENT`, a drop inside a quote or a plain comment) must wait for the compare. The corpus fixtures hold no `DROP COLUMN` row, so this ledger is the only replay of it; a drop the seam cannot read is left to the catalog compare (each readable column's instant mark and the table's `TOTAL_ROW_VERSIONS`), which `src/source/mysql/table_print.rs` tests. A sixth test replays a dated ledger of statements with the client collation id of their QUERY event (`CHARSET_LEDGER`, in the adapter) under the policy: a statement with a byte above 0x7F waits only when its collation names utf8mb3, utf8mb4 or ascii; under any other collation (gbk 28/87, sjis 13, big5 1, cp932 95, gb18030 248, euckr 19, latin1 8, latin2 9, cp852 40, cp1251 51, ujis 12, an absent or unknown id) it stops at once, the reviewer's `COMMENT '<E4 B8 AD>\', ADD CONSTRAINT ... FOREIGN KEY ... ON DELETE CASCADE, ... COMMENT '#'` and `ADD CONSTRAINT<A0>f FOREIGN<A0>KEY ... ON DELETE CASCADE` (0xFF under cp852) included, since gbk and its kin can hide an ASCII byte inside a multibyte character and latin1, latin2, latin5, latin7, cp1250, armscii8, dec8, geostd8, greek and hebrew read 0xA0 as a space (cp852, cp866 and keybcs2 read 0xFF), measured with `SELECT 1<b>+<b>2` and the foreign key on 8.0.46 and 8.4.13; the reviewer's bytes under utf8mb4 (255, 45) wait, since there they are one `ADD INDEX` with a long comment; under utf8mb3 and utf8mb4 every non-ASCII character, a Unicode space included, is part of a word to the server and to the lexer (measured on 8.0.46 and 8.4.13 with `SELECT 1 AS a<c>b` for U+0085, U+00A0, U+2000, U+2028, U+3000, U+FEFF and U+200B: between two keywords the server refuses the statement, and `ALTER TABLE t RENAME INDEX<U+00A0>x` renames `t` to `index x`), so an `ALTER TABLE` specification with such a word outside quotes stops: the latin1 foreign key sent under utf8mb4 or utf8mb3, the one spaced with U+00A0, and `ADD COLUMN <é> INT` (an over-stop); the variant with no backslash stops for the `FOREIGN` word the lexer sees; an all-ASCII statement under gbk, cp932, latin1, latin2, cp852 or cp1251 waits (and the all-ASCII foreign key stops for its `FOREIGN` word), and one under swe7 (10, 82) or with no collation stops, since swe7 reads `[ ] ^ { } ~` as letters (measured with `SET NAMES <cs>; SELECT 1 AS a<b>b` for every client character set and every ASCII punctuation byte on both servers: no other client character set reads one as a letter). The `RENAME INDEX`, `KEY` or `COLUMN` rows (`RENAME INDEX<U+00A0>x`, `RENAME KEY<U+3000>x`, `RENAME KEY[x` under swe7 and with no collation, `RENAME INDEX i TO j junk`, a name of digits only) stop, and `RENAME INDEX i TO j`, a trailing semicolon, `` RENAME KEY `i x` TO `j` `` and two plain renames in one statement wait. The allow-lists (`UTF8_OR_ASCII_COLLATIONS` and `ASCII_AS_ASCII_COLLATIONS`, in `src/source/mysql/statement.rs`) are every collation id of `information_schema.COLLATIONS` on both servers whose character set is utf8mb3, utf8mb4 or ascii, and every one but swe7's. Without the policy the reader of `TRUNCATE`, `DROP`, partition statements and statement-format writes keeps the high-byte blind spot of 0.34.1 under the single-byte character sets (existing behaviour, unchanged). A seventh test (`RENAME_CHARSET_LEDGER`) replays renames under `cdc.on_table_rename: fail` without the policy: an `ALTER`, or a statement holding the letters `rename` in any case, that names the captured table with a byte above 0x7F must stop unless its collation names utf8mb3, utf8mb4 or ascii, the hidden `RENAME TO` under gbk, a cut-over with a trailing comment, and `RENAME<A0>TABLE`, `ALTER TABLE ... RENAME<A0>TO` and a leading 0xA0 under latin1, latin2 and cp1251 (0xFF under cp852) included; the same statements under utf8mb4 or all-ASCII read as before (an all-ASCII rename of the captured table stops as a rename), and `RENAME<C2 A0>TABLE` under utf8mb4, one word the server refuses, reads on. Under utf8mb4 `RENAME INDEX<U+00A0>x`, `RENAME KEY<U+3000>x` and `RENAME COLUMN<U+00A0>x` are a rename of the captured table to one name and stop; all-ASCII `RENAME KEY[x` under swe7 (10, 82) or with no collation stops, as does `RENAME INDEX i TO j` under swe7; an `ALTER TABLE` of the captured table stops at a `RENAME INDEX`, `KEY` or `COLUMN` that is not exactly `RENAME <kind> <name> TO <name>` with plain ASCII or quoted names (`RENAME INDEX i TO j junk`, `RENAME KEY i`, a name of digits only, a trailing word after a comma), and `RENAME INDEX i TO j`, `RENAME COLUMN a TO b`, `` RENAME KEY `i x` TO `j` `` and a trailing semicolon read on, as do the same shapes on a table that is not captured. The live cells `a_rename_glued_to_its_new_name_by_a_unicode_space_stops_the_stream_when_renames_stop_mysql`, `a_rename_glued_to_its_new_name_by_a_swe7_letter_stops_the_stream_when_renames_stop_mysql` and `an_index_renamed_by_plain_names_leaves_the_stream_running_when_renames_stop_mysql` (in `tests/live/live_cdc_mysql_statement_seam.rs`) run the first two and the plain renames against the server. An eighth test (`RENAME_VERSION_COMMENT_LEDGER`) replays, under the same rule and utf8mb4, statements with an executable comment: `ALTER TABLE /*!080000 kinds */ RENAME TO kinds_old`, `/*!080000 RENAME TABLE kinds TO kinds_old, other TO kinds */`, the five-digit `/*!80000 RENAME TABLE kinds TO x */` and `ALTER TABLE kinds /*!80000 RENAME TO x */`, and a mysqldump `/*!40000 ALTER TABLE kinds DISABLE KEYS */` must stop, since 8.4.13 runs a six-digit version comment and logs it as sent while the lexer reads five digits; the same statements on a table that is not captured, `RENAME INDEX i TO j` with no executable comment, a `/*!` inside a quote and one inside a plain comment read on. A ninth test replays every corpus row the server owes a table rename (`rename_table`) through `query_refusal` under `cdc.on_table_rename: fail` without the policy, with the corpus's captured tables, and fails on any that reads on outside its own ledger (`LEDGER_RENAMES_STOP`, holding only the unreachable `coll.*_native` rows); before the executable-comment rule the 16 `C.pos.*.ver6.*` rename rows of each 8.4.13 fixture read on there. The live cells `a_rename_inside_a_six_digit_version_comment_stops_the_stream_when_renames_stop_mysql` (8.4 only; it skips on another stand) and `a_rename_inside_a_five_digit_version_comment_stops_the_stream_when_renames_stop_mysql` run the first two and the five-digit rename against the server.

Every disagreement must be in the adapter's ledger with a row count and a dated reason. The ledger equals the replay exactly: an entry that covers more rows, fewer rows or none fails the test, so the ledger shrinks when the reader is fixed and a partial fix cannot leave room for a later regression. The `coll.*_native` rows touch non-ASCII table names; `validate_table_ident` allows only `[A-Za-z0-9_.]`, so rivet cannot capture such a table and the rows are unreachable today. A missing
fixture directory, a fixture that lost rows and a stand of another size fail the test; none skips.
