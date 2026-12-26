# Process rules: the defects behind them

The full story of every rule in docs/dev/process-rules.md, under the same heading. Open one when you need the case, the versions or the fix.

## Persisted progress records WHAT it is, not just its value

A stored resume point (incremental cursor, keyset high-water, CDC anchor) is saved
together with its identity (column / key / stream), and every reader refuses a mismatch
instead of comparing against it. `export_state` was keyed by export name only: a changed
`cursor_column` inherited the old column's value, and `visit_last_action_time > '3711169'`
matched nothing on MySQL — exit 0, zero rows, every run (field: Matomo on 0.25.0; fixed by
`export_state.cursor_column` + `StateStore::get_owned`). Process rule: the regression test
switches the identity WITHOUT a reset and must fail loudly
(`docs/mode-transition-matrix.yaml`, e.g. `incremental_cursor_change_mysql`, RED on the
0.25.0 binary via `RIVET_BIN_OVERRIDE`).

## An incremental load never replaces an existing warehouse table

A run with no cursor to resume from holds the WHOLE table (the first run after `mode: full`,
after `state reset`, on a lost state DB). Landing that snapshot with `LOAD DATA OVERWRITE`
looks harmless — the data is correct afterwards — but it destroys whatever the target held:
rows the source has since deleted vanish, and on a large table the switch silently rewrites
the whole thing. The rule the user set (2026-09-13, after seeing the first measurement):
**incremental may CREATE a table when the name is free, and may never overwrite one that
exists.** An existing `<table>` is RENAMED into `<table>__changes` first and the whole pass is
APPENDED to it; the current-state view dedups the overlap by key. The baseline/pass overlap is
at-least-once and is the accepted price. Live-proven by deleting a row at the source before
the switch: it must still be in the log afterwards (`bigquery_incremental_never_overwrites_an_
existing_table_and_adopts_it_as_the_log`), which an overwrite cannot satisfy. Process rule:
**any load path that can reach an OVERWRITE/REPLACE must first ask what is already at the
target, and a "the data ends up correct" argument is not a licence to replace it** — the
warehouse object may hold history the current extract cannot reproduce.

## A guard's own refusal must not become the evidence that lifts it

A refusal that is journaled through the same channel as a real failure turns into
permission on the next cycle. `rivet load` refused a foreign warehouse table ("no record of
rivet loading it"), `execute_load`'s catch-all recorded that stop as a `failed` load_run row,
and `has_load_attempt` counted any non-success row as ownership — so the scheduler's retry
resolved `Own` and OVERWROTE / adopted the table it had just refused, exit 0. The single-run
live test could not see it. Fix: a stop before any warehouse write is a typed
`load::Refused` (`before_write` / `refused`), journaled `refused`, and ownership counts only
rows that reached the write (`failed` / `success`). Process rule: **any guard whose decision
reads its own history (a ledger, a checkpoint, a marker file) needs a two-cycle test —
refuse, then run again — asserting the second cycle refuses for the same reason**; and every
new pre-write stop in a load driver goes through `before_write`, never a bare `bail!`.

## Code that reads operator or source text survives any text

Rivet does not validate the operator's SQL: the database is the judge of a query. But the
code that READS query, identifier or wire text (to recognise `SELECT * FROM t`, to find the
outer `FROM`, to decode a replication message) must hold for any text: it may answer "not
recognised", it may never panic. Two recognisers in `src/sql.rs` sliced a `&str` at a
computed byte offset (`s[i..i + 4]`, `s[..prefix.len()]`), so a query with one multi-byte
character crashed the run before it reached the database: exit 101, 0 files, on every run
(a chunked export with `'café'` in its query; any mode with a leading comment in Cyrillic).
Present from 0.16.0 / 0.18.0 through 0.31.0, found on 2026-10-11 by a mutation sweep, not
by a user report. It was the third fix of one class (the PostgreSQL `test_decoding` reader,
the MySQL DDL reader, `sql.rs`), and each time the test tables were ASCII only. Process
rule: **a string is never cut at a computed byte offset — a keyword is matched on bytes,
and a `&str` is cut only at an offset a `str` search returned or through a checked split
(`get`, `split_at_checked`); every function that reads query, identifier or wire text
ships with a property test over arbitrary UTF-8 and a row in `docs/fuzz-matrix.yaml`.**

## A scan over operator or source text reads it once

A reader of log, error, query or wire text may not start a new read at every byte. The URL
password scan in `src/redact.rs` did: at each letter it re-read the run of scheme characters
to its end, and at each `://` it re-read the text to the next whitespace, so a run of
256 KiB without whitespace took 18.6 s on every log line that held it (0.7 ms after the
fix). Present through 0.31.0, found on 2026-10-12 not by a slow run but by reading the code
under mutants whose tests HUNG: 13 of 14 timeouts of one mutation run sat in this function.
The keyword/value scan next to it already had a "hostile megabyte" test; the URL scan did
not. Process rule: **every function that scans text of unbounded length ships with a
megabyte test of each hostile shape under a watchdog thread, asserting the exact output
inside a time budget; and a cluster of mutation timeouts in one function is read as a
finding about its loops, not filed as "detected".** A rewrite of such a scan keeps the old
one as a test-only reference and compares the two on generated text.

## A result is laid out by what it returned, not by what an earlier statement described

A reader that describes a query and then runs it holds two answers taken at two moments, and
the table may change between them. The Oracle read indexed the cursor's columns by the count
its type probe had described (`result_columns`, `all[i]`): a column dropped in the few
milliseconds between the two statements gave a narrower result and `index out of bounds`,
exit 101, with `run_status` left `running` (0.30.0 and 0.31.0; seen on main CI on 2026-10-12
as one red run of a cell that passes by timing). The first red run of that cell was read as
a flake of the harness because the cell is a race by design; it was a product panic. Process
rule: **a count, an index or a type taken from one statement is checked against the result
of the next before it is used, and a mismatch is a coded error; and an exit 101 in a live
cell is a product defect until the panic line is read, whatever the cell races with.**


## A warehouse load is graded by the values a second client reads back

A load that prints `LOAD OK` with a matching row count says nothing about the values. The
Snowflake loader read each Parquet part without logical types, so a timestamp without a time
zone (PostgreSQL `timestamp`, MySQL `datetime`) was stored as its microsecond integer taken
for seconds: `2026-10-13 21:25:02.145628` landed as year 56785866, exit 0, on the released
0.24.2 (the same statements through 0.31.0). A `TIME` or a binary column failed the load, and
a destination `prefix` without a trailing `/` named files that did not exist. Found on
2026-10-13 by the first cells that read the warehouse back through a second client (DuckDB's
`snowflake` extension over ADBC) and compared every column with the source; the earlier
Snowflake cells read through `snow`, the loader's own tool, and compared counts and type
families. The read format also lived in a named object made by `CREATE FILE FORMAT IF NOT
EXISTS`, so whatever already had that name decided how every part was read. Process rule:
**every load target has a live cell that loads one row of each type the source can hold and
compares each value with the source through a client the loader does not use; a row count or
a type family is not a check of a value. A statement the loader depends on spells its options
itself and never trusts an object another statement may have created under the same name.**

## A fix for a race is proven by a cell that loses the race every time

A harness fix for a cell that goes red by timing is not proven by the cell going green again.
On #541 `beside_a_live_run_it_may_refuse` was added so that a run refused because a `state reset`
took its lease first is left ungraded; its wait loop polled the run with `Spawned::try_wait`, which
GRADES a run the moment it exits, so the refused run was graded before the new branch could skip
it. The fix changed nothing; #541's CI was green by timing, and main went red on the same cell
(`a_state_reset_beside_a_live_incremental_run_delivers_or_refuses_mssql`, 2026-10-14). 25 repeats
of the four cells on the live-stand machine stayed green on the broken code, so repetition was no proof either.
The proof was a cell that forces the losing order with the product's own sequence point (a first
run paused at `pg_after_snapshot_open` holds the lease, so the second is refused every time): red
3/3 on the old helper, green 3/3 on the fix. Process rule: **a fix for a timing-dependent red
ships with a cell that forces the losing interleaving through a test hook (`RIVET_TEST_PAUSE_AT`,
`RIVET_TEST_PANIC_AT`, a held lock), shown red on the code before the fix; "green on CI" and
"green N times in a row" are not proof of a race fix. And a helper that decides whether to grade
reads the process through a call that does not grade it.**

## A lock held through a file descriptor is released by an explicit unlock, never by close

An `flock` belongs to the open file description, and every process spawned on another thread
gets a copy of the descriptor table that lives until its `exec` closes the CLOEXEC entries. The
SQLite-state load lease (`crates/rivet-state/src/state/load_lease.rs`) was released only by dropping its `File`: a
lease dropped while a sibling thread was spawning a process stayed locked by the child's copy, and
the next take of the same lease in this process was refused as "another `rivet load` ... is
writing" (0.31.0; seen as a lib test failing about 1 run in 13, `an_append_refuses_a_foreign_view_
or_log_on_every_cycle_and_writes_nothing`, cycle 3 refused right after cycle 2 released; filed for
days as a harness flake). Fix: `Drop` calls `flock(LOCK_UN)` before the close. Proof: a test that
forks a child holding the descriptor, drops the lease and takes it again — red every time before
the fix. Process rule: **a lock or lease tied to a descriptor is released by an explicit unlock in
`Drop`; and a test that flakes on "busy / held / already locked" is read as a lock-release defect
until a forced-interleaving test says otherwise.**

## A choice the product makes from a catalog read is ordered by the product

A list a server catalog returns has no order unless the query asks for one, and "the first"
of such a list is a different element on every run. The MySQL keyset-key picker took the
first single-column unique NOT NULL key from `information_schema.STATISTICS` with no
`ORDER BY`; a table with unique `id` and `ext_id` and no primary key was paged on `id` by
one run and on `ext_id` by the next, so the run that resumed stored progress was refused by
the owner-mismatch guard (`RIVET_STATE_CURSOR_OWNER_MISMATCH`, exit 5) over an unchanged
table — seen on main CI 2026-10-14 as "one red cell of 720", in a PR that touched none of it
(the sibling PRs passed the same cell in the same hour). Fix: the shared seam
`keyset_keys_primary_first` orders every engine's list itself (primary key first, then by
name), RED-proven by a unit test that feeds the two orders and demands one answer. Process
rule: **anything the product selects from a catalog, a directory listing or a query without
`ORDER BY` is ordered by rivet before "the first" is taken, and that order lives in one shared
function with a unit test over permuted input; a live cell red "by timing" whose message names
two different identities for one stored thing is read as a non-deterministic pick, not a
flake.**

## A record of a run in progress is closed by whoever can prove the run dead

A run writes `running` at its start and only the run itself wrote the terminal status, so a run
that died (kill, OOM, a full state volume) stayed `running` in `run_status` and `export_metrics`
for good; only a chunk-checkpoint resume, which adopts the dead run's id, happened to close it.
The live sabotage cells all resumed, so every one of them passed with the rows never closed by
anything else (0.31.0; found 2026-10-14 from the state-volume-full open defects). Fix: the run that
takes the export's run lease stamps the export's earlier `running` rows `interrupted` in the same
transaction as its own start (`begin_run_under_lease`) — holding the lease is the proof no other run
is alive. Process rule: **every "in progress" record names who closes it when its owner dies, and
the cell that proves it uses a shape that resumes nothing (`mode: full`, a crash via
`RIVET_TEST_PANIC_AT`), so an adopting resume cannot close the rows on the fix's behalf.**

## A refusal that prints a remedy is raised through its coded seam

A stop that tells the operator what to do is a refusal, and a refusal has a code and exit 5,
or a scheduler reads it as a transient failure and retries it forever. The Oracle CDC log-gap
stop (`plan_logs`, crates/rivet-source-oracle/src/source/oracle/cdc.rs) printed the data-loss text and the whole
re-baseline recipe through a bare `anyhow::ensure!`: exit 1, no `RIVET_*` code, while the same
loss on PostgreSQL, MySQL and SQL Server went through `checkpoint_identity::log_gap` (0.31.0 and
earlier; found 2026-10-14 by the first walk cell that demanded the code, not by the text-only
cell that had asserted "LOST to this stream" for months). Process rule: **a refusal text that
names a remedy is raised through the typed refusal function of its class (`log_gap`,
`checkpoint_invalid`, `truncated`, `rivet_bail!` with a code), never a bare `ensure!`/`bail!`;
and a matrix cell that asserts a refusal asserts its CODE (`Refused::by_code`), because a cell
that matches the text alone cannot see the code missing.**
The same class again on 2026-10-14: a missing MongoDB collection was coded by `check` (the preflight's
`rivet_bail!`) and uncoded by `run` (the export built the same sentence and raised it with a bare
`anyhow::bail!`). **One refusal is built and raised by ONE function that every path calls; two paths
that each format the sentence will drift on the code.** And once more the same night: a missing bucket was
coded on `head` (a 404 asked the container probe) and raw on the write (opendal's `NotFound at write`);
every operation that can meet the condition calls the classifier, not only the one that met it first.

## A refusal is reached on every engine, not only where the query happens to run

A check that reads the result set only runs on an engine where the query succeeded. A `cursor_column`
spelled in another case than its column was refused `RIVET_CONFIG_CURSOR_COLUMN_CASE` by the sink's
schema check on MySQL and SQL Server, whose quoted identifiers match whatever their case; on
PostgreSQL and Oracle the same quoted name failed the incremental query before any schema reached the
sink, so the run exited 1 with a raw `42703` / `ORA-00904` and no code (0.31.0 and earlier; found
2026-10-14 by the by-hand CLI sweep, not by a cell: the code had no cell on any engine). Fix: a failed
incremental query reads the base query's columns (`type_mappings`) and raises the same refusal through
one shared function (`refuse_cursor_case_miss`). Process rule: **a refusal that a config mistake
triggers has a cell on every engine the mistake can be made on, asserting the code; and a check placed
after the query also runs on the query's failure path, because on some engine the mistake fails the
query first.**
The same shape on 2026-10-15: the guard against a fractional range-chunk key read the table's
catalog, so under `query:` (no catalog) it only warned and a `double precision` key lost 3 of 43 rows
with exit 0. **A guard that reads a catalog also runs where there is none, from the result type of
the query itself (`type_mappings`), and refuses only what that type proves unsafe.**

## A type boundary is written once and tested at both sides of it

Oracle's "integer key" test for range chunking stopped at `NUMBER(18,0)` in three hand-copied places
(introspection, preflight, `init`), one step short of `NUMBER(19)`, the type a 64-bit key usually has
on Oracle; so the common key was refused "not an integer-family column", exit 1 (open defect from
2026-10-06 through 0.31.0; the init unit test even pinned 19 as "number"). Fix: one constant
(`ORACLE_RANGE_INT_MAX_PRECISION`) drives all three, and the value that does not fit the wider type is
refused with a message naming the range. Process rule: **a type or size boundary lives in one named
constant that every reader uses, and its test covers the boundary type, the next one up, and a value
of the boundary type that does not fit the representation rivet converts it to.**

## A generated config names server objects the catalog holds, not a convention

`rivet init --mode cdc` on SQL Server wrote `capture_instance: <schema>_<table>`, the default name
`sp_cdc_enable_table` would give, without reading `cdc.change_tables`; a table enabled under another
instance name got a config that failed on its first run (open defect from the 2026-10-07 sweep
through 0.31.0). Fix: init reads the catalog (newest instance first, ordered by rivet) and falls back
to the convention only when the object does not exist yet, printing the statement that creates it.
Process rule: **every name `init` writes for an existing server object (slot, capture instance,
publication, schema) is read from the catalog; a cell creates the object under a non-default name
and requires the generated config to run.**

## A credential is masked before anything is cut from the text that holds it

`source_state_key` cut the userinfo (`user:pass@`) out of a URL first and masked keyword passwords
second; in SQL Server's keyword form `sqlserver://h;user=sa;password=p@<secret>;…` the `@` inside the
password read as the end of a userinfo, and the key stored beside every cursor kept the password's
tail (through 0.31.0; found 2026-10-15 only because a new state column made the keyword-credential
guard look at the key). Process rule: **a scrubber masks every credential form first and only then
parses the text, because a secret may hold any separator the parser cuts at; and every new persisted
column that holds a URL-derived value is added to the credential guard's sinks the day it lands.**

## A lock is keyed by exactly what it protects

#538 made every run take the export's run lease, keyed `chunk-run:<export>`, while the progress it
guards has been keyed by (export, source) since v30. On a shared PostgreSQL state, configs of one
export name reading different sources (the deployment the state docs describe) then refused each other
with `RIVET_STATE_RUN_IN_PROGRESS`; the first full gate after it had 142 red cells of this one cause
(2026-10-15). And the lease holder's cleanup (closing dead `running` rows) inherited the same too-wide
scope. Fix: the lease is keyed by export and source, and `run_status` records the source (v36) so the
cleanup touches only rows its lease covers. Process rule: **a lease, lock or cleanup is scoped by the
same key as the state it protects — never coarser (it serialises unrelated work), never finer (it
admits a race) — and its cell runs two holders that differ in only one part of the key.**

## Work planned from a value range is bounded by what the range can hold

A plan that steps through the span between a minimum and a maximum costs what the VALUES span, not
what the rows are. The BigQuery compaction of an hourly-partitioned base planned one MERGE job per
166 days from the buffer's earliest key to its latest, so one `9999-12-31` end-of-time sentinel (a
legal value) made 17,544 serial jobs for two changed rows (0.27.0 through 0.31.0; found 2026-10-15
by reading a mutation timeout in `plan_compact_merges` as a loop, not by a slow compaction). The
integer-range arm next to it already merged a value outside the partitioned range once; the time arm
had no such stop. Fix: the probe also reads the span inside BigQuery's partitioned days
(`PARTITIONED_DAYS`), each side outside is one window, and an unread inside span falls back to the
clamped span so no row is left out of every window. Process rule: **any loop that steps from a
min to a max taken from data is capped by what the destination can hold (its partition range, its
partition count), a value outside that range is handled as one bucket, and the unit test feeds the
sentinel values of the type (`9999-12-31`, `0001-01-01`, `i64::MAX`) and asserts the step count.
A fallback that narrows the work must never narrow what it covers.**

## A stop keeps stored progress only when the progress holds something

A refused MongoDB keyset run kept the resume anchor it had just claimed although no part was
recorded under it, so the remedy its own refusal printed (a full scan without `page_size`) was
refused `RIVET_STATE_INTERRUPTED_RUN_OWNER_MISMATCH` on every run (Sweep 14, 0.31.0). The first fix
released the anchor when the run that just ended had written no part, which would have let a run
refused BEFORE adopting an anchor with parts release that anchor: the refusal lifting itself. And the
oracle could not grade the remedy: DuckDB's mongo scanner casts every `_id` to its sampled type (`'zzz'`
read as 0, `3.5` as 3), so mixed-`_id` cells ran with `.no_oracle` (fixed 2026-10-15, #597). Process
rule: **whether stored progress survives a failure is decided by what the stored record holds (the
parts of the anchor's own run), never by the run that just ended; every remedy a refusal prints has a
cell that runs it right after the refusal, without a reset, and asserts it delivers; and an oracle
that reads through a type-inferring scanner checks the type count first, so a `.no_oracle` added
because "the scanner cannot read it" is an oracle defect to fix.**

## A pre-write stop is journaled where the ledger context is born

`rivet load` stops raised inside `prepare_load` (`RIVET_LOAD_SPLIT_GENERATIONS_MIXED`,
`LOAD_SOURCES_SHARED`, `LOAD_RUN_NOT_LOADABLE`, the ledger and reconcile stops) left no load_run
row at all: `execute_load` ran `prepare_load(..)?` before its first `record`, so `rivet state loads`
never showed them and the stop was one untyped wrapper away from `failed`. Beside it,
`load_type_reports` folded an unreadable state store into `RIVET_LOAD_SPEC_MISSING` with the remedy
"run `rivet run` first" (0.31.0; fixed 2026-10-15, #595). The brief said "journaled `failed`"; the
measurement said "journaled nothing". Process rule: **in a command with a per-table ledger, every
`?` between the ledger context's creation and the first warehouse write goes through `before_write`
and is recorded on `Err`; an audit for refusals journaled as `failed` also greps for stops
journaled as nothing; a backend fault is never folded into a "missing" refusal; and the wrong
status a defect report names is measured before the fix is written.**

## An empty source is a result, never a failure

The `chunk_by_days` planner read the NULL `min` of an empty table as an unreadable bound and stopped
the run, `RIVET_SOURCE_PROBE_UNREADABLE` exit 5, on every engine (0.2.0-beta.3 through 0.31.0);
the integer-range planner beside it exported zero rows with exit 0, and a unit test pinned the stop
as correct (fixed 2026-10-15, #598, one shared `read_key_span`). Process rule: **every planner probe
(min/max, count, boundary sample) has three answers: no row, a value, a value that cannot be read;
"no row" is decided by ONE shared function every planner path calls, never inferred from a NULL
aggregate at a call site. Every chunking, partitioning or paging strategy has a live cell over an
EMPTY table on each engine, comparing its exit, files, manifest and journal with a strategy known to
handle the empty case; a guard that fires on empty input is a defect until a test shows why
emptiness itself is unsafe.**

## A state-vs-destination check is argued by the read it costs

A stored incremental cursor moved past rows the destination never received was continued from:
exit 0, 41 of 43 rows (0.31.0; `corrupt_cursor_moved_forward`). Hand-edited state is out of scope
unless cheap to detect (owner, 2026-10-08), so the fix had to show its price: the run already probes
the prefix for `_SUCCESS` / `manifest.json` (`finalize.rs`), and the manifest's `cursor_high` is an
independent record of where delivery ended, so the check costs one HEAD + one GET and refuses
`RIVET_STATE_CURSOR_PAST_MANIFEST` (#600, 2026-10-15). Process rule: **before holding state to the
destination, name the probe the run already makes there and count the reads the check adds per
destination kind (local / s3 / gcs / azure / stdout) from the `Destination` impls, in a table in the
PR; a check that needs a listing or more than one object read is not cheap, and the cells become
accepted-limit rows that state the limit instead.**

## A failure collected from a worker keeps its type until the run decides its exit

Child processes carried their class across the process boundary through `PreclassifiedExit`; the
in-process workers did not: `FanIn::fail` stored a string, so a refusal met by one parallel keyset,
range-chunk or MongoDB worker exited `[RIVET_RUN_UNITS_FAILED]` 1, or 2 when a sibling's text read
as transient (a scheduler retried a refusal forever), while the same export with one worker exited
`[RIVET_SOURCE_VALUE_UNREPRESENTABLE]` 5 (0.31.0 and earlier; fixed 2026-10-16, #603). The
checkpointed chunk runners still write a failed chunk's error into `chunk_task` as text (open gap).
Process rule: **every place that collects failures from several units (threads, chunks, children,
exports) keeps each as a typed error and raises the most stop-worthy coded one through the one shared
ranking (`stop_rank`) under its aggregate message; a `format!("{e:#}")` into a `Vec<String>` is never
the record of a failure. Every runner that fans out has a cell where one worker refuses, compared
with the same export at `parallel: 1`.**

## A store's typed verdict decides a retry before any word of its text

The object-store classifier read the error TEXT for transient words, and Azurite answers a missing
container's 404 with a `keep-alive: timeout=5` header, so `timeout` made a persistent
`ContainerNotFound` retryable: each chunk retried 16 times, 9 min 21 s to exit 1 (through 0.31.0).
The ledger said "a missing container is not retryable" for days; the word that caused it was in a
response header nobody had printed. And the container probe answered once and was cached, so a
container removed after that answer was never asked about again (fixed 2026-10-16, #606: opendal's
own `is_temporary` / kind first, `RIVET_DEST_CONTAINER_NOT_FOUND` on every operation). Process rule:
**an error that carries a typed verdict (opendal `ErrorKind`, an SQLSTATE, an `io::ErrorKind`) is
classified by it before any text scan; before changing a string-matching classifier, print the exact
text the real producer hands it (one throwaway probe) — a known-red reason names a symptom, not the
input; and a cached "it exists" answer is re-asked by every operation that can meet its absence.**

## A dependency's panic is prevented before the call, never caught after it

`postgres::Config::connect` (postgres 0.19) builds its own tokio runtime and `unwrap`s it; under 8 open
files a PostgreSQL export panicked, exit 101, no `Error:` line, while every other driver took rivet's
runtime through `driver_runtime` (0.31.0 and earlier). `state::connect_pg` had wrapped the call in
`catch_unwind`, which a `panic = "abort"` release never runs; in a debug build it hid the crash, so
the PG-state cell read "fails loudly" and the first seeded recall was MISSED (fixed 2026-10-16, #607:
every product PostgreSQL client dials through `connect::postgres::connect_client`, which first builds
a probe runtime and maps its failure to `RIVET_SOURCE_RUNTIME_UNAVAILABLE`). Process rule: **a panic
inside a dependency is prevented before the call (a probe of the same resource, or an API that takes
rivet's runtime/handle), and every client of one driver is dialled by one function; `catch_unwind`
in `src/` is a defect in a `panic = "abort"` product, and a seed MISSED on a debug build while it
crashes a release build is read as a catch hiding it.**

## A refusal that guards one entry point guards every sibling that reads the same record

`rivet run --resume` refused a changed chunk plan (`RIVET_STATE_CHUNK_PLAN_CHANGED`), but `reconcile` and
`repair` read the same stored chunk run without that check: a repair after `chunk_column` was edited
re-read the stored windows on the new column and superseded parts, so the manifest listed 39 rows for 40
source ids (0.31.0 and earlier; P-21, fixed 2026-10-16, #618). Process rule: **a check that protects a
stored artifact (a chunk run, a claim, a manifest) lives in one function, and every command that reads
that artifact calls it; when a check is found inline in one command, grep every sibling command that
reads the same record, and the live cell drives each of them, including the paths that read a stale
input (`--report FILE`).**

## A change to where rivet writes is guarded at the upgrade, not only shimmed in the state

A relative `destination.path` resolved against the process's working directory while the state lived beside
the config, so a run from another directory continued the cursor and wrote elsewhere (P-27, through 0.31.0).
The fix anchored the path to the config's directory, and its compatibility shim let a stored `file://./out`
count as the anchored place, so an upgraded cron started from another directory moved its output silently
while the cursor continued: the same split, caused by the upgrade itself. #617's E2E caught it (repo configs
said `./dev/e2e/output` from the repo root); the first version of the PR was green on every cell it had added.
Fix (2026-10-17, #617): `RIVET_DEST_RELATIVE_PATH_MOVED`, exit 5, when the old place alone holds the export's
manifest. Process rule: **a change to where rivet reads or writes data has an upgrade cell (the previous
release writes, this binary runs from the place a scheduler would) and a refusal when the old place holds
the data and the new one does not; a shim that makes the state accept the old spelling is never the whole
answer, because it lets the cursor continue past data that moved.**

## A generated config is proven in the shape it is deployed in

The gate had the scenario "the config `init` writes runs as written" (`a_generated_cdc_config_drives_run_load_
compact_*`), in one convenient shape: one database per server, `init` and the run on the same state beside the
config, data compared but not the run summary. The Airflow provider's gate ran a production-shaped deployment (compose, the
config copied into `state_dir`, rivet state on PostgreSQL, a staging copy of the schema on the server) and found
three defects the gate's cells could not meet (2026-10-21, 0.32.1 and earlier): a MySQL CDC config `init` wrote
with bare table names was refused beside a same-named table in another database (#675; PostgreSQL schemas too);
`pk: auto` for a `query:` export read a key only `init`'s own state held, so a load under any other state stopped
`RIVET_LOAD_PRIMARY_KEY_MISSING` (#679); the first CDC load reported 0 rows and `<t>__changes` while the
baseline had landed in the base (#672). Process rule: **a scenario is not covered by one favourable shape. Every
cell that runs a generated config as written also runs it in the shapes it is deployed in: beside same-named
objects in another database or schema, under a different state than the one `init` wrote (`RIVET_STATE_URL`,
after `rivet state copy`, after the config is copied to another directory), and grades the run summary
(`per_table` rows / target / buffer) against what a second client reads in the warehouse. A generated config
carries every identity it needs; it never reads one back from a state the operator may not use.**

## A seed is graded by the bytes the server holds, not by the loader's exit

The gate streamed the MySQL seed (then `seeds/common/mysql.sql`, now `seeds/mysql.sql`) through the `mysql` client with its default latin1 character set, so
every non-ASCII literal was stored double-encoded (`'unicode: 日本語 🚀'` held as `756E69636F64653A20C3A6E28094...`
instead of `...E697A5E69CACE8AA9E20F09F9A80`). The seed exited 0, every cell read what rivet read from the same
mangled source, and the self-blessed golden `duckdb_type_matrix.json` row `/mysql/rivet_type_matrix__csv/3/note_nullable`
held the mojibake as the expected value (found 2026-11-03). The only oracle for a seed is the server, and the
only expected value is the seed text. Fix (2026-11-03): one `mysql_client` helper sets `utf8mb4` for every harness
call site, an AST lint over `dev/**/*.py` refuses a hand-spelled `mysql -u` argv, and `seed_engine` appends a
read-back (hex of the stored bytes of the seed's non-ASCII literals plus a canary) to the seed's own client stream
on postgres, mysql, mssql and oracle; a mismatch is a seed error for that engine and version, never a cell FAIL.
Process rule: **a seed is graded by the bytes the server holds, compared with the seed file's text, through the
same client session that loaded it. A loader's exit code, a row count, or a golden blessed from the loaded data
never grades a seed, and a golden is checked against the source text before it is blessed.**

## A function does one thing, and the function-length ledger only shrinks

`src/` accumulated 59 functions over 150 lines (run_chunked_parallel_checkpoint 451, run_pool 448, run_keyset_parallel 428,
apply_m8_resume_decisions 353, ...) because every behavioural fix added lines and nothing guarded shape; the process
rules above all guard behaviour. Ratchet (2026-11-13, PR #999): `tests/offline/sprawl_ratchets.rs` holds `LONG_FUNCTIONS`
(`file::fn#occurrence` -> current length); a long function growing, a new function over 150, or a row that can be lowered
or deleted fails the test; `RIVET_PRINT_LONG_FUNCTIONS=1` regenerates rows. Process rule: **write a new function at 120
lines or fewer, one responsibility each (SOLID: split by reason to change, depend on a narrow trait or struct, not on a
bundle of handles); never fix a defect by growing a ledgered function, extract the phase you touch first. A split is
behaviour-preserving: characterization test first, output byte-identical, and the ledger row lowered or deleted in the
same PR. Refactors go one PR per module, not per function.**

## A source read the product adds is seen in a statement census against the previous release

Every PostgreSQL CDC session open grew from one `pg_type` scan (v0.33.0) to several (#1145, narrowed by #1214):
`perf[postgres/cdc]` rose +29% and passed on the `prev x 1.25 + 200` slack, only `cdc-20-tables` went red (found
2026-12-04 by the release gate, bisected the same day). Volume counters are coarse (PostgreSQL database-wide, MySQL and
Mongo from rivet's own report, Oracle not measured), so a new catalog query hides inside the tolerance. Fix in flight
(2026-12-04): one catalog read per session open; the census itself is 0.34.1 scope. Process rule: **a statement rivet
adds to a source is caught by comparing, per engine and perf path, the statements the server received from rivet in one
run (shape and count) with the previous release; a new statement or more repeats is red unless a ledger row names it
with a dated reason. A volume tolerance never grades a new read.**
