# Process rules learned from defects

One rule per heading, P1 to P31 in file order; a new rule is appended at the end. `dev/pytools/hunt.py`, `fix.py` and `seams.py` read the headings, so a heading is never reworded. The defect behind each rule is in docs/dev/process-rules-history.md under the same heading.

## Persisted progress records WHAT it is, not just its value

A stored resume point (incremental cursor, keyset high-water, CDC anchor) is saved together with its identity (column / key / stream), and every reader refuses a mismatch instead of comparing against it. The regression test switches the identity WITHOUT a reset and must fail loudly.

## An incremental load never replaces an existing warehouse table

Incremental may CREATE a table when the name is free, and may never overwrite one that exists. Any load path that can reach an OVERWRITE/REPLACE must first ask what is already at the target, and a "the data ends up correct" argument is not a licence to replace it.

## A guard's own refusal must not become the evidence that lifts it

Any guard whose decision reads its own history (a ledger, a checkpoint, a marker file) needs a two-cycle test — refuse, then run again — asserting the second cycle refuses for the same reason. Every new pre-write stop in a load driver goes through `before_write`, never a bare `bail!`.

## Code that reads operator or source text survives any text

A string is never cut at a computed byte offset — a keyword is matched on bytes, and a `&str` is cut only at an offset a `str` search returned or through a checked split (`get`, `split_at_checked`); every function that reads query, identifier or wire text ships with a property test over arbitrary UTF-8 and a row in `docs/fuzz-matrix.yaml`.

## A scan over operator or source text reads it once

Every function that scans text of unbounded length ships with a megabyte test of each hostile shape under a watchdog thread, asserting the exact output inside a time budget; and a cluster of mutation timeouts in one function is read as a finding about its loops, not filed as "detected".

## A result is laid out by what it returned, not by what an earlier statement described

A count, an index or a type taken from one statement is checked against the result of the next before it is used, and a mismatch is a coded error; and an exit 101 in a live cell is a product defect until the panic line is read, whatever the cell races with.

## A warehouse load is graded by the values a second client reads back

Every load target has a live cell that loads one row of each type the source can hold and compares each value with the source through a client the loader does not use; a row count or a type family is not a check of a value. A statement the loader depends on spells its options itself and never trusts an object another statement may have created under the same name.

## A fix for a race is proven by a cell that loses the race every time

A fix for a timing-dependent red ships with a cell that forces the losing interleaving through a test hook (`RIVET_TEST_PAUSE_AT`, `RIVET_TEST_PANIC_AT`, a held lock), shown red on the code before the fix; "green on CI" and "green N times in a row" are not proof of a race fix. And a helper that decides whether to grade reads the process through a call that does not grade it.

## A lock held through a file descriptor is released by an explicit unlock, never by close

A lock or lease tied to a descriptor is released by an explicit unlock in `Drop`; and a test that flakes on "busy / held / already locked" is read as a lock-release defect until a forced-interleaving test says otherwise.

## A choice the product makes from a catalog read is ordered by the product

Anything the product selects from a catalog, a directory listing or a query without `ORDER BY` is ordered by rivet before "the first" is taken, and that order lives in one shared function with a unit test over permuted input; a live cell red "by timing" whose message names two different identities for one stored thing is read as a non-deterministic pick, not a flake.

## A record of a run in progress is closed by whoever can prove the run dead

Every "in progress" record names who closes it when its owner dies, and the cell that proves it uses a shape that resumes nothing (`mode: full`, a crash via `RIVET_TEST_PANIC_AT`), so an adopting resume cannot close the rows on the fix's behalf.

## A refusal that prints a remedy is raised through its coded seam

A refusal text that names a remedy is raised through the typed refusal function of its class (`log_gap`, `checkpoint_invalid`, `truncated`, `rivet_bail!` with a code), never a bare `ensure!`/`bail!`; and a matrix cell that asserts a refusal asserts its CODE (`Refused::by_code`), because a cell that matches the text alone cannot see the code missing. One refusal is built and raised by ONE function that every path calls; two paths that each format the sentence will drift on the code. Every operation that can meet the condition calls the classifier, not only the one that met it first.

## A refusal is reached on every engine, not only where the query happens to run

A refusal that a config mistake triggers has a cell on every engine the mistake can be made on, asserting the code; and a check placed after the query also runs on the query's failure path, because on some engine the mistake fails the query first. A guard that reads a catalog also runs where there is none, from the result type of the query itself (`type_mappings`), and refuses only what that type proves unsafe.

## A type boundary is written once and tested at both sides of it

A type or size boundary lives in one named constant that every reader uses, and its test covers the boundary type, the next one up, and a value of the boundary type that does not fit the representation rivet converts it to.

## A generated config names server objects the catalog holds, not a convention

Every name `init` writes for an existing server object (slot, capture instance, publication, schema) is read from the catalog; a cell creates the object under a non-default name and requires the generated config to run.

## A credential is masked before anything is cut from the text that holds it

A scrubber masks every credential form first and only then parses the text, because a secret may hold any separator the parser cuts at; and every new persisted column that holds a URL-derived value is added to the credential guard's sinks the day it lands.

## A lock is keyed by exactly what it protects

A lease, lock or cleanup is scoped by the same key as the state it protects — never coarser (it serialises unrelated work), never finer (it admits a race) — and its cell runs two holders that differ in only one part of the key.

## Work planned from a value range is bounded by what the range can hold

Any loop that steps from a min to a max taken from data is capped by what the destination can hold (its partition range, its partition count), a value outside that range is handled as one bucket, and the unit test feeds the sentinel values of the type (`9999-12-31`, `0001-01-01`, `i64::MAX`) and asserts the step count. A fallback that narrows the work must never narrow what it covers.

## A stop keeps stored progress only when the progress holds something

Whether stored progress survives a failure is decided by what the stored record holds (the parts of the anchor's own run), never by the run that just ended; every remedy a refusal prints has a cell that runs it right after the refusal, without a reset, and asserts it delivers; and an oracle that reads through a type-inferring scanner checks the type count first, so a `.no_oracle` added because "the scanner cannot read it" is an oracle defect to fix.

## A pre-write stop is journaled where the ledger context is born

In a command with a per-table ledger, every `?` between the ledger context's creation and the first warehouse write goes through `before_write` and is recorded on `Err`; an audit for refusals journaled as `failed` also greps for stops journaled as nothing; a backend fault is never folded into a "missing" refusal; and the wrong status a defect report names is measured before the fix is written.

## An empty source is a result, never a failure

Every planner probe (min/max, count, boundary sample) has three answers: no row, a value, a value that cannot be read; "no row" is decided by ONE shared function every planner path calls, never inferred from a NULL aggregate at a call site. Every chunking, partitioning or paging strategy has a live cell over an EMPTY table on each engine, comparing its exit, files, manifest and journal with a strategy known to handle the empty case; a guard that fires on empty input is a defect until a test shows why emptiness itself is unsafe.

## A state-vs-destination check is argued by the read it costs

Before holding state to the destination, name the probe the run already makes there and count the reads the check adds per destination kind (local / s3 / gcs / azure / stdout) from the `Destination` impls, in a table in the PR; a check that needs a listing or more than one object read is not cheap, and the cells become accepted-limit rows that state the limit instead.

## A failure collected from a worker keeps its type until the run decides its exit

Every place that collects failures from several units (threads, chunks, children, exports) keeps each as a typed error and raises the most stop-worthy coded one through the one shared ranking (`stop_rank`) under its aggregate message; a `format!("{e:#}")` into a `Vec<String>` is never the record of a failure. Every runner that fans out has a cell where one worker refuses, compared with the same export at `parallel: 1`.

## A store's typed verdict decides a retry before any word of its text

An error that carries a typed verdict (opendal `ErrorKind`, an SQLSTATE, an `io::ErrorKind`) is classified by it before any text scan; before changing a string-matching classifier, print the exact text the real producer hands it (one throwaway probe) — a known-red reason names a symptom, not the input; and a cached "it exists" answer is re-asked by every operation that can meet its absence.

## A dependency's panic is prevented before the call, never caught after it

A panic inside a dependency is prevented before the call (a probe of the same resource, or an API that takes rivet's runtime/handle), and every client of one driver is dialled by one function; `catch_unwind` in `src/` is a defect in a `panic = "abort"` product, and a seed MISSED on a debug build while it crashes a release build is read as a catch hiding it.

## A refusal that guards one entry point guards every sibling that reads the same record

A check that protects a stored artifact (a chunk run, a claim, a manifest) lives in one function, and every command that reads that artifact calls it; when a check is found inline in one command, grep every sibling command that reads the same record, and the live cell drives each of them, including the paths that read a stale input (`--report FILE`).

## A change to where rivet writes is guarded at the upgrade, not only shimmed in the state

A change to where rivet reads or writes data has an upgrade cell (the previous release writes, this binary runs from the place a scheduler would) and a refusal when the old place holds the data and the new one does not; a shim that makes the state accept the old spelling is never the whole answer, because it lets the cursor continue past data that moved.

## A generated config is proven in the shape it is deployed in

A scenario is not covered by one favourable shape. Every cell that runs a generated config as written also runs it in the shapes it is deployed in: beside same-named objects in another database or schema, under a different state than the one `init` wrote (`RIVET_STATE_URL`, after `rivet state copy`, after the config is copied to another directory), and grades the run summary (`per_table` rows / target / buffer) against what a second client reads in the warehouse. A generated config carries every identity it needs; it never reads one back from a state the operator may not use.

## A seed is graded by the bytes the server holds, not by the loader's exit

A seed is graded by the bytes the server holds, compared with the seed file's text, through the same client session that loaded it. A loader's exit code, a row count, or a golden blessed from the loaded data never grades a seed, and a golden is checked against the source text before it is blessed.

## A function does one thing, and none is longer than the limit

Write a new function at 100 lines or fewer, one responsibility each (SOLID: split by reason to change, depend on a narrow trait or struct, not on a bundle of handles); never fix a defect by growing a long function, extract the phase you touch first. A split is behaviour-preserving: characterization test first, output byte-identical. `tests/offline/sprawl_ratchets.rs` refuses a product function over the limit, with no exceptions. The ast-grep rule `function-takes-ten-arguments` refuses a function with more than ten arguments, with no exceptions. Refactors go one PR per module, not per function.

## A source read the product adds is seen in a statement census against the previous release

A statement rivet adds to a source is caught by comparing, per engine and perf path, the statements the server received from rivet in one run (shape and count) with the previous release; a new statement or more repeats is red unless a ledger row names it with a dated reason. A volume tolerance never grades a new read.
