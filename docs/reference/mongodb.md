# MongoDB Reference

Rivet reads a MongoDB collection as a **JSON-blob** table: every document becomes
two columns (a third, `_id_type`, only for a keyed CDC stream over [mixed `_id`
types](#heterogeneous-id)) —

| column | type | contents |
| ------ | ---- | -------- |
| `_id` | `Utf8` | the document key, stringified (ObjectId → hex, int → decimal string, …); its field metadata names the BSON type the collection holds: `rivet.native_type = objectid` with `rivet.fidelity = exact` for ObjectId keys, the type's name with `logical_string` for one other type, `mixed` with `logical_string` for more than one |
| `document` | `Utf8` + `arrow.json` extension | the **whole** BSON document as [extended JSON](https://www.mongodb.com/docs/manual/reference/mongodb-extended-json/) |

Rivet does **not** flatten fields into typed columns. Documents in one collection
rarely share a schema, so rivet keeps each document intact as one JSON value and
lands it in the warehouse as text, which you parse in a query (`PARSE_JSON` on
Snowflake and BigQuery). This is lossless and schema-drift-proof: a new field in a
document never breaks a load.

Two run modes:

- **Batch** — a full snapshot of a collection to Parquet/CSV. Works against a
  standalone `mongod` or a replica set.
- **CDC** — change capture via a [change stream](https://www.mongodb.com/docs/manual/changeStreams/).
  **Requires a replica set** (a single-node replica set is fine); a standalone
  `mongod` cannot open a change stream.
  A sharded cluster is read through `mongos`: a bounded run (`until_current: true`) stops only
  once the stream's token is past the cluster time it recorded when it opened (a token at that
  very tick can come from one shard while another shard still holds a write of the same tick), so a write
  committed before the run started is in that run's output even when one shard was idle. On a
  cluster without traffic that costs the wait for the shards' periodic no-op advance. That wait
  is capped at 120 s: if the stream has not reached the recorded cluster time by then (a shard
  that never advances), the run logs a WARN, stops there with exit 0, and the writes still
  pending arrive on the next run from the checkpoint.

---

## Prerequisites

- A connection URL: `mongodb://[user:pass@]host:port/database`.
- For a **port-mapped single-node replica set** (common in local/dev docker),
  append **`?directConnection=true`** — otherwise the driver tries to re-resolve
  the replica-set members by their in-container hostnames and fails with
  `ReplicaSetNoPrimary`.
- For **CDC**, the login needs a role that can run `changeStream` (e.g. `read` on
  the database). For **delete pre-images** (MongoDB 6.0+), the collection
  needs `changeStreamPreAndPostImages` enabled.

---

## Scenario A — Batch export (full snapshot)

Goal: copy a whole collection to Parquet, verify nothing was lost, and learn how
it will land in the warehouse.

### 1. Scaffold a config

```bash
rivet init --source "mongodb://127.0.0.1:27017/shop" -o mongo.yaml
```

Or write it by hand — the minimal batch config:

```yaml
# batch.yaml
source:
  type: mongo
  url: "mongodb://127.0.0.1:27017/shop"
  mongo:
    page_size: 5000          # keyset (seek) paging on _id — bounded query time
exports:
  - name: products
    table: products          # the collection name
    mode: full
    format: parquet
    parallel: 4              # _id-range fan-out (optional)
    destination:
      type: local
      path: "./out/products"
```

### 2. Preflight — `rivet check`

```console
$ rivet check -c batch.yaml

Export: products
  Strategy:     full-parallel(4)
  Mode:         full
  Row estimate: ~20K
  Verdict:      ACCEPTABLE
```

`check` is advisory — it never blocks the run. (A couple of lines in the report —
`max_connections`, "only chunked mode benefits from parallelism" — are worded for
SQL sources and don't apply to Mongo; ignore them.)

### 3. Warehouse portability — `rivet check --target snowflake`

```console
$ rivet check -c batch.yaml --target snowflake

  document  document  json  Utf8  logical_string  VARCHAR(134217728)  ok
```

The document lands as text with every digit. Read a field with `PARSE_JSON("document"):sku`.
Declare `columns: {document: json}` to have a `VARIANT` instead, which
[rounds long numbers](../type-mapping.md#json-columns-in-the-warehouse). Swap
`--target bigquery` for the BigQuery form.

### 4. Run + validate — `rivet run --validate`

```console
$ rivet run -c batch.yaml --validate

✓ products      keyset        20,000 rows    6 files   347.5 KB   0.8s
── products ──────────────────────────
  run_id:     products_20260708T120725.974
  rows:       20,000
  files:      6
  validated:  pass
```

`--validate` re-reads the output and checks the row counts. Add `--reconcile` to
compare the destination against a fresh `countDocuments` on the source.

### 4b. Or: plan → apply (freeze, review, execute)

`rivet run` decides the strategy and executes in one shot. To **separate the
decision from the execution** — review it, check it into a PR, run it later or on
another host — split it into `plan` + `apply`:

```console
$ rivet plan -c batch.yaml --format json -o plan.json
Plan written to: plan.json
```

`plan.json` is the frozen, self-describing strategy — reviewable and tamper-evident:

```jsonc
{
  "export_name": "products",
  "expires_at": "2026-07-09T12:13:22Z",       // stale plans (>24h) are rejected
  "integrity": "xxh3:0f4e1be244bc0845",       // apply verifies this checksum
  "resolved_plan": {
    "strategy": { "Keyset": { "key_column": "_id", "chunk_size": 5000, "parallel": 4 } },
    "format": "parquet",
    "compression": "zstd"
  }
}
```

```console
$ rivet apply plan.json

── products ──────────────────────────
  run_id:  products_20260708T121322.293
  rows:    20,000
  files:   6
  verify:  not run — add `--reconcile` or `rivet validate`
```

`apply` executes **exactly** the frozen plan (it re-checks the `integrity`
checksum and the expiry first). Same result as `run`; the difference is that the
strategy was pinned and reviewable in between. (One cosmetic note: the plan's
`base_query` renders as `SELECT * FROM products` — a logical placeholder; Mongo
does not run SQL.)

### 5. What landed

```console
$ duckdb -c "SELECT COUNT(*), COUNT(DISTINCT _id) FROM read_parquet('out/products/*.parquet')"
20000, 20000                              # no loss, no duplicates across pages

$ duckdb -c "SELECT document FROM read_parquet('out/products/*.parquet') LIMIT 1"
{"_id":{"$oid":"6a4e…"},"sku":"P000001","name":"Item 1",
 "price":{"$numberDecimal":"1.99"},"qty":1,"tags":[],"meta":{…}}
```

Every document is verbatim relaxed extended JSON — note `$oid` and
`$numberDecimal` type tags, which a warehouse `PARSE_JSON` reconstructs.

A sub-document that itself holds such a key, for example a stored
`{"$numberLong": "5"}`, is delivered as that sub-document. The text alone does
not tell a stored `{"$oid": "…"}` from a real ObjectId; extended JSON has no way
to mark the difference.

---

## Scenario B — CDC (change capture)

Goal: capture inserts/updates/deletes from a collection, resumably, into Parquet.
**Needs a replica set.**

### 1. Config

```yaml
# cdc.yaml
source:
  type: mongo
  # directConnection=true is REQUIRED for a port-mapped single-node replica set
  url: "mongodb://127.0.0.1:27018/shop?directConnection=true"
exports:
  - name: orders_cdc
    table: orders
    mode: cdc
    format: parquet
    cdc:
      checkpoint: "./orders.ckpt"   # resume anchor (persisted resume token)
      initial: snapshot             # copy pre-existing docs first, then stream
      until_current: true           # bounded: drain the backlog, then exit
    destination:
      type: local
      path: "./cdc_out/orders"
```

### 2. Preflight — `rivet doctor`

```console
$ rivet doctor -c cdc.yaml

[OK]  CDC replica set — replica set (server 7.0.37)
[OK]  CDC capture tier — full-image-capable (6.0+) — DELETE pre-images ride when
      changeStreamPreAndPostImages is enabled; an UPDATE's document is a
      current-state lookup, NULL when the document is gone: that update row
      carries a NULL `document` and a delete in the same run supersedes it (a
      delete in a later run leaves (_id, NULL) as current state until the next
      run; a drop or rename of a captured collection after the update stops the
      run with RIVET_SOURCE_CDC_TRUNCATED, but a rename that moves another
      collection onto a captured name with dropTarget is not detected)
```

`doctor` proves the source is a replica set and reports the **capability tier**
(see [Capability tiers](#capability-tiers)).

### 3. First run — snapshot + drain

```console
$ rivet run -c cdc.yaml

✓ orders_cdc__snapshot_orders  full   3 rows   1 files       # the snapshot leg
── orders_cdc ──────────────────────────
  rows:   0                                                   # no changes yet
```

The **snapshot leg** copies the 3 pre-existing documents (they predate the change
stream, so the stream alone would miss them). The **CDC leg** then drains to
"now" — 0 changes — and, because `until_current: true`, exits. The checkpoint now
holds the resume token.

### 4. Some changes happen

```javascript
db.orders.insertOne({_id:4, total:75, status:"new"})
db.orders.updateOne({_id:1}, {$set:{status:"shipped"}})
db.orders.deleteOne({_id:3})
```

### 5. Resume — captures only what changed

```console
$ rivet run -c cdc.yaml

── orders_cdc ──────────────────────────
  rows:   3                                                   # only the 3 new changes
```

```console
$ duckdb -c "SELECT __op, _id, document FROM read_parquet('cdc_out/orders/*.parquet')
             WHERE __op IS NOT NULL ORDER BY __pos"
insert  4  {"_id":4,"total":75,"status":"new"}
update  1  {"_id":1,"total":100,"status":"shipped"}           # post-image
delete  3  (null)                                             # _id only, no pre-image
```

Each change row carries three metadata columns:

| column | meaning |
| ------ | ------- |
| `__op` | `insert` \| `update` \| `delete` |
| `__pos` | a JSON position per event: `_data` (the resume token, a **distinct, order-preserving** key), `rt` (its lossless form), `ct` (the event's clusterTime, `seconds << 32 \| increment`) and `ord` (its ordinal among the events with that clusterTime). Order by `(ct, ord)` as numbers, then `_data` as the last key; every engine's load ranks a Mongo change this way. A row without `ct` (staged by a rivet older than the stamp) ranks below every stamped row and, among its own kind, by `_data`. A snapshot row carries the anchor's `_data` with `ct = 0, ord = 0`, so it ranks below every change; a re-snapshot into a log already holding changes is refused (`RIVET_LOAD_REBASELINE_OVER_CHANGES`) until `<table>__changes` is truncated |
| `__seq` | always `0` for Mongo (see [Dedup ordering](#dedup-ordering)) |

### Scheduling

Run the same command on an interval (cron, systemd timer, Airflow). Each run
resumes from the checkpoint and drains to current. Because part files are named
from the millisecond `run_id`, consecutive runs into the same destination prefix
**never overwrite** each other.

---

## Scenario C — many collections: source impact & parallel tuning

A config can export many collections at once (one `- name:` block each). `rivet
plan` then writes **one plan file per collection** (`plan.<name>.json`), and — a
difference from SQL sources — every collection gets the **same strategy shape**:
`keyset` on `_id`. Mongo's `_id` is always present and always indexed, so there
is no per-table strategy diversity to discover (no "table without a primary key",
no chunk-vs-cursor choice). Files scale with size: `files = ceil(rows / page_size)`.

### What a full export does to the source

Measured over a 13-collection export (~800K documents, `parallel: 1`):

| source metric | value | meaning |
| ------------- | ----- | ------- |
| query plan | `LIMIT → FETCH → IXSCAN(_id)` | every page rides the `_id` index — **never a collection scan** |
| docs examined ÷ returned | **1.000** | each document is read **exactly once** — zero wasted scan |
| queries issued | ~43 | 13 collections paged (`find({_id:{$gt:…}}).limit(page_size)`) |
| connections opened | 3 | one for the pages, two the driver watches the server with |
| per-page latency | ~17 ms | for a 25K page |

Why this is gentle on a production Mongo:

- **Index-bound.** The seek `find({_id:{$gt: last}}).sort({_id:1}).limit(N)` uses
  the `_id_` index — `examined == returned`, no over-scan, on any collection.
- **No long-lived cursor.** Keyset issues a *fresh bounded query per page*, not one
  cursor held open for the whole scan. Nothing is pinned in server memory for
  minutes, and there is no cursor-timeout risk (this is why `no_cursor_timeout`
  is irrelevant to keyset). A naive `find()` export would hold one cursor for the
  entire scan; `skip`/`limit` paging would be O(n²) (re-scanning each page's
  prefix). Keyset is O(n) with a page-lived cursor.

### `parallel: N` — the trade

`parallel: N` splits a collection into N disjoint `_id` ranges (quantile
boundaries found with `$sample`, **not** a full-scan `$bucketAuto`) and scans them
concurrently. Same 8 heavy/medium collections, varying N:

| `parallel` | wall-time | speed-up | connections opened | docs examined ÷ returned |
| ---------: | --------: | -------: | -----------------: | -----------------------: |
| **1** | 35.7 s | 1.0× | 3 | 1.000 |
| **4** | 12.4 s | 2.9× | 6 | 1.042 |
| **6** | 8.3 s | 4.3× | 8 | 1.042 |
| **8** | 7.1 s | 5.0× | 10 | 1.042 |

Reading the curve:

- **The scan cost is flat.** From `parallel: 4` up, `examined ÷ returned` sits at
  **1.042** and does not move — the only overhead is the one-time `$sample`
  boundary probe (~+4%, fixed *per collection*, independent of N). More workers do
  **not** scan the source harder; the range scans stay index-bound and disjoint.
- **One connection per worker, plus two.** The workers share one driver client, so a run opens
  `N + 2` connections: one per worker and the two the driver watches the server with.
- **Speed-up has a knee at ~6.** 1→4 is 2.9×, 4→6 adds 1.5×, but 6→8 adds only 1.17×.

So the choice is **how many queries Mongo runs at once vs. desired wall-time** — the
scan footprint barely changes:

| setting | when |
| ------- | ---- |
| `parallel: 1` | a production Mongo under load — smallest footprint (3 connections, `examined ÷ returned = 1.000`) |
| **`parallel: 6`** | the sweet spot — 4.3× at 8 connections |
| `parallel: 8` | only when Mongo has headroom for 8 queries at once — 5× at 10 connections |

The bigger the collection, the more `parallel` pays off — the fixed ~+4% `$sample`
cost amortises better over 300K rows than over 30K.

### `parallel: N` with `resume: true`

The two work together. A run that continues past the last `_id` samples only the new
documents, cuts them into N ranges and reads the ranges at once. Every range that is finished is recorded, so after a crash the next run
adopts the finished ranges and reads only the others. The position moves on once every
range is delivered. `parallel` may change from run to run, with one exception: a run
interrupted at `parallel: 1` is finished at `parallel: 1` first
(`RIVET_STATE_KEYSET_SEQUENTIAL_ANCHOR_UNFINISHED`, exit 5, says so).

### Connection pool

There is no external pooler (no pgBouncer/ProxySQL analog) — the **MongoDB driver
pools connections itself**, and one rivet process holds one client, so one pool, per
connection URL. The pool knobs of the connection URL are passed on as written:

| URL param | driver default | effect |
| --------- | -------------- | ------ |
| `maxPoolSize` | no cap | hard cap on connections of the whole process |
| `minPoolSize` | 0 | keep-warm minimum |
| `maxIdleTimeMS` | ∞ | idle connection TTL |
| `maxConnecting` | 2 | concurrent handshakes |

The workers of `parallel: N`, and exports that run side by side in one process, take
their connections from that one pool: each worker holds one while it reads a page. The
driver's own cap of 10 is lifted, because N is the cap. A `maxPoolSize` in the URL below N
makes the workers wait for each other:

```yaml
source:
  type: mongo
  # at most five connections read at once, whatever `parallel` says
  url: "mongodb://host/db?maxPoolSize=5"
```

`directConnection=true` (needed for a port-mapped replica set) does **not**
disable the pool — it still holds up to `maxPoolSize` connections to the single
server, just without topology discovery.

---

## Config reference — `source.mongo.*`

| key | values | default | effect |
| --- | ------ | ------- | ------ |
| `json` | `relaxed` \| `canonical` | `relaxed` | how `document` renders (see [Type fidelity](#type-fidelity)) |
| `verify_json` | `bool` | `false` | read each `document` text back and compare it with its document (see [Checking the text](#checking-the-text)) |
| `page_size` | `N` | — | keyset (seek) paging on `_id`; bounds query time on big collections; from 1 to 9223372036854775807, `0` is `RIVET_CONFIG_VALUE_OUT_OF_RANGE` |
| `resume` | `bool` | `false` | resume batch keyset paging across runs (reuses the export checkpoint); a document written late is skipped, see [Documents written late](#late-documents) |
| `read_concern` | `server` \| `snapshot` | `server` | `snapshot` gives a point-in-time read (5.0+ replica set) |
| `no_cursor_timeout` | `bool` | `true` | keep a slow scan's cursor alive |

`tuning.statement_timeout_s` has no default on MongoDB. A value you write goes to the server
as `maxTimeMS` on each read: it counts the time the server works, not the time rivet takes
to write, and with `page_size` each page is a read of its own. A read the server cuts ends
with `RIVET_SOURCE_STATEMENT_TIMEOUT`.

Everything else is the shared surface: `parallel` (an `_id`-range fan-out for
Mongo), `mode: cdc`, `cdc.{checkpoint, initial, until_current, max_events}`, and
`--target` / `--format` / `--validate` / `--reconcile` on the CLI.

---

## Type fidelity

Rivet stores `document` **verbatim** — there is no corruption at rest. Fidelity
downstream depends on the JSON mode and the reader:

- **`relaxed`** (default) renders numbers as bare JSON (`"qty": 1`), with type
  tags only where JSON can't express the type (`$oid`, `$numberDecimal`,
  `$date`). Compact and directly queryable.
- **`canonical`** type-tags **every** value (`{"$numberInt":"1"}`,
  `{"$numberLong":"…"}`). Verbose but unambiguous.

**The one trap — large 64-bit integers.** A relaxed `Int64` larger than 2⁵³
(9,007,199,254,740,992) is a bare JSON number. A reader that parses JSON numbers
as IEEE-754 **doubles** (most JavaScript-based tools) will round it. Two safe
paths:

- Target **Snowflake** or **BigQuery** — their `PARSE_JSON` keeps a 64-bit
  integer exact, **not** as a double. Verified round-trip:
  `9007199254740993` survives relaxed → Parquet → `PARSE_JSON` → `INTEGER`.
- Or set `json: canonical` — `$numberLong` is a string, lossless for any reader.

| value | relaxed + f64 JS reader | relaxed + Snowflake/BigQuery | canonical |
| ----- | ----------------------- | ---------------------------- | --------- |
| `Int64` ≤ 2⁵³ | exact | exact | exact |
| `Int64` > 2⁵³ | **rounded** ⚠ | exact | exact |
| `Decimal128` | exact (`$numberDecimal` string) | exact | exact |

**Guidance:** for a Snowflake/BigQuery target, `relaxed` is safe and the better
default. Choose `canonical` if a downstream f64 JSON parser will touch large
integers.

### A string that is not UTF-8

MongoDB stores a string or a field name with any bytes, also bytes that are not valid
UTF-8, and JSON cannot hold them. Rivet does not replace characters: the run stops with
exit 5 and names the `_id` of the document and the path of the field.

- **Batch:** `RIVET_SOURCE_VALUE_UNREPRESENTABLE`. Correct the document, or export a view
  without the field: `db.createView("orders_readable", "orders", [{ $unset: "note" }])`.
  The message offers the view only where it works: a broken `_id`, or a field name that is not
  plain letters, digits and `_`, is corrected at the source.
- **CDC:** `RIVET_SOURCE_CDC_CELL_UNSUPPORTED`. The oplog keeps the old document, so correct
  it, then [re-baseline](cdc-failure-modes.md#the-shape-of-every-recovery) the stream.

### Checking the text

Every batch is compared with the texts it was built from before it is written: a
checksum of the `_id` and `document` texts against a checksum of the built columns.
A difference stops the run with `RIVET_INTERNAL_VALUE_CONVERTER`, exit 6. It is always
on and has no measurable cost.

That checksum starts from the finished text, so it cannot see a text that was written
wrong from the document. `verify_json: true` covers that step as well, in batch and in
`mode: cdc`: rivet reads each text back with an extended JSON reader and compares every
value with the document the driver returned. A difference stops the run with the same
code and names the `_id` and the field. In the `relaxed` form a 64-bit integer may read
back as a 32-bit one of the same value, since that form does not write the width.

```yaml
source:
  type: mongo
  url: "mongodb://host/db"
  mongo:
    verify_json: true
```

It costs time: a million small documents on a local server took 11.8 s instead of 6.6 s.

---

## Consuming in the warehouse

The two-column blob (`_id` + `document`) loads into any warehouse, but two things
are worth knowing before you write the `MERGE`.

### `document` is JSON text — `rivet load` lands it as `STRING` on BigQuery

Rivet tags the `document` column with the Arrow `arrow.json` extension. `rivet load`
declares each column's BigQuery type in its `LOAD DATA` statement, so `document`
lands as `STRING` (`rivet check --target bigquery` reports it as `STRING`, autoload
`BYTES`), or as `JSON` where the export declares `columns: {document: json}`
([what that costs](../type-mapping.md#json-columns-in-the-warehouse)). A load that does NOT declare the schema (`bq load` or a
schema-less `LOAD DATA` over the same Parquet) lets BigQuery's Parquet autoloader
read the extension, and the column lands as `BYTES`; convert it on read:

```sql
PARSE_JSON(SAFE_CONVERT_BYTES_TO_STRING(document))   -- BigQuery, autoloaded only
```

The `MERGE` examples below are written for an autoloaded `BYTES` column; over a
table `rivet load` wrote, use `PARSE_JSON(document)` where they say
`PARSE_JSON(SAFE_CONVERT_BYTES_TO_STRING(document))`.

On Snowflake `document` is text either way, so `PARSE_JSON(document)` is direct;
see `rivet check --target snowflake`.

### Merging on `_id`

For the common case — a collection with a **single `_id` type** (the MongoDB
convention: ObjectId by default, or a consistent int/string) — the flat `_id`
column is a perfect merge key:

```sql
MERGE INTO target T USING source S ON T._id = S._id ...   -- uniform _id
```

### <a id="heterogeneous-id"></a>Merging a heterogeneous-`_id` collection

If one collection mixes `_id` **types** (int `1001` *and* string `"1001"`, or an
ObjectId *and* its hex stored as a string), the flat `_id` column **stringifies
them to the same text**. A `MERGE ON _id` then matches one source row against
*both* target rows and silently overwrites one with the other — a real data loss,
confirmed on a live BigQuery merge. Rivet exports both rows correctly (the export
never loses data) and **warns** when a full scan or an unkeyed CDC run sees a
heterogeneous `_id`; the fix is in the merge key, downstream.

**Under a keyed `load:` rivet keeps them apart itself.** A `mode: cdc` export whose
`load:` keys the view, by key columns (`pk: [_id]`) or by leaving `pk` at its default
`auto` (which resolves to `_id`), looks at the types of the `_id` values when it takes
the baseline of a collection (a stream without a baseline: on its first run). If there
is more than one, every row of that collection, from the baseline and from the stream,
carries a third column:

| column | type | contents |
| ------ | ---- | -------- |
| `_id_type` | `Utf8` | the BSON type of this row's `_id`, as MongoDB's `$type` names it: `objectId`, `string`, `object`, `binData`, `bool`, `date`, `timestamp`, `null`, `minKey`, `maxKey`; every number is `number`, since `1` and `1.0` are one `_id`; `other` for the rest (code) |

and the load keys its table or view on `(_id, _id_type)`, also when the config says
`pk: [_id]`. Int `1` and string `"1"` are two rows, and a delete of one leaves the
other. The text in `_id` does not change. A type the collection gets later needs
nothing. A collection with one `_id` type keeps its two columns and its key.

**One `_id` written two ways is one row.** To MongoDB `1`, `1.0` and
`NumberDecimal("1")` are the same `_id`, and a document can be replaced with its `_id`
written another way. The text in `_id` follows the document, so the stream delivers
such a change as a delete of the old text and an insert of the new one. A rivet before
0.36 left the old row in the table; a new baseline removes it.

**A stream that began with one type stops at the second.** Its tables hold no
`_id_type`, so a run is refused with `RIVET_SOURCE_ID_TYPES_MIXED` (exit 5) when the
collection holds a second type, or when a change of one arrives; a stream keeps what
it delivered before that change. To go on, drop `<table>` and `<table>__changes` in the
warehouse and re-baseline the stream as the message says: the new baseline carries the
types. Or load the collection with `mode: full` under a
`destination.prefix` of its own (a whole-table pass runs no merge).

The checkpoint records the `_id` types delivered per collection (key `idt`); a
checkpoint without it reads as none and gains it with its next save. A checkpoint that
records more than one type belongs to a stream that delivers `_id_type`, which an
older rivet refuses to run. An export with no `load:` block, or with `pk: none`,
delivers what it did before, and its checkpoint records the types too (key `idu`).

**A key set after unkeyed runs.** Rows delivered with no `load:` block or under
`pk: none` carry no `_id_type`. If they hold more than one `_id` type and the config
then gets a key, `rivet load` is refused with `RIVET_LOAD_TARGET_OBJECT_CONFLICT` and
`rivet run` with `RIVET_SOURCE_ID_TYPES_MIXED` (both exit 5). Drop
the two tables where they exist and re-baseline the stream.

The typed value is always in `document._id`. On BigQuery, `JSON_QUERY` preserves
the type (`1001` and `"1001"` render as *different* JSON text — `1001` vs
`"1001"`), so a type-exact key is:

```sql
-- distinguishes int 1001 from string "1001" wherever `document` is present
TO_JSON_STRING(JSON_QUERY(PARSE_JSON(SAFE_CONVERT_BYTES_TO_STRING(document)), '$._id'))
```

**This key needs every delete to carry its pre-image.** A delete without one has
`document = NULL` and only the flat `_id` text, so it has no `document._id` to key
on, and by the flat `_id` a delete of `_id: null` and a delete of `_id: "null"` are
identical rows (measured:
`live_cdc_mongo::roast_mongo_cdc_deletes_of_null_and_string_null_id_are_distinguishable`,
a known defect). With `changeStreamPreAndPostImages` enabled on
the collection (MongoDB 6.0+) before the deletes, each delete's `document` holds its
typed `_id` and the two deletes differ
(`live_cdc_mongo::mongo_cdc_pre_images_tell_deletes_of_null_and_string_null_id_apart`).
Without pre-images, rivet's CDC output cannot tell such deletes apart.

A CDC merge keyed on it, deduped by the order-preserving `__pos` (latest wins):

```sql
MERGE INTO `dataset.target` T
USING (
  SELECT
    PARSE_JSON(SAFE_CONVERT_BYTES_TO_STRING(document)) AS document,
    TO_JSON_STRING(JSON_QUERY(
      PARSE_JSON(SAFE_CONVERT_BYTES_TO_STRING(document)), '$._id')) AS id_key,
    __op
  FROM `dataset.cdc_stream`
  QUALIFY ROW_NUMBER() OVER (PARTITION BY id_key ORDER BY __pos DESC) = 1
) S
ON TO_JSON_STRING(JSON_QUERY(T.document, '$._id')) = S.id_key
WHEN MATCHED AND S.__op = 'delete' THEN DELETE
WHEN MATCHED THEN UPDATE SET document = S.document
WHEN NOT MATCHED AND S.__op != 'delete' THEN INSERT (document) VALUES (S.document);
```

Heterogeneous `_id` in one collection is **rare and discouraged** — it usually
signals an app bug or a botched migration. Keyset paging and `parallel` reject it
outright (see the caveat below), so it only ever reaches a full scan or CDC. The
`document._id` key above also works on **uniform** collections, under the same
pre-image condition for deletes.

---

## Capability tiers

The change-stream feature set depends on the server version — `doctor` reports it:

| tier | versions | update/delete images |
| ---- | -------- | -------------------- |
| **current-state** | 4.4, 5.0 | update carries the current full document (`UpdateLookup`), NULL if the document is gone; delete carries `_id` only |
| **full-image-capable** | 6.0+ | update carries the post-image looked up at read time, NULL if the document is gone; delete carries a pre-image when `changeStreamPreAndPostImages` is enabled on the collection |

rivet asks for pre-images only from 6.0: on 4.4 and 5.0, replica set or sharded cluster, the stream is
opened without the request (a sharded cluster before 6.0 refuses it with error 51771) and CDC runs in
the current-state tier.

---

## Operational parity

The batch read path carries the same reliability surface as the SQL engines
(each row is a live test in `live_mongo*.rs`):

| concern | Mongo behavior |
| ------- | -------------- |
| **retry** | transient errors are classified and retried on a fresh connection — network drops, `ServerSelection`, pool-cleared, and the retryable-read command codes (a replica-set failover / stepdown mid-scan). See `classify_mongo_error`. |
| **crash-recovery** | a crash mid-export (any commit window) + a clean re-run loses **nothing** — every `_id` is present — at **at-least-once**: a keyset full export keeps no mid-run checkpoint, so the re-run removes the dead run's pages and rescans. With `resume: true` the re-run adopts what the dead run finished and reads the rest, each `_id` once. |
| **reconcile** | `rivet run --reconcile` — source `count_documents` vs destination rows, reports `MATCH`. |
| **resume** | `source.mongo.resume: true` — the export persists the keyset cursor; the next run reads only `_id` greater than last time (incremental append-by-`_id`, no rescan), on `parallel` workers too; a document written late is skipped ([Documents written late](#late-documents)). As with `mode: incremental`, `manifest.json` counts the rows of the latest run only (`from_first_key: false`); each earlier run keeps its own `manifest-<run_id>.json`, and `rivet load` takes the parts of every run. |
| **harm metrics** | source-impact counters come from `serverStatus` (needs the `clusterMonitor` role / `serverStatus` action). A read-only login without it degrades gracefully — the counters are simply absent, `rivet doctor` says so, the export is unaffected. |

Deliberately **N/A** (not gaps):

- **`rivet reconcile` / `rivet repair` (partition-level)** — keyset has no natural
  partitions, so the CLI routes you to `rivet run --reconcile` rather than
  guessing a partition scheme. (Chunked SQL exports have numeric-range partitions;
  a document store does not.)
- **schema drift** — the blob schema is fixed at two columns (`_id`, `document`); a
  new field in a document lands *inside* the `document` JSON, so the Parquet
  schema never changes and there is nothing to drift. (Contrast the SQL engines,
  where an `ALTER TABLE ADD COLUMN` shifts the column set.)
- **connection pooler / `proxy.rs`** — the MongoDB driver pools connections itself
  (and `mongos` is transparent), so there is no pgBouncer/ProxySQL analog to test.

## Caveats

- **A captured collection must exist before the stream starts.** `rivet run`, `rivet cdc`,
  `rivet check` and `rivet doctor` refuse a `table:` or `tables:` name the database does not hold with
  `RIVET_SOURCE_COLLECTION_NOT_FOUND` (exit 1), as the SQL engines refuse a missing table. MongoDB
  creates a collection at its first write: when the application has not written yet, create it
  with `db.createCollection("orders")` before the first run. A login that may not run
  `listCollections` is not asked. A collection dropped after the last run is still refused as
  `RIVET_SOURCE_CDC_TRUNCATED`.
- **`UpdateLookup` is current-state, not point-in-time.** An update's captured
  document is the document as it exists *when the stream reads the event*, not at
  the moment of the update. If a document is updated then deleted before the next
  capture, the update's `document` comes back `NULL` (the doc is gone) — this is
  at-least-once-correct when the delete lands in the same run (it is captured and ordered
  after it); a delete in a later run leaves `(_id, NULL)` as current state until the next
  run, and a drop or rename of a captured collection after the update stops the run with
  `RIVET_SOURCE_CDC_TRUNCATED`. A rename that moves another collection onto a captured name
  with `dropTarget: true` is not detected: the run exits 0 and the destination can disagree
  with the source. The cases that stop are not a loss; the
  capture line in the run log and in `doctor` says the same. rivet does not refuse that
  event: a refusal would stop every run that meets an update followed by a delete in one
  window. Frequent captures keep the post-image fresh.
- **A delete without a pre-image has `document = NULL`.** Enable
  `changeStreamPreAndPostImages` (6.0+) if you need the deleted document body.
- **`resume: true` skips documents written late.** <a id="late-documents"></a>A client makes an
  ObjectId before its document is visible, and ids made in one second by two processes come in
  any order. A document can so appear after a run with an `_id` below the last one that run
  read, and no later run reads it: each reads only `_id` greater than the last. The same holds
  for an application's own `_id` (number, string, UUID) that does not only grow. The run exits
  0; `rivet check` and `rivet run` warn. When no document may be missed use `mode: cdc`, which
  reads changes in commit order and needs a replica set, or drop `resume` to read the whole
  collection every run. To fetch documents already skipped, run `rivet state reset` for the
  export and read the collection again.
- **Dedup ordering.** <a id="dedup-ordering"></a>To reconstruct current state from
  the change log, order by `__pos` alone and keep the last row per `_id` (deletes
  remove). Unlike SQL engines, Mongo gives **every** event a distinct `__pos`
  even inside one transaction, so `__seq` is always `0`.
  A ClickHouse load orders by `(ct, ord)`: the change log's version is
  `((ct << 64) | ord) << 128` (ADR-0035 CH7). `ord` is kept in the checkpoint
  with the resume token, so a run that stops between two events of one
  transaction (`max_events`, a crash) continues the count. A `__pos` written
  before `ct` existed (a part from an older rivet) is refused by the ClickHouse
  load before it writes anything (`RIVET_LOAD_CDC_POSITION_UNORDERABLE`, exit 5):
  delete the checkpoint, move the export's parts and `cdc_snapshot` rows aside,
  and run again, as the message prints.
- **A collection dropped, or created again, while a run reads it stops the run.** A read of
  a dropped collection returns no documents and no error, so rivet lists the collections
  before and after every read (every keyset page, the full scan, every `_id` window) and
  pins the collection's UUID the first time it lists it: a collection that is gone, or is
  listed under another UUID than the run's (dropped and created again, even with the same
  documents), ends the run `RIVET_SOURCE_COLLECTION_NOT_FOUND` (exit 1) and writes no
  `_SUCCESS`. A `parallel` run pins the UUID before it samples the `_id` ranges and hands it
  to every worker. Create the collection again with its documents and run again; only a
  role that may not run `listCollections` (`Unauthorized`) is not checked, any other
  listing failure stops the run. A resumable keyset run and an incremental run record the
  collection's UUID with their progress: after the collection is dropped and created again
  the next run is refused `RIVET_STATE_CURSOR_STREAM_MISMATCH` (exit 5) and names both
  incarnations, because the stored anchor or cursor belongs to documents that are gone.
  Run `rivet state reset` to read the new collection from the start, or
  `rivet state accept` to keep the progress for it.
- **Keyset needs a single `_id` type.** Keyset paging (and `parallel`) seeks with
  `$gt`, which MongoDB **type-brackets** — it cannot cross from one BSON `_id`
  type to another (a numeric cursor never matches a string `_id`, even though
  strings sort after numbers). rivet detects a heterogeneous-`_id` collection up
  front (int + string, …) and **refuses `page_size`/`parallel` with a clear
  error** rather than silently dropping every type but one; omit `page_size` to
  use a full scan — its single cursor *does* cross types. The four numeric types
  (Int32/Int64/Double/Decimal128) share one bracket, so a mixed-numeric `_id`
  keysets fine, and `parallel` tiles any single ordered type (ObjectId, int,
  string). A full scan (or CDC) over such a collection reads everything, but the
  flat `_id` *display* column can collide across types — rivet warns (a keyed CDC
  `load:` is refused, see [Merging a heterogeneous-`_id` collection](#heterogeneous-id)), and
  [Consuming in the warehouse](#consuming-in-the-warehouse) shows the type-exact
  merge key.
- **One `_id` in several documents.** A view with `$unwind` or `$unionWith`, a time
  series collection and a collection sharded by another field than `_id` can give one `_id`
  more than once. With `page_size` a page over a view or a time series collection, and every
  page read through `mongos`, goes on to the last document of the `_id` it ends on, so it can hold more documents than
  `page_size` says. Only a page that ends inside such a group asks for that `_id` once more. A page that ends
  between ids that differ and that MongoDB holds equal (`1` and `1.0`, or `a` and `A` under the collation of a view)
  stops the run with `RIVET_SOURCE_KEYSET_KEY_UNORDERED`; omit `page_size` to read those. So does a view that builds
  its `_id` with `$set` on MongoDB before 7.0, which finds no document by such an `_id`: build it with `$project`, or
  omit `page_size`. To tell such a view, that server is asked for its last `_id` before the first page, and for two
  counts where the view also has `$unionWith`; MongoDB 7.0 and later are asked nothing more.
