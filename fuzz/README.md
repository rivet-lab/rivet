# Fuzzing

Coverage-guided (libFuzzer) fuzzing of Rivet's **untrusted-input parsers**. The
contract each target enforces is *must not panic* — a garbled or hostile input
must produce a clean `Err`/`None`, never an `unwrap`/slice/overflow panic.

## Targets

| Target | Parser under test | Why it matters |
|--------|-------------------|----------------|
| `config_from_yaml` | `Config::from_yaml` | operator-authored config; a garbled file must error, not panic |
| `pg_test_decoding` | `parse_test_decoding` (PostgreSQL) | the richest text-parse surface (columns, typed values, arrays, intervals, timestamps); historically the most bug-prone (tz / datestyle / bytea rendering) |
| `pg_pgoutput` | the `pgoutput` messages and binary cells (PostgreSQL) | counts and lengths come off the wire; a claimed count once reserved 16 GiB |
| `oracle_mine_value` | the LogMiner value text (Oracle) | an extreme exponent or time zone offset once overflowed |
| `mongo_resume_token` | `decode_resume_token` (MongoDB) | hex → BSON `Document::from_reader`, an untrusted binary-parse path |
| `mysql_binlog_time` | the TIME cell of a binlog row event (the patched `mysql_common`) | the value decoder is a fork rivet maintains, fed by the replication stream |
| `mysql_binlog_json` | a JSON document of a binlog row event and the path of a partial update of it | rivet prints the binary document itself, fed by the replication stream |
| `spill_frame_decode` | `spill::decode_event` (MySQL, SQL Server) | a frame of the change-stream spill file, read back from disk; nested arrays once overflowed the stack and a lying length once reserved up to 4 GiB |
| `sql_query_text` | the `query:` recognisers (`crates/rivet-core/src/sql.rs`, the preflight relation scan) | every export's query is read as text for its table form, outer `FROM` relation and row set; a multi-byte character in it once ended the run in a slice panic |
| `redact_text` | the secret redactors and the recovery-hint stripper | every log line and error text passes through them |

Scope note: MySQL and SQL Server CDC decode the **binary** wire protocol inside
their driver crates (not Rivet code), and the Parquet path only *writes* from
already-typed Arrow — so those are not Rivet-owned untrusted-parse surfaces. The
ones above are.

## Run it

Needs nightly Rust and `cargo-fuzz`:

```bash
rustup toolchain install nightly
cargo install cargo-fuzz

# the driver forks rivet ships (`fuzz/` is a workspace of its own and sees no patch of the root); do not commit it
sed -n '/^\[patch.crates-io\]/,/^$/p' Cargo.toml >> fuzz/Cargo.toml

# one target, 60 seconds, seeded from the committed corpus
cp -n fuzz/seeds/pg_test_decoding/* fuzz/corpus/pg_test_decoding/ 2>/dev/null || true
cargo +nightly fuzz run pg_test_decoding -- -max_total_time=60
```

A crash writes the reproducing input to `fuzz/artifacts/<target>/`; re-run it
with `cargo +nightly fuzz run <target> fuzz/artifacts/<target>/<file>`.

CI runs every target nightly (`.github/workflows/fuzz.yml`). A new target is a variant of `FuzzTarget`
(`tests/scenarios/src/fuzz.rs`), which makes its row in `docs/fuzz-matrix.yaml`. The entry points live
behind the `fuzzing` cargo feature (`src/fuzz.rs`) and are never built into the
published crate.
