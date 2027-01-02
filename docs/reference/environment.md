# Environment variables

<!-- Generated from `EnvVar::ALL` in crates/rivet-env/src/host_env.rs; do not edit. Regenerate: RIVET_ENV_TABLE_WRITE=1 cargo test --test offline_suite env_table -->

Every variable rivet reads by a fixed name. A config can also name its own variables (`url_env`, `password_env`, `${VAR}` placeholders), which are read as named.

| Variable | Meaning |
|---|---|
| `RIVET_STATE_URL` | PostgreSQL URL (`postgres://` or `postgresql://`) or `sqlite:<path>` of the state backend; unset or empty keeps the SQLite file beside the config, any other value is refused. |
| `RIVET_LOCK_WAIT` | Default of `--lock-wait`: seconds to wait for a run or load lease another rivet process holds. |
| `RIVET_RUN_ID` | Default of `--run-id` for `rivet load` and `rivet compact`: the correlation id stamped on warehouse jobs. |
| `DATABASE_URL` | Default of `rivet-mcp --pg-url`, ignored when `--config` names a PostgreSQL source; also the name the example configs give `url_env`. |
| `PGBOUNCER_ADMIN_URL` | The pgBouncer admin console URL the MCP pgBouncer tools connect to. |
| `RIVET_BQ_LOCATION` | The BigQuery job location; unset or empty lets BigQuery choose. |
| `RIVET_BQ_API_ENDPOINT` | The BigQuery REST endpoint, in place of the Google API. |
| `RIVET_BQ_ACCESS_TOKEN` | A static BigQuery access token, used in place of the destination credential. |
| `RIVET_SNOWFLAKE_ACCOUNT` | Overrides the Snowflake `account` of the load config when set and not blank. |
| `RIVET_SNOWFLAKE_USER` | Overrides the Snowflake `user` of the load config when set and not blank. |
| `RIVET_SNOWFLAKE_KEY` | Overrides the Snowflake `private_key_path` of the load config when set and not blank. |
| `RIVET_SNOWFLAKE_ROLE` | Overrides the Snowflake `role` of the load config when set and not blank. |
| `RIVET_PIPELINE_WRITES` | The pipelined write path: `0` turns it off, a number sets the encode channel depth. |
| `RIVET_CDC_MAX_TX_ROWS` | The most rows one CDC transaction may hold in memory. |
| `RIVET_CDC_MAX_TX_BYTES` | The most bytes one CDC transaction may hold in memory. |
| `RIVET_CDC_SPILL_DIR` | The directory a large CDC transaction spills to; `0`, `false`, `off` or `no` turns spilling off. Unset or empty: MySQL, PostgreSQL, Oracle and SQL Server spill beside the checkpoint, MongoDB holds no transaction and does not spill. |
| `RIVET_STATE_LEASE_TTL_S` | Seconds a PostgreSQL state lease outlives its last renewal (default 30). |
| `RIVET_GOVERNOR_INTERVAL_MS` | Milliseconds between two samples of the adaptive governor. |
| `GOOGLE_APPLICATION_CREDENTIALS` | The Google service-account key file of Application Default Credentials. |
| `APPDATA` | The Windows config directory that holds the gcloud ADC file. |
| `XDG_CONFIG_HOME` | The config directory that holds the gcloud ADC file, before `HOME`. |
| `HOME` | The home directory whose `.config/gcloud` holds the ADC file. |
| `RUST_LOG` | Log level: `error`, `warn` (default), `info`, `debug` or `trace`. |
| `RUST_LOG_STYLE` | Whether log lines are styled: `auto`, `always` or `never`. |
| `RIVET_IPC_EVENTS` | Set by a parent rivet on a child it spawns: the child emits progress events on stdout. |
| `RIVET_CONCURRENT_SIBLINGS` | Set by a parent rivet on a child it spawns: sibling processes share the server-counter windows. |
| `RIVET_PARENT_OWNS_SELF_CHECK` | Set by a parent rivet on a child it spawns: the parent owns the run-over-run throughput self-check. |
| `RIVET_TEST_PANIC_AT` | Test hook: the point at which a run panics or exits. |
| `RIVET_TEST_PAUSE_AT` | Test hook: `point:millis`, the point at which a run pauses and for how long. |
| `RIVET_TEST_PAUSE_MARKER` | Test hook: the file a paused run writes when its pause starts. |
| `RIVET_TEST_ERROR_AT` | Test hook: the point at which a run returns an injected error. |
| `RIVET_TEST_TRANSIENT_ONCE` | Test hook: the point at which a run returns one retryable error. |
| `RIVET_TEST_BLOCK_AT` | Test hook: the point at which a run blocks. |
| `RIVET_TEST_BLOCK_MS` | Test hook: how long a run blocks at `RIVET_TEST_BLOCK_AT`, in milliseconds (default 10000). |
| `RIVET_TEST_SLOT_WAL_BAR` | Test hook: the retained-WAL bytes past which a replication slot fails the check. |
| `RIVET_SEED` | Test hook of a `seeded` build: the seeded defects that are on, comma-separated. |
| `RIVET_TEST_STATE_URL` | Tests only: the PostgreSQL state URL of the test stand. |
| `RIVET_BQ_TEST_DATASET` | Tests only: the BigQuery dataset of the test stand. |
| `BIGQUERY_TEST_PROJECT` | Tests only: the BigQuery project of the live tests. |
| `BIGQUERY_TEST_LOCATION` | Tests only: the BigQuery location of the live tests. |
| `RIVET_SF_TEST_WAREHOUSE` | Tests only: the Snowflake warehouse of the live tests. |
| `RIVET_SF_TEST_DATABASE` | Tests only: the Snowflake database of the live tests. |
| `RIVET_SF_TEST_SCHEMA` | Tests only: the Snowflake schema of the live tests. |
| `RIVET_SKIP_LOG` | Tests only: the file live-test skips are appended to. |
| `CARGO_TARGET_DIR` | Tests only: the cargo target directory that holds the default skip log. |
| `RIVET_MEASURE` | Tests only: print the CDC spill measurements. |
| `RIVET_REGENERATE_FIXTURES` | Tests only: `1` rewrites the CDC spill fixtures. |
| `AWS_PROFILE` | Tests only: the AWS profile a test reads back to prove rivet left it unchanged. |
