- **A permanent failure whose text held the letters `dns` was retried with reconnects, and a host that does not resolve was not retried.** Since the retry text arm was added, an error that carried no driver number and held `dns` anywhere in its text (an operator's function, table, schema or export name such as `dns_log`, `addns` or `dnsrecords`, or a server message quoting one) was classified a reconnect retry: a SQL Server unknown function (195) and a MySQL unknown function (1305) were retried three times with reconnects and exited 2, so a scheduler re-ran a read that cannot succeed. A source host that does not resolve (`failed to lookup address information`, `nodename nor servname`, `no such host`) carried none of those letters and exited 1 on PostgreSQL, MySQL, SQL Server and Oracle. **Now** the connect seam decides it: a connect whose driver text says the host did not resolve is marked `UnreachableTarget` of kind `Unresolvable`, and the retry classifier reads that marker before any text; the shared text arm holds no `dns` or resolver phrase, so a query error that quotes one (a SQL Server 245 conversion of the text `no such host`, a MySQL 1305 function named `no such host`) stays permanent. `rivet doctor` and the first-attempt fast stop read the same phrase list. **Behaviour change:** a source host that does not resolve now ends the run with RIVET_SOURCE_CONNECT_FAILED and exit 2 (retryable) on PostgreSQL, MySQL, SQL Server and Oracle, as MongoDB already did, where it was exit 1; a function, table or export named for `dns` exits 1 as any unknown name does, and a destination error whose plain text says only `dns` is no longer retried unless its driver types it transient. **What to do:** nothing; a scheduler that treated exit 1 on an unreachable host as final now retries it, and a host name typed wrong shows `cannot resolve host` on every attempt until it is fixed in `url:`.

**Behaviour change, every stop below now reads the same typed verdict; exit before the upgrade (main) and after, a host that does not resolve (`rivet-no-such-host.invalid`), measured with the built binary:**

| Command | PostgreSQL | MySQL | SQL Server | Oracle | MongoDB |
|---|---|---|---|---|---|
| `rivet run` | 1 → 2 | 1 → 2 | 1 → 2 | 1 → 2 | 2 → 2 |
| `rivet check` | 1 → 2 | 1 → 2 | 1 → 2 | 1 → 2 | 2 → 2 |
| `rivet doctor` | 1 → 2 | 1 → 2 | 1 → 2 | 1 → 2 | 2 → 2 |

`rivet doctor` over such a host now ends `RIVET_CLI_PREFLIGHT_UNVERIFIED` (a transient preflight, exit 2) where it ended `RIVET_CLI_PREFLIGHT_FAILED` (exit 1). A scheduler that read exit 1 from `check` or `doctor` as "the config is wrong" now reads exit 2 and retries; a host name typed wrong shows `cannot resolve host` on each attempt.

| Stop | Exit on main | Exit now |
|---|---|---|
| PostgreSQL state backend (`RIVET_STATE_URL`) host does not resolve, `run`, `check`, `doctor` | 1 on macOS, 2 on Linux (the resolver's temporary failure was read by its text) | 2 on both, `RIVET_STATE_BACKEND_FAILED` keeps the connect seam's verdict |
| PostgreSQL state backend port refused, wrong password | 2, 1 | 2, 1 (unchanged) |
| ClickHouse load, `url:` host does not resolve | 2 (by the word `dns` in the client's text) | 2 (by the typed marker; the first revision of this change dropped it to 1) |
| ClickHouse load, port refused, https to a plain-HTTP port, good load | 2, 1, 0 | 2, 1, 0 (unchanged) |
| BigQuery `tables.patch` and Secret Manager read, host does not resolve | 2 (by text) | 2 (by the typed marker) |

An HTTP client's connect failure (ClickHouse, Secret Manager, BigQuery `tables.patch`) is read at the same connect seam as a driver's (`describe_http_error` in `src/unreachable.rs`, the module `describe_connect_error` also reads through), so no destination relies on a resolver word in the shared text arm. BigQuery job calls, Snowflake and the Google token endpoint were already typed (`RIVET_LOAD_WAREHOUSE_UNAVAILABLE`, `RIVET_DEST_TOKEN_ENDPOINT_UNAVAILABLE`) and are unchanged.

**Ratchet raised:** `tests/offline/ledgers/retry-text-needles.txt` 63 → 75 rows (2026-12-08). The guard now scans `src/error.rs` as well as `src/error/retry.rs`, because the resolver phrases moved there; the 12 new rows are the one list `names_unresolved_host` (8 phrases), `unreachable_kind` (3: refused, timed out, timeout) and the seeded defect arm of `resolver_text_defect`.
