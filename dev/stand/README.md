# Version-matrix dev stand

A separate compose project (`stand`) next to the canonical repo compose: the
same engine set in TWO independent tiers — **batch** (heavy deterministic
common seed, identical data across every SQL engine) and **cdc** (same engine
matrix, very light seed, CDC server config on). Local object stores (MinIO
9000 / fake-gcs 4443 / azurite 10000) are NOT duplicated here — they run in
the canonical `~/rivet` compose project.

## Up / down

```bash
python3 -m dev.pytools.legacy_stand stand-up           # both tiers + post-seed (MSSQL, Mongo-CDC) — idempotent
python3 -m dev.pytools.legacy_stand stand-up batch     # batch tier only
python3 -m dev.pytools.legacy_stand stand-up cdc       # cdc tier only
python3 -m dev.pytools.legacy_stand stand-verify       # cross-engine checksum: seeds must be identical
cd dev/stand
docker compose --profile batch --profile cdc down   # stop (volumes survive)
```

## Ports (`<base><version>`; creds rivet/rivet, MSSQL sa/Rivet_Passw0rd!)

| Engine        | batch                          | cdc                            |
|---------------|--------------------------------|--------------------------------|
| PostgreSQL 14 | 5514                           | 5614 (wal_level=logical)       |
| PostgreSQL 18 | 5518                           | 5618 (wal_level=logical)       |
| MySQL 5.7     | 3557 (amd64/Rosetta)           | 3657 (ROW binlog)              |
| MySQL 8.0     | 3580                           | 3680 (ROW binlog, FULL meta)   |
| MSSQL 2019    | 1519 (amd64/Rosetta)           | 1619 (Agent on)                |
| MSSQL 2022    | 1522 (amd64/Rosetta)           | 1622 (Agent on)                |
| Mongo 4.4     | 27104                          | 27204 (rs0, `directConnection`)|
| Mongo 5.0     | 27105                          | 27205 (rs0)                    |
| Mongo 8.0     | 27108                          | 27208 (rs0)                    |

## Ports and credentials are compose variables

Every published host port and every credential in a stand DSN is a compose variable whose default is the value in the tables above (`${RIVET_POSTGRES_PORT:-5432}`, `${RIVET_MYSQL_PASSWORD:-rivet}`). The test registry (`tests/common/stand.rs`) resolves them as compose does: the process environment, then a `.env` beside the compose file, then the default. Set a variable in either place to move a port or a password, and the containers follow. Today the CDC URLs, `LiveService::addr` and the Mongo ports in the live cells follow an override too; the batch consts in `tests/common/env.rs` and the `dev/stand/registry.yaml` urls follow in H1 PR 2. `dev/stand/stand.json` records each variable (`host_port_var`) at its default. The meaning of each service (engine, role, DSN template, gate profile, stacks) sits in the file's top-level `x-stand:` block, which compose does not hash.

## Mongo version and topology for the live cells

The live cells read the Mongo replica set at `RIVET_TEST_MONGO_RS_PORT` (default 27018, the
canonical compose `mongo-rs`). The version is the stand's choice: point the variable at a CDC
instance of this stand, name that server's version in `MONGO_VERSION`, and the same test body runs on it.

```bash
docker compose --profile cdc up -d --wait mongo44-cdc mongo50-cdc mongo80-cdc
MONGO_VERSION=4.4 RIVET_TEST_MONGO_RS_PORT=27204 python3 dev/pytools/live_slot.py -- cargo nextest run --test live_suite \
  --run-ignored all -E 'test(live_clickhouse_load::a_mongo_)'      # 27204 = 4.4, 27205 = 5.0, 27208 = 8.0
docker compose --profile cdc rm -sf -v mongo44-cdc mongo50-cdc mongo80-cdc
```

Every cell asks the entry who answers on the port (`buildInfo`, before any login) and refuses to run when the answer is not
the entry's version, graded STAND-DOWN:

```text
stand entry `mongo-rs` is DOWN: 127.0.0.1:27018 answers as <version>, the entry is <version>: another server holds the port (a tunnel or a stale container)
```

Port 27017 to 27020 on a machine with a tunnel to another host belongs to that host, and the refusal names it.

The sharded cluster (two shards, a config server and `mongos` on 27991, every data directory a
tmpfs) is the canonical compose profile `shard`; `MONGO_VERSION` picks the image:

```bash
docker compose --profile shard up -d --wait mongos
docker compose --profile shard rm -sf -v mongos mongo-shard-a mongo-shard-b mongo-shard-cfg
```

Do not stop it with `docker compose down`: that removes every container of the project.

The cells read the sharded cluster at `RIVET_TEST_MONGO_SHARD_PORT` (default 27991): point it at a second `mongos`, published on another host port with its own `MONGO_VERSION` (4.4 and 5.0 are the versions that matter here), and the same test body runs on that server.

## Seeds (`seeds/`)

- `seeds/{postgres,mysql,mssql}.sql` — the one seed per SQL engine, mounted at first boot by every
  container of the engine in both compose files: users, orders and events of 150000 rows each.
  Every value is a pure function of the row number, so the instances of an engine hold the
  same rows; `stand-verify` asserts identical count/sum tuples (sums in integer cents to dodge
  client decimal formatting) for PostgreSQL and MySQL, and for SQL Server in a group of its own.
- `seeds/mongo.js` (and `seeds/wide_rows/mongo.js` on the root `mongo` container), the one Mongo
  seed, a mongosh script of deterministic documents: users, orders, content_items (5000) and
  events of 150000 each. It runs at first boot of every Mongo container (`*.js` in
  `docker-entrypoint-initdb.d`; the `mongos` router, which has no initdb, runs it from its
  entrypoint once the shards are added). `RIVET_SEED_SIZES` (JSON) overrides the collection sizes.

Every container seeds itself on the FIRST boot of an empty volume and reports healthy only once its seed
is loaded; `python3 -m dev.pytools.stand_seed --load-absent` loads what a stand lacks and grades the counts and bytes the server holds.

## Notes

- Data volumes are named per instance (`stand_pg14_batch_data`, …): restarts
  and `down` keep data; `down -v` resets everything (next `stand-up` re-seeds).
- All containers are `restart: unless-stopped` — the stand survives reboots.
- amd64-only images (MySQL 5.7, both MSSQL) run under OrbStack Rosetta.
