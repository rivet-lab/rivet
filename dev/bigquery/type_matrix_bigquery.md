# Load `rivet_type_matrix` Parquet into BigQuery and verify types

`rivet_type_matrix` is generated from the type ledger `docs/type-capability-matrix.yaml` by `dev/release_oracle/typed_seed.py` into `seeds/generated/<engine>.sql`: one column per ledger row, named after its native type (`c_numeric_18_2`, `c_timestamptz`, ...), one row per sample and edge value, then an all-NULL row. The exporters are `dev/workbench/pg_type_matrix.yaml` and `dev/workbench/mysql_type_matrix.yaml`.

## 1. Seed and export (local Parquet)

From the repository root, with the stand up:

```bash
python3 -m dev.release_oracle.typed_seed --load postgres
python3 -m dev.release_oracle.typed_seed --load mysql
```

`--load` runs the committed generated seed on the stand's primary source of that engine (`dev/stand/stand.json`) and reads back each table's row count.

```bash
mkdir -p dev/workbench/output/type_matrix/pg dev/workbench/output/type_matrix/mysql
rivet run --config dev/workbench/pg_type_matrix.yaml --export type_matrix_pg
rivet run --config dev/workbench/mysql_type_matrix.yaml --export type_matrix_mysql
```

## 2. Prerequisites for BigQuery

- [Google Cloud SDK](https://cloud.google.com/sdk) with `bq`
- A project and billing (or sandbox) enabled
- Authentication: `gcloud auth login` and `gcloud config set project myproj`

```bash
export GCP_PROJECT="myproj"
export BQ_DATASET="rivet_type_lab"
export BQ_LOCATION="EU"
bq mk --dataset --location="${BQ_LOCATION}" "${GCP_PROJECT}:${BQ_DATASET}" 2>/dev/null || true
```

## 3. Load Parquet into BigQuery

Pass exactly one local Parquet path: a second positional path is read by `bq` as a JSON schema file and fails with a UTF-8 decode error.

```bash
export TABLE="type_matrix_pg"
PQ=$(ls -t dev/workbench/output/type_matrix/pg/*.parquet | head -1)
bq load --project_id="${GCP_PROJECT}" --source_format=PARQUET --replace --autodetect \
  "${GCP_PROJECT}:${BQ_DATASET}.${TABLE}" "${PQ}"
```

For many parts, copy them to GCS and load `gs://<bucket>/type_matrix/pg/*.parquet`.

The ledger declares which columns BigQuery refuses (`bigquery: {type: refuse:CODE}`): on PostgreSQL `NUMERIC(60,10)` and `NUMERIC(76,0)`, on MySQL `DECIMAL(39,0)` and `DECIMAL(65,0)`. `--autodetect` loads them as whatever Parquet carries; `rivet load` refuses them.

## 4. Inspect the schema

```bash
bq show --schema --format=prettyjson "${GCP_PROJECT}:${BQ_DATASET}.${TABLE}"
```

The type each column should land as is the ledger row's `bigquery.type`; `docs/type-delivery-table.md` lists them.

## 5. Values

The release gate's BigQuery leg (`dev/release_oracle/bigquery.py`) exports `rivet_type_matrix` from every SQL engine to real GCS, runs `rivet load`, and compares every column of the loaded table with the source row through DuckDB. Run it rather than comparing by hand.

Before a load, `rivet check --type-report --target bigquery` prints the mapping per column:

```bash
./target/release/rivet check --config dev/workbench/pg_type_matrix.yaml \
  --export type_matrix_pg --type-report --target bigquery
```
