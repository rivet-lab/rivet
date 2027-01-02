//! One handle over every warehouse a cycle can land in (docs/cycle-matrix.yaml): the local
//! Parquet destination graded by DuckDB, ClickHouse on the stand, BigQuery and Snowflake in the
//! cloud. Values are read back through a client the loader does not use (the local parts through
//! the rig oracle's DuckDB), and only when a cell asks for them; between cycles a cell reads
//! metadata alone.

#![allow(dead_code)]

use crate::common::need::{ClickHouse, FakeGcs, Needs, needs_source, needs_stream};
use crate::common::verify;
use crate::common::*;
use rivet::config::SourceType;

/// The stand entries a ClickHouse warehouse runs on: the server and the store its parts are staged in.
type OnClickHouse = (ClickHouse, FakeGcs);

/// The fake-gcs bucket the ClickHouse cycles stage their parts in.
const CH_BUCKET: &str = "rivet-qa-three-cycles";
/// The env var the ClickHouse `load:` line reads its password from.
const CH_PASSWORD_ENV: &str = "RIVET_TEST_CH_PASSWORD";

/// A warehouse `rivet load` writes, named as `ExportTarget` names it; `DuckDb` is the local Parquet destination.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WarehouseKind {
    DuckDb,
    ClickHouse,
    BigQuery,
    Snowflake,
    Iceberg,
}

impl From<rivet_core::facade::types::target::ExportTarget> for WarehouseKind {
    /// The warehouse handle of an export target, one arm per variant.
    fn from(target: rivet_core::facade::types::target::ExportTarget) -> Self {
        use rivet_core::facade::types::target::ExportTarget;
        match target {
            ExportTarget::DuckDb => WarehouseKind::DuckDb,
            ExportTarget::ClickHouse => WarehouseKind::ClickHouse,
            ExportTarget::BigQuery => WarehouseKind::BigQuery,
            ExportTarget::Snowflake => WarehouseKind::Snowflake,
            ExportTarget::Iceberg => WarehouseKind::Iceberg,
        }
    }
}

/// Drops the ClickHouse database a cell created, on the server it created it on.
struct ChDatabase(String, String);

impl ChDatabase {
    /// A new database `name` of the server at `url`, with the `ENGINE` clause `engine`.
    fn created(url: &str, name: &str, engine: &str) -> Self {
        clickhouse_run_sql_json_at(url, &format!("CREATE DATABASE {name} {engine}"));
        ChDatabase(name.to_string(), url.to_string())
    }
}

impl Drop for ChDatabase {
    fn drop(&mut self) {
        let sql = format!("DROP DATABASE IF EXISTS {}", self.0);
        let _ = std::panic::catch_unwind(|| clickhouse_run_sql_json_at(&self.1, &sql));
    }
}

/// The prefixes of [`CH_BUCKET`] a cell staged its parts under, emptied with the cell unless it failed: the emulator lists the whole bucket for every prefix, so what one cell leaves slows all the others.
#[derive(Default)]
struct Stages(std::cell::RefCell<Vec<String>>);

impl Stages {
    /// A prefix no cell has used.
    fn fresh(&self) -> String {
        let prefix = unique_name("cyc");
        self.0.borrow_mut().push(prefix.clone());
        prefix
    }
}

impl Drop for Stages {
    fn drop(&mut self) {
        if std::thread::panicking() {
            return;
        }
        for prefix in self.0.take() {
            let emptied = || fake_gcs_delete_prefix(CH_BUCKET, &format!("{prefix}/"));
            let _ = std::panic::catch_unwind(emptied);
        }
    }
}

/// One cell's warehouse: where its rig lands, how its `rivet load` runs, and the second client that reads it back.
pub struct Warehouse {
    pub kind: WarehouseKind,
    bq: Option<BqLive>,
    sf: Option<SfLive>,
    ch: Option<ChDatabase>,
    stages: Stages,
    guards: Vec<Box<dyn std::any::Any>>,
}

/// An integer BigQuery, ClickHouse and Snowflake each render their own way (a number, or a number in a string).
fn to_i64(v: &serde_json::Value) -> i64 {
    match v {
        serde_json::Value::Number(n) => n.as_i64().unwrap_or_else(|| panic!("not an integer: {n}")),
        serde_json::Value::String(s) => s
            .trim()
            .parse::<f64>()
            .map(crate::common::i64_trunc)
            .unwrap_or_else(|_| panic!("not an integer: {s:?}")),
        other @ (serde_json::Value::Null
        | serde_json::Value::Bool(_)
        | serde_json::Value::Array(_)
        | serde_json::Value::Object(_)) => panic!("not an integer: {other}"),
    }
}

impl WarehouseKind {
    /// Declare the batch source of `engine`, the stand entries this warehouse runs on and `N` as the cell's needs, and hand back `N`'s handles.
    pub fn needs_source<N: Needs>(self, engine: SourceType) -> N::Held {
        match self {
            WarehouseKind::ClickHouse => needs_source::<(N, OnClickHouse)>(engine).0,
            WarehouseKind::DuckDb
            | WarehouseKind::BigQuery
            | WarehouseKind::Snowflake
            | WarehouseKind::Iceberg => needs_source::<N>(engine),
        }
    }

    /// [`WarehouseKind::needs_source`] of a stream: the stream source of `engine` in place of its batch source.
    pub fn needs_stream<N: Needs>(self, engine: SourceType) -> N::Held {
        match self {
            WarehouseKind::ClickHouse => needs_stream::<(N, OnClickHouse)>(engine).0,
            WarehouseKind::DuckDb
            | WarehouseKind::BigQuery
            | WarehouseKind::Snowflake
            | WarehouseKind::Iceberg => needs_stream::<N>(engine),
        }
    }
}

impl Warehouse {
    /// The stand's warehouse of `kind` for a cell labelled `label`, or `None` (a named skip) when its credential is absent.
    pub fn of(kind: WarehouseKind, label: &str) -> Option<Self> {
        let mut w = Warehouse {
            kind,
            bq: None,
            sf: None,
            ch: None,
            stages: Stages::default(),
            guards: Vec::new(),
        };
        match kind {
            WarehouseKind::DuckDb | WarehouseKind::Iceberg => {}
            WarehouseKind::ClickHouse => {
                ensure_gcs_bucket(CH_BUCKET);
                let db = unique_name(label);
                w.ch = Some(ChDatabase::created(CLICKHOUSE_HTTP_URL.get(), &db, ""));
            }
            WarehouseKind::BigQuery => w.bq = Some(BqLive::from_env(label)?),
            WarehouseKind::Snowflake => w.sf = Some(SfLive::from_env(label)?),
        }
        Some(w)
    }

    /// A ClickHouse database that the stand's server and the one at `replica_url` hold as two replicas of one `Replicated` database.
    pub fn on_two_replicas(label: &str, replica_url: &str) -> Self {
        ensure_gcs_bucket(CH_BUCKET);
        let db = unique_name(label);
        let engine = format!(
            "ENGINE = Replicated('/clickhouse/databases/{db}', '{{shard}}', '{{replica}}')"
        );
        let here = ChDatabase::created(CLICKHOUSE_HTTP_URL.get(), &db, &engine);
        let there = ChDatabase::created(replica_url, &db, &engine);
        Warehouse {
            kind: WarehouseKind::ClickHouse,
            bq: None,
            sf: None,
            ch: Some(here),
            stages: Stages::default(),
            guards: vec![Box::new(there)],
        }
    }

    /// `(key, value)` integer pairs over the parts the Success manifests under `dir` declare, read by the rig oracle's DuckDB: every run's, or the newest run's alone (`latest`). `value` is a column, or `=` and a SQL expression.
    pub fn declared_pairs(
        dir: &std::path::Path,
        key: &str,
        value: &str,
        latest: bool,
    ) -> Vec<(i64, i64)> {
        verify::declared_pairs(dir, key, value, latest)
    }

    /// `(key, value)` of every row of the Iceberg table at `url` in the stand's MinIO, sorted.
    pub fn minio_pairs(url: &str, key: &str, value: &str) -> Vec<(i64, i64)> {
        verify::minio_table_pairs(url, key, value)
    }

    /// The column types the rig oracle's DuckDB reads the Iceberg table at `dir` with, and how many rows the table and its files do not share.
    pub fn table_types(dir: &std::path::Path) -> (std::collections::HashMap<String, String>, u64) {
        verify::table_types(dir)
    }

    /// Whether this warehouse has a load leg at all (the local destination is what the run wrote).
    pub fn loads(&self) -> bool {
        self.kind != WarehouseKind::DuckDb
    }

    /// `rig` landing in this warehouse: its destination and its `load:` line keyed on `pk`.
    pub fn shape(&self, rig: Rig, pk: &str) -> Rig {
        self.shape_layout(rig, pk, ", layout: log_view")
    }

    /// `shape` with `layout: base_buffer` (a base table and a buffer); not for ClickHouse.
    pub fn shape_base_buffer(&self, rig: Rig, pk: &str) -> Rig {
        assert_ne!(
            self.kind,
            WarehouseKind::ClickHouse,
            "ClickHouse has no compact"
        );
        self.shape_layout(rig, pk, ", layout: base_buffer")
    }

    fn shape_layout(&self, rig: Rig, pk: &str, layout: &str) -> Rig {
        match self.kind {
            WarehouseKind::DuckDb => rig,
            WarehouseKind::Iceberg => rig.top_line(&format!(
                "load: {{ target: iceberg, pk: [{pk}], cleanup_source: true }}"
            )),
            WarehouseKind::ClickHouse => rig
                .dest_gcs(CH_BUCKET, &self.stages.fresh(), FAKE_GCS_ENDPOINT)
                .top_line(&self.clickhouse_load_line(CLICKHOUSE_HTTP_URL.get(), pk)),
            WarehouseKind::BigQuery => {
                let bq = self.bq.as_ref().expect("a BigQuery dataset");
                let layout = if layout.contains("base_buffer") {
                    layout
                } else {
                    ""
                };
                rig.dest_gcs_live(&bq.bucket, &bq.prefix)
                    .top_line(&bq.load_line(&format!(", pk: [{pk}]{layout}")))
            }
            WarehouseKind::Snowflake => {
                let sf = self.sf.as_ref().expect("a Snowflake schema");
                rig.dest_gcs_live(&sf.bucket, &sf.prefix)
                    .top_line(&sf.load_line(&format!(", pk: [{pk}]{layout}")))
            }
        }
    }

    /// `rig` staging under a prefix it has not used yet, the rest of its config as it was.
    pub fn restage(&self, rig: &mut Rig) {
        let (bucket, prefix) = match self.kind {
            WarehouseKind::DuckDb => panic!("the local destination has no load"),
            WarehouseKind::Iceberg => panic!("a table lives where its parts are staged"),
            WarehouseKind::ClickHouse => {
                return rig
                    .rebuilt(|r| r.dest_gcs(CH_BUCKET, &self.stages.fresh(), FAKE_GCS_ENDPOINT));
            }
            WarehouseKind::BigQuery => {
                let bq = self.bq.as_ref().expect("BigQuery");
                (
                    bq.bucket.clone(),
                    format!("{}/{}", bq.prefix, unique_name("again")),
                )
            }
            WarehouseKind::Snowflake => {
                let sf = self.sf.as_ref().expect("Snowflake");
                (
                    sf.bucket.clone(),
                    format!("{}/{}", sf.prefix, unique_name("again")),
                )
            }
        };
        rig.rebuilt(|r| r.dest_gcs_live(&bucket, &prefix));
    }

    /// What is dropped and staged anew to deliver the whole `table` again: its table and change log, and a prefix `rig` has not used yet.
    pub fn start_over(&self, rig: &mut Rig, table: &str) {
        let changes = format!("{table}__changes");
        match self.kind {
            WarehouseKind::DuckDb => panic!("the local destination has no load"),
            WarehouseKind::Iceberg => {
                let fresh = rig.out_dir().with_file_name(unique_name("again"));
                return rig.rebuilt(|r| r.dest_path(fresh));
            }
            WarehouseKind::ClickHouse => {
                for name in [table, &changes] {
                    clickhouse_drop(&format!("{}.{name}", self.database()));
                }
            }
            WarehouseKind::BigQuery => {
                drop(
                    self.bq
                        .as_ref()
                        .expect("BigQuery")
                        .cleanup(&[table, &changes]),
                );
            }
            WarehouseKind::Snowflake => {
                drop(self.sf.as_ref().expect("Snowflake").cleanup(&[table]));
            }
        }
        self.restage(rig);
    }

    /// TRUNCATE the change log of `table`, through the second client.
    pub fn empty_log(&self, table: &str) {
        let changes = format!("{table}__changes");
        match self.kind {
            WarehouseKind::DuckDb | WarehouseKind::Iceberg => {
                panic!("{:?} has no change log", self.kind)
            }
            WarehouseKind::ClickHouse => {
                clickhouse_run_sql_json(&format!("TRUNCATE TABLE {}.{changes}", self.database()));
            }
            WarehouseKind::BigQuery => {
                let bq = self.bq.as_ref().expect("BigQuery");
                let (project, dataset) = (&bq.project, &bq.dataset);
                bq.exec(&format!("TRUNCATE TABLE `{project}.{dataset}.{changes}`"));
            }
            WarehouseKind::Snowflake => {
                let sf = self.sf.as_ref().expect("Snowflake");
                sf.exec(&format!("TRUNCATE TABLE {}", sf.fq(&changes)));
            }
        }
    }

    /// Drop `table`, through the second client.
    pub fn drop_table(&self, table: &str) {
        let drop = |fq: &str| format!("DROP TABLE {fq}");
        match self.kind {
            WarehouseKind::DuckDb | WarehouseKind::Iceberg => {
                panic!("{:?} holds files, not a table to drop", self.kind)
            }
            WarehouseKind::ClickHouse => {
                clickhouse_run_sql_json(&drop(&format!("{}.{table}", self.database())));
            }
            WarehouseKind::BigQuery => {
                let bq = self.bq.as_ref().expect("BigQuery");
                bq.exec(&drop(&format!("`{}.{}.{table}`", bq.project, bq.dataset)));
            }
            WarehouseKind::Snowflake => {
                let sf = self.sf.as_ref().expect("Snowflake");
                sf.exec(&drop(&sf.fq(table)));
            }
        }
    }

    /// The ClickHouse `load:` line over `url`, keyed on `pk`.
    pub fn clickhouse_load_line(&self, url: &str, pk: &str) -> String {
        format!(
            "load: {{ target: clickhouse, url: \"{url}\", database: {}, \
             user: {CLICKHOUSE_USER}, password_env: {CH_PASSWORD_ENV}, pk: [{pk}] }}",
            self.ch.as_ref().expect("a ClickHouse database").0
        )
    }

    /// The config `text` with every export landing in the ClickHouse stage and a `load:` block keyed on `pk`, as the operator edits a config `rivet init` wrote.
    pub fn shape_config(&self, text: &str, pk: &str) -> String {
        let yaml = |text: &str| -> serde_yaml_ng::Value {
            serde_yaml_ng::from_str(text).expect("a config is YAML")
        };
        let mut config = yaml(text);
        let stage = self.stages.fresh();
        for export in config["exports"].as_sequence_mut().expect("exports") {
            let name = export["name"].as_str().expect("an export's name");
            export["destination"] = yaml(&format!(
                "{{ type: gcs, bucket: {CH_BUCKET}, prefix: {stage}/{name}/, \
                 endpoint: \"{FAKE_GCS_ENDPOINT}\", allow_anonymous: true }}"
            ));
        }
        let load = yaml(&self.clickhouse_load_line(CLICKHOUSE_HTTP_URL.get(), pk));
        config["load"] = load["load"].clone();
        serde_yaml_ng::to_string(&config).expect("a config renders")
    }

    /// `rig`'s ClickHouse `load:` line pointed at `url`, over the same config and state.
    pub fn repoint_clickhouse_url(&self, rig: &mut Rig, pk: &str, url: &str) {
        assert_eq!(self.kind, WarehouseKind::ClickHouse);
        rig.replace_top_line("load:", &self.clickhouse_load_line(url, pk));
    }

    /// `rig`'s ClickHouse `load:` line logging in as `user`, over the same config and state.
    pub fn load_as_clickhouse_user(&self, rig: &mut Rig, pk: &str, user: &str) {
        let line = self.clickhouse_load_line(CLICKHOUSE_HTTP_URL.get(), pk);
        let own = format!("user: {CLICKHOUSE_USER},");
        rig.replace_top_line("load:", &line.replace(&own, &format!("user: {user},")));
    }

    /// The database a cell's ClickHouse tables land in.
    pub fn database(&self) -> &str {
        &self.ch.as_ref().expect("a ClickHouse database").0
    }

    /// Create this cell's ClickHouse database on the server at `url` too, dropped with the cell.
    pub fn also_at(&mut self, url: &str) {
        let twin = ChDatabase::created(url, self.database(), "");
        self.guards.push(Box::new(twin));
    }

    /// Drop `table` and its change log when the cell ends, however it ends.
    pub fn adopt(&mut self, table: &str) {
        let changes = format!("{table}__changes");
        match self.kind {
            WarehouseKind::BigQuery => {
                let guard = self
                    .bq
                    .as_ref()
                    .expect("BigQuery")
                    .cleanup(&[table, &changes]);
                self.guards.push(Box::new(guard));
            }
            WarehouseKind::Snowflake => {
                let guard = self.sf.as_ref().expect("Snowflake").cleanup(&[table]);
                self.guards.push(Box::new(guard));
            }
            WarehouseKind::DuckDb | WarehouseKind::ClickHouse | WarehouseKind::Iceberg => {}
        }
    }

    /// The environment `rivet load` needs for this warehouse's `load:` line.
    pub fn load_envs(&self) -> Vec<(&'static str, &'static str)> {
        match self.kind {
            WarehouseKind::ClickHouse => vec![(CH_PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())],
            WarehouseKind::DuckDb
            | WarehouseKind::BigQuery
            | WarehouseKind::Snowflake
            | WarehouseKind::Iceberg => Vec::new(),
        }
    }

    /// `rivet load` through `rig`, which must succeed; everything it said.
    pub fn load(&self, rig: &Rig) -> String {
        if !self.loads() {
            return String::new();
        }
        let out = rig.load_args_env(&[], &self.load_envs());
        let said = format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(
            out.status.success(),
            "rivet load into {:?} failed:\n{said}",
            self.kind
        );
        said
    }

    /// Have ClickHouse merge the parts of the change log of `table`, which it otherwise does at a time of its own.
    pub fn merge_change_log(&self, table: &str) {
        let db = &self.ch.as_ref().expect("ClickHouse").0;
        clickhouse_run_sql_json(&format!("OPTIMIZE TABLE {db}.{table}__changes FINAL"));
    }

    /// What the warehouse holds under `table` and its change log, by metadata alone (kinds, row counts, modification stamps; the local parts by name and size): equal before and after a cycle means the cycle wrote nothing there.
    pub fn fingerprint(&self, rig: &Rig, table: &str) -> String {
        let changes = format!("{table}__changes");
        match self.kind {
            WarehouseKind::DuckDb | WarehouseKind::Iceberg => {
                let metadata = rig.out_dir().join("metadata");
                let listed = match self.kind == WarehouseKind::Iceberg {
                    true if metadata.is_dir() => files_under(&metadata),
                    true => Vec::new(),
                    false => files_with_extension(&rig.out_dir(), "parquet"),
                };
                let mut parts: Vec<String> = listed
                    .iter()
                    .map(|p| {
                        let len = std::fs::metadata(p).map(|m| m.len()).unwrap_or(0);
                        format!(
                            "{} {len}",
                            p.file_name().unwrap_or_default().to_string_lossy()
                        )
                    })
                    .collect();
                parts.sort();
                parts.join("\n")
            }
            WarehouseKind::ClickHouse => {
                let db = &self.ch.as_ref().expect("ClickHouse").0;
                clickhouse_run_sql_json(&format!(
                    "SELECT t.name AS name, t.engine AS engine, p.parts AS parts, p.rows AS rows, p.stamp AS stamp \
                     FROM system.tables t LEFT JOIN (SELECT database, table, count() AS parts, sum(rows) AS rows, \
                     max(modification_time) AS stamp FROM system.parts WHERE active GROUP BY database, table) p \
                     ON p.database = t.database AND p.table = t.name \
                     WHERE t.database = '{db}' AND t.name IN ('{table}', '{changes}') ORDER BY t.name"
                ))
                .iter()
                .map(|r| r.to_string())
                .collect::<Vec<_>>()
                .join("\n")
            }
            WarehouseKind::BigQuery => {
                let bq = self.bq.as_ref().expect("BigQuery");
                [table, changes.as_str()]
                    .iter()
                    .map(|t| match bq.read_bq_table_type(t) {
                        None => format!("{t}: absent"),
                        Some(kind) => {
                            let meta = bq.read_bq_meta(t);
                            format!(
                                "{t}: {kind} rows={} modified={}",
                                meta["numRows"], meta["lastModifiedTime"]
                            )
                        }
                    })
                    .collect::<Vec<_>>()
                    .join("\n")
            }
            WarehouseKind::Snowflake => {
                let sf = self.sf.as_ref().expect("Snowflake");
                sf.read(&format!(
                    "SELECT table_name, table_type, row_count, last_altered FROM {}.INFORMATION_SCHEMA.TABLES \
                     WHERE table_schema = '{}' AND table_name IN ('{}', '{}') ORDER BY table_name",
                    sf.database(),
                    sf.schema().to_uppercase(),
                    table.to_uppercase(),
                    changes.to_uppercase()
                ))
                .iter()
                .map(|r| format!("{r:?}"))
                .collect::<Vec<_>>()
                .join("\n")
            }
        }
    }

    /// `(key, value)` of every row of `table` through the second client, sorted; `live` keeps only rows not flagged `__is_deleted` (a change-log view), `whole` reads the newest run alone on the local destination (a whole-table run's current state).
    pub fn pairs(
        &self,
        rig: &Rig,
        table: &str,
        key: &str,
        value: &str,
        live: bool,
        whole: bool,
    ) -> Vec<(i64, i64)> {
        match self.kind {
            WarehouseKind::DuckDb => verify::declared_pairs(&rig.out_dir(), key, value, whole),
            WarehouseKind::Iceberg => verify::table_pairs(&rig.out_dir(), key, value),
            WarehouseKind::ClickHouse | WarehouseKind::BigQuery | WarehouseKind::Snowflake => {
                self.loaded_pairs(table, key, value, live)
            }
        }
    }

    /// [`Warehouse::pairs`] of a table `rivet load` wrote. Not for the local destination.
    pub fn loaded_pairs(&self, table: &str, key: &str, value: &str, live: bool) -> Vec<(i64, i64)> {
        let filter = if live { " WHERE NOT __is_deleted" } else { "" };
        let mut rows: Vec<(i64, i64)> = match self.kind {
            WarehouseKind::DuckDb | WarehouseKind::Iceberg => {
                panic!("{:?} is read where the rig landed it", self.kind)
            }
            WarehouseKind::ClickHouse => clickhouse_run_sql_json(&format!(
                "SELECT {key} AS k, {value} AS v FROM {}.{table}{filter}",
                self.ch.as_ref().expect("ClickHouse").0
            ))
            .iter()
            .map(|r| (to_i64(&r["k"]), to_i64(&r["v"])))
            .collect(),
            WarehouseKind::BigQuery => {
                let bq = self.bq.as_ref().expect("BigQuery");
                bq.read_bq_rows(&format!(
                    "SELECT {key} AS k, {value} AS v FROM `{}.{}.{table}`{filter}",
                    bq.project, bq.dataset
                ))
                .iter()
                .map(|r| (to_i64(&r["k"]), to_i64(&r["v"])))
                .collect()
            }
            WarehouseKind::Snowflake => {
                let sf = self.sf.as_ref().expect("Snowflake");
                sf.read(&format!(
                    "SELECT {key} AS k, {value} AS v FROM {}{filter}",
                    sf.fq(table)
                ))
                .iter()
                .map(|r| (to_i64(&r[0]), to_i64(&r[1])))
                .collect()
            }
        };
        rows.sort_unstable();
        rows
    }

    /// [`Warehouse::texts`] of `table` wherever `rig` landed it. Not for the local destination.
    pub fn landed_texts(
        &self,
        rig: &Rig,
        table: &str,
        key: &str,
        value: &str,
    ) -> Vec<(i64, Option<String>)> {
        match self.kind {
            WarehouseKind::Iceberg => verify::table_texts(&rig.out_dir(), key, value),
            WarehouseKind::DuckDb
            | WarehouseKind::ClickHouse
            | WarehouseKind::BigQuery
            | WarehouseKind::Snowflake => self.texts(table, key, value),
        }
    }

    /// `(key, text)` of every row of `table` through the second client, sorted by key; a NULL reads as `None`. Not for the local destination.
    pub fn texts(&self, table: &str, key: &str, value: &str) -> Vec<(i64, Option<String>)> {
        let text = |v: &serde_json::Value| match v {
            serde_json::Value::Null => None,
            serde_json::Value::String(s) => Some(s.clone()),
            other @ (serde_json::Value::Bool(_)
            | serde_json::Value::Number(_)
            | serde_json::Value::Array(_)
            | serde_json::Value::Object(_)) => panic!("not text: {other}"),
        };
        let mut rows: Vec<(i64, Option<String>)> = match self.kind {
            WarehouseKind::DuckDb | WarehouseKind::Iceberg => {
                panic!("{:?} is read where the rig landed it", self.kind)
            }
            WarehouseKind::ClickHouse => clickhouse_run_sql_json(&format!(
                "SELECT {key} AS k, {value} AS v FROM {}.{table}",
                self.ch.as_ref().expect("ClickHouse").0
            ))
            .iter()
            .map(|r| (to_i64(&r["k"]), text(&r["v"])))
            .collect(),
            WarehouseKind::BigQuery => {
                let bq = self.bq.as_ref().expect("BigQuery");
                bq.read_bq_rows(&format!(
                    "SELECT {key} AS k, {value} AS v FROM `{}.{}.{table}`",
                    bq.project, bq.dataset
                ))
                .iter()
                .map(|r| (to_i64(&r["k"]), text(&r["v"])))
                .collect()
            }
            WarehouseKind::Snowflake => {
                let sf = self.sf.as_ref().expect("Snowflake");
                sf.read(&format!(
                    "SELECT {key} AS k, {value} AS v FROM {}",
                    sf.fq(table)
                ))
                .iter()
                .map(|r| (to_i64(&r[0]), text(&r[1])))
                .collect()
            }
        };
        rows.sort_unstable();
        rows
    }

    /// Rename the column `from` of the Iceberg table at `dir` to `to` as Spark's `RENAME COLUMN` does: a new version whose schema has the new name under the same id, and whose name mapping has both.
    pub fn rename_iceberg_column(dir: &std::path::Path, from: &str, to: &str) {
        let meta = dir.join("metadata");
        let hint = meta.join("version-hint.text");
        let version: u64 = std::fs::read_to_string(&hint).unwrap().parse().unwrap();
        let path = |v: u64| meta.join(format!("v{v}.metadata.json"));
        let text = std::fs::read_to_string(path(version)).unwrap();
        let mut table: serde_json::Value = serde_json::from_str(&text).unwrap();
        let current = table["current-schema-id"].clone();
        let schemas = table["schemas"].as_array_mut().unwrap();
        let now = schemas
            .iter()
            .map(|s| to_i64(&s["schema-id"]))
            .max()
            .unwrap()
            + 1;
        let mut schema = schemas
            .iter()
            .find(|s| s["schema-id"] == current)
            .expect("the current schema")
            .clone();
        schema["schema-id"] = now.into();
        let fields = schema["fields"].as_array_mut().unwrap();
        let column = fields.iter_mut().find(|f| f["name"] == from);
        let column = column.unwrap_or_else(|| panic!("the table has no column {from}"));
        column["name"] = to.into();
        let id = column["id"].clone();
        schemas.push(schema);
        table["current-schema-id"] = now.into();
        let mapping = &mut table["properties"]["schema.name-mapping.default"];
        let mut names: serde_json::Value = serde_json::from_str(mapping.as_str().unwrap()).unwrap();
        let entry = names.as_array_mut().unwrap();
        let entry = entry.iter_mut().find(|e| e["field-id"] == id).unwrap();
        let held = entry["names"].as_array_mut().unwrap();
        if !held.iter().any(|n| n == to) {
            held.push(to.into());
        }
        *mapping = names.to_string().into();
        std::fs::write(path(version + 1), table.to_string()).unwrap();
        std::fs::write(hint, (version + 1).to_string()).unwrap();
    }

    /// Set every time the Iceberg table at `dir` and the copies of the run manifests beside it name to `days` earlier.
    pub fn age(dir: &std::path::Path, days: i64) {
        let by = days * 86_400_000;
        let mut files = files_under(dir);
        files.retain(|f| f.extension().is_some_and(|e| e == "json"));
        files.retain(|f| f.file_name().is_none_or(|n| n != "manifest.json"));
        for path in files {
            let text = std::fs::read_to_string(&path).unwrap();
            let mut doc: serde_json::Value = serde_json::from_str(&text).unwrap();
            let mut left = vec![&mut doc];
            while let Some(at) = left.pop() {
                if let serde_json::Value::Array(items) = at {
                    left.extend(items);
                } else if let serde_json::Value::Object(fields) = at {
                    for (name, value) in fields {
                        if ["last-updated-ms", "timestamp-ms"].contains(&name.as_str()) {
                            *value = (to_i64(value) - by).into();
                        } else if ["started_at", "finished_at"].contains(&name.as_str()) {
                            let at = value.as_str().unwrap();
                            let at = chrono::DateTime::parse_from_rfc3339(at).unwrap();
                            let at = at - chrono::TimeDelta::days(days);
                            *value = at.to_rfc3339().into();
                        } else {
                            left.push(value);
                        }
                    }
                }
            }
            std::fs::write(&path, doc.to_string()).unwrap();
        }
    }

    /// `(rows, distinct keys)` of the change log `<table>__changes`, or of `table` itself where no log exists (a whole-table layout); `whole` as in [`Warehouse::pairs`].
    pub fn log_rows(&self, rig: &Rig, table: &str, key: &str, whole: bool) -> (i64, i64) {
        let changes = format!("{table}__changes");
        let log = match self.kind {
            WarehouseKind::DuckDb => {
                let pairs = verify::declared_pairs(&rig.out_dir(), key, key, whole);
                let distinct: std::collections::BTreeSet<i64> =
                    pairs.iter().map(|(k, _)| *k).collect();
                return (
                    i64::try_from(pairs.len()).unwrap(),
                    i64::try_from(distinct.len()).unwrap(),
                );
            }
            WarehouseKind::Iceberg => false,
            WarehouseKind::ClickHouse => {
                let db = &self.ch.as_ref().expect("ClickHouse").0;
                let found = clickhouse_run_sql_json(&format!(
                    "SELECT count() AS n FROM system.tables WHERE database = '{db}' AND name = '{changes}'"
                ));
                to_i64(&found[0]["n"]) > 0
            }
            WarehouseKind::BigQuery => self
                .bq
                .as_ref()
                .expect("BigQuery")
                .read_bq_table_type(&changes)
                .is_some(),
            WarehouseKind::Snowflake => self
                .sf
                .as_ref()
                .expect("Snowflake")
                .kind(&changes)
                .is_some(),
        };
        let relation = if log { changes.as_str() } else { table };
        let pairs = self.pairs(rig, relation, key, key, false, whole);
        let distinct: std::collections::BTreeSet<i64> = pairs.iter().map(|(k, _)| *k).collect();
        (
            i64::try_from(pairs.len()).unwrap(),
            i64::try_from(distinct.len()).unwrap(),
        )
    }
}
