//! `rivet load` over a run whose parts are not the ones its manifest declares: a lost part is refused before any write, a part holding fewer rows fails before the table is replaced, and the remedy delivers the source.

use crate::common::need::*;
use crate::common::*;
use crate::live_three_cycles::cdc_scenario;
use rivet::config::SourceType;
use std::any::Any;
use std::ops::RangeInclusive;

const BUCKET: &str = "rivet-qa-load-parts";
const SHORT: Refused = Refused::by_code("RIVET_LOAD_COUNT_MISMATCH", 3);
const GONE: Refused = Refused::by_code("RIVET_LOAD_RUN_NOT_LOADABLE", 5);
/// Rows each of a cell's two batch runs finds new at the source.
const ROWS: i64 = 600;

/// The export pipeline a cell loses a part of.
#[derive(Clone, Copy, Debug)]
enum Pipeline {
    Full,
    Chunked,
    Incremental,
    Keyset,
}

impl Pipeline {
    /// `rig` staged for this pipeline on `e`, every run in several parts.
    fn stage(self, e: SqlEngine, rig: Rig) -> Rig {
        let small = ["max_file_size: 4KB", "tuning: {batch_size: 100}"];
        match self {
            Pipeline::Full => e.staged(rig, "full", &small),
            Pipeline::Chunked => e.staged(rig, "chunked", &["chunk_column: id", "chunk_size: 100"]),
            Pipeline::Incremental => e.staged(
                rig,
                "incremental",
                &[&["cursor_column: id"], small.as_slice()].concat(),
            ),
            Pipeline::Keyset => e.staged(
                rig,
                "chunked",
                &[
                    "chunk_by_key: id",
                    "chunk_size: 100",
                    "chunk_checkpoint: true",
                    "keyset_incremental: true",
                ],
            ),
        }
    }

    /// Whether a run reads only the rows past the last one.
    fn continues(self) -> bool {
        matches!(self, Pipeline::Incremental | Pipeline::Keyset)
    }
}

/// A batch export of `kind` into ClickHouse and the way to add rows at its source.
struct Delivery {
    w: Warehouse,
    rig: Rig,
    prefix: String,
    table: String,
    key: &'static str,
    value: &'static str,
    /// The value the source holds beside a key.
    factor: i64,
    insert: Box<dyn Fn(RangeInclusive<i64>)>,
    _source: Box<dyn Any>,
}

impl Delivery {
    /// The export of an empty source of `kind`, or `None` when the stand has no ClickHouse.
    fn of(kind: SourceType, state: &StateCell, pipeline: Pipeline) -> Option<Delivery> {
        state.needs_source::<(ClickHouse, FakeGcs)>(kind);
        ensure_gcs_bucket(BUCKET);
        let mut w = Warehouse::of(WarehouseKind::ClickHouse, "lostpart")?;
        let (rig, table, key, value, factor, insert, source): (_, _, _, _, _, Box<dyn Fn(_)>, _) =
            match LiveSource::of(kind) {
                LiveSource::Sql(e) => {
                    let (table, guard) = e.range_table("lostpart");
                    let (key, value) = match e.folds_upper() {
                        true => ("ID", "EXT_ID"),
                        false => ("id", "ext_id"),
                    };
                    let rig = pipeline.stage(e, e.rig(&table));
                    let into = table.clone();
                    let insert = move |ids| e.insert(&into, ids, 10, Some(1));
                    (rig, table, key, value, 10, Box::new(insert), guard)
                }
                LiveSource::Mongo => {
                    let db = unique_name("lostpart");
                    let coll = unique_name("lostpart");
                    let url = mongo_url(kind, &db);
                    let rig = Rig::mongo_batch(&coll)
                        .source_url(&url)
                        .mongo("page_size: 100");
                    let (m, into) = (MongoTest::connect_url(&url, &db), coll.clone());
                    let guard = MongoCollection {
                        db: MongoTest::connect_url(&url, &db),
                        name: coll.clone(),
                    };
                    let insert = move |ids: RangeInclusive<i64>| {
                        m.append_int_id(&into, *ids.start(), ids.end() - ids.start() + 1);
                    };
                    let guard: Box<dyn Any> = Box::new(guard);
                    (rig, coll, "_id", "_id", 1, Box::new(insert), guard)
                }
            };
        w.adopt(&table);
        let prefix = unique_name("lostpart");
        let rig = w
            .shape(state.rig(rig), key)
            .dest_gcs(BUCKET, &prefix, FAKE_GCS_ENDPOINT);
        Some(Delivery {
            w,
            rig,
            prefix,
            table,
            key,
            value,
            factor,
            insert,
            _source: source,
        })
    }

    /// The `(key, value)` rows ClickHouse serves.
    fn served(&self) -> Vec<(i64, i64)> {
        self.w
            .pairs(&self.rig, &self.table, self.key, self.value, false, false)
    }

    /// The rows the source holds once `1..=last` are inserted.
    fn source(&self, last: i64) -> Vec<(i64, i64)> {
        (1..=last).map(|i| (i, i * self.factor)).collect()
    }
}

/// The Parquet objects under `prefix`.
fn parts_under(prefix: &str) -> Vec<String> {
    fake_gcs_names(BUCKET, prefix)
        .into_iter()
        .filter(|n| n.ends_with(".parquet"))
        .collect()
}

/// Run `rig`, which delivers under `prefix`; the several parts that run wrote.
fn run_in_parts(rig: &Rig, prefix: &str) -> Vec<String> {
    let before = parts_under(prefix);
    rig.run_ok();
    let wrote: Vec<String> = parts_under(prefix)
        .into_iter()
        .filter(|p| !before.contains(p))
        .collect();
    assert!(wrote.len() >= 3, "the run wrote several parts: {wrote:?}");
    wrote
}

/// Run `rig` and delete one middle part that run wrote; the deleted object's name.
fn run_and_lose_a_part(rig: &Rig, prefix: &str) -> String {
    let wrote = run_in_parts(rig, prefix);
    let lost = wrote[wrote.len() / 2].clone();
    assert_eq!(fake_gcs_delete_prefix(BUCKET, &lost), 1, "{lost}");
    lost
}

/// Run `rig` and overwrite the part of most rows with the one of fewest; how many rows the run's parts are then short of.
fn run_and_shorten_a_part(rig: &Rig, prefix: &str) -> usize {
    let rows = |part: &String| fake_gcs_parquet_total_rows(BUCKET, part);
    let mut parts: Vec<(usize, String)> = run_in_parts(rig, prefix)
        .into_iter()
        .map(|p| (rows(&p), p))
        .collect();
    parts.sort();
    let ((fewest, short), (most, full)) = (&parts[0], &parts[parts.len() - 1]);
    assert!(fewest < most, "two parts differ in rows: {parts:?}");
    fake_gcs_put(BUCKET, full, &fake_gcs_bytes(BUCKET, short));
    assert_eq!(rows(full), *fewest, "{full} now holds the rows of {short}");
    most - fewest
}

/// Point `rig` at a `destination.prefix` nothing was written to.
fn into_a_new_prefix(rig: &mut Rig) {
    rig.rebuilt(|r| r.dest_gcs(BUCKET, &unique_name("lostpart"), FAKE_GCS_ENDPOINT));
}

/// Every object of the cell's ClickHouse database: its name, engine, identity and rows (a background merge changes none of them).
fn objects(table: &str) -> Vec<serde_json::Value> {
    clickhouse_run_sql_json(&format!(
        "SELECT name, engine, toString(uuid) AS id, total_rows FROM system.tables WHERE database = \
         (SELECT any(database) FROM system.tables WHERE name = '{table}') ORDER BY name"
    ))
}

/// Two loads in a row refuse over `lost`, name it, and leave ClickHouse's objects as they were.
fn refused_twice(w: &Warehouse, rig: &Rig, table: &str, lost: &str) {
    let before = objects(table);
    assert!(!before.is_empty(), "the first load made `{table}`");
    for attempt in 1..=2 {
        let out = rig.load_args_env(&[], &w.load_envs());
        assert_refused(&out, GONE);
        let said = String::from_utf8_lossy(&out.stderr).into_owned();
        assert!(
            said.contains(lost) && said.contains("nothing was written to the target"),
            "load {attempt} names the lost part {lost}:\n{said}"
        );
        assert_eq!(
            objects(table),
            before,
            "refused load {attempt} writes nothing to the warehouse"
        );
    }
}

/// Load a whole run, lose one part of the next: the load refuses twice with the table unchanged, and the printed remedy of `pipeline` delivers the source, once more after an idle load.
fn a_lost_part_stops_the_load(kind: SourceType, state: &StateCell, pipeline: Pipeline) {
    let Some(mut d) = Delivery::of(kind, state, pipeline) else {
        return;
    };
    (d.insert)(1..=ROWS);
    d.rig.run_ok();
    d.w.load(&d.rig);
    assert_eq!(d.served(), d.source(ROWS), "the first load is the source");

    (d.insert)(ROWS + 1..=2 * ROWS);
    let lost = run_and_lose_a_part(&d.rig, &d.prefix);
    refused_twice(&d.w, &d.rig, &d.table, &lost);
    assert_eq!(
        d.served(),
        d.source(ROWS),
        "the table keeps what the last good load served"
    );

    if pipeline.continues() {
        into_a_new_prefix(&mut d.rig);
        let reset = d
            .rig
            .cli(&["state", "reset", "--export", d.rig.export_name()]);
        assert!(reset.status.success(), "state reset: {reset:?}");
    }
    d.rig.run_ok();
    d.w.load(&d.rig);
    assert_eq!(
        d.served(),
        d.source(2 * ROWS),
        "the printed remedy delivers the source, one row per key"
    );
    d.w.load(&d.rig);
    assert_eq!(d.served(), d.source(2 * ROWS), "a load after it adds none");
}

/// Load a whole run, shorten one part of the next: the load fails twice on the warehouse's own count with the table and its identity unchanged and no staged copy left, and `rivet run`, then load delivers the source.
fn a_short_part_leaves_the_table(kind: SourceType, state: &StateCell, pipeline: Pipeline) {
    let Some(mut d) = Delivery::of(kind, state, pipeline) else {
        return;
    };
    d.rig
        .rebuilt(crate::live_clickhouse_load::whose_load_fails_after_a_write);
    (d.insert)(1..=ROWS);
    d.rig.run_ok();
    d.w.load(&d.rig);
    assert_eq!(d.served(), d.source(ROWS), "the first load is the source");

    let last = 2 * ROWS + 50;
    (d.insert)(ROWS + 1..=last);
    let short = run_and_shorten_a_part(&d.rig, &d.prefix);
    let declared = usize::try_from(last).expect("rows");
    let counted = format!(
        "counted {} staged rows, expected {declared}",
        declared - short
    );
    let before = objects(&d.table);
    for attempt in 1..=2 {
        let out = d.rig.load_args_env(&[], &d.w.load_envs());
        assert_refused(&out, SHORT);
        assert_eq!(
            d.served(),
            d.source(ROWS),
            "failed load {attempt} leaves what the last good load served"
        );
        assert_eq!(
            objects(&d.table),
            before,
            "failed load {attempt} replaces no table and leaves no staged copy"
        );
        let said = String::from_utf8_lossy(&out.stderr).into_owned();
        assert!(
            said.contains(&counted) && said.contains("the table was not replaced"),
            "load {attempt} says `{counted}`:\n{said}"
        );
    }

    d.rig.run_ok();
    d.w.load(&d.rig);
    assert_eq!(d.served(), d.source(last), "a new run delivers the source");
}

/// A full export, one part of which holds fewer rows than its manifest declares.
fn a_full_load_over_a_short_part(kind: SourceType, state: &StateCell) {
    a_short_part_leaves_the_table(kind, state, Pipeline::Full);
}

/// A range-chunked export, one part of which holds fewer rows than its manifest declares.
fn a_chunked_load_over_a_short_part(kind: SourceType, state: &StateCell) {
    a_short_part_leaves_the_table(kind, state, Pipeline::Chunked);
}

/// A full export.
fn a_full_load_over_a_lost_part(kind: SourceType, state: &StateCell) {
    a_lost_part_stops_the_load(kind, state, Pipeline::Full);
}

/// A range-chunked export.
fn a_chunked_load_over_a_lost_part(kind: SourceType, state: &StateCell) {
    a_lost_part_stops_the_load(kind, state, Pipeline::Chunked);
}

/// An incremental export, whose lost run would stay selected under its prefix.
fn an_incremental_load_over_a_lost_part(kind: SourceType, state: &StateCell) {
    a_lost_part_stops_the_load(kind, state, Pipeline::Incremental);
}

/// A `keyset_incremental` export, whose lost run would stay selected under its prefix.
fn a_keyset_incremental_load_over_a_lost_part(kind: SourceType, state: &StateCell) {
    a_lost_part_stops_the_load(kind, state, Pipeline::Keyset);
}

/// A change stream that lost a part: the load refuses twice, and a fresh snapshot into a new prefix, loaded after the TRUNCATE that load prints, delivers the source.
fn a_stream_that_lost_a_part_stops_the_load(kind: SourceType) {
    ensure_gcs_bucket(BUCKET);
    let Some(mut w) = Warehouse::of(WarehouseKind::ClickHouse, "lostpart_cdc") else {
        return;
    };
    let prefix = unique_name("lostpart");
    let shape = |rig: Rig, pk: &str| {
        w.shape(rig.cdc("initial: snapshot").cdc("rollover: 2"), pk)
            .dest_gcs(BUCKET, &prefix, FAKE_GCS_ENDPOINT)
    };
    let mut scn = cdc_scenario(kind, &shape);
    let (table, key) = (scn.table.clone(), scn.pk());
    w.adopt(&table);
    scn.settle();
    scn.rig.run_ok();
    w.load(&scn.rig);
    let served = |rig: &Rig| -> Vec<i64> {
        let pairs = w.pairs(rig, &table, key, key, true, false);
        pairs.into_iter().map(|(k, _)| k).collect()
    };
    scn.insert(100);
    scn.settle();
    scn.rig.run_ok();
    w.load(&scn.rig);
    let first = served(&scn.rig);

    for id in 101..=110 {
        scn.insert(id);
    }
    scn.settle();
    let lost = run_and_lose_a_part(&scn.rig, &prefix);
    refused_twice(&w, &scn.rig, &table, &lost);
    assert_eq!(served(&scn.rig), first, "the view keeps what it served");

    into_a_new_prefix(&mut scn.rig);
    scn.rig.run_ok();
    let refused = scn.rig.load_args_env(&[], &w.load_envs());
    assert_refused(
        &refused,
        Refused::by_code("RIVET_LOAD_REBASELINE_OVER_CHANGES", 5),
    );
    clickhouse_run_sql_json(&crate::live_clickhouse_load::printed_truncate(&refused));
    w.load(&scn.rig);
    let source: Vec<i64> = scn.id_v_pairs().into_iter().map(|(k, _)| k).collect();
    assert_eq!(source.len(), first.len() + 10);
    assert_eq!(served(&scn.rig), source, "the fresh snapshot is the source");
}

/// A CDC export of `kind`, under the cross-process lock the engine's CDC stand needs.
fn a_cdc_load_over_a_lost_part(kind: SourceType) {
    WarehouseKind::ClickHouse.needs_stream::<()>(kind);
    match LiveSource::of(kind) {
        LiveSource::Sql(SqlEngine::Pg) => a_stream_that_lost_a_part_stops_the_load(kind),
        LiveSource::Sql(SqlEngine::Mysql) => a_stream_that_lost_a_part_stops_the_load(kind),
        LiveSource::Sql(SqlEngine::Mssql) => {
            let _serial = cross_process_serial("mssql_cdc");
            a_stream_that_lost_a_part_stops_the_load(kind);
        }
        #[cfg(feature = "oracle")]
        LiveSource::Sql(SqlEngine::Oracle) => no_cell(kind),
        LiveSource::Mongo => a_stream_that_lost_a_part_stops_the_load(kind),
    }
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

fn refusal_load_lost_part_full_postgres(state: &StateCell) {
    let _driven = Driven::stack(SourceType::Postgres);
    a_full_load_over_a_lost_part(SourceType::Postgres, state)
}
state_cells!(fn refusal_load_lost_part_full_postgres);

fn refusal_load_lost_part_full_mysql(state: &StateCell) {
    let _driven = Driven::stack(SourceType::Mysql);
    a_full_load_over_a_lost_part(SourceType::Mysql, state)
}
state_cells!(fn refusal_load_lost_part_full_mysql);

fn refusal_load_lost_part_full_mssql(state: &StateCell) {
    let _driven = Driven::stack(SourceType::Mssql);
    a_full_load_over_a_lost_part(SourceType::Mssql, state)
}
state_cells!(fn refusal_load_lost_part_full_mssql);

#[cfg(feature = "oracle")]
fn refusal_load_lost_part_full_oracle(state: &StateCell) {
    let _driven = Driven::stack(SourceType::Oracle);
    a_full_load_over_a_lost_part(SourceType::Oracle, state)
}
#[cfg(feature = "oracle")]
state_cells!(fn refusal_load_lost_part_full_oracle);

fn refusal_load_lost_part_full_mongo(state: &StateCell) {
    let _driven = Driven::stack(SourceType::Mongo);
    a_full_load_over_a_lost_part(SourceType::Mongo, state)
}
state_cells!(fn refusal_load_lost_part_full_mongo);

fn refusal_load_lost_part_chunked_postgres(state: &StateCell) {
    let _driven = Driven::stack(SourceType::Postgres);
    a_chunked_load_over_a_lost_part(SourceType::Postgres, state)
}
state_cells!(fn refusal_load_lost_part_chunked_postgres);

fn refusal_load_lost_part_chunked_mysql(state: &StateCell) {
    let _driven = Driven::stack(SourceType::Mysql);
    a_chunked_load_over_a_lost_part(SourceType::Mysql, state)
}
state_cells!(fn refusal_load_lost_part_chunked_mysql);

fn refusal_load_lost_part_chunked_mssql(state: &StateCell) {
    let _driven = Driven::stack(SourceType::Mssql);
    a_chunked_load_over_a_lost_part(SourceType::Mssql, state)
}
state_cells!(fn refusal_load_lost_part_chunked_mssql);

#[cfg(feature = "oracle")]
fn refusal_load_lost_part_chunked_oracle(state: &StateCell) {
    let _driven = Driven::stack(SourceType::Oracle);
    a_chunked_load_over_a_lost_part(SourceType::Oracle, state)
}
#[cfg(feature = "oracle")]
state_cells!(fn refusal_load_lost_part_chunked_oracle);

fn refusal_load_lost_part_incremental_postgres(state: &StateCell) {
    let _driven = Driven::stack(SourceType::Postgres);
    an_incremental_load_over_a_lost_part(SourceType::Postgres, state)
}
state_cells!(fn refusal_load_lost_part_incremental_postgres);

fn refusal_load_lost_part_incremental_mysql(state: &StateCell) {
    let _driven = Driven::stack(SourceType::Mysql);
    an_incremental_load_over_a_lost_part(SourceType::Mysql, state)
}
state_cells!(fn refusal_load_lost_part_incremental_mysql);

fn refusal_load_lost_part_incremental_mssql(state: &StateCell) {
    let _driven = Driven::stack(SourceType::Mssql);
    an_incremental_load_over_a_lost_part(SourceType::Mssql, state)
}
state_cells!(fn refusal_load_lost_part_incremental_mssql);

#[cfg(feature = "oracle")]
fn refusal_load_lost_part_incremental_oracle(state: &StateCell) {
    let _driven = Driven::stack(SourceType::Oracle);
    an_incremental_load_over_a_lost_part(SourceType::Oracle, state)
}
#[cfg(feature = "oracle")]
state_cells!(fn refusal_load_lost_part_incremental_oracle);

fn refusal_load_lost_part_keyset_incremental_postgres(state: &StateCell) {
    let _driven = Driven::stack(SourceType::Postgres);
    a_keyset_incremental_load_over_a_lost_part(SourceType::Postgres, state)
}
state_cells!(fn refusal_load_lost_part_keyset_incremental_postgres);

fn refusal_load_lost_part_keyset_incremental_mysql(state: &StateCell) {
    let _driven = Driven::stack(SourceType::Mysql);
    a_keyset_incremental_load_over_a_lost_part(SourceType::Mysql, state)
}
state_cells!(fn refusal_load_lost_part_keyset_incremental_mysql);

fn refusal_load_lost_part_keyset_incremental_mssql(state: &StateCell) {
    let _driven = Driven::stack(SourceType::Mssql);
    a_keyset_incremental_load_over_a_lost_part(SourceType::Mssql, state)
}
state_cells!(fn refusal_load_lost_part_keyset_incremental_mssql);

#[cfg(feature = "oracle")]
fn refusal_load_lost_part_keyset_incremental_oracle(state: &StateCell) {
    let _driven = Driven::stack(SourceType::Oracle);
    a_keyset_incremental_load_over_a_lost_part(SourceType::Oracle, state)
}
#[cfg(feature = "oracle")]
state_cells!(fn refusal_load_lost_part_keyset_incremental_oracle);

#[test]
#[ignore = "live: requires docker compose stand"]
fn refusal_load_lost_part_cdc_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_cdc_load_over_a_lost_part(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn refusal_load_lost_part_cdc_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_cdc_load_over_a_lost_part(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn refusal_load_lost_part_cdc_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_cdc_load_over_a_lost_part(SourceType::Mssql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn refusal_load_lost_part_cdc_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_cdc_load_over_a_lost_part(SourceType::Mongo)
}

fn refusal_load_short_part_full_postgres(state: &StateCell) {
    let _driven = Driven::stack(SourceType::Postgres);
    a_full_load_over_a_short_part(SourceType::Postgres, state)
}
state_cells!(fn refusal_load_short_part_full_postgres);

fn refusal_load_short_part_full_mysql(state: &StateCell) {
    let _driven = Driven::stack(SourceType::Mysql);
    a_full_load_over_a_short_part(SourceType::Mysql, state)
}
state_cells!(fn refusal_load_short_part_full_mysql);

fn refusal_load_short_part_full_mssql(state: &StateCell) {
    let _driven = Driven::stack(SourceType::Mssql);
    a_full_load_over_a_short_part(SourceType::Mssql, state)
}
state_cells!(fn refusal_load_short_part_full_mssql);

#[cfg(feature = "oracle")]
fn refusal_load_short_part_full_oracle(state: &StateCell) {
    let _driven = Driven::stack(SourceType::Oracle);
    a_full_load_over_a_short_part(SourceType::Oracle, state)
}
#[cfg(feature = "oracle")]
state_cells!(fn refusal_load_short_part_full_oracle);

fn refusal_load_short_part_full_mongo(state: &StateCell) {
    let _driven = Driven::stack(SourceType::Mongo);
    a_full_load_over_a_short_part(SourceType::Mongo, state)
}
state_cells!(fn refusal_load_short_part_full_mongo);

fn refusal_load_short_part_chunked_postgres(state: &StateCell) {
    let _driven = Driven::stack(SourceType::Postgres);
    a_chunked_load_over_a_short_part(SourceType::Postgres, state)
}
state_cells!(fn refusal_load_short_part_chunked_postgres);

fn refusal_load_short_part_chunked_mysql(state: &StateCell) {
    let _driven = Driven::stack(SourceType::Mysql);
    a_chunked_load_over_a_short_part(SourceType::Mysql, state)
}
state_cells!(fn refusal_load_short_part_chunked_mysql);

fn refusal_load_short_part_chunked_mssql(state: &StateCell) {
    let _driven = Driven::stack(SourceType::Mssql);
    a_chunked_load_over_a_short_part(SourceType::Mssql, state)
}
state_cells!(fn refusal_load_short_part_chunked_mssql);

#[cfg(feature = "oracle")]
fn refusal_load_short_part_chunked_oracle(state: &StateCell) {
    let _driven = Driven::stack(SourceType::Oracle);
    a_chunked_load_over_a_short_part(SourceType::Oracle, state)
}
#[cfg(feature = "oracle")]
state_cells!(fn refusal_load_short_part_chunked_oracle);

// @generated end
