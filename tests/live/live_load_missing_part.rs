//! `rivet load` over a run whose parts are not the ones its manifest declares: a vanished run or a lost part is refused before any write, a part holding fewer rows fails before the table is replaced, the remedy delivers the source, and equal parts all land.

use crate::common::need::*;
use crate::common::*;
use rivet::config::SourceType;
use std::any::Any;
use std::ops::RangeInclusive;

const BUCKET: &str = "rivet-qa-load-parts";
const SHORT: Refused<'_> = Refused::by_code("RIVET_LOAD_COUNT_MISMATCH", 3);
const GONE: Refused<'_> = Refused::by_code("RIVET_LOAD_RUN_NOT_LOADABLE", 5);
/// Rows each of a cell's two batch runs finds new at the source.
const ROWS: i64 = 600;

/// The export pipeline a cell loses a part of.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Pipeline {
    Full,
    Chunked,
    Incremental,
    Keyset,
}

impl Pipeline {
    /// `rig` staged for this pipeline on `e`, every run in several parts.
    pub(crate) fn stage(self, e: SqlEngine, rig: Rig) -> Rig {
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
        let rig = w.shape(state.rig(rig), key).dest_gcs(
            BUCKET,
            &unique_name("lostpart"),
            FAKE_GCS_ENDPOINT,
        );
        Some(Delivery {
            w,
            rig,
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

/// The Parquet objects `rig` staged.
fn parts_of(rig: &Rig) -> Vec<String> {
    let mut names = rig.fake_gcs_destination_names();
    names.retain(|n| n.ends_with(".parquet"));
    names
}

/// Run `rig`; the several parts that run wrote.
fn run_in_parts(rig: &Rig) -> Vec<String> {
    let before = parts_of(rig);
    rig.run_ok();
    let mut wrote = parts_of(rig);
    wrote.retain(|p| !before.contains(p));
    assert!(wrote.len() >= 3, "the run wrote several parts: {wrote:?}");
    wrote
}

/// Delete the staged object `part` of `rig`.
fn lose(rig: &Rig, part: &str) {
    let (bucket, _) = rig.fake_gcs_destination();
    assert_eq!(fake_gcs_delete_prefix(bucket, part), 1, "{part}");
}

/// One more run of `rig` over a prefix that lacks `lost`, which is there only while the oracle grades the run.
fn run_past_a_lost_part(rig: &Rig, lost: &str, bytes: &[u8]) {
    let (bucket, _) = rig.fake_gcs_destination();
    fake_gcs_put(bucket, lost, bytes);
    rig.run_ok();
    lose(rig, lost);
}

/// Overwrite the part of most rows of `parts` with the one of fewest, and record its size in the manifests of its run; how many rows the run's parts are then short of.
fn shorten_a_part(rig: &Rig, parts: &[String]) -> usize {
    let rows = |part: &String| fake_gcs_parquet_total_rows(BUCKET, part);
    let mut parts: Vec<(usize, String)> = parts.iter().map(|p| (rows(p), p.clone())).collect();
    parts.sort();
    let ((fewest, short), (most, full)) = (&parts[0], &parts[parts.len() - 1]);
    assert!(fewest < most, "two parts differ in rows: {parts:?}");
    let bytes = fake_gcs_bytes(BUCKET, short);
    fake_gcs_put(BUCKET, full, &bytes);
    assert_eq!(rows(full), *fewest, "{full} now holds the rows of {short}");
    let names = rig.fake_gcs_destination_names();
    for name in names.iter().filter(|n| n.contains("manifest")) {
        let mut m: serde_json::Value =
            serde_json::from_slice(&fake_gcs_bytes(BUCKET, name)).expect("a manifest");
        for part in m["parts"].as_array_mut().expect("parts") {
            if full.ends_with(part["path"].as_str().expect("a path")) {
                part["size_bytes"] = bytes.len().into();
                part["content_md5"] = "".into();
            }
        }
        fake_gcs_put(BUCKET, name, m.to_string().as_bytes());
    }
    most - fewest
}

/// Every encoding of `from` in `part` a value column uses, replaced by the same encoding of `to`: the first that is there.
fn with_another_value(part: &[u8], from: i64, to: i64) -> Option<Vec<u8>> {
    let forms: [fn(i64) -> Vec<u8>; 4] = [
        |v| v.to_le_bytes().to_vec(),
        |v| i128::from(v).to_be_bytes().to_vec(),
        |v| i32::try_from(v).expect("an i32").to_le_bytes().to_vec(),
        |v| v.to_string().into_bytes(),
    ];
    forms.iter().find_map(|form| {
        let (from, to) = (form(from), form(to));
        let mut out = part.to_vec();
        let mut found = false;
        for at in 0..=part.len().saturating_sub(from.len()) {
            if part[at..].starts_with(&from) {
                out[at..at + to.len()].copy_from_slice(&to);
                found = true;
            }
        }
        found.then_some(out)
    })
}

/// Write another value over `value` in the one of `parts` that holds it, at the same size; its name and its bytes before.
fn alter_a_value(parts: &[String], value: i64) -> (String, Vec<u8>) {
    for part in parts {
        let bytes = fake_gcs_bytes(BUCKET, part);
        if let Some(altered) = with_another_value(&bytes, value, value + 1) {
            fake_gcs_put(BUCKET, part, &altered);
            return (part.clone(), bytes);
        }
    }
    panic!("no part holds {value}: {parts:?}")
}

/// Point `rig` at a `destination.prefix` nothing was written to.
pub(crate) fn into_a_new_prefix(rig: &mut Rig) {
    let bucket = rig.fake_gcs_destination().0.to_string();
    rig.rebuilt(|r| r.dest_gcs(&bucket, &unique_name("lostpart"), FAKE_GCS_ENDPOINT));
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
        assert_eq!(
            objects(table),
            before,
            "refused load {attempt} writes nothing to the warehouse"
        );
        assert_refused(&out, GONE);
        let said = String::from_utf8_lossy(&out.stderr).into_owned();
        assert!(
            said.contains(lost)
                && said
                    .to_lowercase()
                    .contains("no row was written to the target"),
            "load {attempt} names the lost part {lost}:\n{said}"
        );
    }
}

/// Every object `rig` staged, by name, with its bytes.
fn staged(rig: &Rig) -> Vec<(String, Vec<u8>)> {
    let (bucket, _) = rig.fake_gcs_destination();
    rig.fake_gcs_destination_names()
        .into_iter()
        .map(|name| (name.clone(), fake_gcs_bytes(bucket, &name)))
        .collect()
}

/// Make the prefix of `rig` hold `objects` and nothing else.
fn leave_only(rig: &Rig, objects: &[(String, Vec<u8>)]) {
    let (bucket, prefix) = rig.fake_gcs_destination();
    assert!(fake_gcs_delete_prefix(bucket, &prefix) > 0);
    put_back(rig, objects);
}

/// Write `objects` under their names into the bucket of `rig`.
fn put_back(rig: &Rig, objects: &[(String, Vec<u8>)]) {
    let (bucket, _) = rig.fake_gcs_destination();
    for (name, bytes) in objects {
        fake_gcs_put(bucket, name, bytes);
    }
}

/// A run nothing loaded yet loses every file and its manifest: two loads refuse with the table unchanged, and the files are put back.
fn a_vanished_run_stops_the_load(w: &Warehouse, rig: &Rig, table: &str) {
    let held = staged(rig);
    leave_only(rig, &[]);
    let (_, prefix) = rig.fake_gcs_destination();
    refused_twice(w, rig, table, prefix.trim_end_matches('/'));
    put_back(rig, &held);
}

/// Load a whole run, lose the next one whole, then one part of it: each time the load refuses twice with the table unchanged, also after one more run of an export that reads only the rows past the last one, and the printed remedy of `pipeline` delivers the source, once more after an idle load.
fn a_lost_part_stops_the_load(kind: SourceType, state: &StateCell, pipeline: Pipeline) {
    let Some(mut d) = Delivery::of(kind, state, pipeline) else {
        return;
    };
    (d.insert)(1..=ROWS);
    d.rig.run_ok();
    d.w.load(&d.rig);
    assert_eq!(d.served(), d.source(ROWS), "the first load is the source");

    (d.insert)(ROWS + 1..=2 * ROWS);
    let wrote = run_in_parts(&d.rig);
    a_vanished_run_stops_the_load(&d.w, &d.rig, &d.table);
    let lost = wrote[wrote.len() / 2].clone();
    let bytes = fake_gcs_bytes(BUCKET, &lost);
    lose(&d.rig, &lost);
    refused_twice(&d.w, &d.rig, &d.table, &lost);
    assert_eq!(
        d.served(),
        d.source(ROWS),
        "the table keeps what the last good load served"
    );

    let mut last = 2 * ROWS;
    if pipeline.continues() {
        (d.insert)(last + 1..=last + ROWS);
        last += ROWS;
        run_past_a_lost_part(&d.rig, &lost, &bytes);
        refused_twice(&d.w, &d.rig, &d.table, &lost);
        assert_eq!(
            d.served(),
            d.source(ROWS),
            "a run after the lost part does not bring its load past the refusal"
        );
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
        d.source(last),
        "the printed remedy delivers the source, one row per key"
    );
    d.w.load(&d.rig);
    assert_eq!(d.served(), d.source(last), "a load after it adds none");

    let mut loaded = staged(&d.rig);
    loaded.retain(|(name, _)| !name.ends_with("/manifest.json") && !name.ends_with("/_SUCCESS"));
    (d.insert)(last + 1..=last + ROWS);
    d.rig.run_ok();
    let whole = staged(&d.rig);
    leave_only(&d.rig, &loaded);
    let (_, prefix) = d.rig.fake_gcs_destination();
    refused_twice(&d.w, &d.rig, &d.table, prefix.trim_end_matches('/'));
    last += ROWS;
    if pipeline.continues() {
        (d.insert)(last + 1..=last + ROWS);
        last += ROWS;
        put_back(&d.rig, &whole);
        d.rig.run_ok();
        let named = |of: &[(String, Vec<u8>)], name: &str| of.iter().any(|(n, _)| n == name);
        let mut later = staged(&d.rig);
        later.retain(|(n, _)| named(&loaded, n) || !named(&whole, n));
        leave_only(&d.rig, &later);
        refused_twice(&d.w, &d.rig, &d.table, prefix.trim_end_matches('/'));
    }
    match pipeline.continues() {
        true => {
            let resume = ["--export", d.rig.export_name(), "--resume"];
            let out = d.rig.run_args(&resume);
            assert!(out.status.success(), "--resume: {out:?}");
        }
        false => d.rig.run_ok(),
    }
    d.w.load(&d.rig);
    assert_eq!(
        d.served(),
        d.source(last),
        "the printed way delivers the vanished run"
    );
}

/// The `_id` texts ClickHouse serves from `coll`, sorted.
fn served_ids(coll: &str) -> Vec<String> {
    let database = clickhouse_run_sql_json(&format!(
        "SELECT any(database) AS found FROM system.tables WHERE name = '{coll}'"
    ));
    let database = database[0]["found"].as_str().expect("a database");
    clickhouse_run_sql_json(&format!("SELECT _id FROM {database}.{coll} ORDER BY _id"))
        .iter()
        .map(|r| r["_id"].as_str().expect("an _id").to_string())
        .collect()
}

/// A MongoDB `resume: true` export, which reads only documents past its last `_id`: the first delta loses a part, two loads refuse with the table unchanged, again after one more run, and the printed remedy delivers the collection.
fn a_resume_export_that_lost_a_part_is_refused_and_walked_out(state: &StateCell) {
    state.needs_source::<(ClickHouse, FakeGcs)>(SourceType::Mongo);
    ensure_gcs_bucket(BUCKET);
    let Some(mut w) = Warehouse::of(WarehouseKind::ClickHouse, "lostresume") else {
        return;
    };
    let (db, coll) = (unique_name("lostresume"), unique_name("lostresume"));
    let url = mongo_url(SourceType::Mongo, &db);
    let m = MongoTest::connect_url(&url, &db);
    let _guard = MongoCollection {
        db: MongoTest::connect_url(&url, &db),
        name: coll.clone(),
    };
    w.adopt(&coll);
    let rig = Rig::mongo_batch(&coll)
        .source_url(&url)
        .mongo("page_size: 100, resume: true");
    let mut rig = w.shape(state.rig(rig), "_id").dest_gcs(
        BUCKET,
        &unique_name("lostresume"),
        FAKE_GCS_ENDPOINT,
    );
    m.append_objectid(&coll, ROWS);
    rig.run_ok();
    w.load(&rig);
    let first = m.ids(&coll);
    assert_eq!(served_ids(&coll), first, "the first load is the source");

    m.append_objectid(&coll, ROWS);
    let wrote = run_in_parts(&rig);
    a_vanished_run_stops_the_load(&w, &rig, &coll);
    let lost = wrote[wrote.len() / 2].clone();
    let bytes = fake_gcs_bytes(BUCKET, &lost);
    lose(&rig, &lost);
    refused_twice(&w, &rig, &coll, &lost);
    m.append_objectid(&coll, ROWS);
    run_past_a_lost_part(&rig, &lost, &bytes);
    refused_twice(&w, &rig, &coll, &lost);
    assert_eq!(served_ids(&coll), first, "the table keeps what it served");

    into_a_new_prefix(&mut rig);
    let reset = rig.cli(&["state", "reset", "--export", rig.export_name()]);
    assert!(reset.status.success(), "state reset: {reset:?}");
    rig.run_ok();
    w.load(&rig);
    assert_eq!(
        served_ids(&coll),
        m.ids(&coll),
        "the printed remedy delivers the source"
    );
}
state_cells!(fn a_resume_export_that_lost_a_part_is_refused_and_walked_out);

/// Load a whole run, write another value over one of the next run's: the load refuses twice before it writes. Put it back and shorten one part, sealed in its manifest: the load fails twice on the warehouse's own count with the table and its identity unchanged and no staged copy left, and `rivet run`, then load delivers the source.
fn a_short_part_leaves_the_table(kind: SourceType, state: &StateCell, pipeline: Pipeline) {
    let Some(mut d) = Delivery::of(kind, state, pipeline) else {
        return;
    };
    d.rig
        .rebuilt(crate::live_clickhouse_load::whose_load_fails_after_a_write);
    d.rig.amend_export_lines(&["compression: none"]);
    (d.insert)(1..=ROWS);
    d.rig.run_ok();
    d.w.load(&d.rig);
    assert_eq!(d.served(), d.source(ROWS), "the first load is the source");

    let last = 2 * ROWS + 50;
    (d.insert)(ROWS + 1..=last);
    let wrote = run_in_parts(&d.rig);
    let (altered, bytes) = alter_a_value(&wrote, (ROWS + 11) * d.factor);
    refused_twice(&d.w, &d.rig, &d.table, &altered);
    fake_gcs_put(BUCKET, &altered, &bytes);
    let short = shorten_a_part(&d.rig, &wrote);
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

/// A full export, one part of which holds fewer rows than its manifest declares. Fix cell of #1770.
fn a_full_load_over_a_short_part(kind: SourceType, state: &StateCell) {
    a_short_part_leaves_the_table(kind, state, Pipeline::Full);
}

/// A range-chunked export, one part of which holds fewer rows than its manifest declares.
fn a_chunked_load_over_a_short_part(kind: SourceType, state: &StateCell) {
    a_short_part_leaves_the_table(kind, state, Pipeline::Chunked);
}

/// Rows that repeat fill several equal parts, and a load serves the rows of all of them; MongoDB's parts differ by their `_id`. Fix cell of #1792, #1814 (postgres, mysql, mssql, oracle).
fn a_full_load_of_equal_parts(kind: SourceType, state: &StateCell) {
    let Some(mut d) = Delivery::of(kind, state, Pipeline::Full) else {
        return;
    };
    let query = format!("SELECT time_spent FROM {}", d.table);
    d.rig.rebuilt(|r| {
        let small = r.restage("full", &["max_file_size: 64B"]);
        match LiveSource::of(kind) {
            LiveSource::Sql(_) => small.query(&query),
            LiveSource::Mongo => small,
        }
    });
    d.w.repoint_clickhouse_url(&mut d.rig, "", CLICKHOUSE_HTTP_URL.get());
    let rows = 12;
    (d.insert)(1..=rows);
    run_in_parts(&d.rig);
    d.w.load(&d.rig);
    let served = objects(&d.table);
    assert_eq!(served.len(), 1, "one table and no staged copy: {served:?}");
    assert_eq!(
        served[0]["total_rows"],
        rows.to_string(),
        "every row of every part"
    );
}

/// A full export. Fix cell of #1770.
fn a_full_load_over_a_lost_part(kind: SourceType, state: &StateCell) {
    a_lost_part_stops_the_load(kind, state, Pipeline::Full);
}

/// A range-chunked export.
fn a_chunked_load_over_a_lost_part(kind: SourceType, state: &StateCell) {
    a_lost_part_stops_the_load(kind, state, Pipeline::Chunked);
}

/// An incremental export, which reads only rows past its cursor.
fn an_incremental_load_over_a_lost_part(kind: SourceType, state: &StateCell) {
    a_lost_part_stops_the_load(kind, state, Pipeline::Incremental);
}

/// A `keyset_incremental` export, whose lost run would stay selected under its prefix.
fn a_keyset_incremental_load_over_a_lost_part(kind: SourceType, state: &StateCell) {
    a_lost_part_stops_the_load(kind, state, Pipeline::Keyset);
}

/// A loaded stream of `scn` loses one part of its next run: the load refuses twice with the view unchanged, and a fresh snapshot into a new prefix, loaded after the TRUNCATE that load prints, delivers the source.
pub(crate) fn a_stream_that_lost_a_part_waits_for_a_fresh_snapshot(
    w: &Warehouse,
    scn: &mut CdcScenario,
) {
    let (table, key) = (scn.landed(), scn.pk());
    let served = |rig: &Rig| -> Vec<i64> {
        let pairs = w.pairs(rig, &table, key, key, true, false);
        pairs.into_iter().map(|(k, _)| k).collect()
    };
    let first = served(&scn.rig);

    scn.rig.rebuilt(|r| r.cdc("rollover: 2"));
    for id in 101..=110 {
        scn.insert(id);
    }
    scn.settle();
    let wrote = run_in_parts(&scn.rig);
    a_vanished_run_stops_the_load(w, &scn.rig, &table);
    let lost = wrote[wrote.len() / 2].clone();
    lose(&scn.rig, &lost);
    refused_twice(w, &scn.rig, &table, &lost);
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

fn a_load_serves_every_row_of_equal_parts_postgres(state: &StateCell) {
    let _driven = Driven::stack(SourceType::Postgres);
    a_full_load_of_equal_parts(SourceType::Postgres, state)
}
state_cells!(fn a_load_serves_every_row_of_equal_parts_postgres);

fn a_load_serves_every_row_of_equal_parts_mysql(state: &StateCell) {
    let _driven = Driven::stack(SourceType::Mysql);
    a_full_load_of_equal_parts(SourceType::Mysql, state)
}
state_cells!(fn a_load_serves_every_row_of_equal_parts_mysql);

fn a_load_serves_every_row_of_equal_parts_mssql(state: &StateCell) {
    let _driven = Driven::stack(SourceType::Mssql);
    a_full_load_of_equal_parts(SourceType::Mssql, state)
}
state_cells!(fn a_load_serves_every_row_of_equal_parts_mssql);

#[cfg(feature = "oracle")]
fn a_load_serves_every_row_of_equal_parts_oracle(state: &StateCell) {
    let _driven = Driven::stack(SourceType::Oracle);
    a_full_load_of_equal_parts(SourceType::Oracle, state)
}
#[cfg(feature = "oracle")]
state_cells!(fn a_load_serves_every_row_of_equal_parts_oracle);

fn a_load_serves_every_row_of_equal_parts_mongo(state: &StateCell) {
    let _driven = Driven::stack(SourceType::Mongo);
    a_full_load_of_equal_parts(SourceType::Mongo, state)
}
state_cells!(fn a_load_serves_every_row_of_equal_parts_mongo);

// @generated end
