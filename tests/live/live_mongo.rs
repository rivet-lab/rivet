//! Live coverage for the MongoDB BATCH read path (JSON-blob model), built on the
//! canonical [`Rig`]. Requires the standalone mongo (`docker compose up -d
//! mongo`). Every check re-reads the destination Parquet (distinct `_id` set /
//! verbatim document text), never rivet's own counters — the test-self-oracle rule.
//!
//! Invariants proven:
//! - **blob round-trip** — every document exports as `_id` + `document`, the
//!   distinct `_id` set equals the source.
//! - **keyset no loss/dup** — `page_size` paging over the whole collection loses
//!   and duplicates nothing across page boundaries.
//! - **parallel any-`_id`** — `parallel: N` `_id`-range fan-out reads the whole
//!   collection with no gap/overlap, for integer / String / ObjectId `_id`.
//! - **typed cursor** — keyset pages a STRING `_id` collection (impossible before
//!   the typed-cursor token; the display-column round-trip would mis-order it).
//! - **type fidelity** — a document of tricky BSON types exports with the exact
//!   extended-JSON TEXT (large `Int64 > 2^53`, `Decimal128`) verbatim, so a
//!   downstream `PARSE_JSON` (BigQuery / Snowflake) reconstructs it losslessly.
//! - **reconcile / resume / heterogeneous-`_id` guard** — the operational surface.

use crate::common::need::{DuckDb, Mongo, MongoAuth, MongoRs, MongoShard, needs};
use crate::common::*;
use crate::live_cdc_column_grants_mongo::{ViewAccount, seed_people};

const PORT: u16 = 27017; // standalone mongo

/// A batch Rig pointed at collection `table` in a fresh per-test db.
fn batch(db: &str, table: &str) -> Rig {
    Rig::mongo_batch(table).source_url(&MongoTest::url(PORT, db))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mongo_batch_keyset_no_loss_or_dup() {
    let (_mongo, _duckdb) = needs::<(Mongo, DuckDb)>();
    let db = unique_name("mkeyset");
    MongoTest::connect(PORT, &db).seed_int_id("bench", 5000);

    // page_size 2000 → 3 pages: exercises page boundaries.
    let rig = batch(&db, "bench").duckdb_oracle().mongo("page_size: 2000");
    rig.run_ok();

    // Read by DuckDB, which does not share rivet's parquet codec — the
    // previous pair decoded with the same crate rivet encodes with, so a
    // fault in that shared path cancelled out. Total and distinct together:
    // fewer rows is loss, fewer distinct is duplication.
    rig.assert_complete("_id", 5000, "distinct _id must equal source (no loss)");
    assert!(
        duckdb_dir_parquet_has_column(&rig.out_dir(), "document"),
        "blob document column present"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mongo_batch_parallel_integer_id_no_loss_or_dup() {
    let (_mongo, _duckdb) = needs::<(Mongo, DuckDb)>();
    let db = unique_name("mpar");
    MongoTest::connect(PORT, &db).seed_int_id("bench", 5000);

    // parallel: 4 on an INTEGER _id — impossible before Bson range bounds.
    let rig = batch(&db, "bench")
        .duckdb_oracle()
        .mongo("page_size: 1000")
        .export_line("parallel: 4");
    rig.run_ok();

    // Read by DuckDB, which does not share rivet's parquet codec — the
    // previous pair decoded with the same crate rivet encodes with, so a
    // fault in that shared path cancelled out. Total and distinct together:
    // fewer rows is loss, fewer distinct is duplication.
    rig.assert_complete(
        "_id",
        5000,
        "parallel _id-range union must be the whole collection",
    );
}

/// Form B on the parallel-Mongo runner (round-9 gap fix): the manifest must
/// record the `document` column's per-column value checksum, XOR-combined across
/// the `_id`-range workers. Form A compares the texts held with the built column
/// during the run; Form B is the value-integrity check at validate time —
/// previously the parallel runner dropped it entirely. RED before
/// the run-wide harvest (manifest column_checksums is null/empty).
#[test]
#[ignore = "live: requires docker compose stand"]
fn mongo_parallel_export_records_form_b_checksum() {
    let _mongo = needs::<Mongo>();
    let db = unique_name("mformb");
    MongoTest::connect(PORT, &db).seed_int_id("bench", 5000);
    let rig = batch(&db, "bench")
        .mongo("page_size: 1000")
        .export_line("parallel: 4");
    rig.run_ok();

    let manifest: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(rig.out_dir().join("manifest.json")).expect("manifest.json"),
    )
    .expect("parse manifest");
    assert!(
        manifest["column_checksums"]
            .as_array()
            .is_some_and(|a| !a.is_empty()),
        "parallel-Mongo manifest must record Form B column_checksums (XOR-combined across \
         workers), got: {}",
        manifest["column_checksums"]
    );
}

/// `files_committed` is `decide_export_retry`'s ONLY input, and `commit::record_part`
/// is the sole production site that raises it. The MongoDB runner used to drain
/// with `let out = res?` ABOVE its `record_part` calls, so ONE worker's failure
/// abandoned both its own durable pages and every LATER worker's — the guard read
/// ZERO while parquet sat on the destination, and a transient failure retried the
/// whole export over live data.
///
/// The Mongo twin of `parallel_keyset_worker_error_still_counts_the_durable_parts_postgres`.
/// It needs an error that RETURNS, not a panic: a crashed run never reaches the
/// drain at all, so the entire `RIVET_TEST_PANIC_AT` vocabulary is structurally
/// blind to this — hence `RIVET_TEST_ERROR_AT=keyset_parallel_worker:0`.
///
/// Worker 0 is the injection point on purpose. It fails before writing anything,
/// so its own contribution is zero and the assertion turns purely on whether
/// workers 1..3 — which DID write — are counted. Pre-fix that was 0 of them.
///
/// The oracle is the LEDGER, not the files: raw parquet under a failed prefix is
/// `gc_orphans` debris, not evidence about what the run reported.
#[test]
#[ignore = "live: requires docker compose stand"]
fn mongo_parallel_worker_error_still_counts_the_durable_parts() {
    let _mongo = needs::<Mongo>();
    let db = unique_name("mwcnt");
    MongoTest::connect(PORT, &db).seed_int_id("bench", 4000);
    let rig = batch(&db, "bench")
        .mongo("page_size: 500")
        .export_line("parallel: 4");
    let out = rig.run_with_env("RIVET_TEST_ERROR_AT", "keyset_parallel_worker:0");
    assert!(
        !out.status.success(),
        "a worker mid-range error must fail the run"
    );

    // The surviving workers DID write parquet — the premise of the whole test.
    let on_disk = files_with_extension(&rig.out_dir(), "parquet").len();
    assert!(
        on_disk > 0,
        "fixture is inert: the surviving workers wrote no parts, so there is \
         nothing for the retry guard to protect"
    );

    // …and the run must SAY so. This is the assertion that goes RED pre-fix.
    let sdb = StateDb::next_to_config(&rig.config_path());
    let run_id = sdb.latest_run_id(rig.export_name());
    assert_eq!(
        sdb.metrics_row(&run_id).files_committed,
        Some(i64::try_from(on_disk).unwrap()),
        "a failed parallel-Mongo run must count the parts it left durable \
         ({on_disk} on disk) — the retry guard reads this and nothing else"
    );
}

/// Cross-shape manifest guard on the MONGO-PARALLEL runner: a batch parallel
/// export must refuse to overwrite a prior CDC manifest at the same prefix.
/// The MongoDB twin of `keyset_export_refuses_to_clobber_a_cdc_manifest`.
#[test]
#[ignore = "live: requires docker compose stand"]
fn mongo_parallel_export_refuses_to_clobber_a_cdc_manifest() {
    let _mongo = needs::<Mongo>();
    let db = unique_name("mguard");
    MongoTest::connect(PORT, &db).seed_int_id("bench", 200);
    let rig = batch(&db, "bench")
        .mongo("page_size: 100")
        .export_line("parallel: 4");
    // A prior CDC run's manifest already sits at the destination prefix.
    std::fs::create_dir_all(rig.out_dir()).unwrap();
    std::fs::write(
        rig.out_dir().join("manifest.json"),
        br#"{"manifest_version":1,"run_id":"prior-cdc","mode":"cdc","parts":[]}"#,
    )
    .unwrap();
    let err = rig.run_expect_fail();
    assert!(
        err.contains("already holds a 'cdc' manifest"),
        "parallel-Mongo export must REFUSE to overwrite a CDC manifest; got:\n{err}"
    );
}

/// A Mongo batch export over a prefix that holds a CDC manifest is refused by code, and the rig oracle finds no resume point stored.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_mongo_batch_export_over_a_cdc_prefix_is_refused_before_a_plan_anchor_or_cursor_is_stored() {
    let _mongo = needs::<Mongo>();
    let shapes: &[(&str, &[&str])] = &[
        ("", &[]),
        ("page_size: 100", &[]),
        ("page_size: 100, resume: true", &[]),
        ("page_size: 100", &["parallel: 4"]),
    ];
    for (n, (mongo, lines)) in shapes.iter().enumerate() {
        let db = unique_name(&format!("mxs{n}"));
        MongoTest::connect(PORT, &db).seed_int_id("bench", 200);
        let mut rig = batch(&db, "bench");
        if !mongo.is_empty() {
            rig = rig.mongo(mongo);
        }
        for l in *lines {
            rig = rig.export_line(l);
        }
        std::fs::create_dir_all(rig.out_dir()).unwrap();
        std::fs::write(
            rig.out_dir().join("manifest.json"),
            br#"{"manifest_version":1,"run_id":"prior-cdc","mode":"cdc","parts":[]}"#,
        )
        .unwrap();
        let refused = Refused::by_code("RIVET_DEST_PREFIX_MODE_MISMATCH", 5);
        rig.refused_before_the_run(true, &[], refused);
        assert_refused(&rig.run(), refused);
    }
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mongo_batch_typed_cursor_pages_string_id() {
    let (_mongo, _duckdb) = needs::<(Mongo, DuckDb)>();
    let db = unique_name("mstr");
    MongoTest::connect(PORT, &db).seed_string_id("bench", 4000);

    // Keyset a STRING _id — the typed cursor token round-trips it; a display-only
    // cursor would mis-order (was an actionable error before A').
    let rig = batch(&db, "bench").duckdb_oracle().mongo("page_size: 1500");
    rig.run_ok();

    // Read by DuckDB, which does not share rivet's parquet codec — the
    // previous pair decoded with the same crate rivet encodes with, so a
    // fault in that shared path cancelled out. Total and distinct together:
    // fewer rows is loss, fewer distinct is duplication.
    rig.assert_complete(
        "_id",
        4000,
        "string-_id keyset must read the whole collection (no loss)",
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mongo_batch_parallel_objectid_and_string_id() {
    let (_mongo, _duckdb) = needs::<(Mongo, DuckDb)>();
    // ObjectId (the Mongo default) and String `_id` — the `$sample` `_id`-range
    // fan-out must tile either ordered type completely, not just integers.
    for (seed_objectid, tag) in [(true, "mpoid"), (false, "mpstr")] {
        let db = unique_name(tag);
        let m = MongoTest::connect(PORT, &db);
        if seed_objectid {
            m.seed_objectid("bench", 5000);
        } else {
            m.seed_string_id("bench", 5000);
        }
        let rig = batch(&db, "bench")
            .mongo("page_size: 1000")
            .export_line("parallel: 4");
        rig.run_ok();
        let ids = duckdb_dir_parquet_distinct_strings(&rig.out_dir(), "_id");
        assert_eq!(ids.len(), 5000, "{tag}: every _id of the collection, once");
    }
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mongo_batch_type_fidelity_document_is_verbatim_extjson() {
    let (_mongo, _duckdb) = needs::<(Mongo, DuckDb)>();
    use mongodb::bson::doc;
    let db = unique_name("mtypes");
    let m = MongoTest::connect(PORT, &db);
    m.drop_collection("t");
    // A large Int64 (> 2^53) is the portability trap: a downstream f64 JSON
    // parser would round it. rivet stores the document TEXT verbatim, so the
    // exact digits must be present for a bigint-aware PARSE_JSON to recover.
    m.insert_many(
        "t",
        vec![doc! {
            "_id": 1_i64,
            "i64_big": 9_007_199_254_740_993_i64, // 2^53 + 1
            "dec": mongodb::bson::Bson::Decimal128("123456789.987654321012345".parse().unwrap()),
            // Nested document — the `type_json` cell's claim (content fidelity
            // of structured JSON through Parquet) needs its own evidence, not a
            // ride on the scalar asserts.
            "nested": doc! { "k": "v-\u{00e9}\u{4e2d}", "arr": [1_i32, 2_i32, 3_i32] },
        }, document_of_every_bson_type(2)],
    );

    for read_as in [
        "json: relaxed",
        "verify_json: true",
        "verify_json: true, json: canonical",
    ] {
        let rig = batch(&db, "t").mongo(read_as);
        rig.run_ok();

        let docs = duckdb_dir_parquet_distinct_strings(&rig.out_dir(), "document");
        assert_eq!(docs.len(), 2, "{read_as}: both documents: {docs:?}");
        let doc_text = (docs.iter().find(|d| d.contains("i64_big"))).expect("the first document");
        assert!(
            doc_text.contains("9007199254740993"),
            "{read_as}: large Int64 must be verbatim in the document text, got: {doc_text}"
        );
        assert!(
            doc_text.contains("123456789.987654321012345"),
            "{read_as}: Decimal128 must be verbatim (type-tagged), got: {doc_text}"
        );
        // type_json: nested structure + non-ASCII content survive verbatim.
        assert!(
            doc_text.contains("v-\u{00e9}\u{4e2d}") && doc_text.contains("arr"),
            "{read_as}: nested JSON (unicode value + array) must be verbatim, got: {doc_text}"
        );
    }
}

#[test]
#[ignore = "live: requires docker compose up -d mongo-rs (snapshot needs a replica set)"]
fn mongo_batch_read_concern_snapshot_empty_first_run_then_populated() {
    // `read_concern: snapshot` is a point-in-time read (5.0+ replica set), so it
    // rides the RS, not the standalone. Cover the key AND an empty→second-run
    // interaction: an EMPTY first run under snapshot must succeed reading 0 (a
    // 0-doc collection must not wedge), and a second run after the collection is
    // populated must read every doc under snapshot.
    let (_mongo, _duckdb) = needs::<(MongoRs, DuckDb)>();
    let rs_port = mongo_rs_port();
    let db = unique_name("mrc_snap");
    let m = MongoTest::connect(rs_port, &db);
    // `read_concern: snapshot` for a find requires MongoDB 5.0+; on 4.4 it is
    // unsupported, so self-skip rather than fail the version matrix.
    if m.server_major() < 5 {
        skip_live("ping: read_concern: snapshot needs MongoDB 5.0+ (server is 4.x)");
        return;
    }
    // EMPTY, not absent: a batch export of an absent collection is refused (0.28).
    m.create_empty_collection("t");

    let rig = Rig::mongo_batch("t")
        .source_url(&MongoTest::url(rs_port, &db))
        .mongo("read_concern: snapshot");

    // Empty first run: snapshot read of a 0-doc collection reads nothing, cleanly.
    rig.run_ok();
    assert_eq!(
        duckdb_total_parquet_rows(&rig.out_dir()),
        0,
        "empty snapshot run must read 0, not hang or phantom-read"
    );

    // Populate, then a second run: snapshot must read the full collection.
    m.seed_int_id("t", 1500);
    rig.run_ok();
    assert_eq!(
        duckdb_dir_parquet_distinct_strings(&rig.out_dir(), "_id").len(),
        1500,
        "snapshot read_concern must read the whole collection on the second run"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mongo_batch_no_cursor_timeout_false_empty_first_run_then_populated() {
    // `no_cursor_timeout: false` is the NON-default (default `true`): it flips the
    // scan cursor's `noCursorTimeout` OFF. Cover the key AND an empty→second-run
    // interaction: an empty first run reads 0, and a second run over a populated,
    // page_size-paged collection reads everything — the flag must not truncate the
    // scan.
    let (_mongo, _duckdb) = needs::<(Mongo, DuckDb)>();
    let db = unique_name("mnct");
    let m = MongoTest::connect(PORT, &db);
    // EMPTY, not absent: a batch export of an absent collection is refused (0.28).
    m.create_empty_collection("t");

    // page_size forces a paged (multi-cursor) scan — where the cursor flag applies.
    let rig = batch(&db, "t").mongo("page_size: 400, no_cursor_timeout: false");

    rig.run_ok();
    assert_eq!(
        duckdb_total_parquet_rows(&rig.out_dir()),
        0,
        "empty first run reads 0 with no_cursor_timeout: false"
    );

    m.seed_int_id("t", 1200);
    rig.run_ok();
    assert_eq!(
        duckdb_dir_parquet_distinct_strings(&rig.out_dir(), "_id").len(),
        1200,
        "no_cursor_timeout: false must not truncate the paged scan on the populated run"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mongo_keyset_on_heterogeneous_id_errors_loudly_full_scan_still_works() {
    let (_mongo, _duckdb) = needs::<(Mongo, DuckDb)>();
    use mongodb::bson::doc;
    let db = unique_name("mhetero");
    let m = MongoTest::connect(PORT, &db);
    m.drop_collection("t");
    // int + string `_id` in one collection: `$gt` is type-bracketed, so a keyset
    // seek that reaches the last int silently returns nothing for the strings.
    let mut docs = Vec::new();
    for i in 1..=1000_i64 {
        docs.push(doc! { "_id": i, "v": "n" });
    }
    for i in 1..=1000_i64 {
        docs.push(doc! { "_id": format!("s-{i:04}"), "v": "s" });
    }
    m.insert_many("t", docs);

    // Keyset MUST refuse loudly — never silently export one bracket.
    let stderr = batch(&db, "t").mongo("page_size: 400").run_expect_fail();
    assert!(
        stderr.contains("heterogeneous"),
        "keyset on heterogeneous _id must fail naming the cause; stderr:\n{stderr}"
    );

    // Full scan (no page_size) — a single cursor crosses BSON brackets — is whole.
    let fs = batch(&db, "t");
    fs.run_ok();
    assert_eq!(
        duckdb_dir_parquet_distinct_strings(&fs.out_dir(), "_id").len(),
        2000,
        "full scan must read every _id across both types"
    );
}

/// Pages over a view or a time series collection that repeats an `_id` deliver every document, as the read without pages does; ids equal only to the server stop the pages.
#[test]
#[ignore = "live: requires docker compose stand"]
fn mongo_pages_over_a_repeated_id_deliver_every_document() {
    let (_mongo, _duckdb) = needs::<(Mongo, DuckDb)>();
    use mongodb::bson::{Document, doc};
    let db = unique_name("mrepeat");
    let _guard = MongoDbGuard {
        port: PORT,
        db: db.clone(),
    };
    let m = MongoTest::connect(PORT, &db);
    m.seed_int_id("t", 7);
    let view = |name: &str, on: &str, stages: Vec<Document>| {
        let view = doc! { "create": name, "viewOn": on, "pipeline": stages };
        m.run_command_on(&db, view).expect("create a view");
    };
    let tripled = doc! { "$set": { "xs": [1, 2, 3], "at": { "$toDate": { "$toLong": "$_id" } } } };
    view("unwound", "t", vec![tripled, doc! { "$unwind": "$xs" }]);
    view("one_each", "unwound", vec![doc! { "$match": { "xs": 2 } }]);
    view(
        "filtered",
        "t",
        vec![doc! { "$match": { "_id": { "$lt": 9 } } }],
    );
    view("doubled", "filtered", vec![doc! { "$unionWith": "t" }]);
    let timed = doc! { "db": &db, "coll": "timed", "timeseries": { "timeField": "at" } };
    let copy = doc! { "aggregate": "unwound", "pipeline": [{ "$out": timed }], "cursor": {} };
    m.run_command_on(&db, copy)
        .expect("fill a time series collection");

    let as_double = doc! { "$set": { "_id": { "$toDouble": "$_id" } } };
    let twins = doc! { "$unionWith": { "coll": "t", "pipeline": [as_double] } };
    view("equal", "t", vec![twins]);
    let letters = doc! { "$arrayElemAt": [["d", "a", "A", "b", "B", "c", "C", "e"], "$_id"] };
    let letters = vec![doc! { "$project": { "_id": letters } }];
    let english = doc! { "locale": "en", "strength": 2 };
    let cased =
        doc! { "create": "cased", "viewOn": "t", "pipeline": letters, "collation": english };
    m.run_command_on(&db, cased).expect("create a view");

    for name in ["unwound", "doubled", "timed", "one_each", "filtered"] {
        for pages in ["page_size: 4", "page_size: 1"] {
            batch(&db, name).mongo(pages).run_ok();
        }
        batch(&db, name).run_ok();
    }
    batch(&db, "equal").mongo("page_size: 4").run_ok();
    for name in ["equal", "cased"] {
        let said = batch(&db, name).mongo("page_size: 3").run_expect_fail();
        assert!(said.contains("RIVET_SOURCE_KEYSET_KEY_UNORDERED"), "{said}");
        batch(&db, name).run_ok();
    }
}

/// A collection sharded by another field than `_id` holds one `_id` on two shards, and its pages deliver both documents.
#[test]
#[ignore = "live: requires docker compose stand"]
fn mongo_pages_over_an_id_held_by_two_shards_deliver_both_documents() {
    let (_mongos, _duckdb) = needs::<(MongoShard, DuckDb)>();
    use mongodb::bson::doc;
    let port = mongo_shard_port();
    let db = unique_name("mtwoshards");
    let _guard = MongoDbGuard {
        port,
        db: db.clone(),
    };
    let m = MongoTest::connect(port, &db);
    m.shard_collection_by("t", "r", &[10]);
    m.seed_int_id("once", 7);
    let unique = doc! { "key": { "r": 1, "_id": 1 }, "name": "both", "unique": true };
    let index = doc! { "createIndexes": "t", "indexes": [unique] };
    m.run_command_on(&db, index).expect("index both fields");
    let on_both = doc! { "$set": { "r": [0, 20] } };
    let into = doc! { "$merge": { "into": "t", "on": ["_id", "r"] } };
    let stages = vec![on_both, doc! { "$unwind": "$r" }, into];
    let copy = doc! { "aggregate": "once", "pipeline": stages, "cursor": {} };
    m.run_command_on(&db, copy).expect("fill both shards");
    let paged = |page: &str| {
        let rig = Rig::mongo_batch("t").source_url(&MongoTest::url(port, &db));
        rig.mongo(page)
    };
    paged("page_size: 3").run_ok();
    paged("page_size: 5").run_ok();
    paged("page_size: 2").export_line("parallel: 2").run_ok();
}

/// `check` and `run` warn that a resumed export skips a document written late, and a whole re-read does not.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_export_warns_of_documents_written_late() {
    let (_mongo, _duckdb) = needs::<(Mongo, DuckDb)>();
    let db = unique_name("mlate");
    let _guard = MongoDbGuard {
        port: PORT,
        db: db.clone(),
    };
    MongoTest::connect(PORT, &db).seed_objectid("t", 10);
    let warns = "with a lower `_id` is never exported";
    for (opts, expected) in [("page_size: 4, resume: true", 1), ("page_size: 4", 0)] {
        let rig = batch(&db, "t").mongo(opts);
        let check = rig.cli(&["check"]);
        let check = String::from_utf8_lossy(&check.stderr).into_owned();
        assert_eq!(check.matches(warns).count(), expected, "{check}");
        let said = rig.run_ok_capture();
        assert_eq!(said.matches(warns).count(), expected, "{said}");
    }
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn roast_resume_must_not_bypass_heterogeneous_id_guard() {
    // The untested CROSS-PRODUCT of two green tests (resume × hetero-guard),
    // found by the multi-agent hunt: the guard is gated on `after_id.is_none()`,
    // and with `resume: true` every run after the first supplies a persisted
    // cursor — so the guard never runs again. A string `_id` inserted after
    // run 1 is then PERMANENTLY unexportable: the resumed filter
    // `{_id: {$gt: <int cursor>}}` is type-bracketed and matches none of them,
    // and every future run reports success with 0 rows — a forever-silent gap.
    let (_mongo, _duckdb) = needs::<(Mongo, DuckDb)>();
    use mongodb::bson::doc;
    let db = unique_name("mresumeht");
    let m = MongoTest::connect(PORT, &db);
    m.seed_int_id("t", 100); // uniform int _id — run 1 passes the guard

    // SAME rig across runs: the keyset checkpoint persists in export_state.
    let rig = batch(&db, "t")
        .mongo("page_size: 40, resume: true")
        .a_failed_run_may_leave(
            &[Leftover::ChunkCheckpoint],
            "the refused resume run records the shape of the run it opens, with its anchor, before the guard refuses; the next run continues it",
        );
    rig.run_ok();
    assert_eq!(
        duckdb_dir_parquet_distinct_strings(&rig.out_dir(), "_id").len(),
        100
    );

    // The collection turns heterogeneous AFTER the cursor was pinned.
    m.insert_many("t", vec![doc! { "_id": "zzz", "v": "s" }]);

    // The resumed run must fail LOUDLY (same contract as the first-run guard) —
    // never exit 0 having silently skipped the new bracket forever.
    let stderr = rig.run_expect_fail();
    assert!(
        stderr.contains("heterogeneous"),
        "a resumed keyset run over a now-heterogeneous _id collection must fail \
         naming the cause, not succeed with a silent permanent gap; stderr:\n{stderr}"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn roast_null_and_object_id_must_not_slip_past_the_bracket_guard() {
    // id_bracket's catch-all arm lumped Null, Object, Array, Regex … into ONE
    // bracket, so a collection whose min `_id` is null and max is an object
    // compared equal and slipped past ensure_uniform_id_type — while `$gt`
    // still cannot cross those BSON bands: the same silent loss the guard
    // exists to stop, in a new disguise (multi-agent hunt, confirmed live).
    let (_mongo, _duckdb) = needs::<(Mongo, DuckDb)>();
    use mongodb::bson::{Bson, doc};
    let db = unique_name("mnullobj");
    let m = MongoTest::connect(PORT, &db);
    m.drop_collection("t");
    m.insert_many(
        "t",
        vec![
            doc! { "_id": Bson::Null, "v": "null-id" },
            doc! { "_id": { "a": 1 }, "v": "obj1" },
            doc! { "_id": { "a": 2 }, "v": "obj2" },
            doc! { "_id": { "a": 3 }, "v": "obj3" },
        ],
    );

    // Keyset must refuse loudly — min/max sit in DIFFERENT BSON bands even
    // though both landed in the old catch-all bracket.
    let stderr = batch(&db, "t").mongo("page_size: 1").run_expect_fail();
    assert!(
        stderr.contains("heterogeneous"),
        "null+object _id must be refused as heterogeneous, not silently paged; \
         stderr:\n{stderr}"
    );

    // Full scan stays the remediation: all 4 docs, both bands.
    let fs = batch(&db, "t");
    fs.run_ok();
    assert_eq!(
        duckdb_dir_parquet_distinct_strings(&fs.out_dir(), "_id").len(),
        4,
        "full scan must read every doc across the null and object bands"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn roast_nan_id_refused_for_keyset_and_parallel_full_scan_complete() {
    // MongoDB comparison operators NEVER match NaN against a non-NaN operand,
    // and NaN sorts first within the numeric band. Found by the multi-agent
    // hunt, two silent-loss prongs (both bracket-0 numeric, so the heterogeneous
    // guard passes today):
    //  (a) keyset: a page boundary landing ON the NaN row makes the next filter
    //      `{_id: {$gt: NaN}}` match NOTHING → the whole remaining collection is
    //      silently dropped ("range exhausted");
    //  (b) parallel: every worker range `{$gte: lo, $lt: hi}` fails both bounds
    //      for NaN → the union of ranges is NOT the whole collection, the NaN
    //      doc silently vanishes while the run reports success.
    let (_mongo, _duckdb) = needs::<(Mongo, DuckDb)>();
    use mongodb::bson::doc;
    let db = unique_name("mnan");
    let m = MongoTest::connect(PORT, &db);
    m.drop_collection("t");
    m.insert_many(
        "t",
        vec![
            doc! { "_id": f64::NAN, "v": "nan" },
            doc! { "_id": 1_i64, "v": "a" },
            doc! { "_id": 2_i64, "v": "b" },
            doc! { "_id": 3_i64, "v": "c" },
        ],
    );

    // (a) keyset with the page boundary right after the NaN row (NaN sorts
    // first, page_size 1 ⇒ cursor == NaN) must refuse loudly, not truncate.
    let stderr = batch(&db, "t").mongo("page_size: 1").run_expect_fail();
    assert!(
        stderr.contains("NaN"),
        "keyset over a NaN _id must fail naming NaN, not silently lose the tail; \
         stderr:\n{stderr}"
    );

    // (b) parallel range fan-out must refuse loudly too, not drop the NaN doc.
    let stderr = batch(&db, "t")
        .mongo("page_size: 2")
        .export_line("parallel: 2")
        .run_expect_fail();
    assert!(
        stderr.contains("NaN"),
        "parallel ranges over a NaN _id must fail naming NaN, not drop the doc; \
         stderr:\n{stderr}"
    );

    // Remediation path: the full scan (single cursor, no seek) reads all 4.
    let fs = batch(&db, "t");
    fs.run_ok();
    assert_eq!(
        duckdb_dir_parquet_distinct_strings(&fs.out_dir(), "_id").len(),
        4,
        "full scan must read every doc including the NaN _id"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mongo_batch_flat_id_is_labelled_by_the_bson_types_the_collection_holds() {
    let _mongo = needs::<Mongo>();
    use mongodb::bson::{doc, oid::ObjectId};
    let db = unique_name("mlabel");
    let m = MongoTest::connect(PORT, &db);
    let number = "number (int, long, double or decimal)";
    let cases: [(&str, Vec<mongodb::bson::Document>, &str, &str, bool); 4] = [
        (
            "oid",
            (0..4)
                .map(|i| doc! { "_id": ObjectId::new(), "v": i })
                .collect(),
            "objectid",
            "exact",
            true,
        ),
        (
            "int",
            (1..=4_i64).map(|i| doc! { "_id": i, "v": i }).collect(),
            number,
            "logical_string",
            true,
        ),
        (
            "str",
            (1..=4)
                .map(|i| doc! { "_id": format!("s{i}"), "v": i })
                .collect(),
            "string",
            "logical_string",
            true,
        ),
        (
            "mix",
            vec![
                doc! { "_id": 1001_i64, "v": 1 },
                doc! { "_id": "1001", "v": 2 },
                doc! { "_id": ObjectId::new(), "v": 3 },
            ],
            "mixed",
            "logical_string",
            false,
        ),
    ];
    for (coll, docs, native, fidelity, keyset) in cases {
        m.drop_collection(coll);
        m.insert_many(coll, docs);
        let modes: &[(&str, &str)] = if keyset {
            &[
                ("", ""),
                ("page_size: 2", ""),
                ("page_size: 2", "parallel: 2"),
            ]
        } else {
            &[("", "")]
        };
        for mode in modes {
            let mut rig = batch(&db, coll);
            if !mode.0.is_empty() {
                rig = rig.mongo(mode.0);
            }
            if !mode.1.is_empty() {
                rig = rig.export_line(mode.1);
            }
            rig.run_ok();
            let want = (native.to_string(), fidelity.to_string());
            for got in parquet_field_labels(&rig.out_dir(), "_id") {
                assert_eq!(got, want, "{coll} _id label ({mode:?})");
            }
            for got in parquet_field_labels(&rig.out_dir(), "document") {
                assert_eq!(
                    got,
                    ("document".to_string(), "logical_string".to_string()),
                    "{coll} document label ({mode:?})"
                );
            }
        }
    }
}

/// The harm counters need `clusterMonitor`; a plain `read` login is refused them, and the export still delivers every document.
#[test]
#[ignore = "live: requires docker compose stand"]
fn mongo_readonly_login_exports_despite_denied_harm_probe() {
    let (_mongo, _duckdb) = needs::<(MongoAuth, DuckDb)>();

    // The `reader` login has `read` on harmdb but NOT `clusterMonitor`, so the
    // Tier-2 source-harm probe (serverStatus) is Unauthorized. The export must
    // ignore that and still read every document.
    let rig = Rig::mongo_batch("t").source_url(&mongo_auth_reader_url());
    rig.run_ok();
    assert_eq!(
        duckdb_dir_parquet_distinct_strings(&rig.out_dir(), "_id").len(),
        3,
        "the read-only export must still read every document"
    );
}

/// The refusal half of the auth row: WRONG credentials must fail LOUD naming
/// authentication — never a hung run, a silent empty export, or a partial one.
/// The oracle names the ONE thing that can produce the failure (the exit-status
/// rule): stderr must say auth, and the out dir must hold zero parquet.
#[test]
#[ignore = "live: requires docker compose stand"]
fn mongo_wrong_password_fails_loud_and_writes_nothing() {
    let _mongo = needs::<MongoAuth>();
    let bad =
        "mongodb://reader:WRONGPASS@127.0.0.1:27020/harmdb?authSource=harmdb&directConnection=true";
    let rig = Rig::mongo_batch("t").source_url(bad);
    let err = rig.run_expect_fail().to_lowercase();
    assert!(
        err.contains("refused the login"),
        "the failure must NAME the refused login, not a generic timeout: {err}"
    );
    let parts = std::fs::read_dir(rig.out_dir())
        .map(|d| {
            d.filter_map(|e| e.ok())
                .filter(|e| e.path().extension().is_some_and(|x| x == "parquet"))
                .count()
        })
        .unwrap_or(0);
    assert_eq!(parts, 0, "nothing may be exported off a refused login");
}

/// A text that is not UTF-8 is refused by code, by its field and by the `_id` of its document, on a whole collection, on pages and on ranges; the view the text names delivers, and so does the corrected document.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_document_with_a_text_that_is_not_utf8_is_refused_by_its_field() {
    use mongodb::bson::doc;
    let _mongo = needs::<Mongo>();
    let same = Refused::by_code("RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5);
    for (doc, place, unset) in [
        (doc! { "_id": 7_i64, "v": "ZZ" }, "field `v` holds", "v"),
        (
            doc! { "_id": 7_i64, "a": [{ "b": "ZZ" }] },
            "field `a.b` holds",
            "a.b",
        ),
    ] {
        let db = unique_name("mbadtext");
        let _guard = MongoDbGuard {
            port: PORT,
            db: db.clone(),
        };
        let mongo = MongoTest::connect(PORT, &db);
        mongo.seed_int_id("bench", 5);
        for id in 1..=4_i64 {
            let mut each = doc.clone();
            each.insert("_id", id);
            mongo.store_broken("pages", each);
        }
        mongo.store_broken("bench", doc);
        let paged = batch(&db, "pages").mongo("page_size: 2");
        assert_refused(&paged.run(), same);
        assert_refused(&paged.export_line("parallel: 2").run(), same);
        let mut rig = batch(&db, "bench");
        let said = rig.refuses_twice_and_walks_out(
            &["run"],
            &[],
            same,
            vec![
                Remedy::wrong("runs again as it is", Then::Refuses(same), |_| {}),
                Remedy::new(
                    &format!(
                        "A batch export can read a view without the field instead: `db.createView(\"bench_readable\", \"bench\", [{{ $unset: \"{unset}\" }}])`"
                    ),
                    Then::DeliversTheSource,
                    |r| {
                        let view = doc! { "create": "bench_readable", "viewOn": "bench", "pipeline": [{ "$unset": unset }] };
                        mongo.run_command_on(&db, view).expect("the view");
                        r.rebuilt(|rig| rig.repoint("bench_readable"));
                    },
                ),
                Remedy::new("Correct the document at the source", Then::DeliversTheSource, |_| {
                    mongo.delete_one("bench", 7);
                    mongo.append_one("bench", 7_i64, "x");
                }),
            ],
        );
        assert!(
            said.contains(&format!("document _id=7 of collection `bench`: {place}")),
            "{said}"
        );
    }
}

/// An `_id` that is not UTF-8 is refused as the field it is, on a whole collection and on pages.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_document_id_that_is_not_utf8_is_refused_by_name() {
    use mongodb::bson::doc;
    let _mongo = needs::<Mongo>();
    let same = Refused::by_code("RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5);
    let db = unique_name("mbadid");
    let _guard = MongoDbGuard {
        port: PORT,
        db: db.clone(),
    };
    let mongo = MongoTest::connect(PORT, &db);
    mongo.store_broken("bench", doc! { "_id": "ZZ" });
    mongo.store_broken("parts", doc! { "_id": { "k": "ZZ", "n": 1_i64 } });
    let out = batch(&db, "parts").run();
    assert_refused(&out, same);
    let said = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(said.contains("field `_id.k` holds"), "{said}");
    assert!(!said.contains("createView"), "{said}");
    for rig in [
        batch(&db, "bench"),
        batch(&db, "bench").mongo("page_size: 2"),
    ] {
        let out = rig.run();
        assert_refused(&out, same);
        let said = String::from_utf8_lossy(&out.stderr).into_owned();
        assert!(
            said.contains("collection `bench`: field `_id` holds"),
            "{said}"
        );
    }
}

/// `rivet doctor` tells a login without `serverStatus` what its runs lose, and says nothing to one that holds it.
#[test]
#[ignore = "live: requires docker compose stand"]
fn doctor_notes_the_right_that_harm_metrics_need() {
    let db = unique_name("harmnote");
    let account = ViewAccount::new(&db, "people");
    seed_people(&account);
    account.grant(vec![
        account.privilege("people", &["find"]),
        account.privilege("", &["listCollections"]),
    ]);
    for (url, noted) in [(account.url(), true), (ViewAccount::admin_url(&db), false)] {
        let out = tempfile::tempdir().unwrap();
        let rig = Rig::mongo_batch("people")
            .source_url(&url)
            .dest_path(out.path().to_path_buf());
        let said = rig
            .run_after(&["doctor"], &[], Pairing::GreenOnly)
            .preflight;
        let stdout = String::from_utf8_lossy(&said.stdout);
        assert!(said.status.success(), "{stdout}");
        assert_eq!(
            stdout.contains("may not run serverStatus"),
            noted,
            "{stdout}"
        );
    }
}
