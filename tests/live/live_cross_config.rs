//! One config option at a time on every engine: its destination, its file format, its codec, the columns it adds, the count check and the tuning profile it picks.

use std::path::Path;

use crate::common::need::{DuckDb, FakeGcs, Minio};
use crate::common::*;
use rivet::config::SourceType;

/// Rows each seeded source holds.
const ROWS: i64 = 100;

/// `destination: gcs`: the bucket holds every source row, counted by rivet's reader and by DuckDB.
fn a_gcs_destination_holds_every_row(kind: SourceType) {
    let (source, (gcs, _duckdb)) = seeded_full_with::<(FakeGcs, DuckDb)>(kind, ROWS);
    let bucket = "rivet-qa-stand-gcs";
    ensure_gcs_bucket(bucket);
    let prefix = unique_name("cross_gcs");
    source.rig.dest_gcs(bucket, &prefix, &gcs.url()).run_ok();
    let parts: Vec<String> = fake_gcs_object_names(bucket, &prefix)
        .into_iter()
        .filter(|k| k.ends_with(".parquet"))
        .collect();
    assert!(!parts.is_empty(), "the bucket holds a part under {prefix}");
    if let Some(expected) = source.parts {
        assert_eq!(parts.len(), expected, "one full read writes: {parts:?}");
    }
    assert_eq!(fake_gcs_parquet_total_rows(bucket, &prefix), 100);
    let store = duckdb_store_census(ObjectStore::FakeGcs, bucket, &prefix, &parts);
    assert_eq!(store.rows, 100, "read by DuckDB: {store:?}");
}

/// `destination: s3`: the bucket holds every source row, counted by rivet's reader and by DuckDB.
fn an_s3_destination_holds_every_row(kind: SourceType) {
    let (source, (minio, _duckdb)) = seeded_full_with::<(Minio, DuckDb)>(kind, ROWS);
    let bucket = "rivet-qa-stand-s3";
    ensure_minio_bucket(bucket);
    let prefix = unique_name("cross_s3");
    let env = [
        ("RIVET_TEST_MINIO_AK", MINIO_ACCESS_KEY),
        ("RIVET_TEST_MINIO_SK", MINIO_SECRET_KEY),
        ("AWS_EC2_METADATA_DISABLED", "true"),
    ];
    let out = source
        .rig
        .dest_s3(bucket, &prefix, &minio.url())
        .run_with_envs(&env);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(minio_parquet_total_rows(bucket, &prefix), 100);
    let store = duckdb_store_census(ObjectStore::Minio, bucket, &prefix, &[]);
    if let Some(expected) = source.parts {
        assert_eq!(
            store.files,
            i64::try_from(expected).unwrap(),
            "one full read writes: {store:?}"
        );
    }
    assert_eq!(store.rows, 100, "read by DuckDB: {store:?}");
}

/// The numbers the first cell of each line of the CSV files in `dir` holds, sorted; a header is no number.
fn csv_keys(dir: &Path) -> Vec<i64> {
    let mut keys: Vec<i64> = files_with_extension(dir, "csv")
        .iter()
        .flat_map(|file| {
            let text = std::fs::read_to_string(file).expect("a CSV part");
            text.lines()
                .filter_map(|line| line.split(',').next()?.trim().parse::<f64>().ok())
                .map(i64_trunc)
                .collect::<Vec<_>>()
        })
        .collect();
    keys.sort_unstable();
    keys
}

/// `format: csv`: the run writes `.csv` files alone and they hold each key once.
fn a_csv_export_holds_every_key(kind: SourceType) {
    let source = seeded_full(kind, ROWS);
    let rig = source.rig.with_format("csv");
    rig.run_ok();
    let out = rig.out_dir();
    assert!(
        files_with_extension(&out, "parquet").is_empty(),
        "`format: csv` writes no Parquet part"
    );
    assert_eq!(csv_keys(&out), (1..=ROWS).collect::<Vec<_>>());
}

/// `compression:` of each codec: every column chunk is stored under that codec and DuckDB reads each key once.
fn every_codec_is_written_and_read_back(kind: SourceType) {
    for (codec, stored) in [
        ("zstd", "ZSTD"),
        ("snappy", "SNAPPY"),
        ("gzip", "GZIP"),
        ("none", "UNCOMPRESSED"),
    ] {
        let source = seeded_full(kind, ROWS);
        let rig = source.rig.export_line(&format!("compression: {codec}"));
        rig.run_ok();
        rig.assert_complete(source.key, ROWS, &format!("compression: {codec}"));
        let codecs = duckdb_run_sql_json(&format!(
            "SELECT DISTINCT compression FROM parquet_metadata('{}/**/*.parquet')",
            rig.duckdb_dir()
        ));
        assert_eq!(
            codecs,
            serde_json::json!({ "columns": ["compression"], "rows": [[stored]] }),
            "`compression: {codec}` stores one codec, {stored}"
        );
    }
}

/// `rig` with both `meta_columns:` on delivers them, and the row hash differs on every row; the schema DuckDB reads.
fn meta_columns_tell_rows_apart(rig: Rig) -> std::collections::HashMap<String, String> {
    let rig = rig
        .export_line("meta_columns:")
        .export_line("  exported_at: true")
        .export_line("  row_hash: true");
    rig.run_ok();
    let dir = rig.duckdb_dir();
    let schema = duckdb_parse_describe(&duckdb_run_sql_json(&format!(
        "DESCRIBE SELECT * FROM read_parquet('{dir}/**/*.parquet')"
    )));
    for added in ["_rivet_exported_at", "_rivet_row_hash"] {
        assert!(schema.contains_key(added), "no {added} in {schema:?}");
    }
    let rows = duckdb_parquet_rows(dir);
    assert!(rows > 1, "fixture: one row tells nothing apart");
    assert_eq!(
        duckdb_parquet_distinct(dir, "_rivet_row_hash"),
        rows,
        "a cell the hash skipped makes two rows equal"
    );
    schema
}

/// `meta_columns` over the golden type matrix of a SQL engine, which holds a timestamp with a time zone, and over a MongoDB collection.
fn meta_columns_land_and_tell_rows_apart(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(e) => {
            let _duckdb = e.alive_with::<DuckDb>();
            let rig = e.rig("rivet_type_matrix").mode("full").duckdb_oracle();
            let schema = meta_columns_tell_rows_apart(rig);
            assert!(
                schema.values().any(|t| t.contains("WITH TIME ZONE")),
                "fixture: the type matrix holds a timestamp with a time zone: {schema:?}"
            );
        }
        LiveSource::Mongo => {
            meta_columns_tell_rows_apart(seeded_full(kind, ROWS).rig);
        }
    }
}

/// The count check agrees with the source: `run --reconcile` on every engine, and `rivet reconcile` per chunk window where a chunked run records them; its report names what it compared.
fn reconcile_agrees_with_the_source(kind: SourceType) {
    let mut source = seeded_full(kind, ROWS);
    if let LiveSource::Sql(e) = LiveSource::of(kind) {
        let lines = [
            "chunk_column: id",
            "chunk_size: 30",
            "chunk_checkpoint: true",
        ];
        source.rig = e.staged(source.rig, "chunked", &lines);
    }
    let rig = &source.rig;
    let run = rig.run_args(&["--reconcile"]);
    let said = String::from_utf8_lossy(&run.stderr);
    assert!(run.status.success(), "run --reconcile:\n{said}");
    assert!(
        said.contains("MATCH") && !said.contains("MISMATCH"),
        "run --reconcile reports a match:\n{said}"
    );
    rig.assert_complete(source.key, ROWS, "beside the verdict of --reconcile");
    if let LiveSource::Mongo = LiveSource::of(kind) {
        return;
    }
    let pretty = rig.cli(&["reconcile", "--export", rig.export_name()]);
    let said = String::from_utf8_lossy(&pretty.stdout);
    assert!(pretty.status.success(), "rivet reconcile:\n{said}");
    for part in [
        "4 match, 0 mismatch",
        "100",
        "Evidence",
        "RECORDED",
        "not a re-read",
        "rivet validate --depth full",
    ] {
        assert!(said.contains(part), "the report says `{part}`:\n{said}");
    }
    let json = rig.cli(&[
        "reconcile",
        "--export",
        rig.export_name(),
        "--format",
        "json",
    ]);
    let report: serde_json::Value = serde_json::from_slice(&json.stdout).expect("a JSON report");
    let windows = report["partitions"].as_array().expect("partitions");
    assert_eq!(windows.len(), 4, "100 keys by 30: {report}");
    assert!(
        windows.iter().all(|w| w["status"] == "match"),
        "every window matches the source: {report}"
    );
}

/// A config that names every tuning key an older rivet read, and the environment that chose a profile, delivers the source and is told once for each what to write instead.
fn an_older_tuning_runs_in_todays_settings(kind: SourceType) {
    let source = seeded_full(kind, ROWS);
    let rig = source
        .rig
        .source_line("environment: local")
        .source_line("tuning: {max_batch_memory_mb: 16, on_batch_memory_exceeded: fail, memory_threshold_mb: 1}")
        .export_line("tuning: {profile: safe, min_parallel: 2, retry_backoff_ms: 9}");
    let out = rig.run_with_envs(&[("RUST_LOG", "warn")]);
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{said}");
    for line in [
        "`tuning.max_batch_memory_mb: 16` is ",
        "`tuning.profile: safe` is an older setting",
        "`tuning.on_batch_memory_exceeded` is not read any more",
        "`tuning.memory_threshold_mb` is not read any more",
        "`tuning.min_parallel` is not read any more",
        "`tuning.retry_backoff_ms` is not read any more",
    ] {
        assert_eq!(said.matches(line).count(), 1, "{line}\n{said}");
    }
    assert!(!said.contains("profile="), "{said}");
    assert_eq!(
        total_parquet_rows(&rig.out_dir()),
        usize::try_from(ROWS).unwrap(),
        "every row is delivered\n{said}"
    );
}

/// A setting one past the largest value rivet takes is refused before the source is opened, and nothing is written. Fix cell of #1782, #1787, #1823.
fn a_setting_past_its_bound_is_refused(kind: SourceType) {
    let mut source = seeded_full(kind, ROWS);
    for (setting, line) in [
        ("max_value_mb", "tuning: {max_value_mb: 8796093022208}"),
        ("parallel", "parallel: 513"),
        ("parallel", "parallel: 65"),
        ("upload_parallelism", "upload_parallelism: 0"),
        ("upload_parallelism", "upload_parallelism: 17"),
    ] {
        source.rig.rebuilt(|r| r.restage("full", &[line]));
        let rig = &source.rig;
        let out = rig.run();
        assert_refused(&out, Refused::by_code("RIVET_CONFIG_VALUE_OUT_OF_RANGE", 1));
        let said = String::from_utf8_lossy(&out.stderr);
        assert!(said.contains(setting), "{line}\n{said}");
        assert_eq!(total_parquet_rows(&rig.out_dir()), 0, "{line}");
    }
}

/// A parallel range export whose config names a memory threshold no process fits in ends and delivers every row. Fix cell of #1844.
fn a_low_memory_threshold_never_holds_a_parallel_run(kind: SourceType) {
    let engine = sql(kind);
    let source = seeded_full(kind, ROWS);
    let lines = ["chunk_column: id", "chunk_size: 20", "parallel: 2"];
    let rig = engine
        .staged(source.rig, "chunked", &lines)
        .source_line("tuning: {memory_threshold_mb: 1}");
    let out = rig
        .run_with_envs_bounded(&[], std::time::Duration::from_secs(30))
        .expect("the run waits without end for memory that nothing frees");
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        total_parquet_rows(&rig.out_dir()),
        usize::try_from(ROWS).unwrap()
    );
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_dest_gcs_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_gcs_destination_holds_every_row(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_dest_gcs_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_gcs_destination_holds_every_row(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_dest_gcs_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_gcs_destination_holds_every_row(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_dest_gcs_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_gcs_destination_holds_every_row(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_dest_gcs_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_gcs_destination_holds_every_row(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_dest_s3_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_s3_destination_holds_every_row(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_dest_s3_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_s3_destination_holds_every_row(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_dest_s3_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_s3_destination_holds_every_row(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_dest_s3_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_s3_destination_holds_every_row(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_dest_s3_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    an_s3_destination_holds_every_row(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_format_csv_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_csv_export_holds_every_key(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_format_csv_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_csv_export_holds_every_key(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_format_csv_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_csv_export_holds_every_key(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_format_csv_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_csv_export_holds_every_key(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_format_csv_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_csv_export_holds_every_key(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_compression_codecs_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    every_codec_is_written_and_read_back(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_compression_codecs_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    every_codec_is_written_and_read_back(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_compression_codecs_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    every_codec_is_written_and_read_back(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_compression_codecs_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    every_codec_is_written_and_read_back(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_compression_codecs_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    every_codec_is_written_and_read_back(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_meta_columns_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    meta_columns_land_and_tell_rows_apart(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_meta_columns_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    meta_columns_land_and_tell_rows_apart(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_meta_columns_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    meta_columns_land_and_tell_rows_apart(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_meta_columns_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    meta_columns_land_and_tell_rows_apart(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_meta_columns_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    meta_columns_land_and_tell_rows_apart(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn reconcile_agrees_with_the_source_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    reconcile_agrees_with_the_source(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn reconcile_agrees_with_the_source_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    reconcile_agrees_with_the_source(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn reconcile_agrees_with_the_source_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    reconcile_agrees_with_the_source(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn reconcile_agrees_with_the_source_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    reconcile_agrees_with_the_source(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn reconcile_agrees_with_the_source_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    reconcile_agrees_with_the_source(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_older_tuning_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_older_tuning_runs_in_todays_settings(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_older_tuning_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_older_tuning_runs_in_todays_settings(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_older_tuning_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_older_tuning_runs_in_todays_settings(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_older_tuning_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_older_tuning_runs_in_todays_settings(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_older_tuning_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    an_older_tuning_runs_in_todays_settings(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_setting_past_its_bound_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_setting_past_its_bound_is_refused(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_setting_past_its_bound_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_setting_past_its_bound_is_refused(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_setting_past_its_bound_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_setting_past_its_bound_is_refused(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_setting_past_its_bound_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_setting_past_its_bound_is_refused(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_setting_past_its_bound_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_setting_past_its_bound_is_refused(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_low_memory_threshold_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_low_memory_threshold_never_holds_a_parallel_run(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_low_memory_threshold_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_low_memory_threshold_never_holds_a_parallel_run(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_low_memory_threshold_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_low_memory_threshold_never_holds_a_parallel_run(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_low_memory_threshold_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_low_memory_threshold_never_holds_a_parallel_run(SourceType::Oracle)
}

// @generated end
