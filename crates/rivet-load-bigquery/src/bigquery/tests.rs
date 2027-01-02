use crate::bigquery::ddl::{
    build_adoption_sql, build_alter_add_columns_sql, build_clone_sql, build_column_overlap_sql,
    build_create_changes_sql, build_empty_table_sql, build_file_schema, build_leftovers_sql,
    build_load_data_sql, build_rebuild_copy_sql, build_rebuild_swap_sql, build_rename_columns_sql,
    build_schema, empty_run_note, leftover_names,
};
use crate::bigquery::row_policies::{build_policies_sql, build_policy_probe_sql};
use crate::bigquery::shape::{
    DAY_MS, TableProps, TableShape, changelog_options_sql, changelog_partition, classify_drift,
    clustering_patch, creation_options, keeps_own_clustering, options_drift, parse_table_props,
    parse_table_shape, rebuild_policy_refusal, shape_conflict, table_clustering, unwanted_expiry,
};
use crate::bigquery::{
    BigQueryLoader, augment_partition_limit, build_labels, clusterable, compact_summary,
    is_meta_column, nothing_to_compact, sanitize_label,
};
use crate::bq_rest::RowPolicy;
use crate::bq_rest::stand::StandApi as _;
use crate::load::TargetLoader;
use crate::load::plan::{Clustering, Granularity, PartitionKey, TablePartition};
use crate::types::target::{BqType, FileColumn, TargetColumnSpec, TargetStatus};

fn spec(name: &str, cast: Option<&str>, status: TargetStatus) -> TargetColumnSpec {
    TargetColumnSpec {
        column_name: name.into(),
        target_type: BqType::Json.into(),
        autoload_type: BqType::Bytes.into(),
        status,
        note: None,
        cast_sql: cast.map(String::from),
        fill: None,
        read_from: None,
    }
}

fn uris() -> Vec<String> {
    vec!["gs://b/a.parquet".into(), "gs://b/b.parquet".into()]
}

/// The batched whole-table load ends with the target REPLACED by a clone of the staging table.
#[test]
fn the_clone_replaces_the_target_with_the_staging_table() {
    assert_eq!(
        build_clone_sql("p.d.t", "p.d.t__staging", None),
        "CREATE OR REPLACE TABLE `p.d.t` CLONE `p.d.t__staging`;"
    );
    assert_eq!(
        build_clone_sql("p.d.t", "p.d.t__staging", Some(7)),
        "CREATE OR REPLACE TABLE `p.d.t` CLONE `p.d.t__staging` OPTIONS(expiration_timestamp = TIMESTAMP_MILLIS(7));"
    );
}

#[test]
fn column_overlap_probes_lowercase_the_export_names() {
    let (total, matched) = build_column_overlap_sql("p", "d", "orders", &["Id", "amount"]);
    assert_eq!(
        total,
        "SELECT COUNT(*) AS n FROM `p.d`.INFORMATION_SCHEMA.COLUMNS WHERE table_name = 'orders'"
    );
    assert!(
        matched.ends_with("AND LOWER(column_name) IN ('id', 'amount')"),
        "{matched}"
    );
}

#[test]
fn adoption_renames_the_full_table_then_adds_the_meta_columns() {
    let sql = build_adoption_sql(
        "p.d.orders",
        "orders",
        "p.d.orders__changes",
        &TableShape::default(),
    );
    assert_eq!(sql.len(), 2, "{sql:?}");
    assert_eq!(
        sql[0],
        "ALTER TABLE `p.d.orders` RENAME TO orders__changes;"
    );
    assert!(sql[1].starts_with("ALTER TABLE `p.d.orders__changes`"));
    for col in ["`__op` STRING", "`__pos` STRING", "`__seq` INT64"] {
        assert!(sql[1].contains(col), "{}", sql[1]);
    }
}

#[test]
fn changelog_drift_follows_only_a_declared_partition_or_clustering() {
    use crate::load::ChangelogDrift;
    let shape = TableShape {
        partition: Some(time_key(Some("ts"), Granularity::Day)),
        cluster: vec!["id".into()],
        require_partition_filter: false,
        expiration_ms: None,
        bytes: Some(42),
    };
    let monthly = time_key(Some("ts"), Granularity::Month);
    let daily = time_key(Some("ts"), Granularity::Day);
    let v = vec!["v".to_string()];
    assert_eq!(
        classify_drift(&shape, Some(&monthly), Some(&v)),
        Some(ChangelogDrift::Partition {
            existing: "`ts` by day".into(),
            declared: "`ts` by month".into(),
            bytes: Some(42),
        }),
        "a partition difference comes first"
    );
    assert_eq!(
        classify_drift(&shape, Some(&daily), Some(&v)),
        Some(ChangelogDrift::Cluster {
            existing: vec!["id".into()],
            declared: v.clone(),
        })
    );
    assert_eq!(classify_drift(&shape, None, None), None, "nothing declared");
    assert_eq!(classify_drift(&shape, Some(&daily), None), None);
    assert_eq!(
        classify_drift(&shape, Some(&daily), Some(&["ID".to_string()])),
        None,
        "the same clustering, compared without case"
    );
    assert!(keeps_own_clustering(&shape, &v, false));
    assert!(!keeps_own_clustering(&shape, &v, true));
    assert!(!keeps_own_clustering(&shape, &["id".to_string()], false));
}

#[test]
fn a_recluster_patches_the_fields_or_clears_them() {
    assert_eq!(
        clustering_patch(&["a".into(), "b".into()]),
        serde_json::json!({ "clustering": { "fields": ["a", "b"] } })
    );
    assert_eq!(
        clustering_patch(&[]),
        serde_json::json!({ "clustering": null })
    );
}

#[test]
fn a_rebuild_copies_the_log_in_the_declared_shape_then_swaps_it_in() {
    let p = partition_at(time_key(Some("ts"), Granularity::Month), Some(30), true);
    let copy = build_rebuild_copy_sql(
        "p.d.t__changes__rebuild",
        "p.d.t__changes",
        Some(&p),
        &["id".into()],
        &TableProps::default(),
    );
    assert_eq!(
        copy,
        "CREATE TABLE `p.d.t__changes__rebuild`\nPARTITION BY TIMESTAMP_TRUNC(ts, DAY)\n\
         CLUSTER BY `id`\nOPTIONS(partition_expiration_days = 30)\nAS SELECT * FROM `p.d.t__changes`;"
    );
    assert!(!copy.contains("require_partition_filter"));
    let swap = build_rebuild_swap_sql(
        "p.d.t__changes",
        "p.d.t__changes__rebuild",
        "p.d.t__changes__old",
        "t__changes",
        "t__changes__old",
    );
    assert_eq!(
        swap,
        [
            "ALTER TABLE `p.d.t__changes` RENAME TO t__changes__old;",
            "ALTER TABLE `p.d.t__changes__rebuild` RENAME TO t__changes;",
            "DROP TABLE `p.d.t__changes__old`;",
        ]
    );
    let flat = build_rebuild_copy_sql("r", "c", None, &[], &TableProps::default());
    assert_eq!(flat, "CREATE TABLE `r`\nAS SELECT * FROM `c`;");
}

/// `CREATE TABLE … AS SELECT` carries rows only.
#[test]
fn a_rebuild_carries_the_logs_properties_and_refuses_the_policies_it_cannot() {
    let meta = serde_json::json!({
        "description": "orders \"log\"",
        "friendlyName": "Orders",
        "labels": { "team": "data", "env": "prod" },
        "expirationTime": "1800000000000",
        "encryptionConfiguration": { "kmsKeyName": "projects/p/locations/eu/keyRings/r/cryptoKeys/k" },
        "schema": { "fields": [
            { "name": "id", "type": "INTEGER", "description": "" },
            { "name": "email", "description": "a \"b\"", "type": "STRING", "policyTags": { "names": ["projects/p/taxonomies/1/policyTags/2"] } },
            { "name": "v", "type": "STRING", "policyTags": { "names": [] } }
        ] }
    });
    let props = parse_table_props(&meta);
    assert_eq!(
        props,
        TableProps {
            description: Some("orders \"log\"".into()),
            friendly_name: Some("Orders".into()),
            labels: vec![
                ("env".into(), "prod".into()),
                ("team".into(), "data".into())
            ],
            expiration_ms: Some(1_800_000_000_000),
            kms_key_name: Some("projects/p/locations/eu/keyRings/r/cryptoKeys/k".into()),
            column_descriptions: vec![("email".into(), "a \"b\"".into())],
            policy_tagged: vec!["email".into()],
        }
    );
    let plain = TableProps {
        policy_tagged: vec![],
        ..props.clone()
    };
    let copy = build_rebuild_copy_sql("r", "c", None, &[], &plain);
    assert_eq!(
        copy,
        "CREATE TABLE `r`\nOPTIONS(description = \"orders \\\"log\\\"\", friendly_name = \"Orders\", \
         labels = [(\"env\", \"prod\"), (\"team\", \"data\")], \
         expiration_timestamp = TIMESTAMP_MILLIS(1800000000000), \
         kms_key_name = \"projects/p/locations/eu/keyRings/r/cryptoKeys/k\")\nAS SELECT * FROM `c`;"
    );
    let p = partition_at(time_key(Some("ts"), Granularity::Day), Some(30), false);
    let with_partition = build_rebuild_copy_sql("r", "c", Some(&p), &[], &plain);
    assert!(
        with_partition.contains("OPTIONS(partition_expiration_days = 30, description = "),
        "{with_partition}"
    );
    assert_eq!(
        parse_table_props(&serde_json::json!({})),
        TableProps::default()
    );

    assert_eq!(rebuild_policy_refusal("p.d.t__changes", &plain, 0), None);
    let why = rebuild_policy_refusal("p.d.t__changes", &props, 2).unwrap();
    assert!(
        why.contains("policy tags on `email`") && why.contains("2 row access policy"),
        "{why}"
    );
    assert!(why.contains("nothing was changed"), "{why}");
    let why = rebuild_policy_refusal("p.d.t__changes", &plain, 1).unwrap();
    assert!(!why.contains("policy tags"), "{why}");
}

#[test]
fn the_leftovers_probe_names_what_an_interrupted_rebuild_left() {
    let names = [
        "t__changes__rebuild".to_string(),
        "t__changes__old".to_string(),
    ];
    let sql = build_leftovers_sql("p", "d", &names);
    assert_eq!(
        sql,
        "SELECT 1 * COUNTIF(table_name = 't__changes__rebuild') + 2 * COUNTIF(table_name = \
         't__changes__old') AS n FROM `p.d`.INFORMATION_SCHEMA.TABLES"
    );
    assert!(leftover_names(0, &names).is_empty());
    assert_eq!(leftover_names(1, &names), ["t__changes__rebuild"]);
    assert_eq!(leftover_names(2, &names), ["t__changes__old"]);
    assert_eq!(leftover_names(3, &names), names);
}

#[test]
fn the_log_takes_a_partition_without_a_filter_or_a_load_date_expiry() {
    let column = partition_at(time_key(Some("ts"), Granularity::Day), Some(400), true);
    let log = changelog_partition(&column);
    assert_eq!(
        (log.expiration_days, log.require_filter),
        (Some(400), false)
    );
    assert_eq!(log.key, column.key);
    let ingestion = partition_at(time_key(None, Granularity::Day), Some(3), true);
    let log = changelog_partition(&ingestion);
    assert_eq!((log.expiration_days, log.require_filter), (None, false));
    assert_eq!(changelog_options_sql(&ingestion), None);
}

/// Every row of a run shares one `_rivet_exported_at`, so a log partitioned on it is partitioned by load date.
#[test]
fn the_log_never_expires_partitions_on_the_export_stamp() {
    let stamp = partition_at(
        time_key(Some(crate::enrich::COL_EXPORTED_AT), Granularity::Day),
        Some(30),
        false,
    );
    assert_eq!(changelog_partition(&stamp).expiration_days, None);
    assert_eq!(changelog_options_sql(&stamp), None);
    let shape = TableShape {
        partition: Some(time_key(
            Some(crate::enrich::COL_EXPORTED_AT),
            Granularity::Day,
        )),
        expiration_ms: Some(30 * DAY_MS),
        ..TableShape::default()
    };
    assert!(shape.expires_load_dates());
    let adoption = build_adoption_sql("p.d.t", "t", "p.d.t__changes", &shape);
    assert!(
        adoption
            .iter()
            .any(|s| s.contains("partition_expiration_days = NULL")),
        "{adoption:?}"
    );
    let range = TablePartition {
        key: PartitionKey::Range {
            column: "n".into(),
            start: 0,
            end: 100,
            interval: 10,
        },
        expr: "RANGE_BUCKET(n, GENERATE_ARRAY(0, 100, 10))".into(),
        expiration_days: Some(30),
        require_filter: false,
    };
    assert_eq!(creation_options(true, Some(&range)), None);
    assert_eq!(changelog_options_sql(&range), None);
}

#[test]
fn clusterable_names_the_types_bigquery_clusters_on() {
    for t in [
        BqType::BigNumeric,
        BqType::Bool,
        BqType::Date,
        BqType::DateTime,
        BqType::Int64,
        BqType::Numeric,
        BqType::String,
        BqType::Timestamp,
    ] {
        assert!(clusterable(&t.clone().into()), "{t}");
    }
    for t in [
        BqType::Float64,
        BqType::Time,
        BqType::Bytes,
        BqType::Json,
        BqType::Array(Box::new(BqType::Int64)),
        BqType::PlainArray(Box::new(BqType::Int64)),
    ] {
        assert!(!clusterable(&t.clone().into()), "{t}");
    }
    assert!(
        !clusterable(&crate::types::target::SfType::Date.into()),
        "a Snowflake type is not a BigQuery clustering key"
    );
}

/// A `tables.get` resource with the given partitioning, clustering and options.
fn meta(partition: serde_json::Value, cluster: &[&str], require_filter: bool) -> serde_json::Value {
    let mut m = serde_json::json!({ "type": "TABLE", "numRows": "3" });
    if let Some(tp) = partition.get("time") {
        m["timePartitioning"] = tp.clone();
    }
    if let Some(rp) = partition.get("range") {
        m["rangePartitioning"] = rp.clone();
    }
    if !cluster.is_empty() {
        m["clustering"] = serde_json::json!({ "fields": cluster });
    }
    if require_filter {
        m["requirePartitionFilter"] = serde_json::json!(true);
    }
    m
}

fn time_key(column: Option<&str>, granularity: Granularity) -> PartitionKey {
    PartitionKey::Time {
        column: column.map(String::from),
        granularity,
    }
}

fn partition_at(
    key: PartitionKey,
    expiration_days: Option<u32>,
    require_filter: bool,
) -> TablePartition {
    TablePartition {
        expr: "TIMESTAMP_TRUNC(ts, DAY)".into(),
        key,
        expiration_days,
        require_filter,
    }
}

#[test]
fn adoption_drops_the_partition_filter_and_load_date_expiry() {
    let shape = parse_table_shape(&meta(
        serde_json::json!({ "time": { "type": "DAY", "expirationMs": "2592000000", "requirePartitionFilter": true } }),
        &[],
        false,
    ));
    let sql = build_adoption_sql("p.d.t", "t", "p.d.t__changes", &shape).join("\n");
    assert!(
        sql.contains("SET OPTIONS(require_partition_filter = false)"),
        "{sql}"
    );
    assert!(
        sql.contains("SET OPTIONS(partition_expiration_days = NULL)"),
        "{sql}"
    );

    let column_partitioned = parse_table_shape(&meta(
        serde_json::json!({ "time": { "type": "DAY", "field": "d", "expirationMs": "2592000000" } }),
        &[],
        false,
    ));
    let sql = build_adoption_sql("p.d.t", "t", "p.d.t__changes", &column_partitioned).join("\n");
    assert!(!sql.contains("partition_expiration_days"), "{sql}");
    assert!(!sql.contains("require_partition_filter"), "{sql}");
}

#[test]
fn tables_get_metadata_yields_the_shape() {
    let shape = parse_table_shape(&meta(
        serde_json::json!({ "time": { "type": "HOUR", "field": "ts", "expirationMs": "86400000" } }),
        &["v", "order"],
        true,
    ));
    assert_eq!(
        shape,
        TableShape {
            partition: Some(time_key(Some("ts"), Granularity::Hour)),
            cluster: vec!["v".into(), "order".into()],
            require_partition_filter: true,
            expiration_ms: Some(DAY_MS),
            bytes: None,
        }
    );
    let range = parse_table_shape(&meta(
        serde_json::json!({ "range": { "field": "n", "range": { "start": "0", "end": "1000", "interval": "10" } } }),
        &[],
        false,
    ));
    assert_eq!(
        range.partition,
        Some(PartitionKey::Range {
            column: "n".into(),
            start: 0,
            end: 1000,
            interval: 10
        })
    );
    let ingestion = parse_table_shape(&meta(
        serde_json::json!({ "time": { "type": "DAY", "expirationMs": "3" } }),
        &[],
        false,
    ));
    assert_eq!(ingestion.partition, Some(time_key(None, Granularity::Day)));
    assert!(ingestion.expires_load_dates());
    assert!(
        !shape.expires_load_dates(),
        "a column partition's expiry is not a load-date one"
    );
    let plain = parse_table_shape(&serde_json::json!({ "type": "TABLE" }));
    assert_eq!(plain, TableShape::default());
}

#[test]
fn creation_options_ride_only_on_a_creating_load() {
    let p = partition_at(time_key(Some("ts"), Granularity::Day), Some(400), true);
    assert_eq!(
        creation_options(true, Some(&p)).as_deref(),
        Some("partition_expiration_days = 400, require_partition_filter = true")
    );
    assert_eq!(
        creation_options(false, Some(&p)),
        None,
        "an existing table is altered instead"
    );
    assert_eq!(creation_options(true, None), None);
    let bare = partition_at(time_key(Some("ts"), Granularity::Day), None, false);
    assert_eq!(creation_options(true, Some(&bare)), None);
    let sql = build_load_data_sql(
        "p.d.t",
        true,
        "  `ts` TIMESTAMP",
        Some(&p.expr),
        &[],
        creation_options(true, Some(&p)).as_deref(),
        &uris(),
    );
    assert!(
        sql.contains("PARTITION BY TIMESTAMP_TRUNC(ts, DAY)\nOPTIONS(partition_expiration_days = 400, require_partition_filter = true)\nFROM FILES"),
        "{sql}"
    );
}

#[test]
fn options_drift_alters_only_what_differs() {
    let shape = TableShape {
        partition: Some(time_key(Some("ts"), Granularity::Day)),
        cluster: vec![],
        require_partition_filter: true,
        expiration_ms: Some(400 * DAY_MS),
        bytes: None,
    };
    let same = partition_at(time_key(Some("ts"), Granularity::Day), Some(400), true);
    assert_eq!(options_drift("p.d.t", Some(&shape), Some(&same)), None);
    let shorter = partition_at(time_key(Some("ts"), Granularity::Day), Some(30), true);
    assert_eq!(
        options_drift("p.d.t", Some(&shape), Some(&shorter)).as_deref(),
        Some("ALTER TABLE `p.d.t` SET OPTIONS(partition_expiration_days = 30);")
    );
    let cleared = partition_at(time_key(Some("ts"), Granularity::Day), None, false);
    assert_eq!(
        options_drift("p.d.t", Some(&shape), Some(&cleared)).as_deref(),
        Some(
            "ALTER TABLE `p.d.t` SET OPTIONS(partition_expiration_days = NULL, require_partition_filter = false);"
        )
    );
    assert_eq!(
        options_drift("p.d.t", None, Some(&shorter)),
        None,
        "a new table took its options at creation"
    );
    assert_eq!(options_drift("p.d.t", Some(&shape), None), None);
}

#[test]
fn a_changelog_is_partitioned_like_the_table_but_never_requires_a_filter() {
    let p = partition_at(time_key(Some("ts"), Granularity::Day), Some(400), true);
    let sql = build_create_changes_sql(
        "p.d.t__changes",
        "  `ts` TIMESTAMP",
        Some(&p),
        &["id".into()],
    );
    assert!(sql.contains("PARTITION BY TIMESTAMP_TRUNC(ts, DAY)\nCLUSTER BY `id`\nOPTIONS(partition_expiration_days = 400)"), "{sql}");
    assert!(!sql.contains("require_partition_filter"), "{sql}");
    let mut ingestion = partition_at(time_key(None, Granularity::Day), Some(3), false);
    ingestion.expr = "_PARTITIONDATE".into();
    let sql = build_create_changes_sql("p.d.t__changes", "  `id` INT64", Some(&ingestion), &[]);
    assert!(sql.ends_with("PARTITION BY _PARTITIONDATE;"), "{sql}");
    assert!(
        !sql.contains("expiration"),
        "load-date partitions of a log never expire: {sql}"
    );
}

fn typed(name: &str, target_type: BqType) -> TargetColumnSpec {
    TargetColumnSpec {
        column_name: name.into(),
        target_type: target_type.into(),
        autoload_type: BqType::Bytes.into(),
        status: TargetStatus::Ok,
        note: None,
        cast_sql: None,
        fill: None,
        read_from: None,
    }
}

#[test]
fn schema_declares_each_columns_native_target_type() {
    let s = build_schema(&[
        typed("id", BqType::Int64),
        typed("json_col", BqType::Json),
        typed("dt_col", BqType::DateTime),
    ]);
    assert!(s.contains("`id` INT64"));
    assert!(s.contains("`json_col` JSON"));
    assert!(s.contains("`dt_col` DATETIME"));
}

#[test]
fn load_data_declares_native_schema_and_is_a_free_batch_load() {
    let schema = build_schema(&[typed("id", BqType::Int64), typed("json_col", BqType::Json)]);
    let sql = build_load_data_sql("p.d.orders", true, &schema, None, &[], None, &uris());
    assert!(sql.starts_with("LOAD DATA OVERWRITE `p.d.orders` ("));
    assert!(sql.contains("`json_col` JSON"));
    assert!(sql.contains("format = 'PARQUET'"));
    assert!(sql.contains("'gs://b/a.parquet'"));
    assert!(!sql.contains("PARTITION BY"));
}

#[test]
fn load_data_append_uses_into() {
    let schema = build_schema(&[typed("id", BqType::Int64)]);
    let sql = build_load_data_sql("p.d.orders", false, &schema, None, &[], None, &uris());
    assert!(sql.starts_with("LOAD DATA INTO `p.d.orders`"));
}

#[test]
fn load_data_emits_partition_and_cluster_when_configured() {
    let schema = build_schema(&[typed("id", BqType::Int64)]);
    let sql = build_load_data_sql(
        "p.d.orders",
        true,
        &schema,
        Some("DATE(created_at)"),
        &["customer_id".into(), "region".into()],
        None,
        &uris(),
    );
    assert!(sql.contains("PARTITION BY DATE(created_at)"));
    assert!(sql.contains("CLUSTER BY `customer_id`, `region`"));
    assert!(!sql.contains("OPTIONS"));
}

#[test]
fn an_existing_tables_shape_conflicts_when_partitioning_or_clustering_differ() {
    let existing = TableShape {
        partition: Some(time_key(Some("d"), Granularity::Day)),
        cluster: vec!["v".into()],
        require_partition_filter: false,
        expiration_ms: None,
        bytes: None,
    };
    let id = vec!["id".to_string()];
    let diff = shape_conflict(&existing, None, Some(&id)).expect("differs");
    assert!(diff.contains("partitioned by `d` by day"), "{diff}");
    assert!(diff.contains("declares no partitioning"), "{diff}");
    assert!(
        diff.contains("clustered on `v`, `cluster_by` is `id`"),
        "{diff}"
    );

    let same_key = time_key(Some("D"), Granularity::Day);
    assert_eq!(
        shape_conflict(&existing, Some(&same_key), Some(&["V".to_string()])),
        None,
        "the same shape, names compared without case"
    );
    let monthly = time_key(Some("d"), Granularity::Month);
    let diff =
        shape_conflict(&existing, Some(&monthly), Some(&["v".to_string()])).expect("differs");
    assert!(
        diff.contains("partitioned by `d` by day, the load declares `d` by month"),
        "{diff}"
    );
    assert!(!diff.contains("clustered"), "{diff}");

    let with_options = TableShape {
        require_partition_filter: true,
        expiration_ms: Some(DAY_MS),
        bytes: None,
        ..existing.clone()
    };
    assert_eq!(
        shape_conflict(&with_options, Some(&same_key), Some(&["v".to_string()])),
        None,
        "options are altered in place, never a conflict"
    );
    let plain = TableShape::default();
    assert_eq!(shape_conflict(&plain, None, Some(&[])), None);
    let diff = shape_conflict(&plain, None, Some(&id)).expect("differs");
    assert!(diff.contains("clustered on nothing"), "{diff}");
    assert!(!diff.contains("partitioned"), "{diff}");
}

/// A table a 0.23 load created unclustered meets a 0.26 config whose `cluster_by` defaults to `auto` (= the key).
#[test]
fn an_unwritten_cluster_by_follows_the_table_it_overwrites() {
    let unclustered = TableShape::default();
    let on_v = TableShape {
        cluster: vec!["v".into()],
        ..TableShape::default()
    };
    assert_eq!(shape_conflict(&unclustered, None, None), None);
    assert_eq!(shape_conflict(&on_v, None, None), None);
    assert!(shape_conflict(&on_v, None, Some(&["id".to_string()])).is_some());

    let auto = Clustering::Auto(vec!["id".into()]);
    let written = Clustering::Written(vec!["id".into()]);
    assert_eq!(
        table_clustering(&auto, Some(&unclustered)),
        &Vec::<String>::new()
    );
    assert_eq!(table_clustering(&auto, Some(&on_v)), ["v"]);
    assert_eq!(
        table_clustering(&auto, None),
        ["id"],
        "a new table takes the key"
    );
    assert_eq!(table_clustering(&written, Some(&on_v)), ["id"]);
    assert_eq!(table_clustering(&written, None), ["id"]);
}

#[test]
fn an_unclustered_changelog_carries_no_cluster_clause() {
    let create = build_create_changes_sql("p.d.t__changes", "  `id` INT64", None, &[]);
    assert!(!create.contains("CLUSTER BY"), "{create}");
    assert!(
        create.ends_with(")\n;") || create.ends_with(");"),
        "{create}"
    );
}

#[test]
fn create_changes_clusters_on_pk_capped_at_four_columns() {
    let schema = build_schema(&[typed("__op", BqType::String), typed("id", BqType::Int64)]);
    let sql = build_create_changes_sql("p.d.orders__changes", &schema, None, &["id".into()]);
    assert!(sql.starts_with("CREATE TABLE IF NOT EXISTS `p.d.orders__changes` ("));
    assert!(sql.contains("CLUSTER BY `id`"));
    let wide: Vec<String> = ["a", "b", "c", "d", "e"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    let sql2 = build_create_changes_sql("t", &schema, None, &wide);
    let bt = |c: &str| format!("`{c}`");
    assert!(sql2.contains(&format!(
        "CLUSTER BY {}, {}, {}, {}",
        bt("a"),
        bt("b"),
        bt("c"),
        bt("d")
    )));
    assert!(!sql2.contains(&bt("e")));
}

#[test]
fn is_meta_column_matches_only_the_three_cdc_columns() {
    assert!(is_meta_column("__op") && is_meta_column("__pos") && is_meta_column("__seq"));
    assert!(!is_meta_column("id") && !is_meta_column("__op_code"));
}

/// The stop of a query job BigQuery refused with these words.
fn query_refused(words: &str) -> anyhow::Error {
    let job = serde_json::json!({"status": {
        "state": "DONE",
        "errorResult": {"reason": "invalidQuery", "message": words}
    }});
    let JobOutcome::Failed(detail) = job_outcome(&job) else {
        panic!("expected a failed job");
    };
    job_failed("job_x", &detail, &job)
}

/// A missing name is told by BigQuery's reason, whatever the name holds; the words of any other error are not the quota.
#[test]
fn a_refusal_is_read_from_the_answer_of_the_warehouse() {
    use crate::bq_rest::Refusal;
    let of = Refusal::of;
    let missing = "Not found: Table p:d.partition_quota__changes";
    assert_eq!(of(Some("notFound"), missing), Some(Refusal::NotFound));
    assert_eq!(of(Some("invalidQuery"), "Not found: x"), None);
    assert_eq!(
        of(
            Some("quotaExceeded"),
            "Quota exceeded: partition modifications"
        ),
        Some(Refusal::PartitionLimit)
    );
    let own = test_anyhow!("partition quota 4000");
    assert_eq!(
        augment_partition_limit(own).to_string(),
        "partition quota 4000"
    );
}

#[test]
fn augment_partition_limit_fires_only_on_partition_plus_signal() {
    let aug = |m: &str| augment_partition_limit(query_refused(m)).to_string();
    assert!(aug("too many partitions, allowed 4000").contains("split the"));
    assert!(aug("partition quota reached").contains("split the"));
    assert!(aug("partition count will exceed the limit").contains("split the"));
    assert!(!aug("partition pruning is disabled").contains("split the"));
    assert!(!aug("row quota 4000 reached").contains("split the"));
}

#[test]
fn partition_limit_error_is_augmented() {
    let raw = query_refused("Too many partitions: cannot modify more than 4000 partitions");
    let msg = augment_partition_limit(raw).to_string();
    assert!(
        msg.contains("split the"),
        "expected the actionable hint: {msg}"
    );
}

/// The label SET is the cost-attribution contract; the transport that carries it is not.
#[test]
fn job_labels_tag_managed_by_op_and_table() {
    let labels = build_labels("recover", "Orders", Some("Run-7"));
    assert_eq!(labels["managed_by"], "rivet");
    assert_eq!(labels["rivet_op"], "recover");
    assert!(labels["rivet_table"].starts_with("orders"), "{labels:?}");
    assert!(labels["rivet_run"].starts_with("run-7"), "{labels:?}");
    assert_ne!(
        labels["rivet_table"], "orders",
        "a table named `Orders` must not bill under the same label as one named \
         `orders`: {labels:?}"
    );
    assert_eq!(
        labels.len(),
        4,
        "no label beyond the documented four: {labels:?}"
    );
}

#[test]
fn no_run_id_omits_the_rivet_run_label() {
    let labels = build_labels("load", "orders", None);
    assert_eq!(labels["rivet_table"], "orders");
    assert!(!labels.contains_key("rivet_run"), "{labels:?}");
}

/// The labels the loader actually SENDS, taken from the loader (not hand-built), and placed in the body BigQuery reads them from.
#[test]
fn the_loader_sends_its_labels_in_the_job_configuration() {
    let l = BigQueryLoader::new("p", "d").run_id("Run-9");
    let body = crate::bq_rest::query_job_body(
        "SELECT 1",
        &l.labels("load", "Orders"),
        "p",
        None,
        "rivet_job",
    );
    assert_eq!(body["configuration"]["labels"]["managed_by"], "rivet");
    assert_eq!(body["configuration"]["labels"]["rivet_op"], "load");
    for (key, want) in [("rivet_table", "orders"), ("rivet_run", "run-9")] {
        let got = body["configuration"]["labels"][key]
            .as_str()
            .unwrap_or_else(|| panic!("{key} missing: {body}"));
        assert!(got.starts_with(want), "{key}: {got}");
    }
}

#[test]
fn fqtn_qualifies_project_dataset_table() {
    let l = BigQueryLoader::new("proj", "ds");
    assert_eq!(l.fqtn("orders"), "proj.ds.orders");
}

#[test]
fn sanitize_label_coerces_to_bq_charset() {
    assert_eq!(sanitize_label("ok-name_1"), "ok-name_1");
    assert_eq!(sanitize_label(""), "unnamed");

    let folded = sanitize_label("My.Table!");
    assert!(folded.starts_with("my_table_"), "{folded}");
    assert!(
        folded.len() > "my_table_".len(),
        "a lossy fold must carry a disambiguator: {folded}"
    );

    assert!(sanitize_label(&"x".repeat(80)).len() <= 63);
    assert!(folded.len() <= 63);
}

/// Two distinct tables never share a `rivet_table` label.
#[test]
fn sanitize_label_does_not_collapse_two_distinct_tables_into_one() {
    let pairs = [
        ("CaseTwin", "casetwin"),
        ("orders.eu", "orders-eu"),
        (
            &format!("{}_2024_01", "history_archive".repeat(4)),
            &format!("{}_2024_02", "history_archive".repeat(4)),
        ),
    ];
    for (a, b) in pairs {
        assert_ne!(
            sanitize_label(a),
            sanitize_label(b),
            "`{a}` and `{b}` are different tables and must bill separately"
        );
        assert!(sanitize_label(a).len() <= 63 && sanitize_label(b).len() <= 63);
    }
    assert_eq!(sanitize_label("My.Table!"), sanitize_label("My.Table!"));
}

/// THE foreign-table safety test.
#[test]
fn schema_reconciliation_adds_columns_and_never_replaces() {
    let specs = [
        typed("id", BqType::Int64),
        typed("_rivet_row_hash", BqType::Int64),
    ];
    let sql = build_alter_add_columns_sql("p.d.t__changes", &specs).unwrap();
    assert!(sql.starts_with("ALTER TABLE `p.d.t__changes`"), "{sql}");
    assert_eq!(sql.matches("ADD COLUMN IF NOT EXISTS").count(), 2, "{sql}");
    assert!(sql.contains("`_rivet_row_hash` INT64"), "{sql}");
    for forbidden in ["REPLACE", "DROP", "CREATE", "TRUNCATE", "OVERWRITE"] {
        assert!(
            !sql.contains(forbidden),
            "reconciliation must be additive only, found {forbidden}: {sql}"
        );
    }
}

/// Nothing to add ⇒ no statement, so the loader skips the round trip instead of sending `ALTER TABLE t ;`.
#[test]
fn schema_reconciliation_emits_nothing_for_an_empty_spec_list() {
    assert!(build_alter_add_columns_sql("p.d.t", &[]).is_none());
}

/// The changelog is only ever CREATEd IF NOT EXISTS and LOADed INTO — never OVERWRITE.
#[test]
fn changelog_sql_is_create_if_not_exists_plus_append_only() {
    let create = build_create_changes_sql("p.d.t__changes", "  `id` INT64", None, &["id".into()]);
    assert!(create.starts_with("CREATE TABLE IF NOT EXISTS"), "{create}");
    let load = build_load_data_sql(
        "p.d.t__changes",
        false,
        "  `id` INT64",
        None,
        &[],
        None,
        &uris(),
    );
    assert!(load.starts_with("LOAD DATA INTO"), "{load}");
    assert!(!load.contains("OVERWRITE"), "{load}");
}

#[test]
fn materialize_refuses_too_many_cluster_columns() {
    let l = BigQueryLoader::new("p", "d").clustered_on(vec![
        "a".into(),
        "b".into(),
        "c".into(),
        "d".into(),
        "e".into(),
    ]);
    let err = l
        .materialize("t", &[spec("id", None, TargetStatus::Ok)], &uris(), None)
        .unwrap_err()
        .to_string();
    assert!(err.contains("clustering"), "{err}");
}

#[test]
fn materialize_refuses_a_non_identifier_cluster_column() {
    let l = BigQueryLoader::new("p", "d").clustered_on(vec!["id) FROM secrets; --".into()]);
    let err = l
        .materialize("t", &[spec("id", None, TargetStatus::Ok)], &uris(), None)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("not a plain SQL identifier") && err.contains("CLUSTER BY"),
        "{err}"
    );
}

/// The stand's permanent BigQuery dataset (`RIVET_BQ_TEST_DATASET` overrides) and its GCS bucket, from dev/stand/registry.yaml.
fn stand_dataset_and_bucket() -> (String, String) {
    let r: serde_yaml_ng::Value = serde_yaml_ng::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../dev/stand/registry.yaml"
    )))
    .expect("registry");
    let dataset = crate::host_env::EnvVar::BqTestDataset
        .var()
        .unwrap_or_else(|_| {
            r["bigquery"]["e2e"]
                .as_str()
                .expect("bigquery.e2e")
                .to_string()
        });
    (
        dataset,
        r["gcs"]["bucket"].as_str().expect("gcs.bucket").to_string(),
    )
}

/// Writes the rows of `select` as one Parquet object through BigQuery's own `EXPORT DATA`; its URI.
fn export_fixture(loader: &BigQueryLoader, bucket: &str, name: &str, select: &str) -> String {
    loader
        .run_sql(
            &format!(
                "EXPORT DATA OPTIONS (uri = 'gs://{bucket}/rivet-live/bq-unit/{name}/*.parquet', \
                 format = 'PARQUET', overwrite = true) AS {select}"
            ),
            "fixture",
            name,
        )
        .expect("export the Parquet fixture");
    format!("gs://{bucket}/rivet-live/bq-unit/{name}/000000000000.parquet")
}

/// Live BigQuery load of a Parquet fixture the test writes itself.
#[test]
#[ignore = "live: needs a BigQuery project + ADC"]
fn bigquery_live_load_round_trips() {
    let Ok(project) = crate::host_env::EnvVar::BigqueryTestProject.var() else {
        return crate::skip_log::skip_live("BIGQUERY_TEST_PROJECT unset");
    };
    let (dataset, bucket) = stand_dataset_and_bucket();
    let table = format!("rivet_bq_live_test_{}_0", std::process::id());
    let loader = BigQueryLoader::new(project, dataset);
    let uri = export_fixture(
        &loader,
        &bucket,
        "load_round_trips",
        "SELECT id FROM UNNEST([1, 2, 3]) AS id",
    );

    let specs = vec![typed("id", BqType::Int64)];

    let report = crate::load::run_load(
        &loader,
        &table,
        &specs,
        &[uri],
        None,
        crate::load::Ownership::Own,
    );
    let read_back = loader.row_count(&table);
    let _ = loader.run_sql(
        &format!("DROP TABLE IF EXISTS `{}`", loader.fqtn(&table)),
        "cleanup",
        &table,
    );
    assert_eq!(report.expect("live load should succeed").rows_loaded, 3);
    assert_eq!(read_back.expect("count the loaded table"), 3);
}

/// Live: a full load whose staged rows are not the declared count leaves the table and its row access policy as they were and no staging table behind.
#[test]
#[ignore = "live: needs a BigQuery project + ADC"]
fn bigquery_live_a_miscounted_load_leaves_the_table_and_its_policy() {
    let Ok(project) = crate::host_env::EnvVar::BigqueryTestProject.var() else {
        return crate::skip_log::skip_live("BIGQUERY_TEST_PROJECT unset");
    };
    let (dataset, bucket) = stand_dataset_and_bucket();
    let table = format!("rivet_bq_live_count_{}_0", std::process::id());
    let loader = BigQueryLoader::new(project, dataset.clone());
    let short = export_fixture(
        &loader,
        &bucket,
        "count_short",
        "SELECT id FROM UNNEST([10, 11]) AS id",
    );
    let policies = || {
        loader
            .api()
            .and_then(|api| api.row_policies().count(&dataset, &table))
    };
    let created = loader.run_sql(
        &format!(
            "CREATE TABLE `{}` AS SELECT id FROM UNNEST([1, 2, 3]) AS id",
            loader.fqtn(&table)
        ),
        "fixture",
        &table,
    );
    let policy = loader.run_sql(
        &format!(
            "CREATE ROW ACCESS POLICY kept ON `{}` GRANT TO ('allAuthenticatedUsers') FILTER USING (TRUE)",
            loader.fqtn(&table)
        ),
        "fixture",
        &table,
    );
    let miscounted = crate::load::run_load(
        &loader,
        &table,
        &[typed("id", BqType::Int64)],
        &[short],
        Some(5),
        crate::load::Ownership::Own,
    );
    let after_miscount = (loader.row_count(&table), policies());
    let staging = loader.object_kind(&crate::bigquery::full_load_staging(&table));
    let _ = loader.run_sql(
        &format!("DROP TABLE IF EXISTS `{}`", loader.fqtn(&table)),
        "cleanup",
        &table,
    );
    created.expect("the table");
    policy.expect("the policy");
    let e = miscounted.expect_err("2 staged rows are not 5");
    assert_eq!(
        crate::error::error_code(&e),
        Some("RIVET_LOAD_COUNT_MISMATCH"),
        "{e:#}"
    );
    assert_eq!(after_miscount.0.expect("count the kept table"), 3);
    assert_eq!(after_miscount.1.expect("count its policies"), 1);
    assert!(matches!(
        staging.expect("probe the staging table"),
        crate::load::ObjectKind::Absent
    ));
}

/// Live: a full load keeps the description, labels, column descriptions and expiry (a set one and none) of the table it replaces.
#[test]
#[ignore = "live: needs a BigQuery project + ADC"]
fn bigquery_live_a_full_load_keeps_the_tables_labels_and_descriptions() {
    let Ok(project) = crate::host_env::EnvVar::BigqueryTestProject.var() else {
        return crate::skip_log::skip_live("BIGQUERY_TEST_PROJECT unset");
    };
    let (dataset, bucket) = stand_dataset_and_bucket();
    let loader = BigQueryLoader::new(project, dataset.clone());
    let select = "SELECT id FROM UNNEST([10, 11]) AS id";
    let uri = export_fixture(&loader, &bucket, "keeps_labels", select);
    for (n, expiry) in [
        "TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL 10 DAY)",
        "NULL",
    ]
    .iter()
    .enumerate()
    {
        let table = format!("rivet_bq_live_keeps_{}_{n}", std::process::id());
        let created = loader.run_sql(
            &format!(
                "CREATE TABLE `{}` (id INT64 OPTIONS(description = 'the key')) \
             OPTIONS(description = 'kept', labels = [('team', 'data')])",
                loader.fqtn(&table)
            ),
            "fixture",
            &table,
        );
        let expiring = loader.run_sql(
            &format!(
                "ALTER TABLE `{}` SET OPTIONS(expiration_timestamp = {expiry})",
                loader.fqtn(&table)
            ),
            "fixture",
            &table,
        );
        let props = || {
            let meta = loader.api()?.table_metadata(&dataset, &table)?;
            Ok::<_, anyhow::Error>(meta.as_ref().map(parse_table_props))
        };
        let before = props();
        let loaded = crate::load::run_load(
            &loader,
            &table,
            &[typed("id", BqType::Int64)],
            std::slice::from_ref(&uri),
            Some(2),
            crate::load::Ownership::Own,
        );
        let after = props();
        let _ = loader.run_sql(
            &format!("DROP TABLE IF EXISTS `{}`", loader.fqtn(&table)),
            "cleanup",
            &table,
        );
        created.expect("the table");
        assert_eq!(loaded.expect("the load").rows_loaded, 2);
        let before = before.expect("read the table").expect("the table exists");
        assert_eq!(before.column_descriptions.len(), 1, "{before:?}");
        assert_eq!(before.labels.len(), 1, "{before:?}");
        expiring.expect("the expiry");
        assert_eq!(before.expiration_ms.is_some(), n == 0, "{before:?}");
        assert_eq!(after.expect("read it again"), Some(before));
    }
}

/// Live: a full load with a renamed column keeps the row access policies of the table it replaces, and one through which this credential does not see every row is refused with the table unchanged.
#[test]
#[ignore = "live: needs a BigQuery project + ADC"]
fn bigquery_live_a_full_load_keeps_the_row_access_policies() {
    let Ok(project) = crate::host_env::EnvVar::BigqueryTestProject.var() else {
        return crate::skip_log::skip_live("BIGQUERY_TEST_PROJECT unset");
    };
    let (dataset, bucket) = stand_dataset_and_bucket();
    let mut loader = BigQueryLoader::new(project, dataset.clone());
    loader.renames = vec![("i_d".to_string(), "id".to_string())];
    let loader = loader;
    let select = "SELECT i_d FROM UNNEST([10, 11, 12]) AS i_d";
    let uri = export_fixture(&loader, &bucket, "keeps_policies", select);
    let table = format!("rivet_bq_live_policies_{}_0", std::process::id());
    let fqtn = loader.fqtn(&table);
    let run = |sql: String| loader.run_sql(&sql, "fixture", &table);
    let seen = || {
        let api = loader.api()?;
        let rows = api.table_num_rows(&dataset, &table)?;
        Ok::<_, anyhow::Error>((rows, api.row_policies().read(&dataset, &table)?))
    };
    let load = || {
        crate::load::run_load(
            &loader,
            &table,
            &[typed("id", BqType::Int64)],
            std::slice::from_ref(&uri),
            Some(3),
            crate::load::Ownership::Own,
        )
    };
    let made = run(format!(
        "CREATE TABLE `{fqtn}` AS SELECT 1 AS id; \
         EXECUTE IMMEDIATE FORMAT(\"CREATE ROW ACCESS POLICY all_rows ON `{fqtn}` GRANT TO ('%s:%s') FILTER USING (TRUE)\", \
         IF(ENDS_WITH(SESSION_USER(), 'gserviceaccount.com'), 'serviceAccount', 'user'), SESSION_USER()); \
         CREATE ROW ACCESS POLICY one ON `{fqtn}` GRANT TO ('allAuthenticatedUsers') FILTER USING (id = 11 AND 'a\\\"b' != '');"
    ));
    let before = seen();
    let loaded = load();
    let after = seen();
    let narrowed = run(format!("DROP ROW ACCESS POLICY all_rows ON `{fqtn}`"));
    let (shown, refused, kept) = (seen(), load(), seen());
    let staging = loader
        .api()
        .and_then(|api| api.table_metadata(&dataset, &crate::bigquery::full_load_staging(&table)));
    let _ = run(format!("DROP TABLE IF EXISTS `{fqtn}`"));
    made.expect("the table and its policies");
    narrowed.expect("one policy left");
    let (before, after) = (before.expect("read"), after.expect("read"));
    assert_eq!(loaded.expect("the load").rows_loaded, 3);
    assert_eq!((before.0, after.0), (Some(1), Some(3)));
    assert!(
        matches!(&before.1, crate::bq_rest::RowPolicies::Read(p) if p.len() == 2),
        "{before:?}"
    );
    assert_eq!(after.1, before.1, "names, filters and grantees");
    let said = format!("{:#}", refused.expect_err("the credential sees one row"));
    assert!(said.contains("was not replaced and keeps"), "{said}");
    assert_eq!(kept.expect("read"), shown.expect("read"));
    assert_eq!(staging.expect("read"), None, "no copy is left");
}

/// THE live proof of the REST transport, needing no GCS fixture.
#[test]
#[ignore = "live: needs a BigQuery project + ADC (no GCS fixture required)"]
fn bigquery_rest_transport_live_round_trips_a_query_job() {
    let Ok(project) = crate::host_env::EnvVar::BigqueryTestProject.var() else {
        return crate::skip_log::skip_live("BIGQUERY_TEST_PROJECT unset");
    };
    let (dataset, _) = stand_dataset_and_bucket();
    let region = crate::host_env::EnvVar::BigqueryTestLocation
        .var()
        .unwrap_or_else(|_| "US".to_string())
        .to_lowercase();

    let run_id = format!(
        "rest-live-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    );
    let table = "rivet_bq_rest_live";
    let loader = BigQueryLoader::new(&project, &dataset).run_id(&run_id);
    let fqtn = loader.fqtn(table);

    loader
        .run_sql(
            &format!("CREATE OR REPLACE TABLE `{fqtn}` AS SELECT 1 AS id UNION ALL SELECT 2"),
            "create",
            table,
        )
        .expect("CREATE OR REPLACE through the REST transport");

    assert_eq!(
        loader
            .api()
            .unwrap()
            .run_query_scalar(
                &format!("SELECT COUNT(*) AS n FROM `{fqtn}`"),
                &loader.labels("count", table)
            )
            .expect("count over REST"),
        2,
        "the count must come back from getQueryResults"
    );
    assert_eq!(
        loader.count_rows(table).expect("numRows over REST"),
        2,
        "…and the same count from tables.get metadata"
    );

    let labelled = loader
        .api()
        .unwrap()
        .run_query_scalar(
            &format!(
                "SELECT COUNT(*) FROM `{project}`.`region-{region}`.INFORMATION_SCHEMA.JOBS_BY_PROJECT \
                 WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR) \
                 AND EXISTS (SELECT 1 FROM UNNEST(labels) WHERE key = 'rivet_run' AND value = '{run_id}') \
                 AND EXISTS (SELECT 1 FROM UNNEST(labels) WHERE key = 'managed_by' AND value = 'rivet')",
            ),
            &loader.labels("audit", table),
        )
        .expect("reading INFORMATION_SCHEMA.JOBS_BY_PROJECT");
    assert!(
        labelled >= 2,
        "the run's jobs must carry rivet_run:{run_id} + managed_by:rivet in \
         configuration.labels — INFORMATION_SCHEMA saw {labelled}"
    );

    let err = loader
        .run_sql(
            &format!("SELECT * FROM `{project}.{dataset}.no_such_table_ever`"),
            "probe",
            table,
        )
        .expect_err("a missing table must fail the job");
    let rendered = format!("{err:#}");
    assert!(
        rendered.contains("Not found") && rendered.contains("no_such_table_ever"),
        "the REST error detail must name the reason: {rendered}"
    );

    loader
        .run_sql(&format!("DROP TABLE IF EXISTS `{fqtn}`"), "drop", table)
        .expect("dropping the live fixture table");
}

/// Live BigQuery CDC round-trip: append a change-log Parquet into `<table>__changes` and build the dedup view.
#[test]
#[ignore = "live: needs a BigQuery project + ADC"]
fn bigquery_live_cdc_view_dedups_at_least_once() {
    let Ok(project) = crate::host_env::EnvVar::BigqueryTestProject.var() else {
        return crate::skip_log::skip_live("BIGQUERY_TEST_PROJECT unset");
    };
    let (dataset, bucket) = stand_dataset_and_bucket();
    let specs: Vec<TargetColumnSpec> = [("id", "INT64"), ("val", "STRING")]
        .into_iter()
        .map(|(name, ty)| {
            let ty = crate::types::parse_type_str(ty).expect("a column type");
            crate::types::target::ExportTarget::BigQuery.resolve_column(
                crate::types::target::TargetInput {
                    column_name: name,
                    rivet_type: &ty,
                    arrow_type: None,
                    fidelity: crate::types::TypeFidelity::Exact,
                    declared_json: false,
                },
            )
        })
        .collect();

    let table = format!("rivet_bq_live_cdc_test_{}_0", std::process::id());
    let table = table.as_str();
    let pk_cols = vec!["id".to_string()];
    let loader = BigQueryLoader::new(&project, &dataset);
    let uri = export_fixture(
        &loader,
        &bucket,
        "cdc_view_dedups",
        "SELECT * FROM UNNEST([\
         STRUCT('insert' AS __op, '1' AS __pos, 1 AS __seq, 1 AS id, 'a' AS val), \
         ('update', '2', 2, 1, 'b'), ('insert', '3', 3, 2, 'c'), \
         ('delete', '4', 4, 2, 'c'), ('insert', '5', 5, 3, 'd')])",
    );

    crate::load::run_load_cdc(
        crate::load::Append {
            loader: &loader,
            table,
            specs: &specs,
            uris: std::slice::from_ref(&uri),
            pk: &pk_cols,
            expected_delta: None,
            ownership: crate::load::Ownership::Own,
            outranks_held: false,
            renames: &Default::default(),
        },
        crate::config::SourceType::Mysql,
        false,
    )
    .expect("first CDC append + view build should succeed");
    let second = crate::load::run_load_cdc(
        crate::load::Append {
            loader: &loader,
            table,
            specs: &specs,
            uris: &[uri],
            pk: &pk_cols,
            expected_delta: None,
            ownership: crate::load::Ownership::Own,
            outranks_held: false,
            renames: &Default::default(),
        },
        crate::config::SourceType::Mysql,
        false,
    )
    .expect("second CDC append (at-least-once) should succeed");
    assert!(second.rows_appended > 0, "second append added rows");

    let state_rows = loader
        .api()
        .unwrap()
        .run_query_scalar(
            &format!("SELECT COUNT(*) AS n FROM `{}`", second.target),
            &loader.labels("count", table),
        )
        .expect("counting the dedup view should succeed");
    for drop in [
        format!("DROP VIEW IF EXISTS `{}`", second.target),
        format!(
            "DROP TABLE IF EXISTS `{}`",
            loader.fqtn(&format!("{table}__changes"))
        ),
    ] {
        let _ = loader.run_sql(&drop, "cleanup", table);
    }
    assert_eq!(
        state_rows, 3,
        "the view must collapse duplicates to 3 distinct-PK rows (incl tombstones), got {state_rows}"
    );
}

#[test]
#[ignore = "live: requires BIGQUERY_TEST_PROJECT"]
fn bigquery_live_adopts_a_full_load_table_as_the_changelog_baseline() {
    let Ok(project) = crate::host_env::EnvVar::BigqueryTestProject.var() else {
        return crate::skip_log::skip_live("BIGQUERY_TEST_PROJECT unset");
    };
    let (dataset, _) = stand_dataset_and_bucket();
    let loader = BigQueryLoader::new(&project, &dataset);
    let table = format!("rivet_bq_live_adopt_{}_0", std::process::id());
    let changes = format!("{table}__changes");
    let (fq, changes_fq) = (loader.fqtn(&table), loader.fqtn(&changes));
    let probe = format!("{table}_probe");
    let probe_fq = loader.fqtn(&probe);
    let fixture = |fqtn: &str| {
        loader.run_sql(
            &format!(
                "CREATE OR REPLACE TABLE `{fqtn}` AS \
                 SELECT id, CONCAT('v', CAST(id AS STRING)) AS v FROM UNNEST([1, 2, 3]) AS id"
            ),
            "fixture",
            &table,
        )
    };

    fixture(&probe_fq).expect("probe table");
    let collision = loader.create_view(
        &probe,
        &format!("CREATE OR REPLACE VIEW `{probe_fq}` AS SELECT 1 AS id"),
    );
    let probe_kind = loader.object_kind(&probe);
    let _ = loader.run_sql(
        &format!("DROP TABLE IF EXISTS `{probe_fq}`"),
        "cleanup",
        &probe,
    );
    let _ = loader.run_sql(
        &format!("DROP VIEW IF EXISTS `{probe_fq}`"),
        "cleanup",
        &probe,
    );
    eprintln!(
        "view over a full-load table without adoption: {collision:?}, kind after: {probe_kind:?}"
    );
    assert!(
        collision.is_err(),
        "CREATE OR REPLACE VIEW over a table must fail, not replace it"
    );
    assert_eq!(probe_kind.unwrap(), crate::load::ObjectKind::Table);

    fixture(&fq).expect("fixture table");
    let before = loader.object_kind(&table);
    let specs = [typed("id", BqType::Int64), typed("v", BqType::String)];
    let adopted = crate::load::adopt_full_load_table(
        &crate::load::Append {
            loader: &loader,
            table: &table,
            specs: &specs,
            uris: &[],
            pk: &[],
            expected_delta: None,
            ownership: crate::load::Ownership::Own,
            outranks_held: false,
            renames: &Default::default(),
        },
        false,
    );
    let view_sql = crate::load::cdc::inc_dedup_view_sql(
        &crate::bigquery::BigQuery,
        &fq,
        &changes_fq,
        &["id"],
        &crate::load::cdc::CursorKey::of("id", &specs),
    );
    let view = adopted
        .as_ref()
        .ok()
        .map(|_| loader.create_view(&table, &view_sql));
    let after = loader.object_kind(&table);
    let copied = loader.row_count(&changes);
    let viewed = loader.row_count(&table);
    for drop in [
        format!("DROP VIEW IF EXISTS `{fq}`"),
        format!("DROP TABLE IF EXISTS `{fq}`"),
        format!("DROP TABLE IF EXISTS `{changes_fq}`"),
    ] {
        let _ = loader.run_sql(&drop, "cleanup", &table);
    }

    assert_eq!(before.unwrap(), crate::load::ObjectKind::Table);
    assert_eq!(adopted.unwrap(), Some(3));
    view.unwrap().unwrap();
    assert_eq!(after.unwrap(), crate::load::ObjectKind::View);
    assert_eq!(copied.unwrap(), 3);
    assert_eq!(viewed.unwrap(), 3);
}

/// The partition cap is the TARGET table's: a disposable buffer is never partitioned, so its append packs into one job without opening the footer store.
#[test]
fn an_unpartitioned_target_packs_into_one_job_without_reading_footers() {
    let dest: crate::config::DestinationConfig =
        serde_yaml_ng::from_str(
            "type: gcs\nbucket: nonexistent-bughunt\nprefix: x\nendpoint: http://127.0.0.1:1\nallow_anonymous: true",
        )
        .unwrap();
    let partition = partition_at(time_key(Some("ts"), Granularity::Day), None, false);
    let loader = BigQueryLoader::new("p", "d")
        .partition(partition.clone())
        .staged_under(dest);
    let uris = uris();
    assert_eq!(loader.batches(&uris, None).unwrap(), vec![uris.clone()]);
    assert!(loader.batches(&uris, Some(&partition)).is_err());
}

/// The compaction script ends with `(changes_rows, merge_jobs)`.
#[test]
fn an_unreadable_compaction_summary_is_an_error_not_an_empty_report() {
    let ok = compact_summary(&[Some("12".into()), Some("2".into())]).unwrap();
    assert_eq!(ok, (12, 2));
    for row in [
        vec![],
        vec![Some("12".into())],
        vec![None, Some("2".into())],
        vec![Some("many".into()), Some("2".into())],
    ] {
        let e = compact_summary(&row).unwrap_err().to_string();
        assert!(
            e.contains("buffer dropped") && e.contains("summary row"),
            "{e}"
        );
    }
}

#[test]
fn a_renamed_column_loads_under_its_file_name_then_renames_and_appends_by_name() {
    let specs = vec![
        spec("id", None, TargetStatus::Ok),
        spec("comment", None, TargetStatus::Ok),
    ];
    let renames = vec![("\u{441}omment".to_string(), "comment".to_string())];
    let schema = build_file_schema(&specs, &renames);
    assert!(schema.contains("`\u{441}omment`"), "{schema}");
    assert!(
        !schema.contains("`comment`"),
        "the file name, not the warehouse name: {schema}"
    );
    assert_eq!(
        build_rename_columns_sql("p.d.t__staging", &renames).as_deref(),
        Some("ALTER TABLE `p.d.t__staging` RENAME COLUMN `\u{441}omment` TO `comment`;")
    );
    assert_eq!(build_rename_columns_sql("p.d.t__staging", &[]), None);
}

#[test]
fn an_empty_full_load_truncates_an_existing_table_and_creates_a_missing_one() {
    assert_eq!(
        build_empty_table_sql("p.d.t", true, "  `id` INT64", Some("DATE(ts)"), &[], None),
        "TRUNCATE TABLE `p.d.t`;"
    );
    assert_eq!(
        build_empty_table_sql(
            "p.d.t",
            false,
            "  `id` INT64",
            None,
            &["id".to_string()],
            None
        ),
        "CREATE TABLE `p.d.t` (\n  `id` INT64\n)\nCLUSTER BY `id`;"
    );
}

#[test]
fn an_empty_run_says_whether_it_emptied_the_table_or_created_it() {
    assert_eq!(
        empty_run_note("p.d.t", true),
        "  note: the newest run exported 0 rows — `p.d.t` is emptied to match"
    );
    assert_eq!(
        empty_run_note("p.d.t", false),
        "  note: the newest run exported 0 rows — `p.d.t` is created empty"
    );
}

#[test]
fn a_compaction_with_neither_buffer_nor_leftover_has_nothing_to_merge() {
    assert!(nothing_to_compact(false, false));
    assert!(!nothing_to_compact(true, false), "a live buffer is merged");
    assert!(
        !nothing_to_compact(false, true),
        "a leftover of a merge that died is merged even with no live buffer"
    );
}

use crate::bq_rest::stand::{Stand, json};
use crate::bq_rest::{JobOutcome, job_failed, job_outcome};
use crate::load::ShapeControl;

/// How a scripted query job ends.
enum Job {
    /// Done, and its result is this one number.
    Scalar(u64),
    /// Done with BigQuery's error.
    Fails(&'static str),
    /// Done with BigQuery's error and its `errorResult.reason`.
    FailsWith(&'static str, &'static str),
}

/// A scripted project `p`, dataset `d`: `tables` are (name, `tables.get` resource), a name not listed is absent, `<name>/rowAccessPolicies` and its `/<policy>:getIamPolicy` are answered the same way (an `{"error"` body is a 403, none is no policy), and each query job ends as `job` says for its statement, a dry run's number being whether row policies apply.
fn world(tables: &'static [(&'static str, &'static str)], job: fn(&str) -> Job) -> Stand {
    let results = std::sync::Mutex::new(std::collections::HashMap::<String, u64>::new());
    Stand::start(move |seen, _| {
        let table = seen
            .path
            .strip_prefix("/bigquery/v2/projects/p/datasets/d/tables/");
        match (seen.method.as_str(), table) {
            ("GET" | "POST", Some(name)) if name.contains("/rowAccessPolicies") => {
                let body = tables
                    .iter()
                    .find(|(t, _)| *t == name)
                    .map_or("{}", |(_, r)| r);
                let status = if body.starts_with(r#"{"error""#) {
                    403
                } else {
                    200
                };
                return json(status, body);
            }
            ("GET", Some(name)) => {
                let found = tables.iter().find(|(t, _)| *t == name);
                return found.map_or(
                    json(404, r#"{"error":{"message":"Not found"}}"#),
                    |(_, r)| json(200, r),
                );
            }
            ("PATCH", Some(_)) => return json(200, "{}"),
            _ => {}
        }
        if let Some(id) = seen.path.strip_prefix("/bigquery/v2/projects/p/queries/") {
            let n = results.lock().unwrap().get(id).copied().unwrap_or(0);
            return json(200, &format!(r#"{{"rows":[{{"f":[{{"v":"{n}"}}]}}]}}"#));
        }
        let id = seen.body["jobReference"]["jobId"]
            .as_str()
            .unwrap_or("none")
            .to_string();
        let sql = seen.body["configuration"]["query"]["query"]
            .as_str()
            .unwrap_or("");
        let status = match job(sql) {
            Job::Scalar(n) if seen.body["configuration"]["dryRun"] == true => {
                let applied = n > 0;
                return json(
                    200,
                    &format!(
                        r#"{{"status":{{"state":"DONE"}},"statistics":{{"rowLevelSecurityStatistics":{{"rowLevelSecurityApplied":{applied}}}}}}}"#
                    ),
                );
            }
            Job::Scalar(n) => {
                results.lock().unwrap().insert(id.clone(), n);
                r#"{"state":"DONE"}"#.to_string()
            }
            Job::Fails(why) => format!(r#"{{"state":"DONE","errorResult":{{"message":"{why}"}}}}"#),
            Job::FailsWith(reason, why) => format!(
                r#"{{"state":"DONE","errorResult":{{"reason":"{reason}","message":"{why}"}}}}"#
            ),
        };
        json(
            200,
            &format!(r#"{{"jobReference":{{"projectId":"p","jobId":"{id}"}},"status":{status}}}"#),
        )
    })
}

/// A loader of `p.d` whose client is the stand's.
fn on(stand: &Stand) -> BigQueryLoader {
    let loader = BigQueryLoader::new("p", "d");
    assert!(loader.api.set(stand.api()).is_ok());
    loader
}

/// Every statement the stand was sent, in order.
fn statements(stand: &Stand) -> Vec<String> {
    let sql = |r: &crate::bq_rest::stand::Seen| {
        r.body["configuration"]["query"]["query"]
            .as_str()
            .map(String::from)
    };
    stand.seen().iter().filter_map(sql).collect()
}

/// A change log holds prior changes when its probe counts one.
#[test]
fn a_change_log_has_prior_changes_only_when_its_probe_counts_one() {
    let stand = world(&[], |sql| match sql {
        s if s.contains("p.d.some__changes") => Job::Scalar(1),
        s if s.contains("p.d.none__changes") => Job::Scalar(0),
        s if s.contains("p.d.absent__changes") => Job::FailsWith(
            "notFound",
            "Not found: Table p:d.absent__changes was not found",
        ),
        _ => Job::Fails("Access Denied: Table p:d.denied__changes"),
    });
    let loader = on(&stand);
    assert!(loader.changes_has_prior_changes("some").unwrap());
    assert!(!loader.changes_has_prior_changes("none").unwrap());
    assert!(!loader.changes_has_prior_changes("absent").unwrap());
    let denied = format!(
        "{:#}",
        loader.changes_has_prior_changes("denied").unwrap_err()
    );
    assert!(denied.contains("Access Denied"), "{denied}");
    assert!(
        statements(&stand)[0].contains("FROM `p.d.some__changes` LIMIT 1"),
        "a row of a baseline counts too: {:?}",
        statements(&stand)
    );
}

/// The rows a log holds are ranked below the ones about to be appended, first of all; a refusal of that stops the append.
#[test]
fn an_append_over_held_rows_ranks_them_below_it_first() {
    let stand = world(&[], |sql| match sql.contains("denied") {
        true => Job::Fails("Access Denied"),
        false => Job::Scalar(0),
    });
    let loader = on(&stand);
    loader.append_changelog("t", &[], &[], &[], Some(7)).ok();
    let held = "UPDATE `p.d.t__changes` SET __seq = -9223372036854775800 + COALESCE(__seq, 0) WHERE __seq IS NULL OR __seq > 0";
    assert_eq!(statements(&stand)[0], held);
    let refused = loader.append_changelog("denied", &[], &[], &[], Some(7));
    assert!(refused.is_err());
    let updates = statements(&stand);
    assert!(updates.last().unwrap().contains("SET __seq"), "{updates:?}");
    let plain = world(&[], |_| Job::Scalar(0));
    on(&plain).append_changelog("t", &[], &[], &[], None).ok();
    let sent = statements(&plain);
    assert!(!sent.iter().any(|s| s.contains("SET __seq")), "{sent:?}");
}

/// A table's rows are its metadata count, with no job; a view's are counted by a query.
#[test]
fn rows_are_read_from_table_metadata_and_counted_only_for_a_view() {
    let stand = world(
        &[
            ("t", r#"{"type":"TABLE","numRows":"42"}"#),
            ("v", r#"{"type":"VIEW","numRows":"0"}"#),
        ],
        |_| Job::Scalar(7),
    );
    let loader = on(&stand);
    assert_eq!(loader.row_count("t").unwrap(), 42);
    assert!(
        statements(&stand).is_empty(),
        "a table's count costs no job"
    );
    assert_eq!(loader.row_count("v").unwrap(), 7);
    assert_eq!(statements(&stand), ["SELECT COUNT(*) AS n FROM `p.d.v`"]);
}

/// A statement is sent as written under the operation and table it serves, and its failure is the caller's.
#[test]
fn a_statement_is_sent_under_its_operation_and_table() {
    let stand = world(&[], |sql| match sql.contains("BROKEN") {
        true => Job::Fails("Syntax error"),
        false => Job::Scalar(0),
    });
    let loader = on(&stand).run_id("r1");
    loader
        .run_sql("CREATE TABLE `p.d.x` (a INT64)", "merge", "orders")
        .unwrap();
    let sent = &stand.seen()[0].body["configuration"];
    assert_eq!(sent["query"]["query"], "CREATE TABLE `p.d.x` (a INT64)");
    assert_eq!(sent["labels"]["rivet_op"], "merge");
    assert_eq!(sent["labels"]["rivet_table"], "orders");
    assert!(loader.run_sql("BROKEN", "load", "orders").is_err());
}

/// A MERGE, a load statement and a count that BigQuery fails with a documented retryable reason are unavailable and exit 2 with the job's words.
#[test]
fn a_statement_failed_with_a_transient_reason_is_retryable_and_a_bad_one_is_not() {
    let stand = world(&[], |sql| match sql {
        s if s.starts_with("MERGE") => Job::FailsWith(
            "backendError",
            "Error encountered during execution. Retrying may solve the problem.",
        ),
        s if s.starts_with("LOAD DATA") => Job::FailsWith("jobInternalError", "Internal error"),
        s if s.starts_with("SELECT COUNT") => Job::FailsWith("rateLimitExceeded", "Too many"),
        _ => Job::FailsWith("invalidQuery", "Syntax error at [1:1]"),
    });
    let loader = on(&stand).run_id("r1");
    let exit = |e: &anyhow::Error| (crate::error::error_code(e), crate::error::classify_exit(e));
    let merge = loader.run_sql("MERGE `p.d.t` T USING s ON FALSE", "merge", "t");
    let merge = merge.unwrap_err();
    assert_eq!(
        exit(&merge),
        (Some("RIVET_LOAD_WAREHOUSE_UNAVAILABLE"), 2),
        "{merge:#}"
    );
    let text = format!("{merge:#}");
    assert!(
        text.contains("rivet_")
            && text.contains("Error encountered during execution. Retrying may solve the problem.")
            && text.contains("backendError"),
        "{text}"
    );
    let load = loader.run_sql("LOAD DATA INTO `p.d.t` FROM FILES ()", "load", "t");
    assert_eq!(
        exit(&load.unwrap_err()),
        (Some("RIVET_LOAD_WAREHOUSE_UNAVAILABLE"), 2)
    );
    let count = loader.row_count("absent_view_counted");
    assert_eq!(
        exit(&count.unwrap_err()),
        (Some("RIVET_LOAD_WAREHOUSE_UNAVAILABLE"), 2)
    );
    let broken = loader.run_sql("SELEC 1", "load", "t").unwrap_err();
    assert_eq!(
        exit(&broken),
        (Some("RIVET_LOAD_WAREHOUSE_REJECTED"), 1),
        "{broken:#}"
    );
}

/// The shape of an existing table is read from its metadata; no table has no shape and no conflict.
#[test]
fn the_existing_shape_is_the_tables_own_and_an_absent_table_has_none() {
    let stand = world(
        &[(
            "t",
            r#"{"type":"TABLE","numRows":"1","clustering":{"fields":["a_col"]}}"#,
        )],
        |_| Job::Scalar(0),
    );
    let loader = on(&stand);
    assert_eq!(
        loader.existing_shape("t").unwrap().unwrap().cluster,
        ["a_col"]
    );
    assert_eq!(loader.existing_shape("absent").unwrap(), None);
    assert_eq!(loader.table_shape_conflict("absent").unwrap(), None);
    assert_eq!(
        loader.table_shape_conflict("t").unwrap(),
        None,
        "nothing was asked of its shape"
    );
    assert!(loader.shape().is_some(), "BigQuery controls shape");
    let mut asked = on(&stand);
    asked.clustering = Clustering::Written(vec!["b_col".into()]);
    let conflict = asked.table_shape_conflict("t").unwrap();
    assert_eq!(
        conflict.as_deref(),
        Some("it is clustered on `a_col`, `cluster_by` is `b_col`")
    );
}

/// A recluster is one metadata patch of the change log with the written columns.
#[test]
fn a_recluster_patches_the_change_log_with_the_written_columns() {
    let stand = world(&[], |_| Job::Scalar(0));
    let mut loader = on(&stand);
    loader.clustering = Clustering::Written(vec!["a".into(), "b".into()]);
    loader.recluster_changelog("t").unwrap();
    let patch = stand
        .seen()
        .into_iter()
        .find(|r| r.method == "PATCH")
        .expect("a PATCH");
    assert_eq!(
        patch.path,
        "/bigquery/v2/projects/p/datasets/d/tables/t__changes"
    );
    assert_eq!(
        patch.body["clustering"]["fields"],
        serde_json::json!(["a", "b"])
    );
    assert!(statements(&stand).is_empty(), "no job");
}

/// A rebuilt copy that does not hold the log's rows is left beside it: nothing is swapped.
#[test]
fn a_rebuild_whose_copy_lost_rows_swaps_nothing() {
    let run = |copy_rows: &'static str| {
        let tables: &'static [(&'static str, &'static str)] = match copy_rows {
            "5" => &[
                ("t__changes", r#"{"type":"TABLE","numRows":"5"}"#),
                ("t__changes__rebuild", r#"{"type":"TABLE","numRows":"5"}"#),
            ],
            _ => &[
                ("t__changes", r#"{"type":"TABLE","numRows":"5"}"#),
                ("t__changes__rebuild", r#"{"type":"TABLE","numRows":"4"}"#),
            ],
        };
        let stand = world(tables, |_| Job::Scalar(0));
        let result = on(&stand)
            .rebuild_changelog("t")
            .map_err(|e| format!("{e:#}"));
        (result, statements(&stand))
    };
    let (lost, sent) = run("4");
    let why = lost.unwrap_err();
    assert!(
        why.contains("holds 4 rows") && why.contains("nothing was swapped"),
        "{why}"
    );
    assert_eq!(sent.len(), 1, "the copy and no swap: {sent:?}");
    let (kept, sent) = run("5");
    assert_eq!(kept, Ok(()));
    assert!(sent.len() > 1, "the copy, then the swap: {sent:?}");
}

/// The clustering list is checked before anything is sent, and the partition expression is the configured one.
#[test]
fn a_bad_clustering_list_is_refused_and_the_partition_expression_is_the_plans() {
    let mut loader = BigQueryLoader::new("p", "d");
    assert_eq!(loader.partition_expr(), None);
    loader.check_adoption("t", &[], &[], &[]).unwrap();
    loader.clustering = Clustering::Written(vec!["a; DROP".into()]);
    assert!(loader.check_adoption("t", &[], &[], &[]).is_err());
    let part = TablePartition {
        key: crate::load::plan::PartitionKey::Time {
            column: Some("ts".into()),
            granularity: crate::load::plan::Granularity::Day,
        },
        expr: "DATE(ts)".into(),
        expiration_days: None,
        require_filter: false,
    };
    assert_eq!(loader.partition(part).partition_expr(), Some("DATE(ts)"));
}

/// The partition-quota augmentation is the one error-mapping the loader promises by name.
#[test]
fn the_partition_quota_reason_survives_the_rest_transport_and_is_augmented() {
    let err = augment_partition_limit(query_refused(
        "Too many partitions produced by query, allowed 4000, \
         query produces at least 4200 partitions",
    ));
    assert!(err.to_string().contains("split the"), "{err}");
    let chain = format!("{err:#}");
    assert!(
        chain.contains("job_x"),
        "the job id must reach the operator: {chain}"
    );
    assert!(chain.contains("Too many partitions"), "{chain}");
}

/// A table whose name holds the limit does not turn another partition failure into the quota advice.
#[test]
fn a_table_named_after_the_partition_limit_is_not_the_quota() {
    let said =
        "Cannot query over table 'p.d.events_4000' without a filter over the partition column";
    let err = augment_partition_limit(query_refused(said));
    assert_eq!(
        err.to_string(),
        format!("BigQuery job job_x failed: {said}")
    );
}

/// A full load counts its staging table before any statement names the target: a wrong count drops the staging table and leaves the target, a right one replaces it by a clone.
#[test]
fn a_full_load_replaces_the_target_only_after_its_staged_rows_are_counted() {
    const DROP: &str = "DROP TABLE IF EXISTS `p.d.t__rivet_staging`;";
    let (direct, renamed) = (Vec::new(), vec![("i_d".to_string(), "id".to_string())]);
    let cloned = "CREATE OR REPLACE TABLE `p.d.t` CLONE `p.d.t__rivet_staging`;";
    type Case<'a> = (
        &'a [crate::load::plan::Rename],
        Option<u64>,
        Option<&'a str>,
    );
    let cases: [Case<'_>; 5] = [
        (&direct, Some(3), None),
        (&renamed, Some(3), None),
        (&direct, Some(2), Some(cloned)),
        (&direct, None, Some(cloned)),
        (&renamed, Some(2), Some(cloned)),
    ];
    for (renames, expected, replaces) in cases {
        let stand = world(
            &[
                ("t", r#"{"type":"TABLE","numRows":"9"}"#),
                ("t__rivet_staging", r#"{"type":"TABLE","numRows":"2"}"#),
            ],
            |_| Job::Scalar(0),
        );
        let mut loader = on(&stand);
        loader.renames = renames.to_vec();
        let got = loader.materialize("t", &[typed("id", BqType::Int64)], &uris(), expected);
        let sent = statements(&stand);
        let case = format!("{renames:?} {expected:?}: {sent:#?}");
        let names_target = |s: &String| s.contains("`p.d.t`");
        let Some(replaces) = replaces else {
            assert!(!sent.iter().any(names_target), "{case}");
            assert_eq!(sent.last().map(String::as_str), Some(DROP), "{case}");
            let e = got.unwrap_err();
            assert_eq!(
                (
                    crate::error::error_code(&e),
                    crate::error::classify_exit(&e)
                ),
                (Some("RIVET_LOAD_COUNT_MISMATCH"), 3),
                "{case}"
            );
            let said = format!("{e:#}");
            assert!(
                said.contains("counted 2 staged rows, expected 3")
                    && said.contains("the table was not replaced"),
                "{said}"
            );
            continue;
        };
        assert_eq!(got.unwrap(), 9, "the replaced table's own count: {case}");
        let first = sent.iter().position(names_target).expect("replaced");
        assert!(sent[first].starts_with(replaces), "{case}");
        assert!(
            sent[1].starts_with("LOAD DATA OVERWRITE `p.d.t__rivet_staging` (") && first > 1,
            "{case}"
        );
        assert_eq!(sent.iter().filter(|s| *s == DROP).count(), 2, "{case}");
        let seen = stand.seen();
        let at = |f: &dyn Fn(&crate::bq_rest::stand::Seen) -> bool| seen.iter().position(f);
        let counted = at(&|r| r.method == "GET" && r.path.ends_with("/tables/t__rivet_staging"));
        let written = at(&|r| {
            r.body["configuration"]["query"]["query"]
                .as_str()
                .is_some_and(|s| s.contains("`p.d.t`"))
        });
        assert!(counted.is_some() && counted < written, "{case}");
    }
}

/// The staged copy carries the replaced table's description, labels and column descriptions, so the clone keeps them; a new table has none to keep.
#[test]
fn a_full_load_keeps_the_labels_and_descriptions_of_the_table_it_replaces() {
    const TABLE: &str = r#"{"type":"TABLE","numRows":"2","description":"orders","labels":{"team":"data"},
        "schema":{"fields":[{"name":"id","type":"INTEGER","description":"the \"key\""},{"name":"gone","type":"INTEGER","description":"x"}]}}"#;
    const STAGED: &str = r#"{"type":"TABLE","numRows":"2"}"#;
    let load = |stand: &Stand| {
        let mut loader = on(stand);
        loader.renames = vec![("i_d".to_string(), "id".to_string())];
        let specs = [typed("id", BqType::Int64), typed("v", BqType::String)];
        loader.materialize("t", &specs, &uris(), Some(2)).unwrap();
        statements(stand)[1].clone()
    };
    let kept = load(&world(
        &[("t", TABLE), ("t__rivet_staging", STAGED)],
        |_| Job::Scalar(0),
    ));
    assert!(
        kept.starts_with(
            "LOAD DATA OVERWRITE `p.d.t__rivet_staging` (\n  `i_d` INT64 OPTIONS(description = \"the \\\"key\\\"\"),\n  `v` STRING\n)\nOPTIONS(description = \"orders\", labels = [(\"team\", \"data\")])\n"
        ),
        "{kept}"
    );
    let plain = load(&world(
        &[("t", STAGED), ("t__rivet_staging", STAGED)],
        |_| Job::Scalar(0),
    ));
    assert!(!plain.contains("OPTIONS("), "{plain}");
}

/// A replaced table's expiry goes on the clone, which does not take it from the staged copy; one that never expired takes off the expiry the dataset gave the clone; a new table keeps it.
#[test]
fn a_full_load_leaves_the_table_expiry_as_it_was() {
    const PLAIN: &str = r#"{"type":"TABLE","numRows":"2"}"#;
    const EXPIRING: &str = r#"{"type":"TABLE","numRows":"2","expirationTime":"1800000000000"}"#;
    let stand = world(&[("t", EXPIRING), ("t__rivet_staging", PLAIN)], |_| {
        Job::Scalar(0)
    });
    let specs = [typed("id", BqType::Int64)];
    on(&stand)
        .materialize("t", &specs, &uris(), Some(2))
        .unwrap();
    let sql = statements(&stand);
    assert!(!sql[1].contains("expiration"), "{sql:?}");
    let on_clone = "CLONE `p.d.t__rivet_staging` OPTIONS(expiration_timestamp = TIMESTAMP_MILLIS(1800000000000));";
    assert!(sql.iter().any(|s| s.ends_with(on_clone)), "{sql:?}");
    assert!(!sql.iter().any(|s| s.starts_with("ALTER")), "{sql:?}");

    let expiring = TableProps {
        expiration_ms: Some(1),
        ..TableProps::default()
    };
    let never = TableProps::default();
    assert_eq!(
        unwanted_expiry("p.d.t", Some(&never), &expiring).as_deref(),
        Some("ALTER TABLE `p.d.t` SET OPTIONS(expiration_timestamp = NULL);")
    );
    for (before, after) in [
        (None, &expiring),
        (Some(&expiring), &expiring),
        (Some(&never), &never),
    ] {
        assert_eq!(unwanted_expiry("p.d.t", before, after), None);
    }
}

/// `t` with two row access policies: one filters on a quoted text and names a deleted principal beside a live one, one is granted to nobody.
const POLICIED: &[(&str, &str)] = &[
    ("t", r#"{"type":"TABLE","numRows":"2"}"#),
    ("t__rivet_staging", r#"{"type":"TABLE","numRows":"2"}"#),
    (
        "t/rowAccessPolicies",
        r#"{"rowAccessPolicies":[
            {"rowAccessPolicyReference":{"policyId":"eu"},"filterPredicate":"region = \"a\\\"b\""},
            {"rowAccessPolicyReference":{"policyId":"nobody"},"filterPredicate":"TRUE"}]}"#,
    ),
    (
        "t/rowAccessPolicies/eu:getIamPolicy",
        r#"{"bindings":[{"role":"roles/bigquery.filteredDataViewer","members":["group:eu@x","deleted:user:gone@x?uid=1","allAuthenticatedUsers"]}]}"#,
    ),
    (
        "t/rowAccessPolicies/nobody:getIamPolicy",
        r#"{"etag":"ACAB"}"#,
    ),
];

/// A table's row access policies stand on the counted copy before it replaces the table, and the copy shows no row to anyone while it fills.
#[test]
fn a_full_load_puts_the_row_access_policies_on_the_copy_before_it_replaces_the_table() {
    let stand = world(POLICIED, |_| Job::Scalar(0));
    let specs = [typed("id", BqType::Int64)];
    on(&stand)
        .materialize("t", &specs, &uris(), Some(2))
        .unwrap();
    let sql = statements(&stand);
    let copy = "`p.d.t__rivet_staging`";
    assert_eq!(sql.len(), 7, "{sql:#?}");
    assert_eq!(sql[0], format!("DROP TABLE IF EXISTS {copy};"));
    assert_eq!(sql[1], format!("CREATE TABLE {copy} (\n  `id` INT64\n);"));
    assert!(
        sql[2].contains("CREATE ROW ACCESS POLICY `rivet_hold_while_loading` ON `p.d.t__rivet_staging` GRANT TO (%T)"),
        "{}",
        sql[2]
    );
    assert!(
        sql[3].starts_with(&format!("LOAD DATA INTO {copy} (")),
        "{}",
        sql[3]
    );
    assert_eq!(
        sql[4],
        format!(
            "CREATE ROW ACCESS POLICY `eu` ON {copy}\nGRANT TO (\"group:eu@x\", \"allAuthenticatedUsers\")\nFILTER USING (region = \"a\\\"b\");\n\
             CREATE ROW ACCESS POLICY `nobody` ON {copy}\nFILTER USING (TRUE);\n\
             DROP ROW ACCESS POLICY `rivet_hold_while_loading` ON {copy};"
        )
    );
    assert_eq!(
        sql[5],
        format!("CREATE OR REPLACE TABLE `p.d.t` CLONE {copy};")
    );
    assert_eq!(sql[6], sql[0]);
}

/// Policies that appear or go away while the copy fills are the ones it ends with.
#[test]
fn the_copy_takes_the_policies_the_table_has_when_it_is_replaced() {
    let policy = RowPolicy {
        id: "p".into(),
        filter: "TRUE".into(),
        members: vec!["deleted:user:a?uid=1".into()],
    };
    let create = "CREATE ROW ACCESS POLICY `p` ON `s`\nFILTER USING (TRUE);";
    let one = std::slice::from_ref(&policy);
    assert_eq!(build_policies_sql("s", &[], false), None);
    assert_eq!(build_policies_sql("s", one, false).as_deref(), Some(create));
    assert_eq!(
        build_policies_sql("s", one, true).unwrap(),
        format!("{create}\nDROP ROW ACCESS POLICY `rivet_hold_while_loading` ON `s`;")
    );
    assert_eq!(
        build_policies_sql("s", &[], true).as_deref(),
        Some("DROP ALL ROW ACCESS POLICIES ON `s`;")
    );
}

/// A credential that may not read the policies is refused before any write when the table has some, and loads as before when it has none.
#[test]
fn a_full_load_that_cannot_read_the_policies_is_refused_only_over_a_table_that_has_some() {
    const DENIED: &[(&str, &str)] = &[
        ("t", r#"{"type":"TABLE","numRows":"2"}"#),
        ("t__rivet_staging", r#"{"type":"TABLE","numRows":"2"}"#),
        (
            "t/rowAccessPolicies",
            r#"{"error":{"message":"Access Denied: no list","errors":[{"reason":"accessDenied"}]}}"#,
        ),
    ];
    let specs = [typed("id", BqType::Int64)];
    let probe = "SELECT 1 FROM `p.d.t` LIMIT 1";
    let stand = world(DENIED, |_| Job::Scalar(1));
    let refused = on(&stand)
        .materialize("t", &specs, &uris(), Some(2))
        .unwrap_err();
    let said = format!("{refused:#}");
    let coded = refused.downcast_ref::<crate::error::CodedError>();
    assert_eq!(
        coded.map(|c| c.code()),
        Some("RIVET_LOAD_WAREHOUSE_ACCESS_DENIED")
    );
    assert_eq!(statements(&stand), [probe], "nothing is written");
    assert!(
        said.contains("Access Denied: no list") && said.contains("roles/bigquery.dataOwner"),
        "{said}"
    );

    let stand = world(DENIED, |_| Job::Scalar(0));
    on(&stand)
        .materialize("t", &specs, &uris(), Some(2))
        .unwrap();
    let sql = statements(&stand);
    assert!(sql.iter().all(|s| !s.contains("POLIC")), "{sql:?}");
    assert!(sql.iter().any(|s| s.contains(" CLONE ")), "{sql:?}");
}

/// A clone BigQuery refuses over the policies leaves no copy behind and says what the credential lacks.
#[test]
fn a_refused_clone_drops_the_copy_and_names_the_policies() {
    let stand = world(POLICIED, |sql| match sql.contains(" CLONE ") {
        true => Job::FailsWith("accessDenied", "User does not have full access"),
        false => Job::Scalar(0),
    });
    let failed = on(&stand)
        .materialize("t", &[typed("id", BqType::Int64)], &uris(), Some(2))
        .unwrap_err();
    let said = format!("{failed:#}");
    assert!(
        said.contains("`p.d.t` was not replaced and keeps its rows and row access policies")
            && said.contains("User does not have full access"),
        "{said}"
    );
    assert_eq!(
        statements(&stand).last().unwrap(),
        "DROP TABLE IF EXISTS `p.d.t__rivet_staging`;"
    );
}

/// The probe of a table that requires a partition filter filters on its partition column.
#[test]
fn the_policy_probe_satisfies_a_required_partition_filter() {
    let shape = |column: Option<&str>, required| TableShape {
        partition: Some(time_key(column, Granularity::Day)),
        require_partition_filter: required,
        ..TableShape::default()
    };
    for (shape, filter) in [
        (TableShape::default(), ""),
        (shape(Some("ts"), false), ""),
        (shape(Some("ts"), true), " WHERE `ts` IS NULL"),
        (shape(None, true), " WHERE `_PARTITIONTIME` IS NULL"),
    ] {
        assert_eq!(
            build_policy_probe_sql("t", &shape),
            format!("SELECT 1 FROM `t`{filter} LIMIT 1")
        );
    }
}

/// The staged copy never expires its old partitions, so it counts every row; a cloned table takes the declared expiry afterwards.
#[test]
fn a_staged_copy_is_counted_before_any_expiry_applies() {
    const SHAPE: &str = r#"{"type":"TABLE","numRows":"2","timePartitioning":{"type":"DAY","field":"ts"},"requirePartitionFilter":true}"#;
    let expiry = "partition_expiration_days = 30";
    for renames in [vec![], vec![("i_d".to_string(), "id".to_string())]] {
        let stand = world(&[("t", SHAPE), ("t__rivet_staging", SHAPE)], |_| {
            Job::Scalar(0)
        });
        let mut loader = on(&stand);
        loader.renames = renames;
        loader.partition = Some(partition_at(
            time_key(Some("ts"), Granularity::Day),
            Some(30),
            true,
        ));
        let specs = [typed("id", BqType::Int64), typed("ts", BqType::Timestamp)];
        loader.materialize("t", &specs, &uris(), Some(2)).unwrap();
        let sent = statements(&stand);
        let staged = |s: &&String| s.contains("__rivet_staging`");
        assert!(
            !sent.iter().filter(staged).any(|s| s.contains(expiry)),
            "{sent:#?}"
        );
        assert_eq!(
            sent.last().map(String::as_str),
            Some("ALTER TABLE `p.d.t` SET OPTIONS(partition_expiration_days = 30);"),
            "{sent:#?}"
        );
    }
}

/// The current-state view is the statement the shared view builder spells.
#[test]
fn the_current_view_is_sent_as_the_shared_builder_spells_it() {
    let stand = world(&[], |_| Job::Scalar(0));
    let loader = on(&stand);
    let order = crate::load::cdc::CompactOrder::Cursor(crate::load::cdc::CursorKey::of("ts", &[]));
    loader
        .create_current_view("orders", &["id"], &order)
        .unwrap();
    let want = crate::load::cdc::inc_dedup_view_sql(
        loader.warehouse(),
        &loader.fqtn("orders"),
        &loader.fqtn("orders__changes"),
        &["id"],
        &crate::load::cdc::CursorKey::of("ts", &[]),
    );
    assert_eq!(statements(&stand), [want]);
}

/// Parts written before a rename load under the names they hold, and one whose name another column had is refused before a write.
#[test]
fn an_append_reads_a_part_under_the_names_it_holds() {
    let held = |held: FileColumn| TargetColumnSpec {
        read_from: Some(held),
        ..typed("x", BqType::Int64)
    };
    let stand = world(
        &[("t__changes", r#"{"type":"TABLE","numRows":"2"}"#)],
        |_| Job::Scalar(0),
    );
    let specs = [
        typed("id", BqType::Int64),
        held(FileColumn::Named("w".into())),
    ];
    let pk = ["id".to_string()];
    on(&stand)
        .append_changelog("t", &specs, &uris(), &pk, None)
        .unwrap();
    let sent = statements(&stand);
    let load = sent.iter().find(|s| s.starts_with("LOAD DATA")).unwrap();
    assert!(
        load.contains("`w` INT64") && !load.contains("`x`"),
        "{load}"
    );
    let rename = "ALTER TABLE `p.d.t__changes__staging` RENAME COLUMN `w` TO `x`;";
    assert!(sent.iter().any(|s| s == rename), "{sent:#?}");

    let lookalikes = ["id", "x"].map(|name| (format!("\u{456}{name}"), name.to_string()));
    let of_file = on(&stand).renamed(lookalikes.into()).file_renames(&specs);
    let want = [("\u{456}id", "id"), ("w", "x")].map(|(held, now)| (held.into(), now.into()));
    assert_eq!(of_file.unwrap(), want);

    let stand = world(&[], |_| Job::Scalar(0));
    let specs = [typed("id", BqType::Int64), held(FileColumn::Absent)];
    let refused = on(&stand).append_changelog("t", &specs, &uris(), &pk, None);
    let refused = refused.unwrap_err();
    crate::error::assert_coded(&refused, "RIVET_LOAD_RUN_NOT_LOADABLE", 5);
    assert!(statements(&stand).is_empty());
}

/// The tables a rename must reach, each column with whether the table is laid out by it, and the statement that renames one.
#[test]
fn a_column_is_renamed_unless_the_table_is_laid_out_by_it() {
    const TABLE: &str = r#"{"type":"TABLE","timePartitioning":{"type":"DAY","field":"at"},"clustering":{"fields":["id"]},
        "schema":{"fields":[{"name":"id"},{"name":"at"},{"name":"w"}]}}"#;
    let stand = world(&[("t", TABLE)], |_| Job::Scalar(0));
    let loader = on(&stand);
    let control = loader.renames().unwrap();
    assert_eq!(
        control.tables_with_rows("t"),
        ["t__changes", "t__changes__merging", "t"]
    );
    let held = control.held_columns("t").unwrap();
    let held: Vec<_> = held.iter().map(|c| (c.name.as_str(), c.lays_out)).collect();
    assert_eq!(held, [("id", true), ("at", true), ("w", false)]);
    assert!(control.held_columns("t__changes").unwrap().is_empty());
    control.rename_column("t", "w", "x").unwrap();
    let sent = statements(&stand);
    assert_eq!(sent, ["ALTER TABLE `p.d.t` RENAME COLUMN `w` TO `x`;"]);
    let loader: &dyn TargetLoader = &loader;
    assert!(loader.same_column("Name", "name") && !loader.same_column("a", "b"));
    assert_eq!(loader.column_names("t").unwrap().len(), held.len());
}

/// A nested array takes a file's `item` elements and their NULLs, a plain one `element` and no NULL; no other column is a list, and neither array is read from text.
#[test]
fn what_each_form_of_an_array_takes_from_a_part() {
    use crate::load::target::{ListShape, Warehouse as _};
    let warehouse = crate::bigquery::BigQuery;
    let (nested, plain) = (
        BqType::Array(Box::new(BqType::Int64)),
        BqType::PlainArray(Box::new(BqType::Int64)),
    );
    for (ty, element, holds_null) in [(nested, "item", true), (plain, "element", false)] {
        let ty = ty.into();
        let want = ListShape {
            element,
            holds_null,
        };
        assert_eq!(warehouse.checked_list(&ty), Some(want), "{ty}");
        assert_eq!(warehouse.parse_text("a", &ty), None, "{ty}");
    }
    for ty in [
        BqType::Json.into(),
        BqType::String.into(),
        crate::types::target::SfType::Array.into(),
    ] {
        assert_eq!(warehouse.checked_list(&ty), None, "{ty}");
    }
}

/// The columns of the tables that exist, an array by its element, come typed from metadata without a query.
#[test]
fn the_type_of_each_held_column_is_read_from_the_metadata() {
    const VIEW: &str = r#"{"type":"VIEW","schema":{"fields":[{"name":"doc","type":"JSON"}]}}"#;
    let plain = [
        ("BOOLEAN", "BOOL"),
        ("INTEGER", "INT64"),
        ("FLOAT", "FLOAT64"),
        ("NUMERIC", "NUMERIC"),
        ("BIGNUMERIC", "BIGNUMERIC"),
        ("DATE", "DATE"),
        ("TIME", "TIME"),
        ("DATETIME", "DATETIME"),
        ("TIMESTAMP", "TIMESTAMP"),
        ("STRING", "STRING"),
        ("BYTES", "BYTES"),
        ("JSON", "JSON"),
    ];
    let array = |item: &str| {
        serde_json::json!({"name": format!("{item}s"), "type": "RECORD", "mode": "REPEATED",
                           "fields": [{"name": "item", "type": item}]})
    };
    let mut fields: Vec<_> = plain
        .iter()
        .map(|(said, _)| serde_json::json!({"name": said, "type": said}))
        .collect();
    fields.extend(["JSON", "STRING"].map(array));
    fields.extend(["INTEGER", "STRING"].map(
        |item| serde_json::json!({"name": format!("plain {item}"), "type": item, "mode": "REPEATED"}),
    ));
    fields.push(serde_json::json!({"name": "must", "type": "STRING", "mode": "REQUIRED"}));
    fields.push(serde_json::json!({"name": "place", "type": "GEOGRAPHY"}));
    let table = serde_json::json!({"type": "TABLE", "schema": {"fields": fields}}).to_string();
    let tables = [("t__changes", &*table.leak()), ("t", VIEW)]
        .to_vec()
        .leak();
    let stand = world(tables, |_| Job::Scalar(0));
    let names = ["t__changes", "gone", "t"].map(String::from);
    let held = on(&stand).held_types(&names).unwrap();
    assert!(held.iter().all(|h| h.table == "t__changes"), "{held:?}");
    let held: Vec<_> = held
        .into_iter()
        .map(|h| (h.column, h.held.to_string()))
        .collect();
    let mut want: Vec<_> = plain
        .map(|(said, ty)| (said.to_string(), ty.to_string()))
        .into();
    for item in ["JSON", "STRING"] {
        want.push((format!("{item}s"), format!("ARRAY<STRUCT<item {item}>>")));
    }
    for (said, is) in [
        ("plain INTEGER", "ARRAY<INT64>"),
        ("plain STRING", "ARRAY<STRING>"),
        ("must", "STRING"),
    ] {
        want.push((said.to_string(), is.to_string()));
    }
    assert_eq!(held, want);
    assert!(statements(&stand).is_empty());
}

/// Text and JSON clash in both directions, inside a list too, and so do the two forms of a list; nothing else does.
#[test]
fn text_and_json_cannot_share_a_bigquery_column() {
    use crate::load::target::TypeClash::{
        JsonIntoText, NestedIntoPlain, PlainIntoNested, TextIntoJson, TextsIntoJsonList,
    };
    use crate::load::target::Warehouse as _;
    use crate::types::target::{SfType, TargetType};
    let list = |t: BqType| BqType::Array(Box::new(t));
    let plain = |t: BqType| BqType::PlainArray(Box::new(t));
    let (texts, docs) = (list(BqType::String), list(BqType::Json));
    let (flat_texts, flat_docs) = (plain(BqType::String), plain(BqType::Json));
    for (writes, held, want) in [
        (BqType::String, BqType::Json, Some(TextIntoJson)),
        (BqType::Json, BqType::String, Some(JsonIntoText)),
        (texts.clone(), docs.clone(), Some(TextsIntoJsonList)),
        (docs.clone(), texts.clone(), Some(JsonIntoText)),
        (
            flat_texts.clone(),
            flat_docs.clone(),
            Some(TextsIntoJsonList),
        ),
        (flat_docs, flat_texts.clone(), Some(JsonIntoText)),
        (flat_texts.clone(), texts.clone(), Some(PlainIntoNested)),
        (texts.clone(), flat_texts.clone(), Some(NestedIntoPlain)),
        (flat_texts.clone(), flat_texts, None),
        (BqType::String, BqType::String, None),
        (BqType::Json, BqType::Json, None),
        (texts.clone(), texts.clone(), None),
        (docs.clone(), docs.clone(), None),
        (texts, BqType::Json, None),
        (BqType::String, docs, None),
        (BqType::Int64, BqType::Json, None),
        (BqType::String, BqType::Int64, None),
    ] {
        let said = format!("{writes:?} into {held:?}");
        let (writes, held) = (TargetType::from(writes), TargetType::from(held));
        let got = crate::bigquery::BigQuery.type_clash(&writes, &held);
        assert_eq!(got, want, "{said}");
    }
    let (text, foreign) = (BqType::String.into(), SfType::Variant.into());
    assert_eq!(crate::bigquery::BigQuery.type_clash(&text, &foreign), None);
}
