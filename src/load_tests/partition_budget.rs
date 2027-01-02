//! The partition budget of one load, by warehouse.

use arrow::array::{Date32Array, RecordBatch};

use crate::destination::gcs::GcsStore;
use crate::load::plan::{Granularity, LoadMode, PartitionKey, TablePartition};
use crate::load_tests::test_plan;
use rivet_load::facade::load::partition_budget::{MAX_PARTITIONS_PER_JOB, partition_budget_ok};

/// A file over more days than one job may write is refused for a day-partitioned BigQuery plan, by the export's name, and for no other warehouse or plan.
#[test]
fn only_a_partitioned_bigquery_plan_has_a_budget_and_its_refusal_names_the_export() {
    let dir = tempfile::tempdir().unwrap();
    let days: Vec<i32> = (0..i32::try_from(MAX_PARTITIONS_PER_JOB).unwrap() + 100).collect();
    let column = crate::test_arrow::array_ref(Date32Array::from(days));
    let batch = RecordBatch::try_from_iter([("d", column)]).unwrap();
    let file = std::fs::File::create(dir.path().join("wide.parquet")).unwrap();
    let mut writer = parquet::arrow::ArrowWriter::try_new(file, batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let store = GcsStore::open_fs(dir.path().to_str().unwrap()).unwrap();
    let uris = vec!["gs://b/wide.parquet".to_string()];

    let mut plan = test_plan(LoadMode::Full, "gs://b/");
    let day = TablePartition {
        key: PartitionKey::Time {
            column: Some("d".into()),
            granularity: Granularity::Day,
        },
        expr: String::new(),
        expiration_days: None,
        require_filter: false,
    };
    for target in crate::targets::tests::every_target() {
        let name = target.name();
        plan.load.target = target;
        plan.partition = None;
        assert!(partition_budget_ok(&store, &plan, &uris).is_ok(), "{name}");
        plan.partition = Some(day.clone());
        let refused = partition_budget_ok(&store, &plan, &uris).err();
        assert_eq!(refused.is_some(), name == "bigquery", "{name}");
        if let Some(e) = refused {
            assert!(format!("{e:#}").contains("export `orders`"), "{e:#}");
        }
    }
}
