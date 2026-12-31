//! Loads into a local directory, up to what the table says of itself.

use std::sync::Arc;

use arrow::array::{ArrayRef, Int64Array, RecordBatch};
use parquet::arrow::ArrowWriter;

use crate::error::{codes, registered_code};
use crate::iceberg::loader::{IcebergLoader, MergeControl as _, TargetLoader as _};

/// A directory with one file of three rows, its loader and the file's address.
fn three_rows() -> (tempfile::TempDir, IcebergLoader, Vec<String>) {
    let dir = tempfile::tempdir().expect("a directory");
    let ids: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
    let batch = RecordBatch::try_from_iter([("id", ids)]).expect("a batch");
    let file = std::fs::File::create(dir.path().join("a.parquet")).expect("a file");
    let mut writer = ArrowWriter::try_new(file, batch.schema(), None).expect("a writer");
    writer.write(&batch).expect("three rows");
    writer.close().expect("a footer");
    let at = format!("file://{}", dir.path().display());
    let destination = serde_json::json!({ "type": "local", "path": dir.path() });
    let destination = serde_json::from_value(destination).expect("a destination");
    let loader = IcebergLoader::new("t", &at, destination);
    (dir, loader, vec![format!("{at}/a.parquet")])
}

#[test]
fn a_table_is_made_only_of_the_rows_its_runs_declare() {
    let (dir, loader, files) = three_rows();
    let short = loader.materialize("t", &[], &files, Some(4)).unwrap_err();
    let code = registered_code(&short).expect("a coded refusal");
    assert_eq!(code.id, codes::LOAD_COUNT_MISMATCH.id);
    assert!(!dir.path().join("metadata").exists(), "nothing was written");
    assert_eq!(loader.materialize("t", &[], &files, Some(3)).unwrap(), 3);
    assert_eq!(loader.row_count("t").unwrap(), 3);
}

#[test]
fn a_table_says_that_rivet_made_it() {
    let (dir, loader, files) = three_rows();
    assert!(!loader.is_rivets().unwrap(), "there is no table yet");
    loader.materialize("t", &[], &files, Some(3)).unwrap();
    assert!(loader.is_rivets().unwrap());
    let first = dir.path().join("metadata/v1.metadata.json");
    let text = std::fs::read_to_string(&first).unwrap();
    std::fs::write(&first, text.replace("written-by", "made-by")).unwrap();
    assert!(!loader.is_rivets().unwrap(), "another writer's table");
}
