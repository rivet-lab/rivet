//! Compactions of a table in a local directory, read back with the ids of the rows.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::AsArray as _;
use arrow::array::{
    Array as _, ArrayRef, Int32Array, Int64Array, ListArray, RecordBatch, StringArray,
};
use arrow::datatypes::{DataType, Int32Type, Int64Type};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use crate::iceberg::avro::Entry;
use crate::iceberg::loader::IcebergLoader;
use crate::iceberg::rewrite::chosen;
use crate::iceberg::table::{Held, Place};
use crate::load::cdc::{CompactOrder, CursorKey};
use crate::load::merge::{Merge, MergeControl as _, Rewritten};
use crate::load::{GcsStore, TargetLoader as _, open_store};
use crate::types::target::TargetType;

/// A directory a table is made in.
pub(crate) struct Dir {
    pub(crate) dir: tempfile::TempDir,
    pub(crate) at: String,
    pub(crate) store: GcsStore,
    pub(crate) loader: IcebergLoader,
}

/// A row a reader sees: its value, its row id and the sequence number that last changed it.
type Seen = (String, Option<i64>, Option<i64>);

impl Dir {
    /// An empty directory and its loader.
    pub(crate) fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let at = format!("file://{}", dir.path().display());
        let to = serde_json::json!({ "type": "local", "path": dir.path() });
        let to: crate::config::DestinationConfig = serde_json::from_value(to).unwrap();
        Dir {
            store: open_store(&to).unwrap(),
            loader: IcebergLoader::new("t", &at, to),
            at,
            dir,
        }
    }

    /// Write `columns` as the file `name`; its address.
    pub(crate) fn file(&self, name: &str, columns: Vec<(&str, ArrayRef)>) -> String {
        let batch = RecordBatch::try_from_iter(columns).unwrap();
        let file = std::fs::File::create(self.dir.path().join(name)).unwrap();
        let mut writer = ArrowWriter::try_new(file, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        format!("{}/{name}", self.at)
    }

    /// Write a file of keys `ids`, each with the value `v`.
    pub(crate) fn rows(&self, name: &str, ids: &[i64], v: &str) -> String {
        let columns: Vec<(&str, ArrayRef)> = vec![
            ("id", Arc::new(Int64Array::from(ids.to_vec()))),
            ("v", Arc::new(StringArray::from(vec![v; ids.len()]))),
        ];
        self.file(name, columns)
    }

    /// Load `whole` as the table, or the later run `run` into it.
    pub(crate) fn load(&self, whole: Option<&[String]>, run: &[String], rows: u64) {
        let order = CompactOrder::Cursor(CursorKey {
            column: "none".to_string(),
            ty: TargetType::Unmapped,
        });
        let change = Merge {
            whole: whole.map(<[String]>::to_vec),
            changes: (!run.is_empty())
                .then(|| run.to_vec())
                .into_iter()
                .collect(),
            pk: &["id".to_string()],
            order: &order,
            expected_rows: rows,
        };
        self.loader.merge("t", &change).unwrap();
    }

    /// The table as it stands.
    pub(crate) fn held(&self) -> Held {
        self.place().open().unwrap().unwrap()
    }

    /// The table's place.
    pub(crate) fn place(&self) -> Place<'_> {
        Place {
            store: &self.store,
            location: &self.at,
        }
    }

    /// The rows a reader sees, by key, each once.
    pub(crate) fn seen(&self) -> BTreeMap<i64, Seen> {
        let held = self.held();
        let mut out = BTreeMap::new();
        for f in &held.files {
            let path = f.data_file.file_path.as_str();
            let named = |e: &&Entry| e.data_file.referenced_data_file.as_deref() == Some(path);
            let vector = held.vectors.iter().find(named);
            let hidden = vector.map(|e| self.place().hidden(e).unwrap());
            let file = std::fs::File::open(path.strip_prefix("file://").unwrap()).unwrap();
            let reader = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
            let mut at = 0_i64;
            for batch in reader.build().unwrap() {
                let batch = batch.unwrap();
                let ids = arrow::compute::cast(&batch["id"], &DataType::Int64).unwrap();
                let whole = |name: &str, i: usize| {
                    let column = batch.column_by_name(name)?.as_primitive::<Int64Type>();
                    column.is_valid(i).then(|| column.value(i))
                };
                for i in 0..batch.num_rows() {
                    let row = u64::try_from(at).unwrap();
                    let first = f.data_file.first_row_id.map(|id| id + at);
                    at += 1;
                    if hidden.as_ref().is_some_and(|h| h.contains(row)) {
                        continue;
                    }
                    let id = whole("_row_id", i).or(first);
                    let seq = whole("_last_updated_sequence_number", i).or(f.sequence_number);
                    let v = batch["v"].as_string::<i32>().value(i).to_string();
                    let key = ids.as_primitive::<Int64Type>().value(i);
                    assert!(out.insert(key, (v, id, seq)).is_none(), "{key} twice");
                }
            }
        }
        out
    }
}

/// A compaction leaves no hidden row, changes no row a reader sees, and each row keeps its id and the number of its last change.
#[test]
fn a_compacted_table_holds_the_same_rows_and_none_hidden() {
    let d = Dir::new();
    let base = [
        d.rows("a.parquet", &[1, 2, 3], "a"),
        d.rows("b.parquet", &[4, 5], "b"),
    ];
    d.load(Some(&base), &[], 5);
    d.load(None, &[d.rows("c.parquet", &[2, 6], "c")], 2);
    let before = d.seen();
    assert_eq!(before[&2], ("c".to_string(), Some(5), Some(2)));
    let done = d.loader.rewrite().unwrap();
    let want = Rewritten {
        files_before: 1,
        files_after: 1,
        rows: 2,
        hidden: 1,
    };
    assert_eq!(done, want);
    assert_eq!(d.seen(), before);
    let held = d.held();
    assert!(held.vectors.is_empty());
    let history = &held.metadata.history;
    assert_eq!((history.last_sequence_number, history.next_row_id), (3, 9));
    assert_eq!(
        history.snapshots.last().unwrap().summary["operation"],
        "replace"
    );
    assert_eq!(d.loader.row_count("t").unwrap(), 6);

    assert_eq!(d.loader.rewrite().unwrap(), Rewritten::default());
    assert_eq!(d.held().version, held.version, "nothing left to compact");

    d.load(None, &[d.rows("d.parquet", &[1, 7], "d")], 2);
    let before = d.seen();
    assert_eq!(before[&3], ("a".to_string(), Some(2), Some(1)));
    assert_eq!(d.loader.rewrite().unwrap().hidden, 1);
    assert_eq!(d.seen(), before, "a row moved twice keeps its id");
}

/// A file whose rows are all hidden is taken out and nothing is written for it.
#[test]
fn a_file_of_hidden_rows_only_is_dropped() {
    let d = Dir::new();
    d.load(Some(&[d.rows("a.parquet", &[1, 2], "a")]), &[], 2);
    d.load(None, &[d.rows("b.parquet", &[1, 2], "b")], 2);
    let done = d.loader.rewrite().unwrap();
    assert_eq!(
        (done.files_before, done.files_after, done.hidden),
        (1, 0, 2)
    );
    assert_eq!(d.held().files.len(), 1);
    assert_eq!(d.seen().len(), 2);
}

/// Small files are glued once there are five of them.
#[test]
fn small_files_are_glued_when_there_are_five() {
    let d = Dir::new();
    let file = |n: i64| d.rows(&format!("{n}.parquet"), &[n], "v");
    let four: Vec<String> = (1..5).map(file).collect();
    d.load(Some(&four), &[], 4);
    assert!(chosen(&d.held()).is_empty());
    d.load(None, &[file(5)], 1);
    let before = d.seen();
    let done = d.loader.rewrite().unwrap();
    assert_eq!((done.files_before, done.files_after, done.rows), (5, 1, 5));
    assert_eq!(d.seen(), before);
}

/// Files of an older schema are written in the table's current one: a wider type, a missing column, a list.
#[test]
fn a_compacted_file_has_the_columns_of_the_table() {
    let d = Dir::new();
    let list = |of: i32| -> ArrayRef {
        Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>([
            Some(vec![Some(of), None]),
            None,
        ]))
    };
    let old: Vec<(&str, ArrayRef)> = vec![
        ("id", Arc::new(Int32Array::from(vec![1, 2]))),
        ("l", list(7)),
    ];
    d.load(Some(&[d.file("a.parquet", old)]), &[], 2);
    d.load(None, &[d.rows("b.parquet", &[2, 3], "new")], 2);
    d.loader.rewrite().unwrap();
    let held = d.held();
    let written = held.paths().find(|p| p.contains("/data/compact-")).unwrap();
    let file = std::fs::File::open(written.strip_prefix("file://").unwrap()).unwrap();
    let reader = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
    let id = |name: &str| {
        let field = reader.schema().field_with_name(name).unwrap();
        field.metadata()["PARQUET:field_id"].parse::<i32>().unwrap()
    };
    let schema = held.metadata.current_schema().unwrap();
    for column in &schema.fields {
        assert_eq!(id(&column.name), column.id, "{}", column.name);
    }
    assert_eq!(id("_row_id"), 2_147_483_540);
    let batch = reader.build().unwrap().next().unwrap().unwrap();
    assert_eq!(batch["id"].as_primitive::<Int64Type>().values(), &[1]);
    assert!(batch["v"].is_null(0));
    let items = batch["l"].as_list::<i32>().value(0);
    assert_eq!(
        items.as_primitive::<Int32Type>(),
        &Int32Array::from(vec![Some(7), None])
    );
}

/// A whole-table run that a killed load put in and a compaction then rewrote is not put in again, in part or whole.
#[test]
fn a_run_compacted_before_its_load_was_recorded_is_not_loaded_twice() {
    let d = Dir::new();
    let base = [
        d.rows("a.parquet", &[1, 2], "a"),
        d.rows("b.parquet", &[3], "b"),
    ];
    let change = [d.rows("c.parquet", &[2], "c")];
    d.load(Some(&base), &change, 4);
    let before = d.seen();
    d.loader.rewrite().unwrap();
    d.load(Some(&base), &change, 4);
    let after = d.seen();
    let values = |rows: &BTreeMap<i64, Seen>| -> Vec<String> {
        rows.values().map(|(v, ..)| v.clone()).collect()
    };
    assert_eq!(values(&after), values(&before));
}
