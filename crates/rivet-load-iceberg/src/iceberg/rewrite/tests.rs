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

use crate::iceberg::avro::{Entry, read_manifest_list};
use crate::iceberg::commit::{KEPT, metadata_key};
use crate::iceberg::loader::IcebergLoader;
use crate::iceberg::names::NAME_MAPPING;
use crate::iceberg::rewrite::{SMALL_BYTES, arranged, chosen, lineage};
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

    /// Rename the column `from` of the table to `to`, as another writer does; `told` when it adds the name to the mapping.
    pub(crate) fn rename(&self, from: &str, to: &str, told: bool) {
        let held = self.held();
        let mut table = held.metadata.clone();
        let mut schema = table.current_schema().unwrap().clone();
        schema.schema_id = i32::try_from(table.schema.schemas.len()).unwrap();
        let column = schema.fields.iter_mut().find(|c| c.name == from).unwrap();
        column.name = to.to_string();
        let id = column.id;
        table.schema.current_schema_id = schema.schema_id;
        table.schema.schemas.push(schema);
        if told {
            let text = &table.properties[NAME_MAPPING];
            let (own, both) = (
                format!(r#"{{"field-id":{id},"names":["#),
                format!(r#""{to}","#),
            );
            let text = text.replace(&own, &format!("{own}{both}"));
            table.properties.insert(NAME_MAPPING.to_string(), text);
        }
        let name = metadata_key(held.version + 1);
        let body = serde_json::to_vec(&table).unwrap();
        let key = self.place().key(&name).unwrap();
        self.store.put(&key, &body).unwrap();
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
    let list = held.previous().manifest_list.unwrap();
    let listed = read_manifest_list(list).unwrap();
    let kinds: Vec<_> = listed.iter().map(|m| m.content).collect();
    assert_eq!(kinds, [0, 1], "the vector is listed as removed");
    assert_eq!(d.loader.row_count("t").unwrap(), 6);

    assert_eq!(d.loader.rewrite().unwrap(), Rewritten::default());
    assert_eq!(d.held().version, held.version, "nothing left to compact");

    d.load(None, &[d.rows("d.parquet", &[1, 7], "d")], 2);
    let before = d.seen();
    assert_eq!(before[&3], ("a".to_string(), Some(2), Some(1)));
    assert_eq!(d.loader.rewrite().unwrap().hidden, 1);
    assert_eq!(d.seen(), before, "a row moved twice keeps its id");
}

/// A tenth of a file may be hidden before it is written again.
#[test]
fn a_file_is_written_again_when_over_a_tenth_is_hidden() {
    let ids: Vec<i64> = (0..20).collect();
    for (changed, want) in [(2, 0), (3, 1)] {
        let d = Dir::new();
        d.load(Some(&[d.rows("a.parquet", &ids, "a")]), &[], 20);
        let change = d.rows("b.parquet", &ids[..changed], "b");
        d.load(None, &[change], u64::try_from(changed).unwrap());
        let before = d.seen();
        let done = d.loader.rewrite().unwrap();
        assert_eq!(done.files_before, want, "{changed} of 20 hidden");
        assert_eq!(d.seen(), before);
    }
}

/// A file left as it is keeps its hidden rows hidden when another file is written again.
#[test]
fn a_file_left_alone_keeps_its_vector() {
    let ids: Vec<i64> = (0..20).collect();
    let d = Dir::new();
    d.load(Some(&[d.rows("a.parquet", &ids, "a")]), &[], 20);
    d.load(None, &[d.rows("b.parquet", &[1, 30], "b")], 2);
    d.load(None, &[d.rows("c.parquet", &[30], "c")], 1);
    let before = d.seen();
    let done = d.loader.rewrite().unwrap();
    assert_eq!((done.files_before, done.hidden), (1, 1));
    assert_eq!(d.seen(), before);
    let held = d.held();
    assert_eq!(held.vectors.len(), 1);
    let kept = held
        .files
        .iter()
        .filter(|e| !e.data_file.file_path.contains("compact-"));
    let statuses: Vec<i32> = kept.chain(&held.vectors).map(|e| e.status).collect();
    assert_eq!(
        statuses, [KEPT; 3],
        "two files and a vector the commit did not add"
    );
}

/// The totals in the summary of the current snapshot of `d`: files, rows, vectors and the rows they hide.
fn totals(d: &Dir) -> [String; 4] {
    let held = d.held();
    let summary = &held.metadata.current_snapshot().unwrap().summary;
    let names = [
        "total-data-files",
        "total-records",
        "total-delete-files",
        "total-position-deletes",
    ];
    names.map(|name| summary[name].clone())
}

/// Every commit says how much the table holds, which Spark's `register_table` needs.
#[test]
fn a_snapshot_says_what_the_table_holds() {
    let ids: Vec<i64> = (0..20).collect();
    let d = Dir::new();
    d.load(Some(&[d.rows("a.parquet", &ids, "a")]), &[], 20);
    assert_eq!(totals(&d), ["1", "20", "0", "0"]);
    d.load(None, &[d.rows("b.parquet", &[1, 30], "b")], 2);
    assert_eq!(totals(&d), ["2", "22", "1", "1"]);
    d.load(None, &[d.rows("c.parquet", &[30], "c")], 1);
    assert_eq!(totals(&d), ["3", "23", "2", "2"]);
    d.loader.rewrite().unwrap();
    assert_eq!(totals(&d), ["3", "22", "1", "1"]);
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
    assert_eq!(count_chosen(&d.held()), 0);
    d.load(None, &[file(5)], 1);
    let mut held = d.held();
    held.files[0].data_file.file_size_in_bytes = SMALL_BYTES;
    assert!(count_chosen(&held) == 0, "one of the five is not small");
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

/// Files that name the key and a column in another letter case hide the older versions of their keys, and a compaction keeps every value under the newest name.
#[test]
fn files_that_differ_in_letter_case_are_one_table() {
    let d = Dir::new();
    d.load(Some(&[d.rows("a.parquet", &[1, 2], "old")]), &[], 2);
    let renamed: Vec<(&str, ArrayRef)> = vec![
        ("ID", Arc::new(Int64Array::from(vec![2, 3]))),
        ("V", Arc::new(StringArray::from(vec!["new", "new"]))),
    ];
    d.load(None, &[d.file("b.parquet", renamed)], 2);
    let done = d.loader.rewrite().unwrap();
    assert_eq!((done.files_before, done.rows, done.hidden), (1, 1, 1));
    let held = d.held();
    let written = held.paths().find(|p| p.contains("/data/compact-")).unwrap();
    let file = std::fs::File::open(written.strip_prefix("file://").unwrap()).unwrap();
    let reader = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
    let batch = reader.build().unwrap().next().unwrap().unwrap();
    assert_eq!(batch["ID"].as_primitive::<Int64Type>().values(), &[1]);
    assert_eq!(batch["V"].as_string::<i32>().value(0), "old");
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

/// A file with hidden rows counts towards the five, and one small file alone is not written again.
#[test]
fn a_file_with_hidden_rows_counts_among_the_small() {
    for (changed, want) in [(vec![1], 5), (vec![1, 2, 3, 4], 4)] {
        let d = Dir::new();
        let file = |n: i64| d.rows(&format!("{n}.parquet"), &[n, n + 10], "v");
        let four: Vec<String> = (1..5).map(file).collect();
        d.load(Some(&four), &[], 8);
        let rows = u64::try_from(changed.len()).unwrap();
        d.load(None, &[d.rows("c.parquet", &changed, "c")], rows);
        assert_eq!(count_chosen(&d.held()), want);
    }
}

/// A compacted file has one row group for many batches.
#[test]
fn a_row_group_is_not_closed_early() {
    let d = Dir::new();
    let ids: Vec<i64> = (0..30_000).collect();
    d.load(Some(&[d.rows("a.parquet", &ids, "a")]), &[], 30_000);
    d.load(None, &[d.rows("b.parquet", &ids[..4_000], "b")], 4_000);
    d.loader.rewrite().unwrap();
    let held = d.held();
    let written = held.paths().find(|p| p.contains("/data/compact-")).unwrap();
    let file = std::fs::File::open(written.strip_prefix("file://").unwrap()).unwrap();
    let reader = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
    assert_eq!(reader.metadata().num_row_groups(), 1);
    assert_eq!(d.seen().len(), 30_000);
}

/// A row without a lineage value of its own gets the one its place in the file gives it.
#[test]
fn a_missing_lineage_value_is_inherited() {
    let d = Dir::new();
    d.load(Some(&[d.rows("a.parquet", &[1, 2], "a")]), &[], 2);
    let file = d.held().files.remove(0);
    let own: ArrayRef = Arc::new(Int64Array::from(vec![Some(50), None]));
    let batch = RecordBatch::try_from_iter_with_nullable([("_row_id", own, true)]).unwrap();
    let ids = lineage("_row_id", &batch, 7, &file);
    assert_eq!(ids, Int64Array::from(vec![50, 8]));
}

/// A value the table's type cannot hold is an error, not a NULL.
#[test]
fn a_value_that_does_not_fit_is_refused() {
    let d = Dir::new();
    d.load(Some(&[d.rows("a.parquet", &[1], "a")]), &[], 1);
    let file = d.held().files.remove(0);
    let text: ArrayRef = Arc::new(StringArray::from(vec!["x"]));
    let batch = RecordBatch::try_from_iter([("id", text)]).unwrap();
    let schema = crate::iceberg::schema::field_with_id("id", "long", 1).unwrap();
    let schema = Arc::new(arrow::datatypes::Schema::new(vec![schema]));
    assert!(arranged(&batch, &schema, 0, &file).is_err());
}

/// A table's own column of a reserved name keeps its values.
#[test]
fn a_column_named_as_the_lineage_is_kept() {
    let d = Dir::new();
    let columns = |ids: Vec<i64>, own: Vec<&str>| -> Vec<(&str, ArrayRef)> {
        vec![
            ("id", Arc::new(Int64Array::from(ids))),
            ("_row_id", Arc::new(StringArray::from(own))),
        ]
    };
    let base = d.file("a.parquet", columns(vec![1, 2], vec!["x", "y"]));
    d.load(Some(&[base]), &[], 2);
    d.load(None, &[d.file("b.parquet", columns(vec![2], vec!["z"]))], 1);
    d.loader.rewrite().unwrap();
    let held = d.held();
    let written = held.paths().find(|p| p.contains("/data/compact-")).unwrap();
    let file = std::fs::File::open(written.strip_prefix("file://").unwrap()).unwrap();
    let reader = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
    assert_eq!(reader.schema().fields().len(), 2);
    let batch = reader.build().unwrap().next().unwrap().unwrap();
    assert_eq!(batch["_row_id"].as_string::<i32>().value(0), "x");
}

/// A whole-table run is known through later merges, and forgotten once another run has taken the table's place.
#[test]
fn a_compacted_run_is_known_until_the_table_is_replaced() {
    let d = Dir::new();
    let base = [d.rows("a.parquet", &[1, 2], "a")];
    d.load(Some(&base), &[], 2);
    d.load(None, &[d.rows("b.parquet", &[2], "b")], 1);
    d.loader.rewrite().unwrap();
    d.load(None, &[d.rows("c.parquet", &[1], "c")], 1);
    let absent: Vec<&String> = base.iter().collect();
    assert!(d.place().compacted_away(&d.held(), &absent).unwrap());
    d.load(Some(&[d.rows("n.parquet", &[9], "n")]), &[], 1);
    assert!(!d.place().compacted_away(&d.held(), &absent).unwrap());
}

/// How many files of the unpartitioned table `held` compaction takes out.
fn count_chosen(held: &Held) -> usize {
    chosen(held, &held.files.iter().collect::<Vec<_>>()).len()
}
