//! Partitioned tables in a local directory: loads, a change of partitioning, rows that move, and compaction.

use std::sync::Arc;

use arrow::array::{ArrayRef, Date32Array, RecordBatch, StringArray};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ArrowReaderMetadata;
use rivet_load::facade::partition_layout::PartitionLayout;
use serde_json::{Value, json};

use crate::iceberg::avro::ColumnCount;
use crate::iceberg::layout::{bounds_of, laid_out, layout_of, origin};
use crate::iceberg::loader::IcebergLoader;
use crate::iceberg::merge::parts_at;
use crate::iceberg::rewrite::compact;
use crate::iceberg::rewrite::tests::Dir;

/// Partition what `d` loads from now on as `text` says.
fn by(d: &mut Dir, text: &str) {
    let to = json!({ "type": "local", "path": d.dir.path() });
    let to = serde_json::from_value(to).unwrap();
    let layout = (!text.is_empty()).then(|| PartitionLayout::parse(text, None).unwrap());
    d.loader = IcebergLoader::new("t", &d.at, to).partitioned(layout);
}

/// The partition spec and record of every data file of `d`, sorted.
fn partitions(d: &Dir) -> Vec<(i32, String)> {
    let held = d.held();
    let of = |e: &crate::iceberg::avro::Entry| {
        (
            e.spec_id,
            Value::Object(e.data_file.partition.clone()).to_string(),
        )
    };
    let mut out: Vec<_> = held.files.iter().map(of).collect();
    out.sort();
    out
}

/// The keys and values a reader sees.
fn values(d: &Dir) -> Vec<(i64, String)> {
    d.seen().into_iter().map(|(id, row)| (id, row.0)).collect()
}

/// A row whose new version is in another partition is there once, and its old version is hidden where it was.
#[test]
fn a_row_moves_to_another_partition() {
    let mut d = Dir::new();
    by(&mut d, "identity(v)");
    let whole = [
        d.rows("a.parquet", &[1, 2, 3], "x"),
        d.rows("b.parquet", &[4], "y"),
    ];
    d.load(Some(&whole), &[], 4);
    d.load(None, &[d.rows("c.parquet", &[2], "y")], 1);
    let want = [(1, "x"), (2, "y"), (3, "x"), (4, "y")].map(|(k, v)| (k, v.to_string()));
    assert_eq!(values(&d), want);
    let held = d.held();
    let [vector] = held.vectors.as_slice() else {
        panic!("{:?}", held.vectors)
    };
    assert_eq!(vector.spec_id, 1);
    assert_eq!(vector.data_file.partition["v"], "x");
}

/// A partitioning that a table gets later leaves the files it holds, one that comes back gets its old ids, and compaction lays all files out.
#[test]
fn a_partitioning_changes_and_comes_back() {
    let mut d = Dir::new();
    let whole = [d.rows("a.parquet", &[1, 2, 3, 4], "x")];
    d.load(Some(&whole), &[], 4);
    by(&mut d, "truncate(2, id)");
    d.load(None, &[d.rows("b.parquet", &[2, 5], "y")], 2);
    by(&mut d, "identity(v), truncate(2, id)");
    d.load(None, &[d.rows("c.parquet", &[6], "z")], 1);
    by(&mut d, "truncate(2, id)");
    d.load(None, &[d.rows("d.parquet", &[7], "z")], 1);
    let held = d.held();
    let specs: Vec<Value> = held.metadata.layout.partition_specs.clone();
    let ids = |s: &Value| -> Vec<i64> {
        let fields = s["fields"].as_array().unwrap();
        fields
            .iter()
            .map(|f| f["field-id"].as_i64().unwrap())
            .collect()
    };
    let ids: Vec<_> = specs.iter().map(ids).collect();
    assert_eq!(ids, [vec![], vec![1000], vec![1001, 1000]]);
    assert_eq!(held.metadata.layout.default_spec_id, 1);
    assert_eq!(held.metadata.layout.last_partition_id, 1001);
    let want = [
        (0, "{}"),
        (1, r#"{"id_trunc":2}"#),
        (1, r#"{"id_trunc":4}"#),
        (1, r#"{"id_trunc":6}"#),
        (2, r#"{"v":"z","id_trunc":6}"#),
    ]
    .map(|(s, p)| (s, p.to_string()));
    assert_eq!(partitions(&d), want);
    let before = d.seen();
    compact(d.place(), &d.held()).unwrap();
    assert_eq!(d.seen(), before);
    assert!(
        partitions(&d).iter().all(|(spec, _)| *spec == 1),
        "{:?}",
        partitions(&d)
    );
    assert!(d.held().vectors.is_empty());
}

/// A file of several partitions is cut, the same load again makes no version, and the cut files name their part.
#[test]
fn a_file_of_several_partitions_is_cut_once() {
    let mut d = Dir::new();
    by(&mut d, "bucket(4, id)");
    let whole = [d.rows("a.parquet", &(1..=100).collect::<Vec<_>>(), "x")];
    d.load(Some(&whole), &[], 100);
    let held = d.held();
    assert_eq!(held.files.len(), 4);
    for file in held.paths() {
        assert_eq!(origin(&d.at, file), whole[0]);
    }
    d.load(Some(&whole), &[], 100);
    assert_eq!(d.held().version, held.version);
    assert_eq!(values(&d).len(), 100);
}

/// A file of more partitions than one is cut into stays whole, as does any under a layout for later.
#[test]
fn a_file_of_too_many_partitions_stays_whole() {
    let d = Dir::new();
    let path = [d.rows("a.parquet", &(0..2000).collect::<Vec<_>>(), "x")];
    for (text, files) in [
        ("identity(id)", 1),
        ("truncate(1000, id)", 2),
        ("truncate(1000, id) later", 1),
        ("identity(v)", 1),
    ] {
        let layout = PartitionLayout::parse(text, None).unwrap();
        let out = laid_out(&layout, d.place(), parts_at(&d.store, &path).unwrap()).unwrap();
        assert_eq!(out.len(), files, "{text}");
        assert_eq!(
            out[0].file.partition.is_empty(),
            files == 1 && text != "identity(v)"
        );
    }
}

/// A table whose partitioning is dropped becomes an unpartitioned one at compaction.
#[test]
fn a_dropped_partitioning_ends_at_compaction() {
    let mut d = Dir::new();
    by(&mut d, "truncate(20, id)");
    let whole = [d.rows("a.parquet", &(0..100).collect::<Vec<_>>(), "x")];
    d.load(Some(&whole), &[], 100);
    by(&mut d, "");
    d.load(None, &[d.rows("b.parquet", &[100], "y")], 1);
    assert!(layout_of(&d.held().metadata).is_none());
    let before = d.seen();
    compact(d.place(), &d.held()).unwrap();
    assert_eq!(d.seen(), before);
    assert_eq!(partitions(&d), [(0, "{}".to_string())]);
}

/// A column of NULLs only and one with no bounds are counted too, so a reader can tell the file of NULLs from one with low values.
#[test]
fn every_column_is_counted() {
    let none: ArrayRef = Arc::new(Date32Array::from(vec![None, None]));
    let text: ArrayRef = Arc::new(StringArray::from(vec![Some("x"), None]));
    let batch = RecordBatch::try_from_iter_with_nullable([("d", none, true), ("v", text, true)]);
    let batch = batch.unwrap();
    let d = Dir::new();
    let at = d.dir.path().join("nulls.parquet");
    let file = std::fs::File::create(&at).unwrap();
    let mut writer = ArrowWriter::try_new(file, batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let file = std::fs::File::open(&at).unwrap();
    let meta = ArrowReaderMetadata::load(&file, Default::default()).unwrap();
    let of = bounds_of(&meta).unwrap();
    let nulls: Vec<_> = of.iter().map(|b| (b.column.as_str(), b.nulls)).collect();
    assert_eq!(nulls, [("d", 2), ("v", 1)]);
    assert!(of.iter().all(|b| b.low > b.high));
    let whole = [d.rows("a.parquet", &[1, 2], "x")];
    d.load(Some(&whole), &[], 2);
    let held = d.held();
    let counts = |of: &Option<Vec<ColumnCount>>| -> Vec<i64> {
        of.iter().flatten().map(|c| c.value).collect()
    };
    let file = &held.files[0].data_file;
    assert_eq!(counts(&file.value_counts), [2, 2]);
    assert_eq!(counts(&file.null_value_counts), [0, 0]);
}
