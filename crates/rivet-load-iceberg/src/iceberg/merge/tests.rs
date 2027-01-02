//! Merges into a table in a local directory, read back as a reader sees it and compared with the changes replayed one by one.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow::array::{Array as _, ArrayRef, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, TimeUnit};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::file::properties::WriterProperties;

use crate::config::SourceType;
use crate::error::{Result, codes, registered_code};
use crate::iceberg::loader::IcebergLoader;
use crate::iceberg::merge::{
    Changed, KEYS_AT_ONCE, Latest, Part, Rank, Share, Sources, as_rows, compared_as, parts_at,
    rows_in,
};
use crate::iceberg::table::Place;
use crate::load::cdc::{CompactOrder, CursorKey};
use crate::load::merge::{Merge, MergeControl as _, Merged};
use crate::load::{GcsStore, TargetLoader as _, open_store};
use crate::types::target::TargetType;

const CDC: CompactOrder = CompactOrder::Cdc(SourceType::Postgres);

/// A row of a file: key, value, op, log position, place in the transaction.
type Row<'a> = (i64, Option<&'a str>, &'a str, Option<u32>, Option<i64>);

/// A directory a table is made in.
struct Dir {
    dir: tempfile::TempDir,
    at: String,
    store: GcsStore,
    loader: IcebergLoader,
}

/// An empty directory and its loader.
fn directory() -> Dir {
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

impl Dir {
    /// Write `columns` as the file `name`, `group` rows in a row group; its address.
    fn file(&self, name: &str, columns: Vec<(&str, ArrayRef)>, group: usize) -> String {
        let batch = RecordBatch::try_from_iter(columns).unwrap();
        let file = std::fs::File::create(self.dir.path().join(name)).unwrap();
        let groups = WriterProperties::builder().set_max_row_group_row_count(Some(group));
        let mut writer = ArrowWriter::try_new(file, batch.schema(), Some(groups.build())).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        format!("{}/{name}", self.at)
    }

    /// Write `rows` as a file of changes.
    fn changes(&self, name: &str, rows: &[Row<'_>]) -> String {
        let text = |of: Vec<Option<String>>| -> ArrayRef { Arc::new(StringArray::from(of)) };
        let own = |s: &str| Some(s.to_string());
        let id: Vec<i64> = rows.iter().map(|r| r.0).collect();
        let seq: Vec<Option<i64>> = rows.iter().map(|r| r.4).collect();
        let pos = |r: &Row<'_>| r.3.map(|p| format!(r#"{{"lsn":"0/{p:X}"}}"#));
        let columns: Vec<(&str, ArrayRef)> = vec![
            ("id", Arc::new(Int64Array::from(id))),
            ("v", text(rows.iter().map(|r| r.1.and_then(own)).collect())),
            ("__op", text(rows.iter().map(|r| own(r.2)).collect())),
            ("__pos", text(rows.iter().map(pos).collect())),
            ("__seq", Arc::new(Int64Array::from(seq))),
        ];
        self.file(name, columns, 1000)
    }

    /// Write a file of keys `ids`, each with the value `v` and the cursor of its place in `cursors`.
    fn read_rows(&self, name: &str, ids: &[i64], v: &str, cursors: &[Option<i64>]) -> String {
        let columns: Vec<(&str, ArrayRef)> = vec![
            ("id", Arc::new(Int64Array::from(ids.to_vec()))),
            ("v", Arc::new(StringArray::from(vec![v; ids.len()]))),
            ("c", Arc::new(Int64Array::from(cursors.to_vec()))),
        ];
        self.file(name, columns, 2)
    }

    /// Merge `whole` and the runs `changes` into the table.
    fn merge(
        &self,
        whole: Option<&[String]>,
        changes: &[&[String]],
        order: &CompactOrder,
        rows: u64,
    ) -> Result<Merged> {
        let change = Merge {
            whole: whole.map(<[String]>::to_vec),
            changes: changes.iter().map(|run| run.to_vec()).collect(),
            pk: &["id".to_string()],
            order,
            expected_rows: rows,
        };
        self.loader.merge("t", &change)
    }

    /// The table's place.
    fn place(&self) -> Place<'_> {
        Place {
            store: &self.store,
            location: &self.at,
        }
    }

    /// The key and the value of every row a reader sees, and how many rows it saw.
    fn seen(&self) -> (BTreeMap<i64, String>, usize) {
        let held = self.place().open().unwrap().unwrap();
        let hidden: HashMap<_, _> = held
            .vectors
            .iter()
            .map(|e| {
                let rows = self.place().hidden(e).unwrap();
                let stated = u64::try_from(e.data_file.record_count).unwrap();
                assert_eq!(rows.len(), stated, "a vector states how many rows it hides");
                (e.data_file.referenced_data_file.clone().unwrap(), rows)
            })
            .collect();
        let (mut out, mut count) = (BTreeMap::new(), 0);
        for f in &held.files {
            let path = f.data_file.file_path.strip_prefix("file://").unwrap();
            let file = std::fs::File::open(path).unwrap();
            let reader = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
            let mut at = 0_u64;
            for batch in reader.build().unwrap() {
                let batch = batch.unwrap();
                let id = arrow::compute::cast(&batch["id"], &DataType::Int64).unwrap();
                let id = id.as_any().downcast_ref::<Int64Array>().unwrap().clone();
                let v = batch["v"].as_any().downcast_ref::<StringArray>().unwrap();
                for i in 0..batch.num_rows() {
                    let gone = hidden
                        .get(&f.data_file.file_path)
                        .is_some_and(|rows| rows.contains(at));
                    at += 1;
                    if !gone {
                        count += 1;
                        let v = if v.is_null(i) { "NULL" } else { v.value(i) };
                        out.insert(id.value(i), v.to_string());
                    }
                }
            }
        }
        assert_eq!(
            self.loader.row_count("t").unwrap(),
            u64::try_from(count).unwrap()
        );
        (out, count)
    }

    /// Check that a reader sees `want`, each key once.
    fn holds(&self, want: &[(i64, &str)]) {
        let (seen, count) = self.seen();
        let want: BTreeMap<_, _> = want.iter().map(|(k, v)| (*k, v.to_string())).collect();
        assert_eq!(seen, want);
        assert_eq!(count, want.len(), "a key is seen once");
    }

    /// The table's version.
    fn version(&self) -> Option<u64> {
        self.place().version().unwrap()
    }
}

/// The code `result` failed with.
fn code_of<T>(result: Result<T>) -> &'static str {
    registered_code(&result.err().unwrap()).unwrap().id
}

/// The latest change of a key wins by its place in the log, wherever it is in the files.
#[test]
fn the_latest_change_of_a_key_wins() {
    let d = directory();
    let base = [d.changes(
        "base.parquet",
        &[
            (1, Some("a"), "insert", None, None),
            (2, Some("b"), "insert", None, None),
            (3, Some("c"), "insert", None, None),
            (4, None, "insert", None, None),
        ],
    )];
    let one = [d.changes(
        "one.parquet",
        &[
            (2, Some("last"), "update", Some(0x20), Some(9)),
            (2, Some("mid"), "update", Some(0x20), Some(8)),
            (2, Some("old"), "update", Some(0x9), Some(10)),
            (3, None, "delete", Some(0x21), Some(0)),
            (5, Some("new"), "insert", Some(0x22), Some(0)),
            (6, Some("x"), "insert", Some(0x23), Some(0)),
            (6, None, "delete", Some(0x23), Some(1)),
        ],
    )];
    let done = d.merge(Some(&base), &[&one], &CDC, 11).unwrap();
    assert_eq!(
        done,
        Merged {
            rows: 11,
            hidden: 7
        }
    );
    d.holds(&[(1, "a"), (2, "last"), (4, "NULL"), (5, "new")]);

    let two = [
        d.changes(
            "two.parquet",
            &[
                (3, Some("back"), "insert", Some(0x30), None),
                (5, None, "delete", Some(0x31), Some(0)),
                (9, None, "delete", Some(0x31), Some(1)),
            ],
        ),
        d.changes(
            "three.parquet",
            &[(2, Some("newest"), "update", Some(0x32), None)],
        ),
    ];
    let done = d.merge(None, &[&two], &CDC, 4).unwrap();
    assert_eq!(done, Merged { rows: 4, hidden: 4 });
    d.holds(&[(1, "a"), (2, "newest"), (3, "back"), (4, "NULL")]);
    assert_eq!(d.version(), Some(2));
}

/// A NULL is counted in each file that has the column, and every row of a file that has not; a row a later one replaced is not counted.
#[test]
fn the_rows_without_a_value_are_the_visible_ones() {
    let dir = directory();
    assert_eq!(dir.loader.rows_without("t", "c").unwrap(), 0, "no table");
    let order = CompactOrder::Cursor(CursorKey::of("c", &[]));
    let first = [dir.read_rows("a.parquet", &[1, 2, 3], "x", &[None, None, Some(7)])];
    dir.merge(Some(&first), &[], &order, 3).unwrap();
    let nulls = |column: &str| dir.loader.rows_without("t", column).unwrap();
    assert_eq!((nulls("c"), nulls("id"), nulls("gone")), (2, 0, 3));
    let second = [dir.read_rows("b.parquet", &[2, 4], "y", &[Some(8), Some(9)])];
    dir.merge(None, &[&second], &order, 2).unwrap();
    assert_eq!((nulls("c"), nulls("C"), nulls("gone")), (1, 1, 4));
}

/// A load repeated over a table that holds its files changes nothing and mends the version hint.
#[test]
fn a_repeated_merge_changes_nothing() {
    let d = directory();
    let base = [d.changes("a.parquet", &[(1, Some("a"), "insert", None, None)])];
    let run = [d.changes("b.parquet", &[(1, None, "delete", Some(1), None)])];
    d.merge(Some(&base), &[&run], &CDC, 2).unwrap();
    d.holds(&[]);
    let hint = d.dir.path().join("metadata/version-hint.text");
    std::fs::remove_file(&hint).unwrap();
    let again = d.merge(Some(&base), &[&run], &CDC, 2).unwrap();
    assert_eq!(again, Merged { rows: 2, hidden: 0 });
    assert_eq!(d.version(), Some(1));
    assert_eq!(std::fs::read_to_string(hint).unwrap(), "1");
    d.holds(&[]);
}

/// Part of a load that is in the table already is not put in twice, and the rest joins it.
#[test]
fn a_file_the_table_holds_is_not_put_in_twice() {
    let d = directory();
    let base = [d.changes("a.parquet", &[(1, Some("a"), "insert", None, None)])];
    let one = [d.changes("b.parquet", &[(1, Some("b"), "update", Some(1), None)])];
    let two = [d.changes("c.parquet", &[(2, Some("c"), "insert", Some(2), None)])];
    d.merge(Some(&base), &[&one], &CDC, 2).unwrap();
    d.merge(Some(&base), &[&one, &two], &CDC, 3).unwrap();
    d.holds(&[(1, "b"), (2, "c")]);
    let held = d.place().open().unwrap().unwrap();
    assert_eq!((held.files.len(), held.vectors.len()), (3, 1));
}

/// A new whole-table run takes the place of what the table holds; one the table holds in part is refused.
#[test]
fn a_whole_table_run_takes_the_place_of_the_rows() {
    let d = directory();
    let row = |id| [(id, Some("v"), "insert", None, None)];
    let old = [d.changes("a.parquet", &row(1))];
    let new = [
        d.changes("b.parquet", &row(2)),
        d.changes("c.parquet", &row(3)),
    ];
    d.merge(Some(&old), &[], &CDC, 1).unwrap();
    d.merge(Some(&new), &[], &CDC, 2).unwrap();
    d.holds(&[(2, "v"), (3, "v")]);
    let grown = [new[0].clone(), new[1].clone(), old[0].clone()];
    let refused = code_of(d.merge(Some(&grown), &[], &CDC, 3));
    assert_eq!(refused, codes::LOAD_MANIFEST_INCONSISTENT.id);
    let short = code_of(d.merge(Some(&new), &[], &CDC, 9));
    assert_eq!(short, codes::LOAD_COUNT_MISMATCH.id);
    d.holds(&[(2, "v"), (3, "v")]);
}

/// Of rows read by a cursor the later run wins, then the higher cursor, then the further row.
#[test]
fn a_reread_row_wins_by_its_run_and_then_its_cursor() {
    let d = directory();
    let order = CompactOrder::Cursor(CursorKey {
        column: "c".to_string(),
        ty: TargetType::Unmapped,
    });
    let first = [d.read_rows("a.parquet", &[1, 2, 3], "first", &[Some(9), Some(1), None])];
    let one = [
        d.read_rows("b.parquet", &[1, 2], "high", &[Some(1), Some(7)]),
        d.read_rows("c.parquet", &[2, 4], "low", &[Some(5), Some(5)]),
    ];
    let two = [
        d.read_rows("d.parquet", &[1], "second", &[Some(1)]),
        d.read_rows("e.parquet", &[4, 5], "further", &[Some(5), None]),
    ];
    d.merge(Some(&first), &[], &order, 3).unwrap();
    let done = d.merge(None, &[&one, &two], &order, 7).unwrap();
    assert_eq!(done.hidden, 5);
    d.holds(&[
        (1, "second"),
        (2, "high"),
        (3, "first"),
        (4, "further"),
        (5, "further"),
    ]);
}

/// A change file without the columns that rank its rows is refused, and so is a position of no known shape.
#[test]
fn a_change_that_cannot_be_ranked_is_refused() {
    let d = directory();
    let bare = [d.read_rows("a.parquet", &[1], "a", &[None])];
    let code = code_of(d.merge(None, &[&bare], &CDC, 1));
    assert_eq!(code, codes::LOAD_MANIFEST_INCONSISTENT.id);
    let text = |s: &str| -> ArrayRef { Arc::new(StringArray::from(vec![s])) };
    let odd: Vec<(&str, ArrayRef)> = vec![
        ("id", Arc::new(Int64Array::from(vec![1]))),
        ("__op", text("insert")),
        ("__pos", text(r#"{"at":1}"#)),
        ("__seq", Arc::new(Int64Array::from(vec![0]))),
    ];
    let odd = [d.file("b.parquet", odd, 10)];
    let code = code_of(d.merge(None, &[&odd], &CDC, 1));
    assert_eq!(code, codes::LOAD_MANIFEST_INCONSISTENT.id);
    assert_eq!(d.version(), None);
}

/// A key is found in a file that holds it as a narrower integer.
#[test]
fn a_key_is_found_under_the_type_it_was_promoted_from() {
    let d = directory();
    let narrow: Vec<(&str, ArrayRef)> = vec![
        ("id", Arc::new(Int32Array::from(vec![1, 2]))),
        ("v", Arc::new(StringArray::from(vec!["a", "b"]))),
    ];
    let base = [d.file("a.parquet", narrow, 10)];
    let run = [d.changes("b.parquet", &[(2, Some("wide"), "update", Some(1), None)])];
    d.merge(Some(&base), &[&run], &CDC, 3).unwrap();
    d.holds(&[(1, "a"), (2, "wide")]);
}

/// More keys than are held at once are merged in shares, to the same table.
#[test]
fn a_merge_of_more_keys_than_fit_at_once_goes_in_shares() {
    let d = directory();
    let many = i64::try_from(KEYS_AT_ONCE).unwrap() + 10;
    let ids: Vec<i64> = (0..many).collect();
    let file = |name, v: &str| {
        let columns: Vec<(&str, ArrayRef)> = vec![
            ("id", Arc::new(Int64Array::from(ids.clone()))),
            ("v", Arc::new(StringArray::from(vec![v; ids.len()]))),
        ];
        d.file(name, columns, 100_000)
    };
    let order = CompactOrder::Cursor(CursorKey {
        column: "none".to_string(),
        ty: TargetType::Unmapped,
    });
    let rows = u64::try_from(many).unwrap();
    d.merge(Some(&[file("a.parquet", "a")]), &[], &order, rows)
        .unwrap();
    let done = d
        .merge(None, &[&[file("b.parquet", "b")]], &order, rows)
        .unwrap();
    assert_eq!(done, Merged { rows, hidden: rows });
    let (seen, count) = d.seen();
    assert_eq!((seen.len(), count), (ids.len(), ids.len()));
    assert!(seen.values().all(|v| v == "b"));
}

/// Every key is in one share, and a table of shares leaves none empty.
#[test]
fn every_key_is_in_one_share() {
    let hashes: Vec<u128> = (0..64_u8).map(|n| super_hash(&[n])).collect();
    for of in [3, 4] {
        let taken = |nth| hashes.iter().filter(|h| Share { nth, of }.has(**h)).count();
        assert_eq!((0..of).map(taken).sum::<usize>(), hashes.len());
        assert!((0..of).all(|nth| taken(nth) > 0), "{of}");
    }
    assert!(hashes.iter().all(|h| Share { nth: 0, of: 1 }.has(*h)));
}

/// The hash of a key's bytes.
fn super_hash(row: &[u8]) -> u128 {
    crate::iceberg::merge::hash_of(row)
}

/// A row group is read only when its keys can be among the changed ones, and always when its range is unknown.
#[test]
fn only_a_row_group_in_range_is_read() {
    let d = directory();
    let columns: Vec<(&str, ArrayRef)> = vec![(
        "id",
        Arc::new(Int64Array::from(vec![
            Some(1),
            Some(2),
            Some(5),
            Some(6),
            Some(8),
            None,
        ])),
    )];
    let uri = d.file("a.parquet", columns, 2);
    let part = parts_at(&d.store, &[uri]).unwrap().remove(0);
    let place = d.place();
    let (vectors, pk) = (HashMap::new(), ["id".to_string()]);
    let sources = Sources {
        place,
        changes: &[],
        older: &[],
        vectors: &vectors,
        names: &crate::iceberg::names::Names::default(),
        pk: &pk,
        order: &CDC,
    };
    let near = |low: i64, high: i64| {
        let mut changed = Changed::default();
        for id in [high, low, low] {
            let ids: ArrayRef = Arc::new(Int64Array::from(vec![id]));
            changed.widen(as_rows(&[ids]).unwrap().row(0).as_ref());
        }
        [0, 1, 2].map(|g| sources.may_hold(&part.meta, g, &changed).unwrap())
    };
    assert_eq!(near(3, 4), [false, false, true]);
    assert_eq!(near(2, 4), [true, false, true]);
    assert_eq!(near(3, 5), [false, true, true]);
    assert_eq!(near(0, 9), [true, true, true]);
    let mut changed = Changed::default();
    assert!(!sources.may_hold(&part.meta, 0, &changed).unwrap());
    let new = Latest {
        rank: Rank::Read(0, None),
        at: (0, 0),
        deleted: false,
    };
    assert!(changed.take(1, new).is_none());
    assert!(sources.may_hold(&part.meta, 0, &changed).unwrap());
}

/// Types Iceberg promotes to one another are compared in one type, and no other pair is.
#[test]
fn promoted_types_are_compared_in_one() {
    let nanos = |tz: &str| DataType::Timestamp(TimeUnit::Nanosecond, Some(tz.into()));
    for (a, b) in [
        (DataType::Int8, DataType::Int64),
        (DataType::Float32, DataType::Float64),
        (DataType::Decimal128(5, 2), DataType::Decimal128(38, 2)),
        (DataType::LargeUtf8, DataType::Utf8),
        (DataType::LargeBinary, DataType::Binary),
        (nanos("+00:00"), nanos("UTC")),
    ] {
        assert_eq!(compared_as(&a), b);
        assert_eq!(compared_as(&b), b);
    }
    assert_eq!(compared_as(&DataType::Date32), DataType::Date32);
}

/// The rows of parts are counted from their footers, and the table gets every column but the ones that describe a change.
#[test]
fn a_part_states_its_rows_and_its_columns() {
    let d = directory();
    let one = (1, None, "insert", None, None);
    let uris = [
        d.changes("a.parquet", &[one, one]),
        d.changes("b.parquet", &[one]),
    ];
    let parts: Vec<Part> = parts_at(&d.store, &uris).unwrap();
    assert_eq!(rows_in(&parts).unwrap(), 3);
    let columns = parts[0].columns();
    let names: Vec<_> = columns.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(names, ["id", "v"]);
    let size = std::fs::metadata(d.dir.path().join("a.parquet"))
        .unwrap()
        .len();
    assert_eq!(u64::try_from(parts[0].file.bytes).unwrap(), size);
}
