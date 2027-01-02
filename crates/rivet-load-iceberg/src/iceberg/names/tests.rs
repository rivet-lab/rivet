//! Columns another writer renamed, and the names the files of the table go on holding them under.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{Array as _, ArrayRef, AsArray as _, Int64Array, StringArray};
use arrow::datatypes::Int64Type;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use crate::error::{codes, registered_code};
use crate::iceberg::names::{NAME_MAPPING, Names};
use crate::iceberg::rewrite::tests::Dir;
use crate::load::cdc::{CompactOrder, CursorKey};
use crate::load::merge::{Merge, MergeControl as _, Merged};
use crate::types::target::TargetType;

/// The columns of a file of the keys `ids` whose text columns are `texts`, each of one value.
fn file(d: &Dir, name: &str, (key, ids): (&str, &[i64]), texts: &[(&str, &str)]) -> String {
    let id: ArrayRef = Arc::new(Int64Array::from(ids.to_vec()));
    let mut columns = vec![(key, id)];
    for (name, value) in texts {
        let values: ArrayRef = Arc::new(StringArray::from(vec![*value; ids.len()]));
        columns.push((name, values));
    }
    d.file(name, columns)
}

/// Load the later run `uri` of `rows` rows, keyed by `key`.
fn load(d: &Dir, uri: String, key: &str, rows: u64) -> crate::error::Result<Merged> {
    let order = CompactOrder::Cursor(CursorKey {
        column: "none".to_string(),
        ty: TargetType::Unmapped,
    });
    d.loader.merge(
        "t",
        &Merge {
            whole: None,
            changes: vec![vec![uri]],
            pk: &[key.to_string()],
            order: &order,
            expected_rows: rows,
        },
    )
}

/// The text a reader that follows the name mapping sees under `column`, by the key `key`.
fn read(d: &Dir, key: &str, column: &str) -> BTreeMap<i64, Option<String>> {
    let held = d.held();
    let names: serde_json::Value =
        serde_json::from_str(&held.metadata.properties[NAME_MAPPING]).unwrap();
    let schema = held.metadata.current_schema().unwrap();
    let id = |name: &str| schema.fields.iter().find(|c| c.name == name).unwrap().id;
    let mut out = BTreeMap::new();
    for f in &held.files {
        let path = f.data_file.file_path.as_str();
        let vector = held
            .vectors
            .iter()
            .find(|e| e.data_file.referenced_data_file.as_deref() == Some(path));
        let hidden = vector.map(|e| d.place().hidden(e).unwrap());
        let open = std::fs::File::open(path.strip_prefix("file://").unwrap()).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(open).unwrap();
        let fields = reader.schema().fields().clone();
        let at = |wanted: i32| {
            fields
                .iter()
                .position(|f| match f.metadata().get("PARQUET:field_id") {
                    Some(own) => *own == wanted.to_string(),
                    None => names.as_array().unwrap().iter().any(|e| {
                        let held = e["names"].as_array().unwrap();
                        e["field-id"] == wanted && held.iter().any(|n| n == f.name().as_str())
                    }),
                })
        };
        let (key, column) = (at(id(key)).expect("a key"), at(id(column)));
        let mut row = 0;
        for batch in reader.build().unwrap() {
            let batch = batch.unwrap();
            for i in 0..batch.num_rows() {
                row += 1;
                if hidden.as_ref().is_some_and(|h| h.contains(row - 1)) {
                    continue;
                }
                let text = column.map(|c| batch.column(c).as_string::<i32>());
                let text = text
                    .filter(|t| t.is_valid(i))
                    .map(|t| t.value(i).to_string());
                let key = batch.column(key).as_primitive::<Int64Type>().value(i);
                assert!(out.insert(key, text).is_none(), "{key} twice");
            }
        }
    }
    out
}

/// `rows` as [`read`] tells them.
fn told(rows: &[(i64, &str)]) -> BTreeMap<i64, Option<String>> {
    rows.iter()
        .map(|(k, v)| (*k, Some(v.to_string())))
        .collect()
}

/// A compaction keeps the values of a renamed column, whether or not the renaming writer told the mapping, and they are there once the name is given back.
#[test]
fn a_compaction_keeps_a_renamed_column() {
    for told_to in [true, false] {
        let d = Dir::new();
        d.load(Some(&[d.rows("a.parquet", &[1, 2], "old")]), &[], 2);
        d.load(None, &[d.rows("b.parquet", &[2, 3], "new")], 2);
        d.rename("v", "w", told_to);
        assert_eq!(d.loader.rewrite().unwrap().rows, 1);
        let rows = [(1, "old"), (2, "new"), (3, "new")];
        if told_to {
            assert_eq!(read(&d, "id", "w"), told(&rows));
        }
        d.rename("w", "v", told_to);
        assert_eq!(read(&d, "id", "v"), told(&rows), "{told_to}");
    }
}

/// A load keeps the values the older files hold under a column's former name: the source took the new name too, or has no such column any more.
#[test]
fn a_load_keeps_a_renamed_column() {
    let d = Dir::new();
    d.load(Some(&[d.rows("a.parquet", &[1, 2], "old")]), &[], 2);
    d.rename("v", "w", true);
    load(
        &d,
        file(&d, "b.parquet", ("id", &[2, 3]), &[("w", "new")]),
        "id",
        2,
    )
    .unwrap();
    assert_eq!(
        read(&d, "id", "w"),
        told(&[(1, "old"), (2, "new"), (3, "new")])
    );
    load(&d, file(&d, "c.parquet", ("id", &[4]), &[]), "id", 1).unwrap();
    let mut rows = told(&[(1, "old"), (2, "new"), (3, "new")]);
    rows.insert(4, None);
    assert_eq!(read(&d, "id", "w"), rows);
    load(
        &d,
        file(&d, "d.parquet", ("id", &[5]), &[("v", "back")]),
        "id",
        1,
    )
    .unwrap();
    rows.insert(5, Some("back".to_string()));
    assert_eq!(read(&d, "id", "v"), rows, "the former name comes back");
}

/// The older versions of a key are found in files that hold the key column under its former name.
#[test]
fn a_renamed_key_still_hides_the_older_versions() {
    let d = Dir::new();
    d.load(Some(&[d.rows("a.parquet", &[1, 2], "old")]), &[], 2);
    d.rename("id", "key", true);
    load(
        &d,
        file(&d, "b.parquet", ("key", &[2, 3]), &[("v", "new")]),
        "key",
        2,
    )
    .unwrap();
    let rows = told(&[(1, "old"), (2, "new"), (3, "new")]);
    assert_eq!(read(&d, "key", "v"), rows);
    d.loader.rewrite().unwrap();
    assert_eq!(read(&d, "key", "v"), rows, "compacted");
}

/// New files with a column of the new name and one of the former are refused on append, and make two columns of a table they replace.
#[test]
fn two_columns_under_the_names_of_one_are_refused() {
    let d = Dir::new();
    d.load(Some(&[d.rows("a.parquet", &[1], "old")]), &[], 1);
    d.rename("v", "w", true);
    let both = file(&d, "b.parquet", ("id", &[2]), &[("w", "w"), ("v", "v")]);
    let version = d.place().version().unwrap();
    let refused = load(&d, both.clone(), "id", 1).unwrap_err();
    let code = registered_code(&refused).unwrap().id;
    assert_eq!(code, codes::LOAD_ADOPTION_COLUMN_MISMATCH.id);
    assert_eq!(d.place().version().unwrap(), version, "nothing is written");
    d.load(Some(&[both]), &[], 1);
    for name in ["v", "w"] {
        assert_eq!(read(&d, "id", name), told(&[(2, name)]));
    }
}

/// A column another writer dropped keeps its entry in the mapping, without which DuckDB reads no column of the files that hold it.
#[test]
fn a_dropped_column_stays_in_the_mapping() {
    let d = Dir::new();
    d.load(Some(&[d.rows("a.parquet", &[1], "old")]), &[], 1);
    let mut table = d.held().metadata;
    let id = table.current_schema().unwrap().fields[1].id;
    table.schema.schemas[0].fields.truncate(1);
    let now = table.current_schema().unwrap().fields.clone();
    let names = Names::with(&now, &[], &table).unwrap();
    assert_eq!(names.id_of("v"), Some(id));
}
