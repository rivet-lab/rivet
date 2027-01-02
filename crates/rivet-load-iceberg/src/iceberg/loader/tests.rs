//! Loads into a local directory, up to what the table says of itself.

use std::sync::Arc;

use arrow::array::{ArrayRef, Int64Array, RecordBatch};
use parquet::arrow::ArrowWriter;

use crate::error::{codes, registered_code};
use crate::iceberg::loader::{IcebergLoader, schemas_of};
use crate::iceberg::merge::parts_at;
use crate::iceberg::schema::spelled;
use crate::load::cdc::{CompactOrder, CursorKey};
use crate::load::merge::{Merge, MergeControl as _};
use crate::load::{ObjectKind, TargetLoader as _, open_store};
use crate::types::target::{IceType, TargetColumnSpec, TargetStatus, TargetType};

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
    let held = loader.held_rows("t").unwrap();
    assert_eq!((held.rows, held.made), (3, None));
}

/// A table tells its columns by name once it stands, and only its own.
#[test]
fn a_table_tells_its_columns() {
    let (_dir, loader, files) = three_rows();
    assert!(loader.column_names("t").unwrap().is_empty());
    loader.materialize("t", &[], &files, Some(3)).unwrap();
    assert_eq!(loader.column_names("t").unwrap(), ["id"]);
    assert!(loader.column_names("t__changes").unwrap().is_empty());
    assert!(loader.same_column("id", "ID") && !loader.same_column("id", "v"));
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

/// A repeated load of the same files makes no new version, a load of other files or over vectors does.
#[test]
fn a_repeated_load_of_a_table_makes_no_version() {
    let (dir, loader, files) = three_rows();
    let second = dir.path().join("b.parquet");
    std::fs::copy(dir.path().join("a.parquet"), &second).unwrap();
    let both = vec![files[0].clone(), format!("file://{}", second.display())];
    let version = || loader.place().unwrap().version().unwrap();
    for (uris, rows, want) in [
        (&files, 3, 1),
        (&files, 3, 1),
        (&both, 6, 2),
        (&both, 6, 2),
        (&files, 3, 3),
    ] {
        assert_eq!(
            loader.materialize("t", &[], uris, Some(rows)).unwrap(),
            rows
        );
        assert_eq!(version(), Some(want));
        assert_eq!(loader.row_count("t").unwrap(), rows);
    }
    let order = CompactOrder::Cursor(CursorKey {
        column: "none".to_string(),
        ty: TargetType::Unmapped,
    });
    let change = Merge {
        whole: None,
        changes: vec![vec![both[1].clone()]],
        pk: &["id".to_string()],
        order: &order,
        expected_rows: 3,
    };
    assert_eq!(loader.merge("t", &change).unwrap().hidden, 3);
    assert_eq!((version(), loader.row_count("t").unwrap()), (Some(4), 3));
    assert_eq!(loader.materialize("t", &[], &both, Some(6)).unwrap(), 6);
    assert_eq!((version(), loader.row_count("t").unwrap()), (Some(5), 6));
}

/// A table with no file gets its columns from the declared types.
#[test]
fn an_empty_table_has_the_declared_columns() {
    let (_dir, loader, _) = three_rows();
    let of = |name: &str, ty: IceType| TargetColumnSpec {
        column_name: name.to_string(),
        target_type: TargetType::Iceberg(ty.clone()),
        autoload_type: TargetType::Iceberg(ty),
        status: TargetStatus::Ok,
        note: None,
        cast_sql: None,
        fill: None,
        read_from: None,
    };
    let specs = [of("id", IceType::Uuid), of("raw", IceType::Binary)];
    assert_eq!(loader.materialize("t", &specs, &[], Some(0)).unwrap(), 0);
    let held = loader.place().unwrap().open().unwrap().unwrap();
    let schema = held.metadata.current_schema().unwrap();
    let columns = schema.fields.iter().map(|c| (&*c.name, spelled(&c.ty)));
    let want = [("id", "uuid".to_string()), ("raw", "binary".to_string())];
    assert_eq!(columns.collect::<Vec<_>>(), want);
}

/// The loader answers for its own table only, and refuses every question that needs SQL.
#[test]
fn a_question_that_needs_sql_is_refused() {
    let (dir, loader, files) = three_rows();
    let at = format!("file://{}", dir.path().display());
    assert_eq!(loader.fqtn("t"), at);
    assert_eq!(loader.fqtn("t__changes"), format!("{at}#t__changes"));
    assert_eq!(loader.server(), "");
    assert_eq!(loader.object_kind("t").unwrap(), ObjectKind::Absent);
    loader.materialize("t", &[], &files, None).unwrap();
    assert_eq!(loader.object_kind("t").unwrap(), ObjectKind::Table);
    assert_eq!(loader.object_kind("x").unwrap(), ObjectKind::Absent);
    assert!(loader.merges().is_some() && loader.shape().is_none() && loader.renames().is_none());
    let order = CompactOrder::Cdc(crate::config::SourceType::Mysql);
    let refused = [
        loader.append_changelog("t", &[], &[], &[], None).err(),
        loader.compact("t", &[], &[], order.clone()).err(),
        loader.flag_absent_from_buffer("t", &[], &[]).err(),
        loader.create_view("t", "").err(),
        loader.create_current_view("t", &[], &order).err(),
        loader.changes_has_prior_changes("t").err(),
        loader.column_overlap("t", &[]).err(),
        loader.adopt_as_changelog("t").err(),
        loader.check_adoption("t", &[], &[], &[]).err(),
    ];
    for error in refused {
        let code = registered_code(&error.expect("a refusal")).unwrap().id;
        assert_eq!(code, codes::INTERNAL_LOAD_INVARIANT.id);
    }
}

/// Parts of one schema give it once, and the latest part's schema is the first.
#[test]
fn the_latest_schema_of_the_parts_is_first() {
    let (dir, _, _) = three_rows();
    let ids: ArrayRef = Arc::new(Int64Array::from(vec![4]));
    let write = |name: &str, column: &str| {
        let batch = RecordBatch::try_from_iter([(column, ids.clone())]).unwrap();
        let file = std::fs::File::create(dir.path().join(name)).unwrap();
        let mut writer = ArrowWriter::try_new(file, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        format!("file://{}/{name}", dir.path().display())
    };
    let files = [write("1", "old"), write("2", "old"), write("3", "new")];
    let to = serde_json::json!({ "type": "local", "path": dir.path() });
    let store = open_store(&serde_json::from_value(to).unwrap()).unwrap();
    let parts = parts_at(&store, &files).unwrap();
    let names: Vec<_> = schemas_of(parts.iter())
        .iter()
        .map(|s| s.field(0).name().clone())
        .collect();
    assert_eq!(names, ["new", "old"]);
}
