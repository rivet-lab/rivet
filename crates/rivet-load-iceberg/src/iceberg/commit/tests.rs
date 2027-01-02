//! Commits read back through their own Avro and JSON files.

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema as ArrowSchema, TimeUnit};

use crate::error::{Result, codes, registered_code};
use crate::iceberg::avro::{Content, Entry, manifest, read_manifest, read_manifest_list};
use crate::iceberg::commit::{Change, Commit, DataFile, How, Previous, Stamp, commit};
use crate::iceberg::metadata::TableMetadata;
use crate::iceberg::vector::Mask;

const AT: &str = "file:///t";

/// An Arrow schema of `columns`.
fn files_of(columns: &[(&str, DataType)]) -> ArrowSchema {
    let fields: Vec<Field> = columns
        .iter()
        .map(|(name, ty)| Field::new(*name, ty.clone(), true))
        .collect();
    ArrowSchema::new(fields)
}

/// One data file of `rows` rows.
fn file(name: &str, rows: i64) -> DataFile {
    DataFile {
        path: format!("{AT}/{name}.parquet"),
        rows,
        bytes: 10,
        partition: Default::default(),
        bounds: Vec::new(),
    }
}

/// Commit `files` on top of `on`, as snapshot `n`.
fn put(
    on: Option<&Commit>,
    how: How,
    schema: &ArrowSchema,
    files: &[DataFile],
    n: i64,
) -> Result<Commit> {
    let uuid = format!("u{n}");
    let stamp = Stamp {
        now_ms: n,
        snapshot_id: n,
        uuid: &uuid,
    };
    let previous = on.map(|c| Previous {
        version: c.version,
        metadata: &c.table,
        manifest_list: c.before.last().map(|(_, body)| body.as_slice()),
    });
    let change = Change {
        held: &[],
        layout: None,
        how,
        schemas: std::slice::from_ref(schema),
        files,
        masks: &[],
        vectors: &[],
    };
    commit(AT, previous, &change, &stamp)
}

/// The added row counts of the manifests the current snapshot lists.
fn listed_rows(c: &Commit) -> Vec<i64> {
    let (_, list) = c.before.last().unwrap();
    let manifests = read_manifest_list(list).unwrap();
    manifests
        .iter()
        .map(|m| m.counts.added_rows_count)
        .collect()
}

/// `(name, id, type)` of the current schema, the type as JSON.
fn columns(c: &Commit) -> Vec<(String, i32, String)> {
    let schema = c.table.current_schema().unwrap();
    let spell = |ty| serde_json::to_string(ty).unwrap();
    schema
        .fields
        .iter()
        .map(|f| (f.name.clone(), f.id, spell(&f.ty)))
        .collect()
}

/// The code `result` failed with.
fn code_of<T>(result: Result<T>) -> &'static str {
    registered_code(&result.err().unwrap()).unwrap().id
}

/// An append keeps the rows of the snapshot before it, a replace drops them, and an empty replace leaves none.
#[test]
fn an_append_keeps_the_held_rows_and_a_replace_drops_them() {
    let schema = files_of(&[("id", DataType::Int64)]);
    let first = put(None, How::Replace, &schema, &[file("a", 2)], 1).unwrap();
    let second = put(Some(&first), How::Append, &schema, &[file("b", 3)], 2).unwrap();
    let third = put(Some(&second), How::Replace, &schema, &[file("c", 5)], 3).unwrap();
    let empty = put(Some(&third), How::Replace, &schema, &[], 4).unwrap();
    let read = [&first, &second, &third, &empty].map(listed_rows);
    assert_eq!(read, [vec![2], vec![3, 2], vec![5], vec![]]);
    let operation = |c: &Commit| c.table.current_snapshot().unwrap().summary["operation"].clone();
    assert_eq!(
        [&first, &second, &third].map(operation),
        ["append", "append", "overwrite"]
    );
    assert_eq!(empty.metadata.0, "metadata/v4.metadata.json");
    assert_eq!(empty.table.history.snapshots.len(), 4);
    assert_eq!(empty.table.history.last_sequence_number, 4);
}

/// The manifest names each file with its rows and size, and leaves the sequence number to the list.
#[test]
fn the_manifest_names_the_files() {
    let schema = files_of(&[("id", DataType::Int64)]);
    let c = put(None, How::Append, &schema, &[file("a", 2), file("b", 0)], 7).unwrap();
    let entries = read_manifest(&c.before[0].1).unwrap();
    let read: Vec<_> = entries
        .iter()
        .map(|e| (e.data_file.file_path.as_str(), e.data_file.record_count))
        .collect();
    assert_eq!(
        read,
        [("file:///t/a.parquet", 2), ("file:///t/b.parquet", 0)]
    );
    assert!(entries.iter().all(|e| e.sequence_number.is_none()));
    let listed = &read_manifest_list(&c.before[1].1).unwrap()[0];
    assert_eq!(listed.manifest_path, format!("{AT}/{}", c.before[0].0));
    assert_eq!(
        usize::try_from(listed.manifest_length).unwrap(),
        c.before[0].1.len()
    );
}

/// A column keeps its id for life, a dropped name's id is not given out again, and an append keeps the columns new files lack.
#[test]
fn a_column_keeps_its_id() {
    let item = Arc::new(Field::new("item", DataType::Int32, true));
    let first = files_of(&[("a", DataType::Int32), ("l", DataType::List(item))]);
    let second = files_of(&[("b", DataType::Utf8), ("a", DataType::Int64)]);
    let c1 = put(None, How::Append, &first, &[file("1", 1)], 1).unwrap();
    let list = r#"{"type":"list","element-id":3,"element-required":false,"element":"int"}"#;
    let row = |name: &str, id: i32, ty: &str| (name.to_string(), id, ty.to_string());
    assert_eq!(columns(&c1), [row("a", 1, "\"int\""), row("l", 2, list)]);
    let c2 = put(Some(&c1), How::Append, &second, &[file("2", 1)], 2).unwrap();
    let both = [
        row("b", 4, "\"string\""),
        row("a", 1, "\"long\""),
        row("l", 2, list),
    ];
    assert_eq!(columns(&c2), both);
    let c3 = put(Some(&c2), How::Replace, &second, &[file("3", 1)], 3).unwrap();
    assert_eq!(columns(&c3), both[..2]);
    assert_eq!(c3.table.schema.last_column_id, 4);
    assert_eq!(c3.table.schema.schemas.len(), 3);
    let mapping = &c1.table.properties["schema.name-mapping.default"];
    assert_eq!(
        mapping,
        r#"[{"field-id":1,"names":["a"]},{"field-id":2,"names":["l"],"fields":[{"field-id":3,"names":["element","item"]}]},{"field-id":2147483401,"names":["__op"]},{"field-id":2147483402,"names":["__pos"]},{"field-id":2147483403,"names":["__seq"]}]"#
    );
}

/// A column named in another letter case is the same column: it keeps its id and takes the newest name, and the mapping lists every spelling the files hold.
#[test]
fn a_column_named_in_another_case_is_the_same_column() {
    let named = |name| files_of(&[("id", DataType::Int64), (name, DataType::Utf8)]);
    let c1 = put(None, How::Append, &named("c"), &[file("1", 1)], 1).unwrap();
    let c2 = put(Some(&c1), How::Append, &named("C"), &[file("2", 1)], 2).unwrap();
    let names = |c: &Commit| columns(c).into_iter().map(|(n, id, _)| (n, id));
    let told: Vec<_> = names(&c2).collect();
    assert_eq!(told, [("id".to_string(), 1), ("C".to_string(), 2)]);
    let mapping = &c2.table.properties["schema.name-mapping.default"];
    assert!(
        mapping.contains(r#"{"field-id":2,"names":["C","c"]}"#),
        "{mapping}"
    );
    let other = files_of(&[("id", DataType::Int64)]);
    let c3 = put(Some(&c2), How::Append, &other, &[file("3", 1)], 3).unwrap();
    assert_eq!(names(&c3).count(), 2, "a column the new files lack stays");
    let mapping = &c3.table.properties["schema.name-mapping.default"];
    assert!(mapping.contains(r#""names":["C","c"]"#), "{mapping}");
}

/// An append that would make a column unreadable is refused; a replace takes the new type.
#[test]
fn a_type_iceberg_cannot_promote_is_refused_on_append_only() {
    let decimal = |p, s| files_of(&[("n", DataType::Decimal128(p, s))]);
    let c1 = put(None, How::Append, &decimal(10, 2), &[file("1", 1)], 1).unwrap();
    let wider = put(Some(&c1), How::Append, &decimal(12, 2), &[file("2", 1)], 2).unwrap();
    assert_eq!(columns(&wider)[0].2, "\"decimal(12, 2)\"");
    let back = put(
        Some(&wider),
        How::Append,
        &decimal(10, 2),
        &[file("3", 1)],
        3,
    )
    .unwrap();
    assert_eq!(columns(&back)[0].2, "\"decimal(12, 2)\"");
    let scale = put(Some(&c1), How::Append, &decimal(10, 3), &[file("2", 1)], 2);
    assert_eq!(code_of(scale), codes::LOAD_COLUMN_TYPE_UNSUPPORTED.id);
    put(Some(&c1), How::Replace, &decimal(10, 3), &[file("2", 1)], 2).unwrap();
}

/// A type with no Iceberg v3 form is refused by name, before anything is written.
#[test]
fn a_type_without_an_iceberg_form_is_refused() {
    let millis = DataType::Timestamp(TimeUnit::Millisecond, None);
    for ty in [DataType::UInt64, DataType::UInt32, millis] {
        let refused = put(None, How::Append, &files_of(&[("c", ty)]), &[], 1);
        assert_eq!(code_of(refused), codes::LOAD_COLUMN_TYPE_UNSUPPORTED.id);
    }
}

/// An append over a table whose manifest list is not at hand is refused, since it would drop the held rows.
#[test]
fn an_append_without_the_held_manifest_list_is_refused() {
    let schema = files_of(&[("id", DataType::Int64)]);
    let mut c = put(None, How::Append, &schema, &[file("a", 2)], 1).unwrap();
    c.before.clear();
    let refused = put(Some(&c), How::Append, &schema, &[file("b", 1)], 2);
    assert_eq!(code_of(refused), codes::LOAD_MANIFEST_INCONSISTENT.id);
}

/// A table of another format version or with a partitioning rivet does not know is refused.
#[test]
fn a_table_rivet_would_misread_is_refused() {
    let schema = files_of(&[("id", DataType::Int64)]);
    let made = put(None, How::Append, &schema, &[file("a", 2)], 1).unwrap();
    let change: [fn(&mut TableMetadata); 2] =
        [|t| t.format_version = 2, |t| t.layout.default_spec_id = 1];
    for change in change {
        let mut c = made.clone();
        change(&mut c.table);
        let refused = put(Some(&c), How::Replace, &schema, &[], 2);
        assert_eq!(code_of(refused), codes::LOAD_TARGET_OBJECT_CONFLICT.id);
    }
}

/// What another writer put into the metadata survives rivet's commit.
#[test]
fn a_field_rivet_does_not_know_survives() {
    let schema = files_of(&[("id", DataType::Int64)]);
    let mut c = put(None, How::Append, &schema, &[file("a", 2)], 1).unwrap();
    let note = serde_json::json!([{"snapshot-id": 1}]);
    c.table.rest.insert("statistics".into(), note.clone());
    let next = put(Some(&c), How::Append, &schema, &[file("b", 1)], 2).unwrap();
    let read: serde_json::Value = serde_json::from_slice(&next.metadata.1).unwrap();
    assert_eq!(read["statistics"], note);
}

/// Every snapshot numbers its rows after the ones before it, and a kept manifest keeps its number.
#[test]
fn row_ids_go_on_from_the_snapshot_before() {
    let schema = files_of(&[("id", DataType::Int64)]);
    let c1 = put(None, How::Append, &schema, &[file("a", 2)], 1).unwrap();
    let c2 = put(Some(&c1), How::Append, &schema, &[file("b", 3)], 2).unwrap();
    let c3 = put(Some(&c2), How::Replace, &schema, &[file("c", 4)], 3).unwrap();
    let given = |c: &Commit| {
        let s = c.table.current_snapshot().unwrap();
        (s.first_row_id, s.added_rows, c.table.history.next_row_id)
    };
    assert_eq!(
        [&c1, &c2, &c3].map(given),
        [(0, 2, 2), (2, 3, 5), (5, 4, 9)]
    );
    let listed = |c: &Commit| -> Vec<_> {
        let manifests = read_manifest_list(&c.before.last().unwrap().1).unwrap();
        manifests.iter().map(|m| m.first_row_id).collect()
    };
    assert_eq!(listed(&c2), [Some(2), Some(0)]);
    assert_eq!(listed(&c3), [Some(5)]);
}

/// A nanosecond timestamp keeps its unit.
#[test]
fn a_nanosecond_timestamp_keeps_its_unit() {
    let ty = |tz: Option<&str>| DataType::Timestamp(TimeUnit::Nanosecond, tz.map(Into::into));
    let schema = files_of(&[("a", ty(None)), ("b", ty(Some("UTC")))]);
    let c = put(None, How::Append, &schema, &[file("a", 2)], 1).unwrap();
    let types: Vec<String> = columns(&c).into_iter().map(|(_, _, ty)| ty).collect();
    assert_eq!(types, ["\"timestamp_ns\"", "\"timestamptz_ns\""]);
}

/// Each vector of a commit has a file of its own, since DuckDB 1.5.5 misreads the second one of a shared file.
#[test]
fn each_vector_has_its_own_file() {
    let schema = files_of(&[("id", DataType::Int64)]);
    let mask = |name: &str| Mask {
        data_file: name.to_string(),
        rows: [0].into_iter().collect(),
    };
    let change = Change {
        held: &[],
        layout: None,
        how: How::Append,
        schemas: std::slice::from_ref(&schema),
        files: &[file("a", 2), file("b", 2)],
        masks: &[mask("a"), mask("b")],
        vectors: &[],
    };
    let stamp = Stamp {
        now_ms: 1,
        snapshot_id: 1,
        uuid: "u",
    };
    let made = commit(AT, None, &change, &stamp).unwrap();
    let names = made.before.iter().map(|(name, _)| name.as_str());
    let vectors: Vec<_> = names.filter(|n| n.ends_with(".puffin")).collect();
    assert_eq!(vectors, ["metadata/u-dv0.puffin", "metadata/u-dv1.puffin"]);
}

/// A manifest says in its header and in the list whether it names data or deletes.
#[test]
fn a_manifest_says_what_it_names() {
    for (content, number, name) in [(Content::Data, 0, "data"), (Content::Deletes, 1, "deletes")] {
        assert_eq!(content.number(), number);
        let bytes = manifest(content, &[], ("{}", 0), (0, &[], &[])).unwrap();
        let mut header = vec![14];
        header.extend_from_slice(b"content");
        header.push(u8::try_from(name.len() * 2).unwrap());
        header.extend_from_slice(name.as_bytes());
        assert!(bytes.windows(header.len()).any(|w| w == header), "{name}");
    }
}

/// A current snapshot that is not among the snapshots is refused, and a table that has none yet is appended to.
#[test]
fn a_missing_current_snapshot_is_refused() {
    let schema = files_of(&[("id", DataType::Int64)]);
    let mut c = put(None, How::Append, &schema, &[file("a", 2)], 1).unwrap();
    c.table.history.snapshots.clear();
    let refused = put(Some(&c), How::Append, &schema, &[file("b", 1)], 2);
    assert_eq!(code_of(refused), codes::LOAD_MANIFEST_INCONSISTENT.id);
    c.table.history.current_snapshot_id = None;
    let next = put(Some(&c), How::Append, &schema, &[file("b", 1)], 2).unwrap();
    assert_eq!(listed_rows(&next), [1]);
}

/// A manifest that keeps vectors states the oldest sequence number among them, not that of one it takes out.
#[test]
fn a_manifest_states_its_oldest_kept_sequence_number() {
    let schema = files_of(&[("id", DataType::Int64)]);
    let commit_masks = |on: Option<&Commit>, held: &[Entry], names: &[&str], n| {
        let masks: Vec<_> = names
            .iter()
            .map(|name| Mask {
                data_file: name.to_string(),
                rows: [0].into_iter().collect(),
            })
            .collect();
        let previous = on.map(|c| Previous {
            version: c.version,
            metadata: &c.table,
            manifest_list: c.before.last().map(|(_, body)| body.as_slice()),
        });
        let change = Change {
            held: &[],
            layout: None,
            how: How::Append,
            schemas: std::slice::from_ref(&schema),
            files: &[],
            masks: &masks,
            vectors: held,
        };
        let stamp = Stamp {
            now_ms: n,
            snapshot_id: n,
            uuid: "u",
        };
        commit(AT, previous, &change, &stamp).unwrap()
    };
    let first = commit_masks(None, &[], &["a", "b", "c"], 1);
    let vectors = first
        .before
        .iter()
        .find(|(name, _)| name.ends_with("-m1.avro"));
    let mut held = read_manifest(&vectors.unwrap().1).unwrap();
    for (entry, sequence) in held.iter_mut().zip([1, 3, 2]) {
        entry.sequence_number = Some(sequence);
        entry.file_sequence_number = Some(sequence);
    }
    let next = commit_masks(Some(&first), &held, &["a"], 4);
    let listed = read_manifest_list(&next.before.last().unwrap().1).unwrap();
    let oldest: Vec<_> = listed
        .iter()
        .filter(|m| m.content == Content::Deletes.number())
        .map(|m| (m.min_sequence_number, m.counts.existing_files_count))
        .collect();
    assert_eq!(oldest, [(2, 2)]);
}
