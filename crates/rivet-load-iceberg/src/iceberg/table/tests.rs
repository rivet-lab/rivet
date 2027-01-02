//! What a directory says of the table in it, and which entries of another writer are refused.

use crate::error::{Result, codes, registered_code};
use crate::iceberg::avro::{Entry, EntryFile};
use crate::iceberg::table::{Place, version_in};
use crate::load::{GcsStore, open_store};

/// A store over the directory `dir`, and its address.
fn store_of(dir: &tempfile::TempDir) -> (GcsStore, String) {
    let to = serde_json::json!({ "type": "local", "path": dir.path() });
    let to = serde_json::from_value(to).unwrap();
    let at = format!("file://{}", dir.path().display());
    (open_store(&to).unwrap(), at)
}

/// An entry of `content` in `format`, over another file when `over`.
fn entry(content: i32, format: &str, over: bool) -> Entry {
    Entry {
        status: 1,
        snapshot_id: None,
        sequence_number: None,
        file_sequence_number: None,
        spec_id: 0,
        data_file: EntryFile {
            content,
            file_path: "file:///t/a".to_string(),
            file_format: format.to_string(),
            partition: Default::default(),
            record_count: 1,
            file_size_in_bytes: 1,
            value_counts: None,
            null_value_counts: None,
            lower_bounds: None,
            upper_bounds: None,
            first_row_id: None,
            referenced_data_file: over.then(|| "file:///t/b".to_string()),
            content_offset: None,
            content_size_in_bytes: None,
        },
    }
}

/// The version is the number in the file's name, and no other file has one.
#[test]
fn a_version_is_read_from_the_name() {
    assert_eq!(version_in("v12.metadata.json"), Some(12));
    for other in ["12.metadata.json", "v12.json", "vx.metadata.json"] {
        assert_eq!(version_in(other), None, "{other}");
    }
}

/// Parquet data and Puffin vectors are read; other files and other deletes are refused, not skipped.
#[test]
fn a_file_rivet_cannot_read_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (store, at) = store_of(&dir);
    let place = Place {
        store: &store,
        location: &at,
    };
    let sorted = |e| -> Result<(usize, usize)> {
        let (mut files, mut vectors) = (Vec::new(), Vec::new());
        place.sort_in((&mut files, &mut vectors), e)?;
        Ok((files.len(), vectors.len()))
    };
    assert_eq!(sorted(entry(0, "parquet", false)).unwrap(), (1, 0));
    assert_eq!(sorted(entry(1, "PUFFIN", true)).unwrap(), (0, 1));
    for bad in [
        entry(0, "ORC", false),
        entry(1, "PARQUET", true),
        entry(1, "PUFFIN", false),
        entry(2, "PARQUET", false),
    ] {
        let refused = sorted(bad.clone()).unwrap_err();
        let code = registered_code(&refused).unwrap().id;
        assert_eq!(code, codes::LOAD_TARGET_OBJECT_CONFLICT.id, "{bad:?}");
    }
    let nowhere = place.hidden(&entry(1, "PUFFIN", true)).unwrap_err();
    let code = registered_code(&nowhere).unwrap().id;
    assert_eq!(code, codes::LOAD_MANIFEST_INCONSISTENT.id);
}

/// The hint names the version, is corrected when it names another, and is left alone when it is right.
#[test]
fn the_hint_names_the_version() {
    let dir = tempfile::tempdir().unwrap();
    let (store, at) = store_of(&dir);
    let place = Place {
        store: &store,
        location: &at,
    };
    let hint = dir.path().join("metadata/version-hint.text");
    for version in [1, 2] {
        place.point_at(version).unwrap();
        assert_eq!(std::fs::read_to_string(&hint).unwrap(), version.to_string());
    }
    let long_ago = std::time::SystemTime::UNIX_EPOCH;
    let file = std::fs::File::options().write(true).open(&hint).unwrap();
    file.set_modified(long_ago).unwrap();
    place.point_at(2).unwrap();
    assert_eq!(
        std::fs::metadata(&hint).unwrap().modified().unwrap(),
        long_ago
    );
}
