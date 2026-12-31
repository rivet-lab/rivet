//! The two Avro files of a snapshot: the manifest, which lists data files, and the manifest list.

use anyhow::{OrCode as _, Result};
use apache_avro::{Codec, DeflateSettings, Reader, Schema, Writer};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::error::codes;

/// A manifest's Avro schema for an unpartitioned table, with the field ids the Iceberg specification gives.
const MANIFEST: &str = r#"{"type":"record","name":"manifest_entry","fields":[
{"name":"status","type":"int","field-id":0},
{"name":"snapshot_id","type":["null","long"],"default":null,"field-id":1},
{"name":"sequence_number","type":["null","long"],"default":null,"field-id":3},
{"name":"file_sequence_number","type":["null","long"],"default":null,"field-id":4},
{"name":"data_file","field-id":2,"type":{"type":"record","name":"r2","fields":[
{"name":"content","type":"int","field-id":134},
{"name":"file_path","type":"string","field-id":100},
{"name":"file_format","type":"string","field-id":101},
{"name":"partition","field-id":102,"type":{"type":"record","name":"r102","fields":[]}},
{"name":"record_count","type":"long","field-id":103},
{"name":"file_size_in_bytes","type":"long","field-id":104},
{"name":"first_row_id","type":["null","long"],"default":null,"field-id":142},
{"name":"referenced_data_file","type":["null","string"],"default":null,"field-id":143},
{"name":"content_offset","type":["null","long"],"default":null,"field-id":144},
{"name":"content_size_in_bytes","type":["null","long"],"default":null,"field-id":145}]}}]}"#;

/// The manifest list's Avro schema.
const MANIFEST_LIST: &str = r#"{"type":"record","name":"manifest_file","fields":[
{"name":"manifest_path","type":"string","field-id":500},
{"name":"manifest_length","type":"long","field-id":501},
{"name":"partition_spec_id","type":"int","field-id":502},
{"name":"content","type":"int","field-id":517},
{"name":"sequence_number","type":"long","field-id":515},
{"name":"min_sequence_number","type":"long","field-id":516},
{"name":"added_snapshot_id","type":"long","field-id":503},
{"name":"added_files_count","type":"int","field-id":504},
{"name":"existing_files_count","type":"int","field-id":505},
{"name":"deleted_files_count","type":"int","field-id":506},
{"name":"added_rows_count","type":"long","field-id":512},
{"name":"existing_rows_count","type":"long","field-id":513},
{"name":"deleted_rows_count","type":"long","field-id":514},
{"name":"first_row_id","type":["null","long"],"default":null,"field-id":520}]}"#;

/// What a manifest lists.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Content {
    Data,
    Deletes,
}

impl Content {
    /// Its number in the manifest list.
    pub(crate) fn number(self) -> i32 {
        match self {
            Content::Data => 0,
            Content::Deletes => 1,
        }
    }

    /// Its name in the manifest's header.
    fn name(self) -> &'static str {
        match self {
            Content::Data => "data",
            Content::Deletes => "deletes",
        }
    }
}

/// One file of a snapshot, a data file or a deletion vector; the sequence numbers of an added one are inherited from the manifest list.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename = "manifest_entry")]
pub(crate) struct Entry {
    pub(crate) status: i32,
    pub(crate) snapshot_id: Option<i64>,
    pub(crate) sequence_number: Option<i64>,
    pub(crate) file_sequence_number: Option<i64>,
    pub(crate) data_file: EntryFile,
}

/// The file of an [`Entry`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename = "r2")]
pub(crate) struct EntryFile {
    pub(crate) content: i32,
    pub(crate) file_path: String,
    pub(crate) file_format: String,
    pub(crate) partition: NoPartition,
    pub(crate) record_count: i64,
    pub(crate) file_size_in_bytes: i64,
    /// The id of the file's first row; NULL until a reader derives it from the manifest's.
    #[serde(default)]
    pub(crate) first_row_id: Option<i64>,
    /// The data file whose rows a deletion vector names.
    #[serde(default)]
    pub(crate) referenced_data_file: Option<String>,
    #[serde(default)]
    pub(crate) content_offset: Option<i64>,
    #[serde(default)]
    pub(crate) content_size_in_bytes: Option<i64>,
}

/// The partition value of an unpartitioned table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename = "r102")]
pub(crate) struct NoPartition {}

/// One manifest of a snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename = "manifest_file")]
pub(crate) struct ManifestFile {
    pub(crate) manifest_path: String,
    pub(crate) manifest_length: i64,
    pub(crate) partition_spec_id: i32,
    pub(crate) content: i32,
    pub(crate) sequence_number: i64,
    pub(crate) min_sequence_number: i64,
    pub(crate) added_snapshot_id: i64,
    pub(crate) added_files_count: i32,
    pub(crate) existing_files_count: i32,
    pub(crate) deleted_files_count: i32,
    pub(crate) added_rows_count: i64,
    pub(crate) existing_rows_count: i64,
    pub(crate) deleted_rows_count: i64,
    /// The id of the first row the manifest adds.
    #[serde(default)]
    pub(crate) first_row_id: Option<i64>,
}

/// `records` as an Avro file of `schema` with `notes` in its header.
fn file_of<T: Serialize>(schema: &str, notes: &[(&str, &str)], records: &[T]) -> Result<Vec<u8>> {
    let write = || {
        let schema = Schema::parse_str(schema)?;
        let codec = Codec::Deflate(DeflateSettings::default());
        let mut writer = Writer::with_codec(&schema, Vec::new(), codec)?;
        for (key, value) in notes {
            writer.add_user_metadata((*key).to_string(), value)?;
        }
        for record in records {
            writer.append_ser(record)?;
        }
        writer.into_inner()
    };
    write().or_code(&codes::RUN_PART_NOT_WRITTEN)
}

/// The records of the Avro file `bytes`.
fn records_of<T: DeserializeOwned>(bytes: &[u8]) -> Result<Vec<T>> {
    Reader::new(bytes)
        .and_then(|r| r.into_deser_iter::<T>().collect())
        .or_code(&codes::LOAD_MANIFEST_INCONSISTENT)
}

/// The manifest file of `entries`, under the table schema `schema`.
pub(crate) fn manifest(
    content: Content,
    entries: &[Entry],
    schema: &str,
    schema_id: i32,
) -> Result<Vec<u8>> {
    let id = schema_id.to_string();
    let notes = [
        ("schema", schema),
        ("schema-id", &id),
        ("partition-spec", "[]"),
        ("partition-spec-id", "0"),
        ("format-version", "3"),
        ("content", content.name()),
    ];
    file_of(MANIFEST, &notes, entries)
}

/// The manifest list of the snapshot `snapshot_id`.
pub(crate) fn manifest_list(
    manifests: &[ManifestFile],
    snapshot_id: i64,
    parent: Option<i64>,
    sequence: i64,
) -> Result<Vec<u8>> {
    let (id, sequence) = (snapshot_id.to_string(), sequence.to_string());
    let parent = parent.map_or_else(|| "null".to_string(), |p| p.to_string());
    let notes = [
        ("snapshot-id", id.as_str()),
        ("parent-snapshot-id", &parent),
        ("sequence-number", &sequence),
        ("format-version", "3"),
    ];
    file_of(MANIFEST_LIST, &notes, manifests)
}

/// The manifests a snapshot's list names.
pub(crate) fn read_manifest_list(bytes: &[u8]) -> Result<Vec<ManifestFile>> {
    records_of(bytes)
}

/// The entries of a manifest.
pub(crate) fn read_manifest(bytes: &[u8]) -> Result<Vec<Entry>> {
    records_of(bytes)
}
