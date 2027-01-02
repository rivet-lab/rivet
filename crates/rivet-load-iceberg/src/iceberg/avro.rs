//! The two Avro files of a snapshot: the manifest, which lists data files, and the manifest list.

use anyhow::Result;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

mod container;

/// A manifest's Avro schema, `PARTITION` standing for the partition record's fields, with the field ids the Iceberg specification gives.
const MANIFEST: &str = r#"{"type":"record","name":"manifest_entry","fields":[
{"name":"status","type":"int","field-id":0},
{"name":"snapshot_id","type":["null","long"],"default":null,"field-id":1},
{"name":"sequence_number","type":["null","long"],"default":null,"field-id":3},
{"name":"file_sequence_number","type":["null","long"],"default":null,"field-id":4},
{"name":"data_file","field-id":2,"type":{"type":"record","name":"r2","fields":[
{"name":"content","type":"int","field-id":134},
{"name":"file_path","type":"string","field-id":100},
{"name":"file_format","type":"string","field-id":101},
{"name":"partition","field-id":102,"type":{"type":"record","name":"r102","fields":[PARTITION]}},
{"name":"record_count","type":"long","field-id":103},
{"name":"file_size_in_bytes","type":"long","field-id":104},
{"name":"value_counts","type":["null",{"type":"array","logicalType":"map","items":{"type":"record","name":"k119_v120","fields":[
{"name":"key","type":"int","field-id":119},{"name":"value","type":"long","field-id":120}]}}],"default":null,"field-id":109},
{"name":"null_value_counts","type":["null",{"type":"array","logicalType":"map","items":{"type":"record","name":"k121_v122","fields":[
{"name":"key","type":"int","field-id":121},{"name":"value","type":"long","field-id":122}]}}],"default":null,"field-id":110},
{"name":"lower_bounds","type":["null",{"type":"array","logicalType":"map","items":{"type":"record","name":"k126_v127","fields":[
{"name":"key","type":"int","field-id":126},{"name":"value","type":"bytes","field-id":127}]}}],"default":null,"field-id":125},
{"name":"upper_bounds","type":["null",{"type":"array","logicalType":"map","items":{"type":"record","name":"k129_v130","fields":[
{"name":"key","type":"int","field-id":129},{"name":"value","type":"bytes","field-id":130}]}}],"default":null,"field-id":128},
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
{"name":"partitions","type":["null",{"type":"array","element-id":508,"items":{"type":"record","name":"r508","fields":[
{"name":"contains_null","type":"boolean","field-id":509},
{"name":"contains_nan","type":["null","boolean"],"default":null,"field-id":518},
{"name":"lower_bound","type":["null","bytes"],"default":null,"field-id":510},
{"name":"upper_bound","type":["null","bytes"],"default":null,"field-id":511}]}}],"default":null,"field-id":507},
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
pub(crate) struct Entry {
    pub(crate) status: i32,
    pub(crate) snapshot_id: Option<i64>,
    pub(crate) sequence_number: Option<i64>,
    pub(crate) file_sequence_number: Option<i64>,
    /// The partition spec of the manifest that lists the file.
    #[serde(skip)]
    pub(crate) spec_id: i32,
    pub(crate) data_file: EntryFile,
}

/// The file of an [`Entry`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct EntryFile {
    pub(crate) content: i32,
    pub(crate) file_path: String,
    pub(crate) file_format: String,
    /// The partition record, empty in an unpartitioned table.
    pub(crate) partition: Map<String, Value>,
    pub(crate) record_count: i64,
    pub(crate) file_size_in_bytes: i64,
    #[serde(default)]
    pub(crate) value_counts: Option<Vec<ColumnCount>>,
    #[serde(default)]
    pub(crate) null_value_counts: Option<Vec<ColumnCount>>,
    #[serde(default)]
    pub(crate) lower_bounds: Option<Vec<ColumnBound>>,
    #[serde(default)]
    pub(crate) upper_bounds: Option<Vec<ColumnBound>>,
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

/// How many values a column of a file has, or how many of them are NULL.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ColumnCount {
    pub(crate) key: i32,
    pub(crate) value: i64,
}

/// The lowest or the highest value of the column `key`; each character of `value` is one byte of Iceberg's single-value form.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ColumnBound {
    pub(crate) key: i32,
    pub(crate) value: String,
}

/// What a manifest's files hold of the partition field.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct FieldSummary {
    pub(crate) contains_null: bool,
    pub(crate) lower_bound: Option<String>,
    pub(crate) upper_bound: Option<String>,
}

/// `v` as the bytes of an Iceberg value, each one a character; `short` for a type of 32 bits.
pub(crate) fn value_bytes(v: i64, short: bool) -> String {
    let bytes = v.to_le_bytes();
    let n = if short { 4 } else { 8 };
    bytes.iter().take(n).map(|b| char::from(*b)).collect()
}

/// One manifest of a snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ManifestFile {
    pub(crate) manifest_path: String,
    pub(crate) manifest_length: i64,
    pub(crate) partition_spec_id: i32,
    pub(crate) content: i32,
    pub(crate) sequence_number: i64,
    pub(crate) min_sequence_number: i64,
    pub(crate) added_snapshot_id: i64,
    #[serde(flatten)]
    pub(crate) counts: ManifestCounts,
    #[serde(default)]
    pub(crate) partitions: Option<Vec<FieldSummary>>,
    /// The id of the first row the manifest adds.
    #[serde(default)]
    pub(crate) first_row_id: Option<i64>,
}

/// What a manifest holds, by the status of its entries.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ManifestCounts {
    pub(crate) added_files_count: i32,
    pub(crate) existing_files_count: i32,
    pub(crate) deleted_files_count: i32,
    pub(crate) added_rows_count: i64,
    pub(crate) existing_rows_count: i64,
    pub(crate) deleted_rows_count: i64,
}

/// The manifest file of `entries`, under the table schema `schema` of the id `schema_id` and the partition spec `spec`, whose record has the Avro fields `record`.
pub(crate) fn manifest(
    content: Content,
    entries: &[Entry],
    (schema, schema_id): (&str, i32),
    (spec, fields, record): (i32, &[Value], &[Value]),
) -> Result<Vec<u8>> {
    let (id, spec) = (schema_id.to_string(), spec.to_string());
    let fields = json!(fields).to_string();
    let notes = [
        ("schema", schema),
        ("schema-id", &id),
        ("partition-spec", &fields),
        ("partition-spec-id", &spec),
        ("format-version", "3"),
        ("content", content.name()),
    ];
    let record = record.iter().map(Value::to_string).collect::<Vec<_>>();
    let own = MANIFEST.replace("PARTITION", &record.join(","));
    container::write(&own, &notes, entries)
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
    container::write(MANIFEST_LIST, &notes, manifests)
}

/// The manifests a snapshot's list names.
pub(crate) fn read_manifest_list(bytes: &[u8]) -> Result<Vec<ManifestFile>> {
    container::read(bytes)
}

/// The entries of a manifest.
pub(crate) fn read_manifest(bytes: &[u8]) -> Result<Vec<Entry>> {
    container::read(bytes)
}
