//! One commit to an Iceberg table: the files a new snapshot consists of, the metadata file last.

use std::collections::BTreeMap;

use anyhow::{OrCode as _, Result};
use arrow::datatypes::Schema as ArrowSchema;
use serde_json::{Map, json};

use crate::avro::{Entry, EntryFile, ManifestFile, NoPartition, manifest, manifest_list};
use crate::error::codes;
use crate::metadata::{Snapshot, TableMetadata};
use crate::schema::{Column, Ids, Schema, StructKind, columns_of, name_mapping};

/// The table property that gives files without field ids the ids of their columns.
const NAME_MAPPING: &str = "schema.name-mapping.default";

/// The entry status of a file its snapshot added.
const ADDED: i32 = 1;

/// The table format version rivet writes.
const FORMAT: i32 = 3;

/// The highest partition field id of a table without partitions.
const NO_PARTITION_FIELD: i32 = 999;

/// What happens to the rows the table holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum How {
    /// The new files join them.
    Append,
    /// The new files take their place.
    Replace,
}

/// A Parquet file as the table's metadata names it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DataFile {
    pub path: String,
    pub rows: i64,
    pub bytes: i64,
}

/// The table before the commit: its version number, its metadata and the manifest list of its current snapshot.
#[derive(Debug, Clone, Copy)]
pub struct Previous<'a> {
    pub version: u64,
    pub metadata: &'a TableMetadata,
    pub manifest_list: Option<&'a [u8]>,
}

/// What a commit takes from the clock and from chance; `snapshot_id` is positive and `uuid` is a random UUID's text.
#[derive(Debug, Clone, Copy)]
pub struct Stamp<'a> {
    pub now_ms: i64,
    pub snapshot_id: i64,
    pub uuid: &'a str,
}

/// The files of a commit under the table's location; the table changes when `metadata` is written, after `before`.
#[derive(Debug, Clone, PartialEq)]
pub struct Commit {
    pub before: Vec<(String, Vec<u8>)>,
    pub metadata: (String, Vec<u8>),
    /// The version `metadata` is.
    pub version: u64,
    pub table: TableMetadata,
}

/// `n`, or the refusal of a count of `what` that does not fit its number.
fn fits<T>(n: Option<T>, what: &str) -> Result<T> {
    match n {
        Some(n) => Ok(n),
        None => rivet_bail!(
            codes::LOAD_MANIFEST_INCONSISTENT,
            "the {what} of the Iceberg table is past the highest number its field holds"
        ),
    }
}

/// A table at `location` that holds nothing yet.
fn empty_table(location: &str, stamp: &Stamp<'_>) -> TableMetadata {
    TableMetadata {
        format_version: FORMAT,
        table_uuid: stamp.uuid.to_string(),
        location: location.to_string(),
        last_sequence_number: 0,
        last_updated_ms: stamp.now_ms,
        last_column_id: 0,
        schemas: Vec::new(),
        current_schema_id: 0,
        partition_specs: vec![json!({"spec-id": 0, "fields": []})],
        default_spec_id: 0,
        last_partition_id: NO_PARTITION_FIELD,
        next_row_id: 0,
        sort_orders: vec![json!({"order-id": 0, "fields": []})],
        default_sort_order_id: 0,
        properties: BTreeMap::new(),
        current_snapshot_id: None,
        refs: BTreeMap::new(),
        snapshots: Vec::new(),
        snapshot_log: Vec::new(),
        rest: Map::new(),
    }
}

/// Refuse a table rivet's commit would misread: another format version, or partitions.
fn refuse_foreign_shape(table: &TableMetadata) -> Result<()> {
    if table.format_version != FORMAT {
        rivet_bail!(
            codes::LOAD_TARGET_OBJECT_CONFLICT,
            "the Iceberg table at `{}` has format version {}, and rivet writes version {FORMAT}",
            table.location,
            table.format_version
        );
    }
    if table.default_spec_id != 0 || table.last_partition_id != NO_PARTITION_FIELD {
        rivet_bail!(
            codes::LOAD_TARGET_OBJECT_CONFLICT,
            "the Iceberg table at `{}` is partitioned, and rivet writes unpartitioned ones",
            table.location
        );
    }
    Ok(())
}

/// Make the columns of the new files the table's current schema, a new one when they differ from it.
fn adopt_schema(table: &mut TableMetadata, files: &ArrowSchema, how: How) -> Result<Schema> {
    let held: Vec<Column> = table
        .current_schema()
        .map(|s| s.fields.clone())
        .unwrap_or_default();
    let mut ids = Ids {
        last: table.last_column_id,
    };
    let fields = columns_of(files, &held, how == How::Append, &mut ids)?;
    table.last_column_id = ids.last;
    let mapping = name_mapping(&fields).or_code(&codes::RUN_PART_NOT_WRITTEN)?;
    table.properties.insert(NAME_MAPPING.to_string(), mapping);
    if let Some(same) = table.schemas.iter().find(|s| s.fields == fields) {
        table.current_schema_id = same.schema_id;
        return Ok(same.clone());
    }
    let schema_id = match table.schemas.iter().map(|s| s.schema_id).max() {
        Some(id) => fits(id.checked_add(1), "schema id")?,
        None => 0,
    };
    let schema = Schema {
        kind: StructKind::Struct,
        schema_id,
        fields,
    };
    table.schemas.push(schema.clone());
    table.current_schema_id = schema_id;
    Ok(schema)
}

/// The sum of `counts`.
fn total(counts: impl IntoIterator<Item = i64>, what: &str) -> Result<i64> {
    let sum = counts
        .into_iter()
        .try_fold(0_i64, |sum, n| sum.checked_add(n));
    fits(sum, what)
}

/// The manifest entries of the files the snapshot adds.
fn entries_of(files: &[DataFile], snapshot_id: i64) -> Vec<Entry> {
    let entry = |f: &DataFile| Entry {
        status: ADDED,
        snapshot_id: Some(snapshot_id),
        sequence_number: None,
        file_sequence_number: None,
        data_file: EntryFile {
            content: 0,
            file_path: f.path.clone(),
            file_format: "PARQUET".to_string(),
            partition: NoPartition {},
            record_count: f.rows,
            file_size_in_bytes: f.bytes,
            first_row_id: None,
        },
    };
    files.iter().map(entry).collect()
}

/// The manifests that stay in the table under the new one.
fn kept_manifests(previous: Option<Previous<'_>>, how: How) -> Result<Vec<ManifestFile>> {
    let Some(previous) = previous.filter(|_| how == How::Append) else {
        return Ok(Vec::new());
    };
    match (previous.metadata.current_snapshot(), previous.manifest_list) {
        (Some(_), Some(bytes)) => crate::avro::read_manifest_list(bytes),
        (None, _) if previous.metadata.current_snapshot_id.is_none() => Ok(Vec::new()),
        (Some(_), None) | (None, _) => rivet_bail!(
            codes::LOAD_MANIFEST_INCONSISTENT,
            "the manifest list of the current snapshot of the Iceberg table at `{}` is missing, \
             so an append would drop the rows it holds",
            previous.metadata.location
        ),
    }
}

/// The commit that puts `files`, whose Parquet schema is `schema`, into the table at `location`.
pub fn commit(
    location: &str,
    previous: Option<Previous<'_>>,
    how: How,
    schema: &ArrowSchema,
    files: &[DataFile],
    stamp: &Stamp<'_>,
) -> Result<Commit> {
    let location = location.trim_end_matches('/');
    let mut table = match previous {
        Some(p) => p.metadata.clone(),
        None => empty_table(location, stamp),
    };
    refuse_foreign_shape(&table)?;
    let parent = table.current_snapshot_id;
    let sequence = fits(table.last_sequence_number.checked_add(1), "sequence number")?;
    let now_ms = stamp.now_ms.max(table.last_updated_ms);
    let version = fits(
        previous.map_or(0, |p| p.version).checked_add(1),
        "metadata version",
    )?;
    let current = adopt_schema(&mut table, schema, how)?;
    let rows = total(files.iter().map(|f| f.rows), "row count")?;
    let bytes = total(files.iter().map(|f| f.bytes), "byte count")?;

    let mut manifests = kept_manifests(previous, how)?;
    let mut before = Vec::new();
    if !files.is_empty() {
        let text = serde_json::to_string(&current).or_code(&codes::RUN_PART_NOT_WRITTEN)?;
        let entries = entries_of(files, stamp.snapshot_id);
        let body = manifest(&entries, &text, current.schema_id)?;
        let key = format!("metadata/{}-m0.avro", stamp.uuid);
        manifests.insert(
            0,
            ManifestFile {
                manifest_path: format!("{location}/{key}"),
                manifest_length: fits(i64::try_from(body.len()).ok(), "manifest length")?,
                partition_spec_id: 0,
                content: 0,
                sequence_number: sequence,
                min_sequence_number: sequence,
                added_snapshot_id: stamp.snapshot_id,
                added_files_count: i32::try_from(files.len())
                    .or_code(&codes::LOAD_FILE_LIMIT_EXCEEDED)?,
                existing_files_count: 0,
                deleted_files_count: 0,
                added_rows_count: rows,
                existing_rows_count: 0,
                deleted_rows_count: 0,
                first_row_id: Some(table.next_row_id),
            },
        );
        before.push((key, body));
    }
    let list_key = format!("metadata/snap-{}-{}.avro", stamp.snapshot_id, stamp.uuid);
    let list = manifest_list(&manifests, stamp.snapshot_id, parent, sequence)?;
    before.push((list_key.clone(), list));

    let operation = match (how, parent) {
        (How::Replace, Some(_)) => "overwrite",
        (How::Replace, None) | (How::Append, _) => "append",
    };
    table.snapshots.push(Snapshot {
        snapshot_id: stamp.snapshot_id,
        parent_snapshot_id: parent,
        sequence_number: sequence,
        timestamp_ms: now_ms,
        manifest_list: format!("{location}/{list_key}"),
        summary: BTreeMap::from([
            ("operation".to_string(), operation.to_string()),
            ("added-data-files".to_string(), files.len().to_string()),
            ("added-records".to_string(), rows.to_string()),
            ("added-files-size".to_string(), bytes.to_string()),
        ]),
        schema_id: Some(current.schema_id),
        first_row_id: table.next_row_id,
        added_rows: rows,
        rest: Map::new(),
    });
    table.next_row_id = fits(table.next_row_id.checked_add(rows), "row id")?;
    table.current_snapshot_id = Some(stamp.snapshot_id);
    table.refs.insert(
        "main".to_string(),
        json!({"snapshot-id": stamp.snapshot_id, "type": "branch"}),
    );
    table
        .snapshot_log
        .push(json!({"snapshot-id": stamp.snapshot_id, "timestamp-ms": now_ms}));
    table.last_sequence_number = sequence;
    table.last_updated_ms = now_ms;
    let body = serde_json::to_vec(&table).or_code(&codes::RUN_PART_NOT_WRITTEN)?;
    Ok(Commit {
        before,
        metadata: (format!("metadata/v{version}.metadata.json"), body),
        version,
        table,
    })
}

#[cfg(test)]
mod tests;
