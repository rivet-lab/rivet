//! One commit to an Iceberg table: the files a new snapshot consists of, the metadata file last.

use std::collections::{BTreeMap, HashSet};

use anyhow::{OrCode as _, Result};
use arrow::datatypes::Schema as ArrowSchema;
use rivet_load::facade::partition_layout::PartitionLayout;
use serde_json::{Map, Value, json};

use crate::error::codes;
use crate::iceberg::avro::{
    ColumnBound, ColumnCount, Content, Entry, EntryFile, FieldSummary, ManifestCounts,
    ManifestFile, manifest, manifest_list, value_bytes,
};
use crate::iceberg::layout::{Bound, adopt, at, knows_partitions, record_fields, spec_fields};
use crate::iceberg::metadata::{History, Layout, Schemas, Snapshot, TableMetadata, WRITER};
use crate::iceberg::names::{NAME_MAPPING, Names};
use crate::iceberg::schema::{Column, Ids, Schema, StructKind, Type, columns_of, one_name};
use crate::iceberg::vector::{Mask, Place, puffin};

/// The entry status of a file an earlier snapshot added.
pub(crate) const KEPT: i32 = 0;

/// The entry status of a file its snapshot added.
const ADDED: i32 = 1;

/// The entry status of a file its snapshot took out.
pub(crate) const REMOVED: i32 = 2;

/// The branch readers read.
pub(crate) const MAIN: &str = "main";

/// The table format version rivet writes.
const FORMAT: i32 = 3;

/// The highest partition field id of a table without partitions.
const NO_PARTITION_FIELD: i32 = 999;

/// What happens to the rows the table holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum How {
    /// The new files join them.
    Append,
    /// The new files take their place.
    Replace,
}

/// A Parquet file as the table's metadata names it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DataFile {
    pub(crate) path: String,
    pub(crate) rows: i64,
    pub(crate) bytes: i64,
    /// The file's partition record, empty in an unpartitioned table.
    pub(crate) partition: Map<String, Value>,
    pub(crate) bounds: Vec<Bound>,
}

/// The table before the commit: its version number, its metadata and the manifest list of its current snapshot.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Previous<'a> {
    pub(crate) version: u64,
    pub(crate) metadata: &'a TableMetadata,
    pub(crate) manifest_list: Option<&'a [u8]>,
}

/// What a commit takes from the clock and from chance; `snapshot_id` is positive and `uuid` is a random UUID's text.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Stamp<'a> {
    pub(crate) now_ms: i64,
    pub(crate) snapshot_id: i64,
    pub(crate) uuid: &'a str,
}

/// What a commit does to the table.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Change<'a> {
    pub(crate) how: How,
    /// The Parquet schemas of the new files, the latest first.
    pub(crate) schemas: &'a [ArrowSchema],
    pub(crate) files: &'a [DataFile],
    /// The data files whose hidden rows change, each with every row readers skip from now on.
    pub(crate) masks: &'a [Mask],
    /// The deletion vectors the table holds, with their sequence numbers.
    pub(crate) vectors: &'a [Entry],
    /// The data files the table holds.
    pub(crate) held: &'a [Entry],
    /// The partitioning asked for.
    pub(crate) layout: Option<&'a PartitionLayout>,
}

/// Files put in the place of others without a change to the rows readers see.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Rewrite<'a> {
    pub(crate) files: &'a [DataFile],
    /// The data files that stay.
    pub(crate) kept: &'a [Entry],
    /// The data files the new ones stand for.
    pub(crate) gone: &'a [Entry],
    /// The deletion vectors of the table; those of `gone` are taken out.
    pub(crate) vectors: &'a [Entry],
}

/// The files of a commit under the table's location; the table changes when `metadata` is written, after `before`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Commit {
    pub(crate) before: Vec<(String, Vec<u8>)>,
    pub(crate) metadata: (String, Vec<u8>),
    /// The version `metadata` is.
    pub(crate) version: u64,
    pub(crate) table: TableMetadata,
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
        properties: BTreeMap::from([(WRITER.to_string(), "rivet".to_string())]),
        schema: Schemas {
            last_column_id: 0,
            schemas: Vec::new(),
            current_schema_id: 0,
        },
        layout: Layout {
            partition_specs: vec![json!({"spec-id": 0, "fields": []})],
            default_spec_id: 0,
            last_partition_id: NO_PARTITION_FIELD,
            sort_orders: vec![json!({"order-id": 0, "fields": []})],
            default_sort_order_id: 0,
        },
        history: History {
            last_sequence_number: 0,
            last_updated_ms: stamp.now_ms,
            next_row_id: 0,
            current_snapshot_id: None,
            refs: BTreeMap::new(),
            snapshots: Vec::new(),
            snapshot_log: Vec::new(),
        },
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
    if !knows_partitions(table) {
        rivet_bail!(
            codes::LOAD_TARGET_OBJECT_CONFLICT,
            "the Iceberg table at `{}` is partitioned in a way rivet does not know",
            table.location
        );
    }
    Ok(())
}

/// The count `of` each column of `f`, by column id.
fn counts(
    f: &DataFile,
    schema: &Schema,
    of: fn(&DataFile, &Bound) -> i64,
) -> Option<Vec<ColumnCount>> {
    let known = f.bounds.iter().filter_map(|b| {
        let mut columns = schema.fields.iter();
        let column = columns.find(|c| one_name(&c.name, &b.column))?;
        Some(ColumnCount {
            key: column.id,
            value: of(f, b),
        })
    });
    let known: Vec<_> = known.collect();
    (!known.is_empty()).then_some(known)
}

/// The bounds of `f` by column id, in the form the column's type gives a value.
fn column_bounds(f: &DataFile, schema: &Schema, of: fn(&Bound) -> i64) -> Option<Vec<ColumnBound>> {
    let known = f.bounds.iter().filter(|b| b.low <= b.high).filter_map(|b| {
        let column = schema
            .fields
            .iter()
            .find(|c| one_name(&c.name, &b.column))?;
        let Type::Primitive(ty) = &column.ty else {
            return None;
        };
        Some(ColumnBound {
            key: column.id,
            value: value_bytes(of(b), matches!(ty.as_str(), "int" | "date")),
        })
    });
    let known: Vec<_> = known.collect();
    (!known.is_empty()).then_some(known)
}

/// The bytes, each a character, of the partition value `v` of the Avro type `ty` as Iceberg spells a single value.
fn single_value(v: &Value, ty: &Value) -> Option<String> {
    match (v, ty.as_str().or_else(|| ty["type"].as_str())) {
        (Value::Number(n), Some("int")) => Some(value_bytes(n.as_i64()?, true)),
        (Value::Number(n), Some("long")) => Some(value_bytes(n.as_i64()?, false)),
        (Value::Bool(b), _) => Some(char::from(u8::from(*b)).to_string()),
        (Value::String(s), Some("string")) => Some(s.bytes().map(char::from).collect()),
        (Value::String(s), _) => Some(s.clone()),
        (_, _) => None,
    }
}

/// What the files of `entries` hold of each partition field of `fields`, `None` in an unpartitioned spec.
fn summaries(entries: &[Entry], fields: &[Value]) -> Option<Vec<FieldSummary>> {
    let order = |a: &Value, b: &Value| match (a, b) {
        (Value::Number(a), Value::Number(b)) => a.as_i64().cmp(&b.as_i64()),
        (Value::Bool(a), Value::Bool(b)) => a.cmp(b),
        (a, b) => a.as_str().cmp(&b.as_str()),
    };
    let of = fields.iter().map(|f| {
        let name = at(f, "name").as_str().unwrap_or_default();
        let value = |e: &Entry| e.data_file.partition.get(name).cloned().unwrap_or_default();
        let (nulls, held): (Vec<Value>, Vec<Value>) =
            entries.iter().map(value).partition(Value::is_null);
        let ty = at(f, "type").get(1).unwrap_or(&Value::Null);
        let signed = at(ty, "logicalType") == "decimal";
        let bound = |v: Option<&Value>| single_value(v.filter(|_| !signed)?, ty);
        FieldSummary {
            contains_null: !nulls.is_empty(),
            lower_bound: bound(held.iter().min_by(|a, b| order(a, b))),
            upper_bound: bound(held.iter().max_by(|a, b| order(a, b))),
        }
    });
    let of: Vec<_> = of.collect();
    (!of.is_empty()).then_some(of)
}

/// Make the columns of the new files the table's current schema, a new one when they differ from it.
fn adopt_schema(table: &mut TableMetadata, change: &Change<'_>) -> Result<Schema> {
    let mut fields: Vec<Column> = table
        .current_schema()
        .map(|s| s.fields.clone())
        .unwrap_or_default();
    let mut ids = Ids {
        last: table.schema.last_column_id,
    };
    let mut keep_rows = change.how == How::Append;
    let names = match change.how {
        How::Append => Names::of(table)?,
        How::Replace => Names::default(),
    };
    let mut new = Vec::new();
    for files in change.schemas.iter().rev() {
        fields = columns_of(files, &fields, (&names, keep_rows), &mut ids)?;
        new.extend(fields.iter().cloned());
        keep_rows = true;
    }
    table.schema.last_column_id = ids.last;
    let mapping = Names::with(&fields, &new, table)?.mapping()?;
    table.properties.insert(NAME_MAPPING.to_string(), mapping);
    if let Some(same) = table.schema.schemas.iter().find(|s| s.fields == fields) {
        table.schema.current_schema_id = same.schema_id;
        return Ok(same.clone());
    }
    let schema_id = match table.schema.schemas.iter().map(|s| s.schema_id).max() {
        Some(id) => fits(id.checked_add(1), "schema id")?,
        None => 0,
    };
    let schema = Schema {
        kind: StructKind::Struct,
        schema_id,
        fields,
    };
    table.schema.schemas.push(schema.clone());
    table.schema.current_schema_id = schema_id;
    Ok(schema)
}

/// The sum of `counts`.
fn total(counts: impl IntoIterator<Item = i64>, what: &str) -> Result<i64> {
    let sum = counts
        .into_iter()
        .try_fold(0_i64, |sum, n| sum.checked_add(n));
    fits(sum, what)
}

/// The manifest entry of a data file the snapshot adds.
fn data_entry(f: &DataFile, snapshot_id: i64, (schema, spec): (&Schema, i32)) -> Entry {
    Entry {
        status: ADDED,
        snapshot_id: Some(snapshot_id),
        sequence_number: None,
        file_sequence_number: None,
        spec_id: if f.partition.is_empty() { 0 } else { spec },
        data_file: EntryFile {
            content: 0,
            file_path: f.path.clone(),
            file_format: "PARQUET".to_string(),
            partition: f.partition.clone(),
            record_count: f.rows,
            file_size_in_bytes: f.bytes,
            value_counts: counts(f, schema, |f, _| f.rows),
            null_value_counts: counts(f, schema, |_, b| b.nulls),
            lower_bounds: column_bounds(f, schema, |b| b.low),
            upper_bounds: column_bounds(f, schema, |b| b.high),
            first_row_id: None,
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        },
    }
}

/// The manifest entry of `mask`, which is at `place` in the Puffin file `file`.
fn vector_entry(
    mask: &Mask,
    place: Place,
    file: &DataFile,
    (snapshot_id, schema, spec): (i64, &Schema, i32),
) -> Result<Entry> {
    let mut entry = data_entry(file, snapshot_id, (schema, spec));
    entry.spec_id = spec;
    entry.data_file.content = 1;
    entry.data_file.file_format = "PUFFIN".to_string();
    entry.data_file.record_count = fits(i64::try_from(mask.rows.len()).ok(), "row count")?;
    entry.data_file.referenced_data_file = Some(mask.data_file.clone());
    entry.data_file.content_offset = Some(place.offset);
    entry.data_file.content_size_in_bytes = Some(place.len);
    Ok(entry)
}

/// The vectors the table lists once those of `new` are in: the ones it held, taken out where a new one names the same data file, then the new ones.
fn all_vectors(held: &[Entry], new: Vec<Entry>, snapshot_id: i64) -> Vec<Entry> {
    let named = |e: &Entry| e.data_file.referenced_data_file.clone();
    let replaced: HashSet<_> = new.iter().map(named).collect();
    let kept = held.iter().map(|e| {
        let mut e = e.clone();
        (e.status, e.snapshot_id) = match replaced.contains(&named(&e)) {
            true => (REMOVED, Some(snapshot_id)),
            false => (KEPT, e.snapshot_id),
        };
        e
    });
    kept.chain(new).collect()
}

/// How many entries of `status`, and how many rows they hold.
fn counted(entries: &[Entry], status: i32) -> Result<(i32, i64)> {
    let of = || entries.iter().filter(|e| e.status == status);
    let files = i32::try_from(of().count()).or_code(&codes::LOAD_FILE_LIMIT_EXCEEDED)?;
    Ok((
        files,
        total(of().map(|e| e.data_file.record_count), "row count")?,
    ))
}

/// The manifests a commit writes, and the files they are in.
struct Written<'a> {
    location: &'a str,
    schema: &'a Schema,
    stamp: &'a Stamp<'a>,
    table: TableMetadata,
    sequence: i64,
    files: Vec<(String, Vec<u8>)>,
    manifests: Vec<ManifestFile>,
}

impl Written<'_> {
    /// Write the manifest of `entries` under each partition spec they have, whose first new row gets the id `first_row_id`.
    fn add(
        &mut self,
        content: Content,
        entries: &[Entry],
        first_row_id: Option<i64>,
    ) -> Result<()> {
        let mut specs: Vec<i32> = entries.iter().map(|e| e.spec_id).collect();
        specs.sort_unstable();
        specs.dedup();
        let mut next = first_row_id;
        for spec in specs {
            let own: Vec<Entry> = entries
                .iter()
                .filter(|e| e.spec_id == spec)
                .cloned()
                .collect();
            self.add_spec(content, &own, (spec, next))?;
            let new = own.iter().filter(|e| e.status == ADDED);
            let rows = total(new.map(|e| e.data_file.record_count), "row count")?;
            next = next
                .map(|id| fits(id.checked_add(rows), "row id"))
                .transpose()?;
        }
        Ok(())
    }

    /// Write the manifest of `entries`, all of the partition spec `spec`.
    fn add_spec(
        &mut self,
        content: Content,
        entries: &[Entry],
        (spec, first_row_id): (i32, Option<i64>),
    ) -> Result<()> {
        let text = serde_json::to_string(self.schema).or_code(&codes::RUN_PART_NOT_WRITTEN)?;
        let fields = record_fields(&self.table, spec)?;
        let body = manifest(
            content,
            entries,
            (&text, self.schema.schema_id),
            (spec, &spec_fields(&self.table, spec), &fields),
        )?;
        let key = match spec {
            0 => format!("metadata/{}-m{}.avro", self.stamp.uuid, content.number()),
            _ => format!(
                "metadata/{}-m{}-{spec}.avro",
                self.stamp.uuid,
                content.number()
            ),
        };
        let ((added, added_rows), (kept, kept_rows), (removed, removed_rows)) = (
            counted(entries, ADDED)?,
            counted(entries, KEPT)?,
            counted(entries, REMOVED)?,
        );
        let oldest = entries
            .iter()
            .filter(|e| e.status == KEPT)
            .filter_map(|e| e.sequence_number)
            .min();
        self.manifests.push(ManifestFile {
            manifest_path: format!("{}/{key}", self.location),
            manifest_length: fits(i64::try_from(body.len()).ok(), "manifest length")?,
            partition_spec_id: spec,
            content: content.number(),
            sequence_number: self.sequence,
            min_sequence_number: oldest.unwrap_or(self.sequence),
            added_snapshot_id: self.stamp.snapshot_id,
            counts: ManifestCounts {
                added_files_count: added,
                existing_files_count: kept,
                deleted_files_count: removed,
                added_rows_count: added_rows,
                existing_rows_count: kept_rows,
                deleted_rows_count: removed_rows,
            },
            partitions: summaries(entries, &fields),
            first_row_id,
        });
        self.files.push((key, body));
        Ok(())
    }

    /// Write the vectors of `change`, a file for each, and the manifest of every vector the table has then.
    fn add_vectors(&mut self, change: &Change<'_>) -> Result<()> {
        let id = self.stamp.snapshot_id;
        let mut new = Vec::with_capacity(change.masks.len());
        let held = change.held.iter().map(|e| {
            let file = &e.data_file;
            (&file.file_path, (e.spec_id, &file.partition))
        });
        let spec = self.table.layout.default_spec_id;
        let of_new = |f: &DataFile| if f.partition.is_empty() { 0 } else { spec };
        let partitions: std::collections::HashMap<_, _> = held
            .chain(
                change
                    .files
                    .iter()
                    .map(|f| (&f.path, (of_new(f), &f.partition))),
            )
            .collect();
        let flat = Map::new();
        for (nth, mask) in change.masks.iter().enumerate() {
            let (body, place) = puffin(mask)?;
            let key = format!("metadata/{}-dv{nth}.puffin", self.stamp.uuid);
            let (spec, partition) = partitions
                .get(&mask.data_file)
                .copied()
                .unwrap_or((0, &flat));
            let file = DataFile {
                path: format!("{}/{key}", self.location),
                rows: 0,
                bytes: fits(i64::try_from(body.len()).ok(), "vector file length")?,
                partition: partition.clone(),
                bounds: Vec::new(),
            };
            new.push(vector_entry(mask, place, &file, (id, self.schema, spec))?);
            self.files.push((key, body));
        }
        let held = match change.how {
            How::Append => change.vectors,
            How::Replace => &[],
        };
        self.add(Content::Deletes, &all_vectors(held, new, id), None)
    }
}

/// The manifests that stay in the table under the new one.
fn kept_manifests(previous: Option<Previous<'_>>, how: How) -> Result<Vec<ManifestFile>> {
    let Some(previous) = previous.filter(|_| how == How::Append) else {
        return Ok(Vec::new());
    };
    match (previous.metadata.current_snapshot(), previous.manifest_list) {
        (Some(_), Some(bytes)) => {
            let mut listed = crate::iceberg::avro::read_manifest_list(bytes)?;
            listed
                .retain(|m| (m.counts.added_files_count, m.counts.existing_files_count) != (0, 0));
            Ok(listed)
        }
        (None, _) if previous.metadata.history.current_snapshot_id.is_none() => Ok(Vec::new()),
        (Some(_), None) | (None, _) => rivet_bail!(
            codes::LOAD_MANIFEST_INCONSISTENT,
            "the manifest list of the current snapshot of the Iceberg table at `{}` is missing, \
             so an append would drop the rows it holds",
            previous.metadata.location
        ),
    }
}

/// The commit that does `change` to the table at `location`.
pub(crate) fn commit(
    location: &str,
    previous: Option<Previous<'_>>,
    change: &Change<'_>,
    stamp: &Stamp<'_>,
) -> Result<Commit> {
    let location = location.trim_end_matches('/');
    let mut table = match previous {
        Some(p) => p.metadata.clone(),
        None => empty_table(location, stamp),
    };
    refuse_foreign_shape(&table)?;
    let sequence = fits(
        table.history.last_sequence_number.checked_add(1),
        "sequence number",
    )?;
    let version = version_after(previous.map(|p| p.version))?;
    let schema = adopt_schema(&mut table, change)?;
    adopt(&mut table, &schema, change.layout)?;
    let kept = kept_manifests(previous, change.how)?;
    let mut written = Written {
        location,
        schema: &schema,
        stamp,
        table: table.clone(),
        sequence,
        files: Vec::new(),
        manifests: Vec::new(),
    };
    if !change.files.is_empty() {
        let spec = table.layout.default_spec_id;
        let entries = change.files.iter();
        let entries: Vec<Entry> = entries
            .map(|f| data_entry(f, stamp.snapshot_id, (&schema, spec)))
            .collect();
        written.add(Content::Data, &entries, Some(table.history.next_row_id))?;
    }
    if !change.masks.is_empty() {
        written.add_vectors(change)?;
    }
    let rewritten = |m: &ManifestFile| !change.masks.is_empty() && m.content != 0;
    written
        .manifests
        .extend(kept.into_iter().filter(|m| !rewritten(m)));
    let rows = total(change.files.iter().map(|f| f.rows), "row count")?;
    let summary = summary_of(change, rows, table.history.current_snapshot_id)?;
    finished(written, table, version, (summary, rows))
}

/// What the table holds under `manifests`, by the summary's names; Spark's `register_table` reads them.
fn totals_of(manifests: &[ManifestFile]) -> Result<[(String, String); 4]> {
    let sum = |content: Content, of: fn(&ManifestCounts) -> [i64; 2], what: &str| {
        let listed = manifests.iter().filter(|m| m.content == content.number());
        total(listed.flat_map(|m| of(&m.counts)), what)
    };
    let files = |c: &ManifestCounts| [c.added_files_count, c.existing_files_count].map(i64::from);
    let rows = |c: &ManifestCounts| [c.added_rows_count, c.existing_rows_count];
    let totals = [
        ("total-data-files", sum(Content::Data, files, "file count")?),
        ("total-records", sum(Content::Data, rows, "row count")?),
        (
            "total-delete-files",
            sum(Content::Deletes, files, "file count")?,
        ),
        (
            "total-position-deletes",
            sum(Content::Deletes, rows, "row count")?,
        ),
    ];
    Ok(totals.map(|(name, n)| (name.to_string(), n.to_string())))
}

/// The commit that ends `written` with a snapshot that says `summary` of itself and gives out `rows` row ids.
fn finished(
    written: Written<'_>,
    mut table: TableMetadata,
    version: u64,
    (mut summary, rows): (BTreeMap<String, String>, i64),
) -> Result<Commit> {
    summary.extend(totals_of(&written.manifests)?);
    let (stamp, sequence, location) = (written.stamp, written.sequence, written.location);
    let list_key = format!("metadata/snap-{}-{}.avro", stamp.snapshot_id, stamp.uuid);
    let parent = table.history.current_snapshot_id;
    let list = manifest_list(&written.manifests, stamp.snapshot_id, parent, sequence)?;
    let mut before = written.files;
    before.push((list_key.clone(), list));
    let snapshot = Snapshot {
        snapshot_id: stamp.snapshot_id,
        parent_snapshot_id: parent,
        sequence_number: sequence,
        timestamp_ms: stamp.now_ms.max(table.history.last_updated_ms),
        manifest_list: format!("{location}/{list_key}"),
        summary,
        schema_id: Some(written.schema.schema_id),
        first_row_id: table.history.next_row_id,
        added_rows: rows,
        rest: Map::new(),
    };
    add_snapshot(&mut table, snapshot)?;
    sealed(before, table, version)
}

/// The commit of `table` as `version`, once the files `before` are there.
fn sealed(before: Vec<(String, Vec<u8>)>, table: TableMetadata, version: u64) -> Result<Commit> {
    let body = serde_json::to_vec(&table).or_code(&codes::RUN_PART_NOT_WRITTEN)?;
    Ok(Commit {
        before,
        metadata: (metadata_key(version), body),
        version,
        table,
    })
}

/// The version after `previous`.
fn version_after(previous: Option<u64>) -> Result<u64> {
    fits(previous.unwrap_or(0).checked_add(1), "metadata version")
}

/// The commit that puts the files of `change` in the place of others.
pub(crate) fn rewrite(
    previous: Previous<'_>,
    change: &Rewrite<'_>,
    stamp: &Stamp<'_>,
) -> Result<Commit> {
    let table = previous.metadata.clone();
    refuse_foreign_shape(&table)?;
    let Some(schema) = table.current_schema().cloned() else {
        rivet_bail!(
            codes::LOAD_MANIFEST_INCONSISTENT,
            "the Iceberg table at `{}` names a current schema it does not have",
            table.location
        );
    };
    let sequence = table.history.last_sequence_number.checked_add(1);
    let location = table.location.trim_end_matches('/').to_string();
    let mut written = Written {
        location: &location,
        schema: &schema,
        stamp,
        table: table.clone(),
        sequence: fits(sequence, "sequence number")?,
        files: Vec::new(),
        manifests: Vec::new(),
    };
    let rows = total(change.files.iter().map(|f| f.rows), "row count")?;
    let id = stamp.snapshot_id;
    let removed = |entries: &[Entry]| -> Vec<Entry> {
        let gone = entries.iter().cloned().map(|mut e| {
            (e.status, e.snapshot_id) = (REMOVED, Some(id));
            e
        });
        gone.collect()
    };
    let kept = |mut entries: Vec<Entry>| -> Vec<Entry> {
        for e in &mut entries {
            e.status = KEPT;
        }
        entries
    };
    let rewritten: HashSet<&str> = change
        .gone
        .iter()
        .map(|e| e.data_file.file_path.as_str())
        .collect();
    let (dropped, staying): (Vec<Entry>, Vec<Entry>) =
        change.vectors.iter().cloned().partition(|e| {
            let of = e.data_file.referenced_data_file.as_deref();
            of.is_some_and(|path| rewritten.contains(path))
        });
    let spec = written.table.layout.default_spec_id;
    let mut entries = kept(change.kept.to_vec());
    entries.extend(
        change
            .files
            .iter()
            .map(|f| data_entry(f, id, (&schema, spec))),
    );
    entries.extend(removed(change.gone));
    written.add(Content::Data, &entries, Some(table.history.next_row_id))?;
    if !change.vectors.is_empty() {
        let vectors = [kept(staying), removed(&dropped)].concat();
        written.add(Content::Deletes, &vectors, None)?;
    }
    let count = |n: usize| n.to_string();
    let summary = [
        ("operation", "replace".to_string()),
        ("added-data-files", count(change.files.len())),
        ("deleted-data-files", count(change.gone.len())),
        ("removed-dvs", count(dropped.len())),
        ("added-records", rows.to_string()),
    ];
    let summary = summary.map(|(name, value)| (name.to_string(), value));
    let version = version_after(Some(previous.version))?;
    finished(written, table, version, (BTreeMap::from(summary), rows))
}

/// The commit that takes every snapshot but those of `keep` out of the table's history.
pub(crate) fn forget(
    previous: Previous<'_>,
    keep: &HashSet<i64>,
    stamp: &Stamp<'_>,
) -> Result<Commit> {
    let mut table = previous.metadata.clone();
    let history = &mut table.history;
    history.snapshots.retain(|s| keep.contains(&s.snapshot_id));
    history.snapshot_log.retain(|entry| {
        let id = entry.get("snapshot-id").and_then(Value::as_i64);
        id.is_some_and(|id| keep.contains(&id))
    });
    history.last_updated_ms = stamp.now_ms.max(history.last_updated_ms);
    sealed(Vec::new(), table, version_after(Some(previous.version))?)
}

/// The name of the metadata file of `version`, under the table's location.
pub(crate) fn metadata_key(version: u64) -> String {
    format!("metadata/v{version}.metadata.json")
}

/// What the snapshot of `change` says of itself.
fn summary_of(
    change: &Change<'_>,
    rows: i64,
    parent: Option<i64>,
) -> Result<BTreeMap<String, String>> {
    let bytes = total(change.files.iter().map(|f| f.bytes), "byte count")?;
    let operation = match (change.how, parent, change.masks) {
        (How::Replace, Some(_), _) | (How::Append, _, [_, ..]) => "overwrite",
        (How::Replace, None, _) | (How::Append, _, []) => "append",
    };
    Ok(BTreeMap::from([
        ("operation".to_string(), operation.to_string()),
        (
            "added-data-files".to_string(),
            change.files.len().to_string(),
        ),
        ("added-records".to_string(), rows.to_string()),
        ("added-files-size".to_string(), bytes.to_string()),
        ("added-dvs".to_string(), change.masks.len().to_string()),
    ]))
}

/// Make `snapshot` the table's current one.
fn add_snapshot(table: &mut TableMetadata, snapshot: Snapshot) -> Result<()> {
    let (id, now_ms) = (snapshot.snapshot_id, snapshot.timestamp_ms);
    let next = table.history.next_row_id.checked_add(snapshot.added_rows);
    let history = &mut table.history;
    history.next_row_id = fits(next, "row id")?;
    history.current_snapshot_id = Some(id);
    let main = json!({"snapshot-id": id, "type": "branch"});
    history.refs.insert(MAIN.to_string(), main);
    let entry = json!({"snapshot-id": id, "timestamp-ms": now_ms});
    history.snapshot_log.push(entry);
    history.last_sequence_number = snapshot.sequence_number;
    history.last_updated_ms = now_ms;
    history.snapshots.push(snapshot);
    Ok(())
}

#[cfg(test)]
mod tests;
