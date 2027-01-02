//! How a table's rows are laid out in partitions: the partition specs, the value bounds of a file, and the files cut by partition.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use anyhow::{OrCode as _, Result};
use arrow::array::{Array as _, ArrayRef, RecordBatch};
use arrow::compute::{concat, max, min};
use arrow::datatypes::{DataType, SchemaRef, TimeUnit};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ArrowReaderMetadata;
use parquet::arrow::arrow_reader::statistics::StatisticsConverter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use rivet_load::facade::partition_layout::{
    PARTITION_KEY, PartitionField, PartitionLayout, Transform, whole,
};
use serde_json::{Map, Value, json};

use crate::error::codes;
use crate::iceberg::merge::{Part, batches, parts_at};
use crate::iceberg::metadata::TableMetadata;
use crate::iceberg::names::Names;
use crate::iceberg::schema::{Schema, Type, one_name};
use crate::iceberg::table::Place;
use crate::load::StoreWriter;

/// Where the files cut from exported parts are, under the table's location.
pub(crate) const SPLIT: &str = "data/split/";

/// The id of the first partition field of a table.
const FIRST_FIELD: i32 = 1000;

/// The writer memory of all open files at which the largest row group ends.
const OPEN_BYTES: usize = 128 << 20;

/// The most partitions one file is cut into; a file of more stays whole, in the spec without partitions.
pub(crate) const MOST_OPEN: usize = 256;

/// The size a cut file is closed at.
const FULL_BYTES: usize = 512 << 20;

/// How many values of a column of a file are NULL, and its lowest and highest one as the integer it is stored as; `low` is over `high` when those are not known.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Bound {
    pub(crate) column: String,
    pub(crate) low: i64,
    pub(crate) high: i64,
    pub(crate) nulls: i64,
}

/// Whether the values of `ty` are bounded in a manifest.
fn bounded(ty: &DataType) -> bool {
    let time = DataType::Timestamp;
    ty.is_signed_integer()
        || *ty == DataType::Date32
        || matches!(ty, DataType::Timestamp(_, tz) if *ty == time(TimeUnit::Microsecond, tz.clone()) || *ty == time(TimeUnit::Nanosecond, tz.clone()))
}

/// The NULL values of every flat column of the file `meta` describes, with the bounds of the integer, date and timestamp ones.
pub(crate) fn bounds_of(meta: &ArrowReaderMetadata) -> Result<Vec<Bound>> {
    let file = meta.metadata();
    let schema = file.file_metadata().schema_descr();
    let mut out = Vec::new();
    for field in meta.schema().fields() {
        if field.data_type().is_nested() {
            continue;
        }
        let Ok(stats) = StatisticsConverter::try_new(field.name(), meta.schema(), schema) else {
            continue;
        };
        let groups = || file.row_groups().iter();
        let Ok(nulls) = stats.row_group_null_counts(groups()) else {
            continue;
        };
        if nulls.null_count() > 0 {
            continue;
        }
        let mut of = Bound {
            column: field.name().clone(),
            low: i64::MAX,
            high: i64::MIN,
            nulls: i64::try_from(nulls.values().iter().sum::<u64>())
                .or_code(&codes::LOAD_COLUMN_TYPE_UNSUPPORTED)?,
        };
        let ends = (
            stats.row_group_mins(groups()),
            stats.row_group_maxes(groups()),
        );
        let (true, (Ok(low), Ok(high))) = (bounded(field.data_type()), ends) else {
            out.push(of);
            continue;
        };
        let known = groups().enumerate().all(|(i, group)| {
            let all_null =
                nulls.is_valid(i) && i64::try_from(nulls.value(i)) == Ok(group.num_rows());
            all_null || (low.is_valid(i) && high.is_valid(i))
        });
        if let (true, Some(low), Some(high)) = (known, min(&whole(&low)?), max(&whole(&high)?)) {
            (of.low, of.high) = (low, high);
        }
        out.push(of);
    }
    Ok(out)
}

/// The one partition of `layout` all rows of `part` are in, as its writer noted it or its footer shows; `None` when they may be in several.
fn one_partition(layout: &PartitionLayout, part: &Part) -> Result<Option<Map<String, Value>>> {
    let file = part.meta.metadata();
    let notes = file.file_metadata().key_value_metadata();
    let note = notes.into_iter().flatten().find(|n| n.key == PARTITION_KEY);
    if let Some(record) = note.and_then(|n| layout.noted(n.value.as_deref()?)) {
        return Ok(Some(record));
    }
    if !layout.fields.iter().all(PartitionField::keeps_order) || file.num_row_groups() == 0 {
        return Ok(None);
    }
    let schema = file.file_metadata().schema_descr();
    let mut ends: Vec<(&str, ArrayRef, bool)> = Vec::new();
    for column in layout.columns() {
        let groups = || file.row_groups().iter();
        let Ok(stats) = StatisticsConverter::try_new(column, part.meta.schema(), schema) else {
            return Ok(None);
        };
        let (Ok(low), Ok(high), Ok(nulls)) = (
            stats.row_group_mins(groups()),
            stats.row_group_maxes(groups()),
            stats.row_group_null_counts(groups()),
        ) else {
            return Ok(None);
        };
        let (Ok(low_exact), Ok(high_exact)) = (
            stats.row_group_is_min_value_exact(groups()),
            stats.row_group_is_max_value_exact(groups()),
        ) else {
            return Ok(None);
        };
        let pure = groups().enumerate().all(|(i, group)| {
            let n = nulls.is_valid(i).then(|| i64::try_from(nulls.value(i)));
            let known =
                low.is_valid(i) && high.is_valid(i) && low_exact.value(i) && high_exact.value(i);
            n == Some(Ok(group.num_rows())) || (n == Some(Ok(0)) && known)
        });
        if !pure {
            return Ok(None);
        }
        let both = concat(&[&*low, &*high]).or_code(&codes::LOAD_COLUMN_TYPE_UNSUPPORTED)?;
        ends.push((column, both, true));
    }
    ends.dedup_by(|a, b| a.0 == b.0);
    let ends = RecordBatch::try_from_iter_with_nullable(ends)
        .or_code(&codes::LOAD_COLUMN_TYPE_UNSUPPORTED)?;
    let mut groups = layout.groups(&ends)?;
    Ok(match groups.len() {
        1 => groups.pop().map(|g| g.record),
        _ => None,
    })
}

/// The Avro type of the partition values that `transform` makes of the Iceberg type `ty`.
fn value_type(transform: Transform, ty: &str) -> Option<Value> {
    let time = |utc: bool, unit: &str| json!({"type": "long", "logicalType": format!("timestamp-{unit}"), "adjust-to-utc": utc});
    let own = || {
        Some(match ty {
            "boolean" | "int" | "long" | "string" => json!(ty),
            "binary" => json!("bytes"),
            "date" => json!({"type": "int", "logicalType": "date"}),
            "time" => json!({"type": "long", "logicalType": "time-micros"}),
            "timestamp" => time(false, "micros"),
            "timestamptz" => time(true, "micros"),
            "timestamp_ns" => time(false, "nanos"),
            "timestamptz_ns" => time(true, "nanos"),
            "uuid" => {
                json!({"type": "fixed", "name": "uuid_fixed", "size": 16, "logicalType": "uuid"})
            }
            _ => {
                let (p, s) = crate::iceberg::schema::decimal_of(ty)?;
                let bits = 10_f64.powi(i32::try_from(p).ok()?).log2() + 1.0;
                let size = (1_u32..=16).find(|n| f64::from(*n) * 8.0 >= bits)?;
                json!({"type": "fixed", "name": format!("decimal_{p}_{s}"), "size": size,
                    "logicalType": "decimal", "precision": p, "scale": s})
            }
        })
    };
    match transform {
        Transform::Time(crate::config::load::Granularity::Day) => {
            Some(json!({"type": "int", "logicalType": "date"}))
        }
        Transform::Time(_) | Transform::Bucket(_) => Some(json!("int")),
        Transform::Identity | Transform::Truncate(_) | Transform::Void => own(),
    }
}

/// The partition spec `id` of `table`.
fn spec(table: &TableMetadata, id: i32) -> Option<&Value> {
    let own = |s: &&Value| s.get("spec-id").and_then(Value::as_i64) == Some(i64::from(id));
    table.layout.partition_specs.iter().find(own)
}

/// What `of` holds under `key`, null when it holds nothing there.
pub(super) fn at<'a>(of: &'a Value, key: &str) -> &'a Value {
    of.get(key).unwrap_or(&Value::Null)
}

/// Whether rivet knows every partition transform `table` has, and its default spec is there.
pub(crate) fn knows_partitions(table: &TableMetadata) -> bool {
    let specs = &table.layout.partition_specs;
    let fields = specs
        .iter()
        .filter_map(|s| at(s, "fields").as_array())
        .flatten();
    spec(table, table.layout.default_spec_id).is_some()
        && fields
            .filter_map(|f| at(f, "transform").as_str())
            .all(|t| Transform::named(t).is_some())
}

/// The fields of the partition spec `id` of `table`.
pub(crate) fn spec_fields(table: &TableMetadata, id: i32) -> Vec<Value> {
    let fields = spec(table, id).and_then(|s| s.get("fields")?.as_array());
    fields.cloned().unwrap_or_default()
}

/// The Avro fields of the partition record of the spec `id` of `table`.
pub(crate) fn record_fields(table: &TableMetadata, id: i32) -> Result<Vec<Value>> {
    let columns = || table.schema.schemas.iter().rev().flat_map(|s| &s.fields);
    let fields = spec_fields(table, id).into_iter().map(|f| {
        let source = at(&f, "source-id").as_i64();
        let column = columns().find(|c| Some(i64::from(c.id)) == source);
        let ty = column.and_then(|c| match &c.ty {
            Type::Primitive(ty) => value_type(Transform::named(at(&f, "transform").as_str()?)?, ty),
            Type::List(_) => None,
        });
        match ty {
            Some(ty) => Ok(
                json!({"name": at(&f, "name"), "type": ["null", ty], "default": null,
                "field-id": at(&f, "field-id")}),
            ),
            None => rivet_bail!(
                codes::CONFIG_LOAD_PARTITION_UNSUPPORTED,
                "an Iceberg table has no partition value for the field {f}"
            ),
        }
    });
    fields.collect()
}

/// Make `layout` the default partitioning of `table`, by a spec it had before when there is an equal one; the files it holds keep theirs.
pub(crate) fn adopt(
    table: &mut TableMetadata,
    schema: &Schema,
    layout: Option<&PartitionLayout>,
) -> Result<()> {
    let mut wanted = Vec::new();
    let known: Vec<Value> = table
        .layout
        .partition_specs
        .iter()
        .flat_map(|s| at(s, "fields").as_array().cloned().unwrap_or_default())
        .collect();
    for field in layout.iter().flat_map(|l| &l.fields) {
        let Some(column) = schema
            .fields
            .iter()
            .find(|c| one_name(&c.name, &field.column))
        else {
            rivet_bail!(
                codes::LOAD_KEY_COLUMN_INVALID,
                "the Iceberg table at `{}` has no column `{}` to be partitioned by",
                table.location,
                field.column
            );
        };
        let new = json!({"source-id": column.id, "name": field.name(),
            "transform": field.transform.name()});
        let same = |k: &&Value| {
            ["source-id", "name", "transform"]
                .iter()
                .all(|n| at(k, n) == at(&new, n))
        };
        let id = match known
            .iter()
            .find(same)
            .and_then(|k| at(k, "field-id").as_i64())
        {
            Some(id) => id,
            None => {
                let next = table.layout.last_partition_id.max(FIRST_FIELD - 1) + 1;
                table.layout.last_partition_id = next;
                i64::from(next)
            }
        };
        let mut new = new.as_object().cloned().unwrap_or_default();
        new.insert("field-id".to_string(), json!(id));
        wanted.push(Value::Object(new));
    }
    let wanted = Value::Array(wanted);
    let held = table
        .layout
        .partition_specs
        .iter()
        .find(|s| *at(s, "fields") == wanted);
    let id = match held.and_then(|s| i32::try_from(at(s, "spec-id").as_i64()?).ok()) {
        Some(id) => id,
        None => {
            let ids = table
                .layout
                .partition_specs
                .iter()
                .filter_map(|s| at(s, "spec-id").as_i64());
            let id = i32::try_from(ids.max().unwrap_or(-1) + 1)
                .or_code(&codes::INTERNAL_LOAD_INVARIANT)?;
            table
                .layout
                .partition_specs
                .push(json!({"spec-id": id, "fields": wanted}));
            id
        }
    };
    table.layout.default_spec_id = id;
    Ok(())
}

/// The partitioning new files of `table` get, `None` when it has none.
pub(crate) fn layout_of(table: &TableMetadata) -> Option<PartitionLayout> {
    let schema = table.current_schema()?;
    let fields = spec_fields(table, table.layout.default_spec_id)
        .into_iter()
        .map(|f| {
            let source = at(&f, "source-id").as_i64();
            let column = schema
                .fields
                .iter()
                .find(|c| Some(i64::from(c.id)) == source)?;
            Some(PartitionField {
                column: column.name.clone(),
                transform: Transform::named(at(&f, "transform").as_str()?)?,
            })
        });
    let fields = fields.collect::<Option<Vec<_>>>()?;
    (!fields.is_empty()).then_some(PartitionLayout {
        fields,
        later: false,
    })
}

/// An open file of one partition.
struct Open {
    record: Map<String, Value>,
    name: String,
    writer: ArrowWriter<StoreWriter>,
}

/// Writes rows to a file for each partition.
pub(crate) struct Cutter<'a> {
    place: Place<'a>,
    layout: &'a PartitionLayout,
    schema: SchemaRef,
    /// The start of every file's name, under the table's location.
    stem: String,
    open: HashMap<Box<[u8]>, Open>,
    done: Vec<(Map<String, Value>, String)>,
}

impl<'a> Cutter<'a> {
    /// A cutter of rows of `schema` into files named `stem` and a number.
    pub(crate) fn new(
        place: Place<'a>,
        layout: &'a PartitionLayout,
        schema: SchemaRef,
        stem: String,
    ) -> Self {
        Self {
            place,
            layout,
            schema,
            stem,
            open: HashMap::new(),
            done: Vec::new(),
        }
    }

    /// Start the file number `nth` of the partition `record`.
    fn start(&self, record: Map<String, Value>, nth: usize) -> Result<Open> {
        let name = format!("{}{nth}.parquet", self.stem);
        let sink = self.place.store.writer(&self.place.key(&name)?)?;
        let properties = WriterProperties::builder()
            .set_compression(Compression::ZSTD(Default::default()))
            .set_created_by("rivet".to_string())
            .build();
        let writer = ArrowWriter::try_new(sink, Arc::clone(&self.schema), Some(properties))
            .or_code(&codes::RUN_PART_NOT_WRITTEN)?;
        Ok(Open {
            record,
            name,
            writer,
        })
    }

    /// Close `file`.
    fn finish(&mut self, file: Open) -> Result<()> {
        let sink = file
            .writer
            .into_inner()
            .or_code(&codes::RUN_PART_NOT_WRITTEN)?;
        sink.close()?;
        let uri = format!("{}/{}", self.place.location, file.name);
        self.done.push((file.record, uri));
        Ok(())
    }

    /// Write `batch`; whether its partitions could be open together.
    pub(crate) fn write(&mut self, batch: &RecordBatch) -> Result<bool> {
        let groups = self.layout.groups(batch)?;
        let new = groups.iter().filter(|g| !self.open.contains_key(&g.key));
        if self.open.len() + new.count() > MOST_OPEN {
            return Ok(false);
        }
        for group in groups {
            if !self.open.contains_key(&group.key) {
                let file = self.start(group.record, self.open.len() + self.done.len())?;
                self.open.insert(group.key.clone(), file);
            }
            let Some(file) = self.open.get_mut(&group.key) else {
                continue;
            };
            let wrote = file.writer.write(&group.rows);
            wrote.or_code(&codes::RUN_PART_NOT_WRITTEN)?;
            if file.writer.bytes_written() >= FULL_BYTES
                && let Some(full) = self.open.remove(&group.key)
            {
                self.finish(full)?;
            }
        }
        let held: usize = self.open.values().map(|f| f.writer.memory_size()).sum();
        if held > OPEN_BYTES
            && let Some(f) = self
                .open
                .values_mut()
                .max_by_key(|f| f.writer.memory_size())
        {
            f.writer.flush().or_code(&codes::RUN_PART_NOT_WRITTEN)?;
        }
        Ok(true)
    }

    /// Write `batch`, closing the open files first when its partitions do not fit beside them.
    pub(crate) fn write_all(&mut self, batch: &RecordBatch) -> Result<()> {
        if self.write(batch)? {
            return Ok(());
        }
        self.flush()?;
        if self.write(batch)? {
            return Ok(());
        }
        rivet_bail!(
            codes::INTERNAL_LOAD_INVARIANT,
            "a batch holds more than {MOST_OPEN} partitions"
        )
    }

    /// Close every open file.
    pub(crate) fn flush(&mut self) -> Result<()> {
        let open = std::mem::take(&mut self.open);
        open.into_values().try_for_each(|file| self.finish(file))
    }

    /// The files written, each with its partition.
    pub(crate) fn end(mut self) -> Result<Vec<Part>> {
        self.flush()?;
        let uris: Vec<String> = self.done.iter().map(|(_, uri)| uri.clone()).collect();
        let mut out = parts_at(self.place.store, &uris)?;
        for (part, (record, _)) in out.iter_mut().zip(self.done) {
            part.file.partition = record;
        }
        Ok(out)
    }
}

/// `parts` as files that fit `layout`: one of a single partition as it is, another cut by partition, or left whole when the layout says later or it holds too many.
pub(crate) fn laid_out(
    layout: &PartitionLayout,
    place: Place<'_>,
    parts: Vec<Part>,
) -> Result<Vec<Part>> {
    let cut = |mut part: Part| -> Result<Vec<Part>> {
        if let Some(record) = one_partition(layout, &part)? {
            part.file.partition = record;
            return Ok(vec![part]);
        }
        if layout.later || part.file.rows == 0 {
            return Ok(vec![part]);
        }
        Ok(match split(layout, place, &part)? {
            Some(files) => files,
            None => vec![part],
        })
    };
    let mut out = Vec::with_capacity(parts.len());
    let mut left = parts.into_iter().peekable();
    while left.peek().is_some() {
        let wave: Vec<Part> = left.by_ref().take(SPLITTERS).collect();
        let done: Vec<Result<Vec<Part>>> = std::thread::scope(|scope| {
            let workers: Vec<_> = wave.into_iter().map(|p| scope.spawn(|| cut(p))).collect();
            let ended = workers.into_iter().map(std::thread::ScopedJoinHandle::join);
            ended
                .map(|r| r.unwrap_or_else(|p| std::panic::resume_unwind(p)))
                .collect()
        });
        for files in done {
            out.extend(files?);
        }
    }
    Ok(out)
}

/// Files cut at once.
const SPLITTERS: usize = 4;

/// Give the rows of `columns` of `part` to `write` until it takes no more; whether it took all.
fn all_taken(
    place: Place<'_>,
    part: &Part,
    columns: &[&str],
    mut write: impl FnMut(&RecordBatch) -> Result<bool>,
) -> Result<bool> {
    let mut refused = false;
    let source = (part.key.as_str(), &part.meta);
    let names = Names::default();
    let each = |_, batch: &RecordBatch| {
        refused = !write(batch)?;
        match refused {
            true => rivet_bail!(
                codes::INTERNAL_LOAD_INVARIANT,
                "the file holds more than {MOST_OPEN} partitions"
            ),
            false => Ok(()),
        }
    };
    let read = batches(place.store, source, (columns, &names), |_| Ok(true), each);
    if refused {
        Ok(false)
    } else {
        read.map(|()| true)
    }
}

/// Whether `part` holds few enough partitions of `layout` to be cut.
pub(crate) fn fits(layout: &PartitionLayout, place: Place<'_>, part: &Part) -> Result<bool> {
    let columns: Vec<&str> = layout.columns().collect();
    let mut seen = HashSet::new();
    all_taken(place, part, &columns, |batch| {
        seen.extend(layout.groups(batch)?.into_iter().map(|g| g.key));
        Ok(seen.len() <= MOST_OPEN)
    })
}

/// The rows of `part` in a file for each partition, `None` when it holds more partitions than a file is cut into.
fn split(layout: &PartitionLayout, place: Place<'_>, part: &Part) -> Result<Option<Vec<Part>>> {
    let origin = part
        .file
        .path
        .strip_prefix(place.location)
        .unwrap_or_default();
    let stem = origin.trim_start_matches('/').replace('/', "~");
    let schema = Arc::clone(part.meta.schema());
    let columns: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    let mut cutter = Cutter::new(
        place,
        layout,
        Arc::clone(&schema),
        format!("{SPLIT}{stem}."),
    );
    let fits = all_taken(place, part, &columns, |batch| cutter.write(batch))?;
    if !fits {
        return Ok(None);
    }
    let out = cutter.end()?;
    let rows: i64 = out.iter().map(|p| p.file.rows).sum();
    if rows != part.file.rows {
        rivet_bail!(
            codes::LOAD_COUNT_MISMATCH,
            "cutting {} by partition wrote {rows} row(s) of {}",
            part.file.path,
            part.file.rows
        );
    }
    Ok(Some(out))
}

/// The exported part the table file `path` of the table at `location` was cut from; the file itself for one that was not cut.
pub(crate) fn origin(location: &str, path: &str) -> String {
    let own = path
        .strip_prefix(location)
        .and_then(|p| p.trim_start_matches('/').strip_prefix(SPLIT))
        .and_then(|name| name.strip_suffix(".parquet"))
        .and_then(|name| name.rsplit_once('.'));
    match own {
        Some((stem, _)) => format!("{location}/{}", stem.replace('~', "/")),
        None => path.to_string(),
    }
}

#[cfg(test)]
mod tests;
