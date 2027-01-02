//! Compaction: the files with many hidden rows, and the small ones, written again as few files without them.

use std::collections::HashSet;
use std::sync::Arc;

use anyhow::{OrCode as _, Result};
use arrow::array::new_null_array;
use arrow::array::{Array as _, ArrayRef, AsArray as _, BooleanArray, Int64Array, RecordBatch};
use arrow::compute::{CastOptions, cast_with_options, filter_record_batch};
use arrow::datatypes::{Int64Type, Schema as ArrowSchema, SchemaRef};
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use roaring::RoaringTreemap;

use crate::error::codes;
use crate::iceberg::avro::Entry;
use crate::iceberg::commit::{DataFile, Rewrite, rewrite};
use crate::iceberg::merge::{Part, batches, parts_at, vectors_of};
use crate::iceberg::names::Names;
use crate::iceberg::schema::{Schema, field_of, field_with_id};
use crate::iceberg::table::{Held, Place};
use crate::load::merge::Rewritten;
use crate::load::{StoreWriter, before_write};

/// The size a written file is closed at, which is the size Iceberg's own writers aim at.
const FULL_BYTES: usize = 512 << 20;

/// Below this size a file is small.
const SMALL_BYTES: i64 = 384 << 20;

/// How many files compaction must find before it glues the small ones.
const ENOUGH_FILES: usize = 5;

/// A file is written again for its hidden rows when more than one row in this many is hidden.
const HIDDEN_ONE_IN: i64 = 10;

/// The encoded bytes held in memory before a row group is written.
const GROUP_BYTES: usize = 64 << 20;

/// The columns that carry a row's identity into another file, by the names and ids the specification reserves.
const LINEAGE: [(&str, i32); 2] = [
    ("_row_id", 2_147_483_540),
    ("_last_updated_sequence_number", 2_147_483_539),
];

/// How many rows are hidden in the file `entry`.
fn hidden_in(held: &Held, path: &str) -> i64 {
    let of = |e: &&Entry| e.data_file.referenced_data_file.as_deref() == Some(path);
    held.vectors
        .iter()
        .find(of)
        .map_or(0, |e| e.data_file.record_count)
}

/// The data files compaction takes out: each with too many hidden rows or no row at all, and the small ones when there are enough to glue.
fn chosen(held: &Held) -> HashSet<&str> {
    let files = || held.files.iter().map(|e| &e.data_file);
    let mut out: HashSet<&str> = files()
        .filter(|f| {
            let hidden = hidden_in(held, &f.file_path);
            f.record_count == 0 || hidden > f.record_count / HIDDEN_ONE_IN
        })
        .map(|f| f.file_path.as_str())
        .collect();
    let small: Vec<&str> = files()
        .filter(|f| f.file_size_in_bytes < SMALL_BYTES)
        .map(|f| f.file_path.as_str())
        .filter(|path| !out.contains(path))
        .collect();
    if small.len() + out.len() >= ENOUGH_FILES && small.len() > 1 {
        out.extend(small);
    }
    out
}

/// The files compaction writes, one open at a time.
struct Output<'a> {
    place: Place<'a>,
    schema: SchemaRef,
    /// The start of every file's name.
    stem: String,
    open: Option<(String, ArrowWriter<StoreWriter>)>,
    /// The rows of the open file.
    rows: usize,
    done: Vec<DataFile>,
}

impl Output<'_> {
    /// Write `batch`, in a new file when none is open.
    fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let (name, mut writer) = match self.open.take() {
            Some(open) => open,
            None => self.next()?,
        };
        writer.write(batch).or_code(&codes::RUN_PART_NOT_WRITTEN)?;
        self.rows += batch.num_rows();
        if writer.in_progress_size() >= GROUP_BYTES {
            writer.flush().or_code(&codes::RUN_PART_NOT_WRITTEN)?;
        }
        let full = writer.bytes_written() >= FULL_BYTES;
        self.open = Some((name, writer));
        if full { self.end() } else { Ok(()) }
    }

    /// Start the next file.
    fn next(&self) -> Result<(String, ArrowWriter<StoreWriter>)> {
        let name = format!("{}-{}.parquet", self.stem, self.done.len());
        let sink = self.place.store.writer(&self.place.key(&name)?)?;
        let properties = WriterProperties::builder()
            .set_compression(Compression::ZSTD(Default::default()))
            .set_created_by("rivet".to_string())
            .build();
        let writer = ArrowWriter::try_new(sink, Arc::clone(&self.schema), Some(properties))
            .or_code(&codes::RUN_PART_NOT_WRITTEN)?;
        Ok((name, writer))
    }

    /// Put the open file, if there is one, under its name.
    fn end(&mut self) -> Result<()> {
        let Some((name, writer)) = self.open.take() else {
            return Ok(());
        };
        let rows = i64::try_from(std::mem::take(&mut self.rows));
        let rows = rows.or_code(&codes::RUN_PART_NOT_WRITTEN)?;
        let sink = writer.into_inner().or_code(&codes::RUN_PART_NOT_WRITTEN)?;
        let bytes = i64::try_from(sink.close()?).or_code(&codes::RUN_PART_NOT_WRITTEN)?;
        self.done.push(DataFile {
            path: format!("{}/{name}", self.place.location),
            rows,
            bytes,
        });
        Ok(())
    }
}

/// The Arrow schema files of the table `schema` are written with; the lineage columns are left out of a table that has a column of such a name.
fn written_as(schema: &Schema) -> Result<ArrowSchema> {
    let columns = schema.fields.iter().map(field_of);
    let mut fields = columns.collect::<Result<Vec<_>>>()?;
    let taken = |name: &str| {
        schema
            .fields
            .iter()
            .any(|c| c.name.eq_ignore_ascii_case(name))
    };
    if !LINEAGE.iter().any(|(name, _)| taken(name)) {
        for (name, id) in LINEAGE {
            fields.push(field_with_id(name, "long", id)?);
        }
    }
    Ok(ArrowSchema::new(fields))
}

/// The values of the lineage column `name` for the rows of `batch`, which begins at row `start` of `file`.
fn lineage(name: &str, batch: &RecordBatch, start: i64, file: &Entry) -> Int64Array {
    let own = batch
        .column_by_name(name)
        .and_then(|c| c.as_primitive_opt::<Int64Type>());
    let first = file
        .data_file
        .first_row_id
        .and_then(|id| id.checked_add(start));
    let given = |row: i64| match name == "_row_id" {
        true => first.and_then(|id| id.checked_add(row)),
        false => file.sequence_number,
    };
    (0_i64..)
        .zip(0..batch.num_rows())
        .map(|(row, i)| match own {
            Some(values) if values.is_valid(i) => Some(values.value(i)),
            Some(_) | None => given(row),
        })
        .collect()
}

/// `batch`, which begins at row `start` of `file`, in the columns of `schema`.
fn arranged(
    batch: &RecordBatch,
    schema: &SchemaRef,
    start: u64,
    file: &Entry,
) -> Result<RecordBatch> {
    let strict = CastOptions {
        safe: false,
        ..Default::default()
    };
    let start = i64::try_from(start).or_code(&codes::LOAD_STAGING_OBJECT_UNSAFE)?;
    let ours = LINEAGE.map(|(name, id)| (name, id.to_string()));
    let columns = schema.fields().iter().map(|field| -> Result<ArrayRef> {
        let id = field
            .metadata()
            .get(parquet::arrow::PARQUET_FIELD_ID_META_KEY);
        if ours
            .iter()
            .any(|(name, own)| *name == field.name() && Some(own) == id)
        {
            return Ok(Arc::new(lineage(field.name(), batch, start, file)));
        }
        match batch.column_by_name(field.name()) {
            Some(c) => cast_with_options(c, field.data_type(), &strict)
                .or_code(&codes::LOAD_COLUMN_TYPE_UNSUPPORTED),
            None => Ok(new_null_array(field.data_type(), batch.num_rows())),
        }
    });
    let columns = columns.collect::<Result<Vec<_>>>()?;
    RecordBatch::try_new(Arc::clone(schema), columns).or_code(&codes::LOAD_COLUMN_TYPE_UNSUPPORTED)
}

/// Write the rows of `part`, whose columns are known by `names`, that are not in `hidden` to `out`.
fn copy(
    out: &mut Output<'_>,
    (part, names): (&Part, &Names),
    file: &Entry,
    hidden: &RoaringTreemap,
) -> Result<()> {
    let schema = Arc::clone(&out.schema);
    let columns: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    let store = out.place.store;
    let source = (part.key.as_str(), &part.meta);
    batches(
        store,
        source,
        (&columns, names),
        |_| Ok(true),
        |start, batch| {
            let whole = arranged(batch, &schema, start, file)?;
            let seen: BooleanArray = (start..)
                .zip(0..batch.num_rows())
                .map(|(row, _)| Some(!hidden.contains(row)))
                .collect();
            let rows = filter_record_batch(&whole, &seen).or_code(&codes::RUN_PART_NOT_WRITTEN)?;
            out.write(&rows)
        },
    )
}

/// Compact the table `held`: the rows it serves stay the same.
pub(crate) fn compact(place: Place<'_>, held: &Held) -> Result<Rewritten> {
    let chosen = chosen(held);
    let (gone, kept): (Vec<Entry>, Vec<Entry>) = held
        .files
        .iter()
        .cloned()
        .partition(|e| chosen.contains(e.data_file.file_path.as_str()));
    if gone.is_empty() {
        return Ok(Rewritten::default());
    }
    let Some(schema) = held.metadata.current_schema() else {
        rivet_bail!(
            codes::LOAD_MANIFEST_INCONSISTENT,
            "the Iceberg table at `{}` names a current schema it does not have",
            place.location
        );
    };
    let names = before_write(Names::of(&held.metadata))?;
    let now = chrono::Utc::now().timestamp_millis();
    let mut out = Output {
        place,
        schema: Arc::new(written_as(schema)?),
        stem: format!(
            "{}{now}-{}",
            crate::iceberg::warehouse::COMPACTED_PREFIX,
            uuid::Uuid::new_v4()
        ),
        open: None,
        rows: 0,
        done: Vec::new(),
    };
    let vectors = vectors_of(Some(held));
    let mut hidden_rows = 0;
    for file in &gone {
        let path = &file.data_file.file_path;
        let hidden = match vectors.get(path) {
            Some((_, vector)) => before_write(place.hidden(vector))?,
            None => RoaringTreemap::new(),
        };
        hidden_rows += hidden.len();
        if i64::try_from(hidden.len()) == Ok(file.data_file.record_count) {
            continue;
        }
        for part in before_write(parts_at(place.store, std::slice::from_ref(path)))? {
            before_write(copy(&mut out, (&part, &names), file, &hidden))?;
        }
    }
    before_write(out.end())?;
    let rows: i64 = out.done.iter().map(|f| f.rows).sum();
    let held_rows: i64 = gone.iter().map(|e| e.data_file.record_count).sum();
    if i64::try_from(hidden_rows).is_ok_and(|h| rows + h != held_rows) {
        rivet_bail!(
            codes::LOAD_COUNT_MISMATCH,
            "compacting the Iceberg table at `{}` wrote {rows} row(s) of {held_rows}, of which \
             {hidden_rows} are hidden; the table is as it was",
            place.location
        );
    }
    let change = Rewrite {
        files: &out.done,
        kept: &kept,
        gone: &gone,
        vectors: &held.vectors,
    };
    place.stamped(|stamp| rewrite(held.previous(), &change, stamp))?;
    Ok(Rewritten {
        files_before: gone.len(),
        files_after: out.done.len(),
        rows: crate::scalar::count_u64(rows),
        hidden: hidden_rows,
    })
}

#[cfg(test)]
pub(crate) mod tests;
