//! Which rows of the table's files a load hides: every version of a key but the latest one, and every row of a deleted key.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use anyhow::{Context as _, OrCode as _, Result};
use arrow::array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray, UInt64Array};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
use arrow::row::{RowConverter, Rows, SortField};
use parquet::arrow::arrow_reader::statistics::StatisticsConverter;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::file::metadata::ParquetMetaData;
use roaring::RoaringTreemap;

use crate::change_order::Key;
use crate::error::codes;
use crate::iceberg::avro::Entry;
use crate::iceberg::commit::DataFile;
use crate::iceberg::names::Names;
use crate::iceberg::table::{Held, Place};
use crate::iceberg::vector::Mask;
use crate::load::GcsStore;
use crate::load::cdc::{CompactOrder, SEQ_COLUMN, is_meta_column};
use crate::load::part_pos::column_batches;
use crate::load::target_range::map_footers;

/// Changed keys held in memory at once; a load of more reads the key columns again for each further share.
const KEYS_AT_ONCE: u64 = 1 << 18;

/// A Parquet part of this load.
#[derive(Debug, Clone)]
pub(crate) struct Part {
    pub(crate) file: DataFile,
    pub(crate) key: String,
    pub(crate) meta: ArrowReaderMetadata,
}

impl Part {
    /// The columns the table gets from the part.
    pub(crate) fn columns(&self) -> ArrowSchema {
        let fields = self.meta.schema().fields().iter();
        let own = fields.filter(|f| !is_meta_column(f.name())).cloned();
        ArrowSchema::new(own.collect::<Vec<_>>())
    }
}

/// `meta` with the Arrow types its columns are read as.
fn typed(meta: &ParquetMetaData) -> Result<ArrowReaderMetadata> {
    ArrowReaderMetadata::try_new(Arc::new(meta.clone()), ArrowReaderOptions::new())
        .or_code(&codes::LOAD_STAGING_OBJECT_UNSAFE)
}

/// The parts at `uris`, from their footers.
pub(crate) fn parts_at(store: &GcsStore, uris: &[String]) -> Result<Vec<Part>> {
    map_footers(store, uris, |key, uri, meta, _| {
        let size = store.stat_size(key)?;
        Ok(Part {
            file: DataFile {
                path: uri.to_string(),
                rows: meta.file_metadata().num_rows(),
                bytes: i64::try_from(size).or_code(&codes::LOAD_FILE_LIMIT_EXCEEDED)?,
            },
            key: key.to_string(),
            meta: typed(meta)?,
        })
    })
}

/// The rows of `parts`, from their footers.
pub(crate) fn rows_in<'a>(parts: impl IntoIterator<Item = &'a Part>) -> Result<u64> {
    let rows = parts.into_iter().map(|p| u64::try_from(p.file.rows));
    rows.sum::<std::result::Result<u64, _>>()
        .or_code(&codes::LOAD_MANIFEST_INCONSISTENT)
}

/// The one type values of `ty` and of every type Iceberg promotes it to or from are compared in.
fn compared_as(ty: &DataType) -> DataType {
    if ty.is_signed_integer() {
        return DataType::Int64;
    }
    if let DataType::Decimal128(_, scale) = ty {
        return DataType::Decimal128(38, *scale);
    }
    if let DataType::Timestamp(unit, Some(_)) = ty {
        return DataType::Timestamp(*unit, Some("UTC".into()));
    }
    let pairs = [
        (DataType::Float32, DataType::Float64),
        (DataType::LargeUtf8, DataType::Utf8),
        (DataType::LargeBinary, DataType::Binary),
    ];
    let wider = pairs.into_iter().find(|(narrow, _)| narrow == ty);
    wider.map_or_else(|| ty.clone(), |(_, wide)| wide)
}

/// `columns` as rows of bytes that are equal, and ordered, as the values are.
fn as_rows(columns: &[ArrayRef]) -> Result<Rows> {
    let same: Vec<ArrayRef> = columns
        .iter()
        .map(|c| cast(c, &compared_as(c.data_type())))
        .collect::<std::result::Result<_, _>>()
        .or_code(&codes::LOAD_COLUMN_TYPE_UNSUPPORTED)?;
    let fields = same.iter().map(|c| SortField::new(c.data_type().clone()));
    RowConverter::new(fields.collect())
        .and_then(|c| c.convert_columns(&same))
        .or_code(&codes::LOAD_COLUMN_TYPE_UNSUPPORTED)
}

/// What orders two versions of one key; the greater one is the later.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Rank {
    /// A change's position in the source's log, then its place among the changes at that position.
    Change(Option<Arc<Key>>, i64),
    /// The run that read the row, then the row's cursor.
    Read(usize, Option<Box<[u8]>>),
}

/// The latest version of a key among the new files.
#[derive(Debug)]
struct Latest {
    rank: Rank,
    /// The part and the row in it; of two rows of one rank the further one is the later.
    at: (usize, u64),
    deleted: bool,
}

/// The lowest and the highest of some values.
type Span = (Box<[u8]>, Box<[u8]>);

/// The changed keys one pass over the files looks for.
#[derive(Default)]
struct Changed {
    latest: HashMap<u128, Latest>,
    /// The lowest and the highest value of the first key column.
    span: Option<Span>,
}

/// Which share of the keys a pass takes.
#[derive(Debug, Clone, Copy)]
struct Share {
    nth: u64,
    of: u64,
}

impl Share {
    /// Whether the key hashed to `hash` is in the share.
    fn has(self, hash: u128) -> bool {
        self.of == 1 || (hash >> 64) % u128::from(self.of) == u128::from(self.nth)
    }
}

/// The hash a key is known by.
fn hash_of(row: &[u8]) -> u128 {
    xxhash_rust::xxh3::xxh3_128(row)
}

/// The column `name` of `batch`, or the refusal of a part without it.
fn column<'a>(batch: &'a RecordBatch, name: &str, part: &str) -> Result<&'a ArrayRef> {
    match batch.column_by_name(name) {
        Some(c) => Ok(c),
        None => rivet_bail!(
            codes::LOAD_MANIFEST_INCONSISTENT,
            "{part} has no column `{name}`, by which this load tells the versions of a row apart"
        ),
    }
}

/// The key columns of `batch` as rows.
fn keys_of(batch: &RecordBatch, pk: &[String], part: &str) -> Result<(Rows, Rows)> {
    let columns = pk.iter().map(|name| column(batch, name, part).cloned());
    let columns = columns.collect::<Result<Vec<_>>>()?;
    let first = as_rows(columns.get(..1).unwrap_or_default())?;
    Ok((as_rows(&columns)?, first))
}

/// `column` read as `A` once cast to `ty`.
fn typed_column<A: Array + Clone + 'static>(column: &ArrayRef, ty: &DataType) -> Result<A> {
    let same = cast(column, ty).or_code(&codes::LOAD_COLUMN_TYPE_UNSUPPORTED)?;
    match same.as_any().downcast_ref::<A>() {
        Some(a) => Ok(a.clone()),
        None => rivet_bail!(
            codes::INTERNAL_LOAD_INVARIANT,
            "a column cast to {ty} is not of that type"
        ),
    }
}

/// The columns of a batch of changes that rank its rows.
struct ChangeColumns {
    op: StringArray,
    pos: StringArray,
    seq: Int64Array,
}

/// How the rows of one batch rank.
enum Ranks {
    Change(Box<ChangeColumns>),
    Read { run: usize, cursor: Option<Rows> },
}

/// Reads change positions, keeping the last one, since the rows of a transaction repeat it.
#[derive(Default)]
struct Positions {
    text: String,
    key: Option<Arc<Key>>,
}

impl Positions {
    /// The order key of the position `text`.
    fn read(&mut self, text: &str) -> Result<Arc<Key>> {
        if let Some(key) = self.key.as_ref().filter(|_| self.text == text) {
            return Ok(Arc::clone(key));
        }
        let json: serde_json::Value =
            serde_json::from_str(text).or_code(&codes::LOAD_MANIFEST_INCONSISTENT)?;
        let Some(key) = crate::change_order::key(&json).map(Arc::new) else {
            rivet_bail!(
                codes::LOAD_MANIFEST_INCONSISTENT,
                "a change carries the position {text}, which has no order rivet knows"
            );
        };
        self.text = text.to_string();
        self.key = Some(Arc::clone(&key));
        Ok(key)
    }
}

impl Ranks {
    /// The ranks of the rows of `batch`, read by run `run`.
    fn of(batch: &RecordBatch, order: &CompactOrder, run: usize, part: &str) -> Result<Self> {
        let text = |name| typed_column::<StringArray>(column(batch, name, part)?, &DataType::Utf8);
        Ok(match order {
            CompactOrder::Cdc(_) => Ranks::Change(Box::new(ChangeColumns {
                op: text("__op")?,
                pos: text("__pos")?,
                seq: typed_column(column(batch, SEQ_COLUMN, part)?, &DataType::Int64)?,
            })),
            CompactOrder::Cursor(cursor) => Ranks::Read {
                run,
                cursor: match batch.column_by_name(&cursor.column) {
                    Some(c) => Some(as_rows(std::slice::from_ref(c))?),
                    None => None,
                },
            },
        })
    }

    /// The rank of row `i`, and whether it is a delete.
    fn at(&self, i: usize, positions: &mut Positions) -> Result<(Rank, bool)> {
        Ok(match self {
            Ranks::Change(of) => {
                let ChangeColumns { op, pos, seq } = of.as_ref();
                let key = match pos.is_null(i) {
                    true => None,
                    false => Some(positions.read(pos.value(i))?),
                };
                let seq = if seq.is_null(i) { 0 } else { seq.value(i) };
                let deleted = !op.is_null(i) && op.value(i) == "delete";
                (Rank::Change(key, seq), deleted)
            }
            Ranks::Read { run, cursor } => {
                let cursor = cursor.as_ref().map(|c| c.row(i).as_ref().into());
                (Rank::Read(*run, cursor), false)
            }
        })
    }
}

/// The columns that rank the versions of a key under `order`.
fn ranking_columns(order: &CompactOrder) -> Vec<&str> {
    match order {
        CompactOrder::Cdc(_) => vec!["__op", "__pos", SEQ_COLUMN],
        CompactOrder::Cursor(cursor) => vec![&cursor.column],
    }
}

impl Changed {
    /// Take in row `at` of the key `hash`; the position of the version that is no longer the latest, if there were two.
    fn take(&mut self, hash: u128, new: Latest) -> Option<(usize, u64)> {
        use std::collections::hash_map::Entry as Slot;
        match self.latest.entry(hash) {
            Slot::Vacant(slot) => {
                slot.insert(new);
                None
            }
            Slot::Occupied(mut slot) => {
                let held = slot.get_mut();
                if (&new.rank, new.at) < (&held.rank, held.at) {
                    return Some(new.at);
                }
                Some(std::mem::replace(held, new).at)
            }
        }
    }

    /// Widen the span to `first`, a value of the first key column.
    fn widen(&mut self, first: &[u8]) {
        match &mut self.span {
            None => self.span = Some((first.into(), first.into())),
            Some((low, _)) if first < &**low => *low = first.into(),
            Some((_, high)) if first > &**high => *high = first.into(),
            Some(_) => {}
        }
    }
}

/// The files of a merge and how their rows are told apart.
pub(crate) struct Sources<'a> {
    pub(crate) place: Place<'a>,
    /// The new parts, each with the number of the run that wrote it.
    pub(crate) changes: &'a [(usize, Part)],
    /// The files whose rows are older than any change.
    pub(crate) older: &'a [String],
    /// The vectors of `older`, by data file.
    pub(crate) vectors: &'a HashMap<String, (i64, &'a Entry)>,
    /// The names `older` may hold a column under.
    pub(crate) names: &'a Names,
    pub(crate) pk: &'a [String],
    pub(crate) order: &'a CompactOrder,
}

/// The rows hidden in each file, by its address.
type Hidden = BTreeMap<String, RoaringTreemap>;

impl Sources<'_> {
    /// Every row the merge hides, for each file whose hidden rows change, and how many of them were visible.
    pub(crate) fn masks(&self) -> Result<(Vec<Mask>, u64)> {
        let rows = rows_in(self.changes.iter().map(|(_, p)| p))?;
        let of = rows.div_ceil(KEYS_AT_ONCE);
        let mut hidden = Hidden::new();
        let mut taken = 0;
        for nth in 0..of {
            taken += self.pass(Share { nth, of }, &mut hidden)?;
        }
        let masks = hidden
            .into_iter()
            .map(|(data_file, rows)| Mask { data_file, rows });
        Ok((masks.collect(), taken))
    }

    /// Hide what the keys of `share` leave behind; how many rows that is.
    fn pass(&self, share: Share, hidden: &mut Hidden) -> Result<u64> {
        let mut changed = Changed::default();
        let mut lost: Vec<RoaringTreemap> = Vec::new();
        for (nth, (run, part)) in self.changes.iter().enumerate() {
            lost.push(RoaringTreemap::new());
            for (nth, row) in self.scan(nth, *run, part, share, &mut changed)? {
                if let Some(rows) = lost.get_mut(nth) {
                    rows.insert(row);
                }
            }
        }
        for gone in changed.latest.values().filter(|l| l.deleted) {
            if let Some(rows) = lost.get_mut(gone.at.0) {
                rows.insert(gone.at.1);
            }
        }
        let mut taken: u64 = 0;
        let parts = self.changes.iter().map(|(_, p)| &p.file.path);
        for (path, rows) in parts.zip(lost).filter(|(_, rows)| !rows.is_empty()) {
            taken += rows.len();
            *hidden.entry(path.clone()).or_default() |= rows;
        }
        let found = map_footers(self.place.store, self.older, |key, uri, meta, _| {
            self.old_versions(key, uri, meta, &changed)
        })?;
        for (path, rows) in self.older.iter().zip(found) {
            let Some(rows) = rows else { continue };
            let held = self.vectors.get(path).map_or(0, |(n, _)| *n);
            let before = hidden
                .get(path)
                .map_or(u64::try_from(held).unwrap_or(0), RoaringTreemap::len);
            let slot = hidden.entry(path.clone()).or_default();
            *slot |= rows;
            taken += slot.len() - before;
        }
        Ok(taken)
    }

    /// Take the rows of `part` that are in `share` into `changed`; the places of the versions a later one replaced.
    fn scan(
        &self,
        nth: usize,
        run: usize,
        part: &Part,
        share: Share,
        changed: &mut Changed,
    ) -> Result<Vec<(usize, u64)>> {
        let mut columns: Vec<&str> = self.pk.iter().map(String::as_str).collect();
        columns.extend(ranking_columns(self.order));
        let mut lost = Vec::new();
        let mut positions = Positions::default();
        let path = part.file.path.as_str();
        batches(
            self.place.store,
            (&part.key, &part.meta),
            (&columns, self.names),
            |_| Ok(true),
            |start, batch| {
                let (keys, firsts) = keys_of(batch, self.pk, path)?;
                let ranks = Ranks::of(batch, self.order, run, path)?;
                for (i, (row, (key, first))) in (start..).zip(keys.iter().zip(&firsts)).enumerate()
                {
                    let hash = hash_of(key.as_ref());
                    if !share.has(hash) {
                        continue;
                    }
                    let (rank, deleted) = ranks.at(i, &mut positions)?;
                    changed.widen(first.as_ref());
                    let new = Latest {
                        rank,
                        at: (nth, row),
                        deleted,
                    };
                    lost.extend(changed.take(hash, new));
                }
                Ok(())
            },
        )?;
        Ok(lost)
    }

    /// The rows of the older file at `key` that hold a changed key, with the ones hidden before; `None` when it hides no new row.
    fn old_versions(
        &self,
        key: &str,
        uri: &str,
        meta: &ParquetMetaData,
        changed: &Changed,
    ) -> Result<Option<RoaringTreemap>> {
        let mut rows = match self.vectors.get(uri) {
            Some((_, vector)) => self.place.hidden(vector)?,
            None => RoaringTreemap::new(),
        };
        let before = rows.len();
        if i64::try_from(before) == Ok(meta.file_metadata().num_rows()) {
            return Ok(None);
        }
        let meta = typed(meta)?;
        let columns: Vec<&str> = self.pk.iter().map(String::as_str).collect();
        let near = |group| self.may_hold(&meta, group, changed);
        batches(
            self.place.store,
            (key, &meta),
            (&columns, self.names),
            near,
            |start, batch| {
                let (keys, _) = keys_of(batch, self.pk, uri)?;
                let found = (start..)
                    .zip(&keys)
                    .filter(|(_, key)| changed.latest.contains_key(&hash_of(key.as_ref())));
                rows.extend(found.map(|(row, _)| row));
                Ok(())
            },
        )
        .with_context(|| format!("looking for old versions in {uri}"))?;
        Ok((rows.len() > before).then_some(rows))
    }

    /// Whether row group `group` can hold a changed key, by the range of its first key column.
    fn may_hold(
        &self,
        meta: &ArrowReaderMetadata,
        group: usize,
        changed: &Changed,
    ) -> Result<bool> {
        let (Some(first), Some((low, high))) = (self.pk.first(), &changed.span) else {
            return Ok(!changed.latest.is_empty());
        };
        let file = meta.metadata();
        let Ok(stats) =
            StatisticsConverter::try_new(first, meta.schema(), file.file_metadata().schema_descr())
        else {
            return Ok(true);
        };
        let of = || std::iter::once(file.row_group(group));
        let (Ok(least), Ok(most), Ok(nulls)) = (
            stats.row_group_mins(of()),
            stats.row_group_maxes(of()),
            stats.row_group_null_counts(of()),
        ) else {
            return Ok(true);
        };
        if least.is_null(0) || most.is_null(0) || nulls != UInt64Array::from(vec![0]) {
            return Ok(true);
        }
        let (least, most) = (as_rows(&[least])?, as_rows(&[most])?);
        Ok(least.row(0).as_ref() <= &**high && most.row(0).as_ref() >= &**low)
    }
}

/// Each of `columns` the file `meta` describes has, as the file spells it and as it is asked for.
fn as_written<'a>(
    meta: &'a ArrowReaderMetadata,
    (columns, names): (&[&'a str], &Names),
) -> Vec<(&'a str, &'a str)> {
    let asked = |f: &Field| columns.iter().find(|c| names.is(f, c));
    let fields = meta.schema().fields().iter();
    fields
        .filter_map(|f| asked(f).map(|c| (f.name().as_str(), *c)))
        .collect()
}

/// `batch`, whose columns are named as `names` say first, named as they say second.
fn named_as_asked(batch: &RecordBatch, names: &[(&str, &str)]) -> Result<RecordBatch> {
    let schema = batch.schema();
    let asked = |own: &str| names.iter().find(|(file, _)| *file == own);
    let fields = schema
        .fields()
        .iter()
        .map(|f| match asked(f.name()) {
            Some((_, name)) => f.as_ref().clone().with_name(*name),
            None => f.as_ref().clone(),
        })
        .collect::<Vec<_>>();
    let schema = ArrowSchema::new_with_metadata(fields, schema.metadata().clone());
    RecordBatch::try_new(Arc::new(schema), batch.columns().to_vec())
        .or_code(&codes::LOAD_STAGING_OBJECT_UNSAFE)
}

/// `each` over the batches of `columns`, known by the table's names, of the row groups `wanted` names of the file at `key`, with the number of the batch's first row in the file.
pub(crate) fn batches(
    store: &GcsStore,
    (key, meta): (&str, &ArrowReaderMetadata),
    columns: (&[&str], &Names),
    wanted: impl Fn(usize) -> Result<bool>,
    mut each: impl FnMut(u64, &RecordBatch) -> Result<()>,
) -> Result<()> {
    let names = as_written(meta, columns);
    let own: Vec<&str> = names.iter().map(|(own, _)| *own).collect();
    let mut start: u64 = 0;
    for (group, held) in meta.metadata().row_groups().iter().enumerate() {
        let mut row = start;
        start += u64::try_from(held.num_rows()).or_code(&codes::LOAD_STAGING_OBJECT_UNSAFE)?;
        if !wanted(group)? {
            continue;
        }
        for batch in column_batches(store, key, meta, group, &own)? {
            let batch = batch.or_code(&codes::LOAD_STAGING_OBJECT_UNSAFE)?;
            let batch = named_as_asked(&batch, &names)?;
            each(row, &batch)?;
            row += u64::try_from(batch.num_rows()).or_code(&codes::INTERNAL_LOAD_INVARIANT)?;
        }
    }
    Ok(())
}

/// The rows of `held` no vector hides that hold NULL in `column`, or are in a file without it.
pub(crate) fn visible_nulls(place: Place<'_>, held: &Held, column: &str) -> Result<u64> {
    let (names, vectors) = (Names::of(&held.metadata)?, vectors_of(Some(held)));
    let files: Vec<String> = held.paths().map(str::to_string).collect();
    let in_file = |key: &str, uri: &str, meta: &ParquetMetaData| {
        let hidden = match vectors.get(uri) {
            Some((_, vector)) => place.hidden(vector)?,
            None => RoaringTreemap::new(),
        };
        let meta = typed(meta)?;
        let asked = (&[column][..], &names);
        if as_written(&meta, asked).is_empty() {
            let rows = meta.metadata().file_metadata().num_rows();
            return Ok(crate::scalar::count_u64(rows) - hidden.len());
        }
        let mut nulls = 0;
        batches(
            place.store,
            (key, &meta),
            asked,
            |_| Ok(true),
            |start, batch| {
                let values = self::column(batch, column, uri)?;
                let empty = (start..).zip(0..values.len());
                nulls += empty
                    .filter(|(row, i)| values.is_null(*i) && !hidden.contains(*row))
                    .map(|_| 1)
                    .sum::<u64>();
                Ok(())
            },
        )?;
        Ok(nulls)
    };
    let found = map_footers(place.store, &files, |key, uri, meta, _| {
        in_file(key, uri, meta).with_context(|| format!("counting the NULLs of {uri}"))
    })?;
    Ok(found.iter().sum())
}

/// The vectors `held` has, by data file, each with the number of rows it hides.
pub(crate) fn vectors_of(held: Option<&Held>) -> HashMap<String, (i64, &Entry)> {
    let entries = held.map_or(&[][..], |h| &h.vectors).iter();
    entries
        .filter_map(|e| {
            let file = e.data_file.referenced_data_file.clone()?;
            Some((file, (e.data_file.record_count, e)))
        })
        .collect()
}

#[cfg(test)]
mod tests;
