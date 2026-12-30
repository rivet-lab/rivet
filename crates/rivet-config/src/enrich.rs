use crate::scalar::to_u32;
use anyhow::OrCode as _;
use std::sync::Arc;

use arrow::array::{ArrayRef, Int64Array, TimestampMicrosecondArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use arrow::record_batch::RecordBatch;

use crate::config::{MetaColumns, RowHash};
use crate::error::Result;

pub const COL_EXPORTED_AT: &str = "_rivet_exported_at";
pub const COL_ROW_HASH: &str = "_rivet_row_hash";

/// The soft-delete flag column the view exposes: `true` when the latest change for a PK was a delete.
pub const DELETE_FLAG_COLUMN: &str = "__is_deleted";

/// The identity of the row hash's rendering, recorded next to the data; any change to the canonical bytes takes a new id, and an old one is never reused.
pub const ROW_HASH_RENDER_ID: &str = "xxh3-128-i64-arrow-display-us-v2";

/// What a run's [`COL_ROW_HASH`] column actually covers, travelling with the
/// data in the run manifest and the journal.
///
/// Without it a reader can only probe that the column EXISTS, and existence
/// says nothing about coverage: a hash over `(id, status)` compared against a
/// re-extraction of `(id, status, amount)` is a valid-looking column that
/// silently attests a different text.
///
/// The coverage is recorded as the SPEC, not as a resolved list. `row_hash:
/// true` means "every column this part projects", and the part's schema is in
/// the part — resolving it here would duplicate a fact the data already
/// carries, and would go stale the moment the projection changes.
#[derive(
    Debug, serde::Deserialize, serde::Serialize, schemars::JsonSchema, Clone, PartialEq, Eq,
)]
pub struct RowHashContract {
    /// The materialized column's name (always [`COL_ROW_HASH`] today; recorded
    /// rather than assumed so a reader never has to guess).
    pub column: String,
    /// The declared coverage, exactly as configured.
    pub covered: RowHash,
    /// The rendering's identity — see [`ROW_HASH_RENDER_ID`].
    pub render: String,
}

impl RowHashContract {
    /// The contract for a run's `meta_columns.row_hash`, or `None` when no hash column is written.
    pub fn of(spec: &RowHash) -> Option<Self> {
        spec.enabled().then(|| Self {
            column: COL_ROW_HASH.to_string(),
            covered: spec.clone(),
            render: ROW_HASH_RENDER_ID.to_string(),
        })
    }
}

/// Extend an Arrow schema with the columns rivet adds, in [`enrich_batch`]'s order; refuses a `row_hash` column the export does not project, unless the schema is the empty one of a result with no rows.
pub fn enrich_schema(schema: &SchemaRef, meta: &MetaColumns) -> Result<SchemaRef> {
    if !meta.exported_at
        && !meta.row_hash.enabled()
        && meta.cdc_snapshot_pos.is_none()
        && !meta.deleted_flag
    {
        return Ok(schema.clone());
    }
    let describes_columns = !schema.fields().is_empty();
    if seeded!("row-hash-refuses-an-empty-table", true, describes_columns) {
        row_hash_columns(schema, &meta.row_hash)?;
    }
    let mut fields: Vec<Arc<Field>> = schema.fields().iter().cloned().collect();
    if meta.exported_at {
        fields.push(Arc::new(Field::new(
            COL_EXPORTED_AT,
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
        )));
    }
    if meta.cdc_snapshot_pos.is_some() {
        fields.push(Arc::new(Field::new("__pos", DataType::Utf8, false)));
        fields.push(Arc::new(Field::new("__seq", DataType::Int64, false)));
    }
    if meta.deleted_flag {
        fields.push(Arc::new(Field::new(
            DELETE_FLAG_COLUMN,
            DataType::Boolean,
            false,
        )));
    }
    if meta.row_hash.enabled() {
        fields.push(Arc::new(Field::new(COL_ROW_HASH, DataType::Int64, false)));
    }
    let (source, added) = fields.split_at(schema.fields().len());
    refuse_added_name(
        source.iter().map(|f| f.name().as_str()),
        added.iter().map(|f| f.name().as_str()),
        "rename it in a `query:` (select it under another alias) or turn that meta column off",
    )?;
    Ok(Arc::new(Schema::new(fields)))
}

/// The columns `_rivet_row_hash` covers on a change stream over `available`, none when it is off; a missing column, or a source column of that name, is refused.
pub fn stream_hash_columns(available: &[String], spec: &RowHash) -> Result<Vec<String>> {
    if !spec.enabled() {
        return Ok(Vec::new());
    }
    let names = available.iter().map(String::as_str);
    let added = [COL_ROW_HASH].into_iter();
    if seeded!("stream-writes-the-row-hash-twice", false, true) {
        refuse_added_name(
            names,
            added,
            "a change stream cannot rename it: rename it at the source, or turn \
             `meta_columns.row_hash` off",
        )?;
    }
    row_hash_columns_of(available, spec)
}

/// Refuse a source column named, in any letter case, like a column rivet adds.
fn refuse_added_name<'a>(
    source: impl Iterator<Item = &'a str> + Clone,
    added: impl Iterator<Item = &'a str>,
    way_out: &str,
) -> Result<()> {
    for name in added {
        if let Some(src) = source.clone().find(|s| s.eq_ignore_ascii_case(name)) {
            crate::rivet_bail!(
                crate::error::codes::CONFIG_META_COLUMN_COLLISION,
                "source column '{src}' collides with the '{name}' column rivet adds — {way_out}"
            );
        }
    }
    Ok(())
}

/// Add rivet's columns to a RecordBatch, in [`enrich_schema`]'s order; `exported_at_us` is one UTC microsecond timestamp for all rows.
pub fn enrich_batch(
    batch: &RecordBatch,
    meta: &MetaColumns,
    enriched_schema: &SchemaRef,
    exported_at_us: i64,
) -> Result<RecordBatch> {
    if !meta.exported_at
        && !meta.row_hash.enabled()
        && meta.cdc_snapshot_pos.is_none()
        && !meta.deleted_flag
    {
        return Ok(batch.clone());
    }

    let n = batch.num_rows();
    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();

    if meta.exported_at {
        let ts_array =
            TimestampMicrosecondArray::from(vec![Some(exported_at_us); n]).with_timezone("UTC");
        columns.push(Arc::new(ts_array));
    }

    if let Some(pos) = meta.cdc_snapshot_pos.as_deref() {
        columns.push(Arc::new(arrow::array::StringArray::from(vec![
            Some(pos);
            n
        ])));
        columns.push(Arc::new(arrow::array::Int64Array::from(vec![-1i64; n])));
    }

    if meta.deleted_flag {
        columns.push(Arc::new(arrow::array::BooleanArray::from(vec![false; n])));
    }

    if meta.row_hash.enabled() {
        let names = row_hash_columns(&batch.schema(), &meta.row_hash)?;
        columns.push(row_hash_array(batch, &names)?);
    }

    RecordBatch::try_new(enriched_schema.clone(), columns)
        .or_code(&crate::error::codes::INTERNAL_TYPE_BUILDER)
}

/// The columns `_rivet_row_hash` covers, in projection order for `row_hash: true`; a declared name outside the projection is refused.
pub(crate) fn row_hash_columns(schema: &SchemaRef, spec: &RowHash) -> Result<Vec<String>> {
    let available: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
    row_hash_columns_of(&available, spec)
}

/// [`row_hash_columns`] over a bare name list, for the CDC seam, where "all columns" means the data columns without `__op`/`__pos`/`__seq`.
pub(crate) fn row_hash_columns_of(available: &[String], spec: &RowHash) -> Result<Vec<String>> {
    let Some(declared) = spec.declared() else {
        return Ok(available.to_vec());
    };
    for name in declared {
        if !available.iter().any(|a| a == name) {
            crate::rivet_bail!(
                crate::error::codes::CONFIG_ROW_HASH_INVALID,
                "meta_columns.row_hash names column '{name}', which this export does not \
                 project. Available: {}",
                available.join(", ")
            );
        }
    }
    Ok(declared.to_vec())
}

/// The `_rivet_row_hash` column for a batch, over an already-resolved column set; both sinks compute it here.
pub fn row_hash_array(batch: &RecordBatch, cols: &[String]) -> Result<ArrayRef> {
    let idx: Vec<usize> = cols
        .iter()
        .map(|c| {
            batch.schema().index_of(c).map_err(|_absent| {
                crate::error::coded(
                    crate::error::codes::INTERNAL_RUN_INVARIANT,
                    format!("row_hash: column '{c}' vanished from the batch schema"),
                )
            })
        })
        .collect::<Result<Vec<_>>>()?;
    hash_column(batch, batch.num_rows(), &idx).map(|a| -> ArrayRef { Arc::new(a) })
}

/// Absent value at any depth, distinct from a present value of length zero ([`TAG_PRESENT`] with a zero length).
const TAG_NULL: u8 = 0x00;
const TAG_PRESENT: u8 = 0x01;

/// Whether a type is a container, whose canonical form is built from its children because Arrow's display text is lossy for it.
fn is_container(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::List(_)
            | DataType::LargeList(_)
            | DataType::ListView(_)
            | DataType::LargeListView(_)
            | DataType::FixedSizeList(_, _)
            | DataType::Struct(_)
            | DataType::Map(_, _)
            | DataType::Union(_, _)
            | DataType::RunEndEncoded(_, _)
    )
}

/// Append one leaf cell: presence tag, then the rendered length, then the bytes, so no value can imitate a field boundary or absence.
fn write_leaf(
    buf: &mut Vec<u8>,
    array: &dyn arrow::array::Array,
    fmt: &arrow::util::display::ArrayFormatter<'_>,
    row: usize,
    who: Who<'_>,
) -> Result<()> {
    use std::io::Write as IoWrite;
    if array.is_null(row) {
        buf.push(TAG_NULL);
        return Ok(());
    }
    buf.push(TAG_PRESENT);
    let len_at = buf.len();
    buf.extend_from_slice(&0u32.to_le_bytes());
    write!(buf, "{}", fmt.value(row)).map_err(|e| who.unrendered(array.data_type(), &e))?;
    let len = to_u32(buf.len() - len_at - 4);
    let slot = buf.get_mut(len_at..).and_then(<[u8]>::first_chunk_mut);
    *slot.ok_or_else(|| {
        crate::error::coded(
            crate::error::codes::INTERNAL_RUN_INVARIANT,
            format!("row_hash: no room for a cell length at byte {len_at}"),
        )
    })? = len.to_le_bytes();
    Ok(())
}

/// Which gate is canonicalizing a cell; it decides the refusal's label and remedy.
#[derive(Clone, Copy, Debug)]
pub(crate) enum CanonUse {
    RowHash,
    Unique,
}

impl CanonUse {
    /// The config knob a refusal names first.
    fn label(self) -> &'static str {
        match self {
            CanonUse::RowHash => "row_hash",
            CanonUse::Unique => "quality.unique_columns",
        }
    }

    /// How the operator gets past a refusal for this gate.
    fn remedy(self) -> &'static str {
        match self {
            CanonUse::RowHash => {
                "Declare the covered set without it — `meta_columns.row_hash: [col, ...]` — \
                 or leave `row_hash` off for this export."
            }
            CanonUse::Unique => "Remove it from `quality.unique_columns`.",
        }
    }
}

/// The column a refusal names and the gate that asked.
#[derive(Clone, Copy)]
struct Who<'a> {
    column: &'a str,
    by: CanonUse,
}

impl Who<'_> {
    /// The refusal of a column Arrow cannot render as text.
    fn unrendered(self, data_type: &DataType, cause: &dyn std::fmt::Display) -> anyhow::Error {
        crate::error::coded(
            crate::error::codes::CONFIG_CANON_TYPE_UNSUPPORTED,
            format!(
                "{}: column '{}' has type {data_type} which Arrow cannot render, so it cannot be \
                 hashed ({cause}). {}",
                self.by.label(),
                self.column,
                self.by.remedy()
            ),
        )
    }
}

static CANON_OPTIONS: arrow::util::display::FormatOptions<'static> =
    arrow::util::display::FormatOptions::new();

/// One column's injective cell encoder, with a scalar column's formatter built once.
pub(crate) struct CanonColumn<'a> {
    array: &'a dyn arrow::array::Array,
    who: Who<'a>,
    top: Top<'a>,
}

/// A scalar column renders through its hoisted formatter; a container recurses.
enum Top<'a> {
    Scalar(arrow::util::display::ArrayFormatter<'a>),
    Container,
}

impl<'a> CanonColumn<'a> {
    /// Bind one column, refusing up front a scalar type Arrow cannot render.
    pub(crate) fn new(
        array: &'a dyn arrow::array::Array,
        column: &'a str,
        by: CanonUse,
    ) -> Result<Self> {
        let who = Who { column, by };
        let top = if is_container(array.data_type()) {
            Top::Container
        } else {
            Top::Scalar(leaf_formatter(array, who, &CANON_OPTIONS)?)
        };
        Ok(Self { array, who, top })
    }

    /// Append one cell's canonical bytes to `buf`.
    pub(crate) fn write(&self, buf: &mut Vec<u8>, row: usize) -> Result<()> {
        match &self.top {
            Top::Scalar(fmt) => write_leaf(buf, self.array, fmt, row, self.who),
            Top::Container => write_canon(buf, self.array, row, self.who, &CANON_OPTIONS),
        }
    }
}

/// Append the canonical form of one cell, recursing into containers; `who` names the column in a refusal.
fn write_canon(
    buf: &mut Vec<u8>,
    array: &dyn arrow::array::Array,
    row: usize,
    who: Who<'_>,
    options: &arrow::util::display::FormatOptions<'_>,
) -> Result<()> {
    use arrow::array::{FixedSizeListArray, LargeListArray, ListArray, MapArray, StructArray};

    if !is_container(array.data_type()) {
        let fmt = leaf_formatter(array, who, options)?;
        return write_leaf(buf, array, &fmt, row, who);
    }
    if array.is_null(row) {
        buf.push(TAG_NULL);
        return Ok(());
    }
    buf.push(TAG_PRESENT);
    #[expect(clippy::wildcard_enum_match_arm)]
    match array.data_type() {
        DataType::List(_) => {
            let a = downcast::<ListArray>(array, who)?;
            write_elements(buf, a.value(row).as_ref(), who, options)
        }
        DataType::LargeList(_) => {
            let a = downcast::<LargeListArray>(array, who)?;
            write_elements(buf, a.value(row).as_ref(), who, options)
        }
        DataType::FixedSizeList(_, _) => {
            let a = downcast::<FixedSizeListArray>(array, who)?;
            write_elements(buf, a.value(row).as_ref(), who, options)
        }
        DataType::Map(_, _) => {
            let a = downcast::<MapArray>(array, who)?;
            let entries = a.value(row);
            write_elements(buf, &entries, who, options)
        }
        DataType::Struct(_) => {
            let a = downcast::<StructArray>(array, who)?;
            for child in a.columns() {
                write_canon(buf, child.as_ref(), row, who, options)?;
            }
            Ok(())
        }
        other => crate::rivet_bail!(
            crate::error::codes::CONFIG_CANON_TYPE_UNSUPPORTED,
            "{}: column '{}' has type {other}, for which rivet has no canonical form, so \
             comparing it could attest that different values are equal. {}",
            who.by.label(),
            who.column,
            who.by.remedy()
        ),
    }
}

/// Append a length-prefixed sequence of cells (one list cell's elements or one map cell's entries); the count is written even when zero.
fn write_elements(
    buf: &mut Vec<u8>,
    elements: &dyn arrow::array::Array,
    who: Who<'_>,
    options: &arrow::util::display::FormatOptions<'_>,
) -> Result<()> {
    buf.extend_from_slice(&to_u32(elements.len()).to_le_bytes());
    if is_container(elements.data_type()) {
        for i in 0..elements.len() {
            write_canon(buf, elements, i, who, options)?;
        }
        return Ok(());
    }
    let fmt = leaf_formatter(elements, who, options)?;
    for i in 0..elements.len() {
        write_leaf(buf, elements, &fmt, i, who)?;
    }
    Ok(())
}

fn leaf_formatter<'a>(
    array: &'a dyn arrow::array::Array,
    who: Who<'_>,
    options: &'a arrow::util::display::FormatOptions<'_>,
) -> Result<arrow::util::display::ArrayFormatter<'a>> {
    arrow::util::display::ArrayFormatter::try_new(array, options)
        .map_err(|e| who.unrendered(array.data_type(), &e))
}

fn downcast<'a, T: 'static>(array: &'a dyn arrow::array::Array, who: Who<'_>) -> Result<&'a T> {
    array.as_any().downcast_ref::<T>().ok_or_else(|| {
        crate::error::coded(
            crate::error::codes::INTERNAL_RUN_INVARIANT,
            format!(
                "{}: column '{}' declares {} but its array is a different kind — refusing \
             rather than hashing a value read as the wrong shape",
                who.by.label(),
                who.column,
                array.data_type()
            ),
        )
    })
}

/// Compute deterministic 64-bit xxh3 hashes over `cols` for all rows in a batch; a column that cannot be rendered fails the run.
fn hash_column(batch: &RecordBatch, n: usize, cols: &[usize]) -> Result<Int64Array> {
    use xxhash_rust::xxh3::xxh3_128;

    let names: Vec<String> = cols
        .iter()
        .map(|&i| batch.schema().field(i).name().clone())
        .collect();
    let canons: Vec<CanonColumn<'_>> = cols
        .iter()
        .zip(&names)
        .map(|(&i, name)| CanonColumn::new(batch.column(i).as_ref(), name, CanonUse::RowHash))
        .collect::<Result<Vec<_>>>()?;

    let mut buf = Vec::with_capacity(256);
    let mut hashes = Vec::with_capacity(n);
    for row in 0..n {
        buf.clear();
        for canon in &canons {
            canon.write(&mut buf, row)?;
        }
        let h = xxh3_128(&buf).to_le_bytes();
        hashes.push(h.first_chunk().map_or(0, |low| i64::from_le_bytes(*low)));
    }
    Ok(Int64Array::from(hashes))
}

#[cfg(test)]
mod tests {
    use crate::config::{MetaColumns, RowHash};
    use crate::enrich::{
        COL_EXPORTED_AT, COL_ROW_HASH, DELETE_FLAG_COLUMN, ROW_HASH_RENDER_ID, RowHashContract,
        enrich_batch, enrich_schema, row_hash_array, row_hash_columns, row_hash_columns_of,
        stream_hash_columns,
    };
    use arrow::array::{ArrayRef, Int64Array, StringArray, TimestampMicrosecondArray};
    use arrow::datatypes::{DataType, Schema, SchemaRef, TimeUnit};
    use arrow::record_batch::RecordBatch;
    use std::sync::Arc;

    /// A source column named like any meta column, `__is_deleted` included, is refused before the first batch.
    #[test]
    fn a_source_column_named_like_any_meta_column_is_refused_before_writing() {
        let all_on = MetaColumns {
            exported_at: true,
            row_hash: RowHash::All(true),
            cdc_snapshot_pos: Some("p".into()),
            deleted_flag: true,
        };
        for name in [
            COL_ROW_HASH,
            COL_EXPORTED_AT,
            "__pos",
            "__seq",
            DELETE_FLAG_COLUMN,
            "_RIVET_ROW_HASH",
        ] {
            let schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new(name, DataType::Utf8, true),
            ]));
            let err = enrich_schema(&schema, &all_on).unwrap_err();
            crate::error::assert_coded(&err, "RIVET_CONFIG_META_COLUMN_COLLISION", 1);
            let err = err.to_string();
            assert!(
                err.contains(&format!("source column '{name}' collides"))
                    && err.contains("rename it in a `query:`"),
                "{name}: {err}"
            );
        }
        let clean = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        assert_eq!(enrich_schema(&clean, &all_on).unwrap().fields().len(), 6);
    }

    #[test]
    fn a_deleted_flag_leg_writes_a_constant_false_column() {
        use arrow::array::{Array as _, BooleanArray, Int64Array};
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let meta = MetaColumns {
            deleted_flag: true,
            ..MetaColumns::default()
        };
        let enriched = enrich_schema(&schema, &meta).unwrap();
        assert_eq!(enriched.fields().len(), 2);
        assert_eq!(enriched.field(1).name(), DELETE_FLAG_COLUMN);
        assert_eq!(enriched.field(1).data_type(), &DataType::Boolean);
        let out = enrich_batch(&batch, &meta, &enriched, 0).unwrap();
        let flags = out
            .column(1)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("bool column");
        assert_eq!(flags.len(), 3);
        assert!(
            (0..3).all(|i| !flags.value(i)),
            "every baseline row is live"
        );
    }
    use arrow::datatypes::Field;

    /// A timestamp whose timezone is a name (`UTC`, the only form rivet produces) hashes instead of being refused.
    #[test]
    fn row_hash_covers_a_named_timezone_timestamp() {
        use arrow::array::TimestampMicrosecondArray;
        let ts = TimestampMicrosecondArray::from(vec![Some(1_700_000_000_000_000i64), Some(1i64)])
            .with_timezone("UTC".to_string());
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "action_date",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true,
            ),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![1, 2])), Arc::new(ts)],
        )
        .unwrap();

        let hashes = row_hash_array(&batch, &["id".to_string(), "action_date".to_string()]).expect(
            "a named-timezone timestamp must hash — if this is an Arrow render error, the \
                 `chrono-tz` feature has been dropped from the arrow dependency",
        );
        let h = hashes.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_ne!(
            h.value(0),
            h.value(1),
            "rows differing only in the timestamp collided — the column did not reach the hash"
        );
    }

    fn sample_batch() -> (SchemaRef, RecordBatch) {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec![
                    Some("alice"),
                    None,
                    Some("charlie"),
                ])),
            ],
        )
        .unwrap();
        (schema, batch)
    }

    /// `enrich_schema` and `enrich_batch` add the meta columns in one pinned order.
    #[test]
    fn meta_column_order_is_pinned() {
        let (schema, batch) = sample_batch();
        let meta = MetaColumns {
            exported_at: true,
            row_hash: RowHash::All(true),
            cdc_snapshot_pos: None,
            deleted_flag: false,
        };
        let enriched = enrich_schema(&schema, &meta).unwrap();
        assert_eq!(
            enriched
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect::<Vec<_>>(),
            vec!["id", "name", COL_EXPORTED_AT, COL_ROW_HASH]
        );
        enrich_batch(&batch, &meta, &enriched, 0).unwrap();
    }

    /// The hash covers source columns only, never the meta columns written beside them.
    #[test]
    fn the_row_hash_ignores_the_meta_columns_it_ships_beside() {
        let (_, batch) = sample_batch();
        let without = row_hashes(
            &MetaColumns {
                exported_at: false,
                row_hash: RowHash::All(true),
                cdc_snapshot_pos: None,
                deleted_flag: false,
            },
            &batch,
        );
        let with = row_hashes(
            &MetaColumns {
                exported_at: true,
                row_hash: RowHash::All(true),
                cdc_snapshot_pos: None,
                deleted_flag: false,
            },
            &batch,
        );
        assert_eq!(without, with);
    }

    /// The contract records the declared spec (`true` stays "every column") and the render id.
    #[test]
    fn the_contract_records_the_spec_and_a_render_id() {
        assert_eq!(RowHashContract::of(&RowHash::All(false)), None);
        let c = RowHashContract::of(&RowHash::All(true)).unwrap();
        assert_eq!(c.column, COL_ROW_HASH);
        assert_eq!(c.covered, RowHash::All(true));
        assert_eq!(c.render, ROW_HASH_RENDER_ID);

        let declared = RowHash::Columns(vec!["status".into(), "amount".into()]);
        let c = RowHashContract::of(&declared).unwrap();
        assert_eq!(c.covered, declared);
        assert_ne!(
            RowHashContract::of(&RowHash::Columns(vec!["a".into(), "b".into()])),
            RowHashContract::of(&RowHash::Columns(vec!["b".into(), "a".into()])),
            "column order changes every hash, so it must survive into the contract"
        );
    }

    fn row_hashes(meta: &MetaColumns, batch: &RecordBatch) -> Vec<i64> {
        let schema = enrich_schema(&batch.schema(), meta).unwrap();
        let out = enrich_batch(batch, meta, &schema, 0).unwrap();
        let a = out
            .column_by_name(COL_ROW_HASH)
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        (0..a.len()).map(|i| a.value(i)).collect()
    }

    fn meta_rh(spec: RowHash) -> MetaColumns {
        MetaColumns {
            exported_at: false,
            row_hash: spec,
            cdc_snapshot_pos: None,
            deleted_flag: false,
        }
    }

    /// The snapshot stamp appends a constant `__pos` (the anchor string) and `__seq = -1` to every row.
    #[test]
    fn cdc_snapshot_stamp_appends_constant_pos_and_seq() {
        let (schema, batch) = sample_batch();
        let meta = MetaColumns {
            exported_at: false,
            row_hash: RowHash::All(false),
            cdc_snapshot_pos: Some(r#"{"file":"binlog.000007","pos":42}"#.into()),
            deleted_flag: false,
        };
        let enriched = enrich_schema(&schema, &meta).unwrap();
        assert_eq!(
            enriched.fields().len(),
            schema.fields().len() + 2,
            "__pos + __seq"
        );
        let out = enrich_batch(&batch, &meta, &enriched, 0).unwrap();
        let pos = out
            .column_by_name("__pos")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let seq = out
            .column_by_name("__seq")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for i in 0..out.num_rows() {
            assert_eq!(pos.value(i), r#"{"file":"binlog.000007","pos":42}"#);
            assert_eq!(
                seq.value(i),
                -1,
                "must LOSE an exact-anchor tie to any change"
            );
        }
    }

    /// `row_hash: true` covers every column, in projection order.
    #[test]
    fn row_hash_true_still_covers_every_column() {
        let (schema, batch) = sample_batch();
        assert_eq!(
            row_hash_columns(&schema, &RowHash::All(true)).unwrap(),
            vec!["id", "name"]
        );
        assert_eq!(
            row_hashes(&meta_rh(RowHash::All(true)), &batch),
            row_hashes(
                &meta_rh(RowHash::Columns(vec!["id".into(), "name".into()])),
                &batch
            ),
            "naming every column must equal asking for all of them"
        );
    }

    /// A column outside the declared set does not move the hash.
    #[test]
    fn a_declared_set_narrows_what_the_hash_attests() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]));
        let mk = |name: &str| {
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(vec![1])),
                    Arc::new(StringArray::from(vec![Some(name)])),
                ],
            )
            .unwrap()
        };
        let id_only = meta_rh(RowHash::Columns(vec!["id".into()]));
        assert_eq!(
            row_hashes(&id_only, &mk("alice")),
            row_hashes(&id_only, &mk("bob")),
            "a column outside the declared set must not move the hash"
        );
        let both = meta_rh(RowHash::All(true));
        assert_ne!(
            row_hashes(&both, &mk("alice")),
            row_hashes(&both, &mk("bob")),
            "...and inside it, it must"
        );
    }

    /// Column order is part of what is hashed, so a reorder changes the value.
    #[test]
    fn declared_order_changes_the_hash() {
        let (_, batch) = sample_batch();
        assert_ne!(
            row_hashes(
                &meta_rh(RowHash::Columns(vec!["id".into(), "name".into()])),
                &batch
            ),
            row_hashes(
                &meta_rh(RowHash::Columns(vec!["name".into(), "id".into()])),
                &batch
            ),
        );
    }

    /// A declared column that is not projected is refused, with the available list.
    #[test]
    fn an_unprojected_column_is_refused_with_the_available_list() {
        let (schema, _) = sample_batch();
        let err = row_hash_columns(&schema, &RowHash::Columns(vec!["nope".into()]))
            .unwrap_err()
            .to_string();
        assert!(err.contains("nope") && err.contains("id, name"), "{err}");
    }

    /// A result that describes no column passes the `row_hash` list, one that describes others is refused.
    #[test]
    fn a_row_hash_list_passes_over_a_result_without_columns() {
        let meta = MetaColumns {
            row_hash: RowHash::Columns(vec!["id".into()]),
            ..Default::default()
        };
        let empty = enrich_schema(&Arc::new(Schema::empty()), &meta).unwrap();
        assert_eq!(empty.fields().len(), 1);
        let other = Schema::new(vec![Field::new("v", DataType::Int64, true)]);
        let err = enrich_schema(&Arc::new(other), &meta).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_CONFIG_ROW_HASH_INVALID", 1);
    }

    /// A stream hashes the listed columns, nothing when it is off, and refuses a source column named `_rivet_row_hash` in any letter case.
    #[test]
    fn stream_hash_columns_answers_the_list_and_refuses_the_reserved_name() {
        let names = |n: &[&str]| n.iter().map(ToString::to_string).collect::<Vec<_>>();
        let id = RowHash::Columns(names(&["id"]));
        assert_eq!(
            stream_hash_columns(&names(&["id", "v"]), &id).unwrap(),
            ["id"]
        );
        let taken = names(&["id", "_RIVET_Row_Hash"]);
        assert!(
            stream_hash_columns(&taken, &RowHash::All(false))
                .unwrap()
                .is_empty()
        );
        let err = stream_hash_columns(&taken, &id).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_CONFIG_META_COLUMN_COLLISION", 1);
    }

    #[test]
    fn empty_and_duplicate_declared_sets_are_refused() {
        let err = RowHash::Columns(vec![])
            .validate("e")
            .unwrap_err()
            .to_string();
        assert!(err.contains("attests nothing"), "{err}");
        let err = RowHash::Columns(vec!["a".into(), "a".into()])
            .validate("e")
            .unwrap_err()
            .to_string();
        assert!(err.contains("twice"), "{err}");
        RowHash::Columns(vec!["a".into()]).validate("e").unwrap();
        RowHash::All(true).validate("e").unwrap();
    }

    /// The CDC drain and the snapshot leg produce the same hash for the same row, whatever meta columns the batch holds.
    #[test]
    fn cdc_meta_columns_do_not_enter_the_row_hash() {
        let data_only = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]));
        let snapshot = RecordBatch::try_new(
            data_only,
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(StringArray::from(vec![Some("alice")])),
            ],
        )
        .unwrap();

        let with_meta = Arc::new(Schema::new(vec![
            Field::new("__op", DataType::Utf8, false),
            Field::new("__pos", DataType::Utf8, false),
            Field::new("__seq", DataType::Int64, false),
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]));
        let drain = RecordBatch::try_new(
            with_meta,
            vec![
                Arc::new(StringArray::from(vec![Some("insert")])),
                Arc::new(StringArray::from(vec![Some("{\"pos\":7}")])),
                Arc::new(Int64Array::from(vec![7])),
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(StringArray::from(vec![Some("alice")])),
            ],
        )
        .unwrap();

        let data: Vec<String> = vec!["id".into(), "name".into()];
        let read = |b: &RecordBatch| {
            let a = row_hash_array(b, &data).unwrap();
            a.as_any().downcast_ref::<Int64Array>().unwrap().value(0)
        };
        assert_eq!(read(&snapshot), read(&drain));

        assert_eq!(
            row_hash_columns_of(&data, &RowHash::All(true)).unwrap(),
            data
        );
    }

    #[test]
    fn enrich_disabled_is_noop() {
        let (schema, batch) = sample_batch();
        let meta = MetaColumns {
            exported_at: false,
            row_hash: RowHash::All(false),
            cdc_snapshot_pos: None,
            deleted_flag: false,
        };
        let enriched_schema = enrich_schema(&schema, &meta).unwrap();
        assert_eq!(enriched_schema.fields().len(), 2);
        let result = enrich_batch(&batch, &meta, &enriched_schema, 0).unwrap();
        assert_eq!(result.num_columns(), 2);
    }

    #[test]
    fn enrich_exported_at_only() {
        let (schema, batch) = sample_batch();
        let meta = MetaColumns {
            exported_at: true,
            row_hash: RowHash::All(false),
            cdc_snapshot_pos: None,
            deleted_flag: false,
        };
        let enriched_schema = enrich_schema(&schema, &meta).unwrap();
        assert_eq!(enriched_schema.fields().len(), 3);
        assert_eq!(enriched_schema.field(2).name(), COL_EXPORTED_AT);

        let ts = 1_711_612_800_000_000i64;
        let result = enrich_batch(&batch, &meta, &enriched_schema, ts).unwrap();
        assert_eq!(result.num_columns(), 3);
        assert_eq!(result.num_rows(), 3);

        let ts_col = result
            .column(2)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        assert_eq!(ts_col.value(0), ts);
        assert_eq!(ts_col.value(2), ts);
    }

    #[test]
    fn enrich_row_hash_only() {
        let (schema, batch) = sample_batch();
        let meta = MetaColumns {
            exported_at: false,
            row_hash: RowHash::All(true),
            cdc_snapshot_pos: None,
            deleted_flag: false,
        };
        let enriched_schema = enrich_schema(&schema, &meta).unwrap();
        assert_eq!(enriched_schema.field(2).name(), COL_ROW_HASH);
        assert_eq!(*enriched_schema.field(2).data_type(), DataType::Int64);

        let result = enrich_batch(&batch, &meta, &enriched_schema, 0).unwrap();
        let hash_col = result
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();

        assert_ne!(hash_col.value(0), hash_col.value(1));
        assert_ne!(hash_col.value(1), hash_col.value(2));
    }

    #[test]
    fn enrich_both_columns() {
        let (schema, batch) = sample_batch();
        let meta = MetaColumns {
            exported_at: true,
            row_hash: RowHash::All(true),
            cdc_snapshot_pos: None,
            deleted_flag: false,
        };
        let enriched_schema = enrich_schema(&schema, &meta).unwrap();
        assert_eq!(enriched_schema.fields().len(), 4);
        assert_eq!(enriched_schema.field(2).name(), COL_EXPORTED_AT);
        assert_eq!(enriched_schema.field(3).name(), COL_ROW_HASH);

        let result = enrich_batch(&batch, &meta, &enriched_schema, 123456).unwrap();
        assert_eq!(result.num_columns(), 4);
        assert_eq!(result.num_rows(), 3);
    }

    #[test]
    fn hash_is_deterministic() {
        let (schema, batch) = sample_batch();
        let meta = MetaColumns {
            exported_at: false,
            row_hash: RowHash::All(true),
            cdc_snapshot_pos: None,
            deleted_flag: false,
        };
        let enriched_schema = enrich_schema(&schema, &meta).unwrap();

        let r1 = enrich_batch(&batch, &meta, &enriched_schema, 0).unwrap();
        let r2 = enrich_batch(&batch, &meta, &enriched_schema, 0).unwrap();

        let h1 = r1.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
        let h2 = r2.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
        for i in 0..3 {
            assert_eq!(
                h1.value(i),
                h2.value(i),
                "hash should be deterministic for row {i}"
            );
        }
    }

    #[test]
    fn hash_distinguishes_null_from_empty() {
        let schema = Arc::new(Schema::new(vec![Field::new("val", DataType::Utf8, true)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(StringArray::from(vec![None, Some("")]))],
        )
        .unwrap();

        let meta = MetaColumns {
            exported_at: false,
            row_hash: RowHash::All(true),
            cdc_snapshot_pos: None,
            deleted_flag: false,
        };
        let enriched_schema = enrich_schema(&schema, &meta).unwrap();
        let result = enrich_batch(&batch, &meta, &enriched_schema, 0).unwrap();
        let hashes = result
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_ne!(
            hashes.value(0),
            hashes.value(1),
            "NULL and empty string should hash differently"
        );
    }

    /// Hash a batch of two string columns, the smallest fixture that has a field boundary.
    fn two_column_hashes(a: Vec<Option<&str>>, b: Vec<Option<&str>>) -> Vec<i64> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Utf8, true),
            Field::new("b", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                crate::test_arrow::array_ref(StringArray::from(a)),
                crate::test_arrow::array_ref(StringArray::from(b)),
            ],
        )
        .unwrap();
        let meta = meta_rh(RowHash::All(true));
        let es = enrich_schema(&schema, &meta).unwrap();
        let out = enrich_batch(&batch, &meta, &es, 0).unwrap();
        let h = out
            .column(out.num_columns() - 1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        (0..h.len()).map(|i| h.value(i)).collect()
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig {
            cases: 256, ..Default::default()
        })]

        /// Rows differ if and only if their hashes differ, over an alphabet of separators, null markers and container characters.
        #[test]
        fn row_hash_is_injective_over_hostile_two_column_rows(
            a0 in proptest::option::of("[a\x1f\x00,b\"\\[\\]]{0,3}"),
            b0 in proptest::option::of("[a\x1f\x00,b\"\\[\\]]{0,3}"),
            a1 in proptest::option::of("[a\x1f\x00,b\"\\[\\]]{0,3}"),
            b1 in proptest::option::of("[a\x1f\x00,b\"\\[\\]]{0,3}"),
        ) {
            let rows_equal = a0 == a1 && b0 == b1;
            let h = two_column_hashes(
                vec![a0.as_deref(), a1.as_deref()],
                vec![b0.as_deref(), b1.as_deref()],
            );
            if rows_equal {
                proptest::prop_assert_eq!(h[0], h[1], "equal rows must hash equal");
            } else {
                proptest::prop_assert_ne!(
                    h[0], h[1],
                    "DIFFERENT rows hashed equal — the framing let a value forge \
                     a boundary or imitate absence: ({:?},{:?}) vs ({:?},{:?})",
                    a0, b0, a1, b1
                );
            }
        }
    }

    /// A value holding the old `\x1f` separator cannot forge a field boundary.
    #[test]
    fn a_value_containing_the_old_separator_cannot_forge_a_field_boundary() {
        let h = two_column_hashes(
            vec![Some("a\u{1f}"), Some("a")],
            vec![Some("b"), Some("\u{1f}b")],
        );
        assert_ne!(
            h[0], h[1],
            "('a\\x1f','b') and ('a','\\x1fb') are DIFFERENT rows and must not share a hash"
        );
    }

    /// A NULL does not collide with a value whose rendering is the old `\x00` null marker.
    #[test]
    fn hash_distinguishes_null_from_a_value_rendering_as_the_null_marker() {
        let h = two_column_hashes(vec![None, Some("\u{0}")], vec![Some("x"), Some("x")]);
        assert_ne!(
            h[0], h[1],
            "NULL and the one-NUL-byte string must not share a hash"
        );
    }

    /// Where the field boundary falls matters when the concatenated content is identical: ("ab","c") vs ("a","bc").
    #[test]
    fn hash_distinguishes_where_the_field_boundary_falls() {
        let h = two_column_hashes(vec![Some("ab"), Some("a")], vec![Some("c"), Some("bc")]);
        assert_ne!(
            h[0], h[1],
            "('ab','c') and ('a','bc') are DIFFERENT rows and must not share a hash"
        );
    }

    /// An array column hashes by its elements, not by Arrow's display text, which renders `[NULL]`, `[""]` and `[]` alike.
    #[test]
    fn an_array_column_hashes_injectively_not_by_its_display_text() {
        use arrow::array::{ListBuilder, StringBuilder};
        let mut b = ListBuilder::new(StringBuilder::new());
        b.values().append_null();
        b.append(true);
        b.values().append_value("");
        b.append(true);
        b.append(true);
        b.values().append_value("a, b");
        b.append(true);
        b.values().append_value("a");
        b.values().append_value("b");
        b.append(true);
        b.append(false);
        let arr = crate::test_arrow::array_ref(b.finish());

        let schema = Arc::new(Schema::new(vec![Field::new(
            "tags",
            arr.data_type().clone(),
            true,
        )]));
        let batch = RecordBatch::try_new(schema.clone(), vec![arr]).unwrap();
        let meta = meta_rh(RowHash::All(true));
        let es = enrich_schema(&schema, &meta).unwrap();
        let out = enrich_batch(&batch, &meta, &es, 0).expect("an array column is hashable");
        let h = out
            .column(out.num_columns() - 1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let got: Vec<i64> = (0..6).map(|i| h.value(i)).collect();

        let mut uniq = got.clone();
        uniq.sort_unstable();
        uniq.dedup();
        assert_eq!(
            uniq.len(),
            6,
            "all six array shapes are DIFFERENT values and must hash differently — \
             [NULL], [\"\"], [], [\"a, b\"], [\"a\",\"b\"], NULL; got {got:?}"
        );
    }

    /// A struct column is framed per field: moving content between fields, or a NULL for an empty string, changes the hash.
    #[test]
    fn a_struct_column_distinguishes_its_fields_and_their_nulls() {
        use arrow::array::StructArray;
        let f = |name: &str, v: Vec<Option<&str>>| {
            (
                Arc::new(Field::new(name, DataType::Utf8, true)),
                crate::test_arrow::array_ref(StringArray::from(v)),
            )
        };
        let arr = crate::test_arrow::array_ref(StructArray::from(vec![
            f("a", vec![Some("x"), Some("x"), Some("")]),
            f("b", vec![Some(""), None, Some("x")]),
        ]));

        let schema = Arc::new(Schema::new(vec![Field::new(
            "meta",
            arr.data_type().clone(),
            true,
        )]));
        let batch = RecordBatch::try_new(schema.clone(), vec![arr]).unwrap();
        let meta = meta_rh(RowHash::All(true));
        let es = enrich_schema(&schema, &meta).unwrap();
        let out = enrich_batch(&batch, &meta, &es, 0).expect("a struct column is hashable");
        let h = out
            .column(out.num_columns() - 1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let got: Vec<i64> = (0..3).map(|i| h.value(i)).collect();
        let mut uniq = got.clone();
        uniq.sort_unstable();
        uniq.dedup();
        assert_eq!(
            uniq.len(),
            3,
            "an empty field, a NULL field and content moved between fields are three \
             different rows; got {got:?}"
        );
    }

    /// The rendering equals literals pinned beside [`ROW_HASH_RENDER_ID`]; a change re-pins the literals and bumps the id in one commit.
    #[test]
    fn the_rendering_is_pinned_to_literals_and_to_its_render_id() {
        let h = two_column_hashes(vec![Some("a"), None], vec![Some("b"), Some("")]);
        assert_eq!(
            h,
            vec![
                -7_527_003_277_948_829_337_i64,
                -5_099_907_639_937_407_564_i64
            ],
            "the row-hash rendering changed — bump ROW_HASH_RENDER_ID and re-pin these \
             literals together, never one without the other"
        );
        assert_eq!(
            ROW_HASH_RENDER_ID, "xxh3-128-i64-arrow-display-us-v2",
            "the render id must change whenever the rendering above does"
        );
    }

    /// A row_hash refusal names its own knob and remedy, not the uniqueness gate's.
    #[test]
    fn a_row_hash_refusal_names_row_hash_and_its_covered_set_remedy() {
        use arrow::array::TimestampMicrosecondArray;
        let arr: ArrayRef = Arc::new(
            TimestampMicrosecondArray::from(vec![1i64]).with_timezone("Mars/Olympus".to_string()),
        );
        let schema = Arc::new(Schema::new(vec![Field::new(
            "seen_at",
            arr.data_type().clone(),
            false,
        )]));
        let batch = RecordBatch::try_new(schema, vec![arr]).unwrap();
        let msg = format!(
            "{:#}",
            row_hash_array(&batch, &["seen_at".into()]).unwrap_err()
        );
        assert!(
            msg.starts_with("row_hash: column 'seen_at'")
                && msg.ends_with(
                    "Declare the covered set without it — `meta_columns.row_hash: [col, ...]` \
                     — or leave `row_hash` off for this export."
                ),
            "{msg}"
        );
    }
}

#[cfg(test)]
mod error_code_tests {
    use std::sync::Arc;

    #[test]
    fn a_column_with_no_canonical_form_and_a_vanished_column_carry_their_codes() {
        use arrow::array::{ArrayRef, Int32Array, UnionArray};
        use arrow::datatypes::{DataType, Field, Schema, UnionFields};
        let fields: UnionFields = [(0i8, Arc::new(Field::new("a", DataType::Int32, false)))]
            .into_iter()
            .collect();
        let children: Vec<ArrayRef> = vec![Arc::new(Int32Array::from(vec![1, 2]))];
        let union = UnionArray::try_new(
            fields.clone(),
            arrow::buffer::ScalarBuffer::from(vec![0i8, 0]),
            None,
            children,
        )
        .unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "u",
            DataType::Union(fields, arrow::datatypes::UnionMode::Sparse),
            false,
        )]));
        let batch =
            arrow::record_batch::RecordBatch::try_new(schema, vec![Arc::new(union)]).unwrap();
        let err = crate::enrich::row_hash_array(&batch, &["u".to_string()]).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_CONFIG_CANON_TYPE_UNSUPPORTED", 1);
        let err = crate::enrich::row_hash_array(&batch, &["gone".to_string()]).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_INTERNAL_RUN_INVARIANT", 6);
    }
}
