//! The NULL lists of a staged Parquet part, read from the list columns' chunks by ranged GETs.

use crate::destination::gcs::GcsStore;
use crate::error::codes;
use crate::load::part_pos::{Chunk, Chunks};
use crate::load::plan::same_column;
use crate::source::cdc::ChangeOp;
use anyhow::{Context, OrCode as _, Result};
use arrow::array::{Array, AsArray, RecordBatch, StringArray};
use arrow::datatypes::DataType;
use bytes::Bytes;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder,
};
use parquet::basic::ConvertedType;
use parquet::file::metadata::ParquetMetaData;
use parquet::schema::types::Type;
use std::sync::Arc;

const BATCH_ROWS: usize = 8192;

/// A list column of a staged part, and whether the warehouse column it loads into can hold a NULL element.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListColumn {
    pub name: String,
    pub holds_null: bool,
}

/// The NULL a list column cannot keep.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UnheldNull {
    /// The list itself.
    List,
    /// An element of the list.
    Element,
}

/// Whether a list of `column` holds a NULL element, in any row.
fn holds_null_element(column: &dyn Array) -> bool {
    column
        .as_list_opt::<i32>()
        .is_some_and(|lists| lists.iter().flatten().any(|items| items.null_count() > 0))
}

/// The first of `columns` holding a NULL its warehouse column cannot keep: a NULL list in a row of `batch` that is not a delete, or a NULL element in any row.
fn first_unheld<'c>(
    batch: &RecordBatch,
    columns: &'c [ListColumn],
) -> Result<Option<(&'c str, UnheldNull)>> {
    let ops = match batch.column_by_name("__op") {
        Some(op) => Some(
            arrow::compute::cast(op, &DataType::Utf8)
                .or_code(&codes::INTERNAL_LOAD_INVARIANT)
                .context("casting `__op` to text")?,
        ),
        None => None,
    };
    let ops = ops
        .as_ref()
        .and_then(|o| o.as_any().downcast_ref::<StringArray>());
    let deletes = |row: usize| {
        ops.is_some_and(|o| o.is_valid(row) && o.value(row) == ChangeOp::Delete.as_str())
    };
    Ok(columns.iter().find_map(|listed| {
        let held = batch.column_by_name(&listed.name)?;
        let unheld = if (0..held.len()).any(|r| held.is_null(r) && !deletes(r)) {
            UnheldNull::List
        } else if !listed.holds_null && holds_null_element(held) {
            UnheldNull::Element
        } else {
            return None;
        };
        Some((listed.name.as_str(), unheld))
    }))
}

/// The remedy for a NULL list: a `query:` rewrite for a batch export, a source fix and a re-baseline for a CDC export, which has no `query:`.
pub fn null_list_remedy(column: &str, cdc: bool) -> String {
    match cdc {
        false => format!(
            "In the export's `query:` read it as COALESCE({column}, '{{}}') AS {column} to load [] on purpose, \
             or as {column}::text AS {column} to keep the NULL, or correct the source value."
        ),
        true => format!(
            "A CDC export cannot reshape `{column}` in its config, and the part holding the NULL stays staged, so fixing the source alone does not lift this refusal. \
             Give every row a list in `{column}` in the source (an empty list if [] is what is meant), then re-baseline the stream. {}",
            crate::source::cdc::checkpoint_identity::RECOVER
        ),
    }
}

/// Whether the schema node is a list group.
fn is_list(t: &Type) -> bool {
    t.is_group() && t.get_basic_info().converted_type() == ConvertedType::LIST
}

/// The top-level columns of the part that are lists.
pub fn list_columns(meta: &ParquetMetaData) -> Vec<String> {
    let root = meta.file_metadata().schema_descr().root_schema();
    root.get_fields()
        .iter()
        .filter(|f| is_list(f))
        .map(|f| f.name().to_string())
        .collect()
}

/// The name the element of the list `column` has in the part, its case apart, as a warehouse matches it; `None` when the part holds no such list.
pub(crate) fn element_name<'m>(meta: &'m ParquetMetaData, column: &str) -> Option<&'m str> {
    let root = meta.file_metadata().schema_descr().root_schema();
    let list = root.get_fields().iter().find(|f| {
        is_list(f)
            && seeded!(
                "list-part-matched-by-exact-case",
                f.name() == column,
                same_column(f.name(), column)
            )
    })?;
    let repeated = list.get_fields().first()?;
    let element = repeated
        .is_group()
        .then(|| repeated.get_fields().first())??;
    Some(element.name())
}

/// The first of `columns` that the part at `key` (footer `meta`) holds a NULL list in; for a change log, outside the rows of a delete.
pub fn first_null_list<'c>(
    store: &GcsStore,
    key: &str,
    meta: &ParquetMetaData,
    columns: &'c [String],
    change_log: bool,
) -> Result<Option<&'c str>> {
    let listed: Vec<ListColumn> = columns
        .iter()
        .map(|name| ListColumn {
            name: name.clone(),
            holds_null: true,
        })
        .collect();
    let found = first_unheld_null(store, key, meta, &listed, change_log)?;
    Ok(found.and_then(|(name, _)| columns.iter().map(String::as_str).find(|c| *c == name)))
}

/// The first of `columns` that the part at `key` (footer `meta`) holds a NULL in its warehouse column cannot keep, and which NULL; for a change log, a NULL list only outside the rows of a delete.
pub(crate) fn first_unheld_null<'c>(
    store: &GcsStore,
    key: &str,
    meta: &ParquetMetaData,
    columns: &'c [ListColumn],
    change_log: bool,
) -> Result<Option<(&'c str, UnheldNull)>> {
    let schema = meta.file_metadata().schema_descr();
    let root_of = |leaf: usize| schema.get_column_root(leaf).name();
    let listed = |leaf: usize| columns.iter().any(|c| c.name == root_of(leaf));
    let reader_meta =
        ArrowReaderMetadata::try_new(Arc::new(meta.clone()), ArrowReaderOptions::new())
            .or_code(&codes::LOAD_STAGING_OBJECT_UNSAFE)?;
    for group in 0..meta.num_row_groups() {
        let row_group = meta.row_group(group);
        let may_hold_null = |leaf: usize| {
            row_group
                .column(leaf)
                .statistics()
                .and_then(|s| s.null_count_opt())
                != Some(0)
        };
        let mut leaves: Vec<usize> = (0..schema.num_columns())
            .filter(|&leaf| listed(leaf) && may_hold_null(leaf))
            .collect();
        if leaves.is_empty() {
            continue;
        }
        leaves.extend((0..schema.num_columns()).filter(|&l| change_log && root_of(l) == "__op"));
        let mut chunks = Vec::with_capacity(leaves.len());
        for &leaf in &leaves {
            let (start, len) = row_group.column(leaf).byte_range();
            chunks.push(Chunk {
                offset: start,
                bytes: Bytes::from(store.read_range(key, start, len)?),
            });
        }
        let reader =
            ParquetRecordBatchReaderBuilder::new_with_metadata(Chunks(chunks), reader_meta.clone())
                .with_row_groups(vec![group])
                .with_projection(ProjectionMask::leaves(schema, leaves.iter().copied()))
                .with_batch_size(BATCH_ROWS)
                .build()
                .or_code(&codes::LOAD_STAGING_OBJECT_UNSAFE)?;
        for batch in reader {
            let batch = batch.or_code(&codes::LOAD_STAGING_OBJECT_UNSAFE)?;
            if let Some(found) = first_unheld(&batch, columns)? {
                return Ok(Some(found));
            }
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use crate::destination::gcs::GcsStore;
    use crate::load::part_lists::{
        ListColumn, UnheldNull, element_name, first_null_list, first_unheld_null, is_list,
        list_columns,
    };
    use crate::load::part_pos::{Chunk, Chunks};
    use crate::load::partition_budget;
    use arrow::array::{Array, ArrayRef, Int32Array, ListArray, RecordBatch, StringArray};
    use arrow::datatypes::{DataType, Field, Int32Type, Schema};
    use bytes::Bytes;
    use parquet::arrow::ArrowWriter;
    use parquet::basic::{ConvertedType, LogicalType, Repetition};
    use parquet::file::metadata::ParquetMetaData;
    use parquet::file::properties::{EnabledStatistics, WriterProperties};
    use parquet::file::reader::Length;
    use parquet::schema::types::Type;
    use std::sync::Arc;

    fn lists(rows: &[Option<Vec<Option<i32>>>]) -> ListArray {
        ListArray::from_iter_primitive::<Int32Type, _, _>(rows.iter().cloned())
    }

    fn part(
        batch: RecordBatch,
        group_rows: usize,
    ) -> (tempfile::TempDir, GcsStore, ParquetMetaData) {
        part_with(batch, group_rows, EnabledStatistics::Page)
    }

    fn part_with(
        batch: RecordBatch,
        group_rows: usize,
        stats: EnabledStatistics,
    ) -> (tempfile::TempDir, GcsStore, ParquetMetaData) {
        let mut out = Vec::new();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(group_rows))
            .set_statistics_enabled(stats)
            .build();
        let mut w = ArrowWriter::try_new(&mut out, batch.schema(), Some(props)).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("p.parquet"), out).unwrap();
        let store = GcsStore::open_fs(dir.path().to_str().unwrap()).unwrap();
        let meta = partition_budget::read_footer(&store, "p.parquet")
            .unwrap()
            .0;
        (dir, store, meta)
    }

    fn batch(tags: ListArray, ops: Option<Vec<Option<&str>>>) -> RecordBatch {
        let ids = Int32Array::from_iter_values(0..i32::try_from(tags.len()).unwrap());
        let mut fields = vec![
            Field::new("id", DataType::Int32, false),
            Field::new("tags", tags.data_type().clone(), true),
        ];
        let mut cols: Vec<ArrayRef> = vec![Arc::new(ids), Arc::new(tags)];
        if let Some(ops) = ops {
            fields.push(Field::new("__op", DataType::Utf8, true));
            cols.push(Arc::new(StringArray::from(ops)));
        }
        RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).unwrap()
    }

    fn found_in(b: RecordBatch, group_rows: usize, change_log: bool) -> Option<String> {
        let (_dir, store, meta) = part(b, group_rows);
        let columns = list_columns(&meta);
        first_null_list(&store, "p.parquet", &meta, &columns, change_log)
            .unwrap()
            .map(str::to_string)
    }

    fn found(b: RecordBatch, group_rows: usize) -> Option<String> {
        found_in(b, group_rows, true)
    }

    #[test]
    fn a_null_list_is_found_and_an_empty_list_or_a_null_element_is_not() {
        let held = lists(&[Some(vec![Some(1)]), Some(vec![]), Some(vec![None, Some(2)])]);
        assert_eq!(found(batch(held, None), 2), None);
        let null = lists(&[Some(vec![Some(1)]), Some(vec![]), None]);
        assert_eq!(found(batch(null, None), 2).as_deref(), Some("tags"));
    }

    /// A NULL element is found in a column that cannot hold one, in any row group and in a delete row too; where a list is NULL as well, the list is named.
    #[test]
    fn a_null_element_is_found_only_in_a_column_that_cannot_hold_one() {
        let found = |tags: &[Option<Vec<Option<i32>>>], ops: Option<Vec<Option<&str>>>, holds| {
            let (_dir, store, meta) = part(batch(lists(tags), ops), 2);
            let columns = [ListColumn {
                name: "tags".into(),
                holds_null: holds,
            }];
            first_unheld_null(&store, "p.parquet", &meta, &columns, true)
                .unwrap()
                .map(|(name, null)| (name.to_string(), null))
        };
        let (one, hole) = (Some(vec![Some(1)]), Some(vec![Some(2), None]));
        let element = Some(("tags".to_string(), UnheldNull::Element));
        let late = [one.clone(), Some(vec![]), one.clone(), hole.clone()];
        assert_eq!(found(&late, None, false), element);
        assert_eq!(found(&late, None, true), None);
        assert_eq!(found(&[one.clone(), Some(vec![])], None, false), None);
        let deleted = Some(vec![Some("insert"), Some("delete")]);
        assert_eq!(
            found(&[one.clone(), hole.clone()], deleted.clone(), false),
            element
        );
        assert_eq!(found(&[one, None], deleted, false), None);
        let list = Some(("tags".to_string(), UnheldNull::List));
        assert_eq!(found(&[hole, None], None, false), list);
    }

    /// The element of a list goes by the name in the file; a column that is no list has none.
    #[test]
    fn the_element_of_a_list_goes_by_its_name_in_the_file() {
        let (_dir, _store, meta) = part(batch(lists(&[Some(vec![Some(1)])]), None), 8);
        assert_eq!(element_name(&meta, "tags"), Some("item"));
        assert_eq!(element_name(&meta, "id"), None);
        assert_eq!(element_name(&meta, "gone"), None);
    }

    #[test]
    fn a_null_list_in_a_later_row_group_is_found() {
        let rows: Vec<_> = (0..9).map(|i| (i != 7).then(|| vec![Some(i)])).collect();
        assert_eq!(found(batch(lists(&rows), None), 4).as_deref(), Some("tags"));
    }

    #[test]
    fn a_null_list_of_a_delete_row_is_not_a_null_array_but_that_of_any_other_row_is() {
        let tags = lists(&[Some(vec![Some(1)]), None]);
        let ops = |op| Some(vec![Some("insert"), Some(op)]);
        assert_eq!(found(batch(tags.clone(), ops("delete")), 8), None);
        assert_eq!(
            found(batch(tags.clone(), ops("update")), 8).as_deref(),
            Some("tags")
        );
        let no_op = Some(vec![Some("insert"), None]);
        assert_eq!(
            found(batch(tags.clone(), no_op), 8).as_deref(),
            Some("tags")
        );
        assert_eq!(
            found_in(batch(tags, ops("delete")), 8, false).as_deref(),
            Some("tags"),
            "a part that is not a change log has no delete rows"
        );
    }

    #[test]
    fn a_null_list_is_found_without_column_statistics_and_a_clean_part_is_not_read() {
        let nulls = batch(lists(&[Some(vec![Some(1)]), None]), None);
        let (_dir, store, meta) = part_with(nulls, 8, EnabledStatistics::None);
        let columns = list_columns(&meta);
        let found = first_null_list(&store, "p.parquet", &meta, &columns, false).unwrap();
        assert_eq!(found, Some("tags"));
        let clean = batch(lists(&[Some(vec![Some(1)]), Some(vec![Some(2)])]), None);
        let (dir, store, meta) = part(clean, 8);
        std::fs::write(dir.path().join("p.parquet"), b"not a parquet body").unwrap();
        let columns = list_columns(&meta);
        assert_eq!(
            first_null_list(&store, "p.parquet", &meta, &columns, false).unwrap(),
            None,
            "a row group whose list leaf counts no nulls is not read"
        );
    }

    #[test]
    fn a_list_group_is_told_from_a_struct_group_and_a_leaf() {
        let leaf = || {
            Arc::new(
                Type::primitive_type_builder("e", parquet::basic::Type::INT32)
                    .build()
                    .unwrap(),
            )
        };
        let group = |name: &'static str| Type::group_type_builder(name).with_fields(vec![leaf()]);
        let logical = group("a")
            .with_repetition(Repetition::OPTIONAL)
            .with_logical_type(Some(LogicalType::List))
            .build()
            .unwrap();
        let converted = group("b")
            .with_repetition(Repetition::OPTIONAL)
            .with_converted_type(ConvertedType::LIST)
            .build()
            .unwrap();
        let plain = group("c").build().unwrap();
        assert!(is_list(&logical) && is_list(&converted));
        assert!(!is_list(&plain) && !is_list(&leaf()));
    }

    #[test]
    fn the_chunks_read_are_as_long_as_the_furthest_byte() {
        let chunk = |offset, n| Chunk {
            offset,
            bytes: Bytes::from(vec![0u8; n]),
        };
        assert_eq!(Chunks(vec![chunk(10, 5), chunk(0, 4)]).len(), 15);
        assert_eq!(Chunks(Vec::new()).len(), 0);
    }

    #[test]
    fn only_the_list_columns_are_read() {
        let (_dir, store, meta) = part(batch(lists(&[None]), None), 8);
        assert_eq!(list_columns(&meta), vec!["tags".to_string()]);
        let other = vec!["nope".to_string()];
        assert_eq!(
            first_null_list(&store, "p.parquet", &meta, &other, false).unwrap(),
            None
        );
        assert_eq!(
            first_null_list(&store, "p.parquet", &meta, &[], false).unwrap(),
            None
        );
    }
}
