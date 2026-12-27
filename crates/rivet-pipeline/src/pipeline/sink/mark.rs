//! The cursor a sink reads off the batches it writes.

use anyhow::OrCode as _;
use arrow::datatypes::{DataType, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;

use crate::config::{IncrementalCursorMode, SourceType};
use crate::error::{Result, codes};
use crate::pipeline::sink::{
    extract_first_cursor_value, extract_key_tuple, extract_last_cursor_value,
};
use crate::plan::{ExtractionStrategy, IncrementalCursorPlan, ResolvedRunPlan};

/// The key a run pages or resumes by, and the first and last value of it the sink has seen.
pub(in crate::pipeline) struct CursorMark {
    /// Cursor column name (with internal columns), set from plan at construction.
    pub(in crate::pipeline) column: Option<String>,
    /// The composite key's columns after `column`; when non-empty the cursor is a JSON tuple.
    pub(super) rest: Vec<String>,
    /// The engine the run reads: the cursor's date and timestamp text is the form it parses back.
    pub(super) engine: SourceType,
    /// Columns the settle window compares; must be date/timestamp.
    pub(super) settle_columns: Vec<String>,
    /// When set, this column is removed from Arrow batches before enrichment and write (the coalesce cursor).
    pub(super) internal: Option<String>,
    /// Schema WITH internal columns, which the cursor is extracted by.
    pub(super) schema: Option<SchemaRef>,
    /// First observed cursor value of the RUN (first non-null of the first batch carrying one).
    pub(in crate::pipeline) first: Option<String>,
    /// Last extracted cursor value: set by each batch, consumed by `run_single_export`.
    pub(in crate::pipeline) last: Option<String>,
    /// A lossless keyset token the SOURCE reported via `set_source_cursor` (MongoDB's BSON `_id`), overriding the type-ambiguous string extracted from the output column.
    pub(super) source: Option<String>,
}

impl CursorMark {
    /// The cursor `plan` extracts, with nothing seen yet.
    pub(super) fn of(plan: &ResolvedRunPlan) -> Self {
        #[expect(clippy::wildcard_enum_match_arm)]
        let internal = match &plan.strategy {
            ExtractionStrategy::Incremental(p) if p.mode == IncrementalCursorMode::Coalesce => {
                Some(IncrementalCursorPlan::RIVET_COALESCE_CURSOR_COL.to_string())
            }
            _ => None,
        };
        #[expect(clippy::wildcard_enum_match_arm)]
        let rest = match &plan.strategy {
            ExtractionStrategy::Keyset(k) => k.key_rest.clone(),
            _ => Vec::new(),
        };
        let settle = plan.strategy.incremental_plan();
        Self {
            column: plan.strategy.cursor_extract_column().map(str::to_string),
            rest,
            engine: plan.source.source_type,
            settle_columns: settle.map(|p| p.settle_columns()).unwrap_or_default(),
            internal,
            schema: None,
            first: None,
            last: None,
            source: None,
        }
    }

    /// `schema` as the destination gets it, without the internal cursor column.
    pub(super) fn delivered_schema(&self, schema: &SchemaRef) -> Result<SchemaRef> {
        match &self.internal {
            Some(name) if schema.index_of(name).is_ok() => schema_without(schema, name),
            _ => Ok(schema.clone()),
        }
    }

    /// `batch` as the destination gets it; `None` when it holds no internal cursor column.
    pub(super) fn delivered_batch(&self, batch: &RecordBatch) -> Result<Option<RecordBatch>> {
        match &self.internal {
            Some(name) if batch.schema().index_of(name).is_ok() => {
                Ok(Some(batch_without(batch, name)?))
            }
            _ => Ok(None),
        }
    }

    /// Refuse a key column the result spells in another case.
    pub(super) fn refuse_case_miss(&self, names: &[&str]) -> Result<()> {
        for c in self.column.iter().chain(&self.rest) {
            crate::types::refuse_cursor_case_miss(c, names)?;
        }
        Ok(())
    }

    /// Refuse a settle column that is not a date or a timestamp.
    pub(super) fn refuse_untimed_settle(&self, schema: &Schema) -> Result<()> {
        for name in &self.settle_columns {
            if let Ok(field) = schema.field_with_name(name)
                && !matches!(
                    field.data_type(),
                    DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _)
                )
            {
                crate::rivet_bail!(
                    crate::error::codes::CONFIG_SETTLE_COLUMN_NOT_TEMPORAL,
                    "settle column `{name}` is {}, not a date/timestamp — the settle window \
                     compares it against the source clock. Point `settle.column` at the row's \
                     insert/update time (the cursor is used when `settle.column` is omitted).",
                    field.data_type()
                );
            }
        }
        Ok(())
    }

    /// Take the first and the last key of `batch`, which still holds its internal columns.
    pub(super) fn observe(&mut self, batch: &RecordBatch) {
        let (Some(col), Some(schema)) = (&self.column, &self.schema) else {
            return;
        };
        let columns: Vec<&str> = std::iter::once(col.as_str())
            .chain(self.rest.iter().map(String::as_str))
            .collect();
        let composite = !self.rest.is_empty();
        if self.first.is_none() {
            self.first = if composite {
                extract_key_tuple(batch, &columns, schema, false, self.engine)
            } else {
                extract_first_cursor_value(batch, col, schema, self.engine)
            };
        }
        let last = if composite {
            extract_key_tuple(batch, &columns, schema, true, self.engine)
        } else {
            extract_last_cursor_value(batch, col, schema, self.engine)
        };
        if last.is_some() {
            self.last = last;
        }
    }
}

/// `schema` without the column `name`.
pub(super) fn schema_without(schema: &Schema, name: &str) -> Result<SchemaRef> {
    let idx = schema
        .index_of(name)
        .or_code(&codes::INTERNAL_TYPE_BUILDER)?;
    let fields: Vec<_> = schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(i, _)| *i != idx)
        .map(|(_, f)| f.as_ref().clone())
        .collect();
    Ok(std::sync::Arc::new(Schema::new(fields)))
}

/// `batch` without the column `name`.
pub(super) fn batch_without(batch: &RecordBatch, name: &str) -> Result<RecordBatch> {
    let schema = batch.schema();
    let idx = schema
        .index_of(name)
        .or_code(&codes::INTERNAL_TYPE_BUILDER)?;
    let indices: Vec<usize> = (0..schema.fields().len()).filter(|&i| i != idx).collect();
    batch.project(&indices).map_err(|e| {
        crate::error::coded(
            crate::error::codes::INTERNAL_RUN_INVARIANT,
            format!("project batch without {}: {}", name, e),
        )
    })
}
