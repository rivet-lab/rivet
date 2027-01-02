//! The Iceberg loader: the exported Parquet files become the table's data files where they are, and each load is one commit.

use std::collections::{BTreeSet, HashSet};
use std::sync::OnceLock;

use anyhow::Result;
use arrow::datatypes::{DataType, Field, Schema as ArrowSchema, TimeUnit};
use rivet_load::facade::partition_layout::PartitionLayout;

use crate::config::DestinationConfig;
use crate::error::codes;
use crate::iceberg::commit::{Change, DataFile, How};
use crate::iceberg::expire::sweep;
use crate::iceberg::layout::laid_out;
use crate::iceberg::merge::{Part, Sources, parts_at, rows_in, vectors_of};
use crate::iceberg::names::Names;
use crate::iceberg::rewrite::compact;
use crate::iceberg::schema::one_name;
use crate::iceberg::table::{Held, Place};
use crate::iceberg::warehouse::Iceberg;
use crate::load::GcsStore;
use crate::load::cdc::CompactOrder;
use crate::load::merge::{Exported, Merge, MergeControl, Merged, Rewritten, Swept};
use crate::load::renamed::RenameControl;
use crate::load::target::Warehouse;
use crate::load::{CompactReport, ObjectKind, ShapeControl, TargetLoader, check_staged_rows};
use crate::types::target::{IceType, TargetColumnSpec, TargetType};

/// Writes one export's Iceberg table beside its exported files.
pub struct IcebergLoader {
    /// The export's name for the table.
    table: String,
    /// The address of the export's directory, which is the table's location.
    location: String,
    destination: DestinationConfig,
    layout: Option<PartitionLayout>,
    store: OnceLock<GcsStore>,
}

/// The error of a question only a warehouse that runs SQL is asked.
fn no_sql<T>(asked: &str) -> Result<T> {
    rivet_bail!(
        codes::INTERNAL_LOAD_INVARIANT,
        "an Iceberg table was asked to {asked}, which it has no form of"
    )
}

/// The Arrow type a column of `ty` is described by.
fn arrow_of(ty: &IceType) -> DataType {
    let utc = || Some("UTC".into());
    match ty {
        IceType::Boolean => DataType::Boolean,
        IceType::Int => DataType::Int32,
        IceType::Long => DataType::Int64,
        IceType::Float => DataType::Float32,
        IceType::Double => DataType::Float64,
        IceType::Decimal(p, s) => DataType::Decimal128(*p, *s),
        IceType::Date => DataType::Date32,
        IceType::Time => DataType::Time64(TimeUnit::Microsecond),
        IceType::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, None),
        IceType::TimestampTz => DataType::Timestamp(TimeUnit::Microsecond, utc()),
        IceType::TimestampNs => DataType::Timestamp(TimeUnit::Nanosecond, None),
        IceType::TimestampTzNs => DataType::Timestamp(TimeUnit::Nanosecond, utc()),
        IceType::String => DataType::Utf8,
        IceType::Binary => DataType::Binary,
        IceType::Uuid => DataType::FixedSizeBinary(16),
        IceType::List(item) => DataType::List(field_of("item", item).into()),
    }
}

/// A column `name` of type `ty`.
fn field_of(name: &str, ty: &IceType) -> Field {
    let field = Field::new(name, arrow_of(ty), true);
    if *ty == IceType::Uuid {
        let mark = ("ARROW:extension:name".to_string(), "arrow.uuid".to_string());
        return field.with_metadata([mark].into());
    }
    field
}

/// The columns `specs` declare, for a table no file describes.
fn declared(specs: &[TargetColumnSpec]) -> ArrowSchema {
    let fields = specs.iter().filter_map(|s| match &s.target_type {
        TargetType::Iceberg(ty) => Some(field_of(&s.column_name, ty)),
        TargetType::BigQuery(_)
        | TargetType::Snowflake(_)
        | TargetType::ClickHouse(_)
        | TargetType::DuckDb(_)
        | TargetType::Unmapped => None,
    });
    ArrowSchema::new(fields.collect::<Vec<_>>())
}

/// The different schemas of `parts`, the latest part's first.
fn schemas_of<'a>(parts: impl DoubleEndedIterator<Item = &'a Part>) -> Vec<ArrowSchema> {
    let mut out: Vec<ArrowSchema> = Vec::new();
    for part in parts.rev() {
        let schema = part.columns();
        if !out.contains(&schema) {
            out.push(schema);
        }
    }
    out
}

/// Whether the table `held` consists of `files`, every row of them visible.
fn is_made_of(held: &Held, location: &str, files: &[Part]) -> bool {
    let now = held.origins(location);
    let new: HashSet<_> = files.iter().map(|f| f.file.path.clone()).collect();
    held.vectors.is_empty() && now == new
}

impl IcebergLoader {
    /// A loader for the table `table` of the export whose files are under `prefix`; nothing is read until a method runs.
    pub fn new(table: &str, prefix: &str, destination: DestinationConfig) -> Self {
        Self {
            table: table.to_string(),
            location: prefix.trim_end_matches('/').to_string(),
            destination,
            layout: None,
            store: OnceLock::new(),
        }
    }

    /// The loader of a table partitioned as `layout` says.
    #[must_use]
    pub fn partitioned(mut self, layout: Option<PartitionLayout>) -> Self {
        self.layout = layout;
        self
    }

    /// `parts` as files that each fit one partition of the table.
    fn laid_out(&self, parts: Vec<Part>) -> Result<Vec<Part>> {
        match &self.layout {
            Some(layout) => laid_out(layout, self.place()?, parts),
            None => Ok(parts),
        }
    }

    /// The table's place in its store, opened once.
    fn place(&self) -> Result<Place<'_>> {
        let store = match self.store.get() {
            Some(s) => s,
            None => {
                let opened = crate::load::open_store(&self.destination)?;
                self.store.get_or_init(|| opened)
            }
        };
        Ok(Place {
            store,
            location: &self.location,
        })
    }

    /// The whole-table parts of `change` when they are to take the table's place, `None` when the table holds them already.
    fn replacing(&self, held: Option<&Held>, change: &Merge<'_>) -> Result<Option<Vec<String>>> {
        let (Some(whole), Some(held)) = (&change.whole, held) else {
            return Ok(change.whole.clone());
        };
        let now = held.origins(&self.location);
        let absent: Vec<&String> = whole.iter().filter(|u| !now.contains(*u)).collect();
        if !whole.is_empty() && self.place()?.compacted_away(held, &absent)? {
            return Ok(None);
        }
        match whole.len() - absent.len() {
            0 => Ok(Some(whole.clone())),
            n => rivet_bail!(
                codes::LOAD_MANIFEST_INCONSISTENT,
                "the Iceberg table at `{}` holds {n} of the {} files of one whole-table run: the \
                 run wrote more after it was loaded; export the table again and load that run",
                self.location,
                whole.len()
            ),
        }
    }
}

impl MergeControl for IcebergLoader {
    fn is_rivets(&self) -> Result<bool> {
        let place = self.place()?;
        let version = place.version()?;
        version.map_or(Ok(false), |v| Ok(place.metadata(v)?.is_rivets()))
    }

    fn merge(&self, _table: &str, change: &Merge<'_>) -> Result<Merged> {
        let place = self.place()?;
        let held = crate::load::before_write(place.open())?;
        let whole = crate::load::before_write(self.replacing(held.as_ref(), change))?;
        let given: Vec<String> = change.whole.iter().flatten().cloned().collect();
        let given = parts_at(place.store, &given)?;
        let mut rows = rows_in(&given)?;
        let given = match whole.is_some() {
            true => self.laid_out(given)?,
            false => given,
        };
        let kept = held.as_ref().filter(|_| whole.is_none());
        let now = kept.map(|h| h.origins(&self.location)).unwrap_or_default();
        let mut changes = Vec::new();
        for (run, uris) in change.changes.iter().enumerate() {
            let parts = parts_at(place.store, uris)?;
            rows += rows_in(&parts)?;
            let new = parts.into_iter().filter(|p| !now.contains(&p.file.path));
            let new = self.laid_out(new.collect())?;
            changes.extend(new.into_iter().map(|p| (run, p)));
        }
        check_staged_rows(&self.location, rows, Some(change.expected_rows), || ())?;
        let base: &[Part] = if whole.is_some() { &given } else { &[] };
        let older: Vec<String> = match kept {
            Some(h) => h.paths().map(str::to_string).collect(),
            None => base.iter().map(|p| p.file.path.clone()).collect(),
        };
        let vectors = vectors_of(kept);
        let names = kept.map_or_else(|| Ok(Names::default()), |h| Names::of(&h.metadata));
        let names = crate::load::before_write(names)?;
        let (masks, hidden) = Sources {
            place,
            changes: &changes,
            older: &older,
            vectors: &vectors,
            names: &names,
            pk: change.pk,
            order: change.order,
        }
        .masks()?;
        let new = || base.iter().chain(changes.iter().map(|(_, p)| p));
        let files: Vec<DataFile> = new().map(|p| p.file.clone()).collect();
        if let Some(h) = kept.filter(|_| files.is_empty()) {
            place.point_at(h.version)?;
            return Ok(Merged { rows, hidden });
        }
        let change = Change {
            how: if whole.is_some() {
                How::Replace
            } else {
                How::Append
            },
            schemas: &schemas_of(new()),
            files: &files,
            masks: &masks,
            vectors: kept.map_or(&[], |h| &h.vectors),
            held: kept.map_or(&[], |h| &h.files),
            layout: self.layout.as_ref(),
        };
        place.put(held.as_ref(), &change)?;
        Ok(Merged { rows, hidden })
    }

    fn rewrite(&self) -> Result<Rewritten> {
        compact(self.place()?, &self.held()?)
    }

    fn sweep(
        &self,
        before_ms: i64,
        exported: &Exported,
        retire: &dyn Fn(&BTreeSet<String>) -> Result<()>,
    ) -> Result<Swept> {
        sweep(self.place()?, &self.held()?, before_ms, exported, retire)
    }
}

impl IcebergLoader {
    /// The table as it stands, or the refusal of a command that needs one.
    fn held(&self) -> Result<Held> {
        match crate::load::before_write(self.place()?.open())? {
            Some(held) => Ok(held),
            None => rivet_bail!(
                codes::LOAD_TARGET_MISSING,
                "there is no Iceberg table at `{}`: run `rivet load` first",
                self.location
            ),
        }
    }
}

impl TargetLoader for IcebergLoader {
    fn fqtn(&self, table: &str) -> String {
        match table == self.table {
            true => self.location.clone(),
            false => format!("{}#{table}", self.location),
        }
    }

    fn server(&self) -> String {
        String::new()
    }

    fn materialize(
        &self,
        _table: &str,
        specs: &[TargetColumnSpec],
        uris: &[String],
        expected_rows: Option<u64>,
    ) -> Result<u64> {
        let place = self.place()?;
        let held = crate::load::before_write(place.open())?;
        let parts = parts_at(place.store, uris)?;
        let rows = rows_in(&parts)?;
        check_staged_rows(&self.location, rows, expected_rows, || ())?;
        if let Some(h) = held
            .as_ref()
            .filter(|h| is_made_of(h, &self.location, &parts))
        {
            place.point_at(h.version)?;
            return Ok(rows);
        }
        let parts = self.laid_out(parts)?;
        let files: Vec<DataFile> = parts.iter().map(|p| p.file.clone()).collect();
        let mut schemas = schemas_of(parts.iter());
        if schemas.is_empty() {
            schemas.push(declared(specs));
        }
        let change = Change {
            how: How::Replace,
            schemas: &schemas,
            files: &files,
            masks: &[],
            vectors: &[],
            held: &[],
            layout: self.layout.as_ref(),
        };
        place.put(held.as_ref(), &change)?;
        Ok(rows)
    }

    fn append_changelog(
        &self,
        _table: &str,
        _specs: &[TargetColumnSpec],
        _uris: &[String],
        _pk: &[String],
        _over_held: Option<i64>,
    ) -> Result<u64> {
        no_sql("append to a change log")
    }

    fn compact(
        &self,
        _table: &str,
        _specs: &[TargetColumnSpec],
        _pk: &[String],
        _order: CompactOrder,
    ) -> Result<CompactReport> {
        no_sql("merge a change buffer")
    }

    fn flag_absent_from_buffer(
        &self,
        _table: &str,
        _specs: &[TargetColumnSpec],
        _pk: &[String],
    ) -> Result<u64> {
        no_sql("flag rows a buffer lacks")
    }

    fn warehouse(&self) -> &'static dyn Warehouse {
        &Iceberg
    }

    fn create_view(&self, _table: &str, _view_sql: &str) -> Result<()> {
        no_sql("create a view")
    }

    fn create_current_view(&self, _table: &str, _pk: &[&str], _order: &CompactOrder) -> Result<()> {
        no_sql("create a view")
    }

    fn changes_has_prior_changes(&self, _table: &str) -> Result<bool> {
        no_sql("read a change log")
    }

    fn object_kind(&self, table: &str) -> Result<ObjectKind> {
        if table != self.table {
            return Ok(ObjectKind::Absent);
        }
        Ok(match self.place()?.version()? {
            Some(_) => ObjectKind::Table,
            None => ObjectKind::Absent,
        })
    }

    fn column_overlap(&self, _table: &str, _names: &[&str]) -> Result<(u64, u64)> {
        no_sql("compare its columns")
    }

    fn held_types(&self, _names: &[String]) -> Result<Vec<crate::load::HeldType>> {
        Ok(Vec::new())
    }

    fn column_names(&self, table: &str) -> Result<Vec<String>> {
        if table != self.table {
            return Ok(Vec::new());
        }
        let held = self.place()?.open()?;
        let fields = held.as_ref().and_then(|h| h.metadata.current_schema());
        Ok(fields.map_or_else(Vec::new, |s| {
            s.fields.iter().map(|c| c.name.clone()).collect()
        }))
    }

    fn same_column(&self, a: &str, b: &str) -> bool {
        one_name(a, b)
    }

    fn row_count(&self, _table: &str) -> Result<u64> {
        let Some(held) = self.place()?.open()? else {
            return Ok(0);
        };
        let rows: i64 = held.files.iter().map(|f| f.data_file.record_count).sum();
        let gone = held.vectors.iter().map(|v| v.data_file.record_count);
        Ok(crate::scalar::count_u64(rows - gone.sum::<i64>()))
    }

    fn adopt_as_changelog(&self, _table: &str) -> Result<()> {
        no_sql("become a change log")
    }

    fn check_adoption(
        &self,
        _table: &str,
        _specs: &[TargetColumnSpec],
        _uris: &[String],
        _pk: &[String],
    ) -> Result<()> {
        no_sql("become a change log")
    }

    fn shape(&self) -> Option<&dyn ShapeControl> {
        None
    }

    fn renames(&self) -> Option<&dyn RenameControl> {
        None
    }

    fn merges(&self) -> Option<&dyn MergeControl> {
        Some(self)
    }
}

#[cfg(test)]
mod tests;
