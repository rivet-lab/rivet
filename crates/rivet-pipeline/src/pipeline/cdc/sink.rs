//! CDC file sink — canonical change stream → typed Arrow `RecordBatch` → a temp part → the existing **commit seam** (`write_part_file` → `Destination`), then a `RunManifest` + `_SUCCESS` at clean end.

use crate::error::codes;
use crate::scalar::{to_i64, to_u32, to_u64};
use anyhow::OrCode as _;
use std::path::PathBuf;
use std::sync::Arc;

use arrow::array::{ArrayRef, Int64Array, StringArray};
use arrow::datatypes::DataType;
use arrow::datatypes::{Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;

use crate::config::{CompressionType, FormatType, SourceType};
use crate::destination::Destination;
use crate::error::Result;
use crate::manifest::{
    ColumnFill, ColumnRename, MANIFEST_VERSION, ManifestDestination, ManifestPart, ManifestSource,
    ManifestStatus, PartStatus, RunManifest, file_token,
};
use crate::pipeline::cdc::Hold;
use crate::pipeline::commit::{PartRecord, write_part_file};
use crate::pipeline::manifest_writer::{
    Commit, is_unmarked_stop, write_manifest, write_manifest_as,
};
use crate::pipeline::nulled_dates::zero_date_warning;
use crate::pipeline::part_file::PartFile;
use crate::source::cdc::identity::table_matches;
use crate::source::cdc::tx_buffer::{TxTerms, check_tx_buffer_caps};
use crate::source::cdc::value::{self, RivetValue};
use crate::source::cdc::{
    ChangeEvent, ChangeOp, ChangeStream, Drain, PORTION, Position, Read, ResidentBytes,
    max_tx_bytes, max_tx_rows, named_image_arity_mismatch, partition_guard,
};
use crate::types::{TypeMapping, build_arrow_field};

/// One table's wiring in a (possibly multi-table) CDC run: where its parts go and its resolved column types.
pub(crate) struct TableOutput<'a> {
    pub table: String,
    /// Resolved source column type mappings — carry the Arrow type *and* its logical-type metadata (`json`/`uuid`/…), so the sink writes the same typed columns the batch export does (via [`build_arrow_field`]).
    pub columns: Vec<TypeMapping>,
    /// The value every row older than a column holds in it, for the columns whose log names no change for those rows.
    pub fills: Fills,
    pub dest: &'a dyn Destination,
    pub dest_uri: String,
    /// `_rivet_row_hash` on the drain, using the same Rust render the snapshot leg applies (repair-design.md §5h).
    pub row_hash: crate::config::RowHash,
    /// Keep each part within this many distinct partitions and note the count in its footer.
    pub partition: Option<crate::plan::rollover::PartitionRollover>,
    /// The partition key a change must not move (base-and-buffer layout only).
    pub partition_guard: Option<partition_guard::PartitionGuard>,
    /// The key the load merges by; an UPDATE that changes it is written as a delete and an insert.
    pub key: Vec<String>,
    /// Columns this table's `columns:` overrides name; a refused cell of one is an override mismatch.
    pub overridden: std::collections::HashSet<String>,
}

/// Added columns whose value in every row older than the column is known, and the columns that row holds under another name.
#[derive(Default)]
pub(crate) struct Fills {
    /// The columns renamed since the stream last read the table, in the order of the renames.
    renamed: Vec<ColumnRename>,
    /// Each with the cell the stream would read of it in such a row.
    cells: Vec<(String, RivetValue)>,
    /// Each with the value a part would hold, as the manifest states it.
    stated: Vec<ColumnFill>,
}

impl Fills {
    /// The fills of `held`, each cell taken through the same reading as a cell of the stream.
    pub(crate) fn of(
        columns: &[TypeMapping],
        held: Vec<(String, RivetValue)>,
        rules: &value::CellRules,
        overridden: &std::collections::HashSet<String>,
    ) -> Result<Self> {
        let mut stated = Vec::with_capacity(held.len());
        for (column, cell) in &held {
            let Some(mapping) = columns.iter().find(|m| m.column_name == *column) else {
                continue;
            };
            let row = [ChangeEvent {
                op: ChangeOp::Insert,
                schema: String::new(),
                table: String::new(),
                before: None,
                after: Some(vec![cell.clone()]),
                position: Position::new(serde_json::Value::Null),
                committed: true,
                image_names: Some(Arc::from([column.clone()])),
                seq: 0,
                poison: None,
                row_id: None,
                before_names: None,
                before_poison: None,
                image_labels: None,
                image_types: None,
            }];
            let mut one = [mapping.clone()];
            let plain = crate::config::RowHash::default();
            let schema = ensure_schema(&mut None, &mut one, &row, &plain)?;
            let (batch, _) = flush(&row, &schema, &one, rules, &plain, overridden)?;
            stated.push(ColumnFill {
                column: column.clone(),
                value: crate::types::FillValue::of(batch.column(3).as_ref(), 0)?,
            });
        }
        Ok(Self {
            renamed: Vec::new(),
            cells: held,
            stated,
        })
    }

    /// These fills with the columns `renamed` since the stream last read the table.
    pub(crate) fn under_new_names(self, renamed: Vec<ColumnRename>) -> Self {
        Self { renamed, ..self }
    }

    /// These fills after the ones of `before`, under which the first `parts` parts of the run were written.
    fn after(mut self, before: Self, parts: usize) -> Self {
        for rename in &mut self.renamed {
            rename.parts_before = (parts > 0).then_some(parts);
        }
        self.renamed = [before.renamed, self.renamed].concat();
        self
    }
}

/// Everything the sink needs that isn't the stream itself.
pub(crate) struct SinkConfig<'a> {
    /// The rivet EXPORT these tables belong to (`exports[].name`).
    pub export_name: String,
    pub outputs: Vec<TableOutput<'a>>,
    pub engine: SourceType,
    /// The engine's answers about a captured cell.
    pub cells: &'static value::CellRules,
    pub format: FormatType,
    pub checkpoint: Option<PathBuf>,
    pub max_events: Option<usize>,
    pub rollover: usize,
    /// Roll a part once the buffered changes reach this many bytes (estimated), whichever comes first with `rollover`.
    pub rollover_memory_bytes: Option<usize>,
    /// RFC3339 start time (passed in — `Utc::now()` is the caller's to stamp).
    pub started_at: String,
    /// RFC3339 stamp used as both `finished_at` and the run id seed.
    pub run_id: String,
    /// The central ledger, so every part reaches the DATABASE as it becomes durable.
    pub state: Option<&'a crate::state::StateStore>,
    /// Cumulative DECODED bytes READ from the source this run (#196).
    pub read_bytes: std::sync::Arc<std::sync::atomic::AtomicU64>,
    /// A captured table's columns as the source holds them NOW, judged by `on_schema_drift`.
    pub reschema: Option<Reschema<'a>>,
    /// Whether the outputs' columns were read after the last change this run reads was written (a bounded run).
    pub columns_settled: bool,
    /// What the run may still do as the holder of its export lease.
    pub hold: Hold<'a>,
}

/// Re-resolve one captured table's columns (and gate them by `on_schema_drift`) mid-run.
pub(crate) type Reschema<'a> = Box<dyn FnMut(&str) -> Result<Reread> + 'a>;

/// The columns of a table read again, and the values its earlier rows hold in them.
pub(crate) type Reread = (Vec<TypeMapping>, Fills);

/// The column names of a row image.
type Names = Arc<[String]>;

/// The columns `ev` names that `columns` does not have and that are not in `gone` (names the table's catalog no longer has).
fn columns_the_schema_lacks(
    columns: &[TypeMapping],
    gone: &std::collections::HashSet<String>,
    ev: &ChangeEvent,
) -> Vec<String> {
    let mut lacking: Vec<String> = Vec::new();
    for name in ev
        .image_names
        .iter()
        .chain(ev.before_names.iter())
        .flat_map(|n| n.iter())
    {
        if !columns.iter().any(|c| &c.column_name == name)
            && !gone.contains(name)
            && !lacking.contains(name)
        {
            lacking.push(name.clone());
        }
    }
    lacking
}

/// What to do with the names a change carries that the run's schema lacks, given the table's columns as the catalog holds them now (`fresh`, `None` when they cannot be read again).
fn place_lacking(
    lacking: &[String],
    fresh: Option<&[TypeMapping]>,
    schema_arity: usize,
    image_arity: usize,
) -> std::result::Result<(Vec<String>, Vec<String>), ()> {
    match fresh {
        Some(fresh) => Ok(lacking
            .iter()
            .cloned()
            .partition(|n| fresh.iter().any(|c| &c.column_name == n))),
        None if image_arity == schema_arity => Ok((Vec::new(), lacking.to_vec())),
        None => Err(()),
    }
}

/// The column of `ev`'s image the table no longer has and the table's column that stands in its place and the image lacks: a rename and a drop plus an add leave this same pair.
fn replaced_column<'a>(
    columns: &'a [TypeMapping],
    gone: &std::collections::HashSet<String>,
    ev: &'a ChangeEvent,
) -> Option<(&'a str, &'a str)> {
    let names = ev.image_names.as_deref()?;
    if !names.iter().any(|n| gone.contains(n)) {
        return None;
    }
    let has = |n: &str| columns.iter().any(|c| c.column_name == n);
    let (mut after, mut left) = (None, std::collections::HashMap::new());
    for n in names {
        if has(n) {
            after = Some(n.as_str());
        } else {
            left.entry(after).or_insert(n.as_str());
        }
    }
    let mut after = None;
    for c in columns {
        let name = c.column_name.as_str();
        if names.iter().any(|n| n == name) {
            after = Some(name);
        } else if let Some(old) = left.get(&after) {
            return Some((old, name));
        }
    }
    None
}

/// The stop for a change whose column `old` may be the table's column `new` renamed, or one dropped before `new` was added.
fn replaced_refusal(table: &str, old: &str, new: &str) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::SOURCE_CDC_UNDECODABLE,
        format!(
            "cdc: table `{table}`: a change carries column `{old}`, which the table no longer has, \
             and the table has `{new}` in its place, which the change does not carry. The log is \
             the same after a rename and after a DROP and an ADD, so rivet cannot tell whether \
             the value belongs to `{new}`, and writes it under neither. The change is not \
             acknowledged. To deliver every change, each value under the name it was written \
             by: add `{old}` back to the table with the type it had, run this export until it has \
             caught up (on PostgreSQL the first run stops over `{old}` as a column added again: \
             `rivet state accept` takes it), then drop `{old}` again (after a rename its older values are then in \
             `{old}` and the newer ones in `{new}`). Or, to take the rows as they are now without \
             the changes between: {}",
            crate::source::cdc::checkpoint_identity::RECOVER
        ),
    )
}

/// The types a table's columns were last seen written under.
#[derive(Default)]
struct WrittenTypes {
    names: Arc<[String]>,
    types: Arc<[String]>,
    by_column: std::collections::HashMap<String, String>,
}

impl WrittenTypes {
    /// Whether `ev` carries a cell of a type its column was not seen under before, the first sight of a column counting only when the run's columns were read before its changes (`settled` false).
    fn moved_by(&mut self, ev: &ChangeEvent, settled: bool) -> bool {
        let (Some(names), Some(types)) = (&ev.image_names, &ev.image_types) else {
            return false;
        };
        if self.names == *names && self.types == *types {
            return false;
        }
        (self.names, self.types) = (Arc::clone(names), Arc::clone(types));
        let mut moved = false;
        for (name, ty) in names.iter().zip(types.iter()) {
            match self.by_column.insert(name.clone(), ty.clone()) {
                Some(before) => moved |= before != *ty,
                None => moved |= !settled,
            }
        }
        moved
    }
}

/// The columns both lists hold whose type in the source differs.
fn retyped_columns(had: &[TypeMapping], fresh: &[TypeMapping]) -> Vec<String> {
    had.iter()
        .filter(|h| {
            fresh.iter().any(|f| {
                f.column_name == h.column_name && f.source_native_type != h.source_native_type
            })
        })
        .map(|h| h.column_name.clone())
        .collect()
}

/// When to roll a part: at a transaction boundary, once the changes since the last roll reach the row count OR the byte budget.
struct RolloverPolicy {
    rollover_rows: usize,
    rollover_bytes: Option<usize>,
}

impl RolloverPolicy {
    /// Never split a transaction across parts, so a part can only roll on a committed event.
    fn should_roll(&self, rows: usize, bytes: usize, committed: bool) -> bool {
        committed && (rows >= self.rollover_rows || self.rollover_bytes.is_some_and(|b| bytes >= b))
    }
}

/// The most memory an open part's writer may hold before its rows go to the part's temp file.
const WRITER_MEMORY: usize = crate::config::ParquetConfig::OPEN_GROUP_MB << 20;

/// A part whose rows go to its temp file as they arrive; it reaches the destination only in a roll.
struct OpenPart {
    tmp: PartFile,
    writer: Box<dyn crate::format::FormatWriter + Send>,
    held: PartFacts,
    /// The distinct partitions its rows fall in, counted when the table has a partition budget.
    buckets: std::collections::HashSet<i64>,
}

/// What a part's rows add to its table's manifest.
#[derive(Default)]
struct PartFacts {
    rows: i64,
    sums: std::collections::BTreeMap<String, u64>,
    nulled: std::collections::BTreeMap<String, u64>,
}

/// A finished part on local disk, waiting for its roll.
struct ClosedPart {
    tmp: PartFile,
    held: PartFacts,
}

/// What the name of every part file the capture run `run_id` writes starts with.
pub(crate) fn part_prefix(run_id: &str) -> String {
    format!("cdc-{}-", file_token(run_id))
}

/// Names the temporary directory when the disk refused a part.
fn unwritten_part(e: anyhow::Error) -> anyhow::Error {
    if !e.chain().any(|c| c.is::<std::io::Error>()) {
        return e;
    }
    e.context(format!(
        "writing a CDC part in the temporary directory {} — it needs room for every part \
         that is still open; free space there or point TMPDIR at another directory, then run \
         again. The position has not moved",
        std::env::temp_dir().display()
    ))
}

impl OpenPart {
    /// An empty part under `schema`.
    fn create(schema: &SchemaRef, format: FormatType) -> Result<Self> {
        let tmp = PartFile::new()?;
        let fmt = crate::format::create_format(format, part_compression(format), None, None);
        let writer = fmt.create_writer(schema, Box::new(tmp.writer()?))?;
        Ok(Self {
            tmp,
            writer,
            held: PartFacts::default(),
            buckets: Default::default(),
        })
    }

    /// Encode `rows` into the part.
    fn write(&mut self, rows: &RecordBatch, columns: &[TypeMapping]) -> Result<()> {
        self.writer.write_batch(rows)?;
        self.writer.release_past(WRITER_MEMORY)?;
        self.held.rows += i64::try_from(rows.num_rows()).or_code(&codes::INTERNAL_RUN_INVARIANT)?;
        for (name, sum) in slice_column_sums(rows, columns) {
            let e = self.held.sums.entry(name).or_insert(0);
            *e = e.wrapping_add(sum);
        }
        Ok(())
    }

    /// Finish the file, noting how many partitions it holds when `budget` counts them.
    fn close(
        mut self,
        budget: Option<&crate::plan::rollover::PartitionRollover>,
    ) -> Result<ClosedPart> {
        if let Some(r) = budget.filter(|_| !self.buckets.is_empty()) {
            let n = self.buckets.len();
            let note = crate::plan::rollover::partition_buckets_note(&r.column, r.granularity, n);
            self.writer
                .note(crate::plan::rollover::PARTITION_BUCKETS_KEY, &note);
        }
        self.writer.finish()?;
        Ok(ClosedPart {
            tmp: self.tmp,
            held: self.held,
        })
    }
}

/// Warns once per column with the count of zero dates `parts` hold as NULL.
fn warn_of_nulled_dates(engine: SourceType, parts: &[ClosedPart]) {
    let mut nulled = std::collections::BTreeMap::<&str, u64>::new();
    for (name, n) in parts.iter().flat_map(|p| &p.held.nulled) {
        let held = nulled.entry(name).or_insert(0);
        *held += *n;
    }
    for (name, n) in nulled {
        if seeded!("mysql-zero-date-null-without-warn", false, true) {
            log::warn!("{}", zero_date_warning(engine, name, n));
        }
    }
}

/// A table's changes in memory, not yet encoded.
#[derive(Default)]
struct RowBuffer {
    rows: Vec<ChangeEvent>,
    /// The resident bytes of `rows`.
    bytes: usize,
    /// The `(rows, bytes)` buffered since the last portion was taken.
    fresh: (usize, usize),
    /// The open transaction's moved-in keys, which order a statement's key moves.
    moved: partition_guard::MovedIn,
}

/// What a table's parts are written under, and what its changes showed of the columns.
#[derive(Default)]
struct Shape {
    schema: Option<SchemaRef>,
    /// Names a change carried that the table's catalog no longer has (renamed or dropped).
    gone: std::collections::HashSet<String>,
    /// The types its columns were last seen written under.
    written: WrittenTypes,
    /// The names of the last image that lacked a filled column, and the same with it.
    completed: Option<(Names, Names)>,
}

/// What a table has at the destination.
#[derive(Default)]
struct Delivered {
    parts: Vec<PartRecord>,
    /// The number of the next part file.
    seq: usize,
    /// Finding #38: per-column value checksums, sum-accumulated across parts (the same combining rule `validate_recorded_checksums` applies on re-read.
    column_sums: std::collections::BTreeMap<String, u64>,
    /// Cells written as NULL for a zero or partial date, per column, summed across parts.
    nulled: std::collections::BTreeMap<String, u64>,
    /// How many of `parts` the last per-roll manifest already declared.
    manifested: usize,
    /// How many of `parts` a manifest was written to declare, whether or not the write was seen to succeed.
    offered: usize,
    /// Whether this table's `running` marker is already at the destination.
    marked: bool,
}

/// Per-table sink state: the changes not yet encoded, the parts on local disk, and the parts at the destination.
struct TableSink<'a> {
    out: TableOutput<'a>,
    shape: Shape,
    buf: RowBuffer,
    open: Option<OpenPart>,
    closed: Vec<ClosedPart>,
    delivered: Delivered,
}

/// The facts one sink run shares across every table and every roll: who it is, how it writes, where it records.
struct SinkRun<'a> {
    engine: SourceType,
    cells: &'static value::CellRules,
    format: FormatType,
    export_name: &'a str,
    run_token: &'a str,
    run_id: &'a str,
    started_at: &'a str,
    state: Option<&'a crate::state::StateStore>,
    /// The most `(rows, bytes)` a transaction may keep out of its open part.
    held_caps: (usize, usize),
    hold: &'a Hold<'a>,
}

impl<'a> TableSink<'a> {
    /// Whether this table's `running` marker has still to be written.
    fn owes_marker(&self) -> bool {
        seeded!("cdc-run-start-marker", false, !self.delivered.marked)
    }

    /// An empty sink for one table's output.
    fn new(out: TableOutput<'a>) -> Self {
        TableSink {
            out,
            shape: Shape::default(),
            buf: RowBuffer::default(),
            open: None,
            closed: Vec::new(),
            delivered: Delivered::default(),
        }
    }
}

impl TableSink<'_> {
    /// The table's columns as the catalog has them now and what moved, when `ev` was written under others than this sink holds: columns `lacking` here, or a column of another type.
    fn columns_moved(
        &mut self,
        ev: &ChangeEvent,
        lacking: &[String],
        reschema: &mut Option<Reschema<'_>>,
        settled: bool,
    ) -> Result<Option<(Reread, String)>> {
        let table = self.out.table.clone();
        if !lacking.is_empty() {
            let fresh = match reschema.as_mut() {
                Some(re) => Some(re(&table)?),
                None => None,
            };
            let image_arity = ev.image_names.as_ref().map_or(0, |n| n.len());
            let Ok((added, gone)) = place_lacking(
                lacking,
                fresh.as_ref().map(|(columns, _)| columns.as_slice()),
                self.out.columns.len(),
                image_arity,
            ) else {
                crate::rivet_bail!(
                    crate::error::codes::INTERNAL_SOURCE_INVARIANT,
                    "cdc: table `{table}` gained column(s) {} while the run was open, and \
                     its catalog could not be read again, so their values cannot be typed",
                    lacking.join(", ")
                );
            };
            if !gone.is_empty() {
                log::warn!(
                    "cdc: table `{table}`: change(s) carry column(s) {} the table no \
                     longer has (renamed or dropped while the run read them)",
                    gone.join(", ")
                );
                self.shape.gone.extend(gone);
            }
            if let (false, Some(fresh)) = (added.is_empty(), fresh) {
                self.shape.written.moved_by(ev, settled);
                let moved = format!(
                    "cdc: table `{table}` gained column(s) {} while the run was open: \
                     its earlier changes are in a part without them, the rest continue \
                     in a new part with them",
                    added.join(", ")
                );
                return Ok(Some((fresh, moved)));
            }
        }
        if seeded!("cdc-retype-under-an-open-run-unseen", true, false)
            || !self.shape.written.moved_by(ev, settled)
        {
            return Ok(None);
        }
        let Some(re) = reschema.as_mut() else {
            return Ok(None);
        };
        let fresh = re(&table)?;
        let retyped = retyped_columns(&self.out.columns, &fresh.0);
        let moved = format!(
            "cdc: table `{table}` changed the type of column(s) {} while the run was open: \
             its earlier changes are in a part under the old type, the rest continue in a \
             new part under the new one",
            retyped.join(", ")
        );
        Ok((!retyped.is_empty()).then_some((fresh, moved)))
    }

    /// Reads the rest of the stream under `columns`.
    fn continue_under(&mut self, (columns, fills): Reread) {
        self.out.columns = columns;
        let before = std::mem::take(&mut self.out.fills);
        self.out.fills = fills.after(before, self.delivered.parts.len());
        self.shape.completed = None;
        self.shape.schema = None;
        self.shape.gone.clear();
    }

    /// Gives a row image logged before a column was added the value the source shows in it since.
    fn fill_columns_the_image_lacks(&mut self, ev: &mut ChangeEvent) {
        let (Some(names), Some(after)) = (&ev.image_names, &mut ev.after) else {
            return;
        };
        let lacks = |(column, _): &&(String, RivetValue)| !names.contains(column);
        let missing: Vec<_> = self.out.fills.cells.iter().filter(lacks).collect();
        if missing.is_empty() || seeded!("cdc-image-before-an-added-column-left-null", true, false)
        {
            return;
        }
        let cells = missing.iter().map(|(_, cell)| cell.clone());
        after.extend(cells.clone());
        if let (Some(before), None) = (&mut ev.before, &ev.before_names) {
            before.extend(cells);
        }
        let whole = match &self.shape.completed {
            Some((short, whole)) if Arc::ptr_eq(short, names) => whole.clone(),
            Some(_) | None => {
                let added = missing.iter().map(|(column, _)| column.clone());
                let whole: Names = names.iter().cloned().chain(added).collect();
                self.shape.completed = Some((names.clone(), whole.clone()));
                whole
            }
        };
        ev.image_names = Some(whole);
    }

    /// Stops at a change whose column the table no longer has while a new one stands in its place.
    fn refuse_a_replaced_column(&self, ev: &ChangeEvent) -> Result<()> {
        if seeded!("cdc-dropped-column-lands-in-the-added-one", true, false) {
            return Ok(());
        }
        match replaced_column(&self.out.columns, &self.shape.gone, ev) {
            Some((old, new)) => Err(replaced_refusal(&self.out.table, old, new)),
            None => Ok(()),
        }
    }

    /// This table's `running` marker: its manifest before any part exists, under the run's own key.
    fn running_marker(&self, run: &SinkRun<'_>) -> RunManifest {
        RunManifest {
            status: ManifestStatus::Running,
            finished_at: String::new(),
            ..self.manifest(run)
        }
    }

    /// Closes this table's `running` marker of a failed run.
    fn close_marker(&self, run: &SinkRun<'_>) -> Result<()> {
        let marker = self.running_marker(run);
        if seeded!(
            "cdc-run-close-marker",
            true,
            !self.delivered.parts.is_empty()
        ) {
            let failed = RunManifest {
                status: ManifestStatus::Failed,
                ..marker
            };
            return write_manifest_as(self.out.dest, &failed, Commit::RunCopyOnly).map(|_| ());
        }
        if !self
            .out
            .dest
            .capabilities()
            .commit_protocol
            .leaves_objects_at_rest()
        {
            return Ok(());
        }
        self.out
            .dest
            .remove(&crate::manifest::run_unique_manifest_name(&marker.run_id))
    }

    /// This table's run manifest over the parts it has so far.
    fn manifest(&self, run: &SinkRun<'_>) -> RunManifest {
        build_manifest(
            run.engine,
            &self.delivered.column_sums,
            &self.delivered.nulled,
            &self.out,
            run.export_name,
            run.format,
            run.run_id,
            run.started_at,
            seeded!(
                "cdc-manifest-names-the-last-part-only",
                self.delivered
                    .parts
                    .last()
                    .map_or(&[][..], std::slice::from_ref),
                &self.delivered.parts
            ),
        )
    }

    /// Removes the parts no manifest was asked to declare, whose changes the run that took the export lease reads again.
    fn remove_undeclared(&self) {
        for part in self.delivered.parts.iter().skip(self.delivered.offered) {
            if let Err(e) = self.out.dest.remove(&part.file_name) {
                log::warn!(
                    "cdc: '{}': part {} of this run stays, and its changes are delivered by another run too; delete it by hand: {e:#}",
                    self.out.table,
                    part.file_name
                );
            }
        }
    }

    /// Whether this table has changes no roll has delivered.
    fn has_rows(&self) -> bool {
        !self.buf.rows.is_empty() || self.open.is_some() || !self.closed.is_empty()
    }

    /// Buffer one routed change of `bytes` resident bytes.
    fn buffer(&mut self, ev: ChangeEvent, moved_in: bool, bytes: usize) -> Result<()> {
        self.buf
            .moved
            .push(&mut self.buf.rows, ev, &self.out.key, moved_in)?;
        self.buf.bytes += bytes;
        self.buf.fresh = (self.buf.fresh.0 + 1, self.buf.fresh.1 + bytes);
        Ok(())
    }

    /// Buffer the changes one event was routed to, adding their bytes to `total`, and count them.
    fn buffer_routed(
        &mut self,
        routed: Vec<(ChangeEvent, bool)>,
        total: &mut ResidentBytes,
    ) -> Result<usize> {
        let added = routed.len();
        for (ev, moved_in) in routed {
            let before = total.bytes();
            total.add(&ev);
            self.buffer(ev, moved_in, total.bytes() - before)?;
        }
        Ok(added)
    }

    /// Encode the buffered changes into the open part once they are a portion, keeping those a later change of the transaction may still reorder.
    fn take_portion(&mut self, run: &SinkRun<'_>) -> Result<()> {
        if self.buf.fresh.0 < PORTION.0 && self.buf.fresh.1 < PORTION.1 {
            return Ok(());
        }
        self.buf.fresh = (0, 0);
        let settled = self.buf.moved.settled(self.buf.rows.len());
        self.append(settled, run.cells, run.format)?;
        self.buf.moved.written(settled);
        let terms = TxTerms {
            tag: run.engine.label(),
            subject: "a transaction that moves rows to other keys",
            unit: "transaction",
            label: "",
            repeats: "",
            head: PORTION,
        };
        check_tx_buffer_caps(&terms, self.buf.rows.len(), self.buf.bytes, run.held_caps)
    }

    /// Encode the first `rows` buffered changes into the open part, closing it where the next row would pass the partition budget.
    fn append(&mut self, rows: usize, cells: &value::CellRules, format: FormatType) -> Result<()> {
        let taken: Vec<ChangeEvent> = if rows == self.buf.rows.len() {
            self.buf.bytes = 0;
            std::mem::take(&mut self.buf.rows)
        } else {
            let taken: Vec<ChangeEvent> = self.buf.rows.drain(..rows).collect();
            if !taken.is_empty() {
                self.buf.bytes = self.buf.rows.iter().map(ChangeEvent::estimated_bytes).sum();
            }
            taken
        };
        if taken.is_empty() {
            return Ok(());
        }
        let out = &mut self.out;
        let schema = ensure_schema(
            &mut self.shape.schema,
            &mut out.columns,
            &taken,
            &out.row_hash,
        )?;
        let (batch, nulled) = flush(
            &taken,
            &schema,
            &out.columns,
            cells,
            &out.row_hash,
            &out.overridden,
        )?;
        drop(taken);
        let budget = out.partition.as_ref();
        let buckets = budget
            .and_then(|r| crate::pipeline::batch_partition_buckets(&batch, r).map(|b| (r.cap, b)));
        let mut from = 0;
        while from < batch.num_rows() {
            let mut part = match self.open.take() {
                Some(part) => part,
                None => OpenPart::create(&schema, format).map_err(unwritten_part)?,
            };
            let mut fit = batch.num_rows() - from;
            if let Some((cap, buckets)) = &buckets {
                let rest = buckets.get(from..).unwrap_or_default();
                fit = crate::plan::rollover::rows_that_fit(&part.buckets, rest, *cap);
                if fit == 0 {
                    self.closed
                        .push(part.close(budget).map_err(unwritten_part)?);
                    continue;
                }
                part.buckets.extend(rest.iter().take(fit));
            }
            part.write(&batch.slice(from, fit), &out.columns)
                .map_err(unwritten_part)?;
            from += fit;
            self.open = Some(part);
        }
        if let Some(part) = &mut self.open {
            for (name, n) in nulled {
                let held = part.held.nulled.entry(name).or_insert(0);
                *held += n;
            }
        }
        Ok(())
    }

    /// Encode what is still buffered and upload every part the table has on local disk, stopping at the first failure.
    fn land(
        &mut self,
        engine: SourceType,
        cells: &value::CellRules,
        format: FormatType,
        token: &str,
    ) -> FlushedParts {
        let mut landed = Vec::new();
        let outcome = self.land_into(&mut landed, engine, cells, format, token);
        (landed, outcome)
    }

    /// [`Self::land`], pushing each part onto `landed` as it becomes durable.
    fn land_into(
        &mut self,
        landed: &mut Vec<FlushedPart>,
        engine: SourceType,
        cells: &value::CellRules,
        format: FormatType,
        run_token: &str,
    ) -> Result<()> {
        self.append(self.buf.rows.len(), cells, format)?;
        self.buf.fresh = (0, 0);
        self.buf.moved.reset();
        if let Some(part) = self.open.take() {
            self.closed.push(
                part.close(self.out.partition.as_ref())
                    .map_err(unwritten_part)?,
            );
        }
        let closed = std::mem::take(&mut self.closed);
        warn_of_nulled_dates(engine, &closed);
        for (k, ClosedPart { tmp, held }) in closed.into_iter().enumerate() {
            let file_name = format!(
                "{}{:06}.{}",
                part_prefix(run_token),
                self.delivered.seq + k,
                format.label()
            );
            let sent = std::sync::atomic::AtomicU64::new(0);
            let part = write_part_file(self.out.dest, &tmp, held.rows, file_name, &sent)?;
            landed.push((part, held));
        }
        Ok(())
    }

    /// Account for a part that is durable at the destination: checksums, ledger, part list, buffer.
    fn record_part(
        &mut self,
        part: PartRecord,
        held: PartFacts,
        format: FormatType,
        ledger: Option<(&crate::state::StateStore, &str, &str)>,
    ) {
        for (name, sum) in held.sums {
            let e = self.delivered.column_sums.entry(name).or_insert(0);
            *e = seeded!(
                "cdc-checksum-of-the-last-part-only",
                sum,
                e.wrapping_add(sum)
            );
        }
        for (name, n) in held.nulled {
            *self.delivered.nulled.entry(name).or_insert(0) += n;
        }
        let ledger_name = ledger_part_name(&self.out.table, &part.file_name);
        if let Some((state, export_name, run_id)) = ledger
            && let Err(e) = state
                .parts()
                .record_durable_part(crate::state::DurablePart {
                    run_id,
                    export_name,
                    file_name: &ledger_name,
                    rows: part.rows,
                    bytes: to_i64(part.bytes),
                    format: format.label(),
                    compression: Some(part_compression(format).label()),
                    mode: "cdc",
                    cursor_high: None,
                    content_fingerprint: &part.fingerprint,
                    content_md5: &part.md5,
                })
        {
            log::warn!(
                "cdc: ledger write failed for '{}' (the part IS durable): {e:#}",
                part.file_name
            );
        }
        self.delivered.parts.push(part);
        self.delivered.seq += 1;
    }
}

/// The sink at `at`, an index found among the same `sinks`.
fn sink_at<'s, 'a>(sinks: &'s mut [TableSink<'a>], at: usize) -> Result<&'s mut TableSink<'a>> {
    let held = sinks.len();
    sinks.get_mut(at).ok_or_else(|| {
        crate::error::coded(
            crate::error::codes::INTERNAL_RUN_INVARIANT,
            format!("cdc: a change was routed to table sink {at} of {held}"),
        )
    })
}

/// The **durable sequence** for one roll — the invariant that makes the run at-least-once.
pub(crate) fn roll_wrote_a_part(part_counts: &[usize]) -> bool {
    part_counts.iter().any(|&n| n > 0)
}

/// The tables of one file drain and the changes they hold between rolls.
struct FileSink<'r, 'a> {
    sinks: Vec<TableSink<'a>>,
    run: SinkRun<'r>,
    policy: RolloverPolicy,
    reschema: Option<Reschema<'a>>,
    /// Whether the outputs' columns were read after the last change this run reads was written.
    columns_settled: bool,
    /// Cumulative decoded bytes read from the source this run.
    read_bytes: Arc<std::sync::atomic::AtomicU64>,
    /// The changes held since the last roll.
    held: usize,
    /// The resident bytes of the changes held since the last roll.
    held_bytes: ResidentBytes,
}

impl FileSink<'_, '_> {
    /// Drain the stream into parts, rolling and acknowledging at commit boundaries until it is dry or capped.
    fn drain(&mut self, mut drain: Drain<'_>) -> Result<()> {
        loop {
            let over = match drain.read()? {
                Read::Change(ev) => {
                    if !self.take(*ev, &mut drain)? {
                        continue;
                    }
                    true
                }
                Read::PassOver => false,
                Read::End => true,
            };
            if pass_must_roll(drain.owes_an_ack(), self.held) {
                self.roll(&mut drain)?;
            }
            if over {
                break;
            }
        }
        drain.close().map(drop)
    }

    /// Take one change, rolling when a part is due; whether the event cap ends the drain with it.
    fn take(&mut self, ev: ChangeEvent, drain: &mut Drain<'_>) -> Result<bool> {
        let committed = ev.committed;
        let commit_at = committed.then(|| ev.position.clone());
        seeded!(
            "cdc-roll-checkpoints-its-trigger",
            {
                if committed {
                    drain.commit(ev.position.clone());
                }
            },
            ()
        );
        let engine = self.run.engine;
        let captured = self
            .sinks
            .iter()
            .position(|s| table_matches(engine, &s.out.table, &ev.schema, &ev.table));
        if let Some(at) = captured {
            self.buffer(at, ev, drain)?;
        }
        if let Some(at) = commit_at {
            drain.commit(at);
        }
        if captured.is_some() && self.roll_is_due(committed) {
            self.roll(drain)?;
        }
        Ok(committed && drain.stops_at_cap()?)
    }

    /// Whether the changes held make a part, asked after a change that ended its transaction or not.
    fn roll_is_due(&self, committed: bool) -> bool {
        self.policy
            .should_roll(self.held, self.held_bytes.bytes(), committed)
    }

    /// Buffer one change of the table at `at`, under the columns it was written by.
    fn buffer(&mut self, at: usize, mut ev: ChangeEvent, drain: &mut Drain<'_>) -> Result<()> {
        ev.raise_poison()?;
        let committed = ev.committed;
        let sink = sink_at(&mut self.sinks, at)?;
        let lacking = seeded!(
            "cdc-hot-added-column-dropped",
            Vec::<String>::new(),
            columns_the_schema_lacks(&sink.out.columns, &sink.shape.gone, &ev)
        );
        let moved = sink.columns_moved(&ev, &lacking, &mut self.reschema, self.columns_settled)?;
        if let Some((fresh, moved)) = moved {
            self.roll(drain)?;
            log::warn!("{moved}");
            sink_at(&mut self.sinks, at)?.continue_under(fresh);
        }
        let sink = sink_at(&mut self.sinks, at)?;
        sink.refuse_a_replaced_column(&ev)?;
        sink.fill_columns_the_image_lacks(&mut ev);
        self.read_bytes.fetch_add(
            u64::try_from(ev.payload_bytes()).unwrap_or(u64::MAX),
            std::sync::atomic::Ordering::Relaxed,
        );
        let split = partition_guard::split_move(
            &ev,
            &sink.out.key,
            sink.out.partition_guard.as_ref(),
            &sink.out.columns,
            self.run.engine,
            self.run.cells,
        )?;
        let routed = match split {
            Some((delete, mut insert)) => {
                insert.seq = drain.next_seq(&insert.position);
                vec![(delete, false), (insert, true)]
            }
            None => vec![(ev, false)],
        };
        let added = sink.buffer_routed(routed, &mut self.held_bytes)?;
        self.held += added;
        drain.count(added);
        if !self.roll_is_due(committed) {
            sink_at(&mut self.sinks, at)?.take_portion(&self.run)?;
        }
        Ok(())
    }

    /// Deliver every change held and acknowledge the last commit taken.
    fn roll(&mut self, drain: &mut Drain<'_>) -> Result<()> {
        roll_all(&mut self.sinks, &self.run, drain)?;
        self.held = 0;
        self.held_bytes.reset();
        Ok(())
    }
}

/// Deliver every part held, then checkpoint and acknowledge the last commit taken, in that order.
fn roll_all(sinks: &mut [TableSink<'_>], run: &SinkRun<'_>, drain: &mut Drain<'_>) -> Result<()> {
    if seeded!(
        "cdc-position-saved-before-the-parts",
        drain.owes_an_ack(),
        false
    ) {
        drain.save_last()?;
        drain.ack()?;
    }
    let mut pending: Vec<&mut TableSink<'_>> = sinks.iter_mut().filter(|s| s.has_rows()).collect();
    let markers: Vec<(&dyn crate::destination::Destination, RunManifest)> = pending
        .iter()
        .filter(|s| s.owes_marker())
        .map(|s| (s.out.dest, s.running_marker(run)))
        .collect();
    crate::workers::run_each(&markers, |(dest, marker)| {
        write_manifest_as(*dest, marker, Commit::RunCopyOnly).map(|_| ())
    })
    .into_iter()
    .collect::<Result<()>>()?;
    drop(markers);
    for sink in pending.iter_mut().filter(|s| s.owes_marker()) {
        sink.delivered.marked = true;
    }
    let uploaded = {
        let view: Vec<std::sync::Mutex<&mut TableSink<'_>>> = pending
            .iter_mut()
            .map(|s| std::sync::Mutex::new(&mut **s))
            .collect();
        let (engine, cells, format, run_token) = (run.engine, run.cells, run.format, run.run_token);
        crate::workers::run_each(&view, |s| {
            let mut sink = s.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            Ok(sink.land(engine, cells, format, run_token))
        })
    };
    let mut first_err = None;
    let mut part_counts = Vec::new();
    for (sink, flushed) in pending.into_iter().zip(uploaded) {
        let (parts, outcome) = flushed.unwrap_or_else(|panicked| (Vec::new(), Err(panicked)));
        part_counts.push(parts.len());
        for (part, held) in parts {
            sink.record_part(
                part,
                held,
                run.format,
                run.state.map(|st| (st, run.export_name, run.run_id)),
            );
        }
        if let Err(e) = outcome {
            first_err.get_or_insert(e);
        }
    }
    if let Some(e) = first_err {
        return Err(e);
    }
    let wrote_parts = roll_wrote_a_part(&part_counts);
    crate::test_hook::maybe_panic_at("cdc_after_flush_before_ack");
    if wrote_parts {
        crate::test_hook::maybe_pause_at("cdc_after_parts_before_ack");
    }
    if drain.owes_an_ack() {
        run.hold.confirm()?;
        declare_parts(sinks, run)?;
        drain.save_last()?;
        crate::test_hook::maybe_panic_at("cdc_after_checkpoint_before_ack");
        drain.ack()?;
        crate::test_hook::maybe_panic_at("cdc_after_ack");
        if wrote_parts {
            crate::test_hook::maybe_panic_at("cdc_after_ack_of_parts");
        }
    }
    Ok(())
}

/// Write the manifest of every table that delivered parts since its last one.
fn declare_parts(sinks: &mut [TableSink<'_>], run: &SinkRun<'_>) -> Result<()> {
    let mut dirty: Vec<&mut TableSink<'_>> = sinks
        .iter_mut()
        .filter(|s| s.delivered.parts.len() != s.delivered.manifested)
        .collect();
    for sink in &mut dirty {
        sink.delivered.offered = sink.delivered.parts.len();
    }
    let pending: Vec<(&dyn crate::destination::Destination, RunManifest)> = dirty
        .iter()
        .map(|s| (s.out.dest, s.manifest(run)))
        .collect();
    crate::workers::run_each(&pending, |(dest, manifest)| {
        write_manifest_as(*dest, manifest, Commit::RunCopyOnly).map(|_| ())
    })
    .into_iter()
    .collect::<Result<()>>()?;
    drop(pending);
    for sink in &mut dirty {
        sink.delivered.manifested = sink.delivered.parts.len();
    }
    Ok(())
}

/// Stream canonical changes to typed Parquet/CSV parts.
pub(crate) fn run_to_files(
    stream: &mut dyn ChangeStream,
    cfg: SinkConfig<'_>,
) -> (Vec<RunManifest>, Result<()>) {
    let run_token = file_token(&cfg.run_id);
    let mut files = FileSink {
        sinks: cfg.outputs.into_iter().map(TableSink::new).collect(),
        run: SinkRun {
            engine: cfg.engine,
            cells: cfg.cells,
            format: cfg.format,
            export_name: &cfg.export_name,
            run_token: &run_token,
            run_id: &cfg.run_id,
            started_at: &cfg.started_at,
            state: cfg.state,
            held_caps: (max_tx_rows(), max_tx_bytes()),
            hold: &cfg.hold,
        },
        policy: RolloverPolicy {
            rollover_rows: cfg.rollover,
            rollover_bytes: cfg.rollover_memory_bytes,
        },
        reschema: cfg.reschema,
        columns_settled: cfg.columns_settled,
        read_bytes: cfg.read_bytes,
        held: 0,
        held_bytes: ResidentBytes::default(),
    };
    let tables: Vec<String> = files.sinks.iter().map(|s| s.out.table.clone()).collect();
    let permit = || cfg.hold.check();
    let drained = files.drain(
        Drain::new(stream, &tables, cfg.checkpoint.as_deref(), cfg.max_events)
            .while_permitted(&permit),
    );

    crate::test_hook::maybe_panic_at("cdc_before_manifest");

    close_run(&files.sinks, &files.run, drained)
}

/// Write every table's manifest after a clean drain, or close the markers of a failed one.
fn close_run(
    sinks: &[TableSink<'_>],
    run: &SinkRun<'_>,
    drain: Result<()>,
) -> (Vec<RunManifest>, Result<()>) {
    let drain = drain.and_then(|()| run.hold.confirm());
    let manifests: Vec<RunManifest> = sinks.iter().map(|s| s.manifest(run)).collect();
    let write_err: Option<anyhow::Error> = if drain.is_ok() {
        let jobs: Vec<(&dyn crate::destination::Destination, &RunManifest)> = sinks
            .iter()
            .zip(&manifests)
            .map(|(s, m)| (s.out.dest, m))
            .collect();
        crate::workers::run_each(&jobs, |(dest, manifest)| {
            write_manifest(*dest, manifest).and_then(|d| d.stop())
        })
        .into_iter()
        .filter_map(Result::err)
        .min_by_key(is_unmarked_stop)
    } else {
        if run.hold.check().is_err() {
            sinks.iter().for_each(TableSink::remove_undeclared);
        }
        for s in sinks
            .iter()
            .filter(|s| s.delivered.marked && s.delivered.manifested == 0)
        {
            if let Err(e) = s.close_marker(run) {
                log::warn!(
                    "cdc: could not close the running marker of '{}': {e:#}",
                    s.out.table
                );
            }
        }
        None
    };
    match (drain, write_err) {
        (Err(e), _) => (manifests, Err(e)),
        (Ok(()), Some(e)) => (manifests, Err(e)),
        (Ok(()), None) => (manifests, Ok(())),
    }
}

/// Build the sink schema once, on the first flush.
fn ensure_schema(
    schema: &mut Option<SchemaRef>,
    columns: &mut [TypeMapping],
    events: &[ChangeEvent],
    row_hash: &crate::config::RowHash,
) -> Result<SchemaRef> {
    if let Some(known) = schema {
        return Ok(known.clone());
    }
    refine_decimal_scales(columns, events);
    let mut fields = vec![
        Field::new("__op", DataType::Utf8, false),
        Field::new("__pos", DataType::Utf8, false),
        Field::new("__seq", DataType::Int64, false),
    ];
    for m in columns.iter() {
        match build_arrow_field(m) {
            Some(f) if value::is_buildable(f.data_type()) => fields.push(f),
            _ => crate::rivet_bail!(
                crate::error::codes::INTERNAL_TYPE_BUILDER,
                "cdc: column '{}' is planned as {:?}, which the CDC builder cannot build",
                m.column_name,
                m.arrow_type
            ),
        }
    }
    if row_hash.enabled() {
        fields.push(Field::new(
            crate::enrich::COL_ROW_HASH,
            DataType::Int64,
            false,
        ));
    }
    Ok(schema.insert(Arc::new(Schema::new(fields))).clone())
}

/// Fill a `Decimal128` column's scale from the data when the resolved scale is the `0` placeholder (SQL Server).
fn refine_decimal_scales(columns: &mut [TypeMapping], events: &[ChangeEvent]) {
    for (i, m) in columns.iter_mut().enumerate() {
        let Some(DataType::Decimal128(p, 0)) = m.arrow_type else {
            continue;
        };
        let scale = events
            .iter()
            .filter_map(|e| {
                let img = if e.op.values_live_in_before() {
                    e.before.as_ref()
                } else {
                    e.after.as_ref()
                };
                img.and_then(|v| v.get(i))
            })
            .filter_map(|rv| match rv {
                RivetValue::Bytes(b) => std::str::from_utf8(b)
                    .ok()
                    .and_then(|s| s.split_once('.').map(|(_, f)| f.len())),
                RivetValue::Null
                | RivetValue::Bool(_)
                | RivetValue::Int(_)
                | RivetValue::UInt(_)
                | RivetValue::Float(_)
                | RivetValue::DateTime(_)
                | RivetValue::TimeMicros(_)
                | RivetValue::TimeNanos(_)
                | RivetValue::Array(_) => None,
            })
            .max();
        if let Some(s) = scale {
            m.arrow_type = Some(DataType::Decimal128(p, i8::try_from(s).unwrap_or(i8::MAX)));
        }
    }
}

/// One cell of a row image, resolved by NAME (`flush` refuses a nameless image first).
pub(crate) fn image_cell<'e>(
    e: &'e ChangeEvent,
    col: &str,
    memo: Option<(&std::sync::Arc<[String]>, Option<usize>)>,
) -> Option<&'e RivetValue> {
    let vals = if e.op.values_live_in_before() {
        e.before.as_ref()?
    } else {
        e.after.as_ref()?
    };
    let names = e.image_names.as_ref()?;
    memo.filter(|(m, _)| std::sync::Arc::ptr_eq(m, names))
        .map(|(_, j)| j)
        .unwrap_or_else(|| names.iter().position(|n| n == col))
        .and_then(|j| vals.get(j))
}

/// Must this drain pass ROLL — flush, checkpoint and ack?
pub(crate) fn pass_must_roll(unacked_commit: bool, buffered_rows: usize) -> bool {
    unacked_commit || buffered_rows > 0
}

/// The O(1) name-lookup memo `image_cell` takes.
pub(crate) fn image_name_memo<'a>(
    events: &'a [ChangeEvent],
    col: &str,
) -> Option<(&'a std::sync::Arc<[String]>, Option<usize>)> {
    let names = events.iter().find_map(|e| e.image_names.as_ref())?;
    Some((names, names.iter().position(|n| n == col)))
}

/// The labels `e`'s binlog table map carries for `column`, when the catalog cannot be trusted to spell them.
fn wire_labels<'a>(e: &'a ChangeEvent, column: &str) -> Option<&'a value::WireLabels> {
    e.image_labels
        .as_deref()?
        .iter()
        .find(|w| w.column == column)
}

type NameMemo<'a> = Option<(&'a Arc<[String]>, Option<usize>)>;

/// The fix of `m`'s cells and the row each starts at: one entry per run of rows written under one table map.
fn fixes_of(
    events: &[ChangeEvent],
    m: &TypeMapping,
    rules: &value::CellRules,
    dt: &DataType,
) -> Vec<(usize, Option<Box<dyn value::CellFix>>)> {
    let same = |a: &ChangeEvent, b: &ChangeEvent| match (&a.image_types, &b.image_types) {
        (Some(a), Some(b)) => Arc::ptr_eq(a, b),
        (None, None) => true,
        (Some(_), None) | (None, Some(_)) => false,
    };
    let mut fixes: Vec<(usize, Option<Box<dyn value::CellFix>>)> = Vec::new();
    let mut last: Option<&ChangeEvent> = None;
    for (row, e) in events.iter().enumerate() {
        if last.is_none_or(|l| !same(l, e)) {
            fixes.push((row, (rules.fix)(e, m, dt)));
        }
        last = Some(e);
    }
    fixes
}

/// The fix `fixes` holds for `row`.
fn fix_of_row(
    fixes: &[(usize, Option<Box<dyn value::CellFix>>)],
    row: usize,
) -> Option<&dyn value::CellFix> {
    let after = fixes.partition_point(|(from, _)| *from <= row);
    fixes.get(after.checked_sub(1)?)?.1.as_deref()
}

/// A time of day under a declared microsecond `time` drops its 100 ns digit, as the batch reader does.
fn cut_to_micros(v: RivetValue) -> RivetValue {
    match v {
        RivetValue::TimeNanos(ns) => RivetValue::TimeMicros(ns.div_euclid(1_000)),
        other @ (RivetValue::Null
        | RivetValue::Bool(_)
        | RivetValue::Int(_)
        | RivetValue::UInt(_)
        | RivetValue::Float(_)
        | RivetValue::DateTime(_)
        | RivetValue::TimeMicros(_)
        | RivetValue::Bytes(_)
        | RivetValue::Array(_)) => other,
    }
}

/// The cells of one column after the engine fix and the batch text form, or `None` when neither applies.
fn column_cells(
    events: &[ChangeEvent],
    m: &TypeMapping,
    (cells, dt, declared): (&value::CellRules, &DataType, bool),
    fixes: &[(usize, Option<Box<dyn value::CellFix>>)],
    memo: NameMemo<'_>,
) -> std::result::Result<Option<Vec<Option<RivetValue>>>, value::CellRefusal> {
    let iso = value::iso_nanos_zone(m);
    let grades = cells.grades_text(dt, declared);
    let cut = declared
        && matches!(
            dt,
            DataType::Time64(arrow::datatypes::TimeUnit::Microsecond)
        );
    if !cut
        && fixes.iter().all(|(_, fix)| fix.is_none())
        && iso.is_none()
        && !grades
        && !value::prints_stamp_text(cells, &m.source_native_type, dt)
    {
        return Ok(None);
    }
    events
        .iter()
        .enumerate()
        .map(|(row, e)| {
            image_cell(e, &m.column_name, memo)
                .map(|v| {
                    let fixed = match fix_of_row(fixes, row) {
                        Some(fix) => {
                            fix.apply_cell(row, v, wire_labels(e, &m.column_name), &e.table)?
                        }
                        None => v.clone(),
                    };
                    let cell = match iso {
                        Some(zoned) => value::stamp_iso_nanos(zoned, fixed),
                        None if cut => cut_to_micros(fixed),
                        None => value::stamp_text(cells, dt, fixed),
                    };
                    if grades {
                        value::utf8_cell(row, cell)
                    } else {
                        Ok(cell)
                    }
                })
                .transpose()
        })
        .collect::<std::result::Result<_, _>>()
        .map(Some)
}

/// How many dates of a column a fix turned into NULL.
fn nulled_dates(
    events: &[ChangeEvent],
    column: &str,
    memo: Option<(&Arc<[String]>, Option<usize>)>,
    fixes: &[(usize, Option<Box<dyn value::CellFix>>)],
    cells: &[Option<RivetValue>],
) -> u64 {
    let nulled = events
        .iter()
        .enumerate()
        .zip(cells)
        .filter(|((row, e), out)| {
            match (out, image_cell(e, column, memo), fix_of_row(fixes, *row)) {
                (Some(out), Some(input), Some(fix)) => fix.nulled_a_date(input, out),
                _ => false,
            }
        })
        .count();
    to_u64(nulled)
}

#[allow(clippy::too_many_arguments)]
fn flush(
    events: &[ChangeEvent],
    schema: &SchemaRef,
    columns: &[TypeMapping],
    rules: &value::CellRules,
    row_hash: &crate::config::RowHash,
    overridden: &std::collections::HashSet<String>,
) -> Result<(RecordBatch, Vec<(String, u64)>)> {
    let ops: ArrayRef = Arc::new(
        events
            .iter()
            .map(|e| Some(e.op.as_str()))
            .collect::<StringArray>(),
    );
    let poss: ArrayRef = Arc::new(
        events
            .iter()
            .map(|e| Some(e.position.json().to_string()))
            .collect::<StringArray>(),
    );
    let seqs: ArrayRef = Arc::new(events.iter().map(|e| to_i64(e.seq)).collect::<Int64Array>());
    for ev in events {
        if ev.image_names.is_none() {
            crate::rivet_bail!(
                crate::error::codes::SOURCE_CDC_UNDECODABLE,
                "cdc: {}.{}: a change image carries no column names; rivet never maps values \
                 by position, which puts them under the wrong names after a column reorder or ALTER.",
                ev.schema,
                ev.table
            );
        }
        if let Some((n, nnames)) = named_image_arity_mismatch(ev) {
            return Err(crate::source::cdc::partial_image_refusal(
                &ev.schema, &ev.table, n, nnames,
            ));
        }
    }

    let mut arrays: Vec<ArrayRef> = vec![ops, poss, seqs];
    let mut nulled_cells: Vec<(String, u64)> = Vec::new();
    for m in columns {
        let dt = schema.field(arrays.len()).data_type();
        let fixes = fixes_of(events, m, rules, dt);
        let memo = image_name_memo(events, &m.column_name);
        let refuse = |r: value::CellRefusal| {
            r.into_error(&m.column_name, dt, overridden.contains(&m.column_name))
        };
        let owned = column_cells(
            events,
            m,
            (rules, dt, overridden.contains(&m.column_name)),
            &fixes,
            memo,
        )
        .map_err(refuse)?;
        if let Some(o) = &owned {
            let nulled = nulled_dates(events, &m.column_name, memo, &fixes, o);
            if nulled > 0 {
                nulled_cells.push((m.column_name.clone(), nulled));
            }
        }
        let cells: Vec<Option<&RivetValue>> = match &owned {
            Some(o) => o.iter().map(|c| c.as_ref()).collect(),
            None => events
                .iter()
                .map(|e| image_cell(e, &m.column_name, memo))
                .collect(),
        };
        let arr = value::build_column(dt, &cells).map_err(refuse)?;
        let source_sum = value::cells_checksum(dt, &cells);
        let arrow_sum = crate::source::value_checksum::array_checksum(arr.as_ref());
        if source_sum != arrow_sum {
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_VALUE_CONVERTER,
                "cdc value checksum mismatch in column '{}': source={source_sum} \
                 arrow={arrow_sum} — the value converter changed a value between \
                 decode and Arrow build",
                m.column_name
            );
        }
        arrays.push(arr);
    }
    let batch = if row_hash.enabled() {
        let data: Vec<String> = columns.iter().map(|m| m.column_name.clone()).collect();
        let covered = crate::enrich::stream_hash_columns(&data, row_hash)?;
        let base = Arc::new(Schema::new(
            schema
                .fields()
                .iter()
                .take(arrays.len())
                .cloned()
                .collect::<Vec<_>>(),
        ));
        let bare =
            RecordBatch::try_new(base, arrays.clone()).or_code(&codes::INTERNAL_TYPE_BUILDER)?;
        arrays.push(crate::enrich::row_hash_array(&bare, &covered)?);
        RecordBatch::try_new(schema.clone(), arrays).or_code(&codes::INTERNAL_TYPE_BUILDER)?
    } else {
        RecordBatch::try_new(schema.clone(), arrays).or_code(&codes::INTERNAL_TYPE_BUILDER)?
    };
    crate::source::refuse_decimal_overflow(&batch)?;
    crate::source::refuse_non_json(&batch, |c| overridden.contains(c))?;

    Ok((batch, nulled_cells))
}

/// The source-column checksums of the rows one part holds (the meta columns and row hash excluded).
fn slice_column_sums(part: &RecordBatch, columns: &[TypeMapping]) -> Vec<(String, u64)> {
    columns
        .iter()
        .enumerate()
        .map(|(i, m)| {
            let sum = crate::source::value_checksum::array_checksum(part.column(3 + i).as_ref());
            (m.column_name.clone(), sum)
        })
        .collect()
}

/// The warning for a declared partition this table's parts cannot be budgeted by.
pub(crate) fn unbudgetable_partition_warning(
    table: &str,
    rollover: Option<&crate::plan::rollover::PartitionRollover>,
    columns: &[TypeMapping],
) -> Option<String> {
    use arrow::datatypes::DataType;
    let r = rollover?;
    let dated = columns.iter().any(|c| {
        c.column_name == r.column
            && matches!(
                c.arrow_type,
                Some(DataType::Date32 | DataType::Date64 | DataType::Timestamp(..))
            )
    });
    (!dated).then(|| {
        format!(
            "cdc table '{table}': the load partitions by `{}`, which this stream does not write \
             as a date or timestamp column — its change parts cannot be kept within the \
             {}-partition load budget, and a wide history will be refused at load time",
            r.column, r.cap
        )
    })
}

/// The parts a table made durable in one roll, and whether it finished.
type FlushedParts = (Vec<FlushedPart>, Result<()>);

/// One uploaded part and what its rows add to the manifest.
type FlushedPart = (PartRecord, PartFacts);

/// The name a CDC part is recorded under in `file_log`.
pub(crate) fn ledger_part_name(table: &str, file_name: &str) -> String {
    format!("{table}/{file_name}")
}

/// How a CDC part is compressed, per format — the ONE place that decides.
pub(crate) fn part_compression(format: FormatType) -> CompressionType {
    match format {
        FormatType::Csv => CompressionType::None,
        FormatType::Parquet => CompressionType::Zstd,
    }
}

/// Assemble one table's `RunManifest` from its committed parts (hand-built.
#[allow(clippy::too_many_arguments)]
fn build_manifest(
    engine: SourceType,
    column_sums: &std::collections::BTreeMap<String, u64>,
    nulled: &std::collections::BTreeMap<String, u64>,
    out: &TableOutput<'_>,
    export_name: &str,
    format: FormatType,
    run_id: &str,
    started_at: &str,
    parts: &[PartRecord],
) -> RunManifest {
    RunManifest {
        manifest_version: MANIFEST_VERSION,
        split_window: None,
        mode: "cdc".to_string(),
        run_id: run_id.to_string(),
        export_family: export_name.to_string(),
        export_name: out.table.clone(),
        started_at: started_at.to_string(),
        finished_at: chrono::Utc::now().to_rfc3339(),
        status: ManifestStatus::Success,
        source: ManifestSource {
            extraction: Some(crate::manifest::ExtractionMetadata {
                strategy: "cdc".to_string(),
                cursor_column: None,
                cursor_type: None,
                cursor_low: None,
                cursor_high: None,
                source_row_count: None,
                from_first_key: None,
            }),
            engine: engine.label().to_string(),
            schema: None,
            table: Some(out.table.clone()),
        },
        destination: ManifestDestination {
            kind: "cdc".to_string(),
            uri: out.dest_uri.clone(),
        },
        row_hash: crate::enrich::RowHashContract::of(&out.row_hash),
        format: format.label().to_string(),
        compression: part_compression(format).label().to_string(),
        schema_fingerprint: String::new(),
        row_count: parts.iter().map(|p| p.rows).sum(),
        part_count: to_u32(parts.len()),
        parts: parts
            .iter()
            .enumerate()
            .map(|(i, p)| ManifestPart {
                part_id: to_u32(i + 1),
                path: p.file_name.clone(),
                rows: p.rows,
                size_bytes: p.bytes,
                content_fingerprint: p.fingerprint.clone(),
                content_md5: p.md5.clone(),
                status: PartStatus::Committed,
            })
            .collect(),
        checksum_render: Some(crate::source::value_checksum::CHECKSUM_RENDER_ID.to_string()),
        column_checksums: Some(
            column_sums
                .iter()
                .map(|(name, sum)| crate::manifest::ColumnChecksum {
                    name: name.clone(),
                    checksum: sum.to_string(),
                })
                .collect(),
        ),
        checksum_key_column: None,
        filled_columns: (!out.fills.stated.is_empty()).then(|| out.fills.stated.clone()),
        renamed_columns: (!out.fills.renamed.is_empty()).then(|| out.fills.renamed.clone()),
        nulled_cells: (!nulled.is_empty())
            .then(|| nulled.iter().map(|(c, n)| (c.clone(), *n)).collect()),
    }
}

#[cfg(test)]
mod partition_budget_tests {
    use crate::pipeline::cdc::sink;
    use crate::pipeline::cdc::sink::unbudgetable_partition_warning;

    /// A full disk names the temporary directory and keeps its cause; an error that is not the disk's stays as it was.
    #[test]
    fn a_part_the_disk_refused_names_the_temporary_directory() {
        let full = std::io::Error::from(std::io::ErrorKind::StorageFull);
        let named = format!(
            "{:#}",
            crate::pipeline::cdc::sink::unwritten_part(anyhow::Error::uncoded(full))
        );
        let dir = std::env::temp_dir().display().to_string();
        assert!(
            named.contains(&dir) && named.contains("TMPDIR"),
            "got: {named}"
        );
        assert!(named.ends_with("no storage space"), "got: {named}");
        let other = crate::pipeline::cdc::sink::unwritten_part(anyhow::Error::uncoded(
            "x".parse::<i64>().unwrap_err(),
        ));
        assert_eq!(format!("{other:#}"), "invalid digit found in string");
    }

    /// Small slices of changes share one row group: the part's writer lets go only past its memory limit.
    #[test]
    fn small_slices_of_changes_stay_in_one_row_group() {
        use arrow::array::{ArrayRef, Int64Array};
        let ids: ArrayRef = std::sync::Arc::new(Int64Array::from(vec![1, 2, 3]));
        let rows = arrow::record_batch::RecordBatch::try_from_iter([("id", ids)]).unwrap();
        let mut part =
            sink::OpenPart::create(&rows.schema(), crate::config::FormatType::Parquet).unwrap();
        for _ in 0..3 {
            part.write(&rows, &[]).unwrap();
        }
        let closed = part.close(None).unwrap();
        let file = std::fs::File::open(closed.tmp.path()).unwrap();
        let read =
            parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
        let groups = read.metadata().row_groups().iter();
        assert_eq!(groups.map(|g| g.num_rows()).collect::<Vec<_>>(), [9]);
    }

    #[test]
    fn each_part_checksum_is_read_from_its_own_source_column_past_the_meta_columns() {
        use crate::source::value_checksum::array_checksum;
        use crate::types::{RivetType, TypeFidelity, TypeMapping};
        use arrow::array::{ArrayRef, Int64Array};
        use arrow::datatypes::DataType;
        let col = |name: &str| TypeMapping {
            column_name: name.into(),
            source_native_type: String::new(),
            rivet_type: RivetType::Int64,
            arrow_type: Some(DataType::Int64),
            fidelity: TypeFidelity::Exact,
            nullable: true,
            warnings: vec![],
            delivery: crate::types::Delivery::Native,
            refusal: None,
            once_probed_as: None,
            number: None,
        };
        let arrays: Vec<ArrayRef> = (0..5i64)
            .map(|k| crate::test_arrow::array_ref(Int64Array::from(vec![k * 10 + 1, k * 10 + 2])))
            .collect();
        let batch = arrow::record_batch::RecordBatch::try_from_iter(
            ["m0", "m1", "m2", "a", "b"].into_iter().zip(arrays.clone()),
        )
        .unwrap();
        assert_eq!(
            sink::slice_column_sums(&batch, &[col("a"), col("b")]),
            vec![
                ("a".to_string(), array_checksum(arrays[3].as_ref())),
                ("b".to_string(), array_checksum(arrays[4].as_ref())),
            ]
        );
    }

    #[test]
    fn a_partition_the_stream_cannot_budget_is_said_and_one_it_can_is_not() {
        use crate::types::{RivetType, TypeFidelity, TypeMapping};
        use arrow::datatypes::DataType;
        let col = |name: &str, t: DataType| TypeMapping {
            column_name: name.into(),
            source_native_type: String::new(),
            rivet_type: RivetType::Int64,
            arrow_type: Some(t),
            fidelity: TypeFidelity::Exact,
            nullable: true,
            warnings: vec![],
            delivery: crate::types::Delivery::Native,
            refusal: None,
            once_probed_as: None,
            number: None,
        };
        let r = crate::plan::rollover::PartitionRollover {
            column: "created_at".into(),
            granularity: crate::config::load::Granularity::Day,
            cap: 4000,
        };
        let dated = [
            col("id", DataType::Int64),
            col("created_at", DataType::Date32),
        ];
        assert_eq!(unbudgetable_partition_warning("t", Some(&r), &dated), None);
        assert_eq!(
            unbudgetable_partition_warning("t", None, &[]),
            None,
            "nothing declared"
        );
        let mongo = [col("_id", DataType::Utf8), col("document", DataType::Utf8)];
        let w = unbudgetable_partition_warning("orders", Some(&r), &mongo).expect("absent column");
        assert!(
            w.starts_with("cdc table 'orders': the load partitions by `created_at`, which this stream does not write as a date or timestamp column"),
            "{w}"
        );
        let text = [col("created_at", DataType::Utf8)];
        assert!(
            unbudgetable_partition_warning("t", Some(&r), &text).is_some(),
            "a text column of that name is not a date"
        );
    }
}

#[cfg(test)]
mod tests {
    use crate::config::SourceType;
    use crate::pipeline::cdc::Hold;
    use crate::pipeline::cdc::sink;
    use crate::state::LoadLease;
    use std::collections::VecDeque;

    use crate::config::FormatType;
    use crate::error::Result;
    use crate::manifest::{ColumnRename, ManifestStatus, RunManifest};
    use crate::pipeline::cdc::sink::{
        FileSink, Fills, RolloverPolicy, SinkConfig, SinkRun, TableOutput, TableSink, WrittenTypes,
        column_cells, ensure_schema, fix_of_row, fixes_of, flush, image_cell, image_name_memo,
        ledger_part_name, pass_must_roll, place_lacking, refine_decimal_scales, replaced_column,
        replaced_refusal, roll_wrote_a_part, run_to_files,
    };
    use crate::source::cdc::value::RivetValue;
    use crate::source::cdc::{
        ChangeEvent, ChangeOp, ChangeStream, Drain, PORTION, Position, ResidentBytes,
        named_image_arity_mismatch, value,
    };
    use crate::types::TypeMapping;
    use arrow::array::StringArray;
    use arrow::datatypes::{DataType, Field};
    use std::sync::Arc;

    #[test]
    fn rollover_policy_count_budget_and_commit_gate() {
        let by_count = RolloverPolicy {
            rollover_rows: 3,
            rollover_bytes: None,
        };
        assert!(!by_count.should_roll(2, 0, true), "under the row count");
        assert!(by_count.should_roll(3, 0, true), "hits the row count");
        assert!(
            !by_count.should_roll(9, 0, false),
            "never roll mid-transaction (uncommitted)"
        );

        let by_budget = RolloverPolicy {
            rollover_rows: 1_000_000,
            rollover_bytes: Some(100),
        };
        assert!(!by_budget.should_roll(2, 50, true), "under the byte budget");
        assert!(
            by_budget.should_roll(2, 100, true),
            "byte budget rolls before the (huge) row count"
        );
    }

    /// The text a stream hands over for a date no calendar has.
    const NO_DAY: &[u8] = b"0000-00-00";

    /// The fixes of an engine the sink knows only by its rules.
    enum TestFix {
        /// [`NO_DAY`] becomes NULL.
        NoDay,
        /// The cell becomes the text of what the sink handed the fix; the value 9 is refused.
        Told,
    }

    impl value::CellFix for TestFix {
        fn apply_cell(
            &self,
            row: usize,
            v: &RivetValue,
            wire: Option<&value::WireLabels>,
            table: &str,
        ) -> std::result::Result<RivetValue, value::CellRefusal> {
            Ok(match self {
                Self::NoDay if *v == RivetValue::Bytes(NO_DAY.to_vec()) => RivetValue::Null,
                Self::NoDay => v.clone(),
                Self::Told if *v == RivetValue::Int(9) => {
                    return Err(value::CellRefusal::refused(row, v, "is nine".into()));
                }
                Self::Told => {
                    RivetValue::Bytes(format!("{row} {table} {v:?} {wire:?}").into_bytes())
                }
            })
        }

        fn nulled_a_date(&self, input: &RivetValue, out: &RivetValue) -> bool {
            matches!(self, Self::NoDay) && *out == RivetValue::Null && *input != RivetValue::Null
        }
    }

    /// The rules of an engine that fixes a `date` and a `told` column.
    const FIXED: value::CellRules = value::CellRules {
        fix: |_, m, _| {
            let fix = match m.source_native_type.as_str() {
                "date" => TestFix::NoDay,
                "told" => TestFix::Told,
                _ => return None,
            };
            Some(Box::new(fix))
        },
        ..value::CellRules::AS_READ
    };

    /// Fails the test once a stream is polled past any finite drive.
    fn runaway_fuse() {
        static CALLS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        assert!(
            CALLS.fetch_add(1, std::sync::atomic::Ordering::Relaxed) < 100_000,
            "a test stream was polled 100_000 times — the drive loop is not \
             terminating (the drain never ended)"
        );
    }

    /// A fake stream that yields a fixed list of changes and records every `ack`, so the test can assert the durable sequence ran once per committed part.
    struct FakeStream {
        events: VecDeque<ChangeEvent>,
        acked: Vec<Position>,
    }

    impl ChangeStream for FakeStream {
        fn engine(&self) -> SourceType {
            SourceType::Postgres
        }

        fn columns_read(&mut self, _configured: &str, _columns: &[crate::types::TypeMapping]) {}

        fn into_source(self: Box<Self>) -> Option<Box<dyn crate::source::Source>> {
            None
        }

        fn waiting(&mut self) -> Option<&mut dyn crate::source::cdc::Waiting> {
            None
        }
        fn next_change(&mut self) -> Option<Result<ChangeEvent>> {
            if self.events.is_empty() {
                runaway_fuse();
            }
            self.events.pop_front().map(Ok)
        }
        fn ack(&mut self, position: &Position) -> Result<()> {
            self.acked.push(position.clone());
            Ok(())
        }

        fn row_image(&mut self, _tables: &[String]) -> Result<crate::source::cdc::RowImage> {
            Ok(crate::source::cdc::RowImage::Whole)
        }

        fn retention_warnings(&mut self) -> Vec<String> {
            Vec::new()
        }

        fn opened_keys(&self) -> &crate::source::cdc::OpenedKeys {
            &crate::source::cdc::OpenedKeys::NOT_READ
        }

        fn resolved_identity(&self, _configured: &str) -> Option<(String, String)> {
            None
        }

        fn readable_columns(
            &self,
            _configured: &str,
        ) -> Option<crate::source::cdc::ReadableColumns> {
            None
        }

        fn drained_frontier(&self) -> Option<Position> {
            None
        }

        fn checkpoint_of(&self, position: &Position) -> Position {
            position.clone()
        }
    }

    /// A [`FrontierStream`] whose run loses its lease once `.2` changes are left.
    struct StallingStream<'l>(FakeStream, Position, usize, &'l LoadLease<'l>);

    impl ChangeStream for StallingStream<'_> {
        fn engine(&self) -> SourceType {
            SourceType::Mssql
        }

        fn columns_read(&mut self, _configured: &str, _columns: &[crate::types::TypeMapping]) {}

        fn into_source(self: Box<Self>) -> Option<Box<dyn crate::source::Source>> {
            None
        }
        fn waiting(&mut self) -> Option<&mut dyn crate::source::cdc::Waiting> {
            None
        }
        fn next_change(&mut self) -> Option<Result<ChangeEvent>> {
            if self.0.events.len() == self.2 {
                self.3.lose_for_test();
            }
            self.0.next_change()
        }
        fn ack(&mut self, position: &Position) -> Result<()> {
            self.0.ack(position)
        }
        fn drained_frontier(&self) -> Option<Position> {
            Some(self.1.clone())
        }

        fn row_image(&mut self, _tables: &[String]) -> Result<crate::source::cdc::RowImage> {
            Ok(crate::source::cdc::RowImage::Whole)
        }

        fn retention_warnings(&mut self) -> Vec<String> {
            Vec::new()
        }

        fn opened_keys(&self) -> &crate::source::cdc::OpenedKeys {
            &crate::source::cdc::OpenedKeys::NOT_READ
        }

        fn resolved_identity(&self, _configured: &str) -> Option<(String, String)> {
            None
        }

        fn readable_columns(
            &self,
            _configured: &str,
        ) -> Option<crate::source::cdc::ReadableColumns> {
            None
        }

        fn checkpoint_of(&self, position: &Position) -> Position {
            position.clone()
        }
    }

    /// The names in `dir` that start with `prefix`.
    fn names(dir: &std::path::Path, prefix: &str) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .filter(|n| n.starts_with(prefix))
            .collect();
        names.sort();
        names
    }

    /// A run that loses its export lease keeps what it published, and neither publishes, moves the position nor leaves a part after that.
    #[test]
    fn a_run_without_its_lease_publishes_nothing_more_and_keeps_the_position() {
        let state = crate::state::StateStore::open_in_memory().unwrap();
        for (left, parts, saved) in [(4, 0, None), (3, 0, None), (1, 1, Some(2)), (0, 2, Some(4))] {
            let (out, at) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
            let dest = local_dest(&out);
            let (cols, ckpt) = (int_col(), at.path().join("ck"));
            let lease = LoadLease::kept_for_test(&state, "k");
            let events = [insert(1), insert(2), insert(3), insert(4)];
            let fake = FakeStream {
                events: events.into(),
                acked: Vec::new(),
            };
            let mut stream =
                StallingStream(fake, Position::new(serde_json::json!(99)), left, &lease);
            let (_, outcome) = run_to_files(
                &mut stream,
                SinkConfig {
                    checkpoint: Some(ckpt.clone()),
                    hold: Hold::of(Some(&lease), "o"),
                    ..cfg(dest.as_ref(), &cols, FormatType::Parquet, 2)
                },
            );
            let err = outcome.unwrap_err();
            assert_eq!(
                crate::error::named_code(&err),
                Some(crate::error::codes::STATE_RUN_LEASE_LOST),
                "{err:#}"
            );
            assert_eq!(names(out.path(), "cdc-").len(), parts, "{left} left");
            assert_eq!(stream.0.acked.len(), parts, "{left} left");
            assert!(names(out.path(), "_SUCCESS").is_empty());
            assert_eq!(
                Position::load(&ckpt).unwrap(),
                saved.map(|n: usize| insert(i64::try_from(n).unwrap()).position),
                "{left} left"
            );
        }
    }

    /// A run without its lease removes only parts no manifest was written to name: a write that failed here can have landed.
    #[test]
    fn a_part_a_manifest_may_name_stays() {
        let out = tempfile::tempdir().unwrap();
        let (dest, cols) = (local_dest(&out), int_col());
        let mut outputs = cfg(dest.as_ref(), &cols, FormatType::Parquet, 2).outputs;
        let mut sink = TableSink::new(outputs.remove(0));
        for name in ["cdc-r-0", "cdc-r-1"] {
            std::fs::write(out.path().join(name), b"x").unwrap();
            sink.delivered
                .parts
                .push(crate::pipeline::commit::PartRecord {
                    file_name: name.into(),
                    rows: 1,
                    bytes: 1,
                    fingerprint: String::new(),
                    md5: String::new(),
                });
        }
        sink.delivered.offered = 1;
        sink.remove_undeclared();
        assert_eq!(names(out.path(), "cdc-"), ["cdc-r-0"]);
    }

    /// A `FakeStream` that also reports a drained frontier.
    struct FrontierStream(FakeStream, Position);

    impl ChangeStream for FrontierStream {
        fn engine(&self) -> SourceType {
            SourceType::Mssql
        }

        fn columns_read(&mut self, _configured: &str, _columns: &[crate::types::TypeMapping]) {}

        fn into_source(self: Box<Self>) -> Option<Box<dyn crate::source::Source>> {
            None
        }
        fn waiting(&mut self) -> Option<&mut dyn crate::source::cdc::Waiting> {
            None
        }
        fn next_change(&mut self) -> Option<Result<ChangeEvent>> {
            self.0.next_change()
        }
        fn ack(&mut self, position: &Position) -> Result<()> {
            self.0.ack(position)
        }
        fn drained_frontier(&self) -> Option<Position> {
            Some(self.1.clone())
        }

        fn row_image(&mut self, _tables: &[String]) -> Result<crate::source::cdc::RowImage> {
            Ok(crate::source::cdc::RowImage::Whole)
        }

        fn retention_warnings(&mut self) -> Vec<String> {
            Vec::new()
        }

        fn opened_keys(&self) -> &crate::source::cdc::OpenedKeys {
            &crate::source::cdc::OpenedKeys::NOT_READ
        }

        fn resolved_identity(&self, _configured: &str) -> Option<(String, String)> {
            None
        }

        fn readable_columns(
            &self,
            _configured: &str,
        ) -> Option<crate::source::cdc::ReadableColumns> {
            None
        }

        fn checkpoint_of(&self, position: &Position) -> Position {
            position.clone()
        }
    }

    #[test]
    fn an_idle_drain_checkpoints_the_drained_frontier_but_a_max_events_stop_does_not() {
        let (dir, ck_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (dest, cols) = (local_dest(&dir), int_col());
        let ck = ck_dir.path().join("ck.json");
        let frontier = Position::new(serde_json::json!({ "lsn": "FF" }));
        let run = |events: Vec<ChangeEvent>, max_events: Option<usize>| {
            let mut s = FrontierStream(
                FakeStream {
                    events: VecDeque::from(events),
                    acked: Vec::new(),
                },
                frontier.clone(),
            );
            let mut c = cfg(dest.as_ref(), &cols, FormatType::Parquet, 100);
            c.checkpoint = Some(ck.clone());
            c.max_events = max_events;
            run_to_files(&mut s, c).1.unwrap();
            Position::load(&ck).unwrap().expect("a checkpoint").0
        };
        assert_eq!(
            run(Vec::new(), None),
            frontier.0,
            "an idle bounded drain must move the checkpoint to the drained frontier"
        );
        assert_eq!(
            run(vec![insert(1), insert(2)], Some(1)),
            insert(1).position.0,
            "a max_events stop has not drained the window, so the frontier must not be saved"
        );
    }

    /// `rollover_memory_bytes` really rolls — the BYTE cap, driven end to end.
    #[test]
    fn the_byte_rollover_cap_really_rolls_and_is_not_a_dead_accumulator() {
        let d = tempfile::tempdir().unwrap();
        let dest = local_dest(&d);
        let cols = int_col();
        let events: Vec<ChangeEvent> = (1..=6).map(insert).collect();
        let one = {
            let mut one = crate::source::cdc::ResidentBytes::default();
            one.add(&events[0]);
            one.bytes()
        };
        assert!(
            one > 0,
            "the fixture is inert: an event must weigh something"
        );

        let mut stream = FakeStream {
            events: events.into(),
            acked: Vec::new(),
        };
        let cfg = SinkConfig {
            rollover_memory_bytes: Some(one * 2),
            ..cfg(dest.as_ref(), &cols, FormatType::Parquet, 100)
        };
        let (m, r) = run_to_files(&mut stream, cfg);
        r.unwrap();
        let manifest = m.into_iter().next().expect("one table, one manifest");
        assert_eq!(manifest.row_count, 6, "every event must still be delivered");
        assert_eq!(
            manifest.parts.iter().map(|p| p.part_id).collect::<Vec<_>>(),
            vec![1, 2, 3],
            "CDC manifest part ids are 1-based and contiguous; a silent renumbering \
             is a wire-format change for anything joining on them"
        );
        assert_eq!(
            manifest.part_count, 3,
            "6 events at a byte cap of exactly two events' worth must land in three \
             parts: one part means the byte accumulator never moved and the cap is \
             decoration, two means it rolls one event late"
        );
    }

    #[test]
    fn commit_boundary_on_an_uncaptured_table_still_advances_the_checkpoint() {
        let d = tempfile::tempdir().unwrap();
        let dest = local_dest(&d);
        let cols = int_col();
        let ckpt = d.path().join("ckpt");
        let mut captured = insert(1);
        captured.committed = false;
        let mut foreign = insert(2);
        foreign.table = "audit_log".into();
        foreign.committed = true;
        let mut stream = FakeStream {
            events: vec![captured, foreign].into(),
            acked: Vec::new(),
        };
        let cfg = SinkConfig {
            export_name: "t".into(),
            checkpoint: Some(ckpt.clone()),
            ..cfg(dest.as_ref(), &cols, FormatType::Parquet, 10)
        };
        {
            let (m, r) = run_to_files(&mut stream, cfg);
            r.unwrap();
            m
        };
        assert!(
            Position::load(&ckpt).unwrap().is_some(),
            "the stream's commit boundary must advance the checkpoint even when \
             its event routes to an uncaptured table"
        );
        assert_eq!(stream.acked.len(), 1, "and the source must be acked");
    }

    #[test]
    fn poison_on_an_uncaptured_table_is_dropped_never_bails_the_run() {
        let d = tempfile::tempdir().unwrap();
        let dest = local_dest(&d);
        let cols = int_col();
        let mut foreign = insert(2);
        foreign.table = "audit_log".into();
        foreign.poison = Some("pg cdc: s.audit_log: column [big] unchanged-TOAST".into());
        let captured = insert(1);
        let mut stream = FakeStream {
            events: vec![foreign, captured].into(),
            acked: Vec::new(),
        };
        let cfg = cfg(dest.as_ref(), &cols, FormatType::Parquet, 10);
        {
            let (mm, r) = run_to_files(&mut stream, cfg);
            r.expect("poison on an uncaptured table must be dropped, never bail the run");
            mm
        };
    }

    #[test]
    fn poison_on_a_captured_table_bails_with_its_message() {
        let d = tempfile::tempdir().unwrap();
        let dest = local_dest(&d);
        let cols = int_col();
        let mut poisoned = insert(1);
        poisoned.poison = Some(
            "pg cdc: s.t: column [big] unchanged-TOAST — ALTER TABLE ... REPLICA IDENTITY FULL"
                .into(),
        );
        let mut stream = FakeStream {
            events: vec![poisoned].into(),
            acked: Vec::new(),
        };
        let cfg = cfg(dest.as_ref(), &cols, FormatType::Parquet, 10);
        let err = run_to_files(&mut stream, cfg)
            .1
            .expect_err("poison on a captured table must bail");
        assert!(
            format!("{err:#}").contains("REPLICA IDENTITY FULL"),
            "must surface the deferred message, got: {err:#}"
        );
    }

    /// A nameless image is refused even at matching arity: rivet never maps by position.
    #[test]
    fn a_nameless_image_fails_the_flush_and_writes_no_part() {
        let d = tempfile::tempdir().unwrap();
        let dest = local_dest(&d);
        let cols = int_col();
        let mut ev = insert(1);
        ev.image_names = None;
        let mut stream = FakeStream {
            events: vec![ev].into(),
            acked: Vec::new(),
        };
        let cfg = cfg(dest.as_ref(), &cols, FormatType::Parquet, 10);
        let (manifests, outcome) = run_to_files(&mut stream, cfg);
        let err = outcome.expect_err("a nameless image must fail the flush");
        assert!(
            manifests.iter().all(|m| m.part_count == 0),
            "no part may be written from a nameless image"
        );
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_SOURCE_CDC_UNDECODABLE")
        );
        assert!(
            err.to_string()
                .contains("s.t: a change image carries no column names"),
            "{err}"
        );
        assert!(
            stream.acked.is_empty(),
            "nothing may be acked past a refused image"
        );
    }

    struct ManifestBeforeAckStream {
        events: VecDeque<ChangeEvent>,
        dest_dir: std::path::PathBuf,
        ack_count: usize,
    }
    impl ChangeStream for ManifestBeforeAckStream {
        fn engine(&self) -> SourceType {
            SourceType::Postgres
        }

        fn columns_read(&mut self, _configured: &str, _columns: &[crate::types::TypeMapping]) {}

        fn into_source(self: Box<Self>) -> Option<Box<dyn crate::source::Source>> {
            None
        }

        fn waiting(&mut self) -> Option<&mut dyn crate::source::cdc::Waiting> {
            None
        }
        fn next_change(&mut self) -> Option<Result<ChangeEvent>> {
            runaway_fuse();
            self.events.pop_front().map(Ok)
        }
        fn ack(&mut self, _position: &Position) -> Result<()> {
            self.ack_count += 1;
            let manifest_path = std::fs::read_dir(&self.dest_dir)
                .unwrap()
                .filter_map(|e| e.ok())
                .map(|e| e.path())
                .find(|p| {
                    p.file_name()
                        .and_then(|n| n.to_str())
                        .is_some_and(|n| n.starts_with("manifest-") && n.ends_with(".json"))
                })
                .expect("a run-unique manifest must be durable BEFORE the slot ack (#11)");
            let m: RunManifest =
                serde_json::from_slice(&std::fs::read(&manifest_path).unwrap()).unwrap();
            assert_eq!(
                m.status,
                ManifestStatus::Success,
                "the pre-ack manifest must be Success — the loader ignores non-Success runs"
            );
            assert!(
                m.row_count >= 1,
                "the pre-ack manifest must cover the acked part's rows, got {}",
                m.row_count
            );
            Ok(())
        }

        fn row_image(&mut self, _tables: &[String]) -> Result<crate::source::cdc::RowImage> {
            Ok(crate::source::cdc::RowImage::Whole)
        }

        fn retention_warnings(&mut self) -> Vec<String> {
            Vec::new()
        }

        fn opened_keys(&self) -> &crate::source::cdc::OpenedKeys {
            &crate::source::cdc::OpenedKeys::NOT_READ
        }

        fn resolved_identity(&self, _configured: &str) -> Option<(String, String)> {
            None
        }

        fn readable_columns(
            &self,
            _configured: &str,
        ) -> Option<crate::source::cdc::ReadableColumns> {
            None
        }

        fn drained_frontier(&self) -> Option<Position> {
            None
        }

        fn checkpoint_of(&self, position: &Position) -> Position {
            position.clone()
        }
    }

    #[test]
    fn roast_manifest_is_durable_before_the_slot_is_acked() {
        let dir = tempfile::tempdir().unwrap();
        let dest = local_dest(&dir);
        let cols = int_col();
        let mut stream = ManifestBeforeAckStream {
            events: VecDeque::from(vec![insert(1), insert(2), insert(3)]),
            dest_dir: dir.path().to_path_buf(),
            ack_count: 0,
        };
        {
            let (m, r) = run_to_files(
                &mut stream,
                cfg(dest.as_ref(), &cols, FormatType::Parquet, 2),
            );
            r.unwrap();
            m
        };
        assert!(
            stream.ack_count >= 1,
            "the fixture must exercise at least one ack"
        );
        assert!(
            dir.path().join("_SUCCESS").exists(),
            "_SUCCESS at clean end"
        );
    }

    /// A drain that commits parts and THEN fails must report those parts.
    #[test]
    fn a_failed_drain_still_reports_the_parts_it_made_durable() {
        struct FailAfter {
            events: VecDeque<ChangeEvent>,
            acked: Vec<Position>,
        }
        impl ChangeStream for FailAfter {
            fn engine(&self) -> SourceType {
                SourceType::Postgres
            }

            fn columns_read(&mut self, _configured: &str, _columns: &[crate::types::TypeMapping]) {}

            fn into_source(self: Box<Self>) -> Option<Box<dyn crate::source::Source>> {
                None
            }

            fn waiting(&mut self) -> Option<&mut dyn crate::source::cdc::Waiting> {
                None
            }
            fn next_change(&mut self) -> Option<Result<ChangeEvent>> {
                runaway_fuse();
                match self.events.pop_front() {
                    Some(e) => Some(Ok(e)),
                    None => Some(Err(test_anyhow!("stream read failed mid-drain"))),
                }
            }
            fn ack(&mut self, position: &Position) -> Result<()> {
                self.acked.push(position.clone());
                Ok(())
            }

            fn row_image(&mut self, _tables: &[String]) -> Result<crate::source::cdc::RowImage> {
                Ok(crate::source::cdc::RowImage::Whole)
            }

            fn retention_warnings(&mut self) -> Vec<String> {
                Vec::new()
            }

            fn opened_keys(&self) -> &crate::source::cdc::OpenedKeys {
                &crate::source::cdc::OpenedKeys::NOT_READ
            }

            fn resolved_identity(&self, _configured: &str) -> Option<(String, String)> {
                None
            }

            fn readable_columns(
                &self,
                _configured: &str,
            ) -> Option<crate::source::cdc::ReadableColumns> {
                None
            }

            fn drained_frontier(&self) -> Option<Position> {
                None
            }

            fn checkpoint_of(&self, position: &Position) -> Position {
                position.clone()
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let dest = local_dest(&dir);
        let cols = int_col();
        let mut stream = FailAfter {
            events: VecDeque::from(vec![insert(1), insert(2), insert(3)]),
            acked: Vec::new(),
        };
        let (manifests, outcome) = run_to_files(
            &mut stream,
            cfg(dest.as_ref(), &cols, FormatType::Parquet, 2),
        );

        assert!(outcome.is_err(), "the drain must report the failure");
        assert!(
            !stream.acked.is_empty(),
            "fixture is inert — nothing was acked, so there is no durable work to forget"
        );
        let rows: i64 = manifests.iter().map(|m| m.row_count).sum();
        let parts: usize = manifests
            .iter()
            .map(|m| usize::try_from(m.part_count).unwrap())
            .sum();
        assert!(
            rows > 0 && parts > 0,
            "a failed drain reported {rows} rows / {parts} parts — the durable work was \
             discarded with the error, which is exactly what made `cdc_job` record zeros"
        );
        assert!(
            !dir.path().join("_SUCCESS").exists(),
            "_SUCCESS must not be written for a run that failed"
        );
    }

    fn insert(id: i64) -> ChangeEvent {
        ChangeEvent {
            op: ChangeOp::Insert,
            schema: "s".into(),
            table: "t".into(),
            before: None,
            after: Some(vec![RivetValue::Int(id)]),
            position: Position::new(serde_json::json!({ "lsn": format!("{id:08X}") })),
            committed: true,
            image_names: Some(std::sync::Arc::from(vec!["v".to_string()])),
            seq: 0,
            poison: None,
            row_id: None,
            before_names: None,
            before_poison: None,
            image_labels: None,
            image_types: None,
        }
    }

    /// A column delivered as `iso_timestamp_nanos` text stores the batch text of the value, `Z` only for a zoned native type, whatever the year.
    #[test]
    fn column_cells_prints_an_iso_nanos_column_as_the_batch_prints_it() {
        use crate::types::{Delivery, RivetType, TextForm, TypeFidelity, TypeMapping};
        use arrow::datatypes::DataType;
        let at = |y, ns| {
            chrono::NaiveDate::from_ymd_opt(y, 2, 28)
                .and_then(|d| d.and_hms_nano_opt(13, 14, 15, ns))
                .expect("stamp")
        };
        let col = |native: &str| TypeMapping {
            column_name: "v".into(),
            source_native_type: native.into(),
            rivet_type: RivetType::Int64,
            arrow_type: Some(DataType::Utf8),
            fidelity: TypeFidelity::LogicalString,
            nullable: true,
            warnings: vec![],
            delivery: Delivery::Text(TextForm::IsoTimestampNanos),
            refusal: None,
            once_probed_as: None,
            number: None,
        };
        for (native, year, ns, want) in [
            (
                "timestamp(9)",
                2024,
                123_456_789,
                "2024-02-28T13:14:15.123456789",
            ),
            ("timestamp(7)", 1500, 100, "1500-02-28T13:14:15.000000100"),
            ("timestamp(9)", 2500, 1, "2500-02-28T13:14:15.000000001"),
            (
                "timestamp_tz(9)",
                2262,
                999_999_999,
                "2262-02-28T13:14:15.999999999Z",
            ),
            (
                "timestamp_ltz(9)",
                1677,
                5,
                "1677-02-28T13:14:15.000000005Z",
            ),
        ] {
            let events = [ChangeEvent {
                after: Some(vec![RivetValue::DateTime(at(year, ns))]),
                image_names: Some(std::sync::Arc::from(vec!["v".to_string()])),
                ..insert(0)
            }];
            let cells = column_cells(
                &events,
                &col(native),
                (&value::CellRules::AS_READ, &DataType::Utf8, false),
                &[],
                None,
            )
            .expect("no refusal");
            assert_eq!(
                cells,
                Some(vec![Some(RivetValue::Bytes(want.as_bytes().to_vec()))]),
                "{native} {year}"
            );
        }
    }

    /// A declared microsecond `time` cuts the 100 ns digit of a stream cell; an undeclared or nanosecond one is left as read.
    #[test]
    fn a_declared_microsecond_time_cuts_the_stream_cell() {
        use crate::types::TypeFidelity;
        let col = TypeMapping {
            column_name: "v".into(),
            source_native_type: "time".into(),
            rivet_type: crate::types::RivetType::Time {
                unit: crate::types::TimeUnit::Microsecond,
            },
            arrow_type: None,
            fidelity: TypeFidelity::Exact,
            nullable: true,
            warnings: vec![],
            delivery: crate::types::Delivery::Native,
            refusal: None,
            once_probed_as: None,
            number: None,
        };
        let events = [ChangeEvent {
            after: Some(vec![RivetValue::TimeNanos(5_100)]),
            image_names: Some(std::sync::Arc::from(vec!["v".to_string()])),
            ..insert(0)
        }];
        let cells = |dt: arrow::datatypes::TimeUnit, declared| {
            column_cells(
                &events,
                &col,
                (&value::CellRules::AS_READ, &DataType::Time64(dt), declared),
                &[],
                None,
            )
            .expect("no refusal")
        };
        use arrow::datatypes::TimeUnit::{Microsecond, Nanosecond};
        assert_eq!(
            cells(Microsecond, true),
            Some(vec![Some(RivetValue::TimeMicros(5))])
        );
        assert_eq!(cells(Microsecond, false), None);
        assert_eq!(cells(Nanosecond, true), None);
    }

    /// A native type the engine reprints reaches the writer as the engine's text; another type, rules that reprint nothing and a typed target take the default path.
    #[test]
    fn column_cells_rewrites_only_a_type_the_engine_reprints_under_a_text_target() {
        const STAMPS: value::CellRules = value::CellRules {
            reprints: |n| n.starts_with("TIMESTAMP"),
            text: |_| RivetValue::Bytes(b"printed".to_vec()),
            ..value::CellRules::AS_READ
        };
        use crate::types::{RivetType, TypeFidelity, TypeMapping};
        use arrow::datatypes::DataType;
        let stamp = chrono::NaiveDate::from_ymd_opt(2000, 1, 1)
            .and_then(|d| d.and_hms_nano_opt(12, 0, 0, 1))
            .expect("stamp");
        let events = [ChangeEvent {
            after: Some(vec![RivetValue::DateTime(stamp)]),
            image_names: Some(std::sync::Arc::from(vec!["v".to_string()])),
            ..insert(0)
        }];
        let col = |native: &str| TypeMapping {
            column_name: "v".into(),
            source_native_type: native.into(),
            rivet_type: RivetType::Int64,
            arrow_type: Some(DataType::Utf8),
            fidelity: TypeFidelity::Exact,
            nullable: true,
            warnings: vec![],
            delivery: crate::types::Delivery::Native,
            refusal: None,
            once_probed_as: None,
            number: None,
        };
        let cells = |rules: &value::CellRules, native: &str, dt: &DataType| {
            column_cells(&events, &col(native), (rules, dt, false), &[], None).expect("no refusal")
        };
        assert_eq!(
            cells(&STAMPS, "TIMESTAMP(9)", &DataType::Utf8),
            Some(vec![Some(RivetValue::Bytes(b"printed".to_vec()))]),
            "a reprinted type in a text column"
        );
        assert_eq!(
            cells(&value::CellRules::AS_READ, "TIMESTAMP(9)", &DataType::Utf8),
            None,
            "rules that reprint nothing"
        );
        assert_eq!(
            cells(&STAMPS, "VARCHAR2", &DataType::Utf8),
            None,
            "a type the rules do not reprint"
        );
        assert_eq!(
            cells(
                &STAMPS,
                "TIMESTAMP(9)",
                &DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond, None)
            ),
            None,
            "a typed target"
        );
    }

    /// Every decision `image_cell` makes, one case each.
    #[test]
    fn image_cell_resolves_by_name_and_never_by_position() {
        use std::sync::Arc;
        let names: Arc<[String]> = Arc::from(vec!["a".to_string(), "b".to_string()]);
        let ev = |vals: Vec<RivetValue>, names: Option<Arc<[String]>>| ChangeEvent {
            after: Some(vals),
            image_names: names,
            ..insert(0)
        };

        let e = ev(
            vec![RivetValue::Int(10), RivetValue::Int(20)],
            Some(names.clone()),
        );
        assert_eq!(
            image_cell(&e, "b", None),
            Some(&RivetValue::Int(20)),
            "a named image resolves by NAME; matching the first column that is NOT \
             the one asked for hands every cell its neighbour's value"
        );
        assert_eq!(image_cell(&e, "a", None), Some(&RivetValue::Int(10)));

        let batch = [e.clone()];
        let memo = image_name_memo(&batch, "b");
        assert_eq!(
            memo.expect("the batch carries names").1,
            Some(1),
            "the memo must point at `b`'s own index; matching the first name that is \
             NOT `b` maps every row of that column to a neighbour's value"
        );
        assert_eq!(
            image_name_memo(&batch, "absent")
                .expect("the batch carries names")
                .1,
            None,
            "a column the image does not name has no memo — a Some here would index \
             the wrong cell for the whole flush"
        );
        assert!(
            image_name_memo(
                &[ChangeEvent {
                    image_names: None,
                    ..insert(0)
                }],
                "v"
            )
            .is_none(),
            "no event carries names ⇒ no memo"
        );
        assert_eq!(image_cell(&e, "b", memo), Some(&RivetValue::Int(20)));
        let other: Arc<[String]> = Arc::from(vec!["b".to_string(), "a".to_string()]);
        assert_eq!(
            image_cell(&e, "b", Some((&other, Some(0)))),
            Some(&RivetValue::Int(20)),
            "the memo is keyed by Arc identity; a stale one must fall back to the \
             search rather than index another table's layout"
        );

        assert_eq!(
            image_cell(&e, "renamed", None),
            None,
            "a column the image does not name has no value, whatever stands at its position"
        );

        let abc = ev(
            vec![RivetValue::Int(1), RivetValue::Int(10), RivetValue::Int(20)],
            Some(Arc::from(vec![
                "id".to_string(),
                "a".to_string(),
                "b".to_string(),
            ])),
        );
        assert_eq!(
            image_cell(&abc, "c", None),
            None,
            "after DROP a + ADD c the image's position 2 is `b`, a live column — \
             reading it by position writes b's value into c"
        );
        assert_eq!(
            image_cell(&abc, "b", None),
            Some(&RivetValue::Int(20)),
            "`b` itself still resolves by name"
        );

        let three: std::sync::Arc<[String]> =
            Arc::from(vec!["a".to_string(), "b".to_string(), "c".to_string()]);
        let short = ev(
            vec![RivetValue::Int(10), RivetValue::Int(20)],
            Some(three.clone()),
        );
        assert_eq!(
            image_cell(&short, "absent", None),
            None,
            "a short image has no value for a column it does not name; reading it by \
             position returns the FIRST column's value under another column's name"
        );
        assert_eq!(image_cell(&short, "absent", None), None);

        let del = ChangeEvent {
            op: ChangeOp::Delete,
            before: Some(vec![RivetValue::Int(7), RivetValue::Int(8)]),
            after: None,
            image_names: Some(names.clone()),
            ..insert(0)
        };
        assert_eq!(image_cell(&del, "b", None), Some(&RivetValue::Int(8)));
        assert_eq!(image_cell(&del, "a", None), Some(&RivetValue::Int(7)));

        let anon = ev(vec![RivetValue::Int(10), RivetValue::Int(20)], None);
        assert_eq!(image_cell(&anon, "b", None), None);
    }

    /// A column of the image the table lost and a column the table gained are taken for one pair only where no column of both stands between them.
    #[test]
    fn a_gone_column_is_paired_with_the_new_column_that_stands_in_its_place() {
        let table = |names: &[&str]| -> Vec<TypeMapping> {
            names
                .iter()
                .map(|n| TypeMapping {
                    column_name: n.to_string(),
                    ..int_col().remove(0)
                })
                .collect()
        };
        let image = |names: &[&str]| ChangeEvent {
            image_names: Some(names.iter().map(|n| n.to_string()).collect()),
            ..insert(0)
        };
        let gone: std::collections::HashSet<String> = ["w".to_string()].into();
        for (had, now, want) in [
            (vec!["id", "v", "w"], vec!["id", "v", "z"], Some(("w", "z"))),
            (vec!["id", "w", "v"], vec!["id", "z", "v"], Some(("w", "z"))),
            (vec!["w", "id"], vec!["z", "id"], Some(("w", "z"))),
            (
                vec!["id", "v", "w"],
                vec!["id", "v", "z", "y"],
                Some(("w", "z")),
            ),
            (vec!["id", "w", "v"], vec!["id", "v", "z"], None),
            (vec!["id", "v", "w"], vec!["id", "v"], None),
            (vec!["id", "v", "w"], vec!["id", "v", "w", "z"], None),
            (vec!["id", "v"], vec!["id", "v", "z"], None),
        ] {
            assert_eq!(
                replaced_column(&table(&now), &gone, &image(&had)),
                want,
                "{had:?} written, {now:?} now"
            );
        }
        let refusal = replaced_refusal("t", "w", "z").to_string();
        assert!(
            refusal.contains("add `w` back to the table") && refusal.contains("`z`"),
            "{refusal}"
        );
    }

    /// The type of a column is asked again at each change of it, and at its first sight only when the run's columns were read before its changes.
    #[test]
    fn a_type_the_run_has_not_seen_for_a_column_moves_it() {
        let ev = |types: Option<&[&str]>| ChangeEvent {
            image_names: Some(Arc::from(vec!["a".to_string(), "b".to_string()])),
            image_types: types.map(|t| t.iter().map(|t| t.to_string()).collect()),
            ..insert(0)
        };
        for (settled, want) in [
            (false, [true, false, true, false, true]),
            (true, [false, false, true, false, true]),
        ] {
            let mut seen = WrittenTypes::default();
            let got = [
                ["int", "text"],
                ["int", "text"],
                ["int", "int"],
                ["int", "int"],
                ["int", "text"],
            ]
            .map(|t| seen.moved_by(&ev(Some(&t)), settled));
            assert_eq!(got, want, "settled {settled}");
            assert!(
                !seen.moved_by(&ev(None), settled),
                "a stream that names no types"
            );
        }
    }

    /// The drain loop's two decisions, every combination.
    #[test]
    fn a_roll_wrote_a_part_only_when_some_sink_flushed_one() {
        assert!(!roll_wrote_a_part(&[]));
        assert!(!roll_wrote_a_part(&[0, 0]));
        assert!(roll_wrote_a_part(&[0, 1]));
        assert!(roll_wrote_a_part(&[2, 0]));
    }

    #[test]
    fn a_pass_rolls_for_rows_or_for_an_unacked_commit() {
        assert!(
            pass_must_roll(true, 0),
            "an unacked commit boundary with NO buffered rows must still roll — that \
             is what advances the slot past an uncaptured or empty span"
        );
        assert!(pass_must_roll(false, 1), "buffered rows must reach a part");
        assert!(pass_must_roll(true, 3));
        assert!(
            !pass_must_roll(false, 0),
            "nothing consumed and nothing buffered is not a roll; rolling here would \
             checkpoint a position the run never reached"
        );
    }

    /// A DELETE's decimal scale comes from the BEFORE image.
    #[test]
    fn a_deletes_decimal_scale_is_read_from_the_before_image() {
        let mut cols = vec![TypeMapping {
            column_name: "amount".into(),
            source_native_type: "numeric".into(),
            rivet_type: crate::types::RivetType::Decimal {
                precision: 18,
                scale: 0,
            },
            arrow_type: Some(DataType::Decimal128(18, 0)),
            ..int_col().remove(0)
        }];
        let del = ChangeEvent {
            op: ChangeOp::Delete,
            before: Some(vec![RivetValue::Bytes(b"12.345".to_vec())]),
            after: None,
            ..insert(0)
        };
        refine_decimal_scales(&mut cols, std::slice::from_ref(&del));
        assert_eq!(
            cols[0].arrow_type,
            Some(DataType::Decimal128(18, 3)),
            "a delete carries its values in `before`; reading `after` finds None and \
             leaves scale 0, which writes 12.345 as 12"
        );

        let mut cols2 = cols.clone();
        cols2[0].arrow_type = Some(DataType::Decimal128(18, 0));
        let ins = ChangeEvent {
            after: Some(vec![RivetValue::Bytes(b"9.87".to_vec())]),
            ..insert(0)
        };
        refine_decimal_scales(&mut cols2, std::slice::from_ref(&ins));
        assert_eq!(cols2[0].arrow_type, Some(DataType::Decimal128(18, 2)));

        let mut cols3 = cols.clone();
        cols3[0].arrow_type = Some(DataType::Decimal128(18, 0));
        let batch = [
            ChangeEvent {
                after: Some(vec![RivetValue::Bytes(b"1.5".to_vec())]),
                ..insert(0)
            },
            ChangeEvent {
                after: Some(vec![RivetValue::Bytes(b"2.0625".to_vec())]),
                ..insert(1)
            },
            ChangeEvent {
                after: Some(vec![RivetValue::Bytes(b"3.25".to_vec())]),
                ..insert(2)
            },
        ];
        refine_decimal_scales(&mut cols3, &batch);
        assert_eq!(
            cols3[0].arrow_type,
            Some(DataType::Decimal128(18, 4)),
            "a narrower scale than the batch's widest silently truncates the widest row"
        );
    }

    /// A refused cell names its column once, with the override code only when `columns:` names the column.
    #[test]
    fn a_refused_cell_names_the_column_and_picks_the_code_by_override() {
        let mut ev = insert(0);
        ev.after = Some(vec![RivetValue::Int(1), RivetValue::Bytes(b"1.5".to_vec())]);
        ev.image_names = Some(std::sync::Arc::from(vec![
            "v".to_string(),
            "amount".to_string(),
        ]));
        let mut cols = int_col();
        cols.push(TypeMapping {
            column_name: "amount".into(),
            ..int_col().remove(0)
        });
        let mut schema = None;
        let sch = ensure_schema(
            &mut schema,
            &mut cols,
            std::slice::from_ref(&ev),
            &crate::config::RowHash::default(),
        )
        .unwrap();
        let run = |overridden: &[&str]| {
            let set = overridden.iter().map(|s| s.to_string()).collect();
            let Err(err) = flush(
                std::slice::from_ref(&ev),
                &sch,
                &cols,
                &value::CellRules::AS_READ,
                &crate::config::RowHash::default(),
                &set,
            ) else {
                panic!("a non-integer cell in an Int64 column is refused")
            };
            let code = err
                .downcast_ref::<crate::error::CodedError>()
                .map(|c| c.code().to_string());
            (format!("{err:#}"), code)
        };
        let (msg, code) = run(&["amount"]);
        assert_eq!(code.as_deref(), Some("RIVET_SOURCE_VALUE_UNREPRESENTABLE"));
        assert_eq!(msg.matches("'amount'").count(), 2, "column + remedy: {msg}");
        assert!(msg.contains("column 'amount' is Int64"), "{msg}");
        assert!(msg.contains("\"1.5\""), "{msg}");
        assert!(msg.contains("re-snapshot"), "{msg}");
        assert!(!msg.contains("query:"), "CDC has no query: {msg}");
        let (msg, code) = run(&["v"]);
        assert_eq!(code.as_deref(), Some("RIVET_SOURCE_CDC_CELL_UNSUPPORTED"));
        assert!(msg.contains("column 'amount' is Int64"), "{msg}");
    }

    /// The schema declares exactly the planned type.
    #[test]
    fn the_schema_declares_the_planned_type_and_refuses_an_unbuildable_one_by_column() {
        let unbuildable = DataType::List(std::sync::Arc::new(Field::new(
            "item",
            DataType::Decimal128(10, 2),
            true,
        )));
        assert!(
            !value::is_buildable(&unbuildable),
            "the fixture must be unbuildable"
        );
        let mut cols = vec![TypeMapping {
            column_name: "amounts".into(),
            source_native_type: "numeric[]".into(),
            arrow_type: Some(unbuildable),
            ..int_col().remove(0)
        }];
        let mut schema = None;
        let err = ensure_schema(
            &mut schema,
            &mut cols,
            &[insert(0)],
            &crate::config::RowHash::default(),
        )
        .expect_err("an unbuildable planned type is refused at schema time");
        let msg = format!("{err:#}");
        assert!(msg.contains("column 'amounts'"), "{msg}");
        assert_eq!(
            err.downcast_ref::<crate::error::CodedError>()
                .map(|c| c.code()),
            Some("RIVET_INTERNAL_TYPE_BUILDER")
        );
        assert!(schema.is_none(), "no schema is cached for a refused plan");

        let mut cols2 = vec![
            int_col().remove(0),
            TypeMapping {
                column_name: "n".into(),
                source_native_type: "numeric".into(),
                ..int_col().remove(0)
            }
            .with_text(crate::types::TextForm::ServerText),
        ];
        let mut schema2 = None;
        let sch2 = ensure_schema(
            &mut schema2,
            &mut cols2,
            &[insert(0)],
            &crate::config::RowHash::default(),
        )
        .unwrap();
        assert_eq!(
            sch2.field_with_name("v").expect("declared").data_type(),
            &DataType::Int64,
            "a buildable type keeps its own width"
        );
        let n = sch2.field_with_name("n").expect("declared");
        assert_eq!(n.data_type(), &DataType::Utf8);
        assert_eq!(
            n.metadata().get("rivet.text_form").map(String::as_str),
            Some("server_text")
        );
    }

    /// Both arity guards, every arm — four mutants that survived while these were `if` conditions inside `flush`.
    #[test]
    fn a_partial_named_image_is_refused() {
        use std::sync::Arc;
        let names: Arc<[String]> =
            Arc::from(vec!["a".to_string(), "b".to_string(), "c".to_string()]);
        let named = |vals: Vec<i64>| ChangeEvent {
            after: Some(vals.into_iter().map(RivetValue::Int).collect()),
            image_names: Some(names.clone()),
            ..insert(0)
        };

        assert_eq!(
            named_image_arity_mismatch(&named(vec![1, 2, 3])),
            None,
            "a complete named image is mapped by NAME and is arity-proof — refusing \
             it stops every stream rivet can actually read"
        );
        assert_eq!(
            named_image_arity_mismatch(&named(vec![1])),
            Some((1, 3)),
            "one value under three names is a MINIMAL row image; mapping it resolves \
             every name past the end of the vector and the row lands all NULL"
        );
        assert_eq!(
            named_image_arity_mismatch(&named(vec![1, 2, 3, 4])),
            Some((4, 3))
        );
        let key_only: Arc<[String]> = Arc::from(vec!["a".to_string()]);
        let del = ChangeEvent {
            op: ChangeOp::Delete,
            before: Some(vec![RivetValue::Int(1)]),
            after: None,
            image_names: Some(key_only),
            ..insert(0)
        };
        assert_eq!(
            named_image_arity_mismatch(&del),
            None,
            "PostgreSQL names only the key columns it also supplies — refusing this \
             would refuse every PG delete"
        );
        assert_eq!(
            named_image_arity_mismatch(&ChangeEvent {
                after: Some(vec![RivetValue::Int(1)]),
                image_names: None,
                ..insert(0)
            }),
            None
        );
    }

    /// A roll warns once per column with the count of MySQL zero dates it wrote as NULL, and stays silent when it nulled none.
    #[test]
    fn flush_warns_with_the_count_of_zero_dates_it_nulled_and_is_silent_otherwise() {
        use crate::test_stub::warn_log::{captured_warnings_mentioning, install_warn_capture};
        install_warn_capture();
        let names =
            |col: &str| -> std::sync::Arc<[String]> { std::sync::Arc::from(vec![col.to_string()]) };
        let run = |col: &str, cells: Vec<RivetValue>| {
            let events: Vec<ChangeEvent> = cells
                .into_iter()
                .map(|v| ChangeEvent {
                    after: Some(vec![v]),
                    image_names: Some(names(col)),
                    ..insert(0)
                })
                .collect();
            let cols = vec![TypeMapping {
                column_name: col.into(),
                source_native_type: "date".into(),
                rivet_type: crate::types::RivetType::Date,
                arrow_type: Some(DataType::Date32),
                ..int_col().remove(0)
            }];
            let dir = tempfile::tempdir().unwrap();
            let dest = local_dest(&dir);
            let mut stream = FakeStream {
                events: events.into(),
                acked: Vec::new(),
            };
            let sc = cfg(dest.as_ref(), &cols, FormatType::Parquet, 100);
            run_to_files(&mut stream, sc).1.unwrap();
            captured_warnings_mentioning(&format!("`{col}`"))
        };
        let zero = || RivetValue::Bytes(NO_DAY.to_vec());
        let real = || RivetValue::DateTime(chrono::NaiveDateTime::default());
        assert_eq!(
            run(
                "zd_nulled_col",
                vec![zero(), real(), zero(), RivetValue::Null]
            ),
            vec!["column `zd_nulled_col`: 2 MySQL zero or partial date value(s) written as NULL"]
        );
        assert_eq!(
            run("zd_clean_col", vec![real(), RivetValue::Null, real()]),
            Vec::<String>::new()
        );
    }

    /// The file sink's `flush` refuses a before image short of its names under a whole after image (the stdout loop's rule), and writes a key-only one named by `before_names` and a whole one.
    #[test]
    fn flush_refuses_a_partial_before_image_and_writes_a_named_or_whole_one() {
        use std::sync::Arc;
        let names = |v: &[&str]| -> Arc<[String]> {
            Arc::from(v.iter().map(|s| s.to_string()).collect::<Vec<_>>())
        };
        let update = |before: Vec<i64>, before_names: Option<Arc<[String]>>| ChangeEvent {
            op: ChangeOp::Update,
            before: Some(before.into_iter().map(RivetValue::Int).collect()),
            before_names,
            after: Some(vec![RivetValue::Int(1), RivetValue::Int(2)]),
            image_names: Some(names(&["a", "b"])),
            ..insert(0)
        };
        let mut cols = int_col();
        cols[0].column_name = "a".into();
        cols.push(TypeMapping {
            column_name: "b".into(),
            ..int_col().remove(0)
        });
        let drive = |ev: ChangeEvent| {
            let mut schema = None;
            let mut cols = cols.clone();
            let sch = ensure_schema(
                &mut schema,
                &mut cols,
                std::slice::from_ref(&ev),
                &crate::config::RowHash::default(),
            )
            .unwrap();
            flush(
                std::slice::from_ref(&ev),
                &sch,
                &cols,
                &FIXED,
                &crate::config::RowHash::default(),
                &Default::default(),
            )
            .map(|_| ())
        };
        let err = drive(update(vec![1], None)).expect_err("one before value under two names");
        assert_eq!(
            crate::error::code_of(&err),
            Some(crate::error::codes::SOURCE_CDC_PREREQUISITE)
        );
        assert!(
            format!("{err:#}").contains("carries 1 value(s) under 2 column name(s)"),
            "{err:#}"
        );
        assert!(
            drive(update(vec![1, 2, 3], None)).is_err(),
            "wider than its names"
        );
        assert!(
            drive(update(vec![1, 2], None)).is_ok(),
            "a whole before image is written"
        );
        assert!(
            drive(update(vec![1], Some(names(&["a"])))).is_ok(),
            "a key-only before image named by before_names is written"
        );
        assert!(
            drive(update(vec![1, 2], Some(names(&["a"])))).is_err(),
            "a before image wider than its own names is refused"
        );
    }

    fn enum_flush(events: Vec<ChangeEvent>, native: &str) -> Result<Vec<Option<String>>> {
        use arrow::array::Array;
        let mut cols = vec![TypeMapping {
            column_name: "e".into(),
            source_native_type: native.into(),
            rivet_type: crate::types::RivetType::String,
            arrow_type: Some(DataType::Utf8),
            ..int_col().remove(0)
        }];
        let mut schema = None;
        let sch = ensure_schema(
            &mut schema,
            &mut cols,
            &events,
            &crate::config::RowHash::default(),
        )
        .unwrap();
        let (batch, _) = flush(
            &events,
            &sch,
            &cols,
            &FIXED,
            &crate::config::RowHash::default(),
            &Default::default(),
        )?;
        let col = batch.column(sch.index_of("e").unwrap());
        let strings = col
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("a Utf8 column");
        Ok((0..strings.len())
            .map(|i| (!strings.is_null(i)).then(|| strings.value(i).to_string()))
            .collect())
    }

    fn enum_event(idx: i64, labels: Option<Vec<value::WireLabels>>) -> ChangeEvent {
        ChangeEvent {
            after: Some(vec![RivetValue::Int(idx)]),
            image_names: Some(std::sync::Arc::from(vec!["e".to_string()])),
            image_labels: labels.map(Into::into),
            image_types: None,
            ..insert(0)
        }
    }

    /// The engine's fix is told the row, the table and the labels the event carries for that column, and its refusal names the column.
    #[test]
    fn a_fix_is_told_the_row_the_table_and_the_labels_of_its_column() {
        let labels = |column: &str| value::WireLabels {
            column: column.into(),
            labels: None,
        };
        let listed = Some(vec![labels("other"), labels("e")]);
        let got = enum_flush(vec![enum_event(2, None), enum_event(1, listed)], "told").unwrap();
        let told = |row: usize, idx: i64, wire: Option<value::WireLabels>| {
            Some(format!("{row} t {:?} {wire:?}", RivetValue::Int(idx)))
        };
        assert_eq!(got, [told(0, 2, None), told(1, 1, Some(labels("e")))]);
        let err = enum_flush(vec![enum_event(9, None)], "told").expect_err("nine is refused");
        assert_eq!(
            crate::error::code_of(&err),
            Some(crate::error::codes::SOURCE_CDC_CELL_UNSUPPORTED)
        );
        assert!(format!("{err:#}").contains("'e'"), "{err:#}");
    }

    const BOOL_ENGINES: [(SourceType, &str); 4] = [
        (SourceType::Mysql, "int"),
        (SourceType::Postgres, "integer"),
        (SourceType::Mssql, "int"),
        (SourceType::Oracle, "NUMBER"),
    ];

    fn bool_flush(native: &str, cells: Vec<RivetValue>) -> Result<Vec<Option<bool>>> {
        use arrow::array::Array;
        let events: Vec<ChangeEvent> = cells
            .into_iter()
            .map(|v| ChangeEvent {
                after: Some(vec![v]),
                ..insert(0)
            })
            .collect();
        let mut cols = vec![TypeMapping {
            source_native_type: native.into(),
            rivet_type: crate::types::RivetType::Bool,
            arrow_type: Some(DataType::Boolean),
            ..int_col().remove(0)
        }];
        let mut schema = None;
        let sch = ensure_schema(
            &mut schema,
            &mut cols,
            &events,
            &crate::config::RowHash::default(),
        )
        .unwrap();
        let overridden: std::collections::HashSet<String> = ["v".to_string()].into();
        let (batch, _) = flush(
            &events,
            &sch,
            &cols,
            &FIXED,
            &crate::config::RowHash::default(),
            &overridden,
        )?;
        let col = batch.column(sch.index_of("v").unwrap());
        let flags = col
            .as_any()
            .downcast_ref::<arrow::array::BooleanArray>()
            .expect("a Boolean column");
        Ok((0..flags.len())
            .map(|i| (!flags.is_null(i)).then(|| flags.value(i)))
            .collect())
    }

    /// An integer cell outside 0 and 1 under a `bool` override is refused by code on every engine, with the one wording MySQL gives, never delivered as true.
    #[test]
    fn a_bool_override_over_an_integer_that_is_not_a_flag_is_refused_on_every_engine() {
        for bad in [
            RivetValue::Int(5),
            RivetValue::Int(2),
            RivetValue::Int(-1),
            RivetValue::Int(i64::MIN),
            RivetValue::UInt(u64::MAX),
        ] {
            let mut texts = Vec::new();
            for (engine, native) in BOOL_ENGINES {
                let err = bool_flush(native, vec![RivetValue::Int(1), bad.clone()])
                    .expect_err(&format!("{engine:?} {bad:?} must be refused"));
                assert_eq!(
                    crate::error::code_of(&err),
                    Some(crate::error::codes::SOURCE_VALUE_UNREPRESENTABLE),
                    "{engine:?} {bad:?}"
                );
                texts.push(format!("{err:#}"));
            }
            assert!(
                texts[0].contains("is not a flag: a boolean column carries 0 or 1 only")
                    && texts[0].contains("(row 1)"),
                "{}",
                texts[0]
            );
            assert!(texts.iter().all(|t| *t == texts[0]), "{texts:#?}");
        }
    }

    /// The refusal reads as MySQL's always did, row and remedy included.
    #[test]
    fn the_flag_refusal_keeps_the_wording_mysql_gave() {
        let err = bool_flush("int", vec![RivetValue::Int(1), RivetValue::Int(2)]).unwrap_err();
        let want = format!(
            "cdc: column 'v' is Boolean but the captured value \"2\" (row 1) is not a flag: a \
             boolean column carries 0 or 1 only. Declare the column an integer type in `columns:` \
             (for example `int64`) to carry the number, or leave the column out of the capture, \
             then: {}; rivet refuses rather than writing NULL.",
            crate::source::cdc::checkpoint_identity::RECOVER
        );
        assert_eq!(format!("{err:#}"), want);
    }

    /// 0, 1 and NULL under a `bool` override are delivered as false, true and NULL on every engine, signed or unsigned on the wire.
    #[test]
    fn a_bool_override_over_an_integer_delivers_zero_one_and_null_on_every_engine() {
        for (engine, native) in BOOL_ENGINES {
            let got = bool_flush(
                native,
                vec![
                    RivetValue::Int(0),
                    RivetValue::Int(1),
                    RivetValue::UInt(0),
                    RivetValue::UInt(1),
                    RivetValue::Null,
                    RivetValue::Bool(true),
                    RivetValue::Bool(false),
                ],
            )
            .unwrap();
            assert_eq!(
                got,
                vec![
                    Some(false),
                    Some(true),
                    Some(false),
                    Some(true),
                    None,
                    Some(true),
                    Some(false)
                ],
                "{engine:?}"
            );
        }
    }

    fn json_flush(text: &str, overridden: &[&str]) -> Result<()> {
        let events: Vec<ChangeEvent> = [Some(text), None]
            .into_iter()
            .map(|t| ChangeEvent {
                after: Some(vec![t.map_or(RivetValue::Null, |t| {
                    RivetValue::Bytes(t.as_bytes().to_vec())
                })]),
                ..insert(0)
            })
            .collect();
        let mut cols = vec![TypeMapping {
            source_native_type: "varchar".into(),
            rivet_type: crate::types::RivetType::Json,
            arrow_type: Some(DataType::Utf8),
            ..int_col().remove(0)
        }];
        let mut schema = None;
        let sch = ensure_schema(
            &mut schema,
            &mut cols,
            &events,
            &crate::config::RowHash::default(),
        )
        .unwrap();
        let set = overridden.iter().map(|s| s.to_string()).collect();
        flush(
            &events,
            &sch,
            &cols,
            &FIXED,
            &crate::config::RowHash::default(),
            &set,
        )
        .map(|_| ())
    }

    /// A text cell under a `json` override that is not JSON is refused by code on every engine; JSON text, and a column no override names, are delivered as before.
    #[test]
    fn a_json_override_over_text_that_is_not_json_is_refused_on_every_engine() {
        for (engine, _) in BOOL_ENGINES {
            for ok in ["{}", "[1, 2]", "5", r#""x""#, "null"] {
                json_flush(ok, &["v"]).unwrap_or_else(|e| panic!("{engine:?} {ok}: {e:#}"));
            }
            for bad in ["abc", "", "{'a':1}", r#"{"a":1}x"#] {
                let err = json_flush(bad, &["v"]).unwrap_err();
                crate::error::assert_coded(&err, "RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5);
                assert!(
                    format!("{err:#}").contains("column `v` is declared `json`"),
                    "{engine:?} {bad:?}: {err:#}"
                );
                json_flush(bad, &[]).unwrap_or_else(|e| {
                    panic!("{engine:?} {bad:?}: a column no override names is not read: {e:#}")
                });
            }
        }
    }

    fn int_col() -> Vec<TypeMapping> {
        vec![TypeMapping {
            column_name: "v".into(),
            source_native_type: "bigint".into(),
            rivet_type: crate::types::RivetType::Int64,
            arrow_type: Some(DataType::Int64),
            fidelity: crate::types::TypeFidelity::Exact,
            nullable: true,
            warnings: vec![],
            delivery: crate::types::Delivery::Native,
            refusal: None,
            once_probed_as: None,
            number: None,
        }]
    }

    #[test]
    fn a_flush_past_the_partition_budget_ships_one_noted_part_per_slice() {
        let dir = tempfile::tempdir().unwrap();
        let dest = local_dest(&dir);
        let cols = vec![TypeMapping {
            column_name: "d".into(),
            source_native_type: "date".into(),
            rivet_type: crate::types::RivetType::Date,
            arrow_type: Some(DataType::Date32),
            fidelity: crate::types::TypeFidelity::Exact,
            nullable: true,
            warnings: vec![],
            delivery: crate::types::Delivery::Native,
            refusal: None,
            once_probed_as: None,
            number: None,
        }];
        let day = |n: u32| {
            let mut e = insert(i64::from(n));
            e.after = Some(vec![RivetValue::DateTime(
                chrono::NaiveDate::from_ymd_opt(2026, 1, n)
                    .unwrap()
                    .and_hms_opt(0, 0, 0)
                    .unwrap(),
            )]);
            e.image_names = Some(std::sync::Arc::from(vec!["d".to_string()]));
            e.committed = n == 5;
            e
        };
        let mut stream = FakeStream {
            events: VecDeque::from((1..=5).map(day).collect::<Vec<_>>()),
            acked: Vec::new(),
        };
        let mut sc = cfg(dest.as_ref(), &cols, FormatType::Parquet, 100);
        sc.outputs[0].partition = Some(crate::plan::rollover::PartitionRollover {
            column: "d".into(),
            granularity: crate::config::load::Granularity::Day,
            cap: 2,
        });
        let (_, r) = run_to_files(&mut stream, sc);
        r.unwrap();

        let mut notes = Vec::new();
        for entry in std::fs::read_dir(dir.path()).unwrap() {
            let path = entry.unwrap().path();
            if path.extension().is_some_and(|e| e == "parquet") {
                use parquet::file::reader::FileReader as _;
                let reader = parquet::file::reader::SerializedFileReader::new(
                    std::fs::File::open(&path).unwrap(),
                )
                .unwrap();
                let meta = reader.metadata().file_metadata();
                let note = meta
                    .key_value_metadata()
                    .and_then(|kv| {
                        kv.iter()
                            .find(|k| k.key == crate::plan::rollover::PARTITION_BUCKETS_KEY)
                            .and_then(|k| k.value.clone())
                    })
                    .unwrap_or_default();
                notes.push((meta.num_rows(), note));
            }
        }
        notes.sort();
        assert_eq!(
            notes,
            vec![
                (1, "d|day|1".to_string()),
                (2, "d|day|2".to_string()),
                (2, "d|day|2".to_string())
            ],
            "five days under a budget of two: three parts, each named apart and noting what it holds"
        );
    }

    /// The cells a MySQL CDC run nulled are summed over its parts into the manifest, a column that nulled none is absent, and a clean run records none.
    #[test]
    fn a_cdc_manifest_sums_the_nulled_date_cells_over_its_parts_and_a_clean_run_records_none() {
        let date = |name: &str| TypeMapping {
            column_name: name.into(),
            source_native_type: "date".into(),
            rivet_type: crate::types::RivetType::Date,
            arrow_type: Some(DataType::Date32),
            ..int_col().remove(0)
        };
        let day = RivetValue::DateTime(chrono::NaiveDateTime::default());
        let cols = vec![date("d"), date("e")];
        let row = |zero: bool| ChangeEvent {
            after: Some(vec![
                if zero {
                    RivetValue::Bytes(NO_DAY.to_vec())
                } else {
                    day.clone()
                },
                day.clone(),
            ]),
            image_names: Some(Arc::from(vec!["d".to_string(), "e".to_string()])),
            ..insert(0)
        };
        let run = |zeros: &[bool]| {
            let dir = tempfile::tempdir().unwrap();
            let dest = local_dest(&dir);
            let mut stream = FakeStream {
                events: zeros.iter().map(|z| row(*z)).collect(),
                acked: Vec::new(),
            };
            let (m, r) = run_to_files(
                &mut stream,
                cfg(dest.as_ref(), &cols, FormatType::Parquet, 2),
            );
            r.unwrap();
            let manifest = m.into_iter().next().unwrap();
            (manifest.part_count, manifest.nulled_cells)
        };
        assert_eq!(
            run(&[true, false, true, true]),
            (2, Some(vec![("d".to_string(), 3)]))
        );
        assert_eq!(run(&[false, false, false, false]), (2, None));
    }

    /// Insert `i` of a transaction not committed yet.
    fn in_one_transaction(i: i64) -> ChangeEvent {
        ChangeEvent {
            position: insert(0).position,
            committed: false,
            ..insert(i)
        }
    }

    /// One committed transaction of `n` one-column inserts, `edit` applied to each.
    fn one_transaction(n: i64, edit: impl Fn(i64, &mut ChangeEvent)) -> VecDeque<ChangeEvent> {
        (0..n)
            .map(|i| {
                let mut e = in_one_transaction(i);
                e.committed = i + 1 == n;
                edit(i, &mut e);
                e
            })
            .collect()
    }

    /// The facts of a sink run a test drives by hand.
    fn sink_run(held_caps: (usize, usize)) -> SinkRun<'static> {
        SinkRun {
            engine: SourceType::Mysql,
            cells: &FIXED,
            format: FormatType::Parquet,
            export_name: "t",
            run_token: "r",
            run_id: "r",
            started_at: "",
            state: None,
            held_caps,
            hold: &Hold::FREE,
        }
    }

    /// A transaction larger than two portions lands as one part holding every row under one running `__seq`, with the checksums of what is on disk.
    #[test]
    fn a_transaction_of_several_portions_lands_as_one_part_in_order() {
        let cols = int_col();
        let n = i64::try_from(PORTION.0 * 2 + 7).unwrap();
        for format in [FormatType::Parquet, FormatType::Csv] {
            let dir = tempfile::tempdir().unwrap();
            let dest = local_dest(&dir);
            let mut stream = FakeStream {
                events: one_transaction(n, |_, _| ()),
                acked: Vec::new(),
            };
            let (m, r) = run_to_files(&mut stream, cfg(dest.as_ref(), &cols, format, 10));
            r.unwrap();
            assert_eq!(m[0].parts.len(), 1, "a transaction is never split");
            assert_eq!(m[0].row_count, n);
            assert_eq!(stream.acked.len(), 1);
            if format == FormatType::Parquet {
                let rows = part_rows(dir.path());
                let seqs: Vec<i64> = rows.iter().map(|r| r.1).collect();
                assert_eq!(seqs, (0..n).collect::<Vec<_>>());
            }
        }
    }

    /// A portion leaves the row buffer and the memory it held, by rows and by bytes, and nothing below a portion does.
    #[test]
    fn a_portion_leaves_the_buffer_by_rows_or_by_bytes() {
        let cols = int_col();
        let dir = tempfile::tempdir().unwrap();
        let dest = local_dest(&dir);
        let run = sink_run((usize::MAX, usize::MAX));
        for (rows, bytes) in [(PORTION.0, 1), (4, PORTION.1.div_ceil(4))] {
            let mut sc = cfg(dest.as_ref(), &cols, FormatType::Parquet, 10);
            let mut sink = TableSink::new(sc.outputs.remove(0));
            assert!(!sink.has_rows(), "nothing was buffered yet");
            for i in 1..=rows {
                assert_eq!(sink.buf.rows.len(), i - 1, "no portion is due yet");
                sink.buffer(insert(1), false, bytes).unwrap();
                sink.take_portion(&run).unwrap();
            }
            assert!(sink.buf.rows.is_empty());
            assert_eq!((sink.buf.bytes, sink.buf.fresh), (0, (0, 0)));
            assert_eq!(
                sink.open.as_ref().unwrap().held.rows,
                i64::try_from(rows).unwrap()
            );
            assert!(sink.has_rows(), "an open part is still to be delivered");
        }
    }

    /// An open transaction is encoded a portion at a time while no roll is due.
    #[test]
    fn an_open_transaction_leaves_the_buffer_before_its_commit() {
        let cols = int_col();
        let dir = tempfile::tempdir().unwrap();
        let dest = local_dest(&dir);
        let mut sc = cfg(dest.as_ref(), &cols, FormatType::Parquet, 10);
        let mut files = FileSink {
            sinks: vec![TableSink::new(sc.outputs.remove(0))],
            run: sink_run((usize::MAX, usize::MAX)),
            policy: RolloverPolicy {
                rollover_rows: 10,
                rollover_bytes: None,
            },
            reschema: None,
            columns_settled: true,
            read_bytes: Default::default(),
            held: 0,
            held_bytes: ResidentBytes::default(),
        };
        let mut stream = FakeStream {
            events: VecDeque::new(),
            acked: Vec::new(),
        };
        let mut drain = Drain::new(&mut stream, &[], None, None);
        for i in 0..i64::try_from(PORTION.0).unwrap() {
            let capped = files.take(in_one_transaction(i), &mut drain).unwrap();
            assert!(!capped);
        }
        assert_eq!(files.held, PORTION.0);
        assert!(files.sinks[0].buf.rows.is_empty());
        assert!(files.sinks[0].open.is_some());
        assert!(files.sinks[0].delivered.parts.is_empty());
    }

    /// A stream that fails inside a transaction, after portions of it were encoded, delivers no part of it and moves no position.
    #[test]
    fn a_failure_after_encoded_portions_delivers_nothing_of_the_transaction() {
        let cols = int_col();
        let dir = tempfile::tempdir().unwrap();
        let dest = local_dest(&dir);
        let ckpt = dir.path().join("ckpt");
        let n = i64::try_from(PORTION.0 + 10).unwrap();
        let mut stream = FakeStream {
            events: one_transaction(n, |i, e| {
                if i + 1 == n {
                    e.poison = Some("undecodable".into());
                }
            }),
            acked: Vec::new(),
        };
        let mut sc = cfg(dest.as_ref(), &cols, FormatType::Parquet, 10);
        sc.checkpoint = Some(ckpt.clone());
        let (m, r) = run_to_files(&mut stream, sc);
        assert!(r.is_err());
        assert!(m[0].parts.is_empty() && stream.acked.is_empty() && !ckpt.exists());
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    /// The partition budget cuts a transaction of several portions where it cuts one encoded whole.
    #[test]
    fn a_partition_budget_counts_across_portions() {
        let n = i64::try_from(PORTION.0 * 2).unwrap();
        let days = [PORTION.0 - 3, PORTION.0 + 4, PORTION.0 + 6].map(|d| i64::try_from(d).unwrap());
        let (cols, _) = one_commit_over_days(1);
        let mut stream = FakeStream {
            events: one_transaction(n, |i, e| {
                let day = 1 + days.iter().filter(|from| i >= **from).count();
                let day = u32::try_from(day).unwrap();
                *e = ChangeEvent {
                    committed: e.committed,
                    position: e.position.clone(),
                    ..one_commit_over_days(day).1.events.pop_back().unwrap()
                };
            }),
            acked: Vec::new(),
        };
        let dir = tempfile::tempdir().unwrap();
        let dest = local_dest(&dir);
        let mut sc = cfg(dest.as_ref(), &cols, FormatType::Parquet, 100);
        one_day_per_part(&mut sc);
        sc.outputs[0].partition.as_mut().unwrap().cap = 2;
        let (m, r) = run_to_files(&mut stream, sc);
        r.unwrap();
        let rows: Vec<i64> = m[0].parts.iter().map(|p| p.rows).collect();
        assert_eq!(rows, [days[1], n - days[1]]);
        let on_disk = on_disk_d_checksums(dir.path());
        assert_eq!(
            manifest_d_checksum(&m[0]),
            on_disk.iter().fold(0u64, |a, s| a.wrapping_add(*s))
        );
    }

    /// A row moved into a key stays out of the open part while a later delete may be of the row that held the key before, and past the caps that is refused.
    #[test]
    fn a_moved_in_row_waits_for_the_delete_that_must_precede_it() {
        let cols = int_col();
        let dir = tempfile::tempdir().unwrap();
        let dest = local_dest(&dir);
        let sink_of = || {
            let mut sc = cfg(dest.as_ref(), &cols, FormatType::Parquet, 10);
            sc.outputs[0].key = vec!["v".into()];
            TableSink::new(sc.outputs.remove(0))
        };
        let feed = |sink: &mut TableSink<'_>, caps| -> Result<()> {
            for i in 0..PORTION.0 {
                let mut ev = in_one_transaction(i64::try_from(i).unwrap());
                ev.seq = u64::try_from(i).unwrap();
                ev.row_id = Some(format!("row {i}"));
                sink.buffer(ev, i == 10, 1_000).unwrap();
                sink.take_portion(&sink_run(caps))?;
            }
            Ok(())
        };
        let mut sink = sink_of();
        feed(&mut sink, (usize::MAX, usize::MAX)).unwrap();
        assert_eq!(sink.open.as_ref().unwrap().held.rows, 10);
        assert_eq!(sink.buf.rows.len(), PORTION.0 - 10);
        assert!(
            (1..PORTION.0 * 1_000).contains(&sink.buf.bytes),
            "the encoded rows gave their bytes back, the rest keep theirs: {}",
            sink.buf.bytes
        );
        let delete = ChangeEvent {
            op: ChangeOp::Delete,
            before: Some(vec![RivetValue::Int(10)]),
            after: None,
            row_id: Some("the row that held the key".into()),
            seq: u64::try_from(PORTION.0).unwrap(),
            ..in_one_transaction(10)
        };
        sink.buffer(delete, false, 1).unwrap();
        let (first, last) = (
            sink.buf.rows.first().unwrap(),
            sink.buf.rows.last().unwrap(),
        );
        assert_eq!((first.op, first.seq), (ChangeOp::Delete, 10));
        assert_eq!(last.row_id.as_deref(), Some("row 10"));
        assert_eq!(last.seq, u64::try_from(PORTION.0).unwrap());

        let err = feed(&mut sink_of(), (PORTION.0 - 11, usize::MAX)).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_CDC_TRANSACTION_TOO_LARGE", 1);
        assert!(err.to_string().contains("moves rows to other keys"));
    }

    #[test]
    fn run_to_files_rolls_parts_and_acks_each_committed_part() {
        let dir = tempfile::tempdir().unwrap();
        let dest = local_dest(&dir);
        let cols = int_col();
        let mut stream = FakeStream {
            events: VecDeque::from(vec![insert(1), insert(2), insert(3)]),
            acked: Vec::new(),
        };
        let manifests = {
            let (m, r) = run_to_files(
                &mut stream,
                cfg(dest.as_ref(), &cols, FormatType::Parquet, 2),
            );
            r.unwrap();
            m
        };
        let manifest = &manifests[0];

        assert_eq!(manifest.part_count, 2, "rollover=2 over 3 events ⇒ 2 parts");
        assert_eq!(manifest.row_count, 3);
        assert_eq!(
            stream.acked.len(),
            2,
            "the durable sequence acked once per committed part"
        );
        assert!(
            dir.path().join("_SUCCESS").exists(),
            "_SUCCESS marks the clean end"
        );
    }

    /// Every durable CDC part reaches the DATABASE, not only the manifest.
    #[test]
    fn two_tables_in_one_cdc_export_do_not_erase_each_others_ledger_rows() {
        let dir = tempfile::tempdir().unwrap();
        let dest_a = local_dest(&dir);
        let dir_b = tempfile::tempdir().unwrap();
        let dest_b = local_dest(&dir_b);
        let cols = int_col();
        let state = crate::state::StateStore::open_in_memory().expect("in-memory state");

        let ev = |table: &str, id: i64| {
            let mut e = insert(id);
            e.table = table.into();
            e
        };
        let mut stream = FakeStream {
            events: VecDeque::from(vec![ev("a", 1), ev("b", 2), ev("a", 3), ev("b", 4)]),
            acked: Vec::new(),
        };

        let base = cfg(dest_a.as_ref(), &cols, FormatType::Parquet, 1);
        let manifests = {
            let (m, r) = run_to_files(
                &mut stream,
                SinkConfig {
                    state: Some(&state),
                    outputs: vec![
                        TableOutput {
                            table: "a".into(),
                            columns: cols.clone(),
                            dest: dest_a.as_ref(),
                            dest_uri: String::new(),
                            row_hash: crate::config::RowHash::All(false),
                            partition: None,
                            partition_guard: None,
                            key: Vec::new(),
                            overridden: Default::default(),
                            fills: Fills::default(),
                        },
                        TableOutput {
                            table: "b".into(),
                            columns: cols.clone(),
                            dest: dest_b.as_ref(),
                            dest_uri: String::new(),
                            row_hash: crate::config::RowHash::All(false),
                            partition: None,
                            partition_guard: None,
                            key: Vec::new(),
                            overridden: Default::default(),
                            fills: Fills::default(),
                        },
                    ],
                    ..base
                },
            );
            r.unwrap();
            m
        };

        let manifest_parts: usize = manifests.iter().map(|m| m.parts.len()).sum();
        assert!(
            manifests.len() == 2 && manifest_parts >= 2,
            "fixture is inert — both tables must have produced parts, or there is no sibling \
             row to erase; got {} manifest(s), {manifest_parts} part(s)",
            manifests.len()
        );

        let logged = state
            .parts()
            .list_files_for_run("r")
            .expect("read file_log");
        assert_eq!(
            logged.len(),
            manifest_parts,
            "the two manifests list {manifest_parts} part(s) between them and the ledger kept \
             {} — a table's parts were erased by its sibling's, so every sum over file_log \
             under-reports the run",
            logged.len()
        );
        for table in ["a", "b"] {
            assert!(
                logged
                    .iter()
                    .any(|r| r.file_name.starts_with(&format!("{table}/"))),
                "table '{table}' has no row in the ledger at all"
            );
        }
    }

    #[test]
    fn every_durable_cdc_part_is_recorded_in_the_state_db_not_just_the_manifest() {
        let dir = tempfile::tempdir().unwrap();
        let dest = local_dest(&dir);
        let cols = int_col();
        let state = crate::state::StateStore::open_in_memory().expect("in-memory state");
        let mut stream = FakeStream {
            events: VecDeque::from(vec![insert(1), insert(2), insert(3), insert(4), insert(5)]),
            acked: Vec::new(),
        };
        let manifest = {
            let (m, r) = run_to_files(
                &mut stream,
                SinkConfig {
                    state: Some(&state),
                    ..cfg(dest.as_ref(), &cols, FormatType::Parquet, 2)
                },
            );
            r.unwrap();
            m
        };

        let logged = state
            .parts()
            .list_files_for_run("r")
            .expect("read file_log");
        let parts = &manifest[0].parts;
        assert!(
            parts.len() > 1,
            "fixture must produce SEVERAL parts, or a per-part ledger write and a single \
             write-at-the-end are indistinguishable; got {}",
            parts.len()
        );
        assert_eq!(
            logged.len(),
            parts.len(),
            "the manifest lists {} part(s) and the ledger recorded {} — every part the run made \
             durable must be IN THE DATABASE, or a crashed run leaves rows nothing in the state \
             store knows about",
            parts.len(),
            logged.len()
        );
        for p in parts {
            let row = logged
                .iter()
                .find(|r| r.file_name == ledger_part_name("t", &p.path))
                .unwrap_or_else(|| {
                    panic!("part '{}' is in the manifest but not in file_log", p.path)
                });
            assert_eq!(
                row.row_count, p.rows,
                "ledger and manifest disagree about how many rows '{}' holds",
                p.path
            );
            assert_eq!(row.export_name, "t", "the ledger row must name the export");
        }
    }

    /// A run in flight has an aggregate in the DATABASE, and a finished run has exactly ONE.
    #[test]
    fn a_cdc_run_has_exactly_one_metrics_row_and_it_exists_before_the_run_ends() {
        let dir = tempfile::tempdir().unwrap();
        let dest = local_dest(&dir);
        let cols = int_col();
        let state = crate::state::StateStore::open_in_memory().expect("in-memory state");
        let mut stream = FakeStream {
            events: VecDeque::from(vec![insert(1), insert(2), insert(3), insert(4), insert(5)]),
            acked: Vec::new(),
        };
        let manifest = {
            let (m, r) = run_to_files(
                &mut stream,
                SinkConfig {
                    state: Some(&state),
                    ..cfg(dest.as_ref(), &cols, FormatType::Parquet, 2)
                },
            );
            r.unwrap();
            m
        };
        assert!(
            manifest[0].parts.len() > 1,
            "fixture must roll more than once, or neither half of this test can fail"
        );

        let rows = state
            .metrics()
            .get_metrics(Some(crate::state::RunScope::new("t", "pg://a/db")), 100)
            .expect("read export_metrics");
        assert_eq!(
            rows.len(),
            1,
            "a run must leave ONE aggregate row, not one per roll — {} rows would make every \
             sum over export_metrics count this run {} times",
            rows.len(),
            rows.len()
        );
        assert_eq!(
            rows[0].status, "running",
            "an unfinished run reads as running"
        );
        assert_eq!(
            rows[0].total_rows, 5,
            "the in-flight aggregate must carry the rows made durable so far"
        );

        state
            .metrics()
            .record_metric_full(&crate::state::MetricRow {
                export_name: "t".into(),
                run_id: "r".into(),
                total_rows: 5,
                status: "success".into(),
                ..Default::default()
            })
            .unwrap();
        let after = state
            .metrics()
            .get_metrics(Some(crate::state::RunScope::new("t", "pg://a/db")), 100)
            .expect("read export_metrics");
        assert_eq!(
            after.len(),
            1,
            "the terminal row must REPLACE the in-flight one; {} rows means a finished run is \
             double-counted forever",
            after.len()
        );
        assert_eq!(after[0].status, "success");
    }

    /// The manifest must describe the compression the part actually has.
    #[test]
    fn a_cdc_manifest_declares_the_compression_the_part_actually_has() {
        for (format, ext) in [(FormatType::Csv, "csv"), (FormatType::Parquet, "parquet")] {
            let dir = tempfile::tempdir().unwrap();
            let dest = local_dest(&dir);
            let cols = int_col();
            let mut stream = FakeStream {
                events: VecDeque::from(vec![insert(1), insert(2)]),
                acked: Vec::new(),
            };
            let manifest = {
                let (m, r) = run_to_files(&mut stream, cfg(dest.as_ref(), &cols, format, 10));
                r.unwrap();
                m
            };
            let declared = &manifest[0].compression;

            let part = std::fs::read_dir(dir.path())
                .unwrap()
                .filter_map(|e| e.ok().map(|e| e.path()))
                .find(|p| p.extension().is_some_and(|e| e == ext))
                .unwrap_or_else(|| panic!("{format:?}: no .{ext} part was written"));
            let bytes = std::fs::read(&part).unwrap();

            let zstd_framed = bytes.starts_with(&[0x28, 0xB5, 0x2F, 0xFD]);
            match format {
                FormatType::Csv => {
                    assert!(
                        !zstd_framed && bytes.starts_with(b"__op"),
                        "the CSV part is plain text, so the manifest cannot say it is compressed"
                    );
                    assert_eq!(
                        declared, "none",
                        "the CSV part on disk is uncompressed plain text and the manifest \
                         declares `{declared}` — the sidecar is describing a different file \
                         than the one beside it"
                    );
                }
                FormatType::Parquet => {
                    assert!(bytes.starts_with(b"PAR1"), "not a parquet file");
                    assert_eq!(
                        declared, "zstd",
                        "parquet parts are written with the zstd codec and the manifest must \
                         still say so — a fix for the CSV arm that flips this one has moved \
                         the defect rather than removed it"
                    );
                }
            }
        }
    }

    #[test]
    fn roast_second_run_into_same_prefix_must_not_clobber_prior_parts() {
        let dir = tempfile::tempdir().unwrap();
        let dest = local_dest(&dir);
        let cols = int_col();

        let mut run1 = FakeStream {
            events: VecDeque::from(vec![insert(1), insert(2)]),
            acked: Vec::new(),
        };
        {
            let (m, r) = run_to_files(
                &mut run1,
                SinkConfig {
                    export_name: "t".into(),
                    run_id: "t_cdc_20260702T100000000".into(),
                    ..cfg(dest.as_ref(), &cols, FormatType::Csv, 10)
                },
            );
            r.unwrap();
            m
        };

        let mut run2 = FakeStream {
            events: VecDeque::from(vec![insert(3)]),
            acked: Vec::new(),
        };
        {
            let (m, r) = run_to_files(
                &mut run2,
                SinkConfig {
                    export_name: "t".into(),
                    run_id: "t_cdc_20260702T100500000".into(),
                    ..cfg(dest.as_ref(), &cols, FormatType::Csv, 10)
                },
            );
            r.unwrap();
            m
        };

        let mut data_rows = 0usize;
        for entry in std::fs::read_dir(dir.path()).unwrap() {
            let path = entry.unwrap().path();
            if path.extension().is_some_and(|e| e == "csv") {
                data_rows += std::fs::read_to_string(&path)
                    .unwrap()
                    .lines()
                    .skip(1)
                    .count();
            }
        }
        assert_eq!(
            data_rows, 3,
            "run 2 must append its parts alongside run 1's in the same prefix — \
             a fixed part name silently overwrites already-acked changes"
        );
    }

    #[test]
    fn roast_second_run_into_same_prefix_must_not_clobber_prior_manifest() {
        let dir = tempfile::tempdir().unwrap();
        let dest = local_dest(&dir);
        let cols = int_col();

        let mut run1 = FakeStream {
            events: VecDeque::from(vec![insert(1), insert(2)]),
            acked: Vec::new(),
        };
        {
            let (m, r) = run_to_files(
                &mut run1,
                SinkConfig {
                    export_name: "t".into(),
                    run_id: "t_cdc_20260702T100000000".into(),
                    ..cfg(dest.as_ref(), &cols, FormatType::Csv, 10)
                },
            );
            r.unwrap();
            m
        };

        let mut run2 = FakeStream {
            events: VecDeque::from(vec![insert(3)]),
            acked: Vec::new(),
        };
        {
            let (m, r) = run_to_files(
                &mut run2,
                SinkConfig {
                    export_name: "t".into(),
                    run_id: "t_cdc_20260702T100500000".into(),
                    ..cfg(dest.as_ref(), &cols, FormatType::Csv, 10)
                },
            );
            r.unwrap();
            m
        };

        let run_unique: Vec<String> = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.starts_with("manifest-") && n.ends_with(".json"))
            .collect();
        assert_eq!(
            run_unique.len(),
            2,
            "each cycle must leave its own run-unique manifest copy so a \
             cross-run consumer sums both — got {run_unique:?}"
        );
    }

    fn decimal_col(name: &str, precision: u8, scale: i8) -> TypeMapping {
        TypeMapping {
            column_name: name.into(),
            source_native_type: "decimal".into(),
            rivet_type: crate::types::RivetType::Int64,
            arrow_type: Some(DataType::Decimal128(precision, scale)),
            fidelity: crate::types::TypeFidelity::Exact,
            nullable: true,
            warnings: Vec::new(),
            delivery: crate::types::Delivery::Native,
            refusal: None,
            once_probed_as: None,
            number: None,
        }
    }

    #[test]
    fn refine_decimal_scales_fills_placeholder_keeps_real_scale() {
        let event = ChangeEvent {
            op: ChangeOp::Insert,
            schema: "s".into(),
            table: "t".into(),
            before: None,
            after: Some(vec![
                RivetValue::Bytes(b"150.05".to_vec()),
                RivetValue::Bytes(b"7.5".to_vec()),
            ]),
            position: Position::new(serde_json::json!({})),
            committed: true,
            image_names: None,
            seq: 0,
            poison: None,
            row_id: None,
            before_names: None,
            before_poison: None,
            image_labels: None,
            image_types: None,
        };
        let mut cols = vec![
            decimal_col("placeholder", 38, 0),
            decimal_col("real", 10, 2),
        ];
        refine_decimal_scales(&mut cols, std::slice::from_ref(&event));
        assert_eq!(cols[0].arrow_type, Some(DataType::Decimal128(38, 2)));
        assert_eq!(cols[1].arrow_type, Some(DataType::Decimal128(10, 2)));
    }

    fn local_dest(dir: &tempfile::TempDir) -> Box<dyn crate::destination::Destination> {
        Box::new(
            crate::destination::local::LocalDestination::new(&crate::config::DestinationConfig {
                destination_type: crate::config::DestinationType::Local,
                path: Some(dir.path().to_string_lossy().into_owned()),
                ..Default::default()
            })
            .unwrap(),
        )
    }

    fn cfg<'a>(
        dest: &'a dyn crate::destination::Destination,
        cols: &'a [TypeMapping],
        format: FormatType,
        rollover: usize,
    ) -> SinkConfig<'a> {
        SinkConfig {
            export_name: "t".into(),
            outputs: vec![TableOutput {
                table: "t".into(),
                columns: cols.to_vec(),
                dest,
                dest_uri: String::new(),
                row_hash: crate::config::RowHash::All(false),
                partition: None,
                partition_guard: None,
                key: Vec::new(),
                overridden: Default::default(),
                fills: Fills::default(),
            }],
            engine: crate::config::SourceType::Mysql,
            cells: &FIXED,
            format,
            checkpoint: None,
            max_events: None,
            rollover,
            rollover_memory_bytes: None,
            started_at: "2026-06-23T00:00:00Z".into(),
            run_id: "r".into(),
            state: None,
            read_bytes: Default::default(),
            reschema: None,
            columns_settled: true,
            hold: Hold::FREE,
        }
    }

    /// A destination that delegates to the real local one but FAILS exactly the terminal writes (`manifest*` / `_SUCCESS`).
    struct ManifestFailingDest {
        inner: Box<dyn crate::destination::Destination>,
        marker_through: std::sync::atomic::AtomicBool,
    }
    impl crate::destination::Destination for ManifestFailingDest {
        fn write(
            &self,
            local: &std::path::Path,
            key: &str,
        ) -> Result<crate::destination::WriteOutcome> {
            let name = key.rsplit('/').next().unwrap_or(key);
            let marker = name.starts_with("manifest-")
                && !self
                    .marker_through
                    .swap(true, std::sync::atomic::Ordering::SeqCst);
            if !marker && (name.starts_with("manifest") || name == "_SUCCESS") {
                test_bail!("injected: terminal write of '{key}' refused");
            }
            self.inner.write(local, key)
        }
        fn capabilities(&self) -> crate::destination::DestinationCapabilities {
            self.inner.capabilities()
        }

        fn list_prefix(&self, prefix: &str) -> Result<Vec<crate::destination::ObjectMeta>> {
            let _ = prefix;
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "list_prefix is not supported by this destination backend"
            )
        }

        fn read(&self, key: &str) -> Result<Vec<u8>> {
            let _ = key;
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "read is not supported by this destination backend"
            )
        }

        fn head(&self, key: &str) -> Result<Option<crate::destination::ObjectMeta>> {
            let _ = key;
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "head is not supported by this destination backend"
            )
        }

        fn remove(&self, key: &str) -> Result<()> {
            let _ = key;
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "remove is not supported by this destination backend"
            )
        }

        fn r#move(&self, from: &str, to: &str) -> Result<()> {
            let _ = (from, to);
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "move is not supported by this destination backend"
            )
        }

        fn abort_unfinished_uploads(&self, _owned: &dyn Fn(&str) -> bool) -> Result<usize> {
            Ok(0)
        }
    }

    /// Records every object key written through it, delegating to a real destination.
    struct RecordingDest {
        inner: Box<dyn crate::destination::Destination>,
        keys: std::sync::Mutex<Vec<String>>,
    }
    impl crate::destination::Destination for RecordingDest {
        fn write(
            &self,
            local: &std::path::Path,
            key: &str,
        ) -> Result<crate::destination::WriteOutcome> {
            self.keys.lock().unwrap().push(key.to_string());
            self.inner.write(local, key)
        }
        fn capabilities(&self) -> crate::destination::DestinationCapabilities {
            self.inner.capabilities()
        }

        fn list_prefix(&self, prefix: &str) -> Result<Vec<crate::destination::ObjectMeta>> {
            let _ = prefix;
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "list_prefix is not supported by this destination backend"
            )
        }

        fn read(&self, key: &str) -> Result<Vec<u8>> {
            let _ = key;
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "read is not supported by this destination backend"
            )
        }

        fn head(&self, key: &str) -> Result<Option<crate::destination::ObjectMeta>> {
            let _ = key;
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "head is not supported by this destination backend"
            )
        }

        fn remove(&self, key: &str) -> Result<()> {
            let _ = key;
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "remove is not supported by this destination backend"
            )
        }

        fn r#move(&self, from: &str, to: &str) -> Result<()> {
            let _ = (from, to);
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "move is not supported by this destination backend"
            )
        }

        fn abort_unfinished_uploads(&self, _owned: &dyn Fn(&str) -> bool) -> Result<usize> {
            Ok(0)
        }
    }

    /// Reads the run-unique manifests under `dir` at every part write; part writes after the first `ok_parts` fail.
    struct AtPartWriteDest {
        inner: Box<dyn crate::destination::Destination>,
        dir: std::path::PathBuf,
        ok_parts: usize,
        parts_seen: std::sync::atomic::AtomicUsize,
        seen: std::sync::Mutex<Vec<Vec<RunManifest>>>,
        removed: std::sync::Mutex<Vec<String>>,
    }
    impl AtPartWriteDest {
        fn new(dir: &tempfile::TempDir, ok_parts: usize) -> Self {
            Self {
                inner: local_dest(dir),
                dir: dir.path().to_path_buf(),
                ok_parts,
                parts_seen: Default::default(),
                seen: Default::default(),
                removed: Default::default(),
            }
        }
        fn statuses_seen(&self) -> Vec<Vec<ManifestStatus>> {
            let seen = self.seen.lock().unwrap();
            seen.iter()
                .map(|at| at.iter().map(|m| m.status).collect())
                .collect()
        }
    }
    impl crate::destination::Destination for AtPartWriteDest {
        fn write(
            &self,
            local: &std::path::Path,
            key: &str,
        ) -> Result<crate::destination::WriteOutcome> {
            if key.ends_with(".parquet") {
                self.seen
                    .lock()
                    .unwrap()
                    .push(run_unique_manifests(&self.dir));
                let n = self
                    .parts_seen
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if n >= self.ok_parts {
                    test_bail!("injected: part write of '{key}' refused");
                }
            }
            self.inner.write(local, key)
        }
        fn remove(&self, key: &str) -> Result<()> {
            self.removed.lock().unwrap().push(key.to_string());
            self.inner.remove(key)
        }
        fn capabilities(&self) -> crate::destination::DestinationCapabilities {
            self.inner.capabilities()
        }

        fn list_prefix(&self, prefix: &str) -> Result<Vec<crate::destination::ObjectMeta>> {
            let _ = prefix;
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "list_prefix is not supported by this destination backend"
            )
        }

        fn read(&self, key: &str) -> Result<Vec<u8>> {
            let _ = key;
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "read is not supported by this destination backend"
            )
        }

        fn head(&self, key: &str) -> Result<Option<crate::destination::ObjectMeta>> {
            let _ = key;
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "head is not supported by this destination backend"
            )
        }

        fn r#move(&self, from: &str, to: &str) -> Result<()> {
            let _ = (from, to);
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "move is not supported by this destination backend"
            )
        }

        fn abort_unfinished_uploads(&self, _owned: &dyn Fn(&str) -> bool) -> Result<usize> {
            Ok(0)
        }
    }

    fn run_unique_manifests(dir: &std::path::Path) -> Vec<RunManifest> {
        std::fs::read_dir(dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| {
                crate::manifest::is_run_unique_manifest_name(&e.file_name().to_string_lossy())
            })
            .map(|e| {
                serde_json::from_slice::<RunManifest>(&std::fs::read(e.path()).unwrap()).unwrap()
            })
            .collect()
    }

    fn run_unique_statuses(dir: &std::path::Path) -> Vec<ManifestStatus> {
        run_unique_manifests(dir).iter().map(|m| m.status).collect()
    }

    /// A CDC table's `running` marker is at the destination, unfinished, before its first part is written.
    #[test]
    fn a_cdc_table_marks_itself_running_before_its_first_part_lands() {
        let dir = tempfile::tempdir().unwrap();
        let dest = AtPartWriteDest::new(&dir, usize::MAX);
        let cols = int_col();
        let mut stream = FakeStream {
            events: VecDeque::from(vec![insert(1), insert(2), insert(3)]),
            acked: Vec::new(),
        };
        let (_, r) = run_to_files(&mut stream, cfg(&dest, &cols, FormatType::Parquet, 2));
        r.unwrap();
        assert_eq!(
            dest.statuses_seen(),
            vec![vec![ManifestStatus::Running], vec![ManifestStatus::Success]],
            "the first part lands beside a running marker, the second beside the roll's Success manifest"
        );
        let first = dest.seen.lock().unwrap()[0][0].clone();
        assert_eq!(first.finished_at, "", "a running marker has not finished");
        assert_eq!(first.parts.len(), 0, "a running marker declares no part");
        assert_eq!(
            run_unique_statuses(dir.path()),
            vec![ManifestStatus::Success]
        );
        assert!(dest.removed.lock().unwrap().is_empty());
    }

    /// A run that fails before any part reached the store leaves no manifest.
    #[test]
    fn a_cdc_run_that_fails_before_its_first_part_removes_its_running_marker() {
        let dir = tempfile::tempdir().unwrap();
        let dest = AtPartWriteDest::new(&dir, 0);
        let cols = int_col();
        let mut stream = FakeStream {
            events: VecDeque::from(vec![insert(1), insert(2)]),
            acked: Vec::new(),
        };
        let (m, r) = run_to_files(&mut stream, cfg(&dest, &cols, FormatType::Parquet, 2));
        assert!(r.is_err(), "the part write was refused");
        assert_eq!(
            dest.statuses_seen(),
            vec![vec![ManifestStatus::Running]],
            "the marker was there when the part write failed"
        );
        assert_eq!(m[0].parts.len(), 0);
        assert_eq!(
            run_unique_statuses(dir.path()),
            Vec::<ManifestStatus>::new()
        );
        assert_eq!(dest.removed.lock().unwrap().len(), 1);
        assert!(!dir.path().join("_SUCCESS").exists());
    }

    /// A later roll's failure keeps the earlier roll's `Success` manifest.
    #[test]
    fn a_cdc_run_that_fails_after_a_manifested_roll_keeps_that_manifest() {
        let dir = tempfile::tempdir().unwrap();
        let dest = AtPartWriteDest::new(&dir, 1);
        let cols = int_col();
        let mut stream = FakeStream {
            events: VecDeque::from(vec![insert(1), insert(2)]),
            acked: Vec::new(),
        };
        let (m, r) = run_to_files(&mut stream, cfg(&dest, &cols, FormatType::Parquet, 1));
        assert!(r.is_err(), "the second part write was refused");
        assert_eq!(m[0].parts.len(), 1, "fixture is inert — one part landed");
        let kept = run_unique_manifests(dir.path());
        assert_eq!(
            kept.iter().map(|k| k.status).collect::<Vec<_>>(),
            vec![ManifestStatus::Success]
        );
        assert_eq!(kept[0].parts.len(), 1);
        assert!(dest.removed.lock().unwrap().is_empty());
    }

    /// A roll rewrites the run-unique manifest only for a table that gained a part since the last one.
    #[test]
    fn a_roll_rewrites_the_manifest_only_for_tables_that_gained_a_part() {
        let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let busy = RecordingDest {
            inner: local_dest(&da),
            keys: Default::default(),
        };
        let idle = RecordingDest {
            inner: local_dest(&db),
            keys: Default::default(),
        };
        let cols = int_col();
        let ev = |table: &str, id: i64| {
            let mut e = insert(id);
            e.table = table.into();
            e.committed = true;
            e
        };
        let mut stream = FakeStream {
            events: VecDeque::from(vec![ev("b", 4), ev("a", 1), ev("a", 2), ev("a", 3)]),
            acked: Vec::new(),
        };
        fn output<'a>(
            table: &str,
            cols: &[TypeMapping],
            dest: &'a dyn crate::destination::Destination,
        ) -> TableOutput<'a> {
            TableOutput {
                table: table.into(),
                columns: cols.to_vec(),
                dest,
                dest_uri: String::new(),
                row_hash: crate::config::RowHash::All(false),
                partition: None,
                partition_guard: None,
                key: Vec::new(),
                overridden: Default::default(),
                fills: Fills::default(),
            }
        }
        let base = cfg(&busy, &cols, FormatType::Parquet, 1);
        let (m, r) = run_to_files(
            &mut stream,
            SinkConfig {
                outputs: vec![output("a", &cols, &busy), output("b", &cols, &idle)],
                ..base
            },
        );
        r.unwrap();
        assert_eq!(
            (m[0].parts.len(), m[1].parts.len()),
            (3, 1),
            "fixture is inert — table a must roll three parts and b one"
        );
        let run_unique = |d: &RecordingDest| {
            d.keys
                .lock()
                .unwrap()
                .iter()
                .filter(|k| k.rsplit('/').next().unwrap().starts_with("manifest-"))
                .count()
        };
        assert_eq!(
            run_unique(&idle),
            3,
            "b gained its part on the first roll and stayed idle for the next three: its running \
             marker, one per-roll manifest and the terminal one, not one per roll of the whole stream"
        );
        assert_eq!(
            run_unique(&busy),
            5,
            "a wrote its running marker, gained a part on every roll, then the terminal"
        );
    }

    /// Lets a data part through only once `want` parts are uploading at once, across every table sharing it.
    struct RendezvousDest {
        inner: Box<dyn crate::destination::Destination>,
        in_flight: std::sync::Arc<(std::sync::Mutex<usize>, std::sync::Condvar)>,
        want: usize,
    }
    impl crate::destination::Destination for RendezvousDest {
        fn write(
            &self,
            local: &std::path::Path,
            key: &str,
        ) -> Result<crate::destination::WriteOutcome> {
            if key.ends_with(".parquet") {
                let (count, arrived) = &*self.in_flight;
                let mut n = count.lock().unwrap();
                *n += 1;
                arrived.notify_all();
                let (n, timeout) = arrived
                    .wait_timeout_while(n, std::time::Duration::from_secs(10), |n| *n < self.want)
                    .unwrap();
                test_ensure!(
                    !timeout.timed_out(),
                    "only {} part upload(s) in flight at once",
                    *n
                );
            }
            self.inner.write(local, key)
        }
        fn capabilities(&self) -> crate::destination::DestinationCapabilities {
            self.inner.capabilities()
        }

        fn list_prefix(&self, prefix: &str) -> Result<Vec<crate::destination::ObjectMeta>> {
            let _ = prefix;
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "list_prefix is not supported by this destination backend"
            )
        }

        fn read(&self, key: &str) -> Result<Vec<u8>> {
            let _ = key;
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "read is not supported by this destination backend"
            )
        }

        fn head(&self, key: &str) -> Result<Option<crate::destination::ObjectMeta>> {
            let _ = key;
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "head is not supported by this destination backend"
            )
        }

        fn remove(&self, key: &str) -> Result<()> {
            let _ = key;
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "remove is not supported by this destination backend"
            )
        }

        fn r#move(&self, from: &str, to: &str) -> Result<()> {
            let _ = (from, to);
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "move is not supported by this destination backend"
            )
        }

        fn abort_unfinished_uploads(&self, _owned: &dyn Fn(&str) -> bool) -> Result<usize> {
            Ok(0)
        }
    }

    /// A part that landed, announced to whoever waits on it.
    type Landed = std::sync::Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>;

    /// Fails every data-part upload — after the sibling's part has landed, so the race is not the subject.
    struct PartFailingDest {
        inner: Box<dyn crate::destination::Destination>,
        after: Landed,
    }
    impl crate::destination::Destination for PartFailingDest {
        fn write(
            &self,
            local: &std::path::Path,
            key: &str,
        ) -> Result<crate::destination::WriteOutcome> {
            if key.ends_with(".parquet") {
                let (flag, cv) = &*self.after;
                let _ = cv
                    .wait_timeout_while(
                        flag.lock().unwrap(),
                        std::time::Duration::from_secs(10),
                        |landed| !*landed,
                    )
                    .unwrap();
                test_bail!("injected: part upload of '{key}' refused");
            }
            self.inner.write(local, key)
        }
        fn remove(&self, key: &str) -> Result<()> {
            self.inner.remove(key)
        }
        fn capabilities(&self) -> crate::destination::DestinationCapabilities {
            self.inner.capabilities()
        }

        fn list_prefix(&self, prefix: &str) -> Result<Vec<crate::destination::ObjectMeta>> {
            let _ = prefix;
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "list_prefix is not supported by this destination backend"
            )
        }

        fn read(&self, key: &str) -> Result<Vec<u8>> {
            let _ = key;
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "read is not supported by this destination backend"
            )
        }

        fn head(&self, key: &str) -> Result<Option<crate::destination::ObjectMeta>> {
            let _ = key;
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "head is not supported by this destination backend"
            )
        }

        fn r#move(&self, from: &str, to: &str) -> Result<()> {
            let _ = (from, to);
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "move is not supported by this destination backend"
            )
        }

        fn abort_unfinished_uploads(&self, _owned: &dyn Fn(&str) -> bool) -> Result<usize> {
            Ok(0)
        }
    }

    /// Delegates, and announces once a data part has landed.
    struct AnnouncingDest {
        inner: Box<dyn crate::destination::Destination>,
        landed: Landed,
    }
    impl crate::destination::Destination for AnnouncingDest {
        fn write(
            &self,
            local: &std::path::Path,
            key: &str,
        ) -> Result<crate::destination::WriteOutcome> {
            let out = self.inner.write(local, key)?;
            if key.ends_with(".parquet") {
                *self.landed.0.lock().unwrap() = true;
                self.landed.1.notify_all();
            }
            Ok(out)
        }
        fn capabilities(&self) -> crate::destination::DestinationCapabilities {
            self.inner.capabilities()
        }

        fn list_prefix(&self, prefix: &str) -> Result<Vec<crate::destination::ObjectMeta>> {
            let _ = prefix;
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "list_prefix is not supported by this destination backend"
            )
        }

        fn read(&self, key: &str) -> Result<Vec<u8>> {
            let _ = key;
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "read is not supported by this destination backend"
            )
        }

        fn head(&self, key: &str) -> Result<Option<crate::destination::ObjectMeta>> {
            let _ = key;
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "head is not supported by this destination backend"
            )
        }

        fn remove(&self, key: &str) -> Result<()> {
            let _ = key;
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "remove is not supported by this destination backend"
            )
        }

        fn r#move(&self, from: &str, to: &str) -> Result<()> {
            let _ = (from, to);
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "move is not supported by this destination backend"
            )
        }

        fn abort_unfinished_uploads(&self, _owned: &dyn Fn(&str) -> bool) -> Result<usize> {
            Ok(0)
        }
    }

    fn two_table_outputs<'a>(
        cols: &[TypeMapping],
        a: &'a dyn crate::destination::Destination,
        b: &'a dyn crate::destination::Destination,
    ) -> Vec<TableOutput<'a>> {
        [("a", a), ("b", b)]
            .into_iter()
            .map(|(table, dest)| TableOutput {
                table: table.into(),
                columns: cols.to_vec(),
                dest,
                dest_uri: String::new(),
                row_hash: crate::config::RowHash::All(false),
                partition: None,
                partition_guard: None,
                key: Vec::new(),
                overridden: Default::default(),
                fills: Fills::default(),
            })
            .collect()
    }

    /// One transaction touching two tables: a roll uploads both tables' parts at once.
    fn one_commit_over_two_tables() -> FakeStream {
        let mut a = insert(1);
        a.table = "a".into();
        let mut b = insert(2);
        b.table = "b".into();
        b.committed = true;
        FakeStream {
            events: VecDeque::from(vec![a, b]),
            acked: Vec::new(),
        }
    }

    /// The tables of one roll upload their parts concurrently, not one PUT after another.
    #[test]
    fn a_roll_uploads_every_tables_part_at_once() {
        let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let in_flight = std::sync::Arc::new((std::sync::Mutex::new(0), std::sync::Condvar::new()));
        let (a, b) = (
            RendezvousDest {
                inner: local_dest(&da),
                in_flight: in_flight.clone(),
                want: 2,
            },
            RendezvousDest {
                inner: local_dest(&db),
                in_flight,
                want: 2,
            },
        );
        let cols = int_col();
        let mut stream = one_commit_over_two_tables();
        let (m, r) = run_to_files(
            &mut stream,
            SinkConfig {
                outputs: two_table_outputs(&cols, &a, &b),
                ..cfg(&a, &cols, FormatType::Parquet, 100)
            },
        );
        r.expect("both parts must be in flight together");
        assert_eq!((m[0].parts.len(), m[1].parts.len()), (1, 1));
        assert_eq!(
            stream.acked.len(),
            1,
            "the commit is acked once both parts landed"
        );
    }

    /// A sibling's failed upload fails the roll without an ack.
    #[test]
    fn a_failed_part_upload_still_records_the_siblings_durable_part() {
        let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let landed: Landed = Default::default();
        let failing = PartFailingDest {
            inner: local_dest(&da),
            after: landed.clone(),
        };
        let fine = AnnouncingDest {
            inner: local_dest(&db),
            landed,
        };
        let cols = int_col();
        let state = crate::state::StateStore::open_in_memory().expect("in-memory state");
        let mut stream = one_commit_over_two_tables();
        let (m, r) = run_to_files(
            &mut stream,
            SinkConfig {
                state: Some(&state),
                outputs: two_table_outputs(&cols, &failing, &fine),
                ..cfg(&fine, &cols, FormatType::Parquet, 100)
            },
        );
        assert!(r.is_err(), "a failed part upload is the roll's outcome");
        assert!(
            stream.acked.is_empty(),
            "nothing may be acked past a part that never landed"
        );
        let landed: Vec<_> = std::fs::read_dir(db.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().ends_with(".parquet"))
            .collect();
        assert_eq!(
            landed.len(),
            1,
            "fixture is inert — b's part must have reached the store"
        );
        assert_eq!(
            m[1].parts.len(),
            1,
            "b's durable part is missing from its manifest"
        );
        let logged = state
            .parts()
            .list_files_for_run("r")
            .expect("read file_log");
        assert!(
            logged.iter().any(|f| f.file_name.starts_with("b/")),
            "b's durable part never reached the ledger: {logged:?}"
        );
        assert_eq!(
            run_unique_statuses(da.path()),
            Vec::<ManifestStatus>::new(),
            "a's marker declared nothing and is removed"
        );
        let closed = run_unique_manifests(db.path());
        assert_eq!(
            closed.iter().map(|m| m.status).collect::<Vec<_>>(),
            vec![ManifestStatus::Failed],
            "b's marker is rewritten Failed over the part that reached the store"
        );
        assert_eq!(closed[0].parts.len(), 1);
    }

    /// Fails every data-part upload after the first `ok` of them.
    struct NthPartFailingDest {
        inner: Box<dyn crate::destination::Destination>,
        ok: usize,
        seen: std::sync::atomic::AtomicUsize,
    }
    impl crate::destination::Destination for NthPartFailingDest {
        fn write(
            &self,
            local: &std::path::Path,
            key: &str,
        ) -> Result<crate::destination::WriteOutcome> {
            if key.ends_with(".parquet")
                && self.seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst) >= self.ok
            {
                return Err(test_anyhow!("injected: part upload of '{key}' refused"));
            }
            self.inner.write(local, key)
        }
        fn capabilities(&self) -> crate::destination::DestinationCapabilities {
            self.inner.capabilities()
        }

        fn list_prefix(&self, prefix: &str) -> Result<Vec<crate::destination::ObjectMeta>> {
            let _ = prefix;
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "list_prefix is not supported by this destination backend"
            )
        }

        fn read(&self, key: &str) -> Result<Vec<u8>> {
            let _ = key;
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "read is not supported by this destination backend"
            )
        }

        fn head(&self, key: &str) -> Result<Option<crate::destination::ObjectMeta>> {
            let _ = key;
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "head is not supported by this destination backend"
            )
        }

        fn remove(&self, key: &str) -> Result<()> {
            let _ = key;
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "remove is not supported by this destination backend"
            )
        }

        fn r#move(&self, from: &str, to: &str) -> Result<()> {
            let _ = (from, to);
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "move is not supported by this destination backend"
            )
        }

        fn abort_unfinished_uploads(&self, _owned: &dyn Fn(&str) -> bool) -> Result<usize> {
            Ok(0)
        }
    }

    /// One date column, one transaction spanning `days` days.
    fn one_commit_over_days(days: u32) -> (Vec<TypeMapping>, FakeStream) {
        let cols = vec![TypeMapping {
            column_name: "d".into(),
            source_native_type: "date".into(),
            rivet_type: crate::types::RivetType::Date,
            arrow_type: Some(DataType::Date32),
            fidelity: crate::types::TypeFidelity::Exact,
            nullable: true,
            warnings: vec![],
            delivery: crate::types::Delivery::Native,
            refusal: None,
            once_probed_as: None,
            number: None,
        }];
        let day = |n: u32| {
            let mut e = insert(i64::from(n));
            e.after = Some(vec![RivetValue::DateTime(
                chrono::NaiveDate::from_ymd_opt(2026, 1, n)
                    .unwrap()
                    .and_hms_opt(0, 0, 0)
                    .unwrap(),
            )]);
            e.image_names = Some(std::sync::Arc::from(vec!["d".to_string()]));
            e.committed = n == days;
            e
        };
        let stream = FakeStream {
            events: VecDeque::from((1..=days).map(day).collect::<Vec<_>>()),
            acked: Vec::new(),
        };
        (cols, stream)
    }

    /// The `d` column checksum of every parquet part under `dir`, re-read from disk.
    fn on_disk_d_checksums(dir: &std::path::Path) -> Vec<u64> {
        let mut out = Vec::new();
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.extension().is_some_and(|e| e == "parquet") {
                let reader =
                    parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
                        std::fs::File::open(&path).unwrap(),
                    )
                    .unwrap()
                    .build()
                    .unwrap();
                let mut sum = 0u64;
                for b in reader {
                    let b = b.unwrap();
                    let d = b.column(b.schema().index_of("d").unwrap());
                    sum =
                        sum.wrapping_add(crate::source::value_checksum::array_checksum(d.as_ref()));
                }
                out.push(sum);
            }
        }
        out
    }

    /// The manifest's recorded checksum for column `d`.
    fn manifest_d_checksum(m: &RunManifest) -> u64 {
        m.column_checksums
            .as_ref()
            .and_then(|c| c.iter().find(|c| c.name == "d"))
            .map(|c| c.checksum.parse().unwrap())
            .expect("manifest records a checksum for d")
    }

    /// Budget the sink's one output at one day per part.
    fn one_day_per_part(sc: &mut SinkConfig<'_>) {
        sc.outputs[0].partition = Some(crate::plan::rollover::PartitionRollover {
            column: "d".into(),
            granularity: crate::config::load::Granularity::Day,
            cap: 1,
        });
    }

    /// A table whose flush is cut into slices records the slice that landed before a later slice's upload failed.
    #[test]
    fn a_failed_slice_upload_still_records_the_tables_earlier_durable_slice() {
        let dir = tempfile::tempdir().unwrap();
        let dest = NthPartFailingDest {
            inner: local_dest(&dir),
            ok: 1,
            seen: Default::default(),
        };
        let (cols, mut stream) = one_commit_over_days(2);
        let state = crate::state::StateStore::open_in_memory().expect("in-memory state");
        let mut sc = SinkConfig {
            state: Some(&state),
            ..cfg(&dest, &cols, FormatType::Parquet, 100)
        };
        one_day_per_part(&mut sc);
        let (m, r) = run_to_files(&mut stream, sc);
        assert!(r.is_err(), "the failed slice is the roll's outcome");
        assert!(
            stream.acked.is_empty(),
            "nothing is acked past a lost slice"
        );
        let disk = on_disk_d_checksums(dir.path());
        assert_eq!(
            disk.len(),
            1,
            "fixture is inert — one slice must have landed"
        );
        assert_eq!(
            m[0].parts.len(),
            1,
            "the durable slice is missing from the manifest"
        );
        assert_eq!(m[0].parts[0].rows, 1);
        assert_eq!(
            manifest_d_checksum(&m[0]),
            disk[0],
            "the checksum must cover the durable slice alone, not the whole batch"
        );
        let logged = state
            .parts()
            .list_files_for_run("r")
            .expect("read file_log");
        assert_eq!(
            logged.len(),
            1,
            "the durable slice never reached the ledger: {logged:?}"
        );
    }

    /// Per-slice checksums add up to the checksum of every part that landed.
    #[test]
    fn every_slice_of_a_flush_contributes_its_own_checksum() {
        let dir = tempfile::tempdir().unwrap();
        let dest = local_dest(&dir);
        let (cols, mut stream) = one_commit_over_days(3);
        let mut sc = cfg(dest.as_ref(), &cols, FormatType::Parquet, 100);
        one_day_per_part(&mut sc);
        let (m, r) = run_to_files(&mut stream, sc);
        r.unwrap();
        let disk = on_disk_d_checksums(dir.path());
        assert_eq!(disk.len(), 3, "fixture is inert — three days, three parts");
        assert_eq!(
            manifest_d_checksum(&m[0]),
            disk.iter().fold(0u64, |a, s| a.wrapping_add(*s))
        );
    }

    /// A failed TERMINAL manifest write is the run's OUTCOME — never a success with a stale manifest.
    #[test]
    fn a_failed_terminal_manifest_write_fails_the_run_and_writes_no_success() {
        let d = tempfile::tempdir().unwrap();
        let dest = ManifestFailingDest {
            inner: local_dest(&d),
            marker_through: Default::default(),
        };
        let cols = int_col();
        let mut e1 = insert(1);
        e1.committed = true;
        let mut stream = FakeStream {
            events: vec![e1].into(),
            acked: Vec::new(),
        };
        let (m, r) = run_to_files(&mut stream, cfg(&dest, &cols, FormatType::Parquet, 100));
        assert!(
            r.is_err(),
            "the terminal write failed — reporting Ok would let metrics and the \
             journal record a success no completion marker supports"
        );
        assert!(
            !m.is_empty(),
            "the manifests are still RETURNED — discarding them on a write error \
             would throw away the record of what IS durable"
        );
        assert!(
            !d.path().join("_SUCCESS").exists(),
            "no _SUCCESS may exist for a run whose terminal write failed"
        );
        let parts: Vec<_> = std::fs::read_dir(d.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().ends_with(".parquet"))
            .collect();
        assert_eq!(parts.len(), 1, "the flushed part must survive");
    }

    /// The cross-part checksum fold is SUM, recorded with the Sum render stamp.
    #[test]
    fn the_cross_part_checksum_fold_survives_two_equal_parts() {
        let d = tempfile::tempdir().unwrap();
        let dest = local_dest(&d);
        let cols = int_col();
        let mut e1 = insert(7);
        e1.committed = true;
        let mut e2 = insert(7);
        e2.committed = true;
        let mut stream = FakeStream {
            events: vec![e1, e2].into(),
            acked: Vec::new(),
        };
        let (m, r) = run_to_files(
            &mut stream,
            cfg(dest.as_ref(), &cols, FormatType::Parquet, 1),
        );
        r.unwrap();
        let manifest = m.into_iter().next().expect("one table");
        assert!(
            manifest.parts.len() >= 2,
            "the fixture is inert below TWO parts — every fold operator is \
             identical on one"
        );
        let sums = manifest
            .column_checksums
            .as_ref()
            .expect("the sink records Form B checksums");
        let v: u64 = sums
            .iter()
            .find(|c| c.name == "v")
            .map(|c| c.checksum.parse().expect("a numeric checksum"))
            .expect("the data column is summed");
        assert_ne!(
            v, 0,
            "two equal parts must NOT cancel — zero here is the annihilating XOR \
             fold back from the dead"
        );
        assert_eq!(
            manifest.checksum_render.as_deref(),
            Some(crate::source::value_checksum::CHECKSUM_RENDER_ID),
            "without the render stamp, validate's re-read falls back to the v1 \
             XOR fold and false-reports healthy multi-part prefixes corrupt"
        );
    }

    /// `read_bytes` counts PAYLOAD, produced by the real producer — not resident.
    #[test]
    fn read_bytes_counts_payload_not_resident() {
        let d = tempfile::tempdir().unwrap();
        let dest = local_dest(&d);
        let cols = int_col();
        let events: Vec<ChangeEvent> = (1..=4).map(insert).collect();
        let payload: u64 = events
            .iter()
            .map(|e| u64::try_from(e.payload_bytes()).unwrap())
            .sum();
        let resident: u64 = events
            .iter()
            .map(|e| u64::try_from(e.estimated_bytes()).unwrap())
            .sum();
        assert!(
            resident > payload * 2,
            "the fixture is inert unless the two units DIFFER visibly — if they \
             converge, this test can no longer tell which one the sink counted"
        );

        let mut stream = FakeStream {
            events: events.into(),
            acked: Vec::new(),
        };
        let config = cfg(dest.as_ref(), &cols, FormatType::Parquet, 100);
        let counter = std::sync::Arc::clone(&config.read_bytes);
        let (_m, r) = run_to_files(&mut stream, config);
        r.unwrap();
        assert_eq!(
            counter.load(std::sync::atomic::Ordering::Relaxed),
            payload,
            "bytes_read must be the DECODED payload — the number comparable with \
             the batch path — never the resident bookkeeping cost"
        );
    }

    /// `max_events` must be a SOFT cap that lands on a commit boundary.
    #[test]
    fn max_events_fires_at_a_commit_boundary_on_an_uncaptured_table() {
        let dir = tempfile::tempdir().unwrap();
        let dest = local_dest(&dir);
        let cols = int_col();
        let ckpt = dir.path().join("ckpt");

        let mut events: VecDeque<ChangeEvent> = (1..=3)
            .map(|id| ChangeEvent {
                committed: false,
                ..insert(id)
            })
            .collect();
        events.push_back(ChangeEvent {
            table: "other".into(),
            ..insert(4)
        });
        events.push_back(ChangeEvent {
            committed: false,
            ..insert(5)
        });
        events.push_back(insert(6));
        let mut stream = FakeStream {
            events,
            acked: Vec::new(),
        };

        let mut c = cfg(dest.as_ref(), &cols, FormatType::Parquet, 100);
        c.max_events = Some(3);
        c.checkpoint = Some(ckpt);
        let manifests = {
            let (mm, r) = run_to_files(&mut stream, c);
            r.expect("run");
            mm
        };

        let rows: i64 = manifests.iter().map(|m| m.row_count).sum();
        assert_eq!(
            rows, 3,
            "the cap must fire at the uncaptured-table boundary after 3 routed \
             events — capturing tx2 means the cap is dead on this stream shape"
        );
    }

    #[test]
    fn max_events_stops_at_a_commit_boundary_never_inside_a_transaction() {
        let dir = tempfile::tempdir().unwrap();
        let dest = local_dest(&dir);
        let cols = int_col();
        let ckpt = dir.path().join("ckpt");

        let mut events: VecDeque<ChangeEvent> = (1..=4)
            .map(|id| ChangeEvent {
                committed: false,
                ..insert(id)
            })
            .collect();
        events.push_back(insert(5));
        let mut stream = FakeStream {
            events,
            acked: Vec::new(),
        };

        let mut c = cfg(dest.as_ref(), &cols, FormatType::Parquet, 100);
        c.max_events = Some(3);
        c.checkpoint = Some(ckpt.clone());
        let manifests = {
            let (mm, r) = run_to_files(&mut stream, c);
            r.expect("run");
            mm
        };

        let rows: i64 = manifests.iter().map(|m| m.row_count).sum();
        assert_eq!(
            rows, 5,
            "the cap must include the whole transaction, not cut it at 3"
        );
        assert_eq!(
            stream.acked.len(),
            1,
            "the commit boundary must be acked exactly once"
        );
        assert!(
            ckpt.exists(),
            "the checkpoint must be written — without it every later run re-reads \
             and re-writes this same transaction forever"
        );
    }

    #[test]
    fn a_transaction_is_never_split_across_parts() {
        let dir = tempfile::tempdir().unwrap();
        let dest = local_dest(&dir);
        let cols = int_col();
        let mut events: VecDeque<ChangeEvent> = (1..=4)
            .map(|id| ChangeEvent {
                committed: false,
                ..insert(id)
            })
            .collect();
        events.push_back(insert(5));
        let mut stream = FakeStream {
            events,
            acked: Vec::new(),
        };
        let manifest = &{
            let (m, r) = run_to_files(
                &mut stream,
                cfg(dest.as_ref(), &cols, FormatType::Parquet, 2),
            );
            r.unwrap();
            m
        }[0];
        assert_eq!(
            manifest.part_count, 1,
            "the 5-row transaction must not split at rollover=2"
        );
        assert_eq!(manifest.row_count, 5);
        assert_eq!(
            stream.acked.len(),
            1,
            "one ack, at the single commit boundary"
        );
    }

    #[test]
    fn delete_carries_the_before_image_not_an_empty_after() {
        let dir = tempfile::tempdir().unwrap();
        let dest = local_dest(&dir);
        let cols = int_col();
        let del = ChangeEvent {
            op: ChangeOp::Delete,
            before: Some(vec![RivetValue::Int(7)]),
            after: None,
            ..insert(0)
        };
        let mut stream = FakeStream {
            events: VecDeque::from(vec![del]),
            acked: Vec::new(),
        };
        {
            let (m, r) = run_to_files(&mut stream, cfg(dest.as_ref(), &cols, FormatType::Csv, 10));
            r.unwrap();
            m
        };
        let csv = std::fs::read_to_string(dir.path().join("cdc-r-000000.csv")).unwrap();
        assert!(csv.contains("delete"), "row marked __op=delete:\n{csv}");
        assert!(
            csv.lines().any(|l| l.contains("delete") && l.contains('7')),
            "the delete row carries the before-image key 7, not an empty after:\n{csv}"
        );
    }

    #[test]
    fn csv_output_has_a_header_and_one_row_per_change() {
        let dir = tempfile::tempdir().unwrap();
        let dest = local_dest(&dir);
        let cols = int_col();
        let mut stream = FakeStream {
            events: VecDeque::from(vec![insert(10), insert(20)]),
            acked: Vec::new(),
        };
        let manifest = &{
            let (m, r) = run_to_files(&mut stream, cfg(dest.as_ref(), &cols, FormatType::Csv, 10));
            r.unwrap();
            m
        }[0];
        assert_eq!(manifest.row_count, 2);
        let csv = std::fs::read_to_string(dir.path().join("cdc-r-000000.csv")).unwrap();
        let lines: Vec<&str> = csv.lines().collect();
        assert_eq!(lines.len(), 3, "header + 2 data rows:\n{csv}");
        assert!(
            lines[0].contains("__op") && lines[0].contains('v'),
            "header carries the meta + source columns: {}",
            lines[0]
        );
    }

    #[test]
    fn empty_stream_writes_a_zero_row_manifest_and_success() {
        let dir = tempfile::tempdir().unwrap();
        let dest = local_dest(&dir);
        let cols = int_col();
        let mut stream = FakeStream {
            events: VecDeque::new(),
            acked: Vec::new(),
        };
        let manifest = &{
            let (m, r) = run_to_files(
                &mut stream,
                cfg(dest.as_ref(), &cols, FormatType::Parquet, 10),
            );
            r.unwrap();
            m
        }[0];
        assert_eq!(manifest.row_count, 0);
        assert_eq!(manifest.part_count, 0);
        assert!(
            dir.path().join("_SUCCESS").exists(),
            "a clean no-change run still marks _SUCCESS"
        );
    }

    #[test]
    fn table_filter_drops_changes_for_other_tables() {
        let dir = tempfile::tempdir().unwrap();
        let dest = local_dest(&dir);
        let cols = int_col();
        let ev = |id: i64, table: &str| ChangeEvent {
            table: table.into(),
            ..insert(id)
        };
        let mut stream = FakeStream {
            events: VecDeque::from(vec![ev(1, "t"), ev(2, "other"), ev(3, "t")]),
            acked: Vec::new(),
        };
        let c = cfg(dest.as_ref(), &cols, FormatType::Parquet, 10);
        let manifest = &{
            let (m, r) = run_to_files(&mut stream, c);
            r.unwrap();
            m
        }[0];
        assert_eq!(
            manifest.row_count, 2,
            "only the two 't' changes are kept; 'other' is filtered out"
        );
    }

    fn ev_for(id: i64, table: &str, committed: bool) -> ChangeEvent {
        ChangeEvent {
            table: table.into(),
            committed,
            ..insert(id)
        }
    }

    fn two_outputs<'a>(
        dest_a: &'a dyn crate::destination::Destination,
        dest_b: &'a dyn crate::destination::Destination,
        cols: &[TypeMapping],
        format: FormatType,
        rollover: usize,
    ) -> SinkConfig<'a> {
        SinkConfig {
            export_name: "t".into(),
            outputs: vec![
                TableOutput {
                    table: "a".into(),
                    columns: cols.to_vec(),
                    dest: dest_a,
                    dest_uri: "a".into(),
                    row_hash: crate::config::RowHash::All(false),
                    partition: None,
                    partition_guard: None,
                    key: Vec::new(),
                    overridden: Default::default(),
                    fills: Fills::default(),
                },
                TableOutput {
                    table: "b".into(),
                    columns: cols.to_vec(),
                    dest: dest_b,
                    dest_uri: "b".into(),
                    row_hash: crate::config::RowHash::All(false),
                    partition: None,
                    partition_guard: None,
                    key: Vec::new(),
                    overridden: Default::default(),
                    fills: Fills::default(),
                },
            ],
            engine: crate::config::SourceType::Mysql,
            cells: &FIXED,
            format,
            checkpoint: None,
            max_events: None,
            rollover,
            rollover_memory_bytes: None,
            started_at: "2026-06-23T00:00:00Z".into(),
            run_id: "r".into(),
            state: None,
            read_bytes: Default::default(),
            reschema: None,
            columns_settled: true,
            hold: Hold::FREE,
        }
    }

    #[test]
    fn multi_table_stream_routes_to_per_table_outputs_with_own_manifests() {
        let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (dest_a, dest_b) = (local_dest(&da), local_dest(&db));
        let cols = int_col();
        let mut stream = FakeStream {
            events: VecDeque::from(vec![
                ev_for(1, "a", true),
                ev_for(2, "b", true),
                ev_for(3, "a", true),
            ]),
            acked: Vec::new(),
        };
        let manifests = {
            let (m, r) = run_to_files(
                &mut stream,
                two_outputs(
                    dest_a.as_ref(),
                    dest_b.as_ref(),
                    &cols,
                    FormatType::Csv,
                    100,
                ),
            );
            r.unwrap();
            m
        };

        assert_eq!(manifests.len(), 2, "one manifest per table");
        assert_eq!(manifests[0].export_name, "a");
        assert_eq!(manifests[0].export_family, "t");
        assert_eq!(manifests[1].export_family, "t");
        assert_eq!(manifests[0].row_count, 2);
        assert_eq!(manifests[1].export_name, "b");
        assert_eq!(manifests[1].row_count, 1);
        assert!(da.path().join("_SUCCESS").exists());
        assert!(db.path().join("_SUCCESS").exists());
        assert_eq!(
            stream.acked.len(),
            1,
            "one final roll ⇒ one ack for the whole stream"
        );
    }

    #[test]
    fn multi_table_roll_flushes_every_table_before_the_single_ack() {
        let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (dest_a, dest_b) = (local_dest(&da), local_dest(&db));
        let cols = int_col();
        let mut stream = FakeStream {
            events: VecDeque::from(vec![
                ev_for(1, "a", false),
                ev_for(2, "b", false),
                ev_for(3, "a", true),
            ]),
            acked: Vec::new(),
        };
        let manifests = {
            let (m, r) = run_to_files(
                &mut stream,
                two_outputs(dest_a.as_ref(), dest_b.as_ref(), &cols, FormatType::Csv, 3),
            );
            r.unwrap();
            m
        };

        assert_eq!(manifests[0].row_count, 2, "table a: both rows in its part");
        assert_eq!(
            manifests[1].row_count, 1,
            "table b: flushed at the same roll"
        );
        assert_eq!(stream.acked.len(), 1, "exactly one ack for the roll");
        assert_eq!(
            stream.acked[0].0.get("lsn").and_then(|v| v.as_str()),
            Some(format!("{:08X}", 3).as_str()),
            "acked at the commit boundary"
        );
    }

    #[test]
    fn multi_table_trailing_uncommitted_tail_is_flushed_but_not_acked_past() {
        let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (dest_a, dest_b) = (local_dest(&da), local_dest(&db));
        let cols = int_col();
        let mut stream = FakeStream {
            events: VecDeque::from(vec![ev_for(1, "a", true), ev_for(2, "b", false)]),
            acked: Vec::new(),
        };
        let manifests = {
            let (m, r) = run_to_files(
                &mut stream,
                two_outputs(
                    dest_a.as_ref(),
                    dest_b.as_ref(),
                    &cols,
                    FormatType::Csv,
                    100,
                ),
            );
            r.unwrap();
            m
        };

        assert_eq!(manifests[0].row_count, 1);
        assert_eq!(manifests[1].row_count, 1, "the tail is still made durable");
        assert_eq!(stream.acked.len(), 1);
        assert_eq!(
            stream.acked[0].0.get("lsn").and_then(|v| v.as_str()),
            Some(format!("{:08X}", 1).as_str()),
            "ack stays at the last commit boundary, not the uncommitted tail"
        );
    }

    /// A destination whose every write fails — to drive the *failure* branch of the durable sequence, which the other sink tests (all happy-path) never reach.
    struct FailingDestination;
    impl crate::destination::Destination for FailingDestination {
        fn write(
            &self,
            _local: &std::path::Path,
            _key: &str,
        ) -> Result<crate::destination::WriteOutcome> {
            Err(test_anyhow!("injected destination write failure"))
        }
        fn capabilities(&self) -> crate::destination::DestinationCapabilities {
            crate::destination::DestinationCapabilities {
                commit_protocol: crate::destination::WriteCommitProtocol::Atomic,
                idempotent_overwrite: true,
                retry_safe: true,
                partial_write_risk: false,
            }
        }

        fn list_prefix(&self, prefix: &str) -> Result<Vec<crate::destination::ObjectMeta>> {
            let _ = prefix;
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "list_prefix is not supported by this destination backend"
            )
        }

        fn read(&self, key: &str) -> Result<Vec<u8>> {
            let _ = key;
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "read is not supported by this destination backend"
            )
        }

        fn head(&self, key: &str) -> Result<Option<crate::destination::ObjectMeta>> {
            let _ = key;
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "head is not supported by this destination backend"
            )
        }

        fn remove(&self, key: &str) -> Result<()> {
            let _ = key;
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "remove is not supported by this destination backend"
            )
        }

        fn r#move(&self, from: &str, to: &str) -> Result<()> {
            let _ = (from, to);
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "move is not supported by this destination backend"
            )
        }

        fn abort_unfinished_uploads(&self, _owned: &dyn Fn(&str) -> bool) -> Result<usize> {
            Ok(0)
        }
    }

    /// A change naming a column the run's schema lacks closes the part under the old schema and continues in a new one with the column re-resolved, its value kept.
    #[test]
    fn a_column_added_while_the_run_is_open_continues_in_a_new_part_with_its_values() {
        use arrow::array::{Array, StringArray};
        let with_c = |id: i64, c: &str| {
            let mut e = insert(id);
            e.after = Some(vec![
                RivetValue::Int(id),
                RivetValue::Bytes(c.as_bytes().to_vec()),
            ]);
            e.image_names = Some(std::sync::Arc::from(vec!["v".to_string(), "c".to_string()]));
            e
        };
        let mut grown = int_col();
        grown.push(TypeMapping {
            column_name: "c".into(),
            source_native_type: "varchar".into(),
            rivet_type: crate::types::RivetType::String,
            arrow_type: Some(DataType::Utf8),
            ..int_col().remove(0)
        });
        let events = || VecDeque::from(vec![insert(1), with_c(2, "two"), with_c(3, "three")]);

        let dir = tempfile::tempdir().unwrap();
        let dest = local_dest(&dir);
        let cols = int_col();
        let mut stream = FakeStream {
            events: events(),
            acked: Vec::new(),
        };
        let asked = std::rc::Rc::new(std::cell::Cell::new(0));
        let mut config = cfg(dest.as_ref(), &cols, FormatType::Parquet, 100);
        let (fresh, counter) = (grown.clone(), std::rc::Rc::clone(&asked));
        config.reschema = Some(Box::new(move |table: &str| {
            assert_eq!(table, "t");
            counter.set(counter.get() + 1);
            Ok((fresh.clone(), Fills::default()))
        }));
        let (manifests, r) = run_to_files(&mut stream, config);
        r.unwrap();
        assert_eq!(asked.get(), 1, "asked once, when the column first appears");
        assert_eq!((manifests[0].part_count, manifests[0].row_count), (2, 3));
        let mut files: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().is_some_and(|e| e == "parquet"))
            .collect();
        files.sort();
        let schemas_and_c: Vec<(bool, Vec<String>)> = files
            .iter()
            .map(|path| {
                let b = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
                    std::fs::File::open(path).unwrap(),
                )
                .unwrap()
                .build()
                .unwrap()
                .next()
                .unwrap()
                .unwrap();
                match b.schema().index_of("c") {
                    Ok(i) => {
                        let c = b
                            .column(i)
                            .as_any()
                            .downcast_ref::<StringArray>()
                            .unwrap()
                            .clone();
                        (true, (0..c.len()).map(|r| c.value(r).to_string()).collect())
                    }
                    Err(_) => (false, Vec::new()),
                }
            })
            .collect();
        assert_eq!(
            schemas_and_c,
            vec![(false, vec![]), (true, vec!["two".into(), "three".into()])]
        );

        let dir = tempfile::tempdir().unwrap();
        let dest = local_dest(&dir);
        let mut stream = FakeStream {
            events: events(),
            acked: Vec::new(),
        };
        let (manifests, r) = run_to_files(
            &mut stream,
            cfg(dest.as_ref(), &cols, FormatType::Parquet, 100),
        );
        let err = r.expect_err("no re-resolve: a stop, not a dropped value");
        crate::error::assert_coded(&err, "RIVET_INTERNAL_SOURCE_INVARIANT", 6);
        assert!(format!("{err:#}").contains("gained column(s) c"), "{err:#}");
        assert_eq!(
            (manifests[0].row_count, stream.acked.len()),
            (0, 0),
            "nothing is acknowledged past the change the run could not place"
        );
    }

    /// A stream that fails once its events are spent: the run stopped right after what it read.
    struct StopStream(FakeStream);
    impl ChangeStream for StopStream {
        fn engine(&self) -> SourceType {
            SourceType::Postgres
        }

        fn columns_read(&mut self, _configured: &str, _columns: &[crate::types::TypeMapping]) {}

        fn into_source(self: Box<Self>) -> Option<Box<dyn crate::source::Source>> {
            None
        }
        fn waiting(&mut self) -> Option<&mut dyn crate::source::cdc::Waiting> {
            None
        }
        fn next_change(&mut self) -> Option<Result<ChangeEvent>> {
            self.0
                .next_change()
                .or_else(|| Some(Err(test_anyhow!("stopped"))))
        }
        fn ack(&mut self, position: &Position) -> Result<()> {
            self.0.ack(position)
        }

        fn row_image(&mut self, _tables: &[String]) -> Result<crate::source::cdc::RowImage> {
            Ok(crate::source::cdc::RowImage::Whole)
        }

        fn retention_warnings(&mut self) -> Vec<String> {
            Vec::new()
        }

        fn opened_keys(&self) -> &crate::source::cdc::OpenedKeys {
            &crate::source::cdc::OpenedKeys::NOT_READ
        }

        fn resolved_identity(&self, _configured: &str) -> Option<(String, String)> {
            None
        }

        fn readable_columns(
            &self,
            _configured: &str,
        ) -> Option<crate::source::cdc::ReadableColumns> {
            None
        }

        fn drained_frontier(&self) -> Option<Position> {
            None
        }

        fn checkpoint_of(&self, position: &Position) -> Position {
            position.clone()
        }
    }

    /// The renames of a run follow one another, each told how many of the run's parts were written before it.
    #[test]
    fn renames_seen_in_an_open_run_keep_their_place_among_its_parts() {
        let named = |from: &str, to: &str| {
            let rename = ColumnRename {
                from: from.into(),
                to: to.into(),
                parts_before: None,
            };
            Fills::default().under_new_names(vec![rename])
        };
        let first = named("a", "b").after(Fills::default(), 0);
        let both = named("b", "c").after(first, 2);
        let told: Vec<_> = both
            .renamed
            .iter()
            .map(|r| (r.from.as_str(), r.to.as_str(), r.parts_before))
            .collect();
        assert_eq!(told, [("a", "b", None), ("b", "c", Some(2))]);
    }

    /// The fill of `c`, whose earlier rows hold `old`.
    fn c_was_old() -> Fills {
        let held = vec![("c".to_string(), RivetValue::Bytes(b"old".to_vec()))];
        Fills::of(&grown_columns(), held, &FIXED, &Default::default()).unwrap()
    }

    /// An image logged before a filled column was there gets the value, and so does its before-image; one with the column keeps its own, NULL too; the manifest states the value.
    #[test]
    fn an_image_older_than_a_filled_column_holds_the_value() {
        let dir = tempfile::tempdir().unwrap();
        let dest = local_dest(&dir);
        let grown = grown_columns();
        let mut update = insert(2);
        update.op = ChangeOp::Update;
        update.before = Some(vec![RivetValue::Int(1)]);
        let mut delete = insert(5);
        delete.op = ChangeOp::Delete;
        delete.before = delete.after.take();
        let mut null = insert_with_c(4, true);
        null.after = Some(vec![RivetValue::Int(4), RivetValue::Null]);
        let events = vec![insert(1), update, insert_with_c(3, true), null, delete];
        let mut stream = FakeStream {
            events: events.into(),
            acked: Vec::new(),
        };
        let mut config = cfg(dest.as_ref(), &grown, FormatType::Csv, 100);
        config.outputs[0].fills = c_was_old();
        let (manifests, r) = run_to_files(&mut stream, config);
        r.unwrap();
        let stated = manifests[0].filled_columns.as_ref().unwrap();
        assert_eq!(stated.len(), 1);
        assert_eq!(
            (stated[0].column.as_str(), &stated[0].value),
            ("c", &crate::types::FillValue::Text("old".into()))
        );
        let part = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| p.extension().is_some_and(|e| e == "csv"))
            .unwrap();
        let text = std::fs::read_to_string(part).unwrap();
        let cells: Vec<&str> = text
            .lines()
            .skip(1)
            .map(|l| l.rsplit(',').next().unwrap())
            .collect();
        assert_eq!(cells, ["old", "old", "x", "", ""], "{text}");
    }

    /// Images that lack different columns each get their own, under their own names.
    #[test]
    fn images_that_lack_different_filled_columns_each_get_theirs() {
        let dir = tempfile::tempdir().unwrap();
        let dest = local_dest(&dir);
        let mut grown = grown_columns();
        let mut d = grown_columns().remove(1);
        d.column_name = "d".into();
        grown.push(d);
        let held = |c: &str, v: &str| (c.to_string(), RivetValue::Bytes(v.as_bytes().to_vec()));
        let held = vec![held("c", "old c"), held("d", "old d")];
        let mut with_d = insert_with_c(2, true);
        with_d.image_names = Some(std::sync::Arc::from(vec!["v".to_string(), "d".to_string()]));
        let mut stream = FakeStream {
            events: vec![insert(1), with_d, insert(3)].into(),
            acked: Vec::new(),
        };
        let mut config = cfg(dest.as_ref(), &grown, FormatType::Csv, 100);
        config.outputs[0].fills = Fills::of(&grown, held, &FIXED, &Default::default()).unwrap();
        let (_, r) = run_to_files(&mut stream, config);
        r.unwrap();
        let text: String = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().is_some_and(|e| e == "csv"))
            .map(|p| std::fs::read_to_string(p).unwrap())
            .collect();
        assert_eq!(text.matches(",old c,old d").count(), 2, "{text}");
        assert_eq!(text.matches(",old c,x").count(), 1, "{text}");
    }

    /// A column that appears while a run is open brings its fill: a later image without it gets the value.
    #[test]
    fn a_column_settled_while_a_run_is_open_fills_the_images_after_it() {
        let dir = tempfile::tempdir().unwrap();
        let (dest, cols) = (local_dest(&dir), int_col());
        let mut stream = FakeStream {
            events: vec![insert(1), insert_with_c(2, true), insert(3)].into(),
            acked: Vec::new(),
        };
        let mut config = cfg(dest.as_ref(), &cols, FormatType::Csv, 100);
        config.reschema = Some(Box::new(|_: &str| Ok((grown_columns(), c_was_old()))));
        let (manifests, r) = run_to_files(&mut stream, config);
        r.unwrap();
        assert!(manifests[0].filled_columns.is_some());
        let held: String = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().is_some_and(|e| e == "csv"))
            .map(|p| std::fs::read_to_string(p).unwrap())
            .collect();
        assert_eq!(held.matches(",old").count(), 1, "{held}");
    }

    /// An insert of `id` carrying the column `c`, which the run's schema lacks.
    fn insert_with_c(id: i64, committed: bool) -> ChangeEvent {
        let mut e = insert(id);
        e.committed = committed;
        e.after = Some(vec![RivetValue::Int(id), RivetValue::Bytes(b"x".to_vec())]);
        e.image_names = Some(std::sync::Arc::from(vec!["v".to_string(), "c".to_string()]));
        e
    }

    fn grown_columns() -> Vec<TypeMapping> {
        let mut grown = int_col();
        grown.push(TypeMapping {
            column_name: "c".into(),
            source_native_type: "varchar".into(),
            rivet_type: crate::types::RivetType::String,
            arrow_type: Some(DataType::Utf8),
            ..int_col().remove(0)
        });
        grown
    }

    /// One run over `events` that re-reads the catalog when `c` appears, then ends by `stop` (`Err` after the last event) or cleanly.
    fn reschema_run(
        events: Vec<ChangeEvent>,
        rollover: usize,
        stop: bool,
    ) -> (Vec<i64>, Vec<i64>, Option<String>, Vec<String>) {
        let (dir, ck_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (dest, cols, ck) = (local_dest(&dir), int_col(), ck_dir.path().join("ck.json"));
        let source: Vec<i64> = events
            .iter()
            .map(|e| match &e.after.as_ref().unwrap()[0] {
                RivetValue::Int(i) => *i,
                other @ (RivetValue::Null
                | RivetValue::Bool(_)
                | RivetValue::UInt(_)
                | RivetValue::Float(_)
                | RivetValue::DateTime(_)
                | RivetValue::TimeMicros(_)
                | RivetValue::TimeNanos(_)
                | RivetValue::Bytes(_)
                | RivetValue::Array(_)) => panic!("{other:?}"),
            })
            .collect();
        let mut config = cfg(dest.as_ref(), &cols, FormatType::Parquet, rollover);
        config.checkpoint = Some(ck.clone());
        let grown = grown_columns();
        config.reschema = Some(Box::new(move |_: &str| {
            Ok((grown.clone(), Fills::default()))
        }));
        let fake = FakeStream {
            events: events.into(),
            acked: Vec::new(),
        };
        let (acked, result) = if stop {
            let mut s = StopStream(fake);
            let (_, r) = run_to_files(&mut s, config);
            (s.0.acked, r)
        } else {
            let mut s = fake;
            let (_, r) = run_to_files(&mut s, config);
            (s.acked, r)
        };
        assert_eq!(result.is_err(), stop, "{result:?}");
        let lsn = |p: &Position| p.0.get("lsn").and_then(|v| v.as_str()).unwrap().to_string();
        let mut delivered: Vec<i64> = part_rows(dir.path()).into_iter().map(|r| r.1).collect();
        delivered.sort_unstable();
        (
            source,
            delivered,
            Position::load(&ck).unwrap().map(|p| lsn(&p)),
            acked.iter().map(lsn).collect(),
        )
    }

    /// The roll a new column forces closes what is buffered.
    #[test]
    fn a_roll_for_an_added_column_never_checkpoints_the_event_that_caused_it() {
        let shapes: Vec<(&str, Vec<ChangeEvent>)> = vec![
            (
                "trigger after a buffered commit",
                vec![insert(1), insert_with_c(2, true)],
            ),
            ("trigger is the first event", vec![insert_with_c(1, true)]),
            (
                "trigger after two commits",
                vec![insert(1), insert(2), insert_with_c(3, true)],
            ),
        ];
        for (shape, events) in shapes {
            for rollover in [100, 1] {
                let (source, delivered, ck, acked) = reschema_run(events.clone(), rollover, true);
                for id in source.iter().filter(|id| !delivered.contains(id)) {
                    let at = format!("{id:08X}");
                    assert!(
                        ck.as_ref().is_none_or(|c| *c < at) && acked.iter().all(|a| *a < at),
                        "{shape} (rollover {rollover}): row {id} is in no part but the checkpoint \
                         {ck:?} / acks {acked:?} are at or past it"
                    );
                }
            }
        }
    }

    /// What the column-added roll did right before stays.
    #[test]
    fn a_roll_for_an_added_column_leaves_a_clean_run_and_a_mid_transaction_trigger_as_they_were() {
        let (source, delivered, ck, acked) = reschema_run(
            vec![insert(1), insert_with_c(2, false), insert_with_c(3, true)],
            100,
            false,
        );
        assert_eq!((source, delivered), (vec![1, 2, 3], vec![1, 2, 3]));
        assert_eq!(ck.as_deref(), Some("00000003"));
        assert_eq!(acked, vec!["00000001", "00000003"]);

        let (_, delivered, ck, acked) = reschema_run(
            vec![insert(1), insert_with_c(2, true), insert_with_c(3, true)],
            100,
            false,
        );
        assert_eq!(delivered, vec![1, 2, 3]);
        assert_eq!(ck.as_deref(), Some("00000003"));
        assert_eq!(acked.last().map(String::as_str), Some("00000003"));
    }

    /// One run over `events` whose catalog reads `fresh`: its part count, its result and how often the catalog was asked.
    fn run_under_a_moved_catalog(
        events: Vec<ChangeEvent>,
        fresh: Vec<TypeMapping>,
        settled: bool,
    ) -> (u32, Result<()>, usize) {
        let dir = tempfile::tempdir().unwrap();
        let (dest, cols) = (local_dest(&dir), int_col());
        let asked = std::rc::Rc::new(std::cell::Cell::new(0));
        let counter = std::rc::Rc::clone(&asked);
        let mut config = cfg(dest.as_ref(), &cols, FormatType::Parquet, 100);
        config.columns_settled = settled;
        config.reschema = Some(Box::new(move |_: &str| {
            counter.set(counter.get() + 1);
            Ok((fresh.clone(), Fills::default()))
        }));
        let mut stream = FakeStream {
            events: events.into(),
            acked: Vec::new(),
        };
        let (manifests, r) = run_to_files(&mut stream, config);
        (manifests[0].part_count, r, asked.get())
    }

    /// A type the open run has not seen asks the catalog once; the parts split only when the catalog's type moved too.
    #[test]
    fn a_column_retyped_under_an_open_run_continues_in_a_new_part() {
        let typed = |id: i64, ty: &str| ChangeEvent {
            image_types: Some(vec![ty.to_string()].into()),
            ..insert(id)
        };
        let mut text = int_col();
        text[0].source_native_type = "text".into();
        text[0].rivet_type = crate::types::RivetType::String;
        text[0].arrow_type = Some(DataType::Utf8);
        let events = || vec![typed(1, "bigint"), typed(2, "text"), typed(3, "text")];
        let (parts, r, asked) = run_under_a_moved_catalog(events(), text, true);
        r.unwrap();
        assert_eq!(
            (parts, asked),
            (2, 1),
            "the old type's part, then the new one's"
        );
        let (parts, r, asked) = run_under_a_moved_catalog(events(), int_col(), true);
        r.unwrap();
        assert_eq!(
            (parts, asked),
            (1, 1),
            "the catalog holds the type the run has"
        );
        let (parts, r, asked) = run_under_a_moved_catalog(events(), int_col(), false);
        r.unwrap();
        assert_eq!(
            (parts, asked),
            (1, 2),
            "the first sight of a column asks too"
        );
        let (_, r, asked) = run_under_a_moved_catalog(vec![insert(1)], int_col(), false);
        r.unwrap();
        assert_eq!(asked, 0, "a stream that names no types never asks");
    }

    /// A column first seen under the types already known is still a first sight.
    #[test]
    fn a_new_name_under_the_same_types_moves_unless_the_columns_are_settled() {
        let named = |n: &str| ChangeEvent {
            image_names: Some(vec![n.to_string()].into()),
            image_types: Some(vec!["int".to_string()].into()),
            ..insert(1)
        };
        for settled in [true, false] {
            let mut written = WrittenTypes::default();
            assert_eq!(written.moved_by(&named("v"), settled), !settled);
            assert!(!written.moved_by(&named("v"), settled));
            assert_eq!(written.moved_by(&named("w"), settled), !settled);
        }
    }

    /// A change whose column was replaced stops the run by code; one whose column is only gone goes on.
    #[test]
    fn a_change_with_a_replaced_column_stops_the_run() {
        let mut now = int_col();
        now.push(TypeMapping {
            column_name: "z".into(),
            ..int_col().remove(0)
        });
        let (_, r, _) = run_under_a_moved_catalog(vec![insert_with_c(1, true)], now.clone(), true);
        r.expect("the run's own columns hold no `z` yet: `c` is only gone");
        let mut with_z = insert_with_c(2, true);
        with_z.image_names = Some(Arc::from(vec!["v".to_string(), "z".to_string()]));
        let (_, r, _) = run_under_a_moved_catalog(vec![with_z, insert_with_c(3, true)], now, true);
        let err = r.expect_err("`c` stands where the table has `z`");
        crate::error::assert_coded(&err, "RIVET_SOURCE_CDC_UNDECODABLE", 5);
    }

    /// Each run of rows under one table map has its own fix, found for every row of it.
    #[test]
    fn a_fix_holds_from_the_row_its_type_starts_at() {
        let rules = value::CellRules {
            fix: |e, _, _| {
                let bit = e.image_types.as_ref().is_some_and(|t| *t[0] == *"bit(8)");
                let fix: Box<dyn value::CellFix> = Box::new(TestFix::Told);
                bit.then_some(fix)
            },
            ..value::CellRules::AS_READ
        };
        let int: Arc<[String]> = vec!["int".to_string()].into();
        let bit: Arc<[String]> = vec!["bit(8)".to_string()].into();
        let at = |t: &Arc<[String]>| ChangeEvent {
            image_types: Some(Arc::clone(t)),
            ..insert(0)
        };
        let events = [at(&int), at(&int), at(&bit), at(&bit), insert(0)];
        let fixes = fixes_of(&events, &int_col().remove(0), &rules, &DataType::Int64);
        assert_eq!(
            fixes.iter().map(|(from, _)| *from).collect::<Vec<_>>(),
            [0, 2, 4]
        );
        let fixed: Vec<bool> = (0..5).map(|r| fix_of_row(&fixes, r).is_some()).collect();
        assert_eq!(fixed, [false, false, true, true, false]);
    }

    #[test]
    fn a_name_the_catalog_holds_is_a_new_column_and_one_it_lacks_is_gone() {
        let mut fresh = int_col();
        fresh[0].column_name = "c".into();
        let lacking = vec!["c".to_string(), "old".to_string()];
        assert_eq!(
            place_lacking(&lacking, Some(&fresh), 1, 2),
            Ok((vec!["c".to_string()], vec!["old".to_string()]))
        );
        assert_eq!(
            place_lacking(&lacking, Some(&int_col()), 1, 2),
            Ok((Vec::new(), lacking.clone())),
            "a catalog that names neither: both are gone"
        );
        assert_eq!(
            place_lacking(&lacking, None, 2, 2),
            Ok((Vec::new(), lacking.clone())),
            "no catalog, the same arity: names only"
        );
        assert_eq!(place_lacking(&lacking, None, 1, 2), Err(()));
    }

    #[test]
    fn a_name_the_table_no_longer_has_is_asked_of_the_catalog_once() {
        let with_b = |id: i64| {
            let mut e = insert(id);
            e.after = Some(vec![RivetValue::Int(id), RivetValue::Int(7)]);
            e.image_names = Some(std::sync::Arc::from(vec!["v".to_string(), "b".to_string()]));
            e
        };
        let dir = tempfile::tempdir().unwrap();
        let dest = local_dest(&dir);
        let cols = int_col();
        let mut stream = FakeStream {
            events: VecDeque::from(vec![with_b(1), with_b(2), with_b(3)]),
            acked: Vec::new(),
        };
        let asked = std::rc::Rc::new(std::cell::Cell::new(0));
        let mut config = cfg(dest.as_ref(), &cols, FormatType::Parquet, 100);
        let counter = std::rc::Rc::clone(&asked);
        config.reschema = Some(Box::new(move |_: &str| {
            counter.set(counter.get() + 1);
            Ok((int_col(), Fills::default()))
        }));
        let (manifests, r) = run_to_files(&mut stream, config);
        r.unwrap();
        assert_eq!(
            asked.get(),
            1,
            "the gone name is remembered, not asked again per change"
        );
        assert_eq!((manifests[0].part_count, manifests[0].row_count), (1, 3));
        let vs: Vec<i64> = part_rows(dir.path()).into_iter().map(|r| r.1).collect();
        assert_eq!(vs, vec![1, 2, 3]);
    }

    /// `(file, v, __op, __pos, __seq)` of every row of every parquet part under `dir`, in file order.
    fn part_rows(dir: &std::path::Path) -> Vec<(String, i64, String, String, i64)> {
        use arrow::array::{Int64Array, StringArray};
        let mut files: Vec<_> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().is_some_and(|e| e == "parquet"))
            .collect();
        files.sort();
        let mut rows = Vec::new();
        for path in files {
            let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
                std::fs::File::open(&path).unwrap(),
            )
            .unwrap()
            .build()
            .unwrap();
            for b in reader {
                let b = b.unwrap();
                let col = |n: &str| b.column(b.schema().index_of(n).unwrap()).clone();
                let (v, op, pos, seq) = (col("v"), col("__op"), col("__pos"), col("__seq"));
                let v = v.as_any().downcast_ref::<Int64Array>().unwrap();
                let op = op.as_any().downcast_ref::<StringArray>().unwrap();
                let pos = pos.as_any().downcast_ref::<StringArray>().unwrap();
                let seq = seq.as_any().downcast_ref::<Int64Array>().unwrap();
                for i in 0..b.num_rows() {
                    rows.push((
                        path.display().to_string(),
                        v.value(i),
                        op.value(i).into(),
                        pos.value(i).into(),
                        seq.value(i),
                    ));
                }
            }
        }
        rows
    }

    /// A key move is a delete then an insert at one position, the insert's `__seq` after, in one part.
    #[test]
    fn a_change_that_moves_its_key_is_written_as_a_delete_then_an_insert_in_one_part() {
        let out = tempfile::tempdir().unwrap();
        let cols = int_col();
        let update = |b: i64, a: i64| ChangeEvent {
            op: ChangeOp::Update,
            before: Some(vec![RivetValue::Int(b)]),
            ..insert(a)
        };
        let mut stream = FakeStream {
            events: VecDeque::from(vec![insert(1), update(1, 9), update(9, 9)]),
            acked: Vec::new(),
        };
        let dest = local_dest(&out);
        let mut c = cfg(dest.as_ref(), &cols, FormatType::Parquet, 1);
        c.outputs[0].key = vec!["v".into()];
        run_to_files(&mut stream, c)
            .1
            .expect("a key move is delivered");

        let rows = part_rows(out.path());
        let ops: Vec<(i64, &str)> = rows.iter().map(|r| (r.1, r.2.as_str())).collect();
        assert_eq!(
            ops,
            vec![(1, "insert"), (1, "delete"), (9, "insert"), (9, "update")],
            "1 -> 9 retracts 1 and inserts 9; 9 -> 9 keeps its key and stays an update"
        );
        let (del, ins) = (&rows[1], &rows[2]);
        assert!(
            del.0 == ins.0 && del.3 == ins.3 && ins.4 > del.4,
            "one part, one position, the insert after the delete: {rows:?}"
        );
    }

    /// An UPDATE that moves its row to another partition of a base-and-buffer table is written as a delete of the old row and an insert of the new one, the insert ordered after the delete.
    #[test]
    fn a_change_that_moves_its_partition_is_written_as_a_delete_then_an_insert() {
        let out = tempfile::tempdir().unwrap();
        let cols = int_col();
        let update = |b: i64, a: i64| ChangeEvent {
            op: ChangeOp::Update,
            before: Some(vec![RivetValue::Int(b)]),
            ..insert(a)
        };
        let mut stream = FakeStream {
            events: VecDeque::from(vec![insert(1), update(1, 9), update(9, 15)]),
            acked: Vec::new(),
        };
        let dest = local_dest(&out);
        let mut c = cfg(dest.as_ref(), &cols, FormatType::Parquet, 10);
        c.outputs[0].partition_guard = Some(sink::partition_guard::PartitionGuard {
            column: "v".into(),
            unit: sink::partition_guard::GuardUnit::Range {
                start: 0,
                end: 100,
                interval: 10,
            },
        });

        let res = run_to_files(&mut stream, c);
        res.1.expect("a partition move is delivered, not refused");

        let rows: Vec<(i64, String, String, i64)> = part_rows(out.path())
            .into_iter()
            .map(|(_, v, op, pos, seq)| (v, op, pos, seq))
            .collect();
        let ops: Vec<(i64, &str)> = rows.iter().map(|(v, op, _, _)| (*v, op.as_str())).collect();
        assert_eq!(
            ops,
            vec![(1, "insert"), (9, "update"), (9, "delete"), (15, "insert")],
            "1 -> 9 stays in its partition; 9 -> 15 is the old row deleted, the new one inserted"
        );
        let (del, ins) = (&rows[2], &rows[3]);
        assert!(
            del.2 == ins.2 && ins.3 > del.3,
            "same source position, the insert's __seq after the delete's so it wins the merge: {rows:?}"
        );
        assert!(
            !stream.acked.is_empty(),
            "the move's transaction is acked like any other"
        );
    }

    #[test]
    fn flush_failure_never_checkpoints_or_acks() {
        let dir = tempfile::tempdir().unwrap();
        let ckpt = dir.path().join("cdc.ckpt");
        let cols = int_col();
        let mut stream = FakeStream {
            events: VecDeque::from(vec![insert(1)]),
            acked: Vec::new(),
        };
        let dest = FailingDestination;
        let mut c = cfg(&dest, &cols, FormatType::Parquet, 10);
        c.checkpoint = Some(ckpt.clone());

        let res = run_to_files(&mut stream, c);

        assert!(
            res.1.is_err(),
            "a destination write failure must fail the run"
        );
        assert!(
            stream.acked.is_empty(),
            "the source must NOT be acked when the part never became durable"
        );
        assert!(
            !ckpt.exists(),
            "the checkpoint must NOT be persisted when the part never became durable"
        );
    }
}
