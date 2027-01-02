//! Canonical change-data-capture types + driver, shared across engines.

pub(crate) mod checkpoint_identity;
mod declared_text;
pub(crate) mod drain;
use crate::error::codes;
use crate::scalar::to_usize;
use anyhow::OrCode as _;
pub use declared_text::DeclaredText;
pub(crate) mod identity;
pub(crate) mod partition_guard;
/// The routing rule under the name the engines call it by; the file sink is `pipeline::cdc::sink`.
pub(crate) mod sink {
    pub(crate) use crate::source::cdc::identity::table_matches;
}
pub(crate) mod row_log;
pub(crate) mod sorted_log;
pub(crate) mod spill;
pub(crate) mod tx_buffer;
pub(crate) mod value;

use crate::config::capability::EngineCapabilities as _;
use std::collections::HashMap;
use std::path::{Path, PathBuf};

use serde_json::Value as Json;

use crate::config::SourceType;
use crate::error::Result;
use crate::source::catalog::{CapturedFacts, CapturedTable, ColumnMark};
use crate::sql::Statement;
use drain::{Drain, Read};
use value::RivetValue;

/// The cap a `RIVET_CDC_MAX_TX_*` override resolves to — the pure half of [`max_tx_rows`] and [`max_tx_bytes`].
pub(crate) fn tx_cap_from_env(raw: Option<&str>, default: usize) -> usize {
    raw.and_then(|s| s.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(default)
}

/// The refusal for a PARTIAL change image: `names` columns but `n` values.
pub fn partial_image_refusal(schema: &str, table: &str, n: usize, names: usize) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::SOURCE_CDC_PREREQUISITE,
        format!(
            "cdc: {schema}.{table}: a row image carries {n} value(s) under {names} column \
             name(s) — a PARTIAL image, which rivet cannot map without \
             fabricating the missing cells as NULL. On MySQL this is \
             `binlog_row_image` set to something other than FULL when the \
             change was WRITTEN (a session override counts, and the open-time \
             probe reads only the global). {}{}",
            seeded!(
                "partial-image-refusal-names-a-remedy-that-loops",
                "Set `binlog_row_image = FULL` and \
                 re-capture from before the affected DDL/DML; the changes are \
                 still in the binlog, so this is a delay rather than a loss.",
                "Setting `binlog_row_image = FULL` fixes only the \
                 changes written after it: this one stays in the binlog, and every run that \
                 resumes before it meets it again. Set FULL for every writer, then re-baseline: "
            ),
            seeded!(
                "partial-image-refusal-names-a-remedy-that-loops",
                "",
                checkpoint_identity::RECOVER
            )
        ),
    )
}

/// The warning, before any delete, that the stream of `table` stops at its first one for the engine's reason `why` ([`crate::types::EngineTypes::stopped_delete`]); `None` when it does not stop.
pub fn stopped_delete_warning(export: &str, table: &str, why: Option<String>) -> Option<String> {
    let why = why.filter(|_| seeded!("check-silent-on-a-stopped-delete", false, true))?;
    Some(format!(
        "export '{export}': the first delete in `{table}` stops the stream with {}: {why}. \
         Inserts and updates are delivered as before.",
        crate::error::codes::SOURCE_CDC_PREREQUISITE.id
    ))
}

/// The refusal of a stream whose image does not carry every column of a captured table, at open and at the end of a drain.
pub fn open_partial_image_refusal(engine: SourceType, why: &str) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::SOURCE_CDC_PREREQUISITE,
        format!(
            "{} cdc: {why}. Capturing under this setting would report success over events that \
             cannot represent the row.",
            engine.label()
        ),
    )
}

/// `Err` naming the cause when `image` cannot represent the row, the refusal a stream's open raises, asked before the stream is opened.
pub fn refuse_a_partial_image(engine: SourceType, image: RowImage) -> Result<()> {
    match image {
        RowImage::Partial { why } => Err(open_partial_image_refusal(engine, &why)),
        RowImage::Whole | RowImage::KeyOnlyDeletes { .. } => Ok(()),
    }
}

/// `Some((values, names))` when the image an event prints or writes, or its before image, carries a different number of values than the names it travels under, a PARTIAL image.
pub fn named_image_arity_mismatch(ev: &ChangeEvent) -> Option<(usize, usize)> {
    let image = ev.image_names.as_deref().and_then(|names| {
        let n = ev.after.as_ref().or(ev.before.as_ref()).map_or(0, Vec::len);
        (n != names.len()).then_some((n, names.len()))
    });
    if seeded!("cdc-stdout-partial-before-image", true, false) {
        return image;
    }
    image.or_else(|| {
        let names = ev.before_names.as_deref().or(ev.image_names.as_deref())?;
        let n = ev.before.as_ref()?.len();
        (n != names.len()).then_some((n, names.len()))
    })
}

/// Default row cap — 5M rows, far above any real OLTP transaction.
pub(crate) const DEFAULT_MAX_TX_ROWS: usize = 5_000_000;
/// Default byte cap — 2 GiB, likewise.
pub(crate) const DEFAULT_MAX_TX_BYTES: usize = 2 * 1024 * 1024 * 1024;

/// Canonical DML kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangeOp {
    Insert,
    Update,
    Delete,
}

impl ChangeOp {
    pub fn as_str(self) -> &'static str {
        match self {
            ChangeOp::Insert => "insert",
            ChangeOp::Update => "update",
            ChangeOp::Delete => "delete",
        }
    }
}

impl ChangeOp {
    /// Does this op carry its values in the BEFORE image?
    pub fn values_live_in_before(self) -> bool {
        match self {
            ChangeOp::Delete => true,
            ChangeOp::Insert | ChangeOp::Update => false,
        }
    }
}

/// The prior-run evidence a caller checked before a missing server-side anchor is refused.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PriorRun {
    /// The checkpoint file holds a position.
    pub checkpoint: bool,
    /// A table's snapshot is recorded done (state DB `cdc_snapshot` row or `snapshot/_SUCCESS`).
    pub snapshot: bool,
}

impl PriorRun {
    /// Whether any evidence of a prior run was found.
    pub fn any(self) -> bool {
        self.checkpoint || self.snapshot
    }
}

/// An engine-shaped resume position — MySQL `{file, pos}`, a PostgreSQL LSN, a SQL Server LSN, a Mongo resume token, Oracle SCNs.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Position(pub std::sync::Arc<Json>);

impl Position {
    /// A position holding `json`; a clone shares it.
    pub fn new(json: Json) -> Self {
        Self(std::sync::Arc::new(json))
    }

    /// The engine-shaped value.
    pub fn json(&self) -> &Json {
        &self.0
    }

    /// A position its engine writes as one text.
    pub fn of_text(text: impl Into<String>) -> Self {
        Self::new(Json::String(text.into()))
    }

    /// The text of a position its engine writes as one.
    pub fn text(&self) -> Result<&str> {
        self.0.as_str().ok_or_else(|| {
            crate::error::coded(
                codes::INTERNAL_SOURCE_INVARIANT,
                format!("a slot position is not one text: {}", self.0),
            )
        })
    }

    /// Load a persisted checkpoint, or `None` on first run (absent).
    pub fn load(path: &Path) -> Result<Option<Self>> {
        match std::fs::read_to_string(path) {
            Ok(s) => match serde_json::from_str(&s) {
                Ok(json) => Ok(Some(Position::new(json))),
                Err(e) => Err(checkpoint_identity::checkpoint_invalid(format!(
                    "checkpoint '{}' is corrupt or truncated (not valid JSON: {e}) — refusing to \
                     silently treat it as absent and re-anchor CDC at 'current', which would \
                     permanently skip every change since the last checkpoint. Restore the file, \
                     or{}",
                    path.display(),
                    seeded!(
                        "corrupt-checkpoint-remedy-reanchors",
                        " delete it to accept a new anchor from a fresh snapshot.".to_string(),
                        format!(": {}", checkpoint_identity::RECOVER)
                    )
                ))),
            },
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(
                anyhow::Error::surfaced(&codes::SOURCE_CDC_CHECKPOINT_NOT_STORED, e)
                    .context(format!("reading checkpoint '{}'", path.display())),
            ),
        }
    }

    /// Persist atomically and durably (temp file, sync, rename) so neither a crash nor a power loss leaves a torn checkpoint or none.
    pub fn save(&self, path: &Path) -> Result<()> {
        use anyhow::Context as _;
        use std::io::Write as _;
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            crate::durable::create_dir_all(parent)
                .or_code(&codes::SOURCE_CDC_CHECKPOINT_NOT_STORED)
                .with_context(|| format!("creating checkpoint directory '{}'", parent.display()))?;
        }
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.subsec_nanos())
            .unwrap_or(0);
        let tmp = path.with_extension(format!("tmp.{}.{nanos:x}", std::process::id()));
        let bytes = serde_json::to_vec(&self.0).or_code(&codes::INTERNAL_SOURCE_INVARIANT)?;
        let staged = crate::private_file::create_like(&tmp, path)
            .and_then(|mut f| f.write_all(&bytes).map(|()| f))
            .or_code(&codes::SOURCE_CDC_CHECKPOINT_NOT_STORED)
            .with_context(|| format!("writing checkpoint '{}'", path.display()))?;
        crate::durable::publish(&staged, &tmp, path)
            .or_code(&codes::SOURCE_CDC_CHECKPOINT_NOT_STORED)
            .with_context(|| format!("committing checkpoint '{}'", path.display()))?;
        Ok(())
    }
}

/// One canonical row-level change.
#[derive(Debug, Clone)]
pub struct ChangeEvent {
    pub op: ChangeOp,
    pub schema: String,
    pub table: String,
    /// Pre-image — present for `Update`/`Delete` when the engine carries it.
    pub before: Option<Vec<RivetValue>>,
    /// Post-image — present for `Insert`/`Update` when the engine carries it.
    pub after: Option<Vec<RivetValue>>,
    /// Resume position after this change.
    pub position: Position,
    /// `true` if this is the last change in its source transaction.
    pub committed: bool,
    /// Column NAMES of this event's image, when the engine carries them (PostgreSQL wire text names every column.
    pub image_names: Option<std::sync::Arc<[String]>>,
    /// Ordinal of this change **within its source transaction** (0-based), stamped by [`TxnSeq`] as the stream is consumed.
    pub seq: u64,
    /// A DEFERRED per-event decode error, surfaced by the sink **only when this event routes to a captured table**.
    pub poison: Option<String>,
    /// The changed row's identity within its transaction (Oracle's ROWID where stable); `None` elsewhere.
    pub row_id: Option<String>,
    /// Names of `before`'s cells when they are not `image_names` (PostgreSQL's key-only pre-image).
    pub before_names: Option<std::sync::Arc<[String]>>,
    /// A deferred refusal of an undecodable old-image cell, raised only where the old image is written.
    pub before_poison: Option<String>,
    /// Labels of the ENUM and SET columns as they stood at the write, read from the binlog table map (MySQL only).
    pub image_labels: Option<std::sync::Arc<[value::WireLabels]>>,
    /// The type each cell of `image_names` was written under, as the log names it; `None` where the stream does not say.
    pub image_types: Option<std::sync::Arc<[String]>>,
}

/// Stamps each change with its intra-transaction ordinal ([`ChangeEvent::seq`]).
#[derive(Default)]
pub struct TxnSeq {
    counter: u64,
    prev: Option<Position>,
}

impl TxnSeq {
    /// Ordinal for a change at commit `position`.
    pub fn next(&mut self, position: &Position) -> u64 {
        if self.prev.as_ref() == Some(position) {
            self.counter += 1;
        } else {
            self.counter = 0;
            self.prev = Some(position.clone());
        }
        self.counter
    }

    pub fn stamp(&mut self, ev: &mut ChangeEvent) {
        ev.seq = self.next(&ev.position);
    }
}

/// The changes held in memory at once, `(rows, bytes)`: past it the rest of a transaction goes to disk, and a table's rows go to its open part.
pub const PORTION: (usize, usize) = (5_000, 16 << 20);

/// Closes a buffered source transaction (#158).
pub struct TxnFramer;

impl TxnFramer {
    /// Frame one committed source transaction: `position = commit` on all, `committed = true` on the last event only.
    pub fn close_group(events: &mut [ChangeEvent], commit: &Position) {
        Self::close_head_of_group(events, commit, 0);
    }

    /// Close the IN-MEMORY head of a transaction whose tail is still on disk.
    pub fn close_head_of_group(events: &mut [ChangeEvent], commit: &Position, tail_len: usize) {
        let n = events.len();
        for (i, ev) in events.iter_mut().enumerate() {
            ev.position = commit.clone();
            ev.committed = tail_len == 0 && i + 1 == n;
        }
    }

    /// Close ONE event of a spilled tail: `at` is its index within the tail, `tail_len` the tail's length.
    pub fn close_tail_event(
        event: &mut ChangeEvent,
        commit: &Position,
        at: usize,
        tail_len: usize,
    ) {
        event.position = commit.clone();
        event.committed = at + 1 == tail_len;
    }

    /// Mark a stand-alone event as its own commit boundary (#158 — a NAMED decision, not a divergence).
    pub fn single_event_commit(event: &mut ChangeEvent) {
        event.committed = true;
    }
}

/// Resident cost of a `serde_json::Value`, for the CDC memory budgets.
fn json_resident_bytes(v: &serde_json::Value) -> usize {
    use serde_json::Value;
    /// MEASURED, not derived.
    const JSON_OBJECT_NODE_BYTES: usize = 448;
    match v {
        Value::Null | Value::Bool(_) | Value::Number(_) => 0,
        Value::String(s) => s.len(),
        Value::Array(a) => {
            a.capacity() * std::mem::size_of::<Value>()
                + a.iter().map(json_resident_bytes).sum::<usize>()
        }
        Value::Object(m) if m.is_empty() => 0,
        Value::Object(m) => {
            JSON_OBJECT_NODE_BYTES
                + m.iter()
                    .map(|(k, val)| k.len() + json_resident_bytes(val))
                    .sum::<usize>()
        }
    }
}

impl ChangeEvent {
    /// Rough in-memory footprint of this buffered change.
    pub fn payload_bytes(&self) -> usize {
        let img = |v: &Option<Vec<RivetValue>>| {
            v.as_ref()
                .map_or(0, |vs| vs.iter().map(RivetValue::payload_bytes).sum())
        };
        self.schema.len() + self.table.len() + img(&self.before) + img(&self.after)
    }

    pub fn estimated_bytes(&self) -> usize {
        let img = |v: &Option<Vec<RivetValue>>| {
            v.as_ref().map_or(0, |vs| {
                vs.capacity() * std::mem::size_of::<RivetValue>()
                    + vs.iter().map(RivetValue::estimated_bytes).sum::<usize>()
            })
        };
        let strings = |of: &Option<std::sync::Arc<[String]>>| {
            of.as_ref().map_or(0, |a| {
                let own: usize = a.len() * std::mem::size_of::<String>()
                    + a.iter().map(String::len).sum::<usize>();
                own / std::sync::Arc::strong_count(a).max(1)
            })
        };
        let labels = self.image_labels.as_ref().map_or(0, |a| {
            let own: usize = a
                .iter()
                .map(|w| {
                    std::mem::size_of::<value::WireLabels>()
                        + w.column.len()
                        + w.labels.as_ref().map_or(0, |l| {
                            l.len() * std::mem::size_of::<String>()
                                + l.iter().map(String::len).sum::<usize>()
                        })
                })
                .sum();
            own / std::sync::Arc::strong_count(a).max(1)
        });
        let text = |s: &Option<String>| s.as_ref().map_or(0, String::len);
        std::mem::size_of::<Self>()
            + self.schema.len()
            + self.table.len()
            + text(&self.poison)
            + text(&self.before_poison)
            + text(&self.row_id)
            + strings(&self.image_names)
            + strings(&self.before_names)
            + strings(&self.image_types)
            + labels
            + img(&self.before)
            + img(&self.after)
    }

    /// Surface this event's DEFERRED decode error ([`poison`](Self::poison)) if it carries one.
    pub fn raise_poison(&self) -> Result<()> {
        raise_deferred(&self.poison)
    }

    /// Surface the old image's deferred decode error; for a consumer that writes the old image.
    pub(crate) fn raise_before_poison(&self) -> Result<()> {
        raise_deferred(&self.before_poison)
    }
}

/// A deferred decode error as the run's failure.
fn raise_deferred(poison: &Option<String>) -> Result<()> {
    if let Some(poison) = poison {
        crate::rivet_bail!(crate::error::codes::SOURCE_CDC_CELL_UNSUPPORTED, "{poison}");
    }
    Ok(())
}

/// What the open of a stream read of its catalog, by the configured name of the table: the primary keys alone, or all its schema is resolved from.
#[derive(Debug)]
pub struct OpenedKeys {
    keys: Option<HashMap<String, Vec<String>>>,
    facts: Option<HashMap<String, CapturedFacts>>,
}

impl OpenedKeys {
    /// Of a stream whose open asks for no key.
    pub const NOT_READ: Self = Self {
        keys: None,
        facts: None,
    };

    /// The key columns of each table in key order, empty for a table without a key.
    pub fn of(read: impl IntoIterator<Item = (String, Vec<String>)>) -> Self {
        Self {
            keys: Some(read.into_iter().collect()),
            facts: None,
        }
    }

    /// Of a stream whose open was answered all its schema is resolved from, for the tables of `read`.
    pub fn with_facts(read: impl IntoIterator<Item = (String, CapturedFacts)>) -> Self {
        Self {
            keys: None,
            facts: Some(read.into_iter().collect()),
        }
    }

    /// The facts read of `configured`; `None` leaves them to the resolver's own questions.
    pub fn facts(&self, configured: &str) -> Option<&CapturedFacts> {
        self.facts.as_ref()?.get(configured)
    }

    /// The key read of `configured`; `None` leaves it to [`crate::source::catalog::Catalog::primary_key`].
    pub fn told(&self, configured: &str) -> Option<Vec<String>> {
        self.keys.as_ref()?.get(configured).cloned()
    }
}

/// The seam every engine reader satisfies: a blocking pull of canonical changes.
pub trait ChangeStream {
    /// The next change; `None` when the stream has ended, or waits for more log ([`ChangeStream::waiting`]).
    fn next_change(&mut self) -> Option<Result<ChangeEvent>>;

    /// The wait a stream that stays up is in after it handed out nothing; `None` once it has ended.
    fn waiting(&mut self) -> Option<&mut dyn Waiting>;

    /// What the capture can supply for `tables`, asked on this stream's own connection; a question the server did not answer is an error, never [`RowImage::Whole`].
    fn row_image(&mut self, _tables: &[String]) -> Result<RowImage>;

    /// Log this source retains on the reader's behalf, worth saying before the run; only a PostgreSQL slot pins log.
    fn retention_warnings(&mut self) -> Vec<String>;

    /// Acknowledge that every change up to and including `position` is **durably persisted** at the destination.
    fn ack(&mut self, _position: &Position) -> Result<()>;

    /// The relation this stream's events will actually name, when the engine knows it from a CATALOG rather than from the configured string.
    fn resolved_identity(&self, _configured: &str) -> Option<(String, String)>;

    /// The primary keys the open of this stream read.
    fn opened_keys(&self) -> &OpenedKeys;

    /// `columns_from: grants`: the columns of `configured` this run may deliver; `None` = all.
    fn readable_columns(&self, _configured: &str) -> Option<ReadableColumns>;

    /// After a clean drain, a position past everything read that nothing captured can precede; never past a change the stream read and did not hand out.
    fn drained_frontier(&self) -> Option<Position>;

    /// The checkpoint to persist for `position`; an engine adds what verifies a later resume.
    fn checkpoint_of(&self, position: &Position) -> Position;

    /// Which engine this stream speaks — required, never defaulted.
    fn engine(&self) -> SourceType;

    /// The connection a stream read to its end leaves for the next question of the run; `None` for one nothing else can be asked on.
    fn into_source(self: Box<Self>) -> Option<Box<dyn crate::source::Source>>;
}

/// A stream that waits for more log, asked outside a transaction and with nothing left to hand out.
pub trait Waiting {
    /// Whether the stream has read the log up to where it ended at open.
    fn caught_up(&self) -> bool;

    /// End the stream where it stands, refused when what it read may no longer be trusted.
    fn stop(&mut self) -> Result<()>;
}

/// The resident bytes of the changes one buffer holds.
#[derive(Debug, Default)]
pub struct ResidentBytes {
    bytes: usize,
    at: Option<Position>,
}

impl ResidentBytes {
    /// Charge `ev`; its position is charged only when it is not the one the previous event holds.
    pub fn add(&mut self, ev: &ChangeEvent) {
        let shared = self
            .at
            .as_ref()
            .is_some_and(|p| std::sync::Arc::ptr_eq(&p.0, &ev.position.0));
        if !shared {
            self.bytes += json_resident_bytes(ev.position.json());
            self.at = Some(ev.position.clone());
        }
        self.bytes += ev.estimated_bytes();
    }

    /// The bytes charged since the last reset.
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// Start over: nothing is buffered.
    pub fn reset(&mut self) {
        *self = Self::default();
    }
}

/// The first declared key column the table does not have, matched as images match names.
pub fn undeclared_key_column<'k>(
    key: &'k [String],
    columns: &[crate::types::TypeMapping],
) -> Option<&'k str> {
    key.iter()
        .find(|k| {
            !columns
                .iter()
                .any(|c| c.column_name == **k || c.column_name.eq_ignore_ascii_case(k))
        })
        .map(String::as_str)
}

/// One `rivet cdc` stdout line: the change as the engine delivered it, never split.
pub(crate) fn ndjson_line(ev: &ChangeEvent) -> serde_json::Value {
    let to_json = |img: &Option<Vec<RivetValue>>| {
        img.as_ref()
            .map(|vs| vs.iter().map(RivetValue::to_json).collect::<Vec<_>>())
    };
    let mut line = serde_json::json!({
        "op": ev.op.as_str(),
        "schema": ev.schema,
        "table": ev.table,
        "before": to_json(&ev.before),
        "after": to_json(&ev.after),
        "pos": ev.position.json(),
        "seq": ev.seq,
    });
    if let (Some(names), Some(fields)) = (&ev.before_names, line.as_object_mut()) {
        fields.insert(
            "before_columns".to_string(),
            serde_json::json!(names.as_ref()),
        );
    }
    line
}

/// `rivet cdc` driver.
pub fn run(
    stream: &mut dyn ChangeStream,
    checkpoint: Option<PathBuf>,
    tables: Vec<String>,
    max_events: Option<usize>,
) -> Result<()> {
    if max_events == Some(0) {
        return Ok(());
    }
    if let RowImage::Partial { why } = seeded!(
        "cdc-stdout-partial-image",
        RowImage::Whole,
        stream.row_image(&tables)?
    ) {
        return Err(open_partial_image_refusal(stream.engine(), &why));
    }
    let eng = stream.engine();
    let mut drain = Drain::new(stream, &tables, checkpoint.as_deref(), max_events);
    let printed = emit_ndjson(&mut drain, eng, &tables);
    let acked = seeded!("stdout-drain-never-acks", Ok(()), drain.ack());
    printed?;
    acked?;
    let kept_behind = seeded!("stdout-drain-leaves-the-checkpoint-behind", true, false);
    if kept_behind {
        return Ok(());
    }
    drain.close().map(drop)
}

/// The emit loop of [`run`]; the drain's last commit ends at the last commit boundary whose lines were all printed.
fn emit_ndjson(drain: &mut Drain<'_>, eng: SourceType, tables: &[String]) -> Result<()> {
    while let Read::Change(ev) = drain.read()? {
        let captured = tables.is_empty()
            || tables
                .iter()
                .any(|t| sink::table_matches(eng, t, &ev.schema, &ev.table));
        if captured {
            print_change(&ev)?;
            drain.count(1);
        }
        if !ev.committed {
            continue;
        }
        drain.save(&ev.position)?;
        drain.commit(ev.position);
        if captured && drain.stops_at_cap()? {
            break;
        }
    }
    Ok(())
}

/// Print one captured change, refused when its image cannot be trusted.
fn print_change(ev: &ChangeEvent) -> Result<()> {
    ev.raise_poison()?;
    ev.raise_before_poison()?;
    if let Some((n, names)) = seeded!(
        "cdc-stdout-partial-image",
        None,
        named_image_arity_mismatch(ev)
    ) {
        return Err(partial_image_refusal(&ev.schema, &ev.table, n, names));
    }
    println!("{}", ndjson_line(ev));
    Ok(())
}

/// The columns a `columns_from: grants` run delivers for one table, and the `SELECT` that reads them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadableColumns {
    /// The readable columns, in table order.
    pub columns: Vec<String>,
    /// A `SELECT` of exactly those columns, every identifier quoted.
    pub select: Statement,
    /// The columns the server lists but does not let the account read; a server or a view that lists none leaves it empty.
    pub unreadable: Vec<String>,
}

impl ReadableColumns {
    /// What the run says of the columns of `table` it leaves out; `None` when the server named none.
    pub fn left_out(&self, table: &str) -> Option<String> {
        (!self.unreadable.is_empty()).then(|| {
            format!(
                "columns_from: grants - `{table}`: not delivered, because this account may not \
                 SELECT them: {}. A value written before a GRANT covers its column is not \
                 delivered later",
                self.unreadable
                    .iter()
                    .map(|c| format!("`{c}`"))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        })
    }
}

/// What a capture run asks of its engine; the config and the command line fill every field, and an engine reads the ones it has a use for.
#[derive(Debug, Clone)]
pub struct CdcOpts {
    /// The engine `source.type` chose, never re-read from the URL.
    pub engine: SourceType,
    /// MySQL replica id (the binlog `server_id`).
    pub server_id: u32,
    /// PostgreSQL logical slot name.
    pub slot: String,
    /// PostgreSQL publication a `pgoutput` slot is read through; `None` is the slot's name.
    pub publication: Option<String>,
    /// SQL Server capture instance (required for `sqlserver://`).
    pub capture_instance: Option<String>,
    /// The `source.mongo:` block as the config holds it.
    pub mongo: Option<crate::config::MongoConfig>,
    /// The `table:` values the CONFIG asked for.
    pub configured_tables: Vec<String>,
    /// The MongoDB collections a keyed `load:` merges by `_id`.
    pub keyed_tables: Vec<String>,
    /// The grants the run resolved before its anchor.
    pub resolved_grants: Option<std::sync::Arc<std::collections::HashMap<String, ReadableColumns>>>,
    /// The columns `columns:` declares text, which the stream reads as the text a batch export delivers.
    pub declared_text: DeclaredText,
    /// The `-c` and `-e` that name this stream's export to a printed rivet command; `None` for `rivet cdc`, which has no config.
    pub export_args: Option<String>,
    /// Where a PostgreSQL stream keeps the position it confirmed on its slot; `None` for `rivet cdc`, which has no state.
    pub position: Option<crate::source::engine_interface::KeptSlotPosition>,
}

impl CdcOpts {
    /// The options of an `engine` capture of `tables` with every default filled in.
    pub fn of(engine: SourceType, tables: Vec<String>) -> Self {
        Self {
            engine,
            server_id: crate::config::DEFAULT_MYSQL_SERVER_ID,
            slot: crate::config::DEFAULT_PG_SLOT.to_string(),
            publication: None,
            capture_instance: None,
            mongo: None,
            configured_tables: tables,
            keyed_tables: Vec::new(),
            resolved_grants: None,
            declared_text: DeclaredText::default(),
            export_args: None,
            position: None,
        }
    }

    /// These options for the export that `args` name to a rivet command.
    pub fn of_export(mut self, args: String) -> Self {
        self.export_args = Some(args);
        self
    }

    /// These options with the slot's confirmed position kept in `position`.
    pub fn keeping(
        mut self,
        position: Option<crate::source::engine_interface::KeptSlotPosition>,
    ) -> Self {
        self.position = position;
        self
    }
}

/// How a capture run ends — ONE name for the concept that used to cross the adapter seam as three differently-aliased bools (`bound_at_open`, `non_block`, `until_current`), and the canonical home of the bounded run's termination contract.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DrainMode {
    BoundedAtOpen,
    Continuous,
}

impl DrainMode {
    /// The user-facing surface stays a bool (`cdc.until_current`, default true.
    pub fn from_until_current(until_current: bool) -> Self {
        if until_current {
            DrainMode::BoundedAtOpen
        } else {
            DrainMode::Continuous
        }
    }

    pub fn is_bounded(self) -> bool {
        matches!(self, DrainMode::BoundedAtOpen)
    }
}

/// Memory backstop shared by every log/poll adapter.
pub fn max_tx_rows() -> usize {
    use std::sync::OnceLock;
    static CELL: OnceLock<usize> = OnceLock::new();
    *CELL.get_or_init(|| {
        tx_cap_from_env(
            crate::host_env::EnvVar::CdcMaxTxRows.var().ok().as_deref(),
            DEFAULT_MAX_TX_ROWS,
        )
    })
}

/// Byte sibling of [`max_tx_rows`] (round-2 audit #9).
pub fn max_tx_bytes() -> usize {
    use std::sync::OnceLock;
    static CELL: OnceLock<usize> = OnceLock::new();
    *CELL.get_or_init(|| {
        tx_cap_from_env(
            crate::host_env::EnvVar::CdcMaxTxBytes.var().ok().as_deref(),
            DEFAULT_MAX_TX_BYTES,
        )
    })
}

/// Connection + resume parameters for `rivet cdc`, across engines.
pub struct CdcConfig {
    pub url: crate::secret::Secret,
    /// MySQL checkpoint file (PG resumes via the slot; SQL Server via its LSN; MongoDB via the resume token).
    pub checkpoint: Option<PathBuf>,
    /// The CONFIG's directory — the anchor for every relative path this run resolves (checkpoint already arrives resolved.
    pub config_dir: PathBuf,
    /// How this capture run ends — see [`DrainMode`], the canonical home of the termination contract.
    pub drain: DrainMode,
    /// Transport security, applied by every adapter through the same `require_tls_or_loopback` gate the batch path uses (refuse remote plaintext / unauthenticated TLS).
    pub tls: Option<crate::config::TlsConfig>,
    /// The engine and what the run asks of it.
    pub opts: CdcOpts,
}

/// The sink's ACK CADENCE, handed to a poll adapter to size one peek.
#[derive(Debug, Clone, Copy)]
pub enum PeekBound {
    /// The sink's part `rollover` — one ack cadence per peek.
    Sized(usize),
    /// One peek pulls the whole backlog (the non-acking NDJSON path).
    Unbounded,
}

impl PeekBound {
    /// Resolve to a positive `upto_nchanges`-style row cap the adapters clamp to their SQL arg width.
    pub fn rows_capped(self) -> usize {
        match self {
            PeekBound::Sized(n) => n.clamp(1, to_usize(i32::MAX)),
            PeekBound::Unbounded => to_usize(i32::MAX),
        }
    }
}

/// What image of a row this source can actually supply per change event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RowImage {
    /// Every column, on every event.
    Whole,
    /// Inserts and updates carry the whole new row; DELETE carries only the key.
    KeyOnlyDeletes { why: String },
    /// The event cannot represent the row.
    Partial { why: String },
}
/// The native column TYPE a catalog listing gives for `column`.
pub(crate) fn native_type_for<'a>(
    catalog: &'a [(String, String)],
    column: &str,
) -> Option<&'a str> {
    catalog
        .iter()
        .find(|(name, _)| name == column)
        .map(|(_, ty)| ty.as_str())
}

/// The `source.type` a URL's scheme names — for `rivet cdc`, which has a URL and no `source.type`.
pub fn source_type_from_url(url: &str) -> Result<crate::config::SourceType> {
    let Some(t) = crate::config::SourceType::from_url_scheme(url) else {
        crate::rivet_bail!(
            crate::error::codes::CONFIG_SOURCE_URL_INVALID,
            "rivet cdc: unsupported source url — expected mysql:// / postgresql:// / sqlserver:// / mongodb:// / oracle://"
        )
    };
    Ok(t)
}

/// Ensure the checkpoint-file anchor of `engine` exists: a stored position is kept, a missing one with prior-run evidence is refused, and otherwise `pin` writes the server's current position.
pub fn ensure_checkpoint_anchor(
    engine: SourceType,
    checkpoint: Option<&Path>,
    prior: PriorRun,
    pin: impl FnOnce(&Path) -> Result<()>,
) -> Result<()> {
    let ckpt = checkpoint.ok_or_else(|| {
        crate::error::coded(
            crate::error::codes::CONFIG_MODE_SETTING_INVALID,
            format!(
                "{} cdc: an anchor needs cdc.checkpoint (no server-side anchor exists)",
                engine.label()
            ),
        )
    })?;
    match resumes_from(engine, ckpt, prior)? {
        Some(_) => Ok(()),
        None => pin(ckpt),
    }
}

/// The position `ckpt` holds, `None` on a first run; refused when the file is gone while a run before left evidence.
pub fn resumes_from(engine: SourceType, ckpt: &Path, prior: PriorRun) -> Result<Option<Position>> {
    let position = Position::load(ckpt)?;
    if position.is_none() && prior.any() {
        return Err(checkpoint_identity::checkpoint_invalid(format!(
            "{} cdc: checkpoint '{}' is missing but prior-run evidence exists — \
             restore the checkpoint file, or: {}",
            engine.label(),
            ckpt.display(),
            checkpoint_identity::RECOVER
        )));
    }
    Ok(position)
}

/// Add an engine's setup hint only to errors rivet did not raise itself and that do not clear on their own: a deadlock or a lost connection says nothing of the setup.
pub fn with_setup_hint(e: anyhow::Error, hint: &'static str) -> anyhow::Error {
    if seeded!("cdc-setup-hint-on-a-passing-error", false, true)
        && crate::error::retry::is_transient(&e)
    {
        return e;
    }
    if let Some(code) = crate::error::registered_code(&e)
        && (code.id == crate::error::codes::SOURCE_CDC_PREREQUISITE.id
            || !matches!(
                code.kind,
                crate::error::ErrorKind::Environment(crate::error::Retry::ByCause)
            ))
    {
        return e;
    }
    if crate::error::connect_failure(&e).is_some() || names_its_step(&e) {
        return e;
    }
    e.context(hint)
}

/// The step of a CDC run a server error stopped, as the context in front of that error.
#[derive(Debug)]
pub struct Step(pub String);

impl std::fmt::Display for Step {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// The mark of a coded stop whose text names the step of the CDC run it stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NamesStep;

/// Whether rivet said which step of the CDC run `e` stopped.
fn names_its_step(e: &anyhow::Error) -> bool {
    e.is::<Step>() || crate::error::rule_of::<NamesStep>(e).is_some()
}

/// The stop of the CDC step `what` by the error `cause` of `driver`, whose typed verdict it keeps.
pub fn step_failed<E: std::error::Error + Send + Sync + 'static>(
    driver: &'static crate::error::Driver,
    what: &str,
    cause: E,
) -> anyhow::Error {
    let code = &crate::error::codes::SOURCE_QUERY_FAILED;
    let message = format!("{what}: {cause}");
    let met = anyhow::Error::met(code, driver, cause);
    step_stop(*code, message, &met)
}

/// The stop under `code` whose text `message` names the CDC step `cause` stopped.
pub fn step_stop(
    code: crate::error::Code,
    message: String,
    cause: &anyhow::Error,
) -> anyhow::Error {
    let stop = crate::error::CodedError::new(code, message).caused_by(cause);
    anyhow::Error::new(stop.ruled(NamesStep))
}

/// The refusal for a login the server does not let read its change log; `said` is what it lacks or the server's own words, `hint` the engine's list of rights.
pub fn log_unreadable(engine: &str, said: &str, hint: &str) -> anyhow::Error {
    let hint = hint.split_once(": ").map_or(hint, |(_, rights)| rights);
    crate::error::coded(
        crate::error::codes::SOURCE_CDC_PREREQUISITE,
        format!("{engine} cdc: this login may not read the change log: {said}\n  Hint: {hint}"),
    )
}

/// The directory `RIVET_CDC_SPILL_DIR` names, or `None` when it is unset, empty or off.
fn spill_dir_for(
    checkpoint: Option<&std::path::Path>,
    config_dir: &std::path::Path,
) -> Option<std::path::PathBuf> {
    let raw = crate::host_env::EnvVar::CdcSpillDir.var().ok()?;
    let named = raw.trim();
    if named.is_empty() || spilling_is_off(named) {
        return None;
    }
    if ["1", "true", "yes", "on"].contains(&named.to_ascii_lowercase().as_str()) {
        return Some(own_spill_dir(checkpoint, config_dir));
    }
    let p = std::path::Path::new(named);
    Some(if p.is_absolute() {
        p.to_path_buf()
    } else {
        config_dir.join(p)
    })
}

/// The spill directory of an engine that spills unless told not to: the named one, else rivet's own.
pub fn spill_dir_unless_off(
    checkpoint: Option<&std::path::Path>,
    config_dir: &std::path::Path,
) -> Option<std::path::PathBuf> {
    let raw = crate::host_env::EnvVar::CdcSpillDir.var();
    if raw.is_ok_and(|v| spilling_is_off(v.trim())) {
        return None;
    }
    spill_dir_for(checkpoint, config_dir).or_else(|| Some(own_spill_dir(checkpoint, config_dir)))
}

/// Whether the value of `RIVET_CDC_SPILL_DIR` turns spilling off.
fn spilling_is_off(named: &str) -> bool {
    ["0", "false", "off", "no"].contains(&named.to_ascii_lowercase().as_str())
}

/// Where rivet spills when no directory is named: beside the checkpoint, else under the config's `.rivet`.
fn own_spill_dir(
    checkpoint: Option<&std::path::Path>,
    config_dir: &std::path::Path,
) -> std::path::PathBuf {
    match checkpoint.and_then(std::path::Path::parent) {
        Some(dir) if !dir.as_os_str().is_empty() => dir.join(".rivet-spill"),
        _ => config_dir.join(".rivet").join("spill"),
    }
}

/// Open `engine`'s change stream for `cfg` after the checks every engine shares: the URL names a host, dead spills are swept, a continuous run is one the engine can serve and the options are the engine's own.
pub fn create_change_stream(
    engine: &dyn crate::source::engine_interface::EngineInterface,
    cfg: &CdcConfig,
    kept: &dyn crate::source::engine_interface::KeptConnections,
    peek: PeekBound,
) -> Result<Box<dyn ChangeStream>> {
    let url = cfg.url.expose();
    crate::source::require_url_has_host(url)?;
    if let Some(dir) = spill_dir_unless_off(cfg.checkpoint.as_deref(), &cfg.config_dir) {
        spill::sweep_dead_spills_now(&dir);
    }
    let asked = cfg.opts.engine;
    if !cfg.drain.is_bounded()
        && let Some(refusal) = asked.refusal(crate::config::capability::Capability::ContinuousCdc)
    {
        return Err(refusal.raise());
    }
    if engine.source_type() != asked {
        return Err(crate::error::coded(
            crate::error::codes::INTERNAL_SOURCE_INVARIANT,
            format!(
                "{} cdc: the change stream was handed the knobs of a {} source",
                engine.source_type().label(),
                asked.label()
            ),
        ));
    }
    let tls = cfg.tls.as_ref();
    let source = crate::source::engine_interface::SourceLink { url, tls, kept };
    engine.open_change_stream(source, cfg, peek)
}

/// Asserts a CDC open against a refused loopback port leads with the port, not the setup hint.
#[cfg(any(test, feature = "testkit"))]
pub fn assert_names_refused_port(open: anyhow::Result<()>, hint: &'static str) {
    let Err(e) = open else {
        test_panic!("nothing listens on 127.0.0.1:1, yet the open succeeded");
    };
    let shown = format!("{:#}", crate::source::cdc::with_setup_hint(e, hint));
    assert!(
        shown.starts_with("nothing is listening on 127.0.0.1:1"),
        "a refused port must be named first, not buried behind a setup hint. Got: {shown}"
    );
}

/// Asserts an engine's setup hint is conditional, gives the refusal of an unreadable log its list of rights, and names a docs section that exists.
#[cfg(any(test, feature = "testkit"))]
pub fn assert_setup_hint(hint: &'static str) {
    let refused = log_unreadable("x", "no right", hint);
    crate::error::assert_coded(&refused, "RIVET_SOURCE_CDC_PREREQUISITE", 1);
    let text = refused.to_string();
    assert!(
        text.contains("may not read the change log: no right"),
        "{text}"
    );
    assert!(
        hint.starts_with("if this is a ") && !text.contains("if this is"),
        "{text}"
    );
    let section = hint
        .split_once("see the '")
        .and_then(|(_, tail)| tail.split_once("' section of docs/"));
    let Some((section, path)) = section else {
        test_panic!("the hint names no docs section: {hint}");
    };
    let page = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../docs")
        .join(path);
    let doc = std::fs::read_to_string(page).unwrap_or_default();
    assert!(
        doc.lines()
            .any(|l| l.starts_with('#') && l.contains(section)),
        "no heading '{section}' in docs/{path}"
    );
}

/// Resolve CDC tables' column type mappings from the source.
pub struct CdcSchemaResolver<'s> {
    engine: &'static dyn crate::source::engine_interface::EngineInterface,
    denials: &'static [&'static dyn crate::source::engine_interface::EngineInterface],
    src: ResolverSource<'s>,
    /// What one question told of each table; every answer is given once, so a later question is put to the server.
    told: HashMap<String, CapturedFacts>,
}

/// The resolver's connection: its own, or the run's metadata connection lent for the run.
enum ResolverSource<'s> {
    Own(Box<dyn crate::source::Source>),
    Lent(&'s mut (dyn crate::source::Source + 'static)),
}

impl CdcSchemaResolver<'static> {
    /// Open the resolver's own connection to `engine` (Mongo resolves its fixed `_id` + `document` schema, like batch).
    pub fn connect_as(
        engine: &'static dyn crate::source::engine_interface::EngineInterface,
        denials: &'static [&'static dyn crate::source::engine_interface::EngineInterface],
        url: &str,
        tls: Option<&crate::config::TlsConfig>,
    ) -> Result<Self> {
        let src = engine.connect(url, tls, None)?;
        Ok(Self {
            engine,
            denials,
            src: ResolverSource::Own(src),
            told: HashMap::new(),
        })
    }
}

/// Refuse a captured table with a column named like one rivet adds to every change file or to the warehouse base.
pub fn refuse_reserved_columns<'a>(
    table: &str,
    mut names: impl Iterator<Item = &'a str>,
) -> Result<()> {
    let reserved = |n: &&str| {
        matches!(
            *n,
            "__op" | "__pos" | "__seq" | crate::enrich::DELETE_FLAG_COLUMN
        )
    };
    if let Some(name) = names.find(reserved) {
        crate::rivet_bail!(
            crate::error::codes::LOAD_RESERVED_COLUMN,
            "cdc: `{table}` has a column named `{}`, which is one of the names rivet \
                 adds to every part (`__op`, `__pos`, `__seq`) or to the warehouse base \
                 (`__is_deleted`). Capturing it would put two fields of that name in one \
                 part and silently redirect `_rivet_row_hash` to the sink's value instead \
                 of the source's — the drain and the snapshot leg would then disagree about \
                 the same row. Project the column to another name with a `query:`, or \
                 exclude it.",
            name
        );
    }
    Ok(())
}

impl<'s> CdcSchemaResolver<'s> {
    /// Resolve on a connection the run already holds.
    pub fn lent(
        engine: &'static dyn crate::source::engine_interface::EngineInterface,
        denials: &'static [&'static dyn crate::source::engine_interface::EngineInterface],
        src: &'s mut (dyn crate::source::Source + 'static),
    ) -> Self {
        Self {
            engine,
            denials,
            src: ResolverSource::Lent(src),
            told: HashMap::new(),
        }
    }

    /// Ask about all of `tables` in one question; when the server refuses it, each is asked about alone and the refusal names the culprit.
    pub fn ask_together(&mut self, tables: &[CapturedTable]) {
        self.told.clear();
        match self.source().catalog().captured_facts(tables) {
            Ok(facts) => {
                let named = tables.iter().map(|t| t.relation.clone());
                self.told = named
                    .zip(facts)
                    .filter_map(|(table, facts)| Some((table, facts?)))
                    .collect();
            }
            Err(e) => log::debug!(target: "rivet::source::cdc",
                "the captured tables are asked about one by one: {e:#}"
            ),
        }
    }

    /// Take the `facts` the open of the stream read of `table` in place of a question.
    pub fn tell(&mut self, table: &str, facts: CapturedFacts) {
        self.told.insert(table.to_string(), facts);
    }

    /// The marks and the primary key told of `table`, once; the inner `None` is a table without a key.
    pub fn take_told(&mut self, table: &str) -> Option<(Vec<ColumnMark>, Option<Vec<String>>)> {
        let facts = self.told.remove(table)?;
        Some((facts.marks, facts.key))
    }

    /// The mappings of `select` over `table`: those told of it, else the server's answer now.
    fn detected(
        &mut self,
        table: &str,
        select: &Statement,
    ) -> Result<Vec<crate::types::TypeMapping>> {
        let told = self.told.get_mut(table).and_then(|f| f.mappings.take());
        match told {
            Some(mappings) => Ok(mappings),
            None => self
                .source()
                .catalog()
                .type_mappings(select, &crate::types::ColumnOverrides::new()),
        }
    }

    pub fn source(&mut self) -> &mut dyn crate::source::Source {
        match &mut self.src {
            ResolverSource::Own(s) => s.as_mut(),
            ResolverSource::Lent(s) => &mut **s,
        }
    }

    /// One table's mappings.
    pub fn resolve(
        &mut self,
        table: &str,
        overrides: &crate::types::ColumnOverrides,
        readable: Option<&ReadableColumns>,
    ) -> Result<Vec<crate::types::TypeMapping>> {
        validate_table_ident(table)?;
        let select = readable.map_or_else(
            || crate::sql::TableName::written(table).select_all(),
            |r| r.select.clone(),
        );
        let mut mappings = match self.detected(table, &select) {
            Ok(m) => m,
            Err(e) if names_an_absent_table(&e) => {
                return Err(table_absent(
                    self.engine.source_type().label(),
                    table,
                    "as the account of this connection sees it",
                ));
            }
            Err(e) => {
                let e = schema_read_error(self.denials, readable.is_some(), table, e);
                return Err(match readable {
                    Some(before) => {
                        grants_moved_under_a_failed_read(self.source(), table, before, e)
                    }
                    None => e,
                });
            }
        };
        refuse_reserved_columns(table, mappings.iter().map(|m| m.column_name.as_str()))?;
        let full = self
            .source()
            .catalog()
            .native_column_types(crate::sql::TableName::written(table))?;
        for m in &mut mappings {
            if let Some(ct) = native_type_for(&full, &m.column_name) {
                m.source_native_type = ct.to_string();
            }
        }
        refuse_overrides_before_a_change(self.source(), &select, &mappings, overrides)?;
        let declared = mappings.clone();
        let mut planned = mappings
            .into_iter()
            .map(|m| match overrides.contains_key(&m.column_name) {
                true => retype_for_stream(m, overrides),
                false => plan_cdc_delivery(m, false),
            })
            .collect::<Result<Vec<_>>>()?;
        crate::types::narrowing::downgrade_narrowing_overrides(
            &mut planned,
            overrides,
            || Ok(declared),
            || {
                self.source()
                    .catalog()
                    .finer_than_microsecond_in_query(&select)
            },
        )?;
        Ok(planned)
    }
}

/// The mapping of `m` under its `columns:` override: the declared type, refused when the CDC cell builder cannot build it.
pub fn retype_for_stream(
    m: crate::types::TypeMapping,
    overrides: &crate::types::ColumnOverrides,
) -> Result<crate::types::TypeMapping> {
    let Some(target) = overrides.get(&m.column_name) else {
        return Ok(m);
    };
    let source = crate::types::SourceColumn::simple(
        m.column_name.clone(),
        m.source_native_type.clone(),
        m.nullable,
    );
    let declared = crate::types::TypeMapping::from_source(
        &source,
        crate::types::override_table::declared_type(&m.rivet_type, target),
    );
    let declared = match (&m.delivery, target) {
        (
            crate::types::Delivery::Text(crate::types::TextForm::HexWkb),
            crate::types::RivetType::Text | crate::types::RivetType::String,
        ) if seeded!("mysql-spatial-override-raw-bytes", false, true) => {
            declared.with_text(crate::types::TextForm::HexWkb)
        }
        _ => declared,
    };
    plan_cdc_delivery(declared, true)
}

/// `columns:` overrides of a stream export, graded by the batch override table where it decides and by the CDC cell builder after it.
pub fn stream_override_refusal(
    src: &mut dyn crate::source::Source,
    query: &Statement,
    overrides: &crate::types::ColumnOverrides,
) -> Result<()> {
    let Ok(mappings) = src
        .catalog()
        .type_mappings(query, &crate::types::ColumnOverrides::new())
    else {
        return Ok(());
    };
    refuse_overrides_before_a_change(src, query, &mappings, overrides)?;
    mappings
        .into_iter()
        .try_for_each(|m| retype_for_stream(m, overrides).map(drop))
}

/// Every refusal of a stream's `columns:` that needs no change to decide: a key in another case than its column, a pair the batch table decides, and text the engine does not read.
fn refuse_overrides_before_a_change(
    src: &mut dyn crate::source::Source,
    query: &Statement,
    detected: &[crate::types::TypeMapping],
    overrides: &crate::types::ColumnOverrides,
) -> Result<()> {
    let keys: Vec<String> = overrides.keys().cloned().collect();
    let names: Vec<&str> = detected.iter().map(|m| m.column_name.as_str()).collect();
    if seeded!("cdc-override-case-miss-ignored", false, true) {
        crate::types::refuse_override_case_miss(&keys, &names)?;
    }
    refuse_by_override_table(src, query, detected, overrides)?;
    crate::types::override_table::refuse_unread_stream_text(src.types(), detected, overrides)
}

/// An integer override over a numeric, float or text column, a json override over a type whose text is never JSON, any override over a spatial column and every `list` declaration, is the batch table's pair, so the stream, the baseline and `check` refuse it alike before any row.
pub fn refuse_by_override_table(
    src: &mut dyn crate::source::Source,
    query: &Statement,
    detected: &[crate::types::TypeMapping],
    overrides: &crate::types::ColumnOverrides,
) -> Result<()> {
    use crate::types::RivetType as T;
    let types = src.types();
    let routed: crate::types::ColumnOverrides = detected
        .iter()
        .filter_map(|m| {
            let target = overrides.get(&m.column_name)?;
            (matches!(
                (&m.rivet_type, target),
                (
                    T::Decimal { .. } | T::Float32 | T::Float64 | T::String | T::Text,
                    T::Int16 | T::Int32 | T::Int64 | T::UInt64
                )
            ) || matches!(target, T::Json)
                && (crate::types::override_table::is_never_json_mapping(types, m)
                    && seeded!("json-override-skips-cdc-routing", false, true)
                    || seeded!("json-override-routes-json-text-columns", true, false))
                || matches!(target, T::PlainList { .. })
                || m.delivery == crate::types::Delivery::Text(crate::types::TextForm::HexWkb)
                    && seeded!("mysql-spatial-override-raw-bytes", false, true)
                || m.delivery
                    == crate::types::Delivery::Text(crate::types::TextForm::TimeBeyondDay)
                    && matches!(target, T::Time { .. }))
            .then(|| (m.column_name.clone(), target.clone()))
        })
        .collect();
    if seeded!("cdc-integer-override-skips-table", true, routed.is_empty()) {
        return Ok(());
    }
    src.catalog().type_mappings(query, &routed).map(drop)
}

/// The CDC plan for one column: kept when the builder builds it, else the server's own text.
pub(crate) fn plan_cdc_delivery(
    m: crate::types::TypeMapping,
    overridden: bool,
) -> Result<crate::types::TypeMapping> {
    match &m.arrow_type {
        Some(dt) if value::is_buildable(dt) => Ok(m),
        _ if overridden => crate::rivet_bail!(
            crate::error::codes::SOURCE_OVERRIDE_WIRE_MISMATCH,
            "cdc: column '{}' has a `columns:` override to {}, which the CDC change-event \
             builder cannot produce; correct or drop the override",
            m.column_name,
            m.rivet_type.label()
        ),
        _ => Ok(m.with_text(crate::types::TextForm::ServerText)),
    }
}

/// Split a possibly-qualified `db.table` into the `(schema, bare_table)` the MySQL `information_schema.COLUMNS` enrichment query needs.
pub fn enrich_schema_and_table(table: &str, default_db: Option<&str>) -> (String, String) {
    match table.split_once('.') {
        Some((s, t)) => (s.to_string(), t.to_string()),
        None => (
            default_db.unwrap_or_default().to_string(),
            table.to_string(),
        ),
    }
}

/// Single-table convenience over [`CdcSchemaResolver`] (CLI path + tests).
pub fn resolve_cdc_columns(
    engine: &'static dyn crate::source::engine_interface::EngineInterface,
    denials: &'static [&'static dyn crate::source::engine_interface::EngineInterface],
    url: &str,
    table: &str,
    tls: Option<&crate::config::TlsConfig>,
    overrides: &crate::types::ColumnOverrides,
) -> Result<Vec<crate::types::TypeMapping>> {
    validate_table_ident(table)?;
    CdcSchemaResolver::connect_as(engine, denials, url, tls)?.resolve(table, overrides, None)
}

/// The table name is interpolated into `SELECT * FROM {table}` for the schema probe.
pub fn validate_table_ident(table: &str) -> Result<()> {
    if table.is_empty()
        || !table
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.')
    {
        crate::rivet_bail!(
            crate::error::codes::CONFIG_EXPORT_SOURCE_INVALID,
            "rivet cdc table must be a plain [schema.]table identifier (got {table:?}); \
             refusing to interpolate it into SQL"
        );
    }
    Ok(())
}

/// The error of a schema read: a column refused while the run projects is a grant change, any other stays as it came.
pub fn schema_read_error(
    denials: &[&'static dyn crate::source::engine_interface::EngineInterface],
    projecting: bool,
    table: &str,
    err: anyhow::Error,
) -> anyhow::Error {
    if !grants_moved_mid_resolve(denials, projecting, &err) {
        return err;
    }
    crate::error::coded(
        crate::error::codes::SOURCE_CDC_GRANTS_CHANGED,
        format!(
            "mysql cdc: the account lost SELECT on a column of `{table}` between the stream's \
             read of the readable columns and its read of the schema; nothing past it was \
             delivered. Re-run: the run then reads the columns as they are now"
        ),
    )
}

/// A schema read that failed while the run projects: when the server now says another column set is readable, the grants moved.
fn grants_moved_under_a_failed_read(
    src: &mut dyn crate::source::Source,
    table: &str,
    before: &ReadableColumns,
    err: anyhow::Error,
) -> anyhow::Error {
    if seeded!("column-grants-failed-schema-read-not-reread", true, false)
        || seeded!(
            "column-grants-revoke-between-two-reads-uncoded",
            true,
            false
        )
        || crate::error::code_of(&err) == Some(crate::error::codes::SOURCE_CDC_GRANTS_CHANGED)
    {
        return err;
    }
    let Ok(Some(now)) = src
        .catalog()
        .readable_columns(crate::sql::TableName::written(table))
    else {
        return err;
    };
    let named =
        |c: &ReadableColumns| std::collections::HashMap::from([(table.to_string(), c.clone())]);
    match crate::source::column_grants::first_grants_change(
        &[table.to_string()],
        &named(before),
        &named(&now),
    ) {
        Some(why) => crate::error::coded(
            crate::error::codes::SOURCE_CDC_GRANTS_CHANGED,
            format!(
                "cdc: {why}; the read of the schema of `{table}` failed after the grants moved and \
                 nothing was delivered. Re-run: the next run reads the grants as they are now and \
                 resumes from the checkpoint, so nothing is lost"
            ),
        ),
        None => err,
    }
}

/// A schema read refused by the server's privilege check while the run projects.
pub fn grants_moved_mid_resolve(
    denials: &[&'static dyn crate::source::engine_interface::EngineInterface],
    projecting: bool,
    err: &anyhow::Error,
) -> bool {
    seeded!(
        "column-grants-revoke-between-two-reads-uncoded",
        false,
        projecting
    ) && crate::source::column_grants::denied_by_any(denials, err).is_some()
}

/// The CDC probe could not read a captured table for a reason the server named; nothing was read or written.
pub fn table_unreadable(tag: &str, table: &str, said: &str) -> anyhow::Error {
    let stop = crate::error::CodedError::new(
        crate::error::codes::SOURCE_QUERY_FAILED,
        format!("{tag} cdc: cannot read `{table}` ({said}); nothing was read or written."),
    );
    anyhow::Error::new(stop.ruled(NamesStep))
}

/// Whether a schema read failed because the table, or the database it is in, is gone.
fn names_an_absent_table(err: &anyhow::Error) -> bool {
    crate::source::names_a_missing_relation(err)
        || crate::error::absent_object(err) == Some(crate::error::AbsentObject::Database)
}

/// The refusal of a configured table no relation answers to; `read_as` says how the server resolves a bare name.
pub fn table_absent(tag: &str, table: &str, read_as: &str) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::SOURCE_TABLE_NOT_FOUND,
        format!(
            "{tag} cdc: table `{table}` does not exist on this server ({read_as}), so no change to \
             it can be captured. Create the table, or fix `table:` in the export, then re-run. If \
             the table was captured before and has been dropped, take it out of the config: the \
             rows it had stay in the destination until you delete them there."
        ),
    )
}

/// The refusal of a configured name a stream cannot follow: `what` its object is and where its changes go, and `instead` the way out.
pub fn never_followed(tag: &str, table: &str, what: &str, instead: &str) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::SOURCE_CDC_TABLE_UNRESOLVED,
        format!(
            "{tag} cdc: `{table}` is {what}, so a stream of it would report success while its \
             changes are missing. {instead}."
        ),
    )
}

/// Resolve a configured `cdc.checkpoint:` path.
pub fn resolve_checkpoint(raw: &str, config_dir: &std::path::Path) -> PathBuf {
    let p = std::path::Path::new(raw);
    if p.is_absolute() {
        return p.to_path_buf();
    }
    let by_config: PathBuf = config_dir.join(p).components().collect();
    if !by_config.exists() && p.exists() {
        log::warn!(target: "rivet::source::cdc",
            "cdc: using the existing checkpoint at `{}` (relative to the working \
             directory). rivet now resolves a relative `cdc.checkpoint:` against the \
             config's directory, so this run would otherwise have started without it \
             (MySQL/MongoDB re-anchor at the current position and skip everything since; \
             SQL Server re-reads the retained change table). Move it to `{}` — or \
             make the path absolute — so the location no longer depends on where \
             rivet is invoked from.",
            p.display(),
            by_config.display()
        );
        return p.to_path_buf();
    }
    by_config
}

#[cfg(test)]
mod mod_decisions {
    use crate::config::SourceType;
    use crate::config::capability::EngineCapabilities;
    use crate::error::Result;
    use crate::source::catalog::{CapturedFacts, CapturedTable};
    use crate::source::cdc::value::RivetValue;
    use crate::source::cdc::{
        CdcSchemaResolver, ChangeEvent, ChangeOp, ChangeStream, DEFAULT_MAX_TX_BYTES,
        DEFAULT_MAX_TX_ROWS, DrainMode, Position, ReadableColumns, RowImage, TxnSeq,
        native_type_for, plan_cdc_delivery, retype_for_stream, tx_cap_from_env,
    };

    /// An omitted `cdc:` block resolves to a bounded drain, never the streaming daemon.
    #[test]
    fn cdc_export_config_rust_default_is_bounded_not_a_daemon() {
        use crate::config::CdcExportConfig;
        let d = CdcExportConfig::default();
        assert!(
            d.until_current,
            "CdcExportConfig::default().until_current must be true (bounded), not the daemon default"
        );
        assert!(
            matches!(
                DrainMode::from_until_current(d.until_current),
                DrainMode::BoundedAtOpen
            ),
            "an omitted cdc: block (unwrap_or_default) must resolve to a bounded drain"
        );
    }
    use crate::source::catalog::scripted::{ScriptedCatalog, ScriptedSource};
    use crate::source::cdc;

    /// The two buffer caps, the sequence stamp and the byte estimate.
    #[test]
    fn a_tx_cap_falls_back_to_its_default_on_anything_that_is_not_a_positive_number() {
        assert_eq!(tx_cap_from_env(Some("7"), 100), 7);
        assert_eq!(tx_cap_from_env(None, 100), 100);
        assert_eq!(tx_cap_from_env(Some("abc"), 100), 100);
        assert_eq!(tx_cap_from_env(Some("-1"), 100), 100);
        assert_eq!(
            tx_cap_from_env(Some("0"), 100),
            100,
            "`RIVET_CDC_MAX_TX_ROWS=0` must not mean `refuse every transaction` — \
             taking it literally turns a tuning knob into a kill switch"
        );
        assert_eq!(DEFAULT_MAX_TX_ROWS, 5_000_000);
        assert_eq!(
            DEFAULT_MAX_TX_BYTES,
            2 * 1024 * 1024 * 1024,
            "2 GiB — `*` -> `+` collapses it to 3074 bytes, which refuses every \
             transaction that carries more than a couple of rows"
        );
    }

    /// Every op answers where its values live, and only DELETE says "before".
    #[test]
    fn only_a_delete_carries_its_values_in_the_before_image() {
        assert!(
            ChangeOp::Delete.values_live_in_before(),
            "a delete has no post-image; reading `after` finds None and the event \
             carries nothing"
        );
        assert!(
            !ChangeOp::Insert.values_live_in_before(),
            "an insert's values are the AFTER image — framing them as `before` \
             delivers a retraction of a row that was just created"
        );
        assert!(!ChangeOp::Update.values_live_in_before());
    }

    /// A column's native type comes from ITS row in the catalog, not a neighbour's.
    #[test]
    fn cdc_delivery_keeps_buildable_types_texts_the_rest_and_refuses_an_unbuildable_override() {
        use crate::types::{
            Delivery, RivetType, SourceColumn, TextForm, TimeUnit, TypeFidelity, TypeMapping,
        };
        let col = |native: &str, t: RivetType| {
            TypeMapping::from_source(&SourceColumn::simple("c", native, true), t)
        };
        let kept = plan_cdc_delivery(col("bigint", RivetType::Int64), true).unwrap();
        assert_eq!(kept.delivery, Delivery::Native);
        assert_eq!(kept.arrow_type, Some(arrow::datatypes::DataType::Int64));

        let numeric = RivetType::Unsupported {
            native_type: "numeric".into(),
            reason: "no precision".into(),
        };
        let numeric_list = RivetType::List {
            inner: Box::new(numeric.clone()),
        };
        for t in [numeric, numeric_list] {
            let m = plan_cdc_delivery(col("numeric", t.clone()), false).unwrap();
            assert_eq!(m.delivery, Delivery::Text(TextForm::ServerText), "{t:?}");
            assert_eq!(m.arrow_type, Some(arrow::datatypes::DataType::Utf8));
            assert_eq!(m.fidelity, TypeFidelity::LogicalString);
        }
        for inner in [RivetType::Date, RivetType::Uuid, RivetType::Binary] {
            let list = RivetType::List {
                inner: Box::new(inner),
            };
            let m = plan_cdc_delivery(col("date", list.clone()), false).unwrap();
            assert_eq!(m.delivery, Delivery::Native, "{list:?}");
        }

        let ns = RivetType::Time {
            unit: TimeUnit::Millisecond,
        };
        let err = plan_cdc_delivery(col("time", ns), true).unwrap_err();
        assert_eq!(
            err.downcast_ref::<crate::error::CodedError>()
                .map(|c| c.code()),
            Some("RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH")
        );
        assert!(format!("{err:#}").contains("column 'c'"), "{err:#}");
    }

    /// An array declared `list` keeps its element type on the stream, under the standard element name.
    #[test]
    fn an_array_declared_list_keeps_its_element_type_on_the_stream() {
        use crate::types::{RivetType, SourceColumn, TypeMapping, parse_type_str};
        let tags = TypeMapping::from_source(
            &SourceColumn::simple("tags", "_int4", true),
            RivetType::List {
                inner: Box::new(RivetType::Int32),
            },
        );
        let all = [("tags".to_string(), parse_type_str("list").unwrap())];
        let kept = retype_for_stream(tags, &all.into_iter().collect()).unwrap();
        let element =
            arrow::datatypes::Field::new("element", arrow::datatypes::DataType::Int32, true);
        assert_eq!(
            kept.arrow_type,
            Some(arrow::datatypes::DataType::List(element.into()))
        );
    }

    /// A spatial column declared text keeps its WKB hex delivery on the stream; declared binary does not.
    #[test]
    fn a_spatial_column_declared_text_keeps_the_wkb_hex_delivery_and_binary_does_not() {
        use crate::types::{Delivery, RivetType, SourceColumn, TextForm, TypeMapping};
        let geometry = || {
            TypeMapping::from_source(
                &SourceColumn::simple("g", "geometry", true),
                RivetType::Unsupported {
                    native_type: "geometry".into(),
                    reason: "no mapping".into(),
                },
            )
            .with_text(TextForm::HexWkb)
        };
        let declared = |t: RivetType| [("g".to_string(), t)].into_iter().collect();
        for target in [RivetType::Text, RivetType::String] {
            let kept = retype_for_stream(geometry(), &declared(target.clone())).unwrap();
            assert_eq!(
                kept.delivery,
                Delivery::Text(TextForm::HexWkb),
                "{target:?}"
            );
            assert_eq!(kept.arrow_type, Some(arrow::datatypes::DataType::Utf8));
        }
        let raw = retype_for_stream(geometry(), &declared(RivetType::Binary)).unwrap();
        assert_ne!(raw.delivery, Delivery::Text(TextForm::HexWkb));
        assert_eq!(raw.arrow_type, Some(arrow::datatypes::DataType::Binary));
    }

    /// A stream override is graded by the CDC cell builder, so a pair only the stream reads is delivered.
    #[test]
    fn a_stream_override_is_graded_by_the_cell_builder_not_the_batch_table() {
        use crate::types::{RivetType, SourceColumn, TimeUnit, TypeMapping};
        let time = || {
            TypeMapping::from_source(
                &SourceColumn::simple("t", "time", true),
                RivetType::Time {
                    unit: TimeUnit::Microsecond,
                },
            )
        };
        let declared = |t: RivetType| [("t".to_string(), t)].into_iter().collect();
        let kept = retype_for_stream(time(), &declared(RivetType::String)).unwrap();
        assert_eq!(kept.arrow_type, Some(arrow::datatypes::DataType::Utf8));
        let ns = RivetType::Time {
            unit: TimeUnit::Millisecond,
        };
        let err = retype_for_stream(time(), &declared(ns)).unwrap_err();
        assert_eq!(
            err.downcast_ref::<crate::error::CodedError>()
                .map(|c| c.code()),
            Some("RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH")
        );
        let untouched = retype_for_stream(time(), &crate::types::ColumnOverrides::new()).unwrap();
        assert_eq!(untouched.rivet_type, time().rivet_type);
    }

    #[test]
    fn a_columns_native_type_is_looked_up_by_its_own_name() {
        let catalog = vec![
            ("id".to_string(), "bigint".to_string()),
            ("name".to_string(), "varchar(64)".to_string()),
        ];
        assert_eq!(native_type_for(&catalog, "id"), Some("bigint"));
        assert_eq!(
            native_type_for(&catalog, "name"),
            Some("varchar(64)"),
            "`!=` returns the FIRST row that is not this column, so every mapping \
             is enriched with a neighbour's native type — a varchar reported as \
             bigint, in the schema every consumer downstream reads"
        );
        assert_eq!(
            native_type_for(&catalog, "absent"),
            None,
            "a column the catalog does not list has no native type; `!=` answers \
             `bigint` here, which is a type for a column that does not exist"
        );
        assert_eq!(native_type_for(&[], "id"), None);
    }

    /// A schema read of a table that is gone, or of a dropped MySQL database, is refused by code; any other failure stays as it came.
    #[test]
    fn a_schema_read_of_an_absent_table_is_a_coded_refusal() {
        use crate::error::AbsentObject::{Database, Relation};
        let read = |absent, said: &'static str| {
            let mut src =
                ScriptedSource::over(ScriptedCatalog::default().mapping_with(move |_, _| {
                    Err(crate::error::server_said(
                        absent,
                        crate::error::retry::PERMANENT,
                        said,
                    ))
                }));
            CdcSchemaResolver::lent(
                &crate::source::engine_interface::ReadsNothing(crate::types::UnreadTypes(
                    SourceType::Mysql,
                )),
                &[],
                &mut src,
            )
            .resolve("d.t", &crate::types::ColumnOverrides::new(), None)
            .unwrap_err()
        };
        for (absent, gone) in [
            (Relation, "Table 'd.t' doesn't exist"),
            (Database, "Unknown database 'd'"),
        ] {
            let e = read(Some(absent), gone);
            assert_eq!(
                crate::error::error_code(&e),
                Some("RIVET_SOURCE_TABLE_NOT_FOUND")
            );
            assert_eq!(
                e.to_string(),
                "mysql cdc: table `d.t` does not exist on this server (as the account of this \
                 connection sees it), so no change to it can be captured. Create the table, or fix \
                 `table:` in the export, then re-run. If the table was captured before and has \
                 been dropped, take it out of the config: the rows it had stay in the destination \
                 until you delete them there."
            );
        }
        let other = read(None, "Unknown column 'x' in 'ERROR 1049 ('");
        assert_eq!(crate::error::error_code(&other), None);
    }

    /// A column named `name`, as a catalog maps it.
    fn mapped(name: &str) -> crate::types::TypeMapping {
        crate::types::TypeMapping::from_source(
            &crate::types::SourceColumn::simple(name, "source", true),
            crate::types::RivetType::Int64,
        )
    }

    /// What is resolved of `d.a`, `d.a` again and `d.b` after one question about both over `catalog`, beside the facts told of `d.a` twice.
    fn resolved_together(src: &mut ScriptedSource) -> (Vec<String>, Vec<bool>) {
        let engine = crate::source::engine_interface::ReadsNothing(crate::types::UnreadTypes(
            SourceType::Postgres,
        ));
        let mut resolver = CdcSchemaResolver::lent(Box::leak(Box::new(engine)), &[], src);
        let table = |relation: &str| CapturedTable {
            relation: relation.into(),
            readable: None,
        };
        resolver.ask_together(&[table("d.a"), table("d.b")]);
        let mut column = |table: &str| {
            let none = crate::types::ColumnOverrides::new();
            let resolved = resolver.resolve(table, &none, None).unwrap();
            let names: Vec<String> = resolved.into_iter().map(|m| m.column_name).collect();
            names.join(",")
        };
        let columns = vec![column("d.a"), column("d.a"), column("d.b")];
        let told = [(); 2].map(|()| resolver.take_told("d.a").is_some());
        (columns, told.to_vec())
    }

    /// One question tells every captured table once: a table it says nothing of, a second read of a table, and every table when the question fails are asked of the server.
    #[test]
    fn what_one_question_tells_is_used_once_and_the_rest_is_asked_of_the_server() {
        let told = Some(CapturedFacts {
            mappings: Some(vec![mapped("told")]),
            marks: Vec::new(),
            key: None,
        });
        let asked = || ScriptedCatalog::default().mapping(vec![mapped("asked")]);
        let (a, b) = ("SELECT * FROM d.a", "SELECT * FROM d.b");
        for (catalog, columns, once, queries) in [
            (
                asked().facts(vec![told.clone(), told.clone()]),
                ["told", "asked", "told"],
                [true, false],
                vec![a],
            ),
            (
                asked().facts(vec![told, None]),
                ["told", "asked", "asked"],
                [true, false],
                vec![a, b],
            ),
            (
                asked().facts_fail("refused"),
                ["asked"; 3],
                [false; 2],
                vec![a, a, b],
            ),
        ] {
            let mut src = ScriptedSource::over(catalog);
            let resolved = resolved_together(&mut src);
            assert_eq!(
                resolved,
                (columns.map(String::from).to_vec(), once.to_vec())
            );
            assert_eq!(src.catalog.facts_asked, [2]);
            assert_eq!(src.catalog.seen_queries, queries);
        }
    }

    fn rereads(now: anyhow::Result<Option<Vec<&'static str>>>) -> ScriptedSource {
        let catalog = match now {
            Ok(Some(columns)) => ScriptedCatalog::default().readable("d.t", readable(&columns)),
            Ok(None) => ScriptedCatalog::default(),
            Err(e) => ScriptedCatalog::default().readable_fails(&format!("{e:#}")),
        };
        ScriptedSource::over(catalog)
    }

    fn fine(source: crate::types::RivetType, finer: &[&str]) -> ScriptedSource {
        ScriptedSource::over(
            ScriptedCatalog::default()
                .mapping(vec![crate::types::TypeMapping::from_source(
                    &crate::types::SourceColumn::simple("c", "source", true),
                    source,
                )])
                .finer_in_query(finer),
        )
    }

    /// The stream resolver grades a narrowing override as `check` does, so `--strict` refuses what `check` reports lossy: a time override by the result column, a decimal override by its digits.
    #[test]
    fn the_stream_resolver_reports_a_narrowing_override_lossy_as_check_does() {
        use crate::types::TimeUnit::{Microsecond, Nanosecond};
        use crate::types::{ColumnOverrides, RivetType, TypeFidelity};
        let time = |unit| RivetType::Timestamp {
            unit,
            timezone: None,
        };
        let dec = |precision, scale| RivetType::Decimal { precision, scale };
        let fidelity = |source: RivetType, finer: &[&str], declared: Option<RivetType>| {
            let overrides: ColumnOverrides =
                declared.into_iter().map(|t| ("c".to_string(), t)).collect();
            let mut src = fine(source, finer);
            CdcSchemaResolver::lent(
                &crate::source::engine_interface::ReadsNothing(crate::types::UnreadTypes(
                    SourceType::Mssql,
                )),
                &[],
                &mut src,
            )
            .resolve("dbo.t", &overrides, None)
            .unwrap()[0]
                .fidelity
        };
        let (lossy, exact) = (TypeFidelity::Lossy, TypeFidelity::Exact);
        let ns = || time(Nanosecond);
        assert_eq!(fidelity(ns(), &["c"], Some(time(Microsecond))), lossy);
        assert_eq!(fidelity(ns(), &[], Some(time(Microsecond))), exact);
        assert_eq!(fidelity(ns(), &["c"], Some(ns())), exact);
        assert_eq!(fidelity(ns(), &["c"], None), exact);
        assert_eq!(fidelity(dec(10, 2), &[], Some(dec(20, 0))), lossy);
        assert_eq!(fidelity(dec(10, 2), &[], Some(dec(12, 2))), exact);
    }

    fn readable(columns: &[&str]) -> ReadableColumns {
        ReadableColumns {
            columns: columns.iter().map(|c| c.to_string()).collect(),
            select: crate::sql::Statement::in_test(format!(
                "SELECT {} FROM d.t",
                columns.join(", ")
            )),
            unreadable: Vec::new(),
        }
    }

    #[test]
    fn a_run_names_the_columns_it_leaves_out_and_says_nothing_when_there_are_none() {
        let mut t = readable(&["id"]);
        assert_eq!(t.left_out("d.t"), None);
        t.unreadable = vec!["pass".into(), "note".into()];
        let said = t.left_out("d.t").expect("two columns are left out");
        assert!(
            said.contains("`d.t`: not delivered") && said.contains("`pass`, `note`."),
            "{said}"
        );
    }

    #[test]
    fn a_failed_schema_read_is_a_grant_change_only_when_the_server_now_reads_another_set() {
        let before = readable(&["id", "name", "pass"]);
        let failed = || test_anyhow!("type probe failed");
        let run = |now: anyhow::Result<Option<Vec<&'static str>>>, err| {
            cdc::grants_moved_under_a_failed_read(&mut rereads(now), "d.t", &before, err)
        };

        let moved = run(Ok(Some(vec!["id", "name"])), failed());
        assert_eq!(
            crate::error::code_of(&moved),
            Some(crate::error::codes::SOURCE_CDC_GRANTS_CHANGED)
        );
        assert!(format!("{moved:#}").contains("lost `pass`"), "{moved:#}");

        for (now, err) in [
            (Ok(Some(vec!["id", "name", "pass"])), failed()),
            (Ok(None), failed()),
            (Err(test_anyhow!("connection lost")), failed()),
        ] {
            let kept = run(now, err);
            assert_eq!(crate::error::code_of(&kept), None);
            assert_eq!(format!("{kept:#}"), "type probe failed");
        }

        let coded = crate::error::coded(
            crate::error::codes::SOURCE_CDC_GRANTS_CHANGED,
            "mysql cdc: the account lost SELECT on a column of `d.t`",
        );
        let kept = run(Ok(Some(vec!["id"])), coded);
        assert!(format!("{kept:#}").contains("mysql cdc: the account lost SELECT"));
    }

    /// A checkpoint that cannot be READ is not a checkpoint that is ABSENT.
    #[test]
    fn an_unreadable_checkpoint_is_an_error_not_an_absent_one() {
        let dir = tempfile::tempdir().expect("temp dir");

        assert!(
            Position::load(&dir.path().join("nope.ckpt"))
                .expect("a missing checkpoint is not an error")
                .is_none(),
            "a file that is not there IS the first run"
        );

        let ok = dir.path().join("ok.ckpt");
        std::fs::write(&ok, br#"{"lsn":"0/10"}"#).expect("write a checkpoint");
        assert!(Position::load(&ok).expect("valid").is_some());

        let as_dir = dir.path().join("a_directory.ckpt");
        std::fs::create_dir(&as_dir).expect("create the impostor");
        let err = Position::load(&as_dir)
            .expect_err("a path that cannot be read must ERROR, not read as absent");
        let text = format!("{err:#}");
        assert!(
            text.contains("reading checkpoint") && text.contains("a_directory.ckpt"),
            "the error must name the file it failed to read, or an operator cannot \
             tell it from the corrupt-JSON case one line above: {text}"
        );
    }

    /// The log-pinning fact, EVERY variant — only a PostgreSQL slot makes the server retain log for the reader.
    #[test]
    fn only_postgres_pins_log_for_the_reader() {
        let all = [
            SourceType::Mysql,
            SourceType::Postgres,
            SourceType::Mssql,
            SourceType::Mongo,
            SourceType::Oracle,
        ];
        let pinning: Vec<SourceType> = all
            .iter()
            .copied()
            .filter(|e| e.pins_log_for_reader())
            .collect();
        assert_eq!(pinning, vec![SourceType::Postgres]);
    }

    /// A stream that resolves no catalog identity must say NOTHING, not a name.
    #[test]
    fn an_adapter_that_resolves_no_identity_returns_none_not_a_fabricated_pair() {
        struct Unresolving;
        impl ChangeStream for Unresolving {
            fn waiting(&mut self) -> Option<&mut dyn crate::source::cdc::Waiting> {
                None
            }
            fn next_change(&mut self) -> Option<Result<ChangeEvent>> {
                None
            }

            fn ack(&mut self, _position: &Position) -> Result<()> {
                Ok(())
            }
            fn engine(&self) -> SourceType {
                SourceType::Mongo
            }

            fn into_source(self: Box<Self>) -> Option<Box<dyn crate::source::Source>> {
                None
            }

            fn row_image(&mut self, _tables: &[String]) -> Result<RowImage> {
                Ok(RowImage::Whole)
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

            fn readable_columns(&self, _configured: &str) -> Option<ReadableColumns> {
                None
            }

            fn drained_frontier(&self) -> Option<Position> {
                None
            }

            fn checkpoint_of(&self, position: &Position) -> Position {
                position.clone()
            }
        }
        assert_eq!(
            Unresolving.resolved_identity("anything"),
            None,
            "the default must be `no answer`. Any `Some` here — including a pair of \
             empty strings — is a claim about a catalog the adapter never read."
        );
        assert_eq!(Unresolving.resolved_identity(""), None);
        assert_eq!(
            Unresolving.opened_keys().told("anything"),
            None,
            "the catalog is asked for the key"
        );
    }

    /// `__seq` is the intra-transaction ordinal the load's dedup sorts by, together with `__pos`.
    #[test]
    fn the_sequence_stamp_writes_the_ordinal_onto_the_event() {
        let at = |lsn: &str| Position::new(serde_json::json!({ "lsn": lsn }));
        let ev = |lsn: &str| ChangeEvent {
            op: ChangeOp::Insert,
            schema: "s".into(),
            table: "t".into(),
            before: None,
            after: None,
            position: at(lsn),
            committed: false,
            image_names: None,
            seq: 999,
            poison: None,
            row_id: None,
            before_names: None,
            before_poison: None,
            image_labels: None,
            image_types: None,
        };
        let mut seq = TxnSeq::default();

        let mut a = ev("0/10");
        let mut b = ev("0/10");
        let mut c = ev("0/10");
        seq.stamp(&mut a);
        seq.stamp(&mut b);
        seq.stamp(&mut c);
        assert_eq!(
            (a.seq, b.seq, c.seq),
            (0, 1, 2),
            "the ordinal must be written onto the EVENT — leaving the constructor's \
             value there is what `stamp -> ()` does, and every row then sorts equal"
        );

        let mut d = ev("0/20");
        seq.stamp(&mut d);
        assert_eq!(d.seq, 0, "a new transaction restarts the ordinal");
        let mut e = ev("0/20");
        seq.stamp(&mut e);
        assert_eq!(e.seq, 1);
    }

    /// `estimated_bytes` is the SUPPLIER of the sink's byte-cap accounting, whose consumer (`should_roll`) has a full unit matrix.
    #[test]
    fn the_byte_estimate_counts_both_images_the_names_and_the_overhead() {
        let mk = |before: Option<Vec<RivetValue>>, after: Option<Vec<RivetValue>>| ChangeEvent {
            op: ChangeOp::Update,
            schema: "sch".into(),
            table: "tab".into(),
            before,
            after,
            position: Position::new(serde_json::json!({})),
            committed: false,
            image_names: None,
            seq: 0,
            poison: None,
            row_id: None,
            before_names: None,
            before_poison: None,
            image_labels: None,
            image_types: None,
        };
        let empty = mk(None, None).estimated_bytes();
        assert_eq!(
            empty,
            std::mem::size_of::<ChangeEvent>() + 3 + 3,
            "an empty event still costs the struct itself — charging only the \
             PAYLOAD is how this estimate came to under-count a real event 12.7x, \
             which made `RIVET_CDC_MAX_TX_BYTES: 2 GiB` mean ~25 GiB of memory"
        );

        let mut poisoned = mk(None, None);
        poisoned.poison = Some("x".repeat(7));
        assert_eq!(poisoned.estimated_bytes(), empty + 7);
        poisoned.before_poison = Some("y".repeat(11));
        assert_eq!(poisoned.estimated_bytes(), empty + 7 + 11);
        poisoned.row_id = Some("z".repeat(13));
        assert_eq!(poisoned.estimated_bytes(), empty + 7 + 11 + 13);

        let mut positioned = mk(None, None);
        positioned.position = Position::new(serde_json::json!({ "lsn": "0/16B2E00" }));
        let mut resident = cdc::ResidentBytes::default();
        resident.add(&positioned);
        assert!(
            resident.bytes() > empty + 400,
            "a position is charged where it enters the buffer: a one-key JSON object costs a whole BTreeMap node"
        );
        let after_one = resident.bytes();
        let sibling = positioned.clone();
        resident.add(&sibling);
        assert_eq!(
            resident.bytes(),
            after_one + sibling.estimated_bytes(),
            "an event sharing the previous event's position adds its own bytes only"
        );
        let mut apart = sibling.clone();
        apart.position = Position::new(serde_json::json!({ "lsn": "0/16B2E00" }));
        resident.add(&apart);
        assert!(
            resident.bytes() > after_one + 2 * sibling.estimated_bytes() + 400,
            "an equal position held in another allocation is charged again"
        );
        resident.reset();
        assert_eq!(resident.bytes(), 0);
        resident.add(&sibling);
        assert_eq!(
            resident.bytes(),
            after_one,
            "after a reset the next position is charged again"
        );

        let names: std::sync::Arc<[String]> =
            std::sync::Arc::from(["alpha", "beta"].map(String::from).to_vec());
        let mut exclusive = mk(None, None);
        exclusive.image_names = Some(names.clone());
        drop(names);
        let solo = exclusive.estimated_bytes();
        assert!(
            solo > empty + 2 * std::mem::size_of::<String>(),
            "an Arc held by ONE event is that event's memory and must be charged"
        );

        let shared: std::sync::Arc<[String]> =
            std::sync::Arc::from(["alpha", "beta"].map(String::from).to_vec());
        let many: Vec<ChangeEvent> = (0..8)
            .map(|_| {
                let mut e = mk(None, None);
                e.image_names = Some(shared.clone());
                e
            })
            .collect();
        assert!(
            many[0].estimated_bytes() < solo,
            "the SAME names shared across events must cost each of them less than \
             an exclusive copy — charging in full would over-count by the \
             transaction's length, which is the opposite error and just as wrong"
        );

        let mut slack = Vec::with_capacity(1024);
        slack.extend_from_slice(&[b'x'; 600]);
        assert!(
            slack.capacity() > slack.len(),
            "the fixture must carry slack"
        );
        let with_slack = mk(None, Some(vec![RivetValue::Bytes(slack)])).estimated_bytes();
        let exact = mk(None, Some(vec![RivetValue::Bytes(vec![b'x'; 600])])).estimated_bytes();
        assert!(
            with_slack >= exact + 300,
            "resident must charge the CAPACITY ({with_slack} vs exact {exact}) — \
             len-charging is how a 256 MiB budget held ~512 MiB of documents"
        );

        let flat = mk(None, Some(vec![RivetValue::Int(1)])).estimated_bytes();
        let arr = mk(
            None,
            Some(vec![RivetValue::Array(vec![RivetValue::Int(1); 100])]),
        )
        .estimated_bytes();
        assert!(
            arr > flat + 100 * std::mem::size_of::<RivetValue>(),
            "an array's SLOTS cost as much as any other Vec's — PostgreSQL is the \
             engine that produces them and the one whose budget was blind to them"
        );

        let one = vec![RivetValue::Int(1)];
        let b_only = mk(Some(one.clone()), None).estimated_bytes();
        let a_only = mk(None, Some(one.clone())).estimated_bytes();
        let both = mk(Some(one.clone()), Some(one.clone())).estimated_bytes();
        assert_eq!(b_only, a_only, "the two images are weighed the same way");
        assert!(b_only > empty, "a value must add to the estimate");
        assert_eq!(
            both - empty,
            2 * (b_only - empty),
            "both images are SUMMED — dropping either, or folding them with `*`, \
             makes the sink's memory ceiling describe a different event"
        );

        let two = mk(None, Some(vec![RivetValue::Int(1), RivetValue::Int(2)])).estimated_bytes();
        assert!(two > a_only, "the per-cell estimates are summed, not maxed");
    }
}

#[cfg(test)]
mod prior_run {
    use crate::source::cdc::PriorRun;

    /// `any` is the OR of the two kinds of evidence, over all four combinations.
    #[test]
    fn any_is_true_when_either_kind_of_evidence_was_found() {
        for (checkpoint, snapshot, any) in [
            (false, false, false),
            (true, false, true),
            (false, true, true),
            (true, true, true),
        ] {
            assert_eq!(
                PriorRun {
                    checkpoint,
                    snapshot
                }
                .any(),
                any,
                "checkpoint={checkpoint} snapshot={snapshot}"
            );
        }
    }
}

#[cfg(test)]
mod setup_hint_doc_pointers {
    /// cdc.md names the transaction caps and the opt-in spill the adapters actually read.
    #[test]
    fn cdc_reference_names_the_tx_caps_and_the_opt_in_spill() {
        let doc = std::fs::read_to_string(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/reference/cdc.md"),
        )
        .unwrap();
        for var in [
            "RIVET_CDC_MAX_TX_ROWS",
            "RIVET_CDC_MAX_TX_BYTES",
            "RIVET_CDC_SPILL_DIR",
        ] {
            assert!(doc.contains(var), "cdc.md must name {var}");
        }
        assert!(!doc.contains("Spilling oversized transactions to disk is roadmap"));
    }
}

#[cfg(test)]
mod setup_hint {
    use crate::source::cdc;

    const HINT: &str = "if this is a permissions/setup error: the engine needs a right";

    /// Both directions, because only the pair says anything.
    #[test]
    fn a_setup_hint_is_added_to_driver_errors_and_withheld_from_rivets_own_verdicts() {
        let driver = test_anyhow!("db error: ERROR: logical decoding requires wal_level >= lo");
        let wrapped = format!("{:#}", cdc::with_setup_hint(driver, HINT));
        assert!(
            wrapped.starts_with("if this is a permissions/setup error"),
            "an opaque driver error must keep its setup hint, or removing the wrap \
             from rivet's verdicts would silently take it from the case it exists \
             for. Got: {wrapped}"
        );

        let ours = cdc::checkpoint_identity::log_gap("pg cdc: slot 'x' is missing".into());
        let kept = format!("{:#}", cdc::with_setup_hint(ours, HINT));
        assert!(
            kept.starts_with("pg cdc: slot 'x' is missing"),
            "rivet's own verdict must LEAD. Prefixed, the operator reads a wal_level \
             troubleshooting line while `re-snapshot, the data is gone` sits past a \
             colon at the end. Got: {kept}"
        );
    }

    /// The hint is chosen by the error's code and by the step rivet named, never by the words of the message.
    #[test]
    fn the_setup_hint_is_chosen_by_code_and_by_the_named_step_never_by_words() {
        use crate::error::codes::{
            SOURCE_CDC_LOG_GAP, SOURCE_CDC_PREREQUISITE, SOURCE_QUERY_FAILED,
        };
        let hinted = |e: anyhow::Error| {
            format!("{:#}", cdc::with_setup_hint(e, HINT))
                .starts_with("if this is a permissions/setup error")
        };
        let refused = || test_anyhow!("permission denied for table t");
        for (code, want) in [
            (SOURCE_CDC_LOG_GAP, false),
            (SOURCE_CDC_PREREQUISITE, false),
            (SOURCE_QUERY_FAILED, true),
        ] {
            let stop = crate::error::coded(code, "oracle cdc: the words decide nothing");
            assert_eq!(hinted(stop), want, "{}", code.id);
        }
        assert!(hinted(test_anyhow!("pg cdc: words of a driver")));
        let named = || cdc::Step("pg cdc: reading pg_class".into());
        assert_eq!(named().to_string(), "pg cdc: reading pg_class");
        assert!(!hinted(refused().context(named())));
        assert!(!hinted(
            refused().context(named()).context("opening the stream")
        ));
        let io = std::io::Error::from(std::io::ErrorKind::NotFound);
        let failed = cdc::step_failed(&crate::error::NO_DRIVER, "mysql cdc: reading x", io);
        crate::error::assert_coded(&failed, "RIVET_SOURCE_QUERY_FAILED", 1);
        assert_eq!(failed.to_string(), "mysql cdc: reading x: entity not found");
        assert!(!hinted(failed));
        let unread = cdc::table_unreadable("pg", "t", "no right");
        assert!(!hinted(unread));
    }

    /// An error the next run may not meet names no setup step.
    #[test]
    fn an_error_that_clears_on_its_own_does_not_get_the_setup_hint() {
        use std::io::ErrorKind::{ConnectionReset, TimedOut};
        for kind in [ConnectionReset, TimedOut] {
            let passing = crate::test_stub::socket_failed(kind, "the socket");
            let raw = format!("{passing:#}");
            let said = crate::source::cdc::with_setup_hint(passing, HINT);
            assert_eq!(format!("{said:#}"), raw);
        }
        let lasting = crate::test_stub::socket_failed(std::io::ErrorKind::NotFound, "the socket");
        let said = crate::source::cdc::with_setup_hint(lasting, HINT);
        assert!(format!("{said:#}").starts_with(HINT));
    }

    #[test]
    fn a_failed_connect_does_not_get_the_setup_hint() {
        use crate::error::{ConnectCause, Said};
        let said = Said::of(&test_anyhow!("server does not support TLS"));
        let engine = crate::config::SourceType::Postgres;
        let url = "postgresql://u:p@h:1/d";
        let failed =
            crate::config::dial::source_dial_failed(engine, url, ConnectCause::TlsFailed, said);
        let told = failed.to_string();
        let e = cdc::with_setup_hint(failed, HINT);
        assert_eq!(format!("{e:#}"), told);
        assert!(!crate::error::retry::classify_error(&e).is_transient());
    }
}

#[cfg(test)]
mod engine_identity {
    use crate::config::SourceType;
    use crate::config::capability::{Capability, EngineCapabilities as _};
    use crate::source::cdc::{
        CdcConfig, CdcOpts, DrainMode, PeekBound, create_change_stream, source_type_from_url,
    };
    use crate::source::engine_interface::ReadsNothing;

    #[test]
    fn each_url_scheme_names_its_engine() {
        for (st, url) in [
            (SourceType::Mysql, "mysql://h/d"),
            (SourceType::Postgres, "postgresql://h/d"),
            (SourceType::Mssql, "sqlserver://h/d"),
            (SourceType::Oracle, "ORACLE://h/d"),
            (SourceType::Mongo, "mongodb+srv://h/d"),
        ] {
            assert_eq!(source_type_from_url(url).unwrap(), st, "{url}");
        }
        assert!(source_type_from_url("redis://h").is_err());
    }

    /// The first refusal of a stream opened on `engine` with the options of `asked`.
    fn refused(
        engine: SourceType,
        asked: SourceType,
        drain: DrainMode,
    ) -> (Option<&'static str>, String) {
        let cfg = CdcConfig {
            url: "mysql://h/d".into(),
            checkpoint: None,
            config_dir: std::path::PathBuf::from("."),
            drain,
            tls: None,
            opts: CdcOpts::of(asked, Vec::new()),
        };
        let got = create_change_stream(
            &ReadsNothing(crate::types::UnreadTypes(engine)),
            &cfg,
            &crate::source::engine_interface::NothingKept,
            PeekBound::Unbounded,
        );
        let err = got.err().expect("the test engine opens nothing");
        let code = err
            .downcast_ref::<crate::error::CodedError>()
            .map(|c| c.code());
        (code, format!("{err:#}"))
    }

    /// An engine opens a stream only for options of its own source type, asked after what the run may not do at all.
    #[test]
    fn an_engine_handed_the_options_of_another_is_refused_by_name() {
        let other = crate::error::codes::INTERNAL_SOURCE_INVARIANT.id;
        for engine in SourceType::ALL {
            for asked in SourceType::ALL {
                let (code, text) = refused(engine, asked, DrainMode::BoundedAtOpen);
                if engine == asked {
                    assert!(text.contains("the test engine reads nothing"), "{text}");
                    continue;
                }
                assert_eq!(code, Some(other), "{text}");
                assert_eq!(
                    text,
                    format!(
                        "{} cdc: the change stream was handed the knobs of a {} source",
                        engine.label(),
                        asked.label()
                    )
                );
                let continuous = asked.refusal(Capability::ContinuousCdc);
                let (code, _) = refused(engine, asked, DrainMode::from_until_current(false));
                assert_eq!(
                    code,
                    Some(continuous.map_or(other, |r| r.code.id)),
                    "{engine:?} {asked:?}"
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::source::cdc;
    use crate::source::cdc::value;

    /// A stream that stops at a delete is warned of with the engine's reason, and any other is not.
    #[test]
    fn a_stream_that_stops_at_a_delete_is_warned_of_by_its_reason() {
        let warned = |why: Option<String>| cdc::stopped_delete_warning("e", "dbo.t", why);
        assert_eq!(warned(None), None);
        assert_eq!(
            warned(Some("the reason".into())).expect("a warning"),
            "export 'e': the first delete in `dbo.t` stops the stream with \
             RIVET_SOURCE_CDC_PREREQUISITE: the reason. Inserts and updates are delivered as before."
        );
    }

    /// A successful open against a refused port is itself a failure of the assertion.
    #[test]
    #[should_panic(expected = "yet the open succeeded")]
    fn assert_names_refused_port_rejects_an_open_that_succeeded() {
        cdc::assert_names_refused_port(Ok(()), "h");
    }

    /// An error that does not lead with the refused port fails the assertion.
    #[test]
    #[should_panic(expected = "a refused port must be named first")]
    fn assert_names_refused_port_rejects_an_error_that_does_not_lead_with_the_port() {
        cdc::assert_names_refused_port(Err(test_anyhow!("boom")), "setup hint");
    }

    /// `--max-events` must not be able to WEDGE a checkpointed NDJSON run, and must still CAP.
    #[test]
    fn max_events_stops_at_the_first_boundary_past_the_cap_and_checkpoints_there() {
        use crate::config::SourceType;
        use crate::error::Result;
        use crate::source::cdc::{
            ChangeEvent, ChangeOp, ChangeStream, Position, ReadableColumns, RowImage, run,
        };
        use std::collections::VecDeque;

        struct Fake(VecDeque<ChangeEvent>);
        impl ChangeStream for Fake {
            fn engine(&self) -> SourceType {
                SourceType::Postgres
            }

            fn into_source(self: Box<Self>) -> Option<Box<dyn crate::source::Source>> {
                None
            }

            fn waiting(&mut self) -> Option<&mut dyn crate::source::cdc::Waiting> {
                None
            }
            fn next_change(&mut self) -> Option<Result<ChangeEvent>> {
                self.0.pop_front().map(Ok)
            }

            fn row_image(&mut self, _tables: &[String]) -> Result<RowImage> {
                Ok(RowImage::Whole)
            }

            fn retention_warnings(&mut self) -> Vec<String> {
                Vec::new()
            }

            fn ack(&mut self, _position: &Position) -> Result<()> {
                Ok(())
            }

            fn opened_keys(&self) -> &crate::source::cdc::OpenedKeys {
                &crate::source::cdc::OpenedKeys::NOT_READ
            }

            fn resolved_identity(&self, _configured: &str) -> Option<(String, String)> {
                None
            }

            fn readable_columns(&self, _configured: &str) -> Option<ReadableColumns> {
                None
            }

            fn drained_frontier(&self) -> Option<Position> {
                None
            }

            fn checkpoint_of(&self, position: &Position) -> Position {
                position.clone()
            }
        }
        let ev = |id: i64, committed: bool| ChangeEvent {
            op: ChangeOp::Insert,
            schema: "s".into(),
            table: "t".into(),
            before: None,
            after: Some(vec![crate::source::cdc::value::RivetValue::Int(id)]),
            position: Position::new(serde_json::json!({ "lsn": format!("{id:08X}") })),
            committed,
            image_names: None,
            seq: 0,
            poison: None,
            row_id: None,
            before_names: None,
            before_poison: None,
            image_labels: None,
            image_types: None,
        };
        let mut stream = Fake(
            [
                ev(1, false),
                ev(2, false),
                ev(3, true),
                ev(4, false),
                ev(5, false),
                ev(6, true),
            ]
            .into_iter()
            .collect(),
        );

        let dir = tempfile::tempdir().unwrap();
        let ckpt = dir.path().join("ck");
        run(&mut stream, Some(ckpt.clone()), Vec::new(), Some(2)).expect("run");

        assert!(
            ckpt.exists(),
            "a cap landing inside a transaction must still reach the boundary and \
             checkpoint — otherwise the next run resumes at the same place and the \
             export never progresses"
        );
        let saved = Position::load(&ckpt).expect("load").expect("some");
        assert_eq!(
            saved.0["lsn"], "00000003",
            "the cap must stop at tx1's COMMIT — 00000006 means it ran to the end of \
             the stream and capped nothing, 00000001/2 would mean it saved a \
             mid-transaction position"
        );
        assert_eq!(
            stream.0.len(),
            3,
            "tx2 must be left UNCONSUMED for the next run; draining it means the cap \
             stopped nothing"
        );
    }

    #[test]
    fn enrich_uses_the_qualified_schema_not_the_connection_default() {
        use crate::source::cdc::enrich_schema_and_table;
        assert_eq!(
            enrich_schema_and_table("otherdb.orders", Some("conndb")),
            ("otherdb".to_string(), "orders".to_string())
        );
        assert_eq!(
            enrich_schema_and_table("orders", Some("conndb")),
            ("conndb".to_string(), "orders".to_string())
        );
        assert_eq!(
            enrich_schema_and_table("orders", None),
            (String::new(), "orders".to_string())
        );
    }

    #[test]
    fn drain_mode_maps_the_config_bool_and_bounds() {
        use crate::source::cdc::DrainMode;
        assert_eq!(
            DrainMode::from_until_current(true),
            DrainMode::BoundedAtOpen
        );
        assert_eq!(DrainMode::from_until_current(false), DrainMode::Continuous);
        assert!(DrainMode::BoundedAtOpen.is_bounded());
        assert!(!DrainMode::Continuous.is_bounded());
    }

    /// Finding #43: `rivet init --mode cdc` scaffolds `checkpoint.
    #[test]
    fn corrupt_checkpoint_fails_loud_not_silently_absent() {
        let d = tempfile::tempdir().unwrap();
        let path = d.path().join("ck.json");
        std::fs::write(&path, b"{not valid json").unwrap();
        let err = Position::load(&path).unwrap_err();
        assert!(
            err.to_string().contains("corrupt or truncated"),
            "a corrupt checkpoint must fail loud, not read as absent: {err}"
        );
        assert_eq!(crate::error::classify_exit(&err), 5, "{err}");
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_SOURCE_CDC_CHECKPOINT_INVALID")
        );
        assert_eq!(
            err.to_string(),
            format!(
                "checkpoint '{}' is corrupt or truncated (not valid JSON: key must be a string \
                 at line 1 column 2) — refusing to silently treat it as absent and re-anchor \
                 CDC at 'current', which would permanently skip every change since the last \
                 checkpoint. Restore the file, or: {}",
                path.display(),
                checkpoint_identity::RECOVER
            )
        );

        assert!(
            Position::load(&d.path().join("absent.json"))
                .unwrap()
                .is_none()
        );
    }

    /// The source is told of a position only after the disk holds it.
    #[test]
    fn a_saved_checkpoint_is_on_the_disk_when_save_returns() {
        let d = tempfile::tempdir().unwrap();
        let path = d.path().join("o.ckpt");
        let pos = Position::new(serde_json::json!({"lsn": "0/10"}));
        let steps = crate::durable::steps_of(|| pos.save(&path).unwrap());
        let [bytes, name, names] = &steps[..] else {
            panic!("{steps:?}");
        };
        assert_eq!(bytes.0, "sync");
        assert_ne!(bytes.1, path, "the bytes are synced before the rename");
        assert_eq!(name, &("rename", path.clone()));
        assert_eq!(names, &("sync", d.path().to_path_buf()));
    }

    #[test]
    fn checkpoint_save_creates_missing_parent_directories() {
        let d = tempfile::tempdir().unwrap();
        let path = d.path().join("cdc").join("nested").join("orders.ckpt");
        let pos = Position::new(serde_json::json!({"file": "binlog.000001", "pos": 4}));
        pos.save(&path).expect("save must create parents");
        let loaded = Position::load(&path).unwrap().expect("roundtrip");
        assert_eq!(loaded.0["pos"], 4);
        let blocker = d.path().join("blocked");
        std::fs::write(&blocker, b"file").unwrap();
        let bad = blocker.join("x.ckpt");
        let err = pos.save(&bad).unwrap_err().to_string();
        assert!(
            err.contains("checkpoint directory"),
            "the failure must name the real cause: {err}"
        );
    }

    use crate::config::SourceType;
    use crate::error::Result;
    use crate::source::cdc::value::RivetValue;
    use crate::source::cdc::{
        ChangeEvent, ChangeOp, PeekBound, Position, PriorRun, ReadableColumns, ResidentBytes,
        RowImage, TxnSeq, checkpoint_identity, ensure_checkpoint_anchor, resumes_from,
        spill_dir_for, spill_dir_unless_off,
    };

    /// A peek asks for at least one row and at most what a 32-bit argument holds.
    #[test]
    fn a_peek_is_capped_to_a_32_bit_row_count() {
        let caps = [0, 500, usize::MAX].map(|n| PeekBound::Sized(n).rows_capped());
        assert_eq!(caps, [1, 500, 2_147_483_647]);
        assert_eq!(PeekBound::Unbounded.rows_capped(), 2_147_483_647);
    }

    #[test]
    fn ensure_anchor_missing_checkpoint_with_evidence_fails_loudly() {
        let d = tempfile::tempdir().unwrap();
        let missing = d.path().join("nonexistent.ckpt");
        for engine in [
            SourceType::Mysql,
            SourceType::Mssql,
            SourceType::Mongo,
            SourceType::Oracle,
        ] {
            let err = ensure_checkpoint_anchor(
                engine,
                Some(&missing),
                PriorRun {
                    checkpoint: false,
                    snapshot: true,
                },
                |_| Err(test_anyhow!("re-pinned")),
            )
            .expect_err("missing checkpoint + evidence must bail, not re-pin");
            let msg = err.to_string();
            assert!(
                msg.contains("prior-run evidence"),
                "{engine:?}: must explain the evidence: {msg}"
            );
            assert!(msg.ends_with(checkpoint_identity::RECOVER), "{msg}");
            assert_eq!(crate::error::classify_exit(&err), 5, "{engine:?}");
            assert_eq!(
                crate::error::error_code(&err),
                Some("RIVET_SOURCE_CDC_CHECKPOINT_INVALID"),
                "{engine:?}"
            );
        }
    }

    /// A first run has no position, and a held position is returned whatever ran before.
    #[test]
    fn a_position_is_asked_for_only_where_a_run_before_left_evidence() {
        let d = tempfile::tempdir().unwrap();
        let ckpt = d.path().join("c.ckpt");
        let asked = |snapshot: bool| {
            let checkpoint = ckpt.exists();
            let prior = PriorRun {
                checkpoint,
                snapshot,
            };
            resumes_from(SourceType::Mysql, &ckpt, prior)
        };
        assert!(asked(false).unwrap().is_none());
        assert!(asked(true).is_err());
        let held = Position::new(serde_json::json!({"file": "b.1", "pos": 4}));
        held.save(&ckpt).unwrap();
        for snapshot in [false, true] {
            assert_eq!(asked(snapshot).unwrap().as_ref(), Some(&held));
        }
    }

    fn framer_ev(id: i64) -> cdc::ChangeEvent {
        cdc::ChangeEvent {
            op: cdc::ChangeOp::Insert,
            schema: "public".into(),
            table: "orders".into(),
            before: None,
            after: Some(vec![RivetValue::Int(id)]),
            position: Position::new(serde_json::json!({ "lsn": "stale" })),
            committed: false,
            image_names: None,
            seq: 0,
            poison: None,
            row_id: None,
            before_names: None,
            before_poison: None,
            image_labels: None,
            image_types: None,
        }
    }

    /// #158: the shared transaction close — commit position on ALL, committed on the LAST only.
    #[test]
    fn txn_framer_close_group_marks_only_the_last_committed() {
        let commit = Position::new(serde_json::json!({ "lsn": "COMMIT" }));

        let mut g: Vec<cdc::ChangeEvent> = (0..4).map(framer_ev).collect();
        cdc::TxnFramer::close_group(&mut g, &commit);
        assert!(g.iter().all(|e| e.position == commit), "commit on all");
        assert_eq!(
            g.iter().map(|e| e.committed).collect::<Vec<_>>(),
            vec![false, false, false, true],
            "only the last event of a transaction is committed"
        );

        let mut one = vec![framer_ev(9)];
        cdc::TxnFramer::close_group(&mut one, &commit);
        assert!(one[0].committed && one[0].position == commit);

        let c1 = Position::new(serde_json::json!({ "lsn": "C1" }));
        let c2 = Position::new(serde_json::json!({ "lsn": "C2" }));
        let mut a: Vec<cdc::ChangeEvent> = (0..2).map(framer_ev).collect();
        let mut b: Vec<cdc::ChangeEvent> = (0..3).map(framer_ev).collect();
        cdc::TxnFramer::close_group(&mut a, &c1);
        cdc::TxnFramer::close_group(&mut b, &c2);
        assert_eq!(a.iter().filter(|e| e.committed).count(), 1);
        assert_eq!(b.iter().filter(|e| e.committed).count(), 1);
        assert!(a.iter().all(|e| e.position == c1));
        assert!(b.iter().all(|e| e.position == c2));

        let mut empty: Vec<cdc::ChangeEvent> = Vec::new();
        cdc::TxnFramer::close_group(&mut empty, &commit);
        assert!(empty.is_empty());
    }

    /// Mongo's named single-event-commit model.
    #[test]
    fn txn_framer_single_event_commit_marks_the_event() {
        let mut e = framer_ev(1);
        assert!(!e.committed);
        cdc::TxnFramer::single_event_commit(&mut e);
        assert!(e.committed);
    }

    #[test]
    fn txn_seq_ordinals_reset_when_commit_position_changes() {
        let mut ts = TxnSeq::default();
        let pa = Position::new(serde_json::json!({ "lsn": "A" }));
        let pb = Position::new(serde_json::json!({ "lsn": "B" }));
        let seqs: Vec<u64> = [&pa, &pa, &pa, &pb, &pb]
            .iter()
            .map(|p| ts.next(p))
            .collect();
        assert_eq!(seqs, vec![0, 1, 2, 0, 1]);

        assert_eq!(ts.next(&pb), 2);
        assert_eq!(
            ts.next(&Position::new(serde_json::json!({ "lsn": "C" }))),
            0
        );
    }

    struct OneShot(Option<cdc::ChangeEvent>);
    impl cdc::ChangeStream for OneShot {
        fn engine(&self) -> crate::config::SourceType {
            crate::config::SourceType::Postgres
        }

        fn into_source(self: Box<Self>) -> Option<Box<dyn crate::source::Source>> {
            None
        }

        fn waiting(&mut self) -> Option<&mut dyn crate::source::cdc::Waiting> {
            None
        }
        fn next_change(&mut self) -> Option<Result<cdc::ChangeEvent>> {
            self.0.take().map(Ok)
        }

        fn row_image(&mut self, _tables: &[String]) -> Result<RowImage> {
            Ok(RowImage::Whole)
        }

        fn retention_warnings(&mut self) -> Vec<String> {
            Vec::new()
        }

        fn ack(&mut self, _position: &Position) -> Result<()> {
            Ok(())
        }

        fn opened_keys(&self) -> &crate::source::cdc::OpenedKeys {
            &crate::source::cdc::OpenedKeys::NOT_READ
        }

        fn resolved_identity(&self, _configured: &str) -> Option<(String, String)> {
            None
        }

        fn readable_columns(&self, _configured: &str) -> Option<ReadableColumns> {
            None
        }

        fn drained_frontier(&self) -> Option<Position> {
            None
        }

        fn checkpoint_of(&self, position: &Position) -> Position {
            position.clone()
        }
    }

    fn poison_event(table: &str) -> cdc::ChangeEvent {
        cdc::ChangeEvent {
            op: cdc::ChangeOp::Update,
            schema: "public".into(),
            table: table.into(),
            before: None,
            after: Some(vec![RivetValue::Bytes(b"unchanged-toast-datum".to_vec())]),
            position: Position::new(serde_json::json!({ "lsn": "0/ABC" })),
            committed: true,
            image_names: None,
            seq: 0,
            poison: Some(
                "pg cdc: public.orders: column [big] unchanged-TOAST — REPLICA IDENTITY FULL"
                    .into(),
            ),
            row_id: None,
            before_names: None,
            before_poison: None,
            image_labels: None,
            image_types: None,
        }
    }

    #[test]
    fn ndjson_run_raises_poison_for_a_captured_table() {
        let mut s = OneShot(Some(poison_event("orders")));
        let err = cdc::run(&mut s, None, vec!["orders".into()], None)
            .expect_err("captured poison must bail");
        assert!(
            format!("{err:#}").contains("REPLICA IDENTITY FULL"),
            "got: {err:#}"
        );
    }

    /// A stream of events that records every position it is acked at.
    struct Acked(std::collections::VecDeque<cdc::ChangeEvent>, Vec<String>);
    impl cdc::ChangeStream for Acked {
        fn engine(&self) -> crate::config::SourceType {
            crate::config::SourceType::Postgres
        }

        fn into_source(self: Box<Self>) -> Option<Box<dyn crate::source::Source>> {
            None
        }
        fn waiting(&mut self) -> Option<&mut dyn crate::source::cdc::Waiting> {
            None
        }
        fn next_change(&mut self) -> Option<Result<cdc::ChangeEvent>> {
            self.0.pop_front().map(Ok)
        }

        fn ack(&mut self, position: &Position) -> Result<()> {
            self.1
                .push(position.json()["lsn"].as_str().unwrap().to_string());
            Ok(())
        }

        fn row_image(&mut self, _tables: &[String]) -> Result<RowImage> {
            Ok(RowImage::Whole)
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

        fn readable_columns(&self, _configured: &str) -> Option<ReadableColumns> {
            None
        }

        fn drained_frontier(&self) -> Option<Position> {
            None
        }

        fn checkpoint_of(&self, position: &Position) -> Position {
            position.clone()
        }
    }

    /// One clean event on `table` at `lsn`.
    fn event_at(table: &str, lsn: &str, committed: bool) -> cdc::ChangeEvent {
        cdc::ChangeEvent {
            position: Position::new(serde_json::json!({ "lsn": lsn })),
            committed,
            poison: None,
            ..poison_event(table)
        }
    }

    /// The stdout driver acks once, at the last commit boundary it passed.
    #[test]
    fn the_ndjson_driver_acks_the_last_commit_it_emitted_or_passed() {
        let drain = |events: Vec<cdc::ChangeEvent>, max: Option<usize>| {
            let mut s = Acked(events.into(), Vec::new());
            cdc::run(&mut s, None, vec!["orders".into()], max).expect("a clean drain");
            s.1
        };
        assert_eq!(
            drain(
                vec![
                    event_at("orders", "0/1", true),
                    event_at("orders", "0/2", false),
                    event_at("orders", "0/3", true),
                ],
                None
            ),
            ["0/3"]
        );
        assert_eq!(
            drain(
                vec![
                    event_at("orders", "0/1", true),
                    event_at("other", "0/2", true)
                ],
                None
            ),
            ["0/2"],
            "a commit on an unlisted table is a boundary too"
        );
        assert_eq!(
            drain(
                vec![
                    event_at("orders", "0/1", true),
                    event_at("orders", "0/2", true)
                ],
                Some(1)
            ),
            ["0/1"],
            "the cap stops the drain, and the ack, at the first commit"
        );
        assert!(
            drain(vec![event_at("orders", "0/1", false)], None).is_empty(),
            "an open transaction is never acked"
        );
        assert!(drain(vec![event_at("orders", "0/1", true)], Some(0)).is_empty());
    }

    /// A drain that fails still acks what it printed, and reports the failure.
    #[test]
    fn the_ndjson_driver_acks_what_it_printed_before_a_failure() {
        let mut s = Acked(
            vec![event_at("orders", "0/1", true), poison_event("orders")].into(),
            Vec::new(),
        );
        cdc::run(&mut s, None, vec!["orders".into()], None).expect_err("the poison");
        assert_eq!(s.1, ["0/1"]);
    }

    /// The stdout driver moves the checkpoint past everything a drained stream read, and leaves it at the last commit when the cap stopped it, the stream names no such position or the image went partial.
    #[test]
    fn the_ndjson_driver_checkpoints_the_drained_end() {
        let dir = tempfile::tempdir().unwrap();
        let ck = dir.path().join("ck.json");
        let end = || Some(Position::new(serde_json::json!({ "lsn": "0/FF" })));
        let run = |events: &[&str], max, frontier, images: &[RowImage]| {
            let _ = std::fs::remove_file(&ck);
            let events: Vec<_> = events.iter().map(|l| event_at("orders", l, true)).collect();
            let mut s = Ending {
                events: events.into(),
                images: images.to_vec().into(),
                frontier,
            };
            let out = cdc::run(&mut s, Some(ck.clone()), vec!["orders".into()], max);
            let at = Position::load(&ck)
                .unwrap()
                .map(|p| p.json()["lsn"].clone());
            (out, at.map(|l| l.as_str().unwrap().to_string()))
        };
        let clean = |events: &[&str], max, frontier| {
            let (out, at) = run(events, max, frontier, &[]);
            out.expect("a clean drain");
            at
        };
        assert_eq!(clean(&[], None, end()).as_deref(), Some("0/FF"), "idle");
        assert_eq!(clean(&["0/1"], None, end()).as_deref(), Some("0/FF"));
        assert_eq!(
            clean(&["0/1", "0/2"], Some(1), end()).as_deref(),
            Some("0/1"),
            "the cap left a change unread"
        );
        assert_eq!(clean(&["0/1"], None, None).as_deref(), Some("0/1"));
        assert_eq!(clean(&[], None, None), None);
        let partial = RowImage::Partial { why: "cut".into() };
        let (out, at) = run(&["0/1"], None, end(), &[RowImage::Whole, partial]);
        out.expect_err("an image that went partial while the drain ran");
        assert_eq!(at.as_deref(), Some("0/1"), "not past what was printed");
    }

    /// A stream with a scripted image verdict per question (whole once they run out) and drained end.
    struct Ending {
        events: std::collections::VecDeque<cdc::ChangeEvent>,
        images: std::collections::VecDeque<RowImage>,
        frontier: Option<Position>,
    }
    impl cdc::ChangeStream for Ending {
        fn engine(&self) -> crate::config::SourceType {
            crate::config::SourceType::Mysql
        }

        fn into_source(self: Box<Self>) -> Option<Box<dyn crate::source::Source>> {
            None
        }

        fn waiting(&mut self) -> Option<&mut dyn crate::source::cdc::Waiting> {
            None
        }
        fn next_change(&mut self) -> Option<Result<cdc::ChangeEvent>> {
            self.events.pop_front().map(Ok)
        }

        fn row_image(&mut self, _tables: &[String]) -> Result<RowImage> {
            Ok(self.images.pop_front().unwrap_or(RowImage::Whole))
        }

        fn retention_warnings(&mut self) -> Vec<String> {
            Vec::new()
        }

        fn ack(&mut self, _position: &Position) -> Result<()> {
            Ok(())
        }

        fn opened_keys(&self) -> &crate::source::cdc::OpenedKeys {
            &crate::source::cdc::OpenedKeys::NOT_READ
        }

        fn resolved_identity(&self, _configured: &str) -> Option<(String, String)> {
            None
        }

        fn readable_columns(&self, _configured: &str) -> Option<ReadableColumns> {
            None
        }

        fn drained_frontier(&self) -> Option<Position> {
            self.frontier.clone()
        }

        fn checkpoint_of(&self, position: &Position) -> Position {
            position.clone()
        }
    }

    /// A stream of events with a fixed open-time image verdict.
    struct Imaged(std::collections::VecDeque<cdc::ChangeEvent>, cdc::RowImage);
    impl cdc::ChangeStream for Imaged {
        fn engine(&self) -> crate::config::SourceType {
            crate::config::SourceType::Mysql
        }

        fn into_source(self: Box<Self>) -> Option<Box<dyn crate::source::Source>> {
            None
        }

        fn row_image(&mut self, _tables: &[String]) -> Result<cdc::RowImage> {
            Ok(self.1.clone())
        }
        fn waiting(&mut self) -> Option<&mut dyn crate::source::cdc::Waiting> {
            None
        }
        fn next_change(&mut self) -> Option<Result<cdc::ChangeEvent>> {
            self.0.pop_front().map(Ok)
        }

        fn retention_warnings(&mut self) -> Vec<String> {
            Vec::new()
        }

        fn ack(&mut self, _position: &Position) -> Result<()> {
            Ok(())
        }

        fn opened_keys(&self) -> &crate::source::cdc::OpenedKeys {
            &crate::source::cdc::OpenedKeys::NOT_READ
        }

        fn resolved_identity(&self, _configured: &str) -> Option<(String, String)> {
            None
        }

        fn readable_columns(&self, _configured: &str) -> Option<ReadableColumns> {
            None
        }

        fn drained_frontier(&self) -> Option<Position> {
            None
        }

        fn checkpoint_of(&self, position: &Position) -> Position {
            position.clone()
        }
    }

    /// One update on `table` naming four columns and carrying `n` values in its after image.
    fn named_update(table: &str, lsn: &str, n: usize) -> cdc::ChangeEvent {
        cdc::ChangeEvent {
            after: Some(
                (0..i64::try_from(n).unwrap())
                    .map(RivetValue::Int)
                    .collect(),
            ),
            image_names: Some(std::sync::Arc::from(
                ["id", "a", "b", "c"].map(String::from).to_vec(),
            )),
            ..event_at(table, lsn, true)
        }
    }

    /// An update on `orders` with a whole four-value after image and a before image of `n` values named by `names` (the event's own four names when `None`).
    fn update_with_before(n: usize, names: Option<&[&str]>) -> cdc::ChangeEvent {
        cdc::ChangeEvent {
            before: Some(
                (0..i64::try_from(n).unwrap())
                    .map(RivetValue::Int)
                    .collect(),
            ),
            before_names: names
                .map(|v| std::sync::Arc::from(v.iter().map(|s| s.to_string()).collect::<Vec<_>>())),
            ..named_update("orders", "0/1", 4)
        }
    }

    /// A before image short of its names is refused by code with no line and no checkpoint.
    #[test]
    fn the_ndjson_driver_refuses_a_partial_before_image_and_prints_a_named_or_whole_one() {
        let drive = |ev: cdc::ChangeEvent| {
            let dir = tempfile::tempdir().unwrap();
            let ck = dir.path().join("ck.json");
            let mut s = Imaged(vec![ev].into(), cdc::RowImage::Whole);
            let out = cdc::run(&mut s, Some(ck.clone()), vec!["orders".into()], None);
            (out, ck.exists(), s.0.len())
        };
        let (out, ckpt, left) = drive(update_with_before(1, None));
        let err = out.expect_err("a before image of 1 value under 4 names is partial");
        assert!(
            format!("{err:#}").contains("a row image carries 1 value(s) under 4 column name(s)"),
            "got: {err:#}"
        );
        assert_eq!(
            crate::error::code_of(&err),
            Some(crate::error::codes::SOURCE_CDC_PREREQUISITE)
        );
        assert!(!ckpt, "the checkpoint must not move past a refused event");
        assert_eq!(left, 0, "the event was consumed and refused");
        let (out, ckpt, _) = drive(update_with_before(1, Some(&["id"])));
        assert!(
            out.is_ok() && ckpt,
            "a key-only before image named by before_names prints: {out:?}"
        );
        let (out, ckpt, _) = drive(update_with_before(4, None));
        assert!(out.is_ok() && ckpt, "a whole before image prints: {out:?}");
        let (out, _, _) = drive(update_with_before(3, Some(&["id"])));
        assert!(
            out.is_err(),
            "a before image wider than its own names is refused"
        );
    }

    /// The stdout driver refuses a partial image by code, acks nothing, and leaves the checkpoint file unwritten.
    #[test]
    fn the_ndjson_driver_refuses_a_partial_image_by_code_and_keeps_the_checkpoint() {
        let dir = tempfile::tempdir().unwrap();
        let ck = dir.path().join("ck.json");
        let mut s = Imaged(
            vec![named_update("orders", "0/1", 1)].into(),
            cdc::RowImage::Whole,
        );
        let err = cdc::run(&mut s, Some(ck.clone()), vec!["orders".into()], None)
            .expect_err("a partial image must stop the run");
        let text = format!("{err:#}");
        assert!(
            text.contains("a row image carries 1 value(s) under 4 column name(s)")
                && text.contains("a PARTIAL image")
                && text.contains(crate::source::cdc::checkpoint_identity::RECOVER),
            "got: {text}"
        );
        assert_eq!(
            crate::error::code_of(&err),
            Some(crate::error::codes::SOURCE_CDC_PREREQUISITE)
        );
        assert!(
            !ck.exists(),
            "the checkpoint must not move past a refused event"
        );
    }

    /// Whole images, partial images of an unlisted table and key-only deletes print as before.
    #[test]
    fn the_ndjson_driver_still_prints_whole_unlisted_and_key_only_images() {
        let drained = |events: Vec<cdc::ChangeEvent>, image: cdc::RowImage| {
            let mut s = Imaged(events.into(), image);
            let out = cdc::run(&mut s, None, vec!["orders".into()], None);
            assert!(out.is_ok(), "got: {out:?}");
            s.0.len()
        };
        assert_eq!(
            drained(vec![named_update("orders", "0/1", 4)], cdc::RowImage::Whole),
            0
        );
        assert_eq!(
            drained(vec![named_update("other", "0/1", 1)], cdc::RowImage::Whole),
            0
        );
        assert_eq!(
            drained(
                vec![named_update("orders", "0/1", 4)],
                cdc::RowImage::KeyOnlyDeletes { why: "k".into() }
            ),
            0
        );
    }

    /// A partial open-time verdict stops the run before any event is read.
    #[test]
    fn the_ndjson_driver_refuses_a_partial_open_time_image_before_reading() {
        let mut s = Imaged(
            vec![named_update("orders", "0/1", 4)].into(),
            cdc::RowImage::Partial {
                why: "binlog_row_image = MINIMAL".into(),
            },
        );
        let err = cdc::run(&mut s, None, vec!["orders".into()], None).expect_err("partial");
        assert!(
            format!("{err:#}").contains("binlog_row_image = MINIMAL"),
            "got: {err:#}"
        );
        assert_eq!(
            crate::error::code_of(&err),
            Some(crate::error::codes::SOURCE_CDC_PREREQUISITE)
        );
        assert_eq!(s.0.len(), 1, "no event was consumed");
    }

    /// A declared key column is found by exact or case-folded name; the first missing one is named.
    #[test]
    fn an_undeclared_key_column_is_named_and_a_case_folded_one_is_found() {
        let cols: Vec<crate::types::TypeMapping> = ["ID", "code"]
            .iter()
            .map(|n| crate::types::TypeMapping {
                column_name: n.to_string(),
                source_native_type: "bigint".into(),
                rivet_type: crate::types::RivetType::Int64,
                arrow_type: None,
                fidelity: crate::types::TypeFidelity::Exact,
                nullable: true,
                warnings: vec![],
                delivery: crate::types::Delivery::Native,
                refusal: None,
                once_probed_as: None,
                number: None,
            })
            .collect();
        let k = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        assert_eq!(cdc::undeclared_key_column(&k(&["id", "code"]), &cols), None);
        assert_eq!(cdc::undeclared_key_column(&k(&[]), &cols), None);
        assert_eq!(
            cdc::undeclared_key_column(&k(&["code", "sku", "x"]), &cols),
            Some("sku")
        );
    }

    /// The resident cost counts an event's own old-image names, row id and old-image poison.
    #[test]
    fn estimated_bytes_counts_before_names_row_id_and_before_poison() {
        let bare = cdc::ChangeEvent {
            op: cdc::ChangeOp::Update,
            schema: "public".into(),
            table: "t".into(),
            before: Some(vec![RivetValue::Int(1)]),
            after: Some(vec![RivetValue::Int(2)]),
            position: Position::new(serde_json::json!({ "lsn": "0/ABC" })),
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
        let base = bare.estimated_bytes();
        let names = cdc::ChangeEvent {
            before_names: Some(vec!["identifier".to_string()].into()),
            ..bare.clone()
        };
        assert_eq!(
            names.estimated_bytes(),
            base + std::mem::size_of::<String>() + "identifier".len()
        );
        let shared = names.before_names.clone();
        assert_eq!(
            names.estimated_bytes(),
            base + usize::midpoint(std::mem::size_of::<String>(), "identifier".len()),
            "an Arc held twice charges each holder half"
        );
        drop(shared);
        for (image_names, image_types) in [
            (Some(vec!["identifier".to_string()].into()), None),
            (None, Some(vec!["identifier".to_string()].into())),
        ] {
            let one = cdc::ChangeEvent {
                image_names,
                image_types,
                ..bare.clone()
            };
            assert_eq!(
                one.estimated_bytes(),
                base + std::mem::size_of::<String>() + "identifier".len()
            );
        }
        let ids = cdc::ChangeEvent {
            row_id: Some("AAAVrg".into()),
            before_poison: Some("bad".into()),
            ..bare
        };
        assert_eq!(ids.estimated_bytes(), base + 6 + 3);
    }

    /// The resident cost counts each wire-label column's own size, its name and its labels, and shares an Arc between its holders.
    #[test]
    fn estimated_bytes_counts_image_labels_and_splits_a_shared_arc() {
        let bare = cdc::ChangeEvent {
            op: cdc::ChangeOp::Insert,
            schema: "public".into(),
            table: "t".into(),
            before: None,
            after: Some(vec![RivetValue::Int(2)]),
            position: Position::new(serde_json::json!({ "lsn": "0/ABC" })),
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
        let base = bare.estimated_bytes();
        let labels: std::sync::Arc<[value::WireLabels]> = vec![
            value::WireLabels {
                column: "mood".into(),
                labels: Some(vec!["a".into(), "bcd".into()]),
            },
            value::WireLabels {
                column: "xyz".into(),
                labels: None,
            },
        ]
        .into();
        let own = 2 * std::mem::size_of::<value::WireLabels>()
            + "mood".len()
            + "xyz".len()
            + 2 * std::mem::size_of::<String>()
            + "a".len()
            + "bcd".len();
        let ev = cdc::ChangeEvent {
            image_labels: Some(labels.clone()),
            image_types: None,
            ..bare
        };
        drop(labels);
        assert_eq!(ev.estimated_bytes(), base + own);
        let sibling = ev.clone();
        assert_eq!(
            ev.estimated_bytes(),
            base + own / 2,
            "an Arc held twice charges each holder half"
        );
        drop(sibling);
    }

    /// A key-only pre-image prints as carried, named by `before_columns`; a key move stays one update.
    #[test]
    fn an_ndjson_line_names_a_key_only_pre_image_and_does_not_split() {
        let ev = cdc::ChangeEvent {
            op: cdc::ChangeOp::Update,
            schema: "public".into(),
            table: "t".into(),
            before: Some(vec![RivetValue::Int(1)]),
            after: Some(vec![RivetValue::Bytes(b"a".to_vec()), RivetValue::Int(2)]),
            position: Position::new(serde_json::json!({ "lsn": "0/ABC" })),
            committed: true,
            image_names: Some(vec!["v".to_string(), "id".to_string()].into()),
            seq: 0,
            poison: None,
            row_id: None,
            before_names: Some(vec!["id".to_string()].into()),
            before_poison: None,
            image_labels: None,
            image_types: None,
        };
        assert_eq!(
            cdc::ndjson_line(&ev),
            serde_json::json!({
                "op": "update", "schema": "public", "table": "t",
                "before": [1], "before_columns": ["id"], "after": ["a", 2],
                "pos": { "lsn": "0/ABC" }, "seq": 0,
            })
        );
        let full = cdc::ChangeEvent {
            before_names: None,
            before_poison: None,
            image_labels: None,
            image_types: None,
            before: Some(vec![RivetValue::Bytes(b"a".to_vec()), RivetValue::Int(1)]),
            ..ev
        };
        assert!(cdc::ndjson_line(&full).get("before_columns").is_none());
    }

    /// The NDJSON driver prints the old image, so it raises the old image's deferred refusal too.
    #[test]
    fn ndjson_run_raises_an_old_image_poison_for_a_captured_table() {
        let mut ev = poison_event("orders");
        ev.before_poison = ev.poison.take();
        let mut s = OneShot(Some(ev));
        let err = cdc::run(&mut s, None, vec!["orders".into()], None)
            .expect_err("an old image NDJSON would print undecodable must bail");
        assert!(
            format!("{err:#}").contains("REPLICA IDENTITY FULL"),
            "got: {err:#}"
        );
    }

    #[test]
    fn ndjson_run_drops_poison_for_an_uncaptured_table() {
        let mut s = OneShot(Some(poison_event("audit_log")));
        cdc::run(&mut s, None, vec!["orders".into()], None)
            .expect("uncaptured poison must not bail the NDJSON run");
    }

    struct Forbidden;
    impl cdc::ChangeStream for Forbidden {
        fn engine(&self) -> crate::config::SourceType {
            crate::config::SourceType::Postgres
        }

        fn into_source(self: Box<Self>) -> Option<Box<dyn crate::source::Source>> {
            None
        }

        fn waiting(&mut self) -> Option<&mut dyn crate::source::cdc::Waiting> {
            None
        }
        fn next_change(&mut self) -> Option<Result<cdc::ChangeEvent>> {
            panic!("run must not poll the stream when --max-events 0");
        }

        fn row_image(&mut self, _tables: &[String]) -> Result<RowImage> {
            Ok(RowImage::Whole)
        }

        fn retention_warnings(&mut self) -> Vec<String> {
            Vec::new()
        }

        fn ack(&mut self, _position: &Position) -> Result<()> {
            Ok(())
        }

        fn opened_keys(&self) -> &crate::source::cdc::OpenedKeys {
            &crate::source::cdc::OpenedKeys::NOT_READ
        }

        fn resolved_identity(&self, _configured: &str) -> Option<(String, String)> {
            None
        }

        fn readable_columns(&self, _configured: &str) -> Option<ReadableColumns> {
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
    fn max_events_zero_is_a_true_no_op_never_polls_the_stream() {
        let mut s = Forbidden;
        cdc::run(&mut s, None, vec!["orders".into()], Some(0))
            .expect("--max-events 0 must be a clean no-op");
    }

    /// The metric's unit and the budget's unit are DIFFERENT, on purpose.
    #[test]
    fn payload_bytes_counts_values_and_estimated_bytes_counts_memory() {
        let mut ev = ChangeEvent {
            op: ChangeOp::Insert,
            schema: "s".into(),
            table: "t".into(),
            before: None,
            after: Some(vec![RivetValue::Int(1), RivetValue::Bytes(vec![b'x'; 100])]),
            position: Position::new(serde_json::json!({ "lsn": "0/1" })),
            committed: false,
            image_names: None,
            seq: 0,
            poison: None,
            row_id: None,
            before_names: None,
            before_poison: None,
            image_labels: None,
            image_types: None,
        };
        let payload = ev.payload_bytes();
        assert_eq!(
            payload,
            1 + 1 + 8 + 100,
            "payload = schema + table + the values' own bytes, nothing else"
        );
        assert!(
            ev.estimated_bytes() > payload,
            "an event's own resident cost is its values plus the struct that holds them"
        );
        let mut resident = ResidentBytes::default();
        resident.add(&ev);
        assert!(
            resident.bytes() > payload + 400,
            "buffered, the event costs its position too — if resident and payload \
             converge, one of them changed meaning and a metric or a budget is now lying"
        );
        let before = ev.payload_bytes();
        ev.position = Position::new(serde_json::json!({ "lsn": "0/FFFFFFFF", "extra": "x" }));
        assert_eq!(
            ev.payload_bytes(),
            before,
            "the commit position is bookkeeping, not data read from the source"
        );
    }

    /// Spilling is OPT-IN, and every resolved location is CONFIG-anchored.
    #[test]
    fn spilling_is_off_until_a_directory_is_named() {
        use std::path::Path;
        let cfg = Path::new("/etc/rivet");
        let guard = EnvGuard::unset(crate::host_env::EnvVar::CdcSpillDir);
        assert_eq!(
            spill_dir_for(Some(Path::new("/var/lib/rivet/cdc.json")), cfg),
            None,
            "an engine that spills only when asked was not asked"
        );
        assert_eq!(
            spill_dir_unless_off(Some(Path::new("/var/lib/rivet/cdc.json")), cfg),
            Some(Path::new("/var/lib/rivet/.rivet-spill").to_path_buf()),
            "an engine that spills by itself does so beside the checkpoint"
        );
        assert_eq!(
            spill_dir_unless_off(None, cfg),
            Some(Path::new("/etc/rivet/.rivet/spill").to_path_buf())
        );

        for off in ["0", "false", "FALSE", "off", "no", "  "] {
            guard.set(off);
            assert_eq!(
                spill_dir_for(None, cfg),
                None,
                "`RIVET_CDC_SPILL_DIR={off:?}` must mean OFF, not a directory of \
                 that name"
            );
            assert_eq!(
                spill_dir_unless_off(None, cfg).is_none(),
                !off.trim().is_empty(),
                "{off:?} turns off an engine's own spilling, an empty value does not"
            );
        }
        for on in ["1", " 1 ", "true", "yes", "ON"] {
            guard.set(on);
            assert_eq!(
                spill_dir_for(Some(Path::new("/var/lib/rivet/cdc.json")), cfg),
                Some(Path::new("/var/lib/rivet/.rivet-spill").to_path_buf()),
                "`{on:?}` is the switch, not a directory name"
            );
        }

        guard.set("1");
        assert_eq!(
            spill_dir_for(None, cfg),
            Some(Path::new("/etc/rivet/.rivet/spill").to_path_buf()),
        );

        guard.set("/mnt/big/spill");
        assert_eq!(
            spill_dir_for(Some(Path::new("/var/lib/rivet/cdc.json")), cfg),
            Some(Path::new("/mnt/big/spill").to_path_buf()),
        );
        assert_eq!(
            spill_dir_unless_off(None, cfg),
            Some(Path::new("/mnt/big/spill").to_path_buf()),
        );
        guard.set("spill-here");
        assert_eq!(
            spill_dir_for(None, cfg),
            Some(Path::new("/etc/rivet/spill-here").to_path_buf()),
            "a relative explicit path anchors to the CONFIG's directory"
        );
    }

    /// Save/restore one env var around a test that must read it.
    struct EnvGuard {
        key: crate::host_env::EnvVar,
        prior: Option<String>,
    }

    impl EnvGuard {
        fn unset(key: crate::host_env::EnvVar) -> Self {
            let prior = key.var().ok();
            crate::host_env::remove(key.name());
            Self { key, prior }
        }
        fn set(&self, v: &str) {
            crate::host_env::set(self.key.name(), v);
        }
    }

    impl Drop for EnvGuard {
        fn drop(&mut self) {
            match &self.prior {
                Some(v) => crate::host_env::set(self.key.name(), v),
                None => crate::host_env::remove(self.key.name()),
            }
        }
    }
}

#[cfg(test)]
mod error_code_tests {
    use crate::error::assert_coded;
    use crate::source::cdc;
    use crate::source::cdc::checkpoint_identity;

    /// The shared CDC seams: an unknown URL scheme, an unsafe table identifier, an unreadable table (the server's words kept), the undecodable seam, and a deferred cell poison.
    #[test]
    fn the_shared_cdc_refusals_carry_their_codes() {
        let err = cdc::source_type_from_url("foo://x").unwrap_err();
        assert_coded(&err, "RIVET_CONFIG_SOURCE_URL_INVALID", 1);
        let err = cdc::validate_table_ident("a;b").unwrap_err();
        assert_coded(&err, "RIVET_CONFIG_EXPORT_SOURCE_INVALID", 1);
        let err = cdc::table_unreadable("pg", "t", "permission denied for table t");
        assert_coded(&err, "RIVET_SOURCE_QUERY_FAILED", 1);
        assert_eq!(
            err.to_string(),
            "pg cdc: cannot read `t` (permission denied for table t); nothing was read or written."
        );
        let err = checkpoint_identity::undecodable("x".into());
        assert_coded(&err, "RIVET_SOURCE_CDC_UNDECODABLE", 5);
        let err = cdc::raise_deferred(&Some("column(s) [c] hold a value".into())).unwrap_err();
        assert_coded(&err, "RIVET_SOURCE_CDC_CELL_UNSUPPORTED", 5);
        assert!(cdc::raise_deferred(&None).is_ok());
    }
}

#[cfg(test)]
mod refused_port_assertion_tests {
    use crate::source::cdc;

    /// The setup-hint assertion fails on a hint that names no docs section, so a test that calls it cannot pass vacuously.
    #[test]
    #[should_panic(expected = "names no docs section")]
    fn the_setup_hint_assertion_fails_on_a_hint_without_a_docs_section() {
        cdc::assert_setup_hint("if this is a setup error: the engine needs a right");
    }

    /// The setup-hint assertion fails on a docs section that does not exist.
    #[test]
    #[should_panic(expected = "no heading 'Nowhere'")]
    fn the_setup_hint_assertion_fails_on_a_section_that_does_not_exist() {
        cdc::assert_setup_hint(
            "if this is a setup error: see the 'Nowhere' section of docs/reference/cdc.md",
        );
    }

    /// The refused-port assertion fails on an open that succeeded, so a cell that calls it cannot pass vacuously.
    #[test]
    #[should_panic(expected = "the open succeeded")]
    fn the_refused_port_assertion_fails_on_an_open_that_succeeded() {
        cdc::assert_names_refused_port(Ok(()), "hint");
    }
}

#[cfg(test)]
mod override_table_tests {
    use crate::source::catalog::scripted::{ScriptedCatalog, ScriptedSource};
    use crate::source::cdc;
    use crate::types::{ColumnOverrides, RivetType, SourceColumn, TypeMapping};

    fn table_source(mappings: Vec<TypeMapping>) -> ScriptedSource {
        ScriptedSource::over(
            ScriptedCatalog::default().mapping_with(move |_, overrides| {
                if overrides.is_empty() {
                    return Ok(mappings.clone());
                }
                crate::rivet_bail!(
                    crate::error::codes::SOURCE_OVERRIDE_WIRE_MISMATCH,
                    "the batch table refuses this pair"
                )
            }),
        )
    }

    fn numeric() -> TypeMapping {
        TypeMapping::from_source(
            &SourceColumn::simple("v", "numeric(10,2)", true),
            RivetType::Decimal {
                precision: 10,
                scale: 2,
            },
        )
    }

    fn declared(t: RivetType) -> ColumnOverrides {
        ColumnOverrides::from([("v".to_string(), t)])
    }

    /// An integer override over a numeric column goes to the batch table and is refused there; a string override and no override are not its pair.
    #[test]
    fn an_integer_override_over_a_numeric_is_the_batch_tables_pair_and_nothing_else_is() {
        use crate::error::assert_coded;
        let mut src = table_source(vec![numeric()]);
        let detected = vec![numeric()];
        let err = cdc::refuse_by_override_table(
            &mut src,
            &crate::sql::Statement::in_test("q"),
            &detected,
            &declared(RivetType::Int64),
        )
        .unwrap_err();
        assert_coded(&err, "RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH", 1);
        let err = cdc::stream_override_refusal(
            &mut src,
            &crate::sql::Statement::in_test("q"),
            &declared(RivetType::Int64),
        )
        .unwrap_err();
        assert_coded(&err, "RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH", 1);
        cdc::refuse_by_override_table(
            &mut src,
            &crate::sql::Statement::in_test("q"),
            &detected,
            &declared(RivetType::String),
        )
        .expect("a string override is not the table's pair");
        cdc::refuse_by_override_table(
            &mut src,
            &crate::sql::Statement::in_test("q"),
            &detected,
            &ColumnOverrides::new(),
        )
        .expect("no override is not the table's pair");
    }

    /// A stream refuses an override key that names its column in another case, as a batch export does; one that names no column of this table is another table's.
    #[test]
    fn a_stream_refuses_an_override_key_in_another_case() {
        let mut src = table_source(vec![numeric()]);
        let mut verdict = |key: &str| {
            let all = ColumnOverrides::from([(key.to_string(), RivetType::String)]);
            cdc::stream_override_refusal(&mut src, &crate::sql::Statement::in_test("q"), &all)
        };
        verdict("v").expect("the column as it is spelled");
        verdict("other").expect("a column of another table");
        let err = verdict("V").unwrap_err();
        crate::error::assert_coded(&err, "RIVET_CONFIG_COLUMN_OVERRIDE_CASE", 1);
        assert!(format!("{err:#}").contains("Spell the key `v`"), "{err:#}");
    }

    fn column(native: &str, t: RivetType) -> TypeMapping {
        TypeMapping::from_source(&SourceColumn::simple("v", native, true), t)
    }

    fn routed(m: TypeMapping, target: RivetType) -> bool {
        let mut src = table_source(vec![m.clone()]);
        cdc::refuse_by_override_table(
            &mut src,
            &crate::sql::Statement::in_test("q"),
            &[m],
            &declared(target),
        )
        .is_err()
    }

    /// A time override over a time delivered as text goes to the batch table; a text one and a plain time do not.
    #[test]
    fn a_time_override_over_a_time_delivered_as_text_is_the_batch_tables_pair() {
        use crate::types::{TextForm, TimeUnit};
        let us = RivetType::Time {
            unit: TimeUnit::Microsecond,
        };
        let beyond_day = || column("time", RivetType::String).with_text(TextForm::TimeBeyondDay);
        assert!(routed(beyond_day(), us.clone()));
        assert!(!routed(beyond_day(), RivetType::Text));
        assert!(!routed(column("time", us.clone()), us));
    }

    /// A json override goes to the batch table over a type whose text is never JSON, bytes and a MySQL TIME, and over nothing else.
    #[test]
    fn a_json_override_is_the_batch_tables_pair_only_over_text_that_is_never_json() {
        let time =
            column("time", RivetType::String).with_text(crate::types::TextForm::TimeBeyondDay);
        assert!(routed(column("date", RivetType::Date), RivetType::Json));
        assert!(routed(time.clone(), RivetType::Json));
        assert!(routed(column("bytea", RivetType::Binary), RivetType::Json));
        let array = RivetType::List {
            inner: Box::new(RivetType::Int32),
        };
        assert!(routed(column("_int4", array.clone()), RivetType::Json));
        assert!(!routed(column("_int4", array.clone()), RivetType::Text));
        let plain = RivetType::PlainList {
            inner: Box::new(RivetType::Int32),
        };
        assert!(routed(column("_int4", array), plain.clone()));
        assert!(routed(column("int4", RivetType::Int32), plain));
        assert!(!routed(column("date", RivetType::Date), RivetType::Text));
        assert!(!routed(time, RivetType::Text));
        for can_be_json in [
            column("int", RivetType::Int32),
            column("bool", RivetType::Bool),
            column("float", RivetType::Float64),
            column("varchar", RivetType::String),
        ] {
            let name = can_be_json.column_name.clone();
            assert!(!routed(can_be_json, RivetType::Json), "{name}");
        }
    }

    /// A json override over a SQL Server xml, CLR UDT or sql_variant goes to the batch table, and a text override over them does not.
    #[test]
    fn a_json_override_over_a_sql_server_xml_udt_or_sql_variant_is_the_batch_tables_pair() {
        for native in ["xml", "udt", "ssvariant"] {
            assert!(
                routed(column(native, RivetType::String), RivetType::Json),
                "{native}"
            );
            assert!(
                !routed(column(native, RivetType::String), RivetType::Text),
                "{native}"
            );
        }
    }
}

#[cfg(test)]
mod partial_image_refusal_tests {
    use crate::config::SourceType;
    use crate::source::cdc::{RowImage, refuse_a_partial_image};

    /// Only a partial image is refused, with the engine's label, the cause and the coded prerequisite class.
    #[test]
    fn only_a_partial_image_is_refused_before_the_stream_opens() {
        refuse_a_partial_image(SourceType::Mssql, RowImage::Whole).unwrap();
        refuse_a_partial_image(
            SourceType::Mysql,
            RowImage::KeyOnlyDeletes { why: "k".into() },
        )
        .unwrap();
        let err = refuse_a_partial_image(
            SourceType::Mssql,
            RowImage::Partial {
                why: "2 of 3 columns".into(),
            },
        )
        .unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_CDC_PREREQUISITE", 1);
        let said = format!("{err:#}");
        assert!(said.contains("2 of 3 columns"), "{said}");
        assert!(said.contains(SourceType::Mssql.label()), "{said}");
    }
}
