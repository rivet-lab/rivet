//! PostgreSQL CDC adapter — logical replication slot → canonical [`cdc::ChangeEvent`].

use crate::config::dial::postgres::{POSTGRES, Pg as _};
use crate::error::codes;
use crate::scalar::to_u32;
use anyhow::OrCode as _;
use std::collections::{HashMap, HashSet};

use postgres::Client;
use postgres::types::Type;
use serde_json::json;

use crate::config::TlsConfig;
use crate::connect::postgres::read_pinned_text;
use crate::error::Result;
use crate::source::cdc::tx_buffer::{Committed, SpooledTail, TxBuffer};
use crate::source::cdc::value::{RivetValue, decode_hex};
use crate::source::cdc::{
    ChangeEvent, ChangeOp, ChangeStream, DrainMode, Position, PriorRun, ReadableColumns,
};
use crate::source::postgres::arrow_convert;
use crate::source::postgres::column_grants;
use crate::source::postgres::date_text;
use crate::source::postgres::pgoutput::Assembler;
use crate::source::postgres::pgoutput_stream;
use crate::source::postgres::pgoutput_stream::{
    SlotRef, Wire, connect_watched, foreign_twin_test, keep_columns, wire_of,
};
use crate::source::postgres::publication;
use crate::source::postgres::retyped_text;
use crate::source::postgres::slot_move;
use crate::source::postgres::slot_retention;
use crate::source::postgres::table_names::TableNames;
use crate::source::postgres::td_line::{
    self, split_qualified_ident, split_top_level_commas, utf8_len,
};

/// What a PostgreSQL change stream asks of the server and the login, put before a start-up error rivet did not raise itself.
pub(crate) const PG_CDC_HINT: &str = "if this is a permissions/setup error: PostgreSQL CDC needs wal_level=logical and a role with the REPLICATION attribute — see the 'PostgreSQL — the logical slot' section of docs/reference/cdc.md";

/// How a PostgreSQL transaction buffer is named to the operator.
pub(crate) const TX_TERMS: crate::source::cdc::tx_buffer::TxTerms =
    crate::source::cdc::tx_buffer::TxTerms {
        tag: "pg",
        subject: "a single transaction",
        unit: "transaction",
        label: "pg-tx",
        repeats: " Expect this line once per peek until the sink acks past the commit: a \
                  slot peek does not consume, so an un-acked transaction is re-read (and \
                  re-spilled) on the next pass.",
        head: (usize::MAX, usize::MAX),
    };

/// What a PostgreSQL change stream does to a captured cell: a uuid in a text column printed as the server prints it.
pub(crate) const CELL_RULES: crate::source::cdc::value::CellRules =
    crate::source::cdc::value::CellRules {
        fix: |_, _, _| None,
        reprints: |native| native.eq_ignore_ascii_case("uuid"),
        text: server_text,
        text_is_utf8: false,
    };

/// The 16 bytes of a uuid as the server prints them, every other cell untouched.
fn server_text(v: crate::source::cdc::value::RivetValue) -> crate::source::cdc::value::RivetValue {
    match v {
        RivetValue::Bytes(b) => match <[u8; 16]>::try_from(b.as_slice()) {
            Ok(u) => seeded!(
                "cdc-uuid-text-one-spelling",
                RivetValue::Bytes(b),
                RivetValue::Bytes(crate::types::uuid36(&u).into_bytes())
            ),
            Err(_) => RivetValue::Bytes(b),
        },
        v @ (RivetValue::Null
        | RivetValue::Bool(_)
        | RivetValue::Int(_)
        | RivetValue::UInt(_)
        | RivetValue::Float(_)
        | RivetValue::DateTime(_)
        | RivetValue::TimeMicros(_)
        | RivetValue::TimeNanos(_)
        | RivetValue::Array(_)) => v,
    }
}

/// The type a column holds now: its label, the label of the type under its domains, whether batch delivers it as a list, whether it delivers it as text, and whether it is a list of text elements.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ColumnNow {
    label: String,
    base: String,
    list: bool,
    text: bool,
    text_elems: bool,
}

/// What a session decodes a type label by: each domain at its base, each other type someone created, each server-text array at `text`, the labels no catalog type holds, the type each column holds now, the base of each type name proven to mean what it meant at the write, and the slot its refusals name.
#[derive(Default, Clone, Debug)]
pub struct Domains {
    base: HashMap<String, String>,
    unresolved: std::collections::HashSet<String>,
    columns: HashMap<(String, String), HashMap<String, ColumnNow>>,
    non_domains: std::collections::HashSet<String>,
    proven: HashMap<String, String>,
    slot: String,
    /// Whether a change says the type each cell was written under: only a run whose columns can change under it needs it.
    says_types: bool,
    declared_text: crate::source::cdc::DeclaredText,
}

impl Domains {
    pub fn new() -> Self {
        Self::default()
    }

    /// The same knowledge for a run over `slot`: its refusals name the slot, and an unbounded run's changes name their types.
    fn on_slot(self, slot: &str, mode: DrainMode) -> Self {
        Self {
            slot: slot.to_string(),
            says_types: !mode.is_bounded(),
            ..self
        }
    }

    fn get(&self, label: &str) -> Option<&String> {
        self.base.get(label)
    }

    fn insert(&mut self, label: String, base: String) {
        self.base.insert(label, base);
    }

    fn is_server_text_array(&self, label: &str) -> bool {
        label.ends_with("[]") && self.get(label).map(String::as_str) == Some("text")
    }

    /// Whether any label met so far is a user's type or one the catalog does not hold.
    fn holds_user_types(&self) -> bool {
        !(self.base.is_empty() && self.non_domains.is_empty() && self.unresolved.is_empty())
    }

    /// Whether a label is a type someone created, whose name another type can take.
    fn names_user_type(&self, label: &str) -> bool {
        self.base.contains_key(label) || self.non_domains.contains(label)
    }

    fn reads_current(&self, label: &str) -> bool {
        self.names_user_type(label) || self.unresolved.contains(label)
    }

    fn current(&self, schema: &str, table: &str) -> Option<&HashMap<String, ColumnNow>> {
        self.columns.get(&(schema.to_string(), table.to_string()))
    }
}

impl<const N: usize> From<[(String, String); N]> for Domains {
    fn from(pairs: [(String, String); N]) -> Self {
        Self {
            base: pairs.into(),
            ..Self::default()
        }
    }
}

/// Polls a logical slot and yields canonical changes.
pub(crate) struct PgChangeStream {
    pub(super) client: Client,
    /// How the slot's changes are read, by its output plugin; taken while a batch is filled.
    wire: Option<Wire>,
    pub(super) slot: SlotReads,
    pub(super) scope: Scope,
    pub(super) window: Window,
    /// What decodes a cell of a text slot.
    cells: TextCells,
    /// Directory for an oversized transaction's spill, or `None` when the run has nowhere it knows is sized for it.
    spill_dir: Option<std::path::PathBuf>,
    /// The committed changes still being handed out.
    held: Committed,
    /// A TRUNCATE of a captured table, seen but NOT yet raised.
    truncated: Option<String>,
}

/// The slot a stream reads and how much of it one batch takes.
pub(super) struct SlotReads {
    pub(super) name: String,
    /// The export's checkpoint file, kept at the slot's position before every advance rivet makes.
    checkpoint: Option<std::path::PathBuf>,
    /// Wire budget per `peek` — the memory bound of the drain (O(batch), not O(total backlog)).
    pub(super) batch_limit: i32,
}

/// What the run captures, and what the names in its config mean on this server.
#[derive(Default)]
pub(super) struct Scope {
    /// The `table:` values this run captures — what a TRUNCATE is checked against before it is allowed to fail the run.
    pub(super) tables: Vec<String>,
    /// The schema each bare configured name resolves to through the search_path, read at open.
    pub(super) bare_schema: HashMap<String, String>,
    /// `columns_from: grants`: the columns each captured table may deliver, as the run resolved them.
    readable: Option<std::sync::Arc<HashMap<String, ReadableColumns>>>,
}

impl Scope {
    /// Whether the changes of `schema`.`table` are captured.
    pub(super) fn routes(&self, schema: &str, table: &str) -> bool {
        routes(&self.tables, &self.bare_schema, schema, table)
    }

    /// The columns the run may deliver of `schema`.`table`; `None` without `columns_from: grants` or for a table it does not capture.
    fn readable_of(&self, schema: &str, table: &str) -> Option<&[String]> {
        column_grants::readable_of(
            self.readable.as_deref()?,
            &self.tables,
            &self.bare_schema,
            schema,
            table,
        )
    }
}

/// How far the drain went, and where it stops.
#[derive(Default)]
pub(super) struct Window {
    /// Open-time COMMIT-LSN ceiling for a bounded run.
    pub(super) bound: Option<u64>,
    /// The nonce of the BARRIER this bounded run emitted at open, if it could.
    pub(super) barrier: Option<String>,
    /// Largest COMMIT LSN already yielded THIS run.
    pub(super) frontier: u64,
    /// Rendered LSN of the last frontier advance — the zero-yield release target.
    pub(super) frontier_text: Option<String>,
    /// COMMIT LSN of the last DATA-bearing transaction yielded and not yet covered by an ack.
    owed_through: Option<u64>,
    /// The last peek drained everything readable *from the current slot position*; moving the slot opens the drain again.
    pub(super) exhausted: bool,
}

/// What decodes a cell of a text slot: the types the session knows, and what it asked about the batch in hand.
#[derive(Default)]
struct TextCells {
    types: TypeKnowledge,
    /// The type names the changes of the batch in hand were written under, each with its schema; read when a domain name is in doubt.
    written: Option<std::collections::HashSet<String>>,
    /// The domain names the batch in hand has already asked the catalog about, so a name is asked once per batch, not per row.
    asked: std::collections::HashSet<String>,
    /// The cells of the batch in hand under the types their columns have now.
    retyped: retyped_text::RetypedText,
}

/// The run-start warning emitted when a logical replication slot has to be CREATED — i.e.
pub(crate) fn slot_created_warning(slot: &str) -> String {
    format!(
        "pg cdc: creating replication slot '{slot}' — capture starts at the CURRENT WAL \
         position, so changes written before now are NOT captured. On a first run this is \
         expected. If this slot existed before, it was dropped or invalidated and the changes \
         since then are not in this stream. {} Set `cdc.checkpoint:` to turn this case into a \
         hard error instead of a warning.",
        crate::source::cdc::checkpoint_identity::RECOVER
    )
}

/// Whether the replication slot `slot` exists on the server at `url`.
pub fn slot_exists(url: &str, slot: &str, tls: Option<&TlsConfig>) -> Result<bool> {
    slot_exists_on(
        &mut crate::source::postgres::connect_client(url, tls)?,
        slot,
    )
}

/// Whether the replication slot `slot` exists on the server `client` is connected to.
pub(crate) fn slot_exists_on(client: &mut Client, slot: &str) -> Result<bool> {
    Ok(client
        .query_typed_one(
            "SELECT EXISTS(SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)",
            &[(&slot, Type::NAME)],
        )
        .pg()?
        .get(0))
}

/// The output plugin a logical slot was created with; fixed for the slot's life.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SlotPlugin {
    TestDecoding,
    Pgoutput,
    Other(String),
}

impl SlotPlugin {
    /// The plugin named by `pg_replication_slots.plugin`.
    pub(crate) fn from_name(name: &str) -> Self {
        match name {
            "test_decoding" => Self::TestDecoding,
            "pgoutput" => Self::Pgoutput,
            other => Self::Other(other.to_string()),
        }
    }

    /// The `plugin` text the server holds for this plugin.
    pub(crate) fn name(&self) -> &str {
        match self {
            Self::TestDecoding => "test_decoding",
            Self::Pgoutput => "pgoutput",
            Self::Other(n) => n,
        }
    }
}

/// Text rows of a catalog query: one `Vec<Option<String>>` per row, cells in select order.
pub(crate) trait CatalogRows {
    /// The rows of `sql` run with the one parameter `arg`, a `name`.
    fn text_rows(&mut self, sql: &str, arg: &str) -> Result<Vec<Vec<Option<String>>>>;
}

impl CatalogRows for Client {
    fn text_rows(&mut self, sql: &str, arg: &str) -> Result<Vec<Vec<Option<String>>>> {
        let rows = self.query_typed(sql, &[(&arg, Type::NAME)]).pg()?;
        Ok(rows
            .iter()
            .map(|r| {
                (0..r.len())
                    .map(|i| r.get::<_, Option<String>>(i))
                    .collect()
            })
            .collect())
    }
}

/// The plugin of the logical slot `slot` on `client`, or `None` when the slot does not exist.
pub(crate) fn slot_plugin_on<C: CatalogRows>(
    client: &mut C,
    slot: &str,
) -> Result<Option<SlotPlugin>> {
    let rows = client.text_rows(
        "SELECT plugin::pg_catalog.text FROM pg_replication_slots WHERE slot_name = $1",
        slot,
    )?;
    Ok(slot_plugin_from_rows(&rows))
}

/// The plugin the first `pg_replication_slots` row names; a NULL plugin reads as the empty name.
pub(crate) fn slot_plugin_from_rows(rows: &[Vec<Option<String>>]) -> Option<SlotPlugin> {
    rows.first()
        .map(|r| SlotPlugin::from_name(r.first().cloned().flatten().unwrap_or_default().as_str()))
}

/// The refusal for an existing slot whose plugin rivet cannot read.
pub(crate) fn slot_plugin_refusal(slot: &str, plugin: &SlotPlugin) -> String {
    format!(
        "pg cdc: slot '{slot}' uses the '{}' output plugin, but rivet reads 'pgoutput' and 'test_decoding' slots only. \
         Drop the slot (`SELECT pg_drop_replication_slot('{slot}')`) and re-baseline the stream, or point `cdc.slot` at a different name.",
        plugin.name()
    )
}

/// An existing slot is reused only when its plugin is `test_decoding` or `pgoutput`; any other plugin is refused by code.
pub(crate) fn refuse_a_foreign_slot_plugin(slot: &str, existing: Option<SlotPlugin>) -> Result<()> {
    match existing.filter(|p| matches!(p, SlotPlugin::Other(_))) {
        Some(plugin) => crate::rivet_bail!(
            crate::error::codes::SOURCE_CDC_PREREQUISITE,
            "{}",
            slot_plugin_refusal(slot, &plugin)
        ),
        None => Ok(()),
    }
}

/// Drop the replication slot `slot`, waiting for the server to release a slot the closed stream still holds.
pub fn drop_slot(url: &str, slot: &str, tls: Option<&TlsConfig>) -> Result<()> {
    let mut client = crate::source::postgres::connect_client(url, tls)?;
    retry_drop(
        || {
            client
                .execute(
                    "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1",
                    &[&slot],
                )
                .map(|_| ())
        },
        |e| log::debug!(target: "rivet::source::postgres::cdc", "pg cdc: slot '{slot}' not dropped yet: {e}"),
        || std::thread::sleep(std::time::Duration::from_millis(200)),
    )
    .pg()?;
    pgoutput_stream::drop_publications(&mut client, slot);
    Ok(())
}

/// How many times a failed slot drop is retried before its error is returned.
const DROP_SLOT_RETRIES: u32 = 25;

/// Runs `attempt`, retrying a failure up to [`DROP_SLOT_RETRIES`] times with `pause` between tries.
fn retry_drop<E>(
    mut attempt: impl FnMut() -> std::result::Result<(), E>,
    mut note: impl FnMut(&E),
    mut pause: impl FnMut(),
) -> std::result::Result<(), E> {
    let mut tries = 0;
    loop {
        match attempt() {
            Ok(()) => return Ok(()),
            Err(e) if tries < DROP_SLOT_RETRIES => {
                note(&e);
                tries += 1;
                pause();
            }
            Err(e) => return Err(e),
        }
    }
}

/// The refusal for a missing slot, naming exactly the prior-run evidence the caller checked.
pub(crate) fn pg_slot_missing_refusal(slot: &str, prior: PriorRun) -> String {
    const CKPT: &str = "the checkpoint file holds a position from a prior run";
    const SNAP: &str = "this export's snapshot is on record (the state DB's `cdc_snapshot` row \
                        or the destination's snapshot/_SUCCESS marker)";
    let evidence = match (prior.checkpoint, prior.snapshot) {
        (true, true) => format!("{CKPT} and {SNAP}"),
        (true, false) => CKPT.to_string(),
        (false, _) => SNAP.to_string(),
    };
    format!(
        "pg cdc: slot '{slot}' is missing but {evidence} — the slot was dropped or invalidated, \
         and the changes since then are no longer in the log. {}",
        crate::source::cdc::checkpoint_identity::RECOVER
    )
}

/// What `open` does about the slot: reuse it, create it, or refuse with the text to show.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum SlotAction {
    Reuse,
    Create,
    Refuse(String),
}

/// Decides [`SlotAction`] from whether the slot exists and the prior-run evidence found.
pub(crate) fn slot_action(slot: &str, exists: bool, prior: PriorRun) -> SlotAction {
    if exists {
        SlotAction::Reuse
    } else if prior.any() {
        SlotAction::Refuse(pg_slot_missing_refusal(slot, prior))
    } else {
        SlotAction::Create
    }
}

/// What one CONFIGURED table can contribute to a `test_decoding` stream.
pub(crate) struct RelationRouting<'a> {
    /// The `table:` string the config asked for — what the sink routes BY.
    pub configured: &'a str,
    /// `pg_class.relkind` of the relation that name resolves to.
    pub(crate) relkind: char,
    /// `pg_class.relpersistence` — `u` for UNLOGGED.
    pub(crate) relpersistence: char,
    /// The CATALOG's spelling of the relation the config string resolved to, as `(schema, table)`.
    pub resolved: (String, String),
    /// Relations that inherit from it — partitions, or legacy `INHERITS` children.
    pub children: Vec<String>,
    /// For a partitioned parent: the LEAF partitions, from `pg_partition_tree`.
    pub leaves: Vec<String>,
}

/// The verdict for one configured table.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum RoutingVerdict {
    Routable,
    Never(String),
    Partial(String),
}

/// Classify one configured relation.
pub(crate) fn classify_routing(rel: &RelationRouting<'_>) -> RoutingVerdict {
    let cfg = rel.configured;
    let (rs, rt) = (&rel.resolved.0, &rel.resolved.1);

    if !crate::source::cdc::sink::table_matches(crate::config::SourceType::Postgres, cfg, rs, rt) {
        if seeded!(
            "pg-dotted-relname-routing-refusal-names-a-spelling-that-cannot-match",
            false,
            true
        ) && rt.contains('.')
        {
            return RoutingVerdict::Never(format!(
                "pg cdc: `{cfg}` resolves to the relation `{rs}.{rt}`, whose NAME holds a dot. \
                 Routing reads a dotted `table:` as `schema.table`, so no spelling of `table:` \
                 can route it, and its changes would be dropped while the slot advanced past \
                 them. Rename the relation to a name without a dot, or drop it from the config."
            ));
        }
        return RoutingVerdict::Never(format!(
            "pg cdc: `{cfg}` resolves to the relation `{rs}.{rt}`, but routing compares the              config string BYTE-EXACT against the name test_decoding emits — and those two              disagree here. The schema probe would read `{rs}.{rt}`'s columns while events              carrying a different spelling route nowhere, so the run would either capture              NOTHING or write rows under the wrong table's schema, silently, past an              advancing slot. Set `table:` to `{rs}.{rt}` exactly as the catalog spells it."
        ));
    }

    if rel.relpersistence == 'u' {
        return RoutingVerdict::Never(format!(
            "pg cdc: `{cfg}` is an UNLOGGED table. Unlogged tables write no WAL, so logical              decoding never produces a single event for them and the capture would report              success with zero rows forever while the slot advanced past other traffic.              `ALTER TABLE {rs}.{rt} SET LOGGED` to capture it, or drop it from the config."
        ));
    }

    match rel.relkind {
        'p' => {
            let named = if rel.leaves.is_empty() {
                "it has no partitions yet".to_string()
            } else {
                format!("currently {}", rel.leaves.join(", "))
            };
            RoutingVerdict::Never(format!(
                "pg cdc: `{cfg}` is a PARTITIONED table — it stores no rows itself, and \
                 test_decoding names the PARTITION a row landed in, never the parent. Routing is \
                 byte-exact, so every change would be dropped AND the slot would advance past it: \
                 PostgreSQL frees the WAL and the changes are gone from the log and the \
                 destination alike, while the run reports success with 0 rows. Capture the \
                 partitions by name ({named}) — a partition added later needs its own entry — or \
                 snapshot the parent with `mode: full`, which reads through the parent normally."
            ))
        }
        'm' => RoutingVerdict::Partial(format!(
            "pg cdc: `{cfg}` is a MATERIALIZED VIEW. It CAN be captured — a `REFRESH \
             MATERIALIZED VIEW CONCURRENTLY` decodes as ordinary row events under its \
             own name — but know what that delivers: REFRESH DELTAS, not the base \
             table's own changes, and a PLAIN `REFRESH MATERIALIZED VIEW` emits \
             nothing at all, so a capture whose refresh job uses the plain form sits \
             at 0 rows forever while reporting success. Capture the base table(s) \
             instead if you want the source's changes."
        )),
        'v' | 'f' => {
            let what = match rel.relkind {
                'v' => "a VIEW",
                _ => "a FOREIGN TABLE",
            };
            RoutingVerdict::Never(format!(
                "pg cdc: `{cfg}` is {what}, which writes no WAL under its own name — no change \
                 event can ever carry it, so capture would drop everything while advancing the \
                 slot past it (a success with 0 rows, unrecoverable). Capture the BASE table(s) it \
                 reads instead."
            ))
        }
        'r' | 'P' if !rel.children.is_empty() => RoutingVerdict::Partial(format!(
            "pg cdc: `{cfg}` has {} inheritance child table(s) ({}). test_decoding names the CHILD \
             a row landed in, so changes written directly to a child route NOWHERE while the \
             parent's own rows capture normally — a partial, silent gap whose size depends on how \
             the writers address the table. List the children as captured tables if their changes \
             matter.",
            rel.children.len(),
            rel.children.join(", ")
        )),
        _ => RoutingVerdict::Routable,
    }
}

/// What the prerequisite probe prepares for each captured table.
pub(crate) enum Probe<'a> {
    Whole,
    Readable(Option<&'a HashMap<String, ReadableColumns>>),
}

impl<'a> Probe<'a> {
    /// The probe a stream opened with `readable` runs.
    fn of(readable: Option<&'a HashMap<String, ReadableColumns>>) -> Self {
        match readable {
            Some(r) => Self::Readable(Some(r)),
            None => Self::Whole,
        }
    }

    /// Whether a `SELECT` finding the names of `found` is all the probe of `table` would tell.
    fn is_answered_by(&self, found: &HashSet<String>, table: &str) -> bool {
        matches!(self, Self::Whole) && found.contains(table)
    }

    /// The statement that describes `table`: every column, or only the ones the account may read.
    fn select_of(&self, client: &mut Client, table: &str) -> Result<String> {
        match self {
            Self::Whole => Ok(crate::sql::TableName::written(table).select_all()),
            Self::Readable(resolved) => match (*resolved).and_then(|r| r.get(table)) {
                Some(r) => Ok(r.select.clone()),
                None => {
                    column_grants::readable_columns(client, table.trim()).map(|(_, _, r)| r.select)
                }
            },
        }
    }
}

/// A configured name beside the `(schema, table)` it was resolved to.
type Resolved<'a> = (&'a str, Option<(String, String)>);

/// What the catalog holds of each table of `resolved` it finds, in their order, and whether a `SELECT` of this session finds it by the configured name.
fn relations_of<'a>(
    client: &mut Client,
    resolved: &[Resolved<'a>],
) -> Result<Vec<(RelationRouting<'a>, bool)>> {
    use anyhow::Context as _;
    let names: Vec<&str> = resolved.iter().map(|(cfg, _)| *cfg).collect();
    let of = |part: fn(&(String, String)) -> &str| -> Vec<Option<&str>> {
        resolved.iter().map(|(_, r)| r.as_ref().map(part)).collect()
    };
    let (schemas, tables) = (of(|r| &r.0), of(|r| &r.1));
    let rows = client
        .query_typed(
            "SELECT t.at, c.relkind::pg_catalog.text, c.relpersistence::pg_catalog.text, \
                    n.nspname::pg_catalog.text, c.relname::pg_catalog.text, \
                    ARRAY(SELECT n2.nspname || '.' || c2.relname FROM pg_inherits i \
                            JOIN pg_class c2 ON c2.oid = i.inhrelid \
                            JOIN pg_namespace n2 ON n2.oid = c2.relnamespace \
                           WHERE i.inhparent = c.oid), \
                    CASE WHEN c.relkind = 'p' THEN \
                        ARRAY(SELECT pt.relid::pg_catalog.regclass::pg_catalog.text \
                                FROM pg_partition_tree(c.oid) pt WHERE pt.isleaf) \
                    ELSE '{}' END, \
                    coalesce(c.oid = to_regclass(t.cfg), false) \
               FROM unnest($1::pg_catalog.text[], $2::pg_catalog.text[], $3::pg_catalog.text[]) \
                    WITH ORDINALITY AS t(cfg, sch, tab, at) \
               CROSS JOIN LATERAL (SELECT oid, relkind, relpersistence, relname, relnamespace FROM pg_class \
                                    WHERE relname = t.tab OR (t.sch IS NULL AND oid = to_regclass(t.cfg)) OFFSET 0) c \
               JOIN pg_namespace n ON n.oid = c.relnamespace AND (t.sch IS NULL OR n.nspname = t.sch) \
              ORDER BY t.at",
            &[
                (&names, Type::TEXT_ARRAY),
                (&schemas, Type::TEXT_ARRAY),
                (&tables, Type::TEXT_ARRAY),
            ],
        )
        .pg()
        .with_context(|| {
            format!("pg cdc: reading pg_class to check that `{}` is routable", names.join("`, `"))
        })?;
    let mut found = Vec::with_capacity(rows.len());
    for row in &rows {
        let at: i64 = row.try_get(0).pg()?;
        let first = |code: String, unsaid: char| code.chars().next().unwrap_or(unsaid);
        let named = (1..).zip(&names).find(|(place, _)| *place == at);
        let Some((_, configured)) = named else {
            continue;
        };
        let rel = RelationRouting {
            configured,
            relkind: first(row.try_get(1).pg()?, '?'),
            relpersistence: first(row.try_get(2).pg()?, 'p'),
            resolved: (row.try_get(3).pg()?, row.try_get(4).pg()?),
            children: row.try_get(5).pg()?,
            leaves: row.try_get(6).pg()?,
        };
        found.push((rel, row.try_get(7).pg()?));
    }
    Ok(found)
}

/// Refuse a run whose captured tables' readable columns are no longer the ones it resolved before its anchor.
fn refuse_grants_moved_since_resolved(
    client: &mut Client,
    configured: &[String],
    resolved: &HashMap<String, ReadableColumns>,
) -> Result<()> {
    let now = column_grants::readable_columns_now(client, configured)?;
    match crate::source::column_grants::first_grants_change(configured, resolved, &now) {
        Some(why) => Err(crate::error::coded(
            crate::error::codes::SOURCE_CDC_GRANTS_CHANGED,
            format!(
                "pg cdc: {why}; nothing read since the last delivered change was delivered. \
                 Re-run: the next run reads the grants as they are now and resumes from the \
                 checkpoint, so nothing is lost"
            ),
        )),
        None => Ok(()),
    }
}

impl PgChangeStream {
    /// Each captured table's old image, from its replica identity and primary key.
    pub(crate) fn old_images_on(
        client: &mut Client,
        tables: &[String],
    ) -> Result<Vec<(String, OldImage)>> {
        let read = client.query_typed(
            "SELECT quote_ident(n.nspname) || '.' || quote_ident(c.relname), c.relreplident::pg_catalog.text, \
                    i.immediate, coalesce(i.identity, false) \
               FROM unnest($1::pg_catalog.text[]) AS t(name) \
               CROSS JOIN LATERAL (SELECT oid, relname, relnamespace, relkind, relreplident \
                                     FROM pg_class WHERE oid = to_regclass(t.name) OFFSET 0) c \
               CROSS JOIN LATERAL (SELECT bool_or(indimmediate) FILTER (WHERE indisprimary) AS immediate, \
                                          bool_or(indisreplident) AS identity \
                                     FROM pg_index WHERE indrelid = c.oid) i \
               JOIN pg_namespace n ON n.oid = c.relnamespace \
              WHERE c.relkind IN ('r', 'p')",
            &[(&tables, Type::TEXT_ARRAY)],
        );
        let rows = seeded!(
            "cdc-open-check-error-read-as-no",
            read.or_else(|_| Ok(Vec::new())),
            read
        )
        .map_err(|e: postgres::Error| {
            crate::error::coded_driver(
                crate::error::codes::SOURCE_QUERY_FAILED,
                &POSTGRES,
                "pg cdc: reading the replica identity of the captured tables",
                e,
            )
        })?;
        Ok(rows
            .iter()
            .map(|r| {
                (
                    r.get(0),
                    old_image(&r.get::<_, String>(1), r.get(2), r.get(3)),
                )
            })
            .collect())
    }

    /// Live half of the routing guard: ask the CATALOG what each configured table actually is, all in one statement, and refuse a capture that could only ever drop everything; the names a `SELECT` of this session finds a table by.
    pub(crate) fn check_configured_tables_are_routable(
        client: &mut Client,
        configured: &[String],
        names: &mut TableNames,
    ) -> Result<HashSet<String>> {
        let mut resolved = Vec::with_capacity(configured.len());
        let mut unresolved = None;
        for cfg in configured {
            match names.of(client, cfg) {
                Ok(named) => resolved.push((cfg.as_str(), named.elected.clone())),
                Err(e) => {
                    unresolved = Some(e);
                    break;
                }
            }
        }
        let mut found = HashSet::new();
        let say_note = names.say_notes;
        for (rel, on_search_path) in relations_of(client, &resolved)? {
            if on_search_path {
                found.insert(rel.configured.to_string());
            }
            match classify_routing(&rel) {
                RoutingVerdict::Routable => {}
                RoutingVerdict::Partial(why) => {
                    if say_note {
                        log::warn!(target: "rivet::source::postgres::cdc", "{why}");
                    }
                }
                RoutingVerdict::Never(why) => {
                    crate::rivet_bail!(crate::error::codes::SOURCE_CDC_TABLE_UNRESOLVED, "{why}")
                }
            }
        }
        unresolved.map_or(Ok(found), Err)
    }

    /// The open's refusals, asked on a connection of their own before any slot or snapshot part is written.
    pub(crate) fn refuse_unmet_prerequisites(
        conn_str: &str,
        tls: Option<&TlsConfig>,
        configured_tables: &[String],
        mode: DrainMode,
        columns_from_grants: bool,
    ) -> Result<()> {
        let mut client = crate::source::postgres::connect_client(conn_str, tls)?;
        let probe = if columns_from_grants {
            Probe::Readable(None)
        } else {
            Probe::Whole
        };
        let mut names = TableNames::quiet_of(&mut client, configured_tables);
        Self::refuse_unmet_prerequisites_on(&mut client, configured_tables, mode, &mut names, probe)
    }

    /// Every refusal of the open (routing, an absent table, `wal_level`, a bounded drain on a standby), asked on `client`.
    fn refuse_unmet_prerequisites_on(
        client: &mut Client,
        configured_tables: &[String],
        mode: DrainMode,
        names: &mut TableNames,
        probe: Probe<'_>,
    ) -> Result<()> {
        let wal_level: String = client.query_typed_one("SHOW wal_level", &[]).pg()?.get(0);
        let in_recovery: bool = client
            .query_typed_one("SELECT pg_is_in_recovery()", &[])
            .pg()?
            .get(0);
        if let Some(why) = server_refusal(&wal_level, mode.is_bounded(), in_recovery) {
            crate::rivet_bail!(crate::error::codes::SOURCE_CDC_PREREQUISITE, "{why}");
        }
        let found = Self::check_configured_tables_are_routable(client, configured_tables, names)?;
        for table in configured_tables {
            crate::source::cdc::validate_table_ident(table)?;
            if probe.is_answered_by(&found, table) {
                continue;
            }
            let select = probe.select_of(client, table)?;
            crate::source::postgres::prepare_fresh(client, &select).map_err(|e| {
                table_probe_refusal(table, e.code().map(|c| c.code()), &e.to_string())
            })?;
        }
        Ok(())
    }

    /// This stream with the columns of `declared` read as the server's own text.
    pub(crate) fn reading_declared_text(
        mut self,
        declared: crate::source::cdc::DeclaredText,
    ) -> Self {
        if let Some(Wire::Pgoutput(reader)) = &mut self.wire {
            reader.declare_text(declared.clone());
        }
        self.cells.types.domains.declared_text = declared;
        self
    }

    /// The settings every value is read under, on this connection.
    fn settle_session(client: &mut Client) -> Result<()> {
        client
            .batch_execute(
                "SET datestyle = 'ISO, MDY'; SET bytea_output = 'hex'; SET intervalstyle = 'postgres'; \
                 SET extra_float_digits = 3; SET TimeZone = 'UTC';",
            )
            .pg()
    }

    /// Connect and ensure a `test_decoding` logical slot named `slot` exists (idempotent.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn open<'a>(
        conn_str: &str,
        at: impl Into<SlotRef<'a>>,
        prior: PriorRun,
        tls: Option<&TlsConfig>,
        peek: crate::source::cdc::PeekBound,
        mode: DrainMode,
        configured_tables: &[String],
        spill_dir: Option<&std::path::Path>,
        checkpoint: Option<&std::path::Path>,
        readable: Option<std::sync::Arc<HashMap<String, ReadableColumns>>>,
    ) -> Result<Self> {
        let at: SlotRef<'a> = at.into();
        let at = SlotRef {
            tables: if at.tables.is_empty() {
                configured_tables
            } else {
                at.tables
            },
            ..at
        };
        let slot = at.slot;
        let (mut client, skipped) = connect_watched(conn_str, tls)?;
        let mut names = TableNames::saying_notes(&mut client, at.tables);
        if let Some(resolved) = &readable {
            refuse_grants_moved_since_resolved(&mut client, configured_tables, resolved)?;
        }
        if seeded!("session-set-on-a-pooled-cdc-connection", true, false) {
            Self::settle_session(&mut client)?;
        }
        if seeded!("cdc-anchor-written-before-the-refusal", false, true) {
            Self::refuse_unmet_prerequisites_on(
                &mut client,
                configured_tables,
                mode,
                &mut names,
                Probe::of(readable.as_deref()),
            )?;
        }
        let bare_schema = search_path_schemas(&mut client, &mut names, configured_tables)?;
        let resumed = resumed_slot(&mut client, at, prior, checkpoint)?;
        if resumed.is_some() {
            settle_the_checkpoint(&mut client, slot, checkpoint)?;
        }
        let created = resumed.is_none();
        let plugin = match resumed {
            Some(plugin) => plugin,
            None => {
                log::warn!(target: "rivet::source::postgres::cdc", "{}", slot_created_warning(slot));
                pgoutput_stream::create_slot(&mut client, at, &mut names)?
            }
        };
        if seeded!("cdc-anchor-written-before-the-refusal", true, false) {
            Self::refuse_unmet_prerequisites_on(
                &mut client,
                configured_tables,
                mode,
                &mut names,
                Probe::of(readable.as_deref()),
            )?;
        }
        let spill = spill_dir.map(std::path::Path::to_path_buf);
        let assembler = || {
            Assembler::new(spill).draining(mode).keeping(
                keep_columns(readable.as_ref(), configured_tables, &bare_schema),
                foreign_twin_test(configured_tables, &bare_schema),
            )
        };
        let wire = wire_of(
            &mut client,
            at,
            &mut names,
            plugin,
            created,
            assembler,
            skipped,
        )?;
        let window = opening_window(&mut client, slot, mode)?;
        let mut types = load_domains(&mut client, configured_tables, &bare_schema)?;
        types.domains = types.domains.on_slot(slot, mode);
        Ok(Self {
            client,
            wire: Some(wire),
            slot: SlotReads {
                name: slot.to_string(),
                checkpoint: checkpoint.map(std::path::Path::to_path_buf),
                batch_limit: wire_budget(peek),
            },
            scope: Scope {
                tables: configured_tables.to_vec(),
                bare_schema,
                readable,
            },
            window,
            cells: TextCells {
                types,
                written: None,
                asked: std::collections::HashSet::new(),
                retyped: Default::default(),
            },
            spill_dir: spill_dir.map(std::path::Path::to_path_buf),
            held: Committed::default(),
            truncated: None,
        })
    }

    /// The next batch of the slot's text lines, read without consuming them.
    fn peek_text_batch(&mut self) -> Result<Vec<postgres::Row>> {
        self.cells.written = None;
        self.cells.asked.clear();
        self.cells.types.domains.proven.clear();
        self.cells.retyped.next_batch();
        self.forget_user_types();
        let rows = read_pinned_text(&mut self.client, |c| {
            c.query(
                "SELECT lsn::pg_catalog.text, data FROM pg_logical_slot_peek_changes($1, NULL, $2)",
                &[&self.slot.name, &self.slot.batch_limit],
            )
        })
        .pg()?;
        self.refuse_grants_moved()?;
        Ok(rows)
    }

    /// Peek **one bounded batch** into `held` **without consuming it** (`pg_logical_slot_peek_changes(slot, NULL, batch_limit)`).
    fn fill(&mut self) -> Result<()> {
        if let Some(why) = self.truncated.take() {
            return Err(crate::source::cdc::checkpoint_identity::truncated(why));
        }
        if let Some(Wire::Pgoutput(mut reader)) =
            self.wire.take_if(|w| matches!(w, Wire::Pgoutput(_)))
        {
            let filled = self.fill_pgoutput(&mut reader);
            self.wire = Some(Wire::Pgoutput(reader));
            return filled;
        }
        let rows = self.peek_text_batch()?;
        let n_rows = rows.len();
        let mut tx = TxBuffer::new(&TX_TERMS, self.spill_dir.clone());
        let mut stopped_to_spool = false;
        let mut yielded_any = false;
        let mut rows = rows.into_iter();
        while let Some(r) = rows.next() {
            let lsn: String = r.get(0);
            let data: String = r.get(1);
            if data.starts_with("COMMIT") {
                let commit_lsn = parse_lsn(&lsn).unwrap_or(0);
                match tx_disposition(commit_lsn, self.window.frontier, self.window.bound) {
                    TxDisposition::Yield => {
                        let commit = Position::new(json!({ "lsn": lsn }));
                        let (head, tail) = tx.close_transaction(&commit, &lsn)?;
                        let head =
                            seeded!("committed-every-event", every_event_committed(head), head);
                        yielded_any = true;
                        if self.hand_out(commit_lsn, lsn, head, tail) {
                            stopped_to_spool = true;
                            break;
                        }
                    }
                    TxDisposition::AlreadyYielded => tx.clear(),
                    TxDisposition::PastBound => {
                        tx.clear();
                        self.window.exhausted = true;
                        break;
                    }
                }
            } else if self
                .window
                .barrier
                .as_deref()
                .is_some_and(|n| is_barrier_line(&data, n))
            {
                tx.clear();
                self.window.exhausted = true;
                break;
            } else if is_standalone_message(&data) {
                if past_the_bound(&lsn, self.window.bound) {
                    self.window.exhausted = true;
                    break;
                }
                self.window.frontier_text = seeded!(
                    "message-only-window-ends-the-drain",
                    self.window.frontier_text.take(),
                    Some(later_lsn(self.window.frontier_text.take(), lsn))
                );
            } else if data.starts_with("BEGIN") {
                tx.clear();
            } else if let Some((schema, table)) = truncate_targets(&data)
                .into_iter()
                .find(|(sc, tb)| self.scope.routes(sc, tb))
            {
                let past = rows
                    .find(|r| r.get::<_, &str>(1).starts_with("COMMIT"))
                    .map_or(lsn, |r| r.get(0));
                let why = truncate_refusal_message(&self.slot.name, &past, &schema, &table);
                self.stop_at_a_truncate(why, yielded_any)?;
                break;
            } else if let Some(ev) = self.parse(&lsn, &data, rows.as_slice())? {
                if is_a_foreign_twin(
                    &self.scope.tables,
                    &self.scope.bare_schema,
                    &ev.schema,
                    &ev.table,
                ) {
                    continue;
                }
                if self.scope.readable.is_some() {
                    tx.push(ev, crate::source::cdc::spill::encode_event, &lsn)?;
                } else {
                    tx.push(ev, |_| encode_wire_row(&lsn, &data), &lsn)?;
                }
            }
        }
        #[expect(clippy::as_conversions)]
        if !stopped_to_spool && (n_rows < self.slot.batch_limit as usize || !yielded_any) {
            self.window.exhausted = true;
        }
        Ok(())
    }

    /// Take the transaction committed at `lsn` to be handed out; whether its tail is on disk, which ends the batch.
    pub(super) fn hand_out(
        &mut self,
        commit_lsn: u64,
        lsn: String,
        head: Vec<ChangeEvent>,
        tail: Option<SpooledTail>,
    ) -> bool {
        let spilled = tail.is_some();
        let window = &mut self.window;
        window.owed_through =
            owed_after_yield(window.owed_through, commit_lsn, head.len(), spilled);
        window.frontier = commit_lsn;
        window.frontier_text = Some(lsn);
        self.held.hold(head, tail);
        spilled
    }

    /// End the drain at a TRUNCATE of a captured table: refused at once, or on the next pass when changes before it were `yielded`.
    pub(super) fn stop_at_a_truncate(&mut self, why: String, yielded: bool) -> Result<()> {
        if !yielded {
            return Err(crate::source::cdc::checkpoint_identity::truncated(why));
        }
        self.truncated = Some(why);
        self.window.exhausted = true;
        Ok(())
    }

    /// Drop what an unbounded drain learned of user types: the next batch can hold a value written after they changed.
    fn forget_user_types(&mut self) {
        let kept = self.window.bound.is_some()
            || self.window.frontier == 0
            || !self.cells.types.domains.holds_user_types()
            || seeded!("pg-cdc-user-types-kept-across-batches", true, false);
        if kept {
            return;
        }
        self.cells.types.domains =
            Domains::default().on_slot(&self.slot.name, DrainMode::Continuous);
        self.cells.types.known.clear();
        self.cells.types.decided.clear();
    }

    /// One wire row as a change, cut to the columns the run may deliver.
    fn parse(
        &mut self,
        lsn: &str,
        data: &str,
        ahead: &[postgres::Row],
    ) -> Result<Option<ChangeEvent>> {
        let Some(mut line) = td_line::tokenize(data) else {
            return Ok(None);
        };
        self.learn_types(&line)?;
        self.learn_current_columns(&line)?;
        self.prove_names(&line)?;
        let refused = self.bring_up(&mut line, ahead)?;
        let projected = self
            .scope
            .readable
            .as_deref()
            .filter(|_| seeded!("column-grants-pg-stream-unprojected", false, true));
        let Some(resolved) = projected else {
            return Ok(refused.on(decode_line(lsn, line, &self.cells.types.domains, None)?));
        };
        let keep = |schema: &str, table: &str| {
            column_grants::readable_of(
                resolved,
                &self.scope.tables,
                &self.scope.bare_schema,
                schema,
                table,
            )
        };
        Ok(refused.on(decode_line(
            lsn,
            line,
            &self.cells.types.domains,
            Some(&keep),
        )?))
    }

    /// Bring the cells of `line` under the types their columns have now, asking the server at once for those of the batch still `ahead`.
    fn bring_up(
        &mut self,
        line: &mut td_line::Line<'_>,
        ahead: &[postgres::Row],
    ) -> Result<retyped_text::Refused> {
        let (schema, table) = split_qualified_ident(line.relations);
        if !self.scope.routes(&schema, &table)
            || seeded!("cdc-retyped-cell-lands-as-written", true, false)
        {
            return Ok(retyped_text::Refused::default());
        }
        let hidden = self
            .scope
            .readable_of(&schema, &table)
            .map(<[String]>::to_vec);
        let domains = &self.cells.types.domains;
        let written = |s: &str, t: &str, c: &td_line::RawColumn| written_label(domains, s, t, c);
        let asked = self.cells.retyped.ask(
            &mut self.client,
            line,
            ahead,
            hidden.as_deref(),
            &written,
            self.window.bound.is_none(),
        )?;
        if !asked {
            return Ok(retyped_text::Refused::default());
        }
        let refused = self.cells.retyped.apply(line, &written);
        self.learn_types(line)?;
        self.learn_current_columns(line)?;
        Ok(refused)
    }

    /// Read the captured columns' types again, then a label they left unmet by name, once, when a captured table's change shows a label the session has not met.
    fn learn_types(&mut self, line: &td_line::Line<'_>) -> Result<()> {
        let unmet = unmet_labels(
            line,
            &self.scope.tables,
            &self.scope.bare_schema,
            &self.cells.types.known,
        );
        if unmet.is_empty() {
            return Ok(());
        }
        let reached = read_reached_types(
            &mut self.client,
            &self.scope.tables,
            &self.scope.bare_schema,
            &self.cells.types.decided,
        )?;
        absorb_types(
            &mut self.cells.types.domains,
            &mut self.cells.types.known,
            &mut self.cells.types.decided,
            reached,
        );
        let unreached = seeded!(
            "pg-cdc-retyped-column-label-decoded-as-text",
            Vec::new(),
            unreached_labels(&unmet, &self.cells.types.known)
        );
        let named = if unreached.is_empty() {
            Vec::new()
        } else {
            read_named_types(&mut self.client, &unreached)?
        };
        settle_types(
            &mut self.cells.types.domains,
            &mut self.cells.types.known,
            &mut self.cells.types.decided,
            named,
            &unmet,
            &unreached,
        );
        Ok(())
    }

    /// Read the types a changed table's columns hold now when the change names a label read by its column, so a column that left that label is decoded as it is now.
    fn learn_current_columns(&mut self, line: &td_line::Line<'_>) -> Result<()> {
        let wanted = current_columns_wanted(
            &self.cells.types.domains,
            &self.scope.tables,
            &self.scope.bare_schema,
            line,
        );
        if wanted {
            let (schema, table) = split_qualified_ident(line.relations);
            let now = read_column_types(&mut self.client, &schema, &table)?;
            self.cells
                .types
                .domains
                .columns
                .insert((schema, table), now);
        }
        Ok(())
    }

    /// Prove that each type name in doubt still means what it meant when the change was written, so its value is read by that type.
    fn prove_names(&mut self, line: &td_line::Line<'_>) -> Result<()> {
        if seeded!("pg-cdc-name-in-doubt-asked-per-row", true, false) {
            self.cells.asked.clear();
            self.cells.types.domains.proven.clear();
        }
        for label in names_in_doubt(
            &self.cells.types.domains,
            &self.scope.tables,
            &self.scope.bare_schema,
            line,
        ) {
            if !self.cells.asked.insert(label.clone()) {
                continue;
            }
            if self.cells.written.is_none() {
                self.cells.written = Some(read_written_names(
                    &mut self.client,
                    &self.slot.name,
                    self.slot.batch_limit,
                )?);
            }
            let names = written_as(&label, self.cells.written.iter().flatten());
            if let Some(base) = read_untouched_base(&mut self.client, &self.slot.name, &names)? {
                self.cells.types.domains.proven.insert(label, base);
            }
        }
        Ok(())
    }

    /// Refuse a batch read while the readable columns of a captured table differ from the ones the run resolved.
    pub(super) fn refuse_grants_moved(&mut self) -> Result<()> {
        if seeded!("column-grants-pg-batch-grants-not-reread", true, false) {
            return Ok(());
        }
        match self.scope.readable.clone() {
            Some(resolved) => {
                refuse_grants_moved_since_resolved(&mut self.client, &self.scope.tables, &resolved)
            }
            None => Ok(()),
        }
    }

    /// The next committed change in hand; a spilled row of a text slot is decoded as it is handed out.
    fn next_held(&mut self) -> Option<Result<ChangeEvent>> {
        if self.scope.readable.is_some() || matches!(self.wire, Some(Wire::Pgoutput(_))) {
            return self.held.next(crate::source::cdc::spill::decode_event);
        }
        let TextCells { types, retyped, .. } = &self.cells;
        let domains = &types.domains;
        self.held.next(|rec| {
            let (lsn, data) = decode_wire_row(rec)?;
            let written =
                |s: &str, t: &str, c: &td_line::RawColumn| written_label(domains, s, t, c);
            let change = match td_line::tokenize(&data) {
                Some(mut line) => {
                    let refused = retyped.apply(&mut line, &written);
                    refused.on(decode_line(&lsn, line, domains, None)?)
                }
                None => None,
            };
            change.ok_or_else(|| {
                crate::error::coded(
                    crate::error::codes::INTERNAL_SOURCE_INVARIANT,
                    "pg cdc spill: a spilled row decodes to no change, though only \
                     rows that decoded were spilled. The tail and the decoder \
                     disagree, and delivering the rest would move the transaction's \
                     commit boundary onto the wrong row.",
                )
            })
        })
    }

    /// Zero-yield release: called at clean exhaust.
    fn release_empty_frontier(&mut self) {
        if self.window.owed_through.is_some() {
            return;
        }
        let Some(lsn) = self.window.frontier_text.take() else {
            return;
        };
        if let Err(e) = self.record_confirmed(&lsn) {
            log::warn!(target: "rivet::source::postgres::cdc", "pg cdc: could not record the empty-transaction span at {lsn}: {e:#}");
            return;
        }
        if let Err(e) = self.advance_slot(&lsn) {
            log::warn!(target: "rivet::source::postgres::cdc", "pg cdc: could not release the empty-transaction span at {lsn}: {e:#}");
        }
    }

    /// Save `lsn` as the export's checkpoint, the position rivet confirmed, when it has one.
    fn record_confirmed(&self, lsn: &str) -> Result<()> {
        match &self.slot.checkpoint {
            Some(ck) => confirmed_first(&Position::new(json!({ "lsn": lsn }))).save(ck),
            None => Ok(()),
        }
    }

    /// Advance the slot's `confirmed_flush_lsn` to `lsn`, validated to the pg_lsn charset before interpolation.
    fn advance_slot(&mut self, lsn: &str) -> Result<()> {
        if is_malformed_lsn(lsn) {
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_SOURCE_INVARIANT,
                "pg cdc: refusing to advance to a malformed LSN {lsn:?}"
            );
        }
        self.client
            .query_typed(
                &format!("SELECT pg_replication_slot_advance($1, '{lsn}'::pg_catalog.pg_lsn)"),
                &[(&self.slot.name, Type::NAME)],
            )
            .pg()?;
        self.window.exhausted = false;
        Ok(())
    }
}

/// Whether `lsn` falls outside the pg_lsn charset (hex digits and `/`), so it may not be interpolated into a statement.
fn is_malformed_lsn(lsn: &str) -> bool {
    lsn.is_empty() || !lsn.bytes().all(|b| b.is_ascii_hexdigit() || b == b'/')
}

/// The checkpoint key that says it was written by a release that saves the checkpoint before every slot advance (0.32.2 and later).
const CONFIRMED_FIRST: &str = "confirmed_first";

/// `position` as a checkpoint this release writes: marked [`CONFIRMED_FIRST`].
fn confirmed_first(position: &Position) -> Position {
    let mut json = position.json().clone();
    if let Some(obj) = json.as_object_mut() {
        obj.insert(CONFIRMED_FIRST.to_string(), json!(true));
    }
    Position::new(json)
}

/// The plugin of the slot a stream goes on with, `None` when its first run creates one; refused when the slot is lost, foreign or read by another; writes nothing.
fn resumed_slot(
    client: &mut Client,
    at: SlotRef<'_>,
    prior: PriorRun,
    checkpoint: Option<&std::path::Path>,
) -> Result<Option<SlotPlugin>> {
    let existing = slot_plugin_on(client, at.slot)?;
    slot_move::check_for_an_interrupted_move(client, at, existing.is_some())?;
    match slot_action(at.slot, existing.is_some(), prior) {
        SlotAction::Reuse => {
            refuse_a_foreign_slot_plugin(at.slot, existing.clone())?;
            refuse_a_slot_another_reader_advanced(client, at.slot, checkpoint)?;
            Ok(existing)
        }
        SlotAction::Refuse(why) => Err(crate::source::cdc::checkpoint_identity::log_gap(why)),
        SlotAction::Create => Ok(None),
    }
}

/// Refuse a slot the stream cannot go on with; writes nothing on the server or in the checkpoint.
pub(crate) fn refuse_a_lost_position(
    url: &str,
    tls: Option<&TlsConfig>,
    at: SlotRef<'_>,
    prior: PriorRun,
    checkpoint: Option<&std::path::Path>,
) -> Result<()> {
    let mut client = crate::source::postgres::connect_client(url, tls)?;
    resumed_slot(&mut client, at, prior, checkpoint).map(drop)
}

/// Refuse a slot the first run cannot create or read, and one whose publication cannot carry a captured table; writes nothing on the server.
pub(crate) fn refuse_an_unpublished_table(
    url: &str,
    tls: Option<&TlsConfig>,
    at: SlotRef<'_>,
) -> Result<()> {
    let mut client = crate::source::postgres::connect_client(url, tls)?;
    let mut names = TableNames::quiet_of(&mut client, at.tables);
    match slot_plugin_on(&mut client, at.slot)? {
        Some(SlotPlugin::Pgoutput) if !at.tables.is_empty() => {
            publication::refuse_a_short_publication(&mut client, at, &mut names)
        }
        None => seeded!(
            "check-skips-the-first-slot",
            Ok(()),
            pgoutput_stream::rehearse_slot(&mut client, at, &mut names)
        ),
        Some(_) => Ok(()),
    }
}

/// Refuse a slot another reader advanced past the last position rivet confirmed for this export.
fn refuse_a_slot_another_reader_advanced(
    client: &mut postgres::Client,
    slot: &str,
    checkpoint: Option<&std::path::Path>,
) -> Result<()> {
    open_verdict_of(client, slot, checkpoint).map(drop)
}

/// The checkpoint of a reused slot and what its open does with it, `None` when it saved no position; refused when another reader advanced the slot past it.
fn open_verdict_of(
    client: &mut postgres::Client,
    slot: &str,
    checkpoint: Option<&std::path::Path>,
) -> Result<Option<(Position, OpenVerdict)>> {
    let Some(saved) = checkpoint.map(Position::load).transpose()?.flatten() else {
        return Ok(None);
    };
    let Some(own) = saved.json().get("lsn").and_then(|v| v.as_str()) else {
        return Ok(None);
    };
    let confirmed: Option<String> = client
        .query_typed_one(
            "SELECT confirmed_flush_lsn::pg_catalog.text FROM pg_replication_slots WHERE slot_name = $1",
            &[(&slot, Type::NAME)],
        ).pg()?
        .get(0);
    match open_verdict(slot, &saved, own, confirmed.as_deref()) {
        OpenVerdict::Refuse(why) => Err(crate::source::cdc::checkpoint_identity::log_gap(why)),
        verdict @ (OpenVerdict::Adopt(_) | OpenVerdict::Mark | OpenVerdict::Keep) => {
            Ok(Some((saved, verdict)))
        }
    }
}

/// Rewrite the checkpoint an older release left beside a reused slot in the form this release writes.
fn settle_the_checkpoint(
    client: &mut postgres::Client,
    slot: &str,
    checkpoint: Option<&std::path::Path>,
) -> Result<()> {
    let Some(path) = checkpoint else {
        return Ok(());
    };
    match open_verdict_of(client, slot, checkpoint)? {
        Some((saved, OpenVerdict::Adopt(at))) => {
            log::warn!(target: "rivet::source::postgres::cdc",
                "pg cdc: slot '{slot}' is confirmed at {at}, past {own}, the checkpoint an earlier \
                 rivet wrote: that release advanced its slot over spans without a change before \
                 it saved the checkpoint, so the slot's position is taken this once and the \
                 checkpoint rewritten; from now on a slot past the checkpoint is refused",
                own = saved.json()["lsn"].as_str().unwrap_or_default()
            );
            adopted(&saved, &at).save(path)
        }
        Some((saved, OpenVerdict::Mark)) => confirmed_first(&saved).save(path),
        Some((_, OpenVerdict::Keep | OpenVerdict::Refuse(_))) | None => Ok(()),
    }
}

/// What the open does with a reused slot and the checkpoint `saved` at `own`.
#[derive(Debug, PartialEq)]
enum OpenVerdict {
    /// Another reader advanced the slot past a checkpoint this release wrote.
    Refuse(String),
    /// An older release's checkpoint behind its slot: take the slot's position, once.
    Adopt(String),
    /// An older release's checkpoint at or past its slot: rewrite it in this release's form.
    Mark,
    /// This release's checkpoint, the slot not past it.
    Keep,
}

fn open_verdict(slot: &str, saved: &Position, own: &str, confirmed: Option<&str>) -> OpenVerdict {
    let marked = saved.json().get(CONFIRMED_FIRST).and_then(|v| v.as_bool()) == Some(true);
    match (slot_advanced_by_another(slot, own, confirmed), marked) {
        (Some(why), true) => seeded!(
            "pg-foreign-advance-adopted",
            OpenVerdict::Adopt(confirmed.unwrap_or_default().to_string()),
            OpenVerdict::Refuse(why)
        ),
        (Some(_why), false) => seeded!(
            "pg-upgrade-false-log-gap",
            OpenVerdict::Refuse(_why),
            OpenVerdict::Adopt(confirmed.unwrap_or_default().to_string())
        ),
        (None, false) => OpenVerdict::Mark,
        (None, true) => OpenVerdict::Keep,
    }
}

/// `saved` moved to the slot's position `lsn`, in this release's form.
fn adopted(saved: &Position, lsn: &str) -> Position {
    let mut json = saved.json().clone();
    if let Some(obj) = json.as_object_mut() {
        obj.insert("lsn".to_string(), json!(lsn));
    }
    confirmed_first(&Position::new(json))
}

/// The refusal for a slot confirmed past `own`, the checkpoint's position; `None` when it is not.
fn slot_advanced_by_another(slot: &str, own: &str, confirmed: Option<&str>) -> Option<String> {
    let (own_n, conf_n) = (parse_lsn(own)?, parse_lsn(confirmed?)?);
    (conf_n > own_n
        && seeded!(
            "pg-slot-advanced-by-another-reader",
            own_n == u64::MAX,
            true
        ))
    .then(|| {
        format!(
            "pg cdc: slot '{slot}' is confirmed at {}, past {own}, the last position rivet \
             confirmed for this export (its checkpoint): another reader consumed the changes \
             between them from this slot (a second config of this cluster with the same slot \
             name), so they are lost to this stream. Give every config its own slot, \
             checkpoint and state, then {}",
            confirmed.unwrap_or_default(),
            crate::source::cdc::checkpoint_identity::RECOVER
        )
    })
}

/// Why a configured table the schema probe cannot prepare is refused.
pub(crate) fn table_probe_refusal(
    table: &str,
    sqlstate: Option<&str>,
    said: &str,
) -> anyhow::Error {
    if sqlstate == Some("42P01") {
        return crate::source::cdc::table_absent(
            "pg",
            table,
            "as this connection's search_path resolves it",
        );
    }
    crate::source::cdc::table_unreadable("pg", table, said)
}

/// Why this server cannot host the drain: `wal_level` below `logical`, or a bounded drain on a standby.
pub(crate) fn server_refusal(wal_level: &str, bounded: bool, in_recovery: bool) -> Option<String> {
    if wal_level != "logical" {
        return Some(format!(
            "pg cdc: this server runs wal_level = {wal_level}, and logical decoding needs \
             wal_level = logical; nothing was read or written. Set wal_level = logical in \
             postgresql.conf (ALTER SYSTEM SET wal_level = logical), restart the server, then \
             re-run."
        ));
    }
    (bounded && in_recovery).then(|| {
        "pg cdc: bounded (until_current) CDC cannot run on a PostgreSQL standby — it is in \
         recovery, where pg_current_wal_lsn() is unavailable; nothing was read or written. \
         Stream continuously (until_current: false; PostgreSQL 16+, where a standby can host a \
         logical slot) or point the source at the primary."
            .to_string()
    })
}

/// Where one decoded transaction goes, given its COMMIT LSN.
#[derive(Debug, PartialEq)]
pub(crate) enum TxDisposition {
    /// New and in-bound — yield it and advance the frontier.
    Yield,
    /// At/below the frontier: an un-acked re-read from a prior peek — drop.
    AlreadyYielded,
    /// Past the open-time bound: the bounded run stops here.
    PastBound,
}

/// Bound check FIRST: a commit past the ceiling must stop the run even on the very first peek (frontier still 0).
pub(crate) fn tx_disposition(commit_lsn: u64, frontier: u64, bound: Option<u64>) -> TxDisposition {
    if bound.is_some_and(|b| commit_lsn > b) {
        TxDisposition::PastBound
    } else if commit_lsn > frontier {
        TxDisposition::Yield
    } else {
        TxDisposition::AlreadyYielded
    }
}

/// What is owed downstream once a transaction is yielded.
pub(crate) fn owed_after_yield(
    owed_through: Option<u64>,
    commit_lsn: u64,
    buffered_rows: usize,
    spilled: bool,
) -> Option<u64> {
    if buffered_rows > 0 || spilled {
        Some(commit_lsn)
    } else {
        owed_through
    }
}

/// What stays owed downstream after the sink acked `acked`.
fn owed_after_ack(owed_through: Option<u64>, acked: Option<u64>) -> Option<u64> {
    owed_through.filter(|owed| {
        seeded!(
            "ack-past-unwritten",
            acked.is_none(),
            acked.is_none_or(|a| a < *owed)
        )
    })
}

/// Wire budget per peek: the sink's ack cadence (the part rollover), clamped to the `pg_logical_slot_peek_changes` int4 arg.
#[expect(clippy::as_conversions)]
fn wire_budget(peek: crate::source::cdc::PeekBound) -> i32 {
    peek.rows_capped().min(i32::MAX as usize) as i32
}

/// A per-run nonce for the drain barrier.
fn run_nonce() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static SEQ: AtomicU64 = AtomicU64::new(0);
    format!(
        "{}-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_micros())
    )
}

/// Is this `test_decoding` line rivet's own barrier, carrying `nonce`?
pub(crate) fn is_barrier_line(line: &str, nonce: &str) -> bool {
    let Some((head, content)) = td_line::message_parts(line) else {
        return false;
    };
    head.contains(&format!("prefix: {BARRIER_PREFIX},")) && content.trim_end() == nonce
}

/// The later of the release target held and a message's position: a re-peek reads a message again, and the target must stay past the commits read after it.
pub(super) fn later_lsn(held: Option<String>, message: String) -> String {
    match held {
        Some(held)
            if seeded!(
                "re-read-message-lowers-the-release-target",
                false,
                parse_lsn(&held) > parse_lsn(&message)
            ) =>
        {
            held
        }
        _ => message,
    }
}

/// Whether a WAL position lies past a bounded drain's open-time ceiling; an unbounded drain has none.
pub(crate) fn past_the_bound(lsn: &str, bound: Option<u64>) -> bool {
    tx_disposition(parse_lsn(lsn).unwrap_or(0), 0, bound) == TxDisposition::PastBound
}

/// Whether a `test_decoding` line is a logical message emitted outside any transaction.
pub(crate) fn is_standalone_message(line: &str) -> bool {
    line.starts_with("message: transactional: 0 ")
}

/// The prefix rivet stamps on its own logical messages.
pub(crate) use crate::source::postgres::pgoutput::BARRIER_PREFIX;

/// Parse a `pg_lsn` rendering `X/Y` (two hex halves of a 64-bit position) into a comparable `u64`.
pub(crate) fn parse_lsn(lsn: &str) -> Option<u64> {
    let (hi, lo) = lsn.split_once('/')?;
    let hi = u32::from_str_radix(hi.trim(), 16).ok()?;
    let lo = u32::from_str_radix(lo.trim(), 16).ok()?;
    Some((u64::from(hi) << 32) | u64::from(lo))
}

/// Frame one raw `test_decoding` wire row — `(lsn, data)` — as spill bytes.
fn encode_wire_row(lsn: &str, data: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + lsn.len() + data.len());
    out.extend_from_slice(&to_u32(lsn.len()).to_be_bytes());
    out.extend_from_slice(lsn.as_bytes());
    out.extend_from_slice(data.as_bytes());
    out
}

/// Inverse of [`encode_wire_row`].
fn decode_wire_row(rec: &[u8]) -> Result<(String, String)> {
    let Some((width, body)) = rec.split_first_chunk() else {
        crate::rivet_bail!(
            crate::error::codes::INTERNAL_SPILL,
            "pg cdc spill: a record of {} bytes holds no frame",
            rec.len()
        );
    };
    #[expect(clippy::as_conversions)]
    let n = u32::from_be_bytes(*width) as usize;
    let (lsn, data) = body.split_at_checked(n).ok_or_else(|| {
        crate::error::coded(
            crate::error::codes::INTERNAL_SPILL,
            format!(
                "pg cdc spill: a record declares a {n}-byte lsn the {}-byte frame \
                 does not hold",
                rec.len()
            ),
        )
    })?;
    let lsn = std::str::from_utf8(lsn).map_err(|e| {
        crate::error::coded(
            crate::error::codes::INTERNAL_SPILL,
            format!("pg cdc spill: the lsn is not utf-8: {e}"),
        )
    })?;
    let data = std::str::from_utf8(data).map_err(|e| {
        crate::error::coded(
            crate::error::codes::INTERNAL_SPILL,
            format!("pg cdc spill: the row is not utf-8: {e}"),
        )
    })?;
    Ok((lsn.to_string(), data.to_string()))
}

impl ChangeStream for PgChangeStream {
    fn row_image(&mut self, tables: &[String]) -> Result<crate::source::cdc::RowImage> {
        let images = Self::old_images_on(&mut self.client, tables)?;
        for (t, img) in &images {
            if let OldImage::NoKey(why) = img {
                log::warn!(target: "rivet::source::postgres::cdc", "postgres cdc: {}", no_old_key_warning(t, *why));
            }
        }
        Ok(row_image_verdict(&images))
    }

    fn retention_warnings(&mut self) -> Vec<String> {
        slot_retention::pg_retention_warnings_on(&mut self.client, &self.slot.name)
    }

    fn checkpoint_of(&self, position: &Position) -> Position {
        confirmed_first(position)
    }

    fn engine(&self) -> crate::config::SourceType {
        crate::config::SourceType::Postgres
    }

    fn readable_columns(&self, configured: &str) -> Option<ReadableColumns> {
        self.scope.readable.as_ref()?.get(configured).cloned()
    }

    fn waiting(&mut self) -> Option<&mut dyn crate::source::cdc::Waiting> {
        None
    }
    fn next_change(&mut self) -> Option<Result<ChangeEvent>> {
        loop {
            while self.held.is_empty() && !self.window.exhausted {
                if let Err(e) = self.fill() {
                    return Some(Err(e));
                }
            }
            if !self.held.is_empty() {
                match self.next_held() {
                    Some(handed) => return Some(handed),
                    None => continue,
                }
            }
            self.release_empty_frontier();
            if self.window.exhausted {
                return None;
            }
        }
    }

    /// Advance the slot's `confirmed_flush_lsn` to the last durably-written change.
    fn ack(&mut self, position: &Position) -> Result<()> {
        let lsn = position
            .0
            .get("lsn")
            .and_then(|v| v.as_str())
            .ok_or_else(|| {
                crate::error::coded(
                    crate::error::codes::INTERNAL_SOURCE_INVARIANT,
                    "pg cdc ack: position missing 'lsn'".to_string(),
                )
            })?
            .to_string();
        self.advance_slot(&lsn)?;
        self.window.owed_through = owed_after_ack(self.window.owed_through, parse_lsn(&lsn));
        Ok(())
    }

    fn resolved_identity(&self, _configured: &str) -> Option<(String, String)> {
        None
    }

    fn drained_frontier(&self) -> Option<Position> {
        None
    }
}

/// The relations a `test_decoding` TRUNCATE line names; empty if the line is not a TRUNCATE.
pub(crate) fn truncate_targets(data: &str) -> Vec<(String, String)> {
    td_line::truncate_relations(data).map_or_else(Vec::new, |relations| {
        split_top_level_commas(relations)
            .into_iter()
            .map(|q| split_qualified_ident(q.trim()))
            .collect()
    })
}

/// Refuse a TRUNCATE on a captured table, naming why re-running cannot fix it; `past` is the end of the transaction that truncated.
pub(crate) fn truncate_refusal_message(
    slot: &str,
    past: &str,
    schema: &str,
    table: &str,
) -> String {
    let qualified = if schema.is_empty() {
        table.to_string()
    } else {
        format!("{schema}.{table}")
    };
    format!(
        "pg cdc: `{qualified}` was TRUNCATEd, and this reader cannot represent that as a \
         change. Skipping it would leave every row the truncate removed sitting in the \
         destination with no DELETE to retract it — the source empty, the destination \
         not, permanently, because those rows left the source without events and no \
         later capture can reconcile them. \
         \
         AND THIS RUN WILL NOT MOVE ON ITS OWN. The peek is non-consuming, so the \
         slot still sits on this commit: every later run meets it first and clean \
         changes queued BEHIND it are blocked too, while the un-acked slot pins WAL. \
         MEASURED — a truncate followed by an ordinary INSERT leaves the second run \
         failing identically. \
         \
         First get the slot past this commit: \
         `SELECT pg_replication_slot_advance('{slot}', '{past}')`. That passes the whole \
         transaction, with its changes to other tables of this stream, so re-baseline every table. \
         Re-baselining ALONE leaves the capture wedged, because the slot has not moved. \
         Then: {}",
        crate::source::cdc::checkpoint_identity::RECOVER
    )
}

/// Whether a configured name names its schema itself, so the connection's `search_path` has nothing to decide.
pub(crate) fn names_its_schema(cfg: &str) -> bool {
    cfg.contains('.')
        || seeded!(
            "pg-cdc-bare-name-routes-every-schema",
            !cfg.is_empty(),
            false
        )
}

/// The same events, each closing a transaction of its own.
#[cfg(feature = "seeded")]
fn every_event_committed(events: Vec<ChangeEvent>) -> Vec<ChangeEvent> {
    let committed = |e: ChangeEvent| ChangeEvent {
        committed: true,
        ..e
    };
    events.into_iter().map(committed).collect()
}

/// The schema each table written without one resolves to on this connection.
fn search_path_schemas(
    client: &mut Client,
    names: &mut TableNames,
    tables: &[String],
) -> Result<HashMap<String, String>> {
    let mut bare_schema = HashMap::new();
    for cfg in tables {
        if let Some(sch) = &names.of(client, cfg)?.search_path_schema {
            bare_schema.insert(cfg.clone(), sch.clone());
        }
    }
    Ok(bare_schema)
}

/// The end of the write-ahead log now: where a bounded run stops.
fn log_end(client: &mut Client) -> Result<Option<u64>> {
    use anyhow::Context as _;
    let lsn: String = client
        .query_typed_one("SELECT pg_current_wal_lsn()::pg_catalog.text", &[])
        .pg()
        .context(
            "bounded (until_current) CDC pins its ceiling with pg_current_wal_lsn(), \
             which is unavailable during recovery — on a standby, stream continuously \
             (until_current: false) or point the source at the primary",
        )?
        .get(0);
    Ok(parse_lsn(&lsn))
}

/// Where a stream opened now stops: a bounded one at the log's end and its marker, another nowhere.
fn opening_window(client: &mut Client, slot: &str, mode: DrainMode) -> Result<Window> {
    let (bound, barrier) = match mode.is_bounded() {
        true => (log_end(client)?, emit_barrier(client, slot)),
        false => (None, None),
    };
    Ok(Window {
        bound,
        barrier,
        frontier: 0,
        frontier_text: None,
        owed_through: None,
        exhausted: false,
    })
}

/// Write the marker a bounded run drains to; `None` when the server refuses it and the log's end has to do.
fn emit_barrier(client: &mut Client, slot: &str) -> Option<String> {
    let nonce = format!("{}-{}", slot, run_nonce());
    match client.query_typed(
        "SELECT pg_logical_emit_message(false, $1, $2), txid_current()",
        &[(&BARRIER_PREFIX, Type::TEXT), (&nonce, Type::TEXT)],
    ) {
        Ok(_) => Some(nonce),
        Err(e) => {
            log::warn!(target: "rivet::source::postgres::cdc",
                "pg cdc: could not emit the drain barrier ({e}); falling back to \
             the pg_current_wal_lsn() ceiling, which stops at the first commit \
             past an open-time snapshot rather than at an exact marker. The \
             run still terminates and loses nothing — the boundary is just \
             approximate."
            );
            None
        }
    }
}

/// The type labels of a captured table's change that the session has not met, in the order they appear.
fn unmet_labels<'a>(
    line: &'a td_line::Line<'_>,
    configured: &[String],
    bare_schema: &HashMap<String, String>,
    known: &std::collections::HashSet<String>,
) -> Vec<&'a str> {
    let (schema, table) = split_qualified_ident(line.relations);
    if !routes(configured, bare_schema, &schema, &table)
        || seeded!("pg-cdc-new-column-type-not-read-after-open", true, false)
    {
        return Vec::new();
    }
    let mut unmet: Vec<&str> = Vec::new();
    for col in line.new.iter().chain(line.old.iter().flatten()) {
        if !known.contains(&col.typ) && !unmet.contains(&col.typ.as_str()) {
            unmet.push(&col.typ);
        }
    }
    unmet
}

/// Whether a change of `schema.table` is captured.
pub(crate) fn routes(
    configured: &[String],
    bare_schema: &HashMap<String, String>,
    schema: &str,
    table: &str,
) -> bool {
    configured.is_empty()
        || configured.iter().any(|c| {
            crate::source::cdc::sink::table_matches(
                crate::config::SourceType::Postgres,
                c,
                schema,
                table,
            ) && bare_schema.get(c).is_none_or(|s| s == schema)
        })
}

/// Whether a change of `schema.table` reaches a configured name only as a bare name's same-named relation of another schema than the one the search_path resolved.
pub(crate) fn is_a_foreign_twin(
    configured: &[String],
    bare_schema: &HashMap<String, String>,
    schema: &str,
    table: &str,
) -> bool {
    !bare_schema.is_empty()
        && !routes(configured, bare_schema, schema, table)
        && routes(configured, &HashMap::new(), schema, table)
}

/// Parse one `test_decoding` line into a canonical change, or `None` for the `BEGIN`/`COMMIT` markers and anything unrecognised.
pub fn parse_test_decoding(
    lsn: &str,
    data: &str,
    domains: &Domains,
) -> Result<Option<ChangeEvent>> {
    parse_test_decoding_keeping(lsn, data, domains, None)
}

type Keep<'a, 'r> = Option<&'r dyn Fn(&str, &str) -> Option<&'a [String]>>;

/// [`parse_test_decoding`] keeping only the columns `keep` names for the line's table (all when it names none); an update that changed none of them is no change.
pub(crate) fn parse_test_decoding_keeping(
    lsn: &str,
    data: &str,
    domains: &Domains,
    keep: Keep<'_, '_>,
) -> Result<Option<ChangeEvent>> {
    let Some(line) = td_line::tokenize(data) else {
        return Ok(None);
    };
    decode_line(lsn, line, domains, keep)
}

/// Why a change is refused when a column's value has no faithful reading.
fn undecodable_refusal(schema: &str, table: &str, cols: &[ParsedColumn]) -> Option<String> {
    let bad: Vec<&str> = cols
        .iter()
        .filter(|c| c.unrepresentable)
        .map(|c| c.name.as_str())
        .collect();
    (!bad.is_empty()).then(|| {
        format!(
            "pg cdc: {schema}.{table}: column(s) [{}] hold a value rivet cannot decode \
             faithfully (e.g. `infinity`, a BC date, a time of 24:00:00). rivet \
             refuses rather than writing NULL, because a NULL here is \
             indistinguishable from a genuinely absent value and every count and \
             checksum would agree about the loss. Map such values to representable \
             ones in the source, or exclude the column from capture.",
            bad.join(", ")
        )
    })
}

/// Why a change is refused when the source did not log a value it left unchanged.
fn lost_toast_refusal(schema: &str, table: &str, unrecovered: &[String]) -> Option<String> {
    (!unrecovered.is_empty()).then(|| {
        format!(
            "pg cdc: {schema}.{table}: column(s) [{}] arrived as an unchanged-TOAST \
             datum with no pre-image value — logical decoding does not re-log an \
             externally stored value that an UPDATE leaves unchanged, so rivet cannot \
             recover it and refuses to write the literal `unchanged-toast-datum` marker \
             as data. Capture the full pre-image so the value is preserved: \
             ALTER TABLE {schema}.{table} REPLICA IDENTITY FULL;",
            unrecovered.join(", ")
        )
    })
}

/// The values of one row image and the names they stand under.
type NamedImage = (Image, Names);

/// The values of one row image, one per column.
type Image = Vec<RivetValue>;

/// The column names a row image stands under.
type Names = std::sync::Arc<[String]>;

/// The before and after image of a change, then the names of the main image and of a before image that has its own.
fn images(
    op: ChangeOp,
    cols: Vec<RivetValue>,
    old: Option<NamedImage>,
    names: Names,
) -> (Option<Image>, Option<Image>, Option<Names>, Option<Names>) {
    match op {
        ChangeOp::Delete => (Some(cols), None, Some(names), None),
        ChangeOp::Update => {
            let (before, before_names) = old.unzip();
            let (before, before_names) = seeded!(
                "absent-old-cell-read-as-moved-key",
                (
                    before.zip(before_names).map(|(v, bn)| {
                        names
                            .iter()
                            .map(|n| {
                                let at = bn.iter().position(|b| b == n);
                                match at.and_then(|i| v.get(i)) {
                                    Some(old) => old.clone(),
                                    None => RivetValue::Null,
                                }
                            })
                            .collect::<Vec<RivetValue>>()
                    }),
                    None
                ),
                (before, before_names)
            );
            (before, Some(cols), Some(names), before_names)
        }
        ChangeOp::Insert => (None, Some(cols), Some(names), None),
    }
}

/// One tokenized `test_decoding` line as a canonical change, keeping only the columns `keep` names for its table.
fn decode_line(
    lsn: &str,
    line: td_line::Line<'_>,
    domains: &Domains,
    keep: Keep<'_, '_>,
) -> Result<Option<ChangeEvent>> {
    let (schema, table) = split_qualified_ident(line.relations);
    let op = match line.op {
        td_line::LineOp::Insert => ChangeOp::Insert,
        td_line::LineOp::Update => ChangeOp::Update,
        td_line::LineOp::Delete => ChangeOp::Delete,
    };
    let current = domains.current(&schema, &table);
    let written: Vec<(String, String)> = if domains.says_types {
        let of = |c: &td_line::RawColumn| (c.name.clone(), c.typ.clone());
        line.new.iter().map(of).collect()
    } else {
        Vec::new()
    };
    let (new, old) = match domains.declared_text.columns(&table) {
        Some(text) => (
            as_declared_text(line.new, domains, current, text),
            line.old
                .map(|o| as_declared_text(o, domains, current, text)),
        ),
        None => (line.new, line.old),
    };
    let mut named = map_columns(new, domains, current);
    let mut old_named = old.map(|o| map_columns(o, domains, current));
    let keep = keep.and_then(|of| of(&schema, &table));
    if let Some(keep) = keep {
        let readable = |c: &ParsedColumn| keep.contains(&c.name);
        named.retain(readable);
        if let Some(o) = old_named.as_mut() {
            o.retain(readable);
        }
    }

    let unrecovered = recover_unchanged_toast(&mut named, old_named.as_deref());
    let refused = |cols: &[ParsedColumn]| {
        undecodable_refusal(&schema, &table, cols)
            .or_else(|| unresolved_label_refusal(&schema, &table, &domains.slot, cols))
            .or_else(|| shifted_label_refusal(&schema, &table, &domains.slot, cols))
    };
    let infinity_poison = refused(&named);
    let before_poison = old_named.as_deref().and_then(refused);
    let poison = lost_toast_refusal(&schema, &table, &unrecovered);

    let names: std::sync::Arc<[String]> = named.iter().map(|c| c.name.clone()).collect();
    let image_types = domains.says_types.then(|| {
        written
            .into_iter()
            .filter(|(n, _)| names.contains(n))
            .map(|(_, t)| t)
            .collect()
    });
    let cols: Vec<RivetValue> = named.into_iter().map(|c| c.value).collect();
    let old: Option<NamedImage> = old_named.map(|o| {
        let kept: Vec<ParsedColumn> = o.into_iter().filter(|c| !c.toast_unchanged).collect();
        let old_names = kept.iter().map(|c| c.name.clone()).collect();
        (kept.into_iter().map(|c| c.value).collect(), old_names)
    });
    let (before, after, image_names, before_names) = images(op, cols, old, names);
    let poisoned = [&poison, &infinity_poison, &before_poison]
        .iter()
        .any(|p| p.is_some());
    if keep.is_some()
        && seeded!("column-grants-pg-hidden-only-update-delivered", false, true)
        && op == ChangeOp::Update
        && !poisoned
        && let (Some(before), Some(after), Some(names), Some(before_names)) =
            (&before, &after, &image_names, &before_names)
        && column_grants::only_unread_columns_changed(names, after, before_names, before)
    {
        return Ok(None);
    }
    Ok(Some(ChangeEvent {
        op,
        schema,
        table,
        before,
        after,
        image_names,
        position: Position::new(json!({ "lsn": lsn })),
        committed: false,
        seq: 0,
        poison: poison.or(infinity_poison),
        row_id: None,
        before_names,
        before_poison,
        image_labels: None,
        image_types,
    }))
}

/// What a table's replica identity puts in the old image of an UPDATE and a DELETE.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum OldImage {
    WholeRow,
    PrimaryKey,
    IndexColumns,
    NoKey(NoOldKey),
}

/// Why a table's changes carry no old image at all.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum NoOldKey {
    IdentityNothing,
    DroppedIdentityIndex,
    DeferrableKey,
    NoPrimaryKey,
}

/// The old image `relreplident` gives: `pk_immediate` is the primary key's `indimmediate`, `identity_index` whether an `indisreplident` index exists.
pub(crate) fn old_image(
    relreplident: &str,
    pk_immediate: Option<bool>,
    identity_index: bool,
) -> OldImage {
    match (relreplident, pk_immediate) {
        ("f", _) => OldImage::WholeRow,
        ("i", _) if identity_index => OldImage::IndexColumns,
        ("i", _) => OldImage::NoKey(NoOldKey::DroppedIdentityIndex),
        ("n", _) => OldImage::NoKey(NoOldKey::IdentityNothing),
        (_, Some(true)) => OldImage::PrimaryKey,
        (_, Some(false)) => OldImage::NoKey(NoOldKey::DeferrableKey),
        (_, None) => OldImage::NoKey(NoOldKey::NoPrimaryKey),
    }
}

/// Why `table`'s changes carry no old image, and the statement that gives them one.
pub(crate) fn no_old_key_cause(table: &str, why: NoOldKey) -> (String, String) {
    match why {
        NoOldKey::IdentityNothing => (
            "has REPLICA IDENTITY NOTHING".to_string(),
            format!(
                "Run `ALTER TABLE {table} REPLICA IDENTITY FULL;`, or `ALTER TABLE {table} \
                 REPLICA IDENTITY DEFAULT;` if it has a primary key"
            ),
        ),
        NoOldKey::DroppedIdentityIndex => (
            "has REPLICA IDENTITY USING INDEX on an index that no longer exists, which PostgreSQL \
             treats as NOTHING"
                .to_string(),
            format!(
                "Run `ALTER TABLE {table} REPLICA IDENTITY FULL;`, or `ALTER TABLE {table} \
                 REPLICA IDENTITY USING INDEX <index>;` on an existing unique index of NOT NULL \
                 columns"
            ),
        ),
        NoOldKey::DeferrableKey => (
            "has a DEFERRABLE primary key, which PostgreSQL does not use as the replica identity"
                .to_string(),
            format!(
                "Run `ALTER TABLE {table} REPLICA IDENTITY FULL;` (the key stays deferrable), or \
                 `ALTER TABLE {table} REPLICA IDENTITY USING INDEX <index>;` on a non-deferrable \
                 unique index of the key columns (that index checks uniqueness row by row, so it \
                 rejects a statement such as `SET id = id + 1`)"
            ),
        ),
        NoOldKey::NoPrimaryKey => (
            "has no primary key and REPLICA IDENTITY DEFAULT".to_string(),
            format!("Run `ALTER TABLE {table} REPLICA IDENTITY FULL;`, or give it a primary key"),
        ),
    }
}

/// The run-start warning for a captured table whose changes carry no old image, with its remedy.
pub(crate) fn no_old_key_warning(table: &str, why: NoOldKey) -> String {
    let (cause, remedy) = no_old_key_cause(table, why);
    format!(
        "table {table} {cause}, so an UPDATE carries no old values and a DELETE carries no \
         columns at all: a DELETE retracts nothing downstream, and an UPDATE that changes the key \
         leaves the old key live. {remedy}"
    )
}

/// The delete-image verdict over the captured tables whose DELETE carries only a key.
pub(crate) fn row_image_verdict(images: &[(String, OldImage)]) -> crate::source::cdc::RowImage {
    use crate::source::cdc::RowImage;
    let keyed: Vec<String> = images
        .iter()
        .filter_map(|(t, img)| match img {
            OldImage::PrimaryKey => Some(format!("{t} (its primary key)")),
            OldImage::IndexColumns => Some(format!(
                "{t} (its replica identity index's columns; an UPDATE that changes a key column \
                 outside that index stays one update)"
            )),
            OldImage::WholeRow | OldImage::NoKey(_) => None,
        })
        .collect();
    if keyed.is_empty() {
        return RowImage::Whole;
    }
    let statements: Vec<String> = images
        .iter()
        .filter(|(_, img)| matches!(img, OldImage::PrimaryKey | OldImage::IndexColumns))
        .map(|(t, _)| format!("ALTER TABLE {t} REPLICA IDENTITY FULL;"))
        .collect();
    RowImage::KeyOnlyDeletes {
        why: format!(
            "{} of the captured table(s) put only a key in a DELETE, while INSERT and UPDATE keep \
             their whole new-row image: {}. If the before-image matters, run `{}`",
            keyed.len(),
            keyed.join(", "),
            statements.join(" ")
        ),
    }
}

/// One parsed `test_decoding` column: name, typed value, and the wire forms that decide whether it may be delivered.
struct ParsedColumn {
    name: String,
    value: RivetValue,
    toast_unchanged: bool,
    unrepresentable: bool,
    unresolved: Option<String>,
    shifted: Option<String>,
}

/// The re-baseline order a refusal prints, each step built by its own seeded switch.
fn rebaseline_steps(slot: &str) -> String {
    let drop_slot = seeded!(
        "pg-cdc-refusal-remedy-omits-the-slot-drop",
        String::new(),
        format!(
            "first drop its slot (`SELECT pg_drop_replication_slot('{slot}')` on the source): \
             a PostgreSQL stream resumes from its slot, not from a checkpoint file, and a \
             re-baseline that keeps the slot reads the same log from the same position and \
             refuses again; then "
        )
    );
    let truncate = seeded!(
        "pg-cdc-refusal-remedy-omits-the-changes-truncate",
        "",
        "truncate its `<table>__changes` table if a warehouse load consumes the stream, "
    );
    let late = seeded!(
        "pg-cdc-refusal-remedy-omits-the-late-drop-recovery",
        "",
        " If a re-baseline already ran before the slot was dropped, it wrote a snapshot into \
         the destination and `cdc_snapshot` rows and then refused: dropping the slot now and \
         re-running ends in RIVET_SOURCE_CDC_LOG_GAP, so move those files out and delete \
         those rows again first."
    );
    format!(
        "Re-baseline the stream in this order: {drop_slot}delete the checkpoint file \
         if there is one, move every file out of the export's destination, delete the export's `cdc_snapshot` rows, {truncate}give it \
         `cdc.initial: snapshot`, and re-run. The new baseline reads the table as it is now, \
         under the column's current type.{late}"
    )
}

/// Why a change that carries a value written under a type label no catalog type holds is refused, or `None` when it carries none.
fn unresolved_label_refusal(
    schema: &str,
    table: &str,
    slot: &str,
    cols: &[ParsedColumn],
) -> Option<String> {
    let bad: Vec<String> = cols
        .iter()
        .filter_map(|c| {
            c.unresolved
                .as_ref()
                .map(|label| format!("{} (type {label})", c.name))
        })
        .collect();
    (!bad.is_empty()).then(|| {
        format!(
            "pg cdc: {schema}.{table}: column(s) [{}] hold a value written under a type that no \
             catalog type bears under that name now: it was dropped, renamed or moved to another \
             schema after the change was written. The log records only a type's name, never its \
             definition, so rivet cannot tell how the value is to be read, and refuses rather \
             than reading it as text, which delivers wrong bytes for a binary type. {}",
            bad.join(", "),
            rebaseline_steps(slot)
        )
    })
}

/// Why a change that carries a value whose type name may have been taken by another type since is refused, or `None` when it carries none.
fn shifted_label_refusal(
    schema: &str,
    table: &str,
    slot: &str,
    cols: &[ParsedColumn],
) -> Option<String> {
    let bad: Vec<String> = cols
        .iter()
        .filter_map(|c| {
            c.shifted
                .as_ref()
                .map(|label| format!("{} (type {label})", c.name))
        })
        .collect();
    (!bad.is_empty()).then(|| {
        format!(
            "pg cdc: {schema}.{table}: column(s) [{}] hold a value written under a type name \
             that may mean another type now: a type or schema of that name was created, altered, \
             renamed or dropped since, and the type it means now does not read the value as the \
             column's own type does. The log records only a type's name, never its definition, so \
             rivet refuses rather than writing a value the source may never have held. \
             No change is lost: they stay in the slot. To deliver every one of them, \
             make the name mean its old type for one run: rename the type that bears \
             it now away, create a domain of that name over the type it stood for, \
             re-run, then drop that domain and give the name back. If the table no longer \
             has a column of the name above, add one of that old type for the same run. \
             If the column has since been given a type that reads the value otherwise, only a \
             re-baseline is left, and it delivers the rows as they are now, without the \
             changes between. {}",
            bad.join(", "),
            rebaseline_steps(slot)
        )
    })
}

/// Whether batch delivers an array of this catalog type as the server's text, which CDC then keeps as the raw literal.
fn array_is_server_text(oid: u32, elem_typtype: &str) -> bool {
    let server_text = match postgres::types::Type::from_oid(oid) {
        Some(t) => arrow_convert::pg_server_text(&t),
        None => elem_typtype != "e",
    };
    server_text && !seeded!("cdc-array-text-parsed-as-list", true, false)
}

/// One type the open's catalog read reached from a captured column: its label, the base label when it is a domain, and the element's kind when it is an array.
struct ReachedType {
    oid: u32,
    label: String,
    base: Option<String>,
    elem_typtype: Option<String>,
}

/// The types a set of captured relations reach, with the types they decode through: a domain's base and an array's element, each read by its oid.
const REACHED_TYPES_SQL: &str = "\
    WITH RECURSIVE \
    w AS (SELECT s, r FROM unnest($1::pg_catalog.text[], $2::pg_catalog.name[]) AS w(s, r)), \
    cap AS ( \
        SELECT c.oid FROM w CROSS JOIN LATERAL ( \
            SELECT c.oid FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE c.relname = w.r AND (w.s IS NULL OR n.nspname = w.s) AND c.relkind IN ('r','p') OFFSET 0) c \
         WHERE NOT $3::pg_catalog.bool \
        UNION ALL \
        SELECT c.oid FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE $3::pg_catalog.bool AND c.relkind IN ('r','p') AND n.nspname NOT IN ('pg_catalog','information_schema','pg_toast')), \
    reached(oid) AS ( \
        SELECT a.atttypid FROM cap CROSS JOIN LATERAL ( \
            SELECT a.atttypid FROM pg_attribute a \
             WHERE a.attrelid = cap.oid AND a.attnum > 0 AND NOT a.attisdropped OFFSET 0) a \
        UNION \
        SELECT t.oid FROM pg_type t \
         WHERE pg_catalog.cardinality($5::pg_catalog.text[]) > 0 AND pg_catalog.format_type(t.oid, NULL) = ANY($5::pg_catalog.text[]) \
        UNION \
        SELECT n.oid FROM reached r CROSS JOIN LATERAL ( \
            SELECT CASE WHEN t.typtype = 'd' THEN t.typbasetype ELSE t.typelem END AS oid FROM pg_type t \
             WHERE t.oid = r.oid AND ((t.typtype = 'd' AND t.typbasetype <> 0) OR (t.typcategory = 'A' AND t.typelem <> 0)) OFFSET 0) n) \
    SELECT format_type(a.oid, NULL), \
           CASE WHEN a.typtype = 'd' THEN format_type(a.typbasetype, NULL) END, \
           a.oid, \
           CASE WHEN a.typcategory = 'A' AND a.typelem <> 0 THEN a.elem_typtype END \
      FROM reached r CROSS JOIN LATERAL ( \
            SELECT t.oid, t.typtype, t.typbasetype, t.typcategory, t.typelem, e.typtype::pg_catalog.text AS elem_typtype \
              FROM pg_type t LEFT JOIN pg_type e ON e.oid = t.typelem WHERE t.oid = r.oid OFFSET 0) a \
     WHERE a.oid <> ALL($4::pg_catalog.oid[])";

/// The `(schema, relation)` each configured name means, as `table_matches` reads it: a dotted name by its first dot, a bare name in the schema its search path resolved or in any.
fn captured_relations(
    configured: &[String],
    bare_schema: &HashMap<String, String>,
) -> (Vec<Option<String>>, Vec<String>) {
    configured
        .iter()
        .map(
            |c| match crate::source::cdc::identity::split_configured(c) {
                Some((s, t)) => (Some(s.to_string()), t.to_string()),
                None => (bare_schema.get(c).cloned(), c.clone()),
            },
        )
        .unzip()
}

/// A session names the tables it captures at its open; one with none decodes nothing yet and reads its types at its first captured change.
fn reads_types_at_open(configured: &[String]) -> bool {
    !configured.is_empty() || seeded!("pg-cdc-session-reads-whole-type-catalog", true, false)
}

/// A session with no configured table captures every table, so when it reads it reads every type.
fn reads_whole_catalog(configured: &[String]) -> bool {
    configured.is_empty() || seeded!("pg-cdc-session-reads-whole-type-catalog", true, false)
}

/// The types the captured relations' columns reach that the session has not decided, at the catalog as it is now.
fn read_reached_types(
    client: &mut Client,
    configured: &[String],
    bare_schema: &HashMap<String, String>,
    decided: &std::collections::HashSet<u32>,
) -> Result<Vec<ReachedType>> {
    let (schemas, relations) = captured_relations(configured, bare_schema);
    let all = reads_whole_catalog(configured);
    run_types_query(client, &schemas, &relations, all, &[], decided)
}

/// The types the catalog holds under these labels, each with the types it decodes through, though no captured column has them now.
fn read_named_types(client: &mut Client, labels: &[String]) -> Result<Vec<ReachedType>> {
    run_types_query(
        client,
        &[],
        &[],
        false,
        labels,
        &std::collections::HashSet::new(),
    )
}

/// The labels of a change that the types just read did not decide: a type its column no longer has, or one the catalog does not hold.
fn unreached_labels(unmet: &[&str], known: &std::collections::HashSet<String>) -> Vec<String> {
    unmet
        .iter()
        .filter(|l| !known.contains(**l))
        .map(|l| (*l).to_string())
        .collect()
}

/// Whether a change needs the types its table's columns hold now: they are not read yet and a column bears a label read by its column.
fn current_columns_wanted(
    domains: &Domains,
    configured: &[String],
    bare_schema: &HashMap<String, String>,
    line: &td_line::Line<'_>,
) -> bool {
    let (schema, table) = split_qualified_ident(line.relations);
    routes(configured, bare_schema, &schema, &table)
        && domains.current(&schema, &table).is_none()
        && line
            .new
            .iter()
            .chain(line.old.iter().flatten())
            .any(|c| domains.reads_current(&c.typ))
}

const COLUMN_TYPES_SQL: &str = "\
    WITH RECURSIVE col AS ( \
        SELECT a.attname::pg_catalog.text AS name, a.atttypid AS top, a.atttypid AS oid \
          FROM pg_namespace n \
          JOIN pg_class c ON c.relnamespace = n.oid \
          JOIN pg_attribute a ON a.attrelid = c.oid \
         WHERE n.nspname = $1::pg_catalog.text AND c.relname = $2::pg_catalog.text::pg_catalog.name \
           AND c.relkind IN ('r','p') AND a.attnum > 0 AND NOT a.attisdropped \
        UNION ALL \
        SELECT col.name, col.top, t.typbasetype \
          FROM col JOIN pg_type t ON t.oid = col.oid AND t.typtype = 'd') \
    SELECT col.name, pg_catalog.format_type(col.top, NULL), b.oid, \
           CASE WHEN b.typcategory = 'A' AND b.typelem <> 0 THEN e.typtype::pg_catalog.text END, \
           pg_catalog.format_type(b.oid, NULL) \
      FROM col JOIN pg_type b ON b.oid = col.oid AND b.typtype <> 'd' \
      LEFT JOIN pg_type e ON e.oid = b.typelem";

/// The base type of each named type, and whether neither its row nor its schema's changed since the slot's catalog horizon, which no unread change precedes.
const UNTOUCHED_TYPES_SQL: &str = "\
    WITH RECURSIVE d AS ( \
        SELECT t.oid AS top, t.oid, t.typtype, t.typbasetype, \
               pg_catalog.age(t.xmin) > pg_catalog.age(s.catalog_xmin) \
               AND pg_catalog.age(n.xmin) > pg_catalog.age(s.catalog_xmin) AS untouched \
          FROM pg_catalog.pg_type t \
          JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace \
          JOIN pg_catalog.pg_replication_slots s ON s.slot_name = $1::pg_catalog.text::pg_catalog.name \
         WHERE pg_catalog.format_type(t.oid, NULL) = ANY($2::pg_catalog.text[]) \
        UNION ALL \
        SELECT d.top, b.oid, b.typtype, b.typbasetype, d.untouched \
          FROM d JOIN pg_catalog.pg_type b ON b.oid = d.typbasetype AND d.typtype = 'd') \
    SELECT pg_catalog.format_type(oid, NULL), untouched FROM d WHERE typtype <> 'd'";

/// The one base type the named domains read by when the catalog holds every one of them untouched since the unread changes began; `None` leaves the name in doubt.
fn read_untouched_base(
    client: &mut Client,
    slot: &str,
    names: &[String],
) -> Result<Option<String>> {
    let rows = crate::connect::postgres::read_pinned_qualified(client, |c| {
        c.query(UNTOUCHED_TYPES_SQL, &[&slot, &names])
    })
    .pg()?;
    let found: Vec<(String, Option<bool>)> = rows.iter().map(|r| (r.get(0), r.get(1))).collect();
    Ok(untouched_base(names.len(), &found))
}

/// The base every one of `asked` names shares, when each was found and untouched.
fn untouched_base(asked: usize, found: &[(String, Option<bool>)]) -> Option<String> {
    let (first, _) = found.first()?;
    (found.len() == asked
        && found
            .iter()
            .all(|(base, untouched)| base == first && *untouched == Some(true)))
    .then(|| first.clone())
}

/// The type names of the batch the slot holds next, as the server spells them with only `pg_catalog` on the path.
fn read_written_names(
    client: &mut Client,
    slot: &str,
    batch_limit: i32,
) -> Result<std::collections::HashSet<String>> {
    let rows = crate::connect::postgres::read_pinned_qualified(client, |c| {
        c.query(
            "SELECT data FROM pg_catalog.pg_logical_slot_peek_changes($1, NULL, $2)",
            &[&slot, &batch_limit],
        )
    })
    .pg()?;
    let mut names = std::collections::HashSet::new();
    for r in &rows {
        let Some(line) = td_line::tokenize(r.get(0)) else {
            continue;
        };
        for c in line.new.into_iter().chain(line.old.into_iter().flatten()) {
            let name = owned_name(&c.typ);
            if !names.contains(name) {
                names.insert(name.to_string());
            }
        }
    }
    Ok(names)
}

/// The names with a schema that the session's own path may have printed as `label`.
fn written_as<'a>(label: &str, names: impl Iterator<Item = &'a String>) -> Vec<String> {
    names
        .filter(|n| {
            n.strip_suffix(label)
                .is_some_and(|schema| schema.is_empty() || schema.ends_with('.'))
        })
        .cloned()
        .collect()
}

/// The domain names of a captured change that may have been taken since it was written and are not proven yet.
fn names_in_doubt(
    domains: &Domains,
    configured: &[String],
    bare_schema: &HashMap<String, String>,
    line: &td_line::Line<'_>,
) -> std::collections::BTreeSet<String> {
    let (schema, table) = split_qualified_ident(line.relations);
    let Some(current) = domains
        .current(&schema, &table)
        .filter(|_| routes(configured, bare_schema, &schema, &table))
    else {
        return std::collections::BTreeSet::new();
    };
    line.new
        .iter()
        .chain(line.old.iter().flatten())
        .filter(|c| {
            let now = current.get(&c.name);
            c.value != "unchanged-toast-datum"
                && unresolved_as_text(c, now).is_none()
                && name_in_doubt(domains, c, now)
        })
        .map(|c| owned_name(&c.typ).to_string())
        .collect()
}

/// What a column of this label, wire type and element kind (set for an array) is delivered as: a list, the server's text, or neither.
fn column_now(label: String, oid: u32, elem_typtype: Option<&str>) -> ColumnNow {
    let list = elem_typtype.is_some_and(|e| !array_is_server_text(oid, e));
    let text = match elem_typtype {
        None => postgres::types::Type::from_oid(oid)
            .is_none_or(|t| arrow_convert::pg_text_delivered(&t)),
        Some(e) => {
            array_is_server_text(oid, e)
                && !seeded!(
                    "pg-cdc-unresolved-label-refused-under-a-text-array-column",
                    true,
                    false
                )
        }
    };
    let text_elems = list
        && match postgres::types::Type::from_oid(oid)
            .as_ref()
            .map(|t| t.kind())
        {
            Some(postgres::types::Kind::Array(e)) => arrow_convert::pg_text_delivered(e),
            Some(_) => false,
            None => elem_typtype == Some("e"),
        };
    ColumnNow {
        base: label.clone(),
        label,
        list,
        text,
        text_elems,
    }
}

/// The type each live column of a relation holds now, by column name.
fn read_column_types(
    client: &mut Client,
    schema: &str,
    table: &str,
) -> Result<HashMap<String, ColumnNow>> {
    let rows = client.query(COLUMN_TYPES_SQL, &[&schema, &table]).pg()?;
    Ok(rows
        .iter()
        .map(|r| {
            let elem: Option<String> = r.get(3);
            let now = ColumnNow {
                base: r.get(4),
                ..column_now(r.get(1), r.get(2), elem.as_deref())
            };
            (r.get(0), now)
        })
        .collect())
}

/// One run of the types statement over captured relations and type labels.
fn run_types_query(
    client: &mut Client,
    schemas: &[Option<String>],
    relations: &[String],
    all: bool,
    labels: &[String],
    decided: &std::collections::HashSet<u32>,
) -> Result<Vec<ReachedType>> {
    let decided: Vec<u32> = seeded!(
        "pg-cdc-array-map-decided-at-read-time",
        Vec::new(),
        decided.iter().copied().collect()
    );
    let sql = seeded!(
        "pg-cdc-open-casts-unqualified",
        std::borrow::Cow::Owned(REACHED_TYPES_SQL.replace("::pg_catalog.", "::")),
        std::borrow::Cow::Borrowed(REACHED_TYPES_SQL)
    );
    let rows = client
        .query_typed(
            &sql,
            &[
                (&schemas, Type::TEXT_ARRAY),
                (&relations, Type::NAME_ARRAY),
                (&all, Type::BOOL),
                (&decided, Type::OID_ARRAY),
                (&labels, Type::TEXT_ARRAY),
            ],
        )
        .pg()?;
    Ok(rows
        .iter()
        .map(|r| ReachedType {
            label: r.get(0),
            base: r.get(1),
            oid: r.get(2),
            elem_typtype: r.get(3),
        })
        .collect())
}

/// Map each reached domain to its base label and each array label batch delivers as the server's text to `text`, and record every label and oid decided.
fn absorb_types(
    domains: &mut Domains,
    known: &mut std::collections::HashSet<String>,
    decided: &mut std::collections::HashSet<u32>,
    reached: Vec<ReachedType>,
) {
    for t in reached {
        match t.base {
            Some(base) => domains.insert(t.label.clone(), base),
            None if t.oid >= FIRST_USER_OID => {
                domains.non_domains.insert(t.label.clone());
            }
            None => {}
        }
        if let Some(elem) = &t.elem_typtype
            && array_is_server_text(t.oid, elem)
        {
            domains.insert(t.label.clone(), "text".to_string());
        }
        decided.insert(t.oid);
        known.insert(t.label);
    }
}

/// Absorb a re-read, mark the labels asked by name that no type bears, and hold the labels that triggered it, so a label the catalog does not hold is asked once per session.
fn settle_types(
    domains: &mut Domains,
    known: &mut std::collections::HashSet<String>,
    decided: &mut std::collections::HashSet<u32>,
    reached: Vec<ReachedType>,
    unmet: &[&str],
    asked: &[String],
) {
    let (seen, fresh): (Vec<_>, Vec<_>) =
        reached.into_iter().partition(|t| decided.contains(&t.oid));
    absorb_types(domains, known, decided, fresh);
    for t in seen {
        if let Some(base) = t.base {
            domains.insert(t.label.clone(), base);
        }
        known.insert(t.label);
    }
    domains
        .unresolved
        .extend(asked.iter().filter(|l| !known.contains(*l)).cloned());
    if !seeded!("pg-cdc-unheld-array-label-asked-per-row", true, false) {
        known.extend(unmet.iter().map(|l| (*l).to_string()));
    }
}

/// The session open's one catalog read: the domains and arrays the captured tables' columns use, with every label and oid it decided.
fn load_domains(
    client: &mut Client,
    configured: &[String],
    bare_schema: &HashMap<String, String>,
) -> Result<TypeKnowledge> {
    let mut knowledge = TypeKnowledge::default();
    if reads_types_at_open(configured) {
        let reached = read_reached_types(client, configured, bare_schema, &knowledge.decided)?;
        absorb_types(
            &mut knowledge.domains,
            &mut knowledge.known,
            &mut knowledge.decided,
            reached,
        );
    }
    Ok(knowledge)
}

/// What the session knows of the types its captured columns use: the decode map, the labels it has met and the type oids it has decided.
#[derive(Default)]
struct TypeKnowledge {
    /// The domains and server-text arrays the captured columns use, so a domain-typed cell decodes as its base type.
    domains: Domains,
    /// The type labels the captured columns have shown, so a label met for the first time is asked of the catalog once.
    known: std::collections::HashSet<String>,
    /// The type oids the session has decided, so a later read adds only types it has not.
    decided: std::collections::HashSet<u32>,
}

/// The built-in type a (possibly nested) domain label decodes as; any other label as is.
fn domain_base<'a>(domains: &'a Domains, mut typ: &'a str) -> &'a str {
    if let Some(base) = domains.proven.get(typ) {
        return base;
    }
    while let Some(base) = domains.get(typ) {
        typ = base;
    }
    typ
}

/// Whether a cell's type label is one no catalog type bears, so its value cannot be read; a NULL and an unchanged-TOAST marker carry no value to misread.
fn label_is_unresolved(domains: &Domains, c: &td_line::RawColumn, toast_unchanged: bool) -> bool {
    let null = !c.quoted && c.value == "null";
    !toast_unchanged
        && !null
        && !seeded!("pg-cdc-unresolved-label-decoded-as-text", true, false)
        && domains.unresolved.contains(&c.typ)
}

/// A value under a label no type bears, read as text when its column now holds a type batch delivers as text, or as a list of text elements when the label is a list and the column holds one.
fn unresolved_as_text(c: &td_line::RawColumn, now: Option<&ColumnNow>) -> Option<RivetValue> {
    let now = now?;
    if now.text
        && !seeded!(
            "pg-cdc-unresolved-label-refused-under-a-text-column",
            true,
            false
        )
    {
        return Some(RivetValue::Bytes(c.value.as_bytes().to_vec()));
    }
    (now.text_elems
        && c.typ.ends_with("[]")
        && !seeded!(
            "pg-cdc-unresolved-list-label-refused-under-a-text-list-column",
            true,
            false
        ))
    .then(|| map_pg_value(&c.typ, &c.value, c.quoted))
    .flatten()
}

/// The first oid PostgreSQL gives to an object someone created.
const FIRST_USER_OID: u32 = 16384;

/// The name a label's type stands on: an array type is named after its element.
fn owned_name(label: &str) -> &str {
    label.strip_suffix("[]").unwrap_or(label)
}

/// A cell read by what its label means, with the base type unless it is read as a list its column left.
fn read_by_label<'a>(
    domains: &'a Domains,
    c: &'a td_line::RawColumn,
    now: Option<&ColumnNow>,
) -> (Option<RivetValue>, Option<&'a str>) {
    match left_array_elem(domains, &c.typ, now) {
        Some(elem) => (map_pg_value(&format!("{elem}[]"), &c.value, c.quoted), None),
        None => {
            let base = domain_base(domains, &c.typ);
            (map_pg_value(base, &c.value, c.quoted), Some(base))
        }
    }
}

/// The element type a server-text array label decodes through when its column now holds a list of another type.
fn left_array_elem<'a>(
    domains: &'a Domains,
    label: &'a str,
    now: Option<&ColumnNow>,
) -> Option<&'a str> {
    let elem = label.strip_suffix("[]")?;
    let now = now?;
    let left = domains.get(label).map(String::as_str) == Some("text")
        && now.label != label
        && (now.list
            || seeded!(
                "pg-cdc-left-array-decoded-though-column-is-text",
                true,
                false
            ));
    (left && !seeded!("pg-cdc-left-array-label-decoded-by-label", true, false))
        .then(|| domain_base(domains, elem))
}

/// Whether a batch export of a column of type `base` declared text delivers the server's own text, which the stream's typed form would respell.
fn declared_text_is_server_text(base: &str) -> bool {
    base == "date"
        || base == "time"
        || base == "time without time zone"
        || base.starts_with("timestamp")
        || base.ends_with("[]")
        || is_vector(base)
}

/// The cells of a row with each date, time, timestamp and array column of `text` relabelled as text, so it keeps the server's own spelling; a name in doubt keeps its label.
fn as_declared_text(
    raw: Vec<td_line::RawColumn>,
    domains: &Domains,
    current: Option<&HashMap<String, ColumnNow>>,
    text: &std::collections::BTreeSet<String>,
) -> Vec<td_line::RawColumn> {
    raw.into_iter()
        .map(|mut c| {
            let settled = || current.is_none_or(|m| !name_in_doubt(domains, &c, m.get(&c.name)));
            if text.contains(&c.name)
                && declared_text_is_server_text(domain_base(domains, &c.typ))
                && settled()
            {
                c.typ = seeded!("cdc-declared-text-reprinted", c.typ, "text".to_string());
            }
            c
        })
        .collect()
}

/// The name of the type a cell was written under: a domain's base, or `None` for a user type whose name is in doubt or that has none.
fn written_label(
    domains: &Domains,
    schema: &str,
    table: &str,
    c: &td_line::RawColumn,
) -> Option<String> {
    if !domains.reads_current(&c.typ) || domains.is_server_text_array(&c.typ) {
        return Some(c.typ.clone());
    }
    let now = domains.current(schema, table).and_then(|m| m.get(&c.name));
    (!domains.unresolved.contains(&c.typ) && !name_in_doubt(domains, c, now))
        .then(|| domain_base(domains, &c.typ).to_string())
}

/// Whether a cell stands under a type name that may have been taken since the write and is not proven.
fn name_in_doubt(domains: &Domains, c: &td_line::RawColumn, now: Option<&ColumnNow>) -> bool {
    !domains.proven.contains_key(owned_name(&c.typ))
        && name_may_be_taken(domains, c, now, read_by_label(domains, c, now).0.as_ref())
}

/// Whether a value under a domain name its column does not hold now reads otherwise under the type the column holds: the name may since have been taken by another type, and the log cannot tell.
fn name_may_be_taken(
    domains: &Domains,
    c: &td_line::RawColumn,
    now: Option<&ColumnNow>,
    mapped: Option<&RivetValue>,
) -> bool {
    let null = !c.quoted && c.value == "null";
    if null
        || !domains.names_user_type(&c.typ)
        || seeded!("pg-cdc-taken-domain-name-decoded-by-name", true, false)
    {
        return false;
    }
    if domains.is_server_text_array(&c.typ) && now.is_none_or(|n| !n.list) {
        return false;
    }
    let Some(now) = now else { return true };
    let base = domain_base(domains, &c.typ);
    now.label != c.typ
        && now.base != base
        && map_pg_value(&now.base, &c.value, c.quoted).as_ref() != mapped
}

/// Type each tokenized cell: a typed value, the unchanged-TOAST marker, an unrepresentable value, a value under a label no type bears, or a refused type.
fn map_columns(
    raw: Vec<td_line::RawColumn>,
    domains: &Domains,
    current: Option<&HashMap<String, ColumnNow>>,
) -> Vec<ParsedColumn> {
    raw.into_iter()
        .map(|c| {
            let toast_unchanged = !c.quoted && c.value == "unchanged-toast-datum";
            let now = current.and_then(|m| m.get(&c.name));
            if label_is_unresolved(domains, &c, toast_unchanged) {
                let text = unresolved_as_text(&c, now);
                return ParsedColumn {
                    unresolved: text.is_none().then_some(c.typ),
                    name: c.name,
                    value: text.unwrap_or(RivetValue::Null),
                    toast_unchanged,
                    unrepresentable: false,
                    shifted: None,
                };
            }
            let (mapped, base) = read_by_label(domains, &c, now);
            if current.is_some()
                && !toast_unchanged
                && name_may_be_taken(domains, &c, now, mapped.as_ref())
            {
                let (value, shifted) = match unresolved_as_text(&c, now) {
                    Some(text) => (Some(text), None),
                    None if domains.proven.contains_key(owned_name(&c.typ)) => (None, None),
                    None => (Some(RivetValue::Null), Some(c.typ.clone())),
                };
                if let Some(value) = value {
                    return ParsedColumn {
                        shifted,
                        name: c.name,
                        value,
                        toast_unchanged,
                        unrepresentable: false,
                        unresolved: None,
                    };
                }
            }
            let refused = mapped.is_none() && !toast_unchanged;
            let shifted = refused
                && seeded!(
                    "cdc-label-shift-stop-prints-the-generic-text",
                    false,
                    base.is_some_and(spells_only_its_own_text)
                );
            ParsedColumn {
                shifted: shifted.then(|| c.typ.clone()),
                name: c.name,
                value: mapped.unwrap_or(RivetValue::Null),
                toast_unchanged,
                unrepresentable: refused && !shifted,
                unresolved: None,
            }
        })
        .collect()
}

/// Substitute each NEW-tuple `unchanged-toast-datum` column with the real value from the pre-image (`before`, present under REPLICA IDENTITY FULL), matched by column NAME.
fn recover_unchanged_toast(
    after: &mut [ParsedColumn],
    before: Option<&[ParsedColumn]>,
) -> Vec<String> {
    let mut unrecovered = Vec::new();
    for col in after.iter_mut() {
        if !col.toast_unchanged {
            continue;
        }
        let recovered = before.and_then(|b| {
            b.iter()
                .find(|pre| pre.name == col.name && !pre.toast_unchanged)
                .map(|pre| pre.value.clone())
        });
        match recovered {
            Some(v) => {
                col.value = v;
                col.toast_unchanged = false;
            }
            None => unrecovered.push(col.name.clone()),
        }
    }
    unrecovered
}

/// Map a `test_decoding` `(type, value)` to a typed [`RivetValue`].
fn map_pg_value(typ: &str, val: &str, quoted: bool) -> Option<RivetValue> {
    if !quoted && val == "null" {
        return Some(RivetValue::Null);
    }
    if let Some(inner) = typ.strip_suffix("[]") {
        if !array_elem_is_listed(inner) {
            return Some(RivetValue::Bytes(val.as_bytes().to_vec()));
        }
        return Some(parse_pg_array_literal(inner, val).map_or_else(
            || RivetValue::Bytes(val.as_bytes().to_vec()),
            RivetValue::Array,
        ));
    }
    if is_vector(typ) && seeded!("pg-cdc-vector-refused", false, true) {
        let items = val
            .split_whitespace()
            .map(|n| n.parse().ok().map(RivetValue::Int));
        return items.collect::<Option<_>>().map(RivetValue::Array);
    }
    let t = typ;
    if t == "integer" || t == "bigint" || t == "smallint" || t == "oid" {
        return val.parse::<i64>().ok().map(RivetValue::Int);
    }
    if t == "boolean" {
        return seeded!(
            "cdc-boolean-text-defaults-to-false",
            Some(RivetValue::Bool(val == "t" || val == "true")),
            pg_bool_text(val).map(RivetValue::Bool)
        );
    }
    if t == "double precision" || t == "real" {
        return val.parse::<f64>().ok().map(RivetValue::Float);
    }
    if t.starts_with("timestamp") {
        return parse_pg_timestamp(val);
    }
    if t == "time" || t == "time without time zone" {
        return parse_pg_time_micros(val).map(RivetValue::TimeMicros);
    }
    if t == "interval" {
        return Some(
            parse_pg_interval(val)
                .map(|(months, days, us)| {
                    RivetValue::Bytes(
                        crate::source::interval_iso::pg_interval_to_iso8601(months, days, us)
                            .into_bytes(),
                    )
                })
                .unwrap_or_else(|| RivetValue::Bytes(val.as_bytes().to_vec())),
        );
    }
    if t == "date" {
        return chrono::NaiveDate::parse_from_str(&date_text::signed_year(val), "%Y-%m-%d")
            .ok()
            .and_then(|d| d.and_hms_opt(0, 0, 0))
            .map(RivetValue::DateTime);
    }
    if t == "uuid" {
        return decode_hex(&val.replace('-', ""))
            .filter(|b| b.len() == 16)
            .map(RivetValue::Bytes);
    }
    if t == "bit" || t == "bit varying" {
        return seeded!(
            "cdc-bit-literal-delivered-as-server-text",
            Some(val),
            val.strip_prefix("B'").and_then(|v| v.strip_suffix('\''))
        )
        .map(|bits| RivetValue::Bytes(bits.as_bytes().to_vec()));
    }
    if t == "bytea" {
        let hex = val.strip_prefix("\\x").and_then(decode_hex);
        return seeded!(
            "cdc-bytea-non-hex-delivered-as-text",
            Some(RivetValue::Bytes(
                hex.unwrap_or_else(|| val.as_bytes().to_vec())
            )),
            hex.map(RivetValue::Bytes)
        );
    }
    Some(RivetValue::Bytes(val.as_bytes().to_vec()))
}

/// The columns a catalog read lists as `[name, value, oid, type label, element typtype]`, `value` the server's text of the one value its unwritten rows hold and null when each row has its own.
pub(super) fn held_defaults(json: &str) -> Result<Vec<crate::source::catalog::Filled>> {
    type Listed = (String, Option<String>, u32, String, Option<String>);
    let listed: Vec<Listed> =
        serde_json::from_str(json).or_code(&codes::INTERNAL_SOURCE_INVARIANT)?;
    Ok(listed
        .into_iter()
        .map(
            |(column, text, oid, label, elem)| crate::source::catalog::Filled {
                column,
                value: text.and_then(|text| held_cell(&text, oid, &label, elem.as_deref())),
            },
        )
        .collect())
}

/// The server's text of a value as the stream reads a cell of its type.
fn held_cell(text: &str, oid: u32, label: &str, elem: Option<&str>) -> Option<RivetValue> {
    if elem.is_some_and(|elem| array_is_server_text(oid, elem)) {
        return map_pg_value("text", text, true);
    }
    match label {
        "bit" | "bit varying" => map_pg_value(label, &format!("B'{text}'"), true),
        _ => map_pg_value(label, text, true),
    }
}

/// Whether the type is one of the catalog's vectors.
fn is_vector(typ: &str) -> bool {
    crate::source::postgres::wire_types::VECTORS
        .iter()
        .any(|t| t.name() == typ)
}

/// Whether a type's cells are exactly the server's own text for it, so a cell that is not that text came from another type that bore the same name.
fn spells_only_its_own_text(base: &str) -> bool {
    matches!(base, "boolean" | "bytea")
}

/// The boolean a `test_decoding` boolean cell spells: the decoder's `true`/`false` or the server's `t`/`f`; any other text is not a boolean.
fn pg_bool_text(val: &str) -> Option<bool> {
    ["t", "true"]
        .contains(&val)
        .then_some(true)
        .or_else(|| ["f", "false"].contains(&val).then_some(false))
}

/// True when an array of `inner` becomes a CDC list column; a `numeric` array travels as the server's own literal text.
fn array_elem_is_listed(inner: &str) -> bool {
    !inner.starts_with("numeric")
}

/// Parse a PG array literal (`{alpha,"with,comma","he said \"hi\"",NULL}`) into element values, mapped through [`map_pg_value`] with the element type.
fn parse_pg_array_literal(inner_type: &str, val: &str) -> Option<Vec<RivetValue>> {
    let body = val.strip_prefix('{')?.strip_suffix('}')?;
    if body.is_empty() {
        return Some(Vec::new());
    }
    let b = body.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i <= b.len() {
        if b.get(i) == Some(&b'"') {
            let mut elem = String::new();
            i += 1;
            while let Some(&c) = b.get(i).filter(|c| **c != b'"') {
                let escaped = b.get(i + 1).filter(|_| c == b'\\');
                let start = i + usize::from(escaped.is_some());
                i = (start + utf8_len(*escaped.unwrap_or(&c))).min(b.len());
                elem.push_str(body.get(start..i)?);
            }
            i += 1;
            out.push(map_pg_value(inner_type, &elem, true)?);
            if b.get(i) == Some(&b',') {
                i += 1;
            } else {
                break;
            }
        } else if b.get(i) == Some(&b'{') {
            return None;
        } else {
            let rest = body.get(i..)?;
            let tok = rest.split(',').next().unwrap_or(rest);
            let end = i + tok.len();
            out.push(if tok == "NULL" {
                RivetValue::Null
            } else {
                map_pg_value(inner_type, tok, false)?
            });
            if end == body.len() {
                break;
            }
            i = end + 1;
        }
    }
    Some(out)
}

/// Parse "HH:MM:SS[.ffffff]" into microseconds since midnight.
fn parse_pg_time_micros(val: &str) -> Option<i64> {
    let (hms, frac) = match val.split_once('.') {
        Some((h, f)) => (h, f),
        None => (val, ""),
    };
    let mut parts = hms.split(':');
    let h: i64 = parts.next()?.parse().ok()?;
    let m: i64 = parts.next()?.parse().ok()?;
    let s: i64 = parts.next()?.parse().ok()?;
    if parts.next().is_some()
        || !(0..24).contains(&h)
        || !(0..60).contains(&m)
        || !(0..60).contains(&s)
    {
        return None;
    }
    let us: i64 = if frac.is_empty() {
        0
    } else {
        format!("{frac:0<6}").get(..6)?.parse().ok()?
    };
    Some((h * 3600 + m * 60 + s) * 1_000_000 + us)
}

/// Parse PostgreSQL's `postgres`-style interval text rendering.
fn parse_pg_interval(val: &str) -> Option<(i32, i32, i64)> {
    let (mut months, mut days, mut micros) = (0i32, 0i32, 0i64);
    let mut tokens = val.split_whitespace().peekable();
    while let Some(tok) = tokens.next() {
        if tok.contains(':') {
            let (sign, rest) = match tok.strip_prefix('-') {
                Some(r) => (-1i64, r),
                None => (1i64, tok),
            };
            let t = parse_pg_time_micros_unbounded(rest)?;
            micros = t.checked_mul(sign)?;
            continue;
        }
        let n: i32 = tok.parse().ok()?;
        match tokens.next()? {
            u if u.starts_with("year") => months = months.checked_add(n.checked_mul(12)?)?,
            u if u.starts_with("mon") => months = months.checked_add(n)?,
            u if u.starts_with("day") => days = days.checked_add(n)?,
            _ => return None,
        }
    }
    Some((months, days, micros))
}

/// As [`parse_pg_time_micros`] but without the 24h bound — an interval's time component may exceed a day (e.g.
fn parse_pg_time_micros_unbounded(val: &str) -> Option<i64> {
    let (hms, frac) = match val.split_once('.') {
        Some((h, f)) => (h, f),
        None => (val, ""),
    };
    let mut parts = hms.split(':');
    let h: i64 = parts.next()?.parse().ok()?;
    let m: i64 = parts.next()?.parse().ok()?;
    let s: i64 = parts.next()?.parse().ok()?;
    if parts.next().is_some() {
        return None;
    }
    let us: i64 = if frac.is_empty() {
        0
    } else {
        format!("{frac:0<6}").get(..6)?.parse().ok()?
    };
    let secs = h
        .checked_mul(3600)?
        .checked_add(m.checked_mul(60)?)?
        .checked_add(s)?;
    secs.checked_mul(1_000_000)?.checked_add(us)
}

/// Parse a PostgreSQL timestamp rendering (`YYYY-MM-DD HH:MM:SS[.ffffff][±TZ][ BC]`).
fn parse_pg_timestamp(val: &str) -> Option<RivetValue> {
    let v = date_text::signed_year(val.trim_end());
    let v = v.as_ref();
    for fmt in ["%Y-%m-%d %H:%M:%S%.f%#z", "%Y-%m-%d %H:%M:%S%#z"] {
        if let Ok(dt) = chrono::DateTime::parse_from_str(v, fmt) {
            return Some(RivetValue::DateTime(dt.naive_utc()));
        }
    }
    let naive = v.trim_end_matches('Z');
    for fmt in ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%d %H:%M:%S"] {
        if let Ok(dt) = chrono::NaiveDateTime::parse_from_str(naive, fmt) {
            return Some(RivetValue::DateTime(dt));
        }
    }
    None
}

#[cfg(test)]
mod tests {
    /// The words of the tx-buffer refusal, the spill lines and the spill file, which live tests and the soak parse.
    #[test]
    fn the_tx_buffer_is_named_in_the_engines_own_words() {
        let t = cdc::TX_TERMS;
        assert_eq!(
            [t.tag, t.subject, t.unit, t.label, t.repeats],
            [
                "pg",
                "a single transaction",
                "transaction",
                "pg-tx",
                " Expect this line once per peek until the sink acks past the commit: a \
                  slot peek does not consume, so an un-acked transaction is re-read (and \
                  re-spilled) on the next pass.",
            ]
        );
    }

    /// A stored value is read as the stream reads a cell of the type, a bit string and an array the server prints whole included; a column without one keeps none.
    #[test]
    fn a_stored_value_is_read_as_the_stream_reads_a_cell() {
        use crate::source::cdc::value::RivetValue;
        let bytes = |t: &str| Some(RivetValue::Bytes(t.as_bytes().to_vec()));
        let json = r#"[["n","7",23,"integer",null],["b","101",1560,"bit",null],["w","it''s",25,"text",null],
            ["l","{1,NULL}",1007,"integer[]","b"],["r",null,701,"double precision",null]]"#;
        let read = crate::source::postgres::cdc::held_defaults(json).unwrap();
        let want = [
            ("n", Some(RivetValue::Int(7))),
            ("b", bytes("101")),
            ("w", bytes("it''s")),
            (
                "l",
                Some(RivetValue::Array(vec![
                    RivetValue::Int(1),
                    RivetValue::Null,
                ])),
            ),
            ("r", None),
        ];
        let got: Vec<_> = read.into_iter().map(|f| (f.column, f.value)).collect();
        assert_eq!(got, want.map(|(c, v)| (c.to_string(), v)));
        assert!(crate::source::postgres::cdc::held_defaults("{}").is_err());
    }

    /// A failed slot drop is retried, pausing once per retry, until it succeeds.
    #[test]
    fn a_slot_drop_that_fails_then_succeeds_is_retried_until_it_does() {
        let (mut calls, mut pauses, mut noted) = (0u32, 0u32, 0u32);
        let out = retry_drop(
            || {
                calls += 1;
                if calls <= 3 { Err("held") } else { Ok(()) }
            },
            |_| noted += 1,
            || pauses += 1,
        );
        assert_eq!(out, Ok(()));
        assert_eq!((calls, pauses, noted), (4, 3, 3));
    }

    /// A slot drop that never succeeds is tried once plus every retry, then its last error is returned.
    #[test]
    fn a_slot_drop_that_never_succeeds_gives_up_after_its_retries_with_the_last_error() {
        let (mut calls, mut pauses) = (0u32, 0u32);
        let out = retry_drop(
            || {
                calls += 1;
                Err(calls)
            },
            |_| {},
            || {
                pauses += 1;
                assert!(pauses <= DROP_SLOT_RETRIES + 5, "the retry loop never ends");
            },
        );
        assert_eq!(out, Err(DROP_SLOT_RETRIES + 1));
        assert_eq!((calls, pauses), (DROP_SLOT_RETRIES + 1, DROP_SLOT_RETRIES));
    }

    /// A slot drop that succeeds at once neither pauses nor notes.
    #[test]
    fn a_slot_drop_that_succeeds_at_once_does_not_pause() {
        let (mut pauses, mut noted) = (0u32, 0u32);
        let out: std::result::Result<(), &str> =
            retry_drop(|| Ok(()), |_| noted += 1, || pauses += 1);
        assert_eq!(out, Ok(()));
        assert_eq!((pauses, noted), (0, 0));
    }

    /// Under `text` a date, time, timestamp or array keeps the server's own text, a domain over one too; the same table's other columns stay typed.
    #[test]
    fn a_column_declared_text_keeps_the_servers_text() {
        let line = "table public.t: INSERT: id[integer]:1 d[date]:'2024-02-29' \
                    z[timestamp with time zone]:'2024-02-29 13:14:15.5+00' \
                    l[integer[]]:'{1,NULL}' v[int2vector]:'1 2' x[timestamp without time zone]:'2024-02-29 13:14:15.5'";
        let cells = |declared: &[&str]| {
            let overrides = declared
                .iter()
                .map(|c| (c.to_string(), crate::types::RivetType::String))
                .collect();
            let tables = ["public.t".to_string()];
            let mut domains = Domains::new();
            domains.declared_text = crate::source::cdc::DeclaredText::of(&tables, &overrides);
            let event = parse_test_decoding("0/1", line, &domains).unwrap().unwrap();
            event.after.unwrap()
        };
        let text = |s: &str| RivetValue::Bytes(s.as_bytes().to_vec());
        assert_eq!(
            cells(&["d", "z", "l", "v"])[..5],
            [
                RivetValue::Int(1),
                text("2024-02-29"),
                text("2024-02-29 13:14:15.5+00"),
                text("{1,NULL}"),
                text("1 2"),
            ]
        );
        for declared in [&["d"][..], &[]] {
            assert!(
                matches!(cells(declared)[5], RivetValue::DateTime(_)),
                "{declared:?}"
            );
        }
    }

    /// A declared text column keeps the server's text under a domain name it holds or one proven, and refuses it under a name another type may have taken.
    #[test]
    fn a_declared_text_column_refuses_a_name_another_type_may_have_taken() {
        let read = |now: Option<ColumnNow>, proven: bool| {
            let tables = ["public.t".to_string()];
            let overrides = [("b".to_string(), crate::types::RivetType::String)].into();
            let mut d: Domains = [("d".to_string(), "date".to_string())].into();
            d.declared_text = crate::source::cdc::DeclaredText::of(&tables, &overrides);
            d.columns.insert(
                ("public".to_string(), "t".to_string()),
                now.map(|now| ("b".to_string(), now)).into_iter().collect(),
            );
            if proven {
                d.proven.insert("d".to_string(), "date".to_string());
            }
            let line = "table public.t: INSERT: id[integer]:1 b[d]:'2024-01-02'";
            let ev = parse_test_decoding("0/1", line, &d).unwrap().unwrap();
            (ev.poison.is_some(), ev.after.unwrap().remove(1))
        };
        let kept = (false, RivetValue::Bytes(b"2024-01-02".to_vec()));
        let refused = (true, RivetValue::Null);
        let holds = column("d", false, false).map(|c| ColumnNow {
            base: "date".to_string(),
            ..c
        });
        let left = column("bigint", false, false);
        for (now, proven, want) in [
            (holds, false, &kept),
            (left.clone(), true, &kept),
            (left, false, &refused),
            (None, false, &refused),
        ] {
            assert_eq!(&read(now.clone(), proven), want, "{proven} {now:?}");
        }
    }

    /// The types whose typed form the stream would spell another way than the server are the ones kept as its text.
    #[test]
    fn only_a_respelled_type_keeps_the_servers_text() {
        for (base, want) in [
            ("date", true),
            ("time", true),
            ("time without time zone", true),
            ("timestamp with time zone", true),
            ("integer[]", true),
            ("oidvector", true),
            ("time with time zone", false),
            ("numeric", false),
        ] {
            assert_eq!(declared_text_is_server_text(base), want, "{base}");
        }
    }

    /// A date or timestamp before year 1 or past year 9999 reads as the instant the batch export delivers.
    #[test]
    fn a_far_year_reads_as_its_instant() {
        let at = |y: i32, m: u32, d: u32| {
            let day = chrono::NaiveDate::from_ymd_opt(y, m, d).unwrap();
            Some(RivetValue::DateTime(day.and_hms_opt(0, 0, 0).unwrap()))
        };
        for (typ, text, want) in [
            ("date", "0044-03-15 BC", at(-43, 3, 15)),
            ("date", "0001-12-31 BC", at(0, 12, 31)),
            ("date", "12024-02-29", at(12024, 2, 29)),
            ("date", "2024-02-29", at(2024, 2, 29)),
            (
                "timestamp without time zone",
                "0044-03-15 00:00:00 BC",
                at(-43, 3, 15),
            ),
            (
                "timestamp with time zone",
                "0044-03-15 00:00:00+00 BC",
                at(-43, 3, 15),
            ),
            (
                "timestamp with time zone",
                "12024-02-29 02:00:00+02",
                at(12024, 2, 29),
            ),
            ("timestamp without time zone", "infinity", None),
            ("date", "BC", None),
        ] {
            assert_eq!(map_pg_value(typ, text, true), want, "{typ} {text}");
        }
    }

    /// A bare name routes only the schema the search_path resolved it to.
    #[test]
    fn a_bare_name_routes_only_its_search_path_schema() {
        let cfg = vec![
            "orders".to_string(),
            "audit.log".to_string(),
            "loose".to_string(),
        ];
        let bare: HashMap<String, String> = [("orders".to_string(), "public".to_string())].into();
        assert!(routes(&cfg, &bare, "public", "orders"));
        assert!(
            !routes(&cfg, &bare, "sales", "orders"),
            "a same-named table of another schema"
        );
        assert!(routes(&cfg, &bare, "audit", "log"));
        assert!(!routes(&cfg, &bare, "public", "log"));
        assert!(
            routes(&cfg, &bare, "anywhere", "loose"),
            "unresolved: routes as before"
        );
        assert!(
            routes(&[], &bare, "x", "y"),
            "no configured table captures everything"
        );
        assert!(is_a_foreign_twin(&cfg, &bare, "sales", "orders"));
        assert!(!is_a_foreign_twin(&cfg, &bare, "public", "orders"));
        assert!(
            !is_a_foreign_twin(&cfg, &bare, "public", "unrelated"),
            "another table is the sink to drop"
        );
        assert!(
            !is_a_foreign_twin(&cfg, &HashMap::new(), "sales", "orders"),
            "nothing resolved: as before"
        );
    }

    /// The barrier line, against what the SERVER actually renders.
    #[test]
    fn the_server_is_refused_for_wal_level_or_a_bounded_drain_in_recovery() {
        assert_eq!(server_refusal("logical", true, false), None);
        assert_eq!(server_refusal("logical", false, true), None);
        assert_eq!(server_refusal("logical", false, false), None);
        assert_eq!(
            server_refusal("replica", false, false).as_deref(),
            Some(
                "pg cdc: this server runs wal_level = replica, and logical decoding needs \
                 wal_level = logical; nothing was read or written. Set wal_level = logical in \
                 postgresql.conf (ALTER SYSTEM SET wal_level = logical), restart the server, then \
                 re-run."
            )
        );
        assert!(
            server_refusal("minimal", true, true)
                .unwrap()
                .contains("wal_level = minimal")
        );
        assert_eq!(
            server_refusal("logical", true, true).as_deref(),
            Some(
                "pg cdc: bounded (until_current) CDC cannot run on a PostgreSQL standby — it is in \
                 recovery, where pg_current_wal_lsn() is unavailable; nothing was read or written. \
                 Stream continuously (until_current: false; PostgreSQL 16+, where a standby can \
                 host a logical slot) or point the source at the primary."
            )
        );
    }

    /// A position is past the bound only when there is one and it lies strictly beyond it.
    #[test]
    fn a_position_is_past_the_bound_only_strictly_beyond_one() {
        assert!(past_the_bound("0/11", Some(0x10)));
        assert!(!past_the_bound("0/10", Some(0x10)));
        assert!(!past_the_bound("0/F", Some(0x10)));
        assert!(!past_the_bound("FF/0", None));
        assert!(!past_the_bound("not an lsn", Some(0x10)));
    }

    /// An undefined table is the coded absent-table refusal; any other probe failure keeps the server's words.
    #[test]
    fn a_table_the_probe_cannot_prepare_is_absent_only_by_its_sqlstate() {
        let absent = table_probe_refusal(
            "orders",
            Some("42P01"),
            "relation \"orders\" does not exist",
        );
        assert_eq!(
            crate::error::error_code(&absent),
            Some("RIVET_SOURCE_TABLE_NOT_FOUND")
        );
        assert_eq!(
            absent.to_string(),
            "pg cdc: table `orders` does not exist on this server (as this connection's \
             search_path resolves it), so no change to it can be captured. Create the table, or \
             fix `table:` in the export, then re-run. If the table was captured before and has \
             been dropped, take it out of the config: the rows it had stay in the destination until \
             you delete them there."
        );
        for other in [Some("42501"), None] {
            let denied = table_probe_refusal("orders", other, "permission denied for table orders");
            assert_eq!(
                crate::error::error_code(&denied),
                Some("RIVET_SOURCE_QUERY_FAILED")
            );
            assert_eq!(
                denied.to_string(),
                "pg cdc: cannot read `orders` (permission denied for table orders); nothing was \
                 read or written."
            );
        }
    }

    /// Only a message outside a transaction is a span of its own; a transactional one rides its commit.
    #[test]
    fn only_a_non_transactional_message_stands_alone() {
        assert!(is_standalone_message(
            "message: transactional: 0 prefix: rivet, sz: 20 content:rivet-barrier-abc123"
        ));
        assert!(is_standalone_message(
            "message: transactional: 0 prefix: other-tool, sz: 1 content:x"
        ));
        assert!(!is_standalone_message(
            "message: transactional: 1 prefix: rivet, sz: 1 content:x"
        ));
        assert!(!is_standalone_message(
            "table public.t: INSERT: v[text]:'message: transactional: 0 prefix'"
        ));
    }

    #[test]
    fn only_rivets_own_barrier_with_this_nonce_ends_a_drain() {
        let real = "message: transactional: 0 prefix: rivet, sz: 20 content:rivet-barrier-abc123";
        assert!(is_barrier_line(real, "rivet-barrier-abc123"));

        assert!(
            !is_barrier_line(real, "rivet-barrier-DIFFERENT"),
            "the nonce is the only thing separating one cycle's barrier from the next"
        );

        assert!(
            !is_barrier_line(
                "message: transactional: 0 prefix: someone_else, sz: 20 content:rivet-barrier-abc123",
                "rivet-barrier-abc123"
            ),
            "a foreign prefix must never end a rivet drain, whatever it carries"
        );

        assert!(!is_barrier_line(
            "message: transactional: 0 prefix: rivet_other, sz: 20 content:rivet-barrier-abc123",
            "rivet-barrier-abc123"
        ));

        for line in [
            "table public.t: INSERT: id[integer]:1",
            "BEGIN 12345",
            "COMMIT 12345",
            "table public.t: UPDATE: old-key: id[integer]:1 new-tuple: id[integer]:2",
        ] {
            assert!(!is_barrier_line(line, "rivet-barrier-abc123"), "{line}");
        }

        assert!(
            !is_barrier_line(
                "table public.t: INSERT: id[integer]:1 note[text]:'prefix: rivet, sz: 20 content:rivet-barrier-abc123'",
                "rivet-barrier-abc123"
            ),
            "a ROW is never a barrier, however its values are spelled"
        );
        assert!(
            !is_barrier_line(
                "table public.t: INSERT: note[text]:'prefix: rivet, sz: 1 content:x'",
                "x"
            ),
            "even a minimal row rendering keeps its closing quote"
        );

        assert!(
            !is_barrier_line(
                "message: transactional: 0 prefix: rivet, sz: 24 content:rivet-barrier-abc123-x",
                "rivet-barrier-abc123"
            ),
            "a prefix-match on the content would let a longer nonce end the wrong drain"
        );
    }

    /// Every arm of the infinity predicate, and the doubled-quote path of both scanners.
    #[test]
    fn a_value_the_decoder_cannot_read_is_unrepresentable_never_null() {
        for (typ, val) in [
            ("date", "300000-03-15 BC"),
            ("timestamp without time zone", "300000-03-15 00:00:00"),
            ("timestamp with time zone", "1800-01-01 00:00:00+09:18:59"),
            ("time without time zone", "24:00:00"),
            ("integer", "12x"),
        ] {
            assert_eq!(map_pg_value(typ, val, false), None, "{typ} {val}");
        }
        assert_eq!(map_pg_value("date", "null", false), Some(RivetValue::Null));
        let cols = map_columns(
            td_line::columns("d[date]:'300000-03-15 BC' n[integer]:unchanged-toast-datum").0,
            &Domains::new(),
            None,
        );
        assert!(cols[0].unrepresentable && cols[0].value == RivetValue::Null);
        assert!(
            !cols[1].unrepresentable,
            "an unchanged-TOAST marker is recovered elsewhere, not refused as unreadable"
        );
    }

    /// A boolean cell is the server's boolean text; any other text is unrepresentable, never `false`, under the label itself and under a domain over it.
    #[test]
    fn a_boolean_cell_is_the_servers_boolean_text_and_no_other_text_is_false() {
        for (val, want) in [("t", true), ("true", true), ("f", false), ("false", false)] {
            for quoted in [false, true] {
                assert_eq!(
                    map_pg_value("boolean", val, quoted),
                    Some(RivetValue::Bool(want)),
                    "{val}"
                );
            }
        }
        for val in [
            "2024-01-02",
            "42",
            "hello",
            "",
            "T",
            "TRUE",
            "F",
            "0",
            "1",
            "yes",
            "tr",
            "trueish",
            "\u{1F600}",
        ] {
            for quoted in [false, true] {
                assert_eq!(map_pg_value("boolean", val, quoted), None, "{val:?}");
            }
        }
        assert_eq!(
            map_pg_value("boolean", "null", false),
            Some(RivetValue::Null)
        );
        assert_eq!(
            map_pg_value("boolean[]", "{t,f,NULL}", false),
            Some(RivetValue::Array(vec![
                RivetValue::Bool(true),
                RivetValue::Bool(false),
                RivetValue::Null
            ]))
        );
        assert!(!matches!(
            map_pg_value("boolean[]", "{2024-01-02,2024-02-03}", false),
            Some(RivetValue::Array(_))
        ));
        let shadow: Domains = [("d".to_string(), "boolean".to_string())].into();
        let cols = map_columns(
            td_line::columns("v[d]:'2024-01-02' w[d]:42 x[d]:true y[d]:null").0,
            &shadow,
            None,
        );
        for c in &cols[..2] {
            assert!(c.shifted.as_deref() == Some("d") && !c.unrepresentable);
            assert_eq!(c.value, RivetValue::Null);
        }
        assert!(cols[2].shifted.is_none() && !cols[2].unrepresentable);
        assert_eq!(cols[2].value, RivetValue::Bool(true));
        assert!(cols[3].shifted.is_none() && !cols[3].unrepresentable);
        assert_eq!(cols[3].value, RivetValue::Null);
    }

    /// A bytea cell is the server's hex text; any other text is unrepresentable, never the text's own bytes.
    #[test]
    fn a_bytea_cell_is_the_servers_hex_text_and_no_other_text_is_its_bytes() {
        for (val, want) in [
            ("\\x0102ff", vec![1, 2, 255]),
            ("\\x", vec![]),
            ("\\xAB", vec![0xab]),
        ] {
            assert_eq!(
                map_pg_value("bytea", val, true),
                Some(RivetValue::Bytes(want)),
                "{val}"
            );
        }
        for val in [
            "42",
            "hello",
            "",
            "\\x0",
            "\\xzz",
            "x0102",
            "\\\\x01",
            "2024-01-02",
        ] {
            assert_eq!(map_pg_value("bytea", val, true), None, "{val:?}");
        }
        let shadow: Domains = [("d".to_string(), "bytea".to_string())].into();
        let cols = map_columns(
            td_line::columns("v[d]:'hello' w[d]:'\\x0102ff'").0,
            &shadow,
            None,
        );
        assert!(cols[0].shifted.as_deref() == Some("d") && !cols[0].unrepresentable);
        assert_eq!(cols[0].value, RivetValue::Null);
        assert!(cols[1].shifted.is_none() && !cols[1].unrepresentable);
        assert_eq!(cols[1].value, RivetValue::Bytes(vec![1, 2, 255]));
    }

    /// A value under a domain name its column does not hold is delivered when both types read it alike, as text under a text column, and refused otherwise; a column that holds the name, or is not known, keeps the domain's reading.
    #[test]
    fn a_domain_name_its_column_does_not_hold_is_read_only_where_both_types_agree() {
        let line = |v: &str| format!("table public.t: INSERT: id[integer]:1 b[d]:{v}");
        let read = |base: &str, v: &str, now: Option<ColumnNow>| {
            let mut d: Domains = [("d".to_string(), base.to_string())].into();
            d.columns.insert(
                ("public".to_string(), "t".to_string()),
                now.map(|now| ("b".to_string(), now)).into_iter().collect(),
            );
            let ev = parse_test_decoding("0/1", &line(v), &d).unwrap().unwrap();
            (ev.poison.is_some(), ev.after.unwrap().remove(1))
        };
        let own = |base: &str| {
            column("d", false, false).map(|c| ColumnNow {
                base: base.to_string(),
                ..c
            })
        };
        let bytes = |b: &[u8]| (false, RivetValue::Bytes(b.to_vec()));
        let refused = (true, RivetValue::Null);
        let hex = r"'\x0102ff'";
        for (base, v, now, want) in [
            ("text", hex, column("bytea", false, false), &refused),
            (
                "bytea",
                hex,
                column("bytea", false, false),
                &bytes(&[1, 2, 255]),
            ),
            (
                "integer",
                "42",
                column("bigint", false, false),
                &(false, RivetValue::Int(42)),
            ),
            (
                "integer",
                "null",
                column("bytea", false, false),
                &(false, RivetValue::Null),
            ),
            (
                "integer",
                "007",
                column("text", false, true),
                &bytes(b"007"),
            ),
            ("text", hex, own("bytea"), &bytes(br"\x0102ff")),
            ("text", hex, None, &refused),
            ("text", "null", None, &(false, RivetValue::Null)),
        ] {
            assert_eq!(&read(base, v, now.clone()), want, "{base} {v} {now:?}");
        }
    }

    /// A proven name is read by the base it was proven under; a name is proven only when every spelling of it was found untouched with one base.
    #[test]
    fn a_name_is_proven_only_by_untouched_domains_of_one_base() {
        let found = |rows: &[(&str, Option<bool>)]| -> Vec<(String, Option<bool>)> {
            rows.iter().map(|(b, u)| ((*b).to_string(), *u)).collect()
        };
        for (asked, rows, want) in [
            (1, found(&[("date", Some(true))]), Some("date")),
            (
                2,
                found(&[("date", Some(true)), ("date", Some(true))]),
                Some("date"),
            ),
            (2, found(&[("date", Some(true))]), None),
            (
                2,
                found(&[("date", Some(true)), ("text", Some(true))]),
                None,
            ),
            (
                2,
                found(&[("date", Some(true)), ("date", Some(false))]),
                None,
            ),
            (1, found(&[("date", None)]), None),
            (0, found(&[]), None),
        ] {
            assert_eq!(untouched_base(asked, &rows).as_deref(), want, "{rows:?}");
        }
        let names = ["a.d", "public.xd", "d", "a.e"].map(String::from);
        assert_eq!(written_as("d", names.iter()), ["a.d", "d"]);
        assert_eq!(written_as("a.d", names.iter()), ["a.d"]);
        let line = "table public.t: INSERT: id[integer]:1 b[d]:'2024-01-02'";
        let mut d: Domains = [("d".to_string(), "date".to_string())].into();
        d.columns.insert(
            ("public".to_string(), "t".to_string()),
            HashMap::from([("b".to_string(), column("integer", false, false).unwrap())]),
        );
        let doubt = |d: &Domains, tables: &[&str]| {
            let tables: Vec<String> = tables.iter().map(|t| (*t).to_string()).collect();
            names_in_doubt(d, &tables, &HashMap::new(), &tokenized(line)).len()
        };
        assert_eq!((doubt(&d, &["public.t"]), doubt(&d, &["public.o"])), (1, 0));
        d.proven.insert("d".to_string(), "date".to_string());
        assert_eq!(doubt(&d, &["public.t"]), 0);
        assert!(matches!(after_of(&d, line)[1], RivetValue::DateTime(_)));
    }

    /// Only a type whose cell is the server's own text is a label shift when its cell is not that text; `infinity` under a date stays the undecodable value.
    #[test]
    fn a_label_shift_is_only_a_type_that_spells_its_own_text() {
        for (base, val, quoted) in [("boolean", "x", false), ("bytea", "x", true)] {
            assert!(spells_only_its_own_text(base) && map_pg_value(base, val, quoted).is_none());
        }
        assert!(!spells_only_its_own_text("date"));
        let cols = map_columns(
            td_line::columns("v[date]:'infinity'").0,
            &Domains::default(),
            None,
        );
        assert!(cols[0].unrepresentable && cols[0].shifted.is_none());
    }

    /// The label-shift stop names the column and its label, why the log cannot tell, and the re-baseline order from the slot drop on; the generic stop does not.
    #[test]
    fn a_label_shift_stop_prints_the_rebaseline_order_and_the_generic_stop_does_not() {
        let shadow: Domains = [("d".to_string(), "boolean".to_string())].into();
        let cols = map_columns(
            td_line::columns("v[d]:'2024-01-02' w[date]:'infinity'").0,
            &shadow,
            None,
        );
        let said = shifted_label_refusal("public", "t", "the_slot", &cols).expect("a shifted cell");
        let want = "pg cdc: public.t: column(s) [v (type d)] hold a value written under a type \
            name that may mean another type now: a type or schema of that name was created, \
            altered, renamed or dropped since, and the type it means now does not read the value \
            as the column's own type does. The log records only a type's name, never its \
            definition, so rivet refuses rather than writing a value the source may never have \
            held. \
            No change is lost: they stay in the slot. To deliver every one of them, \
            make the name mean its old type for one run: rename the type that bears \
            it now away, create a domain of that name over the type it stood for, \
            re-run, then drop that domain and give the name back. If the table no longer \
            has a column of the name above, add one of that old type for the same run. \
            If the column has since been given a type that reads the value otherwise, only a \
            re-baseline is left, and it delivers the rows as they are now, without the \
            changes between. \
            Re-baseline the stream in this \
            order: first drop its slot (`SELECT pg_drop_replication_slot('the_slot')` on the \
            source): a PostgreSQL stream resumes from its slot, not from a checkpoint file, and a \
            re-baseline that keeps the slot reads the same log from the same position and \
            refuses again; then delete the checkpoint file if there is one, move every file out \
            of the export's destination, delete the export's `cdc_snapshot` rows, truncate its `<table>__changes` table if a warehouse \
            load consumes the stream, give it `cdc.initial: snapshot`, and re-run. The new \
            baseline reads the table as it is now, under the column's current type. If a \
            re-baseline already ran before the slot was dropped, it wrote a snapshot into the \
            destination and `cdc_snapshot` rows and then refused: dropping the slot now and \
            re-running ends in RIVET_SOURCE_CDC_LOG_GAP, so move those files out and delete those \
            rows again first.";
        assert_eq!(said, want);
        assert!(unresolved_label_refusal("public", "t", "the_slot", &cols).is_none());
    }

    #[test]
    fn the_infinity_predicate_and_the_escaped_quote_path_are_graded() {
        let inf = |typ: &str, val: &str| cdc::map_pg_value(typ, val, true).is_none();

        assert!(inf("timestamp with time zone", "infinity"));
        assert!(inf("timestamp without time zone", "-infinity"));
        assert!(inf("date", "infinity"));
        assert!(inf("date", "-infinity"));

        assert!(!inf("timestamp with time zone", "2026-01-02 03:04:05+00"));
        assert!(!inf("text", "infinity"));
        assert!(!inf("datemark", "infinity"));

        for typ in ["integer", "bigint", "smallint", "oid"] {
            assert_eq!(
                map_pg_value(typ, "42", false),
                Some(RivetValue::Int(42)),
                "{typ}"
            );
        }
        assert_eq!(
            map_pg_value("boolean", "t", false),
            Some(RivetValue::Bool(true))
        );
        assert_eq!(
            map_pg_value("boolean", "true", false),
            Some(RivetValue::Bool(true))
        );
        assert_eq!(
            map_pg_value("boolean", "f", false),
            Some(RivetValue::Bool(false))
        );
        for typ in ["double precision", "real"] {
            assert_eq!(
                map_pg_value(typ, "1.5", false),
                Some(RivetValue::Float(1.5)),
                "{typ}"
            );
        }
        for typ in ["numeric(10,2)", "decimal"] {
            assert_eq!(
                map_pg_value(typ, "1.50", false),
                Some(RivetValue::Bytes(b"1.50".to_vec())),
                "{typ}"
            );
        }

        let line = "table public.\"o''brien\": TRUNCATE: (no-flags)";
        assert!(
            cdc::td_line::find_outside_quotes(line, ": TRUNCATE:").is_some(),
            "a doubled quote is an escape, not a terminator — mutating the `i += 2` \
             that skips it desynchronises the scanner and the marker goes unseen, \
             which is how one apostrophe blinded the whole TRUNCATE guard before"
        );
        let hits = cdc::truncate_targets("table public.t: TRUNCATE: (no-flags)");
        assert_eq!(
            hits,
            vec![("public".to_string(), "t".to_string())],
            "and the ordinary form must still resolve"
        );
    }

    use super::*;
    use crate::source::postgres::cdc;
    use crate::source::postgres::publication;
    use postgres::NoTls;

    /// The TRUNCATE recogniser and its addressing, graded offline.
    #[test]
    fn a_truncate_is_recognised_across_a_relation_list_and_refused_only_for_ours() {
        let one = |d: &str| truncate_targets(d);

        assert_eq!(
            one("table public.orders: TRUNCATE: (no-flags)"),
            vec![("public".to_string(), "orders".to_string())],
            "the exact line test_decoding emits for a single relation (measured on pg14)"
        );
        assert_eq!(
            one("table public.a, public.b: TRUNCATE: (no-flags)"),
            vec![
                ("public".to_string(), "a".to_string()),
                ("public".to_string(), "b".to_string())
            ],
            "a multi-relation TRUNCATE must yield EVERY relation — missing the list \
             is how the first version of this guard let the statement through"
        );
        assert_eq!(
            one("table \"My Schema\".\"Odd.Name\": TRUNCATE: (no-flags)"),
            vec![("My Schema".to_string(), "Odd.Name".to_string())],
            "a quoted identifier unquotes like every other wire identity (#279) — a \
             dot INSIDE quotes belongs to the name"
        );
        assert_eq!(
            one("table public.\"odd,name\": TRUNCATE: (no-flags)"),
            vec![("public".to_string(), "odd,name".to_string())],
            "splitting on a quoted comma would invent two relations that do not exist"
        );
        assert_eq!(
            one("table public.\"od\"\"d\", public.b: TRUNCATE: (no-flags)"),
            vec![
                ("public".to_string(), "od\"d".to_string()),
                ("public".to_string(), "b".to_string())
            ],
            "a doubled quote is an ESCAPE; mishandling it swallows the separator and \
             loses every relation after it — including possibly ours"
        );
        assert_eq!(
            one("table public.\"a\"\",b\": TRUNCATE: (no-flags)"),
            vec![("public".to_string(), "a\",b".to_string())],
            "escape then comma: still ONE relation"
        );

        assert_eq!(
            one("table public.\"a\"\"\", public.b: TRUNCATE: (no-flags)"),
            vec![
                ("public".to_string(), "a\"".to_string()),
                ("public".to_string(), "b".to_string())
            ],
            "a name ending in an escaped quote must still close, or the following \
             comma is read as part of it and every later relation disappears"
        );

        assert_eq!(
            one("table public.tord, public.\"o'brien\": TRUNCATE: (no-flags)"),
            vec![
                ("public".to_string(), "tord".to_string()),
                ("public".to_string(), "o'brien".to_string())
            ],
            "a quoted identifier containing an apostrophe must not blind the marker \
             scan — the truncate is then silently dropped and the destination keeps \
             rows the source no longer has"
        );
        assert!(
            one("table public.t: INSERT: v[text]:'not a : TRUNCATE: marker'").is_empty(),
            "a marker inside a string literal is data, not an operation"
        );

        assert!(
            one("table public.orders: INSERT: id[integer]:1").is_empty(),
            "an ordinary change must not be mistaken for a truncate"
        );
        assert!(one("COMMIT 123").is_empty(), "markers are not truncates");
        assert!(
            one("table public.t: DELETE: id[integer]:1").is_empty(),
            "DELETE stays a change — the guard is for the op with NO rows"
        );

        let any = HashMap::new();
        let cfg = vec!["public.orders".to_string()];
        assert!(
            routes(&cfg, &any, "public", "orders"),
            "our own table must fail the run — the divergence it leaves is permanent"
        );
        assert!(
            !routes(&cfg, &any, "public", "audit"),
            "another table's truncate must NOT fail this run: the slot decodes the \
             whole database, so refusing would make one truncated table an outage \
             for every export on it (the MySQL undecodable-rows lesson, #281)"
        );
        assert!(
            routes(&[], &any, "public", "audit"),
            "`rivet cdc` with no --table captures whatever the stream emits"
        );
        assert!(
            routes(&["orders".to_string()], &any, "otherschema", "orders"),
            "a bare config name matches any schema, exactly as sink::table_matches \
             routes it — a guard asking a different question protects the wrong set"
        );
        let multi = one("table public.other, public.orders: TRUNCATE: (no-flags)");
        assert!(
            multi.iter().any(|(s, t)| routes(&cfg, &any, s, t)),
            "a truncate naming ours SECOND must still be found: {multi:?}"
        );
        assert!(
            !one("table public.x, public.y: TRUNCATE: (no-flags)")
                .iter()
                .any(|(s, t)| routes(&cfg, &any, s, t)),
            "a list naming only OTHER tables must not fail this run"
        );

        let msg = truncate_refusal_message("s1", "0/2A", "public", "orders");
        assert!(
            msg.contains("public.orders")
                && msg.contains("`SELECT pg_replication_slot_advance('s1', '0/2A')`")
                && msg.ends_with(crate::source::cdc::checkpoint_identity::RECOVER),
            "the refusal must name the table AND the re-snapshot that recovers from \
             it; a bail with no way forward just moves the operator's problem: {msg}"
        );
        assert!(
            truncate_refusal_message("s1", "0/2A", "", "orders").contains("`orders`"),
            "a schema-less identity must not render a leading dot"
        );
    }

    #[test]
    fn classify_routing_refuses_only_the_relations_no_event_can_ever_name() {
        let rel = |kind: char, children: &[&str]| RelationRouting {
            configured: "public.t",
            relkind: kind,
            relpersistence: 'p',
            resolved: ("public".to_string(), "t".to_string()),
            leaves: children.iter().map(|c| c.to_string()).collect(),
            children: children.iter().map(|c| c.to_string()).collect(),
        };

        let RoutingVerdict::Never(why) = classify_routing(&rel('p', &["public.t_2026_01"])) else {
            panic!("a partitioned parent can never be routed — it must be refused");
        };
        assert!(
            why.contains("public.t_2026_01"),
            "the refusal must name the partitions, because listing them IS the \
             remediation: {why}"
        );

        let sub = RelationRouting {
            configured: "public.ml",
            relkind: 'p',
            relpersistence: 'p',
            resolved: ("public".to_string(), "ml".to_string()),
            children: vec!["public.ml_2026".to_string()],
            leaves: vec!["public.ml_2026_01".to_string()],
        };
        let RoutingVerdict::Never(why) = classify_routing(&sub) else {
            panic!("a sub-partitioned parent is still unroutable");
        };
        assert!(
            why.contains("public.ml_2026_01") && !why.contains("public.ml_2026,"),
            "the remediation must name the LEAF — naming the intermediate sends the \
             operator to a config this same guard refuses next run: {why}"
        );

        let RoutingVerdict::Never(why) = classify_routing(&rel('p', &[])) else {
            panic!("a partitioned parent with no partitions yet is still unroutable");
        };
        assert!(why.contains("no partitions yet"), "{why}");

        for (kind, word) in [('v', "VIEW"), ('f', "FOREIGN TABLE")] {
            let RoutingVerdict::Never(why) = classify_routing(&rel(kind, &[])) else {
                panic!("{kind} writes no WAL under its own name — it must be refused");
            };
            assert!(why.contains(word), "the refusal must say what it is: {why}");
        }

        let RoutingVerdict::Partial(why) = classify_routing(&rel('m', &[])) else {
            panic!(
                "a matview refreshed CONCURRENTLY emits row events under its own \
                 name — refusing it refuses a capture that works"
            );
        };
        assert!(
            why.contains("MATERIALIZED VIEW") && why.to_uppercase().contains("CONCURRENTLY"),
            "and the warning must name the ONE refresh form that decodes, since a \
             capture whose refresh job uses the plain form sits at 0 rows forever \
             while reporting success: {why}"
        );
        assert!(
            why.contains("not the base table") || why.contains("REFRESH DELTAS"),
            "it must also say WHAT is delivered — refresh deltas, not the source \
             table's changes — or an operator reads a working matview capture as \
             source CDC: {why}"
        );

        assert_eq!(classify_routing(&rel('r', &[])), RoutingVerdict::Routable);

        let mismatched = RelationRouting {
            configured: "MixedCase",
            relkind: 'r',
            relpersistence: 'p',
            resolved: ("public".to_string(), "mixedcase".to_string()),
            leaves: vec![],
            children: vec![],
        };
        let RoutingVerdict::Never(why) = classify_routing(&mismatched) else {
            panic!(
                "a config whose resolved identity differs from what routing compares \
                 must be refused — measured, it wrote rows under the WRONG table's \
                 schema with the real column absent entirely, exit 0"
            );
        };
        assert!(
            why.contains("public.mixedcase"),
            "the refusal must name the CATALOG's spelling — that spelling is the \
             remediation: {why}"
        );

        let three_part = RelationRouting {
            configured: "rivet.public.orders",
            relkind: 'r',
            relpersistence: 'p',
            resolved: ("public".to_string(), "orders".to_string()),
            leaves: vec![],
            children: vec![],
        };
        assert!(
            matches!(classify_routing(&three_part), RoutingVerdict::Never(_)),
            "a 3-part name resolves for the probe and never matches the router"
        );

        let unlogged = RelationRouting {
            configured: "public.t",
            relkind: 'r',
            relpersistence: 'u',
            resolved: ("public".to_string(), "t".to_string()),
            leaves: vec![],
            children: vec![],
        };
        let RoutingVerdict::Never(why) = classify_routing(&unlogged) else {
            panic!("an UNLOGGED table writes no WAL — capture is a guaranteed zero");
        };
        assert!(
            why.contains("SET LOGGED"),
            "the refusal must name the one-line fix: {why}"
        );
        assert_eq!(classify_routing(&rel('r', &[])), RoutingVerdict::Routable);

        let RoutingVerdict::Partial(why) = classify_routing(&rel('r', &["public.t_child"])) else {
            panic!("an inheritance parent routes its OWN rows — warn, never refuse");
        };
        assert!(
            why.contains("public.t_child") && why.contains('1'),
            "the warning must name the children and how many: {why}"
        );
    }

    /// A catalog vector is a list of integers, empty or not; under a declared text it stays the server's text.
    #[test]
    fn a_vector_is_a_list_of_its_integers() {
        let ints = |v: &[i64]| {
            Some(RivetValue::Array(
                v.iter().map(|i| RivetValue::Int(*i)).collect(),
            ))
        };
        assert_eq!(
            map_pg_value("int2vector", "1 -2 32767", true),
            ints(&[1, -2, 32767])
        );
        assert_eq!(
            map_pg_value("oidvector", "4294967295", true),
            ints(&[4_294_967_295])
        );
        assert_eq!(map_pg_value("oidvector", "", true), ints(&[]));
        assert_eq!(
            map_pg_value("int2vector", "null", false),
            Some(RivetValue::Null)
        );
        assert_eq!(map_pg_value("int2vector", "1 x", true), None);
    }

    #[test]
    fn parse_pg_array_backslash_before_multibyte_does_not_panic() {
        let got = parse_pg_array_literal("text", "{\"a\\éb\"}").expect("must parse, not panic");
        assert_eq!(
            got.len(),
            1,
            "one element decoded from the escaped multibyte"
        );
        for lit in ["{\"\\🎉\"}", "{\"x\\é\"}", "{\"a\",\"\\é\"}", "{\"z\\"] {
            let _ = parse_pg_array_literal("text", lit);
        }
    }

    const CONN: &str = "postgresql://rivet:rivet@127.0.0.1:5434/rivet";
    const SLOT: &str = "rivet_cdc_test";
    const SESSION_OPEN_TUPLE_CEILING: i64 = 600;
    const TAKEN_SESSION_OPEN_TUPLE_CEILING: i64 = 600;
    const UNCAPTURED_SESSION_OPEN_TUPLE_CEILING: i64 = 1500;
    const LABEL_LOOKUP_TRANSACTION_CEILING: i64 = 60;

    #[test]
    fn tx_disposition_bound_frontier_matrix() {
        use TxDisposition::*;
        assert_eq!(tx_disposition(10, 0, None), Yield);
        assert_eq!(tx_disposition(10, 10, None), AlreadyYielded);
        assert_eq!(tx_disposition(9, 10, None), AlreadyYielded);
        assert_eq!(tx_disposition(10, 0, Some(10)), Yield);
        assert_eq!(tx_disposition(11, 0, Some(10)), PastBound);
        assert_eq!(tx_disposition(11, 11, Some(10)), PastBound);
        assert_eq!(tx_disposition(0, 0, Some(10)), AlreadyYielded);
        assert_eq!(tx_disposition(0, 0, None), AlreadyYielded);
    }

    #[test]
    fn a_message_read_again_never_lowers_the_release_target() {
        let later = |held: Option<&str>, m: &str| later_lsn(held.map(str::to_string), m.into());
        assert_eq!(later(None, "0/10"), "0/10");
        assert_eq!(later(Some("0/20"), "0/10"), "0/20");
        assert_eq!(later(Some("0/10"), "0/20"), "0/20");
        assert_eq!(
            later(Some("1/0"), "0/FFFFFFFF"),
            "1/0",
            "ordered as positions, not as text"
        );
        assert_eq!(later(Some("0/9"), "0/10"), "0/10");
    }

    #[test]
    fn a_yielded_transaction_is_owed_only_when_it_carried_data() {
        assert_eq!(owed_after_yield(None, 7, 1, false), Some(7));
        assert_eq!(
            owed_after_yield(None, 7, 0, true),
            Some(7),
            "a spilled tail is data"
        );
        assert_eq!(owed_after_yield(Some(3), 7, 2, false), Some(7));
        assert_eq!(
            owed_after_yield(None, 7, 0, false),
            None,
            "an empty transaction owes nothing"
        );
        assert_eq!(
            owed_after_yield(Some(3), 7, 0, false),
            Some(3),
            "and keeps what was owed"
        );
    }

    #[test]
    fn an_ack_discharges_only_what_it_covers() {
        assert_eq!(
            owed_after_ack(Some(5), Some(4)),
            Some(5),
            "a mid-window ack leaves the rest owed"
        );
        assert_eq!(owed_after_ack(Some(5), Some(5)), None);
        assert_eq!(owed_after_ack(Some(5), Some(6)), None);
        assert_eq!(
            owed_after_ack(Some(5), None),
            Some(5),
            "an unparseable ack discharges nothing"
        );
        assert_eq!(owed_after_ack(None, Some(9)), None);
    }

    #[test]
    fn wire_budget_is_the_ack_cadence_clamped_to_int4() {
        use crate::source::cdc::PeekBound;
        assert_eq!(wire_budget(PeekBound::Sized(100_000)), 100_000);
        assert_eq!(wire_budget(PeekBound::Sized(0)), 1);
        assert_eq!(wire_budget(PeekBound::Unbounded), i32::MAX);
    }

    #[test]
    fn map_pg_value_non_ascii_uuid_bytea_never_panics() {
        let _ = map_pg_value("uuid", "€€€€€€€€€€€€€€€€€€", false);
        let _ = map_pg_value("bytea", "\\x€€", false);
        assert_eq!(map_pg_value("uuid", "not-hex", false), None);
    }

    /// A numeric array keeps the server's literal; an integer array parses.
    /// A catalog array is kept as the server's text exactly when batch delivers it as server text.
    #[test]
    fn an_array_is_server_text_where_batch_delivers_it_so() {
        use postgres::types::Type;
        for (t, elem, want) in [
            (Type::INET_ARRAY, "b", true),
            (Type::MONEY_ARRAY, "b", true),
            (Type::INT4_ARRAY, "b", false),
            (Type::TEXT_ARRAY, "b", false),
        ] {
            assert_eq!(array_is_server_text(t.oid(), elem), want, "{t}");
        }
        assert!(array_is_server_text(900_001, "c"), "a composite array");
        assert!(array_is_server_text(900_002, "b"), "a user base type array");
        assert!(
            !array_is_server_text(900_003, "e"),
            "an enum array stays a list"
        );
    }

    fn reached(oid: u32, label: &str, base: Option<&str>, elem: Option<&str>) -> ReachedType {
        ReachedType {
            oid,
            label: label.to_string(),
            base: base.map(String::from),
            elem_typtype: elem.map(String::from),
        }
    }

    fn absorbed(types: Vec<ReachedType>) -> TypeKnowledge {
        let mut k = TypeKnowledge::default();
        absorb_types(&mut k.domains, &mut k.known, &mut k.decided, types);
        k
    }

    /// A type someone created is kept as a name another type can take; a built-in one is not.
    #[test]
    fn only_a_created_type_is_a_name_another_type_can_take() {
        let k = absorbed(vec![
            reached(FIRST_USER_OID, "mood", None, None),
            reached(FIRST_USER_OID - 1, "built_in", None, None),
        ]);
        assert!(k.domains.names_user_type("mood"));
        assert!(!k.domains.names_user_type("built_in"));
    }

    /// The map holds each domain at its base label, each server-text array at `text`, and nothing for a mapped array or a plain type.
    #[test]
    fn the_domain_map_holds_domains_and_server_text_arrays_only() {
        use postgres::types::Type;
        let k = absorbed(vec![
            reached(900_010, "money_d", Some("numeric"), None),
            reached(Type::INET_ARRAY.oid(), "inet[]", None, Some("b")),
            reached(Type::INT4_ARRAY.oid(), "integer[]", None, Some("b")),
            reached(900_003, "mood[]", None, Some("e")),
            reached(900_001, "pair[]", None, Some("c")),
            reached(Type::INT4.oid(), "integer", None, None),
        ]);
        let mut got: Vec<_> = k
            .domains
            .base
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        got.sort();
        assert_eq!(
            got,
            [
                ("inet[]", "text"),
                ("money_d", "numeric"),
                ("pair[]", "text")
            ]
        );
        assert_eq!(domain_base(&k.domains, "inet[]"), "text");
        assert_eq!(domain_base(&k.domains, "integer[]"), "integer[]");
    }

    /// A type label is unmet when its change is captured and no earlier read held it, once per label, new and old image alike.
    #[test]
    fn a_captured_change_names_the_labels_the_session_has_not_met() {
        let configured = ["public.t".to_string()];
        let bare: HashMap<String, String> = HashMap::new();
        let known: std::collections::HashSet<String> = ["integer".to_string()].into();
        let line = td_line::tokenize(
            "table public.t: UPDATE: old-key: id[integer]:1 tags[mood[]]:'{a}' new-tuple: id[integer]:1 tags[mood[]]:'{b}' w[money_d]:1",
        )
        .expect("a test_decoding line");
        assert_eq!(
            unmet_labels(&line, &configured, &bare, &known),
            ["mood[]", "money_d"]
        );
        let held: std::collections::HashSet<String> = ["integer", "mood[]", "money_d"]
            .into_iter()
            .map(String::from)
            .collect();
        assert!(unmet_labels(&line, &configured, &bare, &held).is_empty());
        let other = td_line::tokenize("table public.u: INSERT: tags[mood[]]:'{a}'")
            .expect("a test_decoding line");
        assert!(unmet_labels(&other, &configured, &bare, &known).is_empty());
        assert_eq!(unmet_labels(&other, &[], &bare, &known), ["mood[]"]);
    }

    /// Every label and oid a read returns is decided, mapped or not, so a later read excludes them and a label met again is not asked again.
    #[test]
    fn absorbing_reached_types_decides_every_label_and_oid() {
        let k = absorbed(vec![
            reached(900_010, "money_d", Some("numeric"), None),
            reached(1007, "integer[]", None, Some("b")),
            reached(23, "integer", None, None),
        ]);
        let labels: std::collections::HashSet<String> = ["money_d", "integer[]", "integer"]
            .into_iter()
            .map(String::from)
            .collect();
        assert_eq!(k.known, labels);
        let oids: std::collections::HashSet<u32> = [900_010, 1007, 23].into();
        assert_eq!(k.decided, oids);
    }

    /// A session reads its types at the open only when it names the tables it captures.
    #[test]
    fn only_a_session_naming_its_tables_reads_its_types_at_open() {
        for (configured, want) in [(vec![], false), (vec!["public.t".to_string()], true)] {
            assert_eq!(reads_types_at_open(&configured), want, "{configured:?}");
        }
    }

    /// Only a session with no configured table reads the whole type catalog.
    #[test]
    fn only_a_session_with_no_configured_table_reads_the_whole_type_catalog() {
        assert!(reads_whole_catalog(&[]));
        assert!(!reads_whole_catalog(&["public.t".to_string()]));
    }

    /// A name names its schema itself only when it holds a dot.
    #[test]
    fn only_a_dotted_name_names_its_schema() {
        for (cfg, want) in [
            ("orders", false),
            ("Cap2", false),
            ("public.orders", true),
            ("a.b.c", true),
        ] {
            assert_eq!(names_its_schema(cfg), want, "{cfg}");
        }
    }

    /// Only the server's `feature_not_supported` code marks a name it cannot resolve.
    #[test]
    fn only_feature_not_supported_marks_an_unresolvable_name() {
        use postgres::error::SqlState;
        for (code, want) in [
            (Some(&SqlState::FEATURE_NOT_SUPPORTED), true),
            (Some(&SqlState::UNDEFINED_TABLE), false),
            (None, false),
        ] {
            assert_eq!(
                crate::source::postgres::table_names::is_unresolvable_name_error(code),
                want,
                "{code:?}"
            );
        }
    }

    /// An election note is logged only when one exists and the caller asked for it.
    #[test]
    fn an_election_note_is_said_only_when_present_and_asked_for() {
        let note = "elected public.t".to_string();
        assert_eq!(
            crate::source::postgres::table_names::election_note_to_say(Some(&note), true),
            Some(&note)
        );
        assert_eq!(
            crate::source::postgres::table_names::election_note_to_say(Some(&note), false),
            None
        );
        assert_eq!(
            crate::source::postgres::table_names::election_note_to_say(None, true),
            None
        );
        assert_eq!(
            crate::source::postgres::table_names::election_note_to_say(None, false),
            None
        );
    }

    /// An LSN is well formed when it is non-empty hex digits and slashes only.
    #[test]
    fn an_lsn_with_anything_but_hex_and_a_slash_is_malformed() {
        for (lsn, want) in [
            ("0/16B3748", false),
            ("A/FF", false),
            ("", true),
            ("0/16B3748'; DROP", true),
            ("0/G", true),
            ("0 /1", true),
        ] {
            assert_eq!(is_malformed_lsn(lsn), want, "{lsn:?}");
        }
    }

    fn tokenized(line: &str) -> td_line::Line<'_> {
        td_line::tokenize(line).expect("a line")
    }

    /// A table's column types are read once, when a column bears a domain, server-text array or unresolved label.
    #[test]
    fn column_types_are_read_for_a_label_read_by_its_column() {
        let mut domains = Domains::from([
            ("inet[]".to_string(), "text".to_string()),
            ("d_bin".to_string(), "bytea".to_string()),
        ]);
        domains.unresolved.insert("ghost".to_string());
        let wanted = |d: &Domains, tables: &[&str], line: &str| {
            let tables: Vec<String> = tables.iter().map(|t| (*t).to_string()).collect();
            current_columns_wanted(d, &tables, &HashMap::new(), &tokenized(line))
        };
        let ips = "table public.t: INSERT: id[integer]:1 b[inet[]]:'{1.1.1.1}'";
        let ghost = "table public.t: INSERT: id[integer]:1 b[ghost]:'x'";
        let domain = "table public.t: INSERT: id[integer]:1 b[d_bin]:'\\x01'";
        let plain = "table public.t: INSERT: id[integer]:1 b[bytea]:'\\x01'";
        assert!(wanted(&domains, &[], ips));
        assert!(wanted(&domains, &["public.t"], ghost));
        assert!(wanted(&domains, &["public.t"], domain));
        assert!(!wanted(&domains, &["public.t"], plain));
        assert!(!wanted(&domains, &["public.other"], ips));
        let mut read = domains.clone();
        read.columns
            .insert(("public".to_string(), "t".to_string()), HashMap::new());
        assert!(!wanted(&read, &[], ips), "read once, not per row");
    }

    /// A column is a list when batch delivers its array type as a list, and text when batch delivers the column or its array as the server's text.
    #[test]
    fn a_column_type_is_a_list_or_text_by_what_batch_delivers() {
        let now = |oid: u32, elem: Option<&str>| column_now("x".to_string(), oid, elem);
        let (int4_arr, int4) = (1007, 23);
        for (oid, elem, list, text) in [
            (int4_arr, Some("b"), true, false),
            (1041, Some("b"), false, true),
            (1015, Some("b"), true, false),
            (90_000, Some("e"), true, false),
            (90_001, Some("d"), false, true),
            (int4, None, false, false),
            (25, None, false, true),
            (17, None, false, false),
            (90_002, None, false, true),
        ] {
            let c = now(oid, elem);
            assert_eq!((c.list, c.text), (list, text), "{oid} {elem:?}");
        }
    }

    /// A label still unmet after the types a table reaches is asked of the catalog by name; a label already decided is not.
    #[test]
    fn a_label_is_read_by_name_only_while_the_reached_types_left_it_unmet() {
        let known: std::collections::HashSet<String> = ["integer[]", "bytea"]
            .into_iter()
            .map(String::from)
            .collect();
        assert_eq!(
            unreached_labels(&["d_bin", "integer[]", "gone"], &known),
            ["d_bin", "gone"]
        );
        assert!(unreached_labels(&["bytea", "integer[]"], &known).is_empty());
        assert!(unreached_labels(&[], &known).is_empty());
    }

    /// A re-read holds the labels that triggered it even when the catalog returned nothing for them.
    #[test]
    fn a_re_read_holds_the_labels_that_triggered_it() {
        let mut k = TypeKnowledge::default();
        settle_types(
            &mut k.domains,
            &mut k.known,
            &mut k.decided,
            vec![reached(1007, "integer[]", None, Some("b"))],
            &["ghost[]", "integer[]"],
            &["ghost[]".to_string(), "integer[]".to_string()],
        );
        let ghost: std::collections::HashSet<String> = ["ghost[]".to_string()].into();
        assert_eq!(k.domains.unresolved, ghost, "only the label no type bears");
        let labels: std::collections::HashSet<String> = ["ghost[]", "integer[]"]
            .into_iter()
            .map(String::from)
            .collect();
        assert_eq!(k.known, labels);
        let oids: std::collections::HashSet<u32> = [1007].into();
        assert_eq!(k.decided, oids);
    }

    /// A configured name is read as `table_matches` reads it: a dotted name by its first dot, a bare name in the schema its search path resolved or in any, case kept.
    #[test]
    fn captured_relations_read_a_name_as_table_matches_does() {
        let bare: HashMap<String, String> = [("orders".to_string(), "sales".to_string())].into();
        let configured = [
            "public.Cap2".to_string(),
            "orders".to_string(),
            "Loose".to_string(),
            "s.a.b".to_string(),
        ];
        let (schemas, relations) = captured_relations(&configured, &bare);
        assert_eq!(
            schemas,
            [
                Some("public".to_string()),
                Some("sales".to_string()),
                None,
                Some("s".to_string())
            ]
        );
        assert_eq!(relations, ["Cap2", "orders", "Loose", "a.b"]);
    }

    #[test]
    fn an_unlisted_array_keeps_the_servers_own_literal() {
        assert_eq!(
            map_pg_value("numeric[]", "{1.50,2}", false),
            Some(RivetValue::Bytes(b"{1.50,2}".to_vec()))
        );
        assert_eq!(
            map_pg_value("integer[]", "{1,NULL}", false),
            Some(RivetValue::Array(vec![
                RivetValue::Int(1),
                RivetValue::Null
            ]))
        );
    }

    /// Date, time, timestamp, uuid and bytea arrays parse to the typed elements their list column holds.
    #[test]
    fn temporal_uuid_and_bytea_arrays_parse_to_typed_elements() {
        let day = chrono::NaiveDate::from_ymd_opt(2024, 1, 1).unwrap();
        assert_eq!(
            map_pg_value("date[]", "{2024-01-01,NULL}", false),
            Some(RivetValue::Array(vec![
                RivetValue::DateTime(day.and_hms_opt(0, 0, 0).unwrap()),
                RivetValue::Null,
            ]))
        );
        assert_eq!(
            map_pg_value(
                "timestamp without time zone[]",
                "{\"2024-01-01 12:00:00.5\"}",
                false
            ),
            Some(RivetValue::Array(vec![RivetValue::DateTime(
                day.and_hms_micro_opt(12, 0, 0, 500_000).unwrap()
            )]))
        );
        assert_eq!(
            map_pg_value(
                "timestamp with time zone[]",
                "{\"2024-01-01 12:00:00+02\"}",
                false
            ),
            Some(RivetValue::Array(vec![RivetValue::DateTime(
                day.and_hms_opt(10, 0, 0).unwrap()
            )]))
        );
        assert_eq!(
            map_pg_value("time without time zone[]", "{01:02:03.25}", false),
            Some(RivetValue::Array(vec![RivetValue::TimeMicros(
                3_723_250_000
            )]))
        );
        assert_eq!(
            map_pg_value(
                "uuid[]",
                "{550e8400-e29b-41d4-a716-446655440000,NULL}",
                false
            ),
            Some(RivetValue::Array(vec![
                RivetValue::Bytes(vec![
                    0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55,
                    0x44, 0x00, 0x00
                ]),
                RivetValue::Null,
            ]))
        );
        assert_eq!(
            map_pg_value("bytea[]", "{\"\\\\x00ff\",\"\\\\x\"}", false),
            Some(RivetValue::Array(vec![
                RivetValue::Bytes(vec![0x00, 0xff]),
                RivetValue::Bytes(Vec::new()),
            ]))
        );
    }

    /// An infinite date or timestamp inside an array leaves the literal whole, so the sink refuses the cell by name.
    #[test]
    fn an_infinite_element_keeps_the_array_literal_whole() {
        for (typ, lit) in [
            ("date[]", "{2024-01-01,infinity}"),
            ("timestamp without time zone[]", "{\"-infinity\"}"),
        ] {
            assert_eq!(
                map_pg_value(typ, lit, false),
                Some(RivetValue::Bytes(lit.as_bytes().to_vec())),
                "{typ}"
            );
        }
    }

    /// A `numeric` array keeps travelling as the server's literal text; every other element type is parsed.
    #[test]
    fn array_elem_is_listed_excludes_only_numeric() {
        for inner in ["date", "text", "integer", "uuid", "bytea", "tstzrange"] {
            assert!(array_elem_is_listed(inner), "{inner}");
        }
        assert!(!array_elem_is_listed("numeric"));
    }

    /// A bit or bit varying cell loses the decoder's `B'..'` wrapper and keeps the server's text; any other shape is unrepresentable.
    #[test]
    fn a_bit_literal_is_unwrapped_to_the_servers_text() {
        for (typ, lit, text) in [
            ("bit", "B'110'", "110"),
            ("bit varying", "B'10101'", "10101"),
            ("bit varying", "B''", ""),
            ("bit", "B'1'", "1"),
        ] {
            assert_eq!(
                map_pg_value(typ, lit, false),
                Some(RivetValue::Bytes(text.as_bytes().to_vec())),
                "{typ} {lit}"
            );
        }
        assert_eq!(map_pg_value("bit", "110", false), None);
        assert_eq!(map_pg_value("bit", "null", false), Some(RivetValue::Null));
    }

    /// A line whose array type label is in the domain map decodes as text and keeps the server's literal whole.
    #[test]
    fn an_array_label_mapped_to_text_keeps_the_servers_literal() {
        let domains: Domains = [("inet[]".to_string(), "text".to_string())].into();
        let ev = parse_test_decoding(
            "0/ABC",
            "table public.t: INSERT: id[integer]:1 ips[inet[]]:'{10.0.0.1,\"::1\"}'",
            &domains,
        )
        .unwrap()
        .expect("an insert");
        assert_eq!(
            ev.after.expect("after image")[1],
            RivetValue::Bytes(b"{10.0.0.1,\"::1\"}".to_vec())
        );
    }

    /// A change names the type of each cell it keeps, only where the run asks for it.
    #[test]
    fn a_change_names_the_types_of_its_cells_when_the_run_asks() {
        let line = "table public.t: INSERT: id[integer]:1 v[text]:'007'";
        let types = |says_types, keep: Keep<'_, '_>| {
            let domains = Domains {
                says_types,
                ..Domains::default()
            };
            parse_test_decoding_keeping("0/1", line, &domains, keep)
                .unwrap()
                .unwrap()
                .image_types
                .map(|t| t.to_vec())
        };
        assert_eq!(
            types(true, None),
            Some(vec!["integer".to_string(), "text".to_string()])
        );
        assert_eq!(types(false, None), None);
    }

    fn left_domains(now: Option<ColumnNow>) -> Domains {
        let mut d: Domains = [
            ("d_bin[]".to_string(), "text".to_string()),
            ("d_bin".to_string(), "bytea".to_string()),
            ("inet[]".to_string(), "text".to_string()),
        ]
        .into();
        if let Some(now) = now {
            d.columns.insert(
                ("public".to_string(), "t".to_string()),
                HashMap::from([("b".to_string(), now)]),
            );
        }
        d
    }

    fn after_of(domains: &Domains, line: &str) -> Vec<RivetValue> {
        parse_test_decoding("0/1", line, domains)
            .unwrap()
            .expect("an insert")
            .after
            .expect("after image")
    }

    fn column(label: &str, list: bool, text: bool) -> Option<ColumnNow> {
        Some(ColumnNow {
            label: label.to_string(),
            base: label.to_string(),
            list,
            text,
            text_elems: false,
        })
    }

    /// A server-text array label whose column now holds a list decodes as that list, its elements through their domains' bases; any other column state keeps the server's literal.
    #[test]
    fn a_server_text_array_label_the_column_left_decodes_as_the_array_it_holds_now() {
        let line = "table public.t: INSERT: id[integer]:1 b[d_bin[]]:'{\"\\\\x0102ff\"}'";
        let literal = RivetValue::Bytes(b"{\"\\\\x0102ff\"}".to_vec());
        let list = RivetValue::Array(vec![RivetValue::Bytes(vec![1, 2, 255])]);
        for (now, want) in [
            (column("bytea[]", true, false), &list),
            (column("text", false, true), &literal),
            (column("d_bin[]", false, false), &literal),
            (column("other_dom[]", false, false), &literal),
            (column("cidr[]", false, false), &literal),
            (None, &literal),
        ] {
            assert_eq!(
                after_of(&left_domains(now.clone()), line)[1],
                *want,
                "{now:?}"
            );
        }
        let ips = "table public.t: INSERT: id[integer]:1 b[inet[]]:'{10.0.0.1,\"::1\"}'";
        assert_eq!(
            after_of(&left_domains(column("text[]", true, false)), ips)[1],
            RivetValue::Array(vec![
                RivetValue::Bytes(b"10.0.0.1".to_vec()),
                RivetValue::Bytes(b"::1".to_vec())
            ])
        );
        assert_eq!(
            after_of(&left_domains(column("cidr[]", false, false)), ips)[1],
            RivetValue::Bytes(b"{10.0.0.1,\"::1\"}".to_vec()),
            "a column that is itself a server-text array keeps the literal"
        );
        let plain = "table public.t: INSERT: id[integer]:1 b[integer[]]:'{1,2}'";
        assert_eq!(
            after_of(&left_domains(column("bigint[]", true, false)), plain)[1],
            RivetValue::Array(vec![RivetValue::Int(1), RivetValue::Int(2)]),
            "a label that is not a server-text array keeps its own decoding"
        );
    }

    /// A value under a label no type bears is its server text when its column now holds a type batch delivers as text, and a refusal for any other column state.
    #[test]
    fn a_value_under_a_label_no_type_bears_is_text_only_under_a_text_column() {
        let line = "table public.t: INSERT: id[integer]:1 b[d_t]:'abc'";
        let mut d = Domains::new();
        d.unresolved.insert("d_t".to_string());
        for (now, text) in [
            (column("text", false, true), true),
            (column("mood", false, true), true),
            (column("d_t[]", false, true), true),
            (column("integer", false, false), false),
            (column("bytea", false, false), false),
            (column("text[]", true, false), false),
            (None, false),
        ] {
            d.columns.clear();
            if let Some(n) = now.clone() {
                d.columns.insert(
                    ("public".to_string(), "t".to_string()),
                    HashMap::from([("b".to_string(), n)]),
                );
            }
            let ev = parse_test_decoding("0/1", line, &d)
                .unwrap()
                .expect("an insert");
            assert_eq!(ev.poison.is_none(), text, "{now:?}");
            if text {
                assert_eq!(ev.after.unwrap()[1], RivetValue::Bytes(b"abc".to_vec()));
            }
        }
    }

    /// An array value under a label no type bears is the server's text when its column now holds an array the server prints as text, and a refusal when the column holds a list.
    #[test]
    fn an_array_value_under_a_label_no_type_bears_is_the_server_text_under_a_text_array_column() {
        let line = "table public.t: INSERT: id[integer]:1 b[d_t[]]:'{a,NULL,\"c,d\"}'";
        let mut d = Domains::new();
        d.unresolved.insert("d_t[]".to_string());
        for (now, text) in [
            (column_now("d_t[]".to_string(), 90_001, Some("d")), true),
            (column_now("citext[]".to_string(), 90_003, Some("b")), true),
            (column_now("text[]".to_string(), 1009, Some("b")), false),
            (column_now("integer[]".to_string(), 1007, Some("b")), false),
            (column_now("mood[]".to_string(), 90_000, Some("e")), false),
        ] {
            d.columns.insert(
                ("public".to_string(), "t".to_string()),
                HashMap::from([("b".to_string(), now.clone())]),
            );
            let ev = parse_test_decoding("0/1", line, &d)
                .unwrap()
                .expect("an insert");
            if text {
                assert!(ev.poison.is_none(), "{now:?}");
                assert_eq!(
                    ev.after.unwrap()[1],
                    RivetValue::Bytes(b"{a,NULL,\"c,d\"}".to_vec())
                );
            } else if now.text_elems {
                assert!(ev.poison.is_none(), "{now:?}");
            } else {
                assert!(ev.poison.is_some(), "{now:?}");
            }
        }
    }

    /// A list label no type bears is read element-wise as text when its column now holds a list of text elements, and refused under any other column state.
    #[test]
    fn a_list_label_no_type_bears_is_read_as_text_elements_only_under_a_text_list_column() {
        let line = "table public.t: INSERT: id[integer]:1 b[mood[]]:'{a,NULL,\"b c\"}'";
        let elems = |now| {
            let mut d = Domains::new();
            d.unresolved.insert("mood[]".to_string());
            d.columns.insert(
                ("public".to_string(), "t".to_string()),
                HashMap::from([("b".to_string(), now)]),
            );
            parse_test_decoding("0/1", line, &d)
                .unwrap()
                .expect("an insert")
        };
        let text_list = ColumnNow {
            label: "text[]".to_string(),
            base: "text[]".to_string(),
            list: true,
            text: false,
            text_elems: true,
        };
        let ev = elems(text_list.clone());
        assert!(ev.poison.is_none());
        assert_eq!(
            ev.after.unwrap()[1],
            RivetValue::Array(vec![
                RivetValue::Bytes(b"a".to_vec()),
                RivetValue::Null,
                RivetValue::Bytes(b"b c".to_vec()),
            ])
        );
        let int_list = ColumnNow {
            label: "integer[]".to_string(),
            base: "integer[]".to_string(),
            text_elems: false,
            ..text_list
        };
        assert!(elems(int_list).poison.is_some());
    }

    /// A column holds a list of text elements when it is a builtin array whose element batch delivers as text, or an array of an enum.
    #[test]
    fn column_now_marks_a_list_of_text_elements() {
        for (label, oid, elem, want) in [
            ("text[]", 1009, Some("b"), true),
            ("character varying[]", 1015, Some("b"), true),
            ("integer[]", 1007, Some("b"), false),
            ("bytea[]", 1001, Some("b"), false),
            ("mood2[]", 99_999_999, Some("e"), true),
            ("d_t[]", 99_999_999, Some("d"), false),
            ("text", 25, None, false),
        ] {
            assert_eq!(
                column_now(label.to_string(), oid, elem).text_elems,
                want,
                "{label}"
            );
        }
    }

    /// A value under a label no type bears is a deferred coded refusal naming the column and the label; a NULL and an unchanged-TOAST marker under it are not.
    #[test]
    fn a_value_under_a_label_no_type_bears_is_refused_and_a_null_is_not() {
        let mut d = Domains {
            slot: "s1".to_string(),
            ..Domains::new()
        };
        d.unresolved.insert("d_bin".to_string());
        let ev = parse_test_decoding(
            "0/1",
            "table public.t: INSERT: id[integer]:1 b[d_bin]:'\\x0102ff'",
            &d,
        )
        .unwrap()
        .expect("an insert");
        let why = ev.poison.expect("a refusal");
        assert!(
            why.contains("public.t")
                && why.contains("b (type d_bin)")
                && why.contains(
                    "first drop its slot (`SELECT pg_drop_replication_slot('s1')` on the source)"
                )
                && why.contains("resumes from its slot, not from a checkpoint file")
                && why.contains(
                    "refuses again; then delete the checkpoint file if there is one, move every \
                     file out of the export's destination"
                )
                && why.contains("delete the export's `cdc_snapshot` rows")
                && why.contains(
                    "delete the export's `cdc_snapshot` rows, truncate its `<table>__changes` table \
                     if a warehouse load consumes the stream, give it `cdc.initial: snapshot`"
                )
                && why.contains("`cdc.initial: snapshot`")
                && why.contains("If a re-baseline already ran before the slot was dropped")
                && why.contains("RIVET_SOURCE_CDC_LOG_GAP"),
            "{why}"
        );
        assert_eq!(ev.after.unwrap()[0], RivetValue::Int(1));
        let ev = parse_test_decoding(
            "0/2",
            "table public.t: INSERT: id[integer]:2 b[d_bin]:null",
            &d,
        )
        .unwrap()
        .expect("an insert");
        assert!(ev.poison.is_none());
        let ev = parse_test_decoding(
            "0/3",
            "table public.t: UPDATE: old-key: id[integer]:3 b[d_bin]:'\\x01' new-tuple: id[integer]:3 b[bytea]:'\\x02'",
            &d,
        )
        .unwrap()
        .expect("an update");
        assert!(ev.poison.is_none(), "the new image is under a known label");
        assert!(ev.before_poison.is_some(), "the old image is not");
    }

    fn td_ident(n: &str) -> String {
        let bare = n.starts_with(|c: char| c.is_ascii_lowercase() || c == '_')
            && n.chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
        if bare {
            n.to_string()
        } else {
            format!("\"{}\"", n.replace('"', "\"\""))
        }
    }

    fn td_ident_strategy() -> impl proptest::strategy::Strategy<Value = String> {
        use proptest::prelude::*;
        let atoms = vec![
            "\"",
            "'",
            " ",
            ":",
            "[",
            "]",
            "]:",
            ": ",
            ".",
            ",",
            "-",
            "é",
            "日",
            "a",
            "Z",
            "0",
            "new-tuple",
            "old-key: ",
            "[text]:",
            "table ",
            "_",
        ];
        prop_oneof![
            "[a-z_][a-z0-9_]{0,6}",
            proptest::collection::vec(proptest::sample::select(atoms), 1..9)
                .prop_map(|v| v.concat()),
        ]
    }

    #[derive(Debug, Clone)]
    enum TdCell {
        Text(String),
        Int(i64),
        Null,
    }

    fn td_cells_strategy()
    -> impl proptest::strategy::Strategy<Value = Vec<(String, String, TdCell)>> {
        use proptest::prelude::*;
        let cell = prop_oneof![
            "[^\u{0}]{0,40}".prop_map(TdCell::Text),
            any::<i64>().prop_map(TdCell::Int),
            Just(TdCell::Null),
        ];
        proptest::collection::vec((td_ident_strategy(), td_ident_strategy(), cell), 1..5)
    }

    fn td_render(cells: &[(String, String, TdCell)]) -> String {
        cells
            .iter()
            .map(|(name, typ, cell)| match cell {
                TdCell::Text(v) => format!(
                    "{}[{}]:'{}'",
                    td_ident(name),
                    td_ident(&format!("t_{typ}")),
                    v.replace('\'', "''")
                ),
                TdCell::Int(i) => format!("{}[integer]:{i}", td_ident(name)),
                TdCell::Null => format!("{}[text]:null", td_ident(name)),
            })
            .collect::<Vec<_>>()
            .join(" ")
    }

    fn td_expect(cells: &[(String, String, TdCell)]) -> (Vec<String>, Vec<RivetValue>) {
        let sql_null = RivetValue::Null;
        (
            cells.iter().map(|(n, _, _)| n.clone()).collect(),
            cells
                .iter()
                .map(|(_, _, c)| match c {
                    TdCell::Text(v) => RivetValue::Bytes(v.clone().into_bytes()),
                    TdCell::Int(i) => RivetValue::Int(*i),
                    TdCell::Null => sql_null.clone(),
                })
                .collect(),
        )
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig {
            cases: 512, ..Default::default()
        })]

        #[test]
        fn a_rendered_test_decoding_line_parses_back_to_exactly_what_was_rendered(
            schema in td_ident_strategy(),
            table in td_ident_strategy(),
            old in td_cells_strategy(),
            new in td_cells_strategy(),
            op in 0usize..3,
        ) {
            let rel = format!("{}.{}", td_ident(&schema), td_ident(&table));
            let line = match op {
                0 => format!("table {rel}: INSERT: {}", td_render(&new)),
                1 => format!("table {rel}: DELETE: {}", td_render(&new)),
                _ => format!(
                    "table {rel}: UPDATE: old-key: {} new-tuple: {}",
                    td_render(&old),
                    td_render(&new)
                ),
            };
            let ev = parse_test_decoding("0/1", &line, &Domains::new())
                .unwrap()
                .expect("a rendered line parses to a change");
            proptest::prop_assert_eq!(&ev.schema, &schema, "{}", line);
            proptest::prop_assert_eq!(&ev.table, &table, "{}", line);
            let (names, values) = td_expect(&new);
            proptest::prop_assert_eq!(ev.image_names.as_deref(), Some(&names[..]), "{}", line);
            match op {
                0 => proptest::prop_assert_eq!(ev.after.as_ref(), Some(&values), "{}", line),
                1 => proptest::prop_assert_eq!(ev.before.as_ref(), Some(&values), "{}", line),
                _ => {
                    let (old_names, old_values) = td_expect(&old);
                    proptest::prop_assert_eq!(ev.after.as_ref(), Some(&values), "{}", line);
                    proptest::prop_assert_eq!(ev.before.as_ref(), Some(&old_values), "{}", line);
                    proptest::prop_assert_eq!(
                        ev.before_names.as_deref(),
                        Some(&old_names[..]),
                        "{}",
                        line
                    );
                }
            }
        }
    }

    /// The text of the file above its test modules.
    fn production_text() -> &'static str {
        let all = include_str!("cdc.rs");
        &all[..all.find("\n#[cfg(test)]\nmod tests {").unwrap()]
    }

    /// Functions that read a VALUE or an LSN, not the shape of a `test_decoding` line.
    const VALUE_PARSERS: &[&str] = &[
        "parse_lsn",
        "parse_pg_array_literal",
        "parse_pg_time_micros",
        "parse_pg_time_micros_unbounded",
        "parse_pg_interval",
    ];

    /// The functions of `src` that cut text with `split*`, `find` or `rfind`, by name.
    fn functions_cutting_text(src: &str) -> std::collections::BTreeSet<String> {
        let cut = [
            ".split_once(",
            ".rsplit_once(",
            ".splitn(",
            ".rsplitn(",
            ".split(",
            ".rsplit(",
            ".rfind(",
            ".match_indices(",
            ".find('",
            ".find(\"",
            ".find(&",
        ];
        let mut found = std::collections::BTreeSet::new();
        let mut current = String::new();
        for line in src.lines() {
            let t = line.trim_start();
            let after_vis = t
                .strip_prefix("pub ")
                .or_else(|| t.strip_prefix("pub(crate) "))
                .unwrap_or(t);
            if let Some(name) = after_vis.strip_prefix("fn ") {
                current = name
                    .split(|c: char| !(c.is_alphanumeric() || c == '_'))
                    .next()
                    .unwrap()
                    .to_string();
            }
            let code = line.split("//").next().unwrap();
            if cut.iter().any(|c| code.contains(c)) {
                found.insert(current.clone());
            }
        }
        found
    }

    /// No function of the CDC reader other than a value or LSN parser cuts text with a split or a find.
    #[test]
    fn only_value_parsers_cut_text_outside_the_one_line_tokenizer() {
        let found = functions_cutting_text(production_text());
        assert!(
            found.contains("parse_lsn"),
            "the scan sees the file: {found:?}"
        );
        let stray: Vec<&String> = found
            .iter()
            .filter(|f| !VALUE_PARSERS.contains(&f.as_str()))
            .collect();
        assert!(
            stray.is_empty(),
            "{stray:?} cut text with split/find in cdc.rs; a test_decoding line is read only by td_line::tokenize"
        );
    }

    /// The scan is graded: a function that splits a line is found.
    #[test]
    fn the_cut_scan_finds_a_split_in_a_function() {
        let src = "fn header(d: &str) {\n    let _ = d.split_once(\": \");\n}\nfn quiet(d: &str) {\n    let _ = d.len();\n}\n";
        let found = functions_cutting_text(src);
        assert_eq!(
            found.into_iter().collect::<Vec<_>>(),
            vec!["header".to_string()]
        );
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig {
            cases: 256, ..Default::default()
        })]

        #[test]
        fn parse_test_decoding_never_panics(s in ".{0,200}") {
            let _ = parse_test_decoding("0/ABC", &s, &Domains::new());
        }

        #[test]
        fn map_pg_value_never_panics(
            typ in proptest::prop_oneof![
                "[a-z ]{1,20}(\\[\\])?",
                proptest::sample::select(vec![
                    "uuid".to_string(), "bytea".to_string(), "date".to_string(),
                    "timestamp".to_string(), "timestamptz".to_string(),
                    "numeric".to_string(), "json".to_string(), "jsonb".to_string(),
                    "int4".to_string(), "int8".to_string(), "bool".to_string(),
                ]),
            ],
            val in ".{0,120}",
            quoted in proptest::prelude::any::<bool>(),
        ) {
            let _ = map_pg_value(&typ, &val, quoted);
        }

        #[test]
        fn pg_timestamp_parse_total_and_offset_correct(
            h in 0u32..24, mi in 0u32..60, sec in 0u32..60,
            off_h in -12i32..=14, junk in ".{0,40}",
        ) {
            let _ = parse_pg_timestamp(&junk);
            let rendered = format!("2024-06-15 {h:02}:{mi:02}:{sec:02}{off_h:+03}");
            if let Some(RivetValue::DateTime(dt)) = parse_pg_timestamp(&rendered) {
                let wall = chrono::NaiveDate::from_ymd_opt(2024, 6, 15)
                    .unwrap()
                    .and_hms_opt(h, mi, sec)
                    .unwrap();
                let expect = wall - chrono::Duration::hours(i64::from(off_h));
                proptest::prop_assert_eq!(dt, expect);
            } else {
                proptest::prop_assert!(false, "well-formed rendering must parse: {}", rendered);
            }
        }

        #[test]
        fn array_literal_roundtrips_arbitrary_text_elements(
            elems in proptest::collection::vec(
                proptest::option::of("[^\u{0}]{0,24}"), 0..6
            )
        ) {
            let body: Vec<String> = elems
                .iter()
                .map(|e| match e {
                    None => "NULL".to_string(),
                    Some(t) => format!(
                        "\"{}\"",
                        t.replace('\\', "\\\\").replace('"', "\\\"")
                    ),
                })
                .collect();
            let lit = format!("{{{}}}", body.join(","));
            let parsed = parse_pg_array_literal("text", &lit)
                .expect("a rendered literal always parses");
            proptest::prop_assert_eq!(parsed.len(), elems.len());
            for (p, e) in parsed.iter().zip(&elems) {
                match (p, e) {
                    (RivetValue::Null, None) => {}
                    (RivetValue::Bytes(b), Some(t)) => {
                        proptest::prop_assert_eq!(b.as_slice(), t.as_bytes())
                    }
                    other => proptest::prop_assert!(false, "mismatch: {:?}", other),
                }
            }
        }
    }

    #[test]
    fn pk_changing_update_splits_old_key_from_new_tuple() {
        let line = "table public.t: UPDATE: old-key: id[integer]:1 \
                    new-tuple: id[integer]:2 v[text]:'a'";
        let ev = parse_test_decoding("0/ABC", line, &Domains::new())
            .unwrap()
            .unwrap();
        assert_eq!(
            ev.after,
            Some(vec![RivetValue::Int(2), RivetValue::Bytes(b"a".to_vec())]),
            "after-image is the NEW tuple only"
        );
        assert_eq!(
            (ev.before, ev.before_names.as_deref()),
            (
                Some(vec![RivetValue::Int(1)]),
                Some(&["id".to_string()][..])
            ),
            "the old key rides before under its own name; `v` is absent, not NULL"
        );
        let ev = parse_test_decoding(
            "0/ABC",
            "table public.t: UPDATE: old-key: id[integer]:1 new-tuple: v[text]:'a' id[integer]:2",
            &Domains::new(),
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            (ev.before, ev.before_names.as_deref()),
            (
                Some(vec![RivetValue::Int(1)]),
                Some(&["id".to_string()][..])
            )
        );
        let ev = parse_test_decoding(
            "0/ABC",
            "table public.t: UPDATE: id[integer]:1 v[text]:'b'",
            &Domains::new(),
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            ev.after,
            Some(vec![RivetValue::Int(1), RivetValue::Bytes(b"b".to_vec())])
        );
        assert_eq!(ev.before, None);
    }

    /// An undecodable old-image cell is a deferred refusal of the OLD image only; the event itself is clean.
    #[test]
    fn an_undecodable_old_image_cell_poisons_the_update() {
        let line = "table public.t: UPDATE: old-key: id[integer]:1 \
                    valid_until[timestamp with time zone]:'infinity' new-tuple: id[integer]:2 \
                    valid_until[timestamp with time zone]:'2025-01-01 00:00:00+00'";
        let ev = parse_test_decoding("0/ABC", line, &Domains::new())
            .unwrap()
            .unwrap();
        assert_eq!(ev.poison, None, "the new row decodes");
        let poison = ev
            .before_poison
            .expect("the old `infinity` is refused where the old image is written");
        assert!(
            poison.contains("column(s) [valid_until] hold a value"),
            "{poison}"
        );
    }

    #[test]
    fn pk_change_split_ignores_new_tuple_literal_inside_a_quoted_key() {
        let line = "table public.t: UPDATE: old-key: k[text]:'a new-tuple: b' \
                    new-tuple: k[text]:'c' v[integer]:9";
        let ev = parse_test_decoding("0/ABC", line, &Domains::new())
            .unwrap()
            .unwrap();
        assert_eq!(
            ev.before,
            Some(vec![RivetValue::Bytes(b"a new-tuple: b".to_vec())]),
            "the old key keeps its FULL text value, separator substring included"
        );
        assert_eq!(
            ev.after,
            Some(vec![RivetValue::Bytes(b"c".to_vec()), RivetValue::Int(9)]),
            "the after-image is the real new tuple only, not cut mid-value"
        );
    }

    #[test]
    fn a_domain_typed_cell_decodes_as_its_base_type() {
        use crate::source::cdc::value::build_column;
        use arrow::array::{Array, BooleanArray, Date32Array, Int32Array};
        use arrow::datatypes::DataType;
        let domains: Domains = [
            ("posint", "integer"),
            ("flag", "boolean"),
            ("day", "date"),
            ("workday", "day"),
        ]
        .map(|(d, b)| (d.to_string(), b.to_string()))
        .into();
        let line = "table public.t: INSERT: id[integer]:1 qty[posint]:'5' ok[flag]:'t' \
                    d[workday]:'2024-02-29'";
        let ev = parse_test_decoding("0/1", line, &domains).unwrap().unwrap();
        let after = ev.after.unwrap();
        let qty = build_column(&DataType::Int32, &[Some(&after[1])]).unwrap();
        let qty = qty.as_any().downcast_ref::<Int32Array>().unwrap();
        assert!(
            qty.is_valid(0),
            "a domain over integer must not build a NULL"
        );
        assert_eq!(qty.value(0), 5);
        let ok = build_column(&DataType::Boolean, &[Some(&after[2])]).unwrap();
        assert!(ok.as_any().downcast_ref::<BooleanArray>().unwrap().value(0));
        let d = build_column(&DataType::Date32, &[Some(&after[3])]).unwrap();
        let d = d.as_any().downcast_ref::<Date32Array>().unwrap();
        assert!(d.is_valid(0), "a nested date domain must not build a NULL");
        assert_eq!(d.value(0), 19_782, "2024-02-29 is day 19782 of the epoch");
    }

    /// A stream over `client` on a slot it never opened.
    fn stream_on(client: Client) -> PgChangeStream {
        PgChangeStream {
            client,
            wire: Some(Wire::TestDecoding),
            slot: SlotReads {
                name: "s".into(),
                checkpoint: None,
                batch_limit: 10,
            },
            scope: Scope::default(),
            window: Window::default(),
            cells: TextCells::default(),
            spill_dir: None,
            held: Committed::default(),
            truncated: None,
        }
    }

    #[test]
    fn the_open_sends_no_statement_before_its_first_read() {
        use crate::connect::postgres::wire_recorder::{recording_server, sent};
        let (url, queries) = recording_server();
        let open = PgChangeStream::open(
            &url,
            "s",
            PriorRun::default(),
            None,
            crate::source::cdc::PeekBound::Sized(10),
            DrainMode::Continuous,
            &[],
            None,
            None,
            None,
        );
        assert!(open.is_err(), "the recorder answers no prepared statement");
        assert_eq!(sent(queries), ["SHOW wal_level"]);
    }

    /// A bounded run stops at the log's end and at its marker, at the log's end alone when the marker is refused, and an endless one asks nothing.
    #[test]
    fn a_bounded_run_opens_with_the_end_of_the_log_and_its_marker() {
        use crate::connect::postgres::wire_recorder::{Answer, Script, answering_server, sent};
        let end = || Script {
            statement: "pg_current_wal_lsn()",
            params: vec![],
            columns: vec![25],
            rows: vec![vec![Some(b"1/2A".to_vec())]],
        };
        let marker = || Script {
            statement: "pg_logical_emit_message",
            params: vec![25, 25],
            columns: vec![25, 20],
            rows: vec![vec![Some(b"1/30".to_vec()), Some(vec![0; 8])]],
        };
        let end_at = Some(0x1_0000_002A);
        for (scripts, until_current, bound, marked, asked) in [
            (vec![end(), marker()], true, end_at, true, 2),
            (vec![end()], true, end_at, false, 2),
            (vec![], false, None, false, 0),
        ] {
            let (url, queries) = answering_server(Answer::Scripted(scripts));
            let mut client = crate::source::postgres::connect_client(&url, None).unwrap();
            let mode = DrainMode::from_until_current(until_current);
            let window = opening_window(&mut client, "orders_slot", mode).unwrap();
            drop(client);
            assert_eq!(window.bound, bound);
            let marker = window.barrier.unwrap_or_default();
            assert_eq!(marker.starts_with("orders_slot-"), marked, "{marker}");
            assert_eq!(sent(queries).len(), asked);
        }
    }

    /// The scripted answer of the untouched-types statement: `base` per found name.
    fn untouched_script(rows: &[(&str, bool)]) -> crate::connect::postgres::wire_recorder::Script {
        use postgres::types::Type;
        crate::connect::postgres::wire_recorder::Script {
            statement: "AS untouched",
            params: vec![Type::TEXT.oid(), Type::TEXT_ARRAY.oid()],
            columns: vec![Type::TEXT.oid(), Type::BOOL.oid()],
            rows: rows
                .iter()
                .map(|(base, untouched)| {
                    vec![
                        Some(base.as_bytes().to_vec()),
                        Some(vec![u8::from(*untouched)]),
                    ]
                })
                .collect(),
        }
    }

    /// A stream over a server answering `scripts`, and the statements it was sent.
    fn scripted_stream(
        scripts: Vec<crate::connect::postgres::wire_recorder::Script>,
    ) -> (PgChangeStream, std::sync::mpsc::Receiver<Vec<String>>) {
        use crate::connect::postgres::wire_recorder::{Answer, answering_server};
        let (url, queries) = answering_server(Answer::Scripted(scripts));
        let client = crate::connect::postgres::connect_client(&url, None).unwrap();
        (stream_on(client), queries)
    }

    /// A stream reading at most `limit` rows a batch from a slot that holds one inserted row, committed at 0/10.
    fn one_row_stream(limit: i32) -> (PgChangeStream, std::sync::mpsc::Receiver<Vec<String>>) {
        use crate::connect::postgres::wire_recorder::Script;
        use postgres::types::Type;
        let cells = |r: &[&str]| r.iter().map(|c| Some(c.as_bytes().to_vec())).collect();
        let insert = "table public.t: INSERT: id[integer]:1";
        let mut id: Vec<_> = cells(&["id", "integer", "", "", "integer"]);
        id[2] = Some(Type::INT4.oid().to_be_bytes().to_vec());
        id[3] = Some((-1i32).to_be_bytes().to_vec());
        let (mut stream, queries) = scripted_stream(vec![
            Script {
                statement: "pg_logical_slot_peek_changes",
                params: vec![Type::NAME.oid(), Type::INT4.oid()],
                columns: vec![Type::TEXT.oid(), Type::TEXT.oid()],
                rows: ["BEGIN 7", insert, "COMMIT 7"]
                    .map(|l| cells(&["0/10", l]))
                    .to_vec(),
            },
            Script {
                statement: "pg_catalog.format_type(a.atttypid, a.atttypmod)",
                params: vec![Type::TEXT.oid(), Type::TEXT.oid()],
                columns: [Type::TEXT, Type::TEXT, Type::OID, Type::INT4, Type::TEXT]
                    .map(|t| t.oid())
                    .to_vec(),
                rows: vec![id],
            },
        ]);
        stream.slot.batch_limit = limit;
        stream.cells.types.known.insert("integer".into());
        (stream, queries)
    }

    /// The committed change that inserts `id`, as a peek of its line gives it.
    fn inserted(id: i64) -> ChangeEvent {
        let line = format!("table public.t: INSERT: id[integer]:{id}");
        parse_test_decoding("0/10", &line, &Domains::new())
            .unwrap()
            .unwrap()
    }

    /// A batch shorter than asked for ends the drain, and so does one that hands nothing out; a full batch does not.
    #[test]
    fn a_drain_ends_at_a_short_batch_or_at_one_with_nothing_new() {
        for (limit, frontier, ended) in [(10, 0, true), (3, 0, false), (3, 0x10, true)] {
            let (mut stream, _queries) = one_row_stream(limit);
            stream.window.frontier = frontier;
            stream.fill().unwrap();
            let window = &stream.window;
            assert_eq!(
                (window.exhausted, window.frontier, stream.held.is_empty()),
                (ended, 0x10, frontier == 0x10),
                "limit {limit}, frontier {frontier}"
            );
        }
    }

    /// The changes in hand are handed out before the stream ends, and a drain that ended reads no further batch.
    #[test]
    fn a_stream_hands_out_what_it_holds_and_ends_without_another_read() {
        let filled = || {
            let (mut stream, _queries) = one_row_stream(10);
            stream.fill().unwrap();
            stream
        };
        assert!(filled().next_held().is_some());
        let change = filled().next_change().expect("a held change").unwrap();
        assert_eq!(
            (change.table.as_str(), change.after, change.committed),
            ("t", Some(vec![RivetValue::Int(1)]), true)
        );
        let (mut ended, queries) = one_row_stream(10);
        ended.window.exhausted = true;
        assert!(ended.next_change().is_none());
        drop(ended);
        let sent = crate::connect::postgres::wire_recorder::sent(queries);
        assert!(!sent.iter().any(|q| q.contains("peek")), "{sent:?}");
    }

    /// A transaction with a tail on disk ends its batch, and under column grants the tail is read back as the events it was written as.
    #[test]
    fn a_spilled_tail_ends_the_batch_and_is_read_as_it_was_written() {
        use crate::source::cdc::spill::encode_event;
        let dir = tempfile::tempdir().unwrap();
        let at = Position::new(json!({ "lsn": "0/10" }));
        for (rows, spilled) in [(1, false), (3, true)] {
            let (mut stream, _queries) = one_row_stream(10);
            stream.scope.readable = Some(Default::default());
            let mut tx =
                TxBuffer::with_caps(&TX_TERMS, Some(dir.path().to_path_buf()), (1, usize::MAX));
            for id in 1..=rows {
                tx.push(inserted(id), encode_event, &"0/10").unwrap();
            }
            let (head, tail) = tx.close_transaction(&at, &"0/10").unwrap();
            assert_eq!(stream.hand_out(0x10, "0/10".into(), head, tail), spilled);
            let ids: Vec<_> = std::iter::from_fn(|| stream.next_held())
                .map(|c| c.unwrap().after)
                .collect();
            let want: Vec<_> = (1..=rows).map(|id| inserted(id).after).collect();
            assert_eq!(ids, want);
        }
    }

    /// A TRUNCATE is refused at once when nothing was handed out before it, and at the next batch otherwise.
    #[test]
    fn a_truncate_is_refused_once_the_changes_before_it_are_out() {
        let (mut stream, _queries) = one_row_stream(10);
        let refused = stream.stop_at_a_truncate("t".into(), false).unwrap_err();
        let code = |e: &anyhow::Error| e.downcast_ref::<crate::error::CodedError>().unwrap().code();
        assert!(!stream.window.exhausted);
        stream.stop_at_a_truncate("t".into(), true).unwrap();
        assert!(stream.window.exhausted);
        assert_eq!(code(&stream.fill().unwrap_err()), code(&refused));
    }

    /// Only the columns of a captured table are compared with what they are now, and only its granted columns are read.
    #[test]
    fn the_scope_decides_whose_columns_are_looked_up() {
        use crate::connect::postgres::wire_recorder::recording_server;
        let scope = || Scope {
            tables: vec!["t".into()],
            bare_schema: HashMap::from([("t".into(), "public".into())]),
            readable: Some(std::sync::Arc::new(HashMap::from([(
                "t".into(),
                ReadableColumns {
                    columns: vec!["id".into()],
                    select: String::new(),
                    unreadable: vec![],
                },
            )]))),
        };
        for (schema, captured) in [("public", true), ("other", false)] {
            assert_eq!(scope().routes(schema, "t"), captured);
            let granted = ["id".to_string()];
            assert_eq!(
                scope().readable_of(schema, "t"),
                captured.then_some(&granted[..])
            );
            let (url, _queries) = recording_server();
            let mut stream =
                stream_on(crate::connect::postgres::connect_client(&url, None).unwrap());
            stream.scope = scope();
            let line = format!("table {schema}.t: INSERT: id[integer]:1");
            let asked = stream.bring_up(&mut tokenized(&line), &[]).is_err();
            assert_eq!(asked, captured, "the recorder answers no lookup");
            let (url, _queries) = recording_server();
            let mut client = crate::connect::postgres::connect_client(&url, None).unwrap();
            let unanswered = crate::source::postgres::retyped_text::RetypedText::default().ask(
                &mut client,
                &tokenized(&line),
                &[],
                None,
                &|_, _, _| None,
                false,
            );
            assert!(unanswered.is_err(), "a lookup with no answer is not a cast");
        }
    }

    /// The position rivet confirmed is on disk before the slot moves; an export with no checkpoint keeps none.
    #[test]
    fn a_confirmed_position_is_saved_to_the_checkpoint() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("ckpt");
        let (mut stream, _queries) = one_row_stream(10);
        stream.record_confirmed("0/10").unwrap();
        assert!(!file.exists());
        stream.slot.checkpoint = Some(file.clone());
        stream.record_confirmed("0/10").unwrap();
        assert!(std::fs::read_to_string(&file).unwrap().contains("0/10"));
    }

    /// A name in doubt is proven by the batch's own spelling of it, with one read of the batch and one of the catalog however many changes bear it.
    #[test]
    fn a_name_in_doubt_is_asked_of_the_batch_and_the_catalog_once() {
        use crate::connect::postgres::wire_recorder::{Script, sent};
        use postgres::types::Type;
        let line = "table public.t: INSERT: id[integer]:1 b[d]:'2024-01-02'";
        let batch = "table public.t: INSERT: id[integer]:1 b[public.d]:'2024-01-02'";
        for (untouched, want) in [(true, Some("date")), (false, None)] {
            let (mut stream, queries) = scripted_stream(vec![
                Script {
                    statement: "pg_logical_slot_peek_changes",
                    params: vec![Type::NAME.oid(), Type::INT4.oid()],
                    columns: vec![Type::TEXT.oid()],
                    rows: ["BEGIN 7", batch, "COMMIT 7"]
                        .map(|l| vec![Some(l.as_bytes().to_vec())])
                        .to_vec(),
                },
                untouched_script(&[("date", untouched)]),
            ]);
            stream.scope.tables = vec!["public.t".into()];
            stream.cells.types.domains.insert("d".into(), "date".into());
            stream.cells.types.domains.columns.insert(
                ("public".to_string(), "t".to_string()),
                HashMap::from([("b".to_string(), column("integer", false, false).unwrap())]),
            );
            stream.prove_names(&tokenized(line)).unwrap();
            assert_eq!(
                stream
                    .cells
                    .types
                    .domains
                    .proven
                    .get("d")
                    .map(String::as_str),
                want,
                "untouched: {untouched}"
            );
            stream.prove_names(&tokenized(line)).unwrap();
            let names = ["integer", "public.d"].map(String::from);
            assert_eq!(
                stream.cells.written,
                Some(std::collections::HashSet::from(names))
            );
            drop(stream);
            let asked =
                |part: &str, all: &[String]| all.iter().filter(|q| q.contains(part)).count();
            let all = sent(queries);
            assert_eq!(asked("pg_logical_slot_peek_changes", &all), 1, "{all:?}");
            assert_eq!(asked("AS untouched", &all), 1, "{all:?}");
        }
    }

    /// A bare name two schemas hold is the table the search path finds, and its number is that table's `oid`; a name the catalog lacks has none.
    #[test]
    fn a_table_number_is_the_oid_of_the_table_the_search_path_elects() {
        use crate::connect::postgres::wire_recorder::Script;
        use postgres::types::Type;
        let text = |s: &str| Some(s.as_bytes().to_vec());
        for held in [true, false] {
            let found = |schema: &str| {
                let on_path = Some(vec![u8::from(schema != "other")]);
                let [cfg, table] = [text("t"), text("t")];
                vec![cfg, text(schema), table, text("r"), text("p"), on_path]
            };
            let mut columns = vec![Type::TEXT.oid(); 5];
            columns.push(Type::BOOL.oid());
            let (mut stream, queries) = scripted_stream(vec![Script {
                statement: "AS on_search_path",
                params: vec![Type::TEXT_ARRAY.oid(); 2],
                columns,
                rows: if held {
                    vec![found("other"), found("public")]
                } else {
                    vec![]
                },
            }]);
            let mut names = TableNames::default();
            for _ in 0..2 {
                let named = names.of(&mut stream.client, "t").unwrap();
                assert_eq!(named.elected, held.then(|| ("public".into(), "t".into())));
                assert_eq!(named.search_path_schema, held.then(|| "public".into()));
            }
            drop(stream);
            let asked = crate::connect::postgres::wire_recorder::sent(queries)
                .iter()
                .filter(|q| q.contains("AS on_search_path"))
                .count();
            assert_eq!(asked, 1, "a name is looked up once");
        }
    }

    /// A column under a domain keeps the domain as its label and the type below it as its base.
    #[test]
    fn a_columns_type_now_holds_its_label_and_its_base() {
        use crate::connect::postgres::wire_recorder::Script;
        use postgres::types::Type;
        let (mut stream, _queries) = scripted_stream(vec![Script {
            statement: "WITH RECURSIVE col",
            params: vec![Type::TEXT.oid(), Type::TEXT.oid()],
            columns: [Type::TEXT, Type::TEXT, Type::OID, Type::TEXT, Type::TEXT]
                .map(|t| t.oid())
                .to_vec(),
            rows: vec![vec![
                Some(b"b".to_vec()),
                Some(b"d".to_vec()),
                Some(Type::DATE.oid().to_be_bytes().to_vec()),
                None,
                Some(b"date".to_vec()),
            ]],
        }]);
        let now = read_column_types(&mut stream.client, "public", "t").unwrap();
        let b = &now["b"];
        assert_eq!((b.label.as_str(), b.base.as_str()), ("d", "date"));
    }

    /// The scripted answer of the reached-types statement.
    fn reached_script(
        rows: Vec<Vec<Option<Vec<u8>>>>,
    ) -> crate::connect::postgres::wire_recorder::Script {
        use postgres::types::Type;
        crate::connect::postgres::wire_recorder::Script {
            statement: "reached(oid) AS",
            params: [
                Type::TEXT_ARRAY,
                Type::NAME_ARRAY,
                Type::BOOL,
                Type::OID_ARRAY,
                Type::TEXT_ARRAY,
            ]
            .map(|t| t.oid())
            .to_vec(),
            columns: [Type::TEXT, Type::TEXT, Type::OID, Type::TEXT]
                .map(|t| t.oid())
                .to_vec(),
            rows,
        }
    }

    /// A label the session has not met is read from the catalog once, and a column that bears it is then read as it is now, once.
    #[test]
    fn an_unmet_label_and_the_columns_that_bear_it_are_read_once() {
        use crate::connect::postgres::wire_recorder::{Script, sent};
        use postgres::types::Type;
        let text = |s: &str| Some(s.as_bytes().to_vec());
        let oid = |n: u32| Some(n.to_be_bytes().to_vec());
        let (mut stream, queries) = scripted_stream(vec![
            reached_script(vec![vec![
                text("d"),
                text("date"),
                oid(FIRST_USER_OID),
                None,
            ]]),
            Script {
                statement: "WITH RECURSIVE col",
                params: vec![Type::TEXT.oid(), Type::TEXT.oid()],
                columns: [Type::TEXT, Type::TEXT, Type::OID, Type::TEXT, Type::TEXT]
                    .map(|t| t.oid())
                    .to_vec(),
                rows: vec![vec![
                    text("b"),
                    text("d"),
                    oid(Type::DATE.oid()),
                    None,
                    text("date"),
                ]],
            },
        ]);
        stream.scope.tables = vec!["public.t".into()];
        let line = tokenized("table public.t: INSERT: b[d]:'2024-01-02'");
        for _ in 0..2 {
            stream.learn_types(&line).unwrap();
            stream.learn_current_columns(&line).unwrap();
        }
        let domains = &stream.cells.types.domains;
        assert_eq!(domains.get("d").map(String::as_str), Some("date"));
        assert_eq!(domains.current("public", "t").unwrap()["b"].base, "date");
        drop(stream);
        let sent = sent(queries);
        for part in ["reached(oid) AS", "WITH RECURSIVE col"] {
            let asked = sent.iter().filter(|q| q.contains(part)).count();
            assert_eq!(asked, 1, "{part}: {sent:?}");
        }
    }

    /// A label no captured column reaches is asked once more by its name, and one the catalog does not hold is asked no third time.
    #[test]
    fn a_label_no_column_reaches_is_asked_by_name_once() {
        let (mut stream, queries) = scripted_stream(vec![reached_script(vec![])]);
        stream.scope.tables = vec!["public.t".into()];
        let line = tokenized("table public.t: INSERT: b[d]:'2024-01-02'");
        for _ in 0..2 {
            stream.learn_types(&line).unwrap();
        }
        assert!(stream.cells.types.domains.unresolved.contains("d"));
        drop(stream);
        let sent = crate::connect::postgres::wire_recorder::sent(queries);
        let asked = sent
            .iter()
            .filter(|q| q.contains("reached(oid) AS"))
            .count();
        assert_eq!(asked, 2, "{sent:?}");
    }

    /// A span that delivered nothing is confirmed on disk and on the slot at the drain's end, and not while a delivered change is owed.
    #[test]
    fn an_empty_span_is_released_unless_a_change_is_owed() {
        use crate::connect::postgres::wire_recorder::{Script, sent};
        use postgres::types::Type;
        let dir = tempfile::tempdir().unwrap();
        for owed in [None, Some(1)] {
            let file = dir.path().join(format!("{owed:?}"));
            let (mut stream, queries) = scripted_stream(vec![Script {
                statement: "pg_replication_slot_advance",
                params: vec![Type::NAME.oid()],
                columns: vec![Type::TEXT.oid()],
                rows: vec![],
            }]);
            stream.slot.checkpoint = Some(file.clone());
            stream.window.owed_through = owed;
            stream.window.frontier_text = Some("0/10".into());
            stream.release_empty_frontier();
            drop(stream);
            let moved = sent(queries).iter().any(|q| q.contains("'0/10'"));
            assert_eq!((moved, file.exists()), (owed.is_none(), owed.is_none()));
        }
    }

    /// Only an unbounded drain past its first batch forgets, only what a user's type taught it, and it still names its slot.
    #[test]
    fn an_unbounded_drain_forgets_user_types_after_its_first_batch() {
        use crate::connect::postgres::wire_recorder::recording_server;
        let taught = |how: &str| {
            let mut d = Domains::default().on_slot("s", DrainMode::Continuous);
            match how {
                "domain" => d.insert("d".into(), "date".into()),
                "enum" => drop(d.non_domains.insert("d".into())),
                "gone" => drop(d.unresolved.insert("d".into())),
                _ => {}
            }
            d
        };
        assert!(
            !Domains::default()
                .on_slot("s", DrainMode::BoundedAtOpen)
                .says_types
        );
        for (how, bound, frontier, forgotten) in [
            ("domain", None, 9, true),
            ("enum", None, 9, true),
            ("gone", None, 9, true),
            ("nothing", None, 9, false),
            ("domain", Some(99), 9, false),
            ("domain", None, 0, false),
        ] {
            let (url, _queries) = recording_server();
            let client = crate::connect::postgres::connect_client(&url, None).unwrap();
            let mut stream = PgChangeStream {
                window: Window {
                    bound,
                    frontier,
                    ..Window::default()
                },
                ..stream_on(client)
            };
            stream.cells.types.domains = taught(how);
            stream.cells.types.known = ["d".to_string()].into();
            assert_eq!(
                stream.cells.types.domains.holds_user_types(),
                how != "nothing",
                "{how}"
            );
            stream.forget_user_types();
            let at = format!("{how} bound {bound:?} frontier {frontier}");
            assert_eq!(stream.cells.types.known.is_empty(), forgotten, "{at}");
            assert_eq!(
                stream.cells.types.domains.holds_user_types(),
                !forgotten && how != "nothing",
                "{at}"
            );
            assert_eq!(stream.cells.types.domains.slot, "s", "{at}");
            assert!(stream.cells.types.domains.says_types, "{at}");
        }
    }

    /// A stream whose own slot pins WAL at the bar returns that slot's warning and nothing else.
    #[test]
    fn retention_warnings_name_the_streams_own_slot_pinning_wal() {
        use crate::connect::postgres::wire_recorder::Script;
        use crate::source::cdc::ChangeStream;
        use crate::source::postgres::slot_retention::{
            PG_RETAINED_WAL_FAIL_BYTES, pg_retained_wal_warning,
        };
        use postgres::types::Type;
        let retained = PG_RETAINED_WAL_FAIL_BYTES.to_be_bytes().to_vec();
        let (mut stream, _queries) = scripted_stream(vec![
            Script {
                statement: "WHERE slot_name = $1",
                params: vec![Type::NAME.oid()],
                columns: vec![Type::BOOL.oid(), Type::INT8.oid()],
                rows: vec![vec![Some(vec![1]), Some(retained)]],
            },
            Script {
                statement: "WHERE NOT active",
                params: vec![Type::NAME_ARRAY.oid()],
                columns: vec![Type::NAME.oid(), Type::INT8.oid(), Type::TEXT.oid()],
                rows: vec![],
            },
        ]);
        let own = pg_retained_wal_warning("s", PG_RETAINED_WAL_FAIL_BYTES, true).unwrap();
        assert_eq!(stream.retention_warnings(), [own]);
    }

    /// A table read whole needs no probe of its own once its name is found; one read by columns always does.
    #[test]
    fn only_a_found_table_read_whole_needs_no_probe() {
        let found = HashSet::from(["t".to_string()]);
        assert!(Probe::Whole.is_answered_by(&found, "t"));
        assert!(!Probe::Whole.is_answered_by(&found, "gone"));
        assert!(!Probe::Readable(None).is_answered_by(&found, "t"));
    }

    /// All configured tables are judged from one statement: a table no change of its own can come from is refused by name, and only a name a `SELECT` finds by is handed back as found.
    #[test]
    fn the_configured_tables_are_routed_in_one_statement() {
        use crate::connect::postgres::wire_recorder::{Answer, Script, answering_server, sent};
        use postgres::types::{ToSql, Type};
        let array = |names: &[&str]| {
            let mut out = postgres_types::private::BytesMut::new();
            names.to_sql(&Type::TEXT_ARRAY, &mut out).unwrap();
            Some(out.to_vec())
        };
        let text = |s: &str| Some(s.as_bytes().to_vec());
        let flag = |on: bool| Some(vec![u8::from(on)]);
        let tables = ["t", "far", "gone"].map(String::from);
        let routed = |kind: &str, persistence: &str, leaves: &[&str]| {
            let listed = |name: &str, on: bool| {
                let mut row: Vec<_> = [name, "public", name, "r", "p"].map(text).to_vec();
                row.push(flag(on));
                row
            };
            let of = |at: i64, name: &str, kind: &str, persistence: &str, on: bool| {
                let at = Some(at.to_be_bytes().to_vec());
                let mut row = vec![
                    at,
                    text(kind),
                    text(persistence),
                    text("public"),
                    text(name),
                ];
                row.extend([array(leaves), array(leaves), flag(on)]);
                row
            };
            let mut listing = vec![Type::TEXT.oid(); 5];
            listing.push(Type::BOOL.oid());
            let columns = [
                Type::INT8,
                Type::TEXT,
                Type::TEXT,
                Type::TEXT,
                Type::TEXT,
                Type::TEXT_ARRAY,
                Type::TEXT_ARRAY,
                Type::BOOL,
            ];
            let (url, queries) = answering_server(Answer::Scripted(vec![
                Script {
                    statement: "AS on_search_path",
                    params: vec![Type::TEXT_ARRAY.oid(); 2],
                    columns: listing,
                    rows: vec![listed("t", true), listed("far", false)],
                },
                Script {
                    statement: "AS t(cfg, sch, tab, at)",
                    params: vec![Type::TEXT_ARRAY.oid(); 3],
                    columns: columns.map(|t| t.oid()).to_vec(),
                    rows: vec![
                        of(1, "t", "r", "p", true),
                        of(2, "far", kind, persistence, false),
                    ],
                },
            ]));
            let mut client = crate::connect::postgres::connect_client(&url, None).unwrap();
            let mut names = TableNames::quiet_of(&mut client, &tables);
            let found = PgChangeStream::check_configured_tables_are_routable(
                &mut client,
                &tables,
                &mut names,
            );
            drop(client);
            (found, sent(queries).len())
        };
        let (found, asked) = routed("r", "p", &[]);
        assert_eq!(found.unwrap(), HashSet::from(["t".to_string()]));
        assert_eq!(asked, 2, "one listing of the names and one of the tables");
        for (kind, persistence, leaves) in [("r", "u", &[][..]), ("p", "p", &["public.far_1"])] {
            let refused = routed(kind, persistence, leaves).0.unwrap_err();
            crate::error::assert_coded(&refused, "RIVET_SOURCE_CDC_TABLE_UNRESOLVED", 1);
            assert!(refused.to_string().contains("far"), "{refused:#}");
        }
    }

    /// Whether a slot is there is the server's answer; a refused question is an error, also for a slot with a checkpoint.
    #[test]
    fn a_slot_is_there_as_the_server_says_and_a_refused_question_is_an_error() {
        use crate::connect::postgres::wire_recorder::{Answer, Script, answering_server};
        let asked = |answer| {
            let (url, _queries) = answering_server(answer);
            crate::connect::postgres::connect_client(&url, None).unwrap()
        };
        for there in [true, false] {
            let mut client = asked(Answer::Scripted(vec![Script {
                statement: "FROM pg_replication_slots",
                params: vec![19],
                columns: vec![16],
                rows: vec![vec![Some(vec![u8::from(there)])]],
            }]));
            assert_eq!(slot_exists_on(&mut client, "s").unwrap(), there);
        }
        let dir = tempfile::tempdir().unwrap();
        let checkpoint = dir.path().join("cp.json");
        std::fs::write(&checkpoint, r#"{"lsn":"0/10"}"#).unwrap();
        let mut client = asked(Answer::Error("42501"));
        let exists = slot_exists_on(&mut client, "s").map(drop);
        let opened = open_verdict_of(&mut client, "s", Some(&checkpoint)).map(drop);
        for refused in [exists, opened] {
            crate::error::assert_coded(&refused.unwrap_err(), "RIVET_SOURCE_QUERY_FAILED", 1);
        }
    }

    /// A slot on a server that does not answer is not reported as dropped.
    #[test]
    fn a_slot_is_not_dropped_on_a_server_that_does_not_answer() {
        let url = format!(
            "postgresql://u@127.0.0.1:{}/d",
            crate::test_stub::CLOSED_PORT
        );
        crate::error::assert_coded(
            &drop_slot(&url, "s", None).unwrap_err(),
            "RIVET_SOURCE_CONNECT_FAILED",
            2,
        );
    }

    /// A Postgres stream names no resolved identity and no drained frontier.
    #[test]
    fn a_pg_stream_answers_no_resolved_identity_or_drained_frontier() {
        use crate::connect::postgres::wire_recorder::recording_server;
        use crate::source::cdc::ChangeStream;
        let (url, _queries) = recording_server();
        let stream = stream_on(crate::connect::postgres::connect_client(&url, None).unwrap());
        assert_eq!(stream.resolved_identity("t"), None);
        assert_eq!(stream.drained_frontier(), None);
    }

    #[test]
    fn a_peek_sets_the_five_formats_for_its_own_transaction() {
        use crate::connect::postgres::wire_recorder::{BEGIN_PINNED_TEXT, recording_server, sent};
        let (url, queries) = recording_server();
        let mut stream = stream_on(crate::connect::postgres::connect_client(&url, None).unwrap());
        assert!(
            stream.fill().is_err(),
            "the recorder answers no prepared statement"
        );
        assert_eq!(
            sent(queries),
            [
                BEGIN_PINNED_TEXT,
                "SELECT lsn::pg_catalog.text, data FROM pg_logical_slot_peek_changes($1, NULL, $2)"
            ]
        );
    }

    #[test]
    fn timestamptz_offset_is_data_not_decoration() {
        use chrono::NaiveDate;
        let cases = [
            ("2024-06-15 12:00:00+09", (2024, 6, 15, 3, 0, 0, 0)),
            ("2024-06-14 22:00:00-05", (2024, 6, 15, 3, 0, 0, 0)),
            (
                "2024-06-15 08:30:00.123456+05:30",
                (2024, 6, 15, 3, 0, 0, 123_456),
            ),
            ("2024-06-15 03:00:00+00", (2024, 6, 15, 3, 0, 0, 0)),
        ];
        for (rendered, (y, mo, d, h, mi, s, us)) in cases {
            let expected = NaiveDate::from_ymd_opt(y, mo, d)
                .unwrap()
                .and_hms_micro_opt(h, mi, s, us)
                .unwrap();
            assert_eq!(
                parse_pg_timestamp(rendered),
                Some(RivetValue::DateTime(expected)),
                "offset must convert to the UTC instant for {rendered:?}"
            );
        }
    }

    #[test]
    fn time_parses_to_micros_and_interval_canonicalises_to_iso8601() {
        let line = "table public.t: INSERT: \
                    t1[time without time zone]:'14:30:00.123456' \
                    iv1[interval]:'1 year 2 mons 3 days' \
                    iv2[interval]:'-1 years' \
                    iv3[interval]:'00:00:00' \
                    iv4[interval]:'3 days 04:05:06.789'";
        let ev = parse_test_decoding("0/ABC", line, &Domains::new())
            .unwrap()
            .unwrap();
        let after = ev.after.unwrap();
        assert_eq!(
            after[0],
            RivetValue::TimeMicros((14 * 3600 + 30 * 60) * 1_000_000 + 123456),
            "TIME must parse to microseconds-since-midnight"
        );
        assert_eq!(after[1], RivetValue::Bytes(b"P1Y2M3D".to_vec()));
        assert_eq!(after[2], RivetValue::Bytes(b"P-1Y".to_vec()));
        assert_eq!(after[3], RivetValue::Bytes(b"PT0S".to_vec()));
        assert_eq!(after[4], RivetValue::Bytes(b"P3DT4H5M6.789000S".to_vec()));
    }

    #[test]
    fn uuid_and_bytea_decode_to_raw_bytes_not_their_text_rendering() {
        let line = "table public.t: INSERT: \
                    u[uuid]:'0b0e0af9-27ec-4c33-b428-a01b27fdd576' \
                    b[bytea]:'\\x48656c6c6f'";
        let ev = parse_test_decoding("0/ABC", line, &Domains::new())
            .unwrap()
            .unwrap();
        let after = ev.after.unwrap();
        let RivetValue::Bytes(u) = &after[0] else {
            panic!("uuid must be Bytes, got {:?}", after[0]);
        };
        assert_eq!(
            u.len(),
            16,
            "uuid must be the raw 16 bytes, not 36-char text"
        );
        assert_eq!(
            u[..4],
            [0x0b, 0x0e, 0x0a, 0xf9],
            "uuid bytes must match the hyphenated hex"
        );
        assert_eq!(
            after[1],
            RivetValue::Bytes(b"Hello".to_vec()),
            "bytea must decode the \\x hex rendering to raw bytes"
        );
    }

    #[test]
    fn array_literals_parse_to_typed_elements() {
        let line = "table public.t: INSERT: \
                    tags[text[]]:'{alpha,\"with,comma\",\"he said \\\"hi\\\"\",NULL}' \
                    nums[integer[]]:'{1,NULL,3}' \
                    empty[text[]]:'{}'";
        let ev = parse_test_decoding("0/ABC", line, &Domains::new())
            .unwrap()
            .unwrap();
        let after = ev.after.unwrap();
        assert_eq!(
            after[0],
            RivetValue::Array(vec![
                RivetValue::Bytes(b"alpha".to_vec()),
                RivetValue::Bytes(b"with,comma".to_vec()),
                RivetValue::Bytes(b"he said \"hi\"".to_vec()),
                RivetValue::Null,
            ])
        );
        assert_eq!(
            after[1],
            RivetValue::Array(vec![
                RivetValue::Int(1),
                RivetValue::Null,
                RivetValue::Int(3),
            ])
        );
        assert_eq!(after[2], RivetValue::Array(Vec::new()));
    }

    #[test]
    fn multidim_array_literal_is_refused_not_flattened_to_bogus_nulls() {
        assert_eq!(parse_pg_array_literal("integer", "{{1,2},{3,4}}"), None);
        assert_eq!(parse_pg_array_literal("text", "{{a,b},{c,d}}"), None);
        assert_eq!(
            parse_pg_array_literal("integer", "{1,2,3}"),
            Some(vec![
                RivetValue::Int(1),
                RivetValue::Int(2),
                RivetValue::Int(3),
            ])
        );
        assert_eq!(
            parse_pg_array_literal("text", "{\"{not nested}\"}"),
            Some(vec![RivetValue::Bytes(b"{not nested}".to_vec())])
        );
        let line = "table public.t: INSERT: grid[integer[]]:'{{1,2},{3,4}}'";
        let ev = parse_test_decoding("0/ABC", line, &Domains::new())
            .unwrap()
            .unwrap();
        assert_eq!(
            ev.after.unwrap()[0],
            RivetValue::Bytes(b"{{1,2},{3,4}}".to_vec()),
            "multi-dim literal preserved as text, not flattened to Array([Null; 4])"
        );
    }

    #[test]
    fn parses_typed_columns_from_test_decoding() {
        let line = "table public.t: INSERT: id[integer]:1 name[text]:'alice o''brien' \
                    amount[numeric]:150.05 ts[timestamp without time zone]:'2026-06-23 11:58:01' \
                    flag[boolean]:t maybe[integer]:null";
        let ev = parse_test_decoding("0/ABC", line, &Domains::new())
            .unwrap()
            .unwrap();
        assert_eq!(ev.op, ChangeOp::Insert);
        assert_eq!(ev.table, "t");
        let after = ev.after.unwrap();
        assert_eq!(after[0], RivetValue::Int(1));
        assert_eq!(after[1], RivetValue::Bytes(b"alice o'brien".to_vec()));
        assert_eq!(after[2], RivetValue::Bytes(b"150.05".to_vec()));
        assert!(matches!(after[3], RivetValue::DateTime(_)));
        assert_eq!(after[4], RivetValue::Bool(true));
        assert_eq!(after[5], RivetValue::Null);
    }

    #[test]
    fn unchanged_toast_recovers_from_full_pre_image() {
        let line = "table public.t: UPDATE: \
                    old-key: id[integer]:1 small[text]:'a' big[text]:'REAL-VALUE' \
                    new-tuple: id[integer]:1 small[text]:'b' big[text]:unchanged-toast-datum";
        let ev = parse_test_decoding("0/ABC", line, &Domains::new())
            .unwrap()
            .unwrap();
        let after = ev.after.unwrap();
        assert_eq!(after[2], RivetValue::Bytes(b"REAL-VALUE".to_vec()));
        assert_eq!(after[1], RivetValue::Bytes(b"b".to_vec()));
    }

    /// A pre-image that is ITSELF unchanged-TOAST is not a recovery source.
    #[test]
    fn a_pre_image_that_is_also_unchanged_toast_cannot_recover_anything() {
        let line = "table public.t: UPDATE: \
                    old-key: id[integer]:1 big[text]:unchanged-toast-datum \
                    new-tuple: id[integer]:1 big[text]:unchanged-toast-datum";
        let ev = parse_test_decoding("0/ABC", line, &Domains::new())
            .expect("the refusal is deferred, never an immediate bail")
            .expect("the event is still produced for commit-boundary tracking");
        let msg = ev.poison.expect(
            "nothing was recovered, so this column must be POISONED — accepting the \
             marker from a pre-image that is itself a marker writes the literal \
             text `unchanged-toast-datum` into the destination and reports success",
        );
        assert!(msg.contains("big"), "must name the column, got: {msg}");

        assert!(
            ev.after.is_some(),
            "the event is still produced; only its consumption is gated"
        );
    }

    #[test]
    fn unchanged_toast_without_pre_image_is_deferred_to_poison_not_an_immediate_bail() {
        let line = "table public.t: UPDATE: \
                    id[integer]:1 small[text]:'b' big[text]:unchanged-toast-datum";
        let ev = parse_test_decoding("0/ABC", line, &Domains::new())
            .expect("must NOT bail — the refusal is deferred to the sink")
            .expect("the event is still produced (for commit-boundary tracking)");
        let msg = ev
            .poison
            .expect("an unrecoverable TOAST column must set poison");
        assert!(msg.contains("unchanged-TOAST"), "got: {msg}");
        assert!(msg.contains("big"), "must name the column, got: {msg}");
        assert!(
            msg.contains("REPLICA IDENTITY FULL"),
            "must name the upstream fix, got: {msg}"
        );
    }

    #[test]
    fn recoverable_toast_update_leaves_poison_none() {
        let line = "table public.t: UPDATE: old-key: id[integer]:1 big[text]:'real' \
                    new-tuple: id[integer]:1 small[text]:'b' big[text]:unchanged-toast-datum";
        let ev = parse_test_decoding("0/ABC", line, &Domains::new())
            .unwrap()
            .unwrap();
        assert!(
            ev.poison.is_none(),
            "a full pre-image recovers the value → no poison: {:?}",
            ev.poison
        );
    }

    #[test]
    fn hostile_time_and_interval_text_never_panics_returns_none() {
        assert_eq!(parse_pg_time_micros("12:9999999999999999:00"), None);
        assert_eq!(parse_pg_time_micros("12:00:9999999999999999"), None);
        assert_eq!(parse_pg_time_micros("99:00:00"), None);
        assert_eq!(parse_pg_time_micros("01:02:03"), Some(3_723_000_000));
        assert_eq!(
            parse_pg_time_micros_unbounded("9999999999999999:00:00"),
            None
        );
        assert_eq!(
            parse_pg_time_micros_unbounded("25:00:00"),
            Some(90_000_000_000)
        );
        assert_eq!(parse_pg_interval("9999999999 years"), None);
        assert_eq!(parse_pg_interval("2 years 3 mons 4 days"), Some((27, 4, 0)));
        let line = "table public.t: INSERT: id[integer]:1 t[time]:12:9999999999999999:00";
        let _ = parse_test_decoding("0/ABC", line, &Domains::new());
    }

    #[test]
    fn quoted_marker_text_is_real_data_not_the_sentinel() {
        let line = "table public.t: INSERT: id[integer]:1 note[text]:'unchanged-toast-datum'";
        let ev = parse_test_decoding("0/ABC", line, &Domains::new())
            .unwrap()
            .unwrap();
        let after = ev.after.unwrap();
        assert_eq!(
            after[1],
            RivetValue::Bytes(b"unchanged-toast-datum".to_vec())
        );
    }

    /// A plugin name from `pg_replication_slots` maps to its reader; an unknown one keeps its name.
    #[test]
    fn a_slot_plugin_is_read_from_its_catalog_name() {
        assert_eq!(
            SlotPlugin::from_name("test_decoding"),
            SlotPlugin::TestDecoding
        );
        assert_eq!(SlotPlugin::from_name("pgoutput"), SlotPlugin::Pgoutput);
        assert_eq!(
            SlotPlugin::from_name("wal2json"),
            SlotPlugin::Other("wal2json".into())
        );
        for name in ["test_decoding", "pgoutput", "wal2json"] {
            assert_eq!(SlotPlugin::from_name(name).name(), name);
        }
    }

    /// The refusal for a foreign plugin names the slot, the plugin and the way out.
    #[test]
    fn the_foreign_plugin_refusal_names_the_slot_the_plugin_and_the_remedy() {
        let text = slot_plugin_refusal("s1", &SlotPlugin::Other("wal2json".into()));
        assert_eq!(
            text,
            "pg cdc: slot 's1' uses the 'wal2json' output plugin, but rivet reads 'pgoutput' and 'test_decoding' slots only. \
             Drop the slot (`SELECT pg_drop_replication_slot('s1')`) and re-baseline the stream, or point `cdc.slot` at a different name."
        );
    }

    /// A reused slot passes only for no slot, `test_decoding` or `pgoutput`; any other plugin is refused by code with the slot's name.
    #[test]
    fn a_reused_slot_is_refused_unless_rivet_reads_its_plugin_or_it_is_absent() {
        assert!(refuse_a_foreign_slot_plugin("s1", None).is_ok());
        assert!(refuse_a_foreign_slot_plugin("s1", Some(SlotPlugin::TestDecoding)).is_ok());
        assert!(refuse_a_foreign_slot_plugin("s1", Some(SlotPlugin::Pgoutput)).is_ok());
        let plugin = SlotPlugin::Other("wal2json".into());
        let err = refuse_a_foreign_slot_plugin("s1", Some(plugin.clone())).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_CDC_PREREQUISITE", 1);
        assert!(format!("{err:#}").contains(&slot_plugin_refusal("s1", &plugin)));
    }

    struct FakeCatalog {
        rows: Vec<Vec<Option<String>>>,
        fail: bool,
        seen: Vec<(String, String)>,
    }

    impl CatalogRows for FakeCatalog {
        fn text_rows(&mut self, sql: &str, arg: &str) -> Result<Vec<Vec<Option<String>>>> {
            self.seen.push((sql.to_string(), arg.to_string()));
            if self.fail {
                test_bail!("catalog down");
            }
            Ok(self.rows.clone())
        }
    }

    fn fake(rows: Vec<Vec<Option<String>>>) -> FakeCatalog {
        FakeCatalog {
            rows,
            fail: false,
            seen: Vec::new(),
        }
    }

    fn row(cells: &[Option<&str>]) -> Vec<Option<String>> {
        cells.iter().map(|c| c.map(str::to_string)).collect()
    }

    /// The first `pg_replication_slots` row names the plugin; no row is no slot, a NULL plugin is the empty name.
    #[test]
    fn a_slot_plugin_is_read_from_the_first_catalog_row() {
        assert_eq!(slot_plugin_from_rows(&[]), None);
        assert_eq!(
            slot_plugin_from_rows(&[row(&[Some("pgoutput")])]),
            Some(SlotPlugin::Pgoutput)
        );
        assert_eq!(
            slot_plugin_from_rows(&[row(&[Some("test_decoding")])]),
            Some(SlotPlugin::TestDecoding)
        );
        assert_eq!(
            slot_plugin_from_rows(&[row(&[Some("wal2json")])]),
            Some(SlotPlugin::Other("wal2json".into()))
        );
        assert_eq!(
            slot_plugin_from_rows(&[row(&[None])]),
            Some(SlotPlugin::Other(String::new()))
        );
        assert_eq!(
            slot_plugin_from_rows(&[row(&[Some("pgoutput")]), row(&[Some("wal2json")])]),
            Some(SlotPlugin::Pgoutput)
        );
    }

    /// `slot_plugin_on` asks the catalog for the slot by name and returns what the rows say, or the catalog's error.
    #[test]
    fn the_slot_plugin_lookup_queries_the_slot_and_maps_its_rows() {
        let mut c = fake(vec![row(&[Some("pgoutput")])]);
        assert_eq!(
            slot_plugin_on(&mut c, "s_orders").unwrap(),
            Some(SlotPlugin::Pgoutput)
        );
        assert_eq!(c.seen.len(), 1);
        assert!(c.seen[0].0.contains("pg_replication_slots"));
        assert_eq!(c.seen[0].1, "s_orders");
        assert_eq!(slot_plugin_on(&mut fake(vec![]), "s_orders").unwrap(), None);
        let mut down = fake(vec![row(&[Some("pgoutput")])]);
        down.fail = true;
        let err = slot_plugin_on(&mut down, "s_orders").unwrap_err();
        assert!(format!("{err:#}").contains("catalog down"));
    }

    /// Create a `test_decoding` slot in the database at `conn`, so the open reads it with the text parser.
    fn text_slot(conn: &str, slot: &str) {
        Client::connect(conn, NoTls)
            .unwrap()
            .execute(
                "SELECT pg_create_logical_replication_slot($1, 'test_decoding')",
                &[&slot],
            )
            .unwrap();
    }

    /// Live: a replica-identity read cut off by the server is an error, so no table is published on it.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_replica_identity_read_the_server_cut_off_is_an_error_not_a_keyed_table() {
        let mut admin = Client::connect(CONN, NoTls).unwrap();
        let mut asked = Client::connect(CONN, NoTls).unwrap();
        let tables = ["pg_catalog.pg_class".to_string()];
        assert_eq!(
            PgChangeStream::old_images_on(&mut asked, &tables)
                .unwrap()
                .len(),
            1
        );
        let pid: i32 = asked
            .query_one("SELECT pg_backend_pid()", &[])
            .unwrap()
            .get(0);
        admin
            .execute("SELECT pg_terminate_backend($1)", &[&pid])
            .unwrap();
        let err = PgChangeStream::old_images_on(&mut asked, &tables)
            .expect_err("no answer is not an answer");
        assert_eq!(
            crate::error::error_code(&err),
            Some(crate::error::codes::SOURCE_QUERY_FAILED.id),
            "{err:#}"
        );
    }

    /// Live: a `pgoutput` slot whose publication does not exist is refused before any read; a `test_decoding` slot is reused.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_open_refuses_a_pgoutput_slot_without_its_publication_and_reuses_a_test_decoding_one() {
        let mut admin = Client::connect(CONN, NoTls).unwrap();
        let slot = crate::object_name::unique_name("rivet_plugin");
        let table = format!("public.{slot}_t");
        admin
            .batch_execute(&format!("CREATE TABLE {table} (id int PRIMARY KEY)"))
            .unwrap();
        let drop = |c: &mut Client| {
            c.execute(
                "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1",
                &[&slot],
            )
            .unwrap();
        };
        drop(&mut admin);
        admin
            .execute(
                "SELECT pg_create_logical_replication_slot($1, 'pgoutput')",
                &[&slot],
            )
            .unwrap();
        assert_eq!(
            slot_plugin_on(&mut admin, &slot).unwrap(),
            Some(SlotPlugin::Pgoutput)
        );
        let open = || {
            PgChangeStream::open(
                CONN,
                &slot,
                PriorRun::default(),
                None,
                crate::source::cdc::PeekBound::Sized(10),
                DrainMode::Continuous,
                std::slice::from_ref(&table),
                None,
                None,
                None,
            )
        };
        let err = open()
            .err()
            .expect("a pgoutput slot is read through a publication");
        let text = format!("{err:#}");
        assert_eq!(
            crate::error::code_of(&err).map(|c| c.id),
            Some("RIVET_SOURCE_CDC_PREREQUISITE"),
            "{text}"
        );
        let version = publication::server_version_num(&mut admin).unwrap();
        let named = if version < 140_000 {
            "needs PostgreSQL 14 or newer".to_string()
        } else {
            format!("publication '{slot}' does not exist")
        };
        assert!(text.contains(&named), "{text}");
        drop(&mut admin);
        assert_eq!(slot_plugin_on(&mut admin, &slot).unwrap(), None);
        admin
            .execute(
                "SELECT pg_create_logical_replication_slot($1, 'test_decoding')",
                &[&slot],
            )
            .unwrap();
        assert!(open().is_ok(), "a test_decoding slot is reused as before");
        drop(&mut admin);
        admin.batch_execute(&format!("DROP TABLE {table}")).unwrap();
    }

    /// Live: `text_rows` on a real client returns the server's rows, text cells and NULLs; the slot and relation lookups read them.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_pg_catalog_rows_are_the_servers_text_cells() {
        let mut c = Client::connect(CONN, NoTls).unwrap();
        let slot = crate::object_name::unique_name("rivet_catrows_slot");
        let schema = crate::object_name::unique_name("rivet_catrows_s");
        let table = crate::object_name::unique_name("Rivet_Catrows_T");
        let cleanup = |c: &mut Client| {
            c.execute(
                "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1",
                &[&slot],
            )
            .unwrap();
            c.batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
                .unwrap();
        };
        cleanup(&mut c);
        c.execute(
            "SELECT pg_create_logical_replication_slot($1, 'test_decoding')",
            &[&slot],
        )
        .unwrap();
        c.batch_execute(&format!(
            "CREATE SCHEMA {schema}; CREATE TABLE {schema}.\"{table}\" (id int)"
        ))
        .unwrap();
        assert_eq!(
            c.text_rows("SELECT $1::text, NULL::text, 'b'::text", "abc")
                .unwrap(),
            vec![vec![Some("abc".to_string()), None, Some("b".to_string())]]
        );
        assert_eq!(
            c.text_rows("SELECT $1::text WHERE false", "abc").unwrap(),
            Vec::<Vec<Option<String>>>::new()
        );
        assert_eq!(
            c.text_rows(
                "SELECT x::text FROM generate_series(1, 3) x WHERE $1 = 'go'",
                "go"
            )
            .unwrap(),
            vec![
                vec![Some("1".to_string())],
                vec![Some("2".to_string())],
                vec![Some("3".to_string())]
            ]
        );
        assert_eq!(
            slot_plugin_on(&mut c, &slot).unwrap(),
            Some(SlotPlugin::TestDecoding)
        );
        cleanup(&mut c);
        assert_eq!(slot_plugin_on(&mut c, &slot).unwrap(), None);
    }

    /// One scratch database with `setup_statements` applied: the catalog tuples one session open over `public.t` reads, counted once every other backend has exited and flushed its statistics; the least of three opens, since a neighbour's DDL makes a session re-read its catalog and can only add; one measurement at a time on the server.
    fn session_open_catalog_tuples(
        tag: &str,
        setup_statements: &[String],
        configured: &[String],
    ) -> i64 {
        let mut admin = Client::connect(CONN, NoTls).unwrap();
        admin
            .batch_execute(
                "SELECT pg_advisory_lock(hashtext('rivet_test_session_open_catalog_tuples'))",
            )
            .unwrap();
        let db = crate::object_name::unique_name(&format!("rivet_pgd_scan_{tag}"));
        let slot = db.clone();
        admin
            .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
        admin
            .batch_execute(&format!("CREATE DATABASE {db}"))
            .unwrap();
        let conn = format!("{}/{db}", CONN.rsplit_once('/').unwrap().0);
        let mut setup = Client::connect(&conn, NoTls).unwrap();
        setup
            .batch_execute("CREATE TABLE public.t (id INT PRIMARY KEY, v TEXT)")
            .unwrap();
        for statement in setup_statements {
            setup.batch_execute(statement).unwrap();
        }
        drop(setup);
        let mut monitor = Client::connect(&conn, NoTls).unwrap();
        let type_catalog_tuples = |monitor: &mut Client| -> i64 {
            for _ in 0..100 {
                let backends: i64 = monitor
                    .query_one(
                        "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database()",
                        &[],
                    )
                    .unwrap()
                    .get(0);
                if backends == 1 {
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(100));
            }
            let mut last = -1;
            for _ in 0..40 {
                monitor
                    .batch_execute("SELECT pg_stat_clear_snapshot()")
                    .unwrap();
                let now: i64 = monitor
                    .query_one(
                        "SELECT COALESCE(sum(seq_tup_read + idx_tup_fetch), 0)::bigint FROM pg_stat_sys_tables WHERE relname IN ('pg_type', 'pg_attribute')",
                        &[],
                    )
                    .unwrap()
                    .get(0);
                if now == last {
                    return now;
                }
                last = now;
                std::thread::sleep(std::time::Duration::from_millis(400));
            }
            last
        };
        text_slot(&conn, &slot);
        let least = (0..3)
            .map(|_| {
                let before = type_catalog_tuples(&mut monitor);
                let open = PgChangeStream::open(
                    &conn,
                    &slot,
                    PriorRun::default(),
                    None,
                    crate::source::cdc::PeekBound::Sized(10),
                    DrainMode::Continuous,
                    configured,
                    None,
                    None,
                    None,
                );
                drop(open.unwrap());
                type_catalog_tuples(&mut monitor) - before
            })
            .min()
            .unwrap();
        drop(monitor);
        admin
            .execute("SELECT pg_drop_replication_slot($1)", &[&slot])
            .ok();
        admin
            .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
        least
    }

    /// Live: a session whose captured table holds no array reads no array catalog; the catalog tuples one open reads stay under the cost of the array scan alone.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_session_over_a_table_without_arrays_does_not_scan_the_type_catalog() {
        let delta = session_open_catalog_tuples("plain", &[], &["public.t".to_string()]);
        eprintln!("session open read {delta} catalog tuples");
        assert!(
            delta < SESSION_OPEN_TUPLE_CEILING,
            "one session open read {delta} catalog tuples, over {SESSION_OPEN_TUPLE_CEILING}: it read the type catalog wholesale"
        );
    }

    /// Live: a session over a database holding a thousand tables it does not capture reads no more of the type catalog than one over a database holding none.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_session_open_does_not_read_the_types_of_uncaptured_tables() {
        let thousand: Vec<String> = (0..4)
            .map(|q| {
                format!(
                    "DO $$ BEGIN FOR i IN {}..{} LOOP EXECUTE format('CREATE TABLE public.u%s (id int PRIMARY KEY, v text, a int[])', i); END LOOP; END $$",
                    q * 250 + 1,
                    (q + 1) * 250
                )
            })
            .collect();
        let delta = session_open_catalog_tuples("thousand", &thousand, &["public.t".to_string()]);
        eprintln!("session open over 1000 uncaptured tables read {delta} catalog tuples");
        assert!(
            delta < UNCAPTURED_SESSION_OPEN_TUPLE_CEILING,
            "one session open read {delta} catalog tuples, over {UNCAPTURED_SESSION_OPEN_TUPLE_CEILING}: its cost grows with the tables it does not capture"
        );
    }

    /// Live: a session that names no table, as the anchor's throwaway open is, reads no type of the thousand tables its database holds.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_session_naming_no_table_reads_no_types_at_its_open() {
        let thousand: Vec<String> = (0..4)
            .map(|q| {
                format!(
                    "DO $$ BEGIN FOR i IN {}..{} LOOP EXECUTE format('CREATE TABLE public.u%s (id int PRIMARY KEY, v text, a int[])', i); END LOOP; END $$",
                    q * 250 + 1,
                    (q + 1) * 250
                )
            })
            .collect();
        let delta = session_open_catalog_tuples("anchor", &thousand, &[]);
        eprintln!("anchor open over 1000 tables read {delta} catalog tuples");
        assert!(
            delta < UNCAPTURED_SESSION_OPEN_TUPLE_CEILING,
            "one session open read {delta} catalog tuples, over {UNCAPTURED_SESSION_OPEN_TUPLE_CEILING}: a session that names no table read the types of every table"
        );
    }

    /// Live: a session whose database holds a user type bearing a built-in name still reads the type catalog once, not once per decision.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_user_type_bearing_a_built_in_name_does_not_raise_the_cost_of_a_session_open() {
        let delta = session_open_catalog_tuples(
            "taken",
            &["CREATE DOMAIN public.inet AS text".to_string()],
            &["public.t".to_string()],
        );
        eprintln!("session open with a built-in name taken read {delta} catalog tuples");
        assert!(
            delta < TAKEN_SESSION_OPEN_TUPLE_CEILING,
            "one session open read {delta} catalog tuples, over {TAKEN_SESSION_OPEN_TUPLE_CEILING}: it read the type catalog more than once"
        );
    }

    /// Live: arrays met after the open, a column added mid-run included, decode as the whole-catalog map decodes them, for a named table and for every table.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_arrays_met_after_open_decode_as_the_whole_catalog_map_does() {
        arrays_met_after_open_match_the_whole_map(&["public.pgd_arr".to_string()], "named");
        arrays_met_after_open_match_the_whole_map(&[], "every");
    }

    /// Live: DDL that lands between a row's write and its read leaves its array columns delivered as the whole-catalog map delivers them, except a column retyped to a list, whose old value is delivered as that list.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_ddl_before_the_read_leaves_array_decoding_as_the_whole_catalog_map_does() {
        for (tag, ddl) in [
            ("drop", "ALTER TABLE pgd_vf DROP COLUMN ip"),
            (
                "retype",
                "ALTER TABLE pgd_vf ALTER COLUMN ip TYPE text[] USING ip::text[]",
            ),
            ("rename", "ALTER TABLE pgd_vf RENAME TO pgd_vf2"),
            ("droptable", "DROP TABLE pgd_vf"),
        ] {
            ddl_before_the_read_matches_the_whole_map(tag, ddl);
        }
    }

    /// One scratch database: a row written, `ddl` run, then the stream reads; every cell is compared with the whole-catalog map and the array cell with the source literal.
    fn ddl_before_the_read_matches_the_whole_map(tag: &str, ddl: &str) {
        let mut admin = Client::connect(CONN, NoTls).unwrap();
        let db = crate::object_name::unique_name(&format!("rivet_pgd_ddl_{tag}"));
        let slot = db.clone();
        admin
            .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
        admin
            .batch_execute(&format!("CREATE DATABASE {db}"))
            .unwrap();
        let conn = format!("{}/{db}", CONN.rsplit_once('/').unwrap().0);
        let mut c = Client::connect(&conn, NoTls).unwrap();
        c.batch_execute(
            "CREATE TABLE public.pgd_vf (id INT PRIMARY KEY, ip inet[], n int[], v text); \
             CREATE TABLE public.pgd_vf_other (id INT PRIMARY KEY, ip inet[])",
        )
        .unwrap();
        text_slot(&conn, &slot);
        let mut stream = PgChangeStream::open(
            &conn,
            &slot,
            PriorRun::default(),
            None,
            crate::source::cdc::PeekBound::Sized(10_000),
            DrainMode::Continuous,
            &[
                "public.pgd_vf".to_string(),
                "public.pgd_vf_other".to_string(),
            ],
            None,
            None,
            None,
        )
        .unwrap();
        let whole = whole_map(&mut c);
        c.batch_execute(&format!(
            "INSERT INTO pgd_vf VALUES (1, '{{10.0.0.1/32,::1}}', '{{1,2}}', 'x'); {ddl}; \
             INSERT INTO pgd_vf_other VALUES (2, '{{10.9.0.1}}')"
        ))
        .unwrap();
        let mut got = Vec::new();
        while let Some(ev) = stream.next_change() {
            let ev = ev.unwrap();
            if ev.table.starts_with("pgd_vf") {
                got.push((ev.image_names.clone(), ev.after.clone()));
            }
        }
        let want = changes_under(&mut c, &slot, &["pgd_vf", "pgd_vf_other"], &whole);
        drop(stream);
        drop(c);
        admin
            .execute("SELECT pg_drop_replication_slot($1)", &[&slot])
            .ok();
        admin
            .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
        assert_eq!(got.len(), 2, "{tag}: both inserts are delivered: {got:?}");
        let bytes = |s: &str| RivetValue::Bytes(s.as_bytes().to_vec());
        type Rows = [(Option<std::sync::Arc<[String]>>, Option<Vec<RivetValue>>)];
        fn ip_cell(rows: &mut Rows, row: usize) -> Option<&mut RivetValue> {
            let at = rows[row]
                .0
                .as_ref()
                .and_then(|n| n.iter().position(|n| n == "ip"))?;
            rows[row].1.as_mut().map(|a| &mut a[at])
        }
        let mut want = want;
        let kept_as_list = tag == "retype";
        if kept_as_list {
            let list = RivetValue::Array(vec![bytes("10.0.0.1/32"), bytes("::1/128")]);
            assert_eq!(
                ip_cell(&mut got, 0).cloned(),
                Some(list),
                "{tag}: the column now holds a list, so the value is one: {got:?}"
            );
            *ip_cell(&mut got, 0).unwrap() = RivetValue::Null;
            *ip_cell(&mut want, 0).unwrap() = RivetValue::Null;
        }
        assert_eq!(got, want, "{tag}");
        for (row, literal) in [(0, "{10.0.0.1,::1}"), (1, "{10.9.0.1}")] {
            if kept_as_list && row == 0 {
                continue;
            }
            assert_eq!(
                ip_cell(&mut got, row).cloned(),
                Some(bytes(literal)),
                "{tag}: row {row} carries the server's text of the array: {got:?}"
            );
        }
    }

    /// Every cast in a catalog statement the PostgreSQL source puts to the server names `pg_catalog`, so a user type of the same name first on the search path cannot take it.
    #[test]
    fn a_catalog_statement_casts_only_to_pg_catalog_types() {
        const BUILT_IN: &[&str] = &[
            "text",
            "oid",
            "bool",
            "regclass",
            "regnamespace",
            "regtype",
            "pg_lsn",
            "int2",
            "int4",
            "int8",
            "bigint",
            "smallint",
            "integer",
            "numeric",
            "name",
        ];
        fn rust_files(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    rust_files(&path, out);
                } else if path.extension().is_some_and(|e| e == "rs") {
                    out.push(path);
                }
            }
        }
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/source");
        let mut files = Vec::new();
        rust_files(&root.join("postgres"), &mut files);
        files.push(root.join("../../../rivet-source/src/source/cdc/mod.rs"));
        assert!(
            files.len() >= 8,
            "the scan reads the source tree: {files:?}"
        );
        let mut bare = Vec::new();
        for file in files {
            let text = std::fs::read_to_string(&file).unwrap();
            let production = text.split("#[cfg(test)]\nmod ").next().unwrap();
            for (n, line) in production.lines().enumerate() {
                if line.trim_start().starts_with("//") {
                    continue;
                }
                for ty in BUILT_IN {
                    let cast = format!("::{ty}");
                    for (at, _) in line.match_indices(&cast) {
                        let next = line[at + cast.len()..].chars().next();
                        if !next.is_some_and(|c| c.is_alphanumeric() || "_!(<".contains(c)) {
                            let name = file.strip_prefix(&root).unwrap().display();
                            bare.push(format!("{name}:{}: {}", n + 1, line.trim()));
                        }
                    }
                }
            }
        }
        assert_eq!(bare, Vec::<String>::new(), "casts not naming pg_catalog");
    }

    /// Live: a user type named like a built-in the catalog statements cast to, first on the search path, leaves the open and the read as they are.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_user_type_named_like_a_cast_target_leaves_the_open_and_the_read_unchanged() {
        for (tag, ddl) in [
            ("oid", "CREATE DOMAIN public.oid AS text"),
            ("bool", "CREATE TYPE public.bool AS ENUM ('a')"),
            ("text", "CREATE TYPE public.text AS ENUM ('a')"),
            (
                "regnamespace",
                "CREATE TYPE public.regnamespace AS ENUM ('a')",
            ),
        ] {
            a_shadowed_cast_target_leaves_the_open_and_the_read_unchanged(tag, ddl);
        }
    }

    /// One scratch database whose search path puts `public` first with `ddl` shadowing a cast target: the stream opens and delivers an inet[] row as the server's text.
    fn a_shadowed_cast_target_leaves_the_open_and_the_read_unchanged(tag: &str, ddl: &str) {
        let mut admin = Client::connect(CONN, NoTls).unwrap();
        let db = crate::object_name::unique_name(&format!("rivet_pgd_cast_{tag}"));
        let slot = db.clone();
        admin
            .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
        admin
            .batch_execute(&format!("CREATE DATABASE {db}"))
            .unwrap();
        let conn = format!("{}/{db}", CONN.rsplit_once('/').unwrap().0);
        let mut setup = Client::connect(&conn, NoTls).unwrap();
        setup
            .batch_execute("CREATE TABLE public.pgd_cast (id INT PRIMARY KEY, ip inet[], v text)")
            .unwrap();
        setup
            .batch_execute(&format!(
                "{ddl}; ALTER DATABASE {db} SET search_path = public, pg_catalog"
            ))
            .unwrap();
        drop(setup);
        text_slot(&conn, &slot);
        let opened = PgChangeStream::open(
            &conn,
            &slot,
            PriorRun::default(),
            None,
            crate::source::cdc::PeekBound::Sized(10_000),
            DrainMode::Continuous,
            &["public.pgd_cast".to_string()],
            None,
            None,
            None,
        );
        let mut c = Client::connect(&conn, NoTls).unwrap();
        let mut got = Vec::new();
        let outcome = match opened {
            Ok(mut stream) => {
                c.batch_execute("INSERT INTO public.pgd_cast VALUES (1, '{10.0.0.1}', 'x')")
                    .unwrap();
                while let Some(ev) = stream.next_change() {
                    match ev {
                        Ok(ev) => got.push((ev.image_names.clone(), ev.after.clone())),
                        Err(e) => panic!("{tag}: the read is refused: {e:#}"),
                    }
                }
                Ok(())
            }
            Err(e) => Err(format!("{e:#}")),
        };
        drop(c);
        admin
            .execute("SELECT pg_drop_replication_slot($1)", &[&slot])
            .ok();
        admin
            .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
        assert_eq!(outcome, Ok(()), "{tag}: the open is refused");
        assert_eq!(got.len(), 1, "{tag}: the insert is delivered: {got:?}");
        let (names, after) = &got[0];
        let at = names.as_ref().unwrap().iter().position(|n| n == "ip");
        assert_eq!(
            at.and_then(|i| after.as_ref().and_then(|a| a.get(i))),
            Some(&RivetValue::Bytes(b"{10.0.0.1}".to_vec())),
            "{tag}: the array cell is the server's text: {got:?}"
        );
    }

    /// One scratch database, one stream over `configured`, every array cell compared with the whole-catalog map's decoding.
    fn arrays_met_after_open_match_the_whole_map(configured: &[String], tag: &str) {
        let mut admin = Client::connect(CONN, NoTls).unwrap();
        let db = crate::object_name::unique_name(&format!("rivet_pgd_arr_{tag}"));
        let slot = db.clone();
        admin
            .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
        admin
            .batch_execute(&format!("CREATE DATABASE {db}"))
            .unwrap();
        let conn = format!("{}/{db}", CONN.rsplit_once('/').unwrap().0);
        let mut c = Client::connect(&conn, NoTls).unwrap();
        c.batch_execute(
            "CREATE TYPE pgd_mood AS ENUM ('a', 'b'); CREATE DOMAIN pgd_nets AS inet[]; \
             CREATE DOMAIN pgd_dom AS int; CREATE DOMAIN \"PgdMix\" AS inet; \
             CREATE TABLE public.pgd_arr (id INT PRIMARY KEY, ip inet[], n int[], m pgd_mood[], d pgd_nets, t text[], mac macaddr[], p point[], ad pgd_dom[], \"Mx\" \"PgdMix\"[], \"Dm\" \"PgdMix\")",
        )
        .unwrap();
        text_slot(&conn, &slot);
        let mut stream = PgChangeStream::open(
            &conn,
            &slot,
            PriorRun::default(),
            None,
            crate::source::cdc::PeekBound::Sized(10_000),
            DrainMode::Continuous,
            configured,
            None,
            None,
            None,
        )
        .unwrap();
        let whole = whole_map(&mut c);
        c.batch_execute(
            "INSERT INTO pgd_arr VALUES (1, '{10.0.0.1/32,::1}', '{1,2}', '{a,b}', '{192.168.0.0/16}', '{x,\"y z\"}', '{08:00:2b:01:02:03}', '{\"(1,2)\"}', '{7,8}', '{10.9.0.1}', '10.9.0.2'); \
             ALTER TABLE pgd_arr ADD COLUMN late cidr[]; \
             INSERT INTO pgd_arr (id, ip, late) VALUES (2, '{10.0.0.2}', '{10.1.0.0/16}')",
        )
        .unwrap();
        let mut got = Vec::new();
        while let Some(ev) = stream.next_change() {
            let ev = ev.unwrap();
            if ev.table == "pgd_arr" {
                got.push((ev.image_names.clone(), ev.after.clone()));
            }
        }
        let want = changes_under(&mut c, &slot, &["pgd_arr"], &whole);
        drop(stream);
        drop(c);
        admin
            .execute("SELECT pg_drop_replication_slot($1)", &[&slot])
            .ok();
        admin
            .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
        assert_eq!(got.len(), 2, "{tag}: both inserts are delivered");
        assert_eq!(got, want, "{tag}");
        assert_eq!(
            got[1].1.as_ref().and_then(|a| a.last()),
            Some(&RivetValue::Bytes(b"{10.1.0.0/16}".to_vec())),
            "{tag}: the column added mid-run carries the server's text: {got:?}"
        );
    }

    const COMP_TABLE: &str =
        "CREATE TYPE comp AS (a int, b text); CREATE TABLE t (id int primary key, c comp[]);";
    const SEARCH_PATH_TYPES: &str = "CREATE SCHEMA s1; CREATE SCHEMA s2; CREATE TYPE s1.ct AS ENUM ('a','b'); \
         CREATE TYPE s2.ct AS (a int, b text); CREATE TABLE public.t (id int primary key, x s1.ct[], y s2.ct[]);";

    /// One scratch database: `setup`, a stream open, the open-time whole map, `after`, then every change read and compared with that map.
    fn scenario_matches_the_open_map(
        tag: &str,
        db_set: &str,
        setup: &str,
        after: &str,
        map_after_the_ddl: bool,
    ) -> (Vec<DecodedImage>, Vec<DecodedImage>) {
        scenario_read(tag, db_set, setup, after, map_after_the_ddl, false)
    }

    /// One scratch database as above, with the stream that reads opened again after `after` when `reopen` is set.
    fn scenario_read(
        tag: &str,
        db_set: &str,
        setup: &str,
        after: &str,
        map_after_the_ddl: bool,
        reopen: bool,
    ) -> (Vec<DecodedImage>, Vec<DecodedImage>) {
        let mut admin = Client::connect(CONN, NoTls).unwrap();
        let db = crate::object_name::unique_name(&format!("rivet_pgd_sc_{tag}"));
        let slot = db.clone();
        admin
            .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
        admin
            .batch_execute(&format!("CREATE DATABASE {db}"))
            .unwrap();
        if !db_set.is_empty() {
            admin
                .batch_execute(&format!("ALTER DATABASE {db} SET {db_set}"))
                .unwrap();
        }
        let conn = format!("{}/{db}", CONN.rsplit_once('/').unwrap().0);
        let mut c = Client::connect(&conn, NoTls).unwrap();
        c.batch_execute(setup).unwrap();
        text_slot(&conn, &slot);
        let mut stream = PgChangeStream::open(
            &conn,
            &slot,
            PriorRun::default(),
            None,
            crate::source::cdc::PeekBound::Sized(10_000),
            DrainMode::Continuous,
            &["public.t".to_string()],
            None,
            None,
            None,
        )
        .unwrap();
        let mut oracle = Client::connect(&conn, NoTls).unwrap();
        let mut whole = whole_map(&mut oracle);
        c.batch_execute(after).unwrap();
        if map_after_the_ddl {
            whole = whole_map(&mut oracle);
        }
        if reopen {
            drop(stream);
            stream = PgChangeStream::open(
                &conn,
                &slot,
                PriorRun::default(),
                None,
                crate::source::cdc::PeekBound::Sized(10_000),
                DrainMode::Continuous,
                &["public.t".to_string()],
                None,
                None,
                None,
            )
            .unwrap();
        }
        let mut got = Vec::new();
        while let Some(ev) = stream.next_change() {
            let ev = ev.unwrap();
            if ev.table == "t" {
                got.push((ev.image_names.clone(), ev.after.clone()));
            }
        }
        let want = changes_under(&mut oracle, &slot, &["t"], &whole);
        drop(stream);
        drop(oracle);
        drop(c);
        admin
            .execute("SELECT pg_drop_replication_slot($1)", &[&slot])
            .ok();
        admin
            .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
        (got, want)
    }

    /// Live: DDL on a type after the open, on its name, its schema or the search_path, leaves array decoding as the map the open builds decodes it.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_ddl_on_a_type_after_the_open_leaves_array_decoding_as_the_open_map_does() {
        let scenarios: [(&str, &str, String, &str); 17] = [
            (
                "rename_composite",
                "",
                COMP_TABLE.to_string(),
                "INSERT INTO t VALUES (1, ARRAY[ROW(1,'x')::comp]); ALTER TYPE comp RENAME TO comp2; INSERT INTO t VALUES (2, ARRAY[ROW(2,'y')::comp2])",
            ),
            (
                "rename_then_recreate_as_enum",
                "",
                COMP_TABLE.to_string(),
                "INSERT INTO t VALUES (1, ARRAY[ROW(1,'x')::comp]); ALTER TYPE comp RENAME TO comp_old; CREATE TYPE comp AS ENUM ('a','b'); ALTER TABLE t ADD COLUMN e comp[]; INSERT INTO t (id, e) VALUES (2, '{a,b}')",
            ),
            (
                "rename_range",
                "",
                "CREATE TYPE fr AS RANGE (subtype = float8); CREATE TABLE t (id int primary key, c fr[]);".to_string(),
                "INSERT INTO t VALUES (1, ARRAY[fr(1.5, 2.5)]); ALTER TYPE fr RENAME TO fr2; INSERT INTO t VALUES (2, ARRAY[fr(3.5, 4.5)])",
            ),
            (
                "rename_domain_of_an_element",
                "",
                "CREATE DOMAIN posint AS int CHECK (VALUE > 0); CREATE TABLE t (id int primary key, c posint[]);".to_string(),
                "INSERT INTO t VALUES (1, '{1,2}'); ALTER DOMAIN posint RENAME TO posint2; INSERT INTO t VALUES (2, '{3,4}')",
            ),
            (
                "rename_domain_over_an_array",
                "",
                "CREATE DOMAIN nets AS inet[]; CREATE TABLE t (id int primary key, d nets);".to_string(),
                "INSERT INTO t VALUES (1, '{10.0.0.1/32}'); ALTER DOMAIN nets RENAME TO nets2; INSERT INTO t VALUES (2, '{10.0.0.2/32}')",
            ),
            (
                "rename_row_type_of_a_table",
                "",
                "CREATE TABLE rt (x int, y text); CREATE TABLE t (id int primary key, c rt[]);".to_string(),
                "INSERT INTO t VALUES (1, ARRAY[ROW(1,'x')::rt]); ALTER TABLE rt RENAME TO rt2; INSERT INTO t VALUES (2, ARRAY[ROW(2,'y')::rt2])",
            ),
            (
                "rename_schema",
                "",
                "CREATE SCHEMA s; CREATE TYPE s.comp AS (a int); CREATE TABLE t (id int primary key, c s.comp[]);".to_string(),
                "INSERT INTO t VALUES (1, ARRAY[ROW(1)::s.comp]); ALTER SCHEMA s RENAME TO s9; INSERT INTO t VALUES (2, ARRAY[ROW(2)::s9.comp])",
            ),
            (
                "set_schema",
                "",
                format!("CREATE SCHEMA s2; {COMP_TABLE}"),
                "INSERT INTO t VALUES (1, ARRAY[ROW(1,'x')::comp]); ALTER TYPE comp SET SCHEMA s2; INSERT INTO t VALUES (2, ARRAY[ROW(2,'y')::s2.comp])",
            ),
            (
                "search_path_same_name_types",
                "search_path = s1, s2, public",
                SEARCH_PATH_TYPES.to_string(),
                "INSERT INTO public.t VALUES (1, '{a,b}', ARRAY[ROW(1,'q')::s2.ct])",
            ),
            (
                "search_path_same_name_types_renamed",
                "search_path = s1, s2, public",
                SEARCH_PATH_TYPES.to_string(),
                "INSERT INTO public.t VALUES (1, '{a,b}', ARRAY[ROW(1,'q')::s2.ct]); ALTER TYPE s1.ct RENAME TO ct_e; INSERT INTO public.t VALUES (2, '{b,a}', ARRAY[ROW(2,'r')::s2.ct])",
            ),
            (
                "drop_type_cascade",
                "",
                COMP_TABLE.to_string(),
                "INSERT INTO t VALUES (1, ARRAY[ROW(1,'x')::comp]); DROP TYPE comp CASCADE; ALTER TABLE t ADD COLUMN v text; INSERT INTO t VALUES (2, 'z')",
            ),
            (
                "existing_domain_added_as_a_column",
                "",
                "CREATE DOMAIN dint AS int; CREATE DOMAIN dnets AS inet[]; CREATE TABLE t (id int primary key, v text);".to_string(),
                "ALTER TABLE t ADD COLUMN d dint, ADD COLUMN n dnets; INSERT INTO t VALUES (1, 'x', 7, '{10.0.0.1/32}')",
            ),
            (
                "enum_created_after_the_open",
                "",
                "CREATE TABLE t (id int primary key, v text);".to_string(),
                "CREATE TYPE mood AS ENUM ('a','b'); ALTER TABLE t ADD COLUMN m mood[]; INSERT INTO t VALUES (1, 'x', '{a,b}')",
            ),
            (
                "builtin_name_taken_before_the_open",
                "search_path = public, pg_catalog",
                "CREATE TYPE public.inet AS (a int); CREATE TABLE t (id int primary key, ip pg_catalog.inet[], q public.inet[]);".to_string(),
                "INSERT INTO t VALUES (1, '{10.0.0.1}', ARRAY[ROW(1)::public.inet])",
            ),
            (
                "builtin_name_taken_after_the_open",
                "search_path = public, pg_catalog",
                "CREATE TABLE t (id int primary key, ip pg_catalog.inet[]);".to_string(),
                "INSERT INTO t VALUES (1, '{10.0.0.1}'); CREATE TYPE public.inet AS (a int); INSERT INTO t VALUES (2, '{10.0.0.2}')",
            ),
            (
                "existing_composite_added_as_a_column",
                "",
                format!("{COMP_TABLE} CREATE TABLE u (id int primary key);"),
                "ALTER TABLE u ADD COLUMN c comp[]; INSERT INTO t VALUES (1, ARRAY[ROW(1,'x')::comp]); ALTER TYPE comp RENAME TO comp3; INSERT INTO t VALUES (2, ARRAY[ROW(2,'y')::comp3])",
            ),
            (
                "information_schema_in_search_path",
                "search_path = public, information_schema",
                "CREATE TABLE t (id int primary key, c information_schema.cardinal_number[], s information_schema.sql_identifier[]);".to_string(),
                "INSERT INTO t VALUES (1, '{1,2}', '{a,b}')",
            ),
        ];
        let mut diverged = Vec::new();
        for (tag, db_set, setup, after) in &scenarios {
            let (got, want) = scenario_matches_the_open_map(tag, db_set, setup, after, false);
            if got.is_empty() || got != want {
                diverged.push(format!("{tag}:\n  stream {got:?}\n  main   {want:?}"));
            }
        }
        assert_eq!(
            diverged,
            Vec::<String>::new(),
            "scenarios of {} decode differently from the open-time whole map",
            scenarios.len()
        );
    }

    /// Live: a change written under a domain its column has since left decodes through that domain's base for a session opened after the retype, as the whole map decodes it.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_change_written_under_a_domain_the_column_left_decodes_as_the_whole_map_does() {
        let scenarios = [
            ("dom_bytea", "bytea", "'\\x0102ff'", "'\\x03'"),
            ("dom_bool", "boolean", "true", "false"),
            (
                "dom_ts",
                "timestamp",
                "'2024-01-02 03:04:05.123456'",
                "'2025-01-01'",
            ),
            ("dom_date", "date", "'2024-01-02'", "'2025-01-01'"),
            (
                "dom_uuid",
                "uuid",
                "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'",
                "'b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a12'",
            ),
            ("dom_int", "integer", "7", "8"),
        ];
        let mut diverged = Vec::new();
        for (tag, base, first, second) in scenarios {
            let setup = format!(
                "CREATE DOMAIN d_x AS {base}; CREATE TABLE t (id int primary key, v d_x); ALTER TABLE t REPLICA IDENTITY FULL;"
            );
            let after = format!(
                "INSERT INTO t VALUES (1, {first}); ALTER TABLE t ALTER COLUMN v TYPE {base}; INSERT INTO t VALUES (2, {second})"
            );
            let (got, want) = scenario_read(tag, "", &setup, &after, false, true);
            if got.len() != 2 || got != want {
                diverged.push(format!("{tag}:\n  stream {got:?}\n  main   {want:?}"));
            }
            if tag == "dom_bytea" {
                assert_eq!(
                    got[0].1.as_ref().and_then(|a| a.last()),
                    Some(&RivetValue::Bytes(vec![1, 2, 255])),
                    "{got:?}"
                );
            }
        }
        assert_eq!(diverged, Vec::<String>::new());
    }

    /// Move the slot's catalog horizon past every domain the setup made, which another session's open transaction or slot may hold back.
    fn settle_the_horizon(c: &mut Client, slot: &str) {
        for _ in 0..100 {
            let settled: bool = c
                .query_one(
                    "SELECT coalesce(bool_and(age(t.xmin) > age(s.catalog_xmin)), true) \
                       FROM pg_type t, pg_replication_slots s \
                      WHERE t.oid >= 16384 AND s.slot_name = $1::pg_catalog.text::pg_catalog.name",
                    &[&slot],
                )
                .unwrap()
                .get(0);
            if settled {
                return;
            }
            c.batch_execute("SELECT txid_current(); CHECKPOINT")
                .unwrap();
            c.batch_execute(&format!(
                "SELECT pg_replication_slot_advance('{slot}', pg_current_wal_lsn())"
            ))
            .unwrap();
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        panic!("fixture: the slot's catalog horizon never passed the domains");
    }

    /// One scratch database: `setup`, a stream open, `after`, then a second stream that reads every change of `t` since.
    fn events_after(tag: &str, db_set: &str, setup: &str, after: &str) -> Vec<ChangeEvent> {
        let mut admin = Client::connect(CONN, NoTls).unwrap();
        let db = crate::object_name::unique_name(&format!("rivet_pgd_ev_{tag}"));
        let slot = db.clone();
        admin
            .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
        admin
            .batch_execute(&format!("CREATE DATABASE {db}"))
            .unwrap();
        if !db_set.is_empty() {
            admin
                .batch_execute(&format!("ALTER DATABASE {db} SET {db_set}"))
                .unwrap();
        }
        let conn = format!("{}/{db}", CONN.rsplit_once('/').unwrap().0);
        let mut c = Client::connect(&conn, NoTls).unwrap();
        c.batch_execute(setup).unwrap();
        text_slot(&conn, &slot);
        let open = || {
            PgChangeStream::open(
                &conn,
                &slot,
                PriorRun::default(),
                None,
                crate::source::cdc::PeekBound::Sized(10_000),
                DrainMode::Continuous,
                &["public.t".to_string()],
                None,
                None,
                None,
            )
            .unwrap()
        };
        drop(open());
        settle_the_horizon(&mut c, &slot);
        c.batch_execute(after).unwrap();
        let mut stream = open();
        let mut got = Vec::new();
        while let Some(ev) = stream.next_change() {
            let ev = ev.unwrap();
            if ev.table == "t" {
                got.push(ev);
            }
        }
        drop(stream);
        drop(c);
        admin
            .execute("SELECT pg_drop_replication_slot($1)", &[&slot])
            .ok();
        admin
            .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
        got
    }

    const RF: &str = "ALTER TABLE t REPLICA IDENTITY FULL";

    fn last_cell(ev: &ChangeEvent) -> RivetValue {
        ev.after.as_ref().and_then(|a| a.last()).cloned().unwrap()
    }

    fn text_list(items: &[&str]) -> RivetValue {
        RivetValue::Array(
            items
                .iter()
                .map(|i| RivetValue::Bytes(i.as_bytes().to_vec()))
                .collect(),
        )
    }

    /// Live: a value written under an array type its column has since left is read as the column holds it now: as the server converts it, a list when the column holds an array and the server's literal when it holds text.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_an_array_value_the_column_left_is_read_as_the_column_holds_it() {
        let scenarios: [(&str, String, &str, RivetValue); 12] = [
            (
                "dom_bytea_arr_to_bytea_arr",
                format!(
                    "CREATE DOMAIN d_bin AS bytea; CREATE TABLE t (id int PRIMARY KEY, b d_bin[]); {RF}"
                ),
                "INSERT INTO t VALUES (1, ARRAY['\\x0102ff'::d_bin]); ALTER TABLE t ALTER COLUMN b TYPE bytea[] USING b::bytea[]; INSERT INTO t VALUES (2, ARRAY['\\x03'::bytea])",
                RivetValue::Array(vec![RivetValue::Bytes(vec![1, 2, 255])]),
            ),
            (
                "dom_uuid_arr_to_uuid_arr",
                format!(
                    "CREATE DOMAIN d_u AS uuid; CREATE TABLE t (id int PRIMARY KEY, b d_u[]); {RF}"
                ),
                "INSERT INTO t VALUES (1, ARRAY['a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::d_u]); ALTER TABLE t ALTER COLUMN b TYPE uuid[] USING b::uuid[]; INSERT INTO t VALUES (2, ARRAY['b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a12'::uuid])",
                RivetValue::Array(vec![RivetValue::Bytes(vec![
                    0xa0, 0xee, 0xbc, 0x99, 0x9c, 0x0b, 0x4e, 0xf8, 0xbb, 0x6d, 0x6b, 0xb9, 0xbd,
                    0x38, 0x0a, 0x11,
                ])]),
            ),
            (
                "inet_arr_to_text_arr",
                format!("CREATE TABLE t (id int PRIMARY KEY, b inet[]); {RF}"),
                "INSERT INTO t VALUES (1, '{10.0.0.1,::1}'); ALTER TABLE t ALTER COLUMN b TYPE text[] USING b::text[]; INSERT INTO t VALUES (2, '{x}')",
                text_list(&["10.0.0.1/32", "::1/128"]),
            ),
            (
                "comp_arr_to_text_arr",
                format!(
                    "CREATE TYPE comp AS (a int, b text); CREATE TABLE t (id int PRIMARY KEY, b comp[]); {RF}"
                ),
                "INSERT INTO t VALUES (1, ARRAY[ROW(1,'x')::comp]); ALTER TABLE t ALTER COLUMN b TYPE text[] USING b::text[]; INSERT INTO t VALUES (2, '{z}')",
                text_list(&["(1,x)"]),
            ),
            (
                "inet_arr_to_text",
                format!("CREATE TABLE t (id int PRIMARY KEY, b inet[]); {RF}"),
                "INSERT INTO t VALUES (1, '{10.0.0.1,::1}'); ALTER TABLE t ALTER COLUMN b TYPE text USING b::text; INSERT INTO t VALUES (2, 'x')",
                RivetValue::Bytes(b"{10.0.0.1,::1}".to_vec()),
            ),
            (
                "comp_arr_to_text",
                format!(
                    "CREATE TYPE comp AS (a int, b text); CREATE TABLE t (id int PRIMARY KEY, b comp[]); {RF}"
                ),
                "INSERT INTO t VALUES (1, ARRAY[ROW(1,'x')::comp]); ALTER TABLE t ALTER COLUMN b TYPE text USING b::text; INSERT INTO t VALUES (2, 'z')",
                RivetValue::Bytes(b"{\"(1,x)\"}".to_vec()),
            ),
            (
                "numrange_arr_to_text",
                format!("CREATE TABLE t (id int PRIMARY KEY, b numrange[]); {RF}"),
                "INSERT INTO t VALUES (1, ARRAY[numrange(1,2)]); ALTER TABLE t ALTER COLUMN b TYPE text USING b::text; INSERT INTO t VALUES (2, 'x')",
                RivetValue::Bytes(b"{\"[1,2)\"}".to_vec()),
            ),
            (
                "dom_bytea_arr_to_text",
                format!(
                    "CREATE DOMAIN d_bin AS bytea; CREATE TABLE t (id int PRIMARY KEY, b d_bin[]); {RF}"
                ),
                "INSERT INTO t VALUES (1, ARRAY['\\x0102ff'::d_bin]); ALTER TABLE t ALTER COLUMN b TYPE text USING b::text; INSERT INTO t VALUES (2, 'x')",
                RivetValue::Bytes(b"{\"\\\\x0102ff\"}".to_vec()),
            ),
            (
                "inet_arr_to_cidr_arr",
                format!("CREATE TABLE t (id int PRIMARY KEY, b inet[]); {RF}"),
                "INSERT INTO t VALUES (1, '{10.0.0.1,::1}'); ALTER TABLE t ALTER COLUMN b TYPE cidr[] USING b::cidr[]; INSERT INTO t VALUES (2, '{10.0.0.0/8}')",
                RivetValue::Bytes(b"{10.0.0.1/32,::1/128}".to_vec()),
            ),
            (
                "macaddr_arr_to_macaddr8_arr",
                format!("CREATE TABLE t (id int PRIMARY KEY, b macaddr[]); {RF}"),
                "INSERT INTO t VALUES (1, '{08:00:2b:01:02:03}'); ALTER TABLE t ALTER COLUMN b TYPE macaddr8[] USING b::macaddr8[]; INSERT INTO t VALUES (2, '{08:00:2b:01:02:03:04:05}')",
                RivetValue::Bytes(b"{08:00:2b:ff:fe:01:02:03}".to_vec()),
            ),
            (
                "dom_arr_to_other_dom_arr",
                format!(
                    "CREATE DOMAIN d1 AS bytea; CREATE DOMAIN d2 AS bytea; CREATE TABLE t (id int PRIMARY KEY, b d1[]); {RF}"
                ),
                "INSERT INTO t VALUES (1, ARRAY['\\x0102ff'::d1]); ALTER TABLE t ALTER COLUMN b TYPE d2[] USING b::bytea[]::d2[]; INSERT INTO t VALUES (2, ARRAY['\\x03'::d2])",
                RivetValue::Bytes(b"{\"\\\\x0102ff\"}".to_vec()),
            ),
            (
                "dom_arr_to_text_dom_arr",
                format!(
                    "CREATE DOMAIN d1 AS bytea; CREATE DOMAIN dt AS text; CREATE TABLE t (id int PRIMARY KEY, b d1[]); {RF}"
                ),
                "INSERT INTO t VALUES (1, ARRAY['\\x0102ff'::d1]); ALTER TABLE t ALTER COLUMN b TYPE dt[] USING b::text[]::dt[]; INSERT INTO t VALUES (2, ARRAY['q'::dt])",
                RivetValue::Bytes(b"{\"\\\\x0102ff\"}".to_vec()),
            ),
        ];
        let mut diverged = Vec::new();
        for (tag, setup, after, want) in scenarios {
            let got = events_after(tag, "", &setup, after);
            let first = got.first().map(last_cell);
            if got.len() != 2
                || got.iter().any(|e| e.poison.is_some())
                || first.as_ref() != Some(&want)
            {
                diverged.push(format!(
                    "{tag}: want {want:?}, got {first:?} of {} events",
                    got.len()
                ));
            }
        }
        assert_eq!(diverged, Vec::<String>::new());
    }

    /// Live: a value written under a type no catalog type bears now is a refusal naming the column and the label, never the type's text read as another type's bytes; a NULL under it is delivered.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_value_under_a_type_the_catalog_no_longer_bears_is_refused_not_read_as_text() {
        let dom = format!(
            "CREATE DOMAIN d_bin AS bytea; CREATE TABLE t (id int PRIMARY KEY, b d_bin); {RF}"
        );
        let arr = format!(
            "CREATE DOMAIN d_bin AS bytea; CREATE TABLE t (id int PRIMARY KEY, b d_bin[]); {RF}"
        );
        let int_dom =
            format!("CREATE DOMAIN d_i AS int; CREATE TABLE t (id int PRIMARY KEY, b d_i); {RF}");
        let scenarios: [(&str, &String, &str, Option<&str>); 6] = [
            (
                "int_renamed",
                &int_dom,
                "INSERT INTO t VALUES (1, 7); ALTER DOMAIN d_i RENAME TO d_i2; INSERT INTO t VALUES (2, 8)",
                Some("b (type d_i)"),
            ),
            (
                "renamed",
                &dom,
                "INSERT INTO t VALUES (1, '\\x0102ff'); ALTER DOMAIN d_bin RENAME TO d_bin2; INSERT INTO t VALUES (2, '\\x03')",
                Some("b (type d_bin)"),
            ),
            (
                "moved",
                &dom,
                "CREATE SCHEMA s; INSERT INTO t VALUES (1, '\\x0102ff'); ALTER DOMAIN d_bin SET SCHEMA s; INSERT INTO t VALUES (2, '\\x03')",
                Some("b (type d_bin)"),
            ),
            (
                "dropped",
                &dom,
                "INSERT INTO t VALUES (1, '\\x0102ff'); ALTER TABLE t ALTER COLUMN b TYPE bytea; DROP DOMAIN d_bin; INSERT INTO t VALUES (2, '\\x03')",
                Some("b (type d_bin)"),
            ),
            (
                "array_dropped",
                &arr,
                "INSERT INTO t VALUES (1, ARRAY['\\x0102ff'::d_bin]); ALTER TABLE t ALTER COLUMN b TYPE bytea[] USING b::bytea[]; DROP DOMAIN d_bin; INSERT INTO t VALUES (2, ARRAY['\\x03'::bytea])",
                Some("b (type d_bin[])"),
            ),
            (
                "null",
                &dom,
                "INSERT INTO t VALUES (1, NULL); ALTER TABLE t ALTER COLUMN b TYPE bytea; DROP DOMAIN d_bin; INSERT INTO t VALUES (2, '\\x03')",
                None,
            ),
        ];
        let mut diverged = Vec::new();
        for (tag, setup, after, refused) in scenarios {
            let got = events_after(tag, "", setup, after);
            let first = got.first().map(|e| (e.poison.clone(), last_cell(e)));
            let ok = got.len() == 2
                && match (refused, &first) {
                    (Some(want), Some((Some(why), _))) => {
                        why.contains(want) && why.contains("public.t")
                    }
                    (None, Some((None, RivetValue::Null))) => true,
                    _ => false,
                };
            if !ok {
                diverged.push(format!(
                    "{tag}: want {refused:?}, got {first:?} of {} events",
                    got.len()
                ));
            }
            assert!(
                got[1].poison.is_none(),
                "{tag}: the row written after the change is delivered"
            );
        }
        assert_eq!(diverged, Vec::<String>::new());
    }

    /// Live: a value written under a domain name another domain now bears is the server's text under a text column and refused under any other, never read by the new domain; a real boolean column and a real bytea column are delivered as before.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_value_under_a_domain_name_another_domain_took_is_never_read_by_the_new_one() {
        let taken = |base: &str, value: &str, by: &str, retype: &str| -> (String, String) {
            (
                format!(
                    "CREATE DOMAIN d AS {base}; CREATE TABLE t (id int PRIMARY KEY, b d); {RF}"
                ),
                format!(
                    "INSERT INTO t VALUES (1, {value}); {retype}; ALTER DOMAIN d RENAME TO d_old; CREATE DOMAIN d AS {by}"
                ),
            )
        };
        let to_text = "ALTER TABLE t ALTER COLUMN b TYPE text";
        let date_as_time = || map_pg_value("date", "2024-01-02", true);
        let retyped = |base: &str, value: &str, to: &str| {
            let (setup, _) = taken(base, value, "", "");
            (
                setup,
                format!(
                    "INSERT INTO t VALUES (1, {value}); ALTER TABLE t ALTER COLUMN b TYPE {to}"
                ),
            )
        };
        let bytes = r"'\x0102ff'";
        let rename = "ALTER TABLE t RENAME COLUMN b TO c";
        let gone = |base: &str, value: &str, by: &str| taken(base, value, by, rename);
        let by_enum = |base: &str, value: &str| {
            let (setup, after) = taken(base, value, "", "");
            (
                setup,
                after.replace("CREATE DOMAIN d AS ", "CREATE TYPE d AS ENUM ('x')"),
            )
        };
        let listed = |base: &str, value: &str, by: &str| {
            let retype = format!("ALTER TABLE t ALTER COLUMN b TYPE {base}[]");
            let (setup, after) = taken(base, value, by, &retype);
            (setup.replace("b d)", "b d[])"), after)
        };
        let text = |t: &str| Some(RivetValue::Bytes(t.as_bytes().to_vec()));
        let scenarios = [
            (
                "date_bool",
                taken("date", "'2024-01-02'", "boolean", ""),
                None,
            ),
            ("int_bool", taken("int", "42", "boolean", ""), None),
            ("bytea_text", taken("bytea", bytes, "text", ""), None),
            (
                "int_bigint",
                taken("int", "42", "bigint", ""),
                Some(RivetValue::Int(42)),
            ),
            (
                "text_bool",
                taken("text", "'hello'", "boolean", ""),
                text("hello"),
            ),
            (
                "text_bytea",
                taken("text", "'hello'", "bytea", ""),
                text("hello"),
            ),
            ("text_int", taken("text", "'007'", "int", ""), text("007")),
            (
                "date_retyped",
                taken("date", "'2024-01-02'", "boolean", to_text),
                text("2024-01-02"),
            ),
            (
                "date_kept",
                retyped("date", "'2024-01-02'", "timestamp"),
                date_as_time(),
            ),
            (
                "text_kept",
                retyped("text", "'42'", "int USING b::int"),
                Some(RivetValue::Int(42)),
            ),
            ("bytea_enum", by_enum("bytea", bytes), None),
            (
                "bytea_list",
                listed("bytea", r"ARRAY['\x0102ff'::bytea]::d[]", "text"),
                None,
            ),
            (
                "text_list",
                listed("text", "'{007}'", "int"),
                Some(RivetValue::Array(vec![text("007").unwrap()])),
            ),
            ("text_gone", gone("text", "'007'", "int"), None),
            ("bytea_gone", gone("bytea", bytes, "text"), None),
            (
                "bytea_gone_kept",
                (
                    taken("bytea", "", "", "").0,
                    format!("INSERT INTO t VALUES (1, {bytes}); {rename}"),
                ),
                Some(RivetValue::Bytes(vec![1, 2, 255])),
            ),
        ];
        let mut diverged = Vec::new();
        for (tag, (setup, after), want) in &scenarios {
            let got = events_after(tag, "", setup, after);
            let first = got.first().map(|e| (e.poison.clone(), last_cell(e)));
            let ok = match (&first, want) {
                (Some((None, cell)), Some(want)) => cell == want,
                (Some((Some(why), RivetValue::Null)), None) => {
                    why.contains("public.t: column(s) [b (type d")
                        && why.contains("] hold a value written under a type name")
                        && why.contains("Re-baseline the stream in this order: first drop its slot (`SELECT pg_drop_replication_slot('")
                }
                _ => false,
            };
            if got.len() != 1 || !ok {
                diverged.push(format!("{tag}: got {first:?} of {} events", got.len()));
            }
        }
        assert_eq!(diverged, Vec::<String>::new());

        let real_bool = events_after(
            "bool_real",
            "",
            &format!("CREATE TABLE t (id int PRIMARY KEY, b boolean); {RF}"),
            "INSERT INTO t VALUES (1, true), (2, false), (3, NULL)",
        );
        let cells: Vec<_> = real_bool
            .iter()
            .map(|e| (e.poison.is_none(), last_cell(e)))
            .collect();
        assert_eq!(
            cells,
            vec![
                (true, RivetValue::Bool(true)),
                (true, RivetValue::Bool(false)),
                (true, RivetValue::Null)
            ]
        );
        let real_bytea = events_after(
            "bytea_real",
            "",
            &format!("CREATE TABLE t (id int PRIMARY KEY, b bytea); {RF}"),
            "INSERT INTO t VALUES (1, '\\x0102ff'), (2, '\\x'), (3, NULL)",
        );
        let cells: Vec<_> = real_bytea
            .iter()
            .map(|e| (e.poison.is_none(), last_cell(e)))
            .collect();
        assert_eq!(
            cells,
            vec![
                (true, RivetValue::Bytes(vec![1, 2, 255])),
                (true, RivetValue::Bytes(vec![])),
                (true, RivetValue::Null)
            ]
        );
    }

    /// Live: a value under a label no catalog type bears, whose column now holds text, is delivered as the server's text, as before.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_value_under_a_label_no_type_bears_is_delivered_as_text_under_a_text_column() {
        let scenarios: [(&str, String, &str, &str); 6] = [
            (
                "enum_dropped",
                format!(
                    "CREATE TYPE mood AS ENUM ('a','b'); CREATE TABLE t (id int PRIMARY KEY, b mood); {RF}"
                ),
                "INSERT INTO t VALUES (1, 'a'); ALTER TABLE t ALTER COLUMN b TYPE text; DROP TYPE mood; INSERT INTO t VALUES (2, 'z')",
                "a",
            ),
            (
                "enum_renamed",
                format!(
                    "CREATE TYPE mood AS ENUM ('a','b'); CREATE TABLE t (id int PRIMARY KEY, b mood); {RF}"
                ),
                "INSERT INTO t VALUES (1, 'a'); ALTER TYPE mood RENAME TO mood2; INSERT INTO t VALUES (2, 'b')",
                "a",
            ),
            (
                "comp_renamed",
                format!(
                    "CREATE TYPE comp AS (a int, b text); CREATE TABLE t (id int PRIMARY KEY, b comp); {RF}"
                ),
                "INSERT INTO t VALUES (1, ROW(1,'x')); ALTER TYPE comp RENAME TO comp2; INSERT INTO t VALUES (2, ROW(2,'y'))",
                "(1,x)",
            ),
            (
                "range_custom_dropped",
                format!(
                    "CREATE TYPE fr AS RANGE (subtype=float8); CREATE TABLE t (id int PRIMARY KEY, b fr); {RF}"
                ),
                "INSERT INTO t VALUES (1, '[1.5,2.5)'); ALTER TABLE t ALTER COLUMN b TYPE text USING b::text; DROP TYPE fr; INSERT INTO t VALUES (2, 'x')",
                "[1.5,2.5)",
            ),
            (
                "dom_over_arr_of_dom_dropped",
                format!(
                    "CREATE DOMAIN di AS int; CREATE DOMAIN dia AS di[]; CREATE TABLE t (id int PRIMARY KEY, b dia); {RF}"
                ),
                "INSERT INTO t VALUES (1, '{1,2}'); ALTER TABLE t ALTER COLUMN b TYPE text USING b::text; DROP DOMAIN dia; DROP DOMAIN di; INSERT INTO t VALUES (2, 'x')",
                "{1,2}",
            ),
            (
                "dom_text_dropped",
                format!(
                    "CREATE DOMAIN d_t AS text; CREATE TABLE t (id int PRIMARY KEY, b d_t); {RF}"
                ),
                "INSERT INTO t VALUES (1, 'abc'); ALTER TABLE t ALTER COLUMN b TYPE text; DROP DOMAIN d_t; INSERT INTO t VALUES (2, 'z')",
                "abc",
            ),
        ];
        let mut diverged = Vec::new();
        for (tag, setup, after, want) in scenarios {
            let got = events_after(tag, "", &setup, after);
            let first = got.first().map(last_cell);
            if got.len() != 2
                || got.iter().any(|e| e.poison.is_some())
                || first != Some(RivetValue::Bytes(want.as_bytes().to_vec()))
            {
                diverged.push(format!(
                    "{tag}: want {want:?}, got {first:?} of {} events",
                    got.len()
                ));
            }
        }
        assert_eq!(diverged, Vec::<String>::new());
    }

    /// Live: a list under a label no type bears, whose column now holds a list of text elements, is delivered element-wise as it was before the session read the catalog.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_list_under_a_label_no_type_bears_is_delivered_element_wise_under_a_text_list_column()
    {
        let mood = format!(
            "CREATE TYPE mood AS ENUM ('a','b','z'); CREATE TABLE t (id int PRIMARY KEY, m mood[]); {RF}"
        );
        let dom = format!(
            "CREATE DOMAIN d_t AS text; CREATE TABLE t (id int PRIMARY KEY, m d_t[]); {RF}"
        );
        let null = RivetValue::Null;
        let list = |xs: &[Option<&str>]| {
            RivetValue::Array(
                xs.iter()
                    .map(|x| {
                        x.map_or_else(
                            || null.clone(),
                            |v| RivetValue::Bytes(v.as_bytes().to_vec()),
                        )
                    })
                    .collect(),
            )
        };
        let scenarios: [(&str, &String, &str, RivetValue, RivetValue); 3] = [
            (
                "n_enum_arr_renamed",
                &mood,
                "INSERT INTO t VALUES (1, '{a,NULL,b}'); ALTER TYPE mood RENAME TO mood2; INSERT INTO t VALUES (2, '{b}')",
                list(&[Some("a"), None, Some("b")]),
                list(&[Some("b")]),
            ),
            (
                "n_enum_arr_dropped_textarr",
                &mood,
                "INSERT INTO t VALUES (1, '{a,b}'); ALTER TABLE t ALTER COLUMN m TYPE text[] USING m::text[]; DROP TYPE mood; INSERT INTO t VALUES (2, '{z}')",
                list(&[Some("a"), Some("b")]),
                list(&[Some("z")]),
            ),
            (
                "n_dom_text_arr_dropped_textarr",
                &dom,
                "INSERT INTO t VALUES (1, ARRAY['a','b']::d_t[]); ALTER TABLE t ALTER COLUMN m TYPE text[] USING m::text[]; DROP DOMAIN d_t; INSERT INTO t VALUES (2, ARRAY['z'])",
                list(&[Some("a"), Some("b")]),
                list(&[Some("z")]),
            ),
        ];
        let mut diverged = Vec::new();
        for (tag, setup, after, first, second) in scenarios {
            let got = events_after(tag, "", setup, after);
            let cells: Vec<_> = got.iter().map(last_cell).collect();
            if got.len() != 2
                || got.iter().any(|e| e.poison.is_some())
                || cells != [first.clone(), second.clone()]
            {
                diverged.push(format!(
                    "{tag}: want {first:?} then {second:?}, got {cells:?} of {} events",
                    got.len()
                ));
            }
        }
        assert_eq!(diverged, Vec::<String>::new());
    }

    /// Live: an array under a label no type bears, whose column now holds an array the server prints as text, is delivered as the server's text; a domain over a list column still refuses.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_an_array_under_a_label_no_type_bears_is_delivered_as_the_server_text_under_a_text_array_column()
     {
        let table = |dom: &str, base: &str, col: &str| {
            format!(
                "CREATE EXTENSION IF NOT EXISTS citext; CREATE DOMAIN {dom} AS {base}; CREATE TABLE t (id int PRIMARY KEY, m {col}); {RF}"
            )
        };
        let text_dom = table("d_t", "text", "d_t[]");
        let varchar_dom = table("d_v", "varchar(10)", "d_v[]");
        let int_dom = table("d_i", "int", "d_i[]");
        let citext_dom = table("dc", "citext", "dc[]");
        let list_dom = table("d_ta", "text[]", "d_ta");
        let bytea_dom = table("d_bin", "bytea", "d_bin[]");
        let scenarios: [(&str, &String, &str, Option<&[u8]>); 6] = [
            (
                "n_dom_text_arr_renamed",
                &text_dom,
                "INSERT INTO t VALUES (1, ARRAY['a',NULL,'b']::d_t[]); ALTER DOMAIN d_t RENAME TO d_t2; INSERT INTO t VALUES (2, ARRAY['z']::d_t2[])",
                Some(b"{a,NULL,b}"),
            ),
            (
                "n_dom_varchar_arr_renamed",
                &varchar_dom,
                "INSERT INTO t VALUES (1, ARRAY['ab',NULL,'c,d']::d_v[]); ALTER DOMAIN d_v RENAME TO d_v2; INSERT INTO t VALUES (2, ARRAY['z']::d_v2[])",
                Some(b"{ab,NULL,\"c,d\"}"),
            ),
            (
                "n_dom_int_arr_renamed",
                &int_dom,
                "INSERT INTO t VALUES (1, ARRAY[1,NULL,2]::d_i[]); ALTER DOMAIN d_i RENAME TO d_i2; INSERT INTO t VALUES (2, ARRAY[3]::d_i2[])",
                Some(b"{1,NULL,2}"),
            ),
            (
                "n_dom_citext_arr_dropped_citextarr",
                &citext_dom,
                "INSERT INTO t VALUES (1, ARRAY['Ab','x,y']::dc[]); ALTER TABLE t ALTER COLUMN m TYPE citext[] USING m::citext[]; DROP DOMAIN dc; INSERT INTO t VALUES (2, ARRAY['q']::citext[])",
                Some(b"{Ab,\"x,y\"}"),
            ),
            (
                "n_dom_bytea_arr_renamed",
                &bytea_dom,
                "INSERT INTO t VALUES (1, ARRAY['\\x0102ff'::d_bin]); ALTER DOMAIN d_bin RENAME TO d_bin2; INSERT INTO t VALUES (2, ARRAY['\\x03'::d_bin2])",
                Some(b"{\"\\\\x0102ff\"}"),
            ),
            (
                "vf_dom_over_textarr_renamed",
                &list_dom,
                "INSERT INTO t VALUES (1, ARRAY['a','b']::d_ta); ALTER DOMAIN d_ta RENAME TO d_ta2; INSERT INTO t VALUES (2, ARRAY['z']::d_ta2)",
                None,
            ),
        ];
        let mut diverged = Vec::new();
        for (tag, setup, after, want) in scenarios {
            let got = events_after(tag, "", setup, after);
            let first = got.first().map(|e| (e.poison.is_some(), last_cell(e)));
            let ok = got.len() == 2
                && match (want, &first) {
                    (Some(bytes), Some((false, cell))) => {
                        *cell == RivetValue::Bytes(bytes.to_vec())
                    }
                    (None, Some((refused, _))) => *refused,
                    _ => false,
                };
            if !ok {
                diverged.push(format!(
                    "{tag}: want {want:?}, got {first:?} of {} events",
                    got.len()
                ));
            }
        }
        assert_eq!(diverged, Vec::<String>::new());
    }

    /// Live: a bytea domain renamed or moved while a session is open decodes as the bytes it holds, by the name it bears now.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_domain_renamed_or_moved_under_an_open_session_decodes_by_the_name_it_bears_now() {
        let setup = format!(
            "CREATE DOMAIN d_bin AS bytea; CREATE TABLE t (id int PRIMARY KEY, b d_bin); {RF}"
        );
        for (tag, ddl) in [
            ("rename", "ALTER DOMAIN d_bin RENAME TO d_bin2"),
            ("move", "CREATE SCHEMA s; ALTER DOMAIN d_bin SET SCHEMA s"),
        ] {
            let after = format!(
                "INSERT INTO t VALUES (1, '\\x0102ff'); {ddl}; INSERT INTO t VALUES (2, '\\x03')"
            );
            let (got, _) = scenario_read(&format!("dom_{tag}"), "", &setup, &after, false, false);
            let cells: Vec<_> = got
                .iter()
                .map(|(_, a)| a.as_ref().and_then(|a| a.last()).cloned())
                .collect();
            assert_eq!(
                cells,
                [
                    Some(RivetValue::Bytes(vec![1, 2, 255])),
                    Some(RivetValue::Bytes(vec![3]))
                ],
                "{tag}"
            );
        }
    }

    /// Live: a user domain that shadows a built-in name through the search_path resolves as the domain, and the built-in it hides as the built-in.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_domain_shadowing_a_built_in_name_is_resolved_by_what_the_server_prints() {
        let got = events_after(
            "shadow_text",
            "search_path = public, pg_catalog",
            &format!(
                "CREATE DOMAIN public.text AS bytea; CREATE TABLE t (id int PRIMARY KEY, b public.text); {RF}"
            ),
            "INSERT INTO t VALUES (1, '\\x0102ff'); ALTER TABLE t ALTER COLUMN b TYPE bytea; INSERT INTO t VALUES (2, '\\x03')",
        );
        assert_eq!(got.len(), 2);
        assert!(got.iter().all(|e| e.poison.is_none()));
        assert_eq!(last_cell(&got[0]), RivetValue::Bytes(vec![1, 2, 255]));
        assert_eq!(last_cell(&got[1]), RivetValue::Bytes(vec![3]));
    }

    /// Live: a label read by name resolves to the type that bears it with the types it decodes through, decided or not, and to nothing for a missing type.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_label_is_resolved_by_name_to_the_type_that_bears_it() {
        let mut admin = Client::connect(CONN, NoTls).unwrap();
        let db = crate::object_name::unique_name("rivet_pgd_named");
        admin
            .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
        admin
            .batch_execute(&format!("CREATE DATABASE {db}"))
            .unwrap();
        let conn = format!("{}/{db}", CONN.rsplit_once('/').unwrap().0);
        let mut c = Client::connect(&conn, NoTls).unwrap();
        c.batch_execute("CREATE DOMAIN d_bin AS bytea; CREATE DOMAIN d_chain AS d_bin")
            .unwrap();
        let labels = |l: &[&str]| l.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let got =
            read_named_types(&mut c, &labels(&["d_chain", "inet[]", "gone", "integer"])).unwrap();
        let mut seen: Vec<(String, Option<String>)> =
            got.into_iter().map(|t| (t.label, t.base)).collect();
        seen.sort();
        assert_eq!(
            seen,
            [
                ("bytea".to_string(), None),
                ("d_bin".to_string(), Some("bytea".to_string())),
                ("d_chain".to_string(), Some("d_bin".to_string())),
                ("inet".to_string(), None),
                ("inet[]".to_string(), None),
                ("integer".to_string(), None),
            ]
        );
        drop(c);
        admin
            .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
    }

    /// Live: a composite type created after the open and used by a column added to a captured table decodes as the catalog holds it: the server's text, as batch delivers it.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_type_created_after_the_open_decodes_as_the_catalog_holds_it() {
        let (got, want) = scenario_matches_the_open_map(
            "created_after_open",
            "",
            "CREATE TABLE t (id int primary key, v text);",
            "CREATE TYPE cm AS (a int); ALTER TABLE t ADD COLUMN m cm[]; INSERT INTO t VALUES (1, 'x', ARRAY[ROW(1)::cm])",
            true,
        );
        assert_eq!(got, want);
        let literal = RivetValue::Bytes(b"{(1)}".to_vec());
        assert_eq!(got[0].1.as_ref().and_then(|a| a.last()), Some(&literal));
    }

    /// The transactions a database has counted once no session is in it and the count stands still.
    fn settled_transactions(admin: &mut Client, db: &str) -> i64 {
        for _ in 0..100 {
            let backends: i64 = admin
                .query_one(
                    "SELECT count(*) FROM pg_stat_activity WHERE datname = $1",
                    &[&db],
                )
                .unwrap()
                .get(0);
            if backends == 0 {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        let mut last = -1;
        for _ in 0..40 {
            admin
                .batch_execute("SELECT pg_stat_clear_snapshot()")
                .unwrap();
            let now: i64 = admin
                .query_one(
                    "SELECT (xact_commit + xact_rollback)::bigint FROM pg_stat_database WHERE datname = $1",
                    &[&db],
                )
                .unwrap()
                .get(0);
            if now == last {
                return now;
            }
            last = now;
            std::thread::sleep(std::time::Duration::from_millis(700));
        }
        last
    }

    /// The transactions one drain of `4 * rows` changes takes in four batches of `mode`, where `after` ran since the write.
    fn transactions_of_a_drain(tag: &str, mode: DrainMode, after: &str, rows: usize) -> i64 {
        let mut admin = Client::connect(CONN, NoTls).unwrap();
        let db = crate::object_name::unique_name(&format!("rivet_pgd_rd_{tag}"));
        admin
            .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
        admin
            .batch_execute(&format!("CREATE DATABASE {db}"))
            .unwrap();
        let conn = format!("{}/{db}", CONN.rsplit_once('/').unwrap().0);
        let open = |mode| {
            PgChangeStream::open(
                &conn,
                &db,
                PriorRun::default(),
                None,
                crate::source::cdc::PeekBound::Sized(1),
                mode,
                &["public.t".to_string()],
                None,
                None,
                None,
            )
            .unwrap()
        };
        let mut c = Client::connect(&conn, NoTls).unwrap();
        c.batch_execute("CREATE DOMAIN d AS date; CREATE TABLE t (id int PRIMARY KEY, b d)")
            .unwrap();
        text_slot(&conn, &db);
        settle_the_horizon(&mut c, &db);
        for batch in 0..4 {
            c.batch_execute(&format!(
                "INSERT INTO t SELECT {batch} * {rows} + g, '2024-01-02' FROM generate_series(1, {rows}) g"
            ))
            .unwrap();
        }
        c.batch_execute(after).unwrap();
        drop(c);
        let before = settled_transactions(&mut admin, &db);
        let mut stream = open(mode);
        let mut events = 0;
        while let Some(ev) = stream.next_change() {
            let ev = ev.unwrap();
            assert_eq!(
                (ev.poison.clone(), last_cell(&ev)),
                (None, map_pg_value("date", "2024-01-02", true).unwrap()),
                "{tag}"
            );
            events += 1;
            if ev.committed {
                stream.ack(&ev.position).unwrap();
            }
        }
        drop(stream);
        let txs = settled_transactions(&mut admin, &db) - before;
        admin
            .execute("SELECT pg_drop_replication_slot($1)", &[&db])
            .ok();
        admin
            .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
        assert_eq!(events, 4 * rows, "{tag}");
        txs
    }

    /// Live: the statements a drain sends do not grow with its rows; a type name in doubt adds two for each batch that holds it, and no more.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_the_catalog_reads_of_a_drain_do_not_grow_with_its_rows() {
        let retyped = |to: &str| format!("ALTER TABLE t ALTER COLUMN b TYPE {to}");
        let of = |tag: &str, mode: fn() -> DrainMode, after: &str| {
            let (few, many) = std::thread::scope(|s| {
                let runs = [20, 20, 1000, 1000]
                    .map(|rows| s.spawn(move || transactions_of_a_drain(tag, mode(), after, rows)));
                let [a, b, c, d] = runs.map(|run| run.join().unwrap());
                (a.min(b), c.min(d))
            });
            eprintln!("{tag}: 80 changes in {few} transactions, 4000 in {many}");
            assert!(
                (many - few).abs() <= STRAY_TRANSACTIONS,
                "{tag}: 80 changes took {few} transactions and 4000 took {many}: a read is sent for each row"
            );
            few
        };
        of("unbounded", || DrainMode::Continuous, &retyped("date"));
        let agreed = of("agreed", || DrainMode::BoundedAtOpen, &retyped("date"));
        let doubt = of("doubt", || DrainMode::BoundedAtOpen, &retyped("timestamp"));
        assert!(
            (doubt - agreed - 2 * 4).abs() <= STRAY_TRANSACTIONS,
            "a name in doubt in each of 4 batches: {doubt} transactions against {agreed}, not two more per batch"
        );
    }

    /// The transactions an autovacuum visit may add to a database's count.
    const STRAY_TRANSACTIONS: i64 = 3;

    /// Live: in both readers, a value written while an unbounded drain runs, under a name another type took meanwhile, is read by the type that wrote it.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_type_that_changes_while_an_unbounded_drain_runs_is_read_as_it_is_now() {
        for text in [true, false] {
            let mut admin = Client::connect(CONN, NoTls).unwrap();
            let db = crate::object_name::unique_name("rivet_pgd_follow");
            admin
                .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
                .unwrap();
            admin
                .batch_execute(&format!("CREATE DATABASE {db}"))
                .unwrap();
            let conn = format!("{}/{db}", CONN.rsplit_once('/').unwrap().0);
            let mut c = Client::connect(&conn, NoTls).unwrap();
            c.batch_execute("CREATE DOMAIN d AS int; CREATE TABLE t (id int PRIMARY KEY, b d)")
                .unwrap();
            if text {
                text_slot(&conn, &db);
            }
            let mut stream = PgChangeStream::open(
                &conn,
                &db,
                PriorRun::default(),
                None,
                crate::source::cdc::PeekBound::Sized(1),
                DrainMode::Continuous,
                &["public.t".to_string()],
                None,
                None,
                None,
            )
            .unwrap();
            c.batch_execute("INSERT INTO t VALUES (1, 42)").unwrap();
            let first = stream.next_change().unwrap().unwrap();
            stream.ack(&first.position).unwrap();
            c.batch_execute(
                "ALTER TABLE t ALTER COLUMN b TYPE int; DROP DOMAIN d; CREATE DOMAIN d AS text; \
             ALTER TABLE t ALTER COLUMN b TYPE d; INSERT INTO t VALUES (2, '007')",
            )
            .unwrap();
            let second = stream.next_change().unwrap().unwrap();
            drop(stream);
            drop(c);
            admin
                .execute("SELECT pg_drop_replication_slot($1)", &[&db])
                .ok();
            admin
                .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
                .unwrap();
            assert_eq!(
                [&first, &second].map(|e| (e.poison.clone(), last_cell(e))),
                [
                    (None, RivetValue::Int(42)),
                    (None, RivetValue::Bytes(b"007".to_vec()))
                ],
                "text reader: {text}"
            );
        }
    }

    /// Live: a session that opens and then reads 300 rows carrying the label of a composite type renamed after the open and 300 carrying the label of one dropped after it commits a handful of transactions, counted once every backend of the database has exited and flushed its statistics.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_label_the_catalog_does_not_hold_is_asked_once_per_session() {
        let mut admin = Client::connect(CONN, NoTls).unwrap();
        let db = crate::object_name::unique_name("rivet_pgd_neg");
        let slot = db.clone();
        admin
            .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
        admin
            .batch_execute(&format!("CREATE DATABASE {db}"))
            .unwrap();
        let conn = format!("{}/{db}", CONN.rsplit_once('/').unwrap().0);
        let mut setup = Client::connect(&conn, NoTls).unwrap();
        setup.batch_execute(COMP_TABLE).unwrap();
        drop(setup);
        text_slot(&conn, &slot);
        let before = settled_transactions(&mut admin, &db);
        let mut stream = PgChangeStream::open(
            &conn,
            &slot,
            PriorRun::default(),
            None,
            crate::source::cdc::PeekBound::Sized(10_000),
            DrainMode::Continuous,
            &["public.t".to_string()],
            None,
            None,
            None,
        )
        .unwrap();
        let mut c = Client::connect(&conn, NoTls).unwrap();
        c.batch_execute(
            "ALTER TYPE comp RENAME TO comp2; \
             INSERT INTO t SELECT g, ARRAY[ROW(g,'x')::comp2] FROM generate_series(1,300) g; \
             CREATE TYPE comp3 AS (a int, b text); ALTER TABLE t ADD COLUMN d comp3[]; \
             INSERT INTO t (id, d) SELECT 1000 + g, ARRAY[ROW(g,'y')::comp3] FROM generate_series(1,300) g; \
             ALTER TABLE t DROP COLUMN d; DROP TYPE comp3; \
             ALTER TABLE t ADD COLUMN v text; INSERT INTO t (id, v) VALUES (2000, 'z')",
        )
        .unwrap();
        let mut events = 0;
        while let Some(ev) = stream.next_change() {
            ev.unwrap();
            events += 1;
        }
        drop(stream);
        drop(c);
        let txs = settled_transactions(&mut admin, &db) - before;
        admin
            .execute("SELECT pg_drop_replication_slot($1)", &[&slot])
            .ok();
        admin
            .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
        eprintln!("{events} events read in {txs} transactions");
        assert_eq!(events, 601);
        assert!(
            txs < LABEL_LOOKUP_TRANSACTION_CEILING,
            "601 events read in {txs} transactions, over {LABEL_LOOKUP_TRANSACTION_CEILING}: a label the catalog does not hold is asked again for each row"
        );
    }

    /// Live: a session under a role with no USAGE on the schema of a changed table's array type delivers the captured table's rows as the whole-catalog map does, where the slot also holds a change of that schema.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_role_without_usage_on_a_schema_reads_past_its_array_labels() {
        let mut admin = Client::connect(CONN, NoTls).unwrap();
        let db = crate::object_name::unique_name("rivet_pgd_role");
        let role = crate::object_name::unique_name("rvt_pgd");
        let slot = db.clone();
        admin
            .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
        admin
            .batch_execute(&format!("DROP ROLE IF EXISTS {role}"))
            .unwrap();
        admin
            .batch_execute(&format!("CREATE DATABASE {db}"))
            .unwrap();
        admin
            .batch_execute(&format!(
                "CREATE ROLE {role} LOGIN REPLICATION PASSWORD 'pw'"
            ))
            .unwrap();
        let base = CONN.rsplit_once('/').unwrap().0;
        let conn = format!("{base}/{db}");
        let role_conn = format!(
            "{}/{db}",
            base.replacen("rivet:rivet@", &format!("{role}:pw@"), 1)
        );
        let mut c = Client::connect(&conn, NoTls).unwrap();
        c.batch_execute(&format!(
            "CREATE SCHEMA secret; CREATE TYPE secret.mood AS ENUM ('a', 'b'); \
             CREATE TABLE secret.s (id INT PRIMARY KEY, m secret.mood[]); \
             CREATE TABLE public.pgd_role_t (id INT PRIMARY KEY, ip inet[], v TEXT); \
             GRANT SELECT ON public.pgd_role_t TO {role}"
        ))
        .unwrap();
        text_slot(&conn, &slot);
        let opened = PgChangeStream::open(
            &role_conn,
            &slot,
            PriorRun::default(),
            None,
            crate::source::cdc::PeekBound::Sized(10_000),
            DrainMode::Continuous,
            &["public.pgd_role_t".to_string()],
            None,
            None,
            None,
        );
        let mut got = Vec::new();
        let mut failures = Vec::new();
        let mut whole = None;
        if let Ok(mut stream) = opened {
            whole = Some(whole_map(&mut c));
            c.batch_execute(
                "INSERT INTO secret.s VALUES (1, '{a,b}'); \
                 INSERT INTO public.pgd_role_t VALUES (1, '{10.0.0.1}', 'x')",
            )
            .unwrap();
            while let Some(ev) = stream.next_change() {
                match ev {
                    Ok(ev) if ev.table == "pgd_role_t" => {
                        got.push((ev.image_names.clone(), ev.after.clone()));
                    }
                    Ok(_) => {}
                    Err(e) => {
                        failures.push(format!("{e:#}"));
                        break;
                    }
                }
            }
        } else if let Err(e) = opened {
            failures.push(format!("open: {e:#}"));
        }
        let want = whole.map(|w| changes_under(&mut c, &slot, &["pgd_role_t"], &w));
        drop(c);
        admin
            .execute("SELECT pg_drop_replication_slot($1)", &[&slot])
            .ok();
        admin
            .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
        admin
            .batch_execute(&format!("DROP ROLE IF EXISTS {role}"))
            .unwrap();
        assert_eq!(failures, Vec::<String>::new(), "the stream stopped");
        assert_eq!(Some(&got), want.as_ref());
        assert_eq!(got.len(), 1, "{got:?}");
        let (names, after) = &got[0];
        let at = names.as_ref().unwrap().iter().position(|n| n == "ip");
        assert_eq!(
            at.and_then(|i| after.as_ref().and_then(|a| a.get(i))),
            Some(&RivetValue::Bytes(b"{10.0.0.1}".to_vec())),
            "{got:?}"
        );
    }

    type DecodedImage = (Option<std::sync::Arc<[String]>>, Option<Vec<RivetValue>>);

    /// The whole-catalog map: every domain and every array type of the server as it is now.
    fn whole_map(c: &mut Client) -> Domains {
        let mut k = TypeKnowledge::default();
        let rows: Vec<ReachedType> = c
            .query(
                "SELECT format_type(t.oid, NULL), CASE WHEN t.typtype = 'd' THEN format_type(t.typbasetype, NULL) END, t.oid, \
                        CASE WHEN t.typcategory = 'A' AND t.typelem <> 0 THEN e.typtype::text END \
                   FROM pg_type t LEFT JOIN pg_type e ON e.oid = t.typelem \
                  WHERE t.typtype = 'd' OR (t.typcategory = 'A' AND t.typelem <> 0)",
                &[],
            )
            .unwrap()
            .iter()
            .map(|r| ReachedType {
                label: r.get(0),
                base: r.get(1),
                oid: r.get(2),
                elem_typtype: r.get(3),
            })
            .collect();
        absorb_types(&mut k.domains, &mut k.known, &mut k.decided, rows);
        k.domains
    }

    /// Every change the slot holds, decoded by `whole`, cut to `tables`.
    fn changes_under(
        c: &mut Client,
        slot: &str,
        tables: &[&str],
        whole: &Domains,
    ) -> Vec<DecodedImage> {
        let rows = c
            .query(
                "SELECT lsn::text, data FROM pg_logical_slot_peek_changes($1, NULL, NULL)",
                &[&slot],
            )
            .unwrap();
        let mut want = Vec::new();
        for r in &rows {
            let (lsn, data): (String, String) = (r.get(0), r.get(1));
            if let Some(ev) = parse_test_decoding(&lsn, &data, whole).unwrap()
                && tables.contains(&ev.table.as_str())
            {
                want.push((ev.image_names.clone(), ev.after.clone()));
            }
        }
        want
    }

    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn streams_insert_update_delete() {
        let mut admin = Client::connect(CONN, NoTls).unwrap();
        admin
            .execute(
                "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1",
                &[&SLOT],
            )
            .unwrap();

        let mut s = PgChangeStream::open(
            CONN,
            SLOT,
            PriorRun::default(),
            None,
            crate::source::cdc::PeekBound::Sized(10_000),
            DrainMode::Continuous,
            &[],
            None,
            None,
            None,
        )
        .unwrap();
        admin
            .batch_execute(
                "DROP TABLE IF EXISTS cdc_unit; CREATE TABLE cdc_unit (id INT PRIMARY KEY, v INT)",
            )
            .unwrap();
        admin
            .batch_execute(
                "INSERT INTO cdc_unit VALUES (1, 10); \
                 UPDATE cdc_unit SET v = 20 WHERE id = 1; \
                 DELETE FROM cdc_unit WHERE id = 1",
            )
            .unwrap();

        let mut ops = Vec::new();
        while let Some(ev) = s.next_change() {
            let ev = ev.unwrap();
            if ev.table == "cdc_unit" {
                ops.push(ev.op);
            }
        }

        admin
            .execute("SELECT pg_drop_replication_slot($1)", &[&SLOT])
            .ok();

        assert_eq!(
            ops,
            vec![ChangeOp::Insert, ChangeOp::Update, ChangeOp::Delete],
            "logical slot must decode INSERT, UPDATE, DELETE in commit order"
        );
    }

    /// The class: `test_decoding` prints identifiers through `quote_ident`, rivet consumed them raw, every downstream compare is byte-exact, and the config validator refuses `"`.
    #[test]
    fn quoted_identifiers_are_unquoted_so_routing_can_match_them() {
        let ev = parse_test_decoding(
            "0/1",
            "table app.\"order\": INSERT: id[integer]:1",
            &Domains::new(),
        )
        .expect("parses")
        .expect("an event");
        assert_eq!(ev.schema, "app", "schema must be usable as a plain name");
        assert_eq!(
            ev.table, "order",
            "the table name must be the IDENTIFIER, not its quoted rendering — a byte-exact \
             router cannot match `\"order\"`, and no config string can spell it either"
        );

        let ev = parse_test_decoding(
            "0/2",
            "table public.\"User\": INSERT: id[integer]:7",
            &Domains::new(),
        )
        .expect("parses")
        .expect("an event");
        assert_eq!((ev.schema.as_str(), ev.table.as_str()), ("public", "User"));
    }

    /// A dot INSIDE a quoted part is not a qualifier separator.
    #[test]
    fn a_dot_inside_a_quoted_identifier_is_not_a_qualifier_split() {
        let ev = parse_test_decoding(
            "0/3",
            "table \"my.schema\".t: INSERT: id[integer]:1",
            &Domains::new(),
        )
        .expect("parses")
        .expect("an event");
        assert_eq!((ev.schema.as_str(), ev.table.as_str()), ("my.schema", "t"));
    }

    /// PostgreSQL doubles an embedded quote inside a quoted identifier.
    #[test]
    fn a_doubled_quote_inside_an_identifier_collapses_to_one() {
        assert_eq!(td_line::unquote_ident("\"a\"\"b\""), "a\"b");
        assert_eq!(td_line::unquote_ident("plain"), "plain");
        assert_eq!(td_line::unquote_ident("\"\""), "");
    }

    /// The COLUMN twin.
    #[test]
    fn a_quoted_column_name_is_unquoted_so_a_key_only_delete_maps_by_name() {
        let ev = parse_test_decoding(
            "0/4",
            "table app.t: DELETE: \"userId\"[integer]:7",
            &Domains::new(),
        )
        .expect("parses")
        .expect("an event");
        assert_eq!(
            ev.image_names.as_deref(),
            Some(&["userId".to_string()][..]),
            "the key column must carry its identifier, not its quoted rendering"
        );
    }

    /// The byte walk's ESCAPE branch, which the direct `unquote_ident` cases cannot reach.
    #[test]
    fn the_qualifier_walk_treats_a_doubled_quote_as_an_escape_not_a_terminator() {
        let cases: &[(&str, &str, &str)] = &[
            ("\"a\"\"b\".t", "a\"b", "t"),
            ("app.\"c\"\"d\"", "app", "c\"d"),
            ("\"a\"\".b\".t", "a\".b", "t"),
            ("\"x\"\"\".t", "x\"", "t"),
            ("\"order\"", "", "order"),
        ];
        for (input, schema, table) in cases {
            let ev = parse_test_decoding(
                "0/9",
                &format!("table {input}: INSERT: id[integer]:1"),
                &Domains::new(),
            )
            .expect("parses")
            .expect("an event");
            assert_eq!(
                (ev.schema.as_str(), ev.table.as_str()),
                (*schema, *table),
                "qualifier `{input}` split wrongly — a mis-split yields identifiers that \
                 never existed, and the router then drops every event for the table"
            );
        }
    }
}

#[cfg(test)]
mod spill_tests {
    use super::*;

    /// The wire-row codec round-trips text that would break any delimiter.
    #[test]
    fn a_wire_row_round_trips_through_the_spill_frame() {
        let cases: &[(&str, &str)] = &[
            ("0/16B2E00", "table public.t: INSERT: id[integer]:1"),
            (
                "0/16B2E00",
                "table public.t: INSERT: v[text]:'line1\nline2\tand\u{0}more'",
            ),
            ("0/1", "table public.t: INSERT: v[text]:'Ω≈ç√∫˜µ 日本語'"),
            ("0/1", ""),
        ];
        for (lsn, data) in cases {
            let back = decode_wire_row(&encode_wire_row(lsn, data)).expect("decode");
            assert_eq!(
                (back.0.as_str(), back.1.as_str()),
                (*lsn, *data),
                "the frame must be transparent to the payload"
            );
        }
    }

    /// A frame that does not hold what it declares is an ERROR, never a partial row.
    #[test]
    fn a_malformed_spill_frame_is_refused() {
        assert!(
            decode_wire_row(b"\x00\x00").is_err(),
            "too short to hold a length at all"
        );
        assert!(
            decode_wire_row(&[0, 0, 0, 99, b'a', b'b']).is_err(),
            "declares a 99-byte lsn in a 6-byte record"
        );
    }

    /// A transaction split between memory and disk carries EXACTLY ONE `committed`, on its true last row.
    #[test]
    fn a_split_transaction_closes_on_its_true_last_row() {
        use crate::source::cdc::TxnFramer;
        const N: usize = 5;
        let commit = Position::new(json!({ "lsn": "0/DEAD" }));
        let row = |i: usize| {
            let mut ev = parse_test_decoding(
                "0/1",
                &format!("table public.t: INSERT: id[integer]:{i}"),
                &Domains::new(),
            )
            .expect("parse")
            .expect("an event");
            ev.committed = true;
            ev
        };
        for head_len in 0..=N {
            let tail_len = N - head_len;
            let mut whole: Vec<ChangeEvent> = (0..head_len).map(row).collect();
            TxnFramer::close_head_of_group(&mut whole, &commit, tail_len);
            for i in 0..tail_len {
                let mut ev = row(i);
                TxnFramer::close_tail_event(&mut ev, &commit, i, tail_len);
                whole.push(ev);
            }
            assert_eq!(whole.len(), N);
            let flags: Vec<bool> = whole.iter().map(|e| e.committed).collect();
            assert_eq!(
                flags.iter().filter(|f| **f).count(),
                1,
                "head={head_len} tail={tail_len}: exactly one row closes the \
                 transaction, got {flags:?}"
            );
            assert!(
                whole.last().expect("N > 0").committed,
                "head={head_len} tail={tail_len}: the LAST row is the one that \
                 closes it — a flag anywhere else lets the sink ack mid-transaction"
            );
            assert!(
                whole.iter().all(|e| e.position == commit),
                "head={head_len} tail={tail_len}: every row of a transaction carries \
                 its COMMIT position, spilled or not"
            );
        }
    }
}

#[cfg(test)]
mod slot_creation_warning_tests {
    use crate::source::postgres::cdc;
    use crate::source::postgres::cdc::slot_created_warning;

    /// A created slot means capture starts at the CURRENT WAL position, so anything written earlier is unreachable.
    #[test]
    fn the_created_slot_warning_names_the_loss_and_the_remedy() {
        assert_eq!(
            slot_created_warning("rivet_orders"),
            "pg cdc: creating replication slot 'rivet_orders' — capture starts at the CURRENT \
             WAL position, so changes written before now are NOT captured. On a first run this \
             is expected. If this slot existed before, it was dropped or invalidated and the \
             changes since then are not in this stream. Re-baseline the stream in one run: \
             delete the checkpoint file if there is one; move every file out of the export's \
             destination (for a `tables:` export, every table's directory under it): the parts \
             there still hold rows the source may no longer have, and each table's \
             snapshot/_SUCCESS marker goes with them; delete the export's `cdc_snapshot` rows \
             (one per table) from the state DB; give the export `cdc.initial: snapshot` if it \
             has none; and if a warehouse load consumes this stream, truncate its \
             `<table>__changes` table before the next load. That run anchors FIRST and re-reads \
             every table after, so nothing falls between the two. A separate `mode: full` export \
             does not re-baseline the stream. Set `cdc.checkpoint:` to turn this case into a \
             hard error instead of a warning."
        );
    }

    /// The anchor step (`initial: snapshot` / `backfill:`) can find both kinds of evidence; the refusal names both.
    #[test]
    fn the_missing_slot_refusal_names_the_checkpoint_and_the_snapshot_when_both_were_found() {
        let both = cdc::PriorRun {
            checkpoint: true,
            snapshot: true,
        };
        assert_eq!(
            cdc::pg_slot_missing_refusal("rivet_orders", both),
            format!(
                "pg cdc: slot 'rivet_orders' is missing but the checkpoint file holds a position from \
             a prior run and this export's snapshot is on record (the state DB's \
             `cdc_snapshot` row or the destination's snapshot/_SUCCESS marker) — the slot was \
             dropped or invalidated, and the changes since then are no longer in the log. {}",
                crate::source::cdc::checkpoint_identity::RECOVER
            )
        );
    }

    /// Every (slot exists × checkpoint × snapshot) cell: reuse, create on no evidence, refuse naming what was found.
    #[test]
    fn slot_action_reuses_creates_or_refuses_by_existence_and_evidence() {
        use crate::source::postgres::cdc::{PriorRun, SlotAction, slot_action};
        let prior = |checkpoint, snapshot| PriorRun {
            checkpoint,
            snapshot,
        };
        for (c, n) in [(false, false), (true, false), (false, true), (true, true)] {
            assert_eq!(slot_action("s", true, prior(c, n)), SlotAction::Reuse);
        }
        assert_eq!(
            slot_action("s", false, prior(false, false)),
            SlotAction::Create,
            "no prior-run evidence is a first run: the slot is created"
        );
        for (c, n, lead) in [
            (
                true,
                false,
                "pg cdc: slot 's' is missing but the checkpoint file holds a position from a prior run — ",
            ),
            (
                false,
                true,
                "pg cdc: slot 's' is missing but this export's snapshot is on record (the state DB's `cdc_snapshot` row or the destination's snapshot/_SUCCESS marker) — ",
            ),
            (
                true,
                true,
                "pg cdc: slot 's' is missing but the checkpoint file holds a position from a prior run and this export's snapshot is on record",
            ),
        ] {
            match slot_action("s", false, prior(c, n)) {
                SlotAction::Refuse(why) => assert!(why.starts_with(lead), "({c}, {n}): {why}"),
                other @ (SlotAction::Reuse | SlotAction::Create) => {
                    panic!("({c}, {n}) must refuse, got {other:?}")
                }
            }
        }
    }

    /// Each replica identity and primary key maps to the old image PostgreSQL logs for it.
    #[test]
    fn old_image_follows_the_replica_identity_and_the_key() {
        use crate::source::postgres::cdc::{NoOldKey::*, OldImage::*, old_image};
        for (ident, pk, index, want) in [
            ("f", Some(false), false, WholeRow),
            ("f", None, false, WholeRow),
            ("i", Some(true), true, IndexColumns),
            ("i", Some(true), false, NoKey(DroppedIdentityIndex)),
            ("n", Some(true), false, NoKey(IdentityNothing)),
            ("d", Some(true), false, PrimaryKey),
            ("d", Some(false), false, NoKey(DeferrableKey)),
            ("d", None, false, NoKey(NoPrimaryKey)),
        ] {
            assert_eq!(old_image(ident, pk, index), want, "{ident} {pk:?} {index}");
        }
    }

    /// Each no-old-image warning names the table, the cause, what is lost, and a remedy.
    #[test]
    fn the_no_old_key_warnings_name_the_table_the_cause_and_the_remedy() {
        use crate::source::postgres::cdc::{NoOldKey::*, no_old_key_warning};
        let lost = "so an UPDATE carries no old values and a DELETE carries no columns at all: a \
                    DELETE retracts nothing downstream, and an UPDATE that changes the key leaves \
                    the old key live.";
        assert_eq!(
            no_old_key_warning("s.t1", DeferrableKey),
            format!(
                "table s.t1 has a DEFERRABLE primary key, which PostgreSQL does not use as the \
                 replica identity, {lost} Run `ALTER TABLE s.t1 REPLICA IDENTITY FULL;` (the key \
                 stays deferrable), or `ALTER TABLE s.t1 REPLICA IDENTITY USING INDEX <index>;` on \
                 a non-deferrable unique index of the key columns (that index checks uniqueness \
                 row by row, so it rejects a statement such as `SET id = id + 1`)"
            )
        );
        assert_eq!(
            no_old_key_warning("s.t1", IdentityNothing),
            format!(
                "table s.t1 has REPLICA IDENTITY NOTHING, {lost} Run `ALTER TABLE s.t1 REPLICA \
                 IDENTITY FULL;`, or `ALTER TABLE s.t1 REPLICA IDENTITY DEFAULT;` if it has a \
                 primary key"
            )
        );
        assert_eq!(
            no_old_key_warning("s.t1", DroppedIdentityIndex),
            format!(
                "table s.t1 has REPLICA IDENTITY USING INDEX on an index that no longer exists, \
                 which PostgreSQL treats as NOTHING, {lost} Run `ALTER TABLE s.t1 REPLICA \
                 IDENTITY FULL;`, or `ALTER TABLE s.t1 REPLICA IDENTITY USING INDEX <index>;` on \
                 an existing unique index of NOT NULL columns"
            )
        );
        assert_eq!(
            no_old_key_warning("s.t1", NoPrimaryKey),
            format!(
                "table s.t1 has no primary key and REPLICA IDENTITY DEFAULT, {lost} Run `ALTER \
                 TABLE s.t1 REPLICA IDENTITY FULL;`, or give it a primary key"
            )
        );
    }

    /// #161: the delete-image verdict names only the tables whose DELETE carries just a key.
    #[test]
    fn row_image_verdict_both_directions() {
        use crate::source::cdc::RowImage;
        use crate::source::postgres::cdc::{NoOldKey, OldImage, row_image_verdict};
        assert!(matches!(row_image_verdict(&[]), RowImage::Whole));
        let whole_or_none = [
            ("a.full".to_string(), OldImage::WholeRow),
            (
                "a.none".to_string(),
                OldImage::NoKey(NoOldKey::IdentityNothing),
            ),
        ];
        assert!(matches!(row_image_verdict(&whole_or_none), RowImage::Whole));
        let mut images = whole_or_none.to_vec();
        images.push(("public.orders".into(), OldImage::PrimaryKey));
        images.push(("public.items".into(), OldImage::IndexColumns));
        match row_image_verdict(&images) {
            RowImage::KeyOnlyDeletes { why } => assert_eq!(
                why,
                "2 of the captured table(s) put only a key in a DELETE, while INSERT and UPDATE \
                 keep their whole new-row image: public.orders (its primary key), public.items \
                 (its replica identity index's columns; an UPDATE that changes a key column \
                 outside that index stays one update). If the before-image matters, run \
                 `ALTER TABLE public.orders REPLICA IDENTITY FULL; ALTER TABLE public.items \
                 REPLICA IDENTITY FULL;`"
            ),
            other @ (RowImage::Whole | RowImage::Partial { .. }) => {
                panic!("a key-only identity must warn, got {other:?}")
            }
        }
    }
}

#[cfg(test)]
mod foreign_advance_tests {
    use crate::source::postgres::cdc::slot_advanced_by_another;

    /// A checkpoint an older release wrote (no `confirmed_first`) behind its slot is adopted once and rewritten.
    #[test]
    fn an_older_releases_checkpoint_behind_its_slot_is_adopted_once_then_the_guard_is_strict() {
        use crate::source::cdc::Position;
        use crate::source::postgres::cdc::{
            CONFIRMED_FIRST, OpenVerdict, adopted, confirmed_first, open_verdict,
        };
        use serde_json::json;
        let old = Position::new(json!({ "lsn": "0/16B3000" }));
        assert_eq!(
            open_verdict("s", &old, "0/16B3000", Some("0/16B3780")),
            OpenVerdict::Adopt("0/16B3780".to_string())
        );
        assert_eq!(
            open_verdict("s", &old, "0/16B3000", Some("0/16B3000")),
            OpenVerdict::Mark
        );
        let rewritten = adopted(&old, "0/16B3780");
        assert_eq!(rewritten.json()["lsn"], "0/16B3780");
        assert_eq!(rewritten.json()[CONFIRMED_FIRST], true);
        assert_eq!(
            open_verdict("s", &rewritten, "0/16B3780", Some("0/16B3780")),
            OpenVerdict::Keep
        );
        for _ in 0..2 {
            assert!(matches!(
                open_verdict("s", &rewritten, "0/16B3780", Some("0/16B4000")),
                OpenVerdict::Refuse(why) if why.contains("another reader consumed")
            ));
        }
        let written_here = confirmed_first(&Position::new(json!({ "lsn": "0/1" })));
        assert!(matches!(
            open_verdict("s", &written_here, "0/1", Some("0/2")),
            OpenVerdict::Refuse(_)
        ));
    }

    #[test]
    fn a_slot_confirmed_past_the_checkpoint_is_refused_and_one_at_or_before_it_reads() {
        let why = slot_advanced_by_another("s", "0/16B3740", Some("0/16B3780")).expect("past");
        assert!(
            why.contains("another reader consumed") && why.contains("0/16B3780"),
            "{why}"
        );
        assert!(slot_advanced_by_another("s", "0/16B3740", Some("0/16B3740")).is_none());
        assert!(slot_advanced_by_another("s", "1/0", Some("0/FFFFFFFF")).is_none());
        assert!(slot_advanced_by_another("s", "0/10", None).is_none());
        assert!(slot_advanced_by_another("s", "junk", Some("0/20")).is_none());
    }
}

#[cfg(test)]
mod engine_interface_tests {
    use crate::source::postgres::cdc;
    use crate::source::postgres::column_grants;

    use crate::source::cdc::*;
    use crate::source::postgres::cdc::PG_CDC_HINT;

    /// The setup hint names its docs section and serves the refusal of an unreadable log.
    #[test]
    fn the_setup_hint_names_a_docs_section_that_exists() {
        assert_setup_hint(PG_CDC_HINT);
    }

    #[test]
    fn each_read_before_the_first_write_names_the_refused_port() {
        let (url, tables) = ("postgresql://u:p@127.0.0.1:1/db", ["s.t".to_string()]);
        for asked in [
            cdc::PgChangeStream::refuse_unmet_prerequisites(
                url,
                None,
                &tables,
                DrainMode::Continuous,
                false,
            ),
            column_grants::resolve_grants(url, None, &tables, &Default::default()).map(drop),
        ] {
            assert_names_refused_port(asked, PG_CDC_HINT);
        }
    }

    /// A first run whose server gives no answer is not one the server would accept.
    #[test]
    fn a_first_slot_nobody_answers_for_is_not_accepted() {
        let at = crate::source::postgres::pgoutput_stream::SlotRef::from("s");
        let asked = cdc::refuse_an_unpublished_table("postgresql://u:p@127.0.0.1:1/db", None, at);
        assert!(asked.is_err(), "no server has answered");
    }

    /// The publication of a slot in use is asked about only for tables it has to carry.
    #[test]
    fn a_publication_is_asked_about_only_for_captured_tables() {
        use crate::connect::postgres::wire_recorder::{Answer, Script, answering_server};
        use postgres::types::Type;
        let text = |s: &str| Some(s.as_bytes().to_vec());
        for tables in [vec![], vec!["t".to_string()]] {
            let mut columns = vec![Type::TEXT.oid(); 5];
            columns.push(Type::BOOL.oid());
            let relation = ["t", "public", "t", "r", "p"].map(text);
            let (url, _queries) = answering_server(Answer::Scripted(vec![
                Script {
                    statement: "SELECT plugin::pg_catalog.text FROM pg_replication_slots",
                    params: vec![Type::NAME.oid()],
                    columns: vec![Type::TEXT.oid()],
                    rows: vec![vec![text("pgoutput")]],
                },
                Script {
                    statement: "AS on_search_path",
                    params: vec![Type::TEXT_ARRAY.oid(); 2],
                    columns,
                    rows: vec![relation.into_iter().chain([Some(vec![1])]).collect()],
                },
            ]));
            let at = crate::source::postgres::pgoutput_stream::SlotRef {
                tables: &tables,
                ..crate::source::postgres::pgoutput_stream::SlotRef::from("s")
            };
            let asked = cdc::refuse_an_unpublished_table(&url, None, at);
            assert_eq!(asked.is_err(), !tables.is_empty(), "{tables:?}: {asked:?}");
        }
    }

    #[test]
    fn pg_cdc_open_names_the_refused_port() {
        let open = cdc::PgChangeStream::open(
            "postgresql://u:p@127.0.0.1:1/db",
            "s",
            PriorRun::default(),
            None,
            PeekBound::Unbounded,
            DrainMode::Continuous,
            &[],
            None,
            None,
            None,
        );
        assert_names_refused_port(open.map(drop), PG_CDC_HINT);
    }
}
