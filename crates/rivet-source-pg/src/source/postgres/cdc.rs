//! PostgreSQL CDC adapter — logical replication slot → canonical [`cdc::ChangeEvent`].

pub(crate) mod cell;
pub(crate) mod checkpoint;
pub(crate) mod decode;
pub(crate) mod label;
pub(crate) mod old_image;
pub(in crate::source::postgres) mod peek;
pub(crate) mod routing;
pub(crate) mod slot;
pub(crate) mod spill;
pub(crate) mod types;
pub(crate) mod window;

use crate::config::TlsConfig;
use crate::config::dial::postgres::{POSTGRES, Pg};
use crate::connect::postgres::read_pinned_text;
use crate::error::Result;
use crate::source::cdc::tx_buffer::{Committed, SpooledTail, TxBuffer};
use crate::source::cdc::{
    ChangeEvent, ChangeStream, DrainMode, Position, PriorRun, ReadableColumns,
};
use crate::source::engine_interface::{KeptSlotPosition, SourceLink};
use crate::source::postgres::cdc::checkpoint::{
    Confirmed, confirmed_first, is_malformed_lsn, resumed_slot, settle_the_checkpoint,
    settle_the_position,
};
use crate::source::postgres::cdc::decode::decode_line;
use crate::source::postgres::cdc::label::{
    names_in_doubt, read_by_settled_columns, read_written_names, written_as, written_label,
};
use crate::source::postgres::cdc::old_image::{
    OldImage, no_old_key_warning, old_image, row_image_verdict,
};
use crate::source::postgres::cdc::peek::{Peek, Step, take_rows};
use crate::source::postgres::cdc::routing::{
    Probe, RoutingVerdict, classify_routing, is_a_foreign_twin, refuse_grants_moved_since_resolved,
    relations_of, routes, search_path_schemas, table_probe_refusal, truncate_refusal_message,
    truncate_targets, unmet_labels,
};
use crate::source::postgres::cdc::slot::{CatalogRows, slot_created_warning};
use crate::source::postgres::cdc::spill::{
    decode_wire_row, encode_wire_row, wire_budget, wire_text,
};
use crate::source::postgres::cdc::types::{
    Domains, TypeKnowledge, absorb_types, current_columns_wanted, load_domains, read_column_types,
    read_named_types, read_reached_types, read_untouched_base, settle_types, unreached_labels,
};
use crate::source::postgres::cdc::window::{
    TxDisposition, Window, is_barrier_line, is_standalone_message, later_lsn, opening_window,
    owed_after_ack, owed_after_yield, parse_lsn, past_the_bound, tx_disposition,
};
use crate::source::postgres::pgoutput::Assembler;
use crate::source::postgres::pgoutput_stream::{
    SlotRef, Wire, connect_watched, foreign_twin_test, keep_columns, wire_of,
};
use crate::source::postgres::table_names::TableNames;
use crate::source::postgres::td_line::split_qualified_ident;
use crate::source::postgres::wire_types::RawCell;
use crate::source::postgres::{
    column_grants, pgoutput_stream, retyped_text, slot_retention, td_line,
};
use postgres::Client;
use postgres::types::Type;
use serde_json::json;
use std::collections::{HashMap, HashSet};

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
        head: crate::source::cdc::PORTION,
    };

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
    pub(super) spill_dir: Option<std::path::PathBuf>,
    /// The peek of a text slot in hand, and its transaction still open.
    peek: Option<(Peek<String>, TxBuffer)>,
    /// The committed changes still being handed out.
    pub(super) held: Committed,
    /// A TRUNCATE of a captured table, seen but NOT yet raised.
    truncated: Option<String>,
}

/// The slot a stream reads and how much of it one batch takes.
pub(super) struct SlotReads {
    pub(super) name: String,
    /// The export's checkpoint file, kept at the slot's position before every advance rivet makes.
    checkpoint: Option<std::path::PathBuf>,
    /// The state's record of that position, written before every advance too.
    position: Option<KeptSlotPosition>,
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
                Ok(named) => resolved.push((
                    cfg.as_str(),
                    seeded!(
                        "cdc-table-name-read-as-written",
                        None,
                        named.elected.clone()
                    ),
                )),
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
                    if seeded!("cdc-table-not-checked-at-open", false, true) {
                        crate::rivet_bail!(
                            crate::error::codes::SOURCE_CDC_TABLE_UNRESOLVED,
                            "{why}"
                        )
                    }
                }
            }
        }
        unresolved.map_or(Ok(found), Err)
    }

    /// The open's refusals, asked before any slot or snapshot part is written.
    pub(crate) fn refuse_unmet_prerequisites(
        source: SourceLink<'_>,
        configured_tables: &[String],
        mode: DrainMode,
        columns_from_grants: bool,
    ) -> Result<()> {
        let probe = if columns_from_grants {
            Probe::Readable(None)
        } else {
            Probe::Whole
        };
        crate::source::postgres::PostgresSource::asked(source, |client| {
            let mut names = TableNames::quiet_of(client, configured_tables);
            Self::refuse_unmet_prerequisites_on(client, configured_tables, mode, &mut names, probe)
        })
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

    /// This stream with every advance of its slot recorded in `position` first.
    pub(crate) fn recording_in(mut self, position: Option<KeptSlotPosition>) -> Self {
        self.slot.position = position;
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
        kept: impl Into<Confirmed<'a>>,
        readable: Option<std::sync::Arc<HashMap<String, ReadableColumns>>>,
    ) -> Result<Self> {
        let kept: Confirmed<'a> = kept.into();
        let checkpoint = kept.checkpoint;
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
        let resumed = resumed_slot(&mut client, at, prior, kept)?;
        if let Some(found) = &resumed {
            settle_the_checkpoint(slot, found.confirmed.as_deref(), checkpoint)?;
        }
        let created = resumed.is_none();
        let plugin = match &resumed {
            Some(found) => found.plugin.clone(),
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
        settle_the_position(&mut client, slot, resumed.as_ref(), kept.position)?;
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
                position: None,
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
            peek: None,
            held: Committed::default(),
            truncated: None,
        })
    }

    /// The next batch of the slot's text lines, read without consuming them.
    fn peek_text(&mut self) -> Result<(Peek<String>, TxBuffer)> {
        self.cells.written = None;
        self.cells.asked.clear();
        self.cells.types.domains.proven.clear();
        self.cells.retyped.next_batch();
        self.forget_user_types();
        self.window.moved = false;
        let (slot, dir) = (&self.slot, self.spill_dir.clone());
        let rows = read_pinned_text(&mut self.client, |c| {
            let params: [&(dyn postgres::types::ToSql + Sync); 2] = [&slot.name, &slot.batch_limit];
            let rows = c.query_raw(
                "SELECT lsn::pg_catalog.text, data FROM pg_logical_slot_peek_changes($1, NULL, $2)",
                params,
            )?;
            take_rows(rows, dir, |r| r.get::<_, RawCell<'_>>(1).0)
        })
        .pg()??;
        self.refuse_grants_moved()?;
        Ok((
            Peek::of(rows, self.slot.batch_limit, self.window.frontier),
            TxBuffer::new(&TX_TERMS, self.spill_dir.clone()),
        ))
    }

    /// Take committed changes into `held`, a portion of **one bounded peek** at a time and **without consuming it** (`pg_logical_slot_peek_changes(slot, NULL, batch_limit)`).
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
        let (mut peek, mut tx) = match self.peek.take() {
            Some(held) => held,
            None => self.peek_text()?,
        };
        while !peek.is_over() {
            if peek.portion.is_empty() {
                let rows = peek.next_rows(|_, data| wire_text(data))?;
                peek.refill(rows)?;
            }
            while let Some((lsn, data)) = peek.portion.pop_front() {
                match self.take_line(&mut peek, &mut tx, lsn, &data)? {
                    Step::Next => {}
                    Step::HandOut => break,
                    Step::Stop => return Ok(()),
                }
            }
            if !self.held.is_empty() && !peek.is_over() {
                self.peek = Some((peek, tx));
                return Ok(());
            }
        }
        if !peek.full || self.window.frontier == peek.before {
            self.window.exhausted = !self.window.moved;
        }
        Ok(())
    }

    /// Take one line of a text slot: a commit yields its transaction, a barrier or a commit past the bound ends the drain.
    fn take_line(
        &mut self,
        peek: &mut Peek<String>,
        tx: &mut TxBuffer,
        lsn: String,
        data: &str,
    ) -> Result<Step> {
        if data.starts_with("COMMIT") {
            return self.take_commit(tx, lsn);
        }
        if self
            .window
            .barrier
            .as_deref()
            .is_some_and(|n| is_barrier_line(data, n))
        {
            tx.clear();
            self.window.exhausted = true;
            return Ok(Step::Stop);
        }
        if is_standalone_message(data) {
            if past_the_bound(&lsn, self.window.bound) {
                self.window.exhausted = true;
                return Ok(Step::Stop);
            }
            self.window.frontier_text = seeded!(
                "message-only-window-ends-the-drain",
                self.window.frontier_text.take(),
                Some(later_lsn(self.window.frontier_text.take(), lsn))
            );
            return Ok(Step::Next);
        }
        if data.starts_with("BEGIN") {
            tx.clear();
            return Ok(Step::Next);
        }
        if let Some((schema, table)) = truncate_targets(data)
            .into_iter()
            .find(|(sc, tb)| self.scope.routes(sc, tb))
            .filter(|_| seeded!("cdc-truncate-read-past", false, true))
        {
            let past = peek
                .commit_ahead(wire_text, |line| line.starts_with("COMMIT"))?
                .unwrap_or(lsn);
            let why = truncate_refusal_message(&self.slot.name, &past, &schema, &table);
            self.stop_at_a_truncate(why, self.window.frontier != peek.before)?;
            return Ok(Step::Stop);
        }
        let Some(ev) = self.parse(&lsn, data, peek.portion.make_contiguous())? else {
            return Ok(Step::Next);
        };
        if is_a_foreign_twin(
            &self.scope.tables,
            &self.scope.bare_schema,
            &ev.schema,
            &ev.table,
        ) {
            return Ok(Step::Next);
        }
        if self.scope.readable.is_some() {
            tx.push(ev, crate::source::cdc::spill::encode_event, &lsn)?;
        } else {
            tx.push(ev, |_| encode_wire_row(&lsn, data.as_bytes()), &lsn)?;
        }
        Ok(Step::Next)
    }

    /// Close the open transaction of a text slot at its COMMIT, and hold it to be handed out when it is a new one.
    fn take_commit(&mut self, tx: &mut TxBuffer, lsn: String) -> Result<Step> {
        let commit_lsn = parse_lsn(&lsn).unwrap_or(0);
        match tx_disposition(commit_lsn, self.window.frontier, self.window.bound) {
            TxDisposition::Yield => {
                let commit = Position::new(json!({ "lsn": lsn }));
                let (head, tail) = tx.close_transaction(&commit, &lsn)?;
                let head = seeded!(
                    "committed-every-event",
                    crate::source::postgres::cdc::window::every_event_committed(head),
                    head
                );
                Ok(self.hand_out(commit_lsn, lsn, head, tail))
            }
            TxDisposition::AlreadyYielded => {
                tx.clear();
                Ok(Step::Next)
            }
            TxDisposition::PastBound => {
                tx.clear();
                self.window.exhausted = true;
                Ok(Step::Stop)
            }
        }
    }

    /// Hold the transaction committed at `lsn` to be handed out; one with a tail on disk goes before anything after it is read.
    pub(super) fn hand_out(
        &mut self,
        commit_lsn: u64,
        lsn: String,
        head: Vec<ChangeEvent>,
        tail: Option<SpooledTail>,
    ) -> Step {
        let spilled = tail.is_some();
        let window = &mut self.window;
        window.owed_through =
            owed_after_yield(window.owed_through, commit_lsn, head.len(), spilled);
        window.frontier = commit_lsn;
        window.frontier_text = Some(lsn);
        self.held.hold(head, tail);
        if spilled { Step::HandOut } else { Step::Next }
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
        ahead: &[(String, String)],
    ) -> Result<Option<ChangeEvent>> {
        let Some(mut line) = td_line::tokenize(data) else {
            return Ok(None);
        };
        self.learn_types(&line)?;
        self.learn_current_columns(&line)?;
        read_by_settled_columns(&self.cells.types.domains, &mut line);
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
        ahead: &[(String, String)],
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
            let now = read_column_types(&mut self.client, &self.slot.name, &schema, &table)?;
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
                    read_by_settled_columns(domains, &mut line);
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
        if let Some(position) = &self.slot.position
            && seeded!("pg-slot-advanced-before-its-record", false, true)
        {
            position.0.record(&Position::of_text(lsn))?;
        }
        self.client
            .query_typed(
                &format!("SELECT pg_replication_slot_advance($1, '{lsn}'::pg_catalog.pg_lsn)"),
                &[(&self.slot.name, Type::NAME)],
            )
            .pg()?;
        self.window.exhausted = false;
        self.window.moved = true;
        Ok(())
    }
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

    fn columns_read(&mut self, _configured: &str, _columns: &[crate::types::TypeMapping]) {}

    fn into_source(self: Box<Self>) -> Option<Box<dyn crate::source::Source>> {
        None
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

    fn opened_keys(&self) -> &crate::source::cdc::OpenedKeys {
        &crate::source::cdc::OpenedKeys::NOT_READ
    }

    fn resolved_identity(&self, _configured: &str) -> Option<(String, String)> {
        None
    }

    fn drained_frontier(&self) -> Option<Position> {
        None
    }
}

#[cfg(test)]
mod live_types;

#[cfg(test)]
mod test_support;
#[cfg(test)]
pub(super) use test_support::{peek_of, stream_on};

#[cfg(test)]
mod tests {
    use crate::source::cdc::tx_buffer::TxBuffer;
    use crate::source::cdc::value::RivetValue;
    use crate::source::cdc::{
        ChangeEvent, ChangeOp, ChangeStream, DrainMode, PeekBound, Position, PriorRun,
        ReadableColumns, assert_names_refused_port, assert_setup_hint,
    };
    use crate::source::postgres::cdc::cell::map_pg_value;
    use crate::source::postgres::cdc::decode::parse_test_decoding;
    use crate::source::postgres::cdc::peek::Step;
    use crate::source::postgres::cdc::routing::truncate_targets;
    use crate::source::postgres::cdc::slot::{SlotPlugin, slot_plugin_on};
    use crate::source::postgres::cdc::test_support::{CONN, column, peek_of, stream_on, tokenized};
    use crate::source::postgres::cdc::types::{Domains, FIRST_USER_OID, read_column_types};
    use crate::source::postgres::cdc::window::Window;
    use crate::source::postgres::cdc::{
        PG_CDC_HINT, PgChangeStream, Scope, TX_TERMS, server_refusal,
    };
    use crate::source::postgres::table_names::TableNames;
    use crate::source::postgres::{cdc, column_grants, publication};
    use postgres::{Client, NoTls};
    use serde_json::json;
    use std::collections::{HashMap, HashSet};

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

    #[test]
    fn the_infinity_predicate_and_the_escaped_quote_path_are_graded() {
        let inf = |typ: &str, val: &str| map_pg_value(typ, val, true).is_none();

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
        let hits = truncate_targets("table public.t: TRUNCATE: (no-flags)");
        assert_eq!(
            hits,
            vec![("public".to_string(), "t".to_string())],
            "and the ordinary form must still resolve"
        );
    }

    const SLOT: &str = "rivet_cdc_test";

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

    /// Whether the file at `path` is a module the reader declares for tests only.
    fn is_test_only(path: &std::path::Path) -> bool {
        let module = path.file_stem().unwrap().to_str().unwrap();
        include_str!("cdc.rs").contains(&format!("#[cfg(test)]\nmod {module};"))
    }

    /// The text of the reader, each file above its unit tests.
    fn production_text() -> String {
        let cdc = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/source/postgres/cdc");
        let mut production = before_the_tests(include_str!("cdc.rs")).to_string();
        for entry in std::fs::read_dir(&cdc).unwrap() {
            let path = entry.unwrap().path();
            if !is_test_only(&path) {
                production += before_the_tests(&std::fs::read_to_string(&path).unwrap());
            }
        }
        production
    }

    /// The part of a file before its unit tests.
    fn before_the_tests(all: &str) -> &str {
        all.split("\n#[cfg(test)]\nmod tests {").next().unwrap()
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
            let after_vis = match t.split_once(") ") {
                Some((scope, item)) if scope.starts_with("pub(") => item,
                _ => t.strip_prefix("pub ").unwrap_or(t),
            };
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
        let found = functions_cutting_text(&production_text());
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
            "{stray:?} cut text with split/find in the CDC reader; a test_decoding line is read only by td_line::tokenize"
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

    /// The `first` lines, then more than a portion of lines that end in an empty commit at 0/20.
    fn two_portions(first: &[(&str, &str)]) -> Vec<(String, Vec<u8>)> {
        let line = |(lsn, text): &(&str, &str)| (lsn.to_string(), text.as_bytes().to_vec());
        let filler = [("0/20", "BEGIN 8")].into_iter().cycle();
        let mut rows: Vec<_> = first.iter().map(line).collect();
        rows.extend(filler.take(crate::source::cdc::PORTION.0).map(|r| line(&r)));
        rows.push(line(&("0/20", "COMMIT 8")));
        rows
    }

    /// Changes in hand are handed out before the next portion of the peek is read, and the peek goes on where it stood.
    #[test]
    fn a_peek_is_read_on_only_after_its_changes_were_handed_out() {
        let insert = "table public.t: INSERT: id[integer]:1";
        let (mut stream, _queries) = one_row_stream(10);
        let first = [("0/10", "BEGIN 7"), ("0/10", insert), ("0/10", "COMMIT 7")];
        let peek = peek_of(two_portions(&first), 10, 0);
        stream.peek = Some((peek, TxBuffer::new(&TX_TERMS, None)));
        stream.fill().unwrap();
        assert_eq!(
            (stream.window.frontier, stream.peek.is_some()),
            (0x10, true)
        );
        assert!(
            stream
                .next_held()
                .expect("a held change")
                .unwrap()
                .committed
        );
        stream.fill().unwrap();
        assert_eq!(
            (stream.window.frontier, stream.peek.is_none()),
            (0x20, true)
        );
    }

    /// A TRUNCATE with nothing before it refuses at once; behind a commit it waits until that commit is handed out.
    #[test]
    fn a_truncate_waits_only_for_the_commits_before_it() {
        for (frontier, waits) in [(0x10, false), (0, true)] {
            let (mut stream, _queries) = one_row_stream(10);
            stream.scope.tables = vec!["public.t".into()];
            let rows = [
                ("0/10", "BEGIN 7"),
                ("0/10", "COMMIT 7"),
                ("0/18", "BEGIN 8"),
                ("0/18", "table public.t: TRUNCATE: (no-flags)"),
                ("0/20", "COMMIT 8"),
            ];
            let rows = rows.map(|(lsn, text)| (lsn.to_string(), text.as_bytes().to_vec()));
            let peek = peek_of(rows.to_vec(), 10, frontier);
            stream.window.frontier = frontier;
            stream.peek = Some((peek, TxBuffer::new(&TX_TERMS, None)));
            let filled = stream.fill();
            assert_eq!(filled.is_ok(), waits, "after {frontier:#x}");
            let why = match filled {
                Ok(()) => stream.fill().unwrap_err(),
                Err(why) => why,
            };
            assert!(format!("{why:#}").contains("0/20"), "{why:#}");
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
            let step = stream.hand_out(0x10, "0/10".into(), head, tail);
            assert_eq!(matches!(step, Step::HandOut), spilled);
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
                    select: crate::sql::Statement::in_test(String::new()),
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

    /// Every advance is recorded before the slot moves, so a run stopped between the two finds its slot at or behind the record.
    #[test]
    fn a_slot_is_recorded_before_it_is_advanced() {
        use crate::connect::postgres::wire_recorder::recording_server;
        use crate::source::engine_interface::{KeptSlotPosition, SlotPosition};
        struct Last(std::cell::RefCell<Vec<Position>>);
        impl SlotPosition for Last {
            fn confirmed(&self) -> crate::error::Result<Vec<Position>> {
                Ok(self.0.borrow().clone())
            }
            fn record(&self, position: &Position) -> crate::error::Result<()> {
                self.0.replace(vec![position.clone()]);
                Ok(())
            }
        }
        let (url, _queries) = recording_server();
        let stream = stream_on(crate::connect::postgres::connect_client(&url, None).unwrap());
        let last = std::sync::Mutex::new(Last(Default::default()));
        let kept = KeptSlotPosition(std::sync::Arc::new(last));
        assert_eq!(format!("{kept:?}"), "KeptSlotPosition");
        let mut stream = stream.recording_in(Some(kept.clone()));
        assert!(
            stream.advance_slot("0/10").is_err(),
            "the recorder moves no slot"
        );
        assert_eq!(kept.0.confirmed().unwrap(), [Position::of_text("0/10")]);
        assert!(stream.advance_slot("0/1'").is_err());
        assert_eq!(kept.0.confirmed().unwrap(), [Position::of_text("0/10")]);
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
            params: vec![Type::TEXT.oid(); 3],
            columns: [
                Type::TEXT,
                Type::TEXT,
                Type::OID,
                Type::TEXT,
                Type::TEXT,
                Type::BOOL,
            ]
            .map(|t| t.oid())
            .to_vec(),
            rows: vec![vec![
                Some(b"b".to_vec()),
                Some(b"d".to_vec()),
                Some(Type::DATE.oid().to_be_bytes().to_vec()),
                None,
                Some(b"date".to_vec()),
                None,
            ]],
        }]);
        let now = read_column_types(&mut stream.client, "s", "public", "t").unwrap();
        let b = &now["b"];
        assert_eq!((b.label.as_str(), b.base.as_str()), ("d", "date"));
        assert!(!b.settled, "a slot that is gone settles nothing");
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
                params: vec![Type::TEXT.oid(); 3],
                columns: [
                    Type::TEXT,
                    Type::TEXT,
                    Type::OID,
                    Type::TEXT,
                    Type::TEXT,
                    Type::BOOL,
                ]
                .map(|t| t.oid())
                .to_vec(),
                rows: vec![vec![
                    text("b"),
                    text("d"),
                    oid(Type::DATE.oid()),
                    None,
                    text("date"),
                    Some(vec![1]),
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
        assert!(domains.current("public", "t").unwrap()["b"].settled);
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
                } else if path.extension().is_some_and(|e| e == "rs") && !is_test_only(&path) {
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
                crate::source::engine_interface::SourceLink::alone(url, None),
                &tables,
                DrainMode::Continuous,
                false,
            ),
            column_grants::resolve_grants(
                crate::source::engine_interface::SourceLink::alone(url, None),
                &tables,
                &Default::default(),
            )
            .map(drop),
        ] {
            assert_names_refused_port(asked, PG_CDC_HINT);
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
