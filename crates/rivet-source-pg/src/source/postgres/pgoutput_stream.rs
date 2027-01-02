//! Reading a `pgoutput` slot: the binary peek, its publication, and the batch it yields.

use crate::config::dial::postgres::{POSTGRES, Pg as _};
use crate::error::codes;
use crate::source::postgres::column_grants;
use crate::source::postgres::retyped;
use crate::source::postgres::table_names::TableNames;
use postgres::types::Type;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use postgres::Client;
use postgres::error::SqlState;

use crate::config::TlsConfig;
use crate::connect::postgres::read_pinned_text;
use crate::error::Result;
use crate::source::postgres::cdc::PgChangeStream;
use crate::source::postgres::cdc::peek::{Peek, Step, take_rows};
use crate::source::postgres::cdc::routing::{is_a_foreign_twin, truncate_refusal_message};
use crate::source::postgres::cdc::slot::{SlotPlugin, slot_plugin_refusal};
use crate::source::postgres::cdc::window::{
    TxDisposition, later_lsn, parse_lsn, past_the_bound, tx_disposition,
};
use crate::source::postgres::pgoutput::{
    Assembler, ForeignTwin, KeepColumns, Message, decode, is_our_barrier,
};
use crate::source::postgres::publication::{self, server_version_num};

/// The slot a stream reads and the publication a `pgoutput` slot is read through.
#[derive(Debug, Clone, Copy)]
pub(crate) struct SlotRef<'a> {
    pub(crate) slot: &'a str,
    pub(crate) publication: &'a str,
    /// The tables the publication must carry; empty for a stream over the whole database.
    pub(crate) tables: &'a [String],
    /// The `-c` and `-e` that name the stream's export to a printed rivet command, when a config has it.
    pub(crate) export_args: Option<&'a str>,
}

impl<'a> From<&'a str> for SlotRef<'a> {
    /// A slot whose publication bears the slot's name.
    fn from(slot: &'a str) -> Self {
        Self {
            slot,
            publication: slot,
            tables: &[],
            export_args: None,
        }
    }
}

impl<'a> From<&'a String> for SlotRef<'a> {
    fn from(slot: &'a String) -> Self {
        slot.as_str().into()
    }
}

/// How the slot's changes are read; the slot's plugin decides it and cannot change.
pub(crate) enum Wire {
    TestDecoding,
    Pgoutput(Box<PgoutputReader>),
}

/// The state a `pgoutput` read keeps between batches.
pub(crate) struct PgoutputReader {
    publication: String,
    /// The publication's name as the plugin's option takes it, quoted.
    option: String,
    /// The captured tables as quoted SQL names.
    published: Vec<String>,
    assembler: Assembler,
    /// The log end was already released since the last yielded transaction; it moves on its own, so it is released once.
    released: bool,
    skipped: SkippedPublication,
    retyped: retyped::Retyped,
    peek: Option<BinaryPeek>,
}

/// A peek of a `pgoutput` slot in hand.
struct BinaryPeek {
    peek: Peek<Message>,
    /// The end of the log the peek is sure to have reached; only an unbounded drain asks.
    horizon: Option<String>,
    /// The relation messages in force after the rows decoded so far, as they came: each portion opens with them.
    relations: BTreeMap<u32, (String, Vec<u8>)>,
}

impl BinaryPeek {
    /// The next portion of the peek behind the relations its rows stand under.
    fn next_batch(&mut self) -> Result<Vec<(String, Message)>> {
        let mut batch = self
            .relations
            .values()
            .map(|(lsn, raw)| Ok((lsn.clone(), decode(raw)?)))
            .collect::<Result<Vec<_>>>()?;
        let relations = &mut self.relations;
        batch.extend(self.peek.next_rows(|lsn, raw| {
            let msg = decode(raw)?;
            if let Message::Relation { relation_id, .. } = &msg {
                relations.insert(*relation_id, (lsn.to_string(), raw.to_vec()));
            }
            Ok(msg)
        })?);
        Ok(batch)
    }
}

/// Set by the server's warning that it left rows out because the publication did not exist when they were written (PostgreSQL 18).
#[derive(Debug, Clone, Default)]
pub(crate) struct SkippedPublication(Arc<AtomicBool>);

impl SkippedPublication {
    /// Note `code`, the SQLSTATE of a notice the session received.
    fn note(&self, code: &SqlState) {
        if *code == SqlState::OBJECT_NOT_IN_PREREQUISITE_STATE {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    /// Whether rows were left out since the last call.
    pub(super) fn take(&self) -> bool {
        self.0.swap(false, Ordering::SeqCst)
    }
}

/// Dial `url` with the server's notices watched for a skipped publication.
pub(crate) fn connect_watched(
    url: &str,
    tls: Option<&TlsConfig>,
) -> Result<(Client, SkippedPublication)> {
    let skipped = SkippedPublication::default();
    let seen = skipped.clone();
    let client = crate::config::dial::postgres::connect_client_noticing(url, tls, move |n| {
        seen.note(n.code());
        log::debug!(target: "rivet::source::postgres::cdc", "server notice: {}", n.message());
    })?;
    Ok((client, skipped))
}

/// The first PostgreSQL version whose `pgoutput` sends binary values and logical messages.
const BINARY_FROM: i32 = 140_000;

/// Whether a server of `version` sends `pgoutput` as rivet reads it.
pub(crate) fn sends_binary(version: i32) -> bool {
    version >= BINARY_FROM
}

/// The refusal for a `pgoutput` slot on a server that cannot send binary values.
fn server_too_old(slot: &str, version: i32) -> String {
    format!(
        "pg cdc: slot '{slot}' uses the 'pgoutput' output plugin, and rivet reads it in binary form, \
         which needs PostgreSQL 14 or newer; this server is {version}. Upgrade the server, or \
         point `cdc.slot` at a 'test_decoding' slot."
    )
}

/// The refusal for rows the publication did not cover when they were written: reading on would lose them.
pub(super) fn publication_gap(slot: &str, publication: &str) -> anyhow::Error {
    crate::source::cdc::checkpoint_identity::log_gap(format!(
        "pg cdc: publication '{publication}' did not exist when some of the slot's unread changes \
         were written, so the server cannot send them; nothing was acknowledged. The publication \
         was created after the slot, or dropped and created again. The stream cannot read those \
         changes through this slot: drop it (`SELECT pg_drop_replication_slot('{slot}')`), then {}",
        crate::source::cdc::checkpoint_identity::RECOVER
    ))
}

/// The plugin of a new slot on a server of `version`: `pgoutput` from 14 on when the captured tables can be published, else `test_decoding`.
fn new_slot_plugin(version: i32, publishable: impl FnOnce() -> Result<bool>) -> Result<SlotPlugin> {
    Ok(if sends_binary(version) && publishable()? {
        SlotPlugin::Pgoutput
    } else {
        SlotPlugin::TestDecoding
    })
}

/// Refuse a slot this account or server may not read, by asking the server for the changes of one that does not exist yet.
fn refuse_an_unreadable_slot(client: &mut Client, slot: &str) -> Result<()> {
    let asked = client.query(
        "SELECT 1 FROM pg_logical_slot_peek_changes($1, NULL, 1)",
        &[&slot],
    );
    let Err(e) = asked else { return Ok(()) };
    match e.as_db_error() {
        Some(said) if *said.code() == SqlState::UNDEFINED_OBJECT => Ok(()),
        Some(said) => Err(crate::error::coded(
            crate::error::codes::SOURCE_CDC_PREREQUISITE,
            format!(
                "pg cdc: the first run creates replication slot '{slot}', and the server refuses to read one: {}. \
                 It needs wal_level=logical and a role with the REPLICATION attribute; see the 'PostgreSQL — the \
                 logical slot' section of docs/reference/cdc.md.",
                said.message()
            ),
        )),
        None => Err(anyhow::Error::met(
            &codes::SOURCE_QUERY_FAILED,
            &POSTGRES,
            e,
        )),
    }
}

/// The plugin the slot of `at` is created with; refused when the slot could not be read.
fn plugin_of_a_new_slot(
    client: &mut Client,
    at: SlotRef<'_>,
    names: &mut TableNames,
) -> Result<SlotPlugin> {
    refuse_an_unreadable_slot(client, at.slot)?;
    new_slot_plugin(server_version_num(client)?, || {
        Ok(
            !at.tables.is_empty()
                && publication::unpublishable(client, at.tables, names)?.is_none(),
        )
    })
}

/// Refuse what [`create_slot`] would be refused; writes nothing.
pub(crate) fn rehearse_slot(
    client: &mut Client,
    at: SlotRef<'_>,
    names: &mut TableNames,
) -> Result<()> {
    match plugin_of_a_new_slot(client, at, names)? {
        SlotPlugin::Pgoutput => publication::rehearse_for_a_new_slot(client, at, names),
        SlotPlugin::TestDecoding | SlotPlugin::Other(_) => Ok(()),
    }
}

/// Create the slot and the publication it is read through; a stream `pgoutput` cannot carry gets a `test_decoding` slot.
pub(crate) fn create_slot(
    client: &mut Client,
    at: SlotRef<'_>,
    names: &mut TableNames,
) -> Result<SlotPlugin> {
    let plugin = plugin_of_a_new_slot(client, at, names)?;
    let created =
        plugin == SlotPlugin::Pgoutput && publication::publish_for_a_new_slot(client, at, names)?;
    let made = client.execute(
        "SELECT pg_create_logical_replication_slot($1, $2)",
        &[&at.slot, &plugin.name()],
    );
    if made.is_err() && created {
        drop_publications(client, at.slot);
    }
    made.pg()?;
    Ok(plugin)
}

/// Drop what rivet published for `slot`; a failure only leaves an unused publication, so it is said and not raised.
pub(crate) fn drop_publications(client: &mut Client, slot: &str) {
    if let Err(e) = publication::drop_ours(client, slot) {
        log::warn!(target: "rivet::source::postgres::cdc",
            "pg cdc: the publication rivet created for slot '{slot}' was not dropped ({e:#}); \
             nothing reads it any more, so drop it as its owner"
        );
    }
}

/// How a slot is read: by its plugin, with the publication of a `pgoutput` slot in use checked first.
pub(crate) fn wire_of(
    client: &mut Client,
    at: SlotRef<'_>,
    names: &mut TableNames,
    plugin: SlotPlugin,
    created: bool,
    assembler: impl FnOnce() -> Assembler,
    skipped: SkippedPublication,
) -> Result<Wire> {
    match plugin {
        SlotPlugin::TestDecoding => Ok(Wire::TestDecoding),
        SlotPlugin::Pgoutput => {
            let version = server_version_num(client)?;
            if !sends_binary(version) {
                crate::rivet_bail!(
                    crate::error::codes::SOURCE_CDC_PREREQUISITE,
                    "{}",
                    server_too_old(at.slot, version)
                );
            }
            if !created && !at.tables.is_empty() {
                publication::publish_for_a_slot_in_use(client, at, names)?;
            }
            Ok(Wire::Pgoutput(Box::new(PgoutputReader {
                publication: at.publication.to_string(),
                option: crate::sql::quote_ident(
                    crate::sql::dialect::SqlEngine::Postgres,
                    at.publication,
                ),
                published: publication::quoted_tables(client, at.tables, names)?,
                assembler: assembler().of_slot(at.slot),
                released: false,
                skipped,
                retyped: retyped::Retyped::default(),
                peek: None,
            })))
        }
        other @ SlotPlugin::Other(_) => crate::rivet_bail!(
            crate::error::codes::SOURCE_CDC_PREREQUISITE,
            "{}",
            slot_plugin_refusal(at.slot, &other)
        ),
    }
}

/// The columns each captured table may deliver, as the assembler asks for them.
pub(crate) fn keep_columns(
    readable: Option<&Arc<HashMap<String, crate::source::cdc::ReadableColumns>>>,
    configured: &[String],
    bare_schema: &HashMap<String, String>,
) -> Option<KeepColumns> {
    let resolved = readable?.clone();
    let configured = configured.to_vec();
    let bare_schema = bare_schema.clone();
    Some(Box::new(move |schema, table| {
        column_grants::readable_of(&resolved, &configured, &bare_schema, schema, table)
            .map(<[String]>::to_vec)
    }))
}

/// The binary peek: `binary` keeps every value free of session formats, `messages` lets the drain barrier through.
const PEEK_SQL: &str = "SELECT lsn::pg_catalog.text, data FROM pg_logical_slot_peek_binary_changes(\
     $1, NULL, $2, 'proto_version', '1', 'publication_names', $3, 'binary', 'true', 'messages', 'true')";

/// The end of the log a peek is sure to reach, read before it.
const HORIZON_SQL: &str = "SELECT (CASE WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn() \
     ELSE pg_current_wal_flush_lsn() END)::pg_catalog.text";

/// The type OIDs the relations of a batch name.
fn relation_types(batch: &[(String, Message)]) -> impl Iterator<Item = u32> {
    batch.iter().flat_map(|(_, m)| {
        let columns = if let Message::Relation { columns, .. } = m {
            columns.as_slice()
        } else {
            &[]
        };
        columns.iter().map(|c| c.type_oid)
    })
}

impl PgoutputReader {
    /// Read the columns of `declared` as the server's own text.
    pub(crate) fn declare_text(&mut self, declared: crate::source::cdc::DeclaredText) {
        self.assembler.types.declare_text(declared);
    }
}

impl PgChangeStream {
    /// Take committed changes of a `pgoutput` slot into `held`, a portion of one bounded peek at a time and without consuming it.
    pub(crate) fn fill_pgoutput(&mut self, reader: &mut PgoutputReader) -> Result<()> {
        let mut held = match reader.peek.take() {
            Some(held) => held,
            None => self.peek_pgoutput(reader)?,
        };
        while !held.peek.is_over() {
            if held.peek.portion.is_empty() {
                let rows = self.decode_portion(reader, &mut held)?;
                held.peek.refill(rows)?;
            }
            while let Some(next) = held.peek.portion.pop_front() {
                match self.take_message(&mut reader.assembler, next, &mut held.peek)? {
                    Step::Next => {}
                    Step::HandOut => break,
                    Step::Stop => return Ok(()),
                }
            }
            if !self.held.is_empty() && !held.peek.is_over() {
                reader.peek = Some(held);
                return Ok(());
            }
        }
        self.finish_peek(reader, held);
        Ok(())
    }

    /// The next portion of a peek, its cells under the types their columns have now and with the server's text where only the server can print them.
    fn decode_portion(
        &mut self,
        reader: &mut PgoutputReader,
        held: &mut BinaryPeek,
    ) -> Result<Vec<(String, Message)>> {
        let mut batch = held.next_batch()?;
        let assembler = &reader.assembler;
        reader.retyped.bring_up(
            &mut self.client,
            &mut batch,
            &|s, t| self.scope.routes(s, t),
            &|s, t, c| assembler.hides(s, t, c),
            self.window.bound.is_none(),
        )?;
        let types = &mut reader.assembler.types;
        types.learn(&mut self.client, relation_types(&batch))?;
        let cells = types.cells_for_the_server(&batch);
        types.render(&mut self.client, cells)?;
        Ok(batch)
    }

    /// Every row of a peek was looked at: release the log's end when it showed nothing more, and end the drain unless the slot has moved since.
    fn finish_peek(&mut self, reader: &mut PgoutputReader, held: BinaryPeek) {
        if self.window.frontier != held.peek.before {
            reader.released = false;
        }
        if !held.peek.full && !reader.released && held.horizon.is_some() {
            self.window.frontier_text = held.horizon;
            reader.released = true;
        }
        self.window.exhausted = !self.window.moved;
    }

    /// The next peek of the slot; refused when the server left rows out of it.
    fn peek_pgoutput(&mut self, reader: &mut PgoutputReader) -> Result<BinaryPeek> {
        let horizon: Option<String> = if self.window.bound.is_none() {
            self.client.query_typed_one(HORIZON_SQL, &[]).pg()?.get(0)
        } else {
            None
        };
        reader.skipped.take();
        self.window.moved = false;
        let (slot, dir) = (&self.slot, self.spill_dir.clone());
        let rows = read_pinned_text(&mut self.client, |c| {
            let params: [(&(dyn postgres::types::ToSql + Sync), Type); 3] = [
                (&slot.name, Type::NAME),
                (&slot.batch_limit, Type::INT4),
                (&reader.option, Type::TEXT),
            ];
            take_rows(c.query_typed_raw(PEEK_SQL, params)?, dir, |r| r.get(1))
        })
        .map_err(|e| {
            if e.code() == Some(&SqlState::UNDEFINED_OBJECT) {
                publication_gap(&self.slot.name, &reader.publication)
            } else {
                anyhow::Error::met(&codes::SOURCE_QUERY_FAILED, &POSTGRES, e)
            }
        })??;
        if reader.skipped.take() {
            return Err(publication_gap(&self.slot.name, &reader.publication));
        }
        self.refuse_grants_moved()?;
        if self.window.bound.is_none() {
            let at = SlotRef {
                slot: &self.slot.name,
                publication: &reader.publication,
                tables: &self.scope.tables,
                export_args: None,
            };
            publication::refuse_a_table_that_left(&mut self.client, at, &reader.published)?;
        }
        reader.assembler.reopen();
        Ok(BinaryPeek {
            peek: Peek::of(rows, self.slot.batch_limit, self.window.frontier),
            horizon,
            relations: BTreeMap::new(),
        })
    }

    /// Feed one message of `peek`: a commit yields its transaction, a barrier or a commit past the bound ends the drain.
    fn take_message(
        &mut self,
        assembler: &mut Assembler,
        (lsn, msg): (String, Message),
        peek: &mut Peek<Message>,
    ) -> Result<Step> {
        if self
            .window
            .barrier
            .as_deref()
            .is_some_and(|n| is_our_barrier(&msg, n))
        {
            self.window.frontier_text = Some(lsn);
            self.window.exhausted = true;
            return Ok(Step::Stop);
        }
        if let Message::Logical {
            transactional: false,
            ..
        } = &msg
        {
            if past_the_bound(&lsn, self.window.bound) {
                self.window.exhausted = true;
                return Ok(Step::Stop);
            }
            self.window.frontier_text = Some(later_lsn(self.window.frontier_text.take(), lsn));
            return Ok(Step::Next);
        }
        if let Message::Truncate { relation_ids } = &msg {
            let named = assembler.relation_names(relation_ids);
            let ours = named
                .iter()
                .find(|(s, t)| self.scope.routes(s, t))
                .filter(|_| seeded!("cdc-truncate-read-past", false, true));
            let Some((schema, table)) = ours else {
                return Ok(Step::Next);
            };
            let past = peek
                .commit_ahead(decode, |m| matches!(m, Message::Commit { .. }))?
                .unwrap_or(lsn);
            let why = truncate_refusal_message(&self.slot.name, &past, schema, table);
            self.stop_at_a_truncate(why, self.window.frontier != peek.before)?;
            return Ok(Step::Stop);
        }
        if let Message::Commit { end_lsn, .. } = &msg {
            match tx_disposition(*end_lsn, self.window.frontier, self.window.bound) {
                TxDisposition::Yield => {}
                TxDisposition::AlreadyYielded => {
                    assembler.reopen();
                    return Ok(Step::Next);
                }
                TxDisposition::PastBound => {
                    self.window.exhausted = true;
                    return Ok(Step::Stop);
                }
            }
        }
        let Some(closed) = assembler.push(msg)? else {
            return Ok(Step::Next);
        };
        let commit_lsn = parse_lsn(&lsn).unwrap_or(0);
        Ok(self.hand_out(commit_lsn, lsn, closed.head, closed.tail))
    }
}

/// The test for a same-named relation the configured names do not mean.
pub(crate) fn foreign_twin_test(
    configured: &[String],
    bare_schema: &HashMap<String, String>,
) -> ForeignTwin {
    let (configured, bare_schema) = (configured.to_vec(), bare_schema.clone());
    Box::new(move |s, t| is_a_foreign_twin(&configured, &bare_schema, s, t))
}

#[cfg(test)]
mod tests {
    use crate::error::Result;
    use crate::source::cdc::value::RivetValue;
    use crate::source::cdc::{ChangeEvent, ChangeOp, ChangeStream, DrainMode, PeekBound, PriorRun};
    use crate::source::engine_interface::SlotMove;
    use crate::source::postgres::cdc::PgChangeStream;
    use crate::source::postgres::cdc::slot::SlotPlugin;
    use crate::source::postgres::cdc::window::parse_lsn;
    use crate::source::postgres::pgoutput::Assembler;
    use crate::source::postgres::pgoutput_stream::{
        BinaryPeek, PgoutputReader, SkippedPublication, SlotRef, keep_columns, new_slot_plugin,
        sends_binary, server_too_old,
    };
    use crate::source::postgres::publication::server_version_num;
    use crate::source::postgres::slot_move::{
        check_for_an_interrupted_move, holding_slot, move_slot, step_failed,
    };
    use crate::source::postgres::table_names::TableNames;
    use crate::source::postgres::{cdc, publication, retyped};
    use postgres::error::SqlState;
    use postgres::types::Type;
    use postgres::{Client, NoTls};
    use std::collections::{BTreeMap, HashMap};
    use std::sync::Arc;

    const CONN: &str = "postgresql://rivet:rivet@127.0.0.1:5434/rivet";

    /// Open `slot` over `tables`, `rows` to a peek.
    fn open_at(
        url: &str,
        slot: &str,
        tables: &[&str],
        rows: usize,
        mode: DrainMode,
    ) -> Result<PgChangeStream> {
        let tables: Vec<String> = tables.iter().map(|t| t.to_string()).collect();
        PgChangeStream::open(
            url,
            slot,
            PriorRun::default(),
            None,
            PeekBound::Sized(rows),
            mode,
            &tables,
            None,
            None,
            None,
        )
    }

    /// The `(table, operation)` of every change left, acknowledged at each commit.
    fn left(stream: &mut PgChangeStream) -> Vec<(String, ChangeOp)> {
        let mut out = Vec::new();
        while let Some(ev) = stream.next_change() {
            let ev = ev.unwrap();
            if ev.committed {
                stream.ack(&ev.position).unwrap();
            }
            out.push((ev.table, ev.op));
        }
        out
    }

    /// The refusal of an open, checked for its code.
    fn refused(opened: Result<PgChangeStream>, code: &str) -> String {
        let err = opened.err().expect("the open is refused");
        assert_eq!(crate::error::error_code(&err), Some(code), "{err:#}");
        format!("{err:#}")
    }

    /// The text between the first two backticks after `from`.
    fn quoted_after(text: &str, from: &str) -> String {
        let rest = &text[text.find(from).unwrap()..];
        rest.split('`').nth(1).unwrap().to_string()
    }

    /// A scratch database with one slot of each plugin at the same point, dropped with its slots at the end.
    struct Pair {
        db: String,
        url: String,
        admin: Client,
        client: Client,
    }

    impl Pair {
        /// Run `ddl`, publish `tables` and create both slots.
        fn new(tag: &str, ddl: &str, tables: &str) -> Self {
            let mut admin = Client::connect(CONN, NoTls).unwrap();
            let db = crate::object_name::unique_name(&format!("rivet_pgo_{tag}"));
            admin
                .batch_execute(&format!("CREATE DATABASE {db}"))
                .unwrap();
            let url = format!("{}/{db}", CONN.rsplit_once('/').unwrap().0);
            let mut client = Client::connect(&url, NoTls).unwrap();
            client.batch_execute(ddl).unwrap();
            client
                .batch_execute(&format!("CREATE PUBLICATION {db}_new FOR TABLE {tables}"))
                .unwrap();
            for (side, plugin) in [("old", "test_decoding"), ("new", "pgoutput")] {
                client
                    .execute(
                        "SELECT pg_create_logical_replication_slot($1, $2)",
                        &[&format!("{db}_{side}"), &plugin],
                    )
                    .unwrap();
            }
            Self {
                db,
                url,
                admin,
                client,
            }
        }

        /// Open the stream of one side over `tables`, `rows` to a peek.
        fn open(&self, side: &str, tables: &[&str], rows: usize) -> PgChangeStream {
            open_at(
                &self.url,
                &format!("{}_{side}", self.db),
                tables,
                rows,
                DrainMode::BoundedAtOpen,
            )
            .unwrap()
        }

        /// Open the slot rivet makes itself.
        fn made(&self, tables: &[&str]) -> Result<PgChangeStream> {
            let slot = format!("{}_made", self.db);
            open_at(&self.url, &slot, tables, 100, DrainMode::BoundedAtOpen)
        }

        /// The plugin of rivet's own slot and the tables of its publication, comma-separated.
        fn made_objects(&mut self) -> (Option<String>, Option<String>) {
            let row = self
                .client
                .query_one(
                    "SELECT (SELECT plugin::pg_catalog.text FROM pg_replication_slots WHERE slot_name = $1), \
                            (SELECT string_agg(tablename, ',' ORDER BY tablename) FROM pg_publication_tables WHERE pubname = $1)",
                    &[&format!("{}_made", self.db)],
                )
                .unwrap();
            (row.get(0), row.get(1))
        }

        /// Every captured change of one side, acknowledged at each commit.
        fn drain(&self, side: &str, tables: &[&str], rows: usize) -> Vec<ChangeEvent> {
            let mut stream = self.open(side, tables, rows);
            let mut out = Vec::new();
            while let Some(ev) = stream.next_change() {
                let ev = ev.unwrap();
                if ev.committed {
                    stream.ack(&ev.position).unwrap();
                }
                if tables.contains(&format!("{}.{}", ev.schema, ev.table).as_str()) {
                    out.push(ev);
                }
            }
            out
        }

        /// The slot's confirmed position on one side.
        fn confirmed(&mut self, side: &str) -> u64 {
            let lsn: String = self
                .client
                .query_one(
                    "SELECT confirmed_flush_lsn::pg_catalog.text FROM pg_replication_slots WHERE slot_name = $1",
                    &[&format!("{}_{side}", self.db)],
                )
                .unwrap()
                .get(0);
            parse_lsn(&lsn).unwrap()
        }
    }

    impl Drop for Pair {
        fn drop(&mut self) {
            for side in ["old", "new", "made"] {
                self.admin
                    .execute(
                        "SELECT pg_drop_replication_slot($1)",
                        &[&format!("{}_{side}", self.db)],
                    )
                    .ok();
            }
            self.admin
                .batch_execute(&format!("DROP DATABASE {} WITH (FORCE)", self.db))
                .ok();
        }
    }

    /// The bytes of a BEGIN.
    fn begin() -> Vec<u8> {
        [b"B".as_slice(), &[0; 20]].concat()
    }

    /// The bytes of a COMMIT that ends at `end`.
    fn commit(end: u64) -> Vec<u8> {
        [b"C\0".as_slice(), &[0; 8], &end.to_be_bytes(), &[0; 8]].concat()
    }

    /// The bytes that describe `public.t (id bigint primary key)` as relation 1.
    fn relation() -> Vec<u8> {
        let id = [b"\x01id\0".as_slice(), &20u32.to_be_bytes(), &[0xff; 4]].concat();
        [b"R\0\0\0\x01public\0t\0d\0\x01".as_slice(), &id].concat()
    }

    /// The bytes of an insert of `id` into relation 1.
    fn insert(id: i64) -> Vec<u8> {
        [
            b"I\0\0\0\x01N\0\x01b\0\0\0\x08".as_slice(),
            &id.to_be_bytes(),
        ]
        .concat()
    }

    /// A stream over `public.t` and its `pgoutput` reader with `rows` peeked, `limit` asked for, after the commit `before`.
    fn peeked(
        rows: Vec<(&str, Vec<u8>)>,
        limit: i32,
        before: u64,
    ) -> (PgChangeStream, PgoutputReader) {
        use crate::connect::postgres::wire_recorder::{Answer, Script, answering_server};
        let columns_now = Script {
            statement: "SELECT a.attrelid, a.attname",
            params: vec![Type::OID_ARRAY.oid()],
            columns: [Type::OID, Type::TEXT, Type::OID, Type::INT4, Type::TEXT]
                .map(|t| t.oid())
                .to_vec(),
            rows: Vec::new(),
        };
        let (url, _queries) = answering_server(Answer::Scripted(vec![columns_now]));
        let mut stream =
            cdc::stream_on(crate::connect::postgres::connect_client(&url, None).unwrap());
        stream.scope.tables = vec!["public.t".into()];
        stream.window.frontier = before;
        stream.window.bound = Some(0x100);
        let rows = rows.into_iter().map(|(lsn, raw)| (lsn.to_string(), raw));
        let reader = PgoutputReader {
            publication: "s".into(),
            option: "\"s\"".into(),
            published: Vec::new(),
            assembler: Assembler::new(None),
            released: false,
            skipped: SkippedPublication::default(),
            retyped: retyped::Retyped::default(),
            peek: Some(BinaryPeek {
                peek: cdc::peek_of(rows.collect(), limit, before),
                horizon: Some("0/99".into()),
                relations: BTreeMap::new(),
            }),
        };
        (stream, reader)
    }

    /// The lines of one transaction that inserts 1 and ends at 0/10.
    fn one_insert() -> Vec<(&'static str, Vec<u8>)> {
        [begin(), relation(), insert(1), commit(0x10)]
            .map(|raw| ("0/10", raw))
            .to_vec()
    }

    /// Changes in hand are handed out before the next portion of the peek is read, and the peek goes on under the relations read before.
    #[test]
    fn a_binary_peek_is_read_on_only_after_its_changes_were_handed_out() {
        let mut rows = one_insert();
        rows.extend(vec![("0/20", begin()); crate::source::cdc::PORTION.0]);
        rows.extend([("0/20", insert(2)), ("0/20", commit(0x20))]);
        let (mut stream, mut reader) = peeked(rows, 10, 0);
        for (id, end, more) in [(1, 0x10, true), (2, 0x20, false)] {
            stream.fill_pgoutput(&mut reader).unwrap();
            assert_eq!((stream.window.frontier, reader.peek.is_some()), (end, more));
            let ev = stream.held.next(crate::source::cdc::spill::decode_event);
            let ev = ev.expect("a held change").unwrap();
            assert_eq!(
                (ev.after, ev.committed),
                (Some(vec![RivetValue::Int(id)]), true)
            );
            assert!(stream.held.is_empty());
        }
        assert!(stream.window.exhausted);
    }

    /// The end of the log is released once, by a peek that was not full; a commit handed out makes it due again.
    #[test]
    fn the_end_of_the_log_is_released_once_after_the_last_commit() {
        for (limit, before, released, text, now) in [
            (10, 0x10, false, Some("0/99"), true),
            (10, 0x10, true, None, true),
            (4, 0x10, false, None, false),
            (10, 0, true, Some("0/99"), true),
            (4, 0, true, Some("0/10"), false),
        ] {
            let (mut stream, mut reader) = peeked(one_insert(), limit, before);
            reader.released = released;
            stream.fill_pgoutput(&mut reader).unwrap();
            assert_eq!(
                (stream.window.frontier_text.as_deref(), reader.released),
                (text, now),
                "limit {limit}, before {before:#x}, released {released}"
            );
            assert!(stream.window.exhausted);
        }
        let (mut stream, mut reader) = peeked(one_insert(), 10, 0);
        reader.peek.as_mut().unwrap().horizon = None;
        stream.window.moved = true;
        stream.fill_pgoutput(&mut reader).unwrap();
        assert_eq!(stream.window.frontier_text.as_deref(), Some("0/10"));
        assert!(
            !reader.released && !stream.window.exhausted,
            "the slot moved"
        );
    }

    /// A TRUNCATE with nothing before it refuses at once; behind a commit it waits until that commit is handed out.
    #[test]
    fn a_binary_truncate_waits_only_for_the_commits_before_it() {
        let truncate = b"T\0\0\0\x01\0\0\0\0\x01".to_vec();
        for (before, waits) in [(0x10, false), (0, true)] {
            let mut rows = one_insert();
            rows.extend([
                ("0/18", begin()),
                ("0/18", truncate.clone()),
                ("0/20", commit(0x20)),
            ]);
            let (mut stream, mut reader) = peeked(rows, 10, before);
            let filled = stream.fill_pgoutput(&mut reader);
            assert_eq!((filled.is_ok(), stream.window.exhausted), (waits, waits));
            if let Err(why) = filled {
                assert!(format!("{why:#}").contains("0/20"), "{why:#}");
            }
        }
    }

    /// Only the server's own warning of a missing publication marks rows as skipped, and it is read once.
    #[test]
    fn a_skipped_publication_is_noted_by_its_code_and_taken_once() {
        let skipped = SkippedPublication::default();
        skipped.note(&SqlState::WARNING);
        assert!(!skipped.take());
        skipped.note(&SqlState::OBJECT_NOT_IN_PREREQUISITE_STATE);
        assert!(skipped.take());
        assert!(!skipped.take());
    }

    /// 12 and 13 get the text parser and are not asked for a publication; 14 and newer get `pgoutput` when the tables can be published.
    #[test]
    fn a_new_slot_reads_through_pgoutput_from_postgresql_14_on() {
        for old in [120_022, 130_023] {
            let plugin = new_slot_plugin(old, || panic!("asked for a publication on {old}"));
            assert_eq!(plugin.unwrap(), SlotPlugin::TestDecoding, "{old}");
        }
        for new in [140_000, 160_004, 180_001] {
            let over = |publishable| new_slot_plugin(new, || Ok(publishable)).unwrap();
            assert_eq!(over(true), SlotPlugin::Pgoutput, "{new}");
            assert_eq!(over(false), SlotPlugin::TestDecoding, "{new}");
        }
    }

    /// 14.0 is the first server read in binary; the refusal of an older one names the slot, the server and what to do.
    #[test]
    fn a_server_too_old_is_told_what_to_do() {
        assert_eq!(
            [130_023, 140_000, 180_001].map(sends_binary),
            [false, true, true]
        );
        let why = server_too_old("s1", 130_009);
        for part in ["'s1'", "130009", "PostgreSQL 14", "test_decoding"] {
            assert!(why.contains(part), "{part}: {why}");
        }
    }

    /// The columns the grants resolved are the ones asked for by relation.
    #[test]
    fn the_kept_columns_are_the_resolved_ones() {
        let readable = crate::source::cdc::ReadableColumns {
            columns: vec!["id".to_string()],
            select: crate::sql::Statement::in_test(String::new()),
            unreadable: Vec::new(),
        };
        let resolved = Arc::new(HashMap::from([("public.t".to_string(), readable)]));
        let configured = ["public.t".to_string()];
        let keep = keep_columns(Some(&resolved), &configured, &HashMap::new()).unwrap();
        assert_eq!(keep("public", "t"), Some(vec!["id".to_string()]));
        assert_eq!(keep("other", "t"), None);
        assert!(keep_columns(None, &configured, &HashMap::new()).is_none());
    }

    type Named = Vec<(String, RivetValue)>;

    /// An image as named cells; an old image without its NULLs, which `test_decoding` does not print.
    fn named(names: Option<&Arc<[String]>>, values: Option<&Vec<RivetValue>>, old: bool) -> Named {
        let (Some(names), Some(values)) = (names, values) else {
            return Vec::new();
        };
        assert_eq!(names.len(), values.len());
        names
            .iter()
            .cloned()
            .zip(values.iter().cloned())
            .filter(|(_, v)| !old || *v != RivetValue::Null)
            .collect()
    }

    /// Everything a change delivers, in a form both readers can be held to; a refused change delivers no new row.
    fn delivered(ev: &ChangeEvent) -> (ChangeOp, String, Named, Named, bool, String, [bool; 2]) {
        let delete = ev.op == ChangeOp::Delete;
        let before_names = if delete {
            ev.image_names.as_ref()
        } else {
            ev.before_names.as_ref()
        };
        let gap = |p: &Option<String>| p.is_some();
        (
            ev.op,
            format!("{}.{}", ev.schema, ev.table),
            named(before_names, ev.before.as_ref(), true),
            if delete || ev.poison.is_some() {
                Vec::new()
            } else {
                named(ev.image_names.as_ref(), ev.after.as_ref(), false)
            },
            ev.committed,
            ev.position.json().to_string(),
            [gap(&ev.poison), gap(&ev.before_poison)],
        )
    }

    /// Hold the new reader to the old one, change by change, and return what it delivered.
    fn same(old: &[ChangeEvent], new: &[ChangeEvent]) -> Vec<String> {
        let mut out: Vec<String> = old
            .iter()
            .zip(new)
            .filter(|(o, n)| format!("{:?}", delivered(o)) != format!("{:?}", delivered(n)))
            .map(|(o, n)| format!("old {:?}\nnew {:?}", delivered(o), delivered(n)))
            .collect();
        if old.len() != new.len() {
            out.push(format!("old {} change(s), new {}", old.len(), new.len()));
        }
        out
    }

    /// `(type, literals)` for every built-in type a column may have, and user types built on them.
    const VALUES: &[(&str, &[&str])] = &[
        ("bool", &["t", "f"]),
        ("int2", &["-32768", "32767"]),
        ("int4", &["-2147483648", "7"]),
        ("int8", &["-9223372036854775808", "9223372036854775807"]),
        ("oid", &["4294967295"]),
        ("float4", &["1.1", "NaN", "Infinity", "-0", "1e-40"]),
        ("float8", &["0.1", "NaN", "-Infinity", "1e308", "5e-324"]),
        (
            "numeric",
            &[
                "1.50",
                "-0.00001",
                "NaN",
                "123456789012345678901234567890.5",
            ],
        ),
        ("numeric(10,2)", &["1.5"]),
        ("money", &["$1,234.50"]),
        (
            "text",
            &["null", "unchanged-toast-datum", "it's \"q\"\n\\ é", ""],
        ),
        ("varchar(9)", &["ab "]),
        ("char(5)", &["ab"]),
        ("\"char\"", &["x"]),
        ("name", &["nm"]),
        ("bytea", &["\\x00ff5c27", ""]),
        (
            "date",
            &[
                "2024-02-29",
                "infinity",
                "0001-01-01",
                "0044-03-15 BC",
                "12024-02-29",
                "5874897-12-31",
            ],
        ),
        ("time", &["23:59:59.999999", "24:00:00"]),
        ("timetz", &["12:30:00.5+05:30"]),
        (
            "timestamp",
            &[
                "2024-02-29 01:02:03.000004",
                "infinity",
                "0044-03-15 01:02:03 BC",
                "12024-02-29 01:02:03",
            ],
        ),
        (
            "timestamptz",
            &[
                "2024-02-29 01:02:03+05:30",
                "-infinity",
                "0044-03-15 01:02:03+00 BC",
                "12024-02-29 01:02:03+00",
            ],
        ),
        (
            "interval",
            &["1 year -2 mons 3 days -04:05:06.7", "0", "300:00:00"],
        ),
        ("uuid", &["11111111-2222-3333-4444-555555555555"]),
        ("json", &["{\"b\": 1,  \"a\":[null]}"]),
        ("jsonb", &["{\"b\": 1.50, \"a\": null}"]),
        ("jsonpath", &["$.a[*]"]),
        ("xml", &["<a>1</a>"]),
        ("inet", &["10.0.0.1", "10.0.0.0/8", "::1"]),
        ("cidr", &["10.0.0.0/8"]),
        ("macaddr", &["08:00:2b:01:02:03"]),
        ("macaddr8", &["08:00:2b:01:02:03:04:05"]),
        ("bit(3)", &["110"]),
        ("varbit", &["10101", ""]),
        ("point", &["(1.5,2)"]),
        ("line", &["{1,2,3}"]),
        ("lseg", &["[(0,0),(1,1)]"]),
        ("box", &["(1,1),(0,0)"]),
        ("path", &["((0,0),(1,1))"]),
        ("polygon", &["((0,0),(1,1),(1,0))"]),
        ("circle", &["<(0,0),1>"]),
        ("tsvector", &["'a':1 'b':2"]),
        ("tsquery", &["'a' & 'b'"]),
        ("int4range", &["[1,5)", "empty"]),
        ("numrange", &["[1.5,)"]),
        ("tsrange", &["[2024-01-01 00:00:00,2024-01-02 00:00:00)"]),
        ("tstzrange", &["[2024-01-01 00:00:00+00,)"]),
        ("daterange", &["[2024-01-01,2024-01-05)"]),
        ("int4multirange", &["{[1,3),[5,7)}"]),
        ("pg_lsn", &["16/B374D848"]),
        ("txid_snapshot", &["10:20:10,14"]),
        ("pg_snapshot", &["10:20:10,14"]),
        ("xid", &["42"]),
        ("xid8", &["42"]),
        ("cid", &["42"]),
        ("tid", &["(1,2)"]),
        ("regclass", &["pg_class"]),
        ("regtype", &["integer"]),
        ("aclitem", &["=r/rivet"]),
        ("bool[]", &["{t,NULL}"]),
        ("int2[]", &["{1,NULL}"]),
        ("int4[]", &["{}", "{1,NULL,3}", "{{1,2},{3,4}}"]),
        ("int8[]", &["{1}"]),
        ("oid[]", &["{1}"]),
        ("float4[]", &["{1.5}"]),
        ("float8[]", &["{0.1,NaN}"]),
        ("numeric[]", &["{1.50,NULL}"]),
        ("text[]", &["{\"a,b\",\"NULL\",NULL,\"q\\\"\\\\\"}"]),
        ("varchar[]", &["{a}"]),
        ("char(3)[]", &["{a}"]),
        ("name[]", &["{a}"]),
        ("bytea[]", &["{\"\\\\x00ff\"}"]),
        ("date[]", &["{2024-02-29}", "{infinity}"]),
        ("time[]", &["{01:02:03}", "{24:00:00}"]),
        ("timestamp[]", &["{\"2024-02-29 01:02:03\"}", "{infinity}"]),
        ("timestamptz[]", &["{\"2024-02-29 01:02:03+00\"}"]),
        ("interval[]", &["{\"1 day\"}"]),
        ("uuid[]", &["{11111111-2222-3333-4444-555555555555}"]),
        ("json[]", &["{\"{\\\"a\\\": 1}\"}"]),
        ("jsonb[]", &["{\"{\\\"a\\\": 1}\"}"]),
        ("inet[]", &["{10.0.0.1}"]),
        ("money[]", &["{$1.00}"]),
        ("bit(2)[]", &["{10}"]),
        ("point[]", &["{\"(1,2)\"}"]),
        ("int4range[]", &["{\"[1,5)\"}"]),
        ("xml[]", &["{<a/>}"]),
        ("int2vector", &["1 2 3", ""]),
        ("oidvector", &["16 17"]),
        ("pgo_mood", &["sad", "very happy"]),
        ("pgo_mood[]", &["{sad,NULL,\"very happy\"}"]),
        ("pgo_int", &["7"]),
        ("pgo_nested", &["8"]),
        ("pgo_moody", &["sad"]),
        ("pgo_int[]", &["{7}"]),
        ("pgo_list", &["{1,2}"]),
        ("pgo_pair", &["(1,\"a b\")"]),
        ("pgo_pair[]", &["{\"(1,a)\"}"]),
        ("pgo_range", &["[1.5,2.5)"]),
    ];

    const USER_TYPES: &str = "\
        CREATE TYPE pgo_mood AS ENUM ('sad', 'very happy'); \
        CREATE DOMAIN pgo_int AS int4; CREATE DOMAIN pgo_nested AS pgo_int; \
        CREATE DOMAIN pgo_moody AS pgo_mood; CREATE DOMAIN pgo_list AS int4[]; \
        CREATE TYPE pgo_pair AS (a int, b text); \
        CREATE TYPE pgo_range AS RANGE (subtype = float8);";

    /// Live: one table per type; INSERT, UPDATE and DELETE of every value come out of both readers alike.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_both_readers_deliver_every_type_and_operation_alike() {
        let mut ddl = USER_TYPES.to_string();
        let mut names = Vec::new();
        for (i, (ty, _)) in VALUES.iter().enumerate() {
            ddl.push_str(&format!(
                "CREATE TABLE t{i} (id int PRIMARY KEY, v {ty}); ALTER TABLE t{i} REPLICA IDENTITY FULL;"
            ));
            names.push(format!("public.t{i}"));
        }
        let mut p = Pair::new("types", &ddl, &names.join(", "));
        for (i, (ty, values)) in VALUES.iter().enumerate() {
            for (id, v) in values.iter().enumerate() {
                let lit = v.replace('\'', "''");
                p.client
                    .batch_execute(&format!(
                        "INSERT INTO t{i} VALUES ({id}, '{lit}'::{ty}); UPDATE t{i} SET id = id + 100 WHERE id = {id}; \
                         UPDATE t{i} SET v = NULL; DELETE FROM t{i}"
                    ))
                    .unwrap_or_else(|e| panic!("{ty} {v}: {e:?}"));
            }
        }
        let tables: Vec<&str> = names.iter().map(String::as_str).collect();
        let old = p.drain("old", &tables, 10_000);
        let new = p.drain("new", &tables, 10_000);
        let values: usize = VALUES.iter().map(|(_, v)| v.len()).sum();
        assert_eq!(new.len(), values * 4, "four changes per value");
        let differ = same(&old, &new);
        assert!(
            differ.is_empty(),
            "{} differ:\n{}",
            differ.len(),
            differ.join("\n")
        );
    }

    /// Live: every replica identity, a key change, unchanged TOAST, DDL between writes and several rows to a transaction, at a peek of 3 rows and of 10,000.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_both_readers_deliver_every_identity_and_schema_change_alike() {
        let tables = [
            "public.k", "public.f", "public.x", "public.n", "public.d", "s.k",
        ];
        for rows in [3, 10_000] {
            let mut p = Pair::new(
                "ops",
                "CREATE SCHEMA s; CREATE TABLE s.k (id int PRIMARY KEY, v text); \
                 CREATE TABLE k (id int PRIMARY KEY, v text, big text); \
                 CREATE TABLE f (id int, v text, big text); ALTER TABLE f REPLICA IDENTITY FULL; \
                 CREATE TABLE x (id int PRIMARY KEY, u text NOT NULL UNIQUE, v text); \
                 ALTER TABLE x REPLICA IDENTITY USING INDEX x_u_key; \
                 CREATE TABLE n (id int, v text); CREATE TABLE other (id int); \
                 CREATE TABLE d (id int PRIMARY KEY, a text, b int);",
                &tables.join(", "),
            );
            let big = "(SELECT string_agg(md5(i::text), '') FROM generate_series(1, 400) i)";
            p.client
                .batch_execute(&format!(
                    "INSERT INTO k SELECT 1, 'a', {big}; INSERT INTO f SELECT 1, 'a', {big};"
                ))
                .unwrap();
            for sql in [
                "BEGIN; INSERT INTO k VALUES (2, 'b', 'x'), (3, NULL, NULL); UPDATE k SET v = 'c' WHERE id = 2; \
                 DELETE FROM k WHERE id = 3; INSERT INTO s.k VALUES (1, 'twin'); COMMIT",
                "UPDATE k SET id = 20 WHERE id = 2",
                "UPDATE f SET v = 'b'",
                "UPDATE f SET v = NULL",
                "DELETE FROM f",
                "INSERT INTO other SELECT generate_series(1, 20)",
                "INSERT INTO x VALUES (1, 'u1', 'v'); UPDATE x SET u = 'u2'; UPDATE x SET v = 'w'; DELETE FROM x",
                "INSERT INTO n VALUES (1, 'only inserts')",
                "INSERT INTO d VALUES (1, '007', 5)",
                "ALTER TABLE d DROP COLUMN a; ALTER TABLE d ADD COLUMN z int",
                "INSERT INTO d VALUES (2, 6, 9)",
                "ALTER TABLE d ALTER COLUMN b TYPE text",
                "INSERT INTO d VALUES (3, '008', 1)",
                "BEGIN; INSERT INTO k VALUES (90, 'rolled back', ''); ROLLBACK",
                "UPDATE k SET v = 'toast' WHERE id = 1",
            ] {
                for one in sql.split_inclusive(';').collect::<Vec<_>>().chunks(99) {
                    p.client
                        .batch_execute(&one.concat())
                        .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
                }
            }
            let old = p.drain("old", &tables, rows);
            let new = p.drain("new", &tables, rows);
            assert!(new.len() >= 20, "{} change(s)", new.len());
            let toast = new.last().unwrap();
            assert!(
                toast
                    .poison
                    .as_ref()
                    .is_some_and(|w| w.contains("REPLICA IDENTITY FULL")),
                "{toast:?}"
            );
            assert_eq!(
                same(&old, &new),
                Vec::<String>::new(),
                "{rows} rows to a peek"
            );
            assert!(
                p.drain("new", &tables, rows).is_empty(),
                "an acknowledged change is not sent again"
            );
        }
    }

    /// Live: an array with its own lower bound is a list, where the text reader delivers its literal.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_list_with_its_own_lower_bound_is_a_list() {
        let ddl = "CREATE TABLE k (id int PRIMARY KEY, a int4[]);";
        let mut p = Pair::new("bounds", ddl, "public.k");
        p.client
            .batch_execute("INSERT INTO k VALUES (1, '[0:1]={1,2}')")
            .unwrap();
        let of =
            |side: &str| p.drain(side, &["public.k"], 100)[0].after.clone().unwrap()[1].clone();
        assert_eq!(of("old"), RivetValue::Bytes(b"[0:1]={1,2}".to_vec()));
        let list = vec![RivetValue::Int(1), RivetValue::Int(2)];
        assert_eq!(of("new"), RivetValue::Array(list));
    }

    /// Live: a column declared text holds the server's own text in both readers, for every type and value.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_column_declared_text_reads_alike_in_both_readers() {
        let mut ddl = USER_TYPES.to_string();
        ddl.push_str("CREATE DOMAIN pgo_day AS date;");
        let day: (&str, &[&str]) = ("pgo_day", &["2024-02-29", "infinity"]);
        let columns: Vec<_> = VALUES.iter().copied().chain([day]).collect();
        let defs: Vec<String> = columns
            .iter()
            .enumerate()
            .map(|(i, (ty, _))| format!("v{i} {ty}"))
            .collect();
        ddl.push_str(&format!(
            "CREATE TABLE k (id int PRIMARY KEY, {}); ALTER TABLE k REPLICA IDENTITY FULL;",
            defs.join(", ")
        ));
        let mut p = Pair::new("declared", &ddl, "public.k");
        for (i, (ty, values)) in columns.iter().enumerate() {
            for v in *values {
                let lit = v.replace('\'', "''");
                p.client
                    .batch_execute(&format!(
                        "INSERT INTO k (id, v{i}) VALUES (1, '{lit}'::{ty}); UPDATE k SET id = 2; DELETE FROM k"
                    ))
                    .unwrap_or_else(|e| panic!("{ty} {v}: {e:?}"));
            }
        }
        let tables = ["public.k".to_string()];
        let overrides = crate::types::ColumnOverrides::from_iter(
            (0..columns.len()).map(|i| (format!("v{i}"), crate::types::RivetType::Text)),
        );
        let declared = crate::source::cdc::DeclaredText::of(&tables, &overrides);
        let read = |side: &str| -> Vec<ChangeEvent> {
            let mut stream = p
                .open(side, &["public.k"], 10_000)
                .reading_declared_text(declared.clone());
            std::iter::from_fn(|| stream.next_change())
                .map(Result::unwrap)
                .collect()
        };
        let (old, new) = (read("old"), read("new"));
        assert_eq!(same(&old, &new), Vec::<String>::new());
        let day = |t: &str| RivetValue::Bytes(t.as_bytes().to_vec());
        let last = new[new.len() - 3].after.as_ref().unwrap();
        assert_eq!(*last.last().unwrap(), day("infinity"));
    }

    /// `(type at the write, type at the run, literals)`: values the type now holds, and the server's cast of each is what a run delivers.
    const RETYPED: &[(&str, &str, &[&str])] = &[
        ("int4", "int8", &["7"]),
        ("int4", "text", &["7"]),
        ("numeric(10,2)", "numeric(12,4)", &["1.50", "NaN"]),
        ("numeric(12,4)", "numeric(10,2)", &["1.2355", "NaN"]),
        ("numeric", "numeric(4,-1)", &["125"]),
        ("numeric", "text", &["1.500"]),
        ("float8", "numeric(10,3)", &["0.1"]),
        ("bool", "text", &["t"]),
        ("date", "text", &["2024-02-29", "infinity"]),
        ("date", "timestamptz", &["2024-02-29"]),
        ("time", "text", &["03:04:05.5"]),
        ("time(6)", "time(2)", &["03:04:05.123456", "03:04:05"]),
        ("timetz", "timetz(1)", &["03:04:05.123456+03"]),
        ("timestamp", "timestamp(3)", &["2024-01-02 03:04:05.123456"]),
        (
            "timestamptz",
            "timestamptz(0)",
            &["2024-01-02 03:04:05.6+03"],
        ),
        ("timestamptz", "text", &["2024-01-02 03:04:05.6+03"]),
        ("interval", "text", &["1 year 2 days 03:04:05"]),
        ("interval", "interval(0)", &["03:04:05.6"]),
        ("uuid", "text", &["11111111-2222-3333-4444-555555555555"]),
        ("bytea", "text", &["\\x6162"]),
        ("jsonb", "text", &["{\"b\": 1.50}"]),
        ("inet", "text", &["10.0.0.1"]),
        ("int4[]", "text[]", &["{1,NULL}"]),
        ("text[]", "varchar(3)[]", &["{abc,NULL}"]),
        ("text", "int4", &["007"]),
        ("text", "date", &["2024-02-29"]),
        ("text", "jsonb", &["{\"b\":1,\"a\":2}"]),
        ("text", "varchar(3)", &["abc", "\u{e9}\u{e9}\u{e9}"]),
        ("varchar(9)", "char(4)", &["ab"]),
        ("char(4)", "text", &["ab"]),
        ("bit(4)", "varbit", &["0101"]),
        ("varbit", "varbit(4)", &["0101"]),
        ("varbit", "bit(4)", &["0101"]),
        ("int4", "bit(8)", &["5"]),
        ("text", "pgo_mood", &["sad"]),
        ("pgo_mood", "text", &["very happy"]),
        ("int4", "pgo_int", &["7"]),
    ];

    /// `(type at the write, type at the run, literal)`: values an ALTER with no USING of its own stops on.
    const HELD_NO_LONGER: &[(&str, &str, &str)] = &[
        ("text", "varchar(3)", "abcd"),
        ("varchar(9)", "varchar(3)", "abcd"),
        ("text", "char(3)", "abcd"),
        ("text[]", "varchar(3)[]", "{abcd}"),
        ("varbit", "varbit(3)", "0101"),
        ("bit(4)", "bit(3)", "0101"),
        ("text", "int4", "seven"),
        ("text", "pgo_mood", "glad"),
        ("int8", "int4", "9223372036854775807"),
        ("numeric", "numeric(3,1)", "1234"),
    ];

    /// The one cell `v` of an image.
    fn v_of(names: Option<&Arc<[String]>>, image: Option<&Vec<RivetValue>>) -> Option<RivetValue> {
        let at = names?.iter().position(|n| n == "v")?;
        image?.get(at).cloned()
    }

    /// Live: a change written before an ALTER COLUMN holds the value the server's cast makes of it, in both images, both readers, any peek size and either mode; one written after it by that cast is the measure.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_value_written_before_a_retype_is_the_one_the_server_casts_it_to() {
        let mut ddl = USER_TYPES.to_string();
        let mut names = Vec::new();
        for (i, (from, _, _)) in RETYPED.iter().enumerate() {
            ddl.push_str(&format!(
                "CREATE TABLE t{i} (id int PRIMARY KEY, v {from}); ALTER TABLE t{i} REPLICA IDENTITY FULL;"
            ));
            names.push(format!("public.t{i}"));
        }
        let mut p = Pair::new("retyped", &ddl, &names.join(", "));
        for (i, (from, to, values)) in RETYPED.iter().enumerate() {
            for (id, v) in values.iter().enumerate() {
                let lit = v.replace('\'', "''");
                p.client
                    .batch_execute(&format!(
                        "INSERT INTO t{i} VALUES ({id}, '{lit}'::{from}); UPDATE t{i} SET v = v WHERE id = {id};"
                    ))
                    .unwrap_or_else(|e| panic!("{from} {v}: {e:?}"));
            }
            p.client
                .batch_execute(&format!(
                    "ALTER TABLE t{i} ALTER v TYPE {to} USING v::{to}; UPDATE t{i} SET v = v;"
                ))
                .unwrap_or_else(|e| panic!("{from} to {to}: {e:?}"));
        }
        let tables: Vec<&str> = names.iter().map(String::as_str).collect();
        for side in ["old", "new"] {
            let slot = format!("{}_{side}", p.db);
            let mut reads: Vec<Vec<ChangeEvent>> =
                [DrainMode::Continuous, DrainMode::BoundedAtOpen]
                    .into_iter()
                    .map(|mode| {
                        let mut stream = open_at(&p.url, &slot, &tables, 10_000, mode).unwrap();
                        std::iter::from_fn(|| stream.next_change())
                            .map(Result::unwrap)
                            .collect()
                    })
                    .collect();
            reads.push(p.drain(side, &tables, 3));
            for (n, read) in reads.iter().enumerate() {
                let mut of: std::collections::BTreeMap<String, Vec<String>> =
                    std::collections::BTreeMap::new();
                for ev in read {
                    assert_eq!((&ev.poison, &ev.before_poison), (&None, &None), "{ev:?}");
                    let id = &ev.after.as_ref().unwrap()[0];
                    let cells = of.entry(format!("{} {id:?}", ev.table)).or_default();
                    let both = [
                        v_of(ev.image_names.as_ref(), ev.after.as_ref()),
                        v_of(ev.before_names.as_ref(), ev.before.as_ref()),
                    ];
                    cells.extend(both.iter().flatten().map(|c| format!("{c:?}")));
                }
                let rows: usize = RETYPED.iter().map(|(_, _, v)| v.len()).sum();
                assert_eq!(of.len(), rows, "{side} read {n}");
                for (row, cells) in of {
                    assert!(
                        cells.len() == 5 && cells.iter().all(|c| Some(c) == cells.last()),
                        "{side} read {n}: {row}: {cells:?}"
                    );
                }
            }
        }
    }

    /// Live: a value the column's type now does not hold is refused in the image that has it, in both readers, and the change after it is read.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_value_the_type_now_does_not_hold_is_refused_in_both_readers() {
        let mut ddl = USER_TYPES.to_string();
        let mut names = Vec::new();
        for (i, (from, _, _)) in HELD_NO_LONGER.iter().enumerate() {
            ddl.push_str(&format!(
                "CREATE TABLE t{i} (id int PRIMARY KEY, v {from}); ALTER TABLE t{i} REPLICA IDENTITY FULL;"
            ));
            names.push(format!("public.t{i}"));
        }
        let mut p = Pair::new("held_no_longer", &ddl, &names.join(", "));
        for (i, (from, to, v)) in HELD_NO_LONGER.iter().enumerate() {
            p.client
                .batch_execute(&format!(
                    "INSERT INTO t{i} VALUES (1, '{v}'::{from}); UPDATE t{i} SET v = NULL; \
                     ALTER TABLE t{i} ALTER v TYPE {to} USING v::{to}; INSERT INTO t{i} VALUES (2, NULL);"
                ))
                .unwrap_or_else(|e| panic!("{from} to {to}: {e:?}"));
        }
        let tables: Vec<&str> = names.iter().map(String::as_str).collect();
        for side in ["old", "new"] {
            let read = p.drain(side, &tables, 10_000);
            assert_eq!(read.len(), HELD_NO_LONGER.len() * 3, "{side}");
            for (three, case) in read.chunks(3).zip(HELD_NO_LONGER) {
                let [insert, update, next] = three else {
                    panic!("{case:?}")
                };
                let why = insert
                    .poison
                    .as_ref()
                    .unwrap_or_else(|| panic!("{side} {case:?}"));
                assert!(
                    why.contains("alter the column back")
                        && why.contains("`v`") | why.contains("v ("),
                    "{side} {case:?}: {why}"
                );
                assert!(
                    update.poison.is_none() && update.before_poison.is_some(),
                    "{side} {case:?}: {update:?}"
                );
                assert!(next.poison.is_none() && next.before_poison.is_none());
            }
        }
    }

    /// Live: an unbounded run says the type each cell has, a bounded one does not; a cell written before a retype has the type it was cast to.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_an_unbounded_run_names_the_type_each_cell_has() {
        let ddl = "CREATE TABLE k (id int PRIMARY KEY, v int, w text); ALTER TABLE k REPLICA IDENTITY DEFAULT;";
        let mut p = Pair::new("types_said", ddl, "public.k");
        p.client
            .batch_execute(
                "INSERT INTO k VALUES (1, 5, 'a'); ALTER TABLE k ALTER v TYPE numeric(9,2);",
            )
            .unwrap();
        p.client
            .batch_execute("INSERT INTO k VALUES (2, 5.25, 'b'); DELETE FROM k WHERE id = 1")
            .unwrap();
        for (mode, said) in [
            (DrainMode::BoundedAtOpen, false),
            (DrainMode::Continuous, true),
        ] {
            let slot = format!("{}_new", p.db);
            let mut stream = open_at(&p.url, &slot, &["public.k"], 100, mode).unwrap();
            let types: Vec<Option<Vec<String>>> = std::iter::from_fn(|| stream.next_change())
                .map(|ev| ev.unwrap())
                .map(|ev| {
                    let types = ev.image_types.map(|t| t.to_vec());
                    let names = ev.image_names.map(|n| n.len());
                    assert!(types.is_none() || types.as_ref().map(Vec::len) == names);
                    types
                })
                .collect();
            let numeric = format!("1700:{}", (9 << 16) + 2 + 4);
            let want = [
                vec!["23:-1", &numeric, "25:-1"],
                vec!["23:-1", &numeric, "25:-1"],
                vec!["23:-1"],
            ]
            .map(|t| said.then(|| t.iter().map(|t| t.to_string()).collect::<Vec<_>>()));
            assert_eq!(types, want, "{mode:?}");
        }
    }

    /// Live: the statements a drain sends do not grow with the rows, whatever their types, except one rendering per thousand distinct values only the server can print.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_the_statements_of_a_drain_do_not_grow_with_its_rows() {
        let ddl =
            "CREATE DOMAIN dint AS int; CREATE TABLE k (id int PRIMARY KEY, v dint, ip inet);";
        let commits = "SELECT xact_commit FROM pg_stat_database WHERE datname = current_database()";
        let mut seen = Vec::new();
        for rows in [20, 2_000] {
            let mut p = Pair::new("reads", ddl, "public.k");
            p.client
                .batch_execute(&format!(
                    "INSERT INTO k SELECT i, i, '10.0.0.1' FROM generate_series(1, {rows}) i"
                ))
                .unwrap();
            let settled = |c: &mut Client| -> i64 {
                std::thread::sleep(std::time::Duration::from_millis(1_500));
                c.query_one(commits, &[]).unwrap().get(0)
            };
            let from = settled(&mut p.client);
            assert_eq!(p.drain("new", &["public.k"], 10_000).len(), rows);
            seen.push(settled(&mut p.client) - from);
        }
        assert!(
            seen[1] - seen[0] <= 20,
            "a hundred times the rows: {seen:?}"
        );
    }

    /// Live: a backlog of many full peeks is read to its end, and without an acknowledgement the drain ends after what one peek holds instead of reading it again for ever.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_backlog_of_full_peeks_is_read_to_its_end() {
        let ddl = "CREATE TABLE k (id int PRIMARY KEY);";
        let mut p = Pair::new("peeks", ddl, "public.k");
        for id in 0..10 {
            p.client
                .batch_execute(&format!("INSERT INTO k VALUES ({id})"))
                .unwrap();
        }
        for mode in [DrainMode::BoundedAtOpen, DrainMode::Continuous] {
            let slot = format!("{}_new", p.db);
            let mut unacked = open_at(&p.url, &slot, &["public.k"], 4, mode).unwrap();
            let seen = std::iter::from_fn(|| unacked.next_change()).take(20);
            let ids: Vec<_> = seen.map(|ev| ev.unwrap().after).collect();
            assert!((1..10).contains(&ids.len()), "{mode:?}: {ids:?}");
        }
        let left = left(&mut p.open("new", &["public.k"], 4));
        assert_eq!(left.len(), 10);
    }

    /// Live: traffic of other tables still moves the slot past itself, alone or after a delivered change and a logical message.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_foreign_traffic_alone_moves_the_slot() {
        let ddl = "CREATE TABLE k (id int PRIMARY KEY); CREATE TABLE other (id int);";
        let mut p = Pair::new("foreign", ddl, "public.k");
        let fill = "INSERT INTO other SELECT generate_series(1, 1000)";
        let own = "INSERT INTO k SELECT count(*) FROM k";
        let note = "SELECT pg_logical_emit_message(false, 'app', 'note'), txid_current()";
        for (mode, writes) in [
            (DrainMode::BoundedAtOpen, vec![fill]),
            (DrainMode::Continuous, vec![fill]),
            (DrainMode::BoundedAtOpen, vec![own, note, fill]),
            (DrainMode::Continuous, vec![own, note, fill]),
        ] {
            for sql in &writes {
                p.client.batch_execute(sql).unwrap();
            }
            let end: String = p
                .client
                .query_one("SELECT pg_current_wal_lsn()::pg_catalog.text", &[])
                .unwrap()
                .get(0);
            let mut stream = PgChangeStream::open(
                &p.url,
                &format!("{}_new", p.db),
                PriorRun::default(),
                None,
                PeekBound::Sized(100),
                mode,
                &["public.k".to_string()],
                None,
                None,
                None,
            )
            .unwrap();
            let mut delivered = 0;
            while let Some(change) = stream.next_change() {
                stream.ack(&change.unwrap().position).unwrap();
                delivered += 1;
            }
            assert_eq!(delivered, writes.len() / 3, "{mode:?}");
            drop(stream);
            let at = p.confirmed("new");
            assert!(
                at >= parse_lsn(&end).unwrap(),
                "{mode:?} {writes:?}: {at:X} < {end}"
            );
        }
    }

    /// Live: changes older than the publication are refused as a log gap, never skipped, and the slot stays where it was.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_change_older_than_the_publication_is_a_log_gap() {
        let mut p = Pair::new("gap", "CREATE TABLE k (id int PRIMARY KEY);", "public.k");
        let publication = format!("{}_new", p.db);
        p.client
            .batch_execute(&format!("DROP PUBLICATION {publication}"))
            .unwrap();
        p.client.batch_execute("INSERT INTO k VALUES (1)").unwrap();
        p.client
            .batch_execute(&format!(
                "CREATE PUBLICATION {publication} FOR TABLE public.k"
            ))
            .unwrap();
        p.client.batch_execute("INSERT INTO k VALUES (2)").unwrap();
        let at = p.confirmed("new");
        let mut stream = p.open("new", &["public.k"], 100);
        let err = stream.next_change().unwrap().unwrap_err();
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_SOURCE_CDC_LOG_GAP"),
            "{err:#}"
        );
        drop(stream);
        assert_eq!(p.confirmed("new"), at);
    }

    /// Live: a value whose type was dropped after the write is refused, and a TRUNCATE is refused after the changes before it.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_dropped_type_and_a_truncate_are_refused() {
        let ddl = "CREATE DOMAIN gone AS bytea; CREATE TABLE k (id int PRIMARY KEY, v gone);";
        let mut p = Pair::new("gone", ddl, "public.k");
        for sql in [
            "INSERT INTO k VALUES (1, '\\x01')",
            "ALTER TABLE k ALTER v TYPE bytea",
            "DROP DOMAIN gone",
            "TRUNCATE k",
        ] {
            p.client.batch_execute(sql).unwrap();
        }
        let mut stream = p.open("new", &["public.k"], 100);
        let first = stream.next_change().unwrap().unwrap();
        assert!(
            first.poison.as_ref().is_some_and(|w| w.contains("dropped")),
            "{first:?}"
        );
        stream.ack(&first.position).unwrap();
        let err = stream.next_change().unwrap().unwrap_err();
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_SOURCE_CDC_TRUNCATED"),
            "{err:#}"
        );
    }

    const PREREQUISITE: &str = "RIVET_SOURCE_CDC_PREREQUISITE";

    /// The SQL statements `text` prints, each complete: no placeholder is left for the reader to fill in.
    fn printed(text: &str) -> Vec<String> {
        let sql: Vec<String> = text
            .split('`')
            .skip(1)
            .step_by(2)
            .filter(|s| {
                ["SELECT ", "ALTER ", "CREATE ", "DROP "]
                    .iter()
                    .any(|verb| s.starts_with(verb))
            })
            .map(str::to_string)
            .collect();
        assert!(!sql.is_empty(), "no statement in {text}");
        for s in &sql {
            assert!(!s.contains("...") && !s.contains('<'), "{s} in {text}");
        }
        sql
    }

    /// The stream's first refusal: its error, or why a change may not be written.
    fn first_refusal(stream: &mut PgChangeStream) -> String {
        loop {
            match stream.next_change().expect("the stream refuses") {
                Ok(ev) => {
                    if let Some(why) = ev.poison {
                        return why;
                    }
                }
                Err(e) => return format!("{e:#}"),
            }
        }
    }

    /// Live: every statement a refused `pgoutput` stream prints runs as printed and does what the refusal asks.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_every_statement_a_refusal_prints_runs_as_printed() {
        let ddl = "CREATE DOMAIN gone AS bytea; CREATE TABLE k (id int PRIMARY KEY, big text, v gone); \
                   ALTER TABLE k ALTER big SET STORAGE EXTERNAL;";
        let dropped =
            "SELECT NOT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = '@')";
        for (tag, change, done) in [
            (
                "toast",
                "INSERT INTO k VALUES (1, repeat('x', 9000)); UPDATE k SET v = '\\x01'",
                "SELECT relreplident = 'f' FROM pg_class WHERE relname = 'k'",
            ),
            (
                "gone",
                "INSERT INTO k VALUES (1, 'x', '\\x01'); ALTER TABLE k ALTER v TYPE bytea; DROP DOMAIN gone",
                dropped,
            ),
            (
                "gap",
                "DROP PUBLICATION @; INSERT INTO k VALUES (1); CREATE PUBLICATION @ FOR TABLE k",
                dropped,
            ),
            (
                "truncate",
                "BEGIN; TRUNCATE k; INSERT INTO k VALUES (6); COMMIT; INSERT INTO k VALUES (7)",
                "SELECT true",
            ),
        ] {
            let mut p = Pair::new(&format!("runs_{tag}"), ddl, "public.k");
            let slot = format!("{}_new", p.db);
            for sql in change.split("; ") {
                p.client.batch_execute(&sql.replace('@', &slot)).unwrap();
            }
            let mut stream = p.open("new", &["public.k"], 100);
            let text = first_refusal(&mut stream);
            drop(stream);
            let ran = printed(&text);
            assert_eq!(ran.len(), 1, "{tag}: {text}");
            p.client
                .batch_execute(&ran[0])
                .unwrap_or_else(|e| panic!("{tag}: {} : {e:?}", ran[0]));
            let did = p.client.query_one(&done.replace('@', &slot), &[]);
            assert!(did.unwrap().get::<_, bool>(0), "{tag}: {}", ran[0]);
            if tag == "truncate" {
                let got = p.drain("new", &["public.k"], 100);
                let ids: Vec<_> = got.iter().map(|e| &e.after.as_ref().unwrap()[0]).collect();
                assert_eq!(
                    ids,
                    [&RivetValue::Int(7)],
                    "only the truncating transaction is passed"
                );
            }
        }
    }

    /// Live: the checks of a slot over many tables read the table list for the captured tables only, not for every table of the database.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_the_checks_of_a_slot_do_not_read_the_whole_table_list() {
        let tables: Vec<String> = (0..20).map(|i| format!("public.k{i}")).collect();
        let ddl: String = tables
            .iter()
            .map(|t| format!("CREATE TABLE {t} (id int PRIMARY KEY);"))
            .collect();
        let mut p = Pair::new("pub_cost", &ddl, &tables.join(", "));
        let slot = format!("{}_new", p.db);
        let at = SlotRef {
            slot: &slot,
            publication: &slot,
            tables: &tables,
            export_args: None,
        };
        p.client.batch_execute("ANALYZE pg_class; BEGIN").unwrap();
        let read = |client: &mut Client| {
            let table_list = "SELECT pg_stat_get_xact_tuples_returned('pg_class'::regclass)";
            client.query_one(table_list, &[]).unwrap().get::<_, i64>(0)
        };
        let before = read(&mut p.client);
        publication::publish_for_a_slot_in_use(&mut p.client, at, &mut TableNames::default())
            .unwrap();
        let checked = read(&mut p.client);
        PgChangeStream::old_images_on(&mut p.client, &tables).unwrap();
        let imaged = read(&mut p.client);
        p.client.batch_execute("COMMIT").unwrap();
        assert_eq!(
            (checked - before, imaged - checked),
            (0, 0),
            "rows of the table list read by a scan of all of it"
        );
    }

    /// Live: an open and the check before it each look the captured names up in one statement, over a slot in use and over one they make.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_an_open_and_its_check_look_the_table_names_up_in_one_statement() {
        use crate::source::postgres::table_names::LOOKUPS;
        let ddl = "CREATE TABLE k (id int PRIMARY KEY); CREATE TABLE b (id int PRIMARY KEY);";
        let p = Pair::new("names", ddl, "public.k, public.b");
        let tables = ["k".to_string(), "public.b".to_string()];
        for side in ["old", "new", "made", "made"] {
            let slot = format!("{}_{side}", p.db);
            let at = SlotRef {
                slot: &slot,
                publication: &slot,
                tables: &tables,
                export_args: None,
            };
            LOOKUPS.set((0, 0));
            crate::source::postgres::cdc::slot::refuse_an_unpublished_table(
                crate::source::engine_interface::SourceLink::alone(&p.url, None),
                at,
            )
            .unwrap();
            assert_eq!(LOOKUPS.replace((0, 0)), (2, 1), "{side}: the check");
            drop(
                open_at(
                    &p.url,
                    &slot,
                    &["k", "public.b"],
                    100,
                    DrainMode::BoundedAtOpen,
                )
                .unwrap(),
            );
            assert_eq!(LOOKUPS.get(), (2, 1), "{side}: the open");
        }
    }

    /// Live: every statement about a publication that a refused open prints runs as printed, and the open is refused no more.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_every_publication_statement_a_refusal_prints_runs_as_printed() {
        let ddl = "CREATE TABLE k (id int PRIMARY KEY); CREATE TABLE b (id int PRIMARY KEY);";
        let mut p = Pair::new("runs_pub", ddl, "public.k");
        let slot = format!("{}_new", p.db);
        let tables = ["public.k".to_string()];
        let at = SlotRef {
            slot: &slot,
            publication: "The Pub",
            tables: &tables,
            export_args: None,
        };
        for made in ["", "FOR TABLE b", "FOR TABLE b WITH (publish = 'insert')"] {
            if !made.is_empty() {
                p.client
                    .batch_execute(&format!("CREATE PUBLICATION \"The Pub\" {made}"))
                    .unwrap();
            }
            let err = publication::publish_for_a_slot_in_use(
                &mut p.client,
                at,
                &mut TableNames::default(),
            )
            .unwrap_err();
            for sql in printed(&format!("{err:#}")) {
                p.client
                    .batch_execute(&sql)
                    .unwrap_or_else(|e| panic!("{made}: {sql} : {e:?}"));
            }
            publication::publish_for_a_slot_in_use(&mut p.client, at, &mut TableNames::default())
                .unwrap();
            p.client
                .batch_execute("DROP PUBLICATION \"The Pub\"")
                .unwrap();
        }
        drop(p.made(&["public.k"]).unwrap());
        p.client
            .batch_execute("DROP TABLE k; CREATE TABLE k (id int PRIMARY KEY)")
            .unwrap();
        let text = refused(p.made(&["public.k"]), "RIVET_SOURCE_CDC_LOG_GAP");
        for sql in printed(&text) {
            p.client.batch_execute(&sql).unwrap();
        }
        assert_eq!(p.made_objects().0, None);
        let made = format!("{}_made", p.db);
        let set_role = "CREATE ROLE runs_pub_guest; SET ROLE runs_pub_guest";
        p.client.batch_execute(set_role).unwrap();
        let kept = publication::drop_ours(&mut p.client, &made).unwrap_err();
        p.client
            .batch_execute("RESET ROLE; DROP ROLE runs_pub_guest")
            .unwrap();
        for sql in printed(&format!("{kept:#}")) {
            p.client.batch_execute(&sql).unwrap();
        }
        assert_eq!(p.made_objects(), (None, None));
    }

    /// Live: a new slot is a `pgoutput` one with a publication of the captured tables, and dropping the slot drops both.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_new_slot_is_read_through_a_publication_of_its_own() {
        let ddl = "CREATE TABLE a (id int PRIMARY KEY); CREATE TABLE b (id int PRIMARY KEY); CREATE TABLE kid () INHERITS (a); CREATE MATERIALIZED VIEW m AS SELECT 1 AS id;";
        let mut p = Pair::new("made", ddl, "public.a");
        drop(p.made(&["public.a", "b"]).unwrap());
        assert_eq!(
            p.made_objects(),
            (Some("pgoutput".into()), Some("a,b".into()))
        );
        for sql in [
            "INSERT INTO a VALUES (1)",
            "UPDATE b SET id = 1",
            "INSERT INTO b VALUES (1)",
            "DELETE FROM b",
        ] {
            p.client.batch_execute(sql).unwrap();
        }
        let got = left(&mut p.made(&["public.a", "b"]).unwrap());
        assert_eq!(
            got,
            [
                ("a".to_string(), ChangeOp::Insert),
                ("b".to_string(), ChangeOp::Insert),
                ("b".to_string(), ChangeOp::Delete),
            ]
        );
        cdc::slot::drop_slot(&p.url, &format!("{}_made", p.db), None).unwrap();
        assert_eq!(p.made_objects(), (None, None));
        drop(p.made(&["public.m"]).unwrap());
        assert_eq!(p.made_objects(), (Some("test_decoding".into()), None));
    }

    /// Live: a stored generated column arrives with its value over the slot rivet makes, the server's own identity of a table keyed by it included; a publication that leaves it out is refused before a read.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_stored_generated_column_arrives_with_its_value() {
        let ddl = "CREATE TABLE k (id int NOT NULL, x int GENERATED ALWAYS AS (id * 10) STORED PRIMARY KEY);";
        let mut p = Pair::new("gencol", ddl, "public.k");
        let sends = server_version_num(&mut p.client).unwrap() >= 180_000;
        let slot = format!("{}_new", p.db);
        let opened = open_at(&p.url, &slot, &["public.k"], 100, DrainMode::BoundedAtOpen);
        let said = refused(opened, PREREQUISITE);
        assert!(said.contains("public.k.x"), "{said}");
        assert_eq!(said.contains("ALTER PUBLICATION"), sends, "{said}");
        p.client
            .batch_execute(&format!("DROP PUBLICATION {slot}"))
            .unwrap();
        drop(p.made(&["public.k"]).unwrap());
        let (plugin, published) = p.made_objects();
        let want = if sends { "pgoutput" } else { "test_decoding" };
        assert_eq!(plugin.as_deref(), Some(want));
        assert_eq!(published.is_some(), sends);
        for sql in [
            "INSERT INTO k VALUES (1)",
            "UPDATE k SET id = 2",
            "DELETE FROM k",
        ] {
            p.client.batch_execute(sql).unwrap();
        }
        let mut stream = p.made(&["public.k"]).unwrap();
        let changes: Vec<ChangeEvent> = std::iter::from_fn(|| stream.next_change())
            .map(Result::unwrap)
            .collect();
        for (change, value) in changes.iter().zip([10, 20, 20]) {
            let row = if change.op == ChangeOp::Delete {
                &change.before
            } else {
                &change.after
            };
            assert!(
                format!("{row:?}").contains(&format!("({value})")),
                "{change:?}"
            );
        }
        assert_eq!(changes.len(), 3, "{changes:?}");
    }

    /// Live: a table whose UPDATE a publication would break is not published, and nothing is created until it has an identity.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_table_with_no_replica_identity_is_not_published() {
        let ddl = "CREATE TABLE k (id int PRIMARY KEY); CREATE TABLE keyless (id int); INSERT INTO keyless VALUES (1);";
        let mut p = Pair::new("keyless", ddl, "public.k");
        let text = refused(p.made(&["public.k", "public.keyless"]), PREREQUISITE);
        assert_eq!(p.made_objects(), (None, None));
        p.client
            .batch_execute("UPDATE keyless SET id = 2")
            .expect("the application still writes");
        p.client
            .batch_execute(&quoted_after(&text, "Run `"))
            .unwrap();
        let mut stream = p.made(&["public.k", "public.keyless"]).unwrap();
        p.client
            .batch_execute("UPDATE keyless SET id = 3")
            .expect("the application still writes");
        assert_eq!(left(&mut stream), []);
        drop(stream);
        let got = left(&mut p.made(&["public.k", "public.keyless"]).unwrap());
        assert_eq!(got, [("keyless".to_string(), ChangeOp::Update)]);
    }

    /// Live: an account that may not publish is told the statement, and runs once somebody else has run it.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_an_account_that_may_not_publish_is_told_the_statement() {
        let mut p = Pair::new("rights", "CREATE TABLE k (id int PRIMARY KEY);", "public.k");
        let role = format!("{}_role", p.db);
        p.client
            .batch_execute(&format!(
                "CREATE ROLE {role} LOGIN REPLICATION PASSWORD 'r'; GRANT SELECT ON k TO {role}"
            ))
            .unwrap();
        let url = p.url.replacen("rivet:rivet@", &format!("{role}:r@"), 1);
        let slot = format!("{}_made", p.db);
        let open = || open_at(&url, &slot, &["public.k"], 100, DrainMode::BoundedAtOpen);
        let text = refused(open(), PREREQUISITE);
        assert_eq!(p.made_objects(), (None, None));
        p.client
            .batch_execute(&quoted_after(&text, "Have an account"))
            .unwrap();
        drop(open().unwrap());
        p.client.batch_execute("INSERT INTO k VALUES (1)").unwrap();
        assert_eq!(
            left(&mut open().unwrap()),
            [("k".to_string(), ChangeOp::Insert)]
        );
        p.client
            .batch_execute(&format!("DROP OWNED BY {role}; DROP ROLE {role}"))
            .unwrap();
    }

    /// Live: a table captured later joins the publication, and the open waits for a transaction that wrote to it before that.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_table_captured_later_joins_after_its_open_writers() {
        let ddl = "CREATE TABLE a (id int PRIMARY KEY); CREATE TABLE b (id int PRIMARY KEY);";
        let mut p = Pair::new("later", ddl, "public.a");
        drop(p.made(&["public.a"]).unwrap());
        let mut writer = Client::connect(&p.url, NoTls).unwrap();
        writer
            .batch_execute("BEGIN; INSERT INTO b VALUES (1)")
            .unwrap();
        let ending = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_secs(2));
            writer.batch_execute("COMMIT").unwrap();
        });
        let stream = p.made(&["public.a", "public.b"]).unwrap();
        let visible: i64 = p
            .client
            .query_one("SELECT count(*) FROM b", &[])
            .unwrap()
            .get(0);
        assert_eq!(visible, 1, "a baseline read after the open sees the row");
        drop(stream);
        ending.join().unwrap();
        p.client.batch_execute("INSERT INTO b VALUES (2)").unwrap();
        let got = left(&mut p.made(&["public.a", "public.b"]).unwrap());
        assert_eq!(got, [("b".to_string(), ChangeOp::Insert)]);
    }

    /// Live: a writer older than the publication that does not end stops the open with its prerequisite code.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_writer_that_never_ends_is_refused_after_the_wait() {
        let ddl = "CREATE TABLE a (id int PRIMARY KEY); CREATE TABLE b (id int PRIMARY KEY);";
        let mut p = Pair::new("waits", ddl, "public.a");
        let mut writer = Client::connect(&p.url, NoTls).unwrap();
        writer
            .batch_execute("BEGIN; INSERT INTO b VALUES (1)")
            .unwrap();
        p.client
            .batch_execute("CREATE PUBLICATION late FOR TABLE b")
            .unwrap();
        let limit = std::time::Duration::from_millis(500);
        let err = publication::wait_for_older_writers(&mut p.client, "late", limit).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_CDC_PREREQUISITE", 1);
        writer.batch_execute("ROLLBACK").unwrap();
        publication::wait_for_older_writers(&mut p.client, "late", limit).unwrap();
    }

    /// Live: a captured table dropped and created again has left the publication, which every kind of open refuses and a new slot repairs.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_captured_table_that_left_the_publication_is_a_log_gap() {
        const GAP: &str = "RIVET_SOURCE_CDC_LOG_GAP";
        let ddl = "CREATE TABLE a (id int PRIMARY KEY); CREATE TABLE b (id int PRIMARY KEY);";
        let mut p = Pair::new("left", ddl, "public.a");
        let slot = format!("{}_made", p.db);
        let mut endless =
            open_at(&p.url, &slot, &["public.b"], 100, DrainMode::Continuous).unwrap();
        p.client
            .batch_execute(
                "DROP TABLE b; CREATE TABLE b (id int PRIMARY KEY); INSERT INTO b VALUES (1)",
            )
            .unwrap();
        let err = endless.next_change().unwrap().unwrap_err();
        assert_eq!(crate::error::error_code(&err), Some(GAP), "{err:#}");
        drop(endless);
        let text = refused(p.made(&["public.b"]), GAP);
        p.client
            .batch_execute(&quoted_after(&text, "drop the slot"))
            .unwrap();
        drop(p.made(&["public.b"]).unwrap());
        p.client.batch_execute("INSERT INTO b VALUES (2)").unwrap();
        let got = left(&mut p.made(&["public.b"]).unwrap());
        assert_eq!(got, [("b".to_string(), ChangeOp::Insert)]);
    }

    /// Live: a partition only its parent puts in a publication is refused, since rows written between a detach and an attach would be lost; the statement in the refusal repairs it.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_partition_published_through_its_parent_only_is_refused() {
        let ddl = "CREATE TABLE k (id int PRIMARY KEY) PARTITION BY RANGE (id); \
                   CREATE TABLE k1 PARTITION OF k FOR VALUES FROM (0) TO (100);";
        let mut p = Pair::new("byparent", ddl, "public.k1");
        let name = format!("{}_made", p.db);
        p.client
            .batch_execute(&format!("CREATE PUBLICATION {name} FOR TABLE k"))
            .unwrap();
        let text = refused(p.made(&["public.k1"]), PREREQUISITE);
        p.client
            .batch_execute(&quoted_after(&text, "It needs"))
            .unwrap();
        drop(p.made(&["public.k1"]).unwrap());
        for statement in [
            "ALTER TABLE k DETACH PARTITION k1",
            "INSERT INTO k1 VALUES (1)",
            "ALTER TABLE k ATTACH PARTITION k1 FOR VALUES FROM (0) TO (100)",
            "INSERT INTO k VALUES (2)",
        ] {
            p.client.batch_execute(statement).unwrap();
        }
        let got = left(&mut p.made(&["public.k1"]).unwrap());
        assert_eq!(got, vec![("k1".to_string(), ChangeOp::Insert); 2]);
        if server_version_num(&mut p.client).unwrap() >= 150_000 {
            p.client
                .batch_execute(&format!(
                    "DROP PUBLICATION {name}; CREATE PUBLICATION {name} FOR TABLES IN SCHEMA public"
                ))
                .unwrap();
            let at = SlotRef {
                slot: &name,
                publication: &name,
                tables: &["public.k1".to_string()],
                export_args: None,
            };
            crate::source::postgres::publication::publish_for_a_slot_in_use(
                &mut p.client,
                at,
                &mut TableNames::default(),
            )
            .unwrap();
        }
    }

    /// Live: somebody else's publication is read when it sends every change, however wide, and refused, never altered, when it does not.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_publication_of_somebody_else_is_judged_and_not_altered() {
        let ddl =
            "CREATE TABLE a (id int PRIMARY KEY, v text); CREATE TABLE b (id int PRIMARY KEY);";
        let mut p = Pair::new("foreign", ddl, "public.a");
        let name = format!("{}_made", p.db);
        let version = server_version_num(&mut p.client).unwrap();
        let mut narrow = vec![
            ("FOR TABLE b", "it lacks public.a"),
            (
                "FOR TABLE a WITH (publish = 'insert')",
                "it does not publish",
            ),
        ];
        if version >= 150_000 {
            narrow.push(("FOR TABLE a (id)", "only some columns of public.a"));
            narrow.push(("FOR TABLE a WHERE (id > 5)", "only some rows of public.a"));
        }
        for (members, why) in narrow {
            p.client
                .batch_execute(&format!("CREATE PUBLICATION {name} {members}"))
                .unwrap();
            let before = p.made_objects();
            let text = refused(p.made(&["public.a"]), PREREQUISITE);
            assert!(text.contains(why), "{members}: {text}");
            assert_eq!(p.made_objects(), before, "{members}");
            p.client
                .batch_execute(&format!("DROP PUBLICATION {name}"))
                .unwrap();
        }
        p.client
            .batch_execute(&format!("CREATE PUBLICATION {name} FOR ALL TABLES"))
            .unwrap();
        drop(p.made(&["public.a"]).unwrap());
        assert_eq!(p.made_objects().0.as_deref(), Some("pgoutput"));
        cdc::slot::drop_slot(&p.url, &name, None).unwrap();
        assert_eq!(
            p.made_objects(),
            (None, Some("a,b".into())),
            "somebody else's publication stays"
        );
    }

    /// `move-slot` for one side of `p`, read through the publication `publication`.
    fn move_side(p: &mut Pair, side: &str, publication: &str, tables: &[&str]) -> Result<SlotMove> {
        let tables: Vec<String> = tables.iter().map(|t| t.to_string()).collect();
        let slot = format!("{}_{side}", p.db);
        let at = SlotRef {
            slot: &slot,
            publication,
            tables: &tables,
            export_args: None,
        };
        move_slot(&mut p.client, at)
    }

    /// Repeat the drain and `move-slot` of the old slot until it moves, `write` between them; what the drains delivered.
    fn move_when_ready(
        p: &mut Pair,
        publication: &str,
        write: impl Fn(&mut Client),
    ) -> Vec<ChangeEvent> {
        let mut seen = Vec::new();
        for _ in 0..40 {
            p.client.batch_execute("CHECKPOINT").unwrap();
            seen.extend(p.drain("old", &["public.k"], 100));
            write(&mut p.client);
            match move_side(p, "old", publication, &["public.k"]) {
                Ok(moved) => {
                    assert_eq!(moved, SlotMove::Moved);
                    return seen;
                }
                Err(e) => assert_eq!(crate::error::error_code(&e), Some(PREREQUISITE), "{e:#}"),
            }
        }
        panic!("the slot never moved");
    }

    /// The plugins of the slots a move of `side` touches: the slot's own and its holding slot's.
    fn plugins(p: &mut Pair, side: &str) -> [Option<String>; 2] {
        let slot = format!("{}_{side}", p.db);
        [holding_slot(&slot), slot].map(|name| {
            p.client
                .query_opt(
                    "SELECT plugin::pg_catalog.text FROM pg_replication_slots WHERE slot_name = $1",
                    &[&name],
                )
                .unwrap()
                .map(|r| r.get(0))
        })
    }

    /// `seen` is the insert of every row of `k`, once and in order.
    fn assert_every_row_once(p: &mut Pair, seen: &[ChangeEvent]) {
        let rows: i64 = p
            .client
            .query_one("SELECT count(*) FROM k", &[])
            .unwrap()
            .get(0);
        let ids: Vec<String> = seen
            .iter()
            .map(|e| format!("{:?}", e.after.as_ref().unwrap()[0]))
            .collect();
        let want: Vec<String> = (1..=rows)
            .map(|i| format!("{:?}", RivetValue::Int(i)))
            .collect();
        assert_eq!(ids, want);
    }

    const NEXT_ROW: &str = "INSERT INTO k SELECT coalesce(max(id), 0) + 1 FROM k";

    /// Live: an old slot is moved only when every unread change is newer than its publication, and every change is delivered once across the move.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_an_old_slot_moves_without_losing_or_repeating_a_change() {
        let mut p = Pair::new("move", "CREATE TABLE k (id int PRIMARY KEY);", "public.k");
        let publication = format!("{}_old", p.db);
        p.client.batch_execute(NEXT_ROW).unwrap();
        let err = move_side(&mut p, "old", &publication, &["public.k"]).unwrap_err();
        assert_eq!(
            crate::error::error_code(&err),
            Some(PREREQUISITE),
            "{err:#}"
        );
        assert!(format!("{err:#}").contains("written before it"), "{err:#}");
        assert_eq!(plugins(&mut p, "old"), [None, Some("test_decoding".into())]);
        let mut seen = move_when_ready(&mut p, &publication, |c| {
            c.batch_execute(NEXT_ROW).unwrap();
        });
        assert_eq!(plugins(&mut p, "old"), [None, Some("pgoutput".into())]);
        assert_eq!(
            move_side(&mut p, "old", &publication, &["public.k"]).unwrap(),
            SlotMove::Already
        );
        p.client.batch_execute(NEXT_ROW).unwrap();
        let after = p.drain("old", &["public.k"], 100);
        assert!(after.len() > 1, "a change was unread when the slot moved");
        seen.extend(after);
        assert_every_row_once(&mut p, &seen);
    }

    /// Live: a table that joined somebody else's publication through its schema after a change keeps the slot from moving.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_schema_published_later_holds_the_move_back() {
        let ddl = "CREATE TABLE k (id int PRIMARY KEY); CREATE SCHEMA other;";
        let mut p = Pair::new("schema", ddl, "public.k");
        if server_version_num(&mut p.client).unwrap() < 150_000 {
            return;
        }
        let name = format!("{}_schema", p.db);
        p.client
            .batch_execute(&format!(
                "CREATE PUBLICATION {name} FOR TABLES IN SCHEMA other"
            ))
            .unwrap();
        for _ in 0..3 {
            p.client.batch_execute(NEXT_ROW).unwrap();
            p.client.batch_execute("CHECKPOINT").unwrap();
            p.drain("old", &["public.k"], 100);
        }
        p.client.batch_execute(NEXT_ROW).unwrap();
        p.client
            .batch_execute(&format!(
                "ALTER PUBLICATION {name} ADD TABLES IN SCHEMA public"
            ))
            .unwrap();
        let err = move_side(&mut p, "old", &name, &["public.k"]).unwrap_err();
        assert!(format!("{err:#}").contains("written before it"), "{err:#}");
        assert_eq!(plugins(&mut p, "old"), [None, Some("test_decoding".into())]);
    }

    /// Live: a move killed after any of its steps is finished by the next one, and no stream starts over in between.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_killed_move_is_finished_by_the_next_one() {
        let mut p = Pair::new("killed", "CREATE TABLE k (id int PRIMARY KEY);", "public.k");
        let new = format!("{}_new", p.db);
        let held = holding_slot(&new);
        p.client.batch_execute(NEXT_ROW).unwrap();
        let copy = |p: &mut Pair| {
            p.client
                .execute(
                    "SELECT pg_copy_logical_replication_slot($1, $2, false, 'pgoutput')",
                    &[&new, &held],
                )
                .unwrap();
        };
        copy(&mut p);
        assert_eq!(
            move_side(&mut p, "new", &new, &["public.k"]).unwrap(),
            SlotMove::Moved
        );
        assert_eq!(plugins(&mut p, "new"), [None, Some("pgoutput".into())]);
        copy(&mut p);
        p.client
            .execute("SELECT pg_drop_replication_slot($1)", &[&new])
            .unwrap();
        let of_an_export = SlotRef {
            export_args: Some("-c rivet.yaml -e orders"),
            ..new.as_str().into()
        };
        let interrupted = check_for_an_interrupted_move(&mut p.client, of_an_export, false);
        let text = format!("{:#}", interrupted.unwrap_err());
        assert!(
            text.contains("`rivet state move-slot -c rivet.yaml -e orders`"),
            "{text}"
        );
        assert_eq!(plugins(&mut p, "new"), [Some("pgoutput".into()), None]);
        assert_eq!(
            move_side(&mut p, "new", &new, &["public.k"]).unwrap(),
            SlotMove::Moved
        );
        assert_eq!(plugins(&mut p, "new"), [None, Some("pgoutput".into())]);
        assert_eq!(p.drain("new", &["public.k"], 100).len(), 1);
        let old = format!("{}_old", p.db);
        p.client
            .execute(
                "SELECT pg_copy_logical_replication_slot($1, $2, false, 'pgoutput')",
                &[&old, &holding_slot(&old)],
            )
            .unwrap();
        let seen = move_when_ready(&mut p, &old, |_| {});
        assert_eq!(seen.len(), 1);
        assert_eq!(plugins(&mut p, "old"), [None, Some("pgoutput".into())]);
    }

    /// Live: a slot that cannot move is refused with nothing changed.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_slot_that_cannot_move_stays() {
        let ddl = "CREATE TABLE k (id int PRIMARY KEY); CREATE TABLE keyless (id int); CREATE MATERIALIZED VIEW m AS SELECT 1 AS id;";
        let mut p = Pair::new("stays", ddl, "public.k");
        let publication = format!("{}_old", p.db);
        let mut cases = vec![
            ("made", "public.k", "does not exist"),
            ("old", "public.m", "materialized view"),
            ("old", "public.keyless", "REPLICA IDENTITY FULL"),
        ];
        if server_version_num(&mut p.client).unwrap() >= 170_000 {
            let made = format!("{}_made", p.db);
            p.client
                .execute(
                    "SELECT pg_create_logical_replication_slot($1, 'test_decoding', false, false, true)",
                    &[&made],
                )
                .unwrap();
            cases[0] = ("made", "public.k", "failover slot");
        }
        for (side, table, why) in cases {
            let before = plugins(&mut p, side);
            let err = move_side(&mut p, side, &publication, &[table]).unwrap_err();
            assert_eq!(
                crate::error::error_code(&err),
                Some(PREREQUISITE),
                "{err:#}"
            );
            assert!(format!("{err:#}").contains(why), "{err:#}");
            assert_eq!(plugins(&mut p, side), before, "{table}");
        }
    }

    /// The address of a relay to the test server that closes the connection instead of passing on the `step`-th statement that copies, checks or drops a slot.
    fn cut_before(step: usize) -> std::net::SocketAddr {
        use std::io::{Read, Write};
        let listener = crate::test_stub::bind();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            for client in listener.incoming() {
                let mut client = client.unwrap();
                let mut server = std::net::TcpStream::connect("127.0.0.1:5434").unwrap();
                let (mut down, mut up) = (server.try_clone().unwrap(), client.try_clone().unwrap());
                std::thread::spawn(move || std::io::copy(&mut down, &mut up));
                let (mut buf, mut steps) = (vec![0; 65536], 0);
                while let Ok(n @ 1..) = client.read(&mut buf) {
                    let sent = String::from_utf8_lossy(&buf[..n]);
                    steps += usize::from(
                        ["pg_copy_logical", "DISTINCT confirmed", "pg_drop_repl"]
                            .iter()
                            .any(|part| sent.contains(part)),
                    );
                    if steps == step || server.write_all(&buf[..n]).is_err() {
                        break;
                    }
                }
                let _ = client.shutdown(std::net::Shutdown::Both);
                let _ = server.shutdown(std::net::Shutdown::Both);
            }
        });
        addr
    }

    /// Live: a move whose connection dies before any of its steps says what is left; the stream goes on or asks for the command, the next move finishes, and every change is delivered once.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_move_cut_at_any_step_is_finished_by_the_next_one() {
        let (text, new) = (Some("test_decoding"), Some("pgoutput"));
        for (step, left, why) in [
            (1, [None, text], "Nothing was moved"),
            (2, [new, text], "Nothing was moved"),
            (3, [new, text], "not known whether"),
            (4, [new, None], "The move is not finished"),
            (5, [new, new], "The move is not finished"),
            (6, [new, new], "is left over"),
        ] {
            let mut p = Pair::new("cut", "CREATE TABLE k (id int PRIMARY KEY);", "public.k");
            let slot = format!("{}_old", p.db);
            let tables = ["public.k".to_string()];
            let url = p
                .url
                .replace("127.0.0.1:5434", &cut_before(step).to_string());
            let mut seen = Vec::new();
            let cut = (0..40)
                .find_map(|_| {
                    p.client.batch_execute("CHECKPOINT").unwrap();
                    seen.extend(p.drain("old", &["public.k"], 100));
                    p.client.batch_execute(NEXT_ROW).unwrap();
                    let at = SlotRef {
                        slot: &slot,
                        publication: &slot,
                        tables: &tables,
                        export_args: None,
                    };
                    let err =
                        move_slot(&mut Client::connect(&url, NoTls).unwrap(), at).unwrap_err();
                    (crate::error::error_code(&err) != Some(PREREQUISITE)).then_some(err)
                })
                .expect("the move reaches its steps");
            assert!(format!("{cut:#}").contains(why), "{step}: {cut:#}");
            assert_eq!(
                plugins(&mut p, "old").each_ref().map(|s| s.as_deref()),
                left,
                "{step}"
            );
            p.client.batch_execute(NEXT_ROW).unwrap();
            if left[1].is_none() {
                let opened = open_at(&p.url, &slot, &["public.k"], 100, DrainMode::BoundedAtOpen);
                assert!(refused(opened, PREREQUISITE).contains("`rivet state move-slot -c"));
            }
            if left[1] == text {
                seen.extend(move_when_ready(&mut p, &slot, |_| {}));
            } else {
                let moved = move_side(&mut p, "old", &slot, &["public.k"]).unwrap();
                assert_eq!(moved, SlotMove::Moved);
            }
            assert_eq!(plugins(&mut p, "old"), [None, Some("pgoutput".into())]);
            p.client.batch_execute(NEXT_ROW).unwrap();
            seen.extend(p.drain("old", &["public.k"], 100));
            assert_every_row_once(&mut p, &seen);
        }
    }

    /// Live: a slot of another database of the server, whole or halfway through its own move, is refused and stays there.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_slot_of_another_database_is_not_taken() {
        let ddl = "CREATE TABLE k (id int PRIMARY KEY);";
        let mut owner = Pair::new("owner", ddl, "public.k");
        let mut here = Pair::new("here", ddl, "public.k");
        let slot = format!("{}_new", owner.db);
        let tables = ["public.k".to_string()];
        let at = SlotRef {
            slot: &slot,
            publication: &slot,
            tables: &tables,
            export_args: None,
        };
        let mut left_alone = |owner: &mut Pair| {
            let before = plugins(owner, "new");
            let err = move_slot(&mut here.client, at).unwrap_err();
            let text = format!("{err:#}");
            assert_eq!(crate::error::error_code(&err), Some(PREREQUISITE), "{text}");
            assert!(
                text.contains(&format!("belongs to database '{}'", owner.db)),
                "{text}"
            );
            assert_eq!(plugins(owner, "new"), before);
        };
        left_alone(&mut owner);
        owner
            .client
            .batch_execute(&format!(
                "SELECT pg_copy_logical_replication_slot('{slot}', '{}'); SELECT pg_drop_replication_slot('{slot}')",
                holding_slot(&slot)
            ))
            .unwrap();
        left_alone(&mut owner);
        assert_eq!(
            move_side(&mut owner, "new", &slot, &["public.k"]).unwrap(),
            SlotMove::Moved
        );
        assert_eq!(plugins(&mut owner, "new"), [None, Some("pgoutput".into())]);
    }

    /// Live: the look at a slot's first changes, passed or refused, leaves the session a pooler would hand on without the copy of the slot and with the settings it had.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_look_at_the_first_changes_leaves_its_session_as_it_was() {
        let mut p = Pair::new("look", "CREATE TABLE k (id int PRIMARY KEY);", "public.k");
        p.client
            .batch_execute("INSERT INTO k VALUES (1); SET statement_timeout = '77s'")
            .unwrap();
        let slot = format!("{}_new", p.db);
        for (publication, passes) in [(slot.as_str(), true), ("never_made", false)] {
            for look in 1..=2 {
                let at = SlotRef {
                    slot: &slot,
                    publication,
                    tables: &[],
                    export_args: None,
                };
                let ended = crate::source::postgres::late_publication::read_the_first_changes(
                    &mut p.client,
                    at,
                );
                assert_eq!(ended.is_ok(), passes, "{publication}, look {look}");
                if let Err(e) = ended {
                    assert_eq!(e.code(), Some(&SqlState::UNDEFINED_OBJECT), "{e}");
                }
                let left = p
                    .client
                    .query_one(
                        "SELECT (SELECT count(*) FROM pg_replication_slots WHERE active_pid = pg_backend_pid()), \
                         current_setting('statement_timeout'), current_setting('logical_decoding_work_mem')",
                        &[],
                    )
                    .unwrap();
                let left: (i64, String, String) = (left.get(0), left.get(1), left.get(2));
                let as_it_was = (0, "77s".to_string(), "64MB".to_string());
                assert_eq!(left, as_it_was, "{publication}, look {look}");
            }
        }
    }

    /// Live: a server with no free slot and a slot somebody reads are answered by code with the remedy; any other error keeps its cause.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_step_the_server_refuses_names_its_remedy() {
        let mut client = Client::connect(CONN, NoTls).unwrap();
        for (state, code, part) in [
            ("53400", Some(PREREQUISITE), "`max_replication_slots`"),
            ("55006", Some(PREREQUISITE), "Stop that reader"),
            ("57014", Some("RIVET_SOURCE_QUERY_FAILED"), "stands: "),
        ] {
            let raised = client
                .batch_execute(&format!(
                    "DO $$ BEGIN RAISE EXCEPTION 'why' USING ERRCODE = '{state}'; END $$"
                ))
                .unwrap_err();
            let err = step_failed(raised, "s", "It stands.");
            let text = format!("{err:#}");
            assert_eq!(crate::error::error_code(&err), code, "{text}");
            assert!(
                text.contains(part) && text.contains("It stands"),
                "{state}: {text}"
            );
        }
    }
}
