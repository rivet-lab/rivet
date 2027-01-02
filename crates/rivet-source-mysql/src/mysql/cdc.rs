//! MySQL CDC adapter — binlog ROW stream → canonical [`cdc::ChangeEvent`].

pub(crate) mod account_grants;
pub(crate) mod cells;
pub(crate) mod copy_swap;
pub(crate) mod ddl;
pub(crate) mod identity;
pub(crate) mod json_text;
pub(crate) mod place;
pub(crate) mod query_refusal;
pub(crate) mod routing;
pub(crate) mod rows_event;
pub(crate) mod session;

use crate::config::TlsConfig;
use crate::error::{Result, codes};
use crate::mysql::MysqlSource;
use crate::mysql::cdc::account_grants::{
    GrantWatch, grants_re_read_due, readable_on, refuse_grants_moved_since_resolved,
};
use crate::mysql::cdc::cells::render_images;
use crate::mysql::cdc::ddl::{event_mode, is_commit_statement};
use crate::mysql::cdc::identity::{CheckpointIdentity, commit_verdict};
use crate::mysql::cdc::place::{
    BINLOG_START, Follow, LogPlace, QuietEnd, UNREAD_LOOK, file_started, look_id, start_of,
    tells_of_the_position, unread_bytes,
};
use crate::mysql::cdc::query_refusal::{
    QueryText, client_collation, query_refusal, xa_prepare_refusal_message,
};
use crate::mysql::cdc::routing::Scope;
use crate::mysql::cdc::rows_event::{
    TableMaps, compressed_payload_refusal, first_captured, images_into_utf8, kept_of,
    nameless_rows_refusal, refuse_partial_images, rows_operation, undecodable_rows_event_refusal,
    unread_cells, unreadable_json_poison,
};
use crate::mysql::cdc::session::{Dial, binlog_read_error, connect_conn};
use crate::mysql::cdc_names::refuse_absent_tables_on;
use crate::mysql::cdc_server::{
    current_coordinates, event_at, gtid_is_contained, keeps_utc, refuse_unmet_prerequisites_on,
    row_image_on, server_identity,
};
use crate::mysql::errors::{MYSQL, My};
use crate::source::cdc::tx_buffer::Committed;
use crate::source::cdc::{ChangeEvent, ChangeOp, ChangeStream, DrainMode, Position, Waiting};
use crate::source::column_grants as grants;
use crate::source::engine_interface::SourceLink;
use anyhow::OrCode as _;
use mysql::binlog::EventType;
use mysql::binlog::events::{EventData, QueryEvent, RowsEventData};
use mysql::prelude::Queryable;
use mysql::{BinlogDumpFlags, BinlogRequest, BinlogStream};
use serde_json::{Value as Json, json};
use std::collections::HashMap;
use std::path::Path;

/// How a MySQL transaction buffer is named to the operator.
pub(crate) const TX_TERMS: crate::source::cdc::tx_buffer::TxTerms =
    crate::source::cdc::tx_buffer::TxTerms {
        tag: "mysql",
        subject: "a single transaction",
        unit: "transaction",
        label: "mysql-tx",
        repeats: "",
        head: crate::source::cdc::PORTION,
    };

/// How often the server says that an idle dump is alive, which wakes a reader to count its silence.
const HEARTBEAT_NANOS: u64 = 5_000_000_000;

/// How long the server keeps the binlog dump open while rivet is busy flushing a roll to the store (the server default is 60 s).
const DUMP_WRITE_TIMEOUT_SECS: u32 = 3600;

pub(crate) struct MysqlChangeStream {
    stream: BinlogStream,
    place: LogPlace,
    scope: Scope,
    maps: TableMaps,
    grants: GrantWatch,
    tx: OpenTx,
    /// The committed changes still being handed out.
    committed: Committed,
    /// A failure while SEALING a spill, raised on the next `next()`.
    spill_error: Option<anyhow::Error>,
    /// `binlog_row_image`'s verdict, read at open on the connection that dumps.
    row_image: crate::source::cdc::RowImage,
    dial: Dial,
}

/// The current transaction, held until its commit marker so it is released atomically with the commit position.
struct OpenTx {
    buffer: crate::source::cdc::tx_buffer::TxBuffer,
    /// The first captured table the open transaction changed.
    captured: Option<(String, String)>,
}

impl OpenTx {
    /// No open transaction; one past the memory caps goes to `spill_dir`.
    fn new(spill_dir: Option<std::path::PathBuf>) -> Self {
        Self {
            buffer: crate::source::cdc::tx_buffer::TxBuffer::new(&TX_TERMS, spill_dir),
            captured: None,
        }
    }
}

impl MysqlChangeStream {
    /// Read a resume position out of a checkpoint that has already PARSED.
    pub(crate) fn checkpoint_identity_verdict(
        ckpt_uuid: Option<&str>,
        ckpt_gtid: Option<&str>,
        server_uuid: &str,
        server_gtid_executed: Option<&str>,
        gtid_contained: Option<bool>,
    ) -> CheckpointIdentity {
        let Some(ckpt_uuid) = ckpt_uuid else {
            return CheckpointIdentity::Unverifiable;
        };
        if ckpt_uuid != server_uuid {
            return CheckpointIdentity::ForeignServer {
                checkpoint: ckpt_uuid.to_string(),
                server: server_uuid.to_string(),
            };
        }
        match (ckpt_gtid, gtid_contained) {
            (Some(g), Some(false)) if !g.is_empty() => CheckpointIdentity::GtidNotContained {
                checkpoint: g.to_string(),
                server: server_gtid_executed.unwrap_or_default().to_string(),
            },
            (Some(g), None) if !g.is_empty() => CheckpointIdentity::GtidUnanswered,
            _ => CheckpointIdentity::Ok,
        }
    }

    pub(crate) fn resume_from_checkpoint(
        pos: Option<&crate::source::cdc::Position>,
        path: &str,
    ) -> Result<Option<(String, u64)>> {
        let pos = seeded!(
            "cdc-hollow-checkpoint-read-as-absent",
            pos.filter(|p| p.0.get("file").is_some()),
            pos
        );
        let Some(pos) = pos else {
            return Ok(None);
        };
        let file = pos
            .0
            .get("file")
            .and_then(Json::as_str)
            .ok_or_else(|| {
                crate::source::cdc::checkpoint_identity::checkpoint_invalid(format!(
                    "checkpoint '{path}' parses as JSON but carries no 'file' — refusing to \
                         treat it as absent, which would re-anchor at the CURRENT binlog \
                         position and silently skip every change since it was written. Restore \
                         the file, or: {}",
                    crate::source::cdc::checkpoint_identity::RECOVER
                ))
            })?
            .to_string();
        let p = pos.0.get("pos").and_then(Json::as_u64).ok_or_else(|| {
            crate::source::cdc::checkpoint_identity::checkpoint_invalid(format!(
                "checkpoint '{path}' parses as JSON but carries no 'pos'. Restore the file, \
                     or: {}",
                crate::source::cdc::checkpoint_identity::RECOVER
            ))
        })?;
        Ok(Some((file, p)))
    }

    pub(crate) fn open(
        url: &str,
        server_id: u32,
        file: String,
        pos: u64,
        mode: DrainMode,
        tls: Option<&TlsConfig>,
        configured_tables: Vec<String>,
    ) -> Result<Self> {
        let mut conn = connect_conn(url, tls)?;
        if seeded!("cdc-anchor-written-before-the-refusal", false, true) {
            refuse_unmet_prerequisites_on(&mut conn, &configured_tables, mode)?;
        }
        let identity = server_identity(&mut conn)?;
        Self::open_on(
            conn,
            Dial::of(url, tls),
            server_id,
            (file, pos),
            mode,
            identity,
            configured_tables,
        )
    }

    /// Open the stream on `conn`: every question asked before the dump rides the connection that then dumps, so a bounded run costs the server ONE session.
    fn open_on(
        mut conn: mysql::Conn,
        dial: Dial,
        server_id: u32,
        (file, pos): (String, u64),
        mode: DrainMode,
        identity: (String, String),
        configured_tables: Vec<String>,
    ) -> Result<Self> {
        let end = current_coordinates(&mut conn)?;
        let (bound, follow) = if mode.is_bounded() {
            (Some(end), None)
        } else {
            let follow = Follow {
                opened_at: end,
                caught_up: false,
                woke: false,
            };
            (None, Some(follow))
        };
        let row_image = row_image_on(&mut conn)?;
        let scope = Scope::read(&mut conn, configured_tables)?;
        let utc = keeps_utc(&mut conn)?;
        conn.query_drop(format!(
            "SET SESSION net_write_timeout = {DUMP_WRITE_TIMEOUT_SECS}, \
             @master_heartbeat_period = {HEARTBEAT_NANOS}, \
             @source_heartbeat_period = {HEARTBEAT_NANOS}"
        ))
        .map_err(|e| {
            crate::error::coded_driver(
                crate::error::codes::SOURCE_QUERY_FAILED,
                &MYSQL,
                "mysql cdc: raising net_write_timeout on the binlog connection",
                e,
            )
        })?;
        let mut req = BinlogRequest::new(server_id)
            .with_filename(file.clone().into_bytes())
            .with_pos(pos);
        if mode.is_bounded() {
            req = req.with_flags(BinlogDumpFlags::BINLOG_DUMP_NON_BLOCK);
        }
        let held_file = file.clone();
        let stream = conn
            .get_binlog_stream(req)
            .map_err(|e| binlog_read_error(e, &file))?;
        Ok(Self {
            stream,
            place: LogPlace {
                file,
                bound,
                past_bound: false,
                follow,
                quiet: QuietEnd {
                    held_file,
                    ..QuietEnd::default()
                },
                identity,
            },
            scope,
            maps: TableMaps::new(utc),
            grants: GrantWatch::default(),
            tx: OpenTx::new(None),
            committed: Committed::default(),
            spill_error: None,
            row_image,
            dial,
        })
    }

    /// Refuse the checkpoint `pos` when another server or a renumbered log wrote it, else the identity of this server.
    fn refuse_a_foreign_position(
        conn: &mut mysql::Conn,
        pos: &Position,
        (file, p): (&str, u64),
    ) -> Result<(String, String)> {
        let ckpt_uuid = pos.0.get("server_uuid").and_then(Json::as_str);
        let ckpt_gtid = pos.0.get("gtid_executed").and_then(Json::as_str);
        let (server_uuid, server_gtid) = server_identity(conn)?;
        let contained = ckpt_gtid
            .filter(|g| !g.is_empty())
            .map(|g| gtid_is_contained(conn, g, &server_gtid))
            .transpose()?
            .flatten();
        let verdict = Self::checkpoint_identity_verdict(
            ckpt_uuid,
            ckpt_gtid,
            &server_uuid,
            Some(server_gtid.as_str()),
            contained,
        );
        verdict.verdict().enforce()?;
        let found = event_at(conn, file, pos.0.get("commit"))?;
        commit_verdict(file, p, pos.0.get("commit"), found)
            .verdict()
            .enforce()?;
        Ok((server_uuid, server_gtid))
    }

    /// Refuse a checkpoint this server did not write, as the open of the stream does; writes nothing.
    pub(crate) fn refuse_a_lost_position(
        source: SourceLink<'_>,
        pos: &Position,
        ckpt: &Path,
    ) -> Result<()> {
        match Self::resume_from_checkpoint(Some(pos), &ckpt.display().to_string())? {
            Some((file, p)) => MysqlSource::asked(source, |conn| {
                Self::refuse_a_foreign_position(conn, pos, (&file, p)).map(drop)
            }),
            None => Ok(()),
        }
    }

    /// Refuse a checkpoint after which the binary log tells that a captured table was dropped, replaced or emptied; reads the unread log up to now when it is at most [`UNREAD_LOOK`] bytes.
    pub(crate) fn refuse_a_removed_capture(
        url: &str,
        tls: Option<&TlsConfig>,
        ckpt: &Path,
        tables: &[String],
    ) -> Result<()> {
        let saved = Position::load(ckpt)?;
        let Some((file, pos)) =
            Self::resume_from_checkpoint(saved.as_ref(), &ckpt.display().to_string())?
        else {
            return Ok(());
        };
        let logs: Vec<mysql::Row> = connect_conn(url, tls)?.query("SHOW BINARY LOGS").my()?;
        let logs = logs.iter().filter_map(|r| Some((r.get(0)?, r.get(1)?)));
        let unread = unread_bytes(&logs.collect::<Vec<_>>(), &file, pos);
        if unread > UNREAD_LOOK {
            log::warn!(target: "rivet::source::mysql::cdc",
                "mysql cdc: {} MB of the binary log are not read yet, too much to look through here, \
                 so a captured table dropped since the last run may be unnoticed; the run refuses it",
                unread / (1024 * 1024)
            );
            return Ok(());
        }
        let mode = DrainMode::BoundedAtOpen;
        let mut stream = Self::open(url, look_id(), file, pos, mode, tls, tables.to_vec())?;
        if let Some(saved) = &saved {
            stream.go_on(saved);
        }
        for change in stream {
            match change {
                Ok(_) => {}
                Err(e) if tells_of_the_position(crate::error::error_code(&e)) => return Err(e),
                Err(_) => return Ok(()),
            }
        }
        Ok(())
    }

    /// Persist the source's CURRENT position to `ckpt`.
    pub(crate) fn pin_checkpoint_at_current(source: SourceLink<'_>, ckpt: &Path) -> Result<()> {
        MysqlSource::asked(source, |conn| {
            let (file, pos) = current_coordinates(conn)?;
            Self::write_anchor(ckpt, &file, pos, &server_identity(conn))
        })
    }

    /// Persist `file:pos` with the server's identity, refusing to write an anchor it cannot verify later.
    fn write_anchor(
        ckpt: &Path,
        file: &str,
        pos: u64,
        identity: &Result<(String, String)>,
    ) -> Result<()> {
        let (uuid, gtid) = identity.as_ref().map_err(|e| {
            crate::error::recoded(
                e,
                crate::error::codes::SOURCE_QUERY_FAILED,
                format!(
                    "mysql cdc: could not record the server's identity for the new \
                 checkpoint ({e:#}) — refusing to write an UNVERIFIABLE anchor: a \
                 checkpoint without a server_uuid cannot be checked against a \
                 foreign server on resume"
                ),
            )
        })?;
        Position::new(serde_json::json!({
            "file": file, "pos": pos, "server_uuid": uuid, "gtid_executed": gtid, "commit": null
        }))
        .save(ckpt)
    }

    /// Open a stream from the source's *current* position (`SHOW MASTER STATUS`).
    #[cfg(test)]
    pub(crate) fn open_from_current(
        url: &str,
        server_id: u32,
        mode: DrainMode,
        tls: Option<&TlsConfig>,
        tables: &[&str],
    ) -> Result<Self> {
        let (file, pos) = current_coordinates(&mut connect_conn(url, tls)?)?;
        let tables = tables.iter().map(|t| t.to_string()).collect();
        Self::open(url, server_id, file, pos, mode, tls, tables)
    }

    /// Resume from a persisted [`Position`] checkpoint, or start from the current position on the first run (no checkpoint yet).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn open_or_resume(
        url: &str,
        server_id: u32,
        ckpt: Option<&Path>,
        mode: DrainMode,
        tls: Option<&TlsConfig>,
        configured_tables: Vec<String>,
        resolved_grants: Option<
            std::sync::Arc<HashMap<String, crate::source::cdc::ReadableColumns>>,
        >,
        spill_dir: Option<std::path::PathBuf>,
    ) -> Result<Self> {
        let mut conn = connect_conn(url, tls)?;
        refuse_unmet_prerequisites_on(&mut conn, &configured_tables, mode)?;
        let readable = readable_on(&mut conn, &configured_tables, resolved_grants.is_some())?;
        if let (Some(read), Some(resolved)) = (&readable, &resolved_grants) {
            refuse_grants_moved_since_resolved(&configured_tables, resolved, read)?;
        }
        let projecting = readable.is_some();
        let with_dir = |mut s: Self| {
            s.tx = OpenTx::new(spill_dir.clone());
            s.grants.readable = readable;
            s
        };
        if let Some(path) = ckpt
            && let Some(pos) = Position::load(path)?
            && let Some((file, p)) =
                Self::resume_from_checkpoint(Some(&pos), &path.display().to_string())?
        {
            let identity = Self::refuse_a_foreign_position(&mut conn, &pos, (&file, p))?;
            let mut stream = Self::open_on(
                conn,
                Dial::of(url, tls),
                server_id,
                (file, p),
                mode,
                identity,
                configured_tables,
            )
            .map(with_dir)?;
            stream.go_on(&pos);
            return Ok(stream);
        }
        if !projecting && seeded!("cdc-anchor-written-before-the-refusal", false, true) {
            refuse_absent_tables_on(&mut conn, &configured_tables)?;
        }
        let (file, pos) = current_coordinates(&mut conn)?;
        let identity = server_identity(&mut conn);
        if let Some(path) = ckpt {
            log::warn!(target: "rivet::source::mysql::cdc",
                "mysql cdc: no checkpoint at `{}` — anchoring at the CURRENT binlog \
                 position ({file}:{pos}), so anything written before now is NOT \
                 captured. On a first run that is expected. If this checkpoint existed \
                 before, it was deleted or the config moved: a RELATIVE \
                 `cdc.checkpoint:` is resolved against the CONFIG FILE's directory, so \
                 the path above is where rivet looked — and the changes since it was \
                 written are gone from this stream. {}",
                path.display(),
                crate::source::cdc::checkpoint_identity::RECOVER
            );
            Self::write_anchor(path, &file, pos, &identity)?;
        }
        if seeded!("cdc-anchor-written-before-the-refusal", true, false) {
            refuse_unmet_prerequisites_on(&mut conn, &configured_tables, mode)?;
            if !projecting {
                refuse_absent_tables_on(&mut conn, &configured_tables)?;
            }
        }
        Self::open_on(
            conn,
            Dial::of(url, tls),
            server_id,
            (file, pos),
            mode,
            identity?,
            configured_tables,
        )
        .map(with_dir)
    }

    /// Go on from what the checkpoint `from` recorded beside its place in the log.
    fn go_on(&mut self, from: &Position) {
        self.place.quiet.expected_started = file_started(from);
        self.scope.copies.go_on(from);
    }

    /// Release the buffered transaction at `log_pos`, or end the stream when the commit sits past the open-time ceiling.
    fn close_transaction_at(&mut self, log_pos: u64, commit: Json) -> bool {
        self.grants.in_transaction = false;
        self.tx.captured = None;
        if self.place.ends_before(log_pos) {
            self.tx.buffer.clear();
            return false;
        }
        let commit = self.place.commit_position_at(log_pos, commit);
        let place = &mut self.place;
        match self
            .tx
            .buffer
            .close_transaction(&commit, &format_args!("{}:{log_pos}", place.file))
        {
            Ok((head, tail)) => {
                place
                    .quiet
                    .hold(&place.file, head.is_empty(), tail.is_none());
                let head = seeded!(
                    "committed-every-event",
                    head.into_iter()
                        .map(|mut e| {
                            e.committed = true;
                            e
                        })
                        .collect::<Vec<_>>(),
                    head
                );
                self.committed.hold(head, tail);
            }
            Err(e) => self.spill_error = Some(e),
        }
        true
    }

    /// Refuse when a privilege statement met in the log changed what the run may read.
    fn refuse_changed_grants(&mut self) -> Result<()> {
        self.grants.refuse_a_change(&self.scope.tables, &self.dial)
    }

    /// The next event of the dump, or `None` at the end of the log, noting when each file was started.
    fn next_event(&mut self) -> Result<Option<mysql::binlog::events::Event>> {
        let Some(ev) = self.stream.next() else {
            self.refuse_changed_grants()?;
            self.scope.copies.warn_of_untold(None);
            self.place.quiet.drained = true;
            self.place.follow = None;
            return Ok(None);
        };
        let ev = ev.map_err(|e| binlog_read_error(e, &self.place.file))?;
        self.place.note_read(u64::from(ev.header().log_pos()));
        let LogPlace {
            file, quiet, bound, ..
        } = &mut self.place;
        if let Ok(EventType::FORMAT_DESCRIPTION_EVENT) = ev.header().event_type() {
            quiet.note_started(file, ev.header().timestamp(), bound.as_ref())?;
        }
        Ok(Some(ev))
    }

    /// Refuse a statement that changes captured rows or tables without row events, and note the ones that may change privileges.
    fn refuse_a_statement(&mut self, qe: &QueryEvent<'_>, (log_pos, at): (u64, u32)) -> Result<()> {
        let file = &self.place.file;
        self.grants.note_statement(qe.query_raw(), file, log_pos);
        let text = QueryText {
            raw: qe.query_raw(),
            db: qe.schema_raw(),
            collation: client_collation(qe.status_vars_raw()),
        };
        let refusal = query_refusal(
            self.grants.readable.is_some(),
            self.scope.fold_names,
            &text,
            event_mode(qe),
            &self.scope.named,
            &self.scope.databases,
        )
        .or_else(|| {
            let place = (self.place.file.as_str(), log_pos);
            self.scope.copies.take_in(&text, event_mode(qe), at, place)
        });
        refusal.map_or(Ok(()), |r| Err(r.into_error()))
    }

    /// Add the rows of `re` to the open transaction when its table is read; a captured table's event that cannot be read is refused.
    fn buffer_rows(&mut self, re: &RowsEventData<'_>, log_pos: u64) -> Result<()> {
        let map = self.maps.by_id.get(&re.table_id());
        let op = match rows_operation(re) {
            Ok(op) => op,
            Err(undecoded) => {
                let named = map.map(|(tme, ..)| (tme.database_name(), tme.table_name()));
                let named = named.as_ref().map(|(d, t)| (d.as_ref(), t.as_ref()));
                return match self.scope.owns(named) {
                    true => Err(undecodable_rows_event_refusal(undecoded)),
                    false => Ok(()),
                };
            }
        };
        let Some((tme, names, labels, types)) = map.cloned() else {
            return Ok(());
        };
        let (schema, table) = (
            tme.database_name().to_string(),
            tme.table_name().to_string(),
        );
        let named = (schema.as_str(), table.as_str());
        let Some(all_names) = names else {
            return match self.scope.owns(Some(named)) {
                true => Err(nameless_rows_refusal(
                    &schema,
                    &table,
                    &self.place.file,
                    log_pos,
                )),
                false => Ok(()),
            };
        };
        if !self.scope.reads(&schema, &table)? {
            return Ok(());
        }
        let kept = self.grants.kept(&self.scope.tables, named, &all_names);
        let captured = seeded!(
            "cdc-partial-image-projected",
            false,
            matches!(kept, Some(Some(_)))
        );
        let keep = kept.map(Option::unwrap_or_default);
        let (names, types) = kept_of(all_names.clone(), types, keep.as_deref())?;
        let project = |r| match &keep {
            Some(k) => grants::project_row(r, k),
            None => r,
        };
        let first = self.tx.captured.take();
        self.tx.captured = first_captured(first, &schema, &table, &self.scope.named);
        let position = self.place.position_at(log_pos);
        let at = format_args!("{}:{log_pos}", self.place.file);
        for row in re.rows(&tme) {
            let (before, after) = row.or_code(&codes::SOURCE_CDC_UNDECODABLE)?;
            let mut images = render_images(before, after);
            if captured {
                refuse_partial_images(&images, all_names.len(), named)?;
            }
            if let Some(charsets) = self.maps.foreign_text.get(&re.table_id()) {
                images_into_utf8(&mut images, charsets, &all_names, named)?;
            }
            let [before, after] = images.map(|image| image.map(project));
            let ev = if grants::changes_only_hidden(captured, before.as_ref(), after.as_ref()) {
                if seeded!(
                    "update-delivering-nothing-leaves-the-checkpoint-behind",
                    true,
                    false
                ) {
                    continue;
                }
                boundary_marker(op, &position)
            } else {
                let undecodable = unread_cells([&before, &after], names.len());
                ChangeEvent {
                    op,
                    schema: schema.clone(),
                    table: table.clone(),
                    poison: unreadable_json_poison(&undecodable, &names, &schema, &table),
                    before: before.map(|(v, _)| v),
                    after: after.map(|(v, _)| v),
                    position: position.clone(),
                    committed: false,
                    image_names: Some(names.clone()),
                    seq: 0,
                    row_id: None,
                    before_names: None,
                    before_poison: None,
                    image_labels: labels.clone(),
                    image_types: types.clone(),
                }
            };
            self.tx
                .buffer
                .push(ev, crate::source::cdc::spill::encode_event, &at)?;
        }
        Ok(())
    }

    /// Pull one binlog event and expand it into `pending`.
    fn fill(&mut self) -> Result<bool> {
        if self.place.past_bound {
            self.scope.copies.warn_of_untold(None);
            return Ok(false);
        }
        let Some(ev) = self.next_event()? else {
            return Ok(false);
        };
        let log_pos = u64::from(ev.header().log_pos());
        let size = u64::from(ev.header().event_size());
        let data = ev.read_data().or_code(&codes::SOURCE_CDC_UNDECODABLE)?;
        if grants_re_read_due(
            self.grants.pending.is_some(),
            &data,
            &self.maps.by_id,
            &self.scope.named,
        ) {
            self.refuse_changed_grants()?;
        }
        if let Some(EventData::QueryEvent(qe)) = &data {
            self.refuse_a_statement(qe, (log_pos, ev.header().timestamp()))?;
        }
        match data {
            Some(EventData::RotateEvent(re)) => {
                self.place.file = re.name().to_string();
            }
            Some(EventData::TableMapEvent(tme)) => {
                self.maps
                    .keep(tme.into_owned(), &self.scope.named, &self.dial)?;
            }
            Some(EventData::RowsEvent(re)) => self.buffer_rows(&re, log_pos)?,
            Some(EventData::XidEvent(x)) => {
                if !self.close_transaction_at(
                    log_pos,
                    json!({"at": start_of(log_pos, size)?, "xid": x.xid}),
                ) {
                    return Ok(false);
                }
            }
            Some(EventData::XaPrepareLogEvent(_)) => {
                if let Some((schema, table)) = self.tx.captured.take() {
                    return Err(crate::source::cdc::checkpoint_identity::undecodable(
                        xa_prepare_refusal_message(&schema, &table),
                    ));
                }
                self.tx.buffer.clear();
            }
            Some(EventData::QueryEvent(qe)) if is_commit_statement(&qe.query()) => {
                let commit = json!({"at": start_of(log_pos, size)?, "query": qe.query()});
                if !self.close_transaction_at(log_pos, commit) {
                    return Ok(false);
                }
            }
            Some(EventData::TransactionPayloadEvent(_)) => {
                return Err(compressed_payload_refusal());
            }
            _ => {}
        }
        self.place.wake(self.grants.in_transaction);
        Ok(true)
    }
}

/// An event that routes to no table and carries no row.
fn boundary_marker(op: ChangeOp, position: &Position) -> ChangeEvent {
    ChangeEvent {
        op,
        schema: String::new(),
        table: String::new(),
        before: None,
        after: None,
        position: position.clone(),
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

impl Iterator for MysqlChangeStream {
    type Item = Result<ChangeEvent>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let ev = self.next_change();
            if ev.is_some() || self.waiting().is_none() {
                return ev;
            }
        }
    }
}

impl Waiting for MysqlChangeStream {
    fn caught_up(&self) -> bool {
        self.place.follow.as_ref().is_some_and(|f| f.caught_up)
    }

    /// End at the start of the file the dump is in, where a resume finds its first event.
    fn stop(&mut self) -> Result<()> {
        self.refuse_changed_grants()?;
        let place = &mut self.place;
        place.follow = None;
        place.past_bound = true;
        place.quiet.drained = true;
        place.bound = Some((place.file.clone(), BINLOG_START));
        Ok(())
    }
}

impl ChangeStream for MysqlChangeStream {
    fn waiting(&mut self) -> Option<&mut dyn Waiting> {
        self.place.follow.as_ref()?;
        Some(self)
    }

    fn next_change(&mut self) -> Option<Result<ChangeEvent>> {
        loop {
            if let Some(e) = self.spill_error.take() {
                return Some(Err(e));
            }
            if let Some(ev) = self.committed.next(crate::source::cdc::spill::decode_event) {
                return Some(ev);
            }
            if self.place.pauses() {
                return None;
            }
            match self.fill() {
                Ok(true) => {}
                Ok(false) => return None,
                Err(e) => return Some(Err(e)),
            }
        }
    }

    fn row_image(&mut self, _tables: &[String]) -> Result<crate::source::cdc::RowImage> {
        Ok(self.row_image.clone())
    }

    fn opened_keys(&self) -> &crate::source::cdc::OpenedKeys {
        &crate::source::cdc::OpenedKeys::NOT_READ
    }

    fn resolved_identity(&self, configured: &str) -> Option<(String, String)> {
        self.scope
            .bare_db
            .get(configured)
            .map(|db| (db.clone(), configured.to_string()))
    }

    fn readable_columns(&self, configured: &str) -> Option<crate::source::cdc::ReadableColumns> {
        self.grants.readable.as_ref()?.get(configured).cloned()
    }

    fn engine(&self) -> crate::config::SourceType {
        crate::config::SourceType::Mysql
    }

    fn into_source(self: Box<Self>) -> Option<Box<dyn crate::source::Source>> {
        None
    }

    fn retention_warnings(&mut self) -> Vec<String> {
        vec![]
    }

    fn ack(&mut self, _position: &Position) -> Result<()> {
        Ok(())
    }

    fn drained_frontier(&self) -> Option<Position> {
        let LogPlace {
            quiet,
            bound,
            identity,
            ..
        } = &self.place;
        quiet.frontier(bound.as_ref(), identity)
    }

    fn checkpoint_of(&self, position: &Position) -> Position {
        self.scope.copies.checkpoint_of(position)
    }
}

#[cfg(test)]
mod tests {
    use crate::error::Result;
    use crate::mysql::cdc::place::FILE_STARTED;
    use crate::mysql::cdc::session::{
        MYSQL_CDC_HINT, binlog_disabled, refuse_compressed_binlog, refuse_replica_without_relog,
    };
    use crate::mysql::cdc::{DUMP_WRITE_TIMEOUT_SECS, MysqlChangeStream};
    use crate::mysql::{MysqlEngine, cdc};
    use crate::source::cdc::checkpoint_identity::IdentityVerdict;
    use crate::source::cdc::value::RivetValue;
    use crate::source::cdc::*;
    use crate::source::cdc::{ChangeOp, DrainMode, Position};
    use mysql::prelude::Queryable;
    use mysql::{Conn, Opts};
    use serde_json::Value as Json;

    const URL: &str = "mysql://rivet:rivet@127.0.0.1:3307/rivet";

    #[test]
    fn the_tx_buffer_is_named_in_the_engines_own_words() {
        let t = cdc::TX_TERMS;
        assert_eq!(
            [t.tag, t.subject, t.unit, t.label, t.repeats],
            [
                "mysql",
                "a single transaction",
                "transaction",
                "mysql-tx",
                "",
            ]
        );
    }

    /// Every arm of the checkpoint-identity verdict.
    #[test]
    fn a_checkpoint_from_another_server_is_refused_and_says_why() {
        use crate::mysql::cdc::CheckpointIdentity as C;
        let a = "feada5c8-8818-11f1-a5e3-0242c0a8e406";
        let b = "00000000-1111-2222-3333-444444444444";

        assert_eq!(
            MysqlChangeStream::checkpoint_identity_verdict(Some(a), None, a, None, None),
            C::Ok
        );
        assert!(C::Ok.refusal().is_none() && C::Ok.warning().is_none());

        let v = MysqlChangeStream::checkpoint_identity_verdict(Some(a), None, b, None, None);
        assert_eq!(
            v,
            C::ForeignServer {
                checkpoint: a.into(),
                server: b.into()
            }
        );
        let msg = v.refusal().expect("a foreign server must REFUSE");
        assert!(
            msg.contains(a) && msg.contains(b) && msg.contains("per-server"),
            "the refusal must name BOTH servers and the reason — an operator whose \
             failover just happened needs to know which is which: {msg}"
        );
        let err = v.verdict().enforce().expect_err("enforced, it refuses");
        assert!(
            err.to_string()
                .ends_with(crate::source::cdc::checkpoint_identity::RECOVER),
            "and name the recovery, which is a re-snapshot: the old coordinates \
             cannot be carried to a new server at all"
        );

        let v = MysqlChangeStream::checkpoint_identity_verdict(None, None, a, None, None);
        assert_eq!(v, C::Unverifiable);
        assert!(v.refusal().is_none(), "an old checkpoint must still resume");
        assert!(
            v.warning()
                .expect("but it must SAY so")
                .contains("per-server")
                && v.warning()
                    .unwrap()
                    .ends_with(crate::source::cdc::checkpoint_identity::RECOVER),
            "the warning has to name the hazard, not just admit ignorance"
        );

        let g = "feada5c8-8818-11f1-a5e3-0242c0a8e406:1-100";
        let v = MysqlChangeStream::checkpoint_identity_verdict(
            Some(a),
            Some(g),
            a,
            Some(""),
            Some(false),
        );
        assert_eq!(
            v,
            C::GtidNotContained {
                checkpoint: g.into(),
                server: String::new()
            }
        );
        assert!(v.refusal().expect("must refuse").contains("RESET MASTER"));

        assert_eq!(
            MysqlChangeStream::checkpoint_identity_verdict(
                Some(a),
                Some(g),
                a,
                Some(g),
                Some(true)
            ),
            C::Ok
        );
        assert_eq!(
            MysqlChangeStream::checkpoint_identity_verdict(
                Some(a),
                Some(""),
                a,
                Some(""),
                Some(false)
            ),
            C::Ok,
            "an empty GTID set records `gtid_mode was off`, not `no transactions` — \
             refusing on it would break every non-GTID deployment, which is the \
             DEFAULT one"
        );
        assert_eq!(
            MysqlChangeStream::checkpoint_identity_verdict(Some(a), Some(g), a, None, None),
            C::GtidUnanswered
        );
        assert!(matches!(
            C::GtidUnanswered.verdict(),
            IdentityVerdict::Unverifiable(w) if w.contains("GTID_SUBSET")
        ));
    }

    #[test]
    fn a_bare_name_means_the_connections_own_database_and_any_other_is_refused() {
        assert_eq!(
            crate::mysql::cdc_names::bare_name_spans_databases("orders", "shop", "shop"),
            None
        );

        assert_eq!(
            crate::mysql::cdc_names::bare_name_spans_databases("shop.orders", "shop", "archive"),
            None,
            "`database.table` names exactly one relation, whatever else exists"
        );

        let why = crate::mysql::cdc_names::bare_name_spans_databases("orders", "shop", "archive")
            .expect("an event from another database is not what a bare name asked for");
        assert!(
            why.contains("shop") && why.contains("archive"),
            "name the database the config MEANT and the one the event came from: {why}"
        );
        assert!(
            why.contains("archive.orders"),
            "and hand over the fix in the form they must type: {why}"
        );
        assert!(
            why.contains("privilege"),
            "say WHY no catalog check warned them, or the next reader adds one and it \
             does not fire either: {why}"
        );
    }

    /// Any `binlog_row_metadata` but FULL (or none at all) is refused, and the text names the fix and the order.
    #[test]
    fn row_metadata_other_than_full_is_refused_with_the_sql_fix_and_the_recovery_order() {
        assert_eq!(
            crate::mysql::cdc_server::row_metadata_refusal(Some("FULL")),
            None
        );
        assert_eq!(
            crate::mysql::cdc_server::row_metadata_refusal(Some("full")),
            None
        );
        for m in [Some("MINIMAL"), Some("minimal"), Some("NO_LOG"), None] {
            let why = crate::mysql::cdc_server::row_metadata_refusal(m)
                .unwrap_or_else(|| panic!("{m:?} carries no column names and must be refused"));
            assert!(why.contains("binlog_row_metadata"), "{why}");
            assert!(
                why.contains("`SET PERSIST binlog_row_metadata = FULL;`"),
                "{why}"
            );
            assert!(why.contains("by POSITION"), "{why}");
            assert!(
                why.ends_with(crate::source::cdc::checkpoint_identity::RECOVER),
                "the recovery must anchor FIRST, then re-snapshot: {why}"
            );
        }
        assert!(
            crate::mysql::cdc_server::row_metadata_refusal(Some("MINIMAL"))
                .unwrap()
                .contains("binlog_row_metadata = MINIMAL")
        );
    }

    /// Only ER_UNKNOWN_SYSTEM_VARIABLE (a pre-8.0.1 server) reads as unset; any other error stays an error.
    #[test]
    fn only_an_unknown_variable_error_reads_as_an_unset_row_metadata() {
        let err = |code| {
            Err(mysql::Error::MySqlError(mysql::MySqlError {
                state: "HY000".into(),
                message: "x".into(),
                code,
            }))
        };
        let read = crate::mysql::cdc_server::row_metadata_or_legacy;
        assert_eq!(read(err(1193)).unwrap(), None);
        assert!(
            read(err(1227)).is_err(),
            "a permission error is not an old server"
        );
        assert_eq!(read(Ok(Some("FULL".into()))).unwrap(), Some("FULL".into()));
    }

    /// The dump thread must outlive a long store flush.
    #[test]
    #[ignore = "live: requires docker compose mysql (binlog_format=ROW)"]
    fn the_binlog_dump_session_outlives_a_long_flush() {
        let _stream =
            MysqlChangeStream::open_from_current(URL, 4250, DrainMode::Continuous, None, &[])
                .unwrap();
        let mut c =
            Conn::new(Opts::from_url("mysql://root:rivet@127.0.0.1:3307/rivet").unwrap()).unwrap();
        let seen: Option<u32> = c
            .query_first(
                "SELECT CAST(v.VARIABLE_VALUE AS UNSIGNED) \
                 FROM performance_schema.threads t \
                 JOIN performance_schema.variables_by_thread v USING (THREAD_ID) \
                 WHERE t.PROCESSLIST_COMMAND LIKE 'Binlog Dump%' \
                   AND v.VARIABLE_NAME = 'net_write_timeout' \
                 ORDER BY t.THREAD_ID DESC LIMIT 1",
            )
            .unwrap();
        assert_eq!(
            seen,
            Some(DUMP_WRITE_TIMEOUT_SECS),
            "the dump thread runs on the server default, so a flush longer than it kills the stream"
        );
    }

    /// The connection's own database is the server's answer, empty for a URL without one.
    #[test]
    fn the_own_database_is_what_the_server_says() {
        for (answer, own_db) in [(Some("shop"), "shop"), (None, "")] {
            let url = crate::mysql::fake_server::answering("DATABASE()", answer);
            let mut conn = crate::mysql::dial_conn(&url, None).unwrap();
            assert_eq!(
                crate::mysql::cdc_names::own_db_on(&mut conn).unwrap(),
                own_db
            );
        }
    }

    /// A bare name whose lookup the server does not answer is an error; a qualified one is not looked up.
    #[test]
    fn a_bare_name_the_server_does_not_look_up_is_an_error() {
        let url = crate::mysql::fake_server::scripted(&[("information_schema.TABLES", Err(1142))]);
        let mut conn = crate::mysql::dial_conn(&url, None).unwrap();
        let mut databases = |name: &str| {
            crate::mysql::cdc_names::bare_name_databases(&mut conn, "db", &[name.into()])
        };
        assert!(databases("db.t").unwrap().is_empty());
        assert!(databases("t").is_err());
    }

    /// Bare names are looked up in one question, and each takes the database of its own answer.
    #[test]
    fn bare_names_looked_up_together_take_their_own_databases() {
        let url = crate::mysql::fake_server::scripted(&[(
            "SELECT 1, TABLE_SCHEMA",
            Ok(&["1", "shop", "b", "BASE TABLE", "InnoDB"]),
        )]);
        let mut conn = crate::mysql::dial_conn(&url, None).unwrap();
        let names = ["a", "b"].map(String::from);
        let told = crate::mysql::cdc_names::bare_name_databases(&mut conn, "db", &names);
        let want = [("b".to_string(), "shop".to_string())];
        assert_eq!(told.unwrap(), std::collections::HashMap::from(want));
    }

    #[test]
    #[ignore = "live: requires docker compose mysql (binlog_format=ROW)"]
    fn streams_typed_insert_update_delete() {
        let mut c = Conn::new(Opts::from_url(URL).unwrap()).unwrap();
        c.query_drop("DROP TABLE IF EXISTS cdc_unit").unwrap();
        c.query_drop("CREATE TABLE cdc_unit (id INT PRIMARY KEY, v INT)")
            .unwrap();

        let mut stream = MysqlChangeStream::open_from_current(
            URL,
            4243,
            DrainMode::Continuous,
            None,
            &["cdc_unit"],
        )
        .unwrap();
        c.query_drop("INSERT INTO cdc_unit VALUES (1, 10)").unwrap();
        c.query_drop("UPDATE cdc_unit SET v = 20 WHERE id = 1")
            .unwrap();
        c.query_drop("DELETE FROM cdc_unit WHERE id = 1").unwrap();

        let mut events = Vec::new();
        for ev in stream.by_ref() {
            let ev = ev.unwrap();
            if ev.table == "cdc_unit" {
                events.push(ev);
            }
            if events.len() >= 3 {
                break;
            }
        }

        let ops: Vec<ChangeOp> = events.iter().map(|e| e.op).collect();
        assert_eq!(
            ops,
            vec![ChangeOp::Insert, ChangeOp::Update, ChangeOp::Delete]
        );
        assert_eq!(
            events[0].after.as_deref(),
            Some([RivetValue::Int(1), RivetValue::Int(10)].as_slice())
        );
        assert_eq!(events[1].before.as_ref().unwrap()[1], RivetValue::Int(10));
        assert_eq!(events[1].after.as_ref().unwrap()[1], RivetValue::Int(20));
        assert!(
            events[2]
                .position
                .0
                .get("pos")
                .and_then(Json::as_u64)
                .unwrap()
                > 0
        );
    }

    #[test]
    #[ignore = "live: requires docker compose mysql (binlog_format=ROW)"]
    fn first_run_with_zero_changes_pins_the_checkpoint_at_open() {
        let mut c = Conn::new(Opts::from_url(URL).unwrap()).unwrap();
        c.query_drop("DROP TABLE IF EXISTS cdc_idle_first").unwrap();
        c.query_drop("CREATE TABLE cdc_idle_first (id INT PRIMARY KEY, v INT)")
            .unwrap();

        let dir = tempfile::tempdir().unwrap();
        let ckpt = dir.path().join("mysql.ckpt.json");

        let mut s = MysqlChangeStream::open_or_resume(
            URL,
            4245,
            Some(&ckpt),
            DrainMode::BoundedAtOpen,
            None,
            vec!["cdc_idle_first".to_string()],
            None,
            None,
        )
        .unwrap();
        assert!(
            s.by_ref()
                .map(|e| e.unwrap())
                .all(|e| e.table != "cdc_idle_first"),
            "run 1 must drain zero changes for this table"
        );
        drop(s);
        assert!(
            Position::load(&ckpt).unwrap().is_some(),
            "a first run with no prior checkpoint must pin the open position, \
             even when it captures nothing"
        );

        c.query_drop("INSERT INTO cdc_idle_first VALUES (1, 100)")
            .unwrap();

        let mut s2 = MysqlChangeStream::open_or_resume(
            URL,
            4245,
            Some(&ckpt),
            DrainMode::BoundedAtOpen,
            None,
            vec!["cdc_idle_first".to_string()],
            None,
            None,
        )
        .unwrap();
        let got = s2
            .by_ref()
            .map(|e| e.unwrap())
            .find(|e| e.table == "cdc_idle_first");
        assert!(
            got.is_some(),
            "the change between an idle run and the next run must be captured, not skipped"
        );
    }

    #[test]
    #[ignore = "live: requires docker compose mysql (binlog_format=ROW)"]
    fn resumes_from_checkpoint() {
        let mut c = Conn::new(Opts::from_url(URL).unwrap()).unwrap();
        c.query_drop("DROP TABLE IF EXISTS cdc_resume").unwrap();
        c.query_drop("CREATE TABLE cdc_resume (id INT PRIMARY KEY, v INT)")
            .unwrap();

        let mut s = MysqlChangeStream::open_from_current(
            URL,
            4244,
            DrainMode::Continuous,
            None,
            &["cdc_resume"],
        )
        .unwrap();
        c.query_drop("INSERT INTO cdc_resume VALUES (1, 100)")
            .unwrap();
        let a = s
            .by_ref()
            .map(|e| e.unwrap())
            .find(|e| e.table == "cdc_resume")
            .unwrap();
        assert_eq!(a.after.as_ref().unwrap()[0], RivetValue::Int(1));

        let dir = tempfile::tempdir().unwrap();
        let ckpt = dir.path().join("mysql.ckpt.json");
        a.position.save(&ckpt).unwrap();
        assert_eq!(Position::load(&ckpt).unwrap().as_ref(), Some(&a.position));
        drop(s);

        c.query_drop("INSERT INTO cdc_resume VALUES (2, 200)")
            .unwrap();

        let mut s2 = MysqlChangeStream::open_or_resume(
            URL,
            4244,
            Some(&ckpt),
            DrainMode::Continuous,
            None,
            vec!["cdc_resume".to_string()],
            None,
            None,
        )
        .unwrap();
        let b = s2
            .by_ref()
            .map(|e| e.unwrap())
            .find(|e| e.table == "cdc_resume")
            .unwrap();
        assert_eq!(b.op, ChangeOp::Insert);
        assert_eq!(
            b.after.as_ref().unwrap()[0],
            RivetValue::Int(2),
            "resumed stream must start after the checkpoint, not re-read A"
        );
    }

    /// #161: both directions of the pure row-image verdict, RED against an inverted/`Ok(())`-style mutant (the compression_refusal precedent).
    #[test]
    fn row_image_verdict_both_directions() {
        use crate::source::cdc::RowImage;
        assert!(matches!(
            crate::mysql::cdc_server::row_image_verdict(Some("FULL")),
            RowImage::Whole
        ));
        assert!(matches!(
            crate::mysql::cdc_server::row_image_verdict(Some("full")),
            RowImage::Whole
        ));
        assert!(matches!(
            crate::mysql::cdc_server::row_image_verdict(None),
            RowImage::Whole
        ));
        for bad in ["MINIMAL", "noblob"] {
            match crate::mysql::cdc_server::row_image_verdict(Some(bad)) {
                RowImage::Partial { why } => assert!(
                    why.contains(bad) && why.contains("Set `binlog_row_image = FULL`"),
                    "{why}"
                ),
                other @ (RowImage::Whole | RowImage::KeyOnlyDeletes { .. }) => {
                    panic!("{bad} must refuse, got {other:?}")
                }
            }
        }
    }

    #[test]
    fn a_checkpoint_without_file_or_pos_is_refused_as_invalid_with_exit_5() {
        use crate::source::cdc::Position;
        for hollow in [
            serde_json::json!({"pos": 4}),
            serde_json::json!({"file": "binlog.000001"}),
        ] {
            let err =
                cdc::MysqlChangeStream::resume_from_checkpoint(Some(&Position::new(hollow)), "/x")
                    .unwrap_err();
            assert_eq!(crate::error::classify_exit(&err), 5, "{err}");
            assert_eq!(
                crate::error::error_code(&err),
                Some("RIVET_SOURCE_CDC_CHECKPOINT_INVALID")
            );
            assert!(
                err.to_string().ends_with(&format!(
                    "Restore the file, or: {}",
                    crate::source::cdc::checkpoint_identity::RECOVER
                )),
                "the remedy must be anchor FIRST, then re-snapshot: {err}"
            );
        }
    }

    /// A binlog status row is read by position, and one that does not start with a file and a position is refused by code.
    #[test]
    fn a_binlog_status_row_without_a_file_and_a_position_is_refused_by_code() {
        use mysql::consts::ColumnType::MYSQL_TYPE_VAR_STRING;
        let row = |values: Vec<mysql::Value>| {
            let columns = values
                .iter()
                .map(|_| mysql::Column::new(MYSQL_TYPE_VAR_STRING));
            let columns = std::sync::Arc::from(columns.collect::<Vec<_>>());
            crate::mysql::cdc_server::binlog_coordinates(&mysql_common::row::new_row(
                values, columns,
            ))
        };
        let file = mysql::Value::Bytes(b"binlog.000002".to_vec());
        let good = row(vec![file.clone(), mysql::Value::UInt(157)]).unwrap();
        assert_eq!(good, ("binlog.000002".to_string(), 157));
        for bad in [vec![file.clone()], vec![file, mysql::Value::NULL], vec![]] {
            let err = row(bad).unwrap_err();
            crate::error::assert_coded(&err, "RIVET_INTERNAL_SOURCE_INVARIANT", 6);
        }
    }

    /// An anchor refused because the identity query failed keeps the query's own code when it has one, else the query-failed code.
    #[test]
    fn an_unverifiable_anchor_and_a_disabled_binlog_are_refused_by_code() {
        let dir = tempfile::tempdir().unwrap();
        let ckpt = dir.path().join("c.ckpt");
        let err = MysqlChangeStream::write_anchor(
            &ckpt,
            "binlog.000001",
            4,
            &Err(anyhow::Error::uncoded(std::io::Error::other("boom"))),
        )
        .unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_QUERY_FAILED", 1);
        let inner = crate::error::coded(crate::error::codes::SOURCE_CDC_PREREQUISITE, "x");
        let err =
            MysqlChangeStream::write_anchor(&ckpt, "binlog.000001", 4, &Err(inner)).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_CDC_PREREQUISITE", 1);
        assert!(!ckpt.exists(), "a refused anchor writes nothing");
        let err = binlog_disabled("binlog status empty");
        crate::error::assert_coded(&err, "RIVET_SOURCE_CDC_PREREQUISITE", 1);
        assert_eq!(
            err.to_string(),
            "mysql: binlog disabled (binlog status empty)"
        );
    }

    /// A drain of a dump with no transaction ends at the open-time end, which is handed out only when it lies in a newer file.
    #[test]
    fn a_quiet_dump_hands_out_the_end_of_a_newer_file_only() {
        use crate::source::cdc::{ChangeStream, DrainMode};
        for (end, files, want) in [
            (
                ("binlog.000009", "157"),
                &[
                    ("binlog.000007", 60),
                    ("binlog.000008", 65),
                    ("binlog.000009", 70),
                ][..],
                Some(("binlog.000009", 157, 70)),
            ),
            (("binlog.000007", "400"), &[("binlog.000007", 60)][..], None),
        ] {
            let url = crate::mysql::fake_server::dumping_quiet_files(end, files);
            let mut stream = cdc::MysqlChangeStream::open_on(
                crate::mysql::dial_conn(&url, None).unwrap(),
                cdc::Dial::of(&url, None),
                7,
                ("binlog.000007".into(), 157),
                DrainMode::BoundedAtOpen,
                ("uuid".into(), String::new()),
                Vec::new(),
            )
            .unwrap();
            assert!(stream.next_change().is_none(), "no change");
            let got = stream.drained_frontier().map(|p| p.json().clone());
            let want = want.map(|(file, pos, started)| {
                let mut at = serde_json::json!({"file": file, "pos": pos,
                    "server_uuid": "uuid", "gtid_executed": "", "commit": null});
                at[FILE_STARTED] = started.into();
                at
            });
            assert_eq!(got, want);
        }
    }

    /// A dump that stays up pauses outside a transaction, tells when it read the log to its end at open, and stops at the start of the file it is in.
    #[test]
    fn a_dump_that_stays_up_pauses_and_stops_at_the_file_it_is_in() {
        use crate::mysql::cdc::{Dial, MysqlChangeStream};
        use crate::source::cdc::{ChangeStream, DrainMode};
        let open = || {
            let url = crate::mysql::fake_server::dumping_quiet_files(
                ("binlog.000008", "157"),
                &[
                    ("binlog.000007", 60),
                    ("binlog.000008", 65),
                    ("binlog.000009", 70),
                ],
            );
            MysqlChangeStream::open_on(
                crate::mysql::dial_conn(&url, None).unwrap(),
                Dial::of(&url, None),
                7,
                ("binlog.000007".into(), 157),
                DrainMode::Continuous,
                ("uuid".into(), String::new()),
                Vec::new(),
            )
            .unwrap()
        };
        let mut stream = open();
        while stream.place.file != "binlog.000009" {
            assert!(stream.next_change().is_none(), "a pause");
            let behind = stream.place.file == "binlog.000007";
            let wait = stream.waiting().expect("the dump stays up");
            assert!(!(behind && wait.caught_up()));
        }
        assert!(stream.next_change().is_none());
        assert!(stream.drained_frontier().is_none(), "it still reads");
        let wait = stream.waiting().unwrap();
        assert!(wait.caught_up());
        wait.stop().unwrap();
        assert!(stream.next_change().is_none() && stream.waiting().is_none());
        let at = stream.drained_frontier().unwrap();
        let at = at.json();
        assert_eq!(
            (&at["file"], &at["pos"], &at[FILE_STARTED]),
            (&"binlog.000009".into(), &4.into(), &70.into())
        );
        let mut inside = open();
        inside.grants.in_transaction = true;
        assert!(inside.next_change().is_none());
        assert!(inside.waiting().is_none(), "read on to the end of the dump");
        assert!(inside.drained_frontier().is_none());
    }

    /// A grant change met in the log is not passed over when the server cannot be asked again; with none met, or no grants to hold to, nothing is asked.
    #[test]
    fn a_met_grant_change_stops_the_stream_when_the_grants_cannot_be_read_again() {
        use crate::source::cdc::{ChangeStream, DrainMode, ReadableColumns};
        let url = crate::mysql::fake_server::dumping_quiet_files(
            ("binlog.000007", "400"),
            &[("binlog.000007", 60)],
        );
        let mut stream = cdc::MysqlChangeStream::open_on(
            crate::mysql::dial_conn(&url, None).unwrap(),
            cdc::Dial::of("mysql://root@127.0.0.1:1/db", None),
            7,
            ("binlog.000007".into(), 157),
            DrainMode::BoundedAtOpen,
            ("uuid".into(), String::new()),
            vec!["db.t".into()],
        )
        .unwrap();
        stream.scope.bare_db = [("t".to_string(), "db".to_string())].into();
        let means = Some(("db".to_string(), "t".to_string()));
        assert_eq!(stream.resolved_identity("t"), means);
        let met = Some(("binlog.000007".to_string(), 200));
        stream.grants.pending = met.clone();
        assert!(stream.refuse_changed_grants().is_ok(), "no grants to hold");
        let readable = ReadableColumns {
            columns: vec!["id".into()],
            select: crate::sql::Statement::in_test(String::new()),
            unreadable: Vec::new(),
        };
        assert!(stream.readable_columns("t").is_none());
        stream.grants.readable = Some([("t".to_string(), readable)].into());
        let told = stream.readable_columns("t").expect("the resolved columns");
        assert_eq!(told.columns, ["id"]);
        assert!(stream.refuse_changed_grants().is_ok(), "no change met");
        stream.grants.pending = met;
        assert!(stream.refuse_changed_grants().is_err(), "a change met");
    }

    /// A captured table whose text, labels or bytes may read by another character set is not passed over when the server cannot be asked; another table, or one of UTF-8 alone, asks nothing.
    #[test]
    fn a_table_in_another_character_set_stops_the_stream_when_the_server_cannot_be_asked() {
        use crate::mysql::table_map_labels::tests::{table_map, tlv};
        let url = crate::mysql::fake_server::dumping_quiet_files(
            ("binlog.000007", "400"),
            &[("binlog.000007", 60)],
        );
        let stream = cdc::MysqlChangeStream::open_on(
            crate::mysql::dial_conn(&url, None).unwrap(),
            cdc::Dial::of("mysql://root@127.0.0.1:1/db", None),
            7,
            ("binlog.000007".into(), 157),
            crate::source::cdc::DrainMode::BoundedAtOpen,
            ("uuid".into(), String::new()),
            vec!["db.t".into()],
        )
        .unwrap();
        let name = tlv(4, vec![1, b'c']);
        let text = |collation: u8| table_map("v", [tlv(2, vec![collation]), name.clone()].concat());
        let label = [tlv(6, vec![1, 1, 0xE9]), tlv(10, vec![8]), name.clone()].concat();
        let (mut maps, dial) = (stream.maps, stream.dial);
        let ours = ["db.t".to_string()];
        let mut note = |tme, of: &[String]| maps.note_foreign_text(&tme, of, &dial);
        assert!(note(text(45), &ours).is_ok(), "utf8mb4");
        assert!(note(text(8), &ours).is_err(), "latin1");
        assert!(note(text(63), &ours).is_err(), "binary");
        assert!(
            note(table_map("e", label), &ours).is_err(),
            "a latin1 label"
        );
        assert!(
            note(text(8), &["db.other".to_string()]).is_ok(),
            "not captured"
        );
        assert!(maps.keep(text(8), &ours, &dial).is_err(), "nor kept");
        assert!(maps.keep(text(45), &ours, &dial).is_ok() && maps.by_id.len() == 1);
    }

    #[test]
    fn only_a_projecting_run_reads_a_denied_schema_read_as_moved_grants() {
        let denied = || {
            anyhow::Error::uncoded_of(
                &crate::mysql::errors::MYSQL,
                mysql::Error::MySqlError(mysql::MySqlError {
                    state: "42000".into(),
                    message: "SELECT command denied".into(),
                    code: 1143,
                }),
            )
        };
        assert!(grants_moved_mid_resolve(&[&MysqlEngine], true, &denied()));
        assert!(!grants_moved_mid_resolve(&[&MysqlEngine], false, &denied()));
        assert!(!grants_moved_mid_resolve(
            &[&MysqlEngine],
            true,
            &anyhow::Error::uncoded(std::io::Error::other("other"))
        ));

        let moved = schema_read_error(&[&MysqlEngine], true, "d.t", denied());
        assert_eq!(
            crate::error::code_of(&moved),
            Some(crate::error::codes::SOURCE_CDC_GRANTS_CHANGED)
        );
        assert!(format!("{moved:#}").contains("lost SELECT on a column of `d.t`"));
        for (projecting, err) in [
            (false, denied()),
            (true, anyhow::Error::uncoded(std::io::Error::other("other"))),
        ] {
            let said = format!("{err:#}");
            let kept = schema_read_error(&[&MysqlEngine], projecting, "d.t", err);
            assert_eq!(crate::error::code_of(&kept), None);
            assert_eq!(format!("{kept:#}"), said);
        }
    }

    #[test]
    fn mysql_cdc_open_names_the_refused_port() {
        let open = cdc::MysqlChangeStream::open_or_resume(
            "mysql://u:p@127.0.0.1:1/db",
            1,
            None,
            DrainMode::Continuous,
            None,
            vec![],
            None,
            None,
        );
        assert_names_refused_port(open.map(drop), MYSQL_CDC_HINT);
    }

    #[test]
    fn mysql_corrupt_checkpoint_error_is_not_masked_by_the_grants_hint() {
        let d = tempfile::tempdir().unwrap();
        let ckpt = d.path().join("ck.json");
        std::fs::write(&ckpt, b"{not valid json").unwrap();
        let cfg = CdcConfig {
            config_dir: std::path::PathBuf::from("."),
            url: "mysql://rivet:rivet@127.0.0.1:1/rivet".into(),
            checkpoint: Some(ckpt),
            drain: DrainMode::BoundedAtOpen,
            tls: None,
            opts: CdcOpts::of(crate::config::SourceType::Mysql, Vec::new()),
        };
        let Err(err) = create_change_stream(
            &MysqlEngine,
            &cfg,
            &crate::source::engine_interface::NothingKept,
            PeekBound::Unbounded,
        ) else {
            panic!("a corrupt checkpoint must error, not open a stream");
        };
        let msg = format!("{err:#}");
        assert!(
            msg.contains("corrupt or truncated"),
            "the error must be the clean corrupt-checkpoint message: {msg}"
        );
        assert!(
            !msg.contains("REPLICATION SLAVE") && !msg.contains("binlog_format"),
            "a checkpoint-file error must NOT carry the binlog-grants hint: {msg}"
        );
    }

    #[test]
    fn mysql_hollow_checkpoint_refusal_is_not_masked_by_the_grants_hint() {
        let d = tempfile::tempdir().unwrap();
        let ckpt = d.path().join("ck.json");
        for hollow in [&b"{\"pos\":4}"[..], &b"{\"file\":\"binlog.000001\"}"[..]] {
            std::fs::write(&ckpt, hollow).unwrap();
            let cfg = CdcConfig {
                config_dir: std::path::PathBuf::from("."),
                url: "mysql://rivet:rivet@127.0.0.1:1/rivet".into(),
                checkpoint: Some(ckpt.clone()),
                drain: DrainMode::BoundedAtOpen,
                tls: None,
                opts: CdcOpts::of(crate::config::SourceType::Mysql, Vec::new()),
            };
            let Err(err) = create_change_stream(
                &MysqlEngine,
                &cfg,
                &crate::source::engine_interface::NothingKept,
                PeekBound::Unbounded,
            ) else {
                panic!("a hollow checkpoint must be refused, not open a stream");
            };
            let msg = format!("{err:#}");
            assert!(
                msg.starts_with("checkpoint '") && !msg.contains("permissions/setup"),
                "the checkpoint refusal must come first, with no grants hint: {msg}"
            );
            assert_eq!(crate::error::classify_exit(&err), 5, "{msg}");
            assert_eq!(
                crate::error::error_code(&err),
                Some("RIVET_SOURCE_CDC_CHECKPOINT_INVALID")
            );
        }
    }

    #[test]
    fn resolve_cdc_columns_rejects_a_non_identifier_table() {
        for bad in ["orders; DROP TABLE x", "orders WHERE 1=1", "a b", "o'r", ""] {
            let err = resolve_cdc_columns(
                &MysqlEngine,
                &[],
                "mysql://u:p@127.0.0.1:3306/db",
                bad,
                None,
                &crate::types::ColumnOverrides::new(),
            )
            .expect_err(&format!("{bad:?} must be rejected"));
            assert!(
                err.to_string().contains("plain [schema.]table identifier"),
                "{bad:?} → {err}"
            );
        }
    }

    /// Live: every question of the open, asked on a session the server has killed, stops the open.
    #[test]
    #[ignore = "live: requires docker compose mysql (binlog_format=ROW)"]
    fn live_no_question_of_the_open_reads_a_killed_session_as_a_no() {
        type Question = fn(&mut Conn) -> Result<()>;
        let questions: [(&str, Question); 6] = [
            ("row image", |c| {
                crate::mysql::cdc_server::row_image_on(c).map(drop)
            }),
            ("compression", refuse_compressed_binlog),
            ("replica re-log", refuse_replica_without_relog),
            ("own database", |c| {
                crate::mysql::cdc_names::own_db_on(c).map(drop)
            }),
            ("bare name", |c| {
                crate::mysql::cdc_names::catalog_matches_of(c, "t").map(drop)
            }),
            ("routing", |c| {
                crate::mysql::cdc_names::check_configured_tables_are_routable(
                    c,
                    &["rivet.t".into()],
                )
            }),
        ];
        let mut admin =
            Conn::new(Opts::from_url("mysql://root:rivet@127.0.0.1:3307/rivet").unwrap()).unwrap();
        for (name, ask) in questions {
            let mut asked = Conn::new(Opts::from_url(URL).unwrap()).unwrap();
            assert!(ask(&mut asked).is_ok(), "{name}: a live session answers");
            admin
                .query_drop(format!("KILL {}", asked.connection_id()))
                .unwrap();
            assert!(ask(&mut asked).is_err(), "{name}");
        }
    }
}
