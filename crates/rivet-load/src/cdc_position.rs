//! The position a change stream of a config goes on from, as the state keeps it.

use std::borrow::Borrow;
use std::path::{Path, PathBuf};

use crate::config::capability::EngineCapabilities as _;
use crate::config::destination::continues_at;
use crate::config::{Config, DestinationType, ExportConfig, cdc_slot};
use crate::error::Result;
use crate::source::cdc::checkpoint_identity::{
    CheckpointOwner, RECOVER, checkpoint_invalid, drop_owner, log_gap, refuse_a_shared_checkpoint,
};
use crate::source::cdc::{CheckpointFile, Position, PositionStore, never_back, resolve_checkpoint};
use crate::state::{CdcPositionRow, CdcReader, CdcStream, StateStore, WentOnFrom};
use rivet_core::facade::change_order::stands_before;

/// What a checkpoint file is renamed to once the state keeps its position.
const MOVED: &str = ".moved-to-state";

/// The stream of `export` in the state; a local folder is named in full, so two directories with one config are two streams.
pub fn stream_of(config: &Config, export: &ExportConfig) -> CdcStream {
    let to = &export.destination;
    let folder = (to.destination_type == DestinationType::Local)
        .then_some(to.path.as_deref())
        .flatten()
        .and_then(|path| std::path::absolute(path).ok());
    CdcStream {
        export: export.name.clone(),
        source: config.source.state_key(),
        destination: folder.map_or_else(|| to.state_key(), |path| path.display().to_string()),
    }
}

/// The tables the stream `row` captures under the config that wrote it; `None` when that config no longer reads it.
fn still_read(row: &CdcPositionRow) -> Option<Vec<String>> {
    let config = Config::load(&row.reader.as_ref()?.config).ok()?;
    let of_row = |e: &&ExportConfig| e.cdc.is_some() && stream_of(&config, e) == row.stream;
    let export = config.exports.iter().find(of_row)?;
    Some(crate::config::cdc_captured_tables(export))
}

/// What of `row` its config reads no more, `None` when it reads it all; of a stream it still reads only the tables that left it, and only where they are `asked`, as a baseline covers what such a table missed.
fn read_no_more(row: CdcPositionRow, asked: bool) -> Option<CdcPositionRow> {
    let Some(theirs) = still_read(&row) else {
        return Some(row);
    };
    let mut by = row.reader.clone()?;
    by.tables
        .retain(|was| !theirs.iter().any(|now| may_be_one_table(was, now)));
    let left = asked
        && !by.tables.is_empty()
        && !seeded!("cdc-table-moved-out-loses-its-position", true, false);
    left.then_some(CdcPositionRow {
        reader: Some(by),
        ..row
    })
}

/// Whether two names as configs write them may be one table: a name without its schema is that of any.
fn may_be_one_table(a: &str, b: &str) -> bool {
    let bare = |name: &str| name.rsplit('.').next().unwrap_or_default().to_lowercase();
    a.eq_ignore_ascii_case(b) || (bare(a) == bare(b) && !(a.contains('.') && b.contains('.')))
}

/// Whether the stream `row` read `table`; one whose tables cannot be told may have.
fn reads(row: &CdcPositionRow, table: &str) -> bool {
    row.reader.as_ref().is_some_and(|by| {
        by.tables.is_empty() || by.tables.iter().any(|was| may_be_one_table(was, table))
    })
}

/// Where a position was found.
enum Found {
    /// On the stream's own row.
    Kept(Position),
    /// Nowhere, and the stream was told to start over.
    StartsOver,
    /// In the checkpoint file an earlier release wrote.
    InFile(Position),
    /// On the row the stream had before its destination, its source or its name was changed.
    Before(CdcStream, Position),
    /// Nowhere.
    Nothing,
}

/// The position of one stream in the state `S`; a stream whose config no state was made for yet has its old checkpoint file alone.
pub struct StreamPosition<S> {
    state: Option<S>,
    stream: CdcStream,
    me: CheckpointOwner,
    reader: CdcReader,
    file: Option<PathBuf>,
    /// Whether the server holds the log for this reader, so a stream without a row goes on from there.
    pinned: bool,
    /// Whether no table of the stream ever gets a baseline, so a change it misses is lost.
    changes_only: bool,
    /// Whether the run takes every baseline again, so neither what its server-held log stood at nor an earlier place of the stream matters.
    anew: bool,
}

impl<S: Borrow<StateStore>> StreamPosition<S> {
    /// The position of the stream of `export` of the config at `config_path`.
    pub fn of(config: &Config, export: &ExportConfig, config_path: &str, state: Option<S>) -> Self {
        let path = Path::new(config_path);
        let dir = path.parent().unwrap_or(Path::new("."));
        let named = export.cdc.as_ref().and_then(|c| c.checkpoint.as_deref());
        let me = CheckpointOwner::export(path, &export.name);
        let tables = crate::config::cdc_captured_tables(export);
        Self {
            state,
            stream: stream_of(config, export),
            reader: CdcReader {
                config: me.config().into(),
                spelling: export.spelling.clone(),
                tables,
                slot: cdc_slot(export).into(),
            },
            me,
            file: named.map(|raw| resolve_checkpoint(raw, dir)),
            pinned: config.source.source_type.pins_log_for_reader(),
            changes_only: export
                .cdc
                .as_ref()
                .is_none_or(|c| c.captures_changes_only()),
            anew: false,
        }
    }

    /// This position for a run that takes every baseline again, when `anew`: a server that holds the log is asked instead, and no earlier place is looked for.
    pub fn read_anew(self, anew: bool) -> Self {
        Self { anew, ..self }
    }

    /// The position `text` of a row, refused when it cannot be read.
    fn read(&self, text: &str) -> Result<Position> {
        serde_json::from_str(text).map(Position::new).map_err(|e| {
            checkpoint_invalid(format!(
                "the position of {} is corrupt or truncated (not valid JSON: {e}) — refusing to \
                 treat it as absent and anchor at the current position, which would skip every \
                 change since it was kept. Restore it, or: {}",
                self.in_the_state(),
                RECOVER
            ))
        })
    }

    /// The position the old checkpoint file holds.
    fn in_file(&self) -> Result<Option<Position>> {
        let file = self.file.as_deref();
        Ok(file.map(Position::load).transpose()?.flatten())
    }

    /// The position of `rows` no other stands past.
    fn furthest(&self, rows: Vec<CdcPositionRow>) -> Result<Option<Position>> {
        let mut last: Option<Position> = None;
        for text in rows.into_iter().filter_map(|row| row.position) {
            let at = self.read(&text)?;
            if last
                .as_ref()
                .is_none_or(|was| stands_before(was.json(), at.json()))
            {
                last = Some(at);
            }
        }
        Ok(last)
    }

    /// The rows the stream goes on from, the one that stands first in the log at the front: for each of its tables the last one written that read it, of its `own` and those an edit of its config ties it to, and for a table none of them read, of the streams it may have been before an edit.
    fn goes_on_from(&self, own: Option<CdcPositionRow>) -> Result<Vec<CdcPositionRow>> {
        let Some(state) = self.state.as_ref().map(|s| s.borrow().cdc_positions()) else {
            return Ok(Vec::new());
        };
        let mut rows = Vec::new();
        let mut left = Vec::new();
        let written = state.of_config(self.me.config())?;
        let mut ended = self.of_no_reader(written.clone());
        if let Some(own) = own {
            rows = Self::made_from(&own, written.clone());
            rows.retain(|row| self.edited(row));
            rows = self.of_no_reader(rows);
            left.clone_from(&own.left);
            rows.push(own);
        }
        rows.sort_by(|a, b| b.updated_at.cmp(&a.updated_at));
        let gained = |table: &&String| !rows.iter().any(|row| reads(row, table));
        let gained: Vec<&String> = self.reader.tables.iter().filter(gained).collect();
        if rows.is_empty()
            || (!gained.is_empty() && !seeded!("cdc-joined-table-loses-its-position", true, false))
        {
            let mut before = state.before_a_change_of(&self.stream)?;
            before.retain(|row| self.was_read_here(row));
            before = self.of_no_reader(before);
            if self.changes_only {
                before.extend(left);
                let mut here = self.left_in_this_config(written);
                here.retain(|row| {
                    let same = |was: &CdcPositionRow| {
                        was.stream == row.stream && was.updated_at == row.updated_at
                    };
                    !before.iter().any(same)
                });
                before.extend(here);
            }
            before.retain(|row| gained.iter().any(|table| reads(row, table)));
            before.sort_by(|a, b| b.updated_at.cmp(&a.updated_at));
            rows.extend(before);
        }
        ended.extend(rows.iter().cloned());
        let of_table = |table: &String| self.of_table(table, &rows, &ended);
        let mut of_tables: Vec<usize> = self.reader.tables.iter().flat_map(of_table).collect();
        of_tables.sort_unstable();
        of_tables.dedup();
        let mut from: Vec<CdcPositionRow> = Vec::new();
        for row in of_tables.into_iter().filter_map(|i| rows.get(i)) {
            let first = match from.first() {
                Some(first) => self.stands_first(row, first)?,
                None => true,
            };
            let at = if first { 0 } else { from.len() };
            from.insert(at, row.clone());
        }
        Ok(from)
    }

    /// What of `rows` no config reads any more.
    fn of_no_reader(&self, rows: Vec<CdcPositionRow>) -> Vec<CdcPositionRow> {
        rows.into_iter()
            .filter_map(|row| read_no_more(row, self.changes_only))
            .collect()
    }

    /// Of `rows` of this config, what it holds for the tables no export but this one reads now, those of an export it has no more and those that left one it still has: such a table came from there, whatever the name and the place of this export are.
    fn left_in_this_config(&self, rows: Vec<CdcPositionRow>) -> Vec<CdcPositionRow> {
        let Ok(config) = Config::load(self.me.config()) else {
            return Vec::new();
        };
        let others = config
            .exports
            .iter()
            .filter(|e| e.cdc.is_some() && e.name != self.stream.export);
        let read: Vec<String> = others
            .flat_map(crate::config::cdc_captured_tables)
            .collect();
        let is_read = |was: &String| read.iter().any(|now| may_be_one_table(was, now));
        rows.into_iter()
            .filter(|row| row.stream != self.stream && row.stream.source == self.stream.source)
            .filter_map(|row| read_no_more(row, true))
            .filter_map(|mut row| {
                let by = row.reader.as_mut()?;
                by.tables.retain(|was| !is_read(was));
                let apart = self.reader.spelling.keeps_apart(&by.spelling);
                (!apart && !by.tables.is_empty()).then_some(row)
            })
            .collect()
    }

    /// The rows of `rows`, the latest first, the stream may be one of for `table`: of those none of `ended`, the streams no config reads any more, is known to have been later, the ones of its variables and values, else the ones that take some of them more or less, else all. The first of them in the log is gone on from, so whichever it was, no change is skipped. Where the server holds the log and all read it through the slot of this one, the slot stands where the last of them stopped.
    fn of_table(
        &self,
        table: &str,
        rows: &[CdcPositionRow],
        ended: &[CdcPositionRow],
    ) -> Vec<usize> {
        let gone_on = |row: &CdcPositionRow| {
            let to = |later: &CdcPositionRow| reads(later, table) && later.went_on_from(row);
            ended.iter().any(to)
        };
        let ours = &self.reader.spelling.variables;
        let taken = |row: &CdcPositionRow| {
            let by = row.reader.as_ref();
            by.map(|by| by.spelling.variables.clone())
                .unwrap_or_default()
        };
        let part_of_ours = |row: &CdcPositionRow| {
            let (theirs, in_both) = (taken(row), |(name, value)| ours.get(name) == Some(value));
            let shared = theirs.iter().filter(|of| in_both(*of)).count();
            shared > 0 && shared == ours.len().min(theirs.len())
        };
        let of = |is_one: &dyn Fn(&CdcPositionRow) -> bool| -> Vec<usize> {
            let read = rows.iter().enumerate().filter(|(_, row)| reads(row, table));
            read.filter(|(_, row)| is_one(row))
                .map(|(i, _)| i)
                .collect()
        };
        let may_be = [
            of(&|row| !gone_on(row) && taken(row) == *ours),
            of(&|row| !gone_on(row) && part_of_ours(row)),
            of(&|row| !gone_on(row)),
            of(&|_| true),
        ];
        let found = may_be.into_iter().find(|rows| !rows.is_empty());
        let mut found = found.unwrap_or_default();
        let read_ours = |row: &CdcPositionRow| {
            let by = row.reader.as_ref();
            row.stream != self.stream && by.is_some_and(|by| by.slot == self.reader.slot)
        };
        if self.pinned && found.iter().filter_map(|i| rows.get(*i)).all(read_ours) {
            found.truncate(1);
        }
        if seeded!(
            "cdc-variables-edited-goes-on-from-the-last-row",
            true,
            false
        ) {
            found.truncate(1);
        }
        found
    }

    /// Refuse to go on from `rows` of several streams where the server holds the log for its reader and one of them read another slot: this one's does not hold all that one left.
    fn refuse_another_log(&self, rows: &[CdcPositionRow]) -> Result<()> {
        let slot_of = |row: &CdcPositionRow| row.reader.as_ref().map(|by| by.slot.clone());
        let other = rows.iter().find_map(|row| {
            let slot = slot_of(row).filter(|slot| *slot != self.reader.slot)?;
            row.position.is_some().then_some((row, slot))
        });
        let Some((row, slot)) =
            other.filter(|_| self.pinned && self.changes_only && rows.len() > 1)
        else {
            return Ok(());
        };
        Err(log_gap(format!(
            "cdc: export '{}' joins streams that were read through several slots. Export '{}' read \
             {} through slot '{slot}', and slot '{}' need not hold every change made to it since. \
             Nothing was read. To lose nothing, put the earlier exports back, each with its slot. \
             To accept the loss of those changes and go on from where slot '{}' stands, run `rivet \
             state reset` for the export; or: {RECOVER}",
            self.stream.export,
            row.stream.export,
            row.reader
                .as_ref()
                .map(|by| by.tables.join(", "))
                .unwrap_or_default(),
            self.reader.slot,
            self.reader.slot,
        )))
    }

    /// The rows of `rows` an edit made from `own`, or from one an edit made from it.
    fn made_from(own: &CdcPositionRow, rows: Vec<CdcPositionRow>) -> Vec<CdcPositionRow> {
        let (mut made, mut left) = (Vec::new(), rows);
        left.retain(|row| row.stream != own.stream);
        loop {
            let of_these = |row: &CdcPositionRow, made: &[CdcPositionRow]| {
                let edit_of = |was: &CdcPositionRow| {
                    let by = was.reader.as_ref();
                    row.was_once(&was.stream)
                        && by.is_some_and(|by| row.is_an_edit_of(&was.stream, by))
                };
                edit_of(own) || made.iter().any(edit_of)
            };
            let (more, rest): (Vec<_>, Vec<_>) =
                left.into_iter().partition(|row| of_these(row, &made));
            if more.is_empty()
                || seeded!("cdc-edit-taken-back-goes-on-from-the-old-row", true, false)
            {
                return made;
            }
            made.extend(more);
            left = rest;
        }
    }

    /// Whether the stream goes on from `row` rather than from `first`, the later written of the two: it stands before it in the log, or in another log, and was not told to start over.
    fn stands_first(&self, row: &CdcPositionRow, first: &CdcPositionRow) -> Result<bool> {
        let (Some(row), Some(first)) = (&row.position, &first.position) else {
            return Ok(row.position.is_some());
        };
        let (row, first) = (self.read(row)?, self.read(first)?);
        Ok(row != first && !stands_before(first.json(), row.json()))
    }

    /// Whether the stream `row` may be this one before an edit: it read a table of this one, through the same slot or by this config; through another slot under another value of a variable it is a stream beside this one, and so it is under another value of one the checkpoint takes.
    fn was_read_here(&self, row: &CdcPositionRow) -> bool {
        let same_log = |was: &CdcReader| {
            let here = was.config == self.reader.config;
            let (ours, theirs) = (&self.reader.spelling, &was.spelling);
            !(here
                && seeded!(
                    "cdc-checkpoint-variable-not-told-apart",
                    false,
                    ours.keeps_apart(theirs)
                ))
                && (was.slot == self.reader.slot || (here && !theirs.is_beside(ours)))
        };
        seeded!(
            "cdc-position-taken-from-another-stream",
            row.reader.is_some(),
            row.reader.as_ref().is_some_and(same_log)
                && self.reader.tables.iter().any(|table| reads(row, table))
        )
    }

    /// Whether an edit of this config ties the stream to `row`; another value of a variable is no edit, and both streams may be read.
    fn edited(&self, row: &CdcPositionRow) -> bool {
        row.is_an_edit_of(&self.stream, &self.reader)
    }

    /// The stream's own row, `None` for one release 0.35 wrote.
    fn own_row(&self) -> Result<Option<CdcPositionRow>> {
        let state = self.state.as_ref().map(|s| s.borrow().cdc_positions());
        let row = state.map(|s| s.of(&self.stream)).transpose()?.flatten();
        Ok(row.filter(|row| row.reader.is_some()))
    }

    /// Where the position of the stream is: its row or the one an edit taken back left it for, else the file an earlier release wrote, else the row it had before its config was changed; writes nothing.
    fn found(&self) -> Result<Found> {
        if let Some(own) = self.own_row()? {
            let from = match self.anew {
                true => Vec::new(),
                false => self.goes_on_from(Some(own.clone()))?,
            };
            self.refuse_another_log(&from)?;
            return self.at_row(from.into_iter().next().unwrap_or(own));
        }
        if let Some(position) = self.in_file()? {
            return Ok(Found::InFile(position));
        }
        let state = self.state.as_ref().map(|s| s.borrow().cdc_positions());
        let of_0_35 = state.map(|s| s.of_0_35(&self.stream)).transpose()?;
        if let Some(position) = self.furthest(of_0_35.unwrap_or_default())? {
            return Ok(Found::Kept(position));
        }
        if self.anew {
            return Ok(Found::Nothing);
        }
        let from = self.goes_on_from(None)?;
        self.refuse_another_log(&from)?;
        match from.into_iter().next() {
            Some(row) => self.at_row(row),
            None => Ok(Found::Nothing),
        }
    }

    /// The position `row` holds, as this stream finds it.
    fn at_row(&self, row: CdcPositionRow) -> Result<Found> {
        let Some(text) = row.position else {
            return Ok(Found::StartsOver);
        };
        let at = self.read(&text)?;
        Ok(match row.stream == self.stream {
            true => Found::Kept(at),
            false => Found::Before(row.stream, at),
        })
    }

    /// Keep `position` on the stream's row, `None` to start over, and with it the rows it goes on from; only those known to be its.
    fn keep(&self, position: Option<&str>) -> Result<()> {
        let own = self.own_row()?;
        let left = own
            .as_ref()
            .map(|own| self.left_of(own))
            .unwrap_or_default();
        let mut from = own
            .as_ref()
            .map(|own| own.came_from.clone())
            .unwrap_or_default();
        let gone_on = self.goes_on_from(own)?;
        for was in gone_on.iter().filter(|row| self.is_known_from(row)) {
            from.retain(|before| before.stream != was.stream);
            from.push(WentOnFrom {
                stream: was.stream.clone(),
                written: was.updated_at.clone(),
            });
        }
        let rows = self.keeper()?.cdc_positions();
        rows.record(&self.stream, &self.reader, position, &from, &left)
    }

    /// What `own` held for each table the export captures no more, as it stood when the stream last read it.
    fn left_of(&self, own: &CdcPositionRow) -> Vec<CdcPositionRow> {
        let gone = |was: &&String| {
            let now = &self.reader.tables;
            !now.iter().any(|now| may_be_one_table(was, now))
        };
        let read = own.reader.iter().flat_map(|by| &by.tables);
        let mut left: Vec<CdcPositionRow> =
            read.filter(gone).map(|table| own.of_table(table)).collect();
        let before = own.left.iter().filter(|row| {
            let was = row.reader.iter().flat_map(|by| &by.tables);
            was.into_iter().any(|was| gone(&was))
        });
        left.extend(before.cloned());
        left
    }

    /// Whether the stream `row` is known to be this one now, so no other is to go on from it.
    fn is_known_from(&self, row: &CdcPositionRow) -> bool {
        let by = row.reader.as_ref();
        row.stream != self.stream
            && by.is_some_and(|by| self.reader.spelling.takes_all_of(&by.spelling))
    }

    /// Refuse a stream another config reads too, over other tables: each would skip the changes the other read; writes nothing.
    pub fn refuse_a_shared_stream(&self) -> Result<()> {
        let state = self.state.as_ref().map(|s| s.borrow().cdc_positions());
        let row = state.map(|s| s.of(&self.stream)).transpose()?.flatten();
        if row.is_none()
            && let Some(file) = &self.file
        {
            refuse_a_shared_checkpoint(file, &self.me)?;
        }
        let Some(row) = row
            .filter(|r| r.reader.as_ref().map(|by| by.config.as_str()) != Some(self.me.config()))
        else {
            return Ok(());
        };
        let Some(theirs) = still_read(&row).filter(|theirs| *theirs != self.reader.tables) else {
            return Ok(());
        };
        crate::rivet_bail!(
            crate::error::codes::SOURCE_CDC_CHECKPOINT_SHARED,
            "cdc: export '{}' of config '{}' reads the same source into the same destination under \
             the same name and captures other tables ({}; this one: {}), so the two are one stream \
             in the state DB, and each would skip the changes the other read. Nothing was read. \
             Give this export a name or a destination of its own. If this config replaces that one \
             (an edited copy of it), delete or rename that config and run this one again",
            self.stream.export,
            row.reader.map(|by| by.config).unwrap_or_default(),
            theirs.join(", "),
            self.reader.tables.join(", ")
        );
    }

    /// Bring the position of an old checkpoint file onto the stream's own row before a run reads it, and rename the file; the row of an earlier destination, source or name is left as it is and read until the run keeps a position of its own.
    pub fn settle(&self) -> Result<()> {
        self.refuse_a_shared_stream()?;
        match self.found()? {
            Found::InFile(position) => {
                self.save(&position)?;
            }
            Found::Before(was, _) => {
                log::info!(
                    "cdc: {} goes on from the position kept for export '{}' of {} into {}",
                    self.in_the_state(),
                    was.export,
                    crate::state::shown_source(&was.source),
                    was.destination
                );
                let (here, name) = (&self.stream.destination, &was.export);
                if !continues_at(&was.destination, here, name) {
                    log::warn!(
                        "cdc: export '{}' goes on where export '{}' stopped, into another place: the \
                         changes delivered before this run stay in {}, and none of them is written \
                         to {} again",
                        self.stream.export,
                        was.export,
                        was.destination,
                        self.stream.destination
                    );
                }
            }
            Found::Kept(_) | Found::StartsOver | Found::Nothing => {}
        }
        self.retire_the_file();
        Ok(())
    }

    /// Rename the old checkpoint file once the state keeps the stream; it is the way back to an earlier release. A file another reader took since is theirs.
    fn retire_the_file(&self) {
        let file = self.file.as_deref().filter(|f| f.is_file());
        let Some(file) = file.filter(|f| refuse_a_shared_checkpoint(f, &self.me).is_ok()) else {
            return;
        };
        let to = moved(file);
        match std::fs::rename(file, &to) {
            Ok(()) => log::info!(
                "cdc: {} is kept in the state DB now; its checkpoint file is renamed to '{}', only \
                 an earlier release needs it",
                self.in_the_state(),
                to.display()
            ),
            Err(e) => log::warn!(
                "cdc: {} is kept in the state DB now, and its checkpoint file '{}' could not be \
                 renamed ({e}); nothing reads it",
                self.in_the_state(),
                file.display()
            ),
        }
        drop_owner(file);
    }

    /// Keep `from`, where a run that ended well went on from, when it kept nothing else, `None` for the beginning: the row it was read from, or the next one written, is another stream's, which reads on.
    pub fn keep_the_start(&self, from: Option<&Position>) -> Result<()> {
        if self.own_row()?.is_some() || seeded!("cdc-idle-first-run-keeps-no-position", true, false)
        {
            return Ok(());
        }
        self.keep(from.map(|at| at.json().to_string()).as_deref())
    }

    /// The file an earlier run moved this stream's position out of, when the state keeps no position of it.
    pub fn moved_out_of(&self) -> Option<PathBuf> {
        self.file.as_deref().map(moved).filter(|f| f.is_file())
    }

    /// Whether nothing at all is known of the position: no row, not even one that says to start over, and no file.
    pub fn is_unknown(&self) -> Result<bool> {
        Ok(matches!(self.found()?, Found::Nothing))
    }

    /// Record that the stream starts over.
    pub fn start_over(&self) -> Result<()> {
        self.keep(None)?;
        self.retire_the_file();
        Ok(())
    }

    /// Record that the stream starts over when the run that ends now has anchored it.
    pub fn forget_the_anchor(&self) -> Result<()> {
        match self.found()? {
            Found::Kept(_) => self.start_over(),
            Found::StartsOver | Found::InFile(_) | Found::Before(..) | Found::Nothing => Ok(()),
        }
    }

    /// The state, which a run always has.
    fn keeper(&self) -> Result<&StateStore> {
        self.state.as_ref().map(Borrow::borrow).ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::INTERNAL_STATE_INVARIANT,
                "a change stream keeps its position without a state",
            )
        })
    }

    /// The stream as a message names it.
    fn in_the_state(&self) -> String {
        format!("export {} in the state DB", self.stream.export)
    }
}

/// The name the checkpoint at `file` is renamed to.
fn moved(file: &Path) -> PathBuf {
    let mut name = file.as_os_str().to_os_string();
    name.push(MOVED);
    PathBuf::from(name)
}

impl<S: Borrow<StateStore>> PositionStore for StreamPosition<S> {
    fn load(&self) -> Result<Option<Position>> {
        let found = self.found()?;
        if self.anew && self.pinned {
            return Ok(None);
        }
        Ok(match found {
            Found::Kept(at) | Found::InFile(at) | Found::Before(_, at) => Some(at),
            Found::StartsOver | Found::Nothing => None,
        })
    }

    fn save(&self, position: &Position) -> Result<()> {
        let text = position.json().to_string();
        let keep = || self.keep(Some(&text));
        match self.own_row()?.is_none() && matches!(self.found()?, Found::Before(..)) {
            true => keep(),
            false => never_back(self, position, keep),
        }
    }

    fn place(&self) -> String {
        match (self.found(), &self.file) {
            (Ok(Found::InFile(_)), Some(file)) => CheckpointFile(file.clone()).place(),
            _ => self.in_the_state(),
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::cdc_position::{StreamPosition, may_be_one_table, stream_of};
    use crate::config::{Config, ExportConfig};
    use crate::source::cdc::{Position, PositionStore as _};
    use crate::state::StateStore;
    use rivet_core::facade::change_order::stands_before;

    const PINNED: &str = "postgres";

    /// Every engine whose server does not hold the log for its reader.
    const UNPINNED: [&str; 4] = ["mysql", "mssql", "oracle", "mongo"];

    /// What sets one config of these tests apart.
    #[derive(Clone, Copy)]
    struct Of<'a> {
        slot: &'a str,
        file: &'a str,
        engine: &'a str,
        host: &'a str,
        export: &'a str,
        table: &'a str,
        out: &'a str,
    }

    const O: Of<'_> = Of {
        slot: "s",
        file: "rivet.yaml",
        engine: "mysql",
        host: "h",
        export: "o",
        table: "orders",
        out: "out",
    };

    /// The host `name` of the tests in `dir` alone, as they share one PostgreSQL state.
    fn host(dir: &std::path::Path, name: &str) -> String {
        let dir = dir.display().to_string().to_lowercase();
        let of_dir = dir.chars().filter(char::is_ascii_alphanumeric);
        format!("{name}.{}", of_dir.collect::<String>())
    }

    /// The text of the config `of` in `dir`.
    fn yaml_of(dir: &std::path::Path, of: Of<'_>) -> String {
        let scheme = match of.engine {
            "mssql" => "sqlserver",
            other => other,
        };
        format!(
            "source:\n  type: {}\n  url: \"{scheme}://u:p@{}/app\"\nexports:\n  - name: {}\n    \
             {}\n    mode: cdc\n    format: parquet\n    \
             cdc: {{ slot: {}, capture_instance: dbo_t, checkpoint: ./o.ckpt }}\n    \
             destination: {{ type: local, path: \"{}\" }}\n",
            of.engine,
            host(dir, of.host),
            of.export,
            match of.table.contains(',') {
                true => format!("tables: [{}]", of.table),
                false => format!("table: {}", of.table),
            },
            of.slot,
            dir.join(of.out).display()
        )
    }

    /// The config `of` written into `dir`: its path, itself and its one stream.
    fn written(dir: &std::path::Path, of: Of<'_>) -> (String, Config, ExportConfig) {
        let path = dir.join(of.file);
        std::fs::write(&path, yaml_of(dir, of)).unwrap();
        let path = path.display().to_string();
        let config = Config::load(&path).unwrap();
        let export = config.exports[0].clone();
        (path, config, export)
    }

    /// The position of the stream of the config `of` in `dir`.
    fn position<'s>(
        dir: &std::path::Path,
        of: Of<'_>,
        state: &'s StateStore,
    ) -> StreamPosition<&'s StateStore> {
        let (path, config, export) = written(dir, of);
        StreamPosition::of(&config, &export, &path, Some(state))
    }

    fn at(n: i64) -> Position {
        Position::new(serde_json::json!({ "lsn": format!("0/{n}") }))
    }

    /// Both state backends this process reaches, each with a folder of its own.
    fn each_backend(test: impl Fn(&StateStore, &std::path::Path)) {
        let stores = [
            Some(StateStore::open_in_memory().unwrap()),
            StateStore::postgres_for_test(),
        ];
        for state in stores.into_iter().flatten() {
            test(&state, tempfile::tempdir().unwrap().path());
        }
    }

    /// What a run keeps is what the next one reads, named as the state's, and no file is made.
    #[test]
    fn a_position_is_kept_in_the_state_and_in_no_file() {
        each_backend(|state, dir| {
            for engine in UNPINNED.into_iter().chain([PINNED]) {
                let own = Of {
                    engine,
                    export: engine,
                    out: engine,
                    ..O
                };
                let p = position(dir, own, state);
                assert_eq!(p.load().unwrap(), None);
                assert!(p.is_unknown().unwrap());
                p.settle().unwrap();
                p.save(&at(1)).unwrap();
                p.save(&at(2)).unwrap();
                p.save(&at(1)).unwrap();
                assert_eq!(p.load().unwrap(), Some(at(2)), "{engine}");
                assert_eq!(p.place(), format!("export {engine} in the state DB"));
                p.forget_the_anchor().unwrap();
                assert_eq!(p.load().unwrap(), None);
                assert!(!p.is_unknown().unwrap(), "it was told to start over");
                p.save(&at(1)).unwrap();
                assert_eq!(p.load().unwrap(), Some(at(1)), "a new start may be earlier");
                p.start_over().unwrap();
            }
            let names = std::fs::read_dir(dir).unwrap();
            let names: Vec<_> = names.map(|e| e.unwrap().file_name()).collect();
            assert_eq!(names, ["rivet.yaml"]);
        });
    }

    /// A file of an earlier release is read before anything is written, moved once, and read no more; a stop between the two writes leaves nothing to lose.
    #[test]
    fn a_checkpoint_file_is_moved_into_the_state_once() {
        each_backend(|state, dir| {
            let (file, moved) = (dir.join("o.ckpt"), dir.join("o.ckpt.moved-to-state"));
            let owner = dir.join("o.ckpt.owner");
            let p = position(dir, O, state);
            at(1).save(&file).unwrap();
            crate::source::cdc::checkpoint_identity::claim_checkpoint(&file, &p.me).unwrap();
            assert_eq!(p.load().unwrap(), Some(at(1)));
            assert_eq!(p.place(), file.display().to_string());
            assert!(file.exists() && owner.exists(), "a question writes nothing");
            p.settle().unwrap();
            assert_eq!(p.place(), "export o in the state DB");
            assert!(!file.exists() && !owner.exists());
            assert_eq!(Position::load(&moved).unwrap(), Some(at(1)));
            assert_eq!(p.moved_out_of(), Some(moved.clone()));
            p.save(&at(5)).unwrap();
            at(1).save(&file).unwrap();
            assert_eq!(p.load().unwrap(), Some(at(5)), "the row decides");
            p.settle().unwrap();
            assert_eq!(p.load().unwrap(), Some(at(5)));
            assert!(!file.exists() && moved.exists());
            let command = crate::source::cdc::checkpoint_identity::CheckpointOwner::command();
            crate::source::cdc::checkpoint_identity::claim_checkpoint(&file, &command).unwrap();
            at(9).save(&file).unwrap();
            p.settle().unwrap();
            assert_eq!(p.load().unwrap(), Some(at(5)));
            assert_eq!(
                Position::load(&file).unwrap(),
                Some(at(9)),
                "the file `rivet cdc` keeps there is its own"
            );
        });
    }

    /// The row 0.35 wrote beside a file names no config: the file decides over it once, and without a file the row does.
    #[test]
    fn the_file_of_0_35_decides_over_the_row_it_wrote_beside_it() {
        each_backend(|state, dir| {
            for with_file in [false, true] {
                let export = if with_file { "both" } else { "row" };
                let p = position(dir, Of { export, ..O }, state);
                p.save(&at(1)).unwrap();
                state.exec_for_test(&format!(
                    "UPDATE cdc_position SET config = NULL WHERE export_name = '{export}' AND source LIKE '%{}%'",
                    host(dir, "h")
                ));
                let file = dir.join("o.ckpt");
                if with_file {
                    at(2).save(&file).unwrap();
                }
                let want = Some(at(if with_file { 2 } else { 1 }));
                assert_eq!(p.load().unwrap(), want);
                p.settle().unwrap();
                assert_eq!(p.load().unwrap(), want);
                assert!(!file.exists());
            }
        });
    }

    /// 0.35 kept the position of one stream under the destination as written and under each day or name a run filled in: the stream goes on from the furthest of them, and a row of another place is no part of it.
    #[test]
    fn a_stream_of_0_35_goes_on_from_the_furthest_of_its_rows() {
        let layouts = [
            ("lit", "lit", "lit2"),
            ("{export}", "o", "other"),
            ("{table}/x", "o/x", "other/x"),
            ("{date}/{export}", "2026-12-31/o", "latest/o"),
        ];
        each_backend(|state, dir| {
            for (i, (written, filled, elsewhere)) in layouts.into_iter().enumerate() {
                let host = format!("h{i}");
                let engine = PINNED;
                let of = |out| Of {
                    out,
                    host: &host,
                    engine,
                    ..O
                };
                for (out, n) in [(written, 3), (filled, 7), (elsewhere, 9)] {
                    position(dir, of(out), state).save(&at(n)).unwrap();
                }
                state.exec_for_test(&format!(
                    "UPDATE cdc_position SET config = NULL WHERE source LIKE '%{}%'",
                    self::host(dir, &host)
                ));
                let p = position(dir, of(written), state);
                assert_eq!(p.load().unwrap(), Some(at(7)), "{written}");
                p.settle().unwrap();
                let left = || state.cdc_positions().of_0_35(&p.stream).unwrap().len();
                let rows = if written == filled { 1 } else { 2 };
                assert_eq!(
                    left(),
                    rows,
                    "{written}: nothing is written before a run keeps one"
                );
                p.save(&at(8)).unwrap();
                assert_eq!(p.load().unwrap(), Some(at(8)), "{written}");
                assert_eq!(left(), 0, "{written}: one row replaces them");
                p.forget_the_anchor().unwrap();
                assert_eq!(p.load().unwrap(), None, "{written}: told to start over");
            }
        });
    }

    /// A stream whose destination, host or name was edited in its config goes on from what it kept; one whose old config still reads the old stream starts on its own.
    #[test]
    fn an_edited_stream_goes_on_from_the_position_it_kept() {
        let edits = [
            Of { out: "new", ..O },
            Of { host: "h2", ..O },
            Of { export: "o2", ..O },
        ];
        each_backend(|state, dir| {
            for engine in UNPINNED.into_iter().chain([PINNED]) {
                for (i, edit) in edits.into_iter().enumerate() {
                    for still_read in [true, false] {
                        let dir = dir.join(format!("{engine}{i}{still_read}"));
                        std::fs::create_dir(&dir).unwrap();
                        let before = position(&dir, Of { engine, ..O }, state);
                        before.save(&at(7)).unwrap();
                        let file = if still_read { "copy.yaml" } else { O.file };
                        let now = position(
                            &dir,
                            Of {
                                file,
                                engine,
                                ..edit
                            },
                            state,
                        );
                        let want = (!still_read).then(|| at(7));
                        let case = format!("{engine}, edit {i}, still read {still_read}");
                        assert_eq!(now.load().unwrap(), want, "{case}");
                        now.settle().unwrap();
                        assert_eq!(now.load().unwrap(), want, "{case}");
                        let own = state.cdc_positions().of(&now.stream).unwrap();
                        assert_eq!(own, None, "a run that fails leaves no row: {case}");
                        if !still_read {
                            now.save(&at(8)).unwrap();
                            assert_eq!(
                                before.load().unwrap(),
                                Some(at(7)),
                                "the earlier row stays"
                            );
                        }
                    }
                }
            }
        });
    }

    /// An edit taken back goes on from where the stream stands now, however many edits lie between, and a stream told to start over in between starts over.
    #[test]
    fn an_edit_taken_back_goes_on_from_where_the_stream_stands() {
        each_backend(|state, dir| {
            for engine in UNPINNED.into_iter().chain([PINNED]) {
                let of = |edit: Of<'static>| position(dir, Of { engine, ..edit }, state);
                let (out, export) = (Of { out: "new", ..O }, Of { export: "o2", ..O });
                let both = Of {
                    out: "new",
                    ..export
                };
                let ways = [
                    &[out][..],
                    &[export],
                    &[out, both],
                    &[out, both, export, O, export],
                ];
                for (i, way) in ways.into_iter().enumerate() {
                    let case = format!("{engine}, way {i}");
                    let n = i64::try_from(i).unwrap() * 20;
                    let first = of(O);
                    first.start_over().unwrap();
                    first.save(&at(n + 11)).unwrap();
                    for (step, edit) in way.iter().enumerate() {
                        let now = of(*edit);
                        now.settle().unwrap();
                        now.save(&at(n + 12 + i64::try_from(step).unwrap()))
                            .unwrap();
                    }
                    let back = of(O);
                    let stands = at(n + 11 + i64::try_from(way.len()).unwrap());
                    assert_eq!(back.load().unwrap(), Some(stands), "{case}");
                    back.save(&at(n + 11)).unwrap();
                    back.save(&at(n + 19)).unwrap();
                    assert_eq!(back.load().unwrap(), Some(at(n + 19)), "{case}");
                    let again = of(way[0]);
                    assert_eq!(again.load().unwrap(), Some(at(n + 19)), "{case}");
                    again.start_over().unwrap();
                    assert_eq!(of(O).load().unwrap(), None, "{case}");
                }
            }
        });
    }

    /// One stream split into two and the two joined again: each goes on from the last row that read its tables, and the joined one from the first of them in the log, so no table loses a change.
    #[test]
    fn a_split_and_a_joined_stream_go_on_from_the_rows_of_their_tables() {
        each_backend(|state, dir| {
            for engine in ["mysql", "oracle", "mongo", PINNED] {
                let place = Of {
                    engine,
                    out: "{export}",
                    ..O
                };
                let of = |export: &'static str, table: &'static str| {
                    position(
                        dir,
                        Of {
                            export,
                            table,
                            ..place
                        },
                        state,
                    )
                };
                let whole = || of("whole", "t1, t2");
                let (one, two) = (|| of("one", "t1"), || of("two", "t2"));
                whole().save(&at(3)).unwrap();
                one().save(&at(4)).unwrap();
                assert_eq!(two().load().unwrap(), Some(at(3)), "{engine}: split");
                two().save(&at(6)).unwrap();
                one().save(&at(5)).unwrap();
                two().save(&at(7)).unwrap();
                assert_eq!(whole().load().unwrap(), Some(at(5)), "{engine}: taken back");
                let joined = of("joined", "t1, t2");
                assert_eq!(joined.load().unwrap(), Some(at(5)), "{engine}: joined");
                joined.save(&at(8)).unwrap();
                assert_eq!(whole().load().unwrap(), Some(at(8)), "{engine}: renamed");
            }
        });
    }

    /// A table another stream read joins one under its old name: the stream goes on from the first of the two positions, unless it was told to start over since.
    #[test]
    fn a_table_that_joins_a_stream_brings_its_position() {
        each_backend(|state, dir| {
            for engine in ["mysql", "oracle", "mongo", PINNED] {
                let of = |export: &'static str, table: &'static str| {
                    let out = &format!("{engine}/{{export}}");
                    position(
                        dir,
                        Of {
                            engine,
                            export,
                            table,
                            out,
                            ..O
                        },
                        state,
                    )
                };
                of("b", "t2").save(&at(4)).unwrap();
                of("a", "t1").save(&at(6)).unwrap();
                let joined = of("a", "t1, t2");
                assert_eq!(joined.load().unwrap(), Some(at(4)), "{engine}");
                joined.save(&at(5)).unwrap();
                assert_eq!(
                    joined.load().unwrap(),
                    Some(at(5)),
                    "{engine}: part of the way"
                );
                joined.save(&at(7)).unwrap();
                assert_eq!(
                    of("b", "t2").load().unwrap(),
                    Some(at(7)),
                    "{engine}: split again"
                );
                of("b", "t2").save(&at(8)).unwrap();
                let joined = of("a", "t1, t2, t3");
                joined.start_over().unwrap();
                assert_eq!(joined.load().unwrap(), None, "{engine}: told to start over");
            }
        });
    }

    /// A table that leaves an export which keeps its name goes on from where that export last read it, in either order of the next runs, wherever the new export delivers; a third reader of it starts as a new one, and a table put back goes on from there too.
    #[test]
    fn a_table_moved_out_of_an_export_brings_its_position() {
        each_backend(|state, dir| {
            for engine in ["mysql", "oracle", "mongo", PINNED] {
                for (case, out) in [("{export}", "moved"), ("of_shop", "of_moved")]
                    .into_iter()
                    .flat_map(|(shop, moved)| [(true, shop, moved), (false, shop, moved)])
                    .map(|(first, shop, moved)| (first, [shop, moved]))
                {
                    let [to_shop, to_moved] = out;
                    let dir = dir.join(format!("{engine}_{case}_{to_moved}"));
                    std::fs::create_dir_all(&dir).unwrap();
                    let path = dir.join("c.yaml").display().to_string();
                    let config = |exports: &[(&str, &str, &str)]| {
                        let mut text = String::new();
                        for (export, table, out) in exports {
                            let of = Of {
                                engine,
                                slot: export,
                                export,
                                table,
                                out,
                                ..O
                            };
                            let id = match engine {
                                "mysql" => format!(", server_id: {}", 7 + text.len()),
                                _ => String::new(),
                            };
                            let one = yaml_of(&dir, of).replace(", checkpoint: ./o.ckpt", &id);
                            let (head, body) = one.split_once("exports:\n").unwrap();
                            if text.is_empty() {
                                text = format!("{head}exports:\n");
                            }
                            text += body;
                        }
                        std::fs::write(&path, text).unwrap();
                        Config::load(&path).unwrap()
                    };
                    let position = |config: &Config, name: &str| {
                        let export = config.exports.iter().find(|e| e.name == name).unwrap();
                        StreamPosition::of(config, export, &path, Some(state))
                    };
                    let whole = [("shop", "t1, t2", to_shop)];
                    let old = config(&whole);
                    position(&old, "shop").save(&at(3)).unwrap();
                    let split = config(&[("shop", "t1", to_shop), ("moved", "t2", to_moved)]);
                    if case {
                        position(&split, "shop").save(&at(6)).unwrap();
                        position(&split, "shop").save(&at(7)).unwrap();
                    }
                    let moved = position(&split, "moved");
                    assert_eq!(
                        moved.load().unwrap(),
                        Some(at(3)),
                        "{engine} {case} {to_moved}"
                    );
                    let again = config(&whole);
                    assert_eq!(
                        position(&again, "shop").load().unwrap(),
                        Some(at(3)),
                        "{engine} {case} {to_moved}: put back"
                    );
                    let split = config(&[
                        ("shop", "t1", to_shop),
                        ("moved", "t2", to_moved),
                        ("audit", "t2", "elsewhere"),
                    ]);
                    position(&split, "moved").save(&at(9)).unwrap();
                    assert_eq!(
                        position(&split, "audit").load().unwrap(),
                        None,
                        "{engine} {case} {to_moved}: a second reader"
                    );
                    position(&split, "shop").save(&at(12)).unwrap();
                    assert_eq!(position(&split, "moved").load().unwrap(), Some(at(9)));
                }
            }
        });
    }

    /// However tables are moved between exports, taken out and put back, and exports renamed and led elsewhere, no table is read from past the last change of it that was given.
    #[test]
    fn no_walk_of_moved_tables_skips_a_change() {
        each_backend(|state, dir| {
            for seed in 0..4_usize {
                let mut roll = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
                let mut pick = |n: usize| {
                    roll ^= roll << 13;
                    roll ^= roll >> 7;
                    roll ^= roll << 17;
                    roll % n
                };
                let engine = UNPINNED[[0, 2, 3][pick(3)]];
                let dir = dir.join(format!("moves{seed}"));
                std::fs::create_dir_all(&dir).unwrap();
                let path = dir.join("c.yaml").display().to_string();
                let load = |exports: &[(String, String, Vec<usize>)]| {
                    let bodies = exports
                        .iter()
                        .enumerate()
                        .map(|(i, (export, out, tables))| {
                            let tables: Vec<String> =
                                tables.iter().map(|t| format!("t{t}")).collect();
                            let of = Of {
                                engine,
                                export,
                                slot: export,
                                table: &tables.join(", "),
                                out,
                                ..O
                            };
                            let id = match engine {
                                "mysql" => format!(", server_id: {}", 7 + i),
                                _ => String::new(),
                            };
                            yaml_of(&dir, of).replace(", checkpoint: ./o.ckpt", &id)
                        });
                    let text: Vec<String> = bodies.collect();
                    let head = text[0].split_once("exports:\n").unwrap().0;
                    let bodies = text
                        .iter()
                        .map(|one| one.split_once("exports:\n").unwrap().1);
                    let text = format!("{head}exports:\n{}", bodies.collect::<String>());
                    std::fs::write(&path, text).unwrap();
                    Config::load(&path).unwrap()
                };
                let mut now = vec![
                    ("e1".to_string(), "p1".to_string(), vec![0, 1]),
                    ("e2".to_string(), "p2".to_string(), vec![2]),
                ];
                let mut was = vec![now.clone()];
                let mut given = [None::<i64>; 3];
                let mut walked = vec![format!("{engine}, seed {seed}")];
                for step in 1..30_i64 {
                    if pick(3) == 0 {
                        let (i, table) = (pick(now.len()), pick(3));
                        match pick(6) {
                            0 => now[i].0 = format!("n{step}"),
                            1 => now[i].1 = format!("d{step}"),
                            2 => (now[i].0, now[i].1) = (format!("n{step}"), format!("d{step}")),
                            3 => now = was[pick(was.len())].clone(),
                            to => {
                                for (_, _, tables) in &mut now {
                                    tables.retain(|t| *t != table);
                                }
                                match to {
                                    4 => now[i].2.push(table),
                                    _ if pick(3) == 0 => {}
                                    _ => {
                                        let (name, out) = (format!("n{step}"), format!("d{step}"));
                                        now.push((name, out, vec![table]));
                                    }
                                }
                                now.retain(|(_, _, tables)| !tables.is_empty());
                                if now.is_empty() {
                                    now = was[pick(was.len())].clone();
                                }
                            }
                        }
                        walked.push(format!("{step}: edit {now:?}"));
                        was.push(now.clone());
                        continue;
                    }
                    let config = load(&now);
                    let i = pick(now.len());
                    let place = StreamPosition::of(&config, &config.exports[i], &path, Some(state));
                    let found = place.load().unwrap();
                    walked.push(format!("{step}: run {} from {found:?}", now[i].0));
                    for table in &now[i].2 {
                        if let Some(to) = given[*table] {
                            let from = found.as_ref().is_some_and(|from| {
                                *from == at(to) || stands_before(from.json(), at(to).json())
                            });
                            assert!(from, "t{table} was given up to {to}: {walked:#?}");
                        }
                        given[*table] = Some(step);
                    }
                    place.save(&at(step)).unwrap();
                }
            }
        });
    }

    /// Two streams of two slots cannot be joined without a gap where the server holds the log for its reader: the joined one stops, under a new name or an old one, until it is told to start over.
    #[test]
    fn streams_of_two_slots_are_not_joined() {
        each_backend(|state, dir| {
            for name in ["a", "joined"] {
                let of = |export: &'static str, table: &'static str, slot: &'static str| {
                    let (engine, out) = (PINNED, &format!("{name}/{{export}}"));
                    position(
                        dir,
                        Of {
                            slot,
                            engine,
                            host: name,
                            export,
                            table,
                            out,
                            ..O
                        },
                        state,
                    )
                };
                of("b", "t2", "s2").save(&at(4)).unwrap();
                of("a", "t1", "s1").save(&at(6)).unwrap();
                for slot in ["s1", "s2", "s3"] {
                    let why = of(name, "t1, t2", slot).load().unwrap_err();
                    let code = crate::error::codes::SOURCE_CDC_LOG_GAP;
                    assert_eq!(crate::error::code_of(&why), Some(code), "{slot}");
                    let why = format!("{why:#}");
                    assert!(why.contains("several slots"), "{slot}: {why}");
                }
                let (path, config, mut export) = written(
                    dir,
                    Of {
                        engine: PINNED,
                        out: &format!("{name}/{{export}}"),
                        host: name,
                        export: name,
                        table: "t1, t2",
                        slot: "s1",
                        ..O
                    },
                );
                export.cdc.as_mut().unwrap().initial =
                    Some(crate::config::CdcInitialMode::Snapshot);
                let with_baselines = StreamPosition::of(&config, &export, &path, Some(state));
                assert_eq!(
                    with_baselines.load().unwrap(),
                    Some(at(4)),
                    "{name}: a baseline covers the gap"
                );
                let joined = of(name, "t1, t2", "s1");
                joined.start_over().unwrap();
                assert_eq!(joined.load().unwrap(), None, "{name}");
                joined.save(&at(9)).unwrap();
                assert_eq!(joined.load().unwrap(), Some(at(9)), "{name}");
            }
        });
    }

    /// One text of a config run with two values of a variable is two streams: what one reads does not move the other.
    #[test]
    fn one_config_run_into_two_places_by_a_variable_is_two_streams() {
        each_backend(|state, dir| {
            let (path, config, export) = written(dir, Of { out: "other", ..O });
            let into = |out: &str| {
                let mut export = export.clone();
                export.destination.path = Some(dir.join(out).display().to_string());
                StreamPosition::of(&config, &export, &path, Some(state))
            };
            into("a").save(&at(1)).unwrap();
            assert_eq!(into("b").load().unwrap(), Some(at(1)), "a new place");
            into("b").save(&at(5)).unwrap();
            assert_eq!(into("a").load().unwrap(), Some(at(1)));
            into("a").save(&at(2)).unwrap();
            assert_eq!(into("b").load().unwrap(), Some(at(5)));
        });
    }

    /// An edit elsewhere in a config that runs into several places by a variable leaves each stream where it is; an edit of the place goes on, for each value, from what that value read, and for a new value from the last stream.
    #[test]
    fn an_edit_does_not_tie_two_values_of_a_variable_together() {
        each_backend(|state, dir| {
            for engine in UNPINNED.into_iter().chain([PINNED]) {
                let out = format!("{engine}_out_${{D}}");
                let of = Of {
                    engine,
                    export: engine,
                    out: &out,
                    ..O
                };
                let stream = |said: &str, place: &str, value: &str| {
                    let params = [("D".to_string(), value.to_string())].into();
                    let path = dir.join(of.file);
                    let yaml = yaml_of(dir, of).replace("_out_", &format!("_{place}_"));
                    std::fs::write(&path, format!("# {said}\n{yaml}")).unwrap();
                    let path = path.display().to_string();
                    let config = Config::load_with_params(&path, Some(&params)).unwrap();
                    StreamPosition::of(&config, &config.exports[0], &path, Some(state))
                };
                let stands = |said: &str, place: &str, value: &str, n: i64| {
                    let found = stream(said, place, value).load().unwrap();
                    assert_eq!(found, Some(at(n)), "{engine}: {said}, {place} {value}");
                };
                let save = |said: &str, place: &str, value: &str, n: i64| {
                    stream(said, place, value).save(&at(n)).unwrap();
                };
                save("one", "out", "a", 1);
                stands("two", "out", "b", 1);
                let idle = stream("two", "out", "b");
                idle.keep_the_start(idle.load().unwrap().as_ref()).unwrap();
                save("two", "out", "a", 3);
                stands("two", "out", "b", 1);
                save("two", "out", "b", 5);
                idle.keep_the_start(Some(&at(1))).unwrap();
                stands("two", "out", "b", 5);
                stands("three", "out", "a", 3);
                save("three", "out", "a", 4);
                save("three", "out", "b", 6);
                stands("four", "out", "a", 4);
                stands("five", "moved", "a", 4);
                save("five", "moved", "a", 7);
                stands("five", "moved", "b", 6);
                stands("six", "out", "b", 6);
                stands("six", "out", "a", 7);
                save("five", "moved", "b", 8);
                stands("six", "out", "b", 8);
                stands("six", "out", "a", 7);
                for (day, n) in [("1", 11), ("2", 12), ("3", 13)] {
                    save("seven", "day", day, n);
                }
                stands("eight", "days", "4", 13);
            }
            let of = |export: &'static str, slot: &'static str| Of {
                slot,
                engine: PINNED,
                export,
                out: "slots_${D}",
                ..O
            };
            let stream = |of: Of<'_>, value: &str| {
                let params = [("D".to_string(), value.to_string())].into();
                let path = dir.join(of.file);
                std::fs::write(&path, yaml_of(dir, of)).unwrap();
                let path = path.display().to_string();
                let config = Config::load_with_params(&path, Some(&params)).unwrap();
                StreamPosition::of(&config, &config.exports[0], &path, Some(state))
            };
            let unplaced = stream(of("none", "s"), "b");
            unplaced.keep_the_start(None).unwrap();
            stream(of("none", "s"), "a").save(&at(1)).unwrap();
            assert_eq!(unplaced.load().unwrap(), None, "it starts at the beginning");
            stream(of("v", "s_${D}"), "a").save(&at(1)).unwrap();
            let beside = stream(of("v", "s_${D}"), "b").load().unwrap();
            assert_eq!(beside, None, "a value with a slot of its own");
            let edited = stream(of("v", "other"), "a").load().unwrap();
            assert_eq!(edited, Some(at(1)), "another slot of the same value");
        });
    }

    /// Name, place and address are edited one after another and taken back one after another: every stream goes on from the one before it and repeats nothing.
    #[test]
    fn edits_taken_back_one_by_one_repeat_nothing() {
        each_backend(|state, dir| {
            for engine in UNPINNED {
                let mut given = None;
                for (n, (export, out, host)) in (1..).zip([
                    ("o", "first", "h"),
                    ("renamed", "first", "h"),
                    ("renamed", "second", "h"),
                    ("renamed", "second", "h2"),
                    ("renamed", "first", "h2"),
                    ("renamed", "first", "h"),
                    ("o", "first", "h"),
                ]) {
                    let dir = dir.join(engine);
                    std::fs::create_dir_all(&dir).unwrap();
                    let of = Of {
                        engine,
                        host,
                        export,
                        out,
                        ..O
                    };
                    let stream = position(&dir, of, state);
                    assert_eq!(
                        stream.load().unwrap(),
                        given,
                        "{engine}, {n}: {export} {out} {host}"
                    );
                    given = Some(at(n));
                    stream.save(&at(n)).unwrap();
                }
            }
        });
    }

    /// An edit changes which variables the destination takes: each value goes on from its own row, whichever runs first; where the edit does not say whose a new place is, from the row that stands first in the log, and of values read one after another from the last.
    #[test]
    fn an_edit_of_the_variables_skips_no_change_of_either_value() {
        each_backend(|state, dir| {
            for engine in UNPINNED {
                let position = |case: &str, out: &str, vars: &[(&str, &str)]| {
                    let dir = dir.join(format!("{engine}_{case}"));
                    std::fs::create_dir_all(&dir).unwrap();
                    let path = dir.join("c.yaml").display().to_string();
                    std::fs::write(
                        &path,
                        yaml_of(&dir, Of { engine, out, ..O })
                            .replace(", checkpoint: ./o.ckpt", ""),
                    )
                    .unwrap();
                    let params = vars.iter().map(|(k, v)| (k.to_string(), v.to_string()));
                    let params = params.collect();
                    let config = Config::load_with_params(&path, Some(&params)).unwrap();
                    StreamPosition::of(&config, &config.exports[0], &path, Some(state))
                };
                let stands = |case: &str, out: &str, vars: &[(&str, &str)], want: i64| {
                    let found = position(case, out, vars).load().unwrap();
                    assert_eq!(found, Some(at(want)), "{engine}, {case}, {out}, {vars:?}");
                };
                let save = |case: &str, out: &str, vars: &[(&str, &str)], n: i64| {
                    position(case, out, vars).save(&at(n)).unwrap();
                };
                let (a, b) = (("D", "a"), ("D", "b"));
                let eu = ("R", "eu");
                for (case, first, then) in [("a_first", a, b), ("b_first", b, a)] {
                    save(case, "${D}", &[a], 1);
                    save(case, "${D}", &[b], 2);
                    save(case, "${D}", &[a], 5);
                    save(case, "${D}", &[b], 9);
                    let own = |of: (&str, &str)| if of == a { 5 } else { 9 };
                    for of in [first, then] {
                        stands(case, "${R}/${D}", &[of, eu], own(of));
                        save(case, "${R}/${D}", &[of, eu], own(of) + 10);
                    }
                    stands(case, "new/${R}/${D}", &[a, eu], 15);
                    stands(case, "new/${R}/${D}", &[b, eu], 19);
                    for of in ["b", "a"] {
                        stands(case, "${T}/x", &[("T", of)], 5);
                    }
                    stands(case, "plain", &[], 5);
                    save(case, "plain", &[], 16);
                    save(case, "plain", &[], 21);
                    stands(case, "plain2", &[], 21);
                }
                for (day, n) in [("2027-01-01", 1), ("2027-01-02", 2), ("2027-01-03", 3)] {
                    save("days", "${D}", &[("D", day)], n);
                }
                stands("days", "plain", &[], 3);
                stands("days", "${R}/${D}", &[("D", "2027-01-04"), eu], 3);
                for (value, n) in [("a", 1), ("b", 9)] {
                    save("late", "${D}", &[("D", value)], n);
                }
                stands("late", "${D}", &[("D", "a2")], 1);
            }
        });
    }

    /// Where the server holds the log, a place new in each run reads on from its one slot, and a value read before the slot moved on keeps its own position, which the slot no longer holds.
    #[test]
    fn a_place_new_in_each_run_reads_on_from_its_slot() {
        each_backend(|state, dir| {
            let path = dir.join("c.yaml").display().to_string();
            let of = Of {
                engine: PINNED,
                out: "${RUN}",
                ..O
            };
            let yaml = yaml_of(dir, of).replace(", checkpoint: ./o.ckpt", "");
            std::fs::write(&path, yaml).unwrap();
            let of_run = |run: i64| {
                let params = [("RUN".to_string(), format!("r{run}"))];
                let params = params.into_iter().collect();
                let config = Config::load_with_params(&path, Some(&params)).unwrap();
                StreamPosition::of(&config, &config.exports[0], &path, Some(state))
            };
            for run in 1..7_i64 {
                let before = (run > 1).then(|| at(run - 1));
                assert_eq!(of_run(run).load().unwrap(), before, "run {run}");
                of_run(run).save(&at(run)).unwrap();
            }
            assert_eq!(of_run(2).load().unwrap(), Some(at(2)));
        });
    }

    /// A variable the checkpoint takes keeps its values apart from the first run on, and any other only follows: a place new in each run goes on from the one before it, of its own value.
    #[test]
    fn a_variable_of_the_checkpoint_keeps_its_values_apart() {
        each_backend(|state, dir| {
            let engines = UNPINNED.into_iter().chain([PINNED]);
            let places = ["${R}/${RUN}", "${RN}/${RUN}"];
            for (engine, (n, out)) in
                engines.flat_map(|e| places.into_iter().enumerate().map(move |of| (e, of)))
            {
                let dir = dir.join(format!("{engine}{n}"));
                std::fs::create_dir_all(&dir).unwrap();
                let path = dir.join("c.yaml").display().to_string();
                let of = Of { engine, out, ..O };
                let yaml = yaml_of(&dir, of).replace("./o.ckpt", "'./ck_${R}'");
                std::fs::write(&path, yaml).unwrap();
                let mut last = [None; 2];
                for run in 0..8_i64 {
                    let place = usize::from(run > 2 && run % 2 == 1);
                    let region = ["eu", "us"][place].to_string();
                    let name = format!("of_{region}");
                    let params = [("R", region), ("RN", name), ("RUN", format!("r{run}"))];
                    let params = params.map(|(k, v)| (k.to_string(), v));
                    let params = params.into_iter().collect();
                    let config = Config::load_with_params(&path, Some(&params)).unwrap();
                    let one = StreamPosition::of(&config, &config.exports[0], &path, Some(state));
                    assert_eq!(
                        one.load().unwrap(),
                        last[place].map(at),
                        "{engine}, {out}, run {run}"
                    );
                    one.save(&at(run + 1)).unwrap();
                    last[place] = Some(run + 1);
                }
            }
        });
    }

    /// Random edits of one config read into two places by a variable, in any order with the runs of both: no run goes on past what its place was given.
    #[test]
    fn no_walk_of_edits_skips_a_change() {
        each_backend(|state, dir| {
            for seed in 0..8_usize {
                let mut roll = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
                let mut pick = |n: usize| {
                    roll ^= roll << 13;
                    roll ^= roll >> 7;
                    roll ^= roll << 17;
                    roll % n
                };
                let engine = UNPINNED[pick(4)];
                let dir = dir.join(format!("walk{seed}"));
                std::fs::create_dir_all(&dir).unwrap();
                let path = dir.join("c.yaml").display().to_string();
                let of = |(name, out, said): &(String, String, u64), place: &str| {
                    let of = Of {
                        engine,
                        export: name,
                        out,
                        ..O
                    };
                    let yaml = format!(
                        "# {said}\n{}",
                        yaml_of(&dir, of).replace(", checkpoint: ./o.ckpt", "")
                    );
                    std::fs::write(&path, yaml).unwrap();
                    let params = [("D", place), ("T", place), ("R", "eu")];
                    let params = params.map(|(k, v)| (k.to_string(), v.to_string()));
                    let params = params.into_iter().collect();
                    let config = Config::load_with_params(&path, Some(&params)).unwrap();
                    StreamPosition::of(&config, &config.exports[0], &path, Some(state))
                };
                let mut now = ("o".to_string(), "${D}".to_string(), 0);
                let mut was = vec![now.clone()];
                let mut given: [Option<(i64, crate::state::CdcStream)>; 2] = [None, None];
                let mut names = ["a", "b"].map(String::from);
                let mut walked = vec![format!("{engine}, seed {seed}")];
                for step in 1..40_i64 {
                    let turn = pick(6);
                    if step > 2 && turn > 3 {
                        let mut called = names.clone();
                        let mut next = now.clone();
                        match pick(7) {
                            0 => next.2 += 1,
                            1 => next.0 = format!("o{step}"),
                            2 => next.0 = format!("o{step}_${{D}}"),
                            3 => next.1 = format!("{step}/${{D}}"),
                            4 => {
                                let more = ["${R}/${D}", "${T}", "all", "${T}_${R}"];
                                next.1 = format!("{step}/{}", more[pick(4)]);
                            }
                            5 => called[pick(2)] = format!("v{step}"),
                            _ => next = was[pick(was.len())].clone(),
                        }
                        let known = called.iter().zip(&given).all(|(place, given)| {
                            let to = of(&next, place).stream;
                            given.as_ref().is_none_or(|(_, was)| {
                                was.export == to.export || was.destination == to.destination
                            })
                        });
                        if known {
                            walked.push(format!("{step}: edit {next:?} {called:?}"));
                            was.push(next.clone());
                            (now, names) = (next, called);
                        }
                        continue;
                    }
                    let i = match step {
                        1 => 0,
                        2 => 1,
                        _ => turn % 2,
                    };
                    let place = of(&now, &names[i]);
                    let found = place.load().unwrap();
                    walked.push(format!("{step}: run {i} from {found:?}"));
                    let one = of(&now, &names[0]).stream == of(&now, &names[1]).stream;
                    for (j, given) in given.iter_mut().enumerate() {
                        if i != j && !one {
                            continue;
                        }
                        if let Some((to, _)) = given {
                            let from = found.as_ref().is_some_and(|at| {
                                *at == self::at(*to)
                                    || stands_before(at.json(), self::at(*to).json())
                            });
                            assert!(from, "place {j} was given up to {to}: {walked:#?}");
                        }
                        *given = Some((step, place.stream.clone()));
                    }
                    place.save(&at(step)).unwrap();
                }
            }
        });
    }

    /// A new stream takes no position of one that read other tables, or the same through another slot of another config, though nothing reads that one any more.
    #[test]
    fn a_new_stream_takes_nothing_from_a_dead_one_beside_it() {
        each_backend(|state, dir| {
            let place = Of {
                engine: PINNED,
                out: "{export}",
                ..O
            };
            let new = Of {
                file: "new.yaml",
                export: "n",
                ..place
            };
            let cases = [
                (new, Some(at(7))),
                (
                    Of {
                        table: "app.Orders",
                        ..new
                    },
                    Some(at(7)),
                ),
                (
                    Of {
                        table: "items",
                        ..new
                    },
                    None,
                ),
                (Of { slot: "s2", ..new }, None),
                (
                    Of {
                        slot: "s2",
                        file: O.file,
                        ..new
                    },
                    Some(at(7)),
                ),
            ];
            for (i, (now, want)) in cases.into_iter().enumerate() {
                let host = format!("dead{i}");
                let was = position(
                    dir,
                    Of {
                        host: &host,
                        ..place
                    },
                    state,
                );
                was.save(&at(7)).unwrap();
                std::fs::remove_file(dir.join(O.file)).unwrap();
                let got = position(dir, Of { host: &host, ..now }, state).load();
                assert_eq!(got.unwrap(), want, "case {i}");
            }
            assert!(!may_be_one_table("a.orders", "b.orders"));
        });
    }

    /// A run that takes every baseline again looks for no earlier place, and on a server that holds the log goes on from no position; what it cannot read is refused when it is asked as when it runs.
    #[test]
    fn a_stream_read_anew_takes_nothing_from_an_earlier_place() {
        each_backend(|state, dir| {
            position(dir, O, state).save(&at(7)).unwrap();
            let edited = || position(dir, Of { out: "new", ..O }, state);
            assert_eq!(edited().load().unwrap(), Some(at(7)));
            let anew = edited().read_anew(true);
            anew.settle().unwrap();
            assert_eq!(anew.load().unwrap(), None);
            for (engine, want) in [(PINNED, None), ("mysql", Some(at(9)))] {
                let own = || position(dir, Of { engine, ..O }, state);
                own().save(&at(9)).unwrap();
                assert_eq!(own().load().unwrap(), Some(at(9)), "{engine}");
                assert_eq!(own().read_anew(true).load().unwrap(), want, "{engine}");
                let _ = std::fs::create_dir(dir.join("o.ckpt"));
                let first = Of {
                    engine,
                    export: "first",
                    ..O
                };
                let blocked = position(dir, first, state).read_anew(true);
                let said = |e: anyhow::Error| format!("{e:#}");
                let asked = said(blocked.load().unwrap_err());
                assert!(asked.contains("o.ckpt"), "{engine}: {asked}");
                assert_eq!(said(blocked.settle().unwrap_err()), asked, "{engine}");
            }
        });
    }

    /// A row of release 0.35 names no config, so nobody can say its stream is no longer read: another stream does not take it.
    #[test]
    fn a_row_that_names_no_config_is_left_to_its_own_stream() {
        each_backend(|state, dir| {
            position(dir, O, state).save(&at(7)).unwrap();
            state.exec_for_test(&format!(
                "UPDATE cdc_position SET config = NULL WHERE source LIKE '%{}%'",
                host(dir, "h")
            ));
            let other = position(dir, Of { out: "new", ..O }, state);
            assert_eq!(other.load().unwrap(), None);
            assert_eq!(position(dir, O, state).load().unwrap(), Some(at(7)));
        });
    }

    /// Two configs that are one stream over other tables are refused; a copy over the same tables, and an edited config, are not.
    #[test]
    fn a_stream_two_configs_read_over_other_tables_is_refused() {
        each_backend(|state, dir| {
            let first = position(dir, O, state);
            first.save(&at(1)).unwrap();
            let same = Of {
                file: "b.yaml",
                ..O
            };
            position(dir, same, state).refuse_a_shared_stream().unwrap();
            let other = Of {
                table: "items",
                ..same
            };
            let refused = position(dir, other, state).settle().unwrap_err();
            crate::error::assert_coded(&refused, "RIVET_SOURCE_CDC_CHECKPOINT_SHARED", 5);
            let said = format!("{refused:#}");
            assert!(
                said.contains("rivet.yaml") && said.contains("(orders; this one: items)"),
                "{said}"
            );
            std::fs::remove_file(dir.join(O.file)).unwrap();
            let now = position(dir, other, state);
            now.settle().unwrap();
            assert_eq!(now.load().unwrap(), Some(at(1)));
        });
    }

    /// A file two configs name is refused before it is moved, as it was while it was read.
    #[test]
    fn a_checkpoint_file_of_another_config_is_not_moved() {
        each_backend(|state, dir| {
            let file = dir.join("o.ckpt");
            at(1).save(&file).unwrap();
            let owner = position(dir, O, state);
            crate::source::cdc::checkpoint_identity::claim_checkpoint(&file, &owner.me).unwrap();
            let other = Of {
                file: "b.yaml",
                out: "b",
                ..O
            };
            let refused = position(dir, other, state).settle().unwrap_err();
            crate::error::assert_coded(&refused, "RIVET_SOURCE_CDC_CHECKPOINT_SHARED", 5);
            assert!(file.exists());
        });
    }

    /// A position that cannot be read is refused by code, from the row and from the file.
    #[test]
    fn an_unreadable_position_is_refused() {
        each_backend(|state, dir| {
            let p = position(dir, O, state);
            std::fs::write(dir.join("o.ckpt"), "{not json").unwrap();
            let in_file = p.load().unwrap_err();
            p.save(&at(1)).unwrap_err();
            p.start_over().unwrap();
            state.exec_for_test(&format!(
                "UPDATE cdc_position SET position = '{{not json' WHERE source LIKE '%{}%'",
                host(dir, "h")
            ));
            for refused in [in_file, p.load().unwrap_err()] {
                crate::error::assert_coded(&refused, "RIVET_SOURCE_CDC_CHECKPOINT_INVALID", 5);
            }
        });
    }

    /// Without a state the file alone is read, and nothing can be kept.
    #[test]
    fn a_stream_without_a_state_has_its_file_alone() {
        let dir = tempfile::tempdir().unwrap();
        let (path, config, export) = written(dir.path(), O);
        let p = StreamPosition::<&StateStore>::of(&config, &export, &path, None);
        assert_eq!(p.load().unwrap(), None);
        at(1).save(&dir.path().join("o.ckpt")).unwrap();
        assert_eq!(p.load().unwrap(), Some(at(1)));
        let refused = p.save(&at(2)).unwrap_err();
        crate::error::assert_coded(&refused, "RIVET_INTERNAL_STATE_INVARIANT", 6);
    }

    /// A relative local folder is the stream's by its full path; a bucket is by its name and prefix.
    #[test]
    fn a_stream_is_named_by_the_folder_or_bucket_it_delivers_to() {
        let to = |destination: &str| {
            let config = Config::from_yaml(&format!(
                "source: {{ type: postgres, url: 'postgres://u:p@localhost/app' }}\nexports:\n  - name: o\n    \
                 table: orders\n    mode: cdc\n    format: parquet\n    cdc: {{ slot: s }}\n    \
                 destination: {{ {destination} }}\n"
            ))
            .unwrap();
            stream_of(&config, &config.exports[0]).destination
        };
        let here = std::env::current_dir().unwrap().join("out");
        assert_eq!(to("type: local, path: ./out"), here.display().to_string());
        assert_eq!(to("type: s3, bucket: b, prefix: p/, region: r"), "b/p/");
    }
}
