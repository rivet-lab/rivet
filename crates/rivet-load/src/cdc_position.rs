//! The position a change stream of a config goes on from, as the state keeps it.

use std::borrow::Borrow;
use std::path::{Path, PathBuf};

use crate::cdc_readers::{ConfigStreams, folder_of, mark_of, still_read, stream_of};
use crate::config::capability::EngineCapabilities as _;
use crate::config::destination::{continues_at, named_place};
use crate::config::{Config, ExportConfig, cdc_slot};
use crate::error::{Result, codes};
use crate::source::cdc::checkpoint_identity::{
    CheckpointOwner, RECOVER, checkpoint_invalid, drop_owner, log_gap, refuse_a_shared_checkpoint,
    refuse_the_checkpoint_of,
};
use crate::source::cdc::{CheckpointFile, Position, PositionStore, never_back, resolve_checkpoint};
use crate::state::{CdcPositionRow, CdcReader, CdcStream, StateStore, WentOnFrom};
use crate::stream_mark::{MarkedStream, StreamMark};
use anyhow::OrCode as _;
use rivet_core::facade::change_order::stands_before;

/// What a checkpoint file is renamed to once the state keeps its position.
const MOVED: &str = ".moved-to-state";

/// What of `row` its config reads no more, `None` when it reads it all; of a stream it still reads, `theirs`, only the tables that left it, and only where they are `asked`, as a baseline covers what such a table missed.
fn read_no_more(
    row: CdcPositionRow,
    theirs: Option<Vec<String>>,
    asked: bool,
) -> Option<CdcPositionRow> {
    let Some(theirs) = theirs else {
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

/// What `own` held for each table the export captures no more, now that it captures `now`, as it stood when the stream last read it.
fn left_of(own: &CdcPositionRow, now: &[String]) -> Vec<CdcPositionRow> {
    let gone = |was: &&String| !now.iter().any(|now| may_be_one_table(was, now));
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

/// Whether the stream read as `was` may be the one read as `now` before an edit: not one of another value of a variable, which keeps a checkpoint or a slot of its own.
fn is_of_one_log(now: &CdcReader, was: &CdcReader) -> bool {
    let here = was.config == now.config;
    let (ours, theirs) = (&now.spelling, &was.spelling);
    !(here
        && seeded!(
            "cdc-checkpoint-variable-not-told-apart",
            false,
            ours.keeps_apart(theirs)
        ))
        && (was.slot == now.slot || (here && !theirs.is_beside(ours)))
}

/// Where `stream` delivers, its name in the place of the token for it.
fn place_of(stream: &CdcStream) -> String {
    named_place(&stream.destination, &stream.export)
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

/// The checkpoint file an earlier release kept the position in, where the config names one, and the stream it was of.
struct OldFile {
    at: Option<PathBuf>,
    me: CheckpointOwner,
}

impl OldFile {
    /// The position it holds.
    fn position(&self) -> Result<Option<Position>> {
        let file = self.at.as_deref();
        Ok(file.map(Position::load).transpose()?.flatten())
    }

    /// Whether the file is there.
    fn is_there(&self) -> bool {
        self.at.as_deref().is_some_and(Path::is_file)
    }

    /// What the file was renamed to, when it was.
    fn moved(&self) -> Option<PathBuf> {
        self.at.as_deref().map(moved).filter(|f| f.is_file())
    }

    /// Refuse the file while another stream reads it.
    fn refuse_another_reader(&self) -> Result<()> {
        let Some(file) = &self.at else {
            return Ok(());
        };
        refuse_a_shared_checkpoint(file, &self.me).map(drop)
    }

    /// Refuse the path while the stream `held`, which kept the last position there, still reads it.
    fn refuse_what_is_of(&self, held: &CheckpointOwner) -> Result<()> {
        let Some(file) = &self.at else {
            return Ok(());
        };
        refuse_the_checkpoint_of(held, file, &self.me)
    }

    /// Refuse a file that holds another position than `kept`, the one of the stream `named`: it may be another host's, and each would skip the changes the other read.
    fn refuse_another_position(&self, kept: &Position, named: &str) -> Result<()> {
        let (Some(file), Some(held)) = (&self.at, self.position()?) else {
            return Ok(());
        };
        if seeded!(
            "cdc-checkpoint-file-of-another-host-ignored",
            true,
            held == *kept
        ) {
            return Ok(());
        }
        self.refuse_another_reader()?;
        Err(checkpoint_invalid(format!(
            "cdc: {named} has a position already, and the checkpoint file '{}' holds another one. \
             Rivet moved the position into the state DB and writes that file no more, so it is of \
             another host that shares this state, or was put there since. Nothing was read. Where \
             several hosts read the source, give each a state DB of its own. Where the file is a \
             leftover, delete it or move it away",
            file.display()
        )))
    }

    /// Rename the file once the state keeps the stream `named`; it is the way back to an earlier release. A file another reader took since is theirs.
    fn retire(&self, named: &str) -> Result<()> {
        let file = self.at.as_deref().filter(|f| f.is_file());
        let Some(file) = file.filter(|_| self.refuse_another_reader().is_ok()) else {
            return Ok(());
        };
        let to = moved(file);
        std::fs::rename(file, &to).or_code(&codes::SOURCE_CDC_CHECKPOINT_NOT_STORED)?;
        log::info!(
            "cdc: {named} is kept in the state DB now; its checkpoint file is renamed to '{}', only \
             an earlier release needs it",
            to.display()
        );
        drop_owner(file);
        Ok(())
    }
}

/// The position of one stream in the state `S`; a stream whose config no state was made for yet has its old checkpoint file alone.
pub struct StreamPosition<S> {
    state: Option<S>,
    stream: MarkedStream,
    reader: CdcReader,
    /// The streams this config reads.
    mine: ConfigStreams,
    /// The folder of a state one host alone reads and writes, a SQLite file.
    folder: Option<PathBuf>,
    /// Whether the destination as written is one place for every reader of the state.
    one_place: bool,
    file: OldFile,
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
        let folder = state
            .as_ref()
            .and_then(|s| folder_of(s.borrow().state_ref()));
        Self {
            state,
            stream: MarkedStream {
                named: stream_of(config, export, config_path, folder.as_deref()),
                mark: mark_of(export, config_path, folder.as_deref()),
            },
            reader: CdcReader {
                config: me.config().into(),
                spelling: export.spelling.clone(),
                tables,
                slot: cdc_slot(export).into(),
            },
            mine: ConfigStreams::of(config, config_path, folder.as_deref()),
            one_place: folder.is_some() || export.destination.is_one_for_every_host(),
            folder,
            file: OldFile {
                at: named.map(|raw| resolve_checkpoint(raw, dir)),
                me,
            },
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

    /// The tables the stream `row` captures under the config that wrote it; `None` when that config no longer reads it.
    fn still_read(&self, row: &CdcPositionRow) -> Option<Vec<String>> {
        let me = [self.file.me.config(), &self.file.me.export];
        still_read(row, &self.mine, me, self.folder.as_deref())
    }

    /// The position `text` of a row, refused when it cannot be read.
    fn read(&self, text: &str) -> Result<Position> {
        serde_json::from_str(text).map(Position::new).map_err(|e| {
            checkpoint_invalid(format!(
                "the position of {} is corrupt or truncated (not valid JSON: {e}) — refusing to \
                 treat it as absent and anchor at the current position, which would skip every \
                 change since it was kept. Restore it, or: {}",
                self.stream.in_the_state(),
                RECOVER
            ))
        })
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
        let is_apart = |row: &CdcPositionRow| {
            self.stream.mark.is_some() && StreamMark::is_elsewhere(&row.stream.checkpoint)
        };
        let has_own = own.is_some();
        let written = state.of_config(self.file.me.config())?;
        let mut ended = self.of_no_reader(written.clone());
        if let Some(own) = own {
            let followed = written.iter().filter(|row| self.follows(row));
            rows = self.of_no_reader(self.edits_of(&own, followed.cloned().collect()));
            left.clone_from(&own.left);
            rows.push(own);
        }
        rows.sort_by(|a, b| b.updated_at.cmp(&a.updated_at));
        let gained = |table: &&String| !rows.iter().any(|row| reads(row, table));
        let gained: Vec<&String> = self.reader.tables.iter().filter(gained).collect();
        if rows.is_empty()
            || (!gained.is_empty() && !seeded!("cdc-joined-table-loses-its-position", true, false))
        {
            let mut before = state.before_a_change_of(&self.stream.now())?;
            before.retain(|row| !rows.iter().any(|ours| ours.stream == row.stream));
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
            if has_own || !before.iter().all(is_apart) {
                before.retain(|row| !is_apart(row));
            }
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
            .filter_map(|row| {
                let theirs = self.still_read(&row);
                read_no_more(row, theirs, self.changes_only)
            })
            .collect()
    }

    /// Of `rows` of this config, what it holds for the tables no export but this one reads now, those of an export it has no more and those that left one it still has: such a table came from there, whatever the name and the place of this export are.
    fn left_in_this_config(&self, rows: Vec<CdcPositionRow>) -> Vec<CdcPositionRow> {
        let now = self.stream.now();
        let read = self.mine.read_beside(&now.export);
        let is_read = |was: &String| read.iter().any(|now| may_be_one_table(was, now));
        rows.into_iter()
            .filter(|row| row.stream != now && row.stream.source == now.source)
            .filter_map(|row| {
                let theirs = self.still_read(&row);
                read_no_more(row, theirs, true)
            })
            .filter_map(|mut row| {
                let by = row.reader.as_mut()?;
                by.tables.retain(|was| !is_read(was));
                (!by.tables.is_empty() && is_of_one_log(&self.reader, by)).then_some(row)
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
            of(&|row| self.stream.keeps_at_the_checkpoint_of(row)),
            of(&|row| !gone_on(row) && taken(row) == *ours),
            of(&|row| !gone_on(row) && part_of_ours(row)),
            of(&|row| !gone_on(row)),
            of(&|_| true),
        ];
        let found = may_be.into_iter().find(|rows| !rows.is_empty());
        let mut found = found.unwrap_or_default();
        let read_ours = |row: &CdcPositionRow| {
            let by = row.reader.as_ref();
            row.stream != self.stream.now() && by.is_some_and(|by| by.slot == self.reader.slot)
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
            self.stream.named.export,
            row.stream.export,
            row.reader
                .as_ref()
                .map(|by| by.tables.join(", "))
                .unwrap_or_default(),
            self.reader.slot,
            self.reader.slot,
        )))
    }

    /// The rows of `rows` this config made from `own` by an edit or the next value of a variable.
    fn edits_of(&self, own: &CdcPositionRow, rows: Vec<CdcPositionRow>) -> Vec<CdcPositionRow> {
        let mut made = own.led_to(rows);
        made.retain(|row| {
            row.is_an_edit_of(&self.stream.now(), &self.reader)
                || row.takes_turns_with(&self.reader)
        });
        made
    }

    /// Whether the stream goes on from where `row` stands now though it has a position of its own: what `row` read lies where this one writes. A stream whose config names a checkpoint has the one position kept there. Otherwise `row` may be a stream another host reads on from a config of the same path, and the changes it read are missing here; a local folder is one place only on the host that holds the state.
    fn follows(&self, row: &CdcPositionRow) -> bool {
        seeded!(
            "cdc-position-follows-a-stream-into-another-place",
            true,
            self.stream.now().checkpoint.is_empty()
                && self.one_place
                && place_of(&row.stream) == place_of(&self.stream.now())
        )
    }

    /// Refuse to go on from `from` where the server holds the log for its reader and another place got what was read through this slot past it since.
    fn refuse_a_log_read_elsewhere(
        &self,
        own: &CdcPositionRow,
        from: &CdcPositionRow,
    ) -> Result<()> {
        let state = self.state.as_ref().map(|s| s.borrow().cdc_positions());
        let (Some(state), Some(at), true) = (state, &from.position, self.pinned) else {
            return Ok(());
        };
        let at = self.read(at)?;
        for row in self.edits_of(own, state.of_config(self.file.me.config())?) {
            let one_slot = row
                .reader
                .as_ref()
                .is_some_and(|by| by.slot == self.reader.slot);
            let Some(theirs) = row.position.as_ref().filter(|_| one_slot) else {
                continue;
            };
            let theirs = self.read(theirs)?;
            if self.follows(&row)
                || self.still_read(&row).is_some()
                || !stands_before(at.json(), theirs.json())
            {
                continue;
            }
            return Err(log_gap(format!(
                "cdc: {} stands at {}, and slot '{}' was read on to {} since by export '{}', which \
                 wrote the changes between to {}. They are not in {}, and the slot gives them out no \
                 more. Nothing was read. Where both places are written on, give each config a slot \
                 and a path of its own. Where the destination takes a variable whose values come back, \
                 as weekdays do, put `{{date}}` in its place or the variable into `slot:` too. To go on from where the slot stands without those changes, \
                 run `rivet state reset` for the export; or: {RECOVER}",
                self.stream.in_the_state(),
                at.json(),
                self.reader.slot,
                theirs.json(),
                row.stream.export,
                place_of(&row.stream),
                place_of(&self.stream.now()),
            )));
        }
        Ok(())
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
        seeded!(
            "cdc-position-taken-from-another-stream",
            row.reader.is_some(),
            row.reader
                .as_ref()
                .is_some_and(|was| is_of_one_log(&self.reader, was))
                && self.reader.tables.iter().any(|table| reads(row, table))
        )
    }

    /// The stream's own row, `None` for one release 0.35 wrote: what is kept at the checkpoint its config names, whatever its name, source and destination were, as the file there was; where none is named, the row under its name, source and destination.
    fn own_row(&self) -> Result<Option<CdcPositionRow>> {
        let Some(state) = self.state.as_ref().map(|s| s.borrow().cdc_positions()) else {
            return Ok(None);
        };
        let marked = self.stream.mark.as_ref().map(StreamMark::id).transpose()?;
        let stream = self.stream.now();
        let row = match stream.checkpoint.as_str() {
            "" if marked.is_none() => state.of(&stream)?,
            "" => None,
            checkpoint => state.at_checkpoint(checkpoint)?,
        };
        let row = row.filter(|row| row.reader.is_some());
        match marked.is_some() && row.is_none() && self.takes_over() {
            true => state.of_another_checkpoint(&stream),
            false => Ok(row),
        }
    }

    /// Whether the stream is the one of its name, source and destination, whichever disk marked it: where the place is one for every host, or the server holds the log. A checkpoint file of its own says otherwise.
    fn takes_over(&self) -> bool {
        (self.one_place || self.pinned) && !self.file.is_there()
    }

    /// Where the position of the stream is: its row or the one an edit taken back left it for, else the file an earlier release wrote, else the row it had before its config was changed; writes nothing.
    fn found(&self) -> Result<Found> {
        if let Some(own) = self.own_row()? {
            let from = match self.anew {
                true => Vec::new(),
                false => self.goes_on_from(Some(own.clone()))?,
            };
            self.refuse_another_log(&from)?;
            let first = from.into_iter().next().unwrap_or_else(|| own.clone());
            if !self.anew {
                self.refuse_a_log_read_elsewhere(&own, &first)?;
            }
            return self.at_row(first);
        }
        if let Some(position) = self.file.position()? {
            return Ok(Found::InFile(position));
        }
        let state = self.state.as_ref().map(|s| s.borrow().cdc_positions());
        let of_0_35 = state.map(|s| s.of_0_35(&self.stream.now())).transpose()?;
        if let Some(position) = self.furthest(of_0_35.unwrap_or_default())? {
            return Ok(Found::Kept(position));
        }
        if self.anew {
            return Ok(Found::Nothing);
        }
        let from = self.goes_on_from(None)?;
        if !self.pinned {
            self.stream.refuse_another_disk(&from)?;
        }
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
        let mut mine = self.stream.now();
        if self.stream.mark.is_some() {
            mine.checkpoint.clone_from(&row.stream.checkpoint);
        }
        Ok(match row.stream == mine {
            true => Found::Kept(at),
            false => Found::Before(row.stream, at),
        })
    }

    /// Keep `position` on the stream's row, `None` to start over, and with it the rows it goes on from; only those known to be its.
    fn keep(&self, position: Option<&str>) -> Result<()> {
        let own = self.own_row()?;
        let stream = self.stream.marked(own.as_ref())?;
        let left = own
            .as_ref()
            .map(|own| left_of(own, &self.reader.tables))
            .unwrap_or_default();
        let mut from = own
            .as_ref()
            .map(|own| own.came_from.clone())
            .unwrap_or_default();
        let in_file = own.is_none() && self.file.is_there();
        let gone_on = match in_file {
            true => Vec::new(),
            false => self.goes_on_from(own)?,
        };
        for was in gone_on
            .iter()
            .filter(|row| row.is_known_as(&stream, &self.reader))
            .filter(|row| !self.stream.keeps_at_the_checkpoint_of(row))
        {
            from.retain(|before| before.stream != was.stream);
            from.push(WentOnFrom {
                stream: was.stream.clone(),
                written: was.updated_at.clone(),
            });
        }
        let rows = self.keeper()?.cdc_positions();
        rows.record(&stream, &self.reader, position, &from, &left)
    }

    /// Refuse the checkpoint the config names while another export kept its position there and still reads it.
    fn refuse_the_checkpoint_of_another(&self, row: &CdcPositionRow) -> Result<()> {
        let Some(by) = &row.reader else {
            return Ok(());
        };
        let held = CheckpointOwner::export(Path::new(&by.config), &row.stream.export);
        if seeded!("cdc-checkpoint-kept-by-another-config-taken", true, false) {
            return Ok(());
        }
        if held.config() != self.file.me.config() {
            return self.file.refuse_what_is_of(&held);
        }
        match self
            .mine
            .keep_at(&held.export, &self.stream.now().checkpoint)
        {
            true => self.file.refuse_what_is_of(&held),
            false => Ok(()),
        }
    }

    /// Refuse a stream another config reads too, over other tables: each would skip the changes the other read; writes nothing.
    pub fn refuse_a_shared_stream(&self) -> Result<()> {
        refuse_hosts_not_told_apart(self)?;
        let row = self.own_row()?;
        match &row {
            None => self.file.refuse_another_reader()?,
            Some(CdcPositionRow {
                position: Some(text),
                ..
            }) => self
                .file
                .refuse_another_position(&self.read(text)?, &self.stream.in_the_state())?,
            Some(_) => {}
        }
        if let Some(row) = row
            .as_ref()
            .filter(|row| self.stream.keeps_at_the_checkpoint_of(row))
        {
            return self.refuse_the_checkpoint_of_another(row);
        }
        let Some(row) = row.filter(|r| {
            r.reader.as_ref().map(|by| by.config.as_str()) != Some(self.file.me.config())
        }) else {
            return Ok(());
        };
        let Some(theirs) = self
            .still_read(&row)
            .filter(|theirs| *theirs != self.reader.tables)
        else {
            return Ok(());
        };
        crate::rivet_bail!(
            codes::SOURCE_CDC_CHECKPOINT_SHARED,
            "cdc: export '{}' of config '{}' reads the same source into the same destination under \
             the same name and captures other tables ({}; this one: {}), so the two are one stream \
             in the state DB, and each would skip the changes the other read. Nothing was read. \
             Give this export a name or a destination of its own. If this config replaces that one \
             (an edited copy of it), delete or rename that config and run this one again",
            self.stream.named.export,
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
                    self.stream.in_the_state(),
                    was.export,
                    crate::state::shown_source(&was.source),
                    was.destination
                );
                let (here, name) = (&self.stream.named.destination, &self.stream.named.export);
                if !continues_at(&place_of(&was), here, name) {
                    log::warn!(
                        "cdc: export '{}' goes on where export '{}' stopped, into another place: the \
                         changes delivered before this run stay in {}, and none of them is written \
                         to {} again",
                        self.stream.named.export,
                        was.export,
                        was.destination,
                        self.stream.named.destination
                    );
                }
            }
            Found::Kept(_) | Found::StartsOver | Found::Nothing => {}
        }
        self.file.retire(&self.stream.in_the_state())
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
        self.file.moved()
    }

    /// Whether nothing at all is known of the position: no row, not even one that says to start over, and no file.
    pub fn is_unknown(&self) -> Result<bool> {
        Ok(matches!(self.found()?, Found::Nothing))
    }

    /// Record that the stream starts over.
    pub fn start_over(&self) -> Result<()> {
        self.keep(None)?;
        self.file.retire(&self.stream.in_the_state())
    }

    /// Record on the operator's word that the stream starts over, and say which others of the export read on: those of other values of a variable, of other hosts and of earlier places.
    pub fn reset(&self) -> Result<()> {
        self.start_over()?;
        let mine = self.stream.now();
        let of_another = |of: &CdcStream| {
            of != &mine
                && !seeded!(
                    "cdc-reset-takes-the-positions-of-other-streams",
                    true,
                    false
                )
        };
        let rows = self.keeper()?.cdc_positions();
        let left = rows.start_over(&mine.export, &mine.source, of_another)?;
        if !left.is_empty() {
            let places: Vec<&str> = left.iter().map(|of| of.destination.as_str()).collect();
            log::warn!(
                "cdc: export '{}' starts over into {}. Its other streams keep their positions in \
                 the state DB: {}. To start one of those over, run `rivet state reset` with the \
                 values of its variables, on its host",
                mine.export,
                mine.destination,
                places.join(", ")
            );
        }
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
                codes::INTERNAL_STATE_INVARIANT,
                "a change stream keeps its position without a state",
            )
        })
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
        match (self.found(), &self.file.at) {
            (Ok(Found::InFile(_)), Some(file)) => CheckpointFile(file.clone()).place(),
            _ => self.stream.in_the_state(),
        }
    }
}

/// Refuse a stream that delivers to a folder or the output of this host and names no checkpoint in a state other hosts may share: two hosts with one config would be one stream, and each would skip what the other read. A server that holds the log for its reader has one reader anyway.
fn refuse_hosts_not_told_apart<S>(stream: &StreamPosition<S>) -> Result<()> {
    if stream.state.is_none()
        || stream.one_place
        || stream.pinned
        || stream.stream.mark.is_some()
        || seeded!(
            "cdc-hosts-without-a-checkpoint-share-a-position",
            true,
            false
        )
    {
        return Ok(());
    }
    crate::rivet_bail!(
        codes::CONFIG_MODE_SETTING_INVALID,
        "cdc: export '{}' delivers to this host alone (a local folder, stdout or a store on \
         localhost), keeps its state in PostgreSQL and names no `cdc.checkpoint:`. Another host may run the same config, and \
         nothing would tell the two apart, so each would skip the changes the other read. Nothing \
         was read. Add `checkpoint: ./cdc.ckpt` under `cdc:`, a path on a disk of this host that \
         outlives the run: the position stays in the state, and a small file beside that path says \
         whose it is",
        stream.stream.named.export
    )
}

#[cfg(test)]
mod tests {
    use crate::cdc_position::{StreamPosition, may_be_one_table};
    use crate::cdc_readers::stream_of;
    use crate::config::destination::in_any_store;
    use crate::config::{Config, ExportConfig};
    use crate::source::cdc::{Position, PositionStore as _};
    use crate::state::{CdcPositionRow, StateRef, StateStore};
    use crate::stream_mark::StreamMark;
    use rivet_core::facade::change_order::stands_before;

    const PINNED: &str = "postgres";

    /// What the place of a config in a bucket begins with here.
    const BUCKET: &str = "s3:";

    /// What the place of a config in a bucket of a store at an endpoint of its own begins with here.
    const STORE: &str = "at:";

    /// The place of a config that writes to its own output here.
    const STDOUT: &str = "-";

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
        /// The checkpoint line, none where empty.
        ck: &'a str,
    }

    const O: Of<'_> = Of {
        slot: "s",
        file: "rivet.yaml",
        engine: "mysql",
        host: "h",
        export: "o",
        table: "orders",
        out: "out",
        ck: "",
    };

    /// The same with a checkpoint line.
    const F: Of<'_> = Of {
        ck: "./o.ckpt",
        ..O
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
             cdc: {{ slot: {}, capture_instance: dbo_t{} }}\n    \
             destination: {}\n",
            of.engine,
            host(dir, of.host),
            of.export,
            match of.table.contains(',') {
                true => format!("tables: [{}]", of.table),
                false => format!("table: {}", of.table),
            },
            of.slot,
            match of.ck {
                "" => String::new(),
                named => format!(", checkpoint: {named}"),
            },
            match of.out.strip_prefix(BUCKET) {
                Some(prefix) => format!(
                    "{{ type: s3, bucket: b, region: us-east-1, prefix: \"{}/{prefix}\" }}",
                    dir.display().to_string().trim_start_matches('/')
                ),
                None if of.out.starts_with(STORE) => format!(
                    "{{ type: s3, bucket: b, region: us-east-1, prefix: \"{}\", \
                     allow_remote_endpoint: true, endpoint: \"https://{}:9000\" }}",
                    dir.display().to_string().trim_start_matches('/'),
                    of.out.trim_start_matches(STORE)
                ),
                None if of.out == STDOUT => "{ type: stdout }".to_string(),
                None => format!(
                    "{{ type: local, path: \"{}\" }}",
                    dir.join(of.out).display()
                ),
            }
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

    /// `of` as a config that names no checkpoint may be on `state`: into a bucket where hosts may share the state and no server tells them apart.
    fn told_apart<'a>(state: &StateStore, of: Of<'a>) -> Of<'a> {
        let out = match of.out {
            _ if of.engine == PINNED || matches!(state.state_ref(), StateRef::Sqlite(_)) => of.out,
            "new" => "s3:new",
            _ => "s3:out",
        };
        Of { out, ..of }
    }

    /// Two hosts with one config, each with a local folder of its own, are one stream in a shared state: where the config names no checkpoint the run stops before it reads, on every engine whose server does not hold the log.
    #[test]
    fn hosts_no_checkpoint_tells_apart_are_refused() {
        each_backend(|state, dir| {
            let shared = matches!(state.state_ref(), StateRef::Postgres(_));
            for engine in UNPINNED.into_iter().chain([PINNED]) {
                for (out, ck) in [
                    ("out", ""),
                    (STDOUT, ""),
                    ("at:localhost", ""),
                    ("at:s3.acme.example", ""),
                    ("s3:out", ""),
                    ("out", "./o.ckpt"),
                ] {
                    let of = Of {
                        engine,
                        out,
                        ck,
                        export: engine,
                        ..O
                    };
                    let asked = position(dir, of, state).settle();
                    let of_one_host = ["out", STDOUT, "at:localhost"].contains(&out);
                    let stops = shared && engine != PINNED && of_one_host && ck.is_empty();
                    assert_eq!(asked.is_err(), stops, "{engine}, {out}, {ck}");
                    if let Err(refused) = asked {
                        crate::error::assert_coded(
                            &refused,
                            "RIVET_CONFIG_MODE_SETTING_INVALID",
                            1,
                        );
                        let said = format!("{refused:#}");
                        assert!(said.contains("checkpoint: ./cdc.ckpt"), "{said}");
                    }
                }
            }
        });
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
                let p = position(dir, told_apart(state, own), state);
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
            let p = position(dir, F, state);
            at(1).save(&file).unwrap();
            crate::source::cdc::checkpoint_identity::claim_checkpoint(&file, &p.file.me).unwrap();
            assert_eq!(p.load().unwrap(), Some(at(1)));
            assert_eq!(p.place(), file.display().to_string());
            assert!(file.exists() && owner.exists(), "a question writes nothing");
            p.settle().unwrap();
            assert_eq!(p.place(), "export o in the state DB");
            assert!(!file.exists() && !owner.exists());
            assert_eq!(Position::load(&moved).unwrap(), Some(at(1)));
            assert_eq!(p.moved_out_of(), Some(moved.clone()));
            p.save(&at(5)).unwrap();
            at(5).save(&file).unwrap();
            p.settle().unwrap();
            assert_eq!(p.load().unwrap(), Some(at(5)), "a stop before the rename");
            assert!(!file.exists() && moved.exists());
            for beside in [1, 9] {
                at(beside).save(&file).unwrap();
                let refused = p.settle().unwrap_err();
                crate::error::assert_coded(&refused, "RIVET_SOURCE_CDC_CHECKPOINT_INVALID", 5);
                assert_eq!(Position::load(&file).unwrap(), Some(at(beside)));
            }
            let shared = position(dir, Of { out: "s3:out", ..F }, state);
            shared.save(&at(5)).unwrap();
            let refused = shared.settle().unwrap_err();
            crate::error::assert_coded(&refused, "RIVET_SOURCE_CDC_CHECKPOINT_INVALID", 5);
            let command = crate::source::cdc::checkpoint_identity::CheckpointOwner::command();
            crate::source::cdc::checkpoint_identity::claim_checkpoint(&file, &command).unwrap();
            at(9).save(&file).unwrap();
            let refused = p.settle().unwrap_err();
            crate::error::assert_coded(&refused, "RIVET_SOURCE_CDC_CHECKPOINT_SHARED", 5);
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
                let p = position(dir, Of { export, ..F }, state);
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
                let left = || {
                    state
                        .cdc_positions()
                        .of_0_35(&p.stream.named)
                        .unwrap()
                        .len()
                };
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
                        let before = position(&dir, told_apart(state, Of { engine, ..O }), state);
                        before.save(&at(7)).unwrap();
                        let file = if still_read { "copy.yaml" } else { O.file };
                        let now = position(
                            &dir,
                            told_apart(
                                state,
                                Of {
                                    file,
                                    engine,
                                    ..edit
                                },
                            ),
                            state,
                        );
                        let want = (!still_read).then(|| at(7));
                        let case = format!("{engine}, edit {i}, still read {still_read}");
                        assert_eq!(now.load().unwrap(), want, "{case}");
                        now.settle().unwrap();
                        assert_eq!(now.load().unwrap(), want, "{case}");
                        let own = state.cdc_positions().of(&now.stream.named).unwrap();
                        assert_eq!(own, None, "a run that fails leaves no row: {case}");
                        if !still_read {
                            now.save(&at(8)).unwrap();
                            let row = state.cdc_positions().of(&before.stream.named).unwrap();
                            let stays = row.unwrap().position.unwrap();
                            assert_eq!(before.read(&stays).unwrap(), at(7), "{case}");
                        }
                    }
                }
            }
        });
    }

    /// A name edited and taken back goes on from where the stream stands now, however many edits lie between, as the place holds what was read since; a stream told to start over in between starts over.
    #[test]
    fn a_name_taken_back_goes_on_from_where_the_stream_stands() {
        each_backend(|state, dir| {
            for engine in UNPINNED.into_iter().chain([PINNED]) {
                let of = |export: &str| {
                    let out = "s3:out";
                    let of = Of {
                        engine,
                        export,
                        out,
                        ..O
                    };
                    position(dir, of, state)
                };
                for (i, way) in [&["o2"][..], &["o2", "o3"], &["o2", "o3", "o", "o2"]]
                    .into_iter()
                    .enumerate()
                {
                    let case = format!("{engine}, way {i}");
                    let n = i64::try_from(i).unwrap() * 20;
                    of("o").start_over().unwrap();
                    of("o").save(&at(n + 11)).unwrap();
                    for (step, name) in (1..).zip(way) {
                        let now = of(name);
                        now.settle().unwrap();
                        now.save(&at(n + 11 + step)).unwrap();
                    }
                    let back = of("o");
                    let stands = at(n + 11 + i64::try_from(way.len()).unwrap());
                    assert_eq!(back.load().unwrap(), Some(stands), "{case}");
                    back.save(&at(n + 11)).unwrap();
                    back.save(&at(n + 19)).unwrap();
                    assert_eq!(back.load().unwrap(), Some(at(n + 19)), "{case}");
                    let again = of(way[0]);
                    assert_eq!(again.load().unwrap(), Some(at(n + 19)), "{case}");
                    again.start_over().unwrap();
                    assert_eq!(of("o").load().unwrap(), None, "{case}");
                }
            }
        });
    }

    /// Two hosts read one stream into two places, each from a config at the same path, as one host does that edits the place and takes the edit back: each place goes on from its own position, and where both read one slot the one left behind stops and names the other.
    #[test]
    fn a_place_goes_on_from_its_own_position_whatever_another_read() {
        each_backend(|state, dir| {
            for engine in UNPINNED.into_iter().chain([PINNED]) {
                for places in [["a", "b"], ["s3:a", "s3:b"]] {
                    let [a, b] = places.map(|out| {
                        let case = format!("{engine}{}", out.len());
                        move |slot: &str| {
                            let of = Of {
                                engine,
                                out,
                                slot,
                                host: &case,
                                ..O
                            };
                            position(dir, of, state)
                        }
                    });
                    a("s").save(&at(3)).unwrap();
                    assert_eq!(
                        b("s").load().unwrap(),
                        Some(at(3)),
                        "{engine}: the first run"
                    );
                    b("s").save(&at(3)).unwrap();
                    assert_eq!(
                        a("s").load().unwrap(),
                        Some(at(3)),
                        "{engine}: nothing was read"
                    );
                    b("s").save(&at(6)).unwrap();
                    if engine == PINNED {
                        let why = a("s").load().unwrap_err();
                        let code = crate::error::codes::SOURCE_CDC_LOG_GAP;
                        assert_eq!(crate::error::code_of(&why), Some(code));
                        let why = format!("{why:#}");
                        assert!(why.contains(&b("s").stream.named.destination), "{why}");
                        assert_eq!(a("s2").load().unwrap(), Some(at(3)), "a slot of its own");
                        a("s").start_over().unwrap();
                        assert_eq!(a("s").load().unwrap(), None, "told to start over");
                    } else {
                        assert_eq!(a("s").load().unwrap(), Some(at(3)), "{engine}: its own");
                    }
                    a("s").save(&at(7)).unwrap();
                    assert_eq!(a("s").load().unwrap(), Some(at(7)), "{engine}");
                    if engine != PINNED {
                        assert_eq!(b("s").load().unwrap(), Some(at(6)), "{engine}: the other");
                    }
                }
            }
        });
    }

    /// The stream goes on from its own position, `n`; where the server holds the log and another place read on through its slot, it stops.
    fn goes_on_from_its_own(engine: &str, stream: &StreamPosition<&StateStore>, n: i64) {
        let found = stream.load();
        if engine == PINNED {
            let code = crate::error::codes::SOURCE_CDC_LOG_GAP;
            assert_eq!(crate::error::code_of(&found.unwrap_err()), Some(code));
        } else {
            assert_eq!(found.unwrap(), Some(at(n)), "{engine}");
        }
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
                goes_on_from_its_own(engine, &whole(), 3);
                let joined = of("joined", "t1, t2");
                assert_eq!(joined.load().unwrap(), Some(at(5)), "{engine}: joined");
                joined.save(&at(8)).unwrap();
                goes_on_from_its_own(engine, &whole(), 3);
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
                goes_on_from_its_own(engine, &of("b", "t2"), 4);
                of("b", "t2").start_over().unwrap();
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
                                "mysql" => format!("cdc: {{ server_id: {},", 7 + text.len()),
                                _ => "cdc: {".to_string(),
                            };
                            let one = yaml_of(&dir, of).replace("cdc: {", &id);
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
                                "mysql" => format!("cdc: {{ server_id: {},", 7 + i),
                                _ => "cdc: {".to_string(),
                            };
                            yaml_of(&dir, of).replace("cdc: {", &id)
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

    /// Two values of a variable that names the slot are two streams: a new one starts on its own slot, and none of them takes the tables of the other for tables that were left.
    #[test]
    fn two_values_of_a_variable_slot_are_two_streams() {
        each_backend(|state, dir| {
            let of = |value: &str| {
                let of = Of {
                    engine: PINNED,
                    slot: "${D}",
                    out: "${D}",
                    ..O
                };
                let path = dir.join(of.file).display().to_string();
                std::fs::write(&path, yaml_of(dir, of)).unwrap();
                let params = [("D".to_string(), value.to_string())].into();
                let config = Config::load_with_params(&path, Some(&params)).unwrap();
                StreamPosition::of(&config, &config.exports[0], &path, Some(state))
            };
            of("a").save(&at(3)).unwrap();
            assert_eq!(of("b").load().unwrap(), None, "a new value");
            of("b").save(&at(5)).unwrap();
            assert_eq!(of("a").load().unwrap(), Some(at(3)));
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
                goes_on_from_its_own(engine, &stream("six", "out", "a"), 4);
                save("five", "moved", "b", 8);
                goes_on_from_its_own(engine, &stream("six", "out", "b"), 6);
                goes_on_from_its_own(engine, &stream("six", "out", "a"), 4);
                for (day, n) in [("2027-01-01", 11), ("2027-01-02", 12), ("2027-01-03", 13)] {
                    save("seven", "day", day, n);
                }
                stands("eight", "days", "2027-01-04", 13);
            }
            let of = |export: &'static str, slot: &'static str| Of {
                slot,
                engine: PINNED,
                export,
                out: "slots_${D}",
                ..F
            };
            let stream = |of: Of<'_>, value: &str| {
                let params = [("D".to_string(), value.to_string())].into();
                let path = dir.join(of.file);
                let yaml = yaml_of(dir, of).replace("./o.ckpt", "'./${D}.ckpt'");
                std::fs::write(&path, yaml).unwrap();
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

    /// Name, place and address are edited one after another and taken back one after another: a new stream goes on from the one before it, and one with a position from its own, or from the one that read on into its place.
    #[test]
    fn edits_taken_back_one_by_one_skip_nothing() {
        each_backend(|state, dir| {
            for engine in UNPINNED {
                for (n, (export, out, host, from)) in (1..).zip([
                    ("o", "s3:first", "h", None),
                    ("renamed", "s3:first", "h", Some(1)),
                    ("renamed", "s3:second", "h", Some(2)),
                    ("renamed", "s3:second", "h2", Some(3)),
                    ("renamed", "s3:first", "h2", Some(4)),
                    ("renamed", "s3:first", "h", Some(2)),
                    ("o", "s3:first", "h", Some(6)),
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
                    let found = stream.load().unwrap();
                    assert_eq!(found, from.map(at), "{engine}, {n}: {export} {out} {host}");
                    stream.save(&at(n)).unwrap();
                }
            }
        });
    }

    /// On one host the position is the one of the checkpoint the config names, as the file of 0.35.0 was: whatever name, place, address and value of a variable are edited and taken back, and however the path is written, a run goes on from what the last one kept there, and another checkpoint keeps its own, which a slot cannot.
    #[test]
    fn a_checkpoint_keeps_one_position_as_its_file_did() {
        for seed in 0..40_usize {
            let root = tempfile::tempdir().unwrap();
            let mut dir = root.path().join("first");
            std::fs::create_dir(&dir).unwrap();
            let mut state = StateStore::open(&dir.join(O.file).display().to_string()).unwrap();
            let mut roll = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
            let mut pick = |n: usize| {
                roll ^= roll << 13;
                roll ^= roll >> 7;
                roll ^= roll << 17;
                roll % n
            };
            let engine = [UNPINNED[pick(4)], PINNED][pick(2)];
            let mut kept: std::collections::BTreeMap<&str, i64> = [].into();
            let mut walked = vec![format!("{engine}, seed {seed}")];
            for step in 1..40_i64 {
                if pick(9) == 0 {
                    let to = root.path().join(format!("moved{step}"));
                    drop(state);
                    std::fs::rename(&dir, &to).unwrap();
                    dir = to;
                    state = StateStore::open(&dir.join(O.file).display().to_string()).unwrap();
                }
                let full = dir.join("one").display().to_string();
                let (at_file, ck) = [
                    ("one", "./one"),
                    ("one", "one"),
                    ("one", full.as_str()),
                    ("one", "sub/../one"),
                    ("two", "sub/two"),
                    ("${D}", "./ck_${D}"),
                ][pick(if engine == PINNED { 4 } else { 6 })];
                std::fs::create_dir_all(dir.join("sub")).unwrap();
                let day = ["mo", "tu"][pick(2)];
                let at_file = match at_file {
                    "${D}" => day,
                    other => other,
                };
                let (export, out) = (["o", "p"][pick(2)], ["a", "${D}", "s3:a"][pick(3)]);
                let of = Of {
                    engine,
                    export,
                    out,
                    host: ["h", "h2"][pick(2)],
                    ck,
                    ..O
                };
                walked.push(format!("{step}: {export} into {out} on {day} at {ck}"));
                let path = dir.join(O.file).display().to_string();
                std::fs::write(&path, yaml_of(&dir, of)).unwrap();
                let params = [("D".to_string(), day.to_string())].into();
                let config = Config::load_with_params(&path, Some(&params)).unwrap();
                let one = StreamPosition::of(&config, &config.exports[0], &path, Some(&state));
                one.settle().unwrap();
                if let Some(kept) = kept.get(at_file) {
                    assert_eq!(one.load().unwrap(), Some(at(*kept)), "{walked:#?}");
                }
                one.save(&at(step)).unwrap();
                kept.insert(at_file, step);
                let rows = state
                    .cdc_positions()
                    .of_config(one.file.me.config())
                    .unwrap();
                let here =
                    |row: &&CdcPositionRow| row.stream.checkpoint == one.stream.named.checkpoint;
                assert_eq!(rows.iter().filter(here).count(), 1, "{walked:#?}");
            }
        }
    }

    /// Two configs in one folder that name one checkpoint are refused while the first still reads it, as the file of 0.35.0 was; a config that replaces it goes on.
    #[test]
    fn a_checkpoint_two_configs_name_is_refused_while_the_first_reads_it() {
        let dir = tempfile::tempdir().unwrap();
        let dir = dir.path();
        let state = StateStore::open(&dir.join(O.file).display().to_string()).unwrap();
        for engine in UNPINNED.into_iter().chain([PINNED]) {
            let first = Of { engine, ..F };
            let now = position(dir, first, &state);
            now.start_over().unwrap();
            now.save(&at(3)).unwrap();
            let second = Of {
                file: "b.yaml",
                export: "b",
                out: "b",
                table: "items",
                ..first
            };
            for other in [
                second,
                Of {
                    file: "b.yaml",
                    ..first
                },
            ] {
                let refused = position(dir, other, &state).settle().unwrap_err();
                crate::error::assert_coded(&refused, "RIVET_SOURCE_CDC_CHECKPOINT_SHARED", 5);
            }
            std::fs::remove_file(dir.join(O.file)).unwrap();
            let replaced = position(dir, second, &state);
            replaced.settle().unwrap();
            assert_eq!(replaced.load().unwrap(), Some(at(3)), "{engine}");
        }
    }

    /// The value by which [`of_host`] is told another checkpoint.
    const CK: &str = "CK";

    /// The config of `engine` in `dir`, which takes the values `of` and names a checkpoint, as a run on the host of that folder reads it.
    fn of_host<'s>(
        dir: &std::path::Path,
        engine: &str,
        out: &str,
        of: &[(&str, &str)],
        state: &'s StateStore,
    ) -> StreamPosition<&'s StateStore> {
        std::fs::create_dir_all(dir).unwrap();
        let path = dir.join("c.yaml").display().to_string();
        let up = dir.parent().unwrap();
        let slot = dir.file_name().unwrap().to_str().unwrap();
        let of_engine = Of {
            engine,
            out,
            host: engine,
            slot,
            ck: of.iter().find(|(k, _)| *k == CK).map_or(F.ck, |(_, v)| v),
            ..F
        };
        std::fs::write(&path, yaml_of(up, of_engine)).unwrap();
        let params = of
            .iter()
            .filter(|(k, _)| *k != CK)
            .map(|(k, v)| (k.to_string(), v.to_string()));
        let config = Config::load_with_params(&path, Some(&params.collect())).unwrap();
        StreamPosition::of(&config, &config.exports[0], &path, Some(state))
    }

    /// Values of a variable that come back, as the days of a week do, share the position their one checkpoint file held, in either state and in any place: each goes on from the last.
    #[test]
    fn a_value_that_comes_back_goes_on_from_the_last() {
        each_backend(|state, dir| {
            for engine in UNPINNED.into_iter().chain([PINNED]) {
                for out in ["${D}", "s3:${D}"] {
                    let dir = dir.join(format!("{engine}{}", out.len()));
                    let on = |day: &str| of_host(&dir, engine, out, &[("D", day)], state);
                    let mut last = None;
                    for (n, day) in (1..).zip(["mo", "tu", "we", "mo", "tu", "tu", "mo", "we"]) {
                        let now = on(day);
                        now.settle().unwrap();
                        assert_eq!(now.load().unwrap(), last.map(at), "{engine}, {n}: {day}");
                        now.save(&at(n)).unwrap();
                        last = Some(n);
                    }
                }
            }
        });
    }

    /// One bucket name in two stores is two places: a stream that delivers to each in turn begins in the second where the first stands and then goes on from its own position in each, in either state and with no checkpoint named.
    #[test]
    fn one_bucket_name_in_two_stores_is_two_places() {
        each_backend(|state, dir| {
            for engine in UNPINNED {
                let dir = dir.join(engine);
                let to = |store: &str| {
                    let values = [("EP", store), (CK, "")];
                    of_host(&dir, engine, "at:${EP}.acme.example", &values, state)
                };
                let runs = [
                    ("a", 1, None),
                    ("b", 5, Some(1)),
                    ("a", 7, Some(1)),
                    ("b", 9, Some(5)),
                ];
                for (store, n, last) in runs {
                    let now = to(store);
                    now.settle().unwrap();
                    assert_eq!(now.load().unwrap(), last.map(at), "{engine}, {store}");
                    now.save(&at(n)).unwrap();
                }
            }
        });
    }

    /// Hosts that share a state and a config, each with a disk of its own, are streams of their own, whatever values a run gives the destination: each goes on from its checkpoint file once and from its own last run after, and one that joins with no file is refused where it would read on from another's.
    #[test]
    fn hosts_that_share_a_state_are_told_apart_by_their_disks() {
        let Some(state) = &StateStore::postgres_for_test() else {
            return;
        };
        let dir = tempfile::tempdir().unwrap();
        for engine in UNPINNED.into_iter().chain([PINNED]) {
            for (i, out) in ["${R}", "${H}/${R}", "${H}_${R}", "one", "s3:${H}/${R}"]
                .into_iter()
                .enumerate()
            {
                let dir = dir.path().join(format!("{engine}{i}"));
                let run = |host: &str, n: i64| {
                    let run = format!("r{n}");
                    let values = [("H", host), ("R", run.as_str())];
                    let mut now = of_host(&dir.join(host), engine, out, &values, state);
                    if engine != PINNED {
                        now.reader.slot = "s".into();
                    }
                    if host == "h1" {
                        now.reader.tables.push("joined".into());
                    }
                    now
                };
                for (host, n) in [("h1", 1), ("h2", 5)] {
                    std::fs::create_dir_all(dir.join(host)).unwrap();
                    at(n).save(&dir.join(host).join("o.ckpt")).unwrap();
                    run(host, n).settle().unwrap();
                }
                let mut stands = std::collections::BTreeMap::from([("h1", 1), ("h2", 5)]);
                for (host, n) in [("h1", 12), ("h2", 13), ("h2", 14), ("h1", 15), ("h2", 16)] {
                    let now = run(host, n);
                    now.settle().unwrap();
                    let own = stands.insert(host, n).map(at);
                    assert_eq!(now.load().unwrap(), own, "{engine}, {out}: {host}, run {n}");
                    now.save(&at(n)).unwrap();
                }
                for host in ["h1", "h2"] {
                    if host == "h2" {
                        let mut gains = run("h2", 17);
                        gains.reader.tables.push("joined".into());
                        let at_own = gains.load().unwrap();
                        assert_eq!(at_own, Some(at(16)), "{engine}, {out}: a table joins");
                    }
                    let gone = dir.join(format!("{host}.elsewhere"));
                    std::fs::rename(dir.join(host), gone).unwrap();
                }
                if engine != PINNED && !out.contains('H') {
                    std::fs::rename(dir.join("h1.elsewhere"), dir.join("h1")).unwrap();
                    let values = [("R", "r17"), (CK, "./new.ckpt")];
                    let mut edited = of_host(&dir.join("h1"), engine, out, &values, state);
                    edited.reader.slot = "s".into();
                    let stands = edited.load().unwrap();
                    assert_eq!(
                        stands,
                        Some(at(15)),
                        "{engine}, {out}: another checkpoint path"
                    );
                    std::fs::rename(dir.join("h1"), dir.join("h1.elsewhere")).unwrap();
                }
                let joined = run("h3", 17);
                if engine == PINNED {
                    assert!(joined.load().is_ok(), "its server holds the log");
                    continue;
                }
                let refused = joined.settle().unwrap_err();
                crate::error::assert_coded(&refused, "RIVET_SOURCE_CDC_CHECKPOINT_INVALID", 5);
                assert!(refused.to_string().contains("o.ckpt.stream"), "{refused}");
                joined.reset().unwrap();
                let anew = run("h3", 18);
                anew.settle().unwrap();
                assert_eq!(anew.load().unwrap(), None, "told to start over");
                for (host, stands) in stands {
                    std::fs::rename(dir.join(format!("{host}.elsewhere")), dir.join(host)).unwrap();
                    let own = run(host, 19).load().unwrap();
                    assert_eq!(own, Some(at(stands)), "{engine}, {out}: {host} reads on");
                }
            }
        }
    }

    /// A row that came with a state file copied into the shared state is kept by a path, which marks no disk: the stream goes on from it and is marked then.
    #[test]
    fn a_stream_goes_on_in_the_state_its_own_was_copied_into() {
        let Some(state) = &StateStore::postgres_for_test() else {
            return;
        };
        let dir = tempfile::tempdir().unwrap();
        for engine in UNPINNED.into_iter().chain([PINNED]) {
            for out in ["one", "s3:one", "${R}"] {
                let dir = dir.path().join(format!("{engine}{}", out.len())).join("h");
                let run = |value: &str| of_host(&dir, engine, out, &[("R", value)], state);
                let mut kept = run("r1");
                kept.stream.mark = None;
                kept.stream.named.checkpoint = "cdc@home/o.ckpt".into();
                kept.save(&at(3)).unwrap();
                let now = run("r2");
                now.settle().unwrap();
                assert_eq!(now.load().unwrap(), Some(at(3)), "{engine}, {out}");
                now.save(&at(4)).unwrap();
                assert!(StreamMark::is_id(&run("r3").stream.now().checkpoint));
                assert_eq!(run("r3").load().unwrap(), Some(at(4)), "{engine}, {out}");
            }
        }
    }

    /// One place that all hosts share has one position, whichever disk a run has: it takes the mark over, and a mark that holds no id is refused, not replaced.
    #[test]
    fn a_shared_place_keeps_its_position_on_any_disk() {
        let Some(state) = &StateStore::postgres_for_test() else {
            return;
        };
        let dir = tempfile::tempdir().unwrap();
        for engine in UNPINNED.into_iter().chain([PINNED]) {
            let dir = dir.path().join(engine);
            let run = |host: &str| {
                let mut now = of_host(&dir.join(host), engine, "s3:one", &[], state);
                now.reader.slot = "s".into();
                now
            };
            let mark = |host: &str| dir.join(host).join("o.ckpt.stream");
            let first = run("h1");
            first.settle().unwrap();
            first.save(&at(1)).unwrap();
            let second = || run("h2");
            second().settle().unwrap();
            assert_eq!(second().load().unwrap(), Some(at(1)), "{engine}");
            assert!(!mark("h2").exists(), "a question leaves no mark");
            second().save(&at(2)).unwrap();
            assert_eq!(run("h1").load().unwrap(), Some(at(2)), "{engine}");
            let held = |host: &str| std::fs::read_to_string(mark(host)).unwrap();
            assert_eq!(held("h1"), held("h2"));
            std::fs::write(mark("h1"), "{}").unwrap();
            let refused = run("h1").load().unwrap_err();
            crate::error::assert_coded(&refused, "RIVET_SOURCE_CDC_CHECKPOINT_INVALID", 5);
        }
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
                    std::fs::write(&path, yaml_of(&dir, Of { engine, out, ..O })).unwrap();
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
            let yaml = yaml_of(dir, of);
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
                let of = Of { engine, out, ..F };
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
                    if run == 5 {
                        one.reset().unwrap();
                        last[place] = None;
                    }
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
                    let yaml = format!("# {said}\n{}", yaml_of(&dir, of));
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
                            let to = of(&next, place).stream.named;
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
                    let one = of(&now, &names[0]).stream.named == of(&now, &names[1]).stream.named;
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
                        *given = Some((step, place.stream.named.clone()));
                    }
                    place.save(&at(step)).unwrap();
                }
            }
        });
    }

    /// A stream is read on as long as its config names it, also where a run alone gives the config its variables, and where another config cannot be loaded here: the export beside it takes nothing of it, and goes on once the file names the stream no more.
    #[test]
    fn a_config_that_does_not_load_here_still_reads_its_streams() {
        each_backend(|state, dir| {
            for engine in UNPINNED.into_iter().chain([PINNED]) {
                let dir = dir.join(engine);
                std::fs::create_dir(&dir).unwrap();
                let text = |names: &[&str]| {
                    let out = format!("{}/${{V}}/{{export}}", dir.display());
                    let of = |export: &&str| {
                        let of = Of {
                            engine,
                            export,
                            slot: export,
                            out: "OUT",
                            ..F
                        };
                        let yaml = yaml_of(&dir, of);
                        let id = 10 + export.len();
                        yaml.replace(&dir.join("OUT").display().to_string(), &out)
                            .replace("cdc: {", &format!("cdc: {{ server_id: {id},"))
                            .replace("./o.ckpt", &format!("./{export}.ckpt"))
                    };
                    let all: Vec<String> = names.iter().map(of).collect();
                    let (head, _) = all[0].split_once("  - name").unwrap();
                    let exports = all.iter().map(|one| &one[head.len()..]);
                    exports.fold(head.to_string(), |all, one| all + one)
                };
                let of = |file: &str, export: &str, value: &str| {
                    let params = [("V".to_string(), value.to_string())].into();
                    let path = dir.join(file).display().to_string();
                    let config = Config::load_with_params(&path, Some(&params)).unwrap();
                    let export = config.exports.iter().find(|e| e.name == export).unwrap();
                    StreamPosition::of(&config, export, &path, Some(state))
                };
                let write = |file: &str, text: &str| std::fs::write(dir.join(file), text).unwrap();
                write("c.yaml", &text(&["first", "two"]));
                of("c.yaml", "first", "a").save(&at(3)).unwrap();
                for value in ["a", "b"] {
                    let two = of("c.yaml", "two", value);
                    assert_eq!(two.load().unwrap(), None, "{engine}, {value}");
                }
                write("d.yaml", &text(&["three"]));
                let three = || of("d.yaml", "three", "a").load().unwrap();
                assert_eq!(three(), None, "{engine}: the other file names it");
                write("c.yaml", "exports: [");
                assert_eq!(three(), None, "{engine}: the other file cannot be told");
                write("c.yaml", &text(&["two"]));
                assert_eq!(three(), None, "{engine}: another name, another place");
                of("c.yaml", "two", "a").save(&at(5)).unwrap();
                write("c.yaml", &text(&["two"]).replace("${V}", "${V}/x"));
                let two = of("c.yaml", "two", "a").load().unwrap();
                assert_eq!(two, Some(at(5)), "{engine}: an edit of its own place");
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
            position(dir, told_apart(state, O), state)
                .save(&at(7))
                .unwrap();
            let edited = || position(dir, told_apart(state, Of { out: "new", ..O }), state);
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
                    ..F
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
            let first = position(dir, told_apart(state, O), state);
            first.save(&at(1)).unwrap();
            let same = Of {
                file: "b.yaml",
                ..O
            };
            position(dir, told_apart(state, same), state)
                .refuse_a_shared_stream()
                .unwrap();
            let other = Of {
                table: "items",
                ..same
            };
            let refused = position(dir, told_apart(state, other), state)
                .settle()
                .unwrap_err();
            crate::error::assert_coded(&refused, "RIVET_SOURCE_CDC_CHECKPOINT_SHARED", 5);
            let said = format!("{refused:#}");
            assert!(
                said.contains("rivet.yaml") && said.contains("(orders; this one: items)"),
                "{said}"
            );
            std::fs::remove_file(dir.join(O.file)).unwrap();
            let now = position(dir, told_apart(state, other), state);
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
            let owner = position(dir, F, state);
            crate::source::cdc::checkpoint_identity::claim_checkpoint(&file, &owner.file.me)
                .unwrap();
            let other = Of {
                file: "b.yaml",
                out: "b",
                ..F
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
            let p = position(dir, F, state);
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
        let (path, config, export) = written(dir.path(), F);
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
            stream_of(&config, &config.exports[0], "", None).destination
        };
        let here = std::env::current_dir().unwrap().join("out");
        assert_eq!(to("type: local, path: ./out"), here.display().to_string());
        assert_eq!(to("type: s3, bucket: b, prefix: p/, region: r"), "b/p/");
        let minio = "type: s3, bucket: b, prefix: p/, region: r, endpoint: 'http://127.0.0.1:9000'";
        assert_eq!(to(minio), "[http://127.0.0.1:9000] b/p/");
        let azure = "type: azure, bucket: b, prefix: p/, account_name: acme, account_key_env: K";
        assert_eq!(to(azure), "[acme] b/p/");
        assert_eq!(in_any_store(&to(azure)), "b/p/");
    }
}
