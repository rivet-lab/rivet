//! The position a change stream of a config goes on from, as the state keeps it.

use std::borrow::Borrow;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use crate::config::capability::EngineCapabilities as _;
use crate::config::destination::{continues_at, named_place, stream_place};
use crate::config::{Config, DestinationConfig, DestinationType, ExportConfig};
use crate::error::{Result, codes};
use crate::source::cdc::checkpoint_identity::{
    CheckpointOwner, RECOVER, canonical_place, checkpoint_invalid, drop_owner,
    refuse_a_shared_checkpoint,
};
use crate::source::cdc::{CheckpointFile, Position, PositionStore, never_back, resolve_checkpoint};
use crate::state::{CdcPositionRow, CdcReader, CdcRows, CdcStream, StateRef, StateStore};
use anyhow::OrCode as _;
use rivet_core::facade::change_order::stands_before;

/// What a checkpoint file is renamed to once the state keeps its position.
const MOVED: &str = ".moved-to-state";

/// Where a position was found.
enum Found {
    /// On the stream's own row.
    Kept(Position),
    /// Nowhere, and the stream was told to start over.
    StartsOver,
    /// In the checkpoint file an earlier release wrote.
    InFile(Position),
    /// On the row the stream had before its config was edited.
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
             this host reads a stream of its own, give its export a name of its own: the file is \
             moved under that name. Where the file is a leftover, delete it or move it away",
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

/// Who reads the stream, as the state names it.
struct Reading {
    by: CdcReader,
    /// The folder of a SQLite state, which one host alone reads and writes.
    folder: Option<PathBuf>,
}

impl Reading {
    /// The reader of `export` of the config at `path`, its state in `folder`.
    fn of(export: &ExportConfig, path: &str, folder: Option<PathBuf>) -> Self {
        let whole = canonical_place(Path::new(path));
        let inside = folder.as_deref().and_then(|at| whole.strip_prefix(at).ok());
        Self {
            by: CdcReader {
                config: inside.unwrap_or(&whole).display().to_string(),
                destination: place_of(&export.destination),
                tables: crate::config::cdc_captured_tables(export),
            },
            folder,
        }
    }

    /// Whether `row` was written by this config.
    fn wrote(&self, row: &CdcPositionRow) -> bool {
        let by = row.reader.as_ref();
        by.is_some_and(|by| by.config == self.by.config)
    }

    /// Whether the config that wrote `row` is this one or, where one host alone uses the state, a file that is gone since.
    fn replaces(&self, row: &CdcPositionRow) -> bool {
        let gone = |by: &CdcReader| {
            let folder = self.folder.as_ref();
            folder.is_some_and(|at| !at.join(&by.config).exists())
        };
        self.wrote(row) || row.reader.as_ref().is_some_and(gone)
    }

    /// The row of `rows` that `stream` had before an edit of this config: the one under its line, whatever its name and source were, else the one of its name and source into the same place under another line.
    fn before_an_edit(
        &self,
        stream: &CdcStream,
        mut rows: Vec<CdcPositionRow>,
    ) -> Option<CdcPositionRow> {
        let has_line = stream.kept_as != kept_by_place(&self.by.destination);
        rows.retain(|row| {
            let same_name =
                row.stream.export == stream.export && row.stream.source == stream.source;
            seeded!(
                "cdc-position-taken-from-another-stream",
                true,
                self.wrote(row) && (has_line || same_name)
            )
        });
        let same_line = |row: &CdcPositionRow| row.stream.kept_as == stream.kept_as;
        let at = rows.iter().position(same_line).unwrap_or_default();
        (at < rows.len()).then(|| rows.swap_remove(at))
    }
}

/// Where a stream delivers to `to`; a local folder in full.
fn place_of(to: &DestinationConfig) -> String {
    let local = (to.destination_type == DestinationType::Local)
        .then_some(to.path.as_deref())
        .flatten()
        .and_then(|path| std::path::absolute(path).ok());
    local.map_or_else(|| stream_place(to), |path| path.display().to_string())
}

/// How the position of a stream without a `checkpoint:` line is kept: by the place it delivers to.
fn kept_by_place(place: &str) -> String {
    format!("into {place}")
}

/// The stream of `export` as the state names it: by its name, its source and its `checkpoint:` line, or the place it delivers to where it has none.
fn stream_of(config: &Config, export: &ExportConfig) -> CdcStream {
    let line = export.cdc.as_ref().and_then(|c| c.checkpoint.clone());
    let kept_as = line.unwrap_or_else(|| kept_by_place(&place_of(&export.destination)));
    CdcStream {
        export: export.name.clone(),
        source: config.source.state_key(),
        kept_as: seeded!(
            "cdc-checkpoint-variable-not-told-apart",
            String::new(),
            kept_as
        ),
    }
}

/// The folder of the state where one host alone reads and writes it, a SQLite file.
fn folder_of(state: &StateRef) -> Option<PathBuf> {
    match state {
        StateRef::Sqlite(file) => canonical_place(file).parent().map(Path::to_path_buf),
        StateRef::Postgres(_) => None,
    }
}

/// The rows of one stream as they were last read or written; every handle on the stream inside one run shares them.
#[derive(Clone, Default)]
pub struct SeenRows {
    rows: Arc<Mutex<Option<CdcRows>>>,
    /// Whether they are read again only after a write that did not find them so.
    once: bool,
}

impl SeenRows {
    /// For a run that holds the lease of its stream, so nobody else writes the rows.
    pub fn of_a_run() -> Self {
        Self {
            once: true,
            ..Self::default()
        }
    }

    /// The rows, `None` before the first read.
    fn held(&self) -> MutexGuard<'_, Option<CdcRows>> {
        self.rows.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The position of one stream in the state `S`; a stream whose config no state was made for yet has its old checkpoint file alone.
pub struct StreamPosition<S> {
    state: Option<S>,
    stream: CdcStream,
    reading: Reading,
    file: OldFile,
    /// Whether the server holds the log for this reader, so a stream without a row goes on from there.
    pinned: bool,
    /// Whether the run takes every baseline again, so neither what its server-held log stood at nor an earlier place of the stream matters.
    anew: bool,
    seen: SeenRows,
}

impl<S: Borrow<StateStore>> StreamPosition<S> {
    /// The position of the stream of `export` of the config at `config_path`.
    pub fn of(config: &Config, export: &ExportConfig, config_path: &str, state: Option<S>) -> Self {
        let path = Path::new(config_path);
        let dir = path.parent().unwrap_or(Path::new("."));
        let line = export.cdc.as_ref().and_then(|c| c.checkpoint.as_deref());
        let folder = state
            .as_ref()
            .and_then(|s| folder_of(s.borrow().state_ref()));
        Self {
            state,
            stream: stream_of(config, export),
            reading: Reading::of(export, config_path, folder),
            file: OldFile {
                at: line.map(|raw| resolve_checkpoint(raw, dir)),
                me: CheckpointOwner::export(path, &export.name),
            },
            pinned: config.source.source_type.pins_log_for_reader(),
            anew: false,
            seen: SeenRows::default(),
        }
    }

    /// This position for a run that takes every baseline again, when `anew`: a server that holds the log is asked instead, and no earlier place is looked for.
    pub fn read_anew(self, anew: bool) -> Self {
        Self { anew, ..self }
    }

    /// This position over the rows its run has `seen`.
    pub fn over(self, seen: SeenRows) -> Self {
        Self { seen, ..self }
    }

    /// The stream as a message names it.
    fn named(&self) -> String {
        format!("export {} in the state DB", self.stream.export)
    }

    /// The position `text` of a row, refused when it cannot be read.
    fn read(&self, text: &str) -> Result<Position> {
        serde_json::from_str(text).map(Position::new).map_err(|e| {
            checkpoint_invalid(format!(
                "the position of {} is corrupt or truncated (not valid JSON: {e}) — refusing to \
                 treat it as absent and anchor at the current position, which would skip every \
                 change since it was kept. Restore it, or: {RECOVER}",
                self.named()
            ))
        })
    }

    /// The rows the stream may go on from, asked of the state unless the run has seen them.
    fn rows(&self) -> Result<CdcRows> {
        let mut held = self.seen.held();
        if let Some(rows) = held.as_ref().filter(|_| self.seen.once) {
            return Ok(rows.clone());
        }
        let Some(state) = &self.state else {
            return Ok(CdcRows::default());
        };
        let positions = state.borrow().cdc_positions();
        let rows = positions.of(&self.stream, &self.reading.by.destination)?;
        *held = Some(rows.clone());
        Ok(rows)
    }

    /// The position of `rows` no other stands past.
    fn furthest(&self, rows: Vec<CdcPositionRow>) -> Result<Option<Position>> {
        let mut last: Option<Position> = None;
        for text in rows.into_iter().filter_map(|row| row.position) {
            let at = self.read(&text)?;
            let further = |was: &Position| stands_before(was.json(), at.json());
            if last.as_ref().is_none_or(further) {
                last = Some(at);
            }
        }
        Ok(last)
    }

    /// Where the position of the stream is: its row, else the file or the rows an earlier release wrote, else the row it had before its config was edited; writes nothing.
    fn found(&self) -> Result<Found> {
        let rows = self.rows()?;
        if let Some(own) = rows.own {
            let at = own.position.map(|text| self.read(&text)).transpose()?;
            return Ok(at.map_or(Found::StartsOver, Found::Kept));
        }
        if let Some(position) = self.file.position()? {
            return Ok(Found::InFile(position));
        }
        if let Some(position) = self.furthest(rows.of_0_35)? {
            return Ok(Found::Kept(position));
        }
        if self.anew {
            return Ok(Found::Nothing);
        }
        Ok(
            match self.reading.before_an_edit(&self.stream, rows.alike) {
                None => Found::Nothing,
                Some(row) => match row.position {
                    Some(text) => Found::Before(row.stream, self.read(&text)?),
                    None => Found::StartsOver,
                },
            },
        )
    }

    /// Keep `position` on the stream's row, `None` to start over, in the place of what an earlier release and an earlier line of the config kept it on.
    fn keep(&self, position: Option<&str>) -> Result<()> {
        let rows = self.rows()?;
        let mut before = Vec::new();
        if rows.own.is_none() {
            let of_our_line = |row: &CdcPositionRow| row.stream.kept_as == self.stream.kept_as;
            before = rows.of_0_35;
            let earlier = self.reading.before_an_edit(&self.stream, rows.alike);
            before.extend(earlier.filter(of_our_line));
        }
        let before: Vec<CdcStream> = before.into_iter().map(|row| row.stream).collect();
        let positions = self.keeper()?.cdc_positions();
        positions.record(&self.stream, &self.reading.by, position, &before)?;
        self.saw_own(position);
        Ok(())
    }

    /// Remember that the stream's own row is this config's now and holds `position`.
    fn saw_own(&self, position: Option<&str>) {
        *self.seen.held() = Some(CdcRows {
            own: Some(CdcPositionRow {
                stream: self.stream.clone(),
                reader: Some(self.reading.by.clone()),
                position: position.map(str::to_string),
            }),
            ..CdcRows::default()
        });
    }

    /// Refuse the stream of another config that delivers elsewhere or captures other tables: under one name the two would be one stream, and each would skip the changes the other read.
    fn refuse_another_config(&self, row: &CdcPositionRow) -> Result<()> {
        let (Some(theirs), ours) = (&row.reader, &self.reading.by) else {
            return Ok(());
        };
        let one_work = theirs.destination == ours.destination && theirs.tables == ours.tables;
        if one_work
            || self.reading.replaces(row)
            || seeded!("cdc-checkpoint-kept-by-another-config-taken", true, false)
        {
            return Ok(());
        }
        crate::rivet_bail!(
            codes::SOURCE_CDC_CHECKPOINT_SHARED,
            "cdc: the state DB keeps one position for export '{}', and config '{}' reads it: {} \
             into {}. This config, '{}', reads {} into {}, so each of the two would skip the \
             changes the other read. Nothing was read. Give this export a name of its own. If \
             this config replaces that one, run it once with the tables and the destination of \
             that one, and change them after",
            self.stream.export,
            theirs.config,
            theirs.tables.join(", "),
            theirs.destination,
            ours.config,
            ours.tables.join(", "),
            ours.destination,
        );
    }

    /// Refuse a stream another config or another host reads too; writes nothing.
    pub fn refuse_a_shared_stream(&self) -> Result<()> {
        self.checked_row().map(drop)
    }

    /// The stream's own row, refused where it is another's.
    fn checked_row(&self) -> Result<Option<CdcPositionRow>> {
        let Some(row) = self.rows()?.own else {
            self.file.refuse_another_reader()?;
            return Ok(None);
        };
        self.refuse_another_config(&row)?;
        if let Some(text) = &row.position {
            let kept = self.read(text)?;
            self.file.refuse_another_position(&kept, &self.named())?;
        }
        Ok(Some(row))
    }

    /// Bring the position of an old checkpoint file onto the stream's own row before a run reads it, and rename the file; the row of an earlier name or source is left as it is and read until the run keeps a position of its own.
    pub fn settle(&self) -> Result<()> {
        if let Some(row) = self.checked_row()? {
            self.say_another_place(&row);
        } else {
            match self.found()? {
                Found::InFile(position) => self.save(&position)?,
                Found::Before(was, _) => log::info!(
                    "cdc: {} goes on from the position kept for export '{}' of {}",
                    self.named(),
                    was.export,
                    crate::state::shown_source(&was.source),
                ),
                Found::Kept(_) | Found::StartsOver | Found::Nothing => {}
            }
        }
        self.file.retire(&self.named())
    }

    /// Say that the stream of `row` goes on into another place than before.
    fn say_another_place(&self, row: &CdcPositionRow) {
        let (Some(was), ours) = (&row.reader, &self.reading.by) else {
            return;
        };
        let name = &self.stream.export;
        let place = named_place(&was.destination, name);
        if !continues_at(&place, &ours.destination, name) {
            log::info!(
                "cdc: export '{name}' goes on into another place: the changes delivered before \
                 this run stay in {}, and none of them is written to {} again",
                was.destination,
                ours.destination
            );
        }
    }

    /// Keep `from`, where a run that ended well went on from, when it kept nothing else, `None` for the beginning; a row that says another config or another place is this config's now.
    pub fn keep_the_start(&self, from: Option<&Position>) -> Result<()> {
        let ours = &self.reading.by;
        match self.rows()?.own {
            Some(row) if row.reader.as_ref() == Some(ours) => Ok(()),
            Some(row) => {
                let positions = self.keeper()?.cdc_positions();
                positions.read_by(&self.stream, ours)?;
                self.saw_own(row.position.as_deref());
                Ok(())
            }
            None if seeded!("cdc-idle-first-run-keeps-no-position", true, false) => Ok(()),
            None => self.keep(from.map(|at| at.json().to_string()).as_deref()),
        }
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
        self.file.retire(&self.named())
    }

    /// Record on the operator's word that the stream starts over, and say which others of the export read on: those of other values of a variable and of other lines.
    pub fn reset(&self) -> Result<()> {
        self.start_over()?;
        let left = self.keeper()?.cdc_positions().beside(&self.stream)?;
        if !left.is_empty() {
            log::warn!(
                "cdc: export '{}', kept as {}, starts over. Its other streams keep their positions \
                 in the state DB: {}. To start one of those over, run `rivet state reset` with the \
                 values of its variables",
                self.stream.export,
                self.stream.kept_as,
                left.join(", ")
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

    /// Move the row on from the position it was last seen at to `position`, by one statement; `false` where it held none or another config wrote it, and where it would go back or stands elsewhere by now.
    fn move_on(&self, position: &Position) -> Result<bool> {
        let own = self.seen.held().as_ref().and_then(|rows| rows.own.clone());
        let ours = own.filter(|row| row.reader.as_ref() == Some(&self.reading.by));
        let Some(from) = ours.and_then(|row| row.position) else {
            return Ok(false);
        };
        if stands_before(position.json(), self.read(&from)?.json()) {
            return Ok(false);
        }
        let to = position.json().to_string();
        let positions = self.keeper()?.cdc_positions();
        let moved = positions.move_on(&self.stream, &from, &to)?;
        if moved {
            self.saw_own(Some(&to));
        } else {
            self.seen.held().take();
        }
        Ok(moved)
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
        if self.move_on(position)? {
            return Ok(());
        }
        never_back(self, position, || {
            self.keep(Some(&position.json().to_string()))
        })
    }

    fn place(&self) -> String {
        match (self.found(), &self.file.at) {
            (Ok(Found::InFile(_)), Some(file)) => CheckpointFile(file.clone()).place(),
            _ => self.named(),
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::cdc_position::{SeenRows, StreamPosition, stream_of};
    use crate::config::{Config, ExportConfig};
    use crate::source::cdc::{Position, PositionStore as _};
    use crate::state::{StateRef, StateStore};

    const PINNED: &str = "postgres";

    /// What the place of a config in a bucket begins with here.
    const BUCKET: &str = "s3:";

    /// Every engine whose server does not hold the log for its reader.
    const UNPINNED: [&str; 4] = ["mysql", "mssql", "oracle", "mongo"];

    /// What sets one config of these tests apart.
    #[derive(Clone, Copy)]
    struct Of<'a> {
        file: &'a str,
        engine: &'a str,
        host: &'a str,
        export: &'a str,
        table: &'a str,
        out: &'a str,
        /// The checkpoint line, none where empty.
        ck: &'a str,
    }

    const F: Of<'_> = Of {
        file: "rivet.yaml",
        engine: "mysql",
        host: "h",
        export: "o",
        table: "orders",
        out: "out",
        ck: "./o.ckpt",
    };

    /// The same on a server that holds the log, without a checkpoint line.
    const P: Of<'_> = Of {
        engine: PINNED,
        ck: "",
        ..F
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
        let at = dir.display().to_string();
        let to = match of.out.strip_prefix(BUCKET) {
            Some(prefix) => format!(
                "{{ type: s3, bucket: b, region: us-east-1, prefix: \"{}/{prefix}\" }}",
                at.trim_start_matches('/')
            ),
            None => format!("{{ type: local, path: \"{at}/{}\" }}", of.out),
        };
        let line = match of.ck {
            "" => String::new(),
            line => format!(", checkpoint: {line}"),
        };
        format!(
            "source:\n  type: {}\n  url: \"{scheme}://u:p@{}/app\"\nexports:\n  - name: {}\n    \
             table: {}\n    mode: cdc\n    format: parquet\n    \
             cdc: {{ slot: s, capture_instance: dbo_t{line} }}\n    destination: {to}\n",
            of.engine,
            host(dir, of.host),
            of.export,
            of.table,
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

    /// The folder `name` in `dir`, made here.
    fn folder(dir: &std::path::Path, name: &str) -> std::path::PathBuf {
        let folder = dir.join(name);
        std::fs::create_dir(&folder).unwrap();
        folder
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
                let dir = &folder(dir, engine);
                let own = Of {
                    engine,
                    export: engine,
                    ..F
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
                let names = std::fs::read_dir(dir).unwrap();
                let names: Vec<_> = names.map(|e| e.unwrap().file_name()).collect();
                assert_eq!(names, ["rivet.yaml"]);
            }
        });
    }

    /// A run that saves again and again does not take back what another process wrote to its row in between.
    #[test]
    fn the_next_save_sees_what_another_process_wrote() {
        each_backend(|state, dir| {
            let [a, b] = [(); 2].map(|()| position(dir, F, state));
            let save = |p: &StreamPosition<&StateStore>, n: i64| {
                p.save(&at(n)).unwrap();
                a.load().unwrap()
            };
            assert_eq!(save(&a, 1), Some(at(1)));
            assert_eq!(save(&a, 2), Some(at(2)));
            assert_eq!(save(&b, 5), Some(at(5)));
            assert_eq!(save(&a, 3), Some(at(5)), "it stands further");
            assert_eq!(save(&a, 6), Some(at(6)));
            b.start_over().unwrap();
            assert_eq!(save(&a, 7), Some(at(7)));
        });
    }

    /// A save moves the row on by one statement from where this process read or left it.
    #[test]
    fn the_next_save_is_one_statement() {
        each_backend(|state, dir| {
            let p = position(dir, F, state);
            assert!(!p.move_on(&at(1)).unwrap(), "there is no row yet");
            p.save(&at(1)).unwrap();
            assert!(p.move_on(&at(2)).unwrap() && p.move_on(&at(3)).unwrap());
            assert_eq!(p.load().unwrap(), Some(at(3)));
            assert!(!p.move_on(&at(2)).unwrap(), "it would go back");
            let next = position(dir, F, state);
            next.load().unwrap();
            assert!(next.move_on(&at(4)).unwrap());
            assert!(!p.move_on(&at(5)).unwrap(), "another moved it");
        });
    }

    /// The handles of one run ask the state once and see what each of them keeps; a save that finds the row elsewhere asks again.
    #[test]
    fn a_run_asks_for_its_rows_once() {
        each_backend(|state, dir| {
            position(dir, F, state).save(&at(1)).unwrap();
            let seen = SeenRows::of_a_run();
            let [a, b] = [(); 2].map(|()| position(dir, F, state).over(seen.clone()));
            assert_eq!(a.load().unwrap(), Some(at(1)));
            position(dir, F, state).save(&at(5)).unwrap();
            assert_eq!(b.load().unwrap(), Some(at(1)), "nothing is asked again");
            b.save(&at(3)).unwrap();
            assert_eq!(a.load().unwrap(), Some(at(5)), "the save asked");
            a.save(&at(6)).unwrap();
            assert_eq!(b.load().unwrap(), Some(at(6)));
            b.start_over().unwrap();
            assert_eq!(a.load().unwrap(), None);
        });
    }

    /// A run that stops after an edit leaves the row as it was; one that keeps a position, or ends well with nothing to read, writes the edit on it.
    #[test]
    fn an_edit_is_written_by_the_run_that_ends_well() {
        each_backend(|state, dir| {
            let first = position(dir, F, state);
            let tables = || first.rows().unwrap().own.unwrap().reader.unwrap().tables;
            for (n, table, reads) in [(1, "t", true), (2, "u", false)] {
                first.save(&at(n)).unwrap();
                let edited = position(dir, Of { table, ..F }, state);
                edited.settle().unwrap();
                assert_eq!(tables(), ["orders"], "a stop here leaves it");
                if reads {
                    edited.save(&at(n + 5)).unwrap();
                } else {
                    edited.keep_the_start(None).unwrap();
                }
                assert_eq!(tables(), [table]);
                assert_eq!(edited.load().unwrap(), Some(at(6)));
                position(dir, F, state).keep_the_start(None).unwrap();
            }
        });
    }

    /// A first run that had nothing to read keeps where it started, and the beginning as a start over; a later one leaves what is kept.
    #[test]
    fn an_idle_first_run_keeps_where_it_started() {
        each_backend(|state, dir| {
            for engine in UNPINNED.into_iter().chain([PINNED]) {
                let dir = &folder(dir, engine);
                let p = position(dir, Of { engine, ..F }, state);
                p.keep_the_start(Some(&at(3))).unwrap();
                p.keep_the_start(Some(&at(9))).unwrap();
                assert_eq!(p.load().unwrap(), Some(at(3)), "{engine}");
                let from_the_beginning = Of {
                    engine,
                    host: "h2",
                    ck: "./p.ckpt",
                    ..F
                };
                let p = position(dir, from_the_beginning, state);
                p.keep_the_start(None).unwrap();
                assert!(!p.is_unknown().unwrap(), "{engine}");
            }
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
                let of = |out| Of {
                    out,
                    host: &host,
                    ..P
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
                let left = || p.rows().unwrap().of_0_35.len();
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

    /// With a `checkpoint:` line a config goes on from its position whatever else in it is edited, and again when the edit is taken back.
    #[test]
    fn an_edited_config_goes_on_from_its_position() {
        let edits = [
            ("place", Of { out: "new", ..F }),
            ("source", Of { host: "h2", ..F }),
            ("name", Of { export: "p", ..F }),
            ("table", Of { table: "t", ..F }),
            (
                "line",
                Of {
                    ck: "./p.ckpt",
                    ..F
                },
            ),
        ];
        each_backend(|state, dir| {
            for (n, (what, edited)) in (1..).zip(edits) {
                let first = position(dir, F, state);
                first.start_over().unwrap();
                first.save(&at(n)).unwrap();
                let now = position(dir, edited, state);
                now.settle().unwrap();
                assert_eq!(now.load().unwrap(), Some(at(n)), "{what}");
                now.save(&at(n + 10)).unwrap();
                let back = position(dir, F, state);
                back.settle().unwrap();
                let of_its_own_line = if what == "line" { n } else { n + 10 };
                assert_eq!(back.load().unwrap(), Some(at(of_its_own_line)), "{what}");
            }
        });
    }

    /// Without a line the place names the stream: another name, place or source is another stream, and a line added or taken away is none.
    #[test]
    fn without_a_line_a_stream_is_named_by_its_place() {
        each_backend(|state, dir| {
            position(dir, P, state).save(&at(7)).unwrap();
            let others = [
                Of { out: "new", ..P },
                Of { host: "h2", ..P },
                Of { export: "p", ..P },
            ];
            for other in others {
                assert_eq!(position(dir, other, state).load().unwrap(), None);
            }
            let lined = position(dir, Of { ck: F.ck, ..P }, state);
            assert_eq!(lined.load().unwrap(), Some(at(7)));
            lined.save(&at(8)).unwrap();
            state.exec_for_test(&format!(
                "DELETE FROM cdc_position WHERE kept_as LIKE 'into %' AND source LIKE '%{}%'",
                host(dir, "h")
            ));
            assert_eq!(position(dir, P, state).load().unwrap(), Some(at(8)));
        });
    }

    /// A new stream takes nothing from one another config wrote under the same line, also once that config is gone.
    #[test]
    fn a_new_stream_takes_nothing_from_another() {
        each_backend(|state, dir| {
            for engine in UNPINNED.into_iter().chain([PINNED]) {
                let dir = &folder(dir, engine);
                let of = Of { engine, ..F };
                position(dir, of, state).save(&at(7)).unwrap();
                let other = Of {
                    file: "b.yaml",
                    export: "b",
                    ..of
                };
                let other = position(dir, other, state);
                assert_eq!(other.load().unwrap(), None, "{engine}");
                std::fs::remove_file(dir.join(F.file)).unwrap();
                assert_eq!(other.load().unwrap(), None, "{engine}: of a dead one");
            }
        });
    }

    /// Each value of a variable in the line is a stream of its own, and a reset of one leaves the others.
    #[test]
    fn a_variable_of_the_line_keeps_its_values_apart() {
        each_backend(|state, dir| {
            for engine in UNPINNED.into_iter().chain([PINNED]) {
                let dir = &folder(dir, engine);
                let of = |ck, out| {
                    let one = Of {
                        engine,
                        out,
                        ck,
                        ..F
                    };
                    position(dir, one, state)
                };
                let [eu, us] = [("./eu.ckpt", "eu"), ("./us.ckpt", "us")];
                of(eu.0, eu.1).save(&at(7)).unwrap();
                assert_eq!(of(us.0, us.1).load().unwrap(), None, "{engine}");
                of(us.0, us.1).save(&at(3)).unwrap();
                assert_eq!(of(eu.0, eu.1).load().unwrap(), Some(at(7)), "{engine}");
                of(eu.0, eu.1).reset().unwrap();
                assert_eq!(of(eu.0, eu.1).load().unwrap(), None, "{engine}");
                assert_eq!(of(us.0, us.1).load().unwrap(), Some(at(3)), "{engine}");
            }
        });
    }

    /// Another config under the same name goes on with the same work, and is refused over another place or other tables until it has a name of its own or, where one host alone uses the state, the first config is gone.
    #[test]
    fn another_config_under_the_same_name_is_refused_over_other_work() {
        each_backend(|state, dir| {
            for engine in UNPINNED.into_iter().chain([PINNED]) {
                let dir = &folder(dir, engine);
                let of = Of { engine, ..F };
                let second = Of {
                    file: "b.yaml",
                    ..of
                };
                position(dir, of, state).save(&at(1)).unwrap();
                let same = position(dir, second, state);
                same.refuse_a_shared_stream().unwrap();
                assert_eq!(same.load().unwrap(), Some(at(1)), "{engine}");
                let apart = [
                    Of { out: "b", ..second },
                    Of {
                        table: "items",
                        ..second
                    },
                ];
                for other in apart {
                    let refused = position(dir, other, state).settle().unwrap_err();
                    crate::error::assert_coded(&refused, "RIVET_SOURCE_CDC_CHECKPOINT_SHARED", 5);
                    let said = format!("{refused:#}");
                    assert!(
                        said.contains("rivet.yaml") && said.contains("orders"),
                        "{said}"
                    );
                    let named = Of {
                        export: "own",
                        ..other
                    };
                    let named = position(dir, named, state);
                    named.settle().unwrap();
                    assert_eq!(named.load().unwrap(), None, "{engine}");
                }
                std::fs::remove_file(dir.join(F.file)).unwrap();
                let shared = matches!(state.state_ref(), StateRef::Postgres(_));
                let replaced = position(dir, apart[0], state).settle();
                assert_eq!(replaced.is_err(), shared, "{engine}");
            }
        });
    }

    /// A folder with its state and its config copied elsewhere goes on there, also when the source is edited with it.
    #[test]
    fn a_copied_folder_goes_on_from_its_state() {
        let [from, to] = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let open = |dir: &std::path::Path| {
            StateStore::open(&dir.join(F.file).display().to_string()).unwrap()
        };
        written(from.path(), F);
        position(from.path(), F, &open(from.path()))
            .save(&at(5))
            .unwrap();
        for file in std::fs::read_dir(from.path()).unwrap() {
            let file = file.unwrap();
            std::fs::copy(file.path(), to.path().join(file.file_name())).unwrap();
        }
        let there = position(to.path(), F, &open(to.path())).load().unwrap();
        assert_eq!(there, Some(at(5)));
    }

    /// A run that takes every baseline again looks for no earlier place, and on a server that holds the log goes on from no position; what it cannot read is refused when it is asked as when it runs.
    #[test]
    fn a_stream_read_anew_takes_nothing_from_an_earlier_place() {
        each_backend(|state, dir| {
            for (engine, want) in [(PINNED, None), ("mysql", Some(at(9)))] {
                let own = || position(dir, Of { engine, ..F }, state);
                own().save(&at(9)).unwrap();
                assert_eq!(own().read_anew(true).load().unwrap(), want, "{engine}");
                let renamed = Of {
                    engine,
                    export: "first",
                    ..F
                };
                let renamed = || position(dir, renamed, state);
                assert_eq!(renamed().load().unwrap(), Some(at(9)), "{engine}");
                let anew = renamed().read_anew(true);
                assert_eq!(anew.load().unwrap(), None, "{engine}");
                std::fs::create_dir(dir.join("o.ckpt")).unwrap();
                let said = |e: anyhow::Error| format!("{e:#}");
                let asked = said(anew.load().unwrap_err());
                assert!(asked.contains("o.ckpt"), "{engine}: {asked}");
                assert_eq!(said(anew.settle().unwrap_err()), asked, "{engine}");
                std::fs::remove_dir(dir.join("o.ckpt")).unwrap();
            }
        });
    }

    /// A row of release 0.35 names no config, so nobody can say its stream is no longer read: another stream does not take it.
    #[test]
    fn a_row_that_names_no_config_is_left_to_its_own_stream() {
        each_backend(|state, dir| {
            position(dir, F, state).save(&at(7)).unwrap();
            state.exec_for_test(&format!(
                "UPDATE cdc_position SET config = NULL WHERE source LIKE '%{}%'",
                host(dir, "h")
            ));
            let other = position(dir, Of { export: "new", ..F }, state);
            assert_eq!(other.load().unwrap(), None);
            assert_eq!(position(dir, F, state).load().unwrap(), Some(at(7)));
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
            stream_of(&config, &config.exports[0]).kept_as
        };
        let here = std::env::current_dir().unwrap().join("out");
        assert_eq!(
            to("type: local, path: ./out"),
            format!("into {}", here.display())
        );
        assert_eq!(
            to("type: s3, bucket: b, prefix: p/, region: r"),
            "into b/p/"
        );
        let minio = "type: s3, bucket: b, prefix: p/, region: r, endpoint: 'http://127.0.0.1:9000'";
        assert_eq!(to(minio), "into [http://127.0.0.1:9000] b/p/");
        let azure = "type: azure, bucket: b, prefix: p/, account_name: acme, account_key_env: K";
        assert_eq!(to(azure), "into [acme] b/p/");
    }
}
