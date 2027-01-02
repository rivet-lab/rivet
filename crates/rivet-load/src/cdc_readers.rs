//! Which change streams a config file reads now, and so whether a position in the state has a reader still.

use std::path::{Path, PathBuf};

use crate::config::{Config, DestinationType, ExportConfig, Spelling, cdc_captured_tables};
use crate::source::cdc::checkpoint_identity::canonical_place;
use crate::state::{CdcPositionRow, CdcStream, StateRef};

/// The folder of the state where one host alone reads and writes it, a SQLite file.
pub(crate) fn folder_of(state: &StateRef) -> Option<PathBuf> {
    match state {
        StateRef::Sqlite(file) => canonical_place(file).parent().map(Path::to_path_buf),
        StateRef::Postgres(_) => seeded!(
            "cdc-values-of-several-hosts-take-turns",
            Some(PathBuf::from("/")),
            None
        ),
    }
}

/// The checkpoint `export` of the config at `config_path` names, as the state in `folder` keeps it: inside that folder as it lies there, else in full; a state several hosts share keeps none, as the one path is a file of each.
fn checkpoint_of(export: &ExportConfig, config_path: &str, folder: Option<&Path>) -> String {
    let named = export.cdc.as_ref().and_then(|c| c.checkpoint.as_deref());
    let named = seeded!(
        "cdc-value-that-comes-back-goes-on-from-its-old-row",
        None,
        named
    );
    let (Some(named), Some(folder)) = (named, folder) else {
        return String::new();
    };
    let beside = Path::new(config_path).parent().unwrap_or(Path::new("."));
    let full = beside.join(named);
    let up = canonical_place(full.parent().unwrap_or(beside));
    let full = full.file_name().map_or(up.clone(), |name| up.join(name));
    let inside = full.strip_prefix(folder).unwrap_or(&full);
    inside.display().to_string()
}

/// The stream of `export` of the config at `config_path`, as the state in `folder` names it; a local folder is named in full, so two directories with one config are two streams.
pub(crate) fn stream_of(
    config: &Config,
    export: &ExportConfig,
    config_path: &str,
    folder: Option<&Path>,
) -> CdcStream {
    let to = &export.destination;
    let local = (to.destination_type == DestinationType::Local)
        .then_some(to.path.as_deref())
        .flatten()
        .and_then(|path| std::path::absolute(path).ok());
    CdcStream {
        export: export.name.clone(),
        source: config.source.state_key(),
        destination: local.map_or_else(|| to.state_key(), |path| path.display().to_string()),
        checkpoint: checkpoint_of(export, config_path, folder),
    }
}

/// One stream a config reads.
struct Reads {
    export: String,
    stream: CdcStream,
    /// How the file spells the parts that name it.
    parts: [String; 3],
    tables: Vec<String>,
}

/// The streams one config reads.
pub(crate) struct ConfigStreams(Vec<Reads>);

impl ConfigStreams {
    /// The streams `config` reads with the values this run gave its variables.
    pub(crate) fn of(config: &Config, config_path: &str, folder: Option<&Path>) -> Self {
        let streams = config.exports.iter().filter(|e| e.cdc.is_some());
        let reads = |e: &ExportConfig| Reads {
            export: e.name.clone(),
            stream: stream_of(config, e, config_path, folder),
            parts: e.spelling.parts.clone(),
            tables: cdc_captured_tables(e),
        };
        Self(streams.map(reads).collect())
    }

    /// Whether this config keeps the position of an export `name` at `checkpoint`.
    pub(crate) fn keep_at(&self, name: &str, checkpoint: &str) -> bool {
        let mut all = self.0.iter();
        all.any(|of| of.export == name && of.stream.checkpoint == checkpoint)
    }

    /// The tables this config captures of the stream `row`, found by its place or, in an export other than `but`, by how the file spells it: that one is read too, in a run that gives its variables other values.
    fn captured(&self, row: &CdcPositionRow, but: Option<&str>) -> Option<Vec<String>> {
        let by = row.reader.as_ref()?;
        let spelled = |of: &&Reads| {
            but != Some(of.export.as_str())
                && of.parts == by.spelling.parts
                && of.parts.iter().all(|part| !part.is_empty())
        };
        let here = self.0.iter().find(|of| of.stream == row.stream);
        here.or_else(|| self.0.iter().find(spelled))
            .map(|of| of.tables.clone())
    }
}

/// The tables the stream `row` captures under the config that wrote it, `None` when that config no longer reads it: the config `mine` of this run, the one at `config` read for its export `export`, or another file, which is asked how it spells its streams where it cannot be loaded here. A file that cannot be asked may read the stream.
pub(crate) fn still_read(
    row: &CdcPositionRow,
    mine: &ConfigStreams,
    [config, export]: [&str; 2],
    folder: Option<&Path>,
) -> Option<Vec<String>> {
    let by = row.reader.as_ref()?;
    let blind = seeded!("cdc-config-that-does-not-load-counts-as-gone", true, false);
    if by.config == config && !blind {
        return mine.captured(row, Some(export));
    }
    let text = match std::fs::read_to_string(&by.config) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return None,
        Err(_) => return Some(by.tables.clone()),
    };
    if let Ok(theirs) = Config::load(&by.config) {
        return ConfigStreams::of(&theirs, &by.config, folder).captured(row, None);
    }
    let spelled = Spelling::parts_of_streams(&text);
    let reads = spelled.is_none_or(|all| all.contains(&by.spelling.parts));
    (reads && !blind).then(|| by.tables.clone())
}
