//! Which change streams a config file reads now, and so whether a position in the state has a reader still.

use crate::config::{Config, DestinationType, ExportConfig, Spelling, cdc_captured_tables};
use crate::state::{CdcPositionRow, CdcStream};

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
    pub(crate) fn of(config: &Config) -> Self {
        let streams = config.exports.iter().filter(|e| e.cdc.is_some());
        let reads = |e: &ExportConfig| Reads {
            export: e.name.clone(),
            stream: stream_of(config, e),
            parts: e.spelling.parts.clone(),
            tables: cdc_captured_tables(e),
        };
        Self(streams.map(reads).collect())
    }

    /// The tables the exports other than `export` capture.
    pub(crate) fn read_beside(&self, export: &str) -> Vec<String> {
        let others = self.0.iter().filter(|of| of.export != export);
        others.flat_map(|of| of.tables.iter().cloned()).collect()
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
        return ConfigStreams::of(&theirs).captured(row, None);
    }
    let spelled = Spelling::parts_of_streams(&text);
    let reads = spelled.is_none_or(|all| all.contains(&by.spelling.parts));
    (reads && !blind).then(|| by.tables.clone())
}
