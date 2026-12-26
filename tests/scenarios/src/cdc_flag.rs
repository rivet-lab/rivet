//! The rows of the cdc-cli-surface matrix: a row per flag of `rivet cdc`, each graded by the live command whose argv holds it.

use rivet::config::SourceType;

/// The file of the one body every cell runs.
pub const FILE: &str = "tests/live/live_cdc_cli_surface.rs";

/// The one body every cell runs, over the engine and the command.
pub const BODY: &str = "a_cdc_command";

/// A command line of `rivet cdc` that a live cell drives.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CdcCommand {
    /// The URL given inline, through a variable and in a file.
    SourceForms,
    /// A capped drain into CSV parts and the drain after it.
    CappedCsv,
    /// The option that names the engine's own stream.
    OwnOption,
}

impl CdcCommand {
    /// The stem of the command's generated tests.
    const fn stem(self) -> &'static str {
        match self {
            CdcCommand::SourceForms => "cdc_command_source_forms",
            CdcCommand::CappedCsv => "cdc_command_capped_csv",
            CdcCommand::OwnOption => "cdc_command_own_option",
        }
    }

    /// The generated test of the command on `engine`.
    pub fn test(self, engine: SourceType) -> String {
        format!("{}_{}", self.stem(), engine.label())
    }
}

macro_rules! define_cdc_flag {
    ($($variant:ident => $name:literal: $what:literal;)+) => {
        /// A flag of `rivet cdc`, a row of docs/cdc-cli-surface-matrix.yaml.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum CdcFlag {
            $($variant,)+
        }

        impl CdcFlag {
            /// Every flag, in row order; the offline guard compares it with the clap tree.
            pub const ALL: &'static [CdcFlag] = &[$(CdcFlag::$variant,)+];

            /// The flag as an operator types it, which is the row's id.
            pub const fn name(self) -> &'static str {
                match self {
                    $(CdcFlag::$variant => $name,)+
                }
            }

            /// What the flag promises, in the row's words.
            pub const fn what(self) -> &'static str {
                match self {
                    $(CdcFlag::$variant => $what,)+
                }
            }
        }
    };
}

define_cdc_flag! {
    Source => "--source": "the inline URL names the stream; a second source form beside it is refused";
    SourceEnv => "--source-env": "the URL read from the named variable resolves to the stream `--source` names: only the change made since the last drain arrives";
    SourceFile => "--source-file": "the URL read from the named file resolves to the stream `--source` names: only the change made since the last drain arrives";
    Table => "--table": "the drain delivers the changes of the named table, its columns read from the source";
    Slot => "--slot": "the drain reads the named replication slot: with that slot dropped the next one is refused";
    CaptureInstance => "--capture-instance": "the drain reads the named capture instance: a name no instance has is refused";
    ServerId => "--server-id": "the binlog dump registers under the given id: a second dump under it ends the first, one under another id does not";
    Checkpoint => "--checkpoint": "the next drain starts where the file says; on PostgreSQL, where the slot holds the position, the file turns a dropped slot into a refusal";
    Output => "--output": "the parts and their manifest land in the named directory";
    Format => "--format": "`csv` writes CSV parts and no Parquet";
    MaxEvents => "--max-events": "a cap reached inside a transaction stops the drain after its commit (MongoDB: at the change, each has a resume token), and the next drain delivers the rest";
    Rollover => "--rollover": "one row per part cuts a part at each commit";
    Stream => "--stream": "a continuous drain still ends at its cap (Oracle: refused, its drain is always bounded)";
}

impl CdcFlag {
    /// The engines that read the flag: one for an option of its own stream, else every one.
    pub fn engines(self) -> Vec<SourceType> {
        match self {
            CdcFlag::Slot => vec![SourceType::Postgres],
            CdcFlag::CaptureInstance => vec![SourceType::Mssql],
            CdcFlag::ServerId => vec![SourceType::Mysql],
            CdcFlag::Source
            | CdcFlag::SourceEnv
            | CdcFlag::SourceFile
            | CdcFlag::Table
            | CdcFlag::Checkpoint
            | CdcFlag::Output
            | CdcFlag::Format
            | CdcFlag::MaxEvents
            | CdcFlag::Rollover
            | CdcFlag::Stream => SourceType::ALL.to_vec(),
        }
    }

    /// The command that grades the flag on `engine`.
    pub fn command(self, engine: SourceType) -> CdcCommand {
        match self {
            CdcFlag::Source | CdcFlag::SourceEnv | CdcFlag::SourceFile => CdcCommand::SourceForms,
            CdcFlag::Slot | CdcFlag::CaptureInstance | CdcFlag::ServerId => CdcCommand::OwnOption,
            CdcFlag::Checkpoint if engine == SourceType::Postgres => CdcCommand::OwnOption,
            CdcFlag::Table
            | CdcFlag::Checkpoint
            | CdcFlag::Output
            | CdcFlag::Format
            | CdcFlag::MaxEvents
            | CdcFlag::Rollover
            | CdcFlag::Stream => CdcCommand::CappedCsv,
        }
    }

    /// Every flag `command` grades on `engine`.
    pub fn graded_by(command: CdcCommand, engine: SourceType) -> Vec<CdcFlag> {
        CdcFlag::ALL
            .iter()
            .copied()
            .filter(|f| f.engines().contains(&engine) && f.command(engine) == command)
            .collect()
    }
}
