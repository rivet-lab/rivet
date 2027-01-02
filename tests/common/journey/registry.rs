//! The typed reader of `docs/operator-journeys.yaml`, the one registry of operator journeys (ADR-0043 H15).

use std::collections::BTreeSet;

use clap::parser::ValueSource;
use clap::{ArgMatches, Command, CommandFactory, FromArgMatches};
use rivet::cli_for_tests::{Cli, Leaf, validate_cli};
use rivet::error::{Code, ExitClass};
use serde::Deserialize;

/// Where the registry lives, repo-relative.
pub const REGISTRY: &str = "docs/operator-journeys.yaml";

/// A command line as clap reads it: the leaf it selects and the arguments it gives.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Parsed {
    pub leaf: Leaf,
    pub args: BTreeSet<String>,
}

/// Why the binary refuses a command line before it does anything.
#[derive(Debug)]
pub enum Refused {
    Clap(clap::Error),
    CrossFlag(String),
}

impl From<clap::Error> for Refused {
    fn from(e: clap::Error) -> Self {
        Self::Clap(e)
    }
}

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Clap(e) => e.fmt(f),
            Self::CrossFlag(e) => e.fmt(f),
        }
    }
}

/// Parses `argv`, `rivet` included, with the clap tree and the cross-flag checks the binary runs.
pub fn parse(argv: &[String]) -> Result<Parsed, Refused> {
    let mut command = Cli::command();
    let matches = command.try_get_matches_from_mut(argv)?;
    let mut args = BTreeSet::new();
    given(&command, &matches, &mut args);
    let cli = Cli::from_arg_matches(&matches)?;
    validate_cli(&cli.command).map_err(|e| Refused::CrossFlag(e.to_string()))?;
    Ok(Parsed {
        leaf: cli.command.leaf(),
        args,
    })
}

/// Adds the ids of the arguments given on the command line, down to the selected leaf.
fn given(command: &Command, matches: &ArgMatches, out: &mut BTreeSet<String>) {
    for arg in command.get_arguments() {
        let id = arg.get_id().as_str();
        if matches.value_source(id) == Some(ValueSource::CommandLine) {
            out.insert(id.to_string());
        }
    }
    if let Some((name, sub)) = matches.subcommand()
        && let Some(command) = command.find_subcommand(name)
    {
        given(command, sub, out);
    }
}

/// Declares `Slot`: each `{name}` a command may hold and a value its argument accepts.
macro_rules! slots {
    ($($variant:ident => $name:literal, $sample:literal;)+) => {
        /// A value of the cell a command names; nothing else in a command stands for a value.
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub enum Slot {
            $($variant),+
        }

        impl Slot {
            /// Every slot, in declaration order.
            pub const ALL: &'static [Slot] = &[$(Slot::$variant),+];

            /// The spelling between the braces.
            pub const fn name(self) -> &'static str {
                match self {
                    $(Slot::$variant => $name),+
                }
            }

            /// A value the argument's own parser accepts.
            const fn sample(self) -> &'static str {
                match self {
                    $(Slot::$variant => $sample),+
                }
            }
        }
    };
}

slots! {
    Config => "config", "rivet.yaml";
    Plan => "plan", "plan.json";
    Export => "export", "orders";
    Table => "table", "orders";
    SourceEnv => "source_env", "SOURCE_URL";
    StateUrl => "state_url", "postgresql://h/db";
    RunId => "run_id", "r1";
    Checkpoint => "checkpoint", "orders.ckpt";
    CaptureInstance => "capture_instance", "dbo_orders";
    Server => "server", "warehouse.example";
    Out => "out", "out";
}

/// A command of a journey: its text and what clap reads in it.
#[derive(Debug, Clone)]
pub struct Cmd {
    pub text: String,
    pub parsed: Parsed,
}

/// The words of `text`, each `{slot}` replaced by `value` of it.
pub fn filled(text: &str, value: impl Fn(Slot) -> String) -> Result<Vec<String>, String> {
    let words = shlex::split(text).ok_or_else(|| format!("`{text}`: no shell line"))?;
    words
        .into_iter()
        .map(|word| match word.strip_prefix('{') {
            None if word.contains(['{', '}']) => Err(format!("`{text}`: a slot inside a word")),
            None => Ok(word),
            Some(name) => Slot::ALL
                .iter()
                .find(|slot| name.strip_suffix('}') == Some(slot.name()))
                .map(|slot| value(*slot))
                .ok_or_else(|| format!("`{text}`: a slot no `Slot` names")),
        })
        .collect()
}

impl Cmd {
    /// Reads the words after `rivet`, every `{slot}` a known one, through clap.
    fn read(text: &str) -> Result<Self, String> {
        let words = filled(text, |slot| slot.sample().to_string())?;
        let argv: Vec<String> = std::iter::once("rivet".to_string()).chain(words).collect();
        let parsed = parse(&argv).map_err(|e| format!("`{text}`: {e}"))?;
        Ok(Self {
            text: text.to_string(),
            parsed,
        })
    }
}

/// How a command ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Exit {
    Ok,
    Killed,
    Class(ExitClass),
}

impl Exit {
    /// Reads `ok`, `killed` or an `ExitClass` name.
    fn read(name: &str) -> Result<Self, String> {
        match name {
            "ok" => Ok(Self::Ok),
            "killed" => Ok(Self::Killed),
            class => (0..=i32::from(u8::MAX))
                .filter_map(ExitClass::from_code)
                .find(|c| c.name() == class)
                .map(Self::Class)
                .ok_or_else(|| format!("`exit: {class}` names no exit class")),
        }
    }
}

/// A change to the source table between two commands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceChange {
    AppendDelta,
    UpdateRows,
    DropRow,
}

/// A change to the config between two commands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConfigEdit {
    QueryFilter,
    Warehouse,
    Ranges,
}

/// How an unhappy path is reached: the command is refused with a code, or it is killed.
#[derive(Debug, Clone, Copy)]
pub enum Mutation {
    Refuse(&'static Code),
    Kill,
}

/// One step of a journey.
#[derive(Debug, Clone)]
pub enum Step {
    Cli {
        cmd: Cmd,
        with: Vec<Cmd>,
        exit: Exit,
    },
    Source(SourceChange),
    Edit(ConfigEdit),
}

/// Another continuation of a journey after its first `after` steps.
#[derive(Debug, Clone)]
pub struct Branch {
    pub id: String,
    pub after: usize,
    pub steps: Vec<Step>,
}

/// An unhappy path the pages describe: the command it befalls after the first `after` steps, the command that leads out and the one that then ends well.
#[derive(Debug, Clone)]
pub struct Unhappy {
    pub after: usize,
    pub cmd: Cmd,
    pub mutation: Mutation,
    pub remedy: Option<Cmd>,
    pub then: Option<Cmd>,
}

/// An engine the owner wants in the journey while the capability seam refuses it.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Owed {
    pub engine: String,
    pub needs: String,
    pub asked: String,
}

/// One operator journey.
#[derive(Debug, Clone)]
pub struct Journey {
    pub id: String,
    pub docs: Vec<String>,
    pub needs: Vec<String>,
    pub owed: Vec<Owed>,
    pub steps: Vec<Step>,
    pub branches: Vec<Branch>,
    pub unhappy: Vec<Unhappy>,
}

/// The config a walked journey starts from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Start {
    /// None: its first step has `rivet init` write one.
    Init,
    /// One `mode: full` export.
    Full,
    /// One `mode: incremental` export of a filtered query.
    Incremental,
    /// [`Start::Incremental`] whose state is SQLite beside the config, whatever backend is graded.
    LocalState,
    /// Three snapshot exports, one of them far larger than the others and chunked where the engine can.
    Several,
    /// One checkpointed export of key ranges.
    Chunked,
    /// One `mode: full` export with a `load:` block.
    Warehouse,
    /// [`Start::Init`] of a walk that loads into a warehouse.
    InitWarehouse,
    /// None over a stream source: its first step has `rivet init --mode cdc` write one.
    InitStream,
    /// None over a stream source: its first step has `rivet init` write a batch config, and `rivet cdc` follows the same table.
    InitBesideStream,
    /// None at all over a stream source: every command names its source itself.
    Stream,
    /// None and no source: the commands read the binary alone.
    Nothing,
}

impl Journey {
    /// The config this journey's live walk starts from, or `None` for a journey without a walk.
    pub fn start(&self) -> Option<Start> {
        match self.id.as_str() {
            "j01_quickstart" | "j14_airflow" => Some(Start::Init),
            "j02_readiness"
            | "j03_observe"
            | "j10_verify_with_duckdb"
            | "j13_state_refusals"
            | "j15_type_report" => Some(Start::Full),
            "j04_incremental" => Some(Start::Incremental),
            "j05_plan_apply" => Some(Start::Several),
            "j06_warehouse_batch" => Some(Start::Warehouse),
            "j07_cdc_cycle" => Some(Start::InitStream),
            "j08_cdc_direct" => Some(Start::Stream),
            "j18_cdc_beside_batch" => Some(Start::InitBesideStream),
            "j09_interrupted_run" => Some(Start::Chunked),
            "j17_audit" => Some(Start::InitWarehouse),
            "j12_state_copy" => Some(Start::LocalState),
            "j16_tooling" => Some(Start::Nothing),
            _ => None,
        }
    }

    /// Every way through the journey, named: its own steps, and per branch the steps before it and its own.
    pub fn walks(&self) -> Vec<(String, Vec<&Step>)> {
        let branched = self.branches.iter().map(|b| {
            let before = self.steps.iter().take(b.after);
            (
                format!("{}/{}", self.id, b.id),
                before.chain(&b.steps).collect(),
            )
        });
        std::iter::once((self.id.clone(), self.steps.iter().collect()))
            .chain(branched)
            .collect()
    }

    /// Every command the journey runs on its happy path and its branches, each optional flag set on its own.
    pub fn commands(&self) -> Vec<&Cmd> {
        self.steps
            .iter()
            .chain(self.branches.iter().flat_map(|b| &b.steps))
            .flat_map(|step| match step {
                Step::Cli { cmd, with, .. } => std::iter::once(cmd).chain(with).collect(),
                Step::Source(_) | Step::Edit(_) => Vec::new(),
            })
            .collect()
    }

    /// Every command the journey names, those of its unhappy paths included.
    pub fn commands_and_remedies(&self) -> Vec<&Cmd> {
        let unhappy = self.unhappy.iter().flat_map(|u| {
            let out = [&u.remedy, &u.then].into_iter().flatten();
            std::iter::once(&u.cmd).chain(out)
        });
        self.commands().into_iter().chain(unhappy).collect()
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawRegistry {
    journeys: Vec<RawJourney>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawJourney {
    id: String,
    docs: Vec<String>,
    needs: Vec<String>,
    #[serde(default)]
    owed: Vec<Owed>,
    steps: Vec<RawStep>,
    #[serde(default)]
    branches: Vec<RawBranch>,
    #[serde(default)]
    unhappy: Vec<RawUnhappy>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawBranch {
    id: String,
    after: usize,
    steps: Vec<RawStep>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum RawStep {
    Cli(RawCli),
    Source(RawSource),
    Edit(RawEdit),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawCli {
    cli: String,
    #[serde(default)]
    with: Vec<String>,
    exit: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawSource {
    source: SourceChange,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawEdit {
    edit: ConfigEdit,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawUnhappy {
    after: usize,
    cli: String,
    code: Option<String>,
    remedy: Option<String>,
    then: Option<String>,
}

/// Types one step.
fn step(raw: RawStep) -> Result<Step, String> {
    let raw = match raw {
        RawStep::Cli(raw) => raw,
        RawStep::Source(s) => return Ok(Step::Source(s.source)),
        RawStep::Edit(e) => return Ok(Step::Edit(e.edit)),
    };
    Ok(Step::Cli {
        cmd: Cmd::read(&raw.cli)?,
        with: raw
            .with
            .iter()
            .map(|flags| Cmd::read(&format!("{} {flags}", raw.cli)))
            .collect::<Result<_, _>>()?,
        exit: Exit::read(raw.exit.as_deref().unwrap_or("ok"))?,
    })
}

/// Types every step, an error naming the step by its place.
fn steps(raw: Vec<RawStep>) -> Result<Vec<Step>, String> {
    raw.into_iter()
        .enumerate()
        .map(|(i, s)| step(s).map_err(|e| format!("step {}: {e}", i + 1)))
        .collect()
}

/// Types one unhappy path of a journey of `len` steps.
fn unhappy(raw: RawUnhappy, len: usize) -> Result<Unhappy, String> {
    if raw.after > len {
        return Err(format!("`after: {}` is past the last step", raw.after));
    }
    let mutation = match raw.code {
        None => Mutation::Kill,
        Some(id) => {
            let known = rivet::error::codes::ALL.iter().find(|c| c.id == id);
            Mutation::Refuse(known.ok_or_else(|| format!("{id} is no error code"))?)
        }
    };
    let read = |text: Option<String>| text.as_deref().map(Cmd::read).transpose();
    Ok(Unhappy {
        after: raw.after,
        cmd: Cmd::read(&raw.cli)?,
        mutation,
        remedy: read(raw.remedy)?,
        then: read(raw.then)?,
    })
}

/// Types one journey.
fn journey(raw: RawJourney) -> Result<Journey, String> {
    let main = steps(raw.steps)?;
    let len = main.len();
    let mut branches = Vec::new();
    for b in raw.branches {
        if b.after > main.len() {
            return Err(format!(
                "branch {}: `after: {}` is past the last step",
                b.id, b.after
            ));
        }
        branches.push(Branch {
            steps: steps(b.steps).map_err(|e| format!("branch {}: {e}", b.id))?,
            id: b.id,
            after: b.after,
        });
    }
    Ok(Journey {
        id: raw.id,
        docs: raw.docs,
        needs: raw.needs,
        owed: raw.owed,
        steps: main,
        branches,
        unhappy: raw
            .unhappy
            .into_iter()
            .map(|u| unhappy(u, len).map_err(|e| format!("unhappy path: {e}")))
            .collect::<Result<_, _>>()?,
    })
}

/// Reads a registry text; the error names the journey and what in it is wrong.
pub fn read(text: &str) -> Result<Vec<Journey>, String> {
    let raw: RawRegistry = serde_yaml_ng::from_str(text).map_err(|e| e.to_string())?;
    raw.journeys
        .into_iter()
        .map(|j| {
            let id = j.id.clone();
            journey(j).map_err(|e| format!("{id}: {e}"))
        })
        .collect()
}
