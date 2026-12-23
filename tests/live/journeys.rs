//! The happy walks of the operator journeys (ADR-0043 H15): each command of docs/operator-journeys.yaml
//! run as its page writes it, in its order, with the built binary. After every step a second client
//! grades what the step did: DuckDB reads the delivered parts and the engine's own client the source,
//! the state is read through `StateDb`, and a command that only reports must leave destination and
//! state as they were. One body, `walk(id, kind)`; its cells are generated from the registry.

use std::path::{Path, PathBuf};
use std::process::Output;

use rivet::cli_for_tests::Leaf;
use rivet::config::SourceType;
use rivet::error::ExitClass;

use crate::common::*;
use registry::{
    Cmd, ConfigEdit, Exit, Journey, Mutation, REGISTRY, Slot, SourceChange, Start, Step, Unhappy,
    filled, read,
};

#[allow(dead_code)]
#[path = "../common/journey/registry.rs"]
mod registry;

/// The variable every walked config takes its source URL from, as docs/getting-started.md exports it.
const URL_VAR: &str = "DATABASE_URL";
/// Rows of a walked table before the first step.
const FIRST: i64 = 20;
/// The last key the incremental export's query lets through before it is edited.
const FILTERED_TO: i64 = 25;
/// The last key `append_delta` adds: past the filter, so the edited query has rows to deliver.
const LAST: i64 = 30;
/// Rows of the one large table of a config of several exports.
const LARGE: i64 = 3000;

/// The source of a walk: its tables, written and read by the engine's own client.
struct Feed {
    kind: SourceType,
    url: String,
    mongo: Option<MongoTest>,
    guards: Vec<Box<dyn std::any::Any>>,
}

impl Feed {
    /// The batch stand of `kind`, with no table yet.
    fn open(kind: SourceType) -> Feed {
        need::needs_source::<()>(kind);
        let (url, mongo) = match LiveSource::of(kind) {
            LiveSource::Sql(e) => (e.url().to_string(), None),
            LiveSource::Mongo => {
                let db = unique_name("journey");
                let url = mongo_url(kind, &db);
                let client = MongoTest::connect_url(&url, &db);
                (url, Some(client))
            }
        };
        Feed {
            kind,
            url,
            mongo,
            guards: Vec::new(),
        }
    }

    /// A fresh table holding the keys `1..=rows`.
    fn table(&mut self, rows: i64) -> String {
        let name = match LiveSource::of(self.kind) {
            LiveSource::Sql(e) => {
                let int = e.int64();
                let [id, v, name] = ["id", "v", "name"].map(|c| e.col(c));
                let columns =
                    format!("{id} {int} PRIMARY KEY, {v} {int} NOT NULL, {name} VARCHAR(40)");
                let (table, guard) = e.create("journey", &columns);
                self.guards.push(guard);
                table
            }
            LiveSource::Mongo => unique_name("journey"),
        };
        self.add(&name, 1..=rows);
        name
    }

    /// Adds the rows `ids`: a value is ten times its key, on MongoDB the key itself.
    fn add(&self, table: &str, ids: std::ops::RangeInclusive<i64>) {
        match LiveSource::of(self.kind) {
            LiveSource::Sql(e) => {
                let columns = ["id", "v", "name"].map(|c| e.col(c)).join(", ");
                e.insert_rows(table, &columns, ids, |i| {
                    format!("({i}, {}, 'n{i}')", i * 10)
                });
                e.refresh_row_estimate(table);
            }
            LiveSource::Mongo => {
                let [first, last] = [ids.start(), ids.end()]
                    .map(|i| usize::try_from(*i).expect("a key is not negative"));
                self.collection().append_padded(table, first..=last, 8);
            }
        }
    }

    /// The MongoDB client of a MongoDB walk.
    fn collection(&self) -> &MongoTest {
        self.mongo.as_ref().expect("a MongoDB walk holds a client")
    }

    /// The `(key, value)` pairs `table` holds, read by the engine's own client.
    fn rows(&self, table: &str) -> Vec<(i64, i64)> {
        match LiveSource::of(self.kind) {
            LiveSource::Sql(e) => e.id_v_pairs(table),
            LiveSource::Mongo => self
                .collection()
                .current_state_i64(table, "v")
                .into_iter()
                .map(|(id, v)| (id, v.parse().expect("an integer value")))
                .collect(),
        }
    }

    /// The names a delivered part gives the key and the value.
    fn delivered_as(&self) -> (&'static str, &'static str) {
        match LiveSource::of(self.kind) {
            LiveSource::Sql(_) => ("id", "v"),
            LiveSource::Mongo => ("_id", "document.v"),
        }
    }

    /// A batch rig over `table` that takes its URL from [`URL_VAR`].
    fn rig(&self, table: &str) -> Rig {
        match LiveSource::of(self.kind) {
            LiveSource::Sql(e) => e.rig(table),
            LiveSource::Mongo => Rig::mongo_batch(table).source_url(&self.url),
        }
        .source_url_env(URL_VAR)
    }

    /// The incremental export's query: the rows of `table` up to `last`.
    fn query(&self, table: &str, last: i64) -> String {
        let [id, v, name] = ["id", "v", "name"].map(|c| sql(self.kind).col(c));
        format!("SELECT {id}, {v}, {name} FROM {table} WHERE {id} <= {last}")
    }
}

impl Drop for Feed {
    /// Drops the walk's MongoDB database; a SQL table goes with its guard.
    fn drop(&mut self) {
        if let Some(mongo) = &self.mongo {
            mongo.drop_database();
        }
    }
}

/// Where the walked config comes from.
enum Host {
    /// `rivet init` writes it into this directory, and every command runs there.
    Generated(tempfile::TempDir),
    /// The rig rendered it.
    Rendered(Box<Rig>),
}

/// One export of the walked config, as the config file states it.
struct Export {
    name: String,
    out: PathBuf,
}

/// One walk in progress.
struct Walker {
    feed: Feed,
    host: Host,
    config: PathBuf,
    plan: PathBuf,
    /// The source table of each export, in config order.
    tables: Vec<String>,
    /// The last key the exports' queries let through.
    upto: i64,
    /// A run has finished, so there is a state to read.
    ran: bool,
    /// Where in the registry the walk is, for its failures.
    at: String,
}

impl Walker {
    /// The stand, the tables and the config a journey starts from.
    fn begin(start: Start, kind: SourceType) -> Walker {
        let mut feed = Feed::open(kind);
        let first = feed.table(if start == Start::Several {
            LARGE
        } else {
            FIRST
        });
        let mut tables = vec![first.clone()];
        let mut upto = i64::MAX;
        let host = match start {
            Start::Init => Host::Generated(tempfile::tempdir().expect("the walk's directory")),
            Start::Full => Host::Rendered(Box::new(feed.rig(&first))),
            Start::Incremental => {
                upto = FILTERED_TO;
                let rig = feed.rig(&first).query(&feed.query(&first, upto));
                Host::Rendered(Box::new(rig.restage("incremental", &["cursor_column: id"])))
            }
            Start::Several => {
                let mut rig = match LiveSource::of(kind) {
                    LiveSource::Sql(_) => {
                        feed.rig(&first).restage("chunked", &["chunk_by_key: id"])
                    }
                    LiveSource::Mongo => feed.rig(&first),
                };
                for _ in 0..2 {
                    let table = feed.table(FIRST);
                    rig = rig.also_batch_export(&table, &table, "full");
                    tables.push(table);
                }
                Host::Rendered(Box::new(rig))
            }
        };
        let config = match &host {
            Host::Generated(dir) => dir.path().join("rivet.yaml"),
            Host::Rendered(rig) => rig.config_path(),
        };
        Walker {
            plan: config.with_file_name("plan.json"),
            config,
            feed,
            host,
            tables,
            upto,
            ran: false,
            at: String::new(),
        }
    }

    /// The environment every command of the walk runs with.
    fn envs(&self) -> [(&str, &str); 1] {
        [(URL_VAR, &self.feed.url)]
    }

    /// This walk's value of a slot.
    fn slot(&self, slot: Slot) -> String {
        match slot {
            Slot::Config => match &self.host {
                Host::Generated(_) => "rivet.yaml".to_string(),
                Host::Rendered(_) => self.config.display().to_string(),
            },
            Slot::Plan => self.plan.display().to_string(),
            Slot::Export => self.exports()[0].name.clone(),
            Slot::Table => self.tables[0].clone(),
            Slot::SourceEnv => URL_VAR.to_string(),
            Slot::StateUrl | Slot::RunId | Slot::Checkpoint | Slot::CaptureInstance | Slot::Out => {
                self.stop(&format!("no walk fills {{{}}} yet", slot.name()))
            }
        }
    }

    /// The exports of the config on disk, its destinations anchored at its directory.
    fn exports(&self) -> Vec<Export> {
        let text = self.config_text();
        let cfg = rivet::config::Config::from_yaml(&text)
            .unwrap_or_else(|e| self.stop(&format!("the config does not load: {e:#}\n{text}")));
        let dir = self.config.parent().expect("a config is in a directory");
        cfg.exports
            .iter()
            .map(|e| Export {
                name: e.name.clone(),
                out: dir.join(e.destination.path.as_deref().unwrap_or_default()),
            })
            .collect()
    }

    /// The config as it stands on disk.
    fn config_text(&self) -> String {
        std::fs::read_to_string(&self.config)
            .unwrap_or_else(|e| self.stop(&format!("no config at {}: {e}", self.config.display())))
    }

    /// The state the walk's commands keep, read without rivet.
    fn state(&self) -> StateDb {
        StateDb::for_run(&self.config, &self.envs())
    }

    /// The cursor stored for the walked export, `None` before the first run made a state.
    fn cursor(&self) -> Option<String> {
        self.ran
            .then(|| self.state().cursor_value(&self.slot(Slot::Export)))
            .flatten()
    }

    /// Fails the walk at the step it stands at.
    fn stop(&self, why: &str) -> ! {
        std::panic::panic_any(format!("{}: {why}", self.at))
    }

    /// Fails the walk unless `holds`.
    fn require(&self, holds: bool, why: impl FnOnce() -> String) {
        if !holds {
            self.stop(&why());
        }
    }

    /// Runs one command line as the page writes it.
    fn run(&self, cmd: &Cmd) -> Output {
        let argv = filled(&cmd.text, |slot| self.slot(slot)).unwrap_or_else(|e| self.stop(&e));
        match &self.host {
            Host::Generated(dir) => {
                let argv: Vec<&str> = argv.iter().map(String::as_str).collect();
                run_rivet_in_dir(dir.path(), &argv, &self.envs())
            }
            Host::Rendered(rig) => rig.cli_as_written(&argv, &self.envs()),
        }
    }

    /// Takes one step and grades what it did.
    fn step(&mut self, step: &Step, choice: usize, answer: Option<&'static str>) {
        match step {
            Step::Source(change) => self.change_source(*change),
            Step::Edit(edit) => self.edit_config(*edit),
            Step::Cli { cmd, with, exit } => {
                let cmd = choice
                    .checked_sub(1)
                    .and_then(|i| with.get(i))
                    .unwrap_or(cmd);
                self.at = format!("{} at `rivet {}`", self.at, cmd.text);
                match exit {
                    Exit::Ok => self.succeeds(cmd),
                    Exit::Class(class) => {
                        let code = answer.unwrap_or_else(|| {
                            self.stop(
                                "the registry expects a refusal and no edit before it says which",
                            )
                        });
                        self.refuses_twice(cmd, code, *class);
                    }
                    Exit::Killed => self.stop("no walk kills a step yet"),
                }
            }
        }
    }

    /// Changes the source as the step says.
    fn change_source(&self, change: SourceChange) {
        match change {
            SourceChange::AppendDelta => {
                for table in &self.tables {
                    let held = i64::try_from(self.feed.rows(table).len()).expect("a row count");
                    self.feed.add(table, held + 1..=LAST);
                }
            }
            SourceChange::UpdateRows => self.stop("no walk updates rows yet"),
        }
    }

    /// Changes the config as the step says.
    fn edit_config(&mut self, edit: ConfigEdit) {
        match edit {
            ConfigEdit::QueryFilter => {
                self.upto = i64::MAX;
                let query = self.feed.query(&self.tables[0], LAST);
                self.edit_rig(|rig| rig.query(&query));
            }
        }
    }

    /// Replaces the rendered config by an edited one at the same path.
    fn edit_rig(&mut self, edit: impl FnOnce(Rig) -> Rig) {
        let blank = Host::Rendered(Box::new(self.feed.rig(&self.tables[0])));
        match std::mem::replace(&mut self.host, blank) {
            Host::Rendered(rig) => {
                let rig = edit(*rig);
                self.config = rig.config_path();
                self.host = Host::Rendered(Box::new(rig));
            }
            Host::Generated(_) => self.stop("no walk edits a generated config yet"),
        }
    }

    /// Runs a command that must exit 0 and grades it by what its leaf promises.
    fn succeeds(&mut self, cmd: &Cmd) {
        let given = |flag: &str| cmd.parsed.args.contains(flag);
        let first = !self.config.exists();
        let over = || Watch::over(&self.config, &self.envs());
        let watch = (!first).then(over);
        let parts = (!first).then(|| over().without_state());
        let config = (!first).then(|| self.config_text());
        let cursor = self.cursor();
        let out = self.run(cmd);
        let said = format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        self.require(out.status.code() == Some(0), || {
            format!("exit {:?}, not 0:\n{said}", out.status.code())
        });
        let reads_only = || {
            let changed = watch.as_ref().map(Watch::changed).unwrap_or_default();
            self.require(changed.is_empty(), || {
                format!("a command that only reports changed {changed:#?}\n{said}")
            });
        };
        let config_kept = || {
            self.require(config == Some(self.config_text()), || {
                format!("the config was rewritten:\n{}", self.config_text())
            });
        };
        let export = self.slot(Slot::Export);
        match cmd.parsed.leaf {
            Leaf::Init => {
                let named = self.exports().len();
                self.require(first && named == 1, || {
                    format!("init wrote {named} exports")
                });
            }
            Leaf::Run => {
                let one = given("export").then_some(export.as_str());
                self.delivered(one, &said);
                config_kept();
                self.ran = true;
            }
            Leaf::Apply => {
                let sealed = cmd.text.contains(&format!("{{{}}}", Slot::Plan.name()));
                self.delivered(sealed.then_some(export.as_str()), &said);
                config_kept();
                if !sealed {
                    self.scheduled(given("pool"), given("parallel_export_processes"));
                }
            }
            Leaf::Doctor | Leaf::Check => {
                reads_only();
                config_kept();
            }
            Leaf::Plan => {
                reads_only();
                match given("annotate_waves") {
                    true => self.annotated(),
                    false => config_kept(),
                }
                if given("output") {
                    self.sealed(&export);
                }
            }
            Leaf::StateShow => {
                reads_only();
                if let Some(cursor) = &cursor {
                    self.says(&said, &[export, cursor.clone()]);
                }
            }
            Leaf::StateFiles => {
                reads_only();
                self.says(&said, &self.delivered_files());
            }
            Leaf::Metrics | Leaf::Journal => {
                reads_only();
                self.says(&said, &[self.state().latest_run_id(&export)]);
            }
            Leaf::StateReset => {
                self.require(cursor.is_some(), || "no cursor to reset".to_string());
                self.require(self.cursor().is_none(), || {
                    format!("the cursor outlived the reset: {:?}", self.cursor())
                });
                self.kept_its_parts(parts.as_ref());
            }
            Leaf::StateAccept => {
                self.require(cursor.is_some() && self.cursor() == cursor, || {
                    format!("accept moved the cursor {cursor:?} to {:?}", self.cursor())
                });
                self.kept_its_parts(parts.as_ref());
            }
            Leaf::Cdc
            | Leaf::Load
            | Leaf::Compact
            | Leaf::StateResetChunks
            | Leaf::StateChunks
            | Leaf::StateProgression
            | Leaf::StateRuns
            | Leaf::StateFinishRun
            | Leaf::StateCopy
            | Leaf::StateVacuum
            | Leaf::StateLoads
            | Leaf::Completions
            | Leaf::Repair
            | Leaf::Validate
            | Leaf::Reconcile
            | Leaf::SchemaConfig
            | Leaf::SchemaCli
            | Leaf::SchemaErrors => {
                self.stop("no walk grades this command yet (ADR-0043 H15 PR 3)")
            }
        }
    }

    /// The parts DuckDB reads under each export must be the source's rows, once each, and the state must hold a finished run; with `only`, the other exports must hold nothing.
    fn delivered(&self, only: Option<&str>, said: &str) {
        let (key, value) = self.feed.delivered_as();
        let state = self.state();
        for (export, table) in self.exports().iter().zip(&self.tables) {
            let got = Warehouse::declared_pairs(&export.out, key, value, false);
            if only.is_some_and(|name| name != export.name) {
                self.require(got.is_empty(), || {
                    format!(
                        "{} was not asked for and holds {} rows",
                        export.name,
                        got.len()
                    )
                });
                continue;
            }
            let mut want = self.feed.rows(table);
            want.retain(|(id, _)| *id <= self.upto);
            self.require(!want.is_empty() && got == want, || {
                format!(
                    "{}: DuckDB reads {} rows, the source holds {}:\n got {got:?}\nwant {want:?}\n{said}",
                    export.name,
                    got.len(),
                    want.len()
                )
            });
            let runs = state.run_statuses(&export.name);
            self.require(
                !runs.is_empty() && runs.iter().all(|s| s == "success"),
                || format!("{}: the state holds the runs {runs:?}", export.name),
            );
        }
    }

    /// The names of the parts the walked export's manifests declare.
    fn delivered_files(&self) -> Vec<String> {
        let parts = declared_parquet_parts(&self.exports()[0].out);
        self.require(!parts.is_empty(), || {
            "no delivered part to name".to_string()
        });
        parts
            .iter()
            .filter_map(|p| p.file_name())
            .map(|n| n.to_string_lossy().into_owned())
            .collect()
    }

    /// The command must print each of `facts`, which the harness read without rivet.
    fn says(&self, said: &str, facts: &[String]) {
        for fact in facts {
            self.require(said.contains(fact.as_str()), || {
                format!("`{fact}` is not in what it printed:\n{said}")
            });
        }
    }

    /// Every export of the config on disk must carry a wave and a verdict on running beside others.
    fn annotated(&self) {
        let text = self.config_text();
        let cfg: serde_yaml_ng::Value = serde_yaml_ng::from_str(&text).expect("YAML");
        let exports = cfg["exports"].as_sequence().expect("exports");
        let all = exports.iter().all(|e| {
            e["wave"].as_i64().is_some_and(|w| w >= 1) && e["parallel_safe"].as_bool().is_some()
        });
        self.require(all && exports.len() == self.tables.len(), || {
            format!("not every export is annotated:\n{text}")
        });
    }

    /// The state must say that the exports ran the way the flags asked for.
    fn scheduled(&self, pool: bool, processes: bool) {
        let want = match (pool, processes) {
            (true, _) => "pool",
            (false, true) => "wave-parallel-processes",
            (false, false) => "wave-sequential",
        };
        let sql = "SELECT parallel_mode FROM run_aggregate WHERE config_path = $1 \
                   ORDER BY finished_at DESC LIMIT 1";
        let config = self.config.display().to_string();
        let ran = self.state().row(sql, &[&config]);
        let ran = ran.map(|r| r.get::<String>(0));
        self.require(ran.as_deref() == Some(want), || {
            format!("the exports ran as {ran:?}, not as {want}")
        });
    }

    /// The plan file must name the export and the config it was made from.
    fn sealed(&self, export: &str) {
        let text = std::fs::read_to_string(&self.plan).expect("the plan file");
        let plan: serde_json::Value = serde_json::from_str(&text).expect("a plan is JSON");
        let from = plan["config_path"].as_str().map(Path::new);
        self.require(
            plan["export_name"] == export && from == Some(self.config.as_path()),
            || format!("the plan is of {} from {from:?}", plan["export_name"]),
        );
    }

    /// A command that writes state only must leave every destination file as it was.
    fn kept_its_parts(&self, watch: Option<&Watch>) {
        let changed = watch.map(Watch::changed).unwrap_or_default();
        self.require(changed.is_empty(), || {
            format!("a state command changed the destination: {changed:#?}")
        });
    }

    /// Runs a command that must be refused with `code`, twice: the first refusal must not lift itself.
    fn refuses_twice(&self, cmd: &Cmd, code: &'static str, class: ExitClass) {
        for _ in 0..2 {
            assert_refused(&self.run(cmd), Refused::by_code(code, class.code()));
        }
    }

    /// Empties the destinations before a full pass, as a run over a finished prefix tells the operator to.
    fn clear_destinations(&self) {
        for export in self.exports() {
            std::fs::remove_dir_all(&export.out).expect("clear a destination");
        }
    }

    /// Brings about the condition of an unhappy path.
    fn inject(&mut self, code: &str) {
        match code {
            "RIVET_STATE_CURSOR_OWNER_MISMATCH" => {
                self.edit_rig(|rig| rig.restage("incremental", &["cursor_column: v"]));
            }
            _ => self.stop(&format!("no walk brings about {code} yet")),
        }
    }
}

/// The code a run answers an edited config with.
fn answer_to(edit: ConfigEdit) -> &'static str {
    match edit {
        ConfigEdit::QueryFilter => "RIVET_STATE_CURSOR_STREAM_MISMATCH",
    }
}

/// The journey `id` of the committed registry.
fn journey(id: &str) -> Journey {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(REGISTRY);
    let text = std::fs::read_to_string(&path).expect("the journey registry");
    let all = read(&text).expect("the journey registry reads");
    let found = all.into_iter().find(|j| j.id == id);
    found.expect("a generated cell names a journey")
}

/// One way through a journey with each step's flag set number `choice`, 0 being the plain command.
fn walk_once(name: &str, start: Start, steps: &[&Step], choice: usize, kind: SourceType) -> Walker {
    let mut walker = Walker::begin(start, kind);
    let mut edited = None;
    for (i, step) in steps.iter().enumerate() {
        walker.at = format!("{name} step {} on {}", i + 1, kind.key_name());
        if let Step::Edit(edit) = step {
            edited = Some(answer_to(*edit));
        }
        walker.step(step, choice, edited);
    }
    walker
}

/// One unhappy path: the step after a good one of its kind is refused, the registry's remedy leads out, the step delivers.
fn walk_out(journey: &Journey, start: Start, path: &Unhappy, kind: SourceType) {
    let code = match path.mutation {
        Mutation::Refuse(code) => code,
        Mutation::Kill => panic!("{}: no walk kills a step yet", journey.id),
    };
    let is_it = |s: &&Step| matches!(s, Step::Cli { cmd, .. } if cmd.parsed.leaf == path.step);
    let until = journey
        .steps
        .iter()
        .position(|s| is_it(&s))
        .expect("a step of the journey");
    let steps: Vec<&Step> = journey.steps.iter().take(until + 1).collect();
    let name = format!("{} into {code}", journey.id);
    let mut walker = walk_once(&name, start, &steps, 0, kind);
    let Some(Step::Cli { cmd, .. }) = steps.last() else {
        panic!("{name}: the step is a command")
    };
    walker.inject(code);
    walker.at = format!("{name} on {}", kind.key_name());
    walker.refuses_twice(cmd, code, ExitClass::Refusal);
    let remedy = path
        .remedy
        .as_ref()
        .expect("a walked refusal names its remedy");
    walker.succeeds(remedy);
    walker.clear_destinations();
    walker.succeeds(cmd);
}

/// Walks every way through journey `id` on `kind`, each optional flag set on a source and a state of its own.
fn walk(id: &str, kind: SourceType) {
    let _driven = Driven::stack(kind);
    let journey = journey(id);
    let start = journey.start().expect("a generated cell has a walk");
    for (name, steps) in journey.walks() {
        let sets = steps.iter().map(|s| match s {
            Step::Cli { with, .. } => with.len(),
            Step::Source(_) | Step::Edit(_) => 0,
        });
        for choice in 0..=sets.max().unwrap_or(0) {
            walk_once(&name, start, &steps, choice, kind);
        }
    }
    for path in &journey.unhappy {
        walk_out(&journey, start, path, kind);
    }
}

// @generated begin: RIVET_JOURNEY_CELLS_WRITE=1 cargo test --test offline_suite journey_registry

#[test]
#[ignore = "live: requires docker compose stand"]
fn j01_quickstart_postgres() {
    walk("j01_quickstart", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j01_quickstart_mysql() {
    walk("j01_quickstart", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j01_quickstart_mssql() {
    walk("j01_quickstart", SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j01_quickstart_oracle() {
    walk("j01_quickstart", SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j01_quickstart_mongo() {
    walk("j01_quickstart", SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j02_readiness_postgres() {
    walk("j02_readiness", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j02_readiness_mysql() {
    walk("j02_readiness", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j02_readiness_mssql() {
    walk("j02_readiness", SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j02_readiness_oracle() {
    walk("j02_readiness", SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j02_readiness_mongo() {
    walk("j02_readiness", SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j03_observe_postgres() {
    walk("j03_observe", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j03_observe_mysql() {
    walk("j03_observe", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j03_observe_mssql() {
    walk("j03_observe", SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j03_observe_oracle() {
    walk("j03_observe", SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j03_observe_mongo() {
    walk("j03_observe", SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j04_incremental_postgres() {
    walk("j04_incremental", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j04_incremental_mysql() {
    walk("j04_incremental", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j04_incremental_mssql() {
    walk("j04_incremental", SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j04_incremental_oracle() {
    walk("j04_incremental", SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j05_plan_apply_postgres() {
    walk("j05_plan_apply", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j05_plan_apply_mysql() {
    walk("j05_plan_apply", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j05_plan_apply_mssql() {
    walk("j05_plan_apply", SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j05_plan_apply_oracle() {
    walk("j05_plan_apply", SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j05_plan_apply_mongo() {
    walk("j05_plan_apply", SourceType::Mongo)
}

// @generated end
