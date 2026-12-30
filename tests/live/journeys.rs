//! The happy walks of the operator journeys (ADR-0043 H15): each command of docs/operator-journeys.yaml
//! run as its page writes it, in its order, with the built binary. After every step a second client
//! grades what the step did: DuckDB reads the delivered parts, ClickHouse its own tables and the
//! engine's own client the source, the state is read through `StateDb`, and a command that only
//! reports must leave destination and state as they were. One body, `walk(id, kind)`; its cells are
//! generated from the registry.

use std::cell::RefCell;
use std::os::unix::process::ExitStatusExt as _;
use std::path::{Path, PathBuf};
use std::process::Output;

use rivet::cli_for_tests::Leaf;
use rivet::config::{ExportMode, SourceType};
use rivet::error::ExitClass;

use crate::common::need::needs;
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
/// The columns of a walked SQL table.
const COLUMNS: [&str; 4] = ["id", "v", "name", "seen"];
/// The one refusal an unhappy path is walked into yet; the others wait for ADR-0043 H15 PR 4.
const OWNER_MISMATCH: &str = "RIVET_STATE_CURSOR_OWNER_MISMATCH";
/// What `update_rows` does to a stream's table, in its order: the key and the operation.
const CHURN: [(i64, &str); 3] = [(FIRST + 1, "insert"), (3, "update"), (4, "delete")];

/// The source of a walk: its tables, written and read by the engine's own client.
struct Feed {
    kind: SourceType,
    url: String,
    mongo: Option<MongoTest>,
    /// The captured table of a walk over a stream source, in place of a batch table.
    stream: Option<RefCell<CdcScenario>>,
    guards: Vec<Box<dyn std::any::Any>>,
}

/// When row `id` was seen, to the microsecond: a timestamp without zone.
fn seen(id: i64) -> String {
    let (h, m, s) = (id / 3600, id / 60 % 60, id % 60);
    format!("2026-03-01 {h:02}:{m:02}:{s:02}.123456")
}

impl Feed {
    /// The stream stand of `kind`, with one captured table holding the keys `1..=FIRST`.
    fn captured(kind: SourceType) -> Feed {
        let stream = CdcScenario::seeded(kind, "journey", FIRST, &|rig, _| rig);
        stream.settle();
        Feed {
            kind,
            url: stream.rig.cdc_source_url().to_string(),
            mongo: None,
            stream: Some(RefCell::new(stream)),
            guards: Vec::new(),
        }
    }

    /// The batch stand of `kind`, with no table yet.
    fn open(kind: SourceType) -> Feed {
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
            stream: None,
            guards: Vec::new(),
        }
    }

    /// A fresh table holding the keys `1..=rows`.
    fn table(&mut self, rows: i64) -> String {
        let name = match LiveSource::of(self.kind) {
            LiveSource::Sql(e) => {
                let (int, ts) = (e.range_int(), e.timestamp());
                let [id, v, name, seen] = COLUMNS.map(|c| e.col(c));
                let columns = format!(
                    "{id} {int} PRIMARY KEY, {v} {int} NOT NULL, {name} VARCHAR(40), {seen} {ts}"
                );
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
                let columns = COLUMNS.map(|c| e.col(c)).join(", ");
                e.insert_rows(table, &columns, ids, |i| {
                    let seen = e.timestamp_literal(&seen(i));
                    format!("({i}, {}, 'n{i}', {seen})", i * 10)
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
        if let Some(stream) = &self.stream {
            return stream.borrow_mut().id_v_pairs();
        }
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

    /// The key and the integer value of a row the way ClickHouse reads them in a loaded table.
    fn loaded_as(&self) -> (&'static str, &'static str) {
        match LiveSource::of(self.kind) {
            LiveSource::Sql(_) => match &self.stream {
                Some(stream) => (stream.borrow().pk(), stream.borrow().value()),
                None => ("id", "v"),
            },
            LiveSource::Mongo => (
                "_id",
                "toInt64(replaceAll(JSONExtractRaw(document, 'v'), '\"', ''))",
            ),
        }
    }

    /// The columns a report must name.
    fn columns(&self) -> Vec<String> {
        match LiveSource::of(self.kind) {
            LiveSource::Sql(_) => COLUMNS.map(String::from).to_vec(),
            LiveSource::Mongo => ["_id", "document"].map(String::from).to_vec(),
        }
    }

    /// Changes the captured table by [`CHURN`] and waits until the stream can read it.
    fn churn(&self) {
        let stream = self.stream.as_ref().expect("a walk over a stream source");
        let mut stream = stream.borrow_mut();
        for (id, op) in CHURN {
            match op {
                "insert" => stream.insert(id),
                "update" => stream.update(id),
                _ => stream.delete(id),
            }
        }
        stream.settle();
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
    table: Option<String>,
    destination: rivet::config::DestinationConfig,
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
    /// The warehouse `rivet load` writes, in a walk that has one.
    warehouse: Option<Warehouse>,
    /// The state URL of a walk that names its own state; empty is SQLite beside the config.
    state_url: Option<String>,
    /// The database `state copy` fills.
    copied: Option<ScratchStateDb>,
    /// Rows the source changed since the last load.
    unloaded: i64,
    /// Where in the registry the walk is, for its failures.
    at: String,
}

impl Walker {
    /// The stand, the tables and the config a journey starts from.
    fn begin(start: Start, kind: SourceType) -> Walker {
        let (mut feed, warehouse, copied) = match start {
            Start::Init | Start::Full | Start::Incremental | Start::Several | Start::Chunked => {
                need::needs_source::<()>(kind);
                (Feed::open(kind), None, None)
            }
            Start::LocalState => {
                need::needs_source::<need::PostgresState>(kind);
                let copied = ScratchStateDb::new("journey");
                (Feed::open(kind), None, Some(copied))
            }
            Start::Warehouse => {
                WarehouseKind::ClickHouse.needs_source::<()>(kind);
                (Feed::open(kind), clickhouse(), None)
            }
            Start::InitStream => {
                WarehouseKind::ClickHouse.needs_stream::<()>(kind);
                (Feed::captured(kind), clickhouse(), None)
            }
            Start::Stream if kind == SourceType::Postgres => {
                let in_turn = need::needs::<need::InTurn<need::PostgresCdc>>();
                let mut feed = Feed::captured(kind);
                feed.guards
                    .push(Box::new(crate::common::Slot::the_default(&in_turn)));
                (feed, None, None)
            }
            Start::Stream => {
                need::needs_stream::<()>(kind);
                (Feed::captured(kind), None, None)
            }
            Start::Nothing => panic!("a walk of the binary alone has no source"),
        };
        let captured = feed.stream.as_ref().map(|s| s.borrow().table.clone());
        let first = captured.unwrap_or_else(|| {
            feed.table(if start == Start::Several {
                LARGE
            } else {
                FIRST
            })
        });
        let mut tables = vec![first.clone()];
        let mut upto = i64::MAX;
        let host = match start {
            Start::Init | Start::InitStream | Start::Stream | Start::Nothing => {
                Host::Generated(tempfile::tempdir().expect("the walk's directory"))
            }
            Start::Full => Host::Rendered(Box::new(feed.rig(&first))),
            Start::Warehouse => {
                let warehouse = warehouse.as_ref().expect("a warehouse");
                let rig = warehouse.shape(feed.rig(&first), feed.loaded_as().0);
                Host::Rendered(Box::new(rig))
            }
            Start::Chunked => {
                let lines = [
                    "chunk_column: id",
                    "chunk_size: 5",
                    "chunk_checkpoint: true",
                ];
                Host::Rendered(Box::new(feed.rig(&first).restage("chunked", &lines)))
            }
            Start::Incremental | Start::LocalState => {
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
            warehouse,
            state_url: copied.is_some().then(String::new),
            copied,
            unloaded: FIRST,
            at: String::new(),
        }
    }

    /// The environment every command of the walk runs with.
    fn envs(&self) -> Vec<(&str, &str)> {
        let state = self.state_url.as_deref().map(|u| ("RIVET_STATE_URL", u));
        let warehouse = self.warehouse.iter().flat_map(|w| w.load_envs());
        let mut envs = vec![(URL_VAR, self.feed.url.as_str())];
        envs.extend(state);
        envs.extend(warehouse);
        envs
    }

    /// A file of this walk's own, beside its config.
    fn beside(&self, name: &str) -> PathBuf {
        self.config.with_file_name(name)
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
            Slot::Table => match &self.feed.stream {
                Some(stream) => stream.borrow().rig.cdc_table().to_string(),
                None => self.tables[0].clone(),
            },
            Slot::SourceEnv => URL_VAR.to_string(),
            Slot::StateUrl => match &self.copied {
                Some(copied) => copied.url(),
                None => self.stop("a walk without a second state"),
            },
            Slot::RunId => {
                let running = self.state().running_run_ids(&self.slot(Slot::Export));
                let id = running.into_iter().next();
                id.unwrap_or_else(|| self.stop("the state holds no running run"))
            }
            Slot::Checkpoint => self.beside("stream.ckpt").display().to_string(),
            Slot::CaptureInstance => format!("dbo_{}", self.tables[0]),
            Slot::Server => CLICKHOUSE_HTTP_URL.get().to_string(),
            Slot::Out => self.beside("asked-for").display().to_string(),
        }
    }

    /// The exports a whole-config run takes from the config on disk: a batch export beside a stream is only the recipe of its baseline.
    fn exports(&self) -> Vec<Export> {
        let text = self.config_text();
        let cfg = rivet::config::Config::from_yaml(&text)
            .unwrap_or_else(|e| self.stop(&format!("the config does not load: {e:#}\n{text}")));
        let recipes = cfg.exports.iter().any(|e| e.mode == ExportMode::Cdc);
        cfg.exports
            .into_iter()
            .filter(|e| !recipes || e.mode == ExportMode::Cdc)
            .map(|e| Export {
                name: e.name,
                table: e.table,
                destination: e.destination,
            })
            .collect()
    }

    /// The local directory of an export's destination, anchored at the config's.
    fn out(&self, export: &Export) -> PathBuf {
        let dir = self.config.parent().expect("a config is in a directory");
        let path = export.destination.path.as_deref();
        dir.join(path.unwrap_or_else(|| self.stop(&format!("{} is not local", export.name))))
    }

    /// The pairs the parts declared at an export's destination hold, read by DuckDB; staged parts are pulled first.
    fn parts(&self, export: &Export) -> Vec<(i64, i64)> {
        let (key, value) = self.feed.delivered_as();
        let to = &export.destination;
        let Some(bucket) = &to.bucket else {
            return Warehouse::declared_pairs(&self.out(export), key, value, false);
        };
        let (endpoint, prefix) = (to.endpoint.as_deref(), to.prefix.as_deref());
        let pulled = tempfile::tempdir().expect("a directory for the staged parts");
        let (endpoint, prefix) = (endpoint.expect("an endpoint"), prefix.expect("a prefix"));
        gcs_pull_prefix(endpoint, bucket, prefix, None, pulled.path());
        Warehouse::declared_pairs(pulled.path(), key, value, false)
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
    fn step(&mut self, step: &Step, choice: usize, edited: Option<ConfigEdit>) {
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
                        let code = answer_to(cmd.parsed.leaf, edited).unwrap_or_else(|| {
                            self.stop(
                                "the registry expects a refusal and no edit before it says which",
                            )
                        });
                        self.refuses_twice(cmd, code, *class);
                    }
                    Exit::Killed => self.killed(cmd),
                }
            }
        }
    }

    /// Changes the source as the step says.
    fn change_source(&mut self, change: SourceChange) {
        match change {
            SourceChange::AppendDelta => {
                for table in &self.tables {
                    let held = i64::try_from(self.feed.rows(table).len()).expect("a row count");
                    self.feed.add(table, held + 1..=LAST);
                }
            }
            SourceChange::UpdateRows => {
                self.feed.churn();
                self.unloaded = i64::try_from(CHURN.len()).expect("a row count");
            }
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
            ConfigEdit::Warehouse => {
                let Some(warehouse) = &self.warehouse else {
                    self.stop("a walk without a warehouse")
                };
                let text = warehouse.shape_config(&self.config_text(), self.feed.loaded_as().0);
                let mut config: serde_yaml_ng::Value =
                    serde_yaml_ng::from_str(&text).expect("YAML");
                for export in config["exports"].as_sequence_mut().expect("exports") {
                    if export["cdc"]["slot"].is_string() {
                        let slot = unique_name("journey_slot");
                        export["cdc"]["slot"] = slot.as_str().into();
                        self.feed
                            .guards
                            .push(Box::new(crate::common::Slot::new(slot)));
                    }
                }
                let text = serde_yaml_ng::to_string(&config).expect("a config renders");
                std::fs::write(&self.config, text).expect("edit the config");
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

    /// Runs the command and kills it once one part is committed and the next one staged.
    fn killed(&self, cmd: &Cmd) {
        let argv = filled(&cmd.text, |slot| self.slot(slot)).unwrap_or_else(|e| self.stop(&e));
        let extra: Vec<&str> = argv.iter().skip(3).map(String::as_str).collect();
        let Host::Rendered(rig) = &self.host else {
            self.stop("no walk kills a run of a generated config")
        };
        self.require(argv[..2] == ["run", "--config"], || {
            format!("no walk kills `rivet {}`", cmd.text)
        });
        let left = rig.stopped(Parked::APartCommitted, Stop::Kill, &extra, &self.envs());
        self.require(left.exit.is_none() && left.running == 1, || {
            format!("the kill left {left:?}")
        });
    }

    /// Runs a command that must exit 0 and grades it by what its leaf promises; on ClickHouse, which collapses the change log by itself, `compact` has nothing to do, and a `repair` without a report reconciles first, which moves the verified boundary.
    fn succeeds(&mut self, cmd: &Cmd) {
        if cmd.parsed.leaf == Leaf::Cdc {
            return self.follows(cmd);
        }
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
                if given("type_report") {
                    self.reports(&said);
                }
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
            Leaf::Load => self.loaded(&said),
            Leaf::Compact => {
                reads_only();
                self.landed();
            }
            Leaf::StateLoads => {
                reads_only();
                let loads = ledger_loads(&self.config, &self.target());
                let mut facts = vec![self.target()];
                facts.extend(loads.into_iter().map(|(status, _)| status));
                self.says(&said, &facts);
            }
            Leaf::Validate => {
                reads_only();
                self.says(&said, &["PASSED".to_string(), export]);
            }
            Leaf::StateChunks => {
                reads_only();
                let state = self.state();
                let run = state.chunk_run_id(&export).expect("a chunk run");
                self.says(&said, &[run]);
                self.says(&said, &self.delivered_files());
            }
            Leaf::StateProgression => {
                reads_only();
                self.says(
                    &said,
                    &[
                        export,
                        format!("chunk #{}", self.delivered_files().len() - 1),
                    ],
                );
            }
            Leaf::StateRuns => {
                reads_only();
                self.says(&said, &[self.slot(Slot::RunId)]);
            }
            Leaf::StateFinishRun => {
                let running = self.state().running_run_ids(&export);
                self.require(running.is_empty(), || format!("still running: {running:?}"));
                self.kept_its_parts(parts.as_ref());
            }
            Leaf::StateResetChunks => {
                let left = self.state().chunk_run_id(&export);
                self.require(left.is_none(), || {
                    format!("the checkpoint of {left:?} is left")
                });
                self.kept_its_parts(parts.as_ref());
            }
            Leaf::Reconcile => {
                self.kept_its_parts(parts.as_ref());
                if given("output") {
                    self.reconciled();
                }
                self.verified();
            }
            Leaf::Repair => {
                match given("report") {
                    true => reads_only(),
                    false => self.kept_its_parts(parts.as_ref()),
                }
                self.says(&said, &["nothing to repair".to_string()]);
            }
            Leaf::StateMoveSlot => self.kept_its_parts(parts.as_ref()),
            Leaf::StateMoveTarget => {
                self.kept_its_parts(parts.as_ref());
                self.says(&said, &["its loads are now recorded for".to_string()]);
            }
            Leaf::StateVacuum => reads_only(),
            Leaf::StateCopy => {
                reads_only();
                self.reads_the_copy();
            }
            Leaf::Cdc
            | Leaf::Completions
            | Leaf::SchemaConfig
            | Leaf::SchemaCli
            | Leaf::SchemaErrors => self.stop("this command has a walk of its own"),
        }
    }

    /// The parts DuckDB reads under each export must be the source's rows, once each, and the state must hold a finished run; with `only`, the other exports must hold nothing. What a stream staged is graded by the load after it.
    fn delivered(&self, only: Option<&str>, said: &str) {
        let state = self.state();
        for (export, table) in self.exports().iter().zip(&self.tables) {
            let runs = state.run_statuses(&export.name);
            let asked = only.is_none_or(|name| name == export.name);
            self.require(!asked || finished(&runs), || {
                format!("{}: the state holds the runs {runs:?}", export.name)
            });
            if self.feed.stream.is_some() {
                continue;
            }
            let got = self.parts(export);
            if !asked {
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
        }
    }

    /// The name `rivet load` gives the walked export's table: the source's, its schema joined by `_`.
    fn target(&self) -> String {
        let table = self.exports().swap_remove(0).table;
        let table = table.unwrap_or_else(|| self.stop("the export names no table"));
        table.replace('.', "_")
    }

    /// The load ledger must end in the rows the source changed, and ClickHouse must hold the source.
    fn loaded(&mut self, said: &str) {
        let loads = ledger_loads(&self.config, &self.target());
        let want = ("success".to_string(), self.unloaded);
        self.require(loads.last() == Some(&want), || {
            format!("the load ledger holds {loads:?}, not {want:?} last:\n{said}")
        });
        self.unloaded = 0;
        self.landed();
    }

    /// What ClickHouse's own client reads must be the source's rows, once each, timestamps to the microsecond.
    fn landed(&self) {
        let Some(warehouse) = &self.warehouse else {
            self.stop("a walk without a warehouse")
        };
        let ((key, value), table) = (self.feed.loaded_as(), &self.target());
        let stream = self.feed.stream.is_some();
        let got = warehouse.loaded_pairs(table, key, value, stream);
        let want = self.feed.rows(&self.tables[0]);
        self.require(!want.is_empty() && got == want, || {
            format!("ClickHouse reads {got:?}, the source holds {want:?}")
        });
        if self.feed.columns().iter().any(|c| c == "seen") && !stream {
            let got = warehouse.texts(table, key, "toString(seen)");
            let want: Vec<_> = want.iter().map(|(id, _)| (*id, Some(seen(*id)))).collect();
            self.require(got == want, || {
                format!("ClickHouse reads the timestamps {got:?}, written were {want:?}")
            });
        }
    }

    /// The reconcile report must count the source's rows and find every range matching.
    fn reconciled(&self) {
        let text = std::fs::read_to_string(self.beside("asked-for")).expect("the report");
        let report: serde_json::Value = serde_json::from_str(&text).expect("a report is JSON");
        let summary = &report["summary"];
        let rows = self.feed.rows(&self.tables[0]).len();
        let ranges = self.delivered_files().len();
        self.require(
            summary["total_source_rows"] == rows
                && summary["total_exported_rows"] == rows
                && summary["matches"] == ranges,
            || format!("{rows} rows in {ranges} ranges, and the report says {summary}"),
        );
    }

    /// The state must record every delivered range as verified.
    fn verified(&self) {
        let sql = "SELECT COALESCE(last_verified_chunk_index, -1) FROM export_progression WHERE export_name = $1";
        let last = self.state().row(sql, &[&self.slot(Slot::Export)]);
        let last = last.map(|r| r.get::<i64>(0));
        let ranges = i64::try_from(self.delivered_files().len()).expect("a count");
        self.require(last == Some(ranges - 1), || {
            format!("{ranges} ranges, verified up to {last:?}")
        });
    }

    /// The copied state must hold every table of the walk's own with as many rows, and is the walk's state from here on.
    fn reads_the_copy(&mut self) {
        let from = self.state();
        self.state_url = Some(self.slot(Slot::StateUrl));
        let to = self.state();
        let tables = from.rows(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT IN ('sqlite_sequence', 'schema_version')",
            &[],
        );
        let mut held = 0;
        for table in tables.iter().map(|r| r.get::<String>(0)) {
            let count = format!("SELECT COUNT(*) FROM {table}");
            let [a, b] = [&from, &to].map(|s| s.row(&count, &[]).map(|r| r.get::<i64>(0)));
            held += a.unwrap_or(0);
            self.require(a == b, || {
                format!("{table}: {a:?} rows were copied as {b:?}")
            });
        }
        self.require(held > 0, || "an empty state was copied".to_string());
    }

    /// Runs one `rivet cdc` that opens the stream, changes the table and runs it again: each must hand over what its engine reads from there, in commit order.
    fn follows(&mut self, cmd: &Cmd) {
        let given = |flag: &str| cmd.parsed.args.contains(flag);
        let mut held: Vec<(i64, String)> = (1..=FIRST).map(|i| (i, "insert".into())).collect();
        let churned = CHURN.map(|(id, op)| (id, op.to_string()));
        let (opened, again) = match Reads::of(self.feed.kind, &given) {
            Reads::Refused(code, class) => return self.refuses_twice(cmd, code, class),
            Reads::OfAnotherEngine => return,
            Reads::UntilStopped => return self.streams(cmd),
            Reads::FromNow => (Vec::new(), Vec::new()),
            Reads::FromItsPlace => (Vec::new(), churned.to_vec()),
            Reads::FromTheStart => {
                let opened = held.clone();
                held.extend(churned);
                (opened, held)
            }
        };
        self.hands_over(cmd, &opened);
        self.feed.churn();
        self.hands_over(cmd, &again);
    }

    /// Runs a bounded `rivet cdc`, which must exit 0 with exactly the changes `want` printed, or written where it was told to.
    fn hands_over(&self, cmd: &Cmd, want: &[(i64, String)]) {
        let out = self.run(cmd);
        let said = String::from_utf8_lossy(&out.stdout);
        let mut got = changes(&said);
        if cmd.parsed.args.contains("output") {
            self.require(got.is_empty(), || {
                format!("printed beside its files: {got:?}")
            });
            got = self.changes_in(&self.beside("asked-for"));
        }
        self.require(out.status.code() == Some(0) && got == want, || {
            format!(
                "exit {:?}, handed over {got:?}, not {want:?}:\n{}",
                out.status.code(),
                String::from_utf8_lossy(&out.stderr)
            )
        });
    }

    /// The `(key, operation)` of each change in the declared parts under `dir`, whose keys DuckDB must read the same.
    fn changes_in(&self, dir: &Path) -> Vec<(i64, String)> {
        let changes: Vec<(i64, String)> = match LiveSource::of(self.feed.kind) {
            LiveSource::Sql(_) => {
                let read = read_cdc_changes(dir).into_iter();
                read.map(|c| (c.id, c.op)).collect()
            }
            LiveSource::Mongo => {
                let read = read_mongo_cdc_changes(dir).into_iter();
                read.map(|c| (c.id.parse().expect("an integer key"), c.op))
                    .collect()
            }
        };
        let key = self.feed.delivered_as().0;
        let mut keys: Vec<(i64, i64)> = changes.iter().map(|(id, _)| (*id, *id)).collect();
        keys.sort_unstable();
        let duckdb = Warehouse::declared_pairs(dir, key, key, false);
        self.require(duckdb == keys, || {
            format!("DuckDB reads the keys {duckdb:?}, the parts hold {keys:?}")
        });
        changes
    }

    /// Runs a `rivet cdc` that stays up beside the source: once it printed a first change it must print every later one, and end by the interrupt.
    fn streams(&self, cmd: &Cmd) {
        let argv = filled(&cmd.text, |slot| self.slot(slot)).unwrap_or_else(|e| self.stop(&e));
        let [printed, said] = ["printed", "said"].map(|name| self.beside(name));
        let file = |path: &Path| std::fs::File::create(path).expect("a file for the stream");
        let mut child = rivet_command(&argv, &self.envs())
            .stdout(file(&printed))
            .stderr(file(&said))
            .spawn()
            .expect("spawn rivet");
        let read = || changes(&std::fs::read_to_string(&printed).unwrap_or_default());
        let stream = self.feed.stream.as_ref().expect("a stream source");
        let mut made = Vec::new();
        let by = std::time::Instant::now() + std::time::Duration::from_secs(60);
        while read().is_empty() && std::time::Instant::now() < by {
            let id = 1000 + i64::try_from(made.len()).expect("a count");
            stream.borrow_mut().insert(id);
            made.push((id, "insert".to_string()));
            std::thread::sleep(std::time::Duration::from_millis(500));
        }
        self.feed.churn();
        made.extend(CHURN.map(|(id, op)| (id, op.to_string())));
        while read().last() != made.last() && std::time::Instant::now() < by {
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        let up = child.try_wait().expect("try_wait").is_none();
        let interrupt = rustix::process::Signal::INT;
        signal::signal_pid(child.id(), interrupt).expect("interrupt the stream");
        let status = child.wait().expect("reap the stream");
        let got = read();
        self.require(
            up && status.signal() == Some(interrupt.as_raw())
                && got.len() > CHURN.len()
                && made.ends_with(&got),
            || {
                format!(
                    "was up: {up}, ended {status}, printed {got:?} of {made:?}:\n{}",
                    std::fs::read_to_string(&said).unwrap_or_default()
                )
            },
        );
    }

    /// The names of the parts the walked export's manifests declare.
    fn delivered_files(&self) -> Vec<String> {
        let parts = declared_parquet_parts(&self.out(&self.exports()[0]));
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

    /// Every column of the source must open a line of the printed report.
    fn reports(&self, said: &str) {
        let named: Vec<&str> = said
            .lines()
            .filter_map(|line| line.split_whitespace().next())
            .collect();
        for column in self.feed.columns() {
            self.require(named.contains(&column.as_str()), || {
                format!("no line of the report is about `{column}`:\n{said}")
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
        let config = std::fs::canonicalize(&self.config).expect("the config file");
        self.require(
            plan["export_name"] == export && from == Some(config.as_path()),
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
            std::fs::remove_dir_all(self.out(&export)).expect("clear a destination");
        }
    }

    /// Brings about the condition of an unhappy path.
    fn inject(&mut self, code: &str) {
        match code {
            OWNER_MISMATCH => {
                self.edit_rig(|rig| rig.restage("incremental", &["cursor_column: v"]));
            }
            _ => self.stop(&format!("no walk brings about {code} yet")),
        }
    }
}

/// Whether the last of an export's runs succeeded and none before it is still open or failed; one that was killed is `interrupted`.
fn finished(runs: &[String]) -> bool {
    let closed = |s: &String| s == "success" || s == "interrupted";
    runs.last().is_some_and(|s| s == "success") && runs.iter().all(closed)
}

/// The code a command that must be refused answers with, `edited` being the last change to its config.
fn answer_to(leaf: Leaf, edited: Option<ConfigEdit>) -> Option<&'static str> {
    match (leaf, edited) {
        (Leaf::Plan, Some(ConfigEdit::Warehouse)) => Some("RIVET_PLAN_NOTHING_TO_PLAN"),
        (Leaf::Run, Some(ConfigEdit::QueryFilter)) => Some("RIVET_STATE_CURSOR_STREAM_MISMATCH"),
        _ => None,
    }
}

/// Where a direct `rivet cdc` starts to read, by the engine and the flags it is given (docs/reference/cdc.md).
enum Reads {
    /// The flag is SQL Server's own.
    OfAnotherEngine,
    /// The flags do not fit the engine.
    Refused(&'static str, ExitClass),
    /// The log's end at open: nothing keeps a position between two runs.
    FromNow,
    /// Where the last run stopped: a checkpoint file, or PostgreSQL's slot.
    FromItsPlace,
    /// All the log the capture instance retains, on every run.
    FromTheStart,
    /// The log's end at open, and on until it is stopped.
    UntilStopped,
}

impl Reads {
    /// What `rivet cdc` with the flags `given` does on `kind`.
    fn of(kind: SourceType, given: &dyn Fn(&str) -> bool) -> Reads {
        let misset = Reads::Refused("RIVET_CONFIG_MODE_SETTING_INVALID", ExitClass::Generic);
        let (kept, instance) = (given("checkpoint"), given("capture_instance"));
        match kind {
            SourceType::Mssql if instance => Reads::FromTheStart,
            SourceType::Mssql => misset,
            _ if instance => Reads::OfAnotherEngine,
            SourceType::Postgres => Reads::FromItsPlace,
            SourceType::Oracle if given("stream") => Reads::Refused(
                "RIVET_CONFIG_CDC_CONTINUOUS_UNSUPPORTED",
                ExitClass::Generic,
            ),
            SourceType::Oracle if kept => Reads::FromItsPlace,
            SourceType::Oracle => misset,
            SourceType::Mysql | SourceType::Mongo if given("stream") => Reads::UntilStopped,
            SourceType::Mysql | SourceType::Mongo if kept => Reads::FromItsPlace,
            SourceType::Mysql | SourceType::Mongo => Reads::FromNow,
        }
    }
}

/// The `(key, operation)` of each change line in what `rivet cdc` printed.
fn changes(said: &str) -> Vec<(i64, String)> {
    said.lines()
        .filter(|l| l.starts_with('{'))
        .map(|l| {
            let change: serde_json::Value = serde_json::from_str(l).expect("a change is JSON");
            let row = ["after", "before"].map(|image| &change[image][0]);
            let key = row.into_iter().find(|key| !key.is_null()).expect("a key");
            let key = key.to_string().trim_matches('"').parse();
            let op = change["op"].as_str().expect("an operation");
            (key.expect("an integer key"), op.to_string())
        })
        .collect()
}

/// The warehouse of a walk that loads: ClickHouse, the one the stand runs without a credential.
fn clickhouse() -> Option<Warehouse> {
    Warehouse::of(WarehouseKind::ClickHouse, "journey")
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
            edited = Some(*edit);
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
    let walked = |p: &&Unhappy| p.mutation == Mutation::Refuse(OWNER_MISMATCH);
    for path in journey.unhappy.iter().filter(walked) {
        walk_out(&journey, start, path, kind);
    }
}

/// Runs every command of a journey that reads neither a config nor a source, in an empty directory it must leave empty.
fn walk_the_binary(id: &str) {
    needs::<()>();
    let dir = tempfile::tempdir().expect("an empty directory");
    for cmd in journey(id).commands() {
        let argv: Vec<&str> = cmd.text.split(' ').collect();
        let out = run_rivet_in_dir(dir.path(), &argv, &[]);
        let said = String::from_utf8(out.stdout).expect("text");
        let at = format!("{id} at `rivet {}`", cmd.text);
        assert!(out.status.success(), "{at}: exit {:?}", out.status.code());
        let leaf = cmd.parsed.leaf;
        if leaf == Leaf::Completions {
            completes_every_command(&said, &at);
        } else if leaf == Leaf::SchemaConfig {
            let committed = include_str!("../../schemas/rivet.schema.json");
            let [said, committed] = [&said, committed]
                .map(|t| serde_json::from_str::<serde_json::Value>(t).expect("a schema is JSON"));
            assert!(said == committed, "{at}: not schemas/rivet.schema.json");
        } else if leaf == Leaf::SchemaCli {
            for leaf in Leaf::ALL {
                let heading = format!("## `rivet {}`", leaf.path());
                assert!(said.contains(&heading), "{at}: no `{heading}`");
            }
        } else if leaf == Leaf::SchemaErrors {
            for code in rivet::error::codes::ALL {
                assert!(said.contains(code.id), "{at}: no {}", code.id);
            }
        } else {
            panic!("{at}: no walk grades {leaf:?} without a config");
        }
        let left = files_under(dir.path());
        assert!(left.is_empty(), "{at} wrote {left:?}");
    }
}

/// Bash itself, with `script` sourced, must complete every command of the binary word by word.
fn completes_every_command(script: &str, at: &str) {
    let dir = tempfile::tempdir().expect("a directory for the script");
    let file = dir.path().join("rivet.bash");
    std::fs::write(&file, script).expect("write the script");
    for leaf in Leaf::ALL {
        let path = leaf.path();
        let (before, last) = path.rsplit_once(' ').unwrap_or(("", path));
        let ask = format!(
            ". '{}'; COMP_WORDS=(rivet {before} ''); COMP_CWORD=$((${{#COMP_WORDS[@]}} - 1)); \
             _rivet rivet '' '{before}'; printf '%s\\n' \"${{COMPREPLY[@]}}\"",
            file.display()
        );
        let bash = std::process::Command::new("bash")
            .args(["-c", &ask])
            .output();
        let bash = bash.expect("spawn bash");
        let offered = String::from_utf8_lossy(&bash.stdout);
        assert!(
            offered.lines().any(|word| word == last),
            "{at}: bash completes `rivet {before}` to {offered}, not to `{last}`:\n{}",
            String::from_utf8_lossy(&bash.stderr)
        );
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

#[test]
#[ignore = "live: requires docker compose stand"]
fn j06_warehouse_batch_postgres() {
    walk("j06_warehouse_batch", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j06_warehouse_batch_mysql() {
    walk("j06_warehouse_batch", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j06_warehouse_batch_mssql() {
    walk("j06_warehouse_batch", SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j06_warehouse_batch_oracle() {
    walk("j06_warehouse_batch", SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j06_warehouse_batch_mongo() {
    walk("j06_warehouse_batch", SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j07_cdc_cycle_postgres() {
    walk("j07_cdc_cycle", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j07_cdc_cycle_mysql() {
    walk("j07_cdc_cycle", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j07_cdc_cycle_mssql() {
    walk("j07_cdc_cycle", SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j07_cdc_cycle_oracle() {
    walk("j07_cdc_cycle", SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j07_cdc_cycle_mongo() {
    walk("j07_cdc_cycle", SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j08_cdc_direct_postgres() {
    walk("j08_cdc_direct", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j08_cdc_direct_mysql() {
    walk("j08_cdc_direct", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j08_cdc_direct_mssql() {
    walk("j08_cdc_direct", SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j08_cdc_direct_oracle() {
    walk("j08_cdc_direct", SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j08_cdc_direct_mongo() {
    walk("j08_cdc_direct", SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j09_interrupted_run_postgres() {
    walk("j09_interrupted_run", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j09_interrupted_run_mysql() {
    walk("j09_interrupted_run", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j09_interrupted_run_mssql() {
    walk("j09_interrupted_run", SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j09_interrupted_run_oracle() {
    walk("j09_interrupted_run", SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j10_verify_with_duckdb_postgres() {
    walk("j10_verify_with_duckdb", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j10_verify_with_duckdb_mysql() {
    walk("j10_verify_with_duckdb", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j10_verify_with_duckdb_mssql() {
    walk("j10_verify_with_duckdb", SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j10_verify_with_duckdb_oracle() {
    walk("j10_verify_with_duckdb", SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j10_verify_with_duckdb_mongo() {
    walk("j10_verify_with_duckdb", SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j12_state_copy_postgres() {
    walk("j12_state_copy", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j12_state_copy_mysql() {
    walk("j12_state_copy", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j12_state_copy_mssql() {
    walk("j12_state_copy", SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j12_state_copy_oracle() {
    walk("j12_state_copy", SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j13_state_refusals_postgres() {
    walk("j13_state_refusals", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j13_state_refusals_mysql() {
    walk("j13_state_refusals", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j13_state_refusals_mssql() {
    walk("j13_state_refusals", SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j13_state_refusals_oracle() {
    walk("j13_state_refusals", SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j13_state_refusals_mongo() {
    walk("j13_state_refusals", SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j14_airflow_postgres() {
    walk("j14_airflow", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j14_airflow_mysql() {
    walk("j14_airflow", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j14_airflow_mssql() {
    walk("j14_airflow", SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j14_airflow_oracle() {
    walk("j14_airflow", SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j14_airflow_mongo() {
    walk("j14_airflow", SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j15_type_report_postgres() {
    walk("j15_type_report", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j15_type_report_mysql() {
    walk("j15_type_report", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j15_type_report_mssql() {
    walk("j15_type_report", SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j15_type_report_oracle() {
    walk("j15_type_report", SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j15_type_report_mongo() {
    walk("j15_type_report", SourceType::Mongo)
}

#[test]
#[ignore = "live: the built binary alone"]
fn j16_tooling() {
    walk_the_binary("j16_tooling")
}

// @generated end
