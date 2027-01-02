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
use rivet::error::{Code, ErrorKind, ExitClass, Retry};

use crate::common::need::needs;
use crate::common::*;
use registry::{
    Cmd, ConfigEdit, Exit, Journey, Mutation, REGISTRY, Slot, SourceChange, Start, Step, Unhappy,
    filled, read,
};
use rivet_scenarios::around::{Change as Outside, Ends};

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
/// The first key of a table that has the walked table's name and lies elsewhere.
const NAMESAKE: i64 = 7001;
/// The columns of a walked SQL table.
const COLUMNS: [&str; 4] = ["id", "v", "name", "seen"];
/// What a load says over a table it cannot prove to be its own.
const TARGET_NOT_RIVETS: &str = "RIVET_LOAD_TARGET_NOT_RIVETS";
/// What a reconcile says when the source no longer has the rows that were exported.
const SOURCE_STRAYED: &str = "RIVET_RUN_RECONCILE_MISMATCH";
/// The row `drop_row` takes out of the source, in the middle of a chunk.
const DROPPED: i64 = 7;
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

    /// Deletes the row `id` of a batch table.
    fn delete(&self, table: &str, id: i64) {
        match LiveSource::of(self.kind) {
            LiveSource::Sql(e) => {
                e.exec(&format!("DELETE FROM {table} WHERE {} = {id}", e.col("id")));
            }
            LiveSource::Mongo => self.collection().delete_one(table, id),
        }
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

    /// Adds one row to `table`: after its last one, and in a stream's table past the keys [`CHURN`] uses.
    fn add_one(&self, table: &str) {
        if let Some(stream) = &self.stream {
            let mut stream = stream.borrow_mut();
            stream.insert(LAST + 1);
            return stream.settle();
        }
        let rows = self.rows(table);
        let next = rows.last().map_or(1, |(id, _)| id + 1);
        self.add(table, next..=next);
    }

    /// Puts a table named `table` with other rows, which no delivery may hold, into another schema of the source's server; on MongoDB into another database.
    fn namesake(&mut self, table: &str) {
        let others = NAMESAKE..=NAMESAKE + 2;
        let guard: Box<dyn std::any::Any> = match LiveSource::of(self.kind) {
            LiveSource::Sql(e) => Box::new(Namesake::beside(e, &self.url, table, others)),
            LiveSource::Mongo => {
                let db = unique_name("namesake");
                let there = MongoTest::connect_url(&self.url, &db);
                for id in others {
                    let pad = usize::try_from(id).expect("a key is not negative");
                    there.append_padded(table, pad..=pad, 8);
                }
                Box::new(OtherDatabase(there))
            }
        };
        self.guards.push(guard);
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

/// A MongoDB database beside the walk's own, dropped with this guard.
struct OtherDatabase(MongoTest);

impl Drop for OtherDatabase {
    fn drop(&mut self) {
        self.0.drop_database();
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
    /// Each run delivers what is new since the last one.
    goes_on: bool,
}

/// How far a change of the source got through a walk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Change {
    Made,
    Exported,
    Loaded,
}

/// One walk in progress.
struct Walker {
    /// How far the last change of the source got.
    change: Change,
    feed: Feed,
    host: Host,
    config: PathBuf,
    plan: PathBuf,
    /// The source table of each export, in config order.
    tables: Vec<String>,
    /// The last key the exports' queries let through.
    upto: i64,
    /// The last key the source held when a row was written beside the walk, until a run reads on: what was exported before, and a repair of it, end there.
    exported_to: i64,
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
    /// Something went wrong on this walk, so a table's last pass alone is graded: an earlier one may have failed or lie beside it.
    broken: bool,
    /// A dead run may have committed the row dropped since: docs/semantics.md has the run that continues it keep what it read, and `repair --execute` takes it out.
    outlived: bool,
    /// A `repair --execute` died on this walk.
    repair_died: bool,
    /// Something rivet wrote was taken away or damaged for good: a command may stop by a code, and what ends well must still deliver the source.
    robbed: bool,
    /// What a `rivet cdc` beside a batch export is due to hand over, in a walk that has one.
    followed: Option<Followed>,
    /// A command stopped over that, and no load delivered since.
    stopped: bool,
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
            Start::InitWarehouse => {
                WarehouseKind::ClickHouse.needs_source::<()>(kind);
                (Feed::open(kind), clickhouse(), None)
            }
            Start::InitStream => {
                WarehouseKind::ClickHouse.needs_stream::<()>(kind);
                (Feed::captured(kind), clickhouse(), None)
            }
            Start::Stream | Start::InitBesideStream if kind == SourceType::Postgres => {
                let in_turn = need::needs::<need::InTurn<need::PostgresCdc>>();
                let mut feed = Feed::captured(kind);
                feed.guards
                    .push(Box::new(crate::common::Slot::the_default(&in_turn)));
                (feed, None, None)
            }
            Start::Stream | Start::InitBesideStream => {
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
            Start::Init
            | Start::InitWarehouse
            | Start::InitStream
            | Start::InitBesideStream
            | Start::Stream
            | Start::Nothing => Host::Generated(tempfile::tempdir().expect("the walk's directory")),
            Start::Full => Host::Rendered(Box::new(feed.rig(&first))),
            Start::Warehouse => {
                let warehouse = warehouse.as_ref().expect("a warehouse");
                let rig = warehouse.shape(feed.rig(&first), feed.loaded_as().0);
                Host::Rendered(Box::new(rig))
            }
            Start::Chunked => {
                Host::Rendered(Box::new(feed.rig(&first).restage("chunked", CHUNKED)))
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
            exported_to: i64::MAX,
            ran: false,
            warehouse,
            state_url: copied.is_some().then(String::new),
            copied,
            unloaded: FIRST,
            broken: false,
            outlived: false,
            repair_died: false,
            robbed: false,
            stopped: false,
            followed: (start == Start::InitBesideStream).then(|| Followed::seeded(kind)),
            change: Change::Loaded,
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
            Slot::Export if !self.config.exists() => self.tables[0].clone(),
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
                let id = self.running();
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
                goes_on: matches!(e.mode, ExportMode::Incremental | ExportMode::Cdc),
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

    /// Reads what an export delivered as a local directory; staged files are pulled first.
    fn at_destination<T>(&self, export: &Export, read: impl FnOnce(&Path) -> T) -> T {
        let to = &export.destination;
        let Some(bucket) = &to.bucket else {
            return read(&self.out(export));
        };
        let (endpoint, prefix) = (to.endpoint.as_deref(), to.prefix.as_deref());
        let pulled = tempfile::tempdir().expect("a directory for the staged parts");
        let (endpoint, prefix) = (endpoint.expect("an endpoint"), prefix.expect("a prefix"));
        gcs_pull_prefix(endpoint, bucket, prefix, None, pulled.path());
        read(pulled.path())
    }

    /// The pairs the parts declared at an export's destination hold, read by DuckDB; once the source has changed, a whole pass beside an older one is read alone.
    fn parts(&self, export: &Export) -> Vec<(i64, i64)> {
        let (key, value) = self.feed.delivered_as();
        let latest = (self.broken || self.change != Change::Loaded) && !export.goes_on;
        self.at_destination(export, |dir| {
            self.holds_no_part_of_a_dead_run(export, dir);
            Warehouse::declared_pairs(dir, key, value, latest)
        })
    }

    /// Every Parquet file of a batch destination is in the manifest of a run, the ones a repair replaced included; docs/reference/cli.md has the one part of a repair that died stay unnamed.
    fn holds_no_part_of_a_dead_run(&self, export: &Export, dir: &Path) {
        let mut declared = declared_parquet_parts(dir);
        declared.extend(replaced_by_a_repair(dir));
        let mut left = files_with_extension(dir, "parquet");
        left.retain(|part| !declared.contains(part));
        self.require(left.len() <= usize::from(self.repair_died), || {
            format!("{}: no run's manifest names {left:?}", export.name)
        });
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

    /// The words of a command; the capture instance SQL Server's stream cannot do without is added to a `rivet cdc` that follows a table beside a batch export.
    fn argv(&self, cmd: &Cmd) -> Vec<String> {
        let words = filled(&cmd.text, |slot| self.slot(slot));
        let mut argv = words.unwrap_or_else(|e| self.stop(&e));
        let follows = self.followed.is_some() && cmd.parsed.leaf == Leaf::Cdc;
        if follows && self.feed.kind == SourceType::Mssql {
            argv.extend([
                "--capture-instance".into(),
                self.slot(Slot::CaptureInstance),
            ]);
        }
        argv
    }

    /// Runs one command line as the page writes it.
    fn run(&self, cmd: &Cmd) -> Output {
        let argv = self.argv(cmd);
        match &self.host {
            Host::Generated(dir) => {
                let argv: Vec<&str> = argv.iter().map(String::as_str).collect();
                run_rivet_in_dir(dir.path(), &argv, &self.envs())
            }
            Host::Rendered(rig) => rig.cli_as_written(&argv, &self.envs()),
        }
    }

    /// Takes `steps` from the first on, each with its flag set number `choice`.
    fn takes(&mut self, name: &str, steps: &[&Step], choice: usize) {
        let mut edited = None;
        for (i, step) in steps.iter().enumerate() {
            self.at = format!("{name} step {} on {}", i + 1, self.feed.kind.key_name());
            if let Step::Edit(edit) = step {
                edited = Some(*edit);
            }
            self.step(step, choice, edited);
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
                        let code = self.answer_to(cmd.parsed.leaf, edited).unwrap_or_else(|| {
                            self.stop(
                                "the registry expects a refusal and no edit before it says which",
                            )
                        });
                        self.refuses_twice(cmd, code, *class);
                        if cmd.parsed.leaf == Leaf::Reconcile && self.feed.stream.is_none() {
                            self.reconciled();
                        }
                    }
                    Exit::Killed => self.killed(cmd),
                }
            }
        }
    }

    /// Changes the source as the step says.
    fn change_source(&mut self, change: SourceChange) {
        self.change = Change::Made;
        match change {
            SourceChange::AppendDelta => {
                for table in &self.tables {
                    let held = i64::try_from(self.feed.rows(table).len()).expect("a row count");
                    self.feed.add(table, held + 1..=LAST);
                }
            }
            SourceChange::DropRow => {
                self.outlived = self.waits_to_be_continued();
                self.feed.delete(&self.tables[0], DROPPED);
                let left = self.feed.rows(&self.tables[0]).len();
                self.unloaded = i64::try_from(left).expect("a row count");
            }
            SourceChange::UpdateRows => {
                self.feed.churn();
                if let Some(followed) = &mut self.followed {
                    followed.made.extend(CHURN.map(|(id, op)| (id, op.into())));
                }
                self.unloaded = i64::try_from(CHURN.len()).expect("a row count");
            }
        }
    }

    /// Changes the config as the step says.
    fn edit_config(&mut self, edit: ConfigEdit) {
        match edit {
            ConfigEdit::QueryFilter => {
                self.upto = LAST;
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
            ConfigEdit::Ranges => {
                let mut config: serde_yaml_ng::Value =
                    serde_yaml_ng::from_str(&self.config_text()).expect("YAML");
                let export = &mut config["exports"][0];
                export["mode"] = "chunked".into();
                for line in CHUNKED {
                    let set: serde_yaml_ng::Mapping =
                        serde_yaml_ng::from_str(line).expect("a line of an export");
                    for (key, value) in set {
                        export[key] = value;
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
        let argv = self.argv(cmd);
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
        if cmd.parsed.leaf == Leaf::Cdc && self.followed.is_none() {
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
        if cmd.parsed.leaf == Leaf::Cdc {
            let changed = watch.as_ref().map(Watch::changed).unwrap_or_default();
            self.require(changed.is_empty(), || {
                format!("the stream changed what the batch export keeps: {changed:#?}")
            });
            return self.catches_up();
        }
        let strayed = self.change == Change::Made;
        self.carried(cmd);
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
                if cmd.parsed.leaf == Leaf::Doctor {
                    self.vouches(&out.stdout, given("json"));
                }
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
                let state = self.state();
                let mut facts = vec![state.latest_run_id(&export)];
                facts.extend(state.run_statuses(&export).pop());
                let listed = config.as_ref().is_some_and(|c| !c.contains(CHUNKED[2]));
                if cmd.parsed.leaf == Leaf::Journal && self.feed.stream.is_none() && listed {
                    facts.extend(self.delivered_files());
                }
                self.says(&said, &facts);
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
                self.says(&said, &[run, "completed".to_string()]);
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
            Leaf::Repair if strayed => match given("execute") {
                true => self.delivered(Some(&export), &said),
                false => {
                    reads_only();
                    self.says(&said, &["Actions           : 1".to_string()]);
                }
            },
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
            let last = runs.last().is_some_and(|s| s == "success");
            self.require(!asked || finished(&runs) || self.broken && last, || {
                format!("{}: the state holds the runs {runs:?}", export.name)
            });
            if self.feed.stream.is_some() && self.followed.is_none() {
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
            let mut want = self.due(&got, table);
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

    /// The name `rivet load` gives the walked export's table: the source's, its schema joined by `_`, or the export's own over a query.
    fn target(&self) -> String {
        let export = self.exports().swap_remove(0);
        export.table.unwrap_or(export.name).replace('.', "_")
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
        let want = self.due(&got, &self.tables[0]);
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

    /// The reconcile report must count the source's rows and find every range matching, but for the one a row was dropped from since its export.
    fn reconciled(&self) {
        let text = std::fs::read_to_string(self.beside("asked-for")).expect("the report");
        let report: serde_json::Value = serde_json::from_str(&text).expect("a report is JSON");
        let summary = &report["summary"];
        let rows = self.feed.rows(&self.tables[0]).len();
        let ranges = self.delivered_files().len();
        let strayed = usize::from(self.change == Change::Made);
        self.require(
            summary["total_source_rows"] == rows
                && summary["total_exported_rows"] == rows + strayed
                && summary["mismatches"] == strayed
                && summary["matches"] == ranges - strayed,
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

    /// After a good `rivet cdc` beside a batch export its parts must hold every change since the stream opened, in commit order; once a command broke, a change may be there again.
    fn catches_up(&mut self) {
        let mut got = self.changes_in(&self.beside("asked-for"));
        if self.broken {
            let mut seen = Vec::new();
            got.retain(|change| {
                !seen.contains(change) && {
                    seen.push(change.clone());
                    true
                }
            });
        }
        let followed = self.followed.as_mut().expect("a walk that follows");
        let last = *followed.opened.get_or_insert(followed.made.len());
        let first = followed.tried.unwrap_or(last).min(last);
        let held = (first..=last).any(|from| got == followed.made[from..]);
        let made = followed.made.clone();
        self.require(held, || {
            format!("handed over {got:?}, not {made:?} from one of {first}..={last}")
        });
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
        let argv = self.argv(cmd);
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
        let parts = self.at_destination(&self.exports()[0], declared_parquet_parts);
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

    /// `doctor` must call every check it lists good, in its text or its JSON.
    fn vouches(&self, stdout: &[u8], json: bool) {
        let said = String::from_utf8_lossy(stdout);
        let good = if json {
            let report: serde_json::Value = serde_json::from_slice(stdout).expect("JSON");
            let checks = report["checks"].as_array().expect("checks");
            report["all_ok"] == true && !checks.is_empty() && checks.iter().all(|c| c["ok"] == true)
        } else {
            said.contains("[OK]") && !said.contains("[FAIL]")
        };
        self.require(good, || format!("doctor exits 0 and says:\n{said}"));
    }

    /// Every column of the source must open a line of the printed report that calls its type kept.
    fn reports(&self, said: &str) {
        let kept = ["exact", "compatible", "logical_string"];
        let named: Vec<&str> = said
            .lines()
            .filter(|line| line.split_whitespace().any(|word| kept.contains(&word)))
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

    /// The state must say that the exports ran the way the flags asked for; a run of one export keeps no such record.
    fn scheduled(&self, pool: bool, processes: bool) {
        let want = match (pool, processes) {
            (true, _) => "pool",
            (false, true) => "wave-parallel-processes",
            (false, false) => "wave-sequential",
        };
        let want = (self.exports().len() > 1).then_some(want);
        let sql = "SELECT parallel_mode FROM run_aggregate WHERE config_path = $1 \
                   ORDER BY finished_at DESC LIMIT 1";
        let ran = self.state().row(sql, &[&self.slot(Slot::Config)]);
        let ran = ran.map(|r| r.get::<String>(0));
        self.require(ran.as_deref() == want, || {
            format!("the exports ran as {ran:?}, not as {want:?}")
        });
    }

    /// The plan file must name the export, its mode and the config it was made from.
    fn sealed(&self, export: &str) {
        let text = std::fs::read_to_string(&self.plan).expect("the plan file");
        let plan: serde_json::Value = serde_json::from_str(&text).expect("a plan is JSON");
        let from = plan["config_path"].as_str().map(Path::new);
        let config = std::fs::canonicalize(&self.config).expect("the config file");
        let text = self.config_text();
        let paged = text.contains("chunk_by_key:");
        let want = if paged { "keyset" } else { "full" };
        self.require(
            plan["export_name"] == export
                && plan["strategy"] == want
                && from == Some(config.as_path()),
            || {
                let [name, how] = ["export_name", "strategy"].map(|k| &plan[k]);
                format!("the plan is of {name}, {how}, from {from:?}")
            },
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

    /// Runs a command that must die at `point`; `false` when it ends well without reaching it.
    fn dies(&mut self, step: &Step, point: &'static str) {
        let leaf = self.cmd_of(step).parsed.leaf;
        self.repair_died = leaf == Leaf::Repair;
        if let (Leaf::Cdc, Some(followed)) = (leaf, &mut self.followed) {
            followed.tried.get_or_insert(followed.made.len());
        }
        let out = self.ungraded(self.cmd_of(step), Some(("RIVET_TEST_PANIC_AT", point)));
        let said = String::from_utf8_lossy(&out.stderr);
        let died = !out.status.success() && point.split(':').all(|word| said.contains(word));
        self.require(died, || format!("did not die at `{point}`:\n{said}"));
    }

    /// Stops a command by SIGTERM once a part of it is staged; it must not end with exit 0.
    fn stops(&self, step: &Step) {
        let envs = [
            ("RIVET_TEST_BLOCK_AT", "before_commit_rename"),
            ("RIVET_TEST_BLOCK_MS", "60000"),
        ];
        let mut run = self.command(self.cmd_of(step), &envs);
        run.stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null());
        let mut run = run.spawn().expect("spawn rivet");
        let outs: Vec<PathBuf> = self.exports().iter().map(|e| self.out(e)).collect();
        let staged = || {
            let mut files = outs
                .iter()
                .filter(|out| out.exists())
                .flat_map(|out| files_under(out));
            files.any(|f| f.to_string_lossy().ends_with(".tmp"))
        };
        let since = std::time::Instant::now();
        while !staged() {
            let ended = run.try_wait().expect("try_wait");
            let waits = ended.is_none() && since.elapsed().as_secs() < 60;
            self.require(waits, || format!("no part was staged, the run: {ended:?}"));
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        crate::common::signal::signal_pid(run.id(), rustix::process::Signal::TERM)
            .expect("the run is alive");
        let ended = run.wait().expect("reap the stopped run");
        let stopped = ended.signal() == Some(15)
            || ended
                .code()
                .is_some_and(|c| (1..=5).contains(&c) || c == 143);
        self.require(stopped, || format!("a stopped run ended with {ended}"));
    }

    /// Gives a command what it needs out of reach: it fails loudly, or ends well where it does not need it; then everything is back.
    fn goes_without(&self, step: &Step, what: Resource) {
        let cmd = self.cmd_of(step);
        let (source, state) = (nowhere(&self.feed.url), nowhere(POSTGRES_URL));
        let sqlite = self.beside(".rivet_state.db");
        let served = !sqlite.is_file() || self.state_url.as_ref().is_some_and(|u| !u.is_empty());
        let back = match what {
            Resource::Source => None,
            Resource::State => (!served).then(|| Blocked::at(&sqlite)),
            Resource::Destination => Some(Blocked::at(&self.out(&self.exports()[0]))),
        };
        let more = match (what, served) {
            (Resource::Source, _) => Some((URL_VAR, source.as_str())),
            (Resource::State, _) if served => Some(("RIVET_STATE_URL", state.as_str())),
            _ => None,
        };
        let out = self.ungraded(cmd, more);
        drop(back);
        let needs = what == Resource::Source || matches!(cmd.parsed.leaf, Leaf::Run | Leaf::Apply);
        self.fails_loudly(cmd, &out, needs);
    }

    /// Gives a command a damaged file of the finished export: `validate` fails on it, another one fails loudly or ends well; then the file is as it was, unless the command wrote it anew.
    fn meets_damage(&self, step: &Step, what: Spot) {
        let cmd = self.cmd_of(step);
        let out = self.out(&self.exports()[0]);
        let (file, how) = match what {
            Spot::Manifest => (out.join("manifest.json"), Damage::Truncated),
            Spot::Part => (part_of_the_last_run(&out), Damage::Removed),
            Spot::HalfAPart => (part_of_the_last_run(&out), Damage::Truncated),
        };
        let whole = std::fs::read(&file).expect("the file before its damage");
        Rig::damage(&file, how);
        let damaged = std::fs::read(&file).ok();
        let ended = self.ungraded(cmd, None);
        if std::fs::read(&file).ok() == damaged {
            std::fs::write(&file, whole).expect("restore the file");
        }
        self.fails_loudly(cmd, &ended, cmd.parsed.leaf == Leaf::Validate);
    }

    /// Makes a change no command of rivet makes.
    fn meets(&mut self, change: Outside) {
        self.robbed = change.ends() == Ends::DeliversOrStops;
        match change {
            Outside::RowWritten => {
                let held = self.feed.rows(&self.tables[0]);
                self.exported_to = held.last().map_or(0, |(id, _)| *id);
                for table in &self.tables {
                    self.feed.add_one(table);
                }
                if let Some(followed) = &mut self.followed {
                    followed.made.push((LAST + 1, "insert".into()));
                }
                self.change = Change::Made;
            }
            Outside::PartGone | Outside::PartCut => {
                let export = self.exports().swap_remove(0);
                let named = |dir: &Path| {
                    let part = declared_parquet_parts(dir).pop()?;
                    let name = part.strip_prefix(dir).expect("a part of it").display();
                    Some((name.to_string(), std::fs::read(&part).expect("the part")))
                };
                let Some((name, whole)) = self.at_destination(&export, named) else {
                    self.robbed = false;
                    return;
                };
                let to = &export.destination;
                let bucket = to.bucket.as_deref().expect("a bucket");
                let prefix = to
                    .prefix
                    .as_deref()
                    .expect("a prefix")
                    .trim_end_matches('/');
                let object = format!("{prefix}/{name}");
                if change == Outside::PartGone {
                    self.require(fake_gcs_delete_prefix(bucket, &object) == 1, || {
                        format!("no one object {object}")
                    });
                } else {
                    fake_gcs_put(bucket, &object, &whole[..whole.len() / 2]);
                }
            }
            Outside::TableDropped => {
                let warehouse = self.warehouse.as_ref().expect("a warehouse");
                warehouse.drop_table(&self.target());
            }
            Outside::TransactionCommitted | Outside::FirstLoad => {
                self.stop("no command of a walk meets it")
            }
        }
    }

    /// Moves the directory a generated config is in, with all that is in it; the config may not name that directory.
    fn moves(&mut self) {
        let to = tempfile::tempdir().expect("another directory");
        let Host::Generated(from) = &self.host else {
            self.stop("the rig's own config stays where it is")
        };
        let (text, was) = (self.config_text(), from.path().display().to_string());
        self.require(!text.contains(&was), || {
            format!("the generated config names its directory {was}:\n{text}")
        });
        for entry in std::fs::read_dir(from.path()).expect("list the directory") {
            let entry = entry.expect("an entry");
            std::fs::rename(entry.path(), to.path().join(entry.file_name())).expect("move it");
        }
        self.config = to.path().join("rivet.yaml");
        self.plan = self.beside("plan.json");
        self.host = Host::Generated(to);
    }

    /// Requires of a command that something was wrong with: exit 1 to 5 with an `Error:` line, or exit 0 unless it `must` fail.
    fn fails_loudly(&self, cmd: &Cmd, out: &Output, must: bool) {
        let said = String::from_utf8_lossy(&out.stderr);
        let well = match out.status.code() {
            Some(0) => !must,
            Some(1..=5) => said.lines().any(|l| l.starts_with("Error: ")),
            _ => false,
        };
        self.require(well, || {
            format!("`rivet {}` ended with {}:\n{said}", cmd.text, out.status)
        });
    }

    /// The command of a step that runs one.
    fn cmd_of<'a>(&self, step: &'a Step) -> &'a Cmd {
        match step {
            Step::Cli { cmd, .. } => cmd,
            Step::Source(_) | Step::Edit(_) => self.stop("no command to break"),
        }
    }

    /// The rows `table` holds, and the dropped one where a continued run delivered it among `got`.
    fn due(&self, got: &[(i64, i64)], table: &str) -> Vec<(i64, i64)> {
        let mut want = self.feed.rows(table);
        want.retain(|(id, _)| *id <= self.exported_to);
        let dropped = (DROPPED, DROPPED * 10);
        if self.outlived && got.contains(&dropped) {
            want.push(dropped);
            want.sort_unstable();
        }
        want
    }

    /// Whether a run that died is still open for the next one to continue.
    fn waits_to_be_continued(&self) -> bool {
        self.config.exists() && self.running().is_some()
    }

    /// Notes how far a command that ended with exit 0 took the last change of the source.
    fn carried(&mut self, cmd: &Cmd) {
        let leaf = cmd.parsed.leaf;
        let repaired = leaf == Leaf::Repair && cmd.parsed.args.contains("execute");
        let writes = repaired || matches!(leaf, Leaf::Run | Leaf::Apply);
        if matches!(leaf, Leaf::Run | Leaf::Apply) {
            self.exported_to = i64::MAX;
        }
        self.change = match (leaf, self.change) {
            (_, Change::Made) if writes => Change::Exported,
            _ if repaired && self.outlived => Change::Exported,
            (Leaf::Load, Change::Exported) => Change::Loaded,
            (_, change) => change,
        };
        self.outlived &= !repaired;
    }

    /// The code a command that must be refused answers with, `edited` being the last change to its config.
    fn answer_to(&self, leaf: Leaf, edited: Option<ConfigEdit>) -> Option<&'static str> {
        match (leaf, edited) {
            (Leaf::Plan | Leaf::Reconcile | Leaf::Repair, _) if self.feed.stream.is_some() => {
                Some("RIVET_PLAN_NOTHING_TO_PLAN")
            }
            (Leaf::Reconcile, _) if self.change == Change::Made => Some(SOURCE_STRAYED),
            (Leaf::Run, Some(ConfigEdit::QueryFilter)) => {
                Some("RIVET_STATE_CURSOR_STREAM_MISMATCH")
            }
            _ => None,
        }
    }

    /// The run the state holds as running, if any.
    fn running(&self) -> Option<String> {
        let running = self.state().running_run_ids(&self.slot(Slot::Export));
        running.into_iter().next()
    }

    /// Whether the last run of an export of the walk did not end well.
    fn last_run_died(&self) -> bool {
        let state = self.state();
        let last = |e: &Export| state.run_statuses(&e.name).pop();
        self.exports()
            .iter()
            .any(|e| last(e).is_some_and(|s| s != "success"))
    }

    /// Runs a command whose end the walk grades itself; what the source holds when a stream is first opened is kept, so the stream's next run is graded in full.
    fn ungraded(&self, cmd: &Cmd, more: Option<(&str, &str)>) -> Output {
        let mut rivet = self.command(cmd, more.as_slice());
        if cmd.parsed.leaf == Leaf::Cdc {
            begin_raw(&self.argv(cmd), &self.envs(), rivet.get_current_dir());
        }
        rivet.output().expect("spawn rivet")
    }

    /// The process that runs a command of the walk with `more` in its environment.
    fn command(&self, cmd: &Cmd, more: &[(&str, &str)]) -> std::process::Command {
        let argv = self.argv(cmd);
        let mut envs = self.envs();
        envs.extend(more);
        let mut rivet = rivet_command(&argv, &envs);
        if let Host::Generated(dir) = &self.host {
            rivet.current_dir(dir.path());
        }
        rivet
    }

    /// Runs a load or a compact the last change of the source has not reached: it ends with exit 0, or refuses by a code because no run has finished yet, and leaves the table's rows as they were, or as the source has them when a dead run had delivered them.
    fn keeps_or_catches_up(&self, cmd: &Cmd) {
        let Some(warehouse) = &self.warehouse else {
            self.stop("a load without a warehouse")
        };
        let (key, value) = self.feed.loaded_as();
        let stream = self.feed.stream.is_some();
        let (db, table) = (warehouse.database(), self.target());
        let named =
            format!("SELECT name FROM system.tables WHERE database = '{db}' AND name = '{table}'");
        let rows = || {
            let there = !clickhouse_run_sql_json(&named).is_empty();
            there.then(|| warehouse.loaded_pairs(&table, key, value, stream))
        };
        let before = rows();
        let out = self.ungraded(cmd, None);
        let after = rows();
        let due = self.due(after.as_deref().unwrap_or_default(), &self.tables[0]);
        let kept = after == before || after == Some(due);
        let said = String::from_utf8_lossy(&out.stderr);
        let unfinished = before.is_none() && said.contains("Error: [RIVET_LOAD_SPEC_MISSING]");
        self.require((out.status.success() || unfinished) && kept, || {
            format!(
                "exit {:?}, {before:?} became {after:?}:\n{said}",
                out.status.code()
            )
        });
    }

    /// Runs a command after a breakage: it refuses by a code, or ends with exit 0 and what it delivered is the source; one that closes a dead run has nothing to do when there is none.
    fn weathers(&mut self, cmd: &Cmd) {
        let closes = cmd.text.contains(&format!("{{{}}}", Slot::RunId.name()));
        if closes && self.running().is_none() {
            return;
        }
        let leaf = cmd.parsed.leaf;
        let behind = leaf == Leaf::Load && self.change == Change::Made
            || leaf == Leaf::Compact && self.change != Change::Loaded;
        if behind && !self.robbed {
            return self.keeps_or_catches_up(cmd);
        }
        let what = format!("{} `rivet {}`", self.at, cmd.text);
        let writes = matches!(leaf, Leaf::Run | Leaf::Apply);
        self.outlived = self.outlived && (!writes || self.waits_to_be_continued());
        let moved_on = self.exported_to != i64::MAX && !writes;
        let apart = self.outlived || self.robbed || moved_on;
        let end = Rig::ends_well(&what, || match apart {
            true => self.ungraded(cmd, None),
            false => self.run(cmd),
        });
        let delivered = end == Survived::Delivered;
        if let Survived::Refused(said) = end {
            let coded = said.split("Error: [").nth(1);
            let code = coded.and_then(|rest| rest.split(']').next());
            let code = code.expect("a refusal carries a code");
            if self.robbed {
                self.stopped = true;
                return;
            }
            let told_of_the_dead =
                leaf == Leaf::Validate && code == "RIVET_VALIDATE_FAILED" && self.last_run_died();
            let allowed = told_of_the_dead || may_answer(cmd, self.config.exists(), code);
            self.require(allowed, || {
                format!("`rivet {}` answers {code}:\n{said}", cmd.text)
            });
            if said.contains(TARGET_NOT_RIVETS) {
                return self.drops_what_a_dead_load_left(cmd);
            }
        }
        if !delivered || behind {
            return;
        }
        self.stopped &= leaf != Leaf::Load;
        self.carried(cmd);
        let repairs = leaf == Leaf::Repair && cmd.parsed.args.contains("execute");
        if writes || repairs && !self.robbed && !self.last_run_died() {
            self.holds_what_was_asked(cmd);
            self.ran = true;
        }
        if leaf == Leaf::Cdc {
            self.catches_up();
        }
        if leaf == Leaf::Load && self.ran {
            self.landed();
        }
        if leaf == Leaf::StateReset {
            self.clear_destinations();
        }
        if leaf == Leaf::StateCopy {
            self.reads_the_copy();
        }
    }

    /// Does what the refusal over a table no finished load wrote tells: drops it, and the load delivers.
    fn drops_what_a_dead_load_left(&mut self, load: &Cmd) {
        let Some(warehouse) = &self.warehouse else {
            self.stop("a load without a warehouse")
        };
        let left = format!("{}.{}", warehouse.database(), self.target());
        clickhouse_drop(&format!("{left}__changes, {left}"));
        let out = self.run(load);
        self.require(out.status.success(), || {
            format!("the way out:\n{}", String::from_utf8_lossy(&out.stderr))
        });
        self.carried(load);
        self.landed();
    }

    /// The destination of the exports `cmd` names holds the source.
    fn holds_what_was_asked(&self, cmd: &Cmd) {
        let sealed = cmd.text.contains(&format!("{{{}}}", Slot::Plan.name()));
        let one = sealed || cmd.parsed.args.contains("export");
        let export = self.slot(Slot::Export);
        self.delivered(one.then_some(export.as_str()), "");
    }

    /// Empties the destinations before a full pass, as a run over a finished prefix tells the operator to.
    fn clear_destinations(&self) {
        for export in self.exports() {
            let out = self.out(&export);
            if out.exists() {
                std::fs::remove_dir_all(out).expect("clear a destination");
            }
        }
    }

    /// The rig of a walk whose config the rig rendered.
    fn rendered(&self) -> &Rig {
        match &self.host {
            Host::Rendered(rig) => rig,
            Host::Generated(_) => self.stop("this walk's config was generated"),
        }
    }

    /// The key of the run lease of the walked export.
    fn lease(&self) -> String {
        let named = format!("url_env: {URL_VAR}");
        let text = self.config_text();
        self.require(text.contains(&named), || format!("no `{named}` in\n{text}"));
        let text = text.replace(&named, &format!("url: '{}'", self.feed.url));
        let cfg = rivet::config::Config::from_yaml(&text).expect("the config loads");
        rivet::pipeline::run_lease_key(&self.slot(Slot::Export), &cfg.source.state_key())
    }

    /// The SQLite state beside the config, opened by another program.
    fn sqlite(&self) -> rusqlite::Connection {
        rusqlite::Connection::open(self.beside(".rivet_state.db")).expect("the state of the walk")
    }

    /// Brings about what the page says is refused with `code`; the answer does by hand what the page tells beside rivet's own commands. `None` where the source has no such case.
    fn spoil(&mut self, code: &str) -> Option<Mend> {
        let nothing = || -> Mend { Box::new(|_| {}) };
        Some(match code {
            "RIVET_STATE_CURSOR_OWNER_MISMATCH" => {
                self.edit_rig(|rig| rig.restage("incremental", &["cursor_column: v"]));
                Box::new(|walker| walker.clear_destinations())
            }
            "RIVET_STATE_CHUNK_RUN_UNFINISHED" | "RIVET_DEST_ALREADY_COMPLETE" => nothing(),
            "RIVET_DEST_COMMITTED_PART_GONE" => {
                let parts = declared_parquet_parts(&self.out(&self.exports()[0]));
                std::fs::remove_file(&parts[0]).expect("lose a part");
                nothing()
            }
            "RIVET_DEST_PREFIX_UNLISTABLE" => {
                let sealed = self.out(&self.exports()[0]).join("sealed");
                std::fs::create_dir(&sealed).expect("a directory under the prefix");
                set_mode(&sealed, 0o000);
                Box::new(move |_| {
                    set_mode(&sealed, 0o755);
                    std::fs::remove_dir(&sealed).expect("drop it");
                })
            }
            "RIVET_DEST_PREFIX_FOREIGN_EXPORT" => {
                let rig = self
                    .feed
                    .rig(&self.tables[0])
                    .export_named("another_export");
                let owner = rig.restage("chunked", CHUNKED);
                let config = owner.config_path().display().to_string();
                let argv = ["run", "--config", &config].map(String::from);
                let out = owner.cli_as_written(&argv, &self.envs());
                self.require(out.status.success(), || {
                    let said = String::from_utf8_lossy(&out.stderr);
                    format!("the run of the other export:\n{said}")
                });
                let [theirs, own] = [owner.out_dir(), self.out(&self.exports()[0])];
                self.edit_rig(|rig| rig.dest_path(theirs));
                let fresh = own.with_file_name("its_own");
                Box::new(move |walker| {
                    walker.edit_rig(|rig| rig.dest_path(fresh));
                    drop(owner);
                })
            }
            "RIVET_DEST_MANIFEST_MISSING" => {
                self.feed.delete(&self.tables[0], 1);
                let out = self.out(&self.exports()[0]);
                std::fs::remove_file(out.join("manifest.json")).expect("lose the manifest");
                nothing()
            }
            "RIVET_STATE_SCHEMA_NEWER" => {
                let version = |walker: &Walker, by: i64| {
                    let sql = "UPDATE schema_version SET version = version + ?1";
                    let changed = walker.sqlite().execute(sql, [by]);
                    assert_eq!(changed, Ok(1), "the version of the state");
                };
                version(self, 100);
                Box::new(move |walker| version(walker, -100))
            }
            "RIVET_STATE_MIGRATION_LOCKED" => {
                let held = self.sqlite();
                held.execute_batch("BEGIN IMMEDIATE")
                    .expect("hold the state");
                Box::new(move |_| drop(held))
            }
            "RIVET_STATE_LOCK_TIMEOUT" => {
                let state = self.rendered().state_url(&self.envs());
                let held = self.rendered().hold_the_lease(self.lease(), state);
                Box::new(move |_| drop(held))
            }
            "RIVET_STATE_BACKUP_FAILED" => {
                let reader = self.sqlite();
                let wal =
                    "PRAGMA journal_mode=WAL; BEGIN; SELECT count(*) FROM schema_version; COMMIT;";
                reader
                    .execute_batch(wal)
                    .expect("keep the log of the state");
                let dir = self.beside("");
                set_mode(&dir, 0o555);
                Box::new(move |_| {
                    set_mode(&dir, 0o755);
                    drop(reader);
                })
            }
            "RIVET_TYPE_UNSAFE_MAPPING" => {
                let LiveSource::Sql(e) = LiveSource::of(self.feed.kind) else {
                    return None;
                };
                let finer = format!("{} DECIMAL(12,4)", e.col("w"));
                e.exec(&format!("ALTER TABLE {} ADD {finer}", self.tables[0]));
                let narrow = format!("columns: {{{}: 'decimal(10,2)'}}", e.col("w"));
                self.edit_rig(|rig| rig.restage("full", &[&narrow]));
                Box::new(|walker| walker.edit_rig(|rig| rig.restage("full", &[])))
            }
            _ => self.stop(&format!("no walk brings about {code} yet")),
        })
    }

    /// Runs the one command of `steps` with the pinned older release, so that this tree's first command finds a state to migrate; `false`, with the skip recorded, without that release.
    fn by_the_older_release(&mut self, steps: &[&Step]) -> bool {
        let Some(old) = self.rendered().as_migration_carrier() else {
            return false;
        };
        for cmd in commands(steps) {
            let argv = self.argv(cmd);
            let out = old.cli_as_written(&argv, &self.envs());
            self.require(out.status.success(), || {
                let said = String::from_utf8_lossy(&out.stderr);
                format!("the older release at `rivet {}`:\n{said}", cmd.text)
            });
        }
        self.ran = true;
        self.broken = true;
        true
    }
}

/// The first part `manifest.json` of `dir` names: the last run's, which is the run `rivet validate` reads.
fn part_of_the_last_run(dir: &Path) -> PathBuf {
    let text = std::fs::read(dir.join("manifest.json")).expect("the last run's manifest");
    let manifest: serde_json::Value = serde_json::from_slice(&text).expect("a manifest is JSON");
    let part = manifest["parts"][0]["path"].as_str();
    dir.join(part.expect("the last run delivered a part"))
}

/// The parts a manifest under `dir` keeps on record as replaced by a repair.
fn replaced_by_a_repair(dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    for file in files_with_extension(dir, "json") {
        let text = std::fs::read(&file).expect("a file of the destination");
        let Ok(manifest) = serde_json::from_slice::<serde_json::Value>(&text) else {
            continue;
        };
        let parts = manifest["parts"].as_array().into_iter().flatten();
        let replaced = parts.filter(|p| p["status"] == "superseded");
        out.extend(
            replaced
                .filter_map(|p| p["path"].as_str())
                .map(|p| dir.join(p)),
        );
    }
    out
}

/// The export lines of a walk in checkpointed chunks.
const CHUNKED: &[&str] = &[
    "chunk_column: id",
    "chunk_size: 5",
    "chunk_checkpoint: true",
];

/// `url` with its server replaced by a port nothing listens on.
fn nowhere(url: &str) -> String {
    let (scheme, rest) = url.split_once("://").expect("a URL");
    let (login, server) = rest.rsplit_once('@').unwrap_or(("", rest));
    let tail = server.find(['/', '?']).map_or("", |at| &server[at..]);
    let at = if login.is_empty() { "" } else { "@" };
    format!("{scheme}://{login}{at}127.0.0.1:1{tail}")
}

/// A path whose place something else has taken, until this is dropped.
struct Blocked {
    at: PathBuf,
    aside: PathBuf,
}

impl Blocked {
    /// Puts aside what is at `at`, if anything, and a file in the place of a directory or a directory in that of a file.
    fn at(at: &Path) -> Self {
        let at = &at.components().collect::<PathBuf>();
        let mut aside = at.as_os_str().to_owned();
        aside.push(".aside");
        let aside = PathBuf::from(aside);
        let file = at.is_file();
        if at.exists() {
            std::fs::rename(at, &aside).expect("put it aside");
        }
        if file {
            std::fs::create_dir(at).expect("a directory in its place");
        } else {
            std::fs::create_dir_all(at.parent().expect("a parent")).expect("its parent");
            std::fs::write(at, "").expect("a file in its place");
        }
        let at = at.clone();
        Self { at, aside }
    }
}

impl Drop for Blocked {
    fn drop(&mut self) {
        let cleared = if self.at.is_dir() {
            std::fs::remove_dir(&self.at)
        } else {
            std::fs::remove_file(&self.at)
        };
        cleared.expect("free the place");
        if self.aside.exists() {
            std::fs::rename(&self.aside, &self.at).expect("put it back");
        }
    }
}

/// Gives `dir` the permissions `mode`.
fn set_mode(dir: &Path, mode: u32) {
    use std::os::unix::fs::PermissionsExt as _;
    std::fs::set_permissions(dir, std::fs::Permissions::from_mode(mode)).expect("a mode");
}

/// What an operator does by hand to lift a refusal.
type Mend = Box<dyn FnOnce(&mut Walker)>;

/// What goes wrong at one command of a walk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Breakage {
    /// The operator gives it twice.
    Repeated,
    /// The operator forgets it.
    Skipped,
    /// The operator gives the next command first.
    Swapped,
    /// It dies at this point of `crates/rivet-core/src/test_hook.rs`.
    Crashed(&'static str),
    /// It dies there and the operator goes on with the next command.
    Abandoned(&'static str),
    /// A scheduler stops it by SIGTERM with a part staged, then gives it again.
    Stopped,
    /// What it needs is out of reach, then back.
    Taken(Resource),
    /// A file of the finished export before it is damaged, then as it was.
    Damaged(Spot),
    /// The directory of the config, its state and its files was moved.
    Moved,
    /// A table of the source table's name appears in another schema, and stays.
    Namesake,
    /// What rivet reads or wrote is changed before it, and stays so.
    Met(Outside),
}

/// What a command of a walk needs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Resource {
    /// The server of the source.
    Source,
    /// The state database.
    State,
    /// The local directory of the destination.
    Destination,
}

/// The changes a `rivet cdc` beside a batch export can hand over, and since which of them its stream is open.
struct Followed {
    /// Every change of the table the log holds, in commit order.
    made: Vec<(i64, String)>,
    /// How many of them were made before a command first tried to open the stream.
    tried: Option<usize>,
    /// How many of them were made before one ended well.
    opened: Option<usize>,
}

impl Followed {
    /// The stream of a table seeded with [`FIRST`] rows: the change tables of SQL Server keep those, and a first read starts there.
    fn seeded(kind: SourceType) -> Self {
        let held = (kind == SourceType::Mssql).then_some(0);
        Self {
            made: (1..=FIRST).map(|i| (i, "insert".into())).collect(),
            tried: held,
            opened: held,
        }
    }
}

/// What of a finished export is damaged.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Spot {
    /// Its manifest is cut in half.
    Manifest,
    /// One of its parts is gone.
    Part,
    /// One of its parts is cut in half.
    HalfAPart,
}

/// Whether the parts of a walk from `start` are files of its own.
const fn is_local(start: Start) -> bool {
    !matches!(
        start,
        Start::Warehouse | Start::InitWarehouse | Start::InitStream
    )
}

/// Every breakage of what stands around the command `cmd` of a walk from `start`; `again` says that a run of the walk delivered before it, `writes` that it commits a part.
fn around(start: Start, cmd: &Cmd, again: bool, writes: bool) -> Vec<Breakage> {
    let generated = matches!(
        start,
        Start::Init | Start::InitWarehouse | Start::InitStream | Start::InitBesideStream
    );
    let local = is_local(start);
    let leaf = cmd.parsed.leaf;
    let mut out = Vec::new();
    if writes && local {
        out.extend([Breakage::Stopped, Breakage::Taken(Resource::Destination)]);
    }
    let reads_source = matches!(
        leaf,
        Leaf::Init
            | Leaf::Check
            | Leaf::Doctor
            | Leaf::Run
            | Leaf::Apply
            | Leaf::Reconcile
            | Leaf::Cdc
    );
    if reads_source {
        out.push(Breakage::Taken(Resource::Source));
    }
    if matches!(
        leaf,
        Leaf::Run | Leaf::Apply | Leaf::Load | Leaf::StateShow | Leaf::Cdc
    ) {
        out.push(Breakage::Taken(Resource::State));
    }
    let reads_files = matches!(
        leaf,
        Leaf::Run | Leaf::Validate | Leaf::Reconcile | Leaf::Repair
    );
    if again && local && reads_files {
        out.extend([Spot::Manifest, Spot::Part, Spot::HalfAPart].map(Breakage::Damaged));
    }
    if generated && leaf != Leaf::Init {
        out.push(Breakage::Moved);
    }
    if generated && (reads_source || leaf == Leaf::Plan) {
        out.push(Breakage::Namesake);
    }
    out
}

/// The changes around rivet the command `cmd` of a walk can meet; `before` are the commands the walk gave before it, and `local` says that its parts are files of the walk's own, which [`Spot`] damages. Between two commands a commit is a row written, and the first load is the walk's own.
fn outside(cmd: &Cmd, before: &[Leaf], local: bool) -> Vec<Breakage> {
    let leaf = cmd.parsed.leaf;
    let ran = before.iter().any(|l| matches!(l, Leaf::Run | Leaf::Apply));
    let reads_parts = matches!(
        leaf,
        Leaf::Run | Leaf::Load | Leaf::Compact | Leaf::Validate | Leaf::Reconcile | Leaf::Repair
    );
    let meets = |change: &Outside| match change {
        Outside::RowWritten => true,
        Outside::PartGone | Outside::PartCut => ran && !local && reads_parts,
        Outside::TableDropped => {
            before.contains(&Leaf::Load) && matches!(leaf, Leaf::Run | Leaf::Load)
        }
        Outside::TransactionCommitted | Outside::FirstLoad => false,
    };
    let met = Outside::ALL.into_iter().filter(meets);
    met.map(Breakage::Met).collect()
}

/// The points at which `cmd` of a walk from `start` on `kind` dies; `again` says that a run of the walk delivered before it.
fn crash_points(start: Start, kind: SourceType, cmd: &Cmd, again: bool) -> Vec<&'static str> {
    let writes = || match (cmd.parsed.args.contains("validate"), start) {
        (true, _) => vec!["after_file_write", "after_manifest_update"],
        (false, Start::Chunked | Start::InitWarehouse) => vec!["manifest_before_success_marker"],
        (false, _) => vec![
            "after_file_write",
            "after_manifest_update",
            "manifest_before_success_marker",
        ],
    };
    let more: &[&str] = match (cmd.parsed.leaf, start, again) {
        (Leaf::Run, Start::LocalState, true) => return Vec::new(),
        (Leaf::Run | Leaf::Apply, Start::InitStream, true) => {
            return vec![
                "manifest_before_success_marker",
                "cdc_before_manifest",
                "cdc_after_flush_before_ack",
                "cdc_after_ack_of_parts",
            ];
        }
        (Leaf::Cdc, _, false) => return vec!["cdc_after_open"],
        (Leaf::Cdc, _, true) => {
            return vec![
                "manifest_before_success_marker",
                "cdc_before_manifest",
                "cdc_after_flush_before_ack",
                "cdc_after_ack_of_parts",
            ];
        }
        (Leaf::Load, Start::InitStream, _) => {
            return vec!["clickhouse_after_part:0", "load_after_append"];
        }
        (Leaf::Load, ..) => {
            return vec![
                "clickhouse_full_after_swap_created",
                "clickhouse_after_part:0",
                "clickhouse_full_before_swap_in",
            ];
        }
        (Leaf::StateReset, ..) => return vec!["state_reset_between_statements"],
        (Leaf::Run | Leaf::Apply, Start::InitStream, false) => &["cdc_before_manifest"],
        (Leaf::Run | Leaf::Apply, Start::Several, _)
            if matches!(LiveSource::of(kind), LiveSource::Sql(_)) =>
        {
            &["after_cursor_commit", "after_keyset_page:0"]
        }
        (Leaf::Run | Leaf::Apply, Start::Incremental | Start::LocalState, _) => {
            &["after_cursor_commit"]
        }
        (Leaf::Repair, Start::InitWarehouse, true) if cmd.parsed.args.contains("execute") => {
            return vec!["repair_after_parts", "repair_after_manifest"];
        }
        (Leaf::Run | Leaf::Apply, Start::Chunked | Start::InitWarehouse, _) => {
            &["after_chunk_file:2", "after_chunk_complete:2"]
        }
        (Leaf::Run | Leaf::Apply, ..) => &[],
        _ => return Vec::new(),
    };
    let mut points = writes();
    points.extend(more);
    points
}

/// The commands among `steps`.
fn commands<'a>(steps: &[&'a Step]) -> impl DoubleEndedIterator<Item = &'a Cmd> {
    steps.iter().filter_map(|s| match s {
        Step::Cli { cmd, .. } => Some(cmd),
        Step::Source(_) | Step::Edit(_) => None,
    })
}

/// Every breakage of the steps from `after` on, with the step it befalls.
fn breakages(
    start: Start,
    kind: SourceType,
    steps: &[&Step],
    after: usize,
) -> Vec<(usize, Breakage)> {
    let command = |i: usize| match steps.get(i) {
        Some(Step::Cli {
            cmd,
            exit: Exit::Ok,
            ..
        }) => Some(cmd),
        _ => None,
    };
    let mut out = Vec::new();
    for i in after..steps.len() {
        let Some(cmd) = command(i) else { continue };
        out.extend([Breakage::Repeated, Breakage::Skipped].map(|b| (i, b)));
        if command(i + 1).is_some() {
            out.push((i, Breakage::Swapped));
        }
        let ran =
            |j: usize| command(j).is_some_and(|c| matches!(c.parsed.leaf, Leaf::Run | Leaf::Apply));
        let again = (0..i).any(ran);
        let points = crash_points(start, kind, cmd, again);
        let writes = ["after_file_write", "after_chunk_file:2"];
        let writes = writes.iter().any(|p| points.contains(p));
        let around = around(start, cmd, again, writes);
        out.extend(around.into_iter().map(|b| (i, b)));
        let before: Vec<Leaf> = (0..i).filter_map(command).map(|c| c.parsed.leaf).collect();
        let met = outside(cmd, &before, is_local(start));
        out.extend(met.into_iter().map(|b| (i, b)));
        out.extend(
            points
                .into_iter()
                .flat_map(|p| [Breakage::Crashed(p), Breakage::Abandoned(p)].map(|b| (i, b))),
        );
    }
    out
}

/// Whether the last of an export's runs succeeded and none before it is still open or failed; one that was killed is `interrupted`.
fn finished(runs: &[String]) -> bool {
    let closed = |s: &String| s == "success" || s == "interrupted";
    runs.last().is_some_and(|s| s == "success") && runs.iter().all(closed)
}

/// Whether `code` is what `cmd` answers when a command before it was given twice, left out, given too early or died.
fn may_answer(cmd: &Cmd, configured: bool, code: &str) -> bool {
    if !configured {
        return code == "RIVET_CONFIG_FILE_UNREADABLE";
    }
    let resumed = cmd.parsed.args.contains("resume");
    let answers: &[&str] = match (cmd.parsed.leaf, resumed) {
        (Leaf::Init, _) => &["RIVET_INIT_CONFIG_EXISTS", "RIVET_INIT_CDC_NAME_TAKEN"],
        (Leaf::Plan, _) => &["RIVET_PLAN_NOTHING_TO_PLAN"],
        (Leaf::Apply, _) => &["RIVET_CLI_INPUT_UNREADABLE"],
        (Leaf::Run, true) => &[
            "RIVET_CLI_OPTION_UNSUPPORTED",
            "RIVET_DEST_ALREADY_COMPLETE",
        ],
        (Leaf::Run, false) => &["RIVET_STATE_CURSOR_STREAM_MISMATCH"],
        (Leaf::Load, _) => &["RIVET_LOAD_SPEC_MISSING", TARGET_NOT_RIVETS],
        (Leaf::Repair, _) => &[
            "RIVET_PLAN_NOTHING_TO_PLAN",
            "RIVET_STATE_CHUNK_RUN_MISSING",
            "RIVET_STATE_CHUNK_RUN_UNFINISHED",
            "RIVET_CLI_INPUT_UNREADABLE",
        ],
        (Leaf::Reconcile, _) => &[
            SOURCE_STRAYED,
            "RIVET_STATE_CHUNK_RUN_MISSING",
            "RIVET_PLAN_NOTHING_TO_PLAN",
        ],
        (Leaf::StateCopy, _) => &[
            "RIVET_STATE_COPY_TARGET_NOT_EMPTY",
            "RIVET_STATE_COPY_SOURCE_EMPTY",
        ],
        (Leaf::StateMoveTarget, _) => &["RIVET_CLI_VALUE_INVALID"],
        _ => &[],
    };
    answers.contains(&code)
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
fn walk_once(name: &str, start: Start, steps: &[&Step], choice: usize, kind: SourceType) {
    Walker::begin(start, kind).takes(name, steps, choice);
}

/// One way through a journey with `breakage` at its step `at`: every later step delivers or refuses by a code, and the page walked again from its start delivers the source. `false` when the command never reaches the point it was to die at.
fn walk_broken(
    name: &str,
    start: Start,
    steps: &[&Step],
    (at, breakage): (usize, Breakage),
    kind: SourceType,
) {
    let mut walker = Walker::begin(start, kind);
    walker.takes(name, &steps[..at], 0);
    let broken = format!(
        "{name} on {}, step {} {breakage:?}",
        kind.key_name(),
        at + 1
    );
    walker.at.clone_from(&broken);
    let mut left: Vec<usize> = (at..steps.len()).collect();
    match breakage {
        Breakage::Repeated => left.insert(0, at),
        Breakage::Skipped => drop(left.remove(0)),
        Breakage::Swapped => left.swap(0, 1),
        Breakage::Crashed(point) => walker.dies(steps[at], point),
        Breakage::Abandoned(point) => {
            walker.dies(steps[at], point);
            left.remove(0);
        }
        Breakage::Stopped => walker.stops(steps[at]),
        Breakage::Taken(what) => walker.goes_without(steps[at], what),
        Breakage::Damaged(what) => walker.meets_damage(steps[at], what),
        Breakage::Moved => walker.moves(),
        Breakage::Namesake => {
            let table = walker.tables[0].clone();
            walker.feed.namesake(&table);
        }
        Breakage::Met(change) => walker.meets(change),
    }
    walker.broken = true;
    let mut changed: Vec<usize> = (0..at).collect();
    let again = (0..steps.len()).map(|i| (true, i));
    for (again, i) in left.into_iter().map(|i| (false, i)).chain(again) {
        let pass = if again { "again " } else { "" };
        walker.at = format!("{broken}, then {pass}step {}", i + 1);
        match steps[i] {
            Step::Cli { cmd, .. } => walker.weathers(cmd),
            _ if changed.contains(&i) || !walker.config.exists() => {}
            Step::Source(change) => {
                walker.change_source(*change);
                changed.push(i);
            }
            Step::Edit(edit) => {
                walker.edit_config(*edit);
                changed.push(i);
            }
        }
    }
    if walker.stopped {
        return;
    }
    walker.at = format!("{broken}, at the end");
    let ends = commands(steps).rfind(|cmd| !crash_points(start, kind, cmd, false).is_empty());
    match ends.map(|cmd| (cmd, cmd.parsed.leaf)) {
        Some((cmd, Leaf::Run | Leaf::Apply)) => walker.holds_what_was_asked(cmd),
        Some((_, Leaf::Load)) => walker.landed(),
        _ => {}
    }
}

/// Which breakages of a cell one run walks: a night's share, so that every one of them has its turn, or those a person asks for.
#[derive(Debug)]
enum Sample {
    /// The share of this day: `RIVET_JOURNEY_SEED=<number>`, else the days since 1970 in UTC.
    Share(usize),
    /// `RIVET_JOURNEY_SEED=all`.
    All,
    /// `RIVET_JOURNEY_SEED=<words of a printed line>`, such as `step 3 Repeated`.
    Named(String),
}

impl Sample {
    /// The breakages of a cell one run walks.
    const SHARE: usize = 4;

    /// What the environment asks for.
    fn asked() -> Self {
        match std::env::var("RIVET_JOURNEY_SEED") {
            Err(_) => {
                let now = std::time::SystemTime::now();
                let since = now.duration_since(std::time::UNIX_EPOCH).expect("a clock");
                Self::Share(usize::try_from(since.as_secs() / 86_400).expect("a day"))
            }
            Ok(all) if all == "all" => Self::All,
            Ok(asked) => asked.parse().map_or(Self::Named(asked), Self::Share),
        }
    }

    /// The breakages of `all` this run walks.
    fn of<'a, S>(
        &self,
        all: Vec<(&'a String, S, (usize, Breakage))>,
    ) -> Vec<(&'a String, S, (usize, Breakage))> {
        let shares = all.len().div_ceil(Self::SHARE).max(1);
        let picked = |i: usize, name: &str, what: (usize, Breakage)| match self {
            Self::Share(day) => i % shares == day % shares,
            Self::All => true,
            Self::Named(words) => told(name, what).contains(words.as_str()),
        };
        let numbered = all.into_iter().enumerate();
        numbered
            .filter(|(i, (name, _, what))| picked(*i, name, *what))
            .map(|(_, one)| one)
            .collect()
    }
}

/// How a breakage is printed.
fn told(name: &str, (at, breakage): (usize, Breakage)) -> String {
    format!("{name} step {} {breakage:?}", at + 1)
}

/// The breakages of journey `id` on `kind` this run's [`Sample`] holds.
fn walk_the_breakages(id: &str, kind: SourceType) {
    let _driven = Driven::stack(kind);
    let journey = journey(id);
    let start = journey.start().expect("a generated cell has a walk");
    let mut all = Vec::new();
    let walks = journey.walks();
    for (n, (name, steps)) in walks.iter().enumerate() {
        let after = n.checked_sub(1).map_or(0, |b| journey.branches[b].after);
        all.extend(
            breakages(start, kind, steps, after)
                .into_iter()
                .map(|b| (name, steps, b)),
        );
    }
    let asked = Sample::asked();
    eprintln!("RIVET-JOURNEY-SEED {asked:?} of {} breakages", all.len());
    let mut red = Vec::new();
    for (name, steps, what) in asked.of(all) {
        let t0 = std::time::Instant::now();
        let one = std::panic::AssertUnwindSafe(|| walk_broken(name, start, steps, what, kind));
        let how = match std::panic::catch_unwind(one) {
            Ok(()) => "ok",
            Err(why) => {
                let why = why
                    .downcast_ref::<String>()
                    .cloned()
                    .unwrap_or_else(|| "a panic without a text".to_string());
                eprintln!("{why}");
                red.push(why);
                "RED"
            }
        };
        let (on, took) = (kind.key_name(), t0.elapsed());
        eprintln!("RIVET-JOURNEY {} on {on}: {how} {took:?}", told(name, what));
    }
    assert!(red.is_empty(), "{} red:\n{}", red.len(), red.join("\n\n"));
}

/// The exit class a refusal with `code` ends by; what stands around these walks is refused for good, not for a moment.
fn class_of(code: &Code) -> ExitClass {
    match code.kind {
        ErrorKind::Refusal => ExitClass::Refusal,
        ErrorKind::Busy | ErrorKind::Transient | ErrorKind::Environment(Retry::Always) => {
            ExitClass::Retryable
        }
        ErrorKind::Usage | ErrorKind::Environment(Retry::Never | Retry::ByCause) => {
            ExitClass::Generic
        }
        ErrorKind::Internal => ExitClass::Internal,
        ErrorKind::Integrity => ExitClass::DataIntegrity,
        ErrorKind::Drift => ExitClass::SchemaDrift,
    }
}

/// One unhappy path: after the steps before it the command is refused twice, what the page tells leads out, the command delivers.
fn walk_out(journey: &Journey, start: Start, path: &Unhappy, kind: SourceType) {
    let (id, on) = (&journey.id, kind.key_name());
    let Mutation::Refuse(code) = path.mutation else {
        eprintln!(
            "RIVET-JOURNEY {id} killed at `{}` on {on}: ClickHouse collapses the change log by itself, a compact has nothing to interrupt",
            path.cmd.text
        );
        return;
    };
    let steps: Vec<&Step> = journey.steps.iter().take(path.after).collect();
    let name = format!("{id} into {}", code.id);
    let mut walker = Walker::begin(start, kind);
    if id == "j13_state_refusals" {
        walker.state_url = Some(String::new());
    }
    let migrates = ["RIVET_STATE_MIGRATION_LOCKED", "RIVET_STATE_BACKUP_FAILED"];
    if !migrates.contains(&code.id) {
        walker.takes(&name, &steps, 0);
    } else if !walker.by_the_older_release(&steps) {
        return;
    }
    walker.at = format!("{name} on {on}");
    let Some(mend) = walker.spoil(code.id) else {
        eprintln!("RIVET-JOURNEY {name} on {on}: the source has no such case");
        return;
    };
    walker.refuses_twice(&path.cmd, code.id, class_of(code));
    walker.broken = true;
    if let Some(remedy) = &path.remedy {
        walker.succeeds(remedy);
    }
    mend(&mut walker);
    walker.succeeds(path.then.as_ref().unwrap_or(&path.cmd));
    eprintln!("RIVET-JOURNEY {name} on {on}: ok");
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
fn j01_quickstart_broken_postgres() {
    walk_the_breakages("j01_quickstart", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j01_quickstart_mysql() {
    walk("j01_quickstart", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j01_quickstart_broken_mysql() {
    walk_the_breakages("j01_quickstart", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j01_quickstart_mssql() {
    walk("j01_quickstart", SourceType::Mssql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j01_quickstart_broken_mssql() {
    walk_the_breakages("j01_quickstart", SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j01_quickstart_oracle() {
    walk("j01_quickstart", SourceType::Oracle)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j01_quickstart_broken_oracle() {
    walk_the_breakages("j01_quickstart", SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j01_quickstart_mongo() {
    walk("j01_quickstart", SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j01_quickstart_broken_mongo() {
    walk_the_breakages("j01_quickstart", SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j02_readiness_postgres() {
    walk("j02_readiness", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j02_readiness_broken_postgres() {
    walk_the_breakages("j02_readiness", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j02_readiness_mysql() {
    walk("j02_readiness", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j02_readiness_broken_mysql() {
    walk_the_breakages("j02_readiness", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j02_readiness_mssql() {
    walk("j02_readiness", SourceType::Mssql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j02_readiness_broken_mssql() {
    walk_the_breakages("j02_readiness", SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j02_readiness_oracle() {
    walk("j02_readiness", SourceType::Oracle)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j02_readiness_broken_oracle() {
    walk_the_breakages("j02_readiness", SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j02_readiness_mongo() {
    walk("j02_readiness", SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j02_readiness_broken_mongo() {
    walk_the_breakages("j02_readiness", SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j03_observe_postgres() {
    walk("j03_observe", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j03_observe_broken_postgres() {
    walk_the_breakages("j03_observe", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j03_observe_mysql() {
    walk("j03_observe", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j03_observe_broken_mysql() {
    walk_the_breakages("j03_observe", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j03_observe_mssql() {
    walk("j03_observe", SourceType::Mssql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j03_observe_broken_mssql() {
    walk_the_breakages("j03_observe", SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j03_observe_oracle() {
    walk("j03_observe", SourceType::Oracle)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j03_observe_broken_oracle() {
    walk_the_breakages("j03_observe", SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j03_observe_mongo() {
    walk("j03_observe", SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j03_observe_broken_mongo() {
    walk_the_breakages("j03_observe", SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j04_incremental_postgres() {
    walk("j04_incremental", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j04_incremental_broken_postgres() {
    walk_the_breakages("j04_incremental", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j04_incremental_mysql() {
    walk("j04_incremental", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j04_incremental_broken_mysql() {
    walk_the_breakages("j04_incremental", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j04_incremental_mssql() {
    walk("j04_incremental", SourceType::Mssql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j04_incremental_broken_mssql() {
    walk_the_breakages("j04_incremental", SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j04_incremental_oracle() {
    walk("j04_incremental", SourceType::Oracle)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j04_incremental_broken_oracle() {
    walk_the_breakages("j04_incremental", SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j05_plan_apply_postgres() {
    walk("j05_plan_apply", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j05_plan_apply_broken_postgres() {
    walk_the_breakages("j05_plan_apply", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j05_plan_apply_mysql() {
    walk("j05_plan_apply", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j05_plan_apply_broken_mysql() {
    walk_the_breakages("j05_plan_apply", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j05_plan_apply_mssql() {
    walk("j05_plan_apply", SourceType::Mssql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j05_plan_apply_broken_mssql() {
    walk_the_breakages("j05_plan_apply", SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j05_plan_apply_oracle() {
    walk("j05_plan_apply", SourceType::Oracle)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j05_plan_apply_broken_oracle() {
    walk_the_breakages("j05_plan_apply", SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j05_plan_apply_mongo() {
    walk("j05_plan_apply", SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j05_plan_apply_broken_mongo() {
    walk_the_breakages("j05_plan_apply", SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j06_warehouse_batch_postgres() {
    walk("j06_warehouse_batch", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j06_warehouse_batch_broken_postgres() {
    walk_the_breakages("j06_warehouse_batch", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j06_warehouse_batch_mysql() {
    walk("j06_warehouse_batch", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j06_warehouse_batch_broken_mysql() {
    walk_the_breakages("j06_warehouse_batch", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j06_warehouse_batch_mssql() {
    walk("j06_warehouse_batch", SourceType::Mssql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j06_warehouse_batch_broken_mssql() {
    walk_the_breakages("j06_warehouse_batch", SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j06_warehouse_batch_oracle() {
    walk("j06_warehouse_batch", SourceType::Oracle)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j06_warehouse_batch_broken_oracle() {
    walk_the_breakages("j06_warehouse_batch", SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j06_warehouse_batch_mongo() {
    walk("j06_warehouse_batch", SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j06_warehouse_batch_broken_mongo() {
    walk_the_breakages("j06_warehouse_batch", SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j07_cdc_cycle_postgres() {
    walk("j07_cdc_cycle", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j07_cdc_cycle_broken_postgres() {
    walk_the_breakages("j07_cdc_cycle", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j07_cdc_cycle_mysql() {
    walk("j07_cdc_cycle", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j07_cdc_cycle_broken_mysql() {
    walk_the_breakages("j07_cdc_cycle", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j07_cdc_cycle_mssql() {
    walk("j07_cdc_cycle", SourceType::Mssql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j07_cdc_cycle_broken_mssql() {
    walk_the_breakages("j07_cdc_cycle", SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j07_cdc_cycle_oracle() {
    walk("j07_cdc_cycle", SourceType::Oracle)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j07_cdc_cycle_broken_oracle() {
    walk_the_breakages("j07_cdc_cycle", SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j07_cdc_cycle_mongo() {
    walk("j07_cdc_cycle", SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j07_cdc_cycle_broken_mongo() {
    walk_the_breakages("j07_cdc_cycle", SourceType::Mongo)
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
fn j18_cdc_beside_batch_postgres() {
    walk("j18_cdc_beside_batch", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j18_cdc_beside_batch_broken_postgres() {
    walk_the_breakages("j18_cdc_beside_batch", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j18_cdc_beside_batch_mysql() {
    walk("j18_cdc_beside_batch", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j18_cdc_beside_batch_broken_mysql() {
    walk_the_breakages("j18_cdc_beside_batch", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j18_cdc_beside_batch_mssql() {
    walk("j18_cdc_beside_batch", SourceType::Mssql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j18_cdc_beside_batch_broken_mssql() {
    walk_the_breakages("j18_cdc_beside_batch", SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j18_cdc_beside_batch_oracle() {
    walk("j18_cdc_beside_batch", SourceType::Oracle)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j18_cdc_beside_batch_broken_oracle() {
    walk_the_breakages("j18_cdc_beside_batch", SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j18_cdc_beside_batch_mongo() {
    walk("j18_cdc_beside_batch", SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j18_cdc_beside_batch_broken_mongo() {
    walk_the_breakages("j18_cdc_beside_batch", SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j09_interrupted_run_postgres() {
    walk("j09_interrupted_run", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j09_interrupted_run_broken_postgres() {
    walk_the_breakages("j09_interrupted_run", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j09_interrupted_run_mysql() {
    walk("j09_interrupted_run", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j09_interrupted_run_broken_mysql() {
    walk_the_breakages("j09_interrupted_run", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j09_interrupted_run_mssql() {
    walk("j09_interrupted_run", SourceType::Mssql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j09_interrupted_run_broken_mssql() {
    walk_the_breakages("j09_interrupted_run", SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j09_interrupted_run_oracle() {
    walk("j09_interrupted_run", SourceType::Oracle)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j09_interrupted_run_broken_oracle() {
    walk_the_breakages("j09_interrupted_run", SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j10_verify_with_duckdb_postgres() {
    walk("j10_verify_with_duckdb", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j10_verify_with_duckdb_broken_postgres() {
    walk_the_breakages("j10_verify_with_duckdb", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j10_verify_with_duckdb_mysql() {
    walk("j10_verify_with_duckdb", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j10_verify_with_duckdb_broken_mysql() {
    walk_the_breakages("j10_verify_with_duckdb", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j10_verify_with_duckdb_mssql() {
    walk("j10_verify_with_duckdb", SourceType::Mssql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j10_verify_with_duckdb_broken_mssql() {
    walk_the_breakages("j10_verify_with_duckdb", SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j10_verify_with_duckdb_oracle() {
    walk("j10_verify_with_duckdb", SourceType::Oracle)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j10_verify_with_duckdb_broken_oracle() {
    walk_the_breakages("j10_verify_with_duckdb", SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j10_verify_with_duckdb_mongo() {
    walk("j10_verify_with_duckdb", SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j10_verify_with_duckdb_broken_mongo() {
    walk_the_breakages("j10_verify_with_duckdb", SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j12_state_copy_postgres() {
    walk("j12_state_copy", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j12_state_copy_broken_postgres() {
    walk_the_breakages("j12_state_copy", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j12_state_copy_mysql() {
    walk("j12_state_copy", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j12_state_copy_broken_mysql() {
    walk_the_breakages("j12_state_copy", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j12_state_copy_mssql() {
    walk("j12_state_copy", SourceType::Mssql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j12_state_copy_broken_mssql() {
    walk_the_breakages("j12_state_copy", SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j12_state_copy_oracle() {
    walk("j12_state_copy", SourceType::Oracle)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j12_state_copy_broken_oracle() {
    walk_the_breakages("j12_state_copy", SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j13_state_refusals_postgres() {
    walk("j13_state_refusals", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j13_state_refusals_broken_postgres() {
    walk_the_breakages("j13_state_refusals", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j13_state_refusals_mysql() {
    walk("j13_state_refusals", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j13_state_refusals_broken_mysql() {
    walk_the_breakages("j13_state_refusals", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j13_state_refusals_mssql() {
    walk("j13_state_refusals", SourceType::Mssql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j13_state_refusals_broken_mssql() {
    walk_the_breakages("j13_state_refusals", SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j13_state_refusals_oracle() {
    walk("j13_state_refusals", SourceType::Oracle)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j13_state_refusals_broken_oracle() {
    walk_the_breakages("j13_state_refusals", SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j13_state_refusals_mongo() {
    walk("j13_state_refusals", SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j13_state_refusals_broken_mongo() {
    walk_the_breakages("j13_state_refusals", SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j14_airflow_postgres() {
    walk("j14_airflow", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j14_airflow_broken_postgres() {
    walk_the_breakages("j14_airflow", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j14_airflow_mysql() {
    walk("j14_airflow", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j14_airflow_broken_mysql() {
    walk_the_breakages("j14_airflow", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j14_airflow_mssql() {
    walk("j14_airflow", SourceType::Mssql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j14_airflow_broken_mssql() {
    walk_the_breakages("j14_airflow", SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j14_airflow_oracle() {
    walk("j14_airflow", SourceType::Oracle)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j14_airflow_broken_oracle() {
    walk_the_breakages("j14_airflow", SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j14_airflow_mongo() {
    walk("j14_airflow", SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j14_airflow_broken_mongo() {
    walk_the_breakages("j14_airflow", SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j15_type_report_postgres() {
    walk("j15_type_report", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j15_type_report_broken_postgres() {
    walk_the_breakages("j15_type_report", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j15_type_report_mysql() {
    walk("j15_type_report", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j15_type_report_broken_mysql() {
    walk_the_breakages("j15_type_report", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j15_type_report_mssql() {
    walk("j15_type_report", SourceType::Mssql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j15_type_report_broken_mssql() {
    walk_the_breakages("j15_type_report", SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j15_type_report_oracle() {
    walk("j15_type_report", SourceType::Oracle)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j15_type_report_broken_oracle() {
    walk_the_breakages("j15_type_report", SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j15_type_report_mongo() {
    walk("j15_type_report", SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j15_type_report_broken_mongo() {
    walk_the_breakages("j15_type_report", SourceType::Mongo)
}

#[test]
#[ignore = "live: the built binary alone"]
fn j16_tooling() {
    walk_the_binary("j16_tooling")
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j17_audit_postgres() {
    walk("j17_audit", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j17_audit_broken_postgres() {
    walk_the_breakages("j17_audit", SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j17_audit_mysql() {
    walk("j17_audit", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j17_audit_broken_mysql() {
    walk_the_breakages("j17_audit", SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j17_audit_mssql() {
    walk("j17_audit", SourceType::Mssql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn j17_audit_broken_mssql() {
    walk_the_breakages("j17_audit", SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j17_audit_oracle() {
    walk("j17_audit", SourceType::Oracle)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn j17_audit_broken_oracle() {
    walk_the_breakages("j17_audit", SourceType::Oracle)
}

// @generated end
