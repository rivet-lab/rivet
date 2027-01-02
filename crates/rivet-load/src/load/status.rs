//! What an operator asks of the receiving side of a config: its loads, its warehouse tables and its stores. Every answer only reads.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::SystemTime;

use anyhow::{Context as _, Result};

use crate::config::{
    Config, DestinationConfig, DestinationCredential, DestinationType, declared_exports,
};
use crate::destination::ObjectMeta;
use crate::load::ObjectKind;
use crate::load::ledger::target_of;
use crate::load::orchestrate::{already_loaded, staged_runs};
use crate::load::plan::{LoadPlan, Selection, plan_loads};
use crate::load::reconcile::select_runs;
use crate::load::result::JobJournal;
use crate::load::target::Targets;
use crate::source::ServerRows;
use crate::source::server_stats::Told;
use crate::state::{LoadRecord, LoadStatus, StateStore};
use crate::workers::run_each;

/// A question about the receiving side.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReceiverQuestion {
    Loads,
    Warehouse,
    Stores,
}

impl ReceiverQuestion {
    /// Every question, in the order the tools are listed.
    pub const ALL: [Self; 3] = [Self::Loads, Self::Warehouse, Self::Stores];
}

/// What the receiving side of the config at `path` says to `question`.
pub fn ask_receiver(
    question: ReceiverQuestion,
    path: &str,
    targets: &Arc<dyn Targets>,
) -> Result<Told> {
    match question {
        ReceiverQuestion::Loads => of_plans(path, targets, LOADS, |plan, state, answer| {
            let row = load_row(plan, state)?;
            if answer.rows.is_empty() {
                answer.notes.push(UNSEEN_LOSS.into());
            }
            answer.rows.push(row);
            Ok(())
        }),
        ReceiverQuestion::Warehouse => warehouse(path, targets),
        ReceiverQuestion::Stores => stores(&Config::load(path)?),
    }
}

/// The rows of one answer, with a note for each thing that could not be read.
struct Answer {
    headers: &'static [&'static str],
    rows: Vec<Vec<String>>,
    notes: Vec<String>,
}

impl Answer {
    /// An answer with the columns `headers`.
    fn of(headers: &'static [&'static str]) -> Self {
        Self {
            headers,
            rows: Vec::new(),
            notes: Vec::new(),
        }
    }

    /// Say that `what` could not be read, and why.
    fn unread(&mut self, what: &str, e: &anyhow::Error) {
        self.notes
            .push(format!("{what}: {}", crate::redact::redact_error(e)));
    }

    /// The answer as the tools show it.
    fn told(self) -> Told {
        let notes: Vec<&str> = self.notes.iter().map(|n| n.trim_end_matches('.')).collect();
        let note = (!notes.is_empty()).then(|| notes.join(".\nNote: "));
        Told::Rows(ServerRows {
            headers: self.headers.iter().map(ToString::to_string).collect(),
            rows: self.rows,
            note,
        })
    }
}

/// The plan of every table the config loads; where the config does not plan as a whole, each export that does, and a note for each that does not.
fn plans_of(
    path: &str,
    config: &Config,
    targets: &Arc<dyn Targets>,
    answer: &mut Answer,
) -> Result<Vec<LoadPlan>> {
    if let Ok(plans) = plan_loads(path, &Selection::default(), targets) {
        return Ok(plans);
    }
    let mut plans = Vec::new();
    for export in declared_exports(config, None)? {
        let alone = Selection {
            export: Some(export.name.clone()),
            table: None,
        };
        match plan_loads(path, &alone, targets) {
            Ok(found) => plans.extend(found),
            Err(e) => answer.unread(&format!("export {}", export.name), &e),
        }
    }
    Ok(plans)
}

/// The answer `row` adds to for each table the config loads; a table that cannot be read is a note, and the others are shown.
fn of_plans(
    path: &str,
    targets: &Arc<dyn Targets>,
    headers: &'static [&'static str],
    row: impl Fn(&LoadPlan, &StateStore, &mut Answer) -> Result<()>,
) -> Result<Told> {
    let config = Config::load(path)?;
    if config.load.is_none() {
        return Ok(Told::CannotTell(
            "the config has no `load:` block, so rivet loads nothing into a warehouse".into(),
        ));
    }
    if let Some(why) = StateStore::unreadable_without_a_write(path)? {
        return Ok(Told::CannotTell(why));
    }
    let mut answer = Answer::of(headers);
    let plans = plans_of(path, &config, targets, &mut answer)?;
    let state = StateStore::open(path)?;
    for plan in &plans {
        if let Err(e) = row(plan, &state, &mut answer) {
            answer.unread(&format!("table {}", plan.table), &e);
        }
        if let Some(refusal) = &plan.refusal {
            answer
                .notes
                .push(format!("table {} cannot load: {refusal}", plan.table));
        }
    }
    Ok(answer.told())
}

const LOADS: &[&str] = &[
    "export",
    "table",
    "mode",
    "loaded_at",
    "loaded_rows",
    "last_attempt",
    "attempted_at",
    "waiting_runs",
    "waiting_rows",
    "waiting_since",
    "running_runs",
];

/// What the columns of a waiting run cannot tell.
const UNSEEN_LOSS: &str = "waiting runs are found by the manifests in the store: a finished run whose files were removed before a load took them is not counted, and whether the files of a waiting run still exist was not checked";

/// Whether `load` ended without an error.
fn ended_well(load: &LoadRecord) -> bool {
    load.status == LoadStatus::Success.as_str()
}

/// What was loaded into the table of `plan`, and which finished exports still wait for a load.
fn load_row(plan: &LoadPlan, state: &StateStore) -> Result<Vec<String>> {
    let loader = plan
        .targets
        .build_loader(plan, "status", &JobJournal::default());
    let target = target_of(loader.as_ref(), state, &plan.table)?;
    let success = state.loads().last_filled_load(&target)?;
    let last = state.loads().recent_loads_of(&target, 1)?;
    let (success, last) = (success.as_ref(), last.first());

    let store = crate::load::open_store(&plan.destination)?;
    let staged = staged_runs(&store, plan, state).context("reading the exported files")?;
    let running = staged.writers();
    let loaded = already_loaded(state, plan, &target)?;
    let mut waiting = select_runs(staged.keyed, &loaded, plan.mode)?;
    waiting.retain(|(_, run)| !loaded.contains(&run.run_id));
    let rows: i64 = waiting.iter().map(|(_, run)| run.row_count).sum();
    let since = waiting
        .iter()
        .map(|(_, run)| run.finished_at.as_str())
        .min();

    let text = |cell: Option<String>| cell.unwrap_or_else(|| "-".into());
    Ok(vec![
        plan.export_name.clone(),
        target.table.clone(),
        plan.mode.ledger_str().into(),
        text(success.map(|l| to_the_second(&l.finished_at))),
        text(success.map(|l| l.rows_loaded.to_string())),
        text(
            last.map(|l| match ended_well(l) && l.source_run_ids.is_empty() {
                true => "success, nothing new".into(),
                false => l.status.clone(),
            }),
        ),
        text(last.map(|l| to_the_second(&l.finished_at))),
        waiting.len().to_string(),
        rows.to_string(),
        text(since.map(to_the_second)),
        running.to_string(),
    ])
}

const TABLES: &[&str] = &["export", "table", "object", "rows"];

/// Whether the warehouse lets the load in, and what it holds under the name of each table.
fn warehouse(path: &str, targets: &Arc<dyn Targets>) -> Result<Told> {
    let config = Config::load(path)?;
    if let Some(load) = &config.load {
        let of = targets.warehouse_of(&load.target);
        let mut asked = Vec::new();
        for export in declared_exports(&config, None)? {
            if !of.reads_from(export.destination.destination_type) {
                continue;
            }
            let credential = match of.asks_with_the_destination_credential() {
                true => DestinationCredential::choose(
                    &export.destination,
                    &format!("export '{}'", export.name),
                )?,
                false => DestinationCredential::Ambient,
            };
            if asked.contains(&credential) {
                continue;
            }
            if let Some(missing) = targets.ask_warehouse(&load.target, &credential)? {
                return Ok(Told::CannotTell(missing.text));
            }
            asked.push(credential);
        }
    }
    let told = of_plans(path, targets, TABLES, |plan, state, answer| {
        let loader = plan
            .targets
            .build_loader(plan, "status", &JobJournal::default());
        let own =
            state
                .loads()
                .has_landed_load(&target_of(loader.as_ref(), state, &plan.table)?)?;
        let log = format!("{}__changes", plan.table);
        for table in [&plan.table, &log] {
            let kind = loader.object_kind(table)?;
            if kind == ObjectKind::Absent && *table == plan.table && own {
                answer.notes.push(format!(
                    "table {table}: rivet has loaded it, and the warehouse shows this login no such table: it was dropped or renamed, or the login may not see it"
                ));
            }
            if kind == ObjectKind::Absent && *table == log {
                continue;
            }
            let count = match kind {
                ObjectKind::Table | ObjectKind::View if own => match loader.row_count(table) {
                    Ok(rows) => rows.to_string(),
                    Err(e) => {
                        answer.notes.push(uncounted(table, &e));
                        "-".into()
                    }
                },
                ObjectKind::Table | ObjectKind::View => {
                    answer.notes.push(format!(
                        "table {table}: no load of rivet into it is known, so what stands there is not rivet's and was not counted"
                    ));
                    "-".into()
                }
                ObjectKind::Absent | ObjectKind::Other => "-".into(),
            };
            answer.rows.push(vec![
                plan.export_name.clone(),
                loader.fqtn(table),
                named(kind).into(),
                count,
            ]);
        }
        Ok(())
    })?;
    match (told, config.load.is_some()) {
        (Told::CannotTell(why), true) => Ok(Told::CannotTell(format!(
            "the warehouse lets the load in, but which tables are rivet's is not known: {why}"
        ))),
        (told, _) => Ok(told),
    }
}

/// That the rows of `table` could not be counted: the code of `e` alone, since the text of a warehouse may hold values of the table.
fn uncounted(table: &str, e: &anyhow::Error) -> String {
    let code = crate::error::registered_code(e).map_or("no code", |code| code.id);
    format!("table {table}: its rows could not be counted ({code})")
}

/// `kind` in the words of an operator.
fn named(kind: ObjectKind) -> &'static str {
    match kind {
        ObjectKind::Absent => "absent",
        ObjectKind::Table => "table",
        ObjectKind::View => "view",
        ObjectKind::Other => "another object",
    }
}

const STORES: &[&str] = &[
    "place",
    "exports",
    "files",
    "data_files",
    "bytes",
    "newest_at",
    "newest_file",
];

/// What lies in each store the exports of `config` write to.
fn stores(config: &Config) -> Result<Told> {
    let mut places: BTreeMap<String, (DestinationConfig, Vec<String>)> = BTreeMap::new();
    let mut answer = Answer::of(STORES);
    for export in declared_exports(config, None)? {
        if export.destination.destination_type == DestinationType::Stdout {
            answer.notes.push(format!(
                "export {} writes to standard output, which keeps nothing",
                export.name
            ));
            continue;
        }
        let place = fixed_place(&export.destination, &export.name);
        let held = places
            .entry(place.uri())
            .or_insert_with(|| (place, Vec::new()));
        held.1.push(export.name);
    }
    let places: Vec<_> = places.into_iter().collect();
    let listings = run_each(&places, |(_, (place, _))| {
        crate::destination::create_destination(place).and_then(|store| store.list_prefix(""))
    });
    for ((uri, (_, exports)), listed) in places.iter().zip(listings) {
        match listed {
            Ok(files) => answer.rows.push(store_row(uri, exports, &files)),
            Err(e) => answer.unread(uri, &e),
        }
    }
    answer.notes.push(
        "only reading was tried; `rivet doctor` proves that the store can be written".to_string(),
    );
    Ok(answer.told())
}

/// The directory every file of `export` lies under on any day: its destination up to the first part a run fills in.
fn fixed_place(destination: &DestinationConfig, export: &str) -> DestinationConfig {
    use crate::destination::placeholder::{PlaceholderContext, expand_destination};
    let named = expand_destination(
        destination.clone(),
        &PlaceholderContext::keeping_date(export),
    );
    let fixed = |at: String| match at.split_once('{') {
        None => at,
        Some((before, _)) => match before.rsplit_once('/') {
            Some((dir, _)) => format!("{dir}/"),
            None => String::new(),
        },
    };
    DestinationConfig {
        path: named.path.map(fixed).filter(|p| !p.is_empty()),
        prefix: named.prefix.map(fixed),
        ..destination.clone()
    }
}

/// The row of the store at `uri` that holds `files`; the newest is looked for among the exported ones.
fn store_row(uri: &str, exports: &[String], files: &[ObjectMeta]) -> Vec<String> {
    let data: Vec<&ObjectMeta> = files.iter().filter(|f| is_data(&f.key)).collect();
    let bytes: u64 = files.iter().map(|f| f.size_bytes).sum();
    let newest = data.iter().max_by_key(|f| f.modified);
    vec![
        uri.to_string(),
        exports.join(", "),
        files.len().to_string(),
        data.len().to_string(),
        bytes.to_string(),
        newest
            .and_then(|f| f.modified)
            .map_or_else(|| "-".into(), at),
        newest.map_or_else(|| "-".into(), |f| f.key.clone()),
    ]
}

/// Whether `key` is an exported file, not what rivet keeps beside it.
fn is_data(key: &str) -> bool {
    let key = key.to_ascii_lowercase();
    [
        ".parquet",
        ".csv",
        ".csv.gz",
        ".csv.zst",
        ".csv.snappy",
        ".csv.lz4",
    ]
    .iter()
    .any(|ending| key.ends_with(ending))
}

/// The recorded time `text` in UTC, to the second; as it stands when it is none.
fn to_the_second(text: &str) -> String {
    chrono::DateTime::parse_from_rfc3339(text).map_or_else(|_| text.into(), |t| at(t.into()))
}

/// `time` in UTC, to the second.
fn at(time: SystemTime) -> String {
    chrono::DateTime::<chrono::Utc>::from(time).to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

#[cfg(test)]
mod tests {
    use crate::config::DestinationConfig;
    use crate::destination::ObjectMeta;
    use crate::load::status::{fixed_place, is_data, store_row, to_the_second, uncounted};
    use std::time::{Duration, SystemTime};

    /// The part of a destination that no run fills in ends at a whole directory.
    #[test]
    fn a_place_ends_at_the_last_directory_no_run_fills_in() {
        let fixed = |path: &str| {
            let at = DestinationConfig {
                path: Some(path.into()),
                prefix: Some(path.into()),
                ..Default::default()
            };
            let place = fixed_place(&at, "orders");
            (place.path, place.prefix.unwrap())
        };
        for (path, place) in [
            ("out/{export}/", "out/orders/"),
            ("out/{export}/{date}/", "out/orders/"),
            ("out/day={date}/x", "out/"),
            ("/{date}/", "/"),
        ] {
            assert_eq!(fixed(path), (Some(place.into()), place.to_string()));
        }
        assert_eq!(fixed("{date}/x"), (None, String::new()));
    }

    /// Exported files are told from what rivet keeps beside them, and the newest is the last written.
    #[test]
    fn a_store_counts_data_apart_and_names_the_newest() {
        assert!(
            ["a.parquet", "A.CSV", "a.csv.gz", "a.csv.zst"]
                .into_iter()
                .all(is_data)
        );
        assert!(
            !["manifest.json", "_SUCCESS", "a.parquet.tmp"]
                .into_iter()
                .any(is_data)
        );
        let file = |key: &str, size_bytes, second| ObjectMeta {
            key: key.into(),
            size_bytes,
            modified: Some(SystemTime::UNIX_EPOCH + Duration::from_secs(second)),
            content_md5: None,
        };
        let files = [
            file("a.parquet", 3, 1),
            file("manifest.json", 4, 61),
            file("b.parquet", 5, 2),
        ];
        let row = store_row("s3://b/", &["x".into(), "y".into()], &files);
        let told = [
            "s3://b/",
            "x, y",
            "3",
            "2",
            "12",
            "1970-01-01T00:00:02Z",
            "b.parquet",
        ];
        assert_eq!(row, told);
        assert_eq!(
            store_row("s3://b/", &["x".into()], &[])[2..],
            ["0", "0", "0", "-", "-"]
        );
    }

    /// A count that failed is told by its code, without the text that may hold a value of the table.
    #[test]
    fn a_failed_count_shows_no_text_of_the_warehouse() {
        let refusal = crate::error::codes::LOAD_WAREHOUSE_ANSWER_UNREADABLE;
        let coded = crate::error::coded(refusal, "card 4111").context("counting");
        let told = uncounted("orders", &coded);
        assert!(
            told.contains(refusal.id) && !told.contains("4111"),
            "{told}"
        );
    }

    /// A recorded time is told in UTC; what is no time stands as it is.
    #[test]
    fn a_time_is_told_in_utc() {
        assert_eq!(
            to_the_second("2027-01-01T12:00:00.9+02:00"),
            "2027-01-01T10:00:00Z"
        );
        assert_eq!(to_the_second("soon"), "soon");
    }
}
