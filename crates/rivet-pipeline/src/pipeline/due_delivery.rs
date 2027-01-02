//! **Layer: Execution** — the runs the state says are still due at a prefix `validate` grades, and how their rows come back.

use std::collections::{BTreeMap, BTreeSet};

use chrono::NaiveDate;

use crate::config::{Config, DestinationConfig, ExportConfig, SourceConfig};
use crate::destination::ObjectMeta;
use crate::manifest::census::ManifestCensus;
use crate::manifest::{ManifestPart, PartStatus, RunManifest, join_key, run_unique_manifest_name};
use crate::pipeline::commit;
use crate::pipeline::finalize::{stands_on_a_later_day, warn_of_untold_runs};
use crate::pipeline::manifest_reconcile::{PartPresence, outside_quarantine};
use crate::pipeline::prefix_gate::mode_class;
use crate::pipeline::prefix_verdict::ModeClass;
use crate::pipeline::validate_manifest::{Failure, GoneRuns};
use crate::redact::coded_line;
use crate::state::{FileRecord, PromisedRun, RunScope, StateStore};

/// How the rows of a lost or damaged delivery come back, by what the export can read again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Way {
    /// The export knows the key range of each run and reads it again.
    ReadAgain,
    /// Every run delivers the whole export.
    RunAgain,
    /// The source's log may have moved on: only a new baseline holds every row.
    NewBaseline,
}

/// The way back of one export, with the command that runs it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WayBack {
    way: Way,
    /// The config and the export, as a command takes them.
    asked: String,
}

impl WayBack {
    /// The way back of `export` of the config at `config_path`.
    pub(crate) fn of(config: &Config, config_path: &str, export: &ExportConfig) -> Self {
        let declared = export
            .partition_window
            .as_ref()
            .map_or(&export.name, |window| &window.parent);
        Self {
            way: match mode_class(config, export) {
                ModeClass::Cursor => Way::ReadAgain,
                ModeClass::Cdc => Way::NewBaseline,
                ModeClass::Snapshot
                | ModeClass::CheckpointedPaging
                | ModeClass::UncheckpointedPaging
                | ModeClass::SplitUnit => Way::RunAgain,
            },
            asked: format!("-c {config_path} --export {declared}"),
        }
    }

    /// Whether every run delivers the whole export, so that the last one answers for it alone.
    pub(crate) fn is_any_run(&self) -> bool {
        self.way == Way::RunAgain
    }

    /// The way back of a prefix no recorded run delivered to: a run delivers it.
    pub(crate) fn of_an_undelivered(self) -> Self {
        Self {
            way: Way::RunAgain,
            ..self
        }
    }

    /// The way back as `validate` prints it; `altered` says that a part stands there changed.
    pub(crate) fn told(&self, altered: bool) -> String {
        let way = self.rows_return(altered);
        if altered || self.is_any_run() {
            return way;
        }
        format!(
            "{way}. If your own job took the files on purpose, do not: the rows would be delivered \
             a second time. `rivet validate {} --depth light` does not ask for them",
            self.asked
        )
    }

    /// What makes the lost rows stand at the destination again.
    fn rows_return(&self, altered: bool) -> String {
        let asked = &self.asked;
        let run = format!("rivet run {asked}");
        match self.way {
            Way::ReadAgain if altered => format!(
                "delete each changed part named above (for a value checksum, every part of the \
                 run it names), then `{run} --resume` reads the rows of every missing part again"
            ),
            Way::ReadAgain => {
                format!("`{run} --resume` reads the rows of every missing part again")
            }
            Way::RunAgain => format!("`{run}` delivers the whole export again"),
            Way::NewBaseline => "take a new baseline, a run alone does not read these changes \
                 again: \"Re-baseline\" in docs/reference/cdc-failure-modes.md"
                .to_string(),
        }
    }
}

/// The objects at a prefix by key.
type Listed<'l> = BTreeMap<&'l str, &'l ObjectMeta>;

/// An answer of the state, or why it gave none.
pub(crate) type Told<T> = std::result::Result<T, String>;

/// The state `validate` asks which runs are due.
pub(crate) struct DueLedger {
    state: Told<Option<StateStore>>,
    source: String,
    /// Where each run stands, by URI and by a time of that day, that recorded the folder of an earlier day.
    moved: BTreeMap<String, (String, String)>,
}

impl DueLedger {
    /// The ledger of no state: nothing is due.
    pub(crate) fn empty() -> Self {
        Self {
            state: Ok(None),
            source: String::new(),
            moved: BTreeMap::new(),
        }
    }

    /// The ledger beside the config at `config_path`, for the exports reading `source`.
    pub(crate) fn open(config_path: &str, source: &SourceConfig) -> Self {
        Self {
            state: StateStore::open_if_present(config_path).map_err(|e| coded_line(&e)),
            source: source.state_key(),
            moved: BTreeMap::new(),
        }
    }

    /// Look for the runs of `export` that an older release finished on a later day than it began, under the folder `on` names of a day; a state that does not answer is told by the question that needs it.
    pub(crate) fn follow(
        &mut self,
        export: &str,
        on: impl Fn(NaiveDate) -> DestinationConfig,
    ) -> Told<()> {
        let one = NaiveDate::default();
        let Ok(Some(state)) = &self.state else {
            return Ok(());
        };
        let history = state.history(RunScope::new(export, &self.source));
        crate::error::best_effort(
            "looking for lost files of runs before a break in the cursors",
            history
                .promise()
                .and_then(|p| warn_of_untold_runs(export, &p.due(), &on)),
        );
        if on(one).uri() == on(one + chrono::Days::new(400)).uri() {
            return Ok(());
        }
        for run in self.due_of(state, export).unwrap_or_default() {
            let stands = stands_on_a_later_day(&run, &on).map_err(|e| coded_line(&e))?;
            self.moved.extend(stands.map(|at| (run.run_id, at)));
        }
        Ok(())
    }

    /// The due runs of `export`, each at the folder it stands in.
    fn due_of(&self, state: &StateStore, export: &str) -> Told<Vec<PromisedRun>> {
        let history = state.history(RunScope::new(export, &self.source));
        let mut due = history.promise().map_err(|e| coded_line(&e))?.due().stands;
        for run in &mut due {
            if let Some((uri, at)) = self.moved.get(&run.run_id) {
                run.prefix.clone_from(uri);
                run.started_at.clone_from(at);
            }
        }
        Ok(due)
    }

    /// The runs of `export` due at `dest` itself.
    pub(crate) fn at(&self, export: &str, dest: &DestinationConfig) -> Told<Vec<PromisedRun>> {
        let Some(state) = self.state.as_ref().map_err(String::clone)? else {
            return Ok(Vec::new());
        };
        let uri = dest.uri();
        let mut due = self.due_of(state, export)?;
        due.retain(|run| run.is_at(&uri));
        Ok(due)
    }

    /// The other days on which `dest`, which resolves the destination as of a day, named a folder where a run of any of `exports` is due; `asked` is the folder asked about.
    pub(crate) fn other_days(
        &self,
        exports: &[String],
        asked: &DestinationConfig,
        dest: impl Fn(NaiveDate) -> DestinationConfig,
    ) -> Told<BTreeSet<NaiveDate>> {
        let Some(state) = self.state.as_ref().map_err(String::clone)? else {
            return Ok(BTreeSet::new());
        };
        let mut days = BTreeSet::new();
        for export in exports {
            for run in self.due_of(state, export)? {
                let began = chrono::DateTime::parse_from_rfc3339(&run.started_at);
                let began = began.ok().map(|at| at.naive_utc().date());
                let mut around = began.into_iter().flat_map(|day| day.iter_days().take(2));
                days.extend(around.find(|day| {
                    let uri = dest(*day).uri();
                    uri != asked.uri() && run.is_within(&uri)
                }));
            }
        }
        Ok(days)
    }

    /// The runs of the change stream `export` into `dest` that are due the changes of `table`, each with that table's files only.
    pub(crate) fn changes(
        &self,
        export: &str,
        dest: &DestinationConfig,
        table: &str,
    ) -> Told<Vec<PromisedRun>> {
        let mut due = self.at(export, dest)?;
        for run in &mut due {
            run.files.retain_mut(|file| {
                let of_table = file
                    .file_name
                    .strip_prefix(table)
                    .and_then(|rest| rest.strip_prefix('/'))
                    .map(str::to_string);
                of_table.map(|name| file.file_name = name).is_some()
            });
        }
        due.retain(|run| !run.files.is_empty());
        Ok(due)
    }
}

/// The parts of `due` as a manifest declares them, each with its file as the state logged it.
fn logged_parts(due: &PromisedRun) -> impl Iterator<Item = (ManifestPart, &FileRecord)> {
    (0u32..)
        .zip(&due.files)
        .map(|(part_id, file)| (commit::logged_part(part_id, file.clone()), file))
}

/// Whether the parts of `due` stand as logged and none was logged with a checksum: a release older than the run copies wrote them, so no copy is missed.
fn stands_without_a_copy(due: &PromisedRun, listed: &Listed<'_>, manifest_dir: &str) -> bool {
    logged_parts(due).all(|(part, _)| {
        let found = listed.get(join_key(manifest_dir, &part.path).as_str());
        part.content_fingerprint.is_empty()
            && matches!(
                part.presence_of(found.copied()),
                PartPresence::Present { .. }
            )
    })
}

/// When the store last changed the part `file` of `due`, no later than the run wrote it: a changed, replaced or restored part is newer.
fn unchanged_since_written(
    due: &PromisedRun,
    file: &FileRecord,
    listed: Option<&ObjectMeta>,
) -> bool {
    let at = |told: &str| -> Option<std::time::SystemTime> {
        let at = chrono::DateTime::parse_from_rfc3339(told).ok()?;
        Some(at.into())
    };
    let written = at(&due.finished_at).max(at(&file.created_at));
    let changed = listed.and_then(|object| object.changed_at);
    matches!((changed, written), (Some(changed), Some(written)) if changed <= written)
}

/// Whether nothing is left to read the parts of `due` for: `copy` tells the rows the run logged, and the store says of every part that it is as long as logged and either holds the logged bytes, by its MD5, or was not changed since the run wrote it.
pub(crate) fn stands_as_logged(
    copy: &RunManifest,
    due: &PromisedRun,
    listed: &Listed<'_>,
    manifest_dir: &str,
) -> bool {
    let committed = copy
        .parts
        .iter()
        .filter(|p| p.status == PartStatus::Committed);
    let copied: BTreeMap<&str, i64> = committed.map(|p| (p.path.as_str(), p.rows)).collect();
    let logged: BTreeMap<&str, i64> = due
        .files
        .iter()
        .map(|file| (file.file_name.as_str(), file.row_count))
        .collect();
    copied == logged
        && logged_parts(due).all(|(part, file)| {
            let found = listed.get(join_key(manifest_dir, &part.path).as_str());
            match part.presence_of(found.copied()) {
                PartPresence::Present { md5_verified } => {
                    md5_verified || unchanged_since_written(due, file, found.copied())
                }
                PartPresence::Missing
                | PartPresence::SizeMismatch { .. }
                | PartPresence::ChecksumMismatch { .. } => false,
            }
        })
}

/// Add to `target` the parts of every `due` run whose manifest copy stands; the finding on those whose copy is gone, `None` when there is none.
pub(crate) fn add_due_parts(
    target: &mut RunManifest,
    census: &ManifestCensus<'_>,
    due: &[PromisedRun],
    listing: &[ObjectMeta],
    manifest_dir: &str,
) -> Option<Failure> {
    let mut seen: BTreeSet<String> = target.parts.iter().map(|p| p.path.clone()).collect();
    let mut gone: Vec<&PromisedRun> = Vec::new();
    let listed = outside_quarantine(listing, manifest_dir);
    let copies: BTreeMap<&str, &RunManifest> = census
        .succeeded()
        .into_iter()
        .map(|c| (c.manifest.run_id.as_str(), c.manifest))
        .collect();
    for run in due.iter().filter(|run| run.run_id != target.run_id) {
        let Some(copy) = copies.get(run.run_id.as_str()) else {
            if !stands_without_a_copy(run, &listed, manifest_dir) {
                gone.push(run);
            }
            continue;
        };
        for part in &copy.parts {
            if part.status == PartStatus::Committed && seen.insert(part.path.clone()) {
                target.parts.push(part.clone());
            }
        }
    }
    recorded_runs_gone(&gone, listing, manifest_dir)
}

/// The finding on due runs that left no manifest at the prefix, `None` when there are none.
fn recorded_runs_gone(
    gone: &[&PromisedRun],
    listing: &[ObjectMeta],
    manifest_dir: &str,
) -> Option<Failure> {
    let first = gone.first()?;
    let here: BTreeSet<&str> = listing.iter().map(|m| m.key.as_str()).collect();
    let files = || gone.iter().flat_map(|run| &run.files);
    Some(Failure::RecordedRunsGone(GoneRuns {
        runs: gone.len(),
        oldest: run_unique_manifest_name(&first.run_id),
        parts: files().count(),
        parts_gone: files()
            .filter(|f| !here.contains(join_key(manifest_dir, &f.file_name).as_str()))
            .count(),
        rows: files().map(|f| f.row_count).sum(),
    }))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use crate::config::{Config, DestinationConfig};
    use crate::destination::ObjectMeta;
    use crate::manifest::census::ManifestCensus;
    use crate::manifest::{PartStatus, RunManifest};
    use crate::pipeline::due_delivery::{DueLedger, WayBack, add_due_parts, stands_as_logged};
    use crate::pipeline::manifest_reconcile::outside_quarantine;
    use crate::pipeline::validate_manifest::{Failure, GoneRuns};
    use crate::state::{FilePart, FileRecord, PromisedRun, StateStore};

    const MD5: &str = "AAAAAAAAAAAAAAAAAAAAAA==";
    const OTHER_MD5: &str = "AQAAAAAAAAAAAAAAAAAAAA==";

    /// A one-row file of `run`, one byte long, as the state logged it.
    fn logged(run: &str, file_name: &str, content_md5: &str) -> FileRecord {
        FileRecord {
            run_id: run.into(),
            export_name: "t".into(),
            file_name: file_name.into(),
            row_count: 1,
            bytes: 1,
            format: "parquet".into(),
            compression: None,
            created_at: String::new(),
            content_fingerprint: content_md5.into(),
            content_md5: content_md5.into(),
        }
    }

    /// The due run `run` that logged `files`.
    fn due(run: &str, files: Vec<FileRecord>) -> PromisedRun {
        PromisedRun {
            standing: crate::state::Standing::Own,
            loaded_into: Vec::new(),
            run_id: run.into(),
            export: "orders".into(),
            prefix: "file:///out".into(),
            started_at: String::new(),
            finished_at: String::new(),
            strategy: None,
            cursor_low: None,
            cursor_high: None,
            schema_fingerprint: None,
            files,
        }
    }

    /// The object `key` of `size_bytes`, listed with `md5`.
    fn object(key: &str, size_bytes: u64, md5: Option<&str>) -> ObjectMeta {
        ObjectMeta {
            key: key.into(),
            size_bytes,
            content_md5: md5.map(str::to_string),
            changed_at: None,
        }
    }

    /// The config of one PostgreSQL export of `t` with the lines `mode`.
    fn config(mode: &str) -> Config {
        Config::from_yaml(&format!(
            "source: {{type: postgres, url: 'postgresql://h/d'}}\nexports: [{{name: e, table: t, \
             format: parquet, destination: {{type: local, path: /out}}, {mode}}}]\n"
        ))
        .unwrap()
    }

    /// Each kind of export is told the way that returns its rows, and only a cursor export is told to delete what was altered.
    #[test]
    fn the_way_back_is_the_one_the_mode_can_walk() {
        let told = |mode: &str, altered| {
            let config = config(mode);
            let way = WayBack::of(&config, "c.yaml", &config.exports[0]);
            (way.told(altered), way.is_any_run())
        };
        let cursor = "mode: incremental, cursor_column: id";
        let again = "`rivet run -c c.yaml --export e --resume` reads the rows of every missing \
                     part again";
        let (gone, any) = told(cursor, false);
        assert!(gone.starts_with(again) && !any, "{gone}");
        assert!(
            gone.ends_with(
                "`rivet validate -c c.yaml --export e --depth light` does not ask for them"
            ),
            "{gone}"
        );
        let (altered, _) = told(cursor, true);
        assert!(altered.starts_with("delete each changed part") && altered.ends_with(again));
        let whole = "`rivet run -c c.yaml --export e` delivers the whole export again";
        for altered in [false, true] {
            assert_eq!(told("mode: full", altered), (whole.to_string(), true));
        }
        let (stream, any) = told("mode: cdc, cdc: {checkpoint: /out/c, slot: s}", false);
        assert!(
            stream.starts_with("take a new baseline") && !any,
            "{stream}"
        );
        let config = config(cursor);
        let way = WayBack::of(&config, "c.yaml", &config.exports[0]);
        assert_eq!(way.of_an_undelivered().told(false), whole);
    }

    /// The other days are those whose folder a due run delivered to, also one begun just before midnight, and never the folder asked about.
    #[test]
    fn the_other_days_are_those_of_the_due_runs() {
        let state = StateStore::open_in_memory().unwrap();
        let dest = |day: &str| DestinationConfig {
            destination_type: crate::config::DestinationType::Local,
            path: Some(format!("/out/{day}")),
            ..Default::default()
        };
        for (run, began, folder) in [
            ("r1", "2026-12-28T10:00:00Z", "2026-12-28"),
            ("r2", "2026-12-29T23:59:59Z", "2026-12-30"),
            ("r3", "2026-12-31T10:00:00Z", "elsewhere"),
            ("r4", "2027-01-01T10:00:00Z", "2027-01-01"),
        ] {
            let uri = dest(folder).uri();
            state.runs().begin_run(run, "e", &uri, began).unwrap();
            state.runs().record_run_source(run, "s").unwrap();
            state.runs().finish_run(run, "success", began).unwrap();
            let part = crate::state::DurablePart {
                run_id: run,
                export_name: "e",
                file_name: "p",
                rows: 1,
                bytes: 1,
                format: "parquet",
                compression: None,
                mode: "cdc",
                cursor_high: None,
                content_fingerprint: "",
                content_md5: "",
            };
            state.parts().record_durable_part(part).unwrap();
        }
        let ledger = DueLedger {
            state: Ok(Some(state)),
            source: "s".into(),
            moved: BTreeMap::new(),
        };
        let on = |day: chrono::NaiveDate| dest(&day.to_string());
        let days = ledger
            .other_days(&["e".into()], &dest("2027-01-01"), on)
            .unwrap();
        let days: Vec<String> = days.iter().map(ToString::to_string).collect();
        assert_eq!(days, ["2026-12-28", "2026-12-30"]);
    }

    /// A run that an older release finished the day after it began is due in the folder that holds its parts, not in the one it recorded, and a destination of one folder is not looked through.
    #[test]
    fn a_run_finished_a_day_later_is_due_where_it_stands() {
        let root = tempfile::tempdir().unwrap();
        let dest = |folder: &str| DestinationConfig {
            destination_type: crate::config::DestinationType::Local,
            path: Some(root.path().join(folder).display().to_string()),
            ..Default::default()
        };
        let on = |day: chrono::NaiveDate| dest(&day.to_string());
        let (began, ended) = ("2026-12-28T23:00:00Z", "2026-12-29T01:00:00Z");
        let state = StateStore::open_in_memory().unwrap();
        let recorded = dest("2026-12-28").uri();
        state.runs().begin_run("r", "e", &recorded, began).unwrap();
        state.runs().record_run_source("r", "s").unwrap();
        state.runs().finish_run("r", "success", ended).unwrap();
        let part = FilePart {
            run_id: "r",
            export_name: "e",
            file_name: "p",
            rows: 1,
            bytes: 1,
            format: "parquet",
            compression: None,
            cursor_high: None,
            content_fingerprint: "",
            content_md5: "",
        };
        state.parts().record_file(part).unwrap();
        for day in ["2026-12-28", "2026-12-29"] {
            std::fs::create_dir_all(root.path().join(day)).unwrap();
        }
        std::fs::write(root.path().join("2026-12-29/p"), "x").unwrap();
        let mut ledger = DueLedger {
            state: Ok(Some(state)),
            source: "s".into(),
            moved: BTreeMap::new(),
        };
        let at = |ledger: &DueLedger| {
            ["2026-12-28", "2026-12-29"].map(|day| ledger.at("e", &dest(day)).unwrap().len())
        };
        ledger.follow("e", |_| dest("2026-12-28")).unwrap();
        assert_eq!(at(&ledger), [1, 0]);
        ledger.follow("e", on).unwrap();
        assert_eq!(at(&ledger), [0, 1]);
        let days = ledger.other_days(&["e".into()], &dest("today"), on);
        let days: Vec<String> = days.unwrap().iter().map(ToString::to_string).collect();
        assert_eq!(days, ["2026-12-29"]);
    }

    /// The ledger answers with the runs at the destination itself, and for a table of a stream with that table's files under their names there.
    #[test]
    fn the_ledger_names_the_files_of_the_asked_table_alone() {
        let state = StateStore::open_in_memory().unwrap();
        let dest = |path: &str| DestinationConfig {
            destination_type: crate::config::DestinationType::Local,
            path: Some(path.into()),
            ..Default::default()
        };
        let at = "2027-01-01T00:00:00Z";
        let uri = dest("/out").uri();
        state.runs().begin_run("r", "e", &uri, at).unwrap();
        state.runs().record_run_source("r", "s").unwrap();
        state.runs().finish_run("r", "success", at).unwrap();
        for file_name in ["a/1.parquet", "ab/2.parquet"] {
            let part = FilePart {
                run_id: "r",
                export_name: "e",
                file_name,
                rows: 1,
                bytes: 1,
                format: "parquet",
                compression: None,
                cursor_high: None,
                content_fingerprint: "",
                content_md5: "",
            };
            state.parts().record_file(part).unwrap();
        }
        let ledger = DueLedger {
            state: Ok(Some(state)),
            source: "s".into(),
            moved: BTreeMap::new(),
        };
        let names = |runs: Vec<PromisedRun>| -> Vec<String> {
            let files = runs.into_iter().flat_map(|r| r.files);
            files.map(|f| f.file_name).collect()
        };
        let all = names(ledger.at("e", &dest("/out")).unwrap());
        assert_eq!(all, ["a/1.parquet", "ab/2.parquet"]);
        assert!(ledger.at("e", &dest("/else")).unwrap().is_empty());
        let of = |table: &str| names(ledger.changes("e", &dest("/out"), table).unwrap());
        assert_eq!(of("a"), ["1.parquet"]);
        assert!(ledger.changes("e", &dest("/out"), "b").unwrap().is_empty());
        assert!(
            DueLedger::empty()
                .at("e", &dest("/out"))
                .unwrap()
                .is_empty()
        );
        let unread = DueLedger {
            state: Err("[CODE] no state".into()),
            source: "s".into(),
            moved: BTreeMap::new(),
        };
        assert_eq!(unread.at("e", &dest("/out")), Err("[CODE] no state".into()));
    }

    /// A due run whose copy stands adds its parts once; one whose copy is gone is counted, unless an older release logged it and its parts stand.
    #[test]
    fn a_due_run_is_answered_for_by_its_copy_or_told_gone() {
        let mut copy = RunManifest::for_test("r2", &[("2", 1), ("2 set aside", 1)]);
        copy.parts[1].status = PartStatus::Quarantined;
        let copies = [("manifest-r2.json".to_string(), copy)];
        let census = ManifestCensus::new(&copies);
        let listing = [object("old", 1, None), object("here", 1, None)];
        let found = |due: &[PromisedRun]| {
            let mut target = RunManifest::for_test("r3", &[("3", 1)]);
            let gone = add_due_parts(&mut target, &census, due, &listing, "");
            let parts: Vec<String> = target.parts.into_iter().map(|p| p.path).collect();
            (parts, gone)
        };
        let whole = [
            due("r0", vec![logged("r0", "old", "")]),
            due("r2", vec![logged("r2", "2", MD5)]),
            due("r3", vec![logged("r3", "3", MD5)]),
        ];
        assert_eq!(found(&whole), (vec!["3".to_string(), "2".into()], None));
        let lost = [
            due(
                "r1",
                vec![logged("r1", "here", MD5), logged("r1", "gone", MD5)],
            ),
            due("r1b", vec![logged("r1b", "gone too", "")]),
        ];
        let told = Failure::RecordedRunsGone(GoneRuns {
            runs: 2,
            oldest: "manifest-r1.json".into(),
            parts: 3,
            parts_gone: 2,
            rows: 3,
        });
        let line = told.to_string();
        for part in [
            "records 2 run(s)",
            "manifest-r1.json",
            "2 of their 3",
            "3 row(s)",
        ] {
            assert!(line.contains(part), "{part}: {line}");
        }
        assert_eq!(found(&lost), (vec!["3".to_string()], Some(told)));
    }

    /// Only the store's own MD5 of the logged bytes, or its word that the part was not changed since it was written, beside a copy that tells the logged rows, spares the read of a part.
    #[test]
    fn a_part_is_not_read_only_where_the_store_proves_it() {
        let run = due("r", vec![logged("r", "p", MD5)]);
        let copy = |rows| RunManifest::for_test("r", &[("p", rows)]);
        let stands = |copy: &RunManifest, size, md5| {
            stands_as_logged(
                copy,
                &run,
                &outside_quarantine(&[object("p", size, md5)], ""),
                "",
            )
        };
        let at = |told: &str| Some(chrono::DateTime::parse_from_rfc3339(told).unwrap().into());
        let changed = |told: &str, finished: &str, logged: &str| {
            let mut run = run.clone();
            run.finished_at = finished.into();
            run.files[0].created_at = logged.into();
            let listed = ObjectMeta {
                changed_at: at(told),
                ..object("d/p", 1, None)
            };
            stands_as_logged(&copy(1), &run, &outside_quarantine(&[listed], "d"), "d")
        };
        let (noon, one) = ("2026-11-01T12:00:00Z", "2026-11-01T13:00:00Z");
        assert!(changed(noon, noon, ""));
        assert!(!changed(one, noon, noon));
        assert!(changed(one, noon, one));
        assert!(!changed(noon, "", ""));
        assert!(stands(&copy(1), 1, Some(MD5)));
        assert!(!stands(&copy(1), 1, None));
        assert!(!stands(&copy(1), 1, Some(OTHER_MD5)));
        assert!(!stands(&copy(1), 2, Some(MD5)));
        assert!(!stands(&copy(2), 1, Some(MD5)));
    }
}
