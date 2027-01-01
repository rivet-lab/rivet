//! **Layer: Execution** — the runs the state says are still due at a prefix `validate` grades, and how their rows come back.

use crate::config::{Config, DestinationConfig, ExportConfig, SourceConfig};
use crate::destination::ObjectMeta;
use crate::manifest::census::ManifestCensus;
use crate::manifest::{
    ManifestStatus, PartStatus, RunManifest, join_key, run_unique_manifest_name,
};
use crate::pipeline::commit;
use crate::pipeline::manifest_reconcile::{PartPresence, reconcile_manifest_against_listing};
use crate::pipeline::prefix_gate::mode_class;
use crate::pipeline::prefix_verdict::ModeClass;
use crate::pipeline::validate_manifest::{Failure, GoneRuns};
use crate::redact::coded_line;
use crate::state::{DueRun, RunScope, StateStore};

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
    run: String,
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
            run: format!("rivet run -c {config_path} --export {declared}"),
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
        let run = &self.run;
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

/// An answer of the state, or why it gave none.
pub(crate) type Told<T> = std::result::Result<T, String>;

/// The state `validate` asks which runs are due.
pub(crate) struct DueLedger {
    state: Told<Option<StateStore>>,
    source: String,
}

impl DueLedger {
    /// The ledger of no state: nothing is due.
    pub(crate) fn empty() -> Self {
        Self {
            state: Ok(None),
            source: String::new(),
        }
    }

    /// The ledger beside the config at `config_path`, for the exports reading `source`.
    pub(crate) fn open(config_path: &str, source: &SourceConfig) -> Self {
        Self {
            state: StateStore::open_if_present(config_path).map_err(|e| coded_line(&e)),
            source: source.state_key(),
        }
    }

    /// The runs of `export` due at `dest` itself.
    pub(crate) fn at(&self, export: &str, dest: &DestinationConfig) -> Told<Vec<DueRun>> {
        let Some(state) = self.state.as_ref().map_err(String::clone)? else {
            return Ok(Vec::new());
        };
        let uri = dest.uri();
        let due = state
            .history(RunScope::new(export, &self.source))
            .due_runs();
        let mut due = due.map_err(|e| coded_line(&e))?;
        due.retain(|run| run.is_at(&uri));
        Ok(due)
    }

    /// The runs of the change stream `export` into `dest` that are due the changes of `table`, each with that table's files only.
    pub(crate) fn changes(
        &self,
        export: &str,
        dest: &DestinationConfig,
        table: &str,
    ) -> Told<Vec<DueRun>> {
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

/// The run `due` as a manifest declares it, from the parts the state logged.
fn as_logged(like: &RunManifest, due: &DueRun) -> RunManifest {
    let parts = (0u32..)
        .zip(due.files.iter().cloned())
        .map(|(part_id, file)| commit::logged_part(part_id, file))
        .collect();
    RunManifest {
        run_id: due.run_id.clone(),
        parts,
        ..like.clone()
    }
}

/// Whether the parts of `due` stand as logged and none was logged with a checksum: a release older than the run copies wrote them, so no copy is missed.
fn stands_without_a_copy(
    canonical: &RunManifest,
    due: &DueRun,
    listing: &[ObjectMeta],
    manifest_dir: &str,
) -> bool {
    let logged = as_logged(canonical, due);
    logged
        .parts
        .iter()
        .all(|part| part.content_fingerprint.is_empty())
        && reconcile_manifest_against_listing(&logged, listing, manifest_dir)
            .per_part
            .iter()
            .all(|check| matches!(check.presence, PartPresence::Present { .. }))
}

/// Whether the store itself says that every part of `due` holds the bytes the run logged, and `copy` tells of them what the run logged: nothing is left to read them for.
pub(crate) fn stands_as_logged(
    copy: &RunManifest,
    due: &DueRun,
    listing: &[ObjectMeta],
    manifest_dir: &str,
) -> bool {
    let rows = |m: &RunManifest| -> std::collections::BTreeMap<String, i64> {
        let committed = m.parts.iter().filter(|p| p.status == PartStatus::Committed);
        committed.map(|p| (p.path.clone(), p.rows)).collect()
    };
    let logged = as_logged(copy, due);
    rows(copy) == rows(&logged)
        && reconcile_manifest_against_listing(&logged, listing, manifest_dir)
            .per_part
            .iter()
            .all(|check| check.presence == PartPresence::Present { md5_verified: true })
}

/// Add to `target` the parts of every `due` run whose manifest copy stands; the finding on those whose copy is gone, `None` when there is none.
pub(crate) fn add_due_parts(
    target: &mut RunManifest,
    census: &ManifestCensus<'_>,
    due: &[DueRun],
    listing: &[ObjectMeta],
    manifest_dir: &str,
) -> Option<Failure> {
    let mut seen: std::collections::BTreeSet<String> =
        target.parts.iter().map(|p| p.path.clone()).collect();
    let mut gone: Vec<&DueRun> = Vec::new();
    for run in due.iter().filter(|run| run.run_id != target.run_id) {
        let Some(copy) = census.runs().iter().find(|c| {
            c.manifest.run_id == run.run_id && c.manifest.status == ManifestStatus::Success
        }) else {
            if !stands_without_a_copy(target, run, listing, manifest_dir) {
                gone.push(run);
            }
            continue;
        };
        for part in &copy.manifest.parts {
            if part.status == PartStatus::Committed && seen.insert(part.path.clone()) {
                target.parts.push(part.clone());
            }
        }
    }
    recorded_runs_gone(&gone, listing, manifest_dir)
}

/// The finding on due runs that left no manifest at the prefix, `None` when there are none.
fn recorded_runs_gone(
    gone: &[&DueRun],
    listing: &[ObjectMeta],
    manifest_dir: &str,
) -> Option<Failure> {
    let first = gone.first()?;
    let here: std::collections::BTreeSet<&str> = listing.iter().map(|m| m.key.as_str()).collect();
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
    use crate::config::{Config, DestinationConfig};
    use crate::destination::ObjectMeta;
    use crate::manifest::RunManifest;
    use crate::manifest::census::ManifestCensus;
    use crate::pipeline::due_delivery::{DueLedger, WayBack, add_due_parts, stands_as_logged};
    use crate::pipeline::validate_manifest::{Failure, GoneRuns};
    use crate::state::{DueRun, FilePart, FileRecord, StateStore};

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
    fn due(run: &str, files: Vec<FileRecord>) -> DueRun {
        DueRun {
            run_id: run.into(),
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
        assert_eq!(told(cursor, false), (again.to_string(), false));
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
        };
        let names = |runs: Vec<DueRun>| -> Vec<String> {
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
        };
        assert_eq!(unread.at("e", &dest("/out")), Err("[CODE] no state".into()));
    }

    /// A due run whose copy stands adds its parts once; one whose copy is gone is counted, unless an older release logged it and its parts stand.
    #[test]
    fn a_due_run_is_answered_for_by_its_copy_or_told_gone() {
        let copies = [(
            "manifest-r2.json".to_string(),
            RunManifest::for_test("r2", &[("2", 1)]),
        )];
        let census = ManifestCensus::new(&copies);
        let listing = [object("old", 1, None), object("here", 1, None)];
        let found = |due: &[DueRun]| {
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
        assert_eq!(found(&lost), (vec!["3".to_string()], Some(told)));
    }

    /// Only the store's own MD5 of the logged bytes, beside a copy that tells the logged rows, spares the read of a part.
    #[test]
    fn a_part_is_not_read_only_where_the_store_proves_it() {
        let run = due("r", vec![logged("r", "p", MD5)]);
        let copy = |rows| RunManifest::for_test("r", &[("p", rows)]);
        let stands = |copy: &RunManifest, size, md5| {
            stands_as_logged(copy, &run, &[object("p", size, md5)], "")
        };
        assert!(stands(&copy(1), 1, Some(MD5)));
        assert!(!stands(&copy(1), 1, None));
        assert!(!stands(&copy(1), 1, Some(OTHER_MD5)));
        assert!(!stands(&copy(1), 2, Some(MD5)));
        assert!(!stands(&copy(2), 1, Some(MD5)));
    }
}
