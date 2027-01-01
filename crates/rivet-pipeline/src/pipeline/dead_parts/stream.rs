//! What a change stream may do as the holder of its export lease, and the parts its unfinished runs left.

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};

use crate::config::{Config, ExportConfig};
use crate::destination::Destination;
use crate::error::Result;
use crate::manifest::{destination_uri_for_manifest, file_token};
use crate::pipeline::cdc_job::MODE_LABEL;
use crate::pipeline::dead_parts::{Keep, base, gather_evidence, is_quarantined, shown};
use crate::state::{Cleaners, LoadLease, OnLeaseLoss, RecordedRun, RunScope, StateStore};

/// The export lease a change stream runs under; free for a stream outside a config, which takes none.
pub struct Hold<'a>(Option<Leased<'a>>);

/// The lease of one export, and where its earlier runs are recorded.
struct Leased<'a> {
    lease: &'a LoadLease<'a>,
    state: &'a StateStore,
    export: String,
    source: String,
    prefix: String,
    /// Whether the parts of the unfinished runs were looked for.
    cleared: Cell<bool>,
}

impl<'a> Hold<'a> {
    /// The hold of a stream that takes no lease.
    pub const FREE: Self = Self(None);

    /// The hold of the stream of `export` under `lease`.
    pub(in crate::pipeline) fn of(
        lease: Option<&'a LoadLease<'a>>,
        state: &'a StateStore,
        config: &Config,
        export: &ExportConfig,
    ) -> Self {
        Self(lease.map(|lease| Leased {
            lease,
            state,
            export: export.name.clone(),
            source: config.source.state_key(),
            prefix: destination_uri_for_manifest(&export.destination),
            cleared: Cell::new(false),
        }))
    }

    /// Refuse to go on once another run can hold the export lease.
    pub(in crate::pipeline) fn check(&self) -> Result<()> {
        match &self.0 {
            Some(own)
                if !own.lease.is_held() && !seeded!("stalled-stream-publishes", true, false) =>
            {
                crate::rivet_bail!(
                    crate::error::codes::STATE_RUN_LEASE_LOST,
                    "export '{}': this run no longer holds this export's lease (another run took it over while this one was stalled, or the state did not answer until the lease expired), so it publishes no further manifest and does not move the position of the stream; the changes it did not publish are read again by the next run. Run the export again.",
                    own.export
                )
            }
            _ => Ok(()),
        }
    }

    /// Remove from `dests` the parts of the export's unfinished runs that no manifest names, once per run; what stays is only warned about, because a stream that stops here can lose changes its source does not keep.
    pub(in crate::pipeline) fn clear_dead_parts(&self, dests: &[&dyn Destination]) {
        let Some(own) = self.0.as_ref().filter(|own| !own.cleared.replace(true)) else {
            return;
        };
        if seeded!("dead-stream-parts-kept", true, false) {
            return;
        }
        let dead = match own.state.runs().unfinished_runs_nobody_cleaned_after(
            RunScope::new(&own.export, &own.source),
            &own.prefix,
            Cleaners::Of(MODE_LABEL),
        ) {
            Ok(dead) => dead,
            Err(e) => {
                log::warn!(
                    "export '{}': the runs the state records as unfinished could not be read, so the parts they left stay: {e:#}",
                    own.export
                );
                return;
            }
        };
        if dead.is_empty() {
            return;
        }
        for outcome in crate::workers::run_each(dests, |dest| clear_one(*dest, &dead)) {
            match outcome {
                Ok(cleared) => cleared.tell(own),
                Err(e) => log::warn!(
                    "export '{}': the destination could not be listed for parts of unfinished runs, so they stay and their changes are delivered twice; delete by hand the parts no manifest names: {e:#}",
                    own.export
                ),
            }
        }
    }
}

/// What became of the parts of unfinished runs at one destination.
#[derive(Debug, Default)]
struct Cleared {
    removed: BTreeMap<String, Vec<String>>,
    kept: BTreeMap<(String, String), Vec<String>>,
}

impl Cleared {
    /// Forget the removed parts in the ledger, and say what was removed and what stays.
    fn tell(&self, own: &Leased<'_>) {
        for (run_id, keys) in &self.removed {
            let names: Vec<String> = keys.iter().map(|key| base(key).to_string()).collect();
            if let Err(e) = own.state.parts().forget_parts(run_id, &names) {
                log::warn!(
                    "export '{}': forgetting the removed parts of unfinished run {run_id}: {e:#}",
                    own.export
                );
            }
            log::warn!(
                "export '{}': removed {} part(s) of unfinished run {run_id}, whose changes this run reads again",
                own.export,
                keys.len()
            );
        }
        for ((run_id, why), keys) in &self.kept {
            log::warn!(
                "export '{}': kept {} part(s) of unfinished run {run_id} ({why}): {}; their changes are delivered twice, and the next run does not look for them again",
                own.export,
                keys.len(),
                shown(keys)
            );
        }
    }
}

/// Whether the part `name` was written by the change stream run `run_id`.
fn written_by(name: &str, run_id: &str) -> bool {
    name.strip_prefix("cdc-")
        .and_then(|rest| rest.strip_prefix(file_token(run_id).as_str()))
        .is_some_and(|rest| rest.starts_with('-'))
}

/// Remove the parts of `dead` at `dest` that no manifest names.
fn clear_one(dest: &dyn Destination, dead: &[RecordedRun]) -> Result<Cleared> {
    let mut cleared = Cleared::default();
    if !dest.capabilities().commit_protocol.leaves_objects_at_rest() {
        return Ok(cleared);
    }
    let keys: Vec<String> = dest
        .list_prefix("")?
        .into_iter()
        .map(|o| o.key)
        .filter(|key| !is_quarantined(key))
        .collect();
    let found: Vec<(&RecordedRun, &String)> = keys
        .iter()
        .filter_map(|key| {
            dead.iter()
                .find(|run| written_by(base(key), &run.run_id))
                .map(|run| (run, key))
        })
        .collect();
    if found.is_empty() {
        return Ok(cleared);
    }
    let listed: BTreeSet<&str> = keys.iter().map(String::as_str).collect();
    let owners: BTreeSet<&String> = found.iter().map(|(run, _)| &run.run_id).collect();
    let owners: Vec<&String> = owners.into_iter().collect();
    let evidence = gather_evidence(dest, &listed, &owners);
    for (run, key) in found {
        let named = evidence.named.contains(base(key));
        if named && !seeded!("published-stream-part-removed", true, false) {
            continue;
        }
        let unreadable = evidence
            .unreadable_runs
            .get(&run.run_id)
            .or(evidence.unreadable.as_ref());
        let why = match (unreadable, run.on_lease_loss) {
            (Some(why), _) => Some(Keep::EvidenceUnreadable(why.clone()).to_string()),
            (None, OnLeaseLoss::StreamStops) => None,
            (None, OnLeaseLoss::Stops | OnLeaseLoss::NotRecorded) => {
                Some(Keep::LeaseLossNotRecorded.to_string())
            }
        };
        let why = why.or_else(|| dest.remove(key).err().map(|e| format!("{e:#}")));
        match why {
            None => cleared
                .removed
                .entry(run.run_id.clone())
                .or_default()
                .push(key.clone()),
            Some(why) => cleared
                .kept
                .entry((run.run_id.clone(), why))
                .or_default()
                .push(key.clone()),
        }
    }
    Ok(cleared)
}

#[cfg(test)]
pub(in crate::pipeline) mod tests {
    use crate::config::{Config, DestinationConfig, DestinationType, ExportConfig};
    use crate::destination::{Destination, create_destination};
    use crate::manifest::{
        MANIFEST_FILENAME, ManifestStatus, RunManifest, file_token, run_unique_manifest_name,
    };
    use crate::pipeline::dead_parts::stream::{Hold, written_by};
    use crate::state::{LoadLease, StateStore};

    /// The one stream of a config that delivers to `out`.
    pub(in crate::pipeline) fn streamed(out: &std::path::Path) -> (Config, ExportConfig) {
        let config = Config::from_yaml(&format!(
            "source:\n  type: mysql\n  url: \"mysql://u:p@localhost/app\"\nexports:\n  - name: o\n    \
             table: orders\n    mode: cdc\n    format: parquet\n    cdc: {{ checkpoint: ./c }}\n    \
             destination: {{ type: local, path: \"{}\" }}\n",
            out.display()
        ))
        .unwrap();
        let export = config.exports[0].clone();
        (config, export)
    }

    /// A state and a folder with the earlier runs of one stream.
    struct Earlier {
        state: StateStore,
        out: tempfile::TempDir,
        config: Config,
        export: ExportConfig,
    }

    impl Earlier {
        /// A stream no run has read.
        fn none() -> Self {
            let out = tempfile::tempdir().unwrap();
            let (config, export) = streamed(out.path());
            Self {
                state: StateStore::open_in_memory().unwrap(),
                out,
                config,
                export,
            }
        }

        /// The folder as the run's destination.
        fn dest(&self) -> Box<dyn Destination> {
            create_destination(&DestinationConfig {
                destination_type: DestinationType::Local,
                path: Some(self.out.path().display().to_string()),
                ..Default::default()
            })
            .unwrap()
        }

        /// A run that began as `run_id`, left two parts and ended as `status`; `stops` is whether it stops on a lost lease.
        fn ran(&self, run_id: &str, status: &str, stops: bool) -> [String; 2] {
            let prefix = crate::manifest::destination_uri_for_manifest(&self.export.destination);
            let (runs, source) = (self.state.runs(), self.config.source.state_key());
            runs.begin_run_under_lease(
                run_id,
                "o",
                &source,
                &prefix,
                &format!("2026-01-01T{run_id}"),
            )
            .unwrap();
            if stops {
                runs.record_stream_stops(run_id).unwrap();
            }
            self.state
                .metrics()
                .project_running_aggregate(run_id, "o", "cdc", "parquet")
                .unwrap();
            runs.finish_run(run_id, status, "2026-01-02T00:00:00Z")
                .unwrap();
            [0, 1].map(|n| {
                let name = format!("cdc-{}-{n:06}.parquet", file_token(run_id));
                std::fs::write(self.out.path().join(&name), b"x").unwrap();
                name
            })
        }

        /// Write the manifest of `run_id` as `file`, in `status` and naming `parts`.
        fn manifest(&self, file: &str, run_id: &str, status: ManifestStatus, parts: &[&str]) {
            let parts: Vec<(&str, i64)> = parts.iter().map(|p| (*p, 1)).collect();
            let manifest = RunManifest {
                status,
                ..RunManifest::for_test(run_id, &parts)
            };
            let text = serde_json::to_vec(&manifest).unwrap();
            std::fs::write(self.out.path().join(file), text).unwrap();
        }

        /// A new run of the stream under `lease` looks for the parts of the earlier ones.
        fn clear(&self) {
            let lease = LoadLease::kept_for_test(&self.state, "k");
            let hold = Hold::of(Some(&lease), &self.state, &self.config, &self.export);
            hold.clear_dead_parts(&[self.dest().as_ref()]);
        }

        /// Which of `parts` are in the folder.
        fn there(&self, parts: &[String; 2]) -> [bool; 2] {
            [0, 1].map(|i| self.out.path().join(&parts[i]).exists())
        }
    }

    /// The parts of a failed and of a killed run go, except those a manifest of success names.
    #[test]
    fn only_the_parts_no_manifest_names_go() {
        for status in ["failed", "interrupted"] {
            let e = Earlier::none();
            let parts = e.ran("r_1", status, true);
            e.clear();
            assert_eq!(e.there(&parts), [false, false], "{status}: no manifest");
            let parts = e.ran("r_2", status, true);
            let own = run_unique_manifest_name("r_2");
            e.manifest(&own, "r_2", ManifestStatus::Success, &[&parts[0]]);
            e.clear();
            assert_eq!(e.there(&parts), [true, false], "{status}: one is published");
            let parts = e.ran("r_3", status, true);
            let own = run_unique_manifest_name("r_3");
            e.manifest(&own, "r_3", ManifestStatus::Running, &[&parts[0]]);
            e.manifest(
                MANIFEST_FILENAME,
                "r_0",
                ManifestStatus::Success,
                &[&parts[1]],
            );
            e.clear();
            assert_eq!(
                e.there(&parts),
                [false, true],
                "{status}: the canonical one"
            );
        }
    }

    /// A part stays where its run can still publish it, where a manifest cannot be read, and where a later run of the stream already looked.
    #[test]
    fn a_part_stays_where_it_may_be_published_or_was_looked_for() {
        let e = Earlier::none();
        let older = e.ran("r_1", "interrupted", false);
        let garbled = e.ran("r_2", "failed", true);
        std::fs::write(e.out.path().join(run_unique_manifest_name("r_2")), b"{").unwrap();
        e.clear();
        assert_eq!((e.there(&older), e.there(&garbled)), ([true; 2], [true; 2]));
        let e = Earlier::none();
        let before = e.ran("r_1", "failed", true);
        let delivered = e.ran("r_2", "success", true);
        let after = e.ran("r_3", "failed", true);
        e.clear();
        assert_eq!(
            [&before, &delivered, &after].map(|p| e.there(p)),
            [[true; 2], [true; 2], [false; 2]]
        );
    }

    /// A run looks once, and a stream without a lease never does and is never stopped.
    #[test]
    fn a_run_looks_once_and_a_free_stream_never() {
        let e = Earlier::none();
        let parts = e.ran("r_1", "failed", true);
        Hold::FREE.clear_dead_parts(&[e.dest().as_ref()]);
        Hold::FREE.check().unwrap();
        assert_eq!(e.there(&parts), [true; 2]);
        let lease = LoadLease::kept_for_test(&e.state, "k");
        let hold = Hold::of(Some(&lease), &e.state, &e.config, &e.export);
        hold.clear_dead_parts(&[]);
        hold.clear_dead_parts(&[e.dest().as_ref()]);
        assert_eq!(e.there(&parts), [true; 2]);
        hold.check().unwrap();
        lease.lose_for_test();
        assert!(hold.check().is_err());
    }

    /// A part is known by the whole id of its run.
    #[test]
    fn a_part_belongs_to_the_run_whose_whole_id_it_carries() {
        assert!(written_by("cdc-o_1-000000.parquet", "o_1"));
        for (name, run) in [
            ("cdc-o_12-000000.parquet", "o_1"),
            ("o_1-000000.parquet", "o_1"),
            ("cdc-x_o_1-000000.parquet", "o_1"),
        ] {
            assert!(!written_by(name, run), "{name}");
        }
    }
}
