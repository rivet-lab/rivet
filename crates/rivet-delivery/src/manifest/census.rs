//! **Layer: Trust contract** — one pure census over the manifests under a prefix, shared by `--validate` and `rivet load`.

use crate::manifest::{
    ManifestStatus, PartStatus, RunManifest, identity_family, is_run_unique_manifest_name,
};
use anyhow::Result;

/// One run in the census: the manifest, the key it was read from, its family and its split-unit index.
#[derive(Debug)]
pub struct CensusRun<'a> {
    /// Position in the slice the census was built from.
    pub index: usize,
    /// Storage key the manifest was read from: the canonical pointer or a per-run copy.
    pub key: &'a str,
    pub manifest: &'a RunManifest,
    family: &'a str,
    unit: Option<&'a str>,
}

impl<'a> CensusRun<'a> {
    /// The family this run belongs to: [`identity_family`], resolved once over the whole census.
    pub fn family(&self) -> &'a str {
        self.family
    }

    /// The `{family}#i` unit index when the export NAME carries one.
    pub fn unit_index(&self) -> Option<&'a str> {
        self.unit
    }

    /// Is this run a `--pool --split` unit of its family, by its `split_window` or by its `{family}#i` export name?
    pub fn is_split_unit(&self) -> bool {
        self.unit.is_some() || self.manifest.split_window.is_some()
    }
}

/// The relations over one prefix's manifests; every query is a pure read over the borrowed slice.
#[derive(Debug)]
pub struct ManifestCensus<'a> {
    runs: Vec<CensusRun<'a>>,
}

impl<'a> ManifestCensus<'a> {
    /// Census the `(key, manifest)` pairs listed under one prefix, one run per run id ([`dedupe_by_run_id`]).
    pub fn new(keyed: &'a [(String, RunManifest)]) -> Self {
        let runs = keep_one_per_run(keyed)
            .into_iter()
            .zip(keyed)
            .enumerate()
            .filter(|(_, (keep, _))| *keep)
            .map(|(index, (_, (key, manifest)))| {
                let family = identity_family(manifest, keyed);
                CensusRun {
                    index,
                    key: key.as_str(),
                    manifest,
                    family,
                    unit: unit_index(manifest, family),
                }
            })
            .collect();
        Self { runs }
    }

    /// Every run under the prefix, in listing order.
    pub fn runs(&self) -> &[CensusRun<'a>] {
        &self.runs
    }

    /// A `running` manifest is superseded only by a newer `Success` of its family that is not a different split unit.
    pub fn superseded(&self, run: &CensusRun<'_>) -> bool {
        self.runs.iter().any(|o| {
            o.manifest.status == ManifestStatus::Success
                && o.family == run.family()
                && o.manifest.started_at > run.manifest.started_at
                && !split_siblings(o, run)
        })
    }

    /// Is a live run's `running` marker present under the prefix, i.e. one that is not [`Self::superseded`]?
    pub fn active_running(&self) -> bool {
        self.runs
            .iter()
            .any(|r| r.manifest.status == ManifestStatus::Running && !self.superseded(r))
    }

    /// The run ids behind [`Self::active_running`], which a load must not record as fully consumed.
    pub fn active_running_ids(&self) -> std::collections::HashSet<String> {
        self.runs
            .iter()
            .filter(|r| r.manifest.status == ManifestStatus::Running && !self.superseded(r))
            .map(|r| r.manifest.run_id.clone())
            .collect()
    }

    /// True if a newer live run of the same family may be adopting `run`'s committed parts, so gc must spare them.
    pub fn adopted_by_active_running(&self, run: &CensusRun<'_>) -> bool {
        self.runs.iter().any(|o| {
            o.manifest.status == ManifestStatus::Running
                && o.family == run.family()
                && o.manifest.started_at > run.manifest.started_at
                && !self.superseded(o)
        })
    }

    /// The latest run per split unit by `finished_at`, the snapshot a Full load takes; [`ensure_single_generation`] checks its coherence.
    pub fn latest_generation(&self) -> Vec<&CensusRun<'a>> {
        let mut latest: std::collections::BTreeMap<&str, &CensusRun<'a>> =
            std::collections::BTreeMap::new();
        for run in &self.runs {
            let name = run.manifest.export_name.as_str();
            let newer = match latest.get(name) {
                None => true,
                Some(prev) => finished_after(&run.manifest.finished_at, &prev.manifest.finished_at),
            };
            if newer {
                latest.insert(name, run);
            }
        }
        latest.into_values().collect()
    }

    /// The `--pool --split` units of `family`, without a plain export's superseded runs; an empty family selects nothing.
    #[cfg(test)]
    pub(crate) fn split_units(&self, family: &str) -> Vec<&CensusRun<'a>> {
        if family.is_empty() {
            return Vec::new();
        }
        self.runs
            .iter()
            .filter(|r| r.family == family && r.is_split_unit())
            .collect()
    }

    /// Every run that finished with `Success`, in listing order.
    pub fn succeeded(&self) -> Vec<&CensusRun<'a>> {
        self.runs
            .iter()
            .filter(|r| {
                seeded!(
                    "manifest-census-reads-unfiltered",
                    true,
                    r.manifest.status == ManifestStatus::Success
                )
            })
            .collect()
    }

    /// The `Success` runs of `family`; an empty family selects nothing.
    pub fn completed(&self, family: &str) -> Vec<&CensusRun<'a>> {
        if family.is_empty() {
            return Vec::new();
        }
        self.succeeded()
            .into_iter()
            .filter(|r| seeded!("manifest-census-reads-unfiltered", true, r.family == family))
            .collect()
    }

    /// The `Success` `--pool --split` units of `family`; a failed or interrupted attempt declares parts gc may have collected.
    pub fn completed_split_units(&self, family: &str) -> Vec<&CensusRun<'a>> {
        self.completed(family)
            .into_iter()
            .filter(|r| r.is_split_unit())
            .collect()
    }

    /// The [`Self::completed_split_units`] no later whole run or run of the same unit superseded.
    pub fn standing_split_units(&self, family: &str) -> Vec<&CensusRun<'a>> {
        self.completed_split_units(family)
            .into_iter()
            .filter(|r| !self.superseded(r))
            .collect()
    }

    /// The destination keys of every `Committed` part the runs of `family` declare; an empty family claims nothing.
    pub fn claimed_parts(
        &self,
        family: &str,
        manifest_dir: &str,
    ) -> std::collections::BTreeSet<String> {
        let mut out = std::collections::BTreeSet::new();
        if family.is_empty() {
            return out;
        }
        for run in self.runs.iter().filter(|r| r.family == family) {
            for p in &run.manifest.parts {
                if p.status == PartStatus::Committed {
                    out.insert(crate::manifest::join_key(manifest_dir, &p.path));
                }
            }
        }
        out
    }
}

/// True if `a` and `b` are different split units of one family (`{family}#i` vs `{family}#j`), i.e. concurrent siblings.
fn split_siblings(a: &CensusRun<'_>, b: &CensusRun<'_>) -> bool {
    a.family() == b.family()
        && a.manifest.export_name != b.manifest.export_name
        && a.is_split_unit()
        && b.is_split_unit()
}

/// `"orders#0"` under family `"orders"` is `Some("0")`; a non-split name or an empty family is `None`.
fn unit_index<'a>(m: &'a RunManifest, family: &str) -> Option<&'a str> {
    if family.is_empty() {
        return None;
    }
    m.export_name
        .strip_prefix(family)
        .and_then(|s| s.strip_prefix('#'))
        .filter(|s| !s.is_empty() && s.chars().all(|c| c.is_ascii_digit()))
}

/// True if `a`'s RFC3339 instant is strictly after `b`'s; a lexical compare only if either fails to parse.
pub fn finished_after(a: &str, b: &str) -> bool {
    match (
        chrono::DateTime::parse_from_rfc3339(a).ok(),
        chrono::DateTime::parse_from_rfc3339(b).ok(),
    ) {
        (Some(x), Some(y)) => x > y,
        _ => a > b,
    }
}

/// Per-entry keep mask of the run-id dedupe, shared by [`dedupe_by_run_id`] and [`ManifestCensus::new`].
fn keep_one_per_run(keyed: &[(String, RunManifest)]) -> Vec<bool> {
    let copy_run_ids: std::collections::HashSet<&str> = keyed
        .iter()
        .filter(|(k, _)| is_copy_key(k))
        .map(|(_, m)| m.run_id.as_str())
        .collect();
    keyed
        .iter()
        .map(|(k, m)| is_copy_key(k) || !copy_run_ids.contains(m.run_id.as_str()))
        .collect()
}

/// A listed key whose final segment is a per-run manifest copy rather than the canonical pointer.
pub fn is_copy_key(key: &str) -> bool {
    is_run_unique_manifest_name(key.rsplit('/').next().unwrap_or(""))
}

/// One manifest per run: the canonical pointer is dropped when its run id also has a per-run copy, and kept otherwise.
pub fn dedupe_by_run_id(keyed: Vec<(String, RunManifest)>) -> Vec<(String, RunManifest)> {
    let keep = keep_one_per_run(&keyed);
    keyed
        .into_iter()
        .zip(keep)
        .filter_map(|(entry, keep)| keep.then_some(entry))
        .collect()
}

/// Refuse a Full selection that is not one plain snapshot or one split generation whose windows tile the key space.
pub fn ensure_single_generation(selected: &[&CensusRun<'_>]) -> Result<()> {
    let split: Vec<_> = selected
        .iter()
        .filter_map(|r| r.manifest.split_window.as_ref())
        .collect();
    if split.is_empty() {
        return Ok(());
    }
    let plain = selected.len() - split.len();
    let bottoms = split.iter().filter(|w| w.lo.is_none()).count();
    let tops = split.iter().filter(|w| w.hi.is_none()).count();
    if plain > 0 || bottoms > 1 || tops > 1 {
        crate::rivet_bail!(
            crate::error::codes::LOAD_SPLIT_GENERATIONS_MIXED,
            "Full load over a --pool --split prefix selected parts from MORE THAN ONE split \
             generation ({} split units incl. {bottoms} bottom + {tops} top window(s){}); \
             loading their union would DUPLICATE rows. The prefix holds a prior split run's \
             leftover parts (a later run split into a different unit count, or the export \
             toggled split↔unsplit). Load into a FRESH destination prefix (or clear the stale \
             generation) and re-run.",
            split.len(),
            if plain > 0 {
                format!(", plus {plain} non-split snapshot(s)")
            } else {
                String::new()
            }
        );
    }
    let mut los: Vec<&String> = split.iter().filter_map(|w| w.lo.as_ref()).collect();
    let mut his: Vec<&String> = split.iter().filter_map(|w| w.hi.as_ref()).collect();
    los.sort();
    his.sort();
    if los != his {
        crate::rivet_bail!(
            crate::error::codes::LOAD_SPLIT_GENERATIONS_MIXED,
            "Full load over a --pool --split prefix selected an INCOHERENT set of split windows \
             — the interior boundaries do not tile the key space, so a later run re-sampled to \
             different boundaries and an older unit was substituted for a crashed one. Their \
             union LOSES the gap rows and DUPLICATES the overlap rows (the count gate can't see \
             it). Interior lower bounds {los:?} != upper bounds {his:?}. Load into a FRESH \
             destination prefix (or clear the stale generation) and re-run."
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    /// Ties are not "after", mixed precision compares as an instant, and the malformed fallback is lexical in the same direction.
    #[test]
    fn finished_after_is_a_strict_instant_order_with_a_lexical_fallback() {
        use crate::manifest::census::finished_after;
        assert!(!finished_after(
            "2026-01-01T00:00:00Z",
            "2026-01-01T00:00:00Z"
        ));
        assert!(!finished_after(
            "2026-01-01T00:00:00Z",
            "2026-01-01T00:00:00.000Z"
        ));
        assert!(finished_after(
            "2026-01-01T00:00:00.5Z",
            "2026-01-01T00:00:00Z"
        ));
        assert!(!finished_after(
            "2026-01-01T00:00:00Z",
            "2026-01-01T00:00:00.5Z"
        ));
        assert!(finished_after(
            "2026-01-01T00:00:01+00:00",
            "2026-01-01T00:00:00Z"
        ));
        assert!(finished_after("junk-b", "junk-a"));
        assert!(!finished_after("junk-a", "junk-b"));
    }

    use crate::manifest::census::{
        CensusRun, ManifestCensus, ensure_single_generation, finished_after,
    };
    use crate::manifest::{
        MANIFEST_VERSION, ManifestDestination, ManifestPart, ManifestSource, ManifestStatus,
        PartStatus, RunManifest, SplitWindow,
    };

    /// A minimal Success manifest with the fields the census reads.
    fn m(run: &str, export_name: &str, family: &str) -> RunManifest {
        RunManifest {
            manifest_version: MANIFEST_VERSION,
            run_id: run.into(),
            export_name: export_name.into(),
            export_family: family.into(),
            started_at: "2026-08-21T00:00:00Z".into(),
            finished_at: "2026-08-21T00:01:00Z".into(),
            status: ManifestStatus::Success,
            source: ManifestSource {
                engine: "postgres".into(),
                schema: Some("public".into()),
                table: Some("orders".into()),
                extraction: None,
            },
            destination: ManifestDestination {
                kind: "local".into(),
                uri: "file:///tmp/out".into(),
            },
            format: "parquet".into(),
            compression: "zstd".into(),
            schema_fingerprint: "xxh3:0123456789abcdef".into(),
            row_count: 0,
            part_count: 0,
            parts: Vec::new(),
            column_checksums: None,
            checksum_key_column: None,
            nulled_cells: None,
            filled_columns: None,
            renamed_columns: None,
            checksum_render: None,
            row_hash: None,
            mode: "batch".into(),
            split_window: None,
        }
    }

    fn part(path: &str, status: PartStatus) -> ManifestPart {
        ManifestPart {
            part_id: 0,
            path: path.into(),
            rows: 10,
            size_bytes: 100,
            content_fingerprint: "xxh3:0123456789abcdef".into(),
            content_md5: String::new(),
            status,
        }
    }

    fn window(lo: Option<&str>, hi: Option<&str>) -> SplitWindow {
        SplitWindow {
            key_column: "id".into(),
            lo: lo.map(str::to_string),
            hi: hi.map(str::to_string),
        }
    }

    fn keyed(run: &str, m: RunManifest) -> (String, RunManifest) {
        (format!("base/manifest-{run}.json"), m)
    }

    /// The canonical pointer and the copy of one run are one run; a run only under the canonical name still counts.
    #[test]
    fn census_counts_one_run_per_run_id_keeping_a_legacy_canonical_only_run() {
        let keyed = vec![
            (
                "base/manifest.json".to_string(),
                m("r2", "orders", "orders"),
            ),
            (
                "base/manifest-r2.json".to_string(),
                m("r2", "orders", "orders"),
            ),
            (
                "base/old/manifest.json".to_string(),
                m("r1", "orders", "orders"),
            ),
        ];
        let census = ManifestCensus::new(&keyed);
        let keys: Vec<&str> = census.runs().iter().map(|r| r.key).collect();
        assert_eq!(
            keys,
            vec!["base/manifest-r2.json", "base/old/manifest.json"],
            "the pointer loses to its own copy; the legacy canonical-only run survives"
        );
        assert_eq!(
            census.runs()[1].index,
            2,
            "index points back into the caller's slice so a selection needs no clone"
        );
    }

    /// A legacy (family-less) manifest joins the recorded family of a manifest sharing its export name.
    #[test]
    fn a_legacy_manifest_takes_the_recorded_family_of_the_same_export_name() {
        let keyed = vec![
            keyed("r1", m("r1", "orders", "")),
            keyed("r2", m("r2", "orders", "orders_cdc")),
        ];
        let census = ManifestCensus::new(&keyed);
        assert_eq!(census.runs()[0].family(), "orders_cdc");
    }

    /// Either signal makes a split unit, the `split_window` or the `{family}#i` export name; a plain export's repeated run has neither.
    #[test]
    fn split_unit_identity_reconciles_the_window_and_the_name_pattern() {
        let mut windowed = m("r1", "daily-unit", "daily");
        windowed.split_window = Some(window(None, Some("1000")));
        let mut marker = m("r2", "daily#1", "daily");
        marker.status = ManifestStatus::Running;
        let keyed = vec![
            keyed("r1", windowed),
            keyed("r2", marker),
            keyed("r3", m("r3", "daily", "daily")),
        ];
        let census = ManifestCensus::new(&keyed);
        let units: Vec<&str> = census
            .split_units("daily")
            .iter()
            .map(|r| r.manifest.export_name.as_str())
            .collect();
        assert_eq!(
            units,
            vec!["daily-unit", "daily#1"],
            "a windowed terminal AND a `#i`-named marker are units; a plain run is not"
        );
        assert!(
            census.split_units("").is_empty(),
            "an empty family disambiguates nothing"
        );
    }

    /// Only `Success` runs complete; a failed, interrupted or running run of the family is not counted.
    #[test]
    fn completed_selects_only_the_success_runs_of_one_family() {
        let mut failed = m("r2", "orders", "orders");
        failed.status = ManifestStatus::Failed;
        let mut running = m("r3", "orders", "orders");
        running.status = ManifestStatus::Running;
        let keyed = vec![
            keyed("r1", m("r1", "orders", "orders")),
            keyed("r2", failed),
            keyed("r3", running),
            keyed("r4", m("r4", "other", "other")),
        ];
        let census = ManifestCensus::new(&keyed);
        let ids = |runs: Vec<&CensusRun<'_>>| -> Vec<String> {
            runs.iter().map(|r| r.manifest.run_id.clone()).collect()
        };
        assert_eq!(ids(census.completed("orders")), vec!["r1"]);
        assert_eq!(ids(census.succeeded()), vec!["r1", "r4"]);
        assert!(census.completed("").is_empty());
    }

    /// A failed unit declares parts gc may have collected, so only `Success` units complete.
    #[test]
    fn completed_split_units_skip_a_failed_unit_and_a_plain_run() {
        let mut ok = m("r1", "daily-unit", "daily");
        ok.split_window = Some(window(None, Some("1000")));
        let mut failed = m("r2", "daily-unit", "daily");
        failed.split_window = Some(window(Some("1000"), None));
        failed.status = ManifestStatus::Failed;
        let mut foreign = m("r4", "other-unit", "other");
        foreign.split_window = Some(window(None, Some("5")));
        let keyed = vec![
            keyed("r1", ok),
            keyed("r2", failed),
            keyed("r3", m("r3", "daily", "daily")),
            keyed("r4", foreign),
        ];
        let census = ManifestCensus::new(&keyed);
        let ids: Vec<&str> = census
            .completed_split_units("daily")
            .iter()
            .map(|r| r.manifest.run_id.as_str())
            .collect();
        assert_eq!(ids, vec!["r1"]);
        assert!(census.completed_split_units("").is_empty());
    }

    /// A later run of the same unit or of the whole export takes a unit out of what stands; a later sibling does not.
    #[test]
    fn a_unit_stands_until_it_or_the_whole_export_runs_again() {
        let unit = |run: &str, name: &str, started: &str| {
            let mut unit = m(run, name, "daily");
            unit.split_window = Some(window(None, Some("1000")));
            unit.started_at = started.into();
            keyed(run, unit)
        };
        let mut all = vec![
            unit("r1", "daily#0", "2027-01-01T00:00:00Z"),
            unit("r2", "daily#1", "2027-01-01T00:00:01Z"),
            unit("r3", "daily#1", "2027-01-02T00:00:00Z"),
        ];
        let standing = |all: &[(String, RunManifest)]| -> Vec<String> {
            let census = ManifestCensus::new(all);
            let units = census.standing_split_units("daily");
            units.iter().map(|r| r.manifest.run_id.clone()).collect()
        };
        assert_eq!(standing(&all), ["r1", "r3"]);
        let mut whole = m("r4", "daily", "daily");
        whole.started_at = "2027-01-03T00:00:00Z".into();
        all.push(keyed("r4", whole));
        assert!(standing(&all).is_empty());
    }

    /// A later-started split sibling that finished first does not supersede a live sibling.
    #[test]
    fn a_split_sibling_does_not_supersede_a_live_sibling_but_its_own_rerun_does() {
        let live = {
            let mut x = m("r0", "orders#0", "orders");
            x.status = ManifestStatus::Running;
            x.started_at = "2026-08-21T00:00:00Z".into();
            x
        };
        let sibling = {
            let mut x = m("r1", "orders#1", "orders");
            x.started_at = "2026-08-21T00:00:30Z".into();
            x
        };
        let keyed = vec![keyed("r0", live), keyed("r1", sibling)];
        let census = ManifestCensus::new(&keyed);
        assert!(!census.superseded(&census.runs()[0]));
        assert!(census.active_running(), "the live unit is still writing");

        let mut rerun = m("r2", "orders#0", "orders");
        rerun.started_at = "2026-08-21T00:01:00Z".into();
        let keyed = vec![
            keyed.into_iter().next().unwrap(),
            ("base/manifest-r2.json".to_string(), rerun),
        ];
        let census = ManifestCensus::new(&keyed);
        assert!(census.superseded(&census.runs()[0]));
        assert!(!census.active_running());
    }

    /// `active_running_ids` names the same runs `active_running` counts, also when supersession makes a marker dead.
    #[test]
    fn active_running_ids_names_exactly_the_runs_active_running_counts() {
        let running = |id: &str, unit: &str, at: &str| {
            let mut x = m(id, unit, "orders");
            x.status = ManifestStatus::Running;
            x.started_at = at.into();
            x
        };

        let two_live = vec![
            keyed("r0", running("r0", "orders#0", "2026-08-21T00:00:00Z")),
            keyed("r9", running("r9", "orders#1", "2026-08-21T00:00:00Z")),
        ];
        let census = ManifestCensus::new(&two_live);
        assert!(census.active_running());
        let ids = census.active_running_ids();
        assert_eq!(ids.len(), 2, "both live markers are named: {ids:?}");
        assert!(ids.contains("r0") && ids.contains("r9"), "{ids:?}");

        let mut done = m("r1", "orders#0", "orders");
        done.started_at = "2026-08-21T00:01:00Z".into();
        let superseded = vec![
            keyed("r0", running("r0", "orders#0", "2026-08-21T00:00:00Z")),
            keyed("r1", done),
        ];
        let census = ManifestCensus::new(&superseded);
        assert!(!census.active_running());
        assert!(
            census.active_running_ids().is_empty(),
            "a superseded marker is a dead crash marker, not a live run: {:?}",
            census.active_running_ids()
        );
    }

    /// A newer failed or running run leaves an older live marker active; only a newer success retires it.
    #[test]
    fn a_newer_failed_or_running_run_does_not_supersede_a_live_marker() {
        let live = {
            let mut x = m("r0", "orders", "orders");
            x.status = ManifestStatus::Running;
            x.started_at = "2026-08-21T00:00:00Z".into();
            x.finished_at = String::new();
            x
        };
        for status in [ManifestStatus::Failed, ManifestStatus::Running] {
            let successor = {
                let mut x = m("r1", "orders", "orders");
                x.status = status;
                x.started_at = "2026-08-21T00:05:00Z".into();
                x
            };
            let keyed = vec![keyed("r0", live.clone()), keyed("r1", successor)];
            let census = ManifestCensus::new(&keyed);
            assert!(
                !census.superseded(&census.runs()[0]),
                "a newer {status:?} proves somebody tried, not that the live run died"
            );
            assert!(
                census.active_running(),
                "the live marker must keep protecting its unmanifested parts"
            );
        }
        let mut done = m("r2", "orders", "orders");
        done.started_at = "2026-08-21T00:10:00Z".into();
        let keyed = vec![keyed("r0", live), keyed("r2", done)];
        let census = ManifestCensus::new(&keyed);
        assert!(census.superseded(&census.runs()[0]));
        assert!(!census.active_running());
    }

    /// A crashed run's parts are spared while a same-family run is live, and are terminal debris otherwise.
    #[test]
    fn a_terminal_run_is_adopted_only_while_a_same_family_run_is_live() {
        let mut crashed = m("r1", "orders", "orders");
        crashed.status = ManifestStatus::Interrupted;
        crashed.started_at = "2026-08-21T00:00:00Z".into();
        let mut live = m("r2", "orders", "orders");
        live.status = ManifestStatus::Running;
        live.started_at = "2026-08-21T00:05:00Z".into();

        let alone = vec![keyed("r1", crashed.clone())];
        let census = ManifestCensus::new(&alone);
        assert!(!census.adopted_by_active_running(&census.runs()[0]));

        let resuming = vec![keyed("r1", crashed), keyed("r2", live)];
        let census = ManifestCensus::new(&resuming);
        assert!(census.adopted_by_active_running(&census.runs()[0]));
    }

    /// Only a `{family}#<digits>` name is a split unit: `#eu`, a bare `#` and a plain name are ordinary exports of the family.
    #[test]
    fn only_a_digit_suffix_after_the_family_makes_a_run_a_split_unit() {
        let named = |name: &str| {
            let keyed = vec![keyed("r1", m("r1", name, "orders"))];
            let census = ManifestCensus::new(&keyed);
            let run = &census.runs()[0];
            (
                run.unit_index().map(str::to_string),
                run.is_split_unit(),
                census.split_units("orders").len(),
            )
        };
        assert_eq!(named("orders#0"), (Some("0".into()), true, 1));
        assert_eq!(named("orders#12"), (Some("12".into()), true, 1));
        for plain in ["orders", "orders#", "orders#eu", "orders#1a", "orders_1"] {
            assert_eq!(named(plain), (None, false, 0), "{plain}");
        }

        let mut marker = m("r0", "orders#us", "orders");
        marker.status = ManifestStatus::Running;
        let mut done = m("r1", "orders#eu", "orders");
        done.started_at = "2026-08-21T00:05:00Z".into();
        let keyed = vec![keyed("r0", marker), keyed("r1", done)];
        let census = ManifestCensus::new(&keyed);
        assert!(census.superseded(&census.runs()[0]));
    }

    /// A run that started at the same instant as another neither supersedes nor adopts it.
    #[test]
    fn a_run_that_started_at_the_same_instant_neither_supersedes_nor_adopts() {
        let at = |run: &str, status: ManifestStatus, started: &str| {
            let mut x = m(run, "orders", "orders");
            x.status = status;
            x.started_at = started.into();
            keyed(run, x)
        };
        const T0: &str = "2026-08-21T00:00:00+00:00";
        const T1: &str = "2026-08-21T00:00:01+00:00";

        for (success_at, superseded) in [(T1, true), (T0, false)] {
            let keyed = vec![
                at("r0", ManifestStatus::Running, T0),
                at("r1", ManifestStatus::Success, success_at),
            ];
            let census = ManifestCensus::new(&keyed);
            assert_eq!(
                census.superseded(&census.runs()[0]),
                superseded,
                "success started at {success_at}"
            );
            assert_eq!(census.active_running(), !superseded, "{success_at}");
        }

        for (marker_at, adopted) in [(T1, true), (T0, false)] {
            let keyed = vec![
                at("r0", ManifestStatus::Interrupted, T0),
                at("r1", ManifestStatus::Running, marker_at),
            ];
            let census = ManifestCensus::new(&keyed);
            assert_eq!(
                census.adopted_by_active_running(&census.runs()[0]),
                adopted,
                "marker started at {marker_at}"
            );
        }

        let keyed = vec![at("r0", ManifestStatus::Running, T0)];
        let census = ManifestCensus::new(&keyed);
        assert!(!census.adopted_by_active_running(&census.runs()[0]));
    }

    /// Two runs whose finish stamps are the same unreadable text: the selection keeps the first listed.
    #[test]
    fn an_unreadable_finish_stamp_that_ties_is_not_after_in_either_direction() {
        assert!(!finished_after("junk", "junk"));
        assert!(!finished_after("", ""));

        let unreadable = |run: &str| {
            let mut x = m(run, "orders", "orders");
            x.finished_at = "not-a-time".into();
            keyed(run, x)
        };
        let keyed = vec![unreadable("r1"), unreadable("r2")];
        let census = ManifestCensus::new(&keyed);
        let sel: Vec<&str> = census
            .latest_generation()
            .iter()
            .map(|r| r.manifest.run_id.as_str())
            .collect();
        assert_eq!(sel, vec!["r1"]);
    }

    /// A plain snapshot beside a split generation is refused, and a second top window is named with the counts.
    #[test]
    fn a_plain_snapshot_or_a_second_top_window_is_refused_as_a_second_generation() {
        let unit = |run: &str, name: &str, lo, hi| {
            let mut x = m(run, name, "daily");
            x.split_window = Some(window(lo, hi));
            keyed(run, x)
        };
        let refusal = |keyed: Vec<(String, RunManifest)>| {
            let census = ManifestCensus::new(&keyed);
            ensure_single_generation(&census.latest_generation())
                .expect_err("two generations must not load as one")
                .to_string()
        };

        let with_plain = refusal(vec![
            unit("r1", "daily#0", None, Some("500")),
            unit("r2", "daily#1", Some("500"), None),
            keyed("r3", m("r3", "daily", "daily")),
        ]);
        assert!(
            with_plain.contains("MORE THAN ONE split generation"),
            "{with_plain}"
        );
        assert!(
            with_plain.contains(
                "(2 split units incl. 1 bottom + 1 top window(s), plus 1 non-split snapshot(s));"
            ),
            "{with_plain}"
        );

        let two_tops = refusal(vec![
            unit("r1", "daily#0", None, Some("500")),
            unit("r2", "daily#1", Some("500"), None),
            unit("r3", "daily#2", Some("300"), None),
        ]);
        assert!(
            two_tops.contains("MORE THAN ONE split generation"),
            "{two_tops}"
        );
        assert!(
            two_tops.contains("(3 split units incl. 1 bottom + 2 top window(s));"),
            "{two_tops}"
        );
    }

    /// The latest run per unit: all N units of a split snapshot are selected, and their windows tile.
    #[test]
    fn latest_generation_takes_the_newest_run_of_every_unit() {
        let unit = |run: &str, name: &str, finished: &str, lo, hi| {
            let mut x = m(run, name, "daily");
            x.finished_at = finished.into();
            x.split_window = Some(window(lo, hi));
            keyed(run, x)
        };
        let keyed = vec![
            unit("r1", "daily#0", "2026-08-21T00:01:00Z", None, Some("500")),
            unit("r2", "daily#0", "2026-08-21T00:02:00Z", None, Some("500")),
            unit("r3", "daily#1", "2026-08-21T00:01:30Z", Some("500"), None),
        ];
        let census = ManifestCensus::new(&keyed);
        let sel = census.latest_generation();
        let runs: Vec<&str> = sel.iter().map(|r| r.manifest.run_id.as_str()).collect();
        assert_eq!(
            runs,
            vec!["r2", "r3"],
            "newest per unit, ordered by unit name"
        );
        ensure_single_generation(&sel).expect("the two windows tile the key space");
    }

    /// Two generations mixed in one selection are refused, because their union would duplicate rows.
    #[test]
    fn ensure_single_generation_refuses_a_mixed_and_a_non_tiling_selection() {
        let unit = |run: &str, name: &str, lo, hi| {
            let mut x = m(run, name, "daily");
            x.split_window = Some(window(lo, hi));
            keyed(run, x)
        };
        let mixed = vec![
            unit("r1", "daily#0", None, Some("500")),
            unit("r2", "daily#1", Some("500"), None),
            unit("r3", "daily#2", None, Some("300")),
        ];
        let census = ManifestCensus::new(&mixed);
        let sel = census.latest_generation();
        let err = ensure_single_generation(&sel).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_LOAD_SPLIT_GENERATIONS_MIXED", 5);
        let err = err.to_string();
        assert!(err.contains("MORE THAN ONE split generation"), "{err}");

        let holed = vec![
            unit("r1", "daily#0", None, Some("500")),
            unit("r2", "daily#1", Some("700"), None),
        ];
        let census = ManifestCensus::new(&holed);
        let sel = census.latest_generation();
        let err = ensure_single_generation(&sel).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_LOAD_SPLIT_GENERATIONS_MIXED", 5);
        let err = err.to_string();
        assert!(err.contains("INCOHERENT set of split windows"), "{err}");

        let plain = vec![keyed("r1", m("r1", "orders", "orders"))];
        let census = ManifestCensus::new(&plain);
        ensure_single_generation(&census.latest_generation()).unwrap();
    }

    /// Every same-family run's committed parts are claimed; never a foreign family's, a quarantined part, or any under an empty family.
    #[test]
    fn claimed_parts_covers_the_family_only_and_committed_only() {
        let with_part = |run: &str, name: &str, fam: &str, path: &str, status| {
            let mut x = m(run, name, fam);
            x.parts = vec![part(path, status)];
            keyed(run, x)
        };
        let keyed = vec![
            with_part(
                "r1",
                "daily#0",
                "daily",
                "daily#0_p.parquet",
                PartStatus::Committed,
            ),
            with_part(
                "r2",
                "daily",
                "daily",
                "daily_old.parquet",
                PartStatus::Committed,
            ),
            with_part(
                "r3",
                "daily#1",
                "daily",
                "daily#1_q.parquet",
                PartStatus::Quarantined,
            ),
            with_part(
                "r4",
                "other",
                "other",
                "other_p.parquet",
                PartStatus::Committed,
            ),
            {
                let (k, mut nameless) =
                    with_part("r5", "", "", "nameless_p.parquet", PartStatus::Committed);
                nameless.split_window = Some(window(None, None));
                (k, nameless)
            },
        ];
        let census = ManifestCensus::new(&keyed);
        let claimed = census.claimed_parts("daily", "sub");
        assert_eq!(
            claimed,
            ["sub/daily#0_p.parquet", "sub/daily_old.parquet"]
                .into_iter()
                .map(String::from)
                .collect(),
            "same-family committed parts only, resolved against the manifest dir: {claimed:?}"
        );
        assert!(
            census.claimed_parts("", "sub").is_empty(),
            "an empty family claims nothing — not even a part declared by a manifest that \
             resolves to it"
        );
        assert!(
            census.split_units("").is_empty(),
            "…and nothing is a split UNIT of the empty family, window or not"
        );
    }
}
