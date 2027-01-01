//! **Layer: Planning** (decision-only, no I/O)

use std::collections::BTreeMap;

use crate::destination::ObjectMeta;
use crate::error::Code;
use crate::manifest::{ManifestStatus, RunManifest};
use crate::pipeline::manifest_reconcile::{PartPresence, reconcile_manifest_against_listing};

/// One read of the prefix: its value, or why it could not be read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Read<T> {
    Done(T),
    Failed(String),
}

/// What the state records about the export at this prefix.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StateView {
    pub unfinished_run: Option<String>,
    pub last_run_failed: bool,
    pub last_run_id: Option<String>,
    pub recorded_success: bool,
}

/// The key range one part covered, as far as the state or manifest recorded it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PartRange {
    Part {
        lo: Option<String>,
        hi: Option<String>,
    },
    RunOnly {
        lo: Option<String>,
        hi: Option<String>,
    },
    Unrecorded,
}

/// Everything the verdict is decided from; the caller reads it, this module only classifies.
#[derive(Debug, Clone)]
pub struct PrefixEvidence {
    pub inspectable: bool,
    pub export_family: String,
    pub manifest_mode: String,
    pub marker: Read<bool>,
    pub manifest: Read<Option<RunManifest>>,
    pub listing: Read<Vec<ObjectMeta>>,
    pub last_delivery: Read<Option<RunManifest>>,
    /// The deliveries the state expects here that the listing does not hold whole; `None` where the state was not asked.
    pub incomplete: Read<Option<Vec<Delivered>>>,
    /// Whether `rivet load` took the run `manifest.json` names, so its parts may be gone.
    pub canonical_is_loaded: bool,
    pub state: StateView,
    pub part_ranges: BTreeMap<String, PartRange>,
}

/// A delivered run as its manifest at the prefix declares it, or as the state does where no manifest names it.
#[derive(Debug, Clone, PartialEq)]
pub struct Delivered {
    pub run: RunManifest,
    pub named: bool,
}

/// A delivered run the prefix does not hold whole, with its gone parts; none where only its manifest is gone.
#[derive(Debug, Clone, PartialEq)]
pub struct GoneRun {
    pub run: RunManifest,
    pub parts: Vec<GonePart>,
}

/// A part the manifest names that is not at the prefix as recorded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GonePart {
    pub path: String,
    pub presence: PartPresence,
    pub range: PartRange,
}

/// Which read of the prefix failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadStep {
    Marker,
    Manifest,
    Listing,
}

/// What the destination prefix holds for one export (ADR-0041 D1).
#[derive(Debug, Clone, PartialEq)]
pub enum PrefixVerdict {
    Absent,
    Untracked,
    Partial {
        run_id: Option<String>,
    },
    Lost,
    Complete,
    CompleteGone {
        runs: Vec<GoneRun>,
        unfinished: bool,
    },
    Foreign(Foreign),
    Unreadable {
        step: ReadStep,
        cause: String,
    },
    NotInspectable,
}

/// Whose manifest sits at a prefix that is not this export's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Foreign {
    Mode { mode: String, run_id: String },
    Export { family: String, run_id: String },
}

/// A verdict and the objects under the prefix no manifest names.
#[derive(Debug, Clone, PartialEq)]
pub struct PrefixInspection {
    pub verdict: PrefixVerdict,
    pub untracked: Vec<String>,
}

/// The verdict without its evidence: one row of the resume table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum VerdictKind {
    Absent,
    Untracked,
    Partial,
    Complete,
    CompleteGone,
    Lost,
    ForeignMode,
    ForeignExport,
    Unreadable,
    NotInspectable,
}

/// The mode class of an export: one column of the resume table (ADR-0041 D2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ModeClass {
    Snapshot,
    CheckpointedPaging,
    UncheckpointedPaging,
    Cursor,
    Cdc,
    SplitUnit,
}

/// Why `--resume` is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refusal {
    NoCheckpoint,
    AlreadyComplete,
    PartsGone,
    DeliveryLost,
    ForeignMode,
    ForeignExport,
    Unreadable,
}

/// What `--resume` does for one verdict and mode class.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResumeAction {
    Run,
    RunWarnUntracked,
    RunQuarantineUntracked,
    Continue,
    Delta,
    Skip,
    Restore,
    Refuse(Refusal),
}

impl VerdictKind {
    pub const ALL: [VerdictKind; 10] = [
        VerdictKind::Absent,
        VerdictKind::Untracked,
        VerdictKind::Partial,
        VerdictKind::Complete,
        VerdictKind::CompleteGone,
        VerdictKind::Lost,
        VerdictKind::ForeignMode,
        VerdictKind::ForeignExport,
        VerdictKind::Unreadable,
        VerdictKind::NotInspectable,
    ];
}

impl ModeClass {
    pub const ALL: [ModeClass; 6] = [
        ModeClass::Snapshot,
        ModeClass::CheckpointedPaging,
        ModeClass::UncheckpointedPaging,
        ModeClass::Cursor,
        ModeClass::Cdc,
        ModeClass::SplitUnit,
    ];
}

impl PrefixVerdict {
    /// The table row this verdict reads.
    pub fn kind(&self) -> VerdictKind {
        match self {
            PrefixVerdict::Absent => VerdictKind::Absent,
            PrefixVerdict::Untracked => VerdictKind::Untracked,
            PrefixVerdict::Partial { .. } => VerdictKind::Partial,
            PrefixVerdict::Lost => VerdictKind::Lost,
            PrefixVerdict::Complete => VerdictKind::Complete,
            PrefixVerdict::CompleteGone { .. } => VerdictKind::CompleteGone,
            PrefixVerdict::Foreign(Foreign::Mode { .. }) => VerdictKind::ForeignMode,
            PrefixVerdict::Foreign(Foreign::Export { .. }) => VerdictKind::ForeignExport,
            PrefixVerdict::Unreadable { .. } => VerdictKind::Unreadable,
            PrefixVerdict::NotInspectable => VerdictKind::NotInspectable,
        }
    }
}

impl Refusal {
    /// The error code each refusal carries.
    pub fn code(self) -> Code {
        use crate::error::codes;
        match self {
            Refusal::NoCheckpoint => codes::CLI_OPTION_UNSUPPORTED,
            Refusal::AlreadyComplete => codes::DEST_ALREADY_COMPLETE,
            Refusal::PartsGone | Refusal::DeliveryLost => codes::DEST_COMMITTED_PART_GONE,
            Refusal::ForeignMode => codes::DEST_PREFIX_MODE_MISMATCH,
            Refusal::ForeignExport => codes::DEST_PREFIX_FOREIGN_EXPORT,
            Refusal::Unreadable => codes::DEST_PREFIX_UNLISTABLE,
        }
    }
}

/// Classify what the prefix holds from evidence the caller read once (ADR-0041 D1, R2).
pub fn inspect(ev: &PrefixEvidence) -> PrefixInspection {
    let verdict_only = |verdict| PrefixInspection {
        verdict,
        untracked: Vec::new(),
    };
    if !ev.inspectable {
        return verdict_only(PrefixVerdict::NotInspectable);
    }
    let marker = match &ev.marker {
        Read::Done(m) => *m,
        Read::Failed(cause) => return verdict_only(unreadable(ReadStep::Marker, cause)),
    };
    let manifest = match &ev.manifest {
        Read::Done(m) => m.as_ref(),
        Read::Failed(cause) => return verdict_only(unreadable(ReadStep::Manifest, cause)),
    };
    let listing = match &ev.listing {
        Read::Done(l) => l.as_slice(),
        Read::Failed(cause) => return verdict_only(unreadable(ReadStep::Listing, cause)),
    };
    if let Read::Failed(cause) = &ev.last_delivery {
        return verdict_only(unreadable(ReadStep::Manifest, cause));
    }
    let incomplete = match &ev.incomplete {
        Read::Done(d) => d.as_deref(),
        Read::Failed(cause) => return verdict_only(unreadable(ReadStep::Manifest, cause)),
    };
    let gone = gone_runs(ev, incomplete.unwrap_or_default(), listing);
    match manifest {
        Some(m) => inspect_with_manifest(ev, m, marker, listing, gone),
        None => {
            let verdict = inspect_without_manifest(&ev.state, marker, listing);
            if verdict != PrefixVerdict::Lost || incomplete.is_none() {
                return verdict_only(verdict);
            }
            if gone.is_empty() {
                return verdict_only(PrefixVerdict::Complete);
            }
            PrefixInspection {
                verdict: PrefixVerdict::CompleteGone {
                    runs: gone,
                    unfinished: ev.state.unfinished_run.is_some() || ev.state.last_run_failed,
                },
                untracked: listing.iter().map(|o| o.key.clone()).collect(),
            }
        }
    }
}

/// An unreadable prefix never reads as empty or as state-only.
fn unreadable(step: ReadStep, cause: &str) -> PrefixVerdict {
    PrefixVerdict::Unreadable {
        step,
        cause: cause.to_string(),
    }
}

/// The verdict of a prefix whose `manifest.json` was read.
fn inspect_with_manifest(
    ev: &PrefixEvidence,
    m: &RunManifest,
    marker: bool,
    listing: &[ObjectMeta],
    mut gone: Vec<GoneRun>,
) -> PrefixInspection {
    if let Some(found) = foreign(ev, m) {
        return PrefixInspection {
            verdict: PrefixVerdict::Foreign(found),
            untracked: Vec::new(),
        };
    }
    let rec = reconcile_manifest_against_listing(m, listing, "");
    let untracked = rec.untracked.iter().map(|o| o.key.clone()).collect();
    let delivered = m.status == ManifestStatus::Success && marker;
    let unfinished = !delivered || ev.state.unfinished_run.is_some() || ev.state.last_run_failed;
    let partial = || PrefixVerdict::Partial {
        run_id: ev.state.unfinished_run.clone().or(Some(m.run_id.clone())),
    };
    let told = matches!(&ev.incomplete, Read::Done(Some(_)));
    let earlier = m.parts.is_empty() && last_delivery(ev).is_some();
    let last = if m.status == ManifestStatus::Success && !earlier {
        Some(m)
    } else {
        last_delivery(ev)
    };
    let verdict = match last {
        Some(d) => {
            let parts = match ev.canonical_is_loaded && d.run_id == m.run_id {
                true => Vec::new(),
                false => gone_parts(ev, d, listing),
            };
            if !parts.is_empty() && gone.iter().all(|g| g.run.run_id != d.run_id) {
                let run = d.clone();
                gone.push(GoneRun { run, parts });
            }
            if !gone.is_empty() {
                PrefixVerdict::CompleteGone {
                    runs: gone,
                    unfinished,
                }
            } else if unfinished {
                partial()
            } else {
                PrefixVerdict::Complete
            }
        }
        None if !gone.is_empty() => PrefixVerdict::CompleteGone {
            runs: gone,
            unfinished,
        },
        None if ev.state.recorded_success && !told => PrefixVerdict::Lost,
        None => partial(),
    };
    PrefixInspection { verdict, untracked }
}

/// The success manifest copy of the state's newest successful run, when the canonical manifest is no longer it.
fn last_delivery(ev: &PrefixEvidence) -> Option<&RunManifest> {
    match &ev.last_delivery {
        Read::Done(Some(c)) if c.status == ManifestStatus::Success => Some(c),
        Read::Done(_) | Read::Failed(_) => None,
    }
}

/// Those of `expected` that have a part gone or no manifest that names them.
fn gone_runs(ev: &PrefixEvidence, expected: &[Delivered], listing: &[ObjectMeta]) -> Vec<GoneRun> {
    expected
        .iter()
        .map(|d| (d.named, d.run.clone(), gone_parts(ev, &d.run, listing)))
        .filter(|(named, _, parts)| !named || !parts.is_empty())
        .map(|(_, run, parts)| GoneRun { run, parts })
        .collect()
}

/// The parts `d` names that are not at the prefix as recorded, each with its range.
fn gone_parts(ev: &PrefixEvidence, d: &RunManifest, listing: &[ObjectMeta]) -> Vec<GonePart> {
    reconcile_manifest_against_listing(d, listing, "")
        .per_part
        .into_iter()
        .filter(|c| !matches!(c.presence, PartPresence::Present { .. }))
        .map(|c| GonePart {
            range: part_range(ev, d, &c.path),
            path: c.path,
            presence: c.presence,
        })
        .collect()
}

/// The manifest's owner when it is not this export: another mode, or another family (a legacy CDC manifest names its table and no family, so it is not judged).
fn foreign(ev: &PrefixEvidence, m: &RunManifest) -> Option<Foreign> {
    if !m.mode.is_empty() && m.mode != ev.manifest_mode {
        return Some(Foreign::Mode {
            mode: m.mode.clone(),
            run_id: m.run_id.clone(),
        });
    }
    let family = match (m.export_family.is_empty(), m.mode.as_str()) {
        (false, _) => m.export_family.as_str(),
        (true, "cdc") => return None,
        (true, _) => crate::manifest::snapshot_family(&m.export_name),
    };
    (family != ev.export_family).then(|| Foreign::Export {
        family: family.to_string(),
        run_id: m.run_id.clone(),
    })
}

/// The verdict of a prefix with no `manifest.json`.
pub(crate) fn inspect_without_manifest(
    state: &StateView,
    marker: bool,
    listing: &[ObjectMeta],
) -> PrefixVerdict {
    let holds_objects = marker || listing.iter().any(|o| !is_control_object(&o.key));
    if state.recorded_success {
        return PrefixVerdict::Lost;
    }
    if state.unfinished_run.is_some() || (state.last_run_failed && holds_objects) {
        return PrefixVerdict::Partial {
            run_id: state.unfinished_run.clone().or(state.last_run_id.clone()),
        };
    }
    if holds_objects {
        PrefixVerdict::Untracked
    } else {
        PrefixVerdict::Absent
    }
}

/// Whether a key is rivet's own bookkeeping rather than a delivered part.
fn is_control_object(key: &str) -> bool {
    let base = key.rsplit('/').next().unwrap_or(key);
    let quarantine = crate::manifest::QUARANTINE_PREFIX;
    base == crate::manifest::DOCTOR_PROBE_FILENAME
        || crate::manifest::is_run_unique_manifest_name(base)
        || key == quarantine
        || key.starts_with(&format!("{quarantine}/"))
}

/// The recorded range of a gone part: its own, else the run's, else none.
fn part_range(ev: &PrefixEvidence, m: &RunManifest, path: &str) -> PartRange {
    if let Some(r) = ev.part_ranges.get(path) {
        return r.clone();
    }
    match m.source.extraction.as_ref() {
        Some(x) if x.cursor_low.is_some() || x.cursor_high.is_some() => PartRange::RunOnly {
            lo: x.cursor_low.clone(),
            hi: x.cursor_high.clone(),
        },
        _ => PartRange::Unrecorded,
    }
}

/// The resume table of ADR-0041 D2 with R1 and R5: what `--resume` does for a verdict and a mode class.
pub fn resume_action(kind: VerdictKind, class: ModeClass, force: bool) -> ResumeAction {
    use ModeClass as M;
    use ResumeAction as A;
    use VerdictKind as V;
    match (kind, class) {
        (V::Unreadable, _) => A::Refuse(Refusal::Unreadable),
        (V::ForeignMode, _) => A::Refuse(Refusal::ForeignMode),
        (V::ForeignExport, _) => A::Refuse(Refusal::ForeignExport),
        (_, M::UncheckpointedPaging) => A::Refuse(Refusal::NoCheckpoint),
        (V::Absent | V::NotInspectable, _) => A::Run,
        (V::Untracked, M::CheckpointedPaging) => A::RunQuarantineUntracked,
        (V::Untracked, M::Snapshot | M::Cursor | M::Cdc | M::SplitUnit) => A::RunWarnUntracked,
        (V::Partial, M::Snapshot) => A::Run,
        (V::Partial, M::CheckpointedPaging | M::Cursor | M::Cdc | M::SplitUnit) => A::Continue,
        (V::Complete, M::Snapshot | M::SplitUnit) => A::Skip,
        (V::Complete, M::CheckpointedPaging) if force => A::Run,
        (V::Complete, M::CheckpointedPaging) => A::Refuse(Refusal::AlreadyComplete),
        (V::Complete, M::Cursor | M::Cdc) => A::Delta,
        (V::CompleteGone, M::Cdc) => A::Delta,
        (V::CompleteGone, M::Snapshot | M::CheckpointedPaging | M::Cursor) => A::Restore,
        (V::CompleteGone, M::SplitUnit) => A::Refuse(Refusal::PartsGone),
        (V::Lost, M::Snapshot | M::CheckpointedPaging | M::Cursor | M::Cdc | M::SplitUnit) => {
            A::Refuse(Refusal::DeliveryLost)
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::destination::ObjectMeta;
    use crate::manifest::{
        ExtractionMetadata, MANIFEST_VERSION, ManifestDestination, ManifestPart, ManifestSource,
        ManifestStatus, PartStatus, RunManifest,
    };
    use crate::pipeline::manifest_reconcile::PartPresence;
    use crate::pipeline::prefix_verdict::{
        Foreign, ModeClass, PartRange, PrefixEvidence, PrefixVerdict, Read, ReadStep, Refusal,
        ResumeAction, StateView, VerdictKind, inspect, resume_action,
    };
    use std::collections::BTreeMap;

    fn manifest(status: ManifestStatus, parts: &[(&str, u64)]) -> RunManifest {
        RunManifest {
            split_window: None,
            checksum_render: None,
            row_hash: None,
            mode: "batch".into(),
            manifest_version: MANIFEST_VERSION,
            run_id: "r1".into(),
            export_name: "orders".into(),
            export_family: "orders".into(),
            started_at: "2026-12-04T00:00:00Z".into(),
            finished_at: "2026-12-04T00:01:00Z".into(),
            status,
            source: ManifestSource {
                engine: "postgres".into(),
                schema: None,
                table: Some("orders".into()),
                extraction: None,
            },
            destination: ManifestDestination {
                kind: "local".into(),
                uri: "file:///tmp/out".into(),
            },
            format: "parquet".into(),
            compression: "zstd".into(),
            schema_fingerprint: "xxh3:0000000000000001".into(),
            row_count: 0,
            part_count: u32::try_from(parts.len()).unwrap(),
            parts: parts
                .iter()
                .enumerate()
                .map(|(i, (path, size))| ManifestPart {
                    part_id: u32::try_from(i).unwrap() + 1,
                    path: (*path).into(),
                    rows: 10,
                    size_bytes: *size,
                    content_fingerprint: String::new(),
                    content_md5: String::new(),
                    status: PartStatus::Committed,
                })
                .collect(),
            column_checksums: None,
            checksum_key_column: None,
            nulled_cells: None,
            filled_columns: None,
            renamed_columns: None,
        }
    }

    fn obj(key: &str, size: u64) -> ObjectMeta {
        ObjectMeta {
            key: key.into(),
            size_bytes: size,
            content_md5: None,
            changed_at: None,
        }
    }

    fn evidence(marker: bool, m: Option<RunManifest>, listing: Vec<ObjectMeta>) -> PrefixEvidence {
        PrefixEvidence {
            inspectable: true,
            export_family: "orders".into(),
            manifest_mode: "batch".into(),
            marker: Read::Done(marker),
            manifest: Read::Done(m),
            listing: Read::Done(listing),
            last_delivery: Read::Done(None),
            incomplete: Read::Done(None),
            canonical_is_loaded: false,
            state: StateView::default(),
            part_ranges: BTreeMap::new(),
        }
    }

    fn complete_prefix() -> PrefixEvidence {
        evidence(
            true,
            Some(manifest(
                ManifestStatus::Success,
                &[("a.parquet", 10), ("b.parquet", 20)],
            )),
            vec![
                obj("a.parquet", 10),
                obj("b.parquet", 20),
                obj("manifest.json", 1),
                obj("_SUCCESS", 1),
            ],
        )
    }

    /// Every part in place under a marker and a success manifest is Complete.
    #[test]
    fn a_marked_prefix_with_every_part_in_place_is_complete() {
        assert_eq!(inspect(&complete_prefix()).verdict, PrefixVerdict::Complete);
    }

    /// A removed part turns Complete into CompleteGone naming the part (#1342).
    #[test]
    fn a_removed_part_under_a_marker_is_complete_gone_naming_it() {
        let mut ev = complete_prefix();
        ev.listing = Read::Done(vec![
            obj("a.parquet", 10),
            obj("manifest.json", 1),
            obj("_SUCCESS", 1),
        ]);
        let PrefixVerdict::CompleteGone { runs, .. } = inspect(&ev).verdict else {
            panic!("a removed part must not read as complete");
        };
        let parts = &runs[0].parts;
        assert_eq!(parts.len(), 1);
        assert_eq!(parts[0].path, "b.parquet");
        assert_eq!(parts[0].presence, PartPresence::Missing);
        assert_eq!(parts[0].range, PartRange::Unrecorded);
    }

    /// What the state expects decides beside the manifest: an earlier run with a gone part, a run nothing names, a loaded run and a prefix whose manifest is gone or a failed run's.
    #[test]
    fn the_runs_the_state_expects_are_looked_for() {
        use crate::pipeline::prefix_verdict::Delivered;
        let earlier = |part: &str, named| {
            let mut run = manifest(ManifestStatus::Success, &[(part, 5)]);
            run.run_id = "earlier".into();
            Read::Done(Some(vec![Delivered { run, named }]))
        };
        let gone = |ev: &PrefixEvidence| {
            let verdict = inspect(ev).verdict;
            let PrefixVerdict::CompleteGone { runs, unfinished } = verdict else {
                return (vec![(format!("{:?}", verdict.kind()), 0)], None);
            };
            let said = runs.iter().map(|g| (g.run.run_id.clone(), g.parts.len()));
            (said.collect(), Some(unfinished))
        };
        let is = |run: &str, parts| (vec![(run.to_string(), parts)], Some(false));
        let plain = |kind: &str| (vec![(kind.to_string(), 0)], None);
        let mut ev = complete_prefix();
        ev.incomplete = earlier("lost.parquet", true);
        assert_eq!(gone(&ev), is("earlier", 1));
        ev.incomplete = earlier("a.parquet", false);
        assert_eq!(gone(&ev), is("earlier", 1), "another size");
        ev.incomplete = Read::Done(Some(vec![]));
        assert_eq!(gone(&ev), plain("Complete"));
        ev.listing = Read::Done(vec![]);
        assert_eq!(gone(&ev), is("r1", 2), "the manifest's own run");
        ev.canonical_is_loaded = true;
        assert_eq!(gone(&ev), plain("Complete"), "a loaded run");

        let mut bare = evidence(false, None, vec![obj("a.parquet", 5)]);
        bare.state.recorded_success = true;
        assert_eq!(gone(&bare), plain("Lost"), "the state was not asked");
        bare.incomplete = Read::Done(Some(vec![]));
        assert_eq!(gone(&bare), plain("Complete"));
        bare.incomplete = earlier("a.parquet", false);
        assert_eq!(gone(&bare), is("earlier", 0), "only the manifest is gone");
        assert_eq!(inspect(&bare).untracked, ["a.parquet"]);
        bare.state.last_run_failed = true;
        assert_eq!(gone(&bare).1, Some(true));

        bare.manifest = Read::Done(Some(manifest(ManifestStatus::Failed, &[])));
        bare.incomplete = Read::Done(Some(vec![]));
        assert_eq!(gone(&bare), plain("Partial"));
        bare.incomplete = Read::Failed("timed out".into());
        assert_eq!(gone(&bare), plain("Unreadable"));
    }

    /// A part at another size is gone as well.
    #[test]
    fn a_part_at_another_size_is_complete_gone() {
        let mut ev = complete_prefix();
        ev.listing = Read::Done(vec![obj("a.parquet", 10), obj("b.parquet", 7)]);
        assert_eq!(inspect(&ev).verdict.kind(), VerdictKind::CompleteGone);
    }

    /// A gone part carries its own recorded range, else the run's cursor range.
    #[test]
    fn a_gone_part_names_its_own_range_else_the_runs() {
        let mut ev = complete_prefix();
        ev.listing = Read::Done(vec![]);
        let mut m = manifest(
            ManifestStatus::Success,
            &[("a.parquet", 10), ("b.parquet", 20)],
        );
        m.source.extraction = Some(ExtractionMetadata {
            strategy: "incremental".into(),
            cursor_column: Some("id".into()),
            cursor_type: None,
            cursor_low: Some("100".into()),
            cursor_high: Some("200".into()),
            source_row_count: None,
            from_first_key: None,
        });
        ev.manifest = Read::Done(Some(m));
        ev.part_ranges.insert(
            "a.parquet".into(),
            PartRange::Part {
                lo: Some("100".into()),
                hi: Some("150".into()),
            },
        );
        let PrefixVerdict::CompleteGone { runs, .. } = inspect(&ev).verdict else {
            panic!("both parts are gone");
        };
        let parts = &runs[0].parts;
        assert_eq!(
            parts[0].range,
            PartRange::Part {
                lo: Some("100".into()),
                hi: Some("150".into())
            }
        );
        assert_eq!(
            parts[1].range,
            PartRange::RunOnly {
                lo: Some("100".into()),
                hi: Some("200".into())
            }
        );
    }

    /// A run range needs at least one recorded bound; either bound alone is enough.
    #[test]
    fn a_run_range_needs_a_recorded_bound() {
        let cases = [
            (None, None, PartRange::Unrecorded),
            (
                Some("100"),
                None,
                PartRange::RunOnly {
                    lo: Some("100".into()),
                    hi: None,
                },
            ),
            (
                None,
                Some("200"),
                PartRange::RunOnly {
                    lo: None,
                    hi: Some("200".into()),
                },
            ),
        ];
        for (lo, hi, want) in cases {
            let mut ev = complete_prefix();
            ev.listing = Read::Done(vec![]);
            let mut m = manifest(ManifestStatus::Success, &[("a.parquet", 10)]);
            m.source.extraction = Some(ExtractionMetadata {
                strategy: "incremental".into(),
                cursor_column: Some("id".into()),
                cursor_type: None,
                cursor_low: lo.map(Into::into),
                cursor_high: hi.map(Into::into),
                source_row_count: None,
                from_first_key: None,
            });
            ev.manifest = Read::Done(Some(m));
            let PrefixVerdict::CompleteGone { runs, .. } = inspect(&ev).verdict else {
                panic!("the part is gone");
            };
            let parts = &runs[0].parts;
            assert_eq!(parts[0].range, want, "lo={lo:?} hi={hi:?}");
        }
    }

    /// Each failed read is Unreadable, never Absent.
    #[test]
    fn every_failed_read_is_unreadable_and_never_absent() {
        for step in [ReadStep::Marker, ReadStep::Manifest, ReadStep::Listing] {
            let mut ev = evidence(false, None, vec![]);
            match step {
                ReadStep::Marker => ev.marker = Read::Failed("denied".into()),
                ReadStep::Manifest => ev.manifest = Read::Failed("denied".into()),
                ReadStep::Listing => ev.listing = Read::Failed("denied".into()),
            }
            assert_eq!(
                inspect(&ev).verdict,
                PrefixVerdict::Unreadable {
                    step,
                    cause: "denied".into()
                }
            );
        }
    }

    /// A manifest of the other mode is Foreign by mode.
    #[test]
    fn a_manifest_of_the_other_mode_is_foreign() {
        let mut ev = complete_prefix();
        ev.manifest_mode = "cdc".into();
        assert_eq!(inspect(&ev).verdict.kind(), VerdictKind::ForeignMode);
    }

    /// A complete manifest of another export's recorded family is Foreign, never Complete.
    #[test]
    fn a_manifest_of_another_export_is_foreign_not_complete() {
        let mut ev = complete_prefix();
        ev.export_family = "customers".into();
        assert_eq!(
            inspect(&ev).verdict,
            PrefixVerdict::Foreign(Foreign::Export {
                family: "orders".into(),
                run_id: "r1".into()
            })
        );
    }

    /// A legacy batch manifest is judged by its export name; a legacy CDC one, which names its table, is not.
    #[test]
    fn a_legacy_manifest_is_judged_by_its_name_unless_it_is_cdc() {
        let legacy = |mode: &str| {
            let mut ev = complete_prefix();
            ev.export_family = "customers".into();
            ev.manifest_mode = mode.into();
            if let Read::Done(Some(m)) = &mut ev.manifest {
                m.export_family.clear();
                m.mode = mode.into();
            }
            inspect(&ev).verdict.kind()
        };
        assert_eq!(legacy("batch"), VerdictKind::ForeignExport);
        assert_eq!(legacy("cdc"), VerdictKind::Complete);
    }

    /// A failed last run that left parts and no manifest is Partial, not Untracked (owner decision 5).
    #[test]
    fn a_failed_run_with_parts_and_no_manifest_is_partial() {
        let mut ev = evidence(false, None, vec![obj("part-1.parquet", 10)]);
        ev.state.last_run_failed = true;
        ev.state.last_run_id = Some("r7".into());
        assert_eq!(
            inspect(&ev).verdict,
            PrefixVerdict::Partial {
                run_id: Some("r7".into())
            }
        );
        let mut empty = evidence(false, None, vec![]);
        empty.state.last_run_failed = true;
        assert_eq!(inspect(&empty).verdict, PrefixVerdict::Absent);
    }

    /// Only the quarantine folder is bookkeeping; a user file whose name starts with it is not.
    #[test]
    fn the_quarantine_filter_matches_the_folder_not_a_name_prefix() {
        assert_eq!(
            inspect(&evidence(
                false,
                None,
                vec![obj("_quarantine_old.parquet", 1)]
            ))
            .verdict,
            PrefixVerdict::Untracked
        );
        assert_eq!(
            inspect(&evidence(false, None, vec![obj("manifest-r1.json", 1)])).verdict,
            PrefixVerdict::Absent
        );
    }

    /// A failed last run, a running manifest, a missing marker or an open run is Partial.
    #[test]
    fn an_unfinished_run_is_partial_whatever_the_marker_says() {
        let mut failed = complete_prefix();
        failed.state.last_run_failed = true;
        let mut open = complete_prefix();
        open.state.unfinished_run = Some("r2".into());
        let mut running = complete_prefix();
        running.manifest = Read::Done(Some(manifest(
            ManifestStatus::Running,
            &[("a.parquet", 10)],
        )));
        let mut unmarked = complete_prefix();
        unmarked.marker = Read::Done(false);
        for ev in [failed, open, running, unmarked] {
            assert_eq!(inspect(&ev).verdict.kind(), VerdictKind::Partial, "{ev:?}");
        }
    }

    /// A later failed or unfinished run does not hide a gone part of the delivered manifest, nor a lost delivery: the rows are gone whatever ran after.
    #[test]
    fn a_later_run_keeps_a_gone_part_and_a_lost_delivery() {
        for (failed, open) in [
            (true, None),
            (false, Some("r2".to_string())),
            (true, Some("r2".to_string())),
        ] {
            let mut gone = complete_prefix();
            gone.state.last_run_failed = failed;
            gone.state.unfinished_run = open.clone();
            gone.listing = Read::Done(Vec::new());
            assert_eq!(
                inspect(&gone).verdict.kind(),
                VerdictKind::CompleteGone,
                "{failed} {open:?}"
            );
            let mut lost = evidence(false, None, vec![obj("part-1.parquet", 10)]);
            lost.state.recorded_success = true;
            lost.state.last_run_failed = failed;
            lost.state.unfinished_run = open;
            assert_eq!(inspect(&lost).verdict.kind(), VerdictKind::Lost);
        }
    }

    /// A later run that wrote parts and a failed `manifest.json` does not hide the last delivery: its copy's gone parts refuse, and with no copy left the delivery is Lost.
    #[test]
    fn a_failed_canonical_manifest_keeps_the_last_delivery() {
        let failed = || {
            let mut ev = evidence(
                false,
                Some(manifest(ManifestStatus::Failed, &[("c.parquet", 30)])),
                vec![obj("c.parquet", 30), obj("b.parquet", 20)],
            );
            ev.state.recorded_success = true;
            ev
        };
        let mut gone = failed();
        gone.last_delivery = Read::Done(Some(manifest(
            ManifestStatus::Success,
            &[("a.parquet", 10), ("b.parquet", 20)],
        )));
        assert_eq!(inspect(&gone).verdict.kind(), VerdictKind::CompleteGone);
        let mut whole = failed();
        whole.listing = Read::Done(vec![
            obj("a.parquet", 10),
            obj("b.parquet", 20),
            obj("c.parquet", 30),
        ]);
        whole.last_delivery = gone.last_delivery.clone();
        assert_eq!(inspect(&whole).verdict.kind(), VerdictKind::Partial);
        assert_eq!(inspect(&failed()).verdict.kind(), VerdictKind::Lost);
        let mut unmarked = complete_prefix();
        unmarked.marker = Read::Done(false);
        unmarked.state.recorded_success = true;
        assert_eq!(
            inspect(&unmarked).verdict.kind(),
            VerdictKind::Partial,
            "a success manifest without its marker is the delivery, not a lost one"
        );
        let mut unread = failed();
        unread.last_delivery = Read::Failed("denied".into());
        assert_eq!(inspect(&unread).verdict.kind(), VerdictKind::Unreadable);
    }

    /// A success that delivered no part does not hide the last run that did: that run's gone part refuses (amendment to owner decision 8).
    #[test]
    fn an_empty_success_keeps_the_last_delivering_run() {
        let mut ev = evidence(
            true,
            Some(manifest(ManifestStatus::Success, &[])),
            vec![obj("b.parquet", 20)],
        );
        ev.state.recorded_success = true;
        ev.last_delivery = Read::Done(Some(manifest(
            ManifestStatus::Success,
            &[("a.parquet", 10), ("b.parquet", 20)],
        )));
        assert_eq!(inspect(&ev).verdict.kind(), VerdictKind::CompleteGone);
        ev.listing = Read::Done(vec![obj("a.parquet", 10), obj("b.parquet", 20)]);
        assert_eq!(inspect(&ev).verdict.kind(), VerdictKind::Complete);
        ev.last_delivery = Read::Done(None);
        assert_eq!(inspect(&ev).verdict.kind(), VerdictKind::Complete);
    }

    /// A run killed after its first part, before any manifest, is Partial when the state records it (owner decision 5).
    #[test]
    fn a_run_killed_before_its_manifest_is_partial_when_the_state_knows_it() {
        let mut ev = evidence(false, None, vec![obj("part-1.parquet", 10)]);
        ev.state.unfinished_run = Some("r9".into());
        assert_eq!(
            inspect(&ev).verdict,
            PrefixVerdict::Partial {
                run_id: Some("r9".into())
            }
        );
    }

    /// Without a manifest: empty is Absent, objects are Untracked, a recorded success is Lost.
    #[test]
    fn a_prefix_without_a_manifest_is_absent_untracked_or_lost() {
        assert_eq!(
            inspect(&evidence(false, None, vec![])).verdict,
            PrefixVerdict::Absent
        );
        assert_eq!(
            inspect(&evidence(false, None, vec![obj("old.parquet", 1)])).verdict,
            PrefixVerdict::Untracked
        );
        assert_eq!(
            inspect(&evidence(
                false,
                None,
                vec![obj("_quarantine/x/old.parquet", 1)]
            ))
            .verdict,
            PrefixVerdict::Absent
        );
        let mut lost = evidence(false, None, vec![]);
        lost.state.recorded_success = true;
        assert_eq!(inspect(&lost).verdict, PrefixVerdict::Lost);
    }

    /// A streaming destination is not inspected.
    #[test]
    fn a_streaming_destination_is_not_inspectable() {
        let mut ev = evidence(false, None, vec![]);
        ev.inspectable = false;
        ev.listing = Read::Failed("no prefix".into());
        assert_eq!(inspect(&ev).verdict, PrefixVerdict::NotInspectable);
    }

    /// Objects no manifest names are reported beside a Complete verdict.
    #[test]
    fn surplus_objects_ride_beside_the_verdict() {
        let mut ev = complete_prefix();
        if let Read::Done(l) = &mut ev.listing {
            l.push(obj("stray.parquet", 3));
        }
        let got = inspect(&ev);
        assert_eq!(got.verdict, PrefixVerdict::Complete);
        assert_eq!(got.untracked, vec!["stray.parquet".to_string()]);
    }

    /// The resume table cell by cell, as ADR-0041 D2 writes it (S P N C D U columns).
    #[test]
    fn the_resume_table_is_the_adrs() {
        use ResumeAction as A;
        let gone = A::Refuse(Refusal::PartsGone);
        let lost = A::Refuse(Refusal::DeliveryLost);
        let r1 = A::Refuse(Refusal::NoCheckpoint);
        let foreign = A::Refuse(Refusal::ForeignMode);
        let other = A::Refuse(Refusal::ForeignExport);
        let unread = A::Refuse(Refusal::Unreadable);
        let w = A::RunWarnUntracked;
        let expected: [(VerdictKind, [ResumeAction; 6]); 10] = [
            (
                VerdictKind::Absent,
                [A::Run, A::Run, r1, A::Run, A::Run, A::Run],
            ),
            (
                VerdictKind::Untracked,
                [w, A::RunQuarantineUntracked, r1, w, w, w],
            ),
            (
                VerdictKind::Partial,
                [
                    A::Run,
                    A::Continue,
                    r1,
                    A::Continue,
                    A::Continue,
                    A::Continue,
                ],
            ),
            (
                VerdictKind::Complete,
                [
                    A::Skip,
                    A::Refuse(Refusal::AlreadyComplete),
                    r1,
                    A::Delta,
                    A::Delta,
                    A::Skip,
                ],
            ),
            (
                VerdictKind::CompleteGone,
                [A::Restore, A::Restore, r1, A::Restore, A::Delta, gone],
            ),
            (VerdictKind::Lost, [lost, lost, r1, lost, lost, lost]),
            (VerdictKind::ForeignMode, [foreign; 6]),
            (VerdictKind::ForeignExport, [other; 6]),
            (VerdictKind::Unreadable, [unread; 6]),
            (
                VerdictKind::NotInspectable,
                [A::Run, A::Run, r1, A::Run, A::Run, A::Run],
            ),
        ];
        assert_eq!(expected.map(|(k, _)| k), VerdictKind::ALL);
        for (kind, row) in expected {
            for (class, want) in ModeClass::ALL.into_iter().zip(row) {
                assert_eq!(
                    resume_action(kind, class, false),
                    want,
                    "{kind:?} x {class:?}"
                );
            }
        }
    }

    /// `--force` overrides only Complete for checkpointed paging (R5).
    #[test]
    fn force_overrides_only_a_complete_checkpointed_prefix() {
        for kind in VerdictKind::ALL {
            for class in ModeClass::ALL {
                let changed = resume_action(kind, class, true) != resume_action(kind, class, false);
                let allowed =
                    kind == VerdictKind::Complete && class == ModeClass::CheckpointedPaging;
                assert_eq!(changed, allowed, "{kind:?} x {class:?}");
            }
        }
    }

    /// Every refusal carries its code.
    #[test]
    fn each_refusal_carries_its_code() {
        let id = |r: Refusal| r.code().id;
        assert_eq!(id(Refusal::NoCheckpoint), "RIVET_CLI_OPTION_UNSUPPORTED");
        assert_eq!(id(Refusal::AlreadyComplete), "RIVET_DEST_ALREADY_COMPLETE");
        assert_eq!(id(Refusal::PartsGone), "RIVET_DEST_COMMITTED_PART_GONE");
        assert_eq!(id(Refusal::DeliveryLost), "RIVET_DEST_COMMITTED_PART_GONE");
        assert_eq!(id(Refusal::ForeignMode), "RIVET_DEST_PREFIX_MODE_MISMATCH");
        assert_eq!(
            id(Refusal::ForeignExport),
            "RIVET_DEST_PREFIX_FOREIGN_EXPORT"
        );
        assert_eq!(id(Refusal::Unreadable), "RIVET_DEST_PREFIX_UNLISTABLE");
    }
}
