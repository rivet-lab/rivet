//! **Layer: Observability**

use anyhow::OrCode as _;
use serde::{Deserialize, Serialize};

use crate::destination::{Destination, ObjectMeta};
use crate::error::Result;
use crate::manifest::census::{ManifestCensus, is_copy_key};
use crate::manifest::{
    MANIFEST_FILENAME, PartStatus, RunManifest, SUCCESS_FILENAME, join_key, parse_success_marker,
    run_unique_manifest_name, success_marker_body,
};
use crate::pipeline::due_delivery::add_due_parts;
use crate::pipeline::manifest_reconcile::{
    PartPresence, Reconciliation, reconcile_manifest_against_listing,
};
use crate::state::PromisedRun;

pub(crate) use crate::manifest::MANIFEST_MAX_BYTES;

/// Same V21/CWE-400 defense for the sibling control artifact `_SUCCESS`, read by the SAME `verify_at_destination` under the SAME destination-writable threat model but previously UNCAPPED.
pub(crate) const SUCCESS_MARKER_MAX_BYTES: u64 = 4096;

/// Refuses a validation of an export whose `verify: content` its destination can never meet; `remedy` is the asking command's.
pub(crate) fn refuse_unmeetable_content_verify(
    export: &str,
    verify: crate::config::VerifyMode,
    destination: crate::config::DestinationType,
    remedy: &str,
) -> crate::error::Result<()> {
    if verify.unmeetable_on(destination) && !seeded!("unmeetable-content-verify-runs", true, false)
    {
        crate::rivet_bail!(
            crate::error::codes::CONFIG_VERIFY_CONTENT_UNAVAILABLE,
            "export '{export}': `verify: content` can never be met on a `{}` destination, whose \
             listing carries no part MD5, so validating its parts always fails; refused before \
             anything was extracted or verified.\n  Remedy: {remedy}",
            destination.label()
        );
    }
    Ok(())
}

/// How deep a `rivet validate` pass goes — a graded verify layer over the same checks, letting an operator trade thoroughness for latency / cost.
#[derive(clap::ValueEnum, Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ValidateDepth {
    /// Manifest read + self-consistency + `_SUCCESS` only (no prefix listing).
    Light,
    /// Light + part reconcile + untracked surplus (one `list_prefix`).
    Sample,
    /// Sample + the Form B value-checksum re-read (downloads parts; CSV: row counts only).
    #[default]
    Full,
    /// Full + a read-back of the delivered values against counts the source server computes itself.
    Source,
}

impl ValidateDepth {
    /// True iff this level runs the `list_prefix` reconcile (part presence, size, checksum) and the untracked-surplus scan.
    pub(crate) fn runs_part_reconcile(self) -> bool {
        !matches!(self, ValidateDepth::Light)
    }

    /// True iff this level downloads part *bodies*.
    pub(crate) fn runs_part_download(self) -> bool {
        matches!(self, ValidateDepth::Full | ValidateDepth::Source)
    }

    /// True iff this level asks the source server for its own counts.
    pub(crate) fn reads_source(self) -> bool {
        matches!(self, ValidateDepth::Source)
    }

    /// Stable operator-/wire-facing label for the depth a verdict was produced at, surfaced in `summary.json` (`depth_level`) and `rivet validate` output.
    pub fn label(self) -> &'static str {
        match self {
            ValidateDepth::Light => "light",
            ValidateDepth::Sample => "sample",
            ValidateDepth::Full => "full",
            ValidateDepth::Source => "source",
        }
    }
}

/// Read `key` into memory only if its `head()`-reported size is within `max_bytes`.
pub(crate) fn read_capped(dest: &dyn Destination, key: &str, max_bytes: u64) -> Result<Vec<u8>> {
    match dest.head(key)? {
        None => crate::rivet_bail!(
            crate::error::codes::DEST_OBJECT_NOT_FOUND,
            "'{key}' not found at the destination"
        ),
        Some(meta) => {
            if meta.size_bytes > max_bytes {
                crate::rivet_bail!(
                    crate::error::codes::DEST_CONTROL_ARTIFACT_INVALID,
                    "'{key}' is {} bytes, exceeding the {max_bytes}-byte control-artifact \
                     read cap — refusing to load it into memory (possible tampering)",
                    meta.size_bytes
                );
            }
            dest.read(key)
        }
    }
}

/// Outcome of a single `--validate` pass over a destination prefix.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManifestVerification {
    /// True iff a `manifest.json` was found at the destination and parsed.
    pub manifest_found: bool,
    /// Mirrors ADR-0012 M6's required `legacy_run` operator-facing label.
    pub legacy_run: bool,
    /// Manifest parts whose presence and recorded `size_bytes` were confirmed at the destination.
    pub parts_verified: usize,
    /// Subset of `parts_verified` whose **content** was confirmed via an MD5 the store surfaced in its listing (no download).
    #[serde(default)]
    pub parts_md5_verified: usize,
    /// Manifest parts that were declared `committed` but not actually present, present at a different size, or otherwise mismatched.
    pub parts_failed: usize,
    /// True iff `_SUCCESS` exists at the destination AND its body matches the fingerprint of the bytes we read for `manifest.json`.
    pub success_marker_consistent: bool,
    /// Self-consistency of the manifest (`row_count`, `part_count`, duplicate `part_id`s).
    pub manifest_self_consistent: bool,
    /// Final verdict, **derived** (not hand-maintained).
    pub passed: bool,
    /// Per-failure detail.
    pub failures: Vec<Failure>,
    /// The graded depth this verdict was produced at: `"light"`, `"sample"`, or `"full"` (see [`ValidateDepth`]).
    #[serde(default = "default_depth_level")]
    pub depth_level: String,
}

/// `serde(default)` for [`ManifestVerification::depth_level`].
fn default_depth_level() -> String {
    ValidateDepth::Full.label().to_string()
}

/// Runs gone from a prefix together with their manifests, the oldest by its manifest's name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GoneRuns {
    pub runs: usize,
    pub oldest: String,
    pub parts: usize,
    pub parts_gone: usize,
    pub rows: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Failure {
    /// Manifest declared a part that does not exist at the destination.
    PartMissing { part_id: u32, path: String },
    /// Manifest declared a part whose actual size differs from `size_bytes`.
    PartSizeMismatch {
        part_id: u32,
        path: String,
        expected: u64,
        actual: u64,
    },
    /// Part present at the recorded size but its bytes differ: the MD5 the store lists, or at `--depth full` the fingerprint of the part as read, is not the manifest's.
    PartChecksumMismatch {
        part_id: u32,
        path: String,
        expected: String,
        actual: String,
    },
    /// `--depth full` re-read the parts and a per-column VALUE checksum (Form B) disagreed with the manifest.
    ValueChecksumMismatch { detail: String },
    /// `--depth full` found a part whose DECLARED row count disagrees with the rows the file holds.
    PartRowCountMismatch { detail: String },
    /// `--depth full` re-read a CDC export's parts and the `__pos` continuity check found a gap/duplicate in the change positions.
    CdcPositionViolation { detail: String },
    /// `_SUCCESS` exists but its body is malformed (not `xxh3:<16-hex>` after trim).
    SuccessMarkerMalformed { body_preview: String },
    /// `_SUCCESS` body parsed but does not match `xxh3(manifest.json bytes)`.
    SuccessMarkerStale {
        marker_fingerprint: String,
        manifest_fingerprint: String,
    },
    /// `RunManifest::validate_self_consistency` rejected the manifest.
    ManifestSelfInconsistent { detail: String },
    /// Reading `manifest.json` returned an I/O error other than "absent".
    ManifestReadError { detail: String },
    /// Reading `_SUCCESS` returned an I/O error other than "absent".
    SuccessMarkerReadError { detail: String },
    /// Listing the destination prefix returned an I/O error.
    ListPrefixError { detail: String },
    /// A file is present at the destination prefix but no manifest entry references it.
    UntrackedObject { key: String, size_bytes: u64 },
    /// The export declared `verify: content` but some parts could only be size-verified (no comparable content checksum from the store).
    ContentVerificationUnmet { size_only: usize, total: usize },
    /// A manifest was *required* at this prefix (the operator pinned a literal `--prefix`, asserting a real dataset lives here) but none was found.
    ManifestRequiredButAbsent { prefix: String },
    /// A `partition_by` partition the source holds rows for has no manifest at its prefix.
    PartitionNotDelivered { prefix: String, export: String },
    /// The state records a successful run of `export` at this prefix and the destination holds no manifest and no `_SUCCESS` there.
    RecordedDeliveryAbsent { prefix: String, export: String },
    /// Runs the state records as delivered here, and neither loaded nor superseded since, have no readable manifest at the prefix.
    RecordedRunsGone(GoneRuns),
    /// The newest run of `export` the state records at this prefix did not finish, and the destination holds no `_SUCCESS` there.
    DeliveryUnfinished {
        prefix: String,
        export: String,
        run_id: String,
    },
    /// `_SUCCESS` is present and the manifest it was written after is not.
    ManifestMissingUnderMarker { prefix: String },
    /// The manifest's own run status is not `success` (`failed`, `interrupted`, `running`).
    RunNotSuccessful { status: String },
    /// `--depth source` found the delivered parts disagree with the counts the source server returns for the export's query.
    SourceReadbackMismatch { detail: String },
    /// `--depth source` could not read this export's delivery back against the source.
    SourceReadbackNotAvailable { reason: String },
    /// Advisory: `--depth full` re-counted this CSV export's rows per part.
    ValueCheckNotAvailable { format: String },
    /// Advisory: `--depth full` had no recorded checksum to compare the bytes of these parts with.
    ChecksumNotRecorded { parts: usize, total: usize },
    /// Advisory: the run wrote these cells as NULL because MySQL held a zero or partial date.
    CellsWrittenAsNull { detail: String },
}

impl Failure {
    /// Whether this failure invalidates the dataset (flips `passed` to false).
    pub fn is_fatal(&self) -> bool {
        !matches!(
            self,
            Failure::UntrackedObject { .. }
                | Failure::ValueCheckNotAvailable { .. }
                | Failure::ChecksumNotRecorded { .. }
                | Failure::CellsWrittenAsNull { .. }
        )
    }

    /// Whether this failure says rows that were delivered are gone or not as the run wrote them.
    pub(crate) fn costs_rows(&self) -> bool {
        matches!(
            self,
            Failure::PartMissing { .. }
                | Failure::PartSizeMismatch { .. }
                | Failure::PartChecksumMismatch { .. }
                | Failure::ValueChecksumMismatch { .. }
                | Failure::PartRowCountMismatch { .. }
                | Failure::RecordedDeliveryAbsent { .. }
                | Failure::RecordedRunsGone(_)
                | Failure::PartitionNotDelivered { .. }
                | Failure::ManifestMissingUnderMarker { .. }
        )
    }

    /// Whether this failure names a part that stands at its recorded size and is not the one the run wrote.
    pub(crate) fn names_altered_part(&self) -> bool {
        matches!(
            self,
            Failure::PartChecksumMismatch { .. }
                | Failure::ValueChecksumMismatch { .. }
                | Failure::PartRowCountMismatch { .. }
        )
    }

    /// Whether this failure is COULD-NOT-VERIFY (an operational I/O error that prevented the check) rather than VERIFIED-WRONG (the check ran and found the data bad).
    pub fn is_could_not_verify(&self) -> bool {
        matches!(
            self,
            Failure::ManifestReadError { .. }
                | Failure::SuccessMarkerReadError { .. }
                | Failure::ListPrefixError { .. }
                | Failure::RunNotSuccessful { .. }
                | Failure::SourceReadbackNotAvailable { .. }
        )
    }

    /// Mask the credentials in the variants that carry the destination's own error text.
    fn redact_store_text(&mut self) {
        if let Failure::ManifestReadError { detail }
        | Failure::SuccessMarkerReadError { detail }
        | Failure::ListPrefixError { detail } = self
        {
            *detail = crate::redact::redact_secrets(detail);
        }
    }

    /// Stable `RIVET_VERIFY_*` error code for this failure variant.
    pub fn error_code(&self) -> &'static str {
        self.finding().id
    }

    /// The registered finding this variant is.
    fn finding(&self) -> crate::error::Finding {
        use crate::error::findings;
        match self {
            Failure::PartMissing { .. } => findings::PART_MISSING,
            Failure::PartSizeMismatch { .. } => findings::PART_SIZE_MISMATCH,
            Failure::PartChecksumMismatch { .. } => findings::PART_CHECKSUM_MISMATCH,
            Failure::ValueChecksumMismatch { .. } => findings::VALUE_CHECKSUM,
            Failure::PartRowCountMismatch { .. } => findings::PART_ROW_COUNT,
            Failure::SourceReadbackMismatch { .. } => findings::SOURCE_READBACK,
            Failure::SourceReadbackNotAvailable { .. } => findings::SOURCE_READBACK_NOT_AVAILABLE,
            Failure::CdcPositionViolation { .. } => findings::CDC_POSITION,
            Failure::SuccessMarkerMalformed { .. } => findings::SUCCESS_MALFORMED,
            Failure::SuccessMarkerStale { .. } => findings::SUCCESS_STALE,
            Failure::ManifestSelfInconsistent { .. } => findings::MANIFEST_INCONSISTENT,
            Failure::ManifestReadError { .. } => findings::MANIFEST_READ_ERROR,
            Failure::SuccessMarkerReadError { .. } => findings::SUCCESS_READ_ERROR,
            Failure::ListPrefixError { .. } => findings::LIST_ERROR,
            Failure::UntrackedObject { .. } => findings::UNTRACKED_OBJECT,
            Failure::ContentVerificationUnmet { .. } => findings::CONTENT_UNMET,
            Failure::ManifestRequiredButAbsent { .. } => findings::MANIFEST_REQUIRED,
            Failure::PartitionNotDelivered { .. } => findings::PARTITION_NOT_DELIVERED,
            Failure::RecordedDeliveryAbsent { .. } | Failure::RecordedRunsGone(_) => {
                findings::DELIVERY_ABSENT
            }
            Failure::DeliveryUnfinished { .. } => findings::DELIVERY_UNFINISHED,
            Failure::ManifestMissingUnderMarker { .. } => findings::MANIFEST_MISSING,
            Failure::RunNotSuccessful { .. } => findings::RUN_NOT_SUCCESSFUL,
            Failure::ValueCheckNotAvailable { .. } => findings::VALUE_CHECK_NOT_AVAILABLE,
            Failure::ChecksumNotRecorded { .. } => findings::CHECKSUM_NOT_RECORDED,
            Failure::CellsWrittenAsNull { .. } => findings::CELLS_WRITTEN_AS_NULL,
        }
    }
}

/// A prefix whose last run did not end in success.
fn run_not_successful(status: &str) -> String {
    format!(
        "the manifest records its last run as {status}, not success: this prefix \
         does not hold a completed export. Re-run the export."
    )
}

/// Parts whose format carries no value checksum.
fn values_not_read(format: &str) -> String {
    format!(
        "cell values were not re-read: {format} parts carry no value checksum \
         (only parquet does); each part's row count was re-counted instead"
    )
}

/// The delivered values are not the source's.
fn source_disagrees(detail: &str) -> String {
    format!(
        "the delivered values disagree with the source: {detail}. The source may have \
         changed since the run; re-run the export, or grade the files alone with \
         `rivet validate --depth full`"
    )
}

/// Parts the store lists no checksum for.
fn content_unmet(size_only: usize, total: usize) -> String {
    format!(
        "verify: content not met — {size_only} of {total} part(s) only \
         size-verified (no store checksum). GCS and Azure list an MD5 only for a part \
         uploaded in one request: raise `destination.oneshot_budget_mb` (default 64) \
         above the size of the parts uploading at once, or lower `max_file_size`, and \
         run the export again; or set `verify: size`"
    )
}

/// A named prefix with no manifest.
fn manifest_required(prefix: &str) -> String {
    format!(
        "no manifest at {prefix}: a manifest was required here (operator \
         pinned --prefix) but none was found — this prefix was never \
         written, or the data was relocated. Run the export first, or \
         drop --prefix to validate the config-resolved destination."
    )
}

/// A partition of the source that was never delivered.
fn partition_absent(prefix: &str, export: &str) -> String {
    format!(
        "no manifest at {prefix}: the source holds this partition of `{export}` but the \
         destination holds none of it — it was never delivered or its directory was removed"
    )
}

/// A delivery the state records and the destination lacks.
fn delivery_absent(prefix: &str, export: &str) -> String {
    format!(
        "no manifest at {prefix}: the state records a successful run of `{export}` here and \
         the destination holds none of it — the delivery was removed or the destination \
         moved. Restore the prefix from a backup, or deliver the rows again"
    )
}

impl std::fmt::Display for GoneRuns {
    /// How many runs, parts and rows are gone.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            runs,
            oldest,
            parts,
            parts_gone,
            rows,
        } = self;
        write!(
            f,
            "the state records {runs} run(s) here that no later run replaced and `rivet load` has \
             not loaded, and their manifests are gone (the oldest: {oldest}): {parts_gone} of \
             their {parts} part(s) are missing too, {rows} row(s) in all that no load will read"
        )
    }
}

/// A run that began at the prefix and did not end.
fn delivery_unfinished(prefix: &str, export: &str, run_id: &str) -> String {
    format!(
        "the run '{run_id}' of `{export}` began at {prefix} and did not finish, so the files \
         there are not a complete export. If that run is still going, wait for it; otherwise \
         finish the export with `rivet run --export {export}`, then validate"
    )
}

/// A marker whose manifest is gone.
fn manifest_removed(prefix: &str) -> String {
    format!(
        "`_SUCCESS` is present at {prefix} and manifest.json is not: the marker is written \
         only after the manifest, so the manifest was removed and the parts here cannot be \
         verified. Restore manifest.json, or run the export again to write the prefix anew."
    )
}

impl std::fmt::Display for Failure {
    /// One operator-facing line per failure variant.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Failure::PartMissing { part_id, path } => {
                write!(f, "part {} missing at {}", part_id, path)
            }
            Failure::PartSizeMismatch {
                part_id,
                path,
                expected,
                actual,
            } => write!(
                f,
                "part {} size mismatch at {}: manifest {}, dest {}",
                part_id, path, expected, actual
            ),
            Failure::PartRowCountMismatch { detail } => {
                write!(f, "part row count disagrees with the part: {}", detail)
            }
            Failure::ValueChecksumMismatch { detail } => {
                write!(
                    f,
                    "value checksum mismatch (post-write corruption): {detail}"
                )
            }
            Failure::CdcPositionViolation { detail } => {
                write!(f, "cdc __pos continuity violation: {}", detail)
            }
            Failure::SourceReadbackMismatch { detail } => f.write_str(&source_disagrees(detail)),
            Failure::SourceReadbackNotAvailable { reason } => write!(
                f,
                "the delivery was not read back against the source: {reason}"
            ),
            Failure::PartChecksumMismatch {
                part_id,
                path,
                expected,
                actual,
            } => write!(
                f,
                "part {part_id} content mismatch at {path}: manifest checksum {expected}, dest {actual}"
            ),
            Failure::SuccessMarkerMalformed { body_preview } => {
                write!(f, "_SUCCESS body malformed: {body_preview:?}")
            }
            Failure::SuccessMarkerStale {
                marker_fingerprint,
                manifest_fingerprint,
            } => write!(
                f,
                "_SUCCESS body {marker_fingerprint} != manifest fingerprint {manifest_fingerprint} (stale marker)"
            ),
            Failure::ManifestSelfInconsistent { detail } => {
                write!(f, "manifest self-consistency: {detail}")
            }
            Failure::ManifestReadError { detail } => {
                write!(f, "manifest read error: {detail}")
            }
            Failure::SuccessMarkerReadError { detail } => {
                write!(f, "_SUCCESS read error: {detail}")
            }
            Failure::ListPrefixError { detail } => {
                write!(f, "destination listing error: {detail}")
            }
            Failure::UntrackedObject { key, size_bytes } => {
                write!(f, "untracked object: {key} ({size_bytes} bytes)")
            }
            Failure::ContentVerificationUnmet { size_only, total } => {
                f.write_str(&content_unmet(*size_only, *total))
            }
            Failure::ManifestRequiredButAbsent { prefix } => {
                f.write_str(&manifest_required(prefix))
            }
            Failure::PartitionNotDelivered { prefix, export } => {
                f.write_str(&partition_absent(prefix, export))
            }
            Failure::RecordedDeliveryAbsent { prefix, export } => {
                f.write_str(&delivery_absent(prefix, export))
            }
            Failure::RecordedRunsGone(gone) => write!(f, "{gone}"),
            Failure::DeliveryUnfinished {
                prefix,
                export,
                run_id,
            } => f.write_str(&delivery_unfinished(prefix, export, run_id)),
            Failure::ManifestMissingUnderMarker { prefix } => {
                f.write_str(&manifest_removed(prefix))
            }
            Failure::RunNotSuccessful { status } => f.write_str(&run_not_successful(status)),
            Failure::CellsWrittenAsNull { detail } => write!(
                f,
                "zero or partial date cells were written as NULL: {detail}; the columns are labelled \"compatible\", never \"exact\""
            ),
            Failure::ValueCheckNotAvailable { format } => f.write_str(&values_not_read(format)),
            Failure::ChecksumNotRecorded { parts, total } => write!(
                f,
                "{parts} of {total} part(s) have no recorded checksum and were not compared with \
                 the bytes the run wrote"
            ),
        }
    }
}

impl ManifestVerification {
    /// Base verdict: nothing checked yet (no manifest, all counts zero, all sub-checks false, `passed = false`).
    fn empty() -> Self {
        Self {
            manifest_found: false,
            legacy_run: false,
            parts_verified: 0,
            parts_md5_verified: 0,
            parts_failed: 0,
            success_marker_consistent: false,
            manifest_self_consistent: false,
            passed: false,
            failures: Vec::new(),
            depth_level: default_depth_level(),
        }
    }

    /// Recompute `passed` from the verdict's facts.
    fn recompute_passed(&mut self) {
        self.passed = self.manifest_found && !self.failures.iter().any(Failure::is_fatal);
    }

    /// Apply the export's `verify` policy (ADR-0013 / review D).
    pub fn enforce_content_policy(&mut self, require_content: bool) {
        if require_content && self.manifest_found {
            let size_only = self.parts_verified - self.parts_md5_verified;
            if size_only > 0 {
                self.failures.push(Failure::ContentVerificationUnmet {
                    size_only,
                    total: self.parts_verified,
                });
                self.recompute_passed();
            }
        }
    }

    /// Grade the parts of a run that recorded itself failed for a reason `--validate` does not judge.
    pub fn disregard_the_run_status(&mut self) {
        self.failures
            .retain(|f| !matches!(f, Failure::RunNotSuccessful { .. }));
        self.recompute_passed();
    }

    /// Grade a run without the earlier runs' manifest copies the store did not return.
    pub(crate) fn disregard_unread_run_copies(&mut self) {
        if self.manifest_found {
            self.failures
                .retain(|f| !matches!(f, Failure::ManifestReadError { .. }));
            self.recompute_passed();
        }
    }

    /// Apply the "a manifest must exist here" policy (finding #20).
    pub fn require_manifest_present(&mut self, prefix: &str) {
        self.require_manifest_with(Failure::ManifestRequiredButAbsent {
            prefix: prefix.to_string(),
        });
    }

    /// Turn the same bare absent-manifest verdict into the fatal `failure` of a partition the source holds.
    pub fn require_partition_delivered(&mut self, prefix: &str, export: &str) {
        self.require_manifest_with(Failure::PartitionNotDelivered {
            prefix: prefix.to_string(),
            export: export.to_string(),
        });
    }

    /// Turn the same bare absent-manifest verdict into the fatal `failure` of a delivery the state records.
    pub fn require_recorded_delivery(&mut self, prefix: &str, export: &str) {
        if seeded!(
            "validate-reads-a-lost-delivery-as-never-delivered",
            false,
            true
        ) {
            self.require_manifest_with(Failure::RecordedDeliveryAbsent {
                prefix: prefix.to_string(),
                export: export.to_string(),
            });
        }
    }

    /// Fail the verdict: a recorded run of the export did not finish at this prefix.
    pub fn refuse_unfinished(&mut self, prefix: &str, export: &str, run_id: &str) {
        if seeded!("validate-passes-an-unfinished-first-run", false, true) {
            self.legacy_run = false;
            self.failures.push(Failure::DeliveryUnfinished {
                prefix: prefix.to_string(),
                export: export.to_string(),
                run_id: run_id.to_string(),
            });
            self.recompute_passed();
        }
    }

    /// Turn the same bare absent-manifest verdict into a prefix that could not be listed.
    pub fn report_unlisted(&mut self, detail: String) {
        let mut failure = Failure::ListPrefixError { detail };
        failure.redact_store_text();
        self.require_manifest_with(failure);
    }

    /// Whether this is the bare absent-manifest verdict: no manifest, no `_SUCCESS`, no other failure.
    pub fn is_bare_legacy(&self) -> bool {
        self.legacy_run && !self.manifest_found && !self.has_failures()
    }

    /// Push `failure` for an absent manifest that carries no other failure.
    fn require_manifest_with(&mut self, failure: Failure) {
        if !self.manifest_found && !self.has_failures() {
            self.legacy_run = false;
            self.failures.push(failure);
            self.recompute_passed();
        }
    }

    /// Construct the M6 (legacy run) verdict for a destination that has no manifest at all.
    pub fn legacy() -> Self {
        Self {
            legacy_run: true,
            ..Self::empty()
        }
    }

    /// The verdict of a manifest the store did not return, with the store's own error.
    pub(crate) fn unread(detail: String) -> Self {
        Self {
            failures: vec![Failure::ManifestReadError { detail }],
            ..Self::empty()
        }
    }

    /// Whether the store failed a read this verdict needed.
    pub(crate) fn could_not_verify(&self) -> bool {
        self.failures.iter().any(Failure::is_could_not_verify)
    }

    /// True iff this verification surfaced any explicit failure (i.e.
    pub fn has_failures(&self) -> bool {
        !self.failures.is_empty()
    }

    /// Whether any fatal failure is VERIFIED-WRONG (the check ran and the data is bad); a warning is neither that nor COULD-NOT-VERIFY.
    pub fn has_verified_wrong_failure(&self) -> bool {
        self.failures
            .iter()
            .any(|f| f.is_fatal() && !f.is_could_not_verify())
    }
}

/// The per-run manifest copies of a prefix, and the store's error for every copy it did not return.
pub(crate) struct RunCopies {
    pub(crate) read: Vec<(String, RunManifest)>,
    pub(crate) unread: Vec<(String, anyhow::Error)>,
}

/// Read every run copy in `listing`; one deleted since the listing is neither read nor unread.
pub(crate) fn read_run_copies(dest: &dyn Destination, listing: &[ObjectMeta]) -> RunCopies {
    let mut copies = RunCopies {
        read: Vec::new(),
        unread: Vec::new(),
    };
    for meta in listing.iter().filter(|m| is_copy_key(&m.key)) {
        match read_capped(dest, &meta.key, MANIFEST_MAX_BYTES) {
            Ok(bytes) => {
                if let Ok(m) = serde_json::from_slice::<RunManifest>(&bytes) {
                    copies.read.push((meta.key.clone(), m));
                }
            }
            Err(_) if matches!(dest.head(&meta.key), Ok(None)) => {}
            Err(e) => seeded!(
                "unread-run-copy-ignored",
                (),
                copies.unread.push((meta.key.clone(), e))
            ),
        }
    }
    copies
}

/// Check the parts of `manifest`, of the runs it stands for and of the `due` runs against the prefix listing; a listing or a run copy the store does not return goes to `failures`.
fn reconcile_with_run_copies(
    warehouses: crate::load::target::Warehouses,
    dest: &dyn Destination,
    manifest: &RunManifest,
    manifest_dir: &str,
    due: &[PromisedRun],
    failures: &mut Vec<Failure>,
) -> Option<Reconciliation> {
    let listing = match dest.list_prefix(manifest_dir) {
        Ok(listing) => listing,
        Err(e) => {
            failures.push(Failure::ListPrefixError {
                detail: format!("{e:#}"),
            });
            return None;
        }
    };
    if manifest.export_family.is_empty() && due.is_empty() {
        return Some(reconcile_manifest_against_listing(
            warehouses,
            manifest,
            &listing,
            manifest_dir,
        ));
    }
    let copies = read_run_copies(dest, &listing);
    failures.extend(
        copies
            .unread
            .iter()
            .map(|(key, e)| Failure::ManifestReadError {
                detail: format!("{key}: {e:#}"),
            }),
    );
    let census = ManifestCensus::new(&copies.read);
    let mut target = merge_split_unit_parts(manifest, &census, manifest_dir);
    let unread = |run: &PromisedRun| {
        let copy = join_key(manifest_dir, &run_unique_manifest_name(&run.run_id));
        copies.unread.iter().any(|(key, _)| *key == copy)
    };
    let due: Vec<PromisedRun> = due.iter().filter(|run| !unread(run)).cloned().collect();
    failures.extend(add_due_parts(
        &mut target,
        &census,
        &due,
        &listing,
        manifest_dir,
    ));
    let mut rec = reconcile_manifest_against_listing(warehouses, &target, &listing, manifest_dir);
    let claimed = census.claimed_parts(&manifest.export_family, manifest_dir);
    rec.untracked.retain(|o| !claimed.contains(&o.key));
    Some(rec)
}

/// A working manifest whose `parts` are the UNION of `canonical`'s parts and every `Committed` part declared by a SAME-FAMILY **split unit** under the prefix, deduped by declared path.
fn merge_split_unit_parts(
    canonical: &RunManifest,
    census: &ManifestCensus<'_>,
    manifest_dir: &str,
) -> RunManifest {
    let mut merged = canonical.clone();
    let mut seen: std::collections::BTreeSet<String> =
        merged.parts.iter().map(|p| p.path.clone()).collect();
    for unit in census.standing_split_units(&canonical.export_family) {
        for p in &unit.manifest.parts {
            if p.status == PartStatus::Committed && seen.insert(p.path.clone()) {
                merged.parts.push(p.clone());
            }
        }
    }
    if (merged.parts.is_empty() || canonical.mode == "cdc") && !canonical.export_family.is_empty() {
        for run in census.runs() {
            if run.family() != canonical.export_family {
                continue;
            }
            if run.manifest.status != crate::manifest::ManifestStatus::Success {
                continue;
            }
            let rel = run
                .key
                .strip_prefix(manifest_dir)
                .unwrap_or(run.key)
                .trim_start_matches('/');
            if rel.contains('/') {
                continue;
            }
            for p in &run.manifest.parts {
                if p.status == PartStatus::Committed && seen.insert(p.path.clone()) {
                    merged.parts.push(p.clone());
                }
            }
        }
    }
    merged
}

/// The verdict at `manifest_dir`, every failure's store text masked by the shared redactor.
pub fn verify_at_destination(
    warehouses: crate::load::target::Warehouses,
    dest: &dyn Destination,
    manifest_dir: &str,
    depth: ValidateDepth,
) -> Result<ManifestVerification> {
    verify_with_due(warehouses, dest, manifest_dir, depth, &[])
}

/// The verdict at `manifest_dir` that also answers for every `due` run.
pub(crate) fn verify_with_due(
    warehouses: crate::load::target::Warehouses,
    dest: &dyn Destination,
    manifest_dir: &str,
    depth: ValidateDepth,
    due: &[PromisedRun],
) -> Result<ManifestVerification> {
    let mut verdict = verify_unredacted(warehouses, dest, manifest_dir, depth, due)?;
    for failure in &mut verdict.failures {
        if seeded!("store-error-detail-unmasked", false, true) {
            failure.redact_store_text();
        }
    }
    Ok(verdict)
}

/// The verdict at `manifest_dir` with the destination's error text as the store returned it.
/// The manifest's own record of the run: its self-consistency and the cells it wrote as NULL.
fn check_record_of_run(manifest: &RunManifest, out: &mut ManifestVerification) {
    if let Err(e) = manifest.validate_self_consistency() {
        out.manifest_self_consistent = false;
        out.failures.push(Failure::ManifestSelfInconsistent {
            detail: format!("{e}"),
        });
    }
    if let Some(cells) = &manifest.nulled_cells {
        out.failures.push(Failure::CellsWrittenAsNull {
            detail: crate::pipeline::nulled_dates::zero_date_counts(cells),
        });
    }
}

/// The name a manifest writes `status` by.
fn status_name(status: crate::manifest::ManifestStatus) -> Result<String> {
    let value =
        serde_json::to_value(status).or_code(&crate::error::codes::INTERNAL_RUN_INVARIANT)?;
    Ok(value.as_str().unwrap_or_default().to_string())
}

/// The manifest under `manifest_dir` as bytes and as a record, or the verdict on a prefix that holds none to read.
fn read_manifest(
    dest: &dyn Destination,
    manifest_dir: &str,
    success_key: &str,
) -> std::result::Result<(Vec<u8>, RunManifest), Box<ManifestVerification>> {
    let manifest_key = join_key(manifest_dir, MANIFEST_FILENAME);
    let unread = |detail: String| Box::new(ManifestVerification::unread(detail));
    let bytes = match dest.head(&manifest_key) {
        Ok(None) if seeded!("marker-without-manifest-read-as-legacy", true, false) => {
            return Err(Box::new(ManifestVerification::legacy()));
        }
        Ok(None) => return Err(Box::new(without_manifest(dest, manifest_dir, success_key))),
        Ok(Some(_)) => read_capped(dest, &manifest_key, MANIFEST_MAX_BYTES)
            .map_err(|e| unread(format!("{e:#}")))?,
        Err(e) => return Err(unread(format!("manifest head failed: {e:#}"))),
    };
    let manifest = serde_json::from_slice(&bytes).map_err(|e| {
        Box::new(ManifestVerification {
            manifest_found: true,
            failures: vec![Failure::ManifestSelfInconsistent {
                detail: format!("manifest.json parse failed: {e}"),
            }],
            ..ManifestVerification::empty()
        })
    })?;
    Ok((bytes, manifest))
}

/// The verdict on a prefix with no manifest: a legacy run, unless a `_SUCCESS` stands there alone.
fn without_manifest(
    dest: &dyn Destination,
    manifest_dir: &str,
    success_key: &str,
) -> ManifestVerification {
    let mut v = ManifestVerification::legacy();
    let orphan_marker = match dest.head(success_key) {
        Ok(None) => None,
        Ok(Some(_)) => Some(Failure::ManifestMissingUnderMarker {
            prefix: manifest_dir.to_string(),
        }),
        Err(e) => Some(Failure::SuccessMarkerReadError {
            detail: format!("_SUCCESS head failed: {e:#}"),
        }),
    };
    if let Some(failure) = orphan_marker {
        v.legacy_run = false;
        v.failures.push(failure);
        v.recompute_passed();
    }
    v
}

/// Count one reconciled part as verified, or as failed with its reason.
fn count_part(
    check: &crate::pipeline::manifest_reconcile::PartCheck,
    out: &mut ManifestVerification,
) {
    let (part_id, path) = (check.part_id, check.path.clone());
    let failure = match &check.presence {
        PartPresence::Present { md5_verified } => {
            out.parts_verified += 1;
            if *md5_verified {
                out.parts_md5_verified += 1;
            }
            return;
        }
        PartPresence::SizeMismatch { expected, actual } => Failure::PartSizeMismatch {
            part_id,
            path,
            expected: *expected,
            actual: *actual,
        },
        PartPresence::Missing => Failure::PartMissing { part_id, path },
        PartPresence::ChecksumMismatch { expected, actual } => Failure::PartChecksumMismatch {
            part_id,
            path,
            expected: expected.clone(),
            actual: actual.clone(),
        },
    };
    out.parts_failed += 1;
    out.failures.push(failure);
}

/// What the `_SUCCESS` marker says about the manifest beside it.
enum Marker {
    Absent,
    Consistent,
    Refused(Failure),
    /// Nothing more is judged at this prefix.
    Unreadable(Failure),
}

/// Judge the `_SUCCESS` marker at `success_key` against the manifest's own bytes.
fn judge_marker(dest: &dyn Destination, success_key: &str, manifest_bytes: &[u8]) -> Marker {
    match dest.head(success_key) {
        Err(e) => {
            return Marker::Unreadable(Failure::SuccessMarkerReadError {
                detail: format!("_SUCCESS head failed: {e:#}"),
            });
        }
        Ok(None) => return Marker::Absent,
        Ok(Some(head)) if head.size_bytes > SUCCESS_MARKER_MAX_BYTES => {
            return Marker::Unreadable(Failure::SuccessMarkerMalformed {
                body_preview: format!(
                    "(oversized: {} bytes exceeds the {SUCCESS_MARKER_MAX_BYTES}-byte _SUCCESS cap; not read)",
                    head.size_bytes
                ),
            });
        }
        Ok(Some(_)) => {}
    }
    let body = match dest.read(success_key) {
        Ok(body) => body,
        Err(e) => {
            return Marker::Refused(Failure::SuccessMarkerReadError {
                detail: format!("{e:#}"),
            });
        }
    };
    let Ok(body_str) = std::str::from_utf8(&body) else {
        return Marker::Unreadable(Failure::SuccessMarkerMalformed {
            body_preview: format!("(non-utf8, {} bytes)", body.len()),
        });
    };
    let Some(marker_fp) = parse_success_marker(body_str) else {
        return Marker::Refused(Failure::SuccessMarkerMalformed {
            body_preview: preview(body_str),
        });
    };
    let manifest_fp = success_marker_body(manifest_bytes);
    let manifest_fp = manifest_fp.trim_end_matches('\n');
    if marker_fp == manifest_fp {
        return Marker::Consistent;
    }
    Marker::Refused(Failure::SuccessMarkerStale {
        marker_fingerprint: marker_fp.to_string(),
        manifest_fingerprint: manifest_fp.to_string(),
    })
}

/// Run the manifest-aware verification at `manifest_dir` (the destination- relative directory containing `manifest.json` and `_SUCCESS`).
fn verify_unredacted(
    warehouses: crate::load::target::Warehouses,
    dest: &dyn Destination,
    manifest_dir: &str,
    depth: ValidateDepth,
    due: &[PromisedRun],
) -> Result<ManifestVerification> {
    let success_key = join_key(manifest_dir, SUCCESS_FILENAME);
    let (manifest_bytes, manifest) = match read_manifest(dest, manifest_dir, &success_key) {
        Ok(read) => read,
        Err(mut verdict) => {
            verdict.depth_level = depth.label().to_string();
            return Ok(*verdict);
        }
    };

    let mut out = ManifestVerification {
        manifest_found: true,
        manifest_self_consistent: true,
        passed: true,
        depth_level: depth.label().to_string(),
        ..ManifestVerification::empty()
    };

    check_record_of_run(&manifest, &mut out);
    if manifest.status != crate::manifest::ManifestStatus::Success {
        let status = status_name(manifest.status)?;
        out.failures.push(Failure::RunNotSuccessful { status });
    }

    let reconciliation = if depth.runs_part_reconcile() {
        reconcile_with_run_copies(
            warehouses,
            dest,
            &manifest,
            manifest_dir,
            due,
            &mut out.failures,
        )
    } else {
        None
    };
    for check in reconciliation.iter().flat_map(|rec| &rec.per_part) {
        count_part(check, &mut out);
    }

    match judge_marker(dest, &success_key, &manifest_bytes) {
        Marker::Absent => {}
        Marker::Consistent => out.success_marker_consistent = true,
        Marker::Refused(failure) => out.failures.push(failure),
        Marker::Unreadable(failure) => {
            out.failures.push(failure);
            out.recompute_passed();
            return Ok(out);
        }
    }

    for obj in reconciliation.into_iter().flat_map(|rec| rec.untracked) {
        out.failures.push(Failure::UntrackedObject {
            key: obj.key,
            size_bytes: obj.size_bytes,
        });
    }

    out.recompute_passed();
    Ok(out)
}

/// Truncate `s` to a small printable preview for error messages.
fn preview(s: &str) -> String {
    let trimmed: String = s.chars().take(40).collect();
    if s.chars().count() > 40 {
        format!("{trimmed}…")
    } else {
        trimmed
    }
}

#[cfg(test)]
mod tests {
    use crate::config::{DestinationConfig, DestinationType};
    use crate::destination::Destination;
    use crate::destination::local::LocalDestination;
    use crate::error::Result;
    use crate::manifest::census::ManifestCensus;
    use crate::manifest::{
        MANIFEST_FILENAME, MANIFEST_VERSION, ManifestDestination, ManifestPart, ManifestSource,
        ManifestStatus, PartStatus, RunManifest, SUCCESS_FILENAME, success_marker_body,
    };
    use crate::pipeline::test_warehouse::TEST_WAREHOUSES;
    use crate::pipeline::validate_manifest::{
        Failure, ManifestVerification, SUCCESS_MARKER_MAX_BYTES, ValidateDepth,
        merge_split_unit_parts, preview, read_capped, read_run_copies,
        refuse_unmeetable_content_verify, verify_at_destination, verify_with_due,
    };
    use crate::state::PromisedRun;
    use std::path::Path;

    /// Only no manifest, a legacy label and no failure together make the bare absent-manifest verdict.
    /// `content` is refused exactly where the listing carries no part MD5, by code and with both remedies.
    #[test]
    fn content_verify_is_refused_on_local_and_s3_only() {
        use crate::config::VerifyMode;
        use DestinationType::{Azure, Gcs, Local, S3, Stdout};
        for verify in [VerifyMode::Size, VerifyMode::Content] {
            for kind in [Local, S3, Gcs, Azure, Stdout] {
                let said = refuse_unmeetable_content_verify("orders", verify, kind, "do X.");
                let refused = verify == VerifyMode::Content && matches!(kind, Local | S3);
                assert_eq!(said.is_err(), refused, "{verify:?} on {}", kind.label());
                if let Err(e) = said {
                    let text = format!("{e:#}");
                    assert_eq!(
                        crate::error::code_of(&e).map(|c| c.id),
                        Some("RIVET_CONFIG_VERIFY_CONTENT_UNAVAILABLE")
                    );
                    assert!(
                        text.contains(&format!(
                            "export 'orders': `verify: content` can never be met on a `{}` destination, whose listing carries no part MD5",
                            kind.label()
                        )) && text.contains("Remedy: do X."),
                        "{text}"
                    );
                }
            }
        }
    }

    #[test]
    fn only_no_manifest_a_legacy_label_and_no_failure_is_bare_legacy() {
        assert!(ManifestVerification::legacy().is_bare_legacy());
        let not_legacy = ManifestVerification {
            legacy_run: false,
            ..ManifestVerification::legacy()
        };
        assert!(!not_legacy.is_bare_legacy());
        let found = ManifestVerification {
            manifest_found: true,
            ..ManifestVerification::legacy()
        };
        assert!(!found.is_bare_legacy());
        let failed = ManifestVerification {
            failures: vec![Failure::ManifestReadError {
                detail: "denied".into(),
            }],
            ..ManifestVerification::legacy()
        };
        assert!(!failed.is_bare_legacy());
    }

    fn local_dest(base: &Path) -> LocalDestination {
        LocalDestination::new(&DestinationConfig {
            destination_type: DestinationType::Local,
            path: Some(base.to_string_lossy().into_owned()),
            ..Default::default()
        })
        .unwrap()
    }

    fn part(part_id: u32, rows: i64, size: u64, fp: &str) -> ManifestPart {
        ManifestPart {
            part_id,
            path: format!("part-{part_id:06}.parquet"),
            rows,
            size_bytes: size,
            content_fingerprint: fp.into(),
            content_md5: String::new(),
            status: PartStatus::Committed,
        }
    }

    fn build_manifest(parts: Vec<ManifestPart>, status: ManifestStatus) -> RunManifest {
        let row_count: i64 = parts
            .iter()
            .filter(|p| p.status == PartStatus::Committed)
            .map(|p| p.rows)
            .sum();
        let part_count = u32::try_from(
            parts
                .iter()
                .filter(|p| p.status == PartStatus::Committed)
                .count(),
        )
        .unwrap();
        RunManifest {
            split_window: None,
            checksum_render: None,
            row_hash: None,
            mode: "batch".to_string(),
            manifest_version: MANIFEST_VERSION,
            run_id: "r".into(),
            export_name: "public.orders".into(),
            export_family: String::new(),
            started_at: "2026-05-21T12:00:00Z".into(),
            finished_at: "2026-05-21T12:01:00Z".into(),
            status,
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
            row_count,
            part_count,
            parts,
            column_checksums: None,
            checksum_key_column: None,
            nulled_cells: None,
            filled_columns: None,
            renamed_columns: None,
        }
    }

    /// Lay out a clean dataset with manifest + _SUCCESS at the root.
    fn write_dataset(dir: &Path, m: &RunManifest, parts_with_bytes: &[(&str, &[u8])]) {
        for (name, bytes) in parts_with_bytes {
            std::fs::write(dir.join(name), bytes).unwrap();
        }
        let body = serde_json::to_vec_pretty(m).unwrap();
        std::fs::write(dir.join(MANIFEST_FILENAME), &body).unwrap();
        if matches!(m.status, ManifestStatus::Success) {
            std::fs::write(dir.join(SUCCESS_FILENAME), success_marker_body(&body)).unwrap();
        }
    }

    fn split_win() -> crate::manifest::SplitWindow {
        crate::manifest::SplitWindow {
            key_column: "id".into(),
            lo: None,
            hi: Some("1000".into()),
        }
    }

    /// A sibling copy keyed the way the prefix listing hands it to the census.
    fn sib_keyed(m: RunManifest) -> (String, RunManifest) {
        (crate::manifest::run_unique_manifest_name(&m.export_name), m)
    }

    /// merge_split_unit_parts folds every SAME-FAMILY SPLIT-UNIT sibling's committed parts into the reconcile target, and EXCLUDES both a FOREIGN family's parts and a SAME-FAMILY non-split (plain, superseded) copy's parts.
    #[test]
    fn a_zero_part_canonical_folds_its_family_and_nothing_else() {
        let unit = |name: &str, path: &str, fam: &str, st: PartStatus| {
            let mut m = build_manifest(vec![part(0, 10, 100, "fp")], ManifestStatus::Success);
            m.export_family = fam.into();
            m.export_name = name.into();
            m.parts[0].path = path.into();
            m.parts[0].status = st;
            sib_keyed(m)
        };
        let mut canonical = build_manifest(vec![], ManifestStatus::Success);
        canonical.export_family = "daily".into();
        canonical.export_name = "daily".into();

        let siblings = vec![
            unit("daily", "mine_ok.parquet", "daily", PartStatus::Committed),
            unit(
                "daily",
                "mine_pending.parquet",
                "daily",
                PartStatus::Quarantined,
            ),
            unit("other", "foreign.parquet", "other", PartStatus::Committed),
        ];
        let merged = merge_split_unit_parts(&canonical, &ManifestCensus::new(&siblings), "");
        let paths: std::collections::BTreeSet<&str> =
            merged.parts.iter().map(|p| p.path.as_str()).collect();
        assert_eq!(
            paths,
            ["mine_ok.parquet"].into_iter().collect(),
            "only the same-family COMMITTED part. A foreign one means the family \
             check inverted; a quarantined one means the status test did; nothing at \
             all means the zero-parts fold never ran: {paths:?}"
        );

        let mut familyless = canonical.clone();
        familyless.export_family = String::new();
        assert!(
            merge_split_unit_parts(&familyless, &ManifestCensus::new(&siblings), "")
                .parts
                .is_empty(),
            "a family-less canonical folds nothing — dropping the `!` here would \
             invert exactly that"
        );
    }

    #[test]
    fn merge_split_unit_parts_folds_split_siblings_only() {
        let unit = |name: &str, path: &str, fam: &str, split: bool| {
            let mut m = build_manifest(vec![part(0, 10, 100, "fp")], ManifestStatus::Success);
            m.export_family = fam.into();
            m.export_name = name.into();
            m.parts[0].path = path.into();
            m.split_window = if split { Some(split_win()) } else { None };
            sib_keyed(m)
        };
        let canonical = unit("daily#3", "daily#3_p.parquet", "daily", true).1;
        let siblings = vec![
            unit("daily#0", "daily#0_p.parquet", "daily", true),
            unit("daily#1", "daily#1_p.parquet", "daily", true),
            unit("daily#3", "daily#3_p.parquet", "daily", true),
            unit("daily", "daily_old.parquet", "daily", false),
            unit("other#0", "other_p.parquet", "other", true),
        ];
        let merged = merge_split_unit_parts(&canonical, &ManifestCensus::new(&siblings), "");
        let paths: std::collections::BTreeSet<&str> =
            merged.parts.iter().map(|p| p.path.as_str()).collect();
        assert_eq!(
            paths,
            [
                "daily#0_p.parquet",
                "daily#1_p.parquet",
                "daily#3_p.parquet"
            ]
            .into_iter()
            .collect(),
            "fold same-family SPLIT units only — never a foreign family, never a same-family \
             plain/superseded copy: {paths:?}"
        );
        assert_eq!(
            merged
                .parts
                .iter()
                .filter(|p| p.path == "daily#3_p.parquet")
                .count(),
            1,
            "the canonical's own sibling copy must not double its part"
        );
    }

    /// A non-committed (quarantined) split-unit sibling part is NOT merged.
    #[test]
    fn merge_split_unit_parts_skips_non_committed_siblings() {
        let mut canonical = build_manifest(vec![part(0, 10, 100, "fp")], ManifestStatus::Success);
        canonical.export_family = "daily".into();
        canonical.export_name = "daily#0".into();
        canonical.parts[0].path = "daily#0_p.parquet".into();
        canonical.split_window = Some(split_win());

        let mut sib = build_manifest(vec![part(0, 10, 100, "fp")], ManifestStatus::Success);
        sib.export_family = "daily".into();
        sib.export_name = "daily#1".into();
        sib.parts[0].path = "daily#1_q.parquet".into();
        sib.parts[0].status = PartStatus::Quarantined;
        sib.split_window = Some(split_win());

        let siblings = vec![sib_keyed(sib)];
        let merged = merge_split_unit_parts(&canonical, &ManifestCensus::new(&siblings), "");
        let paths: Vec<&str> = merged.parts.iter().map(|p| p.path.as_str()).collect();
        assert_eq!(
            paths,
            vec!["daily#0_p.parquet"],
            "a quarantined split-unit part must not be folded into the reconcile target"
        );
    }

    /// End-to-end: a `--pool --split` prefix where a NON-last unit's part is missing must FAIL validation.
    #[test]
    fn verify_over_a_split_prefix_catches_a_missing_non_last_unit_part() {
        use crate::manifest::run_unique_manifest_name;
        let dir = tempfile::tempdir().unwrap();

        let mut u0 = build_manifest(
            vec![part(0, 10, 4, "xxh3:0000000000000000")],
            ManifestStatus::Success,
        );
        u0.export_family = "orders".into();
        u0.export_name = "orders#0".into();
        u0.run_id = "r0".into();
        u0.parts[0].path = "orders#0-part.parquet".into();
        u0.split_window = Some(crate::manifest::SplitWindow {
            key_column: "id".into(),
            lo: None,
            hi: Some("1000".into()),
        });

        let mut u1 = build_manifest(
            vec![part(1, 20, 5, "xxh3:1111111111111111")],
            ManifestStatus::Success,
        );
        u1.export_family = "orders".into();
        u1.export_name = "orders#1".into();
        u1.run_id = "r1".into();
        u1.parts[0].path = "orders#1-part.parquet".into();
        u1.split_window = Some(crate::manifest::SplitWindow {
            key_column: "id".into(),
            lo: Some("1000".into()),
            hi: None,
        });

        std::fs::write(
            dir.path().join(run_unique_manifest_name("r0")),
            serde_json::to_vec(&u0).unwrap(),
        )
        .unwrap();
        let u1_body = serde_json::to_vec(&u1).unwrap();
        std::fs::write(dir.path().join(run_unique_manifest_name("r1")), &u1_body).unwrap();
        std::fs::write(dir.path().join(MANIFEST_FILENAME), &u1_body).unwrap();
        std::fs::write(
            dir.path().join(SUCCESS_FILENAME),
            success_marker_body(&u1_body),
        )
        .unwrap();
        std::fs::write(dir.path().join("orders#1-part.parquet"), b"BBBBB").unwrap();

        let dest = local_dest(dir.path());
        let v = verify_at_destination(TEST_WAREHOUSES, &dest, "", ValidateDepth::Full).unwrap();
        assert!(
            !v.passed,
            "a missing part of a NON-last split unit must fail validation, not pass silently"
        );
        assert!(
            v.failures
                .iter()
                .any(|f| matches!(f, Failure::PartMissing { .. })),
            "expected a PartMissing for the dropped orders#0 part; got {:?}",
            v.failures
        );
    }

    #[test]
    fn happy_path_verifies_all_parts_and_success_marker() {
        let dir = tempfile::tempdir().unwrap();
        let m = build_manifest(
            vec![
                part(1, 10, 4, "xxh3:1111111111111111"),
                part(2, 20, 5, "xxh3:2222222222222222"),
            ],
            ManifestStatus::Success,
        );
        write_dataset(
            dir.path(),
            &m,
            &[
                ("part-000001.parquet", b"AAAA"),
                ("part-000002.parquet", b"BBBBB"),
            ],
        );
        let dest = local_dest(dir.path());

        let v = verify_at_destination(TEST_WAREHOUSES, &dest, "", ValidateDepth::Full).unwrap();
        assert!(v.manifest_found);
        assert!(!v.legacy_run);
        assert_eq!(v.parts_verified, 2);
        assert_eq!(v.parts_failed, 0);
        assert!(v.success_marker_consistent);
        assert!(v.manifest_self_consistent);
        assert!(v.passed);
        assert!(v.failures.is_empty());
    }

    /// A marker with no manifest is a prefix that lost its manifest.
    #[test]
    fn a_success_marker_without_a_manifest_is_not_a_legacy_run() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("_SUCCESS"), b"{}").unwrap();
        std::fs::write(dir.path().join("part-0.parquet"), b"rows").unwrap();
        let dest = local_dest(dir.path());
        let v = verify_at_destination(TEST_WAREHOUSES, &dest, "", ValidateDepth::Full).unwrap();
        assert!(!v.legacy_run && !v.passed && !v.manifest_found);
        assert_eq!(
            v.failures,
            [Failure::ManifestMissingUnderMarker {
                prefix: String::new()
            }]
        );
        assert!(v.has_verified_wrong_failure(), "exit class: integrity");
        let mut pinned = v.clone();
        pinned.require_manifest_present("p/");
        assert_eq!(pinned.failures, v.failures, "one failure, not two");

        std::fs::remove_file(dir.path().join("_SUCCESS")).unwrap();
        let v = verify_at_destination(TEST_WAREHOUSES, &dest, "", ValidateDepth::Full).unwrap();
        assert!(v.legacy_run && v.failures.is_empty());
    }

    #[test]
    fn no_manifest_returns_legacy_run_label() {
        let dir = tempfile::tempdir().unwrap();
        let dest = local_dest(dir.path());
        let v = verify_at_destination(TEST_WAREHOUSES, &dest, "", ValidateDepth::Full).unwrap();
        assert!(!v.manifest_found);
        assert!(v.legacy_run);
        assert_eq!(v.parts_verified, 0);
        assert!(!v.passed);
        assert!(v.failures.is_empty(), "no failures, just a legacy label");
    }

    #[test]
    fn missing_part_is_flagged_with_part_id_and_path() {
        let dir = tempfile::tempdir().unwrap();
        let m = build_manifest(
            vec![
                part(1, 10, 4, "xxh3:1111111111111111"),
                part(2, 20, 5, "xxh3:2222222222222222"),
            ],
            ManifestStatus::Success,
        );
        write_dataset(dir.path(), &m, &[("part-000001.parquet", b"AAAA")]);
        let dest = local_dest(dir.path());

        let v = verify_at_destination(TEST_WAREHOUSES, &dest, "", ValidateDepth::Full).unwrap();
        assert_eq!(v.parts_verified, 1);
        assert_eq!(v.parts_failed, 1);
        assert!(!v.passed);
        assert!(
            v.failures
                .iter()
                .any(|f| matches!(f, Failure::PartMissing { part_id: 2, .. }))
        );
    }

    #[test]
    fn part_size_mismatch_is_flagged_with_expected_and_actual() {
        let dir = tempfile::tempdir().unwrap();
        let m = build_manifest(
            vec![part(1, 10, 4, "xxh3:1111111111111111")],
            ManifestStatus::Success,
        );
        write_dataset(dir.path(), &m, &[("part-000001.parquet", b"OOPSIE")]);
        let dest = local_dest(dir.path());

        let v = verify_at_destination(TEST_WAREHOUSES, &dest, "", ValidateDepth::Full).unwrap();
        assert!(!v.passed);
        let mismatch = v
            .failures
            .iter()
            .find_map(|f| {
                let matched = f;
                if let Failure::PartSizeMismatch {
                    part_id,
                    expected,
                    actual,
                    ..
                } = matched
                {
                    Some((*part_id, *expected, *actual))
                } else {
                    None
                }
            })
            .expect("must surface the size mismatch");
        assert_eq!(mismatch, (1, 4, 6));
    }

    #[test]
    fn stale_success_marker_is_flagged_as_inconsistent() {
        let dir = tempfile::tempdir().unwrap();
        let m = build_manifest(
            vec![part(1, 10, 4, "xxh3:1111111111111111")],
            ManifestStatus::Success,
        );
        write_dataset(dir.path(), &m, &[("part-000001.parquet", b"AAAA")]);
        std::fs::write(
            dir.path().join(SUCCESS_FILENAME),
            success_marker_body(b"different manifest body"),
        )
        .unwrap();
        let dest = local_dest(dir.path());

        let v = verify_at_destination(TEST_WAREHOUSES, &dest, "", ValidateDepth::Full).unwrap();
        assert!(!v.success_marker_consistent);
        assert!(!v.passed);
        assert!(
            v.failures
                .iter()
                .any(|f| matches!(f, Failure::SuccessMarkerStale { .. }))
        );
    }

    #[test]
    fn malformed_success_marker_body_is_flagged() {
        let dir = tempfile::tempdir().unwrap();
        let m = build_manifest(
            vec![part(1, 10, 4, "xxh3:1111111111111111")],
            ManifestStatus::Success,
        );
        write_dataset(dir.path(), &m, &[("part-000001.parquet", b"AAAA")]);
        std::fs::write(dir.path().join(SUCCESS_FILENAME), b"not even xxh3 shaped").unwrap();
        let dest = local_dest(dir.path());

        let v = verify_at_destination(TEST_WAREHOUSES, &dest, "", ValidateDepth::Full).unwrap();
        assert!(!v.passed);
        assert!(
            v.failures
                .iter()
                .any(|f| matches!(f, Failure::SuccessMarkerMalformed { .. }))
        );
    }

    #[test]
    fn absent_success_marker_does_not_fail_validation_alone() {
        let dir = tempfile::tempdir().unwrap();
        let m = build_manifest(
            vec![part(1, 10, 4, "xxh3:1111111111111111")],
            ManifestStatus::Success,
        );
        write_dataset(dir.path(), &m, &[("part-000001.parquet", b"AAAA")]);
        std::fs::remove_file(dir.path().join(SUCCESS_FILENAME)).unwrap();
        let dest = local_dest(dir.path());

        let v = verify_at_destination(TEST_WAREHOUSES, &dest, "", ValidateDepth::Full).unwrap();
        assert!(v.manifest_found);
        assert!(
            !v.success_marker_consistent,
            "no marker => false (no signal)"
        );
        assert!(v.passed);
        assert!(v.failures.is_empty());
    }

    #[test]
    fn a_manifest_whose_last_run_failed_does_not_pass_validation() {
        let dir = tempfile::tempdir().unwrap();
        let m = build_manifest(vec![], ManifestStatus::Failed);
        write_dataset(dir.path(), &m, &[]);
        assert!(!dir.path().join(SUCCESS_FILENAME).exists());
        let dest = local_dest(dir.path());

        let v = verify_at_destination(TEST_WAREHOUSES, &dest, "", ValidateDepth::Full).unwrap();
        assert!(
            !v.passed,
            "a failed run's manifest must not validate as PASSED"
        );
        assert_eq!(
            v.failures,
            vec![Failure::RunNotSuccessful {
                status: "failed".into()
            }]
        );
        assert_eq!(
            v.failures[0].to_string(),
            "the manifest records its last run as failed, not success: this prefix \
             does not hold a completed export. Re-run the export."
        );
    }

    #[test]
    fn self_inconsistent_manifest_is_flagged_but_part_check_still_runs() {
        let dir = tempfile::tempdir().unwrap();
        let mut m = build_manifest(
            vec![part(1, 10, 4, "xxh3:1111111111111111")],
            ManifestStatus::Success,
        );
        m.row_count = 9999;

        let body = serde_json::to_vec_pretty(&m).unwrap();
        std::fs::write(dir.path().join("part-000001.parquet"), b"AAAA").unwrap();
        std::fs::write(dir.path().join(MANIFEST_FILENAME), &body).unwrap();
        std::fs::write(
            dir.path().join(SUCCESS_FILENAME),
            success_marker_body(&body),
        )
        .unwrap();
        let dest = local_dest(dir.path());

        let v = verify_at_destination(TEST_WAREHOUSES, &dest, "", ValidateDepth::Full).unwrap();
        assert!(v.manifest_found);
        assert!(!v.manifest_self_consistent);
        assert!(!v.passed);
        assert_eq!(v.parts_verified, 1);
        assert!(
            v.failures
                .iter()
                .any(|f| matches!(f, Failure::ManifestSelfInconsistent { .. }))
        );
    }

    /// A `manifest.json` that is not valid JSON at all.
    #[test]
    fn an_unparseable_manifest_is_found_and_carries_a_reason() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("part-000001.parquet"), b"AAAA").unwrap();
        std::fs::write(dir.path().join(MANIFEST_FILENAME), b"{ this is not json").unwrap();
        let dest = local_dest(dir.path());

        let v = verify_at_destination(TEST_WAREHOUSES, &dest, "", ValidateDepth::Full).unwrap();

        assert!(
            v.manifest_found,
            "an unreadable manifest.json is still a manifest that EXISTS — \
             reporting it absent sends the operator to the legacy-run path \
             instead of at the corruption: {v:?}"
        );
        assert!(
            !v.legacy_run,
            "a corrupt manifest is not a legacy run: {v:?}"
        );
        assert!(
            v.failures
                .iter()
                .any(|f| matches!(f, Failure::ManifestSelfInconsistent { .. })),
            "a parse failure must be RECORDED as a failure — a red verdict with \
             an empty `failures` gives the operator no reason at all: {v:?}"
        );
        assert!(
            !v.passed,
            "a destination whose manifest cannot be parsed has not passed: {v:?}"
        );

        let detail = v
            .failures
            .iter()
            .find_map(|f| {
                let matched = f;
                if let Failure::ManifestSelfInconsistent { detail } = matched {
                    Some(detail.clone())
                } else {
                    None
                }
            })
            .expect("asserted present above");
        assert!(
            detail.contains("manifest.json"),
            "the reason must name the file it is about: {detail}"
        );
    }

    #[test]
    fn verify_counters_track_present_and_failed_parts() {
        let dir = tempfile::tempdir().unwrap();
        let m = build_manifest(
            vec![
                part(1, 10, 4, "xxh3:1111111111111111"),
                part(2, 10, 4, "xxh3:2222222222222222"),
            ],
            ManifestStatus::Success,
        );
        write_dataset(dir.path(), &m, &[("part-000001.parquet", b"AAAA")]);
        let dest = local_dest(dir.path());

        let v = verify_at_destination(TEST_WAREHOUSES, &dest, "", ValidateDepth::Full).unwrap();
        assert!(v.manifest_found, "manifest is at the prefix");
        assert_eq!(v.parts_verified, 1, "part 1 is present at its size");
        assert_eq!(v.parts_failed, 1, "part 2 is missing");
        assert!(
            v.failures
                .iter()
                .any(|f| matches!(f, Failure::PartMissing { part_id: 2, .. })),
            "the missing part is named in failures: {:?}",
            v.failures
        );
        assert!(!v.passed, "a missing part must fail the verdict");
    }

    #[test]
    fn read_capped_boundary_is_exact() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("at-cap.bin"), vec![0u8; 8]).unwrap();
        std::fs::write(dir.path().join("over-cap.bin"), vec![0u8; 9]).unwrap();
        let dest = local_dest(dir.path());
        assert_eq!(
            read_capped(&dest, "at-cap.bin", 8)
                .expect("exactly at cap loads")
                .len(),
            8
        );
        let err = read_capped(&dest, "over-cap.bin", 8).expect_err("over cap refuses");
        assert!(
            err.to_string().contains("read cap"),
            "actionable message: {err:#}"
        );
        crate::error::assert_coded(&err, "RIVET_DEST_CONTROL_ARTIFACT_INVALID", 5);
        let err = read_capped(&dest, "absent.bin", 8).expect_err("an absent object errors");
        crate::error::assert_coded(&err, "RIVET_DEST_OBJECT_NOT_FOUND", 2);
    }

    #[test]
    fn preview_truncates_only_past_forty_chars() {
        let s39: String = "x".repeat(39);
        let s40: String = "x".repeat(40);
        let s41: String = "x".repeat(41);
        assert_eq!(preview(&s39), s39, "under the limit: unchanged");
        assert_eq!(
            preview(&s40),
            s40,
            "exactly at the limit: unchanged (`>` not `>=`)"
        );
        assert_eq!(
            preview(&s41),
            format!("{s40}\u{2026}"),
            "past the limit: 40 chars + ellipsis"
        );
    }

    #[test]
    fn untracked_object_under_prefix_is_flagged() {
        let dir = tempfile::tempdir().unwrap();
        let m = build_manifest(
            vec![part(1, 10, 4, "xxh3:1111111111111111")],
            ManifestStatus::Success,
        );
        write_dataset(dir.path(), &m, &[("part-000001.parquet", b"AAAA")]);
        std::fs::write(dir.path().join("rogue.parquet"), b"XX").unwrap();
        let dest = local_dest(dir.path());

        let v = verify_at_destination(TEST_WAREHOUSES, &dest, "", ValidateDepth::Full).unwrap();
        assert!(
            v.failures.iter().any(
                |f| matches!(f, Failure::UntrackedObject { key, .. } if key == "rogue.parquet")
            )
        );
        assert!(v.passed);
    }

    #[test]
    fn quarantine_prefix_objects_are_silently_ignored() {
        let dir = tempfile::tempdir().unwrap();
        let m = build_manifest(
            vec![part(1, 10, 4, "xxh3:1111111111111111")],
            ManifestStatus::Success,
        );
        write_dataset(dir.path(), &m, &[("part-000001.parquet", b"AAAA")]);
        std::fs::create_dir_all(dir.path().join(crate::manifest::QUARANTINE_PREFIX)).unwrap();
        std::fs::write(
            dir.path()
                .join(crate::manifest::QUARANTINE_PREFIX)
                .join("old.parquet"),
            b"OO",
        )
        .unwrap();
        let dest = local_dest(dir.path());

        let v = verify_at_destination(TEST_WAREHOUSES, &dest, "", ValidateDepth::Full).unwrap();
        assert!(v.passed);
        assert!(
            !v.failures
                .iter()
                .any(|f| matches!(f, Failure::UntrackedObject { .. })),
            "quarantine_prefix is the legitimate home for these — must not flag"
        );
    }

    #[test]
    fn doctor_probe_is_not_flagged_as_untracked() {
        let dir = tempfile::tempdir().unwrap();
        let m = build_manifest(
            vec![part(1, 10, 4, "xxh3:1111111111111111")],
            ManifestStatus::Success,
        );
        write_dataset(dir.path(), &m, &[("part-000001.parquet", b"AAAA")]);
        std::fs::write(
            dir.path().join(crate::manifest::DOCTOR_PROBE_FILENAME),
            b"ok",
        )
        .unwrap();
        let dest = local_dest(dir.path());

        let v = verify_at_destination(TEST_WAREHOUSES, &dest, "", ValidateDepth::Full).unwrap();
        assert!(
            !v.has_failures(),
            "doctor probe must not surface as a failure: {:?}",
            v.failures
        );
        assert!(v.passed);
    }

    #[test]
    fn verifies_in_subdirectory_when_manifest_dir_is_non_empty() {
        let outer = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(outer.path().join("sub/run")).unwrap();
        let m = build_manifest(
            vec![part(1, 10, 4, "xxh3:1111111111111111")],
            ManifestStatus::Success,
        );
        let body = serde_json::to_vec_pretty(&m).unwrap();
        std::fs::write(outer.path().join("sub/run/part-000001.parquet"), b"AAAA").unwrap();
        std::fs::write(outer.path().join("sub/run").join(MANIFEST_FILENAME), &body).unwrap();
        std::fs::write(
            outer.path().join("sub/run").join(SUCCESS_FILENAME),
            success_marker_body(&body),
        )
        .unwrap();
        let dest = local_dest(outer.path());

        let v =
            verify_at_destination(TEST_WAREHOUSES, &dest, "sub/run", ValidateDepth::Full).unwrap();
        assert!(v.passed);
        assert_eq!(v.parts_verified, 1);

        let v2 =
            verify_at_destination(TEST_WAREHOUSES, &dest, "sub/run/", ValidateDepth::Full).unwrap();
        assert!(v2.passed);
    }

    /// Wraps a real `LocalDestination` but fails every `list_prefix`.
    struct ListFails(LocalDestination);
    impl crate::destination::Destination for ListFails {
        fn write(&self, p: &Path, k: &str) -> Result<crate::destination::WriteOutcome> {
            self.0.write(p, k)
        }
        fn capabilities(&self) -> crate::destination::DestinationCapabilities {
            self.0.capabilities()
        }
        fn head(&self, k: &str) -> Result<Option<crate::destination::ObjectMeta>> {
            self.0.head(k)
        }
        fn read(&self, k: &str) -> Result<Vec<u8>> {
            self.0.read(k)
        }
        fn list_prefix(&self, _: &str) -> Result<Vec<crate::destination::ObjectMeta>> {
            test_bail!("listing unavailable")
        }

        fn remove(&self, key: &str) -> Result<()> {
            let _ = key;
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "remove is not supported by this destination backend"
            )
        }

        fn r#move(&self, from: &str, to: &str) -> Result<()> {
            let _ = (from, to);
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "move is not supported by this destination backend"
            )
        }

        fn abort_unfinished_uploads(&self, _owned: &dyn Fn(&str) -> bool) -> Result<usize> {
            Ok(0)
        }
    }

    #[test]
    fn list_failure_cannot_certify_parts_and_fails_the_audit() {
        let dir = tempfile::tempdir().unwrap();
        let m = build_manifest(vec![part(0, 3, 3, "xxh3:0")], ManifestStatus::Success);
        write_dataset(dir.path(), &m, &[("part-000000.parquet", b"abc")]);
        let dest = ListFails(local_dest(dir.path()));

        let v = verify_at_destination(TEST_WAREHOUSES, &dest, "", ValidateDepth::Full).unwrap();
        assert!(v.manifest_found);
        assert!(v.manifest_self_consistent);
        assert!(
            !v.passed,
            "an audit that cannot list the prefix must not pass"
        );
        assert_eq!(v.parts_verified, 0);
        assert!(
            v.failures
                .iter()
                .any(|f| matches!(f, Failure::ListPrefixError { .. })),
            "expected a ListPrefixError, got: {:?}",
            v.failures
        );
    }

    /// Wraps a real `LocalDestination` but fails reading `manifest.json` (head still sees it).
    struct ManifestReadFails(LocalDestination, &'static str);
    impl crate::destination::Destination for ManifestReadFails {
        fn write(&self, p: &Path, k: &str) -> Result<crate::destination::WriteOutcome> {
            self.0.write(p, k)
        }
        fn capabilities(&self) -> crate::destination::DestinationCapabilities {
            self.0.capabilities()
        }
        fn head(&self, k: &str) -> Result<Option<crate::destination::ObjectMeta>> {
            self.0.head(k)
        }
        fn read(&self, k: &str) -> Result<Vec<u8>> {
            if k.contains(self.1) {
                test_bail!("permission denied (simulated)")
            }
            self.0.read(k)
        }
        fn list_prefix(&self, p: &str) -> Result<Vec<crate::destination::ObjectMeta>> {
            self.0.list_prefix(p)
        }

        fn remove(&self, key: &str) -> Result<()> {
            let _ = key;
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "remove is not supported by this destination backend"
            )
        }

        fn r#move(&self, from: &str, to: &str) -> Result<()> {
            let _ = (from, to);
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "move is not supported by this destination backend"
            )
        }

        fn abort_unfinished_uploads(&self, _owned: &dyn Fn(&str) -> bool) -> Result<usize> {
            Ok(0)
        }
    }

    #[test]
    fn unreadable_manifest_is_explicit_failure_not_legacy() {
        let dir = tempfile::tempdir().unwrap();
        let m = build_manifest(
            vec![part(1, 10, 4, "xxh3:1111111111111111")],
            ManifestStatus::Success,
        );
        write_dataset(dir.path(), &m, &[("part-000001.parquet", b"AAAA")]);
        let dest = ManifestReadFails(local_dest(dir.path()), MANIFEST_FILENAME);

        let v = verify_at_destination(TEST_WAREHOUSES, &dest, "", ValidateDepth::Full).unwrap();
        assert!(!v.manifest_found);
        assert!(!v.legacy_run, "a read error is not the M6 legacy label");
        assert!(!v.passed);
        assert!(v.has_failures(), "orchestrators need a reason to refuse");
        assert!(
            matches!(v.failures.as_slice(), [Failure::ManifestReadError { .. }]),
            "expected exactly one ManifestReadError, got: {:?}",
            v.failures
        );
    }

    /// A run copy the store does not return leaves the prefix unverified, whether the last run delivered rows or not; a missing part of a copy it does return is still found.
    #[test]
    fn an_unread_run_copy_is_could_not_verify() {
        let run = |name: &str, parts: Vec<ManifestPart>| {
            let mut m = build_manifest(parts, ManifestStatus::Success);
            m.export_family = "daily".into();
            m.run_id = name.into();
            m
        };
        for rows in [false, true] {
            let last = if rows {
                vec![part(1, 10, 4, "xxh3:1111111111111111")]
            } else {
                vec![]
            };
            let dir = tempfile::tempdir().unwrap();
            write_dataset(
                dir.path(),
                &run("r2", last),
                &[("part-000001.parquet", b"AAAA")],
            );
            let earlier = run("r1", vec![part(2, 10, 4, "xxh3:2222222222222222")]);
            let copy = crate::manifest::run_unique_manifest_name("r1");
            let body = serde_json::to_vec(&earlier).unwrap();
            std::fs::write(dir.path().join(&copy), body).unwrap();
            std::fs::write(dir.path().join("part-000002.parquet"), b"BBBB").unwrap();

            let healthy = verify_at_destination(
                TEST_WAREHOUSES,
                &local_dest(dir.path()),
                "",
                ValidateDepth::Full,
            );
            let healthy = healthy.unwrap();
            let strays: Vec<&str> = healthy
                .failures
                .iter()
                .map(|f| {
                    if let Failure::UntrackedObject { key, .. } = f {
                        key.as_str()
                    } else {
                        f.error_code()
                    }
                })
                .collect();
            let undeclared = ["part-000001.parquet"];
            let strays_wanted = if rows { &[][..] } else { &undeclared[..] };
            assert!(healthy.passed && strays == strays_wanted, "{healthy:?}");
            let dest = ManifestReadFails(local_dest(dir.path()), "manifest-");
            let due = PromisedRun {
                standing: crate::state::Standing::Own,
                loaded_into: Vec::new(),
                run_id: "r1".into(),
                export: "orders".into(),
                prefix: String::new(),
                started_at: String::new(),
                finished_at: String::new(),
                strategy: None,
                cursor_low: None,
                cursor_high: None,
                schema_fingerprint: None,
                files: vec![crate::state::FileRecord {
                    run_id: "r1".into(),
                    export_name: "daily".into(),
                    file_name: "part-000002.parquet".into(),
                    row_count: 10,
                    bytes: 4,
                    format: "parquet".into(),
                    compression: None,
                    created_at: String::new(),
                    content_fingerprint: "xxh3:2222222222222222".into(),
                    content_md5: String::new(),
                }],
            };
            let v =
                verify_with_due(TEST_WAREHOUSES, &dest, "", ValidateDepth::Full, &[due]).unwrap();
            assert!(v.manifest_found && !v.passed, "{v:?}");
            assert!(v.could_not_verify() && !v.has_verified_wrong_failure());
            assert!(
                v.failures.iter().any(|f| matches!(
                    f, Failure::ManifestReadError { detail } if detail.contains(&copy)
                )),
                "the verdict names the copy: {:?}",
                v.failures
            );
            let light =
                verify_at_destination(TEST_WAREHOUSES, &dest, "", ValidateDepth::Light).unwrap();
            assert!(light.passed, "`light` reads no run copy: {light:?}");
        }
    }

    /// A run copy deleted between the listing and its read is no store error.
    #[test]
    fn a_run_copy_deleted_since_the_listing_is_not_unread() {
        let dir = tempfile::tempdir().unwrap();
        let copy = dir
            .path()
            .join(crate::manifest::run_unique_manifest_name("r1"));
        std::fs::write(&copy, b"{}").unwrap();
        let dest = local_dest(dir.path());
        let listing = dest.list_prefix("").unwrap();
        assert_eq!(listing.len(), 1, "fixture: the copy is listed");
        std::fs::remove_file(&copy).unwrap();
        let copies = read_run_copies(&dest, &listing);
        assert!(copies.read.is_empty() && copies.unread.is_empty());
    }

    /// Same contract when `head` itself errors (cannot even stat the manifest).
    struct ManifestHeadFails(LocalDestination);
    impl crate::destination::Destination for ManifestHeadFails {
        fn write(&self, p: &Path, k: &str) -> Result<crate::destination::WriteOutcome> {
            self.0.write(p, k)
        }
        fn capabilities(&self) -> crate::destination::DestinationCapabilities {
            self.0.capabilities()
        }
        fn head(&self, k: &str) -> Result<Option<crate::destination::ObjectMeta>> {
            if k.ends_with(MANIFEST_FILENAME) {
                test_bail!("io timeout (simulated)")
            }
            self.0.head(k)
        }
        fn read(&self, k: &str) -> Result<Vec<u8>> {
            self.0.read(k)
        }
        fn list_prefix(&self, p: &str) -> Result<Vec<crate::destination::ObjectMeta>> {
            self.0.list_prefix(p)
        }

        fn remove(&self, key: &str) -> Result<()> {
            let _ = key;
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "remove is not supported by this destination backend"
            )
        }

        fn r#move(&self, from: &str, to: &str) -> Result<()> {
            let _ = (from, to);
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "move is not supported by this destination backend"
            )
        }

        fn abort_unfinished_uploads(&self, _owned: &dyn Fn(&str) -> bool) -> Result<usize> {
            Ok(0)
        }
    }

    #[test]
    fn manifest_head_error_is_explicit_failure_not_legacy() {
        let dir = tempfile::tempdir().unwrap();
        let m = build_manifest(
            vec![part(1, 10, 4, "xxh3:1111111111111111")],
            ManifestStatus::Success,
        );
        write_dataset(dir.path(), &m, &[("part-000001.parquet", b"AAAA")]);
        let dest = ManifestHeadFails(local_dest(dir.path()));

        let v = verify_at_destination(TEST_WAREHOUSES, &dest, "", ValidateDepth::Full).unwrap();
        assert!(!v.manifest_found);
        assert!(!v.legacy_run);
        assert!(!v.passed);
        assert!(
            matches!(
                v.failures.as_slice(),
                [Failure::ManifestReadError { detail }] if detail.contains("manifest head failed")
            ),
            "expected one ManifestReadError naming the head step, got: {:?}",
            v.failures
        );
    }

    /// Wraps a real `LocalDestination` and fails one named operation with a store error that carries `SAS_IN_STORE_ERROR`.
    struct StoreErrorAt(LocalDestination, &'static str);
    const SAS_IN_STORE_ERROR: &str = "QxSasCanaryForValidate0123Vm";
    /// A signature no credential setting registered: only its parameter name tells what it is.
    const SIGNATURE_IN_STORE_ERROR: &str = "QxSignatureOfNoSetting0123Vm";
    impl StoreErrorAt {
        fn fails(&self, op: &str, k: &str) -> Result<()> {
            let hit = match op {
                "head-manifest" | "read-manifest" => k.ends_with(MANIFEST_FILENAME),
                "head-success" | "read-success" => k.ends_with(SUCCESS_FILENAME),
                _ => true,
            };
            if hit && self.1 == op {
                test_bail!(
                    "Unexpected (persistent) at {op}, context: {{ uri: http://h/c/{k}?sig={SIGNATURE_IN_STORE_ERROR}&{SAS_IN_STORE_ERROR}, status: 500 }}"
                )
            }
            Ok(())
        }
    }
    impl crate::destination::Destination for StoreErrorAt {
        fn write(&self, p: &Path, k: &str) -> Result<crate::destination::WriteOutcome> {
            self.0.write(p, k)
        }
        fn capabilities(&self) -> crate::destination::DestinationCapabilities {
            self.0.capabilities()
        }
        fn head(&self, k: &str) -> Result<Option<crate::destination::ObjectMeta>> {
            self.fails("head-manifest", k)?;
            self.fails("head-success", k)?;
            self.0.head(k)
        }
        fn read(&self, k: &str) -> Result<Vec<u8>> {
            self.fails("read-manifest", k)?;
            self.fails("read-success", k)?;
            self.0.read(k)
        }
        fn list_prefix(&self, p: &str) -> Result<Vec<crate::destination::ObjectMeta>> {
            self.fails("list", p)?;
            self.0.list_prefix(p)
        }

        fn remove(&self, key: &str) -> Result<()> {
            let _ = key;
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "remove is not supported by this destination backend"
            )
        }

        fn r#move(&self, from: &str, to: &str) -> Result<()> {
            let _ = (from, to);
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "move is not supported by this destination backend"
            )
        }

        fn abort_unfinished_uploads(&self, _owned: &dyn Fn(&str) -> bool) -> Result<usize> {
            Ok(0)
        }
    }

    /// Fails every store read of a verification in turn and looks for `credential` in the verdict, as text and as JSON.
    fn every_store_error_shows_no(credential: &str) {
        for (op, with_dataset) in [
            ("head-manifest", true),
            ("read-manifest", true),
            ("head-success", true),
            ("read-success", true),
            ("list", true),
            ("head-success", false),
        ] {
            let dir = tempfile::tempdir().unwrap();
            if with_dataset {
                let m = build_manifest(vec![part(0, 3, 3, "xxh3:0")], ManifestStatus::Success);
                write_dataset(dir.path(), &m, &[("part-000000.parquet", b"abc")]);
            }
            let dest = StoreErrorAt(local_dest(dir.path()), op);
            let v = verify_at_destination(TEST_WAREHOUSES, &dest, "", ValidateDepth::Full).unwrap();
            let shown = format!(
                "{}\n{}",
                v.failures
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join("\n"),
                serde_json::to_string(&v).unwrap()
            );
            assert!(
                shown.contains("Unexpected (persistent) at") && shown.contains("uri: http://h/c/"),
                "{op}: the store's own words are kept: {shown}"
            );
            assert!(
                !shown.contains(credential),
                "{op}: credential in the verification output: {shown}"
            );
        }
    }

    #[test]
    fn a_store_error_in_a_failure_detail_never_carries_a_registered_credential() {
        every_store_error_shows_no(SIGNATURE_IN_STORE_ERROR);
        crate::redact::mask_value_in_output(SAS_IN_STORE_ERROR);
        every_store_error_shows_no(SAS_IN_STORE_ERROR);
        let mut plain = Failure::ListPrefixError {
            detail: "permission denied (simulated) ?page=2&limit=10".into(),
        };
        plain.redact_store_text();
        assert!(
            matches!(&plain, Failure::ListPrefixError { detail } if detail == "permission denied (simulated) ?page=2&limit=10"),
            "a store error without a credential is unchanged: {plain:?}"
        );
    }

    struct SuccessMarkerOversized(LocalDestination);
    impl crate::destination::Destination for SuccessMarkerOversized {
        fn write(&self, p: &Path, k: &str) -> Result<crate::destination::WriteOutcome> {
            self.0.write(p, k)
        }
        fn capabilities(&self) -> crate::destination::DestinationCapabilities {
            self.0.capabilities()
        }
        fn head(&self, k: &str) -> Result<Option<crate::destination::ObjectMeta>> {
            if k.ends_with(crate::manifest::SUCCESS_FILENAME) {
                return Ok(Some(crate::destination::ObjectMeta {
                    key: k.to_string(),
                    size_bytes: SUCCESS_MARKER_MAX_BYTES * 4,
                    content_md5: None,
                    changed_at: None,
                }));
            }
            self.0.head(k)
        }
        fn read(&self, k: &str) -> Result<Vec<u8>> {
            assert!(
                !k.ends_with(crate::manifest::SUCCESS_FILENAME),
                "verify must NOT read an oversized _SUCCESS — the size cap must short-circuit \
                 before materialising it into memory (the OOM this guards)"
            );
            self.0.read(k)
        }
        fn list_prefix(&self, p: &str) -> Result<Vec<crate::destination::ObjectMeta>> {
            self.0.list_prefix(p)
        }

        fn remove(&self, key: &str) -> Result<()> {
            let _ = key;
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "remove is not supported by this destination backend"
            )
        }

        fn r#move(&self, from: &str, to: &str) -> Result<()> {
            let _ = (from, to);
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "move is not supported by this destination backend"
            )
        }

        fn abort_unfinished_uploads(&self, _owned: &dyn Fn(&str) -> bool) -> Result<usize> {
            Ok(0)
        }
    }

    #[test]
    fn oversized_success_marker_is_malformed_and_never_read() {
        let dir = tempfile::tempdir().unwrap();
        let m = build_manifest(
            vec![part(1, 10, 4, "xxh3:1111111111111111")],
            ManifestStatus::Success,
        );
        write_dataset(dir.path(), &m, &[("part-000001.parquet", b"AAAA")]);
        let dest = SuccessMarkerOversized(local_dest(dir.path()));

        let v = verify_at_destination(TEST_WAREHOUSES, &dest, "", ValidateDepth::Full).unwrap();
        assert!(
            v.failures.iter().any(|f| matches!(
                f,
                Failure::SuccessMarkerMalformed { body_preview } if body_preview.contains("oversized")
            )),
            "an oversized _SUCCESS must yield SuccessMarkerMalformed(oversized) without reading it, got: {:?}",
            v.failures
        );
    }

    #[test]
    fn passed_is_derived_advisory_failures_do_not_fail() {
        let mut v = ManifestVerification {
            manifest_found: true,
            ..ManifestVerification::empty()
        };
        v.failures.push(Failure::UntrackedObject {
            key: "stray.parquet".into(),
            size_bytes: 9,
        });
        v.recompute_passed();
        assert!(v.passed, "untracked surplus is advisory, not fatal");

        v.failures.push(Failure::PartMissing {
            part_id: 1,
            path: "part-000001.parquet".into(),
        });
        v.recompute_passed();
        assert!(!v.passed, "a missing part is fatal");

        let mut legacy = ManifestVerification::empty();
        legacy.recompute_passed();
        assert!(!legacy.passed, "no manifest found → cannot certify");
    }

    #[test]
    fn verify_content_policy_fails_only_size_only_parts() {
        let base = ManifestVerification {
            manifest_found: true,
            parts_verified: 3,
            parts_md5_verified: 2,
            ..ManifestVerification::empty()
        };
        let mut sz = base.clone();
        sz.recompute_passed();
        sz.enforce_content_policy(false);
        assert!(sz.passed, "size-only OK under verify: size");

        let mut ct = base.clone();
        ct.recompute_passed();
        ct.enforce_content_policy(true);
        assert!(!ct.passed, "a size-only part fails verify: content");
        assert!(
            ct.failures.iter().any(|f| matches!(
                f,
                Failure::ContentVerificationUnmet {
                    size_only: 1,
                    total: 3
                }
            )),
            "expected ContentVerificationUnmet, got: {:?}",
            ct.failures
        );

        let mut all = ManifestVerification {
            parts_md5_verified: 3,
            ..base
        };
        all.recompute_passed();
        all.enforce_content_policy(true);
        assert!(
            all.passed && all.failures.is_empty(),
            "all md5 meets verify: content"
        );
    }

    #[test]
    fn require_manifest_escalates_legacy_to_fatal_absent() {
        let mut v = ManifestVerification::legacy();
        assert!(v.legacy_run && !v.has_failures());

        v.require_manifest_present("exports/2026-06-09/orders/");

        assert!(!v.legacy_run, "no longer the benign legacy-run label");
        assert!(!v.passed, "an absent-but-required manifest cannot pass");
        assert!(
            matches!(
                v.failures.as_slice(),
                [Failure::ManifestRequiredButAbsent { prefix }]
                    if prefix == "exports/2026-06-09/orders/"
            ),
            "expected one ManifestRequiredButAbsent naming the prefix, got: {:?}",
            v.failures
        );
    }

    #[test]
    fn a_partition_without_a_manifest_is_a_fatal_failure_naming_the_export() {
        let mut v = ManifestVerification::legacy();
        v.require_partition_delivered("out/created_at=2026-03-02", "events");
        assert!(!v.legacy_run && !v.passed);
        assert_eq!(
            v.failures.as_slice(),
            [Failure::PartitionNotDelivered {
                prefix: "out/created_at=2026-03-02".into(),
                export: "events".into(),
            }]
        );
        assert_eq!(
            v.failures[0].to_string(),
            "no manifest at out/created_at=2026-03-02: the source holds this partition of \
             `events` but the destination holds none of it — it was never delivered or its \
             directory was removed"
        );
        assert!(v.has_verified_wrong_failure());
    }

    #[test]
    fn a_recorded_delivery_with_no_manifest_is_a_fatal_failure_naming_export_and_remedy() {
        let mut v = ManifestVerification::legacy();
        assert!(v.is_bare_legacy());
        v.require_recorded_delivery("/data/out", "orders");
        assert!(!v.legacy_run && !v.passed && !v.is_bare_legacy());
        assert_eq!(
            v.failures.as_slice(),
            [Failure::RecordedDeliveryAbsent {
                prefix: "/data/out".into(),
                export: "orders".into(),
            }]
        );
        assert_eq!(
            v.failures[0].to_string(),
            "no manifest at /data/out: the state records a successful run of `orders` here and \
             the destination holds none of it — the delivery was removed or the destination \
             moved. Restore the prefix from a backup, or deliver the rows again"
        );
        assert!(v.has_verified_wrong_failure());
    }

    #[test]
    fn a_delivery_the_state_records_is_not_asserted_over_a_found_manifest_or_a_read_error() {
        let mut found = ManifestVerification {
            manifest_found: true,
            legacy_run: false,
            passed: true,
            ..ManifestVerification::legacy()
        };
        found.require_recorded_delivery("p", "e");
        assert!(found.passed && found.failures.is_empty());
        let mut unread = ManifestVerification {
            legacy_run: false,
            failures: vec![Failure::ManifestReadError { detail: "x".into() }],
            ..ManifestVerification::legacy()
        };
        unread.require_recorded_delivery("p", "e");
        assert_eq!(unread.failures.len(), 1);
    }

    #[test]
    fn a_delivered_partition_and_a_read_error_are_left_alone() {
        let mut found = ManifestVerification {
            manifest_found: true,
            manifest_self_consistent: true,
            parts_verified: 1,
            passed: true,
            ..ManifestVerification::empty()
        };
        found.require_partition_delivered("p", "events");
        assert!(found.passed && found.failures.is_empty());

        let mut unreadable = ManifestVerification::legacy();
        unreadable.legacy_run = false;
        unreadable.failures.push(Failure::ManifestReadError {
            detail: "permission denied".into(),
        });
        unreadable.recompute_passed();
        unreadable.require_partition_delivered("p", "events");
        assert!(matches!(
            unreadable.failures.as_slice(),
            [Failure::ManifestReadError { .. }]
        ));
    }

    #[test]
    fn require_manifest_is_noop_on_a_real_passing_manifest() {
        let mut v = ManifestVerification {
            manifest_found: true,
            manifest_self_consistent: true,
            parts_verified: 1,
            passed: true,
            ..ManifestVerification::empty()
        };
        v.require_manifest_present("exports/orders/");
        assert!(
            v.passed && v.failures.is_empty(),
            "real dataset still passes"
        );
    }

    #[test]
    fn require_manifest_does_not_double_flag_a_read_error() {
        let mut v = ManifestVerification::legacy();
        v.legacy_run = false;
        v.failures.push(Failure::ManifestReadError {
            detail: "permission denied".into(),
        });
        v.recompute_passed();

        v.require_manifest_present("exports/orders/");

        assert!(
            matches!(v.failures.as_slice(), [Failure::ManifestReadError { .. }]),
            "must leave the existing read-error verdict alone, got: {:?}",
            v.failures
        );
    }

    #[test]
    fn light_depth_skips_part_reconcile_even_when_a_part_is_missing() {
        let dir = tempfile::tempdir().unwrap();
        let m = build_manifest(
            vec![
                part(1, 10, 4, "xxh3:1111111111111111"),
                part(2, 20, 5, "xxh3:2222222222222222"),
            ],
            ManifestStatus::Success,
        );
        write_dataset(dir.path(), &m, &[]);
        let dest = local_dest(dir.path());

        let v = verify_at_destination(TEST_WAREHOUSES, &dest, "", ValidateDepth::Light).unwrap();
        assert_eq!(v.depth_level, "light");
        assert_eq!(
            v.parts_verified, 0,
            "light skips the listing — no part is ever verified"
        );
        assert_eq!(
            v.parts_failed, 0,
            "no part reconcile means no part failures"
        );
        assert!(
            !v.failures.iter().any(|f| matches!(
                f,
                Failure::PartMissing { .. } | Failure::ListPrefixError { .. }
            )),
            "light must not surface part or list failures, got: {:?}",
            v.failures
        );
        assert!(
            v.success_marker_consistent,
            "_SUCCESS is still checked at light depth"
        );
        assert!(v.manifest_self_consistent);
        assert!(
            v.passed,
            "manifest + _SUCCESS are consistent, so a light pass certifies it"
        );
    }

    #[test]
    fn light_depth_never_lists_so_a_list_failure_cannot_trip() {
        let dir = tempfile::tempdir().unwrap();
        let m = build_manifest(vec![part(0, 3, 3, "xxh3:0")], ManifestStatus::Success);
        write_dataset(dir.path(), &m, &[("part-000000.parquet", b"abc")]);
        let dest = ListFails(local_dest(dir.path()));

        let v = verify_at_destination(TEST_WAREHOUSES, &dest, "", ValidateDepth::Light).unwrap();
        assert_eq!(v.depth_level, "light");
        assert!(
            !v.failures
                .iter()
                .any(|f| matches!(f, Failure::ListPrefixError { .. })),
            "light never lists, so a failing list_prefix cannot surface, got: {:?}",
            v.failures
        );
        assert_eq!(v.parts_verified, 0);
        assert!(v.passed, "manifest + _SUCCESS consistent → light passes");
    }

    #[test]
    fn sample_depth_runs_part_reconcile_like_full() {
        let dir = tempfile::tempdir().unwrap();
        let m = build_manifest(
            vec![
                part(1, 10, 4, "xxh3:1111111111111111"),
                part(2, 20, 5, "xxh3:2222222222222222"),
            ],
            ManifestStatus::Success,
        );
        write_dataset(dir.path(), &m, &[("part-000001.parquet", b"AAAA")]);
        let dest = local_dest(dir.path());

        let v = verify_at_destination(TEST_WAREHOUSES, &dest, "", ValidateDepth::Sample).unwrap();
        assert_eq!(v.depth_level, "sample");
        assert_eq!(v.parts_verified, 1);
        assert_eq!(v.parts_failed, 1);
        assert!(!v.passed);
        assert!(
            v.failures
                .iter()
                .any(|f| matches!(f, Failure::PartMissing { part_id: 2, .. })),
            "sample reconciles parts just like full, got: {:?}",
            v.failures
        );
    }

    #[test]
    fn depth_level_is_stamped_on_every_verdict_shape() {
        let dir = tempfile::tempdir().unwrap();
        let dest = local_dest(dir.path());
        for depth in [
            ValidateDepth::Light,
            ValidateDepth::Sample,
            ValidateDepth::Full,
        ] {
            let v = verify_at_destination(TEST_WAREHOUSES, &dest, "", depth).unwrap();
            assert!(v.legacy_run, "empty prefix is the legacy shape");
            assert_eq!(
                v.depth_level,
                depth.label(),
                "legacy verdict must still carry its depth label"
            );
        }
    }

    #[test]
    fn error_code_is_stable_and_distinct_per_variant() {
        let cases: &[(Failure, &str)] = &[
            (
                Failure::PartMissing {
                    part_id: 1,
                    path: "p".into(),
                },
                "RIVET_VERIFY_PART_MISSING",
            ),
            (
                Failure::PartSizeMismatch {
                    part_id: 1,
                    path: "p".into(),
                    expected: 1,
                    actual: 2,
                },
                "RIVET_VERIFY_PART_SIZE_MISMATCH",
            ),
            (
                Failure::PartChecksumMismatch {
                    part_id: 1,
                    path: "p".into(),
                    expected: "a".into(),
                    actual: "b".into(),
                },
                "RIVET_VERIFY_PART_CHECKSUM_MISMATCH",
            ),
            (
                Failure::SuccessMarkerMalformed {
                    body_preview: "x".into(),
                },
                "RIVET_VERIFY_SUCCESS_MALFORMED",
            ),
            (
                Failure::SuccessMarkerStale {
                    marker_fingerprint: "a".into(),
                    manifest_fingerprint: "b".into(),
                },
                "RIVET_VERIFY_SUCCESS_STALE",
            ),
            (
                Failure::ManifestSelfInconsistent { detail: "d".into() },
                "RIVET_VERIFY_MANIFEST_INCONSISTENT",
            ),
            (
                Failure::ManifestReadError { detail: "d".into() },
                "RIVET_VERIFY_MANIFEST_READ_ERROR",
            ),
            (
                Failure::SuccessMarkerReadError { detail: "d".into() },
                "RIVET_VERIFY_SUCCESS_READ_ERROR",
            ),
            (
                Failure::ListPrefixError { detail: "d".into() },
                "RIVET_VERIFY_LIST_ERROR",
            ),
            (
                Failure::UntrackedObject {
                    key: "k".into(),
                    size_bytes: 1,
                },
                "RIVET_VERIFY_UNTRACKED_OBJECT",
            ),
            (
                Failure::ContentVerificationUnmet {
                    size_only: 1,
                    total: 2,
                },
                "RIVET_VERIFY_CONTENT_UNMET",
            ),
            (
                Failure::ManifestRequiredButAbsent { prefix: "p".into() },
                "RIVET_VERIFY_MANIFEST_REQUIRED",
            ),
            (
                Failure::ManifestMissingUnderMarker { prefix: "p".into() },
                "RIVET_VERIFY_MANIFEST_MISSING",
            ),
            (
                Failure::PartitionNotDelivered {
                    prefix: "p".into(),
                    export: "e".into(),
                },
                "RIVET_VERIFY_PARTITION_NOT_DELIVERED",
            ),
            (
                Failure::RecordedDeliveryAbsent {
                    prefix: "p".into(),
                    export: "e".into(),
                },
                "RIVET_VERIFY_DELIVERY_ABSENT",
            ),
            (
                Failure::RecordedRunsGone(crate::pipeline::validate_manifest::GoneRuns {
                    runs: 2,
                    oldest: "manifest-r1.json".into(),
                    parts: 3,
                    parts_gone: 1,
                    rows: 9,
                }),
                "RIVET_VERIFY_DELIVERY_ABSENT",
            ),
            (
                Failure::DeliveryUnfinished {
                    prefix: "p".into(),
                    export: "e".into(),
                    run_id: "r".into(),
                },
                "RIVET_VERIFY_DELIVERY_UNFINISHED",
            ),
            (
                Failure::ValueChecksumMismatch {
                    detail: "flip".into(),
                },
                "RIVET_VERIFY_VALUE_CHECKSUM",
            ),
            (
                Failure::CdcPositionViolation {
                    detail: "gap".into(),
                },
                "RIVET_VERIFY_CDC_POSITION",
            ),
            (
                Failure::PartRowCountMismatch {
                    detail: "declared 500, holds 400".into(),
                },
                "RIVET_VERIFY_PART_ROW_COUNT",
            ),
            (
                Failure::RunNotSuccessful {
                    status: "failed".into(),
                },
                "RIVET_VERIFY_RUN_NOT_SUCCESSFUL",
            ),
            (
                Failure::ValueCheckNotAvailable {
                    format: "csv".into(),
                },
                "RIVET_VERIFY_VALUE_CHECK_NOT_AVAILABLE",
            ),
            (
                Failure::ChecksumNotRecorded { parts: 1, total: 2 },
                "RIVET_VERIFY_CHECKSUM_NOT_RECORDED",
            ),
            (
                Failure::CellsWrittenAsNull {
                    detail: "d=2".into(),
                },
                "RIVET_VERIFY_CELLS_WRITTEN_AS_NULL",
            ),
            (
                Failure::SourceReadbackMismatch { detail: "c".into() },
                "RIVET_VERIFY_SOURCE_READBACK",
            ),
            (
                Failure::SourceReadbackNotAvailable { reason: "r".into() },
                "RIVET_VERIFY_SOURCE_READBACK_NOT_AVAILABLE",
            ),
        ];
        for (failure, code) in cases {
            assert_eq!(&failure.error_code(), code, "code for {failure:?}");
            assert!(
                failure.error_code().starts_with("RIVET_VERIFY_"),
                "every code shares the RIVET_VERIFY_ prefix"
            );
        }

        let src = include_str!("validate_manifest.rs");
        let enum_body = {
            let at = src
                .find("pub enum Failure {")
                .expect("the Failure enum must be declared here");
            let rest = &src[at..];
            &rest[..rest.find("\n}").expect("the enum must close")]
        };
        let declared: Vec<&str> = enum_body
            .lines()
            .skip(1)
            .filter(|l| l.starts_with("    ") && !l.starts_with("     "))
            .filter_map(|l| {
                let t = l.trim();
                t.chars().next().filter(|c| c.is_ascii_uppercase())?;
                Some(t.split(|c: char| !c.is_alphanumeric()).next().unwrap_or(""))
            })
            .filter(|v| !v.is_empty())
            .collect();
        assert!(
            declared.len() >= 12,
            "parsed only {} variant(s) from `Failure` — an empty dimension would \
             make this assertion vacuous, which is the defect it replaces: {declared:?}",
            declared.len()
        );
        let covered: Vec<&str> = cases
            .iter()
            .map(|(f, _)| match f {
                Failure::PartMissing { .. } => "PartMissing",
                Failure::PartSizeMismatch { .. } => "PartSizeMismatch",
                Failure::PartChecksumMismatch { .. } => "PartChecksumMismatch",
                Failure::ValueChecksumMismatch { .. } => "ValueChecksumMismatch",
                Failure::PartRowCountMismatch { .. } => "PartRowCountMismatch",
                Failure::CdcPositionViolation { .. } => "CdcPositionViolation",
                Failure::SuccessMarkerMalformed { .. } => "SuccessMarkerMalformed",
                Failure::SuccessMarkerStale { .. } => "SuccessMarkerStale",
                Failure::ManifestSelfInconsistent { .. } => "ManifestSelfInconsistent",
                Failure::ManifestReadError { .. } => "ManifestReadError",
                Failure::SuccessMarkerReadError { .. } => "SuccessMarkerReadError",
                Failure::ListPrefixError { .. } => "ListPrefixError",
                Failure::UntrackedObject { .. } => "UntrackedObject",
                Failure::ContentVerificationUnmet { .. } => "ContentVerificationUnmet",
                Failure::ManifestRequiredButAbsent { .. } => "ManifestRequiredButAbsent",
                Failure::PartitionNotDelivered { .. } => "PartitionNotDelivered",
                Failure::RecordedDeliveryAbsent { .. } => "RecordedDeliveryAbsent",
                Failure::RecordedRunsGone(_) => "RecordedRunsGone",
                Failure::DeliveryUnfinished { .. } => "DeliveryUnfinished",
                Failure::ManifestMissingUnderMarker { .. } => "ManifestMissingUnderMarker",
                Failure::RunNotSuccessful { .. } => "RunNotSuccessful",
                Failure::ValueCheckNotAvailable { .. } => "ValueCheckNotAvailable",
                Failure::ChecksumNotRecorded { .. } => "ChecksumNotRecorded",
                Failure::CellsWrittenAsNull { .. } => "CellsWrittenAsNull",
                Failure::SourceReadbackMismatch { .. } => "SourceReadbackMismatch",
                Failure::SourceReadbackNotAvailable { .. } => "SourceReadbackNotAvailable",
            })
            .collect();
        let missing: Vec<&&str> = declared.iter().filter(|v| !covered.contains(v)).collect();
        assert!(
            missing.is_empty(),
            "`Failure` declares {} variant(s); these have no error-code case, so \
             renaming their code would break a CI gate silently: {missing:?}",
            declared.len()
        );
    }

    /// A warning is neither class: it turns no verdict into verified wrong, and hides no verified-wrong failure beside it.
    #[test]
    fn a_warning_does_not_make_a_verdict_verified_wrong() {
        let warnings = || {
            [
                Failure::UntrackedObject {
                    key: "k".into(),
                    size_bytes: 1,
                },
                Failure::ValueCheckNotAvailable {
                    format: "csv".into(),
                },
                Failure::ChecksumNotRecorded { parts: 1, total: 2 },
                Failure::CellsWrittenAsNull {
                    detail: "d=2".into(),
                },
            ]
        };
        let verdict = |failures: Vec<Failure>| ManifestVerification {
            failures,
            ..ManifestVerification::legacy()
        };
        let unread = || Failure::SourceReadbackNotAvailable { reason: "r".into() };
        let wrong = || Failure::SourceReadbackMismatch { detail: "c".into() };
        for w in warnings() {
            let name = w.error_code();
            assert!(
                !verdict(vec![w.clone()]).has_verified_wrong_failure(),
                "{name}"
            );
            assert!(
                !verdict(vec![w.clone(), unread()]).has_verified_wrong_failure(),
                "{name}"
            );
            assert!(
                verdict(vec![w, wrong()]).has_verified_wrong_failure(),
                "{name}"
            );
        }
    }

    #[test]
    fn cdc_position_violation_is_verified_wrong_not_could_not_verify() {
        let viol = Failure::CdcPositionViolation {
            detail: "export 'x': pos gap 5 -> 8".into(),
        };
        assert!(
            !viol.is_could_not_verify(),
            "a __pos violation is verified-wrong, not could-not-verify"
        );
        assert!(viol.is_fatal(), "a __pos violation fails the verdict");

        let mut v = ManifestVerification::empty();
        v.passed = false;
        v.failures.push(viol);
        assert!(
            v.has_verified_wrong_failure(),
            "a verdict carrying a __pos violation must classify as verified-wrong (exit 3)"
        );

        let mut op = ManifestVerification::empty();
        op.passed = false;
        op.failures.push(Failure::ManifestReadError {
            detail: "permission denied".into(),
        });
        assert!(
            !op.has_verified_wrong_failure(),
            "a read error alone is could-not-verify (exit 1), not verified-wrong"
        );
    }
}
