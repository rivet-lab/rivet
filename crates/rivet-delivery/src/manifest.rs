//! **Layer: Trust contract** — the public JSON manifest written next to every run's output (`docs/adr/0012-cloud-manifest-contract.md`).

use crate::scalar::to_usize;
use serde::{Deserialize, Serialize};

use crate::config::DestinationConfig;

/// The relations between the runs that live under one prefix.
pub(crate) mod census;

/// Current manifest schema version.  See ADR-0012 §Manifest schema.
pub const MANIFEST_VERSION: u32 = 1;

/// File name of the manifest at the destination prefix.
pub const MANIFEST_FILENAME: &str = "manifest.json";

/// File name of the success marker, written after the manifest (ADR-0012 M2).
pub const SUCCESS_FILENAME: &str = "_SUCCESS";

/// Prefix untracked or corrupt parts move under on resume: `<prefix>/_quarantine/<run_id>/<original-name>`.
pub const QUARANTINE_PREFIX: &str = "_quarantine";

/// The directory of an Iceberg table's own files, beside the parts the table is made of.
const TABLE_METADATA_DIR: &str = "metadata";

/// The start of the names, under a table's location, of the files `rivet compact` writes.
pub const COMPACTED_PREFIX: &str = "data/compact-";

/// Whether `key` is a metadata file of the Iceberg table `rivet load` keeps in `manifest_dir`.
pub fn is_table_metadata(key: &str, manifest_dir: &str) -> bool {
    let dir = format!("{}/", join_key(manifest_dir, TABLE_METADATA_DIR));
    key.strip_prefix(&dir).is_some_and(|name| {
        name == "version-hint.text"
            || [".metadata.json", ".avro", ".puffin"]
                .iter()
                .any(|end| name.ends_with(end))
    })
}

/// `manifest-<sanitized run_id>.json`, the immutable per-run copy written beside the canonical [`MANIFEST_FILENAME`].
pub fn run_unique_manifest_name(run_id: &str) -> String {
    format!("manifest-{}.json", file_token(run_id))
}

pub use crate::state::file_token;

/// True if `name` (a final path segment) is a [`run_unique_manifest_name`] copy, not the canonical `manifest.json`.
pub fn is_run_unique_manifest_name(name: &str) -> bool {
    name.strip_prefix("manifest-")
        .is_some_and(|rest| rest.strip_suffix(".json").is_some())
}

/// The keys at the root of `dest` that hold a run's manifest: the pointer and the per-run copies.
pub fn manifest_keys(dest: &dyn crate::destination::Destination) -> anyhow::Result<Vec<String>> {
    let mut keys: Vec<String> = dest.list_prefix("")?.into_iter().map(|o| o.key).collect();
    keys.retain(|key| key == MANIFEST_FILENAME || is_run_unique_manifest_name(key));
    Ok(keys)
}

/// Infix of the export name of the CDC `initial: snapshot` leg: `{parent}__snapshot_{table}`.
pub const SNAPSHOT_LEG_INFIX: &str = "__snapshot_";

/// The export name of `parent`'s `initial: snapshot` leg for the captured table `label`.
pub fn snapshot_leg_name(parent: &str, label: &str) -> String {
    format!("{parent}{SNAPSHOT_LEG_INFIX}{label}")
}

/// The family a manifest belongs to: the recorded one, else that of a manifest sharing its `export_name`, else [`snapshot_family`].
pub fn identity_family<'a>(m: &'a RunManifest, keyed: &'a [(String, RunManifest)]) -> &'a str {
    if !m.export_family.is_empty() {
        return &m.export_family;
    }
    keyed
        .iter()
        .find(|(_, o)| !o.export_family.is_empty() && o.export_name == m.export_name)
        .map(|(_, o)| o.export_family.as_str())
        .unwrap_or_else(|| crate::manifest::snapshot_family(&m.export_name))
}

/// `engine:schema.table` for one manifest, the identity two loads of one warehouse table must agree on.
pub fn identity_source(m: &RunManifest) -> String {
    match (&m.source.schema, &m.source.table) {
        (Some(s), Some(t)) => format!("{}:{s}.{t}", m.source.engine),
        (None, Some(t)) => format!("{}:{t}", m.source.engine),
        _ => m.source.engine.clone(),
    }
}

/// Fold a CDC snapshot-leg export name back to its parent export, for manifests written before `export_family` existed.
pub fn snapshot_family(name: &str) -> &str {
    match name.split_once(SNAPSHOT_LEG_INFIX) {
        Some((parent, _)) if !parent.is_empty() => parent,
        _ => name,
    }
}

/// Writability probe `rivet doctor` drops at the destination prefix, a sidecar `--validate` does not flag.
pub const DOCTOR_PROBE_FILENAME: &str = ".rivet_doctor_probe";

/// Join a manifest-relative key onto a destination sub-directory; an empty `dir` returns `key` unchanged.
pub fn join_key(dir: &str, key: &str) -> String {
    let dir = dir.trim_end_matches('/');
    if dir.is_empty() {
        key.to_string()
    } else {
        format!("{dir}/{key}")
    }
}

/// The `_SUCCESS` body for the exact bytes written to `manifest.json`: `"xxh3:<16-hex>\n"`.
pub fn success_marker_body(manifest_bytes: &[u8]) -> String {
    use xxhash_rust::xxh3::xxh3_64;
    format!("xxh3:{:016x}\n", xxh3_64(manifest_bytes))
}

/// The fingerprint of a `_SUCCESS` marker body, or `None` when it is not well formed; trailing whitespace is tolerated.
pub fn parse_success_marker(body: &str) -> Option<&str> {
    let trimmed = body.trim_end_matches(|c: char| c.is_ascii_whitespace());
    let hex = trimmed.strip_prefix("xxh3:")?;
    if hex.len() != 16 {
        return None;
    }
    if !hex
        .chars()
        .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
    {
        return None;
    }
    Some(trimmed)
}

/// One per-column Form B checksum, keyed by column name: xxh3 folded over the whole export, as a decimal string.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ColumnChecksum {
    pub name: String,
    pub checksum: String,
}

/// The one value a column has in every row the source held before the column was added.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnFill {
    pub column: String,
    pub value: crate::types::FillValue,
}

/// A column the source renamed: the rows delivered before hold its values under the old name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnRename {
    pub from: String,
    pub to: String,
    /// How many parts of this manifest, from the first, were written before the rename and still hold `from`; absent when none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parts_before: Option<usize>,
}

/// Public, stable JSON shape for the run manifest, one per `run_id` per export.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunManifest {
    pub manifest_version: u32,
    pub run_id: String,
    pub export_name: String,
    /// The parent export this manifest belongs to; empty in manifests written before the field existed.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub export_family: String,
    /// Which pipeline shape wrote this manifest, `batch` or `cdc`; defaults to `batch` when absent.
    #[serde(default = "default_manifest_mode")]
    pub mode: String,
    pub started_at: String,
    pub finished_at: String,
    pub status: ManifestStatus,
    pub source: ManifestSource,
    pub destination: ManifestDestination,
    pub format: String,
    pub compression: String,
    /// xxh3 fingerprint of the column schema; see [`crate::state::schema_fingerprint`].
    pub schema_fingerprint: String,
    pub row_count: i64,
    pub part_count: u32,
    pub parts: Vec<ManifestPart>,
    /// Per-column value checksum over the whole export (Form B), which `rivet validate` recomputes from the parts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub column_checksums: Option<Vec<ColumnChecksum>>,
    /// Which fold produced [`Self::column_checksums`] (`value_checksum::CHECKSUM_RENDER_ID`); absent means v1, the XOR fold.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checksum_render: Option<String>,
    /// The key column the Form B checksum is keyed to (`xxh3(key ‖ value)`); `None` means un-keyed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checksum_key_column: Option<String>,
    /// Cells the run wrote as NULL because MySQL held a zero or partial date, per column; absent when none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nulled_cells: Option<Vec<(String, u64)>>,
    /// Columns whose value in every row older than the column is known, though the log has no change for those rows; absent when none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filled_columns: Option<Vec<ColumnFill>>,
    /// The columns the source renamed since the run before, in the order to rename them in; absent when none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub renamed_columns: Option<Vec<ColumnRename>>,
    /// What this run's `_rivet_row_hash` column covers and how it was rendered, so a reader can refuse a hash it cannot compare.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row_hash: Option<crate::enrich::RowHashContract>,
    /// The `(lo, hi]` key window of an `apply --pool --split` unit, from which `--split --resume` rebuilds the exact partition.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub split_window: Option<SplitWindow>,
}

/// The half-open key window `(lo, hi]` of a split unit; `lo = None` is no floor, `hi = None` is no ceiling.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SplitWindow {
    pub key_column: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lo: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hi: Option<String>,
}

/// Status of the run as recorded by the writer; `running` marks a live run and is never loaded, only `success` precedes `_SUCCESS`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ManifestStatus {
    Running,
    Success,
    Failed,
    Interrupted,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ManifestSource {
    pub engine: String,
    pub schema: Option<String>,
    pub table: Option<String>,
    /// The extraction contract this run fulfilled: strategy, cursor identity and the cursor range it covered.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extraction: Option<ExtractionMetadata>,
}

/// Cursor and strategy metadata for warehouse-side reconciliation; bounds are strings, compared by `cursor_type`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExtractionMetadata {
    /// `full` / `incremental` / `chunked` / `keyset` / `timewindow`.
    pub strategy: String,
    /// Resolved cursor/key column, when the strategy has one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor_column: Option<String>,
    /// Source type of the cursor column (for typed range comparison).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor_type: Option<String>,
    /// Lowest cursor value covered by this extract; `None` for a full snapshot or first run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor_low: Option<String>,
    /// Highest cursor value covered — the value the NEXT run must resume from.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor_high: Option<String>,
    /// Source-side row count at extraction time, distinct from the extracted `row_count`; `None` when not probed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_row_count: Option<i64>,
    /// Whether a keyset run read the table from its first key rather than past a stored cursor, a resume included; `None` for the other strategies and in manifests of rivet 0.34 and older.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_first_key: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ManifestDestination {
    pub kind: String,
    pub uri: String,
}

/// One committed or quarantined output part; `path` is relative to the destination prefix.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ManifestPart {
    pub part_id: u32,
    pub path: String,
    pub rows: i64,
    pub size_bytes: u64,
    /// xxh3 fingerprint of the part body, `"xxh3:<16-hex>"`; check the algorithm prefix before reading the hex.
    pub content_fingerprint: String,
    /// Base64 MD5 of the part body in GCS's `md5Hash` encoding; empty when unknown, which leaves a size-only check.
    #[serde(default)]
    pub content_md5: String,
    pub status: PartStatus,
}

impl ManifestPart {
    /// The body fingerprint the run recorded, `None` when it recorded none a reader can compare.
    pub fn recorded_fingerprint(&self) -> Option<&str> {
        parse_success_marker(&self.content_fingerprint)
            .filter(|fp| *fp != SCHEMA_FINGERPRINT_UNAVAILABLE)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PartStatus {
    /// Listed in the active manifest at the destination.
    Committed,
    /// Found in a prior manifest but rejected on resume (M9); retained for audit.
    Quarantined,
    /// Replaced by a `rivet repair` part of the same chunk; the file stays on disk until opt-in gc (ADR-0009 RR5).
    Superseded,
}

#[cfg(any(test, feature = "testkit"))]
impl RunManifest {
    /// A minimal valid manifest for a fixture, built from the type; `parts` are `(path, rows)`.
    pub fn for_test(run_id: &str, parts: &[(&str, i64)]) -> Self {
        Self {
            manifest_version: MANIFEST_VERSION,
            run_id: run_id.into(),
            export_name: "t".into(),
            export_family: "t".into(),
            mode: "cdc".into(),
            started_at: "2026-01-01T00:00:00Z".into(),
            finished_at: "2026-01-01T00:00:01Z".into(),
            status: ManifestStatus::Success,
            source: ManifestSource {
                engine: "postgres".into(),
                schema: None,
                table: None,
                extraction: None,
            },
            destination: ManifestDestination {
                kind: "local".into(),
                uri: "t".into(),
            },
            format: "parquet".into(),
            compression: "zstd".into(),
            schema_fingerprint: String::new(),
            row_count: parts.iter().map(|(_, r)| *r).sum(),
            part_count: parts.iter().map(|_| 1u32).sum(),
            parts: (1u32..)
                .zip(parts.iter().enumerate())
                .map(|(part_id, (i, (path, rows)))| ManifestPart {
                    part_id,
                    path: (*path).into(),
                    rows: *rows,
                    size_bytes: 1,
                    content_fingerprint: format!("xxh3:{i:016x}"),
                    content_md5: String::new(),
                    status: PartStatus::Committed,
                })
                .collect(),
            column_checksums: None,
            checksum_render: None,
            checksum_key_column: None,
            nulled_cells: None,
            filled_columns: None,
            renamed_columns: None,
            row_hash: None,
            split_window: None,
        }
    }
}

/// Where a run's read of its table began; `NotRecorded` is an answer of its own, never one of the other two.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadStart {
    FirstKey,
    PastAnEarlierRun,
    NotRecorded,
}

/// What the name of a keyset part says about the page it holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KeysetPage {
    First,
    Later,
    OfARange,
}

impl KeysetPage {
    /// Read `<export>_<tag>_keyset_<start|hash>` or `<export>_<tag>_pk_w<range>_<page>`, with `_p<n>` after it where a page took several files.
    fn of_part(path: &str) -> Option<KeysetPage> {
        let name = path.rsplit('/').next()?;
        let number = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
        let whole_tail = |rest: &str| {
            let (file, ext) = rest.split_once('.').unwrap_or((rest, ""));
            let file_of_page = file.is_empty() || file.strip_prefix("_p").is_some_and(number);
            file_of_page && !ext.contains('_')
        };
        let token = |tail: &str| -> Option<(String, bool)> {
            let end = tail.find(['_', '.']).unwrap_or(tail.len());
            let (token, rest) = tail.split_at_checked(end)?;
            Some((token.to_string(), whole_tail(rest)))
        };
        if let Some((_, tail)) = name.rsplit_once("_keyset_")
            && let Some((key, true)) = token(tail)
        {
            let hash = key.len() == 16 && key.bytes().all(|b| b.is_ascii_hexdigit());
            return match key.as_str() {
                "start" => Some(KeysetPage::First),
                _ => hash.then_some(KeysetPage::Later),
            };
        }
        let (range, page) = name.rsplit_once("_pk_w")?.1.split_once('_')?;
        let (page, whole) = token(page)?;
        (number(range) && number(&page) && whole).then_some(KeysetPage::OfARange)
    }
}

impl RunManifest {
    /// Where this run's read began, from what its manifest recorded.
    pub fn read_start(&self) -> ReadStart {
        let Some(read) = self.source.extraction.as_ref() else {
            return ReadStart::NotRecorded;
        };
        let bounded = read.cursor_low.is_some();
        match (read.from_first_key, &read.cursor_column) {
            (Some(true), _) => ReadStart::FirstKey,
            (Some(false), _) => ReadStart::PastAnEarlierRun,
            (None, Some(_)) if bounded => ReadStart::PastAnEarlierRun,
            (None, Some(_)) => ReadStart::FirstKey,
            (None, None) if read.strategy == "keyset" => seeded!(
                "unrecorded-start-not-looked-for",
                ReadStart::NotRecorded,
                self.keyset_start_by_part_names(bounded)
            ),
            (None, None) => ReadStart::NotRecorded,
        }
    }

    /// Where a keyset run of rivet 0.34 or older began: its parts are named after the key their page was read from.
    fn keyset_start_by_part_names(&self, bounded: bool) -> ReadStart {
        let pages: Vec<Option<KeysetPage>> = self
            .parts
            .iter()
            .filter(|p| p.status == PartStatus::Committed)
            .map(|p| KeysetPage::of_part(&p.path))
            .collect();
        let every = |page| !pages.is_empty() && pages.iter().all(|p| *p == Some(page));
        if pages.contains(&Some(KeysetPage::First)) || (every(KeysetPage::OfARange) && !bounded) {
            ReadStart::FirstKey
        } else if every(KeysetPage::Later) {
            ReadStart::PastAnEarlierRun
        } else {
            ReadStart::NotRecorded
        }
    }

    /// Whether this run read only the rows past an earlier run's cursor, so the prefix is whole only with that run's parts.
    pub fn continues_an_earlier_run(&self) -> bool {
        self.read_start() == ReadStart::PastAnEarlierRun
    }

    /// Sum of `rows` across `Committed` parts.
    pub fn committed_rows(&self) -> std::result::Result<i64, ManifestInconsistency> {
        self.parts
            .iter()
            .filter(|p| p.status == PartStatus::Committed)
            .try_fold(0i64, |sum, p| sum.checked_add(p.rows))
            .ok_or(ManifestInconsistency::RowCountOverflow)
    }

    /// Number of `Committed` parts.
    pub fn committed_part_count(&self) -> usize {
        self.parts
            .iter()
            .filter(|p| p.status == PartStatus::Committed)
            .count()
    }

    /// Verify that `row_count` and `part_count` match the `Committed` parts and that part ids are unique.
    pub fn validate_self_consistency(&self) -> std::result::Result<(), ManifestInconsistency> {
        if self.manifest_version != MANIFEST_VERSION {
            return Err(ManifestInconsistency::UnsupportedVersion {
                found: self.manifest_version,
                supported: MANIFEST_VERSION,
            });
        }
        let actual_parts = self.committed_part_count();
        if actual_parts != to_usize(self.part_count) {
            return Err(ManifestInconsistency::PartCountMismatch {
                declared: self.part_count,
                actual: actual_parts,
            });
        }
        let actual_rows = self.committed_rows()?;
        if actual_rows != self.row_count {
            return Err(ManifestInconsistency::RowCountMismatch {
                declared: self.row_count,
                actual: actual_rows,
            });
        }
        let mut ids: Vec<u32> = self.parts.iter().map(|p| p.part_id).collect();
        ids.sort_unstable();
        for w in ids.windows(2) {
            if let [a, b] = w
                && a == b
            {
                return Err(ManifestInconsistency::DuplicatePartId(*a));
            }
        }
        Ok(())
    }
}

/// The id of the part that follows a part with `id`.
pub fn part_id_after(id: u32) -> std::result::Result<u32, ManifestInconsistency> {
    id.checked_add(1)
        .ok_or(ManifestInconsistency::PartIdsExhausted)
}

/// Best-effort textual URI for the manifest's `destination.uri` field.
pub fn destination_uri_for_manifest(cfg: &DestinationConfig) -> String {
    cfg.uri()
}

/// Upper bound on a `manifest.json` the read path loads into memory, so a planted object cannot exhaust it (CWE-400).
pub const MANIFEST_MAX_BYTES: u64 = 64 * 1024 * 1024;

pub use crate::error::ManifestInconsistency;

#[cfg(test)]
mod tests {
    use crate::error::ManifestInconsistency;
    use crate::manifest::is_table_metadata;
    use crate::manifest::{
        MANIFEST_FILENAME, MANIFEST_MAX_BYTES, MANIFEST_VERSION, ManifestDestination, ManifestPart,
        ManifestSource, ManifestStatus, PartStatus, QUARANTINE_PREFIX, RunManifest,
        SNAPSHOT_LEG_INFIX, SUCCESS_FILENAME, identity_source, is_run_unique_manifest_name,
        parse_success_marker, part_id_after, run_unique_manifest_name, snapshot_family,
        success_marker_body,
    };
    use crate::state::file_token;

    /// The files of an Iceberg table are known by their directory and their endings; a part or a stranger's file there is not one.
    #[test]
    fn the_files_of_a_table_are_known_by_place_and_ending() {
        for name in [
            "version-hint.text",
            "v1.metadata.json",
            "a-m0.avro",
            "a-dv0.puffin",
        ] {
            assert!(
                is_table_metadata(&format!("p/metadata/{name}"), "p"),
                "{name}"
            );
            assert!(is_table_metadata(&format!("metadata/{name}"), ""), "{name}");
            assert!(!is_table_metadata(&format!("p/{name}"), "p"), "{name}");
            assert!(
                !is_table_metadata(&format!("q/metadata/{name}"), "p"),
                "{name}"
            );
        }
        for name in ["part-000000.parquet", "other.text", "v1.json"] {
            assert!(
                !is_table_metadata(&format!("p/metadata/{name}"), "p"),
                "{name}"
            );
        }
    }

    #[test]
    fn the_manifest_read_cap_is_64_mib() {
        assert_eq!(MANIFEST_MAX_BYTES, 67_108_864);
    }

    /// One sanitizer for every sidecar name: the manifest copy and the load lease agree on a token.
    #[test]
    fn file_token_is_the_one_sidecar_sanitizer() {
        assert_eq!(
            file_token("users_2026-09-17T10:00:00+00:00_42"),
            "users_2026-09-17T10-00-00-00-00_42"
        );
        assert_eq!(file_token("p.d.t"), "p.d.t", "dots and dashes survive");
        assert_eq!(
            run_unique_manifest_name("a:b"),
            format!("manifest-{}.json", file_token("a:b"))
        );
    }

    fn part(id: u32, rows: i64, size: u64) -> ManifestPart {
        ManifestPart {
            part_id: id,
            path: format!("part-{id:06}.parquet"),
            rows,
            size_bytes: size,
            content_fingerprint: format!("xxh3:{:016x}", u64::from(id)),
            content_md5: String::new(),
            status: PartStatus::Committed,
        }
    }

    fn manifest_with_parts(parts: Vec<ManifestPart>) -> RunManifest {
        let row_count = parts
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
            run_id: "orders_20260521T120000.000".into(),
            export_name: "public.orders".into(),
            export_family: String::new(),
            started_at: "2026-05-21T12:00:00Z".into(),
            finished_at: "2026-05-21T12:14:33Z".into(),
            status: ManifestStatus::Success,
            source: ManifestSource {
                engine: "postgres".into(),
                schema: Some("public".into()),
                table: Some("orders".into()),
                extraction: None,
            },
            destination: ManifestDestination {
                kind: "gcs".into(),
                uri: "gs://rivet-exports/public.orders/run/".into(),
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

    /// Two tables of one engine are two sources: the identity carries every part the manifest recorded.
    #[test]
    fn a_source_identity_names_the_engine_and_every_recorded_part_of_the_table() {
        let source = |schema: Option<&str>, table: Option<&str>| {
            let mut m = manifest_with_parts(vec![]);
            m.source.schema = schema.map(str::to_string);
            m.source.table = table.map(str::to_string);
            identity_source(&m)
        };
        assert_eq!(
            source(Some("public"), Some("orders")),
            "postgres:public.orders"
        );
        assert_eq!(source(None, Some("orders")), "postgres:orders");
        assert_eq!(source(None, None), "postgres");
        assert_eq!(
            source(Some("public"), None),
            "postgres",
            "a schema without a table names no relation"
        );
        assert_ne!(
            source(Some("public"), Some("orders")),
            source(Some("public"), Some("users")),
            "two tables of one schema must not read as one source"
        );
        assert_ne!(
            source(Some("public"), Some("orders")),
            source(Some("audit"), Some("orders")),
            "the same table name in two schemas must not read as one source"
        );
    }

    /// The legacy fold strips the snapshot-leg infix only when a parent is left to fold to.
    #[test]
    fn a_snapshot_leg_name_folds_to_its_parent_and_never_to_an_empty_family() {
        let leg = format!("orders{SNAPSHOT_LEG_INFIX}public.orders");
        assert_eq!(snapshot_family(&leg), "orders");
        assert_eq!(snapshot_family("orders"), "orders");
        let parentless = format!("{SNAPSHOT_LEG_INFIX}orders");
        assert_eq!(
            snapshot_family(&parentless),
            parentless,
            "an empty family would join every family-less manifest under the prefix"
        );
    }

    #[test]
    fn manifest_version_is_one() {
        assert_eq!(MANIFEST_VERSION, 1);
    }

    #[test]
    fn filenames_are_stable() {
        assert_eq!(MANIFEST_FILENAME, "manifest.json");
        assert_eq!(SUCCESS_FILENAME, "_SUCCESS");
        assert_eq!(QUARANTINE_PREFIX, "_quarantine");
    }

    #[test]
    fn run_unique_manifest_name_sanitizes_and_is_recognised() {
        let n = run_unique_manifest_name("orders_2026-07-13T12:00:00+00:00");
        assert_eq!(n, "manifest-orders_2026-07-13T12-00-00-00-00.json");
        assert!(is_run_unique_manifest_name(&n));
        assert!(!is_run_unique_manifest_name(MANIFEST_FILENAME));
    }

    #[test]
    fn self_consistent_manifest_validates() {
        let m = manifest_with_parts(vec![part(1, 100, 4096), part(2, 200, 8192)]);
        assert_eq!(m.validate_self_consistency(), Ok(()));
    }

    #[test]
    fn rejects_part_count_mismatch() {
        let mut m = manifest_with_parts(vec![part(1, 100, 4096)]);
        m.part_count = 5;
        assert!(matches!(
            m.validate_self_consistency(),
            Err(ManifestInconsistency::PartCountMismatch {
                declared: 5,
                actual: 1
            })
        ));
    }

    #[test]
    fn rejects_row_count_mismatch() {
        let mut m = manifest_with_parts(vec![part(1, 100, 4096)]);
        m.row_count = 999;
        assert!(matches!(
            m.validate_self_consistency(),
            Err(ManifestInconsistency::RowCountMismatch {
                declared: 999,
                actual: 100
            })
        ));
    }

    /// Part rows that overflow the count are refused even where the wrapped sum equals the declared one.
    #[test]
    fn rejects_part_rows_that_overflow_the_count() {
        let mut m = manifest_with_parts(vec![part(1, 1, 1), part(2, 1, 1), part(3, 1, 1)]);
        for (part, rows) in m.parts.iter_mut().zip([i64::MAX, i64::MAX, 7]) {
            part.rows = rows;
        }
        m.row_count = i64::MAX.wrapping_add(i64::MAX).wrapping_add(7);
        assert_eq!(
            m.validate_self_consistency(),
            Err(ManifestInconsistency::RowCountOverflow)
        );
    }

    #[test]
    fn the_next_part_id_stops_at_the_last_one() {
        assert_eq!(part_id_after(0), Ok(1));
        assert_eq!(part_id_after(u32::MAX - 1), Ok(u32::MAX));
        assert_eq!(
            part_id_after(u32::MAX),
            Err(ManifestInconsistency::PartIdsExhausted)
        );
    }

    #[test]
    fn rejects_duplicate_part_id() {
        let m = manifest_with_parts(vec![part(1, 100, 4096), part(1, 200, 8192)]);
        let err = m.validate_self_consistency().unwrap_err();
        assert_eq!(err, ManifestInconsistency::DuplicatePartId(1));
    }

    #[test]
    fn rejects_unsupported_version() {
        let mut m = manifest_with_parts(vec![]);
        m.manifest_version = 999;
        m.part_count = 0;
        m.row_count = 0;
        assert!(matches!(
            m.validate_self_consistency(),
            Err(ManifestInconsistency::UnsupportedVersion {
                found: 999,
                supported: 1
            })
        ));
    }

    #[test]
    fn quarantined_parts_do_not_count_toward_row_or_part_totals() {
        let mut p_q = part(2, 999, 8192);
        p_q.status = PartStatus::Quarantined;
        let m = manifest_with_parts(vec![part(1, 100, 4096), p_q]);

        assert_eq!(m.validate_self_consistency(), Ok(()));
        assert_eq!(m.committed_rows(), Ok(100));
        assert_eq!(m.committed_part_count(), 1);
    }

    #[test]
    fn json_roundtrip_preserves_fields() {
        let m = manifest_with_parts(vec![part(1, 100, 4096), part(2, 200, 8192)]);
        let json = serde_json::to_string_pretty(&m).unwrap();
        let parsed: RunManifest = serde_json::from_str(&json).unwrap();
        assert_eq!(m, parsed);
    }

    #[test]
    fn status_serializes_as_snake_case() {
        let m = manifest_with_parts(vec![]);
        let mut m = m;
        m.part_count = 0;
        m.row_count = 0;
        let json = serde_json::to_string(&m).unwrap();
        assert!(json.contains("\"status\":\"success\""));

        m.status = ManifestStatus::Interrupted;
        let json = serde_json::to_string(&m).unwrap();
        assert!(json.contains("\"status\":\"interrupted\""));
    }

    #[test]
    fn success_marker_body_is_xxh3_prefix_plus_16_hex_plus_newline() {
        let body = success_marker_body(b"some manifest bytes");
        assert!(body.starts_with("xxh3:"), "body = {body:?}");
        assert!(body.ends_with('\n'), "body = {body:?}");
        let trimmed = body.trim_end();
        let hex = &trimmed["xxh3:".len()..];
        assert_eq!(hex.len(), 16, "body = {body:?}");
        assert!(
            hex.chars()
                .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
        );
    }

    #[test]
    fn success_marker_body_is_deterministic_for_same_input() {
        let a = success_marker_body(b"hello");
        let b = success_marker_body(b"hello");
        assert_eq!(a, b);
    }

    #[test]
    fn success_marker_body_differs_for_different_manifest_bytes() {
        let a = success_marker_body(b"manifest one");
        let b = success_marker_body(b"manifest two");
        assert_ne!(a, b);
    }

    #[test]
    fn parse_success_marker_roundtrips_with_writer() {
        let body = success_marker_body(b"some manifest bytes");
        let fp = parse_success_marker(&body).expect("must parse");
        assert!(fp.starts_with("xxh3:"));
        assert_eq!(fp.len(), "xxh3:".len() + 16);
    }

    #[test]
    fn parse_success_marker_rejects_malformed_bodies() {
        assert_eq!(parse_success_marker(""), None);
        assert_eq!(parse_success_marker("\n"), None);
        assert_eq!(parse_success_marker("sha256:0123456789abcdef"), None);
        assert_eq!(parse_success_marker("xxh3:0123\n"), None);
        assert_eq!(parse_success_marker("xxh3:0123456789ABCDEF\n"), None);
        assert_eq!(parse_success_marker("xxh3:zzzzzzzzzzzzzzzz\n"), None);
        assert_eq!(parse_success_marker("0123456789abcdef\n"), None);
        assert_eq!(parse_success_marker("aaa\u{0800}aaaaaaaaaaaaaaa"), None);
    }

    #[test]
    fn parse_success_marker_tolerates_trailing_whitespace() {
        let body = "xxh3:0123456789abcdef\n";
        assert_eq!(parse_success_marker(body), Some("xxh3:0123456789abcdef"));
        let body = "xxh3:0123456789abcdef\r\n";
        assert_eq!(parse_success_marker(body), Some("xxh3:0123456789abcdef"));
    }

    #[test]
    fn unknown_fields_are_ignored_by_reader() {
        let json = r#"{
            "manifest_version": 1,
            "run_id": "r1",
            "export_name": "t",
            "started_at": "2026-01-01T00:00:00Z",
            "finished_at": "2026-01-01T00:01:00Z",
            "status": "success",
            "source": {"engine": "postgres"},
            "destination": {"kind": "local", "uri": "file:///tmp/out/"},
            "format": "parquet",
            "compression": "zstd",
            "schema_fingerprint": "xxh3:0000000000000000",
            "row_count": 0,
            "part_count": 0,
            "parts": [],
            "future_field_added_in_v2": {"nested": true}
        }"#;
        let parsed: RunManifest = serde_json::from_str(json).unwrap();
        assert_eq!(parsed.run_id, "r1");
        assert_eq!(parsed.validate_self_consistency(), Ok(()));
    }

    #[test]
    fn manifest_inconsistency_classifies_to_3() {
        use crate::error::classify_exit;
        let err: anyhow::Error = crate::manifest::ManifestInconsistency::DuplicatePartId(1).into();
        assert_eq!(
            classify_exit(&err),
            3,
            "manifest self-consistency failure is a data-integrity stop"
        );
    }
}

fn default_manifest_mode() -> String {
    "batch".to_string()
}

/// The `schema_fingerprint` of a run with no schema evidence, distinct from any real digest.
pub const SCHEMA_FINGERPRINT_UNAVAILABLE: &str = "xxh3:0000000000000000";

/// Refuse to overwrite a manifest written by the other pipeline shape; a missing, unreadable or mode-less one is allowed.
pub fn guard_manifest_mode(
    dest: &dyn crate::destination::Destination,
    new_mode: &str,
) -> anyhow::Result<()> {
    let Ok(bytes) = dest.read("manifest.json") else {
        return Ok(());
    };
    let Ok(existing) = serde_json::from_slice::<serde_json::Value>(&bytes) else {
        return Ok(());
    };
    let Some(existing_mode) = existing.get("mode").and_then(|m| m.as_str()) else {
        return Ok(());
    };
    if existing_mode != new_mode {
        crate::rivet_bail!(
            crate::error::codes::DEST_PREFIX_MODE_MISMATCH,
            "destination already holds a '{existing_mode}' manifest (run_id {run}); refusing to \
             overwrite it with a '{new_mode}' manifest — a batch export and a CDC export sharing \
             one prefix silently destroy each other's audit trail. Give this export its own \
             prefix (the scaffold now uses exports/<table>/cdc/ for CDC).",
            run = existing
                .get("run_id")
                .and_then(|r| r.as_str())
                .unwrap_or("unknown"),
        );
    }
    Ok(())
}

#[cfg(test)]
mod mode_guard_tests {
    use crate::manifest::{ExtractionMetadata, RunManifest, guard_manifest_mode};

    #[test]
    fn pre_extraction_manifests_parse_with_none() {
        let old = std::fs::read_to_string(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../..")
                .join("tests/fixtures/compat/v0.16/cdc_manifest.json"),
        )
        .expect("compat fixture");
        let m: RunManifest = serde_json::from_str(&old).expect("parses");
        assert!(m.source.extraction.is_none());
    }

    /// A run that does not record where it began is placed by its bounds and the names of its parts, and by nothing less.
    #[test]
    fn a_run_says_where_it_began_or_that_it_is_not_recorded() {
        use crate::manifest::ReadStart::{FirstKey, NotRecorded, PastAnEarlierRun};
        let (start, later) = (
            "o_t_1_keyset_start.parquet",
            "o_t_1_keyset_456fc3181822c68e.csv.gz",
        );
        let (range, split) = (
            "o_t_1_pk_w3_0.parquet",
            "day=1/o_t_1_keyset_start_p0.parquet",
        );
        let named_start = "a_keyset_start.b_t_1_pk_w0_0.parquet";
        let starts = |strategy: &str, low: Option<&str>, parts: &[&str]| {
            let parts: Vec<(&str, i64)> = parts.iter().map(|p| (*p, 1)).collect();
            let mut m = RunManifest::for_test("r", &parts);
            m.source.extraction = Some(ExtractionMetadata {
                strategy: strategy.into(),
                cursor_column: (strategy == "incremental").then(|| "id".into()),
                cursor_type: None,
                cursor_low: low.map(String::from),
                cursor_high: Some("9".into()),
                source_row_count: None,
                from_first_key: None,
            });
            m
        };
        for (strategy, low, parts, want) in [
            ("keyset", Some("1"), &[start, later][..], FirstKey),
            ("keyset", Some("1"), &[later, split], FirstKey),
            ("keyset", Some("1"), &[later], PastAnEarlierRun),
            ("keyset", Some("1"), &[], NotRecorded),
            ("keyset", None, &[], NotRecorded),
            (
                "keyset",
                None,
                &[range, "o_t_1_pk_w0_12_p1.parquet"],
                FirstKey,
            ),
            ("keyset", Some("1"), &[range], NotRecorded),
            ("keyset", Some("1"), &[named_start], NotRecorded),
            ("keyset", None, &[named_start], FirstKey),
            ("keyset", None, &[range, later], NotRecorded),
            ("keyset", None, &["o_t_1_pk_wx_0.parquet"], NotRecorded),
            ("keyset", None, &["o_t_1_w0_keyset0.parquet"], NotRecorded),
            (
                "keyset",
                Some("1"),
                &["o_t_1_keyset_3.parquet"],
                NotRecorded,
            ),
            ("full", None, &[start], NotRecorded),
            ("incremental", None, &[], FirstKey),
            ("incremental", Some("1"), &[start], PastAnEarlierRun),
        ] {
            let mut m = starts(strategy, low, parts);
            assert_eq!(m.read_start(), want, "{strategy} {low:?} {parts:?}");
            for (told, want) in [(true, FirstKey), (false, PastAnEarlierRun)] {
                m.source.extraction.as_mut().unwrap().from_first_key = Some(told);
                assert_eq!(m.read_start(), want, "{strategy} {low:?} {parts:?} {told}");
            }
        }
        let mut lost = starts("keyset", Some("1"), &[start, later]);
        lost.parts[0].status = crate::manifest::PartStatus::Quarantined;
        assert_eq!(
            lost.read_start(),
            PastAnEarlierRun,
            "the first page is not delivered"
        );
        lost.source.extraction = None;
        assert_eq!(lost.read_start(), NotRecorded, "no read recorded");
    }

    #[test]
    fn extraction_roundtrips_and_omits_none_fields() {
        let ex = ExtractionMetadata {
            strategy: "incremental".into(),
            cursor_column: Some("id".into()),
            cursor_type: None,
            cursor_low: Some("1000".into()),
            cursor_high: Some("2000".into()),
            source_row_count: None,
            from_first_key: None,
        };
        let j = serde_json::to_string(&ex).unwrap();
        assert!(!j.contains("cursor_type"), "None fields omitted: {j}");
        assert!(!j.contains("source_row_count"), "{j}");
        assert!(j.contains("\"cursor_low\":\"1000\""), "{j}");
        let back: ExtractionMetadata = serde_json::from_str(&j).unwrap();
        assert_eq!(back, ex);
    }

    #[test]
    fn pre_mode_manifests_default_to_batch() {
        let old = std::fs::read_to_string(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../..")
                .join("tests/fixtures/compat/v0.16/cdc_manifest.json"),
        )
        .expect("compat fixture");
        let m: RunManifest = serde_json::from_str(&old).expect("old manifests parse");
        assert_eq!(m.mode, "batch");
    }

    #[test]
    fn cross_shape_overwrite_is_refused_same_shape_allowed() {
        let d = tempfile::tempdir().unwrap();
        let dest = crate::destination::create_destination(&crate::config::DestinationConfig {
            destination_type: crate::config::DestinationType::Local,
            path: Some(d.path().to_str().unwrap().to_string()),
            ..Default::default()
        })
        .unwrap();
        guard_manifest_mode(dest.as_ref(), "batch").unwrap();
        std::fs::write(
            d.path().join("manifest.json"),
            r#"{"mode":"batch","run_id":"r1"}"#,
        )
        .unwrap();
        guard_manifest_mode(dest.as_ref(), "batch").expect("same shape re-run allowed");
        let err = guard_manifest_mode(dest.as_ref(), "cdc").unwrap_err();
        crate::error::assert_coded(&err, "RIVET_DEST_PREFIX_MODE_MISMATCH", 5);
        let err = err.to_string();
        assert!(err.contains("refusing to"), "loud refusal: {err}");
        assert!(
            err.contains("exports/<table>/cdc/"),
            "carries the recovery: {err}"
        );
        std::fs::write(d.path().join("manifest.json"), r#"{"run_id":"legacy"}"#).unwrap();
        guard_manifest_mode(dest.as_ref(), "cdc").expect("legacy prefixes must keep resuming");
        guard_manifest_mode(dest.as_ref(), "batch").expect("in either direction");
    }
}
