//! The per-export diagnostic `check` reports and `plan` explains.

use serde::Serialize;

/// Serializes lowercase ("efficient"/"acceptable"/"degraded"/"unsafe") so `rivet check --json` consumers (CI gates, orchestrators) match on a stable, case-insensitive token rather than the SHOUTING `Display` form used in the human-readable table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum HealthVerdict {
    Efficient,
    Acceptable,
    Degraded,
    Unsafe,
}

impl std::fmt::Display for HealthVerdict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Efficient => write!(f, "EFFICIENT"),
            Self::Acceptable => write!(f, "ACCEPTABLE"),
            Self::Degraded => write!(f, "DEGRADED"),
            Self::Unsafe => write!(f, "UNSAFE"),
        }
    }
}

/// Where the row figure of a diagnostic comes from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RowSource {
    /// The catalog of the source.
    Catalog,
    /// A successful run of this date.
    Measured(chrono::NaiveDate),
    /// The catalog, over a run of this date that is too old and too far from it.
    CatalogOverStale(chrono::NaiveDate),
}

impl std::fmt::Display for RowSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Catalog => f.write_str("catalog estimate"),
            Self::Measured(on) => write!(f, "measured {on}"),
            Self::CatalogOverStale(on) => write!(
                f,
                "catalog estimate — a measured figure from {on} was set aside as stale \
                 (>{}d old) and >2× divergent",
                crate::plan::analysis::ACTUALS_STALE_DAYS
            ),
        }
    }
}

/// What `check` measured and recommends for one export.
pub struct ExportDiagnostic {
    pub export_name: String,
    pub strategy: String,
    pub mode: String,
    pub cursor_column: Option<String>,
    pub row_estimate: Option<i64>,
    /// WHERE the row figure came from (#149), once the overlay of measured rows has run.
    pub row_source: Option<RowSource>,
    /// Average bytes per row from catalog/plan stats (PG EXPLAIN `width`, MSSQL `dm_db_partition_stats` pages/row).
    pub avg_row_bytes: Option<i64>,
    pub cursor_min: Option<String>,
    pub cursor_max: Option<String>,
    pub scan_type: Option<String>,
    pub uses_index: bool,
    pub verdict: HealthVerdict,
    pub recommended_parallel: (u32, &'static str),
    pub warnings: Vec<Warning>,
    pub suggestion: Option<String>,
    /// The three `collect_warnings` inputs NOT otherwise on the diagnostic.
    pub chunk_min: Option<String>,
    pub chunk_max: Option<String>,
    pub db_max_connections: Option<u32>,
}

impl Serialize for ExportDiagnostic {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeMap;

        #[derive(Serialize)]
        struct RecommendedParallel {
            level: u32,
            reason: &'static str,
        }
        #[derive(Serialize)]
        struct Capabilities {
            uses_index: bool,
            has_cursor: bool,
            can_parallel: bool,
        }

        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry("export_name", &self.export_name)?;
        map.serialize_entry("strategy", &self.strategy)?;
        map.serialize_entry("mode", &self.mode)?;
        if let Some(v) = &self.cursor_column {
            map.serialize_entry("cursor_column", v)?;
        }
        if let Some(v) = &self.row_estimate {
            map.serialize_entry("row_estimate", v)?;
            if let Some(src) = &self.row_source {
                map.serialize_entry("row_source", &src.to_string())?;
            }
        }
        if let Some(v) = &self.avg_row_bytes {
            map.serialize_entry("avg_row_bytes", v)?;
        }
        if let Some(v) = &self.cursor_min {
            map.serialize_entry("cursor_min", v)?;
        }
        if let Some(v) = &self.cursor_max {
            map.serialize_entry("cursor_max", v)?;
        }
        if let Some(v) = &self.scan_type {
            map.serialize_entry("scan_type", v)?;
        }
        map.serialize_entry("uses_index", &self.uses_index)?;
        map.serialize_entry("verdict", &self.verdict)?;
        map.serialize_entry(
            "recommended_parallel",
            &RecommendedParallel {
                level: self.recommended_parallel.0,
                reason: self.recommended_parallel.1,
            },
        )?;
        map.serialize_entry("warnings", &self.warnings)?;
        if let Some(v) = &self.suggestion {
            map.serialize_entry("suggestion", v)?;
        }
        map.serialize_entry(
            "capabilities",
            &Capabilities {
                uses_index: self.uses_index,
                has_cursor: self.cursor_column.is_some(),
                can_parallel: self.recommended_parallel.0 > 1,
            },
        )?;
        map.end()
    }
}

/// How serious a preflight `check` warning is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Severity {
    Low,
    Medium,
    High,
}

impl Severity {
    /// Upper-case label for the text render (`[HIGH]`).
    pub fn label(self) -> &'static str {
        match self {
            Severity::Low => "LOW",
            Severity::Medium => "MEDIUM",
            Severity::High => "HIGH",
        }
    }
}

/// The preflight check a warning comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WarnedBy {
    ConnectionLimit,
    SparseRange,
    OversizedChunk,
    DenseSurrogate,
    ParallelMemory,
    MissingCheckpoint,
}

impl WarnedBy {
    /// How serious a warning of this check is.
    fn severity(self) -> Severity {
        match self {
            WarnedBy::ConnectionLimit | WarnedBy::ParallelMemory => Severity::High,
            WarnedBy::SparseRange | WarnedBy::OversizedChunk | WarnedBy::MissingCheckpoint => {
                Severity::Medium
            }
            WarnedBy::DenseSurrogate => Severity::Low,
        }
    }
}

/// A preflight `check` warning with its severity.
#[derive(Debug, Clone, serde::Serialize)]
pub struct Warning {
    /// The check that raised it, for a reader that decides by it; the reports print the other two.
    #[serde(skip)]
    pub by: WarnedBy,
    pub severity: Severity,
    pub message: String,
}

impl Warning {
    /// The warning `message` of the check `by`.
    pub fn new(by: WarnedBy, message: String) -> Self {
        Self {
            by,
            severity: by.severity(),
            message,
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::plan::diagnostic::{ExportDiagnostic, HealthVerdict};
    use serde_json::json;

    /// A minimal diagnostic whose parallel level is the only varying input.
    fn diagnostic(level: u32) -> ExportDiagnostic {
        ExportDiagnostic {
            export_name: "orders".into(),
            strategy: "snapshot".into(),
            mode: "full".into(),
            cursor_column: None,
            row_estimate: None,
            row_source: None,
            avg_row_bytes: None,
            cursor_min: None,
            cursor_max: None,
            scan_type: None,
            uses_index: false,
            verdict: HealthVerdict::Efficient,
            recommended_parallel: (level, "why"),
            warnings: Vec::new(),
            suggestion: None,
            chunk_min: None,
            chunk_max: None,
            db_max_connections: None,
        }
    }

    /// Every verdict renders its upper-case table label.
    #[test]
    fn health_verdict_display_is_the_upper_case_label() {
        assert_eq!(HealthVerdict::Efficient.to_string(), "EFFICIENT");
        assert_eq!(HealthVerdict::Acceptable.to_string(), "ACCEPTABLE");
        assert_eq!(HealthVerdict::Degraded.to_string(), "DEGRADED");
        assert_eq!(HealthVerdict::Unsafe.to_string(), "UNSAFE");
    }

    /// `can_parallel` is false at levels 0 and 1 and true above 1; the whole document is pinned.
    #[test]
    fn export_diagnostic_json_pins_can_parallel_on_both_sides_of_one() {
        for (level, can_parallel) in [(0, false), (1, false), (2, true), (8, true)] {
            let want = json!({
                "export_name": "orders",
                "strategy": "snapshot",
                "mode": "full",
                "uses_index": false,
                "verdict": "efficient",
                "recommended_parallel": {"level": level, "reason": "why"},
                "warnings": [],
                "capabilities": {
                    "uses_index": false,
                    "has_cursor": false,
                    "can_parallel": can_parallel,
                },
            });
            let got = serde_json::to_value(diagnostic(level)).unwrap();
            assert_eq!(got, want, "level {level}");
        }
    }
}
