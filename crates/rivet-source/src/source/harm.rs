//! The counters a source is read for around a run, and how its engine tells of temporary files.

/// What the server counted up to now.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HarmCounters {
    /// Each counter under the name it is recorded by.
    pub named: Vec<(String, i64)>,
    /// The bytes queries wrote to temporary files, on an engine that counts them.
    pub temp_spill: Option<TempSpill>,
}

impl From<Vec<(String, i64)>> for HarmCounters {
    fn from(named: Vec<(String, i64)>) -> Self {
        Self {
            named,
            temp_spill: None,
        }
    }
}

/// Bytes written to temporary files, with the words of the engine that counted them.
#[derive(Debug, Clone, Copy)]
pub struct TempSpill {
    pub bytes: i64,
    pub words: &'static SpillWords,
}

impl PartialEq for TempSpill {
    fn eq(&self, other: &Self) -> bool {
        self.bytes == other.bytes && std::ptr::eq(self.words, other.words)
    }
}

impl Eq for TempSpill {}

/// How an engine tells an operator of a temporary-file spill.
#[derive(Debug)]
pub struct SpillWords {
    /// The label of the run summary's row.
    pub summary_row: &'static str,
    /// What the summary's row adds to a large spill.
    pub large: &'static str,
    /// The label of the run report's line.
    pub report_line: &'static str,
    /// The warning of an export that spilled this many MB, beside other exports or alone.
    pub warning: fn(export: &str, mb: f64, beside_others: bool) -> String,
}

/// The words of an engine no test needs to tell apart.
#[cfg(any(test, feature = "testkit"))]
pub static TEST_SPILL_WORDS: SpillWords = SpillWords {
    summary_row: "test spill",
    large: "too large",
    report_line: "Test spill",
    warning: |export, mb, beside_others| format!("{export}: {mb:.1} MB, {beside_others}"),
};
