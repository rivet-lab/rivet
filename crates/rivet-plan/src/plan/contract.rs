//! Resolved run contract: strategies, plan struct, and time-window SQL.

use serde::{Deserialize, Serialize};

use crate::config::capability::{EngineCapabilities as _, ProgressIdentity};
use crate::config::{
    CompressionType, DestinationConfig, FormatType, MetaColumns, ParquetConfig, QualityConfig,
    SchemaDriftPolicy, SourceConfig, TimeColumnType,
};
pub use crate::source::cursor_plan::{IncrementalCursorPlan, SettlePlan};
use crate::sql::dialect::SqlEngine;
use crate::sql::{Since, Statement, time_window_sql};
use crate::state::FoundTable;
use crate::tuning::SourceTuning;

/// Run-wide count, per column, of source cells written as NULL because the target type cannot hold them.
#[derive(Debug, Default)]
pub struct NulledCells(std::sync::Mutex<std::collections::BTreeMap<String, u64>>);

impl NulledCells {
    /// Adds `n` cells to `column`.
    pub fn add(&self, column: &str, n: u64) {
        if n > 0 {
            *self
                .0
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .entry(column.to_string())
                .or_default() += n;
        }
    }

    /// The per-column counts, sorted by column name.
    pub fn snapshot(&self) -> Vec<(String, u64)> {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .map(|(c, n)| (c.clone(), *n))
            .collect()
    }
}

/// Parameters for chunked extraction, pre-resolved from config and tuning.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChunkedPlan {
    pub column: String,
    pub chunk_size: usize,
    /// Divide the column range into exactly this many equal chunks.
    pub chunk_count: Option<usize>,
    pub parallel: usize,
    pub by_days: Option<u32>,
    pub checkpoint: bool,
    /// Resolved from `chunk_max_attempts` or `tuning.max_retries + 1`.
    pub max_attempts: u32,
}

/// Parameters for keyset (seek) pagination — the source-safe shape for tables without a single-integer PK (OPT-4).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KeysetPlan {
    pub key_column: String,
    pub chunk_size: usize,
    /// Persist the page's max key after each commit so a **crashed** run resumes from it (crash-recovery).
    #[serde(default)]
    pub checkpoint: bool,
    /// Append-only opt-in (SQL `keyset_incremental`, or Mongo `source.mongo.resume`).
    #[serde(default)]
    pub incremental: bool,
    /// Concurrent `_id`-range workers for a MongoDB parallel read (`export.
    #[serde(default)]
    pub parallel: usize,
    /// The key columns after `key_column` for a composite key, empty for a single-column key.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub key_rest: Vec<String>,
}

impl KeysetPlan {
    /// Whether this export runs the range-worker runner instead of the single seek loop.
    pub fn fans_out(&self) -> bool {
        crate::config::parallel_fans_out(self.parallel)
    }

    /// Every key column in seek order.
    pub fn columns(&self) -> impl Iterator<Item = &str> {
        std::iter::once(self.key_column.as_str()).chain(self.key_rest.iter().map(String::as_str))
    }

    /// What the persisted keyset cursor refers to: the key column, or `tuple(a,b,..)` for a composite key.
    pub fn cursor_identity(&self) -> String {
        if self.key_rest.is_empty() {
            self.key_column.clone()
        } else {
            format!("tuple({})", self.columns().collect::<Vec<_>>().join(","))
        }
    }
}

/// The UTC day a run's time window counts back from, fixed the first time the run asks: every query of the run reads one window.
#[derive(Debug, Default)]
pub struct WindowDay(std::sync::OnceLock<chrono::NaiveDate>);

impl WindowDay {
    /// The day of the run.
    pub fn get(&self) -> chrono::NaiveDate {
        *self.0.get_or_init(|| chrono::Utc::now().date_naive())
    }
}

/// Fully resolved execution plan for a single export.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResolvedRunPlan {
    pub export_name: String,
    /// Run-wide counter of decoded bytes READ from the source (in-memory Arrow batch size, summed by every `ExportSink::on_batch` this run creates).
    #[serde(skip, default)]
    pub bytes_read: std::sync::Arc<std::sync::atomic::AtomicU64>,
    /// Run-wide count of parts this run put at the destination, bumped at the one write seam (`commit::write_part_file`).
    #[serde(skip, default)]
    pub parts_landed: std::sync::Arc<std::sync::atomic::AtomicU64>,
    /// Run-wide per-column count of source cells written as NULL.
    #[serde(skip, default)]
    pub nulled_cells: std::sync::Arc<NulledCells>,
    /// The day the run's time window counts back from.
    #[serde(skip, default)]
    pub window_day: std::sync::Arc<WindowDay>,
    /// The export's declared source table (`table:`), carried VERBATIM.
    pub source_table: Option<String>,
    /// Final query string (params substituted, query_file loaded).
    pub base_query: Statement,
    /// `base_query` before `${...}` substitution, when the two differ.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub query_template: Option<String>,
    /// `base_query` before a `--split` key window or a `partition_by` bucket wraps it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub catalog_query: Option<Statement>,
    /// The URI of `destination` before `{date}`-style substitution, when the two differ.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub destination_written: Option<String>,
    /// This plan is one range sub-export UNIT of a `--pool --split` (#167).
    #[serde(default)]
    pub is_split_unit: bool,
    /// For a `--pool --split` unit: the `(lo, hi]` key window it covers, threaded from the export's `SplitSynth` so `finalize` records it in the manifest.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub split_window: Option<crate::manifest::SplitWindow>,
    /// The warehouse partition this export's rows will land in, when the load declares one on a column.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partition_rollover: Option<crate::plan::rollover::PartitionRollover>,
    /// The paging mode a `mode: chunked` export stands for while its table fits in one chunk and `strategy` is one pass.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub single_pass_of: Option<PagedMode>,
    /// The incarnation of the source collection the run reads, found before the progress claim.
    #[serde(skip)]
    pub collection_incarnation: Option<String>,
    /// The query's tables as the server finds them for the login the run reads as, found before the progress claim.
    #[serde(skip)]
    pub found_tables: Vec<FoundTable>,
    pub strategy: ExtractionStrategy,
    pub format: FormatType,
    pub compression: CompressionType,
    pub compression_level: Option<u32>,
    pub max_file_size_bytes: Option<u64>,
    /// How many finished files of one read are uploaded at once; one when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upload_parallelism: Option<usize>,
    pub skip_empty: bool,
    pub meta_columns: MetaColumns,
    pub destination: DestinationConfig,
    pub quality: Option<QualityConfig>,
    pub tuning: SourceTuning,
    pub validate: bool,
    pub reconcile: bool,
    pub resume: bool,
    /// Integrity depth `--validate` must reach for this export's parts (`exports[].verify`).
    #[serde(default)]
    pub verify: crate::config::VerifyMode,
    /// Source connection parameters — resolved from config at plan time so pipeline functions receive the complete execution contract in a single struct.
    pub source: SourceConfig,
    /// Per-column type overrides parsed from `exports[].columns:` in `rivet.yaml` (roadmap §8).
    pub column_overrides: crate::types::ColumnOverrides,
    /// What to do when structural schema drift is detected (Epic 7).
    pub schema_drift_policy: SchemaDriftPolicy,
    /// Growth-factor threshold for data shape drift warnings (Epic 8).
    pub shape_drift_warn_factor: f64,
    /// Parquet row group tuning (resolved from export config).
    pub parquet: Option<ParquetConfig>,
}

/// A mode that pages a table: the two a `mode: chunked` export resolves to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PagedMode {
    Chunked,
    Keyset,
}

impl PagedMode {
    /// The mode's label, as `ExtractionStrategy::mode_label` gives it.
    pub fn label(self) -> &'static str {
        match self {
            PagedMode::Chunked => "chunked",
            PagedMode::Keyset => "keyset",
        }
    }
}

/// Extraction strategy and all parameters needed to execute it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ExtractionStrategy {
    Snapshot,
    Incremental(IncrementalCursorPlan),
    Chunked(ChunkedPlan),
    Keyset(KeysetPlan),
    TimeWindow {
        column: String,
        column_type: TimeColumnType,
        days_window: u32,
    },
}

impl ResolvedRunPlan {
    /// A connection to the source of this plan that the run kept, or a new one; its every question keeps the plan's limits.
    pub fn connect(
        &self,
        sessions: &crate::access::RunSessions,
    ) -> crate::error::Result<Box<dyn crate::source::Source>> {
        let mut src = sessions.open(&self.source)?;
        src.limit_statements(self.tuning.question_limits())?;
        Ok(src)
    }

    /// A new connection beside the ones the run keeps, for the reason `why`, within the plan's limits.
    pub fn connect_another(
        &self,
        sessions: &crate::access::RunSessions,
        why: crate::access::Another,
    ) -> crate::error::Result<Box<dyn crate::source::Source>> {
        let mut src = sessions.another(&self.source, why)?;
        src.limit_statements(self.tuning.question_limits())?;
        Ok(src)
    }

    /// The SQL dialect of the source this plan reads, refused for a source that speaks no SQL.
    pub fn sql_engine(
        &self,
    ) -> Result<crate::sql::dialect::SqlEngine, crate::sql::dialect::NotSql> {
        crate::sql::dialect::SqlEngine::try_from(self.source.source_type)
    }

    /// The query's tables where they were found: the source's own answer or, on an engine whose URL alone decides it, the URL's database for each name written without one.
    pub(crate) fn tables_found(&self) -> Vec<FoundTable> {
        if self.source.source_type.progress_identity() != ProgressIdentity::Name
            || seeded!("progress-not-bound-to-the-url-database", true, false)
        {
            return self.found_tables.clone();
        }
        let (Ok(engine), Some(database)) = (self.sql_engine(), self.source.database_as_spelled())
        else {
            return Vec::new();
        };
        crate::sql::relations_read(&crate::sql::shared_text(engine, &self.base_query))
            .iter()
            .filter_map(|name| match name.as_slice() {
                [table] => Some(FoundTable::new(&database, None, &table.name, None)),
                _ => None,
            })
            .collect()
    }

    /// The query whose columns this plan delivers, as it was before a `--split` or `partition_by` window hid its table from the source's catalog.
    pub fn typed_query(&self) -> &Statement {
        seeded!(
            "windowed-query-typed-as-wrapped",
            &self.base_query,
            self.catalog_query.as_ref().unwrap_or(&self.base_query)
        )
    }

    /// The stream stored progress belongs to: the relation the query's outermost `FROM` names.
    fn stream(&self) -> String {
        crate::sql::outer_from_relation(&self.base_query).unwrap_or_default()
    }

    /// Whose stored progress this plan reads and writes: the one place the identity is computed.
    pub fn resolve_destination(
        &mut self,
        ctx: &crate::destination::placeholder::PlaceholderContext,
    ) {
        let written = self.destination_written.take();
        let (destination, as_written) = crate::destination::placeholder::resolve_destination(
            std::mem::take(&mut self.destination),
            ctx,
        );
        self.destination = destination;
        self.destination_written = written.or(as_written);
    }

    pub fn progress_key(&self) -> crate::state::ProgressKey {
        crate::state::ProgressKey {
            export_name: self.export_name.clone(),
            source: self.source.state_key(),
            superseded_source: self.source.superseded_state_key(),
            stream: self.stream(),
            schema: self.source.search_path(),
            population: crate::state::population_of(
                crate::sql::row_set(seeded!(
                    "param-value-read-as-a-filter-edit",
                    &*self.base_query,
                    self.query_template.as_deref().unwrap_or(&self.base_query)
                )),
                self.collection_incarnation
                    .clone()
                    .or_else(|| crate::state::incarnation_of_tables(&self.tables_found()))
                    .as_deref(),
            ),
            column: self.strategy.cursor_identity(),
            landing: crate::state::Landing {
                destination: self
                    .destination_written
                    .clone()
                    .unwrap_or_else(|| self.destination.uri()),
                format: self.format.label().into(),
            },
            mode: seeded!(
                "single-pass-of-a-chunked-export-owned-by-full",
                self.strategy.mode_label(),
                self.single_pass_of
                    .map_or(self.strategy.mode_label(), PagedMode::label)
            ),
            continues_high_water: self.strategy.continues_stored_cursor(),
            resumable: self.strategy.is_resumable(),
            shape: self.run_shape(),
        }
    }
}

impl ExtractionStrategy {
    /// The label of a time-window run, whatever its column and days.
    pub const TIME_WINDOW_LABEL: &'static str = "timewindow";

    pub fn mode_label(&self) -> &'static str {
        match self {
            ExtractionStrategy::Snapshot => "full",
            ExtractionStrategy::Incremental(_) => "incremental",
            ExtractionStrategy::Chunked(_) => PagedMode::Chunked.label(),
            ExtractionStrategy::Keyset(_) => PagedMode::Keyset.label(),
            ExtractionStrategy::TimeWindow { .. } => Self::TIME_WINDOW_LABEL,
        }
    }

    /// True for strategies that must load the cursor store before execution.
    pub fn needs_cursor_state(&self) -> bool {
        matches!(self, ExtractionStrategy::Incremental(_))
    }

    /// True for strategies that spawn parallel worker threads during execution.
    pub fn requires_parallel_execution(&self) -> bool {
        matches!(self, ExtractionStrategy::Chunked(cp) if crate::config::parallel_fans_out(cp.parallel))
    }

    /// True for strategies that support crash-resume via a persisted checkpoint.
    pub fn is_resumable(&self) -> bool {
        matches!(self, ExtractionStrategy::Chunked(cp) if cp.checkpoint)
            || matches!(self, ExtractionStrategy::Keyset(kp) if kp.checkpoint)
    }

    /// True when the read is cut into chunks or pages, each of which can be read again alone.
    pub fn reads_in_units(&self) -> bool {
        self.chunk_key().is_some()
    }

    /// The key column that drives chunking: the range/dense `chunk_column`, or the keyset `chunk_by_key`.
    pub fn chunk_key(&self) -> Option<&str> {
        match self {
            ExtractionStrategy::Chunked(cp) => Some(cp.column.as_str()),
            ExtractionStrategy::Keyset(kp) => Some(kp.key_column.as_str()),
            ExtractionStrategy::Snapshot
            | ExtractionStrategy::Incremental(_)
            | ExtractionStrategy::TimeWindow { .. } => None,
        }
    }

    /// What a cursor persisted by this strategy refers to: the incremental cursor or keyset key.
    pub fn cursor_identity(&self) -> Option<String> {
        match self {
            ExtractionStrategy::Incremental(p) => Some(p.cursor_identity()),
            ExtractionStrategy::Keyset(k) => Some(k.cursor_identity()),
            ExtractionStrategy::Snapshot
            | ExtractionStrategy::Chunked(_)
            | ExtractionStrategy::TimeWindow { .. } => None,
        }
    }

    /// Whether a clean run seeks from the stored cursor (incremental, `keyset_incremental`, Mongo `resume`).
    pub fn continues_stored_cursor(&self) -> bool {
        matches!(self, ExtractionStrategy::Incremental(_))
            || matches!(self, ExtractionStrategy::Keyset(kp) if kp.incremental)
    }

    /// Primary cursor column name for incremental exports (`None` for other strategies).
    pub fn cursor_column(&self) -> Option<&str> {
        match self {
            ExtractionStrategy::Incremental(p) => Some(p.primary_column.as_str()),
            ExtractionStrategy::Snapshot
            | ExtractionStrategy::Chunked(_)
            | ExtractionStrategy::Keyset(_)
            | ExtractionStrategy::TimeWindow { .. } => None,
        }
    }

    /// Why `--reconcile` must SKIP the full-source `COUNT(*)` check for this strategy, or `None` when the strategy is a complete snapshot the count should match.
    pub fn reconcile_subset_skip(&self) -> Option<&'static str> {
        match self {
            ExtractionStrategy::Incremental(_) => {
                Some("incremental cursor — pulls only rows past the cursor")
            }
            ExtractionStrategy::Keyset(kp) if kp.incremental => {
                Some("keyset_incremental — pulls only keys past the high-water mark")
            }
            ExtractionStrategy::TimeWindow { .. } => {
                Some("time_window — pulls only the bounded window")
            }
            ExtractionStrategy::Snapshot
            | ExtractionStrategy::Chunked(_)
            | ExtractionStrategy::Keyset(_) => None,
        }
    }

    /// Resolved incremental cursor plan when strategy is incremental.
    pub fn incremental_plan(&self) -> Option<&IncrementalCursorPlan> {
        match self {
            ExtractionStrategy::Incremental(p) => Some(p),
            ExtractionStrategy::Snapshot
            | ExtractionStrategy::Chunked(_)
            | ExtractionStrategy::Keyset(_)
            | ExtractionStrategy::TimeWindow { .. } => None,
        }
    }

    /// Column name used to read the last cursor value from the final Arrow batch (may be synthetic).
    pub fn cursor_extract_column(&self) -> Option<&str> {
        match self {
            ExtractionStrategy::Incremental(p) => Some(p.column_for_storage_extract()),
            ExtractionStrategy::Keyset(k) => Some(k.key_column.as_str()),
            ExtractionStrategy::Snapshot
            | ExtractionStrategy::Chunked(_)
            | ExtractionStrategy::TimeWindow { .. } => None,
        }
    }

    /// Resolve the concrete SQL query for non-chunked strategies; a time window counts back from `today`.
    pub fn resolve_query(
        &self,
        base_query: &Statement,
        source_type: crate::config::SourceType,
        today: chrono::NaiveDate,
    ) -> Option<Statement> {
        match self {
            ExtractionStrategy::Snapshot | ExtractionStrategy::Incremental(_) => {
                Some(base_query.clone())
            }
            ExtractionStrategy::TimeWindow {
                column,
                column_type,
                days_window,
            } => Some(time_window_query(
                base_query,
                column,
                *column_type,
                (today, *days_window),
                SqlEngine::try_from(source_type).ok()?,
            )),
            ExtractionStrategy::Chunked(_) | ExtractionStrategy::Keyset(_) => None,
        }
    }
}

/// Wrap `base_query` with a trailing time-range predicate for `TimeWindow` exports; a source with no SQL dialect is refused.
pub fn build_time_window_query(
    base_query: &Statement,
    time_column: &str,
    time_type: TimeColumnType,
    days_window: u32,
    source_type: crate::config::SourceType,
) -> crate::error::Result<Statement> {
    let engine = SqlEngine::try_from(source_type)?;
    Ok(time_window_query(
        base_query,
        time_column,
        time_type,
        (chrono::Utc::now().date_naive(), days_window),
        engine,
    ))
}

/// The time-window wrap of `base_query` in `engine`'s dialect: the rows from `days_window` days before `today` on.
fn time_window_query(
    base_query: &Statement,
    time_column: &str,
    time_type: TimeColumnType,
    (today, days_window): (chrono::NaiveDate, u32),
    engine: SqlEngine,
) -> Statement {
    let first_day = today
        .checked_sub_days(chrono::Days::new(u64::from(days_window)))
        .unwrap_or(chrono::NaiveDate::MIN);
    let since = match time_type {
        TimeColumnType::Timestamp => Since::Day(first_day),
        TimeColumnType::Unix => {
            let midnight = first_day.and_time(chrono::NaiveTime::MIN).and_utc();
            Since::UnixSeconds(midnight.timestamp())
        }
    };
    time_window_sql(engine, base_query, time_column, since)
}

#[cfg(test)]
mod tests {
    use crate::config::{IncrementalCursorMode, SourceType, TimeColumnType};
    use crate::plan::contract::{
        ChunkedPlan, ExtractionStrategy, KeysetPlan, NulledCells, WindowDay,
        build_time_window_query,
    };
    use crate::source::cursor_plan::IncrementalCursorPlan;
    use crate::sql::Since;

    #[test]
    fn nulled_cells_record_a_positive_count_and_ignore_a_zero_one() {
        let cells = NulledCells::default();
        cells.add("none", 0);
        assert!(cells.snapshot().is_empty(), "a zero count leaves no entry");
        cells.add("d", 1);
        cells.add("d", 2);
        assert_eq!(cells.snapshot(), vec![("d".to_string(), 3)]);
    }

    #[test]
    fn snapshot_strategy_contracts() {
        let s = ExtractionStrategy::Snapshot;
        assert!(!s.needs_cursor_state());
        assert!(!s.is_resumable());
        assert!(s.cursor_column().is_none());
        let q = s
            .resolve_query(
                &crate::sql::Statement::in_test("SELECT 1"),
                SourceType::Postgres,
                chrono::NaiveDate::MIN,
            )
            .unwrap();
        assert_eq!(q, "SELECT 1");
    }

    #[test]
    fn only_strategies_a_clean_run_resumes_continue_the_stored_cursor() {
        let keyset = |incremental| {
            ExtractionStrategy::Keyset(KeysetPlan {
                key_column: "id".into(),
                chunk_size: 1000,
                checkpoint: true,
                incremental,
                parallel: 1,
                key_rest: Vec::new(),
            })
        };
        let incremental = ExtractionStrategy::Incremental(IncrementalCursorPlan {
            primary_column: "updated_at".into(),
            fallback_column: None,
            mode: IncrementalCursorMode::SingleColumn,
            settle: None,
        });
        assert!(incremental.continues_stored_cursor());
        assert!(keyset(true).continues_stored_cursor());
        assert!(
            !keyset(false).continues_stored_cursor(),
            "a crash-recovery keyset clears the stale high-water at a fresh start"
        );
        assert!(!ExtractionStrategy::Snapshot.continues_stored_cursor());
    }

    #[test]
    fn reconcile_subset_skip_covers_every_delta_strategy() {
        let keyset = |incremental| {
            ExtractionStrategy::Keyset(KeysetPlan {
                key_column: "id".into(),
                chunk_size: 1000,
                checkpoint: true,
                incremental,
                parallel: 1,
                key_rest: Vec::new(),
            })
        };
        assert!(
            keyset(true).reconcile_subset_skip().is_some(),
            "keyset_incremental pulls only new keys — reconcile must skip"
        );
        assert!(
            keyset(false).reconcile_subset_skip().is_none(),
            "plain keyset is a FULL pass — reconcile applies"
        );
        assert!(
            ExtractionStrategy::TimeWindow {
                column: "d".into(),
                column_type: TimeColumnType::Timestamp,
                days_window: 7,
            }
            .reconcile_subset_skip()
            .is_some()
        );
        assert!(
            ExtractionStrategy::Incremental(IncrementalCursorPlan {
                primary_column: "updated_at".into(),
                fallback_column: None,
                mode: IncrementalCursorMode::SingleColumn,
                settle: None,
            })
            .reconcile_subset_skip()
            .is_some()
        );
        assert!(
            ExtractionStrategy::Snapshot
                .reconcile_subset_skip()
                .is_none(),
            "a full snapshot must be reconciled"
        );
    }

    #[test]
    fn incremental_strategy_contracts() {
        let s = ExtractionStrategy::Incremental(IncrementalCursorPlan {
            primary_column: "updated_at".into(),
            fallback_column: None,
            mode: IncrementalCursorMode::SingleColumn,
            settle: None,
        });
        assert!(s.needs_cursor_state());
        assert!(!s.is_resumable());
        assert_eq!(s.cursor_column(), Some("updated_at"));
        assert_eq!(s.cursor_extract_column(), Some("updated_at"));
        let q = s
            .resolve_query(
                &crate::sql::Statement::in_test("SELECT * FROM orders"),
                SourceType::Postgres,
                chrono::NaiveDate::MIN,
            )
            .unwrap();
        assert_eq!(q, "SELECT * FROM orders");
    }

    #[test]
    fn chunked_without_checkpoint_contracts() {
        let s = ExtractionStrategy::Chunked(ChunkedPlan {
            column: "id".into(),
            chunk_size: 10_000,
            chunk_count: None,
            parallel: 1,
            by_days: None,
            checkpoint: false,
            max_attempts: 3,
        });
        assert!(!s.needs_cursor_state());
        assert!(!s.is_resumable());
        assert!(s.cursor_column().is_none());
        assert!(
            s.resolve_query(
                &crate::sql::Statement::in_test("SELECT 1"),
                SourceType::Postgres,
                chrono::NaiveDate::MIN,
            )
            .is_none()
        );
    }

    #[test]
    fn chunked_with_checkpoint_is_resumable() {
        let s = ExtractionStrategy::Chunked(ChunkedPlan {
            column: "id".into(),
            chunk_size: 10_000,
            chunk_count: None,
            parallel: 1,
            by_days: None,
            checkpoint: true,
            max_attempts: 3,
        });
        assert!(s.is_resumable());
        assert!(
            s.resolve_query(
                &crate::sql::Statement::in_test("SELECT 1"),
                SourceType::Postgres,
                chrono::NaiveDate::MIN,
            )
            .is_none()
        );
    }

    #[test]
    fn time_window_strategy_contracts() {
        let s = ExtractionStrategy::TimeWindow {
            column: "created_at".into(),
            column_type: TimeColumnType::Timestamp,
            days_window: 7,
        };
        assert!(!s.needs_cursor_state());
        assert!(!s.is_resumable());
        assert!(s.cursor_column().is_none());
        let q = s
            .resolve_query(
                &crate::sql::Statement::in_test("SELECT * FROM events"),
                SourceType::Postgres,
                WindowDay::default().get(),
            )
            .unwrap();
        assert!(q.contains("_rivet WHERE"));
        assert!(q.contains("\"created_at\" >="));
    }

    #[test]
    fn build_time_window_query_timestamp() {
        let q = build_time_window_query(
            &crate::sql::Statement::in_test("SELECT * FROM events"),
            "created_at",
            TimeColumnType::Timestamp,
            7,
            SourceType::Postgres,
        )
        .unwrap();
        assert!(q.contains("\"created_at\" >= '"), "got: {}", q);
        assert!(q.contains("_rivet WHERE"));
    }

    /// The window starts at a day, compared with it as the dialect compares an open window.
    #[test]
    fn a_time_window_starts_at_the_day_the_dialect_compares() {
        let base = &crate::sql::Statement::in_test("SELECT * FROM events");
        for source in SourceType::ALL {
            let Ok(engine) = crate::sql::dialect::SqlEngine::try_from(source) else {
                continue;
            };
            let opens = || {
                let first = (chrono::Utc::now() - chrono::Duration::days(7)).date_naive();
                crate::sql::time_window_sql(engine, base, "at", Since::Day(first))
            };
            let before = opens();
            let days = TimeColumnType::Timestamp;
            let q = build_time_window_query(base, "at", days, 7, source).unwrap();
            let held = [before, opens()].contains(&q);
            assert!(held, "{q}");
        }
    }

    #[test]
    fn build_time_window_query_unix() {
        let q = build_time_window_query(
            &crate::sql::Statement::in_test("SELECT * FROM events"),
            "ts",
            TimeColumnType::Unix,
            30,
            SourceType::Postgres,
        )
        .unwrap();
        assert!(q.contains("\"ts\" >= "), "got: {}", q);
        assert!(
            !q.contains('\''),
            "unix should not have value quotes, got: {}",
            q
        );
    }
}
