//! One export's effective load settings from the config alone: mode, layout, partition, delete flag.

use crate::config::capability::EngineCapabilities as _;
use crate::config::load::{BaseSupport, LoadSection, PartitionSpec};

/// Source primary keys `rivet run` recorded, by `(export, unit)`.
pub type RecordedKeys = std::collections::HashMap<(String, Option<String>), Vec<String>>;

crate::engine::enum_with_all! {
    /// Which load strategy an export's `mode` maps to.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum LoadMode {
        Full,
        Incremental,
        Cdc,
    }
}

/// How a CDC export's tables are laid out in the warehouse.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CdcLayout {
    /// Baseline and changes in one `<table>__changes` log.
    #[default]
    LogAndView,
    /// `<table>` is a physical base (source schema + `__is_deleted`) the baseline legs overwrite.
    BaseAndBuffer,
}

impl CdcLayout {
    /// The `<table>__changes` log is a disposable per-cycle buffer.
    pub fn log_is_disposable(self) -> bool {
        matches!(self, CdcLayout::BaseAndBuffer)
    }

    /// `rivet compact` has something to merge for this layout.
    pub fn compacts(self) -> bool {
        matches!(self, CdcLayout::BaseAndBuffer)
    }
}

impl LoadMode {
    /// The ledger's `mode` discriminator (the `load_run.mode` column).
    pub fn ledger_str(self) -> &'static str {
        match self {
            LoadMode::Full => "full",
            LoadMode::Incremental => "incremental",
            LoadMode::Cdc => "cdc",
        }
    }

    /// How an export in this mode delivers again the rows a lost or damaged file held; `then` is what follows the run.
    pub fn delivers_again(self, then: &str) -> String {
        let mode = seeded!("way-out-blind-to-the-mode", LoadMode::Full, self);
        match mode {
            LoadMode::Full => format!(
                "run `rivet run` again (a `mode: time_window` export reads only its last days, so \
                 first set `days_window` wide enough to reach the lost rows){then}"
            ),
            LoadMode::Incremental => format!(
                "this export reads only the rows past its stored cursor, so set a new \
                 `destination.prefix` (`path` for a local one; the lost run can stay selected under \
                 the old one), run \
                 `rivet state reset -c <config> --export <name>`, then `rivet run`{then} (the \
                 whole table is delivered again and lands beside the rows already loaded; a load \
                 keyed on `pk:` serves one row per key)"
            ),
            LoadMode::Cdc => format!(
                "the lost change events cannot be read again from the source, so take a new \
                 baseline: set a new `destination.prefix` (`path` for a local one) for this export, \
                 not one inside the old one, and keep its `cdc.backfill:` (an export without one needs `cdc.initial: \
                 snapshot`), then `rivet run`{then}; a baseline holds no deletes, so if rows were \
                 deleted at the source, TRUNCATE `<table>__changes`, if it exists, before that load"
            ),
        }
    }
}

/// The warehouse layout of one export: a `backfill:` stream keeps a physical base and a disposable change buffer.
pub fn load_mode_of(
    config: &crate::config::Config,
    export: &crate::config::ExportConfig,
) -> LoadMode {
    use crate::config::ExportMode;
    match export.mode {
        ExportMode::Cdc => LoadMode::Cdc,
        ExportMode::Incremental => LoadMode::Incremental,
        ExportMode::Full | ExportMode::Chunked
            if seeded!(
                "delta-run-loaded-as-overwrite",
                false,
                continued_key(config, export).is_some()
            ) =>
        {
            LoadMode::Incremental
        }
        ExportMode::Full => LoadMode::Full,
        ExportMode::Chunked => LoadMode::Full,
        ExportMode::TimeWindow => LoadMode::Full,
    }
}

/// One export's effective load settings (see [`LoadSection::overlay`]).
pub(crate) fn overlay(
    section: &LoadSection,
    export: &crate::config::ExportConfig,
    table: Option<&str>,
) -> LoadSection {
    section.overlay(export, table)
}

use crate::config::load::effective_load;

/// Whether THIS export's base carries the delete flag, from the config alone.
pub fn resolved_deleted_flag(
    config: &crate::config::Config,
    export: &crate::config::ExportConfig,
    table: Option<&str>,
) -> bool {
    effective_load(config, export, table)
        .and_then(|eff| eff.deleted_flag)
        .unwrap_or(matches!(load_mode_of(config, export), LoadMode::Cdc))
}

/// This export's effective warehouse partition.
pub fn resolved_partition(
    config: &crate::config::Config,
    export: &crate::config::ExportConfig,
    table: Option<&str>,
) -> Option<PartitionSpec> {
    effective_load(config, export, table).and_then(|eff| eff.partition)
}

/// Where THIS export's current state will live.
pub fn resolved_layout(
    config: &crate::config::Config,
    export: &crate::config::ExportConfig,
    table: Option<&str>,
) -> CdcLayout {
    let eff = effective_load(config, export, table);
    let choice = eff.as_ref().and_then(|eff| eff.layout);
    let support = eff
        .as_ref()
        .map_or(BaseSupport::Never, |l| l.target.base_support());
    cdc_layout(export, load_mode_of(config, export), choice, support)
}

pub(crate) fn cdc_layout(
    export: &crate::config::ExportConfig,
    mode: LoadMode,
    choice: Option<crate::config::load::LayoutChoice>,
    support: BaseSupport,
) -> CdcLayout {
    use crate::config::load::LayoutChoice;
    match (mode, choice) {
        (LoadMode::Full, _) => CdcLayout::LogAndView,
        (_, Some(LayoutChoice::BaseBuffer)) if support != BaseSupport::Never => {
            CdcLayout::BaseAndBuffer
        }
        (_, None)
            if seeded!("snowflake-base-buffer-not-the-default", false, true)
                && support == BaseSupport::Default =>
        {
            CdcLayout::BaseAndBuffer
        }
        (LoadMode::Cdc, None) if support == BaseSupport::Derived => {
            match export.cdc.as_ref().and_then(|c| c.backfill.as_ref()) {
                Some(_) => CdcLayout::BaseAndBuffer,
                None => CdcLayout::LogAndView,
            }
        }
        _ => CdcLayout::LogAndView,
    }
}

/// The key a clean re-run continues past (SQL `keyset_incremental`, Mongo `source.mongo.resume`), or `None` when every run reads the whole range.
pub fn continued_key<'a>(
    config: &'a crate::config::Config,
    export: &'a crate::config::ExportConfig,
) -> Option<&'a str> {
    match export.mode {
        crate::config::ExportMode::Chunked => keyset_continued_key(export),
        crate::config::ExportMode::Full => config
            .source
            .source_type
            .honoured_mongo_options(config.source.mongo.as_ref())
            .filter(|m| m.resume && m.page_size.is_some())
            .map(|_| "_id"),
        crate::config::ExportMode::Incremental
        | crate::config::ExportMode::TimeWindow
        | crate::config::ExportMode::Cdc => None,
    }
}

/// The key a `keyset_incremental` export continues past: the config-free half of [`continued_key`].
pub fn keyset_continued_key(export: &crate::config::ExportConfig) -> Option<&str> {
    export
        .chunk_key_lead()
        .filter(|_| export.keyset_incremental)
}

#[cfg(test)]
mod tests {
    use crate::config::load::BaseSupport;
    use crate::load_settings::{
        CdcLayout, LoadMode, cdc_layout, continued_key, load_mode_of, resolved_deleted_flag,
        resolved_layout, resolved_partition,
    };

    #[test]
    fn ledger_str_names_each_mode_stably() {
        assert_eq!(LoadMode::Full.ledger_str(), "full");
        assert_eq!(LoadMode::Incremental.ledger_str(), "incremental");
        assert_eq!(LoadMode::Cdc.ledger_str(), "cdc");
    }

    /// Only an engine that honours `source.mongo:` continues a `full` export, and only when the block pages and resumes.
    #[test]
    fn a_full_export_continues_by_id_only_where_the_paged_resume_is_honoured() {
        use crate::config::SourceType;
        let continued = |engine: SourceType, block: &str| {
            let yaml = format!(
                "source:\n  type: {}\n  url_env: DB_URL\n{block}exports:\n  - name: t\n    \
                 table: t\n    mode: full\n    format: parquet\n    \
                 destination: {{ type: local, path: /tmp/t }}\n",
                engine.key_name()
            );
            let cfg = serde_yaml_ng::from_str::<crate::config::Config>(&yaml).expect("a config");
            continued_key(&cfg, &cfg.exports[0]).map(str::to_string)
        };
        for (block, want) in [
            (
                "  mongo: { page_size: 10, resume: true }\n",
                vec![(SourceType::Mongo, "_id".to_string())],
            ),
            ("  mongo: { page_size: 10 }\n", vec![]),
            ("  mongo: { resume: true }\n", vec![]),
            ("", vec![]),
        ] {
            let got: Vec<_> = SourceType::ALL
                .into_iter()
                .filter_map(|e| Some((e, continued(e, block)?)))
                .collect();
            assert_eq!(got, want, "{block:?}");
        }
    }

    /// Where the current state will live, resolved from the CONFIG alone.
    #[test]
    fn the_resolved_layout_composes_the_section_and_the_export_override() {
        let cfg = |load: &str, export_extra: &str, mode: &str| {
            let yaml = format!(
                "source:\n  type: mysql\n  url_env: DB_URL\nexports:\n  - name: t\n    \
                 table: t\n    mode: {mode}\n    cursor_column: updated_at\n    \
                 format: parquet\n    destination: {{ type: local, path: /tmp/t }}\n{export_extra}\
                 load:\n  target: bigquery\n  project: p\n  dataset: d\n{load}"
            );
            serde_yaml_ng::from_str::<crate::config::Config>(&yaml).expect("a config")
        };

        let written = cfg("  layout: base_buffer\n", "", "incremental");
        assert_eq!(
            resolved_layout(&written, &written.exports[0], None),
            CdcLayout::BaseAndBuffer,
            "an ordinary incremental export asks for a base by name"
        );

        let unwritten = cfg("", "", "incremental");
        assert_eq!(
            resolved_layout(&unwritten, &unwritten.exports[0], None),
            CdcLayout::LogAndView,
            "unwritten keeps the changelog and its view"
        );

        let overridden = cfg(
            "  layout: base_buffer\n",
            "    load:\n      layout: log_view\n",
            "incremental",
        );
        assert_eq!(
            resolved_layout(&overridden, &overridden.exports[0], None),
            CdcLayout::LogAndView,
            "the export's own block layers over the section"
        );

        let full = cfg("  layout: base_buffer\n", "", "full");
        assert_eq!(
            resolved_layout(&full, &full.exports[0], None),
            CdcLayout::LogAndView,
            "a full load overwrites its table; the key means nothing there"
        );
    }

    /// A stream with a `backfill:` on a warehouse without `rivet compact` (ClickHouse) keeps the changelog and its view.
    #[test]
    fn a_warehouse_without_compact_keeps_the_changelog_and_its_view() {
        let cfg = serde_yaml_ng::from_str::<crate::config::Config>(
            "source:\n  type: postgres\n  url: postgresql://localhost/db\nexports:\n\
             \x20 - name: t\n    table: t\n    mode: cdc\n    format: parquet\n\
             \x20   cdc: { backfill: auto, checkpoint: ./t.ckpt }\n\
             \x20   destination: { type: gcs, bucket: b, prefix: t/ }\n\
             load:\n  target: clickhouse\n  url: \"http://localhost:8123\"\n  database: d\n  user: u\n\
             \x20 password_env: CH_PW\n",
        )
        .expect("a config");
        assert_eq!(
            resolved_layout(&cfg, &cfg.exports[0], None),
            CdcLayout::LogAndView
        );
    }

    /// Whether the base carries `__is_deleted`.
    #[test]
    fn the_delete_flag_defaults_on_for_a_stream_and_off_for_a_query() {
        let cfg = |load: &str, mode: &str| {
            let yaml = format!(
                "source:\n  type: mysql\n  url_env: DB_URL\nexports:\n  - name: t\n    \
                 table: t\n    mode: {mode}\n    cursor_column: updated_at\n    \
                 format: parquet\n    destination: {{ type: local, path: /tmp/t }}\n\
                 load:\n  target: bigquery\n  project: p\n  dataset: d\n{load}"
            );
            serde_yaml_ng::from_str::<crate::config::Config>(&yaml).expect("a config")
        };
        let q = cfg("", "incremental");
        assert!(
            !resolved_deleted_flag(&q, &q.exports[0], None),
            "a query cannot express a delete — no column by default"
        );
        let s = cfg("", "cdc");
        assert!(
            resolved_deleted_flag(&s, &s.exports[0], None),
            "a stream can, and its base keeps the flag"
        );
        let asked = cfg("  deleted_flag: true\n", "incremental");
        assert!(
            resolved_deleted_flag(&asked, &asked.exports[0], None),
            "written, the key decides"
        );
        let refused = cfg("  deleted_flag: false\n", "cdc");
        assert!(
            !resolved_deleted_flag(&refused, &refused.exports[0], None),
            "and it decides against a stream too"
        );
    }

    /// A multiplex stream's `load.tables.<name>` block must reach the EXTRACT, not only the load plan.
    #[test]
    fn a_per_table_override_reaches_the_extract_not_only_the_load_plan() {
        let cfg = crate::config::Config::from_yaml(
            r#"
source:
  type: mysql
  url: "mysql://localhost/test"
exports:
  - name: cdc
    tables: [orders, customers]
    mode: cdc
    format: parquet
    cdc:
      checkpoint: ./cdc.ckpt
      initial: snapshot
    destination:
      type: gcs
      bucket: b
      prefix: cdc/
    load:
      deleted_flag: true
      partition: { column: created_at, granularity: day }
      tables:
        customers: { deleted_flag: false, partition: none }
load:
  target: bigquery
  project: p
  dataset: d
"#,
        )
        .expect("a multiplex config");
        let export = &cfg.exports[0];

        assert!(
            resolved_deleted_flag(&cfg, export, Some("orders")),
            "a table with no block of its own keeps the export's answer"
        );
        assert!(
            !resolved_deleted_flag(&cfg, export, Some("customers")),
            "its own block decides — this is what the load plan already honoured"
        );
        assert!(
            resolved_deleted_flag(&cfg, export, None),
            "asked for the export as a whole, the export-level answer stands"
        );

        assert!(
            resolved_partition(&cfg, export, Some("orders")).is_some(),
            "the stream's default partition applies to a table without a block"
        );
        assert!(
            resolved_partition(&cfg, export, Some("customers")).is_none(),
            "`partition: none` clears the inherited one for that table only"
        );
    }

    /// The partition the WRITER budgets each part against, resolved from the config alone.
    #[test]
    fn the_resolved_partition_composes_the_section_and_the_export_override() {
        let cfg = |load: &str, export_extra: &str| {
            let yaml = format!(
                "source:\n  type: mysql\n  url_env: DB_URL\nexports:\n  - name: t\n    \
                 table: t\n    mode: incremental\n    cursor_column: updated_at\n    \
                 format: parquet\n    destination: {{ type: local, path: /tmp/t }}\n{export_extra}\
                 load:\n  target: bigquery\n  project: p\n  dataset: d\n{load}"
            );
            serde_yaml_ng::from_str::<crate::config::Config>(&yaml).expect("a config")
        };

        let none = cfg("", "");
        assert!(
            resolved_partition(&none, &none.exports[0], None).is_none(),
            "no `partition:` anywhere leaves the part sizing to max_file_size alone"
        );

        let shared = cfg(
            "  partition: { column: created_at, granularity: day }\n",
            "",
        );
        let spec = resolved_partition(&shared, &shared.exports[0], None)
            .expect("the section's partition applies to every export");
        assert_eq!(spec.form.column(), Some("created_at"));

        let overridden = cfg(
            "  partition: { column: created_at, granularity: day }\n",
            "    load:\n      partition: { column: made_at, granularity: month }\n",
        );
        let spec = resolved_partition(&overridden, &overridden.exports[0], None)
            .expect("the export's own block layers over the section");
        assert_eq!(spec.form.column(), Some("made_at"));

        let cleared = cfg(
            "  partition: { column: created_at, granularity: day }\n",
            "    load:\n      partition: none\n",
        );
        assert!(
            resolved_partition(&cleared, &cleared.exports[0], None).is_none(),
            "`none` clears an inherited partition rather than inheriting it"
        );
    }

    /// On Snowflake every incremental and CDC export is base+buffer unless `log_view` is written.
    #[test]
    fn snowflake_takes_a_base_unless_log_view_is_written() {
        use crate::config::load::LayoutChoice;
        let plain = serde_yaml_ng::from_str::<crate::config::ExportConfig>(
            "name: t\ntable: t\nmode: cdc\nformat: parquet\n\
             cdc: { checkpoint: ./t.ckpt }\n\
             destination: { type: local, path: /tmp/t }\n",
        )
        .expect("an export");
        let layout = |mode, choice| cdc_layout(&plain, mode, choice, BaseSupport::Default);
        assert_eq!(
            layout(LoadMode::Cdc, None),
            CdcLayout::BaseAndBuffer,
            "an unwritten layout is the base and its buffer, with or without a backfill"
        );
        assert_eq!(
            layout(LoadMode::Incremental, None),
            CdcLayout::BaseAndBuffer
        );
        assert_eq!(
            layout(LoadMode::Cdc, Some(LayoutChoice::BaseBuffer)),
            CdcLayout::BaseAndBuffer
        );
        assert_eq!(
            layout(LoadMode::Cdc, Some(LayoutChoice::LogView)),
            CdcLayout::LogAndView,
            "a written log_view keeps the changelog and its view"
        );
        assert_eq!(
            layout(LoadMode::Incremental, Some(LayoutChoice::LogView)),
            CdcLayout::LogAndView
        );
        assert_eq!(
            layout(LoadMode::Full, None),
            CdcLayout::LogAndView,
            "a full load overwrites its table; there is no base"
        );
    }

    /// Only a CDC load of a stream WITH `backfill:` takes the base-and-buffer layout.
    #[test]
    fn a_cdc_export_with_a_backfill_lands_as_base_and_buffer_only() {
        let parse = |yaml: &str| {
            serde_yaml_ng::from_str::<crate::config::ExportConfig>(yaml).expect("an export")
        };
        let with = parse(
            "name: t\ntable: t\nmode: cdc\nformat: parquet\n\
             cdc: { backfill: auto, checkpoint: ./t.ckpt }\n\
             destination: { type: local, path: /tmp/t }\n",
        );
        let without = parse(
            "name: t\ntable: t\nmode: cdc\nformat: parquet\ncdc: { checkpoint: ./t.ckpt }\n\
             destination: { type: local, path: /tmp/t }\n",
        );
        assert_eq!(
            cdc_layout(&with, LoadMode::Cdc, None, BaseSupport::Derived),
            CdcLayout::BaseAndBuffer
        );
        assert_eq!(
            cdc_layout(&without, LoadMode::Cdc, None, BaseSupport::Derived),
            CdcLayout::LogAndView
        );
        assert_eq!(
            cdc_layout(&with, LoadMode::Full, None, BaseSupport::Derived),
            CdcLayout::LogAndView,
            "a batch load of the same export is no CDC layout"
        );
        assert_eq!(
            cdc_layout(&with, LoadMode::Cdc, None, BaseSupport::Never),
            CdcLayout::LogAndView,
            "no compaction, no base: the changelog and its view"
        );
        use crate::config::load::LayoutChoice;
        assert_eq!(
            cdc_layout(
                &without,
                LoadMode::Incremental,
                Some(LayoutChoice::BaseBuffer),
                BaseSupport::Derived
            ),
            CdcLayout::BaseAndBuffer,
            "an incremental export asks for a base by name"
        );
        assert_eq!(
            cdc_layout(
                &with,
                LoadMode::Cdc,
                Some(LayoutChoice::LogView),
                BaseSupport::Derived
            ),
            CdcLayout::LogAndView,
            "written wins over the backfill-derived default"
        );
        assert_eq!(
            cdc_layout(
                &with,
                LoadMode::Full,
                Some(LayoutChoice::BaseBuffer),
                BaseSupport::Derived
            ),
            CdcLayout::LogAndView,
            "a full load overwrites the whole table; the key means nothing there"
        );
        assert_eq!(
            cdc_layout(&without, LoadMode::Incremental, None, BaseSupport::Derived),
            CdcLayout::LogAndView,
            "unwritten keeps what shipped"
        );
        assert!(CdcLayout::BaseAndBuffer.log_is_disposable());
        assert!(CdcLayout::BaseAndBuffer.compacts());
        assert!(!CdcLayout::LogAndView.log_is_disposable());
        assert!(!CdcLayout::LogAndView.compacts());
    }

    /// Every export mode, each with and without `keyset_incremental`.
    #[test]
    fn load_mode_of_every_mode_with_and_without_keyset_incremental() {
        use crate::config::ExportMode;
        let modes = [
            ExportMode::Full,
            ExportMode::Incremental,
            ExportMode::Chunked,
            ExportMode::TimeWindow,
            ExportMode::Cdc,
        ];
        let expected = |mode: ExportMode, keyset_incremental: bool| match (mode, keyset_incremental)
        {
            (ExportMode::Cdc, _) => LoadMode::Cdc,
            (ExportMode::Incremental, _) => LoadMode::Incremental,
            (ExportMode::Chunked, true) => LoadMode::Incremental,
            (ExportMode::Chunked, false) => LoadMode::Full,
            (ExportMode::Full | ExportMode::TimeWindow, _) => LoadMode::Full,
        };
        let cfg = crate::config::Config::from_yaml(
            "source:\n  type: postgres\n  url: \"postgresql://localhost/test\"\n\
             exports:\n  - name: t\n    table: t\n    format: parquet\n    destination:\n      type: local\n      path: ./o\n",
        )
        .unwrap();
        for mode in modes {
            for keyset_incremental in [false, true] {
                let mut e = crate::config::sample_export("t");
                e.mode = mode;
                e.keyset_incremental = keyset_incremental;
                e.chunk_by_key = Some("id".into());
                assert_eq!(
                    load_mode_of(&cfg, &e),
                    expected(mode, keyset_incremental),
                    "{mode:?} keyset_incremental={keyset_incremental}"
                );
            }
        }
    }

    /// A written `base_buffer` is honoured only where `rivet compact` exists.
    #[test]
    fn a_written_base_on_a_warehouse_without_compact_keeps_the_changelog_and_its_view() {
        use crate::config::load::LayoutChoice;
        let export = serde_yaml_ng::from_str::<crate::config::ExportConfig>(
            "name: t\ntable: t\nmode: incremental\ncursor_column: u\nformat: parquet\n\
             destination: { type: local, path: /tmp/t }\n",
        )
        .expect("an export");
        for mode in [LoadMode::Incremental, LoadMode::Cdc] {
            assert_eq!(
                cdc_layout(
                    &export,
                    mode,
                    Some(LayoutChoice::BaseBuffer),
                    BaseSupport::Never
                ),
                CdcLayout::LogAndView,
                "{mode:?}: a base nothing merges into would freeze at its first pass"
            );
        }
    }
}
