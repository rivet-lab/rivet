//! **Layer: Coordinator** — `rivet validate --depth source`: the delivered values read back against counts the source server computes itself.

use crate::scalar::to_u64;
use anyhow::OrCode as _;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use crate::config::capability::EngineCapabilities as _;
use crate::config::{
    ExportConfig, ExportMode, FormatType, MetaColumns, RowHash, SourceConfig, SourceType,
};
use crate::error::Result;
use crate::manifest::RunManifest;
use crate::pipeline::validate_manifest::Failure;
use crate::sql::dialect::SqlEngine;

/// Row count and per-column non-NULL count of one side.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct Counts {
    pub rows: u64,
    pub non_null: BTreeMap<String, u64>,
}

/// Why this export's delivery cannot be read back against its source; `None` when it can.
pub(crate) fn not_applicable(export: &ExportConfig, source_type: SourceType) -> Option<String> {
    if let Some(gap) = source_type.recount_gap() {
        return Some(gap.into());
    }
    if export.mode != ExportMode::Full {
        return Some(format!(
            "mode `{}` does not deliver the whole query result in one run",
            export.mode.as_str()
        ));
    }
    if export.partition_window.is_some() || export.partition_by.is_some() {
        return Some("a `partition_by` partition delivers one slice of the query".into());
    }
    if export.format != FormatType::Parquet {
        return Some(format!(
            "{} parts are not re-read for cell values",
            export.format.label()
        ));
    }
    None
}

/// Counts asked of the source in one statement.
const COUNTS_PER_STATEMENT: usize = 100;

/// One statement answering the row count (`None`) and column non-NULL counts over the export's query as comma-joined text.
pub(crate) fn count_sql(engine: SqlEngine, base_query: &str, cols: &[Option<&str>]) -> String {
    let counts: Vec<String> = cols
        .iter()
        .map(|c| crate::sql::count_expr(engine, *c))
        .collect();
    let item = crate::sql::dialect::comma_joined(engine, &counts);
    crate::sql::select_over(engine, &item, base_query, "_rivet_rb")
}

/// The `n` counts of a comma-joined answer, or the unverified stop when the source answered anything else.
fn parse_counts(raw: Option<&str>, n: usize) -> Result<Vec<u64>> {
    raw.and_then(|s| {
        s.split(',')
            .map(|v| v.trim().parse::<u64>().ok())
            .collect::<Option<Vec<_>>>()
    })
    .filter(|got| got.len() == n)
    .ok_or_else(|| {
        crate::error::coded(
            crate::error::codes::VALIDATE_UNVERIFIED,
            format!("the source answered {raw:?} to {n} COUNTs over the export query"),
        )
    })
}

/// The source's own row and per-column non-NULL counts for `base_query`, read through `scalar`.
pub(crate) fn source_counts(
    scalar: &mut dyn FnMut(&str) -> Result<Option<String>>,
    engine: SqlEngine,
    base_query: &str,
    columns: &[String],
) -> Result<Counts> {
    let asked: Vec<Option<&str>> = std::iter::once(None)
        .chain(columns.iter().map(|c| Some(c.as_str())))
        .collect();
    let mut got = Vec::with_capacity(asked.len());
    for group in asked.chunks(COUNTS_PER_STATEMENT) {
        let raw = scalar(&count_sql(engine, base_query, group))?;
        got.extend(parse_counts(raw.as_deref(), group.len())?);
    }
    let mut got = got.into_iter();
    Ok(Counts {
        rows: got.next().unwrap_or_default(),
        non_null: columns.iter().cloned().zip(got).collect(),
    })
}

/// Row and per-column non-NULL counts of the Parquet parts, read through the Arrow reader.
pub(crate) fn file_counts(paths: &[PathBuf]) -> Result<std::result::Result<Counts, String>> {
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    let mut out = Counts::default();
    for path in paths {
        let file = std::fs::File::open(path).map_err(|e| {
            crate::error::coded(
                crate::error::codes::VALIDATE_UNVERIFIED,
                format!("source read-back: open {}: {e}", path.display()),
            )
        })?;
        let reader = match ParquetRecordBatchReaderBuilder::try_new(file).and_then(|b| b.build()) {
            Ok(r) => r,
            Err(e) => {
                return Ok(Err(format!(
                    "part {} is not readable ({e})",
                    path.display()
                )));
            }
        };
        for batch in reader {
            let batch = match batch {
                Ok(b) => b,
                Err(e) => {
                    return Ok(Err(format!(
                        "part {} failed to decode ({e})",
                        path.display()
                    )));
                }
            };
            out.rows += to_u64(batch.num_rows());
            for (i, f) in batch.schema().fields().iter().enumerate() {
                let col = batch.column(i);
                let n = to_u64(col.len() - col.null_count());
                *out.non_null.entry(f.name().clone()).or_insert(0) += n;
            }
        }
    }
    Ok(Ok(out))
}

/// One line per disagreement between the source's counts and the delivered parts', after the cells the run recorded as written NULL.
pub(crate) fn compare(
    source: &Counts,
    file: &Counts,
    nulled: &BTreeMap<String, u64>,
) -> Vec<String> {
    let mut out = Vec::new();
    if source.rows != file.rows {
        out.push(format!(
            "the source query returns {} rows, the delivered parts hold {}",
            source.rows, file.rows
        ));
    }
    let checked = seeded!(
        "validate-source-readback-ignores-columns",
        &BTreeMap::new(),
        &source.non_null
    );
    for (col, &src_nn) in checked {
        let as_null = nulled.get(col).copied().unwrap_or(0);
        let Some(expected) = src_nn.checked_sub(as_null) else {
            out.push(format!(
                "column '{col}': the source holds {src_nn} non-NULL values, fewer than the {as_null} the run wrote as NULL"
            ));
            continue;
        };
        match file.non_null.get(col) {
            Some(&got) if got == expected => {}
            Some(&got) => out.push(format!(
                "column '{col}': the source holds {src_nn} non-NULL values, the delivered parts hold {got} (expected {expected})"
            )),
            None => out.push(format!(
                "column '{col}': the source holds {src_nn} non-NULL values, the delivered parts have no such column"
            )),
        }
    }
    out
}

/// The delivered columns the export's query produced: the parts' columns less the ones `meta_columns` appends.
pub(crate) fn query_columns(file: &Counts, meta: &MetaColumns) -> Result<Vec<String>> {
    let mut appended = meta.clone();
    if appended.row_hash.enabled() {
        appended.row_hash = RowHash::All(true);
    }
    let added = crate::enrich::enrich_schema(
        &std::sync::Arc::new(arrow::datatypes::Schema::empty()),
        &appended,
    )?;
    Ok(file
        .non_null
        .keys()
        .filter(|c| added.field_with_name(c).is_err())
        .cloned()
        .collect())
}

/// Cells the manifests recorded as written NULL, per column.
fn recorded_nulls(manifests: &[RunManifest]) -> BTreeMap<String, u64> {
    let mut out = BTreeMap::new();
    for m in manifests {
        for (col, n) in m.nulled_cells.iter().flatten() {
            *out.entry(col.clone()).or_insert(0) += n;
        }
    }
    out
}

/// The verdict of one export's source read-back, or the stop that kept it from running.
pub(crate) fn grade_export(
    engines: crate::source::engine_interface::Engines,
    export: &ExportConfig,
    source: &SourceConfig,
    config_dir: &Path,
    dest: &dyn crate::destination::Destination,
) -> Result<Vec<Failure>> {
    use crate::manifest::{MANIFEST_FILENAME, join_key};
    use crate::pipeline::value_readback::{
        latest_split_generation, materialize_committed_parts, split_unit_manifests,
    };

    let canonical: RunManifest =
        serde_json::from_slice(&dest.read(&join_key("", MANIFEST_FILENAME))?)
            .or_code(&crate::error::codes::DEST_CONTROL_ARTIFACT_INVALID)?;
    let units = latest_split_generation(split_unit_manifests(dest, "", canonical)?)?;
    let mut tmps = Vec::new();
    for unit in &units {
        match materialize_committed_parts(dest, "", unit)? {
            Ok(parts) => tmps.extend(parts),
            Err(altered) => return Ok(vec![altered.into()]),
        }
    }
    let paths: Vec<PathBuf> = tmps.iter().map(|t| t.path().to_path_buf()).collect();
    let file = match file_counts(&paths)? {
        Ok(f) => f,
        Err(detail) => return Ok(vec![Failure::SourceReadbackMismatch { detail }]),
    };

    let mut src = engines.create_source(source)?;
    let projected =
        crate::plan::build::project_table_read(Some(src.as_mut()), engines.of, source, export)?;
    let base_query = projected
        .as_ref()
        .unwrap_or(export)
        .resolve_query(config_dir, None)?;
    let columns = query_columns(&file, &export.meta_columns)?;
    let counts = source_counts(
        &mut |sql| src.query_scalar(sql),
        SqlEngine::try_from(source.source_type)?,
        &base_query,
        &columns,
    )?;

    Ok(compare(&counts, &file, &recorded_nulls(&units))
        .into_iter()
        .map(|detail| Failure::SourceReadbackMismatch { detail })
        .collect())
}

#[cfg(test)]
mod tests {
    use crate::config::{ExportMode, FormatType, MetaColumns, RowHash, SourceType};
    use crate::pipeline::validate_source::{
        COUNTS_PER_STATEMENT, Counts, compare, count_sql, not_applicable, parse_counts,
        query_columns, source_counts,
    };
    use crate::sql::dialect::SqlEngine;
    use std::collections::BTreeMap;

    fn counts(rows: u64, cols: &[(&str, u64)]) -> Counts {
        Counts {
            rows,
            non_null: cols.iter().map(|(c, n)| (c.to_string(), *n)).collect(),
        }
    }

    /// Equal counts, after the recorded zero-date cells, read back clean.
    #[test]
    fn matching_counts_and_recorded_nulls_agree() {
        let none = BTreeMap::new();
        assert!(compare(&counts(3, &[("a", 3)]), &counts(3, &[("a", 3)]), &none).is_empty());
        let nulled = BTreeMap::from([("a".to_string(), 2)]);
        assert!(compare(&counts(3, &[("a", 3)]), &counts(3, &[("a", 1)]), &nulled).is_empty());
    }

    /// A value the source holds that the file holds as NULL is named with its column and both counts.
    #[test]
    fn a_nulled_value_is_named_with_both_counts() {
        let got = compare(
            &counts(3, &[("a", 3), ("b", 3)]),
            &counts(3, &[("a", 3), ("b", 2)]),
            &BTreeMap::new(),
        );
        assert_eq!(
            got,
            [
                "column 'b': the source holds 3 non-NULL values, the delivered parts hold 2 (expected 3)"
            ]
        );
    }

    /// One fewer, one more and a missing column are each a disagreement; a NULL the file gained is one too.
    #[test]
    fn every_side_of_the_boundary_disagrees() {
        let none = BTreeMap::new();
        assert_eq!(compare(&counts(3, &[]), &counts(2, &[]), &none).len(), 1);
        assert_eq!(compare(&counts(2, &[]), &counts(3, &[]), &none).len(), 1);
        assert_eq!(
            compare(&counts(1, &[("a", 1)]), &counts(1, &[("a", 2)]), &none).len(),
            1
        );
        assert_eq!(
            compare(&counts(1, &[("a", 1)]), &counts(1, &[]), &none).len(),
            1
        );
        let over = BTreeMap::from([("a".to_string(), 9)]);
        assert_eq!(
            compare(&counts(1, &[("a", 1)]), &counts(1, &[("a", 0)]), &over),
            [
                "column 'a': the source holds 1 non-NULL values, fewer than the 9 the run wrote as NULL"
            ]
        );
    }

    /// The columns `meta_columns` appends are not counted at the source; every query column is.
    #[test]
    fn only_the_query_columns_are_counted_at_the_source() {
        let file = counts(
            2,
            &[
                ("id", 2),
                ("_rivet_exported_at", 2),
                ("_rivet_row_hash", 2),
                ("v", 1),
            ],
        );
        let mut meta = MetaColumns {
            exported_at: true,
            row_hash: RowHash::Columns(vec!["id".into()]),
            ..Default::default()
        };
        assert_eq!(query_columns(&file, &meta).unwrap(), ["id", "v"]);
        meta.exported_at = false;
        meta.row_hash = RowHash::All(false);
        assert_eq!(
            query_columns(&file, &meta).unwrap(),
            ["_rivet_exported_at", "_rivet_row_hash", "id", "v"]
        );
    }

    /// One statement asks every count, in each engine's own quoting, text join and alias form.
    #[test]
    fn the_counts_are_asked_in_one_statement_per_engine() {
        let cols = [None, Some("a")];
        assert_eq!(
            count_sql(SqlEngine::Postgres, "SELECT * FROM t", &cols),
            "SELECT COUNT(*)::text || ',' || COUNT(\"a\")::text FROM (SELECT * FROM t) AS _rivet_rb"
        );
        assert_eq!(
            count_sql(SqlEngine::Mysql, "SELECT * FROM t", &cols),
            "SELECT CONCAT_WS(',', COUNT(*), COUNT(`a`)) FROM (SELECT * FROM t) AS _rivet_rb"
        );
        assert_eq!(
            count_sql(SqlEngine::Mssql, "SELECT * FROM t", &cols),
            "SELECT CAST(COUNT_BIG(*) AS varchar(max)) + ',' + CAST(COUNT_BIG(CASE WHEN [a] IS NULL THEN NULL ELSE 1 END) AS varchar(max)) FROM (SELECT * FROM t) AS _rivet_rb"
        );
        assert_eq!(
            count_sql(SqlEngine::Oracle, "SELECT * FROM t", &cols),
            "SELECT TO_CHAR(COUNT(*)) || ',' || TO_CHAR(COUNT(CASE WHEN \"a\" IS NULL THEN NULL ELSE 1 END)) FROM (SELECT * FROM t) \"_rivet_rb\""
        );
    }

    /// Columns past one statement's share are asked in a second one, and each count lands on its own column.
    #[test]
    fn many_columns_are_counted_in_groups_and_keep_their_own_count() {
        let columns: Vec<String> = (0..COUNTS_PER_STATEMENT)
            .map(|i| format!("c{i:03}"))
            .collect();
        let mut asked = Vec::new();
        let mut next = 0u64;
        let got = source_counts(
            &mut |sql| {
                let n = u64::try_from(sql.matches("COUNT(").count()).unwrap();
                asked.push(n);
                let answer: Vec<String> = (next..next + n).map(|v| v.to_string()).collect();
                next += n;
                Ok(Some(answer.join(",")))
            },
            SqlEngine::Postgres,
            "SELECT 1",
            &columns,
        )
        .unwrap();
        assert_eq!(asked, [u64::try_from(COUNTS_PER_STATEMENT).unwrap(), 1]);
        assert_eq!(got.rows, 0);
        assert_eq!(got.non_null.len(), columns.len());
        assert_eq!(got.non_null["c000"], 1);
        assert_eq!(got.non_null["c099"], 100);
    }

    /// An answer that is missing, short, long or not a number is the unverified stop, never a count.
    #[test]
    fn an_answer_that_is_not_the_asked_counts_is_unverified() {
        for raw in [
            None,
            Some(""),
            Some("1"),
            Some("1,2,3"),
            Some("1,x"),
            Some("1,-2"),
        ] {
            let err = parse_counts(raw, 2).unwrap_err();
            assert_eq!(
                crate::error::code_of(&err).map(|c| c.id),
                Some(crate::error::codes::VALIDATE_UNVERIFIED.id),
                "{raw:?}"
            );
        }
        assert_eq!(parse_counts(Some("3, 0"), 2).unwrap(), [3, 0]);
    }

    /// Only a SQL source's whole-query Parquet export is read back; each other shape names why not.
    #[test]
    fn the_readback_covers_only_a_whole_query_parquet_export() {
        let mut e = crate::config::sample_export("e");
        e.mode = ExportMode::Full;
        e.format = FormatType::Parquet;
        assert_eq!(not_applicable(&e, SourceType::Postgres), None);
        assert!(
            not_applicable(&e, SourceType::Mongo)
                .unwrap()
                .contains("MongoDB")
        );
        e.format = FormatType::Csv;
        assert!(
            not_applicable(&e, SourceType::Mysql)
                .unwrap()
                .contains("csv")
        );
        e.format = FormatType::Parquet;
        e.mode = ExportMode::Incremental;
        assert!(
            not_applicable(&e, SourceType::Mysql)
                .unwrap()
                .contains("incremental")
        );
        e.mode = ExportMode::Cdc;
        assert!(
            not_applicable(&e, SourceType::Postgres)
                .unwrap()
                .contains("cdc")
        );
        e.mode = ExportMode::Full;
        e.partition_by = Some("created_at".into());
        assert!(
            not_applicable(&e, SourceType::Postgres)
                .unwrap()
                .contains("partition_by")
        );
    }
}
