//! `rivet init` catalog reader for Oracle: tables/views of one owner, their columns, primary key and leading-index columns, and the optimizer row count.

use crate::config::SourceType;
use crate::error::Result;
use crate::source::catalog::Catalog;
use crate::source::oracle::OracleSource;

use crate::types::ColumnOverrides;

use crate::source::init::{self, ColumnInfo, TableInfo};

fn connect(url: &str, tls: Option<&crate::config::TlsConfig>) -> Result<OracleSource> {
    OracleSource::connect_with_tls(url, tls)
}

/// The owner init reads when none is given: the session's current schema.
fn current_schema(conn: &mut OracleSource) -> Result<String> {
    conn.scalar_read("SELECT SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA') FROM dual")?
        .ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::INTERNAL_SOURCE_INVARIANT,
                "oracle: could not read the current schema",
            )
        })
}

/// `schema`, or the session's current schema for an unqualified / `public` placeholder.
fn resolve_schema(conn: &mut OracleSource, schema: Option<&str>) -> Result<String> {
    match explicit_owner(schema) {
        Some(owner) => Ok(owner),
        None => current_schema(conn),
    }
}

/// The owner a `--schema` names, folded like Oracle; `None` for none, blank or the `public` placeholder.
fn explicit_owner(schema: Option<&str>) -> Option<String> {
    schema
        .map(str::trim)
        .filter(|s| !s.is_empty() && *s != "public")
        .map(crate::sql::oracle_catalog_name)
}

fn lit(s: &str) -> String {
    s.replace('\'', "''")
}

fn list_tables(conn: &mut OracleSource, schema: &str) -> Result<Vec<String>> {
    conn.query_list(&format!(
        "SELECT object_name FROM all_objects WHERE owner = '{}' \
           AND object_type IN ('TABLE', 'VIEW') AND object_name NOT LIKE 'BIN$%' \
         ORDER BY object_name",
        lit(schema)
    ))
}

/// Introspect `schema.table` (catalog-exact names), asking LogMiner's catalog only for a CDC scaffold.
fn introspect(
    conn: &mut OracleSource,
    schema: &str,
    table: &str,
    cdc: bool,
) -> Result<init::Introspected> {
    let mut columns = columns_of(conn, schema, table)?;
    let (mut schema, mut table) = (schema.to_string(), table.to_string());
    if columns.is_empty()
        && let Some((base_owner, base_table)) = synonym_target(conn, &schema, &table)?
    {
        columns = columns_of(conn, &base_owner, &base_table)?;
        if columns.is_empty() {
            crate::rivet_bail!(
                crate::error::codes::INIT_TABLE_NOT_FOUND,
                "Table '{schema}.{table}' not found or has no columns: it is a synonym for \
                 '{base_owner}.{base_table}', which the user cannot read (or which does not exist)."
            );
        }
        eprintln!(
            "rivet: note: '{schema}.{table}' is a synonym for '{base_owner}.{base_table}' — the \
             config reads the base table"
        );
        (schema, table) = (base_owner, base_table);
    }
    if columns.is_empty() {
        crate::rivet_bail!(
            crate::error::codes::INIT_TABLE_NOT_FOUND,
            "Table '{schema}.{table}' not found or has no columns. Oracle stores unquoted \
             names upper-case — check the spelling, and that the user can SELECT it."
        );
    }
    let probe = Catalog::type_mappings(
        conn,
        &crate::sql::select_all_of(crate::sql::dialect::SqlEngine::Oracle, &[&schema, &table]),
        &ColumnOverrides::default(),
    );
    let unreadable = init::probe_keyset_refusals(SourceType::Oracle, &mut columns, probe, || {
        crate::source::oracle::declared_wider_columns(
            conn,
            &format!("'{}'", lit(&schema)),
            &format!("'{}'", lit(&table)),
        )
    })?;
    let (owner, name) = (lit(&schema), lit(&table));
    let stats = conn.scalar_read(&format!(
        "SELECT NVL(TO_CHAR(num_rows), 'NULL') FROM all_tables \
         WHERE owner = '{owner}' AND table_name = '{name}'"
    ))?;
    let mut density = None;
    let row_estimate = match stats.as_deref() {
        Some("NULL") => {
            let counted = conn
                .scalar_read(&capped_count_sql(&schema, &table))?
                .and_then(|s| s.parse::<i64>().ok())
                .unwrap_or(0);
            let probe = unanalyzed_estimate(counted);
            let rows = probe.rows;
            density = Some(probe);
            rows
        }
        other => other
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(0)
            .max(0),
    };
    let cdc_unmineable = asked_for_cdc(cdc, || {
        cdc_unmineable(&schema, &table, |sql| conn.query_rows(sql))
    })?;
    let info = TableInfo {
        hidden: false,
        cdc_capture_instance: None,
        cdc_unmineable,
        density,
        schema,
        table,
        row_estimate,
        total_bytes: None,
        columns,
    };
    Ok((info, unreadable))
}

/// The mineability probe's answer for a CDC scaffold; any other init never runs it.
fn asked_for_cdc(
    cdc: bool,
    probe: impl FnOnce() -> Result<Option<String>>,
) -> Result<Option<String>> {
    if cdc { probe() } else { Ok(None) }
}

/// Why LogMiner cannot capture `schema.table`, asked through the predicate the capture itself refuses by, over the catalog rows it reads ([`crate::source::oracle::cdc::tables::unmineable`]).
fn cdc_unmineable(
    schema: &str,
    table: &str,
    mut read: impl FnMut(&str) -> Result<Vec<Vec<Option<String>>>>,
) -> Result<Option<String>> {
    use crate::source::oracle::cdc;
    let sql = cdc::tables::catalog_columns_sql(
        &format!("'{}'", lit(schema)),
        &format!("'{}'", lit(table)),
    );
    let rows = read(&sql)?;
    let major = read(cdc::tables::MAJOR_VERSION_SQL)?
        .first()
        .and_then(|r| r.first().cloned().flatten())
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    Ok(unmineable_of(schema, table, &rows, major))
}

/// [`crate::source::oracle::cdc::tables::unmineable`] over the catalog rows the capture reads.
fn unmineable_of(
    schema: &str,
    table: &str,
    rows: &[Vec<Option<String>>],
    major: u32,
) -> Option<String> {
    use crate::source::oracle::cdc;
    let catalog: Vec<cdc::tables::CatalogColumn> = rows
        .iter()
        .map(|r| cdc::tables::catalog_column(r))
        .collect();
    cdc::tables::unmineable(schema, table, &catalog, major)
}

/// Rows a never-analyzed table's estimate counts up to: past the 100K mode threshold, cheap to read.
const UNANALYZED_COUNT_CAP: i64 = 1_000_000;

/// A `COUNT(*)` that stops reading at [`UNANALYZED_COUNT_CAP`] rows.
fn capped_count_sql(schema: &str, table: &str) -> String {
    let q = |s: &str| format!("\"{}\"", s.replace('"', "\"\""));
    format!(
        "SELECT COUNT(*) FROM (SELECT 1 FROM {}.{} WHERE ROWNUM <= {UNANALYZED_COUNT_CAP})",
        q(schema),
        q(table)
    )
}

/// The estimate for a table with no optimizer stats.
fn unanalyzed_estimate(counted: i64) -> init::density::DensityProbe {
    use init::density::{DensityProbe, EstimateMethod};
    DensityProbe {
        rows: counted,
        density: 0.0,
        method: if counted < UNANALYZED_COUNT_CAP {
            EstimateMethod::Counted
        } else {
            EstimateMethod::Unverified
        },
        catalog_rows: 0,
        k: 0,
        w: 0,
    }
}

/// The local `(owner, table)` a synonym `schema.name` (private first, then PUBLIC) points at.
fn synonym_target(
    conn: &mut OracleSource,
    schema: &str,
    name: &str,
) -> Result<Option<(String, String)>> {
    let rows = conn.query_rows(&format!(
        "SELECT table_owner, table_name FROM all_synonyms \
         WHERE synonym_name = '{}' AND owner IN ('{}', 'PUBLIC') AND db_link IS NULL \
         ORDER BY CASE owner WHEN 'PUBLIC' THEN 1 ELSE 0 END",
        lit(name),
        lit(schema)
    ))?;
    Ok(rows.into_iter().next().and_then(|r| {
        let [Some(o), Some(t)] = r.as_slice() else {
            return None;
        };
        Some((o.clone(), t.clone()))
    }))
}

/// Whether the constraint `k` holds for every row: it is on, and the rows that were there before it were checked.
const KEY_HOLDS: &str = "k.status = 'ENABLED' AND k.validated = 'VALIDATED'";

fn columns_of(conn: &mut OracleSource, schema: &str, table: &str) -> Result<Vec<ColumnInfo>> {
    let (owner, name) = (lit(schema), lit(table));
    let columns_sql = format!(
        "SELECT c.column_name, c.data_type, \
             CASE WHEN pk.column_name IS NULL THEN '0' ELSE '1' END, \
             CASE WHEN ix.column_name IS NULL THEN '0' ELSE '1' END, \
             c.nullable, c.data_precision, c.data_scale \
         FROM all_tab_columns c \
         LEFT JOIN (SELECT cc.column_name FROM all_constraints k \
                    JOIN all_cons_columns cc ON cc.owner = k.owner \
                      AND cc.constraint_name = k.constraint_name \
                    WHERE k.constraint_type = 'P' AND {KEY_HOLDS} AND k.owner = '{owner}' \
                      AND k.table_name = '{name}') pk ON pk.column_name = c.column_name \
         LEFT JOIN (SELECT DISTINCT column_name FROM all_ind_columns \
                    WHERE table_owner = '{owner}' AND table_name = '{name}' \
                      AND column_position = 1) ix ON ix.column_name = c.column_name \
         WHERE c.owner = '{owner}' AND c.table_name = '{name}' \
         ORDER BY c.column_id"
    );
    let mut cols: Vec<ColumnInfo> = conn
        .query_rows(&columns_sql)?
        .iter()
        .filter_map(|r| column_info(r))
        .collect();
    if !cols.iter().any(|c| c.is_primary_key) {
        let uniques = conn.query_rows(&format!(
            "SELECT k.constraint_name, MIN(cc.column_name), COUNT(*) FROM all_constraints k \
             JOIN all_cons_columns cc ON cc.owner = k.owner AND cc.constraint_name = k.constraint_name \
             WHERE k.constraint_type = 'U' AND {KEY_HOLDS} AND k.owner = '{owner}' AND k.table_name = '{name}' \
             GROUP BY k.constraint_name ORDER BY k.constraint_name"
        ))?;
        let single: Vec<String> = uniques
            .iter()
            .filter_map(|r| {
                let [_, Some(col), Some(n)] = r.as_slice() else {
                    return None;
                };
                (n == "1").then(|| col.clone())
            })
            .collect();
        promote_unique_key(&mut cols, &single);
    }
    Ok(cols)
}

/// With no primary key, the first single-column UNIQUE key on a NOT NULL column becomes the key (MySQL reports that one as `PRI`).
fn promote_unique_key(cols: &mut [ColumnInfo], single_column_uniques: &[String]) {
    if cols.iter().any(|c| c.is_primary_key) {
        return;
    }
    if let Some(c) = single_column_uniques
        .iter()
        .find_map(|u| cols.iter().position(|c| &c.name == u && !c.is_nullable))
        .and_then(|i| cols.get_mut(i))
    {
        c.is_primary_key = true;
        c.is_indexed = true;
    }
}

/// One catalog row `(name, type, is_pk, is_indexed, nullable, precision, scale)`.
fn column_info(f: &[Option<String>]) -> Option<ColumnInfo> {
    let [name, data_type, pk, ix, nullable, precision, scale] = f else {
        return None;
    };
    let text = |c: &Option<String>| c.as_deref().unwrap_or_default().to_string();
    let precision = precision.as_deref().and_then(|p| p.parse::<u32>().ok());
    let scale = scale.as_deref().and_then(|s| s.parse::<i32>().ok());
    let is_pk = pk.as_deref() == Some("1");
    let raw = text(data_type);
    Some(ColumnInfo {
        name: name.clone()?,
        data_type: catalog_type(&raw, precision, scale),
        not_cursor: crate::source::oracle::is_sub_microsecond_type(&raw, scale),
        is_primary_key: is_pk,
        is_indexed: is_pk || ix.as_deref() == Some("1"),
        is_nullable: nullable.as_deref() == Some("Y"),
        numeric_precision: precision,
        numeric_scale: scale,
        ..Default::default()
    })
}

/// An Oracle catalog type in the vocabulary init's classifiers read.
fn catalog_type(data_type: &str, precision: Option<u32>, scale: Option<i32>) -> String {
    match (data_type, precision, scale) {
        ("NUMBER", Some(p), Some(0)) if p <= 18 => "bigint".into(),
        ("NUMBER", None, None) | ("NUMBER", _, Some(0)) => "number".into(),
        ("NUMBER", _, _) => "numeric".into(),
        ("DATE", _, _) => "datetime".into(),
        ("BINARY_FLOAT", _, _) => "real".into(),
        ("BINARY_DOUBLE", _, _) => "double".into(),
        (other, _, _) => other.to_lowercase(),
    }
}

/// Read one `--table` of the owner `--schema` names, or of the current schema.
fn introspect_table(req: &init::TableRequest<'_>) -> Result<TableInfo> {
    let mut conn = connect(req.url, req.tls)?;
    let owner = resolve_schema(&mut conn, req.schema)?;
    init::require_readable(introspect(
        &mut conn,
        &owner,
        &crate::sql::oracle_catalog_name(req.name),
        req.cdc,
    )?)
}

/// Read every table of the owner the filter keeps, matching the filter case-folded.
fn scan(req: &init::ScanRequest<'_>, unreadable: &mut Vec<String>) -> Result<Vec<TableInfo>> {
    let mut conn = connect(req.url, req.tls)?;
    let owner = resolve_schema(&mut conn, req.schema)?;
    let mut names = init::catalog_order(list_tables(&mut conn, &owner)?);
    names.retain(|n| req.filter.matches_folded(n));
    let mut out = Vec::with_capacity(names.len());
    for n in names {
        if let Some(info) = init::scan_step(introspect(&mut conn, &owner, &n, req.cdc), unreadable)?
        {
            out.push(info)
        }
    }
    Ok(out)
}

/// The discovery scope of a schema scan; needs no connection.
fn schema_scope(_url: &str, schema: Option<&str>) -> Result<String> {
    let owner = init::named_schema(schema).unwrap_or("(current schema)");
    Ok(format!("Oracle schema \"{owner}\""))
}

/// What `rivet init` reads from and writes for Oracle.
pub(super) fn answers() -> init::InitEngine {
    init::InitEngine {
        introspect_table,
        scan,
        schema_scope,
        table_scope: init::quoted_schema_table,
        header_names_schema: true,
        relation_names_schema: true,
        path_names_schema: false,
        unquoted: init::Unquoted::FoldsUpper,
        cdc_baseline: init::CdcBaseline::Snapshot,
        cdc_stream: init::CdcStream::LogMiner,
        full_reads_table: false,
        table_only: false,
        standby_drains_unbounded: false,
        wide_rows_one_worker: false,
    }
}

#[cfg(test)]
mod tests {

    #[test]
    fn only_a_cdc_scaffold_runs_the_mineability_probe() {
        let ran = std::cell::Cell::new(0);
        let probe = || {
            ran.set(ran.get() + 1);
            Ok(Some("why".to_string()))
        };
        assert_eq!(asked_for_cdc(false, probe).unwrap(), None);
        assert_eq!(
            ran.get(),
            0,
            "a batch init must not touch the LogMiner catalog"
        );
        assert_eq!(asked_for_cdc(true, probe).unwrap().as_deref(), Some("why"));
        assert_eq!(ran.get(), 1);
    }
    #[test]
    fn the_mineability_probe_reads_the_capture_catalog_and_names_the_refusal() {
        let version = crate::source::oracle::cdc::tables::MAJOR_VERSION_SQL;
        let cells = |ty: &str| {
            ["APP", "T", "C", ty, "NO", "NO"]
                .map(|c| Some(c.to_string()))
                .to_vec()
        };
        let mut asked = Vec::new();
        let why = crate::source::oracle::init::cdc_unmineable("APP", "T", |sql| {
            asked.push(sql.to_string());
            Ok(if sql == version {
                vec![vec![Some("19".to_string())]]
            } else {
                vec![cells("BLOB")]
            })
        })
        .unwrap()
        .expect("a BLOB table is unmineable");
        assert!(
            why.starts_with("oracle cdc: `APP.T`") && why.contains("C BLOB"),
            "{why}"
        );
        assert!(
            asked[0].contains("'APP'") && asked[0].contains("'T'"),
            "{asked:?}"
        );
        let none = crate::source::oracle::init::cdc_unmineable("APP", "T", |sql| {
            Ok(if sql == version {
                vec![vec![Some("19".to_string())]]
            } else {
                vec![cells("NUMBER")]
            })
        });
        assert_eq!(none.unwrap(), None);
    }
    /// Init leaves out exactly what the capture refuses, with the refusal's own text: one predicate.
    #[test]
    fn init_names_each_unmineable_cause_as_the_capture_does() {
        let row = |name: &str, ty: &str, identity: &str, virt: &str| {
            ["APP", "T", name, ty, identity, virt]
                .map(|c| Some(c.to_string()))
                .to_vec()
        };
        let mineable = [row("ID", "NUMBER", "NO", "NO")];
        assert_eq!(
            crate::source::oracle::init::unmineable_of("APP", "T", &mineable, 19),
            None
        );
        let cases = [
            (row("B", "BLOB", "NO", "NO"), "B BLOB"),
            (row("V", "NUMBER", "NO", "YES"), "V (a virtual column"),
            (row("ID", "NUMBER", "YES", "NO"), "ID (an identity column"),
        ];
        for (r, says) in cases {
            let why = crate::source::oracle::init::unmineable_of(
                "APP",
                "T",
                &[row("K", "NUMBER", "NO", "NO"), r],
                19,
            )
            .expect("an unmineable table");
            assert!(why.starts_with("oracle cdc: `APP.T`"), "{why}");
            assert!(why.contains(says), "{why}");
        }
        let wide: Vec<_> = (0..=300)
            .map(|i| row(&format!("C{i}"), "NUMBER", "NO", "NO"))
            .collect();
        let why = crate::source::oracle::init::unmineable_of("APP", "T", &wide, 19)
            .expect("too many columns");
        assert!(why.contains("301 columns"), "{why}");
    }

    #[test]
    fn init_and_the_capture_refuse_a_table_by_one_predicate() {
        let row = |name: &str, ty: &str| {
            vec![
                Some("APP".to_string()),
                Some("DOCS".to_string()),
                Some(name.to_string()),
                Some(ty.to_string()),
                Some("NO".to_string()),
                Some("NO".to_string()),
            ]
        };
        let rows = [row("ID", "NUMBER"), row("BODY", "BLOB")];
        let why = crate::source::oracle::init::unmineable_of("APP", "DOCS", &rows, 19)
            .expect("a BLOB is refused");
        let catalog: Vec<_> = rows
            .iter()
            .map(|r| crate::source::oracle::cdc::tables::catalog_column(r))
            .collect();
        let refusal =
            crate::source::oracle::cdc::tables::refuse_unmineable("APP", "DOCS", &catalog, 19)
                .expect_err("the capture refuses it too");
        assert_eq!(format!("{refusal}"), why);
        assert_eq!(
            crate::source::oracle::init::unmineable_of("APP", "DOCS", &rows[..1], 19),
            None
        );
    }

    use crate::source::init;
    use crate::source::init::ColumnInfo;
    use crate::source::oracle::init::{
        UNANALYZED_COUNT_CAP, asked_for_cdc, capped_count_sql, catalog_type, column_info,
        explicit_owner, lit, promote_unique_key, unanalyzed_estimate,
    };

    fn col(name: &str, nullable: bool, pk: bool) -> ColumnInfo {
        ColumnInfo {
            name: name.into(),
            data_type: "number".into(),
            is_primary_key: pk,
            is_indexed: pk,
            is_nullable: nullable,
            numeric_precision: Some(19),
            numeric_scale: Some(0),
            ..Default::default()
        }
    }

    #[test]
    fn a_not_null_single_column_unique_key_stands_in_for_a_missing_primary_key() {
        let mut cols = vec![col("A", true, false), col("ORDER_ID", false, false)];
        promote_unique_key(&mut cols, &["A".into(), "ORDER_ID".into()]);
        assert!(
            !cols[0].is_primary_key,
            "a nullable unique column cannot key a seek"
        );
        assert!(cols[1].is_primary_key && cols[1].is_indexed);

        let mut with_pk = vec![col("ID", false, true), col("ORDER_ID", false, false)];
        promote_unique_key(&mut with_pk, &["ORDER_ID".into()]);
        assert!(
            !with_pk[1].is_primary_key,
            "a real primary key is never replaced"
        );

        let mut other_first = vec![col("NOTE", false, false), col("ORDER_ID", false, false)];
        promote_unique_key(&mut other_first, &["ORDER_ID".into()]);
        assert!(
            !other_first[0].is_primary_key && other_first[1].is_primary_key,
            "only the column the UNIQUE key names is promoted"
        );

        let mut none = vec![col("ORDER_ID", false, false)];
        promote_unique_key(&mut none, &[]);
        assert!(!none[0].is_primary_key, "no unique key, no stand-in");
    }

    #[test]
    fn oracle_types_map_onto_the_classifier_vocabulary() {
        assert_eq!(catalog_type("NUMBER", Some(10), Some(0)), "bigint");
        assert_eq!(catalog_type("NUMBER", Some(19), Some(0)), "number");
        assert_eq!(catalog_type("NUMBER", None, None), "number");
        assert_eq!(catalog_type("NUMBER", None, Some(0)), "number", "INTEGER");
        assert_eq!(catalog_type("NUMBER", Some(12), Some(2)), "numeric");
        assert_eq!(catalog_type("DATE", None, None), "datetime");
        assert_eq!(catalog_type("TIMESTAMP(6)", None, Some(6)), "timestamp(6)");
        assert_eq!(catalog_type("VARCHAR2", None, None), "varchar2");
        assert!(!init::is_coarse_stamp_type(&catalog_type(
            "DATE", None, None
        )));
    }

    #[test]
    fn a_never_analyzed_table_is_counted_up_to_a_cap_and_marked_unverified_there() {
        use init::density::EstimateMethod;
        let below = unanalyzed_estimate(150_000);
        assert_eq!(
            (below.rows, below.method),
            (150_000, EstimateMethod::Counted)
        );
        let at = unanalyzed_estimate(UNANALYZED_COUNT_CAP);
        assert_eq!(
            (at.rows, at.method),
            (UNANALYZED_COUNT_CAP, EstimateMethod::Unverified)
        );
        assert_eq!(
            capped_count_sql("RIVET", "Big\"T"),
            "SELECT COUNT(*) FROM (SELECT 1 FROM \"RIVET\".\"Big\"\"T\" WHERE ROWNUM <= 1000000)"
        );
    }

    #[test]
    fn a_catalog_row_parses_every_field() {
        let row = |v: [&str; 7]| -> Vec<Option<String>> {
            v.iter()
                .map(|c| (!c.is_empty()).then(|| c.to_string()))
                .collect()
        };
        let id = column_info(&row(["ID", "NUMBER", "1", "1", "N", "10", "0"])).unwrap();
        assert!(id.is_primary_key && id.is_indexed && !id.is_nullable);
        assert_eq!(id.data_type, "bigint");
        let note = column_info(&row(["NOTE", "VARCHAR2", "0", "0", "Y", "", ""])).unwrap();
        assert!(note.is_nullable && !note.is_indexed && !note.is_primary_key);
        let ts = column_info(&row(["UPDATED_AT", "TIMESTAMP(6)", "0", "1", "N", "", "6"])).unwrap();
        assert!(ts.is_indexed && !ts.is_primary_key);
        assert_eq!(ts.data_type, "timestamp(6)");
        let amount = column_info(&row(["AMOUNT", "NUMBER", "0", "0", "Y", "12", "2"])).unwrap();
        assert_eq!(
            (
                amount.name.as_str(),
                amount.numeric_precision,
                amount.numeric_scale
            ),
            ("AMOUNT", Some(12), Some(2))
        );
        assert!(column_info(&row(["X", "NUMBER", "0", "0", "Y", "", ""])[..6]).is_none());
    }

    /// A stamp finer than a microsecond is refused as a cursor at run, so init marks it.
    #[test]
    fn init_marks_the_stamps_the_oracle_run_refuses_as_a_cursor() {
        let stamp = |data_type: &str, scale: &str| {
            let row = ["UPDATED_AT", data_type, "0", "1", "N", "", scale]
                .map(|c| (!c.is_empty()).then(|| c.to_string()));
            let column = column_info(&row).unwrap();
            assert!(init::is_timestamp_type(&column.data_type));
            (column.data_type, column.not_cursor)
        };
        assert_eq!(stamp("TIMESTAMP(9)", "9"), ("timestamp(9)".into(), true));
        assert_eq!(stamp("TIMESTAMP(6)", "6"), ("timestamp(6)".into(), false));
        assert_eq!(
            stamp("TIMESTAMP(6) WITH TIME ZONE", "6"),
            ("timestamp(6) with time zone".into(), false)
        );
    }

    #[test]
    fn an_explicit_schema_folds_and_placeholders_mean_the_current_one() {
        assert_eq!(explicit_owner(Some(" rivet ")).as_deref(), Some("RIVET"));
        assert_eq!(explicit_owner(Some("\"Mixed\"")).as_deref(), Some("Mixed"));
        assert_eq!(explicit_owner(Some("public")), None);
        assert_eq!(explicit_owner(Some("  ")), None);
        assert_eq!(explicit_owner(None), None);
    }

    #[test]
    fn a_catalog_literal_doubles_its_quotes() {
        assert_eq!(lit("O'NEIL"), "O''NEIL");
    }
}
