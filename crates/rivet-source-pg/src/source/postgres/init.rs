use crate::error::codes;
use anyhow::OrCode as _;
use postgres::Client;

use crate::config::{SourceType, TlsConfig};
use crate::error::Result;
use crate::types::ColumnOverrides;

use crate::source::init::{self, ColumnInfo, TableInfo};

/// Open the one client shared across the whole init run (`list_tables` plus every per-table `introspect`.
fn connect(url: &str, tls: Option<&TlsConfig>) -> Result<Client> {
    let from_url;
    let tls = match tls {
        Some(t) => Some(t),
        None => {
            from_url = crate::source::url_tls(url).1;
            from_url.as_ref()
        }
    };
    crate::source::postgres::connect_client(url, tls)
}

/// Tables and views in a PostgreSQL schema (`information_schema`).
fn list_tables(client: &mut Client, schema: &str) -> Result<Vec<String>> {
    let rows = client
        .query(
            "SELECT table_name FROM information_schema.tables
         WHERE table_schema = $1 AND table_type IN ('BASE TABLE', 'VIEW')
         ORDER BY table_name",
            &[&schema],
        )
        .or_code(&codes::SOURCE_QUERY_FAILED)?;
    Ok(rows.into_iter().map(|r| r.get::<_, String>(0)).collect())
}

/// Columns leading a valid, non-partial btree index — the only ones a range window can seek on.
const LEADING_BTREE_KEY_SQL: &str = "SELECT a.attname
     FROM pg_index i
     JOIN pg_class ic ON ic.oid = i.indexrelid
     JOIN pg_am am ON am.oid = ic.relam
     JOIN pg_attribute a ON a.attrelid = i.indrelid
         AND a.attnum = i.indkey[0]
     WHERE i.indrelid = to_regclass(quote_ident($1) || '.' || quote_ident($2))
       AND i.indrelid IS NOT NULL
       AND am.amname = 'btree'
       AND i.indisvalid AND i.indisready
       AND i.indpred IS NULL";

/// Whether the bare name of `schema.table` finds another relation for this login, or none.
fn hidden(client: &mut Client, schema: &str, table: &str) -> Result<bool> {
    let row = client
        .query_one(
            "SELECT to_regclass(quote_ident($1)) \
             IS DISTINCT FROM to_regclass(quote_ident($2) || '.' || quote_ident($1))",
            &[&table, &schema],
        )
        .or_code(&codes::SOURCE_QUERY_FAILED)?;
    Ok(row.get(0))
}

/// A column as `information_schema.columns` describes it: its type, `is_nullable` and `(numeric_precision, numeric_scale)`, with whether it is in the primary key and leads an index.
fn declared_column(
    name: String,
    data_type: String,
    is_nullable: &str,
    (precision, scale): (Option<i32>, Option<i32>),
    (is_primary_key, is_indexed): (bool, bool),
) -> ColumnInfo {
    ColumnInfo {
        is_primary_key,
        is_indexed,
        name,
        data_type,
        is_nullable: is_nullable.eq_ignore_ascii_case("YES"),
        numeric_precision: precision.and_then(|p| u32::try_from(p).ok()),
        numeric_scale: scale.map(declared_scale),
        ..Default::default()
    }
}

/// The scale of a `numeric(p,s)` as declared: PostgreSQL 15 and later report a negative one as an 11-bit value (-2 as 2046), and no declared scale exceeds 1000.
fn declared_scale(reported: i32) -> i32 {
    match reported {
        1001..=2047 => reported - 2048,
        _ => reported,
    }
}

fn introspect(client: &mut Client, schema: &str, table: &str) -> Result<init::Introspected> {
    let row_estimate: i64 = client
        .query_opt(
            "SELECT reltuples::pg_catalog.int8 FROM pg_class
             WHERE relname = $1 AND relnamespace = (
                 SELECT oid FROM pg_namespace WHERE nspname = $2
             )",
            &[&table, &schema],
        )
        .or_code(&codes::SOURCE_QUERY_FAILED)?
        .and_then(|row| row.get::<_, Option<i64>>(0))
        .unwrap_or(0)
        .max(0);

    let total_bytes: Option<i64> = client
        .query_opt(
            "SELECT pg_total_relation_size(c.oid)::pg_catalog.int8
             FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
             WHERE c.relname = $1 AND n.nspname = $2 AND c.relkind IN ('r','p','m')",
            &[&table, &schema],
        )
        .ok()
        .flatten()
        .and_then(|row| row.get::<_, Option<i64>>(0))
        .filter(|v| *v > 0);

    let pk_rows = client
        .query(
            "SELECT a.attname
         FROM pg_index i
         JOIN pg_attribute a ON a.attrelid = i.indrelid
             AND a.attnum = ANY(i.indkey)
         WHERE i.indrelid = to_regclass(quote_ident($1) || '.' || quote_ident($2))
           AND i.indrelid IS NOT NULL
           AND i.indisprimary",
            &[&schema, &table],
        )
        .or_code(&codes::SOURCE_QUERY_FAILED)?;
    let pk_cols: std::collections::HashSet<String> =
        pk_rows.iter().map(|r| r.get::<_, String>(0)).collect();

    let indexed_rows = client
        .query(LEADING_BTREE_KEY_SQL, &[&schema, &table])
        .or_code(&codes::SOURCE_QUERY_FAILED)?;
    let indexed_cols: std::collections::HashSet<String> =
        indexed_rows.iter().map(|r| r.get::<_, String>(0)).collect();

    let col_rows = client
        .query(
            "SELECT column_name, data_type, is_nullable, numeric_precision, numeric_scale
         FROM information_schema.columns
         WHERE table_schema = $1 AND table_name = $2
         ORDER BY ordinal_position",
            &[&schema, &table],
        )
        .or_code(&codes::SOURCE_QUERY_FAILED)?;

    if col_rows.is_empty() {
        return Err(init::table_not_found(&format!("{schema}.{table}")));
    }

    let mut columns: Vec<ColumnInfo> = col_rows
        .iter()
        .map(|row| {
            let name: String = row.get(0);
            let keys = (pk_cols.contains(&name), indexed_cols.contains(&name));
            let digits = (row.get(3), row.get(4));
            declared_column(name, row.get(1), row.get(2), digits, keys)
        })
        .collect();
    let unreadable = init::probe_keyset_refusals(
        SourceType::Postgres,
        &mut columns,
        crate::source::postgres::type_mappings_on(
            client,
            &init::select_all(crate::sql::dialect::SqlEngine::Postgres, &[schema, table]),
            &ColumnOverrides::default(),
        ),
        || Ok(Vec::new()),
    )?;

    let info = TableInfo {
        cdc_capture_instance: None,
        hidden: hidden(client, schema, table)?,
        cdc_unmineable: None,
        density: None,
        schema: schema.to_string(),
        table: table.to_string(),
        row_estimate,
        total_bytes,
        columns,
    };
    Ok((info, unreadable))
}

/// First-run density probe (#148), PostgreSQL leg.
fn density_probe(client: &mut Client, info: &mut init::TableInfo) {
    use init::density::*;

    const PG_PROBE_LINE: i64 = 5_000_000;
    let catalog = info.row_estimate;
    if (1..PG_PROBE_LINE).contains(&catalog) {
        return;
    }
    let q_ident = |s: &str| format!("\"{}\"", s.replace('"', "\"\""));
    let rel = format!("{}.{}", q_ident(&info.schema), q_ident(&info.table));
    let Some(key) = info.best_chunk_column().map(str::to_string) else {
        let counted = (catalog < 1_000_000)
            .then(|| {
                client
                    .query_one(&format!("SELECT COUNT(*)::pg_catalog.int8 FROM {rel}"), &[])
                    .ok()
                    .and_then(|r| r.try_get::<_, i64>(0).ok())
            })
            .flatten();
        info.density = Some(match counted {
            Some(n) => {
                info.row_estimate = n;
                DensityProbe {
                    rows: n,
                    density: 0.0,
                    method: EstimateMethod::Counted,
                    catalog_rows: catalog,
                    k: 0,
                    w: 0,
                }
            }
            None => DensityProbe {
                rows: catalog,
                density: 0.0,
                method: EstimateMethod::Unverified,
                catalog_rows: catalog,
                k: 0,
                w: 0,
            },
        });
        return;
    };
    let kq = q_ident(&key);
    let Ok(row) = client.query_one(
        &format!("SELECT MIN({kq})::pg_catalog.int8, MAX({kq})::pg_catalog.int8 FROM {rel}"),
        &[],
    ) else {
        return;
    };
    let (Some(min), Some(max)): (Option<i64>, Option<i64>) = (row.get(0), row.get(1)) else {
        return;
    };
    let offsets = stratified_offsets(min, max, PROBE_K, PROBE_W);
    if offsets.is_empty() {
        return;
    }
    let mut counts = Vec::with_capacity(offsets.len());
    for off in &offsets {
        let hi = window_end(*off, PROBE_W);
        match client.query_one(
            &format!("SELECT COUNT(*) FROM {rel} WHERE {kq} BETWEEN {off} AND {hi}"),
            &[],
        ) {
            Ok(r) => counts.push(r.get::<_, i64>(0)),
            Err(_) => return,
        }
    }
    let sampled: i64 = counts.iter().sum();
    if !init::density::probe_trustworthy(sampled, offsets.len()) {
        info.density = Some(DensityProbe {
            rows: catalog,
            density: 0.0,
            method: EstimateMethod::Unverified,
            catalog_rows: catalog,
            k: offsets.len(),
            w: PROBE_W,
        });
        return;
    }
    let (rows, density) = estimate_from_windows(min, max, &counts, PROBE_W);
    info.row_estimate = rows;
    info.density = Some(DensityProbe {
        rows,
        density,
        method: EstimateMethod::Probed,
        catalog_rows: catalog,
        k: offsets.len(),
        w: PROBE_W,
    });
}

/// Read one `--table` and probe its density.
fn introspect_table(req: &init::TableRequest<'_>) -> Result<TableInfo> {
    let mut client = connect(req.url, req.tls)?;
    let mut info = init::require_readable(introspect(
        &mut client,
        req.schema.unwrap_or("public"),
        req.name,
    )?)?;
    density_probe(&mut client, &mut info);
    Ok(info)
}

/// Read every table of the schema the filter keeps, probing each one's density.
fn scan(req: &init::ScanRequest<'_>, unreadable: &mut Vec<String>) -> Result<Vec<TableInfo>> {
    let sch = init::named_schema(req.schema).unwrap_or("public");
    let mut client = connect(req.url, req.tls)?;
    let names = init::retain_filtered(
        init::catalog_order(list_tables(&mut client, sch)?),
        req.filter,
    );
    let mut out = Vec::with_capacity(names.len());
    for n in names {
        if let Some(mut info) = init::scan_step(introspect(&mut client, sch, &n), unreadable)? {
            density_probe(&mut client, &mut info);
            out.push(info)
        }
    }
    Ok(out)
}

/// The scope a schema scan reports: the schema, `public` when none is named.
fn schema_scope(_url: &str, schema: Option<&str>) -> Result<String> {
    let sch = init::named_schema(schema).unwrap_or("public");
    Ok(format!("PostgreSQL schema \"{sch}\""))
}

/// What `rivet init` reads from and writes for PostgreSQL.
pub(super) fn answers() -> init::InitEngine {
    init::InitEngine {
        introspect_table,
        scan,
        schema_scope,
        table_scope: init::quoted_schema_table,
        header_names_schema: true,
        relation_names_schema: true,
        path_names_schema: true,
        unquoted: init::Unquoted::FoldsLower,
        cdc_baseline: init::CdcBaseline::RecipesInPublic,
        cdc_stream: init::CdcStream::Slot,
        full_reads_table: true,
        table_only: false,
        standby_drains_unbounded: true,
        wide_rows_one_worker: false,
    }
}

#[cfg(test)]
mod tests {
    use crate::source::postgres::init::LEADING_BTREE_KEY_SQL;

    /// A catalog row keeps its name, type, nullability and declared digits.
    #[test]
    fn a_catalog_row_is_the_column_it_describes() {
        let of = |nullable, digits, keys| {
            crate::source::postgres::init::declared_column(
                "amount".into(),
                "numeric".into(),
                nullable,
                digits,
                keys,
            )
        };
        let c = of("YES", (Some(5), Some(2046)), (true, false));
        assert_eq!(
            (c.name.as_str(), c.data_type.as_str()),
            ("amount", "numeric")
        );
        assert_eq!((c.numeric_precision, c.numeric_scale), (Some(5), Some(-2)));
        assert!(c.is_nullable && c.is_primary_key && !c.is_indexed);
        let c = of("NO", (None, None), (false, true));
        assert_eq!((c.numeric_precision, c.numeric_scale), (None, None));
        assert!(!c.is_nullable && !c.is_primary_key && c.is_indexed);
    }

    /// A scale PostgreSQL reports in 11 bits is read back as the negative one it was declared with.
    #[test]
    fn a_reported_scale_is_the_declared_one() {
        let declared = [0, 7, 1000, 2046, 1048].map(crate::source::postgres::init::declared_scale);
        assert_eq!(declared, [0, 7, 1000, -2, -1000]);
    }

    /// H26: a non-leading, INCLUDE, hash/gin/brin, partial or invalid index position does not make a column range-seekable, so init must not call it indexed (preflight's leading-btree rule).
    #[test]
    fn indexed_means_leading_key_of_a_valid_full_btree() {
        let sql = LEADING_BTREE_KEY_SQL;
        assert!(sql.contains("a.attnum = i.indkey[0]"), "{sql}");
        assert!(!sql.contains("ANY(i.indkey)"), "{sql}");
        assert!(sql.contains("am.amname = 'btree'"), "{sql}");
        assert!(sql.contains("i.indisvalid AND i.indisready"), "{sql}");
        assert!(sql.contains("i.indpred IS NULL"), "{sql}");
    }
}
