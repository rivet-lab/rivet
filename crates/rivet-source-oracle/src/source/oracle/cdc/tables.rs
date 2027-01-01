//! The captured tables: what the catalog says of them, and which of them LogMiner cannot mine.

use crate::error::Result;
use crate::source::cdc::OpenedKeys;
use crate::source::cdc::ReadableColumns;
use crate::source::engine_interface::SourceLink;
use crate::source::oracle::Ora;
use crate::source::oracle::OracleSource;
use crate::source::oracle::cdc::cell::ColKind;
use crate::source::oracle::cdc::history::{history_denied, rights_sql};
use crate::source::oracle::cdc::query::{rows, scalar};
use crate::source::oracle::ddl::RowMove;
use crate::source::oracle::{
    KEYS_SQL, NAMED_OR_CURRENT_SCHEMA, TextRows, captured_relation, columns_of_kind,
    owner_and_table, rows_about,
};
use oracledb::Connection;
use std::collections::HashMap;
use std::sync::Arc;

/// LogMiner returns names over 30 bytes as `UNSUPPORTED`.
const MAX_MINED_NAME: usize = 30;

/// Three select-list entries per column under Oracle's 1000-entry cap.
const MAX_COLUMNS: usize = 300;

/// Where the values of a table's changes come from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Values {
    /// LogMiner prints them.
    Log,
    /// LogMiner prints no value of some column, so the changed rows are read from the row history.
    History {
        /// Whether no row can be longer than a block, which is asked of a table without a large column.
        fits_a_block: bool,
    },
}

/// A configured table resolved to the catalog, with the spelling its events carry.
#[derive(Debug, Clone)]
pub(super) struct Captured {
    pub(super) owner: String,
    pub(super) table: String,
    pub(super) ev_schema: String,
    pub(super) ev_table: String,
    pub(super) columns: Vec<(String, ColKind)>,
    pub(super) names: Arc<[String]>,
    /// Whether a row keeps its ROWID for a whole transaction: a heap table without row movement.
    pub(super) rowid_stable: bool,
    pub(super) values: Values,
    /// The tables whose truncate or partition DDL can reach this one's rows through a foreign key or a cluster: schema, and name when the account may read it.
    pub(super) parents: Vec<(String, Option<String>)>,
    /// The primary key in key order, empty for a table without one.
    pub(super) key: Vec<String>,
}

impl Values {
    /// Those of a table read `from_history` or not, whose rows `fit` a block: asked only without a `large` column.
    fn of(from_history: bool, large: bool, fit: impl FnOnce() -> Result<bool>) -> Result<Self> {
        if !from_history {
            return Ok(Self::Log);
        }
        Ok(Self::History {
            fits_a_block: !large && fit()?,
        })
    }
}

impl Captured {
    /// Whether the changed rows are read from the row history.
    pub(super) fn reads_history(&self) -> bool {
        self.values != Values::Log
    }
}

/// The key read of each table, by the name it is configured under; `captured` is in the order of `configured`.
pub(super) fn keys_of(configured: &[String], captured: &[Captured]) -> OpenedKeys {
    if seeded!("oracle-cdc-asks-the-key-again", true, false) {
        return OpenedKeys::NOT_READ;
    }
    let keys = captured.iter().map(|t| t.key.clone());
    OpenedKeys::of(configured.iter().cloned().zip(keys))
}

/// Whether a ROWID LogMiner printed names a row: past the object number it is not all zeros.
pub(super) fn names_a_row(rowid: &str) -> bool {
    rowid
        .get(6..)
        .is_some_and(|tail| tail.bytes().any(|b| b != b'A'))
}

/// A mined change's row identity: its ROWID on a table where it is stable, `None` elsewhere and for an UPDATE that changed no value, whose redo names no row.
pub(crate) fn row_identity(
    rowid: Option<&str>,
    stable: bool,
    unchanged: bool,
    owner: &str,
    table: &str,
) -> Result<Option<String>> {
    let named = rowid.filter(|r| names_a_row(r));
    if !stable || (unchanged && named.is_none()) {
        return Ok(None);
    }
    let Some(r) = named else {
        crate::rivet_bail!(
            crate::error::codes::SOURCE_CDC_UNDECODABLE,
            "oracle cdc: LogMiner gave a change to heap table `{owner}.{table}` no row id ({}). \
             rivet pairs the key moves of one statement by it, so it refuses rather than guess. \
             {}",
            rowid.unwrap_or("NULL"),
            crate::source::cdc::checkpoint_identity::RECOVER
        );
    };
    Ok(Some(r.to_string()))
}

/// The configured `[owner.]table` split the way routing compares it.
fn event_spelling(configured: &str) -> (String, String) {
    match configured.rsplit_once('.') {
        Some((o, t)) => (o.to_string(), t.to_string()),
        None => (String::new(), configured.to_string()),
    }
}

/// One column as `all_tab_cols` describes it, for the check that LogMiner can capture its table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogColumn {
    pub name: String,
    pub data_type: String,
    pub identity: bool,
    pub(crate) virtual_col: bool,
}

/// The columns of the table `owner_pred`.`table_pred` name (SQL predicates), as the capture reads them.
pub fn catalog_columns_sql(owner_pred: &str, table_pred: &str) -> String {
    format!(
        "SELECT owner, table_name, column_name, data_type, identity_column, \
                virtual_column, char_length, char_used FROM all_tab_cols \
          WHERE owner = {owner_pred} AND table_name = {table_pred} AND hidden_column = 'NO' \
          ORDER BY column_id"
    )
}

/// [`catalog_columns_sql`] of `:own.:tab`, for [`rows_about`]; one text for both sessions of a run, so the server parses it once.
pub(crate) fn bound_columns_sql() -> String {
    catalog_columns_sql(NAMED_OR_CURRENT_SCHEMA, ":tab")
}

/// The server's major version, which decides whether LogMiner mines a table with an identity column.
pub const MAJOR_VERSION_SQL: &str = "SELECT TO_CHAR(MAX(TO_NUMBER(REGEXP_SUBSTR(version, '^[0-9]+')))) \
     FROM product_component_version";

/// Why LogMiner cannot capture `owner.table` whole, or `None` when it can.
pub fn unmineable(owner: &str, table: &str, cols: &[CatalogColumn], major: u32) -> Option<String> {
    if owner.len() > MAX_MINED_NAME || table.len() > MAX_MINED_NAME {
        return Some(format!(
            "oracle cdc: `{owner}.{table}` has a name over {MAX_MINED_NAME} bytes, which LogMiner \
             reports as UNSUPPORTED and never decodes"
        ));
    }
    let mut refused = Vec::new();
    for c in cols {
        let name = &c.name;
        if name.len() > MAX_MINED_NAME || name.contains(['.', '"', '\'']) {
            refused.push(format!("{name} (a name LogMiner cannot address)"));
        } else if c.virtual_col {
            refused.push(format!(
                "{name} (a virtual column: it has no redo, so every change would carry NULL)"
            ));
        } else if c.identity && major < 23 {
            refused.push(format!(
                "{name} (an identity column: LogMiner ignores the whole table before 23)"
            ));
        }
        if ColKind::of(&c.data_type).is_none() {
            refused.push(format!("{name} {}", c.data_type));
        }
    }
    if !refused.is_empty() {
        return Some(format!(
            "oracle cdc: `{owner}.{table}` cannot be captured: {}. Supported: NUMBER, \
             FLOAT, BINARY_FLOAT/DOUBLE, DATE, TIMESTAMP (any zone form), VARCHAR2, NVARCHAR2, \
             CHAR, NCHAR, RAW, INTERVAL, ROWID, CLOB, NCLOB, BLOB, JSON, BOOLEAN. Export the table in batch, or capture a table without them.",
            refused.join(", ")
        ));
    }
    if cols.len() > MAX_COLUMNS {
        return Some(format!(
            "oracle cdc: `{owner}.{table}` has {} columns; rivet mines at most {MAX_COLUMNS}",
            cols.len()
        ));
    }
    None
}

/// Refuse a table [`unmineable`] names a reason for.
pub fn refuse_unmineable(
    owner: &str,
    table: &str,
    cols: &[CatalogColumn],
    major: u32,
) -> Result<()> {
    match unmineable(owner, table, cols, major) {
        Some(why) => crate::rivet_bail!(crate::error::codes::SOURCE_CDC_TABLE_UNSUPPORTED, "{why}"),
        None => Ok(()),
    }
}

/// The catalog rows of one table as `(owner, table, columns)`, refused by [`unmineable`] when LogMiner cannot capture the table whole.
fn refuse_unmineable_rows(
    rows: &[Vec<Option<String>>],
    major: u32,
) -> Result<(String, String, Vec<CatalogColumn>)> {
    let [Some(owner), Some(table), ..] = rows.first().map_or(&[][..], Vec::as_slice) else {
        crate::rivet_bail!(
            crate::error::codes::INTERNAL_SOURCE_INVARIANT,
            "oracle cdc: the catalog answered no owner and table name for a captured table"
        );
    };
    let catalog: Vec<CatalogColumn> = rows.iter().map(|r| catalog_column(r)).collect();
    refuse_unmineable(owner, table, &catalog, major)?;
    Ok((owner.clone(), table.clone(), catalog))
}

/// Refuse `configured` when LogMiner cannot capture it whole, asked through the catalog reads of `read`; a table the catalog does not show is left to the run.
pub(crate) fn refuse_unmineable_by(
    configured: &str,
    mut read: impl FnMut(&str) -> Result<Vec<Vec<Option<String>>>>,
) -> Result<()> {
    let (owner, table) =
        crate::sql::oracle_catalog_preds(crate::sql::TableName::written(configured));
    let rows = read(&catalog_columns_sql(&owner, &table))?;
    if rows.is_empty() {
        return Ok(());
    }
    let major = read(MAJOR_VERSION_SQL)?
        .first()
        .and_then(|r| r.first().cloned().flatten())
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    refuse_unmineable_rows(&rows, major).map(|_| ())
}

/// The catalog row `(owner, table, column, type, identity, virtual, ..)` as a [`CatalogColumn`].
pub fn catalog_column(r: &[Option<String>]) -> CatalogColumn {
    let cell = |i: usize| r.get(i).cloned().flatten().unwrap_or_default();
    CatalogColumn {
        name: cell(2),
        data_type: cell(3),
        identity: cell(4) == "YES",
        virtual_col: cell(5) == "YES",
    }
}

/// The grants a `columns_from: grants` run resolved before its anchor, by configured table.
pub(crate) type Grants = Arc<HashMap<String, ReadableColumns>>;

/// The columns of `configured` the run may deliver: the catalog's, narrowed to the resolved grants when there are any.
pub(crate) fn under_grants(
    columns: Vec<(String, ColKind)>,
    configured: &str,
    grants: Option<&HashMap<String, ReadableColumns>>,
) -> Result<Vec<(String, ColKind)>> {
    let Some(grants) = grants else {
        return Ok(columns);
    };
    let Some(readable) = grants.get(configured) else {
        crate::rivet_bail!(
            crate::error::codes::SOURCE_CDC_GRANTS_CHANGED,
            "oracle cdc: `{configured}` was not part of the grants this run resolved under \
             `columns_from: grants`; nothing was read or written"
        );
    };
    if let Some(gone) = readable
        .columns
        .iter()
        .find(|c| !columns.iter().any(|(n, _)| n == *c))
    {
        crate::rivet_bail!(
            crate::error::codes::SOURCE_CDC_GRANTS_CHANGED,
            "oracle cdc: `{configured}` no longer has the column `{gone}` the run resolved under \
             `columns_from: grants`; nothing was read or written"
        );
    }
    Ok(columns
        .into_iter()
        .filter(|(n, _)| readable.columns.contains(n))
        .collect())
}

/// The server's major version from the `MAJOR_VERSION_SQL` answer, `0` when it does not say.
fn major_of(answer: Option<String>) -> u32 {
    answer.and_then(|v| v.parse().ok()).unwrap_or(0)
}

/// The catalog of the configured table `cfg` as `(owner, table, columns)` from its catalog `cols`, refused by code when it is missing or LogMiner cannot capture it whole.
fn catalog_of(
    cfg: &str,
    cols: &[Vec<Option<String>>],
    major: u32,
) -> Result<(String, String, Vec<CatalogColumn>)> {
    if cols.is_empty() {
        crate::rivet_bail!(
            crate::error::codes::SOURCE_TABLE_NOT_FOUND,
            "oracle cdc: table `{cfg}` not found or not readable — Oracle stores unquoted names \
             upper-case; check the spelling and that the capture user can SELECT it"
        )
    }
    refuse_unmineable_rows(cols, major)
}

/// Refuse, by the code a run raises, a configured table LogMiner cannot capture whole; `check` asks it before any run.
pub fn refuse_uncapturable_tables(source: SourceLink<'_>, tables: &[String]) -> Result<()> {
    OracleSource::asked(source, |src| {
        let major = major_of(scalar(&src.conn, MAJOR_VERSION_SQL)?);
        refuse_unmineable_tables(tables, major, |cfg| {
            let (owner, table) =
                crate::sql::oracle_catalog_preds(crate::sql::TableName::written(cfg));
            rows(&src.conn, &catalog_columns_sql(&owner, &table))
        })
    })
}

/// The first of `tables` whose catalog rows, read by `read`, are empty or LogMiner cannot mine is refused by code; later tables are not read.
fn refuse_unmineable_tables(
    tables: &[String],
    major: u32,
    mut read: impl FnMut(&str) -> Result<Vec<Vec<Option<String>>>>,
) -> Result<()> {
    tables
        .iter()
        .try_for_each(|cfg| catalog_of(cfg, &read(cfg)?, major).map(drop))
}

pub(super) fn resolve_tables(
    conn: &Connection,
    configured: &[String],
    grants: Option<&HashMap<String, ReadableColumns>>,
) -> Result<Vec<Captured>> {
    let major = major_of(scalar(conn, MAJOR_VERSION_SQL)?);
    let columns_sql = bound_columns_sql();
    let mut out = Vec::new();
    for cfg in configured {
        let cols = match owner_and_table(&captured_relation(cfg)) {
            Some((owner, table)) => {
                let owner = seeded!(
                    "cdc-table-name-read-as-written",
                    cfg.rsplit_once('.').map(|(o, _)| o.to_string()),
                    owner
                );
                rows_about(conn, &columns_sql, owner.as_deref(), &table)?
            }
            None => Vec::new(),
        };
        if seeded!("cdc-table-not-checked-at-open", cols.is_empty(), false) {
            continue;
        }
        let (o, t, catalog) = catalog_of(cfg, &cols, major)?;
        let columns: Vec<(String, ColKind)> = under_grants(
            catalog
                .iter()
                .filter_map(|c| ColKind::of(&c.data_type).map(|k| (c.name.clone(), k)))
                .collect(),
            cfg,
            grants,
        )?;
        let (ev_schema, ev_table) = event_spelling(cfg);
        let names: Arc<[String]> = columns.iter().map(|(n, _)| n.clone()).collect();
        let rowid_stable = rows_about(
            conn,
            "SELECT 'Y' FROM all_tables WHERE owner = :own AND table_name = :tab \
                AND row_movement = 'DISABLED' AND iot_type IS NULL",
            Some(&o),
            &t,
        )?
        .iter()
        .flatten()
        .any(Option::is_some);
        let from_history = catalog
            .iter()
            .filter_map(|c| ColKind::of(&c.data_type))
            .any(ColKind::is_unprinted);
        refuse_a_wandering_rowid(&o, &t, from_history, rowid_stable)?;
        let mut keys = Some(rows_about(conn, KEYS_SQL, Some(&o), &t)?);
        let key = columns_of_kind("P", keys.iter().flatten());
        let parents = parents_of(&o, &t, &mut |o, t| {
            let keys = match keys.take() {
                Some(read) => read,
                None => rows_about(conn, KEYS_SQL, Some(o), t)?,
            };
            parents_step(conn, (o, t), &keys)
        })?;
        let values = Values::of(from_history, holds_large(&catalog), || {
            let rows = rows_about(conn, LENGTH_SQL, Some(&o), &t)?;
            Ok(fits_any_block(rows.first().map_or(&[], Vec::as_slice)))
        })?;
        out.push(Captured {
            owner: o,
            table: t,
            ev_schema,
            ev_table,
            columns,
            names,
            rowid_stable,
            values,
            parents,
            key,
        });
    }
    Ok(out)
}

/// How long a row of `:own.:tab` can be, and its columns, hidden ones included.
const LENGTH_SQL: &str = "SELECT TO_CHAR(SUM(data_length)), TO_CHAR(COUNT(*)) FROM all_tab_cols \
     WHERE owner = :own AND table_name = :tab";

/// The longest row that fits the smallest block a database can have, 2,048 bytes, beside its header.
const SMALLEST_ROOM: u64 = 1_700;

/// The most columns one piece of a row holds.
const PIECE_COLUMNS: u64 = 255;

/// Whether a row of the table [`LENGTH_SQL`] answers `row` for fits one block of any size.
fn fits_any_block(row: &[Option<String>]) -> bool {
    let number = |i: usize| row.get(i)?.as_deref()?.parse::<u64>().ok();
    let (Some(bytes), Some(columns)) = (number(0), number(1)) else {
        return false;
    };
    columns < PIECE_COLUMNS && bytes + 3 * columns < SMALLEST_ROOM
}

/// Whether a column of `catalog` holds large values.
fn holds_large(catalog: &[CatalogColumn]) -> bool {
    let kinds = catalog.iter().filter_map(|c| ColKind::of(&c.data_type));
    kinds.into_iter().any(ColKind::is_large)
}

/// Refuse a table read `from_history` whose ROWIDs are not `stable`: its rows are asked for by ROWID.
fn refuse_a_wandering_rowid(
    owner: &str,
    table: &str,
    from_history: bool,
    stable: bool,
) -> Result<()> {
    if from_history && !stable {
        crate::rivet_bail!(
            crate::error::codes::SOURCE_CDC_TABLE_UNSUPPORTED,
            "oracle cdc: `{owner}.{table}` cannot be captured: a CLOB, NCLOB, BLOB, JSON or BOOLEAN \
             column is read from the row history by ROWID, and the rows of an index-organized \
             table or one with ENABLE ROW MOVEMENT do not keep theirs. Export the table in \
             batch, or ALTER TABLE \"{owner}\".\"{table}\" DISABLE ROW MOVEMENT"
        );
    }
    Ok(())
}

/// The tables one step up from `:own.:tab` over a cascading or partitioning foreign key.
const PARENTS_SQL: &str = "SELECT c.r_owner, p.table_name \
     FROM all_constraints c LEFT JOIN all_constraints p \
     ON p.owner = c.r_owner AND p.constraint_name = c.r_constraint_name \
     WHERE c.owner = :own AND c.table_name = :tab AND c.constraint_type = 'R' \
     AND (c.delete_rule = 'CASCADE' OR c.constraint_name IN (SELECT ref_ptn_constraint_name \
     FROM all_part_tables WHERE owner = :own AND table_name = :tab))";

/// The rows [`parents_of`] asks for one table with these `keys`: its cluster, and the parents of its foreign keys when it has any.
fn parents_step(
    conn: &Connection,
    (owner, table): (&str, &str),
    keys: &TextRows,
) -> Result<TextRows> {
    let mut found = rows_about(
        conn,
        "SELECT cluster_owner, cluster_name FROM all_tables \
          WHERE owner = :own AND table_name = :tab AND cluster_name IS NOT NULL",
        Some(owner),
        table,
    )?;
    if !columns_of_kind("R", keys).is_empty() {
        found.extend(rows_about(conn, PARENTS_SQL, Some(owner), table)?);
    }
    Ok(found)
}

/// Every table above `owner.table` whose emptied rows take this one's with them.
fn parents_of(
    owner: &str,
    table: &str,
    step: &mut dyn FnMut(&str, &str) -> Result<TextRows>,
) -> Result<Vec<(String, Option<String>)>> {
    let mut found: Vec<(String, Option<String>)> = Vec::new();
    let mut open = vec![(owner.to_string(), table.to_string())];
    while let Some((o, t)) = open.pop() {
        for row in step(&o, &t)? {
            let mut cells = row.into_iter();
            let Some(schema) = cells.next().flatten() else {
                continue;
            };
            let parent = (schema, cells.next().flatten());
            if found.contains(&parent) {
                continue;
            }
            if let (schema, Some(name)) = &parent {
                open.push((schema.clone(), name.clone()));
            }
            found.push(parent);
        }
    }
    Ok(found)
}

/// Why a table's redo cannot carry a whole row image, from its supplemental log groups.
pub(crate) fn logging_gap(
    owner: &str,
    table: &str,
    db_all: bool,
    groups: &[String],
) -> Option<String> {
    if db_all || groups.iter().any(|g| g == "ALL COLUMN LOGGING") {
        return None;
    }
    Some(format!(
        "`{owner}.{table}` has no ALL COLUMNS supplemental logging, so an UPDATE's redo carries \
         only the changed columns and a DELETE's only the key. Run as a DBA: ALTER TABLE \
         \"{owner}\".\"{table}\" ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS"
    ))
}

/// The first captured table whose redo cannot carry a whole row, with the statement that fixes it.
pub(super) fn logging_check(conn: &Connection, tables: &[Captured]) -> Result<Option<String>> {
    let db_all = scalar(conn, "SELECT supplemental_log_data_all FROM v$database")
        .ok()
        .flatten()
        .is_some_and(|v| v == "YES");
    for t in tables {
        let groups: Vec<String> = rows_about(
            conn,
            "SELECT log_group_type FROM all_log_groups WHERE owner = :own AND table_name = :tab",
            Some(&t.owner),
            &t.table,
        )?
        .into_iter()
        .filter_map(|r| r.into_iter().next().flatten())
        .collect();
        if let Some(why) = logging_gap(&t.owner, &t.table, db_all, &groups) {
            return Ok(Some(why));
        }
    }
    Ok(None)
}

/// The captured table a row-moving DDL reaches: the one LogMiner files it under, one it names, or a child of one it names.
pub(super) fn moved_table<'t>(
    tables: &'t [Captured],
    moved: &RowMove,
    filed: (&str, &str),
    user: &str,
) -> Option<&'t Captured> {
    let names = |owner: &str, table: &str| {
        moved.tables.iter().any(|n| {
            n.table == table
                && match &n.schema {
                    Some(s) => s == owner,
                    None => owner == filed.0 || owner == user,
                }
        })
    };
    let from_parent = |t: &Captured| {
        moved.reaches_children
            && t.parents.iter().any(|(schema, name)| match name {
                Some(name) => names(schema, name),
                None => moved.cascade && schema == filed.0,
            })
    };
    tables.iter().find(|t| {
        (t.owner == filed.0 && t.table == filed.1) || names(&t.owner, &t.table) || from_parent(t)
    })
}

/// Anchor a first run: persist the open-time frontier so an idle first run still has a start.
pub(super) fn vetted_tables(
    conn: &Connection,
    tables: &[String],
    grants: Option<&HashMap<String, ReadableColumns>>,
) -> Result<Vec<Captured>> {
    let captured = resolve_tables(conn, tables, grants)?;
    if let Some(why) = logging_check(conn, &captured)? {
        crate::rivet_bail!(
            crate::error::codes::SOURCE_CDC_PREREQUISITE,
            "oracle cdc: {why}"
        );
    }
    for t in captured.iter().filter(|t| t.reads_history()) {
        let asked = conn.query(&rights_sql(t), &[]).ora();
        asked.map_err(|e| history_denied(t, e))?;
    }
    Ok(captured)
}

#[cfg(test)]
mod tests {
    use crate::error::Result;
    use crate::source::cdc::ReadableColumns;
    use crate::source::oracle::cdc::cell::ColKind;
    use crate::source::oracle::cdc::tables::{
        CatalogColumn, MAX_COLUMNS, MAX_MINED_NAME, Values, catalog_column, catalog_of,
        event_spelling, fits_any_block, holds_large, keys_of, logging_gap, major_of, moved_table,
        parents_of, refuse_a_wandering_rowid, refuse_unmineable, refuse_unmineable_by,
        refuse_unmineable_tables, row_identity, under_grants, unmineable,
    };
    use crate::source::oracle::cdc::test_support::captured;
    use crate::source::oracle::columns_of_kind;
    use std::collections::HashMap;

    /// A row fits every block when its columns at their longest do, and it is written in one piece.
    #[test]
    fn a_row_fits_a_block_by_its_longest_columns() {
        let of = |bytes: &str, columns: &str| {
            fits_any_block(&[Some(bytes.to_string()), Some(columns.to_string())])
        };
        assert!(of("1693", "2") && !of("1694", "2"));
        assert!(of("254", "254") && !of("255", "255"));
        assert!(!fits_any_block(&[None, Some("2".into())]) && !fits_any_block(&[]));
    }

    /// The length of a row is asked only of a table read from its history without a large column.
    #[test]
    fn the_length_of_a_row_is_asked_only_where_it_decides() {
        let never = || Err(anyhow::Error::msg("asked"));
        assert_eq!(Values::of(false, false, never).unwrap(), Values::Log);
        assert_eq!(
            Values::of(true, true, never).unwrap(),
            Values::History {
                fits_a_block: false
            }
        );
        for fits_a_block in [true, false] {
            let asked = Values::of(true, false, || Ok(fits_a_block)).unwrap();
            assert_eq!(asked, Values::History { fits_a_block });
        }
        assert!(Values::of(true, false, never).is_err());
    }

    /// Only a column whose value can lie outside its row makes the log name every row.
    #[test]
    fn a_large_column_is_told_from_the_catalog() {
        for (data_type, large) in [
            ("CLOB", true),
            ("JSON", true),
            ("BOOLEAN", false),
            ("DATE", false),
        ] {
            let column = CatalogColumn {
                name: "X".into(),
                data_type: data_type.into(),
                identity: false,
                virtual_col: false,
            };
            assert_eq!(holds_large(&[column]), large, "{data_type}");
        }
    }

    fn kinds_named(names: &[&str]) -> Vec<(String, ColKind)> {
        names
            .iter()
            .map(|n| (n.to_string(), ColKind::Text))
            .collect()
    }

    fn grants_of(names: &[&str]) -> HashMap<String, ReadableColumns> {
        let columns: Vec<String> = names.iter().map(|n| n.to_string()).collect();
        HashMap::from([(
            "RIVET.T".to_string(),
            ReadableColumns {
                select: String::new(),
                columns,
                unreadable: Vec::new(),
            },
        )])
    }

    #[test]
    fn without_grants_every_catalog_column_is_kept_as_it_was() {
        let all = kinds_named(&["ID", "NAME", "PASS"]);
        assert_eq!(under_grants(all.clone(), "RIVET.T", None).unwrap(), all);
    }

    #[test]
    fn under_grants_only_the_readable_columns_are_kept_in_table_order() {
        let kept = under_grants(
            kinds_named(&["ID", "NAME", "PASS"]),
            "RIVET.T",
            Some(&grants_of(&["ID", "NAME"])),
        )
        .unwrap();
        assert_eq!(kept, kinds_named(&["ID", "NAME"]));
    }

    #[test]
    fn a_table_outside_the_resolved_grants_or_a_vanished_column_stops_by_code() {
        let code =
            |r: Result<Vec<(String, ColKind)>>| crate::error::code_of(&r.expect_err("refused"));
        let want = Some(crate::error::codes::SOURCE_CDC_GRANTS_CHANGED);
        assert_eq!(
            code(under_grants(
                kinds_named(&["ID"]),
                "RIVET.OTHER",
                Some(&grants_of(&["ID"]))
            )),
            want
        );
        assert_eq!(
            code(under_grants(
                kinds_named(&["ID"]),
                "RIVET.T",
                Some(&grants_of(&["ID", "NAME"]))
            )),
            want
        );
    }

    #[test]
    fn a_vanished_column_is_named_among_catalog_columns_that_are_all_still_there() {
        let err = under_grants(
            kinds_named(&["ID", "NAME"]),
            "RIVET.T",
            Some(&grants_of(&["ID", "NAME", "PASS"])),
        )
        .expect_err("a readable column left the catalog");
        let text = format!("{err:#}");
        assert!(text.contains("the column `PASS`"), "{text}");
        let kept = under_grants(
            kinds_named(&["ID", "NAME"]),
            "RIVET.T",
            Some(&grants_of(&["ID", "NAME"])),
        )
        .unwrap();
        assert_eq!(kept, kinds_named(&["ID", "NAME"]));
    }

    /// A row-moving DDL reaches a captured table by its filing, by name, by the session's user, or through a parent.
    #[test]
    fn a_row_moving_ddl_reaches_the_captured_tables_it_empties() {
        let mut child = captured("APP", "KID", &["ID"]);
        child.parents = vec![("APP".into(), Some("PAR".into())), ("HID".into(), None)];
        let tables = [captured("APP", "T", &["ID"]), child];
        let hit = |sql: &str, filed: (&str, &str), user: &str| {
            crate::source::oracle::ddl::row_move(sql)
                .and_then(|m| moved_table(&tables, &m, filed, user))
                .map(|t| t.table.clone())
        };
        let t = Some("T".to_string());
        let kid = Some("KID".to_string());
        assert_eq!(hit("DROP TABLE syn", ("APP", "T"), "APP"), t);
        let swap = "ALTER TABLE part EXCHANGE PARTITION p WITH TABLE t";
        assert_eq!(hit(swap, ("APP", "PART"), "SYS"), t);
        assert_eq!(hit(swap, ("OTHER", "PART"), "APP"), t);
        assert_eq!(hit(swap, ("OTHER", "PART"), "OTHER"), None);
        assert_eq!(hit("DROP TABLE other.t", ("OTHER", "T"), "APP"), None);
        assert_eq!(
            hit("TRUNCATE TABLE par CASCADE", ("APP", "PAR"), "APP"),
            kid
        );
        assert_eq!(
            hit("ALTER TABLE par DROP PARTITION p", ("APP", "X"), "APP"),
            kid
        );
        assert_eq!(
            hit("DROP TABLE par CASCADE CONSTRAINTS", ("APP", "PAR"), "APP"),
            None
        );
        assert_eq!(
            hit("TRUNCATE TABLE any CASCADE", ("HID", "ANY"), "APP"),
            kid
        );
        assert_eq!(hit("TRUNCATE TABLE any", ("HID", "ANY"), "APP"), None);
        assert_eq!(
            hit("TRUNCATE TABLE any CASCADE", ("OTHER", "ANY"), "APP"),
            None
        );
    }

    /// The key read at the open is told by the name a table is configured under, and another name is told nothing.
    #[test]
    fn the_key_read_at_the_open_is_told_by_the_configured_name() {
        let row = |kind: &str, col: &str| vec![Some(kind.to_string()), Some(col.to_string())];
        let keys = vec![
            row("P", "B"),
            row("R", "X"),
            row("P", "A"),
            vec![None, None],
        ];
        assert_eq!(columns_of_kind("P", &keys), ["B", "A"]);
        assert_eq!(columns_of_kind("R", &keys), ["X"]);
        let mut keyed = captured("APP", "T", &["A", "B"]);
        keyed.key = columns_of_kind("P", &keys);
        let tables = [captured("APP", "HEAP", &["A"]), keyed];
        let keys = keys_of(&["heap".into(), "app.t".into()], &tables);
        assert_eq!(keys.told("app.t"), Some(vec!["B".into(), "A".into()]));
        assert_eq!(keys.told("heap"), Some(Vec::new()), "it has none");
        assert_eq!(keys.told("app.other"), None);
    }

    #[test]
    fn every_table_above_a_child_is_a_parent_once() {
        let cell = |s: &str| Some(s.to_string());
        let mut asked = Vec::new();
        let found = parents_of("A", "KID", &mut |o, t| {
            asked.push(format!("{o}.{t}"));
            Ok(match t {
                "KID" => vec![vec![cell("A"), cell("PAR")], vec![cell("B"), None]],
                "PAR" => vec![vec![cell("A"), cell("TOP")], vec![cell("A"), cell("PAR")]],
                _ => vec![vec![None, None]],
            })
        })
        .unwrap();
        assert_eq!(asked, ["A.KID", "A.PAR", "A.TOP"]);
        assert_eq!(
            found,
            [
                ("A".to_string(), cell("PAR")),
                ("B".to_string(), None),
                ("A".to_string(), cell("TOP")),
            ]
        );
    }

    /// A ROWID rides only a table where it is stable; there a missing or placeholder one is refused.
    #[test]
    fn a_row_identity_is_the_rowid_of_a_stable_table_and_its_absence_is_refused() {
        assert_eq!(
            row_identity(Some("AAAVrgAAYAABQk7AAB"), true, false, "R", "T").unwrap(),
            Some("AAAVrgAAYAABQk7AAB".to_string())
        );
        for unstable in [Some("AAAVrgAAYAABQk7AAB"), Some("AAAVrnAAAAAAAAAAAA"), None] {
            assert_eq!(
                row_identity(unstable, false, false, "R", "T").unwrap(),
                None
            );
        }
        for missing in [None, Some("AAAVrnAAAAAAAAAAAA"), Some("AAAVrn")] {
            let e = row_identity(missing, true, false, "R", "T").expect_err("refused");
            assert_eq!(
                crate::error::error_code(&e),
                Some("RIVET_SOURCE_CDC_UNDECODABLE"),
                "{missing:?}"
            );
            assert!(e.to_string().contains("heap table `R.T` no row id"), "{e}");
            assert_eq!(row_identity(missing, true, true, "R", "T").unwrap(), None);
        }
        let kept = row_identity(Some("AAAVrgAAYAABQk7AAB"), true, true, "R", "T").unwrap();
        assert_eq!(kept.as_deref(), Some("AAAVrgAAYAABQk7AAB"));
    }

    /// Rows named by ROWID alone need one that stays.
    #[test]
    fn a_table_read_from_its_history_needs_rows_that_stay() {
        for (from_history, stable) in [(true, true), (false, false), (false, true)] {
            assert!(refuse_a_wandering_rowid("O", "T", from_history, stable).is_ok());
        }
        let err = refuse_a_wandering_rowid("O", "T", true, false).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_CDC_TABLE_UNSUPPORTED", 1);
        assert!(
            err.to_string()
                .contains("ALTER TABLE \"O\".\"T\" DISABLE ROW MOVEMENT")
        );
    }

    #[test]
    fn only_all_column_logging_gives_a_whole_row() {
        assert!(logging_gap("R", "T", false, &["PRIMARY KEY LOGGING".into()]).is_some());
        assert!(logging_gap("R", "T", false, &["ALL COLUMN LOGGING".into()]).is_none());
        assert!(logging_gap("R", "T", true, &[]).is_none());
    }

    #[test]
    fn an_event_carries_the_configured_spelling_so_routing_matches_it() {
        assert_eq!(
            event_spelling("rivet.orders"),
            ("rivet".into(), "orders".into())
        );
        assert_eq!(event_spelling("ORDERS"), (String::new(), "ORDERS".into()));
    }

    /// The check's catalog read refuses a table the run refuses, by the same code, and leaves a missing table to the run.
    #[test]
    fn the_catalog_read_refuses_what_the_capture_refuses() {
        let rows = |ty: &str| {
            vec![
                vec![
                    Some("O".into()),
                    Some("T".into()),
                    Some("ID".into()),
                    Some("NUMBER".into()),
                    None,
                    None,
                ],
                vec![
                    Some("O".into()),
                    Some("T".into()),
                    Some("C".into()),
                    Some(ty.into()),
                    None,
                    None,
                ],
            ]
        };
        let by = |ty: &'static str, found: bool| {
            refuse_unmineable_by("O.T", move |sql| {
                Ok(if sql.contains("product_component_version") {
                    vec![vec![Some("23".into())]]
                } else if found {
                    rows(ty)
                } else {
                    Vec::new()
                })
            })
        };
        crate::error::assert_coded(
            &by("LONG", true).unwrap_err(),
            "RIVET_SOURCE_CDC_TABLE_UNSUPPORTED",
            1,
        );
        assert!(by("VARCHAR2", true).is_ok());
        assert!(by("CLOB", true).is_ok());
        assert!(by("LONG", false).is_ok());
    }

    /// A name past LogMiner's limit, an unmined column type, or too many columns: one code, usage, exit 1.
    #[test]
    fn a_table_logminer_cannot_mine_is_refused_by_its_reason() {
        let col = |name: &str, ty: &str| CatalogColumn {
            name: name.into(),
            data_type: ty.into(),
            identity: false,
            virtual_col: false,
        };
        let id = [col("ID", "NUMBER")];
        assert_eq!(unmineable("O", "T", &id, 19), None);
        assert!(refuse_unmineable("O", "T", &id, 19).is_ok());
        let err = refuse_unmineable("O", "T", &[col("B", "LONG")], 19).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_CDC_TABLE_UNSUPPORTED", 1);
        let long_column =
            unmineable("O", "T", &[col("ID", "NUMBER"), col("B", "LONG")], 19).unwrap();
        assert!(long_column.contains("B LONG"), "{long_column}");
        let xml = unmineable("O", "T", &[col("V", "XMLTYPE")], 19).unwrap();
        assert!(xml.contains("V XMLTYPE"), "{xml}");
        let long = unmineable("O", &"T".repeat(MAX_MINED_NAME + 1), &id, 19).unwrap();
        assert!(long.contains("over 30 bytes"), "{long}");
        assert!(unmineable("O", &"T".repeat(MAX_MINED_NAME), &id, 19).is_none());
        assert!(unmineable(&"O".repeat(MAX_MINED_NAME), "T", &id, 19).is_none());
        let owner = unmineable(&"O".repeat(MAX_MINED_NAME + 1), "T", &id, 19).unwrap();
        assert!(owner.contains("over 30 bytes"), "{owner}");
        let at = "C".repeat(MAX_MINED_NAME);
        assert!(unmineable("O", "T", &[col(&at, "NUMBER")], 19).is_none());
        let over = "C".repeat(MAX_MINED_NAME + 1);
        let named = unmineable("O", "T", &[col(&over, "NUMBER")], 19).unwrap();
        assert!(named.contains("a name LogMiner cannot address"), "{named}");
        let wide: Vec<CatalogColumn> = (0..=MAX_COLUMNS)
            .map(|i| col(&format!("C{i}"), "NUMBER"))
            .collect();
        assert!(unmineable("O", "T", &wide, 19).unwrap().contains("columns"));
        assert!(unmineable("O", "T", &wide[..MAX_COLUMNS], 19).is_none());
        let identity = [CatalogColumn {
            identity: true,
            ..col("ID", "NUMBER")
        }];
        assert!(unmineable("O", "T", &identity, 19).is_some());
        assert!(unmineable("O", "T", &identity, 23).is_none());
        let virt = [CatalogColumn {
            virtual_col: true,
            ..col("V", "NUMBER")
        }];
        assert!(unmineable("O", "T", &virt, 23).is_some());
        assert!(unmineable("O", "T", &[col("A.B", "NUMBER")], 23).is_some());
        assert_eq!(
            catalog_column(&[
                Some("O".into()),
                Some("T".into()),
                Some("C".into()),
                Some("BLOB".into()),
                Some("YES".into()),
                Some("NO".into()),
            ]),
            CatalogColumn {
                name: "C".into(),
                data_type: "BLOB".into(),
                identity: true,
                virtual_col: false,
            }
        );
    }

    /// The major version is the server's number, `0` when it does not say.
    #[test]
    fn the_major_version_is_the_servers_number_or_zero() {
        assert_eq!(major_of(Some("19".into())), 19);
        assert_eq!(major_of(Some("23".into())), 23);
        assert_eq!(major_of(Some("x".into())), 0);
        assert_eq!(major_of(None), 0);
    }

    /// The tables vetted are each read once, in order, with the server's major version, and the first refusal stops the reads.
    #[test]
    fn the_tables_are_vetted_in_order_by_their_catalog_rows_and_the_first_refusal_stops() {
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
        let tables = [
            "app.a".to_string(),
            "app.b".to_string(),
            "app.c".to_string(),
        ];
        let mut read = Vec::new();
        refuse_unmineable_tables(&tables, 19, |t| {
            read.push(t.to_string());
            Ok(vec![row("ID", "NUMBER")])
        })
        .expect("every table is mineable");
        assert_eq!(read, ["app.a", "app.b", "app.c"]);
        let mut read = Vec::new();
        let err = refuse_unmineable_tables(&tables, 19, |t| {
            read.push(t.to_string());
            Ok(vec![
                row("ID", "NUMBER"),
                row("V", if t == "app.b" { "XMLTYPE" } else { "NUMBER" }),
            ])
        })
        .unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_CDC_TABLE_UNSUPPORTED", 1);
        assert!(format!("{err:#}").contains("V XMLTYPE"), "{err:#}");
        assert_eq!(read, ["app.a", "app.b"]);
        let err = refuse_unmineable_tables(&tables, 19, |_| Ok(Vec::new())).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_TABLE_NOT_FOUND", 1);
        let err = refuse_unmineable_tables(&tables, 19, |_| {
            crate::rivet_bail!(crate::error::codes::SOURCE_CDC_PREREQUISITE, "read failed")
        })
        .unwrap_err();
        assert!(format!("{err:#}").contains("read failed"), "{err:#}");
    }

    /// A catalog is its first row's owner and table with every column, refused by code when empty or LogMiner cannot mine it.
    #[test]
    fn a_catalog_is_folded_from_its_rows_and_refused_by_code() {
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
        let (o, t, cols) = catalog_of("app.docs", &[row("ID", "NUMBER"), row("N", "VARCHAR2")], 19)
            .expect("a capturable table");
        assert_eq!((o.as_str(), t.as_str(), cols.len()), ("APP", "DOCS", 2));
        let missing = catalog_of("app.docs", &[], 19).unwrap_err();
        crate::error::assert_coded(&missing, "RIVET_SOURCE_TABLE_NOT_FOUND", 1);
        assert!(
            format!("{missing:#}").contains("`app.docs` not found"),
            "{missing:#}"
        );
        let xml =
            catalog_of("app.docs", &[row("ID", "NUMBER"), row("V", "XMLTYPE")], 19).unwrap_err();
        crate::error::assert_coded(&xml, "RIVET_SOURCE_CDC_TABLE_UNSUPPORTED", 1);
        assert!(format!("{xml:#}").contains("V XMLTYPE"), "{xml:#}");
    }
}
