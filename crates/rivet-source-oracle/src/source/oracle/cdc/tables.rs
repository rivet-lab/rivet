//! The captured tables: what the catalog says of them, and which of them LogMiner cannot mine.

use crate::error::Result;
use crate::source::cdc::OpenedKeys;
use crate::source::cdc::ReadableColumns;
use crate::source::engine_interface::SourceLink;
use crate::source::oracle::OracleSource;
use crate::source::oracle::cdc::cell::ColKind;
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
    /// The tables whose truncate or partition DDL can reach this one's rows through a foreign key or a cluster: schema, and name when the account may read it.
    pub(super) parents: Vec<(String, Option<String>)>,
    /// The primary key in key order, empty for a table without one.
    pub(super) key: Vec<String>,
}

/// The key read of each table, by the name it is configured under; `captured` is in the order of `configured`.
pub(super) fn keys_of(configured: &[String], captured: &[Captured]) -> OpenedKeys {
    if seeded!("oracle-cdc-asks-the-key-again", true, false) {
        return OpenedKeys::NOT_READ;
    }
    let keys = captured.iter().map(|t| t.key.clone());
    OpenedKeys::of(configured.iter().cloned().zip(keys))
}

/// A mined change's row identity: its ROWID on a table where it is stable, `None` elsewhere and for an UPDATE that changed no value, whose redo names no row.
pub(crate) fn row_identity(
    rowid: Option<&str>,
    stable: bool,
    unchanged: bool,
    owner: &str,
    table: &str,
) -> Result<Option<String>> {
    let named = rowid.filter(|r| {
        r.get(6..)
            .is_some_and(|tail| tail.bytes().any(|b| b != b'A'))
    });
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
    columns_where(&format!(
        "owner = {owner_pred} AND table_name = {table_pred}"
    ))
}

/// The read of [`catalog_columns_sql`] over every table `which` picks.
fn columns_where(which: &str) -> String {
    format!(
        "SELECT owner, table_name, column_name, data_type, identity_column, \
                virtual_column, char_length, char_used FROM all_tab_cols \
          WHERE {which} AND hidden_column = 'NO' \
          ORDER BY owner, table_name, column_id"
    )
}

/// The SQL predicate that picks `tables`, each an owner (`None` is the session's schema) and a name as the catalog spells them.
fn any_of(tables: &[(Option<String>, String)]) -> String {
    let literal = |name: &str| format!("'{}'", name.replace('\'', "''"));
    let named: Vec<String> = (tables.iter())
        .map(|(owner, table)| {
            let owner = owner.as_deref().map_or_else(
                || "SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')".to_string(),
                literal,
            );
            format!("({owner}, {})", literal(table))
        })
        .collect();
    format!("(owner, table_name) IN ({})", named.join(", "))
}

/// The rows of `catalog`, each led by its owner and table, that are about `table` of `owner` or of the session's schema `own`.
fn about<'r>(
    catalog: &'r TextRows,
    (owner, table): &(Option<String>, String),
    own: &str,
) -> Vec<&'r Vec<Option<String>>> {
    let owner = owner.as_deref().unwrap_or(own);
    let is = |r: &Vec<Option<String>>| {
        let cell = |i: usize| r.get(i).and_then(Option::as_deref);
        cell(0) == Some(owner) && cell(1) == Some(table.as_str())
    };
    catalog.iter().filter(|r| is(r)).collect()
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
             CHAR, NCHAR, RAW, INTERVAL, ROWID. Export the table in batch (`mode: full`; a column \
             batch cannot read either, such as a BFILE, is left out by naming the others in \
             `query:`), or capture a table without them.",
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
        let mined = refuse_unmineable_tables(tables, major, |cfg| {
            let (owner, table) =
                crate::sql::oracle_catalog_preds(crate::sql::TableName::written(cfg));
            rows(&src.conn, &catalog_columns_sql(&owner, &table))
        })?;
        tables
            .iter()
            .zip(mined)
            .try_for_each(|(cfg, (owner, table))| {
                held_with_redo(&src.conn, cfg, &owner, &table).map(drop)
            })
    })
}

/// The owner and name of each of `tables`; the first whose catalog rows, read by `read`, are empty or LogMiner cannot mine is refused by code, and later tables are not read.
fn refuse_unmineable_tables(
    tables: &[String],
    major: u32,
    mut read: impl FnMut(&str) -> Result<Vec<Vec<Option<String>>>>,
) -> Result<Vec<(String, String)>> {
    let named = |cfg: &String| {
        let (owner, table, _) = catalog_of(cfg, &read(cfg)?, major)?;
        Ok((owner, table))
    };
    tables.iter().map(named).collect()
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
        let rowid_stable = held_with_redo(conn, cfg, &o, &t)? == "fixed rowids";
        let mut keys = Some(rows_about(conn, KEYS_SQL, Some(&o), &t)?);
        let key = columns_of_kind("P", keys.iter().flatten());
        let parents = parents_of(&o, &t, &mut |o, t| {
            let keys = match keys.take() {
                Some(read) => read,
                None => rows_about(conn, KEYS_SQL, Some(o), t)?,
            };
            parents_step(conn, (o, t), &keys)
        })?;
        out.push(Captured {
            owner: o,
            table: t,
            ev_schema,
            ev_table,
            columns,
            names,
            rowid_stable,
            parents,
            key,
        });
    }
    Ok(out)
}

/// How the server holds the table of a row of `all_tables`.
const HELD: &str = "CASE WHEN temporary = 'Y' THEN 'temporary' WHEN external = 'YES' THEN 'external' \
                         WHEN row_movement = 'DISABLED' AND iot_type IS NULL THEN 'fixed rowids' \
                         ELSE 'moving rowids' END";

/// What [`held_as`] says of every table and view that `which` picks, led by its owner and name.
fn held_where(which: &str) -> String {
    format!(
        "SELECT owner, table_name, held FROM ( \
           SELECT owner, table_name, {HELD} held FROM all_tables \
           UNION ALL SELECT owner, view_name, 'view' FROM all_views) \
          WHERE {which}"
    )
}

/// How the server holds `owner.table`, by the dictionary of tables and, for a name that is none, of views; empty when neither says.
fn held_as(conn: &Connection, owner: &str, table: &str) -> Result<String> {
    let said = |sql: &str| -> Result<Option<String>> {
        let rows = rows_about(conn, sql, Some(owner), table)?;
        Ok(rows.into_iter().flatten().flatten().next())
    };
    let held = said(&format!(
        "SELECT {HELD} FROM all_tables WHERE owner = :own AND table_name = :tab"
    ))?;
    let held = match held {
        Some(held) => Some(held),
        None => said("SELECT 'view' FROM all_views WHERE owner = :own AND view_name = :tab")?,
    };
    Ok(held.unwrap_or_default())
}

/// Why no redo carries a change under the name of an object [`held_as`] this, and what to do instead; `None` for a table that writes its own.
fn written_without_redo(held: &str) -> Option<(&'static str, &'static str)> {
    let found = [
        (
            "view",
            "a view: redo names the table under it, never the view",
            "Set `table:` to the table it reads, or export the view with `mode: full`",
        ),
        (
            "external",
            "an external table: its rows are in files, and a change to them writes no redo",
            "Take it out of this export and export it with `mode: full`",
        ),
        (
            "temporary",
            "a temporary table: each session sees its own rows, and their changes write no redo",
            "Set `table:` to the permanent table the rows go to",
        ),
    ]
    .into_iter()
    .find(|(name, ..)| held == *name)
    .map(|(_, what, instead)| (what, instead));
    seeded!("cdc-object-logged-elsewhere-passes", None, found)
}

/// How the server holds the configured `cfg`, `owner.table`, refused when its changes write no redo under that name.
fn held_with_redo(conn: &Connection, cfg: &str, owner: &str, table: &str) -> Result<String> {
    let held = held_as(conn, owner, table)?;
    refuse_without_redo(cfg, &held)?;
    Ok(held)
}

/// Refuse the configured `cfg` when an object the server holds as `held` writes no redo under its name.
fn refuse_without_redo(cfg: &str, held: &str) -> Result<()> {
    match written_without_redo(held) {
        Some((what, instead)) => Err(crate::source::cdc::never_followed(
            "oracle", cfg, what, instead,
        )),
        None => Ok(()),
    }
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

/// The first of `tables` (owner, name) whose redo cannot carry a whole row, with the statement that fixes it.
pub(super) fn logging_check(
    conn: &Connection,
    tables: &[(Option<String>, String)],
) -> Result<Option<String>> {
    let db_all = scalar(conn, "SELECT supplemental_log_data_all FROM v$database")
        .ok()
        .flatten()
        .is_some_and(|v| v == "YES");
    if db_all || tables.is_empty() {
        return Ok(None);
    }
    let groups = rows(
        conn,
        &format!(
            "SELECT owner, table_name, log_group_type FROM all_log_groups WHERE {}",
            any_of(tables)
        ),
    )?;
    Ok(tables.iter().find_map(|named| {
        let of: Vec<String> = (about(&groups, named, "").into_iter())
            .filter_map(|r| r.get(2).cloned().flatten())
            .collect();
        logging_gap(
            named.0.as_deref().unwrap_or_default(),
            &named.1,
            db_all,
            &of,
        )
    }))
}

/// The owner and name of each of `tables`.
pub(super) fn names_of(tables: &[Captured]) -> Vec<(Option<String>, String)> {
    (tables.iter())
        .map(|t| (Some(t.owner.clone()), t.table.clone()))
        .collect()
}

/// Every refusal of [`vetted_tables`] over `configured`, each catalog read once for all of them.
pub(super) fn refuse_unvetted_tables(conn: &Connection, configured: &[String]) -> Result<()> {
    let major = major_of(scalar(conn, MAJOR_VERSION_SQL)?);
    let named: Vec<_> = (configured.iter())
        .filter_map(|cfg| Some((cfg, owner_and_table(&captured_relation(cfg))?)))
        .collect();
    let asked: Vec<_> = named.iter().map(|(_, name)| name.clone()).collect();
    if asked.is_empty() {
        return Ok(());
    }
    let own = scalar(
        conn,
        "SELECT SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA') FROM dual",
    )?;
    let columns = rows(conn, &columns_where(&any_of(&asked)))?;
    let held = rows(conn, &held_where(&any_of(&asked)))?;
    let mut found = Vec::new();
    for (cfg, name) in &named {
        let own = own.as_deref().unwrap_or_default();
        let cols: Vec<_> = about(&columns, name, own).into_iter().cloned().collect();
        if seeded!("cdc-table-not-checked-at-open", cols.is_empty(), false) {
            continue;
        }
        let (owner, table, _) = catalog_of(cfg, &cols, major)?;
        let held = about(&held, name, own).into_iter().flatten().nth(2);
        refuse_without_redo(cfg, held.and_then(Option::as_deref).unwrap_or_default())?;
        found.push((Some(owner), table));
    }
    refuse_partial_redo(logging_check(conn, &found)?)
}

/// Refuse the table `why` says cannot be captured whole.
fn refuse_partial_redo(why: Option<String>) -> Result<()> {
    match why {
        Some(why) => crate::rivet_bail!(
            crate::error::codes::SOURCE_CDC_PREREQUISITE,
            "oracle cdc: {why}"
        ),
        None => Ok(()),
    }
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
    refuse_partial_redo(logging_check(conn, &names_of(&captured))?)?;
    Ok(captured)
}

#[cfg(test)]
mod tests {
    use crate::error::Result;
    use crate::source::cdc::ReadableColumns;
    use crate::source::oracle::cdc::cell::ColKind;
    use crate::source::oracle::cdc::tables::{
        CatalogColumn, MAX_COLUMNS, MAX_MINED_NAME, about, any_of, catalog_column, catalog_of,
        columns_where, event_spelling, keys_of, logging_gap, major_of, moved_table, parents_of,
        refuse_partial_redo, refuse_unmineable, refuse_unmineable_by, refuse_unmineable_tables,
        refuse_without_redo, row_identity, under_grants, unmineable, written_without_redo,
    };
    use crate::source::oracle::cdc::test_support::captured;
    use crate::source::oracle::columns_of_kind;
    use std::collections::HashMap;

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
                select: crate::sql::Statement::in_test(String::new()),
                columns,
                unreadable: Vec::new(),
            },
        )])
    }

    /// Many tables are read by one predicate, each name as the catalog spells it and a bare one in the session's schema, and each finds its own rows.
    #[test]
    fn one_catalog_read_answers_for_every_table_by_owner_and_name() {
        let named = |owner: Option<&str>, table: &str| (owner.map(String::from), table.to_string());
        let asked = [named(Some("R"), "it's"), named(None, "T")];
        let sql = columns_where(&any_of(&asked));
        let which = "(owner, table_name) IN (('R', 'it''s'), \
                     (SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA'), 'T'))";
        assert!(
            sql.contains(&format!("FROM all_tab_cols WHERE {which} AND")),
            "{sql}"
        );
        let row = |cells: [&str; 3]| cells.map(|c| Some(c.to_string())).to_vec();
        let (own, other) = (row(["ME", "T", "A"]), row(["R", "T", "B"]));
        let catalog = vec![own.clone(), other.clone(), row(["ME", "U", "C"])];
        assert_eq!(about(&catalog, &asked[1], "ME"), [&own]);
        assert_eq!(about(&catalog, &named(Some("R"), "T"), "ME"), [&other]);
        assert!(about(&catalog, &asked[0], "ME").is_empty());
    }

    /// A table whose redo is partial stops by the code of a missing prerequisite.
    #[test]
    fn a_partial_redo_is_refused_as_a_missing_prerequisite() {
        assert!(refuse_partial_redo(None).is_ok());
        let refused = refuse_partial_redo(Some("why".into())).expect_err("refused");
        let code = crate::error::code_of(&refused);
        assert_eq!(code, Some(crate::error::codes::SOURCE_CDC_PREREQUISITE));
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
            &by("CLOB", true).unwrap_err(),
            "RIVET_SOURCE_CDC_TABLE_UNSUPPORTED",
            1,
        );
        assert!(by("VARCHAR2", true).is_ok());
        assert!(by("CLOB", false).is_ok());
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
        let err = refuse_unmineable("O", "T", &[col("B", "BLOB")], 19).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_CDC_TABLE_UNSUPPORTED", 1);
        let blob = unmineable("O", "T", &[col("ID", "NUMBER"), col("B", "BLOB")], 19).unwrap();
        assert!(blob.contains("B BLOB"), "{blob}");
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

    /// A view is refused by the code of a name the log never carries, a table of any kind is not.
    #[test]
    fn only_a_held_object_with_redo_passes() {
        let view = refuse_without_redo("APP.V", "view").expect_err("a view");
        crate::error::assert_coded(&view, "RIVET_SOURCE_CDC_TABLE_UNRESOLVED", 1);
        assert!(format!("{view:#}").contains("APP.V"), "{view:#}");
        for held in ["fixed rowids", "moving rowids", ""] {
            assert!(refuse_without_redo("APP.T", held).is_ok(), "{held}");
        }
    }

    /// An object whose changes write no redo under its name is told apart from a table that writes its own.
    #[test]
    fn only_an_object_without_redo_of_its_own_is_refused() {
        for (held, said) in [
            ("view", Some("a view")),
            ("external", Some("an external table")),
            ("temporary", Some("a temporary table")),
            ("fixed rowids", None),
            ("moving rowids", None),
            ("", None),
        ] {
            let what = written_without_redo(held).map(|(what, _)| what);
            assert_eq!(what.and_then(|w| w.split(':').next()), said, "{held}");
        }
    }
}
