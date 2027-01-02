//! What the configured table names mean on a MySQL server, asked before a change stream is read.

use std::collections::HashMap;

use mysql::prelude::Queryable as _;

use crate::config::TlsConfig;
use crate::error::Result;
use crate::mysql::cdc::session::{
    MysqlRoutingVerdict, classify_mysql_routing, connect_conn, server_error_code,
    table_probe_refusal, unanswered,
};
use crate::mysql::same_table::literal;
use crate::source::cdc::identity::{CapturedTable, CatalogMatch};
use crate::sql::NamePart;

/// A BARE configured name has matched an event from a schema that is NOT the connection's own database.
pub(crate) fn bare_name_spans_databases(
    configured: &str,
    own_db: &str,
    saw: &str,
) -> Option<String> {
    if configured.contains('.') || saw == own_db {
        return None;
    }
    Some(format!(
        "mysql cdc: `{configured}` is unqualified, so it means the connection's own \
         database (`{own_db}`) — but an event for that name arrived from `{saw}`. The \
         binlog dump is server-wide and routing matches a bare name in any schema, so \
         `{saw}.{configured}`'s rows would land in this export under THIS table's \
         name. No catalog check can warn about \
         this: information_schema is filtered by privilege, so a database this \
         connection cannot see still reaches the binlog. Qualify it \
         (`{saw}.{configured}`) if that is the one you meant."
    ))
}

/// The database a BARE configured name means, from the catalog's relations of that name.
pub(crate) fn bare_name_database(
    own_db: &str,
    matches: &[crate::source::cdc::identity::CatalogMatch],
) -> Option<String> {
    if !own_db.is_empty()
        && matches.iter().any(|m| m.schema == own_db)
        && seeded!("mysql-cdc-bare-name-refused-beside-a-twin", false, true)
    {
        return Some(own_db.to_string());
    }
    let mut base: Vec<&str> = matches
        .iter()
        .filter(|m| m.capturable)
        .map(|m| m.schema.as_str())
        .collect();
    base.sort_unstable();
    base.dedup();
    match base.as_slice() {
        [one] => Some((*one).to_string()),
        _ => None,
    }
}

/// Every relation outside the system databases the catalog names `table`, views included.
pub(crate) fn catalog_matches_of(
    conn: &mut mysql::Conn,
    table: &str,
) -> Result<Vec<crate::source::cdc::identity::CatalogMatch>> {
    conn.exec_map(
        "SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE \
         FROM information_schema.TABLES \
         WHERE TABLE_NAME = ? \
           AND TABLE_SCHEMA NOT IN \
               ('mysql','information_schema','performance_schema','sys')",
        (table,),
        |(schema, table, kind): (String, String, String)| {
            let capturable = kind == "BASE TABLE";
            crate::source::cdc::identity::CatalogMatch {
                schema,
                table,
                kind,
                capturable,
            }
        },
    )
    .map_err(unanswered)
}

/// How many names one question to the catalog takes.
const NAMES_ASKED: usize = 24;

/// What [`catalog_matches_of`] finds for each of `names`, in one question.
fn catalog_matches_of_each(
    conn: &mut mysql::Conn,
    names: &[&String],
) -> Result<Vec<Vec<CatalogMatch>>> {
    let one = |(nth, name): (usize, &&String)| {
        format!(
            "SELECT {nth}, TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE FROM information_schema.TABLES \
              WHERE TABLE_NAME = {} AND TABLE_SCHEMA NOT IN \
                    ('mysql','information_schema','performance_schema','sys')",
            literal(name)
        )
    };
    let each: Vec<String> = names.iter().enumerate().map(one).collect();
    let told: Vec<(usize, String, String, String)> =
        conn.query(each.join(" UNION ALL ")).map_err(unanswered)?;
    let mut found: Vec<Vec<CatalogMatch>> = names.iter().map(|_| Vec::new()).collect();
    for (nth, schema, table, kind) in told {
        if let Some(matches) = found.get_mut(nth) {
            matches.push(CatalogMatch {
                schema,
                table,
                capturable: kind == "BASE TABLE",
                kind,
            });
        }
    }
    Ok(found)
}

/// The database each BARE configured name means on this connection, by [`bare_name_database`].
pub(crate) fn bare_name_databases(
    conn: &mut mysql::Conn,
    own_db: &str,
    configured: &[String],
) -> Result<HashMap<String, String>> {
    let bare: Vec<&String> = configured.iter().filter(|c| !c.contains('.')).collect();
    let mut databases = HashMap::new();
    for asked in bare.chunks(NAMES_ASKED) {
        let found = catalog_matches_of_each(conn, asked)?;
        for (name, matches) in asked.iter().zip(&found) {
            if let Some(db) = bare_name_database(own_db, matches) {
                databases.insert((*name).clone(), db);
            }
        }
    }
    Ok(databases)
}

/// The database and the table each of `captured` stands for; `None` for a bare name that means no one database.
pub(super) fn captured_relations(
    conn: &mut mysql::Conn,
    own_db: &str,
    captured: &[String],
) -> Result<Vec<Option<Vec<NamePart>>>> {
    let bare = bare_name_databases(conn, own_db, captured)?;
    let part = |name: &str| NamePart {
        name: name.to_string(),
        quoted: true,
    };
    let relation = |c: &String| match c.split_once('.') {
        Some((db, table)) => Some(vec![part(db), part(table)]),
        None => bare.get(c).map(|db| vec![part(db), part(c)]),
    };
    Ok(captured.iter().map(relation).collect())
}

/// The relation each configured name reads for its baseline.
pub(crate) fn baseline_reads(
    url: &str,
    tls: Option<&TlsConfig>,
    configured: &[String],
) -> Result<HashMap<String, String>> {
    let mut conn = connect_conn(url, tls)?;
    let own_db = own_db_on(&mut conn)?;
    Ok(bare_name_databases(&mut conn, &own_db, configured)?
        .into_iter()
        .map(|(cfg, db)| {
            let read = format!("{db}.{cfg}");
            (cfg, read)
        })
        .collect())
}

/// Refuse a table the schema probe could not read, by preparing the probe's own statement.
pub(crate) fn refuse_absent_tables_on(
    conn: &mut mysql::Conn,
    configured_tables: &[String],
) -> Result<()> {
    let own_db = own_db_on(conn)?;
    let bare_db = bare_name_databases(conn, &own_db, configured_tables)?;
    for table in configured_tables {
        crate::source::cdc::validate_table_ident(table)?;
        let read = bare_db
            .get(table)
            .map_or_else(|| table.clone(), |db| format!("{db}.{table}"));
        conn.prep(format!("SELECT * FROM {read}"))
            .map_err(|e| table_probe_refusal(table, server_error_code(&e), &e.to_string()))?;
    }
    Ok(())
}

/// Live half: ask `information_schema` what each configured name IS, before the stream is read and long before any checkpoint advance.
pub(crate) fn check_configured_tables_are_routable(
    conn: &mut mysql::Conn,
    configured: &[String],
) -> Result<()> {
    let own_db_for_resolution = own_db_on(conn)?;
    for cfg in configured {
        let (schema, table) = match cfg.split_once('.') {
            Some((s, t)) => (Some(s.to_string()), t.to_string()),
            None => (None, cfg.clone()),
        };
        let matches: Vec<crate::source::cdc::identity::CatalogMatch> = match &schema {
            Some(sch) => conn
                .exec_map(
                    "SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE \
                     FROM information_schema.TABLES \
                     WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
                    (sch, &table),
                    |(schema, table, kind): (String, String, String)| {
                        let capturable = kind == "BASE TABLE";
                        crate::source::cdc::identity::CatalogMatch {
                            schema,
                            table,
                            kind,
                            capturable,
                        }
                    },
                )
                .map_err(unanswered)?,
            None => catalog_matches_of(conn, &table)?,
        };
        let resolved = if matches.is_empty() {
            None
        } else {
            let chosen = match schema {
                Some(_) => None,
                None => bare_name_database(&own_db_for_resolution, &matches),
            };
            if let Some(db) = &chosen
                && let Some(twin) = configured.iter().find(|c| {
                    c.split_once('.')
                        .is_some_and(|(s, t)| t == table && s != db)
                })
            {
                crate::rivet_bail!(
                    crate::error::codes::SOURCE_CDC_TABLE_UNRESOLVED,
                    "mysql cdc: `{cfg}` is unqualified, so it means `{db}.{cfg}`, while \
                     `{twin}` in the same stream names another database's table of that \
                     name. Qualify `{cfg}` (`{db}.{cfg}`) so each table is named once."
                );
            }
            let for_resolution: Vec<_> = match &chosen {
                Some(db) => matches
                    .iter()
                    .filter(|m| &m.schema == db)
                    .cloned()
                    .collect(),
                None => matches.clone(),
            };
            let r: CapturedTable =
                crate::source::cdc::identity::resolve_captured_table(cfg, &for_resolution)?;
            if let Some(note) = &r.note {
                log::warn!(target: "rivet::source::mysql::cdc", "mysql cdc: {note}");
            }
            Some(r)
        };
        let row: Option<String> = match (&resolved, &schema) {
            (Some(r), _) => conn
                .exec_first(
                    "SELECT TABLE_TYPE FROM information_schema.TABLES \
                     WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
                    (&r.schema, &r.table),
                )
                .map_err(unanswered)?,
            (None, Some(s)) => conn
                .exec_first(
                    "SELECT TABLE_TYPE FROM information_schema.TABLES \
                     WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
                    (s, &table),
                )
                .map_err(unanswered)?,
            (None, None) => conn
                .exec_first(
                    "SELECT TABLE_TYPE FROM information_schema.TABLES \
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?",
                    (&table,),
                )
                .map_err(unanswered)?,
        };
        if let MysqlRoutingVerdict::Never(why) = classify_mysql_routing(cfg, row.as_deref()) {
            crate::rivet_bail!(crate::error::codes::SOURCE_CDC_TABLE_UNRESOLVED, "{why}");
        }
    }
    Ok(())
}

/// `SELECT DATABASE()`, empty for a db-less URL.
pub(crate) fn own_db_on(conn: &mut mysql::Conn) -> Result<String> {
    Ok(conn
        .query_first::<Option<String>, _>("SELECT DATABASE()")
        .map_err(unanswered)?
        .flatten()
        .unwrap_or_default())
}
