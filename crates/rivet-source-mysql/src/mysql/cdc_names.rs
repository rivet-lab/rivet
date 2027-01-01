//! What the configured table names mean on a MySQL server, asked before a change stream is read.

use std::collections::HashMap;

use mysql::prelude::Queryable as _;

use crate::config::TlsConfig;
use crate::error::Result;
use crate::mysql::cdc::session::{
    MysqlRoutingVerdict, classify_mysql_routing, connect_conn, server_error_code,
    table_probe_refusal, unanswered,
};
use crate::source::cdc::identity::{CapturedTable, CatalogMatch};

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
pub(crate) fn bare_name_database(own_db: &str, matches: &[CatalogMatch]) -> Option<String> {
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

/// How many names one catalog statement asks about, and how many tables one prepared probe joins; the server joins at most 61.
const NAMES_A_STATEMENT: usize = 50;

/// The relation the catalog lists as `kind`; only a base table carries a change event.
fn catalog_match(schema: String, table: String, kind: String) -> CatalogMatch {
    CatalogMatch {
        schema,
        table,
        capturable: kind == "BASE TABLE",
        kind,
    }
}

/// What the catalog calls the relation `of` among those it listed.
fn kind_of(of: &CapturedTable, listed: &[CatalogMatch]) -> Option<String> {
    (listed.iter())
        .find(|m| (&m.schema, &m.table) == (&of.schema, &of.table))
        .map(|m| m.kind.clone())
}

/// What the catalog lists under each of `names`, views included: a relation of its database, or of any but the system databases for a bare name.
pub(crate) fn catalog_matches_of(
    conn: &mut mysql::Conn,
    names: &[(Option<&str>, &str)],
) -> Result<Vec<Vec<CatalogMatch>>> {
    let mut found = vec![Vec::new(); names.len()];
    for (chunk, found) in names
        .chunks(NAMES_A_STATEMENT)
        .zip(found.chunks_mut(NAMES_A_STATEMENT))
    {
        let (mut asked, mut binds) = (Vec::new(), Vec::new());
        for (at, (schema, table)) in chunk.iter().enumerate() {
            let of_schema = match schema {
                Some(schema) => {
                    binds.push(mysql::Value::from(*schema));
                    "TABLE_SCHEMA = ?"
                }
                None => {
                    "TABLE_SCHEMA NOT IN ('mysql','information_schema','performance_schema','sys')"
                }
            };
            binds.push(mysql::Value::from(*table));
            asked.push(format!(
                "SELECT {at}, TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE \
                 FROM information_schema.TABLES WHERE {of_schema} AND TABLE_NAME = ?"
            ));
        }
        let rows: Vec<(usize, String, String, String)> = conn
            .exec(asked.join(" UNION ALL "), mysql::Params::Positional(binds))
            .map_err(unanswered)?;
        for (at, schema, table, kind) in rows {
            if let Some(found) = found.get_mut(at) {
                found.push(catalog_match(schema, table, kind));
            }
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
    let bare: Vec<_> = (configured.iter())
        .filter(|c| !c.contains('.'))
        .map(|c| (None, c.as_str()))
        .collect();
    let matches = catalog_matches_of(conn, &bare)?;
    Ok((bare.iter().zip(&matches))
        .filter_map(|((_, c), m)| Some((c.to_string(), bare_name_database(own_db, m)?)))
        .collect())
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

/// Refuse a table the schema probe could not read, by preparing the probe's own statement: one over many tables, and one each where that is refused.
pub(crate) fn refuse_absent_tables_on(
    conn: &mut mysql::Conn,
    configured_tables: &[String],
) -> Result<()> {
    let own_db = own_db_on(conn)?;
    let bare_db = bare_name_databases(conn, &own_db, configured_tables)?;
    let mut reads = Vec::new();
    for table in configured_tables {
        crate::source::cdc::validate_table_ident(table)?;
        let read = bare_db
            .get(table)
            .map_or_else(|| table.clone(), |db| format!("{db}.{table}"));
        reads.push((table, read));
    }
    for together in reads.chunks(NAMES_A_STATEMENT) {
        let joined: Vec<String> = (together.iter().enumerate())
            .map(|(at, (_, read))| format!("{read} t{at}"))
            .collect();
        if conn
            .prep(format!("SELECT * FROM {}", joined.join(", ")))
            .is_ok()
        {
            continue;
        }
        for (table, read) in together {
            conn.prep(format!("SELECT * FROM {read}"))
                .map_err(|e| table_probe_refusal(table, server_error_code(&e), &e.to_string()))?;
        }
    }
    Ok(())
}

/// Live half: ask `information_schema` what each configured name IS, before the stream is read and long before any checkpoint advance.
pub(crate) fn check_configured_tables_are_routable(
    conn: &mut mysql::Conn,
    configured: &[String],
) -> Result<()> {
    let own_db_for_resolution = own_db_on(conn)?;
    let names: Vec<(Option<&str>, &str)> = (configured.iter())
        .map(|cfg| match cfg.split_once('.') {
            Some((schema, table)) => (Some(schema), table),
            None => (None, cfg.as_str()),
        })
        .collect();
    let listed = catalog_matches_of(conn, &names)?;
    for ((cfg, (schema, table)), matches) in configured.iter().zip(names).zip(listed) {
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
        let row: Option<String> = match (&resolved, schema) {
            (Some(r), _) => kind_of(r, &matches),
            (None, Some(_)) => None,
            (None, None) => conn
                .exec_first(
                    "SELECT TABLE_TYPE FROM information_schema.TABLES \
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?",
                    (table,),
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

#[cfg(test)]
mod tests {
    use crate::mysql::cdc_names::{catalog_match, check_configured_tables_are_routable, kind_of};
    use crate::source::cdc::identity::resolve_captured_table;

    /// Of the relations listed under a name only the base table is captured, and it is told by its own kind.
    #[test]
    fn a_listed_relation_keeps_its_own_kind() {
        let listed = [("app", "VIEW"), ("shop", "BASE TABLE")]
            .map(|(db, kind)| catalog_match(db.into(), "orders".into(), kind.into()));
        assert_eq!(listed.each_ref().map(|m| m.capturable), [false, true]);
        let orders = resolve_captured_table("orders", &listed).expect("one base table");
        assert_eq!(orders.schema, "shop");
        assert_eq!(kind_of(&orders, &listed).as_deref(), Some("BASE TABLE"));
        assert_eq!(kind_of(&orders, &listed[..1]), None);
    }

    /// A server that does not say what a configured table is stops the open.
    #[test]
    fn a_table_the_server_does_not_look_up_is_not_routable() {
        let url = crate::mysql::fake_server::answering("nothing", None);
        let mut conn = crate::mysql::dial_conn(&url, None).expect("a connection");
        assert!(check_configured_tables_are_routable(&mut conn, &["db.t".into()]).is_err());
    }
}
