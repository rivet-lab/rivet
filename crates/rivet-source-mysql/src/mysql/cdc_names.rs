//! What the configured table names mean on a MySQL server, asked before a change stream is read.

use std::collections::HashMap;

use mysql::prelude::Queryable as _;

use crate::config::TlsConfig;
use crate::error::Result;
use crate::mysql::cdc::session::{
    MysqlRoutingVerdict, classify_mysql_routing, connect_conn, server_error_code,
    table_probe_refusal, unanswered,
};
use crate::source::cdc::identity::CapturedTable;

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

/// The database each BARE configured name means on this connection, by [`bare_name_database`].
pub(crate) fn bare_name_databases(
    conn: &mut mysql::Conn,
    own_db: &str,
    configured: &[String],
) -> Result<HashMap<String, String>> {
    let mut databases = HashMap::new();
    for c in configured.iter().filter(|c| !c.contains('.')) {
        let matches = catalog_matches_of(conn, c)?;
        if let Some(db) = bare_name_database(own_db, &matches) {
            databases.insert(c.clone(), db);
        }
    }
    Ok(databases)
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
        let database = match (&resolved, &schema) {
            (Some(r), _) => &r.schema,
            (None, Some(s)) => s,
            (None, None) => &own_db_for_resolution,
        };
        let row: Option<(String, Option<String>)> = conn
            .exec_first(
                "SELECT TABLE_TYPE, ENGINE FROM information_schema.TABLES \
                 WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
                (database, &table),
            )
            .map_err(unanswered)?;
        let (kind, engine) = row.map_or((None, None), |(kind, engine)| (Some(kind), engine));
        if let MysqlRoutingVerdict::Never(why) = classify_mysql_routing(cfg, kind.as_deref()) {
            crate::rivet_bail!(crate::error::codes::SOURCE_CDC_TABLE_UNRESOLVED, "{why}");
        }
        if let Some((what, instead)) = written_elsewhere(database, &table, engine.as_deref()) {
            return Err(crate::source::cdc::never_followed(
                "mysql", cfg, what, instead,
            ));
        }
    }
    Ok(())
}

/// Why the binlog misses changes to this table, by its storage `engine` or by what the server keeps under its name, and what to do instead; `None` when the table holds its own rows.
fn written_elsewhere(
    database: &str,
    table: &str,
    engine: Option<&str>,
) -> Option<(&'static str, &'static str)> {
    let kept_in = |kind: &str| engine.is_some_and(|e| e.eq_ignore_ascii_case(kind));
    let of = |owner: &str| database.eq_ignore_ascii_case(owner);
    let server_log = ["general_log", "slow_log"]
        .iter()
        .any(|log| table.eq_ignore_ascii_case(log));
    let found = [
        (
            kept_in("MRG_MYISAM"),
            "a MERGE table: a write to a table of its UNION is logged under that table's name",
            "List the tables of its UNION in `tables:`, or export it with `mode: full`",
        ),
        (
            kept_in("FEDERATED"),
            "a FEDERATED table: a write made on the remote server is not in this server's binlog",
            "Point `source:` at the remote server and capture the table there, or export it with `mode: full`",
        ),
        (
            kept_in("PERFORMANCE_SCHEMA"),
            "a table of performance_schema: the server logs no change to it",
            "Take it out of this export and export it with `mode: full`",
        ),
        (
            of("information_schema"),
            "a view of information_schema: the server logs no change to it",
            "Take it out of this export and export it with `mode: full`",
        ),
        (
            of("mysql") && server_log,
            "a log table of the server: the server never writes its rows to the binlog",
            "Take it out of this export and export it with `mode: full`",
        ),
    ]
    .into_iter()
    .find(|(missed, ..)| *missed)
    .map(|(_, what, instead)| (what, instead));
    seeded!("cdc-object-logged-elsewhere-passes", None, found)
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
    use crate::mysql::cdc::session::connect_conn;
    use crate::mysql::cdc_names::{check_configured_tables_are_routable, written_elsewhere};

    /// A name the catalog does not list as written is judged by its database, the connection's own one for a bare name.
    #[test]
    fn a_name_the_catalog_does_not_list_is_judged_by_its_database() {
        use crate::mysql::fake_server::{Reply, scripted};
        const NO_PROXY: (&str, Reply) = ("PROXYSQL", Err(1193));
        const IN_USERS: &[(&str, Reply)] = &[NO_PROXY, ("SELECT DATABASE()", Ok(&["app"]))];
        const IN_CATALOG: &[(&str, Reply)] =
            &[NO_PROXY, ("SELECT DATABASE()", Ok(&["information_schema"]))];
        for (server, name, passes) in [
            (IN_USERS, "information_schema.tables", false),
            (IN_USERS, "app.tables", true),
            (IN_USERS, "tables", true),
            (IN_CATALOG, "tables", false),
        ] {
            let mut conn = connect_conn(&scripted(server), None).unwrap();
            let asked = check_configured_tables_are_routable(&mut conn, &[name.to_string()]);
            let code = asked.as_ref().err().map(crate::error::error_code);
            let refused = Some(Some("RIVET_SOURCE_CDC_TABLE_UNRESOLVED"));
            assert_eq!(code, refused.filter(|_| !passes), "{name}: {asked:?}");
        }
    }

    /// A table whose rows are written elsewhere is told apart from one that holds its own.
    #[test]
    fn only_a_table_whose_rows_the_log_misses_is_refused() {
        for (name, engine, said) in [
            ("d.t", Some("MRG_MYISAM"), Some("a MERGE table")),
            ("d.t", Some("federated"), Some("a FEDERATED table")),
            (
                "performance_schema.threads",
                Some("PERFORMANCE_SCHEMA"),
                Some("a table of performance_schema"),
            ),
            (
                "information_schema.tables",
                None,
                Some("a view of information_schema"),
            ),
            (
                "mysql.general_log",
                Some("CSV"),
                Some("a log table of the server"),
            ),
            (
                "mysql.slow_log",
                Some("MyISAM"),
                Some("a log table of the server"),
            ),
            ("mysql.user", Some("InnoDB"), None),
            ("d.slow_log", Some("InnoDB"), None),
            ("d.t", Some("InnoDB"), None),
            ("d.t", Some("MyISAM"), None),
            ("d.t", Some("MEMORY"), None),
            ("d.t", Some("CSV"), None),
            ("d.absent", None, None),
        ] {
            let (database, table) = name.split_once('.').expect("qualified");
            let what = written_elsewhere(database, table, engine).map(|(what, _)| what);
            assert_eq!(
                what.and_then(|w| w.split(':').next()),
                said,
                "{name} {engine:?}"
            );
        }
    }
}
