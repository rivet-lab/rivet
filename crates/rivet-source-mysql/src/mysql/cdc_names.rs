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

/// A relation of the catalog and its storage engine, which a view has none of.
type Listed = (CatalogMatch, Option<String>);

/// The relation the catalog lists as `kind`; only a base table carries a change event.
fn catalog_match(schema: String, table: String, kind: String) -> CatalogMatch {
    CatalogMatch {
        schema,
        table,
        capturable: kind == "BASE TABLE",
        kind,
    }
}

/// The kind and the storage engine of the relation `of` among those the catalog listed.
fn listed_as(of: &CapturedTable, listed: &[Listed]) -> Option<(String, Option<String>)> {
    (listed.iter())
        .find(|(m, _)| (&m.schema, &m.table) == (&of.schema, &of.table))
        .map(|(m, engine)| (m.kind.clone(), engine.clone()))
}

/// The relations the catalog lists under each of `names`, as [`listed_of`] finds them.
pub(crate) fn catalog_matches_of(
    conn: &mut mysql::Conn,
    names: &[(Option<&str>, &str)],
) -> Result<Vec<Vec<CatalogMatch>>> {
    let relations = |listed: Vec<Listed>| listed.into_iter().map(|(m, _)| m).collect();
    Ok(listed_of(conn, names)?.into_iter().map(relations).collect())
}

/// What the catalog lists under each of `names`, views included: a relation of its database, or of any but the system databases for a bare name.
fn listed_of(conn: &mut mysql::Conn, names: &[(Option<&str>, &str)]) -> Result<Vec<Vec<Listed>>> {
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
                "SELECT {at}, TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE, ENGINE \
                 FROM information_schema.TABLES WHERE {of_schema} AND TABLE_NAME = ?"
            ));
        }
        let rows: Vec<(usize, String, String, String, Option<String>)> = conn
            .exec(asked.join(" UNION ALL "), mysql::Params::Positional(binds))
            .map_err(unanswered)?;
        for (at, schema, table, kind, engine) in rows {
            if let Some(found) = found.get_mut(at) {
                found.push((catalog_match(schema, table, kind), engine));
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
    let listed = listed_of(conn, &names)?;
    for ((cfg, (schema, table)), listed) in configured.iter().zip(names).zip(listed) {
        let matches: Vec<CatalogMatch> = listed.iter().map(|(m, _)| m.clone()).collect();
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
        let database = match (&resolved, schema) {
            (Some(r), _) => r.schema.as_str(),
            (None, Some(s)) => s,
            (None, None) => &own_db_for_resolution,
        };
        let row: Option<(String, Option<String>)> = match (&resolved, schema) {
            (Some(r), _) => listed_as(r, &listed),
            (None, Some(_)) => None,
            (None, None) => conn
                .exec_first(
                    "SELECT TABLE_TYPE, ENGINE FROM information_schema.TABLES \
                     WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
                    (database, table),
                )
                .map_err(unanswered)?,
        };
        let (kind, engine) = row.map_or((None, None), |(kind, engine)| (Some(kind), engine));
        if let MysqlRoutingVerdict::Never(why) = classify_mysql_routing(cfg, kind.as_deref()) {
            crate::rivet_bail!(crate::error::codes::SOURCE_CDC_TABLE_UNRESOLVED, "{why}");
        }
        if let Some((what, instead)) = written_elsewhere(database, table, engine.as_deref()) {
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
    use crate::mysql::cdc_names::{
        catalog_match, check_configured_tables_are_routable, listed_as, written_elsewhere,
    };
    use crate::source::cdc::identity::resolve_captured_table;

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

    /// Of the relations listed under a name only the base table is captured, and it is told by its own kind and storage engine.
    #[test]
    fn a_listed_relation_keeps_its_own_kind() {
        let listed = [
            ("app", "VIEW", None),
            ("shop", "BASE TABLE", Some("InnoDB")),
        ]
        .map(|(db, kind, engine)| {
            let found = catalog_match(db.into(), "orders".into(), kind.into());
            (found, engine.map(String::from))
        });
        assert_eq!(listed.each_ref().map(|(m, _)| m.capturable), [false, true]);
        let matches = listed.each_ref().map(|(m, _)| m.clone());
        let orders = resolve_captured_table("orders", &matches).expect("one base table");
        assert_eq!(orders.schema, "shop");
        let table = ("BASE TABLE".to_string(), Some("InnoDB".to_string()));
        assert_eq!(listed_as(&orders, &listed), Some(table));
        assert_eq!(listed_as(&orders, &listed[..1]), None);
    }

    /// A server that does not say what a configured table is stops the open.
    #[test]
    fn a_table_the_server_does_not_look_up_is_not_routable() {
        let url = crate::mysql::fake_server::answering("nothing", None);
        let mut conn = crate::mysql::dial_conn(&url, None).expect("a connection");
        assert!(check_configured_tables_are_routable(&mut conn, &["db.t".into()]).is_err());
    }
}
