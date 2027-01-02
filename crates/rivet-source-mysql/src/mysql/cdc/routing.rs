//! Which tables of the server's log belong to the run.

use crate::error::Result;
use crate::mysql::folded_name;
use mysql::Conn;
use std::collections::HashMap;

/// What the run captures, and what the names in its config mean on this server.
pub(super) struct Scope {
    /// The `table:` values this run captures, as written.
    pub(super) tables: Vec<String>,
    /// The captured tables with the database each means, what an event or a statement is compared with; a bare name no catalog resolved stays bare.
    pub(super) named: Vec<String>,
    /// The connection's own database — what a BARE configured name means.
    own_db: String,
    /// The database each bare configured name means ([`crate::mysql::cdc_names::bare_name_database`]), read at open.
    pub(super) bare_db: HashMap<String, String>,
    /// The databases the captured tables live in: what a statement dropping a database is compared with.
    pub(super) databases: Vec<String>,
    /// Whether the server folds identifier case (`lower_case_table_names` other than 0).
    pub(super) fold_names: bool,
    /// The server's time zone is UTC.
    pub(super) utc: bool,
}

impl Scope {
    /// The scope of `tables` on the server of `conn`.
    pub(super) fn read(conn: &mut Conn, tables: Vec<String>) -> Result<Self> {
        let own_db = crate::mysql::cdc_names::own_db_on(conn)?;
        let bare_db = crate::mysql::cdc_names::bare_name_databases(conn, &own_db, &tables)?;
        let (fold_names, utc) = crate::mysql::cdc_server::case_and_clock_on(conn)?;
        let databases = captured_databases(&tables, &bare_db, &own_db);
        let named = with_databases(&tables, &bare_db);
        Ok(Self {
            tables,
            named,
            own_db,
            bare_db,
            databases,
            fold_names,
            utc,
        })
    }

    /// The schema and name of every captured table whose schema is known.
    pub(super) fn named(&self) -> Vec<(String, String)> {
        let named = |cfg: &String| match cfg.split_once('.') {
            Some((schema, table)) => Some((schema.to_string(), table.to_string())),
            None => Some((self.bare_db.get(cfg)?.clone(), cfg.clone())),
        };
        self.tables.iter().filter_map(named).collect()
    }

    /// Whether a rows event that cannot be read, of the table `named`, touches a captured one.
    pub(super) fn owns(&self, named: Option<(&str, &str)>) -> bool {
        undecodable_event_is_ours(named, &self.named)
    }

    /// Whether the rows of `schema`.`table` are read; refused when a bare name no catalog resolved may mean them.
    pub(super) fn reads(&self, schema: &str, table: &str) -> Result<bool> {
        for cfg in &self.tables {
            if !bare_name_matches(cfg, schema, table) {
                continue;
            }
            match bare_event_route(self.bare_db.get(cfg).map(String::as_str), schema) {
                BareRoute::Captured => {}
                BareRoute::Elsewhere => return Ok(false),
                BareRoute::Unresolved => {
                    if let Some(why) = crate::mysql::cdc_names::bare_name_spans_databases(
                        cfg,
                        &self.own_db,
                        schema,
                    ) {
                        crate::rivet_bail!(
                            crate::error::codes::SOURCE_CDC_TABLE_UNRESOLVED,
                            "{why}"
                        );
                    }
                }
            }
        }
        Ok(true)
    }
}

/// Is `cfg` a bare (schema-less) configured name that the event's `schema.table` matches?
fn bare_name_matches(cfg: &str, schema: &str, table: &str) -> bool {
    !cfg.contains('.')
        && crate::source::cdc::sink::table_matches(
            crate::config::SourceType::Mysql,
            cfg,
            schema,
            table,
        )
}

/// Does an UNDECODABLE rows event belong to a table this run captures?
pub(crate) fn undecodable_event_is_ours(
    resolved: Option<(&str, &str)>,
    configured: &[String],
) -> bool {
    if configured.is_empty() {
        return true;
    }
    match resolved {
        None => true,
        Some((schema, table)) => configured.iter().any(|c| {
            crate::source::cdc::sink::table_matches(
                crate::config::SourceType::Mysql,
                c,
                schema,
                table,
            )
        }),
    }
}

/// Whether a `lower_case_table_names` value folds identifier case.
pub(in crate::mysql) fn folds_case(lower_case_table_names: i64) -> bool {
    lower_case_table_names != 0
}

/// How a server that folds identifier case compares the names of one statement.
#[derive(Clone, Copy)]
pub(super) struct NameFold {
    pub(super) byte_per_char: bool,
    pub(super) spelling: folded_name::Spelling,
}

impl NameFold {
    /// The name as the server compares it.
    pub(super) fn of(self, name: &str) -> String {
        folded_name::folded(name, self.byte_per_char, self.spelling)
    }
}

/// The configured names, a bare one behind the database it was resolved to.
fn with_databases(configured: &[String], bare_db: &HashMap<String, String>) -> Vec<String> {
    let database = |name: &String| {
        seeded!(
            "mysql-cdc-bare-name-means-any-database",
            None,
            bare_db.get(name)
        )
    };
    let named = |name: &String| match database(name) {
        Some(db) => format!("{db}.{name}"),
        None => name.clone(),
    };
    configured.iter().map(named).collect()
}

/// The databases the captured tables live in: a qualified name's own, a bare name's resolved one.
pub(crate) fn captured_databases(
    configured: &[String],
    bare_db: &HashMap<String, String>,
    own_db: &str,
) -> Vec<String> {
    let mut out: Vec<String> = configured
        .iter()
        .filter_map(|c| match c.split_once('.') {
            Some((db, _)) => Some(db.to_string()),
            None => bare_db
                .get(c)
                .cloned()
                .or_else(|| (!own_db.is_empty()).then(|| own_db.to_string())),
        })
        .collect();
    out.sort();
    out.dedup();
    out
}

/// What a binlog event of `schema` is to a bare configured name the rule resolved to `resolved`.
#[derive(Debug, PartialEq, Eq)]
enum BareRoute {
    /// The database the name means: the event is captured.
    Captured,
    /// Another database's table of that name: not captured.
    Elsewhere,
    /// The rule resolved nothing at open: the wire guard decides.
    Unresolved,
}

/// Route a bare name's event of `schema` by the database the rule resolved it to.
fn bare_event_route(resolved: Option<&str>, schema: &str) -> BareRoute {
    match resolved {
        Some(db) if db == schema => BareRoute::Captured,
        Some(_) => BareRoute::Elsewhere,
        None => BareRoute::Unresolved,
    }
}

#[cfg(test)]
mod tests {
    use crate::mysql::cdc::routing::{
        BareRoute, Scope, bare_event_route, bare_name_matches, captured_databases, folds_case,
        undecodable_event_is_ours, with_databases,
    };
    use std::collections::HashMap;

    /// The rule is DETERMINISTIC — a bare name means the connection's own database, and any other schema is the ambiguity.
    #[test]
    fn a_bare_name_resolves_to_its_own_database_then_to_the_only_other() {
        let m = |schema: &str, kind: &str| crate::source::cdc::identity::CatalogMatch {
            schema: schema.into(),
            table: "orders".into(),
            kind: kind.into(),
            capturable: kind == "BASE TABLE",
        };
        let db = crate::mysql::cdc_names::bare_name_database;
        let (base, view) = ("BASE TABLE", "VIEW");
        assert_eq!(
            db("shop", &[m("shop", base), m("archive", base)]),
            Some("shop".into())
        );
        assert_eq!(
            db("shop", &[m("shop", view), m("archive", base)]),
            Some("shop".into()),
            "a view of our own is what the name means; the foreign table is never elected"
        );
        assert_eq!(db("shop", &[m("archive", base)]), Some("archive".into()));
        assert_eq!(db("shop", &[m("archive", base), m("old", base)]), None);
        assert_eq!(db("shop", &[m("archive", view)]), None);
        assert_eq!(db("shop", &[]), None);
        assert_eq!(db("", &[m("archive", base)]), Some("archive".into()));
        assert_eq!(db("", &[m("archive", base), m("old", base)]), None);
        assert_eq!(bare_event_route(Some("shop"), "shop"), BareRoute::Captured);
        assert_eq!(
            bare_event_route(Some("shop"), "archive"),
            BareRoute::Elsewhere
        );
        assert_eq!(bare_event_route(None, "archive"), BareRoute::Unresolved);
    }

    #[test]
    fn only_a_bare_name_naming_the_events_table_is_matched_by_bare_name() {
        assert!(bare_name_matches("orders", "shop", "orders"));
        assert!(!bare_name_matches("orders", "shop", "items"));
        assert!(!bare_name_matches("shop.orders", "shop", "orders"));
        assert!(!bare_name_matches("shop.orders", "shop", "items"));
    }

    /// The refusal message IS the remediation — an operator has nothing else to go on.
    #[test]
    fn an_undecodable_event_fails_only_the_runs_that_capture_that_table() {
        let cfg = vec!["rivet.orders".to_string()];

        assert!(
            undecodable_event_is_ours(Some(("rivet", "orders")), &cfg),
            "our own table must refuse — skipping loses the change while the \
             transaction commits and the checkpoint advances past it"
        );
        assert!(
            !undecodable_event_is_ours(Some(("rivet", "audit")), &cfg),
            "another table must NOT fail this run: the routing filter would have \
             dropped it anyway, so refusing turns one PARTIAL_JSON table into a \
             server-wide outage"
        );
        assert!(
            undecodable_event_is_ours(None, &cfg),
            "an UNRESOLVED table must refuse — guessing 'not mine' with no TABLE_MAP \
             is the silent drop this path exists to prevent"
        );
        assert!(
            undecodable_event_is_ours(Some(("rivet", "audit")), &[]),
            "`rivet cdc` with no --table captures whatever the stream emits, so \
             every event is ours"
        );
        assert!(
            undecodable_event_is_ours(Some(("otherdb", "orders")), &["orders".to_string()]),
            "a bare config name matches any schema, like sink::table_matches"
        );
    }

    #[test]
    fn the_fold_comes_from_lower_case_table_names() {
        assert!(!folds_case(0));
        assert!(folds_case(1));
        assert!(folds_case(2));
    }

    #[test]
    fn the_databases_of_the_captured_tables_come_from_their_names_and_the_bare_ones_resolve() {
        let bare: HashMap<String, String> = [("kinds".to_string(), "resolved".to_string())].into();
        let cfg = vec![
            "b.t".to_string(),
            "a.t".to_string(),
            "a.u".to_string(),
            "kinds".to_string(),
            "free".to_string(),
        ];
        assert_eq!(
            captured_databases(&cfg, &bare, "own"),
            vec!["a", "b", "own", "resolved"]
        );
        assert_eq!(
            captured_databases(&cfg, &bare, ""),
            vec!["a", "b", "resolved"]
        );
        assert!(captured_databases(&[], &bare, "own").is_empty());
    }

    /// A bare name takes the rows of the database it resolved to, and with none resolved only those of the connection's own.
    #[test]
    fn a_bare_name_reads_one_database() {
        let tables = vec!["found".into(), "unknown".into(), "db.full".into()];
        let bare_db = [("found".to_string(), "db".to_string())].into();
        let scope = Scope {
            named: with_databases(&tables, &bare_db),
            tables,
            own_db: "own".into(),
            bare_db,
            databases: Vec::new(),
            fold_names: false,
            utc: true,
        };
        let named = [("db", "found"), ("db", "full")];
        assert_eq!(scope.named(), named.map(|(s, t)| (s.into(), t.into())));
        for (schema, table, read) in [
            ("db", "found", true),
            ("other", "found", false),
            ("own", "unknown", true),
            ("db", "full", true),
        ] {
            assert_eq!(
                scope.reads(schema, table).unwrap(),
                read,
                "{schema}.{table}"
            );
        }
        let refused = scope.reads("other", "unknown").unwrap_err();
        crate::error::assert_coded(&refused, "RIVET_SOURCE_CDC_TABLE_UNRESOLVED", 1);
        assert!(scope.owns(Some(("db", "full"))) && scope.owns(None));
        assert!(!scope.owns(Some(("db", "stranger"))));
        assert!(scope.owns(Some(("db", "found"))) && !scope.owns(Some(("other", "found"))));
        assert!(
            scope.owns(Some(("other", "unknown"))),
            "nothing resolved it"
        );
    }
}
