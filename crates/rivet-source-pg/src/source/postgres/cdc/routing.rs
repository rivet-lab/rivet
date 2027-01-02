//! Which tables of the server's log belong to the run, and what a refusal about one of them says.

use crate::config::dial::postgres::Pg;
use crate::error::Result;
use crate::source::cdc::ReadableColumns;
use crate::source::postgres::table_names::TableNames;
use crate::source::postgres::td_line::{split_qualified_ident, split_top_level_commas};
use crate::source::postgres::{column_grants, td_line};
use postgres::Client;
use postgres::types::Type;
use std::collections::{HashMap, HashSet};

/// What one CONFIGURED table can contribute to a `test_decoding` stream.
pub(crate) struct RelationRouting<'a> {
    /// The `table:` string the config asked for — what the sink routes BY.
    pub configured: &'a str,
    /// `pg_class.relkind` of the relation that name resolves to.
    pub(crate) relkind: char,
    /// `pg_class.relpersistence` — `u` for UNLOGGED.
    pub(crate) relpersistence: char,
    /// The CATALOG's spelling of the relation the config string resolved to, as `(schema, table)`.
    pub resolved: (String, String),
    /// Relations that inherit from it — partitions, or legacy `INHERITS` children.
    pub children: Vec<String>,
    /// For a partitioned parent: the LEAF partitions, from `pg_partition_tree`.
    pub leaves: Vec<String>,
}

/// The verdict for one configured table.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum RoutingVerdict {
    Routable,
    Never(String),
    Partial(String),
}

/// Classify one configured relation.
pub(crate) fn classify_routing(rel: &RelationRouting<'_>) -> RoutingVerdict {
    let cfg = rel.configured;
    let (rs, rt) = (&rel.resolved.0, &rel.resolved.1);

    if !crate::source::cdc::sink::table_matches(crate::config::SourceType::Postgres, cfg, rs, rt) {
        if seeded!(
            "pg-dotted-relname-routing-refusal-names-a-spelling-that-cannot-match",
            false,
            true
        ) && rt.contains('.')
        {
            return RoutingVerdict::Never(format!(
                "pg cdc: `{cfg}` resolves to the relation `{rs}.{rt}`, whose NAME holds a dot. \
                 Routing reads a dotted `table:` as `schema.table`, so no spelling of `table:` \
                 can route it, and its changes would be dropped while the slot advanced past \
                 them. Rename the relation to a name without a dot, or drop it from the config."
            ));
        }
        return RoutingVerdict::Never(format!(
            "pg cdc: `{cfg}` resolves to the relation `{rs}.{rt}`, but routing compares the              config string BYTE-EXACT against the name test_decoding emits — and those two              disagree here. The schema probe would read `{rs}.{rt}`'s columns while events              carrying a different spelling route nowhere, so the run would either capture              NOTHING or write rows under the wrong table's schema, silently, past an              advancing slot. Set `table:` to `{rs}.{rt}` exactly as the catalog spells it."
        ));
    }

    if rel.relpersistence == 'u' {
        return RoutingVerdict::Never(format!(
            "pg cdc: `{cfg}` is an UNLOGGED table. Unlogged tables write no WAL, so logical              decoding never produces a single event for them and the capture would report              success with zero rows forever while the slot advanced past other traffic.              `ALTER TABLE {rs}.{rt} SET LOGGED` to capture it, or drop it from the config."
        ));
    }

    match rel.relkind {
        'p' => {
            let named = if rel.leaves.is_empty() {
                "it has no partitions yet".to_string()
            } else {
                format!("currently {}", rel.leaves.join(", "))
            };
            RoutingVerdict::Never(format!(
                "pg cdc: `{cfg}` is a PARTITIONED table — it stores no rows itself, and \
                 test_decoding names the PARTITION a row landed in, never the parent. Routing is \
                 byte-exact, so every change would be dropped AND the slot would advance past it: \
                 PostgreSQL frees the WAL and the changes are gone from the log and the \
                 destination alike, while the run reports success with 0 rows. Capture the \
                 partitions by name ({named}) — a partition added later needs its own entry — or \
                 snapshot the parent with `mode: full`, which reads through the parent normally."
            ))
        }
        'm' => RoutingVerdict::Partial(format!(
            "pg cdc: `{cfg}` is a MATERIALIZED VIEW. It CAN be captured — a `REFRESH \
             MATERIALIZED VIEW CONCURRENTLY` decodes as ordinary row events under its \
             own name — but know what that delivers: REFRESH DELTAS, not the base \
             table's own changes, and a PLAIN `REFRESH MATERIALIZED VIEW` emits \
             nothing at all, so a capture whose refresh job uses the plain form sits \
             at 0 rows forever while reporting success. Capture the base table(s) \
             instead if you want the source's changes."
        )),
        'v' | 'f' => {
            let what = match rel.relkind {
                'v' => "a VIEW",
                _ => "a FOREIGN TABLE",
            };
            RoutingVerdict::Never(format!(
                "pg cdc: `{cfg}` is {what}, which writes no WAL under its own name — no change \
                 event can ever carry it, so capture would drop everything while advancing the \
                 slot past it (a success with 0 rows, unrecoverable). Capture the BASE table(s) it \
                 reads instead."
            ))
        }
        'r' | 'P' if !rel.children.is_empty() => RoutingVerdict::Partial(format!(
            "pg cdc: `{cfg}` has {} inheritance child table(s) ({}). test_decoding names the CHILD \
             a row landed in, so changes written directly to a child route NOWHERE while the \
             parent's own rows capture normally — a partial, silent gap whose size depends on how \
             the writers address the table. List the children as captured tables if their changes \
             matter.",
            rel.children.len(),
            rel.children.join(", ")
        )),
        _ => RoutingVerdict::Routable,
    }
}

/// What the prerequisite probe prepares for each captured table.
pub(crate) enum Probe<'a> {
    Whole,
    Readable(Option<&'a HashMap<String, ReadableColumns>>),
}

impl<'a> Probe<'a> {
    /// The probe a stream opened with `readable` runs.
    pub(super) fn of(readable: Option<&'a HashMap<String, ReadableColumns>>) -> Self {
        match readable {
            Some(r) => Self::Readable(Some(r)),
            None => Self::Whole,
        }
    }

    /// Whether a `SELECT` finding the names of `found` is all the probe of `table` would tell.
    pub(super) fn is_answered_by(&self, found: &HashSet<String>, table: &str) -> bool {
        matches!(self, Self::Whole) && found.contains(table)
    }

    /// The statement that describes `table`: every column, or only the ones the account may read.
    pub(super) fn select_of(
        &self,
        client: &mut Client,
        table: &str,
    ) -> Result<crate::sql::Statement> {
        match self {
            Self::Whole => Ok(crate::sql::TableName::written(table).select_all()),
            Self::Readable(resolved) => match (*resolved).and_then(|r| r.get(table)) {
                Some(r) => Ok(r.select.clone()),
                None => {
                    column_grants::readable_columns(client, table.trim()).map(|(_, _, r)| r.select)
                }
            },
        }
    }
}

/// A configured name beside the `(schema, table)` it was resolved to.
pub(super) type Resolved<'a> = (&'a str, Option<(String, String)>);

/// What the catalog holds of each table of `resolved` it finds, in their order, and whether a `SELECT` of this session finds it by the configured name.
pub(super) fn relations_of<'a>(
    client: &mut Client,
    resolved: &[Resolved<'a>],
) -> Result<Vec<(RelationRouting<'a>, bool)>> {
    use anyhow::Context as _;
    let names: Vec<&str> = resolved.iter().map(|(cfg, _)| *cfg).collect();
    let of = |part: fn(&(String, String)) -> &str| -> Vec<Option<&str>> {
        resolved.iter().map(|(_, r)| r.as_ref().map(part)).collect()
    };
    let (schemas, tables) = (of(|r| &r.0), of(|r| &r.1));
    let rows = client
        .query_typed(
            "SELECT t.at, c.relkind::pg_catalog.text, c.relpersistence::pg_catalog.text, \
                    n.nspname::pg_catalog.text, c.relname::pg_catalog.text, \
                    ARRAY(SELECT n2.nspname || '.' || c2.relname FROM pg_inherits i \
                            JOIN pg_class c2 ON c2.oid = i.inhrelid \
                            JOIN pg_namespace n2 ON n2.oid = c2.relnamespace \
                           WHERE i.inhparent = c.oid), \
                    CASE WHEN c.relkind = 'p' THEN \
                        ARRAY(SELECT pt.relid::pg_catalog.regclass::pg_catalog.text \
                                FROM pg_partition_tree(c.oid) pt WHERE pt.isleaf) \
                    ELSE '{}' END, \
                    coalesce(c.oid = to_regclass(t.cfg), false) \
               FROM unnest($1::pg_catalog.text[], $2::pg_catalog.text[], $3::pg_catalog.text[]) \
                    WITH ORDINALITY AS t(cfg, sch, tab, at) \
               CROSS JOIN LATERAL (SELECT oid, relkind, relpersistence, relname, relnamespace FROM pg_class \
                                    WHERE relname = t.tab OR (t.sch IS NULL AND oid = to_regclass(t.cfg)) OFFSET 0) c \
               JOIN pg_namespace n ON n.oid = c.relnamespace AND (t.sch IS NULL OR n.nspname = t.sch) \
              ORDER BY t.at",
            &[
                (&names, Type::TEXT_ARRAY),
                (&schemas, Type::TEXT_ARRAY),
                (&tables, Type::TEXT_ARRAY),
            ],
        )
        .pg()
        .with_context(|| {
            crate::source::cdc::Step(format!(
                "pg cdc: reading pg_class to check that `{}` is routable",
                names.join("`, `")
            ))
        })?;
    let mut found = Vec::with_capacity(rows.len());
    for row in &rows {
        let at: i64 = row.try_get(0).pg()?;
        let first = |code: String, unsaid: char| code.chars().next().unwrap_or(unsaid);
        let named = (1..).zip(&names).find(|(place, _)| *place == at);
        let Some((_, configured)) = named else {
            continue;
        };
        let rel = RelationRouting {
            configured,
            relkind: first(row.try_get(1).pg()?, '?'),
            relpersistence: first(row.try_get(2).pg()?, 'p'),
            resolved: (row.try_get(3).pg()?, row.try_get(4).pg()?),
            children: row.try_get(5).pg()?,
            leaves: row.try_get(6).pg()?,
        };
        found.push((rel, row.try_get(7).pg()?));
    }
    Ok(found)
}

/// Refuse a run whose captured tables' readable columns are no longer the ones it resolved before its anchor.
pub(super) fn refuse_grants_moved_since_resolved(
    client: &mut Client,
    configured: &[String],
    resolved: &HashMap<String, ReadableColumns>,
) -> Result<()> {
    let now = column_grants::readable_columns_now(client, configured)?;
    match crate::source::column_grants::first_grants_change(configured, resolved, &now) {
        Some(why) => Err(crate::error::coded(
            crate::error::codes::SOURCE_CDC_GRANTS_CHANGED,
            format!(
                "pg cdc: {why}; nothing read since the last delivered change was delivered. \
                 Re-run: the next run reads the grants as they are now and resumes from the \
                 checkpoint, so nothing is lost"
            ),
        )),
        None => Ok(()),
    }
}

/// Why a configured table the schema probe cannot prepare is refused.
pub(crate) fn table_probe_refusal(
    table: &str,
    sqlstate: Option<&str>,
    said: &str,
) -> anyhow::Error {
    if sqlstate == Some("42P01") {
        return crate::source::cdc::table_absent(
            "pg",
            table,
            "as this connection's search_path resolves it",
        );
    }
    crate::source::cdc::table_unreadable("pg", table, said)
}

/// The relations a `test_decoding` TRUNCATE line names; empty if the line is not a TRUNCATE.
pub(crate) fn truncate_targets(data: &str) -> Vec<(String, String)> {
    td_line::truncate_relations(data).map_or_else(Vec::new, |relations| {
        split_top_level_commas(relations)
            .into_iter()
            .map(|q| split_qualified_ident(q.trim()))
            .collect()
    })
}

/// Refuse a TRUNCATE on a captured table, naming why re-running cannot fix it; `past` is the end of the transaction that truncated.
pub(crate) fn truncate_refusal_message(
    slot: &str,
    past: &str,
    schema: &str,
    table: &str,
) -> String {
    let qualified = if schema.is_empty() {
        table.to_string()
    } else {
        format!("{schema}.{table}")
    };
    format!(
        "pg cdc: `{qualified}` was TRUNCATEd, and this reader cannot represent that as a \
         change. Skipping it would leave every row the truncate removed sitting in the \
         destination with no DELETE to retract it — the source empty, the destination \
         not, permanently, because those rows left the source without events and no \
         later capture can reconcile them. \
         \
         AND THIS RUN WILL NOT MOVE ON ITS OWN. The peek is non-consuming, so the \
         slot still sits on this commit: every later run meets it first and clean \
         changes queued BEHIND it are blocked too, while the un-acked slot pins WAL. \
         MEASURED — a truncate followed by an ordinary INSERT leaves the second run \
         failing identically. \
         \
         First get the slot past this commit: \
         `SELECT pg_replication_slot_advance('{slot}', '{past}')`. That passes the whole \
         transaction, with its changes to other tables of this stream, so re-baseline every table. \
         Re-baselining ALONE leaves the capture wedged, because the slot has not moved. \
         Then: {}",
        crate::source::cdc::checkpoint_identity::RECOVER
    )
}

/// Whether a configured name names its schema itself, so the connection's `search_path` has nothing to decide.
pub(crate) fn names_its_schema(cfg: &str) -> bool {
    cfg.contains('.')
        || seeded!(
            "pg-cdc-bare-name-routes-every-schema",
            !cfg.is_empty(),
            false
        )
}

/// The schema each table written without one resolves to on this connection.
pub(super) fn search_path_schemas(
    client: &mut Client,
    names: &mut TableNames,
    tables: &[String],
) -> Result<HashMap<String, String>> {
    let mut bare_schema = HashMap::new();
    for cfg in tables {
        if let Some(sch) = &names.of(client, cfg)?.search_path_schema {
            bare_schema.insert(cfg.clone(), sch.clone());
        }
    }
    Ok(bare_schema)
}

/// The type labels of a captured table's change that the session has not met, in the order they appear.
pub(super) fn unmet_labels<'a>(
    line: &'a td_line::Line<'_>,
    configured: &[String],
    bare_schema: &HashMap<String, String>,
    known: &std::collections::HashSet<String>,
) -> Vec<&'a str> {
    let (schema, table) = split_qualified_ident(line.relations);
    if !routes(configured, bare_schema, &schema, &table)
        || seeded!("pg-cdc-new-column-type-not-read-after-open", true, false)
    {
        return Vec::new();
    }
    let mut unmet: Vec<&str> = Vec::new();
    for col in line.new.iter().chain(line.old.iter().flatten()) {
        if !known.contains(&col.typ) && !unmet.contains(&col.typ.as_str()) {
            unmet.push(&col.typ);
        }
    }
    unmet
}

/// Whether a change of `schema.table` is captured.
pub(in crate::source::postgres) fn routes(
    configured: &[String],
    bare_schema: &HashMap<String, String>,
    schema: &str,
    table: &str,
) -> bool {
    configured.is_empty()
        || configured.iter().any(|c| {
            crate::source::cdc::sink::table_matches(
                crate::config::SourceType::Postgres,
                c,
                schema,
                table,
            ) && bare_schema.get(c).is_none_or(|s| s == schema)
        })
}

/// Whether a change of `schema.table` reaches a configured name only as a bare name's same-named relation of another schema than the one the search_path resolved.
pub(crate) fn is_a_foreign_twin(
    configured: &[String],
    bare_schema: &HashMap<String, String>,
    schema: &str,
    table: &str,
) -> bool {
    !bare_schema.is_empty()
        && !routes(configured, bare_schema, schema, table)
        && routes(configured, &HashMap::new(), schema, table)
}

#[cfg(test)]
mod tests {
    use crate::source::postgres::cdc::routing::{
        Probe, RelationRouting, RoutingVerdict, classify_routing, is_a_foreign_twin,
        names_its_schema, routes, table_probe_refusal, truncate_refusal_message, truncate_targets,
        unmet_labels,
    };
    use crate::source::postgres::td_line;
    use std::collections::{HashMap, HashSet};

    /// A bare name routes only the schema the search_path resolved it to.
    #[test]
    fn a_bare_name_routes_only_its_search_path_schema() {
        let cfg = vec![
            "orders".to_string(),
            "audit.log".to_string(),
            "loose".to_string(),
        ];
        let bare: HashMap<String, String> = [("orders".to_string(), "public".to_string())].into();
        assert!(routes(&cfg, &bare, "public", "orders"));
        assert!(
            !routes(&cfg, &bare, "sales", "orders"),
            "a same-named table of another schema"
        );
        assert!(routes(&cfg, &bare, "audit", "log"));
        assert!(!routes(&cfg, &bare, "public", "log"));
        assert!(
            routes(&cfg, &bare, "anywhere", "loose"),
            "unresolved: routes as before"
        );
        assert!(
            routes(&[], &bare, "x", "y"),
            "no configured table captures everything"
        );
        assert!(is_a_foreign_twin(&cfg, &bare, "sales", "orders"));
        assert!(!is_a_foreign_twin(&cfg, &bare, "public", "orders"));
        assert!(
            !is_a_foreign_twin(&cfg, &bare, "public", "unrelated"),
            "another table is the sink to drop"
        );
        assert!(
            !is_a_foreign_twin(&cfg, &HashMap::new(), "sales", "orders"),
            "nothing resolved: as before"
        );
    }

    /// An undefined table is the coded absent-table refusal; any other probe failure keeps the server's words.
    #[test]
    fn a_table_the_probe_cannot_prepare_is_absent_only_by_its_sqlstate() {
        let absent = table_probe_refusal(
            "orders",
            Some("42P01"),
            "relation \"orders\" does not exist",
        );
        assert_eq!(
            crate::error::error_code(&absent),
            Some("RIVET_SOURCE_TABLE_NOT_FOUND")
        );
        assert_eq!(
            absent.to_string(),
            "pg cdc: table `orders` does not exist on this server (as this connection's \
             search_path resolves it), so no change to it can be captured. Create the table, or \
             fix `table:` in the export, then re-run. If the table was captured before and has \
             been dropped, take it out of the config: the rows it had stay in the destination until \
             you delete them there."
        );
        for other in [Some("42501"), None] {
            let denied = table_probe_refusal("orders", other, "permission denied for table orders");
            assert_eq!(
                crate::error::error_code(&denied),
                Some("RIVET_SOURCE_QUERY_FAILED")
            );
            assert_eq!(
                denied.to_string(),
                "pg cdc: cannot read `orders` (permission denied for table orders); nothing was \
                 read or written."
            );
        }
    }

    /// The TRUNCATE recogniser and its addressing, graded offline.
    #[test]
    fn a_truncate_is_recognised_across_a_relation_list_and_refused_only_for_ours() {
        let one = |d: &str| truncate_targets(d);

        assert_eq!(
            one("table public.orders: TRUNCATE: (no-flags)"),
            vec![("public".to_string(), "orders".to_string())],
            "the exact line test_decoding emits for a single relation (measured on pg14)"
        );
        assert_eq!(
            one("table public.a, public.b: TRUNCATE: (no-flags)"),
            vec![
                ("public".to_string(), "a".to_string()),
                ("public".to_string(), "b".to_string())
            ],
            "a multi-relation TRUNCATE must yield EVERY relation — missing the list \
             is how the first version of this guard let the statement through"
        );
        assert_eq!(
            one("table \"My Schema\".\"Odd.Name\": TRUNCATE: (no-flags)"),
            vec![("My Schema".to_string(), "Odd.Name".to_string())],
            "a quoted identifier unquotes like every other wire identity (#279) — a \
             dot INSIDE quotes belongs to the name"
        );
        assert_eq!(
            one("table public.\"odd,name\": TRUNCATE: (no-flags)"),
            vec![("public".to_string(), "odd,name".to_string())],
            "splitting on a quoted comma would invent two relations that do not exist"
        );
        assert_eq!(
            one("table public.\"od\"\"d\", public.b: TRUNCATE: (no-flags)"),
            vec![
                ("public".to_string(), "od\"d".to_string()),
                ("public".to_string(), "b".to_string())
            ],
            "a doubled quote is an ESCAPE; mishandling it swallows the separator and \
             loses every relation after it — including possibly ours"
        );
        assert_eq!(
            one("table public.\"a\"\",b\": TRUNCATE: (no-flags)"),
            vec![("public".to_string(), "a\",b".to_string())],
            "escape then comma: still ONE relation"
        );

        assert_eq!(
            one("table public.\"a\"\"\", public.b: TRUNCATE: (no-flags)"),
            vec![
                ("public".to_string(), "a\"".to_string()),
                ("public".to_string(), "b".to_string())
            ],
            "a name ending in an escaped quote must still close, or the following \
             comma is read as part of it and every later relation disappears"
        );

        assert_eq!(
            one("table public.tord, public.\"o'brien\": TRUNCATE: (no-flags)"),
            vec![
                ("public".to_string(), "tord".to_string()),
                ("public".to_string(), "o'brien".to_string())
            ],
            "a quoted identifier containing an apostrophe must not blind the marker \
             scan — the truncate is then silently dropped and the destination keeps \
             rows the source no longer has"
        );
        assert!(
            one("table public.t: INSERT: v[text]:'not a : TRUNCATE: marker'").is_empty(),
            "a marker inside a string literal is data, not an operation"
        );

        assert!(
            one("table public.orders: INSERT: id[integer]:1").is_empty(),
            "an ordinary change must not be mistaken for a truncate"
        );
        assert!(one("COMMIT 123").is_empty(), "markers are not truncates");
        assert!(
            one("table public.t: DELETE: id[integer]:1").is_empty(),
            "DELETE stays a change — the guard is for the op with NO rows"
        );

        let any = HashMap::new();
        let cfg = vec!["public.orders".to_string()];
        assert!(
            routes(&cfg, &any, "public", "orders"),
            "our own table must fail the run — the divergence it leaves is permanent"
        );
        assert!(
            !routes(&cfg, &any, "public", "audit"),
            "another table's truncate must NOT fail this run: the slot decodes the \
             whole database, so refusing would make one truncated table an outage \
             for every export on it (the MySQL undecodable-rows lesson, #281)"
        );
        assert!(
            routes(&[], &any, "public", "audit"),
            "`rivet cdc` with no --table captures whatever the stream emits"
        );
        assert!(
            routes(&["orders".to_string()], &any, "otherschema", "orders"),
            "a bare config name matches any schema, exactly as sink::table_matches \
             routes it — a guard asking a different question protects the wrong set"
        );
        let multi = one("table public.other, public.orders: TRUNCATE: (no-flags)");
        assert!(
            multi.iter().any(|(s, t)| routes(&cfg, &any, s, t)),
            "a truncate naming ours SECOND must still be found: {multi:?}"
        );
        assert!(
            !one("table public.x, public.y: TRUNCATE: (no-flags)")
                .iter()
                .any(|(s, t)| routes(&cfg, &any, s, t)),
            "a list naming only OTHER tables must not fail this run"
        );

        let msg = truncate_refusal_message("s1", "0/2A", "public", "orders");
        assert!(
            msg.contains("public.orders")
                && msg.contains("`SELECT pg_replication_slot_advance('s1', '0/2A')`")
                && msg.ends_with(crate::source::cdc::checkpoint_identity::RECOVER),
            "the refusal must name the table AND the re-snapshot that recovers from \
             it; a bail with no way forward just moves the operator's problem: {msg}"
        );
        assert!(
            truncate_refusal_message("s1", "0/2A", "", "orders").contains("`orders`"),
            "a schema-less identity must not render a leading dot"
        );
    }

    #[test]
    fn classify_routing_refuses_only_the_relations_no_event_can_ever_name() {
        let rel = |kind: char, children: &[&str]| RelationRouting {
            configured: "public.t",
            relkind: kind,
            relpersistence: 'p',
            resolved: ("public".to_string(), "t".to_string()),
            leaves: children.iter().map(|c| c.to_string()).collect(),
            children: children.iter().map(|c| c.to_string()).collect(),
        };

        let RoutingVerdict::Never(why) = classify_routing(&rel('p', &["public.t_2026_01"])) else {
            panic!("a partitioned parent can never be routed — it must be refused");
        };
        assert!(
            why.contains("public.t_2026_01"),
            "the refusal must name the partitions, because listing them IS the \
             remediation: {why}"
        );

        let sub = RelationRouting {
            configured: "public.ml",
            relkind: 'p',
            relpersistence: 'p',
            resolved: ("public".to_string(), "ml".to_string()),
            children: vec!["public.ml_2026".to_string()],
            leaves: vec!["public.ml_2026_01".to_string()],
        };
        let RoutingVerdict::Never(why) = classify_routing(&sub) else {
            panic!("a sub-partitioned parent is still unroutable");
        };
        assert!(
            why.contains("public.ml_2026_01") && !why.contains("public.ml_2026,"),
            "the remediation must name the LEAF — naming the intermediate sends the \
             operator to a config this same guard refuses next run: {why}"
        );

        let RoutingVerdict::Never(why) = classify_routing(&rel('p', &[])) else {
            panic!("a partitioned parent with no partitions yet is still unroutable");
        };
        assert!(why.contains("no partitions yet"), "{why}");

        for (kind, word) in [('v', "VIEW"), ('f', "FOREIGN TABLE")] {
            let RoutingVerdict::Never(why) = classify_routing(&rel(kind, &[])) else {
                panic!("{kind} writes no WAL under its own name — it must be refused");
            };
            assert!(why.contains(word), "the refusal must say what it is: {why}");
        }

        let RoutingVerdict::Partial(why) = classify_routing(&rel('m', &[])) else {
            panic!(
                "a matview refreshed CONCURRENTLY emits row events under its own \
                 name — refusing it refuses a capture that works"
            );
        };
        assert!(
            why.contains("MATERIALIZED VIEW") && why.to_uppercase().contains("CONCURRENTLY"),
            "and the warning must name the ONE refresh form that decodes, since a \
             capture whose refresh job uses the plain form sits at 0 rows forever \
             while reporting success: {why}"
        );
        assert!(
            why.contains("not the base table") || why.contains("REFRESH DELTAS"),
            "it must also say WHAT is delivered — refresh deltas, not the source \
             table's changes — or an operator reads a working matview capture as \
             source CDC: {why}"
        );

        assert_eq!(classify_routing(&rel('r', &[])), RoutingVerdict::Routable);

        let mismatched = RelationRouting {
            configured: "MixedCase",
            relkind: 'r',
            relpersistence: 'p',
            resolved: ("public".to_string(), "mixedcase".to_string()),
            leaves: vec![],
            children: vec![],
        };
        let RoutingVerdict::Never(why) = classify_routing(&mismatched) else {
            panic!(
                "a config whose resolved identity differs from what routing compares \
                 must be refused — measured, it wrote rows under the WRONG table's \
                 schema with the real column absent entirely, exit 0"
            );
        };
        assert!(
            why.contains("public.mixedcase"),
            "the refusal must name the CATALOG's spelling — that spelling is the \
             remediation: {why}"
        );

        let three_part = RelationRouting {
            configured: "rivet.public.orders",
            relkind: 'r',
            relpersistence: 'p',
            resolved: ("public".to_string(), "orders".to_string()),
            leaves: vec![],
            children: vec![],
        };
        assert!(
            matches!(classify_routing(&three_part), RoutingVerdict::Never(_)),
            "a 3-part name resolves for the probe and never matches the router"
        );

        let unlogged = RelationRouting {
            configured: "public.t",
            relkind: 'r',
            relpersistence: 'u',
            resolved: ("public".to_string(), "t".to_string()),
            leaves: vec![],
            children: vec![],
        };
        let RoutingVerdict::Never(why) = classify_routing(&unlogged) else {
            panic!("an UNLOGGED table writes no WAL — capture is a guaranteed zero");
        };
        assert!(
            why.contains("SET LOGGED"),
            "the refusal must name the one-line fix: {why}"
        );
        assert_eq!(classify_routing(&rel('r', &[])), RoutingVerdict::Routable);

        let RoutingVerdict::Partial(why) = classify_routing(&rel('r', &["public.t_child"])) else {
            panic!("an inheritance parent routes its OWN rows — warn, never refuse");
        };
        assert!(
            why.contains("public.t_child") && why.contains('1'),
            "the warning must name the children and how many: {why}"
        );
    }

    /// A type label is unmet when its change is captured and no earlier read held it, once per label, new and old image alike.
    #[test]
    fn a_captured_change_names_the_labels_the_session_has_not_met() {
        let configured = ["public.t".to_string()];
        let bare: HashMap<String, String> = HashMap::new();
        let known: std::collections::HashSet<String> = ["integer".to_string()].into();
        let line = td_line::tokenize(
            "table public.t: UPDATE: old-key: id[integer]:1 tags[mood[]]:'{a}' new-tuple: id[integer]:1 tags[mood[]]:'{b}' w[money_d]:1",
        )
        .expect("a test_decoding line");
        assert_eq!(
            unmet_labels(&line, &configured, &bare, &known),
            ["mood[]", "money_d"]
        );
        let held: std::collections::HashSet<String> = ["integer", "mood[]", "money_d"]
            .into_iter()
            .map(String::from)
            .collect();
        assert!(unmet_labels(&line, &configured, &bare, &held).is_empty());
        let other = td_line::tokenize("table public.u: INSERT: tags[mood[]]:'{a}'")
            .expect("a test_decoding line");
        assert!(unmet_labels(&other, &configured, &bare, &known).is_empty());
        assert_eq!(unmet_labels(&other, &[], &bare, &known), ["mood[]"]);
    }

    /// A name names its schema itself only when it holds a dot.
    #[test]
    fn only_a_dotted_name_names_its_schema() {
        for (cfg, want) in [
            ("orders", false),
            ("Cap2", false),
            ("public.orders", true),
            ("a.b.c", true),
        ] {
            assert_eq!(names_its_schema(cfg), want, "{cfg}");
        }
    }

    /// A table read whole needs no probe of its own once its name is found; one read by columns always does.
    #[test]
    fn only_a_found_table_read_whole_needs_no_probe() {
        let found = HashSet::from(["t".to_string()]);
        assert!(Probe::Whole.is_answered_by(&found, "t"));
        assert!(!Probe::Whole.is_answered_by(&found, "gone"));
        assert!(!Probe::Readable(None).is_answered_by(&found, "t"));
    }
}
