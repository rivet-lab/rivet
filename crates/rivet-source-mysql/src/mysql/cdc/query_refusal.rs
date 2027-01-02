//! Which statements of the binlog end the run, and what the refusal tells the operator.

use crate::mysql::cdc::ddl::{
    column_rename_target, drop_database_target, drop_table_targets, is_schema_change_copy,
    partition_rows_targets, renamed_tables, statement_dml_target, statement_mentions,
    truncate_target,
};
use crate::mysql::cdc::routing::{NameFold, undecodable_event_is_ours};
use crate::mysql::harmless_ddl;
use crate::mysql::statement::SqlMode;
use mysql::binlog::events::{StatusVarVal, StatusVarsIterator};

/// Whether the statement-reading arms may refuse.
fn lexer_may_refuse(policy: bool, mentioned: bool) -> bool {
    !policy || mentioned
}

/// The `(schema, table)` of a column rename a run that projects (`columns_from.
fn refused_column_rename(
    projecting: bool,
    sql: &str,
    event_db: &str,
    mode: SqlMode,
    configured: &[String],
) -> Option<(String, String)> {
    if seeded!(
        "column-rename-in-the-backlog-read-as-before",
        true,
        !projecting
    ) {
        return None;
    }
    column_rename_target(sql, event_db, mode)
        .filter(|(sc, tb)| undecodable_event_is_ours(Some((sc, tb)), configured))
}

/// The table a rename a run that projects refuses touches.
fn refused_table_rename(
    projecting: bool,
    sql: &str,
    event_db: &str,
    mode: SqlMode,
    configured: &[String],
) -> Option<Option<(String, String)>> {
    if !projecting || seeded!("cdc-table-rename-not-refused", !sql.is_empty(), false) {
        return None;
    }
    renamed_tables(sql, event_db, mode)?.into_iter().find(|t| {
        undecodable_event_is_ours(
            t.as_ref().map(|(sc, tb)| (sc.as_str(), tb.as_str())),
            configured,
        )
    })
}

/// The captured table a rename takes the name from or gives another table's rows to, unless the same statement swaps in the copy a schema-change tool made of it.
fn replaced_table(
    renames: &[Option<(String, String)>],
    fold: Option<NameFold>,
    ours: impl Fn(Option<&(String, String)>) -> Option<Option<(String, String)>>,
) -> Option<Option<(String, String)>> {
    let spelled = |name: &str| fold.map_or_else(|| name.to_string(), |f| f.of(name));
    let swaps_in_a_copy = |table: &(String, String)| {
        renames.chunks(2).any(|pair| {
            let [Some(from), Some(to)] = pair else {
                return false;
            };
            (spelled(&to.0), spelled(&to.1)) == (spelled(&table.0), spelled(&table.1))
                && spelled(&from.0) == spelled(&to.0)
                && is_schema_change_copy(&spelled(&from.1), &spelled(&to.1))
        })
    };
    renames.iter().find_map(|name| {
        let named = ours(name.as_ref())?;
        (!name.as_ref().is_some_and(swaps_in_a_copy)).then_some(named)
    })
}

/// What a Query event is refused for, in the order the reader tries the reasons.
#[derive(Debug, PartialEq)]
pub(crate) enum QueryRefusal {
    Truncate((String, String)),
    ColumnRename((String, String)),
    TableRename(Option<(String, String)>),
    TableReplaced(Option<(String, String)>),
    Drop(Option<(String, String)>),
    DropDatabase(Option<String>),
    PartitionRows(Option<(String, String)>),
    StatementWrite(Option<(String, String)>),
    Mention(String),
}

impl QueryRefusal {
    /// The coded error the refusal stops the stream with.
    pub(super) fn into_error(self) -> anyhow::Error {
        use crate::source::cdc::checkpoint_identity::{truncated, undecodable};
        match self {
            QueryRefusal::Truncate((sc, tb)) => truncated(truncate_refusal_message(&sc, &tb)),
            QueryRefusal::ColumnRename((sc, tb)) => {
                undecodable(column_rename_refusal_message(&sc, &tb))
            }
            QueryRefusal::TableRename(t) => undecodable(table_rename_refusal_message(t.as_ref())),
            QueryRefusal::TableReplaced(t) => truncated(table_replaced_refusal_message(t.as_ref())),
            QueryRefusal::Drop(t) => truncated(drop_refusal_message(t.as_ref())),
            QueryRefusal::DropDatabase(db) => {
                truncated(drop_database_refusal_message(db.as_deref()))
            }
            QueryRefusal::PartitionRows(t) => truncated(partition_rows_refusal_message(t.as_ref())),
            QueryRefusal::StatementWrite(t) => {
                undecodable(statement_dml_refusal_message(t.as_ref()))
            }
            QueryRefusal::Mention(table) => undecodable(statement_mention_refusal_message(&table)),
        }
    }
}

/// A QUERY event's text as the binlog carries it.
pub(crate) struct QueryText<'a> {
    pub raw: &'a [u8],
    pub db: &'a [u8],
    pub(crate) collation: Option<u16>,
}

/// The collation id of the client character set among the raw status variables of a QUERY event.
pub(crate) fn client_collation(status_vars: &[u8]) -> Option<u16> {
    StatusVarsIterator::new(status_vars).find_map(|var| match var.get_value() {
        Ok(StatusVarVal::Charset { charset_client, .. }) => Some(charset_client),
        _ => None,
    })
}

/// The table to report when a statement's target is a captured one.
fn captured_table(
    target: Option<&(String, String)>,
    configured: &[String],
    fold: Option<NameFold>,
) -> Option<Option<(String, String)>> {
    let Some(fold) = fold else {
        let named = target.map(|(sc, tb)| (sc.as_str(), tb.as_str()));
        return undecodable_event_is_ours(named, configured).then(|| target.cloned());
    };
    if configured.is_empty() {
        return Some(target.cloned());
    }
    let Some((schema, table)) = target else {
        return Some(None);
    };
    let (schema, table) = (fold.of(schema), fold.of(table));
    configured
        .iter()
        .any(|c| {
            crate::source::cdc::sink::table_matches(
                crate::config::SourceType::Mysql,
                &c.to_ascii_lowercase(),
                &schema,
                &table,
            )
        })
        .then_some(Some((schema, table)))
}

/// Whether a database a statement drops holds a captured table.
fn captured_database(
    name: Option<&str>,
    configured: &[String],
    databases: &[String],
    fold: Option<NameFold>,
) -> Option<Option<String>> {
    let Some(name) = name else {
        return Some(None);
    };
    if configured.is_empty() {
        return Some(Some(name.to_string()));
    }
    match fold {
        None => databases
            .iter()
            .any(|d| d == name)
            .then(|| Some(name.to_string())),
        Some(fold) => {
            let name = fold.of(name);
            databases
                .iter()
                .any(|d| d.to_ascii_lowercase() == name)
                .then_some(Some(name))
        }
    }
}

/// The refusal a Query event earns: its text is read only without the grants policy, or under it for a statement that names a captured table.
pub(crate) fn query_refusal(
    policy: bool,
    fold: bool,
    text: &QueryText<'_>,
    mode: SqlMode,
    configured: &[String],
    databases: &[String],
) -> Option<QueryRefusal> {
    use crate::mysql::folded_name::{Spelling, folded, lossless_text};
    let mention = mention_under_policy(policy, fold, text.raw, configured);
    let by_text = lexer_may_refuse(policy, mention.is_some());
    let spelling = Spelling::of_collation(text.collation);
    let (sql, byte_per_char) = lossless_text(text.raw, spelling);
    let (db, db_bytes) = lossless_text(text.db, Spelling::Utf8);
    let fold = seeded!(
        "cdc-no-policy-name-compare-ignores-the-fold",
        policy && fold,
        fold
    )
    .then_some(NameFold {
        byte_per_char,
        spelling,
    });
    let event_db = match fold {
        Some(_) => folded(&db, db_bytes, Spelling::Utf8),
        None => db,
    };
    let (sql, event_db) = (sql.as_str(), event_db.as_str());
    let ours = |t: Option<&(String, String)>| captured_table(t, configured, fold);
    if let Some(t) = truncate_target(sql, event_db, mode)
        .filter(|_| by_text)
        .filter(|_| seeded!("cdc-truncate-read-past", false, true))
        .and_then(|t| ours(Some(&t)).flatten())
    {
        return Some(QueryRefusal::Truncate(t));
    }
    if let Some(t) = refused_column_rename(mention.is_some(), sql, event_db, mode, configured) {
        return Some(QueryRefusal::ColumnRename(t));
    }
    if let Some(t) = refused_table_rename(mention.is_some(), sql, event_db, mode, configured) {
        return Some(QueryRefusal::TableRename(t));
    }
    if let Some(t) = renamed_tables(sql, event_db, mode)
        .filter(|_| seeded!("mysql-cdc-table-replaced-read-on", false, by_text))
        .and_then(|renames| replaced_table(&renames, fold, ours))
    {
        return Some(QueryRefusal::TableReplaced(t));
    }
    if let Some(t) = drop_table_targets(sql, event_db, mode)
        .filter(|_| by_text)
        .and_then(|ts| ts.into_iter().find_map(|t| ours(t.as_ref())))
    {
        return Some(QueryRefusal::Drop(t));
    }
    if let Some(db) = drop_database_target(sql, mode)
        .filter(|_| seeded!("cdc-drop-database-not-refused", false, true))
        .and_then(|name| captured_database(name.as_deref(), configured, databases, fold))
    {
        return Some(QueryRefusal::DropDatabase(db));
    }
    if let Some(t) = partition_rows_targets(sql, event_db, mode)
        .filter(|_| seeded!("cdc-partition-data-change-not-refused", false, by_text))
        .and_then(|ts| ts.into_iter().find_map(|t| ours(t.as_ref())))
    {
        return Some(QueryRefusal::PartitionRows(t));
    }
    if let Some(t) = statement_dml_target(sql, event_db, mode)
        .filter(|_| by_text)
        .and_then(|t| ours(t.as_ref()))
    {
        return Some(QueryRefusal::StatementWrite(t));
    }
    mention
        .filter(|_| !harmless_ddl::is_harmless(text.raw, mode))
        .map(|table| QueryRefusal::Mention(table.to_string()))
}

/// Refuse a captured table renamed under `columns_from: grants`: privileges stay with the name the table had.
pub(crate) fn table_rename_refusal_message(target: Option<&(String, String)>) -> String {
    let what = match target {
        Some((schema, table)) if !schema.is_empty() => format!("`{schema}.{table}`"),
        Some((_, table)) => format!("`{table}`"),
        None => "a table this reader could not identify".to_string(),
    };
    format!(
        "mysql cdc: {what} was renamed (RENAME TABLE, or ALTER TABLE ... RENAME) in the log \
         being read, under `columns_from: grants`. MySQL does not move privileges when a table \
         is renamed: they stay with the name, so the table now under a name is not the one \
         its readable columns were granted on, and the rows logged before the rename and \
         after it would be read through one table's columns and delivered as another's. \
         Nothing past the rename was delivered. GRANT SELECT on the columns of the table that \
         holds the name now, then: {}",
        crate::source::cdc::checkpoint_identity::RECOVER
    )
}

/// Refuse a captured table renamed away, or another table renamed onto its name.
pub(crate) fn table_replaced_refusal_message(target: Option<&(String, String)>) -> String {
    let what = match target {
        Some((schema, table)) if !schema.is_empty() => format!("captured table `{schema}.{table}`"),
        Some((_, table)) => format!("captured table `{table}`"),
        None => "a table this reader could not identify".to_string(),
    };
    format!(
        "mysql cdc: {what} was renamed away, or another table was renamed onto its name, and the \
         log carries no row change for that. Reading on would leave the rows it held live in the \
         destination and miss the rows the table now under the name brought. The swap of \
         gh-ost (`_<table>_gho`) and pt-online-schema-change (`_<table>_new`) is read on where the \
         log shows the tool. {}",
        crate::source::cdc::checkpoint_identity::RECOVER
    )
}

/// Refuse a column renamed under `columns_from: grants`: privileges do not follow a rename.
pub(crate) fn column_rename_refusal_message(schema: &str, table: &str) -> String {
    format!(
        "mysql cdc: `{schema}.{table}` had a column renamed (ALTER TABLE ... RENAME COLUMN or \
         CHANGE) in the log being read, under `columns_from: grants`. MySQL does not carry \
         column privileges across a rename, so the rows logged before it would have been read \
         without the column and delivered with it missing, and nothing past the rename was \
         delivered. GRANT SELECT on the column's new name if it is to be delivered, then: {}",
        crate::source::cdc::checkpoint_identity::RECOVER
    )
}

/// Refuse a captured table whose partitions are emptied or swapped out, or whose tablespace is replaced.
pub(crate) fn partition_rows_refusal_message(target: Option<&(String, String)>) -> String {
    let what = match target {
        Some((schema, table)) if !schema.is_empty() => format!("`{schema}.{table}`"),
        Some((_, table)) => format!("`{table}`"),
        None => "a table this reader could not identify".to_string(),
    };
    format!(
        "mysql cdc: captured table {what} had a partition truncated, dropped or exchanged, \
         or its tablespace discarded or imported (ALTER TABLE ... TRUNCATE, DROP or EXCHANGE \
         PARTITION, DISCARD or IMPORT TABLESPACE) in the log being read, and this reader cannot represent that as a change: the server moves those rows with no row \
         event, so every row it took out would stay live in the destination and every row it \
         brought in would never be delivered. {}",
        crate::source::cdc::checkpoint_identity::RECOVER
    )
}

/// Refuse a database dropped with a captured table in it.
pub(crate) fn drop_database_refusal_message(database: Option<&str>) -> String {
    let what = match database {
        Some(db) => format!("database `{db}`, which holds a captured table,"),
        None => "a database this reader could not identify".to_string(),
    };
    format!(
        "mysql cdc: {what} was DROPped, and this reader cannot represent that as a change. \
         Skipping it would leave every row the captured table held live in the destination, and \
         a table created again under the same name would continue that history as if it were \
         one table. {}",
        crate::source::cdc::checkpoint_identity::RECOVER
    )
}

/// Refuse a DROP of a captured table: its rows leave the source without events, and a table re-created under the name is another table's history.
pub(crate) fn drop_refusal_message(target: Option<&(String, String)>) -> String {
    let what = match target {
        Some((schema, table)) if !schema.is_empty() => format!("`{schema}.{table}`"),
        Some((_, table)) => format!("`{table}`"),
        None => "a table this reader could not identify".to_string(),
    };
    format!(
        "mysql cdc: captured table {what} was DROPped, and this reader cannot represent that as a \
         change. Skipping it would leave every row it held live in the destination, and a table \
         re-created under the same name would continue that history as if it were one table. {}",
        crate::source::cdc::checkpoint_identity::RECOVER
    )
}

/// Refuse a change a writer logged as a SQL statement: this reader decodes only row events.
pub(crate) fn statement_dml_refusal_message(target: Option<&(String, String)>) -> String {
    let what = match target {
        Some((schema, table)) if !schema.is_empty() => format!("`{schema}.{table}`"),
        Some((_, table)) => format!("`{table}`"),
        None => "a table this reader could not identify".to_string(),
    };
    format!(
        "mysql cdc: a change to {what} was written to the binlog as a SQL STATEMENT (the writing \
         session ran with binlog_format=STATEMENT or MIXED), and this reader decodes only row \
         events. Skipping it would drop the change while the checkpoint moves past it. Set \
         binlog_format=ROW for every writer — the global setting does not bind a session that \
         changes its own — then: {}",
        crate::source::cdc::checkpoint_identity::RECOVER
    )
}

/// Refuse a TRUNCATE on a captured table.
pub(crate) fn truncate_refusal_message(schema: &str, table: &str) -> String {
    let qualified = if schema.is_empty() {
        table.to_string()
    } else {
        format!("{schema}.{table}")
    };
    format!(
        "mysql cdc: `{qualified}` was TRUNCATEd, and this reader cannot represent that as a \
         change. Skipping it would leave every row the truncate removed sitting in the \
         destination with no DELETE to retract it — the source empty, the destination \
         not, permanently, because those rows left the source without events and no \
         later capture can reconcile them. {}",
        crate::source::cdc::checkpoint_identity::RECOVER
    )
}

/// rolled-back row as committed.
pub(crate) fn xa_prepare_refusal_message(schema: &str, table: &str) -> String {
    let qualified = if schema.is_empty() {
        table.to_string()
    } else {
        format!("{schema}.{table}")
    };
    format!(
        "mysql cdc: `{qualified}` was written inside an XA transaction that reached \
         `XA PREPARE`, and this reader cannot frame a prepared branch. Prepared is not \
         committed — the branch may still `XA ROLLBACK` — and rivet holds one \
         transaction buffer per stream, so the NEXT transaction's commit would drain \
         these rows too and publish them under ITS position: rows that never existed, \
         stamped with someone else's commit. Fabricating a row is worse than failing, \
         so the run stops with the checkpoint unmoved.\n\n\
         This does NOT clear by re-running: the prepare stays in the binlog and every \
         run from this checkpoint reaches it again. To move past it: {} To avoid it, \
         do not drive captured tables through an XA transaction manager until rivet \
         frames XA branches by their xid; those tables can be exported with `mode: \
         full` meanwhile.",
        crate::source::cdc::checkpoint_identity::RECOVER
    )
}

/// The captured table a statement names, only under the grants policy.
pub(super) fn mention_under_policy<'a>(
    policy: bool,
    fold: bool,
    raw: &[u8],
    configured: &'a [String],
) -> Option<&'a str> {
    policy
        .then(|| {
            statement_mentions(
                seeded!("cdc-policy-name-arm-ignores-the-case-fold", false, fold),
                raw,
                configured,
            )
        })
        .flatten()
}

/// Refuse a statement that names a captured table under `columns_from.
pub(crate) fn statement_mention_refusal_message(table: &str) -> String {
    format!(
        "mysql cdc: a statement in the log being read names the captured table `{table}`, \
         under `columns_from: grants`. It is not one of the statements read as leaving every \
         column as it was (an index added or dropped, a table comment, a nullable column added \
         without a default), and it may rename, drop, retype or hide a column (privileges stay \
         with the name and do not follow a rename), so the rows \
         logged before it and after it could be read through different columns. Nothing past \
         the statement was delivered. GRANT SELECT on the columns the export needs if they \
         are missing, then: {}",
        crate::source::cdc::checkpoint_identity::RECOVER
    )
}

#[cfg(test)]
mod tests {
    use crate::mysql::cdc::ddl::{drop_database_target, statement_mentions};
    use crate::mysql::cdc::query_refusal::{
        QueryRefusal, QueryText, client_collation, column_rename_refusal_message,
        drop_database_refusal_message, drop_refusal_message, lexer_may_refuse,
        mention_under_policy, partition_rows_refusal_message, query_refusal, refused_column_rename,
        refused_table_rename, statement_dml_refusal_message, statement_mention_refusal_message,
        table_rename_refusal_message, table_replaced_refusal_message, truncate_refusal_message,
        xa_prepare_refusal_message,
    };
    use crate::mysql::statement::SqlMode;
    use crate::source::cdc::checkpoint_identity::RECOVER;

    #[test]
    fn a_run_refuses_a_rename_only_when_it_projects_and_captures_the_table() {
        let rename = "ALTER TABLE orders RENAME COLUMN a TO b";
        let only = |t: &str| vec![t.to_string()];
        let orders = Some(("shop".to_string(), "orders".to_string()));
        assert_eq!(
            refused_column_rename(
                true,
                rename,
                "shop",
                SqlMode::default(),
                &only("shop.orders")
            ),
            orders
        );
        assert_eq!(
            refused_column_rename(true, rename, "shop", SqlMode::default(), &[]),
            orders
        );
        assert_eq!(
            refused_column_rename(
                false,
                rename,
                "shop",
                SqlMode::default(),
                &only("shop.orders")
            ),
            None
        );
        assert_eq!(
            refused_column_rename(
                true,
                rename,
                "shop",
                SqlMode::default(),
                &only("shop.other")
            ),
            None
        );
        assert_eq!(
            refused_column_rename(
                true,
                rename,
                "other",
                SqlMode::default(),
                &only("shop.orders")
            ),
            None
        );
        assert_eq!(
            refused_column_rename(
                true,
                "ALTER TABLE orders ADD x INT",
                "shop",
                SqlMode::default(),
                &only("shop.orders")
            ),
            None
        );
    }

    #[test]
    fn a_captured_table_renamed_away_or_renamed_onto_is_refused() {
        for (sql, table) in [
            ("RENAME TABLE shop.kinds TO shop.kinds_old", at("kinds")),
            ("RENAME TABLE shop.other TO shop.kinds", at("kinds")),
            (
                "RENAME TABLE shop.kinds TO shop.kinds_old, shop.other TO shop.kinds",
                at("kinds"),
            ),
            ("ALTER TABLE shop.kinds RENAME TO shop.z", at("kinds")),
            ("ALTER TABLE shop.other RENAME shop.ship", at("ship")),
            ("RENAME TABLE shop.kinds TO shop._kinds_del", at("kinds")),
            ("RENAME TABLE shop._ship_gho TO shop.kinds", at("kinds")),
            ("RENAME TABLE z._kinds_gho TO shop.kinds", at("kinds")),
            (
                "RENAME TABLE shop.kinds TO shop._kinds_del, shop._kinds_gho TO shop.kinds, shop.ship TO shop.z",
                at("ship"),
            ),
            ("RENAME TABLE shop.kinds z", at("kinds")),
        ] {
            assert_eq!(
                refusal(false, false, sql.as_bytes()),
                Some(QueryRefusal::TableReplaced(table)),
                "{sql}"
            );
        }
        for sql in [
            "RENAME TABLE shop.other TO shop.z",
            "RENAME TABLE z.kinds TO z.ship",
            "RENAME TABLE shop.KINDS TO shop.z",
            "ALTER TABLE shop.kinds RENAME COLUMN a TO b",
            "ALTER TABLE shop.kinds RENAME INDEX a TO b",
        ] {
            assert_eq!(refusal(false, false, sql.as_bytes()), None, "{sql}");
        }
        assert_eq!(
            refusal(false, true, b"RENAME TABLE shop.other TO shop.KINDS"),
            Some(QueryRefusal::TableReplaced(at("kinds")))
        );
    }

    #[test]
    fn the_cut_over_of_a_schema_change_tool_is_read_on() {
        for (fold, sql) in [
            (
                false,
                "rename /* gh-ost */ table `shop`.`kinds` to `shop`.`_kinds_del`, `shop`.`_kinds_gho` to `shop`.`kinds`",
            ),
            (
                false,
                "RENAME TABLE `shop`.`kinds` TO `shop`.`_kinds_old`, `shop`.`_kinds_new` TO `shop`.`kinds`",
            ),
            (
                false,
                "RENAME TABLE shop.kinds TO shop.__kinds_old, shop.__kinds_new TO shop.kinds",
            ),
            (
                true,
                "RENAME TABLE Shop.Kinds TO shop._Kinds_del, shop._Kinds_gho TO shop.KINDS",
            ),
        ] {
            assert_eq!(refusal(false, fold, sql.as_bytes()), None, "{sql}");
        }
        assert_eq!(
            refusal(
                true,
                false,
                b"RENAME TABLE shop.kinds TO shop._kinds_del, shop._kinds_gho TO shop.kinds"
            ),
            Some(QueryRefusal::TableRename(at("kinds"))),
            "privileges stay with the name, so the policy refuses any rename"
        );
    }

    #[test]
    fn a_replaced_table_is_refused_as_truncated_and_names_the_cut_overs_read_on() {
        let e = QueryRefusal::TableReplaced(at("kinds")).into_error();
        assert_eq!(
            crate::error::code_of(&e).map(|c| c.id),
            Some(crate::error::codes::SOURCE_CDC_TRUNCATED.id)
        );
        let said = e.to_string();
        assert!(
            said.contains("captured table `shop.kinds` was renamed away"),
            "{said}"
        );
        assert!(
            said.contains("_<table>_gho") && said.contains("_<table>_new"),
            "{said}"
        );
        let bare = table_replaced_refusal_message(Some(&(String::new(), "kinds".to_string())));
        assert!(bare.contains("captured table `kinds`"), "{bare}");
        assert!(table_replaced_refusal_message(None).contains("a table this reader could not"));
    }

    #[test]
    fn a_run_refuses_a_table_rename_only_when_it_projects_and_captures_a_table_it_touches() {
        let only = |t: &str| vec![t.to_string()];
        let swap = "RENAME TABLE orders TO orders_old, orders_new TO orders";
        let orders = Some(Some(("shop".to_string(), "orders".to_string())));
        let refuse = |projecting: bool, sql: &str, db: &str, cfg: &[String]| {
            refused_table_rename(projecting, sql, db, SqlMode::default(), cfg)
        };
        assert_eq!(refuse(true, swap, "shop", &only("shop.orders")), orders);
        assert_eq!(refuse(true, swap, "shop", &[]), orders);
        assert_eq!(refuse(false, swap, "shop", &only("shop.orders")), None);
        assert_eq!(refuse(true, swap, "shop", &only("shop.other")), None);
        assert_eq!(refuse(true, swap, "other", &only("shop.orders")), None);
        assert_eq!(
            refuse(
                true,
                "RENAME TABLE staging TO orders",
                "shop",
                &only("shop.orders")
            ),
            orders,
            "a table renamed onto a captured name is touched"
        );
        assert_eq!(
            refuse(
                true,
                "ALTER TABLE orders RENAME TO orders_old",
                "shop",
                &only("shop.orders_old")
            ),
            Some(Some(("shop".to_string(), "orders_old".to_string()))),
            "a table renamed from a captured name is touched"
        );
        assert_eq!(
            refuse(true, "RENAME TABLE a TO", "shop", &only("shop.orders")),
            Some(None),
            "a name this reader cannot read is refused, as every other statement's"
        );
        assert_eq!(
            refuse(
                true,
                "ALTER TABLE orders RENAME COLUMN a TO b",
                "shop",
                &only("shop.orders")
            ),
            None
        );
    }

    #[test]
    fn the_table_rename_refusal_names_the_table_the_cause_and_the_rebaseline() {
        let said = table_rename_refusal_message(Some(&("shop".to_string(), "orders".to_string())));
        assert!(
            said.starts_with(
                "mysql cdc: `shop.orders` was renamed (RENAME TABLE, or ALTER TABLE ... RENAME) in the log being read, under `columns_from: grants`."
            ),
            "{said}"
        );
        assert!(
            said.contains("MySQL does not move privileges when a table is renamed"),
            "{said}"
        );
        assert!(
            said.contains("GRANT SELECT on the columns of the table that holds the name now"),
            "{said}"
        );
        assert!(
            said.ends_with(crate::source::cdc::checkpoint_identity::RECOVER),
            "{said}"
        );
        assert!(
            table_rename_refusal_message(None).contains("a table this reader could not identify")
        );
    }

    #[test]
    fn the_rename_refusal_names_the_table_the_cause_and_the_rebaseline() {
        let said = column_rename_refusal_message("shop", "orders");
        assert!(
            said.starts_with("mysql cdc: `shop.orders` had a column renamed"),
            "{said}"
        );
        assert!(
            said.contains("GRANT SELECT on the column's new name"),
            "{said}"
        );
        assert!(
            said.ends_with(crate::source::cdc::checkpoint_identity::RECOVER),
            "{said}"
        );
        assert!(column_rename_refusal_message("a", "b").contains("`a.b`"));
    }

    fn refusal(policy: bool, fold: bool, raw: &[u8]) -> Option<QueryRefusal> {
        let cfg = vec!["shop.kinds".to_string(), "shop.ship".to_string()];
        let text = QueryText {
            raw,
            db: b"x",
            collation: Some(45),
        };
        query_refusal(
            policy,
            fold,
            &text,
            SqlMode::default(),
            &cfg,
            &["shop".to_string()],
        )
    }

    fn at(t: &str) -> Option<(String, String)> {
        Some(("shop".to_string(), t.to_string()))
    }

    fn refusal_in(collation: u16, fold: bool, raw: &[u8]) -> Option<QueryRefusal> {
        let cfg = vec!["shop.kinds".to_string(), "shop.ship".to_string()];
        let text = QueryText {
            raw,
            db: b"x",
            collation: Some(collation),
        };
        query_refusal(
            false,
            fold,
            &text,
            SqlMode::default(),
            &cfg,
            &["shop".to_string()],
        )
    }

    #[test]
    fn a_statement_is_read_for_the_table_it_spells_whatever_the_server_folds() {
        for fold in [false, true] {
            assert_eq!(
                refusal(false, fold, b"TRUNCATE TABLE shop.kinds"),
                Some(QueryRefusal::Truncate(at("kinds").unwrap()))
            );
            assert_eq!(
                refusal(false, fold, b"DROP TABLE shop.kinds"),
                Some(QueryRefusal::Drop(at("kinds")))
            );
            assert_eq!(
                refusal(false, fold, b"DELETE FROM shop.kinds"),
                Some(QueryRefusal::StatementWrite(at("kinds")))
            );
            assert_eq!(
                refusal(
                    false,
                    fold,
                    "TRUNCATE TABLE shop.\u{43a}\u{438}\u{43d}".as_bytes()
                ),
                None
            );
            assert_eq!(
                refusal(
                    false,
                    fold,
                    "TRUNCATE TABLE shop.\u{4e00}\u{4e8c}".as_bytes()
                ),
                None
            );
            assert_eq!(refusal(false, fold, b"TRUNCATE TABLE shop.kind"), None);
            assert_eq!(refusal(false, fold, b"TRUNCATE TABLE shop.kindsx"), None);
            assert_eq!(refusal(false, fold, b"TRUNCATE TABLE other.kinds"), None);
            assert_eq!(
                refusal(false, fold, b"ALTER TABLE shop.kinds RENAME COLUMN a TO b"),
                None
            );
            assert_eq!(
                refusal(false, fold, b"RENAME TABLE shop.kinds TO shop.z"),
                Some(QueryRefusal::TableReplaced(at("kinds")))
            );
        }
    }

    #[test]
    fn a_server_that_keeps_case_reads_another_spelling_as_another_table() {
        let kelvin = "TRUNCATE TABLE shop.\u{212a}inds";
        for raw in [
            &b"TRUNCATE TABLE shop.KINDS"[..],
            b"DROP TABLE shop.KINDS",
            b"DELETE FROM shop.KINDS",
            b"TRUNCATE TABLE SHOP.kinds",
            kelvin.as_bytes(),
        ] {
            assert_eq!(
                refusal(false, false, raw),
                None,
                "{}",
                String::from_utf8_lossy(raw)
            );
        }
    }

    #[test]
    fn a_server_that_folds_reads_the_spellings_it_resolves_to_the_captured_table() {
        let kelvin = "\u{212a}inds";
        for raw in [
            "TRUNCATE TABLE shop.KINDS".to_string(),
            "TRUNCATE TABLE SHOP.kinds".to_string(),
            format!("TRUNCATE TABLE `shop`.`{kelvin}`"),
            format!("TRUNCATE TABLE shop.{kelvin}"),
            "TRUNCATE TABLE shop.k\u{130}nds".to_string(),
            "TRUNCATE TABLE shop.K\u{130}NDS".to_string(),
        ] {
            let got = refusal(false, true, raw.as_bytes());
            assert!(
                matches!(&got, Some(QueryRefusal::Truncate(t)) if t.1 == "kinds"),
                "{raw}: {got:?}"
            );
        }
        assert_eq!(
            refusal(false, true, b"DROP TABLE shop.KINDS"),
            Some(QueryRefusal::Drop(at("kinds")))
        );
        assert_eq!(
            refusal(false, true, b"DELETE FROM shop.KINDS WHERE id = 1"),
            Some(QueryRefusal::StatementWrite(at("kinds")))
        );
        assert_eq!(
            refusal(
                false,
                true,
                format!("DROP TABLE shop.a, shop.{kelvin}").as_bytes()
            ),
            Some(QueryRefusal::Drop(at("kinds")))
        );
    }

    #[test]
    fn a_bare_name_is_read_in_the_database_the_event_ran_in_as_the_server_folds_it() {
        let cfg = vec!["shop.kinds".to_string()];
        let run = |fold: bool, db: &[u8], raw: &[u8]| {
            let text = QueryText {
                raw,
                db,
                collation: Some(45),
            };
            query_refusal(
                false,
                fold,
                &text,
                SqlMode::default(),
                &cfg,
                &["shop".to_string()],
            )
        };
        assert_eq!(
            run(true, b"SHOP", b"TRUNCATE KINDS"),
            Some(QueryRefusal::Truncate(at("kinds").unwrap()))
        );
        assert_eq!(
            run(true, "SHOP".as_bytes(), b"DELETE FROM kinds"),
            Some(QueryRefusal::StatementWrite(at("kinds")))
        );
        assert_eq!(run(false, b"SHOP", b"TRUNCATE KINDS"), None);
        assert_eq!(
            run(false, b"shop", b"TRUNCATE kinds"),
            Some(QueryRefusal::Truncate(at("kinds").unwrap()))
        );
        assert_eq!(run(true, b"other", b"TRUNCATE KINDS"), None);
    }

    #[test]
    fn the_fold_is_the_one_the_client_character_set_spells() {
        let spelled = |bytes: &[u8]| [&b"TRUNCATE TABLE shop.k"[..], bytes, b"nds"].concat();
        let kelvin = [
            (45, &[0xE2, 0x84, 0xAA][..]),
            (33, &[0xE2, 0x84, 0xAA]),
            (63, &[0xE2, 0x84, 0xAA]),
            (248, &[0x81, 0x36, 0xBF, 0x32]),
        ];
        for (collation, bytes) in kelvin {
            let raw = [&b"TRUNCATE TABLE shop."[..], bytes, b"inds"].concat();
            assert_eq!(
                refusal_in(collation, true, &raw),
                Some(QueryRefusal::Truncate(at("kinds").unwrap())),
                "collation {collation}"
            );
        }
        let dotted = [
            (45, &[0xC4, 0xB0][..]),
            (248, &[0x81, 0x30, 0x90, 0x32]),
            (12, &[0x8F, 0xAA, 0xC4]),
            (97, &[0x8F, 0xAA, 0xC4]),
            (30, &[0xDD]),
        ];
        for (collation, bytes) in dotted {
            let raw = spelled(bytes);
            assert_eq!(
                refusal_in(collation, true, &raw),
                Some(QueryRefusal::Truncate(at("kinds").unwrap())),
                "collation {collation}"
            );
        }
        for (collation, bytes) in [
            (8, &[0xC4, 0xB0][..]),
            (8, &[0xDD]),
            (45, &[0xDD]),
            (45, &[0x8F, 0xAA, 0xC4]),
            (248, &[0xC4, 0xB0]),
            (30, &[0xC4, 0xB0]),
            (12, &[0xC4, 0xB0]),
        ] {
            assert_eq!(
                refusal_in(collation, true, &spelled(bytes)),
                None,
                "collation {collation} {bytes:02x?}"
            );
        }
    }

    #[test]
    fn a_database_dropped_with_a_captured_table_in_it_is_refused_in_the_spelling_the_server_folds()
    {
        let drop_db = |fold: bool, raw: &str| refusal(false, fold, raw.as_bytes());
        for raw in [
            "DROP DATABASE shop",
            "DROP SCHEMA shop",
            "DROP DATABASE IF EXISTS shop",
            "drop database `shop`",
            "DROP /**/ DATABASE /**/ shop",
        ] {
            for fold in [false, true] {
                assert_eq!(
                    drop_db(fold, raw),
                    Some(QueryRefusal::DropDatabase(Some("shop".to_string()))),
                    "{raw} fold={fold}"
                );
            }
        }
        for raw in [
            "DROP DATABASE SHOP",
            "DROP SCHEMA IF EXISTS `Shop`",
            "DROP DATABASE sh\u{130}p",
        ] {
            assert_eq!(drop_db(false, raw), None, "{raw}");
        }
        for raw in ["DROP DATABASE SHOP", "DROP SCHEMA IF EXISTS `Shop`"] {
            assert_eq!(
                drop_db(true, raw),
                Some(QueryRefusal::DropDatabase(Some("shop".to_string()))),
                "{raw}"
            );
        }
        for raw in [
            "DROP DATABASE other",
            "DROP DATABASE IF EXISTS shopx",
            "DROP DATABASE sho",
            "DROP TABLESPACE shop",
            "SELECT 'DROP DATABASE shop'",
            "DROP DATABASE \u{43a}\u{438}\u{43d}",
        ] {
            for fold in [false, true] {
                assert_eq!(drop_db(fold, raw), None, "{raw} fold={fold}");
            }
        }
        assert_eq!(
            drop_db(false, "DROP DATABASE `a"),
            Some(QueryRefusal::DropDatabase(None))
        );
    }

    #[test]
    fn a_database_drop_names_the_cause_the_harm_and_the_recovery() {
        let said = drop_database_refusal_message(Some("shop"));
        assert!(
            said.contains("database `shop`, which holds a captured table, was DROPped"),
            "{said}"
        );
        assert!(
            said.contains("every row the captured table held live in the destination"),
            "{said}"
        );
        assert!(
            said.contains(crate::source::cdc::checkpoint_identity::RECOVER),
            "{said}"
        );
        assert!(
            drop_database_refusal_message(None)
                .contains("a database this reader could not identify")
        );
    }

    #[test]
    fn a_partition_of_a_captured_table_that_loses_or_gains_rows_without_a_row_event_is_refused() {
        let part = |fold: bool, raw: &str| refusal(false, fold, raw.as_bytes());
        for raw in [
            "ALTER TABLE shop.kinds TRUNCATE PARTITION p0",
            "ALTER TABLE shop.kinds TRUNCATE PARTITION ALL",
            "ALTER TABLE shop.kinds DROP PARTITION p0, p1",
            "ALTER TABLE shop.kinds EXCHANGE PARTITION p0 WITH TABLE shop.swap",
            "ALTER TABLE shop.kinds EXCHANGE PARTITION p0 WITH TABLE shop.swap WITHOUT VALIDATION",
            "ALTER TABLE shop.swap EXCHANGE PARTITION p0 WITH TABLE shop.kinds",
            "alter table `shop`.`kinds` truncate partition p0",
            "ALTER TABLE shop.kinds ADD COLUMN c INT, TRUNCATE PARTITION p1",
            "ALTER TABLE shop.a EXCHANGE PARTITION p0 WITH TABLE shop.ship",
            "ALTER TABLE shop.kinds DISCARD TABLESPACE",
            "ALTER TABLE shop.kinds DISCARD PARTITION p0, p1 TABLESPACE",
            "alter table `shop`.`kinds` import tablespace",
            "ALTER TABLE shop.kinds IMPORT PARTITION ALL TABLESPACE",
        ] {
            let got = part(false, raw);
            assert!(
                matches!(got, Some(QueryRefusal::PartitionRows(_))),
                "{raw}: {got:?}"
            );
        }
        for raw in [
            "ALTER TABLE shop.a EXCHANGE PARTITION p0 WITH TABLE shop.b, ADD COLUMN c INT",
            "ALTER TABLE shop.kinds ORDER BY v, discard",
            "ALTER TABLE shop.kinds ORDER BY v, import DESC, discard",
        ] {
            assert_eq!(part(false, raw), None, "{raw}");
        }
        assert_eq!(
            part(true, "ALTER TABLE SHOP.KINDS TRUNCATE PARTITION p0"),
            Some(QueryRefusal::PartitionRows(at("kinds")))
        );
        assert_eq!(
            part(false, "ALTER TABLE SHOP.KINDS TRUNCATE PARTITION p0"),
            None
        );
        assert_eq!(
            part(true, "ALTER TABLE shop.\u{212a}inds DROP PARTITION p0"),
            Some(QueryRefusal::PartitionRows(at("kinds")))
        );
    }

    #[test]
    fn a_partition_statement_that_moves_no_rows_or_touches_no_captured_table_is_no_refusal() {
        for fold in [false, true] {
            for raw in [
                "ALTER TABLE shop.kinds REORGANIZE PARTITION p0, p1 INTO (PARTITION p01 VALUES LESS THAN (6))",
                "ALTER TABLE shop.kinds REBUILD PARTITION p0",
                "ALTER TABLE shop.kinds OPTIMIZE PARTITION p0",
                "ALTER TABLE shop.kinds ANALYZE PARTITION p0",
                "ALTER TABLE shop.kinds CHECK PARTITION p0",
                "ALTER TABLE shop.kinds ADD PARTITION (PARTITION p9 VALUES LESS THAN (99))",
                "ALTER TABLE shop.kinds DROP COLUMN note",
                "ALTER TABLE shop.kinds COMMENT = 'TRUNCATE PARTITION p0'",
                "ALTER TABLE shop.other TRUNCATE PARTITION p0",
                "ALTER TABLE shop.other DROP PARTITION p0",
                "ALTER TABLE shop.other EXCHANGE PARTITION p0 WITH TABLE shop.swap",
                "ALTER TABLE other.kinds TRUNCATE PARTITION p0",
                "SELECT 'ALTER TABLE shop.kinds TRUNCATE PARTITION p0'",
            ] {
                assert_eq!(
                    refusal(false, fold, raw.as_bytes()),
                    None,
                    "{raw} fold={fold}"
                );
            }
        }
    }

    #[test]
    fn the_client_collation_is_read_from_the_charset_status_variable() {
        let flags2 = [0u8, 1, 2, 3, 4];
        let charset = [4u8, 45, 0, 8, 0, 255, 0];
        assert_eq!(
            client_collation(&[flags2.as_slice(), &charset].concat()),
            Some(45)
        );
        assert_eq!(client_collation(&charset), Some(45));
        assert_eq!(client_collation(&flags2), None);
        assert_eq!(client_collation(&[]), None);
    }

    #[test]
    fn a_database_drop_with_text_after_the_name_is_unreadable_and_refused() {
        assert_eq!(
            refusal(false, false, b"DROP DATABASE other extra"),
            Some(QueryRefusal::DropDatabase(None))
        );
        assert_eq!(
            drop_database_target("DROP DATABASE shop extra", SqlMode::default()),
            Some(None)
        );
        assert_eq!(
            drop_database_target("DROP DATABASE shop", SqlMode::default()),
            Some(Some("shop".to_string()))
        );
        assert_eq!(
            drop_database_target("DROP DATABASE IF", SqlMode::default()),
            Some(Some("IF".to_string()))
        );
    }

    #[test]
    fn a_partition_refusal_without_a_schema_names_the_bare_table() {
        let said = partition_rows_refusal_message(Some(&(String::new(), "kinds".to_string())));
        assert!(
            said.contains("captured table `kinds` had a partition"),
            "{said}"
        );
    }

    #[test]
    fn a_partition_refusal_names_the_table_the_harm_and_the_recovery() {
        let said = partition_rows_refusal_message(at("kinds").as_ref());
        assert!(
            said.contains(
                "captured table `shop.kinds` had a partition truncated, dropped or exchanged"
            ),
            "{said}"
        );
        assert!(
            said.contains("every row it took out would stay live in the destination"),
            "{said}"
        );
        assert!(
            said.contains(crate::source::cdc::checkpoint_identity::RECOVER),
            "{said}"
        );
        assert!(
            partition_rows_refusal_message(None).contains("a table this reader could not identify")
        );
    }

    #[test]
    fn a_collation_nothing_is_known_of_tries_every_spelling() {
        let raw = [&b"TRUNCATE TABLE shop.k"[..], &[0xDD], b"nds"].concat();
        assert_eq!(
            refusal_in(251, true, &raw),
            Some(QueryRefusal::Truncate(at("kinds").unwrap()))
        );
        let none = QueryText {
            raw: &raw,
            db: b"x",
            collation: None,
        };
        assert_eq!(
            query_refusal(
                false,
                true,
                &none,
                SqlMode::default(),
                &["shop.kinds".to_string()],
                &[]
            ),
            Some(QueryRefusal::Truncate(at("kinds").unwrap()))
        );
    }

    #[test]
    fn under_the_policy_a_statement_naming_a_captured_table_is_refused_whatever_its_spelling() {
        let kelvin = "TRUNCATE TABLE shop.`\u{212a}inds`".as_bytes().to_vec();
        let gb18030_kelvin = [
            &b"TRUNCATE TABLE shop.`"[..],
            &[0x81, 0x36, 0xBF, 0x32],
            b"inds`",
        ]
        .concat();
        let gb18030_dotted_i = [
            &b"TRUNCATE TABLE shop.`sh"[..],
            &[0x81, 0x30, 0x90, 0x32],
            b"p`",
        ]
        .concat();
        let ujis_dotted_i = [&b"TRUNCATE TABLE shop.`sh"[..], &[0x8F, 0xAA, 0xC4], b"p`"].concat();
        for stmt in [
            kelvin,
            gb18030_kelvin,
            gb18030_dotted_i,
            ujis_dotted_i,
            b"TRUNCATE TABLE shop.KINDS".to_vec(),
            b"RENAME TABLE shop.KINDS TO shop.z".to_vec(),
            b"ALTER TABLE shop.KINDS RENAME COLUMN a TO b".to_vec(),
        ] {
            assert!(
                refusal(true, true, &stmt).is_some(),
                "{}",
                String::from_utf8_lossy(&stmt)
            );
            assert_eq!(
                refusal(true, false, &stmt).is_some(),
                stmt.is_ascii(),
                "{}",
                String::from_utf8_lossy(&stmt)
            );
        }
    }

    #[test]
    fn under_the_policy_the_reasons_come_in_order_and_a_statement_naming_no_captured_table_is_met_as_before()
     {
        let at = |t: &str| Some(("shop".to_string(), t.to_string()));
        assert_eq!(
            refusal(true, false, b"TRUNCATE TABLE shop.kinds"),
            Some(QueryRefusal::Truncate(at("kinds").unwrap()))
        );
        assert_eq!(
            refusal(true, false, b"ALTER TABLE shop.kinds RENAME COLUMN a TO b"),
            Some(QueryRefusal::ColumnRename(at("kinds").unwrap()))
        );
        assert_eq!(
            refusal(true, false, b"RENAME TABLE shop.kinds TO shop.z"),
            Some(QueryRefusal::TableRename(at("kinds")))
        );
        assert_eq!(
            refusal(true, false, b"DROP TABLE shop.kinds"),
            Some(QueryRefusal::Drop(at("kinds")))
        );
        assert_eq!(
            refusal(true, false, b"DELETE FROM shop.kinds"),
            Some(QueryRefusal::StatementWrite(at("kinds")))
        );
        assert_eq!(
            refusal(true, false, b"ALTER TABLE shop.kinds MODIFY a BIGINT"),
            Some(QueryRefusal::Mention("shop.kinds".to_string()))
        );
        assert_eq!(
            refusal(true, false, b"ALTER TABLE shop.kinds ADD INDEX i (a)"),
            None
        );
        for other in [
            &b"TRUNCATE TABLE shop.other"[..],
            b"DROP TABLE shop.other",
            b"DELETE FROM shop.other",
            b"RENAME TABLE shop.other TO shop.z",
            b"ALTER TABLE shop.other RENAME COLUMN a TO b",
            b"GRANT SELECT ON shop.other TO u",
        ] {
            assert_eq!(refusal(true, true, other), None, "{other:?}");
        }
    }

    #[test]
    fn a_statement_whose_target_cannot_be_read_is_refused_without_the_policy_and_met_under_it_when_no_captured_name_is_in_it()
     {
        for (stmt, refused) in [
            (&b"DROP TABLE `a"[..], QueryRefusal::Drop(None)),
            (b"DELETE FROM `a", QueryRefusal::StatementWrite(None)),
        ] {
            assert_eq!(refusal(true, false, stmt), None, "{stmt:?}");
            assert_eq!(refusal(true, true, stmt), None, "{stmt:?}");
            assert_eq!(refusal(false, false, stmt), Some(refused), "{stmt:?}");
        }
    }

    #[test]
    fn under_the_policy_a_statement_text_is_refused_only_when_it_names_a_captured_table() {
        assert!(lexer_may_refuse(false, false));
        assert!(lexer_may_refuse(false, true));
        assert!(lexer_may_refuse(true, true));
        assert!(!lexer_may_refuse(true, false));
    }

    #[test]
    fn a_mention_follows_the_fold_of_the_server() {
        let cfg = vec!["shop.kinds".to_string()];
        let kelvin = "TRUNCATE TABLE shop.`\u{212a}inds`";
        assert_eq!(
            statement_mentions(true, kelvin.as_bytes(), &cfg),
            Some("shop.kinds")
        );
        assert_eq!(statement_mentions(false, kelvin.as_bytes(), &cfg), None);
        assert_eq!(
            statement_mentions(false, b"TRUNCATE TABLE shop.KINDS", &cfg),
            Some("shop.kinds")
        );
        assert_eq!(
            mention_under_policy(true, true, kelvin.as_bytes(), &cfg),
            Some("shop.kinds")
        );
        assert_eq!(
            mention_under_policy(false, true, kelvin.as_bytes(), &cfg),
            None
        );
    }

    #[test]
    fn a_rename_between_tables_the_run_does_not_capture_is_no_refusal_by_any_reading() {
        let cfg = vec!["shop.orders".to_string()];
        let rename = b"RENAME TABLE shop.x\x81\x60y TO shop.z\x81\x60";
        assert_eq!(statement_mentions(true, rename, &cfg), None);
        assert_eq!(statement_mentions(false, rename, &cfg), None);
        assert!(!lexer_may_refuse(true, false));
    }

    #[test]
    fn the_mention_refusal_names_the_table_and_the_remedy() {
        let msg = statement_mention_refusal_message("shop.orders");
        assert!(msg.contains("`shop.orders`"), "{msg}");
        assert!(msg.contains("columns_from: grants"), "{msg}");
        assert!(
            msg.contains("Nothing past the statement was delivered"),
            "{msg}"
        );
        assert!(msg.contains("Re-baseline the stream"), "{msg}");
    }

    fn target(schema: &str, table: &str) -> Option<(String, String)> {
        Some((schema.to_string(), table.to_string()))
    }

    /// A DROP refusal names the table, says why skipping is wrong, and ends in the recovery steps.
    #[test]
    fn a_drop_refusal_names_the_table_the_harm_and_the_recovery() {
        let said = drop_refusal_message(target("shop", "orders").as_ref());
        assert!(
            said.starts_with("mysql cdc: captured table `shop.orders` was DROPped"),
            "{said}"
        );
        assert!(
            said.contains("leave every row it held live in the destination"),
            "{said}"
        );
        assert!(said.ends_with(RECOVER), "{said}");
        let bare = drop_refusal_message(target("", "orders").as_ref());
        assert!(
            bare.contains("captured table `orders` was DROPped"),
            "{bare}"
        );
        let unknown = drop_refusal_message(None);
        assert!(
            unknown.contains("a table this reader could not identify"),
            "{unknown}"
        );
        assert!(unknown.ends_with(RECOVER), "{unknown}");
    }

    /// A statement-logged change names the table, the setting to change, and the recovery steps.
    #[test]
    fn a_statement_logged_change_names_the_table_the_setting_and_the_recovery() {
        let said = statement_dml_refusal_message(target("shop", "orders").as_ref());
        assert!(
            said.starts_with(
                "mysql cdc: a change to `shop.orders` was written to the binlog as a SQL STATEMENT"
            ),
            "{said}"
        );
        assert!(
            said.contains("Set binlog_format=ROW for every writer"),
            "{said}"
        );
        assert!(
            said.contains("drop the change while the checkpoint moves past it"),
            "{said}"
        );
        assert!(said.ends_with(RECOVER), "{said}");
        let bare = statement_dml_refusal_message(target("", "orders").as_ref());
        assert!(bare.contains("a change to `orders` was written"), "{bare}");
        let unknown = statement_dml_refusal_message(None);
        assert!(
            unknown.contains("a table this reader could not identify"),
            "{unknown}"
        );
    }

    /// A TRUNCATE refusal names the table, says the destination would keep the rows, and ends in the recovery steps.
    #[test]
    fn a_truncate_refusal_names_the_table_the_harm_and_the_recovery() {
        let said = truncate_refusal_message("shop", "orders");
        assert!(
            said.starts_with("mysql cdc: `shop.orders` was TRUNCATEd"),
            "{said}"
        );
        assert!(said.contains("with no DELETE to retract it"), "{said}");
        assert!(said.ends_with(RECOVER), "{said}");
        let bare = truncate_refusal_message("", "orders");
        assert!(
            bare.starts_with("mysql cdc: `orders` was TRUNCATEd"),
            "{bare}"
        );
    }

    /// An XA PREPARE refusal names the table, says a re-run does not clear it, and gives both ways out.
    #[test]
    fn an_xa_prepare_refusal_names_the_table_that_a_rerun_will_not_help_and_the_ways_out() {
        let said = xa_prepare_refusal_message("shop", "orders");
        assert!(said.starts_with("mysql cdc: `shop.orders` was written inside an XA transaction that reached `XA PREPARE`"), "{said}");
        assert!(
            said.contains("the run stops with the checkpoint unmoved"),
            "{said}"
        );
        assert!(said.contains("This does NOT clear by re-running"), "{said}");
        assert!(
            said.contains(&format!("To move past it: {RECOVER} To avoid it")),
            "{said}"
        );
        assert!(
            said.contains("exported with `mode: full` meanwhile"),
            "{said}"
        );
        let bare = xa_prepare_refusal_message("", "orders");
        assert!(
            bare.starts_with("mysql cdc: `orders` was written inside an XA transaction"),
            "{bare}"
        );
    }
}
