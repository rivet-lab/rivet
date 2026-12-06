//! `columns_from: grants`: the catalog record of a captured table that a statement naming it is compared with.

use std::collections::HashMap;

use mysql::prelude::Queryable as _;
use serde::{Deserialize, Serialize};
use serde_json::Value as Json;

use crate::error::Result;
use crate::source::cdc::{Position, ReadableColumns};

/// The checkpoint key the record is written under, keyed by configured name.
pub(crate) const KEY: &str = "tables";

/// One readable column as the catalog describes it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Column {
    pub(crate) name: String,
    pub(crate) ordinal: u64,
    pub(crate) column_type: String,
    pub(crate) expression: String,
    pub(crate) instant: bool,
}

/// A captured table's InnoDB table id, its count of instant column changes and its readable columns.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct TablePrint {
    pub(crate) table_id: u64,
    pub(crate) row_versions: u64,
    pub(crate) columns: Vec<Column>,
}

impl TablePrint {
    /// The print with only the columns named in `readable`, matched as MySQL matches column names.
    pub(crate) fn within(&self, readable: &[String]) -> TablePrint {
        TablePrint {
            table_id: self.table_id,
            row_versions: self.row_versions,
            columns: self
                .columns
                .iter()
                .filter(|c| readable.iter().any(|r| r.eq_ignore_ascii_case(&c.name)))
                .cloned()
                .collect(),
        }
    }
}

/// Why `now` is not the table `before` records, or `None` when the table and its columns are unchanged.
pub(crate) fn moved(before: &TablePrint, now: &TablePrint) -> Option<String> {
    if before.table_id != now.table_id {
        return Some(format!(
            "the table was rebuilt or replaced (its InnoDB table id was {} and is {} now)",
            before.table_id, now.table_id
        ));
    }
    for was in &before.columns {
        let Some(is) = now.columns.iter().find(|c| c.name == was.name) else {
            return Some(format!("column `{}` is gone", was.name));
        };
        if is.ordinal != was.ordinal {
            return Some(format!(
                "column `{}` moved from position {} to {}",
                was.name, was.ordinal, is.ordinal
            ));
        }
        if is.column_type != was.column_type {
            return Some(format!(
                "column `{}` changed type from {} to {}",
                was.name, was.column_type, is.column_type
            ));
        }
        if is.expression != was.expression {
            return Some(format!(
                "generated column `{}` changed its expression from `{}` to `{}`",
                was.name, was.expression, is.expression
            ));
        }
        if is.instant != was.instant {
            return Some(format!(
                "column `{}` was dropped and added again in place (InnoDB's mark of a column added \
                 instantly changed on it)",
                was.name
            ));
        }
    }
    if let Some(was) = instant_column_under_new_versions(before, now) {
        return Some(format!(
            "the table took an instant column change (INNODB_TABLES.TOTAL_ROW_VERSIONS was {} \
             and is {} now) and column `{}` was itself added instantly, so a drop and re-add of \
             it cannot be told from the catalog",
            before.row_versions, now.row_versions, was.name
        ));
    }
    now.columns
        .iter()
        .find(|c| before.columns.iter().all(|b| b.name != c.name))
        .map(|c| {
            format!(
                "column `{}` is readable now and is not in the record the stream was anchored with",
                c.name
            )
        })
}

/// The recorded column added instantly, when the table took an instant column change since the record: such a column dropped and re-added in place looks unchanged.
pub(crate) fn instant_column_under_new_versions<'a>(
    before: &'a TablePrint,
    now: &TablePrint,
) -> Option<&'a Column> {
    if before.row_versions == now.row_versions {
        return None;
    }
    before.columns.iter().find(|c| c.instant)
}

/// The table id of the one `INNODB_TABLES` row named `db/table`; a partitioned table has only rows of its partitions.
pub(crate) fn identity(rows: &[(String, u64)], db: &str, table: &str, fold: bool) -> Option<u64> {
    let want = format!("{db}/{table}");
    let ours: Vec<u64> = rows
        .iter()
        .filter(|(name, _)| name == &want || (fold && name.eq_ignore_ascii_case(&want)))
        .map(|(_, id)| *id)
        .collect();
    let [one] = ours.as_slice() else {
        return None;
    };
    Some(*one)
}

/// The print of `db.table` over `readable`, `None` when its table id cannot be read (no PROCESS, a partitioned table, or a server before 8.0.29).
pub(crate) fn read(
    conn: &mut mysql::Conn,
    db: &str,
    table: &str,
    fold: bool,
    readable: &[String],
) -> Result<Option<TablePrint>> {
    let rows: Vec<(String, u64, u64)> = conn
        .exec(
            "SELECT NAME, TABLE_ID, TOTAL_ROW_VERSIONS FROM information_schema.INNODB_TABLES \
             WHERE NAME = ?",
            (format!("{db}/{table}"),),
        )
        .unwrap_or_default();
    let ids: Vec<(String, u64)> = rows.iter().map(|(n, id, _)| (n.clone(), *id)).collect();
    let Some(table_id) = identity(&ids, db, table, fold) else {
        return Ok(None);
    };
    let row_versions = rows
        .iter()
        .find(|(_, id, _)| *id == table_id)
        .map_or(0, |(_, _, v)| *v);
    let Ok(marks) = conn.exec::<(String, u64), _, _>(
        "SELECT NAME, HAS_DEFAULT FROM information_schema.INNODB_COLUMNS WHERE TABLE_ID = ?",
        (table_id,),
    ) else {
        return Ok(None);
    };
    let columns = conn.exec_map(
        "SELECT COLUMN_NAME, ORDINAL_POSITION, COLUMN_TYPE, COALESCE(GENERATION_EXPRESSION, '') \
         FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? \
         ORDER BY ORDINAL_POSITION",
        (db, table),
        |(name, ordinal, column_type, expression): (String, u64, String, String)| Column {
            instant: added_instantly(&marks, &name),
            name,
            ordinal,
            column_type,
            expression,
        },
    )?;
    Ok(Some(
        TablePrint {
            table_id,
            row_versions,
            columns,
        }
        .within(readable),
    ))
}

/// Whether `INNODB_COLUMNS` marks the column `name` as added instantly (`HAS_DEFAULT`).
pub(crate) fn added_instantly(marks: &[(String, u64)], name: &str) -> bool {
    marks
        .iter()
        .any(|(n, has_default)| n.eq_ignore_ascii_case(name) && *has_default != 0)
}

/// The first captured table a deferred statement named whose catalog no longer matches the record, and why.
pub(crate) fn catalog_moved(
    record: &HashMap<String, TablePrint>,
    now: &[(String, Option<TablePrint>)],
    readable: &HashMap<String, ReadableColumns>,
) -> Option<(String, String)> {
    now.iter().find_map(|(table, print)| {
        let columns = readable
            .get(table)
            .map_or(&[][..], |r| r.columns.as_slice());
        let why = match (record.get(table), print) {
            (Some(before), Some(now)) => moved(&before.within(columns), now),
            (Some(_), None) => Some(
                "its InnoDB table id cannot be read now (PROCESS was taken away, or the table \
                 was partitioned)"
                    .to_string(),
            ),
            (None, _) => Some("the stream holds no record of it".to_string()),
        };
        why.map(|why| (table.clone(), why))
    })
}

/// The record a checkpoint carries, keyed by configured name; empty for a checkpoint written without one.
pub(crate) fn recorded(checkpoint: &Json) -> HashMap<String, TablePrint> {
    checkpoint
        .get(KEY)
        .and_then(|v| serde_json::from_value(v.clone()).ok())
        .unwrap_or_default()
}

/// The record a resumed stream compares with (the checkpoint's, for the tables read at open), and the tables read at open it has none of.
pub(crate) fn resumed(
    saved: HashMap<String, TablePrint>,
    opened: HashMap<String, TablePrint>,
) -> (HashMap<String, TablePrint>, HashMap<String, TablePrint>) {
    let record: HashMap<_, _> = saved
        .into_iter()
        .filter(|(t, _)| opened.contains_key(t))
        .collect();
    let fresh = opened
        .into_iter()
        .filter(|(t, _)| !record.contains_key(t))
        .collect();
    (record, fresh)
}

/// Whether the binlog coordinate `file:pos` is at or past `from`; a name without an ordinal is not.
pub(crate) fn at_or_past(file: &str, pos: u64, from: &(String, u64)) -> bool {
    let ordinal = crate::source::cdc::order::binlog_ordinal;
    match (ordinal(file), ordinal(&from.0)) {
        (Some(at), Some(since)) => at > since || (at == since && pos >= from.1),
        _ => false,
    }
}

/// Whether the stream has read every event before the coordinate read after the record: it had, or its last event ended there with no re-read waiting.
pub(crate) fn read_through(
    already: bool,
    last_ended_past: bool,
    no_grants_pending: bool,
    no_mention_pending: bool,
) -> bool {
    already || (last_ended_past && no_grants_pending && no_mention_pending)
}

/// The record a position is saved with: the stream's, plus the tables read at open once the stream has read through the coordinate read after them or the position is at or past it.
pub(crate) fn saved_with(
    record: &HashMap<String, TablePrint>,
    fresh: &HashMap<String, TablePrint>,
    from: Option<&(String, u64)>,
    read: bool,
    position: &Json,
) -> HashMap<String, TablePrint> {
    let file = position.get("file").and_then(Json::as_str).unwrap_or("");
    let pos = position.get("pos").and_then(Json::as_u64).unwrap_or(0);
    let reached = read || from.is_some_and(|from| at_or_past(file, pos, from));
    let mut out = record.clone();
    for (table, print) in fresh.iter().filter(|_| reached) {
        out.entry(table.clone()).or_insert_with(|| print.clone());
    }
    out
}

/// `position` with `record` under [`KEY`]; unchanged when the record is empty.
pub(crate) fn stamp(position: &Position, record: &HashMap<String, TablePrint>) -> Position {
    let mut v = position.json().clone();
    if let (Some(o), Ok(map)) = (v.as_object_mut(), serde_json::to_value(record)) {
        o.remove(KEY);
        if !record.is_empty() {
            o.insert(KEY.into(), map);
        }
    }
    Position::new(v)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn col(name: &str, ordinal: u64, column_type: &str, expression: &str) -> Column {
        Column {
            name: name.into(),
            ordinal,
            column_type: column_type.into(),
            expression: expression.into(),
            instant: false,
        }
    }

    fn print(table_id: u64, columns: Vec<Column>) -> TablePrint {
        TablePrint {
            table_id,
            row_versions: 0,
            columns,
        }
    }

    fn kinds() -> TablePrint {
        print(
            7,
            vec![
                col("id", 1, "int", ""),
                col("name", 2, "varchar(20)", ""),
                col("twice", 4, "int", "(`id` * 2)"),
            ],
        )
    }

    #[test]
    fn a_table_with_the_same_id_and_columns_has_not_moved() {
        assert_eq!(moved(&kinds(), &kinds()), None);
    }

    #[test]
    fn a_new_table_id_a_gone_column_a_new_position_type_or_expression_has_moved() {
        let changed = |f: fn(&mut TablePrint)| {
            let mut now = kinds();
            f(&mut now);
            moved(&kinds(), &now)
        };
        assert_eq!(
            changed(|p| p.table_id = 8).as_deref(),
            Some("the table was rebuilt or replaced (its InnoDB table id was 7 and is 8 now)")
        );
        assert_eq!(
            changed(|p| {
                p.columns.remove(1);
            })
            .as_deref(),
            Some("column `name` is gone")
        );
        assert_eq!(
            changed(|p| p.columns[1].ordinal = 3).as_deref(),
            Some("column `name` moved from position 2 to 3")
        );
        assert_eq!(
            changed(|p| p.columns[1].column_type = "varchar(30)".into()).as_deref(),
            Some("column `name` changed type from varchar(20) to varchar(30)")
        );
        assert_eq!(
            changed(|p| p.columns[2].expression = "(`id` * 3)".into()).as_deref(),
            Some(
                "generated column `twice` changed its expression from `(`id` * 2)` to `(`id` * 3)`"
            )
        );
        assert_eq!(
            changed(|p| p.columns[1].name = "Name".into()).as_deref(),
            Some("column `name` is gone")
        );
        assert_eq!(
            changed(|p| p.columns.push(col("nick", 5, "int", ""))).as_deref(),
            Some(
                "column `nick` is readable now and is not in the record the stream was anchored with"
            )
        );
    }

    #[test]
    fn a_column_dropped_and_added_again_in_place_has_moved() {
        let mut now = kinds();
        now.row_versions = 1;
        now.columns[1].instant = true;
        assert_eq!(
            moved(&kinds(), &now).as_deref(),
            Some(
                "column `name` was dropped and added again in place (InnoDB's mark of a column \
                 added instantly changed on it)"
            )
        );
        now.row_versions = 2;
        assert!(moved(&kinds(), &now).is_some(), "two statements");
    }

    #[test]
    fn a_new_instant_change_moves_a_table_whose_record_holds_a_column_added_instantly() {
        let mut before = kinds();
        before.row_versions = 3;
        before.columns[1].instant = true;
        let mut now = before.clone();
        assert_eq!(moved(&before, &now), None);
        now.row_versions = 4;
        assert_eq!(
            moved(&before, &now).as_deref(),
            Some(
                "the table took an instant column change (INNODB_TABLES.TOTAL_ROW_VERSIONS was 3 \
                 and is 4 now) and column `name` was itself added instantly, so a drop and re-add \
                 of it cannot be told from the catalog"
            )
        );
        assert_eq!(
            instant_column_under_new_versions(&before, &now).map(|c| c.name.as_str()),
            Some("name")
        );
        assert_eq!(instant_column_under_new_versions(&before, &before), None);
    }

    #[test]
    fn an_instant_add_reads_on_when_no_recorded_column_was_added_instantly() {
        let mut now = kinds();
        now.row_versions = 1;
        assert_eq!(moved(&kinds(), &now), None);
        assert_eq!(instant_column_under_new_versions(&kinds(), &now), None);
    }

    #[test]
    fn a_column_is_marked_added_instantly_by_its_innodb_default_in_any_case() {
        let marks = vec![("id".to_string(), 0u64), ("Name".to_string(), 1u64)];
        assert!(added_instantly(&marks, "name"));
        assert!(!added_instantly(&marks, "id"));
        assert!(!added_instantly(&marks, "nick"));
    }

    #[test]
    fn a_print_keeps_only_the_readable_columns_in_any_case() {
        let only = kinds().within(&["ID".to_string(), "twice".to_string()]);
        assert_eq!(
            only.columns
                .iter()
                .map(|c| c.name.as_str())
                .collect::<Vec<_>>(),
            ["id", "twice"]
        );
        assert_eq!((only.table_id, only.row_versions), (7, 0));
    }

    #[test]
    fn the_table_id_is_the_one_row_named_as_the_table_and_never_a_partition() {
        let rows = |names: &[(&str, u64)]| -> Vec<(String, u64)> {
            names.iter().map(|(n, i)| (n.to_string(), *i)).collect()
        };
        assert_eq!(
            identity(&rows(&[("shop/kinds", 3)]), "shop", "kinds", false),
            Some(3)
        );
        assert_eq!(
            identity(
                &rows(&[("shop/Kinds", 3), ("shop/kinds", 4)]),
                "shop",
                "kinds",
                false
            ),
            Some(4)
        );
        assert_eq!(
            identity(&rows(&[("shop/kinds", 3)]), "shop", "Kinds", false),
            None
        );
        assert_eq!(
            identity(&rows(&[("shop/kinds", 3)]), "Shop", "Kinds", true),
            Some(3)
        );
        assert_eq!(
            identity(
                &rows(&[("shop/kinds#p#p0", 3), ("shop/kinds#p#p1", 4)]),
                "shop",
                "kinds",
                false
            ),
            None
        );
        assert_eq!(identity(&[], "shop", "kinds", true), None);
        assert_eq!(
            identity(
                &rows(&[("shop/kinds", 3), ("shop/KINDS", 4)]),
                "shop",
                "kinds",
                true
            ),
            None
        );
    }

    fn readable(table: &str, columns: &[&str]) -> HashMap<String, ReadableColumns> {
        HashMap::from([(
            table.to_string(),
            ReadableColumns {
                columns: columns.iter().map(|c| c.to_string()).collect(),
                select: String::new(),
            },
        )])
    }

    #[test]
    fn every_table_a_statement_named_is_compared_and_the_first_that_moved_is_named() {
        let record = HashMap::from([("a".to_string(), kinds()), ("b".to_string(), kinds())]);
        let all = ["id", "name", "twice"];
        let mut readable_ab = readable("a", &all);
        readable_ab.extend(readable("b", &all));
        let mut rebuilt = kinds();
        rebuilt.table_id = 9;
        assert_eq!(
            catalog_moved(
                &record,
                &[
                    ("a".to_string(), Some(kinds())),
                    ("b".to_string(), Some(rebuilt))
                ],
                &readable_ab
            )
            .map(|(t, _)| t),
            Some("b".to_string())
        );
        assert_eq!(
            catalog_moved(
                &record,
                &[
                    ("a".to_string(), Some(kinds())),
                    ("b".to_string(), Some(kinds()))
                ],
                &readable_ab
            ),
            None
        );
        assert_eq!(
            catalog_moved(&record, &[("a".to_string(), None)], &readable_ab),
            Some((
                "a".to_string(),
                "its InnoDB table id cannot be read now (PROCESS was taken away, or the table \
                 was partitioned)"
                    .to_string()
            ))
        );
        assert_eq!(
            catalog_moved(&record, &[("c".to_string(), Some(kinds()))], &readable_ab),
            Some((
                "c".to_string(),
                "the stream holds no record of it".to_string()
            ))
        );
    }

    #[test]
    fn a_column_no_longer_readable_is_left_out_of_the_record_it_is_compared_with() {
        let record = HashMap::from([("a".to_string(), kinds())]);
        let readable_now = readable("a", &["id", "twice"]);
        let now = kinds().within(&["id".to_string(), "twice".to_string()]);
        assert_eq!(
            catalog_moved(&record, &[("a".to_string(), Some(now))], &readable_now),
            None
        );
        assert!(
            catalog_moved(&record, &[("a".to_string(), Some(kinds()))], &readable_now).is_some()
        );
    }

    #[test]
    fn the_record_round_trips_through_a_checkpoint_and_an_empty_one_writes_no_key() {
        let at = Position::new(serde_json::json!({"file": "binlog.000002", "pos": 4}));
        let record = HashMap::from([("rivet.kinds".to_string(), kinds())]);
        let stamped = stamp(&at, &record);
        assert_eq!(recorded(stamped.json()), record);
        assert_eq!(stamp(&at, &HashMap::new()).json(), at.json());
        assert_eq!(stamp(&stamped, &HashMap::new()).json(), at.json());
        assert_eq!(recorded(at.json()), HashMap::new());
        assert_eq!(
            recorded(&serde_json::json!({"tables": "not a record"})),
            HashMap::new()
        );
    }

    #[test]
    fn a_resumed_stream_compares_with_the_checkpoint_record_of_the_tables_it_opened() {
        let saved = HashMap::from([("a".to_string(), kinds()), ("gone".to_string(), kinds())]);
        let mut a_now = kinds();
        a_now.table_id = 99;
        let opened = HashMap::from([("a".to_string(), a_now), ("b".to_string(), kinds())]);
        let (record, fresh) = resumed(saved, opened);
        assert_eq!(record, HashMap::from([("a".to_string(), kinds())]));
        assert_eq!(fresh, HashMap::from([("b".to_string(), kinds())]));
    }

    #[test]
    fn a_coordinate_is_at_or_past_another_by_file_ordinal_then_position() {
        let from = ("binlog.000042".to_string(), 1000u64);
        assert!(at_or_past("binlog.000042", 1000, &from));
        assert!(at_or_past("binlog.000042", 1001, &from));
        assert!(!at_or_past("binlog.000042", 999, &from));
        assert!(at_or_past("binlog.000043", 4, &from));
        assert!(!at_or_past("binlog.000041", u64::MAX, &from));
        assert!(!at_or_past("garbage", u64::MAX, &from));
        assert!(!at_or_past("binlog.000043", 4, &("garbage".to_string(), 0)));
    }

    #[test]
    fn the_tables_read_at_open_are_saved_only_at_or_past_the_coordinate_read_after_them() {
        let record = HashMap::from([("a".to_string(), kinds())]);
        let fresh = HashMap::from([("b".to_string(), kinds())]);
        let from = ("binlog.000042".to_string(), 1000u64);
        let at = |pos: u64| serde_json::json!({"file": "binlog.000042", "pos": pos});
        let saved = |pos, from, read| {
            let mut keys: Vec<String> = saved_with(&record, &fresh, from, read, &at(pos))
                .into_keys()
                .collect();
            keys.sort();
            keys
        };
        assert_eq!(saved(999, Some(&from), false), ["a"]);
        assert_eq!(saved(999, Some(&from), true), ["a", "b"]);
        assert_eq!(saved(1000, Some(&from), false), ["a", "b"]);
        assert_eq!(saved(5000, None, false), ["a"]);
        let mut fresh_a = kinds();
        fresh_a.table_id = 1;
        let kept = saved_with(
            &record,
            &HashMap::from([("a".to_string(), fresh_a)]),
            Some(&from),
            true,
            &at(5000),
        );
        assert_eq!(kept, record, "the checkpoint's record is never replaced");
    }

    #[test]
    fn a_stream_reads_through_once_its_last_event_ends_past_with_nothing_waiting() {
        assert!(read_through(true, false, false, false));
        assert!(read_through(false, true, true, true));
        assert!(!read_through(false, false, true, true));
        assert!(!read_through(false, true, false, true));
        assert!(!read_through(false, true, true, false));
    }
}
