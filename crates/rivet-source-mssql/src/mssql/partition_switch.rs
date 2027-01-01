//! `ALTER TABLE ... SWITCH` on a captured table: the server moves the rows with no change row and records the statement in `cdc.ddl_history`.

/// The server error number of a denied SELECT.
const PERMISSION_DENIED: u32 = 229;

/// Whether a server error says this login may not read the DDL history.
pub(super) fn is_denied(server_code: Option<u32>) -> bool {
    server_code == Some(PERMISSION_DENIED)
}

/// One DDL statement the capture job recorded for the captured table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct RecordedDdl {
    /// The bare lower-case hex of its LSN, always below the commit LSN of its own transaction.
    pub(super) lsn: String,
    pub(super) statement: String,
}

/// The query for the instance's recorded DDL past the resume LSN `from`, or since the instance's first change when there is none, oldest first.
pub(super) fn history_sql(capture_instance: &str, from: Option<&str>) -> String {
    let from = from.map_or_else(|| "ct.start_lsn".to_string(), |hex| format!("0x{hex}"));
    format!(
        "SELECT CONVERT(varchar(24), h.ddl_lsn, 1), h.ddl_command \
           FROM cdc.ddl_history h JOIN cdc.change_tables ct ON ct.object_id = h.object_id \
          WHERE ct.capture_instance = {ci} AND h.ddl_lsn > {from} \
            AND h.ddl_command COLLATE Latin1_General_CI_AS LIKE N'%switch%' \
          ORDER BY h.ddl_lsn",
        ci = crate::mssql::instance_catalog::literal(capture_instance),
    )
}

/// The first statement of `history` that moved rows in or out of the captured table.
pub(super) fn first_switch(mut history: impl Iterator<Item = RecordedDdl>) -> Option<RecordedDdl> {
    history
        .find(|ddl| is_switch(&ddl.statement))
        .filter(|_| seeded!("cdc-partition-data-change-not-refused", false, true))
}

/// The text after the whitespace and comments `sql` starts with; T-SQL block comments nest.
fn skip_blank(mut sql: &str) -> &str {
    loop {
        sql = sql.trim_start();
        if let Some(line) = sql.strip_prefix("--") {
            sql = line.split_once('\n').map_or("", |(_, rest)| rest);
        } else if let Some(mut rest) = sql.strip_prefix("/*") {
            let mut depth = 1u32;
            while depth > 0 {
                let Some(at) = rest.find(['/', '*']) else {
                    return "";
                };
                rest = rest.get(at..).unwrap_or_default();
                if let Some(inner) = rest.strip_prefix("/*") {
                    (rest, depth) = (inner, depth + 1);
                } else if let Some(outer) = rest.strip_prefix("*/") {
                    (rest, depth) = (outer, depth - 1);
                } else {
                    rest = rest.get(1..).unwrap_or_default();
                }
            }
            sql = rest;
        } else {
            return sql;
        }
    }
}

/// The text after the bare word `word`, in any case, when `sql` starts with it.
fn after_word<'a>(sql: &'a str, word: &str) -> Option<&'a str> {
    let sql = skip_blank(sql);
    let (head, rest) = sql.split_at_checked(word.len())?;
    (head.eq_ignore_ascii_case(word) && !rest.starts_with(is_name_char)).then_some(rest)
}

/// Whether `c` continues an unquoted identifier.
fn is_name_char(c: char) -> bool {
    c.is_alphanumeric() || matches!(c, '_' | '@' | '#' | '$')
}

/// The text after one identifier: bare, `[bracketed]` or `"quoted"`, a doubled closing mark inside a quoted one included.
fn after_identifier(sql: &str) -> &str {
    let sql = skip_blank(sql);
    let close = match sql.chars().next() {
        Some('[') => ']',
        Some('"') => '"',
        Some(_) | None => return sql.trim_start_matches(is_name_char),
    };
    let mut rest = sql.get(1..).unwrap_or_default();
    while let Some((_, after)) = rest.split_once(close) {
        match after.strip_prefix(close) {
            Some(more) => rest = more,
            None => return after,
        }
    }
    ""
}

/// Whether `statement` is an `ALTER TABLE <name> SWITCH`, whose rows change tables with no change row.
fn is_switch(statement: &str) -> bool {
    let Some(name) = after_word(statement, "alter").and_then(|rest| after_word(rest, "table"))
    else {
        return false;
    };
    let mut rest = after_identifier(name);
    while let Some(part) = skip_blank(rest).strip_prefix('.') {
        rest = after_identifier(part);
    }
    after_word(rest, "switch").is_some()
}

/// The refusal of a stream that reached `ddl`, a switch of the captured table.
pub(super) fn refusal(schema: &str, table: &str, ddl: &RecordedDdl) -> anyhow::Error {
    crate::source::cdc::checkpoint_identity::truncated(format!(
        "mssql cdc: rows of captured table `{schema}.{table}` were moved by ALTER TABLE ... SWITCH \
         (`{}`, at LSN 0x{} in cdc.ddl_history), and this reader cannot represent that as a change: \
         the server moves those rows with no row in the change table, so every row it took out \
         would stay live in the destination and every row it brought in would never be delivered. \
         On a partitioned table, \
         `@allow_partition_switch = 0` of sys.sp_cdc_enable_table makes the server refuse the \
         next one. {}",
        ddl.statement.trim(),
        ddl.lsn,
        crate::source::cdc::checkpoint_identity::RECOVER
    ))
}

/// What the operator is told when the login may not read the DDL history.
pub(super) fn unread_warning(schema: &str, table: &str) -> String {
    format!(
        "mssql cdc: this login may not read cdc.ddl_history, so rivet cannot see an ALTER TABLE ... \
         SWITCH on `{schema}.{table}`: rows moved by one would stay in the destination, or never \
         reach it, with no error. `GRANT SELECT ON SCHEMA::cdc` to this login turns the check on."
    )
}

#[cfg(test)]
mod tests {
    use crate::mssql::partition_switch::{
        RecordedDdl, first_switch, history_sql, is_denied, is_switch, refusal, unread_warning,
    };

    /// A switch is recognised in any case, spelling and direction; other DDL that holds the word is not one.
    #[test]
    fn a_switch_is_told_from_other_ddl_that_holds_the_word() {
        for sql in [
            "alter table dbo.t switch to dbo.o",
            "ALTER   TABLE [dbo].[t] /*x*/ SwItCh PARTITION 1 TO dbo.o",
            "/* a /* nested */ b */ ALTER TABLE t SWITCH PARTITION 2 TO o",
            "-- why\nALTER\nTABLE db..t\n-- and\nSWITCH TO o",
            "ALTER TABLE [a]]b] . \"s\"\"w\" SWITCH TO o",
            "ALTER TABLE [t]SWITCH TO o",
            "ALTER TABLE switch SWITCH TO o",
        ] {
            assert!(is_switch(sql), "{sql}");
        }
        for sql in [
            "ALTER TABLE t ADD switch int",
            "ALTER TABLE t ADD [switch] int",
            "ALTER TABLE switch ADD a int",
            "ALTER TABLE [a switch to] DROP COLUMN b",
            "ALTER TABLE t switched",
            "ALTER TABLE t /* SWITCH TO o */ ADD a int",
            "ALTER INDEX i ON t SWITCH",
            "CREATE TABLE switch(a int)",
            "ALTER TABLE t /* open",
            "ALTER TABLE [t",
            "",
        ] {
            assert!(!is_switch(sql), "{sql}");
        }
    }

    /// The history is asked past the resume LSN, or from the instance's first change, with the name escaped.
    #[test]
    fn the_history_is_asked_past_the_resume_position() {
        let resumed = history_sql("dbo_o'k", Some("00ff"));
        assert!(resumed.contains("h.ddl_lsn > 0x00ff"), "{resumed}");
        assert!(resumed.contains("'dbo_o''k'"), "{resumed}");
        let fresh = history_sql("dbo_t", None);
        assert!(fresh.contains("h.ddl_lsn > ct.start_lsn"), "{fresh}");
    }

    /// The first switch wins over later ones, and DDL that moves no row is passed over.
    #[test]
    fn the_first_switch_of_the_history_is_the_stop() {
        let ddl = |lsn: &str, statement: &str| RecordedDdl {
            lsn: lsn.into(),
            statement: statement.into(),
        };
        let stop = ddl("02", "ALTER TABLE t SWITCH TO o");
        let history = vec![
            ddl("01", "ALTER TABLE t ADD switch int"),
            stop.clone(),
            ddl("03", "ALTER TABLE t SWITCH TO p"),
        ];
        assert_eq!(first_switch(history.into_iter()), Some(stop.clone()));
        assert_eq!(first_switch(std::iter::empty()), None);
        let err = refusal("dbo", "t", &stop);
        crate::error::assert_coded(&err, "RIVET_SOURCE_CDC_TRUNCATED", 5);
        let text = format!("{err:#}");
        for part in ["`dbo.t`", "SWITCH TO o", "0x02", "Re-baseline"] {
            assert!(text.contains(part), "{part} missing from {text}");
        }
    }

    /// Only a denied read is told from every other failure, and the warning names the grant.
    #[test]
    fn only_a_denied_read_turns_the_check_off() {
        assert!(is_denied(Some(229)));
        assert!(!is_denied(Some(208)) && !is_denied(None));
        assert!(unread_warning("dbo", "t").contains("GRANT SELECT ON SCHEMA::cdc"));
    }
}
