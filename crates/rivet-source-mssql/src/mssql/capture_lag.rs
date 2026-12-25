//! The time between an ALTER COLUMN of a captured table and the capture job's own ALTER of the change table, in which the stored changes still have the old type.

use std::time::Duration;

/// How long a run waits for the capture job, one question a step.
pub(super) const STEP: Duration = Duration::from_secs(1);
pub(super) const STEPS: u32 = 60;

/// The types of the captured columns in the table and in the change table, as one text to compare.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Types {
    /// The columns whose two types differ.
    pub(super) behind: Vec<String>,
    /// Every column with its type in the table.
    all: Vec<String>,
}

/// The query for the captured columns of an instance: name, type in the table, type in the change table. A rowversion is kept as the bytes it is.
pub(super) fn types_sql(capture_instance: &str) -> String {
    let spelled = |c: &str| {
        format!(
            "CONCAT({c}.system_type_id, ':', {c}.max_length, ':', {c}.precision, ':', {c}.scale)"
        )
    };
    format!(
        "SELECT cc.column_name, {table}, \
                CASE WHEN s.system_type_id = 189 THEN {table} ELSE {stored} END \
           FROM cdc.change_tables ct \
           JOIN cdc.captured_columns cc ON cc.object_id = ct.object_id \
           JOIN sys.columns s ON s.object_id = ct.source_object_id AND s.column_id = cc.column_id \
           JOIN sys.columns c ON c.object_id = ct.object_id AND c.name = cc.column_name \
          WHERE ct.capture_instance = '{ci}' ORDER BY cc.column_ordinal",
        table = spelled("s"),
        stored = spelled("c"),
        ci = capture_instance.replace('\'', "''"),
    )
}

impl Types {
    /// The answer of [`types_sql`]: each column's name, its type and its stored type.
    pub(super) fn of(rows: impl Iterator<Item = (String, String, String)>) -> Self {
        let (mut behind, mut all) = (Vec::new(), Vec::new());
        for (name, table, stored) in rows {
            all.push(format!("{name} {table}"));
            if table != stored {
                behind.push(name);
            }
        }
        Self { behind, all }
    }
}

/// The refusal of changes the capture job has not brought to the columns' types now.
pub(super) fn refusal(schema: &str, table: &str, behind: &[String]) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::SOURCE_CDC_PREREQUISITE,
        format!(
            "mssql cdc: column(s) [{}] of `{schema}.{table}` were altered to another type, and the \
             capture job has not brought the change table to it: the changes stored there still \
             have the old type. No change is lost. Start the capture job \
             (`EXEC sys.sp_cdc_start_job @job_type = N'capture'`; it needs SQL Server Agent) and \
             run again.",
            behind.join(", ")
        ),
    )
}

/// What the operator is told when the login may not read the captured columns.
pub(super) fn unread_warning(schema: &str, table: &str) -> String {
    format!(
        "mssql cdc: this login may not read cdc.captured_columns or the column types of \
         `{schema}.{table}`, so rivet cannot see that a column was altered and the capture job has \
         not caught up: a change read in that time would keep its old type, with no error. \
         `GRANT SELECT ON SCHEMA::cdc` and `GRANT VIEW DEFINITION ON [{schema}].[{table}]` to this \
         login turn the check on."
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_column_whose_two_types_differ_is_behind() {
        let row = |n: &str, a: &str, b: &str| (n.to_string(), a.to_string(), b.to_string());
        let caught_up = Types::of([row("id", "56", "56"), row("v", "167", "167")].into_iter());
        let behind = Types::of([row("id", "56", "56"), row("v", "167", "56")].into_iter());
        assert_eq!(caught_up.behind, Vec::<String>::new());
        assert_eq!(behind.behind, ["v"]);
        assert_eq!(behind.all, caught_up.all);
        let retyped = Types::of([row("id", "56", "56"), row("v", "56", "56")].into_iter());
        assert_ne!(
            retyped, caught_up,
            "a retype caught up between two polls is seen"
        );
    }

    #[test]
    fn a_stopped_capture_job_is_named_with_the_statement_that_starts_it() {
        let err = refusal("dbo", "t", &["v".to_string()]);
        crate::error::assert_coded(&err, "RIVET_SOURCE_CDC_PREREQUISITE", 1);
        let text = format!("{err:#}");
        for part in ["`dbo.t`", "[v]", "sp_cdc_start_job", "No change is lost"] {
            assert!(text.contains(part), "{part} missing from {text}");
        }
        assert!(unread_warning("dbo", "t").contains("GRANT SELECT ON SCHEMA::cdc"));
        assert!(types_sql("dbo_o'x").contains("'dbo_o''x'"));
    }
}
