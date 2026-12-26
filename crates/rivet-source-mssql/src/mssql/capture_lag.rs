//! The time between an ALTER COLUMN of a captured table and the capture job's own ALTER of the change table, in which the stored changes still have the old type.

use std::time::Duration;

use crate::mssql::instance_catalog::{instance_objects, literal};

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

/// The system type of a `rowversion` column, kept in the change table as the bytes it is.
const ROWVERSION: i32 = 189;

/// What a row of the answer describes: a column of the source table, one of the change table, or a captured column.
const SOURCE: &str = "s";
const CHANGES: &str = "c";
const CAPTURED: &str = "i";

/// The four reads behind [`Types::of`], each of one table and in its own statement.
pub(super) fn types_sql(capture_instance: &str) -> String {
    let types_of = |side: &str, object: &str| {
        format!(
            "SELECT '{side}', name, column_id, CAST(system_type_id AS int), \
                    CONCAT(system_type_id, ':', max_length, ':', precision, ':', scale) \
               FROM sys.columns WHERE object_id = {object};"
        )
    };
    format!(
        "{} {} {} \
         SELECT '{CAPTURED}', column_name, column_id, 0, '' FROM cdc.captured_columns \
          WHERE object_id = @changes ORDER BY column_ordinal;",
        instance_objects(&literal(capture_instance)),
        types_of(SOURCE, "@source"),
        types_of(CHANGES, "@changes"),
    )
}

/// One row of the answer of [`types_sql`].
#[derive(Debug, Clone)]
pub(super) struct Column {
    pub(super) side: String,
    pub(super) name: String,
    pub(super) id: i32,
    pub(super) system_type: i32,
    /// The type with its length, precision and scale.
    pub(super) spelled: String,
}

impl Types {
    /// The type of each captured column in the source table, found by its id, and in the change table, found by its name; a column one side does not show is left out.
    pub(super) fn of(rows: &[Column]) -> Self {
        let on = |side: &'static str| rows.iter().filter(move |c| c.side == side);
        let (mut behind, mut all) = (Vec::new(), Vec::new());
        for Column { name, id, .. } in on(CAPTURED) {
            let (Some(table), Some(stored)) = (
                on(SOURCE).find(|c| c.id == *id),
                on(CHANGES).find(|c| c.name == *name),
            ) else {
                continue;
            };
            all.push(format!("{name} {}", table.spelled));
            if table.system_type != ROWVERSION && table.spelled != stored.spelled {
                behind.push(name.clone());
            }
        }
        Self { behind, all }
    }

    /// Whether no captured column was shown.
    pub(super) fn is_empty(&self) -> bool {
        self.all.is_empty()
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
        let side = |side: &str, v: i32| {
            [("id", 1, 56), ("v", 2, v)].map(|(name, id, system_type)| Column {
                side: side.to_string(),
                name: name.to_string(),
                id,
                system_type,
                spelled: format!("{system_type}:4:10:0"),
            })
        };
        let types = |source: i32, stored: i32| {
            Types::of(
                &[
                    side(SOURCE, source),
                    side(CHANGES, stored),
                    side(CAPTURED, 0),
                ]
                .concat(),
            )
        };
        let (caught_up, behind) = (types(167, 167), types(167, 56));
        assert_eq!(caught_up.behind, Vec::<String>::new());
        assert_eq!(behind.behind, ["v"]);
        assert_eq!(behind.all, caught_up.all);
        assert_ne!(
            types(56, 56),
            caught_up,
            "a retype caught up between two polls is seen"
        );
        assert_eq!(
            types(ROWVERSION, 173).behind,
            Vec::<String>::new(),
            "a rowversion is stored as its bytes"
        );
        assert!(!behind.is_empty());
        for shown in [SOURCE, CHANGES] {
            let rows = [side(shown, 56), side(CAPTURED, 0)].concat();
            assert!(
                Types::of(&rows).is_empty(),
                "a side the login may not see says nothing"
            );
        }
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
