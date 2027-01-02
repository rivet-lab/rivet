//! The computed columns of a captured table: the change table holds NULL for them, so a poll has the server compute them from the stored columns of the same change.

use crate::mssql::instance_catalog::{all_changes, literal};
use crate::sql::dialect::SqlEngine;
use crate::sql::quote_ident;

/// Where the value of a captured column comes from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Origin {
    /// The change table holds it.
    Stored,
    /// The server computes it by this formula of the table.
    Computed(String),
    /// It is computed by a formula the login may not see.
    Hidden,
}

/// The captured columns in capture order, each with where its value comes from.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct Captured(Vec<(String, Origin)>);

impl Captured {
    /// The columns of `named` in their order.
    pub(super) fn of(named: impl IntoIterator<Item = (String, Origin)>) -> Self {
        Self(named.into_iter().collect())
    }

    /// The names of the columns whose origin `is` says.
    fn names(&self, is: impl Fn(&Origin) -> bool) -> Vec<&str> {
        self.0
            .iter()
            .filter(|(_, origin)| is(origin))
            .map(|(name, _)| name.as_str())
            .collect()
    }

    /// The columns the server computes.
    pub(super) fn computed(&self) -> Vec<&str> {
        self.names(|origin| matches!(origin, Origin::Computed(_)))
    }

    /// The columns whose formula the login may not see.
    pub(super) fn hidden(&self) -> Vec<&str> {
        self.names(|origin| *origin == Origin::Hidden)
    }

    /// What the value of `column` is in a change: the column itself, or the formula the server computes it by.
    pub(super) fn value_of(&self, column: &str) -> String {
        match self.0.iter().find(|(name, _)| name == column) {
            Some((_, Origin::Computed(formula))) => formula.clone(),
            Some((_, Origin::Stored | Origin::Hidden)) | None => {
                quote_ident(SqlEngine::Mssql, column)
            }
        }
    }

    /// What a poll selects: every column of the change function, or each by name when the server computes one.
    pub(super) fn select_list(&self) -> String {
        if self.computed().is_empty()
            || seeded!("mssql-computed-column-read-as-stored", true, false)
        {
            return "*".to_string();
        }
        let columns = self.0.iter().map(|(name, origin)| {
            let name = quote_ident(SqlEngine::Mssql, name);
            match origin {
                Origin::Computed(formula) => format!("{formula} AS {name}"),
                Origin::Stored | Origin::Hidden => name,
            }
        });
        ["__$start_lsn", "__$seqval", "__$operation"]
            .into_iter()
            .map(str::to_string)
            .chain(columns)
            .collect::<Vec<_>>()
            .join(", ")
    }
}

/// The statement that has the server run `columns` on the change function of an instance without reading a change.
pub(super) fn rehearsal_sql(capture_instance: &str, columns: &str) -> String {
    format!(
        "DECLARE @at binary(10) = sys.fn_cdc_get_min_lsn({}); \
         IF @at > 0x0 AND @at <= sys.fn_cdc_get_max_lsn() \
            SELECT TOP (0) {columns} \
              FROM {}(@at, @at, N'all');",
        literal(capture_instance),
        all_changes(capture_instance),
    )
}

/// The query for the computed columns of `schema.table`, for a login that may not read the captured ones.
pub(super) fn of_table_sql(schema: &str, table: &str) -> String {
    let quoted = |name| quote_ident(SqlEngine::Mssql, name);
    format!(
        "SELECT name FROM sys.computed_columns WHERE object_id = OBJECT_ID({}) ORDER BY column_id",
        literal(&format!("{}.{}", quoted(schema), quoted(table)))
    )
}

/// The refusal of computed columns `names` rivet cannot ask the server for, since `why`, with what to do about it.
fn refusal(schema: &str, table: &str, names: &[&str], why: &str) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::SOURCE_CDC_PREREQUISITE,
        format!(
            "mssql cdc: `{schema}.{table}` has computed column(s) [{}]. SQL Server writes NULL for \
             them into the change table, so rivet has the server compute them from the stored \
             columns, and it cannot: {why} No change is lost: the checkpoint did not move.",
            names.join(", ")
        ),
    )
}

/// The refusal of a login that may not see the formulas of `names`.
pub(super) fn hidden_refusal(schema: &str, table: &str, names: &[&str]) -> anyhow::Error {
    let quoted = |name| quote_ident(SqlEngine::Mssql, name);
    let why = format!(
        "this login may not see their formulas. Run `GRANT VIEW DEFINITION ON {}.{} TO \
         <this login's user>` (and `GRANT SELECT ON SCHEMA::cdc` if it lacks that), then run again.",
        quoted(schema),
        quoted(table)
    );
    refusal(schema, table, names, &why)
}

/// The refusal of formulas the server would not run, with the server's own words.
pub(super) fn formula_refusal(
    schema: &str,
    table: &str,
    names: &[&str],
    server: &str,
) -> anyhow::Error {
    let why = format!(
        "the server answered `{server}`. A column it does not know is one the capture instance \
         leaves out: capture every column a formula reads. A denied function needs `GRANT \
         EXECUTE` on it. A value it cannot compute (a division by zero) is in a stored change: \
         re-baseline the stream past it."
    );
    refusal(schema, table, names, &why)
}

#[cfg(test)]
mod tests {
    use crate::mssql::computed_columns::{
        Captured, Origin, formula_refusal, hidden_refusal, of_table_sql, rehearsal_sql,
    };

    /// The captured columns `id`, and `a]b` with `origin`.
    fn captured(origin: Origin) -> Captured {
        Captured::of([("id".into(), Origin::Stored), ("a]b".into(), origin)])
    }

    #[test]
    fn only_a_table_with_a_computed_column_is_polled_by_name() {
        let stored = captured(Origin::Stored);
        assert_eq!(stored.select_list(), "*");
        assert!(stored.computed().is_empty() && stored.hidden().is_empty());

        let computed = captured(Origin::Computed("([id]*(2))".into()));
        let list = "__$start_lsn, __$seqval, __$operation, [id], ([id]*(2)) AS [a]]b]";
        assert_eq!(computed.select_list(), list);
        assert_eq!(computed.computed(), ["a]b"]);
        assert!(computed.hidden().is_empty());
        let rehearsal = rehearsal_sql("dbo_t", list);
        assert!(
            rehearsal.contains(&format!("SELECT TOP (0) {list}"))
                && rehearsal.contains("cdc.[fn_cdc_get_all_changes_dbo_t](@at, @at"),
            "{rehearsal}"
        );

        assert_eq!(captured(Origin::Hidden).hidden(), ["a]b"]);
    }

    #[test]
    fn a_computed_column_rivet_cannot_ask_for_is_refused_by_code_with_the_way_out() {
        let hidden = hidden_refusal("dbo", "t]x", &["a", "b"]);
        let formula = formula_refusal("dbo", "t]x", &["a", "b"], "Invalid column name 'q'.");
        for (err, says) in [
            (hidden, "GRANT VIEW DEFINITION ON [dbo].[t]]x]"),
            (formula, "Invalid column name 'q'."),
        ] {
            crate::error::assert_coded(&err, "RIVET_SOURCE_CDC_PREREQUISITE", 1);
            let text = format!("{err:#}");
            assert!(text.contains("[a, b]") && text.contains(says), "{text}");
        }
        assert!(of_table_sql("d'o", "t").contains("OBJECT_ID(N'[d''o].[t]')"));
    }
}
