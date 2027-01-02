//! Reads of one table that name what they read of it.

use crate::sql::NamePart;
use crate::sql::dialect::{SqlEngine, quote_ident};
use crate::sql::statement::Statement;

/// A read of `columns` of `relation`, both as the dialect spells them.
pub struct Projection {
    columns: String,
    relation: String,
}

impl Projection {
    /// The read of `columns` of the table `name` (schema, table), every name quoted for `engine`.
    pub fn quoted(engine: SqlEngine, name: &[&str], columns: &[String]) -> Self {
        Self {
            columns: listed(engine, columns),
            relation: relation(engine, name),
        }
    }

    /// The read of `columns` of the table a query names `name`: a part the query leaves bare stays bare.
    pub fn of_named(engine: SqlEngine, name: &[NamePart], columns: &[String]) -> Self {
        let written: Vec<String> = name
            .iter()
            .map(|part| match part.quoted {
                true => quote_ident(engine, &part.name),
                false => part.name.clone(),
            })
            .collect();
        Self {
            columns: listed(engine, columns),
            relation: written.join("."),
        }
    }

    /// The table as the read names it.
    pub fn relation(&self) -> &str {
        &self.relation
    }

    /// The two clauses of the read, each on its own line in a scaffolded config.
    pub fn clauses(&self) -> [String; 2] {
        [
            format!("SELECT {}", self.columns),
            format!("FROM {}", self.relation),
        ]
    }

    /// The read as one statement.
    pub fn statement(&self) -> Statement {
        Statement::spelled(self.clauses().join(" "))
    }
}

/// `columns`, quoted for `engine` and listed.
fn listed(engine: SqlEngine, columns: &[String]) -> String {
    let quoted: Vec<String> = columns.iter().map(|c| quote_ident(engine, c)).collect();
    quoted.join(", ")
}

/// The parts of a table's name, quoted for `engine` and joined.
fn relation(engine: SqlEngine, name: &[&str]) -> String {
    let quoted: Vec<String> = name.iter().map(|part| quote_ident(engine, part)).collect();
    quoted.join(".")
}

/// Every column of the table `name` (schema, table), quoted for `engine`.
pub fn select_all_of(engine: SqlEngine, name: &[&str]) -> Statement {
    Projection {
        columns: "*".to_string(),
        relation: relation(engine, name),
    }
    .statement()
}

#[cfg(test)]
mod tests {
    use crate::sql::dialect::SqlEngine;
    use crate::sql::projection::{Projection, select_all_of};
    use crate::sql::single_relation;

    /// Every name is quoted for its dialect, and a part a query leaves bare stays bare.
    #[test]
    fn a_projection_quotes_its_columns_and_keeps_a_bare_name_bare() {
        let columns = ["a".to_string(), "b]".to_string()];
        let read = Projection::quoted(SqlEngine::Mssql, &["dbo", "t"], &columns);
        assert_eq!(read.clauses(), ["SELECT [a], [b]]]", "FROM [dbo].[t]"]);
        assert_eq!(read.relation(), "[dbo].[t]");
        assert_eq!(read.statement(), "SELECT [a], [b]]] FROM [dbo].[t]");
        let name = single_relation("SELECT * FROM app.\"Ord\" o", false).unwrap();
        let read = Projection::of_named(SqlEngine::Oracle, &name, &["ID".to_string()]);
        assert_eq!(read.statement(), "SELECT \"ID\" FROM app.\"Ord\"");
        assert_eq!(
            SqlEngine::ALL.map(|e| select_all_of(e, &["s", "t"]).into_text()),
            [
                "SELECT * FROM \"s\".\"t\"",
                "SELECT * FROM `s`.`t`",
                "SELECT * FROM [s].[t]",
                "SELECT * FROM \"s\".\"t\"",
            ]
        );
        assert_eq!(select_all_of(SqlEngine::Mysql, &["t"]), "SELECT * FROM `t`");
    }
}
