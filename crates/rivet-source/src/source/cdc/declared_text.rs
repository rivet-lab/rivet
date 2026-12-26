//! Which captured columns a run's `columns:` declares text: the stream reads those as the text a batch export delivers.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use crate::types::{ColumnOverrides, override_table::columns_declared_text, overrides_for_unit};

/// The columns declared text of each captured table, keyed by the table's bare name as `columns:` scopes them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DeclaredText(Arc<HashMap<String, BTreeSet<String>>>);

/// The last part of a possibly schema-qualified name.
fn bare(table: &str) -> &str {
    table.rsplit('.').next().unwrap_or(table)
}

impl DeclaredText {
    /// The text declarations `all` holds for each of `tables`.
    pub fn of(tables: &[String], all: &ColumnOverrides) -> Self {
        Self(Arc::new(
            tables
                .iter()
                .map(|t| {
                    let own = overrides_for_unit(all, Some(t));
                    (bare(t).to_string(), columns_declared_text(&own))
                })
                .filter(|(_, columns)| !columns.is_empty())
                .collect(),
        ))
    }

    /// The columns of `table` declared text, or `None` when it has none.
    pub fn columns(&self, table: &str) -> Option<&BTreeSet<String>> {
        self.0.get(bare(table))
    }
}

#[cfg(test)]
mod tests {
    use crate::source::cdc::declared_text::DeclaredText;
    use crate::types::{ColumnOverrides, RivetType};

    /// A bare column is text in every table, a qualified one in its own table only, and another target is no text.
    #[test]
    fn a_declaration_reaches_the_tables_it_names() {
        let tables = ["public.orders".to_string(), "users".to_string()];
        let all = ColumnOverrides::from([
            ("at".to_string(), RivetType::Text),
            ("orders.day".to_string(), RivetType::String),
            ("users.at".to_string(), RivetType::Date),
            ("n".to_string(), RivetType::Int64),
        ]);
        let declared = DeclaredText::of(&tables, &all);
        for (table, column, want) in [
            ("orders", "at", true),
            ("public.orders", "at", true),
            ("orders", "day", true),
            ("orders", "n", false),
            ("users", "at", false),
            ("users", "day", false),
            ("other", "at", false),
        ] {
            let holds = declared.columns(table).is_some_and(|c| c.contains(column));
            assert_eq!(holds, want, "{table}.{column}");
        }
        assert!(declared.columns("users").is_none(), "no text, no entry");
        assert_eq!(DeclaredText::default().columns("orders"), None);
    }
}
