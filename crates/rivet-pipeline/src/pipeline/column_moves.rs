//! What became of a table's columns between two looks at them, by the numbers the source's catalog gives them.

use crate::state::SchemaColumn;

/// The columns of a table that are not the ones recorded before, each by its name now.
#[derive(Debug, Default, PartialEq)]
pub(super) struct Moves {
    /// The same column under another name, as (before, now).
    pub(super) renamed: Vec<(String, String)>,
    /// A name no recorded column holds or left behind.
    pub(super) added: Vec<String>,
    /// A name another recorded column held.
    pub(super) replaced: Vec<String>,
    /// A new name beside a recorded one that is gone, with no number on record to tell a rename by.
    pub(super) unproven: Vec<String>,
    /// The same column, its definition altered and the rows of the table written anew since.
    pub(super) rewritten: Vec<String>,
}

impl Moves {
    /// The moves from the columns `was` to `now`; a column without a mark on either side is known by its name alone.
    pub(super) fn between(was: &[SchemaColumn], now: &[SchemaColumn]) -> Self {
        let mut moves = Self::default();
        let left = |w: &SchemaColumn| !now.iter().any(|c| c.name == w.name);
        let left_unmarked = was.iter().any(|w| w.mark.is_none() && left(w));
        for column in now {
            let origin = was.iter().find(|w| same_column(w, column));
            let namesake = was.iter().find(|w| w.name == column.name);
            let name = column.name.clone();
            match (origin, namesake) {
                (Some(before), _) if before.name == column.name => {}
                (Some(before), None) => moves.renamed.push((before.name.clone(), name)),
                (Some(_), Some(_)) => moves.replaced.push(name),
                (None, Some(held)) if held.mark.is_none() || column.mark.is_none() => {}
                (None, Some(held)) if !now.iter().any(|c| same_column(held, c)) => {
                    moves.replaced.push(name);
                }
                (None, None) if left_unmarked && column.mark.is_some() => {
                    moves.unproven.push(name);
                }
                (None, Some(_) | None) => moves.added.push(name),
            }
            if origin.is_some_and(|before| is_rewritten(before, column)) {
                moves.rewritten.push(column.name.clone());
            }
        }
        moves
    }

    /// The recorded name of the column now named `column`.
    pub(super) fn name_before<'a>(&'a self, column: &'a str) -> Option<&'a str> {
        let others = self
            .added
            .iter()
            .chain(&self.replaced)
            .chain(&self.unproven);
        if others.into_iter().any(|c| c == column) {
            return None;
        }
        let renamed = self.renamed.iter().find(|(_, now)| now == column);
        Some(renamed.map_or(column, |(before, _)| before.as_str()))
    }
}

/// Whether both are one column of the catalog.
pub(super) fn same_column(a: &SchemaColumn, b: &SchemaColumn) -> bool {
    matches!((&a.mark, &b.mark), (Some(a), Some(b)) if a.number == b.number)
}

/// Whether the column was altered and the rows written anew between the two looks.
fn is_rewritten(before: &SchemaColumn, now: &SchemaColumn) -> bool {
    matches!((&before.mark, &now.mark), (Some(before), Some(now))
        if before.definition != now.definition && before.rows != now.rows)
}

#[cfg(test)]
mod tests {
    use crate::pipeline::column_moves::Moves;
    use crate::state::{CatalogMark, SchemaColumn};

    /// Columns as (name, number, definition, rows); number 0 is a column without a mark.
    fn columns(of: &[(&str, i64, &str, &str)]) -> Vec<SchemaColumn> {
        of.iter()
            .map(|&(name, number, definition, rows)| SchemaColumn {
                name: name.into(),
                data_type: "Utf8".into(),
                fill: None,
                mark: (number > 0).then(|| CatalogMark {
                    number,
                    definition: definition.into(),
                    rows: rows.into(),
                }),
            })
            .collect()
    }

    /// Columns numbered as given, none of them altered.
    fn numbered(of: &[(&str, i64)]) -> Vec<SchemaColumn> {
        let plain: Vec<_> = of.iter().map(|&(name, n)| (name, n, "1", "1")).collect();
        columns(&plain)
    }

    fn between(was: &[(&str, i64)], now: &[(&str, i64)]) -> Moves {
        Moves::between(&numbered(was), &numbered(now))
    }

    fn names(of: &[&str]) -> Vec<String> {
        of.iter().map(ToString::to_string).collect()
    }

    fn pair(before: &str, now: &str) -> (String, String) {
        (before.into(), now.into())
    }

    #[test]
    fn a_column_keeps_its_number_under_a_new_name() {
        let moves = between(&[("id", 1), ("w", 2)], &[("id", 1), ("x", 2)]);
        assert_eq!(moves.renamed, [pair("w", "x")]);
        assert_eq!(moves.name_before("x"), Some("w"));
        assert_eq!(moves.name_before("id"), Some("id"));
        assert!(moves.added.is_empty() && moves.replaced.is_empty() && moves.rewritten.is_empty());
    }

    #[test]
    fn a_name_with_a_new_number_is_another_column() {
        let moves = between(&[("id", 1), ("w", 2)], &[("id", 1), ("w", 3), ("n", 4)]);
        assert_eq!(moves.replaced, names(&["w"]));
        assert_eq!(moves.added, names(&["n"]));
        assert_eq!(
            (moves.name_before("w"), moves.name_before("n")),
            (None, None)
        );
    }

    #[test]
    fn a_name_left_by_a_rename_and_given_to_a_new_column_is_an_added_one() {
        let moves = between(&[("w", 2)], &[("x", 2), ("w", 3)]);
        assert_eq!(moves.renamed, [pair("w", "x")]);
        assert_eq!(moves.added, names(&["w"]));
        assert!(moves.replaced.is_empty());
    }

    #[test]
    fn a_rename_onto_a_name_another_column_held_is_no_plain_rename() {
        let swapped = between(&[("a", 1), ("b", 2)], &[("b", 1), ("a", 2)]);
        assert_eq!(swapped.replaced, names(&["b", "a"]));
        let onto_a_dropped_one = between(&[("a", 1), ("b", 2)], &[("b", 1)]);
        assert_eq!(onto_a_dropped_one.replaced, names(&["b"]));
        assert!(swapped.renamed.is_empty() && onto_a_dropped_one.renamed.is_empty());
    }

    #[test]
    fn a_column_without_a_number_is_known_by_its_name() {
        let moves = between(&[("id", 0), ("w", 0)], &[("id", 1), ("x", 2)]);
        assert_eq!(moves.unproven, names(&["x"]));
        assert_eq!(moves.name_before("x"), None);
        assert!(moves.renamed.is_empty() && moves.replaced.is_empty() && moves.added.is_empty());
        for now in [&[("id", 0), ("x", 0)][..], &[("id", 1), ("w", 2), ("x", 3)]] {
            let moves = between(&[("id", 0), ("w", 0)], now);
            assert_eq!(moves.added, names(&["x"]), "{now:?}");
        }
        assert_eq!(between(&[("w", 2)], &[("w", 0)]), Moves::default());
    }

    #[test]
    fn only_a_column_altered_while_the_rows_were_written_anew_is_rewritten() {
        let was = columns(&[("w", 2, "10", "a")]);
        for (definition, rows, name, want) in [
            ("11", "b", "w", true),
            ("11", "b", "x", true),
            ("11", "a", "w", false),
            ("10", "b", "w", false),
        ] {
            let moves = Moves::between(&was, &columns(&[(name, 2, definition, rows)]));
            assert_eq!(
                !moves.rewritten.is_empty(),
                want,
                "{definition} {rows} {name}"
            );
        }
    }
}
