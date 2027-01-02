//! What became of a table's columns between two looks at them, by the numbers the source's catalog gives them.

use crate::state::{CatalogMark, SchemaColumn};
use crate::types::ColumnSigns;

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
    /// A new name in the place of a gone one of its type, as (before, now), where only the place tells the columns apart.
    pub(super) likely: Vec<(String, String)>,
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
            if origin.is_some_and(|before| is_rewritten(before, column))
                && !is_a_bystander(column, was, now)
            {
                moves.rewritten.push(column.name.clone());
            }
        }
        moves
    }

    /// The moves from `was` to `now` by what is known of both: the numbers of the catalog, or the order of the columns.
    pub(super) fn known_by(was: &[SchemaColumn], now: &[SchemaColumn]) -> Self {
        match was.iter().chain(now).all(|c| c.mark.is_some()) {
            true => Self::between(was, now),
            false => Self::by_place(was, now),
        }
    }

    /// The moves from `was` to `now` by the order of the columns: names both hold keep their order as long as each is the column it was.
    fn by_place(was: &[SchemaColumn], now: &[SchemaColumn]) -> Self {
        let (before, after) = (gaps(was, now), gaps(now, was));
        let pairs = || before.iter().zip(&after);
        let replaced: Vec<String> = pairs()
            .filter(|((b, _), (a, _))| a != b)
            .filter_map(|(_, (a, _))| a.map(str::to_string))
            .collect();
        let mut likely = Vec::new();
        for ((_, gone), (_, new)) in pairs().filter(|_| replaced.is_empty()) {
            let of_one_type =
                |(g, n): &(&&SchemaColumn, &&SchemaColumn)| g.data_type == n.data_type;
            let alike = gone.iter().zip(new).filter(|_| gone.len() == new.len());
            likely.extend(
                alike
                    .filter(of_one_type)
                    .map(|(g, n)| (g.name.clone(), n.name.clone())),
            );
        }
        let is_new =
            |c: &&SchemaColumn| !holds(was, &c.name) && !likely.iter().any(|(_, to)| *to == c.name);
        let added = now.iter().filter(is_new).map(|c| c.name.clone()).collect();
        Self {
            added,
            replaced,
            likely,
            ..Self::default()
        }
    }

    /// The recorded name of the column now named `column`.
    pub(super) fn name_before<'a>(&'a self, column: &'a str) -> Option<&'a str> {
        let others = self
            .added
            .iter()
            .chain(&self.replaced)
            .chain(&self.unproven)
            .chain(self.likely.iter().map(|(_, to)| to));
        if others.into_iter().any(|c| c == column) {
            return None;
        }
        let renamed = self.renamed.iter().find(|(_, now)| now == column);
        Some(renamed.map_or(column, |(before, _)| before.as_str()))
    }
}

/// Whether the columns of `now` that `was` does not hold are sure to be new: each has a number of its own, or nothing recorded is gone and they all stand after it.
pub(super) fn surely_added(was: &[SchemaColumn], now: &[SchemaColumn]) -> bool {
    let numbered = was.iter().chain(now).all(|c| c.mark.is_some());
    let mut head = now.iter().take(was.len());
    numbered || head.all(|c| holds(was, &c.name))
}

/// Whether `columns` hold one named `name`.
fn holds(columns: &[SchemaColumn], name: &str) -> bool {
    columns.iter().any(|c| c.name == name)
}

/// Each column of `of` that `other` names too, with the ones only `of` has right after it; the first entry stands for the start of the table.
fn gaps<'a>(
    of: &'a [SchemaColumn],
    other: &[SchemaColumn],
) -> Vec<(Option<&'a str>, Vec<&'a SchemaColumn>)> {
    let mut gaps = vec![(None, Vec::new())];
    for column in of {
        match (holds(other, &column.name), gaps.last_mut()) {
            (false, Some((_, own))) => own.push(column),
            (true, _) | (false, None) => gaps.push((Some(column.name.as_str()), Vec::new())),
        }
    }
    gaps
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

/// What two looks at a column written down anew say of the column itself.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Touched {
    /// It has another type, or a default made anew, which an alter of its type does.
    Altered,
    /// Its default is the very one it had, so another column was altered.
    Beside,
    /// The value the catalog kept for its older rows is gone, as after any rewrite of the rows.
    Emptied,
    /// Nothing tells.
    Unclear,
}

/// What became of the column with the signs `before`, now `now`.
fn touched(before: &ColumnSigns, now: &ColumnSigns) -> Touched {
    match (&before.default, &now.default) {
        _ if before.typed != now.typed => Touched::Altered,
        (Some(was), Some(is)) if was == is => Touched::Beside,
        (Some(_), Some(_)) => Touched::Altered,
        _ if before.fills && !now.fills => Touched::Emptied,
        _ => Touched::Unclear,
    }
}

/// The mark of `column` and what became of it, when its definition was written anew since `was` and the marks tell more than that.
fn restamped<'a>(
    column: &'a SchemaColumn,
    was: &[SchemaColumn],
) -> Option<(&'a CatalogMark, Touched)> {
    let before = was.iter().find(|w| same_column(w, column))?.mark.as_ref()?;
    let now = column.mark.as_ref()?;
    let (signs, signs_now) = (before.signs.as_ref()?, now.signs.as_ref()?);
    (before.definition != now.definition).then(|| (now, touched(signs, signs_now)))
}

/// Whether the server wrote `column` down again only because another one was altered: PostgreSQL does so to the columns numbered above the altered one, and to every one whose value for older rows it kept in the catalog.
fn is_a_bystander(column: &SchemaColumn, was: &[SchemaColumn], now: &[SchemaColumn]) -> bool {
    let Some((mark, touched)) = restamped(column, was) else {
        return false;
    };
    let mut with_it = now
        .iter()
        .filter_map(|other| restamped(other, was))
        .filter(|(other, _)| other.definition == mark.definition);
    match touched {
        Touched::Altered => false,
        Touched::Beside => true,
        Touched::Emptied | Touched::Unclear => with_it.any(|(other, what)| {
            let before_it = other.number < mark.number;
            match what {
                Touched::Altered => before_it || touched == Touched::Emptied,
                Touched::Unclear => before_it,
                Touched::Beside | Touched::Emptied => false,
            }
        }),
    }
}

/// Give each column of `known` the server wrote down again beside an altered one its mark in `now`, and nothing else of it: the next look has no altered column left to explain it by.
pub(super) fn mark_bystanders(known: &mut [SchemaColumn], now: &[SchemaColumn]) {
    let beside: Vec<_> = now
        .iter()
        .filter(|column| is_a_bystander(column, known, now))
        .collect();
    for held in known {
        if let Some(column) = beside.iter().find(|c| same_column(held, c)) {
            held.mark.clone_from(&column.mark);
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::pipeline::column_moves::{Moves, mark_bystanders, surely_added};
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
                    signs: None,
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

    /// Columns of a server that gives no numbers, as (name, type).
    fn plain(of: &[(&str, &str)]) -> Vec<SchemaColumn> {
        let typed = |&(name, of_type): &(&str, &str)| SchemaColumn {
            data_type: of_type.into(),
            ..columns(&[(name, 0, "", "")]).remove(0)
        };
        of.iter().map(typed).collect()
    }

    /// Without numbers the order tells: names that changed places are replaced, a new name in the place of a gone one of its type is a likely rename, any other new name is added.
    #[test]
    fn without_numbers_the_order_tells_the_columns_apart() {
        let was = plain(&[("id", "n"), ("a", "n"), ("b", "n")]);
        let by = |now: &[(&str, &str)]| Moves::known_by(&was, &plain(now));
        let swapped = by(&[("id", "n"), ("b", "n"), ("a", "n")]);
        assert_eq!(swapped.replaced, names(&["b", "a"]));
        assert!(swapped.added.is_empty() && swapped.likely.is_empty());
        let renamed = by(&[("id", "n"), ("c", "n"), ("b", "n"), ("d", "n")]);
        assert_eq!(renamed.likely, [pair("a", "c")]);
        assert_eq!(renamed.added, names(&["d"]));
        assert_eq!(
            (renamed.name_before("c"), renamed.name_before("b")),
            (None, Some("b"))
        );
        let of_another_type = by(&[("id", "n"), ("c", "t"), ("b", "n")]);
        assert!(of_another_type.likely.is_empty());
        assert_eq!(of_another_type.added, names(&["c"]));
        let two_for_one = by(&[("id", "n"), ("c", "n"), ("d", "n"), ("b", "n")]);
        assert!(two_for_one.likely.is_empty());
        assert_eq!(two_for_one.added, names(&["c", "d"]));
        let first = by(&[("x", "n"), ("a", "n"), ("b", "n")]);
        assert_eq!(first.likely, [pair("id", "x")]);
        let swapped_beside_a_new_one = by(&[("b", "n"), ("a", "n"), ("x", "n")]);
        assert!(swapped_beside_a_new_one.likely.is_empty());
        assert_eq!(by(&[("id", "n"), ("a", "n"), ("b", "n")]), Moves::default());
    }

    /// Numbers on every column are trusted over the order, and a single one without a number leaves the order.
    #[test]
    fn numbers_are_trusted_only_when_every_column_has_one() {
        let was = numbered(&[("a", 1), ("b", 2)]);
        let moved = Moves::known_by(&was, &numbered(&[("b", 2), ("a", 1)]));
        assert_eq!(moved, Moves::default());
        let half = Moves::known_by(&was, &numbered(&[("b", 0), ("a", 1)]));
        assert_eq!(half.replaced, names(&["b", "a"]));
    }

    /// An added column is surely new by its number, or when every recorded one stands before it.
    #[test]
    fn an_added_column_is_proven_by_numbers_or_by_standing_last() {
        let was = [("id", 0), ("a", 0)];
        let proven =
            |was: &[(&str, i64)], now: &[(&str, i64)]| surely_added(&numbered(was), &numbered(now));
        assert!(proven(&was, &[("id", 0), ("a", 0), ("d", 0)]));
        assert!(!proven(&was, &[("id", 0), ("d", 0), ("a", 0)]));
        assert!(!proven(&was, &[("id", 0), ("d", 0)]));
        assert!(proven(&[("id", 1), ("a", 2)], &[("id", 1), ("d", 3)]));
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

    /// A column as (name, number, stamp, type, default, fills), in the rows file `rows`.
    type Signed<'a> = (&'a str, i64, &'a str, &'a str, &'a str, bool);

    fn signed(of: &[Signed<'_>], rows: &str) -> Vec<SchemaColumn> {
        let column = |&(name, number, definition, typed, default, fills): &Signed<'_>| {
            let signs = crate::types::ColumnSigns {
                typed: typed.into(),
                default: (!default.is_empty()).then(|| default.into()),
                fills,
            };
            SchemaColumn {
                name: name.into(),
                data_type: "Int32".into(),
                fill: None,
                mark: Some(CatalogMark {
                    number,
                    definition: definition.into(),
                    rows: rows.into(),
                    signs: Some(signs),
                }),
            }
        };
        of.iter().map(column).collect()
    }

    /// What PostgreSQL 14 to 18 answer before and after each statement: only the columns it altered are rewritten, not the ones it wrote down again beside them.
    #[test]
    fn a_column_written_down_beside_an_altered_one_is_not_rewritten() {
        const I: &str = "23.-1.0";
        const L: &str = "20.-1.0";
        let was = [
            ("a", 1, "1", I, "", false),
            ("w", 2, "1", I, "", false),
            ("n", 3, "2", I, "", false),
            ("d", 4, "3", I, "f1", true),
            ("e", 5, "4", I, "", true),
        ];
        let after = |changed: &[Signed<'static>]| {
            let mut now = was;
            for c in &mut now {
                if let Some(new) = changed.iter().find(|n| n.1 == c.1) {
                    *c = *new;
                }
            }
            Moves::between(&signed(&was, "r1"), &signed(&now, "r2")).rewritten
        };
        let (d, e) = (("d", 4, "9", I, "f1", false), ("e", 5, "9", I, "", false));
        let n = ("n", 3, "9", I, "", false);
        let w_long = ("w", 2, "9", L, "", false);
        let w_same = ("w", 2, "9", I, "", false);
        for (said, changed, want) in [
            ("16.16: w to bigint", vec![w_long, n, d, e], vec!["w"]),
            ("16.14: w to bigint", vec![w_long, d, e], vec!["w"]),
            ("16.16: w USING", vec![w_same, n, d, e], vec!["w"]),
            ("16.14: n USING", vec![n, d, e], vec!["n"]),
            ("d USING", vec![("d", 4, "9", I, "f2", false), e], vec!["d"]),
            (
                "w and n retyped",
                vec![w_long, ("n", 3, "9", L, "", false), d, e],
                vec!["w", "n"],
            ),
            (
                "n altered before w",
                vec![w_long, ("n", 3, "8", I, "", false)],
                vec!["w", "n"],
            ),
            (
                "a USING, e to bigint",
                vec![("a", 1, "9", I, "", false), ("e", 5, "9", L, "", false)],
                vec!["a", "e"],
            ),
            (
                "e, retyped, left alone",
                vec![w_same, ("e", 5, "9", L, "", false)],
                vec!["w", "e"],
            ),
            (
                "d kept, n USING beside it",
                vec![("n", 3, "9", I, "", false), d],
                vec!["n"],
            ),
            (
                "e USING, the rows left of it kept",
                vec![("e", 5, "9", I, "", false)],
                vec!["e"],
            ),
            ("16.16: e, then a column above it", vec![n, e], vec!["n"]),
            ("VACUUM FULL, no default left", vec![d, e], vec!["e"]),
            ("VACUUM FULL, default kept", vec![d], vec![]),
        ] {
            assert_eq!(after(&changed), names(&want), "{said}");
        }
        let filled = [("d", 4, "3", I, "f1", true), ("e", 5, "4", I, "", true)];
        let late = |definition, typed| ("late", 6, definition, typed, "", false);
        for (said, beside, late_now, want) in [
            ("a kept default explains nothing", 0, late("9", I), "late"),
            ("nor does a kept value", 1, late("9", I), "late,e"),
            ("a type change after it explains e", 1, late("9", L), "late"),
        ] {
            let was = [filled[beside], late("5", I)];
            let now = [[d, e][beside], late_now];
            let mut got = Moves::between(&signed(&was, "r1"), &signed(&now, "r2")).rewritten;
            got.sort_by(|a, b| b.cmp(a));
            assert_eq!(got.join(","), want, "{said}");
        }
    }

    /// Once the altered column is taken as it is, its neighbours are not refused in its place, and a rename or a change of their own stays to be told.
    #[test]
    fn a_neighbour_of_an_accepted_column_is_marked_and_keeps_its_name() {
        const I: &str = "23.-1.0";
        const L: &str = "20.-1.0";
        let was = [
            ("w", 2, "1", I, "", false),
            ("n", 3, "2", I, "", false),
            ("z", 4, "2", I, "", false),
        ];
        let now = [
            ("w", 2, "9", I, "", false),
            ("m", 3, "9", I, "", false),
            ("z", 4, "9", L, "", false),
        ];
        let (mut known, now) = (signed(&was, "r1"), signed(&now, "r2"));
        mark_bystanders(&mut known, &now);
        assert_eq!(known[0].mark, signed(&was, "r1")[0].mark);
        assert_eq!(
            (&known[1].name, &known[1].mark),
            (&"n".into(), &now[1].mark)
        );
        known[0] = now[0].clone();
        let moves = Moves::between(&known, &now);
        assert_eq!(moves.rewritten, names(&["z"]));
        assert_eq!(moves.renamed, [("n".to_string(), "m".to_string())]);
    }
}
