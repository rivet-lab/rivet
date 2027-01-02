//! The numbers rivet gives the columns of a table whose catalog keeps none, by what the log says was made of them.

use crate::error::Result;
use crate::source::catalog::{ColumnAlter, ColumnMark};
use crate::state::{CatalogMark, SchemaColumn};
use crate::types::EngineTypes;

/// Reads the statements logged for a table since its stream last saved a position.
pub(super) type Alters<'a> = &'a dyn Fn() -> Result<Vec<ColumnAlter>>;

/// The definition of a column whose values the server may have changed since it was recorded; no type spells so.
const REWRITTEN: &str = "?";

/// A column on its way from its recorded name to the one it has now.
struct Living {
    name: String,
    number: i64,
    /// Its place among the recorded columns; `None` for one added since.
    recorded: Option<usize>,
    /// The types it was altered to, in order.
    retyped: Vec<String>,
    /// Whether a statement may have given it a value in the rows there were.
    filled: bool,
}

/// The recorded columns and the marks of the ones there are now, under numbers that outlive a name.
pub(super) struct Numbered {
    pub(super) was: Vec<SchemaColumn>,
    pub(super) marks: Vec<ColumnMark>,
    /// The columns added since that the log says may hold a value in the rows before them.
    pub(super) filled: Vec<String>,
}

/// Number `marks` over the recorded columns `was`: the log is read by `alters` only when the table was altered since, and a recorded column that is gone with no statement to tell why loses its number.
pub(super) fn numbered(
    was: &[SchemaColumn],
    mut marks: Vec<ColumnMark>,
    alters: Alters<'_>,
    types: &dyn EngineTypes,
) -> Result<Numbered> {
    let mut was = was.to_vec();
    if marks.iter().all(|m| m.number.is_some()) {
        return Ok(Numbered {
            was,
            marks,
            filled: Vec::new(),
        });
    }
    let stamp = marks.first().map(|m| m.rows.clone());
    let altered = was.iter().any(|c| {
        let stands = marks.iter().any(|m| same_name(&m.column, &c.name));
        !stands || c.mark.as_ref().map(|m| &m.rows) != stamp.as_ref()
    });
    let mut next = was.iter().filter_map(number_of).max().unwrap_or(0);
    let mut fresh = || {
        next += 1;
        next
    };
    let (mut living, mut judged) = (Vec::new(), Vec::new());
    for (at, column) in was.iter_mut().enumerate() {
        let number = number_of(column).unwrap_or_else(&mut fresh);
        let is_judged = column.mark.as_ref().map(|m| &m.rows) == stamp.as_ref()
            && marks.iter().any(|m| m.column == column.name);
        column.mark.get_or_insert_with(|| CatalogMark {
            number,
            definition: String::new(),
            rows: String::new(),
            signs: None,
        });
        let columns = if is_judged { &mut judged } else { &mut living };
        columns.push(Living {
            name: column.name.clone(),
            number,
            recorded: Some(at),
            retyped: Vec::new(),
            filled: false,
        });
    }
    if altered && seeded!("cdc-logged-alters-not-asked", false, true) {
        for alter in alters()? {
            living = after(living, &alter, &mut fresh);
        }
    }
    let mut filled = Vec::new();
    for mark in &mut marks {
        if let Some(column) = judged.iter().find(|l| l.name == mark.column) {
            mark.number = Some(column.number);
            continue;
        }
        let Some(column) = place_of(&living, &mark.column).map(|at| living.swap_remove(at)) else {
            mark.number = Some(fresh());
            continue;
        };
        mark.number = Some(column.number);
        if column.filled && column.recorded.is_none() {
            filled.push(mark.column.clone());
        }
        if let Some(recorded) = column.recorded.and_then(|at| was.get_mut(at)) {
            recorded.mark = Some(CatalogMark {
                number: column.number,
                definition: definition_before(recorded, &column.retyped, mark, types),
                rows: recorded.mark.take().map(|m| m.rows).unwrap_or_default(),
                signs: None,
            });
        }
    }
    for gone in living.iter().filter(|_| altered) {
        if let Some(recorded) = gone.recorded.and_then(|at| was.get_mut(at)) {
            recorded.mark = None;
        }
    }
    Ok(Numbered { was, marks, filled })
}

/// The number a recorded column was given.
fn number_of(column: &SchemaColumn) -> Option<i64> {
    column.mark.as_ref().map(|m| m.number)
}

/// Whether the server takes both for one name.
fn same_name(a: &str, b: &str) -> bool {
    a.eq_ignore_ascii_case(b)
}

/// Where the column the server finds under `name` is: one spelled so, or else one that differs in case.
fn place_of(living: &[Living], name: &str) -> Option<usize> {
    let exact = living.iter().position(|l| l.name == name);
    exact.or_else(|| living.iter().position(|l| same_name(&l.name, name)))
}

/// The columns `living` becomes by the statement `alter`; a name it does not have was altered before it was recorded.
fn after(living: Vec<Living>, alter: &ColumnAlter, fresh: &mut dyn FnMut() -> i64) -> Vec<Living> {
    let mut left = living;
    for name in &alter.dropped {
        if let Some(at) = place_of(&left, name) {
            left.remove(at);
        }
    }
    let found: Vec<(usize, &String)> = alter
        .renamed
        .iter()
        .filter_map(|(from, to)| Some((place_of(&left, from)?, to)))
        .collect();
    for (at, to) in found {
        if let Some(column) = left.get_mut(at) {
            column.name.clone_from(to);
        }
    }
    for name in &alter.added {
        if !left.iter().any(|l| l.name == *name) {
            left.push(Living {
                name: name.clone(),
                number: fresh(),
                recorded: None,
                retyped: Vec::new(),
                filled: false,
            });
        }
    }
    for (name, to) in &alter.retyped {
        if let Some(column) = place_of(&left, name).and_then(|at| left.get_mut(at)) {
            column.retyped.push(to.clone());
        }
    }
    for name in &alter.filled {
        if let Some(column) = place_of(&left, name).and_then(|at| left.get_mut(at)) {
            column.filled = true;
        }
    }
    left
}

/// The definition `recorded` is compared by: the one of `now` when every type it had on the way there kept its values.
fn definition_before(
    recorded: &SchemaColumn,
    retyped: &[String],
    now: &ColumnMark,
    types: &dyn EngineTypes,
) -> String {
    let first = recorded.mark.as_ref().map(|m| m.definition.as_str());
    let first = first.filter(|definition| !definition.is_empty());
    let passed = retyped
        .split_last()
        .map_or(&[][..], |(_, before)| before)
        .iter()
        .map(String::as_str);
    let last = std::iter::once(now.definition.as_str());
    let kept = match first {
        None => retyped.is_empty(),
        Some(first) => {
            let mut from = first;
            passed.chain(last).all(|to| {
                let keeps = types.keeps_values(from, to);
                from = to;
                keeps
            })
        }
    };
    let kept = kept || seeded!("cdc-logged-retype-read-as-kept", true, false);
    match kept {
        true => now.definition.clone(),
        false => REWRITTEN.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use crate::error::Result;
    use crate::pipeline::column_moves::Moves;
    use crate::pipeline::column_replay::numbered;
    use crate::source::catalog::{ColumnAlter, ColumnMark};
    use crate::state::{CatalogMark, SchemaColumn};
    use crate::types::EngineTypes;

    /// The types of the test engine, which keeps a value only under the type it has.
    fn types() -> &'static dyn EngineTypes {
        (crate::pipeline::TEST_ENGINES.of)(crate::config::SourceType::Mysql).types()
    }

    /// Recorded columns as (name, number, type), stamped `stamp`; number 0 is a column without a mark.
    fn recorded(of: &[(&str, i64, &str)], stamp: &str) -> Vec<SchemaColumn> {
        let column = |&(name, number, definition): &(&str, i64, &str)| SchemaColumn {
            name: name.into(),
            data_type: "Utf8".into(),
            fill: None,
            mark: (number != 0).then(|| CatalogMark {
                number,
                definition: definition.into(),
                rows: stamp.into(),
                signs: None,
            }),
        };
        of.iter().map(column).collect()
    }

    /// The marks of a catalog that numbers no column, as (name, type), stamped `stamp`.
    fn marks(of: &[(&str, &str)], stamp: &str) -> Vec<ColumnMark> {
        let mark = |&(column, definition): &(&str, &str)| ColumnMark {
            column: column.into(),
            number: None,
            definition: definition.into(),
            rows: stamp.into(),
            signs: None,
        };
        of.iter().map(mark).collect()
    }

    /// One statement as what it renamed, dropped, added and retyped.
    fn alter(
        renamed: &[(&str, &str)],
        dropped: &[&str],
        added: &[&str],
        retyped: &[(&str, &str)],
    ) -> ColumnAlter {
        let one = |of: &[&str]| of.iter().map(ToString::to_string).collect();
        let two = |of: &[(&str, &str)]| {
            let pair = |(a, b): &(&str, &str)| (a.to_string(), b.to_string());
            of.iter().map(pair).collect()
        };
        ColumnAlter {
            renamed: two(renamed),
            dropped: one(dropped),
            added: one(added),
            retyped: two(retyped),
            filled: Vec::new(),
        }
    }

    /// The moves from `was` to `now` where the log holds `alters`.
    fn moves(was: &[SchemaColumn], now: Vec<ColumnMark>, alters: &[ColumnAlter]) -> Moves {
        let read = || Ok(alters.to_vec());
        let numbered = numbered(was, now, &read, types()).unwrap();
        let stored = |m: ColumnMark| SchemaColumn {
            name: m.column,
            data_type: "Utf8".into(),
            fill: None,
            mark: m.number.map(|number| CatalogMark {
                number,
                definition: m.definition,
                rows: m.rows,
                signs: m.signs,
            }),
        };
        let now: Vec<_> = numbered.marks.into_iter().map(stored).collect();
        Moves::between(&numbered.was, &now)
    }

    fn names(of: &[&str]) -> Vec<String> {
        of.iter().map(ToString::to_string).collect()
    }

    const WAS: [(&str, i64, &str); 3] = [("id", 1, "int"), ("w", 2, "text"), ("n", 3, "text")];

    /// The log is asked only after an alter of the table, and never where the catalog numbers the columns itself.
    #[test]
    fn the_log_is_asked_only_after_an_alter() {
        let never = || -> Result<Vec<ColumnAlter>> { panic!("the log was asked") };
        let was = recorded(&WAS, "1");
        let same = [("id", "int"), ("w", "text"), ("n", "text")];
        let kept = numbered(&was, marks(&same, "1"), &never, types()).unwrap();
        let numbers: Vec<_> = kept.marks.iter().map(|m| m.number).collect();
        assert_eq!(numbers, [Some(1), Some(2), Some(3)]);
        let mut own = marks(&same, "2");
        for mark in &mut own {
            mark.number = Some(9);
        }
        let own = numbered(&was, own, &never, types()).unwrap();
        assert!(own.marks.iter().all(|m| m.number == Some(9)));
        assert!(numbered(&[], marks(&same, "1"), &never, types()).is_ok());
        let asked = std::cell::Cell::new(0);
        let count = || {
            asked.set(asked.get() + 1);
            Ok(Vec::new())
        };
        numbered(&was, marks(&same, "2"), &count, types()).unwrap();
        numbered(&was, marks(&same[..2], "1"), &count, types()).unwrap();
        assert_eq!(asked.get(), 2, "another stamp, and a column gone");
    }

    /// A rename is followed through every statement, exchanged names and a name taken again included.
    #[test]
    fn a_rename_is_followed_through_the_statements() {
        let was = recorded(&WAS, "1");
        let now = marks(&[("id", "int"), ("y", "text"), ("n", "text")], "2");
        let steps = [
            alter(&[("W", "x")], &[], &[], &[]),
            alter(&[("x", "y")], &[], &[], &[]),
        ];
        let told = moves(&was, now, &steps);
        assert_eq!(told.renamed, [("w".to_string(), "y".to_string())]);
        assert!(told.added.is_empty() && told.replaced.is_empty() && told.rewritten.is_empty());

        let now = marks(
            &[("id", "int"), ("x", "text"), ("n", "text"), ("w", "text")],
            "2",
        );
        let again = [alter(&[("w", "x")], &[], &["w"], &[])];
        let told = moves(&was, now, &again);
        assert_eq!(told.renamed, [("w".to_string(), "x".to_string())]);
        assert_eq!(told.added, names(&["w"]));

        let now = marks(&[("id", "int"), ("n", "text"), ("w", "text")], "2");
        let swap = [alter(&[("w", "n"), ("n", "w")], &[], &[], &[])];
        assert_eq!(moves(&was, now, &swap).replaced, names(&["n", "w"]));
    }

    /// A column dropped and added again is another one, by one statement or two, before the numbers were kept too.
    #[test]
    fn a_column_added_again_is_another_one() {
        let now = || marks(&[("id", "int"), ("n", "text"), ("w", "text")], "2");
        let one = [alter(&[], &["w"], &["w"], &[])];
        let two = [alter(&[], &["w"], &[], &[]), alter(&[], &[], &["w"], &[])];
        let unnumbered = WAS.map(|(name, _, definition)| (name, 0, definition));
        for was in [recorded(&WAS, "1"), recorded(&unnumbered, "1")] {
            assert_eq!(moves(&was, now(), &one).replaced, names(&["w"]));
            assert_eq!(moves(&was, now(), &two).replaced, names(&["w"]));
            let quiet = moves(&was, now(), &[]);
            assert!(quiet.replaced.is_empty() && quiet.rewritten.is_empty());
        }
    }

    /// A column gone with no statement that says why proves nothing of a new name beside it; one the log dropped does.
    #[test]
    fn a_column_gone_without_a_statement_leaves_a_new_name_unproven() {
        let was = recorded(&WAS, "1");
        let now = || marks(&[("id", "int"), ("n", "text"), ("x", "text")], "2");
        assert_eq!(moves(&was, now(), &[]).unproven, names(&["x"]));
        let told = [alter(&[], &["w"], &["x"], &[])];
        assert_eq!(moves(&was, now(), &told).added, names(&["x"]));
    }

    /// A type change is a rewrite unless every type on the way keeps the values.
    #[test]
    fn a_type_change_is_judged_step_by_step() {
        let was = recorded(&WAS, "1");
        let now = |w| marks(&[("id", "int"), ("w", w), ("n", "text")], "2");
        let to = |types: &[&str]| {
            let one = |t: &&str| alter(&[], &[], &[], &[("w", t)]);
            types.iter().map(one).collect::<Vec<_>>()
        };
        for (now, steps, rewritten) in [
            (now("text"), to(&["text"]), false),
            (now("date"), to(&["date"]), true),
            (now("text"), to(&["date", "text"]), true),
            (now("text"), to(&["text", "text"]), false),
        ] {
            let told = moves(&was, now, &steps);
            assert_eq!(
                told.rewritten.contains(&"w".to_string()),
                rewritten,
                "{steps:?}"
            );
            assert!(!told.rewritten.contains(&"n".to_string()));
        }
        let unnumbered = WAS.map(|(name, _, definition)| (name, 0, definition));
        let told = moves(&recorded(&unnumbered, "1"), now("text"), &to(&["text"]));
        assert_eq!(told.rewritten, names(&["w"]), "no type was recorded");
    }

    /// A column recorded at the stamp the table has now was judged already: the statements read again do not move it.
    #[test]
    fn an_accepted_column_is_not_judged_again() {
        let mut was = recorded(&WAS, "1");
        was[1] = recorded(&[("w", 7, "text")], "2").remove(0);
        let now = marks(&[("id", "int"), ("n", "text"), ("w", "text")], "2");
        let told = moves(&was, now, &[alter(&[], &["w"], &["w"], &[])]);
        assert_eq!(told, Moves::default());
    }

    /// Of two names that differ in case a statement means the one it spells.
    #[test]
    fn a_name_is_taken_as_spelled_where_two_differ_in_case() {
        let was = recorded(&[("W", 1, "text"), ("w", 2, "text")], "1");
        let now = marks(&[("W", "text"), ("x", "text")], "2");
        let told = moves(&was, now, &[alter(&[("w", "x")], &[], &[], &[])]);
        assert_eq!(told.renamed, [("w".to_string(), "x".to_string())]);
        assert!(told.replaced.is_empty());

        let was = recorded(&[("W", 1, "text")], "1");
        let now = marks(&[("w", "text"), ("W", "text")], "2");
        let told = moves(&was, now, &[alter(&[], &[], &["w"], &[])]);
        assert_eq!(told.added, names(&["w"]));
        assert!(told.renamed.is_empty() && told.replaced.is_empty());
    }

    /// A recorded column that is gone is followed through the statements, though the table was recorded at the stamp it has now.
    #[test]
    fn a_column_gone_at_a_known_stamp_is_followed() {
        let was = recorded(&WAS, "1");
        let now = marks(&[("id", "int"), ("n", "text"), ("x", "text")], "1");
        let told = moves(&was, now, &[alter(&[("w", "x")], &[], &[], &[])]);
        assert_eq!(told.renamed, [("w".to_string(), "x".to_string())]);
    }
}
