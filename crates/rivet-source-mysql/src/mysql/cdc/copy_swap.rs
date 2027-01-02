//! Whether the table that took a name under the name of a schema-change tool's copy was made by the tool: a person gives a refilled table the same name.

use crate::mysql::cdc::ddl::{qualified, table_name_at, word_is};
use crate::mysql::column_alters::Watched;
use crate::mysql::statement::Tok;

/// What gh-ost writes into each of its statements.
const GH_OST: &str = "/* gh-ost */";

/// What the name of each trigger of pt-online-schema-change begins with.
const PT_OSC: &str = "pt_osc_";

/// The swaps of one table for a copy of it, as the statements of a log tell them in their order.
#[derive(Default)]
pub(in crate::mysql) struct CopySwaps {
    /// Whether the triggers of pt-online-schema-change stand on the table.
    watched: bool,
    /// Whether the log tells where the copy came from.
    made: bool,
    /// Whether a copy took the name and the triggers of the tool may still be seen to go.
    waits: bool,
    /// Whether a copy took the name and nothing will tell who made it.
    untold: bool,
}

impl CopySwaps {
    /// Take in a statement, run in the database `event_db`, that renames nothing.
    pub(in crate::mysql) fn read(&mut self, toks: &[Tok<'_>], event_db: &str, of: &Watched) {
        if let Some(copy) = created_table(toks, event_db) {
            self.made |= of.is_copy(&copy);
        }
        match trigger_of_pt_osc(toks, event_db) {
            Some(Trigger::Made(on)) if of.is(&on) => {
                self.untold |= std::mem::take(&mut self.waits);
                self.watched = true;
            }
            Some(Trigger::Gone(name)) if of_this_table(&name, of) => {
                self.waits = false;
                self.watched = false;
            }
            _ => {}
        }
    }

    /// Whether the table that `sql` gives the name from a copy's may be the tool's: it is not when the log tells how it was made and shows no tool.
    pub(in crate::mysql) fn takes_the_name(&mut self, sql: &str) -> bool {
        let watched = std::mem::take(&mut self.watched);
        let made = std::mem::take(&mut self.made);
        if watched || sql.contains(GH_OST) {
            return true;
        }
        if made {
            return seeded!("mysql-copy-told-by-its-name", true, false);
        }
        self.untold |= std::mem::replace(&mut self.waits, true);
        true
    }

    /// Whether a copy took the name and the log read does not tell who made it.
    pub(in crate::mysql) fn untold(&self) -> bool {
        self.untold || self.waits
    }
}

/// What a statement does to a trigger of pt-online-schema-change.
enum Trigger {
    /// It stands on this table from now on.
    Made((String, String)),
    /// The one of this name is gone.
    Gone(String),
}

/// The trigger of pt-online-schema-change that the statement makes or drops.
fn trigger_of_pt_osc(toks: &[Tok<'_>], event_db: &str) -> Option<Trigger> {
    let drops = word_is(toks, 0, "drop");
    if !drops && !word_is(toks, 0, "create") {
        return None;
    }
    let trigger = (1..toks.len()).find(|at| word_is(toks, *at, "trigger"))?;
    let named = trigger + 1 + if_exists(toks, trigger + 1);
    let (_, name, next) = table_name_at(toks, named)?;
    if !name.starts_with(PT_OSC) {
        return None;
    }
    if drops {
        return Some(Trigger::Gone(name));
    }
    let on = (next..toks.len()).find(|at| word_is(toks, *at, "on"))?;
    let (schema, table, _) = table_name_at(toks, on + 1)?;
    Some(Trigger::Made(qualified(schema, table, event_db)))
}

/// The table a `CREATE TABLE` makes, a temporary one left out.
pub(in crate::mysql) fn created_table(
    toks: &[Tok<'_>],
    event_db: &str,
) -> Option<(String, String)> {
    if !(word_is(toks, 0, "create") && word_is(toks, 1, "table")) {
        return None;
    }
    let (schema, table, _) = table_name_at(toks, 2 + if_exists(toks, 2))?;
    Some(qualified(schema, table, event_db))
}

/// How many words an `IF EXISTS` or `IF NOT EXISTS` at `at` takes.
fn if_exists(toks: &[Tok<'_>], at: usize) -> usize {
    let not = usize::from(word_is(toks, at + 1, "not"));
    match word_is(toks, at, "if") && word_is(toks, at + 1 + not, "exists") {
        true => 2 + not,
        false => 0,
    }
}

/// Whether pt-online-schema-change gives `name` to a trigger on `of`: every sign of the table that is no letter, digit or `_` is `_` there, and no more than sixty are kept.
fn of_this_table(name: &str, of: &Watched) -> bool {
    let plain = |c: char| match c.is_alphanumeric() {
        true => c,
        false => '_',
    };
    let named = format!("{PT_OSC}{}_{}", of.schema, of.table);
    let stem: String = named.chars().map(plain).take(60).collect();
    let end = name.strip_prefix(&stem);
    end.is_some_and(|end| ["_del", "_upd", "_ins"].contains(&end))
}

#[cfg(test)]
mod tests {
    use crate::mysql::cdc::copy_swap::of_this_table;
    use crate::mysql::column_alters::Watched;

    /// A trigger is taken for one on the table only by the whole name the tool gives it.
    #[test]
    fn a_trigger_of_the_tool_is_known_by_its_whole_name() {
        let of = |schema: &str, table: &str| Watched {
            schema: schema.into(),
            table: table.into(),
            folds: false,
        };
        let long = "x".repeat(60);
        let cut = format!("pt_osc_d_{}_ins", "x".repeat(51));
        for (name, table, want) in [
            ("pt_osc_d_t_del", "t", true),
            ("pt_osc_d_a_b_upd", "a-b", true),
            (&cut, &long, true),
            ("pt_osc_d_t_x_del", "t", false),
            ("pt_osc_d_t", "t", false),
            ("t_del", "t", false),
        ] {
            assert_eq!(of_this_table(name, &of("d", table)), want, "{name}");
        }
    }
}
