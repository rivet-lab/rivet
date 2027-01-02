//! Whether the table that took a name under the name of a schema-change tool's copy was made by the tool: a person gives a refilled table the same name.

use crate::mysql::cdc::ddl::{qualified, renamed_tables, significant, table_name_at, word_is};
use crate::mysql::cdc::query_refusal::{QueryRefusal, QueryText};
use crate::mysql::column_alters::Watched;
use crate::mysql::folded_name::{Spelling, lossless_text};
use crate::mysql::statement::{SqlMode, Tok};
use crate::source::cdc::Position;
use serde_json::{Value as Json, json};

/// The checkpoint key holding what the log before the position told of the copies of the captured tables.
const COPIES: &str = "copies";

/// What gh-ost writes into each of its statements.
const GH_OST: &str = "/* gh-ost */";

/// What the name of each trigger of pt-online-schema-change begins with.
const PT_OSC: &str = "pt_osc_";

/// A schema and a table.
type Name = (String, String);

/// Who made the table that takes a name from the name of a copy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::mysql) enum Maker {
    /// A schema-change tool, which keeps the copy equal to the table.
    Tool,
    /// A person: the log tells how the table was made and shows no tool.
    Person,
    /// The log as far as it was read does not tell.
    Untold,
}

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

    /// Take in that the table `from` is called `to` now: no tool gives its copy the name by a rename.
    pub(in crate::mysql) fn named(&mut self, (from, to): (&Name, &Name), of: &Watched) {
        self.made |= of.is_copy(to) && !of.is(from);
    }

    /// Who made the table that `sql` gives the name from a copy's.
    pub(in crate::mysql) fn takes_the_name(&mut self, sql: &str) -> Maker {
        let watched = std::mem::take(&mut self.watched);
        let made = std::mem::take(&mut self.made);
        if watched || sql.contains(GH_OST) {
            return Maker::Tool;
        }
        if made {
            return seeded!("mysql-copy-told-by-its-name", Maker::Tool, Maker::Person);
        }
        self.untold |= std::mem::replace(&mut self.waits, true);
        Maker::Untold
    }

    /// Whether a copy took the name and the log read does not tell who made it.
    pub(in crate::mysql) fn untold(&self) -> bool {
        self.untold || self.waits
    }

    /// Take in that the swaps nobody told the maker of were warned of.
    fn warned(&mut self) {
        self.untold = false;
        self.waits = false;
    }
}

/// How many seconds of the log pt-online-schema-change is given to take its triggers off after a swap.
const TRIGGERS_GO: u32 = 60;

/// A captured table with the swaps the log told of so far.
struct Captured {
    of: Watched,
    swaps: CopySwaps,
    /// The second of a swap nobody told the maker of yet.
    asked_at: Option<u32>,
}

impl Captured {
    /// What a position after the log read so far keeps of the table; `None` when the log told nothing of a copy.
    fn kept(&self) -> Option<Json> {
        let CopySwaps {
            watched,
            made,
            waits,
            untold,
        } = self.swaps;
        let told = watched || made || waits || untold;
        told.then(|| {
            json!({
                "schema": self.of.schema,
                "table": self.of.table,
                "watched": watched,
                "made": made,
                "waits": waits,
                "untold": untold,
                "asked_at": self.asked_at,
            })
        })
    }

    /// Go on from what a position kept of the table.
    fn go_on(&mut self, kept: &Json) {
        let says = |key: &str| kept.get(key).and_then(Json::as_bool) == Some(true);
        self.swaps = CopySwaps {
            watched: says("watched"),
            made: says("made"),
            waits: says("waits"),
            untold: says("untold"),
        };
        let asked_at = kept.get("asked_at").and_then(Json::as_u64);
        self.asked_at = asked_at.and_then(|at| u32::try_from(at).ok());
    }
}

/// The captured tables of a stream.
pub(super) struct CapturedCopies {
    tables: Vec<Captured>,
    /// What a position at the start of the file being read keeps.
    at_file_start: Vec<Json>,
}

impl CapturedCopies {
    /// No swap met yet of the tables `named` with their databases, on a server that `folds` names.
    pub(super) fn new(named: &[String], folds: bool) -> Self {
        let with_schema = named.iter().filter_map(|name| name.split_once('.'));
        let of = |(schema, table): (&str, &str)| Captured {
            of: Watched {
                schema: schema.to_string(),
                table: table.to_string(),
                folds,
            },
            swaps: CopySwaps::default(),
            asked_at: None,
        };
        Self {
            tables: with_schema.map(of).collect(),
            at_file_start: Vec::new(),
        }
    }

    /// Go on from what the position `from` kept of the log before it.
    pub(super) fn go_on(&mut self, from: &Position) {
        let kept = from.json().get(COPIES).and_then(Json::as_array);
        for one in kept.into_iter().flatten() {
            let name = |key: &str| one.get(key).and_then(Json::as_str).map(str::to_string);
            let (Some(schema), Some(table)) = (name("schema"), name("table")) else {
                continue;
            };
            let of = (schema, table);
            for captured in self.tables.iter_mut().filter(|t| t.of.is(&of)) {
                captured.go_on(one);
            }
        }
    }

    /// Take in that the log goes on in a file of its own from here.
    pub(super) fn file_starts(&mut self) {
        self.at_file_start = self.kept();
    }

    /// What a position after the log read so far keeps.
    fn kept(&self) -> Vec<Json> {
        seeded!(
            "mysql-copy-maker-left-out-of-the-position",
            Vec::new(),
            self.tables.iter().filter_map(Captured::kept).collect()
        )
    }

    /// The position `at` after the log read so far, with what the log told of the copies.
    pub(super) fn beside(&self, at: Position) -> Position {
        with_kept(at, self.kept())
    }

    /// The position `at` the start of the file being read, with what the log before it told of the copies.
    pub(super) fn beside_file_start(&self, at: Position) -> Position {
        with_kept(at, self.at_file_start.clone())
    }

    /// Take in a statement of the second `at` the stream reads on over; refused when it swaps in a table a person made under the name of a copy.
    pub(super) fn take_in(
        &mut self,
        text: &QueryText<'_>,
        mode: SqlMode,
        at: u32,
    ) -> Option<QueryRefusal> {
        let (sql, _) = lossless_text(text.raw, Spelling::of_collation(text.collation));
        let (db, _) = lossless_text(text.db, Spelling::Utf8);
        let renames = renamed_tables(&sql, &db, mode).unwrap_or_default();
        let toks = significant(&sql, mode);
        for Captured {
            of,
            swaps,
            asked_at,
        } in &mut self.tables
        {
            if renames.is_empty() {
                swaps.read(&toks, &db, of);
            }
            let mut swapped = false;
            for pair in renames.chunks(2) {
                if let [Some(from), Some(to)] = pair {
                    swapped |= of.is(to) && of.is_copy(from);
                    swaps.named((from, to), of);
                }
            }
            match swapped.then(|| swaps.takes_the_name(&sql)) {
                None | Some(Maker::Tool) => {}
                Some(Maker::Untold) => *asked_at = Some(at),
                Some(Maker::Person) => {
                    let table = (of.schema.clone(), of.table.clone());
                    return Some(QueryRefusal::TableReplaced(Some(table)));
                }
            }
        }
        self.warn_of_untold(Some(at));
        None
    }

    /// Warn once of each swap whose maker the log did not tell by the second `now`, or by its end.
    pub(super) fn warn_of_untold(&mut self, now: Option<u32>) {
        for captured in &mut self.tables {
            if !captured.swaps.untold() {
                captured.asked_at = None;
            }
            let over = |asked: u32| {
                now.is_none_or(|now| {
                    now.checked_sub(asked)
                        .is_some_and(|gone| gone > TRIGGERS_GO)
                })
            };
            if captured.asked_at.take_if(|asked| over(*asked)).is_some() {
                captured.swaps.warned();
                log::warn!("{}", untold_message(&captured.of));
            }
        }
    }
}

/// `at` with `kept` under its key; a log that told of no copy leaves the position as it is.
fn with_kept(at: Position, kept: Vec<Json>) -> Position {
    let Some(fields) = at.json().as_object().filter(|_| !kept.is_empty()) else {
        return at;
    };
    let mut fields = fields.clone();
    fields.insert(COPIES.to_string(), Json::Array(kept));
    Position::new(Json::Object(fields))
}

/// What a swap nobody told the maker of is warned with.
fn untold_message(of: &Watched) -> String {
    format!(
        "mysql cdc: another table took the name of the captured table `{}.{}` from the name gh-ost or \
         pt-online-schema-change gives its copy, and the log the stream has read \
         shows neither the tool nor how the table was made. The stream goes on. If a person filled it, \
         the rows it was filled with are not in the destination: {}",
        of.schema,
        of.table,
        crate::source::cdc::checkpoint_identity::RECOVER
    )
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
    let (name, stem) = match of.folds {
        true => (name.to_lowercase(), stem.to_lowercase()),
        false => (name.to_string(), stem),
    };
    let end = name.strip_prefix(&stem);
    end.is_some_and(|end| ["_del", "_upd", "_ins"].contains(&end))
}

#[cfg(test)]
mod tests {
    use crate::mysql::cdc::copy_swap::{CapturedCopies, of_this_table};
    use crate::mysql::cdc::query_refusal::{QueryRefusal, QueryText};
    use crate::mysql::column_alters::Watched;
    use crate::mysql::statement::SqlMode;
    use crate::source::cdc::Position;

    /// What a stream over `d.t` and `d.u` is refused for by the last of the statements.
    fn refused(folds: bool, statements: &[&str]) -> Option<QueryRefusal> {
        let mut copies = CapturedCopies::new(&["d.t".into(), "d.u".into()], folds);
        told(&mut copies, statements)
    }

    /// What `copies` is refused for by the last of the statements.
    fn told(copies: &mut CapturedCopies, statements: &[&str]) -> Option<QueryRefusal> {
        let mut take_in = |(at, sql): (u32, &&str)| {
            let text = QueryText {
                raw: sql.as_bytes(),
                db: b"d",
                collation: Some(45),
            };
            copies.take_in(&text, SqlMode::default(), at)
        };
        (0..).zip(statements).map(&mut take_in).last().flatten()
    }

    /// A stream stops at a copy a person made, goes on over a tool's and over one nobody tells of, and holds each table to its own statements.
    #[test]
    fn a_stream_stops_at_a_copy_a_person_made() {
        let made = "CREATE TABLE _t_new (id INT)";
        let watch = "CREATE TRIGGER pt_osc_d_t_ins AFTER INSERT ON t FOR EACH ROW SET @a = 1";
        let of_u = "CREATE TRIGGER pt_osc_d_u_ins AFTER INSERT ON u FOR EACH ROW SET @a = 1";
        let swap = "RENAME TABLE t TO _t_old, _t_new TO t";
        let stops = || Some(QueryRefusal::TableReplaced(Some(("d".into(), "t".into()))));
        for (folds, statements, want) in [
            (false, &[made, swap][..], stops()),
            (false, &[made, of_u, swap], stops()),
            (
                true,
                &[made, "RENAME TABLE T TO _T_old, _T_NEW TO T"],
                stops(),
            ),
            (false, &[made, watch, swap], None),
            (false, &[swap], None),
            (
                false,
                &[made, "rename /* gh-ost */ table t to _t_del, _t_new to t"],
                None,
            ),
            (false, &[made, "RENAME TABLE _t_new TO x"], None),
        ] {
            assert_eq!(refused(folds, statements), want, "{statements:?}");
        }
    }

    /// A swap is warned of once, when the log ends or a minute of it passed, and not when the tool's triggers go before.
    #[test]
    fn a_swap_nobody_told_the_maker_of_is_warned_of_once() {
        let swap = "RENAME TABLE t TO _t_old, _t_new TO t";
        let gone = "DROP TRIGGER IF EXISTS `d`.`pt_osc_d_t_ins`";
        for (then, now, left) in [
            (("BEGIN", 160), Some(160), true),
            (("BEGIN", 161), Some(161), false),
            (("BEGIN", 101), None, false),
            ((gone, 101), Some(101), false),
        ] {
            let mut copies = CapturedCopies::new(&["d.t".into()], false);
            for (sql, at) in [(swap, 100), then] {
                let text = QueryText {
                    raw: sql.as_bytes(),
                    db: b"d",
                    collation: Some(45),
                };
                assert_eq!(copies.take_in(&text, SqlMode::default(), at), None);
            }
            copies.warn_of_untold(now);
            let asked = copies.tables.iter().any(|t| t.asked_at.is_some());
            assert_eq!(asked, left, "{then:?} {now:?}");
        }
    }

    /// A stream that goes on from a position knows what the log before it told, on a server that folds names too, and a position with nothing to tell stays as it was.
    #[test]
    fn a_position_keeps_who_made_a_copy() {
        let made = "CREATE TABLE _t_new (id INT)";
        let watch = "CREATE TRIGGER pt_osc_d_t_ins AFTER INSERT ON t FOR EACH ROW SET @a = 1";
        let swap = "RENAME TABLE t TO _t_old, _t_new TO t";
        let plain = || Position::new(serde_json::json!({"file": "b.1", "pos": 4}));
        let stop = || QueryRefusal::TableReplaced(Some(("D".into(), "T".into())));
        for (before, after, stops, asked) in [
            (&[made][..], &[swap][..], true, false),
            (&[made, watch], &[swap], false, false),
            (&[], &[swap], false, true),
            (&[swap], &["BEGIN"], false, true),
            (&[swap], &["DROP TRIGGER pt_osc_d_t_ins"], false, false),
            (
                &[swap, watch],
                &["DROP TRIGGER pt_osc_d_t_ins"],
                false,
                true,
            ),
        ] {
            let mut first = CapturedCopies::new(&["d.t".into()], true);
            assert_eq!(told(&mut first, before), None);
            let at = first.beside(plain());
            assert_eq!(at.json() == plain().json(), before.is_empty(), "{before:?}");
            first.file_starts();
            assert_eq!(first.beside_file_start(plain()).json(), at.json());
            let mut next = CapturedCopies::new(&["d.u".into(), "D.T".into()], true);
            next.go_on(&at);
            let want = stops.then(stop);
            assert_eq!(told(&mut next, after), want, "{before:?} {after:?}");
            let asks = next.tables.iter().any(|t| t.asked_at.is_some());
            assert_eq!(asks, asked, "{before:?} {after:?}");
        }
    }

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
