//! Whether the table that took a name under the name of a schema-change tool's copy was made by the tool: a person gives a refilled table the same name.

use crate::mysql::cdc::ddl::{
    dropped_tables, qualified, renamed_tables, significant, table_name_at, word_is,
};
use crate::mysql::cdc::place::commit_past_bound;
use crate::mysql::cdc::query_refusal::{QueryRefusal, QueryText};
use crate::mysql::column_alters::Watched;
use crate::mysql::folded_name::{Spelling, lossless_text};
use crate::mysql::statement::{SqlMode, Tok};
use crate::source::cdc::Position;
use serde_json::{Value as Json, json};

/// The checkpoint key holding what the log before the position told of the copies of the captured tables; no delivered row carries it.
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
#[derive(Clone, Default, PartialEq)]
pub(in crate::mysql) struct CopySwaps {
    /// Whether the triggers of pt-online-schema-change stand on the table.
    watched: bool,
    /// The copies that stand and that the log tells the making of.
    made: Vec<Name>,
    /// Whether a copy took the name and the triggers of the tool may still be seen to go.
    waits: bool,
    /// Whether a copy took the name and nothing will tell who made it.
    untold: bool,
}

impl CopySwaps {
    /// Take in a statement, run in the database `event_db`, that renames nothing.
    pub(in crate::mysql) fn read(&mut self, toks: &[Tok<'_>], event_db: &str, of: &Watched) {
        for gone in dropped_tables(toks, event_db).iter().flatten().flatten() {
            self.forget(gone, of);
        }
        if let Some(copy) = created_table(toks, event_db) {
            self.is_made(copy, of);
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

    /// Take in that the log tells the making of the table `name`.
    fn is_made(&mut self, name: Name, of: &Watched) {
        if of.is_copy(&name) && !self.made.iter().any(|made| of.same(made, &name)) {
            self.made.push(name);
        }
    }

    /// Take in that no table is called `name` any more; whether the log told its making.
    fn forget(&mut self, name: &Name, of: &Watched) -> bool {
        let before = self.made.len();
        self.made.retain(|made| !of.same(made, name));
        self.made.len() < before
    }

    /// Take in that the table `from` is called `to` now, another name than the table's own: no tool gives its copy the name by a rename.
    pub(in crate::mysql) fn named(&mut self, (from, to): (&Name, &Name), of: &Watched) {
        self.forget(from, of);
        if !of.is(from) {
            self.is_made(to.clone(), of);
        }
    }

    /// Who made the table `copy` that `sql` gives the name.
    pub(in crate::mysql) fn takes_the_name(
        &mut self,
        copy: &Name,
        sql: &str,
        of: &Watched,
    ) -> Maker {
        let watched = std::mem::take(&mut self.watched);
        let made = self.forget(copy, of);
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

/// A file of the log and a place in it.
type Place = (String, u64);

/// What the log up to a place told of the swaps of one table.
#[derive(Clone, Default, PartialEq)]
struct Told {
    swaps: CopySwaps,
    /// The second of a swap nobody told the maker of yet.
    asked_at: Option<u32>,
}

impl Told {
    /// What a checkpoint keeps of it for the table `of`; `None` when the log told nothing of a copy.
    fn kept(&self, of: &Watched) -> Option<Json> {
        (*self != Self::default()).then(|| {
            let made = self.swaps.made.iter().map(|(_, copy)| copy);
            json!({
                "schema": of.schema,
                "table": of.table,
                "watched": self.swaps.watched,
                "made": made.collect::<Vec<_>>(),
                "waits": self.swaps.waits,
                "untold": self.swaps.untold,
                "asked_at": self.asked_at,
            })
        })
    }

    /// What a checkpoint `kept` of the table `of`.
    fn of_kept(kept: &Json, of: &Watched) -> Self {
        let says = |key: &str| kept.get(key).and_then(Json::as_bool) == Some(true);
        let made = kept.get("made").and_then(Json::as_array);
        let copies = made.into_iter().flatten().filter_map(Json::as_str);
        let asked_at = kept.get("asked_at").and_then(Json::as_u64);
        Self {
            swaps: CopySwaps {
                watched: says("watched"),
                made: copies
                    .map(|copy| (of.schema.clone(), copy.to_string()))
                    .collect(),
                waits: says("waits"),
                untold: says("untold"),
            },
            asked_at: asked_at.and_then(|at| u32::try_from(at).ok()),
        }
    }
}

/// A captured table with what the log told of its swaps.
struct Captured {
    of: Watched,
    now: Told,
    /// What was told at the open, and at each place where that changed.
    then: Vec<(Option<Place>, Told)>,
}

impl Captured {
    /// What the log up to `place` told.
    fn told_at(&self, (file, pos): (&str, u64)) -> Option<&Told> {
        let place = (file.to_string(), pos);
        let before = |at: &Option<Place>| {
            at.as_ref()
                .is_none_or(|(file, pos)| !commit_past_bound(file, *pos, Some(&place)))
        };
        let told = self.then.iter().rev().find(|(at, _)| before(at));
        told.map(|(_, told)| told)
    }

    /// Keep what was told for the checkpoints at `place` and after it.
    fn note(&mut self, place: (&str, u64)) {
        let same = match self.then.last() {
            Some((_, last)) => *last == self.now,
            None => self.now == Told::default(),
        };
        if !same {
            let place = (place.0.to_string(), place.1);
            self.then.push((Some(place), self.now.clone()));
        }
    }
}

/// The captured tables of a stream.
pub(super) struct CapturedCopies(Vec<Captured>);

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
            now: Told::default(),
            then: Vec::new(),
        };
        Self(with_schema.map(of).collect())
    }

    /// Go on from what the checkpoint `from` kept of the log before it.
    pub(super) fn go_on(&mut self, from: &Position) {
        let kept = from.json().get(COPIES).and_then(Json::as_array);
        for one in kept.into_iter().flatten() {
            let name = |key: &str| one.get(key).and_then(Json::as_str).map(str::to_string);
            let (Some(schema), Some(table)) = (name("schema"), name("table")) else {
                continue;
            };
            let of = (schema, table);
            for captured in self.0.iter_mut().filter(|t| t.of.is(&of)) {
                captured.now = Told::of_kept(one, &captured.of);
                captured.then = vec![(None, captured.now.clone())];
            }
        }
    }

    /// The checkpoint for the position `at`, with what the log before it told of the copies; where it told nothing that is the position.
    pub(super) fn checkpoint_of(&self, at: &Position) -> Position {
        let file = at.json().get("file").and_then(Json::as_str);
        let pos = at.json().get("pos").and_then(Json::as_u64);
        let (Some(file), Some(pos), Some(fields)) = (file, pos, at.json().as_object()) else {
            return at.clone();
        };
        let kept = |one: &Captured| one.told_at((file, pos))?.kept(&one.of);
        let kept: Vec<Json> = seeded!(
            "mysql-copy-maker-left-out-of-the-position",
            Vec::new(),
            self.0.iter().filter_map(kept).collect()
        );
        if kept.is_empty() {
            return at.clone();
        }
        let mut fields = fields.clone();
        fields.insert(COPIES.to_string(), Json::Array(kept));
        Position::new(Json::Object(fields))
    }

    /// Take in a statement of the second `at` that ends at `place` and the stream reads on over; refused when it swaps in a table a person made under the name of a copy.
    pub(super) fn take_in(
        &mut self,
        text: &QueryText<'_>,
        mode: SqlMode,
        at: u32,
        place: (&str, u64),
    ) -> Option<QueryRefusal> {
        let (sql, _) = lossless_text(text.raw, Spelling::of_collation(text.collation));
        let (db, _) = lossless_text(text.db, Spelling::Utf8);
        let renames = renamed_tables(&sql, &db, mode).unwrap_or_default();
        let toks = significant(&sql, mode);
        for Captured { of, now, .. } in &mut self.0 {
            if renames.is_empty() {
                now.swaps.read(&toks, &db, of);
            }
            for pair in renames.chunks(2) {
                let [Some(from), Some(to)] = pair else {
                    continue;
                };
                if !(of.is(to) && of.is_copy(from)) {
                    now.swaps.named((from, to), of);
                    continue;
                }
                match now.swaps.takes_the_name(from, &sql, of) {
                    Maker::Tool => {}
                    Maker::Untold => now.asked_at = Some(at),
                    Maker::Person => {
                        let table = (of.schema.clone(), of.table.clone());
                        return Some(QueryRefusal::TableReplaced(Some(table)));
                    }
                }
            }
        }
        self.warn_of_untold(Some(at));
        for captured in &mut self.0 {
            captured.note(place);
        }
        None
    }

    /// Warn once of each swap whose maker the log did not tell by the second `now`, or by its end.
    pub(super) fn warn_of_untold(&mut self, now: Option<u32>) {
        for captured in &mut self.0 {
            let asked_at = &mut captured.now.asked_at;
            if !captured.now.swaps.untold() {
                *asked_at = None;
            }
            let over = |asked: u32| {
                now.is_none_or(|now| {
                    now.checked_sub(asked)
                        .is_some_and(|gone| gone > TRIGGERS_GO)
                })
            };
            if asked_at.take_if(|asked| over(*asked)).is_some() {
                captured.now.swaps.warned();
                for (_, told) in &mut captured.then {
                    told.asked_at = None;
                    told.swaps.warned();
                }
                log::warn!("{}", untold_message(&captured.of));
            }
        }
    }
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
            copies.take_in(
                &text,
                SqlMode::default(),
                at,
                ("b.000001", 100 + u64::from(at)),
            )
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
                assert_eq!(
                    copies.take_in(
                        &text,
                        SqlMode::default(),
                        at,
                        ("b.000001", 100 + u64::from(at))
                    ),
                    None
                );
            }
            copies.warn_of_untold(now);
            let asked = copies.0.iter().any(|t| t.now.asked_at.is_some());
            assert_eq!(asked, left, "{then:?} {now:?}");
        }
    }

    /// A stream that goes on from a checkpoint knows what the log before it told and nothing of what came after, on a server that folds names too; a checkpoint with nothing to tell is the position.
    #[test]
    fn a_checkpoint_keeps_who_made_a_copy() {
        let made = "CREATE TABLE _t_new (id INT)";
        let watch = "CREATE TRIGGER pt_osc_d_t_ins AFTER INSERT ON t FOR EACH ROW SET @a = 1";
        let swap = "RENAME TABLE t TO _t_old, _t_new TO t";
        let gone = "DROP TRIGGER pt_osc_d_t_ins";
        let drop = "DROP TABLE IF EXISTS x, _t_new";
        let at =
            |file: &str, pos: u64| Position::new(serde_json::json!({"file": file, "pos": pos}));
        let stop = || QueryRefusal::TableReplaced(Some(("D".into(), "T".into())));
        for (before, from, after, stops, asked) in [
            (&[made][..], 100, &[swap][..], true, false),
            (&[made], 99, &[swap], false, true),
            (&[made, watch], 101, &[swap], false, false),
            (&[made, watch], 100, &[swap], true, false),
            (&[made, drop], 101, &[swap], false, true),
            (
                &[made, "RENAME TABLE _t_new TO x"],
                101,
                &[swap],
                false,
                true,
            ),
            (&["CREATE TABLE _t_gho (id INT)"], 100, &[swap], false, true),
            (&[], 100, &[swap], false, true),
            (&[swap], 100, &["BEGIN"], false, true),
            (&[swap], 100, &[gone], false, false),
            (&[swap, watch], 101, &[gone], false, true),
        ] {
            let mut first = CapturedCopies::new(&["d.t".into()], true);
            assert_eq!(told(&mut first, before), None);
            let mut next = CapturedCopies::new(&["d.u".into(), "D.T".into()], true);
            next.go_on(&first.checkpoint_of(&at("b.000001", from)));
            let want = stops.then(stop);
            assert_eq!(told(&mut next, after), want, "{before:?} {from} {after:?}");
            let asks = next.0.iter().any(|t| t.now.asked_at.is_some());
            assert_eq!(asks, asked, "{before:?} {from} {after:?}");
        }
        for (statements, plain) in [
            (&[made][..], false),
            (&[made, drop], true),
            (&["BEGIN"], true),
        ] {
            let mut stream = CapturedCopies::new(&["d.t".into()], false);
            assert_eq!(told(&mut stream, statements), None);
            let later = at("b.000002", 4);
            let same = stream.checkpoint_of(&later).json() == later.json();
            assert_eq!(same, plain, "{statements:?}");
        }
        let mut warned = CapturedCopies::new(&["d.t".into()], false);
        assert_eq!(told(&mut warned, &[swap]), None);
        warned.warn_of_untold(None);
        let after = at("b.000001", 100);
        assert_eq!(warned.checkpoint_of(&after).json(), after.json());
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
