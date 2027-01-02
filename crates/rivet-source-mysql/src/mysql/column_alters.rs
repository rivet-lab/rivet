//! What the binary log says was made of the columns of one table, and which changes of a type keep every value.

use mysql::binlog::EventType;
use mysql::binlog::events::EventData;
use mysql::prelude::Queryable as _;
use mysql::{BinlogDumpFlags, BinlogRequest};

use crate::error::{Result, codes};
use crate::mysql::cdc::MysqlChangeStream;
use crate::mysql::cdc::ddl::{
    event_mode, is_schema_change_copy, significant, table_name_at, word_is,
};
use crate::mysql::cdc::place::look_id;
use crate::mysql::cdc::query_refusal::client_collation;
use crate::mysql::cdc::session::{binlog_read_error, connect_conn};
use crate::mysql::cdc_names::own_db_on;
use crate::mysql::cdc_server::folds_names_on;
use crate::mysql::cell_fix::parse_enum_labels;
use crate::mysql::errors::My as _;
use crate::mysql::folded_name::{Spelling, lossless_text};
use crate::mysql::harmless_ddl::{past_group, specs};
use crate::mysql::statement::{SqlMode, Tok};
use crate::source::catalog::{ColumnAlter, ColumnMark};
use crate::source::cdc::Position;
use crate::source::engine_interface::CdcAnchor;
use crate::sql::TableName;
use anyhow::OrCode as _;

/// The marks of the columns of `table`: each with its type, and all with the second the table was last altered in, which is over when they are read.
pub(super) fn marks(conn: &mut mysql::Conn, table: TableName<'_>) -> Result<Vec<ColumnMark>> {
    let mut read = marks_now(conn, table)?;
    if read.iter().any(|(_, over)| !over) {
        std::thread::sleep(std::time::Duration::from_secs(1));
        read = marks_now(conn, table)?;
    }
    Ok(read.into_iter().map(|(mark, _)| mark).collect())
}

/// The marks as the catalog gives them now, each with whether the second of the last alter is over.
fn marks_now(conn: &mut mysql::Conn, table: TableName<'_>) -> Result<Vec<(ColumnMark, bool)>> {
    let (schema, name) = table.schema_and_name();
    let rows: Vec<(String, String, Option<String>, Option<bool>)> = conn
        .exec(
            "SELECT c.COLUMN_NAME, c.COLUMN_TYPE, \
                    CAST(UNIX_TIMESTAMP(t.CREATE_TIME) AS CHAR), t.CREATE_TIME < NOW() \
               FROM information_schema.COLUMNS c \
               JOIN information_schema.TABLES t \
                 ON t.TABLE_SCHEMA = c.TABLE_SCHEMA AND t.TABLE_NAME = c.TABLE_NAME \
              WHERE c.TABLE_SCHEMA = COALESCE(?, DATABASE()) AND c.TABLE_NAME = ? \
              ORDER BY c.ORDINAL_POSITION",
            (schema, name),
        )
        .my()?;
    let mark = |(column, definition, altered, over): (_, _, Option<String>, Option<bool>)| {
        let mark = ColumnMark {
            column,
            number: None,
            definition,
            rows: altered?,
            signs: None,
        };
        Some((mark, over?))
    };
    Ok(rows.into_iter().filter_map(mark).collect())
}

/// One table as its server compares the names of statements.
pub(super) struct Watched {
    pub(super) schema: String,
    pub(super) table: String,
    /// `lower_case_table_names` other than 0.
    pub(super) folds: bool,
}

impl Watched {
    /// Whether the name read from a statement run in `event_db` is this table.
    fn is(&self, (schema, table): &(String, String)) -> bool {
        let same = |a: &str, b: &str| match self.folds {
            true => a.to_lowercase() == b.to_lowercase(),
            false => a == b,
        };
        same(schema, &self.schema) && same(table, &self.table)
    }

    /// Whether the name is the copy a schema-change tool fills to put it in the place of this table.
    fn is_copy(&self, (schema, table): &(String, String)) -> bool {
        let same = self.is(&(schema.clone(), self.table.clone()));
        same && match self.folds {
            true => is_schema_change_copy(&table.to_lowercase(), &self.table.to_lowercase()),
            false => is_schema_change_copy(table, &self.table),
        }
    }
}

/// The alters of one table gathered from the statements of a log in their order.
pub(super) struct Gathered {
    of: Watched,
    alters: Vec<ColumnAlter>,
    /// What was made of the copy of the table a schema-change tool is filling.
    of_copy: Vec<ColumnAlter>,
}

impl Gathered {
    /// Nothing read yet of `of`.
    pub(super) fn new(of: Watched) -> Self {
        Self {
            of,
            alters: Vec::new(),
            of_copy: Vec::new(),
        }
    }

    /// Take in the statement `sql`, run in the database `event_db`.
    pub(super) fn read(&mut self, sql: &str, event_db: &str, mode: SqlMode) {
        let toks = significant(sql, mode);
        let named = |at: usize| {
            let (schema, table, end) = table_name_at(&toks, at)?;
            Some(((schema.unwrap_or_else(|| event_db.to_string()), table), end))
        };
        if word_is(&toks, 0, "rename") {
            self.swap(&toks, &named);
            return;
        }
        if word_is(&toks, 0, "create") && word_is(&toks, 1, "table") {
            let at = if word_is(&toks, 2, "if") { 5 } else { 2 };
            if named(at).is_some_and(|(table, _)| self.of.is_copy(&table)) {
                self.of_copy.clear();
            }
            return;
        }
        let Some(((table, at), alter)) = altered_table(&toks)
            .and_then(named)
            .and_then(|(table, at)| Some(((table, at), alter_of(toks.get(at..)?))))
        else {
            return;
        };
        if self.of.is(&table) {
            self.alters.push(alter);
        } else if self.of.is_copy(&table) {
            self.of_copy.push(by_name(alter));
        }
        if renames_table(toks.get(at..).unwrap_or_default()).is_some() {
            self.of_copy.clear();
        }
    }

    /// Give the table what was made of its copy when `RENAME TABLE` puts the copy in its place.
    fn swap(
        &mut self,
        toks: &[Tok<'_>],
        named: &dyn Fn(usize) -> Option<((String, String), usize)>,
    ) {
        let mut at = 2;
        while let Some((from, next)) = named(at) {
            let Some((to, end)) = named(next + 1) else {
                return;
            };
            if self.of.is(&to) && self.of.is_copy(&from) {
                self.alters.append(&mut self.of_copy);
            }
            if toks.get(end) != Some(&Tok::Punct(',')) {
                return;
            }
            at = end + 1;
        }
    }

    /// What was made of the columns, one entry per statement.
    pub(super) fn done(self) -> Vec<ColumnAlter> {
        self.alters
    }
}

/// The index of the table name of an `ALTER TABLE`.
fn altered_table(toks: &[Tok<'_>]) -> Option<usize> {
    let ignore = usize::from(word_is(toks, 1, "ignore"));
    (word_is(toks, 0, "alter") && word_is(toks, 1 + ignore, "table")).then_some(2 + ignore)
}

/// The index of the specification among `toks` that gives the table another name.
fn renames_table(toks: &[Tok<'_>]) -> Option<usize> {
    let specs = specs(toks)?;
    specs.iter().position(|spec| {
        let others = ["column", "index", "key"];
        word_is(spec, 0, "rename") && !others.iter().any(|w| word_is(spec, 1, w))
    })
}

/// `alter` of a copy filled from the table by the names the two share: a column dropped and added again holds the values it had.
fn by_name(mut alter: ColumnAlter) -> ColumnAlter {
    let same = |a: &String, b: &String| a.eq_ignore_ascii_case(b);
    let dropped = alter.dropped.clone();
    alter
        .dropped
        .retain(|d| !alter.added.iter().any(|a| same(a, d)));
    alter.added.retain(|a| !dropped.iter().any(|d| same(a, d)));
    alter
}

/// The name an identifier at `at` spells.
fn name_at(toks: &[Tok<'_>], at: usize) -> Option<String> {
    let tok = toks.get(at)?;
    match tok {
        Tok::Word(w) => Some((*w).to_string()),
        Tok::Quoted { .. } | Tok::Blank(_) | Tok::Punct(_) => tok.identifier(),
    }
}

/// What the specifications `toks` of an `ALTER TABLE` make of its columns.
fn alter_of(toks: &[Tok<'_>]) -> ColumnAlter {
    let mut alter = ColumnAlter::default();
    for spec in specs(toks).unwrap_or_default() {
        let at = 1 + usize::from(word_is(spec, 1, "column"));
        let plain = at == 1;
        if word_is(spec, 0, "rename") && !plain {
            if let (Some(from), Some(to)) = (name_at(spec, at), name_at(spec, at + 2)) {
                alter.renamed.push((from, to));
            }
        } else if word_is(spec, 0, "change") {
            if let (Some(from), Some(to)) = (name_at(spec, at), name_at(spec, at + 1)) {
                alter
                    .retyped
                    .extend(type_at(spec, at + 2).map(|t| (to.clone(), t)));
                if fills(spec, at + 2) {
                    alter.filled.push(to.clone());
                }
                if from != to {
                    alter.renamed.push((from, to));
                }
            }
        } else if word_is(spec, 0, "modify") {
            if let (Some(name), Some(of)) = (name_at(spec, at), type_at(spec, at + 1)) {
                if fills(spec, at + 1) {
                    alter.filled.push(name.clone());
                }
                alter.retyped.push((name, of));
            }
        } else if word_is(spec, 0, "drop") && !(plain && is_no_column(spec)) {
            alter.dropped.extend(name_at(spec, at));
        } else if word_is(spec, 0, "add") && !(plain && is_no_column(spec)) {
            added_by(spec, at, &mut alter);
        }
    }
    alter
}

/// Whether what follows `ADD` or `DROP` is not a column; the server reserves every word here.
fn is_no_column(spec: &[Tok<'_>]) -> bool {
    [
        "index",
        "key",
        "unique",
        "fulltext",
        "spatial",
        "primary",
        "foreign",
        "constraint",
        "check",
        "partition",
    ]
    .iter()
    .any(|w| word_is(spec, 1, w))
}

/// Note the columns an `ADD` adds from `at` on: one, or a list in parentheses.
fn added_by(spec: &[Tok<'_>], at: usize, alter: &mut ColumnAlter) {
    if spec.get(at) != Some(&Tok::Punct('(')) {
        adds_one(spec, at, alter);
        return;
    }
    let inside = spec.get(at + 1..spec.len() - 1).unwrap_or_default();
    for column in specs(inside).unwrap_or_default() {
        adds_one(column, 0, alter);
    }
}

/// Note the column whose name is at `at` as added, and as filled when its definition gives the rows there are a value.
fn adds_one(spec: &[Tok<'_>], at: usize, alter: &mut ColumnAlter) {
    let Some(name) = name_at(spec, at) else {
        return;
    };
    let given =
        words_from(spec, at).any(|i| word_is(spec, i, "default") && !word_is(spec, i + 1, "null"));
    if given || fills(spec, at + 1) {
        alter.filled.push(name.clone());
    }
    alter.added.push(name);
}

/// Whether the column definition that starts at `from` leaves no row with NULL: NOT NULL, a key, a counter or a generated value.
fn fills(spec: &[Tok<'_>], from: usize) -> bool {
    let sole = ["auto_increment", "as", "serial", "primary"];
    words_from(spec, from).any(|i| {
        sole.iter().any(|w| word_is(spec, i, w))
            || (word_is(spec, i, "not") && word_is(spec, i + 1, "null"))
            || (word_is(spec, i, "key") && !word_is(spec, i - 1, "unique"))
    })
}

/// The places of `spec` from `from` on that are outside parentheses.
fn words_from<'a>(spec: &'a [Tok<'_>], from: usize) -> impl Iterator<Item = usize> + 'a {
    let next = |at: &usize| Some(past_group(spec, *at)?.max(at + 1));
    std::iter::successors(Some(from), next).take_while(|at| spec.get(*at).is_some())
}

/// The type that starts at `at`, its arguments and its sign with it, as the catalog spells one.
fn type_at(toks: &[Tok<'_>], at: usize) -> Option<String> {
    let mut spelled = name_at(toks, at)?.to_ascii_lowercase();
    let mut next = at + 1;
    if toks.get(next) == Some(&Tok::Punct('(')) {
        while let Some(tok) = toks.get(next) {
            match tok {
                Tok::Blank(s) | Tok::Word(s) => spelled.push_str(s),
                Tok::Quoted { raw, .. } => spelled.push_str(raw),
                Tok::Punct(c) => spelled.push(*c),
            }
            next += 1;
            if *tok == Tok::Punct(')') {
                break;
            }
        }
    }
    if word_is(toks, next, "unsigned") || word_is(toks, next, "zerofill") {
        spelled.push_str(" unsigned");
    }
    Some(spelled)
}

/// A type cut into what a change of it is judged by.
struct Spelled<'a> {
    base: String,
    args: Vec<u32>,
    unsigned: bool,
    text: &'a str,
}

/// `name` cut into its base, the numbers in its parentheses and its sign, the other names of a type undone.
fn spelled(name: &str) -> Spelled<'_> {
    let lower = name.to_ascii_lowercase();
    let end = lower.find(|c: char| !c.is_ascii_alphabetic());
    let (base, rest) = lower.split_at(end.unwrap_or(lower.len()));
    let inside = rest.strip_prefix('(').and_then(|r| r.split_once(')'));
    let args = inside.map_or("", |(args, _)| args).split(',');
    Spelled {
        base: match base {
            "integer" => "int",
            "numeric" | "dec" => "decimal",
            other => other,
        }
        .to_string(),
        args: args.filter_map(|a| a.trim().parse().ok()).collect(),
        unsigned: rest.contains("unsigned"),
        text: name,
    }
}

impl Spelled<'_> {
    /// The argument at `at`, or what the server takes for one left out.
    fn arg(&self, at: usize) -> u32 {
        let left_out = match (&*self.base, at) {
            ("decimal", 0) => 10,
            ("bit" | "char" | "binary", 0) => 1,
            _ => 0,
        };
        self.args.get(at).copied().unwrap_or(left_out)
    }

    /// The bytes of an integer type.
    fn int_bytes(&self) -> Option<u32> {
        Some(match &*self.base {
            "tinyint" => 1,
            "smallint" => 2,
            "mediumint" => 3,
            "int" => 4,
            "bigint" => 8,
            _ => return None,
        })
    }

    /// The most bytes a TEXT or BLOB type holds, and whether it is a TEXT.
    fn lob_bytes(&self) -> Option<(u32, bool)> {
        Some(match &*self.base {
            "tinytext" => (255, true),
            "text" => (65_535, true),
            "mediumtext" => (16_777_215, true),
            "longtext" => (u32::MAX, true),
            "tinyblob" => (255, false),
            "blob" => (65_535, false),
            "mediumblob" => (16_777_215, false),
            "longblob" => (u32::MAX, false),
            _ => return None,
        })
    }
}

/// Whether `has` holds all of `had` in the same order: a SET spells its members in the order of its type.
fn in_order(had: &[String], has: &[String]) -> bool {
    let mut has = has.iter();
    had.iter().all(|label| has.any(|h| h == label))
}

/// Whether every value of a column declared `from` is the same after the server altered it to `to`, in place or by a copy of the table: a type that only got wider.
pub(super) fn keeps_values(from: &str, to: &str) -> bool {
    let (from, to) = (spelled(from), spelled(to));
    let wider = |at: usize| from.arg(at) <= to.arg(at);
    let whole = |t: &Spelled<'_>| t.arg(0).checked_sub(t.arg(1));
    let more_digits = wider(1) && whole(&from) <= whole(&to);
    if let (Some(a), Some(b)) = (from.int_bytes(), to.int_bytes()) {
        return match (from.unsigned, to.unsigned) {
            (true, false) => a < b,
            (false, true) => false,
            (true, true) | (false, false) => a <= b,
        };
    }
    if let (Some((a, text)), Some((b, to_text))) = (from.lob_bytes(), to.lob_bytes()) {
        return a <= b && text == to_text;
    }
    match (&*from.base, &*to.base) {
        ("decimal", "decimal") => more_digits && (from.unsigned || !to.unsigned),
        ("char" | "varchar", "varchar") | ("char", "char") | ("varbinary", "varbinary") => wider(0),
        ("bit", "bit") | ("time", "time") => wider(0),
        ("datetime", "datetime") | ("timestamp", "timestamp") => wider(0),
        ("char" | "varchar", _) => to
            .lob_bytes()
            .is_some_and(|(bytes, text)| text && from.arg(0).checked_mul(4) <= Some(bytes)),
        ("varbinary", _) => to
            .lob_bytes()
            .is_some_and(|(bytes, text)| !text && from.arg(0) <= bytes),
        ("binary", "binary") => from.arg(0) == to.arg(0),
        ("enum", "enum") | ("set", "set") => {
            let labels = |t: &Spelled<'_>| parse_enum_labels(t.text);
            match (labels(&from), labels(&to)) {
                (Ok(had), Ok(has)) if from.base == "set" => in_order(&had, &has),
                (Ok(had), Ok(has)) => had.iter().all(|label| has.contains(label)),
                _ => false,
            }
        }
        ("float", "float") | ("double", "double") => {
            let digits = |t: &Spelled<'_>| t.args.len() > 1;
            let digits_cut = digits(&to) && !(digits(&from) && more_digits);
            !digits_cut && (from.unsigned || !to.unsigned)
        }
        (a, b) => a == b && ["date", "year", "json"].contains(&a),
    }
}

/// What the binary log made of the columns of `table` after the checkpoint of `at`, up to its end now.
pub(super) fn logged(at: &CdcAnchor<'_>, table: TableName<'_>) -> Result<Vec<ColumnAlter>> {
    let Some(checkpoint) = at.checkpoint else {
        return Ok(Vec::new());
    };
    let saved = Position::load(checkpoint)?;
    let path = checkpoint.display().to_string();
    let Some((file, pos)) = MysqlChangeStream::resume_from_checkpoint(saved.as_ref(), &path)?
    else {
        return Ok(Vec::new());
    };
    let mut conn = connect_conn(at.source.url, at.source.tls)?;
    let (schema, name) = table.schema_and_name();
    let mut gathered = Gathered::new(Watched {
        schema: match schema {
            Some(schema) => schema.to_string(),
            None => own_db_on(&mut conn)?,
        },
        table: name.to_string(),
        folds: folds_names_on(&mut conn)?,
    });
    let request = BinlogRequest::new(look_id())
        .with_filename(file.clone().into_bytes())
        .with_pos(pos)
        .with_flags(BinlogDumpFlags::BINLOG_DUMP_NON_BLOCK);
    let log = conn
        .get_binlog_stream(request)
        .map_err(|e| binlog_read_error(e, &file))?;
    for event in log {
        let event = event.map_err(|e| binlog_read_error(e, &file))?;
        if !matches!(event.header().event_type(), Ok(EventType::QUERY_EVENT)) {
            continue;
        }
        let data = event.read_data().or_code(&codes::SOURCE_CDC_UNDECODABLE)?;
        if let Some(EventData::QueryEvent(said)) = data {
            let spelling = Spelling::of_collation(client_collation(said.status_vars_raw()));
            let (sql, _) = lossless_text(said.query_raw(), spelling);
            let (db, _) = lossless_text(said.schema_raw(), Spelling::Utf8);
            gathered.read(&sql, &db, event_mode(&said));
        }
    }
    Ok(gathered.done())
}

#[cfg(test)]
mod tests {
    use crate::mysql::column_alters::{Gathered, Watched, keeps_values};
    use crate::mysql::statement::SqlMode;
    use crate::source::catalog::ColumnAlter;

    /// What the statements, run in the database `d`, make of the table `d.t`.
    fn gathered(statements: &[&str], folds: bool) -> Vec<ColumnAlter> {
        let of = Watched {
            schema: "d".into(),
            table: "t".into(),
            folds,
        };
        let mut gathered = Gathered::new(of);
        for sql in statements {
            gathered.read(sql, "d", SqlMode::default());
        }
        gathered.done()
    }

    /// One statement as `renamed | dropped | added | retyped`.
    fn shown(alter: &ColumnAlter) -> String {
        let pairs = |of: &[(String, String)]| {
            let pairs: Vec<_> = of.iter().map(|(a, b)| format!("{a}>{b}")).collect();
            pairs.join(";")
        };
        let (dropped, added) = (alter.dropped.join(";"), alter.added.join(";"));
        let (renamed, retyped) = (pairs(&alter.renamed), pairs(&alter.retyped));
        format!("{renamed}|{dropped}|{added}|{retyped}")
    }

    /// Every way MySQL spells a change of a column, and the specifications that change none.
    #[test]
    fn a_statement_tells_what_became_of_the_columns() {
        for (sql, want) in [
            ("RENAME COLUMN w TO x", "w>x|||"),
            (
                "RENAME COLUMN `a,b` TO `c``d`, RENAME KEY k TO j",
                "a,b>c`d|||",
            ),
            ("CHANGE w x VARCHAR(9) NOT NULL", "w>x|||x>varchar(9)"),
            (
                "CHANGE COLUMN w w INT(11) UNSIGNED",
                "|||w>int(11) unsigned",
            ),
            ("MODIFY COLUMN w ENUM('a','B') FIRST", "|||w>enum('a','B')"),
            ("MODIFY `w` DECIMAL(10, 2) DEFAULT 1", "|||w>decimal(10,2)"),
            (
                "DROP w, DROP COLUMN v, DROP INDEX i, DROP PRIMARY KEY",
                "|w;v||",
            ),
            ("DROP FOREIGN KEY f, DROP CONSTRAINT c, DROP CHECK k", "|||"),
            ("ADD w INT, ADD COLUMN v INT AFTER w, ADD KEY (w)", "||w;v|"),
            ("ADD (w INT, v ENUM('a,b')), ADD UNIQUE u (w)", "||w;v|"),
            ("ADD COLUMN (`key` INT)", "||key|"),
            ("ADD CONSTRAINT c CHECK (w > 1), ADD FULLTEXT (w)", "|||"),
            ("RENAME TO u, COMMENT 'DROP w', ENGINE=InnoDB", "|||"),
            ("RENAME INDEX a TO b", "|||"),
        ] {
            let told = gathered(&[&format!("ALTER TABLE t {sql}")], false);
            assert_eq!(told.iter().map(shown).collect::<Vec<_>>(), [want], "{sql}");
        }
    }

    /// A definition fills the rows there are by a default when it adds the column, and by what allows no NULL in them whenever it is given.
    #[test]
    fn a_statement_tells_which_columns_it_filled() {
        for (sql, want) in [
            ("ADD c INT", ""),
            ("ADD c INT DEFAULT NULL", ""),
            ("ADD serial INT", ""),
            ("MODIFY serial INT", ""),
            ("CHANGE c serial INT", ""),
            ("ADD c INT NULL DEFAULT NULL COMMENT 'DEFAULT 7'", ""),
            ("ADD c INT UNIQUE KEY CHECK (c IS NOT NULL)", ""),
            ("ADD c INT, ADD COLUMN v INT DEFAULT 7", "v"),
            ("ADD (c INT NOT NULL, v INT, w INT DEFAULT (1 + 2))", "c;w"),
            ("ADD c INT AUTO_INCREMENT UNIQUE", "c"),
            ("ADD c SERIAL", "c"),
            ("ADD c INT KEY", "c"),
            ("ADD c INT PRIMARY KEY", "c"),
            ("ADD c INT AS (k + 1) STORED", "c"),
            ("ADD c INT GENERATED ALWAYS AS (k + 1)", "c"),
            ("MODIFY c INT DEFAULT 7", ""),
            ("MODIFY c INT NOT NULL", "c"),
            ("CHANGE c v INT NOT NULL", "v"),
            ("CHANGE c v INT", ""),
            ("ALTER c SET DEFAULT 7, DROP DEFAULT", ""),
        ] {
            let told = gathered(&[&format!("ALTER TABLE t {sql}")], false);
            let filled: Vec<_> = told.iter().map(|a| a.filled.join(";")).collect();
            assert_eq!(filled, [want], "{sql}");
        }
    }

    /// Only statements about the table count, however it is named.
    #[test]
    fn a_statement_about_another_table_is_not_taken() {
        let told = |sql: &str, folds| gathered(&[sql], folds).len();
        for sql in [
            "ALTER TABLE t DROP w",
            "alter ignore table `d`.`t` drop w",
            "/* x */ ALTER TABLE d.t DROP w",
        ] {
            assert_eq!(told(sql, false), 1, "{sql}");
        }
        for sql in [
            "ALTER TABLE u DROP w",
            "ALTER TABLE e.t DROP w",
            "ALTER VIEW t AS SELECT 1",
            "CREATE TABLE t (w INT)",
            "DROP TABLE t",
            "BEGIN",
        ] {
            assert_eq!(told(sql, false), 0, "{sql}");
        }
        assert_eq!(told("ALTER TABLE T DROP w", false), 0);
        assert_eq!(told("ALTER TABLE T DROP w", true), 1);
    }

    /// What was made of a schema-change tool's copy is taken when the copy takes the table's place, and a column dropped and added there keeps its values.
    #[test]
    fn the_copy_of_a_schema_change_tool_brings_its_statements() {
        let told = |statements: &[&str]| -> Vec<String> {
            gathered(statements, false).iter().map(shown).collect()
        };
        let copy = [
            "CREATE TABLE _t_gho LIKE t",
            "ALTER TABLE _t_gho RENAME COLUMN w TO x",
            "ALTER TABLE _t_gho DROP v, ADD v INT, ADD q INT",
        ];
        assert!(told(&copy).is_empty());
        let mut swapped = copy.to_vec();
        swapped.push("RENAME TABLE t TO _t_del, _t_gho TO t");
        assert_eq!(told(&swapped), ["w>x|||", "||q|"]);
        swapped.insert(3, "CREATE TABLE IF NOT EXISTS _t_gho LIKE t");
        assert!(told(&swapped).is_empty(), "a copy made anew");
        let away = [&copy[..], &["RENAME TABLE _t_gho TO u"]].concat();
        assert!(told(&away).is_empty());
        let renamed = [
            &copy[..],
            &["ALTER TABLE _t_gho RENAME TO u", "RENAME TABLE _t_gho TO t"],
        ];
        assert!(told(&renamed.concat()).is_empty(), "the copy went away");
        let other = ["ALTER TABLE u DROP w", "RENAME TABLE t TO v, u TO t"];
        assert!(told(&other).is_empty(), "no copy of a tool");
    }

    /// A type that only got wider keeps every value; any other change may not.
    #[test]
    fn only_a_wider_type_keeps_every_value() {
        for (from, to) in [
            ("int", "bigint"),
            ("int(11)", "INTEGER"),
            ("tinyint", "smallint"),
            ("smallint", "mediumint"),
            ("mediumint", "int"),
            ("int unsigned", "bigint"),
            ("int unsigned", "bigint unsigned"),
            ("decimal(10,2)", "decimal(12,4)"),
            ("decimal(10,2)", "numeric(10,2)"),
            ("decimal(5,2) unsigned", "decimal(5,2)"),
            ("decimal(10,0)", "dec"),
            ("varchar(10)", "varchar(20)"),
            ("char(10)", "varchar(10)"),
            ("char(3)", "char(4)"),
            ("varchar(10)", "text"),
            ("varchar(63)", "tinytext"),
            ("text", "longtext"),
            ("text", "mediumtext"),
            ("mediumtext", "longtext"),
            ("blob", "mediumblob"),
            ("mediumblob", "longblob"),
            ("blob", "longblob"),
            ("varbinary(8)", "varbinary(9)"),
            ("varbinary(255)", "tinyblob"),
            ("binary(4)", "binary(4)"),
            ("bit(1)", "bit(8)"),
            ("bit(1)", "bit"),
            ("datetime", "datetime(6)"),
            ("timestamp(3)", "timestamp(3)"),
            ("time", "time(3)"),
            ("enum('a','b')", "enum('b','c','a')"),
            ("set('a')", "set('a','b')"),
            ("set('a','c')", "set('a','b','c')"),
            ("double(5,1)", "double"),
            ("double(5,1)", "double(5,1)"),
            ("double(10,2)", "double(12,2)"),
            ("float(10,2)", "float(12,4)"),
            ("float unsigned", "float"),
            ("float", "float(10)"),
            ("json", "json"),
            ("double", "double"),
        ] {
            assert!(keeps_values(from, to), "{from} to {to}");
        }
        for (from, to) in [
            ("bigint", "int"),
            ("int", "int unsigned"),
            ("int unsigned", "int"),
            ("int", "varchar(20)"),
            ("decimal(10,4)", "decimal(10,2)"),
            ("decimal(10,2)", "decimal(10,4)"),
            ("decimal(5,2)", "decimal(5,2) unsigned"),
            ("varchar(20)", "varchar(10)"),
            ("varchar(10)", "char(10)"),
            ("varchar(64)", "tinytext"),
            ("varchar(10)", "blob"),
            ("text", "tinytext"),
            ("text", "blob"),
            ("varbinary(256)", "tinyblob"),
            ("varbinary(8)", "text"),
            ("binary(4)", "binary(8)"),
            ("bit(8)", "bit(1)"),
            ("datetime(6)", "datetime(3)"),
            ("datetime", "timestamp"),
            ("time(3)", "time"),
            ("enum('a','b')", "enum('a')"),
            ("enum('a')", "set('a')"),
            ("set('a','b')", "set('b','a')"),
            ("double", "double(5,1)"),
            ("float(10,2)", "float(5,1)"),
            ("double(10,2)", "double(10,4)"),
            ("float", "float unsigned"),
            ("double", "float"),
            ("date", "datetime"),
        ] {
            assert!(!keeps_values(from, to), "{from} to {to}");
        }
    }
}
