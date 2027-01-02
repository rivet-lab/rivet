use crate::answer::{Answer, Evidence, Why};
use crate::error::Result;
use crate::source::cdc::ReadableColumns;
use crate::source::cursor_plan::IncrementalCursorPlan;
use crate::sql::{FoundRelation, NamePart, Statement, TableName};
use crate::types::{ColumnOverrides, TypeMapping};

/// Why a column of a query is not free of NULL.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HoldsNull {
    /// It is declared so that it can hold NULL.
    Declared,
    /// A row of the query holds NULL in it now.
    Now,
}

/// A column the source holds a value of in rows its log has no change for.
#[derive(Debug, Clone, PartialEq)]
pub struct Filled {
    pub column: String,
    /// The one value every such row holds, as the stream reads a cell of the column; `None` when they differ or the server does not tell it.
    pub value: Option<crate::source::cdc::value::RivetValue>,
}

/// What is known of a table since a stream last looked at it.
#[derive(Debug, Clone, Copy, Default)]
pub struct Since<'a> {
    /// Whether its rows may stand in another file now.
    pub rewritten: bool,
    /// The added columns a logged statement may have given a value to in the rows there were.
    pub filled: &'a [String],
}

impl Since<'_> {
    /// `told` of the columns `added`, and with no value the ones only the log says were filled.
    pub fn and_logged(&self, mut told: Vec<Filled>, added: &[String]) -> Vec<Filled> {
        for column in added.iter().filter(|c| self.filled.contains(c)) {
            if !told.iter().any(|f| f.column == *column) {
                told.push(Filled {
                    column: column.clone(),
                    value: None,
                });
            }
        }
        told
    }
}

/// What a server's catalog holds of a column under any name, so a rename, a column made again and a rewrite of its values can be told apart.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnMark {
    pub column: String,
    /// The number the catalog gives the column for as long as it lives and never again; `None` where it keeps none and the log tells the columns apart.
    pub number: Option<i64>,
    /// Changes whenever the definition of the column is altered; the column's type where it has no number.
    pub definition: String,
    /// Changes whenever the rows of the table are written anew; whenever the table is altered where its columns have no number.
    pub rows: String,
    /// What tells an altered column from its neighbours; `None` where `definition` alone does.
    pub signs: Option<crate::types::ColumnSigns>,
}

/// What one logged statement made of the columns of a table; every name but those of `added`, `retyped` and `filled` is the one before the statement.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ColumnAlter {
    /// The columns renamed, as (before, after).
    pub renamed: Vec<(String, String)>,
    pub dropped: Vec<String>,
    pub added: Vec<String>,
    /// The columns declared anew, by their name after the statement, each with its type as the statement spells it.
    pub retyped: Vec<(String, String)>,
    /// The columns, by their name after the statement, it may have given a value to in the rows there were (a default, NOT NULL, an identity, a generated value).
    pub filled: Vec<String>,
}

/// A captured table a stream has opened on, named as its catalog is asked.
#[derive(Debug, Clone)]
pub struct CapturedTable {
    pub relation: String,
    /// The columns the account may read under `columns_from: grants`; `None` reads the table whole.
    pub readable: Option<ReadableColumns>,
}

/// What a stream asks of a captured table before it reads a change, each part as the question of its own answers it.
#[derive(Debug, Clone)]
pub struct CapturedFacts {
    /// The answer of [`Catalog::type_mappings`] without overrides; `None` leaves it to the question.
    pub mappings: Option<Vec<TypeMapping>>,
    /// The answer of [`Catalog::column_marks`].
    pub marks: Vec<ColumnMark>,
    /// The answer of [`Catalog::primary_key`].
    pub key: Option<Vec<String>>,
}

/// The answer of a server that tells of the rows of the query itself whether a column of them may hold NULL.
pub fn nullability(nullable: Option<bool>) -> Answer<(), HoldsNull> {
    match nullable {
        Some(false) => Answer::proven((), Evidence::Catalog),
        Some(true) => Answer::refuted(HoldsNull::Declared),
        None => Answer::unknown(Why::NotSaid),
    }
}

/// The first of `columns` whose name, told by `name_of`, is `name`.
pub fn column_named<'a, C, S: AsRef<str>>(
    columns: &'a [C],
    name_of: impl Fn(&'a C) -> S,
    name: &str,
) -> Option<&'a C> {
    columns.iter().find(|c| name_of(c).as_ref() == name)
}

/// What the catalog holds of the column of a relation a query names a column after.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Declared {
    pub nullable: bool,
    /// The relation is a table, so the server holds its NOT NULL over every row.
    pub in_a_table: bool,
}

impl Declared {
    /// The declaration a catalog read returned as one text: `Y` or `N` for nullable, then `T` when the relation is a table.
    pub fn read(answer: Option<&str>) -> Option<Self> {
        let (nullable, relation) = answer?.split_at_checked(1)?;
        Some(Self {
            nullable: nullable == "Y",
            in_a_table: relation == "T",
        })
    }
}

/// The answer of a catalog that holds `declared` of the column a query selects as it is, `same_rows` when the query returns only rows of that relation; a nullable column of any other query is one only if the description, asked by `described`, says so too.
pub fn declared_nullability(
    declared: Option<Declared>,
    same_rows: bool,
    described: impl FnOnce() -> Result<Option<bool>>,
) -> Result<Answer<(), HoldsNull>> {
    let Some(Declared {
        nullable,
        in_a_table,
    }) = declared
    else {
        return Ok(nullability(None));
    };
    if in_a_table && same_rows {
        return Ok(nullability(Some(nullable)));
    }
    Ok(nullability(match nullable {
        true => described()?.filter(|described| *described),
        false => None,
    }))
}

/// The questions check, plan and run put to a source's catalog; every engine answers each one and none has a default.
pub trait Catalog {
    /// The `TypeMapping` of every column of `query`, without fetching rows.
    fn type_mappings(
        &mut self,
        query: &Statement,
        column_overrides: &ColumnOverrides,
    ) -> Result<Vec<TypeMapping>>;

    /// The `TypeMapping` of every column of a run that sends `query` itself; [`Catalog::type_mappings`] answers for one that reads it as a derived table.
    fn statement_mappings(
        &mut self,
        query: &Statement,
        column_overrides: &ColumnOverrides,
    ) -> Result<Vec<TypeMapping>>;

    /// The primary key columns of `table` in key order.
    fn primary_key(&mut self, table: TableName<'_>) -> Result<Option<Vec<String>>>;

    /// The columns of `table` this account may read and the `SELECT` naming only them.
    fn readable_columns(&mut self, table: TableName<'_>) -> Result<Option<ReadableColumns>>;

    /// Whether no row of `query` can hold NULL in `column`, as far as the catalog proves it of the rows of the query and not of a table under it.
    fn column_nullable(&mut self, query: &Statement, column: &str)
    -> Result<Answer<(), HoldsNull>>;

    /// The `datetime2` / `datetimeoffset` / `TIMESTAMP` columns of `table` the catalog declares finer than a microsecond.
    fn finer_than_microsecond_columns(&mut self, table: TableName<'_>) -> Result<Vec<String>>;

    /// The `timestamp` columns of the result of `query` the engine describes finer than a microsecond.
    fn finer_than_microsecond_in_query(&mut self, query: &Statement) -> Result<Vec<String>>;

    /// The refusal a read of `query`, incremental by `cursor` when there is one, meets over the form of the statement or the type of its cursor column.
    fn refuse_read(
        &mut self,
        query: &Statement,
        cursor: Option<&IncrementalCursorPlan>,
    ) -> Result<()>;

    /// `(column, full native type)` for `table` where the wire metadata lacks widths and labels.
    fn native_column_types(&mut self, table: TableName<'_>) -> Result<Vec<(String, String)>>;

    /// The columns among `added` of `table` that may hold a value in a row the log has no change for (a default, an identity, a generated value); an engine whose capture, with `columns_from: grants` when `under_grants`, stops at such a column or logs it answers with an empty list. `since` is what became of the table since the stream last looked.
    fn filled_without_a_change(
        &mut self,
        table: TableName<'_>,
        added: &[String],
        under_grants: bool,
        since: Since<'_>,
    ) -> Result<Vec<Filled>>;

    /// The columns among `added` of `table` that rows older than the column may hold a value of (a default, an identity, a generated value), each with the one value the server keeps for all of them; asked for an export that reads no row twice.
    fn held_by_older_rows(&mut self, table: TableName<'_>, added: &[String])
    -> Result<Vec<Filled>>;

    /// The mark of every column of `table`; an engine whose catalog keeps no number of a column for its whole life, or whose capture tells a replaced one, answers with an empty list, and one whose log tells the alters gives marks without a number.
    fn column_marks(&mut self, table: TableName<'_>) -> Result<Vec<ColumnMark>>;

    /// The relation each name of a CDC stream stands for now, in their order and named for [`Catalog::schemas_of`], `None` for a name that finds none; an engine whose log or capture tells that another table took the name answers with an empty list.
    fn captured_relations(&mut self, captured: &[String]) -> Result<Vec<Option<Vec<NamePart>>>>;

    /// The schema the server finds each name of `relations` (one part or two) in for this login and the number its catalog gives a table, in their order, `None` for a name that finds no relation; an engine whose URL already names what a bare name means answers with an empty list.
    fn schemas_of(&mut self, relations: &[Vec<NamePart>]) -> Result<Vec<Option<FoundRelation>>>;

    /// The facts of all of `tables` in one question, in their order, `None` for a table that must be asked about alone; an engine that has no such question answers with an empty list.
    fn captured_facts(&mut self, tables: &[CapturedTable]) -> Result<Vec<Option<CapturedFacts>>>;
}

/// What the server said of the last statement it described, for the next question about the same statement.
#[derive(Debug)]
pub struct LastDescribed<T>(Option<(String, T)>);

impl<T> Default for LastDescribed<T> {
    fn default() -> Self {
        Self(None)
    }
}

impl<T> LastDescribed<T> {
    /// Keep `described` of `query` for one question.
    pub fn keep(&mut self, query: &str, described: T) {
        self.0 = Some((query.to_string(), described));
    }

    /// What was said of `query`, when it was the last statement described and nobody has asked since.
    pub fn take(&mut self, query: &str) -> Option<T> {
        let kept = self.0.take().filter(|(of, _)| of == query);
        seeded!("cursor-described-again-for-its-nullability", None, kept).map(|(_, said)| said)
    }
}

/// The primary key of `relation` for a record of the run, or `None` when the table has none, the engine does not say, or the read failed (the failure is logged).
pub fn primary_key_of(
    catalog: &mut dyn Catalog,
    export_name: &str,
    relation: TableName<'_>,
) -> Option<Vec<String>> {
    match catalog.primary_key(relation) {
        Ok(key) => key,
        Err(e) => {
            log::warn!(target: "rivet::source::catalog",
                "export '{export_name}': could not read the primary key of `{relation}`: {e:#}"
            );
            None
        }
    }
}

/// The primary key of `table` in key order for a read that must not guess: empty when the table has none or the engine does not say, and a failed read stays the read's error.
pub fn primary_key_or_empty(
    catalog: &mut dyn Catalog,
    table: TableName<'_>,
) -> Result<Vec<String>> {
    catalog.primary_key(table).map(Option::unwrap_or_default)
}

/// The answers of a scriptable catalog: the one fake the offline tests hand a `Source`.
#[cfg(any(test, feature = "testkit"))]
pub(crate) mod scripted;

#[cfg(test)]
mod tests {
    use crate::answer::{Answer, Evidence, No, Why};
    use crate::error::{Result, codes};
    use crate::source::catalog::LastDescribed;
    use crate::source::catalog::scripted::ScriptedCatalog;
    use crate::source::catalog::{
        Catalog, Declared, Filled, HoldsNull, Since, column_named, declared_nullability,
        primary_key_of, primary_key_or_empty,
    };
    use crate::source::cdc::value::RivetValue;
    use crate::sql::TableName;
    use crate::types::ColumnOverrides;

    fn refusal() -> anyhow::Error {
        anyhow::Error::new(crate::error::CodedError::new(
            codes::SOURCE_SESSION_TIME_ZONE_NOT_APPLIED,
            "refused by the server".to_string(),
        ))
    }

    fn plain_failure() -> anyhow::Error {
        test_anyhow!("connection reset")
    }

    /// What the log says was filled joins what the catalog told, once and for the columns asked about.
    #[test]
    fn what_the_log_filled_joins_what_the_catalog_told() {
        let filled = ["a", "b", "z"].map(String::from);
        let of = |column: &str, value: Option<RivetValue>| Filled {
            column: column.to_string(),
            value,
        };
        let since = Since {
            rewritten: false,
            filled: &filled,
        };
        let told = vec![of("a", Some(RivetValue::Int(7)))];
        let added = ["a", "b", "c"].map(String::from);
        let want = [of("a", Some(RivetValue::Int(7))), of("b", None)];
        assert_eq!(since.and_logged(told, &added), want);
    }

    #[test]
    fn the_primary_key_judge_gives_the_key_and_none_for_everything_else() {
        let mut keyed = ScriptedCatalog::default().key_with(|_| Ok(Some(vec!["id".to_string()])));
        assert_eq!(
            primary_key_of(&mut keyed, "e", TableName::written("t")),
            Some(vec!["id".to_string()])
        );
        let mut unknown = ScriptedCatalog::default().key_with(|_| Ok(None));
        assert_eq!(
            primary_key_of(&mut unknown, "e", TableName::written("t")),
            None
        );
        let mut refused = ScriptedCatalog::default().key_with(|_| Err(refusal()));
        assert_eq!(
            primary_key_of(&mut refused, "e", TableName::written("t")),
            None
        );
        let mut failing = ScriptedCatalog::default().key_with(|_| Err(plain_failure()));
        assert_eq!(
            primary_key_of(&mut failing, "e", TableName::written("t")),
            None
        );
    }

    /// A description answers one more question, and only about its own statement.
    #[test]
    fn a_kept_description_answers_the_next_question_about_its_statement_once() {
        let mut last = LastDescribed::default();
        assert_eq!(last.take("a"), None, "nothing was described");
        last.keep("a", 1);
        last.keep("b", 2);
        assert_eq!(last.take("b"), Some(2));
        assert_eq!(last.take("b"), None, "it was asked");
        last.keep("a", 3);
        assert_eq!(last.take("b"), None, "another statement");
        assert_eq!(
            last.take("a"),
            None,
            "a question about another came between"
        );
    }

    #[test]
    fn the_stopping_key_read_gives_the_key_an_empty_key_and_the_reads_own_error() {
        let mut keyed =
            ScriptedCatalog::default().key_with(|_| Ok(Some(vec!["a".into(), "b".into()])));
        assert_eq!(
            primary_key_or_empty(&mut keyed, TableName::written("t")).unwrap(),
            ["a", "b"]
        );
        let mut unknown = ScriptedCatalog::default().key_with(|_| Ok(None));
        assert!(
            primary_key_or_empty(&mut unknown, TableName::written("t"))
                .unwrap()
                .is_empty()
        );
        let mut refused = ScriptedCatalog::default().key_with(|_| Err(refusal()));
        let err = primary_key_or_empty(&mut refused, TableName::written("t"))
            .expect_err("a refusal stops");
        assert_eq!(
            crate::error::code_of(&err),
            Some(codes::SOURCE_SESSION_TIME_ZONE_NOT_APPLIED)
        );
        let mut failing = ScriptedCatalog::default().key_with(|_| Err(plain_failure()));
        let err = primary_key_or_empty(&mut failing, TableName::written("t"))
            .expect_err("a failed read stops");
        assert_eq!(format!("{err:#}"), "connection reset");
    }

    /// A table read as it is answers for the query; any other relation or query proves nothing, and refuses only what its description calls nullable too.
    #[test]
    fn only_a_table_read_as_it_is_proves_its_declaration() {
        let of = |nullable, in_a_table| {
            Some(Declared {
                nullable,
                in_a_table,
            })
        };
        let unasked = || -> Result<Option<bool>> { panic!("described") };
        let read = |told: Result<Answer<(), HoldsNull>>| {
            let settled = told.unwrap().settle(|no| no);
            settled.map(|held| held.evidence())
        };
        let refuted = Err(No::Cause(HoldsNull::Declared));
        let unknown = Err(No::NotKnown(Why::NotSaid));
        let ask = |declared, same_rows| read(declared_nullability(declared, same_rows, unasked));
        assert_eq!(ask(of(false, true), true), Ok(Evidence::Catalog));
        assert_eq!(ask(of(true, true), true), refuted);
        for (declared, same_rows) in [
            (of(false, true), false),
            (of(false, false), true),
            (None, true),
        ] {
            assert_eq!(
                ask(declared, same_rows),
                unknown,
                "{declared:?} {same_rows}"
            );
        }
        let columns = ["a", "b"];
        assert_eq!(column_named(&columns, |c| *c, "b"), Some(&"b"));
        assert_eq!(column_named(&columns, |c| *c, "B"), None);
        assert_eq!(Declared::read(Some("NT")), of(false, true));
        assert_eq!(Declared::read(Some("Y")), of(true, false));
        assert_eq!(Declared::read(Some("")), None);
        for (in_a_table, same_rows) in [(true, false), (false, true)] {
            for (described, want) in [
                (Some(true), &refuted),
                (Some(false), &unknown),
                (None, &unknown),
            ] {
                let got = declared_nullability(of(true, in_a_table), same_rows, || Ok(described));
                assert_eq!(&read(got), want, "{in_a_table} {same_rows} {described:?}");
            }
        }
    }

    #[test]
    fn an_unset_scripted_catalog_answers_what_its_docstring_says() {
        let mut c = ScriptedCatalog::default();
        let no_overrides = ColumnOverrides::default();
        assert!(
            c.type_mappings(&crate::sql::Statement::in_test("select 1"), &no_overrides)
                .unwrap()
                .is_empty()
        );
        assert_eq!(c.primary_key(TableName::written("t")).unwrap(), None);
        assert!(
            c.readable_columns(TableName::written("t"))
                .unwrap()
                .is_none()
        );
        let said = c
            .column_nullable(&crate::sql::Statement::in_test("select 1"), "a")
            .unwrap();
        assert_eq!(said.settle(|no| no), Err(No::NotKnown(Why::NotSaid)));
        assert!(
            c.finer_than_microsecond_columns(TableName::written("t"))
                .unwrap()
                .is_empty()
        );
        assert!(
            c.finer_than_microsecond_in_query(&crate::sql::Statement::in_test("select 1"))
                .unwrap()
                .is_empty()
        );
        assert!(
            c.native_column_types(TableName::written("t"))
                .unwrap()
                .is_empty()
        );
    }
}
