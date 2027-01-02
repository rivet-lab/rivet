use crate::answer::Answer;
use crate::config::SourceType;
use crate::source::catalog::{
    CapturedFacts, CapturedTable, Catalog, ColumnMark, ColumnOverrides, Filled, HoldsNull,
    ReadableColumns, Result, TypeMapping, nullability,
};
use crate::source::{BatchSink, ExportRequest, Source, TableIntrospection};
use crate::sql::TableName;
use crate::types::{EngineTypes, UnreadTypes};
use std::collections::HashMap;

type KeyFn = Box<dyn FnMut(&str) -> Result<Option<Vec<String>>> + Send>;
type Mappings = Box<dyn FnMut(&str, &ColumnOverrides) -> Result<Vec<TypeMapping>> + Send>;

/// What the catalog says, or the text it fails with instead.
#[derive(Default)]
struct Scripted<T> {
    answer: T,
    error: Option<String>,
}

/// What the catalog says of the tables a stream captures.
#[derive(Default)]
struct Captured {
    /// Whether every captured name finds a relation.
    found: bool,
    marks: Vec<ColumnMark>,
    facts: Scripted<Vec<Option<CapturedFacts>>>,
}

/// A catalog that answers from its fields. Unset: `type_mappings` gives no columns; `primary_key`, `readable_columns` and `column_nullable` do not say; `finer_than_microsecond_columns`, `finer_than_microsecond_in_query`, `native_column_types`, `filled_without_a_change`, `column_marks`, `captured_relations` and `captured_facts` give an empty list.
pub struct ScriptedCatalog {
    mappings: Mappings,
    key_with: Option<KeyFn>,
    readable: Scripted<HashMap<String, ReadableColumns>>,
    nullable: Scripted<Option<bool>>,
    finer_columns: Vec<String>,
    filled: Vec<Filled>,
    /// The column a row holds a value in, told only of a table written anew.
    held: Option<String>,
    captured: Captured,
    /// How many times `filled_without_a_change` was asked.
    pub filled_reads: usize,
    finer_in_query: Scripted<Vec<String>>,
    schemas: Scripted<Vec<Option<crate::sql::FoundRelation>>>,
    /// How many times `finer_than_microsecond_in_query` was asked.
    pub finer_in_query_reads: usize,
    /// How many tables each `captured_facts` named.
    pub facts_asked: Vec<usize>,
    /// Every query `type_mappings` was asked, in order.
    pub seen_queries: Vec<String>,
}

impl Default for ScriptedCatalog {
    fn default() -> Self {
        Self {
            mappings: Box::new(|_, _| Ok(Vec::new())),
            key_with: None,
            readable: Scripted::default(),
            nullable: Scripted::default(),
            finer_columns: Vec::new(),
            filled: Vec::new(),
            held: None,
            captured: Captured::default(),
            filled_reads: 0,
            finer_in_query: Scripted::default(),
            schemas: Scripted::default(),
            finer_in_query_reads: 0,
            facts_asked: Vec::new(),
            seen_queries: Vec::new(),
        }
    }
}

impl ScriptedCatalog {
    /// Answer `schemas_of` with `schemas` whatever is asked, each as a server joins it with a table's number, an empty one as no relation.
    pub fn schemas(mut self, schemas: &[&str]) -> Self {
        self.schemas.answer = crate::sql::answers_of(&schemas.join("\u{1f}"));
        self
    }

    /// Answer `column_marks` with `marks`, whatever table is asked: column, number (0 for none), definition and rows.
    pub fn marks(mut self, marks: &[(&str, i64, &str, &str)]) -> Self {
        let mark = |&(column, number, definition, rows): &(&str, i64, &str, &str)| ColumnMark {
            column: column.into(),
            number: (number != 0).then_some(number),
            definition: definition.into(),
            rows: rows.into(),
            signs: None,
        };
        self.captured.marks = marks.iter().map(mark).collect();
        self
    }

    /// Answer every `captured_facts` with `facts`.
    pub fn facts(mut self, facts: Vec<Option<CapturedFacts>>) -> Self {
        self.captured.facts.answer = facts;
        self
    }

    /// Fail every `captured_facts` with `text`.
    pub fn facts_fail(mut self, text: &str) -> Self {
        self.captured.facts.error = Some(text.into());
        self
    }

    /// Fail every `schemas_of` with `text`.
    pub fn schemas_fail(mut self, text: &str) -> Self {
        self.schemas.error = Some(text.into());
        self
    }

    /// Answer every `type_mappings` with the given function.
    pub fn mapping_with(
        mut self,
        f: impl FnMut(&str, &ColumnOverrides) -> Result<Vec<TypeMapping>> + Send + 'static,
    ) -> Self {
        self.mappings = Box::new(f);
        self
    }

    /// Answer every `type_mappings` with `mappings`.
    pub fn mapping(self, mappings: Vec<TypeMapping>) -> Self {
        self.mapping_with(move |_, _| Ok(mappings.clone()))
    }

    /// Refuse every `type_mappings` with `message`.
    pub fn mapping_fails(self, message: &'static str) -> Self {
        self.mapping_with(move |_, _| Err(anyhow::Error::msg(message)))
    }

    /// Answer every `primary_key` with `f`.
    pub fn key_with(
        mut self,
        f: impl FnMut(&str) -> Result<Option<Vec<String>>> + Send + 'static,
    ) -> Self {
        self.key_with = Some(Box::new(f));
        self
    }

    /// The readable columns of `table`.
    pub fn readable(mut self, table: &str, readable: ReadableColumns) -> Self {
        self.readable.answer.insert(table.to_string(), readable);
        self
    }

    /// Fail every `readable_columns` read with `message`.
    #[cfg(test)]
    pub(crate) fn readable_fails(mut self, message: &str) -> Self {
        self.readable.error = Some(message.to_string());
        self
    }

    /// Whether the described column may hold NULL.
    pub fn nullable(mut self, nullable: bool) -> Self {
        self.nullable.answer = Some(nullable);
        self
    }

    /// Fail every `column_nullable` read with `message`.
    pub fn nullable_fails(mut self, message: &str) -> Self {
        self.nullable.error = Some(message.to_string());
        self
    }

    /// The columns the catalog declares finer than a microsecond.
    pub fn finer_columns(mut self, columns: &[&str]) -> Self {
        self.finer_columns = columns.iter().map(ToString::to_string).collect();
        self
    }

    /// `filled_without_a_change` tells `column` of a table whose rows were written anew.
    pub fn held(mut self, column: &str) -> Self {
        self.held = Some(column.to_string());
        self
    }

    /// The columns that may hold a value in a row the log has no change for, each with that value when it is known.
    pub fn filled(
        mut self,
        columns: &[(&str, Option<crate::source::cdc::value::RivetValue>)],
    ) -> Self {
        let filled = |(column, value): &(&str, Option<_>)| Filled {
            column: column.to_string(),
            value: value.clone(),
        };
        self.filled = columns.iter().map(filled).collect();
        self
    }

    /// The columns the engine describes finer than a microsecond for a statement.
    pub fn finer_in_query(mut self, columns: &[&str]) -> Self {
        self.finer_in_query.answer = columns.iter().map(ToString::to_string).collect();
        self
    }

    /// Fail every `finer_than_microsecond_in_query` read with `message`.
    pub fn finer_in_query_fails(mut self, message: &str) -> Self {
        self.finer_in_query.error = Some(message.to_string());
        self
    }

    /// Captured names that each find a table, with these numbers in order.
    pub fn numbers(mut self, numbers: &[Option<&str>]) -> Self {
        self.captured.found = true;
        let found = |n: Option<&str>| {
            Some(crate::sql::FoundRelation {
                schema: "s".into(),
                number: n.map(str::to_string),
                database: None,
            })
        };
        self.schemas.answer = numbers.iter().copied().map(found).collect();
        self
    }
}

/// `Ok` when no failure is scripted, else the scripted message as an error.
fn failure(message: &Option<String>) -> Result<()> {
    message.as_deref().map_or(Ok(()), |m| {
        let text = m.to_string();
        Err(anyhow::Error::msg(text))
    })
}

impl Catalog for ScriptedCatalog {
    fn type_mappings(
        &mut self,
        query: &crate::sql::Statement,
        column_overrides: &ColumnOverrides,
    ) -> Result<Vec<TypeMapping>> {
        self.seen_queries.push(query.to_string());
        (self.mappings)(query, column_overrides)
    }

    fn statement_mappings(
        &mut self,
        query: &crate::sql::Statement,
        column_overrides: &ColumnOverrides,
    ) -> Result<Vec<TypeMapping>> {
        self.type_mappings(query, column_overrides)
    }

    fn primary_key(&mut self, table: TableName<'_>) -> Result<Option<Vec<String>>> {
        if let Some(f) = self.key_with.as_mut() {
            return f(table.as_written());
        }
        Ok(None)
    }

    fn readable_columns(&mut self, table: TableName<'_>) -> Result<Option<ReadableColumns>> {
        failure(&self.readable.error)?;
        Ok(self.readable.answer.get(table.as_written()).cloned())
    }

    fn column_nullable(
        &mut self,
        _query: &crate::sql::Statement,
        _column: &str,
    ) -> Result<Answer<(), HoldsNull>> {
        failure(&self.nullable.error)?;
        Ok(nullability(self.nullable.answer))
    }

    fn finer_than_microsecond_columns(&mut self, _table: TableName<'_>) -> Result<Vec<String>> {
        Ok(self.finer_columns.clone())
    }

    fn finer_than_microsecond_in_query(
        &mut self,
        _query: &crate::sql::Statement,
    ) -> Result<Vec<String>> {
        self.finer_in_query_reads += 1;
        failure(&self.finer_in_query.error)?;
        Ok(self.finer_in_query.answer.clone())
    }

    fn refuse_read(
        &mut self,
        _query: &crate::sql::Statement,
        _cursor: Option<&crate::source::cursor_plan::IncrementalCursorPlan>,
    ) -> Result<()> {
        Ok(())
    }

    fn native_column_types(&mut self, _table: TableName<'_>) -> Result<Vec<(String, String)>> {
        Ok(Vec::new())
    }

    fn filled_without_a_change(
        &mut self,
        _table: TableName<'_>,
        added: &[String],
        _under_grants: bool,
        since: crate::source::catalog::Since<'_>,
    ) -> Result<Vec<Filled>> {
        self.filled_reads += 1;
        let asked = |f: &&Filled| added.contains(&f.column);
        let held = self
            .held
            .iter()
            .filter(|c| since.rewritten && added.contains(c));
        let held = held.map(|column| Filled {
            column: column.clone(),
            value: None,
        });
        let told = self.filled.iter().filter(asked).cloned().chain(held);
        let told = told.collect();
        Ok(since.and_logged(told, added))
    }

    fn held_by_older_rows(
        &mut self,
        table: TableName<'_>,
        added: &[String],
    ) -> Result<Vec<Filled>> {
        self.filled_without_a_change(
            table,
            added,
            false,
            crate::source::catalog::Since::default(),
        )
    }

    fn column_marks(&mut self, _table: TableName<'_>) -> Result<Vec<ColumnMark>> {
        Ok(self.captured.marks.clone())
    }

    fn captured_relations(
        &mut self,
        captured: &[String],
    ) -> Result<Vec<Option<Vec<crate::sql::NamePart>>>> {
        let named = |c: &String| {
            Some(vec![crate::sql::NamePart {
                name: c.clone(),
                quoted: true,
            }])
        };
        Ok(match self.captured.found {
            true => captured.iter().map(named).collect(),
            false => Vec::new(),
        })
    }

    fn schemas_of(
        &mut self,
        _relations: &[Vec<crate::sql::NamePart>],
    ) -> Result<Vec<Option<crate::sql::FoundRelation>>> {
        failure(&self.schemas.error)?;
        Ok(self.schemas.answer.clone())
    }

    fn captured_facts(&mut self, tables: &[CapturedTable]) -> Result<Vec<Option<CapturedFacts>>> {
        self.facts_asked.push(tables.len());
        failure(&self.captured.facts.error)?;
        Ok(self.captured.facts.answer.clone())
    }
}
type ExportFn = Box<dyn FnMut(&ExportRequest<'_>, &mut dyn BatchSink) -> Result<()> + Send>;
type ScalarFn = Box<dyn FnMut(&str) -> Result<Option<String>> + Send>;
type IntrospectFn = Box<dyn FnMut(&str) -> Result<TableIntrospection> + Send>;
type SlotFn = Box<dyn FnMut(&str) -> Result<bool> + Send>;
type RefuseFn = Box<dyn FnMut(&str) -> Result<()> + Send>;
type PressureFn = Box<dyn FnMut() -> Option<u64> + Send>;
type HarmFn = Box<dyn FnMut() -> Option<Vec<(String, i64)>> + Send>;

/// The one scriptable `Source` of the offline tests: a catalog and a closure for each other step.
pub struct ScriptedSource {
    pub catalog: ScriptedCatalog,
    types: &'static dyn EngineTypes,
    export: ExportFn,
    scalar: ScalarFn,
    introspect: Option<IntrospectFn>,
    slot: Option<SlotFn>,
    /// Answers every renewal; told whether the server is to be asked.
    pub renew: Box<dyn FnMut(bool) -> bool + Send>,
    /// The engine's own key sampler, for a source SQL cannot seek.
    pub sampler: Option<Box<dyn crate::source::KeySampler + Send>>,
    pressure: Option<PressureFn>,
    harm: Option<HarmFn>,
    unstreamable: Option<RefuseFn>,
    context: Option<String>,
    /// Every SQL string the scalar probe was asked, in order.
    pub seen_sql: Vec<String>,
    /// The statement timeout of every scalar read, in order; `None` for a read with no timeout.
    pub seen_timeouts: Vec<Option<u64>>,
    /// The limits the source was given last.
    pub seen_limits: Option<crate::tuning::StatementLimits>,
    /// Answers every [`Source::limit_statements`].
    pub limited: Box<dyn FnMut() -> Result<()> + Send>,
    expire_at: Option<usize>,
}

impl Default for ScriptedSource {
    fn default() -> Self {
        Self {
            catalog: ScriptedCatalog::default(),
            types: &UnreadTypes(SourceType::Mongo),
            export: Box::new(|_, _| {
                let text = "the scripted source has no export";
                Err(anyhow::Error::msg(text))
            }),
            scalar: Box::new(|_| Ok(None)),
            introspect: None,
            slot: None,
            sampler: None,
            pressure: None,
            harm: None,
            unstreamable: None,
            context: None,
            seen_sql: Vec::new(),
            seen_timeouts: Vec::new(),
            seen_limits: None,
            limited: Box::new(|| Ok(())),
            expire_at: None,
            renew: Box::new(|_| true),
        }
    }
}

impl ScriptedSource {
    /// A source answering from `catalog`.
    pub fn over(catalog: ScriptedCatalog) -> Self {
        Self {
            catalog,
            ..Self::default()
        }
    }

    /// The engine type facts the source reports.
    pub fn typed(mut self, types: &'static dyn EngineTypes) -> Self {
        self.types = types;
        self
    }

    /// Run `f` for every export.
    pub fn export_with(
        mut self,
        f: impl FnMut(&ExportRequest<'_>, &mut dyn BatchSink) -> Result<()> + Send + 'static,
    ) -> Self {
        self.export = Box::new(f);
        self
    }

    /// Export nothing, successfully.
    pub fn exports_nothing(self) -> Self {
        self.export_with(|_, _| Ok(()))
    }

    /// Answer every `query_scalar` with `f`.
    pub fn scalar_with(
        mut self,
        f: impl FnMut(&str) -> Result<Option<String>> + Send + 'static,
    ) -> Self {
        self.scalar = Box::new(f);
        self
    }

    /// Answer every chunk-planning probe with `f`.
    pub fn introspect_with(
        mut self,
        f: impl FnMut(&str) -> Result<TableIntrospection> + Send + 'static,
    ) -> Self {
        self.introspect = Some(Box::new(f));
        self
    }

    /// Answer every replication-slot question with `f`.
    pub fn slot_with(mut self, f: impl FnMut(&str) -> Result<bool> + Send + 'static) -> Self {
        self.slot = Some(Box::new(f));
        self
    }

    /// Answer every governor pressure sample with `f`.
    pub fn pressure_with(mut self, f: impl FnMut() -> Option<u64> + Send + 'static) -> Self {
        self.pressure = Some(Box::new(f));
        self
    }

    /// Answer every source-harm counter snapshot with `f`.
    pub fn harm_with(
        mut self,
        f: impl FnMut() -> Option<Vec<(String, i64)>> + Send + 'static,
    ) -> Self {
        self.harm = Some(Box::new(f));
        self
    }

    /// Answer every question whether the change stream captures a table with `f`.
    pub fn unstreamable_with(mut self, f: impl FnMut(&str) -> Result<()> + Send + 'static) -> Self {
        self.unstreamable = Some(Box::new(f));
        self
    }

    /// Cancel the `nth` scalar read (counted from 0) that carries a statement timeout.
    pub fn expiring(mut self, nth: Option<usize>) -> Self {
        self.expire_at = nth;
        self
    }

    /// The server-context JSON the source reports.
    pub fn context(mut self, json: &str) -> Self {
        self.context = Some(json.to_string());
        self
    }
}

impl Source for ScriptedSource {
    fn limit_statements(&mut self, limits: crate::tuning::StatementLimits) -> Result<()> {
        self.seen_limits = Some(limits);
        (self.limited)()
    }

    fn pin_incarnation(&mut self, _collection: &str, _incarnation: &str) {}

    fn key_sampler(&mut self) -> Option<&mut dyn crate::source::KeySampler> {
        match &mut self.sampler {
            Some(sampler) => Some(sampler.as_mut()),
            None => None,
        }
    }

    fn types(&self) -> &'static dyn EngineTypes {
        self.types
    }

    fn catalog(&mut self) -> &mut dyn Catalog {
        &mut self.catalog
    }

    fn export(&mut self, request: &ExportRequest<'_>, sink: &mut dyn BatchSink) -> Result<()> {
        let finer = crate::source::Finer {
            timestamps: self.catalog.finer_in_query.answer.clone(),
            times: Vec::new(),
        };
        let mappings = std::cell::RefCell::new(&mut self.catalog.mappings);
        request.tell(
            &|declared| (*mappings.borrow_mut())(request.query, declared),
            Some(finer),
        )?;
        (self.export)(request, sink)
    }

    fn query_scalar(&mut self, sql: &crate::sql::Statement) -> Result<Option<String>> {
        if let Some(limits) = self.seen_limits {
            return self.query_scalar_within(sql, limits.question_timeout_s);
        }
        self.seen_timeouts.push(None);
        self.seen_sql.push(sql.to_string());
        (self.scalar)(sql)
    }

    fn query_scalar_within(
        &mut self,
        sql: &crate::sql::Statement,
        seconds: u64,
    ) -> Result<Option<String>> {
        let nth = self.seen_timeouts.len();
        self.seen_timeouts.push(Some(seconds));
        if self.expire_at == Some(nth) {
            return Err(crate::error::StatementDurationTimeout::mssql(seconds).into());
        }
        self.seen_sql.push(sql.to_string());
        (self.scalar)(sql)
    }

    fn introspect_for_chunking(&mut self, table: TableName<'_>) -> Result<TableIntrospection> {
        match self.introspect.as_mut() {
            Some(f) => f(table.as_written()),
            None => crate::rivet_bail!(
                crate::error::codes::CONFIG_SOURCE_MODE_UNSUPPORTED,
                "chunked mode is not supported for this source"
            ),
        }
    }

    fn renew(&mut self, ask: bool) -> bool {
        (self.renew)(ask)
    }

    fn replication_slot_exists(&mut self, slot: &str) -> Result<bool> {
        match self.slot.as_mut() {
            Some(f) => f(slot),
            None => crate::rivet_bail!(
                crate::error::codes::CONFIG_SOURCE_MODE_UNSUPPORTED,
                "replication slots are not supported for this source"
            ),
        }
    }

    fn refuse_unstreamable(&mut self, table: TableName<'_>) -> Result<()> {
        match self.unstreamable.as_mut() {
            Some(f) => f(table.as_written()),
            None => Ok(()),
        }
    }

    fn sample_governor_pressure(&mut self) -> Option<u64> {
        self.pressure.as_mut().and_then(|f| f())
    }

    fn harm_counters(&mut self) -> Option<Vec<(String, i64)>> {
        self.harm.as_mut().and_then(|f| f())
    }

    fn server_context(&mut self) -> Option<String> {
        self.context.clone()
    }
}
