use super::cdc::ReadableColumns;
use crate::error::Result;
use crate::types::{ColumnOverrides, TypeMapping};

/// The questions check, plan and run put to a source's catalog; every engine answers each one and none has a default.
pub trait Catalog {
    /// The `TypeMapping` of every column of `query`, without fetching rows.
    fn type_mappings(
        &mut self,
        query: &str,
        column_overrides: &ColumnOverrides,
    ) -> Result<Vec<TypeMapping>>;

    /// The primary key columns of `table` in key order.
    fn primary_key(&mut self, table: &str) -> Result<Option<Vec<String>>>;

    /// The columns of `table` this account may read and the `SELECT` naming only them.
    fn readable_columns(&mut self, table: &str) -> Result<Option<ReadableColumns>>;

    /// Whether `column` of `query` may hold NULL, as the server describes the statement.
    fn column_nullable(&mut self, query: &str, column: &str) -> Result<Option<bool>>;

    /// The `datetime2` / `datetimeoffset` / `TIMESTAMP` columns of `table` the catalog declares finer than a microsecond.
    fn finer_than_microsecond_columns(&mut self, table: &str) -> Result<Vec<String>>;

    /// The `timestamp` columns of the result of `query` the engine describes finer than a microsecond.
    fn finer_than_microsecond_in_query(&mut self, query: &str) -> Result<Vec<String>>;

    /// `(column, full native type)` for `table` where the wire metadata lacks widths and labels.
    fn native_column_types(&mut self, table: &str) -> Result<Vec<(String, String)>>;
}

/// The primary key of `relation` for a record of the run, or `None` when the table has none, the engine does not say, or the read failed (the failure is logged).
pub(crate) fn primary_key_of(
    catalog: &mut dyn Catalog,
    export_name: &str,
    relation: &str,
) -> Option<Vec<String>> {
    match catalog.primary_key(relation) {
        Ok(key) => key,
        Err(e) => {
            log::warn!(
                "export '{export_name}': could not read the primary key of `{relation}`: {e:#}"
            );
            None
        }
    }
}

/// The primary key of `table` in key order for a read that must not guess: empty when the table has none or the engine does not say, and a failed read stays the read's error.
pub(crate) fn primary_key_or_empty(catalog: &mut dyn Catalog, table: &str) -> Result<Vec<String>> {
    catalog.primary_key(table).map(Option::unwrap_or_default)
}

/// The answers of a scriptable catalog: the one fake the offline tests hand a `Source`.
#[cfg(test)]
pub(crate) mod scripted {
    use super::*;
    use crate::config::SourceType;
    use crate::source::{BatchSink, ExportRequest, Source, TableIntrospection};
    use std::collections::HashMap;

    type KeyFn = Box<dyn FnMut(&str) -> Result<Option<Vec<String>>> + Send>;
    type Mappings = Box<dyn FnMut(&str, &ColumnOverrides) -> Result<Vec<TypeMapping>> + Send>;

    /// A catalog that answers from its fields. Unset: `type_mappings` gives no columns; `primary_key`, `readable_columns` and `column_nullable` do not say (`None`); `finer_than_microsecond_columns`, `finer_than_microsecond_in_query` and `native_column_types` give an empty list.
    pub(crate) struct ScriptedCatalog {
        mappings: Mappings,
        key_with: Option<KeyFn>,
        readable: HashMap<String, ReadableColumns>,
        readable_error: Option<String>,
        nullable: Option<bool>,
        nullable_error: Option<String>,
        finer_columns: Vec<String>,
        finer_in_query: Vec<String>,
        finer_in_query_error: Option<String>,
        /// How many times `finer_than_microsecond_in_query` was asked.
        pub(crate) finer_in_query_reads: usize,
        /// Every query `type_mappings` was asked, in order.
        pub(crate) seen_queries: Vec<String>,
    }

    impl Default for ScriptedCatalog {
        fn default() -> Self {
            Self {
                mappings: Box::new(|_, _| Ok(Vec::new())),
                key_with: None,
                readable: HashMap::new(),
                readable_error: None,
                nullable: None,
                nullable_error: None,
                finer_columns: Vec::new(),
                finer_in_query: Vec::new(),
                finer_in_query_error: None,
                finer_in_query_reads: 0,
                seen_queries: Vec::new(),
            }
        }
    }

    impl ScriptedCatalog {
        /// Answer every `type_mappings` with the given function.
        pub(crate) fn mapping_with(
            mut self,
            f: impl FnMut(&str, &ColumnOverrides) -> Result<Vec<TypeMapping>> + Send + 'static,
        ) -> Self {
            self.mappings = Box::new(f);
            self
        }

        /// Answer every `type_mappings` with `mappings`.
        pub(crate) fn mapping(self, mappings: Vec<TypeMapping>) -> Self {
            self.mapping_with(move |_, _| Ok(mappings.clone()))
        }

        /// Refuse every `type_mappings` with `message`.
        pub(crate) fn mapping_fails(self, message: &'static str) -> Self {
            self.mapping_with(move |_, _| Err(anyhow::anyhow!(message)))
        }

        /// Answer every `primary_key` with `f`.
        pub(crate) fn key_with(
            mut self,
            f: impl FnMut(&str) -> Result<Option<Vec<String>>> + Send + 'static,
        ) -> Self {
            self.key_with = Some(Box::new(f));
            self
        }

        /// The readable columns of `table`.
        pub(crate) fn readable(mut self, table: &str, readable: ReadableColumns) -> Self {
            self.readable.insert(table.to_string(), readable);
            self
        }

        /// Fail every `readable_columns` read with `message`.
        pub(crate) fn readable_fails(mut self, message: &str) -> Self {
            self.readable_error = Some(message.to_string());
            self
        }

        /// Whether the described column may hold NULL.
        pub(crate) fn nullable(mut self, nullable: bool) -> Self {
            self.nullable = Some(nullable);
            self
        }

        /// Fail every `column_nullable` read with `message`.
        pub(crate) fn nullable_fails(mut self, message: &str) -> Self {
            self.nullable_error = Some(message.to_string());
            self
        }

        /// The columns the catalog declares finer than a microsecond.
        pub(crate) fn finer_columns(mut self, columns: &[&str]) -> Self {
            self.finer_columns = columns.iter().map(ToString::to_string).collect();
            self
        }

        /// The columns the engine describes finer than a microsecond for a statement.
        pub(crate) fn finer_in_query(mut self, columns: &[&str]) -> Self {
            self.finer_in_query = columns.iter().map(ToString::to_string).collect();
            self
        }

        /// Fail every `finer_than_microsecond_in_query` read with `message`.
        pub(crate) fn finer_in_query_fails(mut self, message: &str) -> Self {
            self.finer_in_query_error = Some(message.to_string());
            self
        }
    }

    fn failure(message: &Option<String>) -> Result<()> {
        message
            .as_deref()
            .map_or(Ok(()), |m| Err(anyhow::anyhow!("{m}")))
    }

    impl Catalog for ScriptedCatalog {
        fn type_mappings(
            &mut self,
            query: &str,
            column_overrides: &ColumnOverrides,
        ) -> Result<Vec<TypeMapping>> {
            self.seen_queries.push(query.to_string());
            (self.mappings)(query, column_overrides)
        }

        fn primary_key(&mut self, table: &str) -> Result<Option<Vec<String>>> {
            if let Some(f) = self.key_with.as_mut() {
                return f(table);
            }
            Ok(None)
        }

        fn readable_columns(&mut self, table: &str) -> Result<Option<ReadableColumns>> {
            failure(&self.readable_error)?;
            Ok(self.readable.get(table).cloned())
        }

        fn column_nullable(&mut self, _query: &str, _column: &str) -> Result<Option<bool>> {
            failure(&self.nullable_error)?;
            Ok(self.nullable)
        }

        fn finer_than_microsecond_columns(&mut self, _table: &str) -> Result<Vec<String>> {
            Ok(self.finer_columns.clone())
        }

        fn finer_than_microsecond_in_query(&mut self, _query: &str) -> Result<Vec<String>> {
            self.finer_in_query_reads += 1;
            failure(&self.finer_in_query_error)?;
            Ok(self.finer_in_query.clone())
        }

        fn native_column_types(&mut self, _table: &str) -> Result<Vec<(String, String)>> {
            Ok(Vec::new())
        }
    }
    type ExportFn = Box<dyn FnMut(&ExportRequest<'_>, &mut dyn BatchSink) -> Result<()> + Send>;
    type ScalarFn = Box<dyn FnMut(&str) -> Result<Option<String>> + Send>;
    type IntrospectFn = Box<dyn FnMut(&str) -> Result<TableIntrospection> + Send>;
    type SlotFn = Box<dyn FnMut(&str) -> Result<bool> + Send>;
    type RefuseFn = Box<dyn FnMut(&str) -> Result<()> + Send>;
    type PressureFn = Box<dyn FnMut() -> Option<u64> + Send>;

    /// The one scriptable `Source` of the offline tests: a catalog and a closure for each other step.
    pub(crate) struct ScriptedSource {
        pub(crate) catalog: ScriptedCatalog,
        engine: Option<SourceType>,
        export: ExportFn,
        scalar: ScalarFn,
        introspect: Option<IntrospectFn>,
        slot: Option<SlotFn>,
        pressure: Option<PressureFn>,
        unstreamable: Option<RefuseFn>,
        context: Option<String>,
        /// Every SQL string the scalar probe was asked, in order.
        pub(crate) seen_sql: Vec<String>,
        /// The statement timeout of every scalar read, in order; `None` for a read with no timeout.
        pub(crate) seen_timeouts: Vec<Option<u64>>,
        expire_at: Option<usize>,
    }

    impl Default for ScriptedSource {
        fn default() -> Self {
            Self {
                catalog: ScriptedCatalog::default(),
                engine: None,
                export: Box::new(|_, _| Err(anyhow::anyhow!("the scripted source has no export"))),
                scalar: Box::new(|_| Ok(None)),
                introspect: None,
                slot: None,
                pressure: None,
                unstreamable: None,
                context: None,
                seen_sql: Vec::new(),
                seen_timeouts: Vec::new(),
                expire_at: None,
            }
        }
    }

    impl ScriptedSource {
        /// A source answering from `catalog`.
        pub(crate) fn over(catalog: ScriptedCatalog) -> Self {
            Self {
                catalog,
                ..Self::default()
            }
        }

        /// The engine the source reports.
        pub(crate) fn engine(mut self, engine: SourceType) -> Self {
            self.engine = Some(engine);
            self
        }

        /// Run `f` for every export.
        pub(crate) fn export_with(
            mut self,
            f: impl FnMut(&ExportRequest<'_>, &mut dyn BatchSink) -> Result<()> + Send + 'static,
        ) -> Self {
            self.export = Box::new(f);
            self
        }

        /// Export nothing, successfully.
        pub(crate) fn exports_nothing(self) -> Self {
            self.export_with(|_, _| Ok(()))
        }

        /// Answer every `query_scalar` with `f`.
        pub(crate) fn scalar_with(
            mut self,
            f: impl FnMut(&str) -> Result<Option<String>> + Send + 'static,
        ) -> Self {
            self.scalar = Box::new(f);
            self
        }

        /// Answer every chunk-planning probe with `f`.
        pub(crate) fn introspect_with(
            mut self,
            f: impl FnMut(&str) -> Result<TableIntrospection> + Send + 'static,
        ) -> Self {
            self.introspect = Some(Box::new(f));
            self
        }

        /// Answer every replication-slot question with `f`.
        pub(crate) fn slot_with(
            mut self,
            f: impl FnMut(&str) -> Result<bool> + Send + 'static,
        ) -> Self {
            self.slot = Some(Box::new(f));
            self
        }

        /// Answer every governor pressure sample with `f`.
        pub(crate) fn pressure_with(
            mut self,
            f: impl FnMut() -> Option<u64> + Send + 'static,
        ) -> Self {
            self.pressure = Some(Box::new(f));
            self
        }

        /// Answer every question whether the change stream captures a table with `f`.
        pub(crate) fn unstreamable_with(
            mut self,
            f: impl FnMut(&str) -> Result<()> + Send + 'static,
        ) -> Self {
            self.unstreamable = Some(Box::new(f));
            self
        }

        /// Cancel the `nth` scalar read (counted from 0) that carries a statement timeout.
        pub(crate) fn expiring(mut self, nth: Option<usize>) -> Self {
            self.expire_at = nth;
            self
        }

        /// The server-context JSON the source reports.
        pub(crate) fn context(mut self, json: &str) -> Self {
            self.context = Some(json.to_string());
            self
        }
    }

    impl Source for ScriptedSource {
        /// No sampler of its own: its parallel keyset ranges are sampled by SQL seeks.
        fn key_sampler(&mut self) -> Option<&mut dyn crate::source::KeySampler> {
            None
        }

        fn source_type(&self) -> Option<SourceType> {
            self.engine
        }

        fn catalog(&mut self) -> &mut dyn Catalog {
            &mut self.catalog
        }

        fn export(&mut self, request: &ExportRequest<'_>, sink: &mut dyn BatchSink) -> Result<()> {
            (self.export)(request, sink)
        }

        fn query_scalar(&mut self, sql: &str) -> Result<Option<String>> {
            self.seen_timeouts.push(None);
            self.seen_sql.push(sql.to_string());
            (self.scalar)(sql)
        }

        fn query_scalar_within(&mut self, sql: &str, seconds: u64) -> Result<Option<String>> {
            let nth = self.seen_timeouts.len();
            self.seen_timeouts.push(Some(seconds));
            if self.expire_at == Some(nth) {
                return Err(crate::source::StatementDurationTimeout::mssql(seconds).into());
            }
            self.seen_sql.push(sql.to_string());
            (self.scalar)(sql)
        }

        fn introspect_for_chunking(&mut self, table: &str) -> Result<TableIntrospection> {
            match self.introspect.as_mut() {
                Some(f) => f(table),
                None => crate::rivet_bail!(
                    crate::error::codes::CONFIG_SOURCE_MODE_UNSUPPORTED,
                    "chunked mode is not supported for this source"
                ),
            }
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

        fn refuse_unstreamable(&mut self, table: &str) -> Result<()> {
            match self.unstreamable.as_mut() {
                Some(f) => f(table),
                None => Ok(()),
            }
        }

        fn sample_governor_pressure(&mut self) -> Option<u64> {
            self.pressure.as_mut().and_then(|f| f())
        }

        fn harm_counters(&mut self) -> Option<Vec<(String, i64)>> {
            None
        }

        fn server_context(&mut self) -> Option<String> {
            self.context.clone()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::scripted::ScriptedCatalog;
    use super::*;
    use crate::error::codes;

    fn refusal() -> anyhow::Error {
        anyhow::Error::new(crate::error::CodedError::new(
            codes::SOURCE_SESSION_TIME_ZONE_NOT_APPLIED,
            "refused by the server".to_string(),
        ))
    }

    fn plain_failure() -> anyhow::Error {
        anyhow::anyhow!("connection reset")
    }

    #[test]
    fn the_primary_key_judge_gives_the_key_and_none_for_everything_else() {
        let mut keyed = ScriptedCatalog::default().key_with(|_| Ok(Some(vec!["id".to_string()])));
        assert_eq!(
            primary_key_of(&mut keyed, "e", "t"),
            Some(vec!["id".to_string()])
        );
        let mut unknown = ScriptedCatalog::default().key_with(|_| Ok(None));
        assert_eq!(primary_key_of(&mut unknown, "e", "t"), None);
        let mut refused = ScriptedCatalog::default().key_with(|_| Err(refusal()));
        assert_eq!(primary_key_of(&mut refused, "e", "t"), None);
        let mut failing = ScriptedCatalog::default().key_with(|_| Err(plain_failure()));
        assert_eq!(primary_key_of(&mut failing, "e", "t"), None);
    }

    #[test]
    fn the_stopping_key_read_gives_the_key_an_empty_key_and_the_reads_own_error() {
        let mut keyed =
            ScriptedCatalog::default().key_with(|_| Ok(Some(vec!["a".into(), "b".into()])));
        assert_eq!(primary_key_or_empty(&mut keyed, "t").unwrap(), ["a", "b"]);
        let mut unknown = ScriptedCatalog::default().key_with(|_| Ok(None));
        assert!(primary_key_or_empty(&mut unknown, "t").unwrap().is_empty());
        let mut refused = ScriptedCatalog::default().key_with(|_| Err(refusal()));
        let err = primary_key_or_empty(&mut refused, "t").expect_err("a refusal stops");
        assert_eq!(
            crate::error::code_of(&err),
            Some(codes::SOURCE_SESSION_TIME_ZONE_NOT_APPLIED)
        );
        let mut failing = ScriptedCatalog::default().key_with(|_| Err(plain_failure()));
        let err = primary_key_or_empty(&mut failing, "t").expect_err("a failed read stops");
        assert_eq!(format!("{err:#}"), "connection reset");
    }

    #[test]
    fn an_unset_scripted_catalog_answers_what_its_docstring_says() {
        let mut c = ScriptedCatalog::default();
        let no_overrides = ColumnOverrides::default();
        assert!(
            c.type_mappings("select 1", &no_overrides)
                .unwrap()
                .is_empty()
        );
        assert_eq!(c.primary_key("t").unwrap(), None);
        assert!(c.readable_columns("t").unwrap().is_none());
        assert_eq!(c.column_nullable("select 1", "a").unwrap(), None);
        assert!(c.finer_than_microsecond_columns("t").unwrap().is_empty());
        assert!(
            c.finer_than_microsecond_in_query("select 1")
                .unwrap()
                .is_empty()
        );
        assert!(c.native_column_types("t").unwrap().is_empty());
    }
}
