use super::cdc::ReadableColumns;
use crate::error::{ErrorKind, Result, code_of};
use crate::types::{ColumnOverrides, TypeMapping};

/// Why an engine does not answer a catalog question.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unknown {
    /// The catalog holds no entry for the question: a table without a key, a statement the server does not describe, a table the grants hide.
    NotInCatalog,
    /// The engine keeps no catalog of this kind.
    NoSuchCatalog,
}

impl Unknown {
    /// The words a log line gives for the reason.
    pub fn as_str(self) -> &'static str {
        match self {
            Unknown::NotInCatalog => "the catalog holds no entry",
            Unknown::NoSuchCatalog => "the engine keeps no such catalog",
        }
    }
}

/// What an engine says about one catalog question.
#[derive(Debug)]
pub enum CatalogAnswer<T> {
    /// The engine answered.
    Known(T),
    /// The engine does not say, and says why.
    Unknown(Unknown),
    /// The engine stopped on purpose; the error carries its coded refusal.
    Refused(anyhow::Error),
}

impl<T> CatalogAnswer<T> {
    /// The answer of a catalog read: a coded refusal is `Refused`, any other failure stays the read's error.
    pub fn read(read: Result<T>) -> Result<Self> {
        match read {
            Ok(value) => Ok(Self::Known(value)),
            Err(e) => Self::of_failure(e),
        }
    }

    /// [`CatalogAnswer::read`] of a read that may find no entry: `None` is `Unknown` for `reason`.
    pub fn read_present(read: Result<Option<T>>, reason: Unknown) -> Result<Self> {
        match read {
            Ok(value) => Ok(Self::known_or(value, reason)),
            Err(e) => Self::of_failure(e),
        }
    }

    /// A failed read: `Refused` when the engine stopped by a coded refusal, else the failure itself.
    fn of_failure(e: anyhow::Error) -> Result<Self> {
        if code_of(&e).is_some_and(|c| c.kind == ErrorKind::Refusal) {
            Ok(Self::Refused(e))
        } else {
            Err(e)
        }
    }

    /// `Known` for a present value, else `Unknown` for `reason`.
    pub fn known_or(value: Option<T>, reason: Unknown) -> Self {
        value.map_or(Self::Unknown(reason), Self::Known)
    }

    /// The value when the engine answered, `None` when it does not say, the refusal as the error.
    pub fn settle(self) -> Result<Option<T>> {
        match self {
            Self::Known(value) => Ok(Some(value)),
            Self::Unknown(_) => Ok(None),
            Self::Refused(e) => Err(e),
        }
    }

    /// [`CatalogAnswer::settle`], with the type's default for an answer the engine does not give.
    pub fn settle_or_default(self) -> Result<T>
    where
        T: Default,
    {
        self.settle().map(Option::unwrap_or_default)
    }
}

/// The questions check, plan and run put to a source's catalog; every engine answers each one and none has a default.
pub trait Catalog {
    /// The `TypeMapping` of every column of `query`, without fetching rows.
    fn type_mappings(
        &mut self,
        query: &str,
        column_overrides: &ColumnOverrides,
    ) -> Result<Vec<TypeMapping>>;

    /// The primary key columns of `table` in key order.
    fn primary_key(&mut self, table: &str) -> Result<CatalogAnswer<Vec<String>>>;

    /// The columns of `table` this account may read and the `SELECT` naming only them.
    fn readable_columns(&mut self, table: &str) -> Result<CatalogAnswer<ReadableColumns>>;

    /// Whether `column` of `query` may hold NULL, as the server describes the statement.
    fn column_nullable(&mut self, query: &str, column: &str) -> Result<CatalogAnswer<bool>>;

    /// The `datetime2` / `datetimeoffset` / `TIMESTAMP` columns of `table` the catalog declares finer than a microsecond.
    fn finer_than_microsecond_columns(&mut self, table: &str)
    -> Result<CatalogAnswer<Vec<String>>>;

    /// The `timestamp` columns of the result of `query` the engine describes finer than a microsecond.
    fn finer_than_microsecond_in_query(
        &mut self,
        query: &str,
    ) -> Result<CatalogAnswer<Vec<String>>>;

    /// `(column, full native type)` for `table` where the wire metadata lacks widths and labels.
    fn native_column_types(&mut self, table: &str) -> Result<CatalogAnswer<Vec<(String, String)>>>;
}

/// The primary key of `relation` for a record of the run, or `None` when the table has none, the engine does not say, or the read failed (the failure is logged).
pub(crate) fn primary_key_of(
    catalog: &mut dyn Catalog,
    export_name: &str,
    relation: &str,
) -> Option<Vec<String>> {
    match catalog
        .primary_key(relation)
        .and_then(CatalogAnswer::settle)
    {
        Ok(key) => key,
        Err(e) => {
            log::warn!(
                "export '{export_name}': could not read the primary key of `{relation}`: {e:#}"
            );
            None
        }
    }
}

/// The answers of a scriptable catalog: the one fake the offline tests hand a `Source`.
#[cfg(test)]
pub(crate) mod scripted {
    use super::*;
    use crate::config::SourceType;
    use crate::source::{BatchSink, ExportRequest, Source, TableIntrospection};
    use std::collections::HashMap;

    type KeyFn = Box<dyn FnMut(&str) -> Result<CatalogAnswer<Vec<String>>> + Send>;
    type Mappings = Box<dyn FnMut(&str, &ColumnOverrides) -> Result<Vec<TypeMapping>> + Send>;

    /// A catalog that answers from its fields; what is not set is `Unknown(NoSuchCatalog)`.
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
            f: impl FnMut(&str) -> Result<CatalogAnswer<Vec<String>>> + Send + 'static,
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

    fn known_vec(values: &[String], error: &Option<String>) -> Result<CatalogAnswer<Vec<String>>> {
        failure(error)?;
        Ok(CatalogAnswer::Known(values.to_vec()))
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

        fn primary_key(&mut self, table: &str) -> Result<CatalogAnswer<Vec<String>>> {
            if let Some(f) = self.key_with.as_mut() {
                return f(table);
            }
            Ok(CatalogAnswer::Unknown(Unknown::NotInCatalog))
        }

        fn readable_columns(&mut self, table: &str) -> Result<CatalogAnswer<ReadableColumns>> {
            failure(&self.readable_error)?;
            Ok(CatalogAnswer::known_or(
                self.readable.get(table).cloned(),
                Unknown::NotInCatalog,
            ))
        }

        fn column_nullable(&mut self, _query: &str, _column: &str) -> Result<CatalogAnswer<bool>> {
            failure(&self.nullable_error)?;
            Ok(CatalogAnswer::known_or(
                self.nullable,
                Unknown::NotInCatalog,
            ))
        }

        fn finer_than_microsecond_columns(
            &mut self,
            _table: &str,
        ) -> Result<CatalogAnswer<Vec<String>>> {
            known_vec(&self.finer_columns, &None)
        }

        fn finer_than_microsecond_in_query(
            &mut self,
            _query: &str,
        ) -> Result<CatalogAnswer<Vec<String>>> {
            self.finer_in_query_reads += 1;
            known_vec(&self.finer_in_query, &self.finer_in_query_error)
        }

        fn native_column_types(
            &mut self,
            _table: &str,
        ) -> Result<CatalogAnswer<Vec<(String, String)>>> {
            Ok(CatalogAnswer::Known(Vec::new()))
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
    fn a_read_that_returned_is_known() {
        let answer = CatalogAnswer::read(Ok(vec!["id".to_string()])).unwrap();
        assert!(matches!(answer, CatalogAnswer::Known(v) if v == ["id"]));
    }

    #[test]
    fn a_coded_refusal_is_the_refused_answer_and_keeps_its_code_and_text() {
        let answer = CatalogAnswer::<u8>::read(Err(refusal())).unwrap();
        let CatalogAnswer::Refused(e) = answer else {
            panic!("a refusal is the Refused answer");
        };
        assert_eq!(
            code_of(&e).map(|c| c.id),
            Some(codes::SOURCE_SESSION_TIME_ZONE_NOT_APPLIED.id)
        );
        assert!(format!("{e:#}").contains("refused by the server"));
    }

    #[test]
    fn a_failure_that_is_not_a_refusal_stays_the_reads_error() {
        let err = CatalogAnswer::<u8>::read(Err(plain_failure())).unwrap_err();
        assert!(format!("{err:#}").contains("connection reset"));
        let err = CatalogAnswer::<u8>::read_present(Err(plain_failure()), Unknown::NotInCatalog)
            .unwrap_err();
        assert!(format!("{err:#}").contains("connection reset"));
    }

    #[test]
    fn a_failure_with_a_code_that_is_not_a_refusal_stays_the_reads_error() {
        let coded = anyhow::Error::new(crate::error::CodedError::new(
            codes::SOURCE_STATEMENT_TIMEOUT,
            "too slow".to_string(),
        ));
        assert!(CatalogAnswer::<u8>::read(Err(coded)).is_err());
    }

    #[test]
    fn a_present_value_is_known_and_an_absent_one_is_unknown_for_its_reason() {
        assert!(matches!(
            CatalogAnswer::read_present(Ok(Some(1_u8)), Unknown::NotInCatalog).unwrap(),
            CatalogAnswer::Known(1)
        ));
        assert!(matches!(
            CatalogAnswer::<u8>::read_present(Ok(None), Unknown::NoSuchCatalog).unwrap(),
            CatalogAnswer::Unknown(Unknown::NoSuchCatalog)
        ));
        assert!(matches!(
            CatalogAnswer::<u8>::known_or(None, Unknown::NotInCatalog),
            CatalogAnswer::Unknown(Unknown::NotInCatalog)
        ));
        assert!(matches!(
            CatalogAnswer::<u8>::read_present(Err(refusal()), Unknown::NotInCatalog).unwrap(),
            CatalogAnswer::Refused(_)
        ));
    }

    #[test]
    fn settle_gives_the_value_none_or_the_refusal() {
        assert_eq!(CatalogAnswer::Known(7_u8).settle().unwrap(), Some(7));
        assert_eq!(
            CatalogAnswer::<u8>::Unknown(Unknown::NotInCatalog)
                .settle()
                .unwrap(),
            None
        );
        let err = CatalogAnswer::<u8>::Refused(refusal())
            .settle()
            .unwrap_err();
        assert!(code_of(&err).is_some());
    }

    #[test]
    fn settle_or_default_gives_the_default_for_an_unknown_answer_and_the_value_for_a_known_one() {
        assert_eq!(
            CatalogAnswer::<Vec<u8>>::Unknown(Unknown::NoSuchCatalog)
                .settle_or_default()
                .unwrap(),
            Vec::<u8>::new()
        );
        assert_eq!(
            CatalogAnswer::Known(vec![1_u8])
                .settle_or_default()
                .unwrap(),
            vec![1]
        );
        assert!(
            CatalogAnswer::<Vec<u8>>::Refused(refusal())
                .settle_or_default()
                .is_err()
        );
    }

    #[test]
    fn every_unknown_reason_has_its_own_words() {
        assert_ne!(
            Unknown::NotInCatalog.as_str(),
            Unknown::NoSuchCatalog.as_str()
        );
    }

    #[test]
    fn the_primary_key_judge_gives_the_key_and_none_for_everything_else() {
        let mut keyed = ScriptedCatalog::default()
            .key_with(|_| Ok(CatalogAnswer::Known(vec!["id".to_string()])));
        assert_eq!(
            primary_key_of(&mut keyed, "e", "t"),
            Some(vec!["id".to_string()])
        );
        let mut unknown = ScriptedCatalog::default()
            .key_with(|_| Ok(CatalogAnswer::Unknown(Unknown::NotInCatalog)));
        assert_eq!(primary_key_of(&mut unknown, "e", "t"), None);
        let mut refused =
            ScriptedCatalog::default().key_with(|_| Ok(CatalogAnswer::Refused(refusal())));
        assert_eq!(primary_key_of(&mut refused, "e", "t"), None);
        let mut failing = ScriptedCatalog::default().key_with(|_| Err(plain_failure()));
        assert_eq!(primary_key_of(&mut failing, "e", "t"), None);
    }
}
