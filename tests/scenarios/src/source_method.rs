//! The rows of the source-conformance matrix: a row per method of the `Source` and `Catalog` traits, from the one list the recording source of the live cells is written from.

use rivet::config::SourceType;

/// The file of the one body every cell runs.
pub const FILE: &str = "tests/live/live_source_conformance.rs";

/// The one body every cell runs, over the engine and the method.
pub const BODY: &str = "a_source_answers";

/// Hands `$then` every method of `Source` but `catalog`, then every method of `Catalog`: its variant, what it must answer and its signature.
#[macro_export]
macro_rules! source_methods {
    ($then:ident) => {
        $then! {
            Source {
                Types: "types names the engine the source reads"
                    => fn types(&self) -> &'static dyn EngineTypes;
                Export: "export hands the sink every row once under the query's columns, and no row for an empty result"
                    => fn export(&mut self, request: &ExportRequest<'_>, sink: &mut dyn BatchSink) -> Result<()>;
                PinIncarnation: "pin_incarnation makes a read of a MongoDB collection under another UUID stop with RIVET_SOURCE_COLLECTION_NOT_FOUND, and changes nothing on an engine that keeps no incarnation"
                    => fn pin_incarnation(&mut self, collection: &str, incarnation: &str) -> ();
                KeySampler: "key_sampler gives MongoDB's own sampler: the highest `_id` past an anchor, ordered cuts below a ceiling and the UUID it read; an engine SQL seeks sample gives none"
                    => fn key_sampler(&mut self) -> Option<&mut dyn KeySampler>;
                QueryScalar: "query_scalar returns a number as text and a NULL as none (MongoDB: the reconcile count, and none for any other scalar)"
                    => fn query_scalar(&mut self, sql: &Statement) -> Result<Option<String>>;
                QueryScalarWithin: "query_scalar_within cancels a read that outlasts its budget with the coded statement-timeout error, serves the next read, and with no budget returns the read's value (MongoDB: the reconcile count, which is no timed statement)"
                    => fn query_scalar_within(&mut self, sql: &Statement, statement_timeout_s: u64) -> Result<Option<String>>;
                LimitStatements: "limit_statements makes a slow query_scalar stop at the statement limit and the read of a locked table's columns at the lock limit, and changes nothing for a table no session holds (Oracle and MongoDB: the lock limit is without effect, their column reads wait for no lock)"
                    => fn limit_statements(&mut self, limits: StatementLimits) -> Result<()>;
                Renew: "renew tells that the connection can be used again, asked or not, and leaves none of the limits of the export before (MongoDB: a pinned collection incarnation is forgotten)"
                    => fn renew(&mut self, ask: bool) -> bool;
                ReplicationSlotExists: "replication_slot_exists tells a slot of the server from a name that is none (every engine but PostgreSQL: refused with RIVET_CONFIG_SOURCE_MODE_UNSUPPORTED)"
                    => fn replication_slot_exists(&mut self, slot: &str) -> Result<bool>;
                IntrospectForChunking: "introspect_for_chunking names the single integer key, the keyset keys with the primary key first, the integer columns and the row count; a keyless table has none of the keys (MongoDB: refused, it has no chunked mode)"
                    => fn introspect_for_chunking(&mut self, table: TableName<'_>) -> Result<TableIntrospection>;
                RefuseUnstreamable: "refuse_unstreamable lets a table the change stream captures whole pass (Oracle: a table with a CLOB is refused by the column's name)"
                    => fn refuse_unstreamable(&mut self, table: TableName<'_>) -> Result<()>;
                SampleGovernorPressure: "sample_governor_pressure is the server's own counter, between two direct reads of it (MongoDB: none, it has no foreign-pressure counter)"
                    => fn sample_governor_pressure(&mut self) -> Option<u64>;
                HarmCounters: "harm_counters are named after their engine, each once, and none is negative"
                    => fn harm_counters(&mut self) -> Option<Vec<(String, i64)>>;
                ServerContext: "server_context is a JSON object naming the engine and a version"
                    => fn server_context(&mut self) -> Option<String>;
            }
            Catalog {
                TypeMappings: "the catalog's type_mappings lists every column of the query in order with a native type and an Arrow type"
                    => fn type_mappings(&mut self, query: &Statement, column_overrides: &ColumnOverrides) -> Result<Vec<TypeMapping>>;
                StatementMappings: "the catalog's statement_mappings lists every column of the query in order, typed as a run that sends the query itself reads it (MySQL: a literal is BIGINT there and INT in a derived table)"
                    => fn statement_mappings(&mut self, query: &Statement, column_overrides: &ColumnOverrides) -> Result<Vec<TypeMapping>>;
                PrimaryKey: "the catalog's primary_key answers the key columns in KEY order (a two-column key declared `(b, a)`), and unknown for a table without a key (MongoDB: always `_id`)"
                    => fn primary_key(&mut self, table: TableName<'_>) -> Result<Option<Vec<String>>>;
                ReadableColumns: "the catalog's readable_columns answers every column of a table for an account with no column grants and the SELECT naming them (MongoDB: refused with RIVET_SOURCE_COLUMNS_UNREADABLE for a collection with no column-grant view)"
                    => fn readable_columns(&mut self, table: TableName<'_>) -> Result<Option<ReadableColumns>>;
                ColumnNullable: "the catalog's column_nullable proves a NOT NULL column of a table, refutes a nullable one, and does not know a column the query lacks (MongoDB: always unknown)"
                    => fn column_nullable(&mut self, query: &Statement, column: &str) -> Result<Answer<(), HoldsNull>>;
                FinerThanMicrosecondColumns: "the catalog's finer_than_microsecond_columns names the timestamp columns of a table finer than a microsecond (SQL Server datetime2(7), Oracle TIMESTAMP(9)) and none elsewhere"
                    => fn finer_than_microsecond_columns(&mut self, table: TableName<'_>) -> Result<Vec<String>>;
                FinerThanMicrosecondInQuery: "the catalog's finer_than_microsecond_in_query names the timestamp columns of a query's result finer than a microsecond (SQL Server datetime2(7), Oracle TIMESTAMP(9)) and none elsewhere"
                    => fn finer_than_microsecond_in_query(&mut self, query: &Statement) -> Result<Vec<String>>;
                RefuseRead: "the catalog's refuse_read lets a read of a whole table pass, and refuses the one the engine cannot carry (Oracle: a cursor finer than a microsecond, with RIVET_SOURCE_CURSOR_FINER_THAN_MICROSECOND; MongoDB: a query that names fields, with RIVET_CONFIG_SOURCE_OPTION_UNSUPPORTED; the other engines have none)"
                    => fn refuse_read(&mut self, query: &Statement, cursor: Option<&IncrementalCursorPlan>) -> Result<()>;
                NativeColumnTypes: "the catalog's native_column_types adds the full type where the wire metadata lacks it (MySQL `datetime(6)`), and nothing elsewhere"
                    => fn native_column_types(&mut self, table: TableName<'_>) -> Result<Vec<(String, String)>>;
                FilledWithoutAChange: "the catalog's filled_without_a_change names the added columns the server gives earlier rows a value of without logging it, each with that value when the server tells one for all of them (PostgreSQL, MySQL and Oracle: a default, NOT NULL, an identity, a generated value), never a nullable one without a default; none where the capture stops at the column or logs it (SQL Server, MongoDB, MySQL under `columns_from: grants`)"
                    => fn filled_without_a_change(&mut self, table: TableName<'_>, added: &[String], under_grants: bool) -> Result<Vec<Filled>>;
                HeldByOlderRows: "the catalog's held_by_older_rows names the added columns a batch export's older rows hold a value of, each with that value when the server tells one for all of them, never a nullable one without a default (MongoDB: none)"
                    => fn held_by_older_rows(&mut self, table: TableName<'_>, added: &[String]) -> Result<Vec<Filled>>;
                ColumnMarks: "the catalog's column_marks numbers every column of a table so that a renamed one keeps its number and one added again under its name gets another, and tells a type change that wrote the rows anew by both its marks (MySQL, SQL Server, Oracle and MongoDB: an empty list)"
                    => fn column_marks(&mut self, table: TableName<'_>) -> Result<Vec<ColumnMark>>;
                CapturedRelations: "the catalog's captured_relations answers the relation a stream's table name stands for, and none for a name that finds nothing on PostgreSQL and MySQL (Oracle: the name as its catalog spells it; the other engines: an empty list)"
                    => fn captured_relations(&mut self, captured: &[String]) -> Result<Vec<Option<Vec<NamePart>>>>;
                SchemasOf: "the catalog's schemas_of answers the schema a bare name is found in and the server's own number of the table, and none for a name that finds nothing (MySQL: the second the table was last altered in, and where its log stood then; MongoDB: an empty list)"
                    => fn schemas_of(&mut self, relations: &[Vec<NamePart>]) -> Result<Vec<Option<FoundRelation>>>;
                SameTable: "the catalog's same_table proves a table altered since it was last seen the same one, and refutes one created again under its name (MySQL by its binary log, the other engines by the catalog's number)"
                    => fn same_table(&mut self, table: &[NamePart], was: &Sighting, now: &Sighting) -> Result<Answer<(), Replaced>>;
                CapturedFacts: "the catalog's captured_facts answers of each table what type_mappings, column_marks and primary_key answer of it alone, none for a name that finds nothing, and waits for no lock on a table (MySQL, SQL Server, Oracle and MongoDB: an empty list)"
                    => fn captured_facts(&mut self, tables: &[CapturedTable]) -> Result<Vec<Option<CapturedFacts>>>;
            }
        }
    };
}

macro_rules! define_source_method {
    ($($of:ident { $($variant:ident: $what:literal => fn $name:ident($($sig:tt)*) -> $ret:ty;)+ })+) => {
        /// A method of the `Source` or `Catalog` trait, a row of docs/source-conformance-matrix.yaml.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum SourceMethod {
            $($($variant,)+)+
        }

        impl SourceMethod {
            /// Every method, in trait order.
            pub const ALL: &'static [SourceMethod] = &[$($(SourceMethod::$variant,)+)+];

            /// The row of the method: `query_scalar` is `source_query_scalar`.
            pub const fn row_id(self) -> &'static str {
                match self {
                    $($(SourceMethod::$variant => concat!("source_", stringify!($name)),)+)+
                }
            }

            /// What the method must answer, in the row's words.
            pub const fn what(self) -> &'static str {
                match self {
                    $($(SourceMethod::$variant => $what,)+)+
                }
            }
        }
    };
}

source_methods!(define_source_method);

/// The generated test of the cell of `method` on `engine`.
pub fn test(method: SourceMethod, engine: SourceType) -> String {
    format!("{}_{}", method.row_id(), engine.label())
}
