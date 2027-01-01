//! The rows of the fuzz matrix: a row per cargo-fuzz target, and one per parser of untrusted input that has none yet.

macro_rules! define_fuzz_target {
    ($($variant:ident => $name:literal: $what:literal;)+) => {
        /// A cargo-fuzz target: an entry fn of `src/fuzz.rs` and the binary of its name in `fuzz/fuzz_targets`.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum FuzzTarget {
            $($variant,)+
        }

        impl FuzzTarget {
            /// Every target, in row order; the offline guard compares it with the entry fns, the binaries and the nightly job.
            pub const ALL: &'static [FuzzTarget] = &[$(FuzzTarget::$variant,)+];

            /// The name of the entry fn and of the binary.
            pub const fn name(self) -> &'static str {
                match self {
                    $(FuzzTarget::$variant => $name,)+
                }
            }

            /// The row of the target.
            pub const fn row_id(self) -> &'static str {
                match self {
                    $(FuzzTarget::$variant => concat!("fuzz_", $name),)+
                }
            }

            /// What the target feeds and what must hold, in the row's words.
            pub const fn what(self) -> &'static str {
                match self {
                    $(FuzzTarget::$variant => $what,)+
                }
            }
        }
    };
}

define_fuzz_target! {
    ConfigFromYaml => "config_from_yaml": "every engine: the operator's config file read by Config::from_yaml is loaded or refused, never a panic";
    PgTestDecoding => "pg_test_decoding": "PostgreSQL: a line of the `test_decoding` plugin off the replication slot, spilled ones included, is decoded into typed cells or refused, never a panic";
    PgPgoutput => "pg_pgoutput": "PostgreSQL: a message of the `pgoutput` plugin off the replication slot and a binary cell of every type are decoded or refused, never a panic or an allocation of the size the bytes claim (a Truncate that claimed 4294967295 relations aborted the process)";
    OracleMineValue => "oracle_mine_value": "Oracle: the text of a LogMiner MINE_VALUE is decoded into a value of every kind or refused, never a panic (a NUMBER of `1E9223372036854775807` and an offset of `+99999999999999:00` ended the run)";
    MysqlBinlogTime => "mysql_binlog_time": "MySQL: a TIME value of a binlog row event is decoded or refused by the patched mysql_common fork (blackbeam/rust_mysql_common#200), never a panic";
    MysqlBinlogJson => "mysql_binlog_json": "MySQL: a JSON document of a binlog row event and the path of a partial update are printed as text or refused, never a panic";
    MongoResumeToken => "mongo_resume_token": "MongoDB: a resume token read back from the checkpoint is decoded or refused, never a panic (`{\"rt\":{}}` ended the run in the bson deserializer before its shape was checked)";
    SpillFrameDecode => "spill_frame_decode": "MySQL and SQL Server: a frame of the change-stream spill file is decoded or refused, never a panic, a stack overflow on nested arrays or an allocation of the length the frame claims";
    SqlQueryText => "sql_query_text": "every engine: the operator's `query:` text is recognised or declined by the readers of crates/rivet-core/src/sql.rs and wrapped in the SQL of each engine, never a panic (a multi-byte character across byte 6 ended the run with exit 101 through 0.31.0)";
    RedactText => "redact_text": "every engine: a log line or an error text is rewritten or returned by the secret redactors and the recovery-hint stripper, never a panic";
}

/// A parser of untrusted input that no target feeds yet.
#[derive(Clone, Copy, Debug)]
pub struct Unfuzzed {
    pub id: &'static str,
    pub what: &'static str,
    pub why: &'static str,
}

/// The parsers known to have no target yet, each a gap of the matrix.
pub const UNFUZZED: &[Unfuzzed] = &[];
