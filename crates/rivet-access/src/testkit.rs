//! The engines of a unit test: none of them opens a source.

use crate::config::SourceType;
use crate::source::engine_interface::{
    ColumnDenials, Dial, EngineInterface, Engines, ReadsNothing,
};
use rivet_core::facade::types::UnreadTypes;

/// The test engine that answers for `source_type`.
fn engine(source_type: SourceType) -> &'static ReadsNothing {
    static POSTGRES: ReadsNothing = ReadsNothing(UnreadTypes(SourceType::Postgres));
    static MYSQL: ReadsNothing = ReadsNothing(UnreadTypes(SourceType::Mysql));
    static MSSQL: ReadsNothing = ReadsNothing(UnreadTypes(SourceType::Mssql));
    static ORACLE: ReadsNothing = ReadsNothing(UnreadTypes(SourceType::Oracle));
    static MONGO: ReadsNothing = ReadsNothing(UnreadTypes(SourceType::Mongo));
    match source_type {
        SourceType::Postgres => &POSTGRES,
        SourceType::Mysql => &MYSQL,
        SourceType::Mssql => &MSSQL,
        SourceType::Oracle => &ORACLE,
        SourceType::Mongo => &MONGO,
    }
}

/// Every test engine, in `SourceType::ALL` order.
fn every_engine() -> ColumnDenials {
    static ALL: std::sync::LazyLock<Vec<&'static dyn EngineInterface>> =
        std::sync::LazyLock::new(|| {
            let of = |t| -> &'static dyn EngineInterface { engine(t) };
            SourceType::ALL.into_iter().map(of).collect()
        });
    &ALL
}

/// The engine assembly of a unit test: every engine answers its identity and refuses every read.
pub const TEST_ENGINES: Engines = Engines {
    of: |t| engine(t),
    all: every_engine,
};

/// What dials a test source: it refuses.
pub(crate) fn dialer(source_type: SourceType) -> &'static dyn Dial {
    engine(source_type)
}
