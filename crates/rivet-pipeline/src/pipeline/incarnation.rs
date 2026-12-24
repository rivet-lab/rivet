//! **Layer: Execution** — binds the progress of an export to what its source finds under the names it reads: a MongoDB collection's incarnation, the schemas of a SQL query's tables.

use crate::config::capability::{EngineCapabilities as _, ProgressIdentity};
use crate::error::Result;
use crate::journal::RunEvent;
use crate::plan::ResolvedRunPlan;
use crate::source::Source;
use crate::sql::NamePart;

/// How many names of one query are looked up.
const NAMES_ASKED: usize = 24;

/// Whether a run of `plan` continues or leaves progress a later run continues.
fn holds_progress(plan: &ResolvedRunPlan) -> bool {
    plan.strategy.continues_stored_cursor() || plan.strategy.is_resumable()
}

/// The tables whose schema the progress of `plan` is bound to, each once; empty when the plan has nothing to bind.
fn tables_to_bind(plan: &ResolvedRunPlan) -> Vec<Vec<NamePart>> {
    if plan.source.source_type.progress_identity() != ProgressIdentity::Schema
        || !holds_progress(plan)
        || seeded!("progress-not-bound-to-the-schema-read", true, false)
    {
        return Vec::new();
    }
    let mut names: Vec<Vec<NamePart>> = Vec::new();
    for name in crate::sql::relations_read(&plan.base_query) {
        if name.len() <= 2 && names.len() < NAMES_ASKED && !names.contains(&name) {
            names.push(name);
        }
    }
    names
}

/// The plan with the schemas `src` finds its tables in; `None` when it has none to find.
pub(crate) fn bound_to_schemas(
    plan: &ResolvedRunPlan,
    src: &mut dyn Source,
) -> Result<Option<ResolvedRunPlan>> {
    let tables = tables_to_bind(plan);
    if tables.is_empty() {
        return Ok(None);
    }
    let schemas = src.catalog().schemas_of(&tables)?;
    let found_tables = tables
        .iter()
        .zip(schemas)
        .filter_map(|(name, schema)| {
            let (table, written) = name.split_last()?;
            let written = written.last().map(|part| part.name.as_str());
            Some(crate::state::found_table(&schema?, written, &table.name))
        })
        .collect();
    Ok(Some(ResolvedRunPlan {
        found_tables,
        ..plan.clone()
    }))
}

/// [`bound_to_collection`] and [`bound_to_schemas`] for a command with no connection of its own.
pub(crate) fn bound_to_source(
    engines: crate::source::engine_interface::Engines,
    plan: &ResolvedRunPlan,
) -> Result<Option<ResolvedRunPlan>> {
    if tables_to_bind(plan).is_empty() {
        return bound_to_collection(engines, plan);
    }
    bound_to_schemas(plan, engines.create_source(&plan.source)?.as_mut())
}

/// What [`bound_over_the_run`] found, and the retries it took.
pub(super) struct Bound {
    pub(super) plan: Result<Option<ResolvedRunPlan>>,
    pub(super) retries: Vec<RunEvent>,
}

/// [`bound_to_schemas`] over the run's connection, dialled again as the run itself would be when it fails.
pub(super) fn bound_over_the_run(
    plan: &ResolvedRunPlan,
    meta: &mut super::job::MetaConn<'_>,
    config_path: &str,
) -> Bound {
    if tables_to_bind(plan).is_empty() {
        return Bound {
            plan: Ok(None),
            retries: Vec::new(),
        };
    }
    asked_until_answered(plan, config_path, |attempt| {
        if attempt == 0
            && let Some(src) = meta.get()
        {
            return bound_to_schemas(plan, src);
        }
        bound_to_schemas(plan, meta.reopen()?)
    })
}

/// `ask` with the number of each attempt, under the retry policy of the run's own connection.
fn asked_until_answered(
    plan: &ResolvedRunPlan,
    config_path: &str,
    mut ask: impl FnMut(u32) -> Result<Option<ResolvedRunPlan>>,
) -> Bound {
    let mut retries = Vec::new();
    let mut attempt = 0;
    let plan = loop {
        let error = match ask(attempt) {
            Ok(bound) => break Ok(bound),
            Err(e) => e,
        };
        if super::single::should_fail_fast_on_connect(attempt, &error) {
            break Err(super::single::cannot_reach(error, config_path));
        }
        if !super::retry::should_retry(super::retry::Attempt {
            attempt,
            max_retries: plan.tuning.max_retries,
            error: &error,
        }) {
            break Err(super::attach_connect_hint(error, &plan.source));
        }
        attempt += 1;
        let backoff_ms = super::retry::retry_backoff_ms(
            plan.tuning.retry_backoff_ms,
            attempt,
            super::retry::classify_error(&error).extra_delay_ms(),
        );
        let reason = crate::redact::redact_error(&error);
        log::warn!(
            "export '{}': the source did not say which tables it reads, retry {attempt}/{} in {backoff_ms}ms: {reason}",
            plan.export_name,
            plan.tuning.max_retries,
        );
        retries.push(RunEvent::RetryAttempted {
            attempt,
            reason,
            backoff_ms,
        });
        std::thread::sleep(std::time::Duration::from_millis(backoff_ms));
    };
    Bound { plan, retries }
}

/// The collection a MongoDB plan that continues stored progress reads; `None` when the plan has nothing to bind.
fn collection_to_bind(plan: &ResolvedRunPlan) -> Option<&str> {
    if plan.source.source_type.progress_identity() != ProgressIdentity::Incarnation
        || !holds_progress(plan)
        || seeded!("mongo-progress-not-bound-to-incarnation", true, false)
    {
        return None;
    }
    crate::sql::strip_select_star_from(&plan.base_query)
}

/// The plan carrying `incarnation`; `None` when the database lists none.
fn with_incarnation(
    plan: &ResolvedRunPlan,
    incarnation: Option<String>,
) -> Option<ResolvedRunPlan> {
    incarnation.map(|incarnation| ResolvedRunPlan {
        collection_incarnation: Some(incarnation),
        ..plan.clone()
    })
}

/// The plan with the collection UUID the database lists now, for a MongoDB plan that continues stored progress.
pub(crate) fn bound_to_collection(
    engines: crate::source::engine_interface::Engines,
    plan: &ResolvedRunPlan,
) -> Result<Option<ResolvedRunPlan>> {
    let Some(collection) = collection_to_bind(plan) else {
        return Ok(None);
    };
    let url = plan.source.resolve_url()?;
    let engine = (engines.of)(plan.source.source_type);
    Ok(with_incarnation(
        plan,
        engine.collection_incarnation(url.expose(), plan.source.tls.as_ref(), collection)?,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pipeline::TEST_ENGINES as ENGINES;
    use crate::plan::test_support::test_plan;
    use crate::plan::{ExtractionStrategy, KeysetPlan};

    /// A SQL plan and a plan with no stored progress are returned unbound, with no connection made.
    #[test]
    fn a_plan_with_nothing_to_bind_is_left_as_planned() {
        let sql = test_plan();
        assert!(bound_to_collection(ENGINES, &sql).unwrap().is_none());
        let mut mongo = test_plan();
        mongo.source.source_type = crate::config::SourceType::Mongo;
        mongo.base_query = "SELECT * FROM t".into();
        assert!(bound_to_collection(ENGINES, &mongo).unwrap().is_none());
    }

    /// A plan without an incarnation keys its progress exactly as before the incarnation existed.
    #[test]
    fn a_plan_without_an_incarnation_keeps_its_progress_key() {
        let plan = test_plan();
        let key = plan.progress_key();
        assert_eq!(key.population, crate::sql::row_set(&plan.base_query));
        let bound = ResolvedRunPlan {
            collection_incarnation: Some("ab".into()),
            ..plan
        };
        assert_ne!(bound.progress_key().population, key.population);
        assert_eq!(bound.progress_key().export_name, key.export_name);
    }

    fn mongo_plan(strategy: ExtractionStrategy) -> ResolvedRunPlan {
        let mut plan = test_plan();
        plan.source.source_type = crate::config::SourceType::Mongo;
        plan.source.url = Some("mongodb://127.0.0.1:1/db?serverSelectionTimeoutMS=300".into());
        plan.base_query = "SELECT * FROM t".into();
        plan.strategy = strategy;
        plan
    }

    fn keyset(checkpoint: bool, incremental: bool) -> ExtractionStrategy {
        ExtractionStrategy::Keyset(KeysetPlan {
            key_column: "_id".into(),
            chunk_size: 100,
            checkpoint,
            incremental,
            parallel: 0,
            key_rest: Vec::new(),
        })
    }

    /// A MongoDB plan binds its collection when it continues a cursor or resumes a checkpoint, and either alone is enough.
    #[test]
    fn a_mongo_plan_with_progress_names_its_collection() {
        assert_eq!(
            collection_to_bind(&mongo_plan(keyset(false, true))),
            Some("t")
        );
        assert_eq!(
            collection_to_bind(&mongo_plan(keyset(true, false))),
            Some("t")
        );
        assert_eq!(
            collection_to_bind(&mongo_plan(keyset(true, true))),
            Some("t")
        );
        assert_eq!(collection_to_bind(&mongo_plan(keyset(false, false))), None);
        assert_eq!(
            collection_to_bind(&mongo_plan(ExtractionStrategy::Snapshot)),
            None
        );
    }

    /// A plan with progress on a SQL source, or a Mongo plan whose query names no bare collection, binds nothing.
    #[test]
    fn a_plan_that_is_not_a_mongo_collection_with_progress_binds_nothing() {
        let mut sql = mongo_plan(keyset(true, true));
        sql.source.source_type = crate::config::SourceType::Postgres;
        assert_eq!(collection_to_bind(&sql), None);
        assert!(bound_to_collection(ENGINES, &sql).unwrap().is_none());
        let mut filtered = mongo_plan(keyset(true, true));
        filtered.base_query = "SELECT * FROM t WHERE x = 1".into();
        assert_eq!(collection_to_bind(&filtered), None);
        assert!(bound_to_collection(ENGINES, &filtered).unwrap().is_none());
    }

    /// A Mongo plan with progress goes to the database, so an unreachable one is an error and never an unbound plan.
    #[test]
    fn a_mongo_plan_with_progress_asks_the_database() {
        assert!(bound_to_collection(ENGINES, &mongo_plan(keyset(true, false))).is_err());
        assert!(bound_to_collection(ENGINES, &mongo_plan(keyset(false, true))).is_err());
    }

    /// The incarnation the database lists is the one the plan carries, and none listed leaves no plan.
    #[test]
    fn the_listed_incarnation_is_carried_by_the_plan() {
        let plan = mongo_plan(keyset(true, false));
        let bound = with_incarnation(&plan, Some("ab01".into())).unwrap();
        assert_eq!(bound.collection_incarnation.as_deref(), Some("ab01"));
        assert_eq!(bound.export_name, plan.export_name);
        assert!(with_incarnation(&plan, None).is_none());
    }

    use crate::source::catalog::scripted::{ScriptedCatalog, ScriptedSource};

    fn sql_plan(
        engine: crate::config::SourceType,
        strategy: ExtractionStrategy,
    ) -> ResolvedRunPlan {
        let mut plan = mongo_plan(strategy);
        plan.source.source_type = engine;
        plan.source.url = Some("postgresql://nobody@127.0.0.1:1/x".into());
        plan.base_query = "SELECT a.* FROM t a JOIN s.u b ON a.id = b.id JOIN t c ON 1 = 1 \
                           JOIN d.s.t x ON 1 = 1"
            .into();
        plan
    }

    /// A plan with progress on an engine whose login picks the schema asks for each one- or two-part name once; any other plan asks for none.
    #[test]
    fn a_plan_with_progress_names_each_table_the_login_resolves() {
        use crate::config::SourceType::*;
        for engine in [Postgres, Mssql, Oracle] {
            for progress in [keyset(true, false), keyset(false, true)] {
                let names = tables_to_bind(&sql_plan(engine, progress));
                let lens: Vec<usize> = names.iter().map(Vec::len).collect();
                assert_eq!(lens, [1, 2], "{engine:?}: {names:?}");
            }
            assert!(tables_to_bind(&sql_plan(engine, keyset(false, false))).is_empty());
            assert!(tables_to_bind(&sql_plan(engine, ExtractionStrategy::Snapshot)).is_empty());
        }
        for engine in [Mysql, Mongo] {
            assert!(tables_to_bind(&sql_plan(engine, keyset(true, true))).is_empty());
        }
    }

    /// A query of more tables than one read asks for is asked for the first of them.
    #[test]
    fn the_tables_asked_for_are_bounded() {
        let mut plan = sql_plan(crate::config::SourceType::Postgres, keyset(true, true));
        let names: Vec<String> = (0..NAMES_ASKED + 3).map(|n| format!("t{n}")).collect();
        plan.base_query = format!("SELECT 1 FROM {}", names.join(", "));
        assert_eq!(tables_to_bind(&plan).len(), NAMES_ASKED);
    }

    /// The schemas the source finds are the ones the plan carries, a failed read is an error, and a plan with nothing to ask never reads.
    #[test]
    fn the_schemas_found_are_carried_by_the_plan() {
        let plan = sql_plan(crate::config::SourceType::Postgres, keyset(true, true));
        let mut found = ScriptedSource::over(ScriptedCatalog::default().schemas(&["mta", "S"]));
        let bound = bound_to_schemas(&plan, &mut found).unwrap().unwrap();
        assert_eq!(bound.found_tables, ["mta.t", "=S.u"]);
        assert_ne!(
            bound.progress_key().population,
            plan.progress_key().population
        );
        let mut failing = ScriptedSource::over(ScriptedCatalog::default().schemas_fail("no"));
        assert!(bound_to_schemas(&plan, &mut failing).is_err());
        let full = sql_plan(
            crate::config::SourceType::Postgres,
            ExtractionStrategy::Snapshot,
        );
        assert!(bound_to_schemas(&full, &mut failing).unwrap().is_none());
    }

    /// A command with no connection opens one only for a plan that has something to bind.
    #[test]
    fn a_command_binds_through_a_connection_of_its_own() {
        let postgres = crate::config::SourceType::Postgres;
        assert!(bound_to_source(ENGINES, &sql_plan(postgres, keyset(true, true))).is_err());
        assert!(
            bound_to_source(ENGINES, &sql_plan(postgres, ExtractionStrategy::Snapshot))
                .unwrap()
                .is_none()
        );
        assert!(bound_to_source(ENGINES, &mongo_plan(keyset(true, false))).is_err());
    }

    /// What `answers` make of a plan with `max_retries: 2` and no pause, and how many were asked for.
    fn asked(answers: &[Option<&str>]) -> (Bound, u32) {
        let mut plan = sql_plan(crate::config::SourceType::Postgres, keyset(true, true));
        plan.tuning.max_retries = 2;
        plan.tuning.retry_backoff_ms = 0;
        let mut asked = 0;
        let bound = asked_until_answered(&plan, "c.yaml", |attempt| {
            assert_eq!(attempt, asked);
            asked += 1;
            match answers[usize::try_from(attempt).unwrap()] {
                None => Ok(Some(plan.clone())),
                Some(text) => Err(anyhow::Error::msg(text.to_string())),
            }
        });
        (bound, asked)
    }

    /// A dropped connection is dialled again within the run's retry budget and each retry is recorded; a closed port and a refusal are not retried.
    #[test]
    fn the_question_is_retried_as_the_runs_own_connection_is() {
        let reset = Some("connection reset by peer");
        let (bound, times) = asked(&[reset, reset, None]);
        assert!(bound.plan.unwrap().is_some());
        assert_eq!((times, bound.retries.len()), (3, 2));
        assert!(matches!(
            &bound.retries[1],
            RunEvent::RetryAttempted { attempt: 2, reason, .. } if reason.contains("reset")
        ));

        let (bound, times) = asked(&[reset, reset, reset]);
        assert!(bound.plan.is_err());
        assert_eq!((times, bound.retries.len()), (3, 2));

        let (bound, times) = asked(&[Some("connection refused")]);
        let said = format!("{:#}", bound.plan.unwrap_err());
        assert!(said.contains("rivet doctor -c c.yaml"), "{said}");
        assert_eq!((times, bound.retries.len()), (1, 0));

        let (bound, times) = asked(&[Some("permission denied for table t")]);
        assert!(bound.plan.is_err());
        assert_eq!((times, bound.retries.len()), (1, 0));
    }

    /// The run's open connection answers with no new one; a run whose open failed dials, and a plan with nothing to bind does neither.
    #[test]
    fn a_run_asks_over_the_connection_it_holds() {
        use super::super::job::MetaConn;
        let plan = sql_plan(crate::config::SourceType::Postgres, keyset(true, true));
        let held = ScriptedSource::over(ScriptedCatalog::default().schemas(&["", "ref"]));
        let mut meta = MetaConn::holding(&plan.source, held);
        let bound = bound_over_the_run(&plan, &mut meta, "c.yaml").plan.unwrap();
        assert_eq!(bound.unwrap().found_tables, ["ref.u"]);
        let mut none = MetaConn::empty(&plan.source);
        assert!(bound_over_the_run(&plan, &mut none, "c.yaml").plan.is_err());
        let full = sql_plan(
            crate::config::SourceType::Postgres,
            ExtractionStrategy::Snapshot,
        );
        let bound = bound_over_the_run(&full, &mut none, "c.yaml").plan.unwrap();
        assert!(bound.is_none());
    }
}
