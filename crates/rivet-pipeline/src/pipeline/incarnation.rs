//! **Layer: Execution** — binds the progress of an export to what its source finds under the names it reads: a MongoDB collection's incarnation, the schemas of a SQL query's tables.

use crate::answer::{No, Why};
use crate::config::capability::{EngineCapabilities as _, ProgressIdentity};
use crate::error::Result;
use crate::journal::RunEvent;
use crate::pipeline::job;
use crate::pipeline::retry;
use crate::pipeline::single;
use crate::plan::ResolvedRunPlan;
use crate::source::Source;
use crate::source::catalog::Replaced;
use crate::sql::{FoundRelation, NamePart, Sighting};
use crate::state::{FoundTable, StateStore};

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
    let Ok(engine) = plan.sql_engine() else {
        return Vec::new();
    };
    let mut names: Vec<Vec<NamePart>> = Vec::new();
    for name in crate::sql::relations_read(&crate::sql::shared_text(engine, &plan.base_query)) {
        if name.len() <= 2 && names.len() < NAMES_ASKED && !names.contains(&name) {
            names.push(name);
        }
    }
    names
}

/// The plan with the schemas `src` finds its tables in, each table under the number it had when the progress in `state` was written if the source says it is the same one; `None` when it has none to find.
pub(crate) fn bound_to_schemas(
    plan: &ResolvedRunPlan,
    src: &mut dyn Source,
    state: &StateStore,
) -> Result<Option<ResolvedRunPlan>> {
    let tables = tables_to_bind(plan);
    if tables.is_empty() {
        return Ok(None);
    }
    let schemas = src.catalog().schemas_of(&tables)?;
    let read = state.progress().tables_read(&plan.progress_key())?;
    let mut found_tables = Vec::with_capacity(tables.len());
    for (name, found) in tables.iter().zip(schemas) {
        let (Some((table, written)), Some(found)) = (name.split_last(), found) else {
            continue;
        };
        let written = written.last().map(|part| part.name.as_str());
        let FoundRelation {
            schema,
            number,
            database,
            log,
        } = found;
        let seen = number
            .clone()
            .filter(|_| log.is_some())
            .map(|number| Sighting { number, log });
        let now = FoundTable {
            database,
            seen,
            ..FoundTable::new(&schema, written, &table.name, number)
        };
        let was = read.iter().find(|t| t.is_namesake(&now));
        found_tables.push(match was {
            Some(was) if is_same(plan, src, name, (was, &now))? => now.kept_as(was),
            Some(was) => now.in_place_of(was),
            None => now,
        });
    }
    Ok(Some(ResolvedRunPlan {
        found_tables,
        ..plan.clone()
    }))
}

/// Whether the source takes the table `name` finds `now` for the one it `was`; one nobody can tell is read on with a warning, since a stop here would stop every healthy export after an `ALTER`.
fn is_same(
    plan: &ResolvedRunPlan,
    src: &mut dyn Source,
    name: &[NamePart],
    (was, now): (&FoundTable, &FoundTable),
) -> Result<bool> {
    let (Some(before), Some(seen)) = (was.sighting(), now.sighting()) else {
        return Ok(false);
    };
    let told = src.catalog().same_table(name, &before, &seen)?;
    let untold = match told.settle(|no| no) {
        Ok(_) => return Ok(true),
        Err(No::Cause(Replaced::Renumbered | Replaced::Logged)) => return Ok(false),
        Err(No::NotKnown(Why::LogUnread(why))) => format!("its log was not read: {why}"),
        Err(No::NotKnown(Why::CopyUntold)) => {
            "a table named like the copy of a schema-change tool took its name, and the log read \
             does not show the tool"
                .to_string()
        }
        Err(No::NotKnown(
            Why::NotLogged | Why::NotSaid | Why::NotListed(_) | Why::LeftToTheRun,
        )) => "its log holds no statement that did it".to_string(),
    };
    let what = match before.number == seen.number {
        true => {
            "was made in the same second as another table with its columns, and may have been \
             swapped with it since its stored progress was written; the server does not tell"
        }
        false => {
            "was altered or created again since its stored progress was written, and the server \
             does not tell which"
        }
    };
    log::warn!(
        "export '{}': table `{}` {what} ({untold}). This run goes on from the stored \
         progress. If another table took its name, the rows of the new one below that \
         progress are not delivered: `rivet state reset -c <config> --export {}` reads them all",
        plan.export_name,
        now.name(),
        plan.export_name,
    );
    Ok(true)
}

/// [`bound_to_collection`] and [`bound_to_schemas`] for a command with no connection of its own.
pub(crate) fn bound_to_source(
    engines: crate::source::engine_interface::Engines,
    plan: &ResolvedRunPlan,
    state: &StateStore,
) -> Result<Option<ResolvedRunPlan>> {
    if tables_to_bind(plan).is_empty() {
        return bound_to_collection(engines, plan);
    }
    bound_to_schemas(plan, engines.create_source(&plan.source)?.as_mut(), state)
}

/// The plan a run was bound as (`None`: it had nothing to bind or got no answer), and how the asking went.
pub(super) struct Bound {
    pub(super) plan: Option<ResolvedRunPlan>,
    pub(super) asked: Asked,
}

/// The retries a binding question took, and the error it ended with when the source did not answer.
#[derive(Default)]
pub(super) struct Asked {
    retries: Vec<RunEvent>,
    error: Option<anyhow::Error>,
}

impl Asked {
    /// Record the retries on `summary`; the error is the caller's to refuse the run with.
    pub(super) fn told_to(self, summary: &mut crate::pipeline::RunSummary) -> Result<()> {
        summary.retries = u32::try_from(self.retries.len()).unwrap_or(u32::MAX);
        summary.reconnects = summary.retries;
        for retry in self.retries {
            summary.journal.record(retry);
        }
        self.error.map_or(Ok(()), Err)
    }
}

/// `plan` bound to what its source finds now, for a run that holds `meta`; the error is a MongoDB listing that failed.
pub(super) fn bound_for_the_run(
    plan: &ResolvedRunPlan,
    meta: &mut job::meta_conn::MetaConn<'_>,
    of: (&StateStore, &str),
) -> Result<Bound> {
    match bound_to_collection(meta.engines(), plan)? {
        None => Ok(bound_over_the_run(plan, meta, of)),
        plan => Ok(Bound {
            plan,
            asked: Asked::default(),
        }),
    }
}

/// [`bound_to_schemas`] over the run's connection, dialled again as the run itself would be when it fails.
fn bound_over_the_run(
    plan: &ResolvedRunPlan,
    meta: &mut job::meta_conn::MetaConn<'_>,
    (state, config_path): (&StateStore, &str),
) -> Bound {
    if tables_to_bind(plan).is_empty() {
        return Bound {
            plan: None,
            asked: Asked::default(),
        };
    }
    asked_until_answered(plan, config_path, |attempt| {
        if attempt == 0
            && let Some(src) = meta.get()
        {
            return bound_to_schemas(plan, src, state);
        }
        bound_to_schemas(plan, meta.reopen()?, state)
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
    let answer = loop {
        let error = match ask(attempt) {
            Ok(bound) => break Ok(bound),
            Err(e) => e,
        };
        if single::should_fail_fast_on_connect(attempt, &error) {
            break Err(single::cannot_reach(error, config_path));
        }
        if !retry::should_retry(retry::Attempt {
            attempt,
            max_retries: plan.tuning.max_retries,
            error: &error,
        }) {
            break Err(error);
        }
        attempt += 1;
        let backoff_ms = retry::retry_backoff_ms(
            retry::RETRY_BACKOFF_MS,
            attempt,
            retry::classify_error(&error).extra_delay_ms(),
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
    let (plan, error) = match answer {
        Ok(plan) => (plan, None),
        Err(e) => (None, Some(e)),
    };
    Bound {
        plan,
        asked: Asked { retries, error },
    }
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
    use crate::answer::{Answer, Evidence, Why};
    use crate::journal::RunEvent;
    use crate::pipeline::TEST_ENGINES as ENGINES;
    use crate::pipeline::incarnation::{
        Bound, NAMES_ASKED, asked_until_answered, bound_for_the_run, bound_over_the_run,
        bound_to_collection, bound_to_schemas, bound_to_source, collection_to_bind, tables_to_bind,
        with_incarnation,
    };
    use crate::plan::test_support::test_plan;
    use crate::plan::{ExtractionStrategy, KeysetPlan, ResolvedRunPlan};
    use crate::source::catalog::Replaced;
    use crate::state::{FoundTable, StateStore};

    fn memory() -> StateStore {
        StateStore::open_in_memory().unwrap()
    }

    /// A SQL plan and a plan with no stored progress are returned unbound, with no connection made.
    #[test]
    fn a_plan_with_nothing_to_bind_is_left_as_planned() {
        let sql = test_plan();
        assert!(bound_to_collection(ENGINES, &sql).unwrap().is_none());
        let mut mongo = test_plan();
        mongo.source.source_type = crate::config::SourceType::Mongo;
        mongo.base_query = crate::sql::Statement::in_test("SELECT * FROM t");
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
        plan.base_query = crate::sql::Statement::in_test("SELECT * FROM t");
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
        filtered.base_query = crate::sql::Statement::in_test("SELECT * FROM t WHERE x = 1");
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
        plan.base_query = crate::sql::Statement::in_test(
            "SELECT a.* FROM t a JOIN s.u b ON a.id = b.id JOIN t c ON 1 = 1 \
             JOIN d.s.t x ON 1 = 1",
        );
        plan
    }

    /// A plan with progress on an engine whose login picks the schema asks for each one- or two-part name once; any other plan asks for none.
    #[test]
    fn a_plan_with_progress_names_each_table_the_login_resolves() {
        use crate::config::SourceType::*;
        for engine in [Postgres, Mysql, Mssql, Oracle] {
            for progress in [keyset(true, false), keyset(false, true)] {
                let names = tables_to_bind(&sql_plan(engine, progress));
                let lens: Vec<usize> = names.iter().map(Vec::len).collect();
                assert_eq!(lens, [1, 2], "{engine:?}: {names:?}");
            }
            assert!(tables_to_bind(&sql_plan(engine, keyset(false, false))).is_empty());
            assert!(tables_to_bind(&sql_plan(engine, ExtractionStrategy::Snapshot)).is_empty());
        }
        assert!(tables_to_bind(&sql_plan(Mongo, keyset(true, true))).is_empty());
    }

    /// A table named only inside a string of the engine is not bound.
    #[test]
    fn a_table_named_inside_a_string_is_not_bound() {
        use crate::config::SourceType::{Oracle, Postgres};
        for (engine, query) in [
            (Postgres, "SELECT $$it's from w x$$ FROM t"),
            (Oracle, "SELECT q'[it's from w x]' FROM t"),
        ] {
            let mut plan = sql_plan(engine, keyset(true, true));
            plan.base_query = crate::sql::Statement::in_test(query);
            let names = tables_to_bind(&plan);
            assert_eq!(names.len(), 1, "{names:?}");
            assert_eq!(names[0][0].name, "t");
        }
    }

    /// A query of more tables than one read asks for is asked for the first of them.
    #[test]
    fn the_tables_asked_for_are_bounded() {
        let mut plan = sql_plan(crate::config::SourceType::Postgres, keyset(true, true));
        let names: Vec<String> = (0..NAMES_ASKED + 3).map(|n| format!("t{n}")).collect();
        plan.base_query =
            crate::sql::Statement::in_test(format!("SELECT 1 FROM {}", names.join(", ")));
        assert_eq!(tables_to_bind(&plan).len(), NAMES_ASKED);
    }

    /// The schemas the source finds are the ones the plan carries, a failed read is an error, and a plan with nothing to ask never reads.
    #[test]
    fn the_schemas_found_are_carried_by_the_plan() {
        let plan = sql_plan(crate::config::SourceType::Postgres, keyset(true, true));
        let mut found =
            ScriptedSource::over(ScriptedCatalog::default().schemas(&["mta\u{1e}7", "S"]));
        let bound = bound_to_schemas(&plan, &mut found, &memory())
            .unwrap()
            .unwrap();
        let mta = FoundTable::new("mta", None, "t", Some("7".into()));
        let written = FoundTable::new("S", Some("S"), "u", None);
        assert_eq!(bound.found_tables, [mta, written]);
        assert_ne!(
            bound.progress_key().population,
            plan.progress_key().population
        );
        let mut failing = ScriptedSource::over(ScriptedCatalog::default().schemas_fail("no"));
        assert!(bound_to_schemas(&plan, &mut failing, &memory()).is_err());
        let full = sql_plan(
            crate::config::SourceType::Postgres,
            ExtractionStrategy::Snapshot,
        );
        assert!(
            bound_to_schemas(&full, &mut failing, &memory())
                .unwrap()
                .is_none()
        );
    }

    /// The state a run over `found` leaves, its cursor stored at 7.
    fn after_a_run_over(plan: &ResolvedRunPlan, found: &str) -> StateStore {
        let state = memory();
        let mut src = ScriptedSource::over(ScriptedCatalog::default().schemas(&[found]));
        let bound = bound_to_schemas(plan, &mut src, &state).unwrap().unwrap();
        let key = bound.progress_key();
        state.cursors().update_with_column(&key, "7").unwrap();
        state
    }

    /// A table its source takes for the one it was keeps the number its progress is stored under, so nothing that compares it stops; one it takes for another has the new number, and one nobody can tell is read on.
    #[test]
    fn a_table_the_source_knows_again_keeps_its_number() {
        let mut plan = sql_plan(crate::config::SourceType::Mysql, keyset(true, true));
        plan.base_query = crate::sql::Statement::in_test("SELECT * FROM t");
        for (what, told, kept) in [
            ("altered", Answer::proven((), Evidence::Log), true),
            ("replaced", Answer::refuted(Replaced::Logged), false),
            ("unlogged", Answer::unknown(Why::NotLogged), true),
            (
                "unread",
                Answer::unknown(Why::LogUnread("no grant".into())),
                true,
            ),
        ] {
            let state = after_a_run_over(&plan, "shop\u{1e}1");
            let first = ScriptedCatalog::default().schemas(&["shop\u{1e}1"]);
            let opened = bound_to_schemas(&plan, &mut ScriptedSource::over(first), &state);
            let opened = opened.unwrap().unwrap().progress_key();
            state.cursors().set_resume_run_id(&opened, "r1").unwrap();
            let now = ScriptedCatalog::default().schemas(&["shop\u{1e}2"]);
            let mut src = ScriptedSource::over(now.same(told.clone()));
            let bound = bound_to_schemas(&plan, &mut src, &state).unwrap().unwrap();
            let table = &bound.found_tables[0];
            let number = if kept { "1" } else { "2" };
            assert_eq!(table.number.as_deref(), Some(number), "{what}");
            assert_eq!(table.sighting().unwrap().number, "2", "{what}");
            let stored = || {
                let tables = state.progress().tables_read(&bound.progress_key());
                tables.unwrap()[0].sighting().unwrap().number
            };
            let claimed = state.progress().claim(bound.progress_key());
            assert_eq!(claimed.is_ok(), kept, "{what}");
            assert_eq!(
                stored(),
                "1",
                "{what}: a run that only began records nothing"
            );
            if let Ok(claimed) = claimed {
                let run = state.cursors().set_resume_run_id(claimed.key(), "r1");
                run.unwrap();
                let page = state.cursors().update_with_column(claimed.key(), "8");
                page.unwrap();
                assert_eq!(stored(), "1", "{what}: a run that goes on records no look");
                claimed.keep_last_look().unwrap();
                assert_eq!(stored(), "2", "{what}: the run that ended records its look");
            }
        }
    }

    /// A table its source takes for another stops the run though both have one number, and so does the next one after it was accepted.
    #[test]
    fn another_table_of_the_same_number_is_another_table() {
        let mut plan = sql_plan(crate::config::SourceType::Mysql, keyset(true, true));
        plan.base_query = crate::sql::Statement::in_test("SELECT * FROM t");
        let state = after_a_run_over(&plan, "shop\u{1e}1");
        for _ in 0..3 {
            let swapped = ScriptedCatalog::default()
                .schemas(&["shop\u{1e}1"])
                .same(Answer::refuted(Replaced::Logged));
            let mut src = ScriptedSource::over(swapped);
            let bound = bound_to_schemas(&plan, &mut src, &state).unwrap().unwrap();
            let key = bound.progress_key();
            assert!(state.progress().claim(key.clone()).is_err());
            state.cursors().update_with_column(&key, "7").unwrap();
        }
    }

    /// A command with no connection opens one only for a plan that has something to bind.
    #[test]
    fn a_command_binds_through_a_connection_of_its_own() {
        let postgres = crate::config::SourceType::Postgres;
        assert!(
            bound_to_source(ENGINES, &sql_plan(postgres, keyset(true, true)), &memory()).is_err()
        );
        assert!(
            bound_to_source(
                ENGINES,
                &sql_plan(postgres, ExtractionStrategy::Snapshot),
                &memory()
            )
            .unwrap()
            .is_none()
        );
        assert!(bound_to_source(ENGINES, &mongo_plan(keyset(true, false)), &memory()).is_err());
    }

    /// What `answers` make of a plan with `max_retries: 2` and no pause, and how many were asked for.
    fn asked(answers: &[Option<std::io::ErrorKind>]) -> (Bound, u32) {
        let mut plan = sql_plan(crate::config::SourceType::Postgres, keyset(true, true));
        plan.tuning.max_retries = 2;
        let mut asked = 0;
        let bound = asked_until_answered(&plan, "c.yaml", |attempt| {
            assert_eq!(attempt, asked);
            asked += 1;
            match answers[usize::try_from(attempt).unwrap()] {
                None => Ok(Some(plan.clone())),
                Some(kind) => {
                    let url = "postgresql://u@127.0.0.1:1/db";
                    Err(rivet_core::facade::unreachable::dial_failed(url, kind))
                }
            }
        });
        (bound, asked)
    }

    /// A dropped connection is dialled again within the run's retry budget and each retry is recorded; a closed port and a refusal are not retried.
    #[test]
    fn the_question_is_retried_as_the_runs_own_connection_is() {
        let reset = Some(std::io::ErrorKind::ConnectionReset);
        let (bound, times) = asked(&[reset, reset, None]);
        assert!(bound.plan.is_some() && bound.asked.error.is_none());
        assert_eq!((times, bound.asked.retries.len()), (3, 2));
        assert!(matches!(
            &bound.asked.retries[1],
            RunEvent::RetryAttempted { attempt: 2, reason, .. } if reason.contains("reset")
        ));

        let (bound, times) = asked(&[reset, reset, reset]);
        assert!(bound.asked.error.is_some());
        assert_eq!((times, bound.asked.retries.len()), (3, 2));

        let (bound, times) = asked(&[Some(std::io::ErrorKind::ConnectionRefused)]);
        let said = format!("{:#}", bound.asked.error.unwrap());
        assert!(said.contains("rivet doctor -c c.yaml"), "{said}");
        assert_eq!((times, bound.asked.retries.len()), (1, 0));

        let (bound, times) = asked(&[Some(std::io::ErrorKind::PermissionDenied)]);
        assert!(bound.asked.error.is_some());
        assert_eq!((times, bound.asked.retries.len()), (1, 0));
    }

    /// The run's open connection answers with no new one; a run whose open failed dials, and a plan with nothing to bind does neither.
    #[test]
    fn a_run_asks_over_the_connection_it_holds() {
        use crate::pipeline::job::meta_conn::MetaConn;
        let plan = sql_plan(crate::config::SourceType::Postgres, keyset(true, true));
        let held = ScriptedSource::over(ScriptedCatalog::default().schemas(&["", "ref"]));
        let mut meta = MetaConn::holding(&plan.source, held);
        let bound = bound_over_the_run(&plan, &mut meta, (&memory(), "c.yaml")).plan;
        assert_eq!(bound.unwrap().found_tables[0].name(), "ref.u");
        let mut none = MetaConn::empty(&plan.source);
        let unasked = bound_over_the_run(&plan, &mut none, (&memory(), "c.yaml"));
        assert!(unasked.plan.is_none() && unasked.asked.error.is_some());
        let full = sql_plan(
            crate::config::SourceType::Postgres,
            ExtractionStrategy::Snapshot,
        );
        let bound = bound_over_the_run(&full, &mut none, (&memory(), "c.yaml")).plan;
        assert!(bound.is_none());
    }

    /// Every retry of the binding question is on the run's record, and its error is what refuses the run.
    #[test]
    fn the_retries_of_the_question_are_on_the_runs_record() {
        let reset = Some(std::io::ErrorKind::ConnectionReset);
        let mut summary = crate::pipeline::RunSummary::new(&test_plan());
        asked(&[reset, None]).0.asked.told_to(&mut summary).unwrap();
        assert_eq!((summary.retries, summary.reconnects), (1, 1));
        let recorded = |s: &crate::pipeline::RunSummary| {
            let entries = s.journal.entries.iter();
            entries
                .filter(|e| matches!(e.event, RunEvent::RetryAttempted { .. }))
                .count()
        };
        assert_eq!(recorded(&summary), 1);
        let mut summary = crate::pipeline::RunSummary::new(&test_plan());
        let failed = asked(&[reset, reset, reset]).0.asked.told_to(&mut summary);
        assert!(failed.is_err());
        assert_eq!((summary.retries, recorded(&summary)), (2, 2));
    }

    /// A MongoDB plan is bound by its collection alone, and a listing that fails stops the run before its record.
    #[test]
    fn a_run_of_a_collection_is_stopped_by_a_failed_listing() {
        use crate::pipeline::job::meta_conn::MetaConn;
        let mongo = mongo_plan(keyset(true, false));
        let mut meta = MetaConn::empty(&mongo.source);
        assert!(bound_for_the_run(&mongo, &mut meta, (&memory(), "c.yaml")).is_err());
        let sql = sql_plan(crate::config::SourceType::Postgres, keyset(true, true));
        let bound = bound_for_the_run(
            &sql,
            &mut MetaConn::empty(&sql.source),
            (&memory(), "c.yaml"),
        )
        .unwrap();
        assert!(bound.asked.error.is_some());
    }
}
