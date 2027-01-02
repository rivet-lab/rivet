//! What a command was told by the state, kept until one of its stores writes that table or takes a lease.

use crate::state::row::StateParam;
use std::any::Any;
use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard, PoisonError};

/// The rows one question was answered with, and the tables they came from.
struct Answer {
    tables: &'static [&'static str],
    rows: Box<dyn Any + Send>,
}

/// The answers that hold, and how often some were dropped.
#[derive(Default)]
struct Answers {
    by_question: HashMap<String, Answer>,
    dropped: u64,
}

/// The answers of the state to one command, shared by every store the command opens.
#[derive(Default)]
pub(crate) struct Kept(Mutex<Answers>);

/// A question on its way, which is kept only when nothing was dropped meanwhile.
pub(super) struct Asked {
    question: String,
    dropped: u64,
}

impl Kept {
    /// The answers, also after a thread panicked with them: an entry is put in or taken out whole.
    fn answers(&self) -> MutexGuard<'_, Answers> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The rows `sql` was answered with for `params`, or the question to ask.
    pub(super) fn rows<T: Clone + 'static>(
        &self,
        sql: &str,
        params: &[StateParam],
    ) -> Result<Vec<T>, Asked> {
        let question = format!("{sql} {params:?}");
        let answers = self.answers();
        let known = answers.by_question.get(&question);
        match known.and_then(|known| known.rows.downcast_ref::<Vec<T>>()) {
            Some(rows) => Ok(rows.clone()),
            None => Err(Asked {
                question,
                dropped: answers.dropped,
            }),
        }
    }

    /// Keep `rows` of `tables` as the answer to `asked`.
    pub(super) fn keep<T: Clone + Send + 'static>(
        &self,
        asked: Asked,
        tables: &'static [&'static str],
        rows: &[T],
    ) {
        let mut answers = self.answers();
        if answers.dropped == asked.dropped {
            let rows = Box::new(rows.to_vec());
            answers
                .by_question
                .insert(asked.question, Answer { tables, rows });
        }
    }

    /// Drop the answers from every table that `sql`, which writes, names.
    pub(super) fn written(&self, sql: &str) {
        let mut answers = self.answers();
        answers.dropped = answers.dropped.wrapping_add(1);
        answers
            .by_question
            .retain(|_, answer| !answer.tables.iter().any(|table| sql.contains(table)));
    }

    /// Drop every answer: what another process wrote is asked for again.
    pub(super) fn forget(&self) {
        let mut answers = self.answers();
        answers.dropped = answers.dropped.wrapping_add(1);
        answers.by_question.clear();
    }
}

#[cfg(test)]
mod tests {
    use crate::state::kept::Kept;
    use crate::state::{CommandState, StateStore};

    const SOURCE: &str = "postgres://h/d";

    /// The states every rule holds on: a file, and a PostgreSQL server when one is given.
    fn states(dir: &tempfile::TempDir) -> Vec<StateStore> {
        let path = dir.path().join("rivet.yaml").display().to_string();
        let file = StateStore::open(&path).unwrap();
        [Some(file), StateStore::postgres_for_test()]
            .into_iter()
            .flatten()
            .collect()
    }

    /// How many statements reading the cursor of `e` takes.
    fn reading(store: &StateStore) -> (Option<String>, usize) {
        let mut value = None;
        let sent = StateStore::sent_by(|| {
            value = store.cursors().get("e", SOURCE).unwrap().last_cursor_value;
        });
        (value, sent.len())
    }

    #[test]
    fn a_row_is_read_once_until_a_store_of_the_command_writes_it() {
        let dir = tempfile::tempdir().unwrap();
        for store in states(&dir) {
            store.cursors().update_legacy("e", "1").unwrap();
            let (value, asked) = reading(&store);
            assert_eq!((value.as_deref(), asked > 0), (Some("1"), true));
            assert_eq!(reading(&store), (Some("1".into()), 0));
            let command = CommandState::beside(&store);
            let worker = command.store().unwrap();
            assert_eq!(reading(&worker), (Some("1".into()), 0), "told to a worker");
            worker.cursors().update_legacy("e", "2").unwrap();
            assert_eq!(reading(&store).0.as_deref(), Some("2"));
        }
    }

    #[test]
    fn a_lease_asks_again_for_what_another_process_wrote() {
        let dir = tempfile::tempdir().unwrap();
        for store in states(&dir) {
            store.cursors().update_legacy("e", "1").unwrap();
            reading(&store);
            let other = StateStore::open_at_ref(store.state_ref()).unwrap();
            other.cursors().update_legacy("e", "2").unwrap();
            let _lease = store.leases().try_load_lease("kept-t").unwrap().unwrap();
            assert_eq!(reading(&store).0.as_deref(), Some("2"));
        }
    }

    #[test]
    fn what_a_unit_of_work_wrote_is_told_only_after_its_commit() {
        let dir = tempfile::tempdir().unwrap();
        for store in states(&dir) {
            store.cursors().update_legacy("e", "1").unwrap();
            reading(&store);
            let undone: crate::error::Result<()> = store.db.transaction(|| {
                store.cursors().update_legacy("e", "2")?;
                assert_eq!(reading(&store).0.as_deref(), Some("2"));
                Err(crate::error::coded(
                    crate::error::codes::INTERNAL_STATE_INVARIANT,
                    "undone",
                ))
            });
            assert!(undone.is_err());
            assert_eq!(reading(&store).0.as_deref(), Some("1"));
            let done = store
                .db
                .transaction(|| store.cursors().update_legacy("e", "3"));
            done.unwrap();
            assert_eq!(reading(&store).0.as_deref(), Some("3"));
        }
    }

    #[test]
    fn a_rehearsal_is_told_what_is_known_until_it_writes_it() {
        let dir = tempfile::tempdir().unwrap();
        for store in states(&dir) {
            store.cursors().update_legacy("e", "1").unwrap();
            reading(&store);
            let rehearsed: crate::error::Result<()> = store.db.rehearsal(|| {
                assert_eq!(reading(&store), (Some("1".into()), 0));
                store.cursors().update_legacy("e", "2")?;
                assert_eq!(reading(&store).0.as_deref(), Some("2"));
                Ok(())
            });
            rehearsed.unwrap();
            assert_eq!(reading(&store), (Some("1".into()), 0));
            let decided: crate::error::Result<()> = store.db.transaction(|| {
                assert!(reading(&store).1 > 0, "a transaction asks the state");
                Ok(())
            });
            decided.unwrap();
        }
    }

    #[test]
    fn an_answer_overtaken_by_a_write_is_not_kept() {
        let kept = Kept::default();
        let Err(asked) = kept.rows::<i64>("SELECT 1 FROM export_state", &[]) else {
            panic!("nothing was asked yet");
        };
        kept.written("UPDATE export_state SET prefix = ''");
        kept.keep(asked, &["export_state"], &[1_i64]);
        assert!(kept.rows::<i64>("SELECT 1 FROM export_state", &[]).is_err());
    }
}
