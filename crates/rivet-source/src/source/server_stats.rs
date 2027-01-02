//! What an operator asks a running database server, and the one form every engine answers in.

use crate::error::{Result, codes};
use crate::source::server_rows::ServerRows;
use std::time::{Duration, Instant};

rivet_core::enum_with_all! {
/// One question to a running server; every engine answers it under the same columns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServerQuestion {
    Health,
    ActiveSessions,
    BlockedSessions,
    TableSizes,
    TopQueries,
    ChangeLog,
}
}

/// The column that holds what a session runs.
const STATEMENT: &str = "statement";

/// The column that holds what the blocking session ran last.
const BLOCKER_STATEMENT: &str = "blocker_statement";

const MEASURES: &[&str] = &["measure", "value", "about"];

impl ServerQuestion {
    /// The columns of an answer, the same on every engine.
    pub fn columns(self) -> &'static [&'static str] {
        match self {
            Self::Health | Self::ChangeLog => MEASURES,
            Self::ActiveSessions => &[
                "session",
                "user",
                "database",
                "client",
                "state",
                "running_s",
                "transaction_s",
                "waits_for",
                "blocked_by",
                STATEMENT,
            ],
            Self::BlockedSessions => &[
                "session",
                "blocked_by",
                "waiting_s",
                "object",
                "lock",
                STATEMENT,
                "blocker_user",
                "blocker_client",
                "blocker_state",
                "blocker_transaction_s",
                BLOCKER_STATEMENT,
            ],
            Self::TableSizes => &[
                "table",
                "rows_estimate",
                "total_bytes",
                "statistics_at",
                "details",
            ],
            Self::TopQueries => &[STATEMENT, "calls", "total_ms", "details"],
        }
    }
}

/// The cells of an answer, in the order of [`ServerQuestion::columns`]; `None` where the server has no value.
pub type StatRows = Vec<Vec<Option<String>>>;

/// What one server answered.
#[derive(Debug, Default, PartialEq)]
pub struct StatAnswer {
    pub rows: StatRows,
    /// What the rows do not show by themselves.
    pub notes: Vec<String>,
    /// What could not be read at all, and what would show it.
    pub unseen: Vec<String>,
}

impl StatAnswer {
    /// Add the rows `read` gave; where the server refuses them to this login (`refused`), say that `grant` shows `what`.
    pub fn add(
        &mut self,
        read: Result<StatRows>,
        refused: fn(&anyhow::Error) -> bool,
        what: &str,
        grant: &str,
    ) -> Result<()> {
        match read {
            Ok(rows) => self.rows.extend(rows),
            Err(e) if refused(&e) => self.unseen.push(format!(
                "{what}: this login may not read it; {grant} shows it"
            )),
            Err(e) => return Err(e),
        }
        Ok(())
    }

    /// Add one `measure | value | about` row.
    pub fn measure(&mut self, name: &str, value: Option<String>, about: &str) {
        self.rows
            .push(vec![Some(name.to_string()), value, Some(about.to_string())]);
    }
}

/// How long one answer may take, all its statements together.
const ANSWER_SECONDS: u64 = 10;

/// The time left for the statements of one answer.
#[derive(Debug, Clone, Copy)]
pub struct AnswerLimit(Instant);

impl AnswerLimit {
    /// A limit that starts now.
    pub fn start() -> Self {
        Self(Instant::now())
    }

    /// Whole seconds left for the next statement, at least one, because 0 means no limit to a server.
    pub fn seconds_left(&self) -> u64 {
        match ANSWER_SECONDS.checked_sub(self.0.elapsed().as_secs()) {
            Some(left @ 1..) => left,
            Some(0) | None => 1,
        }
    }

    /// Whether the time is spent.
    fn is_spent(&self) -> bool {
        self.0.elapsed() >= Duration::from_secs(ANSWER_SECONDS)
    }
}

/// An open session of one engine that answers [`ServerQuestion`]s; it only reads.
pub trait ServerStats {
    /// The rows that answer `question`, of `schema` where the question takes one; each statement is stopped by the server at `limit`.
    fn answer(
        &mut self,
        question: ServerQuestion,
        schema: Option<&str>,
        limit: &AnswerLimit,
    ) -> Result<StatAnswer>;

    /// `statement` of another session without the values it spells out.
    fn without_values(&self, statement: &str) -> String;
}

/// What a question brought back.
#[derive(Debug, PartialEq)]
pub enum Told {
    Rows(ServerRows),
    /// The server showed nothing of it to this login; the text says why and what shows it.
    CannotTell(String),
}

/// How much of a statement an answer shows.
const STATEMENT_CHARS: usize = 200;

/// Ask `server` the `question`; every statement of another session comes back without its values.
pub fn ask(
    server: &mut dyn ServerStats,
    question: ServerQuestion,
    schema: Option<&str>,
) -> Result<Told> {
    let limit = AnswerLimit::start();
    let found = server.answer(question, schema, &limit).map_err(|e| {
        if limit.is_spent() {
            crate::error::coded(
                codes::SOURCE_STATEMENT_TIMEOUT,
                format!("the server did not answer within {ANSWER_SECONDS} s; the question was stopped. A busy server answers a narrower one, or the same one later"),
            )
        } else {
            e
        }
    })?;
    if found.rows.is_empty() && !found.unseen.is_empty() {
        return Ok(Told::CannotTell(found.unseen.join("; ")));
    }
    let columns = question.columns();
    let mut rows = Vec::with_capacity(found.rows.len());
    for cells in found.rows {
        if cells.len() != columns.len() {
            return Err(crate::error::coded(
                codes::INTERNAL_SOURCE_INVARIANT,
                format!(
                    "{question:?} answered {} cells for {} columns",
                    cells.len(),
                    columns.len()
                ),
            ));
        }
        let shown = columns.iter().zip(cells).map(|(column, cell)| {
            let cell = cell
                .filter(|cell| !cell.is_empty())
                .unwrap_or_else(|| "-".to_string());
            match [STATEMENT, BLOCKER_STATEMENT].contains(column) {
                true => shortened(&server.without_values(&cell)),
                false => cell,
            }
        });
        rows.push(shown.collect());
    }
    let notes: Vec<String> = found
        .notes
        .into_iter()
        .chain(found.unseen.into_iter().map(|u| format!("not shown: {u}")))
        .collect();
    Ok(Told::Rows(ServerRows {
        headers: columns.iter().map(ToString::to_string).collect(),
        rows,
        note: (!notes.is_empty()).then(|| notes.join("; ")),
    }))
}

/// `statement` on one line, cut to what an answer shows of it.
fn shortened(statement: &str) -> String {
    let line = statement.split_whitespace().collect::<Vec<_>>().join(" ");
    match line.char_indices().nth(STATEMENT_CHARS) {
        Some((end, _)) => format!("{}...", line.get(..end).unwrap_or_default()),
        None => line,
    }
}

#[cfg(test)]
mod tests {
    use crate::error::codes;
    use crate::source::server_stats::{
        AnswerLimit, ServerQuestion, ServerStats, StatAnswer, Told, ask,
    };

    /// A server that gives one scripted answer and hides the word "secret".
    struct Scripted(Option<crate::error::Result<StatAnswer>>);

    impl ServerStats for Scripted {
        fn answer(
            &mut self,
            _question: ServerQuestion,
            _schema: Option<&str>,
            limit: &AnswerLimit,
        ) -> crate::error::Result<StatAnswer> {
            assert!((1..=10).contains(&limit.seconds_left()));
            self.0.take().unwrap()
        }

        fn without_values(&self, statement: &str) -> String {
            statement.replace("secret", "?")
        }
    }

    fn told(answer: StatAnswer, question: ServerQuestion) -> crate::error::Result<Told> {
        ask(&mut Scripted(Some(Ok(answer))), question, None)
    }

    /// The statement columns of every question go through the engine's mask, whatever row they stand in.
    #[test]
    fn every_statement_column_is_masked_and_cut() {
        let mut masked = 0;
        for question in ServerQuestion::ALL {
            let long = format!("secret {}", "x".repeat(300));
            let row = vec![Some(long); question.columns().len()];
            let answer = StatAnswer {
                rows: vec![row],
                ..StatAnswer::default()
            };
            let Told::Rows(found) = told(answer, question).unwrap() else {
                panic!("rows");
            };
            assert_eq!(found.headers, question.columns());
            for (column, cell) in found.headers.iter().zip(&found.rows[0]) {
                let hidden = !cell.contains("secret");
                assert_eq!(hidden, column.ends_with("statement"), "{column}");
                assert_eq!(cell.len(), if hidden { 203 } else { 307 });
                masked += usize::from(hidden);
            }
        }
        assert_eq!(masked, 4);
    }

    /// A refused part is named; without any row the answer is that it cannot tell.
    #[test]
    fn what_a_login_may_not_read_is_said() {
        let denied = || Err(crate::error::coded(codes::SOURCE_QUERY_FAILED, "no"));
        let mut answer = StatAnswer::default();
        answer.add(denied(), |_| true, "locks", "VIEW").unwrap();
        assert!(answer.add(denied(), |_| false, "locks", "VIEW").is_err());
        let why = "locks: this login may not read it; VIEW shows it";
        assert_eq!(
            told(answer, ServerQuestion::Health).unwrap(),
            Told::CannotTell(why.into())
        );
        let mut answer = StatAnswer::default();
        answer.measure("m", None, "a");
        answer.add(denied(), |_| true, "locks", "VIEW").unwrap();
        answer.notes.push("n".into());
        let Told::Rows(found) = told(answer, ServerQuestion::Health).unwrap() else {
            panic!("rows");
        };
        assert_eq!(found.rows, [["m", "-", "a"]]);
        assert_eq!(found.note, Some(format!("n; not shown: {why}")));
    }

    /// A row of another width is a defect of the engine, and an early failure keeps its own error.
    #[test]
    fn a_row_of_another_width_and_an_early_failure_are_errors() {
        let answer = StatAnswer {
            rows: vec![vec![None]],
            ..StatAnswer::default()
        };
        let err = told(answer, ServerQuestion::Health).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_INTERNAL_SOURCE_INVARIANT", 6);
        let failed = Err(crate::error::coded(codes::SOURCE_QUERY_FAILED, "gone"));
        let err = ask(&mut Scripted(Some(failed)), ServerQuestion::Health, None).unwrap_err();
        assert_eq!(err.to_string(), "gone");
    }

    /// A spent limit still gives a server a second, never "no limit".
    #[test]
    fn a_spent_limit_is_never_no_limit() {
        let Some(long_ago) =
            std::time::Instant::now().checked_sub(std::time::Duration::from_secs(11))
        else {
            return;
        };
        let limit = AnswerLimit(long_ago);
        assert_eq!((limit.seconds_left(), limit.is_spent()), (1, true));
        assert!(!AnswerLimit::start().is_spent());
    }
}
