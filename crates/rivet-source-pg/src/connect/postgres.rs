//! The PostgreSQL reads shared by the source engines: pinned-format transactions and the pooler probe.

use postgres::Client;

pub use crate::config::dial::postgres::connect_client;

/// Whether two implicit transactions land on different backend pids, as behind a transaction-mode pooler; a false negative only skips a warning.
pub(crate) fn detect_pg_transaction_pooler(client: &mut Client) -> bool {
    let pid1: Option<i32> = client
        .query_typed_one("SELECT pg_backend_pid()", &[])
        .ok()
        .and_then(|r| r.try_get(0).ok());
    let pid2: Option<i32> = client
        .query_typed_one("SELECT pg_backend_pid()", &[])
        .ok()
        .and_then(|r| r.try_get(0).ok());
    matches!((pid1, pid2), (Some(a), Some(b)) if a != b)
}

/// The text formats every format-dependent read runs under (UTC, ISO dates, postgres intervals, hex bytea), set for one transaction.
pub(crate) const TXN_FORMATS: &str = "SET LOCAL TimeZone = 'UTC'; SET LOCAL DateStyle = 'ISO, MDY'; \
     SET LOCAL IntervalStyle = 'postgres'; SET LOCAL bytea_output = 'hex'";

/// The stored bytes of a text as they are, from a database that does not check them: its server refuses a broken text with no column, and the reader names it. Led by `; `.
pub(crate) fn unchecked_text() -> &'static str {
    seeded!(
        "pg-broken-text-unnamed",
        "",
        "; SELECT pg_catalog.set_config('client_encoding', 'SQL_ASCII', true) \
         WHERE pg_catalog.current_setting('server_encoding') = 'SQL_ASCII'"
    )
}

/// The fifth format, for a reader of the server's own text of a value: a float in its shortest exact form.
const EXACT_FLOAT_TEXT: &str = "; SET LOCAL extra_float_digits = 3";

/// An open transaction that reads under [`TXN_FORMATS`]; dropped uncommitted, it rolls back.
pub(crate) struct PgTxnGuard<'a> {
    client: &'a mut Client,
    committed: bool,
}

impl<'a> PgTxnGuard<'a> {
    /// `BEGIN`, the formats and `more` (a further `SET LOCAL`, led by `; `) in one round trip.
    pub(crate) fn begin_with(
        client: &'a mut Client,
        more: &str,
    ) -> std::result::Result<Self, postgres::Error> {
        let txn = Self {
            client,
            committed: false,
        };
        txn.client
            .batch_execute(&format!("BEGIN; {TXN_FORMATS}{more}"))?;
        Ok(txn)
    }

    pub(crate) fn client_mut(&mut self) -> &mut Client {
        self.client
    }

    pub(crate) fn commit(mut self) -> std::result::Result<(), postgres::Error> {
        self.client.batch_execute("COMMIT")?;
        self.committed = true;
        Ok(())
    }
}

impl Drop for PgTxnGuard<'_> {
    fn drop(&mut self) {
        if !self.committed
            && let Err(e) = self.client.batch_execute("ROLLBACK")
        {
            log::warn!(target: "rivet::connect::postgres", "PgTxnGuard: ROLLBACK during drop failed: {e:#}");
        }
    }
}

/// Run `read` in a transaction of its own under [`TXN_FORMATS`], so its text is the same on every server and nothing is left on the session.
pub(crate) fn read_pinned<T>(
    client: &mut Client,
    read: impl FnOnce(&mut Client) -> std::result::Result<T, postgres::Error>,
) -> std::result::Result<T, postgres::Error> {
    read_under(client, "", read)
}

/// `SET LOCAL` for each limit that is on, led by `; `.
pub(crate) fn set_local_limits(limits: crate::tuning::StatementLimits) -> String {
    [
        ("statement_timeout", limits.statement_timeout_s),
        ("lock_timeout", limits.lock_timeout_s),
    ]
    .iter()
    .filter(|(_, seconds)| *seconds > 0)
    .map(|(name, seconds)| format!("; SET LOCAL {name} = '{seconds}s'"))
    .collect()
}

/// [`read_pinned`] under `limits`.
pub(crate) fn read_pinned_within<T>(
    client: &mut Client,
    limits: crate::tuning::StatementLimits,
    read: impl FnOnce(&mut Client) -> std::result::Result<T, postgres::Error>,
) -> std::result::Result<T, postgres::Error> {
    read_under(client, &set_local_limits(limits), read)
}

/// [`read_pinned`] with floats in their shortest exact text and the text of an unchecked database as stored, for a read whose values arrive as the server's text (`test_decoding`).
pub(crate) fn read_pinned_text<T>(
    client: &mut Client,
    read: impl FnOnce(&mut Client) -> std::result::Result<T, postgres::Error>,
) -> std::result::Result<T, postgres::Error> {
    read_under(
        client,
        &format!("{EXACT_FLOAT_TEXT}{}", unchecked_text()),
        read,
    )
}

/// [`read_pinned`] with only `pg_catalog` on the search path, so the server spells every other type name with its schema.
pub(crate) fn read_pinned_qualified<T>(
    client: &mut Client,
    read: impl FnOnce(&mut Client) -> std::result::Result<T, postgres::Error>,
) -> std::result::Result<T, postgres::Error> {
    read_under(client, "; SET LOCAL search_path = pg_catalog", read)
}

/// Run `read` between `BEGIN` with the formats and `more`, and `COMMIT`; a failed read rolls back.
fn read_under<T>(
    client: &mut Client,
    more: &str,
    read: impl FnOnce(&mut Client) -> std::result::Result<T, postgres::Error>,
) -> std::result::Result<T, postgres::Error> {
    let mut txn = PgTxnGuard::begin_with(client, more)?;
    let out = read(txn.client_mut())?;
    txn.commit()?;
    Ok(out)
}

/// The text cells of the first row `sql` answers, asked under [`TXN_FORMATS`] and `limits` in one round trip; none without a row.
pub(crate) fn text_row_within(
    client: &mut Client,
    limits: crate::tuning::StatementLimits,
    sql: &str,
) -> std::result::Result<Vec<Option<String>>, postgres::Error> {
    let asked = client.simple_query(&format!(
        "BEGIN; {TXN_FORMATS}{}; {sql}; COMMIT",
        set_local_limits(limits)
    ));
    if asked.is_err() {
        crate::error::best_effort(
            "postgres: rolling back a refused question",
            client.batch_execute("ROLLBACK"),
        );
    }
    asked.map(|answer| text_rows(&answer).next().unwrap_or_default())
}

/// The cells of each row of a simple query's answer.
pub(crate) fn text_rows(
    answer: &[postgres::SimpleQueryMessage],
) -> impl Iterator<Item = Vec<Option<String>>> {
    answer.iter().filter_map(|message| {
        let postgres::SimpleQueryMessage::Row(row) = message else {
            return None;
        };
        Some(
            (0..row.len())
                .map(|i| row.get(i).map(str::to_string))
                .collect(),
        )
    })
}

#[cfg(any(test, feature = "testkit"))]
pub use crate::test_stub::pg_wire as wire_recorder;

#[cfg(test)]
mod tests {
    use crate::connect::postgres::wire_recorder::{
        Answer, BEGIN_PINNED, BEGIN_PINNED_TEXT, answering_server, recording_server, sent,
    };

    /// Whether the pooler probe reads a transaction-mode pooler off a server that answers its pid statements with `answer`.
    fn pooled(answer: Answer) -> bool {
        let (url, _queries) = answering_server(answer);
        let mut client = crate::connect::postgres::connect_client(&url, None).unwrap();
        crate::connect::postgres::detect_pg_transaction_pooler(&mut client)
    }

    #[test]
    fn a_backend_pid_that_changes_between_two_statements_is_a_transaction_pooler() {
        assert!(pooled(Answer::Pids(vec![7, 8])));
    }

    #[test]
    fn a_backend_pid_that_stays_is_no_pooler_and_a_refused_probe_is_none_either() {
        assert!(!pooled(Answer::Pids(vec![7, 7])));
        assert!(!pooled(Answer::Error("XX000")));
    }

    #[test]
    fn the_dial_sends_no_statement() {
        let (url, queries) = recording_server();
        drop(crate::connect::postgres::connect_client(&url, None).unwrap());
        assert_eq!(sent(queries), Vec::<String>::new());
    }

    #[test]
    fn a_pinned_read_sets_the_four_formats_for_its_own_transaction_and_commits() {
        let (url, queries) = recording_server();
        let mut client = crate::connect::postgres::connect_client(&url, None).unwrap();
        let read = crate::connect::postgres::read_pinned(&mut client, |c| {
            c.batch_execute("SELECT 1").map(|()| 7)
        });
        assert_eq!(read.unwrap(), 7);
        drop(client);
        assert_eq!(sent(queries), [BEGIN_PINNED, "SELECT 1", "COMMIT"]);
    }

    #[test]
    fn a_pinned_text_read_sets_exact_floats_as_the_fifth_format_and_commits() {
        let (url, queries) = recording_server();
        let mut client = crate::connect::postgres::connect_client(&url, None).unwrap();
        let read = crate::connect::postgres::read_pinned_text(&mut client, |c| {
            c.batch_execute("SELECT 1").map(|()| 7)
        });
        assert_eq!(read.unwrap(), 7);
        drop(client);
        assert_eq!(sent(queries), [BEGIN_PINNED_TEXT, "SELECT 1", "COMMIT"]);
    }

    #[test]
    fn a_bounded_read_sets_its_limits_for_its_own_transaction_and_zero_sets_none() {
        let (url, queries) = recording_server();
        let mut client = crate::connect::postgres::connect_client(&url, None).unwrap();
        let read = |c: &mut postgres::Client, s| {
            let limits = crate::tuning::StatementLimits {
                statement_timeout_s: s,
                lock_timeout_s: s / 5,
                ..Default::default()
            };
            crate::connect::postgres::read_pinned_within(c, limits, |c| {
                c.batch_execute("SELECT 1").map(|()| 7)
            })
        };
        assert_eq!(read(&mut client, 10).unwrap(), 7);
        assert_eq!(read(&mut client, 0).unwrap(), 7);
        drop(client);
        assert_eq!(
            sent(queries),
            [
                format!("{BEGIN_PINNED}; SET LOCAL statement_timeout = '10s'; SET LOCAL lock_timeout = '2s'").as_str(),
                "SELECT 1",
                "COMMIT",
                BEGIN_PINNED,
                "SELECT 1",
                "COMMIT",
            ]
        );
    }

    /// A question asked in one exchange carries its transaction, formats and limits; a refused one leaves no transaction open.
    #[test]
    fn a_text_row_is_asked_in_one_exchange_and_a_refused_one_rolls_back() {
        let limits = crate::tuning::StatementLimits {
            statement_timeout_s: 10,
            lock_timeout_s: 0,
            ..Default::default()
        };
        for (question, refused) in [("SELECT 1", false), ("fail", true)] {
            let (url, queries) = recording_server();
            let mut client = crate::connect::postgres::connect_client(&url, None).unwrap();
            let row = crate::connect::postgres::text_row_within(&mut client, limits, question);
            assert_eq!(row.is_err(), refused);
            drop(client);
            let asked =
                format!("{BEGIN_PINNED}; SET LOCAL statement_timeout = '10s'; {question}; COMMIT");
            let sent = sent(queries);
            assert_eq!(sent.first(), Some(&asked));
            assert_eq!(
                sent.get(1).map(String::as_str),
                refused.then_some("ROLLBACK")
            );
        }
    }

    #[test]
    fn a_prepared_statement_is_recorded_and_left_unanswered() {
        let (url, queries) = recording_server();
        let mut client = crate::connect::postgres::connect_client(&url, None).unwrap();
        assert!(client.query("SELECT $1::int", &[&1i32]).is_err());
        assert_eq!(sent(queries), ["SELECT $1::int"]);
    }

    #[test]
    fn a_pinned_read_that_fails_rolls_back_and_returns_the_error() {
        let (url, queries) = recording_server();
        let mut client = crate::connect::postgres::connect_client(&url, None).unwrap();
        let read = crate::connect::postgres::read_pinned(&mut client, |c| c.batch_execute("fail"));
        assert_eq!(
            read.unwrap_err().as_db_error().map(|e| e.message()),
            Some("refused")
        );
        drop(client);
        assert_eq!(sent(queries), [BEGIN_PINNED, "fail", "ROLLBACK"]);
    }

    #[test]
    fn a_transaction_dropped_open_is_rolled_back() {
        let (url, queries) = recording_server();
        let mut client = crate::connect::postgres::connect_client(&url, None).unwrap();
        drop(crate::connect::postgres::PgTxnGuard::begin_with(&mut client, "").unwrap());
        drop(client);
        assert_eq!(sent(queries), [BEGIN_PINNED, "ROLLBACK"]);
    }
}
