//! The PostgreSQL reads shared by the source engines: pinned-format transactions and the pooler probe.

use postgres::Client;

pub use crate::config::dial::postgres::connect_client;

/// Detect whether the connection is going through a transaction-mode pooler
/// (pgBouncer, Odyssey, etc.) by comparing backend PIDs across two implicit
/// transactions. Returns true when PIDs differ — impossible on a direct
/// connection or session-mode pooler where the same physical backend is kept.
///
/// False negatives are the rule behind an idle pooler (both statements land on
/// the same backend), so this feeds a warning and decides nothing.
pub(crate) fn detect_pg_transaction_pooler(client: &mut Client) -> bool {
    let pid1: Option<i32> = client
        .query_one("SELECT pg_backend_pid()", &[])
        .ok()
        .and_then(|r| r.try_get(0).ok());
    let pid2: Option<i32> = client
        .query_one("SELECT pg_backend_pid()", &[])
        .ok()
        .and_then(|r| r.try_get(0).ok());
    matches!((pid1, pid2), (Some(a), Some(b)) if a != b)
}

/// The text formats every format-dependent read runs under (UTC, ISO dates, postgres intervals, hex bytea), set for one transaction.
const TXN_FORMATS: &str = "SET LOCAL TimeZone = 'UTC'; SET LOCAL DateStyle = 'ISO, MDY'; \
     SET LOCAL IntervalStyle = 'postgres'; SET LOCAL bytea_output = 'hex'";

/// The fifth format, for a reader of the server's own text of a value: a float in its shortest exact form.
const EXACT_FLOAT_TEXT: &str = "; SET LOCAL extra_float_digits = 3";

/// An open transaction that reads under [`TXN_FORMATS`]; dropped uncommitted, it rolls back.
pub(crate) struct PgTxnGuard<'a> {
    client: &'a mut Client,
    committed: bool,
}

impl<'a> PgTxnGuard<'a> {
    /// `BEGIN` and the formats in one round trip.
    pub(crate) fn begin(client: &'a mut Client) -> std::result::Result<Self, postgres::Error> {
        Self::begin_with(client, "")
    }

    /// `BEGIN`, the formats and `more` (a further `SET LOCAL`, led by `; `) in one round trip.
    fn begin_with(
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
pub fn read_pinned<T>(
    client: &mut Client,
    read: impl FnOnce(&mut Client) -> std::result::Result<T, postgres::Error>,
) -> std::result::Result<T, postgres::Error> {
    read_under(client, "", read)
}

/// [`read_pinned`] under `SET LOCAL statement_timeout` of `statement_timeout_s` seconds, none when it is 0.
pub(crate) fn read_pinned_within<T>(
    client: &mut Client,
    statement_timeout_s: u64,
    read: impl FnOnce(&mut Client) -> std::result::Result<T, postgres::Error>,
) -> std::result::Result<T, postgres::Error> {
    let more = if statement_timeout_s > 0 {
        format!("; SET LOCAL statement_timeout = '{statement_timeout_s}s'")
    } else {
        String::new()
    };
    read_under(client, &more, read)
}

/// [`read_pinned`] with floats in their shortest exact text too, for a read whose values arrive as the server's text (`test_decoding`).
pub(crate) fn read_pinned_text<T>(
    client: &mut Client,
    read: impl FnOnce(&mut Client) -> std::result::Result<T, postgres::Error>,
) -> std::result::Result<T, postgres::Error> {
    read_under(client, EXACT_FLOAT_TEXT, read)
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

/// An in-process PostgreSQL server that records what one client sends.
#[cfg(any(test, feature = "testkit"))]
pub mod wire_recorder {
    use std::io::{Read, Write};

    /// What the server answers to every prepared statement.
    pub enum Answer {
        /// This many text columns and these rows of them; `None` is NULL.
        Rows(usize, Vec<Vec<Option<&'static str>>>),
        /// An error with this SQLSTATE and the message `refused`.
        Error(&'static str),
        /// One row of these `bigint` cells.
        Int8(Vec<i64>),
        /// One row of a `boolean` and a `bigint` cell, to a statement of one `text` parameter.
        Slot(bool, i64),
    }

    /// A PostgreSQL server for one client: every simple query is answered (with an error when it says `fail`); a prepared statement is recorded and the connection closed. The statements are handed over when the client leaves.
    #[cfg(test)]
    pub(crate) fn recording_server() -> (String, std::sync::mpsc::Receiver<Vec<String>>) {
        serve(None)
    }

    /// [`recording_server`], but every prepared statement is recorded and answered with `answer`.
    pub fn answering_server(answer: Answer) -> (String, std::sync::mpsc::Receiver<Vec<String>>) {
        serve(Some(answer))
    }

    /// One backend message: its tag, its length and `body`.
    fn message(tag: u8, body: &[u8]) -> Vec<u8> {
        let mut out = vec![tag];
        out.extend(
            u32::try_from(body.len() + 4)
                .unwrap_or_else(|e| panic!("{e:?}"))
                .to_be_bytes(),
        );
        out.extend(body);
        out
    }

    /// An ErrorResponse with `sqlstate` and the message `refused`.
    fn error(sqlstate: &str) -> Vec<u8> {
        message(
            b'E',
            format!("SERROR\0C{sqlstate}\0Mrefused\0\0").as_bytes(),
        )
    }

    /// The RowDescription of `columns` text columns.
    fn text_columns(columns: usize) -> Vec<u8> {
        let mut body = u16::try_from(columns)
            .unwrap_or_else(|e| panic!("{e:?}"))
            .to_be_bytes()
            .to_vec();
        for i in 0..columns {
            body.extend(format!("c{i}\0").as_bytes());
            body.extend([0u8; 6]);
            body.extend(25u32.to_be_bytes());
            body.extend((-1i16).to_be_bytes());
            body.extend((-1i32).to_be_bytes());
            body.extend(0u16.to_be_bytes());
        }
        message(b'T', &body)
    }

    /// One DataRow of text cells.
    fn data_row(cells: &[Option<&str>]) -> Vec<u8> {
        let mut body = u16::try_from(cells.len())
            .unwrap_or_else(|e| panic!("{e:?}"))
            .to_be_bytes()
            .to_vec();
        for cell in cells {
            match cell {
                Some(text) => {
                    body.extend(
                        i32::try_from(text.len())
                            .unwrap_or_else(|e| panic!("{e:?}"))
                            .to_be_bytes(),
                    );
                    body.extend(text.as_bytes());
                }
                None => body.extend((-1i32).to_be_bytes()),
            }
        }
        message(b'D', &body)
    }

    /// The RowDescription of `columns` bigint columns.
    fn int8_columns(columns: usize) -> Vec<u8> {
        let mut body = u16::try_from(columns)
            .unwrap_or_else(|e| panic!("{e:?}"))
            .to_be_bytes()
            .to_vec();
        for i in 0..columns {
            body.extend(format!("c{i}\0").as_bytes());
            body.extend([0u8; 6]);
            body.extend(20u32.to_be_bytes());
            body.extend(8i16.to_be_bytes());
            body.extend((-1i32).to_be_bytes());
            body.extend(1u16.to_be_bytes());
        }
        message(b'T', &body)
    }

    /// One DataRow of bigint cells in the binary format.
    fn int8_row(cells: &[i64]) -> Vec<u8> {
        let mut body = u16::try_from(cells.len())
            .unwrap_or_else(|e| panic!("{e:?}"))
            .to_be_bytes()
            .to_vec();
        for cell in cells {
            body.extend(8i32.to_be_bytes());
            body.extend(cell.to_be_bytes());
        }
        message(b'D', &body)
    }

    /// Accept one client and answer it until it leaves, a read times out, or a prepared statement arrives with no `answer` to give.
    fn serve(answer: Option<Answer>) -> (String, std::sync::mpsc::Receiver<Vec<String>>) {
        let listener = crate::test_stub::bind();
        let url = format!(
            "postgresql://u@127.0.0.1:{}/db",
            listener
                .local_addr()
                .unwrap_or_else(|e| panic!("{e:?}"))
                .port()
        );
        let (queries_out, queries) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let (mut conn, _) = listener.accept().unwrap_or_else(|e| panic!("{e:?}"));
            conn.set_read_timeout(Some(std::time::Duration::from_secs(10)))
                .unwrap_or_else(|e| panic!("{e:?}"));
            let read_body = |conn: &mut std::net::TcpStream| -> Option<Vec<u8>> {
                let mut len = [0u8; 4];
                conn.read_exact(&mut len).ok()?;
                let mut body = vec![
                    0u8;
                    usize::try_from(u32::from_be_bytes(len))
                        .unwrap_or_else(|e| panic!("{e:?}"))
                        - 4
                ];
                conn.read_exact(&mut body).ok()?;
                Some(body)
            };
            let ready = b"Z\0\0\0\x05I";
            read_body(&mut conn).unwrap_or_else(|| panic!("startup"));
            conn.write_all(b"R\0\0\0\x08\0\0\0\0")
                .unwrap_or_else(|e| panic!("{e:?}"));
            conn.write_all(ready).unwrap_or_else(|e| panic!("{e:?}"));
            let mut seen = Vec::new();
            let mut tag = [0u8; 1];
            // After an error the rest of the extended exchange is skipped up to its Sync.
            let mut skipping = false;
            while conn.read_exact(&mut tag).is_ok() {
                let Some(body) = read_body(&mut conn) else {
                    break;
                };
                let reply: Vec<u8> = match (tag[0], &answer) {
                    (b'Q', _) => {
                        let sql = String::from_utf8_lossy(&body[..body.len() - 1]).to_string();
                        let mut reply = if sql.contains("fail") {
                            error("XX000")
                        } else {
                            message(b'C', b"SET\0")
                        };
                        seen.push(sql);
                        reply.extend(ready);
                        reply
                    }
                    (b'P', answer) => {
                        // Parse: the statement name, then the statement text.
                        let text = body.split(|b| *b == 0).nth(1).unwrap_or_default();
                        seen.push(String::from_utf8_lossy(text).to_string());
                        match answer {
                            None => break,
                            Some(Answer::Error(sqlstate)) => {
                                skipping = true;
                                error(sqlstate)
                            }
                            Some(Answer::Rows(..)) => message(b'1', b""),
                            Some(Answer::Int8(..)) => message(b'1', b""),
                            Some(Answer::Slot(..)) => message(b'1', b""),
                        }
                    }
                    (b'S', Some(_)) => {
                        skipping = false;
                        ready.to_vec()
                    }
                    (_, Some(_)) if skipping => Vec::new(),
                    (b'D', Some(Answer::Rows(columns, _))) => {
                        let mut reply = message(b't', &[0, 0]);
                        reply.extend(text_columns(*columns));
                        reply
                    }
                    (b'D', Some(Answer::Int8(cells))) => {
                        let mut reply = message(b't', &[0, 0]);
                        reply.extend(int8_columns(cells.len()));
                        reply
                    }
                    (b'D', Some(Answer::Slot(..))) => {
                        let mut params = 1u16.to_be_bytes().to_vec();
                        params.extend(25u32.to_be_bytes());
                        let mut reply = message(b't', &params);
                        let mut body = 2u16.to_be_bytes().to_vec();
                        for (name, oid, len) in [("c0", 16u32, 1i16), ("c1", 20, 8)] {
                            body.extend(format!("{name}\0").as_bytes());
                            body.extend([0u8; 6]);
                            body.extend(oid.to_be_bytes());
                            body.extend(len.to_be_bytes());
                            body.extend((-1i32).to_be_bytes());
                            body.extend(1u16.to_be_bytes());
                        }
                        reply.extend(message(b'T', &body));
                        reply
                    }
                    (b'B', Some(_)) => message(b'2', b""),
                    (b'E', Some(Answer::Rows(_, rows))) => {
                        let mut reply: Vec<u8> = rows.iter().flat_map(|r| data_row(r)).collect();
                        reply.extend(message(b'C', format!("SELECT {}\0", rows.len()).as_bytes()));
                        reply
                    }
                    (b'E', Some(Answer::Int8(cells))) => {
                        let mut reply = int8_row(cells);
                        reply.extend(message(b'C', b"SELECT 1\0"));
                        reply
                    }
                    (b'E', Some(Answer::Slot(active, retained))) => {
                        let mut body = 2u16.to_be_bytes().to_vec();
                        body.extend(1i32.to_be_bytes());
                        body.push(u8::from(*active));
                        body.extend(8i32.to_be_bytes());
                        body.extend(retained.to_be_bytes());
                        let mut reply = message(b'D', &body);
                        reply.extend(message(b'C', b"SELECT 1\0"));
                        reply
                    }
                    (b'C', Some(_)) => message(b'3', b""),
                    _ => break,
                };
                if conn.write_all(&reply).is_err() {
                    break;
                }
            }
            let _ = queries_out.send(seen);
        });
        (url, queries)
    }

    /// The queries the server was sent, once the client has left.
    pub fn sent(queries: std::sync::mpsc::Receiver<Vec<String>>) -> Vec<String> {
        queries
            .recv_timeout(std::time::Duration::from_secs(15))
            .unwrap_or_else(|e| panic!("the server reports its queries: {e:?}"))
    }

    /// What opens a pinned read.
    pub const BEGIN_PINNED: &str = "BEGIN; SET LOCAL TimeZone = 'UTC'; SET LOCAL DateStyle = 'ISO, MDY'; \
         SET LOCAL IntervalStyle = 'postgres'; SET LOCAL bytea_output = 'hex'";

    /// What opens a pinned read of the server's text of a value.
    #[cfg(test)]
    pub(crate) const BEGIN_PINNED_TEXT: &str = "BEGIN; SET LOCAL TimeZone = 'UTC'; SET LOCAL DateStyle = 'ISO, MDY'; \
         SET LOCAL IntervalStyle = 'postgres'; SET LOCAL bytea_output = 'hex'; \
         SET LOCAL extra_float_digits = 3";
}

#[cfg(test)]
mod tests {
    use super::wire_recorder::{BEGIN_PINNED, BEGIN_PINNED_TEXT, recording_server, sent};

    #[test]
    fn the_dial_sends_no_statement() {
        let (url, queries) = recording_server();
        drop(super::connect_client(&url, None).unwrap());
        assert_eq!(sent(queries), Vec::<String>::new());
    }

    #[test]
    fn a_pinned_read_sets_the_four_formats_for_its_own_transaction_and_commits() {
        let (url, queries) = recording_server();
        let mut client = super::connect_client(&url, None).unwrap();
        let read = super::read_pinned(&mut client, |c| c.batch_execute("SELECT 1").map(|()| 7));
        assert_eq!(read.unwrap(), 7);
        drop(client);
        assert_eq!(sent(queries), [BEGIN_PINNED, "SELECT 1", "COMMIT"]);
    }

    #[test]
    fn a_pinned_text_read_sets_exact_floats_as_the_fifth_format_and_commits() {
        let (url, queries) = recording_server();
        let mut client = super::connect_client(&url, None).unwrap();
        let read =
            super::read_pinned_text(&mut client, |c| c.batch_execute("SELECT 1").map(|()| 7));
        assert_eq!(read.unwrap(), 7);
        drop(client);
        assert_eq!(sent(queries), [BEGIN_PINNED_TEXT, "SELECT 1", "COMMIT"]);
    }

    #[test]
    fn a_bounded_read_sets_the_statement_timeout_for_its_own_transaction_and_zero_sets_none() {
        let (url, queries) = recording_server();
        let mut client = super::connect_client(&url, None).unwrap();
        let read = |c: &mut postgres::Client, s| {
            super::read_pinned_within(c, s, |c| c.batch_execute("SELECT 1").map(|()| 7))
        };
        assert_eq!(read(&mut client, 10).unwrap(), 7);
        assert_eq!(read(&mut client, 0).unwrap(), 7);
        drop(client);
        assert_eq!(
            sent(queries),
            [
                format!("{BEGIN_PINNED}; SET LOCAL statement_timeout = '10s'").as_str(),
                "SELECT 1",
                "COMMIT",
                BEGIN_PINNED,
                "SELECT 1",
                "COMMIT",
            ]
        );
    }

    #[test]
    fn a_prepared_statement_is_recorded_and_left_unanswered() {
        let (url, queries) = recording_server();
        let mut client = super::connect_client(&url, None).unwrap();
        assert!(client.query("SELECT $1::int", &[&1i32]).is_err());
        assert_eq!(sent(queries), ["SELECT $1::int"]);
    }

    #[test]
    fn a_pinned_read_that_fails_rolls_back_and_returns_the_error() {
        let (url, queries) = recording_server();
        let mut client = super::connect_client(&url, None).unwrap();
        let read = super::read_pinned(&mut client, |c| c.batch_execute("fail"));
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
        let mut client = super::connect_client(&url, None).unwrap();
        drop(super::PgTxnGuard::begin(&mut client).unwrap());
        drop(client);
        assert_eq!(sent(queries), [BEGIN_PINNED, "ROLLBACK"]);
    }
}
