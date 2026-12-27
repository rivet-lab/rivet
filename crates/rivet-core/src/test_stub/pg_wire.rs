//! An in-process PostgreSQL server that records what one client sends.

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
    /// One `int4` cell per execution: these pids in turn, the last one again once they run out.
    Pids(Vec<i32>),
    /// Each statement by the first script whose text it holds.
    Scripted(Vec<Script>),
    /// The script's description, and a cancel that comes after the statement's start was confirmed: the next command finds an aborted transaction.
    CancelledAfterBind(Script),
}

/// The answer to one prepared statement: its parameter and column type oids and its rows of binary cells.
pub struct Script {
    pub statement: &'static str,
    pub params: Vec<u32>,
    pub columns: Vec<u32>,
    pub rows: Vec<Vec<Option<Vec<u8>>>>,
}

/// A count as the wire writes it.
fn count(n: usize) -> [u8; 2] {
    u16::try_from(n)
        .unwrap_or_else(|e| test_panic!("{e:?}"))
        .to_be_bytes()
}

/// The script a statement chose.
fn picked(scripts: &[Script], at: usize) -> &Script {
    scripts
        .get(at)
        .unwrap_or_else(|| test_panic!("no script {at}"))
}

impl Script {
    /// The ParameterDescription and RowDescription of the statement.
    fn described(&self) -> Vec<u8> {
        let mut params = count(self.params.len()).to_vec();
        params.extend(self.params.iter().flat_map(|oid| oid.to_be_bytes()));
        let mut columns = count(self.columns.len()).to_vec();
        for oid in &self.columns {
            columns.extend(b"c\0");
            columns.extend([0u8; 6]);
            columns.extend(oid.to_be_bytes());
            columns.extend((-1i16).to_be_bytes());
            columns.extend((-1i32).to_be_bytes());
            columns.extend(1u16.to_be_bytes());
        }
        [message(b't', &params), message(b'T', &columns)].concat()
    }

    /// The DataRows of one execution from row `from`, at most `limit` of them when it is not 0, and how it ends: suspended at the limit, complete otherwise.
    fn executed(&self, from: usize, limit: usize) -> Vec<u8> {
        let mut out = Vec::new();
        let left = self.rows.iter().skip(from);
        let suspended = limit > 0 && left.len() >= limit;
        let rows = left.take(if suspended { limit } else { self.rows.len() });
        let sent = rows.len();
        for row in rows {
            let mut body = count(row.len()).to_vec();
            for cell in row {
                let len = cell.as_ref().map_or(-1, |c| {
                    i32::try_from(c.len()).unwrap_or_else(|e| test_panic!("{e:?}"))
                });
                body.extend(len.to_be_bytes());
                body.extend(cell.iter().flatten());
            }
            out.extend(message(b'D', &body));
        }
        if suspended {
            out.extend(message(b's', b""));
        } else {
            out.extend(message(b'C', format!("SELECT {sent}\0").as_bytes()));
        }
        out
    }
}

/// A PostgreSQL server for one client: every simple query is answered (with an error when it says `fail`); a prepared statement is recorded and the connection closed. The statements are handed over when the client leaves.
pub fn recording_server() -> (String, std::sync::mpsc::Receiver<Vec<String>>) {
    serve(None)
}

/// [`recording_server`], but every prepared statement is recorded and answered with `answer`.
pub fn answering_server(answer: Answer) -> (String, std::sync::mpsc::Receiver<Vec<String>>) {
    serve(Some(answer))
}

/// The row limit of an Execute message: its last four bytes, 0 for none.
fn row_limit(execute: &[u8]) -> usize {
    let limit = execute.last_chunk().map_or(0, |n| u32::from_be_bytes(*n));
    usize::try_from(limit).unwrap_or_else(|e| test_panic!("{e:?}"))
}

/// One backend message: its tag, its length and `body`.
fn message(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut out = vec![tag];
    out.extend(
        u32::try_from(body.len() + 4)
            .unwrap_or_else(|e| test_panic!("{e:?}"))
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
        .unwrap_or_else(|e| test_panic!("{e:?}"))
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
        .unwrap_or_else(|e| test_panic!("{e:?}"))
        .to_be_bytes()
        .to_vec();
    for cell in cells {
        match cell {
            Some(text) => {
                body.extend(
                    i32::try_from(text.len())
                        .unwrap_or_else(|e| test_panic!("{e:?}"))
                        .to_be_bytes(),
                );
                body.extend(text.as_bytes());
            }
            None => body.extend((-1i32).to_be_bytes()),
        }
    }
    message(b'D', &body)
}

/// The RowDescription of `columns` binary columns of type `oid` and `width` bytes.
fn binary_columns(columns: usize, oid: u32, width: i16) -> Vec<u8> {
    let mut body = u16::try_from(columns)
        .unwrap_or_else(|e| test_panic!("{e:?}"))
        .to_be_bytes()
        .to_vec();
    for i in 0..columns {
        body.extend(format!("c{i}\0").as_bytes());
        body.extend([0u8; 6]);
        body.extend(oid.to_be_bytes());
        body.extend(width.to_be_bytes());
        body.extend((-1i32).to_be_bytes());
        body.extend(1u16.to_be_bytes());
    }
    message(b'T', &body)
}

/// The RowDescription of `columns` bigint columns.
fn int8_columns(columns: usize) -> Vec<u8> {
    binary_columns(columns, 20, 8)
}

/// One DataRow of bigint cells in the binary format.
fn int8_row(cells: &[i64]) -> Vec<u8> {
    let mut body = u16::try_from(cells.len())
        .unwrap_or_else(|e| test_panic!("{e:?}"))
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
            .unwrap_or_else(|e| test_panic!("{e:?}"))
            .port()
    );
    let (queries_out, queries) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let (mut conn, _) = listener.accept().unwrap_or_else(|e| test_panic!("{e:?}"));
        conn.set_read_timeout(Some(std::time::Duration::from_secs(10)))
            .unwrap_or_else(|e| test_panic!("{e:?}"));
        let read_body = |conn: &mut std::net::TcpStream| -> Option<Vec<u8>> {
            let mut len = [0u8; 4];
            conn.read_exact(&mut len).ok()?;
            let mut body = vec![
                0u8;
                usize::try_from(u32::from_be_bytes(len))
                    .unwrap_or_else(|e| test_panic!("{e:?}"))
                    - 4
            ];
            conn.read_exact(&mut body).ok()?;
            Some(body)
        };
        let ready = b"Z\0\0\0\x05I";
        read_body(&mut conn).unwrap_or_else(|| test_panic!("startup"));
        conn.write_all(b"R\0\0\0\x08\0\0\0\0")
            .unwrap_or_else(|e| test_panic!("{e:?}"));
        conn.write_all(ready)
            .unwrap_or_else(|e| test_panic!("{e:?}"));
        let mut seen = Vec::new();
        let mut tag = [0u8; 1];
        let mut skipping = false;
        let mut executed = 0usize;
        let mut script = 0usize;
        let mut portal_at = 0usize;
        while conn.read_exact(&mut tag).is_ok() {
            let Some(body) = read_body(&mut conn) else {
                break;
            };
            let reply: Vec<u8> = match (tag[0], &answer) {
                (b'Q', _) => {
                    let sql = String::from_utf8_lossy(body.strip_suffix(b"\0").unwrap_or(&body))
                        .to_string();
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
                    let text = body.split(|b| *b == 0).nth(1).unwrap_or_default();
                    seen.push(String::from_utf8_lossy(text).to_string());
                    match answer {
                        None => break,
                        Some(Answer::Scripted(scripts)) => {
                            let sql = String::from_utf8_lossy(text);
                            let Some(at) = scripts.iter().position(|s| sql.contains(s.statement))
                            else {
                                break;
                            };
                            script = at;
                            message(b'1', b"")
                        }
                        Some(Answer::Error(sqlstate)) => {
                            skipping = true;
                            error(sqlstate)
                        }
                        Some(
                            Answer::CancelledAfterBind(_)
                            | Answer::Rows(..)
                            | Answer::Int8(..)
                            | Answer::Slot(..)
                            | Answer::Pids(..),
                        ) => message(b'1', b""),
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
                (b'D', Some(Answer::Pids(_))) => {
                    let mut reply = message(b't', &[0, 0]);
                    reply.extend(binary_columns(1, 23, 4));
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
                (b'D', Some(Answer::CancelledAfterBind(script))) => script.described(),
                (b'B', Some(Answer::CancelledAfterBind(_))) => {
                    skipping = true;
                    [message(b'2', b""), error("57014")].concat()
                }
                (b'E', Some(Answer::CancelledAfterBind(_))) => {
                    skipping = true;
                    error("25P02")
                }
                (b'D', Some(Answer::Scripted(scripts))) => picked(scripts, script).described(),
                (b'E', Some(Answer::Scripted(scripts))) => {
                    let limit = row_limit(&body);
                    if limit > 0 {
                        seen.push(format!("EXECUTE {limit}"));
                    }
                    let reply = picked(scripts, script).executed(portal_at, limit);
                    portal_at += limit;
                    reply
                }
                (b'B', Some(_)) => {
                    portal_at = 0;
                    message(b'2', b"")
                }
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
                (b'E', Some(Answer::Pids(pids))) => {
                    let pid = pids.get(executed).or(pids.last()).copied().unwrap_or(0);
                    executed += 1;
                    let mut body = 1u16.to_be_bytes().to_vec();
                    body.extend(4i32.to_be_bytes());
                    body.extend(pid.to_be_bytes());
                    let mut reply = message(b'D', &body);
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
        crate::lenient::best_effort("handing over the queries seen", queries_out.send(seen));
    });
    (url, queries)
}

/// The queries the server was sent, once the client has left.
pub fn sent(queries: std::sync::mpsc::Receiver<Vec<String>>) -> Vec<String> {
    queries
        .recv_timeout(std::time::Duration::from_secs(15))
        .unwrap_or_else(|e| test_panic!("the server reports its queries: {e:?}"))
}

/// What opens a pinned read.
pub const BEGIN_PINNED: &str = "BEGIN; SET LOCAL TimeZone = 'UTC'; SET LOCAL DateStyle = 'ISO, MDY'; \
     SET LOCAL IntervalStyle = 'postgres'; SET LOCAL bytea_output = 'hex'";

/// What opens a pinned read of the server's text of a value.
pub const BEGIN_PINNED_TEXT: &str = "BEGIN; SET LOCAL TimeZone = 'UTC'; SET LOCAL DateStyle = 'ISO, MDY'; \
     SET LOCAL IntervalStyle = 'postgres'; SET LOCAL bytea_output = 'hex'; \
     SET LOCAL extra_float_digits = 3";
