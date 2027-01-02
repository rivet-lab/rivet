//! One ClickHouse server over HTTP: how it is reached, what is sent again, and what it answered.

use crate::clickhouse::warehouse::ClickHouse;
use crate::error::codes;
use crate::load::target::Warehouse as _;
use crate::scalar::to_u64;
use anyhow::{Context as _, OrCode as _, Result};
use std::hash::{BuildHasher, RandomState};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime};

/// HTTP timeout for one ClickHouse call (20 min); one part's INSERT is seconds on a LAN.
const HTTP_TIMEOUT: Duration = Duration::from_mins(20);

/// Attempts per statement, the first included; retries back off 250 ms, 500 ms, 1 s, 2 s.
const MAX_ATTEMPTS: u32 = 5;

const RETRY_BASE_MS: u64 = 250;

/// Whether a statement may be sent again after a failure that leaves its outcome unknown.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Repeat {
    /// A second run changes nothing: a read, `IF NOT EXISTS`/`OR REPLACE` DDL, an insert into a log that collapses copies.
    Safe,
    /// A second run changes the result (EXCHANGE, RENAME, a plain `MergeTree` insert).
    Undelivered,
}

/// A body read as it is sent, which counts the bytes not handed to the connection yet.
struct Counted<R> {
    inner: R,
    left: Arc<AtomicU64>,
}

impl<R: std::io::Read> std::io::Read for Counted<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.left.fetch_sub(to_u64(n), Ordering::SeqCst);
        Ok(n)
    }
}

/// How one HTTP attempt failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Failure {
    /// The server never had the whole statement: no connection was made, or it broke before the end of the body.
    Unsent,
    /// The connection broke or timed out after the statement was sent.
    Transport,
    /// The server is overloaded or away, as its status or its exception says.
    Busy(u16, Option<u32>),
    /// The server answered with this status and `X-ClickHouse-Exception-Code`.
    Status(u16, Option<u32>),
}

/// Whether an exception says the server is overloaded: `TOO_MANY_SIMULTANEOUS_QUERIES` (202) or `TOO_MANY_PARTS` (252), which come as HTTP 500. The server answers 252 to an INSERT over `max_partitions_per_insert_block` too, which never passes, and only its text tells.
fn is_overload(exception: Option<u32>, text: &str) -> bool {
    match exception {
        Some(202) => true,
        Some(252) => !text.contains("Too many partitions for single INSERT block"),
        Some(_) | None => false,
    }
}

/// A statement the server answered with an error, as the loader's own calls would be coded.
pub(super) struct ServerRefusal {
    pub(super) status: u16,
    pub(super) exception: Option<u32>,
    pub(super) error: anyhow::Error,
}

/// How the server is reached and as whom.
pub(super) struct Server {
    url: crate::secret::Secret,
    user: String,
    password_env: String,
    /// A PEM file of extra root certificates for an `https://` URL.
    pub(super) ca_file: Option<String>,
    /// The operator allowed an `http://` `url` on a remote host.
    pub(super) allow_plaintext: bool,
    client: OnceLock<reqwest::blocking::Client>,
    /// Where every statement the server answered is recorded under its query id.
    pub(super) journal: crate::load::result::JobJournal,
}

impl Server {
    /// A server at `url`; nothing is contacted until a method runs.
    pub(super) fn new(url: &str, user: &str, password_env: &str) -> Self {
        Self {
            url: url.trim_end_matches('/').into(),
            user: user.to_string(),
            password_env: password_env.to_string(),
            ca_file: None,
            allow_plaintext: false,
            client: OnceLock::new(),
            journal: Default::default(),
        }
    }

    /// The server's address as the load ledger names it.
    pub(super) fn key(&self) -> String {
        ClickHouse.server_key(self.url.server())
    }

    fn client(&self) -> Result<&reqwest::blocking::Client> {
        if let Some(c) = self.client.get() {
            return Ok(c);
        }
        crate::config::url::require_https_clickhouse_url(&self.url, self.allow_plaintext)?;
        let c = http_client(self.ca_file.as_deref())?;
        Ok(self.client.get_or_init(|| c))
    }

    /// The password `password_env` names.
    fn password(&self) -> Result<crate::secret::Secret> {
        crate::host_env::operator_var(&self.password_env)
            .map(crate::secret::Secret::new)
            .or_code(&codes::CONFIG_SECRET_UNSET)
            .with_context(|| {
                format!(
                    "ClickHouse load: `password_env` names `{}`, which is not set",
                    self.password_env
                )
            })
    }

    /// POST `body` with `params`, waiting for the statement to finish and retrying what `repeat` allows.
    pub(super) fn post(
        &self,
        params: &[(&str, &str)],
        body: bytes::Bytes,
        repeat: Repeat,
    ) -> Result<String> {
        let pass = self.password()?;
        let client = self.client()?;
        attempts(repeat, || {
            Ok(self.send_once(client, &pass, params, body.clone().into()))
        })
    }

    /// [`Self::post`] of the body `open` gives with its size, opened again for every attempt and never held whole.
    pub(super) fn post_stream<R: std::io::Read + Send + 'static>(
        &self,
        params: &[(&str, &str)],
        open: impl Fn() -> Result<(R, u64)>,
        repeat: Repeat,
    ) -> Result<String> {
        let pass = self.password()?;
        let client = self.client()?;
        attempts(repeat, || {
            let (inner, size) = open()?;
            let left = Arc::new(AtomicU64::new(size));
            let body = Counted {
                inner,
                left: Arc::clone(&left),
            };
            let body = reqwest::blocking::Body::sized(body, size);
            let sent = self.send_once(client, &pass, params, body);
            let unsent = left.load(Ordering::SeqCst) > 0;
            Ok(sent.map_err(|(failure, err)| match failure {
                Failure::Transport if unsent => (Failure::Unsent, err),
                Failure::Unsent | Failure::Transport | Failure::Busy(..) | Failure::Status(..) => {
                    (failure, err)
                }
            }))
        })
    }

    /// One HTTP attempt: the response text, or how it failed and why.
    fn send_once(
        &self,
        client: &reqwest::blocking::Client,
        pass: &crate::secret::Secret,
        params: &[(&str, &str)],
        body: reqwest::blocking::Body,
    ) -> std::result::Result<String, (Failure, anyhow::Error)> {
        let resp = client
            .post(self.url.expose())
            .basic_auth(&self.user, Some(pass.expose()))
            .query(&[("wait_end_of_query", "1")])
            .query(&never_a_duplicate())
            .query(params)
            .body(body)
            .send()
            .map_err(|e| {
                let failure = if e.is_connect() {
                    Failure::Unsent
                } else {
                    Failure::Transport
                };
                let raw = self.url.expose();
                let url = crate::redact::redact_secrets(raw);
                let err = crate::unreachable::describe_http_error(
                    raw,
                    crate::error::Surface::ClickhouseLoad,
                    e,
                );
                (
                    failure,
                    err.context(format!("ClickHouse HTTP request to {url} failed")),
                )
            })?;
        let status = resp.status();
        let code = resp
            .headers()
            .get("X-ClickHouse-Exception-Code")
            .and_then(|v| v.to_str().ok()?.parse().ok());
        if let Some(id) = query_id(resp.headers()) {
            self.journal.record(crate::load::result::WarehouseJob {
                id,
                ..Default::default()
            });
        }
        let text = resp.text().map_err(|e| {
            (
                Failure::Transport,
                anyhow::Error::surfaced(&codes::LOAD_WAREHOUSE_UNAVAILABLE, e)
                    .context("reading the ClickHouse HTTP response"),
            )
        })?;
        match status.is_success() {
            true => Ok(seeded!(
                "clickhouse-unsorted-log-unchecked",
                text.trim(),
                text.trim_end_matches('\n')
            )
            .to_string()),
            false => {
                let said = format!(
                    "ClickHouse (HTTP {status}): {}{}",
                    trim_ch_error(&text),
                    way_out(code)
                );
                let status = status.as_u16();
                Err(match is_overload(code, &text) {
                    true => (
                        Failure::Busy(status, code),
                        crate::error::coded(codes::LOAD_WAREHOUSE_UNAVAILABLE, said),
                    ),
                    false => (
                        match crate::load::is_busy_status(status) {
                            true => Failure::Busy(status, code),
                            false => Failure::Status(status, code),
                        },
                        crate::load::warehouse_http_error(status, said),
                    ),
                })
            }
        }
    }

    /// Run one idempotent SQL statement and return its output.
    pub(super) fn query(&self, sql: &str) -> Result<String> {
        self.post(
            &[],
            bytes::Bytes::copy_from_slice(sql.as_bytes()),
            Repeat::Safe,
        )
    }

    /// One statement sent once: its output, or the refusal the server answered it with.
    pub(super) fn ask_once(&self, sql: &str) -> Result<std::result::Result<String, ServerRefusal>> {
        let body = bytes::Bytes::copy_from_slice(sql.as_bytes());
        match self.send_once(self.client()?, &self.password()?, &[], body.into()) {
            Ok(text) => Ok(Ok(text)),
            Err((Failure::Busy(status, exception) | Failure::Status(status, exception), error)) => {
                Ok(Err(ServerRefusal {
                    status,
                    exception,
                    error,
                }))
            }
            Err((_, error)) => Err(error),
        }
    }

    /// Run one SQL statement that must not run twice unless it never reached the server.
    pub(super) fn query_once(&self, sql: &str) -> Result<String> {
        self.post(
            &[],
            bytes::Bytes::copy_from_slice(sql.as_bytes()),
            Repeat::Undelivered,
        )
    }

    /// A single `u64` from a `SELECT` returning one number.
    pub(super) fn number(&self, sql: &str) -> Result<u64> {
        let out = self.query(sql)?;
        out.parse::<u64>()
            .or_code(&codes::LOAD_WAREHOUSE_ANSWER_UNREADABLE)
            .with_context(|| format!("ClickHouse returned `{out}` for `{sql}`"))
    }
}

/// Calls `send` until it succeeds or fails in a way `repeat` does not allow another attempt after.
fn attempts(
    repeat: Repeat,
    mut send: impl FnMut() -> Result<std::result::Result<String, (Failure, anyhow::Error)>>,
) -> Result<String> {
    let mut attempt = 1_u32;
    loop {
        let (failure, err) = match send()? {
            Ok(text) => return Ok(text),
            Err(e) => e,
        };
        if !retry_after(failure, repeat, attempt) {
            return Err(err.context(format!(
                "ClickHouse statement failed on attempt {attempt} of {MAX_ATTEMPTS}"
            )));
        }
        log::warn!(target: "rivet::load::clickhouse", "ClickHouse attempt {attempt} failed, retrying: {err:#}");
        std::thread::sleep(Duration::from_millis(crate::tuning::retry_backoff_ms(
            RETRY_BASE_MS,
            attempt,
            0,
        )));
        attempt += 1;
    }
}

/// Whether attempt `attempt` failing with `failure` earns another for a `repeat` statement.
fn retry_after(failure: Failure, repeat: Repeat, attempt: u32) -> bool {
    let transient = match failure {
        Failure::Unsent => true,
        Failure::Transport | Failure::Busy(..) => repeat == Repeat::Safe,
        Failure::Status(..) => false,
    };
    transient && attempt < MAX_ATTEMPTS
}

/// The id ClickHouse gave the statement it answered (`X-ClickHouse-Query-Id`), when it sent one.
fn query_id(headers: &reqwest::header::HeaderMap) -> Option<String> {
    headers
        .get("X-ClickHouse-Query-Id")
        .and_then(|v| v.to_str().ok())
        .filter(|id| !id.is_empty())
        .map(str::to_string)
}

/// Settings under which the server keeps an insert equal to an earlier one; since 26.2 it ignores `insert_deduplicate`, so a token no other request carries sets each insert apart.
fn never_a_duplicate() -> [(&'static str, String); 2] {
    let token = format!(
        "rivet-{:016x}{:016x}",
        RandomState::new().hash_one(std::process::id()),
        RandomState::new().hash_one(SystemTime::now())
    );
    let (deduplicate, token) = seeded!(
        "clickhouse-drops-an-equal-part",
        ("1", String::new()),
        ("0", token)
    );
    [
        ("insert_deduplicate", deduplicate.to_string()),
        ("insert_deduplication_token", token),
    ]
}

/// The HTTP client, trusting `ca_file`'s certificates beside the built-in roots.
fn http_client(ca_file: Option<&str>) -> Result<reqwest::blocking::Client> {
    let extra = match ca_file {
        Some(path) => crate::http::ca_certificates(
            "ClickHouse load",
            "load.ca_file",
            path,
            &codes::LOAD_TLS_CA_INVALID,
        )?,
        None => Vec::new(),
    };
    crate::http::blocking_client(extra)
        .or_code(&codes::INTERNAL_LOAD_INVARIANT)?
        .timeout(HTTP_TIMEOUT)
        .pool_max_idle_per_host(0)
        .build()
        .or_code(&codes::INTERNAL_LOAD_INVARIANT)
        .context("building the ClickHouse HTTP client")
}

/// Two tab-separated counts, as a `SELECT a, b … FORMAT TSV` returns them.
pub(super) fn parse_pair(tsv: &str) -> Option<(u64, u64)> {
    let (a, b) = tsv.trim().split_once('\t')?;
    Some((a.parse().ok()?, b.parse().ok()?))
}

/// `TOO_MANY_PARTS` in `X-ClickHouse-Exception-Code`.
const TOO_MANY_PARTS: u32 = 252;

/// What the operator changes for an answer whose own words do not say it.
fn way_out(exception: Option<u32>) -> &'static str {
    match exception {
        Some(TOO_MANY_PARTS) => {
            "\n  Hint: one insert touched too many partitions, or the table has too many unmerged \
             parts. Set a coarser `granularity:` under the export's `load.partition:` (`month` for \
             `day`) before the first load; for a table already loaded, whose partitions stay as \
             they are, raise `max_partitions_per_insert_block` for the load's user. Or let the \
             merges finish. Then load again"
        }
        _ => "",
    }
}

/// The head of a ClickHouse error, without its stack trace.
fn trim_ch_error(text: &str) -> String {
    text.lines()
        .take(6)
        .collect::<Vec<_>>()
        .join("\n")
        .chars()
        .take(4000)
        .collect()
}

#[cfg(test)]
mod tests {
    use crate::clickhouse::server::{
        MAX_ATTEMPTS, Repeat, Server, http_client, never_a_duplicate, parse_pair, query_id,
        retry_after, trim_ch_error, way_out,
    };
    use crate::scalar::to_u64;

    /// Only a table with too many parts is answered with what to change.
    #[test]
    fn only_too_many_parts_gets_a_way_out() {
        let said = way_out(Some(252));
        assert!(
            said.starts_with("\n  Hint: ") && said.contains("`max_partitions_per_insert_block`"),
            "{said}"
        );
        assert_eq!([way_out(Some(60)), way_out(None)], ["", ""]);
    }

    /// Two requests ask for no deduplication and carry different tokens.
    #[test]
    fn no_two_requests_look_like_one_insert_to_the_server() {
        let ([off, a], [_, b]) = (never_a_duplicate(), never_a_duplicate());
        assert_eq!(off, ("insert_deduplicate", "0".to_string()));
        assert_eq!(a.0, "insert_deduplication_token");
        assert_eq!(a.1.len(), "rivet-".len() + 32, "{a:?}");
        assert_ne!(a.1, b.1);
    }

    #[test]
    fn a_failed_request_does_not_print_the_urls_password() {
        crate::host_env::set("RIVET_CH_REDACT_TEST_PASSWORD", "x");
        let server = Server::new(
            "http://u:hunter2@127.0.0.1:1",
            "u",
            "RIVET_CH_REDACT_TEST_PASSWORD",
        );
        let err = format!("{:#}", server.query("SELECT 1").unwrap_err());
        assert!(
            !err.contains("hunter2") && err.contains("127.0.0.1:1"),
            "{err}"
        );
    }

    /// A server that answers 401 with the request it got does not put the Basic credential in the printed error.
    #[test]
    fn an_echoed_basic_credential_is_not_printed() {
        use base64::Engine as _;
        use std::io::{BufRead, BufReader, Read, Write};
        let listener = crate::test_stub::bind();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let (mut head, mut length) = (String::new(), 0usize);
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line.trim_end().is_empty() {
                    break;
                }
                if let Some((k, v)) = line.split_once(':')
                    && k.eq_ignore_ascii_case("content-length")
                {
                    length = v.trim().parse().unwrap();
                }
                head.push_str(line.trim_end());
                head.push_str(" | ");
            }
            reader.read_exact(&mut vec![0u8; length]).unwrap();
            write!(
                stream,
                "HTTP/1.1 401 Unauthorized\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{head}",
                head.len()
            )
            .unwrap();
        });
        let password = "Cq3a9e1f07b2c4d85@:/?#&\u{c9}zZk6b1d0c7e9a2f4";
        crate::host_env::set("RIVET_CH_ECHO_TEST_PASSWORD", password);
        let server = Server::new(
            &format!("http://{addr}"),
            "rivet",
            "RIVET_CH_ECHO_TEST_PASSWORD",
        );
        let shown = crate::redact::redact_error(&server.query_once("SELECT 1").unwrap_err());
        let sent = base64::engine::general_purpose::STANDARD.encode(format!("rivet:{password}"));
        assert!(
            shown.to_lowercase().contains("authorization: basic"),
            "{shown}"
        );
        assert!(!shown.contains(&sent[..16]), "{shown}");
        assert!(!shown.contains(&sent[sent.len() - 16..]), "{shown}");
    }

    /// An empty `X-ClickHouse-Query-Id` names no statement.
    #[test]
    fn an_empty_query_id_names_no_statement() {
        let mut headers = reqwest::header::HeaderMap::new();
        assert_eq!(query_id(&headers), None);
        headers.insert("X-ClickHouse-Query-Id", "".parse().unwrap());
        assert_eq!(query_id(&headers), None);
        headers.insert("X-ClickHouse-Query-Id", "q-1".parse().unwrap());
        assert_eq!(query_id(&headers).as_deref(), Some("q-1"));
    }

    /// Every statement ClickHouse answers is journaled under the query id it sent back.
    #[test]
    fn an_answered_statement_is_journaled_under_its_query_id() {
        use std::io::{BufRead, BufReader, Read, Write};
        let listener = crate::test_stub::bind();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            for (n, stream) in listener.incoming().take(2).enumerate() {
                let mut stream = stream.unwrap();
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut length = 0usize;
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    let line = line.trim_end();
                    if line.is_empty() {
                        break;
                    }
                    if let Some((k, v)) = line.split_once(':')
                        && k.eq_ignore_ascii_case("content-length")
                    {
                        length = v.trim().parse().unwrap();
                    }
                }
                let mut body = vec![0u8; length];
                reader.read_exact(&mut body).unwrap();
                let id = if n == 0 {
                    "X-ClickHouse-Query-Id: q-123\r\n"
                } else {
                    ""
                };
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\n{id}Content-Length: 1\r\nConnection: close\r\n\r\n1"
                )
                .unwrap();
            }
        });
        crate::host_env::set("RIVET_CH_JOURNAL_TEST_PASSWORD", "x");
        let journal = crate::load::result::JobJournal::new(true);
        let mut server = Server::new(
            &format!("http://{addr}"),
            "u",
            "RIVET_CH_JOURNAL_TEST_PASSWORD",
        );
        server.journal = journal.clone();
        assert_eq!(server.query("SELECT 1").unwrap(), "1");
        assert_eq!(server.query("SELECT 1").unwrap(), "1");
        let ids: Vec<String> = journal.jobs().into_iter().map(|j| j.id).collect();
        assert_eq!(ids, ["q-123"], "an answer without an id records nothing");
    }

    /// The first statement of a remote `http://` loader is refused by code before any socket opens.
    #[test]
    fn a_remote_plaintext_url_is_refused_when_the_client_is_built() {
        let server = |url: &str| Server::new(url, "u", "P");
        let e = server("http://ch.internal:8123/").client().unwrap_err();
        assert_eq!(
            crate::error::error_code(&e),
            Some("RIVET_CONFIG_REMOTE_PLAINTEXT")
        );
        let text = format!("{e:#}");
        assert!(text.contains("`ch.internal:8123`"), "{text}");
        assert!(text.contains("load.allow_plaintext: true"), "{text}");
        for ok in ["https://ch.internal:8443", "http://127.0.0.1:8123"] {
            assert!(server(ok).client().is_ok(), "{ok}");
        }
        let mut allowed = server("http://ch.internal:8123");
        allowed.allow_plaintext = true;
        assert!(allowed.client().is_ok());
    }

    /// A lost answer is resent only where a second run is harmless.
    #[test]
    fn only_a_harmless_repeat_is_resent_and_never_past_the_budget() {
        use crate::clickhouse::server::Failure::*;
        use crate::clickhouse::server::Repeat::*;
        for repeat in [Safe, Undelivered] {
            assert!(retry_after(Unsent, repeat, 1), "{repeat:?}");
            assert!(retry_after(Unsent, repeat, MAX_ATTEMPTS - 1), "{repeat:?}");
            assert!(!retry_after(Unsent, repeat, MAX_ATTEMPTS), "{repeat:?}");
            assert!(
                !retry_after(Status(500, Some(349)), repeat, 1),
                "a NULL key"
            );
            assert!(
                !retry_after(Status(400, Some(62)), repeat, 1),
                "a syntax error"
            );
            assert!(!retry_after(Status(403, None), repeat, 1), "auth");
        }
        assert!(retry_after(Transport, Safe, 1));
        assert!(!retry_after(Transport, Undelivered, 1));
        for busy in [Busy(503, None), Busy(500, Some(252))] {
            assert!(retry_after(busy, Safe, 1), "{busy:?}");
            assert!(!retry_after(busy, Undelivered, 1), "{busy:?}");
        }
        assert!(!retry_after(Transport, Safe, MAX_ATTEMPTS));
        assert_eq!(MAX_ATTEMPTS, 5);
    }

    /// `load.ca_file` is read when the client is built.
    #[test]
    fn a_ca_file_must_exist_and_hold_a_certificate() {
        const CA: &str = "-----BEGIN CERTIFICATE-----
MIIBhzCCAS2gAwIBAgIUWztYYpCs1NyMKmvB7Bax29YmgMowCgYIKoZIzj0EAwIw
GDEWMBQGA1UEAwwNcml2ZXQtdGVzdC1jYTAgFw0yNjA5MjkyMDAyNDJaGA8yMTI2
MDkwNTIwMDI0MlowGDEWMBQGA1UEAwwNcml2ZXQtdGVzdC1jYTBZMBMGByqGSM49
AgEGCCqGSM49AwEHA0IABDnl0o+5mROtcCyvAOytFappXSft92U7GqO9OZ1F3yD+
WIdop7cCa/fMfPgTmZFsU4MUAD+7kclPWub8WFCPikGjUzBRMB0GA1UdDgQWBBSO
1pHNF9NUPaPAMrTPsin0x+VbCDAfBgNVHSMEGDAWgBSO1pHNF9NUPaPAMrTPsin0
x+VbCDAPBgNVHRMBAf8EBTADAQH/MAoGCCqGSM49BAMCA0gAMEUCIHphUR1wZCCD
XuvoDdmSxlWD2Luc2HNVLlb0+FfdTP66AiEA/kHRfo1HOlxB43y04rUf4ViuH1Fd
J10BsZgn5wxFlM4=
-----END CERTIFICATE-----
";
        let dir = tempfile::tempdir().unwrap();
        let write = |name: &str, body: &str| {
            let p = dir.path().join(name);
            std::fs::write(&p, body).unwrap();
            p.display().to_string()
        };
        let missing = dir.path().join("absent.pem").display().to_string();
        let err = format!("{:#}", http_client(Some(&missing)).unwrap_err());
        assert!(
            err.contains("cannot read `load.ca_file`") && err.contains(&missing),
            "{err}"
        );
        let junk = write("junk.pem", "not a certificate\n");
        let err = format!("{:#}", http_client(Some(&junk)).unwrap_err());
        assert!(
            err.contains("holds no PEM certificate") && err.contains(&junk),
            "{err}"
        );
        assert!(http_client(Some(&write("ca.pem", CA))).is_ok());
        assert!(http_client(None).is_ok());
        assert_eq!(
            crate::error::error_code(&http_client(Some(&junk)).unwrap_err()),
            Some("RIVET_LOAD_TLS_CA_INVALID")
        );
    }
    #[test]
    fn two_counts_are_read_only_when_both_are_there() {
        assert_eq!(parse_pair("7\t3\n"), Some((7, 3)));
        assert_eq!(parse_pair("7"), None);
        assert_eq!(parse_pair("x\t3"), None);
    }

    #[test]
    fn an_error_keeps_its_head_without_the_stack_trace() {
        let long = format!("Code: 60. DB::Exception: x\n{}", "trace\n".repeat(20));
        let trimmed = trim_ch_error(&long);
        assert_eq!(trimmed.lines().count(), 6, "the head, not the stack trace");
        assert!(trimmed.starts_with("Code: 60."));
    }

    /// A server that breaks the first `broken` connections after `after` bytes of the request and answers the rest; its URL and the bytes of every connection.
    fn breaking_server(broken: usize, after: usize) -> (String, std::sync::mpsc::Receiver<usize>) {
        use std::io::{Read as _, Write as _};
        let listener = crate::test_stub::bind();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let (seen, got) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            for (i, conn) in listener.incoming().enumerate() {
                let mut conn = conn.unwrap();
                let (mut read, mut buf) = (0, vec![0_u8; 64 * 1024]);
                let most = if i < broken { after } else { BODY };
                while read < most {
                    read += conn.read(&mut buf).unwrap();
                }
                seen.send(read).unwrap();
                if i >= broken {
                    conn.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
                        .unwrap();
                }
            }
        });
        (url, got)
    }

    /// The bytes of a streamed body.
    const BODY: usize = 32 << 20;

    /// An insert that must not run twice is sent again from the start when its connection broke before the end of the body, and not when the answer was lost.
    #[test]
    fn a_streamed_insert_broken_midway_is_sent_again_whole() {
        let opened = std::cell::Cell::new(0);
        let send = |url: &str| {
            opened.set(0);
            let server = Server::new(url, "u", "PATH");
            let open = || {
                opened.set(opened.get() + 1);
                let body = std::io::Read::take(std::io::repeat(7), to_u64(BODY));
                Ok((body, to_u64(BODY)))
            };
            server.post_stream(&[], open, Repeat::Undelivered)
        };
        let (url, got) = breaking_server(1, 1);
        assert_eq!(send(&url).unwrap(), "ok");
        assert_eq!(opened.get(), 2);
        assert!(got.recv().unwrap() < BODY && got.recv().unwrap() >= BODY);

        let (url, _got) = breaking_server(usize::MAX, BODY);
        assert!(send(&url).is_err(), "the answer was lost");
        assert_eq!(opened.get(), 1);
    }

    /// A server that answers every request with `status`, `X-ClickHouse-Exception-Code: exception` and `text`; its URL.
    fn refusing_server(status: u16, exception: u32, text: &'static str) -> String {
        use std::io::{Read as _, Write as _};
        let listener = crate::test_stub::bind();
        let url = format!("http://{}", listener.local_addr().unwrap());
        std::thread::spawn(move || {
            for conn in listener.incoming() {
                let mut conn = conn.unwrap();
                let mut buf = [0_u8; 4096];
                assert!(conn.read(&mut buf).unwrap() > 0);
                let head = format!(
                    "HTTP/1.1 {status} x\r\nX-ClickHouse-Exception-Code: {exception}\r\n\
                     Connection: close\r\nContent-Length: {}\r\n\r\n{text}",
                    text.len()
                );
                conn.write_all(head.as_bytes()).unwrap();
            }
        });
        url
    }

    /// A statement turned away by a busy server fails as one a later run gets past, and is sent again where it may run twice; a refusal stays final on the first attempt.
    #[test]
    fn a_statement_a_busy_server_turned_away_exits_retryable() {
        const BUSY: (&str, i32) = ("RIVET_LOAD_WAREHOUSE_UNAVAILABLE", 2);
        const REFUSED: (&str, i32) = ("RIVET_LOAD_WAREHOUSE_REJECTED", 1);
        let parts = "Code: 252. DB::Exception: Too many parts (300 with average size of 206.00 B) in \
                     table 'd.t'. Merges are processing significantly slower than inserts. \
                     (TOO_MANY_PARTS)";
        let partitions = "Code: 252. DB::Exception: Too many partitions for single INSERT block (more \
                          than 100). The limit is controlled by 'max_partitions_per_insert_block' \
                          setting. (TOO_MANY_PARTS)";
        for (status, exception, text, (code, exit)) in [
            (429, 0, "no", BUSY),
            (502, 0, "no", BUSY),
            (503, 0, "no", BUSY),
            (504, 0, "no", BUSY),
            (500, 202, "no", BUSY),
            (500, 252, parts, BUSY),
            (500, 252, partitions, REFUSED),
            (500, 349, "no", REFUSED),
        ] {
            let server = Server::new(&refusing_server(status, exception, text), "u", "PATH");
            let e = server.query_once("INSERT INTO t VALUES (1)").unwrap_err();
            crate::error::assert_coded(&e, code, exit);
            assert!(format!("{e:#}").contains("on attempt 1 of"), "{e:#}");
            let (failure, _) = server
                .send_once(
                    server.client().unwrap(),
                    &server.password().unwrap(),
                    &[],
                    "SELECT 1".into(),
                )
                .unwrap_err();
            assert_eq!(
                retry_after(failure, Repeat::Safe, 1),
                exit == BUSY.1,
                "{status} {text}"
            );
        }
    }
}
