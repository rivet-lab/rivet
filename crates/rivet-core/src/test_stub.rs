//! Test stubs: loopback listeners whose accept loops end with the test thread that bound them, a scripted HTTP stand, a PostgreSQL wire server and a WARN log capture.

use std::cell::RefCell;
use std::io;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

/// What `work` writes to stderr, from a process of its own: the test `name` started again, which ends with `work`.
pub fn stderr_of(name: &str, work: impl FnOnce()) -> String {
    const MARK: &str = "rivet_stderr_child_marker";
    if std::env::args().any(|a| a == MARK) {
        work();
        std::process::exit(0);
    }
    let child = std::env::current_exe()
        .and_then(|exe| {
            std::process::Command::new(exe)
                .args(["--exact", name, "--skip", MARK])
                .output()
        })
        .unwrap_or_else(|e| test_panic!("the test binary did not start: {e}"));
    let told = String::from_utf8_lossy(&child.stderr).into_owned();
    assert!(child.status.success(), "{}: {told}", child.status);
    told
}

/// A socket's own error of `kind` that says `text`, as a driver hands it on.
pub fn socket_failed(kind: io::ErrorKind, text: &str) -> anyhow::Error {
    anyhow::Error::uncoded(io::Error::new(kind, text))
}

/// A listener on a fresh loopback port whose accepts give up once the thread that bound it has ended.
pub struct Listener {
    inner: Arc<TcpListener>,
    ended: Arc<AtomicBool>,
}

/// The listeners one thread bound, woken and ended when that thread ends.
struct Bound(Vec<(Weak<TcpListener>, Arc<AtomicBool>)>);

impl Drop for Bound {
    fn drop(&mut self) {
        for (listener, ended) in self.0.drain(..) {
            let Some(open) = listener.upgrade() else {
                continue;
            };
            ended.store(true, Ordering::SeqCst);
            if let Ok(addr) = open.local_addr() {
                crate::lenient::best_effort(
                    "waking the stub server",
                    TcpStream::connect_timeout(&addr, Duration::from_secs(1)),
                );
            }
        }
    }
}

thread_local! {
    static BOUND: RefCell<Bound> = const { RefCell::new(Bound(Vec::new())) };
}

/// A listener on a free loopback port, ended with the calling thread.
pub fn bind() -> Listener {
    let inner = Arc::new(
        TcpListener::bind("127.0.0.1:0")
            .unwrap_or_else(|e| test_panic!("bind a loopback stub: {e:?}")),
    );
    let ended = Arc::new(AtomicBool::new(false));
    BOUND.with(|bound| {
        bound
            .borrow_mut()
            .0
            .push((Arc::downgrade(&inner), Arc::clone(&ended)))
    });
    Listener { inner, ended }
}

/// A loopback port nothing listens on: it lies below the range the system hands out, so neither a neighbour's listener nor the dial's own end can take it.
pub const CLOSED_PORT: u16 = 1;

impl Deref for Listener {
    type Target = TcpListener;

    fn deref(&self) -> &TcpListener {
        &self.inner
    }
}

impl Listener {
    /// One accepted connection, or `Interrupted` once the binding thread has ended.
    pub fn accept(&self) -> io::Result<(TcpStream, SocketAddr)> {
        let got = self.inner.accept();
        if self.ended.load(Ordering::SeqCst) {
            return Err(io::ErrorKind::Interrupted.into());
        }
        got
    }

    /// The connections until the binding thread has ended.
    pub fn incoming(&self) -> impl Iterator<Item = io::Result<TcpStream>> + '_ {
        std::iter::from_fn(move || match self.accept() {
            Ok((stream, _)) => Some(Ok(stream)),
            Err(_) if self.ended.load(Ordering::SeqCst) => None,
            Err(e) => Some(Err(e)),
        })
    }
}

/// An in-process PostgreSQL server that records what one client sends.
pub(crate) mod pg_wire;

/// A scripted HTTP endpoint on a loopback port: every request is recorded and answered by the script.
pub(crate) mod http {
    use std::io::{BufRead, BufReader, Read, Write};
    use std::sync::{Arc, Mutex};

    /// One request the stand received.
    #[derive(Debug, Clone)]
    pub struct Seen {
        pub method: String,
        /// The path without its query string.
        pub path: String,
        /// The query string without its `?`, empty when there was none.
        pub query: String,
        pub authorization: String,
        /// The `Range` and `If-Match` headers, empty when there were none.
        pub range: String,
        pub if_match: String,
        /// The JSON body, `null` when there was none.
        pub body: serde_json::Value,
        /// The body as text, which a ClickHouse statement is.
        pub text: String,
    }

    pub struct Stand {
        endpoint: String,
        seen: Arc<Mutex<Vec<Seen>>>,
    }

    /// The unfinished uploads a [`Stand::uploads`] holds, each `(path, id)`.
    pub type Unfinished = Arc<Mutex<Vec<(String, String)>>>;

    pub const UNAVAILABLE: &str = "RIVET_DEST_TOKEN_ENDPOINT_UNAVAILABLE";
    pub const TOKEN_BODY: &str = r#"{"access_token":"tok","expires_in":3600}"#;
    pub const SECRET_ECHO: &str = r#"{"error":"invalid_grant","client_secret":"ECHOED-SECRET"}"#;

    /// Runs `work` on its own thread and fails the test when it does not end within 120 seconds.
    pub fn within<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            crate::lenient::best_effort("handing over a late result", tx.send(work()));
        });
        rx.recv_timeout(std::time::Duration::from_secs(120))
            .unwrap_or_else(|e| {
                test_panic!("the grant never ended: its retry loop does not terminate: {e:?}")
            })
    }

    /// The token URL on this stand.
    pub fn url_of(stand: &Stand) -> String {
        format!("{}/token", stand.endpoint())
    }

    /// A status and a JSON body.
    pub fn json(status: u16, body: &str) -> (u16, String) {
        (status, body.to_string())
    }

    impl Stand {
        /// Serve `script`, which is handed each request and how many earlier requests had the same method and path.
        pub fn start(script: impl Fn(&Seen, usize) -> (u16, String) + Send + 'static) -> Self {
            Self::start_with_headers(move |request, nth| {
                let (status, body) = script(request, nth);
                let exception = exception_code(&body)
                    .map(|c| format!("X-ClickHouse-Exception-Code: {c}\r\n"))
                    .unwrap_or_default();
                (status, exception, body.into_bytes())
            })
        }

        /// A bucket whose every object is what `object` says at that request, its entity tag and its bytes, served as a GCS endpoint serves it: whole, by a range, and on an `If-Match` when it `holds` to one.
        pub fn bucket(
            holds: bool,
            object: impl Fn(usize) -> (&'static str, Vec<u8>) + Send + 'static,
        ) -> Self {
            let asked = std::sync::atomic::AtomicUsize::new(0);
            Self::start_with_headers(move |request, _| {
                let (tag, bytes) = object(asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst));
                let tagged = match tag {
                    "" => String::new(),
                    t => format!("ETag: {t}\r\n"),
                };
                let size = bytes.len();
                if !request.query.contains("alt=media") {
                    let stat = format!(r#"{{"size":"{size}","etag":"{tag}"}}"#);
                    return (200, String::new(), stat.into_bytes());
                }
                if holds && !request.if_match.is_empty() && request.if_match != tag {
                    return (412, String::new(), Vec::new());
                }
                let Some((from, to)) = request
                    .range
                    .strip_prefix("bytes=")
                    .and_then(|r| r.split_once('-'))
                else {
                    return (200, tagged, bytes);
                };
                let number = |n: &str| n.parse::<usize>().ok();
                let (start, end) = match number(from) {
                    Some(start) => (start, number(to).map_or(size, |last| size.min(last + 1))),
                    None => (size - size.min(number(to).unwrap_or(0)), size),
                };
                match bytes.get(start..end) {
                    Some(part) if start < end => (
                        206,
                        format!(
                            "{tagged}Content-Range: bytes {start}-{}/{size}\r\n",
                            end - 1
                        ),
                        part.to_vec(),
                    ),
                    _ => (416, String::new(), Vec::new()),
                }
            })
        }

        /// A bucket over the XML API of S3 and GCS that begins with the unfinished uploads `open`, each `(path, id)`, takes more, answers the piece numbered `refuses` with 400, and lists two a page; with the uploads it holds now.
        pub fn uploads(open: &[(&str, &str)], refuses: Option<usize>) -> (Self, Unfinished) {
            let open = open.iter().map(|(k, id)| (k.to_string(), id.to_string()));
            let held: Unfinished = Arc::new(Mutex::new(open.collect()));
            let uploads = Arc::clone(&held);
            let stand = Self::start_with_headers(move |request, nth| {
                let mut open = uploads.lock().unwrap_or_else(|e| test_panic!("{e:?}"));
                let asked = |name: &str| {
                    let mut pairs = request.query.split('&');
                    pairs.find_map(|p| p.strip_prefix(name))
                };
                let id = asked("uploadId=").unwrap_or_default().to_string();
                let one = (plain(&request.path), id);
                let known = open.iter().position(|held| *held == one);
                match (request.method.as_str(), asked("uploads"), known) {
                    ("POST", Some(_), _) => {
                        let id = format!("new-{nth}");
                        let said = format!("<R><UploadId>{id}</UploadId></R>");
                        open.push((plain(&request.path), id));
                        (200, String::new(), said.into_bytes())
                    }
                    ("GET", Some(_), _) => {
                        let begins = asked("prefix=").unwrap_or_default();
                        let begins = plain(begins);
                        let begins = format!("{}/{begins}", request.path.trim_end_matches('/'));
                        let after = asked("upload-id-marker=").unwrap_or_default();
                        let shown: Vec<_> =
                            open.iter().filter(|u| u.0.starts_with(&begins)).collect();
                        let from = shown.iter().position(|u| u.1 == after).map_or(0, |i| i + 1);
                        let page: Vec<_> = shown.iter().skip(from).take(2).collect();
                        let bucket = request.path.len() + 1;
                        let mut said = String::new();
                        for (path, id) in &page {
                            let key = path.get(bucket..).unwrap_or_default();
                            said.push_str(&format!(
                                "<Upload><Key>{key}</Key><UploadId>{id}</UploadId><StorageClass>STANDARD</StorageClass></Upload>"
                            ));
                        }
                        if let (true, Some((path, id))) =
                            (shown.len() > from + page.len(), page.last())
                        {
                            let key = path.get(bucket..).unwrap_or_default();
                            said.push_str(&format!("<NextKeyMarker>{key}</NextKeyMarker><NextUploadIdMarker>{id}</NextUploadIdMarker><IsTruncated>true</IsTruncated>"));
                        }
                        let said = format!(
                            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListMultipartUploadsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">{said}</ListMultipartUploadsResult>"
                        );
                        (200, String::new(), said.into_bytes())
                    }
                    ("PUT", _, Some(_)) => {
                        let number = asked("partNumber=").unwrap_or_default();
                        let refused = refuses.is_some_and(|n| n.to_string() == number);
                        let status = if refused { 400 } else { 200 };
                        (status, format!("ETag: \"{number}\"\r\n"), Vec::new())
                    }
                    ("POST", _, Some(at)) => {
                        open.remove(at);
                        let said = b"<CompleteMultipartUploadResult><ETag>\"e\"</ETag></CompleteMultipartUploadResult>";
                        (200, String::new(), said.to_vec())
                    }
                    ("DELETE", _, Some(at)) => {
                        open.remove(at);
                        (204, String::new(), Vec::new())
                    }
                    _ => (404, String::new(), Vec::new()),
                }
            });
            (stand, held)
        }

        /// [`Stand::start`] with a script that also gives header lines, each ended by CRLF.
        fn start_with_headers(
            script: impl Fn(&Seen, usize) -> (u16, String, Vec<u8>) + Send + 'static,
        ) -> Self {
            let listener = crate::test_stub::bind();
            let endpoint = format!(
                "http://{}",
                listener
                    .local_addr()
                    .unwrap_or_else(|e| test_panic!("the stand's port: {e:?}"))
            );
            let seen = Arc::new(Mutex::new(Vec::<Seen>::new()));
            let log = Arc::clone(&seen);
            std::thread::spawn(move || {
                for stream in listener.incoming() {
                    let Ok(mut stream) = stream else { continue };
                    let Some(request) = read_request(&mut stream) else {
                        continue;
                    };
                    let nth = {
                        let mut log = log.lock().unwrap_or_else(|e| test_panic!("{e:?}"));
                        let same = |r: &&Seen| r.method == request.method && r.path == request.path;
                        let nth = log.iter().filter(same).count();
                        log.push(request.clone());
                        nth
                    };
                    let (status, headers, body) = script(&request, nth);
                    crate::lenient::best_effort(
                        "answering a stub request",
                        write!(
                            stream,
                            "HTTP/1.1 {status} stand\r\nContent-Type: application/json\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        )
                        .and_then(|()| stream.write_all(&body)),
                    );
                }
            });
            Self { endpoint, seen }
        }

        /// The stand's base URL.
        pub fn endpoint(&self) -> &str {
            &self.endpoint
        }

        /// Every request so far, in order.
        pub fn seen(&self) -> Vec<Seen> {
            self.seen
                .lock()
                .unwrap_or_else(|e| test_panic!("{e:?}"))
                .clone()
        }

        /// How many requests had `fragment` in their path.
        pub fn asked(&self, fragment: &str) -> usize {
            self.seen()
                .iter()
                .filter(|r| r.path.contains(fragment))
                .count()
        }
    }

    /// `text` with the slash, the space and the plus an address escapes put back.
    fn plain(text: &str) -> String {
        let spelled = [("%2F", "/"), ("%20", " "), ("%2B", "+")];
        let put_back = |text: String, (code, sign): (&str, &str)| text.replace(code, sign);
        spelled.into_iter().fold(text.to_string(), put_back)
    }

    /// The exception code a ClickHouse error body (`Code: 81. DB::Exception: ...`) opens with.
    fn exception_code(body: &str) -> Option<u32> {
        body.strip_prefix("Code: ")?.split('.').next()?.parse().ok()
    }

    /// One HTTP request read off `stream`, or `None` when it is not one.
    fn read_request(stream: &mut std::net::TcpStream) -> Option<Seen> {
        let mut reader = BufReader::new(stream.try_clone().ok()?);
        let mut line = String::new();
        reader.read_line(&mut line).ok()?;
        let mut first = line.split_whitespace();
        let (method, target) = (first.next()?.to_string(), first.next()?.to_string());
        let (mut length, mut authorization) = (0usize, String::new());
        let (mut range, mut if_match) = (String::new(), String::new());
        loop {
            let mut header = String::new();
            reader.read_line(&mut header).ok()?;
            let header = header.trim_end();
            if header.is_empty() {
                break;
            }
            let (name, value) = header.split_once(':')?;
            match name.to_ascii_lowercase().as_str() {
                "content-length" => length = value.trim().parse().ok()?,
                "authorization" => authorization = value.trim().to_string(),
                "range" => range = value.trim().to_string(),
                "if-match" => if_match = value.trim().to_string(),
                _ => {}
            }
        }
        let mut body = vec![0u8; length];
        reader.read_exact(&mut body).ok()?;
        Some(Seen {
            method,
            path: target.split('?').next().unwrap_or("").to_string(),
            query: target.split('?').nth(1).unwrap_or("").to_string(),
            authorization,
            range,
            if_match,
            body: serde_json::from_slice(&body).unwrap_or(serde_json::Value::Null),
            text: String::from_utf8_lossy(&body).into_owned(),
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::test_stub::{bind, stderr_of};
    use std::net::TcpStream;
    use std::sync::mpsc;
    use std::time::Duration;

    /// A log that prints every record to stderr.
    struct Printed;

    impl log::Log for Printed {
        fn enabled(&self, _: &log::Metadata<'_>) -> bool {
            true
        }
        fn log(&self, r: &log::Record<'_>) {
            crate::eprintln!("{} {}", r.level(), r.args());
        }
        fn flush(&self) {}
    }

    /// A failure is told in the debug log with its cause, and a success says nothing.
    #[test]
    fn a_step_gone_without_is_told_in_the_debug_log() {
        let told = stderr_of(
            "test_stub::tests::a_step_gone_without_is_told_in_the_debug_log",
            || {
                log::set_logger(&Printed).expect("this process has no log yet");
                log::set_max_level(log::LevelFilter::Debug);
                crate::lenient::best_effort("removing a file", Ok::<_, String>(1));
                crate::lenient::best_effort("closing a session", Err::<(), _>("no answer"));
            },
        );
        assert_eq!(
            told,
            "DEBUG closing a session failed, going on without it: no answer\n"
        );
    }

    /// A stub bound by a thread that has ended serves no more: its accept loop returns and its port refuses.
    #[test]
    fn a_stub_ends_with_the_thread_that_bound_it() {
        let (done, finished) = mpsc::channel();
        let (bound, addr) = mpsc::channel();
        let binder = std::thread::spawn(move || {
            let listener = bind();
            let at = listener.local_addr().unwrap();
            std::thread::spawn(move || {
                for _ in listener.incoming() {}
                drop(listener);
                done.send(()).unwrap();
            });
            bound.send(at).unwrap();
        });
        let at = addr.recv().unwrap();
        binder.join().unwrap();
        finished
            .recv_timeout(Duration::from_secs(10))
            .expect("the accept loop ended with the thread that bound it");
        assert!(TcpStream::connect(at).is_err(), "the port is closed");
    }

    /// A stub whose thread still runs keeps serving.
    #[test]
    fn a_stub_serves_while_its_thread_runs() {
        let listener = bind();
        let at = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || listener.incoming().next().map(|c| c.is_ok()));
        TcpStream::connect(at).unwrap();
        assert_eq!(server.join().unwrap(), Some(true));
    }
}

/// The process logger for tests: it keeps every WARN and ERROR record, so a test can read what was warned.
pub(crate) mod warn_log {
    use std::sync::Mutex;

    /// Keeps WARN and ERROR records in `LINES`.
    struct Capture;
    static LINES: Mutex<Vec<String>> = Mutex::new(Vec::new());
    static CAPTURE: Capture = Capture;

    impl log::Log for Capture {
        fn enabled(&self, m: &log::Metadata<'_>) -> bool {
            m.level() <= log::Level::Warn
        }
        fn log(&self, r: &log::Record<'_>) {
            if r.level() <= log::Level::Warn {
                LINES
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push(r.args().to_string());
            }
        }
        fn flush(&self) {}
    }

    /// Installs the capture as the process logger, once per process.
    pub fn install_warn_capture() {
        static ONCE: std::sync::Once = std::sync::Once::new();
        ONCE.call_once(|| {
            crate::lenient::best_effort(
                "installing the warning capture",
                log::set_logger(&CAPTURE),
            );
            log::set_max_level(log::LevelFilter::Warn);
        });
    }

    /// The captured WARN and ERROR lines that contain `needle`.
    pub fn captured_warnings_mentioning(needle: &str) -> Vec<String> {
        LINES
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter(|l| l.contains(needle))
            .cloned()
            .collect()
    }

    #[cfg(test)]
    mod tests {
        use crate::test_stub::warn_log::{
            CAPTURE, captured_warnings_mentioning, install_warn_capture,
        };
        use log::Log;

        /// A record at `level` that says `text`, handed to the capture directly.
        fn hand(level: log::Level, text: &str) {
            CAPTURE.log(
                &log::Record::builder()
                    .level(level)
                    .args(format_args!("{text}"))
                    .build(),
            );
        }

        /// The capture takes WARN and ERROR records and nothing below them.
        #[test]
        fn the_capture_takes_warn_and_error_records_and_nothing_below() {
            for (level, wanted) in [
                (log::Level::Error, true),
                (log::Level::Warn, true),
                (log::Level::Info, false),
                (log::Level::Debug, false),
            ] {
                let meta = log::Metadata::builder().level(level).build();
                assert_eq!(CAPTURE.enabled(&meta), wanted, "{level}");
                let text = format!("warn_log hand {level}");
                hand(level, &text);
                assert_eq!(
                    captured_warnings_mentioning(&text),
                    if wanted { vec![text.clone()] } else { vec![] },
                    "{level}"
                );
            }
        }

        /// Once installed, a `log::warn!` anywhere in the binary is captured, and only lines holding the needle are returned.
        #[test]
        fn an_installed_capture_returns_the_warnings_holding_the_needle_only() {
            install_warn_capture();
            log::warn!("warn_log installed: one");
            log::warn!("warn_log installed: two");
            assert_eq!(
                captured_warnings_mentioning("warn_log installed: one"),
                vec!["warn_log installed: one".to_string()]
            );
            assert!(captured_warnings_mentioning("warn_log never said").is_empty());
        }
    }
}
