//! A run killed while it sends a large part leaves an unfinished multipart upload, which no listing of the bucket shows: the next run of the export aborts it, and nobody else's.
//!
//!     cargo test --test live_suite live_unfinished_upload -- --ignored

use crate::common::need::*;
use crate::common::*;
use rivet::config::SourceType;
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Rows of a part: with [`WIDE_HASHES`] hashes of 64 characters each they take several pieces of an upload, compressed too.
const ROWS: i64 = 5_000;
const BUCKET: &str = "exports";
const WAIT: Duration = Duration::from_secs(120);
const KEYS: [(&str, &str); 3] = [
    ("RIVET_TEST_MINIO_AK", "key"),
    ("RIVET_TEST_MINIO_SK", "secret"),
    ("AWS_EC2_METADATA_DISABLED", "true"),
];

/// The two stores whose unfinished uploads stay until they are aborted.
#[derive(Clone, Copy, Debug)]
enum Dialect {
    S3,
    Gcs,
}

/// What a bucket holds: its objects, its unfinished uploads by `(key, id)`, and whether the answer to a piece is kept back.
#[derive(Default)]
struct Held {
    objects: BTreeMap<String, Vec<u8>>,
    open: BTreeMap<(String, String), BTreeMap<u32, Vec<u8>>>,
    begun: usize,
    parked: bool,
    /// Requests this bucket does not know, and requests about uploads that carried no signature of the region.
    odd: Vec<String>,
}

/// A bucket of this process that speaks the S3 API and the GCS one.
struct Bucket {
    dialect: Dialect,
    at: SocketAddr,
    held: Arc<Mutex<Held>>,
}

/// One request: its method, its decoded path, its decoded query and its body.
struct Asked {
    method: String,
    path: String,
    query: BTreeMap<String, String>,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

/// An answer: its status, its header lines and its body.
type Answer = (u16, String, Vec<u8>);

/// `text` with its `%XX` read.
fn decoded(text: &str) -> String {
    let mut out = Vec::new();
    let mut bytes = text.bytes();
    while let Some(b) = bytes.next() {
        if b == b'%' {
            let hex: Vec<u8> = bytes.by_ref().take(2).collect();
            let hex = std::str::from_utf8(&hex).expect("two hex digits");
            out.push(u8::from_str_radix(hex, 16).expect("two hex digits"));
        } else {
            out.push(b);
        }
    }
    String::from_utf8(out).expect("a UTF-8 name")
}

/// The request on `conn`, `None` when it was closed.
fn asked(conn: &TcpStream) -> Option<Asked> {
    let mut reader = BufReader::new(conn);
    let mut line = String::new();
    reader.read_line(&mut line).ok().filter(|n| *n > 0)?;
    let mut words = line.split_whitespace();
    let (method, target) = (words.next()?.to_string(), words.next()?.to_string());
    let mut headers = BTreeMap::new();
    loop {
        let mut header = String::new();
        reader.read_line(&mut header).ok()?;
        let Some((name, value)) = header.trim_end().split_once(':') else {
            break;
        };
        headers.insert(name.to_ascii_lowercase(), value.trim().to_string());
    }
    let length = headers.get("content-length").map_or("0", String::as_str);
    let mut body = vec![0; length.parse().ok()?];
    reader.read_exact(&mut body).ok()?;
    let (path, query) = target.split_once('?').unwrap_or((&target, ""));
    let pairs = query.split('&').filter(|p| !p.is_empty());
    let query = pairs.map(|p| p.split_once('=').unwrap_or((p, "")));
    Some(Asked {
        method,
        path: decoded(path),
        query: query.map(|(k, v)| (decoded(k), decoded(v))).collect(),
        headers,
        body,
    })
}

/// `xml` as an answer of 200.
fn xml(body: String) -> Answer {
    (200, "content-type: application/xml\r\n".into(), body.into())
}

/// `json` as an answer of 200.
fn json(body: &serde_json::Value) -> Answer {
    let said = body.to_string().into_bytes();
    (200, "content-type: application/json\r\n".into(), said)
}

/// The base64 MD5 of `bytes`.
fn md5_of(bytes: &[u8]) -> String {
    let sum = openssl::hash::hash(openssl::hash::MessageDigest::md5(), bytes).expect("md5");
    openssl::base64::encode_block(&sum)
}

/// `bytes`, or the range of them `asked` names.
fn ranged(asked: &Asked, bytes: &[u8]) -> Answer {
    let size = bytes.len();
    let tag = format!("etag: \"{size}\"\r\nlast-modified: Fri, 01 Jan 2027 00:00:00 GMT\r\n");
    let range = asked.headers.get("range");
    let Some((from, to)) = range.and_then(|r| r.strip_prefix("bytes=")?.split_once('-')) else {
        return (200, tag, bytes.to_vec());
    };
    let (start, end) = match from.parse::<usize>() {
        Ok(from) => (
            from,
            to.parse().map_or(size, |last: usize| size.min(last + 1)),
        ),
        Err(_) => (size - size.min(to.parse().expect("a suffix range")), size),
    };
    let head = format!(
        "{tag}content-range: bytes {start}-{}/{size}\r\n",
        end.max(1) - 1
    );
    (206, head, bytes[start..end].to_vec())
}

impl Held {
    /// The keys under `prefix`, and the common prefixes where `delimiter` cuts them.
    fn listed(&self, prefix: &str, delimiter: &str) -> (Vec<&String>, Vec<String>) {
        let (mut keys, mut dirs) = (Vec::new(), Vec::new());
        for key in self.objects.keys().filter(|k| k.starts_with(prefix)) {
            match key[prefix.len()..].split_once(delimiter) {
                Some((dir, _)) if !delimiter.is_empty() => {
                    dirs.push(format!("{prefix}{dir}{delimiter}"));
                }
                _ => keys.push(key),
            }
        }
        dirs.dedup();
        (keys, dirs)
    }

    /// The answer about the unfinished uploads, which S3 and GCS give alike, `None` for another question.
    fn of_uploads(&mut self, asked: &Asked, key: &str) -> Option<Answer> {
        let of = |name: &str| asked.query.get(name).cloned();
        if of("uploads").is_some() {
            if asked.method == "GET" {
                let prefix = of("prefix").unwrap_or_default();
                let after = (
                    of("key-marker").unwrap_or_default(),
                    of("upload-id-marker").unwrap_or_default(),
                );
                let mut left = self.open.keys();
                let mut left = left
                    .by_ref()
                    .filter(|u| u.0.starts_with(&prefix) && **u > after);
                let Some((key, id)) = left.next() else {
                    return Some(xml("<R><IsTruncated>false</IsTruncated></R>".into()));
                };
                let more = left.next().is_some();
                return Some(xml(format!(
                    "<R><NextKeyMarker>{key}</NextKeyMarker><NextUploadIdMarker>{id}</NextUploadIdMarker><IsTruncated>{more}</IsTruncated><Upload><Key>{key}</Key><UploadId>{id}</UploadId></Upload></R>"
                )));
            }
            self.begun += 1;
            let id = format!("upload-{}", self.begun);
            self.open.insert((key.into(), id.clone()), BTreeMap::new());
            return Some(xml(format!("<R><UploadId>{id}</UploadId></R>")));
        }
        let upload = (key.to_string(), of("uploadId")?);
        let gone = (
            404,
            String::new(),
            b"<Error><Code>NoSuchUpload</Code></Error>".to_vec(),
        );
        Some(match asked.method.as_str() {
            "PUT" => {
                let number = of("partNumber")?.parse().expect("a piece's number");
                let Some(pieces) = self.open.get_mut(&upload) else {
                    return Some(gone);
                };
                pieces.insert(number, asked.body.clone());
                (200, format!("etag: \"{number}\"\r\n"), Vec::new())
            }
            "POST" => {
                let Some(pieces) = self.open.remove(&upload) else {
                    return Some(gone);
                };
                let whole = pieces.into_values().flatten().collect();
                self.objects.insert(key.into(), whole);
                xml("<CompleteMultipartUploadResult><ETag>\"e\"</ETag></CompleteMultipartUploadResult>".into())
            }
            "DELETE" if self.open.remove(&upload).is_some() => (204, String::new(), Vec::new()),
            "DELETE" => gone,
            _ => return None,
        })
    }

    /// The answer about the object `key` itself, `None` for another question.
    fn of_object(&mut self, asked: &Asked, key: &str, whole: bool) -> Option<Answer> {
        let missing = (
            404,
            String::new(),
            b"<Error><Code>NoSuchKey</Code></Error>".to_vec(),
        );
        Some(match asked.method.as_str() {
            "DELETE" => {
                self.objects.remove(key);
                (204, String::new(), Vec::new())
            }
            "GET" | "HEAD" => match self.objects.get(key) {
                None => missing,
                Some(bytes) if whole => ranged(asked, bytes),
                Some(bytes) => json(&described(key, bytes)),
            },
            _ => return None,
        })
    }

    /// The answer of the GCS JSON API.
    fn of_gcs(&mut self, asked: &Asked) -> Option<Answer> {
        let of = |name: &str| asked.query.get(name).map_or("", String::as_str);
        if asked.path == format!("/upload/storage/v1/b/{BUCKET}/o") {
            let object = match of("uploadType") {
                "media" => asked.body.clone(),
                _ => second_part(&asked.body)?,
            };
            let said = described(of("name"), &object);
            self.objects.insert(of("name").into(), object);
            return Some(json(&said));
        }
        let rest = asked
            .path
            .strip_prefix(&format!("/storage/v1/b/{BUCKET}/o"))?;
        if let Some(key) = rest.strip_prefix('/') {
            return self.of_object(asked, key, of("alt") == "media");
        }
        let (keys, dirs) = self.listed(of("prefix"), of("delimiter"));
        let items = keys.iter().map(|k| described(k, &self.objects[*k]));
        let items: Vec<_> = items.collect();
        Some(json(&serde_json::json!({"items": items, "prefixes": dirs})))
    }

    /// The answer of the S3 API about objects.
    fn of_s3(&mut self, asked: &Asked, key: &str) -> Option<Answer> {
        let of = |name: &str| asked.query.get(name).map_or("", String::as_str);
        if asked.method == "PUT" {
            self.objects.insert(key.into(), asked.body.clone());
            return Some((200, "etag: \"e\"\r\n".into(), Vec::new()));
        }
        if !key.is_empty() {
            return self.of_object(asked, key, true);
        }
        if asked.query.contains_key("delete") {
            let body = String::from_utf8_lossy(&asked.body).into_owned();
            let keys = body
                .split("<Key>")
                .skip(1)
                .filter_map(|k| k.split('<').next());
            let mut said = String::new();
            for key in keys {
                self.objects.remove(key);
                said.push_str(&format!("<Deleted><Key>{key}</Key></Deleted>"));
            }
            return Some(xml(format!("<DeleteResult>{said}</DeleteResult>")));
        }
        let (keys, dirs) = self.listed(of("prefix"), of("delimiter"));
        let keys = keys.iter().map(|k| {
            format!("<Contents><Key>{k}</Key><Size>{}</Size><LastModified>2027-01-01T00:00:00.000Z</LastModified><ETag>\"e\"</ETag></Contents>", self.objects[*k].len())
        });
        let dirs = dirs
            .iter()
            .map(|d| format!("<CommonPrefixes><Prefix>{d}</Prefix></CommonPrefixes>"));
        let said: String = keys.chain(dirs).collect();
        Some(xml(format!(
            "<ListBucketResult><IsTruncated>false</IsTruncated>{said}</ListBucketResult>"
        )))
    }
}

/// What the GCS JSON API says of an object.
fn described(key: &str, bytes: &[u8]) -> serde_json::Value {
    serde_json::json!({
        "name": key, "size": bytes.len().to_string(), "etag": "e", "md5Hash": md5_of(bytes),
        "updated": "2027-01-01T00:00:00.000Z", "contentType": "application/octet-stream",
    })
}

/// The second part of a `multipart/related` body: the object sent beside its description.
fn second_part(body: &[u8]) -> Option<Vec<u8>> {
    let end = body.windows(2).position(|w| w == b"\r\n")?;
    let mark = [b"\r\n", &body[..end]].concat();
    let at = |from: usize, what: &[u8]| {
        let found = body[from..].windows(what.len()).position(|w| w == what);
        found.map(|i| from + i)
    };
    let second = at(end, &mark)? + mark.len();
    let start = at(second, b"\r\n\r\n")? + 4;
    Some(body[start..at(start, &mark)?].to_vec())
}

impl Bucket {
    /// An empty bucket that serves until the process ends.
    fn start(dialect: Dialect) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind the bucket");
        let at = listener.local_addr().expect("the bucket's address");
        let held = Arc::new(Mutex::new(Held::default()));
        let served = Arc::clone(&held);
        std::thread::spawn(move || {
            for conn in listener.incoming().flatten() {
                let held = Arc::clone(&served);
                std::thread::spawn(move || serve(dialect, &conn, &held));
            }
        });
        Self { dialect, at, held }
    }

    /// `rig` writing into this bucket, every part sent in pieces.
    fn under(&self, rig: Rig, prefix: &str) -> Rig {
        let store = match self.dialect {
            Dialect::S3 => {
                "type: s3, region: eu-west-1, access_key_env: RIVET_TEST_MINIO_AK, \
                 secret_key_env: RIVET_TEST_MINIO_SK"
            }
            Dialect::Gcs => "type: gcs, allow_anonymous: true",
        };
        let at = format!("endpoint: \"http://{}\"", self.at);
        rig.dest_fields(
            &format!("{store}, bucket: {BUCKET}, {at}, oneshot_budget_mb: 0"),
            prefix,
        )
        .export_line("compression: none")
    }

    /// Keep back the answer to every piece from now on, or no longer.
    fn park(&self, on: bool) {
        self.held.lock().unwrap().parked = on;
    }

    /// Begin an upload of `key` as somebody else would.
    fn begin(&self, key: &str) {
        let mut held = self.held.lock().unwrap();
        held.begun += 1;
        let id = format!("theirs-{}", held.begun);
        held.open.insert((key.into(), id), BTreeMap::new());
    }

    /// The keys of the uploads not finished yet.
    fn unfinished(&self) -> Vec<String> {
        let held = self.held.lock().unwrap();
        held.open.keys().map(|(key, _)| key.clone()).collect()
    }

    /// The uploads not finished yet once one of them holds a piece, while `run` lives.
    fn once_sending(&self, run: &mut Spawned<'_>) -> Vec<String> {
        let started = Instant::now();
        loop {
            let sending = {
                let held = self.held.lock().unwrap();
                held.open.values().any(|pieces| !pieces.is_empty())
            };
            if sending {
                return self.unfinished();
            }
            let ended = run.try_wait().expect("ask the run");
            assert!(
                ended.is_none() && started.elapsed() < WAIT,
                "no part was sent in pieces ({ended:?}):\n{}",
                run.stderr_so_far()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// The parts of this bucket in a directory of their own.
    fn pulled(&self) -> tempfile::TempDir {
        let dir = tempfile::tempdir().expect("a directory for the parts");
        let held = self.held.lock().unwrap();
        assert_eq!(held.odd, Vec::<String>::new(), "requests out of order");
        let parts = held.objects.iter().filter(|o| o.0.ends_with(".parquet"));
        for (n, (_, bytes)) in parts.enumerate() {
            std::fs::write(dir.path().join(format!("{n}.parquet")), bytes).expect("write a part");
        }
        dir
    }
}

/// Answer the one request on `conn`; the answer to a piece waits while the bucket is parked.
fn serve(dialect: Dialect, mut conn: &TcpStream, held: &Mutex<Held>) {
    let Some(asked) = asked(conn) else { return };
    let (status, head, body) = {
        let mut held = held.lock().unwrap();
        let key = asked.path.strip_prefix(&format!("/{BUCKET}"));
        let key = key.map(|k| k.trim_start_matches('/').to_string());
        let answer = match &key {
            Some(key) => held.of_uploads(&asked, key),
            None => None,
        };
        let signed = |said: &String| said.contains("/eu-west-1/s3/aws4_request");
        let signature = asked.headers.get("authorization");
        if matches!(dialect, Dialect::S3) && !signature.is_some_and(signed) {
            held.odd
                .push(format!("unsigned {} {}", asked.method, asked.path));
        }
        let answer = answer.or_else(|| match dialect {
            Dialect::S3 => held.of_s3(&asked, key.as_deref()?),
            Dialect::Gcs => held.of_gcs(&asked),
        });
        answer.unwrap_or_else(|| {
            held.odd
                .push(format!("unknown {} {}", asked.method, asked.path));
            (501, String::new(), Vec::new())
        })
    };
    let piece = asked.method == "PUT" && asked.query.contains_key("partNumber");
    while piece && held.lock().unwrap().parked {
        std::thread::sleep(Duration::from_millis(10));
    }
    let length = body.len();
    let body = if asked.method == "HEAD" {
        Vec::new()
    } else {
        body
    };
    let head = format!(
        "HTTP/1.1 {status} X\r\n{head}content-length: {length}\r\nconnection: close\r\n\r\n"
    );
    let _ = conn.write_all(&[head.into_bytes(), body].concat());
}

/// Every digit of `name` outside the export's own name moved on by one: the name another run gives its part.
fn of_another_run(name: &str, export: &str) -> String {
    let next = |c: char| match c.to_digit(10) {
        Some(digit) => char::from_digit((digit + 1) % 10, 10).expect("a digit"),
        None => c,
    };
    let moved = |text: &str| text.chars().map(next).collect();
    let kept: Vec<String> = name.split(export).map(moved).collect();
    kept.join(export)
}

/// Kill `rig` while it sends a part into `bucket`, run it again with `again`, and hold that only the killed run's uploads went and every row is there once.
fn a_rerun_aborts_what_the_killed_run_left(bucket: &Bucket, rig: &Rig, again: &[&str]) {
    let what = format!("{:?} {}", bucket.dialect, rig.export_name());
    bucket.park(true);
    let mut run = rig.spawn_args_env(&[], &KEYS);
    let left = bucket.once_sending(&mut run);
    let beside = rig.run_args_env(&[], &KEYS);
    assert!(!beside.status.success(), "{what}: a run beside a live one");
    assert_eq!(bucket.unfinished(), left, "{what}: the live run's upload");
    run.kill().expect("kill the run");
    run.wait().expect("reap the run");
    assert_eq!(bucket.unfinished(), left, "{what}: what the kill left");
    bucket.park(false);

    let dir = left[0].rsplit_once('/').expect("a prefix").0;
    let theirs = [
        of_another_run(&left[0], rig.export_name()),
        format!("{dir}/theirs.parquet"),
    ];
    let mut theirs = theirs.to_vec();
    theirs.sort();
    for key in &theirs {
        assert!(!left.contains(key), "{key} is the killed run's own");
        bucket.begin(key);
    }
    let out = rig.run_args_env(again, &KEYS);
    let said = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(out.status.success(), "{what}: the rerun:\n{said}");
    assert_eq!(bucket.unfinished(), theirs, "{what}:\n{said}");
    let told = format!("aborted {} unfinished upload(s)", left.len());
    assert!(said.contains(&told), "{what}:\n{said}");
}

/// Hold that `bucket` has the rows `1..=ROWS` once each.
fn every_row_once(bucket: &Bucket, kind: SourceType) {
    let parts = bucket.pulled();
    let mut ids = if kind == SourceType::Mongo {
        mongo_ids(parts.path())
    } else {
        dir_parquet_ids(parts.path())
    };
    assert_eq!(
        i64::try_from(total_parquet_rows(parts.path())),
        Ok(ROWS),
        "{kind:?}"
    );
    ids.sort_unstable();
    assert!(ids.into_iter().eq(1..=ROWS), "{kind:?}: every row once");
}

/// The batch shapes of the matrix: mode, export lines and how a dead run of it is taken up again.
const SHAPES: &[(&str, &[&str], &[&str])] = &[
    ("full", &[], &[]),
    ("incremental", &["cursor_column: id"], &[]),
    ("time_window", &["time_column: made", "days_window: 2"], &[]),
    (
        "chunked",
        &[
            "chunk_column: id",
            "chunk_size: 2500",
            "chunk_checkpoint: true",
        ],
        &["--resume"],
    ),
    (
        "chunked",
        &[
            "chunk_by_key: id",
            "chunk_size: 2500",
            "chunk_checkpoint: true",
        ],
        &["--resume"],
    ),
];

/// A killed batch run of each mode leaves nothing once its export ran again, in S3 and, for a full export, in GCS.
fn a_killed_export_leaves_no_upload(kind: SourceType) {
    needs_source::<()>(kind);
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            let (table, _guard) = engine.create("unfinished", &engine.wide_columns());
            engine.exec(&engine.wide_rows(&table, ROWS));
            for (n, (mode, lines, again)) in SHAPES.iter().enumerate() {
                for dialect in [Dialect::S3, Dialect::Gcs] {
                    if n > 0 && matches!(dialect, Dialect::Gcs) {
                        continue;
                    }
                    let bucket = Bucket::start(dialect);
                    let rig = engine.staged(engine.rig(&table), mode, lines);
                    let rig = bucket.under(rig, "run");
                    a_rerun_aborts_what_the_killed_run_left(&bucket, &rig, again);
                    every_row_once(&bucket, kind);
                }
            }
        }
        LiveSource::Mongo => {
            let db = unique_name("unfinished");
            let port = crate::live_sabotage::MONGO_PORT;
            let mongo = MongoTest::connect(port, &db);
            let _guard = MongoDbGuard {
                port,
                db: db.clone(),
            };
            mongo.append_documents("t", wide_documents(ROWS));
            for dialect in [Dialect::S3, Dialect::Gcs] {
                let bucket = Bucket::start(dialect);
                let rig = Rig::mongo_batch("t").source_url(&MongoTest::url(port, &db));
                let rig = bucket.under(rig, "run");
                a_rerun_aborts_what_the_killed_run_left(&bucket, &rig, &[]);
                every_row_once(&bucket, kind);
            }
        }
    }
}

/// A killed change stream leaves nothing once it ran again, in S3.
fn a_killed_stream_leaves_no_upload(kind: SourceType) {
    needs_stream::<()>(kind);
    let bucket = Bucket::start(Dialect::S3);
    let shape = |rig: Rig, _: &str| bucket.under(rig, "run");
    let mut scn = match LiveSource::of(kind) {
        LiveSource::Mongo => CdcScenario::mongo_with("unfinished", shape),
        LiveSource::Sql(engine) => {
            let columns = engine.wide_columns();
            match engine {
                SqlEngine::Pg => CdcScenario::pg_with("unfinished", &columns, shape),
                SqlEngine::Mysql => CdcScenario::mysql_with("unfinished", &columns, shape),
                SqlEngine::Mssql => CdcScenario::mssql_with("unfinished", &columns, shape),
                #[cfg(feature = "oracle")]
                SqlEngine::Oracle => CdcScenario::oracle_cols_with("unfinished", &columns, shape),
            }
        }
    };
    let anchored = scn.rig.run_args_env(&[], &KEYS);
    let said = String::from_utf8_lossy(&anchored.stderr);
    assert!(anchored.status.success(), "{kind:?}: {said}");
    assert_eq!(
        bucket.unfinished(),
        Vec::<String>::new(),
        "{kind:?}: {said}"
    );
    scn.insert_wide(ROWS);
    a_rerun_aborts_what_the_killed_run_left(&bucket, &scn.rig, &[]);
    every_row_once(&bucket, kind);
}

/// A live run whose part is being sent keeps its upload when its export is started beside it, and delivers.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_live_run_keeps_its_upload_and_delivers() {
    needs::<Postgres>();
    let engine = SqlEngine::Pg;
    let (table, _guard) = engine.create("unfinished", &engine.wide_columns());
    engine.exec(&engine.wide_rows(&table, ROWS));
    let bucket = Bucket::start(Dialect::S3);
    let rig = bucket.under(engine.rig(&table), "run");
    bucket.park(true);
    let mut run = rig.spawn_args_env(&[], &KEYS);
    let sending = bucket.once_sending(&mut run);
    assert!(!rig.run_args_env(&[], &KEYS).status.success());
    assert_eq!(bucket.unfinished(), sending);
    bucket.park(false);
    let out = run.wait_with_output().expect("reap the run");
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{said}");
    assert_eq!(bucket.unfinished(), Vec::<String>::new());
    every_row_once(&bucket, SourceType::Postgres);
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_export_leaves_no_upload_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_killed_export_leaves_no_upload(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_export_leaves_no_upload_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_killed_export_leaves_no_upload(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_export_leaves_no_upload_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_killed_export_leaves_no_upload(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_export_leaves_no_upload_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_killed_export_leaves_no_upload(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_export_leaves_no_upload_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_killed_export_leaves_no_upload(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_stream_leaves_no_upload_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_killed_stream_leaves_no_upload(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_stream_leaves_no_upload_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_killed_stream_leaves_no_upload(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_stream_leaves_no_upload_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_killed_stream_leaves_no_upload(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_stream_leaves_no_upload_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_killed_stream_leaves_no_upload(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_stream_leaves_no_upload_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_killed_stream_leaves_no_upload(SourceType::Mongo)
}

// @generated end
