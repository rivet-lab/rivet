//! One destination, one credential: an S3 destination that names two credential modes is refused, and a destination with no named key loads as the ambient identity.
//!
//!     docker compose up -d postgres fake-gcs minio
//!     cargo test --test live_suite destination_credential -- --ignored

use crate::common::need::{Azurite, DuckDb, FakeGcs, Held, Minio, Postgres, needs};
use crate::common::*;
use std::collections::BTreeSet;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const GCS_BUCKET: &str = "rivet-qa-destination-credential";
const S3_BUCKET: &str = "rivet-qa-destination-credential-s3";
const LOAD: &str = "load: { target: bigquery, project: p, dataset: d, pk: [id] }";
const TEST_KEY_PEM: &str = include_str!("../fixtures/destination_credential/test_rsa_pkcs8.pem");
const CONFLICT: &str = "[RIVET_CONFIG_DESTINATION_AUTH_INVALID]";

struct Seen {
    path: String,
    auth: Option<String>,
}

struct Stand {
    port: u16,
    seen: Arc<Mutex<Vec<Seen>>>,
}

impl Stand {
    /// A loopback server that mints `tok-<who>` at `/<who>/token` and answers every other path as a failing BigQuery API that repeats the login it was sent.
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind the stand");
        let port = listener.local_addr().expect("the stand's address").port();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let log = seen.clone();
        std::thread::spawn(move || {
            for conn in listener.incoming().flatten() {
                let log = log.clone();
                std::thread::spawn(move || serve(conn, &log));
            }
        });
        Stand { port, seen }
    }

    fn base(&self) -> String {
        format!("http://127.0.0.1:{}", self.port)
    }

    /// The identities BigQuery API requests were signed with, by the token each carried.
    fn api_identities(&self) -> Vec<String> {
        let seen = self.seen.lock().unwrap();
        let who: BTreeSet<String> = seen
            .iter()
            .filter(|s| !s.path.ends_with("/token"))
            .map(|s| {
                s.auth
                    .as_deref()
                    .and_then(|a| a.strip_prefix("Bearer tok-"))
                    .unwrap_or("none")
                    .to_string()
            })
            .collect();
        who.into_iter().collect()
    }
}

/// The access key an S3 signature names, or the whole `Authorization` of another scheme.
fn login(auth: &Option<String>) -> &str {
    let auth = auth.as_deref().unwrap_or_default();
    let key = auth.split_once("Credential=").map(|(_, c)| c);
    key.and_then(|c| c.split('/').next()).unwrap_or(auth)
}

/// Answer one request: a token at `/<who>/token`, a 400 anywhere else but to a HEAD, which has no body to refuse in; the path and `Authorization` are logged.
fn serve(mut conn: TcpStream, log: &Mutex<Vec<Seen>>) {
    let mut reader = BufReader::new(conn.try_clone().expect("clone the connection"));
    let mut line = String::new();
    if reader.read_line(&mut line).unwrap_or(0) == 0 {
        return;
    }
    let path = line.split_whitespace().nth(1).unwrap_or("").to_string();
    let head = line.starts_with("HEAD ");
    let (mut auth, mut len) = (None, 0usize);
    loop {
        let mut header = String::new();
        if reader.read_line(&mut header).unwrap_or(0) == 0 {
            break;
        }
        let header = header.trim_end();
        if header.is_empty() {
            break;
        }
        let lower = header.to_ascii_lowercase();
        if let Some(v) = lower.strip_prefix("content-length:") {
            len = v.trim().parse().unwrap_or(0);
        }
        if lower.starts_with("authorization:") {
            auth = Some(header["authorization:".len()..].trim().to_string());
        }
    }
    let mut body = vec![0u8; len];
    let _ = reader.read_exact(&mut body);
    let (status, reply) = match path.strip_suffix("/token") {
        Some(who) => (
            "200 OK",
            format!(
                r#"{{"access_token":"tok-{}","expires_in":3600,"token_type":"Bearer"}}"#,
                who.trim_start_matches('/')
            ),
        ),
        None => (
            if head { "200 OK" } else { "400 Bad Request" },
            serde_json::json!({"error": {"code": 400, "message": format!("no login {}", login(&auth))}}).to_string(),
        ),
    };
    log.lock().unwrap().push(Seen { path, auth });
    let _ = write!(
        conn,
        "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{reply}",
        reply.len()
    );
}

/// A service-account key file for `who` whose token endpoint is `token_uri`.
fn key_json(who: &str, token_uri: &str) -> String {
    serde_json::json!({
        "type": "service_account",
        "project_id": "p",
        "private_key_id": "1",
        "private_key": TEST_KEY_PEM,
        "client_email": format!("{who}@x.iam.gserviceaccount.com"),
        "client_id": "1",
        "token_uri": token_uri,
    })
    .to_string()
}

struct Fixture {
    rig: Rig,
    stand: Stand,
    ambient: String,
    _tmp: tempfile::TempDir,
    _table: PgTable,
}

impl Fixture {
    /// A Postgres export to fake-gcs with a BigQuery `load:` beside it, and an ambient ADC key that mints at the stand.
    fn gcs(label: &str) -> Self {
        let (_pg, gcs) = needs::<(Postgres, FakeGcs)>();
        ensure_gcs_bucket(GCS_BUCKET);
        let stand = Stand::start();
        let tmp = tempfile::tempdir().expect("a temp dir");
        let ambient_path = tmp.path().join("ambient.json");
        let uri = format!("{}/ambient/token", stand.base());
        std::fs::write(&ambient_path, key_json("ambient", &uri)).expect("write the ambient key");
        let ambient = ambient_path.to_string_lossy().into_owned();
        let table = seed_pg_numeric_table(20);
        let rig = Rig::pg_batch(table.name()).dest_gcs(GCS_BUCKET, &unique_name(label), &gcs.url());
        Fixture {
            rig: rig.top_line(LOAD),
            stand,
            ambient,
            _tmp: tmp,
            _table: table,
        }
    }

    /// `rivet load` against the stand, with the ambient ADC key and `token` as `RIVET_BQ_ACCESS_TOKEN` (blank is unset).
    fn load(&self, token: &str) -> std::process::Output {
        let base = self.stand.base();
        self.rig.load_args_env(
            &[],
            &[
                ("RIVET_BQ_API_ENDPOINT", &base),
                ("GOOGLE_APPLICATION_CREDENTIALS", &self.ambient),
                ("RIVET_BQ_ACCESS_TOKEN", token),
            ],
        )
    }
}

fn stderr_of(out: &std::process::Output) -> String {
    String::from_utf8_lossy(&out.stderr).into_owned()
}

/// A destination with no named key loads as the ambient ADC identity.
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_anonymous_destination_loads_as_the_ambient_identity() {
    let f = Fixture::gcs("dc_ambient");
    f.rig.run_ok();
    let _ = f.load("");
    assert_eq!(
        f.stand.api_identities(),
        vec!["ambient".to_string()],
        "with no named key the BigQuery leg signs with the ambient ADC identity"
    );
}

/// A destination with no named key loads with a static `RIVET_BQ_ACCESS_TOKEN` as given.
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_anonymous_destination_loads_with_the_static_token_as_given() {
    let f = Fixture::gcs("dc_static");
    f.rig.run_ok();
    let _ = f.load("tok-static");
    assert_eq!(
        f.stand.api_identities(),
        vec!["static".to_string()],
        "with no named key the static token signs the BigQuery leg"
    );
}

struct S3Fixture {
    rig: Rig,
    env: Vec<(&'static str, String)>,
    prefix: String,
    _tmp: tempfile::TempDir,
    _table: PgTable,
}

impl S3Fixture {
    /// A Postgres export to MinIO naming `aws_profile: dc` (whose keys MinIO accepts), beside env keys MinIO rejects when `keys`.
    fn s3(label: &str, keys: bool) -> Self {
        let (_pg, minio) = needs::<(Postgres, Minio)>();
        ensure_minio_bucket(S3_BUCKET);
        let tmp = tempfile::tempdir().expect("a temp dir");
        let credentials = tmp.path().join("credentials");
        std::fs::write(
            &credentials,
            format!(
                "[dc]\naws_access_key_id = {MINIO_ACCESS_KEY}\naws_secret_access_key = {MINIO_SECRET_KEY}\n"
            ),
        )
        .expect("write the profile");
        let config = tmp.path().join("config");
        std::fs::write(&config, "").expect("write the AWS config");
        let table = seed_pg_numeric_table(20);
        let prefix = unique_name(label);
        let rig = Rig::pg_batch(table.name()).dest_s3_with_profile(
            S3_BUCKET,
            &prefix,
            &minio.url(),
            "dc",
            keys,
        );
        let env = vec![
            (
                "AWS_SHARED_CREDENTIALS_FILE",
                credentials.to_string_lossy().into_owned(),
            ),
            ("AWS_CONFIG_FILE", config.to_string_lossy().into_owned()),
            ("RIVET_TEST_MINIO_AK", "env-key-minio-rejects".to_string()),
            (
                "RIVET_TEST_MINIO_SK",
                "env-secret-minio-rejects".to_string(),
            ),
        ];
        S3Fixture {
            rig,
            env,
            prefix,
            _tmp: tmp,
            _table: table,
        }
    }

    fn envs(&self) -> Vec<(&str, &str)> {
        self.env.iter().map(|(k, v)| (*k, v.as_str())).collect()
    }
}

/// An S3 destination naming `aws_profile` beside `access_key_env` and `secret_key_env` is refused by code on `run` and `check`.
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_s3_profile_beside_env_keys_is_refused() {
    let f = S3Fixture::s3("dc_s3_both", true);
    let envs = f.envs();
    let run = f.rig.run_args_env(&[], &envs);
    assert!(
        stderr_of(&run).contains(CONFLICT),
        "an S3 destination naming aws_profile beside env keys is refused by code, run; exit {:?}",
        run.status.code()
    );
    let check = f.rig.cli_env(&["check"], &envs);
    assert!(
        stderr_of(&check).contains(CONFLICT),
        "an S3 destination naming aws_profile beside env keys is refused by code, check; exit {:?}",
        check.status.code()
    );
}

/// An S3 destination naming only `aws_profile` signs with that profile's keys.
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_s3_profile_alone_signs_with_the_profile() {
    let f = S3Fixture::s3("dc_s3_profile", false);
    let envs = f.envs();
    let run = f.rig.run_args_env(&[], &envs);
    assert!(
        run.status.success(),
        "a profile alone signs the S3 files; stderr:\n{}",
        stderr_of(&run)
    );
    assert_eq!(
        minio_parquet_total_rows(S3_BUCKET, &f.prefix),
        20,
        "every seeded row is in the bucket the profile signed"
    );
}

/// A store that repeats the access key in its refusal never gets it into what `load` prints. Fix cell of #2202.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_key_the_store_repeats_in_its_refusal_is_not_shown() {
    let (_pg, minio) = needs::<(Postgres, Minio)>();
    ensure_minio_bucket(S3_BUCKET);
    let table = seed_pg_numeric_table(20);
    let prefix = unique_name("dc_repeats");
    let rig = Rig::pg_batch(table.name()).dest_s3(S3_BUCKET, &prefix, &minio.url());
    let env = [
        ("RIVET_TEST_MINIO_AK", MINIO_ACCESS_KEY),
        ("RIVET_TEST_MINIO_SK", MINIO_SECRET_KEY),
    ];
    let run = rig.run_args_env(&[], &env);
    assert!(run.status.success(), "{}", stderr_of(&run));
    let stand = Stand::start();
    let at = stand.base();
    let into = format!(
        "load: {{ target: clickhouse, url: \"{at}\", database: d, user: u, password_env: RIVET_TEST_MINIO_SK }}"
    );
    let out = rig
        .dest_s3(S3_BUCKET, &prefix, &at)
        .top_line(&into)
        .load_args_env(&[], &env);
    let said = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        stderr_of(&out)
    );
    let sent = stand.seen.lock().unwrap();
    let signed = |s: &Seen| {
        s.auth
            .as_ref()
            .is_some_and(|a| a.contains(MINIO_ACCESS_KEY))
    };
    assert!(sent.iter().any(signed), "the store got the key: {said}");
    assert!(said.contains("no login "), "its refusal is shown: {said}");
    assert!(!said.contains(MINIO_ACCESS_KEY), "the key is shown: {said}");
}

const AZURE_CONTAINER: &str = "rivet-qa-destination-credential-az";
const S3_HOST: &str = "s3.corp.example";
const GCS_HOST: &str = "gcs.corp.example";
const AZURE_HOST: &str = "devstoreaccount1.blob.corp.example";

/// One export to a store that answers only as `https://<host>`, signed by a private CA.
struct NamedStoreCase {
    label: &'static str,
    host: &'static str,
    store: NamedStore,
    dest: Box<dyn Fn(Rig) -> Rig>,
    env: Vec<(&'static str, String)>,
    pull: Box<dyn Fn(&std::path::Path) -> usize>,
}

impl NamedStoreCase {
    /// `rivet run` of `table` with `settings` added to the destination, through the proxy that knows the name.
    fn run(&self, table: &str, settings: &str) -> std::process::Output {
        self.rig(table, settings).run_args_env(&[], &self.envs())
    }

    /// What a failing `rivet doctor` prints for the same config under `env`, both streams together.
    fn doctor(&self, table: &str, settings: &str, env: &[(&str, &str)]) -> String {
        let out = self.rig(table, settings).cli_env(&["doctor"], env);
        assert!(!out.status.success(), "{}", self.label);
        format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            stderr_of(&out)
        )
    }

    /// The credential of the store, without the proxy that knows its name.
    fn credential(&self) -> Vec<(&str, &str)> {
        self.env.iter().map(|(k, v)| (*k, v.as_str())).collect()
    }

    fn rig(&self, table: &str, settings: &str) -> Rig {
        (self.dest)(Rig::pg_batch(table)).dest_settings(settings)
    }

    fn envs(&self) -> Vec<(&str, &str)> {
        let mut env = self.store.env();
        env.extend(self.env.iter().map(|(k, v)| (*k, v.as_str())));
        env
    }
}

/// MinIO, fake-gcs and Azurite behind one DNS name each, with the credential each store signs by.
fn named_stores(
    (minio, gcs): (&Held<Minio>, &Held<FakeGcs>),
    token_stand: &Stand,
    keys: &std::path::Path,
    export: &str,
) -> Vec<NamedStoreCase> {
    ensure_minio_bucket(S3_BUCKET);
    ensure_gcs_bucket(GCS_BUCKET);
    ensure_azure_container(AZURE_CONTAINER);
    let ambient = keys.join("ambient.json");
    let token_uri = format!("{}/named/token", token_stand.base());
    std::fs::write(&ambient, key_json("named", &token_uri)).expect("write the ambient key");
    let prefix = unique_name("dc_named");
    let (s3_at, gcs_at, azure_at) = (prefix.clone(), prefix.clone(), prefix);
    let files = format!("{s3_at}/{export}/");
    let (s3_in, gcs_in, azure_in) = (files.clone(), files.clone(), files);
    let (gcs_url, azure_url) = (gcs.url(), AZURITE_ENDPOINT);
    vec![
        NamedStoreCase {
            label: "s3",
            host: S3_HOST,
            store: NamedStore::start(S3_HOST, &minio.url()),
            dest: Box::new(move |r| r.dest_s3(S3_BUCKET, &s3_at, &format!("https://{S3_HOST}"))),
            env: vec![
                ("RIVET_TEST_MINIO_AK", MINIO_ACCESS_KEY.into()),
                ("RIVET_TEST_MINIO_SK", MINIO_SECRET_KEY.into()),
            ],
            pull: Box::new(move |into| minio_pull_prefix(S3_BUCKET, &s3_in, into)),
        },
        NamedStoreCase {
            label: "gcs",
            host: GCS_HOST,
            store: NamedStore::start(GCS_HOST, &gcs_url),
            dest: Box::new(move |r| r.dest_gcs_live(GCS_BUCKET, &gcs_at)),
            env: vec![(
                "GOOGLE_APPLICATION_CREDENTIALS",
                ambient.to_string_lossy().into_owned(),
            )],
            pull: Box::new(move |into| gcs_pull_prefix(&gcs_url, GCS_BUCKET, &gcs_in, None, into)),
        },
        NamedStoreCase {
            label: "azure",
            host: AZURE_HOST,
            store: NamedStore::start(AZURE_HOST, azure_url),
            dest: Box::new(move |r| {
                r.dest_azure_at(AZURE_CONTAINER, &azure_at, &format!("https://{AZURE_HOST}"))
            }),
            env: vec![("RIVET_TEST_AZURITE_KEY", AZURITE_KEY.into())],
            pull: Box::new(move |into| {
                azure_pull_prefix(azure_url, AZURE_CONTAINER, &azure_in, into)
            }),
        },
    ]
}

/// Every cloud store reached by a DNS name is refused before any request until the config allows the host, then trusts its private CA through `ca_file` and gets every row.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_store_at_a_remote_name_is_written_only_where_the_config_allows_it() {
    let ((_pg, _duckdb), (minio, gcs, _azurite)) =
        needs::<((Postgres, DuckDb), (Minio, FakeGcs, Azurite))>();
    let tokens = Stand::start();
    let keys = tempfile::tempdir().expect("a temp dir");
    let table = seed_pg_numeric_table(20);
    for case in named_stores((&minio, &gcs), &tokens, keys.path(), table.name()) {
        let (label, host) = (case.label, case.host);
        let at = if label == "gcs" {
            format!("endpoint: \"https://{host}\", ")
        } else {
            String::new()
        };
        let refused = case.run(table.name(), &format!("{at}allow_remote_endpoint: false"));
        let unsafe_endpoint = "RIVET_CONFIG_DESTINATION_ENDPOINT_UNSAFE";
        assert_refused(&refused, Refused::by_code(unsafe_endpoint, 1));
        assert_eq!(case.store.asked(), Vec::<String>::new(), "{label}");

        let allowed = format!("{at}allow_remote_endpoint: true");
        let untrusted = case.run(table.name(), &allowed);
        assert!(!untrusted.status.success(), "{label}: the private CA");
        let said = case.doctor(table.name(), &allowed, &case.envs());
        assert!(
            said.contains("name that CA in `ca_file:`") && !said.contains("set `endpoint:`"),
            "{label}: {said}"
        );
        let mut no_proxy = case.credential();
        no_proxy.push(("NO_PROXY", host));
        let said = case.doctor(table.name(), &allowed, &no_proxy);
        let unknown = format!("connectivity error: cannot resolve host `{host}`\n");
        assert!(
            said.contains(&unknown) && said.contains("check the host name in `endpoint:`"),
            "{label}: {said}"
        );
        let pulled = tempfile::tempdir().expect("a temp dir");
        assert_eq!((case.pull)(pulled.path()), 0, "{label}: nothing delivered");

        let trusted = format!("{allowed}, ca_file: \"{}\"", case.store.ca_file().display());
        let out = case.run(table.name(), &trusted);
        assert!(out.status.success(), "{label}: {}", stderr_of(&out));
        let tunnel = format!("CONNECT {host}:443 ");
        assert!(
            case.store.asked().iter().all(|a| a.starts_with(&tunnel)),
            "{label}: {:?}",
            case.store.asked()
        );
        let pulled = tempfile::tempdir().expect("a temp dir");
        assert!((case.pull)(pulled.path()) > 0, "{label}: files delivered");
    }
}

/// An S3 store at a remote `http://` name needs `allow_plaintext` beside `allow_remote_endpoint`, and is then written unencrypted.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_plain_http_store_at_a_remote_name_needs_its_own_opt_in() {
    let (_pg, minio, _duckdb) = needs::<(Postgres, Minio, DuckDb)>();
    ensure_minio_bucket(S3_BUCKET);
    let store = NamedStore::start(S3_HOST, &minio.url());
    let table = seed_pg_numeric_table(20);
    let prefix = unique_name("dc_plain");
    let mut env = store.env();
    env.extend([
        ("RIVET_TEST_MINIO_AK", MINIO_ACCESS_KEY),
        ("RIVET_TEST_MINIO_SK", MINIO_SECRET_KEY),
    ]);
    let endpoint = format!("http://{S3_HOST}:9000");
    let run = |settings: &str| {
        Rig::pg_batch(table.name())
            .dest_s3(S3_BUCKET, &prefix, &endpoint)
            .dest_settings(settings)
            .run_args_env(&[], &env)
    };
    let refused = run("allow_remote_endpoint: true");
    assert_refused(
        &refused,
        Refused::by_code("RIVET_CONFIG_REMOTE_PLAINTEXT", 1),
    );
    assert_eq!(store.asked(), Vec::<String>::new());
    let out = run("allow_remote_endpoint: true, allow_plaintext: true");
    assert!(out.status.success(), "{}", stderr_of(&out));
    assert!(
        store
            .asked()
            .iter()
            .any(|a| a.contains(&format!("http://{S3_HOST}:9000/"))),
        "{:?}",
        store.asked()
    );
    let pulled = tempfile::tempdir().expect("a temp dir");
    let files = format!("{prefix}/{}/", table.name());
    assert!(minio_pull_prefix(S3_BUCKET, &files, pulled.path()) > 0);
}

/// A loopback address whose queue is full of `held` connections, so that a new one gets no answer at all.
struct SilentAddress {
    listener: TcpListener,
    held: Vec<TcpStream>,
}

impl SilentAddress {
    /// Fill a short queue until a connection is left without an answer.
    fn start() -> Self {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_io()
            .build()
            .expect("a runtime");
        let listener = runtime.block_on(async {
            let socket = tokio::net::TcpSocket::new_v4().expect("a socket");
            let any = SocketAddr::from(([127, 0, 0, 1], 0));
            socket.bind(any).expect("bind a loopback port");
            socket.listen(1).expect("listen").into_std().expect("std")
        });
        listener.set_nonblocking(false).expect("a blocking accept");
        let mut silent = Self {
            listener,
            held: Vec::new(),
        };
        let at = silent.at();
        while let Ok(taken) = TcpStream::connect_timeout(&at, Duration::from_millis(500)) {
            silent.held.push(taken);
            assert!(silent.held.len() < 1024, "{at} takes every connection");
        }
        silent
    }

    fn at(&self) -> SocketAddr {
        self.listener.local_addr().expect("the address")
    }

    /// Let go of the queue and answer as the store at `upstream`.
    fn answer_as(self, upstream: &str) -> TcpForward {
        drop(self.held);
        let at = upstream.trim_start_matches("http://").trim_end_matches('/');
        TcpForward::on(self.listener, at.parse().expect("an address and a port"))
    }
}

/// `doctor` gives up on a store address that gives no answer after the 10 s a connection may wait, not after 30, and the same config delivers once the address answers. Fix cell of #2092.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_silent_store_address_is_given_up_within_the_connect_limit() {
    let (pg, minio, _duckdb) = needs::<(Postgres, Minio, DuckDb)>();
    ensure_minio_bucket(S3_BUCKET);
    let table = seed_pg_numeric_table(20);
    let prefix = unique_name("dc_silent");
    let source = unique_name("RIVET_SILENT_STORE_SOURCE").to_uppercase();
    let store = SilentAddress::start();
    let rig = Rig::pg_batch(table.name()).source_url_env(&source).dest_s3(
        S3_BUCKET,
        &prefix,
        &format!("http://{}", store.at()),
    );
    let mut env = vec![
        ("RIVET_TEST_MINIO_AK", MINIO_ACCESS_KEY),
        ("RIVET_TEST_MINIO_SK", MINIO_SECRET_KEY),
    ];
    let asked = Instant::now();
    let doctor = rig.cli_env(&["doctor"], &env);
    let waited = asked.elapsed();
    let said = String::from_utf8_lossy(&doctor.stdout);
    let failed = format!("[FAIL] Destination S3({S3_BUCKET}) -- ");
    assert!(!doctor.status.success() && said.contains(&failed), "{said}");
    assert!(waited < Duration::from_secs(20), "doctor took {waited:?}");

    let _answers = store.answer_as(&minio.url());
    let url = pg.url();
    env.push((&source, &url));
    let run = rig.run_args_env(&[], &env);
    assert!(run.status.success(), "{}", stderr_of(&run));
    assert_eq!(minio_parquet_total_rows(S3_BUCKET, &prefix), 20);
}
