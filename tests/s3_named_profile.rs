//! A named `aws_profile` is used or refused by code; an ambient identity never replaces it.
#![forbid(unsafe_code)]
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::io::{Read, Write};
use std::sync::{Arc, Mutex};

use rivet::config::{DestinationConfig, DestinationType};
use rivet::destination_for_tests::create_destination;

const AWS_ENV: &[&str] = &[
    "AWS_PROFILE",
    "AWS_CONFIG_FILE",
    "AWS_SHARED_CREDENTIALS_FILE",
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
    "AWS_ROLE_ARN",
    "AWS_ROLE_SESSION_NAME",
    "AWS_WEB_IDENTITY_TOKEN_FILE",
    "AWS_EC2_METADATA_DISABLED",
    "AWS_REGION",
    "AWS_DEFAULT_REGION",
    "AWS_ENDPOINT_URL",
    "AWS_STS_REGIONAL_ENDPOINTS",
    "RIVET_TEST_S3_NAMED_AK",
    "RIVET_TEST_S3_NAMED_SK",
    "RIVET_TEST_S3_NAMED_TOK",
];

/// The name of the test this macro is written in.
macro_rules! test_name {
    () => {{
        fn here() {}
        std::any::type_name_of_val(&here)
            .strip_suffix("::here")
            .and_then(|path| path.rsplit("::").next())
            .expect("a test fn path")
    }};
}

const CHILD: &str = "RIVET_S3_NAMED_PROFILE_CHILD";

struct Stand {
    _dir: tempfile::TempDir,
}

impl Stand {
    /// Re-run test `name` in a child whose AWS variables are scrubbed then set to `env`; the child gets `Some`, the parent grades the child and gets `None`.
    fn new(
        name: &str,
        credentials: &str,
        config: &str,
        env: &[(&'static str, &str)],
    ) -> Option<Self> {
        let dir = tempfile::tempdir().unwrap();
        #[expect(
            clippy::disallowed_methods,
            reason = "the harness reads its own child marker"
        )]
        let is_child = std::env::var_os(CHILD).is_some();
        if is_child {
            return Some(Self { _dir: dir });
        }
        std::fs::write(dir.path().join("credentials"), credentials).unwrap();
        std::fs::write(dir.path().join("config"), config).unwrap();
        let mut child = std::process::Command::new(std::env::current_exe().unwrap());
        child
            .args(["--exact", name, "--test-threads=1"])
            .env(CHILD, "1");
        for k in AWS_ENV {
            child.env_remove(k);
        }
        child
            .env(
                "AWS_SHARED_CREDENTIALS_FILE",
                dir.path().join("credentials"),
            )
            .env("AWS_CONFIG_FILE", dir.path().join("config"));
        for (k, v) in env {
            child.env(k, v);
        }
        let out = child.output().unwrap();
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            out.status.success() && stdout.contains("test result: ok. 1 passed"),
            "{name} in its scrubbed child: {stdout}{}",
            String::from_utf8_lossy(&out.stderr)
        );
        None
    }
}

struct Mock {
    endpoint: String,
    requests: Arc<Mutex<Vec<String>>>,
}

impl Mock {
    /// A loopback S3 that answers every request 404 and records its head.
    fn start() -> Self {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let requests = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&requests);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { continue };
                let mut head = [0u8; 8192];
                let n = stream.read(&mut head).unwrap_or(0);
                seen.lock()
                    .unwrap()
                    .push(String::from_utf8_lossy(&head[..n]).into_owned());
                let _ = stream.write_all(
                    b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                );
            }
        });
        Self { endpoint, requests }
    }

    fn signing_key(&self) -> Option<String> {
        let requests = self.requests.lock().unwrap();
        let lower = requests.first()?.to_ascii_lowercase();
        let at = lower.find("credential=")? + "credential=".len();
        let key = requests.first()?[at..].split('/').next()?.to_string();
        Some(key)
    }

    fn sent_a_session_token(&self) -> bool {
        self.requests
            .lock()
            .unwrap()
            .first()
            .is_some_and(|r| r.to_ascii_lowercase().contains("x-amz-security-token"))
    }

    fn sent_an_authorization(&self) -> bool {
        self.requests
            .lock()
            .unwrap()
            .first()
            .is_some_and(|r| r.to_ascii_lowercase().contains("authorization:"))
    }

    fn request_count(&self) -> usize {
        self.requests.lock().unwrap().len()
    }
}

fn s3(endpoint: &str, profile: Option<&str>) -> DestinationConfig {
    DestinationConfig {
        destination_type: DestinationType::S3,
        bucket: Some("b".into()),
        region: Some("us-east-1".into()),
        endpoint: Some(endpoint.into()),
        aws_profile: profile.map(Into::into),
        ..Default::default()
    }
}

/// Build the store, send one HEAD, and return the access key the request was signed with.
fn signed_with(mock: &Mock, cfg: &DestinationConfig) -> anyhow::Result<Option<String>> {
    let dest = create_destination(cfg)?;
    let _ = dest.head("probe");
    Ok(mock.signing_key())
}

fn refusal(err: &anyhow::Error) -> String {
    assert_eq!(
        rivet_core::facade::error::error_code(err),
        Some("RIVET_DEST_CREDENTIALS_INVALID"),
        "{err:#}"
    );
    format!("{err:#}")
}

const NAMED_AND_AMBIENT: &str = "[named-prod]\naws_access_key_id = AKIANAMEDPROD\naws_secret_access_key = named-secret\n\n[ambient-dev]\naws_access_key_id = AKIAAMBIENTDEV\naws_secret_access_key = ambient-secret\n";

#[test]
fn a_named_profile_signs_with_its_own_keys() {
    let Some(_s) = Stand::new(test_name!(), NAMED_AND_AMBIENT, "", &[]) else {
        return;
    };
    let mock = Mock::start();
    let key = signed_with(&mock, &s3(&mock.endpoint, Some("named-prod"))).unwrap();
    assert_eq!(key.as_deref(), Some("AKIANAMEDPROD"));
}

#[test]
fn a_named_profile_in_the_config_file_signs_with_its_keys_and_session_token() {
    let Some(_s) = Stand::new(
        test_name!(),
        "",
        "[profile named-prod]\naws_access_key_id = ASIANAMEDCFG\naws_secret_access_key = s\naws_session_token = tok\nregion = eu-west-1\n",
        &[],
    ) else {
        return;
    };
    let mock = Mock::start();
    let key = signed_with(&mock, &s3(&mock.endpoint, Some("named-prod"))).unwrap();
    assert_eq!(key.as_deref(), Some("ASIANAMEDCFG"));
    assert!(mock.sent_a_session_token());
}

#[test]
fn an_ambient_aws_profile_equal_to_the_named_one_is_the_same_profile() {
    let Some(_s) = Stand::new(
        test_name!(),
        NAMED_AND_AMBIENT,
        "",
        &[("AWS_PROFILE", "named-prod")],
    ) else {
        return;
    };
    let mock = Mock::start();
    let key = signed_with(&mock, &s3(&mock.endpoint, Some("named-prod"))).unwrap();
    assert_eq!(key.as_deref(), Some("AKIANAMEDPROD"));
}

#[test]
fn ambient_access_keys_never_replace_a_named_profile() {
    let Some(_s) = Stand::new(
        test_name!(),
        NAMED_AND_AMBIENT,
        "",
        &[
            ("AWS_ACCESS_KEY_ID", "AKIAENVAMBIENT"),
            ("AWS_SECRET_ACCESS_KEY", "env-secret"),
        ],
    ) else {
        return;
    };
    let mock = Mock::start();
    let key = signed_with(&mock, &s3(&mock.endpoint, Some("named-prod"))).unwrap();
    assert_eq!(key.as_deref(), Some("AKIANAMEDPROD"));
}

#[test]
fn an_ambient_aws_profile_that_differs_is_refused_before_any_request() {
    let Some(_s) = Stand::new(
        test_name!(),
        NAMED_AND_AMBIENT,
        "",
        &[("AWS_PROFILE", "ambient-dev")],
    ) else {
        return;
    };
    let mock = Mock::start();
    let err = match signed_with(&mock, &s3(&mock.endpoint, Some("named-prod"))) {
        Err(e) => e,
        Ok(key) => panic!("the store was built and signed with {key:?}"),
    };
    let shown = refusal(&err);
    for needle in ["named-prod", "ambient-dev", "AWS_PROFILE", "unset"] {
        assert!(shown.contains(needle), "{needle}: {shown}");
    }
    assert_eq!(mock.request_count(), 0);
}

#[test]
fn a_missing_named_profile_is_refused_before_any_request() {
    let Some(_s) = Stand::new(
        test_name!(),
        NAMED_AND_AMBIENT,
        "",
        &[
            ("AWS_ACCESS_KEY_ID", "AKIAENVAMBIENT"),
            ("AWS_SECRET_ACCESS_KEY", "env-secret"),
        ],
    ) else {
        return;
    };
    let mock = Mock::start();
    let err = match signed_with(&mock, &s3(&mock.endpoint, Some("ghost"))) {
        Err(e) => e,
        Ok(key) => panic!("the store was built and signed with {key:?}"),
    };
    let shown = refusal(&err);
    for needle in ["ghost", "aws_profile", "credentials", "static"] {
        assert!(shown.contains(needle), "{needle}: {shown}");
    }
    assert_eq!(mock.request_count(), 0);
}

#[test]
fn a_named_profile_without_static_keys_is_refused_not_sent_to_the_instance_metadata() {
    let Some(_s) = Stand::new(
        test_name!(),
        "",
        "[profile sso-prod]\nsso_session = corp\nregion = eu-west-1\n",
        &[],
    ) else {
        return;
    };
    let mock = Mock::start();
    let err = match signed_with(&mock, &s3(&mock.endpoint, Some("sso-prod"))) {
        Err(e) => e,
        Ok(key) => panic!("the store was built and signed with {key:?}"),
    };
    let shown = refusal(&err);
    assert!(
        shown.contains("sso-prod") && shown.contains("export-credentials"),
        "{shown}"
    );
    assert_eq!(mock.request_count(), 0);
}

#[test]
fn a_named_profile_that_assumes_a_web_identity_role_is_accepted() {
    let Some(_s) = Stand::new(
        test_name!(),
        "",
        "[profile irsa]\nrole_arn = arn:aws:iam::1:role/r\nweb_identity_token_file = /tmp/none\n",
        &[],
    ) else {
        return;
    };
    let mock = Mock::start();
    let cfg = s3(&mock.endpoint, Some("irsa"));
    let built = create_destination(&cfg)
        .map(|_| ())
        .map_err(|e| format!("{e:#}"));
    assert_eq!(built, Ok(()));
}

#[test]
fn no_named_profile_keeps_the_ambient_chain() {
    let Some(_s) = Stand::new(
        test_name!(),
        NAMED_AND_AMBIENT,
        "",
        &[
            ("AWS_ACCESS_KEY_ID", "AKIAENVAMBIENT"),
            ("AWS_SECRET_ACCESS_KEY", "env-secret"),
        ],
    ) else {
        return;
    };
    let mock = Mock::start();
    let key = signed_with(&mock, &s3(&mock.endpoint, None)).unwrap();
    assert_eq!(key.as_deref(), Some("AKIAENVAMBIENT"));
}

#[test]
fn named_key_env_vars_keep_signing_with_their_values() {
    let Some(_s) = Stand::new(
        test_name!(),
        NAMED_AND_AMBIENT,
        "",
        &[
            ("RIVET_TEST_S3_NAMED_AK", "AKIANAMEDENV"),
            ("RIVET_TEST_S3_NAMED_SK", "named-env-secret"),
            ("AWS_ACCESS_KEY_ID", "AKIAENVAMBIENT"),
            ("AWS_SECRET_ACCESS_KEY", "env-secret"),
        ],
    ) else {
        return;
    };
    let mock = Mock::start();
    let mut cfg = s3(&mock.endpoint, None);
    cfg.access_key_env = Some("RIVET_TEST_S3_NAMED_AK".into());
    cfg.secret_key_env = Some("RIVET_TEST_S3_NAMED_SK".into());
    let key = signed_with(&mock, &cfg).unwrap();
    assert_eq!(key.as_deref(), Some("AKIANAMEDENV"));
}

const AMBIENT_KEYS: [(&str, &str); 3] = [
    ("AWS_ACCESS_KEY_ID", "AKIAENVAMBIENT"),
    ("AWS_SECRET_ACCESS_KEY", "env-secret"),
    ("AWS_SESSION_TOKEN", "ambient-session-token"),
];

fn with_named_keys(mut cfg: DestinationConfig) -> DestinationConfig {
    cfg.access_key_env = Some("RIVET_TEST_S3_NAMED_AK".into());
    cfg.secret_key_env = Some("RIVET_TEST_S3_NAMED_SK".into());
    cfg
}

const NAMED_KEYS: [(&str, &str); 2] = [
    ("RIVET_TEST_S3_NAMED_AK", "AKIANAMEDENV"),
    ("RIVET_TEST_S3_NAMED_SK", "named-env-secret"),
];

#[test]
fn configured_keys_never_carry_the_ambient_session_token() {
    let mut env = NAMED_KEYS.to_vec();
    env.extend(AMBIENT_KEYS);
    let Some(_s) = Stand::new(test_name!(), NAMED_AND_AMBIENT, "", &env) else {
        return;
    };
    let mock = Mock::start();
    let key = signed_with(&mock, &with_named_keys(s3(&mock.endpoint, None))).unwrap();
    assert_eq!(key.as_deref(), Some("AKIANAMEDENV"));
    assert!(!mock.sent_a_session_token());
}

#[test]
fn configured_keys_carry_the_configured_session_token() {
    let mut env = NAMED_KEYS.to_vec();
    env.extend(AMBIENT_KEYS);
    env.push(("RIVET_TEST_S3_NAMED_TOK", "configured-token"));
    let Some(_s) = Stand::new(test_name!(), NAMED_AND_AMBIENT, "", &env) else {
        return;
    };
    let mock = Mock::start();
    let mut cfg = with_named_keys(s3(&mock.endpoint, None));
    cfg.session_token_env = Some("RIVET_TEST_S3_NAMED_TOK".into());
    let key = signed_with(&mock, &cfg).unwrap();
    assert_eq!(key.as_deref(), Some("AKIANAMEDENV"));
    assert!(mock.sent_a_session_token());
    let head = mock.requests.lock().unwrap()[0].to_ascii_lowercase();
    assert!(head.contains("configured-token") && !head.contains("ambient-session-token"));
}

#[test]
fn allow_anonymous_signs_nothing_even_with_an_ambient_identity() {
    let Some(_s) = Stand::new(test_name!(), NAMED_AND_AMBIENT, "", &AMBIENT_KEYS) else {
        return;
    };
    let mock = Mock::start();
    let mut cfg = s3(&mock.endpoint, None);
    cfg.allow_anonymous = true;
    let key = signed_with(&mock, &cfg).unwrap();
    assert!(mock.request_count() >= 1);
    assert_eq!(key, None);
    assert!(!mock.sent_an_authorization() && !mock.sent_a_session_token());
}

#[test]
fn allow_anonymous_beside_any_credential_field_is_refused_by_code() {
    let Some(_s) = Stand::new(test_name!(), NAMED_AND_AMBIENT, "", &NAMED_KEYS) else {
        return;
    };
    let mock = Mock::start();
    let mut with_keys = with_named_keys(s3(&mock.endpoint, None));
    with_keys.allow_anonymous = true;
    let mut with_profile = s3(&mock.endpoint, Some("named-prod"));
    with_profile.allow_anonymous = true;
    let mut with_token = s3(&mock.endpoint, None);
    with_token.session_token_env = Some("RIVET_TEST_S3_NAMED_TOK".into());
    with_token.allow_anonymous = true;
    for cfg in [with_keys, with_profile, with_token] {
        let err = match create_destination(&cfg) {
            Err(e) => e,
            Ok(_) => panic!("{cfg:?} was built"),
        };
        assert_eq!(
            rivet_core::facade::error::error_code(&err),
            Some("RIVET_CONFIG_DESTINATION_AUTH_INVALID"),
            "{err:#}"
        );
        assert!(format!("{err:#}").contains("allow_anonymous"), "{err:#}");
    }
    assert_eq!(mock.request_count(), 0);
}

#[test]
fn a_session_token_without_its_keys_is_refused_by_code() {
    let Some(_s) = Stand::new(test_name!(), NAMED_AND_AMBIENT, "", &AMBIENT_KEYS) else {
        return;
    };
    let mock = Mock::start();
    let mut cfg = s3(&mock.endpoint, None);
    cfg.session_token_env = Some("RIVET_TEST_S3_NAMED_TOK".into());
    let err = match create_destination(&cfg) {
        Err(e) => e,
        Ok(_) => panic!("built"),
    };
    assert_eq!(
        rivet_core::facade::error::error_code(&err),
        Some("RIVET_CONFIG_DESTINATION_AUTH_INVALID"),
        "{err:#}"
    );
    assert_eq!(mock.request_count(), 0);
}

#[test]
fn the_ambient_chain_keeps_its_session_token() {
    let Some(_s) = Stand::new(test_name!(), NAMED_AND_AMBIENT, "", &AMBIENT_KEYS) else {
        return;
    };
    let mock = Mock::start();
    let key = signed_with(&mock, &s3(&mock.endpoint, None)).unwrap();
    assert_eq!(key.as_deref(), Some("AKIAENVAMBIENT"));
    assert!(mock.sent_a_session_token());
}
