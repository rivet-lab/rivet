//! The HTTP transport every cloud operator sends through.

use crate::config::DestinationConfig;
use crate::error::{Surface, codes};
use anyhow::OrCode as _;
use futures_util::StreamExt as _;
use http::header::{AUTHORIZATION, HOST};
use http::{HeaderValue, Request, Response, Uri, request::Parts};
use opendal::{
    Buffer, Error, ErrorKind, Executor, HttpBody, HttpTransport, HttpTransporter, Operator,
};
use opendal_executor_tokio::TokioExecutor;
use opendal_http_transport_reqwest::ReqwestTransport;
use reqsign::aws;
use reqsign::google::{
    Credential, DefaultCredentialProvider, EnvCredentialProvider, RequestSigner,
    StaticCredentialProvider, VmMetadataCredentialProvider, WellKnownCredentialProvider,
};
use reqsign::{
    Context, OsEnv, ProvideCredential as _, ProvideCredentialDyn, RustCryptoProvider, Signer,
};
use reqsign_command_execute_tokio::TokioCommandExecute;
use std::sync::Arc;
use std::time::Duration;

use crate::error::{NO_DRIVER, Result, Said};
use crate::gcp_auth::AdcUserTokenLoader;
use crate::silence::{Server, Wait};
use crate::unreachable::unknown_host;

/// The scope a GCS request is signed for.
const GCS_SCOPE: &str = "https://www.googleapis.com/auth/devstorage.read_write";

/// Reads a credential file in place, so a provider can be asked outside a runtime.
#[derive(Debug)]
struct PlainFileRead;

impl reqsign::FileRead for PlainFileRead {
    fn file_read(&self, path: &str) -> impl Future<Output = reqsign::Result<Vec<u8>>> {
        std::future::ready(
            std::fs::read(path)
                .map_err(|e| reqsign::Error::config_invalid("cannot read the file").with_source(e)),
        )
    }
}

/// The context a credential provider reads the process environment and the credential files through.
pub(super) fn credential_context() -> Context {
    Context::new()
        .with_crypto(RustCryptoProvider::new())
        .with_env(OsEnv)
        .with_file_read(PlainFileRead)
}

/// [`credential_context`] that can also ask a token endpoint and run a credential process.
fn asking_context() -> Result<Context> {
    let client = crate::http::shared_client().or_code(&codes::DEST_REQUEST_FAILED)?;
    let http = HttpTransporter::new(CloudTransport::new(client, Surface::ProviderStore, None));
    Ok(credential_context()
        .with_http_send(http)
        .with_command_execute(TokioCommandExecute))
}

/// Who signs the requests of an operator that does not sign itself.
pub(super) enum Identity {
    Google(GoogleIdentity),
    Aws(Signer<aws::Credential>),
}

impl Identity {
    /// The identity `provider` answers with, signing for S3 in `region`.
    pub(super) fn aws(
        provider: Arc<dyn ProvideCredentialDyn<Credential = aws::Credential>>,
        region: &str,
    ) -> Result<Self> {
        Ok(Self::Aws(Signer::new(
            asking_context()?,
            provider,
            aws::RequestSigner::new("s3", region),
        )))
    }

    /// Put this identity's authorization on `parts`.
    async fn sign(&self, parts: &mut Parts) -> anyhow::Result<()> {
        match self {
            Self::Google(google) => google.sign(parts).await,
            Self::Aws(signer) => {
                signer
                    .sign(parts, None)
                    .await
                    .or_code(&codes::DEST_CREDENTIALS_INVALID)?;
                parts.headers.remove(HOST);
                Ok(())
            }
        }
    }
}

/// The one Google identity a GCS operator signs with; a refusal stops the request and never falls to another identity.
pub(super) enum GoogleIdentity {
    Adc(Box<AdcUserTokenLoader>),
    Key(Signer<Credential>),
}

impl GoogleIdentity {
    /// The identity of the key file whose JSON is `key`.
    pub(super) fn key(key: &[u8]) -> Result<Self> {
        Ok(Self::Key(Signer::new(
            asking_context()?,
            StaticCredentialProvider::new(
                std::str::from_utf8(key).or_code(&codes::DEST_CREDENTIALS_INVALID)?,
            )
            .with_scope(GCS_SCOPE),
            RequestSigner::new("storage").with_scope(GCS_SCOPE),
        )))
    }

    /// The identity of the machine, looked for where the operator itself looks: the environment, the well-known file, the VM metadata.
    pub(super) fn ambient() -> Result<Self> {
        let chain = DefaultCredentialProvider::builder()
            .env(EnvCredentialProvider::new().with_scope(GCS_SCOPE))
            .well_known(WellKnownCredentialProvider::new().with_scope(GCS_SCOPE))
            .vm_metadata(VmMetadataCredentialProvider::new().with_scope(GCS_SCOPE))
            .build();
        Ok(Self::Key(Signer::new(
            asking_context()?,
            chain,
            RequestSigner::new("storage").with_scope(GCS_SCOPE),
        )))
    }

    /// Put this identity's authorization on `parts`.
    async fn sign(&self, parts: &mut Parts) -> anyhow::Result<()> {
        match self {
            Self::Adc(loader) => {
                let token = loader
                    .provide_credential(&Context::new())
                    .await
                    .or_code(&codes::DEST_CREDENTIALS_INVALID)?;
                let token = token.and_then(|c| c.token).ok_or_else(|| {
                    crate::error::coded(
                        crate::error::codes::DEST_CREDENTIALS_INVALID,
                        "no access token",
                    )
                })?;
                let mut value = HeaderValue::from_str(&format!("Bearer {}", token.access_token))
                    .or_code(&codes::DEST_CREDENTIALS_INVALID)?;
                value.set_sensitive(true);
                parts.headers.insert(AUTHORIZATION, value);
            }
            Self::Key(signer) => {
                signer
                    .sign(parts, None)
                    .await
                    .or_code(&codes::DEST_CREDENTIALS_INVALID)?;
                parts.headers.remove(HOST);
            }
        }
        Ok(())
    }
}

/// How long a store is asked for a sign of life before the question counts as unanswered.
const QUESTION: Duration = Duration::from_secs(30);

/// The longest wait for the head of an answer to a request with a body of `sent` bytes, from a store that answers others: ten minutes, and the time the body takes at 16 KB/s.
fn longest_answer(sent: usize) -> Duration {
    Duration::from_secs(600) + Duration::from_millis(crate::scalar::to_u64(sent) / 16)
}

/// How the store at `root` left an unsigned request unanswered on `runtime`; any HTTP answer, a refusal too, is `None`.
fn silence_of(
    client: &reqwest::Client,
    runtime: &tokio::runtime::Handle,
    root: &str,
) -> Option<String> {
    let question = async { client.head(root).timeout(QUESTION).send().await };
    let failed = runtime.block_on(question).err()?.without_url();
    Some(Said::by(&NO_DRIVER, &failed).words)
}

/// The store that serves `uri`.
fn store_at(client: &reqwest::Client, uri: &Uri) -> Option<Arc<Server>> {
    let (scheme, host) = (uri.scheme_str()?, uri.authority()?.host());
    let root = match uri.port_u16() {
        Some(port) => format!("{scheme}://{host}:{port}/"),
        None => format!("{scheme}://{host}/"),
    };
    let (client, runtime) = (client.clone(), tokio::runtime::Handle::current());
    let at = root.clone();
    let ask = move || silence_of(&client, &runtime, &at);
    Some(Server::asked_by(&root, ask))
}

/// The answer that did not come, which the retry layer asks for again.
fn unanswered(met: std::io::Error) -> Error {
    Error::new(ErrorKind::Unexpected, "the store gave no answer")
        .set_temporary()
        .with_operation("rivet::fetch")
        .set_source(met)
}

/// What `asked` answers, unless `store` stops answering or `longest` is over.
async fn answered<T>(
    store: Option<Arc<Server>>,
    longest: Duration,
    asked: impl Future<Output = opendal::Result<T>>,
) -> opendal::Result<T> {
    let mut wait = Wait::new(store);
    let mut asked = std::pin::pin!(asked);
    let waited = std::future::poll_fn(|cx| {
        let polled = asked.as_mut().poll(cx);
        wait.or_silent(cx, polled)
    });
    match tokio::time::timeout(longest, waited).await {
        Ok(ended) => ended.map_err(unanswered)?,
        Err(late) => Err(unanswered(late.into())),
    }
}

/// Sends through the process's client, signing with `identity` when the operator does not sign itself; a wait for the store ends when it stops answering.
struct CloudTransport {
    client: reqwest::Client,
    inner: ReqwestTransport,
    identity: Option<Identity>,
    store: Surface,
}

/// `err` of a request to `url`, led by the name of a host that does not resolve; its kind and its retry stay, and any other error passes through.
fn name_an_unknown_host(store: Surface, url: &str, err: Error) -> Error {
    let Some(failed) = std::error::Error::source(&err).and_then(|e| unknown_host(store, url, e))
    else {
        return err;
    };
    Error::new(err.kind(), "the store's host name does not resolve")
        .with_operation("reqwest::send")
        .with_temporary(err.is_temporary())
        .set_source(failed.into_chain())
}

impl CloudTransport {
    /// The transport of `client` to `store`.
    fn new(client: reqwest::Client, store: Surface, identity: Option<Identity>) -> Self {
        Self {
            inner: ReqwestTransport::new(client.clone()),
            client,
            identity,
            store,
        }
    }

    /// The answer to `req`, whose wait and the waits of its body end with the store.
    async fn send(&self, req: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
        let store = store_at(&self.client, req.uri());
        let longest = longest_answer(req.body().len());
        let answer = answered(store.clone(), longest, self.inner.fetch(req)).await?;
        let mut wait = Wait::new(store);
        Ok(answer.map(|body| {
            body.map_inner(|mut stream| {
                Box::new(futures_util::stream::poll_fn(move |cx| {
                    let polled = stream.poll_next_unpin(cx);
                    wait.or_silent(cx, polled).map(|ended| match ended {
                        Ok(next) => next,
                        Err(met) => Some(Err(unanswered(met))),
                    })
                }))
            })
        }))
    }

    /// Send `req`, signed by the identity when there is one.
    async fn send_signed(&self, req: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
        let Some(identity) = &self.identity else {
            return self.send(req).await;
        };
        let (mut parts, body) = req.into_parts();
        identity.sign(&mut parts).await.map_err(|e| {
            Error::new(
                ErrorKind::Unexpected,
                "loading credential to sign http request",
            )
            .set_temporary()
            .with_operation("reqsign::LoadCredential")
            .set_source(e.into_chain())
        })?;
        self.send(Request::from_parts(parts, body)).await
    }
}

impl HttpTransport for CloudTransport {
    async fn fetch(&self, req: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
        let url = req.uri().to_string();
        let sent = self.send_signed(req).await;
        let Err(err) = sent else { return sent };
        let store = self.store;
        let named =
            tokio::task::spawn_blocking(move || name_an_unknown_host(store, &url, err)).await;
        Err(named.unwrap_or_else(|e| {
            Error::new(ErrorKind::Unexpected, "the host lookup did not finish").set_source(e)
        }))
    }
}

/// `op` sending through the process's client and waiting on Tokio, signed by `identity` when one is given; the cloud services sign with the crypto chosen here, over TLS that also trusts the `ca_file` of `config`.
pub(super) fn through_rivet_http(
    op: Operator,
    config: &DestinationConfig,
    identity: Option<GoogleIdentity>,
) -> Result<Operator> {
    let transport = transporter(config, identity.map(Identity::Google))?;
    let ctx = op
        .context()
        .with_http_transport(transport)
        .with_executor(Executor::with(TokioExecutor::default()));
    Ok(op.with_context(ctx))
}

/// The process's client towards the store of `config`, over TLS that also trusts its `ca_file`, signing with `identity` when one is given.
pub(super) fn transporter(
    config: &DestinationConfig,
    identity: Option<Identity>,
) -> Result<HttpTransporter> {
    if reqsign::crypto::install_default(RustCryptoProvider::new()).is_err() {
        log::trace!("the cloud signer already has a crypto provider");
    }
    let client = match &config.ca_file {
        Some(path) => crate::http::client_trusting(crate::http::ca_certificates(
            "destination",
            "destination.ca_file",
            path,
            &codes::CONFIG_TLS_CA_INVALID,
        )?),
        None => crate::http::shared_client(),
    };
    let store = match &config.endpoint {
        Some(_) => Surface::OwnStore,
        None => Surface::ProviderStore,
    };
    let client = client.or_code(&codes::DEST_REQUEST_FAILED)?;
    Ok(HttpTransporter::new(CloudTransport::new(
        client, store, identity,
    )))
}

#[cfg(test)]
mod tests {
    use crate::config::{DestinationConfig, DestinationType};
    use crate::destination::transport::{
        answered, asking_context, longest_answer, silence_of, store_at,
    };
    use crate::silence::Server;
    use crate::test_stub::http::Stand;
    use std::sync::Arc;
    use std::time::Duration;

    const LONG: Duration = Duration::from_secs(20);

    /// What `asked` answers within `longest` from a store whose every question ends as `silence` says.
    fn outcome(
        silence: Option<&'static str>,
        longest: Duration,
        asked: impl Future<Output = opendal::Result<u8>>,
    ) -> opendal::Result<u8> {
        let store = Server::impatient(move || silence.map(str::to_string));
        runtime().block_on(answered(Some(store), longest, asked))
    }

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a runtime")
    }

    /// An answer that takes several silences.
    async fn late() -> opendal::Result<u8> {
        tokio::time::sleep(Duration::from_millis(1500)).await;
        Ok(7)
    }

    /// A late answer is waited for while the store answers others; a silent store, and one that never gets to this request, end it for a retry.
    #[test]
    fn a_wait_for_a_store_ends_when_the_store_stops_answering() {
        assert_eq!(outcome(None, LONG, late()).expect("the late answer"), 7);
        for (silence, longest) in [
            (Some("no answer"), LONG),
            (None, Duration::from_millis(500)),
        ] {
            let met = outcome(silence, longest, std::future::pending()).expect_err("given up");
            assert!(met.is_temporary(), "{met}");
        }
    }

    /// A credential provider can run its process and ask its token endpoint.
    #[test]
    fn a_credential_provider_reaches_a_process_and_an_endpoint() {
        let stand = Stand::start(|_, _| (200, "a token".into()));
        let asked = http::Request::get(stand.endpoint()).body(Default::default());
        let (ran, answer) = runtime().block_on(async {
            let context = asking_context().unwrap();
            (
                context.command_execute("echo", &["a key"]).await,
                context.http_send_as_string(asked.unwrap()).await,
            )
        });
        assert_eq!(ran.unwrap().stdout, b"a key\n");
        assert_eq!(answer.unwrap().into_body(), "a token");
    }

    /// A large body gets the time a slow line needs for it.
    #[test]
    fn the_longest_wait_grows_with_the_body() {
        assert_eq!(longest_answer(0), Duration::from_secs(600));
        assert_eq!(longest_answer(16_000_000), Duration::from_secs(1600));
    }

    /// Every request to one address asks one store, and a store on another port is another.
    #[test]
    fn the_requests_to_an_address_share_its_store() {
        let runtime = runtime();
        let _entered = runtime.enter();
        let client = crate::http::shared_client().expect("a client");
        let store = |uri: &str| store_at(&client, &uri.parse().expect(uri)).expect("a store");
        let first = store("https://one-store.invalid/bucket/a?uploads");
        assert!(Arc::ptr_eq(&first, &store("https://one-store.invalid/b")));
        let other = store("https://one-store.invalid:9000/b");
        assert!(!Arc::ptr_eq(&first, &other));
    }

    /// Any HTTP answer is a sign of life, a refusal too; a closed port is silence.
    #[test]
    fn a_store_that_refuses_the_question_is_alive() {
        let runtime = tokio::runtime::Runtime::new().expect("a runtime");
        let client = crate::http::shared_client().expect("a client");
        let ask = |root: &str| silence_of(&client, runtime.handle(), root);
        let refuses = crate::test_stub::http::Stand::start(|_, _| (403, String::new()));
        assert_eq!(ask(refuses.endpoint()), None);
        let listener = crate::test_stub::bind();
        let closed = format!("http://{}/", listener.local_addr().expect("its address"));
        drop(listener);
        assert!(ask(&closed).expect("nobody answers").contains("refused"));
    }

    /// A store whose host does not resolve is named first, with the setting to correct, by the probe text and by the coded write; its code and exit stay, and a refused port is not called an unknown host.
    #[test]
    fn a_store_whose_host_does_not_resolve_is_named_first() {
        for destination_type in [DestinationType::S3, DestinationType::Gcs] {
            let write = |endpoint: &str| {
                let store = crate::destination::create_destination(&DestinationConfig {
                    destination_type,
                    bucket: Some("b".into()),
                    region: Some("us-east-1".into()),
                    endpoint: Some(endpoint.into()),
                    allow_anonymous: true,
                    ..Default::default()
                })
                .unwrap();
                let part = tempfile::NamedTempFile::new().unwrap();
                std::fs::write(part.path(), "x").unwrap();
                store.write(part.path(), "part.parquet").unwrap_err()
            };
            let told = "cannot resolve host `store.rivet-no-such-host.invalid` — check the host name in `endpoint:`, and that this machine's DNS knows it";
            let err = write("http://store.rivet-no-such-host.invalid:9000");
            crate::error::assert_coded(&err, "RIVET_DEST_MANIFEST_NOT_WRITTEN", 1);
            assert_eq!(crate::destination::trim_probe_error(&err), told);
            let first = format!("{told}; `part.parquet` was not written");
            assert!(err.to_string().contains(&first), "{err}");
            let refused = write("http://127.0.0.1:1");
            crate::error::assert_coded(&refused, "RIVET_DEST_MANIFEST_NOT_WRITTEN", 1);
            assert!(crate::error::store_connect_failure(&refused).is_none());
        }
    }

    /// Every cloud store reads `ca_file` when it is opened: a missing file is refused by code before any request.
    #[test]
    fn a_missing_ca_file_is_refused_when_the_store_is_opened() {
        for destination_type in [
            DestinationType::S3,
            DestinationType::Gcs,
            DestinationType::Azure,
        ] {
            let open = |ca_file: Option<&str>| {
                crate::destination::create_destination(&DestinationConfig {
                    destination_type,
                    bucket: Some("b".into()),
                    region: Some("us-east-1".into()),
                    endpoint: Some("http://127.0.0.1:1/a".into()),
                    allow_anonymous: true,
                    ca_file: ca_file.map(Into::into),
                    ..Default::default()
                })
                .map(drop)
            };
            open(None).unwrap();
            let err = open(Some("/nonexistent/rivet-ca.pem")).unwrap_err();
            crate::error::assert_coded(&err, "RIVET_CONFIG_TLS_CA_INVALID", 1);
        }
    }
}
