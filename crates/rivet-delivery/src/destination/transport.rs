//! The HTTP transport every cloud operator sends through.

use crate::config::DestinationConfig;
use crate::error::{Surface, codes};
use anyhow::OrCode as _;
use http::header::{AUTHORIZATION, HOST};
use http::{HeaderValue, Request, Response, request::Parts};
use opendal::{
    Buffer, Error, ErrorKind, Executor, HttpBody, HttpTransport, HttpTransporter, Operator,
};
use opendal_executor_tokio::TokioExecutor;
use opendal_http_transport_reqwest::ReqwestTransport;
use reqsign::google::{Credential, RequestSigner, StaticCredentialProvider};
use reqsign::{Context, OsEnv, ProvideCredential as _, RustCryptoProvider, Signer};

use crate::error::Result;
use crate::gcp_auth::AdcUserTokenLoader;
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

/// The one Google identity a GCS operator signs with; a refusal stops the request and never falls to another identity.
pub(super) enum GoogleIdentity {
    Adc(Box<AdcUserTokenLoader>),
    Key(Signer<Credential>),
}

impl GoogleIdentity {
    /// The identity of the key file whose JSON is `key`.
    pub(super) fn key(key: &[u8]) -> Result<Self> {
        let http = HttpTransporter::new(ReqwestTransport::new(
            crate::http::shared_client().or_code(&codes::DEST_REQUEST_FAILED)?,
        ));
        Ok(Self::Key(Signer::new(
            credential_context().with_http_send(http),
            StaticCredentialProvider::new(
                std::str::from_utf8(key).or_code(&codes::DEST_CREDENTIALS_INVALID)?,
            )
            .with_scope(GCS_SCOPE),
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

/// Sends through the process's client, signing with `identity` when the operator does not sign itself.
struct CloudTransport {
    inner: ReqwestTransport,
    identity: Option<GoogleIdentity>,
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

impl HttpTransport for CloudTransport {
    async fn fetch(&self, req: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
        let url = req.uri().to_string();
        let sent = self.send(req).await;
        let Err(err) = sent else { return sent };
        let store = self.store;
        let named =
            tokio::task::spawn_blocking(move || name_an_unknown_host(store, &url, err)).await;
        Err(named.unwrap_or_else(|e| {
            Error::new(ErrorKind::Unexpected, "the host lookup did not finish").set_source(e)
        }))
    }
}

impl CloudTransport {
    /// Send `req`, signed by the identity when there is one.
    async fn send(&self, req: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
        let Some(identity) = &self.identity else {
            return self.inner.fetch(req).await;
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
        self.inner.fetch(Request::from_parts(parts, body)).await
    }
}

/// `op` sending through the process's client and waiting on Tokio, signed by `identity` when one is given; the cloud services sign with the crypto chosen here, over TLS that also trusts the `ca_file` of `config`.
pub(super) fn through_rivet_http(
    op: Operator,
    config: &DestinationConfig,
    identity: Option<GoogleIdentity>,
) -> Result<Operator> {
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
    let transport = HttpTransporter::new(CloudTransport {
        inner: ReqwestTransport::new(client.or_code(&codes::DEST_REQUEST_FAILED)?),
        identity,
        store: match &config.endpoint {
            Some(_) => Surface::OwnStore,
            None => Surface::ProviderStore,
        },
    });
    let ctx = op
        .context()
        .with_http_transport(transport)
        .with_executor(Executor::with(TokioExecutor::default()));
    Ok(op.with_context(ctx))
}

#[cfg(test)]
mod tests {
    use crate::config::{DestinationConfig, DestinationType};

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
