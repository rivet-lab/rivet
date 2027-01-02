use anyhow::OrCode as _;
use std::sync::Arc;

use futures_util::FutureExt;
use opendal::Operator;
use opendal::services::S3;
use reqsign::ProvideCredentialDyn;
use reqsign::aws::{
    AssumeRoleWithWebIdentityCredentialProvider, Credential, DefaultCredentialProvider, Profile,
    SharedConfig, StaticCredentialProvider,
};

use crate::config::{DestinationConfig, DestinationCredential};
use crate::destination::cloud::{self, CloudBackend, CloudDestination};
use crate::destination::transport::{
    Identity, credential_context, through_rivet_http, transporter,
};
use crate::destination::uploads::Uploads;
use crate::error::Result;

/// S3 object-store destination.
pub(crate) type S3Destination = CloudDestination<S3Backend>;

/// Zero-sized backend marker carrying S3's operator construction.
pub(crate) struct S3Backend;

/// Read a credential from an env var into a [`crate::secret::Secret`].
fn read_credential_env(env_name: &str, label: &str) -> Result<crate::secret::Secret> {
    let value = crate::host_env::operator_var(env_name).map_err(|e| {
        crate::error::coded(
            crate::error::codes::CONFIG_SECRET_UNSET,
            format!(
                "env var '{env_name}' for S3 {label} {}",
                crate::host_env::why_unreadable(&e)
            ),
        )
    })?;
    let secret = crate::secret::Secret::new(value);
    secret.mask_in_output();
    Ok(secret)
}

/// The identity of the shared-file profile `profile` and nothing else.
fn named_profile_identity(
    profile: &str,
) -> Result<Arc<dyn ProvideCredentialDyn<Credential = Credential>>> {
    if seeded!("named-profile-falls-back", true, false) {
        return Ok(Arc::new(DefaultCredentialProvider::new()));
    }
    let invalid =
        |why: String| crate::error::coded(crate::error::codes::DEST_CREDENTIALS_INVALID, why);
    if let Some(other) = crate::host_env::EnvVar::AwsProfile
        .var()
        .ok()
        .filter(|name| name != profile)
    {
        return Err(invalid(format!(
            "aws_profile '{profile}' is overridden by AWS_PROFILE='{other}' in the environment, which would sign with another identity.\n  Fix: unset AWS_PROFILE for this run (env -u AWS_PROFILE rivet ...), or set aws_profile to '{other}'."
        )));
    }
    let shared = SharedConfig::new().with_profile(profile);
    let loaded = shared
        .load(&credential_context())
        .now_or_never()
        .and_then(reqsign::Result::ok);
    loaded.as_ref().and_then(profile_identity).ok_or_else(|| {
        invalid(format!(
            "aws_profile '{profile}' resolved no static credentials: it is missing from the shared AWS config and credentials files (AWS_CONFIG_FILE / AWS_SHARED_CREDENTIALS_FILE, default ~/.aws), or holds no aws_access_key_id + aws_secret_access_key (an SSO or login profile does not). A named profile is never replaced by environment keys or the instance metadata.\n  Fix: add the static keys to the profile; or export temporary keys (aws configure export-credentials --format env) and use access_key_env / secret_key_env / session_token_env; or remove aws_profile to use the ambient AWS chain."
        ))
    })
}

/// The identity `profile` spells: its static keys, else its web identity role.
fn profile_identity(
    profile: &Profile,
) -> Option<Arc<dyn ProvideCredentialDyn<Credential = Credential>>> {
    if let (Some(key), Some(secret)) = (
        profile.get("aws_access_key_id"),
        profile.get("aws_secret_access_key"),
    ) {
        return Some(static_identity(
            key,
            secret,
            profile.get("aws_session_token"),
        ));
    }
    let (role, token_file) = (
        profile.get("role_arn")?,
        profile.get("web_identity_token_file")?,
    );
    let session = profile.get("role_session_name").unwrap_or("reqsign");
    let mut web = AssumeRoleWithWebIdentityCredentialProvider::with_config(
        role.to_string(),
        token_file.into(),
    )
    .with_role_session_name(session.to_string());
    if let Some(region) = profile.region() {
        web = web.with_region(region.to_string());
    }
    if profile.get("sts_regional_endpoints") == Some("regional") {
        web = web.with_regional_sts_endpoint();
    }
    Some(Arc::new(web))
}

/// Exactly these keys, never the environment, the shared files or the instance metadata.
fn static_identity(
    key: &str,
    secret: &str,
    token: Option<&str>,
) -> Arc<dyn ProvideCredentialDyn<Credential = Credential>> {
    let keys = StaticCredentialProvider::new(key, secret);
    Arc::new(match token {
        Some(token) => keys.with_session_token(token),
        None => keys,
    })
}

/// Who signs the requests of an S3 destination.
enum S3Signer {
    Given(Arc<dyn ProvideCredentialDyn<Credential = Credential>>),
    Ambient,
    Nobody,
}

/// The signer the credential settings of `config` name.
fn signer_of(config: &DestinationConfig) -> Result<S3Signer> {
    Ok(
        match DestinationCredential::choose(config, "destination")? {
            DestinationCredential::S3Profile(profile) => {
                log::info!(target: "rivet::destination::s3", "S3: using AWS profile '{}'", profile);
                S3Signer::Given(named_profile_identity(&profile)?)
            }
            DestinationCredential::S3Env {
                access_key_env,
                secret_key_env,
                session_token_env,
            } => {
                let read = |name: &Option<String>, label: &str| {
                    name.as_deref()
                        .map(|n| read_credential_env(n, label))
                        .transpose()
                };
                let key = read(&access_key_env, "access key")?;
                let secret = read(&secret_key_env, "secret key")?;
                let token = read(&session_token_env, "session token")?;
                let expose =
                    |k: &Option<crate::secret::Secret>| k.as_ref().map(|k| k.expose().to_string());
                S3Signer::Given(static_identity(
                    &expose(&key).unwrap_or_default(),
                    &expose(&secret).unwrap_or_default(),
                    expose(&token).as_deref(),
                ))
            }
            DestinationCredential::Anonymous => S3Signer::Nobody,
            DestinationCredential::Ambient
            | DestinationCredential::GcsKeyFile(_)
            | DestinationCredential::AzureKey { .. }
            | DestinationCredential::AzureSas { .. } => S3Signer::Ambient,
        },
    )
}

impl CloudBackend for S3Backend {
    const LIST_MD5_IS_TRUSTWORTHY: bool = false;
    const SCHEME: &'static str = "s3";

    /// OpenDAL reports S3's `NoSuchBucket` 404 as `ConfigInvalid`.
    const ABSENT_CONTAINER: &'static [opendal::ErrorKind] = &[
        opendal::ErrorKind::NotFound,
        opendal::ErrorKind::ConfigInvalid,
    ];

    fn build_operator(config: &DestinationConfig) -> Result<Operator> {
        let bucket = config.required_bucket("destination")?;

        let mut builder = S3::default().bucket(bucket);

        if let Some(region) = &config.region {
            builder = builder.region(region);
        }
        if let Some(endpoint) = &config.endpoint {
            builder = builder.endpoint(endpoint);
        }

        match signer_of(config)? {
            S3Signer::Given(provider) => builder = builder.credential_provider(provider),
            S3Signer::Nobody => builder = builder.skip_signature(),
            S3Signer::Ambient => {}
        }

        through_rivet_http(
            Operator::new(builder).or_code(&crate::error::codes::DEST_REQUEST_FAILED)?,
            config,
            None,
        )
    }

    fn uploads(config: &DestinationConfig) -> Result<Option<Uploads>> {
        uploads_of(config).map(Some)
    }
}

/// The name of the object a request is made up for, to read the bucket's address off it.
const ANY_OBJECT: &str = "rivet";

/// The bucket's URL and the region its requests are signed for, as the operator of `config` resolves them; no region where it does not sign.
fn bucket_address(config: &DestinationConfig) -> Result<(String, Option<String>)> {
    let op = S3Backend::build_operator(config)?;
    let request = cloud::io_runtime()?
        .block_on(op.presign_stat(ANY_OBJECT, std::time::Duration::from_secs(60)))
        .or_code(&crate::error::codes::DEST_REQUEST_FAILED)?;
    address_of(request.uri()).ok_or_else(|| {
        crate::error::coded(
            crate::error::codes::DEST_REQUEST_FAILED,
            "the bucket's address could not be read off a signed request",
        )
    })
}

/// The bucket's URL in the request `uri` for [`ANY_OBJECT`], and the region in its credential scope (`<key>/<day>/<region>/s3/aws4_request`).
fn address_of(uri: &http::Uri) -> Option<(String, Option<String>)> {
    let bucket = uri.path().strip_suffix(ANY_OBJECT)?.trim_end_matches('/');
    let region = uri.query().and_then(|query| {
        let scope = query
            .split('&')
            .find_map(|pair| pair.strip_prefix("X-Amz-Credential="))?;
        let scope = opendal::raw::percent_decode_path(scope);
        scope.rsplit('/').nth(2).map(str::to_string)
    });
    Some((
        format!("{}://{}{bucket}", uri.scheme_str()?, uri.authority()?),
        region,
    ))
}

/// The bucket of `config` over the S3 API, signed by the identity its operator signs with.
fn uploads_of(config: &DestinationConfig) -> Result<Uploads> {
    let (bucket, region) = bucket_address(config)?;
    let identity = match (signer_of(config)?, region) {
        (S3Signer::Given(provider), Some(region)) => Some(Identity::aws(provider, &region)?),
        (S3Signer::Ambient, Some(region)) => Some(Identity::aws(
            Arc::new(DefaultCredentialProvider::new()),
            &region,
        )?),
        (S3Signer::Nobody, _) | (_, None) => None,
    };
    Ok(Uploads::new(
        bucket,
        transporter(config, identity)?,
        "s3:ListBucketMultipartUploads and s3:AbortMultipartUpload",
    ))
}

#[cfg(test)]
mod tests {
    use crate::destination::s3;
    use futures_util::FutureExt as _;

    /// The access key, secret key and session token `identity` answers with, asked without a runtime.
    fn keys_of(
        identity: &std::sync::Arc<dyn s3::ProvideCredentialDyn<Credential = s3::Credential>>,
    ) -> (String, String, Option<String>) {
        let ctx = s3::credential_context();
        let got = identity.provide_credential_dyn(&ctx).now_or_never();
        let key = got.unwrap().unwrap().unwrap();
        (key.access_key_id, key.secret_access_key, key.session_token)
    }

    /// The env-key identity carries exactly the access key, the secret key and the session token it was given.
    #[test]
    fn the_static_identity_carries_all_three_parts() {
        let with_token = s3::static_identity("k", "s", Some("t"));
        assert_eq!(
            keys_of(&with_token),
            ("k".into(), "s".into(), Some("t".into()))
        );
        let without = s3::static_identity("k", "s", None);
        assert_eq!(keys_of(&without), ("k".into(), "s".into(), None));
    }

    /// A profile signs with its static keys, else with its web identity role, and holds no identity otherwise.
    #[test]
    fn a_profile_spells_static_keys_then_a_web_identity_role_or_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("credentials");
        std::fs::write(
            &file,
            "[keys]\naws_access_key_id = K\naws_secret_access_key = S\nrole_arn = r\nweb_identity_token_file = f\n\n[web]\nregion = eu-west-1\nrole_arn = arn:aws:iam::1:role/r\nrole_session_name = me\nweb_identity_token_file = /tok\nsts_regional_endpoints = regional\n\n[sso]\nsso_session = corp\n\n[half]\naws_access_key_id = K\n",
        )
        .unwrap();
        let identity = |name: &str| {
            let loaded = s3::SharedConfig::new()
                .with_config_file(dir.path().join("none").display().to_string())
                .with_credentials_file(file.display().to_string())
                .with_profile(name)
                .load(&s3::credential_context())
                .now_or_never()
                .unwrap()
                .unwrap();
            s3::profile_identity(&loaded)
        };
        assert_eq!(
            keys_of(&identity("keys").unwrap()),
            ("K".into(), "S".into(), None)
        );
        let web = format!("{:?}", identity("web").unwrap());
        for part in [
            "AssumeRoleWithWebIdentityCredentialProvider",
            "arn:aws:iam::1:role/r",
            "token_source: \"file\"",
            "eu-west-1",
            "\"me\"",
            "use_regional_sts_endpoint: Some(true)",
        ] {
            assert!(web.contains(part), "{part}: {web}");
        }
        assert!(identity("sso").is_none());
        assert!(identity("half").is_none());
    }

    #[test]
    fn aws_profile_config_field_parsed_from_destination_config() {
        use crate::config::DestinationConfig;
        let yaml = r#"
type: s3
bucket: my-bucket
aws_profile: staging
"#;
        let config: DestinationConfig = serde_yaml_ng::from_str(yaml).unwrap();
        assert_eq!(config.aws_profile.as_deref(), Some("staging"));
    }

    #[test]
    fn session_token_env_field_parsed_from_destination_config() {
        use crate::config::DestinationConfig;
        let yaml = r#"
type: s3
bucket: my-bucket
access_key_env: AWS_ACCESS_KEY_ID
secret_key_env: AWS_SECRET_ACCESS_KEY
session_token_env: AWS_SESSION_TOKEN
"#;
        let config: DestinationConfig = serde_yaml_ng::from_str(yaml).unwrap();
        assert_eq!(
            config.session_token_env.as_deref(),
            Some("AWS_SESSION_TOKEN")
        );
    }

    #[test]
    fn read_credential_env_missing_var_errors_with_label() {
        let name = "RIVET_TEST_S3_TOKEN_DEFINITELY_UNSET_XYZ";
        crate::host_env::remove(name);
        let err = s3::read_credential_env(name, "session token").unwrap_err();
        let msg = format!("{err:#}");
        assert!(msg.contains(name), "missing env var name in error: {msg}");
        assert!(
            msg.contains("session token"),
            "missing credential label in error: {msg}"
        );
    }

    #[test]
    fn read_credential_env_reads_value_into_zeroizing() {
        let name = "RIVET_TEST_S3_TOKEN_PRESENT_XYZ";
        crate::host_env::set(name, "fake-token-value");
        let zeroizing = s3::read_credential_env(name, "session token").unwrap();
        assert_eq!(zeroizing.expose(), "fake-token-value");
        crate::host_env::remove(name);
    }

    /// The bucket's address in both of its spellings, with the region it is signed for, and none where nobody signs.
    #[test]
    fn the_bucket_is_read_off_a_request_for_any_object() {
        let signed =
            "X-Amz-Credential=AK%2F20270101%2Feu-west-1%2Fs3%2Faws4_request&X-Amz-Expires=60";
        for (url, bucket, region) in [
            (
                format!("https://s3.eu-west-1.amazonaws.com/exports/rivet?{signed}"),
                "https://s3.eu-west-1.amazonaws.com/exports",
                Some("eu-west-1"),
            ),
            (
                format!("https://exports.s3.amazonaws.com/rivet?{signed}"),
                "https://exports.s3.amazonaws.com",
                Some("eu-west-1"),
            ),
            (
                "http://127.0.0.1:9000/exports/rivet".into(),
                "http://127.0.0.1:9000/exports",
                None,
            ),
        ] {
            let read = s3::address_of(&url.parse().unwrap());
            assert_eq!(read, Some((bucket.into(), region.map(str::to_string))));
        }
    }
}
