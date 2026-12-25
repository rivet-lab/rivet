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

use super::cloud::{CloudBackend, CloudDestination};
use super::transport::{credential_context, through_rivet_http};
use crate::config::{DestinationConfig, DestinationCredential};
use crate::error::Result;

/// S3 object-store destination.
pub(crate) type S3Destination = CloudDestination<S3Backend>;

/// Zero-sized backend marker carrying S3's operator construction.
pub(crate) struct S3Backend;

/// Read a credential from an env var into a [`crate::secret::Secret`].
fn read_credential_env(env_name: &str, label: &str) -> Result<crate::secret::Secret> {
    let value = crate::host_env::operator_var(env_name).map_err(|_| {
        crate::error::coded(
            crate::error::codes::CONFIG_SECRET_UNSET,
            format!("env var '{}' not set for S3 {}", env_name, label),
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

impl CloudBackend for S3Backend {
    const LIST_MD5_IS_TRUSTWORTHY: bool = false;
    const SCHEME: &'static str = "s3";

    /// OpenDAL reports S3's `NoSuchBucket` 404 as `ConfigInvalid`.
    const ABSENT_CONTAINER: &'static [opendal::ErrorKind] = &[
        opendal::ErrorKind::NotFound,
        opendal::ErrorKind::ConfigInvalid,
    ];

    fn build_operator(config: &DestinationConfig) -> Result<Operator> {
        let bucket = config.bucket.as_deref().ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::CONFIG_DESTINATION_SETTING_MISSING,
                "S3 destination requires 'bucket'",
            )
        })?;

        let mut builder = S3::default().bucket(bucket);

        if let Some(region) = &config.region {
            builder = builder.region(region);
        }
        if let Some(endpoint) = &config.endpoint {
            builder = builder.endpoint(endpoint);
        }

        match DestinationCredential::choose(config, "destination")? {
            DestinationCredential::S3Profile(profile) => {
                log::info!(target: "rivet::destination::s3", "S3: using AWS profile '{}'", profile);
                builder = builder.credential_provider(named_profile_identity(&profile)?);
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
                builder = builder.credential_provider(static_identity(
                    &expose(&key).unwrap_or_default(),
                    &expose(&secret).unwrap_or_default(),
                    expose(&token).as_deref(),
                ));
            }
            DestinationCredential::Anonymous => {
                builder = builder.skip_signature();
            }
            DestinationCredential::Ambient
            | DestinationCredential::GcsKeyFile(_)
            | DestinationCredential::AzureKey { .. }
            | DestinationCredential::AzureSas { .. } => {}
        }

        through_rivet_http(
            Operator::new(builder).or_code(&crate::error::codes::DEST_REQUEST_FAILED)?,
            None,
        )
    }
}

#[cfg(test)]
mod tests {
    use futures_util::FutureExt as _;

    /// The access key, secret key and session token `identity` answers with, asked without a runtime.
    fn keys_of(
        identity: &std::sync::Arc<dyn super::ProvideCredentialDyn<Credential = super::Credential>>,
    ) -> (String, String, Option<String>) {
        let ctx = super::credential_context();
        let got = identity.provide_credential_dyn(&ctx).now_or_never();
        let key = got.unwrap().unwrap().unwrap();
        (key.access_key_id, key.secret_access_key, key.session_token)
    }

    /// The env-key identity carries exactly the access key, the secret key and the session token it was given.
    #[test]
    fn the_static_identity_carries_all_three_parts() {
        let with_token = super::static_identity("k", "s", Some("t"));
        assert_eq!(
            keys_of(&with_token),
            ("k".into(), "s".into(), Some("t".into()))
        );
        let without = super::static_identity("k", "s", None);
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
            let loaded = super::SharedConfig::new()
                .with_config_file(dir.path().join("none").display().to_string())
                .with_credentials_file(file.display().to_string())
                .with_profile(name)
                .load(&super::credential_context())
                .now_or_never()
                .unwrap()
                .unwrap();
            super::profile_identity(&loaded)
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
        let err = super::read_credential_env(name, "session token").unwrap_err();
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
        let zeroizing = super::read_credential_env(name, "session token").unwrap();
        assert_eq!(zeroizing.expose(), "fake-token-value");
        crate::host_env::remove(name);
    }
}
