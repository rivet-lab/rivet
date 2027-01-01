use crate::config::tests::*;

fn config_beside(dir: &std::path::Path, credentials_file: &str) -> String {
    let path = dir.join("rivet.yaml");
    std::fs::write(
        &path,
        format!(
            "source:\n  type: postgres\n  url: \"postgresql://localhost/test\"\nexports:\n  - name: t\n    query: \"SELECT 1\"\n    format: parquet\n    destination:\n      type: gcs\n      bucket: b\n      credentials_file: {credentials_file}\n"
        ),
    )
    .unwrap();
    path.display().to_string()
}

/// A relative `credentials_file` is read beside the config, whatever directory rivet starts from.
#[test]
fn a_relative_credentials_file_is_read_beside_the_config() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("k.json"),
        br#"{"client_email":"a@b.c","private_key":"k"}"#,
    )
    .unwrap();
    let cfg = Config::load(&config_beside(dir.path(), "./k.json")).unwrap();
    let got = cfg.exports[0].destination.credentials_file.clone().unwrap();
    assert!(
        std::path::Path::new(&got).is_absolute() && got.ends_with("k.json"),
        "{got}"
    );
}

/// A named `credentials_file` that is no key stops the load by code, naming the field and the path.
#[test]
fn a_named_credentials_file_that_is_no_key_stops_the_load() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("empty.json"), b"").unwrap();
    std::fs::write(dir.path().join("broken.json"), b"{\"type\":").unwrap();
    std::fs::create_dir(dir.path().join("keydir")).unwrap();
    for name in ["empty.json", "broken.json", "keydir", "empty.json/k.json"] {
        let err = Config::load(&config_beside(dir.path(), &format!("./{name}"))).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_DEST_CREDENTIALS_INVALID", 1);
        let shown = format!("{err:#}");
        assert!(
            shown.contains("credentials_file") && shown.contains(name),
            "{name}: {shown}"
        );
    }
}

/// A key that only the working directory holds is refused with both places named, never read from there.
#[test]
fn a_key_only_the_working_directory_holds_is_refused_naming_both_places() {
    let conf = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    std::fs::write(
        cwd.path().join("k.json"),
        br#"{"client_email":"a@b.c","private_key":"k"}"#,
    )
    .unwrap();
    let path = config_beside(conf.path(), "./k.json");
    let mut cfg = Config::from_yaml(&std::fs::read_to_string(&path).unwrap()).unwrap();
    let err = cfg
        .anchor_files(&path, Some(cwd.path().to_path_buf()))
        .unwrap_err();
    crate::error::assert_coded(&err, "RIVET_CONFIG_SECRET_UNSET", 1);
    let shown = format!("{err:#}");
    assert!(
        shown.contains(&conf.path().join("k.json").display().to_string())
            && shown.contains(&cwd.path().join("k.json").display().to_string()),
        "{shown}"
    );
}

/// An absolute `credentials_file` is read where it is written, and a usable key passes unchanged.
#[test]
fn an_absolute_credentials_file_is_kept_as_written() {
    let dir = tempfile::tempdir().unwrap();
    let key = dir.path().join("k.json");
    std::fs::write(&key, br#"{"client_email":"a@b.c","private_key":"k"}"#).unwrap();
    let cfg = Config::load(&config_beside(dir.path(), &key.display().to_string())).unwrap();
    assert_eq!(
        cfg.exports[0].destination.credentials_file.as_deref(),
        key.to_str()
    );
}

/// Each accepted kind of Google key is recognised by its fields and handed on with its `type`, and a login file is refused.
#[test]
fn a_google_key_is_recognised_by_its_fields_and_carries_its_type() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("k.json");
    let kind_of = |json: &str| {
        std::fs::write(&path, json).unwrap();
        let key =
            crate::config::credential_file::google_key("credentials_file", path.to_str().unwrap());
        key.map(|bytes| {
            serde_json::from_slice::<serde_json::Value>(&bytes).unwrap()["type"].clone()
        })
        .ok()
    };
    let user = r#""client_id":"i","client_secret":"s","refresh_token":"r""#;
    let impersonated = format!(
        r#"{{"service_account_impersonation_url":"https://u","source_credentials":{{{user}}},"delegates":[]}}"#
    );
    let external = |source: &str| {
        format!(
            r#"{{"audience":"a","subject_token_type":"t","token_url":"https://u","credential_source":{source}}}"#
        )
    };
    let service = r#"{"client_email":"a@b.c","private_key":"k"}"#;
    assert_eq!(kind_of(service).unwrap(), "service_account");
    assert_eq!(
        kind_of(&impersonated).unwrap(),
        "impersonated_service_account"
    );
    for source in [r#"{"file":"/f"}"#, r#"{"url":"http://u"}"#] {
        assert_eq!(kind_of(&external(source)).unwrap(), "external_account");
    }
    assert_eq!(kind_of(&external(r#"{"environment_id":"aws1"}"#)), None);
    assert_eq!(kind_of(r#"{"client_email":"a@b.c"}"#), None);
    assert_eq!(
        kind_of(&format!(r#"{{"type":"authorized_user",{user}}}"#)),
        None
    );
}
