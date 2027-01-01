//! The BigQuery loader built the way the target choice builds it, graded against a loopback API stand.

#[cfg(test)]
use crate::load::*;
use anyhow::Result;
use rivet_load_bigquery::facade::bigquery::*;
use rivet_load_bigquery::facade::bq_rest::stand::{Stand, StandApi as _, json};

/// A re-baseline buffers one tombstone per live base row its buffer does not hold, over the source columns only, and reports the rows the buffer gained.
#[test]
fn a_rebaseline_buffers_a_tombstone_for_each_base_row_the_buffer_does_not_hold() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let inserted = std::sync::Arc::new(AtomicBool::new(false));
    let seen_insert = inserted.clone();
    let stand = Stand::start(move |seen, _| {
        let table = seen
            .path
            .strip_prefix("/bigquery/v2/projects/p/datasets/d/tables/");
        match (seen.method.as_str(), table) {
            ("GET", Some(name)) if name.ends_with("/rowAccessPolicies") => return json(200, "{}"),
            ("GET", Some("t__changes")) => {
                let rows = if seen_insert.load(Ordering::SeqCst) {
                    7
                } else {
                    5
                };
                return json(200, &format!(r#"{{"type":"TABLE","numRows":"{rows}"}}"#));
            }
            ("GET", Some(_)) => return json(404, r#"{"error":{"message":"Not found"}}"#),
            ("PATCH", Some(_)) => return json(200, "{}"),
            _ => {}
        }
        let id = seen.body["jobReference"]["jobId"]
            .as_str()
            .unwrap_or("none")
            .to_string();
        let sql = seen.body["configuration"]["query"]["query"]
            .as_str()
            .unwrap_or("");
        if sql.starts_with("INSERT INTO `p.d.t__changes`") {
            seen_insert.store(true, Ordering::SeqCst);
        }
        json(
            200,
            &format!(
                r#"{{"jobReference":{{"projectId":"p","jobId":"{id}"}},"status":{{"state":"DONE"}}}}"#
            ),
        )
    });
    let mut specs = crate::load_tests::spec_ok();
    let mut meta = specs[0].clone();
    meta.column_name = "__pos".into();
    specs.push(meta);
    let flagged = on(&stand)
        .flag_absent_from_buffer("t", &specs, &["id".to_string()])
        .unwrap();
    assert_eq!(flagged, 2, "the rows the buffer gained");
    let insert = statements(&stand)
        .into_iter()
        .find(|s| s.starts_with("INSERT INTO"))
        .expect("the tombstones are inserted");
    assert_eq!(
        insert,
        crate::load::cdc::absent_as_deleted_sql(
            &crate::bigquery::BigQuery,
            "p.d.t",
            "p.d.t__changes",
            &["id"],
            &["id"],
        )
    );
    assert!(inserted.load(std::sync::atomic::Ordering::SeqCst));
}

/// Only a table changed after the last load, and not one whose partitions expire, is searched, so a healthy load is billed nothing for the question.
#[test]
fn only_a_table_changed_since_the_last_load_is_searched() {
    use crate::types::target::{BqType, TargetType};
    let stand = Stand::start(|seen, _| match seen.path.contains("/datasets/d/tables/") {
        true if seen.path.ends_with("/expiring") => json(
            200,
            r#"{"type":"TABLE","lastModifiedTime":"1704067200000","timePartitioning":{"type":"DAY","expirationMs":"86400000"}}"#,
        ),
        true => json(
            200,
            r#"{"type":"TABLE","lastModifiedTime":"1704067200000"}"#,
        ),
        false if seen.path.contains("/queries/") => {
            json(200, r#"{"jobComplete":true,"rows":[{"f":[{"v":"0"}]}]}"#)
        }
        false => {
            let id = seen.body["jobReference"]["jobId"]
                .as_str()
                .unwrap_or("none");
            json(
                200,
                &format!(
                    r#"{{"jobReference":{{"projectId":"p","jobId":"{id}"}},"status":{{"state":"DONE"}}}}"#
                ),
            )
        }
    });
    let row = last_row::LastRow {
        column: "c".into(),
        value: "a\"b".into(),
    };
    let ty = TargetType::BigQuery(BqType::String);
    let rows_of = |table: &str, at: &str| on(&stand).rows_at(table, &row, &ty, at).unwrap();
    let rows = |at: &str| rows_of("t", at);
    assert_eq!(rows_of("expiring", "2023-12-31T23:59:59+00:00"), None);
    assert_eq!(rows("2024-01-01T00:00:00+00:00"), None, "loaded last");
    assert_eq!(rows("2024-01-01T05:00:01+05:00"), None, "loaded last");
    assert_eq!(statements(&stand), Vec::<String>::new(), "no query job");
    assert_eq!(rows("2023-12-31T23:59:59+00:00"), Some(0), "changed since");
    let asked = statements(&stand);
    assert_eq!(asked.len(), 1, "{asked:?}");
    assert!(
        asked[0].contains(r#"`c` = SAFE_CAST("a\"b" AS STRING)"#),
        "{asked:?}"
    );
}

static IDENTITY_ENV: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// A stand that mints `tok-<who>` at `/<who>/token` and answers any other path as a failing BigQuery.
fn minting_stand() -> Stand {
    Stand::start(|seen, _| match seen.path.strip_suffix("/token") {
        Some(who) => json(
            200,
            &format!(
                r#"{{"access_token":"tok-{}","expires_in":3600,"token_type":"Bearer"}}"#,
                who.trim_start_matches('/')
            ),
        ),
        None => json(400, r#"{"error":{"message":"stand"}}"#),
    })
}

/// A service-account key file for `who` in `dir`, minting at `stand`.
fn key_file(dir: &tempfile::TempDir, stand: &Stand, who: &str) -> String {
    let path = dir.path().join(format!("{who}.json"));
    let key = serde_json::json!({
        "type": "service_account",
        "project_id": "p",
        "private_key_id": "1",
        "private_key": crate::gcp_auth::TEST_RSA_PKCS8_PEM,
        "client_email": format!("{who}@x.iam.gserviceaccount.com"),
        "client_id": "1",
        "token_uri": format!("{}/{who}/token", stand.endpoint()),
    });
    std::fs::write(&path, key.to_string()).unwrap();
    path.to_string_lossy().into_owned()
}

/// The `Authorization` of every BigQuery API request the stand saw, token requests left out.
fn api_authorizations(stand: &Stand) -> Vec<String> {
    stand
        .seen()
        .into_iter()
        .filter(|r| !r.path.ends_with("/token"))
        .map(|r| r.authorization)
        .collect()
}

/// `row_count` through [`crate::targets::build_loader`] for a GCS destination holding `credentials_file`, with the ambient ADC key and `static_token` in the environment.
fn row_count_as(
    stand: &Stand,
    credentials_file: Option<String>,
    ambient: &str,
    static_token: &str,
) -> Result<u64> {
    let _env = IDENTITY_ENV.lock().unwrap_or_else(|p| p.into_inner());
    let set = [
        ("RIVET_BQ_API_ENDPOINT", stand.endpoint()),
        ("GOOGLE_APPLICATION_CREDENTIALS", ambient),
        ("RIVET_BQ_ACCESS_TOKEN", static_token),
    ];
    for (k, v) in set {
        crate::host_env::set(k, v);
    }
    let mut plan = crate::load_tests::test_plan(crate::load::plan::LoadMode::Full, "gs://b/p/");
    plan.destination = crate::config::DestinationConfig {
        destination_type: crate::config::DestinationType::Gcs,
        bucket: Some("b".into()),
        credentials_file,
        ..Default::default()
    };
    let loader = crate::targets::build_loader(&plan, "run", &Default::default());
    let counted = loader.row_count("orders");
    for (k, _) in set {
        crate::host_env::remove(k);
    }
    counted
}

/// A GCS destination's named key signs the BigQuery load, never the ambient ADC identity.
#[test]
fn a_bigquery_load_signs_with_the_destinations_named_key() {
    let stand = minting_stand();
    let dir = tempfile::tempdir().unwrap();
    let (named, ambient) = (
        key_file(&dir, &stand, "named"),
        key_file(&dir, &stand, "ambient"),
    );
    let _ = row_count_as(&stand, Some(named), &ambient, "");
    let seen = api_authorizations(&stand);
    assert_eq!(
        seen.iter().collect::<std::collections::BTreeSet<_>>(),
        ["Bearer tok-named".to_string()].iter().collect(),
        "every BigQuery request carries the named key's token"
    );
}

/// A destination's named key beside a static `RIVET_BQ_ACCESS_TOKEN` is two named identities.
#[test]
fn a_named_key_beside_a_static_bigquery_token_is_refused_by_code() {
    let stand = minting_stand();
    let dir = tempfile::tempdir().unwrap();
    let (named, ambient) = (
        key_file(&dir, &stand, "named"),
        key_file(&dir, &stand, "ambient"),
    );
    let err = row_count_as(&stand, Some(named), &ambient, "tok-static")
        .expect_err("two named identities are refused");
    crate::error::assert_coded(&err, "RIVET_CONFIG_DESTINATION_AUTH_INVALID", 1);
    assert_eq!(
        api_authorizations(&stand),
        Vec::<String>::new(),
        "the refused load sends no BigQuery request"
    );
}

/// With no named key the load signs with the ambient ADC identity, and a static token as given.
#[test]
fn a_destination_with_no_named_key_loads_as_the_ambient_identity_or_the_static_token() {
    let stand = minting_stand();
    let dir = tempfile::tempdir().unwrap();
    let ambient = key_file(&dir, &stand, "ambient");
    let _ = row_count_as(&stand, None, &ambient, "");
    assert_eq!(
        api_authorizations(&stand)
            .into_iter()
            .collect::<std::collections::BTreeSet<_>>(),
        ["Bearer tok-ambient".to_string()].into(),
    );
    let stand = minting_stand();
    let _ = row_count_as(&stand, None, &ambient, "tok-static");
    assert_eq!(
        api_authorizations(&stand)
            .into_iter()
            .collect::<std::collections::BTreeSet<_>>(),
        ["Bearer tok-static".to_string()].into(),
    );
}

/// A named key BigQuery cannot mint a token from is refused by code, never replaced by the ambient identity.
#[test]
fn a_named_key_bigquery_cannot_mint_is_refused_not_replaced() {
    let stand = minting_stand();
    let dir = tempfile::tempdir().unwrap();
    let ambient = key_file(&dir, &stand, "ambient");
    let path = dir.path().join("impersonated.json");
    std::fs::write(
        &path,
        r#"{"type":"impersonated_service_account","delegates":[],"service_account_impersonation_url":"https://iamcredentials.googleapis.com/x:generateAccessToken","source_credentials":{"type":"authorized_user","client_id":"c","client_secret":"s","refresh_token":"r"}}"#,
    )
    .unwrap();
    let err = row_count_as(
        &stand,
        Some(path.to_string_lossy().into_owned()),
        &ambient,
        "",
    )
    .expect_err("a key rivet cannot mint is refused");
    crate::error::assert_coded(&err, "RIVET_DEST_CREDENTIALS_INVALID", 1);
    assert!(
        format!("{err:#}").contains("only a service_account key is signed in process"),
        "{err:#}"
    );
    assert_eq!(api_authorizations(&stand), Vec::<String>::new());
}

/// A stand whose token endpoint answers `token_status(nth)` to the nth request for a token (a token on 200, and from the 50th ask on) and any other path as a failing BigQuery.
fn token_status_stand(token_status: impl Fn(usize) -> u16 + Send + 'static) -> Stand {
    Stand::start(move |seen, nth| match seen.path.strip_suffix("/token") {
        Some(who) => match if nth >= 50 { 200 } else { token_status(nth) } {
            200 => json(
                200,
                &format!(
                    r#"{{"access_token":"tok-{}","expires_in":3600,"token_type":"Bearer"}}"#,
                    who.trim_start_matches('/')
                ),
            ),
            status => json(status, r#"{"error":"invalid_grant"}"#),
        },
        None => json(400, r#"{"error":{"message":"stand"}}"#),
    })
}

/// `row_count_as` the destination's named key `who`, against `stand`.
fn row_count_as_named_key(stand: &Stand, who: &str) -> Result<u64> {
    let dir = tempfile::tempdir().unwrap();
    let (named, ambient) = (key_file(&dir, stand, who), key_file(&dir, stand, "ambient"));
    row_count_as(stand, Some(named), &ambient, "")
}

/// A 5xx from the token endpoint is ridden out: the load signs with the token the next answer mints.
#[test]
fn a_bigquery_load_rides_out_a_5xx_from_the_token_endpoint() {
    let stand = token_status_stand(|nth| if nth == 0 { 500 } else { 200 });
    let _ = row_count_as_named_key(&stand, "rides-out-5xx");
    assert_eq!(
        api_authorizations(&stand)
            .into_iter()
            .collect::<std::collections::BTreeSet<_>>(),
        ["Bearer tok-rides-out-5xx".to_string()].into(),
    );
}

/// A token endpoint that keeps answering 5xx ends the load unavailable (exit 2), never as bad credentials, before any BigQuery request.
#[test]
fn a_bigquery_load_stops_unavailable_when_the_token_endpoint_keeps_failing() {
    let stand = token_status_stand(|_| 503);
    let err = row_count_as_named_key(&stand, "keeps-failing")
        .expect_err("the token endpoint never recovers");
    crate::error::assert_coded(&err, "RIVET_DEST_TOKEN_ENDPOINT_UNAVAILABLE", 2);
    assert!(format!("{err:#}").contains("503"), "{err:#}");
    assert_eq!(api_authorizations(&stand), Vec::<String>::new());
}

/// A token endpoint that refuses the grant is still bad credentials (exit 1), asked once.
#[test]
fn a_bigquery_load_whose_grant_is_refused_stays_invalid_credentials() {
    let stand = token_status_stand(|_| 401);
    let err = row_count_as_named_key(&stand, "grant-refused").expect_err("the grant is refused");
    crate::error::assert_coded(&err, "RIVET_DEST_CREDENTIALS_INVALID", 1);
    assert_eq!(stand.asked("/grant-refused/token"), 1);
}

/// A loader of `p.d` whose client is the stand's.
fn on(stand: &Stand) -> BigQueryLoader {
    let loader = BigQueryLoader::new("p", "d");
    assert!(loader.api.set(stand.api()).is_ok());
    loader
}

/// Every statement the stand was sent, in order.
fn statements(stand: &Stand) -> Vec<String> {
    let sql = |r: &rivet_load_bigquery::facade::bq_rest::stand::Seen| {
        r.body["configuration"]["query"]["query"]
            .as_str()
            .map(String::from)
    };
    stand.seen().iter().filter_map(sql).collect()
}
