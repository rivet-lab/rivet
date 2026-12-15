//! The cloud and warehouse names of `dev/stand/registry.yaml`, and the compose registry's container, URL and port lookups.
#![allow(dead_code)]

use std::sync::OnceLock;

const REGISTRY_YAML: &str = include_str!("../../dev/stand/registry.yaml");

/// The parsed registry, compiled into the test binary.
pub fn stand() -> &'static serde_yaml_ng::Value {
    static R: OnceLock<serde_yaml_ng::Value> = OnceLock::new();
    R.get_or_init(|| {
        serde_yaml_ng::from_str(REGISTRY_YAML).expect("dev/stand/registry.yaml parses")
    })
}

fn text(path: &[&str]) -> &'static str {
    path.iter()
        .fold(stand(), |v, k| &v[*k])
        .as_str()
        .unwrap_or_else(|| panic!("dev/stand/registry.yaml has no string at {path:?}"))
}

/// The one object-name grammar every test object name is minted in and the sweeps read owners from.
pub fn stand_object_name() -> &'static str {
    text(&["object_name"])
}

/// The compose registry's entry of a stand service (`postgres`, `mongo-rs`, ...).
fn entry(service: &str) -> &'static super::stand::Entry {
    match super::stand::stand().entry(service) {
        Ok(entry) => entry,
        Err(e) => panic!("{e}"),
    }
}

/// Container name of a stand service, the running one when compose renumbered it.
pub fn stand_container(service: &str) -> &'static str {
    static FOUND: std::sync::Mutex<Vec<(String, &'static str)>> = std::sync::Mutex::new(Vec::new());
    let mut found = FOUND.lock().unwrap_or_else(|e| e.into_inner());
    if let Some((_, name)) = found.iter().find(|(s, _)| s == service) {
        return name;
    }
    let name = running_container(service).unwrap_or_else(|| entry(service).container.as_str());
    found.push((service.to_string(), name));
    name
}

/// The running container that publishes the service's host port: compose numbers a recreated container, so the registry's name is only the default.
fn running_container(service: &str) -> Option<&'static str> {
    let port = stand_host_port(service).rsplit(':').next()?.to_string();
    let out = std::process::Command::new("docker")
        .args([
            "ps",
            "--filter",
            &format!("publish={port}"),
            "--format",
            "{{.Names}}",
        ])
        .output()
        .ok()?;
    let names = String::from_utf8_lossy(&out.stdout);
    let mut lines = names.lines().map(str::trim).filter(|l| !l.is_empty());
    let (one, more) = (lines.next()?, lines.next());
    more.is_none()
        .then(|| &*Box::leak(one.to_string().into_boxed_str()))
}

/// Connection URL of a stand service, from its stand registry `dsn`.
pub fn stand_url(service: &str) -> String {
    match entry(service).url() {
        Some(url) => url,
        None => panic!("{service}: the stand entry carries no dsn"),
    }
}

/// URL that says a gate-started compose profile (`shard`, `tz`) is up.
pub fn gate_profile_url(profile: &str) -> String {
    let found = super::stand::stand()
        .entries()
        .iter()
        .find(|e| e.gate.as_deref() == Some(profile));
    match found.and_then(|e| e.url()) {
        Some(url) => url,
        None => panic!("no stand entry carries gate label `{profile}` with a dsn"),
    }
}

/// `host:port` of a stand service, from its compose primary port.
pub fn stand_host_port(service: &str) -> String {
    let e = entry(service);
    match (&e.primary, e.host_port()) {
        (Some(p), Some(port)) => format!("{}:{port}", p.host_ip),
        _ => panic!("{service}: the compose service publishes no port"),
    }
}

/// The one permanent BigQuery dataset (live tests and the harness).
pub fn stand_bq_e2e() -> &'static str {
    text(&["bigquery", "e2e"])
}

/// The BigQuery project and GCS bucket the environment names (the release gate or RIVET_WAREHOUSE_LIVE fills them), else the variable that is unset.
pub fn warehouse() -> Result<(String, String), &'static str> {
    named_warehouse(|var| std::env::var(var).ok())
}

/// `warehouse` over any lookup: the registry never names a warehouse by itself.
pub fn named_warehouse(
    get: impl Fn(&str) -> Option<String>,
) -> Result<(String, String), &'static str> {
    let named = |var: &'static str| get(var).filter(|v| !v.is_empty()).ok_or(var);
    Ok((
        named("BIGQUERY_TEST_PROJECT")?,
        named("RIVET_TEST_GCS_BUCKET")?,
    ))
}

/// The registry's GCS bucket, the staging area of a cell whose own switch (`RIVET_SF_CONNECTION`) is set.
pub fn staging_bucket() -> String {
    std::env::var("RIVET_TEST_GCS_BUCKET")
        .ok()
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| text(&["gcs", "bucket"]).to_string())
}

/// The BigQuery location every test dataset is created in.
pub fn stand_bq_location() -> &'static str {
    text(&["bigquery", "location"])
}

/// The age past which a cloud test object is a leftover, in milliseconds: every dataset a test
/// creates expires its tables at this age, so storage empties itself even where no sweep runs.
pub fn stand_cloud_ttl_ms() -> u64 {
    stand()["cloud_ttl_hours"]
        .as_u64()
        .expect("registry cloud_ttl_hours is a whole number")
        * 3_600_000
}

/// A disposable BigQuery dataset name, dropped by `make sweep-test-cloud` once older than the TTL.
pub fn stand_bq_tmp(name: &str) -> String {
    format!("{}{name}", text(&["bigquery", "tmp_prefix"]))
}

/// The seeded 1M-row fixture database the harness reads.
pub fn stand_bench_db() -> &'static str {
    stand()["databases"]
        .as_sequence()
        .and_then(|s| {
            s.iter()
                .filter_map(|v| v.as_str())
                .find(|d| d.ends_with("_bench"))
        })
        .expect("registry lists a *_bench database")
}
