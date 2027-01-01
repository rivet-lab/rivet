//! Toxiproxy admin client: a toxic goes through a `Front`, which only the cell that holds Toxiproxy alone gets.
//!
//! We avoid pulling in `reqwest` for the admin path because (a) it is already a
//! dependency but its blocking client would spin up a tokio runtime per call
//! and (b) our needs are tiny — create/delete a proxy, add a toxic, remove it.
//! A raw HTTP/1.0 writer + one-shot TcpStream read is plenty.

#![allow(dead_code)]

use std::net::TcpStream;

use crate::common::need::{Held, Sole, StandEntry, Toxiproxy};
use crate::common::stand::{Entry, stand};
use crate::common::unique_name;

/// A Toxiproxy route in front of one stand entry: the only value a toxic is added through.
#[derive(Debug, Clone)]
pub struct Front {
    admin: String,
    proxy: String,
    addr: String,
    url: String,
}

impl Front {
    /// The `host:port` a client reaches the entry at through the proxy.
    pub fn addr(&self) -> &str {
        &self.addr
    }

    /// The entry's DSN through the proxy.
    pub fn url(&self) -> &str {
        &self.url
    }

    /// One admin request on this route: `path` is relative to the route's own `/proxies/<name>`.
    fn admin(&self, method: &str, path: &str, body: Option<&str>) -> (u16, String) {
        let path = format!("/proxies/{}{path}", self.proxy);
        toxi_admin(&self.admin, method, &path, body)
    }

    /// Post one toxic named after `kind`: its name, and the admin API's status and body for the injector to assert on.
    fn post(
        &self,
        kind: &str,
        stream: &str,
        attributes: serde_json::Value,
    ) -> (String, u16, String) {
        let name = unique_name(&format!("rivet_{kind}"));
        let payload = serde_json::json!({
            "name": name,
            "type": kind,
            "stream": stream,
            "toxicity": 1.0,
            "attributes": attributes,
        });
        let (code, body) = self.admin("POST", "/toxics", Some(&payload.to_string()));
        (name, code, body)
    }
}

/// Execute a one-shot HTTP/1.0 request against the Toxiproxy admin API and
/// return the (status_code, body) pair.  Panics on IO errors — this is a
/// test harness, not production code.
fn toxi_admin(admin: &str, method: &str, path: &str, body: Option<&str>) -> (u16, String) {
    use std::io::{Read, Write};
    let mut s = TcpStream::connect(admin).expect("connect toxiproxy api");
    let body_bytes = body.unwrap_or("").as_bytes();
    let mut req = format!(
        "{method} {path} HTTP/1.0\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body_bytes.len()
    )
    .into_bytes();
    req.extend_from_slice(body_bytes);
    s.write_all(&req).expect("write toxi request");
    let mut raw = String::new();
    let _ = s.read_to_string(&mut raw);
    // Parse status line + body split at the first blank line.
    let status: u16 = raw
        .split_whitespace()
        .nth(1)
        .and_then(|c| c.parse().ok())
        .unwrap_or(0);
    let body = raw
        .split_once("\r\n\r\n")
        .map(|(_, rest)| rest)
        .unwrap_or("")
        .to_string();
    (status, body)
}

/// The JSON answer of a GET on the admin API.
fn toxi_json(admin: &str, path: &str) -> serde_json::Value {
    let (code, body) = toxi_admin(admin, "GET", path, None);
    assert!(code == 200, "GET {path}: status {code}, body:\n{body}");
    serde_json::from_str(&body).unwrap_or_else(|e| panic!("GET {path}: {e} in:\n{body}"))
}

/// The proxy of `proxies` (the `/proxies` answer) that listens on `port`, as (name, upstream).
fn listening_on(proxies: &serde_json::Value, port: u16) -> Option<(String, String)> {
    let suffix = format!(":{port}");
    proxies.as_object()?.iter().find_map(|(name, proxy)| {
        proxy["listen"].as_str()?.ends_with(&suffix).then(|| {
            let upstream = proxy["upstream"].as_str().unwrap_or_default();
            (name.clone(), upstream.to_string())
        })
    })
}

/// The route of `toxi` in front of `behind`, created when nothing listens on its port yet (Toxiproxy starts empty), enabled and free of toxics.
pub fn ensure_toxi_front(toxi: &Sole<Toxiproxy>, behind: &Held<impl StandEntry>) -> Front {
    front_of(toxi, behind.entry())
}

/// [`ensure_toxi_front`] of a body that takes its engine as a value: the route in front of the primary source of `kind`.
pub fn ensure_toxi_front_of(toxi: &Sole<Toxiproxy>, kind: rivet::config::SourceType) -> Front {
    front_of(
        toxi,
        stand()
            .primary_source(kind)
            .unwrap_or_else(|e| panic!("{e}")),
    )
}

/// The route of `toxi` in front of the entry `behind`.
fn front_of(toxi: &Sole<Toxiproxy>, behind: &Entry) -> Front {
    let service = behind.service.as_str();
    let (_, listen) = toxi
        .entry()
        .fronts
        .iter()
        .find(|(fronted, _)| fronted == service)
        .unwrap_or_else(|| panic!("{service}: the toxiproxy entry's `fronts` does not name it"));
    let port = listen.container_port;
    let inner = behind.primary.as_ref().map(|p| p.container_port);
    let upstream = format!("{service}:{}", inner.expect("a fronted entry has a port"));
    let admin = toxi.addr();
    let proxy = match listening_on(&toxi_json(&admin, "/proxies"), port) {
        Some((name, to)) => {
            assert_eq!(
                to, upstream,
                "toxiproxy `{name}` on :{port} forwards elsewhere"
            );
            name
        }
        None => {
            let payload = serde_json::json!({
                "name": service,
                "listen": format!("0.0.0.0:{port}"),
                "upstream": upstream,
                "enabled": true,
            });
            let (code, body) = toxi_admin(&admin, "POST", "/proxies", Some(&payload.to_string()));
            assert!(
                code == 201,
                "create `{service}`: status {code}, body:\n{body}"
            );
            service.to_string()
        }
    };
    let front = Front {
        admin,
        proxy,
        addr: format!("{}:{}", listen.host_ip, listen.host_port),
        url: behind
            .url_at(&listen.host_ip, listen.host_port)
            .unwrap_or_else(|| panic!("{service}: the stand entry carries no dsn")),
    };
    toxi_reset_toxics(&front);
    toxi_enable(&front);
    front
}

/// The state ledger's URL through `front`, or `RIVET_TEST_STATE_TOXI_URL` when the release gate points
/// the ledger at its own per-run database.
pub fn postgres_state_toxi_url(front: &Front) -> String {
    std::env::var("RIVET_TEST_STATE_TOXI_URL").unwrap_or_else(|_| front.url().to_string())
}

/// Database `db` of the standalone Mongo through `front`; server selection gives up after 5 s, above the outage the recovery cell heals.
pub fn mongo_toxi_url(front: &Front, db: &str) -> String {
    crate::common::drove(rivet::config::SourceType::Mongo);
    format!(
        "mongodb://{}/{db}?directConnection=true&serverSelectionTimeoutMS=5000",
        front.addr()
    )
}

/// Remove every toxic from `front`; the route stays.
pub fn toxi_reset_toxics(front: &Front) {
    let toxics = toxi_json(&front.admin, &format!("/proxies/{}/toxics", front.proxy));
    for toxic in toxics.as_array().into_iter().flatten() {
        if let Some(name) = toxic["name"].as_str() {
            toxi_remove_toxic(front, name);
        }
    }
}

/// Delay every downstream byte by `latency_ms` milliseconds; returns the toxic's name.
pub fn toxi_add_latency(front: &Front, latency_ms: u64) -> String {
    let attributes = serde_json::json!({"latency": latency_ms, "jitter": 0});
    let (toxic, code, body) = front.post("latency", "downstream", attributes);
    assert!(code == 200, "add {toxic}: status {code}, body:\n{body}");
    toxic
}

/// Cap the route's throughput at `rate_kbps` KB/s, one shared link for every connection; `downstream` caps server to client.
pub fn toxi_add_bandwidth(front: &Front, rate_kbps: u64, stream: &str) -> String {
    let (toxic, code, body) =
        front.post("bandwidth", stream, serde_json::json!({"rate": rate_kbps}));
    assert!(code == 200, "add {toxic}: status {code}, body:\n{body}");
    toxic
}

/// Cut each connection after `bytes` of `stream` data: the budget is per connection, and the cut point does not depend on timing.
pub fn toxi_add_limit_data(front: &Front, bytes: u64, stream: &str) -> String {
    let (toxic, code, body) = front.post("limit_data", stream, serde_json::json!({"bytes": bytes}));
    assert!(code == 200, "add {toxic}: status {code}, body:\n{body}");
    toxic
}

/// Reset every connection through `front` (TCP RST) on its next `stream` data, until the toxic is removed.
pub fn toxi_add_reset_peer(front: &Front, stream: &str) -> String {
    let (toxic, code, body) = front.post("reset_peer", stream, serde_json::json!({"timeout": 0}));
    assert!(code == 200, "add {toxic}: status {code}, body:\n{body}");
    toxic
}

/// Remove one toxic by the name its `toxi_add_*` returned.
pub fn toxi_remove_toxic(front: &Front, toxic: &str) {
    let (code, body) = front.admin("DELETE", &format!("/toxics/{toxic}"), None);
    assert!(
        code == 204,
        "remove toxic {toxic} from {}: status {code}, body:\n{body}",
        front.proxy
    );
}

/// Once the paused run raises `marker`, reset every connection through `front` until `lifted()` holds, then remove the toxic; false when the run never paused.
pub fn reset_peer_until(
    front: &Front,
    marker: &std::path::Path,
    mut lifted: impl FnMut() -> bool,
) -> bool {
    let limit = std::time::Duration::from_secs(90);
    let nap = std::time::Duration::from_millis(25);
    let t0 = std::time::Instant::now();
    while !marker.exists() {
        if t0.elapsed() > limit {
            return false;
        }
        std::thread::sleep(nap);
    }
    let toxic = toxi_add_reset_peer(front, "downstream");
    let t1 = std::time::Instant::now();
    while !lifted() && t1.elapsed() < limit {
        std::thread::sleep(nap);
    }
    toxi_remove_toxic(front, &toxic);
    true
}

/// Disable the proxy — every open connection is closed and new ones refused
/// until re-enabled.  Simulates a hard "database went away" event.
pub fn toxi_disable(front: &Front) {
    let (code, body) = front.admin("POST", "", Some(r#"{"enabled":false}"#));
    assert!(
        code == 200,
        "disable {}: status {code}, body:\n{body}",
        front.proxy
    );
}

/// Re-enable a disabled proxy.
pub fn toxi_enable(front: &Front) {
    let (code, body) = front.admin("POST", "", Some(r#"{"enabled":true}"#));
    assert!(
        code == 200,
        "enable {}: status {code}, body:\n{body}",
        front.proxy
    );
}

/// Run `rig` with every connection cut after `cut_after_bytes` of server data, and lift the cut once retry number `retry` starts.
pub fn run_cut_until_retry(
    rig: &crate::common::Rig,
    args: &[&str],
    front: &Front,
    cut_after_bytes: u64,
    retry: u32,
) -> std::process::Output {
    use std::time::{Duration, Instant};

    toxi_add_limit_data(front, cut_after_bytes, "downstream");
    let mut run = rig.spawn_args_env(args, &[]);
    let deadline = Instant::now() + Duration::from_secs(120);
    while Instant::now() < deadline
        && !run.stderr_so_far().contains(&format!("retry {retry}/"))
        && run.try_wait().expect("poll the run").is_none()
    {
        std::thread::sleep(Duration::from_millis(25));
    }
    toxi_reset_toxics(front);
    run.wait_with_output().expect("reap the run")
}

/// Run `rig` with a byte-budget cut armed on `front`, lift the cut once the second retry starts, and grade exactly-once delivery.
pub fn assert_midrow_cut_retried_and_delivered_exactly_once(
    rig: &crate::common::Rig,
    export: &str,
    front: &Front,
    cut_after_bytes: u64,
    rows: i64,
    pad_bytes: usize,
    out_container: &str,
) {
    let out_run = run_cut_until_retry(rig, &["--export", export], front, cut_after_bytes, 2);

    let stderr = String::from_utf8_lossy(&out_run.stderr);
    assert!(
        out_run.status.success(),
        "a connection cut mid-row must be retried and the run must exit 0; stderr:\n{stderr}"
    );
    let recorded = crate::common::recorded_run_outcome(&rig.config_path(), export)
        .expect("the run's export_metrics row");
    assert!(
        recorded.retries >= 2,
        "export_metrics.retries must record the cut and the refused second read; got {}; stderr:\n{stderr}",
        recorded.retries
    );
    crate::common::duckdb_declared_assert_complete(
        out_container,
        "id",
        rows,
        "a retry across a connection cut in the middle of a row",
    );
    assert_eq!(
        crate::common::duckdb_declared_distinct_set(out_container, "id"),
        (1..=rows).map(|i| i.to_string()).collect(),
        "the delivered id set must equal the source id set"
    );
    let intact = crate::common::duckdb_run_sql_json(&format!(
        "SELECT count(*) FROM read_parquet('{out_container}/**/*.parquet') \
         WHERE length(pad) = {pad_bytes}"
    ));
    assert_eq!(
        intact["rows"][0][0].as_str(),
        Some(rows.to_string().as_str()),
        "every delivered pad must be whole"
    );
}
