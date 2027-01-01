//! The `sslmode` of a connection URL, and the gate each configured URL passes before a credential goes to it.

use crate::config::{DestinationConfig, TlsConfig};
use crate::egress::{is_loopback_host, request_host, require_https_or_loopback};
use crate::error::Result;
use crate::secret::Secret;

/// The URL without its `sslmode`, and the [`TlsConfig`] that `sslmode` asks for.
pub fn url_tls(url: &str) -> (String, Option<TlsConfig>) {
    let query = url.split_once('?').map_or("", |(_, q)| q);
    let mut mode = None;
    for pair in query.split('&') {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        if key != "sslmode" {
            continue;
        }
        mode = match value {
            "require" => Some(crate::config::TlsMode::Require),
            "verify-ca" => Some(crate::config::TlsMode::VerifyCa),
            "verify-full" => Some(crate::config::TlsMode::VerifyFull),
            _ => None,
        };
    }
    let tls = mode.map(|mode| TlsConfig {
        mode,
        ..TlsConfig::default()
    });
    (strip_url_query_key(url, "sslmode"), tls)
}

/// Remove a query parameter (case-insensitive key) from a URL, keeping the rest of the query.
pub(crate) fn strip_url_query_key(url: &str, key: &str) -> String {
    let Some((base, query)) = url.split_once('?') else {
        return url.to_string();
    };
    let kept: Vec<&str> = query
        .split('&')
        .filter(|pair| {
            let k = pair.split('=').next().unwrap_or(pair);
            !k.eq_ignore_ascii_case(key)
        })
        .collect();
    if kept.is_empty() {
        base.to_string()
    } else {
        format!("{base}?{}", kept.join("&"))
    }
}

/// The one place a URL held as a `Secret` is read out for the plaintext gate.
fn require_https_secret_url(url: &Secret, sink: &str, carries: &str, remedy: &str) -> Result<()> {
    require_https_or_loopback(url.expose(), sink, carries, remedy)
}

/// Refuse a remote `http://` ClickHouse `load.url`, which carries the loader password and every row, unless `allow_plaintext`.
pub fn require_https_clickhouse_url(url: &Secret, allow_plaintext: bool) -> Result<()> {
    if allow_plaintext {
        return Ok(());
    }
    require_https_secret_url(
        url,
        "ClickHouse load `url`",
        "the loader password and every loaded row",
        "Use an `https://` URL (with `load.ca_file:` for a private CA), or set \
         `load.allow_plaintext: true` if this network path is already trusted.",
    )
}

/// Refuse a cloud destination's `endpoint` on a remote host unless the config allows that host, and a remote `http://` one unless it allows plaintext too.
pub(crate) fn require_allowed_endpoint(
    endpoint: &str,
    dest: &DestinationConfig,
    subject: &str,
) -> Result<()> {
    let loopback = request_host(endpoint).is_some_and(|host| is_loopback_host(&host));
    if loopback || dest.allow_anonymous {
        return Ok(());
    }
    if !dest.allow_remote_endpoint {
        crate::config_bail!(
            crate::error::codes::CONFIG_DESTINATION_ENDPOINT_UNSAFE,
            "{subject}: destination.endpoint '{endpoint}' points at a non-loopback host. \
             A custom endpoint redirects every upload there — committing one is a \
             data-exfiltration / cleartext-credential risk.\n  \
             Hint: if this is your own object store, add `allow_remote_endpoint: true` beside \
             `endpoint:` (an `http://` one also needs `allow_plaintext: true`); otherwise drop \
             `endpoint:` to use the provider default."
        );
    }
    let has_scheme = ["http://", "https://"].iter().any(|scheme| {
        endpoint
            .get(..scheme.len())
            .is_some_and(|start| start.eq_ignore_ascii_case(scheme))
    });
    if !has_scheme || request_host(endpoint).is_none() {
        crate::config_bail!(
            crate::error::codes::CONFIG_DESTINATION_ENDPOINT_UNSAFE,
            "{subject}: destination.endpoint '{endpoint}' is not an `https://host[:port]` address.\n  \
             Hint: write the scheme out, e.g. `endpoint: https://s3.corp.example.com`."
        );
    }
    if dest.allow_plaintext {
        return Ok(());
    }
    require_https_or_loopback(
        endpoint,
        &format!("{subject}: destination.endpoint"),
        "every exported row and the requests signed with the destination's credential",
        "Use an `https://` endpoint (with `destination.ca_file:` for a private CA), or set \
         `destination.allow_plaintext: true` if this network path is already trusted.",
    )
}

/// Refuse a Slack webhook that is `http://` on a remote host: the URL is the posting secret.
pub fn require_https_webhook(url: &Secret) -> Result<()> {
    require_https_secret_url(
        url,
        "Slack notification `webhook_url`",
        "the webhook secret and the run summary",
        "Use the `https://` webhook URL Slack gave you.",
    )
}

/// Refuse a remote `http://` BigQuery API endpoint override, which carries the OAuth bearer token and every query.
pub fn require_https_bigquery_endpoint(url: &str) -> Result<()> {
    require_https_or_loopback(
        url,
        "BigQuery `RIVET_BQ_API_ENDPOINT`",
        "the OAuth bearer token and every query",
        "Unset `RIVET_BQ_API_ENDPOINT`, or point it at an `https://` or loopback endpoint.",
    )
}

#[cfg(test)]
mod url_tls_tests {
    use crate::config::TlsMode;
    use crate::config::url::url_tls;

    fn mode(url: &str) -> Option<TlsMode> {
        url_tls(url).1.map(|t| t.mode)
    }

    #[test]
    fn sslmode_enforced_values_map_to_tls_modes() {
        assert_eq!(
            mode("postgresql://u:p@h:5432/d?sslmode=require"),
            Some(TlsMode::Require)
        );
        assert_eq!(
            mode("postgresql://u:p@h/d?sslmode=verify-ca"),
            Some(TlsMode::VerifyCa)
        );
        assert_eq!(
            mode("mysql://u:p@h/d?sslmode=verify-full"),
            Some(TlsMode::VerifyFull)
        );
    }

    /// `require`, not the `#[default]` VerifyFull, so dropping `mode` from the struct is visible.
    #[test]
    fn url_sslmode_lands_in_the_config_it_builds() {
        let t = url_tls("postgresql://u:p@h/db?sslmode=require")
            .1
            .expect("require maps");
        assert_eq!(t.mode, TlsMode::Require);
        assert!(!t.accept_invalid_certs && t.ca_file.is_none());
    }

    #[test]
    fn sslmode_plaintext_missing_and_unrecognized_values_stay_plaintext() {
        for url in [
            "postgresql://u:p@localhost/d",
            "postgresql://u:p@db/d?sslmode=disable",
            "postgresql://u:p@db/d?sslmode=prefer",
            "postgresql://u:p@db/d?sslmode=allow",
            "postgresql://u:p@db/d?sslmode=REQUIRE",
            "postgresql://u:p@db/d?sslmode=garbage",
            "postgresql://u:p@db/d?sslmode",
            "postgresql://u:p@db/d?sslmode=",
        ] {
            assert_eq!(mode(url), None, "url: {url}");
        }
    }

    #[test]
    fn sslmode_exact_key_among_other_params_and_last_occurrence_wins() {
        assert_eq!(mode("postgresql://u:p@db/d?xsslmode=require"), None);
        assert_eq!(
            mode("postgresql://u:p@db/d?connect_timeout=10&sslmode=require&application_name=x"),
            Some(TlsMode::Require)
        );
        assert_eq!(
            mode("postgresql://u:p@db/d?sslmode=disable&sslmode=require"),
            Some(TlsMode::Require)
        );
        assert_eq!(
            mode("postgresql://u:p@db/d?sslmode=require&sslmode=disable"),
            None
        );
    }

    #[test]
    fn url_tls_strips_sslmode_and_keeps_other_params() {
        assert_eq!(
            url_tls("mysql://u:p@db:3306/d?stmt_cache_size=5&sslmode=require&prefer_socket=false")
                .0,
            "mysql://u:p@db:3306/d?stmt_cache_size=5&prefer_socket=false"
        );
        assert_eq!(
            url_tls("mysql://u:p@db/d?sslmode=require").0,
            "mysql://u:p@db/d"
        );
        assert_eq!(url_tls("mysql://u:p@db/d").0, "mysql://u:p@db/d");
    }
}
