//! The one rule for where a credential may be sent: an `https://` server, or this machine.

use crate::error::Result;
use crate::url_text::host_port_span;

/// Whether every host of a `scheme://[user[:pass]@]host[:port][/db][?…]` URL is loopback.
pub fn host_is_loopback(url: &str) -> bool {
    let host_port = host_port_span(url);
    !host_port.is_empty()
        && host_port.split(',').all(one_host_is_loopback)
        && query_hosts(url).all(query_host_is_local)
}

/// The libpq `host=` / `hostaddr=` query values a driver dials besides the authority.
fn query_hosts(url: &str) -> impl Iterator<Item = &str> {
    let query = url.split_once('?').map_or("", |(_, q)| q);
    let query = query.split('#').next().unwrap_or(query);
    query
        .split('&')
        .filter_map(|pair| pair.split_once('='))
        .filter(|(k, _)| matches!(*k, "host" | "hostaddr"))
        .flat_map(|(_, v)| v.split(','))
}

/// A query host that stays on the box: a unix-socket path, or a loopback name/address.
fn query_host_is_local(v: &str) -> bool {
    v.starts_with('/')
        || v.get(..3).is_some_and(|p| p.eq_ignore_ascii_case("%2f"))
        || v.parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
        || one_host_is_loopback(v)
}

/// Loopback test for a single `host[:port]` (or bracketed `[ipv6][:port]`).
fn one_host_is_loopback(host_port: &str) -> bool {
    let host = if let Some(rest) = host_port.strip_prefix('[') {
        match rest.split_once(']') {
            Some((h, _)) => h,
            None => return false,
        }
    } else {
        host_port.split(':').next().unwrap_or(host_port)
    };

    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    host.parse::<std::net::IpAddr>()
        .is_ok_and(|ip| ip.is_loopback())
}

/// Parse `url` with the parser the HTTP client uses, so a guard and the request read one scheme and host.
fn parse_request_url(url: &str) -> Option<reqwest::Url> {
    reqwest::Url::parse(url).ok()
}

/// The lowercase host a request to `url` dials, IPv6 brackets removed.
pub fn request_host(url: &str) -> Option<String> {
    if seeded!("plaintext-gate-decides-by-text", true, false) {
        url.split_once("://")?;
        let host = host_port_span(url).split(':').next()?;
        return (!host.is_empty()).then(|| host.to_ascii_lowercase());
    }
    let parsed = parse_request_url(url)?;
    let host = parsed.host_str()?;
    Some(host.trim_matches(['[', ']']).to_ascii_lowercase())
}

/// Refuse an `http://` URL on a remote host, or a URL that does not parse, before any request carries `carries` through it in cleartext.
pub fn require_https_or_loopback(url: &str, sink: &str, carries: &str, remedy: &str) -> Result<()> {
    let Some(parsed) = parse_request_url(url) else {
        crate::rivet_bail!(
            crate::error::codes::CONFIG_REMOTE_PLAINTEXT,
            "{sink}: refusing to send {carries} to a URL that does not parse, so it cannot be \
             shown to be https:// or loopback. {remedy}"
        );
    };
    let host = parsed.host_str().unwrap_or_default();
    if seeded!(
        "plaintext-gate-decides-by-text",
        url.trim_start()
            .get(..7)
            .is_some_and(|scheme| scheme.eq_ignore_ascii_case("http://"))
            && !host_is_loopback(url),
        parsed.scheme() == "http"
            && !is_loopback_host(host)
            && seeded!("remote-plaintext-every-sink", sink.is_empty(), true)
    ) {
        let shown = match parsed.port() {
            Some(port) => format!("{host}:{port}"),
            None => host.to_string(),
        };
        crate::rivet_bail!(
            crate::error::codes::CONFIG_REMOTE_PLAINTEXT,
            "{sink}: refusing to send {carries} to the remote (non-loopback) host `{shown}` over \
             cleartext http://; they would cross the network unencrypted. {remedy}"
        );
    }
    Ok(())
}

/// True when `host` names the local machine.
pub fn is_loopback_host(host: &str) -> bool {
    if host == "localhost" {
        return true;
    }
    let h = host
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(host);
    h.parse::<std::net::IpAddr>()
        .is_ok_and(|ip| ip.is_loopback())
}

#[cfg(test)]
mod plaintext_gate_tests {
    use crate::egress::require_https_or_loopback;

    fn gate(url: &str) -> crate::error::Result<()> {
        require_https_or_loopback(url, "sink", "secrets", "Use https.")
    }

    #[test]
    fn a_remote_http_url_is_refused_by_code_naming_the_host_and_the_remedy() {
        for url in [
            "http://ch.example.com:8123",
            "HTTP://ch.example.com",
            "  http://10.1.2.3/x",
            "http://user:pw@ch.example.com:8123/db",
        ] {
            let e = gate(url).unwrap_err();
            assert_eq!(
                crate::error::error_code(&e),
                Some("RIVET_CONFIG_REMOTE_PLAINTEXT"),
                "{url}"
            );
            let text = format!("{e:#}");
            assert!(text.starts_with("sink: refusing to send secrets"), "{text}");
            assert!(text.ends_with("Use https."), "{text}");
            assert!(!text.contains("pw"), "{text}");
        }
    }

    fn refused_as_remote_plaintext(url: &str) {
        let e = gate(url).expect_err(url);
        assert_eq!(
            crate::error::error_code(&e),
            Some("RIVET_CONFIG_REMOTE_PLAINTEXT"),
            "{url:?}"
        );
        let text = format!("{e:#}");
        assert!(text.contains("`ch.example.com:8123`"), "{url:?}: {text}");
        assert!(text.ends_with("Use https."), "{url:?}: {text}");
    }

    #[test]
    fn http_with_a_single_slash_is_refused() {
        refused_as_remote_plaintext("http:/ch.example.com:8123");
    }

    #[test]
    fn http_without_slashes_is_refused() {
        refused_as_remote_plaintext("http:ch.example.com:8123");
    }

    #[test]
    fn a_backslash_before_an_at_sign_does_not_hide_the_remote_host() {
        refused_as_remote_plaintext("http://ch.example.com:8123\\@127.0.0.1:8123");
    }

    #[test]
    fn a_tab_or_newline_inside_the_scheme_does_not_hide_it() {
        refused_as_remote_plaintext("ht\ttp://ch.example.com:8123");
        refused_as_remote_plaintext("h\nttp://ch.example.com:8123");
    }

    #[test]
    fn https_loopback_and_non_http_urls_pass() {
        for url in [
            "https://ch.example.com",
            "HTTPS://ch.example.com",
            "http://localhost:8123",
            "http://LOCALHOST:8123",
            "http://127.0.0.1:9",
            "http://127.255.0.9:9",
            "http://[::1]:9/x",
            "http://u:p@ss@127.0.0.1:8123",
            "http://127.0.0.1:8123/x@evil.com",
            "http://127.0.0.1:8123#@evil.com",
            "ch.example.com:8123",
            "ftp://ch.example.com",
            "s3://bucket",
            "https://127.0.0.1",
        ] {
            gate(url).unwrap_or_else(|e| panic!("{url}: {e:#}"));
        }
    }

    #[test]
    fn a_loopback_the_client_normalises_passes() {
        for url in [
            "http://127.1:9",
            "http://0x7f.1:9",
            "http://%31%32%37.0.0.1:9",
            "http://127.0.0.1\\@ch.example.com",
        ] {
            gate(url).unwrap_or_else(|e| panic!("{url}: {e:#}"));
        }
    }

    #[test]
    fn a_remote_the_client_reads_differently_from_the_text_is_refused_by_its_real_host() {
        for (url, shown) in [
            ("HtTp://CH.EXAMPLE.COM:8123", "`ch.example.com:8123`"),
            ("http://ch.example.com:80", "`ch.example.com`"),
            ("http://\u{e9}.example:8123", "`xn--9ca.example:8123`"),
            ("http://[::ffff:127.0.0.1]:9", "`[::ffff:7f00:1]:9`"),
            ("http://127.0.0.1.evil.com", "`127.0.0.1.evil.com`"),
            ("http://localhost.evil.com", "`localhost.evil.com`"),
            ("http://localhost.:9", "`localhost.:9`"),
            ("http:///ch.example.com", "`ch.example.com`"),
        ] {
            let text = format!("{:#}", gate(url).expect_err(url));
            assert!(text.contains(shown), "{url}: {text}");
        }
    }

    #[test]
    fn an_unparseable_url_is_refused_by_code_without_echoing_it() {
        for url in [
            "",
            "ht",
            "http://",
            "http://[::1",
            "http://a b",
            "http://u:SECRETWORD@ch.example.com:99999",
            "http://127.0.0.1:1,ch.example.com:2",
        ] {
            let e = gate(url).expect_err(url);
            assert_eq!(
                crate::error::error_code(&e),
                Some("RIVET_CONFIG_REMOTE_PLAINTEXT"),
                "{url:?}"
            );
            let text = format!("{e:#}");
            assert_eq!(
                text,
                "sink: refusing to send secrets to a URL that does not parse, so it cannot be \
                 shown to be https:// or loopback. Use https.",
                "{url:?}"
            );
        }
    }

    proptest::proptest! {
        #[test]
        fn the_gate_survives_any_text(url in "\\PC{0,64}") {
            if let Err(e) = gate(&url) {
                proptest::prop_assert_eq!(
                    crate::error::error_code(&e),
                    Some("RIVET_CONFIG_REMOTE_PLAINTEXT")
                );
            }
        }

        #[test]
        fn the_gate_refuses_exactly_what_the_client_would_send_in_clear(
            url in "(http|HTTP|ht\t?tp|https)?:?[/\\\\]{0,3}[a-z0-9.:@\\\\%\\[\\]-]{0,24}"
        ) {
            let clear_remote = reqwest::Url::parse(&url).is_ok_and(|u| {
                u.scheme() == "http"
                    && !crate::egress::is_loopback_host(u.host_str().unwrap_or_default())
            });
            let unparseable = reqwest::Url::parse(&url).is_err();
            proptest::prop_assert_eq!(gate(&url).is_err(), clear_remote || unparseable);
        }
    }
}

#[cfg(test)]
mod loopback_tests {
    use crate::egress::host_is_loopback;
    use crate::url_text::host_port_span;

    #[test]
    fn loopback_variants_are_loopback() {
        assert!(host_is_loopback(
            "postgresql://rivet:rivet@127.0.0.1:5432/rivet"
        ));
        assert!(host_is_loopback(
            "postgresql://rivet:rivet@localhost:5432/rivet"
        ));
        assert!(host_is_loopback("mysql://root@127.0.0.1:3306/db"));
        assert!(host_is_loopback("postgresql://u:p@127.255.0.9/db"));
        assert!(host_is_loopback("postgresql://u:p@[::1]:5432/db"));
        assert!(host_is_loopback("sqlserver://sa:pw@[::1]/master"));
        assert!(host_is_loopback("mysql://root@LOCALHOST"));
        assert!(host_is_loopback("postgresql://u:p@ss@127.0.0.1:5432/db"));
    }

    #[test]
    fn roast_seedlist_with_any_remote_host_is_not_loopback() {
        assert!(!host_is_loopback(
            "postgresql://u:p@127.0.0.1:5432,evil.com:5432/db"
        ));
        assert!(!host_is_loopback(
            "mongodb://u:p@127.0.0.1:27017,evil.com:27017/db"
        ));
        assert!(host_is_loopback(
            "mongodb://u:p@127.0.0.1:27017,[::1]:27018/db"
        ));
    }

    #[test]
    fn remote_hosts_are_not_loopback() {
        assert!(!host_is_loopback(
            "postgresql://rivet:rivet@10.255.255.1:5432/rivet"
        ));
        assert!(!host_is_loopback(
            "postgresql://u:p@db.example.com:5432/app"
        ));
        assert!(!host_is_loopback("mysql://root@192.168.1.10:3306/db"));
        assert!(!host_is_loopback("sqlserver://sa:pw@10.0.0.5:1433/master"));
        assert!(!host_is_loopback("postgresql://u:p@::1:5432/db"));
    }

    #[test]
    fn host_port_span_extracts_the_authority() {
        assert_eq!(host_port_span("mysql://u:p@host:3306/db"), "host:3306");
        assert_eq!(
            host_port_span("postgres://127.0.0.1:5432/db"),
            "127.0.0.1:5432"
        );
        assert_eq!(host_port_span("mysql://"), "");
        assert_eq!(host_port_span("postgres:///db"), "");
    }
}
