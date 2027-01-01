//! A credential that prints as a fixed marker; its value leaves only through [`Secret::expose`].

use std::fmt;

use schemars::{JsonSchema, Schema, SchemaGenerator};
use serde::{Deserialize, Deserializer};

/// What every formatting of a [`Secret`] prints.
pub const REDACTED: &str = "REDACTED";

/// A credential value: Display and Debug print [`REDACTED`], the text is wiped on drop, nothing serializes it.
#[derive(Clone, Default, PartialEq, Eq, zeroize::ZeroizeOnDrop)]
pub struct Secret(String);

/// Credential bytes read from a key file or a secret store: the buffer is wiped on drop.
#[derive(zeroize::ZeroizeOnDrop)]
pub struct SecretBytes(Vec<u8>);

impl From<Vec<u8>> for SecretBytes {
    fn from(bytes: Vec<u8>) -> Self {
        Self(bytes)
    }
}

impl std::ops::Deref for SecretBytes {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.0
    }
}

impl Secret {
    /// Register this value so the shared redactor masks it wherever it appears in output text.
    pub fn mask_in_output(&self) {
        crate::redact::mask_value_in_output(&self.0);
    }

    /// A secret holding `value`, registered with the shared redactor so it is masked wherever it reaches output (ADR-0040 I1: by construction, not per call site).
    pub fn new(value: impl Into<String>) -> Self {
        Self::registered(value.into())
    }

    /// `value` as a secret, registered for masking unless it holds `://` or `=` with a space or `;`: the URL and keyword scanners mask the password inside a connection string, and a service-account JSON read as one value is not masked as a whole; the password of a URL's userinfo is registered as the text a client sends, written and percent-decoded.
    fn registered(value: String) -> Self {
        let secret = Self(value);
        if seeded!(
            "secret-value-not-registered",
            false,
            !is_connection_string(&secret.0)
        ) {
            secret.mask_in_output();
        }
        for password in seeded!(
            "url-userinfo-password-not-registered",
            Vec::new(),
            crate::url_text::userinfo_password_forms(&secret.0)
        ) {
            crate::redact::mask_value_in_output(&password);
        }
        secret
    }

    /// The raw text: call it at the connect or request site that sends it, nowhere else.
    pub fn expose(&self) -> &str {
        &self.0
    }

    /// The `host[:port]` of a server address, without its scheme, login, path and query.
    pub fn server(&self) -> &str {
        crate::url_text::host_port_span(&self.0)
    }

    /// The same URL with its scheme in lower case, the only spelling every driver reads; a value without a scheme is unchanged.
    pub fn with_lower_scheme(mut self) -> Self {
        let scheme = self.0.find("://").and_then(|end| self.0.get_mut(..end));
        if let Some(scheme) = scheme
            && scheme
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"+-.".contains(&b))
        {
            scheme.make_ascii_lowercase();
        }
        self
    }

    /// Whether the secret holds no text.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// A URL (`scheme://…`) or a keyword/value DSN (`host=h password=p`, `Server=h;Password=p`).
fn is_connection_string(value: &str) -> bool {
    value.contains("://") || (value.contains('=') && value.contains([' ', ';']))
}

impl fmt::Display for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(REDACTED)
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(REDACTED)
    }
}

impl PartialEq<&str> for Secret {
    fn eq(&self, other: &&str) -> bool {
        self.expose() == *other
    }
}

impl From<String> for Secret {
    fn from(value: String) -> Self {
        Self::new(value)
    }
}

impl From<&str> for Secret {
    fn from(value: &str) -> Self {
        Self::new(value)
    }
}

impl std::str::FromStr for Secret {
    type Err = std::convert::Infallible;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Ok(Self::new(value))
    }
}

impl<'de> Deserialize<'de> for Secret {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        String::deserialize(d).map(Self::new)
    }
}

impl JsonSchema for Secret {
    fn inline_schema() -> bool {
        String::inline_schema()
    }

    fn schema_name() -> std::borrow::Cow<'static, str> {
        String::schema_name()
    }

    fn json_schema(generator: &mut SchemaGenerator) -> Schema {
        let mut schema = String::json_schema(generator);
        schema.insert("writeOnly".into(), true.into());
        schema
    }
}

#[cfg(test)]
mod tests {
    use crate::secret::{REDACTED, Secret, SecretBytes};
    use schemars::{JsonSchema, SchemaGenerator};

    /// The name of `T`, which compiles only for a type that wipes its buffer on drop.
    fn wiped_on_drop<T: zeroize::ZeroizeOnDrop>() -> &'static str {
        std::any::type_name::<T>()
    }

    #[test]
    fn a_secret_and_its_bytes_are_wiped_on_drop() {
        assert_eq!(wiped_on_drop::<Secret>(), "rivet_core::secret::Secret");
        assert_eq!(
            wiped_on_drop::<SecretBytes>(),
            "rivet_core::secret::SecretBytes"
        );
    }

    /// Only the scheme changes case, and a value that merely holds `://` stays as written.
    #[test]
    fn only_the_scheme_of_a_url_is_lowered() {
        for (written, read) in [
            ("POSTGRESQL://U:P@H/Db", "postgresql://U:P@H/Db"),
            ("MongoDB+SRV://U@H/A://B", "mongodb+srv://U@H/A://B"),
            ("Server=H;Password=A://B", "Server=H;Password=A://B"),
            ("PlainKey", "PlainKey"),
            ("", ""),
        ] {
            assert_eq!(Secret::new(written).with_lower_scheme().expose(), read);
        }
    }

    #[test]
    fn every_formatting_of_a_secret_prints_the_marker() {
        let s = Secret::new("p@ss/word?#:%é");
        for text in [
            format!("{s}"),
            format!("{s:?}"),
            format!("{s:#?}"),
            format!("{:>20}", s.to_string()),
            format!("{:?}", Some(&s)),
            format!("{:?}", vec![s.clone()]),
        ] {
            assert!(text.contains(REDACTED), "{text}");
            assert!(!text.contains("ss/word") && !text.contains('é'), "{text}");
        }
        assert_eq!(s.expose(), "p@ss/word?#:%é");
    }

    #[test]
    fn a_secret_deserializes_from_a_string_and_its_schema_is_a_write_only_string() {
        let s: Secret = serde_json::from_str("\"abc\"").unwrap();
        assert_eq!(s.expose(), "abc");
        assert!(serde_json::from_str::<Secret>("5").is_err());
        let mut generator = SchemaGenerator::default();
        assert_eq!(
            serde_json::to_value(Secret::json_schema(&mut generator)).unwrap(),
            serde_json::json!({"type": "string", "writeOnly": true})
        );
    }

    /// A token that reaches output inside text rivet does not control (a warehouse echoing the Authorization header in its 401 body) is masked because the Secret holding it registered itself.
    #[test]
    fn a_secret_is_masked_in_output_by_construction() {
        let token = concat!("ya29.", "secret-is-masked-by-construction-0123456789");
        let _held = Secret::new(token);
        let echoed = test_anyhow!("HTTP 401: Invalid credentials: Bearer {token}");
        let shown = crate::redact::redact_error(&echoed);
        assert!(!shown.contains(token), "{shown}");
        assert!(shown.contains("Invalid credentials: Bearer ***"), "{shown}");
        let padded = "dG9rZW4tYnktY29uc3RydWN0aW9uLWJhc2U2NA==";
        let _padded = Secret::new(padded);
        assert!(
            !crate::redact::redact_secrets(&format!("got {padded}")).contains(padded),
            "a base64 token ending in `=` is a credential, not a keyword DSN"
        );
        let url = "postgresql://reader@db.internal:5432/app-by-construction";
        let _plain = Secret::new(url);
        assert_eq!(
            crate::redact::redact_secrets(url),
            url,
            "a URL is left to the URL scanner"
        );
        let dsn = "host=h user=u password=DsnPassword1146 dbname=by-construction";
        let _dsn = Secret::new(dsn);
        assert_eq!(
            crate::redact::redact_secrets(dsn),
            "host=h user=u password=*** dbname=by-construction",
            "a keyword DSN is left to the keyword scanner"
        );
    }

    /// The password a URL holds in its userinfo is registered decoded and raw, so a server that echoes the Basic header reqwest builds from that userinfo (base64 of `user:decoded-password`) is masked at every alignment.
    #[test]
    fn a_url_userinfo_password_is_masked_in_the_basic_header_it_becomes() {
        use base64::Engine as _;
        let password = "Cq1d2e3f4a5b6c7d@:/?#&%\u{e9}Zk8e9f0a1b2c3d4e";
        let quoted = percent_encoding::utf8_percent_encode(password, crate::url_text::USERINFO);
        let _url = Secret::new(format!("http://rivet:{quoted}@127.0.0.1:8123"));
        for user in ["rivet", "r", "ri", "rivet-load-user"] {
            for engine in [
                &base64::engine::general_purpose::STANDARD,
                &base64::engine::general_purpose::URL_SAFE,
            ] {
                let header = engine.encode(format!("{user}:{password}"));
                let shown = crate::redact::redact_secrets(&format!(
                    "401: authorization: Basic {header} | aut"
                ));
                let from = (8 * (user.len() + 1)).div_ceil(6) + 4;
                for run in header.as_bytes()[from..header.len() - 4].windows(16) {
                    let run = std::str::from_utf8(run).unwrap();
                    assert!(
                        !shown.contains(run),
                        "user {user:?}: {run} survives in {shown}"
                    );
                }
            }
        }
        assert!(!crate::redact::redact_secrets(password).contains("Cq1d2e3f4a5b6c7d"));
    }

    /// Every URL scheme rivet reads a source or a target from registers the decoded password of its userinfo, written and percent-decoded.
    #[test]
    fn every_scheme_registers_the_decoded_password_of_its_userinfo() {
        for (scheme, password) in [
            ("postgres", "Pg1a2b3c4d@:/?#&%\u{e9}Pg5e6f7a8b"),
            ("mysql", "My1a2b3c4d@:/?#&%\u{e9}My5e6f7a8b"),
            ("sqlserver", "Ms1a2b3c4d@:/?#&%\u{e9}Ms5e6f7a8b"),
            ("oracle", "Or1a2b3c4d@:/?#&%\u{e9}Or5e6f7a8b"),
            ("mongodb", "Mo1a2b3c4d@:/?#&%\u{e9}Mo5e6f7a8b"),
            ("clickhouse", "Ch1a2b3c4d@:/?#&%\u{e9}Ch5e6f7a8b"),
        ] {
            let quoted = percent_encoding::utf8_percent_encode(password, crate::url_text::USERINFO);
            let _url = Secret::new(format!("{scheme}://svc:{quoted}@db.internal:1/x"));
            let shown = crate::redact::redact_secrets(&format!("echoed {password} and {quoted}"));
            assert_eq!(shown, "echoed *** and ***", "{scheme}");
        }
    }

    /// A URL the scanners already mask prints as before when it holds a password, none, a short one, a query secret or a keyword DSN: only the password standing alone in other text is new.
    #[test]
    fn a_url_secret_leaves_every_text_the_scanners_masked_as_it_was() {
        let cases: [(&str, &str, &str); 8] = [
            (
                "postgres://alice:hunter2Pass@db.prod:5432/orders",
                "connect failed to postgres://alice:hunter2Pass@db.prod:5432/orders",
                "connect failed to postgres://REDACTED@db.prod:5432/orders",
            ),
            (
                "postgres://bob:p%40ss%2Fw0rd%3F%23x@db/d?sslmode=require",
                "err postgres://bob:p%40ss%2Fw0rd%3F%23x@db/d?sslmode=require",
                "err postgres://REDACTED@db/d?sslmode=require",
            ),
            (
                "postgres://carol@db.internal:5432/app-nopass",
                "postgres://carol@db.internal:5432/app-nopass carol",
                "postgres://carol@db.internal:5432/app-nopass carol",
            ),
            (
                "https://ch.example:8443/?password=QueryPwd99xyz&user=u",
                "GET https://ch.example:8443/?password=QueryPwd99xyz&user=u",
                "GET https://ch.example:8443/?password=***&user=u",
            ),
            (
                "clickhouse://u:short@h:9000/db",
                "clickhouse://u:short@h:9000/db short short1",
                "clickhouse://REDACTED@h:9000/db short short1",
            ),
            (
                "mysql://u:abcd1234:efgh5678@h/db",
                "mysql://u:abcd1234:efgh5678@h/db efgh5678",
                "mysql://REDACTED@h/db efgh5678",
            ),
            (
                "sqlserver://h;user=sa;password=p@KeywordPw99;db=x",
                "sqlserver://h;user=sa;password=p@KeywordPw99;db=x",
                "sqlserver://h;user=sa;password=***;db=x",
            ),
            (
                "redis://:OnlyPassw0rd9@h:6379",
                "redis://:OnlyPassw0rd9@h:6379",
                "redis://REDACTED@h:6379",
            ),
        ];
        for (url, text, shown) in cases {
            let _held = Secret::new(url);
            assert_eq!(crate::redact::redact_secrets(text), shown);
        }
    }

    /// A service-account `private_key` is its own secret: masked by value unless its PEM holds `=` with a space, as the changelog states.
    #[test]
    fn a_pem_private_key_is_masked_by_value_unless_it_holds_padding() {
        let bare = concat!(
            "-----BEGIN ",
            "PRIVATE KEY-----\nMIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSj\n-----END ",
            "PRIVATE KEY-----\n"
        );
        let _held: Secret = serde_json::from_str(&serde_json::to_string(bare).unwrap()).unwrap();
        let shown = crate::redact::redact_secrets(&format!("jwt failed for {bare}"));
        assert_eq!(shown, "jwt failed for ***");
        let padded = concat!(
            "-----BEGIN ",
            "PRIVATE KEY-----\nMIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAQ==\n-----END ",
            "PRIVATE KEY-----\n"
        );
        let _padded = Secret::new(padded);
        let echoed = format!("jwt failed for {padded}");
        assert_eq!(crate::redact::redact_secrets(&echoed), echoed);
    }

    /// A credential that equals a word the scanners key on is not registered: masking it as free text would defeat the keyword scanner on `password=<other secret>` and rewrite the remedy hints that name `password_env`.
    #[test]
    fn a_secret_equal_to_a_scanner_keyword_does_not_rewrite_rivets_own_text() {
        for word in ["password", "PASSWORD", "passwd", "pwd", "Pwd"] {
            let _held = Secret::new(word);
        }
        let hint = "source: env var 'DB_PW' is not set (referenced by password_env).";
        assert_eq!(crate::redact::redact_secrets(hint), hint);
        let dsn = "host=h user=u password=LeakCheck1146x dbname=d";
        assert_eq!(
            crate::redact::redact_secrets(dsn),
            "host=h user=u password=*** dbname=d"
        );
    }

    #[test]
    fn a_struct_deriving_debug_over_a_secret_prints_no_value() {
        #[derive(Debug)]
        struct Holder {
            _url: Option<Secret>,
        }
        let h = Holder {
            _url: Some(Secret::new("postgresql://u:hunter2@h/d")),
        };
        assert_eq!(format!("{h:?}"), "Holder { _url: Some(REDACTED) }");
    }
}
