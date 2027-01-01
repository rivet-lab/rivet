//! Loopback HTTPS endpoints: one whose certificate no client trusts, and a store reached by a DNS name under a private CA.

use openssl::asn1::Asn1Time;
use openssl::ec::{EcGroup, EcKey};
use openssl::hash::MessageDigest;
use openssl::nid::Nid;
use openssl::pkey::PKey;
use openssl::ssl::{ErrorCode, SslAcceptor, SslMethod};
use openssl::x509::extension::{BasicConstraints, SubjectAlternativeName};
use openssl::x509::{X509, X509NameBuilder};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

/// The `https://` URL of a loopback listener that completes a TLS handshake with a self-signed certificate.
pub fn self_signed_https_url() -> String {
    let group = EcGroup::from_curve_name(Nid::X9_62_PRIME256V1).expect("curve");
    let key = PKey::from_ec_key(EcKey::generate(&group).expect("key")).expect("pkey");
    let mut name = X509NameBuilder::new().expect("name");
    name.append_entry_by_nid(Nid::COMMONNAME, "localhost")
        .expect("cn");
    let name = name.build();
    let mut b = X509::builder().expect("builder");
    b.set_version(2).expect("version");
    b.set_subject_name(&name).expect("subject");
    b.set_issuer_name(&name).expect("issuer");
    b.set_pubkey(&key).expect("pubkey");
    b.set_not_before(&Asn1Time::days_from_now(0).expect("from"))
        .expect("nb");
    b.set_not_after(&Asn1Time::days_from_now(1).expect("to"))
        .expect("na");
    b.sign(&key, MessageDigest::sha256()).expect("sign");
    let mut a = SslAcceptor::mozilla_intermediate_v5(SslMethod::tls()).expect("acceptor");
    a.set_private_key(&key).expect("set key");
    a.set_certificate(&b.build()).expect("set cert");
    let acceptor = Arc::new(a.build());
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let port = listener.local_addr().expect("addr").port();
    std::thread::spawn(move || {
        for conn in listener.incoming().flatten() {
            let acceptor = acceptor.clone();
            std::thread::spawn(move || {
                let _ = acceptor.accept(conn);
            });
        }
    });
    format!("https://127.0.0.1:{port}")
}

/// A stand store that a client reaches as `host`, through a loopback proxy that needs no DNS record.
pub struct NamedStore {
    proxy: String,
    ca: tempfile::NamedTempFile,
    asked: Arc<Mutex<Vec<String>>>,
}

impl NamedStore {
    /// Front the plain-HTTP store at the URL `base` as `host`: `https://` under a certificate of its own private CA, `http://` as it is.
    pub fn start(host: &str, base: &str) -> Self {
        crate::common::forward::name_a_store(host, base);
        let authority = base.trim_start_matches("http://").split('/').next();
        let upstream: SocketAddr = authority
            .and_then(|a| a.parse().ok())
            .expect("an IP address and a port");
        let (acceptor, ca_pem) = acceptor_under_a_private_ca(host);
        let ca = tempfile::NamedTempFile::new().expect("the CA file");
        std::fs::write(ca.path(), ca_pem).expect("write the CA");
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind the proxy");
        let proxy = format!(
            "http://{}",
            listener.local_addr().expect("the proxy address")
        );
        let asked = Arc::new(Mutex::new(Vec::new()));
        let log = asked.clone();
        std::thread::spawn(move || {
            for conn in listener.incoming().flatten() {
                let (acceptor, log) = (acceptor.clone(), log.clone());
                std::thread::spawn(move || relay_named(conn, upstream, &acceptor, &log));
            }
        });
        Self { proxy, ca, asked }
    }

    /// The PEM file of the private CA that signed this store's certificate.
    pub fn ca_file(&self) -> PathBuf {
        self.ca.path().to_path_buf()
    }

    /// The environment that sends a client's requests for any remote name through the proxy.
    pub fn env(&self) -> Vec<(&str, &str)> {
        let proxied = ["HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy"];
        let direct = ["NO_PROXY", "no_proxy"].map(|name| (name, "127.0.0.1,localhost"));
        proxied
            .map(|name| (name, self.proxy.as_str()))
            .into_iter()
            .chain(direct)
            .collect()
    }

    /// The first line of every connection the proxy took: `CONNECT host:443 ...` or `PUT http://host/...`.
    pub fn asked(&self) -> Vec<String> {
        self.asked.lock().expect("the proxy log").clone()
    }
}

/// An acceptor whose certificate for `host` a fresh CA signed, and that CA in PEM.
fn acceptor_under_a_private_ca(host: &str) -> (Arc<SslAcceptor>, Vec<u8>) {
    let group = EcGroup::from_curve_name(Nid::X9_62_PRIME256V1).expect("curve");
    let key = || PKey::from_ec_key(EcKey::generate(&group).expect("key")).expect("pkey");
    let name = |cn: &str| {
        let mut name = X509NameBuilder::new().expect("name");
        name.append_entry_by_nid(Nid::COMMONNAME, cn).expect("cn");
        name.build()
    };
    let (ca_key, server_key) = (key(), key());
    let ca_name = name("rivet test private CA");
    let signed = |cn: &str, public: &PKey<openssl::pkey::Private>, is_ca: bool| {
        let mut b = X509::builder().expect("builder");
        b.set_version(2).expect("version");
        b.set_subject_name(&name(cn)).expect("subject");
        b.set_issuer_name(&ca_name).expect("issuer");
        b.set_pubkey(public).expect("pubkey");
        b.set_not_before(&Asn1Time::days_from_now(0).expect("from"))
            .expect("nb");
        b.set_not_after(&Asn1Time::days_from_now(1).expect("to"))
            .expect("na");
        let extension = if is_ca {
            BasicConstraints::new().critical().ca().build()
        } else {
            SubjectAlternativeName::new()
                .dns(cn)
                .build(&b.x509v3_context(None, None))
        };
        b.append_extension(extension.expect("extension"))
            .expect("append");
        b.sign(&ca_key, MessageDigest::sha256()).expect("sign");
        b.build()
    };
    let ca = signed("rivet test private CA", &ca_key, true);
    let mut a = SslAcceptor::mozilla_intermediate_v5(SslMethod::tls()).expect("acceptor");
    a.set_private_key(&server_key).expect("set key");
    a.set_certificate(&signed(host, &server_key, false))
        .expect("set cert");
    (Arc::new(a.build()), ca.to_pem().expect("pem"))
}

/// Serve one proxy connection: a `CONNECT` tunnel ends in TLS here, anything else goes to the store as it came.
fn relay_named(
    mut conn: TcpStream,
    upstream: SocketAddr,
    acceptor: &SslAcceptor,
    log: &Mutex<Vec<String>>,
) {
    let mut head = Vec::new();
    let mut byte = [0u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        match conn.read(&mut byte) {
            Ok(1) => head.push(byte[0]),
            _ => return,
        }
    }
    let first = String::from_utf8_lossy(&head);
    let first = first.lines().next().unwrap_or_default().to_string();
    log.lock().expect("the proxy log").push(first.clone());
    let mut store = TcpStream::connect(upstream).expect("reach the store");
    if !first.starts_with("CONNECT ") {
        store.write_all(&head).expect("pass the request on");
        let mut back = store.try_clone().expect("clone the store connection");
        let mut client = conn.try_clone().expect("clone the client connection");
        std::thread::spawn(move || std::io::copy(&mut back, &mut client));
        let _ = std::io::copy(&mut conn, &mut store);
        return;
    }
    conn.write_all(b"HTTP/1.1 200 OK\r\n\r\n")
        .expect("open the tunnel");
    let Ok(mut tls) = acceptor.accept(conn) else {
        return;
    };
    let turn = Some(std::time::Duration::from_millis(2));
    tls.get_ref().set_read_timeout(turn).expect("a read turn");
    store.set_read_timeout(turn).expect("a read turn");
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        match tls.ssl_read(&mut buf) {
            Ok(0) => return,
            Ok(n) => store.write_all(&buf[..n]).expect("to the store"),
            Err(e) if e.code() == ErrorCode::WANT_READ => {}
            Err(_) => return,
        }
        match store.read(&mut buf) {
            Ok(0) => return,
            Ok(n) if tls.write_all(&buf[..n]).is_ok() => {}
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) => {}
            Ok(_) | Err(_) => return,
        }
    }
}
