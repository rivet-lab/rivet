//! A loopback HTTPS endpoint whose certificate no client trusts.

use openssl::asn1::Asn1Time;
use openssl::ec::{EcGroup, EcKey};
use openssl::hash::MessageDigest;
use openssl::nid::Nid;
use openssl::pkey::PKey;
use openssl::ssl::{SslAcceptor, SslMethod};
use openssl::x509::{X509, X509NameBuilder};
use std::net::TcpListener;
use std::sync::Arc;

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
