use mysql::{Conn, Opts, prelude::Queryable};
fn main() {
    let dir = std::env::var("CERTS").unwrap(); let base = std::env::var("BASE").unwrap();
    let (ca, other) = (format!("{dir}/ca.crt"), format!("{dir}/other-ca.crt"));
    for (n, q) in [
        ("no CA, default", "danger_accept_invalid_certs=false".into()),
        ("CA, default", format!("root_cert_path={ca}")),
        ("CA, built_in_roots=false", format!("root_cert_path={ca}&built_in_roots=false")),
        ("other CA, default", format!("root_cert_path={other}")),
        ("other CA, built_in_roots=false", format!("root_cert_path={other}&built_in_roots=false")),
        ("no CA, built_in_roots=false", "built_in_roots=false".into()),
    ] {
        let u = format!("{base}&prefer_socket=false&danger_skip_domain_validation=true&{q}");
        let r = Conn::new(Opts::from_url(&u).unwrap()).and_then(|mut c| c.query_first::<(String,String),_>("SHOW STATUS LIKE 'Ssl_cipher'"));
        match r { Ok(v) => println!("{n}: connected {:?}", v.unwrap().1), Err(e) => println!("{n}: refused {}", e.to_string().chars().take(110).collect::<String>()) }
    }
}
