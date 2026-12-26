//! The one spelling of a dead Mongo upstream: a closed port with a 300 ms server selection.

use std::path::Path;

/// The query pair that makes the Mongo driver give up on a closed port after 300 ms, not the product's 10 s cap.
pub const MONGO_FAST_REFUSAL: &str = "serverSelectionTimeoutMS=300";

/// A Mongo URL at a closed port that refuses in 300 ms.
pub const DEAD_MONGO_URL: &str = "mongodb://127.0.0.1:1/db?serverSelectionTimeoutMS=300";

/// Every `mongodb://` token in `text` that names a closed port (1 or 9) on loopback and sets no server selection time.
fn slow_dead_urls(text: &str) -> Vec<String> {
    let mut slow = vec![];
    for (at, _) in text.match_indices("mongodb://") {
        let token: String = text[at..]
            .chars()
            .take_while(|c| !c.is_whitespace() && !matches!(c, '"' | '\\' | '\'' | '`'))
            .collect();
        let rest = &token["mongodb://".len()..];
        let rest = rest.rsplit_once('@').map_or(rest, |(_, host)| host);
        let authority = rest.split(['/', '?']).next().unwrap_or_default();
        let closed = ["127.0.0.1", "localhost"]
            .iter()
            .any(|h| authority == format!("{h}:1") || authority == format!("{h}:9"));
        if closed
            && !token.contains("serverSelectionTimeoutMS")
            && !token.contains("MONGO_FAST_REFUSAL")
        {
            slow.push(token);
        }
    }
    slow
}

fn rust_files(dir: &Path, out: &mut Vec<std::path::PathBuf>) {
    for entry in std::fs::read_dir(dir).expect("read dir").flatten() {
        let path = entry.path();
        if path.is_dir() {
            rust_files(&path, out);
        } else if path.extension().is_some_and(|e| e == "rs") {
            out.push(path);
        }
    }
}

#[test]
fn the_scanner_flags_a_dead_mongo_url_without_a_fast_selection() {
    assert_eq!(
        slow_dead_urls(r#"url: "mongodb://u:p@127.0.0.1:1/app" and mongodb://localhost:9/x?a=b"#),
        vec![
            "mongodb://u:p@127.0.0.1:1/app".to_string(),
            "mongodb://localhost:9/x?a=b".to_string()
        ]
    );
    assert!(slow_dead_urls(DEAD_MONGO_URL).is_empty());
    assert!(
        slow_dead_urls("mongodb://127.0.0.1:27017/db mongodb://h/db mongodb://127.0.0.1:19/db")
            .is_empty()
    );
}

#[test]
fn every_dead_mongo_url_in_the_tests_and_the_source_refuses_in_300_ms() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut files = vec![];
    rust_files(&root.join("src"), &mut files);
    rust_files(&root.join("crates"), &mut files);
    rust_files(&root.join("tests"), &mut files);
    assert!(files.len() > 200, "the scan reads {} files", files.len());
    let mut slow = vec![];
    for file in files
        .iter()
        .filter(|f| !f.ends_with("offline/dead_upstream.rs"))
    {
        let text = std::fs::read_to_string(file).expect("read source");
        for url in slow_dead_urls(&text) {
            slow.push(format!(
                "{}: {url}",
                file.strip_prefix(root).unwrap().display()
            ));
        }
    }
    assert_eq!(
        slow,
        Vec::<String>::new(),
        "a dead Mongo URL without `{MONGO_FAST_REFUSAL}` waits the driver out for 20 s"
    );
}
