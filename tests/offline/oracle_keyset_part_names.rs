//! The release oracle's Mongo keyset cell counts the parts the product names, so a rename of a keyset part cannot zero its range count.

use std::path::PathBuf;

use rivet::pipeline::for_tests::{
    PARALLEL_PART_MARK, SEQUENTIAL_PART_MARK, parallel_part_name, sequential_part_name,
};

/// What `dev/release_oracle/keyset_parts.py` answers for `names`: its two marks, the ranges and the seek tags it counts.
fn oracle_counts(names: &[String]) -> (String, String, usize, usize) {
    let out = std::process::Command::new("python3")
        .arg("-I")
        .arg("dev/release_oracle/keyset_parts.py")
        .args(names)
        .current_dir(PathBuf::from(env!("CARGO_MANIFEST_DIR")))
        .output()
        .expect("python3 is a prerequisite of every gate script in this repo");
    let said = String::from_utf8_lossy(&out.stdout).to_string();
    assert!(
        out.status.success(),
        "{said}{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let fields: Vec<&str> = said.split_whitespace().collect();
    let [par, seq, ranges, pages] = fields[..] else {
        panic!("four fields from keyset_parts.py, got {said:?}");
    };
    (
        par.to_string(),
        seq.to_string(),
        ranges.parse().expect("a range count"),
        pages.parse().expect("a page count"),
    )
}

/// A declared part path as the oracle reads it from a manifest listing.
fn declared(name: &str) -> String {
    format!("'/dest/orders/{name}'")
}

#[test]
fn the_oracle_counts_every_range_of_parallel_keyset_parts_the_product_names() {
    let tag = "20261214T101300_r1";
    let names: Vec<String> = (0..4)
        .flat_map(|range| (0..3).map(move |page| (range, page)))
        .map(|(range, page)| declared(&parallel_part_name("orders", tag, range, page, "parquet")))
        .collect();
    let (par, _, ranges, pages) = oracle_counts(&names);
    assert_eq!(par, PARALLEL_PART_MARK);
    assert_eq!((ranges, pages), (4, 0), "{names:?}");
}

#[test]
fn the_oracle_counts_every_page_of_sequential_keyset_parts_the_product_names() {
    let tag = "20261214T101300_r1";
    let names: Vec<String> = ["start", "00000000000003e8", "00000000000007d0"]
        .iter()
        .map(|seek| declared(&sequential_part_name("orders", tag, seek, "parquet")))
        .collect();
    let (_, seq, ranges, pages) = oracle_counts(&names);
    assert_eq!(seq, SEQUENTIAL_PART_MARK);
    assert_eq!((ranges, pages), (0, 3), "{names:?}");
}
