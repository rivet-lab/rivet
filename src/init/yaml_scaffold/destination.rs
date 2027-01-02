//! Where an export writes: its directory and its destination block.

use crate::config::{SourceType, export_name_for};
use crate::init::yaml_scaffold::yaml_text::yaml_quote_if_needed;
use crate::init::{InitYamlDestination, TableInfo};

/// The per-export path segment: the table name, or `<schema>__<table>` for a non-`public` PostgreSQL table.
fn export_segment(info: &TableInfo, source_type: SourceType) -> String {
    if crate::engines::of(source_type).init().path_names_schema && info.schema != "public" {
        export_name_for(&format!("{}__{}", info.schema, info.table))
    } else {
        export_name_for(&info.table)
    }
}

/// `exports/<table>/` in the bucket, or `exports/<schema>__<table>/` for non-`public` PostgreSQL.
fn table_export_prefix(
    info: &TableInfo,
    source_type: SourceType,
    mode: &str,
    stem: Option<&str>,
) -> String {
    format!("exports/{}", export_dir(info, source_type, mode, stem))
}

/// `<segment>/` of `mode`, under `<stem>/` for a CDC export of an `-o` config.
fn export_dir(info: &TableInfo, source_type: SourceType, mode: &str, stem: Option<&str>) -> String {
    let seg = format!("{}/", mode_segment(info, source_type, mode));
    match mode {
        "cdc" => stem_dir(stem, &seg),
        _ => seg,
    }
}

/// `dir` under `<stem>/` when an `-o` stem names the config.
fn stem_dir(stem: Option<&str>, dir: &str) -> String {
    match stem {
        Some(s) => format!("{s}/{dir}"),
        None => dir.to_string(),
    }
}

/// `name` prefixed with the `-o` stem (`<stem>_<name>`), so two configs never name one checkpoint.
pub(super) fn stemmed(stem: Option<&str>, name: &str) -> String {
    match seeded!("init-cdc-checkpoint-shared-by-name", None, stem) {
        Some(s) => format!("{s}_{name}"),
        None => name.to_string(),
    }
}

/// The per-export path segment of `mode`: [`export_segment`], with `_cdc` for a CDC export.
fn mode_segment(info: &TableInfo, source_type: SourceType, mode: &str) -> String {
    let seg = export_segment(info, source_type);
    if mode == "cdc" {
        format!(
            "{seg}{}",
            seeded!("init-cdc-shares-batch-name", "", CDC_NAME_SUFFIX)
        )
    } else {
        seg
    }
}

/// What a CDC scaffold appends to the table's export name and path segment, so a batch and a CDC export of one table never share a name (the state keys a load spec by export name) or nest one prefix inside the other.
pub(super) const CDC_NAME_SUFFIX: &str = "_cdc";

/// Destination for the multiplex: a BASE prefix (no per-table segment).
pub(super) fn cdc_multiplex_destination(dest: &InitYamlDestination) -> Vec<String> {
    if let Some(v) = bucket_destination(dest, &stem_dir(dest.cdc_name_stem.as_deref(), "cdc/")) {
        v
    } else {
        vec![
            "    destination:".to_string(),
            "      type: local".to_string(),
            format!(
                "      # each table lands under ./output/{}<table>/ (manifest.json + _SUCCESS per table)",
                stem_dir(dest.cdc_name_stem.as_deref(), "cdc/")
            ),
            format!(
                "      path: {}",
                yaml_quote_if_needed(&format!(
                    "./output/{}",
                    stem_dir(dest.cdc_name_stem.as_deref(), "cdc/")
                ))
            ),
        ]
    }
}

pub(super) fn destination_scaffold(
    info: &TableInfo,
    source_type: SourceType,
    dest: &InitYamlDestination,
    mode: &str,
) -> Vec<String> {
    let stem = dest.cdc_name_stem.as_deref();
    if let Some(v) = bucket_destination(dest, &table_export_prefix(info, source_type, mode, stem)) {
        v
    } else {
        let path = yaml_quote_if_needed(&format!(
            "./output/{}",
            export_dir(info, source_type, mode, stem)
        ));
        vec![
            "    destination:".to_string(),
            "      type: local".to_string(),
            "      # rivet also writes manifest.json + _SUCCESS here (its metadata)".to_string(),
            format!("      path: {path}"),
        ]
    }
}

/// The `destination:` block of a bucket scaffold (`--gcs-bucket`, `--s3-bucket`, `--azure-container`) under `prefix`, or `None` for a local one.
fn bucket_destination(dest: &InitYamlDestination, prefix: &str) -> Option<Vec<String>> {
    let head = |kind: &str, bucket: &str| {
        vec![
            "    destination:".to_string(),
            format!("      type: {kind}"),
            format!("      bucket: {}", yaml_quote_if_needed(bucket)),
            format!("      prefix: {}", yaml_quote_if_needed(prefix)),
        ]
    };
    if let Some(bucket) = &dest.gcs_bucket {
        let mut v = head("gcs", bucket);
        if let Some(p) = &dest.gcs_credentials_file {
            v.push(format!(
                "      credentials_file: {}",
                yaml_quote_if_needed(p)
            ));
        }
        Some(v)
    } else if let Some(bucket) = &dest.s3_bucket {
        let mut v = head("s3", bucket);
        if let Some(r) = &dest.s3_region {
            v.push(format!("      region: {}", yaml_quote_if_needed(r)));
        }
        Some(v)
    } else if let Some(az) = &dest.azure {
        let mut v = head("azure", &az.container);
        v.push(format!(
            "      account_name: {}",
            yaml_quote_if_needed(&az.account)
        ));
        v.push(format!("      account_key_env: {AZURE_KEY_ENV}"));
        v.push("      # or `sas_token_env: <VAR>` in its place, for a SAS token".to_string());
        if let Some(e) = &az.endpoint {
            v.push(format!("      endpoint: {}", yaml_quote_if_needed(e)));
        }
        Some(v)
    } else {
        None
    }
}

/// The env var an Azure scaffold names for the account key: the one the `az` CLI reads.
pub(crate) const AZURE_KEY_ENV: &str = "AZURE_STORAGE_KEY";

#[cfg(test)]
mod tests {
    use crate::init::InitYamlDestination;
    use crate::init::yaml_scaffold::destination::export_segment;
    use crate::init::yaml_scaffold::generate_config;
    use crate::init::yaml_scaffold::test_support::{col, make_table};

    /// The `name:` and the destination location of every export a scaffold writes.
    fn names_and_places(yaml: &str) -> Vec<(String, String)> {
        let doc: serde_yaml_ng::Value = serde_yaml_ng::from_str(yaml).expect("the scaffold parses");
        doc["exports"]
            .as_sequence()
            .expect("exports")
            .iter()
            .map(|e| {
                let d = &e["destination"];
                let place = d["prefix"]
                    .as_str()
                    .or(d["path"].as_str())
                    .unwrap_or("")
                    .to_string();
                (e["name"].as_str().unwrap().to_string(), place)
            })
            .collect()
    }

    /// The directory of a table whose name is no path segment is one segment, in a schema of its own too.
    #[test]
    fn a_table_name_with_a_slash_stays_one_directory() {
        for (schema, table) in [("public", "a/b"), ("sales", "a/../b"), ("public", ".a")] {
            let mut info = make_table(vec![col("id", "bigint")]);
            (info.schema, info.table) = (schema.into(), table.into());
            let dest = InitYamlDestination {
                gcs_bucket: Some("b".into()),
                ..Default::default()
            };
            let segment = export_segment(&info, crate::config::SourceType::Postgres);
            assert!(!segment.contains(['/', '.']), "{segment}");
            let url = "postgresql://u@localhost/db";
            let inline = crate::init::SourceProvenance::Inline;
            let yaml = generate_config(&info, url, &inline, &dest, None, None).unwrap();
            let (name, place) = names_and_places(&yaml).remove(0);
            assert_eq!(place, format!("exports/{segment}/"), "{name}");
        }
    }

    /// A batch and a CDC scaffold of one table, on every engine and destination, never share an export name (the state keys a load spec by it) and never put one prefix inside the other (a load lists its prefix recursively).
    #[test]
    fn a_batch_and_a_cdc_scaffold_of_one_table_share_no_name_and_nest_no_prefix() {
        let info = make_table(vec![col("id", "bigint")]);
        let dests = [
            InitYamlDestination::default(),
            InitYamlDestination {
                gcs_bucket: Some("b".into()),
                ..Default::default()
            },
            InitYamlDestination {
                s3_bucket: Some("b".into()),
                ..Default::default()
            },
            InitYamlDestination {
                azure: Some(crate::init::InitAzureTarget {
                    container: "b".into(),
                    account: "a".into(),
                    endpoint: None,
                }),
                ..Default::default()
            },
        ];
        for url in [
            "postgresql://u@localhost/db",
            "mysql://u@localhost/db",
            "sqlserver://u@localhost/db",
            "mongodb://u@localhost/db",
            "oracle://u@localhost:1521/FREEPDB1",
        ] {
            for dest in &dests {
                let render = |mode: Option<&str>| {
                    names_and_places(
                        &generate_config(
                            &info,
                            url,
                            &crate::init::SourceProvenance::Inline,
                            dest,
                            mode,
                            None,
                        )
                        .unwrap(),
                    )
                };
                let batch = render(None);
                let cdc = render(Some("cdc"));
                for (bn, bp) in &batch {
                    for (cn, cp) in &cdc {
                        assert_ne!(bn, cn, "{url}: one name for batch and cdc");
                        let nested = |a: &str, b: &str| {
                            let (a, b) = (a.trim_start_matches("./"), b.trim_start_matches("./"));
                            a.starts_with(b) || b.starts_with(a)
                        };
                        assert!(!nested(bp, cp), "{url}: {bp} and {cp} nest");
                    }
                }
            }
        }
    }

    /// Every bucket kind (`--gcs-bucket`, `--s3-bucket`, `--azure-container`) puts a `-o` CDC scaffold under the file's stem.
    #[test]
    fn every_bucket_kind_puts_a_named_cdc_scaffold_under_its_stem() {
        let info = make_table(vec![col("id", "bigint")]);
        let kinds = [
            InitYamlDestination {
                gcs_bucket: Some("b".into()),
                ..Default::default()
            },
            InitYamlDestination {
                s3_bucket: Some("b".into()),
                ..Default::default()
            },
            InitYamlDestination {
                azure: Some(crate::init::InitAzureTarget {
                    container: "b".into(),
                    account: "a".into(),
                    endpoint: None,
                }),
                ..Default::default()
            },
        ];
        let places: Vec<Vec<String>> = kinds
            .into_iter()
            .map(|dest| {
                let dest = InitYamlDestination {
                    cdc_name_stem: Some("staging".into()),
                    ..dest
                };
                let yaml = generate_config(
                    &info,
                    "postgresql://u@localhost/db",
                    &crate::init::SourceProvenance::Inline,
                    &dest,
                    Some("cdc"),
                    None,
                )
                .unwrap();
                let places: Vec<String> = names_and_places(&yaml)
                    .into_iter()
                    .map(|(_, p)| p)
                    .collect();
                assert!(
                    !places.is_empty() && places.iter().all(|p| p.contains("staging/")),
                    "{places:?} not under the stem:\n{yaml}"
                );
                places
            })
            .collect();
        assert!(
            places.windows(2).all(|w| w[0] == w[1]),
            "one prefix per bucket kind: {places:?}"
        );
    }
}
