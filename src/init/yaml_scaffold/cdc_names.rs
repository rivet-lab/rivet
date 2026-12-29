//! The names a CDC export takes on the server: its slot, its server id, its identifier.

use crate::init::InitYamlDestination;
use crate::scalar::to_u32;

/// Per-table CDC identifiers, suffixed with a hash of the raw name only where two sanitise to one (case-insensitively).
pub(super) fn unique_cdc_idents(names: &[&str]) -> Vec<String> {
    let base: Vec<String> = names.iter().map(|n| cdc_ident(n)).collect();
    base.iter()
        .zip(names)
        .map(|(b, raw)| {
            let key = b.to_lowercase();
            if base.iter().filter(|o| o.to_lowercase() == key).count() > 1 {
                format!(
                    "{b}_{:08x}",
                    xxhash_rust::xxh3::xxh3_64(raw.as_bytes()) & u64::from(u32::MAX)
                )
            } else {
                b.clone()
            }
        })
        .collect()
}

/// The longest name PostgreSQL keeps for a replication slot.
const SLOT_NAME_MAX: usize = 63;

/// The first `server_id` a scaffold named from an `-o` stem can take.
const SERVER_ID_BASE: u32 = 1_000_000;

/// How many `server_id` values a stem can hash to.
const SERVER_ID_SPAN: u32 = 1_000_000;

/// The default `server_id` of a scaffold without an `-o` stem (stdout).
const SERVER_ID_DEFAULT: u32 = 4271;

/// The `[a-z0-9_]` stem of an output file name (`-o staging.yaml` -> `staging`); `None` when nothing is left.
pub(in crate::init) fn output_stem(path: &str) -> Option<String> {
    let file = std::path::Path::new(path).file_stem()?.to_str()?;
    let stem: String = file
        .chars()
        .map(|c| c.to_ascii_lowercase())
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
        .collect();
    let stem = stem.trim_matches('_').to_string();
    (!stem.is_empty()).then_some(stem)
}

/// The PostgreSQL slot for `ident`: `rivet_<stem>_<ident>`, or `rivet_<ident>` without a stem, lowercase and cut to [`SLOT_NAME_MAX`] bytes (every byte is ASCII after sanitising).
pub(super) fn slot_name(stem: Option<&str>, ident: &str) -> String {
    let ident = cdc_ident(ident).to_lowercase();
    let name = match stem {
        Some(s) => format!("rivet_{s}_{ident}"),
        None => format!("rivet_{ident}"),
    };
    name.chars().take(SLOT_NAME_MAX).collect()
}

/// The MySQL `server_id` of the `ordinal`-th CDC export.
pub(super) fn server_id(stem: Option<&str>, ordinal: usize) -> u32 {
    let first = match stem {
        Some(s) => {
            SERVER_ID_BASE
                + to_u32(xxhash_rust::xxh3::xxh3_64(s.as_bytes()) % u64::from(SERVER_ID_SPAN))
        }
        None => SERVER_ID_DEFAULT,
    };
    first + to_u32(ordinal)
}

/// `, <ONE_PER_CLUSTER>` for a scaffold without an `-o` stem, else nothing.
pub(super) fn per_cluster_note(dest: &InitYamlDestination) -> String {
    if dest.cdc_name_stem.is_some() {
        String::new()
    } else {
        format!(", {ONE_PER_CLUSTER}")
    }
}

/// The comment beside a slot or `server_id` the scaffold wrote without an `-o` stem.
const ONE_PER_CLUSTER: &str = "one per cluster: a second config on this server needs its own";

/// Sanitise a table name into a plain identifier for a checkpoint filename / PostgreSQL slot name (`[A-Za-z0-9_]`).
pub(super) fn cdc_ident(s: &str) -> String {
    s.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use crate::init::yaml_scaffold::cdc_names::{
        SERVER_ID_BASE, SERVER_ID_DEFAULT, SERVER_ID_SPAN, SLOT_NAME_MAX, output_stem, server_id,
        slot_name,
    };
    use crate::init::yaml_scaffold::test_support::{col, make_table, pk};
    use crate::init::yaml_scaffold::{generate_config, generate_schema_config};
    use crate::init::{ColumnInfo, InitYamlDestination, TableInfo};

    /// Per-table CDC scaffolds whose names sanitise to one identifier still load.
    #[test]
    fn per_table_cdc_scaffold_gives_colliding_names_distinct_slots_and_checkpoints() {
        let names = ["Orders", "orders", "ORDERS", "order_items", "plain"];
        for (url, key) in [
            ("postgresql://u:p@localhost/db", "slot: "),
            ("sqlserver://u:p@localhost/db", "checkpoint: "),
        ] {
            let infos: Vec<TableInfo> = names
                .iter()
                .map(|n| TableInfo {
                    cdc_capture_instance: None,
                    hidden: false,
                    cdc_unmineable: None,
                    schema: "sales".into(),
                    table: (*n).into(),
                    ..make_table(vec![col("id", "bigint")])
                })
                .collect();
            let yaml = generate_schema_config(
                &infos,
                url,
                &crate::init::SourceProvenance::Inline,
                "db",
                &InitYamlDestination::default(),
                Some("cdc"),
                None,
            )
            .unwrap();
            crate::config::Config::from_yaml(&yaml)
                .unwrap_or_else(|e| panic!("{url}: generated config refused: {e:#}\n{yaml}"));
            let values = |k: &str| -> Vec<String> {
                yaml.lines()
                    .filter_map(|l| l.trim_start().strip_prefix(k))
                    .map(|v| v.split_whitespace().next().unwrap().to_lowercase())
                    .collect()
            };
            for k in ["checkpoint: ", key] {
                let v = values(k);
                let distinct: std::collections::HashSet<_> = v.iter().collect();
                assert_eq!(v.len(), names.len(), "{k}\n{yaml}");
                assert_eq!(distinct.len(), v.len(), "{k} collides: {v:?}");
            }
            assert!(yaml.contains("checkpoint: ./cdc/plain.ckpt "), "{yaml}");
            let flat: Vec<&str> = yaml.split_whitespace().filter(|w| *w != "#").collect();
            assert!(!flat.join(" ").contains("omit to stream"), "{yaml}");
        }
        let cdc: crate::config::CdcExportConfig = serde_yaml_ng::from_str("{}").unwrap();
        assert!(
            cdc.until_current,
            "omitting until_current keeps the bounded drain"
        );
    }

    #[test]
    fn the_output_stem_is_the_file_name_in_lowercase_letters_digits_and_underscores() {
        assert_eq!(output_stem("staging.yaml").as_deref(), Some("staging"));
        assert_eq!(
            output_stem("/etc/rivet/Prod-EU.v2.yaml").as_deref(),
            Some("prod_eu_v2")
        );
        assert_eq!(output_stem("./--.yaml"), None);
        assert_eq!(output_stem("Café.yaml").as_deref(), Some("caf"));
    }

    #[test]
    fn a_slot_named_from_the_stem_fits_postgres_and_keeps_the_default_without_one() {
        assert_eq!(
            slot_name(Some("staging"), "public_cdc"),
            "rivet_staging_public_cdc"
        );
        assert_eq!(slot_name(None, "public_cdc"), "rivet_public_cdc");
        assert_eq!(slot_name(None, "Orders"), "rivet_orders");
        let long = slot_name(Some(&"s".repeat(80)), "t");
        assert_eq!(long.len(), SLOT_NAME_MAX);
        assert!(
            long.bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        );
    }

    #[test]
    fn a_server_id_from_the_stem_is_stable_inside_its_range_and_counts_up_per_export() {
        assert_eq!(server_id(None, 0), SERVER_ID_DEFAULT);
        assert_eq!(server_id(None, 2), SERVER_ID_DEFAULT + 2);
        let a = server_id(Some("staging"), 0);
        assert_eq!(a, server_id(Some("staging"), 0), "stable");
        assert!(
            (SERVER_ID_BASE..SERVER_ID_BASE + SERVER_ID_SPAN).contains(&a),
            "{a}"
        );
        assert_eq!(server_id(Some("staging"), 1), a + 1);
        assert_ne!(a, server_id(Some("prod"), 0));
    }

    /// `-o staging.yaml` names the stream objects after the file.
    #[test]
    fn a_cdc_scaffold_names_its_slot_and_server_id_from_the_output_file() {
        let info = make_table(vec![col("id", "bigint")]);
        let named = InitYamlDestination {
            cdc_name_stem: Some("staging".into()),
            ..Default::default()
        };
        let render = |url: &str, dest: &InitYamlDestination| {
            generate_config(
                &info,
                url,
                &crate::init::SourceProvenance::Inline,
                dest,
                Some("cdc"),
                None,
            )
            .unwrap()
        };
        let pg = render("postgresql://u@localhost/db", &named);
        assert!(
            pg.contains(&format!(
                "slot: {}",
                slot_name(Some("staging"), &info.table)
            )),
            "{pg}"
        );
        assert!(!pg.contains("one per cluster"), "{pg}");
        let my = render("mysql://u@localhost/db", &named);
        assert!(
            my.contains(&format!("server_id: {}", server_id(Some("staging"), 0))),
            "{my}"
        );
        let stdout = render(
            "postgresql://u@localhost/db",
            &InitYamlDestination::default(),
        );
        assert!(
            stdout.contains(&format!("slot: {}", slot_name(None, &info.table))),
            "{stdout}"
        );
        assert!(stdout.contains("one per cluster"), "{stdout}");
    }

    /// The whole-schema PostgreSQL stream names its one slot after the `-o` stem, and keeps the default `rivet_public_cdc` (marked one per cluster) without one.
    #[test]
    fn a_whole_schema_postgres_stream_names_its_slot_from_the_output_file() {
        let t = |name: &str| TableInfo {
            cdc_capture_instance: None,
            hidden: false,
            cdc_unmineable: None,
            density: None,
            schema: "public".into(),
            table: name.into(),
            row_estimate: 100,
            total_bytes: None,
            columns: vec![pk("id", "bigint")],
        };
        let render = |dest: &InitYamlDestination| {
            generate_schema_config(
                &[t("orders"), t("invoices")],
                "postgresql://rivet:rivet@localhost/app",
                &crate::init::SourceProvenance::Inline,
                "PostgreSQL schema \"public\"",
                dest,
                Some("cdc"),
                None,
            )
            .unwrap()
        };
        let named = render(&InitYamlDestination {
            cdc_name_stem: Some("staging".into()),
            ..Default::default()
        });
        assert!(named.contains("slot: rivet_staging_public_cdc "), "{named}");
        assert!(!named.contains("one per cluster"), "{named}");
        let stdout = render(&InitYamlDestination::default());
        assert!(stdout.contains("slot: rivet_public_cdc "), "{stdout}");
        assert!(stdout.contains("one per cluster"), "{stdout}");
    }

    /// PostgreSQL accepts only lowercase letters, digits and `_` in a slot name.
    #[test]
    fn a_mixed_case_table_scaffolds_a_lowercase_slot() {
        let info = TableInfo {
            cdc_capture_instance: None,
            hidden: false,
            cdc_unmineable: None,
            density: None,
            schema: "sales".into(),
            table: "Orders".into(),
            row_estimate: 100,
            total_bytes: None,
            columns: vec![ColumnInfo {
                is_primary_key: true,
                ..col("id", "bigint")
            }],
        };
        let yaml = generate_config(
            &info,
            "postgresql://rivet:rivet@localhost/app",
            &crate::init::SourceProvenance::Inline,
            &InitYamlDestination::default(),
            Some("cdc"),
            None,
        )
        .unwrap();
        assert!(
            yaml.contains("slot: rivet_orders") && !yaml.contains("rivet_Orders"),
            "{yaml}"
        );
    }
}
