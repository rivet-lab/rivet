//! What an export may be called: the one rule a config is judged by and a generated config is written by.

use crate::config::{MAX_NAME_BYTES, is_filename_safe_name};

/// Whether `name` can name an export: a path segment of its own, every character of which a reader sees.
pub(super) fn is_export_name(name: &str) -> bool {
    is_filename_safe_name(name) && name.trim() == name && !name.contains(char::is_control)
}

/// The export name for `table`: the table's own when it can name an export, else its letters and digits with a hash of the whole name, so no two tables share one.
pub fn export_name_for(table: &str) -> String {
    if is_export_name(table) {
        return table.to_string();
    }
    let hash = xxhash_rust::xxh3::xxh3_64(table.as_bytes()) & u64::from(u32::MAX);
    let tail = format!("_{hash:08x}");
    let mut name = String::new();
    for c in table.chars() {
        if name.len() + c.len_utf8() + tail.len() > MAX_NAME_BYTES {
            break;
        }
        name.push(if c.is_alphanumeric() { c } else { '_' });
    }
    name + &tail
}

#[cfg(test)]
mod tests {
    use crate::config::export_name::{export_name_for, is_export_name};

    /// A table whose name can name an export lends it unchanged.
    #[test]
    fn a_name_that_fits_is_kept() {
        let longest = "q".repeat(200);
        for name in [
            "orders",
            "Order Details",
            "v2-2024",
            "a.b",
            "\u{441}",
            &longest,
        ] {
            assert!(is_export_name(name), "{name:?}");
            assert_eq!(export_name_for(name), name);
        }
    }

    /// Every other name becomes one the rule accepts, and two tables never become one export.
    #[test]
    fn a_name_that_does_not_fit_becomes_one_that_does() {
        let wide = "\u{441}".repeat(128);
        let wider = format!("{wide}x");
        let names = [
            "",
            " ",
            "s ",
            " s",
            "s\nt",
            "s\tt",
            "s_t\u{7f}",
            "a/b",
            "a\\b",
            "a..b",
            ".a",
            "/a",
            "a\0b",
            "\u{a0}s",
            &wide,
            &wider,
        ];
        let made: Vec<String> = names.iter().map(|n| export_name_for(n)).collect();
        for (name, made) in names.iter().zip(&made) {
            assert!(!is_export_name(name), "{name:?}");
            assert!(is_export_name(made), "{name:?} became {made:?}");
        }
        let distinct: std::collections::BTreeSet<_> = made.iter().collect();
        assert_eq!(distinct.len(), names.len(), "{made:?}");
        assert!(export_name_for("a/b").starts_with("a_b_"));
        assert_eq!(export_name_for(&wide).len(), 199);
        assert_eq!(export_name_for(&"/".repeat(300)).len(), 200);
    }
}
