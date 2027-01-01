//! Where an export's output lands, and when two places are one.

use std::path::{Component, Path, PathBuf};

use crate::config::ExportConfig;
use crate::config::destination::{Placeholder, normalized};
use crate::config::unit_name::{family_of, partition_label};

/// How many directories below the one a destination names a capture writes: `<table>/snapshot`.
const BELOW_A_DESTINATION: usize = 2;

/// The destination `written` with the tokens that stand for the export's name replaced by `name`.
pub fn named_place(written: &str, name: &str) -> String {
    [Placeholder::Export, Placeholder::Table]
        .iter()
        .fold(written.to_string(), |place, p| {
            place.replace(p.token(), name)
        })
}

/// Whether what `export` delivered to `was` lies where it delivers at `now`: the same destination as written, or one a run of `now` resolves to.
pub fn continues_at(was: &str, now: &str, export: &str) -> bool {
    [export, family_of(export)].iter().any(|name| {
        let (was, now) = (named_place(was, name), named_place(now, name));
        was == now || resolves_to(&now, &was) || anchored_at(&was, &now)
    })
}

/// Whether `text` is `template` with a day in the place of each `{date}`.
fn resolves_to(template: &str, text: &str) -> bool {
    let mut around = template.split(Placeholder::Date.token());
    let rest = around.next().and_then(|first| text.strip_prefix(first));
    around
        .try_fold(rest, |rest, literal| {
            let (day, tail) = rest?.split_at_checked("YYYY-MM-DD".len())?;
            let parsed = chrono::NaiveDate::parse_from_str(day, "%Y-%m-%d").ok()?;
            (parsed.to_string() == day).then(|| tail.strip_prefix(literal))
        })
        .flatten()
        .is_some_and(str::is_empty)
}

/// Whether `written` is the working-directory-relative `file://` URI a run before 0.32 recorded and `anchored` the same destination beside the config.
fn anchored_at(written: &str, anchored: &str) -> bool {
    let path = |uri: &str| uri.strip_prefix("file://").map(PathBuf::from);
    let (Some(written), Some(anchored)) = (path(written), path(anchored)) else {
        return false;
    };
    let tail: PathBuf = written
        .components()
        .skip_while(|c| *c == Component::CurDir)
        .collect();
    let depth = tail.components().count();
    let Some(above) = anchored.components().count().checked_sub(depth) else {
        return false;
    };
    let end: PathBuf = anchored.components().skip(above).collect();
    !written.is_absolute()
        && anchored.is_absolute()
        && depth > 0
        && (end == tail || resolves_to(&end.to_string_lossy(), &tail.to_string_lossy()))
}

/// A local destination split at its first component with a placeholder: the directory above it and the components from it on.
pub(crate) struct Layout {
    pub(crate) root: PathBuf,
    below: Vec<String>,
}

impl Layout {
    /// The layout of the destination `path`.
    pub(crate) fn of(path: &Path) -> Self {
        let path = normalized(path);
        let literal = |c: &Component<'_>| !c.as_os_str().to_string_lossy().contains('{');
        let root: PathBuf = path.components().take_while(literal).collect();
        let below = path
            .components()
            .skip_while(literal)
            .map(|c| c.as_os_str().to_string_lossy().into_owned())
            .collect();
        Self { root, below }
    }

    /// Whether a manifest of `export` lies where this layout puts one.
    pub(crate) fn holds(&self, export: &ExportConfig) -> bool {
        holds(&self.root, &self.below, BELOW_A_DESTINATION, export)
    }
}

/// Whether `dir`, or a directory the components `below` lead to, or one up to `deeper` levels under those, holds a manifest of `export`.
fn holds(dir: &Path, below: &[String], deeper: usize, export: &ExportConfig) -> bool {
    let (below, deeper) = match below {
        [] if wrote(export, dir) => return true,
        [] if deeper == 0 => return false,
        [] => (below, deeper - 1),
        [literal, rest @ ..] if !literal.contains('{') => {
            return holds(&dir.join(literal), rest, deeper, export);
        }
        [_, rest @ ..] => (rest, deeper),
    };
    let entries = std::fs::read_dir(dir).into_iter().flatten().flatten();
    entries
        .map(|entry| entry.path())
        .any(|sub| sub.is_dir() && holds(&sub, below, deeper, export))
}

/// Whether the `manifest.json` in `dir` is of a run of `export`: of the export itself, a table it captures, a split unit or a partition.
fn wrote(export: &ExportConfig, dir: &Path) -> bool {
    let manifest = std::fs::read(dir.join("manifest.json"))
        .ok()
        .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok());
    let text = |field: &str| {
        let value = manifest.as_ref()?.get(field)?.as_str()?;
        Some(value).filter(|v| !v.is_empty())
    };
    let family = text("export_family").or_else(|| text("export_name").map(family_of));
    family.is_some_and(|family| {
        family == export.name
            || export.partition_by.is_some() && partition_label(&export.name, family).is_some()
    })
}

#[cfg(test)]
mod tests {
    use crate::config::place::continues_at;

    #[test]
    fn a_destination_continues_where_its_own_placeholders_lead_and_nowhere_else() {
        let dated = "s3://b/{date}/{export}/";
        for (was, now) in [
            (dated, dated),
            ("s3://b/2026-10-08/orders/", dated),
            ("s3://b/{date}/orders/", dated),
            (dated, "s3://b/{date}/{table}/"),
            ("s3://b/2026-10-08-2026-10-09", "s3://b/{date}-{date}"),
            ("file://./out/orders/", "file:///etc/rivet/out/orders"),
            ("file://out/2026-10-08", "file:///etc/rivet/out/{date}"),
            ("file://out/{date}", "file:///etc/rivet/out/{date}"),
        ] {
            assert!(continues_at(was, now, "orders"), "{was} at {now}");
        }
        for (was, now) in [
            (dated, "s3://b/fixed/orders/"),
            (dated, "s3://b/2026-10-08/orders/"),
            ("s3://b/fixed/orders/", dated),
            ("s3://b/2026-1-8/orders/", dated),
            ("s3://b/2026-02-30/orders/", dated),
            ("s3://b/2026-10-08/items/", dated),
            ("s3://b/2026-10-08/orders", dated),
            ("s3://b/2026-10-08/orders/x", dated),
            ("s3://c/2026-10-08/orders/", dated),
            ("s3://b/2026-10-0\u{e9}/orders/", dated),
            ("s3://b/r1/", "s3://b/{run_id}/"),
            ("file://./out/orders", "file:///etc/rivet/out/items"),
            ("file:///srv/out", "file:///etc/rivet/out"),
            ("file://.", "file:///etc/rivet"),
            ("file://a/b/c", "file:///c"),
            ("file://out", "file://x/out"),
            ("s3://b/out", "file:///etc/rivet/out"),
        ] {
            assert!(!continues_at(was, now, "orders"), "{was} at {now}");
        }
    }

    /// A split unit and a capture's first read resolve `{export}` to the export they are of.
    #[test]
    fn a_unit_delivers_where_its_export_does() {
        for unit in ["orders#2", "orders__snapshot_items", "orders"] {
            assert!(
                continues_at("s3://b/orders/", "s3://b/{export}/", unit),
                "{unit}"
            );
        }
        assert!(!continues_at(
            "s3://b/orders/",
            "s3://b/{export}/",
            "orders__2026-01"
        ));
    }
}
