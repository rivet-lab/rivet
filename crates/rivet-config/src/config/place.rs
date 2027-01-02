//! Where an export's output lands, and when two places are one.

use std::path::{Component, Path, PathBuf};

use crate::config::cdc::cdc_captured_tables;
use crate::config::destination::{DestinationConfig, Placeholder, normalized};
use crate::config::unit_name::{family_of, partition_label};
use crate::config::{ExportConfig, ExportMode};

/// The destination `written` with the tokens that stand for the export's name replaced by `name`.
pub fn named_place(written: &str, name: &str) -> String {
    [Placeholder::Export, Placeholder::Table]
        .iter()
        .fold(written.to_string(), |place, p| {
            place.replace(p.token(), name)
        })
}

/// Where a stream delivers to `to`, told from a place of the same name in another store: the endpoint and the account it names come first, in brackets.
pub fn stream_place(to: &DestinationConfig) -> String {
    let store = [&to.endpoint, &to.account_name].map(|part| part.as_deref().unwrap_or_default());
    let store = store.join(" ");
    match seeded!(
        "cdc-one-bucket-name-in-two-stores-is-one-place",
        "",
        store.trim()
    ) {
        "" => to.state_key(),
        store => format!("[{store}] {}", to.state_key()),
    }
}

/// The stream place `place` without the store it names, as release 0.35 kept it.
pub fn in_any_store(place: &str) -> &str {
    let named = place.strip_prefix('[').and_then(|at| at.split_once("] "));
    named.map_or(place, |(_, within)| within)
}

/// Whether what `export` delivered to `was` lies where it delivers at `now`: the same destination as written, or one a run of `now` resolves to.
pub fn continues_at(was: &str, now: &str, export: &str) -> bool {
    [export, family_of(export)].iter().any(|name| {
        let (was, now) = (named_place(was, name), named_place(now, name));
        was == now || resolves_to(&now, &was) || anchored_at(&was, &now)
    })
}

/// Whether `text` is a day as `{date}` spells it.
fn is_day(text: &str) -> bool {
    chrono::NaiveDate::parse_from_str(text, "%Y-%m-%d").is_ok_and(|day| day.to_string() == text)
}

/// Whether `text` is `template` with a day in the place of each `{date}`.
fn resolves_to(template: &str, text: &str) -> bool {
    let mut around = template.split(Placeholder::Date.token());
    let rest = around.next().and_then(|first| text.strip_prefix(first));
    around
        .try_fold(rest, |rest, literal| {
            let (day, tail) = rest?.split_at_checked("YYYY-MM-DD".len())?;
            is_day(day).then(|| tail.strip_prefix(literal))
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

/// Where the runs of one export put their manifests under a local destination, its first placeholder splitting it in two.
pub(crate) struct Layout<'a> {
    export: &'a ExportConfig,
    /// The directory above the first component that still names more than one.
    pub(crate) root: PathBuf,
    below: Vec<String>,
}

impl<'a> Layout<'a> {
    /// The layout of `export` at the destination `path`.
    pub(crate) fn of(path: &Path, export: &'a ExportConfig) -> Self {
        let named = match export.partition_by {
            Some(_) => path.to_path_buf(),
            None => PathBuf::from(named_place(&path.to_string_lossy(), &export.name)),
        };
        let path = normalized(&named);
        let literal = |c: &Component<'_>| !c.as_os_str().to_string_lossy().contains('{');
        let root: PathBuf = path.components().take_while(literal).collect();
        let below = path
            .components()
            .skip_while(literal)
            .map(|c| c.as_os_str().to_string_lossy().into_owned())
            .collect();
        Self {
            export,
            root,
            below,
        }
    }

    /// Whether a manifest of the export lies where this layout puts one.
    pub(crate) fn holds(&self) -> bool {
        self.holds_under(&self.root, &self.below)
    }

    /// Whether a manifest of the export lies where the components `below` lead from `dir`; only a directory a component can name is entered.
    fn holds_under(&self, dir: &Path, below: &[String]) -> bool {
        match below {
            [] => self.units().any(|unit| wrote(self.export, &dir.join(unit))),
            [literal, rest @ ..] if !literal.contains('{') => {
                self.holds_under(&dir.join(literal), rest)
            }
            [template, rest @ ..] => {
                let entries = std::fs::read_dir(dir).into_iter().flatten().flatten();
                entries
                    .filter(|entry| self.leads(template, &entry.file_name().to_string_lossy()))
                    .any(|entry| self.holds_under(&entry.path(), rest))
            }
        }
    }

    /// Whether `entry` is a directory the component `template` can name: by its text up to the first token a partition fills, and by the day at the first `{date}`.
    fn leads(&self, template: &str, entry: &str) -> bool {
        let Some(column) = &self.export.partition_by else {
            return resolves_to(template, entry);
        };
        let named = named_place(template, &format!("{}__{{", self.export.name))
            .replace("{partition}", &format!("{column}={{"));
        let (head, tail) = named.split_once('{').unwrap_or((&named, ""));
        entry
            .strip_prefix(head)
            .is_some_and(|rest| !tail.starts_with("date}") || rest.get(..10).is_some_and(is_day))
    }

    /// The directories under a destination a run of the export writes a manifest in: itself and, for a capture, those of its tables and of their first reads.
    fn units(&self) -> impl Iterator<Item = PathBuf> {
        let captured = (self.export.mode == ExportMode::Cdc).then(|| {
            let tables = cdc_captured_tables(self.export).into_iter();
            std::iter::once(PathBuf::new()).chain(tables.map(PathBuf::from))
        });
        let first_reads = captured.into_iter().flatten();
        std::iter::once(PathBuf::new())
            .chain(first_reads.flat_map(|unit| [unit.join("snapshot"), unit]))
    }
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
