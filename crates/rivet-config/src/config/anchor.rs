use crate::config::{credential_file, destination};
use std::path::{Path, PathBuf};

/// The one place a path a config names resolves.
pub(crate) struct Anchor {
    dir: PathBuf,
    cwd: Option<PathBuf>,
}

impl Anchor {
    /// The anchor of the config at `config_path`, or `None` where its directory cannot be told.
    pub(crate) fn of(config_path: &str, cwd: Option<PathBuf>) -> Option<Self> {
        let dir = std::path::absolute(config_path)
            .ok()
            .and_then(|p| p.parent().map(destination::normalized))?;
        Some(Self { dir, cwd })
    }

    /// Anchor `written` beside the config; refuses while only the working directory (where earlier releases read it) holds a file there, so an upgrade never reads another file silently.
    pub(crate) fn file(&self, field: &str, written: &str) -> crate::error::Result<String> {
        let anchored = credential_file::anchor(&self.dir, written);
        let old = self
            .cwd
            .as_ref()
            .filter(|_| !Path::new(written).is_absolute())
            .map(|c| destination::normalized(&c.join(written)));
        if seeded!("url-file-moved-by-the-upgrade", false, true)
            && !Path::new(&anchored).exists()
            && let Some(old) = old.filter(|o| o.exists())
        {
            crate::rivet_bail!(
                crate::error::codes::CONFIG_SECRET_UNSET,
                "{field} '{written}' is relative and now names {anchored} (beside the config), while {} (under the working directory, where earlier releases read it) holds a file and {anchored} holds none: move the file to {anchored}, or make the path absolute",
                old.display()
            );
        }
        Ok(anchored)
    }
}

/// How the config at `config_path` must write `given`, a path read from the working directory `cwd`: as given when both directories are one, else absolute. An empty value names no file, and a `${` in the result is filled in before a path is resolved, so both stay as given.
pub fn named_from(config_path: &str, cwd: &Path, given: &str) -> String {
    if given.trim().is_empty() {
        return given.to_string();
    }
    let from_cwd = credential_file::anchor(cwd, given);
    let beside = Anchor::of(config_path, None).map(|a| credential_file::anchor(&a.dir, given));
    match beside {
        Some(beside) if beside != from_cwd && !from_cwd.contains("${") => from_cwd,
        Some(_) | None => given.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use crate::config::anchor::named_from;
    use std::path::Path;

    /// A path is kept where the config lies in the working directory or the path is absolute, and made absolute everywhere else.
    #[test]
    fn a_path_keeps_naming_its_file_from_a_config_in_another_directory() {
        for (config, given, want) in [
            ("/w/rivet.yaml", "sec/url", "sec/url"),
            ("/w/./rivet.yaml", "sec/url", "sec/url"),
            ("/w/conf/rivet.yaml", "sec/url", "/w/sec/url"),
            ("/w/conf/rivet.yaml", "../url", "/url"),
            ("/w/conf/rivet.yaml", "/etc/url", "/etc/url"),
            ("/w/conf/rivet.yaml", "", ""),
            ("/w/conf/rivet.yaml", " ", " "),
            ("/w/conf/rivet.yaml", "${KEYS}/k.json", "${KEYS}/k.json"),
        ] {
            assert_eq!(named_from(config, Path::new("/w"), given), want, "{config}");
        }
    }
}
