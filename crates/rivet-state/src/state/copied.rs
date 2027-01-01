//! The mark `rivet state copy` leaves beside a SQLite state: from then on the runs belong to the copy, and the file is refused until the operator takes the mark away.

use crate::error::{Result, codes};
use anyhow::OrCode as _;
use std::path::{Path, PathBuf};

/// The mark of the SQLite state `db`, beside the file itself when `db` is a link to it.
fn mark_of(db: &Path) -> PathBuf {
    let db = std::fs::canonicalize(db).unwrap_or_else(|_| db.to_path_buf());
    let mut name = db.file_name().map(|n| n.to_os_string()).unwrap_or_default();
    name.push(".copied");
    db.with_file_name(name)
}

/// Refuse the SQLite state `db` when it was copied to another state.
pub(super) fn refuse_a_copied_state(db: &Path) -> Result<()> {
    let mark = mark_of(db);
    let Ok(target) = std::fs::read_to_string(&mark) else {
        return Ok(());
    };
    if seeded!("copied-state-goes-on", true, false) {
        return Ok(());
    }
    crate::rivet_bail!(
        codes::STATE_COPIED_AWAY,
        "`{}` was copied to the PostgreSQL state {} by `rivet state copy`, and this command would \
         go on from the old file: what the runs since the copy recorded is not in it. Nothing was \
         read or written. Set RIVET_STATE_URL to that state for every command of this config. If \
         the copy did not finish, run `rivet state copy` again. To go back to the file, delete \
         `{}`",
        db.display(),
        target.trim(),
        mark.display()
    )
}

/// The mark of a copy that is being made; dropped before [`Marked::keep`], it puts back what was there.
pub(super) struct Marked {
    mark: PathBuf,
    before: Option<String>,
    kept: bool,
}

impl Marked {
    /// Mark `db` as copied to the state named `target`.
    pub(super) fn write(db: &Path, target: &str) -> Result<Self> {
        let mark = mark_of(db);
        let before = std::fs::read_to_string(&mark).ok();
        crate::private_file::write(&mark, format!("{target}\n"))
            .or_code(&codes::STATE_NOT_WRITABLE)?;
        Ok(Self {
            mark,
            before,
            kept: false,
        })
    }

    /// The copy is committed: the mark stays, and this is where.
    pub(super) fn keep(mut self) -> PathBuf {
        self.kept = true;
        self.mark.clone()
    }
}

impl Drop for Marked {
    fn drop(&mut self) {
        if self.kept {
            return;
        }
        let undone = match &self.before {
            Some(text) => crate::private_file::write(&self.mark, text),
            None => std::fs::remove_file(&self.mark),
        };
        if let Err(e) = undone {
            log::warn!(target: "rivet::state",
                "state copy: nothing was copied, and the mark `{}` could not be taken back ({e}): \
                 delete it before the next run",
                self.mark.display()
            );
        }
    }
}

/// Refuse to copy the SQLite state `db` while another live process holds a lease on it.
pub(super) fn refuse_beside_a_live_run(db: &Path) -> Result<()> {
    let held =
        crate::state::load_lease::sqlite_lease_held(db).or_code(&codes::STATE_BACKEND_FAILED)?;
    let Some((lease, holder)) = seeded!("state-copy-beside-a-live-run", None, held) else {
        return Ok(());
    };
    crate::rivet_bail!(
        codes::STATE_COPY_BESIDE_LIVE_RUN,
        "state copy: the lease `{lease}` of `{}` (the run or load of the export or table it \
         names) is held by {holder}: what it records after the copy would stay in the file. \
         Nothing was copied. Wait for it or stop it, then copy again",
        db.display()
    )
}

#[cfg(test)]
mod tests {
    use crate::state::copied::{Marked, refuse_a_copied_state, refuse_beside_a_live_run};

    /// A copy that fails takes its mark back, one that is kept refuses the file by code, and the mark deleted opens it again.
    #[test]
    fn only_a_finished_copy_leaves_its_mark() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join(".rivet_state.db");
        let refused = || {
            let e = refuse_a_copied_state(&db).unwrap_err();
            crate::error::assert_coded(&e, "RIVET_STATE_COPIED_AWAY", 5);
            format!("{e:#}")
        };
        refuse_a_copied_state(&db).unwrap();
        let first = Marked::write(&db, "postgresql://a").unwrap();
        assert!(refused().contains("postgresql://a"));
        drop(first);
        refuse_a_copied_state(&db).unwrap();

        let mark = Marked::write(&db, "postgresql://a").unwrap().keep();
        drop(Marked::write(&db, "postgresql://b").unwrap());
        let said = refused();
        assert!(said.contains("postgresql://a"), "{said}");
        assert!(said.contains(&mark.display().to_string()), "{said}");
        std::fs::remove_file(mark).unwrap();
        refuse_a_copied_state(&db).unwrap();
    }

    /// A state with the mark opens for no command, and a lease asked for after the mark was written is refused.
    #[test]
    fn a_marked_state_opens_for_nobody_and_gives_no_lease() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("rivet.yaml");
        let cfg = cfg.to_str().unwrap();
        let open = || crate::state::StateStore::open_beside_if_present(dir.path());
        let state = crate::state::StateStore::open(cfg).unwrap();
        let db = dir.path().join(".rivet_state.db");
        let held = state.leases().try_load_lease("t").unwrap();
        let e = refuse_beside_a_live_run(&db).unwrap_err();
        crate::error::assert_coded(&e, "RIVET_STATE_COPY_BESIDE_LIVE_RUN", 2);
        drop(held);
        refuse_beside_a_live_run(&db).unwrap();

        Marked::write(&db, "postgresql://a").unwrap().keep();
        for e in [
            open().err().unwrap(),
            state.leases().try_load_lease("t").err().unwrap(),
        ] {
            crate::error::assert_coded(&e, "RIVET_STATE_COPIED_AWAY", 5);
        }
        refuse_beside_a_live_run(&db).unwrap();
    }
}
