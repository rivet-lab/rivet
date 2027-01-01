//! Where a change stream keeps its position.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use crate::error::Result;
use crate::source::cdc::Position;
use rivet_core::facade::change_order::stands_before;

/// The one place a change stream reads its position from and writes it to.
pub trait PositionStore {
    /// The position the stream goes on from, `None` on a first run.
    fn load(&self) -> Result<Option<Position>>;

    /// Keep `position` unless the one kept stands past it in the same log: a position never goes back.
    fn save(&self, position: &Position) -> Result<()> {
        let goes_back = |kept: Position| stands_before(position.json(), kept.json());
        if seeded!(
            "a-kept-cdc-position-goes-back",
            false,
            self.load()?.is_some_and(goes_back)
        ) {
            log::debug!(
                "cdc: {} already stands past {}",
                self.place(),
                position.json()
            );
            return Ok(());
        }
        self.write(position)
    }

    /// Write `position` over the one kept, so that it is read back whatever stops this process or this machine next; [`PositionStore::save`] is its only caller outside a store.
    fn write(&self, position: &Position) -> Result<()>;

    /// The place, as a message names it.
    fn place(&self) -> String;
}

/// A position kept in a file of its own, as `rivet cdc --checkpoint` keeps it and as releases before 0.36 kept every stream's.
#[derive(Debug, Clone)]
pub struct CheckpointFile(pub PathBuf);

impl PositionStore for CheckpointFile {
    fn load(&self) -> Result<Option<Position>> {
        Position::load(&self.0)
    }

    fn write(&self, position: &Position) -> Result<()> {
        position.save(&self.0)
    }

    fn place(&self) -> String {
        self.0.display().to_string()
    }
}

/// The [`PositionStore`] an open stream holds for as long as it reads.
#[derive(Clone)]
pub struct KeptPosition(Arc<Mutex<dyn PositionStore + Send>>);

impl KeptPosition {
    /// The position kept in `store`.
    pub fn in_store(store: impl PositionStore + Send + 'static) -> Self {
        Self(Arc::new(Mutex::new(store)))
    }

    /// The position kept in the file at `path`.
    pub fn in_file(path: PathBuf) -> Self {
        Self::in_store(CheckpointFile(path))
    }

    /// The store, for this thread alone.
    fn store(&self) -> std::sync::MutexGuard<'_, dyn PositionStore + Send + 'static> {
        self.0.lock().unwrap_or_else(|p| p.into_inner())
    }
}

impl PositionStore for KeptPosition {
    fn load(&self) -> Result<Option<Position>> {
        self.store().load()
    }

    fn write(&self, position: &Position) -> Result<()> {
        self.store().write(position)
    }

    fn place(&self) -> String {
        self.store().place()
    }
}

impl std::fmt::Debug for KeptPosition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "KeptPosition({})", self.place())
    }
}

#[cfg(test)]
mod tests {
    use crate::source::cdc::Position;
    use crate::source::cdc::position_store::{CheckpointFile, KeptPosition, PositionStore};

    /// A file store holds nothing until it is written, and every clone of a kept one reads what another wrote.
    #[test]
    fn a_kept_position_is_one_place_however_often_it_is_cloned() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("new/c.ckpt");
        let kept = KeptPosition::in_store(CheckpointFile(file.clone()));
        assert_eq!(kept.load().unwrap(), None);
        let at = Position::new(serde_json::json!({ "lsn": "0/10" }));
        kept.clone().save(&at).unwrap();
        assert_eq!(kept.load().unwrap(), Some(at.clone()));
        assert_eq!(CheckpointFile(file.clone()).load().unwrap(), Some(at));
        assert_eq!(
            format!("{kept:?}"),
            format!("KeptPosition({})", file.display())
        );
    }

    /// On every engine a store keeps the later of two positions of one log, and takes an earlier place of another log.
    #[test]
    fn a_kept_position_never_goes_back() {
        use serde_json::json;
        for (kept, back, on) in [
            (
                json!({"lsn": "0/20"}),
                json!({"lsn": "0/1F"}),
                json!({"lsn": "0/21"}),
            ),
            (
                json!({"lsn": "0000002a000001f80003"}),
                json!({"lsn": "00000029000001f80003"}),
                json!({"lsn": "0000002b000001f80003"}),
            ),
            (
                json!({"file": "b.000002", "pos": 4, "server_uuid": "u"}),
                json!({"file": "b.000001", "pos": 9, "server_uuid": "u"}),
                json!({"file": "b.000001", "pos": 9, "server_uuid": "v"}),
            ),
            (
                json!({"low_water": "9", "commit_scn": "100", "resetlogs_change": "1"}),
                json!({"low_water": "9", "commit_scn": "99", "resetlogs_change": "1"}),
                json!({"low_water": "9", "commit_scn": "99", "resetlogs_change": "2"}),
            ),
            (
                json!({"_data": "8265", "ct": 7, "ord": 1}),
                json!({"_data": "8264", "ct": 8, "ord": 0}),
                json!({"_data": "8266"}),
            ),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let store = KeptPosition::in_file(dir.path().join("c.ckpt"));
            let [kept, back, on] = [kept, back, on].map(Position::new);
            store.save(&kept).unwrap();
            store.save(&back).unwrap();
            assert_eq!(store.load().unwrap(), Some(kept));
            store.save(&on).unwrap();
            assert_eq!(store.load().unwrap(), Some(on));
        }
    }
}
