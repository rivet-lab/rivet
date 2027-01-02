//! The mark that tells the streams of several hosts apart in a state they share: a file beside the checkpoint the config names, on the disk of each.

use std::cell::RefCell;
use std::path::{Path, PathBuf};

use crate::error::Result;
use crate::source::cdc::Position;
use crate::source::cdc::checkpoint_identity::checkpoint_invalid;
use crate::state::{CdcPositionRow, CdcPositions, CdcStream};
use rivet_core::facade::change_order::stands_before;

/// What the name of a mark adds to that of the checkpoint.
const MARK: &str = ".stream";

/// The mark of one stream; it holds an id and no position: a random part, `:` and where the mark was made.
pub(crate) struct StreamMark(PathBuf);

impl StreamMark {
    /// The mark beside `checkpoint`.
    pub(crate) fn beside(checkpoint: &Path) -> Self {
        let mut name = checkpoint.as_os_str().to_os_string();
        name.push(MARK);
        Self(name.into())
    }

    /// Where it lies.
    pub(crate) fn file(&self) -> &Path {
        &self.0
    }

    /// The id it holds, `None` where there is no mark yet.
    pub(crate) fn id(&self) -> Result<Option<String>> {
        let Some(held) = Position::load(&self.0)? else {
            return Ok(None);
        };
        let id = held.json()["stream"].as_str().filter(|id| !id.is_empty());
        id.map(|id| Some(id.to_string())).ok_or_else(|| {
            checkpoint_invalid(format!(
                "the file '{}', which tells the stream of this host from those of others that \
                 share the state DB, holds no id. Put back the file that was there",
                self.0.display()
            ))
        })
    }

    /// An id no other mark holds.
    fn new_id(&self) -> String {
        let made_at = std::path::absolute(&self.0);
        let made_at = made_at.as_deref().unwrap_or(&self.0).display();
        seeded!(
            "cdc-values-of-several-hosts-take-turns",
            format!("{}:/", uuid::Uuid::nil()),
            format!("{}:{made_at}", uuid::Uuid::new_v4())
        )
    }

    /// Where the mark that holds `id` was made; `None` for what is no id, as the path a state file that was copied here kept its stream by.
    fn made_at(id: &str) -> Option<Self> {
        let (random, at) = id.split_at_checked(uuid::fmt::Hyphenated::LENGTH)?;
        uuid::Uuid::parse_str(random).ok()?;
        at.strip_prefix(':').map(|at| Self(at.into()))
    }

    /// Whether a mark may hold `id`.
    pub(crate) fn is_id(id: &str) -> bool {
        Self::made_at(id).is_some()
    }

    /// Whether `id` is of a mark that does not lie where it was made, so another disk may hold it.
    pub(crate) fn is_elsewhere(id: &str) -> bool {
        let held = |mark: Self| mark.id().ok().flatten();
        Self::made_at(id).is_some_and(|mark| held(mark).as_deref() != Some(id))
    }

    /// Leave the mark with `id`, else with the one it holds or a new one; the id it holds then.
    pub(crate) fn keep(&self, id: Option<&str>) -> Result<String> {
        let held = self.id()?;
        if let Some(held) = held.filter(|held| id.is_none_or(|id| id == held)) {
            return Ok(held);
        }
        let id = id.map_or_else(|| self.new_id(), String::from);
        Position::new(serde_json::json!({ "stream": id })).save(&self.0)?;
        Ok(id)
    }
}

/// A stream with what tells it from the streams of other hosts that share the state.
pub(crate) struct MarkedStream {
    /// The stream as it was named when this was made; [`Self::now`] is it now.
    pub(crate) named: CdcStream,
    pub(crate) mark: Option<StreamMark>,
    /// The position this process wrote last, and the stream as it was named then.
    pub(crate) written: RefCell<Option<(CdcStream, Position)>>,
}

impl MarkedStream {
    /// The stream as the state names it now: a mark an earlier step of the run left is its.
    pub(crate) fn now(&self) -> CdcStream {
        let mut stream = self.named.clone();
        if let Some(mark) = &self.mark {
            stream.checkpoint = mark.id().ok().flatten().unwrap_or_default();
        }
        stream
    }

    /// Move the position this process wrote last on to `position`, by one statement; `false` where it wrote none, would go back or no longer finds it there.
    pub(crate) fn move_on(
        &self,
        rows: &CdcPositions<'_>,
        config: &str,
        position: &Position,
    ) -> Result<bool> {
        let mut written = self.written.borrow_mut();
        let Some((stream, was)) = written.as_mut() else {
            return Ok(false);
        };
        let (from, to) = (was.json(), position.json());
        if stands_before(to, from)
            || *stream != self.now()
            || !rows.move_on(stream, config, &from.to_string(), &to.to_string())?
        {
            return Ok(false);
        }
        *was = position.clone();
        Ok(true)
    }

    /// The stream as the state is to name it from now on: under the mark it has, else under that of `own`, the row it takes over, else under a new one.
    pub(crate) fn marked(&self, own: Option<&CdcPositionRow>) -> Result<CdcStream> {
        let mut stream = self.now();
        if let Some(mark) = &self.mark {
            let of_own = own.map(|own| own.stream.checkpoint.as_str());
            stream.checkpoint = mark.keep(of_own.filter(|id| StreamMark::is_id(id)))?;
        }
        Ok(stream)
    }

    /// Whether `row` is what the checkpoint this config names holds.
    pub(crate) fn keeps_at_the_checkpoint_of(&self, row: &CdcPositionRow) -> bool {
        let now = self.now().checkpoint;
        !now.is_empty() && row.stream.checkpoint == now
    }

    /// Refuse to go on from `rows` where one carries the mark of another disk: it may be the stream of another host, and the changes that one read are missing here.
    pub(crate) fn refuse_another_disk(&self, rows: &[CdcPositionRow]) -> Result<()> {
        let elsewhere = |row: &&CdcPositionRow| StreamMark::is_elsewhere(&row.stream.checkpoint);
        let (Some(mark), Some(row)) = (&self.mark, rows.iter().find(elsewhere)) else {
            return Ok(());
        };
        if seeded!("cdc-position-of-another-disk-taken", true, false) {
            return Ok(());
        }
        Err(checkpoint_invalid(format!(
            "cdc: this host keeps no position of export '{}', and the state DB, which several hosts \
             may share, holds one a stream of export '{}' left that read the same and wrote to {}. \
             The file '{}' tells such streams apart, and there is none here: that one may be of another \
             host, and this one would skip the changes it read. Nothing was read. If this is \
             another host, give its export a name of its own. If it is that \
             stream, put the file back and keep its folder between runs, or take `checkpoint:` out \
             of the config. To start a new stream here from the current position, run `rivet state \
             reset` for the export",
            self.named.export,
            row.stream.export,
            row.stream.destination,
            mark.file().display()
        )))
    }

    /// The stream as a message names it.
    pub(crate) fn in_the_state(&self) -> String {
        format!("export {} in the state DB", self.named.export)
    }
}
