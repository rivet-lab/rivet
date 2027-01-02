//! What one read of a change stream gives, and the position it lets the run keep.

use crate::error::Result;
use crate::source::cdc::{ChangeEvent, Position};

/// A position everything captured before it is delivered at; the only thing a [`PositionStore`](crate::source::cdc::PositionStore) keeps, built by the name of what makes it true.
#[must_use = "a position nobody keeps is read again"]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadTo(Position);

impl ReadTo {
    /// The end of the log a stream read up to: it handed out every captured change before it.
    pub fn end_of_log(at: Position) -> Self {
        Self(at)
    }

    /// A commit whose changes are all delivered.
    pub fn delivered(at: Position) -> Self {
        Self(at)
    }

    /// Where the log stood when a stream was set up, before its first change.
    pub fn anchor(at: Position) -> Self {
        Self(at)
    }

    /// A position kept before, written again in another place or form.
    pub fn kept(at: Position) -> Self {
        Self(at)
    }

    /// The position itself.
    pub fn position(&self) -> &Position {
        &self.0
    }

    /// The same place in the log with what `with` adds to it.
    pub(crate) fn map(self, with: impl FnOnce(&Position) -> Position) -> Self {
        Self(with(&self.0))
    }
}

/// How a stream that hands out nothing more ended.
#[must_use = "an end nobody reads leaves the position behind"]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamEnd {
    /// It read the log up to here and left no captured change behind.
    ReadTo(ReadTo),
    /// The position stays at the last commit delivered, for the reason named.
    AtLastCommit(&'static str),
}

/// What one read of a change stream gives.
#[must_use = "a change nobody takes is lost"]
pub enum Next<'s> {
    /// The next change.
    Change(Box<ChangeEvent>),
    /// The stream stays up and waits for more log.
    Paused(&'s mut dyn Waiting),
    /// The stream hands out nothing more before it is acknowledged.
    Ended(StreamEnd),
}

impl std::fmt::Debug for Next<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Change(ev) => f.debug_tuple("Change").field(ev).finish(),
            Self::Paused(wait) => write!(f, "Paused {{ caught_up: {} }}", wait.caught_up()),
            Self::Ended(end) => f.debug_tuple("Ended").field(end).finish(),
        }
    }
}

#[cfg(any(test, feature = "testkit"))]
impl StreamEnd {
    /// The position the end lets a run keep.
    pub fn read_to(self) -> Option<Position> {
        match self {
            Self::ReadTo(ReadTo(at)) => Some(at),
            Self::AtLastCommit(_) => None,
        }
    }
}

#[cfg(any(test, feature = "testkit"))]
impl Next<'_> {
    /// The change, `None` for a pause and an end.
    pub fn change(self) -> Option<ChangeEvent> {
        match self {
            Self::Change(ev) => Some(*ev),
            Self::Paused(_) | Self::Ended(_) => None,
        }
    }

    /// The position a stream that ended lets a run keep.
    pub fn read_to(self) -> Option<Position> {
        match self {
            Self::Ended(end) => end.read_to(),
            Self::Change(_) | Self::Paused(_) => None,
        }
    }

    /// What a scripted stream gives: the change it has left, or an end that proves no position.
    pub fn scripted(change: Option<ChangeEvent>) -> Self {
        change.map_or(
            Self::Ended(StreamEnd::AtLastCommit("the script is over")),
            |ev| Self::Change(Box::new(ev)),
        )
    }
}

/// A stream that waits for more log, asked outside a transaction and with nothing left to hand out.
pub trait Waiting {
    /// Whether the stream has read the log up to where it ended at open.
    fn caught_up(&self) -> bool;

    /// End the stream where it stands, refused when what it read may no longer be trusted.
    fn stop(&mut self) -> Result<StreamEnd>;
}
