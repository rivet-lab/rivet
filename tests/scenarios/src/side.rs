//! The leg of a batch-versus-stream comparison a run belongs to, and the one spelling its refusal prints, which the known-red ledger keys on.

/// The leg a run belongs to: the batch export or the CDC stream (its snapshot included).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Side {
    Batch,
    Stream,
}

impl Side {
    /// Every leg, in report order.
    pub const ALL: &'static [Side] = &[Side::Batch, Side::Stream];

    /// The leg's name in a refusal token.
    pub const fn slug(self) -> &'static str {
        match self {
            Side::Batch => "batch",
            Side::Stream => "stream",
        }
    }

    /// The refusal of a run of this leg: `side=<leg> refused[CODE exit N]`, the only form the ledger reads a side from.
    pub fn refused(self, code: &str, exit: i32) -> String {
        format!("side={} refused[{code} exit {exit}]", self.slug())
    }
}
