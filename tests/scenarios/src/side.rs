//! The leg of a batch-versus-stream comparison a run belongs to, and the one spelling a refusal prints, which the known-red ledger keys on.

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

    /// The refusal of a run of this leg: `side=<leg> ` before the [`refusal`] token, the only form the ledger reads a side from.
    pub fn refused(self, code: Option<&str>, exit: Option<i32>) -> String {
        format!("side={} {}", self.slug(), refusal(code, exit))
    }
}

/// The refusal of a run that ended with `code` (`None`: no `RIVET_*` code) and `exit` (`None`: a signal): `refused[CODE exit N]`, the one form the ledger reads a refusal's code and exit from.
pub fn refusal(code: Option<&str>, exit: Option<i32>) -> String {
    let exit = exit.map_or_else(|| "signal".to_string(), |e| e.to_string());
    format!("refused[{} exit {exit}]", code.unwrap_or("uncoded"))
}
