use crate::error::codes;
use anyhow::OrCode as _;
use std::io::Write;
use std::path::Path;

use crate::error::Result;

pub struct StdoutDestination;

impl StdoutDestination {
    pub fn new() -> Result<Self> {
        Ok(Self)
    }
}

impl crate::destination::Destination for StdoutDestination {
    fn write(
        &self,
        local_path: &Path,
        _remote_key: &str,
    ) -> Result<crate::destination::WriteOutcome> {
        let mut src = std::fs::File::open(local_path).or_code(&codes::DEST_REQUEST_FAILED)?;
        let stdout = std::io::stdout();
        let mut handle = stdout.lock();
        std::io::copy(&mut src, &mut handle).or_code(&codes::DEST_REQUEST_FAILED)?;
        handle.flush().or_code(&codes::DEST_REQUEST_FAILED)?;
        Ok(crate::destination::WriteOutcome::opaque())
    }

    fn capabilities(&self) -> crate::destination::DestinationCapabilities {
        crate::destination::DestinationCapabilities {
            commit_protocol: crate::destination::WriteCommitProtocol::Streaming,
            idempotent_overwrite: false,
            retry_safe: false,
            partial_write_risk: true,
        }
    }

    fn list_prefix(&self, prefix: &str) -> Result<Vec<crate::destination::ObjectMeta>> {
        let _ = prefix;
        crate::rivet_bail!(
            crate::error::codes::INTERNAL_DEST_INVARIANT,
            "list_prefix is not supported by this destination backend"
        )
    }

    fn read(&self, key: &str) -> Result<Vec<u8>> {
        let _ = key;
        crate::rivet_bail!(
            crate::error::codes::INTERNAL_DEST_INVARIANT,
            "read is not supported by this destination backend"
        )
    }

    fn head(&self, key: &str) -> Result<Option<crate::destination::ObjectMeta>> {
        let _ = key;
        crate::rivet_bail!(
            crate::error::codes::INTERNAL_DEST_INVARIANT,
            "head is not supported by this destination backend"
        )
    }

    fn remove(&self, key: &str) -> Result<()> {
        let _ = key;
        crate::rivet_bail!(
            crate::error::codes::INTERNAL_DEST_INVARIANT,
            "remove is not supported by this destination backend"
        )
    }

    fn r#move(&self, from: &str, to: &str) -> Result<()> {
        let _ = (from, to);
        crate::rivet_bail!(
            crate::error::codes::INTERNAL_DEST_INVARIANT,
            "move is not supported by this destination backend"
        )
    }

    /// No upload of this store can be left unfinished.
    fn abort_unfinished_uploads(&self, _owned: &dyn Fn(&str) -> bool) -> Result<usize> {
        Ok(0)
    }
}

#[cfg(test)]
mod tests {
    use crate::destination::stdout::StdoutDestination;
    use crate::destination::{Destination, WriteCommitProtocol};

    fn dest() -> StdoutDestination {
        StdoutDestination
    }

    /// ADR-0004: stdout uses Streaming — there is no atomic commit boundary.
    #[test]
    fn stdout_commit_protocol_is_streaming() {
        let caps = dest().capabilities();
        assert_eq!(caps.commit_protocol, WriteCommitProtocol::Streaming);
    }

    /// stdout cannot overwrite: once bytes are emitted they cannot be recalled.
    #[test]
    fn stdout_not_idempotent() {
        assert!(!dest().capabilities().idempotent_overwrite);
    }

    /// Retrying after a partial write to stdout duplicates output — not safe.
    #[test]
    fn stdout_not_retry_safe_has_partial_write_risk() {
        let caps = dest().capabilities();
        assert!(!caps.retry_safe, "stdout retry produces duplicate output");
        assert!(
            caps.partial_write_risk,
            "partial output is always possible with streaming"
        );
    }
}
