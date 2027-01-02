//! A part's temp file, whose digests are taken as it is written.

use std::io::Write;
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};

use base64::Engine as _;
use md5::{Digest, Md5};
use xxhash_rust::xxh3::Xxh3;

use anyhow::OrCode as _;

use crate::destination::ScratchFile;
use crate::error::{Result, codes};

/// Both digests of a part's body so far.
#[derive(Clone, Default)]
struct Digests {
    xxh: Xxh3,
    md5: Md5,
}

/// A part on local disk with the digests of every byte written to it.
pub(crate) struct PartFile {
    tmp: ScratchFile,
    digests: Arc<Mutex<Digests>>,
}

impl PartFile {
    /// An empty part in the temporary directory.
    pub(crate) fn new() -> Result<Self> {
        Ok(Self {
            tmp: ScratchFile::new().or_code(&codes::RUN_PART_NOT_WRITTEN)?,
            digests: Default::default(),
        })
    }

    /// A buffered writer that appends to the part.
    pub(crate) fn writer(&self) -> Result<impl Write + Send + 'static> {
        let file = self
            .tmp
            .as_file()
            .try_clone()
            .or_code(&codes::RUN_PART_NOT_WRITTEN)?;
        let hashed = Hashed {
            file,
            digests: Arc::clone(&self.digests),
        };
        Ok(std::io::BufWriter::with_capacity(256 * 1024, hashed))
    }

    /// Where the part is.
    pub(crate) fn path(&self) -> &Path {
        self.tmp.path()
    }

    /// The fingerprint and the base64 MD5 of what was written.
    pub(crate) fn checksums(&self) -> (String, String) {
        let held = self.digests.lock().unwrap_or_else(PoisonError::into_inner);
        let Digests { xxh, md5 } = held.clone();
        (
            format!("xxh3:{:016x}", xxh.digest()),
            base64::engine::general_purpose::STANDARD.encode(md5.finalize()),
        )
    }
}

/// What a part is written to, digested as it is written.
struct Hashed<W> {
    file: W,
    digests: Arc<Mutex<Digests>>,
}

impl<W: Write> Write for Hashed<W> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let n = self.file.write(bytes)?;
        let mut held = self.digests.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(written) = bytes.get(..n) {
            held.xxh.update(written);
            held.md5.update(written);
        }
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}

#[cfg(test)]
impl PartFile {
    /// A part that holds `bytes`.
    pub(crate) fn holding(bytes: &[u8]) -> Self {
        let part = Self::new().unwrap();
        let mut writer = part.writer().unwrap();
        writer.write_all(bytes).unwrap();
        writer.flush().unwrap();
        part
    }
}

/// The checksums of the file at `path`, read back from the disk.
#[cfg(test)]
pub(crate) fn file_checksums(path: &Path) -> (String, String) {
    let bytes = std::fs::read(path).unwrap();
    (
        format!("xxh3:{:016x}", xxhash_rust::xxh3::xxh3_64(&bytes)),
        base64::engine::general_purpose::STANDARD.encode(Md5::digest(&bytes)),
    )
}

#[cfg(test)]
mod tests {
    use crate::pipeline::part_file::Hashed;
    use crate::pipeline::part_file::PartFile;
    use crate::pipeline::part_file::file_checksums;
    use std::io::Write;

    /// The checksums taken while a part is written are those of the file on disk, for an empty part, one write and many writes past the buffer.
    #[test]
    fn a_part_is_digested_as_the_file_reads() {
        assert_eq!(
            PartFile::holding(b"").checksums().0,
            "xxh3:2d06800538d394c2"
        );
        let part = PartFile::new().unwrap();
        let mut writer = part.writer().unwrap();
        for i in 0..20_000_u32 {
            writer.write_all(&i.to_be_bytes().repeat(7)).unwrap();
        }
        writer.flush().unwrap();
        assert_eq!(part.checksums(), file_checksums(part.path()));
        assert_eq!(part.path().metadata().unwrap().len(), 560_000);
    }

    /// A flush of the digesting writer flushes what it writes to.
    #[test]
    fn a_flush_goes_through_to_what_is_written() {
        let mut hashed = Hashed {
            file: std::io::BufWriter::new(Vec::new()),
            digests: Default::default(),
        };
        hashed.write_all(b"tail").unwrap();
        assert!(hashed.file.get_ref().is_empty());
        hashed.flush().unwrap();
        assert_eq!(hashed.file.get_ref(), b"tail");
    }
}
