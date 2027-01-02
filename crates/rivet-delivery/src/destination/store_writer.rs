//! A new object of a [`GcsStore`] written as a stream, which is there only once it is closed.

use std::fs::File;
use std::io::Write;
use std::path::PathBuf;

use anyhow::{OrCode as _, Result};

use crate::destination::gcs::GcsStore;
use crate::destination::uploads::Upload;
use crate::error::codes;

/// Bytes of a remote object held in memory until they are sent as one part.
const PART_BYTES: usize = 8 << 20;

/// Where the bytes go.
enum Sink {
    /// A temporary file beside the name it gets, which its own name begins with.
    Local {
        file: File,
        tmp: PathBuf,
        target: PathBuf,
    },
    Remote(Upload),
}

/// An object being written; dropped before [`StoreWriter::close`] it never appears under its name.
pub struct StoreWriter {
    sink: Sink,
    bytes: u64,
}

impl GcsStore {
    /// Start writing the object at the bucket-relative `path`.
    pub fn writer(&self, path: &str) -> Result<StoreWriter> {
        let sink = match self.local_path(path) {
            Some(target) => {
                let dir = target.parent().unwrap_or(&target);
                crate::durable::create_dir_all(dir).or_code(&codes::DEST_REQUEST_FAILED)?;
                let mut tmp = target.clone().into_os_string();
                tmp.push(format!(".{}.tmp", uuid::Uuid::new_v4()));
                let tmp = PathBuf::from(tmp);
                Sink::Local {
                    file: File::create_new(&tmp).or_code(&codes::DEST_REQUEST_FAILED)?,
                    tmp,
                    target,
                }
            }
            None => Sink::Remote(self.remote_writer(path, PART_BYTES)?),
        };
        Ok(StoreWriter { sink, bytes: 0 })
    }
}

impl StoreWriter {
    /// Put the object under its name, on the disk for a local store; its size.
    pub fn close(mut self) -> Result<u64> {
        match &mut self.sink {
            Sink::Local { file, tmp, target } => crate::durable::publish(file, tmp, target),
            Sink::Remote(upload) => upload.close().map_err(Into::into),
        }
        .or_code(&codes::DEST_REQUEST_FAILED)?;
        Ok(self.bytes)
    }
}

impl Write for StoreWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let taken = match &mut self.sink {
            Sink::Local { file, .. } => file.write(bytes),
            Sink::Remote(upload) => upload.write(bytes),
        }?;
        self.bytes += crate::scalar::to_u64(taken);
        Ok(taken)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match &mut self.sink {
            Sink::Local { file, .. } => file.flush(),
            Sink::Remote(_) => Ok(()),
        }
    }
}

impl Drop for StoreWriter {
    /// Take the temporary file away; its name is gone already when the object was closed.
    fn drop(&mut self) {
        if let Sink::Local { tmp, .. } = &self.sink
            && let Err(e) = std::fs::remove_file(tmp)
            && e.kind() != std::io::ErrorKind::NotFound
        {
            log::warn!(target: "rivet::destination::gcs", "{}: {e}", tmp.display());
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::destination::gcs::GcsStore;
    use std::io::Write as _;

    /// A closed object has all its bytes under its name; one that is dropped leaves nothing.
    #[test]
    fn an_object_is_there_only_once_it_is_closed() {
        let dir = tempfile::tempdir().unwrap();
        let store = GcsStore::open_fs(dir.path().to_str().unwrap()).unwrap();
        let mut kept = store.writer("d/kept").unwrap();
        kept.write_all(b"one").unwrap();
        kept.write_all(b"two").unwrap();
        assert!(!dir.path().join("d/kept").exists());
        let staged = store.list_files("d").unwrap();
        assert!(staged.len() == 1 && staged[0].starts_with("d/kept."));
        assert_eq!(kept.close().unwrap(), 6);
        assert_eq!(std::fs::read(dir.path().join("d/kept")).unwrap(), b"onetwo");
        store.writer("d/lost").unwrap().write_all(b"x").unwrap();
        let names = std::fs::read_dir(dir.path().join("d")).unwrap();
        assert_eq!(names.count(), 1);
    }
}
