//! The Iceberg table in its place: finding the current version, reading what it lists, and putting a commit there.

use anyhow::{OrCode as _, Result};
use roaring::RoaringTreemap;

use crate::error::codes;
use crate::iceberg::avro::{Entry, read_manifest, read_manifest_list};
use crate::iceberg::commit::{Change, DataFile, Previous, REMOVED, Stamp, commit, metadata_key};
use crate::iceberg::metadata::TableMetadata;
use crate::iceberg::vector::rows_of;
use crate::load::GcsStore;

/// The file that names the current version for readers that open the table by its directory.
const HINT: &str = "metadata/version-hint.text";

/// Files of a commit written at once.
const WRITERS: usize = 8;

/// A place a table is or will be: its address, and its directory in the store.
#[derive(Clone, Copy)]
pub(crate) struct Place<'a> {
    pub(crate) store: &'a GcsStore,
    /// The address without a closing slash.
    pub(crate) location: &'a str,
}

/// A table as it stands, with the files it lists.
#[derive(Debug)]
pub(crate) struct Held {
    pub(crate) version: u64,
    pub(crate) metadata: TableMetadata,
    manifest_list: Option<Vec<u8>>,
    pub(crate) files: Vec<DataFile>,
    /// The deletion vectors, each with its sequence number.
    pub(crate) vectors: Vec<Entry>,
}

/// The version `name` is the metadata file of.
fn version_in(name: &str) -> Option<u64> {
    let digits = name.strip_prefix('v')?.strip_suffix(".metadata.json")?;
    digits.parse().ok()
}

/// The refusal of a table another writer gave a shape rivet's merge cannot read.
fn foreign<T>(location: &str, what: &str) -> Result<T> {
    rivet_bail!(
        codes::LOAD_TARGET_OBJECT_CONFLICT,
        "the Iceberg table at `{location}` {what}, which rivet does not write and cannot merge \
         into; load into a new `destination.prefix`"
    )
}

impl Place<'_> {
    /// The store key of `name`, a path under the table's location.
    fn key(&self, name: &str) -> Result<String> {
        let (_, dir) = crate::load::split_object_uri(self.location)?;
        Ok(format!("{dir}/{name}"))
    }

    /// The bytes at the address `uri`.
    fn read(&self, uri: &str) -> Result<Vec<u8>> {
        let (_, key) = crate::load::split_object_uri(uri)?;
        self.store.read(key)
    }

    /// The newest version of the table, `None` where there is no table.
    pub(crate) fn version(&self) -> Result<Option<u64>> {
        let dir = self.key("metadata/")?;
        let names = self.store.list_files(&dir)?;
        Ok(names
            .iter()
            .filter_map(|n| version_in(n.strip_prefix(&dir)?))
            .max())
    }

    /// The metadata of `version`.
    pub(crate) fn metadata(&self, version: u64) -> Result<TableMetadata> {
        let body = self.store.read(&self.key(&metadata_key(version))?)?;
        serde_json::from_slice(&body).or_code(&codes::LOAD_MANIFEST_INCONSISTENT)
    }

    /// The table as it stands, `None` where there is none.
    pub(crate) fn open(&self) -> Result<Option<Held>> {
        let Some(version) = self.version()? else {
            return Ok(None);
        };
        let metadata = self.metadata(version)?;
        let manifest_list = match metadata.current_snapshot() {
            Some(s) => Some(self.read(&s.manifest_list)?),
            None => None,
        };
        let mut held = Held {
            version,
            metadata,
            manifest_list,
            files: Vec::new(),
            vectors: Vec::new(),
        };
        self.list(&mut held)?;
        Ok(Some(held))
    }

    /// Fill in the files the current snapshot of `held` lists.
    fn list(&self, held: &mut Held) -> Result<()> {
        let Some(list) = &held.manifest_list else {
            return Ok(());
        };
        let manifests = read_manifest_list(list)?;
        let keys = manifests.iter().map(|m| {
            let (_, key) = crate::load::split_object_uri(&m.manifest_path)?;
            Ok(key.to_string())
        });
        let keys = keys.collect::<Result<Vec<_>>>()?;
        let bodies = self
            .store
            .read_each_within(&keys, u64::MAX, |_, body| Ok(body.unwrap_or_default()))?;
        if bodies.len() != manifests.len() {
            rivet_bail!(
                codes::LOAD_MANIFEST_INCONSISTENT,
                "the Iceberg table at `{}` lists {} manifest(s) and {} of them exist",
                self.location,
                manifests.len(),
                bodies.len()
            );
        }
        for (manifest, body) in manifests.iter().zip(&bodies) {
            if manifest.partition_spec_id != 0 {
                return foreign(self.location, "has partitions");
            }
            for mut entry in read_manifest(body)? {
                if entry.status == REMOVED {
                    continue;
                }
                entry.sequence_number = entry.sequence_number.or(Some(manifest.sequence_number));
                entry.file_sequence_number = entry.file_sequence_number.or(entry.sequence_number);
                self.sort_in(held_files(held), entry)?;
            }
        }
        Ok(())
    }

    /// Put `entry` among the data files or the vectors.
    fn sort_in(
        &self,
        (files, vectors): (&mut Vec<DataFile>, &mut Vec<Entry>),
        entry: Entry,
    ) -> Result<()> {
        let file = &entry.data_file;
        let is = |format: &str| file.file_format.eq_ignore_ascii_case(format);
        match (file.content, file.referenced_data_file.is_some()) {
            (0, _) if is("parquet") => files.push(DataFile {
                path: file.file_path.clone(),
                rows: file.record_count,
                bytes: file.file_size_in_bytes,
            }),
            (1, true) if is("puffin") => vectors.push(entry),
            (0, _) => return foreign(self.location, "holds data files that are not Parquet"),
            (_, _) => return foreign(self.location, "holds deletes that are not deletion vectors"),
        }
        Ok(())
    }

    /// The rows the vector `entry` hides.
    pub(crate) fn hidden(&self, entry: &Entry) -> Result<RoaringTreemap> {
        let file = &entry.data_file;
        let whole = |n: Option<i64>| n.and_then(|n| u64::try_from(n).ok());
        let (Some(offset), Some(len)) = (
            whole(file.content_offset),
            whole(file.content_size_in_bytes),
        ) else {
            rivet_bail!(
                codes::LOAD_MANIFEST_INCONSISTENT,
                "a deletion vector in {} has no place in its file",
                file.file_path
            );
        };
        let (_, key) = crate::load::split_object_uri(&file.file_path)?;
        rows_of(&self.store.read_range(key, offset, len)?)
    }

    /// Do `change` to the table `held`, or make the table; refuses when another writer took the next version first.
    pub(crate) fn put(&self, held: Option<&Held>, change: &Change<'_>) -> Result<()> {
        let id = uuid::Uuid::new_v4();
        let (high, _) = id.as_u64_pair();
        let uuid = id.to_string();
        let stamp = Stamp {
            now_ms: chrono::Utc::now().timestamp_millis(),
            snapshot_id: i64::try_from(high >> 1).or_code(&codes::INTERNAL_LOAD_INVARIANT)?,
            uuid: &uuid,
        };
        let previous = held.map(|h| Previous {
            version: h.version,
            metadata: &h.metadata,
            manifest_list: h.manifest_list.as_deref(),
        });
        let made = commit(self.location, previous, change, &stamp)?;
        let put = |(name, body): &(String, Vec<u8>)| self.store.put(&self.key(name)?, body);
        for wave in made.before.chunks(WRITERS) {
            let done: Vec<Result<()>> = std::thread::scope(|scope| {
                let writers: Vec<_> = wave.iter().map(|f| scope.spawn(|| put(f))).collect();
                let ended = writers.into_iter().map(std::thread::ScopedJoinHandle::join);
                ended
                    .map(|r| r.unwrap_or_else(|p| std::panic::resume_unwind(p)))
                    .collect()
            });
            done.into_iter().collect::<Result<()>>()?;
        }
        let (name, body) = &made.metadata;
        if !self.store.put_new(&self.key(name)?, body)? {
            rivet_bail!(
                codes::LOAD_TARGET_OBJECT_CONFLICT,
                "another writer changed the Iceberg table at `{}` while this load ran (version {} \
                 is taken); nothing of this load is in the table, run `rivet load` again",
                self.location,
                made.version
            );
        }
        self.point_at(made.version)
    }

    /// Name `version` in the hint file unless it does already.
    pub(crate) fn point_at(&self, version: u64) -> Result<()> {
        let key = self.key(HINT)?;
        let text = version.to_string();
        let held =
            self.store
                .read_each_within(std::slice::from_ref(&key), u64::MAX, |_, body| {
                    Ok(body.unwrap_or_default())
                })?;
        match held.first() {
            Some(body) if body == text.as_bytes() => Ok(()),
            Some(_) | None => self.store.put(&key, text.as_bytes()),
        }
    }
}

/// The two lists of `held` that its manifests fill.
fn held_files(held: &mut Held) -> (&mut Vec<DataFile>, &mut Vec<Entry>) {
    (&mut held.files, &mut held.vectors)
}

#[cfg(test)]
mod tests;
