//! The Iceberg table in its place: finding the current version, reading what it lists, and putting a commit there.

use std::collections::{BTreeSet, HashSet};

use anyhow::{OrCode as _, Result};
use roaring::RoaringTreemap;

use crate::error::codes;
use crate::iceberg::avro::{Entry, ManifestFile, read_manifest, read_manifest_list};
use crate::iceberg::commit::{Change, Commit, Previous, REMOVED, Stamp, commit, metadata_key};
use crate::iceberg::expire::key_of;
use crate::iceberg::layout::origin;
use crate::iceberg::metadata::{Snapshot, TableMetadata};
use crate::iceberg::vector::rows_of;
use crate::load::GcsStore;

/// The file that names the current version for readers that open the table by its directory.
pub(super) const HINT: &str = "metadata/version-hint.text";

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
    /// The data files, each with its sequence number and the id of its first row.
    pub(crate) files: Vec<Entry>,
    /// The deletion vectors, each with its sequence number.
    pub(crate) vectors: Vec<Entry>,
}

/// The version `name` is the metadata file of.
fn version_in(name: &str) -> Option<u64> {
    let digits = name.strip_prefix('v')?.strip_suffix(".metadata.json")?;
    digits.parse().ok()
}

/// The entries of `manifest`, a data file without the id of its first row given the next one.
fn numbered(manifest: &ManifestFile, mut entries: Vec<Entry>) -> Vec<Entry> {
    let mut next = manifest.first_row_id;
    for file in entries.iter_mut().map(|e| &mut e.data_file) {
        if file.content == 0 && file.first_row_id.is_none() {
            file.first_row_id = next;
            next = next.and_then(|id| id.checked_add(file.record_count));
        }
    }
    entries
}

/// The refusal of a table another writer gave a shape rivet's merge cannot read.
fn foreign<T>(location: &str, what: &str) -> Result<T> {
    rivet_bail!(
        codes::LOAD_TARGET_OBJECT_CONFLICT,
        "the Iceberg table at `{location}` {what}, which rivet does not write and cannot merge \
         into; load into a new `destination.prefix`"
    )
}

impl Held {
    /// The addresses of the data files.
    pub(crate) fn paths(&self) -> impl Iterator<Item = &str> {
        self.files.iter().map(|f| f.data_file.file_path.as_str())
    }

    /// The addresses of the exported parts the data files are or were cut from.
    pub(crate) fn origins(&self, location: &str) -> HashSet<String> {
        self.paths().map(|p| origin(location, p)).collect()
    }

    /// The table as a commit on top of it takes it.
    pub(crate) fn previous(&self) -> Previous<'_> {
        Previous {
            version: self.version,
            metadata: &self.metadata,
            manifest_list: self.manifest_list.as_deref(),
        }
    }
}

impl Place<'_> {
    /// The store key of `name`, a path under the table's location.
    pub(crate) fn key(&self, name: &str) -> Result<String> {
        let (_, dir) = crate::load::split_object_uri(self.location)?;
        Ok(format!("{dir}/{name}"))
    }

    /// The bytes at the address `uri`.
    fn read(&self, uri: &str) -> Result<Vec<u8>> {
        let (_, key) = crate::load::split_object_uri(uri)?;
        self.store.read(key)
    }

    /// The versions of the table whose metadata is there, the oldest first.
    pub(crate) fn versions(&self) -> Result<BTreeSet<u64>> {
        let dir = self.key("metadata/")?;
        let names = self.store.list_files(&dir)?;
        let versions = names
            .iter()
            .filter_map(|n| version_in(n.strip_prefix(&dir)?));
        Ok(versions.collect())
    }

    /// The newest version of the table, `None` where there is no table.
    pub(crate) fn version(&self) -> Result<Option<u64>> {
        Ok(self.versions()?.last().copied())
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
            for mut entry in numbered(manifest, read_manifest(body)?) {
                if entry.status == REMOVED {
                    continue;
                }
                entry.spec_id = manifest.partition_spec_id;
                entry.sequence_number = entry.sequence_number.or(Some(manifest.sequence_number));
                entry.file_sequence_number = entry.file_sequence_number.or(entry.sequence_number);
                self.sort_in(held_files(held), entry)?;
            }
        }
        Ok(())
    }

    /// The entries `snapshot` took out of the table, none where an interrupted cleanup has deleted its lists.
    fn taken_out_by(&self, snapshot: &Snapshot) -> Result<Vec<Entry>> {
        let mut out = Vec::new();
        for list in self.bodies(&HashSet::from([key_of(&snapshot.manifest_list)?]), true)? {
            let mut own = read_manifest_list(&list)?;
            own.retain(|m| m.added_snapshot_id == snapshot.snapshot_id);
            let keys = own.iter().map(|m| key_of(&m.manifest_path));
            for body in self.bodies(&keys.collect::<Result<_>>()?, true)? {
                out.extend(read_manifest(&body)?);
            }
        }
        out.retain(|e| e.status == REMOVED);
        Ok(out)
    }

    /// Whether each of `files` was in the table until a compaction wrote its rows elsewhere.
    pub(crate) fn compacted_away(&self, held: &Held, files: &[&String]) -> Result<bool> {
        let mut left: HashSet<&str> = files.iter().map(|f| f.as_str()).collect();
        let snapshots = &held.metadata.history.snapshots;
        let mut next = held.metadata.current_snapshot();
        while let Some(s) = next.filter(|_| !left.is_empty()) {
            let says = |name: &str| s.summary.get(name).map(String::as_str);
            match says("operation") {
                Some("replace") => {
                    for entry in self.taken_out_by(s)? {
                        left.remove(origin(self.location, &entry.data_file.file_path).as_str());
                    }
                }
                Some("overwrite") if says("added-dvs") == Some("0") => break,
                Some(_) | None => {}
            }
            next = snapshots
                .iter()
                .find(|p| Some(p.snapshot_id) == s.parent_snapshot_id);
        }
        Ok(left.is_empty())
    }

    /// Put `entry` among the data files or the vectors.
    fn sort_in(
        &self,
        (files, vectors): (&mut Vec<Entry>, &mut Vec<Entry>),
        entry: Entry,
    ) -> Result<()> {
        let file = &entry.data_file;
        let is = |format: &str| file.file_format.eq_ignore_ascii_case(format);
        match (file.content, file.referenced_data_file.is_some()) {
            (0, _) if is("parquet") => files.push(entry),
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
        let previous = held.map(Held::previous);
        self.stamped(|stamp| commit(self.location, previous, change, stamp))
    }

    /// Put the commit that `make` makes with a new stamp in its place.
    pub(crate) fn stamped(&self, make: impl FnOnce(&Stamp<'_>) -> Result<Commit>) -> Result<()> {
        let id = uuid::Uuid::new_v4();
        let (high, _) = id.as_u64_pair();
        let uuid = id.to_string();
        let stamp = Stamp {
            now_ms: chrono::Utc::now().timestamp_millis(),
            snapshot_id: i64::try_from(high >> 1).or_code(&codes::INTERNAL_LOAD_INVARIANT)?,
            uuid: &uuid,
        };
        let made = make(&stamp)?;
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
                "another writer changed the Iceberg table at `{}` while this command ran (version \
                 {} is taken); nothing of it is in the table, run the command again",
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
fn held_files(held: &mut Held) -> (&mut Vec<Entry>, &mut Vec<Entry>) {
    (&mut held.files, &mut held.vectors)
}

#[cfg(test)]
mod tests;
