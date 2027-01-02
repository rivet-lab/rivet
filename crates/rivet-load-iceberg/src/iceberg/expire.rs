//! Cleanup: the old versions of the table, and the files that only they need.

use std::collections::{BTreeSet, HashSet};

use anyhow::Result;

use crate::error::codes;
use crate::iceberg::avro::{ManifestFile, read_manifest, read_manifest_list};
use crate::iceberg::commit::{MAIN, REMOVED, forget, metadata_key};
use crate::iceberg::metadata::{History, Snapshot};
use crate::iceberg::table::{Held, Place};
use crate::iceberg::warehouse::COMPACTED_PREFIX;
use crate::load::merge::{Exported, Swept};

/// The snapshots that stay: the ones that were current after `before_ms`, and all that lead to another branch or a tag.
fn staying(history: &History, before_ms: i64) -> HashSet<i64> {
    let of = |id: i64| history.snapshots.iter().find(|s| s.snapshot_id == id);
    let mut out: HashSet<i64> = history
        .snapshots
        .iter()
        .filter(|s| s.timestamp_ms > before_ms)
        .map(|s| s.snapshot_id)
        .collect();
    let main = history.current_snapshot_id.map(|id| (id, true));
    let others = history.refs.iter().filter(|(name, _)| *name != MAIN);
    let others = others.filter_map(|(_, r)| Some((r.get("snapshot-id")?.as_i64()?, false)));
    for (id, ends) in main.into_iter().chain(others) {
        let mut next = of(id);
        while let Some(s) = next {
            out.insert(s.snapshot_id);
            let replaced_long_ago = s.timestamp_ms <= before_ms;
            next = match s.parent_snapshot_id {
                Some(parent) if !(ends && replaced_long_ago) => of(parent),
                Some(_) | None => None,
            };
        }
    }
    out
}

/// What some snapshots need, by store key.
#[derive(Debug, Default)]
struct Needs {
    /// Data files and deletion vectors.
    files: HashSet<String>,
    manifests: HashSet<String>,
    lists: HashSet<String>,
}

/// The store key of the address `uri`.
pub(crate) fn key_of(uri: &str) -> Result<String> {
    let (_, key) = crate::load::split_object_uri(uri)?;
    Ok(key.to_string())
}

/// The body of a metadata file, which is read whatever its size.
pub(crate) fn whole(body: std::result::Result<Vec<u8>, u64>) -> Result<Vec<u8>> {
    body.map_err(|size| {
        crate::error::coded(
            codes::LOAD_MANIFEST_INCONSISTENT,
            format!("an Iceberg metadata file of {size} bytes is too large to read"),
        )
    })
}

impl Place<'_> {
    /// The bodies at `keys`; a missing one is passed over when `partly`, and refused otherwise.
    pub(crate) fn bodies(&self, keys: &HashSet<String>, partly: bool) -> Result<Vec<Vec<u8>>> {
        let keys: Vec<String> = keys.iter().cloned().collect();
        let bodies = self
            .store
            .read_each_within(&keys, u64::MAX, |_, body| whole(body))?;
        if !partly && bodies.len() != keys.len() {
            rivet_bail!(
                codes::LOAD_MANIFEST_INCONSISTENT,
                "the Iceberg table at `{}` names {} metadata file(s) and {} of them exist; no file \
                 was deleted",
                self.location,
                keys.len(),
                bodies.len()
            );
        }
        Ok(bodies)
    }

    /// What `snapshots` need; `partly` for snapshots an interrupted cleanup may have begun to take apart.
    fn needs(&self, snapshots: &[&Snapshot], partly: bool) -> Result<Needs> {
        let lists = snapshots.iter().map(|s| key_of(&s.manifest_list));
        let lists = lists.collect::<Result<HashSet<_>>>()?;
        let mut manifests = HashSet::new();
        for body in self.bodies(&lists, partly)? {
            for ManifestFile { manifest_path, .. } in read_manifest_list(&body)? {
                manifests.insert(key_of(&manifest_path)?);
            }
        }
        let mut files = HashSet::new();
        for body in self.bodies(&manifests, partly)? {
            for entry in read_manifest(&body)? {
                if entry.status != REMOVED {
                    files.insert(key_of(&entry.data_file.file_path)?);
                }
            }
        }
        Ok(Needs {
            files,
            manifests,
            lists,
        })
    }

    /// The files of compactions that began before `before_ms`.
    fn compacted(&self, before_ms: i64) -> Result<Vec<String>> {
        let stem = self.key(COMPACTED_PREFIX)?;
        let dir = stem.rsplit_once('/').map_or("", |(dir, _)| dir);
        let begun = |key: &str| -> Option<i64> {
            let (ms, _) = key.strip_prefix(&stem)?.split_once('-')?;
            ms.parse().ok()
        };
        let mut keys = self.store.list_files(dir)?;
        keys.retain(|key| begun(key).is_some_and(|ms| ms <= before_ms));
        Ok(keys)
    }

    /// The metadata files that a later version replaced before `before_ms`.
    fn old_metadata(&self, before_ms: i64) -> Result<Vec<String>> {
        let versions = self.versions()?;
        let mut out = Vec::new();
        for (old, new) in versions.iter().zip(versions.iter().skip(1)) {
            if self.metadata(*new)?.history.last_updated_ms > before_ms {
                break;
            }
            out.push(self.key(&metadata_key(*old))?);
        }
        Ok(out)
    }

    /// Delete the objects at `keys`.
    fn remove<'k>(&self, keys: impl IntoIterator<Item = &'k String>) -> Result<()> {
        keys.into_iter().try_for_each(|key| self.store.remove(key))
    }
}

/// Take the versions that were replaced before `before_ms` out of the table, and delete the files nothing else needs; an interrupted one is done to the end by the next.
pub(crate) fn sweep(
    place: Place<'_>,
    held: &Held,
    before_ms: i64,
    exported: &Exported,
    retire: &dyn Fn(&BTreeSet<String>) -> Result<()>,
) -> Result<Swept> {
    let history = &held.metadata.history;
    let keep = staying(history, before_ms);
    let (stay, old): (Vec<&Snapshot>, Vec<&Snapshot>) = history
        .snapshots
        .iter()
        .partition(|s| keep.contains(&s.snapshot_id));
    let (needed, left) = (place.needs(&stay, false)?, place.needs(&old, true)?);
    let own = place.key("")?;
    let files: BTreeSet<String> = left
        .files
        .into_iter()
        .chain(exported.loaded.iter().cloned())
        .chain(place.compacted(before_ms)?)
        .filter(|key| key.starts_with(&own))
        .filter(|key| !needed.files.contains(key) && !exported.pending.contains(key))
        .collect();
    let old_metadata = place.old_metadata(before_ms)?;
    if !files.is_empty() {
        retire(&files)?;
    }
    place.remove(&files)?;
    place.remove(left.manifests.difference(&needed.manifests))?;
    place.remove(left.lists.difference(&needed.lists))?;
    if !old.is_empty() {
        place.stamped(|stamp| forget(held.previous(), &keep, stamp))?;
    }
    place.remove(&old_metadata)?;
    Ok(Swept {
        versions: old.len(),
        files: files.len(),
    })
}

#[cfg(test)]
mod tests;
