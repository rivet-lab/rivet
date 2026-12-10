//! Chunks whose committed manifest part is gone from the destination, added to a repair plan.

use std::collections::{BTreeMap, BTreeSet};

use crate::error::Result;
use crate::manifest::{MANIFEST_FILENAME, PartStatus, RunManifest};
use crate::plan::{RepairAction, RepairPlan, ResolvedRunPlan};
use crate::state::{ChunkTaskInfo, StateStore};

/// The base name of a destination key.
fn base(key: &str) -> &str {
    key.rsplit('/').next().unwrap_or(key)
}

/// One action per chunk that has a committed manifest part not in `held`, with the key range its chunk task recorded; a gone part no chunk task names is refused.
fn gone_chunk_actions(
    manifest: &RunManifest,
    held: &BTreeSet<&str>,
    tasks: &[ChunkTaskInfo],
) -> Result<Vec<RepairAction>> {
    let mut gone: BTreeMap<i64, (&ChunkTaskInfo, Vec<&str>)> = BTreeMap::new();
    let mut unmapped: Vec<&str> = Vec::new();
    for part in manifest
        .parts
        .iter()
        .filter(|p| p.status == PartStatus::Committed && !held.contains(base(&p.path)))
    {
        let task = super::chunked::chunk_index_of(base(&part.path))
            .and_then(|i| i.parse::<i64>().ok())
            .and_then(|i| tasks.iter().find(|t| t.chunk_index == i));
        match task {
            Some(t) => gone
                .entry(t.chunk_index)
                .or_insert_with(|| (t, Vec::new()))
                .1
                .push(&part.path),
            None => unmapped.push(&part.path),
        }
    }
    if !unmapped.is_empty() {
        crate::rivet_bail!(
            crate::error::codes::REPAIR_PART_UNMAPPED,
            "repair: {} part(s) the manifest of run {} names are gone from the destination and \
             no chunk of that run recorded them, so there is no key range to read again: {}; \
             nothing was written",
            unmapped.len(),
            manifest.run_id,
            unmapped.join(", ")
        );
    }
    Ok(gone
        .into_iter()
        .map(|(chunk_index, (task, paths))| RepairAction {
            chunk_index,
            start_key: task.start_key.clone(),
            end_key: task.end_key.clone(),
            reason: format!(
                "the destination no longer holds {} of the manifest",
                paths.join(", ")
            ),
        })
        .collect())
}

/// `plan` plus a chunk for every committed part of the finished run's manifest the destination no longer holds; the plan itself when the prefix has no manifest, the state no chunk run or the latest one is unfinished.
pub(super) fn with_gone_chunks(
    mut plan: RepairPlan,
    run: &ResolvedRunPlan,
    state: &StateStore,
    dest: &dyn crate::destination::Destination,
) -> Result<RepairPlan> {
    let claim = state.claim(run.progress_key())?;
    let Some(run_id) = claim.latest_chunk_run()? else {
        return Ok(plan);
    };
    if claim.chunk_run()?.is_some() {
        return Ok(plan);
    }
    if dest.head(MANIFEST_FILENAME)?.is_none() {
        return Ok(plan);
    }
    let raw = super::validate_manifest::read_capped(
        dest,
        MANIFEST_FILENAME,
        super::validate_manifest::MANIFEST_MAX_BYTES,
    )?;
    let manifest: RunManifest = serde_json::from_slice(&raw).map_err(|e| {
        crate::error::coded(
            crate::error::codes::DEST_CONTROL_ARTIFACT_INVALID,
            format!("destination manifest.json is unparseable: {e}"),
        )
    })?;
    let listing = dest.list_prefix("")?;
    let held: BTreeSet<&str> = listing.iter().map(|m| base(&m.key)).collect();
    let tasks = if manifest.run_id == run_id {
        state.list_chunk_tasks_for_run(&run_id)?
    } else {
        Vec::new()
    };
    let before = plan.actions.len();
    let gone = gone_chunk_actions(&manifest, &held, &tasks)?;
    for action in seeded!("repair-skips-parts-the-destination-lost", Vec::new(), gone) {
        if !plan
            .actions
            .iter()
            .any(|a| a.chunk_index == action.chunk_index)
        {
            plan.actions.push(action);
        }
    }
    if plan.actions.len() > before {
        plan.actions.sort_by_key(|a| a.chunk_index);
    }
    Ok(plan)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pipeline::chunked::chunk_part_filename;

    fn task(chunk_index: i64, start: &str, end: &str) -> ChunkTaskInfo {
        ChunkTaskInfo {
            chunk_index,
            start_key: start.into(),
            end_key: end.into(),
            status: "completed".into(),
            attempts: 1,
            last_error: None,
            rows_written: Some(1),
            file_name: None,
        }
    }

    fn tasks() -> Vec<ChunkTaskInfo> {
        vec![task(0, "1", "3"), task(1, "4", "6"), task(2, "7", "9")]
    }

    fn parts() -> [String; 3] {
        [0, 1, 2].map(|i| chunk_part_filename("orders", i, "parquet"))
    }

    fn manifest(p: &[String; 3]) -> RunManifest {
        RunManifest::for_test("r1", &[(&p[0], 3), (&p[1], 3), (&p[2], 3)])
    }

    fn held<'a>(p: &'a [String; 3], gone: &[usize]) -> BTreeSet<&'a str> {
        (0..3)
            .filter(|i| !gone.contains(i))
            .map(|i| p[i].as_str())
            .collect()
    }

    #[test]
    fn a_manifest_whose_parts_are_all_held_adds_no_chunk() {
        let p = parts();
        assert!(
            gone_chunk_actions(&manifest(&p), &held(&p, &[]), &tasks())
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn a_gone_part_maps_to_its_chunks_recorded_key_range() {
        let p = parts();
        let actions = gone_chunk_actions(&manifest(&p), &held(&p, &[1]), &tasks()).unwrap();
        assert_eq!(actions.len(), 1);
        let a = &actions[0];
        assert_eq!(
            (a.chunk_index, a.start_key.as_str(), a.end_key.as_str()),
            (1, "4", "6")
        );
        assert!(a.reason.contains(&p[1]), "{}", a.reason);
    }

    #[test]
    fn every_gone_chunk_is_listed_once_in_chunk_order() {
        let p = parts();
        let mut m = manifest(&p);
        let second = format!("{}_p1", p[2].trim_end_matches(".parquet")) + ".parquet";
        m.parts.push(crate::manifest::ManifestPart {
            part_id: 9,
            path: second.clone(),
            rows: 1,
            size_bytes: 1,
            content_fingerprint: String::new(),
            content_md5: String::new(),
            status: PartStatus::Committed,
        });
        let actions = gone_chunk_actions(&m, &held(&p, &[2, 0]), &tasks()).unwrap();
        let chunks: Vec<i64> = actions.iter().map(|a| a.chunk_index).collect();
        assert_eq!(chunks, vec![0, 2]);
        assert!(actions[1].reason.contains(&second), "{}", actions[1].reason);
    }

    #[test]
    fn a_superseded_part_the_destination_lacks_is_not_a_gap() {
        let p = parts();
        let mut m = manifest(&p);
        m.parts[1].status = PartStatus::Superseded;
        assert!(
            gone_chunk_actions(&m, &held(&p, &[1]), &tasks())
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn a_gone_part_no_chunk_recorded_is_refused_by_code_naming_it() {
        let p = parts();
        let stray = "orders_stray.parquet".to_string();
        let m = RunManifest::for_test("r1", &[(&p[0], 3), (&stray, 3)]);
        let err = gone_chunk_actions(&m, &held(&p, &[]), &tasks()).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_REPAIR_PART_UNMAPPED", 5);
        assert!(format!("{err:#}").contains(&stray), "{err:#}");
        let beyond = chunk_part_filename("orders", 7, "parquet");
        let m = RunManifest::for_test("r1", &[(&beyond, 3)]);
        let err = gone_chunk_actions(&m, &BTreeSet::new(), &tasks()).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_REPAIR_PART_UNMAPPED", 5);
        assert!(format!("{err:#}").contains(&beyond), "{err:#}");
    }
}
