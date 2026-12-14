//! The run a part file name belongs to, read the way the sabotage cells and the offline Mongo cells grade it.

/// The parts of `manifest` whose name does not hold the stamp of the run that declares them (run id `<export>_<yyyymmdd>T<hhmmss>.<mmm>_<pid>`, stamp `<yyyymmdd>_<hhmmss>_<mmm>_<pid>`, the part's own suffix after it), sorted.
pub fn not_named_by_its_run(manifest: &serde_json::Value) -> Vec<String> {
    let (run_id, export) = (
        manifest["run_id"].as_str().unwrap_or_default(),
        manifest["export_name"].as_str().unwrap_or_default(),
    );
    let stamp = run_id
        .strip_prefix(export)
        .unwrap_or(run_id)
        .replace(['T', '.'], "_");
    let mut odd: Vec<String> = manifest["parts"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|p| p["path"].as_str())
        .filter(|path| !path.starts_with(&format!("{export}{stamp}_")))
        .map(str::to_string)
        .collect();
    odd.sort();
    odd
}
