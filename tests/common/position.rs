//! The kept position of a CDC stream, as a test reads, edits and loses it: the `cdc_position` row of the state beside the stream's config, or its checkpoint file where a stream keeps one (`rivet cdc`, an older release).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{LazyLock, Mutex};

use crate::common::state_db::{StateAt, StateDb};

/// The config a rig last wrote for the stream, and the export in it.
#[derive(Clone, PartialEq, Eq)]
struct Holder {
    config: PathBuf,
    export: String,
    /// The state URL its rig passes to rivet; `None` for the suite's own state.
    url: Option<String>,
    /// The position its rig's state held when the rig was dropped with that state.
    left: Option<String>,
}

/// The streams of this test process, each named by its checkpoint path.
static STREAMS: LazyLock<Mutex<BTreeMap<PathBuf, Holder>>> = LazyLock::new(Default::default);

/// The holder of the stream `ckpt` names.
fn holder(ckpt: &Path) -> Option<Holder> {
    STREAMS.lock().unwrap().get(ckpt).cloned()
}

impl Holder {
    /// The state beside the config and the two values that name this stream's row in it; `None` while no run made a state.
    fn state(&self) -> Option<(StateDb, [String; 2])> {
        let config = std::fs::canonicalize(&self.config).ok()?;
        let url = self.url.iter().map(|url| ("RIVET_STATE_URL", url.as_str()));
        let envs: Vec<_> = url.collect();
        let at = StateAt::resolve(&envs, crate::common::state_db::config_dir(&self.config));
        let named = [self.export.clone(), config.display().to_string()];
        opened(at).map(|state| (state, named))
    }

    /// The stream `export` of `config`.
    fn of(config: &Path, export: &str) -> Self {
        Self {
            config: config.to_path_buf(),
            export: export.to_string(),
            url: None,
            left: None,
        }
    }

    /// The row's position.
    fn row(&self) -> Option<String> {
        let (state, [export, config]) = self.state()?;
        row_of(&state, &export, &config)
    }

    /// Put `position` in the row; `false` when there is none.
    fn put(&self, position: &str) -> bool {
        self.state().is_some_and(|(state, [export, config])| {
            state.execute(
                "UPDATE cdc_position SET position = $3 WHERE export_name = $1 AND config = $2",
                &[&export, &config, position],
            ) > 0
        })
    }

    /// Delete the row; whether there was one.
    fn delete(&self) -> bool {
        self.state().is_some_and(|(state, [export, config])| {
            state.execute(
                "DELETE FROM cdc_position WHERE export_name = $1 AND config = $2",
                &[&export, &config],
            ) > 0
        })
    }
}

/// Record that `config` now declares the stream `ckpt` names as `export`. A rig that takes the stream over from another rig's config gets the position with it, as a file of an older release would bring it; while that rig has a run alive (`live`) the stream stays its.
pub(crate) fn declare(
    ckpt: &Path,
    config: &Path,
    export: &str,
    url: Option<&str>,
    live: impl Fn(&Path) -> bool,
) {
    let mut mine = Holder::of(config, export);
    mine.url = url.map(str::to_string);
    if holder(ckpt).is_some_and(|t| t.config != mine.config && live(&t.config)) {
        return;
    }
    let theirs = STREAMS
        .lock()
        .unwrap()
        .insert(ckpt.to_path_buf(), mine.clone());
    let Some(theirs) = theirs.filter(|t| t.config != mine.config) else {
        return;
    };
    let Some(position) = theirs.row().or(theirs.left) else {
        return;
    };
    if !mine.put(&position) {
        std::fs::write(ckpt, position).expect("hand the position over");
    }
}

/// Keep the positions of the streams of `config`, whose rig and state are about to go, for the rig that takes them over.
pub(crate) fn outlive(config: &Path) {
    let mut streams = STREAMS.lock().unwrap_or_else(|e| e.into_inner());
    for holder in streams.values_mut().filter(|h| h.config == config) {
        holder.left = holder.row();
    }
}

/// The path that names the stream `export` of `config`, whether or not that config says it.
pub(crate) fn name_of(config: &Path, export: &str) -> Option<PathBuf> {
    let streams = STREAMS.lock().unwrap();
    let named = streams
        .iter()
        .find(|(_, h)| h.config == config && h.export == export);
    named.map(|(ckpt, _)| ckpt.clone())
}

/// What `state` keeps for the stream `export` of `config`; `None` while the state is an older release's, `Some(None)` while it keeps no position of it or no run made it yet.
pub(crate) fn of_export(at: StateAt, config: &Path, export: &str) -> Option<Option<String>> {
    let new = match &at {
        StateAt::Sqlite(file) => !file.exists(),
        StateAt::Postgres(_) => StateDb::open(at.clone()).is_new(),
    };
    if new {
        return Some(None);
    }
    let config = std::fs::canonicalize(config).ok()?.display().to_string();
    let state = opened(at)?;
    Some(row_of(&state, export, &config))
}

/// The state at `at`, when it is there and keeps positions.
fn opened(at: StateAt) -> Option<StateDb> {
    if matches!(&at, StateAt::Sqlite(file) if !file.exists()) {
        return None;
    }
    let state = StateDb::open(at);
    if state.is_new() {
        return None;
    }
    (state.schema_version() >= 45).then_some(state)
}

/// The position `state` keeps last for `export` of `config`.
fn row_of(state: &StateDb, export: &str, config: &str) -> Option<String> {
    let sql = "SELECT position FROM cdc_position WHERE export_name = $1 AND config = $2 ORDER BY updated_at DESC LIMIT 1";
    let row = state.row(sql, &[export, config])?;
    row.get::<Option<String>>(0)
}

/// The kept position of the stream `ckpt` names, as JSON text; a dropped rig's stream has what its state held last.
pub fn kept(ckpt: &Path) -> Option<String> {
    let holder = holder(ckpt);
    let row = holder.as_ref().and_then(Holder::row);
    row.or_else(|| std::fs::read_to_string(ckpt).ok())
        .or_else(|| holder?.left)
}

/// [`kept`] as JSON; panics when the stream keeps none.
pub fn kept_json(ckpt: &Path) -> serde_json::Value {
    let text = kept(ckpt).unwrap_or_else(|| panic!("no position is kept for {}", ckpt.display()));
    serde_json::from_str(&text).expect("a JSON position")
}

/// Keep `position` for the stream `ckpt` names: in its row when it has one, else in the file its next run reads once.
pub fn keep(ckpt: &Path, position: &str) {
    if !holder(ckpt).is_some_and(|h| h.put(position)) {
        take_left(ckpt);
        std::fs::write(ckpt, position).expect("write the position");
    }
}

/// Take what the dropped rig of the stream `ckpt` names left of it, so that only the file speaks for the stream.
fn take_left(ckpt: &Path) -> Option<String> {
    STREAMS.lock().unwrap().get_mut(ckpt)?.left.take()
}

/// Edit the kept position of the stream `ckpt` names in place.
pub fn edit(ckpt: &Path, edit: impl FnOnce(&mut serde_json::Value)) {
    let mut v = kept_json(ckpt);
    edit(&mut v);
    keep(ckpt, &v.to_string());
}

/// Make the config of the stream `ckpt` names say `checkpoint:` from its next materialization on, as a config written for an older release does.
pub fn name_the_file(ckpt: &Path) {
    std::fs::write(format!("{}.moved-to-state", ckpt.display()), "").expect("mark the file");
}

/// Leave the stream `ckpt` names as a release before 0.36 does: its position in the file with its owner record, and no row.
pub fn back_to_a_file(ckpt: &Path) {
    let holder = holder(ckpt).expect("a stream of a rig");
    leave_as_a_file(ckpt, &holder);
}

/// [`back_to_a_file`] for the stream `export` of `config`, which a test wrote itself.
pub fn back_to_a_file_of(ckpt: &Path, config: &Path, export: &str) {
    leave_as_a_file(ckpt, &Holder::of(config, export));
}

/// Move the row of `holder` into the file `ckpt` with its owner record.
fn leave_as_a_file(ckpt: &Path, holder: &Holder) {
    let position = holder.row().expect("a kept position");
    holder.delete();
    let config = std::fs::canonicalize(&holder.config).expect("the config");
    let owner =
        serde_json::json!({"config": config.display().to_string(), "export": holder.export});
    std::fs::write(ckpt, position).expect("write the file");
    std::fs::write(format!("{}.owner", ckpt.display()), owner.to_string())
        .expect("write the owner record");
}

/// Forget the position of the stream `ckpt` names, its row and its file, whether or not one was kept; whether one was.
pub fn discard(ckpt: &Path) -> bool {
    let row = holder(ckpt).is_some_and(|h| h.delete());
    let left = take_left(ckpt).is_some();
    std::fs::remove_file(ckpt).is_ok() || row || left
}

/// Lose the position of the stream `ckpt` names, as a state restored from before the stream does; panics when none was kept.
pub fn lose(ckpt: &Path) {
    assert!(discard(ckpt), "no position to lose: {}", ckpt.display());
}
