//! REMEDY — the one entry point for "refuse, run again, apply each named remedy"
//! ([`Rig::refuses_twice_then`]). A refusal is expected by its registry code and exit class, never
//! by a substring; a remedy is named by the sentence of the refusal text it implements and is
//! applied from a copy of the refused state. Every invocation goes through the rig's one seam, so
//! each refusal is also graded by tests/common/refusal.rs and each delivery by the default oracle.
//! A sabotage cell (docs/sabotage-matrix.yaml) enters through [`Rig::refuses_twice_and_walks_out`]:
//! one named remedy must deliver the source, and one WRONG remedy ([`Remedy::wrong`]) must be walked.

use crate::common::rig::*;
use rivet_scenarios::side::refusal;

/// A refusal expected by its registry code and the exit class that code's kind decides.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Refused<'a> {
    code: &'a str,
    exit: i32,
}

impl<'a> Refused<'a> {
    /// The refusal `[code]` with exit class `exit`.
    pub const fn by_code(code: &'a str, exit: i32) -> Self {
        Refused { code, exit }
    }

    /// The busy stop this tree's rivet gives beside a live run holding a lease on a state at schema `held`: the migration refused under an older one, else the run lease.
    pub fn beside_a_live_run_at_schema(held: i64) -> Refused<'static> {
        match held < crate::common::this_trees_state_schema() {
            true => Refused::by_code("RIVET_STATE_UPGRADE_BESIDE_LIVE_RUN", 2),
            false => Refused::by_code("RIVET_STATE_RUN_IN_PROGRESS", 2),
        }
    }

    /// The `refusal` token of this refusal for a verdict line.
    fn named(self) -> String {
        refusal(Some(self.code), Some(self.exit))
    }
}

/// Panic unless `out` is the one refusal `want`: for a refusal a cell provokes once (beside a live run).
pub fn assert_refused(out: &std::process::Output, want: Refused<'_>) {
    let s = said(out);
    if let Some(why) = not_the_refusal(&[&s], want) {
        panic!(
            "refusal contract: {}\n{}",
            why.replace("cycle 1 ", "the invocation "),
            s.text
        );
    }
}

/// `check`, `doctor` and `run` refuse the change stream of `rig` for want of a prerequisite of its source, and pass once `cure` has given it.
pub fn refused_until(case: &str, rig: &Rig, cure: impl FnOnce()) {
    for command in ["check", "doctor", "run"] {
        eprintln!("{case}: rivet {command}");
        let want = Refused::by_code("RIVET_SOURCE_CDC_PREREQUISITE", 1);
        assert_refused(&rig.cli(&[command]), want);
    }
    cure();
    for command in ["check", "doctor"] {
        let out = rig.cli(&[command]);
        let said = String::from_utf8_lossy(&out.stderr);
        assert!(
            out.status.success(),
            "{case}, cured: rivet {command}:\n{said}"
        );
    }
    rig.run_ok();
}

/// Judges a rig that lacks the named right; the last argument grants it.
pub type RightJudge<'a> = &'a mut dyn FnMut(&str, &Rig, &mut dyn FnMut());

/// [`refused_until`] for a login that lacks a right to read the change log: `rivet cdc` refuses it too, and writes no anchor.
pub fn unreadable_until(case: &str, rig: &Rig, cure: impl FnOnce()) {
    eprintln!("{case}: rivet cdc");
    let own = tempfile::tempdir().unwrap();
    let anchor = own.path().join("cli.ckpt");
    let out = rig.cli_cdc_raw(false, &["--checkpoint", anchor.to_str().unwrap()]);
    assert_refused(&out, Refused::by_code("RIVET_SOURCE_CDC_PREREQUISITE", 1));
    assert!(!anchor.exists(), "{case}: `rivet cdc` wrote an anchor");
    refused_until(case, rig, cure);
}

/// What the invocation must do once a remedy has been applied.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Then<'a> {
    /// Exit 0, graded by the default oracle against the source.
    DeliversTheSource,
    /// Another refusal, by code.
    Refuses(Refused<'a>),
}

/// One remedy: the sentence of the refusal text it implements (or, for a wrong one, what the operator did instead), the edit, and its outcome.
pub struct Remedy<'a> {
    sentence: String,
    /// `false` for [`Remedy::wrong`]: the text does not name it.
    named: bool,
    then: Then<'a>,
    apply: Box<dyn FnOnce(&mut Rig) + 'a>,
    rerun: Option<Vec<String>>,
    /// See [`Remedy::in_place`].
    in_place: bool,
    rerun_env: Option<Vec<(String, String)>>,
}

impl<'a> Remedy<'a> {
    /// The remedy `sentence` (verbatim from the refusal text) implemented by `apply`: an edit of the config, the source, or the state through a rivet command.
    pub fn new(sentence: &str, then: Then<'a>, apply: impl FnOnce(&mut Rig) + 'a) -> Self {
        assert!(
            !sentence.trim().is_empty(),
            "a remedy is named by the sentence of the refusal text it implements"
        );
        Remedy {
            sentence: sentence.to_string(),
            named: true,
            then,
            apply: Box::new(apply),
            rerun: None,
            in_place: false,
            rerun_env: None,
        }
    }

    /// Apply this remedy to the state the remedy before it left, not to a copy of the refused state: for a refusal a live process holds, which no copy brings back. The refusal must still stand.
    pub fn in_place(mut self) -> Self {
        self.in_place = true;
        self
    }

    /// A plausible action the refusal text does NOT name (`what` the operator did): held to the outcome it declares, and it may leave the refusal exactly as it was.
    pub fn wrong(what: &str, then: Then<'a>, apply: impl FnOnce(&mut Rig) + 'a) -> Self {
        assert!(
            !what.trim().is_empty(),
            "a wrong remedy is named by what the operator did"
        );
        Remedy {
            named: false,
            ..Remedy::new(what, then, apply)
        }
    }

    /// Re-run as `argv` instead of the refused invocation, for a remedy that is itself a flag.
    pub fn rerun_as(mut self, argv: &[&str]) -> Self {
        self.rerun = Some(argv.iter().map(|a| a.to_string()).collect());
        self
    }

    /// Re-run under `envs` instead of the refused invocation's, for a remedy that is itself an environment variable.
    pub fn rerun_env(mut self, envs: &[(&str, &str)]) -> Self {
        let owned = |(k, v): &(&str, &str)| (k.to_string(), v.to_string());
        self.rerun_env = Some(envs.iter().map(owned).collect());
        self
    }
}

/// What one invocation said: its exit, the `[RIVET_*]` code and text of its `Error:` line, and everything it printed.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Said {
    pub exit: Option<i32>,
    pub code: Option<String>,
    pub line: String,
    pub text: String,
}

/// Read one finished invocation.
pub(crate) fn said(out: &std::process::Output) -> Said {
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let line = String::from_utf8_lossy(&out.stderr)
        .lines()
        .find(|l| l.starts_with("Error: "))
        .unwrap_or_default()
        .to_string();
    Said {
        exit: out.status.code(),
        code: error_code(&line),
        line,
        text,
    }
}

/// The registry code an `Error: [RIVET_*] ...` line carries.
fn error_code(line: &str) -> Option<String> {
    let rest = line.strip_prefix("Error: [RIVET_")?;
    let code = rest.split(']').next()?;
    let well_formed = !code.is_empty()
        && rest.len() > code.len()
        && code
            .chars()
            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_');
    well_formed.then(|| format!("RIVET_{code}"))
}

/// How an invocation ended, for a verdict line.
pub(crate) fn ended(s: &Said) -> String {
    match (s.code.as_deref(), s.exit) {
        (None, Some(0)) => "success (exit 0)".to_string(),
        (code, exit) => refusal(code, exit),
    }
}

/// Why `cycles` are not one and the same refusal `want`, else `None`.
pub(crate) fn not_the_refusal(cycles: &[&Said], want: Refused<'_>) -> Option<String> {
    for (n, s) in cycles.iter().enumerate() {
        if s.code.as_deref() != Some(want.code) || s.exit != Some(want.exit) {
            return Some(format!(
                "cycle {} ended with {}, expected {}",
                n + 1,
                ended(s),
                want.named()
            ));
        }
    }
    let first = cycles.first()?;
    cycles
        .iter()
        .position(|s| !same_words(&s.line, &first.line))
        .map(|n| format!("cycle {} refused in other words than cycle 1", n + 1))
}

/// An error line with its volatile tokens folded: the run id (`<export>_<yyyymmddThhmmss.mmm>_<pid>`) and the live SCN (`SCN <n>` or `SCN <n>..<m>`) differ per run.
fn fold_volatile(line: &str) -> String {
    static VOLATILE: std::sync::LazyLock<[(regex::Regex, &str); 2]> =
        std::sync::LazyLock::new(|| {
            [
                (
                    regex::Regex::new(r"_\d{8}T\d{6}\.\d{3}_\d+\b").unwrap(),
                    "_<run>",
                ),
                (
                    regex::Regex::new(r"\bSCN \d+(?:\.\.\d+)?").unwrap(),
                    "SCN <n>",
                ),
            ]
        });
    VOLATILE.iter().fold(line.to_string(), |text, (re, to)| {
        re.replace_all(&text, *to).into_owned()
    })
}

/// Whether two error lines say the same thing, the tokens each run has of its own apart.
pub(crate) fn same_words(a: &str, b: &str) -> bool {
    fold_volatile(a) == fold_volatile(b)
}

/// Collapse every run of whitespace, so a wrapped message still holds its sentence.
fn flat(s: &str) -> String {
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// The first remedy sentence the refusal text does not hold, else `None`.
pub(crate) fn missing_sentence<'s>(text: &str, sentences: &[&'s str]) -> Option<&'s str> {
    let text = flat(text);
    sentences.iter().copied().find(|s| !text.contains(&flat(s)))
}

/// Why `remedies` do not walk out of a refusal, else `None`: one named remedy must deliver the source, and one wrong remedy must be tried.
pub(crate) fn not_a_walk(remedies: &[Remedy<'_>]) -> Option<&'static str> {
    let leads_out = |r: &Remedy<'_>| r.named && r.then == Then::DeliversTheSource;
    if !remedies.iter().any(leads_out) {
        return Some("a refusal nothing leads out of: no named remedy delivers the source");
    }
    if remedies.iter().all(|r| r.named) {
        return Some("no wrong remedy: walk one plausible action the text does not name");
    }
    None
}

/// Why `after` is not the outcome a remedy declared from `refusal`, else `None`; a named remedy that left the refusal as it was changed nothing.
pub(crate) fn not_the_outcome(
    refusal: &Said,
    after: &Said,
    then: Then<'_>,
    named: bool,
) -> Option<String> {
    let unchanged = (after.exit, &after.code) == (refusal.exit, &refusal.code)
        && same_words(&after.line, &refusal.line);
    if named && unchanged {
        return Some("changed nothing: the invocation refused exactly as before".to_string());
    }
    let (ok, expected) = match then {
        Then::DeliversTheSource => (
            after.exit == Some(0),
            "exit 0 and the source delivered".to_string(),
        ),
        Then::Refuses(want) => (
            after.code.as_deref() == Some(want.code) && after.exit == Some(want.exit),
            want.named(),
        ),
    };
    (!ok).then(|| format!("ended with {}, expected {expected}", ended(after)))
}

/// The refusal text a refuse-then-remedy walk returns, and whether every remedy was applied: a remedy a Postgres state or a cloud destination cannot copy back is skipped, and what only it leaves behind is not there to grade.
pub struct Walk {
    said: String,
    skipped: usize,
}

impl Walk {
    /// `false` when a remedy was skipped (the skip is recorded for the gate's census): the cell's later assertions about what a remedy left behind do not apply.
    pub fn every_remedy_applied(&self) -> bool {
        self.skipped == 0
    }
}

impl std::ops::Deref for Walk {
    type Target = str;

    fn deref(&self) -> &str {
        &self.said
    }
}

impl std::fmt::Display for Walk {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.said)
    }
}

/// A copy of everything local a rig's runs read and write, and of the rig's builder.
struct RefusedState {
    builder: Rig,
    /// (the original directory or file, its copy).
    trees: Vec<(PathBuf, PathBuf)>,
    _hold: tempfile::TempDir,
}

impl Rig {
    /// This rig's builder over the same directory; its known-defect marker is the original's to answer for.
    fn builder_copy(&self) -> Rig {
        Rig {
            source_type: self.source_type,
            source_url: self.source_url.clone(),
            name: self.name.clone(),
            tables: self.tables.clone(),
            query: self.query.clone(),
            query_file: self.query_file.clone(),
            source_lines: self.source_lines.clone(),
            mode: self.mode.clone(),
            format: self.format,
            cdc_lines: self.cdc_lines.clone(),
            extra_lines: self.extra_lines.clone(),
            dest_override: self.dest_override.clone(),
            dest_precreate: self.dest_precreate,
            url_env: self.url_env.clone(),
            source_fields: self.source_fields.clone(),
            url_file: self.url_file.clone(),
            extra_exports: self.extra_exports.clone(),
            oracle_container_dir: self.oracle_container_dir.clone(),
            config_dir_override: self.config_dir_override.clone(),
            cwd_override: self.cwd_override.clone(),
            ckpt_override: self.ckpt_override.clone(),
            cloud_dest: self.cloud_dest.clone(),
            dest_prefix_unslashed: self.dest_prefix_unslashed,
            dest_settings: self.dest_settings.clone(),
            dest_stdout: self.dest_stdout,
            census_key: self.census_key.clone(),
            documents_were: self.documents_were.clone(),
            retyped: self.retyped.clone(),
            bin: self.bin.clone(),
            answers_apart: self.answers_apart,
            open_files: self.open_files,
            under: self.under.clone(),
            memory_kib: self.memory_kib,
            clock_back_s: self.clock_back_s,
            peak_memory: self.peak_memory.clone(),
            state: self.state.clone(),
            oracle_off: self.oracle_off.clone(),
            oracle_xfail: self.oracle_xfail.clone(),
            oracle_xfailed: std::cell::Cell::new(true),
            failed_run_leaves: self.failed_run_leaves.clone(),
            top_lines: self.top_lines.clone(),
            materialized_copies: self.materialized_copies.clone(),
            past_renders: self.past_renders.clone(),
            dir: self.dir.clone(),
        }
    }

    /// A second handle on this rig's export (same config, directory and state), for a live run that outlives a `&mut` walk of the first.
    pub fn twin(&self) -> Rig {
        self.builder_copy()
    }

    /// Apply a by-value builder edit in place, for a remedy that holds `&mut Rig`.
    pub fn rebuilt(&mut self, edit: impl FnOnce(Rig) -> Rig) {
        let fired = self.oracle_xfailed.replace(true);
        *self = edit(self.builder_copy());
        self.oracle_xfailed.set(fired);
    }

    /// The local directories and files this rig's runs read and write, outermost only.
    fn local_roots(&self) -> Vec<PathBuf> {
        let mut roots = vec![self.dir.path().to_path_buf()];
        roots.extend(self.config_dir_override.clone());
        roots.extend(self.dest_override.clone());
        roots.extend(self.ckpt_override.clone());
        let all = roots.clone();
        roots.retain(|r| !all.iter().any(|o| o != r && r.starts_with(o)));
        roots.dedup();
        roots
    }

    /// Copy the state the last invocation left.
    fn copy_refused_state(&self) -> RefusedState {
        let hold = tempfile::tempdir().expect("a directory for the refused state");
        let trees = self
            .local_roots()
            .into_iter()
            .enumerate()
            .map(|(i, root)| {
                let copy = hold.path().join(i.to_string());
                copy_files(&root, &copy);
                (root, copy)
            })
            .collect();
        RefusedState {
            builder: self.builder_copy(),
            trees,
            _hold: hold,
        }
    }

    /// Put the copied state back: the files, and the builder that rendered the config among them.
    fn put_back(&mut self, state: &RefusedState) {
        for (root, copy) in &state.trees {
            if root.is_dir() {
                std::fs::remove_dir_all(root).expect("clear the rig's directory");
            } else {
                let _ = std::fs::remove_file(root);
            }
            copy_files(copy, root);
        }
        let old = std::mem::replace(self, state.builder.builder_copy());
        self.oracle_xfailed.set(old.oracle_xfailed.replace(true));
        *self.past_renders.borrow_mut() = old.past_renders.take();
    }

    /// `check`, `doctor` and, for a batch export, `plan` refuse as `want` what the run would refuse.
    pub fn refused_before_the_run(&self, batch: bool, envs: &[(&str, &str)], want: Refused<'_>) {
        for command in ["check", "doctor", "plan"] {
            if command != "plan" || batch {
                eprintln!("rivet {command}");
                assert_refused(&self.cli_env(&[command], envs), want);
            }
        }
    }

    /// The batch export refuses as `want` in `check`, `doctor`, `plan` and the run itself.
    pub fn refused_by_every_command(&self, envs: &[(&str, &str)], want: Refused<'_>) {
        self.refused_before_the_run(true, envs, want);
        assert_refused(&self.cli_env(&["run"], envs), want);
    }

    /// A run refused at a revoked column of `table` left no part and no success marker, and every command refuses a query over all its columns.
    pub fn never_reads_a_revoked_column(self, table: &str, envs: &[(&str, &str)]) {
        let written = crate::common::files_under(&self.out_dir());
        let record = |f: &std::path::PathBuf| f.extension().is_some_and(|e| e == "json");
        assert!(written.iter().all(record), "{written:?}");
        let want = Refused::by_code("RIVET_SOURCE_COLUMNS_UNREADABLE", 1);
        self.query(&format!("SELECT * FROM {table}"))
            .refused_by_every_command(envs, want);
    }

    /// Run `argv`, which `want` must refuse: where it ends with success and the grade of what it left fails, the failure names the missing refusal first.
    fn expected_refused(
        &self,
        argv: &[&str],
        envs: &[(&str, &str)],
        want: Refused<'_>,
    ) -> std::process::Output {
        let ran = std::panic::AssertUnwindSafe(|| self.cli_env(argv, envs));
        std::panic::catch_unwind(ran).unwrap_or_else(|panic| {
            match panic.downcast_ref::<String>() {
                Some(grade) if grade.contains("rivet's own verdict was: exit Some(0)") => panic!(
                    "refuse-then-remedy: {argv:?} ended with success (exit 0), expected {}, and the grade of what it left failed\n{grade}",
                    want.named()
                ),
                _ => std::panic::resume_unwind(panic),
            }
        })
    }

    /// Refuse `argv` (`run`, `load`, ...) twice with the same exit, code and error line; then, for each remedy, put the refused state back, apply it and require the outcome it declares. Returns the refusal text and whether every remedy was applied.
    pub fn refuses_twice_then(
        &mut self,
        argv: &[&str],
        envs: &[(&str, &str)],
        want: Refused<'_>,
        remedies: Vec<Remedy<'_>>,
    ) -> Walk {
        let first = said(&self.expected_refused(argv, envs, want));
        let second = said(&self.expected_refused(argv, envs, want));
        if let Some(why) = not_the_refusal(&[&first, &second], want) {
            panic!(
                "refuse-then-remedy: {why}\n--- cycle 1:\n{}\n--- cycle 2:\n{}",
                first.text, second.text
            );
        }
        let sentences: Vec<&str> = remedies
            .iter()
            .filter(|r| r.named)
            .map(|r| r.sentence.as_str())
            .collect();
        if let Some(gone) = missing_sentence(&first.text, &sentences) {
            panic!(
                "refuse-then-remedy: the refusal no longer says `{gone}`: the remedy cell is stale ({})\n--- the refusal:\n{}",
                want.named(),
                first.text
            );
        }
        let delivers = remedies.iter().any(|r| r.then == Then::DeliversTheSource);
        assert!(
            !(delivers && self.oracle_off.is_some()),
            "refuse-then-remedy: `DeliversTheSource` is graded by the default oracle, which this rig turned off"
        );
        let uncopied = if self.cloud_dest.is_some() {
            Some("a cloud destination")
        } else if self.state_url(envs).is_some() {
            Some("a Postgres state")
        } else {
            None
        };
        let mut skipped = 0;
        let copied = remedies.iter().skip(1).any(|r| !r.in_place);
        let state = copied.then(|| self.copy_refused_state());
        for (n, remedy) in remedies.into_iter().enumerate() {
            let Remedy {
                sentence,
                named,
                then,
                apply,
                rerun,
                in_place,
                rerun_env,
            } = remedy;
            let sentence = if named {
                sentence
            } else {
                format!("(wrong) {sentence}")
            };
            if n > 0 {
                if let (Some(what), false) = (uncopied, in_place) {
                    crate::common::skip_live(&format!(
                        "refuse-then-remedy: remedy `{sentence}` not applied, {what} cannot be copied back to the refused state"
                    ));
                    skipped += 1;
                    continue;
                }
                if let (Some(state), false) = (&state, in_place) {
                    self.put_back(state);
                }
                let again = said(&self.cli_env(argv, envs));
                if let Some(why) = not_the_refusal(&[&first, &again], want) {
                    panic!(
                        "refuse-then-remedy: the refused state did not come back before remedy `{sentence}` (an earlier remedy changed the source?): {why}\n{}",
                        again.text
                    );
                }
            }
            apply(self);
            let rerun: Option<Vec<&str>> = rerun
                .as_ref()
                .map(|a| a.iter().map(String::as_str).collect());
            let rerun_env: Option<Vec<(&str, &str)>> = rerun_env
                .as_ref()
                .map(|e| e.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect());
            let after = said(&self.cli_env(
                rerun.as_deref().unwrap_or(argv),
                rerun_env.as_deref().unwrap_or(envs),
            ));
            if let Some(why) = not_the_outcome(&first, &after, then, named) {
                panic!(
                    "refuse-then-remedy: remedy `{sentence}` {why}\n{}",
                    after.text
                );
            }
        }
        Walk {
            said: first.text,
            skipped,
        }
    }

    /// [`Rig::refuses_twice_then`] for a sabotage cell: a named remedy must deliver the source and a wrong remedy must be walked.
    pub fn refuses_twice_and_walks_out(
        &mut self,
        argv: &[&str],
        envs: &[(&str, &str)],
        want: Refused<'_>,
        remedies: Vec<Remedy<'_>>,
    ) -> Walk {
        if let Some(why) = not_a_walk(&remedies) {
            panic!("refusal walk: {why} ({})", want.named());
        }
        self.refuses_twice_then(argv, envs, want, remedies)
    }
}

/// Copy `from` (a directory's files, or one file) to `to`.
fn copy_files(from: &Path, to: &Path) {
    let files = if from.is_dir() {
        std::fs::create_dir_all(to).expect("the copy's directory");
        crate::common::runner::files_under(from)
    } else if from.is_file() {
        vec![from.to_path_buf()]
    } else {
        Vec::new()
    };
    for f in files {
        let dst = match f.strip_prefix(from) {
            Ok(rel) if !rel.as_os_str().is_empty() => to.join(rel),
            _ => to.to_path_buf(),
        };
        std::fs::create_dir_all(dst.parent().expect("a file has a parent")).expect("mkdir");
        std::fs::copy(&f, &dst).unwrap_or_else(|e| panic!("copy {}: {e}", f.display()));
    }
}

/// A run that exits 0 and says once, by name, which `columns` of `table` its account may not read.
pub fn assert_names_the_columns_left_out(out: &std::process::Output, table: &str, columns: &str) {
    let said = String::from_utf8_lossy(&out.stderr);
    let line =
        format!("`{table}`: not delivered, because this account may not SELECT them: {columns}.");
    assert!(
        out.status.success() && said.matches(&line).count() == 1,
        "the run names each column it leaves out, once ({line}): {said}"
    );
}

#[cfg(test)]
mod tests {
    use super::{
        Refused, Remedy, Rig, Said, Then, assert_refused, missing_sentence, not_a_walk,
        not_the_outcome, not_the_refusal, said, same_words,
    };

    const WANT: Refused<'_> = Refused::by_code("RIVET_STATE_RUN_IN_PROGRESS", 5);

    fn refusal(exit: i32, stderr: &str) -> Said {
        use std::os::unix::process::ExitStatusExt as _;
        said(&std::process::Output {
            status: std::process::ExitStatus::from_raw(exit << 8),
            stdout: b"summary\n".to_vec(),
            stderr: stderr.as_bytes().to_vec(),
        })
    }

    const CODED: &str = "WARN something\nError: [RIVET_STATE_RUN_IN_PROGRESS] export 'x' is running. Wait for it, or run `rivet state reset-chunks`.\n";

    #[test]
    fn refusals_differing_only_in_the_live_scn_say_the_same_words() {
        let gap = |end: u64| {
            format!(
                "oracle cdc: no redo log covers SCN 100..{end} \u{2014} the archived logs are gone"
            )
        };
        assert!(same_words(&gap(500), &gap(900)));
        assert!(!same_words(
            &gap(500),
            &gap(900).replace("are gone", "are kept")
        ));
        assert!(!same_words(
            &gap(500),
            &gap(500).replace("SCN 100", "LSN 100")
        ));
    }

    #[test]
    fn two_identical_coded_refusals_are_the_refusal() {
        let (a, b) = (refusal(5, CODED), refusal(5, CODED));
        assert_eq!(a.code.as_deref(), Some(WANT.code));
        assert_eq!(not_the_refusal(&[&a, &b], WANT), None);
    }

    #[test]
    fn a_second_cycle_that_passes_is_not_a_refusal_that_holds() {
        let (a, b) = (refusal(5, CODED), refusal(0, ""));
        let why = not_the_refusal(&[&a, &b], WANT).expect("the second cycle passed");
        assert_eq!(
            why,
            "cycle 2 ended with success (exit 0), expected refused[RIVET_STATE_RUN_IN_PROGRESS exit 5]"
        );
    }

    #[test]
    fn the_right_text_with_no_code_is_not_the_refusal() {
        let uncoded = CODED.replace("[RIVET_STATE_RUN_IN_PROGRESS] ", "");
        let (a, b) = (refusal(5, &uncoded), refusal(5, &uncoded));
        let why = not_the_refusal(&[&a, &b], WANT).expect("no code");
        assert_eq!(
            why,
            "cycle 1 ended with refused[uncoded exit 5], expected refused[RIVET_STATE_RUN_IN_PROGRESS exit 5]"
        );
    }

    #[test]
    #[should_panic(
        expected = "refusal contract: the invocation ended with refused[uncoded exit 1], expected refused[RIVET_STATE_RUN_IN_PROGRESS exit 5]"
    )]
    fn one_refusal_is_held_to_its_code_too() {
        use std::os::unix::process::ExitStatusExt as _;
        assert_refused(
            &std::process::Output {
                status: std::process::ExitStatus::from_raw(1 << 8),
                stdout: Vec::new(),
                stderr: b"Error: export 'x' is running\n".to_vec(),
            },
            WANT,
        );
    }

    #[test]
    fn the_right_code_under_another_exit_or_other_words_is_not_the_refusal() {
        let (a, b) = (refusal(1, CODED), refusal(1, CODED));
        assert!(not_the_refusal(&[&a, &b], WANT).is_some());
        let reworded = CODED.replace("is running", "runs elsewhere");
        let (a, b) = (refusal(5, CODED), refusal(5, &reworded));
        assert_eq!(
            not_the_refusal(&[&a, &b], WANT).as_deref(),
            Some("cycle 2 refused in other words than cycle 1")
        );
    }

    #[test]
    fn a_code_is_read_only_from_a_bracketed_prefix_of_the_error_line() {
        for line in [
            "Error: RIVET_STATE_RUN_IN_PROGRESS happened",
            "Error: see [RIVET_STATE_RUN_IN_PROGRESS]",
            "Error: [RIVET_state] x",
            "Error: [RIVET_",
            "WARN [RIVET_STATE_RUN_IN_PROGRESS] x",
        ] {
            assert_eq!(refusal(5, line).code, None, "{line}");
        }
    }

    #[test]
    fn a_remedy_sentence_the_text_lost_is_reported() {
        let text = refusal(5, CODED).text;
        let kept = "Wait for it, or run `rivet state reset-chunks`.";
        assert_eq!(missing_sentence(&text, &[kept]), None);
        assert_eq!(
            missing_sentence(&text.replace('\n', "\n   "), &[kept]),
            None
        );
        let gone = "Pass --force to override";
        assert_eq!(missing_sentence(&text, &[kept, gone]), Some(gone));
    }

    #[test]
    fn a_remedy_that_changes_nothing_fails_whatever_outcome_it_declared() {
        let before = refusal(5, CODED);
        for then in [Then::DeliversTheSource, Then::Refuses(WANT)] {
            let why =
                not_the_outcome(&before, &refusal(5, CODED), then, true).expect("a no-op remedy");
            assert!(why.starts_with("changed nothing"), "{why}");
        }
    }

    #[test]
    fn a_remedy_is_held_to_the_outcome_it_declared() {
        let before = refusal(5, CODED);
        let other = Refused::by_code("RIVET_STATE_INTERRUPTED_RUN_OWNER_MISMATCH", 5);
        let blocked = refusal(
            5,
            "Error: [RIVET_STATE_INTERRUPTED_RUN_OWNER_MISMATCH] no\n",
        );
        assert_eq!(
            not_the_outcome(&before, &refusal(0, ""), Then::DeliversTheSource, true),
            None
        );
        assert_eq!(
            not_the_outcome(&before, &blocked, Then::Refuses(other), true),
            None
        );
        assert_eq!(
            not_the_outcome(&before, &blocked, Then::DeliversTheSource, true).as_deref(),
            Some(
                "ended with refused[RIVET_STATE_INTERRUPTED_RUN_OWNER_MISMATCH exit 5], expected exit 0 and the source delivered"
            )
        );
        assert_eq!(
            not_the_outcome(&before, &refusal(0, ""), Then::Refuses(other), true).as_deref(),
            Some(
                "ended with success (exit 0), expected refused[RIVET_STATE_INTERRUPTED_RUN_OWNER_MISMATCH exit 5]"
            )
        );
    }

    #[test]
    fn a_wrong_remedy_may_leave_the_refusal_as_it_was_and_is_held_to_its_outcome() {
        let before = refusal(5, CODED);
        assert_eq!(
            not_the_outcome(&before, &refusal(5, CODED), Then::Refuses(WANT), false),
            None
        );
        assert_eq!(
            not_the_outcome(&before, &refusal(0, ""), Then::DeliversTheSource, false),
            None
        );
        assert_eq!(
            not_the_outcome(&before, &refusal(0, ""), Then::Refuses(WANT), false).as_deref(),
            Some(
                "ended with success (exit 0), expected refused[RIVET_STATE_RUN_IN_PROGRESS exit 5]"
            )
        );
        assert_eq!(
            not_the_outcome(&before, &refusal(5, CODED), Then::DeliversTheSource, false).as_deref(),
            Some(
                "ended with refused[RIVET_STATE_RUN_IN_PROGRESS exit 5], expected exit 0 and the source delivered"
            )
        );
    }

    #[test]
    fn a_walk_needs_a_named_remedy_that_delivers_and_a_wrong_one() {
        let named = |then| Remedy::new("Wait for it", then, |_| {});
        let wrong = |then| Remedy::wrong("deletes the destination", then, |_| {});
        assert_eq!(
            not_a_walk(&[named(Then::DeliversTheSource), wrong(Then::Refuses(WANT))]),
            None
        );
        assert_eq!(
            not_a_walk(&[named(Then::Refuses(WANT)), wrong(Then::DeliversTheSource)]),
            Some("a refusal nothing leads out of: no named remedy delivers the source")
        );
        assert_eq!(
            not_a_walk(&[named(Then::DeliversTheSource)]),
            Some("no wrong remedy: walk one plausible action the text does not name")
        );
        assert!(not_a_walk(&[]).is_some());
    }

    #[test]
    #[should_panic(expected = "refusal walk: no wrong remedy")]
    fn a_walk_without_a_wrong_remedy_is_refused_before_anything_runs() {
        let mut rig = Rig::pg_batch("remedy_walk");
        rig.refuses_twice_and_walks_out(
            &["run"],
            &[],
            WANT,
            vec![Remedy::new("Wait for it", Then::DeliversTheSource, |_| {})],
        );
    }

    #[test]
    fn the_refused_state_comes_back_files_and_builder() {
        let ckpt = tempfile::tempdir().unwrap();
        let mut rig = Rig::pg_batch("remedy_copy")
            .export_line("chunk_size: 5")
            .checkpoint_path(ckpt.path().join("x.ckpt"));
        let cfg = rig.config_path();
        let refused_yaml = std::fs::read_to_string(&cfg).unwrap();
        std::fs::write(rig.out_dir().join("part-0.parquet"), b"refused").unwrap();
        std::fs::write(rig.checkpoint(), b"anchor").unwrap();
        let state = rig.copy_refused_state();

        rig.replace_export_line("chunk_size", "chunk_size: 9");
        assert_ne!(
            std::fs::read_to_string(rig.config_path()).unwrap(),
            refused_yaml
        );
        std::fs::write(rig.out_dir().join("part-0.parquet"), b"remedied").unwrap();
        std::fs::write(rig.out_dir().join("part-1.parquet"), b"new").unwrap();
        std::fs::remove_file(rig.checkpoint()).unwrap();

        rig.put_back(&state);
        assert_eq!(
            std::fs::read_to_string(rig.config_path()).unwrap(),
            refused_yaml
        );
        assert_eq!(
            std::fs::read(rig.out_dir().join("part-0.parquet")).unwrap(),
            b"refused"
        );
        assert!(!rig.out_dir().join("part-1.parquet").exists());
        assert_eq!(std::fs::read(rig.checkpoint()).unwrap(), b"anchor");
    }

    #[test]
    fn a_known_defect_marker_survives_the_copy_and_answers_once() {
        let mut rig = Rig::pg_batch("remedy_marker");
        rig.oracle_xfail = Some(("delivered-only rows".into(), "a probe marker".into()));
        rig.config_path();
        let state = rig.copy_refused_state();
        rig.oracle_xfailed.set(true);
        rig.put_back(&state);
        assert!(rig.oracle_xfailed.get(), "a fired marker stays fired");
        assert!(rig.oracle_xfail.is_some());
    }
}
