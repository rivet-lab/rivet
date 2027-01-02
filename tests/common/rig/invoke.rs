//! INVOKE — the single execution seam. Every method that reaches the rivet
//! binary bottoms out in run_argv/cli_argv -> invoke_command -> invoke; the
//! CDC conformance gate DERIVES its capture markers from the `pub fn`
//! run*/cli*/spawn* names in this file (cdc_conformance_gate.rs), so a new
//! runner method is born graded.

use crate::common::rig::*;

impl Rig {
    /// argv for a `run` invocation: `run --config <cfg> <extra…>`.
    fn run_argv(&self, extra: &[&str]) -> Vec<String> {
        let cfg = self.config_path();
        let mut v = vec![
            "run".to_string(),
            "--config".to_string(),
            cfg.display().to_string(),
        ];
        v.extend(extra.iter().map(|a| a.to_string()));
        v
    }

    /// argv for a non-`run` subcommand: `<args…> --config <cfg>` (clap accepts the flag in any position); `apply` takes a plan and `init` writes a config, so neither gets one, nor does an argv that names its own.
    pub(super) fn cli_argv(&self, args: &[&str]) -> Vec<String> {
        let cfg = self.config_path();
        let mut v: Vec<String> = args.iter().map(|a| a.to_string()).collect();
        let own = matches!(args.first(), Some(&("apply" | "init"))) || args.contains(&"--config");
        if !own {
            v.push("--config".to_string());
            v.push(cfg.display().to_string());
        }
        v
    }

    /// This rig's rivet command with its binary, state and open-file cap, not yet wrapped for measuring.
    pub(super) fn rivet_command(
        &self,
        argv: &[String],
        envs: &[(&str, &str)],
    ) -> std::process::Command {
        let envs = &self.with_state(envs);
        let cmd = match &self.bin {
            Some(bin) => crate::common::runner::rivet_command_as(bin, argv, envs),
            None => crate::common::runner::rivet_command(argv, envs),
        };
        let mut cmd = match self.open_files {
            Some(most) => crate::common::child_process::with_cap(&cmd, "-n", most),
            None => cmd,
        };
        if let Some(back) = self.clock_back_s {
            crate::common::rig::clock::set_clock_back(&mut cmd, back);
        }
        let cmd = match self.memory_kib {
            Some(most) => crate::common::child_process::with_cap(&cmd, "-v", most),
            None => cmd,
        };
        match self.under.split_first() {
            Some((program, lead)) => {
                let lead: Vec<&str> = lead.iter().map(String::as_str).collect();
                crate::common::child_process::wrapped(&cmd, program, &lead)
            }
            None => cmd,
        }
    }

    /// The command for a run waited to its end, measured when the rig asks for it.
    fn invoke_command(&self, argv: &[String], envs: &[(&str, &str)]) -> std::process::Command {
        let cmd = self.rivet_command(argv, envs);
        match &self.peak_memory {
            Some(memory) => memory.wrap(&cmd),
            None => cmd,
        }
    }

    /// The command for a run the test signals, kills or reads the pid of; refuses a rig that measures.
    pub(super) fn signalable_command(
        &self,
        argv: &[String],
        envs: &[(&str, &str)],
    ) -> std::process::Command {
        crate::common::child_process::with_rivet_pid(
            self.rivet_command(argv, envs),
            self.peak_memory.as_deref(),
        )
    }

    /// A second handle on this rig's export whose invocations run the previous release (`RIVET_PREV_RELEASE_BIN`); `None`, with the skip recorded, when it is unset.
    pub fn as_previous_release(&self) -> Option<Rig> {
        self.as_release(
            "RIVET_PREV_RELEASE_BIN",
            "no previous-release binary to run beside this tree's",
        )
    }

    /// The same handle on the pinned release of an older state schema (`RIVET_MIGRATION_CARRIER_BIN`), so a migration lies between it and this tree.
    pub fn as_migration_carrier(&self) -> Option<Rig> {
        self.as_release(
            "RIVET_MIGRATION_CARRIER_BIN",
            "no pinned older-schema release to migrate from",
        )
    }

    /// The same handle on the pinned lease-era release (`RIVET_LEASE_CARRIER_BIN`): it holds the leases this tree's migration waits for, writes an older state schema, still advances a slot past its checkpoint (#649), and stages Mongo change positions as `_data` only (before #736).
    pub fn as_lease_carrier(&self) -> Option<Rig> {
        self.as_release(
            "RIVET_LEASE_CARRIER_BIN",
            "no pinned lease-era release to run beside this tree's",
        )
    }

    /// A twin that runs the binary `var` names; `None`, with the skip recorded, when it is unset.
    fn as_release(&self, var: &str, what: &str) -> Option<Rig> {
        let Ok(bin) = std::env::var(var) else {
            crate::common::skip_live(&format!("{var} unset: {what}"));
            return None;
        };
        // Absolute: a cell that runs in its own directory (`Rig::in_dir`) spawns by this path.
        let bin = std::fs::canonicalize(&bin).unwrap_or_else(|_| PathBuf::from(&bin));
        assert!(
            bin.is_file(),
            "{var}={} names no file: the pinned release was not downloaded (make release-oracle-prev-bin)",
            bin.display()
        );
        assert!(
            bin != Path::new(crate::common::runner::rivet_bin()),
            "{var}={} is this tree's own binary, not another rivet",
            bin.display()
        );
        let mut old = self.twin();
        old.bin = Some(bin);
        Some(old)
    }

    /// The `[major, minor, patch]` of the release this handle's binary is, read from `rivet --version`.
    pub fn release_version(&self) -> [u64; 3] {
        let out = self
            .rivet_command(&["--version".to_string()], &[])
            .output()
            .expect("run `rivet --version`");
        parse_release_version(&String::from_utf8_lossy(&out.stdout))
    }

    /// Whether this handle's binary is release `from` or a later one.
    pub fn is_release_from(&self, from: [u64; 3]) -> bool {
        self.release_version() >= from
    }

    /// Run to completion and collect the output.
    fn invoke(&self, argv: &[String], envs: &[(&str, &str)]) -> std::process::Output {
        self.invoke_in(argv, envs, self.cwd_override.as_deref())
    }

    /// The one blocking bracket: snapshot, run (in `cwd` when given), absorb config writes, grade by the exit.
    fn invoke_in(
        &self,
        argv: &[String],
        envs: &[(&str, &str)],
        cwd: Option<&std::path::Path>,
    ) -> std::process::Output {
        let mut case = self.oracle_begin(argv, envs, cwd);
        let mut cmd = self.invoke_command(argv, envs);
        if let Some(dir) = cwd {
            cmd.current_dir(dir);
        }
        let (pid, out) = crate::common::runner::output_of(&mut cmd);
        if let Some(case) = case.as_mut() {
            case.ran_as(pid);
        }
        // rivet itself may write into the config (`plan` annotates wave-less
        // configs even without --annotate-waves) — absorb it so the hand-edit
        // guard keeps firing only on edits made OUTSIDE an invocation.
        self.absorb_product_config_writes();
        self.oracle_settle(case, out.status, &out.stdout, &out.stderr, envs);
        self.held_to_the_pre_run_commands(argv, envs, cwd, &out);
        out
    }

    /// Run an ARBITRARY subcommand against this rig's config: `rivet <args…>
    /// --config <cfg>`.
    ///
    /// NOT for `apply`, which takes a PLAN PATH rather than `--config` — that is
    /// [`Rig::apply_env`]'s job. This method appends the config flag, so it
    /// fits the subcommands that read one: `plan`, `check`, `validate`, `doctor`.
    ///
    /// `run_args`/`run_args_env` hard-code the `run` subcommand, so a test for
    /// `check`, `validate`, `doctor` or `init` had no way through the rig and
    /// dropped to a raw `Command`. The config flag is appended, which clap
    /// accepts in any position.
    pub fn cli(&self, args: &[&str]) -> std::process::Output {
        self.cli_env(args, &[])
    }

    /// [`Rig::cli`] with environment variables — needed wherever the config
    /// declares `url_env:`, since the process must be able to resolve it.
    pub fn cli_env(&self, args: &[&str], envs: &[(&str, &str)]) -> std::process::Output {
        self.invoke(&self.cli_argv(args), envs)
    }

    /// `rivet <argv…>` word for word, the config path among the words: a command line taken from a page.
    pub fn cli_as_written(&self, argv: &[String], envs: &[(&str, &str)]) -> std::process::Output {
        self.invoke(argv, envs)
    }

    /// `rivet plan --export <this rig's export> --format json --output <out>`,
    /// plus `extra` args (`--param k=v`, `--annotate-waves`, …).
    ///
    /// The plan→apply pair is the one CLI flow whose two halves take DIFFERENT
    /// subjects — `plan` reads the config, `apply` reads the artifact — so a
    /// test that wants the round trip had to spell the six-flag `plan`
    /// invocation itself and then drop out of the rig entirely for `apply`
    /// (every call site in `live_plan_apply.rs` does exactly that). The export
    /// name comes from the rig rather than the caller, which is what keeps the
    /// artifact, the destination and the `export_metrics` rows talking about the
    /// same export.
    pub fn plan_json_env(
        &self,
        out: &Path,
        extra: &[&str],
        envs: &[(&str, &str)],
    ) -> std::process::Output {
        let out = out.to_str().expect("plan output path must be utf-8");
        let mut args: Vec<&str> = vec![
            "plan",
            "--export",
            self.name.as_str(),
            "--format",
            "json",
            "--output",
            out,
        ];
        args.extend_from_slice(extra);
        self.cli_env(&args, envs)
    }

    /// `rivet apply <plan.json>` plus `extra` args (`--force`, `--resume`), with
    /// `envs` set — the counterpart of [`Rig::plan_json_env`].
    ///
    /// The ONE subcommand that takes a PLAN PATH instead of `--config`, which is
    /// why it cannot go through [`Rig::cli_env`] (that appends `--config`) and
    /// why it needs its own method rather than a raw `Command`. It still belongs
    /// on the rig: `apply` writes into the rig's destination and opens
    /// `.rivet_state.db` next to the rig's CONFIG (the artifact records the
    /// config path), so the read-backs a test does afterwards — `out_dir()`,
    /// the state DB — are the rig's, not the plan file's.
    ///
    /// `envs` is not optional in practice: a plan/apply round trip needs
    /// [`Rig::source_url_env`] (an inline URL is redacted into the artifact and
    /// apply then cannot reconnect), so the variable must be set on BOTH legs.
    pub fn apply_env(
        &self,
        plan: &Path,
        extra: &[&str],
        envs: &[(&str, &str)],
    ) -> std::process::Output {
        let mut argv: Vec<String> = vec![
            "apply".into(),
            plan.to_str().expect("plan path must be utf-8").into(),
        ];
        argv.extend(extra.iter().map(|s| s.to_string()));
        // Through `invoke`, like every other runner: the harness audit found this
        // method routed around invoke_command (via runner::run_rivet_env), which
        // both falsified the module header's "every method bottoms out in invoke"
        // claim and skipped absorb_product_config_writes — an apply that touched
        // the config would false-trip the hand-edit guard at the next
        // materialization. `apply` EXECUTES an export, so it is a capture; the
        // conformance gate's derivation now includes the `apply*` prefix.
        self.invoke(&argv, envs)
    }

    /// Run `rivet run --config <rig cfg>` plus `extra` args, with `envs` set.
    ///
    /// The affordance the crash-recovery files were bypassing the rig for: they
    /// built their YAML through `Rig` and then dropped to a raw
    /// `Command::new(RIVET_BIN)` because the rig could express an env var OR a
    /// config, never extra ARGS (`--export`, `--resume`) alongside a fault
    /// injection. That one gap accounted for most of the hand-rolled invocations
    /// in `live_chunked_recovery.rs` and its siblings.
    pub fn run_args_env(&self, extra: &[&str], envs: &[(&str, &str)]) -> std::process::Output {
        self.invoke(&self.run_argv(extra), envs)
    }

    /// `run_args_env` with no env — a plain run with extra flags.
    pub fn run_args(&self, extra: &[&str]) -> std::process::Output {
        self.run_args_env(extra, &[])
    }

    /// `rivet load --config <cfg>` plus `extra` flags.
    fn load_argv(&self, extra: &[&str]) -> Vec<String> {
        let cfg = self.config_path();
        let mut v = vec![
            "load".to_string(),
            "--config".to_string(),
            cfg.display().to_string(),
        ];
        v.extend(extra.iter().map(|a| a.to_string()));
        v
    }

    /// `rivet load` with extra flags and environment — the load leg's
    /// counterpart to [`Rig::run_args_env`].
    ///
    /// Warehouse tests were each spelling `cli_env(&["load", …])`, which is the
    /// per-file command wrapper the rig exists to remove; `RIVET_STATE_URL` is
    /// an env var, so the env-carrying form is the one that has to exist.
    pub fn load_args_env(&self, extra: &[&str], envs: &[(&str, &str)]) -> std::process::Output {
        self.invoke(&self.load_argv(extra), envs)
    }

    /// `load_args_env` with no env — a plain load with extra flags.
    pub fn load_args(&self, extra: &[&str]) -> std::process::Output {
        self.load_args_env(extra, &[])
    }

    /// Load and assert it succeeded, surfacing stderr on failure.
    pub fn load_ok(&self, extra: &[&str], envs: &[(&str, &str)]) {
        let out = self.load_args_env(extra, envs);
        assert!(
            out.status.success(),
            "rig load failed for '{}':\n{}",
            self.name,
            String::from_utf8_lossy(&out.stderr)
        );
    }

    /// Run with the child's WORKING DIRECTORY set — the seam for path-resolution
    /// contracts.
    ///
    /// A relative path in a config is resolved by SOMETHING, and which something is
    /// a contract worth testing: `cdc.checkpoint: ./x.ckpt` was resolved against the
    /// process CWD until round 9 measured the cost (the same config run from a cron
    /// entry and from a shell looked in two places, found nothing the second time,
    /// and re-anchored at the current log position — three green runs delivered
    /// `[3]` of `[1,2,3]`). Every other rig entry point inherits the test harness's
    /// own directory, so nothing could express the case; two hand-rolled
    /// `Command::new(RIVET_BIN)` sites did, and the rig-adoption guard rightly
    /// refused them.
    pub fn run_in_dir(&self, dir: &std::path::Path) -> std::process::Output {
        self.invoke_in(&self.run_argv(&[]), &[], Some(dir))
    }

    /// [`Rig::run_in_dir`] for any OTHER subcommand — `doctor`, `check`, `validate`.
    ///
    /// A diagnostic must answer about the file the RUN will open. `rivet doctor`
    /// resolved `cdc.checkpoint:` against the process working directory while the
    /// run resolved it against the config's, so the same config graded green from
    /// one shell and described a different file from another — and the ABSENT
    /// answer is this check's green one ("no checkpoint yet — the first run pins
    /// the open position"). `run_in_dir` could express the run half of that pair
    /// and nothing could express the diagnostic half.
    pub fn cli_in_dir(&self, args: &[&str], dir: &std::path::Path) -> std::process::Output {
        self.invoke_in(&self.cli_argv(args), &[], Some(dir))
    }

    /// Run with an extra environment variable (fault injection); returns the
    /// raw output — the caller asserts success or failure.
    pub fn run_with_env(&self, key: &str, val: &str) -> std::process::Output {
        self.run_args_env(&[], &[(key, val)])
    }

    /// Run with SEVERAL extra environment variables (e.g. RIVET_STATE_URL to pick the
    /// Postgres state backend AND RIVET_TEST_PANIC_AT to inject a crash in one run);
    /// returns the raw output — the caller asserts success or failure.
    pub fn run_with_envs(&self, envs: &[(&str, &str)]) -> std::process::Output {
        self.run_args_env(&[], envs)
    }

    /// [`Rig::run_with_envs`] under a WALL-CLOCK CEILING — `None` if the child
    /// had to be killed.
    ///
    /// `run_with_envs` bottoms out in `Command::output()`, which blocks with no
    /// timeout. That is fine for a test whose failure mode is a wrong value, and
    /// wrong for one whose failure mode is a HANG: the governor deadlock
    /// (`governor_does_not_deadlock_when_chunks_fail`) is a live regression
    /// class, and a test that hangs while holding `quiet_window_guard` converts
    /// one red test into an indefinite stall of every test that takes the same
    /// cross-process lock — plus, for the pressure tests, a background writer
    /// that keeps hammering the shared server forever.
    ///
    /// stdout/stderr go to FILES rather than pipes: polling `try_wait` while a
    /// child fills a pipe buffer nobody drains is its own deadlock (the reason
    /// the hand-rolled watchdogs in `live_governor.rs` redirect to a file).
    pub fn run_with_envs_bounded(
        &self,
        envs: &[(&str, &str)],
        timeout: std::time::Duration,
    ) -> Option<std::process::Output> {
        self.bounded(&self.run_argv(&[]), envs, timeout)
    }

    /// [`Rig::run_with_envs_bounded`] for any subcommand.
    pub fn cli_bounded(
        &self,
        args: &[&str],
        envs: &[(&str, &str)],
        timeout: std::time::Duration,
    ) -> Option<std::process::Output> {
        self.bounded(&self.cli_argv(args), envs, timeout)
    }

    /// The output of `argv`, or `None` when it was killed at `timeout`.
    fn bounded(
        &self,
        argv: &[String],
        envs: &[(&str, &str)],
        timeout: std::time::Duration,
    ) -> Option<std::process::Output> {
        let out_path = self.dir.path().join("bounded.stdout");
        let err_path = self.dir.path().join("bounded.stderr");
        let mut cmd = self.signalable_command(argv, envs);
        cmd.stdout(std::fs::File::create(&out_path).expect("bounded stdout file"))
            .stderr(std::fs::File::create(&err_path).expect("bounded stderr file"));
        let case = self.oracle_begin(argv, envs, None);
        let mut child = cmd.spawn().expect("spawn rivet binary");
        let start = std::time::Instant::now();
        loop {
            if let Some(status) = child.try_wait().expect("try_wait rivet") {
                self.absorb_product_config_writes();
                let out = std::process::Output {
                    status,
                    stdout: std::fs::read(&out_path).unwrap_or_default(),
                    stderr: std::fs::read(&err_path).unwrap_or_default(),
                };
                self.oracle_settle(case, out.status, &out.stdout, &out.stderr, envs);
                return Some(out);
            }
            if start.elapsed() >= timeout {
                let _ = child.kill();
                let _ = child.wait();
                if let Some(case) = &case {
                    case.ungraded("killed at its wall-clock ceiling");
                }
                // Absorb on the KILL path too: a product config write that
                // landed before the timeout would otherwise false-trip the
                // hand-edit guard at the next materialization.
                self.absorb_product_config_writes();
                return None;
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
    }

    /// Spawn `rivet run` and hand back the LIVE child; what it prints is kept for [`Spawned::wait_with_output`].
    ///
    /// For tests that must act on a running process — signal it, inspect its
    /// children, watch the staged `.tmp` appear — rather than wait for an exit
    /// status. `run_args_env` blocks until completion and so cannot express them.
    /// The caller reaps it through [`Spawned`]; the reaping grades the run by its exit like any other.
    pub fn spawn_args_env(&self, extra: &[&str], envs: &[(&str, &str)]) -> Spawned<'_> {
        static SPAWNED: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let n = SPAWNED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let said = ["stdout", "stderr"].map(|s| self.dir.path().join(format!("spawned-{n}.{s}")));
        let argv = self.run_argv(extra);
        let mut case = self.oracle_begin(&argv, envs, None);
        let child = self
            .signalable_command(&argv, envs)
            .stdout(std::fs::File::create(&said[0]).expect("spawned stdout file"))
            .stderr(std::fs::File::create(&said[1]).expect("spawned stderr file"))
            .spawn()
            .expect("spawn rivet");
        if let Some(case) = case.as_mut() {
            case.ran_as(child.id());
        }
        live_children(|live| live.push((canonical(&self.config_path()), child.id())));
        Spawned {
            rig: self,
            child,
            case,
            said,
            envs: envs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        }
    }

    /// Run rivet; panic unless it succeeds.
    pub fn run_ok(&self) {
        let out = self.run_args(&[]);
        assert!(
            out.status.success(),
            "rig run failed for '{}':\n{}",
            self.name,
            String::from_utf8_lossy(&out.stderr)
        );
    }

    /// Run rivet; panic unless it succeeds, and return what it SAID.
    ///
    /// The oracle for a WARNING: a warning by definition rides on a successful run,
    /// so `run_ok` (which throws the output away) and `run_expect_fail` (which
    /// demands a non-zero exit) both grade the wrong thing. Tests that hand-rolled
    /// `Command::new(RIVET_BIN)` to read stderr off a green run are what this
    /// replaces.
    pub fn run_ok_capture(&self) -> String {
        let out = self.run_args(&[]);
        let said = format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(
            out.status.success(),
            "rig run failed for '{}':\n{said}",
            self.name
        );
        said
    }

    /// Run rivet expecting a loud failure; returns combined output.
    pub fn run_expect_fail(&self) -> String {
        let out = self.run_args(&[]);
        assert!(
            !out.status.success(),
            "rig run for '{}' was expected to fail",
            self.name
        );
        format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        )
    }

    /// Run rivet; return the raw output without asserting either way — for tests
    /// whose VALID outcomes include both success and a loud failure (e.g. a
    /// mid-stream outage that rivet may either retry through or safely refuse).
    pub fn run(&self) -> std::process::Output {
        self.run_args(&[])
    }

    /// [`Rig::run_args_env`] while the cdc-standby primary logs a running-transactions snapshot every 300 ms (what a slot created on its standby waits for).
    pub fn run_nudged(&self, envs: &[(&str, &str)]) -> std::process::Output {
        use std::sync::atomic::{AtomicBool, Ordering};
        let stop = std::sync::Arc::new(AtomicBool::new(false));
        let nudger = {
            let stop = stop.clone();
            std::thread::spawn(move || {
                let mut c = postgres::Client::connect(
                    crate::common::env::PG_STANDBY_PRIMARY_URL,
                    postgres::NoTls,
                )
                .expect("connect the cdc-standby primary");
                while !stop.load(Ordering::Relaxed) {
                    let _ = c.execute("SELECT pg_log_standby_snapshot()", &[]);
                    std::thread::sleep(std::time::Duration::from_millis(300));
                }
            })
        };
        let out = self.run_args_env(&[], envs);
        stop.store(true, Ordering::Relaxed);
        nudger.join().expect("the standby nudger");
        out
    }

    /// argv of `rivet cdc` over this CDC rig's own source, table and stream identity (slot, capture instance, server id).
    pub(crate) fn cdc_cli_argv(&self, checkpointed: bool) -> Vec<String> {
        let mut argv: Vec<String> = [
            "cdc",
            "--source",
            &self.source_url,
            "--table",
            &self.tables[0],
        ]
        .map(String::from)
        .to_vec();
        for (key, flag) in [
            ("slot: ", "--slot"),
            ("capture_instance: ", "--capture-instance"),
            ("server_id: ", "--server-id"),
        ] {
            if let Some(v) = self.cdc_lines.iter().find_map(|l| l.strip_prefix(key)) {
                argv.extend([flag.to_string(), v.to_string()]);
            }
        }
        if checkpointed {
            argv.extend([
                "--checkpoint".to_string(),
                self.checkpoint().display().to_string(),
            ]);
        }
        argv
    }

    /// One bounded `rivet cdc` over this rig's stream: `source` replaces the inline `--source <url>` pair, `extra` is appended; its stdout.
    pub fn cli_cdc(
        &self,
        checkpointed: bool,
        source: Option<&[&str]>,
        extra: &[&str],
        envs: &[(&str, &str)],
    ) -> String {
        let argv = with_source_form(self.cdc_cli_argv(checkpointed), source, extra);
        let argv: Vec<&str> = argv.iter().map(String::as_str).collect();
        let ceiling = std::time::Duration::from_secs(180);
        crate::common::runner::run_rivet_args_bounded_env(&argv, envs, ceiling)
            .expect("a bounded `rivet cdc` run ends on its own")
    }

    /// One `rivet cdc` over this rig's stream with `extra` appended, ungraded: its exit, stdout and stderr, whatever they are.
    pub fn cli_cdc_raw(&self, checkpointed: bool, extra: &[&str]) -> std::process::Output {
        let argv = with_source_form(self.cdc_cli_argv(checkpointed), None, extra);
        let mut cmd = self.invoke_command(&argv, &[]);
        crate::common::runner::output_of(&mut cmd).1
    }

    /// [`Rig::cli_cdc_raw`] without the `--table` pair: the stream is scoped by its capture instance, slot or server id alone.
    pub fn cli_cdc_raw_all_tables(
        &self,
        checkpointed: bool,
        extra: &[&str],
    ) -> std::process::Output {
        let mut argv = with_source_form(self.cdc_cli_argv(checkpointed), None, extra);
        let at = argv
            .iter()
            .position(|a| a == "--table")
            .expect("the --table pair");
        argv.drain(at..at + 2);
        let mut cmd = self.invoke_command(&argv, &[]);
        crate::common::runner::output_of(&mut cmd).1
    }

    /// The source URL this rig's `rivet cdc` argv carries inline.
    pub fn cdc_source_url(&self) -> &str {
        &self.source_url
    }

    /// The tables of this rig as its config names them.
    pub fn table_names(&self) -> &[String] {
        &self.tables
    }

    /// The slot and the capture instance of this rig's stream, each when its engine has one.
    pub fn stream_names(&self) -> (Option<String>, Option<String>) {
        let of = |key| self.cdc_lines.iter().find_map(|l| l.strip_prefix(key));
        let named = |key| of(key).map(str::to_string);
        (named("slot: "), named("capture_instance: "))
    }

    /// The table a `rivet cdc` of this rig names, as its capture user must spell it.
    pub fn cdc_table(&self) -> &str {
        &self.tables[0]
    }

    /// One bounded `rivet cdc` to stdout over this rig's stream: the NDJSON change lines it printed.
    pub fn cli_cdc_ndjson(&self, checkpointed: bool) -> Vec<String> {
        self.cli_cdc(checkpointed, None, &[], &[])
            .lines()
            .filter(|l| l.trim_start().starts_with('{'))
            .map(str::to_string)
            .collect()
    }
}

/// `argv` of `rivet cdc --source <url> …` with the inline pair replaced by `source` (when given) and `extra` appended.
fn with_source_form(mut argv: Vec<String>, source: Option<&[&str]>, extra: &[&str]) -> Vec<String> {
    if let Some(form) = source {
        assert_eq!(argv[1], "--source", "the inline source pair moved");
        argv.splice(1..3, form.iter().map(|a| a.to_string()));
    }
    argv.extend(extra.iter().map(|a| a.to_string()));
    argv
}

#[test]
fn a_source_form_replaces_the_inline_source_pair() {
    let inline = || {
        ["cdc", "--source", "u", "--table", "t"]
            .map(String::from)
            .to_vec()
    };
    assert_eq!(
        with_source_form(inline(), Some(&["--source-env", "V"]), &["--output", "d"]),
        ["cdc", "--source-env", "V", "--table", "t", "--output", "d"]
    );
    assert_eq!(with_source_form(inline(), None, &[]), inline());
}

/// A live `rivet run` child of [`Rig::spawn_args_env`]: a `Child` (by deref) whose reaping grades the run by its exit.
pub struct Spawned<'a> {
    rig: &'a Rig,
    child: std::process::Child,
    case: Option<crate::common::verify::Case>,
    /// The files holding the child's stdout and stderr.
    said: [PathBuf; 2],
    envs: Vec<(String, String)>,
}

impl Spawned<'_> {
    /// [`std::process::Child::wait`], then grade the run.
    pub fn wait(&mut self) -> std::io::Result<std::process::ExitStatus> {
        let status = self.child.wait()?;
        self.reaped(status);
        Ok(status)
    }

    /// Waits for the exit and leaves the grade to a later [`Spawned::wait`], so a clock around it times the run alone.
    pub fn exited(&mut self) {
        self.child.wait().expect("wait for rivet");
    }

    /// [`std::process::Child::try_wait`], then grade the run once it has exited.
    pub fn try_wait(&mut self) -> std::io::Result<Option<std::process::ExitStatus>> {
        let status = self.child.try_wait()?;
        if let Some(st) = status {
            self.reaped(st);
        }
        Ok(status)
    }

    /// What the child has written to stderr so far.
    pub fn stderr_so_far(&self) -> String {
        String::from_utf8_lossy(&std::fs::read(&self.said[1]).unwrap_or_default()).into_owned()
    }

    /// [`Spawned::wait`] with everything the child printed.
    pub fn wait_with_output(mut self) -> std::io::Result<std::process::Output> {
        let status = self.wait()?;
        Ok(std::process::Output {
            status,
            stdout: std::fs::read(&self.said[0])?,
            stderr: std::fs::read(&self.said[1])?,
        })
    }

    /// What a run that did not exit 0 printed, logged as ungraded: a run of its group delivered beside it, and a snapshot cannot tell that run's marker, manifest and state rows from what this one left. The delivery's own grade compares the whole prefix with the source, so a part this run wrote would show there.
    pub fn reaped_beside_a_delivery(
        mut self,
        status: std::process::ExitStatus,
    ) -> std::process::Output {
        if let Some(case) = self.case.take() {
            case.ungraded("a run of its group delivered beside it; what it left is graded by that run's delivery");
        }
        std::process::Output {
            status,
            stdout: std::fs::read(&self.said[0]).expect("spawned stdout"),
            stderr: std::fs::read(&self.said[1]).expect("spawned stderr"),
        }
    }

    /// Grade the run once, by its exit.
    fn reaped(&mut self, status: std::process::ExitStatus) {
        let pid = self.child.id();
        live_children(|live| live.retain(|(_, p)| *p != pid));
        self.rig.absorb_product_config_writes();
        let envs: Vec<(&str, &str)> = self
            .envs
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        let stderr = std::fs::read(&self.said[1]).unwrap_or_default();
        self.rig
            .oracle_settle(self.case.take(), status, &[], &stderr, &envs);
    }
}

impl std::ops::Deref for Spawned<'_> {
    type Target = std::process::Child;
    fn deref(&self) -> &Self::Target {
        &self.child
    }
}

impl std::ops::DerefMut for Spawned<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.child
    }
}

impl Drop for Spawned<'_> {
    /// A child dropped before anyone reaped it was never graded: say so.
    fn drop(&mut self) {
        let pid = self.child.id();
        live_children(|live| live.retain(|(_, p)| *p != pid));
        if self.case.is_some() && !std::thread::panicking() {
            crate::common::verify::log(
                "SKIP",
                &self.rig.name,
                "a spawned child dropped before it was reaped",
            );
        }
    }
}

/// `path` canonical when it exists.
fn canonical(path: &Path) -> PathBuf {
    std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

/// The spawned rivet children not yet reaped, by the config they run.
fn live_children<T>(f: impl FnOnce(&mut Vec<(PathBuf, u32)>) -> T) -> T {
    static LIVE: std::sync::Mutex<Vec<(PathBuf, u32)>> = std::sync::Mutex::new(Vec::new());
    f(&mut LIVE.lock().unwrap_or_else(|p| p.into_inner()))
}

/// Whether a spawned child of the config at `cfg` has not been reaped yet.
pub(super) fn has_live_child(cfg: &Path) -> bool {
    let cfg = canonical(cfg);
    live_children(|live| live.iter().any(|(c, _)| *c == cfg))
}

#[cfg(test)]
mod tests {

    use super::Rig;
    /// A rig that measures peak memory runs rivet under `/usr/bin/time`, so spawning a run the test would signal is refused.
    #[test]
    #[should_panic(expected = "cannot be signalled")]
    fn a_measuring_rig_refuses_a_run_the_test_could_signal() {
        let rig = Rig::mongo_cdc("t").measure_peak_memory();
        let _ = rig.spawn_args_env(&[], &[]);
    }

    /// A rig that measures peak memory refuses a bounded run it would have to kill.
    #[test]
    #[should_panic(expected = "cannot be signalled")]
    fn a_measuring_rig_refuses_a_bounded_run_it_would_kill() {
        let rig = Rig::mongo_cdc("t").measure_peak_memory();
        let _ = rig.run_with_envs_bounded(&[], std::time::Duration::from_secs(1));
    }
}

/// `[major, minor, patch]` of a `rivet --version` line (`rivet 0.34.0 (26fd1314b)`); a pre-release suffix is dropped.
fn parse_release_version(line: &str) -> [u64; 3] {
    let token = line
        .split_whitespace()
        .nth(1)
        .unwrap_or_else(|| panic!("no version in `{line}`"));
    let mut parts = token
        .split('-')
        .next()
        .unwrap_or(token)
        .split('.')
        .map(|n| {
            n.parse::<u64>()
                .unwrap_or_else(|_| panic!("version `{token}` is not numeric"))
        });
    let mut next = || {
        parts
            .next()
            .unwrap_or_else(|| panic!("version `{token}` has fewer than three parts"))
    };
    [next(), next(), next()]
}

#[test]
fn a_release_version_line_reads_as_three_numbers() {
    assert_eq!(
        parse_release_version("rivet 0.34.0 (26fd1314b)\n"),
        [0, 34, 0]
    );
    assert_eq!(parse_release_version("rivet 1.2.10-rc.1 (abc)"), [1, 2, 10]);
    assert!([0, 34, 0] >= [0, 34, 0] && [0, 33, 9] < [0, 34, 0] && [1, 0, 0] > [0, 99, 99]);
}
